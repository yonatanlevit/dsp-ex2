package dsp.ex2.launcher;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import software.amazon.awssdk.awscore.retry.AwsRetryStrategy;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.ec2.Ec2Client;
import software.amazon.awssdk.services.ec2.model.DescribeInstancesRequest;
import software.amazon.awssdk.services.ec2.model.Filter;
import software.amazon.awssdk.services.emr.EmrClient;
import software.amazon.awssdk.services.emr.EmrClientBuilder;
import software.amazon.awssdk.services.emr.model.ActionOnFailure;
import software.amazon.awssdk.services.emr.model.Application;
import software.amazon.awssdk.services.emr.model.Cluster;
import software.amazon.awssdk.services.emr.model.ClusterState;
import software.amazon.awssdk.services.emr.model.ClusterSummary;
import software.amazon.awssdk.services.emr.model.HadoopJarStepConfig;
import software.amazon.awssdk.services.emr.model.Instance;
import software.amazon.awssdk.services.emr.model.JobFlowInstancesConfig;
import software.amazon.awssdk.services.emr.model.RunJobFlowRequest;
import software.amazon.awssdk.services.emr.model.RunJobFlowResponse;
import software.amazon.awssdk.services.emr.model.StepConfig;
import software.amazon.awssdk.services.emr.model.StepSummary;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.Delete;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.NoSuchBucketException;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Object;

/**
 * Launches and supervises EMR runs of the trigram pipeline (us-east-1, AWS Academy Learner Lab).
 *
 * <pre>
 * launch  --bucket B --jar JOB_JAR --steps pairs,stripes,pairs:noagg,stripes:noagg
 *         [--instances 3] [--reducers R] [--max-splits K] [--split-mb M] [--map-output-compress]
 *         [--input S3_PATH] [--run-id ID] [--create-bucket] [--no-wait] --confirm
 * wait    --cluster-id ID       poll until terminated, then verify no instances are left
 * active                        list active clusters and running EC2 instances
 * stats   --bucket B --run-id ID   print every stats.txt of a run
 * cleanup --bucket B --run-id ID --confirm   delete intermediates only (job1/job2 part files, jar)
 * download --bucket B --run-id ID --to DIR [--include REGEX]   fetch each step's output part files and
 *                                             stats.txt (or the objects whose path below the run matches REGEX)
 * </pre>
 */
public final class EmrLauncher {

    static final Region REGION = Region.US_EAST_1;
    static final String RELEASE = "emr-7.14.0";
    static final String INSTANCE_TYPE = "m4.large";
    static final int INSTANCE_VCPUS = 2;
    static final int MAX_INSTANCES = 9;
    static final int MAX_VCPUS = 32;
    static final String CORPUS = "s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/3gram/data";

    private EmrLauncher() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            usage();
            System.exit(2);
        }
        Map<String, String> opt = parse(args);
        int code;
        switch (args[0]) {
            case "launch": code = launch(opt); break;
            case "wait": code = waitForTermination(opt.get("cluster-id")); break;
            case "active": code = active(); break;
            case "stats": code = stats(require(opt, "bucket"), require(opt, "run-id")); break;
            case "cleanup": code = cleanup(require(opt, "bucket"), require(opt, "run-id"), opt.containsKey("confirm")); break;
            case "download": code = download(require(opt, "bucket"), require(opt, "run-id"), Paths.get(require(opt, "to")),
                    opt.getOrDefault("include", "[^/]+/(output/part-r-\\d+|stats\\.txt)")); break;
            default: usage(); code = 2;
        }
        System.exit(code);
    }

    static void usage() {
        System.err.println("usage: EmrLauncher launch|wait|active|stats|cleanup [options]; see the class comment or README");
    }

    static Map<String, String> parse(String[] args) {
        Map<String, String> m = new LinkedHashMap<>();
        for (int i = 1; i < args.length; i++) {
            if (!args[i].startsWith("--")) {
                throw new IllegalArgumentException("Unexpected argument " + args[i]);
            }
            String key = args[i].substring(2);
            if (i + 1 < args.length && !args[i + 1].startsWith("--")) {
                m.put(key, args[++i]);
            } else {
                m.put(key, "");
            }
        }
        return m;
    }

    static String require(Map<String, String> opt, String key) {
        String v = opt.get(key);
        if (v == null || v.isEmpty()) {
            throw new IllegalArgumentException("Missing --" + key);
        }
        return v;
    }

    static EmrClient emr(boolean retries) {
        EmrClientBuilder b = EmrClient.builder().region(REGION);
        if (!retries) {
            // RunJobFlow must never be retried: a lost response followed by a retry could start a second cluster.
            b.overrideConfiguration(ClientOverrideConfiguration.builder().retryStrategy(AwsRetryStrategy.doNotRetry()).build());
        }
        return b.build();
    }

    /** Running or pending EC2 instances in the two Learner Lab regions. */
    static int liveInstances() {
        int n = 0;
        for (Region region : new Region[] {Region.US_EAST_1, Region.US_WEST_2}) {
            try (Ec2Client ec2 = Ec2Client.builder().region(region).build()) {
                n += ec2.describeInstancesPaginator(DescribeInstancesRequest.builder()
                                .filters(Filter.builder().name("instance-state-name").values("pending", "running").build()).build())
                        .reservations().stream().mapToInt(r -> r.instances().size()).sum();
            }
        }
        return n;
    }

    static List<ClusterSummary> activeClusters(EmrClient emr) {
        List<ClusterSummary> out = new ArrayList<>();
        emr.listClustersPaginator(b -> b.clusterStates(ClusterState.STARTING, ClusterState.BOOTSTRAPPING,
                ClusterState.RUNNING, ClusterState.WAITING, ClusterState.TERMINATING)).clusters().forEach(out::add);
        return out;
    }

    static int launch(Map<String, String> opt) throws Exception {
        String bucket = require(opt, "bucket");
        Path jar = Paths.get(require(opt, "jar"));
        int instances = Integer.parseInt(opt.getOrDefault("instances", "3"));
        if (instances < 1 || instances > MAX_INSTANCES || instances * INSTANCE_VCPUS > MAX_VCPUS) {
            throw new IllegalArgumentException("--instances must be 1.." + MAX_INSTANCES + " (lab limit)");
        }
        String runId = opt.getOrDefault("run-id",
                DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").withZone(ZoneOffset.UTC).format(Instant.now()));
        String input = opt.getOrDefault("input", CORPUS);
        String runRoot = "s3://" + bucket + "/runs/" + runId;
        String jarKey = "runs/" + runId + "/jar/" + jar.getFileName();
        int reducers = Integer.parseInt(opt.getOrDefault("reducers", Integer.toString(Math.max(1, (instances - 1) * 2))));

        List<StepConfig> steps = new ArrayList<>();
        List<String> plan = new ArrayList<>();
        for (String spec : require(opt, "steps").split(",")) {
            String[] parts = spec.split(":");
            String variant = parts[0];
            boolean aggregate = !(parts.length > 1 && parts[1].equals("noagg"));
            if (!variant.equals("pairs") && !variant.equals("stripes")) {
                throw new IllegalArgumentException("Bad step " + spec);
            }
            String runDir = runRoot + "/" + variant + (aggregate ? "-agg" : "-noagg");
            List<String> stepArgs = new ArrayList<>(List.of(variant, input, runDir, "--reducers", Integer.toString(reducers)));
            if (!aggregate) {
                stepArgs.add("--no-combiner");
            }
            if (opt.containsKey("max-splits")) {
                stepArgs.addAll(List.of("--max-splits", opt.get("max-splits")));
            }
            if (opt.containsKey("split-mb")) {
                stepArgs.addAll(List.of("--split-mb", opt.get("split-mb")));
            }
            if (opt.containsKey("map-output-compress")) {
                stepArgs.add("--map-output-compress");
            }
            // The jar's manifest names the main class, so mainClass stays unset (RunJar would pass it as an argument).
            steps.add(StepConfig.builder()
                    .name(variant + (aggregate ? "-agg" : "-noagg"))
                    .actionOnFailure(ActionOnFailure.TERMINATE_CLUSTER)
                    .hadoopJarStep(HadoopJarStepConfig.builder().jar("s3://" + bucket + "/" + jarKey).args(stepArgs).build())
                    .build());
            plan.add(String.join(" ", stepArgs));
        }

        System.out.printf("Plan: %s, %d x %s (%d vCPU), release %s, run %s%n", REGION, instances, INSTANCE_TYPE,
                instances * INSTANCE_VCPUS, RELEASE, runRoot);
        plan.forEach(p -> System.out.println("  step: " + p));

        try (EmrClient emr = emr(true)) {
            List<ClusterSummary> act = activeClusters(emr);
            int live = liveInstances();
            System.out.printf("Currently: %d active EMR clusters, %d running/pending EC2 instances%n", act.size(), live);
            if (live + instances > MAX_INSTANCES) {
                System.err.println("Refusing to launch: the lab allows at most " + MAX_INSTANCES + " instances in total.");
                return 3;
            }
        }
        if (!opt.containsKey("confirm")) {
            System.out.println("Dry run. Add --confirm to launch (this starts billable EC2 instances).");
            return 0;
        }

        try (S3Client s3 = S3Client.builder().region(REGION).build()) {
            try {
                s3.headBucket(b -> b.bucket(bucket));
            } catch (NoSuchBucketException e) {
                if (!opt.containsKey("create-bucket")) {
                    System.err.println("Bucket " + bucket + " does not exist; pass --create-bucket to create it.");
                    return 3;
                }
                s3.createBucket(b -> b.bucket(bucket));
            }
            s3.putObject(PutObjectRequest.builder().bucket(bucket).key(jarKey).build(), RequestBody.fromFile(jar));
        }

        RunJobFlowRequest request = RunJobFlowRequest.builder()
                .name("dsp-ex2-trigrams-" + runId)
                .releaseLabel(RELEASE)
                .applications(Application.builder().name("Hadoop").build())
                .logUri(runRoot + "/logs/")
                .serviceRole("EMR_DefaultRole")
                .jobFlowRole("EMR_EC2_DefaultRole")
                .visibleToAllUsers(true)
                .instances(JobFlowInstancesConfig.builder()
                        .instanceCount(instances)
                        .masterInstanceType(INSTANCE_TYPE)
                        .slaveInstanceType(INSTANCE_TYPE)
                        .ec2KeyName("vockey")
                        .keepJobFlowAliveWhenNoSteps(false)
                        .terminationProtected(false)
                        .build())
                .steps(steps)
                .build();
        String clusterId;
        try (EmrClient emr = emr(false)) {
            RunJobFlowResponse response = emr.runJobFlow(request);
            clusterId = response.jobFlowId();
        } catch (SdkException e) {
            System.err.println("RunJobFlow failed or its response was lost: " + e.getMessage());
            System.err.println("Do NOT relaunch blindly. Run `active` first to see whether a cluster was created.");
            return 4;
        }
        System.out.println("Cluster: " + clusterId + "   run: " + runRoot);
        if (opt.containsKey("no-wait")) {
            System.out.println("Not waiting. Later run: wait --cluster-id " + clusterId);
            return 0;
        }
        return waitForTermination(clusterId);
    }

    /** Polls until the cluster terminates, then checks that every instance of it terminated. */
    static int waitForTermination(String clusterId) throws InterruptedException {
        if (clusterId == null || clusterId.isEmpty()) {
            throw new IllegalArgumentException("Missing --cluster-id");
        }
        String last = "";
        try (EmrClient emr = emr(true)) {
            while (true) {
                Cluster c = emr.describeCluster(b -> b.clusterId(clusterId)).cluster();
                StringBuilder sb = new StringBuilder(c.status().stateAsString());
                for (StepSummary s : emr.listStepsPaginator(b -> b.clusterId(clusterId)).steps()) {
                    sb.append(" | ").append(s.name()).append('=').append(s.status().stateAsString());
                }
                if (!sb.toString().equals(last)) {
                    System.out.println(Instant.now() + "  " + sb);
                    last = sb.toString();
                }
                if (c.status().state() == ClusterState.TERMINATED || c.status().state() == ClusterState.TERMINATED_WITH_ERRORS) {
                    System.out.println("State change reason: " + c.status().stateChangeReason());
                    break;
                }
                Thread.sleep(60_000);
            }
            // Instances can lag the cluster state briefly.
            for (int attempt = 0; attempt < 10; attempt++) {
                List<String> alive = new ArrayList<>();
                for (Instance i : emr.listInstancesPaginator(b -> b.clusterId(clusterId)).instances()) {
                    if (!i.status().stateAsString().equals("TERMINATED")) {
                        alive.add(i.ec2InstanceId() + "=" + i.status().stateAsString());
                    }
                }
                if (alive.isEmpty()) {
                    System.out.println("All instances of " + clusterId + " are terminated.");
                    break;
                }
                System.out.println("Waiting for instances: " + alive);
                Thread.sleep(30_000);
            }
        }
        System.out.println("Running/pending EC2 instances in the account now: " + liveInstances());
        return 0;
    }

    static int active() {
        try (EmrClient emr = emr(true)) {
            List<ClusterSummary> act = activeClusters(emr);
            act.forEach(c -> System.out.println(c.id() + "  " + c.name() + "  " + c.status().stateAsString()));
            System.out.println(act.size() + " active EMR clusters");
        }
        System.out.println(liveInstances() + " running/pending EC2 instances (us-east-1 + us-west-2)");
        return 0;
    }

    static List<S3Object> list(S3Client s3, String bucket, String prefix) {
        List<S3Object> out = new ArrayList<>();
        s3.listObjectsV2Paginator(ListObjectsV2Request.builder().bucket(bucket).prefix(prefix).build())
                .contents().forEach(out::add);
        return out;
    }

    static int stats(String bucket, String runId) {
        try (S3Client s3 = S3Client.builder().region(REGION).build()) {
            for (S3Object o : list(s3, bucket, "runs/" + runId + "/")) {
                if (o.key().endsWith("/stats.txt")) {
                    System.out.println("==== s3://" + bucket + "/" + o.key());
                    System.out.println(new String(s3.getObjectAsBytes(GetObjectRequest.builder().bucket(bucket).key(o.key()).build())
                            .asByteArray(), StandardCharsets.UTF_8));
                }
            }
        }
        return 0;
    }

    /** Downloads the run's objects whose path below the run matches {@code include} into {@code to/}. */
    static int download(String bucket, String runId, Path to, String include) throws java.io.IOException {
        try (S3Client s3 = S3Client.builder().region(REGION).build()) {
            String root = "runs/" + runId + "/";
            int n = 0;
            for (S3Object o : list(s3, bucket, root)) {
                String rel = o.key().substring(root.length());
                if (!rel.matches(include)) {
                    continue;
                }
                Path target = to.resolve(rel);
                java.nio.file.Files.createDirectories(target.getParent());
                java.nio.file.Files.deleteIfExists(target);
                s3.getObject(GetObjectRequest.builder().bucket(bucket).key(o.key()).build(), target);
                n++;
            }
            System.out.println("Downloaded " + n + " files to " + to);
        }
        return 0;
    }

    /** Deletes intermediates only; final output, stats, counters files and logs are kept. */
    static int cleanup(String bucket, String runId, boolean confirm) {
        try (S3Client s3 = S3Client.builder().region(REGION).build()) {
            List<ObjectIdentifier> doomed = new ArrayList<>();
            for (S3Object o : list(s3, bucket, "runs/" + runId + "/")) {
                String k = o.key();
                boolean intermediate = (k.contains("/job1-counts/part-") || k.contains("/job2-scores/part-") || k.contains("/jar/"));
                if (intermediate) {
                    doomed.add(ObjectIdentifier.builder().key(k).build());
                }
            }
            System.out.println(doomed.size() + " intermediate objects under runs/" + runId + "/");
            if (!confirm) {
                System.out.println("Dry run. Add --confirm to delete them.");
                return 0;
            }
            int failed = 0;
            for (int i = 0; i < doomed.size(); i += 1000) {
                List<ObjectIdentifier> batch = doomed.subList(i, Math.min(doomed.size(), i + 1000));
                var response = s3.deleteObjects(DeleteObjectsRequest.builder().bucket(bucket)
                        .delete(Delete.builder().objects(batch).build()).build());
                for (var err : response.errors()) {
                    System.err.println("Not deleted: " + err.key() + " (" + err.code() + ": " + err.message() + ")");
                    failed++;
                }
            }
            System.out.println("Deleted " + (doomed.size() - failed) + ", failed " + failed + ".");
            if (failed > 0) {
                return 1;
            }
        }
        return 0;
    }
}
