package dsp.ex2;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.io.Reader;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.TreeSet;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counter;
import org.apache.hadoop.mapreduce.CounterGroup;
import org.apache.hadoop.mapreduce.InputFormat;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.TaskCounter;
import org.apache.hadoop.mapreduce.TaskReport;
import org.apache.hadoop.mapreduce.TaskType;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

import dsp.ex2.common.Boundaries;
import dsp.ex2.common.Counters;
import dsp.ex2.common.SampledInputFormats;
import dsp.ex2.common.Settings;

/**
 * Runs the three jobs of one variant in sequence:
 * <pre>
 *   Driver pairs|stripes INPUT RUN_DIR [--no-combiner] [--reducers N] [--input-format seq|text]
 *          [--max-splits K] [--map-output-compress] [--split-mb M]
 * </pre>
 * Every output lives under RUN_DIR (use a new RUN_DIR whenever code or settings change). A job is
 * complete only when its output has _SUCCESS and the driver has written its _counters file;
 * complete jobs are skipped, anything else is deleted and rerun. Stops at the first failure.
 */
public class Driver extends Configured implements Tool {

    static final String COUNTERS_FILE = "_counters";
    static final String TRIGRAM_GROUP = Counters.class.getName();

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new Driver(), args));
    }

    static final class Options {
        String variant;
        String input;
        String runDir;
        boolean aggregate = true;
        int reducers = 1;
        String inputFormat = "seq";
        int maxSplits = 0;
        boolean mapOutputCompress = false;
        int splitMb = 0;
        int sampleFiles = 16;
        int samplePositions = 32;
        int samplePerPosition = 64;
        int sampleCap = 100_000;

        static Options parse(String[] args) {
            Options o = new Options();
            List<String> positional = new ArrayList<>();
            for (int i = 0; i < args.length; i++) {
                switch (args[i]) {
                    case "--no-combiner": o.aggregate = false; break;
                    case "--reducers": o.reducers = Integer.parseInt(args[++i]); break;
                    case "--input-format": o.inputFormat = args[++i]; break;
                    case "--max-splits": o.maxSplits = Integer.parseInt(args[++i]); break;
                    case "--map-output-compress": o.mapOutputCompress = true; break;
                    case "--split-mb": o.splitMb = Integer.parseInt(args[++i]); break;
                    case "--sample-cap": o.sampleCap = Integer.parseInt(args[++i]); break;
                    default:
                        if (args[i].startsWith("--")) {
                            throw new IllegalArgumentException("Unknown option " + args[i]);
                        }
                        positional.add(args[i]);
                }
            }
            if (positional.size() != 3 || !(positional.get(0).equals("pairs") || positional.get(0).equals("stripes"))) {
                throw new IllegalArgumentException(
                        "Usage: Driver pairs|stripes INPUT RUN_DIR [--no-combiner] [--reducers N] "
                                + "[--input-format seq|text] [--max-splits K] [--map-output-compress] [--split-mb M]");
            }
            if (!o.inputFormat.equals("seq") && !o.inputFormat.equals("text")) {
                throw new IllegalArgumentException("--input-format must be seq or text");
            }
            o.variant = positional.get(0);
            o.input = positional.get(1);
            o.runDir = positional.get(2);
            return o;
        }
    }

    /** Thrown when a job fails; the driver exits nonzero. */
    static final class JobFailed extends Exception {
        JobFailed(String name) {
            super("Job failed: " + name);
        }
    }

    interface JobFactory {
        Job create() throws IOException;
    }

    @Override
    public int run(String[] args) throws Exception {
        Options o = Options.parse(args);
        try {
            runPipeline(o);
            return 0;
        } catch (JobFailed e) {
            System.err.println(e.getMessage());
            return 1;
        }
    }

    void runPipeline(Options o) throws Exception {
        Configuration conf = new Configuration(getConf());
        conf.setBoolean(Settings.AGGREGATE, o.aggregate);
        conf.setInt(Settings.MAX_SPLITS, o.maxSplits);
        conf.setBoolean("mapreduce.map.output.compress", o.mapOutputCompress);
        if (o.splitMb > 0) {
            conf.setLong("mapreduce.input.fileinputformat.split.minsize", o.splitMb * 1024L * 1024L);
        }

        Path run = new Path(o.runDir);
        Path in = new Path(o.input);
        Path job1Out = new Path(run, "job1-counts");
        Path job2Out = new Path(run, "job2-scores");
        Path job3Out = new Path(run, "output");
        Path boundaryFile = new Path(run, "boundaries.bin");
        Path skew = new Path(run, "skew");
        boolean pairs = o.variant.equals("pairs");
        Class<? extends InputFormat> inputFormat =
                o.inputFormat.equals("seq") ? SampledInputFormats.Sequence.class : SampledInputFormats.Lines.class;

        Map<String, Properties> results = new LinkedHashMap<>();
        results.put("job1", runOrLoad(conf, "job1", job1Out, new Path(skew, "job1"), () -> pairs
                ? dsp.ex2.pairs.CountJob.create(conf, in, job1Out, new Path(skew, "job1"), o.reducers, inputFormat)
                : dsp.ex2.stripes.CountJob.create(conf, in, job1Out, new Path(skew, "job1"), o.reducers, inputFormat)));

        results.put("job2", runOrLoad(conf, "job2", job2Out, new Path(skew, "job2"),
                () -> DeletedEstimationJob.create(conf, job1Out, job2Out, new Path(skew, "job2"), o.reducers)));

        Properties job3 = loadIfComplete(conf, job3Out);
        if (job3 != null) {
            System.out.println("job3: complete, skipping (" + job3Out + ")");
        } else {
            TreeSet<Text> samples = Boundaries.sample(conf, job2Out, o.sampleFiles, o.samplePositions,
                    o.samplePerPosition, o.sampleCap);
            List<Text> bounds = Boundaries.choose(samples, o.reducers);
            int reducers3 = bounds.size() + 1;
            Configuration conf3 = new Configuration(conf);
            if (bounds.isEmpty()) {
                conf3.set(Settings.BOUNDARIES, "");
            } else {
                Boundaries.write(conf, boundaryFile, bounds);
                conf3.set(Settings.BOUNDARIES, boundaryFile.toString());
            }
            System.out.printf("job3: %d distinct sampled prefixes, %d reducers%n", samples.size(), reducers3);
            job3 = runOrLoad(conf3, "job3", job3Out, new Path(skew, "job3"), () -> pairs
                    ? dsp.ex2.pairs.NormalizeSortJob.create(conf3, job2Out, job3Out, new Path(skew, "job3"), reducers3)
                    : dsp.ex2.stripes.NormalizeSortJob.create(conf3, job2Out, job3Out, new Path(skew, "job3"), reducers3));
            job3.setProperty("derived.sampled_prefixes", Long.toString(samples.size()));
            writeProperties(conf, new Path(job3Out, COUNTERS_FILE), job3);
        }
        results.put("job3", job3);

        writeStats(conf, new Path(run, "stats.txt"), o, results);
    }

    static Properties loadIfComplete(Configuration conf, Path out) throws IOException {
        FileSystem fs = out.getFileSystem(conf);
        Path counters = new Path(out, COUNTERS_FILE);
        if (fs.exists(new Path(out, "_SUCCESS")) && fs.exists(counters)) {
            Properties p = new Properties();
            try (Reader r = new InputStreamReader(fs.open(counters), StandardCharsets.UTF_8)) {
                p.load(r);
            }
            return p;
        }
        return null;
    }

    static Properties runOrLoad(Configuration conf, String name, Path out, Path skewDir, JobFactory factory)
            throws Exception {
        Properties done = loadIfComplete(conf, out);
        if (done != null) {
            System.out.println(name + ": complete, skipping (" + out + ")");
            return done;
        }
        FileSystem fs = out.getFileSystem(conf);
        if (fs.exists(out)) {
            fs.delete(out, true);
        }
        if (fs.exists(skewDir)) {
            fs.delete(skewDir, true);
        }
        Job job = factory.create();
        if (!job.waitForCompletion(true)) {
            throw new JobFailed(name);
        }
        Properties p = collect(job);
        readSkew(conf, skewDir, p);
        writeProperties(conf, new Path(out, COUNTERS_FILE), p);
        return p;
    }

    /** All job counters plus derived statistics, as flat properties. */
    static Properties collect(Job job) throws IOException, InterruptedException {
        Properties p = new Properties();
        for (CounterGroup group : job.getCounters()) {
            for (Counter c : group) {
                p.setProperty(group.getName() + "." + c.getName(), Long.toString(c.getValue()));
            }
        }
        p.setProperty("derived.job_name", job.getJobName());
        p.setProperty("derived.job_id", String.valueOf(job.getJobID()));
        p.setProperty("derived.elapsed_ms", Long.toString(job.getFinishTime() - job.getStartTime()));
        p.setProperty("derived.reduce_tasks", Integer.toString(job.getNumReduceTasks()));

        // Records sent from mappers to reducers, per map task, summed:
        // MAP_OUTPUT_RECORDS - COMBINE_INPUT_RECORDS + COMBINE_OUTPUT_RECORDS. This is exact even
        // when the combiner runs repeatedly (per spill and on merge) or a record skips it.
        TaskReport[] maps = job.getTaskReports(TaskType.MAP);
        long sent = 0;
        for (TaskReport tr : maps) {
            org.apache.hadoop.mapreduce.Counters c = tr.getTaskCounters();
            sent += c.findCounter(TaskCounter.MAP_OUTPUT_RECORDS).getValue()
                    - c.findCounter(TaskCounter.COMBINE_INPUT_RECORDS).getValue()
                    + c.findCounter(TaskCounter.COMBINE_OUTPUT_RECORDS).getValue();
        }
        if (maps.length > 0) {
            p.setProperty("derived.records_sent", Long.toString(sent));
            p.setProperty("derived.records_sent_source", "map task reports");
        } else {
            // Local mode keeps no task reports. Job-level combine counters also include
            // reduce-side combining, so this fallback can undercount.
            org.apache.hadoop.mapreduce.Counters c = job.getCounters();
            p.setProperty("derived.records_sent", Long.toString(
                    c.findCounter(TaskCounter.MAP_OUTPUT_RECORDS).getValue()
                            - c.findCounter(TaskCounter.COMBINE_INPUT_RECORDS).getValue()
                            + c.findCounter(TaskCounter.COMBINE_OUTPUT_RECORDS).getValue()));
            p.setProperty("derived.records_sent_source", "job-level counters (no task reports)");
        }
        p.setProperty("derived.map_tasks", Integer.toString(maps.length));

        TaskReport[] reduces = job.getTaskReports(TaskType.REDUCE);
        long min = Long.MAX_VALUE;
        long max = 0;
        long total = 0;
        for (TaskReport tr : reduces) {
            long ms = tr.getFinishTime() - tr.getStartTime();
            min = Math.min(min, ms);
            max = Math.max(max, ms);
            total += ms;
        }
        if (reduces.length > 0) {
            p.setProperty("derived.reducer_ms_min", Long.toString(min));
            p.setProperty("derived.reducer_ms_max", Long.toString(max));
            p.setProperty("derived.reducer_ms_avg", Long.toString(total / reduces.length));
        }
        return p;
    }

    /** Maximum over the reducers' skew side files. */
    static void readSkew(Configuration conf, Path dir, Properties p) throws IOException {
        FileSystem fs = dir.getFileSystem(conf);
        if (!fs.exists(dir)) {
            return;
        }
        Map<String, Long> max = new TreeMap<>();
        Map<String, String> detail = new TreeMap<>();
        for (FileStatus st : fs.listStatus(dir)) {
            try (BufferedReader r = new BufferedReader(new InputStreamReader(fs.open(st.getPath()), StandardCharsets.UTF_8))) {
                String line;
                while ((line = r.readLine()) != null) {
                    String[] f = line.split("\t", 3);
                    long v = Long.parseLong(f[1]);
                    if (!max.containsKey(f[0]) || v > max.get(f[0])) {
                        max.put(f[0], v);
                        detail.put(f[0], f.length > 2 ? f[2] : "");
                    }
                }
            }
        }
        for (Map.Entry<String, Long> e : max.entrySet()) {
            p.setProperty("skew." + e.getKey(), e.getValue() + " (" + detail.get(e.getKey()) + ")");
        }
    }

    static void writeProperties(Configuration conf, Path file, Properties p) throws IOException {
        FileSystem fs = file.getFileSystem(conf);
        try (Writer w = new OutputStreamWriter(fs.create(file, true), StandardCharsets.UTF_8)) {
            p.store(w, null);
        }
    }

    private static final String[][] KEY_SCHEMAS = {
            {"pairs.job1", "Text \"w1 w2 w3\"; grouping by full key"},
            {"stripes.job1", "Text \"w1 w2\" (value: stripe of w3); grouping by full key"},
            {"pairs.job2", "(r, tag); reduce grouping by r"},
            {"stripes.job2", "(r, tag); reduce grouping by r"},
            {"pairs.job3", "(prefix, tag, q, w3); reduce grouping by prefix"},
            {"stripes.job3", "Text \"w1 w2\" (value: stripe of w3 -> q); grouping by full key"},
    };

    static String keySchema(String variant, String job) {
        for (String[] k : KEY_SCHEMAS) {
            if (k[0].equals(variant + "." + job)) {
                return k[1];
            }
        }
        return "";
    }

    static long get(Properties p, TaskCounter c) {
        return Long.parseLong(p.getProperty(TaskCounter.class.getName() + "." + c.name(), "0"));
    }

    static long get(Properties p, Counters c) {
        return Long.parseLong(p.getProperty(TRIGRAM_GROUP + "." + c.name(), "0"));
    }

    static void writeStats(Configuration conf, Path file, Options o, Map<String, Properties> results) throws IOException {
        FileSystem fs = file.getFileSystem(conf);
        try (PrintWriter w = new PrintWriter(new OutputStreamWriter(fs.create(file, true), StandardCharsets.UTF_8))) {
            w.printf("variant=%s aggregation=%s input=%s input_format=%s max_splits=%d reducers=%d map_output_compress=%s%n",
                    o.variant, o.aggregate ? "on" : "off", o.input, o.inputFormat, o.maxSplits, o.reducers, o.mapOutputCompress);
            Properties j1 = results.get("job1");
            Properties j2 = results.get("job2");
            Properties j3 = results.get("job3");
            w.printf("rows_read=%d rows_kept=%d stop_word_rows=%d punctuation_rows=%d malformed_rows=%d%n",
                    get(j1, Counters.ROWS_READ), get(j1, Counters.ROWS_KEPT), get(j1, Counters.ROWS_STOP_WORD),
                    get(j1, Counters.ROWS_PUNCTUATION), get(j1, Counters.ROWS_MALFORMED));
            w.printf("N=%d N0=%d N1=%d distinct_trigrams=%d%n", get(j1, Counters.N), get(j1, Counters.N0),
                    get(j1, Counters.N1), get(j1, Counters.DISTINCT_TRIGRAMS));
            w.printf("empty_denominator_trigrams=%d scored_trigrams=%d%n",
                    get(j2, Counters.EMPTY_DENOMINATOR), get(j2, Counters.SCORED_TRIGRAMS));
            w.printf("output_prefixes=%d output_rows=%d zero_mass_prefixes=%d zero_mass_rows=%d zero_score_rows=%d%n",
                    get(j3, Counters.OUTPUT_PREFIXES), get(j3, Counters.OUTPUT_ROWS), get(j3, Counters.ZERO_MASS_PREFIXES),
                    get(j3, Counters.ZERO_MASS_ROWS), get(j3, Counters.ZERO_SCORE_ROWS));
            w.println();
            w.println("job\tmap_output_records\tmap_output_bytes\trecords_sent\tmap_output_materialized_bytes"
                    + "\treduce_shuffle_bytes\tdistinct_keys(reduce_input_groups)\tcombine_in\tcombine_out"
                    + "\tmap_tasks\treduce_tasks\telapsed_ms\treducer_ms_min/avg/max\tkey_schema\trecords_sent_source");
            for (Map.Entry<String, Properties> e : results.entrySet()) {
                Properties p = e.getValue();
                w.printf("%s\t%d\t%d\t%s\t%d\t%d\t%d\t%d\t%d\t%s\t%s\t%s\t%s/%s/%s\t%s\t%s%n", e.getKey(),
                        get(p, TaskCounter.MAP_OUTPUT_RECORDS), get(p, TaskCounter.MAP_OUTPUT_BYTES),
                        p.getProperty("derived.records_sent"), get(p, TaskCounter.MAP_OUTPUT_MATERIALIZED_BYTES),
                        get(p, TaskCounter.REDUCE_SHUFFLE_BYTES), get(p, TaskCounter.REDUCE_INPUT_GROUPS),
                        get(p, TaskCounter.COMBINE_INPUT_RECORDS), get(p, TaskCounter.COMBINE_OUTPUT_RECORDS),
                        p.getProperty("derived.map_tasks"), p.getProperty("derived.reduce_tasks"),
                        p.getProperty("derived.elapsed_ms"), p.getProperty("derived.reducer_ms_min"),
                        p.getProperty("derived.reducer_ms_avg"), p.getProperty("derived.reducer_ms_max"),
                        keySchema(o.variant, e.getKey()), p.getProperty("derived.records_sent_source"));
            }
            w.println();
            for (Map.Entry<String, Properties> e : results.entrySet()) {
                for (String name : new TreeSet<>(e.getValue().stringPropertyNames())) {
                    if (name.startsWith("skew.")) {
                        w.printf("%s %s = %s%n", e.getKey(), name, e.getValue().getProperty(name));
                    }
                }
            }
        }
        try (BufferedReader r = new BufferedReader(new InputStreamReader(fs.open(file), StandardCharsets.UTF_8))) {
            r.lines().forEach(System.out::println);
        }
    }
}
