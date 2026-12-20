package dsp.ex2.stripes;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

import dsp.ex2.common.BoundaryPartitioner;
import dsp.ex2.common.Counters;
import dsp.ex2.common.JobSupport;
import dsp.ex2.common.QStripe;
import dsp.ex2.common.ScoredWord;
import dsp.ex2.common.Settings;
import dsp.ex2.common.SkewRecorder;

/**
 * Job 3, stripes: key "w1 w2", value QStripe{w3 -> q}. The reducer holds one prefix's Hsum,
 * normalizes by its sum and sorts it by q descending, then w3 (UTF-8 bytes). Partitioner: prefix
 * range boundaries. Sort, grouping and combiner grouping: Text byte order.
 */
public final class NormalizeSortJob {

    private NormalizeSortJob() {
    }

    public static class QMapper extends Mapper<Text, ScoredWord, Text, QStripe> {
        private final QStripe stripe = new QStripe();

        @Override
        protected void map(Text prefix, ScoredWord scored, Context context) throws IOException, InterruptedException {
            stripe.clear();
            stripe.put(scored.w3.toString(), scored.q);
            context.write(prefix, stripe);
        }
    }

    public static class QCombiner extends Reducer<Text, QStripe, Text, QStripe> {
        private final QStripe hsum = new QStripe();

        @Override
        protected void reduce(Text key, Iterable<QStripe> values, Context context) throws IOException, InterruptedException {
            hsum.clear();
            for (QStripe s : values) {
                hsum.merge(s);
            }
            context.write(key, hsum);
        }
    }

    private static final class Row {
        final String w3;
        final byte[] bytes;
        final double q;

        Row(String w3, double q) {
            this.w3 = w3;
            this.bytes = w3.getBytes(StandardCharsets.UTF_8);
            this.q = q;
        }
    }

    public static class QReducer extends Reducer<Text, QStripe, Text, Text> {
        private final QStripe hsum = new QStripe();
        private final Text outKey = new Text();
        private final Text outValue = new Text();
        private final SkewRecorder skew = new SkewRecorder();

        @Override
        protected void reduce(Text key, Iterable<QStripe> values, Context context) throws IOException, InterruptedException {
            hsum.clear();
            for (QStripe s : values) {
                hsum.merge(s);
            }
            String prefix = key.toString();
            skew.observe("job3.max_stripe_size", hsum.size(), prefix);
            double s = 0;
            List<Row> rows = new ArrayList<>(hsum.size());
            for (Map.Entry<String, Double> e : hsum.entries().entrySet()) {
                s += e.getValue();
                rows.add(new Row(e.getKey(), e.getValue()));
            }
            if (!(s > 0)) {
                context.getCounter(Counters.ZERO_MASS_PREFIXES).increment(1);
                context.getCounter(Counters.ZERO_MASS_ROWS).increment(rows.size());
                return;
            }
            rows.sort((x, y) -> {
                int c = Double.compare(y.q, x.q);
                return c != 0 ? c : WritableComparator.compareBytes(x.bytes, 0, x.bytes.length, y.bytes, 0, y.bytes.length);
            });
            for (Row row : rows) {
                if (row.q == 0) {
                    context.getCounter(Counters.ZERO_SCORE_ROWS).increment(1);
                }
                outKey.set(prefix + " " + row.w3);
                outValue.set(Double.toString(row.q / s));
                context.write(outKey, outValue);
            }
            context.getCounter(Counters.OUTPUT_ROWS).increment(rows.size());
            context.getCounter(Counters.OUTPUT_PREFIXES).increment(1);
        }

        @Override
        protected void cleanup(Context context) throws IOException {
            skew.write(context);
        }
    }

    public static Job create(Configuration base, Path in, Path out, Path skewDir, int reducers) throws IOException {
        Job job = JobSupport.newJob(base, "job3-normalize-stripes", skewDir);
        job.setInputFormatClass(SequenceFileInputFormat.class);
        job.setMapperClass(QMapper.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(QStripe.class);
        job.setPartitionerClass(BoundaryPartitioner.ForText.class);
        job.setSortComparatorClass(Text.Comparator.class);
        job.setGroupingComparatorClass(Text.Comparator.class);
        if (Settings.aggregate(job.getConfiguration())) {
            job.setCombinerClass(QCombiner.class);
            job.setCombinerKeyGroupingComparatorClass(Text.Comparator.class);
        }
        job.setReducerClass(QReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        job.setNumReduceTasks(reducers);
        FileInputFormat.addInputPath(job, in);
        FileOutputFormat.setOutputPath(job, out);
        return job;
    }
}
