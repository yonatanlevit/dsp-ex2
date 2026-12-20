package dsp.ex2.stripes;

import java.io.IOException;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.partition.HashPartitioner;

import dsp.ex2.common.CountPair;
import dsp.ex2.common.Counters;
import dsp.ex2.common.JobSupport;
import dsp.ex2.common.NgramRow;
import dsp.ex2.common.Settings;
import dsp.ex2.common.SkewRecorder;
import dsp.ex2.common.Stripe;
import dsp.ex2.common.TokenFilter;
import dsp.ex2.common.YearSplit;

/**
 * Job 1, stripes: key "w1 w2", value Stripe{w3 -> (c0, c1)}. Output: trigram -> (r0, r1), the same
 * format as the pairs version so Job 2 is shared. Partitioner: hash of the prefix. Sort, grouping
 * and combiner grouping: Text byte order.
 */
public final class CountJob {

    private CountJob() {
    }

    public static class StripeMapper extends Mapper<LongWritable, Text, Text, Stripe> {

        private final NgramRow row = new NgramRow();
        private final Text outKey = new Text();
        private final Stripe stripe = new Stripe();
        private TokenFilter filter;
        private boolean aggregate;

        // In-mapper aggregation of adjacent rows: a partial stripe of the current prefix only,
        // which is a subset of that prefix's Hsum.
        private String current;

        @Override
        protected void setup(Context context) throws IOException {
            filter = TokenFilter.fromClasspath();
            aggregate = Settings.aggregate(context.getConfiguration());
        }

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            context.getCounter(Counters.ROWS_READ).increment(1);
            if (!row.parse(value.toString())) {
                context.getCounter(Counters.ROWS_MALFORMED).increment(1);
                return;
            }
            TokenFilter.Verdict verdict = filter.check(row.w1, row.w2, row.w3);
            if (verdict != TokenFilter.Verdict.KEEP) {
                context.getCounter(verdict == TokenFilter.Verdict.STOP_WORD
                        ? Counters.ROWS_STOP_WORD : Counters.ROWS_PUNCTUATION).increment(1);
                return;
            }
            context.getCounter(Counters.ROWS_KEPT).increment(1);
            long a = YearSplit.part(row.year) == 0 ? row.count : 0;
            long b = row.count - a;
            String prefix = row.prefix();

            if (!aggregate) {
                stripe.clear();
                stripe.add(row.w3, a, b);
                outKey.set(prefix);
                context.write(outKey, stripe);
                return;
            }
            if (!prefix.equals(current)) {
                flush(context);
                current = prefix;
            }
            stripe.add(row.w3, a, b);
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            flush(context);
        }

        private void flush(Context context) throws IOException, InterruptedException {
            if (current != null && stripe.size() > 0) {
                outKey.set(current);
                context.write(outKey, stripe);
            }
            stripe.clear();
            current = null;
        }
    }

    public static class StripeCombiner extends Reducer<Text, Stripe, Text, Stripe> {
        private final Stripe hsum = new Stripe();

        @Override
        protected void reduce(Text key, Iterable<Stripe> values, Context context) throws IOException, InterruptedException {
            hsum.clear();
            for (Stripe s : values) {
                hsum.merge(s);
            }
            context.write(key, hsum);
        }
    }

    public static class StripeReducer extends Reducer<Text, Stripe, Text, CountPair> {
        private final Stripe hsum = new Stripe();
        private final Text outKey = new Text();
        private final CountPair out = new CountPair();
        private final SkewRecorder skew = new SkewRecorder();

        @Override
        protected void reduce(Text key, Iterable<Stripe> values, Context context) throws IOException, InterruptedException {
            hsum.clear();
            for (Stripe s : values) {
                hsum.merge(s);
            }
            String prefix = key.toString();
            skew.observe("job1.max_stripe_size", hsum.size(), prefix);
            for (Map.Entry<String, long[]> e : hsum.entries().entrySet()) {
                long r0 = e.getValue()[0];
                long r1 = e.getValue()[1];
                outKey.set(prefix + " " + e.getKey());
                out.set(r0, r1);
                context.write(outKey, out);
                context.getCounter(Counters.N0).increment(r0);
                context.getCounter(Counters.N1).increment(r1);
                context.getCounter(Counters.N).increment(r0 + r1);
                context.getCounter(Counters.DISTINCT_TRIGRAMS).increment(1);
            }
        }

        @Override
        protected void cleanup(Context context) throws IOException {
            skew.write(context);
        }
    }

    public static Job create(Configuration base, Path in, Path out, Path skewDir, int reducers,
                             Class<? extends org.apache.hadoop.mapreduce.InputFormat> inputFormat) throws IOException {
        Job job = JobSupport.newJob(base, "job1-count-stripes", skewDir);
        job.setInputFormatClass(inputFormat);
        job.setMapperClass(StripeMapper.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Stripe.class);
        job.setPartitionerClass(HashPartitioner.class);
        job.setSortComparatorClass(Text.Comparator.class);
        job.setGroupingComparatorClass(Text.Comparator.class);
        if (Settings.aggregate(job.getConfiguration())) {
            job.setCombinerClass(StripeCombiner.class);
            job.setCombinerKeyGroupingComparatorClass(Text.Comparator.class);
        }
        job.setReducerClass(StripeReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(CountPair.class);
        job.setNumReduceTasks(reducers);
        JobSupport.sequenceFileIo(job, in, out);
        return job;
    }
}
