package dsp.ex2.pairs;

import java.io.IOException;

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
import dsp.ex2.common.TokenFilter;
import dsp.ex2.common.YearSplit;

/**
 * Job 1, pairs: key "w1 w2 w3", value (c0, c1). Output: trigram -> (r0, r1).
 * Partitioner: hash of the trigram. Sort, grouping and combiner grouping: Text byte order.
 */
public final class CountJob {

    private CountJob() {
    }

    public static class CountMapper extends Mapper<LongWritable, Text, Text, CountPair> {

        private final NgramRow row = new NgramRow();
        private final Text outKey = new Text();
        private final CountPair outValue = new CountPair();
        private TokenFilter filter;
        private boolean aggregate;

        // In-mapper aggregation of adjacent rows: one trigram's running counts, never a table.
        private String current;
        private long c0;
        private long c1;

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

            if (!aggregate) {
                emit(row.ngram, a, b, context);
                return;
            }
            if (row.ngram.equals(current)) {
                c0 += a;
                c1 += b;
            } else {
                flush(context);
                current = row.ngram;
                c0 = a;
                c1 = b;
            }
        }

        @Override
        protected void cleanup(Context context) throws IOException, InterruptedException {
            flush(context);
        }

        private void flush(Context context) throws IOException, InterruptedException {
            if (current != null) {
                emit(current, c0, c1, context);
                current = null;
            }
        }

        private void emit(String trigram, long a, long b, Context context) throws IOException, InterruptedException {
            outKey.set(trigram);
            outValue.set(a, b);
            context.write(outKey, outValue);
        }
    }

    public static class SumCombiner extends Reducer<Text, CountPair, Text, CountPair> {
        private final CountPair out = new CountPair();

        @Override
        protected void reduce(Text key, Iterable<CountPair> values, Context context) throws IOException, InterruptedException {
            long a = 0;
            long b = 0;
            for (CountPair v : values) {
                a += v.c0;
                b += v.c1;
            }
            out.set(a, b);
            context.write(key, out);
        }
    }

    public static class CountReducer extends Reducer<Text, CountPair, Text, CountPair> {
        private final CountPair out = new CountPair();

        @Override
        protected void reduce(Text key, Iterable<CountPair> values, Context context) throws IOException, InterruptedException {
            long r0 = 0;
            long r1 = 0;
            for (CountPair v : values) {
                r0 += v.c0;
                r1 += v.c1;
            }
            out.set(r0, r1);
            context.write(key, out);
            context.getCounter(Counters.N0).increment(r0);
            context.getCounter(Counters.N1).increment(r1);
            context.getCounter(Counters.N).increment(r0 + r1);
            context.getCounter(Counters.DISTINCT_TRIGRAMS).increment(1);
        }
    }

    public static Job create(Configuration base, Path in, Path out, Path skewDir, int reducers,
                             Class<? extends org.apache.hadoop.mapreduce.InputFormat> inputFormat) throws IOException {
        Job job = JobSupport.newJob(base, "job1-count-pairs", skewDir);
        job.setInputFormatClass(inputFormat);
        job.setMapperClass(CountMapper.class);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(CountPair.class);
        job.setPartitionerClass(HashPartitioner.class);
        job.setSortComparatorClass(Text.Comparator.class);
        job.setGroupingComparatorClass(Text.Comparator.class);
        if (Settings.aggregate(job.getConfiguration())) {
            job.setCombinerClass(SumCombiner.class);
            job.setCombinerKeyGroupingComparatorClass(Text.Comparator.class);
        }
        job.setReducerClass(CountReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(CountPair.class);
        job.setNumReduceTasks(reducers);
        JobSupport.sequenceFileIo(job, in, out);
        return job;
    }
}
