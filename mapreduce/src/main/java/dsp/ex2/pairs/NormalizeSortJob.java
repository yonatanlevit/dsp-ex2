package dsp.ex2.pairs;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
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
import dsp.ex2.common.PrefixKey;
import dsp.ex2.common.ScoredWord;
import dsp.ex2.common.Settings;
import dsp.ex2.common.SkewRecorder;

/**
 * Job 3, pairs: normalize q within each prefix and order the output, with order inversion
 * and no table in memory.
 *
 * <p>Key (prefix, tag, q, w3). Sort: prefix, STAR first, q descending, w3. Partitioner: prefix
 * range boundaries. Combiner grouping: the full sort order. Reducer grouping: prefix only, so one
 * call sums the STAR values into S and then emits each continuation as q / S in output order.
 */
public final class NormalizeSortJob {

    private NormalizeSortJob() {
    }

    public static class StarMapper extends Mapper<Text, ScoredWord, PrefixKey, DoubleWritable> {
        private final PrefixKey outKey = new PrefixKey();
        private final DoubleWritable outValue = new DoubleWritable();

        @Override
        protected void map(Text prefix, ScoredWord scored, Context context) throws IOException, InterruptedException {
            outValue.set(scored.q);
            outKey.setStar(prefix);
            context.write(outKey, outValue);
            outKey.setRec(prefix, scored.q, scored.w3);
            context.write(outKey, outValue);
        }
    }

    /** Sums values per full key: STAR partial sums shrink, REC keys are unique and pass through. */
    public static class StarCombiner extends Reducer<PrefixKey, DoubleWritable, PrefixKey, DoubleWritable> {
        private final DoubleWritable out = new DoubleWritable();

        @Override
        protected void reduce(PrefixKey key, Iterable<DoubleWritable> values, Context context) throws IOException, InterruptedException {
            double sum = 0;
            for (DoubleWritable v : values) {
                sum += v.get();
            }
            out.set(sum);
            context.write(key, out);
        }
    }

    public static class NormalizeReducer extends Reducer<PrefixKey, DoubleWritable, Text, Text> {
        private final Text outKey = new Text();
        private final Text outValue = new Text();
        private final SkewRecorder skew = new SkewRecorder();

        @Override
        protected void reduce(PrefixKey key, Iterable<DoubleWritable> values, Context context) throws IOException, InterruptedException {
            double s = 0;
            long rows = 0;
            String prefix = null;
            // Hadoop deserializes each grouped record into `key`, so key.tag, key.q and key.w3
            // describe the record whose value is current.
            for (DoubleWritable v : values) {
                if (key.tag == PrefixKey.STAR) {
                    s += v.get();
                    continue;
                }
                if (prefix == null) {
                    prefix = key.prefix.toString();
                }
                rows++;
                if (!(s > 0)) {
                    context.getCounter(Counters.ZERO_MASS_ROWS).increment(1);
                    continue;
                }
                if (key.q == 0) {
                    context.getCounter(Counters.ZERO_SCORE_ROWS).increment(1);
                }
                outKey.set(prefix + " " + key.w3);
                outValue.set(Double.toString(key.q / s));
                context.write(outKey, outValue);
                context.getCounter(Counters.OUTPUT_ROWS).increment(1);
            }
            if (rows == 0) {
                return;
            }
            context.getCounter(s > 0 ? Counters.OUTPUT_PREFIXES : Counters.ZERO_MASS_PREFIXES).increment(1);
            skew.observe("job3.max_prefix_rows", rows, prefix);
        }

        @Override
        protected void cleanup(Context context) throws IOException {
            skew.write(context);
        }
    }

    public static Job create(Configuration base, Path in, Path out, Path skewDir, int reducers) throws IOException {
        Job job = JobSupport.newJob(base, "job3-normalize-pairs", skewDir);
        job.setInputFormatClass(SequenceFileInputFormat.class);
        job.setMapperClass(StarMapper.class);
        job.setMapOutputKeyClass(PrefixKey.class);
        job.setMapOutputValueClass(DoubleWritable.class);
        job.setPartitionerClass(BoundaryPartitioner.ForPrefixKey.class);
        job.setSortComparatorClass(PrefixKey.SortComparator.class);
        job.setGroupingComparatorClass(PrefixKey.GroupByPrefix.class);
        if (Settings.aggregate(job.getConfiguration())) {
            job.setCombinerClass(StarCombiner.class);
            job.setCombinerKeyGroupingComparatorClass(PrefixKey.SortComparator.class);
        }
        job.setReducerClass(NormalizeReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        job.setNumReduceTasks(reducers);
        FileInputFormat.addInputPath(job, in);
        FileOutputFormat.setOutputPath(job, out);
        return job;
    }
}
