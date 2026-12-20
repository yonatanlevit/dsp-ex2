package dsp.ex2;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;

import dsp.ex2.common.CountPair;
import dsp.ex2.common.Counters;
import dsp.ex2.common.EstValue;
import dsp.ex2.common.JobSupport;
import dsp.ex2.common.RTagKey;
import dsp.ex2.common.ScoredWord;
import dsp.ex2.common.Settings;
import dsp.ex2.common.SkewRecorder;

/**
 * Job 2 (shared by pairs and stripes): deleted estimation without holding anything in memory.
 *
 * <p>Key (r, tag), STATS sorting before TRIGRAM. Partitioner: r. Sort and combiner grouping:
 * (r, tag). Reducer grouping: r. One reduce call per r first sums
 * A = N_r^0 + N_r^1 and B = T_r^01 + T_r^10 from the STATS values, then scores each trigram whose
 * whole-corpus count is r with q_r = B / A. P_del = q_r / N; N cancels when Job 3 normalizes.
 */
public final class DeletedEstimationJob {

    private DeletedEstimationJob() {
    }

    public static class EstMapper extends Mapper<Text, CountPair, RTagKey, EstValue> {
        private final RTagKey outKey = new RTagKey();
        private final EstValue outValue = new EstValue();

        @Override
        protected void map(Text trigram, CountPair counts, Context context) throws IOException, InterruptedException {
            long r0 = counts.c0;
            long r1 = counts.c1;
            if (r0 > 0 && r0 == r1) {
                // Both halves contribute (1, k) at r = k: one record with the same total.
                emitStats(r0, 2, 2 * r0, context);
            } else {
                if (r0 > 0) {
                    emitStats(r0, 1, r1, context);
                }
                if (r1 > 0) {
                    emitStats(r1, 1, r0, context);
                }
            }
            outKey.set(r0 + r1, RTagKey.TRIGRAM);
            outValue.setTrigram(trigram);
            context.write(outKey, outValue);
        }

        private void emitStats(long r, long count, long sum, Context context) throws IOException, InterruptedException {
            outKey.set(r, RTagKey.STATS);
            outValue.setStats(count, sum);
            context.write(outKey, outValue);
        }
    }

    /** Grouped by the full (r, tag) key: sums STATS records, passes TRIGRAM records through. */
    public static class EstCombiner extends Reducer<RTagKey, EstValue, RTagKey, EstValue> {
        private final EstValue stats = new EstValue();

        @Override
        protected void reduce(RTagKey key, Iterable<EstValue> values, Context context) throws IOException, InterruptedException {
            if (key.tag == RTagKey.STATS) {
                long count = 0;
                long sum = 0;
                for (EstValue v : values) {
                    count += v.count;
                    sum += v.sum;
                }
                stats.setStats(count, sum);
                context.write(key, stats);
            } else {
                for (EstValue v : values) {
                    context.write(key, v);
                }
            }
        }
    }

    public static class EstReducer extends Reducer<RTagKey, EstValue, Text, ScoredWord> {
        private final Text prefix = new Text();
        private final ScoredWord out = new ScoredWord();
        private final SkewRecorder skew = new SkewRecorder();

        @Override
        protected void reduce(RTagKey key, Iterable<EstValue> values, Context context) throws IOException, InterruptedException {
            long r = key.r;
            long a = 0;
            long b = 0;
            long trigrams = 0;
            for (EstValue v : values) {
                if (v.isStats()) {
                    a += v.count;
                    b += v.sum;
                    continue;
                }
                trigrams++;
                if (a == 0) {
                    context.getCounter(Counters.EMPTY_DENOMINATOR).increment(1);
                    continue;
                }
                String gram = v.trigram.toString();
                int cut = gram.lastIndexOf(' ');
                prefix.set(gram.substring(0, cut));
                out.set(gram.substring(cut + 1), (double) b / (double) a);
                context.write(prefix, out);
                context.getCounter(Counters.SCORED_TRIGRAMS).increment(1);
            }
            if (trigrams > 0) {
                skew.observe("job2.max_r_group_trigrams", trigrams, "r=" + r);
            }
        }

        @Override
        protected void cleanup(Context context) throws IOException {
            skew.write(context);
        }
    }

    public static Job create(Configuration base, Path in, Path out, Path skewDir, int reducers) throws IOException {
        Job job = JobSupport.newJob(base, "job2-deleted-estimation", skewDir);
        job.setInputFormatClass(SequenceFileInputFormat.class);
        job.setMapperClass(EstMapper.class);
        job.setMapOutputKeyClass(RTagKey.class);
        job.setMapOutputValueClass(EstValue.class);
        job.setPartitionerClass(RTagKey.RPartitioner.class);
        job.setSortComparatorClass(RTagKey.SortComparator.class);
        job.setGroupingComparatorClass(RTagKey.GroupByR.class);
        if (Settings.aggregate(job.getConfiguration())) {
            job.setCombinerClass(EstCombiner.class);
            job.setCombinerKeyGroupingComparatorClass(RTagKey.SortComparator.class);
        }
        job.setReducerClass(EstReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(ScoredWord.class);
        job.setNumReduceTasks(reducers);
        JobSupport.sequenceFileIo(job, in, out);
        return job;
    }
}
