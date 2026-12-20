package dsp.ex2.common;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.JobContext;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;

/**
 * Input formats for the corpus. With {@code dsp.max.splits = k > 0} only k evenly spaced splits
 * are read, which gives a cheap but representative test input (the 3-gram corpus is one 122 GB
 * file, so a "single file" test is not available).
 */
public final class SampledInputFormats {

    private SampledInputFormats() {
    }

    static List<InputSplit> evenlySpaced(List<InputSplit> all, int k) {
        if (k <= 0 || k >= all.size()) {
            return all;
        }
        List<InputSplit> out = new ArrayList<>(k);
        for (int i = 0; i < k; i++) {
            out.add(all.get((int) ((long) i * all.size() / k)));
        }
        return out;
    }

    public static class Sequence extends SequenceFileInputFormat<LongWritable, Text> {
        @Override
        public List<InputSplit> getSplits(JobContext job) throws IOException {
            return evenlySpaced(super.getSplits(job), job.getConfiguration().getInt(Settings.MAX_SPLITS, 0));
        }
    }

    public static class Lines extends TextInputFormat {
        @Override
        public List<InputSplit> getSplits(JobContext job) throws IOException {
            return evenlySpaced(super.getSplits(job), job.getConfiguration().getInt(Settings.MAX_SPLITS, 0));
        }
    }
}
