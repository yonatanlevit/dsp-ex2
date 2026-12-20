package dsp.ex2.common;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.SequenceFile;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.util.ReflectionUtils;

/**
 * Range-partition boundaries on the prefix w1w2, compared as UTF-8 bytes. Partition i receives
 * the prefixes p with b[i-1] <= p < b[i]. Written and read by our own code, for pairs and stripes.
 */
public final class Boundaries {

    private Boundaries() {
    }

    /**
     * Samples prefixes (the keys of Job 2's SequenceFile output) from at most {@code maxFiles}
     * files, reading {@code perPosition} records at {@code positions} evenly spaced sync points
     * per file, up to {@code cap} samples in total. Job 2 partitions by r, so every file spans
     * the whole prefix range.
     */
    public static TreeSet<Text> sample(Configuration conf, Path dir, int maxFiles, int positions,
                                       int perPosition, int cap) throws IOException {
        FileSystem fs = dir.getFileSystem(conf);
        List<FileStatus> files = new ArrayList<>();
        for (FileStatus st : fs.listStatus(dir)) {
            if (st.isFile() && st.getPath().getName().startsWith("part-") && st.getLen() > 0) {
                files.add(st);
            }
        }
        files.sort((a, b) -> a.getPath().getName().compareTo(b.getPath().getName()));
        List<FileStatus> chosen = new ArrayList<>();
        int k = Math.min(maxFiles, files.size());
        for (int i = 0; i < k; i++) {
            chosen.add(files.get((int) ((long) i * files.size() / k)));
        }

        TreeSet<Text> samples = new TreeSet<>();
        for (FileStatus st : chosen) {
            try (SequenceFile.Reader reader = new SequenceFile.Reader(conf, SequenceFile.Reader.file(st.getPath()))) {
                Text key = new Text();
                Writable value = (Writable) ReflectionUtils.newInstance(reader.getValueClass(), conf);
                long len = st.getLen();
                for (int p = 0; p < positions && samples.size() < cap; p++) {
                    if (p > 0) {
                        reader.sync(len * p / positions);
                    }
                    for (int j = 0; j < perPosition && samples.size() < cap; j++) {
                        if (!reader.next(key, value)) {
                            break;
                        }
                        samples.add(new Text(key));
                    }
                }
            }
        }
        return samples;
    }

    /**
     * Picks distinct, strictly increasing boundaries for at most {@code reducers} partitions.
     * Returns fewer than reducers - 1 boundaries when there are too few distinct samples.
     */
    public static List<Text> choose(TreeSet<Text> distinctSamples, int reducers) {
        List<Text> sorted = new ArrayList<>(distinctSamples);
        List<Text> out = new ArrayList<>();
        if (sorted.isEmpty() || reducers <= 1) {
            return out;
        }
        int r = Math.min(reducers, sorted.size() + 1);
        for (int i = 1; i < r; i++) {
            Text b = sorted.get((int) ((long) i * sorted.size() / r));
            if (out.isEmpty() || out.get(out.size() - 1).compareTo(b) < 0) {
                out.add(b);
            }
        }
        return out;
    }

    public static void write(Configuration conf, Path file, List<Text> boundaries) throws IOException {
        FileSystem fs = file.getFileSystem(conf);
        try (DataOutputStream out = fs.create(file, true)) {
            out.writeInt(boundaries.size());
            for (Text b : boundaries) {
                b.write(out);
            }
        }
    }

    public static Text[] read(Configuration conf, Path file) throws IOException {
        FileSystem fs = file.getFileSystem(conf);
        try (DataInputStream in = fs.open(file)) {
            int n = in.readInt();
            Text[] out = new Text[n];
            for (int i = 0; i < n; i++) {
                out[i] = new Text();
                out[i].readFields(in);
            }
            return out;
        }
    }

    /** Number of boundaries <= prefix, i.e. the partition index. */
    public static int partitionOf(Text[] boundaries, Text prefix) {
        int lo = 0;
        int hi = boundaries.length;
        while (lo < hi) {
            int mid = (lo + hi) >>> 1;
            if (boundaries[mid].compareTo(prefix) <= 0) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }
}
