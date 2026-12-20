package dsp.ex2.common;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.TaskAttemptContext;

/**
 * Tracks per-task maxima (largest r group, prefix, stripe) and writes them to a side file in
 * cleanup(). Counters only sum, so the driver takes the maximum over these files.
 */
public final class SkewRecorder {

    private final Map<String, Long> max = new LinkedHashMap<>();
    private final Map<String, String> detail = new LinkedHashMap<>();

    public void observe(String metric, long value, String what) {
        Long cur = max.get(metric);
        if (cur == null || value > cur) {
            max.put(metric, value);
            detail.put(metric, what);
        }
    }

    public void write(TaskAttemptContext context) throws IOException {
        Configuration conf = context.getConfiguration();
        String dir = conf.get(Settings.SKEW_DIR, "");
        if (dir.isEmpty() || max.isEmpty()) {
            return;
        }
        Path file = new Path(dir, context.getTaskAttemptID().toString());
        FileSystem fs = file.getFileSystem(conf);
        try (PrintWriter out = new PrintWriter(new OutputStreamWriter(fs.create(file, true), StandardCharsets.UTF_8))) {
            for (Map.Entry<String, Long> e : max.entrySet()) {
                out.println(e.getKey() + "\t" + e.getValue() + "\t" + detail.get(e.getKey()).replace('\t', ' ').replace('\n', ' '));
            }
        }
    }
}
