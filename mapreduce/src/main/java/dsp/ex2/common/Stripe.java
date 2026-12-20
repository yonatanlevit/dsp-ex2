package dsp.ex2.common;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.io.WritableUtils;

/** Stripe of one prefix w1w2: next word w3 -> (count in part 0, count in part 1). */
public class Stripe implements Writable {

    private final Map<String, long[]> counts = new HashMap<>();

    public void add(String w3, long c0, long c1) {
        long[] cell = counts.get(w3);
        if (cell == null) {
            counts.put(w3, new long[] {c0, c1});
        } else {
            cell[0] += c0;
            cell[1] += c1;
        }
    }

    public void merge(Stripe other) {
        for (Map.Entry<String, long[]> e : other.counts.entrySet()) {
            add(e.getKey(), e.getValue()[0], e.getValue()[1]);
        }
    }

    public Map<String, long[]> entries() {
        return counts;
    }

    public int size() {
        return counts.size();
    }

    public void clear() {
        counts.clear();
    }

    @Override
    public void write(DataOutput out) throws IOException {
        WritableUtils.writeVInt(out, counts.size());
        for (Map.Entry<String, long[]> e : counts.entrySet()) {
            Text.writeString(out, e.getKey());
            WritableUtils.writeVLong(out, e.getValue()[0]);
            WritableUtils.writeVLong(out, e.getValue()[1]);
        }
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        counts.clear();
        int n = WritableUtils.readVInt(in);
        for (int i = 0; i < n; i++) {
            String w3 = Text.readString(in);
            long c0 = WritableUtils.readVLong(in);
            long c1 = WritableUtils.readVLong(in);
            counts.put(w3, new long[] {c0, c1});
        }
    }
}
