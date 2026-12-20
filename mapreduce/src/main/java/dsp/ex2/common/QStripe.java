package dsp.ex2.common;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.io.WritableUtils;

/** Stripe of one prefix w1w2: next word w3 -> deleted-estimation score q. */
public class QStripe implements Writable {

    private final Map<String, Double> scores = new HashMap<>();

    /** Each trigram reaches Job 3 exactly once, so a w3 never appears twice within a prefix. */
    public void put(String w3, double q) {
        scores.put(w3, q);
    }

    public void merge(QStripe other) {
        scores.putAll(other.scores);
    }

    public Map<String, Double> entries() {
        return scores;
    }

    public int size() {
        return scores.size();
    }

    public void clear() {
        scores.clear();
    }

    @Override
    public void write(DataOutput out) throws IOException {
        WritableUtils.writeVInt(out, scores.size());
        for (Map.Entry<String, Double> e : scores.entrySet()) {
            Text.writeString(out, e.getKey());
            out.writeDouble(e.getValue());
        }
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        scores.clear();
        int n = WritableUtils.readVInt(in);
        for (int i = 0; i < n; i++) {
            String w3 = Text.readString(in);
            scores.put(w3, in.readDouble());
        }
    }
}
