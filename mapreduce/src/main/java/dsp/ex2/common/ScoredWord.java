package dsp.ex2.common;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;

/** Job 2 output value: a next word w3 and its score q_r = B/A. */
public class ScoredWord implements Writable {

    public final Text w3 = new Text();
    public double q;

    public void set(String w3, double q) {
        this.w3.set(w3);
        this.q = q;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        w3.write(out);
        out.writeDouble(q);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        w3.readFields(in);
        q = in.readDouble();
    }

    @Override
    public String toString() {
        return w3 + "\t" + q;
    }
}
