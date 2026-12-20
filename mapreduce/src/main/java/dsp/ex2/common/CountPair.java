package dsp.ex2.common;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Writable;
import org.apache.hadoop.io.WritableUtils;

/** Occurrence counts of one trigram in corpus part 0 and part 1. */
public class CountPair implements Writable {

    public long c0;
    public long c1;

    public CountPair() {
    }

    public CountPair(long c0, long c1) {
        this.c0 = c0;
        this.c1 = c1;
    }

    public void set(long c0, long c1) {
        this.c0 = c0;
        this.c1 = c1;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        WritableUtils.writeVLong(out, c0);
        WritableUtils.writeVLong(out, c1);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        c0 = WritableUtils.readVLong(in);
        c1 = WritableUtils.readVLong(in);
    }

    @Override
    public String toString() {
        return c0 + "\t" + c1;
    }
}
