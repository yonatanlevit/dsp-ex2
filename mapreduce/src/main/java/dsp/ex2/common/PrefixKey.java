package dsp.ex2.common;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.io.WritableUtils;

/**
 * Pairs Job 3 key: (prefix, tag, q, w3). Sort order: prefix ascending (UTF-8 bytes), STAR before
 * REC, q descending, w3 ascending (UTF-8 bytes). Reducers group by prefix only, so one reduce call
 * first sums the STAR values and then streams the prefix's continuations in output order.
 */
public class PrefixKey implements WritableComparable<PrefixKey> {

    public static final byte STAR = 0;
    public static final byte REC = 1;

    public final Text prefix = new Text();
    public byte tag;
    public double q;
    public final Text w3 = new Text();

    public void setStar(Text prefix) {
        this.prefix.set(prefix);
        this.tag = STAR;
        this.q = 0.0;
        this.w3.clear();
    }

    public void setRec(Text prefix, double q, Text w3) {
        this.prefix.set(prefix);
        this.tag = REC;
        this.q = q;
        this.w3.set(w3);
    }

    @Override
    public void write(DataOutput out) throws IOException {
        prefix.write(out);
        out.writeByte(tag);
        out.writeDouble(q);
        w3.write(out);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        prefix.readFields(in);
        tag = in.readByte();
        q = in.readDouble();
        w3.readFields(in);
    }

    @Override
    public int compareTo(PrefixKey o) {
        int c = prefix.compareTo(o.prefix);
        if (c != 0) {
            return c;
        }
        c = Byte.compare(tag, o.tag);
        if (c != 0) {
            return c;
        }
        c = Double.compare(o.q, q);
        return c != 0 ? c : w3.compareTo(o.w3);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof PrefixKey && compareTo((PrefixKey) o) == 0;
    }

    @Override
    public int hashCode() {
        return prefix.hashCode();
    }

    @Override
    public String toString() {
        return prefix + (tag == STAR ? " *" : " " + w3 + " " + q);
    }

    /** Length of the serialized Text starting at {@code s}, including its vint header. */
    static int textSize(byte[] b, int s) {
        try {
            return WritableUtils.decodeVIntSize(b[s]) + WritableComparator.readVInt(b, s);
        } catch (IOException e) {
            throw new IllegalArgumentException(e);
        }
    }

    /** Compares two serialized Texts by their UTF-8 bytes. */
    static int compareText(byte[] b1, int s1, byte[] b2, int s2) {
        try {
            int n1 = WritableUtils.decodeVIntSize(b1[s1]);
            int n2 = WritableUtils.decodeVIntSize(b2[s2]);
            return WritableComparator.compareBytes(b1, s1 + n1, WritableComparator.readVInt(b1, s1),
                    b2, s2 + n2, WritableComparator.readVInt(b2, s2));
        } catch (IOException e) {
            throw new IllegalArgumentException(e);
        }
    }

    /** Full sort order; also the combiner grouping. */
    public static class SortComparator extends WritableComparator {
        public SortComparator() {
            super(PrefixKey.class);
        }

        @Override
        public int compare(byte[] b1, int s1, int l1, byte[] b2, int s2, int l2) {
            int c = compareText(b1, s1, b2, s2);
            if (c != 0) {
                return c;
            }
            int o1 = s1 + textSize(b1, s1);
            int o2 = s2 + textSize(b2, s2);
            c = Byte.compare(b1[o1], b2[o2]);
            if (c != 0) {
                return c;
            }
            c = Double.compare(readDouble(b2, o2 + 1), readDouble(b1, o1 + 1));
            if (c != 0) {
                return c;
            }
            return compareText(b1, o1 + 9, b2, o2 + 9);
        }
    }

    /** Reducer grouping: prefix only. */
    public static class GroupByPrefix extends WritableComparator {
        public GroupByPrefix() {
            super(PrefixKey.class);
        }

        @Override
        public int compare(byte[] b1, int s1, int l1, byte[] b2, int s2, int l2) {
            return compareText(b1, s1, b2, s2);
        }
    }
}
