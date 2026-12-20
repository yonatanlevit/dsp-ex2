package dsp.ex2.common;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.mapreduce.Partitioner;

/**
 * Job 2 key: a count r and a tag. STATS (per-part statistics for r) sorts before TRIGRAM
 * (trigrams whose whole-corpus count is r), so a reducer grouped by r sees A and B first.
 */
public class RTagKey implements WritableComparable<RTagKey> {

    public static final byte STATS = 0;
    public static final byte TRIGRAM = 1;

    public long r;
    public byte tag;

    public RTagKey() {
    }

    public RTagKey(long r, byte tag) {
        this.r = r;
        this.tag = tag;
    }

    public void set(long r, byte tag) {
        this.r = r;
        this.tag = tag;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(r);
        out.writeByte(tag);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        r = in.readLong();
        tag = in.readByte();
    }

    @Override
    public int compareTo(RTagKey o) {
        int c = Long.compare(r, o.r);
        return c != 0 ? c : Byte.compare(tag, o.tag);
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof RTagKey && compareTo((RTagKey) o) == 0;
    }

    @Override
    public int hashCode() {
        return Long.hashCode(r) * 31 + tag;
    }

    @Override
    public String toString() {
        return r + (tag == STATS ? ":STATS" : ":TRIGRAM");
    }

    /** Sort and combiner grouping: (r, tag). */
    public static class SortComparator extends WritableComparator {
        public SortComparator() {
            super(RTagKey.class);
        }

        @Override
        public int compare(byte[] b1, int s1, int l1, byte[] b2, int s2, int l2) {
            int c = Long.compare(readLong(b1, s1), readLong(b2, s2));
            return c != 0 ? c : Byte.compare(b1[s1 + 8], b2[s2 + 8]);
        }
    }

    /** Reducer grouping: r only. */
    public static class GroupByR extends WritableComparator {
        public GroupByR() {
            super(RTagKey.class);
        }

        @Override
        public int compare(byte[] b1, int s1, int l1, byte[] b2, int s2, int l2) {
            return Long.compare(readLong(b1, s1), readLong(b2, s2));
        }
    }

    /** Partition on r only, so STATS and TRIGRAM records for the same r meet. */
    public static class RPartitioner<V> extends Partitioner<RTagKey, V> {
        @Override
        public int getPartition(RTagKey key, V value, int numPartitions) {
            return (Long.hashCode(key.r) & Integer.MAX_VALUE) % numPartitions;
        }
    }
}
