package dsp.ex2.common;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.io.WritableUtils;

/**
 * Job 2 value, a tagged union that carries its own type so the reducer never depends on the
 * key changing during iteration. STATS(count, sum) adds count to A = N_r^0 + N_r^1 and sum to
 * B = T_r^01 + T_r^10. TRIGRAM(trigram) is a trigram whose whole-corpus count is r.
 */
public class EstValue implements Writable {

    public byte type;
    public long count;
    public long sum;
    public final Text trigram = new Text();

    public void setStats(long count, long sum) {
        this.type = RTagKey.STATS;
        this.count = count;
        this.sum = sum;
    }

    public void setTrigram(Text trigram) {
        this.type = RTagKey.TRIGRAM;
        this.trigram.set(trigram);
    }

    public boolean isStats() {
        return type == RTagKey.STATS;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeByte(type);
        if (type == RTagKey.STATS) {
            WritableUtils.writeVLong(out, count);
            WritableUtils.writeVLong(out, sum);
        } else {
            trigram.write(out);
        }
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        type = in.readByte();
        if (type == RTagKey.STATS) {
            count = WritableUtils.readVLong(in);
            sum = WritableUtils.readVLong(in);
        } else {
            trigram.readFields(in);
        }
    }
}
