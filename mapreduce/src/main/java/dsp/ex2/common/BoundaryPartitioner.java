package dsp.ex2.common;

import java.io.IOException;
import java.io.UncheckedIOException;

import org.apache.hadoop.conf.Configurable;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Partitioner;

/** Range partitioner on the prefix, shared by the pairs and stripes Job 3. */
public abstract class BoundaryPartitioner<K, V> extends Partitioner<K, V> implements Configurable {

    private Configuration conf;
    private Text[] boundaries = new Text[0];

    protected abstract Text prefixOf(K key);

    @Override
    public void setConf(Configuration conf) {
        this.conf = conf;
        String file = conf.get(Settings.BOUNDARIES, "");
        try {
            boundaries = file.isEmpty() ? new Text[0] : Boundaries.read(conf, new Path(file));
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read boundaries " + file, e);
        }
    }

    @Override
    public Configuration getConf() {
        return conf;
    }

    @Override
    public int getPartition(K key, V value, int numPartitions) {
        return Math.min(Boundaries.partitionOf(boundaries, prefixOf(key)), numPartitions - 1);
    }

    public static class ForPrefixKey<V> extends BoundaryPartitioner<PrefixKey, V> {
        @Override
        protected Text prefixOf(PrefixKey key) {
            return key.prefix;
        }
    }

    public static class ForText<V> extends BoundaryPartitioner<Text, V> {
        @Override
        protected Text prefixOf(Text key) {
            return key;
        }
    }
}
