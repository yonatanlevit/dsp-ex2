package dsp.ex2.common;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.SequenceFile;
import org.apache.hadoop.io.compress.DefaultCodec;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.SequenceFileOutputFormat;

/** Settings shared by every job. */
public final class JobSupport {

    private JobSupport() {
    }

    public static Job newJob(Configuration base, String name, Path skewDir) throws IOException {
        Configuration conf = new Configuration(base);
        conf.set(Settings.SKEW_DIR, skewDir.toString());
        // The bundled pure-Java LZO codec must win over any hadoop-lzo on the cluster classpath.
        conf.setBoolean("mapreduce.job.user.classpath.first", true);
        Job job = Job.getInstance(conf, name);
        job.setJarByClass(JobSupport.class);
        return job;
    }

    public static void sequenceFileIo(Job job, Path in, Path out) throws IOException {
        FileInputFormat.addInputPath(job, in);
        FileOutputFormat.setOutputPath(job, out);
        job.setOutputFormatClass(SequenceFileOutputFormat.class);
        FileOutputFormat.setCompressOutput(job, true);
        FileOutputFormat.setOutputCompressorClass(job, DefaultCodec.class);
        SequenceFileOutputFormat.setOutputCompressionType(job, SequenceFile.CompressionType.BLOCK);
    }
}
