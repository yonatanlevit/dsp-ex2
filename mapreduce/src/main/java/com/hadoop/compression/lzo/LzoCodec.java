package com.hadoop.compression.lzo;

/**
 * The corpus SequenceFile header names this codec class. EMR 7 does not guarantee that
 * hadoop-lzo (and its native library) is installed, so this pure-Java implementation of the
 * same block format is bundled in the job jar, and the jobs run with the user classpath first.
 */
public class LzoCodec extends io.airlift.compress.lzo.LzoCodec {
}
