package dsp.ex2.common;

import org.apache.hadoop.conf.Configuration;

/** Configuration keys shared by the driver and the tasks. */
public final class Settings {

    /** Local aggregation: in-mapper merging and combiners. Off for the "without local aggregation" runs. */
    public static final String AGGREGATE = "dsp.aggregate";
    /** Use only this many evenly spaced input splits (0 = all). */
    public static final String MAX_SPLITS = "dsp.max.splits";
    /** Directory where reducers write their skew measurements. */
    public static final String SKEW_DIR = "dsp.skew.dir";
    /** Boundary file for the Job 3 range partitioner. */
    public static final String BOUNDARIES = "dsp.boundaries";

    private Settings() {
    }

    public static boolean aggregate(Configuration conf) {
        return conf.getBoolean(AGGREGATE, true);
    }
}
