package dsp.ex2.common;

public enum Counters {
    ROWS_READ,
    ROWS_MALFORMED,
    ROWS_STOP_WORD,
    ROWS_PUNCTUATION,
    ROWS_KEPT,
    /** Trigram instances after filtering, in the whole corpus and in each half. */
    N,
    N0,
    N1,
    DISTINCT_TRIGRAMS,
    /** Trigrams whose whole-corpus count r has N_r^0 + N_r^1 = 0. */
    EMPTY_DENOMINATOR,
    SCORED_TRIGRAMS,
    ZERO_MASS_PREFIXES,
    ZERO_MASS_ROWS,
    ZERO_SCORE_ROWS,
    OUTPUT_PREFIXES,
    OUTPUT_ROWS
}
