package dsp.ex2.common;

/** Corpus halves for deleted estimation: even publication years form part 0, odd years part 1. */
public final class YearSplit {

    private YearSplit() {
    }

    public static int part(int year) {
        return Math.floorMod(year, 2);
    }
}
