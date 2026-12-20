package dsp.ex2.common;

/**
 * One corpus row: {@code w1 w2 w3 TAB year TAB match_count TAB page_count TAB volume_count}.
 * Only the n-gram, the year and the match count are used.
 */
public final class NgramRow {

    public String ngram;
    public String w1;
    public String w2;
    public String w3;
    public int year;
    public long count;

    /** Returns false for rows that are not a three-token n-gram with a numeric year and count. */
    public boolean parse(String line) {
        int t1 = line.indexOf('\t');
        if (t1 <= 0) {
            return false;
        }
        int t2 = line.indexOf('\t', t1 + 1);
        if (t2 < 0) {
            return false;
        }
        int t3 = line.indexOf('\t', t2 + 1);
        int countEnd = t3 < 0 ? line.length() : t3;

        String gram = line.substring(0, t1);
        int s1 = gram.indexOf(' ');
        if (s1 <= 0) {
            return false;
        }
        int s2 = gram.indexOf(' ', s1 + 1);
        if (s2 <= s1 + 1 || s2 == gram.length() - 1 || gram.indexOf(' ', s2 + 1) >= 0) {
            return false;
        }
        try {
            year = Integer.parseInt(line.substring(t1 + 1, t2));
            count = Long.parseLong(line.substring(t2 + 1, countEnd));
        } catch (NumberFormatException e) {
            return false;
        }
        if (count < 0) {
            return false;
        }
        ngram = gram;
        w1 = gram.substring(0, s1);
        w2 = gram.substring(s1 + 1, s2);
        w3 = gram.substring(s2 + 1);
        return true;
    }

    public String prefix() {
        return w1 + " " + w2;
    }
}
