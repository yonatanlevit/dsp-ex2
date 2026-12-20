package dsp.ex2.common;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

/**
 * Drops trigrams that contain a stop word (matched case-insensitively) or a token that has
 * no letters and no digits (pure punctuation). Tokens themselves are never modified.
 */
public final class TokenFilter {

    public enum Verdict { KEEP, STOP_WORD, PUNCTUATION }

    public static final String STOP_WORDS_RESOURCE = "/eng-stopwords.txt";

    private final Set<String> stopWords;

    public TokenFilter(Set<String> lowerCaseStopWords) {
        this.stopWords = lowerCaseStopWords;
    }

    public static TokenFilter fromClasspath() throws IOException {
        try (InputStream in = TokenFilter.class.getResourceAsStream(STOP_WORDS_RESOURCE)) {
            if (in == null) {
                throw new IOException("Missing resource " + STOP_WORDS_RESOURCE);
            }
            Set<String> words = new HashSet<>();
            BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
            String line;
            while ((line = reader.readLine()) != null) {
                String word = line.trim();
                if (!word.isEmpty()) {
                    words.add(word.toLowerCase(Locale.ROOT));
                }
            }
            return new TokenFilter(words);
        }
    }

    public Verdict check(String w1, String w2, String w3) {
        if (isStopWord(w1) || isStopWord(w2) || isStopWord(w3)) {
            return Verdict.STOP_WORD;
        }
        if (!hasLetterOrDigit(w1) || !hasLetterOrDigit(w2) || !hasLetterOrDigit(w3)) {
            return Verdict.PUNCTUATION;
        }
        return Verdict.KEEP;
    }

    public boolean isStopWord(String token) {
        return stopWords.contains(token.toLowerCase(Locale.ROOT));
    }

    public static boolean hasLetterOrDigit(String token) {
        for (int i = 0; i < token.length(); ) {
            int cp = token.codePointAt(i);
            if (Character.isLetterOrDigit(cp)) {
                return true;
            }
            i += Character.charCount(cp);
        }
        return false;
    }
}
