# Analysis: top 5 next words for 10 word pairs

Source: the full-corpus pairs output (run `full-agg-v1`, 7,534,145 rows). The stripes output has the same rows in the same order, with probabilities equal within 1e-9.

Each probability is P(w3 | w1 w2): the deleted-estimation score of the trigram, normalized over all continuations of the prefix in the output. Every prefix below has at least 5 continuations. The number of continuations is given in parentheses.

## The 10 pairs

### 1. "Harry Potter" (17 continuations)

| w3 | P |
|---|---:|
| books | 0.3938 |
| series | 0.1938 |
| book | 0.1117 |
| novels | 0.0445 |
| stories | 0.0412 |

**Reasonable.** All five are what a person would predict, in a sensible order.

### 2. "artificial intelligence" (51)

| w3 | P |
|---|---:|
| techniques | 0.1414 |
| research | 0.1406 |
| systems | 0.0929 |
| applications | 0.0610 |
| approach | 0.0477 |

**Reasonable.** These are typical noun-compound continuations from technical writing.

### 3. "climate change" (60)

| w3 | P |
|---|---:|
| impacts | 0.0903 |
| scenarios | 0.0780 |
| policy | 0.0742 |
| issue | 0.0557 |
| negotiations | 0.0449 |

**Reasonable.**

### 4. "ice cream" (311)

| w3 | P |
|---|---:|
| parlor | 0.0712 |
| cones | 0.0622 |
| soda | 0.0344 |
| maker | 0.0338 |
| freezer | 0.0283 |

**Mostly reasonable, but "cone" is missing.** "ice cream cone" occurs 13,599 times. No trigram has a per-half count of exactly 13,599, so it falls under the instructed empty-denominator skip (see the general observations below). The plural "cones", with a smaller and more common count, ranks second instead.

### 5. "Holy Spirit" (558)

| w3 | P |
|---|---:|
| came | 0.0351 |
| does | 0.0264 |
| descended | 0.0247 |
| proceeds | 0.0238 |
| comes | 0.0210 |

**Reasonable.** These verbs follow the subject as in theological and biblical text.

### 6. "Prime Minister" (1,012)

| w3 | P |
|---|---:|
| said | 0.0181 |
| Margaret | 0.0180 |
| Harold | 0.0157 |
| John | 0.0127 |
| Neville | 0.0126 |

**Reasonable.** "said", followed by first names of British prime ministers (Thatcher, Wilson/Macmillan, Major, Chamberlain). The distribution is flat because many names compete.

### 7. "Supreme Court" (1,482)

| w3 | P |
|---|---:|
| justices | 0.0343 |
| shall | 0.0236 |
| ruling | 0.0219 |
| Decisions | 0.0165 |
| stated | 0.0147 |

**Reasonable, with one gap.** "decision" (80,884 occurrences) is skipped for an empty denominator, while the capitalized "Decisions", from titles such as "Supreme Court Decisions", survives because counts are case-sensitive.

### 8. "World War" (688)

| w3 | P |
|---|---:|
| ll | 0.1437 |
| l | 0.0535 |
| H | 0.0448 |
| period | 0.0278 |
| 2 | 0.0274 |

**Not reasonable as written, although the signal is right.**
- "ll", "l" and "H" are OCR misreadings of "II" and "I" in scanned books.
- The real "World War II" (2,498,110 occurrences) is skipped for an empty denominator.
- "World War I" is removed earlier, because "I" is in the stop-word list.
- So the model ranks OCR variants of the right answer at the top.

### 9. "United States" (9,404)

| w3 | P |
|---|---:|
| citizens | 0.0059 |
| took | 0.0048 |
| marshal | 0.0046 |
| flag | 0.0039 |
| agreed | 0.0033 |

**Weak.** Plausible words, but the most frequent continuations ("Army" with 240,227 occurrences, "government" with 237,239, "Senate" with 203,327, and so on) are all skipped, so the remaining distribution is flat and uninformative.

### 10. "New York" (9,680)

| w3 | P |
|---|---:|
| Yankees | 0.0069 |
| Volunteers | 0.0045 |
| market | 0.0041 |
| society | 0.0040 |
| Legislature | 0.0037 |

**Weak, for the same reason.** "New York City" (3,188,620 occurrences), "New York Times" (2,066,373) and "New York State" (779,995) are all skipped for an empty denominator. The list that remains is reasonable but misses the obvious answers.

## General observations

- **The empty-denominator rule removes exactly the most frequent continuations.**
  - The rule, as instructed: r is the whole-corpus count, and trigrams with N_r^0 + N_r^1 = 0 are skipped.
  - A frequent trigram's r is large and almost unique, and the corpus halves hold only about r/2 of it, so no trigram has r as a per-half count.
  - Measured on the full Job 1 output: all 201 trigrams with r ≥ 100,000 are skipped, and in total 6,908 trigrams are skipped.
  - This is the main reason the top-5 lists for very common prefixes ("New York", "United States", "World War") look wrong. A per-half lookup (N_{r0}^0 and T_{r0}^01 with r0, N_{r1}^1 and T_{r1}^10 with r1) would always be defined.
- **Deleted estimation scores a trigram only by its count r.**
  - Within a prefix, the ranking is a ranking by r, except where q_r is not monotone in r.
  - For large r, few trigrams share each r, so q_r rests on very little data and is noisy. That is why flat or slightly reordered tails appear (for example "Margaret" vs "said").
- **Case-sensitive counts split variants** ("Decisions" vs "decision", "Cold War" vs "cold war"). This is a consequence of keeping tokens as they are.
- **OCR noise** ("ll", "l", "H" for "II"/"I") gets through: these tokens contain letters, so neither the stop-word list nor our punctuation rule removes them.
- **For mid-frequency prefixes** ("Harry Potter", "artificial intelligence", "climate change", "ice cream", "Holy Spirit") the system makes reasonable decisions.
