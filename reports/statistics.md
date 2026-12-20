# Statistics: records sent from mappers to reducers

All numbers come from Hadoop counters written by the driver (`stats.txt` and `_counters` in each run directory).

- **Records sent** is computed per map task as `MAP_OUTPUT_RECORDS - COMBINE_INPUT_RECORDS + COMBINE_OUTPUT_RECORDS`, then summed over the map tasks. This count is after local aggregation.
- **Map output bytes** (`MAP_OUTPUT_BYTES`) is the serialized map output before combining.
- **Materialized bytes** (`MAP_OUTPUT_MATERIALIZED_BYTES`, equal to `REDUCE_SHUFFLE_BYTES` here) is what was actually written for and fetched by the reducers. Map output compression was off in all runs below, so these sizes are uncompressed.
- **Distinct keys** is `REDUCE_INPUT_GROUPS`, the number of groups the reducers saw under each job's grouping (key schemas below).
- **"Without local aggregation"** (`--no-combiner`) turns off the combiners and the in-mapper merging of adjacent rows in every job.

Key schemas and grouping:

| Job | Pairs key (grouping) | Stripes key (grouping) |
|---|---|---|
| Job 1 count | `"w1 w2 w3"` (full key) | `"w1 w2"`, value = stripe of w3 (full key) |
| Job 2 deleted estimation (shared) | `(r, tag)` (grouped by r) | same |
| Job 3 normalize and order | `(prefix, tag, q, w3)` (grouped by prefix) | `"w1 w2"`, value = stripe of w3 to q (full key) |

## Run A: 8 evenly spaced splits of the corpus, all four variants

Input: `--max-splits 8` over the 3-gram file, giving 55,900,589 rows. The same input was used for all four variants.
Cluster: 3 × m4.large, emr-7.14.0, 4 reducers. Run `small-8splits-v1`.

| | Value |
|---|---|
| Rows read | 55,900,589 |
| Rows kept | 623,179 |
| Rows dropped for a stop word | 23,165,770 |
| Rows dropped for a pure-punctuation token | 13,412,624 |
| Rows dropped as malformed (empty tokens) | 18,699,016 |
| N (trigram instances kept) | 2,698,105 |
| N0 / N1 (even / odd years) | 1,367,510 / 1,330,595 |
| Distinct trigrams | 15,017 |
| Trigrams skipped for an empty denominator | 502 |
| Output rows / prefixes | 14,515 / 11,272 |
| Zero-mass prefixes | 0 |
| Zero-score rows | 0 |

### Job 1 (count)

| Variant | Map output records | Map output bytes | Records sent | Materialized bytes | Distinct keys |
|---|---:|---:|---:|---:|---:|
| pairs, with aggregation | 15,017 | 287,475 | 15,017 | 317,701 | 15,017 |
| pairs, without aggregation | 623,179 | 11,331,045 | 623,179 | 12,577,595 | 15,017 |
| stripes, with aggregation | 13,093 | 283,614 | 13,093 | 310,001 | 11,534 |
| stripes, without aggregation | 623,179 | 11,954,224 | 623,179 | 13,200,774 | 11,534 |

### Job 2 (deleted estimation, shared code)

| Variant | Map output records | Map output bytes | Records sent | Materialized bytes | Distinct keys |
|---|---:|---:|---:|---:|---:|
| pairs, with aggregation | 44,613 | 762,800 | 17,022 | 465,059 | 1,312 |
| pairs, without aggregation | 44,613 | 762,800 | 44,613 | 852,122 | 1,312 |
| stripes, with aggregation | 44,613 | 762,800 | 17,013 | 464,915 | 1,312 |
| stripes, without aggregation | 44,613 | 762,800 | 44,613 | 852,122 | 1,312 |

### Job 3 (normalize and order)

| Variant | Map output records | Map output bytes | Records sent | Materialized bytes | Distinct keys |
|---|---:|---:|---:|---:|---:|
| pairs, with aggregation | 29,030 | 909,560 | 27,495 | 923,360 | 11,272 |
| pairs, without aggregation | 29,030 | 909,560 | 29,030 | 967,716 | 11,272 |
| stripes, with aggregation | 14,515 | 375,736 | 12,980 | 386,621 | 11,272 |
| stripes, without aggregation | 14,515 | 375,736 | 14,515 | 404,862 | 11,272 |

### Skew and memory (Run A)

| Measurement | Value |
|---|---|
| Largest r group (Job 2) | 290 trigrams (r = 46) |
| Largest prefix (Job 3) | 156 continuations ("1 1") |
| Largest stripe, Job 1 stripes reducer | 164 next words ("1 1") |
| Largest stripe, Job 3 stripes reducer | 156 next words |

All four variants produced the same 14,515 output rows in the same order, with probabilities equal within a relative tolerance of 1e-9. Concatenating the part files gives a list ordered by prefix.

### Observations (Run A)

- **In Job 1, local aggregation reduces the records sent by a factor of 41** (623,179 to 15,017 for pairs). Nearly all of it comes from the in-mapper merging of adjacent rows: the corpus file is sorted by n-gram, and a trigram's yearly rows are adjacent. The combiner then has nothing left to merge (combine input = combine output = 15,017).
- **Stripes sends fewer Job 1 records than pairs** (13,093 vs 15,017) and has fewer distinct keys (11,534 prefixes vs 15,017 trigrams). The bytes are similar, because each stripe repeats its w3 strings and only saves the prefix.
- **In Job 2, the combiner shrinks the STATS records** (44,613 to about 17,000 records sent). The TRIGRAM records are unique and pass through unchanged.
- **Pairs Job 3 sends twice the map output of stripes Job 3** (29,030 vs 14,515 records). This is the cost of order inversion: every continuation also emits a STAR record. The combiner removes only part of the STAR records, because in this sample most prefixes have a single continuation within a map task.
- **Run A is a small, contiguous sample** (8 chunks of a sorted file), so the effect of the combiner across map tasks is understated. See the full-corpus run below.

## Run B: full corpus, with aggregation

Input: the whole 3-gram file, 12,368,376,963 rows, read as 456 splits of 256 MB (`--split-mb 256`).
Cluster: 9 × m4.large (1 master, 8 core), emr-7.14.0, 16 reducers. Run `full-agg-v1`. Pairs ran first, then stripes, on the same cluster.

| | Value |
|---|---|
| Rows read | 12,368,376,963 |
| Rows kept | 297,167,237 |
| Rows dropped for a stop word | 8,870,966,562 |
| Rows dropped for a pure-punctuation token | 1,332,048,037 |
| Rows dropped as malformed (empty tokens) | 1,868,195,127 |
| N (trigram instances kept) | 1,429,247,979 |
| N0 / N1 (even / odd years) | 723,480,826 / 705,767,153 (50.6% / 49.4%) |
| Distinct trigrams | 7,541,053 |
| Trigrams skipped for an empty denominator | 6,908 (all 201 trigrams with r ≥ 100,000 are among them) |
| Output rows / prefixes | 7,534,145 / 2,739,956 |
| Zero-mass prefixes and rows | 0 / 0 |
| Zero-score rows | 0 |

| Job | Variant | Map output records | Map output bytes | Records sent | Materialized bytes | Distinct keys | Elapsed |
|---|---|---:|---:|---:|---:|---:|---:|
| Job 1 | pairs | 7,541,068 | 179,561,136 | 7,541,068 | 194,687,048 | 7,541,053 | 45.1 min |
| Job 1 | stripes | 6,897,527 | 178,383,408 | 6,897,527 | 192,224,614 | 2,740,199 | 45.9 min |
| Job 2 | pairs | 22,410,453 | 418,339,091 | 7,606,131 | 253,498,382 | 18,023 | 46 s |
| Job 2 | stripes | 22,410,453 | 418,339,091 | 7,606,191 | 253,499,336 | 18,023 | 49 s |
| Job 3 | pairs | 15,068,290 | 532,754,048 | 12,811,030 | 487,696,523 | 2,739,956 | 48 s |
| Job 3 | stripes | 7,534,145 | 229,618,861 | 5,276,885 | 207,931,194 | 2,739,956 | 51 s |

### Skew and memory (Run B)

| Measurement | Value |
|---|---|
| Largest r group (Job 2) | 132,763 trigrams (r = 46) |
| Largest prefix (Job 3) | 9,680 continuations ("New York") |
| Largest stripe, Job 1 stripes reducer | 9,793 next words ("New York", before skips) |
| Largest stripe, Job 3 stripes reducer | 9,680 next words ("New York") |

**Memory.** The largest stripe the stripes implementation ever held in memory has under 10,000 entries (about a megabyte of Java objects). That is far below a task's heap, which supports the stripes memory assumption. Job 2 streams even its largest r group (132,763 trigrams) without storing it.

**Reducer times.** Job 1 reducer time is dominated by waiting for the 456 map tasks: reducers start early, so their reported time spans the map phase. In Jobs 2 and 3, reducers took 9.3 to 28.4 s each, with a maximum/average ratio of 1.3 to 1.6. There is no harmful skew, so no hot r group needed splitting.

**Agreement.** Pairs and stripes produced the same 7,534,145 rows in the same order. All probabilities agree within a relative tolerance of 1e-9; 2,636,735 of them differ in their last printed digits, because the two versions sum each prefix's denominator in a different order. Concatenating `part-r-00000` through `part-r-00015` is ordered by prefix (UTF-8 bytes) and, within each prefix, by probability descending.

### Observations (Run B, with aggregation)

- **Job 1:** stripes sends 8.5% fewer records than pairs (6,897,527 vs 7,541,068), and its reducers see 2.75 times fewer distinct keys (2,740,199 prefixes vs 7,541,053 trigrams). The bytes are almost equal (192 MB vs 195 MB): a stripe saves the repeated prefix but adds a vint count and repeats each w3 string.
- **Job 1 aggregation:** everything is merged in the mapper (adjacent rows). The 297 million kept rows become 7.5 million records sent. The combiner finds nothing left to merge (combine input = combine output = 7,541,068): a trigram's rows within one split are adjacent and already merged, and the few trigrams whose rows straddle two splits are in different map tasks, which only the reducer can merge (7,541,068 records sent vs 7,541,053 distinct trigrams).
- **Job 2:** the combiner reduces 22.4 million map output records to 7.6 million records sent. The STATS records for each r collapse to one per map task; the 7.5 million TRIGRAM records pass through.
- **Job 3:** pairs sends 2.4 times as many records as stripes (12.8M vs 5.3M) and 2.3 times the bytes (488 MB vs 208 MB). This is the measured price of order inversion (STAR records) in exchange for using no memory. The pairs combiner shrinks the 7,534,145 STAR records to 5,276,885 (one per prefix per map task), which is exactly the number of stripes the stripes combiner sends.
- **Runtime:** almost all of the runtime (about 45 minutes per variant) is Job 1 reading and decoding the 122 GB LZO file. The other jobs take under a minute each.

## Run C: full corpus, without aggregation

Same input and cluster as Run B (the whole file, 456 splits of 256 MB, 9 × m4.large, 16 reducers), with `--no-combiner`. Run `full-noagg-v1`.

The content counters are identical to Run B: rows, N, N0, N1, distinct trigrams, 6,908 empty-denominator trigrams, and 7,534,145 output rows. Both outputs match Run B's row for row (same order, probabilities within 1e-9).

| Job | Variant | Map output records | Map output bytes | Records sent | Materialized bytes | Distinct keys | Elapsed |
|---|---|---:|---:|---:|---:|---:|---:|
| Job 1 | pairs | 297,167,237 | 6,848,691,108 | 297,167,237 | 7,443,069,358 | 7,541,053 | 48.4 min |
| Job 1 | stripes | 297,167,237 | 7,145,858,345 | 297,167,237 | 7,740,236,595 | 2,740,199 | 47.0 min |
| Job 2 | pairs | 22,410,453 | 418,339,091 | 22,410,453 | 463,161,533 | 18,023 | 47 s |
| Job 2 | stripes | 22,410,453 | 418,339,091 | 22,410,453 | 463,161,533 | 18,023 | 47 s |
| Job 3 | pairs | 15,068,290 | 532,754,048 | 15,068,290 | 562,892,164 | 2,739,956 | 59 s |
| Job 3 | stripes | 7,534,145 | 229,618,861 | 7,534,145 | 244,688,687 | 2,739,956 | 57 s |

## Full corpus: with vs. without local aggregation (Run B vs. Run C)

Both runs read the same input: the full corpus.

| Job | Variant | Records sent, without | Records sent, with | Reduction | Shuffle bytes, without | Shuffle bytes, with | Reduction |
|---|---|---:|---:|---:|---:|---:|---:|
| Job 1 | pairs | 297,167,237 | 7,541,068 | 39.4× | 7,443,069,358 | 194,687,048 | 38.2× |
| Job 1 | stripes | 297,167,237 | 6,897,527 | 43.1× | 7,740,236,595 | 192,224,614 | 40.3× |
| Job 2 | pairs | 22,410,453 | 7,606,131 | 2.9× | 463,161,533 | 253,498,382 | 1.8× |
| Job 2 | stripes | 22,410,453 | 7,606,191 | 2.9× | 463,161,533 | 253,499,336 | 1.8× |
| Job 3 | pairs | 15,068,290 | 12,811,030 | 1.18× | 562,892,164 | 487,696,523 | 1.15× |
| Job 3 | stripes | 7,534,145 | 5,276,885 | 1.43× | 244,688,687 | 207,931,194 | 1.18× |

**Observations**
- **Local aggregation matters most in Job 1.** It cuts the shuffle from about 7.4 GB to about 0.19 GB (about 40×), but Job 1 runs only 1 to 3 minutes faster (45.1 vs. 48.4 minutes for pairs, 45.9 vs. 47.0 for stripes). The job is dominated by reading and decoding the 122 GB input, not by the shuffle.
- **Without aggregation, stripes Job 1 sends more bytes than pairs** (7.74 GB vs. 7.44 GB), because every single-entry stripe carries an entry count. With aggregation, stripes sends fewer records and slightly fewer bytes. Stripes needs local aggregation to pay off, as in Lin's experiment from the lecture.
- **Job 2:** the combiner collapses the STATS records (about 14.8M of the 22.4M map outputs) to one per r per map task. The TRIGRAM records cannot be combined.
- **Job 3:** pairs sends exactly twice the records of stripes without aggregation (one STAR record per row); with aggregation it sends 2.4× the records of stripes.
