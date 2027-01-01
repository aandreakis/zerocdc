# Warmed PostgreSQL visibility repeat

[measured] The [warmed repeat](observations/visibility-recovery.ndjson) used clean revision `ea6f3ad` on the [Mac fixture](observations/README.md#machine-and-build). Both methods run with no source-log access. PostgreSQL keeps its ordinary crash-recovery log. See also the [companion warmed trials](observations/visibility.md#after-a-loaded-warmup).

[target] Follow the [loaded protocol](visibility.md#loaded-confirmation) at 1,000 offers/s. Small seeds 2,048 keys plus two controls before a 4-second warmup and a 10-second trial. Each method pauses 10 ms between passes. The Hub reads up to 256 rows per page at a setting of 100 MB/s. Tail and Inside seed 16,384 keys plus two controls and run for 18 seconds after a 6-second warmup. Starts are at least 1.5 seconds apart. The Hub uses 4,096 rows per page at 1,000 MB/s. Small and Tail insert probes above the initial keys. Inside inserts in gaps between them.

Snapshot reads the entire table in one statement and compares it with the previous image in memory. The Hub pages through the table and persists its inventory and delivery work in SQLite. Both start on fresh tables and replay the same workload within a block. Snapshot runs first in odd blocks and the Hub in even blocks. After warmup, the driver waits for delivery and verifies equality before resetting the counters and arrival clock. Sessions, data and comparison state carry over.

[target] Require all offers to succeed, at least 99.9 percent in the window, foreground p95 at most 5 ms and p99 at most 15 ms, all probes seen and final equality. Only Tail and Inside share the [source limits](visibility.md#criteria-fixed-before-comparison) on passes, bytes, CPU, statements and buffer accesses. These cap totals, leaving burst size, memory, physical I/O and durability unmatched.

## Within each block

[measured] Entries show Snapshot / Hub. Passes include the final quiet pass. Visibility runs from the source acknowledgment of a persistent insert through the first matching poll response. Foreground response starts at scheduled arrival. Source CPU covers the PostgreSQL observer backends. Client CPU includes the writers, polling and delivery through relay completion. Neither clock measures total system CPU.

| Case | Block | Probes seen | Passes | Visibility p95 ms | Source CPU s | Client CPU s | Foreground p99 ms | Missed limits |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| Small | 1 | 99 / 99 | 427 / 66 | 40.260 / 288.543 | 1.05 / 1.42 | 3.00 / 3.16 | 4.705 / 3.396 | none |
| Small | 2 | 99 / 99 | 438 / 63 | 38.673 / 306.231 | 1.03 / 1.73 | 3.02 / 3.11 | 5.363 / 2.709 | none |
| Small | 3 | 99 / 99 | 438 / 65 | 41.800 / 299.760 | 1.05 / 1.45 | 3.04 / 3.17 | 3.969 / 5.729 | none |
| Small | 4 | 100 / 100 | 433 / 64 | 40.104 / 294.412 | 1.03 / 1.68 | 3.07 / 3.04 | 6.033 / 2.825 | none |
| Tail | 1 | 178 / 178 | 13 / 13 | 1603.622 / 1900.735 | 0.53 / 1.13 | 3.10 / 5.60 | 119.992 / 4.382 | Snapshot p99 |
| Tail | 2 | 178 / 178 | 13 / 13 | 1604.670 / 1882.370 | 0.58 / 1.20 | 3.16 / 5.59 | 3.683 / 8.037 | none |
| Tail | 3 | 178 / 178 | 13 / 13 | 1597.263 / 1873.430 | 0.58 / 1.09 | 3.23 / 5.60 | 3.971 / 4.658 | none |
| Tail | 4 | 179 / 179 | 13 / 13 | 1617.020 / 1906.336 | 0.56 / 1.28 | 3.23 / 5.62 | 4.155 / 3.691 | none |
| Inside | 1 | 178 / 178 | 13 / 13 | 1612.362 / 1589.068 | 0.55 / 1.15 | 3.03 / 5.54 | 4.271 / 4.155 | none |
| Inside | 2 | 178 / 178 | 13 / 13 | 1608.839 / 1541.799 | 0.57 / 1.24 | 2.66 / 5.46 | 4.342 / 4.055 | none |
| Inside | 3 | 178 / 178 | 13 / 13 | 1607.399 / 1564.490 | 0.57 / 1.21 | 2.79 / 5.35 | 4.940 / 4.892 | none |
| Inside | 4 | 179 / 179 | 13 / 13 | 1632.409 / 1561.201 | 0.58 / 1.21 | 2.71 / 5.46 | 6.338 / 4.031 | none |

[measured] In Tail block 1, Snapshot recorded a foreground p99 of 119.992 ms from scheduled arrival and 2.774 ms from actual issue. The maximum from issue was 274.797 ms. Different requests can supply these percentiles. The archive keeps foreground summaries and individual visibility probes. It cannot identify the cause of the delay.

[derived] The readers saw 3,646 probes with 0 unresolved. Final comparisons were exact in 24 of 24 timed trials. Summing the observer counters gives 368 shared block reads in 11,403,910 hits plus reads. The operating system cache can satisfy a shared block read.

## Paired visibility and the final pass

[derived] 11 of 12 pairs qualified. Subtract the Snapshot p95 from the Hub p95 before rounding, in milliseconds. A negative difference favors the Hub. A missed limit on either side excludes the pair from every difference. Each percentile uses the nearest rank within one trial.

[derived] In Small the differences in block order were +248.283, +267.558, +257.960, +254.308 ms. The Hub p95 divided by the Snapshot p95 ranged from 7.17 to 7.92. With a fixed pause after each pass, the faster full scan gets many more chances to see an insert. This comparison has no common resource budget.

[derived] The last pass starts after the writers finish. For each paced trial we check whether the first matching poll response arrived after that start by adding the acknowledgment offset and observed delay. Dropping those responses selects by outcome. The prefix instead uses acknowledgments before 16.5 seconds (18 minus 1.5) and keeps their full delays. Both checks are exploratory. Counts use Snapshot / Hub.

| Case | Block | Full ms | Responses after final start | Before final start only ms | Prefix count | Prefix only ms |
|---|---:|---:|---:|---:|---:|---:|
| Tail | 1 | excluded | 14 / 14 | excluded | 164 / 164 | excluded |
| Tail | 2 | +277.700 | 14 / 14 | +277.700 | 163 / 163 | +277.700 |
| Tail | 3 | +276.167 | 15 / 15 | +272.965 | 163 / 163 | +272.965 |
| Tail | 4 | +289.316 | 15 / 15 | +290.651 | 164 / 164 | +290.651 |
| Inside | 1 | -23.294 | 14 / 12 | -14.895 | 164 / 164 | -14.895 |
| Inside | 2 | -67.040 | 15 / 13 | -82.424 | 163 / 163 | -82.424 |
| Inside | 3 | -42.909 | 15 / 11 | -29.015 | 163 / 163 | -29.015 |
| Inside | 4 | -71.208 | 15 / 12 | -54.842 | 164 / 164 | -54.842 |

[derived] Among qualifying pairs the full differences ranged from 276.2 to 289.3 ms for Tail and -71.2 to -23.3 ms for Inside. The two exploratory columns can agree even when the sets of probes differ. A late acknowledgment can become visible before the final start.

[derived] Counting projected bytes and SQL over each paced trial gives 431.4 to 431.7 MB and 13 source statements for Snapshot and 433.3 to 433.9 MB and 690 to 696 source statements for the Hub. Each had a source CPU allowance of 0.15 times (18 + 1.5), or 2.925 CPU seconds. The Hub had lower visibility p95 in 4 qualifying paced pairs. It used more source and client CPU in each of them. Several probes can share a pass. These short runs cannot establish a general crossover or predict steady state.

Regenerate this note and [summary](observations/summary.json) with `python3 -B scripts/report.py`. Add `--check` to compare both with the validated records.
