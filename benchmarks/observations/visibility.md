# Visibility at the PostgreSQL reader

The Hub needs no source-log access. PostgreSQL keeps its normal crash-recovery log. See [methods and limits](../visibility.md) before comparing trials. The [raw comparison](visibility-paired.ndjson) records every probe, pass start and exclusion. The [diagnostics](visibility-profile.ndjson) use shorter windows with extra clocks.

## After a loaded warmup

[measured] In the [fresh repeats](visibility-warm.ndjson), each member had a separate loaded warmup and quiet validation on the same connections. The recorded prelude includes its own probes, counters and verification. It is excluded from every timed result below. Both methods processed the same deterministic sequence within a pair. Snapshot ran first in odd blocks. See [methods](../visibility.md#loaded-confirmation) for the settings. Repeat has no common source limits. The larger table has 1.5 seconds minimum start spacing. Visibility starts at source acknowledgment, response at scheduled arrival. Late counts offers not completed by the end of the window. Pass counts include drain.

[derived] Across these timed windows, source observer statements recorded 182 shared block reads out of 11,436,492 hits plus reads. This sums the observer SQL counters. PostgreSQL can satisfy a shared buffer miss from the operating system cache. These counters provide no direct evidence of device reads or of the state of SQLite caches.

| Placement | Pair | Method | Probes | p95 ms | Response p95 / p99 ms | Late | Passes | Reader CPU s | MB | Failed limits |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---|
| Repeat | 1 | Snapshot | 99 | 41.7 | 2.96 / 4.54 | 1 | 430 | 1.02 | 893.1 | none |
| Repeat | 1 | Zerocdc | 99 | 296.9 | 2.46 / 3.06 | 1 | 63 | 1.56 | 131.5 | none |
| Repeat | 2 | Snapshot | 99 | 41.6 | 2.81 / 4.55 | 1 | 423 | 1.01 | 885.2 | none |
| Repeat | 2 | Zerocdc | 99 | 314.3 | 2.41 / 3.33 | 2 | 61 | 1.78 | 128.3 | none |
| Repeat | 3 | Snapshot | 99 | 43.9 | 3.09 / 5.80 | 1 | 417 | 1.04 | 872.5 | none |
| Repeat | 3 | Zerocdc | 99 | 303.7 | 2.21 / 4.13 | 1 | 64 | 1.54 | 134.6 | none |
| Repeat | 4 | Snapshot | 100 | 38.8 | 2.68 / 3.88 | 0 | 434 | 0.99 | 904.8 | none |
| Repeat | 4 | Zerocdc | 100 | 308.9 | 1.86 / 3.19 | 0 | 62 | 1.76 | 130.0 | none |
| Tail | 1 | Snapshot | 178 | 1615.9 | 2.39 / 4.84 | 1 | 13 | 0.56 | 431.6 | none |
| Tail | 1 | Zerocdc | 178 | 1911.5 | 2.80 / 4.81 | 1 | 13 | 1.17 | 433.4 | none |
| Tail | 2 | Snapshot | 178 | 1617.0 | 2.56 / 5.03 | 1 | 13 | 0.58 | 431.6 | none |
| Tail | 2 | Zerocdc | 178 | 1893.4 | 2.17 / 4.97 | 0 | 13 | 1.27 | 433.5 | none |
| Tail | 3 | Snapshot | 178 | 1615.4 | 2.29 / 7.91 | 0 | 13 | 0.56 | 431.7 | none |
| Tail | 3 | Zerocdc | 178 | 1915.5 | 2.45 / 5.29 | 1 | 13 | 1.31 | 433.6 | none |
| Tail | 4 | Snapshot | 179 | 1622.5 | 2.70 / 4.44 | 1 | 13 | 0.55 | 431.4 | none |
| Tail | 4 | Zerocdc | 179 | 1904.6 | 2.86 / 6.49 | 1 | 13 | 1.17 | 433.3 | none |
| Inside | 1 | Snapshot | 178 | 1623.5 | 2.64 / 4.31 | 1 | 13 | 0.53 | 431.6 | none |
| Inside | 1 | Zerocdc | 178 | 1601.6 | 2.87 / 4.91 | 1 | 13 | 1.24 | 433.6 | none |
| Inside | 2 | Snapshot | 178 | 1602.1 | 1.99 / 3.73 | 1 | 13 | 0.53 | 431.6 | none |
| Inside | 2 | Zerocdc | 178 | 1541.5 | 2.29 / 4.09 | 0 | 13 | 1.32 | 433.7 | none |
| Inside | 3 | Snapshot | 178 | 1607.8 | 2.51 / 3.96 | 1 | 13 | 0.60 | 431.7 | none |
| Inside | 3 | Zerocdc | 178 | 1568.9 | 1.99 / 3.83 | 1 | 13 | 1.30 | 433.9 | none |
| Inside | 4 | Snapshot | 179 | 1610.1 | 2.44 / 14.79 | 2 | 13 | 0.61 | 431.4 | none |
| Inside | 4 | Zerocdc | 179 | 1562.8 | 2.29 / 4.20 | 1 | 13 | 1.32 | 433.6 | none |

[derived] Pair differences below subtract the Snapshot p95 from the Hub p95 before rounding. A missed foreground or resource limit on either method excludes that difference. Repeated probes can share a pass. No independence of observations or significance level is assumed.

- Repeat differences in ms were +255.2, +272.7, +259.8, +270.0.
- Tail differences in ms were +295.6, +276.5, +300.2, +282.1.
- Inside differences in ms were -21.9, -60.6, -38.9, -47.3.

### How the drain affects p95

[derived] In the larger trials the final start includes no new foreground writes. Drain counts the first matching query responses at or after that start. Compare the sum of acknowledgment offset and observed delay with the last pass start. The two recorded microsecond durations are truncated separately. None of the observed sums falls in the two ambiguous boundary bins. Dropping drain responses selects by the outcome. The alternative prefix uses only acknowledgment offsets below 16.5 seconds, independently of how long the probe then took. The three paired differences are Hub minus Snapshot p95 in ms. S and H denote Snapshot and Hub. These are exploratory calculations. Eligibility still uses the full window.

| Position | Pair | Drain (S / H) | Prefix (S / H) | Full | No drain responses | Prefix only |
|---|---:|---:|---:|---:|---:|---:|
| Tail | 1 | 14 / 14 | 164 / 164 | +295.6 | +294.1 | +294.1 |
| Tail | 2 | 15 / 14 | 163 / 163 | +276.5 | +282.5 | +282.5 |
| Tail | 3 | 15 / 15 | 163 / 163 | +300.2 | +273.4 | +273.4 |
| Tail | 4 | 15 / 15 | 164 / 164 | +282.1 | +288.0 | +288.0 |
| Inside | 1 | 14 / 12 | 164 / 164 | -21.9 | -39.8 | -39.8 |
| Inside | 2 | 14 / 13 | 163 / 163 | -60.6 | -65.7 | -65.7 |
| Inside | 3 | 15 / 11 | 163 / 163 | -38.9 | -38.6 | -38.6 |
| Inside | 4 | 15 / 12 | 164 / 164 | -47.3 | -31.0 | -31.0 |

## Unwarmed runs including the first loaded requests

[measured] These trials began after qualification without a loaded warmup prelude. See the [dispatch rerun](README.md#dispatch-opportunities) for a companion spaced comparison.

## Paired blocks

[measured] Percentiles are within-trial milliseconds, in block order. The Hub byte setting here is 100 MB/s. Repeat pauses after each completion. Tail and Inside share a fixed minimum time between starts. Next start measures the interval from source acknowledgement to the next recorded start. Earlier counts exact poll responses received by that start, over all observed probes. A pass may have been in progress. Percentiles need not come from the same probe.

### 2,048 initial keys

| Schedule | Method | Visibility p50 | Visibility p95 | Next start p95 | Earlier | Missed limits by block |
|---|---|---:|---:|---:|---:|---|
| Repeat | Snapshot | 28.1 / 30.2 | 40.9 / 39.7 | 22.3 / 22.5 | 13/200 | none |
| Repeat | Hub 256 | 218.9 / 223.1 | 288.4 / 301.0 | 148.2 / 158.2 | 8/200 | none |
| Repeat | Hub 4,096 | 111.6 / 112.3 | 150.5 / 152.1 | 85.3 / 81.2 | 13/200 | none |
| Tail | Snapshot | 123.4 / 122.4 / 123.3 | 218.8 / 215.0 / 217.8 | 197.7 / 195.2 / 195.9 | 2/300 | none |
| Tail | Hub 256 | 247.5 / 249.6 / 241.9 | 346.2 / 344.4 / 338.3 | 197.3 / 197.4 / 195.6 | 15/300 | none |
| Tail | Hub 4,096 | 175.2 / 175.8 / 177.6 | 272.2 / 273.3 / 277.8 | 197.3 / 197.6 / 197.2 | 16/300 | none |
| Inside | Snapshot | 121.1 / 118.9 / 122.5 | 215.6 / 215.8 / 216.8 | 195.2 / 196.5 / 195.1 | 4/300 | none |
| Inside | Hub 256 | 126.9 / 131.9 / 124.1 | 227.9 / 229.3 / 228.4 | 196.5 / 197.1 / 196.5 | 137/300 | none |
| Inside | Hub 4,096 | 171.2 / 173.7 / 170.4 | 268.4 / 271.8 / 266.5 | 196.9 / 197.7 / 195.5 | 36/300 | none |

### 16,384 initial keys

| Schedule | Method | Visibility p50 | Visibility p95 | Next start p95 | Earlier | Missed limits by block |
|---|---|---:|---:|---:|---:|---|
| Repeat | Snapshot | 241.8 / 240.9 | 316.4 / 314.9 | 155.3 / 155.5 | 1/358 | none |
| Repeat | Hub 256 | 1,711.9 / 1,694.3 | 2,262.4 / 2,228.6 | 1,111.1 / 1,100.4 | 3/358 | 1 (p99) |
| Repeat | Hub 4,096 | 1,122.1 / 1,122.3 | 1,483.9 / 1,469.6 | 729.2 / 727.0 | 3/358 | none |
| Tail | Snapshot | 938.7 / 935.1 / 932.6 | 1,620.4 / 1,620.3 / 1,615.1 | 1,442.2 / 1,444.7 / 1,445.5 | 0/537 | none |
| Tail | Hub 256 | 1,971.5 / 1,932.7 / 1,974.5 | 2,679.2 / 2,633.2 / 2,681.3 | 1,444.5 / 1,444.6 / 1,447.2 | 3/537 | 1 (cpu), 2 (cpu), 3 (cpu) |
| Tail | Hub 4,096 | 1,525.3 / 1,543.4 / 1,524.7 | 2,213.8 / 2,223.4 / 2,210.9 | 1,446.4 / 1,445.5 / 1,444.3 | 3/537 | none |
| Inside | Snapshot | 942.5 / 935.1 / 931.4 | 1,620.8 / 1,620.6 / 1,626.2 | 1,446.0 / 1,444.8 / 1,445.3 | 0/537 | none |
| Inside | Hub 256 | 901.1 / 917.0 / 940.5 | 1,562.6 / 1,554.3 / 1,560.4 | 1,443.5 / 1,446.5 / 1,444.4 | 198/537 | 1 (cpu), 2 (cpu), 3 (cpu) |
| Inside | Hub 4,096 | 1,035.0 / 1,017.3 / 1,027.8 | 1,643.8 / 1,628.4 / 1,648.2 | 1,445.2 / 1,445.5 / 1,446.2 | 100/537 | none |

## Work and foreground response

[derived] Ranges across all six spaced trials, including any missed limits. Charge projections in decimal MB. Sum PostgreSQL user and system ticks on the source observer backends. CPU percentages are relative to one core over the window plus one nominal drain interval. Statements and buffer accesses include the final pass and use the same denominator. Response starts at scheduled arrival. Late counts offers absent from the in-window completion total.

| Keys | Method | Passes | MB | CPU % | SQL/s | Buffers/s | App p95 ms | App p99 ms | Late |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2,048 | Snapshot | 51 | 106.5 | 1.37 to 1.76 | 5.0 | 1,901 to 2,021 | 1.84 to 2.62 | 2.30 to 3.96 | 1 to 2 |
| 2,048 | Hub 256 | 51 | 107.1 | 12.16 to 14.90 | 373.5 to 374.1 | 7,771 to 8,017 | 1.66 to 2.52 | 1.98 to 2.79 | 0 to 1 |
| 2,048 | Hub 4,096 | 51 | 106.6 | 4.90 to 5.10 | 90.0 | 3,219 to 3,292 | 1.83 to 2.57 | 2.34 to 4.84 | 1 |
| 16,384 | Snapshot | 13 | 433.2 | 2.62 to 2.87 | 0.7 | 32,499 to 32,501 | 1.96 to 2.37 | 2.64 to 3.69 | 1 |
| 16,384 | Hub 256 | 13 | 435.1 to 435.3 | 15.64 to 18.26 | 361.2 to 362.2 | 37,699 to 38,419 | 2.00 to 2.58 | 2.79 to 3.58 | 1 to 2 |
| 16,384 | Hub 4,096 | 13 | 434.8 to 435.1 | 4.72 to 6.41 | 36.3 | 33,198 to 33,823 | 1.86 to 2.82 | 2.89 to 4.04 | 1 to 2 |

## Jointly qualifying trials

[derived] Pair methods within the same block, size and probe schedule. Drop a pair if either member misses any limit. Negative differences mean the Hub had lower visibility p95. Differences are descriptive and include polling and scheduling noise.

| Keys | Position | Hub page | Eligible | Hub minus Snapshot p95 in ms | Median difference in ms |
|---:|---|---:|---:|---:|---:|
| 2,048 | Tail | 256 | 3/3 | 127.4 / 129.4 / 120.5 | 127.4 |
| 2,048 | Tail | 4,096 | 3/3 | 53.4 / 58.3 / 60.0 | 58.3 |
| 2,048 | Inside | 256 | 3/3 | 12.2 / 13.5 / 11.6 | 12.2 |
| 2,048 | Inside | 4,096 | 3/3 | 52.7 / 56.1 / 49.7 | 52.7 |
| 16,384 | Tail | 256 | 0/3 | n/a | n/a |
| 16,384 | Tail | 4,096 | 3/3 | 593.4 / 603.1 / 595.8 | 595.8 |
| 16,384 | Inside | 256 | 0/3 | n/a | n/a |
| 16,384 | Inside | 4,096 | 3/3 | 23.1 / 7.7 / 22.1 | 22.1 |

## Wider spacing after the CPU misses

[derived] Keep the larger workload and the same thresholds but start no faster than once every two seconds. This separate follow-up was chosen after observing CPU misses. Columns show all three trials in block order. The CPU ceiling per trial is three seconds. Only differences in blocks where both methods qualify are shown. The [raw trials](visibility-spaced.ndjson) use the same fields as the first comparison.

| Position | Method | Visibility p50 ms | Visibility p95 ms | Observer CPU s | App p99 ms | Missed limits by block | p95 difference vs Snapshot ms |
|---|---|---:|---:|---:|---:|---|---:|
| Tail | Snapshot | 1,193.6 / 1,181.3 / 1,180.5 | 2,100.8 / 2,090.9 / 2,088.9 | 0.43 / 0.41 / 0.41 | 3.4 / 3.4 / 3.2 | none | reference |
| Tail | Hub 256 | 2,308.4 / 2,293.5 / 2,301.3 | 3,217.4 / 3,202.3 / 3,210.0 | 2.46 / 2.85 / 2.45 | 2.4 / 2.8 / 3.2 | none | 1,116.6 / 1,111.3 / 1,121.2 |
| Tail | Hub 4,096 | 1,787.5 / 1,791.9 / 1,795.1 | 2,685.7 / 2,694.4 / 2,699.8 | 0.92 / 0.94 / 0.91 | 3.6 / 3.5 / 3.2 | none | 584.9 / 603.5 / 611.0 |
| Inside | Snapshot | 1,180.4 / 1,180.1 / 1,183.8 | 2,088.9 / 2,088.4 / 2,092.4 | 0.44 / 0.41 / 0.44 | 2.7 / 2.5 / 3.0 | none | reference |
| Inside | Hub 256 | 1,187.2 / 1,158.0 / 1,197.0 | 2,065.5 / 2,054.8 / 2,068.2 | 2.43 / 2.82 / 2.40 | 3.1 / 2.7 / 2.2 | none | -23.5 / -33.6 / -24.2 |
| Inside | Hub 4,096 | 1,257.0 / 1,253.4 / 1,247.5 | 2,130.5 / 2,123.6 / 2,137.3 | 0.92 / 0.89 / 0.90 | 3.4 / 3.5 / 3.4 | none | 41.6 / 35.2 / 44.8 |

## Higher Hub byte setting under the same common limits

[derived] Fresh [trials](visibility-relaxed.ndjson) with the Hub meter at 1,000 MB/s and the same whole-window allowances. Both placements, three rotated blocks and a new Snapshot run in every block. Negative differences favor the Hub. A failed pair is n/a. Keep the larger bursts in mind when comparing these settings.

### 2,048 initial keys, 200 ms between starts

| Position | Method | Visibility p50 ms | Visibility p95 ms | Observer CPU s | App p99 ms | Missed limits by block | p95 difference vs Snapshot ms |
|---|---|---:|---:|---:|---:|---|---:|
| Tail | Snapshot | 119.1 / 120.8 / 119.1 | 216.8 / 215.9 / 214.3 | 0.16 / 0.14 / 0.16 | 2.5 / 2.9 / 3.1 | none | reference |
| Tail | Hub 256 | 230.8 / 238.2 / 234.0 | 330.1 / 335.4 / 330.5 | 1.27 / 1.53 / 1.25 | 2.8 / 2.6 / 1.9 | none | 113.3 / 119.5 / 116.2 |
| Tail | Hub 4,096 | 156.1 / 157.8 / 155.5 | 255.7 / 256.5 / 253.9 | 0.48 / 0.51 / 0.51 | 2.8 / 2.9 / 3.0 | none | 38.9 / 40.6 / 39.5 |
| Inside | Snapshot | 124.6 / 122.1 / 118.9 | 215.5 / 219.2 / 217.9 | 0.14 / 0.15 / 0.16 | 3.3 / 3.3 / 3.8 | none | reference |
| Inside | Hub 256 | 132.3 / 123.8 / 127.4 | 228.4 / 226.5 / 224.4 | 1.26 / 1.49 / 1.27 | 2.6 / 2.5 / 2.0 | none | 12.9 / 7.3 / 6.5 |
| Inside | Hub 4,096 | 148.9 / 153.0 / 152.2 | 245.6 / 249.1 / 247.0 | 0.49 / 0.51 / 0.50 | 2.5 / 2.7 / 2.6 | none | 30.1 / 29.9 / 29.1 |

### 16,384 initial keys, 1,500 ms between starts

| Position | Method | Visibility p50 ms | Visibility p95 ms | Observer CPU s | App p99 ms | Missed limits by block | p95 difference vs Snapshot ms |
|---|---|---:|---:|---:|---:|---|---:|
| Tail | Snapshot | 942.9 / 940.3 / 936.0 | 1,623.3 / 1,628.9 / 1,624.8 | 0.54 / 0.52 / 0.53 | 3.9 / 3.4 / 3.5 | none | reference |
| Tail | Hub 256 | 1,828.7 / 1,797.5 / 1,852.5 | 2,524.1 / 2,486.8 / 2,534.0 | 3.00 / 3.49 / 3.03 | 3.9 / 3.2 / 2.8 | 1 (cpu), 2 (cpu), 3 (cpu) | n/a / n/a / n/a |
| Tail | Hub 4,096 | 1,224.9 / 1,218.2 / 1,221.6 | 1,898.5 / 1,897.4 / 1,898.2 | 1.08 / 1.03 / 1.12 | 3.5 / 3.3 / 3.4 | none | 275.2 / 268.5 / 273.3 |
| Inside | Snapshot | 933.9 / 932.5 / 939.1 | 1,623.5 / 1,618.8 / 1,621.1 | 0.58 / 0.53 / 0.53 | 3.5 / 3.1 / 3.2 | none | reference |
| Inside | Hub 256 | 939.0 / 884.8 / 933.2 | 1,570.6 / 1,547.0 / 1,609.2 | 3.03 / 3.50 / 3.00 | 2.5 / 3.2 / 3.1 | 1 (cpu), 2 (cpu), 3 (cpu) | n/a / n/a / n/a |
| Inside | Hub 4,096 | 925.0 / 910.6 / 912.9 | 1,558.5 / 1,546.5 / 1,543.8 | 1.18 / 1.15 / 1.18 | 3.0 / 3.9 / 3.9 | none | -65.0 / -72.3 / -77.3 |

### 16,384 initial keys, 2,000 ms between starts

| Position | Method | Visibility p50 ms | Visibility p95 ms | Observer CPU s | App p99 ms | Missed limits by block | p95 difference vs Snapshot ms |
|---|---|---:|---:|---:|---:|---|---:|
| Tail | Snapshot | 1,180.5 / 1,183.0 / 1,179.8 | 2,090.4 / 2,091.1 / 2,088.4 | 0.40 / 0.41 / 0.41 | 3.2 / 2.7 / 3.2 | none | reference |
| Tail | Hub 256 | 2,117.5 / 2,095.9 / 2,125.5 | 3,026.5 / 3,004.9 / 3,033.9 | 2.40 / 2.77 / 2.38 | 2.9 / 2.8 / 2.4 | none | 936.1 / 913.7 / 945.5 |
| Tail | Hub 4,096 | 1,471.1 / 1,466.3 / 1,458.5 | 2,380.7 / 2,374.2 / 2,367.9 | 0.81 / 0.82 / 0.69 | 5.6 / 3.7 / 2.8 | none | 290.3 / 283.1 / 279.5 |
| Inside | Snapshot | 1,184.9 / 1,178.6 / 1,190.4 | 2,094.2 / 2,087.1 / 2,098.7 | 0.40 / 0.42 / 0.38 | 4.0 / 3.1 / 2.9 | none | reference |
| Inside | Hub 256 | 1,167.2 / 1,130.1 / 1,180.0 | 2,032.0 / 1,993.0 / 2,041.3 | 2.39 / 2.79 / 2.37 | 3.0 / 2.6 / 2.9 | none | -62.1 / -94.1 / -57.5 |
| Inside | Hub 4,096 | 1,132.7 / 1,131.1 / 1,125.5 | 2,022.1 / 2,027.5 / 2,019.4 | 0.83 / 0.96 / 0.80 | 3.5 / 3.2 / 3.2 | none | -72.0 / -59.6 / -79.4 |

## Unpaced diagnostics

[measured] One instrumented run per cell. Meter gives the Hub byte setting in decimal MB/s. Gap is the median interval between starts. Pass time excludes the final quiet traversal. CPU columns sum process or observer backend seconds across the entire run through drain. Host CPU includes workload generation, delivery and foreground writers. Read the diagnostic results separately from the repeated trials above.

| Keys | Method | Meter | Passes | Median pass ms | Gap ms | Visible p95 ms | Host CPU s | Source CPU s |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 2,048 | Snapshot | n/a | 268 | 12.2 | 22.9 | 41.0 | 1.86 | 0.62 |
| 2,048 | Hub 256 | 100 | 40 | 144.7 | 155.7 | 289.1 | 1.98 | 0.94 |
| 2,048 | Hub 1,024 | 100 | 68 | 83.6 | 93.8 | 174.7 | 2.25 | 0.74 |
| 2,048 | Hub 4,096 | 100 | 70 | 77.0 | 87.8 | 156.5 | 2.12 | 0.59 |
| 2,048 | Hub 4,096 | 1000 | 90 | 56.6 | 67.8 | 113.2 | 2.61 | 0.75 |
| 2,048 | Hub 256 | 1000 | 41 | 143.2 | 153.9 | 283.9 | 2.04 | 1.14 |
| 16,384 | Snapshot | n/a | 63 | 151.5 | 162.9 | 313.9 | 6.49 | 2.54 |
| 16,384 | Hub 256 | 100 | 11 | 1,064.2 | 1,075.0 | 2,046.3 | 5.65 | 2.35 |
| 16,384 | Hub 1,024 | 100 | 13 | 826.7 | 837.9 | 1,635.8 | 5.17 | 1.70 |
| 16,384 | Hub 4,096 | 100 | 14 | 772.5 | 782.9 | 1,493.2 | 4.98 | 1.25 |
| 16,384 | Hub 4,096 | 1000 | 23 | 461.6 | 472.8 | 890.9 | 7.82 | 2.12 |
| 16,384 | Hub 256 | 1000 | 12 | 931.5 | 943.0 | 1,818.0 | 6.16 | 2.94 |
