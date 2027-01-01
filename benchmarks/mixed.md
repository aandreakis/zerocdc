# A writer during a pass

The Hub needs no source-log access. PostgreSQL performs ordinary crash recovery logging. A separate application client writes to the source. Only the experiment provisions the databases and runs this client.

Run from the repository root with Docker, Rust and Python available. Use a new trace name for each invocation. Each arm has a fresh database and its own bootstrap. Run them sequentially.

```sh
mkdir -p .local/results
bash scripts/mixed.sh --trace .local/results/mixed-latencies.gz >.local/results/mixed.ndjson
bash scripts/mixed.sh --writer-only --trace .local/results/baseline-latencies.gz >.local/results/baseline.ndjson
```

[target] The fixed domain has 2,621,440 keys with a 1,920 byte text field. The source and the replica occupy separate schemas in one PostgreSQL service. The inventory uses pages of 512 rows, up to 64 pending pages, 150 logical reads per second, a projected byte rate of 32,000,000 per second and a 1,536 MiB local ceiling. [derived] One field alone accounts for 2,621,440 times 1,920 or 5,033,164,800 bytes. The setup record reports physical source size separately.

[target] A prepared pgbench script increments a revision and changes the text on a uniformly sampled key. Four clients on two threads share a scheduled rate of 1,000 transactions per second for 120 seconds with seed 4719. The short harness check (`--smoke`) uses 8,192 keys and 3 seconds. It does not establish sustained overlap.

In the overlap arm the driver observes a committed page in the next pass before starting the writer. It samples the cumulative page counter again when the client and log export finish. Only a finish strictly before the end of the pass demonstrates an interior interval. In the control arm the Hub stays off during writes. The unchanged setup and identical final pass separate the interference observed by the writer from the work left to the Hub. Seeded clients can issue different numbers of updates. The arms are individual runs and do not isolate individual causes of delay.

An independent full join checks membership, revision and body after bootstrap, after both activities have stopped and after a further pass. The sum of revisions must equal the client commit count. At the middle cut the number of different rows measures outstanding state. The control must have exactly one mismatch per distinct updated key. No pass promises an atomic image during writes.

Fresh runs write gzip files. The archived writer-first pair uses XZ compression to fit the repository file limit. Its decompressed text was checked byte for byte against the captured gzip streams. Each line records completion relative to the earliest scheduled arrival, response from scheduled arrival and start delay, in microseconds. Logs are merged in completion order. Subtract start delay from response for service time. Percentiles use the ceiling of the desired fraction times the sample count, starting at rank one. The interval includes client overhead. The driver rejects failed transactions, incomplete logs and impossible clocks. A single-column response trace records only sorted responses and cannot recover service time or prove overlap.

[derived] Subtract response time from each completion timestamp to recover its scheduled arrival. The trace origin is the earliest scheduled arrival in each run. Assign each observation to the integer second containing that arrival. This keeps delayed transactions in the intended workload interval. Sort the responses and the service times separately within each interval. Use rank `ceil(0.95 times sample count)` on both. Their difference need not equal the corresponding percentile of the start delays.

## Three readers

Use the [companion driver](../scripts/three.py) to repeat the overlapping run with independently addressable reporting tables on the same PostgreSQL instance. The source requires no source-log access. The fixture owns all data and the writer operates outside the Hub. The source continues to write its ordinary crash-recovery log.

```sh
mkdir -p .local/results
bash scripts/three.sh --smoke --trace .local/results/small-latencies.gz > .local/results/small.ndjson
bash scripts/three.sh --trace .local/results/three-latencies.gz > .local/results/three.ndjson
```

[target] Keep the page size, budgets, store, single-source input, seed, writer and release build above. Use 3 Coexist routes with distinct sink tables, sharing the same connection settings. The small rehearsal uses 65,536 rows and 3 seconds. Use 2,621,440 rows with 120 seconds of writes for the comparison. The driver requires room for at least 7 times the configured text bytes and at least 7 GB free on both the host and the fixture filesystem before provisioning. It checks available space every 30 seconds during each Hub run and stops if less than 5 GB remains. Do not place the fixture on a shared production server. The thresholds do not reserve that space.

[derived] With 512 rows per page, one ordinary traversal of the large input takes 5,120 pages plus an endpoint probe. Extra acquisition or publication counts matter even with agreement at every final cut. Each writer run must start and finish during the scan. Require a strictly higher page count once the writer and export have finished, still before the final page. The closing oracle uses a single SQL statement with a full outer join for each sink. Count missing and extra keys, unequal bodies or revisions, independent source commits and distinct changed keys. Require unchanged membership throughout, agreement before the writer and full agreement after the last pass. At the intermediate cut retain each reader's actual discrepancy count.

[measured] The record separates the writer trace, cumulative publications per route, the process meter, ending and sampled peak Hub file sizes and the lowest sampled free space across both filesystems. The archived trace uses lossless XZ compression. The test shares one machine and one server among all readers and the writer. It does not establish fault isolation across hosts, comparable performance on three separate servers or capacity at larger scales.

## Queue depth and shared work

[measured] Paired small trials in [the evidence](observations/README.md) compare queue-admission policies under the same page limit, store and source ceilings. Allowing a single freed slot to open a shared turn while another queue remained full used 645 calls and 642,525,590 projected bytes on the initial copy. Waiting while any eligible queue was full and all eligible queues had work used 129 calls and 128,505,118 bytes. All reader comparisons passed after both copies.

[modelled] A deterministic receipt-order schedule over bounded queues with in-memory endpoints exercises one allowed five-traversal interleaving without predicting how often that order arises on a server.

[derived] Use 5 one-row pages and 2 pending slots per reader. Reader C always drains. B retires its first page before page 2. The depths before page 3 are therefore `(2,1,0)`. A overflows on page 3 and B on page 4. Each retires its first outstanding page just after its own overflow and opens a recovery with the remaining page pending. Page 5 creates a successor for both recoveries. The publication counts are `2 + 5 + 5 = 12` items for A, `3 + 5 + 5 = 13` for B and 5 for C. The endpoint and pages cost `(1 + 5) * (1 + 2 + 2) = 30` calls despite successful service. Queue depth and a count of completed scans alone cannot price a deployment.
