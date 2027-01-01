# Five PostgreSQL readers with a stalled writer

Use this fixed-cut trial to separate the cost of recovering a lagging sink from the work of an ordinary shared pass. ZeroCDC requires no source-log access. PostgreSQL continues to write its ordinary crash-recovery log. The fixture operator provisions the data, installs statement statistics and controls the stall. The Hub reads the source as `observer` and writes the reader tables and version floors as `publisher`.

## Reproduce

Run from the repository root on a quiet Unix host with Git, Bash, Python, Rust, Docker Compose and readable container diagnostics. Keep the output with the host details, revision and any local diff. Discard partial output on failure.

```sh
mkdir -p .tools
bash scripts/lag.sh > .tools/lag.ndjson
```

The [wrapper](../scripts/lag.sh) builds the locked release binary and creates a private Compose project with the pinned PostgreSQL image, a random loopback port and disposable storage. The [driver](../scripts/lag.py) checks the project label, creates a private Hub directory per arm and resets statement counters on this fixture only. Exit cleanup removes the project and its volumes.

## Schedule and checks

[target] Use 5 managed, exclusive PostgreSQL routes with separate reader tables and version floors. Preserve deletions. Source and sinks share a single server with a 1 GiB container limit. For each of `inventory`, `bounded` and `mirror` Hub storage, run a healthy control then a lag arm once each, with fresh tables and Hub state. The storage policy grants no sink deletion authority. No hints, explicit repair or timer run.

[target] Each arm runs 3 separate `run --once` processes against the same durable Hub. Bootstrap keys 1..128 with 512-byte ASCII values formed by left padding the decimal key with `a`. Commit one update replacing the padding with `b` on keys 1..96, then run Follow. Run Follow again at the same source cut. Use 16 rows per page, 3 pending pages per route, a 32 MiB Hub budget, 12 logical calls/s and 8000000 serialized bytes/s.

[target] During the lag arm's update pass, hold a fixture transaction with a `SHARE` lock on reader 5. Check that the publisher requests a conflicting `RowExclusiveLock` on that table and that the holder is among its blockers. Require a PostgreSQL lock timeout for that publisher process at the configured 2500 ms limit, before the Hub's 10000 ms operation timeout. The CLI must report failure and only that route may report an error. The fixture has a 60 s idle transaction timeout and closes the lock session on failure.

[derived] The changed prefix covers `96 / 16 = 6` pages and exceeds the queue capacity. Before releasing the lock, inspect SQLite read-only. Require exactly the first `3 * 16 = 48` keys queued on reader 5, only the first page marked tried, and recovery pending. Independently fetch the entire source and every reader in a single SQL statement and compare every key and value with the schedule generated in Python. Readers 1..4 must match the new image and reader 5 the old one, with exactly 96 discrepancies against the source. Recheck the granted lock after this query. Roll back the holder, run the repeat pass and require complete agreement on all 5 readers and no outstanding work. Bootstrap and both control passes also require complete agreement.

## Reading the output

- [measured] The setup record gives the revision, dirty flag, image, server version and budgets. The Docker field lists server version, architecture, CPU count and memory bytes. Pass records include observed holder and waiter process IDs when applicable. `cli_ms` includes process startup and polling. `sampled_peak_bytes` is the largest sampled sum of logical sizes of `hub.sqlite*` files, including transient journals. Polling sleeps 20 ms [target] between samples and also checks for the blocked writer. Short peaks can be missed. `sqlite_bytes` is the ending Hub page count times page size [derived].
- [measured] `source_calls` and `projected_bytes` use the process meter, including recovery. Calls count upper probes, pages and batched lookups. Bytes cover serialized projected row arrays. Connection setup, metadata, SQL statement totals, wire traffic, physical reads and oracle work are outside this meter.
- [derived] A full scan costs `1 + 128 / 16 = 9` calls on this dense, unchanged key set. `recovery_scans` is `source_calls / 9 - 1`. Require whole scans and the matching multiple of Bootstrap projection bytes. Only the lag repeat may incur extra scans and it must incur at least one. Count all of them, including work caused by blind resends during recovery.
- [measured] Per route, `attempts` and `attempted_items` count completed version-floor upserts and affected rows from `pg_stat_statements`. In this workload each managed batch advances its floor before writing reader data. This includes the floor statement in the transaction later rolled back on lock timeout. A failure before that statement completes would escape this counter. The script checks for exactly one extra floor batch in the stalled pass and compares the reader upsert row counts to publication receipts.
- [derived] `published` differences cumulative confirmed item counts between passes. Replacements can repeat a key. `mismatches` counts unequal reader values against the actual source after exact key-set checks. `lag_minus_control` subtracts control totals from lag totals for the update and repeat together. Bootstrap is reported separately.

This is a controlled lock outage with settled data and a process restart between passes. The comparison gives no sustained throughput, visibility deadline, disk exhaustion result, fault isolation across servers or guarantee for other sink types.
