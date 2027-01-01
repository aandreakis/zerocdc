# Source costs under read budgets

This optional smoke experiment separates PostgreSQL statement counts from the Hub's logical reads. ZeroCDC requires no source-log access. PostgreSQL continues to write its ordinary crash-recovery log. The fixture operator sets up tables, a statistics extension and server diagnostics on disposable servers. The Hub reads with the observer role. The deployment does not require these measurement facilities.

## Reproduce

Run from the repository root on a quiet Unix host with Bash, Git, Python, Rust and Docker Compose. The source container needs a private cgroup v2 namespace, an `eth0` interface and readable Docker logs. Keep the complete JSON lines with the revision, any local diff, hardware and storage details. Discard partial output on a nonzero exit.

```sh
mkdir -p .tools
bash scripts/cost.sh > .tools/cost.ndjson
```

[target] The script builds the locked release CLI. It starts separate source and sink Compose projects with random names, the pinned PostgreSQL image, 1 GiB per container and loopback ports. Both share host CPU and storage. Exit cleanup removes these projects and volumes. Hub files live in private temporary directories. Keep other experiments idle to limit host interference.

## Fixed cuts

[target] Each width gets fresh tables and a fresh inventory Hub. Load 512 consecutive BIGINT keys starting at 1 with zero-padded ASCII key text, first 64 then 4096 bytes per value. Use external storage without TOAST compression. Set 64 rows per page and 16 pending pages. Send to one coexist route with no hints or forced work. Bootstrap, then run the following Follow cases once each in order. Before each Follow pass, update both endpoint keys atomically to the case index repeated across the entire field. Every pass uses a new CLI process. Tables, caches and Hub state persist between cases for that width.

| Phase | Logical calls/s [target] | Serialized bytes/s [target] |
|---|---:|---:|
| Bootstrap and reference | 1000 | 100000000 |
| Calls | 8 | 100000000 |
| Bytes | 1000 | 1000000 |

[derived] Each pass needs an upper endpoint probe plus `512 / 64 = 8` page reads, returning `1 + 512 = 513` rows across the range queries. At the restricted call rate, the 8 gaps alone require `8 / 8 = 1` second. The Hub charges serialized bytes after page receipt and delays the next acquisition. The final page has no following acquisition in this run. For wide rows the first 7 pages alone account for `7 * 64 * 4096 / 1000000 = 1.835008` seconds of byte pacing before serialization overhead. The waits can overlap with other work. See [the meter](../crates/zerocdc/src/observe.rs).

[target] A separate SQL session returns the complete sorted key and value array from each database. Compare both exactly against an independently generated fixture in Python, including missing and extra keys. Reject unresolved work, unexpected publication counts, missing observer accounting or discrepant range counts. The 500 ms Follow pass budget is deliberately too small for the calls case. A miss is a recorded outcome. Only a successful exact check produces a row.

## Reading the JSON lines

- [measured] The header includes the revision, dirty flag, image and engine. The Docker field lists server version, architecture, CPU count and memory bytes. `logical_calls` and `projected_bytes` come from the Hub. `observer` uses top-level `pg_stat_statements` for the observer role, reset before each pass. Totals include setup queries, transaction commands and schema checks. The range subset selects the adapter's `BETWEEN` queries. Execution time excludes planning. Shared block hits, reads and dirtied blocks describe PostgreSQL buffers. A read can hit the OS cache.
- [derived] `source_container` subtracts pre-run from post-run cgroup CPU microseconds and network interface receive and transmit bytes. These include background work and sampling overhead, exclude the sink and oracle queries, and do not isolate observer CPU or application payload. `lock_wait_messages` counts new observer diagnostics containing `still waiting for` with a 10 ms deadlock timeout [target]. Shorter waits can escape detection. This is neither a lock acquisition count nor total wait time.
- [derived] `published_items` is the difference in the route's cumulative publication count. `store_bytes` is ending SQLite page count times page size. `sqlite_changed_page_bytes` sums the sizes of new or differing SQLite pages between the endpoint files. Rewrites, transient pages and journals can be missed. `hub_output_blocks` differences the host's child `ru_oublock` counter across just the CLI process. Units depend on the OS and a zero may indicate unavailable accounting. Neither measure establishes physical write volume.
- [derived] `run_ms` measures elapsed monotonic time across CLI launch through completion and JSON parsing. `run_over_budget` compares this duration with the Follow budget. `ack_to_exact_read_ms` measures from return of the update command through the first successful post-pass sink read, including counter collection and reader startup. This is an observation after acknowledgement. It does not identify commit time or first visibility. Bootstrap omits both Follow outcomes by reporting null.

There are no concurrent writers or competing lock holders by design. These short, ordered cuts provide no sustained throughput, saturation, cache isolation, physical I/O or production freshness result.
