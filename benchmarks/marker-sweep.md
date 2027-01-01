# A late delete behind an allocated marker window

This comparison instruments a disposable PostgreSQL source. The writers install and populate marker tables and the consuming reader removes rows. These privileges fall outside the read-only reference. ZeroCDC requires no source-log access. PostgreSQL continues writing its ordinary crash-recovery log.

## Run

Use Bash, Python and Docker Compose from the repository root. The [wrapper](../scripts/marker_sweep.sh) reserves its own project, starts the pinned PostgreSQL service and tears it down on exit. Save the revision and host details with the output. The first records give Docker resources and server settings. Each subsequent line is a complete cell. An error terminates the run.

```sh
python3 -B -m unittest scripts.test_marker_sweep
mkdir -p .tools
bash scripts/marker_sweep.sh > .tools/marker-sweep.ndjson
```

## Fixed cuts

[target] Cross `W` in 16, 256 and 4096 allocated positions with 1 or 4 overlapping transactions and a rollback gap of 0 or `W / 2` positions. Run each cell once in this order with gaps varying fastest. Use `--smoke` for the smallest width. No random input or timing controls the cuts.

[target] Seed key `-i` with value 0 for every `i` in `1..W`. Each allocation of position `i` changes key `-i` and inserts corresponding markers for all methods in the same transaction. Each overlapping writer opens a distinct hard delete and waits. Allocate the gap with a batch of updates and roll it back. Commit the remaining updates with value `i`. Read and drain the `prior` cut. Roll back every held delete except the first, commit that delete and poll again at `resolved`. No other business writes intervene.

[derived] The prior visible count is `W - overlap - rolled_back_before`. The remaining abort count is `overlap - 1`. Exactly 1 marker becomes visible at resolution, regardless of width. The early position of this delete defeats a cursor that resumes strictly above the prior visible maximum. The contiguous gap and batched updates are specific to this workload. This is not the separated-gap adversarial family or an empirical proof of a lower bound.

The [driver](../scripts/marker_sweep.py) checks each complete business cut against the schedule. For every arm it checks the exact multiset of returned position and key pairs, rereads the corresponding business keys and compares the entire updated in-memory image against the expected keys and values, including absence. It also checks the durable inbox contents and retained counts. A mismatch fails the run. These are settled reads within each cut. The checks do not exercise restart, publication to a remote sink or continuous writes.

## Read the counters

| Arm | Discovery and retention |
|---|---|
| `rescan` | Revisit all retained positions starting at the known lower bound. Recheck every returned key. |
| `identity` | Keep an index by top-level transaction ID. Capture a repeatable-read snapshot with the lookup. Take the previous active IDs and IDs from the previous upper bound up to the new exclusive bound, then exclude the current active IDs. Probe these candidates together. Aborts and unrelated transactions can yield misses. Retain markers. |
| `consume` | Revisit all pending positions. Use a single atomic delete and insert to transfer visible markers to a logged inbox. Verify its contents after commit. Keep the inbox throughout the cell. |

The prior inbox commit precedes the prior identity snapshot. The resolved identity lookup precedes the next inbox write. This charges the initial transfer ID to the prior poll. No transaction ID or key is supplied to a lookup by the oracle.

- [derived] `logical_seeks` counts one marker range request or one lookup per candidate transaction ID. `business_keys` counts requested key resolutions including misses. These counts exclude exhaustion charges. For a per-entry model with a final boundary per request, add `marker_rows` to `logical_seeks` before charging the separate key resolutions.
- [measured] `index_scans` and `index_entries` are transaction-local marker index scan starts and index entries returned by the access method. A batched lookup can combine searches. The driver discourages sequential, bitmap and index-only scans and requires simple index heap fetches to match `marker_rows`. Index entries can include invisible or retired tuples. The counters exclude internal tree comparisons, entries already skipped as dead, page I/O, business lookups, inbox writes and subsequent verification. They cannot measure all physical work.
- [measured] `retired` counts actual transfers per poll. Keep the prior drain cost separate. `retained_rows` counts visible marker rows remaining after that poll. `inbox_rows` counts accumulated transfers retained separately. Relation and inbox sizes use `pg_total_relation_size` in bytes, including indexes. Autovacuum is disabled on marker tables. Removing visible rows need not immediately reclaim space.
- [measured] Identity records both snapshot text sizes in ASCII bytes, active ID counts and the difference between upper bounds in transaction IDs. Snapshot maintenance, candidate enumeration and cleanup are outside the marker scan counts. The experiment makes no latency or throughput claim.
