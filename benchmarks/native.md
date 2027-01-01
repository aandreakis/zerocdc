# One running Hub, three native readers

With no source-log access, a reader may see an overwrite that the Hub never learns about. This experiment gives the Hub an operator request for one bad document. It leaves a second bad document and an unknown extra for a scheduled repair. The source continues writing its ordinary crash-recovery log.

From a clean checkout run the following with Docker Compose, Bash, Python, curl and the pinned Rust toolchain. Use a private disposable host. The [wrapper](../scripts/native.sh) starts the [full demo](../docker/compose.yaml) in a new project and removes it on exit. The Hub connects over loopback. Only the fixture client writes the MySQL source and simulates an outside search writer.

```sh
mkdir -p .tools
bash scripts/native.sh > .tools/native.ndjson
```

## Cuts

[target] One release process stays up throughout. It uses inventory and 3 owned Mirror routes, each with a removal allowance of 100. Read 32 rows per page with room for 32 pending pages per route. Allow 20 logical calls/s, 1,000,000 projected bytes/s and a 32 MiB local budget. Wait 2 seconds after each completed scan. Only OpenSearch has a timer, due after 30 seconds. No hint sender runs.

[target] The [driver](../scripts/native.py) reads the entire InnoDB table, the PostgreSQL reporting table, all search documents and the ClickHouse current view at each cut. It independently constructs the expected tuples in Python, sorts and compares full lists including duplicate entries, and records their SHA-256 digests. It checks search totals and document identifiers. The SQL fields in this fixture contain no nulls, tabs or newlines. The readers use separate queries on fixed data. They do not form an atomic snapshot.

| Cut | Fixture and expected visible state |
|---|---|
| Bootstrap | [target] Seed 256 orders with keys 1..256, a packed status, amount 10 times the key and the same calendar day. The readers begin empty. |
| Change | [derived] A single transaction marks the 64 multiples of 4 paid and adds 1 to their amounts. It removes 16 keys congruent to 1 modulo 16, then adds 16 packed orders. Every reader must agree on 256 live orders after at least 2 passes opened after the transaction. |
| Silent | [target] Replace the search documents for keys 4 and 252 with their old contents, add search-only order 999 and make the changes visible. Check after at least 2 more complete passes opened after the last write. Only search should disagree, on exactly those keys. |
| Point | [target] Request search key 4. Require a completed, covered receipt and an independently correct replacement. Check that the other 2 discrepancies persist. |
| Scheduled | [derived] The first due search sweep must restore all 256 live projections and remove 1 extra. No other reader needs a publication after the source change. Validate agreement again. |

[derived] The first endpoint probe can begin before the corresponding generation appears in status. Sample generation `g` after the mutation returns. Even if the probe for `g+1` is in flight, completion of `g+3` includes 2 complete later passes. The driver retains this baseline, the covered key receipt and the timer boundaries on both sides of the reader queries. Wall-clock values are relative to Hub launch. All checks require an unchanged clock reference and the same due time through the oracle. The scheduled check also requires new search coverage after the first due time.

## Interpreting the counters

[measured] Each record gives the cumulative completed ordinary scans and their logical calls and projected bytes. These exclude route-specific work. The local file size uses the SQLite page count at the cut. Publication and removal counters are cumulative per sink. Coverage age is time since the recorded completion of the last whole-route task, including initial membership. A point repair does not reset that clock. Pass age uses the latest completed shared pass. Neither clock measures the age of the oldest individual key. Counters and ages are sampled before querying the readers.

[derived] Container counters subtract the initial eth0 receive and transmit totals from each later reading. In-container SQL clients, the HTTP oracle and the interfering writes use local sockets or loopback. Their direct payloads bypass eth0. These numbers include protocol traffic, metadata, Hub readback checks, other network activity and the cost of continued observation while waiting. They do not isolate payloads or exactly bracket a single operation.

[derived] Without retries the point repair needs 1 extra source lookup. The scheduled Mirror repair needs an upper probe, `ceil(257/32) = 9` pages of the union and 1 absence recheck for key 999. The resulting 11 acquisitions are calculated from the [merge algorithm](../crates/zerocdc/src/observe.rs). The ordinary counters cannot establish that no failed request occurred.

[measured] Elapsed time runs from just before Hub launch through all four successful oracle replies at a cut. The check interval starts after the corresponding fixture operation or just before the point request. For Bootstrap and Scheduled it begins on entering that phase. The check interval includes deliberate waits and sampling. It cannot establish first visibility. This is a single controlled history, with one service per database and no competing load. If the timer overtakes an earlier check, discard the partial trace and investigate the schedule.
