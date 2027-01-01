# Local writes and the age of a completed pass

ZeroCDC uses no source-log access. The primary still writes its own crash-recovery log. The fixture operator provisions and changes disposable tables. The Hub runs with its ordinary read permissions.

## Reproduce

Use the release binary on a local filesystem with Bash, Python, Docker Compose and the repository toolchain. The driver needs macOS with its system C compiler and `proc_pid_rusage`, or Linux with `/proc` process I/O accounting and `waitid`. It stops if the selected counter fails calibration. The operating systems account for writes differently. Compare runs on the same platform.

```sh
mkdir -p .tools
bash scripts/footprint.sh > .tools/footprint.ndjson
```

[target] The [driver](../scripts/footprint.py) uses a fixed population of 4,096 live rows with 256 bytes of text each in PostgreSQL. Source and target use separate schemas in one service. Give each pair of storage policy and page size a new Hub store and separate Coexist target. Use no hints or forced work. Allow 8 pending pages, a local limit of 64 MiB and 32,000,000 projected bytes per second. For pages of 64 and 512 rows allow 64 and 8 logical calls per second respectively. Test inventory, projected copy and bounded storage in that order for each size.

[derived] Both configurations permit a nominal 4,096 rows/s. Each traversal requires one endpoint probe and respectively 64 or 8 data pages. The endpoint and the last page are separated by at least a second of nominal call spacing. Restart the Hub for each pass. Run Bootstrap, an unchanged pass and a pass after updating only the first and last keys. Check both full images against the generator after every invocation. The endpoint probe locates the upper key. The subsequent page reads cover the fixed domain once.

## Reading the counters

[measured] At process exit, before reaping the child, the driver reads `ri_diskio_byteswritten` on macOS or `write_bytes` on Linux. These are process counters. The macOS [helper](../scripts/process_bytes.c) also records `ri_logical_writes`. Linux reports cancelled writes separately. Keep these fields distinct. The operating system may merge or defer work. These numbers cannot establish physical device traffic or durability. The driver uses pipes for the Hub report. PostgreSQL, the oracle and the sampling process are separate from the measured child. The store column in the raw results is the ending SQLite page count times page size. It does not include transient journals.

[target] The controls write 0, 1 MiB and 4 MiB of random bytes to a temporary file and sync it before exit. Reject accounting errors beyond 64 KiB in either direction. This checks the selected counter on simple writes. The same calibration cannot certify its behavior on SQLite page rewrites.

[derived] Let `E` be elapsed monotonic time from just before process launch to the first observation of its exit. During each Follow pass let `F` be elapsed time to observing the first increase of the committed page count, using a separate read-only SQLite connection. The oldest latest full-row observation at that exit check has age between `E - F` and `E`. Every live key is observed after launch. At least one of them has already received its last observation for the pass by `F`. This uses fixed membership, one traversal, no point reads and the absence of unfinished work. The bracket includes startup, polling and drain where applicable. It gives neither the age of a sink value nor a guarantee for future passes. A reader can already be correct before a scan.
