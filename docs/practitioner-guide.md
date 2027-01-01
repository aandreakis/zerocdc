# Operating the ZeroCDC hub

ZeroCDC requires **no source-log access**. The source continues writing its ordinary internal crash-recovery log. Its committed rows determine the desired values, and forced Refresh reads those rows again without accepting client payloads or deletes. Begin with the [disposable quickstart](../README.md#copy-and-repair-a-table).

## When to use ZeroCDC vs alternatives

| Workload profile | Provenance | Recommended approach | Why |
|---|---|---|---|
| Every committed transition, audit ledger, or non-idempotent side effect | `modelled` | Retained log-based CDC | Current-state scans collapse intermediate `A -> B -> A` transitions by design. |
| 100 GB+ high-churn table where DDL, triggers, or replication slots are allowed | `target` | Transactional outbox, triggers, or log-based CDC | Full-table chunked scans scale with table cardinality rather than mutation rate. |
| Volatile cache or disposable projection as source of truth | `modelled` | Do not replicate with ZeroCDC | ZeroCDC requires an authoritative primary with complete, consistent reads. |
| Trivial ~2 MB table refreshed hourly or daily | `target` | Scheduled cron dump / snapshot diff | A simple periodic dump needs no persistent hub, baseline store or worker fleet. |
| ~100K..20M rows (illustrative heuristic, current benchmarks cover up to `100,000` rows, and multi-million-row multi-route tables require sizing `max_store_mb` above the default `409.6 MiB` main DB cap) with no-CDC / no-DDL constraints, multi-sink fan-out, or hard deletes | `target` | **ZeroCDC** | Read-only primary-key scans, `hints.sock`, per-route isolation, single-batch-in-flight idempotent delivery with readback verification and blast-radius-guarded `mirror` deletes. |

## Architecture at a glance

`modelled` Every key has three distinct states (the **3-Way State Gap**): authoritative `Source`, saved hub `Baseline` (`baseline(r, k).digest`) and `Actual Sink Reader` (`Target::lookup`). A single local hub process owns an exclusive `owner.lock` inside a private `0700` `state_dir` and coordinates three clean layers:

- **5-table SQLite WAL store:** `tables`, `routes`, `baseline(r, k, digest NULL, suspect_gen NULL)`, `outbox(r, k, in_flight, ord, drain_ord, binding_gen, batch_gen, row_blob, uncertain, protected, verify_readback)` and `jobs`. A dedicated blocking writer thread serializes SQLite commits while `owner.sock` (`0600`) answers live `status`, `plan`, `audit`, `refresh`, `pause`, `resume`, `reload`, `route drop` and `recover` frames without out-of-process `SQLITE_BUSY` contention.
- **Event-driven `TableActor` and `RouteWorker`:** Each table schedules chunked `Follow` passes interleaved with key-only `hints.sock` point lookups using readiness-aware fairness (with optional dedicated `hub.hint_read_calls_per_second`). Each route runs its own `RouteWorker` with independent queue caps (`pending_keys`, overflow marking `baseline.digest = NULL` directly) and optional `flush_every_ms` coalescing (bypassed on protected, urgent and in-flight batches).
- **Unified delivery and deletion policy (`deletes`):** Every route uses single-batch-in-flight idempotent delivery with readback verification (`readback: on_refresh | always`, repairing `Disputed` readbacks up to `readback_hold_after`). `deletes` selects `preserve` (default) or `mirror` (requires at least one guard: `max_deletes_per_pass`, `max_delete_bps` in `1..=10000`, or cumulative `removal_limit >= 1`, plus an atomic empty-source guard unless `allow_empty: true`).

## Transport, TLS and cloud PostgreSQL

`target` ZeroCDC enforces native `rustls` TLS by default for off-loopback SQL and HTTP endpoints, trusting standard system CA bundles, Mozilla WebPKI roots and any explicitly configured `ca_cert` PEM file (or `sslrootcert=` on PostgreSQL URLs). Plaintext is permitted on loopback (`127.0.0.1`, `::1` or `localhost` resolving strictly to loopback) and off loopback only with explicit opt-in (`sslmode=disable` on PostgreSQL, `ssl-mode=DISABLED` on MySQL, or `allow_insecure: true` on HTTP source/route endpoints). HTTP clients accept base URL path prefixes (for example `https://api.example.com/v1`), still reject query strings, fragments and redirects, disable proxy environment variables, strip credentials from error messages and cap response bodies (`32 MiB`, `target`).

### Restricted-lineage PostgreSQL compatibility

On managed cloud PostgreSQL services (RDS, Aurora, Cloud SQL, Supabase) where non-superusers cannot execute `pg_catalog.pg_control_system()` (SQLSTATE `42501`), the PostgreSQL adapter falls back conditionally to `current_database()` plus relation OID and sets `lineage_restricted = true`. Both `deletes: preserve` and `deletes: mirror` are allowed on restricted-lineage cloud PostgreSQL: physical non-overlap uses `(system_identifier, db_oid, rel_oid)` when available and normalized `(host, port, database, schema, table)` endpoint identity when `system_identifier` is unavailable.

Local `owner.sock` and `hints.sock` remain Unix domain sockets inside the owner-only `0700` `state_dir`. Never expose them over TCP or a shared filesystem.

## Supported engines and bindings

| Binding | Requirements and behavior |
|---|---|
| PostgreSQL source | Qualified `schema.table` (including partitioned tables `relkind IN ('r', 'p')`), `SELECT` on key and mapped columns, read-only role, no replication privilege. Primary by default (`NOT pg_is_in_recovery()`) or hot standby with `source.allow_replica: true`. Supports ordered `key_kind: int | uuid | text` (including `varchar(n)` PKs, and SQL `text` keys require byte-order collations `C`, `POSIX` or `ucs_basic`) and all 8 column types (`int`, `text`, `bool`, `date`, `timestamp`, `uuid`, `decimal`, `json`). Catalog qualification runs on connect, reconnect and SQL error only (no per-page `HOT_GUARD_SQL`). Conditional `pg_control_system()` fallback on restricted cloud roles (normalized endpoint identity checks non-overlap). |
| MySQL source | Qualified InnoDB `database.table` (primary by default with `read_only = 0` and `super_read_only = 0`, or read replica with `source.allow_replica: true`), `SELECT` only, fresh nonlocking consistent snapshot per page. SQL `text` keys require NO PAD byte-order collation **`utf8mb4_0900_bin`** (PAD SPACE `utf8mb4_bin` is rejected so trailing-space keys cannot alias cursor bounds). Catalog qualification runs on connect, reconnect and SQL error only. Non-boolean `tinyint(1)` mapped as `bool` quarantines per key. |
| `etcd` source (default `extra-sources` feature, disable with `--no-default-features`) | v3 HTTP/JSON gRPC-gateway source (zero writes, leases or watches, with TLS/CA/plaintext opt-in per above). Linearizable reads (`serializable: false`), pinned `header.cluster_id`, strict RFC 4648 base64 decoding, `more: true` is valid on full pages while contradictory empty/short pages and `count > 0 && kvs.is_empty()` hold, and single-revision chunked `/v3/kv/txn` lookups (`<= 64` ops, `target`). Source-only. |
| HTTP API source (default `extra-sources` feature, disable with `--no-default-features`) | Key-ordered JSON REST API under `<base_path>/<table.name>/{meta,upper,page,lookup}` (base URL path prefixes allowed, while query strings, fragments and redirects are rejected) with pinned `lineage`, explicit `complete: true` guard rejecting `complete: false` unconditionally on both `/page` and `/lookup` (omission rejected), lossless integer fidelity, rejection of non-zero sub-microsecond timestamp fractions, `408`/`429` (`Retry-After` integer or HTTP-date)/`5xx` retry classification vs `3xx`/other-`4xx` holds. When `snapshot_atomic_lookup` is `false` (external SaaS APIs), `preserve` is allowed unconditionally, while `mirror` statically rejects `allow_empty: true` and confirms deletions across `2` consecutive passes via `baseline.suspect_gen` (revalidated on reconnect). See [`examples/http-bridge/rest_bridge.py`](../examples/http-bridge/rest_bridge.py). Source-only. |
| PostgreSQL target | Unique primary key, compatible mapped columns (allowing ordinary `varchar(n)`, foreign keys, `CHECK` constraints, secondary/partial/expression indexes and user triggers, while rejecting mixed `json` source -> `jsonb` target mappings), `SELECT`/`INSERT`/`UPDATE` (`DELETE` only when `deletes: mirror`). Supports `deletes: mirror` on restricted-lineage cloud PG via normalized `(host, port, database, schema, table)` non-overlap checking and enforces dedicated target ownership for `mirror` routes. |
| OpenSearch target | Requires `target` to be a concrete index (top-level key in `GET /<target>`, allowing read aliases pointing to it) supporting multi-shard (`number_of_shards >= 1`), multi-replica (`number_of_replicas >= 0`) and hyphenated lowercase names, compatible base field types (allowing `"text"` as well as `"keyword"`, analyzers, multi-fields, `ignore_above`, `_meta` and ingest pipelines). Ordinary Follow sends 1-call `POST /_bulk` (no `?refresh=wait_for`). Verified Refresh and recovery send 2-call `_bulk?refresh=wait_for` followed by `_mget` with exact missing-field vs `null` readback checking. Every mirror walk issues a pre-walk `_refresh` on its first destination enumeration regardless of cursor position. Keyword cap `32,766` UTF-8 bytes (`target`). |
| ClickHouse target | History-preserving `*MergeTree` or `ReplacingMergeTree` (including `ReplicatedMergeTree`, `SharedMergeTree` and operator-configured `TTL` clauses) ordered by `(key, version)` with `deleted Bool` and `<base>_current` view, validated via `system.tables` + `system.columns` + a lightweight `WHERE 1 = 0` view probe (the `argMax` view with `HAVING throwIf(...) = 0` is the recommended DDL). `Date32` dates outside `1900..2299` (`target`) trigger clean per-key pre-effect quarantine/hold without clamping. |

## Configuration reference

Start from [`examples/zerocdc.schema.json`](../examples/zerocdc.schema.json) and the YAML files in [`examples/`](../examples/). Unknown fields and top-level `$schema` keys are rejected (`deny_unknown_fields`).

### Source settings (`source`)

| Field | Default / range | Provenance | Meaning and limits |
|---|---|---|---|
| `type` | required | `target` | `postgres`, `mysql`, `etcd` or `http`. |
| `url_env` | required | `target` | Environment variable holding the source connection URL. |
| `allow_replica` | `false` | `target` | Permits scanning PostgreSQL hot standbys (`pg_is_in_recovery()`) or MySQL read replicas (`@@global.read_only = 1`). |
| `ca_cert` | unset | `target` | Optional path to a custom CA PEM bundle added alongside OS and Mozilla WebPKI roots (fails closed if unreadable or empty). |
| `allow_insecure` | `false` | `target` | Explicit plaintext opt-in off loopback for HTTP sources (`sslmode=disable` or `ssl-mode=DISABLED` also opt in for SQL). |

### Hub settings (`hub`, optional)

| Field | Default / range | Provenance | Meaning and limits |
|---|---:|---|---|
| `state_dir` | `zerocdc-state` | `target` | Private `0700` directory holding the 5-table SQLite WAL store, `owner.lock`, `owner.sock` and `hints.sock`. |
| `page_rows` | `256` (`1..4096`) | `target` | Rows per acquisition page. |
| `max_store_mb` | `512` (`>= 1` MiB) | `target` | Split `80%` for usable SQLite `max_page_count` and `20%` for `journal_size_limit`. SQLite applies `journal_size_limit` at WAL reset rather than as a hard active-WAL cap, so provision disk headroom for active WAL frames. |
| `max_jobs` | `64` (`1..10000`) | `target` | Limit enforced on active (non-complete) Refresh jobs, with bounded completed-job history. |
| `read_calls_per_second` | `10` (`1..10000`) | `target` | Global logical source acquisitions per second. |
| `hint_read_calls_per_second` | unset (`1..10000`) | `target` | Optional dedicated rate budget for `hints.sock` fast-lane point lookups. Dedicated hint calls bypass the projected byte meter. |
| `bytes_per_second` | `8000000` (`>= 1` B/s) | `target` | Hub-wide projected byte rate ceiling for ordinary acquisitions. Individual byte-meter delays are capped at `10 s` (`target`) per charge, and forced scans and dedicated hints are not byte-charged identically to ordinary pages. |
| `timeout_ms` | `10000` (`>= 1` ms) | `target` | Operation-level source timeout applied via `tokio::time::timeout` and `SET LOCAL lock_timeout` / `statement_timeout` on PostgreSQL page/lookup transactions. Destination SQL and HTTP adapters currently initialize connect/endpoint timeouts at `30,000 ms` (`target`). |
| `interval_ms` | `60000` (`>= 1` ms) | `target` | Pause in milliseconds between completed Follow passes. |

### Table settings (`tables[]`)

| Field | Default / range | Provenance | Meaning and limits |
|---|---|---|
| `name` | required (`1..127` chars) | `target` | Qualified `schema.table` / `database.table` for SQL sources, or logical prefix/resource name for `etcd` and `http`. |
| `key` | `id` (`1..63` chars) | `target` | Primary key column name. |
| `key_kind` | `int` | `target` | Ordered key domain: `int`, `uuid` or `text`. |
| `columns` | required (`>= 1` cols) | `target` | Nonempty map of non-key column names to `int`, `text`, `bool`, `date`, `timestamp`, `uuid`, `decimal` or `json`. |
| `read_calls_per_second` | unset (`1..10000`) | `target` | Optional per-table logical read ceiling. |
| `bytes_per_second` | unset (`>= 1` B/s) | `target` | Optional per-table projected byte ceiling (subject to the same `10 s` single-delay cap). |
| `routes` | required (`>= 1` routes) | `target` | Nonempty list of route bindings for this table. |

### Route settings (`tables[].routes[]`)

| Field | Default / range | Provenance | Meaning and limits |
|---|---|---|
| `id` | required (`1..127` chars) | `target` | Unique route identifier across the hub (`[A-Za-z0-9_-]{1..127}`). |
| `sink` | required | `target` | `postgres`, `opensearch` or `clickhouse`. |
| `url_env` | required | `target` | Environment variable holding the sink connection URL. |
| `target` | required | `target` | Qualified SQL table or concrete OpenSearch index (hyphenated lowercase allowed). |
| `ca_cert` | unset | `target` | Optional path to a custom CA PEM bundle (fails closed if unreadable or empty). |
| `allow_insecure` | `false` | `target` | Explicit plaintext opt-in off loopback for HTTP sinks (`sslmode=disable` also opts in for PostgreSQL). |
| `deletes` | `preserve` | `target` | `preserve` or `mirror`. |
| `removal_limit` | unset (`>= 1`) | `target` | Cumulative removal attempt allowance on `mirror`. Optional when `max_deletes_per_pass` or `max_delete_bps` is set, still enforced whenever configured. Forbidden under `preserve`. |
| `max_deletes_per_pass` | unset (`>= 1`) | `target` | Per-pass deletion blast-radius count limit on `mirror`, enforced cumulatively across a pass `BeforeEffect` (holds with zero deletions sent if exceeded). Forbidden under `preserve`. |
| `max_delete_bps` | unset (`1..10000`) | `target` | Per-pass deletion blast-radius limit in basis points (`1..=10000` of route baseline row count), enforced cumulatively across a pass `BeforeEffect`. Forbidden under `preserve`. |
| `allow_empty` | `false` | `target` | Permits mirror deletion during a confirmed empty-source observation. Forbidden under `preserve` and statically rejected on `mirror` when `snapshot_atomic_lookup: false`. |
| `columns` | all table columns | `target` | Optional nonempty unique subset of `tables[].columns` projected to this route. |
| `pending_keys` | `2048` (`>= 1`) | `target` | Optional per-route waiting outbox key cap. Ordinary overflow marks `baseline(r, k).digest = NULL` directly in SQLite (falling back to single-shot `pending_recover` only on SQLite `PageFull`). |
| `flush_every_ms` | `0` (`>= 0` ms) | `target` | Optional coalescing delay for ordinary writes (bypassed on protected, urgent and in-flight batches). |
| `force_refresh_every` | off | `target` | Optional duration (`^[1-9][0-9]*(ms|s|m|h|d)$`) scheduling recurring forced recovery scans (separate from operator-submitted 4-stage durable Refresh jobs). |
| `readback` | `on_refresh` | `target` | `on_refresh` (fast 1-call Follow) or `always` (readback on every batch). |
| `readback_hold_after` | `3` (`1..100`) | `target` | Consecutive `Disputed` readbacks before holding a route. |

## Pre-flight sizing and budget checks

`zerocdc plan <config>` calls `Source::table_stats()` without writing to source or sinks and emits a `tables[]` feasibility array alongside per-route `entries[]` actions (`enroll`, `keep`, `invalidate`, `error`). For each table it reports `est_rows`, `est_min_pass_sec` (`ceil(est_rows / page_rows) / rps`), `est_store_mb` (`est_rows * route_count * 96 B / 1 MiB`, `target` planning heuristic), `max_store_mb` and `capacity_warning` (raised when `est_store_mb > 0.65 * (0.80 * max_store_mb)`).

Compare that planning heuristic against measured 3-route SQLite WAL footprints in [`benchmarks/observations/v2-bench.ndjson`](../benchmarks/observations/v2-bench.ndjson) (`measured`, 17-column `public.orders_bench`, Darwin arm64): at `100,000` distinct keys (`300,000` baseline rows), post-shutdown size is `159.70 B/row` (`53.23 B/(row*route)`, `derived`, `0 B` WAL) and live pre-shutdown size is `205.44 B/row` (`68.48 B/(row*route)`, `derived`, including `4.57 MB` active WAL). Always provision disk headroom above `max_store_mb` for active WAL frames between resets, and raise `max_store_mb` above its default `512 MiB` (`409.6 MiB` main DB cap) for multi-million-row multi-route tables.

## CLI commands

Every command emits JSON to `stdout` (pretty-printed by default, single-line with `--json`), except `status --prometheus`, which emits plain-text Prometheus exposition format.

```sh
zerocdc check <config>
zerocdc plan <config>
zerocdc run <config> [--init] [--once]
zerocdc status <config> [--job <id>] [--prometheus]
zerocdc audit <table> --config <config> [--route <id>...] (--key <k> | --range <lo> <hi> | --whole-table)
zerocdc refresh <table> --config <config> --route <id>... (--key <k> | --range <lo> <hi> | --whole-table) [--id <id>] [--wait-ms <ms>] [--dry-run]
zerocdc hint <table> --config <config> (--key <k>... | --stdin)
zerocdc pause <config> (--table <t> | --route <r> | --all)
zerocdc resume <config> (--table <t> | --route <r> | --all)
zerocdc reload <config>
zerocdc route drop <config> --route <id>
zerocdc recover <config> --route <id> [--renew-allowance]
```

- **Operator-invoked read-only 3-way drift audit (`audit` and `refresh --dry-run`):** Runs detached from the control loop so `status`, `hints.sock` and `pause` stay responsive. Qualifies PostgreSQL targets `SELECT`-only (`qualify_readonly`, noting OpenSearch mirror enumeration's `_refresh` side effect explicitly) and performs a genuine 3-way comparison of authoritative `Source`, saved hub `baseline(r, k).digest` and actual consumer-reader sink state (`Target::lookup`, plus `Target::keys` on `mirror`) without modifying SQLite, source or logical sink rows. Emits per-route `{ checked, matched, mismatched, missing_at_sink, extra_at_sink, baseline_diverged, quarantined, sample_keys, predicted_deletes, exceeds_blast_radius }`, previewing blast radius against the identical pre-pass `baseline` denominator as dispatch.
- **Compare-before-write `Refresh`:** Before enqueuing a wire write on a `Refresh` row, the hub checks `Target::lookup`. If `actual_sink == current_source`, no outbox row exists and the key is neither uncertain nor quarantined, it skips the wire write (yielding `O(drifted)` writes on clean routes with no pending outbox entries, while whole-table inspection still reads source and destination). If `current_source` differs from `baseline.digest`, skipping still marks `baseline.digest = NULL` (falling back to `pending_recover` only on SQLite `PageFull`) so a later reversion cannot be suppressed.
- **Single-step idempotent `refresh [--id <ID>]` over live `owner.sock`:** Runtime control commands (`refresh`, `pause`, `resume`, `reload`) require a live hub listening on `owner.sock` (`status`, `plan`, `audit`, `route drop` and `recover` also retain offline access). An unknown `<ID>` creates and admits the job, a matching `<ID>` with identical `(table, routes, scope)` attaches idempotently without duplicating work and a conflicting `<ID>` errors without mutating the existing job.
- **Micro-batched hints (`hint --stdin`):** Reads newline-delimited keys or JSONL key objects from stdin and flushes best-effort batches into `hints.sock` every `64` keys or `10 ms` (`target`), composing cleanly with `psql LISTEN/NOTIFY`, `etcdctl watch`, webhooks or queue consumers.
- **Live `pause` / `resume`:** Pauses route delivery and forced scanning over `owner.sock` without altering durable bindings, bumping epochs or discarding outbox rows.
- **Status and Prometheus telemetry:** `StatusSnapshot` returns `{ healthy, tables, routes, jobs }`. Tables expose `last_pass_started_ms`, `last_pass_completed_ms`, `max_unverified_source_age_ms` (note: tracks elapsed time since pass completion or start when active, so an early-page observation can already be one full pass old when it reads near zero), `last_pass_duration_ms`, `source_calls_per_sec`, `source_bytes_per_sec` and `paused`. Routes expose `confirmed_drift_items`, `pending_deletions`, `remaining_removal_allowance`, `estimated_convergence_ms`, `paused`, `max_deletes_per_pass`, `max_delete_bps`, `copied_ms`, `coverage_ms`, `visible_ms`, `visible_items`, `disputed_items`, `quarantined_count`, `skipped_absences`, `held_reason`, `pending_recover_active`, `active_recover_active`, `uncertain_active`, `readback_streak`, `waiting_keys`, `in_flight_keys` and `dirty_keys`. Pass `--prometheus` to emit plain-text scrape-ready gauges and counters.
- **Job receipts:** `JobStatus` reports `id`, `table_id`, `stage` (`"Pending"`, `"Scanning"`, `{"AwaitingDelivery": {"drain_until": ...}}` or `"Complete"`), `accepted_ms`, `visible_ms`, `disputed`, `excluded`, `exact_keys` and `routes`. Exact-key lists (available through the control/Rust request API) are canonicalized, sorted and deduplicated before persistence and backpressure resumption. The CLI `--key` flag submits a singleton key.

## Operational tasks and recovery

- **Add, modify or drop a route:** `zerocdc reload <config>` applies config edits live against a running hub. Policy increases and binding changes are not committed to SQLite until remote qualification succeeds, `active_recover` survives tuning-only reloads, and changing one route's `columns` or policy invalidates only that route (`action: "invalidate"` in `plan`). `zerocdc route drop <config> --route <id>` removes an idle route cleanly.
- **Hand off `preserve` -> `mirror`:** Retire or revoke legacy writers on any dedicated target, add a `deletes: mirror` route (or update the binding with `plan` and `run --once`), and clear any hold with `recover` after validating safety conditions. See [the handoff walkthrough](../examples/handoff/README.md).
- **`BeforeEffect` vs `MaybeApplied` and retry resets:** `BeforeEffect` means provable absence of a durable remote effect (either failure before the first mutating wire write, or a confirmed SQL transaction rollback) and refunds tentative removal spend when `outbox.uncertain = 0`. Ambiguous failures at or after wire transmission (or surviving `in_flight = 1` rows on crash) set `outbox.uncertain = 1` on the frozen batch (forcing `verify_readback = 1` and preventing spend refund on retries) and mark only those exact keys `baseline.digest = NULL` (falling back to single-shot `pending_recover` only on SQLite `PageFull`). Once the retry or dirty-key revisit completes with verified readback, the obligation clears automatically. Committing any batch outcome or reconnecting resets the worker's retry-attempt counter.
- **Empty-source guard and blast-radius holds:** A confirmed empty whole-table acquisition (including an empty whole-table `upper(None, None)` call) commits `tables.empty_hold = 1` immediately before any subsequent query, sleep or delete dispatch and holds every `deletes: mirror` route without `allow_empty: true`. Inspect the primary, then restore rows or explicitly grant `allow_empty: true` (when `snapshot_atomic_lookup: true`) and run `recover --renew-allowance`. If `max_deletes_per_pass` or `max_delete_bps` trips, the route holds `BeforeEffect` with zero deletions sent in the offending batch.
- **Per-key quarantine:** Unrepresentable scalar values (PostgreSQL infinite dates, MySQL non-boolean `tinyint(1)` mapped as `bool`, ClickHouse dates outside `1900..=2299`) quarantine per key symmetrically across page scans and point lookups, suppressing `coverage_ms` and charging matching jobs' `excluded` without holding healthy rows or sibling routes.
- **Verification baseline:**
  - `proved`: `225` audited Lean 4 theorems (`0` `sorry`, standard axioms, fresh `leanchecker` pass) and `237` registered TLC checks across `28` TLA+ modules (`26` clean safety, `12` clean symmetry-free temporal, `167` mutation safety, `29` mutation temporal and `3` trace exports). Mutation runs intentionally stop on their expected counterexample, so only the `38` clean checks are exhaustive within their stated bounds.
  - `measured`: `125` non-ignored library unit tests (`+11` ignored live/loopback tests) in `zerocdc`, `2` binary unit tests in `zerocdc`, `2` unit tests in `zerocdc-bench` (`129` non-ignored unit tests total), and `8/8` live Docker suites covering all 8 named engine drill families (including `etcd_primary` and `http_primary`).
  - `modelled`: No machine-checked refinement links the Rust implementation or live database engines to Lean 4 or TLA+.
- **Mode handoff (`ZeroCDC <-> DBLog`):** See the specification-level dominance-fence contract in [abstract-model.md](abstract-model.md#part-4-bidirectional-mode-handoff-dominance-fence-zerocdc---dblog) (not implemented as a CLI mode).
