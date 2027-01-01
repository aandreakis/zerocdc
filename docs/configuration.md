# Configuration and reports

The hub reads a local YAML file. It requires **no source-log access**. The source continues writing its ordinary crash-recovery log. Start with the [minimal preserve example](../examples/preserve.yaml), the [PostgreSQL mirror example](../examples/orders.yaml), a [MySQL source with three sinks](../examples/mysql.yaml), the [etcd source example](../examples/etcd.yaml) or the [HTTP API source example](../examples/http-api.yaml). Keep credentials out of YAML. Off loopback, TLS is required by default (trusting system CA bundles, Mozilla WebPKI roots and optional `ca_cert` / `sslrootcert=` PEM files), with explicit plaintext opt-in (`sslmode=disable`, `ssl-mode=DISABLED` or `allow_insecure: true`). HTTP endpoints accept base URL path prefixes while rejecting query strings, fragments and redirects. The [operating guide](practitioner-guide.md) describes each engine's permissions, deployment topology and reader contract.

## Check and plan a file

```sh
target/debug/zerocdc check examples/orders.yaml
target/debug/zerocdc plan examples/orders.yaml
```

The CLI emits pretty-printed JSON by default. Pass `--json` anywhere on the command line to emit compact single-line JSON for scripts and log collectors.

For completion and offline validation in an editor supporting `yaml-language-server`, add a comment at the top of the YAML file pointing to [`examples/zerocdc.schema.json`](../examples/zerocdc.schema.json):

```yaml
# yaml-language-server: $schema=./zerocdc.schema.json
```

Adjust the relative path for your file's directory. Do not add a top-level `$schema` YAML property: the parser rejects unknown fields (`deny_unknown_fields`). Both the schema and `zerocdc check` validate identifier lengths, reserved column names, OpenSearch and ClickHouse naming rules, duration syntax and deletion-policy constraints before opening network connections.

Supply the named environment variables before running `plan`. Preflight inspects source and destination catalogs, computes per-`(table, route)` binding actions (`enroll`, `keep`, `invalidate` or `error`), and queries read-only row estimates via `Source::table_stats()` (`pg_class.reltuples` on PostgreSQL, `information_schema.TABLES` on MySQL, `/v3/kv/range` with `count_only: true` on `etcd`, and optional `est_rows` / `est_bytes` from `GET /<table.name>/meta` on `http`, with zero full-table scans). For each table, `plan` reports `est_rows`, `est_min_pass_sec` (`ceil(est_rows / page_rows) / rps`, `derived`), `est_store_mb` (`est_rows * route_count * 96 B / 1 MiB`, `target` planning heuristic), `max_store_mb` and `capacity_warning` (raised when `est_store_mb > 0.65 * (0.80 * max_store_mb)`, `target`). Because SQLite uses WAL mode (`journal_mode = WAL`, `synchronous = FULL`), `max_store_mb` allocates `80%` to usable database pages (`max_page_count`) and `20%` to `journal_size_limit` (applied on WAL reset, so provision extra filesystem headroom for active WAL frames).

ClickHouse qualification validates base table and `<base>_current` view existence and mapped column types through `system.tables`, `system.columns` and a lightweight `WHERE 1 = 0` view probe, and imports the highest retained `version` into `routes.issued` on connect and reconnect. For OpenSearch, mapped keyword strings respect the `32,766` UTF-8 byte limit [target] (oversized values quarantine per key). Test publication and the actual consumer reader on a disposable target before running in production. Apply live edits against a running hub with `zerocdc reload <config>` after reviewing `zerocdc plan <config>`.

[target] Defaults and validation limits are defined by [the parser](../crates/zerocdc/src/config.rs) and mirrored in [the editor schema](../examples/zerocdc.schema.json). SQL identifiers use `1..63` ASCII letters, digits and underscores (`^[A-Za-z0-9_]{1,63}$`). Route identifiers use `1..127` ASCII letters, digits, underscores and hyphens (`^[A-Za-z0-9_-]{1,127}$`). Environment variable names match `^[A-Za-z_][A-Za-z0-9_]*$`. SQL relations use two identifiers separated by a dot (`schema.table` or `database.table`). Concrete OpenSearch index names match `^[a-z0-9][a-z0-9_-]{0,254}$` (no leading `_` or `-`), and ClickHouse reserves column and key names `version`, `deleted`, `winner` and `latest` while limiting base table names so `<base>_current` fits within `63` characters. Durations use a positive integer with no leading zero followed by `ms`, `s`, `m`, `h` or `d` (`^[1-9][0-9]*(?:ms|s|m|h|d)$`).

## Source and table mapping

`source` and `tables` are required top-level keys. `hub` is optional: omit `hub` (or write `hub: {}`) to accept all hub defaults. Keep the working directory fixed when `hub.state_dir` is a relative path.

| Setting | Accepted values and meaning |
|---|---|
| `source.type` | `postgres`, `mysql`, `etcd` or `http`. One authoritative primary (or explicit read replica when `allow_replica: true`) per hub. `etcd` and `http` are source-only (enabled by the default `extra-sources` feature, disabled with `--no-default-features`) and rejected as route `sink`. |
| `source.url_env` | Name of an environment variable containing the source connection URL (credentials are stripped from error messages). |
| `source.allow_replica` | Optional Boolean, default `false` [target]. Permits scanning PostgreSQL hot standbys (`pg_is_in_recovery()`) or MySQL read replicas (`@@global.read_only = 1`). |
| `source.ca_cert` | Optional path to a custom CA PEM bundle added alongside OS and Mozilla WebPKI roots (fails closed if unreadable or empty). |
| `source.allow_insecure` | Optional Boolean, default `false` [target]. Explicit plaintext opt-in off loopback for HTTP sources (`sslmode=disable` or `ssl-mode=DISABLED` also opt in for SQL). |
| `hub` | Optional hub store, job and rate-budget object (see `## Hub settings`). |
| `tables` | Nonempty list of distinct source relations or logical prefixes. |
| `tables[].name` | `schema.table` for PostgreSQL, `database.table` for MySQL, key prefix `<name>/` for `etcd`, or REST resource `<name>` (`^[A-Za-z0-9_.-]{1,127}$`) for `http`. |
| `tables[].key` | Primary key column name, default `id`. |
| `tables[].key_kind` | Ordered key domain: `int` (signed 64-bit integer, default), `uuid` (canonical lowercase UUID) or `text` (byte-order-collated UTF-8 string). |
| `tables[].columns` | Nonempty mapping of non-key column names to `int`, `text`, `bool`, `date`, `timestamp`, `uuid`, `decimal` or `json`. Defines the superset of columns available to routes of this table. |
| `tables[].read_calls_per_second` | Optional per-table ceiling in `1..10000` [target]. Limits logical source acquisitions for this table within `hub.read_calls_per_second`. |
| `tables[].bytes_per_second` | Optional positive unsigned 64-bit per-table ceiling [target]. Limits serialized projected bytes read per second from this table within `hub.bytes_per_second`. |
| `tables[].routes` | Nonempty list of sink bindings for this table. |

### `etcd` source contract (`source.type: etcd`)

[target] Reads an etcd v3 HTTP/JSON gRPC-gateway endpoint (TLS required off loopback unless `allow_insecure: true`). Zero writes, leases or watches are issued. All requests disable redirects, ignore proxy environment variables, enforce `hub.timeout_ms`, cap response bodies at `32` MiB and send `"serializable": false` for linearizable Raft `ReadIndex` reads. Every response must echo the pinned non-zero `header.cluster_id` captured on connect (lineage prefix `etcd1:{cluster_id}`).

- **Key encoding.** For `key_kind: int`, each signed `i64` key `k` maps to a 16-character lowercase hex string under `<table.name>/`: `enc(k) = (k as u64) ^ (1 << 63)`, preserving signed numeric order under etcd's lexicographic byte order (`i64::MIN` -> `0000000000000000`, `-1` -> `7fffffffffffffff`, `0` -> `8000000000000000`, `i64::MAX` -> `ffffffffffffffff`). `uuid` keys use canonical 36-character lowercase hyphenated strings under `<table.name>/`, and `text` keys use UTF-8 suffixes under `<table.name>/`. Malformed keys hold the route.

```python
def encode_etcd_key(table: str, k: int) -> str:
    assert -(1 << 63) <= k < (1 << 63)
    return f"{table}/{((k & 0xFFFFFFFFFFFFFFFF) ^ (1 << 63)):016x}"
```

- **Value encoding.** Base64-decoded value bytes must be a UTF-8 JSON object (strict canonical RFC 4648 padding). If `table.key` is present in the JSON object, its value must match the decoded key `k`. Every column declared in `table.columns` must be explicitly present as `null` or an exact canonical value matching its declared field type. Unmapped extra JSON fields are ignored.
- **Reads and atomic lookup.** `page` calls `/v3/kv/range` in ascending key order and holds on contradictory short pages (`more: true` with fewer than `limit` rows, or `count > 0` with empty `kvs`). `upper` uses `sort_order: "DESCEND"`, `sort_target: "KEY"`, `limit: 1`, `keys_only: true`. `lookup(keys)` plus `nonempty` runs at one immutable MVCC revision `R`: a linearizable `limit: 1`, `keys_only: true` range over `[<table.name>/, <table.name>0)` yields `(R, nonempty)`, followed by read-only `/v3/kv/txn` chunks of at most `64` ops pinned to `revision: R`.
- **Error classification.** Compaction (`mvcc: required revision has been compacted`), HTTP `429`, `5xx`, transport timeouts and leader changes return `unavailable` (discarding any partial multi-chunk lookup cleanly without mixing revisions). Auth errors (`401`/`403`/permission denied), `header.cluster_id` drift, invalid base64 and malformed keys or values return `held`.

### `http` source contract (`source.type: http`)

[target] Reads a key-ordered JSON HTTP/REST API (TLS required off loopback unless `allow_insecure: true`, base URL path prefixes permitted). Zero mutations are issued. All requests disable redirects and transport retries, ignore proxy environment variables, enforce `hub.timeout_ms`, cap bodies at `32` MiB, require `Content-Type: application/json` (accepting media-type parameters such as `charset=utf-8`), and strip URL credentials from logs and errors. Basic auth via `url_env` is supported. See [`examples/http-bridge/rest_bridge.py`](../examples/http-bridge/rest_bridge.py) for a reference adapter. Every endpoint lives under `<base_path>/<table.name>/`:

| Endpoint | Request | Required JSON response |
|---|---|---|
| `GET /<table.name>/meta` | none | `{"lineage": "<nonempty id>", "key": "<col>", "key_kind": "int"\|"uuid"\|"text", "columns": {"<col>": "<type>", ...}, "snapshot_atomic_lookup": <bool>, "max_page_rows": <int >= hub.page_rows>}` plus optional `"est_rows"` and `"est_bytes"` integers for `plan`. |
| `GET /<table.name>/upper` | optional `after` and `end` query bounds | `{"lineage": "<id>", "upper": <key or null>}` within the requested bounds when non-null. |
| `GET /<table.name>/page` | `limit` plus optional `after` and `end` bounds | `{"lineage": "<id>", "rows": [{...}, ...], "complete": true}` with strictly ascending keys within bounds (`complete: false` or truncated pages hold). |
| `POST /<table.name>/lookup` | `{"keys": [<key>, ...]}` | `{"lineage": "<id>", "rows": [{...}, ...], "nonempty": <bool>, "snapshot_atomic": <bool>, "complete": true}` with unique keys drawn from the requested list. |

- **Strict validation and non-atomic REST mode.** `meta` binds `http1:{lineage}` and verifies `key == table.key`, `max_page_rows >= hub.page_rows`, and matching types for every mapped column (extra unmapped columns are tolerated). Every `/upper`, `/page` and `/lookup` response must echo the bound `lineage`. Exact JSON integers are preserved losslessly across `i64` (float-encoded integers hold), and non-zero sub-microsecond timestamp fractions are rejected. When `snapshot_atomic_lookup` is `false`, `deletes: preserve` is permitted unconditionally, while `deletes: mirror` statically rejects `allow_empty: true` and confirms deletions across two consecutive passes via `baseline.suspect_gen`.
- **Error classification.** HTTP `408`, `429` (honoring bounded integer or HTTP-date `Retry-After`), `500`, `502`, `503`, `504` and transport or timeout errors return `unavailable`. Redirects (`3xx`), other `4xx` responses, bad `Content-Type`, bodies over `32` MiB, malformed JSON, `complete: false` (or omitted `complete` on `/lookup`) and `lineage` drift return `held`.

## Hub settings

[target] All fields in `hub` are optional. Integer ranges include both endpoints.

| Field | Default | Meaning and limits |
|---|---:|---|
| `state_dir` | `zerocdc-state` | Nonempty private directory (`0700`) for the 5-table SQLite WAL store, `owner.lock`, `owner.sock` and `hints.sock`. |
| `page_rows` | `256` | `1..4096` rows per acquisition page. |
| `max_store_mb` | `512` | `>= 1` MiB. Splits `80%` to SQLite `max_page_count` and `20%` to `journal_size_limit` (applied at WAL reset, so provision extra disk headroom for active WAL frames). |
| `max_jobs` | `64` | `1..10000` active Refresh jobs, with bounded completed-job history. |
| `read_calls_per_second` | `10` | `1..10000` global logical source acquisitions per second across all tables in one running process. |
| `hint_read_calls_per_second` | unset | Optional `1..10000` dedicated rate budget for `hints.sock` fast-lane point lookups (bypasses the projected byte meter). |
| `bytes_per_second` | `8000000` | Positive unsigned 64-bit integer. Hub-wide projected byte rate ceiling for ordinary acquisitions (individual delays capped at `10 s`). |
| `timeout_ms` | `10000` | Positive unsigned 64-bit milliseconds per bounded source operation (`tokio::time::timeout`, plus `SET LOCAL lock_timeout` and `statement_timeout` on PostgreSQL). |
| `interval_ms` | `60000` | Positive unsigned 64-bit milliseconds between completion of one Follow pass and eligibility for the next in continuous mode. |

**For a DBA with a hard limit**, each upper endpoint, page or batch of lookups is one logical acquisition. A single acquisition may execute several SQL statements, and connection setup, transaction control and catalog checks add work. A new process starts with a fresh meter, so repeated `--once` runs can bunch requests, and one wide batch can exceed the nominal byte rate before the next delay. Use [the isolated source measurement](../benchmarks/cost.md) to calibrate. Decline a deployment that requires a hard statement, network, CPU or physical I/O ceiling from these meters.

## Route settings

[target] Each element of `tables[].routes` binds one sink and its deletion policy under the unified single-batch-in-flight delivery contract. Use a stable `id` across `audit`, `refresh`, `pause`, `resume`, `reload`, `route drop` and `recover` commands. See [the operating guide](practitioner-guide.md#supported-engines-and-bindings) and [the HTTP fixture](../docker/init-http.sh) for OpenSearch index mappings and ClickHouse `*MergeTree` history table and `<base>_current` view definitions.

**Binding vs live-reloadable settings.** Each `(table, route)` stores an immutable binding signature plus monotonic `binding_gen` covering source lineage, key and mapped columns, sink identity, reader contract and `deletes`. Tuning fields (`pending_keys`, `flush_every_ms`, `readback`, `readback_hold_after`, `force_refresh_every`, `removal_limit`, `max_deletes_per_pass`, `max_delete_bps`) apply without full-hub re-seeding, and `zerocdc reload <config>` updates a running hub over `owner.sock` without committing policy or binding changes to SQLite until remote qualification succeeds. Changing one route's `columns` or `deletes` invalidates only that route while keeping sibling routes intact.

| Field | Default | Meaning and restrictions |
|---|---|---|
| `id` | required | Unique route identifier across the hub (`^[A-Za-z0-9_-]{1,127}$`). |
| `sink` | required | `postgres`, `opensearch` or `clickhouse`. |
| `url_env` | required | Name of the environment variable holding the sink connection URL. |
| `target` | required | Qualified SQL relation (`schema.table` / `database.table`) or concrete OpenSearch index (`^[a-z0-9][a-z0-9_-]{0,254}$`). Physical target overlap is rejected whenever either route uses `deletes: mirror`. |
| `ca_cert` | unset | Optional path to a custom CA PEM bundle (fails closed if unreadable or empty). |
| `allow_insecure` | `false` | Explicit plaintext opt-in off loopback for HTTP sinks (`sslmode=disable` also opts in for PostgreSQL). |
| `deletes` | `preserve` | `preserve` (never emits deletions) or `mirror` (deletes confirmed absences within configured blast-radius and allowance guards). |
| `removal_limit` | unset | Cumulative removal wire-attempt allowance (`>= 1`) on `mirror`. At least one of `removal_limit`, `max_deletes_per_pass` or `max_delete_bps` is required when `deletes: mirror`. Forbidden under `preserve`. |
| `max_deletes_per_pass` | unset | Per-pass deletion blast-radius count cap (`>= 1`) on `mirror`, enforced cumulatively across a pass `BeforeEffect`. Forbidden under `preserve`. |
| `max_delete_bps` | unset | Per-pass deletion blast-radius cap in basis points (`1..10000` of pre-pass route `baseline` row count) on `mirror`, enforced cumulatively across a pass `BeforeEffect`. Forbidden under `preserve`. |
| `allow_empty` | `false` | Permits mirror deletion during a confirmed empty-source observation. Forbidden under `preserve` and statically rejected on `mirror` when `snapshot_atomic_lookup: false`. |
| `columns` | all table columns | Optional nonempty list of unique column names from `tables[].columns` projected to this route. |
| `pending_keys` | `2048` | Optional positive per-route waiting outbox key cap. Overflow marks `baseline(r, k).digest = NULL` directly in SQLite (falling back to single-shot `pending_recover` only on SQLite `PageFull`). |
| `flush_every_ms` | `0` | Optional integer `>= 0` coalescing window in milliseconds for ordinary Follow writes (bypassed on Bootstrap, Refresh, hints, protected rows and retries). |
| `force_refresh_every` | off | Optional duration (`^[1-9][0-9]*(?:ms|s|m|h|d)$`) scheduling recurring forced recovery walks. |
| `readback` | `on_refresh` | `on_refresh` (1-call Follow, verified readback on Refresh and recovery) or `always` (verified readback on every batch). |
| `readback_hold_after` | `3` | `1..100` consecutive post-apply `Disputed` readback batches tolerated before holding a route. Resets to `0` on a clean confirmed batch. |

## Commands, exit codes and error codes

`check`, `plan`, `run`, `status`, `pause`, `resume`, `reload`, `route drop` and `recover` take `<CONFIG>` positionally. `audit`, `refresh` and `hint` take `<TABLE>` positionally with a required `--config <CONFIG>` flag. Omitting `--key`, `--range` and `--whole-table` on `audit` or `refresh` selects the whole table. Runtime control commands (`refresh` without `--dry-run`, `pause`, `resume`, `reload`) require a live hub listening on `owner.sock`, while `status`, `plan`, `audit`, `refresh --dry-run`, `route drop` and `recover` also operate offline against `state_dir`. Every command writes JSON to `stdout` on completion (except `status --prometheus`, which emits plain-text Prometheus metrics) or structured error JSON to `stderr` on failure.

| Exit code | Condition and stream |
|---:|---|
| `0` | Command succeeded (or `--help` / `--version` printed), `ok` is not `false` and `healthy` is not `false`. Output is written to `stdout`. |
| `1` | Runtime error written to `stderr` as `{"error": "<code>", "message": "..."}`, `plan` wrote `"ok": false` to `stdout`, or `status` or `run --once` wrote `"healthy": false` to `stdout`. Querying `status <CONFIG> --job <ID>` for an unknown or evicted ID exits `1` with `{"error": "scope_denied", "message": "scope denied: unknown job"}` on `stderr`. |
| `2` | Invalid CLI syntax, unknown flag or missing required argument. Writes `{"error": "invalid_command", "message": "..."}` to `stderr`. |

| `error` code | Meaning |
|---|---|
| `invalid_command` | CLI flag or argument parsing failure (exit code `2`). |
| `invalid_config` | YAML parse or unknown-field error, out-of-range setting, unset or invalid `url_env`, or conflicting physical source or target binding. |
| `held` | Active `owner.lock` contention by another live owner, binding mismatch, catalog or lineage rejection, unexpected empty source without `allow_empty`, blast-radius or `removal_limit` hold, or a route hold requiring operator recovery. |
| `unavailable` | Operation exceeded `hub.timeout_ms`, `refresh --wait-ms` timed out before completion, required live `owner.sock` was not running, transient SQL or HTTP unavailability, or connection drop. |
| `quarantined` | Unrepresentable or out-of-domain scalar value isolated per key (such as PostgreSQL infinite dates, non-boolean MySQL `tinyint(1)` mapped as `bool` or ClickHouse dates outside `1900..2299`). |
| `local_state` | Filesystem, SQLite or encoding failure inside `hub.state_dir` (including uninitialized `hub.sqlite` before `--init`). |
| `capacity` | All `hub.max_jobs` active request slots are full, or SQLite hit `hub.max_store_mb` (`PageFull`) with no drainable route work. |
| `scope_denied` | Unknown table, route or job ID (`status --job`), missing or conflicting `refresh` or `hint` flags, conflicting `refresh --id` parameters, or missing `--renew-allowance` when recovering an exhausted allowance. |

## Read the JSON result

- **Offline check (`zerocdc check`).** Emits `{"ok": true, "tables": <count>}` after validating YAML syntax, schema rules and route deletion guards offline.
- **Plan preview (`zerocdc plan`).** Emits `PlanDiff` with `{ ok, entries, tables }`: top-level `ok` (Boolean, exiting `1` when `false`), per-route `entries[]` (`table`, `route`, `action` in `enroll | keep | invalidate | error`, and `reason`), and per-table `tables[]` feasibility estimates (`table`, `est_rows`, `est_min_pass_sec`, `est_store_mb`, `max_store_mb`, `capacity_warning`).
- **Status snapshot (`zerocdc status` and `run --once`).** Emits `StatusSnapshot` with `{ healthy, tables, routes, jobs }`. `healthy` is `true` when no route has a non-null `held_reason`. Pass `--prometheus` to export all table and route gauges and counters in Prometheus text format.
- **Per-table freshness and rate telemetry (`tables[]`).** Each `TableStatus` entry reports `table_id`, `table_gen`, `name`, `key_kind`, `source_lineage`, `lineage_restricted`, `schema_hash`, `generation`, `empty_hold`, `cursor_active`, `last_pass_started_ms`, `last_pass_completed_ms`, `max_unverified_source_age_ms` (elapsed time since pass completion, or since pass start while a pass is active), `last_pass_duration_ms`, `source_calls_per_sec`, `source_bytes_per_sec` and `paused`.
- **Per-route convergence, queue and allowance telemetry (`routes[]`).** Each `RouteStatus` entry reports `route_id`, `table_id`, `name`, `binding_sig`, `binding_gen`, `target_lineage`, `lineage_restricted`, `removal_limit`, `max_deletes_per_pass`, `max_delete_bps`, `issued`, `spent`, `copied_ms`, `coverage_ms`, `visible_ms`, `visible_items`, `disputed_items`, `confirmed_drift_items`, `quarantined_count`, `skipped_absences`, `held_reason`, `recover_active`, `pending_recover_active`, `active_recover_active`, `uncertain_active`, `readback_streak`, `waiting_keys`, `in_flight_keys`, `dirty_keys`, `pending_deletions`, `remaining_removal_allowance`, `estimated_convergence_ms` and `paused`.
- **Coverage and visibility timestamps.** [target] `copied_ms`, `coverage_ms`, `visible_ms` and `accepted_ms` are Unix timestamps in milliseconds where available. Per-route `coverage_ms` advances independently for each route only when a complete whole-table (`All`), non-exact-key, non-seed forced task finishes with zero route `disputed` items, zero route `excluded` items (including quarantines and non-atomic first-pass orphan deferrals) and matching `binding_gen`.
- **Observe-only drift audit (`zerocdc audit` and `refresh --dry-run`).** Emits `table` and per-route `routes[]` with `{ route, checked, matched, mismatched, missing_at_sink, extra_at_sink, baseline_diverged, quarantined, sample_keys, predicted_deletes, exceeds_blast_radius }` without mutating SQLite, source or logical sink rows.
- **Refresh submission and job receipts (`jobs[]` and `status --job <ID>`).** Submitting `refresh [--id <ID>]` without `--wait-ms` against a live hub returns `{"id": "<ID>", "status": "accepted", "new_work": true}` on creation or `{"id": "<ID>", "status": "recognized", "new_work": false}` when attaching idempotently to an existing job with identical `(table, routes, scope)`. Passing `--wait-ms <MS>` blocks until completion and returns the `JobStatus` receipt directly. Each `JobStatus` reports `id`, `table_id`, `stage` (`"Pending"`, `"Scanning"`, `{"AwaitingDelivery": {"drain_until": ...}}` or `"Complete"`), `accepted_ms`, `visible_ms`, `disputed`, `excluded`, `exact_keys` and `routes`. Only when every selected route completes with `disputed == false` and `excluded == 0` does job `visible_ms` record reader-verified completion across the request.
