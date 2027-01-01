# ZeroCDC

Keep search indexes, warehouses and replica tables aligned with an authoritative primary database using only read-only queries. ZeroCDC installs no triggers, helper tables, replication slots or binlog readers on the source.

[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE) [![Systems Paper](https://img.shields.io/badge/arXiv-2612.49671-b31b1b.svg)](https://arxiv.org/abs/2612.49671) [![Theory Paper](https://img.shields.io/badge/arXiv-2612.25885-b31b1b.svg)](https://arxiv.org/abs/2612.25885)

[Article](https://aandreakis.com/posts/zerocdc-replicating-database-state-without-a-change-log) | [Overview](https://aandreakis.com/zerocdc) | [Quickstart](#quickstart) | [Sources and sinks](#sources-and-sinks) | [Configuration](#configuration) | [CLI](#cli) | [Operating guide](docs/practitioner-guide.md) | [Papers and verification](#papers-and-verification)

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="figures/readme/overview-dark.svg">
    <img src="figures/readme/overview-light.svg" width="820" alt="Applications commit writes to the primary database and may send optional key-only hints to the ZeroCDC hub. The hub reads ordered primary-key chunks and hinted rows from the primary, keeps per-sink SQLite queues and fingerprints, applies changes to PostgreSQL, OpenSearch and ClickHouse, and reads back rows to verify delivery.">
  </picture>
</p>

ZeroCDC requires **no source-log access**. The primary database continues writing its ordinary internal crash-recovery log as usual, and ZeroCDC never reads that log.

ZeroCDC is released under [Apache-2.0](LICENSE) as an unsupported research reference implementation, and pull requests are currently ignored. If the project gains enough traction, active maintenance and contributions may be reconsidered.

## How it works

- **Shared chunked scans.** A local hub reads each configured source table in primary-key order, one bounded chunk at a time within configured read budgets, and shares every chunk across all configured sinks. A newly added sink fills online from the same scan while existing sinks continue updating.
- **Optional key-only hints.** An application or notification bridge can tell the hub which key changed without sending row data. The hub reads the current row back from the source, so a late, duplicated or dropped hint cannot put stale data into a sink.
- **One writer per sink.** Initial copies, ongoing updates and targeted repairs for a sink pass through one local SQLite queue with a single batch in flight. A background repair cannot overtake a newer live update and overwrite a sink with an older value.
- **Audit and in-place refresh.** A destination can drift even when the source has not changed, for example after a dropped dual write, a delayed retry or a manual sink edit. `zerocdc audit` compares the live source, the hub's saved per-sink fingerprint and the live sink row without writing anything, and `zerocdc refresh` rewrites only the rows that disagree (and removes orphan rows on `deletes: mirror` routes).

| State | Order `7` |
|---|---|
| Source | `pending` |
| Saved hub fingerprint | Matches `pending` |
| Destination | `wrong` |

Chunked scans observe current state rather than intermediate transitions, so a row that changes from `A` to `B` and back to `A` between reads collapses to `A`. When consumers require full event history, such as payment workflows or an audit ledger, use log-based CDC or a transactional outbox. For an illustrated walkthrough with interactive diagrams, read the [article](https://aandreakis.com/posts/zerocdc-replicating-database-state-without-a-change-log) (also included offline at [`blog/index.html`](blog/index.html)).

## Sources and sinks

| Engine | Source | Sink | Notes | Example |
|---|---|---|---|---|
| PostgreSQL | Yes | Yes | Primary by default, or hot standby with `allow_replica: true`. Read-only `SELECT` role on source | [`examples/preserve.yaml`](examples/preserve.yaml) |
| MySQL | Yes | No | InnoDB primary by default, or read replica with `allow_replica: true`. `text` keys require `NO PAD` `utf8mb4_0900_bin` | [`examples/mysql.yaml`](examples/mysql.yaml) |
| etcd | Yes | No | Linearizable v3 HTTP/JSON gateway reads (`serializable: false`) with pinned cluster identity | [`examples/etcd.yaml`](examples/etcd.yaml) |
| HTTP JSON API | Yes | No | Ordered pagination and point lookups (`meta`, `upper`, `page`, `lookup`). See the [REST bridge](examples/http-bridge/rest_bridge.py) | [`examples/http-api.yaml`](examples/http-api.yaml) |
| OpenSearch | No | Yes | Concrete index with one document per row, bulk follow and verified read-back on refresh | [`examples/search.yaml`](examples/search.yaml) |
| ClickHouse | No | Yes | History-preserving `*MergeTree` or `ReplacingMergeTree` table paired with a `<target>_current` view | [`examples/warehouse.yaml`](examples/warehouse.yaml) |

The `extra-sources` Cargo feature (`etcd` and `http`) is enabled by default. Build with `--no-default-features` for PostgreSQL and MySQL sources only:

```sh
cargo build --locked --target-dir target -p zerocdc
cargo build --locked --target-dir target -p zerocdc --no-default-features
```

Each table binds an ordered primary key (`int`, `uuid` or `text`) and mapped columns (`int`, `text`, `bool`, `date`, `timestamp`, `uuid`, `decimal` or `json`). TLS is required off loopback by default. See the [operating guide](docs/practitioner-guide.md) for engine grants and certificate options.

## When to use ZeroCDC

Use ZeroCDC when downstream readers need current state from a source where logical replication slots, binlog access, triggers or schema changes are unavailable, when multiple sinks share one primary read budget, or when destinations need read-only drift auditing and surgical repair.

| Approach | Source changes | Live changes | Filling a new sink | Drift repair | Source load |
|---|---|---|---|---|---|
| Outbox or triggers | Table or trigger | Full event history | Separate backfill | Drift goes unseen | Scales with writes |
| Application dual writes | Every writing service | Lost on crash | Separate backfill | Repair jobs race live writes | No extra reads |
| Timestamp polling | Indexed timestamp column | Misses hard deletes | Only stamped rows | Drift goes unseen | Index range scans |
| Snapshot diff | None, read-only | Current state | Full dump | Source-only diff misses sink drift | Full dump bursts |
| **ZeroCDC** | **None, read-only** | **Current state** | **Online, in chunks** | **In place, only drifted rows** | **Chunked scans plus point reads** |

Use something else when:
- Transaction-log CDC is permitted on the primary. Log-based CDC captures every committed change directly.
- Downstream consumers require every intermediate state transition rather than current row values.
- The table is small enough that a periodic full export and reload meets freshness requirements.
- The table is very large and write-heavy, and source outbox tables, triggers or log-based CDC are allowed. Full-table scan cost grows with table cardinality rather than write rate.

<a id="copy-and-repair-a-table"></a>
## Quickstart
Run from the repository root on a private disposable Unix host with Bash, Python, Docker Compose, Rust via `rustup` and a C toolchain for bundled SQLite. The demo fixture binds loopback ports with published demo passwords.

In **Terminal A**, build the CLI, start the disposable PostgreSQL stack, validate [`examples/preserve.yaml`](examples/preserve.yaml), run one initial pass and start the continuous hub:

```sh
cargo build --locked --target-dir target -p zerocdc
bash scripts/demo.sh up
source .local/demo.env
bin=target/debug/zerocdc
cfg=examples/preserve.yaml
$bin check "$cfg"
$bin plan "$cfg"
$bin run "$cfg" --init --once
bash scripts/demo.sh sql -c 'TABLE replica.orders ORDER BY id'
```

`replica.orders` now holds the primary rows alongside pre-existing sink-only row `999`, which `deletes: preserve` retains:

```text
 id  | status  | amount |    day
-----+---------+--------+------------
  -2 | packed  |    325 | 2026-05-01
   7 | pending |   1550 | 2026-05-02
  42 |         |    900 | 2026-05-03
 999 | orphan  |      0 |
```

Leave the hub running in **Terminal A**:

```sh
$bin run "$cfg"
```

## Repair drift
In **Terminal B** at the repository root, corrupt order `7` directly on the destination, inspect the mismatch with `audit` without writing, submit a scoped `refresh` over the live control socket and confirm repair:

```sh
source .local/demo.env
bin=target/debug/zerocdc
cfg=examples/preserve.yaml
$bin status "$cfg"
bash scripts/demo.sh sql -c "UPDATE replica.orders SET status='wrong' WHERE id=7"
$bin audit public.orders --config "$cfg" --route copy --key 7
$bin refresh public.orders --config "$cfg" --route copy --key 7 --id fix_order --wait-ms 30000
$bin status "$cfg" --job fix_order
bash scripts/demo.sh sql -c 'SELECT id, status FROM replica.orders WHERE id=7'
$bin audit public.orders --config "$cfg" --route copy --key 7
```

`status --job fix_order` reports `"stage": "Complete"` with a non-null `"visible_ms"`, `replica.orders` returns `pending` for key `7`, and the second `audit` reports zero mismatches. Stop the hub with `Ctrl+C` in **Terminal A**, then tear down the demo stack and move the local state directory aside:

```sh
bash scripts/demo.sh down
mv .local/preserve ".local/preserve-$(date +%s)"
```

Next steps:
- **Mirror deletes:** [`examples/orders.yaml`](examples/orders.yaml) removes orphan row `999` within configured deletion guards.
- **Two routes and narrowed grants:** [`examples/two-routes.md`](examples/two-routes.md) adds a dedicated `mirror` report beside a `preserve` copy.
- **MySQL, OpenSearch and ClickHouse:** run `bash scripts/demo.sh up full`, reload `.local/demo.env` and inspect [`examples/mysql.yaml`](examples/mysql.yaml), [`examples/search.yaml`](examples/search.yaml) and [`examples/warehouse.yaml`](examples/warehouse.yaml).
- **etcd and HTTP sources:** see [`examples/etcd.yaml`](examples/etcd.yaml), [`examples/http-api.yaml`](examples/http-api.yaml) and [`examples/http-bridge/rest_bridge.py`](examples/http-bridge/rest_bridge.py).
- **Live writer handoff (`preserve` -> `mirror`):** run `bash scripts/handoff.sh` ([`examples/handoff/README.md`](examples/handoff/README.md)).

## Configuration
A YAML file declares one source, optional local `hub` budgets, and the source tables and destination routes (`examples/preserve.yaml`):

```yaml
# yaml-language-server: $schema=./zerocdc.schema.json
source: { type: postgres, url_env: SOURCE_URL }
hub: { state_dir: .local/preserve }
tables:
  - name: public.orders
    key: id
    columns: { status: text, amount: int, day: date }
    routes:
      - id: copy
        sink: postgres
        url_env: PG_TARGET_URL
        target: replica.orders
        deletes: preserve
```

Keep credentials in environment variables (`url_env`). Validate files in editors with [`examples/zerocdc.schema.json`](examples/zerocdc.schema.json) via the `# yaml-language-server` comment above. Unknown fields and top-level `$schema` YAML keys are rejected. Run `zerocdc check` for offline validation and `zerocdc plan` to verify live catalogs, physical non-overlap and storage estimates.

| Policy | Behavior and guards |
|---|---|
| `deletes: preserve` | Default. Leaves destination rows intact when source keys disappear and ignores sink-only rows |
| `deletes: mirror` | Deletes confirmed absences on targets owned by the source. Requires `removal_limit`, `max_deletes_per_pass` or `max_delete_bps`, and holds on an unexpected empty source unless `allow_empty: true` |

See [`docs/configuration.md`](docs/configuration.md) for all fields, defaults and HTTP/etcd source contracts.

## CLI
`<CONFIG>` is a YAML path and `<TABLE>` is a configured `tables[].name`. `[SCOPE]` is `--key <K>`, `--range <LO> <HI>` or `--whole-table` (omitting scope selects the whole table). `TARGET` is `--table <T>`, `--route <ID>` or `--all`.

| Command | Live hub required | Purpose |
|---|---|---|
| `check <CONFIG>` | No | Validate configuration syntax and rules offline |
| `plan <CONFIG>` | No (uses `owner.sock` if running) | Qualify catalogs, preview route actions (`enroll`, `keep`, `invalidate`, `error`) and estimate table sizing |
| `run <CONFIG> [--init] [--once]` | No (acquires `owner.lock`) | Start the continuous hub or execute one pass (`--once`) |
| `status <CONFIG> [--job <ID>] [--prometheus]` | No (uses `owner.sock` if running) | Inspect hub health, table/route telemetry, a job receipt or Prometheus metrics |
| `audit <TABLE> --config <CONFIG> [--route <ID>...] [SCOPE]` | No (uses `owner.sock` if running) | Read-only comparison of source, hub fingerprints and live destination rows |
| `refresh <TABLE> --config <CONFIG> --route <ID>... [SCOPE] [--id <JOB>] [--wait-ms <MS>] [--dry-run]` | Yes (`--dry-run` works offline) | Submit an idempotent compare-before-write repair job (or preview via `--dry-run`) |
| `hint <TABLE> --config <CONFIG> (--key <K>... \| --stdin)` | Best-effort (`hints.sock`) | Send key-only wakeups as arguments or newline/JSONL lines on `stdin` |
| `pause <CONFIG> <TARGET>` | Yes (`owner.sock`) | Pause route delivery and forced scans without dropping queued work |
| `resume <CONFIG> <TARGET>` | Yes (`owner.sock`) | Resume paused tables or routes |
| `reload <CONFIG>` | Yes (`owner.sock`) | Qualify and apply configuration updates on a running hub |
| `route drop <CONFIG> --route <ID>` | No (uses `owner.sock` if running) | Drop an idle route without disturbing sibling routes |
| `recover <CONFIG> --route <ID> [--renew-allowance]` | No (uses `owner.sock` if running) | Clear a route hold after verifying safety preconditions |

| Local state file | Role inside `hub.state_dir` |
|---|---|
| `owner.sock` | Unix stream socket serving live control requests (`status`, `plan`, `audit`, `refresh`, `pause`, `resume`, `reload`, `route drop`, `recover`) |
| `hints.sock` | Unix datagram socket receiving payload-free key hints |
| `hub.sqlite` | Local SQLite WAL store protected by `owner.lock` |

Every command writes JSON to `stdout` (pass `--json` for single-line output), except `status --prometheus`, which writes plain-text metrics. Key top-level fields: `check` emits `{ok, tables}`, `plan` emits `{ok, entries, tables}`, `status` and `run --once` emit `{healthy, tables, routes, jobs}`, `audit` and `refresh --dry-run` emit `{table, routes}`, and `refresh` emits `{id, status, new_work}` (or the `JobStatus` receipt `{id, table_id, stage, accepted_ms, visible_ms, disputed, excluded, exact_keys, routes}` when `--wait-ms` completes). Errors write `{"error": "<code>", "message": "..."}` to `stderr`. Exit codes are `0` (success), `1` (runtime error, `ok: false` or `healthy: false`) and `2` (`invalid_command`).

## Safety and recovery
| Condition | Route state and operator action |
|---|---|
| Unexpected empty source (`tables[].empty_hold`) | Holds `mirror` routes (`routes[].held_reason`). Confirm primary health, credentials and table contents before restoring rows or granting `allow_empty: true` |
| `removal_limit` or per-pass delete cap reached | Holds the route (`routes[].held_reason`). Run `audit` to inspect `predicted_deletes`, verify target ownership and run `recover --route <ID> --renew-allowance` |
| Repeated read-back disagreement (`readback_streak`) | Holds the route (`routes[].held_reason`). Retire or fence competing destination writers, then run `recover --route <ID>` |
| Binding, lineage or schema mismatch | Holds the route (`routes[].held_reason`). Review catalog changes with `zerocdc plan <CONFIG>` and apply via `reload` or restart |
| Quarantined scalar value (`routes[].quarantined_count`) | Isolates the key without holding the route (`held_reason` stays `null`, suppresses `coverage_ms` and increments job `excluded`). Fix the value or mapping, then re-run `refresh` |

```sh
zerocdc recover <CONFIG> --route <ID>
zerocdc recover <CONFIG> --route <ID> --renew-allowance
```

See [operational tasks and recovery](docs/practitioner-guide.md#operational-tasks-and-recovery) for detailed runbooks.

## Papers and verification
- **Systems paper:** [*ZeroCDC: One-to-Many Database Replication Without a Change Log*](https://arxiv.org/abs/2612.49671) ([PDF](paper/zerocdc.pdf), source under [`paper/`](paper/)).
- **Theory paper:** [*Foundations of State Replication Without a Change Log*](https://arxiv.org/abs/2612.25885) ([formal archive](https://doi.org/10.5281/zenodo.25225648)).

| Artifact | Contents |
|---|---|
| [Abstract model](docs/abstract-model.md) | Protocol state machine, invariants, assumptions, engine fault drills and mode-handoff specification |
| [Lean 4 proofs](specs/lean/ASSUMPTIONS.md) | Machine-checked theorems and explicit environmental vs implementation hypotheses |
| [TLA+ models](specs/tla/README.md) | Bounded safety and temporal liveness models paired with negative-control mutations |
| [Benchmark observations](benchmarks/observations/README.md) | Recorded container experiments, hardware configuration, raw NDJSON logs and analysis |
| [Reproduction guide](ARTIFACT.md) | Pinned toolchains, verification suites, Docker benchmark drivers and archive checks |

Lean 4 proofs and TLA+ checks verify the protocol models under stated environmental assumptions, with no machine-checked refinement connecting the Rust implementation or live database adapters to the formal models.

```sh
bash scripts/verify.sh fast          # prose hygiene, deterministic evidence, cargo fmt, clippy, unit tests
bash scripts/verify.sh schema        # JSON Schema validation against examples and negative cases
bash scripts/verify.sh formal-lean   # Lean 4 build, axiom audit and fresh leanchecker kernel replay
bash scripts/verify.sh formal-tla    # TLA+ safety, temporal and mutation suite (or 'formal' for both)
bash scripts/verify.sh live          # disposable Docker integration suites and engine fault drills
bash scripts/verify.sh papers        # systems manuscript PDF (paper/zerocdc.pdf) and figure gallery
bash scripts/verify.sh web           # headless Chromium offline check of blog/index.html
```

## Repository layout
| Path | Purpose |
|---|---|
| [`crates/zerocdc/`](crates/zerocdc/) | Rust library and `zerocdc` CLI ([`main.rs`](crates/zerocdc/src/main.rs), [`config.rs`](crates/zerocdc/src/config.rs), [`control.rs`](crates/zerocdc/src/control.rs)) |
| [`crates/zerocdc-bench/`](crates/zerocdc-bench/) | Disposable benchmark drivers, workload comparators and fault drills |
| [`examples/`](examples/) | Sample YAML configurations, [`zerocdc.schema.json`](examples/zerocdc.schema.json), REST bridge and handoff walkthrough |
| [`docs/`](docs/) | [Operating guide](docs/practitioner-guide.md), [configuration reference](docs/configuration.md) and [abstract model](docs/abstract-model.md) |
| [`specs/lean/`](specs/lean/) | Lean 4 read-only protocol proofs and axiom audit |
| [`specs/tla/`](specs/tla/) | TLA+ safety and temporal models |
| [`paper/`](paper/) | Systems paper LaTeX sources, figures and compiled [`zerocdc.pdf`](paper/zerocdc.pdf) |
| [`blog/`](blog/) | Self-contained offline copy of the [illustrated article](https://aandreakis.com/posts/zerocdc-replicating-database-state-without-a-change-log) ([`blog/index.html`](blog/index.html)) |
| [`benchmarks/`](benchmarks/) | Benchmark methodology notes and recorded [`observations/`](benchmarks/observations/README.md) |
| [`docker/`](docker/) | Pinned disposable Docker Compose database services |
| [`scripts/`](scripts/) | Verification, demo, live drill and reproduction scripts |
| [`ARTIFACT.md`](ARTIFACT.md) | End-to-end reproduction instructions |

## License
Released under the [Apache License 2.0](LICENSE). See [CONTRIBUTING.md](CONTRIBUTING.md) for maintenance and contribution status.
