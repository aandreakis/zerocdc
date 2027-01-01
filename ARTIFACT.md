# Reproduce ZeroCDC

The [reference](README.md) uses no source-log access. The source writes its own ordinary crash-recovery log. Disposable fixtures provision roles, tables and instrumentation. Some comparators also install capture objects or use replication privileges. The Hub does none of this. No release, archival deposit, maintenance or support is implied by this research artifact.

## Reading order

| Start here | Then inspect |
|---|---|
| [Illustrated article](blog/index.html) | Open the local file in a browser. Each diagram shows the complete sequence and final state without JavaScript. No server is needed. |
| [Systems paper](https://arxiv.org/abs/2612.49671) | *ZeroCDC: One-to-Many Database Replication Without a Change Log*, published as [arXiv:2612.49671](https://arxiv.org/abs/2612.49671) ([PDF](paper/zerocdc.pdf)). Inspect [operating guide](docs/practitioner-guide.md), [settings](docs/configuration.md), [examples](examples), [comparison methods](benchmarks/compare.md) and [warmed visibility repeat](benchmarks/recovery.md) |
| [Companion theory paper](https://arxiv.org/abs/2612.25885) | *Foundations of State Replication Without a Change Log*, published as [arXiv:2612.25885](https://arxiv.org/abs/2612.25885) with formal archive [DOI: 10.5281/zenodo.25225648](https://doi.org/10.5281/zenodo.25225648) |
| [Read-only specification](docs/abstract-model.md) | [Lean 4 proofs](specs/lean/ASSUMPTIONS.md), [finite TLA+ models](specs/tla/README.md) and [Rust](crates/zerocdc/src) |

Use the complete tree. The two Rust crates alone omit the [example configuration](examples/orders.yaml) and [trace inputs](fixtures/readonly/) embedded at compile time. The drivers also need the scripts and database fixtures. The [observations](benchmarks/observations/README.md) include raw trials and checks of the common resource limits. The benchmark driver records the inputs to those checks. [Validation](scripts/report_visibility.py) determines which pairs qualify.

Run commands at the root of a clean checkout on a Unix host. Use Bash, Python 3.11 or later with the standard library, Git, a C compiler and linker for bundled SQLite, Rust via rustup with the pinned [toolchain](rust-toolchain.toml) and lockfile, Lean via elan and Lake using the committed [Lean toolchain](specs/lean/lean-toolchain), a Java runtime, curl and a SHA-256 tool. The manuscript builds need pdflatex, BibTeX, Latin Modern, microtype, the usual LaTeX recommended and extra packages and TikZ. Database experiments use Docker with Compose v2, loopback networking and the [image digests](docker/compose.yaml). A first build downloads public dependencies. Full fixtures start several databases. Run one fixture at a time. Use native builds with the default Cargo target layout. The commands below select the local `target` directory even if the host shares a build cache. The [cost study](benchmarks/cost.md) reads Linux cgroup v2 and `eth0` counters inside its containers. The [write study](benchmarks/footprint.md) requires process I/O accounting on the host. The [visibility study](benchmarks/visibility.md) reads process CPU ticks inside its dedicated PostgreSQL container and enables statement accounting there.

## Checks

```sh
bash scripts/verify.sh evidence
bash scripts/verify.sh fast
bash scripts/verify.sh schema
bash scripts/verify.sh formal        # or run formal-lean and formal-tla separately
bash scripts/verify.sh live
bash scripts/verify.sh papers
bash scripts/verify.sh web
```

- `evidence` runs the Python unit tests, validates the archived observations and reproduces the deterministic summaries and generated manuscript tables.
- `fast` includes `evidence`. Run the first command alone for a shorter check. The full fast check runs repository hygiene, Python tests and deterministic result checks, Cargo formatting, strict Clippy and workspace tests. Live Rust tests marked ignored in the offline run are selected explicitly in `live`.
- `schema` validates the optional editor [schema](examples/zerocdc.schema.json) against all committed YAML examples and invalid negative cases using `python3` when `jsonschema` and `PyYAML` are installed, or `uv` with pinned `jsonschema==4.25.1` and `PyYAML==6.0.3`. The reference and `fast` checks require neither validator.
- `formal` runs `formal-lean` and `formal-tla` in sequence. Only the statements cited in the current manuscript and assumption map support its claims.
- `formal-lean` (`bash scripts/verify.sh formal-lean`) builds `specs/lean` and checks the named theorems against their axiom lists. The [environment audit](scripts/check_kernel.lean) also queries the dependencies of the compiled theorem declarations, including private and generated helpers. The pinned toolchain's `leanchecker --fresh` replays `ZeroCDC` and its imports in a fresh environment with the same Lean kernel. This adds a check independent of the source scans. It does not provide a second proof assistant.
- `formal-tla` (`bash scripts/verify.sh formal-tla`) verifies the TLC jar hash and reruns the full [registry](scripts/check_tla.py) without the outcome cache using `TLC_WORKERS=1 TLC_MUT_JOBS=1`.
- `live` owns temporary demo stacks, creates synthetic source data with fixture credentials, and checks the Hub with separate observer and publisher roles. It starts with the [vanishing and returning row](crates/zerocdc/src/tests/live_recovery.rs) on a PostgreSQL primary and an ordered target. Run `bash scripts/live.sh recovery` for the PostgreSQL cases including [overlapping repairs](benchmarks/observations/README.md#overlapping-repairs). Run `bash scripts/live.sh adapters` for the adapter tests, which include a mixed page with an oversized search keyword. The suite also tests live adapters, operator commands, a source timeout, a forced conflict between a legacy writer and readback, fault and recovery histories, engine identity and reader behavior. Use only disposable data. See [source cost](benchmarks/cost.md) for separate instrumentation.
- `papers` produces `paper/build/main.pdf` (updating tracked [`paper/zerocdc.pdf`](paper/zerocdc.pdf) in a Git checkout, published at [arXiv:2612.49671](https://arxiv.org/abs/2612.49671)) and `figures/build/comparison.pdf`. The second document prints both designs for each major systems figure. Local archival bundles built by `scripts/bundle.py` stage prebuilt copies under `bundle_extras/` and leave them intact when rebuilt from an extracted archive.
- `web` requires Node.js (tested with 22.22.3) plus a local Chromium or Google Chrome executable. It runs `node scripts/check_article.mjs` against an offline temporary browser profile. When `CHROMIUM` is unset, `web` locates `chromium`, `chromium-browser`, `google-chrome` or a standard macOS Chrome or Chromium bundle automatically.

To run the browser check directly, set `CHROMIUM` if needed and invoke `node scripts/check_article.mjs`. The script loads the article offline, checks narrow and wide layouts in light and dark themes, plays each sequence, checks keyboard control, reduced motion and the intermediate values, then disables JavaScript to verify the diagrams and captions. It removes its profile on exit.

Focus a diagram button to use the arrow keys for stepping and Home or End for the initial or final state. Play also pauses and resumes a sequence. With reduced motion it advances the values without moving markers. The bundled Latin web fonts are [Inter](blog/fonts/inter-OFL.txt) and [IBM Plex Mono](blog/fonts/plex-OFL.txt) under the SIL Open Font License.

The optional editor [schema](examples/zerocdc.schema.json) has a separate test against the examples and invalid settings. With `uv` and Python 3.12, run `uv run --no-project --python 3.12 --with jsonschema==4.25.1 --with PyYAML==6.0.3 scripts/check_schema.py`. The reference and core checks require neither validator.

For individual Lean builds and named axiom audits use the following commands. The extra environment checks and kernel replay above run in the full formal group. Use `bash scripts/run_tla.sh --force` to bypass the local successful-configuration cache after fetching tools. The traces in `fixtures/readonly/` are replayed against the reference by the live drills.

```sh
export LEAN_NUM_THREADS=2
bash scripts/run_lean.sh
bash scripts/fetch_tools.sh
TLC_WORKERS=1 TLC_MUT_JOBS=1 bash scripts/run_tla.sh
```

The public TLC download is a rolling build. A mismatched download is rejected. A local archive can stage the pinned jar at `bundle_extras/tools/tla2tools.jar` and select it with `TLA_TOOLS_OFFLINE=1`. The repository does not commit build products or a private copy of the toolchain.

## Experiments

Run the following Bash block separately from verification on a quiet machine. It creates a fresh output directory and stops at the first failing command. The scripts create and remove dedicated Docker stacks and write NDJSON files under an ignored directory. Keep the archived observations under `benchmarks/observations/` unchanged. Fresh runs exercise the current checkout. A standalone source archive contains one snapshot without Git commit history. Regression and finite checks run directly in the archive. Hardware timings will vary.

```sh
(
set -euo pipefail
export CARGO_TARGET_DIR="$PWD/target"
mkdir -p .tools
out=$(mktemp -d .tools/results.XXXXXXXX)
echo "Results under $out"
bash scripts/compare.sh --rates 250,1000 --seconds 10 --rows 2048 --width 1024 --repetitions 3 > "$out/comparison.ndjson"
for trial in 1 2 3; do
  bash scripts/live.sh measure 256 > "$out/paced-fanout-$trial.ndjson"
done
bash scripts/mixed.sh --writer-only --trace "$out/baseline-latencies.gz" > "$out/baseline.ndjson"
bash scripts/mixed.sh --trace "$out/mixed-latencies.gz" > "$out/mixed.ndjson"
bash scripts/three.sh --trace "$out/three-latencies.gz" > "$out/three.ndjson"
bash scripts/scale.sh > "$out/scale-merged.ndjson"
bash scripts/scale.sh --rows 500000 > "$out/scale-doubled.ndjson"
bash scripts/marker_sweep.sh > "$out/marker-sweep.ndjson"
bash scripts/lag.sh > "$out/lag.ndjson"
bash scripts/hints.sh > "$out/hints.ndjson"
bash scripts/native.sh > "$out/native.ndjson"
bash scripts/cost.sh > "$out/cost.ndjson"
bash scripts/footprint.sh > "$out/footprint.ndjson"
bash scripts/compare.sh --modes bare,snapshot,logical,zerocdc --rates 1000,5000 --rows 16384 --width 2048 --seconds 30 > "$out/stress.ndjson"
bash scripts/compare.sh --modes zerocdc,logical,snapshot,bare --rates 5000,1000 --rows 16384 --width 2048 --seconds 30 > "$out/stress-reverse.ndjson"
bash scripts/compare.sh visibility profile > "$out/visibility-profile.ndjson"
bash scripts/compare.sh visibility paired > "$out/visibility-paired.ndjson"
bash scripts/compare.sh visibility spaced > "$out/visibility-spaced.ndjson"
bash scripts/compare.sh visibility relaxed > "$out/visibility-relaxed.ndjson"
bash scripts/compare.sh visibility warm > "$out/visibility-warm.ndjson"
python3 -B scripts/report.py --root "$out"
)
```

The wide run provisions separate source and target tables, uncompressed text and indexes. Make sure the Docker virtual disk as well as the host filesystem can hold them and their journals. The script checks host free space. These tests do not require a cloud account or a running production database. Retain the run settings, commit, engine headers, counts, controls and unresolved outcomes when comparing results. A checked experiment is evidence only for that experiment. The manuscript does not certify an arbitrary schema, data volume, high availability configuration or source budget.

See the [measurement notes](benchmarks/observations/README.md), [source budgets and probe placement](benchmarks/visibility.md), [paired writer experiment](benchmarks/mixed.md), [isolated fifth reader](benchmarks/lag.md), [three native readers](benchmarks/native.md) and [marker sweep](benchmarks/marker-sweep.md). Timing files use relative clocks. The report checks the workload, receipts, probe counts, native marker, recovered cuts and individual trace percentiles. It preserves failed requests and missed probes. Inspect the outcomes before drawing a performance conclusion.

## Local source bundle

Run `python3 -B scripts/bundle.py` from a clean checkout after `bash scripts/fetch_tools.sh`. The builder exports the current checkout, verifies the evidence, builds the paper and gallery from that export, and adds the verified TLC jar, revision identifier and relative checksums. The local draft and its external SHA-256 file appear under `dist/`. No upload or release step runs. This is a source archive. Rebuilding still requires the public dependencies and toolchains described above.

Check the archive against its adjacent checksum before extracting it into a new directory. From the extracted `zerocdc` root run the commands below. On hosts with GNU coreutils the checksum command can instead be `sha256sum -c SHA256SUMS`.

```sh
shasum -a 256 -c SHA256SUMS
TLA_TOOLS_OFFLINE=1 bash scripts/fetch_tools.sh
bash scripts/verify.sh fast
```

The compiled systems paper PDF is tracked in Git at [`paper/zerocdc.pdf`](paper/zerocdc.pdf) (published at [arXiv:2612.49671](https://arxiv.org/abs/2612.49671)), while `bundle_extras/` is populated only inside a local archival bundle built by `scripts/bundle.py`. The full evidence commands work from the same extracted root. A manifest check covers the listed files. Locally added files are outside it.
