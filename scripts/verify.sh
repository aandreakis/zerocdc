#!/usr/bin/env bash
# Select an entire check group. Every command in a selected group is required.
set -euo pipefail
[[ -f Cargo.toml && -f scripts/check_prose.py ]] || { echo "Run from repository root" >&2; exit 2; }

export CARGO_TARGET_DIR="$PWD/target"

evidence() {
  python3 -B -m unittest discover -s scripts -p 'test_*.py'
  python3 -B scripts/report.py --check
  python3 -B scripts/paper_tables.py --check
}

fast() {
  python3 -B scripts/check_prose.py
  evidence
  cargo fmt --all -- --check
  cargo clippy --locked --workspace --all-targets -j2 -- -D warnings
  cargo clippy --locked -p zerocdc-bench --bin compare --features bench-clocks -j2 -- -D warnings
  cargo test --locked --workspace -j2
}

schema() {
  if python3 -B -c 'import jsonschema, yaml' >/dev/null 2>&1; then
    python3 -B scripts/check_schema.py
  elif command -v uv >/dev/null 2>&1; then
    uv run --offline --no-project --python 3.12 --with jsonschema==4.25.1 --with PyYAML==6.0.3 scripts/check_schema.py 2>/dev/null \
      || uv run --no-project --python 3.12 --with jsonschema==4.25.1 --with PyYAML==6.0.3 scripts/check_schema.py
  else
    echo "Missing jsonschema and PyYAML for python3 and uv is not installed" >&2
    exit 2
  fi
}

replay_lean() {
  local root="$1"
  { printf 'import %s\n' "$root"; cat ../../scripts/check_kernel.lean; } | lake env lean --stdin
  lake env leanchecker --fresh --verbose "$root"
}

formal_lean() {
  export LEAN_NUM_THREADS="${LEAN_NUM_THREADS:-1}"
  bash scripts/run_lean.sh
  (cd specs/lean && replay_lean ZeroCDC)
}

formal_tla() {
  bash scripts/fetch_tools.sh
  TLC_WORKERS=1 TLC_MUT_JOBS=1 bash scripts/run_tla.sh --force
}

formal() {
  formal_lean
  formal_tla
}

live() {
  bash scripts/live.sh recovery
  bash scripts/live.sh adapters
  bash scripts/live.sh cli
  bash scripts/coexist_race.sh
  bash scripts/live.sh drills
  bash scripts/qualify.sh
  bash scripts/readers.sh
  bash scripts/handoff.sh
}

papers() {
  bash scripts/build_paper.sh all
  if [[ -e .git && ! -e bundle_extras/revision ]]; then
    cp paper/build/main.pdf paper/zerocdc.pdf
  fi
  bash scripts/build_paper.sh figures
}

web() {
  command -v node >/dev/null 2>&1 || { echo "Missing node" >&2; exit 2; }
  local browser="${CHROMIUM:-}"
  if [[ -z "$browser" ]]; then
    if command -v chromium >/dev/null 2>&1; then
      browser="chromium"
    elif command -v chromium-browser >/dev/null 2>&1; then
      browser="chromium-browser"
    elif command -v google-chrome >/dev/null 2>&1; then
      browser="google-chrome"
    elif [[ -x "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" ]]; then
      browser="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
    elif [[ -x "/Applications/Chromium.app/Contents/MacOS/Chromium" ]]; then
      browser="/Applications/Chromium.app/Contents/MacOS/Chromium"
    else
      echo "Missing Chromium or Google Chrome executable (set CHROMIUM)" >&2
      exit 2
    fi
  fi
  CHROMIUM="$browser" node scripts/check_article.mjs
}

case "${1:-all}" in
  evidence) evidence ;;
  fast) fast ;;
  schema) schema ;;
  formal-lean) formal_lean ;;
  formal-tla) formal_tla ;;
  formal) formal ;;
  live) live ;;
  papers) papers ;;
  web) web ;;
  all) fast; schema; formal; live; papers; web ;;
  *) echo 'Use evidence, fast, schema, formal-lean, formal-tla, formal, live, papers, web or all' >&2; exit 2 ;;
esac
