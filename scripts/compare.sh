#!/usr/bin/env bash
# Run from the repository root. This script owns only the comparison stack.
set -euo pipefail
umask 077
for tool in cargo docker python3; do command -v "$tool" >/dev/null; done
export ZCDC_FIXTURE=compare
mkdir -p .local
mkdir .local/compare.lock
if [[ -e .local/compare-project ]]; then
  rmdir .local/compare.lock
  echo "The comparison fixture is already allocated" >&2
  exit 1
fi
cleanup() {
  if [[ -e .local/compare-project ]]; then bash scripts/demo.sh down >&2; fi
  rmdir .local/compare.lock
}
trap cleanup EXIT
build() { cargo build --target-dir target -j2 --locked --release -p zerocdc-bench --bin compare "$@" >&2; }
study=""
if [[ ${1:-} == visibility ]]; then
  [[ $# == 2 ]] || { echo "Expected visibility smoke, profile, paired, spaced, relaxed, warm or warm-smoke" >&2; exit 2; }
  study=$2
  case $study in
    smoke|profile) build --features bench-clocks ;;
    paired|spaced|relaxed|warm|warm-smoke) build ;;
    *) echo "Expected visibility smoke, profile, paired, spaced, relaxed, warm or warm-smoke" >&2; exit 2 ;;
  esac
else
  build
fi
bash scripts/demo.sh up >&2
name=$(cat .local/compare-project)
stack() { docker compose -f docker/compose.yaml -p "$name" "$@"; }
# Use the same logical logging configuration for every method. Restart only
# this disposable instance. The host port may change across the restart.
bash scripts/demo.sh sql -c "ALTER SYSTEM SET wal_level = logical" >&2
if [[ -n $study ]]; then
  bash scripts/demo.sh sql -c "ALTER SYSTEM SET shared_preload_libraries='pg_stat_statements'" >&2
fi
stack restart pg >&2
stack up -d --wait --wait-timeout 120 pg >&2
bash scripts/demo.sh sql -c 'CREATE DATABASE compare_target' -c 'CREATE DATABASE compare_queue' >&2
for db in demo compare_target compare_queue; do
  stack exec -T pg psql -X -v ON_ERROR_STOP=1 -U postgres "$db" \
    -c 'CREATE SCHEMA compare' -c 'GRANT USAGE ON SCHEMA compare TO observer, publisher' >&2
done
address=$(stack port pg 5432)
[[ $address =~ ^127\.0\.0\.1:[0-9]+$ ]]
export COMPARE_ADDR=$address
export SOURCE_URL="postgresql://observer:demo@$address/demo"
export PG_TARGET_URL="postgresql://publisher:demo@$address/compare_target"
docker info --format '{"docker_cpus":{{.NCPU}},"docker_memory_bytes":{{.MemTotal}},"docker_arch":"{{.Architecture}}","docker_version":"{{.ServerVersion}}"}'
if [[ -n $study ]]; then
  bash scripts/demo.sh sql -c 'CREATE EXTENSION pg_stat_statements' \
    -c 'ALTER SYSTEM SET pg_stat_statements.track_planning = on' -c 'SELECT pg_reload_conf()' >&2
  [[ $(bash scripts/demo.sh sql -Aqt -c 'SHOW pg_stat_statements.track_planning') == on ]]
  ZCDC_VISIBILITY_CONTAINER=$(stack ps -q --no-trunc pg)
  export ZCDC_VISIBILITY_CONTAINER
  python3 -B scripts/visibility.py "$study"
else
  target/release/compare "$@"
fi
