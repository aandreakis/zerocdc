#!/usr/bin/env bash
# Two private projects keep the observer and publisher on different servers.
set -euo pipefail
umask 077
for tool in cargo docker python3 git; do command -v "$tool" >/dev/null; done
[[ $# == 0 && -f docker/compose.yaml ]] || { echo 'Run bash scripts/cost.sh from the project root' >&2; exit 2; }
cargo build --target-dir target --release -p zerocdc --locked -j2 >&2
mkdir -p .local
name="zcdc-cost-$(python3 -c 'import secrets; print(secrets.token_hex(12))')"
stack() {
  local role=$1
  shift
  docker compose -p "$name-$role" -f docker/compose.yaml -f - "$@" <<'YAML'
services:
  pg:
    command: ["postgres", "-c", "shared_preload_libraries=pg_stat_statements",
              "-c", "log_lock_waits=on", "-c", "deadlock_timeout=10ms",
              "-c", "log_line_prefix=cost:%u:"]
YAML
}
cleanup() {
  local status=$?
  stack source down -v >&2 || status=1
  stack target down -v >&2 || status=1
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT TERM HUP
for role in source target; do
  stack "$role" up -d --wait --wait-timeout 120 pg >&2
done
source_id=$(stack source ps --no-trunc -q pg)
target_id=$(stack target ps --no-trunc -q pg)
python3 scripts/cost.py "$name" "$source_id" "$target_id"
