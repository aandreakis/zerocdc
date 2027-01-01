#!/usr/bin/env bash
# Isolate all statistics, privileges and workload writes in this disposable project.
set -euo pipefail
umask 077
[[ $# == 0 && -f docker/compose.yaml ]] || { echo 'Run bash scripts/lag.sh from the repository root' >&2; exit 2; }
for tool in cargo docker python3 git; do
  command -v "$tool" >/dev/null || { echo "Missing $tool" >&2; exit 1; }
done
cargo build --target-dir target --release -p zerocdc --locked -j2 >&2
mkdir -p .local
name="zcdc-lag-$(python3 -c 'import secrets; print(secrets.token_hex(12))')"
stack() {
  docker compose -p "$name" -f docker/compose.yaml -f - "$@" <<'YAML'
services:
  pg:
    command: ["postgres", "-c", "shared_preload_libraries=pg_stat_statements",
              "-c", "log_line_prefix=lag:%u:%p:"]
YAML
}
cleanup() {
  local status=$?
  stack down -v >&2 || status=1
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT TERM HUP
stack up -d --wait --wait-timeout 120 pg >&2
id=$(stack ps --no-trunc -q pg)
docker exec -i "$id" psql -Xq -v ON_ERROR_STOP=1 -U postgres demo < docker/init.sql >&2
python3 -B scripts/lag.py "$name" "$id"
