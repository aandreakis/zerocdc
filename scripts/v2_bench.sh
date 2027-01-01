#!/usr/bin/env bash
# Run ZeroCDC live full-stack benchmark suite on an isolated, CPU-pinned Docker stack.
set -euo pipefail
umask 077
for tool in docker python3 cargo git awk; do command -v "$tool" >/dev/null; done
cargo build --target-dir target --release --locked -j2 -p zerocdc-bench --bin zerocdc-bench >&2
export ZCDC_FIXTURE="live_v2bench"
mkdir -p .local
mkdir ".local/$ZCDC_FIXTURE.lock"
if [[ -e ".local/$ZCDC_FIXTURE-project" ]]; then
  rmdir ".local/$ZCDC_FIXTURE.lock"
  echo "Fixture already allocated" >&2
  exit 1
fi
sink_name=""
cleanup() {
  if [[ -n "$sink_name" ]]; then docker rm -f "$sink_name" >/dev/null 2>&1 || true; fi
  if [[ -e ".local/$ZCDC_FIXTURE-project" ]]; then bash scripts/demo.sh down >&2; fi
  rmdir ".local/$ZCDC_FIXTURE.lock" 2>/dev/null || true
}
trap cleanup EXIT
bash scripts/demo.sh up full >&2
source ".local/$ZCDC_FIXTURE.env"
name=$(cat ".local/$ZCDC_FIXTURE-project")
export ZCDC_COMPOSE_PROJECT="$name"

# Enable pg_stat_statements on the disposable source PostgreSQL container only.
docker compose -f docker/compose.yaml -p "$name" exec -T pg \
  psql -X -v ON_ERROR_STOP=1 -U postgres demo \
  -c "ALTER SYSTEM SET shared_preload_libraries='pg_stat_statements'" >&2
docker compose -f docker/compose.yaml -p "$name" restart pg >&2
docker compose -f docker/compose.yaml -p "$name" up --wait -d pg >&2
docker compose -f docker/compose.yaml -p "$name" exec -T pg \
  psql -X -v ON_ERROR_STOP=1 -U postgres demo \
  -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements" >&2
pg=$(docker compose -f docker/compose.yaml -p "$name" port pg 5432)
export SOURCE_URL="postgresql://observer:demo@$pg/demo"
export DEMO_ADMIN="postgresql://postgres:demo@$pg/demo"

# Launch a dedicated PostgreSQL sink container using the exact pinned digest from docker/compose.yaml.
pg_image=$(awk '/^  pg:/{in_pg=1; next} in_pg && /^    image:/{print $2; exit}' docker/compose.yaml)
[[ -n "$pg_image" ]] || { echo "Missing pinned pg image in docker/compose.yaml" >&2; exit 1; }
sink_name="${name}-pg-sink"
docker run -d --name "$sink_name" \
  -e POSTGRES_PASSWORD=demo -e POSTGRES_DB=demo \
  -p 127.0.0.1::5432 "$pg_image" >/dev/null
docker exec "$sink_name" sh -c 'until pg_isready -U postgres -d demo -h 127.0.0.1; do sleep 0.5; done' >&2
docker exec -i "$sink_name" psql -X -v ON_ERROR_STOP=1 -U postgres demo < docker/init.sql >&2
sink_pg=$(docker port "$sink_name" 5432/tcp | head -n 1)
export PG_TARGET_URL="postgresql://publisher:demo@$sink_pg/demo"
export PG_TARGET_ADMIN="postgresql://postgres:demo@$sink_pg/demo"

# Pin source PostgreSQL separately from sink containers when enough CPUs exist.
src_container=$(docker compose -f docker/compose.yaml -p "$name" ps -q pg)
search_container=$(docker compose -f docker/compose.yaml -p "$name" ps -q search)
warehouse_container=$(docker compose -f docker/compose.yaml -p "$name" ps -q warehouse)
export ZCDC_SOURCE_PG_CONTAINER="${name}-pg-1"
ncpu=$(docker info --format '{{.NCPU}}' 2>/dev/null || echo 0)
src_cpuset="${ZCDC_SOURCE_CPUSET:-}"
sink_cpuset="${ZCDC_SINK_CPUSET:-}"
if [[ -z "$src_cpuset" && -z "$sink_cpuset" ]]; then
  if (( ncpu >= 10 )); then
    src_cpuset="0,1"
    sink_cpuset="2-9"
  elif (( ncpu >= 4 )); then
    src_cpuset="0,1"
    sink_cpuset="2-$((ncpu - 1))"
  fi
fi
if [[ -n "$src_cpuset" && -n "$sink_cpuset" ]]; then
  docker update --cpuset-cpus="$src_cpuset" "$src_container" >/dev/null
  docker update --cpuset-cpus="$sink_cpuset" "$sink_name" "$search_container" "$warehouse_container" >/dev/null
  export ZCDC_SOURCE_CPUSET="$src_cpuset"
  export ZCDC_SINK_CPUSET="$sink_cpuset"
fi

python3 - <<'PY'
import json, os, platform, subprocess, time
rev = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
dirty = bool(subprocess.check_output(["git", "status", "--porcelain"], text=True).strip())
print(json.dumps({
    "observation": "v2_bench",
    "revision": rev,
    "dirty": dirty,
    "recorded_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "platform": f"{platform.system()} {platform.machine()}",
    "separate_pg_sink": True,
    "source_pg_cpuset": os.environ.get("ZCDC_SOURCE_CPUSET"),
    "sinks_cpuset": os.environ.get("ZCDC_SINK_CPUSET"),
}, sort_keys=True), flush=True)
PY
target/release/zerocdc-bench v2-bench
