#!/usr/bin/env bash
# Keep each oracle, fault exercise and measurement on an independent stack.
set -euo pipefail
umask 077
for tool in docker python3 cargo; do command -v "$tool" >/dev/null; done
mode=${1:-drills}
case "$mode" in
  adapters|drills) size=full ;;
  cli|recovery|measure) size=pg ;;
  *) echo "Use adapters, drills, recovery, cli or measure" >&2; exit 2 ;;
esac
case "$mode" in
  adapters|recovery) cargo test -p zerocdc -j2 --locked --no-run >&2 ;;
  cli) cargo build --target-dir target --release -p zerocdc -j2 --locked >&2 ;;
  *) cargo build --target-dir target --release -p zerocdc-bench -j2 --bin zerocdc-bench --locked >&2 ;;
esac
export ZCDC_FIXTURE="live_${mode}"
mkdir -p .local
mkdir ".local/$ZCDC_FIXTURE.lock"
if [[ -e ".local/$ZCDC_FIXTURE-project" ]]; then
  rmdir ".local/$ZCDC_FIXTURE.lock"
  echo "Fixture already allocated" >&2
  exit 1
fi
cleanup() {
  if [[ -e ".local/$ZCDC_FIXTURE-project" ]]; then bash scripts/demo.sh down >&2; fi
  rmdir ".local/$ZCDC_FIXTURE.lock"
}
trap cleanup EXIT
bash scripts/demo.sh up "$size" >&2
source ".local/$ZCDC_FIXTURE.env"
if [[ "$mode" == drills || "$mode" == measure ]]; then
  name=$(cat ".local/$ZCDC_FIXTURE-project")
  stack_port() { docker compose -f docker/compose.yaml -p "$name" port "$@"; }
  pg=$(stack_port pg 5432)
  export DEMO_ADMIN="postgresql://postgres:demo@$pg/demo"
  if [[ "$mode" == drills ]]; then
    mysql=$(stack_port mysql 3306)
    export MYSQL_ADMIN="mysql://root:demo@$mysql/demo"
  fi
fi
case "$mode" in
  adapters)
    cargo test --locked -p zerocdc -j2 --lib tests::live_adapters:: -- --ignored --show-output --test-threads=1
    cargo test --locked -p zerocdc -j2 --lib http:: -- --ignored --show-output --test-threads=1
    ;;
  recovery) cargo test --locked -p zerocdc -j2 --lib tests::live_recovery:: -- --ignored --show-output --test-threads=1 ;;
  cli) python3 scripts/check_cli.py ;;
  drills) target/release/zerocdc-bench drills ;;
  measure) target/release/zerocdc-bench measure --rows "${2:-256}" ;;
esac
