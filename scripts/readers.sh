#!/usr/bin/env bash
# Only the dedicated, newly allocated demo may be mutated by the reader probes.
set -euo pipefail
umask 077
for tool in docker python3 curl cargo; do command -v "$tool" >/dev/null; done
cargo build --target-dir target --release --locked -p zerocdc-bench -j2 --bin readers >&2
export ZCDC_FIXTURE=live_readers
mkdir -p .local
mkdir ".local/$ZCDC_FIXTURE.lock"
if [[ -e ".local/$ZCDC_FIXTURE-project" ]]; then
  rmdir ".local/$ZCDC_FIXTURE.lock"
  echo "Reader fixture already allocated" >&2
  exit 1
fi
cleanup() {
  if [[ -e ".local/$ZCDC_FIXTURE-project" ]]; then bash scripts/demo.sh down >&2; fi
  rmdir ".local/$ZCDC_FIXTURE.lock"
}
trap cleanup EXIT
bash scripts/demo.sh up full >&2
target/release/readers
