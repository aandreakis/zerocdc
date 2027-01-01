#!/usr/bin/env bash
set -euo pipefail
for tool in cargo python3 docker; do command -v "$tool" >/dev/null; done
cargo build --target-dir target --locked -j2 --release -p zerocdc
export ZCDC_FIXTURE=scale
mkdir -p .local
mkdir .local/scale.lock
if [[ -e .local/scale-project ]]; then
  rmdir .local/scale.lock
  echo "Scale fixture already allocated" >&2
  exit 1
fi
cleanup() {
  if [[ -e .local/scale-project ]]; then bash scripts/demo.sh down >&2; fi
  rmdir .local/scale.lock
}
trap cleanup EXIT
bash scripts/demo.sh up >&2
source .local/scale.env
python3 scripts/scale.py "$@"
