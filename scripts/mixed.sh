#!/usr/bin/env bash
set -euo pipefail
umask 077
for tool in cargo python3 docker; do command -v "$tool" >/dev/null; done
[[ -f scripts/mixed.py && -f docker/compose.yaml ]] || { echo 'Run from the repository root' >&2; exit 2; }
cargo build --target-dir target --release --locked -j2 -p zerocdc >&2
export ZCDC_FIXTURE=mixed
mkdir -p .local
mkdir .local/mixed.lock
if [[ -e .local/mixed-project ]]; then
  rmdir .local/mixed.lock
  echo "Existing mixed fixture" >&2
  exit 1
fi
cleanup() {
  if [[ -e .local/mixed-project ]]; then bash scripts/demo.sh down >&2; fi
  rmdir .local/mixed.lock
}
trap cleanup EXIT
bash scripts/demo.sh up >&2
source .local/mixed.env
python3 -B scripts/mixed.py "$@"
