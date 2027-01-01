#!/usr/bin/env bash
set -euo pipefail
umask 077
[[ $# == 0 && -f docker/compose.yaml ]] || { echo 'Run bash scripts/footprint.sh from the root' >&2; exit 2; }
for tool in docker python3 cargo; do command -v "$tool" >/dev/null; done
cargo build --target-dir target --release --locked -j2 -p zerocdc >&2
export ZCDC_FIXTURE="footprint_$(python3 -c 'import secrets; print(secrets.token_hex(6))')"
project=".local/$ZCDC_FIXTURE-project"
if [[ -e "$project" ]]; then echo "Fixture already allocated" >&2; exit 1; fi
cleanup() {
  if [[ -e "$project" ]]; then bash scripts/demo.sh down >&2; fi
}
trap cleanup EXIT
bash scripts/demo.sh up >&2
source ".local/$ZCDC_FIXTURE.env"
python3 -B scripts/footprint.py
