#!/usr/bin/env bash
# Allocate a disposable stack independent of the quickstart and live tests.
set -euo pipefail
umask 077
for tool in docker python3 cargo; do
  command -v "$tool" >/dev/null || { echo "Missing $tool" >&2; exit 1; }
done
cargo build --target-dir target --locked -j2 -p zerocdc
fixture=$(python3 -c 'import secrets; print("handoff_" + secrets.token_hex(6))')
export ZCDC_FIXTURE="$fixture"
project=".local/$fixture-project"
[[ ! -e "$project" ]] || { echo "Fixture already allocated" >&2; exit 1; }
cleanup() {
  if [[ -e "$project" ]]; then bash scripts/demo.sh down; fi
}
trap cleanup EXIT
bash scripts/demo.sh up
source ".local/$fixture.env"
python3 -u examples/handoff/walkthrough.py
