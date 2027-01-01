#!/usr/bin/env bash
# Use a private PostgreSQL stack, independent of the quickstart and live checks.
set -euo pipefail
umask 077
for tool in docker python3 cargo; do
  command -v "$tool" >/dev/null || { echo "Missing $tool" >&2; exit 1; }
done
CARGO_TARGET_DIR="$PWD/target" cargo build --release --locked -j2 -p zerocdc >&2
fixture=$(python3 -c 'import secrets; print("coexist_" + secrets.token_hex(6))')
export ZCDC_FIXTURE="$fixture"
project=".local/$fixture-project"
[[ ! -e "$project" ]] || { echo "Fixture already allocated" >&2; exit 1; }
cleanup() {
  if [[ -e "$project" ]]; then bash scripts/demo.sh down >&2; fi
}
trap cleanup EXIT
bash scripts/demo.sh up pg >&2
source ".local/$fixture.env"
python3 -B scripts/coexist_race.py
