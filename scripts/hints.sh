#!/usr/bin/env bash
# The application client and oracle are independent of the Hub.
set -euo pipefail
umask 077
for tool in docker python3 cargo; do command -v "$tool" >/dev/null; done
cargo build --target-dir target --locked --release -j2 -p zerocdc >&2
export ZCDC_FIXTURE="hints_$(python3 -c 'import secrets; print(secrets.token_hex(6))')"
project=".local/$ZCDC_FIXTURE-project"
if [[ -e "$project" ]]; then echo "Fixture already allocated" >&2; exit 1; fi
cleanup() {
  if [[ -e "$project" ]]; then bash scripts/demo.sh down >&2; fi
}
trap cleanup EXIT
bash scripts/demo.sh up >&2
source ".local/$ZCDC_FIXTURE.env"
python3 -B scripts/hints.py
