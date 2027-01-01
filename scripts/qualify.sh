#!/usr/bin/env bash
# Run the two source adapters against a private pair of SQL servers.
set -euo pipefail
umask 077
for tool in docker python3 cargo; do command -v "$tool" >/dev/null; done
cargo build --target-dir target --locked --release -j2 -p zerocdc-bench --bin qualify >&2
export ZCDC_FIXTURE=qualify
mkdir -p .local
mkdir .local/qualify.lock
if [[ -e .local/qualify-project ]]; then
  rmdir .local/qualify.lock
  echo "Qualification fixture already allocated" >&2
  exit 1
fi
cleanup() {
  if [[ -e .local/qualify-project ]]; then bash scripts/demo.sh down >&2; fi
  rmdir .local/qualify.lock
}
trap cleanup EXIT
bash scripts/demo.sh up >&2
name=$(cat .local/qualify-project)
[[ $name =~ ^zcdc-[0-9a-f]{12}$ ]]
stack() { docker compose -f docker/compose.yaml -p "$name" --profile full "$@"; }
pg() { bash scripts/demo.sh sql -Aqt -c "$1"; }
mysql() { bash scripts/demo.sh mysql -BN -e "$1"; }
stack up -d --wait --wait-timeout 150 mysql >&2
bash scripts/demo.sh mysql < docker/init-mysql.sql >&2

# The host ports can change on restart. Compare the adapter's physical
# identities across fresh connections without publishing either identifier.
probe() {
  local address
  address=$(stack port "$1" "$2")
  [[ $address =~ ^127\.0\.0\.1:[0-9]+$ ]]
  target/release/qualify "$1" "$address" "$3"
}
pg_before=$(probe pg 5432 exercise)
my_before=$(probe mysql 3306 exercise)
[[ -n $pg_before && -n $my_before ]]

# A clean shutdown followed by local standby recovery needs no upstream.
# Require a real recovery signal and a source Hold before promotion.
stack exec -T -u postgres pg sh -ec 'touch "$PGDATA/standby.signal"'
stack restart pg mysql >&2
stack up -d --wait --wait-timeout 150 pg mysql >&2
[[ $(pg 'SELECT pg_is_in_recovery()') == t ]]
probe pg 5432 standby
[[ $(pg 'SELECT pg_promote(true,30)') == t ]]
[[ $(pg 'SELECT pg_is_in_recovery()') == f ]]

# Independent, fresh administrative reads at the same committed cut.
cut="SELECT count(*) FROM orders WHERE
  (id=-9223372036854775808 AND amount=9223372036854775807 AND status='low') OR
  (id=9223372036854775807 AND amount=-9223372036854775808 AND status='high') OR
  (id=7 AND status='late' AND amount=1550)"
[[ $(pg "$cut") == 3 && $(mysql "$cut") == 3 ]]
pg_after=$(probe pg 5432 resume)
my_after=$(probe mysql 3306 resume)
[[ $pg_before == "$pg_after" && $my_before == "$my_after" ]]
echo '{"drill":"pg_primary","standby":"held","row_security":"held","schema_drift":"held","late_commit":"exact","signed_bounds":"exact","source_restart":"revalidated"}'
echo '{"drill":"mysql_primary","super_read_only":"held","grant_loss":"held","schema_drift":"held","late_commit":"exact","signed_bounds":"exact","source_restart":"revalidated"}'
