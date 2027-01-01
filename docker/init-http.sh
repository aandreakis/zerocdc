#!/usr/bin/env bash
# Run from the repository root after provisioning the disposable full stack.
set -euo pipefail
command -v curl >/dev/null
command -v python3 >/dev/null
fixture=${ZCDC_FIXTURE:-demo}
[[ $fixture =~ ^[a-z0-9_]+$ && -f ".local/$fixture-project" ]] || {
    echo "Missing local demo allocation" >&2
    exit 2
}
unset SEARCH_URL WAREHOUSE_URL
source ".local/$fixture.env"
[[ ${SEARCH_URL:-} =~ ^http://127\.0\.0\.1:[0-9]+$ ]] || {
    echo "Missing local OpenSearch demo endpoint" >&2
    exit 2
}
curl -q --max-time 60 --noproxy '*' -fsS -X PUT "$SEARCH_URL/orders_demo" \
    -H 'Content-Type: application/json' --data-binary @- <<'JSON' | python3 -c '
import json, sys
result = json.load(sys.stdin)
if result.get("index") != "orders_demo" or not all(
    result.get(field) is True for field in ("acknowledged", "shards_acknowledged")
):
    sys.exit("OpenSearch demo index was not fully acknowledged")
'
{
  "settings": {"number_of_shards": 1, "number_of_replicas": 0},
  "mappings": {
    "dynamic": "strict",
    "properties": {
      "id": {"type": "long", "coerce": false},
      "amount": {"type": "long", "coerce": false},
      "day": {"type": "date", "format": "strict_date"},
      "status": {"type": "keyword"}
    }
  }
}
JSON
bash scripts/demo.sh warehouse --multiquery <<'SQL'
CREATE TABLE demo.orders (
    id Int64,
    amount Nullable(Int64),
    day Nullable(Date32),
    status Nullable(String),
    version Int64,
    deleted Bool,
    CONSTRAINT positive_version CHECK version > 0
) ENGINE = MergeTree ORDER BY (id, version);

CREATE VIEW demo.orders_current AS
SELECT id, winner.1 AS amount, winner.2 AS day, winner.3 AS status, latest AS version
FROM (
    SELECT id, argMax(tuple(amount, day, status, deleted), version) AS winner, max(version) AS latest
    FROM demo.orders
    GROUP BY id
    HAVING throwIf(uniqExact(tuple(version, amount, day, status, deleted)) != uniqExact(version)) = 0
)
WHERE NOT winner.4;
SQL
