# Add a dedicated report beside a preserving copy

Keep the application's copy of orders with `deletes: preserve` while bringing up a new report. Only the report belongs entirely to this source. ZeroCDC needs no source-log access. PostgreSQL continues writing its ordinary crash-recovery log.

Start on a private disposable host with the [quickstart prerequisites](../README.md#copy-and-repair-a-table), a built binary, no running demo and an unused `.local/preserve`. Run from the repository root in a fresh Bash session. Stop on any error. Both readers use the same database here so the fixture operator can compare them directly.

## Limit the grants

The [fixture](../docker/init.sql) grants more than these routes need. Narrow the publisher's rights before starting. Both logins need database `CONNECT`, ordinary catalog visibility and `EXECUTE` on `pg_catalog.pg_control_system()` to check cluster identity. Check effective privileges since `PUBLIC` can also grant execution. Each login needs `USAGE` on its schema. The observer needs `SELECT` on the key and mapped fields on the primary. The publisher reads and inserts those columns at the sinks and updates only the mapped non-key fields.

```sh
bash scripts/demo.sh up
source .local/demo.env
bash scripts/demo.sh sql <<'SQL'
REVOKE ALL ON replica.orders, replica.reporting FROM publisher;
GRANT SELECT (id,status,amount,day), INSERT (id,status,amount,day),
      UPDATE (status,amount,day) ON replica.orders, replica.reporting TO publisher;
GRANT DELETE ON replica.reporting TO publisher;
SELECT rolname, has_function_privilege(rolname,'pg_catalog.pg_control_system()','EXECUTE') AS identity_ok
FROM pg_roles WHERE rolname IN ('observer','publisher');
SELECT has_table_privilege('publisher','replica.orders','DELETE') AS copy_delete,
       has_table_privilege('publisher','replica.reporting','DELETE') AS report_delete;
SQL
bin=target/debug/zerocdc
$bin plan examples/preserve.yaml
$bin run examples/preserve.yaml --init --once
```

Expect `identity_ok` for both logins, `copy_delete` false and `report_delete` true. The fixture operator runs the administrative SQL. The hub connects as `observer` and `publisher`.

## Add the report

[The combined file](two-routes.yaml) appends a route to [preserve.yaml](preserve.yaml). Keep the same store and `copy` binding. Pasting in the route from [orders.yaml](orders.yaml) would reuse both the ID and the target. Review the plan with the hub stopped. Confirm that only `report` can remove rows and that you own every key in its table. Resume without `--init`.

```sh
cfg=examples/two-routes.yaml
$bin plan "$cfg"
$bin run "$cfg" --once
```

This fresh pass seeds unchanged orders on the report. Now delete an order as the application and compare all mapped values, including nulls, after Follow finishes.

```sh
bash scripts/demo.sh sql -c 'DELETE FROM public.orders WHERE id=42' </dev/null
$bin run "$cfg" --once
bash scripts/demo.sh sql <<'SQL'
WITH src AS (SELECT id,status,amount,day FROM public.orders),
     copy AS (SELECT id,status,amount,day FROM replica.orders),
     report AS (SELECT id,status,amount,day FROM replica.reporting)
SELECT 'copy missing or different' AS issue, * FROM (TABLE src EXCEPT TABLE copy) a
UNION ALL SELECT 'copy extra or different', * FROM (TABLE copy EXCEPT TABLE src) b
UNION ALL SELECT 'report missing or different', * FROM (TABLE src EXCEPT TABLE report) c
UNION ALL SELECT 'report extra or different', * FROM (TABLE report EXCEPT TABLE src) d;
SQL
```

[derived] Expect only `copy extra or different` for the original extra `999` and the previously delivered `42`. No report differences should appear. This check compares settled tables in the fixture. Readers on separate servers can change between checks.

## Count attempts

Force another lookup of the deleted key on the report against a running hub.

```sh
$bin run "$cfg" >/dev/null &
hub_pid=$!
until [[ -S .local/preserve/owner.sock ]]; do
  kill -0 "$hub_pid" 2>/dev/null || { wait "$hub_pid"; exit 1; }
  sleep 0.05
done
$bin refresh public.orders --config "$cfg" --route report --key 42 --id check_again --wait-ms 30000
kill "$hub_pid"
wait "$hub_pid" || true
$bin status "$cfg" --job check_again
$bin status "$cfg"
```

[derived] The hub charges each removal before sending it. With no retries, Follow uses one attempt and the point Refresh uses another even though the report already lacks the row. Expect `stage: "Complete"` in the job and `spent` equal to `2` on `report`. That exhausts the example's allowance. Another removal would hold the route until review and renewal.

```sh
bash scripts/demo.sh down
mv .local/preserve ".local/preserve-$(date +%s)"
```
