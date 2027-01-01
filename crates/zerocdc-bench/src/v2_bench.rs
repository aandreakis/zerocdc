//! Live ZeroCDC benchmark suite covering:
//! - Exp 1A: linear unchanged Follow scaling (1k / 10k / 40k / 100k), EXPLAIN QUERY PLAN, and 3-route WAL footprint
//! - Exp 1B: active hints (n=40), pgbench AB/BA primary load governance (100k, 3 sinks), verified PG
//!   readback batches (n=30 + 4,096-row Hub pass), counterbalanced OpenSearch contracts (n=30), and honest PG SQL count
//! - Exp 2: asymmetric ClickHouse sink outage isolation and UNIQUE(r, k, in_flight) latest-state collapse
//! - Exp 3: 100k-row silent sink drift audit and surgical CBW Refresh vs durable SQLite snapshot-diff
//! - Exp 4: rate-limited SaaS HTTP API (429 Retry-After), 2-pass delete confirmation, and max_delete_bps breaker
use crate::{
    Result, days_from_civil, endpoint, metric, mirror, pass, preserve, require, route, start_hub,
    store_bytes,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_postgres::{Client, NoTls};
use zerocdc::binding::{AdapterFactory, LiveAdapters};
use zerocdc::codec::{Key, KeyKind, Row, Val};
use zerocdc::control::{self, ControlRequest, ControlResponse};
use zerocdc::runtime::HubRuntime;
use zerocdc::store::{RouteStatus, StatusSnapshot, Store, TableStatus};
use zerocdc::{
    ApplyOutcome, AuditReport, Change, Config, Deletes, Engine, Field, Hub, Request, Route, Scope,
    Sink, Source, SourceConfig, Table, Target,
};

fn percentiles_us(samples_us: Vec<u64>) -> Value {
    let mut sorted = samples_us.clone();
    sorted.sort_unstable();
    let rank = |p: usize| {
        sorted
            .get((sorted.len() * p).div_ceil(100).saturating_sub(1))
            .copied()
    };
    json!({
        "samples": sorted.len(),
        "p50_us": rank(50),
        "p95_us": rank(95),
        "p99_us": rank(99),
        "max_us": sorted.last().copied(),
        "samples_us": samples_us,
    })
}

fn median_f64(samples: &[f64]) -> Option<f64> {
    if samples.is_empty() {
        return None;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let mid = sorted.len() / 2;
    if sorted.len() % 2 == 1 {
        sorted.get(mid).copied()
    } else {
        match (sorted.get(mid.saturating_sub(1)), sorted.get(mid)) {
            (Some(a), Some(b)) => Some((a + b) / 2.0),
            _ => None,
        }
    }
}

fn file_bytes(path: &Path) -> u64 {
    std::fs::metadata(path).map(|m| m.len()).unwrap_or(0)
}

fn require_confirmed(outcome: ApplyOutcome, ctx: &str) -> Result<()> {
    if matches!(outcome, ApplyOutcome::Confirmed) {
        Ok(())
    } else {
        Err(format!("{ctx}: expected ApplyOutcome::Confirmed, got {outcome:?}").into())
    }
}

fn require_hint_sent(state_dir: &Path, table: &str, keys: &[String]) -> Result<()> {
    require(
        control::send_hints(state_dir, table, keys),
        "control::send_hints returned false",
    )
}

async fn pg_connect(env_name: &str) -> Result<Client> {
    let (client, conn) = tokio_postgres::connect(&endpoint(env_name)?, NoTls)
        .await
        .map_err(|e| format!("cannot connect {env_name}: {e}"))?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(client)
}

fn compose_project() -> Result<String> {
    let name = std::env::var("ZCDC_COMPOSE_PROJECT")
        .map_err(|_| "export ZCDC_COMPOSE_PROJECT from scripts/v2_bench.sh")?;
    let valid_suffix = name
        .strip_prefix("zcdc-")
        .is_some_and(|rest| rest.len() == 12 && rest.bytes().all(|b| b.is_ascii_hexdigit()));
    require(valid_suffix, "invalid ZCDC_COMPOSE_PROJECT format")?;
    Ok(name)
}

fn docker_compose(project: &str, args: &[&str]) -> Result<Output> {
    let mut cmd = Command::new("docker");
    cmd.args(["compose", "-f", "docker/compose.yaml", "-p", project]);
    cmd.args(args);
    let out = cmd.output()?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        return Err(format!("docker compose {args:?} failed: {stderr}").into());
    }
    Ok(out)
}

struct WarehousePauseGuard {
    project: String,
    paused: bool,
}

impl WarehousePauseGuard {
    fn new(project: String) -> Self {
        Self {
            project,
            paused: false,
        }
    }

    fn pause(&mut self) -> Result<()> {
        docker_compose(&self.project, &["pause", "warehouse"])?;
        self.paused = true;
        Ok(())
    }

    fn unpause(&mut self) -> Result<()> {
        if self.paused {
            docker_compose(&self.project, &["unpause", "warehouse"])?;
            self.paused = false;
        }
        Ok(())
    }
}

impl Drop for WarehousePauseGuard {
    fn drop(&mut self) {
        if self.paused {
            let _ = Command::new("docker")
                .args([
                    "compose",
                    "-f",
                    "docker/compose.yaml",
                    "-p",
                    &self.project,
                    "unpause",
                    "warehouse",
                ])
                .output();
            self.paused = false;
        }
    }
}

async fn status_call(state_dir: &Path) -> Result<StatusSnapshot> {
    match control::control_call(state_dir, ControlRequest::Status).await? {
        ControlResponse::Status(snap) => Ok(snap),
        other => Err(format!("unexpected control status response: {other:?}").into()),
    }
}

fn find_table(snap: &StatusSnapshot, table_name: &str) -> Result<TableStatus> {
    snap.tables
        .iter()
        .find(|t| t.name == table_name)
        .cloned()
        .ok_or_else(|| format!("missing table status for {table_name}").into())
}

fn find_route(snap: &StatusSnapshot, route_name: &str) -> Result<RouteStatus> {
    snap.routes
        .iter()
        .find(|r| r.name == route_name)
        .cloned()
        .ok_or_else(|| format!("missing route status for {route_name}").into())
}

async fn audit_call(
    state_dir: &Path,
    table: &str,
    routes: &[&str],
    scope: Scope,
) -> Result<AuditReport> {
    match control::control_call(
        state_dir,
        ControlRequest::Audit {
            table: table.into(),
            routes: routes.iter().map(|s| (*s).to_owned()).collect(),
            scope,
            exact_keys: None,
        },
    )
    .await?
    {
        ControlResponse::Audit(report) => Ok(report),
        other => Err(format!("unexpected audit response: {other:?}").into()),
    }
}

async fn flush_pg_stats(pg: &Client) {
    let _ = pg.execute("SELECT pg_stat_force_next_flush()", &[]).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let _ = pg.execute("SELECT pg_stat_clear_snapshot()", &[]).await;
}

async fn wait_control_ready(state_dir: &Path) -> Result<()> {
    let owner = state_dir.join("owner.sock");
    let hints = state_dir.join("hints.sock");
    let dl = Instant::now() + Duration::from_secs(10);
    while (!owner.exists() || !hints.exists()) && Instant::now() < dl {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    require(
        owner.exists() && hints.exists(),
        "control sockets not ready",
    )
}

async fn shutdown_control(state_dir: &Path, server: tokio::task::JoinHandle<zerocdc::Result<()>>) {
    let _ = control::control_call(state_dir, ControlRequest::Shutdown).await;
    let _ = server.await;
}

async fn pg_count(pg: &Client, table: &str) -> Result<i64> {
    let sql = format!("SELECT count(*)::bigint FROM {table}");
    Ok(pg.query_one(&sql, &[]).await?.get(0))
}

async fn wait_pg_table_count(
    pg: &Client,
    table: &str,
    expected: i64,
    limit: Duration,
) -> Result<()> {
    let dl = Instant::now() + limit;
    loop {
        let got = pg_count(pg, table).await?;
        if got == expected {
            return Ok(());
        }
        if Instant::now() >= dl {
            return Err(format!("{table} count stayed {got}, expected {expected}").into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn sync_until_pg_counts(rt: &HubRuntime, pg: &Client, targets: &[(&str, i64)]) -> Result<()> {
    for _ in 0..16 {
        let snap = rt.once().await?;
        let all_drained = snap
            .routes
            .iter()
            .all(|r| r.waiting_keys == 0 && r.in_flight_keys == 0 && r.dirty_keys == 0);
        if all_drained && snap.healthy {
            let mut all_match = true;
            for &(tbl, expected) in targets {
                if pg_count(pg, tbl).await? != expected {
                    all_match = false;
                    break;
                }
            }
            if all_match {
                return Ok(());
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Err("targets did not converge to expected row counts".into())
}

fn http_client() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()?)
}

async fn wait_rt_routes_drained(
    rt: &HubRuntime,
    route_names: &[&str],
    limit: Duration,
) -> Result<StatusSnapshot> {
    let dl = Instant::now() + limit;
    loop {
        let snap = rt.status().await?;
        let ready = route_names.iter().all(|name| {
            snap.routes.iter().any(|r| {
                r.name == *name
                    && r.waiting_keys == 0
                    && r.in_flight_keys == 0
                    && r.dirty_keys == 0
                    && r.held_reason.is_none()
            })
        });
        if ready {
            return Ok(snap);
        }
        if let Some(held) = snap.routes.iter().find_map(|r| r.held_reason.clone()) {
            return Err(format!("route held while draining: {held}").into());
        }
        if Instant::now() >= dl {
            return Err("timed out waiting for routes to drain".into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_sock_routes_drained(
    state_dir: &Path,
    route_names: &[&str],
    limit: Duration,
) -> Result<StatusSnapshot> {
    let dl = Instant::now() + limit;
    loop {
        let snap = status_call(state_dir).await?;
        let ready = route_names.iter().all(|name| {
            snap.routes.iter().any(|r| {
                r.name == *name
                    && r.waiting_keys == 0
                    && r.in_flight_keys == 0
                    && r.dirty_keys == 0
                    && r.held_reason.is_none()
            })
        });
        if ready {
            return Ok(snap);
        }
        if let Some(held) = snap.routes.iter().find_map(|r| r.held_reason.clone()) {
            return Err(format!("route held while draining: {held}").into());
        }
        if Instant::now() >= dl {
            return Err("timed out waiting for control routes to drain".into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

// ============================================================================
// Exp 1A: Linear Unchanged Follow Scaling + EXPLAIN QUERY PLAN + 3-Route WAL
// ============================================================================

async fn measure_unchanged_passes(
    rt: &HubRuntime,
    route_names: &[&str],
    passes: usize,
) -> Result<Vec<f64>> {
    let mut samples = Vec::with_capacity(passes);
    for _ in 0..passes {
        let before = rt.status().await?;
        let before_vis: BTreeMap<String, u64> = route_names
            .iter()
            .map(|&n| Ok((n.to_owned(), find_route(&before, n)?.visible_items)))
            .collect::<Result<_>>()?;
        let t0 = Instant::now();
        let after_val = pass(rt).await?;
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
        for &n in route_names {
            let after_vis = metric(route(&after_val, n)?, "visible_items")?;
            let b = before_vis.get(n).copied().unwrap_or(0);
            require(
                after_vis == b,
                "expected 0 sink writes on unchanged Follow pass",
            )?;
        }
        samples.push(elapsed_ms);
    }
    Ok(samples)
}

fn footprint_json(state_dir: &Path, distinct_keys: i64, routes: i64) -> Value {
    let db = file_bytes(&state_dir.join("hub.sqlite"));
    let wal = file_bytes(&state_dir.join("hub.sqlite-wal"));
    let total = db + wal;
    let dk = distinct_keys.max(1) as f64;
    let rr = (distinct_keys.max(1) * routes.max(1)) as f64;
    json!({
        "main_db_bytes": db,
        "wal_bytes": wal,
        "total_bytes": total,
        "bytes_per_row": total as f64 / dk,
        "bytes_per_row_route": total as f64 / rr,
    })
}

async fn bench_exp1a_linear_follow_and_wal(
    root: &Path,
    pg: &Client,
    sink_admin: &Client,
    sink_pg: &Client,
) -> Result<Value> {
    drop_pg_bench_tables(pg, sink_admin).await;
    let schema_summary = setup_pg_bench_tables(pg, sink_admin, 1_000).await?;
    create_pg_bench_table(sink_admin, "replica.orders_bench", ORDERS_BENCH_COLS_DDL).await?;
    create_pg_bench_table(
        sink_admin,
        "replica.orders_bench_fp2",
        ORDERS_BENCH_FP2_COLS_DDL,
    )
    .await?;
    create_pg_bench_table(
        sink_admin,
        "replica.orders_bench_fp3",
        ORDERS_BENCH_FP3_COLS_DDL,
    )
    .await?;

    let state_dir = root.join("wal_scaling");
    let r1 = Route {
        id: "r1".into(),
        target: "replica.orders_bench".into(),
        columns: None,
        ..preserve("orders")
    };
    let r2 = Route {
        id: "r2".into(),
        target: "replica.orders_bench_fp2".into(),
        columns: Some(vec![
            "order_uuid".into(),
            "customer_id".into(),
            "merchant_id".into(),
            "revision".into(),
            "status".into(),
            "currency".into(),
            "total_amount".into(),
            "is_priority".into(),
            "order_date".into(),
            "shipping_address".into(),
        ]),
        ..preserve("report")
    };
    let r3 = Route {
        id: "r3".into(),
        target: "replica.orders_bench_fp3".into(),
        columns: Some(vec![
            "merchant_id".into(),
            "revision".into(),
            "status".into(),
            "currency".into(),
            "total_amount".into(),
            "order_date".into(),
        ]),
        ..preserve("orders")
    };
    let cfg = orders_bench_cfg(
        &state_dir,
        vec![r1, r2, r3],
        256,
        10_000,
        500_000_000,
        60_000,
        Some(1000),
    );

    let cardinalities = [1_000i64, 10_000, 40_000, 100_000];
    let route_names = ["r1", "r2", "r3"];
    let mut results = Vec::new();
    let mut prev_rows = 1_000i64;
    let mut rt_opt: Option<HubRuntime> = None;
    let mut fp_10k = Value::Null;
    let mut fp_100k = Value::Null;

    for &n in &cardinalities {
        if n > prev_rows {
            seed_pg_bench_range(pg, prev_rows + 1, n).await?;
            pg.batch_execute("VACUUM ANALYZE public.orders_bench;")
                .await?;
            let actual = pg_count(pg, ORDERS_BENCH_TABLE).await?;
            require(actual == n, "grown public.orders_bench row count mismatch")?;
            prev_rows = n;
        }

        let rt = match rt_opt.take() {
            Some(existing) => existing,
            None => start_hub(cfg.clone(), n == 1_000).await?,
        };
        sync_until_pg_counts(
            &rt,
            sink_pg,
            &[
                ("replica.orders_bench", n),
                ("replica.orders_bench_fp2", n),
                ("replica.orders_bench_fp3", n),
            ],
        )
        .await?;
        let pass_samples = measure_unchanged_passes(&rt, &route_names, 3).await?;
        let med_ms = median_f64(&pass_samples).ok_or("missing median pass sample")?;
        results.push(json!({
            "rows": n,
            "pages": (n + 255) / 256,
            "pass_ms_samples": pass_samples,
            "median_pass_ms": med_ms,
            "ms_per_1k_rows": med_ms / (n as f64 / 1000.0),
        }));

        if n == 10_000 {
            let live = footprint_json(&state_dir, n, 3);
            rt.shutdown().await;
            let post = footprint_json(&state_dir, n, 3);
            fp_10k = json!({
                "distinct_keys": n,
                "live_pre_shutdown": live,
                "post_shutdown": post,
            });
            rt_opt = Some(start_hub(cfg.clone(), false).await?);
        } else if n == 100_000 {
            let live = footprint_json(&state_dir, n, 3);
            rt.shutdown().await;
            let post = footprint_json(&state_dir, n, 3);
            fp_100k = json!({
                "distinct_keys": n,
                "live_pre_shutdown": live,
                "post_shutdown": post,
            });
        } else {
            rt_opt = Some(rt);
        }
    }
    if let Some(rt) = rt_opt {
        rt.shutdown().await;
    }
    let schema_100k = fetch_pg_bench_schema_summary(pg).await?;

    // Run EXPLAIN QUERY PLAN against the actual 100k-row (300k baseline-row) Hub SQLite store.
    let mut store = Store::open(&cfg, false)?;
    let baseline_rows: i64 =
        store.tx(|tx| Ok(tx.query_row("SELECT count(*) FROM baseline", [], |r| r.get(0))?))?;
    require(
        baseline_rows == 300_000,
        "expected 300,000 baseline rows (100k x 3 routes)",
    )?;
    let plan_range: Vec<String> = store.tx(|tx| {
        let mut stmt = tx.prepare(
            "EXPLAIN QUERY PLAN SELECT k FROM baseline WHERE r = ?1 AND k > ?2 AND k <= ?3 ORDER BY k LIMIT ?4",
        )?;
        let rows = stmt.query_map((1i64, vec![0u8; 8], vec![255u8; 8], 256i64), |r| {
            r.get::<_, String>(3)
        })?;
        let mut out = Vec::new();
        for item in rows {
            out.push(item?);
        }
        Ok(out)
    })?;
    let plan_max: Vec<String> = store.tx(|tx| {
        let mut stmt = tx.prepare(
            "EXPLAIN QUERY PLAN SELECT MAX(k) FROM baseline WHERE r = ?1 AND k > ?2 AND k <= ?3",
        )?;
        let rows = stmt.query_map((1i64, vec![0u8; 8], vec![255u8; 8]), |r| {
            r.get::<_, String>(3)
        })?;
        let mut out = Vec::new();
        for item in rows {
            out.push(item?);
        }
        Ok(out)
    })?;
    let plan_dirty: Vec<String> = store.tx(|tx| {
        let mut stmt = tx.prepare(
            "EXPLAIN QUERY PLAN SELECT k FROM baseline INDEXED BY idx_baseline_dirty WHERE r = ?1 AND digest IS NULL ORDER BY k LIMIT ?2",
        )?;
        let rows = stmt.query_map((1i64, 256i64), |r| r.get::<_, String>(3))?;
        let mut out = Vec::new();
        for item in rows {
            out.push(item?);
        }
        Ok(out)
    })?;
    let plan_dirty_bounded: Vec<String> = store.tx(|tx| {
        let mut stmt = tx.prepare(
            "EXPLAIN QUERY PLAN SELECT k FROM baseline INDEXED BY idx_baseline_dirty WHERE r = ?1 AND digest IS NULL AND k > ?2 ORDER BY k LIMIT ?3",
        )?;
        let rows = stmt.query_map((1i64, vec![0u8; 8], 256i64), |r| r.get::<_, String>(3))?;
        let mut out = Vec::new();
        for item in rows {
            out.push(item?);
        }
        Ok(out)
    })?;
    let dirty_joined = plan_dirty.join(" | ");
    let dirty_bounded_joined = plan_dirty_bounded.join(" | ");
    require(
        (dirty_joined.contains("USING COVERING INDEX idx_baseline_dirty")
            || dirty_joined.contains("USING INDEX idx_baseline_dirty"))
            && (dirty_bounded_joined.contains("USING COVERING INDEX idx_baseline_dirty")
                || dirty_bounded_joined.contains("USING INDEX idx_baseline_dirty")),
        "EXPLAIN QUERY PLAN did not use partial index idx_baseline_dirty",
    )?;
    let range_joined = plan_range.join(" | ");
    if !(range_joined.contains("SEARCH baseline USING PRIMARY KEY")
        && range_joined.contains("r=?")
        && range_joined.contains("k>?")
        && (range_joined.contains("k<?") || range_joined.contains("k<=?")))
    {
        return Err(format!(
            "EXPLAIN QUERY PLAN did not confirm primary-key range seek on baseline: {range_joined}"
        )
        .into());
    }
    drop(store);

    let med_for = |rows: i64| -> Result<f64> {
        results
            .iter()
            .find(|v| v.get("rows").and_then(Value::as_i64) == Some(rows))
            .and_then(|v| v.get("median_pass_ms").and_then(Value::as_f64))
            .ok_or_else(|| format!("missing median for {rows}").into())
    };
    let m1k = med_for(1_000)?;
    let m10k = med_for(10_000)?;
    let m40k = med_for(40_000)?;
    let m100k = med_for(100_000)?;

    drop_pg_bench_tables(pg, sink_admin).await;
    let _ = sink_admin
        .batch_execute(
            "DROP TABLE IF EXISTS replica.orders_bench;
             DROP TABLE IF EXISTS replica.orders_bench_fp2;
             DROP TABLE IF EXISTS replica.orders_bench_fp3;",
        )
        .await;
    let _ = schema_summary;
    Ok(json!({
        "bench": "exp1a_linear_follow_and_3route_wal",
        "schema_summary": schema_100k,
        "routes": 3,
        "distinct_projection_groups": 3,
        "projections": {
            "r1_cols": 16,
            "r2_cols": 10,
            "r3_cols": 6
        },
        "distinct_targets": 3,
        "page_rows": 256,
        "read_calls_per_second": 10000,
        "bytes_per_second": 500000000,
        "baseline_rows_at_100k": baseline_rows,
        "scaling": results,
        "scaling_ratios": {
            "pass_ms_10k_over_1k": m10k / m1k.max(0.001),
            "pass_ms_40k_over_10k": m40k / m10k.max(0.001),
            "pass_ms_100k_over_10k": m100k / m10k.max(0.001),
            "pass_ms_100k_over_1k": m100k / m1k.max(0.001),
        },
        "footprint_10k": fp_10k,
        "footprint_100k": fp_100k,
        "explain_query_plan": {
            "baseline_range_scan": plan_range,
            "baseline_max_key": plan_max,
            "baseline_dirty_index": plan_dirty,
            "baseline_dirty_index_bounded": plan_dirty_bounded,
        }
    }))
}

async fn bench_byte_budget_governance(
    root: &Path,
    pg: &Client,
    sink_admin: &Client,
    sink_pg: &Client,
) -> Result<Value> {
    let client = http_client()?;
    let search_url = endpoint("SEARCH_URL")?;
    let ch = ChEndpoint::from_env()?;
    let idx = "orders-v2-bench-byte-gov";
    let idx_url = format!("{search_url}/{idx}");
    let schema_summary = setup_pg_bench_tables(pg, sink_admin, 100_000).await?;
    create_os_bench_index(&client, &idx_url).await?;
    setup_ch_bench_tables(&client, &ch).await?;

    let state_dir = root.join("byte_gov");
    let os_route = Route {
        id: "os_gov".into(),
        target: idx.into(),
        sink: Sink::Opensearch,
        url_env: "SEARCH_URL".into(),
        pending_keys: Some(32_768),
        ..preserve("search")
    };
    let pg_route = Route {
        id: "pg_gov".into(),
        target: REPORTING_BENCH_TABLE.into(),
        pending_keys: Some(32_768),
        ..preserve("report")
    };
    let ch_route = Route {
        id: "ch_gov".into(),
        target: "demo.orders_bench".into(),
        flush_every_ms: Some(0),
        pending_keys: Some(32_768),
        ..preserve("warehouse")
    };
    let boot_cfg = orders_bench_cfg(
        &state_dir,
        vec![os_route.clone(), pg_route.clone(), ch_route.clone()],
        256,
        1000,
        64_000_000,
        60_000,
        Some(500),
    );
    let boot_rt = start_hub(boot_cfg, true).await?;
    sync_until_pg_counts(&boot_rt, sink_pg, &[(REPORTING_BENCH_TABLE, 100_000)]).await?;
    wait_rt_routes_drained(
        &boot_rt,
        &["os_gov", "pg_gov", "ch_gov"],
        Duration::from_secs(180),
    )
    .await?;
    boot_rt.shutdown().await;
    let pg_boot = pg_count(sink_pg, REPORTING_BENCH_TABLE).await?;
    let os_boot = os_count(&client, &idx_url).await?;
    ch_wait_count(&client, &ch, 100_000, Duration::from_secs(90)).await?;
    require(
        pg_boot == 100_000 && os_boot == 100_000,
        "byte_budget_governance bootstrap count mismatch",
    )?;

    let gov_cfg = orders_bench_cfg(
        &state_dir,
        vec![os_route, pg_route, ch_route],
        256,
        100,
        8_000_000,
        60_000,
        None,
    );
    let rt = start_hub(gov_cfg, false).await?;
    let t0 = Instant::now();
    let _ = pass(&rt).await?;
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let elapsed_s = elapsed_ms / 1000.0;
    rt.shutdown().await;

    let pages = (100_000i64 + 255) / 256;
    let avg_est = schema_summary
        .get("avg_estimated_row_bytes")
        .and_then(Value::as_f64)
        .unwrap_or(508.7);
    let effective_pages_per_sec = pages as f64 / elapsed_s.max(0.001);
    let effective_mb_per_sec = (avg_est * 100_000.0) / elapsed_s.max(0.001) / 1_000_000.0;
    let expected_byte_cap_pages_per_sec = 8_000_000.0 / (avg_est * 256.0);
    require(
        effective_pages_per_sec < 85.0,
        "8 MB/s byte cap did not actively govern below 100 pages/s",
    )?;

    let _ = client.delete(&idx_url).send().await;
    drop_ch_bench_tables(&client, &ch).await;
    drop_pg_bench_tables(pg, sink_admin).await;
    Ok(json!({
        "bench": "byte_budget_governance",
        "rows": 100_000,
        "sinks": 3,
        "page_rows": 256,
        "pages": pages,
        "read_calls_per_second_cap": 100,
        "bytes_per_second_cap": 8_000_000,
        "elapsed_ms": elapsed_ms,
        "effective_pages_per_sec": effective_pages_per_sec,
        "effective_mb_per_sec": effective_mb_per_sec,
        "expected_byte_cap_pages_per_sec": expected_byte_cap_pages_per_sec,
        "schema_summary": schema_summary,
    }))
}

async fn bench_pg_sql_per_page(root: &Path, pg: &Client, sink_admin: &Client) -> Result<Value> {
    let _ = setup_pg_bench_tables(pg, sink_admin, 512).await?;
    let row_count = pg_count(pg, ORDERS_BENCH_TABLE).await?;
    let pages = (row_count.max(0) + 63) / 64;

    let r1 = Route {
        id: "sql_r1".into(),
        target: REPORTING_BENCH_TABLE.into(),
        ..preserve("report")
    };
    let cfg = orders_bench_cfg(
        &root.join("sql_page"),
        vec![r1],
        64,
        1000,
        64_000_000,
        60_000,
        Some(1000),
    );
    let rt = start_hub(cfg, true).await?;
    let _ = pass(&rt).await?;

    let has_pss: bool = pg
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements')",
            &[],
        )
        .await?
        .get(0);
    let sql_report = if has_pss {
        pg.execute("SELECT pg_stat_statements_reset()", &[]).await?;
        let _ = pass(&rt).await?;
        let calls: i64 = pg
            .query_one(
                "SELECT COALESCE(sum(calls), 0)::bigint FROM pg_stat_statements
                 WHERE userid = 'observer'::regrole AND toplevel",
                &[],
            )
            .await?
            .get(0);
        json!({
            "source": "pg_stat_statements",
            "row_count": row_count,
            "pages": pages,
            "total_observer_sql": calls,
            "sql_per_page": calls as f64 / pages.max(1) as f64,
            "sql_body_queries_per_page_static_design": 1,
            "sql_commands_per_page_incl_tx_static_design": 3,
            "sql_timeout_commands_per_page_static_design": 2,
            "sql_wire_commands_per_page_total_static_design": 5,
        })
    } else {
        flush_pg_stats(pg).await;
        let before: i64 = pg
            .query_one(
                "SELECT COALESCE(seq_scan + idx_scan, 0)::bigint FROM pg_stat_user_tables
                 WHERE schemaname='public' AND relname='orders_bench'",
                &[],
            )
            .await?
            .get(0);
        let xact_before: i64 = pg
            .query_one(
                "SELECT xact_commit::bigint FROM pg_stat_database WHERE datname = current_database()",
                &[],
            )
            .await?
            .get(0);
        let _ = pass(&rt).await?;
        flush_pg_stats(pg).await;
        let after: i64 = pg
            .query_one(
                "SELECT COALESCE(seq_scan + idx_scan, 0)::bigint FROM pg_stat_user_tables
                 WHERE schemaname='public' AND relname='orders_bench'",
                &[],
            )
            .await?
            .get(0);
        let xact_after: i64 = pg
            .query_one(
                "SELECT xact_commit::bigint FROM pg_stat_database WHERE datname = current_database()",
                &[],
            )
            .await?
            .get(0);
        json!({
            "scans_delta_source": "pg_stat_user_tables",
            "xact_commit_delta_source": "pg_stat_database",
            "row_count": row_count,
            "pages": pages,
            "scans_delta": after - before,
            "xact_commit_delta": xact_after - xact_before,
            "sql_body_queries_per_page_static_design": 1,
            "sql_commands_per_page_incl_tx_static_design": 3,
            "sql_timeout_commands_per_page_static_design": 2,
            "sql_wire_commands_per_page_total_static_design": 5,
        })
    };
    rt.shutdown().await;
    drop_pg_bench_tables(pg, sink_admin).await;
    Ok(
        json!({"bench": "pg_steady_state_sql_per_page", "table": ORDERS_BENCH_TABLE, "result": sql_report}),
    )
}

async fn sample_pg_verified_single_rows(
    target: &mut Box<dyn Target>,
    seq: &mut i64,
    day: i32,
) -> Result<Value> {
    let count = 30usize;
    let mut single_us = Vec::with_capacity(count);
    for step in 0..count {
        *seq += 1;
        let key = 20_000i64 + step as i64;
        let one = [Change {
            key: Key::Int(key),
            ord: *seq,
            row: Some(make_bench_row(key, *seq, day, 1_767_225_600_000_000)?),
        }];
        let ts = Instant::now();
        let outcome = target.apply(&one, true).await?;
        require_confirmed(outcome, "verified PG single-row apply")?;
        single_us.push(ts.elapsed().as_micros() as u64);
    }
    Ok(percentiles_us(single_us))
}

async fn bench_pg_verified_readback_batch(
    root: &Path,
    pg: &Client,
    sink_admin: &Client,
    sink_pg: &Client,
) -> Result<Value> {
    let _ = setup_pg_bench_tables(pg, sink_admin, 4_096).await?;
    let route_cfg = Route {
        id: "v2bench_pg".into(),
        target: REPORTING_BENCH_TABLE.into(),
        deletes: Deletes::Mirror,
        ..mirror("report")
    };
    let cfg = orders_bench_cfg(
        &root.join("direct"),
        vec![route_cfg.clone()],
        4096,
        500,
        256_000_000,
        60_000,
        Some(500),
    );
    let tbl = cfg.tables.first().ok_or("missing table")?;
    let url = endpoint("PG_TARGET_URL")?;
    let mut target = zerocdc::sql::target(&route_cfg, tbl, &url).await?;
    let _ = target.qualify().await?;

    let mut timings = serde_json::Map::new();
    timings.insert("verify_readback".into(), json!(true));
    let day = days_from_civil(2026, 5, 1);
    let ts_us = 1_767_225_600_000_000i64;
    let mut seq = 0i64;
    let make_batch = |size: usize, ord: i64| -> Result<Vec<Change>> {
        (0..size)
            .map(|i| {
                let key = 20_000 + i as i64;
                Ok(Change {
                    key: Key::Int(key),
                    ord,
                    row: Some(make_bench_row(key, ord + i as i64, day, ts_us)?),
                })
            })
            .collect()
    };

    seq += 1;
    let batch_100 = make_batch(100, seq)?;
    let t100 = Instant::now();
    let out100 = target.apply(&batch_100, true).await?;
    require_confirmed(out100, "verified PG 100-row batch")?;
    timings.insert(
        "direct_adapter_batch_100_us".into(),
        json!(t100.elapsed().as_micros() as u64),
    );
    timings.insert(
        "single_row_verified_at_100_table_rows".into(),
        sample_pg_verified_single_rows(&mut target, &mut seq, day).await?,
    );

    seq += 1;
    let batch_4096 = make_batch(4096, seq)?;
    let t4096 = Instant::now();
    let out4096 = target.apply(&batch_4096, true).await?;
    require_confirmed(out4096, "verified PG 4096-row batch")?;
    timings.insert(
        "direct_adapter_batch_4096_us".into(),
        json!(t4096.elapsed().as_micros() as u64),
    );

    seq += 1;
    let batch_10k = make_batch(10_000, seq)?;
    let t10k = Instant::now();
    let out10k = target.apply(&batch_10k, true).await?;
    require_confirmed(out10k, "verified PG 10000-row batch")?;
    timings.insert(
        "direct_adapter_batch_10000_us".into(),
        json!(t10k.elapsed().as_micros() as u64),
    );
    timings.insert(
        "single_row_verified_at_10000_table_rows".into(),
        sample_pg_verified_single_rows(&mut target, &mut seq, day).await?,
    );

    sink_admin
        .batch_execute("TRUNCATE TABLE replica.reporting_bench;")
        .await?;
    let hub_rows = pg_count(pg, ORDERS_BENCH_TABLE).await?;
    let hub_cfg = orders_bench_cfg(
        &root.join("hub"),
        vec![route_cfg],
        4096,
        500,
        256_000_000,
        60_000,
        Some(500),
    );
    let rt = start_hub(hub_cfg, true).await?;
    let pre_snap = rt.status().await?;
    let pre_route = find_route(&pre_snap, "v2bench_pg")?;
    let pre_tbl = find_table(&pre_snap, ORDERS_BENCH_TABLE)?;
    let visible_before = pre_route.visible_items;
    let gen_before = pre_tbl.generation;
    let th = Instant::now();
    let snap = pass(&rt).await?;
    let hub_ms = th.elapsed().as_secs_f64() * 1000.0;
    let post_pass_snap = rt.status().await?;
    let post_pass_route = find_route(&post_pass_snap, "v2bench_pg")?;
    let post_pass_tbl = find_table(&post_pass_snap, ORDERS_BENCH_TABLE)?;
    let visible_after = metric(route(&snap, "v2bench_pg")?, "visible_items")?;
    let drained_snap =
        wait_rt_routes_drained(&rt, &["v2bench_pg"], Duration::from_secs(30)).await?;
    let drained_route = find_route(&drained_snap, "v2bench_pg")?;
    let drained_tbl = find_table(&drained_snap, ORDERS_BENCH_TABLE)?;
    let visible_after_drain = drained_route.visible_items;
    let pg_reporting_rows = pg_count(sink_pg, REPORTING_BENCH_TABLE).await?;
    require(
        pg_reporting_rows == hub_rows,
        "hub PG 4096-row pass did not converge replica.reporting_bench",
    )?;
    rt.shutdown().await;

    timings.insert("hub_pg_4096_rows".into(), json!(hub_rows));
    timings.insert("hub_pg_4096_generation_before".into(), json!(gen_before));
    timings.insert(
        "hub_pg_4096_generation_after_pass".into(),
        json!(post_pass_tbl.generation),
    );
    timings.insert(
        "hub_pg_4096_generation_after_drain".into(),
        json!(drained_tbl.generation),
    );
    timings.insert(
        "hub_pg_4096_recover_active_after_pass".into(),
        json!(post_pass_route.recover_active),
    );
    timings.insert(
        "hub_pg_4096_visible_items_before".into(),
        json!(visible_before),
    );
    timings.insert(
        "hub_pg_4096_visible_items_after".into(),
        json!(visible_after),
    );
    timings.insert(
        "hub_pg_4096_visible_items_after_drain".into(),
        json!(visible_after_drain),
    );
    timings.insert(
        "hub_pg_4096_extra_acks_above_rows".into(),
        json!(visible_after_drain.saturating_sub(hub_rows as u64)),
    );
    timings.insert(
        "hub_pg_4096_pg_reporting_rows".into(),
        json!(pg_reporting_rows),
    );
    timings.insert("hub_pg_4096_pass_ms".into(), json!(hub_ms));

    drop_pg_bench_tables(pg, sink_admin).await;
    Ok(
        json!({"bench": "pg_verified_readback_batch", "table": ORDERS_BENCH_TABLE, "timings": timings}),
    )
}

async fn bench_opensearch_follow_vs_refresh(root: &Path) -> Result<Value> {
    let url = endpoint("SEARCH_URL")?;
    let idx = "orders-v2-bench-os";
    let idx_url = format!("{url}/{idx}");
    let client = http_client()?;
    create_os_bench_index(&client, &idx_url).await?;

    let route_cfg = Route {
        id: "os_b".into(),
        target: idx.into(),
        sink: Sink::Opensearch,
        url_env: "SEARCH_URL".into(),
        ..preserve("search")
    };
    let cfg = orders_bench_cfg(
        root,
        vec![route_cfg.clone()],
        256,
        500,
        64_000_000,
        60_000,
        Some(500),
    );
    let tbl = cfg.tables.first().ok_or("missing table")?;
    let mut target = zerocdc::http::target(&route_cfg, tbl, &url).await?;
    let _ = target.qualify().await?;
    let day = days_from_civil(2026, 5, 2);
    let ts_us = 1_767_225_600_000_000i64;

    let pairs = 30usize;
    let mut follow_ack_us = Vec::with_capacity(pairs);
    let mut follow_rt_get_us = Vec::with_capacity(pairs);
    let mut refresh_us = Vec::with_capacity(pairs);
    for idx_i in 0..pairs {
        let key = idx_i as i64 + 1;
        let follow_rev = key * 100 + 1;
        let refresh_rev = key * 100 + 2;
        let follow_ch = Change {
            key: Key::Int(key),
            ord: key * 2,
            row: Some(make_bench_row(key, follow_rev, day, ts_us)?),
        };
        let refresh_ch = Change {
            key: Key::Int(key),
            ord: key * 2 + 1,
            row: Some(make_bench_row(key, refresh_rev, day, ts_us)?),
        };

        let mut ack_us = 0u64;
        let mut rt_us = 0u64;
        let mut ref_us = 0u64;
        let order = if idx_i % 2 == 0 {
            [true, false]
        } else {
            [false, true]
        };
        for is_follow in order {
            if is_follow {
                let t0 = Instant::now();
                let outcome = target
                    .apply(std::slice::from_ref(&follow_ch), false)
                    .await?;
                require_confirmed(outcome, "opensearch follow apply")?;
                ack_us = t0.elapsed().as_micros() as u64;
                let mut seen = false;
                let wait_dl = Instant::now() + Duration::from_secs(10);
                while !seen && Instant::now() < wait_dl {
                    let resp: Value = client
                        .get(format!("{idx_url}/_doc/{key}"))
                        .send()
                        .await?
                        .json()
                        .await?;
                    if resp.pointer("/_source/revision").and_then(Value::as_i64) == Some(follow_rev)
                    {
                        seen = true;
                    } else {
                        tokio::time::sleep(Duration::from_micros(250)).await;
                    }
                }
                require(seen, "opensearch realtime get did not observe follow write")?;
                rt_us = t0.elapsed().as_micros() as u64;
            } else {
                let t1 = Instant::now();
                let outcome = target
                    .apply(std::slice::from_ref(&refresh_ch), true)
                    .await?;
                require_confirmed(outcome, "opensearch refresh apply")?;
                ref_us = t1.elapsed().as_micros() as u64;
            }
        }
        follow_ack_us.push(ack_us);
        follow_rt_get_us.push(rt_us);
        refresh_us.push(ref_us);
    }
    let _ = client.delete(&idx_url).send().await;
    Ok(json!({
        "bench": "opensearch_follow_1call_vs_refresh_2call",
        "table": ORDERS_BENCH_TABLE,
        "pairs": pairs,
        "counterbalanced": true,
        "follow_ack_1call": percentiles_us(follow_ack_us),
        "follow_realtime_get": percentiles_us(follow_rt_get_us),
        "refresh_verified_2call": percentiles_us(refresh_us)
    }))
}

// ============================================================================
// Exp 2: Asymmetric Sink Outage Isolation & Latest-State Collapse
// ============================================================================

const ORDERS_BENCH_COLS_DDL: &str = "id BIGINT PRIMARY KEY,
        order_uuid UUID NOT NULL,
        customer_id UUID NOT NULL,
        merchant_id BIGINT NOT NULL,
        revision BIGINT NOT NULL,
        item_count BIGINT NOT NULL,
        status TEXT NOT NULL,
        currency TEXT NOT NULL,
        total_amount NUMERIC(12,2) NOT NULL,
        tax_amount NUMERIC(12,2) NOT NULL,
        is_priority BOOLEAN NOT NULL,
        order_date DATE NOT NULL,
        created_at TIMESTAMPTZ NOT NULL,
        updated_at TIMESTAMPTZ NOT NULL,
        customer_email TEXT NOT NULL,
        shipping_address TEXT,
        metadata JSONB NOT NULL";
const ORDERS_BENCH_FP2_COLS_DDL: &str = "id BIGINT PRIMARY KEY,
        order_uuid UUID NOT NULL,
        customer_id UUID NOT NULL,
        merchant_id BIGINT NOT NULL,
        revision BIGINT NOT NULL,
        status TEXT NOT NULL,
        currency TEXT NOT NULL,
        total_amount NUMERIC(12,2) NOT NULL,
        is_priority BOOLEAN NOT NULL,
        order_date DATE NOT NULL,
        shipping_address TEXT";
const ORDERS_BENCH_FP3_COLS_DDL: &str = "id BIGINT PRIMARY KEY,
        merchant_id BIGINT NOT NULL,
        revision BIGINT NOT NULL,
        status TEXT NOT NULL,
        currency TEXT NOT NULL,
        total_amount NUMERIC(12,2) NOT NULL,
        order_date DATE NOT NULL";
const ORDERS_BENCH_BATCH_UPDATE_SQL: &str = "UPDATE public.orders_bench
    SET revision = $1::bigint + id,
        total_amount = round((100.00 + (($1::bigint + id) % 5000) * 0.17)::numeric, 2),
        updated_at = clock_timestamp(),
        status = CASE WHEN (($1::bigint + id) % 4) = 0 THEN (ARRAY['pending','paid','packed','shipped','delivered'])[(($1::bigint + id) % 5) + 1] ELSE status END,
        metadata = jsonb_set(
            jsonb_set(metadata, '{attempt}', to_jsonb((($1::bigint + id) % 10) + 1)),
            '{risk_score}', to_jsonb(($1::bigint + id) % 100)
        )
    WHERE id >= 1 AND id <= $2::bigint";

fn orders_bench_table(routes: Vec<Route>) -> Table {
    Table {
        name: ORDERS_BENCH_TABLE.into(),
        key: "id".into(),
        key_kind: KeyKind::Int,
        columns: [
            ("order_uuid".into(), Field::Uuid),
            ("customer_id".into(), Field::Uuid),
            ("merchant_id".into(), Field::Int),
            ("revision".into(), Field::Int),
            ("item_count".into(), Field::Int),
            ("status".into(), Field::Text),
            ("currency".into(), Field::Text),
            ("total_amount".into(), Field::Decimal),
            ("tax_amount".into(), Field::Decimal),
            ("is_priority".into(), Field::Bool),
            ("order_date".into(), Field::Date),
            ("created_at".into(), Field::Timestamp),
            ("updated_at".into(), Field::Timestamp),
            ("customer_email".into(), Field::Text),
            ("shipping_address".into(), Field::Text),
            ("metadata".into(), Field::Json),
        ]
        .into(),
        read_calls_per_second: None,
        bytes_per_second: None,
        routes,
    }
}

fn orders_bench_cfg(
    state_dir: &Path,
    routes: Vec<Route>,
    page_rows: usize,
    read_calls_per_second: u32,
    bytes_per_second: u64,
    interval_ms: u64,
    hint_read_calls_per_second: Option<u32>,
) -> Config {
    Config {
        source: SourceConfig {
            kind: Engine::Postgres,
            url_env: "SOURCE_URL".into(),
            allow_replica: false,
            ca_cert: None,
            allow_insecure: false,
        },
        hub: Hub {
            state_dir: state_dir.to_owned(),
            page_rows,
            max_jobs: 1,
            read_calls_per_second,
            bytes_per_second,
            interval_ms,
            hint_read_calls_per_second,
            ..Hub::default()
        },
        tables: vec![orders_bench_table(routes)],
    }
}

async fn connect_sink_admin(separate_pg_sink: bool) -> Result<Client> {
    if std::env::var_os("PG_TARGET_ADMIN").is_some() {
        pg_connect("PG_TARGET_ADMIN").await
    } else if !separate_pg_sink {
        crate::oracle::postgres().await
    } else {
        Err("export PG_TARGET_ADMIN when using a separate pg-sink container".into())
    }
}

async fn create_pg_bench_table(sink_admin: &Client, table: &str, cols_ddl: &str) -> Result<()> {
    sink_admin
        .batch_execute(&format!(
            "DROP TABLE IF EXISTS {table};
             CREATE TABLE {table} ({cols_ddl});
             GRANT SELECT, INSERT, UPDATE, DELETE ON {table} TO publisher;"
        ))
        .await?;
    Ok(())
}

async fn seed_pg_bench_range(pg: &Client, start_id: i64, end_id: i64) -> Result<()> {
    pg.execute(
        "INSERT INTO public.orders_bench (
            id, order_uuid, customer_id, merchant_id, revision, item_count,
            status, currency, total_amount, tax_amount, is_priority, order_date,
            created_at, updated_at, customer_email, shipping_address, metadata
        )
        SELECT
            g,
            md5('order:' || g)::uuid,
            md5('cust:' || (g % 10000))::uuid,
            (g % 500) + 1,
            1::bigint,
            (g % 12) + 1,
            (ARRAY['pending','paid','packed','shipped','delivered'])[(g % 5) + 1],
            (ARRAY['USD','EUR','GBP'])[(g % 3) + 1],
            round((20 + (g % 5000) * 0.17)::numeric, 2),
            round(((20 + (g % 5000) * 0.17) * 0.0825)::numeric, 2),
            (g % 7 = 0),
            DATE '2026-01-01' + ((g % 151)::int),
            TIMESTAMPTZ '2026-01-01 00:00:00+00' + ((g % 12960000) || ' seconds')::interval,
            TIMESTAMPTZ '2026-01-01 00:00:00+00' + (((g % 12960000) + 60) || ' seconds')::interval,
            'cust-' || lpad(g::text, 6, '0') || chr(64) || 'shop-' || lpad((g % 50)::text, 2, '0') || '.test',
            CASE WHEN g % 20 = 0 THEN NULL
                 ELSE lpad((100 + (g % 9800))::text, 4, '0') || ' Market Street Suite '
                      || lpad((g % 400)::text, 3, '0') || ', Springfield, IL 62704, United States'
            END,
            jsonb_build_object(
                'channel', (ARRAY['web','ios','android','api'])[(g % 4) + 1],
                'carrier', (ARRAY['ups','fedex','dhl','usps'])[(g % 4) + 1],
                'warehouse', 'wh-' || lpad(((g % 24) + 1)::text, 2, '0'),
                'region', (ARRAY['us-east-1','us-west-2','eu-central-1'])[(g % 3) + 1],
                'payment_method', (ARRAY['card_visa','card_mc','apple_pay','ach_direct'])[(g % 4) + 1],
                'coupon', CASE WHEN g % 5 = 0 THEN 'SAVE10' ELSE 'NONE' END,
                'risk_score', (g % 100),
                'attempt', 1,
                'items', jsonb_build_array(
                    jsonb_build_object('sku', 'SKU-' || lpad(((g % 4000) + 1000)::text, 5, '0'), 'qty', (g % 3) + 1, 'unit_cents', 1200 + (g % 500) * 10),
                    jsonb_build_object('sku', 'SKU-' || lpad((((g + 7) % 4000) + 1000)::text, 5, '0'), 'qty', (g % 2) + 1, 'unit_cents', 850 + (g % 300) * 15)
                )
            )
        FROM generate_series($1::bigint, $2::bigint) AS g",
        &[&start_id, &end_id],
    )
    .await?;
    Ok(())
}

async fn fetch_pg_bench_schema_summary(pg: &Client) -> Result<Value> {
    let stats = pg
        .query_one(
            "SELECT
                avg(pg_column_size(t.*))::float8,
                avg(octet_length(metadata::text))::float8,
                avg(
                    16 + 16 + 16 + 8 + 8 + 8
                    + (octet_length(status) + 4)
                    + (octet_length(currency) + 4)
                    + (octet_length(total_amount::text) + 4)
                    + (octet_length(tax_amount::text) + 4)
                    + 2 + 4 + 8 + 8
                    + (octet_length(customer_email) + 4)
                    + COALESCE(octet_length(shipping_address) + 4, 1)
                    + (octet_length(metadata::text) + 4)
                )::float8,
                avg(CASE WHEN shipping_address IS NULL THEN 1.0 ELSE 0.0 END)::float8,
                pg_relation_size('public.orders_bench')::bigint,
                pg_total_relation_size('public.orders_bench')::bigint
             FROM public.orders_bench AS t",
            &[],
        )
        .await?;
    Ok(json!({
        "table": ORDERS_BENCH_TABLE,
        "columns_total": 17,
        "payload_columns": 16,
        "field_types": {
            "int": 4,
            "uuid": 2,
            "text": 4,
            "decimal": 2,
            "bool": 1,
            "date": 1,
            "timestamp": 2,
            "json": 1
        },
        "fillfactor": 85,
        "secondary_indexes": [
            "idx_orders_bench_customer (customer_id, created_at DESC)",
            "idx_orders_bench_status (status, order_date)"
        ],
        "avg_pg_column_size_bytes": stats.get::<_, f64>(0),
        "avg_metadata_bytes": stats.get::<_, f64>(1),
        "avg_estimated_row_bytes": stats.get::<_, f64>(2),
        "null_shipping_address_frac": stats.get::<_, f64>(3),
        "pg_relation_bytes": stats.get::<_, i64>(4),
        "pg_total_relation_bytes": stats.get::<_, i64>(5),
    }))
}

fn make_bench_row(key: i64, rev: i64, day: i32, ts_us: i64) -> Result<Row> {
    let k = key.max(0) as u64;
    let mut order_uuid = [0u8; 16];
    order_uuid[..8].copy_from_slice(&k.to_be_bytes());
    order_uuid[8..].copy_from_slice(&(rev as u64).to_be_bytes());
    let mut cust_uuid = [0u8; 16];
    cust_uuid[..8].copy_from_slice(&(k % 10_000).to_be_bytes());
    cust_uuid[8..].copy_from_slice(&0xC057_0001u64.to_be_bytes());
    let status = BENCH_STATUSES
        .get((rev as usize) % BENCH_STATUSES.len())
        .copied()
        .unwrap_or("paid");
    let currency = ["USD", "EUR", "GBP"]
        .get((k as usize) % 3)
        .copied()
        .unwrap_or("USD");
    let total_cents = 10_000 + (rev % 50_000) * 7;
    let tax_cents = (total_cents * 825) / 10_000;
    let addr = if k.is_multiple_of(20) {
        Val::Null
    } else {
        Val::Text(format!(
            "{:04} Market Street Suite {:03}, Springfield, IL 62704, United States",
            100 + (k % 9800),
            k % 400
        ))
    };
    let meta = zerocdc::codec::canonical_json(&format!(
        "{{\"attempt\":{},\"carrier\":\"fedex\",\"channel\":\"web\",\"coupon\":\"NONE\",\"items\":[{{\"qty\":2,\"sku\":\"SKU-{:05}\",\"unit_cents\":1200}},{{\"qty\":1,\"sku\":\"SKU-{:05}\",\"unit_cents\":850}}],\"payment_method\":\"card_visa\",\"region\":\"us-east-1\",\"risk_score\":{},\"warehouse\":\"wh-{:02}\"}}",
        (rev % 10) + 1,
        (k % 4000) + 1000,
        ((k + 7) % 4000) + 1000,
        rev % 100,
        (k % 24) + 1
    ))?;
    // Alphabetical column order matching Table.columns BTreeMap!
    Ok(Row {
        key: Key::Int(key),
        vals: vec![
            Val::Timestamp(ts_us),
            Val::Text(currency.into()),
            Val::Text(format!("cust-{k:06}\u{0040}shop-{:02}.test", k % 50)),
            Val::Uuid(cust_uuid),
            Val::Bool(k.is_multiple_of(7)),
            Val::Int((k % 12) as i64 + 1),
            Val::Int((k % 500) as i64 + 1),
            Val::Json(meta),
            Val::Date(day),
            Val::Uuid(order_uuid),
            Val::Int(rev),
            addr,
            Val::Text(status.into()),
            Val::Decimal(zerocdc::codec::canonical_decimal(&format_cents(tax_cents))?),
            Val::Decimal(zerocdc::codec::canonical_decimal(&format_cents(
                total_cents,
            ))?),
            Val::Timestamp(ts_us + 60_000_000),
        ],
    })
}

async fn bench_exp2_sink_outage_isolation(
    root: &Path,
    pg: &Client,
    sink_admin: &Client,
    sink_pg: &Client,
) -> Result<Value> {
    let project = compose_project()?;
    let _ = setup_pg_bench_tables(pg, sink_admin, 10_000).await?;
    let client = http_client()?;
    let ch = ChEndpoint::from_env()?;
    let search_url = endpoint("SEARCH_URL")?;
    let idx = "orders-v2-bench-exp2";
    let idx_url = format!("{search_url}/{idx}");
    create_os_bench_index(&client, &idx_url).await?;
    setup_ch_bench_tables(&client, &ch).await?;

    let state_dir = root.join("exp2_iso");
    let os_route = Route {
        id: "os_iso".into(),
        target: idx.into(),
        sink: Sink::Opensearch,
        url_env: "SEARCH_URL".into(),
        ..preserve("search")
    };
    let pg_route = Route {
        id: "pg_iso".into(),
        target: REPORTING_BENCH_TABLE.into(),
        ..preserve("report")
    };
    let ch_route = Route {
        id: "ch_iso".into(),
        target: "demo.orders_bench".into(),
        pending_keys: Some(2048),
        ..preserve("warehouse")
    };
    let cfg = orders_bench_cfg(
        &state_dir,
        vec![os_route, pg_route, ch_route],
        256,
        500,
        64_000_000,
        60_000,
        Some(500),
    );

    let rt = start_hub(cfg, true).await?;
    sync_until_pg_counts(&rt, sink_pg, &[(REPORTING_BENCH_TABLE, 10_000)]).await?;
    let server = tokio::spawn(control::serve(rt));
    wait_control_ready(&state_dir).await?;
    wait_sock_routes_drained(
        &state_dir,
        &["os_iso", "pg_iso", "ch_iso"],
        Duration::from_secs(60),
    )
    .await?;

    let pre_audit = audit_call(
        &state_dir,
        ORDERS_BENCH_TABLE,
        &["os_iso", "pg_iso", "ch_iso"],
        Scope::all(),
    )
    .await?;
    for r in &pre_audit.routes {
        require(
            r.mismatched == 0 && r.missing_at_sink == 0 && r.extra_at_sink == 0,
            "exp2 pre-pause audit failed",
        )?;
    }
    let ch_visible_before = find_route(&status_call(&state_dir).await?, "ch_iso")?.visible_items;

    let distinct_keys = 50i64;
    let rounds = 50i64;
    let probe_count = 20i64;
    let all_hot_keys: Vec<String> = (1..=distinct_keys).map(|k| k.to_string()).collect();

    let mut pause_guard = WarehousePauseGuard::new(project);
    pause_guard.pause()?;

    let mut ch_waiting_peak = 0u64;
    let mut ch_in_flight_peak = 0u64;
    let mut peak_store_bytes_while_paused = store_bytes(&state_dir);
    let mut pg_probe_us = Vec::with_capacity(probe_count as usize);
    let mut os_probe_us = Vec::with_capacity(probe_count as usize);
    let dst_pg = pg_connect("PG_TARGET_URL").await?;
    let hot_stmt = pg.prepare(ORDERS_BENCH_BATCH_UPDATE_SQL).await?;
    let probe_stmt = dst_pg
        .prepare("SELECT revision FROM replica.reporting_bench WHERE id = $1")
        .await?;

    // Round 0: trigger one in-flight ClickHouse batch while paused so subsequent rounds collapse in waiting.
    pg.execute(&hot_stmt, &[&1_000_000i64, &distinct_keys])
        .await?;
    require_hint_sent(&state_dir, ORDERS_BENCH_TABLE, &all_hot_keys)?;
    let inflight_dl = Instant::now() + Duration::from_secs(2);
    while Instant::now() < inflight_dl {
        let ch_st = find_route(&status_call(&state_dir).await?, "ch_iso")?;
        ch_waiting_peak = ch_waiting_peak.max(ch_st.waiting_keys);
        ch_in_flight_peak = ch_in_flight_peak.max(ch_st.in_flight_keys);
        peak_store_bytes_while_paused = peak_store_bytes_while_paused.max(store_bytes(&state_dir));
        if ch_st.in_flight_keys > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    for round in 1..rounds {
        let rev_base = 1_000_000 + round * 100;
        pg.execute(&hot_stmt, &[&rev_base, &distinct_keys]).await?;
        let t0 = Instant::now();
        require_hint_sent(&state_dir, ORDERS_BENCH_TABLE, &all_hot_keys)?;
        if round <= probe_count {
            let probe_key = round;
            let expected_rev = rev_base + probe_key;
            let mut pg_done = false;
            let mut os_done = false;
            let wait_dl = Instant::now() + Duration::from_secs(10);
            while (!pg_done || !os_done) && Instant::now() < wait_dl {
                if !pg_done {
                    let got: Option<i64> = dst_pg
                        .query_opt(&probe_stmt, &[&probe_key])
                        .await?
                        .map(|r| r.get(0));
                    if got == Some(expected_rev) {
                        pg_probe_us.push(t0.elapsed().as_micros() as u64);
                        pg_done = true;
                    }
                }
                if !os_done {
                    let resp: Value = client
                        .get(format!("{idx_url}/_doc/{probe_key}"))
                        .send()
                        .await?
                        .json()
                        .await?;
                    if resp.pointer("/_source/revision").and_then(Value::as_i64)
                        == Some(expected_rev)
                    {
                        os_probe_us.push(t0.elapsed().as_micros() as u64);
                        os_done = true;
                    }
                }
                if !pg_done || !os_done {
                    tokio::time::sleep(Duration::from_micros(250)).await;
                }
            }
            require(
                pg_done && os_done,
                "healthy sibling stalled while ClickHouse was paused",
            )?;
        } else {
            let last_key = distinct_keys;
            let expected_rev = rev_base + last_key;
            let wait_dl = Instant::now() + Duration::from_secs(10);
            let mut seen = false;
            while Instant::now() < wait_dl {
                let got: Option<i64> = dst_pg
                    .query_opt(&probe_stmt, &[&last_key])
                    .await?
                    .map(|r| r.get(0));
                if got == Some(expected_rev) {
                    seen = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            require(seen, "pg sibling did not ingest churn round")?;
        }
        let ch_st = find_route(&status_call(&state_dir).await?, "ch_iso")?;
        ch_waiting_peak = ch_waiting_peak.max(ch_st.waiting_keys);
        ch_in_flight_peak = ch_in_flight_peak.max(ch_st.in_flight_keys);
        peak_store_bytes_while_paused = peak_store_bytes_while_paused.max(store_bytes(&state_dir));
    }

    tokio::time::sleep(Duration::from_millis(50)).await;
    let ch_paused = find_route(&status_call(&state_dir).await?, "ch_iso")?;
    ch_waiting_peak = ch_waiting_peak.max(ch_paused.waiting_keys);
    ch_in_flight_peak = ch_in_flight_peak.max(ch_paused.in_flight_keys);
    peak_store_bytes_while_paused = peak_store_bytes_while_paused.max(store_bytes(&state_dir));
    require(
        ch_waiting_peak <= distinct_keys as u64,
        "ClickHouse waiting_keys exceeded distinct hot keys (latest-state collapse violated)",
    )?;

    pause_guard.unpause()?;
    let t_rec = Instant::now();
    wait_sock_routes_drained(
        &state_dir,
        &["os_iso", "pg_iso", "ch_iso"],
        Duration::from_secs(60),
    )
    .await?;
    let drain_ms = t_rec.elapsed().as_secs_f64() * 1000.0;

    let post_audit = audit_call(
        &state_dir,
        ORDERS_BENCH_TABLE,
        &["os_iso", "pg_iso", "ch_iso"],
        Scope::all(),
    )
    .await?;
    for r in &post_audit.routes {
        require(
            r.mismatched == 0 && r.missing_at_sink == 0 && r.extra_at_sink == 0,
            "exp2 post-recovery audit found mismatch",
        )?;
    }
    let recovery_catchup_ms = t_rec.elapsed().as_secs_f64() * 1000.0;
    let ch_visible_after = find_route(&status_call(&state_dir).await?, "ch_iso")?.visible_items;
    let ch_writes_on_recovery = ch_visible_after.saturating_sub(ch_visible_before);
    let mutations_issued = (rounds * distinct_keys) as u64;

    shutdown_control(&state_dir, server).await;
    let _ = client.delete(&idx_url).send().await;
    drop_ch_bench_tables(&client, &ch).await;
    drop_pg_bench_tables(pg, sink_admin).await;

    Ok(json!({
        "bench": "exp2_sink_outage_isolation_and_collapse",
        "table": ORDERS_BENCH_TABLE,
        "rows": 10000,
        "paused_sink": "clickhouse",
        "mutations_issued": mutations_issued,
        "distinct_keys_mutated": distinct_keys,
        "updates_per_key": rounds,
        "clickhouse_waiting_keys_peak": ch_waiting_peak,
        "clickhouse_in_flight_keys_peak": ch_in_flight_peak,
        "peak_store_bytes_while_paused": peak_store_bytes_while_paused,
        "clickhouse_writes_on_recovery": ch_writes_on_recovery,
        "collapse_ratio": mutations_issued as f64 / ch_writes_on_recovery.max(1) as f64,
        "drain_ms": drain_ms,
        "recovery_catchup_ms": recovery_catchup_ms,
        "healthy_siblings": {
            "opensearch_realtime_get": percentiles_us(os_probe_us),
            "postgres": percentiles_us(pg_probe_us),
        },
        "audit_after_recovery": post_audit,
    }))
}

// ============================================================================
// Exp 3: 100k Silent Sink Drift Audit & CBW Refresh vs Durable Snapshot-Diff
// ============================================================================

const BENCH_CANON_ROW_SQL: &str =
    "SELECT id, order_uuid::text, customer_id::text, merchant_id, revision, item_count,
    status, currency, total_amount::text, tax_amount::text, is_priority, order_date::text,
    created_at::text, updated_at::text, customer_email, shipping_address, metadata::text
    FROM ";

async fn read_bench_table_rows(client: &Client, table: &str) -> Result<Vec<(i64, String)>> {
    let sql = format!("{BENCH_CANON_ROW_SQL}{table} ORDER BY id");
    let rows = client.query(&sql, &[]).await?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let id: i64 = r.get(0);
        let addr: Option<String> = r.get(15);
        let payload = format!(
            "{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}",
            r.get::<_, String>(1),
            r.get::<_, String>(2),
            r.get::<_, i64>(3),
            r.get::<_, i64>(4),
            r.get::<_, i64>(5),
            r.get::<_, String>(6),
            r.get::<_, String>(7),
            r.get::<_, String>(8),
            r.get::<_, String>(9),
            r.get::<_, bool>(10),
            r.get::<_, String>(11),
            r.get::<_, String>(12),
            r.get::<_, String>(13),
            r.get::<_, String>(14),
            addr.as_deref().unwrap_or("\0NULL"),
            r.get::<_, String>(16),
        );
        out.push((id, payload));
    }
    Ok(out)
}

async fn sinks_agree_exact_bench(
    src: &Client,
    sink_pg: &Client,
    expected_rows: i64,
) -> Result<(bool, bool, i64)> {
    let (src_rows, orders_rows, report_rows) = tokio::try_join!(
        read_bench_table_rows(src, ORDERS_BENCH_TABLE),
        read_bench_table_rows(sink_pg, "replica.orders_bench"),
        read_bench_table_rows(sink_pg, REPORTING_BENCH_TABLE),
    )?;
    let count_diff = |a: &[(i64, String)], b: &[(i64, String)]| -> i64 {
        let mut i = 0usize;
        let mut j = 0usize;
        let mut diff = 0i64;
        while let (Some(xa), Some(xb)) = (a.get(i), b.get(j)) {
            match xa.0.cmp(&xb.0) {
                std::cmp::Ordering::Equal => {
                    if xa.1 != xb.1 {
                        diff += 1;
                    }
                    i += 1;
                    j += 1;
                }
                std::cmp::Ordering::Less => {
                    diff += 1;
                    i += 1;
                }
                std::cmp::Ordering::Greater => {
                    diff += 1;
                    j += 1;
                }
            }
        }
        diff + (a.len() - i) as i64 + (b.len() - j) as i64
    };
    let o_diff = count_diff(&src_rows, &orders_rows);
    let r_diff = count_diff(&src_rows, &report_rows);
    Ok((
        orders_rows.len() as i64 == expected_rows && o_diff == 0,
        report_rows.len() as i64 == expected_rows && r_diff == 0,
        o_diff,
    ))
}

async fn bootstrap_snapshot_diff_100k(
    store: &mut Store,
    src: &Client,
    sink_admin: &Client,
) -> Result<()> {
    let rows = read_bench_table_rows(src, ORDERS_BENCH_TABLE).await?;
    sink_admin
        .batch_execute("TRUNCATE TABLE replica.orders_bench, replica.reporting_bench;")
        .await?;
    // Copy exact 17-column dataset into both sink tables on pg-sink via fast batched inserts.
    let raw_rows = src
        .query(
            &format!("{BENCH_CANON_ROW_SQL}{ORDERS_BENCH_TABLE} ORDER BY id"),
            &[],
        )
        .await?;
    for tbl in ["replica.orders_bench", REPORTING_BENCH_TABLE] {
        let sql = format!(
            "INSERT INTO {tbl} (
                id, order_uuid, customer_id, merchant_id, revision, item_count,
                status, currency, total_amount, tax_amount, is_priority, order_date,
                created_at, updated_at, customer_email, shipping_address, metadata
            )
            SELECT * FROM unnest(
                $1::bigint[], $2::text[]::uuid[], $3::text[]::uuid[], $4::bigint[], $5::bigint[], $6::bigint[],
                $7::text[], $8::text[], $9::text[]::numeric(12,2)[], $10::text[]::numeric(12,2)[], $11::bool[],
                $12::text[]::date[], $13::text[]::timestamptz[], $14::text[]::timestamptz[],
                $15::text[], $16::text[], $17::text[]::jsonb[]
            )"
        );
        for chunk in raw_rows.chunks(2048) {
            let mut c0 = Vec::with_capacity(chunk.len());
            let mut c1 = Vec::with_capacity(chunk.len());
            let mut c2 = Vec::with_capacity(chunk.len());
            let mut c3 = Vec::with_capacity(chunk.len());
            let mut c4 = Vec::with_capacity(chunk.len());
            let mut c5 = Vec::with_capacity(chunk.len());
            let mut c6 = Vec::with_capacity(chunk.len());
            let mut c7 = Vec::with_capacity(chunk.len());
            let mut c8 = Vec::with_capacity(chunk.len());
            let mut c9 = Vec::with_capacity(chunk.len());
            let mut c10 = Vec::with_capacity(chunk.len());
            let mut c11 = Vec::with_capacity(chunk.len());
            let mut c12 = Vec::with_capacity(chunk.len());
            let mut c13 = Vec::with_capacity(chunk.len());
            let mut c14 = Vec::with_capacity(chunk.len());
            let mut c15 = Vec::with_capacity(chunk.len());
            let mut c16 = Vec::with_capacity(chunk.len());
            for r in chunk {
                c0.push(r.get::<_, i64>(0));
                c1.push(r.get::<_, String>(1));
                c2.push(r.get::<_, String>(2));
                c3.push(r.get::<_, i64>(3));
                c4.push(r.get::<_, i64>(4));
                c5.push(r.get::<_, i64>(5));
                c6.push(r.get::<_, String>(6));
                c7.push(r.get::<_, String>(7));
                c8.push(r.get::<_, String>(8));
                c9.push(r.get::<_, String>(9));
                c10.push(r.get::<_, bool>(10));
                c11.push(r.get::<_, String>(11));
                c12.push(r.get::<_, String>(12));
                c13.push(r.get::<_, String>(13));
                c14.push(r.get::<_, String>(14));
                c15.push(r.get::<_, Option<String>>(15));
                c16.push(r.get::<_, String>(16));
            }
            sink_admin
                .execute(
                    &sql,
                    &[
                        &c0, &c1, &c2, &c3, &c4, &c5, &c6, &c7, &c8, &c9, &c10, &c11, &c12, &c13,
                        &c14, &c15, &c16,
                    ],
                )
                .await?;
        }
    }
    store.tx(|tx| {
        let mut stmt = tx.prepare_cached("INSERT INTO snap (id, row_text) VALUES (?1, ?2)")?;
        for (id, text) in &rows {
            stmt.execute((id, text))?;
        }
        Ok(())
    })?;
    Ok(())
}

async fn snapshot_diff_cycle(
    store: &mut Store,
    src: &Client,
    dst: &mut Client,
) -> Result<(f64, u64)> {
    let t0 = Instant::now();
    let current_rows = read_bench_table_rows(src, ORDERS_BENCH_TABLE).await?;
    let prior: BTreeMap<i64, String> = store.tx(|tx| {
        let mut stmt = tx.prepare("SELECT id, row_text FROM snap")?;
        let iter = stmt.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))?;
        let mut map = BTreeMap::new();
        for item in iter {
            let (id, val) = item?;
            map.insert(id, val);
        }
        Ok(map)
    })?;

    let mut changed_ids: Vec<i64> = Vec::new();
    let mut changed_texts: Vec<(i64, String)> = Vec::new();
    for (id, val) in current_rows {
        if prior.get(&id) != Some(&val) {
            changed_ids.push(id);
            changed_texts.push((id, val));
        }
    }

    let mut sink_writes = 0u64;
    if !changed_ids.is_empty() {
        let full_changed = src
            .query(
                &format!("{BENCH_CANON_ROW_SQL}{ORDERS_BENCH_TABLE} WHERE id = ANY($1::bigint[]) ORDER BY id"),
                &[&changed_ids],
            )
            .await?;
        for tbl in ["replica.orders_bench", REPORTING_BENCH_TABLE] {
            let sql = format!(
                "INSERT INTO {tbl} (
                    id, order_uuid, customer_id, merchant_id, revision, item_count,
                    status, currency, total_amount, tax_amount, is_priority, order_date,
                    created_at, updated_at, customer_email, shipping_address, metadata
                ) VALUES (
                    $1, $2::text::uuid, $3::text::uuid, $4, $5, $6,
                    $7, $8, $9::text::numeric(12,2), $10::text::numeric(12,2), $11, $12::text::date,
                    $13::text::timestamptz, $14::text::timestamptz, $15, $16, $17::text::jsonb
                )
                ON CONFLICT (id) DO UPDATE SET
                    order_uuid = EXCLUDED.order_uuid,
                    customer_id = EXCLUDED.customer_id,
                    merchant_id = EXCLUDED.merchant_id,
                    revision = EXCLUDED.revision,
                    item_count = EXCLUDED.item_count,
                    status = EXCLUDED.status,
                    currency = EXCLUDED.currency,
                    total_amount = EXCLUDED.total_amount,
                    tax_amount = EXCLUDED.tax_amount,
                    is_priority = EXCLUDED.is_priority,
                    order_date = EXCLUDED.order_date,
                    created_at = EXCLUDED.created_at,
                    updated_at = EXCLUDED.updated_at,
                    customer_email = EXCLUDED.customer_email,
                    shipping_address = EXCLUDED.shipping_address,
                    metadata = EXCLUDED.metadata"
            );
            let tx = dst.transaction().await?;
            for r in &full_changed {
                let c0: i64 = r.get(0);
                let c1: String = r.get(1);
                let c2: String = r.get(2);
                let c3: i64 = r.get(3);
                let c4: i64 = r.get(4);
                let c5: i64 = r.get(5);
                let c6: String = r.get(6);
                let c7: String = r.get(7);
                let c8: String = r.get(8);
                let c9: String = r.get(9);
                let c10: bool = r.get(10);
                let c11: String = r.get(11);
                let c12: String = r.get(12);
                let c13: String = r.get(13);
                let c14: String = r.get(14);
                let c15: Option<String> = r.get(15);
                let c16: String = r.get(16);
                tx.execute(
                    &sql,
                    &[
                        &c0, &c1, &c2, &c3, &c4, &c5, &c6, &c7, &c8, &c9, &c10, &c11, &c12, &c13,
                        &c14, &c15, &c16,
                    ],
                )
                .await?;
                sink_writes += 1;
            }
            tx.commit().await?;
        }
        store.tx(|tx| {
            let mut stmt = tx.prepare_cached(
                "INSERT INTO snap (id, row_text) VALUES (?1, ?2)
                 ON CONFLICT(id) DO UPDATE SET row_text = excluded.row_text",
            )?;
            for (id, text) in &changed_texts {
                stmt.execute((id, text))?;
            }
            Ok(())
        })?;
    }
    Ok((t0.elapsed().as_secs_f64() * 1000.0, sink_writes))
}

async fn inject_silent_sink_drift(sink_admin: &Client) -> Result<()> {
    sink_admin
        .batch_execute(
            "UPDATE replica.orders_bench SET total_amount = -1.00 WHERE id BETWEEN 1 AND 40;
             UPDATE replica.orders_bench SET status = 'corrupted_drift' WHERE id BETWEEN 41 AND 70;
             UPDATE replica.orders_bench SET metadata = jsonb_set(metadata, '{risk_score}', '9999'::jsonb) WHERE id BETWEEN 71 AND 100;
             INSERT INTO replica.orders_bench (
                 id, order_uuid, customer_id, merchant_id, revision, item_count,
                 status, currency, total_amount, tax_amount, is_priority, order_date,
                 created_at, updated_at, customer_email, shipping_address, metadata
             )
             SELECT
                 200000 + g,
                 md5('orphan:' || g)::uuid,
                 md5('orphan-cust:' || g)::uuid,
                 999,
                 1::bigint,
                 1::bigint,
                 'orphan',
                 'USD',
                 -99.00,
                 0.00,
                 false,
                 DATE '2026-05-01',
                 TIMESTAMPTZ '2026-05-01 00:00:00+00',
                 TIMESTAMPTZ '2026-05-01 00:00:00+00',
                 'orphan-' || g || chr(64) || 'shop.test',
                 NULL,
                 '{\"orphan\":true}'::jsonb
             FROM generate_series(1, 20) AS g;",
        )
        .await?;
    Ok(())
}

async fn bench_exp3_audit_and_cbw_refresh(
    root: &Path,
    pg: &Client,
    sink_admin: &Client,
    sink_pg: &Client,
) -> Result<Value> {
    let total_rows = 100_000i64;
    let schema_summary = setup_pg_bench_tables(pg, sink_admin, total_rows).await?;
    create_pg_bench_table(sink_admin, "replica.orders_bench", ORDERS_BENCH_COLS_DDL).await?;

    let orders_route = Route {
        id: "orders".into(),
        target: "replica.orders_bench".into(),
        deletes: Deletes::Mirror,
        removal_limit: None,
        max_deletes_per_pass: Some(500),
        ..mirror("orders")
    };
    let report_route = Route {
        id: "report".into(),
        target: REPORTING_BENCH_TABLE.into(),
        deletes: Deletes::Mirror,
        removal_limit: None,
        max_deletes_per_pass: Some(500),
        ..mirror("report")
    };

    let v2_dir = root.join("v2");
    let cfg = orders_bench_cfg(
        &v2_dir,
        vec![orders_route, report_route],
        1024,
        500,
        256_000_000,
        60_000,
        Some(500),
    );
    let rt = start_hub(cfg, true).await?;
    sync_until_pg_counts(
        &rt,
        sink_pg,
        &[
            ("replica.orders_bench", total_rows),
            (REPORTING_BENCH_TABLE, total_rows),
        ],
    )
    .await?;
    let v2_live_store_bytes = store_bytes(&v2_dir);

    // Scenario A (v2): 3 quiet unchanged passes across 100,000 rows.
    let v2_a_samples = measure_unchanged_passes(&rt, &["orders", "report"], 3).await?;
    let v2_a_ms = median_f64(&v2_a_samples).ok_or("missing median v2 scenario A")?;

    let server = tokio::spawn(control::serve(rt));
    wait_control_ready(&v2_dir).await?;

    // Scenario B (v2): 2-key 5-column update while steady across 2 PostgreSQL sinks on pg-sink.
    let pre_b = status_call(&v2_dir).await?;
    let base_o_b = find_route(&pre_b, "orders")?.visible_items;
    let base_r_b = find_route(&pre_b, "report")?.visible_items;
    let upd_stmt = pg.prepare(ORDERS_BENCH_UPDATE_SQL).await?;
    pg.execute(
        &upd_stmt,
        &[&88_001i64, &"880.01", &"shipped", &2i64, &42i64, &10_005i64],
    )
    .await?;
    pg.execute(
        &upd_stmt,
        &[
            &88_002i64,
            &"880.02",
            &"delivered",
            &3i64,
            &43i64,
            &10_010i64,
        ],
    )
    .await?;
    let dst_pg = pg_connect("PG_TARGET_URL").await?;
    let tv2_b = Instant::now();
    require_hint_sent(
        &v2_dir,
        ORDERS_BENCH_TABLE,
        &["10005".into(), "10010".into()],
    )?;
    let dl = Instant::now() + Duration::from_secs(10);
    let mut v2_b_ok = false;
    while Instant::now() < dl {
        let o1: Option<i64> = dst_pg
            .query_opt(
                "SELECT revision FROM replica.orders_bench WHERE id=10005",
                &[],
            )
            .await?
            .map(|r| r.get(0));
        let o2: Option<i64> = dst_pg
            .query_opt(
                "SELECT revision FROM replica.orders_bench WHERE id=10010",
                &[],
            )
            .await?
            .map(|r| r.get(0));
        let r1: Option<i64> = dst_pg
            .query_opt(
                "SELECT revision FROM replica.reporting_bench WHERE id=10005",
                &[],
            )
            .await?
            .map(|r| r.get(0));
        let r2: Option<i64> = dst_pg
            .query_opt(
                "SELECT revision FROM replica.reporting_bench WHERE id=10010",
                &[],
            )
            .await?
            .map(|r| r.get(0));
        if o1 == Some(88_001) && o2 == Some(88_002) && r1 == Some(88_001) && r2 == Some(88_002) {
            v2_b_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_micros(250)).await;
    }
    let v2_b_ms = tv2_b.elapsed().as_secs_f64() * 1000.0;
    require(v2_b_ok, "v2 hinted 2-key update timeout")?;
    let post_b =
        wait_sock_routes_drained(&v2_dir, &["orders", "report"], Duration::from_secs(10)).await?;
    let v2_b_writes = (find_route(&post_b, "orders")?.visible_items - base_o_b)
        + (find_route(&post_b, "report")?.visible_items - base_r_b);
    let (v2_b_o, v2_b_r, _) = sinks_agree_exact_bench(pg, sink_pg, total_rows).await?;

    // Scenario C (v2): mixed 100 corrupted rows (decimal, text, JSONB) + 20 orphans on replica.orders_bench.
    inject_silent_sink_drift(sink_admin).await?;
    let pre_c = status_call(&v2_dir).await?;
    let o_vis_before_audit = find_route(&pre_c, "orders")?.visible_items;
    let r_vis_before_audit = find_route(&pre_c, "report")?.visible_items;
    let o_drift_before = find_route(&pre_c, "orders")?.confirmed_drift_items;

    let t_audit = Instant::now();
    let audit_before = audit_call(
        &v2_dir,
        ORDERS_BENCH_TABLE,
        &["orders", "report"],
        Scope::all(),
    )
    .await?;
    let audit_ms = t_audit.elapsed().as_secs_f64() * 1000.0;
    let post_audit_st = status_call(&v2_dir).await?;
    let audit_writes = (find_route(&post_audit_st, "orders")?.visible_items - o_vis_before_audit)
        + (find_route(&post_audit_st, "report")?.visible_items - r_vis_before_audit);
    require(audit_writes == 0, "read-only audit emitted sink writes")?;
    let aud_o = audit_before
        .routes
        .iter()
        .find(|r| r.route == "orders")
        .ok_or("missing orders audit")?;
    let aud_r = audit_before
        .routes
        .iter()
        .find(|r| r.route == "report")
        .ok_or("missing report audit")?;
    require(
        aud_o.mismatched == 100 && aud_o.extra_at_sink == 20 && aud_o.missing_at_sink == 0,
        "audit did not detect exact 100 mismatched + 20 extra on replica.orders_bench",
    )?;
    require(
        aud_r.mismatched == 0 && aud_r.extra_at_sink == 0 && aud_r.missing_at_sink == 0,
        "audit reported unexpected drift on healthy replica.reporting_bench",
    )?;
    let still_corrupt: i64 = sink_pg
        .query_one(
            "SELECT count(*)::bigint FROM replica.orders_bench
             WHERE (id BETWEEN 1 AND 40 AND total_amount = -1.00)
                OR (id BETWEEN 41 AND 70 AND status = 'corrupted_drift')
                OR (id BETWEEN 71 AND 100 AND (metadata->>'risk_score')::int = 9999)",
            &[],
        )
        .await?
        .get(0);
    let still_orphan: i64 = sink_pg
        .query_one(
            "SELECT count(*)::bigint FROM replica.orders_bench WHERE id > 200000",
            &[],
        )
        .await?
        .get(0);
    require(
        still_corrupt == 100 && still_orphan == 20,
        "audit unexpectedly mutated replica.orders_bench",
    )?;

    // Repair via compare-before-write Refresh --whole-table.
    let t_ref = Instant::now();
    let refresh_resp = control::control_call(
        &v2_dir,
        ControlRequest::Refresh {
            request: Request {
                id: "heal_100k".into(),
                table: ORDERS_BENCH_TABLE.into(),
                routes: ["orders", "report"]
                    .iter()
                    .map(|s| (*s).to_owned())
                    .collect(),
                scope: Scope::all(),
                exact_keys: None,
            },
        },
    )
    .await?;
    if let ControlResponse::Err { message, .. } = refresh_resp {
        return Err(format!("v2 whole-table refresh failed: {message}").into());
    }
    let wait_resp = control::control_call(
        &v2_dir,
        ControlRequest::WaitJob {
            id: "heal_100k".into(),
            timeout_ms: 120_000,
        },
    )
    .await?;
    if let ControlResponse::Err { message, .. } = wait_resp {
        return Err(format!("v2 wait_job failed: {message}").into());
    }
    let refresh_ms = t_ref.elapsed().as_secs_f64() * 1000.0;
    let post_ref_st =
        wait_sock_routes_drained(&v2_dir, &["orders", "report"], Duration::from_secs(30)).await?;
    let orders_writes = find_route(&post_ref_st, "orders")?.visible_items - o_vis_before_audit;
    let report_writes = find_route(&post_ref_st, "report")?.visible_items - r_vis_before_audit;
    let total_writes = orders_writes + report_writes;
    let confirmed_drift_delta =
        find_route(&post_ref_st, "orders")?.confirmed_drift_items - o_drift_before;
    let (v2_c_o, v2_c_r, _) = sinks_agree_exact_bench(pg, sink_pg, total_rows).await?;
    require(
        v2_c_o && v2_c_r,
        "CBW Refresh did not restore exact 17-col agreement across both 100k sinks",
    )?;

    let audit_after = audit_call(
        &v2_dir,
        ORDERS_BENCH_TABLE,
        &["orders", "report"],
        Scope::all(),
    )
    .await?;
    for r in &audit_after.routes {
        require(
            r.mismatched == 0 && r.missing_at_sink == 0 && r.extra_at_sink == 0,
            "post-refresh audit reported residual drift",
        )?;
    }
    shutdown_control(&v2_dir, server).await;
    let v2_post_shutdown_store_bytes = store_bytes(&v2_dir);

    // Durable SQLite 17-column Snapshot-Diff baseline on the exact same 100,000 rows.
    let snap_dir = root.join("snapshot_diff");
    let snap_cfg = orders_bench_cfg(
        &snap_dir,
        vec![preserve("orders")],
        1024,
        500,
        256_000_000,
        60_000,
        None,
    );
    let mut store = Store::open(&snap_cfg, true)?;
    store.tx(|tx| {
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS snap(
                id INTEGER PRIMARY KEY,
                row_text TEXT NOT NULL
            ) WITHOUT ROWID;",
        )?;
        Ok(())
    })?;
    bootstrap_snapshot_diff_100k(&mut store, pg, sink_admin).await?;
    let snapshot_diff_live_store_bytes = store_bytes(&snap_dir);
    drop(store);
    let snapshot_diff_post_shutdown_store_bytes = store_bytes(&snap_dir);
    let mut store = Store::open(&snap_cfg, false)?;

    let (sd_boot_o, sd_boot_r, _) = sinks_agree_exact_bench(pg, sink_pg, total_rows).await?;
    require(
        sd_boot_o && sd_boot_r,
        "snapshot-diff 100k bootstrap failed agreement",
    )?;
    let src_ro = pg_connect("SOURCE_URL").await?;
    let mut dst_rw = pg_connect("PG_TARGET_URL").await?;

    let mut sd_a_samples = Vec::with_capacity(3);
    let mut sd_a_writes = 0u64;
    for _ in 0..3 {
        let (ms, w) = snapshot_diff_cycle(&mut store, &src_ro, &mut dst_rw).await?;
        sd_a_samples.push(ms);
        sd_a_writes += w;
    }
    let sd_a_ms = median_f64(&sd_a_samples).ok_or("missing median sd scenario A")?;

    pg.execute(
        &upd_stmt,
        &[&99_001i64, &"990.01", &"packed", &4i64, &52i64, &10_005i64],
    )
    .await?;
    pg.execute(
        &upd_stmt,
        &[&99_002i64, &"990.02", &"paid", &5i64, &53i64, &10_010i64],
    )
    .await?;
    let (sd_b_ms, sd_b_writes) = snapshot_diff_cycle(&mut store, &src_ro, &mut dst_rw).await?;
    let (sd_b_o, sd_b_r, _) = sinks_agree_exact_bench(pg, sink_pg, total_rows).await?;

    inject_silent_sink_drift(sink_admin).await?;
    let (sd_c_ms, sd_c_writes) = snapshot_diff_cycle(&mut store, &src_ro, &mut dst_rw).await?;
    let (sd_c_o, sd_c_r, sd_anomalies_remaining) =
        sinks_agree_exact_bench(pg, sink_pg, total_rows).await?;
    require(
        sd_c_writes == 0 && !sd_c_o && sd_c_r && sd_anomalies_remaining == 120,
        "snapshot-diff unexpectedly detected or repaired silent sink drift",
    )?;
    drop(store);
    drop_pg_bench_tables(pg, sink_admin).await;
    let _ = sink_admin
        .batch_execute("DROP TABLE IF EXISTS replica.orders_bench;")
        .await;

    Ok(json!({
        "bench": "exp3_audit_and_cbw_refresh_vs_snapshot_diff",
        "schema_summary": schema_summary,
        "rows": total_rows,
        "sinks": 2,
        "page_rows": 1024,
        "read_calls_per_second": 500,
        "bytes_per_second": 256_000_000,
        "store_footprint": {
            "v2_live_store_bytes": v2_live_store_bytes,
            "v2_post_shutdown_store_bytes": v2_post_shutdown_store_bytes,
            "v2_bytes_per_row": v2_post_shutdown_store_bytes as f64 / total_rows as f64,
            "snapshot_diff_live_store_bytes": snapshot_diff_live_store_bytes,
            "snapshot_diff_post_shutdown_store_bytes": snapshot_diff_post_shutdown_store_bytes,
            "snapshot_diff_bytes_per_row": snapshot_diff_post_shutdown_store_bytes as f64 / total_rows as f64,
            "footprint_ratio_snap_over_v2": snapshot_diff_post_shutdown_store_bytes as f64 / v2_post_shutdown_store_bytes.max(1) as f64,
        },
        "scenario_a_quiet_unchanged": {
            "v2": {"elapsed_ms": v2_a_ms, "median_ms": v2_a_ms, "samples_ms": v2_a_samples, "sink_writes": 0},
            "durable_snapshot_diff": {"elapsed_ms": sd_a_ms, "median_ms": sd_a_ms, "samples_ms": sd_a_samples, "sink_writes": sd_a_writes},
        },
        "scenario_b_two_key_update": {
            "v2_hinted": {
                "elapsed_ms": v2_b_ms,
                "sink_writes": v2_b_writes,
                "agreement": v2_b_o && v2_b_r,
            },
            "durable_snapshot_diff": {
                "elapsed_ms": sd_b_ms,
                "sink_writes": sd_b_writes,
                "agreement": sd_b_o && sd_b_r,
            },
        },
        "scenario_c_silent_sink_drift": {
            "corrupted_rows": 100,
            "corrupt_breakdown": {"total_amount": 40, "status": 30, "metadata_jsonb": 30},
            "orphan_rows": 20,
            "drift_rate_pct": 0.12,
            "audit_before_repair": {
                "elapsed_ms": audit_ms,
                "sink_writes": audit_writes,
                "orders_mismatched": aud_o.mismatched,
                "orders_extra_at_sink": aud_o.extra_at_sink,
                "orders_missing_at_sink": aud_o.missing_at_sink,
                "report_mismatched": aud_r.mismatched,
            },
            "durable_snapshot_diff": {
                "elapsed_ms": sd_c_ms,
                "sink_writes": sd_c_writes,
                "agreement_restored": sd_c_o && sd_c_r,
                "anomalies_remaining": sd_anomalies_remaining,
            },
            "v2_cbw_refresh_whole_table": {
                "refresh_ms": refresh_ms,
                "confirmed_drift_items_delta": confirmed_drift_delta,
                "orders_sink_writes": orders_writes,
                "report_sink_writes": report_writes,
                "total_sink_writes": total_writes,
                "blind_rewrite_ratio_sink1": total_rows as f64 / orders_writes.max(1) as f64,
                "blind_rewrite_ratio_both_sinks": (total_rows * 2) as f64 / total_writes.max(1) as f64,
                "agreement_restored": v2_c_o && v2_c_r,
            },
            "audit_after_repair": audit_after,
        }
    }))
}

// ============================================================================
// Exp 4: Rate-Limited SaaS HTTP API (429 Retry-After), 2-Pass Delete, & BPS Guard
// ============================================================================

struct MockSaasState {
    rows: BTreeMap<i64, (i64, String, String)>,
    pending_429_after: BTreeSet<i64>,
    sent_429_at: BTreeMap<i64, Instant>,
    retry_gaps_ms: Vec<u64>,
    rate_limited_count: u64,
    page_requests: u64,
    lookup_requests: u64,
    total_requests: u64,
}

struct BenchAdapters {
    live: LiveAdapters,
    saas_url: String,
}

impl AdapterFactory for BenchAdapters {
    fn open_source<'life0, 'life1, 'life2, 'life3, 'async_trait>(
        &'life0 self,
        cfg: &'life1 SourceConfig,
        table: &'life2 Table,
        hub: &'life3 Hub,
    ) -> Pin<Box<dyn Future<Output = zerocdc::Result<Box<dyn Source>>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        'life3: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            match cfg.kind {
                Engine::Http => zerocdc::http::source(cfg, table, hub, &self.saas_url).await,
                _ => self.live.open_source(cfg, table, hub).await,
            }
        })
    }

    fn open_target<'life0, 'life1, 'life2, 'async_trait>(
        &'life0 self,
        route: &'life1 Route,
        table: &'life2 Table,
    ) -> Pin<Box<dyn Future<Output = zerocdc::Result<Box<dyn Target>>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move { self.live.open_target(route, table).await })
    }
}

fn parse_query_params(query: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            out.insert(k.to_owned(), v.to_owned());
        }
    }
    out
}

async fn write_http_response(
    sock: &mut TcpStream,
    status: &str,
    extra_headers: &str,
    body: &[u8],
) -> std::io::Result<()> {
    let head = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n{extra_headers}\r\n",
        body.len()
    );
    sock.write_all(head.as_bytes()).await?;
    sock.write_all(body).await?;
    sock.flush().await
}

async fn handle_mock_saas_conn(mut sock: TcpStream, state: Arc<Mutex<MockSaasState>>) {
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 2048];
    let header_end = loop {
        match sock.read(&mut tmp).await {
            Ok(0) | Err(_) => return,
            Ok(n) => {
                if let Some(chunk) = tmp.get(..n) {
                    buf.extend_from_slice(chunk);
                }
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    break pos + 4;
                }
                if buf.len() > 65_536 {
                    return;
                }
            }
        }
    };
    let (method, target, content_len) = {
        let head_bytes = buf.get(..header_end).unwrap_or(&[]);
        let head_text = String::from_utf8_lossy(head_bytes);
        let mut lines = head_text.lines();
        let req_line = lines.next().unwrap_or("");
        let mut req_parts = req_line.split_whitespace();
        let method = req_parts.next().unwrap_or("").to_owned();
        let target = req_parts.next().unwrap_or("").to_owned();
        let mut content_len = 0usize;
        for line in lines {
            if let Some((k, v)) = line.split_once(':')
                && k.trim().eq_ignore_ascii_case("content-length")
            {
                content_len = v.trim().parse::<usize>().unwrap_or(0);
            }
        }
        (method, target, content_len)
    };
    let already_body = buf.len().saturating_sub(header_end);
    if content_len > already_body && content_len <= 1_048_576 {
        let need = content_len - already_body;
        let mut extra = vec![0u8; need];
        if sock.read_exact(&mut extra).await.is_err() {
            return;
        }
        buf.extend_from_slice(&extra);
    }
    let body_slice = buf.get(header_end..).unwrap_or(&[]);
    let (path, query) = match target.split_once('?') {
        Some((p, q)) => (p, q),
        None => (target.as_str(), ""),
    };
    let params = parse_query_params(query);

    let (status, extra_hdrs, resp_val) = {
        let mut st = state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        st.total_requests += 1;
        match (method.as_str(), path) {
            ("GET", "/saas.merchants/meta") => (
                "200 OK",
                "",
                json!({
                    "lineage": "mock-saas-v1",
                    "key": "id",
                    "columns": { "amount": "int", "day": "date", "status": "text" },
                    "snapshot_atomic_lookup": false,
                    "max_page_rows": 512,
                    "est_rows": st.rows.len(),
                    "rel_bytes": st.rows.len() * 64,
                }),
            ),
            ("GET", "/saas.merchants/upper") => {
                let after = params.get("after").and_then(|s| s.parse::<i64>().ok());
                let high = params.get("high").and_then(|s| s.parse::<i64>().ok());
                let upper = st
                    .rows
                    .keys()
                    .copied()
                    .rev()
                    .find(|k| after.is_none_or(|a| *k > a) && high.is_none_or(|h| *k <= h));
                (
                    "200 OK",
                    "",
                    json!({"lineage": "mock-saas-v1", "upper": upper}),
                )
            }
            ("GET", "/saas.merchants/page") => {
                st.page_requests += 1;
                let after = params.get("after").and_then(|s| s.parse::<i64>().ok());
                let high = params.get("high").and_then(|s| s.parse::<i64>().ok());
                let limit = params
                    .get("limit")
                    .and_then(|s| s.parse::<usize>().ok())
                    .unwrap_or(200)
                    .min(512);
                if let Some(a) = after {
                    if st.pending_429_after.remove(&a) {
                        st.rate_limited_count += 1;
                        st.sent_429_at.insert(a, Instant::now());
                        (
                            "429 Too Many Requests",
                            "Retry-After: 1\r\n",
                            json!({"error": "rate_limited"}),
                        )
                    } else {
                        if let Some(sent_at) = st.sent_429_at.remove(&a) {
                            st.retry_gaps_ms.push(sent_at.elapsed().as_millis() as u64);
                        }
                        let rows: Vec<Value> = st
                            .rows
                            .iter()
                            .filter(|&(&k, _)| {
                                k > a && high.is_none_or(|h| k <= h)
                            })
                            .take(limit)
                            .map(|(&k, (amt, day, status))| {
                                json!({"id": k, "amount": amt, "day": day, "status": status})
                            })
                            .collect();
                        (
                            "200 OK",
                            "",
                            json!({"lineage": "mock-saas-v1", "complete": true, "rows": rows}),
                        )
                    }
                } else {
                    let rows: Vec<Value> = st
                        .rows
                        .iter()
                        .filter(|&(&k, _)| high.is_none_or(|h| k <= h))
                        .take(limit)
                        .map(|(&k, (amt, day, status))| {
                            json!({"id": k, "amount": amt, "day": day, "status": status})
                        })
                        .collect();
                    (
                        "200 OK",
                        "",
                        json!({"lineage": "mock-saas-v1", "complete": true, "rows": rows}),
                    )
                }
            }
            ("POST", "/saas.merchants/lookup") => {
                st.lookup_requests += 1;
                let parsed: Value = serde_json::from_slice(body_slice).unwrap_or(Value::Null);
                let keys: Vec<i64> = parsed
                    .get("keys")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_i64)
                    .collect();
                let rows: Vec<Value> = keys
                    .into_iter()
                    .filter_map(|k| {
                        st.rows
                            .get(&k)
                            .map(|(amt, day, status)| json!({"id": k, "amount": amt, "day": day, "status": status}))
                    })
                    .collect();
                (
                    "200 OK",
                    "",
                    json!({
                        "lineage": "mock-saas-v1",
                        "snapshot_atomic": false,
                        "complete": true,
                        "nonempty": !st.rows.is_empty(),
                        "rows": rows,
                    }),
                )
            }
            _ => ("404 Not Found", "", json!({"error": "not_found"})),
        }
    };
    let encoded = serde_json::to_vec(&resp_val).unwrap_or_default();
    let _ = write_http_response(&mut sock, status, extra_hdrs, &encoded).await;
}

async fn bench_exp4_saas_http_429_and_blast_radius(
    root: &Path,
    sink_admin: &Client,
    sink_pg: &Client,
) -> Result<Value> {
    sink_admin
        .batch_execute("TRUNCATE TABLE replica.orders;")
        .await?;
    let mut rows = BTreeMap::new();
    for id in 1..=10_000i64 {
        rows.insert(id, (id * 10, "2026-05-01".to_owned(), "active".to_owned()));
    }
    let state = Arc::new(Mutex::new(MockSaasState {
        rows,
        // With page_rows=200 and keys 1..=10000, page 10 starts after=1800 and page 30 after=5800.
        pending_429_after: BTreeSet::from([1800i64, 5800i64]),
        sent_429_at: BTreeMap::new(),
        retry_gaps_ms: Vec::new(),
        rate_limited_count: 0,
        page_requests: 0,
        lookup_requests: 0,
        total_requests: 0,
    }));
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let saas_url = format!("http://{addr}");
    let srv_state = Arc::clone(&state);
    let mock_task = tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            let st = Arc::clone(&srv_state);
            tokio::spawn(handle_mock_saas_conn(sock, st));
        }
    });

    let cfg = Config {
        source: SourceConfig {
            kind: Engine::Http,
            url_env: "MOCK_SAAS_URL".into(),
            allow_replica: false,
            ca_cert: None,
            allow_insecure: false,
        },
        hub: Hub {
            state_dir: root.join("saas_http"),
            page_rows: 200,
            max_jobs: 4,
            read_calls_per_second: 500,
            bytes_per_second: 64_000_000,
            interval_ms: 60_000,
            ..Hub::default()
        },
        tables: vec![Table {
            name: "saas.merchants".into(),
            key: "id".into(),
            key_kind: KeyKind::Int,
            columns: [
                ("amount".into(), Field::Int),
                ("day".into(), Field::Date),
                ("status".into(), Field::Text),
            ]
            .into(),
            read_calls_per_second: None,
            bytes_per_second: None,
            routes: vec![Route {
                id: "saas_mirror".into(),
                sink: Sink::Postgres,
                url_env: "PG_TARGET_URL".into(),
                target: "replica.orders".into(),
                deletes: Deletes::Mirror,
                removal_limit: None,
                max_deletes_per_pass: None,
                max_delete_bps: Some(500),
                allow_empty: false,
                columns: None,
                pending_keys: Some(2048),
                flush_every_ms: None,
                force_refresh_every: None,
                readback: None,
                readback_hold_after: None,
                ca_cert: None,
                allow_insecure: false,
            }],
        }],
    };
    let factory = Arc::new(BenchAdapters {
        live: LiveAdapters,
        saas_url,
    });
    let rt = HubRuntime::start(cfg, true, factory).await?;

    // Phase 1: Paced bootstrap surviving two deterministic 429 Retry-After: 1 responses.
    let t_p1 = Instant::now();
    let _ = pass(&rt).await?;
    wait_pg_table_count(sink_pg, "replica.orders", 10_000, Duration::from_secs(30)).await?;
    wait_rt_routes_drained(&rt, &["saas_mirror"], Duration::from_secs(10)).await?;
    let p1_ms = t_p1.elapsed().as_secs_f64() * 1000.0;
    let (p1_429_count, p1_retry_gaps, p1_pages) = {
        let st = state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        (
            st.rate_limited_count,
            st.retry_gaps_ms.clone(),
            st.page_requests,
        )
    };
    require(
        p1_429_count == 2,
        "expected exactly 2 injected 429 responses",
    )?;
    require(
        p1_retry_gaps.len() == 2 && p1_retry_gaps.iter().all(|&g| g >= 900),
        "429 Retry-After: 1 was not honored",
    )?;
    let p1_pg_count = pg_count(sink_pg, "replica.orders").await?;

    // Phase 2: 2-pass non-atomic delete confirmation (remove 10 merchants: 9991..=10000).
    {
        let mut st = state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for id in 9991..=10_000i64 {
            st.rows.remove(&id);
        }
    }
    let _ = pass(&rt).await?;
    wait_rt_routes_drained(&rt, &["saas_mirror"], Duration::from_secs(10)).await?;
    let p2_pass1_pg_count = pg_count(sink_pg, "replica.orders").await?;
    let p2_pass1_pending_dels = find_route(&rt.status().await?, "saas_mirror")?.pending_deletions;
    require(
        p2_pass1_pg_count == 10_000 && p2_pass1_pending_dels == 0,
        "non-atomic Pass 1 dispatched premature deletions",
    )?;

    let _ = pass(&rt).await?;
    wait_pg_table_count(sink_pg, "replica.orders", 9_990, Duration::from_secs(10)).await?;
    wait_rt_routes_drained(&rt, &["saas_mirror"], Duration::from_secs(10)).await?;
    let p2_pass2_pg_count = pg_count(sink_pg, "replica.orders").await?;

    // Phase 3: Upstream mass-disappearance glitch (drop 1,500 merchants = 15% > 5% max_delete_bps).
    {
        let mut st = state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for id in 1..=1500i64 {
            st.rows.remove(&id);
        }
    }
    let _ = pass(&rt).await?;
    wait_rt_routes_drained(&rt, &["saas_mirror"], Duration::from_secs(10)).await?;
    let p3_pass1_pg_count = pg_count(sink_pg, "replica.orders").await?;
    let p3_pass1_st = find_route(&rt.status().await?, "saas_mirror")?;
    require(
        p3_pass1_pg_count == 9_990 && p3_pass1_st.held_reason.is_none(),
        "Phase 3 Pass 1 unexpectedly deleted rows or held early",
    )?;

    // Pass 2 confirms 1,500 absences across streaming 200-row pages; cumulative pass guard hits max_delete_bps (500) BeforeEffect.
    let _ = tokio::time::timeout(Duration::from_secs(60), rt.once()).await??;
    let mut held_reason: Option<String> = None;
    let mut pending_dels = 0u64;
    let hold_dl = Instant::now() + Duration::from_secs(5);
    while Instant::now() < hold_dl {
        let st = find_route(&rt.status().await?, "saas_mirror")?;
        pending_dels = st.pending_deletions;
        if st.held_reason.is_some() {
            held_reason = st.held_reason;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let p3_pass2_pg_count = pg_count(sink_pg, "replica.orders").await?;
    let deletions_applied_before_hold = 9_990i64.saturating_sub(p3_pass2_pg_count);
    let deletions_blocked = 1_500i64.saturating_sub(deletions_applied_before_hold);
    require(
        held_reason
            .as_deref()
            .is_some_and(|s| s.contains("max_delete_bps")),
        "max_delete_bps circuit breaker did not hold route",
    )?;
    let max_allowed_dels = (9_990i64 * 500) / 10_000;
    require(
        deletions_applied_before_hold <= max_allowed_dels,
        "max_delete_bps circuit breaker allowed more than floor(9990 * 500 / 10000) = 499 deletions",
    )?;
    require(
        deletions_blocked >= 1_000,
        "max_delete_bps circuit breaker failed to block at least 1,000 of 1,500 deletions",
    )?;
    let (total_reqs, lookup_reqs) = {
        let st = state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        (st.total_requests, st.lookup_requests)
    };

    rt.shutdown().await;
    mock_task.abort();
    sink_admin
        .batch_execute("TRUNCATE TABLE replica.orders;")
        .await?;

    Ok(json!({
        "bench": "exp4_saas_http_429_and_blast_radius",
        "initial_merchants": 10000,
        "page_rows": 200,
        "pages": 50,
        "snapshot_atomic_lookup": false,
        "max_delete_bps": 500,
        "flush_every_ms": 0,
        "phase1_bootstrap_429_survival": {
            "elapsed_ms": p1_ms,
            "pg_count": p1_pg_count,
            "injected_429_count": p1_429_count,
            "retry_gaps_ms": p1_retry_gaps,
            "page_requests": p1_pages,
        },
        "phase2_two_pass_delete_confirmation": {
            "merchants_removed": 10,
            "pass1_pg_count": p2_pass1_pg_count,
            "pass1_pending_deletions": p2_pass1_pending_dels,
            "pass2_pg_count": p2_pass2_pg_count,
        },
        "phase3_blast_radius_circuit_breaker": {
            "merchants_dropped": 1500,
            "drop_pct": 15.015,
            "pass1_pg_count": p3_pass1_pg_count,
            "pg_count_after_hold": p3_pass2_pg_count,
            "deletions_applied_before_hold": deletions_applied_before_hold,
            "deletions_blocked": deletions_blocked,
            "pending_deletions_held": pending_dels,
            "held_reason": held_reason,
        },
        "mock_server_totals": {
            "total_requests": total_reqs,
            "lookup_requests": lookup_reqs,
        }
    }))
}

struct ChEndpoint {
    base: reqwest::Url,
    user: String,
    pass: Option<String>,
}

const ORDERS_BENCH_TABLE: &str = "public.orders_bench";
const ORDERS_BENCH_REL: &str = "orders_bench";
const REPORTING_BENCH_TABLE: &str = "replica.reporting_bench";
const BENCH_STATUSES: [&str; 5] = ["pending", "paid", "packed", "shipped", "delivered"];
const ORDERS_BENCH_UPDATE_SQL: &str = "UPDATE public.orders_bench
    SET revision = $1::bigint,
        total_amount = $2::text::numeric(12,2),
        updated_at = clock_timestamp(),
        status = CASE WHEN ($1::bigint % 4) = 0 THEN $3 ELSE status END,
        metadata = jsonb_set(
            jsonb_set(metadata, '{attempt}', to_jsonb($4::bigint)),
            '{risk_score}', to_jsonb($5::bigint)
        )
    WHERE id = $6";

impl ChEndpoint {
    fn from_env() -> Result<Self> {
        let url = endpoint("WAREHOUSE_URL")?;
        let parsed = reqwest::Url::parse(&url)?;
        let user = parsed.username().to_owned();
        let pass = parsed.password().map(str::to_owned);
        let mut base = parsed;
        let _ = base.set_username("");
        let _ = base.set_password(None);
        Ok(Self { base, user, pass })
    }

    async fn exec(&self, client: &reqwest::Client, sql: &str) -> Result<()> {
        let mut req = client.post(self.base.clone()).body(sql.to_owned());
        if !self.user.is_empty() {
            req = req.basic_auth(&self.user, self.pass.as_deref());
        }
        req.send().await?.error_for_status()?;
        Ok(())
    }

    async fn query_json(&self, client: &reqwest::Client, sql: &str) -> Result<Value> {
        let mut req = client.post(self.base.clone()).body(sql.to_owned());
        if !self.user.is_empty() {
            req = req.basic_auth(&self.user, self.pass.as_deref());
        }
        Ok(req.send().await?.error_for_status()?.json().await?)
    }

    async fn count_bench_current(&self, client: &reqwest::Client) -> Result<i64> {
        let body = self
            .query_json(
                client,
                "SELECT count() AS c FROM demo.orders_bench_current FORMAT JSON",
            )
            .await?;
        let raw = body
            .pointer("/data/0/c")
            .ok_or("missing ClickHouse count field")?;
        match raw {
            Value::Number(n) => n.as_i64().ok_or_else(|| "invalid ClickHouse count".into()),
            Value::String(s) => Ok(s.parse::<i64>()?),
            _ => Err("unexpected ClickHouse count type".into()),
        }
    }

    async fn query_bench_revision(
        &self,
        client: &reqwest::Client,
        key: i64,
    ) -> Result<Option<i64>> {
        // Poll the MergeTree base table via its (id, version) primary key rather than
        // aggregating all 100k rows through demo.orders_bench_current's uniqExact HAVING clause.
        let sql = format!(
            "SELECT revision, deleted FROM demo.orders_bench WHERE id = {key} ORDER BY version DESC LIMIT 1 FORMAT JSON"
        );
        let body = self.query_json(client, &sql).await?;
        let Some(row) = body.pointer("/data/0") else {
            return Ok(None);
        };
        if row.get("deleted").and_then(Value::as_bool) == Some(true) {
            return Ok(None);
        }
        let Some(raw) = row.get("revision") else {
            return Ok(None);
        };
        match raw {
            Value::Null => Ok(None),
            Value::Number(n) => Ok(n.as_i64()),
            Value::String(s) => Ok(Some(s.parse::<i64>()?)),
            _ => Err("unexpected ClickHouse revision type".into()),
        }
    }
}

async fn ch_wait_count(
    client: &reqwest::Client,
    ch: &ChEndpoint,
    expected: i64,
    limit: Duration,
) -> Result<()> {
    let dl = Instant::now() + limit;
    loop {
        let got = ch.count_bench_current(client).await?;
        if got == expected {
            return Ok(());
        }
        if Instant::now() >= dl {
            return Err(format!(
                "demo.orders_bench_current count stayed {got}, expected {expected}"
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn create_os_bench_index(client: &reqwest::Client, idx_url: &str) -> Result<()> {
    let _ = client.delete(idx_url).send().await;
    client
        .put(idx_url)
        .json(&json!({
            "settings": {"number_of_shards": 1, "number_of_replicas": 0},
            "mappings": {
                "dynamic": "strict",
                "properties": {
                    "id": {"type": "long", "coerce": false},
                    "order_uuid": {"type": "keyword"},
                    "customer_id": {"type": "keyword"},
                    "merchant_id": {"type": "long", "coerce": false},
                    "revision": {"type": "long", "coerce": false},
                    "item_count": {"type": "long", "coerce": false},
                    "status": {"type": "keyword"},
                    "currency": {"type": "keyword"},
                    "total_amount": {"type": "keyword"},
                    "tax_amount": {"type": "keyword"},
                    "is_priority": {"type": "boolean"},
                    "order_date": {"type": "date", "format": "strict_date"},
                    "created_at": {"type": "date", "format": "strict_date_optional_time_nanos"},
                    "updated_at": {"type": "date", "format": "strict_date_optional_time_nanos"},
                    "customer_email": {"type": "keyword"},
                    "shipping_address": {
                        "type": "text",
                        "fields": {"raw": {"type": "keyword", "ignore_above": 256}}
                    },
                    "metadata": {"type": "keyword"}
                }
            }
        }))
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}

async fn setup_ch_bench_tables(client: &reqwest::Client, ch: &ChEndpoint) -> Result<()> {
    ch.exec(client, "DROP VIEW IF EXISTS demo.orders_bench_current")
        .await?;
    ch.exec(client, "DROP TABLE IF EXISTS demo.orders_bench")
        .await?;
    ch.exec(
        client,
        "CREATE TABLE demo.orders_bench (
            id Int64,
            order_uuid Nullable(UUID),
            customer_id Nullable(UUID),
            merchant_id Nullable(Int64),
            revision Nullable(Int64),
            item_count Nullable(Int64),
            status Nullable(String),
            currency Nullable(String),
            total_amount Nullable(String),
            tax_amount Nullable(String),
            is_priority Nullable(Bool),
            order_date Nullable(Date32),
            created_at Nullable(DateTime64(6, 'UTC')),
            updated_at Nullable(DateTime64(6, 'UTC')),
            customer_email Nullable(String),
            shipping_address Nullable(String),
            metadata Nullable(String),
            version Int64,
            deleted Bool,
            CONSTRAINT positive_version CHECK version > 0
        ) ENGINE = MergeTree ORDER BY (id, version)",
    )
    .await?;
    ch.exec(
        client,
        "CREATE VIEW demo.orders_bench_current AS
        SELECT id,
               winner.1 AS order_uuid,
               winner.2 AS customer_id,
               winner.3 AS merchant_id,
               winner.4 AS revision,
               winner.5 AS item_count,
               winner.6 AS status,
               winner.7 AS currency,
               winner.8 AS total_amount,
               winner.9 AS tax_amount,
               winner.10 AS is_priority,
               winner.11 AS order_date,
               winner.12 AS created_at,
               winner.13 AS updated_at,
               winner.14 AS customer_email,
               winner.15 AS shipping_address,
               winner.16 AS metadata,
               latest AS version
        FROM (
            SELECT id,
                   argMax(tuple(order_uuid, customer_id, merchant_id, revision, item_count, status, currency, total_amount, tax_amount, is_priority, order_date, created_at, updated_at, customer_email, shipping_address, metadata, deleted), version) AS winner,
                   max(version) AS latest
            FROM demo.orders_bench
            GROUP BY id
            HAVING throwIf(uniqExact(tuple(version, order_uuid, customer_id, merchant_id, revision, item_count, status, currency, total_amount, tax_amount, is_priority, order_date, created_at, updated_at, customer_email, shipping_address, metadata, deleted)) != uniqExact(version)) = 0
        )
        WHERE NOT winner.17",
    )
    .await?;
    Ok(())
}

async fn drop_ch_bench_tables(client: &reqwest::Client, ch: &ChEndpoint) {
    let _ = ch
        .exec(client, "DROP VIEW IF EXISTS demo.orders_bench_current")
        .await;
    let _ = ch
        .exec(client, "DROP TABLE IF EXISTS demo.orders_bench")
        .await;
}

async fn setup_pg_bench_tables(pg: &Client, sink_admin: &Client, rows: i64) -> Result<Value> {
    let cols_ddl = "id BIGINT PRIMARY KEY,
        order_uuid UUID NOT NULL,
        customer_id UUID NOT NULL,
        merchant_id BIGINT NOT NULL,
        revision BIGINT NOT NULL,
        item_count BIGINT NOT NULL,
        status TEXT NOT NULL,
        currency TEXT NOT NULL,
        total_amount NUMERIC(12,2) NOT NULL,
        tax_amount NUMERIC(12,2) NOT NULL,
        is_priority BOOLEAN NOT NULL,
        order_date DATE NOT NULL,
        created_at TIMESTAMPTZ NOT NULL,
        updated_at TIMESTAMPTZ NOT NULL,
        customer_email TEXT NOT NULL,
        shipping_address TEXT,
        metadata JSONB NOT NULL";
    pg.batch_execute(&format!(
        "DROP TABLE IF EXISTS public.orders_bench;
         CREATE TABLE public.orders_bench ({cols_ddl}) WITH (fillfactor = 85);
         CREATE INDEX idx_orders_bench_customer ON public.orders_bench (customer_id, created_at DESC);
         CREATE INDEX idx_orders_bench_status ON public.orders_bench (status, order_date);
         GRANT SELECT ON public.orders_bench TO observer;"
    ))
    .await?;
    sink_admin
        .batch_execute(&format!(
            "DROP TABLE IF EXISTS replica.reporting_bench;
             CREATE TABLE replica.reporting_bench ({cols_ddl});
             GRANT SELECT, INSERT, UPDATE, DELETE ON replica.reporting_bench TO publisher;"
        ))
        .await?;
    pg.execute(
        "INSERT INTO public.orders_bench (
            id, order_uuid, customer_id, merchant_id, revision, item_count,
            status, currency, total_amount, tax_amount, is_priority, order_date,
            created_at, updated_at, customer_email, shipping_address, metadata
        )
        SELECT
            g,
            md5('order:' || g)::uuid,
            md5('cust:' || (g % 10000))::uuid,
            (g % 500) + 1,
            1::bigint,
            (g % 12) + 1,
            (ARRAY['pending','paid','packed','shipped','delivered'])[(g % 5) + 1],
            (ARRAY['USD','EUR','GBP'])[(g % 3) + 1],
            round((20 + (g % 5000) * 0.17)::numeric, 2),
            round(((20 + (g % 5000) * 0.17) * 0.0825)::numeric, 2),
            (g % 7 = 0),
            DATE '2026-01-01' + ((g % 151)::int),
            TIMESTAMPTZ '2026-01-01 00:00:00+00' + ((g % 12960000) || ' seconds')::interval,
            TIMESTAMPTZ '2026-01-01 00:00:00+00' + (((g % 12960000) + 60) || ' seconds')::interval,
            'cust-' || lpad(g::text, 6, '0') || chr(64) || 'shop-' || lpad((g % 50)::text, 2, '0') || '.test',
            CASE WHEN g % 20 = 0 THEN NULL
                 ELSE lpad((100 + (g % 9800))::text, 4, '0') || ' Market Street Suite '
                      || lpad((g % 400)::text, 3, '0') || ', Springfield, IL 62704, United States'
            END,
            jsonb_build_object(
                'channel', (ARRAY['web','ios','android','api'])[(g % 4) + 1],
                'carrier', (ARRAY['ups','fedex','dhl','usps'])[(g % 4) + 1],
                'warehouse', 'wh-' || lpad(((g % 24) + 1)::text, 2, '0'),
                'region', (ARRAY['us-east-1','us-west-2','eu-central-1'])[(g % 3) + 1],
                'payment_method', (ARRAY['card_visa','card_mc','apple_pay','ach_direct'])[(g % 4) + 1],
                'coupon', CASE WHEN g % 5 = 0 THEN 'SAVE10' ELSE 'NONE' END,
                'risk_score', (g % 100),
                'attempt', 1,
                'items', jsonb_build_array(
                    jsonb_build_object('sku', 'SKU-' || lpad(((g % 4000) + 1000)::text, 5, '0'), 'qty', (g % 3) + 1, 'unit_cents', 1200 + (g % 500) * 10),
                    jsonb_build_object('sku', 'SKU-' || lpad((((g + 7) % 4000) + 1000)::text, 5, '0'), 'qty', (g % 2) + 1, 'unit_cents', 850 + (g % 300) * 15)
                )
            )
        FROM generate_series(1, $1::bigint) AS g",
        &[&rows],
    )
    .await?;
    pg.batch_execute("VACUUM ANALYZE public.orders_bench;")
        .await?;
    let actual = pg_count(pg, ORDERS_BENCH_TABLE).await?;
    require(
        actual == rows,
        "seeded public.orders_bench row count mismatch",
    )?;

    let stats = pg
        .query_one(
            "SELECT
                avg(pg_column_size(t.*))::float8,
                avg(octet_length(metadata::text))::float8,
                avg(
                    16 + 16 + 16 + 8 + 8 + 8
                    + (octet_length(status) + 4)
                    + (octet_length(currency) + 4)
                    + (octet_length(total_amount::text) + 4)
                    + (octet_length(tax_amount::text) + 4)
                    + 2 + 4 + 8 + 8
                    + (octet_length(customer_email) + 4)
                    + COALESCE(octet_length(shipping_address) + 4, 1)
                    + (octet_length(metadata::text) + 4)
                )::float8,
                avg(CASE WHEN shipping_address IS NULL THEN 1.0 ELSE 0.0 END)::float8,
                pg_relation_size('public.orders_bench')::bigint,
                pg_total_relation_size('public.orders_bench')::bigint
             FROM public.orders_bench AS t",
            &[],
        )
        .await?;
    Ok(json!({
        "table": ORDERS_BENCH_TABLE,
        "columns_total": 17,
        "payload_columns": 16,
        "field_types": {
            "int": 4,
            "uuid": 2,
            "text": 4,
            "decimal": 2,
            "bool": 1,
            "date": 1,
            "timestamp": 2,
            "json": 1
        },
        "fillfactor": 85,
        "secondary_indexes": [
            "idx_orders_bench_customer (customer_id, created_at DESC)",
            "idx_orders_bench_status (status, order_date)"
        ],
        "avg_pg_column_size_bytes": stats.get::<_, f64>(0),
        "avg_metadata_bytes": stats.get::<_, f64>(1),
        "avg_estimated_row_bytes": stats.get::<_, f64>(2),
        "null_shipping_address_frac": stats.get::<_, f64>(3),
        "pg_relation_bytes": stats.get::<_, i64>(4),
        "pg_total_relation_bytes": stats.get::<_, i64>(5),
    }))
}

async fn drop_pg_bench_tables(pg: &Client, sink_admin: &Client) {
    let _ = pg
        .batch_execute("DROP TABLE IF EXISTS public.orders_bench;")
        .await;
    let _ = sink_admin
        .batch_execute("DROP TABLE IF EXISTS replica.reporting_bench;")
        .await;
}

fn format_cents(cents: i64) -> String {
    format!("{}.{:02}", cents / 100, (cents % 100).abs())
}

async fn os_count(client: &reqwest::Client, idx_url: &str) -> Result<i64> {
    client
        .post(format!("{idx_url}/_refresh"))
        .send()
        .await?
        .error_for_status()?;
    let body: Value = client
        .get(format!("{idx_url}/_count"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    body.get("count")
        .and_then(Value::as_i64)
        .ok_or_else(|| "missing OpenSearch count".into())
}

fn percentiles_us_summary(mut samples_us: Vec<u64>) -> Value {
    samples_us.sort_unstable();
    let rank = |p: usize| {
        samples_us
            .get((samples_us.len() * p).div_ceil(100).saturating_sub(1))
            .copied()
    };
    json!({
        "samples": samples_us.len(),
        "p50_us": rank(50),
        "p95_us": rank(95),
        "p99_us": rank(99),
        "max_us": samples_us.last().copied(),
    })
}

fn hint_overhead_cfg(
    state_dir: &Path,
    idx: &str,
    interval_ms: u64,
    read_calls_per_second: u32,
    bytes_per_second: u64,
    hint_read_calls_per_second: Option<u32>,
) -> Config {
    let os_route = Route {
        id: "os_hint".into(),
        target: idx.into(),
        sink: Sink::Opensearch,
        url_env: "SEARCH_URL".into(),
        pending_keys: Some(32_768),
        ..preserve("search")
    };
    let pg_route = Route {
        id: "pg_hint".into(),
        target: REPORTING_BENCH_TABLE.into(),
        pending_keys: Some(32_768),
        ..preserve("report")
    };
    let ch_route = Route {
        id: "ch_hint".into(),
        target: "demo.orders_bench".into(),
        flush_every_ms: Some(0),
        pending_keys: Some(32_768),
        ..preserve("warehouse")
    };
    Config {
        source: SourceConfig {
            kind: Engine::Postgres,
            url_env: "SOURCE_URL".into(),
            allow_replica: false,
            ca_cert: None,
            allow_insecure: false,
        },
        hub: Hub {
            state_dir: state_dir.to_owned(),
            page_rows: 256,
            max_jobs: 1,
            read_calls_per_second,
            bytes_per_second,
            interval_ms,
            hint_read_calls_per_second,
            ..Hub::default()
        },
        tables: vec![Table {
            name: ORDERS_BENCH_TABLE.into(),
            key: "id".into(),
            key_kind: KeyKind::Int,
            columns: [
                ("order_uuid".into(), Field::Uuid),
                ("customer_id".into(), Field::Uuid),
                ("merchant_id".into(), Field::Int),
                ("revision".into(), Field::Int),
                ("item_count".into(), Field::Int),
                ("status".into(), Field::Text),
                ("currency".into(), Field::Text),
                ("total_amount".into(), Field::Decimal),
                ("tax_amount".into(), Field::Decimal),
                ("is_priority".into(), Field::Bool),
                ("order_date".into(), Field::Date),
                ("created_at".into(), Field::Timestamp),
                ("updated_at".into(), Field::Timestamp),
                ("customer_email".into(), Field::Text),
                ("shipping_address".into(), Field::Text),
                ("metadata".into(), Field::Json),
            ]
            .into(),
            read_calls_per_second: None,
            bytes_per_second: None,
            routes: vec![os_route, pg_route, ch_route],
        }],
    }
}

#[derive(Clone, Copy)]
struct PgStatSnapshot {
    seq_scan: i64,
    seq_tup_read: i64,
    idx_scan: i64,
    idx_tup_fetch: i64,
    n_tup_upd: i64,
    n_tup_hot_upd: i64,
    xact_commit: i64,
    xact_rollback: i64,
    blks_hit: i64,
    blks_read: i64,
}

impl PgStatSnapshot {
    fn delta_json(self, before: Self, duration_secs: f64) -> Value {
        let idx_scan = self.idx_scan - before.idx_scan;
        let idx_tup_fetch = self.idx_tup_fetch - before.idx_tup_fetch;
        json!({
            "seq_scan_delta": self.seq_scan - before.seq_scan,
            "seq_tup_read_delta": self.seq_tup_read - before.seq_tup_read,
            "idx_scan_delta": idx_scan,
            "idx_tup_fetch_delta": idx_tup_fetch,
            "idx_scan_per_sec": idx_scan as f64 / duration_secs,
            "idx_tup_fetch_per_sec": idx_tup_fetch as f64 / duration_secs,
            "n_tup_upd_delta": self.n_tup_upd - before.n_tup_upd,
            "n_tup_hot_upd_delta": self.n_tup_hot_upd - before.n_tup_hot_upd,
            "xact_commit_delta": self.xact_commit - before.xact_commit,
            "xact_rollback_delta": self.xact_rollback - before.xact_rollback,
            "blks_hit_delta": self.blks_hit - before.blks_hit,
            "blks_read_delta": self.blks_read - before.blks_read,
        })
    }
}

async fn read_pg_stats(pg: &Client, relname: &str) -> Result<PgStatSnapshot> {
    flush_pg_stats(pg).await;
    let tbl = pg
        .query_one(
            "SELECT COALESCE(seq_scan,0)::bigint, COALESCE(seq_tup_read,0)::bigint,
                    COALESCE(idx_scan,0)::bigint, COALESCE(idx_tup_fetch,0)::bigint,
                    COALESCE(n_tup_upd,0)::bigint, COALESCE(n_tup_hot_upd,0)::bigint
             FROM pg_stat_user_tables
             WHERE schemaname = 'public' AND relname = $1",
            &[&relname],
        )
        .await?;
    let db = pg
        .query_one(
            "SELECT COALESCE(xact_commit,0)::bigint, COALESCE(xact_rollback,0)::bigint,
                    COALESCE(blks_hit,0)::bigint, COALESCE(blks_read,0)::bigint
             FROM pg_stat_database
             WHERE datname = current_database()",
            &[],
        )
        .await?;
    Ok(PgStatSnapshot {
        seq_scan: tbl.get(0),
        seq_tup_read: tbl.get(1),
        idx_scan: tbl.get(2),
        idx_tup_fetch: tbl.get(3),
        n_tup_upd: tbl.get(4),
        n_tup_hot_upd: tbl.get(5),
        xact_commit: db.get(0),
        xact_rollback: db.get(1),
        blks_hit: db.get(2),
        blks_read: db.get(3),
    })
}

async fn read_observer_pss(pg: &Client, duration_secs: f64) -> Result<Value> {
    let rows = pg
        .query(
            "SELECT query, calls::bigint, rows::bigint, total_exec_time
             FROM pg_stat_statements
             WHERE userid = 'observer'::regrole AND toplevel
             ORDER BY calls DESC",
            &[],
        )
        .await?;
    let mut total_calls = 0i64;
    let mut total_rows = 0i64;
    let mut total_exec_ms = 0.0f64;
    let mut scan_calls = 0i64;
    let mut scan_rows = 0i64;
    let mut hint_lookup_calls = 0i64;
    let mut hint_lookup_rows = 0i64;
    let mut upper_calls = 0i64;
    let mut tx_control_calls = 0i64;
    let mut other_calls = 0i64;
    let mut by_query = Vec::with_capacity(rows.len());
    for r in rows {
        let q: String = r.get(0);
        let calls: i64 = r.get(1);
        let qrows: i64 = r.get(2);
        let exec_ms: f64 = r.get(3);
        total_calls += calls;
        total_rows += qrows;
        total_exec_ms += exec_ms;
        let qu = q.to_ascii_uppercase();
        if qu.contains("= ANY(") {
            hint_lookup_calls += calls;
            hint_lookup_rows += qrows;
        } else if qu.contains("DESC LIMIT") {
            upper_calls += calls;
        } else if qu.contains("ORDER BY") && qu.contains("LIMIT") {
            scan_calls += calls;
            scan_rows += qrows;
        } else if qu.starts_with("BEGIN")
            || qu.starts_with("START TRANSACTION")
            || qu.starts_with("COMMIT")
            || qu.starts_with("ROLLBACK")
            || qu.starts_with("SET ")
        {
            tx_control_calls += calls;
        } else {
            other_calls += calls;
        }
        let prefix: String = q.chars().take(120).collect();
        by_query.push(json!({
            "query_prefix": prefix,
            "calls": calls,
            "rows": qrows,
            "total_exec_time_ms": exec_ms,
        }));
    }
    let avg_keys_per_hint_batch = if hint_lookup_calls > 0 {
        Some(hint_lookup_rows as f64 / hint_lookup_calls as f64)
    } else {
        None
    };
    let avg_rows_per_scan_call = if scan_calls > 0 {
        Some(scan_rows as f64 / scan_calls as f64)
    } else {
        None
    };
    Ok(json!({
        "available": true,
        "observer_total_calls": total_calls,
        "observer_total_rows": total_rows,
        "observer_total_exec_ms": total_exec_ms,
        "observer_exec_ms_per_sec": total_exec_ms / duration_secs,
        "observer_scan_calls": scan_calls,
        "observer_scan_rows": scan_rows,
        "observer_scan_calls_per_sec": scan_calls as f64 / duration_secs,
        "avg_rows_per_scan_call": avg_rows_per_scan_call,
        "observer_hint_lookup_calls": hint_lookup_calls,
        "observer_hint_lookup_rows": hint_lookup_rows,
        "observer_hint_lookup_calls_per_sec": hint_lookup_calls as f64 / duration_secs,
        "avg_keys_per_hint_batch": avg_keys_per_hint_batch,
        "observer_upper_calls": upper_calls,
        "observer_tx_control_calls": tx_control_calls,
        "observer_other_calls": other_calls,
        "observer_total_rows_per_sec": total_rows as f64 / duration_secs,
        "by_query": by_query,
    }))
}

struct HintLatencyArm<'a> {
    name: &'a str,
    interval_ms: u64,
    amt_base: i64,
    key_start: i64,
    warm_active_follow: bool,
}

async fn sample_3sink_hints_arm(
    state_dir: &Path,
    pg: &Client,
    http: &reqwest::Client,
    ch: &ChEndpoint,
    idx: &str,
    idx_url: &str,
    arm: HintLatencyArm<'_>,
) -> Result<Value> {
    let cfg = hint_overhead_cfg(state_dir, idx, arm.interval_ms, 20, 8_000_000, Some(500));
    let rt = start_hub(cfg, false).await?;
    let server = tokio::spawn(control::serve(rt));
    wait_control_ready(state_dir).await?;
    if arm.warm_active_follow {
        tokio::time::sleep(Duration::from_millis(1200)).await;
    } else {
        wait_sock_routes_drained(
            state_dir,
            &["os_hint", "pg_hint", "ch_hint"],
            Duration::from_secs(30),
        )
        .await?;
    }

    let before_tbl = find_table(&status_call(state_dir).await?, ORDERS_BENCH_TABLE)?;
    let generation_before = before_tbl.generation;
    let completed_before = before_tbl.last_pass_completed_ms;
    let cursor_active_at_start = before_tbl.cursor_active;
    let mut completed_timestamps = BTreeSet::new();

    let dst_pg = pg_connect("PG_TARGET_URL").await?;
    let pg_update = pg.prepare(ORDERS_BENCH_UPDATE_SQL).await?;
    let dst_select = dst_pg
        .prepare("SELECT revision FROM replica.reporting_bench WHERE id = $1")
        .await?;

    let sample_count = 30usize;
    let mut os_lat = Vec::with_capacity(sample_count);
    let mut pg_lat = Vec::with_capacity(sample_count);
    let mut ch_lat = Vec::with_capacity(sample_count);

    for i in 0..sample_count {
        let key = arm.key_start + i as i64;
        let key_str = key.to_string();
        let rev = arm.amt_base + i as i64;
        let amt_str = format_cents(10_000 + (rev % 50_000) * 7);
        let status = BENCH_STATUSES
            .get((rev as usize) % BENCH_STATUSES.len())
            .copied()
            .unwrap_or("paid");
        let attempt = (rev % 10) + 1;
        let risk_score = rev % 100;
        pg.execute(
            &pg_update,
            &[&rev, &amt_str, &status, &attempt, &risk_score, &key],
        )
        .await?;
        let t0 = Instant::now();
        require_hint_sent(state_dir, ORDERS_BENCH_TABLE, &[key_str])?;
        let poll_dl = Instant::now() + Duration::from_secs(10);

        let pg_fut = async {
            while Instant::now() < poll_dl {
                let got: Option<i64> = dst_pg
                    .query_opt(&dst_select, &[&key])
                    .await?
                    .map(|r| r.get(0));
                if got == Some(rev) {
                    return Ok::<u64, Box<dyn std::error::Error + Send + Sync>>(
                        t0.elapsed().as_micros() as u64,
                    );
                }
                tokio::time::sleep(Duration::from_micros(250)).await;
            }
            Err("postgres hint visibility timeout".into())
        };
        let os_url = format!("{idx_url}/_doc/{key}");
        let os_fut = async {
            while Instant::now() < poll_dl {
                let resp: Value = http.get(&os_url).send().await?.json().await?;
                if resp.pointer("/_source/revision").and_then(Value::as_i64) == Some(rev) {
                    return Ok::<u64, Box<dyn std::error::Error + Send + Sync>>(
                        t0.elapsed().as_micros() as u64,
                    );
                }
                tokio::time::sleep(Duration::from_micros(250)).await;
            }
            Err("opensearch hint visibility timeout".into())
        };
        let ch_fut = async {
            while Instant::now() < poll_dl {
                if ch.query_bench_revision(http, key).await? == Some(rev) {
                    return Ok::<u64, Box<dyn std::error::Error + Send + Sync>>(
                        t0.elapsed().as_micros() as u64,
                    );
                }
                tokio::time::sleep(Duration::from_micros(250)).await;
            }
            Err("clickhouse hint visibility timeout".into())
        };

        let (pg_res, os_res, ch_res) = tokio::join!(pg_fut, os_fut, ch_fut);
        pg_lat.push(pg_res?);
        os_lat.push(os_res?);
        ch_lat.push(ch_res?);

        let cur_tbl = find_table(&status_call(state_dir).await?, ORDERS_BENCH_TABLE)?;
        if let Some(ts) = cur_tbl.last_pass_completed_ms
            && completed_before.is_none_or(|b| ts > b)
        {
            completed_timestamps.insert(ts);
        }
    }

    wait_sock_routes_drained(
        state_dir,
        &["os_hint", "pg_hint", "ch_hint"],
        Duration::from_secs(30),
    )
    .await?;
    let after_tbl = find_table(&status_call(state_dir).await?, ORDERS_BENCH_TABLE)?;
    shutdown_control(state_dir, server).await;

    Ok(json!({
        "arm": arm.name,
        "rows": 100_000,
        "sinks": 3,
        "page_rows": 256,
        "interval_ms": arm.interval_ms,
        "read_calls_per_second": 20,
        "bytes_per_second": 8_000_000,
        "pending_keys": 32_768,
        "hint_read_calls_per_second": 500,
        "distinct_keys_sampled": sample_count,
        "cursor_active_at_start": cursor_active_at_start,
        "cursor_active_at_end": after_tbl.cursor_active,
        "generation_before": generation_before,
        "generation_after": after_tbl.generation,
        "generation_delta": after_tbl.generation.saturating_sub(generation_before),
        "completed_follow_passes_observed": completed_timestamps.len(),
        "opensearch": percentiles_us(os_lat),
        "postgres": percentiles_us(pg_lat),
        "clickhouse": percentiles_us(ch_lat),
    }))
}

#[derive(Clone, Copy)]
struct ThroughputLeg<'a> {
    label: &'a str,
    arm: &'a str,
    hub_running: bool,
    hint_read_calls_per_second: Option<u32>,
    emit_hints: bool,
    seed: u64,
    amt_base: i64,
}

#[derive(Default)]
struct HintFlushCounters {
    sent: u64,
    failed: u64,
    datagrams: u64,
}

fn send_hint_datagram(
    sock: &std::os::unix::net::UnixDatagram,
    hints_path: &Path,
    batch: &mut Vec<String>,
    counters: &mut HintFlushCounters,
) {
    if batch.is_empty() {
        return;
    }
    let payload = serde_json::to_vec(&json!({
        "table": ORDERS_BENCH_TABLE,
        "keys": batch,
    }));
    match payload {
        Ok(bytes) if bytes.len() <= 55_000 && sock.send_to(&bytes, hints_path).is_ok() => {
            counters.sent += batch.len() as u64;
            counters.datagrams += 1;
        }
        _ => {
            counters.failed += batch.len() as u64;
        }
    }
    batch.clear();
}

#[derive(Clone, Copy)]
struct CgroupCpu {
    usage_usec: u64,
    user_usec: Option<u64>,
    system_usec: Option<u64>,
}

fn read_container_cpu(container: &str) -> Result<CgroupCpu> {
    require(
        !container.is_empty()
            && container
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
        "invalid ZCDC_SOURCE_PG_CONTAINER name",
    )?;
    let v2 = std::process::Command::new("docker")
        .args(["exec", container, "cat", "/sys/fs/cgroup/cpu.stat"])
        .output()?;
    if v2.status.success() {
        let text = String::from_utf8(v2.stdout)?;
        let mut usage_usec = None;
        let mut user_usec = None;
        let mut system_usec = None;
        for line in text.lines() {
            let mut parts = line.split_whitespace();
            let Some(k) = parts.next() else { continue };
            let Some(v) = parts.next() else { continue };
            match k {
                "usage_usec" => usage_usec = Some(v.parse::<u64>()?),
                "user_usec" => user_usec = Some(v.parse::<u64>()?),
                "system_usec" => system_usec = Some(v.parse::<u64>()?),
                _ => {}
            }
        }
        let usage = usage_usec.ok_or("missing usage_usec in /sys/fs/cgroup/cpu.stat")?;
        return Ok(CgroupCpu {
            usage_usec: usage,
            user_usec,
            system_usec,
        });
    }
    let v1 = std::process::Command::new("docker")
        .args([
            "exec",
            container,
            "cat",
            "/sys/fs/cgroup/cpuacct/cpuacct.usage",
        ])
        .output()?;
    if v1.status.success() {
        let ns = String::from_utf8(v1.stdout)?.trim().parse::<u64>()?;
        return Ok(CgroupCpu {
            usage_usec: ns / 1000,
            user_usec: None,
            system_usec: None,
        });
    }
    Err("unable to read container cgroup CPU stats".into())
}

async fn run_throughput_leg(
    state_dir: &Path,
    pg: &Client,
    has_pss: bool,
    idx: &str,
    target_tps: Option<u64>,
    source_pg_container: Option<&str>,
    leg: ThroughputLeg<'_>,
) -> Result<Value> {
    use std::os::unix::net::UnixDatagram as StdUnixDatagram;
    use std::sync::OnceLock;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    let duration = Duration::from_secs(8);
    let writers = 8usize;

    let (server, tbl_before, vis_before) = if leg.hub_running {
        let cfg = hint_overhead_cfg(
            state_dir,
            idx,
            1000,
            20,
            8_000_000,
            leg.hint_read_calls_per_second,
        );
        let rt = start_hub(cfg, false).await?;
        let srv = tokio::spawn(control::serve(rt));
        wait_control_ready(state_dir).await?;
        // Warm up so Follow scan is actively mid-flight when the timed leg begins.
        tokio::time::sleep(Duration::from_millis(1200)).await;
        let snap = status_call(state_dir).await?;
        let tbl = find_table(&snap, ORDERS_BENCH_TABLE)?;
        let vis: BTreeMap<String, u64> = snap
            .routes
            .iter()
            .map(|r| (r.name.clone(), r.visible_items))
            .collect();
        (Some(srv), Some(tbl), Some(vis))
    } else {
        (None, None, None)
    };

    if has_pss {
        let _ = pg.execute("SELECT pg_stat_statements_reset()", &[]).await;
    }
    let stats_before = read_pg_stats(pg, ORDERS_BENCH_REL).await?;

    let (hint_tx, mut hint_rx) = tokio::sync::mpsc::channel::<i64>(65_536);
    let flusher = if leg.emit_hints {
        let hints_path = state_dir.join("hints.sock");
        Some(tokio::spawn(async move {
            let mut counters = HintFlushCounters::default();
            let Ok(sock) = StdUnixDatagram::unbound() else {
                while hint_rx.recv().await.is_some() {
                    counters.failed += 1;
                }
                return counters;
            };
            let _ = sock.set_nonblocking(true);
            let mut batch = Vec::with_capacity(256);
            while let Some(k) = hint_rx.recv().await {
                batch.push(k.to_string());
                while batch.len() < 256 {
                    match hint_rx.try_recv() {
                        Ok(next) => batch.push(next.to_string()),
                        Err(_) => break,
                    }
                }
                send_hint_datagram(&sock, &hints_path, &mut batch, &mut counters);
            }
            send_hint_datagram(&sock, &hints_path, &mut batch, &mut counters);
            counters
        }))
    } else {
        drop(hint_rx);
        None
    };

    let stop = Arc::new(AtomicBool::new(false));
    let hints_emitted = Arc::new(AtomicU64::new(0));
    let hints_dropped = Arc::new(AtomicU64::new(0));
    let ready_gate = Arc::new(tokio::sync::Barrier::new(writers + 1));
    let start_gate = Arc::new(tokio::sync::Barrier::new(writers + 1));
    let t_start_cell = Arc::new(OnceLock::<Instant>::new());

    let mut handles = Vec::with_capacity(writers);
    for w in 0..writers {
        let stop_w = Arc::clone(&stop);
        let ready_w = Arc::clone(&ready_gate);
        let gate_w = Arc::clone(&start_gate);
        let t_start_w = Arc::clone(&t_start_cell);
        let tx_w = if leg.emit_hints {
            Some(hint_tx.clone())
        } else {
            None
        };
        let emitted_w = Arc::clone(&hints_emitted);
        let dropped_w = Arc::clone(&hints_dropped);
        let mut rng = leg.seed ^ ((w as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let mut amt = leg.amt_base + (w as i64) * 100_000_000;
        handles.push(tokio::spawn(async move {
            let client = crate::oracle::postgres().await?;
            let stmt = client.prepare(ORDERS_BENCH_UPDATE_SQL).await?;
            let mut exec_lats = Vec::with_capacity(8192);
            let mut resp_lats = Vec::with_capacity(if target_tps.is_some() { 1024 } else { 0 });
            ready_w.wait().await;
            gate_w.wait().await;
            let Some(&t0_leg) = t_start_w.get() else {
                return Err("missing leg start instant".into());
            };
            if let Some(tps_goal) = target_tps {
                let period_us = (1_000_000u64 * writers as u64) / tps_goal.max(1);
                let stagger_us = (1_000_000u64 * w as u64) / tps_goal.max(1);
                let end_at = t0_leg + duration;
                let mut k = 0u64;
                loop {
                    let scheduled = t0_leg + Duration::from_micros(stagger_us + k * period_us);
                    if scheduled >= end_at {
                        break;
                    }
                    tokio::time::sleep_until(scheduled.into()).await;
                    rng ^= rng << 13;
                    rng ^= rng >> 7;
                    rng ^= rng << 17;
                    let key = (rng % 100_000) as i64 + 1;
                    amt += 1;
                    let amt_str = format_cents(10_000 + (amt % 50_000) * 7);
                    let status = BENCH_STATUSES
                        .get((amt as usize) % BENCH_STATUSES.len())
                        .copied()
                        .unwrap_or("paid");
                    let attempt = (amt % 10) + 1;
                    let risk_score = amt % 100;
                    let t_exec = Instant::now();
                    client
                        .execute(
                            &stmt,
                            &[&amt, &amt_str, &status, &attempt, &risk_score, &key],
                        )
                        .await?;
                    let t_done = Instant::now();
                    exec_lats.push(t_done.duration_since(t_exec).as_micros() as u64);
                    resp_lats.push(t_done.saturating_duration_since(scheduled).as_micros() as u64);
                    if let Some(tx) = &tx_w {
                        if tx.try_send(key).is_ok() {
                            emitted_w.fetch_add(1, Ordering::Relaxed);
                        } else {
                            dropped_w.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    k += 1;
                }
            } else {
                while !stop_w.load(Ordering::Relaxed) {
                    rng ^= rng << 13;
                    rng ^= rng >> 7;
                    rng ^= rng << 17;
                    let key = (rng % 100_000) as i64 + 1;
                    amt += 1;
                    let amt_str = format_cents(10_000 + (amt % 50_000) * 7);
                    let status = BENCH_STATUSES
                        .get((amt as usize) % BENCH_STATUSES.len())
                        .copied()
                        .unwrap_or("paid");
                    let attempt = (amt % 10) + 1;
                    let risk_score = amt % 100;
                    let t_exec = Instant::now();
                    client
                        .execute(
                            &stmt,
                            &[&amt, &amt_str, &status, &attempt, &risk_score, &key],
                        )
                        .await?;
                    exec_lats.push(t_exec.elapsed().as_micros() as u64);
                    if let Some(tx) = &tx_w {
                        if tx.try_send(key).is_ok() {
                            emitted_w.fetch_add(1, Ordering::Relaxed);
                        } else {
                            dropped_w.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            }
            Ok::<(Vec<u64>, Vec<u64>), Box<dyn std::error::Error + Send + Sync>>((
                exec_lats, resp_lats,
            ))
        }));
    }
    drop(hint_tx);

    // Wait until all 8 writers have connected and prepared before reading baseline CPU.
    ready_gate.wait().await;
    let cpu_before = match source_pg_container {
        Some(c) => Some((Instant::now(), read_container_cpu(c)?)),
        None => None,
    };
    let t_start = Instant::now();
    let _ = t_start_cell.set(t_start);
    start_gate.wait().await;

    if target_tps.is_none() {
        tokio::time::sleep(duration).await;
        stop.store(true, Ordering::Release);
    }

    let mut all_lats = Vec::new();
    let mut all_resp_lats = Vec::new();
    for h in handles {
        let (mut exec_part, mut resp_part) = h.await??;
        all_lats.append(&mut exec_part);
        all_resp_lats.append(&mut resp_part);
    }
    let elapsed_secs = t_start.elapsed().as_secs_f64();
    let cpu_json = match (source_pg_container, cpu_before) {
        (Some(c), Some((t_cpu_0, c0))) => {
            let t_cpu_1 = Instant::now();
            let c1 = read_container_cpu(c)?;
            let cpu_elapsed_secs = t_cpu_1.duration_since(t_cpu_0).as_secs_f64().max(0.001);
            let usage_delta = c1.usage_usec.saturating_sub(c0.usage_usec);
            let user_delta = match (c0.user_usec, c1.user_usec) {
                (Some(a), Some(b)) => Some(b.saturating_sub(a)),
                _ => None,
            };
            let system_delta = match (c0.system_usec, c1.system_usec) {
                (Some(a), Some(b)) => Some(b.saturating_sub(a)),
                _ => None,
            };
            let cores_used = usage_delta as f64 / (cpu_elapsed_secs * 1_000_000.0);
            json!({
                "available": true,
                "cpu_elapsed_secs": cpu_elapsed_secs,
                "usage_usec_delta": usage_delta,
                "user_usec_delta": user_delta,
                "system_usec_delta": system_delta,
                "source_cpu_cores_used": cores_used,
                "source_cpu_pct_of_2cores": (cores_used / 2.0) * 100.0,
            })
        }
        _ => json!({"available": false}),
    };

    let flush_counters = if let Some(fh) = flusher {
        match tokio::time::timeout(Duration::from_secs(2), fh).await {
            Ok(Ok(c)) => c,
            _ => HintFlushCounters::default(),
        }
    } else {
        HintFlushCounters::default()
    };

    let stats_after = read_pg_stats(pg, ORDERS_BENCH_REL).await?;
    let pss_json = if has_pss {
        read_observer_pss(pg, elapsed_secs).await?
    } else {
        json!({"available": false})
    };

    let hub_json = if let Some(srv) = server {
        let snap = status_call(state_dir).await?;
        let tbl_after = find_table(&snap, ORDERS_BENCH_TABLE)?;
        let gen_before = tbl_before.as_ref().map(|t| t.generation).unwrap_or(0);
        let completed_before = tbl_before.as_ref().and_then(|t| t.last_pass_completed_ms);
        let mut routes_out = serde_json::Map::new();
        for r in &snap.routes {
            let before_vis = vis_before
                .as_ref()
                .and_then(|m| m.get(&r.name))
                .copied()
                .unwrap_or(0);
            routes_out.insert(
                r.name.clone(),
                json!({
                    "waiting_keys": r.waiting_keys,
                    "in_flight_keys": r.in_flight_keys,
                    "dirty_keys": r.dirty_keys,
                    "quarantined_count": r.quarantined_count,
                    "visible_items_delta": r.visible_items.saturating_sub(before_vis),
                }),
            );
        }
        let _ = wait_sock_routes_drained(
            state_dir,
            &["os_hint", "pg_hint", "ch_hint"],
            Duration::from_secs(20),
        )
        .await;
        shutdown_control(state_dir, srv).await;
        json!({
            "running": true,
            "source_calls_per_sec": tbl_after.source_calls_per_sec,
            "source_bytes_per_sec": tbl_after.source_bytes_per_sec,
            "generation_before": gen_before,
            "generation_after": tbl_after.generation,
            "generation_delta": tbl_after.generation.saturating_sub(gen_before),
            "last_pass_completed_ms_before": completed_before,
            "last_pass_completed_ms_after": tbl_after.last_pass_completed_ms,
            "cursor_active_at_end": tbl_after.cursor_active,
            "routes": routes_out,
        })
    } else {
        json!({"running": false})
    };

    let tx_count = all_lats.len() as u64;
    let tps = tx_count as f64 / elapsed_secs;
    let resp_json = if target_tps.is_some() {
        percentiles_us_summary(all_resp_lats)
    } else {
        Value::Null
    };
    Ok(json!({
        "label": leg.label,
        "arm": leg.arm,
        "target_tps": target_tps,
        "duration_secs": elapsed_secs,
        "writers": writers,
        "tx_count": tx_count,
        "tps": tps,
        "writer_latency": percentiles_us_summary(all_lats),
        "schedule_response_latency": resp_json,
        "source_cpu": cpu_json,
        "hints": {
            "emitted": hints_emitted.load(Ordering::Relaxed),
            "dropped_channel": hints_dropped.load(Ordering::Relaxed),
            "sent": flush_counters.sent,
            "send_failed": flush_counters.failed,
            "datagrams_sent": flush_counters.datagrams,
        },
        "pg_stats": stats_after.delta_json(stats_before, elapsed_secs),
        "pg_stat_statements": pss_json,
        "hub": hub_json,
    }))
}

#[derive(Clone, Copy)]
struct RegimeSpec {
    target_tps: Option<u64>,
    seed_salt: u64,
    amt_stride: i64,
}

async fn run_throughput_regime(
    state_dir: &Path,
    pg: &Client,
    has_pss: bool,
    idx: &str,
    source_pg_container: Option<&str>,
    spec: RegimeSpec,
) -> Result<Value> {
    let legs_spec = [
        ThroughputLeg {
            label: "A1",
            arm: "hub_stopped",
            hub_running: false,
            hint_read_calls_per_second: None,
            emit_hints: false,
            seed: 0xA101_0001_u64 ^ spec.seed_salt,
            amt_base: spec.amt_stride + 1_000_000_000,
        },
        ThroughputLeg {
            label: "B1",
            arm: "scan_only",
            hub_running: true,
            hint_read_calls_per_second: None,
            emit_hints: false,
            seed: 0xB101_0002_u64 ^ spec.seed_salt,
            amt_base: spec.amt_stride + 2_000_000_000,
        },
        ThroughputLeg {
            label: "C1",
            arm: "scan_plus_hints",
            hub_running: true,
            hint_read_calls_per_second: Some(500),
            emit_hints: true,
            seed: 0xC101_0003_u64 ^ spec.seed_salt,
            amt_base: spec.amt_stride + 3_000_000_000,
        },
        ThroughputLeg {
            label: "C2",
            arm: "scan_plus_hints",
            hub_running: true,
            hint_read_calls_per_second: Some(500),
            emit_hints: true,
            seed: 0xC202_0004_u64 ^ spec.seed_salt,
            amt_base: spec.amt_stride + 4_000_000_000,
        },
        ThroughputLeg {
            label: "B2",
            arm: "scan_only",
            hub_running: true,
            hint_read_calls_per_second: None,
            emit_hints: false,
            seed: 0xB202_0005_u64 ^ spec.seed_salt,
            amt_base: spec.amt_stride + 5_000_000_000,
        },
        ThroughputLeg {
            label: "A2",
            arm: "hub_stopped",
            hub_running: false,
            hint_read_calls_per_second: None,
            emit_hints: false,
            seed: 0xA202_0006_u64 ^ spec.seed_salt,
            amt_base: spec.amt_stride + 6_000_000_000,
        },
    ];

    let mut legs_out = Vec::with_capacity(legs_spec.len());
    for (idx_leg, leg) in legs_spec.into_iter().enumerate() {
        legs_out.push(
            run_throughput_leg(
                state_dir,
                pg,
                has_pss,
                idx,
                spec.target_tps,
                source_pg_container,
                leg,
            )
            .await?,
        );
        if idx_leg + 1 < legs_spec.len() {
            tokio::time::sleep(Duration::from_millis(2000)).await;
        }
    }

    let mean_arm = |arm_name: &str, ptr: &str| -> Option<f64> {
        let vals: Vec<f64> = legs_out
            .iter()
            .filter(|v| v.get("arm").and_then(Value::as_str) == Some(arm_name))
            .filter_map(|v| v.pointer(ptr).and_then(Value::as_f64))
            .collect();
        if vals.is_empty() {
            None
        } else {
            Some(vals.iter().sum::<f64>() / vals.len() as f64)
        }
    };
    let arm_a_tps = mean_arm("hub_stopped", "/tps").unwrap_or(0.0);
    let arm_b_tps = mean_arm("scan_only", "/tps").unwrap_or(0.0);
    let mut summary = serde_json::Map::new();
    for arm_name in ["hub_stopped", "scan_only", "scan_plus_hints"] {
        let tps = mean_arm(arm_name, "/tps").unwrap_or(0.0);
        let vs_a = (tps - arm_a_tps) / arm_a_tps.max(1.0) * 100.0;
        let vs_b = (tps - arm_b_tps) / arm_b_tps.max(1.0) * 100.0;
        summary.insert(
            arm_name.into(),
            json!({
                "mean_tps": tps,
                "delta_vs_hub_stopped_pct": vs_a,
                "delta_vs_scan_only_pct": vs_b,
                "mean_writer_p50_us": mean_arm(arm_name, "/writer_latency/p50_us"),
                "mean_writer_p95_us": mean_arm(arm_name, "/writer_latency/p95_us"),
                "mean_writer_p99_us": mean_arm(arm_name, "/writer_latency/p99_us"),
                "mean_response_p50_us": mean_arm(arm_name, "/schedule_response_latency/p50_us"),
                "mean_response_p95_us": mean_arm(arm_name, "/schedule_response_latency/p95_us"),
                "mean_response_p99_us": mean_arm(arm_name, "/schedule_response_latency/p99_us"),
                "mean_source_cpu_cores_used": mean_arm(arm_name, "/source_cpu/source_cpu_cores_used"),
                "mean_source_cpu_pct_of_2cores": mean_arm(arm_name, "/source_cpu/source_cpu_pct_of_2cores"),
                "mean_idx_scan_per_sec": mean_arm(arm_name, "/pg_stats/idx_scan_per_sec"),
                "mean_idx_tup_fetch_per_sec": mean_arm(arm_name, "/pg_stats/idx_tup_fetch_per_sec"),
                "mean_observer_scan_calls_per_sec": mean_arm(arm_name, "/pg_stat_statements/observer_scan_calls_per_sec"),
                "mean_avg_rows_per_scan_call": mean_arm(arm_name, "/pg_stat_statements/avg_rows_per_scan_call"),
                "mean_observer_hint_lookup_calls_per_sec": mean_arm(arm_name, "/pg_stat_statements/observer_hint_lookup_calls_per_sec"),
                "mean_avg_keys_per_hint_batch": mean_arm(arm_name, "/pg_stat_statements/avg_keys_per_hint_batch"),
                "mean_observer_total_exec_ms": mean_arm(arm_name, "/pg_stat_statements/observer_total_exec_ms"),
                "mean_observer_total_rows_per_sec": mean_arm(arm_name, "/pg_stat_statements/observer_total_rows_per_sec"),
                "mean_hub_source_calls_per_sec": mean_arm(arm_name, "/hub/source_calls_per_sec"),
                "mean_hub_source_bytes_per_sec": mean_arm(arm_name, "/hub/source_bytes_per_sec"),
            }),
        );
    }

    Ok(json!({
        "target_tps": spec.target_tps,
        "order": ["A1", "B1", "C1", "C2", "B2", "A2"],
        "leg_duration_secs": 8,
        "inter_leg_drain_ms": 2000,
        "writers": 8,
        "hub_caps": {
            "page_rows": 256,
            "pending_keys": 32_768,
            "read_calls_per_second": 20,
            "bytes_per_second": 8_000_000,
            "interval_ms": 1000,
            "hint_read_calls_per_second_arm_c": 500,
        },
        "legs": legs_out,
        "summary": summary,
    }))
}

pub async fn run_hint_overhead(root: &Path, pg: Client) -> Result<()> {
    let client = http_client()?;
    let search_url = endpoint("SEARCH_URL")?;
    let ch = ChEndpoint::from_env()?;
    let idx = "orders-v2-bench-hint-overhead";
    let idx_url = format!("{search_url}/{idx}");

    let sink_pg = pg_connect("PG_TARGET_URL").await?;
    let separate_pg_sink = endpoint("SOURCE_URL")? != endpoint("PG_TARGET_URL")?;
    let sink_admin = if std::env::var_os("PG_TARGET_ADMIN").is_some() {
        pg_connect("PG_TARGET_ADMIN").await?
    } else if !separate_pg_sink {
        crate::oracle::postgres().await?
    } else {
        return Err("export PG_TARGET_ADMIN when using a separate pg-sink container".into());
    };
    let source_cpuset = std::env::var("ZCDC_SOURCE_CPUSET").ok();
    let sink_cpuset = std::env::var("ZCDC_SINK_CPUSET").ok();

    let schema_summary = setup_pg_bench_tables(&pg, &sink_admin, 100_000).await?;
    create_os_bench_index(&client, &idx_url).await?;
    setup_ch_bench_tables(&client, &ch).await?;

    let state_dir = root.join("hint_overhead");
    let boot_cfg = hint_overhead_cfg(&state_dir, idx, 60_000, 1000, 64_000_000, Some(500));
    let boot_rt = start_hub(boot_cfg, true).await?;
    sync_until_pg_counts(&boot_rt, &sink_pg, &[(REPORTING_BENCH_TABLE, 100_000)]).await?;
    wait_rt_routes_drained(
        &boot_rt,
        &["os_hint", "pg_hint", "ch_hint"],
        Duration::from_secs(180),
    )
    .await?;
    boot_rt.shutdown().await;

    let pg_boot = pg_count(&sink_pg, REPORTING_BENCH_TABLE).await?;
    let os_boot = os_count(&client, &idx_url).await?;
    ch_wait_count(&client, &ch, 100_000, Duration::from_secs(90)).await?;
    let ch_boot = ch.count_bench_current(&client).await?;
    require(
        pg_boot == 100_000 && os_boot == 100_000 && ch_boot == 100_000,
        "bootstrap did not populate all 3 sinks to 100,000 rows",
    )?;

    let has_pss: bool = pg
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements')",
            &[],
        )
        .await?
        .get(0);

    // Part 1: unified 3-sink hinted visibility latency (30 distinct key probes per arm).
    let idle_scan = sample_3sink_hints_arm(
        &state_dir,
        &pg,
        &client,
        &ch,
        idx,
        &idx_url,
        HintLatencyArm {
            name: "idle_scan",
            interval_ms: 60_000,
            amt_base: 200_000,
            key_start: 1,
            warm_active_follow: false,
        },
    )
    .await?;
    let active_scan = sample_3sink_hints_arm(
        &state_dir,
        &pg,
        &client,
        &ch,
        idx,
        &idx_url,
        HintLatencyArm {
            name: "active_scan",
            interval_ms: 10,
            amt_base: 300_000,
            key_start: 101,
            warm_active_follow: true,
        },
    )
    .await?;

    let source_pg_container = std::env::var("ZCDC_SOURCE_PG_CONTAINER").ok();
    let part2_moderate_1000tps = run_throughput_regime(
        &state_dir,
        &pg,
        has_pss,
        idx,
        source_pg_container.as_deref(),
        RegimeSpec {
            target_tps: Some(1000),
            seed_salt: 0x1000_0000_u64,
            amt_stride: 10_000_000_000,
        },
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let part3_saturated_throughput = run_throughput_regime(
        &state_dir,
        &pg,
        has_pss,
        idx,
        source_pg_container.as_deref(),
        RegimeSpec {
            target_tps: None,
            seed_salt: 0x2000_0000_u64,
            amt_stride: 20_000_000_000,
        },
    )
    .await?;

    let _ = client.delete(&idx_url).send().await;
    drop_ch_bench_tables(&client, &ch).await;
    drop_pg_bench_tables(&pg, &sink_admin).await;

    println!(
        "{}",
        json!({
            "bench": "hint_readback_overhead_3sink",
            "schema_summary": schema_summary,
            "rows": 100_000,
            "sinks": ["opensearch", "postgres", "clickhouse"],
            "separate_pg_sink": separate_pg_sink,
            "source_pg_container": source_pg_container,
            "cpu_pinning": {
                "source_pg_cpuset": source_cpuset,
                "sinks_cpuset": sink_cpuset,
            },
            "clickhouse_flush_every_ms": 0,
            "clickhouse_poll_query": "SELECT revision, deleted FROM demo.orders_bench WHERE id = {key} ORDER BY version DESC LIMIT 1 FORMAT JSON",
            "pg_stat_statements_enabled": has_pss,
            "bootstrap": {
                "postgres_rows": pg_boot,
                "opensearch_rows": os_boot,
                "clickhouse_current_rows": ch_boot,
            },
            "part1_visibility_latency": {
                "idle_scan": idle_scan,
                "active_scan": active_scan,
            },
            "part2_moderate_1000tps": part2_moderate_1000tps,
            "part3_saturated_throughput": part3_saturated_throughput,
        })
    );
    Ok(())
}

pub async fn run(root: &Path, pg: Client) -> Result<()> {
    let sink_pg = pg_connect("PG_TARGET_URL").await?;
    let separate_pg_sink = endpoint("SOURCE_URL")? != endpoint("PG_TARGET_URL")?;
    let sink_admin = connect_sink_admin(separate_pg_sink).await?;
    println!(
        "{}",
        bench_exp1a_linear_follow_and_wal(&root.join("exp1a"), &pg, &sink_admin, &sink_pg).await?
    );
    println!(
        "{}",
        bench_byte_budget_governance(&root.join("byte_gov"), &pg, &sink_admin, &sink_pg).await?
    );
    println!(
        "{}",
        bench_pg_sql_per_page(&root.join("sql"), &pg, &sink_admin).await?
    );
    println!(
        "{}",
        bench_pg_verified_readback_batch(&root.join("pg_verified"), &pg, &sink_admin, &sink_pg)
            .await?
    );
    println!(
        "{}",
        bench_opensearch_follow_vs_refresh(&root.join("os")).await?
    );
    println!(
        "{}",
        bench_exp2_sink_outage_isolation(&root.join("exp2"), &pg, &sink_admin, &sink_pg).await?
    );
    println!(
        "{}",
        bench_exp3_audit_and_cbw_refresh(&root.join("exp3"), &pg, &sink_admin, &sink_pg).await?
    );
    println!(
        "{}",
        bench_exp4_saas_http_429_and_blast_radius(&root.join("exp4"), &sink_admin, &sink_pg)
            .await?
    );
    Ok(())
}
