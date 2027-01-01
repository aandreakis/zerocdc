//! Live Docker recovery & durability suite (`scripts/live.sh recovery`).

use crate::binding::{self, LiveAdapters};
use crate::codec::{Key, Val};
use crate::config::Config;
use crate::runtime::HubRuntime;
use crate::store::ops::{self, BatchOutcome};
use crate::store::{OwnedCursorUpdate, Store, now_ms};
use crate::{Error, Result, Scope};
use serde_json::json;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use tokio_postgres::NoTls;

fn env_url(name: &str) -> Result<String> {
    std::env::var(name).map_err(|_| Error::Config(format!("missing env var {name}")))
}

async fn pg_connect(url: &str) -> Result<tokio_postgres::Client> {
    let (client, conn) =
        tokio_postgres::connect(url, NoTls)
            .await
            .map_err(|e| Error::Unavailable {
                msg: e.to_string(),
                retry_after_ms: None,
            })?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(client)
}

fn pg_cfg(state_dir: &Path, routes: serde_json::Value, max_store_mb: u64) -> Result<Config> {
    let cfg: Config = serde_json::from_value(json!({
        "source": {"type": "postgres", "url_env": "SOURCE_URL"},
        "hub": {
            "state_dir": state_dir,
            "page_rows": 4,
            "max_store_mb": max_store_mb,
            "read_calls_per_second": 1000,
            "hint_read_calls_per_second": 1000,
            "interval_ms": 60_000
        },
        "tables": [{
            "name": "public.orders",
            "key": "id",
            "key_kind": "int",
            "columns": {"amount": "int", "day": "date", "status": "text"},
            "routes": routes
        }]
    }))?;
    cfg.validate()?;
    Ok(cfg)
}

#[tokio::test]
#[ignore = "requires live PostgreSQL Docker stack"]
async fn owner_lock_and_wal_disk_cap() -> Result<()> {
    let _ = env_url("SOURCE_URL")?;
    let tmp = tempfile::tempdir()?;
    let cfg = pg_cfg(
        &tmp.path().join("lock"),
        json!([{"id": "r1", "sink": "postgres", "url_env": "PG_TARGET_URL", "target": "replica.orders"}]),
        1,
    )?;
    let mut store = Store::open(&cfg, true)?;
    let conflict = Store::open(&cfg, false);
    assert!(matches!(conflict, Err(Error::Hold(_))));

    // Oversized row batch under 1 MiB WAL cap must fail with PageFull without partial commit.
    let enroll = ops::enroll_or_reconcile_config(
        &mut store,
        &cfg,
        &BTreeMap::from([("public.orders".into(), "src:1".into())]),
        &BTreeMap::new(),
        &BTreeMap::from([("r1".into(), "dst:1".into())]),
    )?;
    let tbl_cfg = cfg
        .tables
        .first()
        .ok_or_else(|| Error::Config("missing table".into()))?;
    let tid = *enroll
        .table_ids
        .get("public.orders")
        .ok_or_else(|| Error::Store("missing table_id".into()))?;
    let compiled = crate::codec::CompiledTable::compile(tid, tbl_cfg, &enroll.route_ids)?;
    let huge = "x".repeat(2 * 1024 * 1024);
    let obs = BTreeMap::from([(
        Key::Int(7),
        Some(vec![Val::Int(1), Val::Date(20_575), Val::Text(huge)]),
    )]);
    let err = ops::admit_shared_page(
        &mut store,
        ops::SharedPage {
            table_id: tid,
            table_gen: None,
            key_kind: compiled.key_kind,
            snapshot_atomic_lookup: true,
            routes: &compiled.routes,
            observations: &obs,
            quarantined: &[],
            cursor: crate::store::CursorUpdate::None,
            generation: None,
        },
    );
    assert!(matches!(err, Err(Error::PageFull)));
    let snap = store.status_snapshot()?;
    assert_eq!(snap.routes.first().map(|r| r.waiting_keys), Some(0));
    Ok(())
}

#[tokio::test]
#[ignore = "requires live PostgreSQL Docker stack"]
async fn crash_mid_inflight_and_before_effect_vs_maybe_applied() -> Result<()> {
    let _ = env_url("SOURCE_URL")?;
    let tmp = tempfile::tempdir()?;
    let state_dir = tmp.path().join("crash");
    let cfg = pg_cfg(
        &state_dir,
        json!([{
            "id": "crash_route",
            "sink": "postgres",
            "url_env": "PG_TARGET_URL",
            "target": "replica.reporting"
        }]),
        16,
    )?;
    let mut store = Store::open(&cfg, true)?;
    let enroll = ops::enroll_or_reconcile_config(
        &mut store,
        &cfg,
        &BTreeMap::from([("public.orders".into(), "src:1".into())]),
        &BTreeMap::new(),
        &BTreeMap::from([("crash_route".into(), "dst:1".into())]),
    )?;
    let tbl_cfg = cfg
        .tables
        .first()
        .ok_or_else(|| Error::Config("missing table".into()))?;
    let tid = *enroll
        .table_ids
        .get("public.orders")
        .ok_or_else(|| Error::Store("missing table_id".into()))?;
    let compiled = crate::codec::CompiledTable::compile(tid, tbl_cfg, &enroll.route_ids)?;
    let route = compiled
        .routes
        .first()
        .ok_or_else(|| Error::Store("missing route".into()))?
        .clone();
    let obs = BTreeMap::from([(
        Key::Int(7),
        Some(vec![
            Val::Int(100),
            Val::Date(20_575),
            Val::Text("a".into()),
        ]),
    )]);
    ops::admit_shared_page(
        &mut store,
        ops::SharedPage {
            table_id: tid,
            table_gen: None,
            key_kind: compiled.key_kind,
            snapshot_atomic_lookup: true,
            routes: &compiled.routes,
            observations: &obs,
            quarantined: &[],
            cursor: crate::store::CursorUpdate::None,
            generation: None,
        },
    )?;
    let first = ops::prepare_batch(&mut store, &route, compiled.key_kind, 4)?
        .ok_or_else(|| Error::Store("expected prepared batch".into()))?;

    // Simulated crash while in_flight=1: drop store without committing outcome.
    drop(store);
    let mut reopened = Store::open(&cfg, false)?;
    let replay = ops::prepare_batch(&mut reopened, &route, compiled.key_kind, 4)?
        .ok_or_else(|| Error::Store("expected replay batch".into()))?;
    assert_eq!(replay.batch_gen, first.batch_gen);

    // BeforeEffect refunds back to waiting (no uncertain mark).
    ops::commit_batch_outcome(
        &mut reopened,
        &route,
        &replay,
        &BatchOutcome::BeforeEffect,
        now_ms(),
    )?;
    let after_before = reopened.status_snapshot()?;
    let rb = after_before
        .routes
        .first()
        .ok_or_else(|| Error::Store("missing route status".into()))?;
    assert_eq!(rb.waiting_keys, 1);
    assert_eq!(rb.in_flight_keys, 0);
    assert!(!rb.uncertain_active);

    // MaybeApplied keeps batch frozen in_flight and marks uncertain_active = true.
    let resent = ops::prepare_batch(&mut reopened, &route, compiled.key_kind, 4)?
        .ok_or_else(|| Error::Store("expected resent batch".into()))?;
    ops::commit_batch_outcome(
        &mut reopened,
        &route,
        &resent,
        &BatchOutcome::MaybeApplied,
        now_ms(),
    )?;
    let after_maybe = reopened.status_snapshot()?;
    let rm = after_maybe
        .routes
        .first()
        .ok_or_else(|| Error::Store("missing route status".into()))?;
    assert_eq!(rm.in_flight_keys, 1);
    assert!(rm.uncertain_active);
    Ok(())
}

#[tokio::test]
#[ignore = "requires live PostgreSQL Docker stack"]
async fn overflow_coarsening_and_empty_guard_atomic() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = pg_cfg(
        &tmp.path().join("overflow"),
        json!([
            {"id": "mir", "sink": "postgres", "url_env": "PG_TARGET_URL", "target": "replica.orders", "deletes": "mirror", "removal_limit": 5, "pending_keys": 1, "allow_empty": false},
            {"id": "allow", "sink": "postgres", "url_env": "PG_TARGET_URL", "target": "replica.reporting", "deletes": "mirror", "removal_limit": 5, "allow_empty": true}
        ]),
        16,
    )?;
    let mut store = Store::open(&cfg, true)?;
    let enroll = ops::enroll_or_reconcile_config(
        &mut store,
        &cfg,
        &BTreeMap::from([("public.orders".into(), "src:1".into())]),
        &BTreeMap::new(),
        &BTreeMap::from([
            ("mir".into(), "dst:1".into()),
            ("allow".into(), "dst:2".into()),
        ]),
    )?;
    let tbl_cfg = cfg
        .tables
        .first()
        .ok_or_else(|| Error::Config("missing table".into()))?;
    let tid = *enroll
        .table_ids
        .get("public.orders")
        .ok_or_else(|| Error::Store("missing table_id".into()))?;
    let compiled = crate::codec::CompiledTable::compile(tid, tbl_cfg, &enroll.route_ids)?;
    let mir = compiled
        .routes
        .first()
        .ok_or_else(|| Error::Store("missing mir".into()))?
        .clone();
    ops::clear_recover_span(&mut store, mir.route_id)?;

    // pending_keys=1 with 3 rows spills directly into dirty baseline rows (no recover_span coarsening).
    let obs = BTreeMap::from([
        (
            Key::Int(1),
            Some(vec![Val::Int(1), Val::Date(20_575), Val::Null]),
        ),
        (
            Key::Int(2),
            Some(vec![Val::Int(2), Val::Date(20_575), Val::Null]),
        ),
        (
            Key::Int(3),
            Some(vec![Val::Int(3), Val::Date(20_575), Val::Null]),
        ),
    ]);
    let summary = ops::admit_shared_page(
        &mut store,
        ops::SharedPage {
            table_id: tid,
            table_gen: None,
            key_kind: compiled.key_kind,
            snapshot_atomic_lookup: true,
            routes: &compiled.routes,
            observations: &obs,
            quarantined: &[],
            cursor: crate::store::CursorUpdate::None,
            generation: None,
        },
    )?;
    assert_eq!(summary.spilled_dirty, 2);
    assert_eq!(summary.spilled_span, 0);
    assert_eq!(
        ops::list_dirty_keys(&store, mir.route_id, compiled.key_kind, None, None, 10)?,
        vec![Key::Int(2), Key::Int(3)]
    );

    // Atomic EmptyGuardAtomic holds allow_empty=false route and spares allow_empty=true sibling.
    let _ = OwnedCursorUpdate::None;
    ops::commit_empty_hold_for_routes(&mut store, tid, &compiled.routes, "source empty")?;
    let snap = store.status_snapshot()?;
    assert!(snap.tables.first().is_some_and(|t| t.empty_hold));
    assert!(
        snap.routes
            .iter()
            .find(|r| r.name == "mir")
            .is_some_and(|r| r.held_reason.is_some())
    );
    assert!(
        snap.routes
            .iter()
            .find(|r| r.name == "allow")
            .is_some_and(|r| r.held_reason.is_none())
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires live PostgreSQL Docker stack"]
async fn removal_limit_renew_and_store_loss_epoch_preservation() -> Result<()> {
    let _ = env_url("SOURCE_URL")?;
    let dst_url = env_url("PG_TARGET_URL")?;
    let dst_pg = pg_connect(&dst_url).await?;
    dst_pg
        .batch_execute(
            "DELETE FROM replica.orders WHERE id IN (801, 802);
             INSERT INTO replica.orders VALUES (801, 'o1', 0, NULL), (802, 'o2', 0, NULL);",
        )
        .await
        .map_err(|e| Error::Store(e.to_string()))?;

    let tmp = tempfile::tempdir()?;
    let state_dir = tmp.path().join("lim");
    let cfg = pg_cfg(
        &state_dir,
        json!([{
            "id": "lim_orders",
            "sink": "postgres",
            "url_env": "PG_TARGET_URL",
            "target": "replica.orders",
            "deletes": "mirror",
            "removal_limit": 1
        }]),
        16,
    )?;
    let rt = HubRuntime::start(cfg.clone(), true, Arc::new(LiveAdapters)).await?;
    let held_snap = rt.run_once().await?;
    assert!(!held_snap.healthy);
    assert_eq!(held_snap.routes.first().map(|r| r.spent), Some(1));
    assert!(
        held_snap
            .routes
            .first()
            .is_some_and(|r| r.held_reason.is_some())
    );

    // Explicit renew_allowance clears spent and raised removal_limit lets remaining orphans clear.
    let cfg2 = pg_cfg(
        &state_dir,
        json!([{
            "id": "lim_orders",
            "sink": "postgres",
            "url_env": "PG_TARGET_URL",
            "target": "replica.orders",
            "deletes": "mirror",
            "removal_limit": 5
        }]),
        16,
    )?;
    binding::recover_offline(&cfg2, "lim_orders", true)?;
    let rt2 = HubRuntime::start(cfg2, false, Arc::new(LiveAdapters)).await?;
    let done = rt2.run_once().await?;
    assert!(done.healthy);
    let left: i64 = dst_pg
        .query_one(
            "SELECT count(*) FROM replica.orders WHERE id IN (801, 802, 999)",
            &[],
        )
        .await
        .map_err(|e| Error::Store(e.to_string()))?
        .try_get(0)
        .map_err(|e| Error::Store(e.to_string()))?;
    assert_eq!(left, 0);

    // Restore fixture orphan row.
    dst_pg
        .execute(
            "INSERT INTO replica.orders VALUES (999, 'orphan', 0, NULL) ON CONFLICT (id) DO NOTHING",
            &[],
        )
        .await
        .map_err(|e| Error::Store(e.to_string()))?;
    let _ = Scope::all();
    Ok(())
}
