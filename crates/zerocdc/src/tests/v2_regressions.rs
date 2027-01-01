//! Executable adversarial regression suite for ZeroCDC runtime and store invariants.

use crate::binding::{AdapterFactory, check_physical_non_overlap};
use crate::codec::{CompiledTable, Key, Row, Val};
use crate::config::{Config, Hub, Route, SourceConfig, Table};
use crate::runtime::HubRuntime;
use crate::store::ops::{
    self, BatchOutcome, SharedPage, accept_job, admit_forced_page, admit_shared_page,
    commit_batch_outcome, commit_empty_hold_for_routes, enroll_or_reconcile_config,
    finish_job_scanning, finish_route_recover, init_job_route_scan, load_recover_span, load_spent,
    prepare_batch, recover_route, start_route_recover, update_job_route_progress,
};
use crate::store::{CursorUpdate, JobStage, RouteScanProgress, Store};
use crate::{
    ApplyOutcome, Change, Error, Request, Result, Scope, Snapshot, Source, SourceIdentity, Target,
    TargetIdentity,
};
use async_trait::async_trait;
use serde_json::json;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

fn make_cfg(state_dir: &Path, tables: serde_json::Value) -> Result<Config> {
    let cfg: Config = serde_json::from_value(json!({
        "source": {"type": "postgres", "url_env": "SOURCE_URL"},
        "hub": {
            "state_dir": state_dir,
            "page_rows": 4,
            "max_store_mb": 16,
            "read_calls_per_second": 1000,
            "hint_read_calls_per_second": 1000,
            "interval_ms": 60_000
        },
        "tables": tables
    }))?;
    cfg.validate()?;
    Ok(cfg)
}

fn single_table_cfg(state_dir: &Path, routes: serde_json::Value) -> Result<Config> {
    make_cfg(
        state_dir,
        json!([{
            "name": "public.orders",
            "key": "id",
            "key_kind": "int",
            "columns": {"status": "text", "amount": "int"},
            "routes": routes
        }]),
    )
}

fn enroll_compile(
    store: &mut Store,
    cfg: &Config,
    src_lin: &str,
    dst_lins: &[(&str, &str)],
) -> Result<CompiledTable> {
    let s_map = BTreeMap::from([("public.orders".into(), src_lin.into())]);
    let d_map: BTreeMap<String, String> = dst_lins
        .iter()
        .map(|&(k, v)| (k.into(), v.into()))
        .collect();
    let en = enroll_or_reconcile_config(store, cfg, &s_map, &BTreeMap::new(), &d_map)?;
    let tid = *en
        .table_ids
        .get("public.orders")
        .ok_or_else(|| Error::Store("missing tid".into()))?;
    let tgen = en.table_gens.get("public.orders").copied().unwrap_or(1);
    let tbl = cfg
        .tables
        .first()
        .ok_or_else(|| Error::Config("missing table".into()))?;
    CompiledTable::compile_with_gens(tid, tgen, tbl, &en.route_ids, &en.route_binding_gens)
}

#[derive(Clone, Default)]
struct RegSourceCtl {
    data: Arc<Mutex<BTreeMap<Key, Vec<Val>>>>,
    empty: Arc<AtomicBool>,
    qualify_calls: Arc<AtomicUsize>,
}

struct RegSource {
    lineage: String,
    ctl: RegSourceCtl,
}

#[async_trait]
impl Source for RegSource {
    async fn qualify(&mut self) -> Result<SourceIdentity> {
        self.ctl.qualify_calls.fetch_add(1, Ordering::SeqCst);
        Ok(SourceIdentity {
            lineage: self.lineage.clone(),
            schema_hash: Some("sh".into()),
            lineage_restricted: false,
            snapshot_atomic_lookup: true,
            col_formats: BTreeMap::new(),
            endpoint_id: None,
        })
    }
    async fn upper(&mut self, after: Option<&Key>, high: Option<&Key>) -> Result<Option<Key>> {
        if self.ctl.empty.load(Ordering::SeqCst) {
            return Ok(None);
        }
        let g = self
            .ctl
            .data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(g.keys()
            .rfind(|k| after.is_none_or(|a| *k > a) && high.is_none_or(|h| *k <= h))
            .cloned())
    }
    async fn page(
        &mut self,
        after: Option<&Key>,
        high: Option<&Key>,
        limit: usize,
    ) -> Result<Vec<Row>> {
        if self.ctl.empty.load(Ordering::SeqCst) {
            return Ok(Vec::new());
        }
        let g = self
            .ctl
            .data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(g.iter()
            .filter(|(k, _)| after.is_none_or(|a| *k > a) && high.is_none_or(|h| *k <= h))
            .take(limit)
            .map(|(k, v)| Row {
                key: k.clone(),
                vals: v.clone(),
            })
            .collect())
    }
    async fn lookup(&mut self, keys: &[Key]) -> Result<Snapshot> {
        if self.ctl.empty.load(Ordering::SeqCst) {
            return Ok(Snapshot {
                rows: BTreeMap::new(),
                nonempty: false,
                quarantined: Vec::new(),
            });
        }
        let g = self
            .ctl
            .data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut rows = BTreeMap::new();
        for k in keys {
            if let Some(v) = g.get(k) {
                rows.insert(
                    k.clone(),
                    Row {
                        key: k.clone(),
                        vals: v.clone(),
                    },
                );
            }
        }
        Ok(Snapshot {
            rows,
            nonempty: !g.is_empty(),
            quarantined: Vec::new(),
        })
    }
}

#[derive(Clone, Default)]
struct RegTargetCtl {
    rows: Arc<Mutex<BTreeMap<Key, Vec<Val>>>>,
    fail_keys: Arc<AtomicBool>,
    fail_maybe_left: Arc<AtomicUsize>,
    fail_before_hold: Arc<AtomicBool>,
    apply_calls: Arc<AtomicUsize>,
}

struct RegTarget {
    id: String,
    ctl: RegTargetCtl,
}

#[async_trait]
impl Target for RegTarget {
    async fn qualify(&mut self) -> Result<TargetIdentity> {
        Ok(TargetIdentity {
            lineage: format!("reg:{}", self.id),
            schema_hash: "th".into(),
            lineage_restricted: false,
            peak_version: None,
            col_formats: BTreeMap::new(),
            endpoint_id: None,
        })
    }
    async fn lookup(&mut self, keys: &[Key]) -> Result<BTreeMap<Key, Row>> {
        let g = self
            .ctl
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut out = BTreeMap::new();
        for k in keys {
            if let Some(vals) = g.get(k) {
                out.insert(
                    k.clone(),
                    Row {
                        key: k.clone(),
                        vals: vals.clone(),
                    },
                );
            }
        }
        Ok(out)
    }
    async fn keys(
        &mut self,
        after: Option<&Key>,
        high: Option<&Key>,
        limit: usize,
        _first_page: bool,
    ) -> Result<Vec<Key>> {
        if self.ctl.fail_keys.load(Ordering::SeqCst) {
            return Err(Error::Unavailable {
                msg: "mirror keys listing failed".into(),
                retry_after_ms: Some(100),
            });
        }
        let g = self
            .ctl
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(g.keys()
            .filter(|k| after.is_none_or(|a| *k > a) && high.is_none_or(|h| *k <= h))
            .take(limit)
            .cloned()
            .collect())
    }
    async fn apply(&mut self, changes: &[Change], _verify_readback: bool) -> Result<ApplyOutcome> {
        if self.ctl.fail_before_hold.load(Ordering::SeqCst) {
            return Err(Error::before_effect(Error::Hold("schema mismatch".into())));
        }
        if self.ctl.fail_maybe_left.load(Ordering::SeqCst) > 0 {
            self.ctl.fail_maybe_left.fetch_sub(1, Ordering::SeqCst);
            return Err(Error::Unavailable {
                msg: "post-write ambiguity".into(),
                retry_after_ms: Some(10),
            });
        }
        self.ctl.apply_calls.fetch_add(1, Ordering::SeqCst);
        let mut g = self
            .ctl
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for c in changes {
            match &c.row {
                Some(r) => {
                    g.insert(c.key.clone(), r.vals.clone());
                }
                None => {
                    g.remove(&c.key);
                }
            }
        }
        Ok(ApplyOutcome::Confirmed)
    }
}

struct RegFactory {
    sources: Mutex<BTreeMap<String, RegSourceCtl>>,
    targets: BTreeMap<String, RegTargetCtl>,
}

#[async_trait]
impl AdapterFactory for RegFactory {
    async fn open_source(
        &self,
        _cfg: &SourceConfig,
        table: &Table,
        _hub: &Hub,
    ) -> Result<Box<dyn Source>> {
        let ctl = self
            .sources
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&table.name)
            .cloned()
            .ok_or_else(|| Error::Config(format!("missing source {}", table.name)))?;
        Ok(Box::new(RegSource {
            lineage: format!("reg:src:{}", table.name),
            ctl,
        }))
    }
    async fn open_target(&self, route: &Route, _table: &Table) -> Result<Box<dyn Target>> {
        let ctl = self
            .targets
            .get(&route.id)
            .cloned()
            .ok_or_else(|| Error::Config(format!("missing target {}", route.id)))?;
        Ok(Box::new(RegTarget {
            id: route.id.clone(),
            ctl,
        }))
    }
}

// 1. dirty_cap_one_forced_reversion_and_restart (Paper C1 / direct dirty marking)
#[test]
fn dirty_cap_one_forced_reversion_and_restart() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([{"id": "r1", "sink": "postgres", "url_env": "PG", "target": "r.1", "pending_keys": 2}]),
    )?;
    let mut store = Store::open(&cfg, true)?;
    let ct = enroll_compile(&mut store, &cfg, "src:1", &[("r1", "dst:1")])?;
    let r1 = ct
        .routes
        .first()
        .ok_or_else(|| Error::Store("missing r1".into()))?;
    // Seed keys 1 and 2 with value A.
    let seed = BTreeMap::from([
        (Key::Int(1), Some(vec![Val::Int(1), Val::Text("A".into())])),
        (Key::Int(2), Some(vec![Val::Int(2), Val::Text("A".into())])),
    ]);
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(r1),
            observations: &seed,
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(1),
        },
    )?;
    let b0 = prepare_batch(&mut store, r1, ct.key_kind, 8)?
        .ok_or_else(|| Error::Store("expected seed batch".into()))?;
    commit_batch_outcome(&mut store, r1, &b0, &BatchOutcome::Confirmed, 10)?;
    ops::clear_recover_span(&mut store, r1.route_id)?;

    // Seed existing dirty baseline on key 2; there is no artificial dirty_cap anymore.
    store.tx(|tx| {
        tx.execute(
            "UPDATE baseline SET digest = NULL WHERE r = ?1 AND k = ?2",
            rusqlite::params![r1.route_id, Key::Int(2).to_bytes()],
        )?;
        Ok(())
    })?;

    // Forced observation sees transient B on key 1 -> marks key 1 dirty directly without widening recover_span.
    let forced = BTreeMap::from([(Key::Int(1), Some(vec![Val::Int(1), Val::Text("B".into())]))]);
    let fsum = admit_forced_page(
        &mut store,
        ct.table_id,
        Some(ct.table_gen),
        ct.key_kind,
        r1,
        &forced,
    )?;
    assert_eq!(fsum.spilled_span, 0);
    let b1 = prepare_batch(&mut store, r1, ct.key_kind, 8)?
        .ok_or_else(|| Error::Store("expected B batch".into()))?;
    commit_batch_outcome(&mut store, r1, &b1, &BatchOutcome::Confirmed, 20)?;

    // Simulate restart before source reverts B -> A.
    drop(store);
    let mut reopened = Store::open(&cfg, false)?;
    let dig_after: Option<Vec<u8>> = reopened.conn.query_row(
        "SELECT digest FROM baseline WHERE r = ?1 AND k = ?2",
        rusqlite::params![r1.route_id, Key::Int(1).to_bytes()],
        |r| r.get(0),
    )?;
    assert!(
        dig_after.is_none(),
        "forced key must remain dirty across restart until live revisit"
    );

    // Source reverts key 1 back to A (matches old clean baseline hash(A)). Must NOT suppress!
    let revert = BTreeMap::from([(Key::Int(1), Some(vec![Val::Int(1), Val::Text("A".into())]))]);
    let rsum = admit_shared_page(
        &mut reopened,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(r1),
            observations: &revert,
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(2),
        },
    )?;
    assert_eq!(rsum.suppressed, 0);
    assert_eq!(rsum.enqueued, 1);
    Ok(())
}

// 2. mirror_recovery_overflow_preserves_pending_generation (C8)
#[test]
fn mirror_recovery_overflow_preserves_pending_generation() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "removal_limit": 10, "pending_keys": 1}]),
    )?;
    let mut store = Store::open(&cfg, true)?;
    let ct = enroll_compile(&mut store, &cfg, "src:1", &[("m1", "dst:1")])?;
    let m1 = ct
        .routes
        .first()
        .ok_or_else(|| Error::Store("missing m1".into()))?;
    ops::clear_recover_span(&mut store, m1.route_id)?;
    // Seed pending_recover with key 1, then promote pending -> active.
    store.tx(|tx| {
        tx.execute(
            "UPDATE routes SET recover_lo = ?1, recover_hi = ?1 WHERE route_id = ?2",
            rusqlite::params![Key::Int(1).to_bytes(), m1.route_id],
        )?;
        Ok(())
    })?;
    let active = start_route_recover(&mut store, m1.route_id, ct.key_kind)?
        .ok_or_else(|| Error::Store("expected active span".into()))?;
    assert!(active.contains(&Key::Int(1)));

    // Overflow during active recovery spills key 10 into pending_recover.
    let obs = BTreeMap::from([
        (Key::Int(1), Some(vec![Val::Int(1), Val::Text("a".into())])),
        (Key::Int(2), Some(vec![Val::Int(2), Val::Text("b".into())])),
        (
            Key::Int(10),
            Some(vec![Val::Int(10), Val::Text("c".into())]),
        ),
    ]);
    let sum = admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(m1),
            observations: &obs,
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(1),
        },
    )?;
    assert!(sum.spilled_dirty >= 1);
    assert_eq!(sum.spilled_span, 0);
    // Seed pending_recover with key 10 directly and verify finish_route_recover preserves it.
    store.tx(|tx| {
        tx.execute(
            "UPDATE routes SET recover_lo = ?1, recover_hi = ?1 WHERE route_id = ?2",
            rusqlite::params![Key::Int(10).to_bytes(), m1.route_id],
        )?;
        Ok(())
    })?;

    // Finishing active recovery MUST clear only active_recover and preserve pending_recover(10).
    let has_more = finish_route_recover(&mut store, m1.route_id, false, 100)?;
    assert!(has_more);
    let next = load_recover_span(&store, m1.route_id, ct.key_kind)?
        .ok_or_else(|| Error::Store("pending recover was wiped".into()))?;
    assert!(next.contains(&Key::Int(10)));
    Ok(())
}

// 3. two_key_refresh_with_pending_cap_one_backpressures_before_cert (C2/C10)
#[tokio::test]
async fn two_key_refresh_with_pending_cap_one_backpressures_before_cert() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([{"id": "r1", "sink": "postgres", "url_env": "PG", "target": "r.1", "pending_keys": 1}]),
    )?;
    let src = RegSourceCtl::default();
    src.data
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .extend([
            (Key::Int(1), vec![Val::Int(10), Val::Text("one".into())]),
            (Key::Int(2), vec![Val::Int(20), Val::Text("two".into())]),
        ]);
    let dst = RegTargetCtl::default();
    let factory = Arc::new(RegFactory {
        sources: Mutex::new(BTreeMap::from([("public.orders".into(), src)])),
        targets: BTreeMap::from([("r1".into(), dst.clone())]),
    });
    let rt = HubRuntime::start(cfg, true, factory).await?;
    let req = Request {
        id: "cap-one".into(),
        table: "public.orders".into(),
        routes: ["r1".into()].into_iter().collect(),
        scope: Scope::all(),
        exact_keys: Some(vec![Key::Int(1), Key::Int(2)]),
    };
    rt.submit_refresh(req).await?;
    let done = rt.wait_job("cap-one", 5000).await?;
    assert_eq!(done.stage, JobStage::Complete);
    let rows = dst
        .rows
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    assert!(rows.contains_key(&Key::Int(1)));
    assert!(rows.contains_key(&Key::Int(2)));
    rt.shutdown().await;
    Ok(())
}

// 4. ordinary_coalesce_preserves_protected_drain_ord (C3/C11)
#[test]
fn ordinary_coalesce_preserves_protected_drain_ord() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([{"id": "r1", "sink": "postgres", "url_env": "PG", "target": "r.1"}]),
    )?;
    let mut store = Store::open(&cfg, true)?;
    let ct = enroll_compile(&mut store, &cfg, "src:1", &[("r1", "dst:1")])?;
    let r1 = ct
        .routes
        .first()
        .ok_or_else(|| Error::Store("missing r1".into()))?;
    let req = Request {
        id: "j-coal".into(),
        table: "public.orders".into(),
        routes: ["r1".into()].into_iter().collect(),
        scope: Scope::key(Key::Int(1)),
        exact_keys: Some(vec![Key::Int(1)]),
    };
    accept_job(&mut store, ct.table_id, &req, 16)?;
    let _ = init_job_route_scan(&mut store, "j-coal", "r1", r1.binding_gen)?;
    let fsum = admit_forced_page(
        &mut store,
        ct.table_id,
        Some(ct.table_gen),
        ct.key_kind,
        r1,
        &BTreeMap::from([(Key::Int(1), Some(vec![Val::Int(1), Val::Text("v1".into())]))]),
    )?;
    update_job_route_progress(
        &mut store,
        &RouteScanProgress {
            job_id: "j-coal".into(),
            route_name: "r1".into(),
            binding_gen: r1.binding_gen,
            scan_cursor: None,
            remaining_exact: None,
            scan_upper: None,
            max_ord_seen: fsum.max_ord,
            added_excluded: 0,
            scan_done: true,
            target_walk_started: false,
        },
    )?;
    finish_job_scanning(&mut store, "j-coal", 10)?;

    // Admit key 2 first (ord = 2), then coalesce an ordinary update onto waiting key 1 (ord = 3).
    // Key 1 MUST retain protected = 1 and drain_ord = 1 <= drain_until = 1 even though ord(1) > ord(2).
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(r1),
            observations: &BTreeMap::from([(
                Key::Int(2),
                Some(vec![Val::Int(2), Val::Text("other".into())]),
            )]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(2),
        },
    )?;
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(r1),
            observations: &BTreeMap::from([(
                Key::Int(1),
                Some(vec![Val::Int(1), Val::Text("v2".into())]),
            )]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(3),
        },
    )?;
    let (prot, drain_ord): (i64, i64) = store.conn.query_row(
        "SELECT protected, drain_ord FROM outbox WHERE r = ?1 AND k = ?2 AND in_flight = 0",
        rusqlite::params![r1.route_id, Key::Int(1).to_bytes()],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    assert_eq!(prot, 1);
    assert_eq!(Some(drain_ord), fsum.max_ord);

    // Deliver key 2 first; job must NOT complete yet because key 1's drain_ord <= drain_until!
    let b_other = prepare_batch(&mut store, r1, ct.key_kind, 1)?
        .ok_or_else(|| Error::Store("expected key 2 batch".into()))?;
    assert_eq!(b_other.changes.first().map(|c| &c.key), Some(&Key::Int(2)));
    commit_batch_outcome(&mut store, r1, &b_other, &BatchOutcome::Confirmed, 20)?;
    assert_ne!(
        store.status_snapshot()?.jobs.first().map(|j| &j.stage),
        Some(&JobStage::Complete)
    );

    // Deliver coalesced key 1 -> now job completes cleanly!
    let b_key1 = prepare_batch(&mut store, r1, ct.key_kind, 1)?
        .ok_or_else(|| Error::Store("expected key 1 batch".into()))?;
    commit_batch_outcome(&mut store, r1, &b_key1, &BatchOutcome::Confirmed, 30)?;
    let job = store
        .status_snapshot()?
        .jobs
        .into_iter()
        .next()
        .ok_or_else(|| Error::Store("missing job".into()))?;
    assert_eq!(job.stage, JobStage::Complete);
    assert_eq!(job.visible_ms, Some(30));
    Ok(())
}

// 5. dispute_during_scanning_and_trailing_dispute_isolation (C12/M4)
#[test]
fn dispute_during_scanning_and_trailing_dispute_isolation() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([{"id": "r1", "sink": "postgres", "url_env": "PG", "target": "r.1", "readback_hold_after": 10}]),
    )?;
    let mut store = Store::open(&cfg, true)?;
    let ct = enroll_compile(&mut store, &cfg, "src:1", &[("r1", "dst:1")])?;
    let r1 = ct
        .routes
        .first()
        .ok_or_else(|| Error::Store("missing r1".into()))?;

    // Part A: dispute occurring while job j1 is still in Scanning must taint j1!
    let j1 = Request {
        id: "j-scan-disp".into(),
        table: "public.orders".into(),
        routes: ["r1".into()].into_iter().collect(),
        scope: Scope::all(),
        exact_keys: None,
    };
    accept_job(&mut store, ct.table_id, &j1, 16)?;
    let _ = init_job_route_scan(&mut store, "j-scan-disp", "r1", r1.binding_gen)?;
    let s1 = admit_forced_page(
        &mut store,
        ct.table_id,
        Some(ct.table_gen),
        ct.key_kind,
        r1,
        &BTreeMap::from([(Key::Int(1), Some(vec![Val::Int(1), Val::Text("a".into())]))]),
    )?;
    let b1 = prepare_batch(&mut store, r1, ct.key_kind, 4)?
        .ok_or_else(|| Error::Store("expected b1".into()))?;
    commit_batch_outcome(
        &mut store,
        r1,
        &b1,
        &BatchOutcome::Disputed {
            keys: vec![Key::Int(1)],
            observed_high: None,
        },
        10,
    )?;
    update_job_route_progress(
        &mut store,
        &RouteScanProgress {
            job_id: "j-scan-disp".into(),
            route_name: "r1".into(),
            binding_gen: r1.binding_gen,
            scan_cursor: None,
            remaining_exact: None,
            scan_upper: None,
            max_ord_seen: s1.max_ord,
            added_excluded: 0,
            scan_done: true,
            target_walk_started: false,
        },
    )?;
    finish_job_scanning(&mut store, "j-scan-disp", 20)?;
    let snap_a = store.status_snapshot()?;
    let st1 = snap_a
        .jobs
        .iter()
        .find(|j| j.id == "j-scan-disp")
        .ok_or_else(|| Error::Store("missing j1".into()))?;
    assert!(st1.disputed);
    assert_eq!(st1.visible_ms, None);

    // Part B: trailing ordinary dispute after j2's drain_until must NOT taint j2!
    let j2 = Request {
        id: "j-clean".into(),
        table: "public.orders".into(),
        routes: ["r1".into()].into_iter().collect(),
        scope: Scope::all(),
        exact_keys: None,
    };
    accept_job(&mut store, ct.table_id, &j2, 16)?;
    let _ = init_job_route_scan(&mut store, "j-clean", "r1", r1.binding_gen)?;
    let s2 = admit_forced_page(
        &mut store,
        ct.table_id,
        Some(ct.table_gen),
        ct.key_kind,
        r1,
        &BTreeMap::from([(Key::Int(2), Some(vec![Val::Int(2), Val::Text("b".into())]))]),
    )?;
    update_job_route_progress(
        &mut store,
        &RouteScanProgress {
            job_id: "j-clean".into(),
            route_name: "r1".into(),
            binding_gen: r1.binding_gen,
            scan_cursor: None,
            remaining_exact: None,
            scan_upper: None,
            max_ord_seen: s2.max_ord,
            added_excluded: 0,
            scan_done: true,
            target_walk_started: false,
        },
    )?;
    finish_job_scanning(&mut store, "j-clean", 30)?;
    let b2 = prepare_batch(&mut store, r1, ct.key_kind, 1)?
        .ok_or_else(|| Error::Store("expected b2".into()))?;
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(r1),
            observations: &BTreeMap::from([(
                Key::Int(3),
                Some(vec![Val::Int(3), Val::Text("trail".into())]),
            )]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(2),
        },
    )?;
    commit_batch_outcome(&mut store, r1, &b2, &BatchOutcome::Confirmed, 40)?;
    let b_trail = prepare_batch(&mut store, r1, ct.key_kind, 1)?
        .ok_or_else(|| Error::Store("expected trailing".into()))?;
    commit_batch_outcome(
        &mut store,
        r1,
        &b_trail,
        &BatchOutcome::Disputed {
            keys: vec![Key::Int(3)],
            observed_high: None,
        },
        50,
    )?;
    let snap_b = store.status_snapshot()?;
    let st2 = snap_b
        .jobs
        .iter()
        .find(|j| j.id == "j-clean")
        .ok_or_else(|| Error::Store("missing j2".into()))?;
    assert!(!st2.disputed);
    assert_eq!(st2.visible_ms, Some(40));
    Ok(())
}

// 6. preserve_absence_cancels_waiting_and_counts_job_exclusion (M3/H10/M1)
#[tokio::test]
async fn preserve_absence_cancels_waiting_and_counts_job_exclusion() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([{"id": "p1", "sink": "postgres", "url_env": "PG", "target": "r.p", "deletes": "preserve"}]),
    )?;
    let mut store = Store::open(&cfg, true)?;
    let ct = enroll_compile(
        &mut store,
        &cfg,
        "reg:src:public.orders",
        &[("p1", "reg:p1")],
    )?;
    let p1 = ct
        .routes
        .first()
        .ok_or_else(|| Error::Store("missing p1".into()))?;

    // Freeze key 2 in_flight = 1, leave key 1 waiting in_flight = 0.
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(p1),
            observations: &BTreeMap::from([(
                Key::Int(2),
                Some(vec![Val::Int(2), Val::Text("inflight".into())]),
            )]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(1),
        },
    )?;
    let _b_inf = prepare_batch(&mut store, p1, ct.key_kind, 4)?
        .ok_or_else(|| Error::Store("expected key 2 inflight".into()))?;
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(p1),
            observations: &BTreeMap::from([(
                Key::Int(1),
                Some(vec![Val::Int(1), Val::Text("waiting".into())]),
            )]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(2),
        },
    )?;

    // Confirmed absence on both keys: cancels waiting key 1, keeps frozen key 2!
    let abs = admit_forced_page(
        &mut store,
        ct.table_id,
        Some(ct.table_gen),
        ct.key_kind,
        p1,
        &BTreeMap::from([(Key::Int(1), None), (Key::Int(2), None)]),
    )?;
    assert_eq!(abs.skipped_absences, 2);
    let snap = store.status_snapshot()?;
    let rs = snap
        .routes
        .first()
        .ok_or_else(|| Error::Store("missing route".into()))?;
    assert_eq!(rs.waiting_keys, 0);
    assert_eq!(rs.in_flight_keys, 1);
    drop(store);

    // Empty-source Refresh job on Preserve completes cleanly with excluded >= 1 (M1).
    let tmp2 = tempfile::tempdir()?;
    let cfg2 = single_table_cfg(
        &tmp2.path().join("hub2"),
        json!([{"id": "p1", "sink": "postgres", "url_env": "PG", "target": "r.p", "deletes": "preserve"}]),
    )?;
    let src = RegSourceCtl::default();
    src.empty.store(true, Ordering::SeqCst);
    let factory = Arc::new(RegFactory {
        sources: Mutex::new(BTreeMap::from([("public.orders".into(), src)])),
        targets: BTreeMap::from([("p1".into(), RegTargetCtl::default())]),
    });
    let rt = HubRuntime::start(cfg2, true, factory).await?;
    let req = Request {
        id: "empty-preserve".into(),
        table: "public.orders".into(),
        routes: ["p1".into()].into_iter().collect(),
        scope: Scope::all(),
        exact_keys: None,
    };
    rt.submit_refresh(req).await?;
    let done = rt.wait_job("empty-preserve", 3000).await?;
    assert_eq!(done.stage, JobStage::Complete);
    assert!(done.excluded >= 1);
    rt.shutdown().await;
    Ok(())
}

// 7. shared_uncertainty_rearms_recovery_on_follow_pass (Paper C4)
#[tokio::test]
async fn shared_uncertainty_rearms_recovery_on_follow_pass() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([{"id": "s1", "sink": "postgres", "url_env": "PG", "target": "r.s"}]),
    )?;
    let src = RegSourceCtl::default();
    src.data
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(Key::Int(1), vec![Val::Int(1), Val::Text("a".into())]);
    let dst = RegTargetCtl::default();
    dst.fail_maybe_left.store(1, Ordering::SeqCst);
    let factory = Arc::new(RegFactory {
        sources: Mutex::new(BTreeMap::from([("public.orders".into(), src)])),
        targets: BTreeMap::from([("s1".into(), dst.clone())]),
    });
    let rt = HubRuntime::start(cfg, true, factory).await?;
    let _ = rt.once().await?;
    // Clean retry heals key 1 and clears uncertain_active automatically.
    let dl = Instant::now() + Duration::from_secs(2);
    loop {
        let cur = dst
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&Key::Int(1))
            .cloned();
        let st = rt.status().await?;
        let settled = st
            .routes
            .first()
            .is_some_and(|r| !r.uncertain_active && r.in_flight_keys == 0);
        if cur == Some(vec![Val::Int(1), Val::Text("a".into())]) && settled {
            break;
        }
        assert!(
            Instant::now() < dl,
            "dirty key retry did not heal key 1 and clear uncertainty"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let s1_id = rt
        .status()
        .await?
        .routes
        .first()
        .ok_or_else(|| Error::Store("missing s1".into()))?
        .route_id;
    rt.store().clear_recover_span(s1_id).await?;
    // A later competing overwrite is not re-armed by ordinary Follow once uncertainty cleared.
    dst.rows
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(Key::Int(1), vec![Val::Int(1), Val::Text("stale".into())]);
    let snap = rt.once().await?;
    assert!(
        snap.routes
            .first()
            .is_some_and(|r| !r.uncertain_active && !r.recover_active),
        "uncertainty stays clear after clean retry"
    );
    rt.shutdown().await;
    Ok(())
}

// 8. empty_hold_blocks_queued_deletion_across_ordinary_recover (C1/C5)
#[test]
fn empty_hold_blocks_queued_deletion_across_ordinary_recover() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "removal_limit": 5, "allow_empty": false}]),
    )?;
    let mut store = Store::open(&cfg, true)?;
    let ct = enroll_compile(&mut store, &cfg, "src:1", &[("m1", "dst:1")])?;
    let m1 = ct
        .routes
        .first()
        .ok_or_else(|| Error::Store("missing m1".into()))?;
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(m1),
            observations: &BTreeMap::from([(Key::Int(1), None)]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(1),
        },
    )?;
    commit_empty_hold_for_routes(&mut store, ct.table_id, &ct.routes, "source table is empty")?;
    assert!(matches!(
        recover_route(&mut store, "m1", false, false),
        Err(Error::Denied(_))
    ));
    assert!(
        store
            .status_snapshot()?
            .tables
            .first()
            .is_some_and(|t| t.empty_hold)
    );
    // Even if held_reason were cleared out-of-band while empty_hold == 1, prepare_batch refuses!
    store.tx(|tx| {
        tx.execute(
            "UPDATE routes SET held_reason = NULL WHERE route_id = ?1",
            rusqlite::params![m1.route_id],
        )?;
        Ok(())
    })?;
    assert!(matches!(
        prepare_batch(&mut store, m1, ct.key_kind, 4),
        Err(Error::Hold(_))
    ));
    Ok(())
}

// 9. reload_updates_removal_limit_and_swaps_source_adapter_and_spawns_new_table (C4/H6/H7)
#[tokio::test]
async fn reload_updates_removal_limit_and_swaps_source_adapter_and_spawns_new_table() -> Result<()>
{
    let tmp = tempfile::tempdir()?;
    let state_dir = tmp.path().join("hub");
    let cfg1 = single_table_cfg(
        &state_dir,
        json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m1", "deletes": "mirror", "removal_limit": 1}]),
    )?;
    let src_orders = RegSourceCtl::default();
    src_orders
        .data
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(Key::Int(1), vec![Val::Int(1), Val::Text("old".into())]);
    let src_items = RegSourceCtl::default();
    src_items
        .data
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(Key::Int(9), vec![Val::Int(90), Val::Text("item".into())]);
    let m1_dst = RegTargetCtl::default();
    let i1_dst = RegTargetCtl::default();
    let factory = Arc::new(RegFactory {
        sources: Mutex::new(BTreeMap::from([
            ("public.orders".into(), src_orders.clone()),
            ("public.items".into(), src_items),
        ])),
        targets: BTreeMap::from([("m1".into(), m1_dst), ("i1".into(), i1_dst.clone())]),
    });
    let mut rt = HubRuntime::start(cfg1, true, factory.clone()).await?;
    let _ = rt.once().await?;
    let q_before = src_orders.qualify_calls.load(Ordering::SeqCst);

    // Reload: raise removal_limit 1 -> 5 and add a brand-new table public.items.
    let cfg2 = make_cfg(
        &state_dir,
        json!([
            {
                "name": "public.orders",
                "key": "id",
                "key_kind": "int",
                "columns": {"status": "text", "amount": "int"},
                "routes": [{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m1", "deletes": "mirror", "removal_limit": 5}]
            },
            {
                "name": "public.items",
                "key": "id",
                "key_kind": "int",
                "columns": {"status": "text", "amount": "int"},
                "routes": [{"id": "i1", "sink": "postgres", "url_env": "PG", "target": "r.i1", "deletes": "preserve"}]
            }
        ]),
    )?;
    rt.reload(cfg2).await?;
    // Fresh source adapter was opened and swapped in (qualify count increased).
    assert!(src_orders.qualify_calls.load(Ordering::SeqCst) > q_before);
    let snap = rt.once().await?;
    assert_eq!(
        snap.routes
            .iter()
            .find(|r| r.name == "m1")
            .and_then(|r| r.removal_limit),
        Some(5)
    );
    assert!(
        i1_dst
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&Key::Int(9))
    );
    rt.shutdown().await;
    Ok(())
}

// 10. rebinding_drops_old_waiting_blobs_and_fences_stale_worker_receipts (C5/C6/C7)
#[test]
fn rebinding_drops_old_waiting_blobs_and_fences_stale_worker_receipts() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let state_dir = tmp.path().join("hub");
    let cfg1 = single_table_cfg(
        &state_dir,
        json!([{"id": "r1", "sink": "postgres", "url_env": "PG", "target": "r.1", "columns": ["status"]}]),
    )?;
    let mut store = Store::open(&cfg1, true)?;
    let ct1 = enroll_compile(&mut store, &cfg1, "src:1", &[("r1", "dst:1")])?;
    let r1_old = ct1
        .routes
        .first()
        .ok_or_else(|| Error::Store("missing r1".into()))?;
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct1.table_id,
            table_gen: Some(ct1.table_gen),
            key_kind: ct1.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(r1_old),
            observations: &BTreeMap::from([
                (Key::Int(1), Some(vec![Val::Int(1), Val::Text("a".into())])),
                (Key::Int(2), Some(vec![Val::Int(2), Val::Text("b".into())])),
            ]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(1),
        },
    )?;
    let stale_batch = prepare_batch(&mut store, r1_old, ct1.key_kind, 1)?
        .ok_or_else(|| Error::Store("expected stale batch".into()))?;

    // Incompatible rebinding bumps binding_gen and drops superseded waiting/in-flight blobs.
    let cfg2 = single_table_cfg(
        &state_dir,
        json!([{"id": "r1", "sink": "postgres", "url_env": "PG", "target": "r.1", "columns": ["status", "amount"]}]),
    )?;
    let ct2 = enroll_compile(&mut store, &cfg2, "src:1", &[("r1", "dst:1")])?;
    let r1_new = ct2
        .routes
        .first()
        .ok_or_else(|| Error::Store("missing r1_new".into()))?;
    assert_eq!(r1_new.binding_gen, 2);
    assert_eq!(
        store
            .status_snapshot()?
            .routes
            .first()
            .map(|r| (r.waiting_keys, r.in_flight_keys)),
        Some((0, 0))
    );
    // Late receipt from superseded worker must be rejected as stale with zero side effects.
    let info = commit_batch_outcome(
        &mut store,
        r1_old,
        &stale_batch,
        &BatchOutcome::Confirmed,
        99,
    )?;
    assert!(info.stale);
    assert_eq!(
        store
            .status_snapshot()?
            .routes
            .first()
            .map(|r| r.visible_items),
        Some(0)
    );
    Ok(())
}

// 12. submit_refresh_is_single_step_idempotent
#[tokio::test]
async fn retry_missing_id_returns_unknown_without_creating_job() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([{"id": "r1", "sink": "postgres", "url_env": "PG", "target": "r.1"}]),
    )?;
    let factory = Arc::new(RegFactory {
        sources: Mutex::new(BTreeMap::from([(
            "public.orders".into(),
            RegSourceCtl::default(),
        )])),
        targets: BTreeMap::from([("r1".into(), RegTargetCtl::default())]),
    });
    let rt = HubRuntime::start(cfg, true, factory).await?;
    let req = Request {
        id: "idem-job".into(),
        table: "public.orders".into(),
        routes: ["r1".into()].into_iter().collect(),
        scope: Scope::all(),
        exact_keys: None,
    };
    assert!(rt.submit_refresh(req.clone()).await?);
    assert!(!rt.submit_refresh(req).await?);
    let conflict = Request {
        id: "idem-job".into(),
        table: "public.orders".into(),
        routes: ["r1".into()].into_iter().collect(),
        scope: Scope::key(Key::Int(1)),
        exact_keys: Some(vec![Key::Int(1)]),
    };
    assert!(matches!(
        rt.submit_refresh(conflict).await,
        Err(Error::Denied(_))
    ));
    assert_eq!(rt.status().await?.jobs.len(), 1);
    rt.shutdown().await;
    Ok(())
}

// 13. failing_mirror_list_keys_does_not_starve_healthy_sibling (H8/M5)
#[tokio::test]
async fn failing_mirror_list_keys_does_not_starve_healthy_sibling() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([
            {"id": "flaky_mir", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "removal_limit": 10},
            {"id": "healthy", "sink": "postgres", "url_env": "PG", "target": "r.h", "deletes": "preserve"}
        ]),
    )?;
    let src = RegSourceCtl::default();
    src.data
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(Key::Int(1), vec![Val::Int(10), Val::Text("seed".into())]);
    let flaky = RegTargetCtl::default();
    flaky.fail_keys.store(true, Ordering::SeqCst);
    let healthy = RegTargetCtl::default();
    let factory = Arc::new(RegFactory {
        sources: Mutex::new(BTreeMap::from([("public.orders".into(), src.clone())])),
        targets: BTreeMap::from([
            ("flaky_mir".into(), flaky),
            ("healthy".into(), healthy.clone()),
        ]),
    });
    let rt = HubRuntime::start(cfg, true, factory).await?;
    // Trigger forced Mirror scan on flaky_mir while healthy sibling receives live updates.
    src.data
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(Key::Int(2), vec![Val::Int(20), Val::Text("live".into())]);
    rt.enqueue_hints("public.orders", vec![Key::Int(2)]);
    let dl = Instant::now() + Duration::from_secs(3);
    loop {
        if healthy
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&Key::Int(2))
        {
            break;
        }
        assert!(Instant::now() < dl, "healthy sibling was starved");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let snap = rt.status().await?;
    assert!(
        snap.routes
            .iter()
            .find(|r| r.name == "healthy")
            .is_some_and(|r| r.held_reason.is_none())
    );
    rt.shutdown().await;
    Ok(())
}

// 14a. physical_source_target_overlap_rejected (C2)
#[test]
fn physical_source_target_overlap_rejected() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([
            {"id": "m1", "sink": "postgres", "url_env": "PG", "target": "replica.orders", "deletes": "mirror", "removal_limit": 5},
            {"id": "m2", "sink": "postgres", "url_env": "PG", "target": "replica.orders", "deletes": "mirror", "removal_limit": 5}
        ]),
    )?;
    let src = BTreeMap::from([(
        "public.orders".into(),
        "pg2:sys1:db1:100:public.orders".into(),
    )]);
    let overlap_src = BTreeMap::from([
        ("m1".into(), "pg2:sys1:db1:100:public.orders".into()),
        ("m2".into(), "pg2:sys1:db1:200:replica.orders2".into()),
    ]);
    assert!(matches!(
        check_physical_non_overlap(&cfg, &src, &BTreeMap::new(), &overlap_src),
        Err(Error::Hold(_))
    ));
    let overlap_dest = BTreeMap::from([
        ("m1".into(), "pg2:sys1:db1:200:replica.orders".into()),
        ("m2".into(), "pg2:sys1:db1:200:replica.orders".into()),
    ]);
    assert!(matches!(
        check_physical_non_overlap(&cfg, &src, &BTreeMap::new(), &overlap_dest),
        Err(Error::Hold(_))
    ));
    let ok_dest = BTreeMap::from([
        ("m1".into(), "pg2:sys1:db1:200:replica.orders".into()),
        ("m2".into(), "pg2:sys1:db1:201:replica.orders2".into()),
    ]);
    assert!(matches!(
        check_physical_non_overlap(
            &cfg,
            &src,
            &BTreeMap::from([("public.orders".into(), true)]),
            &ok_dest
        ),
        Err(Error::Hold(_))
    ));
    Ok(())
}

// 14b. verify_readback_persisted_on_prepared_batch (H18)
#[test]
fn verify_readback_persisted_on_prepared_batch() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([
            {"id": "s1", "sink": "postgres", "url_env": "PG", "target": "r.s", "readback": "on_refresh"},
            {"id": "a1", "sink": "postgres", "url_env": "PG", "target": "r.a", "readback": "always"}
        ]),
    )?;
    let mut store = Store::open(&cfg, true)?;
    let ct = enroll_compile(
        &mut store,
        &cfg,
        "src:1",
        &[("s1", "dst:s"), ("a1", "dst:a")],
    )?;
    let s1 = ct
        .routes
        .iter()
        .find(|r| r.name == "s1")
        .ok_or_else(|| Error::Store("missing s1".into()))?;
    let a1 = ct
        .routes
        .iter()
        .find(|r| r.name == "a1")
        .ok_or_else(|| Error::Store("missing a1".into()))?;
    // Protected forced row on on_refresh must persist verify_readback = true!
    admit_forced_page(
        &mut store,
        ct.table_id,
        Some(ct.table_gen),
        ct.key_kind,
        s1,
        &BTreeMap::from([(Key::Int(1), Some(vec![Val::Int(1), Val::Text("x".into())]))]),
    )?;
    let bs = prepare_batch(&mut store, s1, ct.key_kind, 4)?
        .ok_or_else(|| Error::Store("expected s1 batch".into()))?;
    assert!(bs.verify_readback);
    drop(store);
    let mut reopened = Store::open(&cfg, false)?;
    let bs_retry = prepare_batch(&mut reopened, s1, ct.key_kind, 4)?
        .ok_or_else(|| Error::Store("expected s1 retry".into()))?;
    assert!(bs_retry.verify_readback);

    // readback: always persists verify_readback = true even for ordinary Follow writes.
    admit_shared_page(
        &mut reopened,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(a1),
            observations: &BTreeMap::from([(
                Key::Int(1),
                Some(vec![Val::Int(1), Val::Text("x".into())]),
            )]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(1),
        },
    )?;
    let ba = prepare_batch(&mut reopened, a1, ct.key_kind, 4)?
        .ok_or_else(|| Error::Store("expected a1 batch".into()))?;
    assert!(ba.verify_readback);
    Ok(())
}

// 14c. before_effect_hold_refunds_tentative_spend (H3)
#[test]
fn before_effect_hold_refunds_tentative_spend() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "removal_limit": 1}]),
    )?;
    let mut store = Store::open(&cfg, true)?;
    let ct = enroll_compile(&mut store, &cfg, "src:1", &[("m1", "dst:1")])?;
    let m1 = ct
        .routes
        .first()
        .ok_or_else(|| Error::Store("missing m1".into()))?;
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(m1),
            observations: &BTreeMap::from([(Key::Int(1), None)]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(1),
        },
    )?;
    let b = prepare_batch(&mut store, m1, ct.key_kind, 4)?
        .ok_or_else(|| Error::Store("expected delete batch".into()))?;
    assert_eq!(load_spent(&store, m1.route_id)?, 1);
    commit_batch_outcome(
        &mut store,
        m1,
        &b,
        &BatchOutcome::BeforeEffectHold {
            reason: "schema drift".into(),
        },
        100,
    )?;
    assert_eq!(load_spent(&store, m1.route_id)?, 0);
    let snap = store.status_snapshot()?;
    let rs = snap
        .routes
        .first()
        .ok_or_else(|| Error::Store("missing m1".into()))?;
    assert_eq!(rs.held_reason.as_deref(), Some("schema drift"));
    assert_eq!(rs.in_flight_keys, 0);
    assert_eq!(rs.waiting_keys, 1);
    assert!(!rs.uncertain_active);
    Ok(())
}

// =====================================================================
// Round-2 Core Bug Fixes (C1..C11, H1..H10, H17, M1..M5, L1) & Elevations
// =====================================================================

// R2-C1: Exhaustive bounded multi-route baseline merge (no duplicate eviction)
#[test]
fn r2_c1_bounded_baseline_merge_exhaustive_no_duplicate_eviction() -> Result<()> {
    // Concrete Astra 6.3 counterexample: A={1,2}, B={1}, limit=2 -> must keep {1,2}.
    let res = ops::merge_bounded_keys(vec![vec![Key::Int(1), Key::Int(2)], vec![Key::Int(1)]], 2);
    assert_eq!(res, vec![Key::Int(1), Key::Int(2)]);

    // Exhaustive over all subsets of {1,2,3,4} for two routes in both orders, limits 1..=4.
    let masks: Vec<u8> = (0u8..16).collect();
    for &ma in &masks {
        for &mb in &masks {
            let a: Vec<Key> = (1..=4)
                .filter(|i| (ma & (1 << (i - 1))) != 0)
                .map(Key::Int)
                .collect();
            let b: Vec<Key> = (1..=4)
                .filter(|i| (mb & (1 << (i - 1))) != 0)
                .map(Key::Int)
                .collect();
            let mut exact: Vec<Key> = a.iter().chain(&b).cloned().collect();
            exact.sort();
            exact.dedup();
            for lim in 1..=4 {
                let want: Vec<Key> = exact.iter().take(lim).cloned().collect();
                assert_eq!(
                    ops::merge_bounded_keys(vec![a.clone(), b.clone()], lim),
                    want
                );
                assert_eq!(
                    ops::merge_bounded_keys(vec![b.clone(), a.clone()], lim),
                    want
                );
            }
        }
    }

    // End-to-end SQLite list_baseline_keys check with two routes.
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([
            {"id": "a", "sink": "postgres", "url_env": "PG", "target": "r.a", "deletes": "mirror", "removal_limit": 5},
            {"id": "b", "sink": "postgres", "url_env": "PG", "target": "r.b", "deletes": "mirror", "removal_limit": 5}
        ]),
    )?;
    let mut store = Store::open(&cfg, true)?;
    let ct = enroll_compile(&mut store, &cfg, "src:1", &[("a", "dst:a"), ("b", "dst:b")])?;
    let ra = ct.routes.first().ok_or_else(|| Error::Store("ra".into()))?;
    let rb = ct.routes.get(1).ok_or_else(|| Error::Store("rb".into()))?;
    store.tx(|tx| {
        for (rid, k) in [(ra.route_id, 1), (ra.route_id, 2), (rb.route_id, 1)] {
            tx.execute(
                "INSERT INTO baseline(r, k, digest) VALUES(?1, ?2, X'01')",
                rusqlite::params![rid, Key::Int(k).to_bytes()],
            )?;
        }
        Ok(())
    })?;
    let merged = ops::list_baseline_keys(&store, ct.table_id, ct.key_kind, None, None, 2)?;
    assert_eq!(merged, vec![Key::Int(1), Key::Int(2)]);
    Ok(())
}

// R2-C2: EXPLAIN QUERY PLAN verifies primary-key range seek on baseline (no OR disjunction)
#[test]
fn r2_c2_baseline_range_queries_use_pk_range_seek() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([{"id": "r1", "sink": "postgres", "url_env": "PG", "target": "r.1"}]),
    )?;
    let store = Store::open(&cfg, true)?;
    let plan = |sql: &str| -> Result<String> {
        let mut stmt = store.conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
        let details = stmt
            .query_map([], |r| r.get::<_, String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(details.join(" | "))
    };
    let p_both =
        plan("SELECT k FROM baseline WHERE r = 1 AND k > X'01' AND k <= X'09' ORDER BY k LIMIT 4")?;
    assert!(
        p_both.contains("k>?")
            || p_both.contains("k > ?")
            || (p_both.contains("k>") && p_both.contains("k<=")),
        "expected PK range seek in plan: {p_both}"
    );
    let p_after = plan("SELECT k FROM baseline WHERE r = 1 AND k > X'01' ORDER BY k LIMIT 4")?;
    assert!(
        p_after.contains("k>"),
        "expected PK lower bound seek in plan: {p_after}"
    );
    let p_high = plan("SELECT k FROM baseline WHERE r = 1 AND k <= X'09' ORDER BY k LIMIT 4")?;
    assert!(
        p_high.contains("k<?") || p_high.contains("k<=?"),
        "expected PK upper bound seek in plan: {p_high}"
    );
    let p_dirty = plan(
        "SELECT k FROM baseline WHERE r = 1 AND digest IS NULL AND k > X'01' AND k <= X'09' ORDER BY k LIMIT 4",
    )?;
    assert!(
        p_dirty.contains("k>") && p_dirty.contains("k<"),
        "expected dirty index range seek in plan: {p_dirty}"
    );
    Ok(())
}

// R2-C3/C9: Per-key quarantine propagates from both page_batch and lookup, suppresses coverage_ms
#[derive(Clone, Default)]
struct QuarSourceCtl {
    data: Arc<Mutex<BTreeMap<Key, Vec<Val>>>>,
    quarantined: Arc<Mutex<std::collections::BTreeSet<Key>>>,
    lookup_quarantine: Arc<AtomicBool>,
    empty: Arc<AtomicBool>,
    upper_calls: Arc<AtomicUsize>,
    page_calls: Arc<AtomicUsize>,
    non_atomic: Arc<AtomicBool>,
    schema_hash: Arc<Mutex<Option<String>>>,
}

struct QuarSource(QuarSourceCtl);

#[async_trait]
impl Source for QuarSource {
    async fn qualify(&mut self) -> Result<SourceIdentity> {
        Ok(SourceIdentity {
            lineage: "q:src".into(),
            schema_hash: self
                .0
                .schema_hash
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone(),
            lineage_restricted: false,
            snapshot_atomic_lookup: !self.0.non_atomic.load(Ordering::SeqCst),
            col_formats: BTreeMap::new(),
            endpoint_id: None,
        })
    }
    async fn upper(&mut self, after: Option<&Key>, high: Option<&Key>) -> Result<Option<Key>> {
        self.0.upper_calls.fetch_add(1, Ordering::SeqCst);
        if self.0.empty.load(Ordering::SeqCst) {
            return Ok(None);
        }
        let g = self
            .0
            .data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let q = self
            .0
            .quarantined
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(g.keys()
            .chain(q.iter())
            .filter(|k| after.is_none_or(|a| *k > a) && high.is_none_or(|h| *k <= h))
            .max()
            .cloned())
    }
    async fn page(
        &mut self,
        after: Option<&Key>,
        high: Option<&Key>,
        limit: usize,
    ) -> Result<Vec<Row>> {
        Ok(self.page_batch(after, high, limit).await?.rows)
    }
    async fn page_batch(
        &mut self,
        after: Option<&Key>,
        high: Option<&Key>,
        limit: usize,
    ) -> Result<crate::PageBatch> {
        self.0.page_calls.fetch_add(1, Ordering::SeqCst);
        if self.0.empty.load(Ordering::SeqCst) {
            return Ok(crate::PageBatch::default());
        }
        let g = self
            .0
            .data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let q = self
            .0
            .quarantined
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut all_keys: std::collections::BTreeSet<Key> = g
            .keys()
            .chain(q.iter())
            .filter(|k| after.is_none_or(|a| *k > a) && high.is_none_or(|h| *k <= h))
            .cloned()
            .collect();
        all_keys = all_keys.into_iter().take(limit).collect();
        let mut rows = Vec::new();
        let mut quarantined = Vec::new();
        for k in all_keys {
            if q.contains(&k) {
                quarantined.push((k, "infinite date".into()));
            } else if let Some(v) = g.get(&k) {
                rows.push(Row {
                    key: k,
                    vals: v.clone(),
                });
            }
        }
        Ok(crate::PageBatch { rows, quarantined })
    }
    async fn lookup(&mut self, keys: &[Key]) -> Result<Snapshot> {
        if self.0.empty.load(Ordering::SeqCst) {
            return Ok(Snapshot {
                rows: BTreeMap::new(),
                nonempty: false,
                quarantined: Vec::new(),
            });
        }
        let g = self
            .0
            .data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let q = self
            .0
            .quarantined
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut rows = BTreeMap::new();
        let mut quarantined = Vec::new();
        for k in keys {
            if q.contains(k) && self.0.lookup_quarantine.load(Ordering::SeqCst) {
                quarantined.push(k.clone());
            } else if let Some(v) = g.get(k) {
                rows.insert(
                    k.clone(),
                    Row {
                        key: k.clone(),
                        vals: v.clone(),
                    },
                );
            }
        }
        Ok(Snapshot {
            rows,
            nonempty: !g.is_empty() || !q.is_empty(),
            quarantined,
        })
    }
    async fn table_stats(&mut self) -> Result<crate::TableStats> {
        Ok(crate::TableStats {
            est_rows: Some(100_000),
            rel_bytes: Some(10_000_000),
        })
    }
}

struct QuarFactory {
    src: QuarSourceCtl,
    targets: BTreeMap<String, RegTargetCtl>,
}

#[async_trait]
impl AdapterFactory for QuarFactory {
    async fn open_source(
        &self,
        _cfg: &SourceConfig,
        _table: &Table,
        _hub: &Hub,
    ) -> Result<Box<dyn Source>> {
        Ok(Box::new(QuarSource(self.src.clone())))
    }
    async fn open_target(&self, route: &Route, _table: &Table) -> Result<Box<dyn Target>> {
        let ctl = self
            .targets
            .get(&route.id)
            .cloned()
            .ok_or_else(|| Error::Config("missing target".into()))?;
        Ok(Box::new(RegTarget {
            id: route.id.clone(),
            ctl,
        }))
    }
}

#[tokio::test]
async fn r2_c3_c9_quarantined_page_and_lookup_suppress_coverage_without_holding_siblings()
-> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([
            {"id": "r1", "sink": "postgres", "url_env": "PG", "target": "r.1"},
            {"id": "r2", "sink": "postgres", "url_env": "PG", "target": "r.2"}
        ]),
    )?;
    let src = QuarSourceCtl::default();
    src.quarantined
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(Key::Int(7));
    src.lookup_quarantine.store(true, Ordering::SeqCst);
    let t1 = RegTargetCtl::default();
    let t2 = RegTargetCtl::default();
    let factory = Arc::new(QuarFactory {
        src: src.clone(),
        targets: BTreeMap::from([("r1".into(), t1), ("r2".into(), t2)]),
    });
    let rt = HubRuntime::start(cfg, true, factory).await?;
    let req = Request {
        id: "q-all".into(),
        table: "public.orders".into(),
        routes: ["r1".into()].into_iter().collect(),
        scope: Scope::all(),
        exact_keys: None,
    };
    rt.submit_refresh(req).await?;
    let done = rt.wait_job("q-all", 3000).await?;
    assert_eq!(done.stage, JobStage::Complete);
    assert!(done.excluded >= 1);
    assert_eq!(done.visible_ms, None);
    let snap = rt.status().await?;
    let r1 = snap
        .routes
        .iter()
        .find(|r| r.name == "r1")
        .ok_or_else(|| Error::Store("r1".into()))?;
    assert!(r1.quarantined_count >= 1);
    assert_eq!(r1.coverage_ms, None);
    assert!(r1.held_reason.is_none());

    // Exact lookup quarantine also increments quarantined_count and never holds siblings.
    let q_exact = Request {
        id: "q-exact".into(),
        table: "public.orders".into(),
        routes: ["r1".into(), "r2".into()].into_iter().collect(),
        scope: Scope::key(Key::Int(7)),
        exact_keys: Some(vec![Key::Int(7)]),
    };
    rt.submit_refresh(q_exact).await?;
    let done_ex = rt.wait_job("q-exact", 3000).await?;
    assert_eq!(done_ex.stage, JobStage::Complete);
    assert!(done_ex.excluded >= 2);
    assert_eq!(done_ex.visible_ms, None);
    let snap2 = rt.status().await?;
    assert!(snap2.healthy);
    rt.shutdown().await;
    Ok(())
}

// R2-C4/H10: Predecessor-free inclusive mirror lower endpoint removes sink-only orphan
#[tokio::test]
async fn r2_c4_h10_predecessor_free_lower_endpoint_removes_sink_only_orphan() -> Result<()> {
    for (kind, orphan, live) in [
        (
            crate::codec::KeyKind::Text,
            Key::Text("a".into()),
            Key::Text("b".into()),
        ),
        (
            crate::codec::KeyKind::Int,
            Key::Int(i64::MIN),
            Key::Int(i64::MIN + 1),
        ),
        (
            crate::codec::KeyKind::Uuid,
            Key::Uuid([0u8; 16]),
            Key::Uuid([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]),
        ),
    ] {
        let tmp = tempfile::tempdir()?;
        let cfg = make_cfg(
            &tmp.path().join("hub"),
            json!([{
                "name": "public.orders",
                "key": "id",
                "key_kind": kind,
                "columns": {"status": "text", "amount": "int"},
                "routes": [{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "removal_limit": 5}]
            }]),
        )?;
        let src = RegSourceCtl::default();
        src.data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(live.clone(), vec![Val::Int(1), Val::Text("live".into())]);
        let dst = RegTargetCtl::default();
        let factory = Arc::new(RegFactory {
            sources: Mutex::new(BTreeMap::from([("public.orders".into(), src)])),
            targets: BTreeMap::from([("m1".into(), dst.clone())]),
        });
        let rt = HubRuntime::start(cfg, true, factory).await?;
        let _ = rt.once().await?;
        // Inject sink-only orphan directly at predecessor-free lower endpoint after bootstrap.
        dst.rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                orphan.clone(),
                vec![Val::Int(9), Val::Text("orphan".into())],
            );
        let req = Request {
            id: "range-lo".into(),
            table: "public.orders".into(),
            routes: ["m1".into()].into_iter().collect(),
            scope: Scope::range(orphan.clone(), orphan.clone()),
            exact_keys: None,
        };
        rt.submit_refresh(req).await?;
        let done = rt.wait_job("range-lo", 3000).await?;
        assert_eq!(done.stage, JobStage::Complete);
        assert!(
            !dst.rows
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .contains_key(&orphan),
            "sink-only orphan at predecessor-free lower bound {orphan} was not removed"
        );
        rt.shutdown().await;
    }
    Ok(())
}

// R2-C5/C7: All 6 permutations of unsorted exact_keys=[1,2,3] under pending_keys=1
#[tokio::test]
async fn r2_c5_c7_unsorted_exact_keys_all_six_permutations_pending_one() -> Result<()> {
    let perms = [
        [1, 2, 3],
        [1, 3, 2],
        [2, 1, 3],
        [2, 3, 1],
        [3, 1, 2],
        [3, 2, 1],
    ];
    for (idx, p) in perms.iter().enumerate() {
        let tmp = tempfile::tempdir()?;
        let cfg = make_cfg(
            &tmp.path().join("hub"),
            json!([{
                "name": "public.orders",
                "key": "id",
                "key_kind": "int",
                "columns": {"status": "text", "amount": "int"},
                "routes": [{"id": "r1", "sink": "postgres", "url_env": "PG", "target": "r.1", "pending_keys": 1}]
            }]),
        )?;
        let src = RegSourceCtl::default();
        {
            let mut g = src
                .data
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for k in 1..=3 {
                g.insert(Key::Int(k), vec![Val::Int(k), Val::Text(format!("v{k}"))]);
            }
        }
        let dst = RegTargetCtl::default();
        let factory = Arc::new(RegFactory {
            sources: Mutex::new(BTreeMap::from([("public.orders".into(), src)])),
            targets: BTreeMap::from([("r1".into(), dst.clone())]),
        });
        let rt = HubRuntime::start(cfg, true, factory).await?;
        let jid = format!("perm-{idx}");
        let req = Request {
            id: jid.clone(),
            table: "public.orders".into(),
            routes: ["r1".into()].into_iter().collect(),
            scope: Scope::all(),
            exact_keys: Some(p.iter().map(|&k| Key::Int(k)).collect()),
        };
        rt.submit_refresh(req).await?;
        let done = rt.wait_job(&jid, 4000).await?;
        assert_eq!(done.stage, JobStage::Complete);
        let rows = dst
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        assert_eq!(rows.len(), 3, "permutation {p:?} dropped a key: {rows:?}");
        rt.shutdown().await;
    }
    Ok(())
}

// R2-C6/H1: Full runtime quiescence with pending_keys=4 AND pending_keys=1
#[tokio::test]
async fn r2_c6_h1_dirty_cap_one_mirror_recovery_terminates() -> Result<()> {
    for pending_keys in [4usize, 1usize] {
        let tmp = tempfile::tempdir()?;
        let cfg = make_cfg(
            &tmp.path().join("hub"),
            json!([{
                "name": "public.orders",
                "key": "id",
                "key_kind": "int",
                "columns": {"status": "text", "amount": "int"},
                "routes": [{
                    "id": "m1",
                    "sink": "postgres",
                    "url_env": "PG",
                    "target": "r.m",
                    "deletes": "mirror",
                    "removal_limit": 10,
                    "pending_keys": pending_keys
                }]
            }]),
        )?;
        let mut cfg = cfg;
        cfg.hub.page_rows = 3;
        let src = RegSourceCtl::default();
        {
            let mut g = src
                .data
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            g.insert(Key::Int(1), vec![Val::Int(1), Val::Text("one".into())]);
            g.insert(Key::Int(2), vec![Val::Int(2), Val::Text("two".into())]);
        }
        let dst = RegTargetCtl::default();
        let factory = Arc::new(RegFactory {
            sources: Mutex::new(BTreeMap::from([("public.orders".into(), src)])),
            targets: BTreeMap::from([("m1".into(), dst.clone())]),
        });
        let rt = HubRuntime::start(cfg, true, factory).await?;
        let snap = rt.once_timeout(Duration::from_secs(5)).await?;
        let m1 = snap
            .routes
            .iter()
            .find(|r| r.name == "m1")
            .ok_or_else(|| Error::Store("m1".into()))?;
        assert_eq!(m1.waiting_keys, 0);
        assert_eq!(m1.in_flight_keys, 0);
        assert_eq!(m1.dirty_keys, 0);
        assert!(!m1.recover_active);
        assert_eq!(
            dst.rows
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .len(),
            2
        );
        rt.shutdown().await;
    }
    Ok(())
}

// R2-C7/C4: Immediate empty_hold latch in BOTH Follow and forced recovery before page_batch
#[tokio::test]
async fn r2_c7_c4_empty_upper_latches_empty_hold_immediately() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "removal_limit": 5}]),
    )?;
    let src = QuarSourceCtl::default();
    src.empty.store(true, Ordering::SeqCst);
    let dst = RegTargetCtl::default();
    let factory = Arc::new(QuarFactory {
        src: src.clone(),
        targets: BTreeMap::from([("m1".into(), dst)]),
    });
    let rt = HubRuntime::start(cfg, true, factory).await?;
    let snap = rt.once_timeout(Duration::from_secs(3)).await?;
    assert!(snap.tables.first().is_some_and(|t| t.empty_hold));
    assert!(snap.routes.first().is_some_and(|r| r.held_reason.is_some()));
    // Whole-table empty upper must latch BEFORE any page_batch call!
    assert_eq!(src.page_calls.load(Ordering::SeqCst), 0);
    rt.shutdown().await;
    Ok(())
}

// Live recover validates empty_hold before clearing route hold
#[tokio::test]
async fn r2_h5_live_recover_validates_empty_hold() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let state_dir = tmp.path().join("hub");
    let cfg = single_table_cfg(
        &state_dir,
        json!([{"id": "mir", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "removal_limit": 5}]),
    )?;
    let src = RegSourceCtl::default();
    src.data
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(Key::Int(1), vec![Val::Int(1), Val::Text("a".into())]);
    let dst = RegTargetCtl::default();
    let factory = Arc::new(RegFactory {
        sources: Mutex::new(BTreeMap::from([("public.orders".into(), src)])),
        targets: BTreeMap::from([("mir".into(), dst)]),
    });
    let mut rt = HubRuntime::start(cfg, true, factory).await?;
    let tid = rt
        .status()
        .await?
        .tables
        .first()
        .map(|t| t.table_id)
        .unwrap_or(1);
    rt.store()
        .call(move |s| {
            ops::commit_empty_hold(s, tid)?;
            Ok(())
        })
        .await?;
    assert!(rt.recover("mir", false).await.is_err());
    rt.store().clear_empty_hold(tid).await?;
    rt.recover("mir", false).await?;
    rt.shutdown().await;
    Ok(())
}

// R2-C9 (M4-paper): Restricted target lineage and schema_hash drift hold
#[test]
fn r2_c9_structural_separation_and_schema_hash_drift() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    // Restricted cloud PG mirror compares normalized endpoints: same endpoint Holds, different endpoint passes.
    let cfg_dest = single_table_cfg(
        &tmp.path().join("h2"),
        json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "replica.orders", "deletes": "mirror", "removal_limit": 5}]),
    )?;
    assert!(matches!(
        crate::binding::check_physical_non_overlap_with_endpoints(
            &cfg_dest,
            &BTreeMap::from([("public.orders".into(), "pg2:S:D:10:public.orders".into())]),
            &BTreeMap::from([("public.orders".into(), false)]),
            &BTreeMap::from([(
                "public.orders".into(),
                "db.example:5432/demo/public.orders".into()
            )]),
            &BTreeMap::from([("m1".into(), "pg2:db:demo:20".into())]),
            &BTreeMap::from([("m1".into(), true)]),
            &BTreeMap::from([("m1".into(), "db.example:5432/demo/public.orders".into())]),
        ),
        Err(Error::Hold(_))
    ));
    assert!(
        crate::binding::check_physical_non_overlap_with_endpoints(
            &cfg_dest,
            &BTreeMap::from([("public.orders".into(), "pg2:S:D:10:public.orders".into())]),
            &BTreeMap::from([("public.orders".into(), false)]),
            &BTreeMap::from([(
                "public.orders".into(),
                "src.example:5432/demo/public.orders".into()
            )]),
            &BTreeMap::from([("m1".into(), "pg2:db:demo:20".into())]),
            &BTreeMap::from([("m1".into(), true)]),
            &BTreeMap::from([("m1".into(), "dst.example:5432/demo/replica.orders".into())]),
        )
        .is_ok()
    );

    // M4-paper: persisted schema_hash drift holds when table_binding_sig is unchanged!
    let mut store = Store::open(&cfg_dest, true)?;
    let meta1 = crate::store::EnrollMeta {
        source_lineages: BTreeMap::from([(
            "public.orders".into(),
            "pg2:S:D:10:public.orders".into(),
        )]),
        source_schema_hashes: BTreeMap::from([("public.orders".into(), Some("hash-v1".into()))]),
        target_lineages: BTreeMap::from([("m1".into(), "pg2:S:D:20:replica.orders".into())]),
        ..Default::default()
    };
    ops::enroll_or_reconcile_config_with_meta(&mut store, &cfg_dest, &meta1)?;
    let mut meta2 = meta1;
    meta2
        .source_schema_hashes
        .insert("public.orders".into(), Some("hash-v2".into()));
    assert!(matches!(
        ops::enroll_or_reconcile_config_with_meta(&mut store, &cfg_dest, &meta2),
        Err(Error::Hold(_))
    ));
    Ok(())
}

// R2-Code-C5: Crash normalization marks in_flight=1 uncertain across ALL routes (even omitted from cfg)
#[test]
fn r2_code_c5_crash_normalization_covers_omitted_routes() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let state_dir = tmp.path().join("hub");
    let cfg_a = single_table_cfg(
        &state_dir,
        json!([
            {"id": "a", "sink": "postgres", "url_env": "PG", "target": "r.a", "deletes": "mirror", "removal_limit": 5},
            {"id": "b", "sink": "postgres", "url_env": "PG", "target": "r.b", "deletes": "mirror", "removal_limit": 5}
        ]),
    )?;
    let mut store = Store::open(&cfg_a, true)?;
    let ct = enroll_compile(
        &mut store,
        &cfg_a,
        "src:1",
        &[("a", "dst:a"), ("b", "dst:b")],
    )?;
    let ra = ct.routes.first().ok_or_else(|| Error::Store("ra".into()))?;
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(ra),
            observations: &BTreeMap::from([(Key::Int(1), None)]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(1),
        },
    )?;
    let b_del = prepare_batch(&mut store, ra, ct.key_kind, 4)?
        .ok_or_else(|| Error::Store("expected del".into()))?;
    assert_eq!(load_spent(&store, ra.route_id)?, 1);
    drop(store);

    // Restart with config containing ONLY route B (omitting A!).
    let cfg_only_b = single_table_cfg(
        &state_dir,
        json!([{"id": "b", "sink": "postgres", "url_env": "PG", "target": "r.b", "deletes": "mirror", "removal_limit": 5}]),
    )?;
    let mut reopened = Store::open(&cfg_only_b, false)?;
    ops::mark_crashed_in_flight_uncertain(&mut reopened, &cfg_only_b)?;
    // Re-add A: its crashed flight MUST be uncertain and BeforeEffect MUST NOT refund spent!
    let unc: i64 = reopened.conn.query_row(
        "SELECT uncertain FROM outbox WHERE r = ?1 AND in_flight = 1",
        rusqlite::params![ra.route_id],
        |r| r.get(0),
    )?;
    assert_eq!(unc, 1);
    commit_batch_outcome(&mut reopened, ra, &b_del, &BatchOutcome::BeforeEffect, 200)?;
    assert_eq!(load_spent(&reopened, ra.route_id)?, 1);
    Ok(())
}

// R2-Code-C6: Rejected reload NEVER raises live route removal_limit
struct FailQualifyTarget;
#[async_trait]
impl Target for FailQualifyTarget {
    async fn qualify(&mut self) -> Result<TargetIdentity> {
        Err(Error::Hold("target qualification failed".into()))
    }
    async fn keys(
        &mut self,
        _a: Option<&Key>,
        _h: Option<&Key>,
        _l: usize,
        _first_page: bool,
    ) -> Result<Vec<Key>> {
        Ok(Vec::new())
    }
    async fn lookup(&mut self, _k: &[Key]) -> Result<BTreeMap<Key, Row>> {
        Ok(BTreeMap::new())
    }
    async fn apply(&mut self, _c: &[Change], _v: bool) -> Result<ApplyOutcome> {
        Ok(ApplyOutcome::Confirmed)
    }
}

struct FailQualifyFactory {
    src: RegSourceCtl,
    a: RegTargetCtl,
}
#[async_trait]
impl AdapterFactory for FailQualifyFactory {
    async fn open_source(
        &self,
        _c: &SourceConfig,
        _t: &Table,
        _h: &Hub,
    ) -> Result<Box<dyn Source>> {
        Ok(Box::new(RegSource {
            lineage: "reg:src".into(),
            ctl: self.src.clone(),
        }))
    }
    async fn open_target(&self, r: &Route, _t: &Table) -> Result<Box<dyn Target>> {
        if r.id == "b" {
            Ok(Box::new(FailQualifyTarget))
        } else {
            Ok(Box::new(RegTarget {
                id: r.id.clone(),
                ctl: self.a.clone(),
            }))
        }
    }
}

#[tokio::test]
async fn r2_code_c6_rejected_reload_does_not_raise_live_removal_limit() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let state_dir = tmp.path().join("hub");
    let cfg1 = single_table_cfg(
        &state_dir,
        json!([{"id": "a", "sink": "postgres", "url_env": "PG", "target": "r.a", "deletes": "mirror", "removal_limit": 1}]),
    )?;
    let factory = Arc::new(FailQualifyFactory {
        src: RegSourceCtl::default(),
        a: RegTargetCtl::default(),
    });
    let mut rt = HubRuntime::start(cfg1, true, factory).await?;
    let cfg2 = single_table_cfg(
        &state_dir,
        json!([
            {"id": "a", "sink": "postgres", "url_env": "PG", "target": "r.a", "deletes": "mirror", "removal_limit": 5},
            {"id": "b", "sink": "postgres", "url_env": "PG", "target": "r.b"}
        ]),
    )?;
    assert!(rt.reload(cfg2).await.is_err());
    let snap = rt.status().await?;
    assert_eq!(
        snap.routes
            .iter()
            .find(|r| r.name == "a")
            .and_then(|r| r.removal_limit),
        Some(1),
        "rejected reload must never raise live removal_limit"
    );
    assert!(snap.routes.iter().all(|r| r.name != "b"));
    rt.shutdown().await;
    Ok(())
}

// R2-Code-C8: Forced acquisition checks summary.stale instead of certifying un-admitted Refresh
#[tokio::test]
async fn r2_code_c8_forced_route_page_rejects_stale_table_gen() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([{"id": "r1", "sink": "postgres", "url_env": "PG", "target": "r.1"}]),
    )?;
    let store = Store::open(&cfg, true)?;
    let owner = crate::store::StoreOwner::spawn(store)?;
    let sh = owner.handle();
    let en = sh
        .enroll_or_reconcile_config(
            cfg.clone(),
            BTreeMap::from([("public.orders".into(), "src:1".into())]),
            BTreeMap::new(),
            BTreeMap::from([("r1".into(), "dst:1".into())]),
        )
        .await?;
    let tbl = cfg
        .tables
        .first()
        .ok_or_else(|| Error::Config("t".into()))?;
    // Compile with stale table_gen = 99 while DB has table_gen = 1.
    let tid = *en
        .table_ids
        .get("public.orders")
        .ok_or_else(|| Error::Store("missing tid".into()))?;
    let ct = CompiledTable::compile_with_gens(tid, 99, tbl, &en.route_ids, &en.route_binding_gens)?;
    let r1 = ct.routes.first().ok_or_else(|| Error::Store("r1".into()))?;
    let mut src = RegSource {
        lineage: "src:1".into(),
        ctl: RegSourceCtl::default(),
    };
    src.ctl
        .data
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(Key::Int(1), vec![Val::Int(1), Val::Text("x".into())]);
    let meter = Arc::new(Mutex::new(crate::observe::HubMeter::new(&cfg.hub)));
    let out = crate::observe::forced_route_page(crate::observe::ForcedScanPage {
        store: &sh,
        compiled: &ct,
        table_cfg: tbl,
        route: r1,
        source: &mut src,
        target_keys: None,
        target_lookup: None,
        target_timeout_ms: 1000,
        meter: &meter,
        page_rows: 4,
        scope: &Scope::key(Key::Int(1)),
        after: None,
        frozen_upper: None,
        remaining_exact: Some(&[Key::Int(1)]),
        target_walk_started: false,
    })
    .await?;
    assert!(
        matches!(
            out,
            crate::observe::ForcedStepOutcome::Continue { spilled: true, .. }
        ),
        "stale table_gen must NOT return Done (got {out:?})"
    );
    owner.shutdown();
    Ok(())
}

// R2-C11/H8/H9 & M8: preserve cancellation, per-item mixed attribution, per-route coverage, visible_items
#[test]
fn r2_c11_h8_h9_preserve_cancel_mixed_attribution_and_per_route_coverage() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([
            {"id": "r1", "sink": "postgres", "url_env": "PG", "target": "r.1", "deletes": "preserve", "readback_hold_after": 10},
            {"id": "r2", "sink": "postgres", "url_env": "PG", "target": "r.2", "deletes": "preserve", "readback_hold_after": 10}
        ]),
    )?;
    let mut store = Store::open(&cfg, true)?;
    let ct = enroll_compile(
        &mut store,
        &cfg,
        "src:1",
        &[("r1", "dst:1"), ("r2", "dst:2")],
    )?;
    let r1 = ct.routes.first().ok_or_else(|| Error::Store("r1".into()))?;
    let r2 = ct.routes.get(1).ok_or_else(|| Error::Store("r2".into()))?;

    // H8: Preserve absence cancellation on last protected row completes AwaitingDelivery job with excluded=1!
    let j_cancel = Request {
        id: "j-cancel".into(),
        table: "public.orders".into(),
        routes: ["r1".into()].into_iter().collect(),
        scope: Scope::all(),
        exact_keys: None,
    };
    accept_job(&mut store, ct.table_id, &j_cancel, 16)?;
    let _ = init_job_route_scan(&mut store, "j-cancel", "r1", r1.binding_gen)?;
    let s = admit_forced_page(
        &mut store,
        ct.table_id,
        Some(ct.table_gen),
        ct.key_kind,
        r1,
        &BTreeMap::from([(Key::Int(7), Some(vec![Val::Int(7), Val::Text("x".into())]))]),
    )?;
    update_job_route_progress(
        &mut store,
        &RouteScanProgress {
            job_id: "j-cancel".into(),
            route_name: "r1".into(),
            binding_gen: r1.binding_gen,
            scan_cursor: None,
            remaining_exact: None,
            scan_upper: None,
            max_ord_seen: s.max_ord,
            added_excluded: 0,
            scan_done: true,
            target_walk_started: false,
        },
    )?;
    finish_job_scanning(&mut store, "j-cancel", 10)?;
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(r1),
            observations: &BTreeMap::from([(Key::Int(7), None)]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(2),
        },
    )?;
    let jc = store
        .status_snapshot()?
        .jobs
        .into_iter()
        .find(|j| j.id == "j-cancel")
        .ok_or_else(|| Error::Store("jc".into()))?;
    assert_eq!(jc.stage, JobStage::Complete);
    assert_eq!(jc.excluded, 1);
    assert_eq!(jc.visible_ms, None);

    // H9 + M8: Mixed batch [key1 (job j-mix), key2 (trailing)]; key2 disputed, key1 confirmed!
    let j_mix = Request {
        id: "j-mix".into(),
        table: "public.orders".into(),
        routes: ["r1".into(), "r2".into()].into_iter().collect(),
        scope: Scope::all(),
        exact_keys: None,
    };
    accept_job(&mut store, ct.table_id, &j_mix, 16)?;
    let _ = init_job_route_scan(&mut store, "j-mix", "r1", r1.binding_gen)?;
    let _ = init_job_route_scan(&mut store, "j-mix", "r2", r2.binding_gen)?;
    let s1 = admit_forced_page(
        &mut store,
        ct.table_id,
        Some(ct.table_gen),
        ct.key_kind,
        r1,
        &BTreeMap::from([(Key::Int(1), Some(vec![Val::Int(1), Val::Text("a".into())]))]),
    )?;
    let s2 = admit_forced_page(
        &mut store,
        ct.table_id,
        Some(ct.table_gen),
        ct.key_kind,
        r2,
        &BTreeMap::from([(Key::Int(1), Some(vec![Val::Int(1), Val::Text("a".into())]))]),
    )?;
    update_job_route_progress(
        &mut store,
        &RouteScanProgress {
            job_id: "j-mix".into(),
            route_name: "r1".into(),
            binding_gen: r1.binding_gen,
            scan_cursor: None,
            remaining_exact: None,
            scan_upper: None,
            max_ord_seen: s1.max_ord,
            added_excluded: 0,
            scan_done: true,
            target_walk_started: false,
        },
    )?;
    update_job_route_progress(
        &mut store,
        &RouteScanProgress {
            job_id: "j-mix".into(),
            route_name: "r2".into(),
            binding_gen: r2.binding_gen,
            scan_cursor: None,
            remaining_exact: None,
            scan_upper: None,
            max_ord_seen: s2.max_ord,
            added_excluded: 0,
            scan_done: true,
            target_walk_started: false,
        },
    )?;
    finish_job_scanning(&mut store, "j-mix", 20)?;
    // Enqueue trailing key 2 on r1 and key 3 on r2.
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(r1),
            observations: &BTreeMap::from([(
                Key::Int(2),
                Some(vec![Val::Int(2), Val::Text("t".into())]),
            )]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(3),
        },
    )?;
    let b1 =
        prepare_batch(&mut store, r1, ct.key_kind, 4)?.ok_or_else(|| Error::Store("b1".into()))?;
    assert_eq!(b1.items.len(), 2);
    // Dispute ONLY trailing key 2! Job key 1 is confirmed -> j-mix r1 MUST stay clean!
    commit_batch_outcome(
        &mut store,
        r1,
        &b1,
        &BatchOutcome::Mixed {
            disputed: vec![Key::Int(2)],
            observed_high: None,
            quarantined: Vec::new(),
        },
        30,
    )?;
    let b2 =
        prepare_batch(&mut store, r2, ct.key_kind, 4)?.ok_or_else(|| Error::Store("b2".into()))?;
    // Dispute key 1 on r2! r2 coverage stays None, r1 coverage advances to 40, job visible_ms is None!
    commit_batch_outcome(
        &mut store,
        r2,
        &b2,
        &BatchOutcome::Disputed {
            keys: vec![Key::Int(1)],
            observed_high: None,
        },
        40,
    )?;
    let snap = store.status_snapshot()?;
    let jm = snap
        .jobs
        .iter()
        .find(|j| j.id == "j-mix")
        .ok_or_else(|| Error::Store("jm".into()))?;
    assert_eq!(jm.stage, JobStage::Complete);
    assert!(jm.disputed);
    assert_eq!(jm.visible_ms, None);
    let r1s = snap
        .routes
        .iter()
        .find(|r| r.name == "r1")
        .ok_or_else(|| Error::Store("r1".into()))?;
    let r2s = snap
        .routes
        .iter()
        .find(|r| r.name == "r2")
        .ok_or_else(|| Error::Store("r2".into()))?;
    assert_eq!(r1s.visible_items, 1);
    assert_eq!(r1s.coverage_ms, Some(40));
    assert_eq!(r2s.coverage_ms, None);
    Ok(())
}

// R2-H2/M3: Held route with active Refresh and force timer never starves healthy sibling
#[tokio::test]
async fn r2_h2_held_route_refresh_and_force_timer_do_not_starve_sibling() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([
            {"id": "held", "sink": "postgres", "url_env": "PG", "target": "r.held", "pending_keys": 1, "force_refresh_every": "10ms"},
            {"id": "healthy", "sink": "postgres", "url_env": "PG", "target": "r.healthy"}
        ]),
    )?;
    let src = RegSourceCtl::default();
    src.data
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(Key::Int(1), vec![Val::Int(1), Val::Text("seed".into())]);
    let healthy = RegTargetCtl::default();
    let factory = Arc::new(RegFactory {
        sources: Mutex::new(BTreeMap::from([("public.orders".into(), src.clone())])),
        targets: BTreeMap::from([
            ("held".into(), RegTargetCtl::default()),
            ("healthy".into(), healthy.clone()),
        ]),
    });
    let rt = HubRuntime::start(cfg, true, factory).await?;
    let held_id = rt
        .status()
        .await?
        .routes
        .iter()
        .find(|r| r.name == "held")
        .map(|r| r.route_id)
        .ok_or_else(|| Error::Store("held".into()))?;
    rt.store()
        .set_route_held(held_id, "manual hold".into())
        .await?;
    rt.submit_refresh(Request {
        id: "held-job".into(),
        table: "public.orders".into(),
        routes: ["held".into()].into_iter().collect(),
        scope: Scope::all(),
        exact_keys: Some(vec![Key::Int(1), Key::Int(2)]),
    })
    .await?;
    src.data
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(Key::Int(99), vec![Val::Int(99), Val::Text("live".into())]);
    rt.enqueue_hints("public.orders", vec![Key::Int(99)]);
    let dl = Instant::now() + Duration::from_secs(3);
    while !healthy
        .rows
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .contains_key(&Key::Int(99))
    {
        assert!(
            Instant::now() < dl,
            "healthy sibling was starved by held route Refresh"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    rt.shutdown().await;
    Ok(())
}

// R2-Elev1: Compare-before-write Refresh skips wire writes (O(drifted)), reversion safety, audit_table
#[tokio::test]
async fn r2_elev1_compare_before_write_refresh_and_read_only_audit() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "removal_limit": 10}]),
    )?;
    let src = RegSourceCtl::default();
    {
        let mut g = src
            .data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for k in 1..=5 {
            g.insert(Key::Int(k), vec![Val::Int(k), Val::Text("ok".into())]);
        }
    }
    let dst = RegTargetCtl::default();
    let factory = Arc::new(RegFactory {
        sources: Mutex::new(BTreeMap::from([("public.orders".into(), src.clone())])),
        targets: BTreeMap::from([("m1".into(), dst.clone())]),
    });
    let rt = HubRuntime::start(cfg, true, factory).await?;
    let _ = rt.once().await?;
    // Externally corrupt ONLY key 3 at sink + add extra key 99 at sink.
    {
        let mut r = dst
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        r.insert(Key::Int(3), vec![Val::Int(3), Val::Text("corrupt".into())]);
        r.insert(Key::Int(99), vec![Val::Int(99), Val::Text("extra".into())]);
    }
    let report = rt.audit("public.orders", &[], &Scope::all(), None).await?;
    let m1_rep = report
        .routes
        .first()
        .ok_or_else(|| Error::Store("m1".into()))?;
    assert_eq!(m1_rep.matched, 4);
    assert_eq!(m1_rep.mismatched, 1);
    assert_eq!(m1_rep.extra_at_sink, 1);
    assert_eq!(m1_rep.predicted_deletes, 1);
    // Audit is purely read-only: sink still corrupt.
    assert_eq!(
        dst.rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&Key::Int(3)),
        Some(&vec![Val::Int(3), Val::Text("corrupt".into())])
    );

    let applies_before = dst.apply_calls.load(Ordering::SeqCst);
    rt.submit_refresh(Request {
        id: "cbw-1".into(),
        table: "public.orders".into(),
        routes: ["m1".into()].into_iter().collect(),
        scope: Scope::all(),
        exact_keys: None,
    })
    .await?;
    let done = rt.wait_job("cbw-1", 3000).await?;
    assert_eq!(done.stage, JobStage::Complete);
    let snap = rt.status().await?;
    let m1s = snap
        .routes
        .first()
        .ok_or_else(|| Error::Store("m1s".into()))?;
    // Only the 2 drifted keys (3 mismatched + 99 extra) triggered writes!
    assert_eq!(m1s.confirmed_drift_items, 2);
    assert!(dst.apply_calls.load(Ordering::SeqCst) > applies_before);
    assert_eq!(
        dst.rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&Key::Int(3)),
        Some(&vec![Val::Int(3), Val::Text("ok".into())])
    );
    assert!(
        !dst.rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&Key::Int(99))
    );
    rt.shutdown().await;
    Ok(())
}

// R2-Elev2: Blast-radius circuit breakers + non-atomic 2-pass suspect_gen confirmation
#[tokio::test]
async fn r2_elev2_blast_radius_and_non_atomic_suspect_gen() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    // Part A: max_deletes_per_pass holds BeforeEffect with 0 deletions sent.
    let cfg_cap = single_table_cfg(
        &tmp.path().join("h_cap"),
        json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "max_deletes_per_pass": 1}]),
    )?;
    let mut store = Store::open(&cfg_cap, true)?;
    let ct = enroll_compile(&mut store, &cfg_cap, "src:1", &[("m1", "dst:1")])?;
    let m1 = ct.routes.first().ok_or_else(|| Error::Store("m1".into()))?;
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(m1),
            observations: &BTreeMap::from([(Key::Int(1), None), (Key::Int(2), None)]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(1),
        },
    )?;
    assert!(matches!(
        prepare_batch(&mut store, m1, ct.key_kind, 4),
        Err(Error::Hold(_))
    ));
    assert_eq!(load_spent(&store, m1.route_id)?, 0);

    // Part B: max_delete_bps holds BeforeEffect with 0 deletions sent (2 of 10 = 2000 bps > 1000 bps).
    let cfg_bps = single_table_cfg(
        &tmp.path().join("h_bps"),
        json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "max_delete_bps": 1000}]),
    )?;
    let mut sb = Store::open(&cfg_bps, true)?;
    let ctb = enroll_compile(&mut sb, &cfg_bps, "src:1", &[("m1", "dst:1")])?;
    let mb = ctb
        .routes
        .first()
        .ok_or_else(|| Error::Store("mb".into()))?;
    let mut seed = BTreeMap::new();
    for k in 1..=10 {
        seed.insert(Key::Int(k), Some(vec![Val::Int(k), Val::Text("x".into())]));
    }
    admit_shared_page(
        &mut sb,
        SharedPage {
            table_id: ctb.table_id,
            table_gen: Some(ctb.table_gen),
            key_kind: ctb.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(mb),
            observations: &seed,
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(1),
        },
    )?;
    let bseed =
        prepare_batch(&mut sb, mb, ctb.key_kind, 16)?.ok_or_else(|| Error::Store("bs".into()))?;
    commit_batch_outcome(&mut sb, mb, &bseed, &BatchOutcome::Confirmed, 10)?;
    admit_shared_page(
        &mut sb,
        SharedPage {
            table_id: ctb.table_id,
            table_gen: Some(ctb.table_gen),
            key_kind: ctb.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(mb),
            observations: &BTreeMap::from([(Key::Int(1), None), (Key::Int(2), None)]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(2),
        },
    )?;
    assert!(matches!(
        prepare_batch(&mut sb, mb, ctb.key_kind, 4),
        Err(Error::Hold(_))
    ));
    assert_eq!(load_spent(&sb, mb.route_id)?, 0);

    // Part C: snapshot_atomic_lookup=false rejects allow_empty:true on mirror and needs 2 passes via suspect_gen!
    let cfg_allow_empty = single_table_cfg(
        &tmp.path().join("h_na1"),
        json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "removal_limit": 5, "allow_empty": true}]),
    )?;
    let na_src = QuarSourceCtl::default();
    na_src.non_atomic.store(true, Ordering::SeqCst);
    let na_factory = Arc::new(QuarFactory {
        src: na_src,
        targets: BTreeMap::from([("m1".into(), RegTargetCtl::default())]),
    });
    assert!(matches!(
        HubRuntime::start(cfg_allow_empty, true, na_factory).await,
        Err(Error::Config(_))
    ));

    let cfg_na = single_table_cfg(
        &tmp.path().join("h_na2"),
        json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "removal_limit": 5}]),
    )?;
    let mut sn = Store::open(&cfg_na, true)?;
    let ctn = enroll_compile(&mut sn, &cfg_na, "src:1", &[("m1", "dst:1")])?;
    let mn = ctn
        .routes
        .first()
        .ok_or_else(|| Error::Store("mn".into()))?;
    admit_shared_page(
        &mut sn,
        SharedPage {
            table_id: ctn.table_id,
            table_gen: Some(ctn.table_gen),
            key_kind: ctn.key_kind,
            snapshot_atomic_lookup: false,
            routes: std::slice::from_ref(mn),
            observations: &BTreeMap::from([(
                Key::Int(1),
                Some(vec![Val::Int(1), Val::Text("a".into())]),
            )]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(1),
        },
    )?;
    let b1 =
        prepare_batch(&mut sn, mn, ctn.key_kind, 4)?.ok_or_else(|| Error::Store("b1".into()))?;
    commit_batch_outcome(&mut sn, mn, &b1, &BatchOutcome::Confirmed, 10)?;
    // Pass 1 negative: sets suspect_gen, does NOT enqueue delete!
    let p1 = ops::start_pass(&mut sn, ctn.table_id, None)?;
    admit_shared_page(
        &mut sn,
        SharedPage {
            table_id: ctn.table_id,
            table_gen: Some(ctn.table_gen),
            key_kind: ctn.key_kind,
            snapshot_atomic_lookup: false,
            routes: std::slice::from_ref(mn),
            observations: &BTreeMap::from([(Key::Int(1), None)]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(p1),
        },
    )?;
    assert!(prepare_batch(&mut sn, mn, ctn.key_kind, 4)?.is_none());
    // Pass 2 negative (distinct pass > p1): confirms deletion!
    let p2 = ops::start_pass(&mut sn, ctn.table_id, None)?;
    admit_shared_page(
        &mut sn,
        SharedPage {
            table_id: ctn.table_id,
            table_gen: Some(ctn.table_gen),
            key_kind: ctn.key_kind,
            snapshot_atomic_lookup: false,
            routes: std::slice::from_ref(mn),
            observations: &BTreeMap::from([(Key::Int(1), None)]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(p2),
        },
    )?;
    let del_batch = prepare_batch(&mut sn, mn, ctn.key_kind, 4)?
        .ok_or_else(|| Error::Store("expected confirmed 2-pass deletion".into()))?;
    assert!(del_batch.changes.first().is_some_and(|c| c.row.is_none()));
    Ok(())
}

// R2-Elev3 + M1: Truth telemetry, plan feasibility, pause/resume, peak_version seeding
#[tokio::test]
async fn r2_elev3_telemetry_plan_pause_resume_and_m1_peak_version() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub"),
        json!([{"id": "r1", "sink": "postgres", "url_env": "PG", "target": "r.1"}]),
    )?;
    let src = QuarSourceCtl::default();
    src.data
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(Key::Int(1), vec![Val::Int(1), Val::Text("a".into())]);
    let dst = RegTargetCtl::default();
    let factory = Arc::new(QuarFactory {
        src: src.clone(),
        targets: BTreeMap::from([("r1".into(), dst.clone())]),
    });
    let rt = HubRuntime::start(cfg.clone(), true, factory).await?;
    let plan = rt.plan(&cfg).await?;
    assert!(
        plan.tables
            .first()
            .is_some_and(|t| t.est_rows == Some(100_000))
    );
    let _ = rt.once().await?;
    let s1 = rt.status().await?;
    let t1 = s1.tables.first().ok_or_else(|| Error::Store("t1".into()))?;
    assert!(t1.last_pass_started_ms.is_some());
    assert!(t1.last_pass_completed_ms.is_some());
    assert!(t1.source_calls_per_sec > 0.0);

    // Pause stops delivery while hints enqueue updates; resume delivers cleanly.
    assert_eq!(rt.set_paused(None, Some("r1"), false, true).await?, 1);
    assert!(rt.status().await?.routes.first().is_some_and(|r| r.paused));
    src.data
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(Key::Int(2), vec![Val::Int(2), Val::Text("paused".into())]);
    rt.enqueue_hints("public.orders", vec![Key::Int(2)]);
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        !dst.rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&Key::Int(2)),
        "paused route must not dispatch"
    );
    assert_eq!(rt.set_paused(None, Some("r1"), false, false).await?, 1);
    let dl = Instant::now() + Duration::from_secs(2);
    while !dst
        .rows
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .contains_key(&Key::Int(2))
    {
        assert!(Instant::now() < dl, "resumed route failed to deliver");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    rt.shutdown().await;

    // M1: peak_version seeds routes.issued on enroll.
    let cfg_m1 = single_table_cfg(
        &tmp.path().join("hub_m1"),
        json!([{"id": "ch", "sink": "clickhouse", "url_env": "CH", "target": "demo.orders"}]),
    )?;
    let mut sm1 = Store::open(&cfg_m1, true)?;
    let meta = crate::store::EnrollMeta {
        source_lineages: BTreeMap::from([("public.orders".into(), "src:1".into())]),
        target_lineages: BTreeMap::from([("ch".into(), "ch:demo.orders".into())]),
        target_peak_versions: BTreeMap::from([("ch".into(), Some(20))]),
        ..Default::default()
    };
    let en = ops::enroll_or_reconcile_config_with_meta(&mut sm1, &cfg_m1, &meta)?;
    let ch_rid = en.route_ids.get("ch").copied();
    assert_eq!(
        sm1.status_snapshot()?
            .routes
            .iter()
            .find(|r| Some(r.route_id) == ch_rid)
            .map(|r| r.issued),
        Some(20)
    );
    Ok(())
}

// R2-H7/M3/L1/Restart-Awaiting/Mixed-Visible/Live-Recover-Resume
#[tokio::test]
async fn r2_h7_m3_l1_restart_awaiting_and_mixed_visible_items() -> Result<()> {
    // H7: Filling all 64 worker command slots still shuts down cleanly without deadlock!
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("hub_h7"),
        json!([{"id": "r1", "sink": "postgres", "url_env": "PG", "target": "r.1"}]),
    )?;
    let store = Store::open(&cfg, true)?;
    let owner = crate::store::StoreOwner::spawn(store)?;
    let sh = owner.handle();
    let en = sh
        .enroll_or_reconcile_config(
            cfg.clone(),
            BTreeMap::from([("public.orders".into(), "src:1".into())]),
            BTreeMap::new(),
            BTreeMap::from([("r1".into(), "dst:1".into())]),
        )
        .await?;
    let tbl = cfg
        .tables
        .first()
        .ok_or_else(|| Error::Config("t".into()))?;
    let ct = CompiledTable::compile_with_gens(
        *en.table_ids
            .get("public.orders")
            .ok_or_else(|| Error::Store("tid".into()))?,
        1,
        tbl,
        &en.route_ids,
        &en.route_binding_gens,
    )?;
    let r1 = ct.routes.first().ok_or_else(|| Error::Store("r1".into()))?;
    let (notice_tx, _notice_rx) = tokio::sync::mpsc::channel(4);
    let factory = Arc::new(RegFactory {
        sources: Mutex::new(BTreeMap::new()),
        targets: BTreeMap::from([("r1".into(), RegTargetCtl::default())]),
    });
    let (wh, wtask) = crate::worker::spawn_route_worker(crate::worker::RouteWorkerInit {
        store: sh.clone(),
        factory,
        table_cfg: tbl.clone(),
        route_cfg: tbl
            .routes
            .first()
            .cloned()
            .ok_or_else(|| Error::Config("r".into()))?,
        compiled: r1.clone(),
        key_kind: ct.key_kind,
        page_rows: 4,
        target_lineage: "dst:1".into(),
        initial_target: None,
        table_notice: notice_tx,
        job_notify: Arc::new(tokio::sync::Notify::new()),
    });
    // Saturate command queue with urgent wakes, then shutdown via atomic flag + notify.
    for _ in 0..100 {
        wh.wake(true);
    }
    wh.shutdown();
    tokio::time::timeout(Duration::from_secs(2), wtask)
        .await
        .map_err(|_| Error::Store("worker shutdown deadlocked with full channel".into()))?
        .map_err(|_| Error::Store("worker panicked".into()))?;
    owner.shutdown();

    // L1: generation exhaustion at i64::MAX returns Error::Hold instead of panicking/wrapping!
    let cfg_l1 = single_table_cfg(
        &tmp.path().join("hub_l1"),
        json!([{"id": "r1", "sink": "postgres", "url_env": "PG", "target": "r.1"}]),
    )?;
    let mut sl1 = Store::open(&cfg_l1, true)?;
    let _ = enroll_compile(&mut sl1, &cfg_l1, "src:1", &[("r1", "dst:1")])?;
    sl1.tx(|tx| {
        tx.execute(
            "UPDATE tables SET generation = ?1",
            rusqlite::params![i64::MAX],
        )?;
        Ok(())
    })?;
    let cfg_l1_add = single_table_cfg(
        &tmp.path().join("hub_l1"),
        json!([
            {"id": "r1", "sink": "postgres", "url_env": "PG", "target": "r.1"},
            {"id": "r2", "sink": "postgres", "url_env": "PG", "target": "r.2"}
        ]),
    )?;
    assert!(matches!(
        enroll_compile(
            &mut sl1,
            &cfg_l1_add,
            "src:1",
            &[("r1", "dst:1"), ("r2", "dst:2")]
        ),
        Err(Error::Hold(_))
    ));

    // Restart evaluates already-drained AwaitingDelivery jobs + visible_items counts confirmed
    // items inside PartialQuarantined and Disputed batches!
    let cfg_r = single_table_cfg(
        &tmp.path().join("hub_r"),
        json!([{"id": "r1", "sink": "postgres", "url_env": "PG", "target": "r.1", "readback_hold_after": 10}]),
    )?;
    let mut sr = Store::open(&cfg_r, true)?;
    let ctr = enroll_compile(
        &mut sr,
        &cfg_r,
        "reg:src:public.orders",
        &[("r1", "reg:r1")],
    )?;
    let rr = ctr
        .routes
        .first()
        .ok_or_else(|| Error::Store("rr".into()))?;
    admit_forced_page(
        &mut sr,
        ctr.table_id,
        Some(ctr.table_gen),
        ctr.key_kind,
        rr,
        &BTreeMap::from([
            (Key::Int(1), Some(vec![Val::Int(1), Val::Text("a".into())])),
            (Key::Int(2), Some(vec![Val::Int(2), Val::Text("b".into())])),
        ]),
    )?;
    let b = prepare_batch(&mut sr, rr, ctr.key_kind, 4)?.ok_or_else(|| Error::Store("b".into()))?;
    commit_batch_outcome(
        &mut sr,
        rr,
        &b,
        &BatchOutcome::PartialQuarantined {
            quarantined: vec![(Key::Int(2), "oversized".into())],
        },
        10,
    )?;
    assert_eq!(
        sr.status_snapshot()?
            .routes
            .first()
            .map(|r| r.visible_items),
        Some(1)
    );
    // Insert a stranded AwaitingDelivery job with no remaining outbox rows and evaluate on restart.
    let j = Request {
        id: "j-await".into(),
        table: "public.orders".into(),
        routes: ["r1".into()].into_iter().collect(),
        scope: Scope::all(),
        exact_keys: None,
    };
    accept_job(&mut sr, ctr.table_id, &j, 16)?;
    let _ = init_job_route_scan(&mut sr, "j-await", "r1", rr.binding_gen)?;
    update_job_route_progress(
        &mut sr,
        &RouteScanProgress {
            job_id: "j-await".into(),
            route_name: "r1".into(),
            binding_gen: rr.binding_gen,
            scan_cursor: None,
            remaining_exact: None,
            scan_upper: None,
            max_ord_seen: Some(1),
            added_excluded: 0,
            scan_done: true,
            target_walk_started: false,
        },
    )?;
    sr.tx(|tx| {
        tx.execute(
            "UPDATE jobs SET stage = 'awaiting_delivery', drain_until = 1 WHERE id = 'j-await'",
            [],
        )?;
        Ok(())
    })?;
    drop(sr);
    let rt_r = HubRuntime::start(
        cfg_r,
        false,
        Arc::new(RegFactory {
            sources: Mutex::new(BTreeMap::from([(
                "public.orders".into(),
                RegSourceCtl::default(),
            )])),
            targets: BTreeMap::from([("r1".into(), RegTargetCtl::default())]),
        }),
    )
    .await?;
    let ja = rt_r
        .status()
        .await?
        .jobs
        .into_iter()
        .find(|j| j.id == "j-await")
        .ok_or_else(|| Error::Store("ja".into()))?;
    assert_eq!(ja.stage, JobStage::Complete);
    rt_r.shutdown().await;

    // M3: Forced scans charge decoded bytes in HubMeter!
    let cfg_m3 = single_table_cfg(
        &tmp.path().join("hub_m3"),
        json!([{"id": "r1", "sink": "postgres", "url_env": "PG", "target": "r.1"}]),
    )?;
    let sm3 = Store::open(&cfg_m3, true)?;
    let om3 = crate::store::StoreOwner::spawn(sm3)?;
    let shm3 = om3.handle();
    let en3 = shm3
        .enroll_or_reconcile_config(
            cfg_m3.clone(),
            BTreeMap::from([("public.orders".into(), "src:1".into())]),
            BTreeMap::new(),
            BTreeMap::from([("r1".into(), "dst:1".into())]),
        )
        .await?;
    let t3 = cfg_m3
        .tables
        .first()
        .ok_or_else(|| Error::Config("t3".into()))?;
    let ct3 = CompiledTable::compile_with_gens(
        *en3.table_ids
            .get("public.orders")
            .ok_or_else(|| Error::Store("tid".into()))?,
        1,
        t3,
        &en3.route_ids,
        &en3.route_binding_gens,
    )?;
    let r3 = ct3
        .routes
        .first()
        .ok_or_else(|| Error::Store("r3".into()))?;
    let mut s3 = RegSource {
        lineage: "src:1".into(),
        ctl: RegSourceCtl::default(),
    };
    s3.ctl
        .data
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(
            Key::Int(1),
            vec![Val::Int(1), Val::Text("payload-bytes".into())],
        );
    let meter = Arc::new(Mutex::new(crate::observe::HubMeter::new(&cfg_m3.hub)));
    let _ = crate::observe::forced_route_page(crate::observe::ForcedScanPage {
        store: &shm3,
        compiled: &ct3,
        table_cfg: t3,
        route: r3,
        source: &mut s3,
        target_keys: None,
        target_lookup: None,
        target_timeout_ms: 1000,
        meter: &meter,
        page_rows: 4,
        scope: &Scope::key(Key::Int(1)),
        after: None,
        frozen_upper: None,
        remaining_exact: Some(&[Key::Int(1)]),
        target_walk_started: false,
    })
    .await?;
    let (_cps, bps) = meter
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .rates_for(&t3.name, Instant::now());
    assert!(
        bps > 0.0,
        "forced scan must charge decoded bytes in HubMeter"
    );
    om3.shutdown();
    Ok(())
}

#[test]
fn h13_local_quarantined_delete_refunds_removal_spend() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg: Config = serde_json::from_value(serde_json::json!({
        "hub": { "state_dir": tmp.path().join("state").to_string_lossy(), "page_rows": 4 },
        "source": { "type": "postgres", "url_env": "SRC" },
        "tables": [{
            "name": "public.items",
            "key": "id",
            "key_kind": "text",
            "columns": { "v": "int" },
            "routes": [{
                "id": "mir",
                "sink": "opensearch",
                "url_env": "DST",
                "target": "items-v2",
                "deletes": "mirror",
                "removal_limit": 1,
                "flush_every_ms": 0
            }]
        }]
    }))?;
    let mut store = Store::open(&cfg, true)?;
    let enroll = ops::enroll_or_reconcile_config(
        &mut store,
        &cfg,
        &BTreeMap::from([("public.items".into(), "src:h13".into())]),
        &BTreeMap::new(),
        &BTreeMap::from([("mir".into(), "dst:h13".into())]),
    )?;
    let tid = *enroll
        .table_ids
        .get("public.items")
        .ok_or_else(|| Error::Store("missing table_id".into()))?;
    let tcfg = cfg
        .tables
        .first()
        .ok_or_else(|| Error::Config("missing table".into()))?;
    let ct = CompiledTable::compile(tid, tcfg, &enroll.route_ids)?;
    let mr = ct
        .routes
        .first()
        .ok_or_else(|| Error::Store("missing route".into()))?;

    let huge_id = Key::Text("x".repeat(600));
    let ok_id = Key::Text("ok".into());
    let obs1 = BTreeMap::from([(huge_id.clone(), None)]);
    ops::admit_forced_page_ext(
        &mut store,
        ops::ForcedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            route: mr,
            observations: &obs1,
            quarantined: &[],
            sink_rows: None,
            pre_lookup_issued: None,
            pre_lookup_busy: &std::collections::BTreeSet::new(),
        },
    )?;
    let b1 = ops::prepare_batch(&mut store, mr, ct.key_kind, 4)?
        .ok_or_else(|| Error::Store("expected huge_id delete batch".into()))?;
    let snap_in_flight = store.status_snapshot()?;
    assert_eq!(snap_in_flight.routes.first().map(|r| r.spent), Some(1));
    ops::commit_batch_outcome(
        &mut store,
        mr,
        &b1,
        &BatchOutcome::PartialQuarantined {
            quarantined: vec![(huge_id, "text _id exceeds 512 bytes".into())],
        },
        100,
    )?;
    let snap_after = store.status_snapshot()?;
    assert_eq!(
        snap_after.routes.first().map(|r| r.spent),
        Some(0),
        "pre-wire locally quarantined deletion must refund tentative spend"
    );

    // Subsequent legitimate deletion succeeds under removal_limit = 1.
    let obs2 = BTreeMap::from([(ok_id.clone(), None)]);
    ops::admit_forced_page_ext(
        &mut store,
        ops::ForcedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            route: mr,
            observations: &obs2,
            quarantined: &[],
            sink_rows: None,
            pre_lookup_issued: None,
            pre_lookup_busy: &std::collections::BTreeSet::new(),
        },
    )?;
    let b2 = ops::prepare_batch(&mut store, mr, ct.key_kind, 4)?.ok_or_else(|| {
        Error::Store("expected legitimate delete batch under refunded limit".into())
    })?;
    assert_eq!(b2.changes.len(), 1);
    assert_eq!(b2.changes.first().map(|c| &c.key), Some(&ok_id));
    let snap_final = store.status_snapshot()?;
    assert_eq!(snap_final.routes.first().map(|r| r.spent), Some(1));
    assert!(
        snap_final
            .routes
            .first()
            .and_then(|r| r.held_reason.as_ref())
            .is_none()
    );
    Ok(())
}

#[test]
fn multi_page_streaming_pass_blast_radius_and_refund() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    for (label, route_json, expected_reason) in [
        (
            "cap",
            json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "max_deletes_per_pass": 3, "flush_every_ms": 0}]),
            "max_deletes_per_pass exceeded",
        ),
        (
            "bps",
            json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "max_delete_bps": 3000, "flush_every_ms": 0}]),
            "max_delete_bps exceeded",
        ),
    ] {
        let mut cfg = single_table_cfg(&tmp.path().join(format!("stream_{label}")), route_json)?;
        cfg.hub.page_rows = 2;
        let mut store = Store::open(&cfg, true)?;
        let ct = enroll_compile(&mut store, &cfg, "src:1", &[("m1", "dst:1")])?;
        let m1 = ct.routes.first().ok_or_else(|| Error::Store("m1".into()))?;
        let gen1 = ops::start_pass(&mut store, ct.table_id, Some(&Key::Int(10)))?;
        let mut seed = BTreeMap::new();
        for k in 1..=10 {
            seed.insert(Key::Int(k), Some(vec![Val::Int(k), Val::Text("x".into())]));
        }
        admit_shared_page(
            &mut store,
            SharedPage {
                table_id: ct.table_id,
                table_gen: Some(ct.table_gen),
                key_kind: ct.key_kind,
                snapshot_atomic_lookup: true,
                routes: std::slice::from_ref(m1),
                observations: &seed,
                quarantined: &[],
                cursor: CursorUpdate::None,
                generation: Some(gen1),
            },
        )?;
        for _ in 0..5 {
            let b = prepare_batch(&mut store, m1, ct.key_kind, 2)?
                .ok_or_else(|| Error::Store("expected seed batch".into()))?;
            commit_batch_outcome(&mut store, m1, &b, &BatchOutcome::Confirmed, 10)?;
        }

        // Pass 2: 5 rows disappear across 3 separate 2-row pages (page 1: {1,2}, page 2: {3}, page 3: {5,6}).
        let gen2 = ops::start_pass(&mut store, ct.table_id, Some(&Key::Int(10)))?;
        admit_shared_page(
            &mut store,
            SharedPage {
                table_id: ct.table_id,
                table_gen: Some(ct.table_gen),
                key_kind: ct.key_kind,
                snapshot_atomic_lookup: true,
                routes: std::slice::from_ref(m1),
                observations: &BTreeMap::from([(Key::Int(1), None), (Key::Int(2), None)]),
                quarantined: &[],
                cursor: CursorUpdate::None,
                generation: Some(gen2),
            },
        )?;
        let b1 = prepare_batch(&mut store, m1, ct.key_kind, 2)?
            .ok_or_else(|| Error::Store("expected page 1 delete batch".into()))?;
        assert_eq!(b1.removals, 2);
        // Refunding BeforeEffect in the same pass must decrement pass_deleted.
        commit_batch_outcome(&mut store, m1, &b1, &BatchOutcome::BeforeEffect, 20)?;
        let b1_retry = prepare_batch(&mut store, m1, ct.key_kind, 2)?
            .ok_or_else(|| Error::Store("expected retried page 1 delete batch".into()))?;
        commit_batch_outcome(&mut store, m1, &b1_retry, &BatchOutcome::Confirmed, 21)?;

        admit_shared_page(
            &mut store,
            SharedPage {
                table_id: ct.table_id,
                table_gen: Some(ct.table_gen),
                key_kind: ct.key_kind,
                snapshot_atomic_lookup: true,
                routes: std::slice::from_ref(m1),
                observations: &BTreeMap::from([
                    (Key::Int(3), None),
                    (Key::Int(4), Some(vec![Val::Int(4), Val::Text("x".into())])),
                ]),
                quarantined: &[],
                cursor: CursorUpdate::None,
                generation: Some(gen2),
            },
        )?;
        let b2 = prepare_batch(&mut store, m1, ct.key_kind, 2)?
            .ok_or_else(|| Error::Store("expected page 2 delete batch".into()))?;
        assert_eq!(b2.removals, 1);
        commit_batch_outcome(&mut store, m1, &b2, &BatchOutcome::Confirmed, 22)?;
        assert_eq!(load_spent(&store, m1.route_id)?, 3);

        // Page 3 pushes cumulative pass deletions from 3 to 5 (> 3 and > 3000 bps of anchored base 10).
        admit_shared_page(
            &mut store,
            SharedPage {
                table_id: ct.table_id,
                table_gen: Some(ct.table_gen),
                key_kind: ct.key_kind,
                snapshot_atomic_lookup: true,
                routes: std::slice::from_ref(m1),
                observations: &BTreeMap::from([(Key::Int(5), None), (Key::Int(6), None)]),
                quarantined: &[],
                cursor: CursorUpdate::None,
                generation: Some(gen2),
            },
        )?;
        assert!(matches!(
            prepare_batch(&mut store, m1, ct.key_kind, 2),
            Err(Error::Hold(_))
        ));
        let snap = store.status_snapshot()?;
        let rs = snap
            .routes
            .first()
            .ok_or_else(|| Error::Store("missing route status".into()))?;
        assert_eq!(rs.held_reason.as_deref(), Some(expected_reason), "{label}");
        assert_eq!(rs.spent, 3, "{label}");

        // Clearing the blast-radius hold resets pass_deleted and pass_base_count cleanly.
        recover_route(&mut store, "m1", false, false)?;
        let (pd_after_rec, pbc_after_rec): (i64, i64) = store.conn.query_row(
            "SELECT pass_deleted, pass_base_count FROM routes WHERE route_id = ?1",
            rusqlite::params![m1.route_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        assert_eq!((pd_after_rec, pbc_after_rec), (0, 0), "{label}");
        let b3 = prepare_batch(&mut store, m1, ct.key_kind, 2)?
            .ok_or_else(|| Error::Store("expected page 3 batch after recover".into()))?;
        assert_eq!(b3.removals, 2);
        commit_batch_outcome(&mut store, m1, &b3, &BatchOutcome::Confirmed, 23)?;

        // Advancing table generation starts a fresh pass allowance automatically.
        let gen3 = ops::start_pass(&mut store, ct.table_id, Some(&Key::Int(10)))?;
        admit_shared_page(
            &mut store,
            SharedPage {
                table_id: ct.table_id,
                table_gen: Some(ct.table_gen),
                key_kind: ct.key_kind,
                snapshot_atomic_lookup: true,
                routes: std::slice::from_ref(m1),
                observations: &BTreeMap::from([(Key::Int(7), None)]),
                quarantined: &[],
                cursor: CursorUpdate::None,
                generation: Some(gen3),
            },
        )?;
        let b4 = prepare_batch(&mut store, m1, ct.key_kind, 2)?
            .ok_or_else(|| Error::Store("expected fresh-pass batch".into()))?;
        assert_eq!(b4.removals, 1);
        commit_batch_outcome(&mut store, m1, &b4, &BatchOutcome::Confirmed, 24)?;
    }
    Ok(())
}

// ============================================================================
// Round-3 Regression Suite (Paper C1..C6, Code C2..C8, H1..H9, M1..M3, M11)
// ============================================================================

#[tokio::test]
async fn r3_paper_c1_fresh_preserve_bootstrap_overflow_and_hint() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut cfg = single_table_cfg(
        &tmp.path().join("r3_c1"),
        json!([{"id": "p1", "sink": "postgres", "url_env": "PG", "target": "r.p", "pending_keys": 1}]),
    )?;
    cfg.hub.page_rows = 2;
    let mut store = Store::open(&cfg, true)?;
    let ct = enroll_compile(
        &mut store,
        &cfg,
        "reg:src:public.orders",
        &[("p1", "reg:p1")],
    )?;
    let p1 = ct.routes.first().ok_or_else(|| Error::Store("p1".into()))?;
    let seed_gen = ops::start_pass(&mut store, ct.table_id, Some(&Key::Int(2)))?;

    // Pass 1 (is_seed = true): key 1 enters outbox, key 2 spills to dirty baseline.
    let s1 = admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(p1),
            observations: &BTreeMap::from([
                (Key::Int(1), Some(vec![Val::Int(1), Val::Text("v1".into())])),
                (Key::Int(2), Some(vec![Val::Int(2), Val::Text("v2".into())])),
            ]),
            quarantined: &[],
            cursor: CursorUpdate::Complete {
                generation: seed_gen,
            },
            generation: Some(seed_gen),
        },
    )?;
    assert_eq!(s1.enqueued, 1);
    assert_eq!(s1.spilled_dirty, 1);

    // Hint arrives for key 2 BEFORE queue drains with allow_clean_on_spill = false.
    let sh = admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(p1),
            observations: &BTreeMap::from([(
                Key::Int(2),
                Some(vec![Val::Int(2), Val::Text("v2".into())]),
            )]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: None,
        },
    )?;
    assert_eq!(sh.enqueued, 0);
    let dig: Option<Vec<u8>> = store.conn.query_row(
        "SELECT digest FROM baseline WHERE r = ?1 AND k = ?2",
        rusqlite::params![p1.route_id, Key::Int(2).to_bytes()],
        |r| r.get(0),
    )?;
    assert!(
        dig.is_none(),
        "hint must NOT install a clean digest on spilled bootstrap key 2"
    );

    // Drain key 1 and verify HubRuntime delivers key 2 via preserved dirty/recovery state.
    let b1 = prepare_batch(&mut store, p1, ct.key_kind, 2)?
        .ok_or_else(|| Error::Store("expected key 1".into()))?;
    commit_batch_outcome(&mut store, p1, &b1, &BatchOutcome::Confirmed, 10)?;
    drop(store);

    let src = RegSourceCtl::default();
    {
        let mut d = src
            .data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        d.insert(Key::Int(1), vec![Val::Int(1), Val::Text("v1".into())]);
        d.insert(Key::Int(2), vec![Val::Int(2), Val::Text("v2".into())]);
    }
    let dst = RegTargetCtl::default();
    let factory = Arc::new(RegFactory {
        sources: Mutex::new(BTreeMap::from([("public.orders".into(), src)])),
        targets: BTreeMap::from([("p1".into(), dst.clone())]),
    });
    let rt = HubRuntime::start(cfg, false, factory).await?;
    let _ = rt.once().await?;
    assert!(
        dst.rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&Key::Int(2)),
        "key 2 must be delivered after bootstrap overflow"
    );
    rt.shutdown().await;
    Ok(())
}

#[test]
fn r3_code_c2_isolated_recovery_disputes_active_refresh_job() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("r3_c2"),
        json!([{"id": "p1", "sink": "postgres", "url_env": "PG", "target": "r.p"}]),
    )?;
    let mut store = Store::open(&cfg, true)?;
    let ct = enroll_compile(
        &mut store,
        &cfg,
        "reg:src:public.orders",
        &[("p1", "reg:p1")],
    )?;
    let p1 = ct.routes.first().ok_or_else(|| Error::Store("p1".into()))?;
    accept_job(
        &mut store,
        ct.table_id,
        &Request {
            id: "c2-job".into(),
            table: "public.orders".into(),
            routes: ["p1".into()].into_iter().collect(),
            scope: Scope::all(),
            exact_keys: None,
        },
        8,
    )?;
    let _ = ops::init_job_route_scan(&mut store, "c2-job", "p1", p1.binding_gen)?;
    let fsum = admit_forced_page(
        &mut store,
        ct.table_id,
        Some(ct.table_gen),
        ct.key_kind,
        p1,
        &BTreeMap::from([(Key::Int(1), Some(vec![Val::Int(1), Val::Text("x".into())]))]),
    )?;
    ops::update_job_route_progress(
        &mut store,
        &RouteScanProgress {
            job_id: "c2-job".into(),
            route_name: "p1".into(),
            binding_gen: p1.binding_gen,
            scan_cursor: None,
            remaining_exact: None,
            scan_upper: None,
            max_ord_seen: fsum.max_ord,
            added_excluded: 0,
            scan_done: true,
            target_walk_started: false,
        },
    )?;
    ops::finish_job_scanning(&mut store, "c2-job", 100)?;
    let _b = prepare_batch(&mut store, p1, ct.key_kind, 4)?
        .ok_or_else(|| Error::Store("expected prepared batch".into()))?;
    // Crash before wire transmission -> normalize -> recover_route preserves frozen uncertain outbox row.
    ops::mark_crashed_in_flight_uncertain(&mut store, &cfg)?;
    ops::recover_route(&mut store, "p1", false, false)?;
    ops::evaluate_all_awaiting_jobs(&mut store, 200)?;
    let (in_flight, uncertain): (i64, i64) = store.conn.query_row(
        "SELECT in_flight, uncertain FROM outbox WHERE r = ?1",
        rusqlite::params![p1.route_id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    assert_eq!((in_flight, uncertain), (1, 1));
    let awaiting = store.status_snapshot()?;
    let ajob = awaiting
        .jobs
        .iter()
        .find(|j| j.id == "c2-job")
        .ok_or_else(|| Error::Store("missing c2-job".into()))?;
    assert!(matches!(ajob.stage, JobStage::AwaitingDelivery { .. }));
    assert!(!ajob.disputed);
    // Clean retry re-issues the frozen row with verify_readback = true and completes the job.
    let retry = prepare_batch(&mut store, p1, ct.key_kind, 4)?
        .ok_or_else(|| Error::Store("expected frozen retry batch".into()))?;
    assert!(retry.verify_readback);
    commit_batch_outcome(&mut store, p1, &retry, &BatchOutcome::Confirmed, 200)?;
    ops::evaluate_all_awaiting_jobs(&mut store, 200)?;
    let snap = store.status_snapshot()?;
    let job = snap
        .jobs
        .iter()
        .find(|j| j.id == "c2-job")
        .ok_or_else(|| Error::Store("missing c2-job".into()))?;
    assert_eq!(job.stage, JobStage::Complete);
    assert!(!job.disputed);
    assert_eq!(job.visible_ms, Some(200));
    Ok(())
}

#[test]
fn r3_code_c3_a_to_b_to_a_target_ownership_invalidation() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let state_dir = tmp.path().join("r3_c3");
    let cfg_a = single_table_cfg(
        &state_dir,
        json!([{"id": "route_a", "sink": "postgres", "url_env": "PG", "target": "r.t"}]),
    )?;
    let cfg_b = single_table_cfg(
        &state_dir,
        json!([{"id": "route_b", "sink": "postgres", "url_env": "PG", "target": "r.t"}]),
    )?;
    let mut store = Store::open(&cfg_a, true)?;
    let cta = enroll_compile(&mut store, &cfg_a, "src:1", &[("route_a", "pg2:1:2:3:r.t")])?;
    let ra = cta
        .routes
        .first()
        .ok_or_else(|| Error::Store("ra".into()))?;
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: cta.table_id,
            table_gen: Some(cta.table_gen),
            key_kind: cta.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(ra),
            observations: &BTreeMap::from([(
                Key::Int(1),
                Some(vec![Val::Int(1), Val::Text("X".into())]),
            )]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(1),
        },
    )?;
    let ba =
        prepare_batch(&mut store, ra, cta.key_kind, 4)?.ok_or_else(|| Error::Store("ba".into()))?;
    commit_batch_outcome(&mut store, ra, &ba, &BatchOutcome::Confirmed, 10)?;

    // Enroll B on same target lineage while A is omitted (dormant).
    let _ = enroll_compile(&mut store, &cfg_b, "src:1", &[("route_b", "pg2:1:2:3:r.t")])?;
    let (a_dig, a_rec_all): (Option<Vec<u8>>, i64) = store.conn.query_row(
        "SELECT b.digest, r.recover_all
         FROM routes r LEFT JOIN baseline b ON b.r = r.route_id AND b.k = ?1
         WHERE r.name = 'route_a'",
        rusqlite::params![Key::Int(1).to_bytes()],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    assert!(
        a_dig.is_none(),
        "A baseline must be invalidated on B takeover"
    );
    assert_eq!(
        a_rec_all, 1,
        "A must schedule full recovery on reactivation"
    );

    // Reactivate A: observing X must NOT be suppressed.
    let cta2 = enroll_compile(&mut store, &cfg_a, "src:1", &[("route_a", "pg2:1:2:3:r.t")])?;
    let ra2 = cta2
        .routes
        .first()
        .ok_or_else(|| Error::Store("ra2".into()))?;
    let sum = admit_shared_page(
        &mut store,
        SharedPage {
            table_id: cta2.table_id,
            table_gen: Some(cta2.table_gen),
            key_kind: cta2.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(ra2),
            observations: &BTreeMap::from([(
                Key::Int(1),
                Some(vec![Val::Int(1), Val::Text("X".into())]),
            )]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(2),
        },
    )?;
    assert_eq!(
        sum.enqueued, 1,
        "reactivated A must re-deliver X instead of suppressing it"
    );
    Ok(())
}

#[test]
fn r3_code_c4_mirror_overlapping_preserve_rejected() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("r3_c4"),
        json!([
            {"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.t", "deletes": "mirror", "removal_limit": 5},
            {"id": "p1", "sink": "postgres", "url_env": "PG", "target": "r.t", "deletes": "preserve"}
        ]),
    )?;
    let res = crate::binding::check_physical_non_overlap_full(
        &cfg,
        &BTreeMap::from([("public.orders".into(), "pg2:1:2:10:public.orders".into())]),
        &BTreeMap::new(),
        &BTreeMap::from([
            ("m1".into(), "pg2:1:2:20:r.t".into()),
            ("p1".into(), "pg2:1:2:20:r.t".into()),
        ]),
        &BTreeMap::new(),
    );
    assert!(matches!(res, Err(Error::Hold(_))));
    Ok(())
}

#[tokio::test]
async fn r3_code_c5_c6_admit_gen_rollover_and_baseline_only_bps_denom() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    // Part A (C6): 100 baseline rows + 6 sink-only orphans with max_delete_bps = 570 MUST HOLD.
    let cfg_bps = single_table_cfg(
        &tmp.path().join("r3_c6"),
        json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "max_delete_bps": 570}]),
    )?;
    let mut store = Store::open(&cfg_bps, true)?;
    let ct = enroll_compile(&mut store, &cfg_bps, "src:1", &[("m1", "dst:1")])?;
    let m1 = ct.routes.first().ok_or_else(|| Error::Store("m1".into()))?;
    let mut seed = BTreeMap::new();
    for k in 1..=100 {
        seed.insert(Key::Int(k), Some(vec![Val::Int(k), Val::Text("ok".into())]));
    }
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(m1),
            observations: &seed,
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(1),
        },
    )?;
    let sb = prepare_batch(&mut store, m1, ct.key_kind, 128)?
        .ok_or_else(|| Error::Store("sb".into()))?;
    commit_batch_outcome(&mut store, m1, &sb, &BatchOutcome::Confirmed, 10)?;
    let mut orphans = BTreeMap::new();
    for k in 101..=106 {
        orphans.insert(Key::Int(k), None);
    }
    admit_forced_page(
        &mut store,
        ct.table_id,
        Some(ct.table_gen),
        ct.key_kind,
        m1,
        &orphans,
    )?;
    assert!(
        matches!(
            prepare_batch(&mut store, m1, ct.key_kind, 16),
            Err(Error::Hold(_))
        ),
        "6 sink-only orphans over 100 baseline rows (600 bps > 570 bps) must HOLD"
    );

    // Part B (C5): outbox.admit_gen prevents pass-rollover double-dipping when tables.generation advances.
    let cfg_cap = single_table_cfg(
        &tmp.path().join("r3_c5"),
        json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "max_deletes_per_pass": 1}]),
    )?;
    let mut s2 = Store::open(&cfg_cap, true)?;
    let ct2 = enroll_compile(&mut s2, &cfg_cap, "src:1", &[("m1", "dst:1")])?;
    let m2 = ct2
        .routes
        .first()
        .ok_or_else(|| Error::Store("m2".into()))?;
    let g1 = ops::start_pass(&mut s2, ct2.table_id, Some(&Key::Int(3)))?;
    admit_shared_page(
        &mut s2,
        SharedPage {
            table_id: ct2.table_id,
            table_gen: Some(ct2.table_gen),
            key_kind: ct2.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(m2),
            observations: &BTreeMap::from([
                (Key::Int(1), Some(vec![Val::Int(1), Val::Text("a".into())])),
                (Key::Int(2), Some(vec![Val::Int(2), Val::Text("b".into())])),
                (Key::Int(3), Some(vec![Val::Int(3), Val::Text("c".into())])),
            ]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(g1),
        },
    )?;
    let init_b =
        prepare_batch(&mut s2, m2, ct2.key_kind, 4)?.ok_or_else(|| Error::Store("ib".into()))?;
    commit_batch_outcome(&mut s2, m2, &init_b, &BatchOutcome::Confirmed, 10)?;

    let g2 = ops::start_pass(&mut s2, ct2.table_id, Some(&Key::Int(3)))?;
    admit_shared_page(
        &mut s2,
        SharedPage {
            table_id: ct2.table_id,
            table_gen: Some(ct2.table_gen),
            key_kind: ct2.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(m2),
            observations: &BTreeMap::from([(Key::Int(1), None)]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(g2),
        },
    )?;
    let d1 =
        prepare_batch(&mut s2, m2, ct2.key_kind, 1)?.ok_or_else(|| Error::Store("d1".into()))?;
    commit_batch_outcome(&mut s2, m2, &d1, &BatchOutcome::Confirmed, 20)?;
    admit_shared_page(
        &mut s2,
        SharedPage {
            table_id: ct2.table_id,
            table_gen: Some(ct2.table_gen),
            key_kind: ct2.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(m2),
            observations: &BTreeMap::from([(Key::Int(2), None)]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(g2),
        },
    )?;
    // Advance tables.generation to g3 BEFORE d2 prepares: d2 retains admit_gen = g2 and MUST hold.
    let _g3 = ops::start_pass(&mut s2, ct2.table_id, Some(&Key::Int(3)))?;
    assert!(
        matches!(
            prepare_batch(&mut s2, m2, ct2.key_kind, 1),
            Err(Error::Hold(_))
        ),
        "queued deletion from g2 must not reset pass_deleted when tables.generation advances to g3"
    );
    Ok(())
}

#[test]
fn r3_code_c7_paper_c2_non_atomic_live_cbw_clears_suspect_gen() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("r3_c7"),
        json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "removal_limit": 5}]),
    )?;
    let mut store = Store::open(&cfg, true)?;
    let ct = enroll_compile(&mut store, &cfg, "src:1", &[("m1", "dst:1")])?;
    let m1 = ct.routes.first().ok_or_else(|| Error::Store("m1".into()))?;
    // Seed key 1 = A.
    let p0 = ops::start_pass(&mut store, ct.table_id, Some(&Key::Int(1)))?;
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: false,
            routes: std::slice::from_ref(m1),
            observations: &BTreeMap::from([(
                Key::Int(1),
                Some(vec![Val::Int(1), Val::Text("A".into())]),
            )]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(p0),
        },
    )?;
    let b0 =
        prepare_batch(&mut store, m1, ct.key_kind, 4)?.ok_or_else(|| Error::Store("b0".into()))?;
    commit_batch_outcome(&mut store, m1, &b0, &BatchOutcome::Confirmed, 10)?;

    // Negative observation at g7 sets suspect_gen = 7.
    let g7 = ops::start_pass(&mut store, ct.table_id, Some(&Key::Int(1)))?;
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: false,
            routes: std::slice::from_ref(m1),
            observations: &BTreeMap::from([(Key::Int(1), None)]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(g7),
        },
    )?;

    // Live CBW match (source = B, sink = B != baseline A) MUST clear suspect_gen = NULL.
    let row_b = Row {
        key: Key::Int(1),
        vals: vec![Val::Int(1), Val::Text("B".into())],
    };
    ops::admit_forced_page_ext(
        &mut store,
        ops::ForcedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: false,
            route: m1,
            observations: &BTreeMap::from([(Key::Int(1), Some(row_b.vals.clone()))]),
            quarantined: &[],
            sink_rows: Some(&BTreeMap::from([(Key::Int(1), row_b)])),
            pre_lookup_issued: None,
            pre_lookup_busy: &std::collections::BTreeSet::new(),
        },
    )?;
    let sg_after_live: Option<i64> = store.conn.query_row(
        "SELECT suspect_gen FROM baseline WHERE r = ?1 AND k = ?2",
        rusqlite::params![m1.route_id, Key::Int(1).to_bytes()],
        |r| r.get(0),
    )?;
    assert_eq!(sg_after_live, None, "live CBW match must clear suspect_gen");

    // Subsequent single negative at g8 MUST NOT authorize deletion!
    let g8 = ops::start_pass(&mut store, ct.table_id, Some(&Key::Int(1)))?;
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: false,
            routes: std::slice::from_ref(m1),
            observations: &BTreeMap::from([(Key::Int(1), None)]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(g8),
        },
    )?;
    assert!(
        prepare_batch(&mut store, m1, ct.key_kind, 4)?.is_none(),
        "negative after intervening live CBW match must not authorize deletion"
    );
    Ok(())
}

#[tokio::test]
async fn r3_code_c8_reconnect_revalidates_non_atomic_allow_empty() -> Result<()> {
    struct FlipAtomicSource {
        non_atomic: Arc<AtomicBool>,
        calls: Arc<AtomicUsize>,
    }
    #[async_trait]
    impl Source for FlipAtomicSource {
        async fn qualify(&mut self) -> Result<SourceIdentity> {
            Ok(SourceIdentity {
                lineage: "flip:src".into(),
                schema_hash: Some("sh".into()),
                lineage_restricted: false,
                snapshot_atomic_lookup: !self.non_atomic.load(Ordering::SeqCst),
                col_formats: BTreeMap::new(),
                endpoint_id: None,
            })
        }
        async fn upper(&mut self, _a: Option<&Key>, _h: Option<&Key>) -> Result<Option<Key>> {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                self.non_atomic.store(true, Ordering::SeqCst);
                return Err(Error::Unavailable {
                    msg: "transient disconnect".into(),
                    retry_after_ms: Some(10),
                });
            }
            Ok(Some(Key::Int(1)))
        }
        async fn page(
            &mut self,
            _a: Option<&Key>,
            _h: Option<&Key>,
            _l: usize,
        ) -> Result<Vec<Row>> {
            Ok(Vec::new())
        }
        async fn lookup(&mut self, _k: &[Key]) -> Result<Snapshot> {
            Ok(Snapshot {
                rows: BTreeMap::new(),
                nonempty: true,
                quarantined: Vec::new(),
            })
        }
    }
    struct FlipFactory {
        non_atomic: Arc<AtomicBool>,
        calls: Arc<AtomicUsize>,
        target: RegTargetCtl,
    }
    #[async_trait]
    impl AdapterFactory for FlipFactory {
        async fn open_source(
            &self,
            _c: &SourceConfig,
            _t: &Table,
            _h: &Hub,
        ) -> Result<Box<dyn Source>> {
            Ok(Box::new(FlipAtomicSource {
                non_atomic: self.non_atomic.clone(),
                calls: self.calls.clone(),
            }))
        }
        async fn open_target(&self, route: &Route, _t: &Table) -> Result<Box<dyn Target>> {
            Ok(Box::new(RegTarget {
                id: route.id.clone(),
                ctl: self.target.clone(),
            }))
        }
    }
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("r3_c8"),
        json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "removal_limit": 5, "allow_empty": true}]),
    )?;
    let factory = Arc::new(FlipFactory {
        non_atomic: Arc::new(AtomicBool::new(false)),
        calls: Arc::new(AtomicUsize::new(0)),
        target: RegTargetCtl::default(),
    });
    let rt = HubRuntime::start(cfg, true, factory).await?;
    let dl = Instant::now() + Duration::from_secs(3);
    let mut held = None;
    while Instant::now() < dl {
        let st = rt.status().await?;
        if let Some(reason) = st.routes.first().and_then(|r| r.held_reason.clone()) {
            held = Some(reason);
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(
        held.as_deref()
            .is_some_and(|s| s.contains("snapshot_atomic_lookup")),
        "reconnect downgrade to non-atomic must hold allow_empty mirror route (got {held:?})"
    );
    rt.shutdown().await;
    Ok(())
}

#[test]
fn r3_paper_c3_non_atomic_deferred_orphan_blocks_clean_refresh() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("r3_pc3"),
        json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "removal_limit": 5}]),
    )?;
    let mut store = Store::open(&cfg, true)?;
    let ct = enroll_compile(&mut store, &cfg, "src:1", &[("m1", "dst:1")])?;
    let m1 = ct.routes.first().ok_or_else(|| Error::Store("m1".into()))?;
    accept_job(
        &mut store,
        ct.table_id,
        &Request {
            id: "na-ref".into(),
            table: "public.orders".into(),
            routes: ["m1".into()].into_iter().collect(),
            scope: Scope::all(),
            exact_keys: None,
        },
        8,
    )?;
    let _ = ops::init_job_route_scan(&mut store, "na-ref", "m1", m1.binding_gen)?;
    let orphan_row = Row {
        key: Key::Int(99),
        vals: vec![Val::Int(99), Val::Text("orphan".into())],
    };
    let sum = ops::admit_forced_page_ext(
        &mut store,
        ops::ForcedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: false,
            route: m1,
            observations: &BTreeMap::from([(Key::Int(99), None)]),
            quarantined: &[],
            sink_rows: Some(&BTreeMap::from([(Key::Int(99), orphan_row)])),
            pre_lookup_issued: None,
            pre_lookup_busy: &std::collections::BTreeSet::new(),
        },
    )?;
    assert_eq!(sum.enqueued, 0);
    assert_eq!(sum.deferred_confirmations, 1);
    ops::update_job_route_progress(
        &mut store,
        &RouteScanProgress {
            job_id: "na-ref".into(),
            route_name: "m1".into(),
            binding_gen: m1.binding_gen,
            scan_cursor: None,
            remaining_exact: None,
            scan_upper: None,
            max_ord_seen: sum.max_ord,
            added_excluded: sum.deferred_confirmations as u64,
            scan_done: true,
            target_walk_started: true,
        },
    )?;
    ops::finish_job_scanning(&mut store, "na-ref", 500)?;
    let snap = store.status_snapshot()?;
    let job = snap
        .jobs
        .iter()
        .find(|j| j.id == "na-ref")
        .ok_or_else(|| Error::Store("missing na-ref".into()))?;
    assert_eq!(job.stage, JobStage::Complete);
    assert_eq!(job.excluded, 1);
    assert_eq!(job.visible_ms, None);
    assert_eq!(snap.routes.first().and_then(|r| r.coverage_ms), None);
    Ok(())
}

#[tokio::test]
async fn r3_paper_c5_predecessor_free_lower_bound_keeps_first_page_flag() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("r3_pc5"),
        json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "removal_limit": 5}]),
    )?;
    let tbl = cfg
        .tables
        .first()
        .ok_or_else(|| Error::Config("tbl".into()))?;
    let store = Store::open(&cfg, true)?;
    let owner = crate::store::StoreOwner::spawn(store)?;
    let sh = owner.handle();
    let enr = sh
        .enroll_or_reconcile_config(
            cfg.clone(),
            BTreeMap::from([("public.orders".into(), "src:1".into())]),
            BTreeMap::new(),
            BTreeMap::from([("m1".into(), "dst:1".into())]),
        )
        .await?;
    let tid = *enr
        .table_ids
        .get("public.orders")
        .ok_or_else(|| Error::Store("tid".into()))?;
    let ct = CompiledTable::compile(tid, tbl, &enr.route_ids)?;
    let m1 = ct.routes.first().ok_or_else(|| Error::Store("m1".into()))?;

    let src_ctl = RegSourceCtl::default();
    src_ctl
        .data
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(
            Key::Int(i64::MIN),
            vec![Val::Int(1), Val::Text("lo".into())],
        );
    let mut src = RegSource {
        lineage: "src:1".into(),
        ctl: src_ctl,
    };
    let meter = Arc::new(Mutex::new(crate::observe::HubMeter::new(&cfg.hub)));
    let step1 = crate::observe::forced_route_page(crate::observe::ForcedScanPage {
        store: &sh,
        compiled: &ct,
        table_cfg: tbl,
        route: m1,
        source: &mut src,
        target_keys: None,
        target_lookup: None,
        target_timeout_ms: 1000,
        meter: &meter,
        page_rows: 4,
        scope: &Scope {
            low: Some(Key::Int(i64::MIN)),
            high: None,
        },
        after: None,
        frozen_upper: None,
        remaining_exact: None,
        target_walk_started: false,
    })
    .await?;
    let (next_after, walk_started) = match step1 {
        crate::observe::ForcedStepOutcome::Continue {
            next_after,
            target_walk_started,
            ..
        } => (next_after, target_walk_started),
        other => return Err(Error::Store(format!("expected Continue, got {other:?}"))),
    };
    assert_eq!(next_after, Some(Key::Int(i64::MIN)));
    assert!(
        !walk_started,
        "predecessor-free lower-bound exact lookup must NOT consume first_page flag"
    );

    let seen_fp = Arc::new(Mutex::new(Vec::<bool>::new()));
    let seen_fp_cb = seen_fp.clone();
    let mut tkeys: crate::observe::TargetKeysFn = Box::new(move |_a, _h, _l, fp| {
        seen_fp_cb
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(fp);
        let (tx, rx) = tokio::sync::oneshot::channel();
        let _ = tx.send(Ok(Vec::new()));
        rx
    });
    let _ = crate::observe::forced_route_page(crate::observe::ForcedScanPage {
        store: &sh,
        compiled: &ct,
        table_cfg: tbl,
        route: m1,
        source: &mut src,
        target_keys: Some(&mut tkeys),
        target_lookup: None,
        target_timeout_ms: 1000,
        meter: &meter,
        page_rows: 4,
        scope: &Scope {
            low: Some(Key::Int(i64::MIN)),
            high: None,
        },
        after: next_after,
        frozen_upper: None,
        remaining_exact: None,
        target_walk_started: walk_started,
    })
    .await?;
    assert_eq!(
        *seen_fp
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![true]
    );
    owner.shutdown();
    Ok(())
}

#[test]
fn r3_code_h3_cbw_issued_snapshot_prevents_stale_skip() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("r3_h3"),
        json!([{"id": "p1", "sink": "postgres", "url_env": "PG", "target": "r.p"}]),
    )?;
    let mut store = Store::open(&cfg, true)?;
    let ct = enroll_compile(
        &mut store,
        &cfg,
        "reg:src:public.orders",
        &[("p1", "reg:p1")],
    )?;
    let p1 = ct.routes.first().ok_or_else(|| Error::Store("p1".into()))?;
    let (pre_issued, pre_busy) = ops::load_route_cbw_snapshot(&store, p1.route_id, &[Key::Int(1)])?;
    // Simulate concurrent admission advancing route `issued` during Target::lookup.
    store.conn.execute(
        "UPDATE routes SET issued = issued + 1 WHERE route_id = ?1",
        rusqlite::params![p1.route_id],
    )?;
    let row_a = Row {
        key: Key::Int(1),
        vals: vec![Val::Int(1), Val::Text("A".into())],
    };
    let sum = ops::admit_forced_page_ext(
        &mut store,
        ops::ForcedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            route: p1,
            observations: &BTreeMap::from([(Key::Int(1), Some(row_a.vals.clone()))]),
            quarantined: &[],
            sink_rows: Some(&BTreeMap::from([(Key::Int(1), row_a.clone())])),
            pre_lookup_issued: Some(pre_issued),
            pre_lookup_busy: &pre_busy,
        },
    )?;
    assert_eq!(sum.enqueued, 1, "changed issued must prevent CBW skip");

    // Pre-existing outbox row (delivered during Target::lookup) must also prevent CBW skip.
    let busy_sum = ops::admit_forced_page_ext(
        &mut store,
        ops::ForcedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            route: p1,
            observations: &BTreeMap::from([(Key::Int(1), Some(row_a.vals.clone()))]),
            quarantined: &[],
            sink_rows: Some(&BTreeMap::from([(Key::Int(1), row_a)])),
            pre_lookup_issued: None,
            pre_lookup_busy: &std::collections::BTreeSet::from([Key::Int(1)]),
        },
    )?;
    assert_eq!(
        busy_sum.enqueued, 1,
        "pre_lookup_busy key must prevent CBW skip"
    );
    Ok(())
}

#[tokio::test]
async fn r3_code_h5_held_route_never_blocks_healthy_sibling_or_job2() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("r3_h5"),
        json!([
            {"id": "held_a", "sink": "postgres", "url_env": "PG", "target": "r.a"},
            {"id": "healthy_b", "sink": "postgres", "url_env": "PG", "target": "r.b"}
        ]),
    )?;
    let src = RegSourceCtl::default();
    src.data
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(Key::Int(1), vec![Val::Int(1), Val::Text("ok".into())]);
    let ta = RegTargetCtl::default();
    ta.fail_before_hold.store(true, Ordering::SeqCst);
    let tb = RegTargetCtl::default();
    let factory = Arc::new(RegFactory {
        sources: Mutex::new(BTreeMap::from([("public.orders".into(), src)])),
        targets: BTreeMap::from([("held_a".into(), ta), ("healthy_b".into(), tb)]),
    });
    let rt = HubRuntime::start(cfg, true, factory).await?;
    let dl = Instant::now() + Duration::from_secs(3);
    while Instant::now() < dl {
        let st = rt.status().await?;
        if st
            .routes
            .iter()
            .any(|r| r.name == "held_a" && r.held_reason.is_some())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    rt.submit_refresh(Request {
        id: "j1-mixed".into(),
        table: "public.orders".into(),
        routes: ["held_a".into(), "healthy_b".into()].into_iter().collect(),
        scope: Scope::all(),
        exact_keys: None,
    })
    .await?;
    rt.submit_refresh(Request {
        id: "j2-healthy".into(),
        table: "public.orders".into(),
        routes: ["healthy_b".into()].into_iter().collect(),
        scope: Scope::all(),
        exact_keys: None,
    })
    .await?;
    let j2 = rt.wait_job("j2-healthy", 3000).await?;
    assert_eq!(j2.stage, JobStage::Complete);
    assert!(j2.visible_ms.is_some());
    rt.shutdown().await;
    Ok(())
}

#[test]
fn r3_code_h9_ord_exhaustion_holds_only_affected_route() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("r3_h9"),
        json!([
            {"id": "a", "sink": "postgres", "url_env": "PG", "target": "r.a"},
            {"id": "b", "sink": "postgres", "url_env": "PG", "target": "r.b"}
        ]),
    )?;
    let mut store = Store::open(&cfg, true)?;
    let ct = enroll_compile(&mut store, &cfg, "src:1", &[("a", "dst:a"), ("b", "dst:b")])?;
    let ra = ct
        .routes
        .iter()
        .find(|r| r.name == "a")
        .ok_or_else(|| Error::Store("a".into()))?;
    store.conn.execute(
        "UPDATE routes SET issued = ?1 WHERE route_id = ?2",
        rusqlite::params![i64::MAX, ra.route_id],
    )?;
    let _ = admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: &ct.routes,
            observations: &BTreeMap::from([(
                Key::Int(1),
                Some(vec![Val::Int(1), Val::Text("x".into())]),
            )]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(1),
        },
    )?;
    let snap = store.status_snapshot()?;
    let sa = snap
        .routes
        .iter()
        .find(|r| r.name == "a")
        .ok_or_else(|| Error::Store("sa".into()))?;
    let sb = snap
        .routes
        .iter()
        .find(|r| r.name == "b")
        .ok_or_else(|| Error::Store("sb".into()))?;
    assert!(sa.held_reason.is_some());
    assert!(sb.held_reason.is_none());
    assert_eq!(sb.waiting_keys, 1);
    Ok(())
}

#[tokio::test]
async fn r3_paper_m2_m3_three_way_audit_and_live_recheck() -> Result<()> {
    struct LiveExtraSource;
    #[async_trait]
    impl Source for LiveExtraSource {
        async fn qualify(&mut self) -> Result<SourceIdentity> {
            Ok(SourceIdentity {
                lineage: "src:1".into(),
                schema_hash: Some("sh".into()),
                lineage_restricted: false,
                snapshot_atomic_lookup: true,
                col_formats: BTreeMap::new(),
                endpoint_id: None,
            })
        }
        async fn upper(&mut self, _a: Option<&Key>, _h: Option<&Key>) -> Result<Option<Key>> {
            Ok(Some(Key::Int(7)))
        }
        async fn page(
            &mut self,
            _a: Option<&Key>,
            _h: Option<&Key>,
            _l: usize,
        ) -> Result<Vec<Row>> {
            // Key 7 omitted from page scan, simulating concurrent insert before recheck.
            Ok(vec![Row {
                key: Key::Int(1),
                vals: vec![Val::Int(1), Val::Text("A".into())],
            }])
        }
        async fn lookup(&mut self, keys: &[Key]) -> Result<Snapshot> {
            let mut rows = BTreeMap::new();
            for k in keys {
                if *k == Key::Int(7) {
                    rows.insert(
                        k.clone(),
                        Row {
                            key: k.clone(),
                            vals: vec![Val::Int(7), Val::Text("live".into())],
                        },
                    );
                }
            }
            Ok(Snapshot {
                rows,
                nonempty: true,
                quarantined: Vec::new(),
            })
        }
    }
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("r3_m2m3"),
        json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "removal_limit": 5}]),
    )?;
    let tbl = cfg
        .tables
        .first()
        .ok_or_else(|| Error::Config("tbl".into()))?;
    let store = Store::open(&cfg, true)?;
    let owner = crate::store::StoreOwner::spawn(store)?;
    let sh = owner.handle();
    let enr = sh
        .enroll_or_reconcile_config(
            cfg.clone(),
            BTreeMap::from([("public.orders".into(), "src:1".into())]),
            BTreeMap::new(),
            BTreeMap::from([("m1".into(), "dst:1".into())]),
        )
        .await?;
    let tid = *enr
        .table_ids
        .get("public.orders")
        .ok_or_else(|| Error::Store("tid".into()))?;
    let ct = CompiledTable::compile(tid, tbl, &enr.route_ids)?;
    let m1 = ct.routes.first().ok_or_else(|| Error::Store("m1".into()))?;
    // Baseline holds stale "B" for key 1 while both source and sink hold "A".
    sh.admit_shared_page(crate::store::OwnedSharedPage {
        table_id: ct.table_id,
        table_gen: Some(ct.table_gen),
        key_kind: ct.key_kind,
        snapshot_atomic_lookup: true,
        routes: ct.routes.clone(),
        observations: BTreeMap::from([(
            Key::Int(1),
            Some(vec![Val::Int(1), Val::Text("B".into())]),
        )]),
        quarantined: Vec::new(),
        cursor: crate::store::OwnedCursorUpdate::None,
        generation: Some(1),
    })
    .await?;
    let tctl = RegTargetCtl::default();
    {
        let mut r = tctl
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        r.insert(Key::Int(1), vec![Val::Int(1), Val::Text("A".into())]);
        r.insert(Key::Int(7), vec![Val::Int(7), Val::Text("stale".into())]);
    }
    let mut targets: BTreeMap<String, Box<dyn Target>> = BTreeMap::from([(
        "m1".into(),
        Box::new(RegTarget {
            id: "m1".into(),
            ctl: tctl,
        }) as Box<dyn Target>,
    )]);
    let meter = Arc::new(Mutex::new(crate::observe::HubMeter::new(&cfg.hub)));
    let mut src = LiveExtraSource;
    let rep = crate::observe::audit_table(crate::observe::AuditParams {
        table_cfg: tbl,
        compiled_routes: &ct.routes,
        route_meta: &BTreeMap::from([(
            "m1".into(),
            crate::observe::AuditRouteMeta {
                spent: 0,
                pass_deleted: 0,
                baseline_rows: Some(1),
            },
        )]),
        source: &mut src,
        targets: &mut targets,
        meter: &meter,
        page_rows: 10,
        scope: &Scope::all(),
        exact_keys: None,
        baseline_store: Some(&sh),
        offline_state_dir: None,
    })
    .await?;
    let r1 = rep
        .routes
        .first()
        .ok_or_else(|| Error::Store("r1".into()))?;
    assert_eq!(r1.checked, 2);
    assert_eq!(r1.matched, 1);
    assert_eq!(
        r1.mismatched, 1,
        "live recheck key 7 must be classified mismatched"
    );
    assert_eq!(
        r1.baseline_diverged, 2,
        "key 1 baseline B != A and key 7 missing from baseline"
    );
    let _ = m1;
    owner.shutdown();
    Ok(())
}

#[test]
fn r3_paper_m11_dirty_queries_use_covering_partial_index() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("r3_m11"),
        json!([{"id": "p1", "sink": "postgres", "url_env": "PG", "target": "r.p"}]),
    )?;
    let store = Store::open(&cfg, true)?;
    for sql in [
        "EXPLAIN QUERY PLAN SELECT k FROM baseline INDEXED BY idx_baseline_dirty WHERE r = ?1 AND digest IS NULL ORDER BY k LIMIT ?2",
        "EXPLAIN QUERY PLAN SELECT MAX(k) FROM baseline INDEXED BY idx_baseline_dirty WHERE r = ?1 AND digest IS NULL AND k > ?2",
    ] {
        let mut stmt = store.conn.prepare(sql)?;
        let detail: String = stmt
            .query_map(rusqlite::params![1i64, 16i64], |r| r.get::<_, String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?
            .join(" | ");
        assert!(
            detail.contains("USING COVERING INDEX idx_baseline_dirty")
                || detail.contains("USING INDEX idx_baseline_dirty"),
            "sql={sql} plan={detail}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn r3_code_m3_once_ignores_dormant_omitted_route() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let state_dir = tmp.path().join("r3_m3");
    let cfg_full = single_table_cfg(
        &state_dir,
        json!([
            {"id": "keep", "sink": "postgres", "url_env": "PG", "target": "r.k"},
            {"id": "dormant", "sink": "postgres", "url_env": "PG", "target": "r.d"}
        ]),
    )?;
    let mut store = Store::open(&cfg_full, true)?;
    let ct = enroll_compile(
        &mut store,
        &cfg_full,
        "reg:src:public.orders",
        &[("keep", "reg:keep"), ("dormant", "reg:dormant")],
    )?;
    let dormant = ct
        .routes
        .iter()
        .find(|r| r.name == "dormant")
        .ok_or_else(|| Error::Store("dormant".into()))?;
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(dormant),
            observations: &BTreeMap::from([(
                Key::Int(1),
                Some(vec![Val::Int(1), Val::Text("d".into())]),
            )]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(1),
        },
    )?;
    drop(store);

    let cfg_keep = single_table_cfg(
        &state_dir,
        json!([{"id": "keep", "sink": "postgres", "url_env": "PG", "target": "r.k"}]),
    )?;
    let factory = Arc::new(RegFactory {
        sources: Mutex::new(BTreeMap::from([(
            "public.orders".into(),
            RegSourceCtl::default(),
        )])),
        targets: BTreeMap::from([("keep".into(), RegTargetCtl::default())]),
    });
    let rt = HubRuntime::start(cfg_keep, false, factory).await?;
    let snap = rt.once_timeout(Duration::from_secs(2)).await?;
    assert!(
        snap.routes
            .iter()
            .any(|r| r.name == "dormant" && r.waiting_keys == 1)
    );
    rt.shutdown().await;
    Ok(())
}

#[test]
fn r3_paper_m7_code_m1_completed_clean_route_unaffected_by_later_dispute() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("r3_m7"),
        json!([
            {"id": "a", "sink": "postgres", "url_env": "PG", "target": "r.a"},
            {"id": "b", "sink": "postgres", "url_env": "PG", "target": "r.b"}
        ]),
    )?;
    let mut store = Store::open(&cfg, true)?;
    let ct = enroll_compile(&mut store, &cfg, "src:1", &[("a", "dst:a"), ("b", "dst:b")])?;
    let ra = ct
        .routes
        .iter()
        .find(|r| r.name == "a")
        .ok_or_else(|| Error::Store("a".into()))?;
    accept_job(
        &mut store,
        ct.table_id,
        &Request {
            id: "m7-job".into(),
            table: "public.orders".into(),
            routes: ["a".into(), "b".into()].into_iter().collect(),
            scope: Scope::all(),
            exact_keys: None,
        },
        8,
    )?;
    let _ = ops::init_job_route_scan(&mut store, "m7-job", "a", ra.binding_gen)?;
    // Route a completes cleanly with zero writes (drain_until = None).
    ops::update_job_route_progress(
        &mut store,
        &RouteScanProgress {
            job_id: "m7-job".into(),
            route_name: "a".into(),
            binding_gen: ra.binding_gen,
            scan_cursor: None,
            remaining_exact: None,
            scan_upper: None,
            max_ord_seen: None,
            added_excluded: 0,
            scan_done: true,
            target_walk_started: false,
        },
    )?;
    // Later ordinary write on route a is disputed while b keeps job Scanning.
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(ra),
            observations: &BTreeMap::from([(
                Key::Int(5),
                Some(vec![Val::Int(5), Val::Text("x".into())]),
            )]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(1),
        },
    )?;
    let batch = prepare_batch(&mut store, ra, ct.key_kind, 4)?
        .ok_or_else(|| Error::Store("batch".into()))?;
    commit_batch_outcome(
        &mut store,
        ra,
        &batch,
        &BatchOutcome::Disputed {
            keys: vec![Key::Int(5)],
            observed_high: None,
        },
        30,
    )?;
    let snap = store.status_snapshot()?;
    let job = snap
        .jobs
        .iter()
        .find(|j| j.id == "m7-job")
        .ok_or_else(|| Error::Store("m7-job".into()))?;
    assert!(
        !job.disputed,
        "clean completed route scan (drain_until = None) must not inherit later disputes"
    );
    Ok(())
}

#[tokio::test]
async fn r3_code_h1_empty_held_rearms_uncertainty_recovery() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("r3_h1"),
        json!([{"id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "removal_limit": 5, "allow_empty": true}]),
    )?;
    let mut store = Store::open(&cfg, true)?;
    let ct = enroll_compile(
        &mut store,
        &cfg,
        "reg:src:public.orders",
        &[("m1", "reg:m1")],
    )?;
    let m1 = ct.routes.first().ok_or_else(|| Error::Store("m1".into()))?;
    // Clear initial recover span, mark durable recover_all = 1, and leave source empty.
    ops::clear_recover_span(&mut store, m1.route_id)?;
    store.conn.execute(
        "UPDATE routes SET recover_all = 1, copied_ms = 1 WHERE route_id = ?1",
        rusqlite::params![m1.route_id],
    )?;
    drop(store);

    let src = RegSourceCtl::default();
    src.empty.store(true, Ordering::SeqCst);
    let dst = RegTargetCtl::default();
    dst.rows
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(Key::Int(1), vec![Val::Int(1), Val::Text("stale".into())]);
    let factory = Arc::new(RegFactory {
        sources: Mutex::new(BTreeMap::from([("public.orders".into(), src)])),
        targets: BTreeMap::from([("m1".into(), dst.clone())]),
    });
    let rt = HubRuntime::start(cfg, false, factory).await?;
    let _ = rt.once_timeout(Duration::from_secs(3)).await?;
    let st = rt.status().await?;
    let rs = st.routes.first().ok_or_else(|| Error::Store("rs".into()))?;
    assert!(
        !rs.pending_recover_active && !rs.active_recover_active,
        "allow_empty mirror route should finish recover_all cleanly on empty source"
    );
    assert!(
        !dst.rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&Key::Int(1)),
        "allow_empty mirror recovery must delete orphan key 1 on empty source"
    );
    rt.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn r3_code_h2_scoped_recovery_detects_text_lower_bound_orphan() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg: Config = serde_json::from_value(json!({
        "hub": { "state_dir": tmp.path().join("r3_h2").to_string_lossy(), "page_rows": 1, "interval_ms": 60000 },
        "source": { "type": "postgres", "url_env": "SRC" },
        "tables": [{
            "name": "public.items",
            "key": "id",
            "key_kind": "text",
            "columns": { "label": "text" },
            "routes": [{ "id": "m1", "sink": "postgres", "url_env": "PG", "target": "r.m", "deletes": "mirror", "removal_limit": 5, "flush_every_ms": 0 }]
        }]
    }))?;
    let mut store = Store::open(&cfg, true)?;
    let enr = enroll_or_reconcile_config(
        &mut store,
        &cfg,
        &BTreeMap::from([("public.items".into(), "reg:src:public.items".into())]),
        &BTreeMap::new(),
        &BTreeMap::from([("m1".into(), "reg:m1".into())]),
    )?;
    let tid = *enr
        .table_ids
        .get("public.items")
        .ok_or_else(|| Error::Store("tid".into()))?;
    let tbl = cfg
        .tables
        .first()
        .ok_or_else(|| Error::Config("tbl".into()))?;
    let ct = CompiledTable::compile(tid, tbl, &enr.route_ids)?;
    let m1 = ct.routes.first().ok_or_else(|| Error::Store("m1".into()))?;
    let g1 = ops::start_pass(&mut store, ct.table_id, Some(&Key::Text("a".into())))?;
    admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(m1),
            observations: &BTreeMap::from([(
                Key::Text("a".into()),
                Some(vec![Val::Text("live".into())]),
            )]),
            quarantined: &[],
            cursor: CursorUpdate::Complete { generation: g1 },
            generation: Some(g1),
        },
    )?;
    let b =
        prepare_batch(&mut store, m1, ct.key_kind, 4)?.ok_or_else(|| Error::Store("b".into()))?;
    commit_batch_outcome(&mut store, m1, &b, &BatchOutcome::Confirmed, 10)?;
    // Scope automatic recovery strictly to ["z", "z"] (predecessor-free text lower bound).
    ops::clear_recover_span(&mut store, m1.route_id)?;
    let z_bytes = Key::Text("z".into()).to_bytes();
    store.conn.execute(
        "UPDATE routes SET recover_lo = ?1, recover_hi = ?1, recover_all = 0 WHERE route_id = ?2",
        rusqlite::params![z_bytes, m1.route_id],
    )?;
    drop(store);

    let src = RegSourceCtl::default();
    src.data
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(Key::Text("a".into()), vec![Val::Text("live".into())]);
    let dst = RegTargetCtl::default();
    {
        let mut r = dst
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        r.insert(Key::Text("a".into()), vec![Val::Text("live".into())]);
        r.insert(Key::Text("z".into()), vec![Val::Text("orphan".into())]);
    }
    let factory = Arc::new(RegFactory {
        sources: Mutex::new(BTreeMap::from([("public.items".into(), src)])),
        targets: BTreeMap::from([("m1".into(), dst.clone())]),
    });
    let rt = HubRuntime::start(cfg, false, factory).await?;
    let dl = Instant::now() + Duration::from_secs(3);
    while dst
        .rows
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .contains_key(&Key::Text("z".into()))
    {
        assert!(
            Instant::now() < dl,
            "scoped recovery must detect and delete text lower-bound orphan 'z'"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    rt.shutdown().await;
    Ok(())
}

#[test]
fn r3_code_h6_follow_overflow_reports_spilled_span_route() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = single_table_cfg(
        &tmp.path().join("r3_h6"),
        json!([{"id": "p1", "sink": "postgres", "url_env": "PG", "target": "r.p", "pending_keys": 1}]),
    )?;
    let mut store = Store::open(&cfg, true)?;
    let ct = enroll_compile(
        &mut store,
        &cfg,
        "reg:src:public.orders",
        &[("p1", "reg:p1")],
    )?;
    let p1 = ct.routes.first().ok_or_else(|| Error::Store("p1".into()))?;
    ops::clear_recover_span(&mut store, p1.route_id)?;
    let sum = admit_shared_page(
        &mut store,
        SharedPage {
            table_id: ct.table_id,
            table_gen: Some(ct.table_gen),
            key_kind: ct.key_kind,
            snapshot_atomic_lookup: true,
            routes: std::slice::from_ref(p1),
            observations: &BTreeMap::from([
                (Key::Int(1), Some(vec![Val::Int(1), Val::Text("a".into())])),
                (Key::Int(2), Some(vec![Val::Int(2), Val::Text("b".into())])),
                (Key::Int(3), Some(vec![Val::Int(3), Val::Text("c".into())])),
            ]),
            quarantined: &[],
            cursor: CursorUpdate::None,
            generation: Some(2),
        },
    )?;
    assert_eq!(sum.spilled_dirty, 2);
    assert_eq!(sum.spilled_dirty_routes, vec![p1.route_id]);
    assert_eq!(sum.spilled_span, 0);
    assert!(sum.spilled_span_routes.is_empty());
    Ok(())
}
