//! ZeroCDC test harness and `#[ignore]` live Docker suites.

mod live_adapters;
mod live_recovery;
mod v2_regressions;

use crate::binding::AdapterFactory;
use crate::codec::{Key, Row, Val};
use crate::config::{Config, Hub, Route, SourceConfig, Table};
use crate::runtime::HubRuntime;
use crate::{
    ApplyOutcome, Change, Error, Result, Snapshot, Source, SourceIdentity, Target, TargetIdentity,
};
use async_trait::async_trait;
use serde_json::json;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

#[derive(Clone, Default)]
pub(crate) struct TestSourceCtl {
    pub data: Arc<Mutex<BTreeMap<Key, Vec<Val>>>>,
}

pub(crate) struct TestSource(pub TestSourceCtl);

#[async_trait]
impl Source for TestSource {
    async fn qualify(&mut self) -> Result<SourceIdentity> {
        Ok(SourceIdentity {
            lineage: "test:src".into(),
            schema_hash: Some("sh".into()),
            lineage_restricted: false,
            snapshot_atomic_lookup: true,
            col_formats: BTreeMap::new(),
            endpoint_id: None,
        })
    }

    async fn upper(&mut self, after: Option<&Key>, high: Option<&Key>) -> Result<Option<Key>> {
        let guard = self
            .0
            .data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(guard
            .keys()
            .rfind(|k| after.is_none_or(|a| *k > a) && high.is_none_or(|h| *k <= h))
            .cloned())
    }

    async fn page(
        &mut self,
        after: Option<&Key>,
        high: Option<&Key>,
        limit: usize,
    ) -> Result<Vec<Row>> {
        let guard = self
            .0
            .data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(guard
            .iter()
            .filter(|(k, _)| after.is_none_or(|a| *k > a) && high.is_none_or(|h| *k <= h))
            .take(limit)
            .map(|(k, v)| Row {
                key: k.clone(),
                vals: v.clone(),
            })
            .collect())
    }

    async fn lookup(&mut self, keys: &[Key]) -> Result<Snapshot> {
        let guard = self
            .0
            .data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut rows = BTreeMap::new();
        for k in keys {
            if let Some(vals) = guard.get(k) {
                rows.insert(
                    k.clone(),
                    Row {
                        key: k.clone(),
                        vals: vals.clone(),
                    },
                );
            }
        }
        Ok(Snapshot {
            rows,
            nonempty: !guard.is_empty(),
            quarantined: Vec::new(),
        })
    }
}

#[derive(Clone, Default)]
pub(crate) struct TestTargetCtl {
    pub rows: Arc<Mutex<BTreeMap<Key, Vec<Val>>>>,
}

pub(crate) struct TestTarget {
    pub id: String,
    pub ctl: TestTargetCtl,
}

#[async_trait]
impl Target for TestTarget {
    async fn qualify(&mut self) -> Result<TargetIdentity> {
        Ok(TargetIdentity {
            lineage: format!("test:{}", self.id),
            schema_hash: "th".into(),
            lineage_restricted: false,
            peak_version: None,
            col_formats: BTreeMap::new(),
            endpoint_id: None,
        })
    }

    async fn lookup(&mut self, keys: &[Key]) -> Result<BTreeMap<Key, Row>> {
        let guard = self
            .ctl
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut out = BTreeMap::new();
        for k in keys {
            if let Some(vals) = guard.get(k) {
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
        let guard = self
            .ctl
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(guard
            .keys()
            .filter(|k| after.is_none_or(|a| *k > a) && high.is_none_or(|h| *k <= h))
            .take(limit)
            .cloned()
            .collect())
    }

    async fn apply(&mut self, changes: &[Change], _verify_readback: bool) -> Result<ApplyOutcome> {
        let mut guard = self
            .ctl
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for c in changes {
            match &c.row {
                Some(r) => {
                    guard.insert(c.key.clone(), r.vals.clone());
                }
                None => {
                    guard.remove(&c.key);
                }
            }
        }
        Ok(ApplyOutcome::Confirmed)
    }
}

pub(crate) struct TestFactory {
    pub src: TestSourceCtl,
    pub targets: BTreeMap<String, TestTargetCtl>,
}

#[async_trait]
impl AdapterFactory for TestFactory {
    async fn open_source(
        &self,
        _cfg: &SourceConfig,
        _table: &Table,
        _hub: &Hub,
    ) -> Result<Box<dyn Source>> {
        Ok(Box::new(TestSource(self.src.clone())))
    }

    async fn open_target(&self, route: &Route, _table: &Table) -> Result<Box<dyn Target>> {
        let ctl = self
            .targets
            .get(&route.id)
            .cloned()
            .ok_or_else(|| Error::Config(format!("missing test target {}", route.id)))?;
        Ok(Box::new(TestTarget {
            id: route.id.clone(),
            ctl,
        }))
    }
}

pub(crate) fn test_cfg(state_dir: &Path, routes: serde_json::Value) -> Result<Config> {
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
        "tables": [{
            "name": "public.orders",
            "key": "id",
            "key_kind": "int",
            "columns": {"amount": "int", "status": "text"},
            "routes": routes
        }]
    }))?;
    cfg.validate()?;
    Ok(cfg)
}

#[tokio::test]
async fn run_once_removes_mirror_orphan_and_preserves_reload_state() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let state_dir = tmp.path().join("hub");
    let cfg = test_cfg(
        &state_dir,
        json!([
            {"id": "orders", "sink": "postgres", "url_env": "PG", "target": "replica.orders", "deletes": "mirror", "removal_limit": 10}
        ]),
    )?;
    let src = TestSourceCtl::default();
    src.data
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(Key::Int(7), vec![Val::Int(1550), Val::Text("paid".into())]);
    let target = TestTargetCtl::default();
    target
        .rows
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(Key::Int(999), vec![Val::Int(0), Val::Text("orphan".into())]);
    let factory = Arc::new(TestFactory {
        src: src.clone(),
        targets: BTreeMap::from([("orders".into(), target.clone())]),
    });

    let rt = HubRuntime::start(cfg.clone(), true, factory.clone()).await?;
    let snap = rt.run_once().await?;
    assert!(snap.healthy);
    assert!(
        !target
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&Key::Int(999))
    );
    assert!(
        target
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(&Key::Int(7))
    );
    assert_eq!(snap.routes.first().map(|r| r.spent), Some(1));
    assert_eq!(snap.routes.first().map(|r| r.recover_active), Some(false));

    // Restarting preserves durable spent and cleared recovery state.
    let rt2 = HubRuntime::start(cfg, false, factory).await?;
    let snap2 = rt2.run_once().await?;
    assert!(snap2.healthy);
    assert_eq!(snap2.routes.first().map(|r| r.spent), Some(1));
    assert_eq!(snap2.routes.first().map(|r| r.recover_active), Some(false));
    Ok(())
}

#[tokio::test]
async fn follow_downward_max_key_move_and_merged_prefix_windowing() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let state_dir = tmp.path().join("merge_win");
    let cfg: Config = serde_json::from_value(json!({
        "source": {"type": "postgres", "url_env": "SOURCE_URL"},
        "hub": {
            "state_dir": state_dir,
            "page_rows": 2,
            "max_store_mb": 16,
            "read_calls_per_second": 1000,
            "interval_ms": 60_000
        },
        "tables": [{
            "name": "public.orders",
            "key": "id",
            "key_kind": "int",
            "columns": {"amount": "int", "status": "text"},
            "routes": [{
                "id": "orders",
                "sink": "postgres",
                "url_env": "PG",
                "target": "replica.orders",
                "deletes": "mirror",
                "removal_limit": 20
            }]
        }]
    }))?;
    cfg.validate()?;

    let src = TestSourceCtl::default();
    {
        let mut d = src
            .data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        d.insert(Key::Int(-2), vec![Val::Int(10), Val::Text("a".into())]);
        d.insert(Key::Int(7), vec![Val::Int(20), Val::Text("b".into())]);
        d.insert(Key::Int(42), vec![Val::Int(30), Val::Text("c".into())]);
    }
    let target = TestTargetCtl::default();
    {
        let mut r = target
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        r.insert(
            Key::Int(-100),
            vec![Val::Int(1), Val::Text("small_orphan".into())],
        );
        r.insert(
            Key::Int(500),
            vec![Val::Int(2), Val::Text("large_orphan".into())],
        );
    }
    let factory = Arc::new(TestFactory {
        src: src.clone(),
        targets: BTreeMap::from([("orders".into(), target.clone())]),
    });

    // Bootstrap with page_rows = 2 removes both small (-100) and large (500) orphans.
    let rt = HubRuntime::start(cfg, true, factory).await?;
    let s1 = rt.once().await?;
    assert!(s1.healthy);
    assert_eq!(
        *target
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        *src.data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    );

    // Move highest key downward (42 -> -99) and run ordinary Follow with page_rows = 2.
    {
        let mut d = src
            .data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        d.remove(&Key::Int(42));
        d.insert(Key::Int(-99), vec![Val::Int(30), Val::Text("moved".into())]);
        d.insert(Key::Int(10), vec![Val::Int(40), Val::Text("new".into())]);
    }
    let s2 = rt.once().await?;
    assert!(s2.healthy);
    assert_eq!(
        *target
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        *src.data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    );
    rt.shutdown().await;
    Ok(())
}
