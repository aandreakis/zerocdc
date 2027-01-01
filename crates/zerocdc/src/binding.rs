//! Adapter factory trait, physical-identity non-overlap, `PlanDiff` preview,
//! qualification, `route drop`, and `recover`.

use crate::codec::CompiledTable;
use crate::config::{
    Config, Deletes, Hub, Route, SourceConfig, Table, route_binding_sig, table_binding_sig,
};
use crate::store::{
    EnrollMeta, Enrollment, StatusSnapshot, Store, StoreHandle, inspect_offline, ops,
};
use crate::{Error, Result, Source, TableStats, Target};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Pluggable adapter factory injected into `HubRuntime` and `plan`.
#[async_trait]
pub trait AdapterFactory: Send + Sync + 'static {
    async fn open_source(
        &self,
        cfg: &SourceConfig,
        table: &Table,
        hub: &Hub,
    ) -> Result<Box<dyn Source>>;

    async fn open_target(&self, route: &Route, table: &Table) -> Result<Box<dyn Target>>;
}

/// Production adapter factory reading endpoint URLs from configured env vars
/// and routing across the SQL and HTTP adapter modules.
pub struct LiveAdapters;

fn require_env_url(env_name: &str) -> Result<String> {
    std::env::var(env_name)
        .ok()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| Error::Config(format!("missing environment variable {env_name}")))
}

#[async_trait]
impl AdapterFactory for LiveAdapters {
    async fn open_source(
        &self,
        cfg: &SourceConfig,
        table: &Table,
        hub: &Hub,
    ) -> Result<Box<dyn Source>> {
        let url = require_env_url(&cfg.url_env)?;
        match cfg.kind {
            crate::Engine::Postgres | crate::Engine::Mysql => {
                crate::sql::source(cfg, table, hub, &url).await
            }
            crate::Engine::Etcd | crate::Engine::Http => {
                crate::http::source(cfg, table, hub, &url).await
            }
        }
    }

    async fn open_target(&self, route: &Route, table: &Table) -> Result<Box<dyn Target>> {
        let url = require_env_url(&route.url_env)?;
        match route.sink {
            crate::Sink::Postgres => crate::sql::target(route, table, &url).await,
            crate::Sink::Opensearch | crate::Sink::Clickhouse => {
                crate::http::target(route, table, &url).await
            }
        }
    }
}

/// Parsed structural representation of PostgreSQL physical identity (`pg2:`).
/// Formats from `pg_catalog.rs`:
/// - Full:       `pg2:<sys_id>:<db_oid>:<rel_oid>:<schema.table>`
/// - Restricted: `pg2:db:<db_name>:<rel_oid>`
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PgLineage<'a> {
    Full {
        sys_id: &'a str,
        db_oid: &'a str,
        rel_oid: &'a str,
        rel_name: &'a str,
    },
    Restricted {
        db_name: &'a str,
        rel_oid: &'a str,
    },
}

fn parse_pg_lineage(lineage: &str) -> Option<PgLineage<'_>> {
    let rest = lineage.strip_prefix("pg2:")?;
    if let Some(db_rest) = rest.strip_prefix("db:") {
        let (db_name, rel_oid) = db_rest.rsplit_once(':')?;
        return Some(PgLineage::Restricted { db_name, rel_oid });
    }
    let mut parts = rest.splitn(4, ':');
    let sys_id = parts.next()?;
    let db_oid = parts.next()?;
    let rel_oid = parts.next()?;
    let rel_name = parts.next()?;
    Some(PgLineage::Full {
        sys_id,
        db_oid,
        rel_oid,
        rel_name,
    })
}

pub(crate) fn pg_same_relation(a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    match (parse_pg_lineage(a), parse_pg_lineage(b)) {
        (
            Some(PgLineage::Full {
                sys_id: sa,
                db_oid: da,
                rel_oid: ra,
                rel_name: na,
            }),
            Some(PgLineage::Full {
                sys_id: sb,
                db_oid: db,
                rel_oid: rb,
                rel_name: nb,
            }),
        ) => sa == sb && da == db && (ra == rb || na == nb),
        (
            Some(PgLineage::Restricted {
                db_name: da,
                rel_oid: ra,
            }),
            Some(PgLineage::Restricted {
                db_name: db,
                rel_oid: rb,
            }),
        ) => da == db && ra == rb,
        // Cross-format full vs restricted: conservative collision if OIDs match.
        (
            Some(PgLineage::Full { rel_oid: ra, .. }),
            Some(PgLineage::Restricted { rel_oid: rb, .. }),
        )
        | (
            Some(PgLineage::Restricted { rel_oid: ra, .. }),
            Some(PgLineage::Full { rel_oid: rb, .. }),
        ) => ra == rb,
        _ => false,
    }
}

/// Normalize a PostgreSQL endpoint identity for restricted cloud instances where
/// `pg_control_system()` is denied (`42501`): `(host_lower, port, db_name, schema, table)`.
pub fn normalize_pg_endpoint(
    host: &str,
    port: u16,
    db_name: &str,
    schema: &str,
    table: &str,
) -> String {
    let bare = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host)
        .to_ascii_lowercase();
    format!("{bare}:{port}/{db_name}/{schema}.{table}")
}

/// Enforce physical-identity non-overlap across sources and targets.
/// Uses `(system_identifier, db_oid, rel_oid)` when available and normalized
/// `(host_lower, port, db_name, schema, table)` endpoint identity when restricted.
pub fn check_physical_non_overlap(
    cfg: &Config,
    source_lineages: &BTreeMap<String, String>,
    source_restricted: &BTreeMap<String, bool>,
    target_lineages: &BTreeMap<String, String>,
) -> Result<()> {
    check_physical_non_overlap_with_endpoints(
        cfg,
        source_lineages,
        source_restricted,
        &BTreeMap::new(),
        target_lineages,
        &BTreeMap::new(),
        &BTreeMap::new(),
    )
}

/// Full structural physical-identity non-overlap check including target restriction flags.
pub fn check_physical_non_overlap_full(
    cfg: &Config,
    source_lineages: &BTreeMap<String, String>,
    source_restricted: &BTreeMap<String, bool>,
    target_lineages: &BTreeMap<String, String>,
    target_restricted: &BTreeMap<String, bool>,
) -> Result<()> {
    check_physical_non_overlap_with_endpoints(
        cfg,
        source_lineages,
        source_restricted,
        &BTreeMap::new(),
        target_lineages,
        target_restricted,
        &BTreeMap::new(),
    )
}

/// Full physical-identity non-overlap check with normalized endpoint identities for
/// cloud PostgreSQL instances where `pg_control_system()` is denied (`42501`).
pub fn check_physical_non_overlap_with_endpoints(
    cfg: &Config,
    source_lineages: &BTreeMap<String, String>,
    source_restricted: &BTreeMap<String, bool>,
    source_endpoints: &BTreeMap<String, String>,
    target_lineages: &BTreeMap<String, String>,
    target_restricted: &BTreeMap<String, bool>,
    target_endpoints: &BTreeMap<String, String>,
) -> Result<()> {
    let mut source_set: Vec<(&str, &str, bool, Option<&str>)> = Vec::new();
    for table in &cfg.tables {
        if let Some(src_lin) = source_lineages.get(&table.name) {
            let restr = source_restricted.get(&table.name).copied().unwrap_or(false)
                || matches!(
                    parse_pg_lineage(src_lin),
                    Some(PgLineage::Restricted { .. })
                );
            let ep = source_endpoints.get(&table.name).map(String::as_str);
            source_set.push((table.name.as_str(), src_lin.as_str(), restr, ep));
        }
    }

    let mut all_targets: Vec<(&str, &str, bool, bool, Option<&str>)> = Vec::new();

    for table in &cfg.tables {
        for route in &table.routes {
            let Some(dst_lin) = target_lineages.get(&route.id) else {
                continue;
            };
            let is_destructive = route.deletes == Deletes::Mirror;
            let dst_restr = target_restricted.get(&route.id).copied().unwrap_or(false)
                || matches!(
                    parse_pg_lineage(dst_lin),
                    Some(PgLineage::Restricted { .. })
                );
            let dst_ep = target_endpoints.get(&route.id).map(String::as_str);

            for &(src_name, src_lin, src_restr, src_ep) in &source_set {
                let overlaps = if src_restr || dst_restr {
                    if let (Some(se), Some(de)) = (src_ep, dst_ep) {
                        se == de
                    } else {
                        true
                    }
                } else {
                    pg_same_relation(dst_lin, src_lin)
                };
                if overlaps {
                    return Err(Error::Hold(format!(
                        "route {:?}: target physical lineage overlaps source table {:?}",
                        route.id, src_name
                    )));
                }
            }

            // Reject overlap whenever either route is mirror (cannot delete a sibling preserve route's rows).
            for &(other_id, other_lin, other_destr, other_restr, other_ep) in &all_targets {
                let overlaps = if other_restr || dst_restr {
                    if let (Some(oe), Some(de)) = (other_ep, dst_ep) {
                        oe == de
                    } else {
                        true
                    }
                } else {
                    pg_same_relation(other_lin, dst_lin)
                };
                if overlaps && (is_destructive || other_destr) {
                    return Err(Error::Hold(format!(
                        "routes {:?} and {:?} overlap on a destructive (mirror) target",
                        other_id, route.id
                    )));
                }
            }
            all_targets.push((
                route.id.as_str(),
                dst_lin.as_str(),
                is_destructive,
                dst_restr,
                dst_ep,
            ));
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PlanAction {
    Enroll,
    Keep,
    Invalidate,
    Error,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanEntry {
    pub table: String,
    pub route: Option<String>,
    pub action: PlanAction,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TableFeasibility {
    pub table: String,
    pub est_rows: Option<u64>,
    pub est_min_pass_sec: Option<f64>,
    pub est_store_mb: Option<f64>,
    pub max_store_mb: u64,
    pub capacity_warning: bool,
}

pub fn compute_table_feasibility(
    cfg: &Config,
    table: &Table,
    stats: TableStats,
) -> TableFeasibility {
    let page_rows = (cfg.hub.page_rows as u64).max(1);
    let rps = u64::from(table.effective_read_calls_per_second(&cfg.hub).max(1));
    let est_min_pass_sec = stats
        .est_rows
        .map(|rows| rows.div_ceil(page_rows) as f64 / rps as f64);
    let est_store_mb = stats
        .est_rows
        .map(|rows| (rows as f64 * table.routes.len().max(1) as f64 * 96.0) / 1_048_576.0);
    let usable_mb = cfg.hub.max_store_mb as f64 * 0.8;
    let capacity_warning = est_store_mb.is_some_and(|mb| mb > usable_mb * 0.65);
    TableFeasibility {
        table: table.name.clone(),
        est_rows: stats.est_rows,
        est_min_pass_sec,
        est_store_mb,
        max_store_mb: cfg.hub.max_store_mb,
        capacity_warning,
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PlanDiff {
    pub ok: bool,
    pub entries: Vec<PlanEntry>,
    #[serde(default)]
    pub tables: Vec<TableFeasibility>,
}

/// Compute a read-only `PlanDiff` comparing `cfg` and qualified lineages against saved state.
pub fn build_plan_diff(
    cfg: &Config,
    existing: Option<&StatusSnapshot>,
    source_lineages: &BTreeMap<String, String>,
    source_restricted: &BTreeMap<String, bool>,
    target_lineages: &BTreeMap<String, String>,
) -> Result<PlanDiff> {
    cfg.validate()?;
    let mut entries = Vec::new();
    let mut ok = true;
    if let Err(err) =
        check_physical_non_overlap(cfg, source_lineages, source_restricted, target_lineages)
    {
        ok = false;
        entries.push(PlanEntry {
            table: "*".into(),
            route: None,
            action: PlanAction::Error,
            reason: err.to_string(),
        });
    }
    for table in &cfg.tables {
        let Some(src_lin) = source_lineages.get(&table.name) else {
            ok = false;
            entries.push(PlanEntry {
                table: table.name.clone(),
                route: None,
                action: PlanAction::Error,
                reason: "missing qualified source lineage".into(),
            });
            continue;
        };
        let _t_sig = table_binding_sig(&cfg.source, table, src_lin)?;
        let prev_table = existing.and_then(|s| s.tables.iter().find(|t| t.name == table.name));
        match prev_table {
            None => entries.push(PlanEntry {
                table: table.name.clone(),
                route: None,
                action: PlanAction::Enroll,
                reason: "new table enrollment".into(),
            }),
            Some(pt) if pt.source_lineage != *src_lin => {
                ok = false;
                entries.push(PlanEntry {
                    table: table.name.clone(),
                    route: None,
                    action: PlanAction::Error,
                    reason: "source lineage changed".into(),
                });
            }
            Some(pt) if pt.key_kind != table.key_kind => {
                ok = false;
                entries.push(PlanEntry {
                    table: table.name.clone(),
                    route: None,
                    action: PlanAction::Error,
                    reason: "table key_kind changed".into(),
                });
            }
            Some(_) => entries.push(PlanEntry {
                table: table.name.clone(),
                route: None,
                action: PlanAction::Keep,
                reason: "source lineage intact".into(),
            }),
        }
        for route in &table.routes {
            let Some(dst_lin) = target_lineages.get(&route.id) else {
                ok = false;
                entries.push(PlanEntry {
                    table: table.name.clone(),
                    route: Some(route.id.clone()),
                    action: PlanAction::Error,
                    reason: "missing qualified target lineage".into(),
                });
                continue;
            };
            let r_sig = route_binding_sig(table, route, src_lin, dst_lin)?;
            let prev_route = existing.and_then(|s| s.routes.iter().find(|r| r.name == route.id));
            match prev_route {
                None => entries.push(PlanEntry {
                    table: table.name.clone(),
                    route: Some(route.id.clone()),
                    action: PlanAction::Enroll,
                    reason: "new route enrollment".into(),
                }),
                Some(pr) if pr.target_lineage != *dst_lin => {
                    ok = false;
                    entries.push(PlanEntry {
                        table: table.name.clone(),
                        route: Some(route.id.clone()),
                        action: PlanAction::Error,
                        reason: "target lineage changed".into(),
                    });
                }
                Some(pr) if pr.binding_sig != r_sig => {
                    entries.push(PlanEntry {
                        table: table.name.clone(),
                        route: Some(route.id.clone()),
                        action: PlanAction::Invalidate,
                        reason: "route binding changed".into(),
                    });
                }
                Some(pr) if pr.held_reason.is_some() => entries.push(PlanEntry {
                    table: table.name.clone(),
                    route: Some(route.id.clone()),
                    action: PlanAction::Invalidate,
                    reason: format!(
                        "route currently held: {}",
                        pr.held_reason.as_deref().unwrap_or("")
                    ),
                }),
                Some(_) => entries.push(PlanEntry {
                    table: table.name.clone(),
                    route: Some(route.id.clone()),
                    action: PlanAction::Keep,
                    reason: "target lineage intact".into(),
                }),
            }
        }
    }
    Ok(PlanDiff {
        ok,
        entries,
        tables: Vec::new(),
    })
}

/// Qualified live adapters returned by `qualify_and_enroll`.
pub struct QualifiedSet {
    pub enrollment: Enrollment,
    pub compiled_tables: Vec<CompiledTable>,
    pub source_lineages: BTreeMap<String, String>,
    pub source_restricted: BTreeMap<String, bool>,
    pub source_endpoints: BTreeMap<String, String>,
    pub source_schema_hashes: BTreeMap<String, Option<String>>,
    pub source_atomic_lookup: BTreeMap<String, bool>,
    pub target_lineages: BTreeMap<String, String>,
    pub target_restricted: BTreeMap<String, bool>,
    pub target_endpoints: BTreeMap<String, String>,
    pub sources: BTreeMap<String, Box<dyn Source>>,
    pub targets: BTreeMap<String, Box<dyn Target>>,
}

fn check_col_formats(
    route_id: &str,
    src_formats: &BTreeMap<String, String>,
    dst_formats: &BTreeMap<String, String>,
) -> Result<()> {
    for (col, src_fmt) in src_formats {
        if let Some(dst_fmt) = dst_formats.get(col)
            && src_fmt != dst_fmt
            && (src_fmt == "pg:json" || src_fmt == "pg:jsonb")
            && (dst_fmt == "pg:json" || dst_fmt == "pg:jsonb")
        {
            return Err(Error::Hold(format!(
                "route {route_id:?}: column {col:?} mixes PostgreSQL {src_fmt} and {dst_fmt}; matching json/jsonb types are required for exact canonical equality"
            )));
        }
    }
    Ok(())
}

/// Open and qualify every source and target, enforce physical non-overlap,
/// and enroll/reconcile per-`(table, route)` signatures atomically.
pub async fn qualify_and_enroll(
    cfg: &Config,
    store: &StoreHandle,
    factory: &dyn AdapterFactory,
) -> Result<QualifiedSet> {
    cfg.validate()?;
    let mut sources = BTreeMap::new();
    let mut targets = BTreeMap::new();
    let mut source_lineages = BTreeMap::new();
    let mut source_restricted = BTreeMap::new();
    let mut source_endpoints = BTreeMap::new();
    let mut source_schema_hashes = BTreeMap::new();
    let mut source_atomic_lookup = BTreeMap::new();
    let mut target_lineages = BTreeMap::new();
    let mut target_restricted = BTreeMap::new();
    let mut target_endpoints = BTreeMap::new();
    let mut target_peak_versions = BTreeMap::new();

    let existing = store.status_snapshot().await.ok();
    let mut held_targets: BTreeMap<String, String> = BTreeMap::new();

    for table in &cfg.tables {
        let mut src = factory.open_source(&cfg.source, table, &cfg.hub).await?;
        let sid = src.qualify().await?;
        if !sid.snapshot_atomic_lookup
            && table
                .routes
                .iter()
                .any(|r| r.deletes == Deletes::Mirror && r.allow_empty)
        {
            return Err(Error::Config(format!(
                "table {:?}: allow_empty is rejected on mirror routes when source snapshot_atomic_lookup is false",
                table.name
            )));
        }
        let src_lin = sid.lineage;
        let src_col_formats = sid.col_formats;
        source_lineages.insert(table.name.clone(), src_lin.clone());
        source_restricted.insert(table.name.clone(), sid.lineage_restricted);
        if let Some(ep) = sid.endpoint_id {
            source_endpoints.insert(table.name.clone(), ep);
        }
        source_schema_hashes.insert(table.name.clone(), sid.schema_hash);
        source_atomic_lookup.insert(table.name.clone(), sid.snapshot_atomic_lookup);
        sources.insert(table.name.clone(), src);
        for route in &table.routes {
            let prev = existing
                .as_ref()
                .and_then(|s| s.routes.iter().find(|r| r.name == route.id));
            let opened = match factory.open_target(route, table).await {
                Ok(mut dst) => match dst.qualify().await {
                    Ok(tid) => Ok((dst, tid)),
                    Err(err) => Err(err),
                },
                Err(err) => Err(err),
            };
            match opened {
                Ok((dst, tid)) => {
                    check_col_formats(&route.id, &src_col_formats, &tid.col_formats)?;
                    target_lineages.insert(route.id.clone(), tid.lineage);
                    target_restricted.insert(route.id.clone(), tid.lineage_restricted);
                    if let Some(ep) = tid.endpoint_id {
                        target_endpoints.insert(route.id.clone(), ep);
                    }
                    target_peak_versions.insert(route.id.clone(), tid.peak_version);
                    targets.insert(route.id.clone(), dst);
                }
                Err(err) => {
                    let unchanged_binding = prev.is_some_and(|pr| {
                        route_binding_sig(table, route, &src_lin, &pr.target_lineage)
                            .is_ok_and(|sig| sig == pr.binding_sig)
                    });
                    if let Some(pr) = prev
                        && unchanged_binding
                    {
                        target_lineages.insert(route.id.clone(), pr.target_lineage.clone());
                        target_restricted.insert(route.id.clone(), pr.lineage_restricted);
                        let (_, inner) = err.unwrap_before_effect();
                        if !matches!(inner, Error::Unavailable { .. }) {
                            held_targets.insert(route.id.clone(), inner.to_string());
                        }
                    } else {
                        return Err(err);
                    }
                }
            }
        }
    }

    check_physical_non_overlap_with_endpoints(
        cfg,
        &source_lineages,
        &source_restricted,
        &source_endpoints,
        &target_lineages,
        &target_restricted,
        &target_endpoints,
    )?;

    let meta = EnrollMeta {
        source_lineages: source_lineages.clone(),
        source_restricted: source_restricted.clone(),
        source_schema_hashes: source_schema_hashes.clone(),
        target_lineages: target_lineages.clone(),
        target_peak_versions,
    };

    let enrollment = store
        .enroll_or_reconcile_config_with_meta(cfg.clone(), meta)
        .await?;

    for (route_name, reason) in held_targets {
        if let Some(&rid) = enrollment.route_ids.get(&route_name) {
            store.set_route_held(rid, reason).await?;
        }
    }
    let mut compiled_tables = Vec::with_capacity(cfg.tables.len());
    for table in &cfg.tables {
        let tid = *enrollment
            .table_ids
            .get(&table.name)
            .ok_or_else(|| Error::Store(format!("missing table_id for {:?}", table.name)))?;
        let tgen = enrollment.table_gens.get(&table.name).copied().unwrap_or(1);
        let mut ct = CompiledTable::compile_with_gens(
            tid,
            tgen,
            table,
            &enrollment.route_ids,
            &enrollment.route_binding_gens,
        )?;
        ct.snapshot_atomic_lookup = source_atomic_lookup
            .get(&table.name)
            .copied()
            .unwrap_or(true);
        compiled_tables.push(ct);
    }
    Ok(QualifiedSet {
        enrollment,
        compiled_tables,
        source_lineages,
        source_restricted,
        source_endpoints,
        source_schema_hashes,
        source_atomic_lookup,
        target_lineages,
        target_restricted,
        target_endpoints,
        sources,
        targets,
    })
}

/// Read-only offline plan check against saved SQLite state (distinguishing absent store from corruption).
pub async fn plan_offline(cfg: &Config, factory: &dyn AdapterFactory) -> Result<PlanDiff> {
    cfg.validate()?;
    let db_path = cfg.hub.state_dir.join("hub.sqlite");
    let existing = if db_path.try_exists()? {
        Some(inspect_offline(&cfg.hub.state_dir)?)
    } else {
        None
    };
    let mut source_lineages = BTreeMap::new();
    let mut source_restricted = BTreeMap::new();
    let mut source_endpoints = BTreeMap::new();
    let mut target_lineages = BTreeMap::new();
    let mut target_restricted = BTreeMap::new();
    let mut target_endpoints = BTreeMap::new();
    let mut feasibilities = Vec::with_capacity(cfg.tables.len());
    for table in &cfg.tables {
        let mut src = factory.open_source(&cfg.source, table, &cfg.hub).await?;
        let sid = src.qualify().await?;
        let stats = src.table_stats().await.unwrap_or_default();
        feasibilities.push(compute_table_feasibility(cfg, table, stats));
        let src_col_formats = sid.col_formats;
        source_lineages.insert(table.name.clone(), sid.lineage);
        source_restricted.insert(table.name.clone(), sid.lineage_restricted);
        if let Some(ep) = sid.endpoint_id {
            source_endpoints.insert(table.name.clone(), ep);
        }
        for route in &table.routes {
            let mut dst = factory.open_target(route, table).await?;
            let tid = dst.qualify().await?;
            check_col_formats(&route.id, &src_col_formats, &tid.col_formats)?;
            target_lineages.insert(route.id.clone(), tid.lineage);
            target_restricted.insert(route.id.clone(), tid.lineage_restricted);
            if let Some(ep) = tid.endpoint_id {
                target_endpoints.insert(route.id.clone(), ep);
            }
        }
    }
    let mut diff = build_plan_diff(
        cfg,
        existing.as_ref(),
        &source_lineages,
        &source_restricted,
        &target_lineages,
    )?;
    if let Err(err) = check_physical_non_overlap_with_endpoints(
        cfg,
        &source_lineages,
        &source_restricted,
        &source_endpoints,
        &target_lineages,
        &target_restricted,
        &target_endpoints,
    ) {
        if diff.ok {
            diff.ok = false;
            diff.entries.push(PlanEntry {
                table: "*".into(),
                route: None,
                action: PlanAction::Error,
                reason: err.to_string(),
            });
        }
    } else if !diff.ok
        && diff
            .entries
            .iter()
            .all(|e| e.action != PlanAction::Error || e.table == "*")
    {
        diff.entries
            .retain(|e| !(e.action == PlanAction::Error && e.table == "*"));
        diff.ok = diff.entries.iter().all(|e| e.action != PlanAction::Error);
    }
    diff.tables = feasibilities;
    Ok(diff)
}

/// Offline idle route drop (acquires `owner.lock` so it cannot race a running Hub).
pub fn drop_route_offline(cfg: &Config, route_name: &str) -> Result<()> {
    let mut store = Store::open(cfg, false)?;
    ops::drop_route(&mut store, route_name)
}

/// Offline recovery: normalizes lingering `in_flight = 1` rows first so
/// `--renew-allowance` cannot race crashed in-flight deletions.
pub fn recover_offline(cfg: &Config, route_name: &str, renew_allowance: bool) -> Result<()> {
    let mut store = Store::open(cfg, false)?;
    ops::mark_crashed_in_flight_uncertain(&mut store, cfg)?;
    let route_cfg = cfg
        .tables
        .iter()
        .flat_map(|t| &t.routes)
        .find(|r| r.id == route_name)
        .ok_or_else(|| Error::Denied(format!("unknown route {route_name:?}")))?;
    ops::recover_route(
        &mut store,
        route_name,
        route_cfg.allow_empty,
        renew_allowance,
    )
}
