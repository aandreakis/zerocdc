//! Atomic SQLite WAL transitions implementing ZeroCDC's invariants.

use super::{
    AdmitSummary, BatchItem, CLEAN_CHECKPOINT_STRIDE, CommitBatchInfo, CursorUpdate, EnrollMeta,
    Enrollment, JobRecord, JobStage, PreparedBatch, RouteBindingRow, RouteJobState,
    RouteScanProgress, Store, TableCursor, WaitingMeta, decode_outbox_row, find_route_row_by_name,
    i64_to_u64, map_sqlite_err, now_ms, opt_i64_to_u64, read_span, u64_to_i64,
};
use crate::codec::{CompiledRoute, Key, KeyKind, Val, digest_vals, encode_vals, project_vals};
use crate::config::{Config, Deletes, Readback, route_binding_sig, table_binding_sig};
use crate::{Error, Request, Result, Row, Scope};
use rusqlite::{OptionalExtension, Transaction, params};
use std::collections::{BTreeMap, BTreeSet};

pub const MAX_COMPLETED_JOBS: i64 = 256;

/// Outcome passed to `commit_batch_outcome` after a sink send attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchOutcome {
    Confirmed,
    BeforeEffect,
    BeforeEffectHold {
        reason: String,
    },
    MaybeApplied,
    MaybeAppliedHold {
        reason: String,
    },
    Disputed {
        keys: Vec<Key>,
        observed_high: Option<i64>,
    },
    PartialQuarantined {
        quarantined: Vec<(Key, String)>,
    },
    Mixed {
        disputed: Vec<Key>,
        observed_high: Option<i64>,
        quarantined: Vec<(Key, String)>,
    },
}

fn write_span(
    tx: &Transaction<'_>,
    route_id: i64,
    col_prefix: &str,
    span: Option<&Scope>,
) -> Result<()> {
    let (lo, hi, all) = match span {
        None => (None, None, 0i64),
        Some(s) if s.is_all() => (None, None, 1i64),
        Some(s) => (
            s.low.as_ref().map(Key::to_bytes),
            s.high.as_ref().map(Key::to_bytes),
            0i64,
        ),
    };
    let sql = format!(
        "UPDATE routes SET {col_prefix}_lo = ?1, {col_prefix}_hi = ?2, {col_prefix}_all = ?3 WHERE route_id = ?4"
    );
    tx.execute(&sql, params![lo, hi, all, route_id])
        .map_err(map_sqlite_err)?;
    Ok(())
}

struct SpanRaw {
    lo: Option<Vec<u8>>,
    hi: Option<Vec<u8>>,
    all: i64,
}

fn load_span_raw(tx: &Transaction<'_>, route_id: i64, col_prefix: &str) -> Result<SpanRaw> {
    let sql = format!(
        "SELECT {col_prefix}_lo, {col_prefix}_hi, {col_prefix}_all FROM routes WHERE route_id = ?1"
    );
    tx.query_row(&sql, params![route_id], |r| {
        Ok(SpanRaw {
            lo: r.get(0)?,
            hi: r.get(1)?,
            all: r.get(2)?,
        })
    })
    .map_err(map_sqlite_err)
}

fn load_span_or_all(
    tx: &Transaction<'_>,
    route_id: i64,
    kind: KeyKind,
    col_prefix: &str,
) -> Result<Option<Scope>> {
    let row = load_span_raw(tx, route_id, col_prefix)?;
    match read_span(kind, row.lo, row.hi, row.all) {
        Ok(span) => Ok(span),
        Err(_) => {
            write_span(tx, route_id, col_prefix, Some(&Scope::all()))?;
            Ok(Some(Scope::all()))
        }
    }
}

fn widen_route_key(
    tx: &Transaction<'_>,
    route_id: i64,
    kind: KeyKind,
    col_prefix: &str,
    key: &Key,
) -> Result<()> {
    let next = match load_span_or_all(tx, route_id, kind, col_prefix)? {
        None => Scope::key(key.clone()),
        Some(mut existing) => {
            existing.merge_key(key);
            existing
        }
    };
    if let Err(err) = write_span(tx, route_id, col_prefix, Some(&next)) {
        if matches!(err, Error::PageFull) {
            write_span(tx, route_id, col_prefix, Some(&Scope::all()))?;
        } else {
            return Err(err);
        }
    }
    Ok(())
}

fn key_in_any_span(key: &Key, pending: Option<&Scope>, active: Option<&Scope>) -> bool {
    pending.is_some_and(|s| s.contains(key)) || active.is_some_and(|s| s.contains(key))
}

fn next_ord(tx: &Transaction<'_>, route_id: i64) -> Result<i64> {
    let issued: i64 = tx
        .query_row(
            "SELECT issued FROM routes WHERE route_id = ?1",
            params![route_id],
            |r| r.get(0),
        )
        .map_err(map_sqlite_err)?;
    let next = issued
        .checked_add(1)
        .ok_or_else(|| Error::Hold("route ord exhausted i64::MAX".into()))?;
    tx.execute(
        "UPDATE routes SET issued = ?1 WHERE route_id = ?2",
        params![next, route_id],
    )
    .map_err(map_sqlite_err)?;
    Ok(next)
}

fn outbox_waiting_count(tx: &Transaction<'_>, route_id: i64) -> Result<usize> {
    let n: i64 = tx
        .query_row(
            "SELECT count(*) FROM outbox WHERE r = ?1 AND in_flight = 0",
            params![route_id],
            |r| r.get(0),
        )
        .map_err(map_sqlite_err)?;
    Ok(usize::try_from(n).unwrap_or(usize::MAX))
}

fn mark_dirty_or_spill_by_id(
    tx: &Transaction<'_>,
    route_id: i64,
    key_kind: KeyKind,
    key: &Key,
    key_bytes: &[u8],
) -> Result<bool> {
    let res = tx.execute(
        "INSERT INTO baseline(r, k, digest, suspect_gen) VALUES(?1, ?2, NULL, NULL)
         ON CONFLICT(r, k) DO UPDATE SET digest = NULL, suspect_gen = NULL",
        params![route_id, key_bytes],
    );
    match res {
        Ok(_) => Ok(true),
        Err(e) => {
            let mapped = map_sqlite_err(e);
            if matches!(mapped, Error::PageFull) {
                let _ = tx.execute(
                    "UPDATE baseline SET digest = NULL, suspect_gen = NULL WHERE r = ?1 AND k = ?2",
                    params![route_id, key_bytes],
                );
                widen_route_key(tx, route_id, key_kind, "recover", key)?;
                Ok(false)
            } else {
                Err(mapped)
            }
        }
    }
}

fn mark_dirty_or_spill(
    tx: &Transaction<'_>,
    route: &CompiledRoute,
    key_kind: KeyKind,
    key: &Key,
    key_bytes: &[u8],
) -> Result<bool> {
    mark_dirty_or_spill_by_id(tx, route.route_id, key_kind, key, key_bytes)
}

fn prune_completed_jobs(tx: &Transaction<'_>) -> Result<()> {
    tx.execute(
        "DELETE FROM jobs
         WHERE stage = 'complete'
           AND id NOT IN (
               SELECT id FROM jobs
               WHERE stage = 'complete'
               ORDER BY accepted_ms DESC, id DESC
               LIMIT ?1
           )",
        params![MAX_COMPLETED_JOBS],
    )
    .map_err(map_sqlite_err)?;
    Ok(())
}

/// Enroll new tables/routes or reconcile per-`(table, route)` binding signatures independently.
/// Changing a route's column subset bumps `binding_gen`, drops unsent waiting rows (so old
/// positional blobs are never decoded under the new projection), invalidates only that route's
/// `baseline`, and marks `recover_all = 1` without touching siblings.
pub fn enroll_or_reconcile_config(
    store: &mut Store,
    cfg: &Config,
    source_lineages: &BTreeMap<String, String>,
    source_restricted: &BTreeMap<String, bool>,
    target_lineages: &BTreeMap<String, String>,
) -> Result<Enrollment> {
    enroll_or_reconcile_config_with_meta(
        store,
        cfg,
        &EnrollMeta {
            source_lineages: source_lineages.clone(),
            source_restricted: source_restricted.clone(),
            source_schema_hashes: BTreeMap::new(),
            target_lineages: target_lineages.clone(),
            target_peak_versions: BTreeMap::new(),
        },
    )
}

pub fn enroll_or_reconcile_config_with_meta(
    store: &mut Store,
    cfg: &Config,
    meta: &EnrollMeta,
) -> Result<Enrollment> {
    cfg.validate()?;
    store.tx(|tx| {
        let mut out = Enrollment::default();
        let active_route_names: BTreeSet<&str> = cfg
            .tables
            .iter()
            .flat_map(|t| t.routes.iter().map(|r| r.id.as_str()))
            .collect();
        for table in &cfg.tables {
            let src_lineage = meta.source_lineages.get(&table.name).ok_or_else(|| {
                Error::Config(format!("missing source lineage for {:?}", table.name))
            })?;
            let src_restr =
                i64::from(meta.source_restricted.get(&table.name).copied().unwrap_or(false));
            let src_schema = meta
                .source_schema_hashes
                .get(&table.name)
                .and_then(Clone::clone);
            let t_sig = table_binding_sig(&cfg.source, table, src_lineage)?;
            struct ExistingTableRow {
                tid: i64,
                old_kind: String,
                old_t_sig: String,
                old_lineage: String,
                old_schema: Option<String>,
                old_table_gen: i64,
                generation_num: i64,
            }
            let existing_table: Option<ExistingTableRow> = tx
                .query_row(
                    "SELECT table_id, key_kind, binding_sig, source_lineage, schema_hash, table_gen, generation
                     FROM tables WHERE name = ?1",
                    params![table.name],
                    |r| {
                        Ok(ExistingTableRow {
                            tid: r.get(0)?,
                            old_kind: r.get(1)?,
                            old_t_sig: r.get(2)?,
                            old_lineage: r.get(3)?,
                            old_schema: r.get(4)?,
                            old_table_gen: r.get(5)?,
                            generation_num: r.get(6)?,
                        })
                    },
                )
                .optional()
                .map_err(map_sqlite_err)?;
            let (table_id, table_gen, current_gen) = match existing_table {
                None => {
                    tx.execute(
                        "INSERT INTO tables(name, key_kind, binding_sig, source_lineage, lineage_restricted, schema_hash, table_gen, generation)
                         VALUES(?1, ?2, ?3, ?4, ?5, ?6, 1, 0)",
                        params![
                            table.name,
                            table.key_kind.tag(),
                            t_sig,
                            src_lineage,
                            src_restr,
                            src_schema
                        ],
                    )
                    .map_err(map_sqlite_err)?;
                    (tx.last_insert_rowid(), 1i64, 0i64)
                }
                Some(ExistingTableRow {
                    tid,
                    old_kind,
                    old_t_sig,
                    old_lineage,
                    old_schema,
                    old_table_gen,
                    generation_num,
                }) => {
                    if old_kind != table.key_kind.tag() {
                        return Err(Error::Hold(format!(
                            "table {:?}: key_kind changed from {old_kind} to {}",
                            table.name,
                            table.key_kind.tag()
                        )));
                    }
                    if old_lineage != *src_lineage {
                        return Err(Error::Hold(format!(
                            "table {:?}: source lineage changed",
                            table.name
                        )));
                    }
                    if old_t_sig == t_sig
                        && let (Some(old_sh), Some(new_sh)) = (&old_schema, &src_schema)
                        && old_sh != new_sh
                    {
                        return Err(Error::Hold(format!(
                            "table {:?}: source schema_hash drifted",
                            table.name
                        )));
                    }
                    let next_table_gen = if old_t_sig != t_sig {
                        old_table_gen
                            .checked_add(1)
                            .ok_or_else(|| Error::Hold("table_gen exhausted i64::MAX".into()))?
                    } else {
                        old_table_gen
                    };
                    let next_schema = src_schema.or(old_schema);
                    tx.execute(
                        "UPDATE tables SET binding_sig = ?1, lineage_restricted = ?2, schema_hash = ?3, table_gen = ?4
                         WHERE table_id = ?5",
                        params![t_sig, src_restr, next_schema, next_table_gen, tid],
                    )
                    .map_err(map_sqlite_err)?;
                    (tid, next_table_gen, generation_num)
                }
            };
            out.table_ids.insert(table.name.clone(), table_id);
            out.table_gens.insert(table.name.clone(), table_gen);

            for route in &table.routes {
                let dst_lineage = meta.target_lineages.get(&route.id).ok_or_else(|| {
                    Error::Config(format!("missing target lineage for {:?}", route.id))
                })?;
                let r_sig = route_binding_sig(table, route, src_lineage, dst_lineage)?;
                let rem_limit = route.removal_limit.map(u64_to_i64).transpose()?;
                let max_del_pass = route.max_deletes_per_pass.map(u64_to_i64).transpose()?;
                let max_del_bps = route.max_delete_bps.map(i64::from);
                let peak_ver = meta
                    .target_peak_versions
                    .get(&route.id)
                    .and_then(|v| *v)
                    .filter(|&v| v > 0);
                let seed_gen_val = current_gen
                    .checked_add(1)
                    .ok_or_else(|| Error::Hold("table generation exhausted i64::MAX".into()))?;
                let existing_route = find_route_row_by_name(tx, &route.id)?;
                let (route_id, binding_gen) = match existing_route {
                    None => {
                        let init_issued = peak_ver.unwrap_or(0);
                        tx.execute(
                            "INSERT INTO routes(table_id, name, binding_sig, binding_gen, target_lineage, lineage_restricted, deletes, issued, seed_gen, removal_limit, max_deletes_per_pass, max_delete_bps, recover_all)
                             VALUES(?1, ?2, ?3, 1, ?4, 0, ?5, ?6, ?7, ?8, ?9, ?10, 1)",
                            params![
                                table_id,
                                route.id,
                                r_sig,
                                dst_lineage,
                                route.deletes.tag(),
                                init_issued,
                                seed_gen_val,
                                rem_limit,
                                max_del_pass,
                                max_del_bps
                            ],
                        )
                        .map_err(map_sqlite_err)?;
                        let rid = tx.last_insert_rowid();
                        out.invalidated_routes.push(route.id.clone());
                        (rid, 1i64)
                    }
                    Some(RouteBindingRow {
                        route_id: rid,
                        table_id: old_tid,
                        binding_sig: old_sig,
                        binding_gen: old_bgen,
                        target_lineage: old_lineage,
                    }) => {
                        if old_tid != table_id {
                            return Err(Error::Hold(format!(
                                "route {:?}: moved across tables",
                                route.id
                            )));
                        }
                        if old_lineage != *dst_lineage {
                            return Err(Error::Hold(format!(
                                "route {:?}: target lineage changed",
                                route.id
                            )));
                        }
                        if old_sig != r_sig {
                            let next_bgen = old_bgen
                                .checked_add(1)
                                .ok_or_else(|| Error::Hold("binding_gen exhausted i64::MAX".into()))?;
                            tx.execute("DELETE FROM outbox WHERE r = ?1", params![rid])
                                .map_err(map_sqlite_err)?;
                            tx.execute(
                                "UPDATE baseline SET digest = NULL WHERE r = ?1",
                                params![rid],
                            )
                            .map_err(map_sqlite_err)?;
                            tx.execute(
                                "UPDATE routes SET binding_sig = ?1, binding_gen = ?2, deletes = ?3, issued = MAX(issued, ?4), removal_limit = ?5, max_deletes_per_pass = ?6, max_delete_bps = ?7, recover_all = 1, coverage_ms = NULL WHERE route_id = ?8",
                                params![
                                    r_sig,
                                    next_bgen,
                                    route.deletes.tag(),
                                    peak_ver.unwrap_or(0),
                                    rem_limit,
                                    max_del_pass,
                                    max_del_bps,
                                    rid
                                ],
                            )
                            .map_err(map_sqlite_err)?;
                            out.invalidated_routes.push(route.id.clone());
                            (rid, next_bgen)
                        } else {
                            tx.execute(
                                "UPDATE routes SET issued = MAX(issued, ?1), removal_limit = ?2, max_deletes_per_pass = ?3, max_delete_bps = ?4, deletes = ?5 WHERE route_id = ?6",
                                params![
                                    peak_ver.unwrap_or(0),
                                    rem_limit,
                                    max_del_pass,
                                    max_del_bps,
                                    route.deletes.tag(),
                                    rid
                                ],
                            )
                            .map_err(map_sqlite_err)?;
                            (rid, old_bgen)
                        }
                    }
                };
                // C3: On physical target takeover (including A -> B -> A with dormant prior routes),
                // invalidate every other durable route sharing this target_lineage when the peer
                // is dormant/omitted or either route is mirror.
                let mut peer_stmt = tx
                    .prepare(
                        "SELECT route_id, name, deletes, target_lineage FROM routes WHERE route_id != ?1",
                    )
                    .map_err(map_sqlite_err)?;
                let peers = peer_stmt
                    .query_map(params![route_id], |r| {
                        Ok((
                            r.get::<_, i64>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, String>(3)?,
                        ))
                    })
                    .map_err(map_sqlite_err)?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(map_sqlite_err)?;
                drop(peer_stmt);
                for (peer_rid, peer_name, peer_deletes, peer_lin) in peers {
                    if !crate::binding::pg_same_relation(&peer_lin, dst_lineage) {
                        continue;
                    }
                    let invalidate_peer = !active_route_names.contains(peer_name.as_str())
                        || peer_deletes == Deletes::Mirror.tag()
                        || route.deletes == Deletes::Mirror;
                    if !invalidate_peer {
                        continue;
                    }
                    tx.execute(
                        "UPDATE baseline SET digest = NULL WHERE r = ?1",
                        params![peer_rid],
                    )
                    .map_err(map_sqlite_err)?;
                    tx.execute(
                        "UPDATE routes SET recover_all = 1, coverage_ms = NULL WHERE route_id = ?1",
                        params![peer_rid],
                    )
                    .map_err(map_sqlite_err)?;
                }
                out.route_ids.insert(route.id.clone(), route_id);
                out.route_binding_gens.insert(route.id.clone(), binding_gen);
            }
        }
        Ok(out)
    })
}

/// Remove an idle route cleanly without disturbing sibling routes.
/// Rejects dropping while outbox rows, active/pending recovery spans, or active jobs remain.
pub fn drop_route(store: &mut Store, route_name: &str) -> Result<()> {
    store.tx(|tx| {
        let Some(RouteBindingRow { route_id: rid, .. }) = find_route_row_by_name(tx, route_name)?
        else {
            return Err(Error::Denied(format!("unknown route {route_name:?}")));
        };
        let queued: i64 = tx
            .query_row(
                "SELECT count(*) FROM outbox WHERE r = ?1",
                params![rid],
                |r| r.get(0),
            )
            .map_err(map_sqlite_err)?;
        if queued > 0 {
            return Err(Error::Denied(format!(
                "route {route_name:?} still has queued or in-flight outbox rows"
            )));
        }
        let has_spans: bool = tx
            .query_row(
                "SELECT (recover_all != 0 OR recover_lo IS NOT NULL OR recover_hi IS NOT NULL
                      OR active_recover_all != 0 OR active_recover_lo IS NOT NULL OR active_recover_hi IS NOT NULL)
                 FROM routes WHERE route_id = ?1",
                params![rid],
                |r| Ok(r.get::<_, i64>(0)? != 0),
            )
            .map_err(map_sqlite_err)?;
        if has_spans {
            return Err(Error::Denied(format!(
                "route {route_name:?} still has active recovery obligations"
            )));
        }
        let active_jobs: i64 = tx
            .query_row(
                "SELECT count(*) FROM jobs WHERE stage != 'complete'",
                [],
                |r| r.get(0),
            )
            .map_err(map_sqlite_err)?;
        if active_jobs > 0 {
            let mut stmt = tx
                .prepare("SELECT routes_json FROM jobs WHERE stage != 'complete'")
                .map_err(map_sqlite_err)?;
            let lists = stmt
                .query_map([], |r| r.get::<_, String>(0))
                .map_err(map_sqlite_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(map_sqlite_err)?;
            for raw in lists {
                let routes: Vec<String> = serde_json::from_str(&raw)?;
                if routes.iter().any(|n| n == route_name) {
                    return Err(Error::Denied(format!(
                        "route {route_name:?} is referenced by an active job"
                    )));
                }
            }
        }
        tx.execute("DELETE FROM baseline WHERE r = ?1", params![rid])
            .map_err(map_sqlite_err)?;
        tx.execute("DELETE FROM routes WHERE route_id = ?1", params![rid])
            .map_err(map_sqlite_err)?;
        Ok(())
    })
}

/// Clear a route hold (`recover`) after validating safety conditions (`empty_hold`,
/// `--renew-allowance` when `removal_limit` is exhausted, and no live non-uncertain
/// in-flight deletions during allowance renewal). Preserves frozen `outbox.uncertain = 1`
/// rows (so retries keep `verify_readback = true` and never refund `spent`) and leaves
/// clean baseline digests intact.
pub fn recover_route(
    store: &mut Store,
    route_name: &str,
    allow_empty: bool,
    renew_allowance: bool,
) -> Result<()> {
    store.tx(|tx| {
        let Some(RouteBindingRow { route_id: rid, .. }) = find_route_row_by_name(tx, route_name)?
        else {
            return Err(Error::Denied(format!("unknown route {route_name:?}")));
        };
        let (held_reason, deletes_tag, empty_hold): (Option<String>, String, i64) = tx
            .query_row(
                "SELECT r.held_reason, r.deletes, t.empty_hold
                 FROM routes r JOIN tables t ON t.table_id = r.table_id
                 WHERE r.route_id = ?1",
                params![rid],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .map_err(map_sqlite_err)?;
        if deletes_tag == Deletes::Mirror.tag() && !allow_empty && empty_hold != 0 {
            return Err(Error::Denied(format!(
                "table for route {route_name:?} is still marked empty; confirm nonempty source or enable allow_empty"
            )));
        }
        if renew_allowance {
            let live_inflight_dels: i64 = tx
                .query_row(
                    "SELECT count(*) FROM outbox WHERE r = ?1 AND in_flight = 1 AND uncertain = 0 AND row_blob IS NULL",
                    params![rid],
                    |r| r.get(0),
                )
                .map_err(map_sqlite_err)?;
            if live_inflight_dels > 0 {
                return Err(Error::Denied(format!(
                    "route {route_name:?} has non-uncertain in-flight deletions; quiesce before --renew-allowance"
                )));
            }
        }
        if !renew_allowance
            && held_reason
                .as_deref()
                .is_some_and(|r| r.contains("removal limit"))
        {
            return Err(Error::Denied(format!(
                "route {route_name:?} exhausted removal_limit; pass --renew-allowance to recover"
            )));
        }
        let is_blast_radius_hold = matches!(
            held_reason.as_deref(),
            Some("max_deletes_per_pass exceeded" | "max_delete_bps exceeded")
        );
        if renew_allowance {
            tx.execute(
                "UPDATE routes SET spent = 0, pass_deleted = 0, pass_base_count = 0, held_reason = NULL, readback_streak = 0 WHERE route_id = ?1",
                params![rid],
            )
            .map_err(map_sqlite_err)?;
        } else if is_blast_radius_hold {
            tx.execute(
                "UPDATE routes SET pass_deleted = 0, pass_base_count = 0, held_reason = NULL, readback_streak = 0 WHERE route_id = ?1",
                params![rid],
            )
            .map_err(map_sqlite_err)?;
        } else {
            tx.execute(
                "UPDATE routes SET held_reason = NULL, readback_streak = 0 WHERE route_id = ?1",
                params![rid],
            )
            .map_err(map_sqlite_err)?;
        }
        Ok(())
    })
}

/// Validate preconditions for `recover` before quiescing the worker.
pub fn validate_recover_preconditions(
    store: &Store,
    route_name: &str,
    allow_empty: bool,
    renew_allowance: bool,
) -> Result<()> {
    let tx = &store.conn;
    let row: Option<(i64, String, i64)> = tx
        .query_row(
            "SELECT r.route_id, r.deletes, t.empty_hold
             FROM routes r JOIN tables t ON t.table_id = r.table_id
             WHERE r.name = ?1",
            params![route_name],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(map_sqlite_err)?;
    let Some((rid, deletes_tag, empty_hold)) = row else {
        return Err(Error::Denied(format!("unknown route {route_name:?}")));
    };
    if deletes_tag == Deletes::Mirror.tag() && !allow_empty && empty_hold != 0 {
        return Err(Error::Denied(format!(
            "table for route {route_name:?} is still marked empty; confirm nonempty source or enable allow_empty"
        )));
    }
    if renew_allowance {
        let live_inflight_dels: i64 = tx
            .query_row(
                "SELECT count(*) FROM outbox WHERE r = ?1 AND in_flight = 1 AND uncertain = 0 AND row_blob IS NULL",
                params![rid],
                |r| r.get(0),
            )
            .map_err(map_sqlite_err)?;
        if live_inflight_dels > 0 {
            return Err(Error::Denied(format!(
                "route {route_name:?} has non-uncertain in-flight deletions; quiesce before --renew-allowance"
            )));
        }
    }
    Ok(())
}

/// On cold startup (or offline recovery), any lingering `in_flight = 1` rows in `outbox`
/// belong to a crashed prior owner. Scan ALL routes in SQLite (not only routes in the
/// incoming config), mark them `uncertain = 1`, and mark only those exact batch keys
/// `baseline.digest = NULL` (falling back to single-shot `pending_recover` only on `PageFull`).
pub fn mark_crashed_in_flight_uncertain(store: &mut Store, _cfg: &Config) -> Result<()> {
    store.tx(|tx| {
        let mut r_stmt = tx
            .prepare(
                "SELECT r.route_id, t.key_kind
                 FROM routes r JOIN tables t ON t.table_id = r.table_id
                 ORDER BY r.route_id",
            )
            .map_err(map_sqlite_err)?;
        let routes = r_stmt
            .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))
            .map_err(map_sqlite_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(map_sqlite_err)?;
        drop(r_stmt);
        for (rid, key_kind_tag) in routes {
            let key_kind = KeyKind::parse_tag(&key_kind_tag)?;
            let mut stmt = tx
                .prepare("SELECT k FROM outbox WHERE r = ?1 AND in_flight = 1")
                .map_err(map_sqlite_err)?;
            let keys_raw = stmt
                .query_map(params![rid], |r| r.get::<_, Vec<u8>>(0))
                .map_err(map_sqlite_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(map_sqlite_err)?;
            drop(stmt);
            if keys_raw.is_empty() {
                continue;
            }
            tx.execute(
                "UPDATE outbox SET uncertain = 1 WHERE r = ?1 AND in_flight = 1",
                params![rid],
            )
            .map_err(map_sqlite_err)?;
            for kb in keys_raw {
                match Key::from_bytes(key_kind, &kb) {
                    Ok(key) => {
                        let _ = mark_dirty_or_spill_by_id(tx, rid, key_kind, &key, &kb)?;
                    }
                    Err(_) => {
                        write_span(tx, rid, "recover", Some(&Scope::all()))?;
                    }
                }
            }
        }
        Ok(())
    })
}

/// Atomically record `tables.empty_hold = 1` immediately before any subsequent read or delete dispatch.
pub fn commit_empty_hold(store: &mut Store, table_id: i64) -> Result<()> {
    store.tx(|tx| {
        tx.execute(
            "UPDATE tables SET empty_hold = 1 WHERE table_id = ?1",
            params![table_id],
        )
        .map_err(map_sqlite_err)?;
        Ok(())
    })
}

/// Variant taking compiled routes so `allow_empty` and `deletes == Mirror` are enforced
/// inside the exact same transaction as `tables.empty_hold = 1`.
pub fn commit_empty_hold_for_routes(
    store: &mut Store,
    table_id: i64,
    routes: &[CompiledRoute],
    reason: &str,
) -> Result<()> {
    store.tx(|tx| {
        tx.execute(
            "UPDATE tables SET empty_hold = 1 WHERE table_id = ?1",
            params![table_id],
        )
        .map_err(map_sqlite_err)?;
        for route in routes {
            if route.deletes == Deletes::Mirror && !route.allow_empty {
                tx.execute(
                    "UPDATE routes SET held_reason = ?1 WHERE route_id = ?2 AND held_reason IS NULL",
                    params![reason, route.route_id],
                )
                .map_err(map_sqlite_err)?;
            }
        }
        Ok(())
    })
}

/// Input bundle for `admit_shared_page`.
pub struct SharedPage<'a> {
    pub table_id: i64,
    pub table_gen: Option<i64>,
    pub key_kind: KeyKind,
    pub snapshot_atomic_lookup: bool,
    pub routes: &'a [CompiledRoute],
    pub observations: &'a BTreeMap<Key, Option<Vec<Val>>>,
    pub quarantined: &'a [Key],
    pub cursor: CursorUpdate<'a>,
    pub generation: Option<i64>,
}

/// Admit a shared observation page across participating routes on one table.
/// Validates `(table_id, table_gen)` and per-route `binding_gen`, never suppresses clean
/// digest matches covered by `pending_recover` or `active_recover`, cancels waiting `Preserve`
/// replacements on confirmed absence (evaluating drained jobs), tracks `quarantined` keys
/// symmetrically, enforces 2-pass `suspect_gen` when `snapshot_atomic_lookup` is `false`,
/// marks `baseline.digest = NULL` directly on `pending_keys` overflow (falling back to
/// `pending_recover` only on `PageFull`), and preserves `drain_ord` across coalescing.
pub fn admit_shared_page(store: &mut Store, page: SharedPage<'_>) -> Result<AdmitSummary> {
    let SharedPage {
        table_id,
        table_gen,
        key_kind,
        snapshot_atomic_lookup,
        routes,
        observations,
        quarantined,
        cursor,
        generation,
    } = page;
    store.tx(|tx| {
        let now_i64 = u64_to_i64(now_ms())?;
        let table_row: Option<(i64, i64, i64, i64)> = tx
            .query_row(
                "SELECT table_gen, generation, empty_hold, clean_pages FROM tables WHERE table_id = ?1",
                params![table_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()
            .map_err(map_sqlite_err)?;
        let Some((cur_table_gen, cur_pass_gen, empty_hold, clean_pages)) = table_row else {
            return Ok(AdmitSummary {
                stale: true,
                ..AdmitSummary::default()
            });
        };
        if table_gen.is_some_and(|eg| eg != cur_table_gen) {
            return Ok(AdmitSummary {
                stale: true,
                ..AdmitSummary::default()
            });
        }
        if !matches!(cursor, CursorUpdate::None)
            && generation.is_some_and(|g| g != cur_pass_gen)
        {
            return Ok(AdmitSummary {
                stale: true,
                ..AdmitSummary::default()
            });
        }
        let eff_gen = generation.unwrap_or(cur_pass_gen);
        let mut summary = AdmitSummary::default();
        let qcount_i64 = u64_to_i64(quarantined.len() as u64)?;
        for route in routes {
            let route_row: Option<(Option<String>, i64, i64)> = tx
                .query_row(
                    "SELECT held_reason, seed_gen, binding_gen FROM routes WHERE route_id = ?1",
                    params![route.route_id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()
                .map_err(map_sqlite_err)?;
            let Some((held, seed_gen, cur_bgen)) = route_row else {
                continue;
            };
            if held.is_some() || cur_bgen != route.binding_gen {
                continue;
            }
            if qcount_i64 > 0 {
                tx.execute(
                    "UPDATE routes SET quarantined_count = quarantined_count + ?1, coverage_ms = NULL WHERE route_id = ?2",
                    params![qcount_i64, route.route_id],
                )
                .map_err(map_sqlite_err)?;
                summary.quarantined = summary.quarantined.saturating_add(quarantined.len());
            }
            let pending_span = load_span_or_all(tx, route.route_id, key_kind, "recover")?;
            let active_span = load_span_or_all(tx, route.route_id, key_kind, "active_recover")?;
            let is_seed = generation.is_some_and(|g| g == seed_gen);
            let mut waiting = outbox_waiting_count(tx, route.route_id)?;
            let mut canceled_any = false;
            let mut route_spilled_span = false;
            let mut route_spilled_dirty = false;
            for (key, maybe_vals) in observations {
                let kb = key.to_bytes();
                let in_span = key_in_any_span(key, pending_span.as_ref(), active_span.as_ref());
                let prev_row: Option<(Option<Vec<u8>>, Option<i64>)> = tx
                    .query_row(
                        "SELECT digest, suspect_gen FROM baseline WHERE r = ?1 AND k = ?2",
                        params![route.route_id, kb],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )
                    .optional()
                    .map_err(map_sqlite_err)?;
                let prev = prev_row.as_ref().map(|(d, _)| d.clone());
                let prev_suspect = prev_row.as_ref().and_then(|(_, sg)| *sg);
                match maybe_vals {
                    None => {
                        if route.deletes == Deletes::Preserve {
                            // Capture (ord, drain_ord) before cancelling any unsent waiting replacement.
                            let canceled: Option<(i64, i64)> = tx
                                .query_row(
                                    "SELECT ord, drain_ord FROM outbox WHERE r = ?1 AND k = ?2 AND in_flight = 0",
                                    params![route.route_id, kb],
                                    |r| Ok((r.get(0)?, r.get(1)?)),
                                )
                                .optional()
                                .map_err(map_sqlite_err)?;
                            if let Some((ord, drain_ord)) = canceled {
                                tx.execute(
                                    "DELETE FROM outbox WHERE r = ?1 AND k = ?2 AND in_flight = 0",
                                    params![route.route_id, kb],
                                )
                                .map_err(map_sqlite_err)?;
                                mark_active_jobs_excluded_for_item(
                                    tx,
                                    route,
                                    route.binding_gen,
                                    drain_ord,
                                    ord,
                                    1,
                                )?;
                                canceled_any = true;
                            }
                            if prev.is_some() {
                                tx.execute(
                                    "DELETE FROM baseline WHERE r = ?1 AND k = ?2",
                                    params![route.route_id, kb],
                                )
                                .map_err(map_sqlite_err)?;
                            }
                            tx.execute(
                                "UPDATE routes SET skipped_absences = skipped_absences + 1 WHERE route_id = ?1",
                                params![route.route_id],
                            )
                            .map_err(map_sqlite_err)?;
                            summary.skipped_absences += 1;
                            continue;
                        }
                        if empty_hold != 0 && !route.allow_empty {
                            continue;
                        }
                        let had_row = prev.is_some();
                        let was_dirty = matches!(prev, Some(None));
                        if !had_row && !is_seed && !in_span {
                            summary.suppressed += 1;
                            continue;
                        }
                        if !snapshot_atomic_lookup && prev_suspect.is_none_or(|sg| sg >= eff_gen) {
                            tx.execute(
                                "INSERT INTO baseline(r, k, digest, suspect_gen) VALUES(?1, ?2, NULL, ?3)
                                 ON CONFLICT(r, k) DO UPDATE SET suspect_gen = ?3",
                                params![route.route_id, kb, eff_gen],
                            )
                            .map_err(map_sqlite_err)?;
                            summary.suppressed += 1;
                            continue;
                        }
                        let already_waiting: bool = tx
                            .query_row(
                                "SELECT 1 FROM outbox WHERE r = ?1 AND k = ?2 AND in_flight = 0",
                                params![route.route_id, kb],
                                |_| Ok(true),
                            )
                            .optional()
                            .map_err(map_sqlite_err)?
                            .unwrap_or(false);
                        if !already_waiting && waiting >= route.pending_keys {
                            if mark_dirty_or_spill(tx, route, key_kind, key, &kb)? {
                                summary.spilled_dirty += 1;
                                route_spilled_dirty = true;
                            } else {
                                summary.spilled_span += 1;
                                route_spilled_span = true;
                            }
                            continue;
                        }
                        let ord = match next_ord(tx, route.route_id) {
                            Ok(o) => o,
                            Err(Error::Hold(reason)) => {
                                tx.execute(
                                    "UPDATE routes SET held_reason = ?1 WHERE route_id = ?2 AND held_reason IS NULL",
                                    params![reason, route.route_id],
                                )
                                .map_err(map_sqlite_err)?;
                                break;
                            }
                            Err(e) => return Err(e),
                        };
                        tx.execute(
                            "INSERT INTO outbox(r, k, in_flight, ord, drain_ord, admit_gen, binding_gen, batch_gen, row_blob, uncertain, protected, verify_readback)
                             VALUES(?1, ?2, 0, ?3, ?3, ?4, ?5, 0, NULL, 0, 0, 0)
                             ON CONFLICT(r, k, in_flight) DO UPDATE SET
                                 ord = excluded.ord,
                                 drain_ord = CASE WHEN outbox.protected = 1 THEN MIN(outbox.drain_ord, excluded.drain_ord) ELSE excluded.drain_ord END,
                                 admit_gen = excluded.admit_gen,
                                 binding_gen = excluded.binding_gen,
                                 batch_gen = 0,
                                 row_blob = NULL",
                            params![route.route_id, kb, ord, eff_gen, route.binding_gen],
                        )
                        .map_err(map_sqlite_err)?;
                        if had_row || was_dirty {
                            // Keep the baseline row dirty until commit_batch_outcome confirms deletion
                            // so max_delete_bps remains anchored to the live baseline (not del_only orphans).
                            tx.execute(
                                "UPDATE baseline SET digest = NULL, suspect_gen = NULL WHERE r = ?1 AND k = ?2",
                                params![route.route_id, kb],
                            )
                            .map_err(map_sqlite_err)?;
                        }
                        if !already_waiting {
                            waiting += 1;
                        }
                        summary.enqueued += 1;
                        summary.max_ord = Some(summary.max_ord.map_or(ord, |m| m.max(ord)));
                    }
                    Some(full_vals) => {
                        let projected = project_vals(full_vals, &route.col_mask)?;
                        let digest = digest_vals(&projected).to_vec();
                        let matches_clean =
                            matches!(&prev, Some(Some(prev_d)) if prev_d == &digest);
                        if matches_clean && !is_seed && !in_span {
                            if prev_suspect.is_some() {
                                tx.execute(
                                    "UPDATE baseline SET suspect_gen = NULL WHERE r = ?1 AND k = ?2",
                                    params![route.route_id, kb],
                                )
                                .map_err(map_sqlite_err)?;
                            }
                            summary.suppressed += 1;
                            continue;
                        }
                        let already_waiting: bool = tx
                            .query_row(
                                "SELECT 1 FROM outbox WHERE r = ?1 AND k = ?2 AND in_flight = 0",
                                params![route.route_id, kb],
                                |_| Ok(true),
                            )
                            .optional()
                            .map_err(map_sqlite_err)?
                            .unwrap_or(false);
                        if !already_waiting && waiting >= route.pending_keys {
                            if mark_dirty_or_spill(tx, route, key_kind, key, &kb)? {
                                summary.spilled_dirty += 1;
                                route_spilled_dirty = true;
                            } else {
                                summary.spilled_span += 1;
                                route_spilled_span = true;
                            }
                            continue;
                        }
                        let ord = match next_ord(tx, route.route_id) {
                            Ok(o) => o,
                            Err(Error::Hold(reason)) => {
                                tx.execute(
                                    "UPDATE routes SET held_reason = ?1 WHERE route_id = ?2 AND held_reason IS NULL",
                                    params![reason, route.route_id],
                                )
                                .map_err(map_sqlite_err)?;
                                break;
                            }
                            Err(e) => return Err(e),
                        };
                        let row_blob = encode_vals(&projected);
                        tx.execute(
                            "INSERT INTO outbox(r, k, in_flight, ord, drain_ord, admit_gen, binding_gen, batch_gen, row_blob, uncertain, protected, verify_readback)
                             VALUES(?1, ?2, 0, ?3, ?3, ?4, ?5, 0, ?6, 0, 0, 0)
                             ON CONFLICT(r, k, in_flight) DO UPDATE SET
                                 ord = excluded.ord,
                                 drain_ord = CASE WHEN outbox.protected = 1 THEN MIN(outbox.drain_ord, excluded.drain_ord) ELSE excluded.drain_ord END,
                                 admit_gen = excluded.admit_gen,
                                 binding_gen = excluded.binding_gen,
                                 batch_gen = 0,
                                 row_blob = excluded.row_blob",
                            params![route.route_id, kb, ord, eff_gen, route.binding_gen, row_blob],
                        )
                        .map_err(map_sqlite_err)?;
                        tx.execute(
                            "INSERT INTO baseline(r, k, digest, suspect_gen) VALUES(?1, ?2, ?3, NULL)
                             ON CONFLICT(r, k) DO UPDATE SET digest = excluded.digest, suspect_gen = NULL",
                            params![route.route_id, kb, digest],
                        )
                        .map_err(map_sqlite_err)?;
                        if !already_waiting {
                            waiting += 1;
                        }
                        summary.enqueued += 1;
                        summary.max_ord = Some(summary.max_ord.map_or(ord, |m| m.max(ord)));
                    }
                }
            }
            if route_spilled_span {
                summary.spilled_span_routes.push(route.route_id);
            }
            if route_spilled_dirty {
                summary.spilled_dirty_routes.push(route.route_id);
            }
            if canceled_any {
                complete_drained_jobs(tx, route, now_i64)?;
            }
        }
        // Lazy clean-page cursor checkpointing strictly for Follow updates (never Hints).
        let dirty_page =
            summary.enqueued > 0 || summary.spilled_dirty > 0 || summary.spilled_span > 0;
        match cursor {
            CursorUpdate::None => {}
            CursorUpdate::Advance {
                cursor: next_cursor,
                end: end_key,
            } => {
                if dirty_page || clean_pages + 1 >= CLEAN_CHECKPOINT_STRIDE {
                    tx.execute(
                        "UPDATE tables SET cursor_blob = ?1, end_blob = ?2, clean_pages = 0 WHERE table_id = ?3",
                        params![next_cursor.to_bytes(), end_key.map(Key::to_bytes), table_id],
                    )
                    .map_err(map_sqlite_err)?;
                    summary.checkpointed = true;
                } else {
                    tx.execute(
                        "UPDATE tables SET clean_pages = clean_pages + 1 WHERE table_id = ?1",
                        params![table_id],
                    )
                    .map_err(map_sqlite_err)?;
                }
            }
            CursorUpdate::Complete {
                generation: finished_gen,
            } => {
                tx.execute(
                    "UPDATE tables SET cursor_blob = NULL, end_blob = NULL, clean_pages = 0 WHERE table_id = ?1",
                    params![table_id],
                )
                .map_err(map_sqlite_err)?;
                summary.checkpointed = true;
                let ts = now_i64;
                for route in routes {
                    let seed_gen: Option<i64> = tx
                        .query_row(
                            "SELECT seed_gen FROM routes WHERE route_id = ?1",
                            params![route.route_id],
                            |r| r.get(0),
                        )
                        .optional()
                        .map_err(map_sqlite_err)?;
                    if seed_gen == Some(finished_gen) {
                        tx.execute(
                            "UPDATE routes SET copied_ms = COALESCE(copied_ms, ?1) WHERE route_id = ?2",
                            params![ts, route.route_id],
                        )
                        .map_err(map_sqlite_err)?;
                    }
                }
            }
        }
        Ok(summary)
    })
}

/// Extended input bundle for single-route forced Refresh / Recovery admission.
pub struct ForcedPage<'a> {
    pub table_id: i64,
    pub table_gen: Option<i64>,
    pub key_kind: KeyKind,
    pub snapshot_atomic_lookup: bool,
    pub route: &'a CompiledRoute,
    pub observations: &'a BTreeMap<Key, Option<Vec<Val>>>,
    pub quarantined: &'a [Key],
    pub sink_rows: Option<&'a BTreeMap<Key, Row>>,
    pub pre_lookup_issued: Option<i64>,
    pub pre_lookup_busy: &'a BTreeSet<Key>,
}

/// Single-route forced Refresh/Recovery admission (legacy helper defaulting to atomic lookup,
/// no quarantines, and no compare-before-write sink map).
pub fn admit_forced_page(
    store: &mut Store,
    table_id: i64,
    table_gen: Option<i64>,
    key_kind: KeyKind,
    route: &CompiledRoute,
    observations: &BTreeMap<Key, Option<Vec<Val>>>,
) -> Result<AdmitSummary> {
    let empty_busy = BTreeSet::new();
    admit_forced_page_ext(
        store,
        ForcedPage {
            table_id,
            table_gen,
            key_kind,
            snapshot_atomic_lookup: true,
            route,
            observations,
            quarantined: &[],
            sink_rows: None,
            pre_lookup_issued: None,
            pre_lookup_busy: &empty_busy,
        },
    )
}

/// Single-route forced Refresh/Recovery admission supporting per-key quarantine accounting,
/// 2-pass `suspect_gen` confirmation for non-atomic sources, preserve-cancellation job
/// evaluation, and compare-before-write Refresh filtering (`sink_rows`).
pub fn admit_forced_page_ext(store: &mut Store, page: ForcedPage<'_>) -> Result<AdmitSummary> {
    let ForcedPage {
        table_id,
        table_gen,
        key_kind,
        snapshot_atomic_lookup,
        route,
        observations,
        quarantined,
        sink_rows,
        pre_lookup_issued,
        pre_lookup_busy,
    } = page;
    store.tx(|tx| {
        let now_i64 = u64_to_i64(now_ms())?;
        let table_row: Option<(i64, i64, i64)> = tx
            .query_row(
                "SELECT table_gen, empty_hold, generation FROM tables WHERE table_id = ?1",
                params![table_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .map_err(map_sqlite_err)?;
        let Some((cur_table_gen, empty_hold, cur_pass_gen)) = table_row else {
            return Ok(AdmitSummary {
                stale: true,
                ..AdmitSummary::default()
            });
        };
        if table_gen.is_some_and(|eg| eg != cur_table_gen) {
            return Ok(AdmitSummary {
                stale: true,
                ..AdmitSummary::default()
            });
        }
        let route_meta_row: Option<(i64, i64, Option<i64>)> = tx
            .query_row(
                "SELECT binding_gen, issued, copied_ms FROM routes WHERE route_id = ?1",
                params![route.route_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .map_err(map_sqlite_err)?;
        let Some((cur_bgen, cur_issued, copied_ms)) = route_meta_row else {
            return Ok(AdmitSummary {
                stale: true,
                ..AdmitSummary::default()
            });
        };
        if cur_bgen != route.binding_gen {
            return Ok(AdmitSummary {
                stale: true,
                ..AdmitSummary::default()
            });
        }
        let is_bootstrapped = copied_ms.is_some();
        let cbw_issued_ok = pre_lookup_issued.is_none_or(|expected| cur_issued == expected);
        let mut summary = AdmitSummary::default();
        if !quarantined.is_empty() {
            let qcount = u64_to_i64(quarantined.len() as u64)?;
            tx.execute(
                "UPDATE routes SET quarantined_count = quarantined_count + ?1, coverage_ms = NULL WHERE route_id = ?2",
                params![qcount, route.route_id],
            )
            .map_err(map_sqlite_err)?;
            summary.quarantined = quarantined.len();
        }
        let mut waiting = outbox_waiting_count(tx, route.route_id)?;
        let mut canceled_any = false;
        for (key, maybe_vals) in observations {
            let kb = key.to_bytes();
            let prev_row: Option<(Option<Vec<u8>>, Option<i64>)> = tx
                .query_row(
                    "SELECT digest, suspect_gen FROM baseline WHERE r = ?1 AND k = ?2",
                    params![route.route_id, kb],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()
                .map_err(map_sqlite_err)?;
            let prev = prev_row.as_ref().map(|(d, _)| d.clone());
            let prev_suspect = prev_row.as_ref().and_then(|(_, sg)| *sg);
            let has_any_outbox: bool = if sink_rows.is_some() {
                tx.query_row(
                    "SELECT 1 FROM outbox WHERE r = ?1 AND k = ?2 LIMIT 1",
                    params![route.route_id, kb],
                    |_| Ok(true),
                )
                .optional()
                .map_err(map_sqlite_err)?
                .unwrap_or(false)
            } else {
                false
            };
            match maybe_vals {
                None => {
                    if route.deletes == Deletes::Preserve {
                        let canceled: Option<(i64, i64)> = tx
                            .query_row(
                                "SELECT ord, drain_ord FROM outbox WHERE r = ?1 AND k = ?2 AND in_flight = 0",
                                params![route.route_id, kb],
                                |r| Ok((r.get(0)?, r.get(1)?)),
                            )
                            .optional()
                            .map_err(map_sqlite_err)?;
                        if let Some((ord, drain_ord)) = canceled {
                            tx.execute(
                                "DELETE FROM outbox WHERE r = ?1 AND k = ?2 AND in_flight = 0",
                                params![route.route_id, kb],
                            )
                            .map_err(map_sqlite_err)?;
                            mark_active_jobs_excluded_for_item(
                                tx,
                                route,
                                route.binding_gen,
                                drain_ord,
                                ord,
                                1,
                            )?;
                            canceled_any = true;
                        }
                        if prev.is_some() {
                            if mark_dirty_or_spill(tx, route, key_kind, key, &kb)? {
                                summary.spilled_dirty += 1;
                            } else {
                                summary.spilled_span += 1;
                            }
                        }
                        tx.execute(
                            "UPDATE routes SET skipped_absences = skipped_absences + 1 WHERE route_id = ?1",
                            params![route.route_id],
                        )
                        .map_err(map_sqlite_err)?;
                        summary.skipped_absences += 1;
                        continue;
                    }
                    if empty_hold != 0 && !route.allow_empty {
                        continue;
                    }
                    if let Some(sink_map) = sink_rows {
                        let sink_absent = !sink_map.contains_key(key);
                        if sink_absent
                            && cbw_issued_ok
                            && !pre_lookup_busy.contains(key)
                            && !has_any_outbox
                        {
                            if prev.is_some() {
                                if mark_dirty_or_spill(tx, route, key_kind, key, &kb)? {
                                    summary.spilled_dirty += 1;
                                } else {
                                    summary.spilled_span += 1;
                                }
                            }
                            summary.suppressed += 1;
                            continue;
                        }
                        if !sink_absent && is_bootstrapped {
                            tx.execute(
                                "UPDATE routes SET confirmed_drift_items = confirmed_drift_items + 1 WHERE route_id = ?1",
                                params![route.route_id],
                            )
                            .map_err(map_sqlite_err)?;
                            summary.confirmed_drift += 1;
                        }
                    }
                    if !snapshot_atomic_lookup && prev_suspect.is_none_or(|sg| sg >= cur_pass_gen) {
                        tx.execute(
                            "INSERT INTO baseline(r, k, digest, suspect_gen) VALUES(?1, ?2, NULL, ?3)
                             ON CONFLICT(r, k) DO UPDATE SET suspect_gen = ?3",
                            params![route.route_id, kb, cur_pass_gen],
                        )
                        .map_err(map_sqlite_err)?;
                        summary.suppressed += 1;
                        // Paper C3 / Code H4: Known orphan deferred to pass 2 prevents clean Refresh certification.
                        summary.deferred_confirmations += 1;
                        continue;
                    }
                    let already_waiting: bool = tx
                        .query_row(
                            "SELECT 1 FROM outbox WHERE r = ?1 AND k = ?2 AND in_flight = 0",
                            params![route.route_id, kb],
                            |_| Ok(true),
                        )
                        .optional()
                        .map_err(map_sqlite_err)?
                        .unwrap_or(false);
                    if !already_waiting && waiting >= route.pending_keys {
                        if mark_dirty_or_spill(tx, route, key_kind, key, &kb)? {
                            summary.spilled_dirty += 1;
                        } else {
                            summary.spilled_span += 1;
                        }
                        summary.spilled_at = Some(key.clone());
                        break;
                    }
                    let ord = next_ord(tx, route.route_id)?;
                    tx.execute(
                        "INSERT INTO outbox(r, k, in_flight, ord, drain_ord, admit_gen, binding_gen, batch_gen, row_blob, uncertain, protected, verify_readback)
                         VALUES(?1, ?2, 0, ?3, ?3, ?4, ?5, 0, NULL, 0, 1, 0)
                         ON CONFLICT(r, k, in_flight) DO UPDATE SET
                             ord = excluded.ord,
                             drain_ord = CASE WHEN outbox.protected = 1 THEN MIN(outbox.drain_ord, excluded.drain_ord) ELSE excluded.drain_ord END,
                             admit_gen = excluded.admit_gen,
                             binding_gen = excluded.binding_gen,
                             batch_gen = 0,
                             row_blob = NULL,
                             protected = 1",
                        params![route.route_id, kb, ord, cur_pass_gen, route.binding_gen],
                    )
                    .map_err(map_sqlite_err)?;
                    if prev.is_some() {
                        // Keep key dirty (`digest = NULL`) until confirmed delete or live revisit.
                        tx.execute(
                            "UPDATE baseline SET digest = NULL, suspect_gen = NULL WHERE r = ?1 AND k = ?2",
                            params![route.route_id, kb],
                        )
                        .map_err(map_sqlite_err)?;
                    }
                    if !already_waiting {
                        waiting += 1;
                    }
                    summary.enqueued += 1;
                    summary.max_ord = Some(summary.max_ord.map_or(ord, |m| m.max(ord)));
                }
                Some(full_vals) => {
                    let projected = project_vals(full_vals, &route.col_mask)?;
                    let digest = digest_vals(&projected).to_vec();
                    let differs = !matches!(&prev, Some(Some(prev_d)) if prev_d == &digest);
                    if let Some(sink_map) = sink_rows {
                        let sink_matches = sink_map
                            .get(key)
                            .is_some_and(|r| r.vals == projected);
                        if sink_matches
                            && cbw_issued_ok
                            && !pre_lookup_busy.contains(key)
                            && !has_any_outbox
                        {
                            if differs {
                                if !mark_dirty_or_spill(tx, route, key_kind, key, &kb)? {
                                    summary.spilled_span += 1;
                                } else {
                                    summary.spilled_dirty += 1;
                                }
                            } else if prev_suspect.is_some() {
                                tx.execute(
                                    "UPDATE baseline SET suspect_gen = NULL WHERE r = ?1 AND k = ?2",
                                    params![route.route_id, kb],
                                )
                                .map_err(map_sqlite_err)?;
                            }
                            summary.suppressed += 1;
                            continue;
                        }
                        if !sink_matches && is_bootstrapped {
                            tx.execute(
                                "UPDATE routes SET confirmed_drift_items = confirmed_drift_items + 1 WHERE route_id = ?1",
                                params![route.route_id],
                            )
                            .map_err(map_sqlite_err)?;
                            summary.confirmed_drift += 1;
                        }
                    }
                    let already_waiting: bool = tx
                        .query_row(
                            "SELECT 1 FROM outbox WHERE r = ?1 AND k = ?2 AND in_flight = 0",
                            params![route.route_id, kb],
                            |_| Ok(true),
                        )
                        .optional()
                        .map_err(map_sqlite_err)?
                        .unwrap_or(false);
                    if !already_waiting && waiting >= route.pending_keys {
                        if mark_dirty_or_spill(tx, route, key_kind, key, &kb)? {
                            summary.spilled_dirty += 1;
                        } else {
                            summary.spilled_span += 1;
                        }
                        summary.spilled_at = Some(key.clone());
                        break;
                    }
                    if differs && !mark_dirty_or_spill(tx, route, key_kind, key, &kb)? {
                        summary.spilled_span += 1;
                    } else if prev_suspect.is_some() {
                        tx.execute(
                            "UPDATE baseline SET suspect_gen = NULL WHERE r = ?1 AND k = ?2",
                            params![route.route_id, kb],
                        )
                        .map_err(map_sqlite_err)?;
                    }
                    let ord = next_ord(tx, route.route_id)?;
                    let row_blob = encode_vals(&projected);
                    tx.execute(
                        "INSERT INTO outbox(r, k, in_flight, ord, drain_ord, admit_gen, binding_gen, batch_gen, row_blob, uncertain, protected, verify_readback)
                         VALUES(?1, ?2, 0, ?3, ?3, ?4, ?5, 0, ?6, 0, 1, 0)
                         ON CONFLICT(r, k, in_flight) DO UPDATE SET
                             ord = excluded.ord,
                             drain_ord = CASE WHEN outbox.protected = 1 THEN MIN(outbox.drain_ord, excluded.drain_ord) ELSE excluded.drain_ord END,
                             admit_gen = excluded.admit_gen,
                             binding_gen = excluded.binding_gen,
                             batch_gen = 0,
                             row_blob = excluded.row_blob,
                             protected = 1",
                        params![route.route_id, kb, ord, cur_pass_gen, route.binding_gen, row_blob],
                    )
                    .map_err(map_sqlite_err)?;
                    if !already_waiting {
                        waiting += 1;
                    }
                    summary.enqueued += 1;
                    summary.max_ord = Some(summary.max_ord.map_or(ord, |m| m.max(ord)));
                }
            }
        }
        if canceled_any {
            complete_drained_jobs(tx, route, now_i64)?;
        }
        Ok(summary)
    })
}

struct PrepareRouteRow {
    held: Option<String>,
    paused: i64,
    spent: i64,
    pass_delete_gen: i64,
    pass_deleted: i64,
    pass_base_count: i64,
    binding_gen: i64,
    next_batch_gen: i64,
    durable_rem_limit: Option<i64>,
    durable_max_del_pass: Option<i64>,
    durable_max_del_bps: Option<i64>,
    empty_hold: i64,
}

/// Atomically select the next waiting batch (or return the frozen `in_flight = 1` batch
/// verbatim on retry without re-charging `spent` or changing `batch_gen`).
pub fn prepare_batch(
    store: &mut Store,
    route: &CompiledRoute,
    key_kind: KeyKind,
    page_rows: usize,
) -> Result<Option<PreparedBatch>> {
    let limit = page_rows.max(1);
    store.tx(|tx| {
        let route_row: Option<PrepareRouteRow> = tx
            .query_row(
                "SELECT r.held_reason, r.paused, r.spent, r.pass_delete_gen, r.pass_deleted, r.pass_base_count, r.binding_gen, r.next_batch_gen, r.removal_limit, r.max_deletes_per_pass, r.max_delete_bps, t.empty_hold
                 FROM routes r JOIN tables t ON t.table_id = r.table_id
                 WHERE r.route_id = ?1",
                params![route.route_id],
                |r| {
                    Ok(PrepareRouteRow {
                        held: r.get(0)?,
                        paused: r.get(1)?,
                        spent: r.get(2)?,
                        pass_delete_gen: r.get(3)?,
                        pass_deleted: r.get(4)?,
                        pass_base_count: r.get(5)?,
                        binding_gen: r.get(6)?,
                        next_batch_gen: r.get(7)?,
                        durable_rem_limit: r.get(8)?,
                        durable_max_del_pass: r.get(9)?,
                        durable_max_del_bps: r.get(10)?,
                        empty_hold: r.get(11)?,
                    })
                },
            )
            .optional()
            .map_err(map_sqlite_err)?;
        let Some(PrepareRouteRow {
            held,
            paused,
            spent,
            pass_delete_gen,
            pass_deleted,
            pass_base_count,
            binding_gen: cur_bgen,
            next_batch_gen,
            durable_rem_limit,
            durable_max_del_pass,
            durable_max_del_bps,
            empty_hold,
        }) = route_row
        else {
            return Ok(Ok(None));
        };
        if held.is_some() || paused != 0 || cur_bgen != route.binding_gen {
            return Ok(Ok(None));
        }

        // First: return existing frozen in_flight = 1 batch verbatim on retry.
        let mut inflight_stmt = tx
            .prepare(
                "SELECT k, ord, drain_ord, binding_gen, batch_gen, row_blob, uncertain, verify_readback
                 FROM outbox WHERE r = ?1 AND in_flight = 1 ORDER BY ord, k",
            )
            .map_err(map_sqlite_err)?;
        let inflight_rows = inflight_stmt
            .query_map(params![route.route_id], |r| {
                Ok((
                    r.get::<_, Vec<u8>>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, i64>(4)?,
                    r.get::<_, Option<Vec<u8>>>(5)?,
                    r.get::<_, i64>(6)?,
                    r.get::<_, i64>(7)?,
                ))
            })
            .map_err(map_sqlite_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(map_sqlite_err)?;
        drop(inflight_stmt);
        if !inflight_rows.is_empty() {
            let mut changes = Vec::with_capacity(inflight_rows.len());
            let mut items = Vec::with_capacity(inflight_rows.len());
            let mut batch_gen_val = 0i64;
            let mut uncertain = false;
            let mut verify_rb = false;
            let mut removals = 0u64;
            let mut min_drain_ord = i64::MAX;
            let mut max_ord = i64::MIN;
            for (kb, ord, drain_ord, row_bgen, row_batch_gen, blob, unc, vrb) in inflight_rows {
                if row_bgen != cur_bgen {
                    return Ok(Ok(None));
                }
                if blob.is_none() {
                    removals += 1;
                }
                if unc != 0 {
                    uncertain = true;
                }
                if vrb != 0 {
                    verify_rb = true;
                }
                batch_gen_val = batch_gen_val.max(row_batch_gen);
                min_drain_ord = min_drain_ord.min(drain_ord);
                max_ord = max_ord.max(ord);
                let change = decode_outbox_row(key_kind, &kb, ord, blob, &route.route_fields)?;
                items.push(BatchItem {
                    key: change.key.clone(),
                    ord,
                    drain_ord,
                });
                changes.push(change);
            }
            if removals > 0 && empty_hold != 0 && !route.allow_empty {
                tx.execute(
                    "UPDATE routes SET held_reason = 'source table is empty' WHERE route_id = ?1 AND held_reason IS NULL",
                    params![route.route_id],
                )
                .map_err(map_sqlite_err)?;
                return Ok(Err(Error::Hold("source table is empty".into())));
            }
            return Ok(Ok(Some(PreparedBatch {
                route_id: route.route_id,
                route_name: route.name.clone(),
                binding_gen: cur_bgen,
                batch_gen: batch_gen_val,
                verify_readback: verify_rb || uncertain,
                changes,
                items,
                uncertain,
                removals,
                min_drain_ord,
                max_ord,
            })));
        }

        // Select fresh waiting rows in strict (ord, k) order.
        let mut wait_stmt = tx
            .prepare(
                "SELECT k, ord, drain_ord, row_blob, protected, admit_gen FROM outbox
                 WHERE r = ?1 AND in_flight = 0 AND binding_gen = ?2 ORDER BY ord, k LIMIT ?3",
            )
            .map_err(map_sqlite_err)?;
        let wait_rows = wait_stmt
            .query_map(
                params![route.route_id, cur_bgen, u64_to_i64(limit as u64)?],
                |r| {
                    Ok((
                        r.get::<_, Vec<u8>>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, Option<Vec<u8>>>(3)?,
                        r.get::<_, i64>(4)?,
                        r.get::<_, i64>(5)?,
                    ))
                },
            )
            .map_err(map_sqlite_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(map_sqlite_err)?;
        drop(wait_stmt);
        if wait_rows.is_empty() {
            return Ok(Ok(None));
        }
        let removals = wait_rows.iter().filter(|(_, _, _, b, _, _)| b.is_none()).count() as u64;
        if removals > 0 {
            if route.deletes != Deletes::Mirror {
                tx.execute(
                    "UPDATE routes SET held_reason = 'unauthorized deletion' WHERE route_id = ?1",
                    params![route.route_id],
                )
                .map_err(map_sqlite_err)?;
                return Ok(Err(Error::Hold(
                    "unauthorized deletion on preserve route".into(),
                )));
            }
            if empty_hold != 0 && !route.allow_empty {
                tx.execute(
                    "UPDATE routes SET held_reason = 'source table is empty' WHERE route_id = ?1 AND held_reason IS NULL",
                    params![route.route_id],
                )
                .map_err(map_sqlite_err)?;
                return Ok(Err(Error::Hold("source table is empty".into())));
            }
            // C5 & C6 / Paper C6: Charge deletions strictly by persisted `outbox.admit_gen`
            // (never resetting `pass_deleted` simply because `tables.generation` moved ahead)
            // and anchor `max_delete_bps` strictly to `SELECT count(*) FROM baseline` at pass
            // start (never adding sink-only orphans absent from `baseline`).
            let base_count_i64: i64 = tx
                .query_row(
                    "SELECT count(*) FROM baseline WHERE r = ?1",
                    params![route.route_id],
                    |r| r.get(0),
                )
                .map_err(map_sqlite_err)?;
            let base_count_u64 = i64_to_u64(base_count_i64);
            let mut del_by_gen: BTreeMap<i64, u64> = BTreeMap::new();
            for (_, _, _, b, _, ag) in &wait_rows {
                if b.is_none() {
                    *del_by_gen.entry(*ag).or_insert(0) += 1;
                }
            }
            let mut pending_stmt = tx
                .prepare(
                    "SELECT admit_gen, count(*) FROM outbox
                     WHERE r = ?1 AND row_blob IS NULL GROUP BY admit_gen",
                )
                .map_err(map_sqlite_err)?;
            let pending_by_gen: BTreeMap<i64, u64> = pending_stmt
                .query_map(params![route.route_id], |r| {
                    Ok((r.get::<_, i64>(0)?, i64_to_u64(r.get::<_, i64>(1)?)))
                })
                .map_err(map_sqlite_err)?
                .collect::<rusqlite::Result<BTreeMap<_, _>>>()
                .map_err(map_sqlite_err)?;
            drop(pending_stmt);

            let mut next_pass_del_gen = pass_delete_gen;
            let mut next_pass_deleted = i64_to_u64(pass_deleted);
            let mut next_pass_base = if pass_base_count == 0 {
                base_count_u64
            } else {
                i64_to_u64(pass_base_count)
            };
            for (&del_gen, &batch_cnt) in &del_by_gen {
                let pend_cnt = pending_by_gen
                    .get(&del_gen)
                    .copied()
                    .unwrap_or(batch_cnt)
                    .max(batch_cnt);
                let (prior_del, denom) = if del_gen > next_pass_del_gen {
                    (0u64, base_count_u64)
                } else {
                    (next_pass_deleted, next_pass_base)
                };
                let effective_dels = prior_del.saturating_add(pend_cnt);
                if let Some(cap) = opt_i64_to_u64(durable_max_del_pass)
                    && effective_dels > cap
                {
                    tx.execute(
                        "UPDATE routes SET held_reason = 'max_deletes_per_pass exceeded' WHERE route_id = ?1 AND held_reason IS NULL",
                        params![route.route_id],
                    )
                    .map_err(map_sqlite_err)?;
                    return Ok(Err(Error::Hold(format!(
                        "route {:?}: max_deletes_per_pass ({cap}) exceeded by {effective_dels}",
                        route.name
                    ))));
                }
                if let Some(bps_i64) = durable_max_del_bps
                    && let Ok(bps) = u16::try_from(bps_i64)
                {
                    let exceeds = if denom == 0 {
                        bps < 10_000
                    } else {
                        u128::from(effective_dels) * 10_000u128
                            > u128::from(denom) * u128::from(bps)
                    };
                    if exceeds {
                        tx.execute(
                            "UPDATE routes SET held_reason = 'max_delete_bps exceeded' WHERE route_id = ?1 AND held_reason IS NULL",
                            params![route.route_id],
                        )
                        .map_err(map_sqlite_err)?;
                        return Ok(Err(Error::Hold(format!(
                            "route {:?}: max_delete_bps ({bps}) exceeded ({effective_dels} of {denom})",
                            route.name
                        ))));
                    }
                }
                if del_gen > next_pass_del_gen {
                    next_pass_del_gen = del_gen;
                    next_pass_deleted = batch_cnt;
                    next_pass_base = denom;
                } else {
                    next_pass_deleted = next_pass_deleted.saturating_add(batch_cnt);
                    next_pass_base = denom;
                }
            }
            let effective_cap = opt_i64_to_u64(durable_rem_limit);
            let spent_u64 = i64_to_u64(spent);
            let next_spent = spent_u64.saturating_add(removals);
            if effective_cap.is_some_and(|cap| next_spent > cap) {
                tx.execute(
                    "UPDATE routes SET held_reason = 'removal limit exceeded' WHERE route_id = ?1",
                    params![route.route_id],
                )
                .map_err(map_sqlite_err)?;
                return Ok(Err(Error::Hold(format!(
                    "route {:?}: removal limit exceeded",
                    route.name
                ))));
            }
            tx.execute(
                "UPDATE routes SET spent = ?1, pass_delete_gen = ?2, pass_deleted = ?3, pass_base_count = ?4 WHERE route_id = ?5",
                params![
                    u64_to_i64(next_spent)?,
                    next_pass_del_gen,
                    u64_to_i64(next_pass_deleted)?,
                    u64_to_i64(next_pass_base)?,
                    route.route_id
                ],
            )
            .map_err(map_sqlite_err)?;
        }

        let batch_gen = next_batch_gen
            .checked_add(1)
            .ok_or_else(|| Error::Hold("route batch_gen exhausted i64::MAX".into()))?;
        tx.execute(
            "UPDATE routes SET next_batch_gen = ?1 WHERE route_id = ?2",
            params![batch_gen, route.route_id],
        )
        .map_err(map_sqlite_err)?;
        let verify_readback = route.readback == Readback::Always
            || wait_rows.iter().any(|(_, _, _, _, prot, _)| *prot != 0);
        let verify_rb_i64 = i64::from(verify_readback);
        let mut changes = Vec::with_capacity(wait_rows.len());
        let mut items = Vec::with_capacity(wait_rows.len());
        let mut min_drain_ord = i64::MAX;
        let mut max_ord = i64::MIN;
        for (kb, ord, drain_ord, blob, _, _) in wait_rows {
            tx.execute(
                "UPDATE outbox SET in_flight = 1, batch_gen = ?1, verify_readback = ?2, uncertain = 0
                 WHERE r = ?3 AND k = ?4 AND in_flight = 0 AND binding_gen = ?5",
                params![batch_gen, verify_rb_i64, route.route_id, kb, cur_bgen],
            )
            .map_err(map_sqlite_err)?;
            min_drain_ord = min_drain_ord.min(drain_ord);
            max_ord = max_ord.max(ord);
            let change = decode_outbox_row(key_kind, &kb, ord, blob, &route.route_fields)?;
            items.push(BatchItem {
                key: change.key.clone(),
                ord,
                drain_ord,
            });
            changes.push(change);
        }
        Ok(Ok(Some(PreparedBatch {
            route_id: route.route_id,
            route_name: route.name.clone(),
            binding_gen: cur_bgen,
            batch_gen,
            verify_readback,
            changes,
            items,
            uncertain: false,
            removals,
            min_drain_ord,
            max_ord,
        })))
    })?
}

fn apply_dispute_effects(
    tx: &Transaction<'_>,
    route: &CompiledRoute,
    batch: &PreparedBatch,
    keys: &[Key],
    observed_high: Option<i64>,
) -> Result<(bool, u32)> {
    for key in keys {
        let kb = key.to_bytes();
        let _ = mark_dirty_or_spill(tx, route, key.kind(), key, &kb)?;
    }
    let disputed_count = u64_to_i64(keys.len() as u64)?;
    let prev_streak: i64 = tx
        .query_row(
            "SELECT readback_streak FROM routes WHERE route_id = ?1",
            params![route.route_id],
            |r| r.get(0),
        )
        .map_err(map_sqlite_err)?;
    let next_streak = prev_streak.saturating_add(1);
    let hold_threshold = i64::from(route.readback_hold_after.max(1));
    let hold_now = next_streak >= hold_threshold;
    tx.execute(
        "UPDATE routes SET disputed_items = disputed_items + ?1, readback_streak = ?2, coverage_ms = NULL WHERE route_id = ?3",
        params![disputed_count, next_streak, route.route_id],
    )
    .map_err(map_sqlite_err)?;
    if hold_now {
        tx.execute(
            "UPDATE routes SET held_reason = 'repeated readback disputes' WHERE route_id = ?1 AND held_reason IS NULL",
            params![route.route_id],
        )
        .map_err(map_sqlite_err)?;
    }
    if let Some(high) = observed_high {
        tx.execute(
            "UPDATE routes SET issued = max(issued, ?1) WHERE route_id = ?2",
            params![high, route.route_id],
        )
        .map_err(map_sqlite_err)?;
    }
    mark_active_jobs_disputed_for_keys(tx, route, batch, keys)?;
    Ok((hold_now, u32::try_from(next_streak).unwrap_or(u32::MAX)))
}

fn refund_removal_counters(
    tx: &Transaction<'_>,
    route_id: i64,
    refund: u64,
    refund_gens: &[i64],
) -> Result<()> {
    let (spent, pass_del_gen, pass_deleted): (i64, i64, i64) = tx
        .query_row(
            "SELECT spent, pass_delete_gen, pass_deleted FROM routes WHERE route_id = ?1",
            params![route_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .map_err(map_sqlite_err)?;
    let next_spent = i64_to_u64(spent).saturating_sub(refund);
    let pass_refund = refund_gens.iter().filter(|&&g| g == pass_del_gen).count() as u64;
    if pass_refund > 0 {
        let next_pass_deleted = i64_to_u64(pass_deleted).saturating_sub(pass_refund);
        tx.execute(
            "UPDATE routes SET spent = ?1, pass_deleted = ?2 WHERE route_id = ?3",
            params![
                u64_to_i64(next_spent)?,
                u64_to_i64(next_pass_deleted)?,
                route_id
            ],
        )
        .map_err(map_sqlite_err)?;
    } else {
        tx.execute(
            "UPDATE routes SET spent = ?1 WHERE route_id = ?2",
            params![u64_to_i64(next_spent)?, route_id],
        )
        .map_err(map_sqlite_err)?;
    }
    Ok(())
}

fn delete_inflight_fenced(
    tx: &Transaction<'_>,
    route_id: i64,
    kb: &[u8],
    binding_gen: i64,
    batch_gen: i64,
) -> Result<usize> {
    tx.execute(
        "DELETE FROM outbox WHERE r = ?1 AND k = ?2 AND in_flight = 1 AND binding_gen = ?3 AND batch_gen = ?4",
        params![route_id, kb, binding_gen, batch_gen],
    )
    .map_err(map_sqlite_err)
}

/// Commit a sink send outcome into SQLite atomically, fenced by `(binding_gen, batch_gen)`.
pub fn commit_batch_outcome(
    store: &mut Store,
    route: &CompiledRoute,
    batch: &PreparedBatch,
    outcome: &BatchOutcome,
    now_ms_val: u64,
) -> Result<CommitBatchInfo> {
    store.tx(|tx| {
        let now_i64 = u64_to_i64(now_ms_val)?;
        let mut info = CommitBatchInfo::default();
        // Verify batch generation still matches live route binding before mutating any state.
        let cur_bgen: Option<i64> = tx
            .query_row(
                "SELECT binding_gen FROM routes WHERE route_id = ?1",
                params![route.route_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(map_sqlite_err)?;
        if cur_bgen != Some(batch.binding_gen) {
            info.stale = true;
            return Ok(info);
        }
        match outcome {
            BatchOutcome::Confirmed => {
                let mut matched = 0usize;
                let key_kind = batch
                    .changes
                    .first()
                    .map(|c| c.key.kind())
                    .unwrap_or(KeyKind::Int);
                let pending_span = load_span_or_all(tx, route.route_id, key_kind, "recover")?;
                let active_span =
                    load_span_or_all(tx, route.route_id, key_kind, "active_recover")?;
                for c in &batch.changes {
                    let kb = c.key.to_bytes();
                    let removed = delete_inflight_fenced(
                        tx,
                        route.route_id,
                        &kb,
                        batch.binding_gen,
                        batch.batch_gen,
                    )?;
                    matched += removed;
                    // Avoid double-delete on Follow after a confirmed forced Mirror deletion when
                    // no newer waiting observation exists and the key is not inside any recovery span.
                    if removed > 0 && c.row.is_none() && route.deletes == Deletes::Mirror {
                        let in_span =
                            key_in_any_span(&c.key, pending_span.as_ref(), active_span.as_ref());
                        if !in_span {
                            let has_waiting: bool = tx
                                .query_row(
                                    "SELECT 1 FROM outbox WHERE r = ?1 AND k = ?2 AND in_flight = 0",
                                    params![route.route_id, kb],
                                    |_| Ok(true),
                                )
                                .optional()
                                .map_err(map_sqlite_err)?
                                .unwrap_or(false);
                            if !has_waiting {
                                tx.execute(
                                    "DELETE FROM baseline WHERE r = ?1 AND k = ?2 AND digest IS NULL",
                                    params![route.route_id, kb],
                                )
                                .map_err(map_sqlite_err)?;
                            }
                        }
                    }
                }
                if matched == 0 {
                    info.stale = true;
                    return Ok(info);
                }
                let count = u64_to_i64(matched as u64)?;
                tx.execute(
                    "UPDATE routes SET visible_ms = ?1, visible_items = visible_items + ?2, readback_streak = 0 WHERE route_id = ?3",
                    params![now_i64, count, route.route_id],
                )
                .map_err(map_sqlite_err)?;
                complete_drained_jobs(tx, route, now_i64)?;
            }
            BatchOutcome::BeforeEffect | BatchOutcome::BeforeEffectHold { .. } => {
                let mut matched = 0usize;
                let mut refund = 0u64;
                let mut refund_gens = Vec::new();
                for c in &batch.changes {
                    let kb = c.key.to_bytes();
                    let row: Option<(i64, i64, i64, i64)> = tx
                        .query_row(
                            "SELECT uncertain, protected, drain_ord, admit_gen FROM outbox
                             WHERE r = ?1 AND k = ?2 AND in_flight = 1 AND binding_gen = ?3 AND batch_gen = ?4",
                            params![route.route_id, kb, batch.binding_gen, batch.batch_gen],
                            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                        )
                        .optional()
                        .map_err(map_sqlite_err)?;
                    let Some((unc_flag, old_prot, old_drain_ord, admit_gen)) = row else {
                        continue;
                    };
                    matched += 1;
                    if unc_flag != 0 {
                        // Immutable ambiguous attempt: never revert or refund.
                        continue;
                    }
                    let has_waiting_successor: bool = tx
                        .query_row(
                            "SELECT 1 FROM outbox WHERE r = ?1 AND k = ?2 AND in_flight = 0",
                            params![route.route_id, kb],
                            |_| Ok(true),
                        )
                        .optional()
                        .map_err(map_sqlite_err)?
                        .unwrap_or(false);
                    if has_waiting_successor {
                        // Preserve any protected drain obligation from the superseded attempt.
                        if old_prot != 0 {
                            tx.execute(
                                "UPDATE outbox SET
                                     protected = 1,
                                     drain_ord = CASE WHEN protected = 1 THEN MIN(drain_ord, ?1) ELSE ?1 END
                                 WHERE r = ?2 AND k = ?3 AND in_flight = 0",
                                params![old_drain_ord, route.route_id, kb],
                            )
                            .map_err(map_sqlite_err)?;
                        }
                        delete_inflight_fenced(
                            tx,
                            route.route_id,
                            &kb,
                            batch.binding_gen,
                            batch.batch_gen,
                        )?;
                    } else {
                        tx.execute(
                            "UPDATE outbox SET in_flight = 0, batch_gen = 0
                             WHERE r = ?1 AND k = ?2 AND in_flight = 1 AND binding_gen = ?3 AND batch_gen = ?4",
                            params![route.route_id, kb, batch.binding_gen, batch.batch_gen],
                        )
                        .map_err(map_sqlite_err)?;
                    }
                    if c.row.is_none() {
                        refund += 1;
                        refund_gens.push(admit_gen);
                    }
                }
                if matched == 0 {
                    info.stale = true;
                    return Ok(info);
                }
                if refund > 0 {
                    refund_removal_counters(tx, route.route_id, refund, &refund_gens)?;
                }
                if let BatchOutcome::BeforeEffectHold { reason } = outcome {
                    tx.execute(
                        "UPDATE routes SET held_reason = ?1 WHERE route_id = ?2 AND held_reason IS NULL",
                        params![reason, route.route_id],
                    )
                    .map_err(map_sqlite_err)?;
                    info.held_now = true;
                }
            }
            BatchOutcome::MaybeApplied | BatchOutcome::MaybeAppliedHold { .. } => {
                let mut matched = 0usize;
                for c in &batch.changes {
                    let kb = c.key.to_bytes();
                    let updated = tx
                        .execute(
                            "UPDATE outbox SET uncertain = 1
                             WHERE r = ?1 AND k = ?2 AND in_flight = 1 AND binding_gen = ?3 AND batch_gen = ?4",
                            params![
                                route.route_id,
                                kb,
                                batch.binding_gen,
                                batch.batch_gen
                            ],
                        )
                        .map_err(map_sqlite_err)?;
                    if updated > 0 {
                        matched += updated;
                        let _ = mark_dirty_or_spill(tx, route, c.key.kind(), &c.key, &kb)?;
                    }
                }
                if matched == 0 {
                    info.stale = true;
                    return Ok(info);
                }
                if let BatchOutcome::MaybeAppliedHold { reason } = outcome {
                    tx.execute(
                        "UPDATE routes SET held_reason = ?1 WHERE route_id = ?2 AND held_reason IS NULL",
                        params![reason, route.route_id],
                    )
                    .map_err(map_sqlite_err)?;
                    info.held_now = true;
                }
            }
            BatchOutcome::Disputed {
                keys,
                observed_high,
            } => {
                let bad: BTreeSet<&Key> = keys.iter().collect();
                let mut matched = 0usize;
                let mut confirmed = 0u64;
                for c in &batch.changes {
                    let removed = delete_inflight_fenced(
                        tx,
                        route.route_id,
                        &c.key.to_bytes(),
                        batch.binding_gen,
                        batch.batch_gen,
                    )?;
                    matched += removed;
                    if removed > 0 && !bad.contains(&c.key) {
                        confirmed += removed as u64;
                    }
                }
                if matched == 0 {
                    info.stale = true;
                    return Ok(info);
                }
                if confirmed > 0 {
                    tx.execute(
                        "UPDATE routes SET visible_ms = ?1, visible_items = visible_items + ?2 WHERE route_id = ?3",
                        params![now_i64, u64_to_i64(confirmed)?, route.route_id],
                    )
                    .map_err(map_sqlite_err)?;
                }
                let (hold_now, streak) =
                    apply_dispute_effects(tx, route, batch, keys, *observed_high)?;
                complete_drained_jobs(tx, route, now_i64)?;
                info.disputed = true;
                info.held_now = hold_now;
                info.readback_streak = streak;
            }
            BatchOutcome::PartialQuarantined { quarantined } => {
                let bad: BTreeSet<&Key> = quarantined.iter().map(|(k, _)| k).collect();
                let mut matched = 0usize;
                let mut confirmed = 0u64;
                let mut refund = 0u64;
                let mut refund_gens = Vec::new();
                for c in &batch.changes {
                    let kb = c.key.to_bytes();
                    let pre_meta: Option<(i64, i64)> = if bad.contains(&c.key) && c.row.is_none() {
                        tx.query_row(
                            "SELECT uncertain, admit_gen FROM outbox
                             WHERE r = ?1 AND k = ?2 AND in_flight = 1 AND binding_gen = ?3 AND batch_gen = ?4",
                            params![route.route_id, kb, batch.binding_gen, batch.batch_gen],
                            |r| Ok((r.get(0)?, r.get(1)?)),
                        )
                        .optional()
                        .map_err(map_sqlite_err)?
                    } else {
                        None
                    };
                    let removed = delete_inflight_fenced(
                        tx,
                        route.route_id,
                        &kb,
                        batch.binding_gen,
                        batch.batch_gen,
                    )?;
                    matched += removed;
                    if removed > 0 {
                        if !bad.contains(&c.key) {
                            confirmed += removed as u64;
                        } else if c.row.is_none()
                            && let Some((0, ag)) = pre_meta
                        {
                            // Local pre-wire quarantine of a deletion never sent on the wire refunds spent (H13).
                            refund += removed as u64;
                            refund_gens.push(ag);
                        }
                    }
                }
                if matched == 0 {
                    info.stale = true;
                    return Ok(info);
                }
                if refund > 0 {
                    refund_removal_counters(tx, route.route_id, refund, &refund_gens)?;
                }
                if confirmed > 0 {
                    tx.execute(
                        "UPDATE routes SET visible_ms = ?1, visible_items = visible_items + ?2 WHERE route_id = ?3",
                        params![now_i64, u64_to_i64(confirmed)?, route.route_id],
                    )
                    .map_err(map_sqlite_err)?;
                }
                let qkeys: Vec<Key> = quarantined.iter().map(|(k, _)| k.clone()).collect();
                let qcount = u64_to_i64(qkeys.len() as u64)?;
                tx.execute(
                    "UPDATE routes SET quarantined_count = quarantined_count + ?1, coverage_ms = NULL WHERE route_id = ?2",
                    params![qcount, route.route_id],
                )
                .map_err(map_sqlite_err)?;
                mark_active_jobs_excluded_for_keys(tx, route, batch, &qkeys)?;
                complete_drained_jobs(tx, route, now_i64)?;
            }
            BatchOutcome::Mixed {
                disputed,
                observed_high,
                quarantined,
            } => {
                let bad_disp: BTreeSet<&Key> = disputed.iter().collect();
                let bad_quar: BTreeSet<&Key> = quarantined.iter().map(|(k, _)| k).collect();
                let mut matched = 0usize;
                let mut confirmed = 0u64;
                let mut refund = 0u64;
                let mut refund_gens = Vec::new();
                for c in &batch.changes {
                    let kb = c.key.to_bytes();
                    let pre_meta: Option<(i64, i64)> = if bad_quar.contains(&c.key) && c.row.is_none()
                    {
                        tx.query_row(
                            "SELECT uncertain, admit_gen FROM outbox
                             WHERE r = ?1 AND k = ?2 AND in_flight = 1 AND binding_gen = ?3 AND batch_gen = ?4",
                            params![route.route_id, kb, batch.binding_gen, batch.batch_gen],
                            |r| Ok((r.get(0)?, r.get(1)?)),
                        )
                        .optional()
                        .map_err(map_sqlite_err)?
                    } else {
                        None
                    };
                    let removed = delete_inflight_fenced(
                        tx,
                        route.route_id,
                        &kb,
                        batch.binding_gen,
                        batch.batch_gen,
                    )?;
                    matched += removed;
                    if removed > 0 {
                        if !bad_disp.contains(&c.key) && !bad_quar.contains(&c.key) {
                            confirmed += removed as u64;
                        } else if bad_quar.contains(&c.key)
                            && c.row.is_none()
                            && let Some((0, ag)) = pre_meta
                        {
                            // Local pre-wire quarantine of a deletion never sent on the wire refunds spent (H13).
                            refund += removed as u64;
                            refund_gens.push(ag);
                        }
                    }
                }
                if matched == 0 {
                    info.stale = true;
                    return Ok(info);
                }
                if refund > 0 {
                    refund_removal_counters(tx, route.route_id, refund, &refund_gens)?;
                }
                if confirmed > 0 {
                    tx.execute(
                        "UPDATE routes SET visible_ms = ?1, visible_items = visible_items + ?2 WHERE route_id = ?3",
                        params![now_i64, u64_to_i64(confirmed)?, route.route_id],
                    )
                    .map_err(map_sqlite_err)?;
                }
                if !quarantined.is_empty() {
                    let qkeys: Vec<Key> = quarantined.iter().map(|(k, _)| k.clone()).collect();
                    let qcount = u64_to_i64(qkeys.len() as u64)?;
                    tx.execute(
                        "UPDATE routes SET quarantined_count = quarantined_count + ?1, coverage_ms = NULL WHERE route_id = ?2",
                        params![qcount, route.route_id],
                    )
                    .map_err(map_sqlite_err)?;
                    mark_active_jobs_excluded_for_keys(tx, route, batch, &qkeys)?;
                }
                if !disputed.is_empty() {
                    let (hold_now, streak) =
                        apply_dispute_effects(tx, route, batch, disputed, *observed_high)?;
                    info.disputed = true;
                    info.held_now = hold_now;
                    info.readback_streak = streak;
                }
                complete_drained_jobs(tx, route, now_i64)?;
            }
        }
        Ok(info)
    })
}

fn job_covers_item(
    rstate: &RouteJobState,
    item_binding_gen: i64,
    item_drain_ord: i64,
    item_ord: i64,
) -> bool {
    if rstate.binding_gen != item_binding_gen || rstate.start_ord > item_ord {
        return false;
    }
    if rstate.scan_done {
        // Paper M7 / Code M1: Completed clean route scan with drain_until = None matches zero later items.
        return rstate.drain_until.is_some_and(|du| item_drain_ord <= du);
    }
    true
}

fn parse_route_states(raw: &str) -> Result<BTreeMap<String, RouteJobState>> {
    if raw.is_empty() || raw == "{}" {
        return Ok(BTreeMap::new());
    }
    Ok(serde_json::from_str::<BTreeMap<String, RouteJobState>>(
        raw,
    )?)
}

fn mark_active_jobs_excluded_for_item(
    tx: &Transaction<'_>,
    route: &CompiledRoute,
    binding_gen: i64,
    drain_ord: i64,
    ord: i64,
    count: i64,
) -> Result<()> {
    let mut stmt = tx
        .prepare(
            "SELECT id, drain_until, route_drains_json, routes_json FROM jobs
             WHERE stage IN ('scanning', 'awaiting_delivery')",
        )
        .map_err(map_sqlite_err)?;
    let rows = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<i64>>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })
        .map_err(map_sqlite_err)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(map_sqlite_err)?;
    drop(stmt);
    for (id, legacy_drain, states_json, rjson) in rows {
        let names: Vec<String> = serde_json::from_str(&rjson)?;
        if !names.iter().any(|n| n == &route.name) {
            continue;
        }
        let mut states = parse_route_states(&states_json)?;
        let matches = match states.get_mut(&route.name) {
            Some(rs) => {
                if job_covers_item(rs, binding_gen, drain_ord, ord) {
                    rs.excluded = rs.excluded.saturating_add(i64_to_u64(count));
                    true
                } else {
                    false
                }
            }
            None => legacy_drain.is_none_or(|du| drain_ord <= du),
        };
        if matches {
            let updated_json = serde_json::to_string(&states)?;
            tx.execute(
                "UPDATE jobs SET excluded = excluded + ?1, route_drains_json = ?2 WHERE id = ?3",
                params![count, updated_json, id],
            )
            .map_err(map_sqlite_err)?;
        }
    }
    Ok(())
}

fn item_coords(batch: &PreparedBatch, key: &Key) -> (i64, i64) {
    batch
        .items
        .iter()
        .find(|it| &it.key == key)
        .map_or((batch.min_drain_ord, batch.max_ord), |it| {
            (it.drain_ord, it.ord)
        })
}

fn mark_active_jobs_excluded_for_keys(
    tx: &Transaction<'_>,
    route: &CompiledRoute,
    batch: &PreparedBatch,
    keys: &[Key],
) -> Result<()> {
    let mut stmt = tx
        .prepare(
            "SELECT id, drain_until, route_drains_json, routes_json FROM jobs
             WHERE stage IN ('scanning', 'awaiting_delivery')",
        )
        .map_err(map_sqlite_err)?;
    let rows = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<i64>>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })
        .map_err(map_sqlite_err)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(map_sqlite_err)?;
    drop(stmt);
    for (id, legacy_drain, states_json, rjson) in rows {
        let names: Vec<String> = serde_json::from_str(&rjson)?;
        if !names.iter().any(|n| n == &route.name) {
            continue;
        }
        let mut states = parse_route_states(&states_json)?;
        let mut hit = 0u64;
        for k in keys {
            let (drain_ord, ord) = item_coords(batch, k);
            let covers = match states.get(&route.name) {
                Some(rs) => job_covers_item(rs, batch.binding_gen, drain_ord, ord),
                None => legacy_drain.is_none_or(|du| drain_ord <= du),
            };
            if covers {
                hit += 1;
            }
        }
        if hit > 0 {
            if let Some(rs) = states.get_mut(&route.name) {
                rs.excluded = rs.excluded.saturating_add(hit);
            }
            let updated_json = serde_json::to_string(&states)?;
            tx.execute(
                "UPDATE jobs SET excluded = excluded + ?1, route_drains_json = ?2 WHERE id = ?3",
                params![u64_to_i64(hit)?, updated_json, id],
            )
            .map_err(map_sqlite_err)?;
        }
    }
    Ok(())
}

fn mark_active_jobs_disputed_for_keys(
    tx: &Transaction<'_>,
    route: &CompiledRoute,
    batch: &PreparedBatch,
    keys: &[Key],
) -> Result<()> {
    let mut stmt = tx
        .prepare(
            "SELECT id, drain_until, route_drains_json, routes_json FROM jobs
             WHERE stage IN ('scanning', 'awaiting_delivery')",
        )
        .map_err(map_sqlite_err)?;
    let rows = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<i64>>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })
        .map_err(map_sqlite_err)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(map_sqlite_err)?;
    drop(stmt);
    for (id, legacy_drain, states_json, rjson) in rows {
        let names: Vec<String> = serde_json::from_str(&rjson)?;
        if !names.iter().any(|n| n == &route.name) {
            continue;
        }
        let mut states = parse_route_states(&states_json)?;
        let matches = keys.iter().any(|k| {
            let (drain_ord, ord) = item_coords(batch, k);
            match states.get(&route.name) {
                Some(rs) => job_covers_item(rs, batch.binding_gen, drain_ord, ord),
                None => legacy_drain.is_none_or(|du| drain_ord <= du),
            }
        });
        if matches {
            if let Some(rs) = states.get_mut(&route.name) {
                rs.disputed = true;
            }
            let updated_json = serde_json::to_string(&states)?;
            tx.execute(
                "UPDATE jobs SET disputed = 1, visible_ms = NULL, route_drains_json = ?1 WHERE id = ?2",
                params![updated_json, id],
            )
            .map_err(map_sqlite_err)?;
        }
    }
    Ok(())
}

struct JobEvalRow {
    id: String,
    req_json: String,
    legacy_drain: Option<i64>,
    disputed: i64,
    excluded: i64,
    exact_keys: i64,
    states_json: String,
    routes_json: String,
}

fn evaluate_and_complete_job(tx: &Transaction<'_>, row: &JobEvalRow, now_i64: i64) -> Result<bool> {
    let names: Vec<String> = serde_json::from_str(&row.routes_json)?;
    let mut states = parse_route_states(&row.states_json)?;
    let mut all_drained = true;
    let mut job_disputed = row.disputed != 0;
    let mut route_entries: Vec<(i64, String, bool)> = Vec::with_capacity(names.len());
    for name in &names {
        let Some(RouteBindingRow {
            route_id: rid,
            binding_gen: cur_bgen,
            ..
        }) = find_route_row_by_name(tx, name)?
        else {
            // Missing/dropped route marks job terminally disputed rather than silently drained.
            job_disputed = true;
            continue;
        };
        let (bound, bgen_ok) = match states.get_mut(name) {
            Some(rs) => {
                if rs.binding_gen != cur_bgen {
                    job_disputed = true;
                    rs.disputed = true;
                    route_entries.push((rid, name.clone(), false));
                    continue;
                }
                (rs.drain_until, true)
            }
            None => (row.legacy_drain, true),
        };
        route_entries.push((rid, name.clone(), bgen_ok));
        let remaining: i64 = match bound {
            None => 0,
            Some(b) => tx
                .query_row(
                    "SELECT count(*) FROM outbox WHERE r = ?1 AND drain_ord <= ?2",
                    params![rid, b],
                    |r| r.get(0),
                )
                .map_err(map_sqlite_err)?,
        };
        if remaining > 0 {
            all_drained = false;
            break;
        }
        if let Some(rs) = states.get_mut(name)
            && rs.completed_ms.is_none()
        {
            rs.completed_ms = Some(i64_to_u64(now_i64));
        }
    }
    if !all_drained {
        return Ok(false);
    }
    let total_excluded = i64_to_u64(row.excluded).max(states.values().map(|s| s.excluded).sum());
    // Job visible_ms requires BOTH zero disputes AND zero exclusions across the job.
    let visible_ms = (!job_disputed && total_excluded == 0).then_some(now_i64);
    let states_out = serde_json::to_string(&states)?;
    tx.execute(
        "UPDATE jobs SET stage = 'complete', disputed = ?1, visible_ms = ?2, route_drains_json = ?3 WHERE id = ?4",
        params![i64::from(job_disputed), visible_ms, states_out, row.id],
    )
    .map_err(map_sqlite_err)?;
    let req: Request = serde_json::from_str(&row.req_json)?;
    // Independent per-route coverage_ms: clean sibling advances even if another route failed.
    if req.scope.is_all() && row.exact_keys == 0 {
        for (rid, name, bgen_ok) in route_entries {
            if !bgen_ok {
                continue;
            }
            let route_clean = match states.get(&name) {
                Some(rs) => !rs.disputed && rs.excluded == 0,
                None => !job_disputed && total_excluded == 0,
            };
            if route_clean {
                tx.execute(
                    "UPDATE routes SET coverage_ms = ?1 WHERE route_id = ?2",
                    params![now_i64, rid],
                )
                .map_err(map_sqlite_err)?;
            }
        }
    }
    Ok(true)
}

/// Evaluate all `awaiting_delivery` jobs (called on startup so already-drained jobs complete cleanly).
pub fn evaluate_all_awaiting_jobs(store: &mut Store, now_ms_val: u64) -> Result<()> {
    let now_i64 = u64_to_i64(now_ms_val)?;
    store.tx(|tx| {
        let mut stmt = tx
            .prepare(
                "SELECT id, request_json, drain_until, disputed, excluded, exact_keys, route_drains_json, routes_json
                 FROM jobs WHERE stage = 'awaiting_delivery'",
            )
            .map_err(map_sqlite_err)?;
        let rows = stmt
            .query_map([], |r| {
                Ok(JobEvalRow {
                    id: r.get(0)?,
                    req_json: r.get(1)?,
                    legacy_drain: r.get(2)?,
                    disputed: r.get(3)?,
                    excluded: r.get(4)?,
                    exact_keys: r.get(5)?,
                    states_json: r.get(6)?,
                    routes_json: r.get(7)?,
                })
            })
            .map_err(map_sqlite_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(map_sqlite_err)?;
        drop(stmt);
        let mut completed_any = false;
        for row in &rows {
            if evaluate_and_complete_job(tx, row, now_i64)? {
                completed_any = true;
            }
        }
        if completed_any {
            prune_completed_jobs(tx)?;
        }
        Ok(())
    })
}

fn complete_drained_jobs(tx: &Transaction<'_>, route: &CompiledRoute, now_i64: i64) -> Result<()> {
    let mut stmt = tx
        .prepare(
            "SELECT id, request_json, drain_until, disputed, excluded, exact_keys, route_drains_json, routes_json
             FROM jobs WHERE stage = 'awaiting_delivery'",
        )
        .map_err(map_sqlite_err)?;
    let rows = stmt
        .query_map([], |r| {
            Ok(JobEvalRow {
                id: r.get(0)?,
                req_json: r.get(1)?,
                legacy_drain: r.get(2)?,
                disputed: r.get(3)?,
                excluded: r.get(4)?,
                exact_keys: r.get(5)?,
                states_json: r.get(6)?,
                routes_json: r.get(7)?,
            })
        })
        .map_err(map_sqlite_err)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(map_sqlite_err)?;
    drop(stmt);
    let mut completed_any = false;
    for row in &rows {
        let names: Vec<String> = serde_json::from_str(&row.routes_json)?;
        if !names.iter().any(|n| n == &route.name) {
            continue;
        }
        if evaluate_and_complete_job(tx, row, now_i64)? {
            completed_any = true;
        }
    }
    if completed_any {
        prune_completed_jobs(tx)?;
    }
    Ok(())
}

/// Durably accept a `Refresh` job in `Pending` stage before acknowledging it (`AcceptBeforeRead`).
/// Single-step idempotent create-or-attach: unknown `id` creates and admits (checking `max_jobs`
/// against active jobs); existing `id` with matching canonical `(table, routes, scope, exact_keys)`
/// attaches idempotently and returns `Ok(false)`; conflicting parameters return `Error::Denied`
/// without mutating the existing job.
pub fn accept_job(
    store: &mut Store,
    table_id: i64,
    req: &Request,
    max_jobs: usize,
) -> Result<bool> {
    let canonical = req.canonicalized();
    store.tx(|tx| {
        let req_json = serde_json::to_string(&canonical)?;
        let existing: Option<String> = tx
            .query_row(
                "SELECT request_json FROM jobs WHERE id = ?1",
                params![canonical.id],
                |r| r.get(0),
            )
            .optional()
            .map_err(map_sqlite_err)?;
        if let Some(prev_json) = existing {
            if prev_json == req_json {
                return Ok(false);
            }
            return Err(Error::Denied(format!(
                "job id {:?} already exists with a different scope",
                canonical.id
            )));
        }
        let active_count: i64 = tx
            .query_row(
                "SELECT count(*) FROM jobs WHERE stage != 'complete'",
                [],
                |r| r.get(0),
            )
            .map_err(map_sqlite_err)?;
        if i64_to_u64(active_count) >= max_jobs as u64 {
            return Err(Error::Capacity(format!(
                "active refresh job limit ({max_jobs}) reached"
            )));
        }
        let routes_json = serde_json::to_string(&canonical.routes.iter().collect::<Vec<_>>())?;
        let ts = u64_to_i64(now_ms())?;
        let exact = i64::from(canonical.exact_keys.is_some());
        tx.execute(
            "INSERT INTO jobs(id, table_id, request_json, stage, drain_until, accepted_ms, exact_keys, route_drains_json, routes_json)
             VALUES(?1, ?2, ?3, 'pending', NULL, ?4, ?5, '{}', ?6)",
            params![canonical.id, table_id, req_json, ts, exact, routes_json],
        )
        .map_err(map_sqlite_err)?;
        Ok(true)
    })
}

pub fn has_pending_jobs(store: &Store, table_id: i64) -> Result<bool> {
    let found: Option<i64> = store
        .conn
        .query_row(
            "SELECT 1 FROM jobs WHERE table_id = ?1 AND stage IN ('pending', 'scanning') LIMIT 1",
            params![table_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(map_sqlite_err)?;
    Ok(found.is_some())
}

/// Initialize (or return existing) durable per-route scan state for a Refresh job,
/// transitioning `pending -> scanning` and recording `start_ord = issued + 1` before first read.
pub fn init_job_route_scan(
    store: &mut Store,
    job_id: &str,
    route_name: &str,
    binding_gen: i64,
) -> Result<Option<RouteJobState>> {
    store.tx(|tx| {
        let row: Option<(String, String, String)> = tx
            .query_row(
                "SELECT request_json, stage, route_drains_json FROM jobs WHERE id = ?1",
                params![job_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()
            .map_err(map_sqlite_err)?;
        let Some((req_json, stage, states_json)) = row else {
            return Ok(None);
        };
        if stage == "complete" || stage == "awaiting_delivery" {
            return Ok(None);
        }
        let req: Request = serde_json::from_str(&req_json)?;
        let mut states = parse_route_states(&states_json)?;
        if let Some(existing) = states.get(route_name) {
            return Ok(Some(existing.clone()));
        }
        let Some(RouteBindingRow {
            route_id: rid,
            binding_gen: cur_bgen,
            ..
        }) = find_route_row_by_name(tx, route_name)?
        else {
            return Ok(None);
        };
        if cur_bgen != binding_gen {
            let failed = RouteJobState {
                binding_gen,
                disputed: true,
                scan_done: true,
                ..RouteJobState::default()
            };
            states.insert(route_name.to_owned(), failed.clone());
            tx.execute(
                "UPDATE jobs SET stage = 'scanning', disputed = 1, visible_ms = NULL, route_drains_json = ?1 WHERE id = ?2",
                params![serde_json::to_string(&states)?, job_id],
            )
            .map_err(map_sqlite_err)?;
            return Ok(Some(failed));
        }
        let issued: i64 = tx
            .query_row(
                "SELECT issued FROM routes WHERE route_id = ?1",
                params![rid],
                |r| r.get(0),
            )
            .map_err(map_sqlite_err)?;
        let mut exact_keys = req.exact_keys;
        if let Some(keys) = &mut exact_keys {
            keys.sort();
            keys.dedup();
        }
        let rstate = RouteJobState {
            binding_gen: cur_bgen,
            start_ord: issued.saturating_add(1),
            drain_until: None,
            scan_done: false,
            target_walk_started: false,
            scan_cursor: None,
            remaining_exact: exact_keys,
            scan_upper: None,
            disputed: false,
            excluded: 0,
            completed_ms: None,
        };
        states.insert(route_name.to_owned(), rstate.clone());
        tx.execute(
            "UPDATE jobs SET stage = 'scanning', route_drains_json = ?1 WHERE id = ?2",
            params![serde_json::to_string(&states)?, job_id],
        )
        .map_err(map_sqlite_err)?;
        Ok(Some(rstate))
    })
}

/// Persist incremental per-route scan progress (resume cursor, remaining exact keys, upper bound,
/// `drain_until`, `excluded`, and `scan_done`).
pub fn update_job_route_progress(store: &mut Store, prog: &RouteScanProgress) -> Result<()> {
    store.tx(|tx| {
        let row: Option<String> = tx
            .query_row(
                "SELECT route_drains_json FROM jobs WHERE id = ?1 AND stage = 'scanning'",
                params![prog.job_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(map_sqlite_err)?;
        let Some(states_json) = row else {
            return Ok(());
        };
        let mut states = parse_route_states(&states_json)?;
        let entry = states
            .entry(prog.route_name.clone())
            .or_insert_with(|| RouteJobState {
                binding_gen: prog.binding_gen,
                ..RouteJobState::default()
            });
        entry.scan_cursor = prog.scan_cursor.clone();
        entry.remaining_exact = prog.remaining_exact.clone();
        entry.scan_upper = prog.scan_upper.clone();
        if let Some(ord) = prog.max_ord_seen {
            entry.drain_until = Some(entry.drain_until.map_or(ord, |cur| cur.max(ord)));
        }
        entry.excluded = entry.excluded.saturating_add(prog.added_excluded);
        entry.scan_done = prog.scan_done;
        entry.target_walk_started = prog.target_walk_started;
        let max_drain = states.values().filter_map(|rs| rs.drain_until).max();
        let added_excl = u64_to_i64(prog.added_excluded)?;
        tx.execute(
            "UPDATE jobs SET drain_until = COALESCE(?1, drain_until), excluded = excluded + ?2, route_drains_json = ?3 WHERE id = ?4",
            params![max_drain, added_excl, serde_json::to_string(&states)?, prog.job_id],
        )
        .map_err(map_sqlite_err)?;
        Ok(())
    })
}

/// Mark a missing or rebound route in an active job as terminally disputed.
pub fn mark_job_route_failed(
    store: &mut Store,
    job_id: &str,
    route_name: &str,
    now_ms_val: u64,
) -> Result<()> {
    let now_i64 = u64_to_i64(now_ms_val)?;
    store.tx(|tx| {
        let row: Option<String> = tx
            .query_row(
                "SELECT route_drains_json FROM jobs WHERE id = ?1",
                params![job_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(map_sqlite_err)?;
        let Some(states_json) = row else {
            return Ok(());
        };
        let mut states = parse_route_states(&states_json)?;
        let entry = states.entry(route_name.to_owned()).or_default();
        entry.disputed = true;
        entry.scan_done = true;
        entry.completed_ms = Some(i64_to_u64(now_i64));
        tx.execute(
            "UPDATE jobs SET disputed = 1, visible_ms = NULL, route_drains_json = ?1 WHERE id = ?2",
            params![serde_json::to_string(&states)?, job_id],
        )
        .map_err(map_sqlite_err)?;
        Ok(())
    })
}

/// Finish scanning a Refresh job once EVERY selected route has `scan_done = true`.
/// Transitions to `AwaitingDelivery` (or directly `Complete` if already drained).
pub fn finish_job_scanning(store: &mut Store, job_id: &str, now_ms_val: u64) -> Result<()> {
    store.tx(|tx| {
        let now_i64 = u64_to_i64(now_ms_val)?;
        let row: Option<JobEvalRow> = tx
            .query_row(
                "SELECT id, request_json, drain_until, disputed, excluded, exact_keys, route_drains_json, routes_json
                 FROM jobs WHERE id = ?1",
                params![job_id],
                |r| {
                    Ok(JobEvalRow {
                        id: r.get(0)?,
                        req_json: r.get(1)?,
                        legacy_drain: r.get(2)?,
                        disputed: r.get(3)?,
                        excluded: r.get(4)?,
                        exact_keys: r.get(5)?,
                        states_json: r.get(6)?,
                        routes_json: r.get(7)?,
                    })
                },
            )
            .optional()
            .map_err(map_sqlite_err)?;
        let Some(mut eval_row) = row else {
            return Err(Error::Store(format!("missing job {job_id:?}")));
        };
        let names: Vec<String> = serde_json::from_str(&eval_row.routes_json)?;
        let states = parse_route_states(&eval_row.states_json)?;
        let all_scanned = names
            .iter()
            .all(|n| states.get(n).is_some_and(|rs| rs.scan_done));
        if !all_scanned {
            return Ok(());
        }
        let max_drain = states
            .values()
            .filter_map(|rs| rs.drain_until)
            .max()
            .or(eval_row.legacy_drain);
        tx.execute(
            "UPDATE jobs SET stage = 'awaiting_delivery', drain_until = ?1 WHERE id = ?2",
            params![max_drain, job_id],
        )
        .map_err(map_sqlite_err)?;
        eval_row.legacy_drain = max_drain;
        if evaluate_and_complete_job(tx, &eval_row, now_i64)? {
            prune_completed_jobs(tx)?;
        }
        Ok(())
    })
}

pub fn load_pending_jobs(store: &Store, table_id: i64) -> Result<Vec<JobRecord>> {
    let mut stmt = store
        .conn
        .prepare(
            "SELECT id, table_id, request_json, stage, drain_until, disputed, excluded, exact_keys, route_drains_json
             FROM jobs WHERE table_id = ?1 AND stage IN ('pending', 'scanning')
             ORDER BY accepted_ms, id",
        )
        .map_err(map_sqlite_err)?;
    let rows = stmt
        .query_map(params![table_id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, Option<i64>>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, i64>(6)?,
                r.get::<_, i64>(7)?,
                r.get::<_, String>(8)?,
            ))
        })
        .map_err(map_sqlite_err)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(map_sqlite_err)?;
    rows.into_iter()
        .map(
            |(id, tid, req_json, stage, drain_until, disputed, excluded, exact, states_json)| {
                Ok(JobRecord {
                    id,
                    table_id: tid,
                    request: serde_json::from_str(&req_json)?,
                    stage: JobStage::parse(&stage, drain_until)?,
                    route_states: parse_route_states(&states_json)?,
                    disputed: disputed != 0,
                    excluded: i64_to_u64(excluded),
                    exact_keys: exact != 0,
                })
            },
        )
        .collect()
}

pub fn start_pass(store: &mut Store, table_id: i64, end_key: Option<&Key>) -> Result<i64> {
    store.tx(|tx| {
        let generation: i64 = tx
            .query_row(
                "SELECT generation FROM tables WHERE table_id = ?1",
                params![table_id],
                |r| r.get(0),
            )
            .map_err(map_sqlite_err)?;
        let next = generation
            .checked_add(1)
            .ok_or_else(|| Error::Hold("table generation exhausted i64::MAX".into()))?;
        tx.execute(
            "UPDATE tables SET generation = ?1, cursor_blob = NULL, end_blob = ?2, clean_pages = 0 WHERE table_id = ?3",
            params![next, end_key.map(Key::to_bytes), table_id],
        )
        .map_err(map_sqlite_err)?;
        // Snapshot each idle route's true pre-pass baseline count (before any deletions in this pass
        // remove rows from baseline), without resetting counters when older deletions remain queued.
        let rids = route_ids_for_table(tx, table_id)?;
        for rid in rids {
            let has_queued_dels: bool = tx
                .query_row(
                    "SELECT 1 FROM outbox WHERE r = ?1 AND row_blob IS NULL LIMIT 1",
                    params![rid],
                    |_| Ok(true),
                )
                .optional()
                .map_err(map_sqlite_err)?
                .unwrap_or(false);
            if !has_queued_dels {
                let base_cnt: i64 = tx
                    .query_row(
                        "SELECT count(*) FROM baseline WHERE r = ?1",
                        params![rid],
                        |r| r.get(0),
                    )
                    .map_err(map_sqlite_err)?;
                tx.execute(
                    "UPDATE routes SET pass_delete_gen = ?1, pass_deleted = 0, pass_base_count = ?2 WHERE route_id = ?3",
                    params![next, base_cnt, rid],
                )
                .map_err(map_sqlite_err)?;
            }
        }
        Ok(next)
    })
}

pub fn load_table_cursor(store: &Store, table_id: i64, key_kind: KeyKind) -> Result<TableCursor> {
    let row: (i64, Option<Vec<u8>>, Option<Vec<u8>>, i64) = store
        .conn
        .query_row(
            "SELECT generation, cursor_blob, end_blob, empty_hold FROM tables WHERE table_id = ?1",
            params![table_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .map_err(map_sqlite_err)?;
    Ok(TableCursor {
        generation: row.0,
        cursor: row.1.map(|b| Key::from_bytes(key_kind, &b)).transpose()?,
        end: row.2.map(|b| Key::from_bytes(key_kind, &b)).transpose()?,
        empty_hold: row.3 != 0,
    })
}

pub fn clear_empty_hold(store: &mut Store, table_id: i64) -> Result<()> {
    store.tx(|tx| {
        tx.execute(
            "UPDATE tables SET empty_hold = 0 WHERE table_id = ?1",
            params![table_id],
        )
        .map_err(map_sqlite_err)?;
        Ok(())
    })
}

/// Atomically promote `pending_recover` (`recover_*`) into `active_recover` (`active_recover_*`),
/// clearing `pending_recover` so obligations accumulated during execution survive intact.
pub fn start_route_recover(
    store: &mut Store,
    route_id: i64,
    key_kind: KeyKind,
) -> Result<Option<Scope>> {
    store.tx(|tx| {
        let pending = load_span_or_all(tx, route_id, key_kind, "recover")?;
        let active = load_span_or_all(tx, route_id, key_kind, "active_recover")?;
        let merged = match (active, pending) {
            (None, None) => return Ok(None),
            (Some(a), None) => a,
            (None, Some(p)) => p,
            (Some(mut a), Some(p)) => {
                a.merge_scope(&p);
                a
            }
        };
        write_span(tx, route_id, "active_recover", Some(&merged))?;
        write_span(tx, route_id, "recover", None)?;
        Ok(Some(merged))
    })
}

/// Clear ONLY `active_recover_*` without touching `pending_recover` (`recover_*`).
/// Returns `true` if new `pending_recover` work accumulated while recovery ran.
pub fn finish_route_recover(
    store: &mut Store,
    route_id: i64,
    full_pass: bool,
    now_ms_val: u64,
) -> Result<bool> {
    let now_i64 = u64_to_i64(now_ms_val)?;
    store.tx(|tx| {
        write_span(tx, route_id, "active_recover", None)?;
        if full_pass {
            tx.execute(
                "UPDATE routes SET copied_ms = COALESCE(copied_ms, ?1) WHERE route_id = ?2",
                params![now_i64, route_id],
            )
            .map_err(map_sqlite_err)?;
        }
        let has_more: bool = tx
            .query_row(
                "SELECT (recover_all != 0 OR recover_lo IS NOT NULL OR recover_hi IS NOT NULL)
                 FROM routes WHERE route_id = ?1",
                params![route_id],
                |r| Ok(r.get::<_, i64>(0)? != 0),
            )
            .map_err(map_sqlite_err)?;
        Ok(has_more)
    })
}

pub fn clear_recover_span(store: &mut Store, route_id: i64) -> Result<()> {
    store.tx(|tx| {
        write_span(tx, route_id, "recover", None)?;
        write_span(tx, route_id, "active_recover", None)
    })
}

pub fn finish_full_recover(store: &mut Store, route_id: i64, now_ms_val: u64) -> Result<()> {
    let _ = finish_route_recover(store, route_id, true, now_ms_val)?;
    Ok(())
}

pub fn set_route_held(store: &mut Store, route_id: i64, reason: &str) -> Result<()> {
    store.tx(|tx| {
        tx.execute(
            "UPDATE routes SET held_reason = ?1 WHERE route_id = ?2",
            params![reason, route_id],
        )
        .map_err(map_sqlite_err)?;
        Ok(())
    })
}

pub fn set_paused(
    store: &mut Store,
    table_name: Option<&str>,
    route_name: Option<&str>,
    all: bool,
    paused: bool,
) -> Result<usize> {
    let flag = i64::from(paused);
    store.tx(|tx| {
        let updated = if all {
            tx.execute("UPDATE routes SET paused = ?1", params![flag])
                .map_err(map_sqlite_err)?
        } else if let Some(rn) = route_name {
            let n = tx
                .execute(
                    "UPDATE routes SET paused = ?1 WHERE name = ?2",
                    params![flag, rn],
                )
                .map_err(map_sqlite_err)?;
            if n == 0 {
                return Err(Error::Denied(format!("unknown route {rn:?}")));
            }
            n
        } else if let Some(tn) = table_name {
            let n = tx
                .execute(
                    "UPDATE routes SET paused = ?1 WHERE table_id = (SELECT table_id FROM tables WHERE name = ?2)",
                    params![flag, tn],
                )
                .map_err(map_sqlite_err)?;
            if n == 0 {
                return Err(Error::Denied(format!("unknown table {tn:?}")));
            }
            n
        } else {
            return Err(Error::Denied(
                "specify exactly one of --table, --route, or --all".into(),
            ));
        };
        Ok(updated)
    })
}

pub fn load_inactive_route_ids(store: &Store, table_id: i64) -> Result<BTreeSet<i64>> {
    let mut stmt = store
        .conn
        .prepare(
            "SELECT route_id FROM routes WHERE table_id = ?1 AND (held_reason IS NOT NULL OR paused != 0)",
        )
        .map_err(map_sqlite_err)?;
    let ids = stmt
        .query_map(params![table_id], |r| r.get::<_, i64>(0))
        .map_err(map_sqlite_err)?
        .collect::<rusqlite::Result<BTreeSet<_>>>()
        .map_err(map_sqlite_err)?;
    Ok(ids)
}

pub fn count_route_baseline(store: &Store, route_id: i64) -> Result<u64> {
    let n: i64 = store
        .conn
        .query_row(
            "SELECT count(*) FROM baseline WHERE r = ?1",
            params![route_id],
            |r| r.get(0),
        )
        .map_err(map_sqlite_err)?;
    Ok(i64_to_u64(n))
}

pub fn load_route_pass_deleted(store: &Store, route_id: i64) -> Result<u64> {
    let n: i64 = store
        .conn
        .query_row(
            "SELECT pass_deleted FROM routes WHERE route_id = ?1",
            params![route_id],
            |r| r.get(0),
        )
        .map_err(map_sqlite_err)?;
    Ok(i64_to_u64(n))
}

/// Snapshot route `issued` and any requested keys currently present in `outbox` before
/// calling `Target::lookup` so compare-before-write Refresh skips only on an unchanged snapshot (H3).
pub fn load_route_cbw_snapshot(
    store: &Store,
    route_id: i64,
    keys: &[Key],
) -> Result<(i64, BTreeSet<Key>)> {
    let issued: i64 = store
        .conn
        .query_row(
            "SELECT issued FROM routes WHERE route_id = ?1",
            params![route_id],
            |r| r.get(0),
        )
        .map_err(map_sqlite_err)?;
    let mut busy = BTreeSet::new();
    let mut stmt = store
        .conn
        .prepare_cached("SELECT 1 FROM outbox WHERE r = ?1 AND k = ?2 LIMIT 1")
        .map_err(map_sqlite_err)?;
    for k in keys {
        let hit: Option<i64> = stmt
            .query_row(params![route_id, k.to_bytes()], |r| r.get(0))
            .optional()
            .map_err(map_sqlite_err)?;
        if hit.is_some() {
            busy.insert(k.clone());
        }
    }
    Ok((issued, busy))
}

/// Look up per-key baseline digests for 3-way read-only `audit` (absent = no row, `Some(None)` = dirty).
pub fn lookup_baseline_digests(
    store: &Store,
    route_id: i64,
    keys: &[Key],
) -> Result<BTreeMap<Key, Option<Vec<u8>>>> {
    let mut out = BTreeMap::new();
    let mut stmt = store
        .conn
        .prepare_cached("SELECT digest FROM baseline WHERE r = ?1 AND k = ?2")
        .map_err(map_sqlite_err)?;
    for k in keys {
        let dig: Option<Option<Vec<u8>>> = stmt
            .query_row(params![route_id, k.to_bytes()], |r| r.get(0))
            .optional()
            .map_err(map_sqlite_err)?;
        if let Some(d) = dig {
            out.insert(k.clone(), d);
        }
    }
    Ok(out)
}

pub fn load_waiting_meta(store: &Store, route_id: i64) -> Result<WaitingMeta> {
    let (waiting, in_flight, dirty, has_prot, has_unc, held, paused, pending_rec, active_rec, bgen): (
        i64,
        i64,
        i64,
        i64,
        i64,
        Option<String>,
        i64,
        i64,
        i64,
        i64,
    ) = store
        .conn
        .query_row(
            "SELECT
                (SELECT count(*) FROM outbox WHERE r = ?1 AND in_flight = 0),
                (SELECT count(*) FROM outbox WHERE r = ?1 AND in_flight = 1),
                (SELECT count(*) FROM baseline INDEXED BY idx_baseline_dirty WHERE r = ?1 AND digest IS NULL),
                (SELECT count(*) FROM outbox WHERE r = ?1 AND in_flight = 0 AND protected != 0),
                (SELECT count(*) FROM outbox WHERE r = ?1 AND in_flight = 1 AND uncertain != 0),
                held_reason,
                paused,
                (recover_all != 0 OR recover_lo IS NOT NULL OR recover_hi IS NOT NULL),
                (active_recover_all != 0 OR active_recover_lo IS NOT NULL OR active_recover_hi IS NOT NULL),
                binding_gen
             FROM routes WHERE route_id = ?1",
            params![route_id],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                    r.get(7)?,
                    r.get(8)?,
                    r.get(9)?,
                ))
            },
        )
        .map_err(map_sqlite_err)?;
    Ok(WaitingMeta {
        waiting_count: usize::try_from(waiting).unwrap_or(usize::MAX),
        in_flight_count: usize::try_from(in_flight).unwrap_or(usize::MAX),
        dirty_count: usize::try_from(dirty).unwrap_or(usize::MAX),
        has_protected: has_prot > 0,
        has_uncertain: has_unc > 0,
        held: held.is_some(),
        paused: paused != 0,
        recover_active: pending_rec != 0 || active_rec != 0,
        has_pending_recover: pending_rec != 0,
        has_active_recover: active_rec != 0,
        binding_gen: bgen,
    })
}

pub fn transition_job(store: &mut Store, job_id: &str, next: &JobStage) -> Result<()> {
    store.tx(|tx| {
        let drain_until = match next {
            JobStage::AwaitingDelivery { drain_until } => *drain_until,
            _ => None,
        };
        tx.execute(
            "UPDATE jobs SET stage = ?1, drain_until = ?2 WHERE id = ?3",
            params![next.tag(), drain_until, job_id],
        )
        .map_err(map_sqlite_err)?;
        Ok(())
    })
}

fn route_ids_for_table(conn: &rusqlite::Connection, table_id: i64) -> Result<Vec<i64>> {
    let mut stmt = conn
        .prepare("SELECT route_id FROM routes WHERE table_id = ?1 ORDER BY route_id")
        .map_err(map_sqlite_err)?;
    let ids = stmt
        .query_map(params![table_id], |r| r.get::<_, i64>(0))
        .map_err(map_sqlite_err)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(map_sqlite_err)?;
    Ok(ids)
}

/// Maximum key currently recorded across all routes' baselines on a table via per-route B-tree seek.
pub fn max_baseline_key(store: &Store, table_id: i64, key_kind: KeyKind) -> Result<Option<Key>> {
    let rids = route_ids_for_table(&store.conn, table_id)?;
    let mut best: Option<Key> = None;
    for rid in rids {
        if let Some(k) = max_route_baseline_key(store, rid, key_kind, None, None)? {
            best = Some(match best {
                Some(prev) if prev > k => prev,
                _ => k,
            });
        }
    }
    Ok(best)
}

pub fn max_route_baseline_key(
    store: &Store,
    route_id: i64,
    key_kind: KeyKind,
    after: Option<&Key>,
    high: Option<&Key>,
) -> Result<Option<Key>> {
    let blob: Option<Vec<u8>> = match (after, high) {
        (None, None) => store.conn.query_row(
            "SELECT MAX(k) FROM baseline WHERE r = ?1",
            params![route_id],
            |r| r.get(0),
        ),
        (Some(a), None) => store.conn.query_row(
            "SELECT MAX(k) FROM baseline WHERE r = ?1 AND k > ?2",
            params![route_id, a.to_bytes()],
            |r| r.get(0),
        ),
        (None, Some(h)) => store.conn.query_row(
            "SELECT MAX(k) FROM baseline WHERE r = ?1 AND k <= ?2",
            params![route_id, h.to_bytes()],
            |r| r.get(0),
        ),
        (Some(a), Some(h)) => store.conn.query_row(
            "SELECT MAX(k) FROM baseline WHERE r = ?1 AND k > ?2 AND k <= ?3",
            params![route_id, a.to_bytes(), h.to_bytes()],
            |r| r.get(0),
        ),
    }
    .map_err(map_sqlite_err)?;
    blob.map(|b| Key::from_bytes(key_kind, &b)).transpose()
}

pub fn max_route_dirty_key(
    store: &Store,
    route_id: i64,
    key_kind: KeyKind,
    after: Option<&Key>,
    high: Option<&Key>,
) -> Result<Option<Key>> {
    let blob: Option<Vec<u8>> = match (after, high) {
        (None, None) => store.conn.query_row(
            "SELECT MAX(k) FROM baseline INDEXED BY idx_baseline_dirty WHERE r = ?1 AND digest IS NULL",
            params![route_id],
            |r| r.get(0),
        ),
        (Some(a), None) => store.conn.query_row(
            "SELECT MAX(k) FROM baseline INDEXED BY idx_baseline_dirty WHERE r = ?1 AND digest IS NULL AND k > ?2",
            params![route_id, a.to_bytes()],
            |r| r.get(0),
        ),
        (None, Some(h)) => store.conn.query_row(
            "SELECT MAX(k) FROM baseline INDEXED BY idx_baseline_dirty WHERE r = ?1 AND digest IS NULL AND k <= ?2",
            params![route_id, h.to_bytes()],
            |r| r.get(0),
        ),
        (Some(a), Some(h)) => store.conn.query_row(
            "SELECT MAX(k) FROM baseline INDEXED BY idx_baseline_dirty WHERE r = ?1 AND digest IS NULL AND k > ?2 AND k <= ?3",
            params![route_id, a.to_bytes(), h.to_bytes()],
            |r| r.get(0),
        ),
    }
    .map_err(map_sqlite_err)?;
    blob.map(|b| Key::from_bytes(key_kind, &b)).transpose()
}

/// Strict ordered baseline key listing (`key > after AND key <= high`) for one route.
/// Uses explicit non-disjunctive static SQL branches so SQLite executes a primary-key range seek.
pub fn list_route_baseline_keys(
    store: &Store,
    route_id: i64,
    key_kind: KeyKind,
    after: Option<&Key>,
    high: Option<&Key>,
    limit: usize,
) -> Result<Vec<Key>> {
    let lim = u64_to_i64(limit.max(1) as u64)?;
    let blobs: Vec<Vec<u8>> = match (after, high) {
        (None, None) => {
            let mut stmt = store
                .conn
                .prepare("SELECT k FROM baseline WHERE r = ?1 ORDER BY k LIMIT ?2")
                .map_err(map_sqlite_err)?;
            stmt.query_map(params![route_id, lim], |r| r.get::<_, Vec<u8>>(0))
                .map_err(map_sqlite_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(map_sqlite_err)?
        }
        (Some(a), None) => {
            let mut stmt = store
                .conn
                .prepare("SELECT k FROM baseline WHERE r = ?1 AND k > ?2 ORDER BY k LIMIT ?3")
                .map_err(map_sqlite_err)?;
            stmt.query_map(params![route_id, a.to_bytes(), lim], |r| {
                r.get::<_, Vec<u8>>(0)
            })
            .map_err(map_sqlite_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(map_sqlite_err)?
        }
        (None, Some(h)) => {
            let mut stmt = store
                .conn
                .prepare("SELECT k FROM baseline WHERE r = ?1 AND k <= ?2 ORDER BY k LIMIT ?3")
                .map_err(map_sqlite_err)?;
            stmt.query_map(params![route_id, h.to_bytes(), lim], |r| {
                r.get::<_, Vec<u8>>(0)
            })
            .map_err(map_sqlite_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(map_sqlite_err)?
        }
        (Some(a), Some(h)) => {
            let mut stmt = store
                .conn
                .prepare(
                    "SELECT k FROM baseline WHERE r = ?1 AND k > ?2 AND k <= ?3 ORDER BY k LIMIT ?4",
                )
                .map_err(map_sqlite_err)?;
            stmt.query_map(params![route_id, a.to_bytes(), h.to_bytes(), lim], |r| {
                r.get::<_, Vec<u8>>(0)
            })
            .map_err(map_sqlite_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(map_sqlite_err)?
        }
    };
    blobs
        .into_iter()
        .map(|b| Key::from_bytes(key_kind, &b))
        .collect()
}

/// Bounded sorted distinct union across per-route baseline prefix listings.
/// Checks membership before evicting the current maximum so duplicates never drop live keys.
pub fn merge_bounded_keys(streams: Vec<Vec<Key>>, limit: usize) -> Vec<Key> {
    let cap = limit.max(1);
    let mut merged: BTreeSet<Key> = BTreeSet::new();
    for keys in streams {
        for k in keys {
            if merged.contains(&k) {
                continue;
            }
            if merged.len() < cap {
                merged.insert(k);
            } else if let Some(last) = merged.last()
                && k < *last
            {
                merged.pop_last();
                merged.insert(k);
            }
        }
    }
    merged.into_iter().collect()
}

/// Indexed per-route K-way merge replacing `SELECT DISTINCT b.k FROM baseline JOIN routes`
/// to eliminate full scans and temp B-trees.
pub fn list_baseline_keys(
    store: &Store,
    table_id: i64,
    key_kind: KeyKind,
    after: Option<&Key>,
    high: Option<&Key>,
    limit: usize,
) -> Result<Vec<Key>> {
    let cap = limit.max(1);
    let rids = route_ids_for_table(&store.conn, table_id)?;
    let mut streams = Vec::with_capacity(rids.len());
    for rid in rids {
        streams.push(list_route_baseline_keys(
            store, rid, key_kind, after, high, cap,
        )?);
    }
    Ok(merge_bounded_keys(streams, cap))
}

/// Strict ordered dirty baseline key listing (`digest IS NULL`) for one route using
/// partial index `idx_baseline_dirty` with explicit non-disjunctive static SQL bounds.
pub fn list_dirty_keys(
    store: &Store,
    route_id: i64,
    key_kind: KeyKind,
    after: Option<&Key>,
    high: Option<&Key>,
    limit: usize,
) -> Result<Vec<Key>> {
    let lim = u64_to_i64(limit.max(1) as u64)?;
    let blobs: Vec<Vec<u8>> = match (after, high) {
        (None, None) => {
            let mut stmt = store
                .conn
                .prepare(
                    "SELECT k FROM baseline INDEXED BY idx_baseline_dirty WHERE r = ?1 AND digest IS NULL ORDER BY k LIMIT ?2",
                )
                .map_err(map_sqlite_err)?;
            stmt.query_map(params![route_id, lim], |r| r.get::<_, Vec<u8>>(0))
                .map_err(map_sqlite_err)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(map_sqlite_err)?
        }
        (Some(a), None) => {
            let mut stmt = store
                .conn
                .prepare(
                    "SELECT k FROM baseline INDEXED BY idx_baseline_dirty WHERE r = ?1 AND digest IS NULL AND k > ?2 ORDER BY k LIMIT ?3",
                )
                .map_err(map_sqlite_err)?;
            stmt.query_map(params![route_id, a.to_bytes(), lim], |r| {
                r.get::<_, Vec<u8>>(0)
            })
            .map_err(map_sqlite_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(map_sqlite_err)?
        }
        (None, Some(h)) => {
            let mut stmt = store
                .conn
                .prepare(
                    "SELECT k FROM baseline INDEXED BY idx_baseline_dirty WHERE r = ?1 AND digest IS NULL AND k <= ?2 ORDER BY k LIMIT ?3",
                )
                .map_err(map_sqlite_err)?;
            stmt.query_map(params![route_id, h.to_bytes(), lim], |r| {
                r.get::<_, Vec<u8>>(0)
            })
            .map_err(map_sqlite_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(map_sqlite_err)?
        }
        (Some(a), Some(h)) => {
            let mut stmt = store
                .conn
                .prepare(
                    "SELECT k FROM baseline INDEXED BY idx_baseline_dirty WHERE r = ?1 AND digest IS NULL AND k > ?2 AND k <= ?3 ORDER BY k LIMIT ?4",
                )
                .map_err(map_sqlite_err)?;
            stmt.query_map(params![route_id, a.to_bytes(), h.to_bytes(), lim], |r| {
                r.get::<_, Vec<u8>>(0)
            })
            .map_err(map_sqlite_err)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(map_sqlite_err)?
        }
    };
    blobs
        .into_iter()
        .map(|b| Key::from_bytes(key_kind, &b))
        .collect()
}

pub fn load_recover_span(store: &Store, route_id: i64, key_kind: KeyKind) -> Result<Option<Scope>> {
    let row: (Option<Vec<u8>>, Option<Vec<u8>>, i64) = store
        .conn
        .query_row(
            "SELECT recover_lo, recover_hi, recover_all FROM routes WHERE route_id = ?1",
            params![route_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .map_err(map_sqlite_err)?;
    let pending = read_span(key_kind, row.0, row.1, row.2)?;
    if pending.is_some() {
        return Ok(pending);
    }
    let arow: (Option<Vec<u8>>, Option<Vec<u8>>, i64) = store
        .conn
        .query_row(
            "SELECT active_recover_lo, active_recover_hi, active_recover_all FROM routes WHERE route_id = ?1",
            params![route_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .map_err(map_sqlite_err)?;
    read_span(key_kind, arow.0, arow.1, arow.2)
}

pub fn load_spent(store: &Store, route_id: i64) -> Result<u64> {
    let v: i64 = store
        .conn
        .query_row(
            "SELECT spent FROM routes WHERE route_id = ?1",
            params![route_id],
            |r| r.get(0),
        )
        .map_err(map_sqlite_err)?;
    Ok(i64_to_u64(v))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::CompiledTable;
    use crate::store::{StoreOwner, inspect_offline};
    use serde_json::json;

    fn make_two_route_cfg(state_dir: &std::path::Path, key_kind: KeyKind) -> Result<Config> {
        let cfg: Config = serde_json::from_value(json!({
            "source": {"type": "postgres", "url_env": "SOURCE_URL"},
            "hub": {"state_dir": state_dir, "max_store_mb": 16, "page_rows": 8},
            "tables": [{
                "name": "public.orders",
                "key": "id",
                "key_kind": key_kind,
                "columns": {"status": "text", "amount": "int"},
                "routes": [
                    {
                        "id": "r_narrow",
                        "sink": "postgres",
                        "url_env": "PG_URL",
                        "target": "replica.narrow",
                        "deletes": "preserve",
                        "columns": ["status"],
                        "pending_keys": 2
                    },
                    {
                        "id": "r_wide",
                        "sink": "postgres",
                        "url_env": "PG_URL",
                        "target": "replica.wide",
                        "deletes": "mirror",
                        "removal_limit": 2,
                        "allow_empty": false,
                        "pending_keys": 8
                    }
                ]
            }]
        }))?;
        cfg.validate()?;
        Ok(cfg)
    }

    fn setup_store() -> Result<(tempfile::TempDir, Config, Store, CompiledTable)> {
        let tmp = tempfile::tempdir()?;
        let state_dir = tmp.path().join("hub");
        let cfg = make_two_route_cfg(&state_dir, KeyKind::Int)?;
        let mut store = Store::open(&cfg, true)?;
        let src_lin = BTreeMap::from([("public.orders".into(), "pg:src1".into())]);
        let dst_lin = BTreeMap::from([
            ("r_narrow".into(), "pg:dst1".into()),
            ("r_wide".into(), "pg:dst2".into()),
        ]);
        let enrolled =
            enroll_or_reconcile_config(&mut store, &cfg, &src_lin, &BTreeMap::new(), &dst_lin)?;
        let tid = *enrolled
            .table_ids
            .get("public.orders")
            .ok_or_else(|| Error::Store("missing tid".into()))?;
        let tgen = *enrolled.table_gens.get("public.orders").unwrap_or(&1);
        let tbl = cfg
            .tables
            .first()
            .ok_or_else(|| Error::Config("missing table".into()))?;
        let compiled = CompiledTable::compile_with_gens(
            tid,
            tgen,
            tbl,
            &enrolled.route_ids,
            &enrolled.route_binding_gens,
        )?;
        Ok((tmp, cfg, store, compiled))
    }

    fn route_by_name<'a>(ct: &'a CompiledTable, name: &str) -> Result<&'a CompiledRoute> {
        ct.routes
            .iter()
            .find(|r| r.name == name)
            .ok_or_else(|| Error::Store(format!("missing route {name}")))
    }

    #[test]
    fn sibling_baseline_isolation_and_null_revisit_heal_revert() -> Result<()> {
        let (_tmp, _cfg, mut store, ct) = setup_store()?;
        let r_narrow = route_by_name(&ct, "r_narrow")?;
        let r_wide = route_by_name(&ct, "r_wide")?;

        let seed = BTreeMap::from([(
            Key::Int(7),
            Some(vec![Val::Int(100), Val::Text("A".into())]),
        )]);
        admit_shared_page(
            &mut store,
            SharedPage {
                table_id: ct.table_id,
                table_gen: Some(ct.table_gen),
                key_kind: ct.key_kind,
                snapshot_atomic_lookup: true,
                routes: &ct.routes,
                observations: &seed,
                quarantined: &[],
                cursor: CursorUpdate::None,
                generation: Some(1),
            },
        )?;
        for r in &ct.routes {
            let b = prepare_batch(&mut store, r, ct.key_kind, 8)?
                .ok_or_else(|| Error::Store("expected batch".into()))?;
            commit_batch_outcome(&mut store, r, &b, &BatchOutcome::Confirmed, 100)?;
            clear_recover_span(&mut store, r.route_id)?;
        }

        let forced = BTreeMap::from([(
            Key::Int(7),
            Some(vec![Val::Int(100), Val::Text("B".into())]),
        )]);
        admit_forced_page(
            &mut store,
            ct.table_id,
            Some(ct.table_gen),
            ct.key_kind,
            r_narrow,
            &forced,
        )?;
        assert_eq!(
            list_dirty_keys(&store, r_narrow.route_id, ct.key_kind, None, None, 10)?,
            vec![Key::Int(7)]
        );
        assert!(list_dirty_keys(&store, r_wide.route_id, ct.key_kind, None, None, 10)?.is_empty());

        let b_n = prepare_batch(&mut store, r_narrow, ct.key_kind, 8)?
            .ok_or_else(|| Error::Store("expected narrow batch".into()))?;
        commit_batch_outcome(&mut store, r_narrow, &b_n, &BatchOutcome::Confirmed, 110)?;

        let revert = seed;
        admit_shared_page(
            &mut store,
            SharedPage {
                table_id: ct.table_id,
                table_gen: Some(ct.table_gen),
                key_kind: ct.key_kind,
                snapshot_atomic_lookup: true,
                routes: &ct.routes,
                observations: &revert,
                quarantined: &[],
                cursor: CursorUpdate::None,
                generation: Some(2),
            },
        )?;
        let heal_n = prepare_batch(&mut store, r_narrow, ct.key_kind, 8)?
            .ok_or_else(|| Error::Store("expected narrow revert heal".into()))?;
        assert_eq!(heal_n.changes.len(), 1);
        assert!(prepare_batch(&mut store, r_wide, ct.key_kind, 8)?.is_none());
        Ok(())
    }

    #[test]
    fn unique_outbox_before_effect_monotonicity_and_c_replaces_b() -> Result<()> {
        let (_tmp, _cfg, mut store, ct) = setup_store()?;
        let r_narrow = route_by_name(&ct, "r_narrow")?;

        let a = BTreeMap::from([(Key::Int(1), Some(vec![Val::Int(1), Val::Text("A".into())]))]);
        admit_shared_page(
            &mut store,
            SharedPage {
                table_id: ct.table_id,
                table_gen: Some(ct.table_gen),
                key_kind: ct.key_kind,
                snapshot_atomic_lookup: true,
                routes: std::slice::from_ref(r_narrow),
                observations: &a,
                quarantined: &[],
                cursor: CursorUpdate::None,
                generation: Some(1),
            },
        )?;
        let batch_a = prepare_batch(&mut store, r_narrow, ct.key_kind, 8)?
            .ok_or_else(|| Error::Store("expected A".into()))?;

        let b = BTreeMap::from([(Key::Int(1), Some(vec![Val::Int(1), Val::Text("B".into())]))]);
        let c = BTreeMap::from([(Key::Int(1), Some(vec![Val::Int(1), Val::Text("C".into())]))]);
        admit_shared_page(
            &mut store,
            SharedPage {
                table_id: ct.table_id,
                table_gen: Some(ct.table_gen),
                key_kind: ct.key_kind,
                snapshot_atomic_lookup: true,
                routes: std::slice::from_ref(r_narrow),
                observations: &b,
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
                routes: std::slice::from_ref(r_narrow),
                observations: &c,
                quarantined: &[],
                cursor: CursorUpdate::None,
                generation: Some(3),
            },
        )?;

        commit_batch_outcome(
            &mut store,
            r_narrow,
            &batch_a,
            &BatchOutcome::BeforeEffect,
            200,
        )?;
        let next = prepare_batch(&mut store, r_narrow, ct.key_kind, 8)?
            .ok_or_else(|| Error::Store("expected C".into()))?;
        assert_eq!(next.changes.len(), 1);
        let first = next
            .changes
            .first()
            .and_then(|ch| ch.row.as_ref())
            .ok_or_else(|| Error::Store("missing row".into()))?;
        assert_eq!(first.vals, vec![Val::Text("C".into())]);
        Ok(())
    }

    #[test]
    fn maybe_applied_immutable_ambiguity_and_retry_idempotency() -> Result<()> {
        let (_tmp, _cfg, mut store, ct) = setup_store()?;
        let r_wide = route_by_name(&ct, "r_wide")?;

        let seed = BTreeMap::from([(
            Key::Int(5),
            Some(vec![Val::Int(10), Val::Text("v1".into())]),
        )]);
        admit_shared_page(
            &mut store,
            SharedPage {
                table_id: ct.table_id,
                table_gen: Some(ct.table_gen),
                key_kind: ct.key_kind,
                snapshot_atomic_lookup: true,
                routes: std::slice::from_ref(r_wide),
                observations: &seed,
                quarantined: &[],
                cursor: CursorUpdate::None,
                generation: Some(1),
            },
        )?;
        let b1 = prepare_batch(&mut store, r_wide, ct.key_kind, 8)?
            .ok_or_else(|| Error::Store("expected seed".into()))?;
        commit_batch_outcome(&mut store, r_wide, &b1, &BatchOutcome::Confirmed, 10)?;

        let del = BTreeMap::from([(Key::Int(5), None)]);
        admit_shared_page(
            &mut store,
            SharedPage {
                table_id: ct.table_id,
                table_gen: Some(ct.table_gen),
                key_kind: ct.key_kind,
                snapshot_atomic_lookup: true,
                routes: std::slice::from_ref(r_wide),
                observations: &del,
                quarantined: &[],
                cursor: CursorUpdate::None,
                generation: Some(2),
            },
        )?;
        let b2 = prepare_batch(&mut store, r_wide, ct.key_kind, 8)?
            .ok_or_else(|| Error::Store("expected del".into()))?;
        assert_eq!(load_spent(&store, r_wide.route_id)?, 1);

        commit_batch_outcome(&mut store, r_wide, &b2, &BatchOutcome::MaybeApplied, 20)?;
        commit_batch_outcome(&mut store, r_wide, &b2, &BatchOutcome::BeforeEffect, 21)?;
        let retry = prepare_batch(&mut store, r_wide, ct.key_kind, 8)?
            .ok_or_else(|| Error::Store("expected retry".into()))?;
        assert!(retry.uncertain);
        assert!(retry.verify_readback);
        assert_eq!(retry.batch_gen, b2.batch_gen);
        assert_eq!(load_spent(&store, r_wide.route_id)?, 1);

        commit_batch_outcome(&mut store, r_wide, &retry, &BatchOutcome::Confirmed, 30)?;
        recover_route(&mut store, "r_wide", false, false)?;
        Ok(())
    }

    #[test]
    fn overflow_conserves_keys_via_direct_dirty_baseline() -> Result<()> {
        let (_tmp, _cfg, mut store, ct) = setup_store()?;
        let r_narrow = route_by_name(&ct, "r_narrow")?;
        clear_recover_span(&mut store, r_narrow.route_id)?;
        let mut obs = BTreeMap::new();
        for k in 1..=5 {
            obs.insert(Key::Int(k), Some(vec![Val::Int(k), Val::Text("x".into())]));
        }
        let sum = admit_shared_page(
            &mut store,
            SharedPage {
                table_id: ct.table_id,
                table_gen: Some(ct.table_gen),
                key_kind: ct.key_kind,
                snapshot_atomic_lookup: true,
                routes: std::slice::from_ref(r_narrow),
                observations: &obs,
                quarantined: &[],
                cursor: CursorUpdate::None,
                generation: Some(1),
            },
        )?;
        assert_eq!(sum.enqueued, 2);
        assert_eq!(sum.spilled_dirty, 3);
        assert_eq!(sum.spilled_span, 0);
        let dirty = list_dirty_keys(&store, r_narrow.route_id, ct.key_kind, None, None, 10)?;
        assert_eq!(dirty, vec![Key::Int(3), Key::Int(4), Key::Int(5)]);
        assert!(load_recover_span(&store, r_narrow.route_id, ct.key_kind)?.is_none());
        Ok(())
    }

    #[test]
    fn empty_hold_is_atomic_and_respects_allow_empty() -> Result<()> {
        let (_tmp, _cfg, mut store, ct) = setup_store()?;
        commit_empty_hold_for_routes(&mut store, ct.table_id, &ct.routes, "source empty")?;
        let snap = store.status_snapshot()?;
        assert!(!snap.healthy);
        assert!(snap.tables.first().is_some_and(|t| t.empty_hold));
        let narrow = snap
            .routes
            .iter()
            .find(|r| r.name == "r_narrow")
            .ok_or_else(|| Error::Store("missing narrow".into()))?;
        let wide = snap
            .routes
            .iter()
            .find(|r| r.name == "r_wide")
            .ok_or_else(|| Error::Store("missing wide".into()))?;
        assert!(narrow.held_reason.is_none());
        assert_eq!(wide.held_reason.as_deref(), Some("source empty"));
        Ok(())
    }

    #[tokio::test]
    async fn dedicated_writer_thread_and_concurrent_offline_inspect_under_wal() -> Result<()> {
        let (tmp, cfg, store, ct) = setup_store()?;
        let state_dir = tmp.path().join("hub");
        let owner = StoreOwner::spawn(store)?;
        let handle = owner.handle();

        let reader_dir = state_dir.clone();
        let reader = tokio::spawn(async move {
            for _ in 0..20 {
                let snap = inspect_offline(&reader_dir)?;
                assert!(!snap.tables.is_empty());
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            Ok::<(), Error>(())
        });
        for i in 0..10 {
            let routes = ct.routes.clone();
            let tid = ct.table_id;
            let tgen = ct.table_gen;
            let kk = ct.key_kind;
            handle
                .call(move |s| {
                    let obs = BTreeMap::from([(
                        Key::Int(i),
                        Some(vec![Val::Int(i), Val::Text(format!("v{i}"))]),
                    )]);
                    let _ = admit_shared_page(
                        s,
                        SharedPage {
                            table_id: tid,
                            table_gen: Some(tgen),
                            key_kind: kk,
                            snapshot_atomic_lookup: true,
                            routes: &routes,
                            observations: &obs,
                            quarantined: &[],
                            cursor: CursorUpdate::None,
                            generation: Some(1),
                        },
                    )?;
                    Ok(())
                })
                .await?;
        }
        reader
            .await
            .map_err(|_| Error::Store("offline reader panicked".into()))??;
        let live_snap = handle.status_snapshot().await?;
        assert_eq!(live_snap.tables.len(), 1);
        assert_eq!(cfg.tables.len(), 1);
        let keys = handle
            .list_baseline_keys(
                ct.table_id,
                ct.key_kind,
                Some(Key::Int(2)),
                Some(Key::Int(7)),
                10,
            )
            .await?;
        assert_eq!(
            keys,
            vec![
                Key::Int(3),
                Key::Int(4),
                Key::Int(5),
                Key::Int(6),
                Key::Int(7)
            ]
        );
        drop(handle);
        owner.shutdown();
        Ok(())
    }

    #[test]
    fn route_column_change_invalidates_only_that_route_and_drop_route_requires_idle() -> Result<()>
    {
        let (_tmp, mut cfg, mut store, ct) = setup_store()?;
        let r_narrow = route_by_name(&ct, "r_narrow")?;
        let r_wide = route_by_name(&ct, "r_wide")?;
        let seed = BTreeMap::from([(
            Key::Int(1),
            Some(vec![Val::Int(10), Val::Text("ok".into())]),
        )]);
        admit_shared_page(
            &mut store,
            SharedPage {
                table_id: ct.table_id,
                table_gen: Some(ct.table_gen),
                key_kind: ct.key_kind,
                snapshot_atomic_lookup: true,
                routes: &ct.routes,
                observations: &seed,
                quarantined: &[],
                cursor: CursorUpdate::None,
                generation: Some(1),
            },
        )?;
        assert!(matches!(
            drop_route(&mut store, "r_narrow"),
            Err(Error::Denied(_))
        ));
        if let Some(tbl) = cfg.tables.first_mut()
            && let Some(r) = tbl.routes.iter_mut().find(|r| r.id == "r_narrow")
        {
            r.columns = Some(vec!["status".into(), "amount".into()]);
        }
        let src_lin = BTreeMap::from([("public.orders".into(), "pg:src1".into())]);
        let dst_lin = BTreeMap::from([
            ("r_narrow".into(), "pg:dst1".into()),
            ("r_wide".into(), "pg:dst2".into()),
        ]);
        let re =
            enroll_or_reconcile_config(&mut store, &cfg, &src_lin, &BTreeMap::new(), &dst_lin)?;
        assert_eq!(re.invalidated_routes, vec!["r_narrow".to_owned()]);
        assert_eq!(re.route_binding_gens.get("r_narrow").copied(), Some(2));
        // Old unsent positional blob dropped on rebinding; stale compiled route gets None.
        assert!(prepare_batch(&mut store, r_narrow, ct.key_kind, 8)?.is_none());
        assert_eq!(
            list_dirty_keys(&store, r_narrow.route_id, ct.key_kind, None, None, 10)?,
            vec![Key::Int(1)]
        );
        assert!(list_dirty_keys(&store, r_wide.route_id, ct.key_kind, None, None, 10)?.is_empty());
        // Still refuses drop while recover_all is active.
        assert!(matches!(
            drop_route(&mut store, "r_narrow"),
            Err(Error::Denied(_))
        ));
        clear_recover_span(&mut store, r_narrow.route_id)?;
        drop_route(&mut store, "r_narrow")?;
        let snap = store.status_snapshot()?;
        assert_eq!(snap.routes.len(), 1);
        assert_eq!(snap.routes.first().map(|r| r.name.as_str()), Some("r_wide"));
        Ok(())
    }

    #[test]
    fn four_stage_job_drains_without_starvation_and_gates_coverage_ms() -> Result<()> {
        let (_tmp, _cfg, mut store, ct) = setup_store()?;
        let r_narrow = route_by_name(&ct, "r_narrow")?;
        let req = Request {
            id: "job-all".into(),
            table: "public.orders".into(),
            routes: ["r_narrow".into()].into_iter().collect(),
            scope: Scope::all(),
            exact_keys: None,
        };
        accept_job(&mut store, ct.table_id, &req, 64)?;
        let _rs = init_job_route_scan(&mut store, "job-all", "r_narrow", r_narrow.binding_gen)?;
        let forced =
            BTreeMap::from([(Key::Int(1), Some(vec![Val::Int(1), Val::Text("A".into())]))]);
        let sum = admit_forced_page(
            &mut store,
            ct.table_id,
            Some(ct.table_gen),
            ct.key_kind,
            r_narrow,
            &forced,
        )?;
        update_job_route_progress(
            &mut store,
            &RouteScanProgress {
                job_id: "job-all".into(),
                route_name: "r_narrow".into(),
                binding_gen: r_narrow.binding_gen,
                scan_cursor: None,
                remaining_exact: None,
                scan_upper: None,
                max_ord_seen: sum.max_ord,
                added_excluded: 0,
                scan_done: true,
                target_walk_started: false,
            },
        )?;
        finish_job_scanning(&mut store, "job-all", 400)?;
        let b1 = prepare_batch(&mut store, r_narrow, ct.key_kind, 8)?
            .ok_or_else(|| Error::Store("expected job batch".into()))?;
        let trailing =
            BTreeMap::from([(Key::Int(2), Some(vec![Val::Int(2), Val::Text("B".into())]))]);
        admit_shared_page(
            &mut store,
            SharedPage {
                table_id: ct.table_id,
                table_gen: Some(ct.table_gen),
                key_kind: ct.key_kind,
                snapshot_atomic_lookup: true,
                routes: std::slice::from_ref(r_narrow),
                observations: &trailing,
                quarantined: &[],
                cursor: CursorUpdate::None,
                generation: Some(2),
            },
        )?;
        commit_batch_outcome(&mut store, r_narrow, &b1, &BatchOutcome::Confirmed, 500)?;
        let snap = store.status_snapshot()?;
        let job = snap
            .jobs
            .first()
            .ok_or_else(|| Error::Store("missing job".into()))?;
        assert_eq!(job.stage, JobStage::Complete);
        assert_eq!(job.visible_ms, Some(500));
        let narrow = snap
            .routes
            .iter()
            .find(|r| r.name == "r_narrow")
            .ok_or_else(|| Error::Store("missing narrow".into()))?;
        assert_eq!(narrow.coverage_ms, Some(500));
        assert_eq!(narrow.waiting_keys, 1);
        Ok(())
    }
}
