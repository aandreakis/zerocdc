//! Five-table ZeroCDC SQLite WAL store and dedicated blocking writer thread.
//!
//! Binary hot-path row encodings and database-enforced invariants.

pub mod ops;

use crate::codec::{CompiledRoute, Key, KeyKind, decode_vals};
use crate::config::Config;
use crate::{Change, Error, Result, Row, Scope};
use rusqlite::{Connection, OpenFlags, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::oneshot;

pub const SCHEMA_VERSION: u32 = 1;
pub const CLEAN_CHECKPOINT_STRIDE: i64 = 16;

const SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS tables (
    table_id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT UNIQUE NOT NULL,
    key_kind TEXT NOT NULL,
    binding_sig TEXT NOT NULL,
    source_lineage TEXT NOT NULL,
    lineage_restricted INTEGER NOT NULL DEFAULT 0,
    schema_hash TEXT,
    table_gen INTEGER NOT NULL DEFAULT 1,
    cursor_blob BLOB,
    end_blob BLOB,
    generation INTEGER NOT NULL DEFAULT 0,
    empty_hold INTEGER NOT NULL DEFAULT 0,
    clean_pages INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS routes (
    route_id INTEGER PRIMARY KEY AUTOINCREMENT,
    table_id INTEGER NOT NULL,
    name TEXT UNIQUE NOT NULL,
    binding_sig TEXT NOT NULL,
    binding_gen INTEGER NOT NULL DEFAULT 1,
    target_lineage TEXT NOT NULL,
    lineage_restricted INTEGER NOT NULL DEFAULT 0,
    deletes TEXT NOT NULL DEFAULT 'preserve',
    issued INTEGER NOT NULL DEFAULT 0,
    next_batch_gen INTEGER NOT NULL DEFAULT 0,
    removal_limit INTEGER,
    max_deletes_per_pass INTEGER,
    max_delete_bps INTEGER,
    spent INTEGER NOT NULL DEFAULT 0,
    pass_delete_gen INTEGER NOT NULL DEFAULT 0,
    pass_deleted INTEGER NOT NULL DEFAULT 0,
    pass_base_count INTEGER NOT NULL DEFAULT 0,
    seed_gen INTEGER NOT NULL DEFAULT 0,
    copied_ms INTEGER,
    coverage_ms INTEGER,
    visible_ms INTEGER,
    visible_items INTEGER NOT NULL DEFAULT 0,
    disputed_items INTEGER NOT NULL DEFAULT 0,
    confirmed_drift_items INTEGER NOT NULL DEFAULT 0,
    quarantined_count INTEGER NOT NULL DEFAULT 0,
    skipped_absences INTEGER NOT NULL DEFAULT 0,
    paused INTEGER NOT NULL DEFAULT 0,
    held_reason TEXT,
    recover_lo BLOB,
    recover_hi BLOB,
    recover_all INTEGER NOT NULL DEFAULT 0,
    active_recover_lo BLOB,
    active_recover_hi BLOB,
    active_recover_all INTEGER NOT NULL DEFAULT 0,
    readback_streak INTEGER NOT NULL DEFAULT 0,
    job_state_json TEXT
);
CREATE TABLE IF NOT EXISTS baseline (
    r INTEGER NOT NULL,
    k BLOB NOT NULL,
    digest BLOB,
    suspect_gen INTEGER,
    PRIMARY KEY (r, k)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_baseline_dirty ON baseline(r, k) WHERE digest IS NULL;
CREATE TABLE IF NOT EXISTS outbox (
    r INTEGER NOT NULL,
    k BLOB NOT NULL,
    in_flight INTEGER NOT NULL,
    ord INTEGER NOT NULL,
    drain_ord INTEGER NOT NULL DEFAULT 0,
    admit_gen INTEGER NOT NULL DEFAULT 0,
    binding_gen INTEGER NOT NULL DEFAULT 1,
    batch_gen INTEGER NOT NULL DEFAULT 0,
    row_blob BLOB,
    uncertain INTEGER NOT NULL DEFAULT 0,
    protected INTEGER NOT NULL DEFAULT 0,
    verify_readback INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (r, in_flight, ord, k),
    UNIQUE (r, k, in_flight)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    table_id INTEGER NOT NULL,
    request_json TEXT NOT NULL,
    stage TEXT NOT NULL,
    drain_until INTEGER,
    accepted_ms INTEGER NOT NULL,
    visible_ms INTEGER,
    disputed INTEGER NOT NULL DEFAULT 0,
    excluded INTEGER NOT NULL DEFAULT 0,
    exact_keys INTEGER NOT NULL DEFAULT 0,
    route_drains_json TEXT NOT NULL DEFAULT '{}',
    routes_json TEXT NOT NULL
);
";

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Four-stage durable job lifecycle.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum JobStage {
    Pending,
    Scanning,
    AwaitingDelivery { drain_until: Option<i64> },
    Complete,
}

impl JobStage {
    pub fn tag(&self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Scanning => "scanning",
            Self::AwaitingDelivery { .. } => "awaiting_delivery",
            Self::Complete => "complete",
        }
    }

    pub fn parse(tag: &str, drain_until: Option<i64>) -> Result<Self> {
        match tag {
            "pending" => Ok(Self::Pending),
            "scanning" => Ok(Self::Scanning),
            "awaiting_delivery" => Ok(Self::AwaitingDelivery { drain_until }),
            "complete" => Ok(Self::Complete),
            other => Err(Error::Store(format!("unknown job stage {other:?}"))),
        }
    }
}

/// Per-item admission metadata inside a `PreparedBatch` for exact mixed-batch attribution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchItem {
    pub key: Key,
    pub ord: i64,
    pub drain_ord: i64,
}

/// Frozen batch ready for sink dispatch (or identical retry if already `in_flight = 1`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedBatch {
    pub route_id: i64,
    pub route_name: String,
    pub binding_gen: i64,
    pub batch_gen: i64,
    pub verify_readback: bool,
    pub changes: Vec<Change>,
    pub items: Vec<BatchItem>,
    pub uncertain: bool,
    pub removals: u64,
    pub min_drain_ord: i64,
    pub max_ord: i64,
}

/// Durable per-route Refresh job progress stored inside `jobs.route_drains_json`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteJobState {
    pub binding_gen: i64,
    pub start_ord: i64,
    pub drain_until: Option<i64>,
    #[serde(default)]
    pub scan_done: bool,
    #[serde(default)]
    pub target_walk_started: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan_cursor: Option<Key>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remaining_exact: Option<Vec<Key>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan_upper: Option<Key>,
    #[serde(default)]
    pub disputed: bool,
    #[serde(default)]
    pub excluded: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_ms: Option<u64>,
}

/// Input bundle for updating one route's durable Refresh scan progress.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouteScanProgress {
    pub job_id: String,
    pub route_name: String,
    pub binding_gen: i64,
    pub scan_cursor: Option<Key>,
    pub remaining_exact: Option<Vec<Key>>,
    pub scan_upper: Option<Key>,
    pub max_ord_seen: Option<i64>,
    pub added_excluded: u64,
    pub scan_done: bool,
    pub target_walk_started: bool,
}

/// Read-only status snapshot returned over `owner.sock` or `inspect_offline`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TableStatus {
    pub table_id: i64,
    #[serde(default)]
    pub table_gen: i64,
    pub name: String,
    pub key_kind: KeyKind,
    pub source_lineage: String,
    #[serde(default)]
    pub lineage_restricted: bool,
    #[serde(default)]
    pub schema_hash: Option<String>,
    pub generation: u64,
    pub empty_hold: bool,
    pub cursor_active: bool,
    #[serde(default)]
    pub last_pass_started_ms: Option<u64>,
    #[serde(default)]
    pub last_pass_completed_ms: Option<u64>,
    #[serde(default)]
    pub max_unverified_source_age_ms: Option<u64>,
    #[serde(default)]
    pub last_pass_duration_ms: Option<u64>,
    #[serde(default)]
    pub source_calls_per_sec: f64,
    #[serde(default)]
    pub source_bytes_per_sec: f64,
    #[serde(default)]
    pub paused: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteStatus {
    pub route_id: i64,
    pub table_id: i64,
    pub name: String,
    pub binding_sig: String,
    #[serde(default)]
    pub binding_gen: i64,
    pub target_lineage: String,
    #[serde(default)]
    pub lineage_restricted: bool,
    #[serde(default)]
    pub removal_limit: Option<u64>,
    #[serde(default)]
    pub max_deletes_per_pass: Option<u64>,
    #[serde(default)]
    pub max_delete_bps: Option<u16>,
    pub issued: i64,
    pub spent: u64,
    pub copied_ms: Option<u64>,
    pub coverage_ms: Option<u64>,
    pub visible_ms: Option<u64>,
    pub visible_items: u64,
    pub disputed_items: u64,
    #[serde(default)]
    pub confirmed_drift_items: u64,
    pub quarantined_count: u64,
    pub skipped_absences: u64,
    pub held_reason: Option<String>,
    pub recover_active: bool,
    #[serde(default)]
    pub pending_recover_active: bool,
    #[serde(default)]
    pub active_recover_active: bool,
    pub uncertain_active: bool,
    pub readback_streak: u32,
    pub waiting_keys: u64,
    pub in_flight_keys: u64,
    pub dirty_keys: u64,
    #[serde(default)]
    pub pending_deletions: u64,
    #[serde(default)]
    pub remaining_removal_allowance: Option<u64>,
    #[serde(default)]
    pub estimated_convergence_ms: Option<u64>,
    #[serde(default)]
    pub paused: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobStatus {
    pub id: String,
    pub table_id: i64,
    pub stage: JobStage,
    pub accepted_ms: u64,
    pub visible_ms: Option<u64>,
    pub disputed: bool,
    pub excluded: u64,
    pub exact_keys: bool,
    pub routes: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StatusSnapshot {
    pub healthy: bool,
    pub tables: Vec<TableStatus>,
    pub routes: Vec<RouteStatus>,
    pub jobs: Vec<JobStatus>,
}

/// Owned metadata bundle passed into `enroll_or_reconcile_config`.
#[derive(Clone, Debug, Default)]
pub struct EnrollMeta {
    pub source_lineages: BTreeMap<String, String>,
    pub source_restricted: BTreeMap<String, bool>,
    pub source_schema_hashes: BTreeMap<String, Option<String>>,
    pub target_lineages: BTreeMap<String, String>,
    pub target_peak_versions: BTreeMap<String, Option<i64>>,
}

/// Enrolled integer IDs and generations returned by `enroll_or_reconcile_config`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Enrollment {
    pub table_ids: BTreeMap<String, i64>,
    pub table_gens: BTreeMap<String, i64>,
    pub route_ids: BTreeMap<String, i64>,
    pub route_binding_gens: BTreeMap<String, i64>,
    pub invalidated_routes: Vec<String>,
}

/// Cursor transition applied atomically by `admit_shared_page`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CursorUpdate<'a> {
    None,
    Advance {
        cursor: &'a Key,
        end: Option<&'a Key>,
    },
    Complete {
        generation: i64,
    },
}

/// Owned cursor transition for sending across the `StoreHandle` writer channel.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OwnedCursorUpdate {
    None,
    Advance { cursor: Key, end: Option<Key> },
    Complete { generation: i64 },
}

/// Owned table cursor snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableCursor {
    pub generation: i64,
    pub cursor: Option<Key>,
    pub end: Option<Key>,
    pub empty_hold: bool,
}

/// Owned route queue metadata used by `RouteWorker` for `flush_every_ms` and recovery decisions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WaitingMeta {
    pub waiting_count: usize,
    pub in_flight_count: usize,
    pub dirty_count: usize,
    pub has_protected: bool,
    pub has_uncertain: bool,
    pub held: bool,
    pub paused: bool,
    pub recover_active: bool,
    pub has_pending_recover: bool,
    pub has_active_recover: bool,
    pub binding_gen: i64,
}

/// Summary returned after committing a batch outcome.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CommitBatchInfo {
    pub held_now: bool,
    pub disputed: bool,
    pub readback_streak: u32,
    pub stale: bool,
}

/// Durable job record loaded by `TableActor`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobRecord {
    pub id: String,
    pub table_id: i64,
    pub request: crate::Request,
    pub stage: JobStage,
    pub route_states: BTreeMap<String, RouteJobState>,
    pub disputed: bool,
    pub excluded: u64,
    pub exact_keys: bool,
}

/// Result summary for shared/forced observation admission.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AdmitSummary {
    pub enqueued: usize,
    pub suppressed: usize,
    pub spilled_dirty: usize,
    pub spilled_span: usize,
    pub skipped_absences: usize,
    pub deferred_confirmations: usize,
    pub quarantined: usize,
    pub confirmed_drift: usize,
    pub spilled_span_routes: Vec<i64>,
    pub spilled_dirty_routes: Vec<i64>,
    pub max_ord: Option<i64>,
    pub checkpointed: bool,
    pub spilled_at: Option<Key>,
    pub stale: bool,
}

/// Single-owner SQLite WAL store.
pub struct Store {
    pub(crate) conn: Connection,
    _lock: File,
    pub(crate) state_dir: PathBuf,
}

fn ensure_dir(dir: &Path, create: bool) -> Result<()> {
    match std::fs::symlink_metadata(dir) {
        Ok(meta) => {
            if !meta.file_type().is_dir() {
                return Err(Error::Store("state_dir is not a directory".into()));
            }
            let mode = meta.permissions().mode() & 0o777;
            if mode & 0o077 != 0 {
                return Err(Error::Store(format!(
                    "state_dir permissions {mode:o} must not grant group/other access"
                )));
            }
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && create => {
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(dir)?;
            Ok(())
        }
        Err(e) => Err(Error::Store(format!("state_dir unavailable: {e}"))),
    }
}

fn apply_pragmas(conn: &Connection, max_store_mb: u64) -> Result<()> {
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = FULL;
         PRAGMA busy_timeout = 5000;
         PRAGMA temp_store = MEMORY;
         PRAGMA trusted_schema = OFF;",
    )?;
    let page_size: u64 = conn.query_row("PRAGMA page_size", [], |r| r.get::<_, i64>(0))? as u64;
    let total_bytes = max_store_mb.saturating_mul(1_048_576);
    let usable_bytes = total_bytes.saturating_mul(4) / 5;
    let max_pages = (usable_bytes / page_size.max(512)).max(64);
    let journal_limit = (total_bytes / 5).max(1_048_576);
    conn.execute_batch(&format!(
        "PRAGMA max_page_count = {max_pages};
         PRAGMA journal_size_limit = {journal_limit};"
    ))?;
    Ok(())
}

pub(crate) fn map_sqlite_err(err: rusqlite::Error) -> Error {
    if let rusqlite::Error::SqliteFailure(ffi, _) = &err
        && ffi.code == rusqlite::ErrorCode::DiskFull
    {
        return Error::PageFull;
    }
    Error::Store(err.to_string())
}

pub(crate) fn u64_to_i64(v: u64) -> Result<i64> {
    i64::try_from(v).map_err(|_| Error::Store("u64 overflow converting to SQLite INTEGER".into()))
}

pub(crate) fn i64_to_u64(v: i64) -> u64 {
    u64::try_from(v).unwrap_or(0)
}

pub(crate) fn opt_i64_to_u64(v: Option<i64>) -> Option<u64> {
    v.and_then(|x| u64::try_from(x).ok())
}

pub(crate) fn read_span(
    kind: KeyKind,
    lo: Option<Vec<u8>>,
    hi: Option<Vec<u8>>,
    all: i64,
) -> Result<Option<Scope>> {
    if all != 0 {
        return Ok(Some(Scope::all()));
    }
    match (lo, hi) {
        (None, None) => Ok(None),
        (lo_b, hi_b) => Ok(Some(Scope {
            low: lo_b.map(|b| Key::from_bytes(kind, &b)).transpose()?,
            high: hi_b.map(|b| Key::from_bytes(kind, &b)).transpose()?,
        })),
    }
}

pub(crate) fn decode_outbox_row(
    key_kind: KeyKind,
    key_bytes: &[u8],
    ord: i64,
    row_blob: Option<Vec<u8>>,
    fields: &[crate::codec::Field],
) -> Result<Change> {
    let key = Key::from_bytes(key_kind, key_bytes)?;
    let row = row_blob
        .map(|blob| {
            Ok::<Row, Error>(Row {
                key: key.clone(),
                vals: decode_vals(&blob, fields)?,
            })
        })
        .transpose()?;
    Ok(Change { key, ord, row })
}

impl Store {
    pub fn open(config: &Config, create: bool) -> Result<Self> {
        config.validate()?;
        let dir = &config.hub.state_dir;
        ensure_dir(dir, create)?;
        let root = dir.canonicalize()?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .mode(0o600)
            .open(root.join("owner.lock"))?;
        lock.try_lock().map_err(|_| {
            Error::Hold("state directory is locked by another running Hub process".into())
        })?;
        let db_path = root.join("hub.sqlite");
        let existed = db_path.try_exists()?;
        if !existed && !create {
            return Err(Error::Store(
                "state store does not exist; pass --init to create it".into(),
            ));
        }
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | if create {
                OpenFlags::SQLITE_OPEN_CREATE
            } else {
                OpenFlags::empty()
            };
        let mut conn = Connection::open_with_flags(&db_path, flags).map_err(map_sqlite_err)?;
        let _ = std::fs::set_permissions(&db_path, std::fs::Permissions::from_mode(0o600));
        apply_pragmas(&conn, config.hub.max_store_mb)?;
        let version: u32 = conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .map_err(map_sqlite_err)?;
        if !existed {
            let tx = conn.transaction().map_err(map_sqlite_err)?;
            tx.execute_batch(SCHEMA_SQL).map_err(map_sqlite_err)?;
            tx.execute_batch(&format!("PRAGMA user_version = {SCHEMA_VERSION};"))
                .map_err(map_sqlite_err)?;
            tx.commit().map_err(map_sqlite_err)?;
        } else if version != SCHEMA_VERSION {
            return Err(Error::Store(format!(
                "unsupported SQLite user_version {version} (expected {SCHEMA_VERSION})"
            )));
        }
        Ok(Self {
            conn,
            _lock: lock,
            state_dir: root,
        })
    }

    pub fn tx<T>(&mut self, f: impl FnOnce(&Transaction<'_>) -> Result<T>) -> Result<T> {
        let tx = self.conn.transaction().map_err(map_sqlite_err)?;
        let value = f(&tx)?;
        tx.commit().map_err(map_sqlite_err)?;
        Ok(value)
    }

    pub fn state_dir(&self) -> &Path {
        &self.state_dir
    }

    pub fn status_snapshot(&self) -> Result<StatusSnapshot> {
        read_status_snapshot(&self.conn)
    }
}

/// Read-only offline inspection under WAL (`busy_timeout = 5000`, never acquires `owner.lock`).
pub fn inspect_offline(state_dir: &Path) -> Result<StatusSnapshot> {
    let db_path = state_dir.join("hub.sqlite");
    let conn = Connection::open_with_flags(
        &db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(map_sqlite_err)?;
    conn.execute_batch("PRAGMA busy_timeout = 5000;")
        .map_err(map_sqlite_err)?;
    let version: u32 = conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .map_err(map_sqlite_err)?;
    if version != SCHEMA_VERSION {
        return Err(Error::Store(format!(
            "unsupported SQLite user_version {version} (expected {SCHEMA_VERSION})"
        )));
    }
    read_status_snapshot(&conn)
}

/// Tuple returned by `load_audit_digests_offline`: `(baseline_rows, pass_deleted, digests)`.
pub type OfflineAuditDigests = (u64, u64, BTreeMap<Key, Option<Vec<u8>>>);

/// Read-only offline route metadata and baseline digests for detached/offline 3-way `audit`.
pub fn load_audit_digests_offline(
    state_dir: &Path,
    route_name: &str,
    keys: &[Key],
) -> Result<OfflineAuditDigests> {
    let db_path = state_dir.join("hub.sqlite");
    let conn = Connection::open_with_flags(
        &db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(map_sqlite_err)?;
    conn.execute_batch("PRAGMA busy_timeout = 5000;")
        .map_err(map_sqlite_err)?;
    let row: Option<(i64, i64, i64)> = conn
        .query_row(
            "SELECT r.route_id, r.pass_deleted, (SELECT count(*) FROM baseline b WHERE b.r = r.route_id)
             FROM routes r WHERE r.name = ?1",
            params![route_name],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(map_sqlite_err)?;
    let Some((rid, pass_deleted, base_cnt)) = row else {
        return Ok((0, 0, BTreeMap::new()));
    };
    let mut out = BTreeMap::new();
    for k in keys {
        let dig: Option<Option<Vec<u8>>> = conn
            .query_row(
                "SELECT digest FROM baseline WHERE r = ?1 AND k = ?2",
                params![rid, k.to_bytes()],
                |r| r.get(0),
            )
            .optional()
            .map_err(map_sqlite_err)?;
        if let Some(d) = dig {
            out.insert(k.clone(), d);
        }
    }
    Ok((i64_to_u64(base_cnt), i64_to_u64(pass_deleted), out))
}

fn read_status_snapshot(conn: &Connection) -> Result<StatusSnapshot> {
    let mut t_stmt = conn
        .prepare(
            "SELECT table_id, table_gen, name, key_kind, source_lineage, lineage_restricted,
                    schema_hash, generation, empty_hold,
                    (cursor_blob IS NOT NULL OR end_blob IS NOT NULL),
                    (EXISTS(SELECT 1 FROM routes r WHERE r.table_id = tables.table_id)
                     AND NOT EXISTS(SELECT 1 FROM routes r WHERE r.table_id = tables.table_id AND r.paused = 0))
             FROM tables ORDER BY table_id",
        )
        .map_err(map_sqlite_err)?;
    let tables = t_stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, Option<String>>(6)?,
                r.get::<_, i64>(7)?,
                r.get::<_, i64>(8)?,
                r.get::<_, i64>(9)?,
                r.get::<_, i64>(10)?,
            ))
        })
        .map_err(map_sqlite_err)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(map_sqlite_err)?
        .into_iter()
        .map(
            |(
                table_id,
                table_gen,
                name,
                key_kind,
                source_lineage,
                lineage_restricted,
                schema_hash,
                generation_num,
                empty_hold,
                active,
                paused,
            )| {
                Ok(TableStatus {
                    table_id,
                    table_gen,
                    name,
                    key_kind: KeyKind::parse_tag(&key_kind)?,
                    source_lineage,
                    lineage_restricted: lineage_restricted != 0,
                    schema_hash,
                    generation: i64_to_u64(generation_num),
                    empty_hold: empty_hold != 0,
                    cursor_active: active != 0,
                    last_pass_started_ms: None,
                    last_pass_completed_ms: None,
                    max_unverified_source_age_ms: None,
                    last_pass_duration_ms: None,
                    source_calls_per_sec: 0.0,
                    source_bytes_per_sec: 0.0,
                    paused: paused != 0,
                })
            },
        )
        .collect::<Result<Vec<_>>>()?;

    let mut r_stmt = conn
        .prepare(
            "SELECT route_id, table_id, name, binding_sig, binding_gen, target_lineage,
                    lineage_restricted, removal_limit, max_deletes_per_pass, max_delete_bps,
                    issued, spent,
                    copied_ms, coverage_ms, visible_ms, visible_items, disputed_items,
                    confirmed_drift_items, quarantined_count, skipped_absences, paused, held_reason,
                    (recover_all != 0 OR recover_lo IS NOT NULL OR recover_hi IS NOT NULL),
                    (active_recover_all != 0 OR active_recover_lo IS NOT NULL OR active_recover_hi IS NOT NULL),
                    EXISTS(SELECT 1 FROM outbox o WHERE o.r = routes.route_id AND o.uncertain != 0),
                    readback_streak,
                    (SELECT count(*) FROM outbox o WHERE o.r = routes.route_id AND o.in_flight = 0),
                    (SELECT count(*) FROM outbox o WHERE o.r = routes.route_id AND o.in_flight = 1),
                    (SELECT count(*) FROM baseline b WHERE b.r = routes.route_id AND b.digest IS NULL),
                    (SELECT count(*) FROM outbox o WHERE o.r = routes.route_id AND o.row_blob IS NULL)
             FROM routes ORDER BY route_id",
        )
        .map_err(map_sqlite_err)?;
    let routes = r_stmt
        .query_map([], |r| {
            let removal_limit = opt_i64_to_u64(r.get(7)?);
            let spent = i64_to_u64(r.get(11)?);
            let pending_rec = r.get::<_, i64>(22)? != 0;
            let active_rec = r.get::<_, i64>(23)? != 0;
            let max_delete_bps: Option<u16> = r
                .get::<_, Option<i64>>(9)?
                .and_then(|v| u16::try_from(v).ok());
            Ok(RouteStatus {
                route_id: r.get(0)?,
                table_id: r.get(1)?,
                name: r.get(2)?,
                binding_sig: r.get(3)?,
                binding_gen: r.get(4)?,
                target_lineage: r.get(5)?,
                lineage_restricted: r.get::<_, i64>(6)? != 0,
                removal_limit,
                max_deletes_per_pass: opt_i64_to_u64(r.get(8)?),
                max_delete_bps,
                issued: r.get(10)?,
                spent,
                copied_ms: opt_i64_to_u64(r.get(12)?),
                coverage_ms: opt_i64_to_u64(r.get(13)?),
                visible_ms: opt_i64_to_u64(r.get(14)?),
                visible_items: i64_to_u64(r.get(15)?),
                disputed_items: i64_to_u64(r.get(16)?),
                confirmed_drift_items: i64_to_u64(r.get(17)?),
                quarantined_count: i64_to_u64(r.get(18)?),
                skipped_absences: i64_to_u64(r.get(19)?),
                paused: r.get::<_, i64>(20)? != 0,
                held_reason: r.get(21)?,
                recover_active: pending_rec || active_rec,
                pending_recover_active: pending_rec,
                active_recover_active: active_rec,
                uncertain_active: r.get::<_, i64>(24)? != 0,
                readback_streak: u32::try_from(r.get::<_, i64>(25)?).unwrap_or(u32::MAX),
                waiting_keys: i64_to_u64(r.get(26)?),
                in_flight_keys: i64_to_u64(r.get(27)?),
                dirty_keys: i64_to_u64(r.get(28)?),
                pending_deletions: i64_to_u64(r.get(29)?),
                remaining_removal_allowance: removal_limit.map(|lim| lim.saturating_sub(spent)),
                estimated_convergence_ms: None,
            })
        })
        .map_err(map_sqlite_err)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(map_sqlite_err)?;

    let mut j_stmt = conn
        .prepare(
            "SELECT id, table_id, stage, drain_until, accepted_ms, visible_ms, disputed, excluded, exact_keys, routes_json
             FROM jobs ORDER BY accepted_ms, id",
        )
        .map_err(map_sqlite_err)?;
    let jobs = j_stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<i64>>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, Option<i64>>(5)?,
                r.get::<_, i64>(6)?,
                r.get::<_, i64>(7)?,
                r.get::<_, i64>(8)?,
                r.get::<_, String>(9)?,
            ))
        })
        .map_err(map_sqlite_err)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(map_sqlite_err)?
        .into_iter()
        .map(
            |(
                id,
                table_id,
                stage,
                drain_until,
                accepted,
                visible,
                disputed,
                excluded,
                exact,
                rjson,
            )| {
                let routes: Vec<String> = serde_json::from_str(&rjson)?;
                Ok(JobStatus {
                    id,
                    table_id,
                    stage: JobStage::parse(&stage, drain_until)?,
                    accepted_ms: i64_to_u64(accepted),
                    visible_ms: opt_i64_to_u64(visible),
                    disputed: disputed != 0,
                    excluded: i64_to_u64(excluded),
                    exact_keys: exact != 0,
                    routes,
                })
            },
        )
        .collect::<Result<Vec<_>>>()?;

    let healthy = routes.iter().all(|r| r.held_reason.is_none());
    Ok(StatusSnapshot {
        healthy,
        tables,
        routes,
        jobs,
    })
}

/// Typed operation sent to the dedicated blocking SQLite writer thread.
type StoreJob = Box<dyn FnOnce(&mut Store) + Send + 'static>;

enum StoreMsg {
    Job(StoreJob),
    Shutdown,
}

/// Async-friendly handle to a `Store` running on a dedicated OS thread so Tokio
/// workers never block on SQLite WAL fsyncs.
#[derive(Clone)]
pub struct StoreHandle {
    tx: mpsc::Sender<StoreMsg>,
}

/// Owns the writer thread lifetime alongside a cloneable `StoreHandle`.
pub struct StoreOwner {
    handle: Option<StoreHandle>,
    thread: Option<JoinHandle<()>>,
}

impl StoreOwner {
    pub fn spawn(store: Store) -> Result<Self> {
        let (tx, rx) = mpsc::channel::<StoreMsg>();
        let thread = std::thread::Builder::new()
            .name("zerocdc-store".into())
            .spawn(move || {
                let mut store = store;
                while let Ok(msg) = rx.recv() {
                    match msg {
                        StoreMsg::Job(job) => job(&mut store),
                        StoreMsg::Shutdown => break,
                    }
                }
            })
            .map_err(|e| Error::Store(format!("failed to spawn store writer thread: {e}")))?;
        Ok(Self {
            handle: Some(StoreHandle { tx }),
            thread: Some(thread),
        })
    }

    pub fn handle(&self) -> StoreHandle {
        match &self.handle {
            Some(h) => h.clone(),
            None => {
                let (tx, _) = mpsc::channel();
                StoreHandle { tx }
            }
        }
    }

    pub fn shutdown(mut self) {
        if let Some(h) = self.handle.take() {
            let _ = h.tx.send(StoreMsg::Shutdown);
        }
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for StoreOwner {
    fn drop(&mut self) {
        if let Some(h) = self.handle.take() {
            let _ = h.tx.send(StoreMsg::Shutdown);
        }
        if let Some(handle) = self.thread.take() {
            let _ = handle;
        }
    }
}

/// Owned shared-page admission input for sending across the `StoreHandle` writer channel.
pub struct OwnedSharedPage {
    pub table_id: i64,
    pub table_gen: Option<i64>,
    pub key_kind: KeyKind,
    pub snapshot_atomic_lookup: bool,
    pub routes: Vec<CompiledRoute>,
    pub observations: BTreeMap<Key, Option<Vec<crate::codec::Val>>>,
    pub quarantined: Vec<Key>,
    pub cursor: OwnedCursorUpdate,
    pub generation: Option<i64>,
}

/// Owned forced-page admission input for sending across the `StoreHandle` writer channel.
pub struct OwnedForcedPage {
    pub table_id: i64,
    pub table_gen: Option<i64>,
    pub key_kind: KeyKind,
    pub snapshot_atomic_lookup: bool,
    pub route: CompiledRoute,
    pub observations: BTreeMap<Key, Option<Vec<crate::codec::Val>>>,
    pub quarantined: Vec<Key>,
    pub sink_rows: Option<BTreeMap<Key, Row>>,
    pub pre_lookup_issued: Option<i64>,
    pub pre_lookup_busy: std::collections::BTreeSet<Key>,
}

impl StoreHandle {
    pub async fn call<T, F>(&self, f: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut Store) -> Result<T> + Send + 'static,
    {
        let (reply_tx, reply_rx) = oneshot::channel();
        let job: StoreJob = Box::new(move |store| {
            let res = f(store);
            let _ = reply_tx.send(res);
        });
        self.tx
            .send(StoreMsg::Job(job))
            .map_err(|_| Error::Store("store writer thread stopped".into()))?;
        reply_rx
            .await
            .map_err(|_| Error::Store("store writer dropped reply".into()))?
    }

    pub async fn status_snapshot(&self) -> Result<StatusSnapshot> {
        self.call(|s| s.status_snapshot()).await
    }

    pub async fn enroll_or_reconcile_config_with_meta(
        &self,
        cfg: Config,
        meta: EnrollMeta,
    ) -> Result<Enrollment> {
        self.call(move |s| ops::enroll_or_reconcile_config_with_meta(s, &cfg, &meta))
            .await
    }

    pub async fn enroll_or_reconcile_config(
        &self,
        cfg: Config,
        source_lineages: BTreeMap<String, String>,
        source_restricted: BTreeMap<String, bool>,
        target_lineages: BTreeMap<String, String>,
    ) -> Result<Enrollment> {
        self.call(move |s| {
            ops::enroll_or_reconcile_config(
                s,
                &cfg,
                &source_lineages,
                &source_restricted,
                &target_lineages,
            )
        })
        .await
    }

    pub async fn commit_empty_hold(
        &self,
        table_id: i64,
        routes: Vec<CompiledRoute>,
        reason: String,
    ) -> Result<()> {
        self.call(move |s| ops::commit_empty_hold_for_routes(s, table_id, &routes, &reason))
            .await
    }

    pub async fn prepare_batch(
        &self,
        route: CompiledRoute,
        key_kind: KeyKind,
        page_rows: usize,
    ) -> Result<Option<PreparedBatch>> {
        self.call(move |s| ops::prepare_batch(s, &route, key_kind, page_rows))
            .await
    }

    pub async fn commit_batch_outcome(
        &self,
        route: CompiledRoute,
        batch: PreparedBatch,
        outcome: ops::BatchOutcome,
        now_ms_val: u64,
    ) -> Result<CommitBatchInfo> {
        self.call(move |s| ops::commit_batch_outcome(s, &route, &batch, &outcome, now_ms_val))
            .await
    }

    pub async fn admit_shared_page(&self, page: OwnedSharedPage) -> Result<AdmitSummary> {
        let OwnedSharedPage {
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
        self.call(move |s| {
            let cu = match &cursor {
                OwnedCursorUpdate::None => CursorUpdate::None,
                OwnedCursorUpdate::Advance { cursor, end } => CursorUpdate::Advance {
                    cursor,
                    end: end.as_ref(),
                },
                OwnedCursorUpdate::Complete { generation } => CursorUpdate::Complete {
                    generation: *generation,
                },
            };
            ops::admit_shared_page(
                s,
                ops::SharedPage {
                    table_id,
                    table_gen,
                    key_kind,
                    snapshot_atomic_lookup,
                    routes: &routes,
                    observations: &observations,
                    quarantined: &quarantined,
                    cursor: cu,
                    generation,
                },
            )
        })
        .await
    }

    pub async fn admit_forced_page_ext(&self, page: OwnedForcedPage) -> Result<AdmitSummary> {
        self.call(move |s| {
            ops::admit_forced_page_ext(
                s,
                ops::ForcedPage {
                    table_id: page.table_id,
                    table_gen: page.table_gen,
                    key_kind: page.key_kind,
                    snapshot_atomic_lookup: page.snapshot_atomic_lookup,
                    route: &page.route,
                    observations: &page.observations,
                    quarantined: &page.quarantined,
                    sink_rows: page.sink_rows.as_ref(),
                    pre_lookup_issued: page.pre_lookup_issued,
                    pre_lookup_busy: &page.pre_lookup_busy,
                },
            )
        })
        .await
    }

    pub async fn admit_forced_page(
        &self,
        table_id: i64,
        table_gen: Option<i64>,
        key_kind: KeyKind,
        route: CompiledRoute,
        observations: BTreeMap<Key, Option<Vec<crate::codec::Val>>>,
    ) -> Result<AdmitSummary> {
        self.call(move |s| {
            ops::admit_forced_page(s, table_id, table_gen, key_kind, &route, &observations)
        })
        .await
    }

    pub async fn start_pass(&self, table_id: i64, end_key: Option<Key>) -> Result<i64> {
        self.call(move |s| ops::start_pass(s, table_id, end_key.as_ref()))
            .await
    }

    pub async fn load_table_cursor(&self, table_id: i64, key_kind: KeyKind) -> Result<TableCursor> {
        self.call(move |s| ops::load_table_cursor(s, table_id, key_kind))
            .await
    }

    pub async fn clear_empty_hold(&self, table_id: i64) -> Result<()> {
        self.call(move |s| ops::clear_empty_hold(s, table_id)).await
    }

    pub async fn start_route_recover(
        &self,
        route_id: i64,
        key_kind: KeyKind,
    ) -> Result<Option<Scope>> {
        self.call(move |s| ops::start_route_recover(s, route_id, key_kind))
            .await
    }

    pub async fn finish_route_recover(
        &self,
        route_id: i64,
        full_pass: bool,
        now_ms_val: u64,
    ) -> Result<bool> {
        self.call(move |s| ops::finish_route_recover(s, route_id, full_pass, now_ms_val))
            .await
    }

    pub async fn clear_recover_span(&self, route_id: i64) -> Result<()> {
        self.call(move |s| ops::clear_recover_span(s, route_id))
            .await
    }

    pub async fn finish_full_recover(&self, route_id: i64, now_ms_val: u64) -> Result<()> {
        self.call(move |s| ops::finish_full_recover(s, route_id, now_ms_val))
            .await
    }

    pub async fn set_route_held(&self, route_id: i64, reason: String) -> Result<()> {
        self.call(move |s| ops::set_route_held(s, route_id, &reason))
            .await
    }

    pub async fn evaluate_all_awaiting_jobs(&self, now_ms_val: u64) -> Result<()> {
        self.call(move |s| ops::evaluate_all_awaiting_jobs(s, now_ms_val))
            .await
    }

    pub async fn set_paused(
        &self,
        table_name: Option<String>,
        route_name: Option<String>,
        all: bool,
        paused: bool,
    ) -> Result<usize> {
        self.call(move |s| {
            ops::set_paused(s, table_name.as_deref(), route_name.as_deref(), all, paused)
        })
        .await
    }

    pub async fn load_inactive_route_ids(
        &self,
        table_id: i64,
    ) -> Result<std::collections::BTreeSet<i64>> {
        self.call(move |s| ops::load_inactive_route_ids(s, table_id))
            .await
    }

    pub async fn count_route_baseline(&self, route_id: i64) -> Result<u64> {
        self.call(move |s| ops::count_route_baseline(s, route_id))
            .await
    }

    pub async fn load_route_pass_deleted(&self, route_id: i64) -> Result<u64> {
        self.call(move |s| ops::load_route_pass_deleted(s, route_id))
            .await
    }

    pub async fn load_route_cbw_snapshot(
        &self,
        route_id: i64,
        keys: Vec<Key>,
    ) -> Result<(i64, std::collections::BTreeSet<Key>)> {
        self.call(move |s| ops::load_route_cbw_snapshot(s, route_id, &keys))
            .await
    }

    pub async fn lookup_baseline_digests(
        &self,
        route_id: i64,
        keys: Vec<Key>,
    ) -> Result<BTreeMap<Key, Option<Vec<u8>>>> {
        self.call(move |s| ops::lookup_baseline_digests(s, route_id, &keys))
            .await
    }

    pub async fn validate_recover_preconditions(
        &self,
        route_name: String,
        allow_empty: bool,
        renew_allowance: bool,
    ) -> Result<()> {
        self.call(move |s| {
            ops::validate_recover_preconditions(s, &route_name, allow_empty, renew_allowance)
        })
        .await
    }

    pub async fn load_waiting_meta(&self, route_id: i64) -> Result<WaitingMeta> {
        self.call(move |s| ops::load_waiting_meta(s, route_id))
            .await
    }

    pub async fn load_recover_span(
        &self,
        route_id: i64,
        key_kind: KeyKind,
    ) -> Result<Option<Scope>> {
        self.call(move |s| ops::load_recover_span(s, route_id, key_kind))
            .await
    }

    pub async fn drop_route(&self, route_name: String) -> Result<()> {
        self.call(move |s| ops::drop_route(s, &route_name)).await
    }

    pub async fn recover_route(
        &self,
        route_name: String,
        allow_empty: bool,
        renew_allowance: bool,
    ) -> Result<()> {
        self.call(move |s| ops::recover_route(s, &route_name, allow_empty, renew_allowance))
            .await
    }

    pub async fn mark_crashed_in_flight_uncertain(&self, cfg: Config) -> Result<()> {
        self.call(move |s| ops::mark_crashed_in_flight_uncertain(s, &cfg))
            .await
    }

    pub async fn accept_job(
        &self,
        table_id: i64,
        req: crate::Request,
        max_jobs: usize,
    ) -> Result<bool> {
        self.call(move |s| ops::accept_job(s, table_id, &req, max_jobs))
            .await
    }

    pub async fn has_pending_jobs(&self, table_id: i64) -> Result<bool> {
        self.call(move |s| ops::has_pending_jobs(s, table_id)).await
    }

    pub async fn transition_job(&self, job_id: String, next: JobStage) -> Result<()> {
        self.call(move |s| ops::transition_job(s, &job_id, &next))
            .await
    }

    pub async fn load_pending_jobs(&self, table_id: i64) -> Result<Vec<JobRecord>> {
        self.call(move |s| ops::load_pending_jobs(s, table_id))
            .await
    }

    pub async fn init_job_route_scan(
        &self,
        job_id: String,
        route_name: String,
        binding_gen: i64,
    ) -> Result<Option<RouteJobState>> {
        self.call(move |s| ops::init_job_route_scan(s, &job_id, &route_name, binding_gen))
            .await
    }

    pub async fn update_job_route_progress(&self, prog: RouteScanProgress) -> Result<()> {
        self.call(move |s| ops::update_job_route_progress(s, &prog))
            .await
    }

    pub async fn mark_job_route_failed(
        &self,
        job_id: String,
        route_name: String,
        now_ms_val: u64,
    ) -> Result<()> {
        self.call(move |s| ops::mark_job_route_failed(s, &job_id, &route_name, now_ms_val))
            .await
    }

    pub async fn finish_job_scanning(&self, job_id: String, now_ms_val: u64) -> Result<()> {
        self.call(move |s| ops::finish_job_scanning(s, &job_id, now_ms_val))
            .await
    }

    pub async fn max_baseline_key(&self, table_id: i64, key_kind: KeyKind) -> Result<Option<Key>> {
        self.call(move |s| ops::max_baseline_key(s, table_id, key_kind))
            .await
    }

    pub async fn max_route_baseline_key(
        &self,
        route_id: i64,
        key_kind: KeyKind,
        after: Option<Key>,
        high: Option<Key>,
    ) -> Result<Option<Key>> {
        self.call(move |s| {
            ops::max_route_baseline_key(s, route_id, key_kind, after.as_ref(), high.as_ref())
        })
        .await
    }

    pub async fn max_route_dirty_key(
        &self,
        route_id: i64,
        key_kind: KeyKind,
        after: Option<Key>,
        high: Option<Key>,
    ) -> Result<Option<Key>> {
        self.call(move |s| {
            ops::max_route_dirty_key(s, route_id, key_kind, after.as_ref(), high.as_ref())
        })
        .await
    }

    pub async fn list_baseline_keys(
        &self,
        table_id: i64,
        key_kind: KeyKind,
        after: Option<Key>,
        high: Option<Key>,
        limit: usize,
    ) -> Result<Vec<Key>> {
        self.call(move |s| {
            ops::list_baseline_keys(s, table_id, key_kind, after.as_ref(), high.as_ref(), limit)
        })
        .await
    }

    pub async fn list_route_baseline_keys(
        &self,
        route_id: i64,
        key_kind: KeyKind,
        after: Option<Key>,
        high: Option<Key>,
        limit: usize,
    ) -> Result<Vec<Key>> {
        self.call(move |s| {
            ops::list_route_baseline_keys(
                s,
                route_id,
                key_kind,
                after.as_ref(),
                high.as_ref(),
                limit,
            )
        })
        .await
    }

    pub async fn list_dirty_keys(
        &self,
        route_id: i64,
        key_kind: KeyKind,
        after: Option<Key>,
        high: Option<Key>,
        limit: usize,
    ) -> Result<Vec<Key>> {
        self.call(move |s| {
            ops::list_dirty_keys(s, route_id, key_kind, after.as_ref(), high.as_ref(), limit)
        })
        .await
    }
}

pub(crate) struct RouteBindingRow {
    pub route_id: i64,
    pub table_id: i64,
    pub binding_sig: String,
    pub binding_gen: i64,
    pub target_lineage: String,
}

pub(crate) fn find_route_row_by_name(
    tx: &Transaction<'_>,
    name: &str,
) -> Result<Option<RouteBindingRow>> {
    tx.query_row(
        "SELECT route_id, table_id, binding_sig, binding_gen, target_lineage
         FROM routes WHERE name = ?1",
        params![name],
        |r| {
            Ok(RouteBindingRow {
                route_id: r.get(0)?,
                table_id: r.get(1)?,
                binding_sig: r.get(2)?,
                binding_gen: r.get(3)?,
                target_lineage: r.get(4)?,
            })
        },
    )
    .optional()
    .map_err(map_sqlite_err)
}
