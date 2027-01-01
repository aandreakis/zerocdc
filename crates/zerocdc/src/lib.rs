#![forbid(unsafe_code)]
//! ZeroCDC: reconcile committed projections with no source-log access.

#[cfg(feature = "bench-clocks")]
pub mod bench_clocks;
pub mod binding;
pub mod codec;
pub mod config;
pub mod control;
pub mod http;
pub mod observe;
pub mod runtime;
pub mod sql;
pub mod store;
pub mod tls;
pub mod worker;

use async_trait::async_trait;
use codec::{Key, Row};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub use codec::{CompiledRoute, CompiledTable, Field, KeyKind, Val};
pub use config::{Config, Deletes, Engine, Hub, Readback, Route, Sink, SourceConfig, Table};

pub type Result<T> = std::result::Result<T, Error>;

/// Typed failure dispositions aligned with `docs/abstract-model.md`.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("configuration: {0}")]
    Config(String),
    #[error("local state: {0}")]
    Store(String),
    #[error("unavailable: {msg}")]
    Unavailable {
        msg: String,
        retry_after_ms: Option<u64>,
    },
    #[error("quarantined key {key}: {reason}")]
    Quarantined { key: Key, reason: String },
    #[error("denied: {0}")]
    Denied(String),
    #[error("capacity: {0}")]
    Capacity(String),
    #[error("capacity: page cannot be admitted within max_store_mb")]
    PageFull,
    #[error("held: {0}")]
    Hold(String),
    #[error("{0}")]
    BeforeEffect(Box<Error>),
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::Store(e.to_string())
    }
}

impl From<rusqlite::Error> for Error {
    fn from(e: rusqlite::Error) -> Self {
        Self::Store(e.to_string())
    }
}

impl From<serde_json::Error> for Error {
    fn from(e: serde_json::Error) -> Self {
        Self::Store(e.to_string())
    }
}

impl Error {
    pub fn before_effect(error: Self) -> Self {
        match error {
            Self::BeforeEffect(inner) => Self::BeforeEffect(inner),
            other => Self::BeforeEffect(Box::new(other)),
        }
    }

    pub fn is_before_effect(&self) -> bool {
        matches!(self, Self::BeforeEffect(_))
    }

    pub fn unwrap_before_effect(self) -> (bool, Self) {
        match self {
            Self::BeforeEffect(inner) => (true, *inner),
            other => (false, other),
        }
    }

    pub fn retry_after_ms(&self) -> Option<u64> {
        match self {
            Self::Unavailable { retry_after_ms, .. } => *retry_after_ms,
            Self::BeforeEffect(inner) => inner.retry_after_ms(),
            _ => None,
        }
    }

    pub fn code(&self) -> &'static str {
        match self {
            Self::Config(_) => "invalid_config",
            Self::Store(_) => "local_state",
            Self::Unavailable { .. } => "unavailable",
            Self::Quarantined { .. } => "quarantined",
            Self::Denied(_) => "scope_denied",
            Self::Capacity(_) | Self::PageFull => "capacity",
            Self::Hold(_) => "held",
            Self::BeforeEffect(inner) => inner.code(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Change {
    pub key: Key,
    pub ord: i64,
    pub row: Option<Row>,
}

fn default_true() -> bool {
    true
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub rows: BTreeMap<Key, Row>,
    /// Whole-table existence at the same visibility point as the selected keys.
    pub nonempty: bool,
    /// Keys whose source value was unrepresentable and isolated per key during lookup.
    pub quarantined: Vec<Key>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApplyOutcome {
    Confirmed,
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

/// Source page result separating live rows from per-key quarantined rows.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PageBatch {
    pub rows: Vec<Row>,
    pub quarantined: Vec<(Key, String)>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceIdentity {
    pub lineage: String,
    #[serde(default)]
    pub schema_hash: Option<String>,
    #[serde(default)]
    pub lineage_restricted: bool,
    #[serde(default = "default_true")]
    pub snapshot_atomic_lookup: bool,
    #[serde(default)]
    pub col_formats: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetIdentity {
    pub lineage: String,
    pub schema_hash: String,
    #[serde(default)]
    pub lineage_restricted: bool,
    #[serde(default)]
    pub peak_version: Option<i64>,
    #[serde(default)]
    pub col_formats: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint_id: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableStats {
    pub est_rows: Option<u64>,
    pub rel_bytes: Option<u64>,
}

/// Ordered inclusive key scope; `None` denotes an unbounded side.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Scope {
    pub low: Option<Key>,
    pub high: Option<Key>,
}

impl Scope {
    pub fn all() -> Self {
        Self {
            low: None,
            high: None,
        }
    }

    pub fn is_all(&self) -> bool {
        self.low.is_none() && self.high.is_none()
    }

    pub fn key(k: Key) -> Self {
        Self {
            low: Some(k.clone()),
            high: Some(k),
        }
    }

    pub fn range(low: Key, high: Key) -> Self {
        Self {
            low: Some(low),
            high: Some(high),
        }
    }

    pub fn contains(&self, k: &Key) -> bool {
        self.low.as_ref().is_none_or(|lo| k >= lo) && self.high.as_ref().is_none_or(|hi| k <= hi)
    }

    pub fn merge_key(&mut self, k: &Key) {
        if self.is_all() {
            return;
        }
        match &mut self.low {
            Some(lo) if k < lo => *lo = k.clone(),
            _ => {}
        }
        match &mut self.high {
            Some(hi) if k > hi => *hi = k.clone(),
            _ => {}
        }
    }

    pub fn merge_scope(&mut self, other: &Self) {
        if other.is_all() {
            *self = Self::all();
            return;
        }
        if self.is_all() {
            return;
        }
        match (&mut self.low, &other.low) {
            (Some(a), Some(b)) if b < a => *a = b.clone(),
            (_, None) => self.low = None,
            _ => {}
        }
        match (&mut self.high, &other.high) {
            (Some(a), Some(b)) if b > a => *a = b.clone(),
            (_, None) => self.high = None,
            _ => {}
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    pub id: String,
    pub table: String,
    pub routes: BTreeSet<String>,
    pub scope: Scope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exact_keys: Option<Vec<Key>>,
}

impl Request {
    /// Canonicalize `exact_keys` into strictly sorted, deduplicated order so
    /// persistence, chunking, admission, and backpressure resume agree identically.
    pub fn canonicalize(&mut self) {
        if let Some(keys) = &mut self.exact_keys {
            keys.sort();
            keys.dedup();
        }
    }

    pub fn canonicalized(&self) -> Self {
        let mut out = self.clone();
        out.canonicalize();
        out
    }

    pub fn validate(&self, cfg: &Config) -> Result<()> {
        if self.id.is_empty() || self.id.len() > 127 {
            return Err(Error::Denied("invalid request id".into()));
        }
        let table = cfg
            .tables
            .iter()
            .find(|t| t.name == self.table)
            .ok_or_else(|| Error::Denied("unknown table".into()))?;
        if self.routes.is_empty()
            || !self
                .routes
                .iter()
                .all(|rid| table.routes.iter().any(|r| &r.id == rid))
        {
            return Err(Error::Denied("invalid route selection".into()));
        }
        if let Some(keys) = &self.exact_keys
            && (keys.is_empty() || keys.iter().any(|k| k.kind() != table.key_kind))
        {
            return Err(Error::Denied("invalid exact_keys selection".into()));
        }
        if let (Some(lo), Some(hi)) = (&self.scope.low, &self.scope.high)
            && (lo.kind() != table.key_kind || hi.kind() != table.key_kind || lo > hi)
        {
            return Err(Error::Denied("invalid request scope".into()));
        }
        if self
            .scope
            .low
            .as_ref()
            .is_some_and(|k| k.kind() != table.key_kind)
            || self
                .scope
                .high
                .as_ref()
                .is_some_and(|k| k.kind() != table.key_kind)
        {
            return Err(Error::Denied("scope key kind does not match table".into()));
        }
        Ok(())
    }
}

/// Authoritative primary source adapter contract.
/// All cursors use strict exclusive continuation: `key > after AND key <= high`.
#[async_trait]
pub trait Source: Send {
    async fn qualify(&mut self) -> Result<SourceIdentity>;
    async fn upper(&mut self, after: Option<&Key>, high: Option<&Key>) -> Result<Option<Key>>;
    async fn page(
        &mut self,
        after: Option<&Key>,
        high: Option<&Key>,
        limit: usize,
    ) -> Result<Vec<Row>>;
    async fn page_batch(
        &mut self,
        after: Option<&Key>,
        high: Option<&Key>,
        limit: usize,
    ) -> Result<PageBatch> {
        Ok(PageBatch {
            rows: self.page(after, high, limit).await?,
            quarantined: Vec::new(),
        })
    }
    async fn lookup(&mut self, keys: &[Key]) -> Result<Snapshot>;
    async fn table_stats(&mut self) -> Result<TableStats> {
        Ok(TableStats::default())
    }
}

/// Destination sink adapter contract.
#[async_trait]
pub trait Target: Send {
    async fn qualify(&mut self) -> Result<TargetIdentity>;
    /// Read-only qualification used by `audit` (requiring only `SELECT`-level privileges).
    async fn qualify_readonly(&mut self) -> Result<TargetIdentity> {
        self.qualify().await
    }
    async fn keys(
        &mut self,
        after: Option<&Key>,
        high: Option<&Key>,
        limit: usize,
        first_page: bool,
    ) -> Result<Vec<Key>>;
    /// Read actual consumer-reader rows for the requested keys (for compare-before-write Refresh and `audit`).
    async fn lookup(&mut self, keys: &[Key]) -> Result<BTreeMap<Key, Row>>;
    /// Like `lookup`, also returning existing destination keys whose row/doc failed decoding.
    async fn lookup_with_corrupted(
        &mut self,
        keys: &[Key],
    ) -> Result<(BTreeMap<Key, Row>, BTreeSet<Key>)> {
        Ok((self.lookup(keys).await?, BTreeSet::new()))
    }
    async fn apply(&mut self, changes: &[Change], verify_readback: bool) -> Result<ApplyOutcome>;
}

/// Read-only 3-way drift audit result for one route.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteAuditReport {
    pub route: String,
    pub checked: u64,
    pub matched: u64,
    pub mismatched: u64,
    pub missing_at_sink: u64,
    pub extra_at_sink: u64,
    #[serde(default)]
    pub baseline_diverged: u64,
    pub quarantined: u64,
    pub sample_keys: Vec<Key>,
    pub predicted_deletes: u64,
    pub exceeds_blast_radius: bool,
}

/// Read-only 3-way drift audit result for one table.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditReport {
    pub table: String,
    pub routes: Vec<RouteAuditReport>,
}

#[cfg(test)]
mod tests;
