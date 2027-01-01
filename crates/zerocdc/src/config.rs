//! Orthogonal ZeroCDC configuration and independent per-`(table, route)` binding signatures.

use crate::codec::{Field, KeyKind};
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Deletes {
    #[default]
    Preserve,
    Mirror,
}

impl Deletes {
    pub fn tag(self) -> &'static str {
        match self {
            Self::Preserve => "preserve",
            Self::Mirror => "mirror",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Readback {
    #[default]
    OnRefresh,
    Always,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Engine {
    Postgres,
    Mysql,
    Etcd,
    Http,
}

impl Engine {
    pub fn tag(self) -> &'static str {
        match self {
            Self::Postgres => "postgres",
            Self::Mysql => "mysql",
            Self::Etcd => "etcd",
            Self::Http => "http",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Sink {
    Postgres,
    Opensearch,
    Clickhouse,
}

impl Sink {
    pub fn tag(self) -> &'static str {
        match self {
            Self::Postgres => "postgres",
            Self::Opensearch => "opensearch",
            Self::Clickhouse => "clickhouse",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceConfig {
    #[serde(rename = "type")]
    pub kind: Engine,
    pub url_env: String,
    #[serde(default)]
    pub allow_replica: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_cert: Option<PathBuf>,
    #[serde(default)]
    pub allow_insecure: bool,
}

fn default_key() -> String {
    "id".into()
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Table {
    pub name: String,
    #[serde(default = "default_key")]
    pub key: String,
    #[serde(default)]
    pub key_kind: KeyKind,
    pub columns: BTreeMap<String, Field>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_calls_per_second: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_per_second: Option<u64>,
    pub routes: Vec<Route>,
}

impl Table {
    pub fn effective_read_calls_per_second(&self, hub: &Hub) -> u32 {
        self.read_calls_per_second
            .unwrap_or(hub.read_calls_per_second)
    }

    pub fn effective_bytes_per_second(&self, hub: &Hub) -> u64 {
        self.bytes_per_second.unwrap_or(hub.bytes_per_second)
    }
}

pub const DEFAULT_PENDING_KEYS: usize = 2048;
pub const DEFAULT_READBACK_HOLD_AFTER: u32 = 3;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Route {
    pub id: String,
    pub sink: Sink,
    pub url_env: String,
    pub target: String,
    #[serde(default)]
    pub deletes: Deletes,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub removal_limit: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_deletes_per_pass: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_delete_bps: Option<u16>,
    #[serde(default)]
    pub allow_empty: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub columns: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_keys: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flush_every_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub force_refresh_every: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readback: Option<Readback>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readback_hold_after: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_cert: Option<PathBuf>,
    #[serde(default)]
    pub allow_insecure: bool,
}

impl Route {
    pub fn is_mirror(&self) -> bool {
        self.deletes == Deletes::Mirror
    }

    pub fn effective_pending_keys(&self) -> usize {
        self.pending_keys.unwrap_or(DEFAULT_PENDING_KEYS)
    }

    pub fn effective_flush_every_ms(&self) -> u64 {
        self.flush_every_ms.unwrap_or(0)
    }

    pub fn effective_readback(&self) -> Readback {
        self.readback.unwrap_or(Readback::OnRefresh)
    }

    pub fn effective_readback_hold_after(&self) -> u32 {
        self.readback_hold_after
            .unwrap_or(DEFAULT_READBACK_HOLD_AFTER)
    }

    pub fn effective_columns(&self, table: &Table) -> BTreeMap<String, Field> {
        match &self.columns {
            None => table.columns.clone(),
            Some(selected) => {
                let wanted: BTreeSet<&str> = selected.iter().map(String::as_str).collect();
                table
                    .columns
                    .iter()
                    .filter(|(name, _)| wanted.contains(name.as_str()))
                    .map(|(name, &field)| (name.clone(), field))
                    .collect()
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Hub {
    pub state_dir: PathBuf,
    pub page_rows: usize,
    pub max_store_mb: u64,
    pub max_jobs: usize,
    pub read_calls_per_second: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hint_read_calls_per_second: Option<u32>,
    pub bytes_per_second: u64,
    pub timeout_ms: u64,
    pub interval_ms: u64,
}

impl Default for Hub {
    fn default() -> Self {
        Self {
            state_dir: PathBuf::from("zerocdc-state"),
            page_rows: 256,
            max_store_mb: 512,
            max_jobs: 64,
            read_calls_per_second: 10,
            hint_read_calls_per_second: None,
            bytes_per_second: 8_000_000,
            timeout_ms: 10_000,
            interval_ms: 60_000,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub source: SourceConfig,
    #[serde(default)]
    pub hub: Hub,
    pub tables: Vec<Table>,
}

pub fn sql_identifier(s: &str) -> bool {
    !s.is_empty() && s.len() <= 63 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

pub fn qualified_sql_name(s: &str) -> bool {
    let Some((schema, table)) = s.split_once('.') else {
        return false;
    };
    !table.contains('.') && sql_identifier(schema) && sql_identifier(table)
}

/// OpenSearch concrete index name: lowercase alphanumeric start, `[a-z0-9_-]*`.
pub fn opensearch_index_name(s: &str) -> bool {
    let mut bytes = s.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    s.len() <= 255
        && (first.is_ascii_lowercase() || first.is_ascii_digit())
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

pub fn route_id_valid(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 127
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

pub fn env_name_valid(s: &str) -> bool {
    let mut bytes = s.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// Parse durations like `"500ms"`, `"30s"`, `"15m"`, `"1h"`, `"7d"` into milliseconds.
pub fn parse_duration_ms(spec: &str) -> Result<u64> {
    let trimmed = spec.trim();
    let (digits, mul) = if let Some(n) = trimmed.strip_suffix("ms") {
        (n, 1u64)
    } else if let Some(n) = trimmed.strip_suffix('s') {
        (n, 1000u64)
    } else if let Some(n) = trimmed.strip_suffix('m') {
        (n, 60_000u64)
    } else if let Some(n) = trimmed.strip_suffix('h') {
        (n, 3_600_000u64)
    } else if let Some(n) = trimmed.strip_suffix('d') {
        (n, 86_400_000u64)
    } else {
        return Err(Error::Config(format!(
            "invalid duration {spec:?}: expected ms, s, m, h, or d suffix"
        )));
    };
    let count = digits
        .parse::<u64>()
        .ok()
        .filter(|&v| v > 0)
        .ok_or_else(|| Error::Config(format!("invalid duration {spec:?}")))?;
    count
        .checked_mul(mul)
        .ok_or_else(|| Error::Config(format!("duration overflow {spec:?}")))
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)?;
        let cfg: Self = serde_yaml_ng::from_str(&text)
            .map_err(|e| Error::Config(format!("invalid YAML configuration: {e}")))?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<()> {
        if !env_name_valid(&self.source.url_env) {
            return Err(Error::Config("invalid source.url_env".into()));
        }
        let h = &self.hub;
        if !(1..=4096).contains(&h.page_rows) {
            return Err(Error::Config("hub.page_rows must be in 1..=4096".into()));
        }
        if h.max_store_mb < 1 {
            return Err(Error::Config("hub.max_store_mb must be >= 1".into()));
        }
        if !(1..=10_000).contains(&h.max_jobs) {
            return Err(Error::Config("hub.max_jobs must be in 1..=10000".into()));
        }
        if !(1..=10_000).contains(&h.read_calls_per_second) {
            return Err(Error::Config(
                "hub.read_calls_per_second must be in 1..=10000".into(),
            ));
        }
        if let Some(rate) = h.hint_read_calls_per_second
            && !(1..=10_000).contains(&rate)
        {
            return Err(Error::Config(
                "hub.hint_read_calls_per_second must be in 1..=10000".into(),
            ));
        }
        if h.bytes_per_second == 0 {
            return Err(Error::Config("hub.bytes_per_second must be > 0".into()));
        }
        if h.timeout_ms == 0 || h.interval_ms == 0 {
            return Err(Error::Config(
                "hub.timeout_ms and hub.interval_ms must be > 0".into(),
            ));
        }
        if self.tables.is_empty() {
            return Err(Error::Config("at least one table is required".into()));
        }
        let mut table_names = BTreeSet::new();
        let mut route_ids = BTreeSet::new();
        for table in &self.tables {
            if !table_names.insert(table.name.as_str()) {
                return Err(Error::Config(format!("duplicate table {:?}", table.name)));
            }
            validate_table_name(self.source.kind, &table.name)?;
            if !sql_identifier(&table.key) {
                return Err(Error::Config(format!(
                    "table {:?}: invalid key column {:?}",
                    table.name, table.key
                )));
            }
            if table.columns.is_empty()
                || table.columns.contains_key(&table.key)
                || !table.columns.keys().all(|k| sql_identifier(k))
            {
                return Err(Error::Config(format!(
                    "table {:?}: columns must be non-empty valid identifiers excluding key",
                    table.name
                )));
            }
            if let Some(rate) = table.read_calls_per_second
                && !(1..=10_000).contains(&rate)
            {
                return Err(Error::Config(format!(
                    "table {:?}: read_calls_per_second must be in 1..=10000",
                    table.name
                )));
            }
            if table.bytes_per_second == Some(0) {
                return Err(Error::Config(format!(
                    "table {:?}: bytes_per_second must be > 0",
                    table.name
                )));
            }
            if table.routes.is_empty() {
                return Err(Error::Config(format!(
                    "table {:?}: at least one route is required",
                    table.name
                )));
            }
            for route in &table.routes {
                if !route_id_valid(&route.id) || !route_ids.insert(route.id.as_str()) {
                    return Err(Error::Config(format!(
                        "invalid or duplicate route id {:?}",
                        route.id
                    )));
                }
                validate_route(table, route)?;
            }
        }
        Ok(())
    }
}

fn validate_table_name(engine: Engine, name: &str) -> Result<()> {
    match engine {
        Engine::Postgres | Engine::Mysql => {
            if !qualified_sql_name(name) {
                return Err(Error::Config(format!(
                    "SQL table {name:?} must be schema.table"
                )));
            }
        }
        Engine::Etcd | Engine::Http => {
            if name.is_empty()
                || name.len() > 127
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b == b'.')
            {
                return Err(Error::Config(format!("invalid source table name {name:?}")));
            }
        }
    }
    Ok(())
}

fn validate_route(table: &Table, route: &Route) -> Result<()> {
    if !env_name_valid(&route.url_env) {
        return Err(Error::Config(format!(
            "route {:?}: invalid url_env",
            route.id
        )));
    }
    match route.sink {
        Sink::Postgres | Sink::Clickhouse => {
            if !qualified_sql_name(&route.target) {
                return Err(Error::Config(format!(
                    "route {:?}: target {:?} must be schema.table",
                    route.id, route.target
                )));
            }
        }
        Sink::Opensearch => {
            if !opensearch_index_name(&route.target) {
                return Err(Error::Config(format!(
                    "route {:?}: invalid OpenSearch index name {:?}",
                    route.id, route.target
                )));
            }
        }
    }
    if let Some(0) = route.removal_limit {
        return Err(Error::Config(format!(
            "route {:?}: removal_limit must be > 0",
            route.id
        )));
    }
    if let Some(0) = route.max_deletes_per_pass {
        return Err(Error::Config(format!(
            "route {:?}: max_deletes_per_pass must be > 0",
            route.id
        )));
    }
    if let Some(bps) = route.max_delete_bps
        && !(1..=10_000).contains(&bps)
    {
        return Err(Error::Config(format!(
            "route {:?}: max_delete_bps must be in 1..=10000",
            route.id
        )));
    }
    match route.deletes {
        Deletes::Mirror => {
            if route.removal_limit.is_none()
                && route.max_deletes_per_pass.is_none()
                && route.max_delete_bps.is_none()
            {
                return Err(Error::Config(format!(
                    "route {:?}: mirror deletes require removal_limit, max_deletes_per_pass, or max_delete_bps",
                    route.id
                )));
            }
        }
        Deletes::Preserve => {
            if route.removal_limit.is_some()
                || route.max_deletes_per_pass.is_some()
                || route.max_delete_bps.is_some()
            {
                return Err(Error::Config(format!(
                    "route {:?}: removal_limit, max_deletes_per_pass, and max_delete_bps apply only when deletes is mirror",
                    route.id
                )));
            }
        }
    }
    if route.allow_empty && route.deletes != Deletes::Mirror {
        return Err(Error::Config(format!(
            "route {:?}: allow_empty requires mirror deletes",
            route.id
        )));
    }
    if let Some(cols) = &route.columns {
        let mut seen = BTreeSet::new();
        if cols.is_empty()
            || cols
                .iter()
                .any(|c| !table.columns.contains_key(c) || !seen.insert(c.as_str()))
        {
            return Err(Error::Config(format!(
                "route {:?}: columns must be a non-empty unique subset of table columns",
                route.id
            )));
        }
    }
    if route.pending_keys == Some(0) {
        return Err(Error::Config(format!(
            "route {:?}: pending_keys must be > 0",
            route.id
        )));
    }
    if let Some(spec) = &route.force_refresh_every {
        parse_duration_ms(spec)?;
    }
    if let Some(n) = route.readback_hold_after
        && !(1..=100).contains(&n)
    {
        return Err(Error::Config(format!(
            "route {:?}: readback_hold_after must be in 1..=100",
            route.id
        )));
    }
    Ok(())
}

/// Independent per-table binding signature (excludes pacing/timers/sibling routes).
pub fn table_binding_sig(
    source: &SourceConfig,
    table: &Table,
    source_lineage: &str,
) -> Result<String> {
    let mut hasher = Sha256::new();
    let cols: Vec<(&str, &str)> = table
        .columns
        .iter()
        .map(|(k, v)| (k.as_str(), v.tag()))
        .collect();
    let payload = serde_json::to_vec(&(
        "v2-table",
        source.kind.tag(),
        source_lineage,
        &table.name,
        &table.key,
        table.key_kind.tag(),
        cols,
    ))?;
    hasher.update(&payload);
    Ok(hex::encode(hasher.finalize()))
}

/// Independent per-route binding signature with sorted projection columns.
/// Excludes timers, pacing, `removal_limit`, `pending_keys`, and `readback_hold_after`.
pub fn route_binding_sig(
    table: &Table,
    route: &Route,
    source_lineage: &str,
    target_lineage: &str,
) -> Result<String> {
    let mut hasher = Sha256::new();
    let effective = route.effective_columns(table);
    let cols: Vec<(&str, &str)> = effective
        .iter()
        .map(|(k, v)| (k.as_str(), v.tag()))
        .collect();
    let payload = serde_json::to_vec(&(
        "v2-route",
        source_lineage,
        target_lineage,
        &table.name,
        &table.key,
        table.key_kind.tag(),
        route.sink.tag(),
        &route.target,
        route.deletes.tag(),
        cols,
    ))?;
    hasher.update(&payload);
    Ok(hex::encode(hasher.finalize()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample_cfg(routes: serde_json::Value) -> Result<Config> {
        let cfg: Config = serde_json::from_value(json!({
            "source": {"type": "postgres", "url_env": "SOURCE_URL"},
            "hub": {"state_dir": "state"},
            "tables": [{
                "name": "public.orders",
                "key": "id",
                "key_kind": "uuid",
                "columns": {"status": "text", "amount": "decimal", "meta": "json"},
                "routes": routes
            }]
        }))?;
        Ok(cfg)
    }

    #[test]
    fn deletes_guards_and_hyphenated_os_index() -> Result<()> {
        let cfg = sample_cfg(json!([
            {
                "id": "pg-preserve",
                "sink": "postgres",
                "url_env": "PG_URL",
                "target": "replica.orders",
                "deletes": "preserve"
            },
            {
                "id": "pg-mir",
                "sink": "postgres",
                "url_env": "PG_URL",
                "target": "replica.orders_mir",
                "deletes": "mirror",
                "removal_limit": 500,
                "allow_empty": true
            },
            {
                "id": "os-search",
                "sink": "opensearch",
                "url_env": "OS_URL",
                "target": "orders-v2-search",
                "deletes": "mirror",
                "removal_limit": 100,
                "columns": ["meta", "status"]
            }
        ]))?;
        cfg.validate()?;

        // Unknown route fields are rejected by deny_unknown_fields.
        for extra in [
            json!({"id": "bad-mode", "sink": "postgres", "url_env": "PG_URL", "target": "replica.orders", "mode": "exclusive"}),
            json!({"id": "bad-mode-s", "sink": "postgres", "url_env": "PG_URL", "target": "replica.orders", "mode": "shared"}),
            json!({"id": "bad-ctrl", "sink": "postgres", "url_env": "PG_URL", "target": "replica.orders", "control_table": "replica.ctrl"}),
        ] {
            assert!(
                sample_cfg(json!([extra])).is_err(),
                "unknown route fields must be rejected"
            );
        }

        // Mirror requires removal_limit, max_deletes_per_pass, or max_delete_bps.
        assert!(
            sample_cfg(json!([{
                "id": "no-lim",
                "sink": "postgres",
                "url_env": "PG_URL",
                "target": "replica.orders",
                "deletes": "mirror"
            }]))?
            .validate()
            .is_err()
        );
        // Mirror may use per-pass blast-radius guards instead of cumulative removal_limit.
        sample_cfg(json!([{
            "id": "pass-cap-only",
            "sink": "postgres",
            "url_env": "PG_URL",
            "target": "replica.orders",
            "deletes": "mirror",
            "max_deletes_per_pass": 10
        }]))?
        .validate()?;
        sample_cfg(json!([{
            "id": "bps-cap-only",
            "sink": "postgres",
            "url_env": "PG_URL",
            "target": "replica.orders",
            "deletes": "mirror",
            "max_delete_bps": 500
        }]))?
        .validate()?;
        assert!(
            sample_cfg(json!([{
                "id": "bad-bps",
                "sink": "postgres",
                "url_env": "PG_URL",
                "target": "replica.orders",
                "deletes": "mirror",
                "max_delete_bps": 10001
            }]))?
            .validate()
            .is_err()
        );
        assert!(
            sample_cfg(json!([{
                "id": "preserve-bps",
                "sink": "postgres",
                "url_env": "PG_URL",
                "target": "replica.orders",
                "deletes": "preserve",
                "max_delete_bps": 100
            }]))?
            .validate()
            .is_err()
        );
        assert!(
            sample_cfg(json!([{
                "id": "bad-os",
                "sink": "opensearch",
                "url_env": "OS_URL",
                "target": "-leading-dash"
            }]))?
            .validate()
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn binding_signature_sorts_columns_and_ignores_tuning() -> Result<()> {
        let cfg1 = sample_cfg(json!([{
            "id": "r1",
            "sink": "opensearch",
            "url_env": "OS_URL",
            "target": "orders-idx",
            "columns": ["status", "meta"],
            "flush_every_ms": 100,
            "pending_keys": 64
        }]))?;
        let cfg2 = sample_cfg(json!([{
            "id": "r1",
            "sink": "opensearch",
            "url_env": "OS_URL",
            "target": "orders-idx",
            "columns": ["meta", "status"],
            "flush_every_ms": 5000,
            "pending_keys": 4096,
            "readback_hold_after": 10
        }]))?;
        let t1 = cfg1
            .tables
            .first()
            .ok_or_else(|| Error::Config("missing t1".into()))?;
        let r1 = t1
            .routes
            .first()
            .ok_or_else(|| Error::Config("missing r1".into()))?;
        let t2 = cfg2
            .tables
            .first()
            .ok_or_else(|| Error::Config("missing t2".into()))?;
        let r2 = t2
            .routes
            .first()
            .ok_or_else(|| Error::Config("missing r2".into()))?;
        assert_eq!(
            route_binding_sig(t1, r1, "src1", "os:abc")?,
            route_binding_sig(t2, r2, "src1", "os:abc")?
        );
        assert_ne!(
            route_binding_sig(t1, r1, "src1", "os:abc")?,
            route_binding_sig(t2, r2, "src2", "os:abc")?
        );
        assert_eq!(parse_duration_ms("250ms")?, 250);
        assert_eq!(parse_duration_ms("2h")?, 7_200_000);
        assert!(parse_duration_ms("0s").is_err());
        Ok(())
    }
}
