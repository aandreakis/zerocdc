//! ClickHouse target adapter for ZeroCDC.
//! Validates base table and `<target>_current` view via `system.tables`, `system.columns`,
//! and a lightweight `SELECT ... FROM <view> WHERE 1 = 0` query probe (recommended view DDL:
//! `SELECT key, winner.1 AS col, ..., latest AS version FROM (SELECT key, argMax(tuple(..., deleted), version) AS winner, max(version) AS latest FROM db.base GROUP BY key) WHERE NOT winner.N`).
//! Supports `*MergeTree` family engines including `ReplacingMergeTree` and operator `TTL`
//! clauses (rejecting `Collapsing*`, `VersionedCollapsing*`, `Summing*`, `Aggregating*`,
//! `Graphite*`, and `Coalescing*`), explicit destination column lists on `INSERT`,
//! canonical lowercase UUID pagination, connect-time peak version import, date quarantine
//! outside `1900..=2299`, and transient code classification (`159`, `202`, `241`, `252`, `999`).

use super::*;
use crate::{ApplyOutcome, Change, TargetIdentity};
use async_trait::async_trait;
use serde::Deserialize;

fn is_supported_base_engine(engine: &str) -> bool {
    engine.ends_with("MergeTree")
        && !matches!(
            engine,
            "CollapsingMergeTree"
                | "ReplicatedCollapsingMergeTree"
                | "SharedCollapsingMergeTree"
                | "VersionedCollapsingMergeTree"
                | "ReplicatedVersionedCollapsingMergeTree"
                | "SharedVersionedCollapsingMergeTree"
                | "SummingMergeTree"
                | "ReplicatedSummingMergeTree"
                | "SharedSummingMergeTree"
                | "AggregatingMergeTree"
                | "ReplicatedAggregatingMergeTree"
                | "SharedAggregatingMergeTree"
                | "GraphiteMergeTree"
                | "ReplicatedGraphiteMergeTree"
                | "SharedGraphiteMergeTree"
                | "CoalescingMergeTree"
                | "ReplicatedCoalescingMergeTree"
                | "SharedCoalescingMergeTree"
        )
}

const CATALOG_SQL: &str = "SELECT serverUUID() AS server, name, uuid, engine, dependencies_table,
    (SELECT count() FROM system.row_policies
     WHERE database={db:String} AND table IN ({base:String},{view:String})) AS policies
    FROM system.tables WHERE database={db:String} AND name IN ({base:String},{view:String})
    ORDER BY name FORMAT JSON";

const COLUMNS_SQL: &str = "SELECT table, name, type, default_kind FROM system.columns
    WHERE database={db:String} AND table IN ({base:String},{view:String})
    ORDER BY table, position FORMAT JSON";

const MAX_VERSION_SQL: &str =
    "SELECT max(version) AS peak FROM {db:Identifier}.{base:Identifier} FORMAT JSON";

const HISTORY_CONFLICTS_SQL: &str = "SELECT
    uniqExact(tuple(*)) != uniqExact(tuple({key:Identifier},version)) AS conflicts
    FROM {db:Identifier}.{base:Identifier} WHERE {key:Identifier} IN {keys:Array(__KEY_TYPE__)}
    FORMAT JSON";

const WINNERS_SQL: &str = "SELECT * FROM {db:Identifier}.{base:Identifier}
    WHERE {key:Identifier} IN {keys:Array(__KEY_TYPE__)}
    ORDER BY {key:Identifier}, version DESC LIMIT 1 BY {key:Identifier} FORMAT JSON";

const VISIBLE_SQL: &str = "SELECT * FROM {db:Identifier}.{view:Identifier}
    WHERE {key:Identifier} IN {keys:Array(__KEY_TYPE__)} ORDER BY {key:Identifier} FORMAT JSON";

#[derive(Deserialize)]
struct QueryResp {
    rows: usize,
    data: Vec<Value>,
}

#[derive(Clone, Deserialize)]
struct TableObj {
    server: String,
    name: String,
    uuid: String,
    engine: String,
    dependencies_table: Vec<String>,
    policies: u64,
}

#[derive(Deserialize)]
struct ColObj {
    table: String,
    name: String,
    #[serde(rename = "type")]
    ty: String,
    #[serde(default)]
    default_kind: String,
}

#[derive(Debug, PartialEq, Eq)]
struct BatchPlan {
    pending: Vec<Key>,
    disputed: Vec<Key>,
    observed_high: Option<i64>,
}

fn combine_outcome(
    disputed: Vec<Key>,
    observed_high: Option<i64>,
    quarantined: Vec<(Key, String)>,
) -> ApplyOutcome {
    match (disputed.is_empty(), quarantined.is_empty()) {
        (true, true) => ApplyOutcome::Confirmed,
        (false, true) => ApplyOutcome::Disputed {
            keys: disputed,
            observed_high,
        },
        (true, false) => ApplyOutcome::PartialQuarantined { quarantined },
        (false, false) => ApplyOutcome::Mixed {
            disputed,
            observed_high,
            quarantined,
        },
    }
}

pub(super) fn classify_ch_exception(headers: &HeaderMap, insert_id: Option<&str>) -> Result<()> {
    const CODE_HDR: &str = "X-ClickHouse-Exception-Code";
    let Some(raw) = headers.get(CODE_HDR) else {
        return Ok(());
    };
    let code = raw.to_str().unwrap_or("").trim();
    if matches!(code, "159" | "202" | "241" | "252" | "999") {
        return Err(Error::Unavailable {
            msg: format!("ClickHouse transient error (code {code})"),
            retry_after_ms: None,
        });
    }
    if code == "216"
        && insert_id.is_some_and(|id| single_header(headers, "X-ClickHouse-Query-Id", id))
    {
        return Err(Error::Unavailable {
            msg: "ClickHouse insert query ID is already running (code 216)".into(),
            retry_after_ms: None,
        });
    }
    Err(hold(
        "ClickHouse rejected the operation; check schema, permissions, and history",
    ))
}

fn ch_key_type(kind: KeyKind) -> &'static str {
    match kind {
        KeyKind::Int => "Int64",
        KeyKind::Uuid => "UUID",
        KeyKind::Text => "String",
    }
}

fn ch_field_type(field: Field) -> &'static str {
    match field {
        Field::Int => "Nullable(Int64)",
        Field::Text | Field::Decimal | Field::Json => "Nullable(String)",
        Field::Bool => "Nullable(Bool)",
        Field::Date => "Nullable(Date32)",
        Field::Timestamp => "Nullable(DateTime64(6, 'UTC'))",
        Field::Uuid => "Nullable(UUID)",
    }
}

fn sql_for_key(template: &str, kind: KeyKind) -> String {
    template.replace("__KEY_TYPE__", ch_key_type(kind))
}

fn date_in_clickhouse_range(days: i32) -> bool {
    days_to_date(days).is_ok_and(|d| (1900..=2299).contains(&d.year()))
}

fn valid_server_uuid(value: &str) -> bool {
    Uuid::parse_str(value).is_ok_and(|u| !u.is_nil())
}

pub(super) struct Warehouse {
    endpoint: Endpoint,
    db: String,
    base: String,
    view: String,
    spec: Spec,
    lineage: Option<String>,
    schema_hash: Option<String>,
    needs_qualify: bool,
    retained_peak: i64,
}

impl Warehouse {
    pub(super) fn new(endpoint: Endpoint, route: &Route, spec: Spec) -> Result<Self> {
        let (db, base) = route
            .target
            .split_once('.')
            .ok_or_else(|| Error::Config("ClickHouse target must be database.table".into()))?;
        let view = format!("{base}_current");
        if !sql_identifier(db)
            || !sql_identifier(base)
            || !sql_identifier(&view)
            || std::iter::once(&spec.key)
                .chain(spec.fields.keys())
                .any(|s| {
                    matches!(s.as_str(), "version" | "deleted" | "winner" | "latest")
                        || s.starts_with('_')
                })
        {
            return Err(Error::Config(
                "invalid ClickHouse names or reserved column".into(),
            ));
        }
        Ok(Self {
            endpoint,
            db: db.into(),
            base: base.into(),
            view,
            spec,
            lineage: None,
            schema_hash: None,
            needs_qualify: true,
            retained_peak: 0,
        })
    }

    fn column_list_sql(&self, include_deleted: bool) -> String {
        let mut cols = vec![format!("`{}`", self.spec.key)];
        for name in self.spec.fields.keys() {
            cols.push(format!("`{name}`"));
        }
        cols.push("`version`".into());
        if include_deleted {
            cols.push("`deleted`".into());
        }
        cols.join(", ")
    }

    fn build_insert_sql(&self) -> String {
        let cols = self.column_list_sql(true);
        let key_ty = ch_key_type(self.spec.key_kind);
        format!(
            "INSERT INTO {{db:Identifier}}.{{base:Identifier}} ({cols}) \
             SELECT {cols} FROM input({{schema:String}}) \
             WHERE ({{key:Identifier}},version) NOT IN (\
             SELECT {{key:Identifier}},version FROM {{db:Identifier}}.{{base:Identifier}} \
             WHERE {{key:Identifier}} IN {{keys:Array({key_ty})}}) \
             FORMAT JSONEachRow\n"
        )
    }

    fn schema_sql(&self, include_deleted: bool) -> String {
        let mut cols = vec![format!(
            "`{}` {}",
            self.spec.key,
            ch_key_type(self.spec.key_kind)
        )];
        for (name, &field) in &self.spec.fields {
            cols.push(format!("`{name}` {}", ch_field_type(field)));
        }
        cols.push("`version` Int64".into());
        if include_deleted {
            cols.push("`deleted` Bool".into());
        }
        cols.join(", ")
    }

    fn compute_schema_hash(&self) -> String {
        let mut hasher = Sha256::new();
        hasher.update(self.spec.key.as_bytes());
        hasher.update(b":");
        hasher.update(self.spec.key_kind.tag().as_bytes());
        hasher.update(b"\n");
        for (name, &field) in &self.spec.fields {
            hasher.update(name.as_bytes());
            hasher.update(b":");
            hasher.update(field.tag().as_bytes());
            hasher.update(b"\n");
        }
        hex::encode(hasher.finalize())
    }

    fn request(&self) -> RequestBuilder {
        self.endpoint
            .apply_auth(self.endpoint.client.post(self.endpoint.url.clone()))
            .query(&[
                ("param_db", self.db.as_str()),
                ("param_base", &self.base),
                ("param_view", &self.view),
                ("param_key", &self.spec.key),
                ("wait_end_of_query", "1"),
                ("async_insert", "0"),
                ("use_query_cache", "0"),
                ("replace_running_query", "0"),
                ("output_format_json_quote_64bit_integers", "0"),
                ("output_format_json_validate_utf8", "0"),
                ("result_overflow_mode", "throw"),
                ("read_overflow_mode", "throw"),
                ("timeout_overflow_mode", "throw"),
                ("group_by_overflow_mode", "throw"),
                ("sort_overflow_mode", "throw"),
                ("set_overflow_mode", "throw"),
            ])
    }

    async fn send_ch(
        &self,
        request: RequestBuilder,
        insert_id: Option<&str>,
    ) -> Result<(HeaderMap, Vec<u8>)> {
        let unavailable = |_: reqwest::Error| Error::Unavailable {
            msg: "ClickHouse HTTP request interrupted".into(),
            retry_after_ms: None,
        };
        let mut response = request.send().await.map_err(unavailable)?;
        classify_ch_exception(response.headers(), insert_id)?;
        let status = response.status();
        if status != StatusCode::OK {
            return Err(classify_http_status(
                status,
                response.headers(),
                "ClickHouse",
            ));
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(unavailable)? {
            check_size(bytes.len().saturating_add(chunk.len()))?;
            bytes.extend_from_slice(&chunk);
        }
        Ok((response.headers().clone(), bytes))
    }

    async fn query(&self, sql: String, params: &[(&str, &str)]) -> Result<Vec<Value>> {
        let (_, bytes) = self
            .send_ch(self.request().query(params).body(sql), None)
            .await?;
        let resp: QueryResp = serde_json::from_slice(&bytes).map_err(|_| unreadable())?;
        if resp.rows != resp.data.len() {
            return Err(unreadable());
        }
        Ok(resp.data)
    }

    fn validate_catalog(&self, objects: &[TableObj], cols: &[ColObj]) -> Result<String> {
        let [base, view] = objects else {
            return Err(hold("missing ClickHouse history table or current view"));
        };
        if base.name != self.base || view.name != self.view {
            return Err(hold("ClickHouse table/view name mismatch"));
        }
        if base.server != view.server
            || !valid_server_uuid(&base.server)
            || !valid_server_uuid(&base.uuid)
            || !valid_server_uuid(&view.uuid)
            || base.uuid == view.uuid
        {
            return Err(hold("ClickHouse invalid or mismatched table/view UUIDs"));
        }
        if !is_supported_base_engine(&base.engine) {
            return Err(Error::Hold(format!(
                "ClickHouse history table requires a compatible *MergeTree engine (got {})",
                base.engine
            )));
        }
        if view.engine != "View" {
            return Err(Error::Hold(format!(
                "ClickHouse current reader must be a View (got {})",
                view.engine
            )));
        }
        for o in objects {
            if o.policies != 0 {
                return Err(Error::Hold(format!(
                    "ClickHouse object {} has row policies",
                    o.name
                )));
            }
            if !o.dependencies_table.is_empty() {
                return Err(Error::Hold(format!(
                    "ClickHouse object {} has dependent objects",
                    o.name
                )));
            }
        }

        let mut expected_base = BTreeMap::new();
        expected_base.insert(self.spec.key.as_str(), ch_key_type(self.spec.key_kind));
        for (name, &field) in &self.spec.fields {
            expected_base.insert(name.as_str(), ch_field_type(field));
        }
        expected_base.insert("version", "Int64");
        let expected_view = expected_base.clone();
        expected_base.insert("deleted", "Bool");

        let mut actual_base = BTreeMap::new();
        let mut actual_view = BTreeMap::new();
        for c in cols {
            if c.table == self.base {
                let kind = c.default_kind.trim().to_ascii_uppercase();
                if matches!(kind.as_str(), "MATERIALIZED" | "ALIAS" | "EPHEMERAL") {
                    return Err(Error::Hold(format!(
                        "ClickHouse history column {} uses unsupported default_kind {kind}",
                        c.name
                    )));
                }
                if actual_base.insert(c.name.as_str(), c.ty.as_str()).is_some() {
                    return Err(hold("ClickHouse duplicate base column metadata"));
                }
            } else if c.table == self.view
                && actual_view.insert(c.name.as_str(), c.ty.as_str()).is_some()
            {
                return Err(hold("ClickHouse duplicate view column metadata"));
            }
        }
        if actual_base != expected_base {
            return Err(hold("ClickHouse base table columns mismatch"));
        }
        if actual_view != expected_view {
            return Err(hold("ClickHouse current view columns mismatch"));
        }
        Ok(format!(
            "clickhouse:{}:{}:{}",
            base.server, base.uuid, view.uuid
        ))
    }

    async fn ensure_qualified(&mut self) -> Result<TargetIdentity> {
        if !self.needs_qualify
            && let (Some(lin), Some(sh)) = (&self.lineage, &self.schema_hash)
        {
            if self.retained_peak == i64::MAX {
                return Err(hold("ClickHouse retained max version exhausted i64::MAX"));
            }
            return Ok(TargetIdentity {
                lineage: lin.clone(),
                schema_hash: sh.clone(),
                lineage_restricted: false,
                peak_version: (self.retained_peak > 0).then_some(self.retained_peak),
                col_formats: BTreeMap::new(),
                endpoint_id: None,
            });
        }
        let objects: Vec<TableObj> = self
            .query(CATALOG_SQL.into(), &[])
            .await?
            .into_iter()
            .map(serde_json::from_value)
            .collect::<std::result::Result<_, _>>()
            .map_err(|_| unreadable())?;
        let cols: Vec<ColObj> = self
            .query(COLUMNS_SQL.into(), &[])
            .await?
            .into_iter()
            .map(serde_json::from_value)
            .collect::<std::result::Result<_, _>>()
            .map_err(|_| unreadable())?;
        let lineage = self.validate_catalog(&objects, &cols)?;
        if let Some(prev) = &self.lineage
            && prev != &lineage
        {
            return Err(hold("ClickHouse physical binding changed"));
        }
        let probe_sql = format!(
            "SELECT {} FROM {{db:Identifier}}.{{view:Identifier}} WHERE 1 = 0 FORMAT JSON",
            self.column_list_sql(false)
        );
        let _ = self.query(probe_sql, &[]).await?;
        let peak_rows = self.query(MAX_VERSION_SQL.into(), &[]).await?;
        let [peak_row] = peak_rows.as_slice() else {
            return Err(unreadable());
        };
        let peak = match peak_row.get("peak") {
            Some(Value::Null) => 0,
            Some(v) => v.as_i64().ok_or_else(unreadable)?,
            None => return Err(unreadable()),
        };
        if peak < 0 {
            return Err(hold("ClickHouse retained max version is negative"));
        }
        if peak == i64::MAX {
            return Err(hold("ClickHouse retained max version exhausted i64::MAX"));
        }
        self.retained_peak = self.retained_peak.max(peak);
        let schema_hash = self.compute_schema_hash();
        self.lineage = Some(lineage.clone());
        self.schema_hash = Some(schema_hash.clone());
        self.needs_qualify = false;
        Ok(TargetIdentity {
            lineage,
            schema_hash,
            lineage_restricted: false,
            peak_version: (self.retained_peak > 0).then_some(self.retained_peak),
            col_formats: BTreeMap::new(),
            endpoint_id: None,
        })
    }

    fn change_to_record(&self, change: &Change, include_deleted: bool) -> Result<Value> {
        let mut map = serde_json::Map::new();
        map.insert(self.spec.key.clone(), key_to_json(&change.key));
        for (idx, (name, &field)) in self.spec.fields.iter().enumerate() {
            let v = match &change.row {
                Some(row) => {
                    let val = row.vals.get(idx).ok_or_else(unreadable)?;
                    if !val.matches_field(field) {
                        return Err(hold("ClickHouse field type mismatch"));
                    }
                    val_to_json(val, true)?
                }
                None => Value::Null,
            };
            map.insert(name.clone(), v);
        }
        map.insert("version".into(), json!(change.ord));
        if include_deleted {
            map.insert("deleted".into(), json!(change.row.is_none()));
        }
        Ok(Value::Object(map))
    }

    fn partition_batch<'a>(&self, changes: &'a [Change]) -> Result<PartitionedBatch<'a>> {
        if changes.len() > MAX_ROWS {
            return Err(Error::Config("ClickHouse batch exceeds max rows".into()));
        }
        let mut seen = BTreeSet::new();
        let mut healthy = Vec::with_capacity(changes.len());
        let mut quarantined = Vec::new();
        for c in changes {
            if c.ord <= 0 || c.key.kind() != self.spec.key_kind {
                return Err(hold("invalid ord or key kind in ClickHouse batch"));
            }
            if !seen.insert(&c.key) {
                return Err(hold("duplicate key in ClickHouse batch"));
            }
            let Some(row) = &c.row else {
                if self.spec.deletes != Deletes::Mirror {
                    return Err(Error::Denied("deletion requires mirror deletes".into()));
                }
                healthy.push(c);
                continue;
            };
            if row.key != c.key || row.vals.len() != self.spec.fields.len() {
                return Err(hold("mismatched key or projection width"));
            }
            let mut bad_reason: Option<String> = None;
            for ((name, &field), val) in self.spec.fields.iter().zip(&row.vals) {
                if !val.matches_field(field) {
                    return Err(Error::Hold(format!(
                        "ClickHouse field {name} at key {} type mismatch",
                        c.key
                    )));
                }
                if let Val::Date(d) = val
                    && !date_in_clickhouse_range(*d)
                {
                    bad_reason = Some(format!(
                        "ClickHouse Date32 column {name} outside 1900..=2299"
                    ));
                    break;
                }
            }
            if let Some(reason) = bad_reason {
                quarantined.push((c.key.clone(), reason));
            } else {
                healthy.push(c);
            }
        }
        Ok((healthy, quarantined))
    }

    fn plan_batch(
        &self,
        changes: &[&Change],
        expected: &BTreeMap<Key, Value>,
        winners: &BTreeMap<Key, Value>,
    ) -> Result<BatchPlan> {
        let is_preserve = self.spec.deletes == Deletes::Preserve;
        let mut pending = Vec::new();
        let mut disputed = Vec::new();
        let mut max_external: Option<i64> = None;
        for c in changes {
            if let Some(row) = winners.get(&c.key) {
                let v = row
                    .get("version")
                    .and_then(Value::as_i64)
                    .filter(|v| *v > 0)
                    .ok_or_else(unreadable)?;
                if v > c.ord {
                    if !is_preserve || v == i64::MAX {
                        return Err(hold(
                            "ClickHouse has a higher version winner; hold required",
                        ));
                    }
                    disputed.push(c.key.clone());
                    max_external = Some(max_external.map_or(v, |cur| cur.max(v)));
                    continue;
                }
                if v == c.ord {
                    if expected.get(&c.key) != Some(row) {
                        return Err(hold(
                            "ClickHouse version already belongs to different content",
                        ));
                    }
                    continue;
                }
            }
            if self.retained_peak > 0 && c.ord <= self.retained_peak {
                if !is_preserve || self.retained_peak == i64::MAX {
                    return Err(hold(
                        "ClickHouse has a higher retained history version; hold required",
                    ));
                }
                disputed.push(c.key.clone());
                max_external = Some(
                    max_external.map_or(self.retained_peak, |cur| cur.max(self.retained_peak)),
                );
                continue;
            }
            pending.push(c.key.clone());
        }
        Ok(BatchPlan {
            pending,
            disputed,
            observed_high: max_external,
        })
    }

    fn verify_post_insert(
        &self,
        changes: &[&Change],
        expected: &BTreeMap<Key, Value>,
        post_winners: &BTreeMap<Key, Value>,
        visible: &BTreeMap<Key, Value>,
    ) -> Result<ApplyOutcome> {
        let is_shared = self.spec.deletes == Deletes::Preserve;
        let mut disputed = BTreeSet::new();
        let mut max_external: Option<i64> = None;
        for c in changes {
            let Some(winner) = post_winners.get(&c.key) else {
                return Err(hold(
                    "ClickHouse retained winner differs from admitted batch",
                ));
            };
            let v = winner
                .get("version")
                .and_then(Value::as_i64)
                .filter(|v| *v > 0)
                .ok_or_else(unreadable)?;
            if v < c.ord {
                return Err(hold(
                    "ClickHouse retained winner differs from admitted batch",
                ));
            }
            if v == c.ord {
                if expected.get(&c.key) != Some(winner) {
                    return Err(hold(
                        "ClickHouse retained winner differs from admitted batch",
                    ));
                }
                continue;
            }
            if !is_shared || v == i64::MAX {
                return Err(hold(
                    "ClickHouse retained winner differs from admitted batch",
                ));
            }
            disputed.insert(c.key.clone());
            max_external = Some(max_external.map_or(v, |cur| cur.max(v)));
        }
        for c in changes {
            if disputed.contains(&c.key) {
                continue;
            }
            let mut expected_vis = expected.get(&c.key).cloned().ok_or_else(unreadable)?;
            let live = expected_vis
                .as_object_mut()
                .and_then(|obj| obj.remove("deleted"))
                == Some(Value::Bool(false));
            let expected_opt = live.then_some(expected_vis);
            let actual_opt = visible.get(&c.key);
            if actual_opt == expected_opt.as_ref() {
                continue;
            }
            if is_shared
                && let Some(vis_row) = actual_opt
                && let Some(v2) = vis_row.get("version").and_then(Value::as_i64)
                && v2 > c.ord
                && v2 < i64::MAX
            {
                disputed.insert(c.key.clone());
                max_external = Some(max_external.map_or(v2, |cur| cur.max(v2)));
                continue;
            }
            return Err(hold(
                "ClickHouse view does not show the complete applied batch",
            ));
        }
        if disputed.is_empty() {
            Ok(ApplyOutcome::Confirmed)
        } else {
            Ok(ApplyOutcome::Disputed {
                keys: disputed.into_iter().collect(),
                observed_high: max_external,
            })
        }
    }

    async fn lookup_records(
        &self,
        sql_template: &str,
        keys_json: &str,
        expected: &BTreeMap<Key, Value>,
    ) -> Result<BTreeMap<Key, Value>> {
        let rows = self
            .query(
                sql_for_key(sql_template, self.spec.key_kind),
                &[("param_keys", keys_json)],
            )
            .await?;
        let mut records = BTreeMap::new();
        for row in rows {
            let key_val = row.get(&self.spec.key).ok_or_else(unreadable)?;
            let key = json_to_key(self.spec.key_kind, key_val)?;
            if !expected.contains_key(&key) || records.insert(key, row).is_some() {
                return Err(unreadable());
            }
        }
        Ok(records)
    }

    async fn check_no_conflicts(&self, keys_json: &str) -> Result<()> {
        let rows = self
            .query(
                sql_for_key(HISTORY_CONFLICTS_SQL, self.spec.key_kind),
                &[("param_keys", keys_json)],
            )
            .await?;
        let [stats] = rows.as_slice() else {
            return Err(unreadable());
        };
        if stats.get("conflicts").and_then(Value::as_u64) != Some(0) {
            return Err(hold(
                "ClickHouse has conflicting payloads at equal versions",
            ));
        }
        Ok(())
    }

    fn build_lookup_sql(&self) -> String {
        let mut cols = vec![format!("`{}`", self.spec.key)];
        for name in self.spec.fields.keys() {
            cols.push(format!("`{name}`"));
        }
        let col_list = cols.join(", ");
        let key_ty = ch_key_type(self.spec.key_kind);
        format!(
            "SELECT {col_list} FROM {{db:Identifier}}.{{view:Identifier}} \
             WHERE {{key:Identifier}} IN {{keys:Array({key_ty})}} \
             ORDER BY {{key:Identifier}} FORMAT JSONEachRow"
        )
    }

    fn decode_lookup_rows(
        &self,
        bytes: &[u8],
        chunk: &[Key],
    ) -> Result<(BTreeMap<Key, Row>, BTreeSet<Key>)> {
        let allowed: BTreeSet<&Key> = chunk.iter().collect();
        let mut out = BTreeMap::new();
        let mut corrupted = BTreeSet::new();
        for line in bytes.split(|&b| b == b'\n') {
            if line.iter().all(u8::is_ascii_whitespace) {
                continue;
            }
            let val: Value = serde_json::from_slice(line).map_err(|_| unreadable())?;
            let obj = val.as_object().ok_or_else(unreadable)?;
            let raw_key = obj.get(&self.spec.key).ok_or_else(unreadable)?;
            let key = json_to_key(self.spec.key_kind, raw_key)?;
            if !allowed.contains(&key) {
                return Err(unreadable());
            }
            if out.contains_key(&key) || corrupted.contains(&key) {
                return Err(unreadable());
            }
            match parse_row_strict(obj, &key, &self.spec.key, &self.spec.fields, true) {
                Ok(row) => {
                    out.insert(key, row);
                }
                Err(Error::Hold(_) | Error::Quarantined { .. }) => {
                    corrupted.insert(key);
                }
                Err(err) => return Err(err),
            }
        }
        Ok((out, corrupted))
    }

    fn build_keys_sql(&self, after: Option<&Key>, high: Option<&Key>) -> String {
        let (expr, ty) = match self.spec.key_kind {
            KeyKind::Uuid => ("lower(toString({key:Identifier}))", "String"),
            other => ("{key:Identifier}", ch_key_type(other)),
        };
        let cond = match (after, high) {
            (None, None) => String::new(),
            (Some(_), None) => format!(" WHERE {expr} > {{after:{ty}}}"),
            (None, Some(_)) => format!(" WHERE {expr} <= {{high:{ty}}}"),
            (Some(_), Some(_)) => {
                format!(" WHERE {expr} > {{after:{ty}}} AND {expr} <= {{high:{ty}}}")
            }
        };
        format!(
            "SELECT {expr} AS k FROM {{db:Identifier}}.{{view:Identifier}}{cond} ORDER BY {expr} ASC LIMIT {{limit:UInt64}} FORMAT JSON"
        )
    }
}

#[async_trait]
impl Target for Warehouse {
    async fn qualify(&mut self) -> Result<TargetIdentity> {
        self.needs_qualify = true;
        self.ensure_qualified().await
    }

    async fn keys(
        &mut self,
        after: Option<&Key>,
        high: Option<&Key>,
        limit: usize,
        _first_page: bool,
    ) -> Result<Vec<Key>> {
        if !check_key_bounds(after, high, self.spec.key_kind)? {
            return Ok(Vec::new());
        }
        check_page_limit(limit)?;
        self.ensure_qualified().await?;
        let sql = self.build_keys_sql(after, high);
        let after_s = after.map(key_to_id);
        let high_s = high.map(key_to_id);
        let lim_s = limit.to_string();
        let mut params: Vec<(&str, &str)> = vec![("param_limit", &lim_s)];
        if let Some(a) = &after_s {
            params.push(("param_after", a.as_str()));
        }
        if let Some(h) = &high_s {
            params.push(("param_high", h.as_str()));
        }
        let rows = match self.query(sql, &params).await {
            Ok(r) => r,
            Err(e) => {
                self.needs_qualify = true;
                return Err(e);
            }
        };
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let val = row.get("k").ok_or_else(unreadable)?;
            let key = json_to_key(self.spec.key_kind, val)?;
            if after.is_some_and(|a| &key <= a)
                || high.is_some_and(|h| &key > h)
                || out.len() >= limit
                || out.last().is_some_and(|prev| prev >= &key)
            {
                return Err(unreadable());
            }
            out.push(key);
        }
        Ok(out)
    }

    async fn lookup(&mut self, keys: &[Key]) -> Result<BTreeMap<Key, Row>> {
        let (rows, _corrupted) = self.lookup_with_corrupted(keys).await?;
        Ok(rows)
    }

    async fn lookup_with_corrupted(
        &mut self,
        keys: &[Key],
    ) -> Result<(BTreeMap<Key, Row>, BTreeSet<Key>)> {
        const CH_LOOKUP_CHUNK: usize = 512;
        if keys.is_empty() {
            return Ok((BTreeMap::new(), BTreeSet::new()));
        }
        for k in keys {
            if k.kind() != self.spec.key_kind {
                return Err(Error::Config("ClickHouse lookup key kind mismatch".into()));
            }
        }
        self.ensure_qualified().await?;
        let unique: Vec<Key> = keys
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let sql = self.build_lookup_sql();
        let mut out = BTreeMap::new();
        let mut corrupted = BTreeSet::new();
        for chunk in unique.chunks(CH_LOOKUP_CHUNK) {
            let keys_json =
                serde_json::to_string(&chunk.iter().map(key_to_json).collect::<Vec<_>>())?;
            let (_, bytes) = match self
                .send_ch(
                    self.request()
                        .query(&[("param_keys", keys_json.as_str())])
                        .body(sql.clone()),
                    None,
                )
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    self.needs_qualify = true;
                    return Err(e);
                }
            };
            match self.decode_lookup_rows(&bytes, chunk) {
                Ok((map, bad)) => {
                    out.extend(map);
                    corrupted.extend(bad);
                }
                Err(e) => {
                    self.needs_qualify = true;
                    return Err(e);
                }
            }
        }
        Ok((out, corrupted))
    }

    async fn apply(&mut self, changes: &[Change], verify_readback: bool) -> Result<ApplyOutcome> {
        let (healthy, quarantined) = self
            .partition_batch(changes)
            .map_err(Error::before_effect)?;
        if healthy.is_empty() {
            return if quarantined.is_empty() {
                Ok(ApplyOutcome::Confirmed)
            } else {
                Ok(ApplyOutcome::PartialQuarantined { quarantined })
            };
        }
        self.ensure_qualified()
            .await
            .map_err(Error::before_effect)?;

        let keys_json = serde_json::to_string(
            &healthy
                .iter()
                .map(|c| key_to_json(&c.key))
                .collect::<Vec<_>>(),
        )
        .map_err(|e| Error::before_effect(e.into()))?;
        self.check_no_conflicts(&keys_json)
            .await
            .map_err(Error::before_effect)?;

        let mut expected = BTreeMap::new();
        for c in &healthy {
            expected.insert(
                c.key.clone(),
                self.change_to_record(c, true)
                    .map_err(Error::before_effect)?,
            );
        }
        let winners = self
            .lookup_records(WINNERS_SQL, &keys_json, &expected)
            .await
            .map_err(Error::before_effect)?;
        let plan = self
            .plan_batch(&healthy, &expected, &winners)
            .map_err(Error::before_effect)?;
        let mut disputed: BTreeSet<Key> = plan.disputed.into_iter().collect();
        let mut observed_high = plan.observed_high;
        let pending = plan.pending;

        let did_insert = !pending.is_empty();
        if did_insert {
            let mut body = self.build_insert_sql().into_bytes();
            for k in &pending {
                let rec = expected
                    .get(k)
                    .ok_or_else(|| Error::before_effect(unreadable()))?;
                append_ndjson_line(&mut body, rec).map_err(Error::before_effect)?;
            }
            let schema = self.schema_sql(true);
            let lineage = self
                .lineage
                .as_ref()
                .ok_or_else(|| Error::before_effect(unreadable()))?;
            let query_id = format!("zerocdc-{lineage}");
            let req = self
                .request()
                .query(&[
                    ("query_id", query_id.as_str()),
                    ("param_schema", &schema),
                    ("param_keys", &keys_json),
                ])
                .body(body);
            // First mutating HTTP send starts here; errors from here onward are unwrapped.
            let (headers, response) = match self.send_ch(req, Some(&query_id)).await {
                Ok(r) => r,
                Err(e) => {
                    self.needs_qualify = true;
                    return Err(e);
                }
            };
            let summary = headers
                .get("X-ClickHouse-Summary")
                .and_then(|v| serde_json::from_slice::<Value>(v.as_bytes()).ok())
                .ok_or_else(unreadable)?;
            if !response.is_empty()
                || !single_header(&headers, "X-ClickHouse-Query-Id", &query_id)
                || summary.get("written_rows") != Some(&json!(pending.len().to_string()))
            {
                return Err(hold("unconfirmed ClickHouse insert summary"));
            }
            self.check_no_conflicts(&keys_json).await?;
        }

        let active: Vec<&Change> = healthy
            .iter()
            .copied()
            .filter(|c| !disputed.contains(&c.key))
            .collect();
        if verify_readback && !active.is_empty() {
            let post_winners = self
                .lookup_records(WINNERS_SQL, &keys_json, &expected)
                .await?;
            let visible = self
                .lookup_records(VISIBLE_SQL, &keys_json, &expected)
                .await?;
            if let ApplyOutcome::Disputed {
                keys,
                observed_high: post_high,
            } = self.verify_post_insert(&active, &expected, &post_winners, &visible)?
            {
                disputed.extend(keys);
                if let Some(h) = post_high {
                    observed_high = Some(observed_high.map_or(h, |cur| cur.max(h)));
                }
            }
        }

        Ok(combine_outcome(
            disputed.into_iter().collect(),
            observed_high,
            quarantined,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::tests::{demo_change, demo_table_and_route};

    fn make_warehouse(deletes: Deletes) -> Result<Warehouse> {
        let (route, table) = demo_table_and_route(Sink::Clickhouse, deletes);
        Warehouse::new(
            Endpoint::new("http://127.0.0.1:8123", 5000)?,
            &route,
            Spec::new(&route, &table)?,
        )
    }

    #[test]
    fn accepts_replacing_and_replicated_mergetree_and_rejects_incompatible_engines() -> Result<()> {
        let wh = make_warehouse(Deletes::Preserve)?;
        let objs = vec![
            TableObj {
                server: "11111111-1111-1111-1111-111111111111".into(),
                name: "orders".into(),
                uuid: "22222222-2222-2222-2222-222222222222".into(),
                engine: "ReplicatedMergeTree".into(),
                dependencies_table: vec![],
                policies: 0,
            },
            TableObj {
                server: "11111111-1111-1111-1111-111111111111".into(),
                name: "orders_current".into(),
                uuid: "33333333-3333-3333-3333-333333333333".into(),
                engine: "View".into(),
                dependencies_table: vec![],
                policies: 0,
            },
        ];
        let col = |table: &str, name: &str, ty: &str| ColObj {
            table: table.into(),
            name: name.into(),
            ty: ty.into(),
            default_kind: String::new(),
        };
        let cols = vec![
            col("orders", "id", "Int64"),
            col("orders", "amount", "Nullable(Int64)"),
            col("orders", "day", "Nullable(Date32)"),
            col("orders", "status", "Nullable(String)"),
            col("orders", "version", "Int64"),
            col("orders", "deleted", "Bool"),
            col("orders_current", "id", "Int64"),
            col("orders_current", "amount", "Nullable(Int64)"),
            col("orders_current", "day", "Nullable(Date32)"),
            col("orders_current", "status", "Nullable(String)"),
            col("orders_current", "version", "Int64"),
        ];
        assert!(
            wh.validate_catalog(&objs, &cols)?
                .starts_with("clickhouse:")
        );

        for ok_engine in [
            "MergeTree",
            "ReplicatedMergeTree",
            "SharedMergeTree",
            "ReplacingMergeTree",
            "ReplicatedReplacingMergeTree",
            "SharedReplacingMergeTree",
        ] {
            let mut good = objs.clone();
            if let Some(first) = good.first_mut() {
                first.engine = ok_engine.into();
            }
            assert!(
                wh.validate_catalog(&good, &cols).is_ok(),
                "ok_engine={ok_engine}"
            );
        }

        for engine in [
            "Memory",
            "CollapsingMergeTree",
            "VersionedCollapsingMergeTree",
            "SummingMergeTree",
            "AggregatingMergeTree",
            "GraphiteMergeTree",
            "CoalescingMergeTree",
        ] {
            let mut bad = objs.clone();
            if let Some(first) = bad.first_mut() {
                first.engine = engine.into();
            }
            assert!(wh.validate_catalog(&bad, &cols).is_err(), "engine={engine}");
        }

        // H7: Corrupted individual lookup row is isolated into corrupted set.
        let ch_lines = b"{\"id\":1,\"amount\":10,\"day\":\"2026-01-01\",\"status\":\"ok\"}\n{\"id\":2,\"amount\":\"bad\",\"day\":\"2026-01-01\",\"status\":\"ok\"}\n";
        let (ch_ok, ch_bad) = wh.decode_lookup_rows(ch_lines, &[Key::Int(1), Key::Int(2)])?;
        assert_eq!(ch_ok.len(), 1);
        assert!(ch_ok.contains_key(&Key::Int(1)));
        assert_eq!(ch_bad, BTreeSet::from([Key::Int(2)]));

        // Reject MATERIALIZED, ALIAS, and EPHEMERAL default_kind on history columns.
        for kind in ["MATERIALIZED", "ALIAS", "EPHEMERAL"] {
            let mut bad_cols = vec![
                col("orders", "id", "Int64"),
                ColObj {
                    table: "orders".into(),
                    name: "amount".into(),
                    ty: "Nullable(Int64)".into(),
                    default_kind: kind.into(),
                },
                col("orders", "day", "Nullable(Date32)"),
                col("orders", "status", "Nullable(String)"),
                col("orders", "version", "Int64"),
                col("orders", "deleted", "Bool"),
                col("orders_current", "id", "Int64"),
                col("orders_current", "amount", "Nullable(Int64)"),
                col("orders_current", "day", "Nullable(Date32)"),
                col("orders_current", "status", "Nullable(String)"),
                col("orders_current", "version", "Int64"),
            ];
            assert!(
                wh.validate_catalog(&objs, &bad_cols).is_err(),
                "kind={kind}"
            );
            if let Some(c) = bad_cols.get_mut(1) {
                c.default_kind = "DEFAULT".into();
            }
            assert!(wh.validate_catalog(&objs, &bad_cols).is_ok());
        }
        Ok(())
    }

    #[test]
    fn transient_clickhouse_codes_classify_unavailable() {
        for code in ["159", "202", "241", "252", "999"] {
            let mut h = HeaderMap::new();
            h.insert(
                "X-ClickHouse-Exception-Code",
                reqwest::header::HeaderValue::from_str(code)
                    .unwrap_or_else(|_| reqwest::header::HeaderValue::from_static("999")),
            );
            assert!(matches!(
                classify_ch_exception(&h, None),
                Err(Error::Unavailable { .. })
            ));
        }
        let mut h = HeaderMap::new();
        h.insert(
            "X-ClickHouse-Exception-Code",
            reqwest::header::HeaderValue::from_static("47"),
        );
        assert!(matches!(
            classify_ch_exception(&h, None),
            Err(Error::Hold(_))
        ));
    }

    #[test]
    fn date_outside_1900_2299_quarantines_without_failing_healthy_rows() -> Result<()> {
        let wh = make_warehouse(Deletes::Preserve)?;
        let good = demo_change(1, 1, 10, Some("ok"), "2026-01-01")?;
        let old = demo_change(2, 1, 10, Some("old"), "1899-12-31")?;
        let far = demo_change(3, 1, 10, Some("far"), "2300-01-01")?;
        let batch = [good, old, far];
        let (healthy, quarantined) = wh.partition_batch(&batch)?;
        assert_eq!(healthy.len(), 1);
        assert_eq!(quarantined.len(), 2);
        Ok(())
    }

    #[test]
    fn shared_disputes_higher_external_version_but_holds_ties_max_and_mirror() -> Result<()> {
        let shared = make_warehouse(Deletes::Preserve)?;
        let mirror = make_warehouse(Deletes::Mirror)?;
        let c7 = demo_change(7, 10, 100, Some("pending"), "2026-01-01")?;
        let c42 = demo_change(42, 10, 200, Some("shipped"), "2026-01-02")?;
        let expected = BTreeMap::from([
            (Key::Int(7), shared.change_to_record(&c7, true)?),
            (Key::Int(42), shared.change_to_record(&c42, true)?),
        ]);
        let ext_high = demo_change(7, 15, 999, Some("ext"), "2026-01-01")?;
        let winners_high =
            BTreeMap::from([(Key::Int(7), shared.change_to_record(&ext_high, true)?)]);

        assert_eq!(
            shared.plan_batch(&[&c7, &c42], &expected, &winners_high)?,
            BatchPlan {
                pending: vec![Key::Int(42)],
                disputed: vec![Key::Int(7)],
                observed_high: Some(15),
            }
        );
        assert!(
            mirror
                .plan_batch(&[&c7, &c42], &expected, &winners_high)
                .is_err()
        );

        let winners_done = BTreeMap::from([
            (Key::Int(7), shared.change_to_record(&ext_high, true)?),
            (Key::Int(42), shared.change_to_record(&c42, true)?),
        ]);
        assert_eq!(
            shared.plan_batch(&[&c7, &c42], &expected, &winners_done)?,
            BatchPlan {
                pending: vec![],
                disputed: vec![Key::Int(7)],
                observed_high: Some(15),
            }
        );

        // Mixed outcome helper preserves disputed, observed_high, and quarantined together.
        assert_eq!(
            combine_outcome(
                vec![Key::Int(7)],
                Some(15),
                vec![(Key::Int(9), "date".into())],
            ),
            ApplyOutcome::Mixed {
                disputed: vec![Key::Int(7)],
                observed_high: Some(15),
                quarantined: vec![(Key::Int(9), "date".into())],
            }
        );

        // Connect-time retained_peak guards shared vs mirror on incoming ord <= retained_peak.
        let mut shared_peak = make_warehouse(Deletes::Preserve)?;
        shared_peak.retained_peak = 20;
        assert_eq!(
            shared_peak.plan_batch(&[&c42], &expected, &BTreeMap::new())?,
            BatchPlan {
                pending: vec![],
                disputed: vec![Key::Int(42)],
                observed_high: Some(20),
            }
        );
        let mut mirror_peak = make_warehouse(Deletes::Mirror)?;
        mirror_peak.retained_peak = 20;
        assert!(
            mirror_peak
                .plan_batch(&[&c42], &expected, &BTreeMap::new())
                .is_err()
        );

        let ext_max = demo_change(7, i64::MAX, 999, Some("max"), "2026-01-01")?;
        let winners_max = BTreeMap::from([(Key::Int(7), shared.change_to_record(&ext_max, true)?)]);
        assert!(shared.plan_batch(&[&c7], &expected, &winners_max).is_err());

        let mut vis42 = shared.change_to_record(&c42, true)?;
        if let Some(o) = vis42.as_object_mut() {
            o.remove("deleted");
        }
        let mut vis7 = shared.change_to_record(&ext_high, true)?;
        if let Some(o) = vis7.as_object_mut() {
            o.remove("deleted");
        }
        let vis = BTreeMap::from([(Key::Int(7), vis7), (Key::Int(42), vis42)]);
        assert_eq!(
            shared.verify_post_insert(&[&c7, &c42], &expected, &winners_done, &vis)?,
            ApplyOutcome::Disputed {
                keys: vec![Key::Int(7)],
                observed_high: Some(15)
            }
        );
        assert!(
            shared
                .verify_post_insert(&[&c7, &c42], &expected, &winners_done, &BTreeMap::new())
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn insert_sql_uses_explicit_column_list_and_uuid_keys_use_canonical_order() -> Result<()> {
        let wh = make_warehouse(Deletes::Preserve)?;
        let insert = wh.build_insert_sql();
        assert!(!insert.contains("SELECT *"));
        assert!(insert.contains(
            "INSERT INTO {db:Identifier}.{base:Identifier} (`id`, `amount`, `day`, `status`, `version`, `deleted`) \
             SELECT `id`, `amount`, `day`, `status`, `version`, `deleted` FROM input({schema:String})"
        ));

        let (route, mut table) = demo_table_and_route(Sink::Clickhouse, Deletes::Preserve);
        table.key_kind = KeyKind::Uuid;
        let wh_uuid = Warehouse::new(
            Endpoint::new("http://127.0.0.1:8123", 5000)?,
            &route,
            Spec::new(&route, &table)?,
        )?;
        let after = Key::Uuid([0x01; 16]);
        let high = Key::Uuid([0x0f; 16]);
        let sql = wh_uuid.build_keys_sql(Some(&after), Some(&high));
        assert!(sql.contains("SELECT lower(toString({key:Identifier})) AS k"));
        assert!(sql.contains(
            "WHERE lower(toString({key:Identifier})) > {after:String} AND lower(toString({key:Identifier})) <= {high:String}"
        ));
        assert!(sql.contains("ORDER BY lower(toString({key:Identifier})) ASC"));
        Ok(())
    }

    #[tokio::test]
    #[ignore = "binds loopback mock HTTP server"]
    async fn qualify_imports_peak_and_apply_preserves_mixed_outcome() -> Result<()> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let url = format!("http://{addr}");
        let lineage = "11111111-1111-1111-1111-111111111111:22222222-2222-2222-2222-222222222222:33333333-3333-3333-3333-333333333333";
        let query_id = format!("zerocdc-clickhouse:{lineage}");
        let probed_view = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let probed_bg = std::sync::Arc::clone(&probed_view);
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let header_end = loop {
                    let Ok(n) = stream.read(&mut tmp).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(tmp.get(..n).unwrap_or_default());
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos + 4;
                    }
                };
                let head =
                    String::from_utf8_lossy(buf.get(..header_end).unwrap_or_default()).into_owned();
                let content_len = head
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse::<usize>().ok())?
                    })
                    .unwrap_or(0);
                while buf.len() < header_end + content_len {
                    let Ok(n) = stream.read(&mut tmp).await else {
                        return;
                    };
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(tmp.get(..n).unwrap_or_default());
                }
                let body_text =
                    String::from_utf8_lossy(buf.get(header_end..).unwrap_or_default()).into_owned();
                let (resp_body, extra_headers) = if body_text.contains("FROM system.tables") {
                    (
                        json!({
                            "rows": 2,
                            "data": [
                                {
                                    "server": "11111111-1111-1111-1111-111111111111",
                                    "name": "orders",
                                    "uuid": "22222222-2222-2222-2222-222222222222",
                                    "engine": "ReplacingMergeTree",
                                    "dependencies_table": [],
                                    "policies": 0
                                },
                                {
                                    "server": "11111111-1111-1111-1111-111111111111",
                                    "name": "orders_current",
                                    "uuid": "33333333-3333-3333-3333-333333333333",
                                    "engine": "View",
                                    "dependencies_table": [],
                                    "policies": 0
                                }
                            ]
                        })
                        .to_string(),
                        String::new(),
                    )
                } else if body_text.contains("WHERE 1 = 0") {
                    probed_bg.store(true, std::sync::atomic::Ordering::SeqCst);
                    (json!({"rows": 0, "data": []}).to_string(), String::new())
                } else if body_text.contains("FROM system.columns") {
                    let mk = |t: &str, n: &str, ty: &str| json!({"table": t, "name": n, "type": ty, "default_kind": ""});
                    (
                        json!({
                            "rows": 11,
                            "data": [
                                mk("orders", "id", "Int64"),
                                mk("orders", "amount", "Nullable(Int64)"),
                                mk("orders", "day", "Nullable(Date32)"),
                                mk("orders", "status", "Nullable(String)"),
                                mk("orders", "version", "Int64"),
                                mk("orders", "deleted", "Bool"),
                                mk("orders_current", "id", "Int64"),
                                mk("orders_current", "amount", "Nullable(Int64)"),
                                mk("orders_current", "day", "Nullable(Date32)"),
                                mk("orders_current", "status", "Nullable(String)"),
                                mk("orders_current", "version", "Int64")
                            ]
                        })
                        .to_string(),
                        String::new(),
                    )
                } else if body_text.contains("SELECT max(version) AS peak") {
                    (
                        json!({"rows": 1, "data": [{"peak": 12}]}).to_string(),
                        String::new(),
                    )
                } else if body_text.contains("AS conflicts") {
                    (
                        json!({"rows": 1, "data": [{"conflicts": 0}]}).to_string(),
                        String::new(),
                    )
                } else if body_text.contains("LIMIT 1 BY") {
                    (json!({"rows": 0, "data": []}).to_string(), String::new())
                } else if body_text.starts_with("INSERT INTO ") {
                    assert!(!body_text.contains("SELECT *"));
                    assert!(
                        body_text
                            .contains("(`id`, `amount`, `day`, `status`, `version`, `deleted`)")
                    );
                    (
                        String::new(),
                        format!(
                            "X-ClickHouse-Query-Id: {query_id}\r\nX-ClickHouse-Summary: {{\"written_rows\":\"1\"}}\r\n"
                        ),
                    )
                } else {
                    (json!({"rows": 0, "data": []}).to_string(), String::new())
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{extra_headers}Connection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let (route, table) = demo_table_and_route(Sink::Clickhouse, Deletes::Preserve);
        let mut wh = Warehouse::new(
            Endpoint::new(&url, 5000)?,
            &route,
            Spec::new(&route, &table)?,
        )?;
        let _ = wh.qualify().await?;
        assert!(probed_view.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(wh.retained_peak, 12);

        // c_disputed (ord=10 <= retained_peak=12), c_pending (ord=20), c_bad_date (quarantined).
        let c_disputed = demo_change(7, 10, 100, Some("old"), "2026-01-01")?;
        let c_pending = demo_change(42, 20, 200, Some("new"), "2026-01-02")?;
        let c_bad_date = demo_change(9, 21, 300, Some("bad"), "1899-12-31")?;
        let outcome = wh
            .apply(&[c_disputed, c_pending, c_bad_date], false)
            .await?;
        task.abort();
        assert_eq!(
            outcome,
            ApplyOutcome::Mixed {
                disputed: vec![Key::Int(7)],
                observed_high: Some(12),
                quarantined: vec![(
                    Key::Int(9),
                    "ClickHouse Date32 column day outside 1900..=2299".into()
                )],
            }
        );
        Ok(())
    }

    #[test]
    fn decode_lookup_rows_uses_strict_decoder_and_rejects_extra_fields() -> Result<()> {
        let wh = make_warehouse(Deletes::Preserve)?;
        let bytes = b"{\"id\":7,\"amount\":42,\"day\":\"2026-01-01\",\"status\":null}\n\n";
        let (rows, corrupted) = wh.decode_lookup_rows(bytes, &[Key::Int(7), Key::Int(8)])?;
        assert_eq!(rows.len(), 1);
        assert!(corrupted.is_empty());
        assert_eq!(
            rows.get(&Key::Int(7)).map(|r| &r.vals),
            Some(&vec![
                Val::Int(42),
                Val::Date(parse_strict_date("2026-01-01")?),
                Val::Null
            ])
        );
        // H7: per-key extra/missing mapped fields are classified into `corrupted` so CBW Refresh
        // overwrites them and audit reports them mismatched rather than aborting the route.
        let extra =
            b"{\"id\":7,\"amount\":42,\"day\":\"2026-01-01\",\"status\":null,\"version\":1}\n";
        let (extra_ok, extra_bad) = wh.decode_lookup_rows(extra, &[Key::Int(7)])?;
        assert!(extra_ok.is_empty());
        assert_eq!(extra_bad, BTreeSet::from([Key::Int(7)]));
        let missing = b"{\"id\":7,\"amount\":42,\"day\":\"2026-01-01\"}\n";
        let (miss_ok, miss_bad) = wh.decode_lookup_rows(missing, &[Key::Int(7)])?;
        assert!(miss_ok.is_empty());
        assert_eq!(miss_bad, BTreeSet::from([Key::Int(7)]));
        Ok(())
    }
}
