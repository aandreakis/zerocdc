//! Read-only key-ordered HTTP/JSON REST API source adapter for ZeroCDC.
//! Endpoints: `/<table.name>/{meta,upper,page,lookup}` with `validate_http_url`,
//! `complete: bool` short-page guard, and `snapshot_atomic: true` lookup guard.

use super::*;
use crate::{Snapshot, Source, SourceIdentity, TableStats};
use async_trait::async_trait;

pub(super) struct ApiSource {
    endpoint: Endpoint,
    table: Table,
    page_rows: usize,
    bound_lineage: String,
    snapshot_atomic_lookup: bool,
    schema_hash: String,
    cached_stats: TableStats,
}

impl ApiSource {
    pub(super) async fn connect(
        endpoint: Endpoint,
        table: &Table,
        page_rows: usize,
    ) -> Result<Self> {
        let mut src = Self {
            endpoint,
            table: table.clone(),
            page_rows,
            bound_lineage: String::new(),
            snapshot_atomic_lookup: true,
            schema_hash: mapped_columns_hash(table),
            cached_stats: TableStats::default(),
        };
        src.qualify().await?;
        Ok(src)
    }

    async fn read_api_json(&self, req: RequestBuilder) -> Result<Value> {
        let (status, headers, bytes) =
            send_bytes(self.endpoint.apply_auth(req), "HTTP source").await?;
        if status != StatusCode::OK {
            return Err(classify_http_status(status, &headers, "HTTP source"));
        }
        let is_json = headers
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|ct| {
                ct.split(';')
                    .next()
                    .is_some_and(|media| media.trim().eq_ignore_ascii_case("application/json"))
            });
        if !is_json {
            return Err(hold(
                "HTTP source response Content-Type must be application/json",
            ));
        }
        serde_json::from_slice(&bytes).map_err(|_| hold("HTTP source returned malformed JSON"))
    }

    fn validate_meta(&self, body: &Value) -> Result<(String, TableStats, bool)> {
        let obj = body
            .as_object()
            .ok_or_else(|| hold("HTTP source /meta must be a JSON object"))?;
        let lineage = obj
            .get("lineage")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| hold("HTTP source /meta missing non-empty lineage"))?
            .to_owned();
        if obj.get("key").and_then(Value::as_str) != Some(self.table.key.as_str()) {
            return Err(hold("HTTP source /meta key mismatch"));
        }
        let snapshot_atomic_lookup = obj
            .get("snapshot_atomic_lookup")
            .and_then(Value::as_bool)
            .ok_or_else(|| hold("HTTP source /meta must declare boolean snapshot_atomic_lookup"))?;
        let max_page = obj
            .get("max_page_rows")
            .and_then(Value::as_u64)
            .ok_or_else(|| hold("HTTP source /meta missing integer max_page_rows"))?;
        if max_page < self.page_rows as u64 {
            return Err(hold("HTTP source /meta max_page_rows below hub.page_rows"));
        }
        let cols = obj
            .get("columns")
            .and_then(Value::as_object)
            .ok_or_else(|| hold("HTTP source /meta missing columns object"))?;
        for (name, &kind) in &self.table.columns {
            match cols.get(name).and_then(Value::as_str) {
                Some(actual) if actual == kind.tag() => {}
                _ => {
                    return Err(Error::Hold(format!(
                        "HTTP source /meta column {name:?} missing or type mismatch"
                    )));
                }
            }
        }
        let est_rows = match obj.get("est_rows") {
            None | Some(Value::Null) => None,
            Some(v) => Some(
                v.as_u64()
                    .ok_or_else(|| hold("HTTP source /meta est_rows must be integer"))?,
            ),
        };
        let rel_bytes = match obj.get("rel_bytes").or_else(|| obj.get("est_bytes")) {
            None | Some(Value::Null) => None,
            Some(v) => Some(
                v.as_u64()
                    .ok_or_else(|| hold("HTTP source /meta rel_bytes must be integer"))?,
            ),
        };
        Ok((
            lineage,
            TableStats {
                est_rows,
                rel_bytes,
            },
            snapshot_atomic_lookup,
        ))
    }

    fn check_lineage(&self, body: &Value) -> Result<()> {
        match body.get("lineage").and_then(Value::as_str) {
            Some(actual) if actual == self.bound_lineage => Ok(()),
            Some(_) => Err(hold("HTTP source lineage changed mid-session")),
            None => Err(hold("HTTP source response missing lineage")),
        }
    }

    fn parse_upper(
        &self,
        body: &Value,
        after: Option<&Key>,
        high: Option<&Key>,
    ) -> Result<Option<Key>> {
        self.check_lineage(body)?;
        let val = body
            .get("upper")
            .ok_or_else(|| hold("HTTP source /upper missing upper field"))?;
        if val.is_null() {
            return Ok(None);
        }
        let key = json_to_key(self.table.key_kind, val)?;
        if after.is_some_and(|a| &key <= a) || high.is_some_and(|h| &key > h) {
            return Err(hold(
                "HTTP source /upper returned key outside requested range",
            ));
        }
        Ok(Some(key))
    }

    fn parse_page(
        &self,
        body: &Value,
        after: Option<&Key>,
        high: Option<&Key>,
        limit: usize,
    ) -> Result<Vec<Row>> {
        self.check_lineage(body)?;
        let complete = body
            .get("complete")
            .and_then(Value::as_bool)
            .ok_or_else(|| hold("HTTP source /page missing boolean complete field"))?;
        let arr = body
            .get("rows")
            .and_then(Value::as_array)
            .ok_or_else(|| hold("HTTP source /page missing rows array"))?;
        if arr.len() > limit {
            return Err(hold("HTTP source /page returned more rows than limit"));
        }
        if !complete {
            return Err(hold("HTTP source /page returned complete=false"));
        }
        let mut prev: Option<Key> = None;
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            let obj = item
                .as_object()
                .ok_or_else(|| hold("HTTP source /page row must be a JSON object"))?;
            let raw_key = obj
                .get(&self.table.key)
                .ok_or_else(|| hold("HTTP source /page row missing key"))?;
            let key = json_to_key(self.table.key_kind, raw_key)?;
            if after.is_some_and(|a| &key <= a) || high.is_some_and(|h| &key > h) {
                return Err(hold(
                    "HTTP source /page returned key outside requested range",
                ));
            }
            if prev.as_ref().is_some_and(|p| &key <= p) {
                return Err(hold("HTTP source /page keys are not strictly ascending"));
            }
            prev = Some(key.clone());
            out.push(parse_row_strict(
                obj,
                &key,
                &self.table.key,
                &self.table.columns,
                false,
            )?);
        }
        Ok(out)
    }

    fn parse_lookup(&self, body: &Value, keys: &[Key]) -> Result<Snapshot> {
        self.check_lineage(body)?;
        match body.get("snapshot_atomic") {
            Some(Value::Bool(true)) => {}
            Some(Value::Bool(false)) if !self.snapshot_atomic_lookup => {}
            Some(Value::Bool(false)) => {
                return Err(hold(
                    "HTTP source /lookup must return snapshot_atomic: true",
                ));
            }
            _ => {
                return Err(hold(
                    "HTTP source /lookup missing boolean snapshot_atomic field",
                ));
            }
        }
        match body.get("complete") {
            Some(Value::Bool(true)) => {}
            Some(Value::Bool(false)) => {
                return Err(hold("HTTP source /lookup returned complete=false"));
            }
            None => {
                return Err(hold("HTTP source /lookup missing required complete: true"));
            }
            Some(_) => {
                return Err(hold("HTTP source /lookup complete field must be a boolean"));
            }
        }
        let nonempty = body
            .get("nonempty")
            .and_then(Value::as_bool)
            .ok_or_else(|| hold("HTTP source /lookup missing boolean nonempty field"))?;
        let arr = body
            .get("rows")
            .and_then(Value::as_array)
            .ok_or_else(|| hold("HTTP source /lookup missing rows array"))?;
        if !nonempty && !arr.is_empty() {
            return Err(hold(
                "HTTP source /lookup returned rows with nonempty: false",
            ));
        }
        let allowed: BTreeSet<&Key> = keys.iter().collect();
        let mut rows = BTreeMap::new();
        for item in arr {
            let obj = item
                .as_object()
                .ok_or_else(|| hold("HTTP source /lookup row must be a JSON object"))?;
            let raw_key = obj
                .get(&self.table.key)
                .ok_or_else(|| hold("HTTP source /lookup row missing key"))?;
            let key = json_to_key(self.table.key_kind, raw_key)?;
            if !allowed.contains(&key) {
                return Err(hold("HTTP source /lookup returned unrequested key"));
            }
            let row = parse_row_strict(obj, &key, &self.table.key, &self.table.columns, false)?;
            if rows.insert(key, row).is_some() {
                return Err(hold("HTTP source /lookup returned duplicate key"));
            }
        }
        Ok(Snapshot {
            rows,
            nonempty,
            quarantined: Vec::new(),
        })
    }
}

#[async_trait]
impl Source for ApiSource {
    async fn qualify(&mut self) -> Result<SourceIdentity> {
        let url = self.endpoint.path(&format!("{}/meta", self.table.name));
        let body = self.read_api_json(self.endpoint.client.get(url)).await?;
        let (lineage, stats, snapshot_atomic_lookup) = self.validate_meta(&body)?;
        if !self.bound_lineage.is_empty() && lineage != self.bound_lineage {
            return Err(hold("HTTP source lineage changed"));
        }
        if !self.bound_lineage.is_empty() && snapshot_atomic_lookup != self.snapshot_atomic_lookup {
            return Err(hold(
                "HTTP source snapshot_atomic_lookup capability changed",
            ));
        }
        self.bound_lineage = lineage.clone();
        self.snapshot_atomic_lookup = snapshot_atomic_lookup;
        self.cached_stats = stats;
        Ok(SourceIdentity {
            lineage: format!("http1:{lineage}:{}:{}", self.table.name, self.table.key),
            schema_hash: Some(self.schema_hash.clone()),
            lineage_restricted: false,
            snapshot_atomic_lookup,
            col_formats: BTreeMap::new(),
            endpoint_id: None,
        })
    }

    async fn upper(&mut self, after: Option<&Key>, high: Option<&Key>) -> Result<Option<Key>> {
        if !check_key_bounds(after, high, self.table.key_kind)? {
            return Ok(None);
        }
        let url = self.endpoint.path(&format!("{}/upper", self.table.name));
        let mut req = self.endpoint.client.get(url);
        if let Some(a) = after {
            req = req.query(&[("after", key_to_id(a))]);
        }
        if let Some(h) = high {
            req = req.query(&[("high", key_to_id(h))]);
        }
        let body = self.read_api_json(req).await?;
        self.parse_upper(&body, after, high)
    }

    async fn page(
        &mut self,
        after: Option<&Key>,
        high: Option<&Key>,
        limit: usize,
    ) -> Result<Vec<Row>> {
        if !check_key_bounds(after, high, self.table.key_kind)? {
            return Ok(Vec::new());
        }
        check_page_limit(limit)?;
        let url = self.endpoint.path(&format!("{}/page", self.table.name));
        let mut req = self
            .endpoint
            .client
            .get(url)
            .query(&[("limit", limit.to_string())]);
        if let Some(a) = after {
            req = req.query(&[("after", key_to_id(a))]);
        }
        if let Some(h) = high {
            req = req.query(&[("high", key_to_id(h))]);
        }
        let body = self.read_api_json(req).await?;
        self.parse_page(&body, after, high, limit)
    }

    async fn lookup(&mut self, keys: &[Key]) -> Result<Snapshot> {
        for k in keys {
            if k.kind() != self.table.key_kind {
                return Err(Error::Config("HTTP source lookup key kind mismatch".into()));
            }
        }
        let json_keys: Vec<Value> = keys.iter().map(key_to_json).collect();
        let url = self.endpoint.path(&format!("{}/lookup", self.table.name));
        let body = self
            .read_api_json(
                self.endpoint
                    .client
                    .post(url)
                    .json(&json!({ "keys": json_keys })),
            )
            .await?;
        self.parse_lookup(&body, keys)
    }

    async fn table_stats(&mut self) -> Result<TableStats> {
        Ok(self.cached_stats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn demo_table() -> Table {
        Table {
            name: "shop.orders".into(),
            key: "id".into(),
            key_kind: KeyKind::Int,
            columns: BTreeMap::from([
                ("amount".into(), Field::Int),
                ("status".into(), Field::Text),
                ("day".into(), Field::Date),
            ]),
            read_calls_per_second: None,
            bytes_per_second: None,
            routes: vec![],
        }
    }

    fn make_source(snapshot_atomic_lookup: bool) -> Result<ApiSource> {
        let table = demo_table();
        let schema_hash = mapped_columns_hash(&table);
        Ok(ApiSource {
            endpoint: Endpoint::new("http://127.0.0.1:8080", 5000)?,
            table,
            page_rows: 256,
            bound_lineage: "lin-1".into(),
            snapshot_atomic_lookup,
            schema_hash,
            cached_stats: TableStats::default(),
        })
    }

    #[test]
    fn meta_page_upper_and_lookup_enforce_v2_contracts() -> Result<()> {
        let src = make_source(true)?;
        let meta = json!({
            "lineage": "lin-1",
            "key": "id",
            "columns": { "id": "int", "amount": "int", "status": "text", "day": "date" },
            "snapshot_atomic_lookup": true,
            "max_page_rows": 512,
            "est_rows": 100,
            "rel_bytes": 4096
        });
        let (lin, stats, atomic) = src.validate_meta(&meta)?;
        assert_eq!(lin, "lin-1");
        assert!(atomic);
        assert_eq!((stats.est_rows, stats.rel_bytes), (Some(100), Some(4096)));

        let row = json!({ "id": 10, "amount": 12, "status": "ok", "day": "2026-12-22" });
        assert_eq!(
            src.parse_page(
                &json!({"lineage": "lin-1", "rows": [row], "complete": true}),
                Some(&Key::Int(9)),
                Some(&Key::Int(10)),
                2
            )?
            .len(),
            1
        );
        // Exclusive after=10 must reject row with id=10.
        assert!(
            src.parse_page(
                &json!({"lineage": "lin-1", "rows": [row], "complete": true}),
                Some(&Key::Int(10)),
                None,
                2
            )
            .is_err()
        );
        // Short page with complete=false must Hold.
        assert!(
            src.parse_page(
                &json!({"lineage": "lin-1", "rows": [row], "complete": false}),
                None,
                None,
                2
            )
            .is_err()
        );
        // snapshot_atomic=false must Hold when capability is true.
        assert!(
            src.parse_lookup(
                &json!({"lineage": "lin-1", "rows": [], "nonempty": false, "snapshot_atomic": false, "complete": true}),
                &[Key::Int(1)]
            )
            .is_err()
        );
        // Missing complete field must Hold (C10).
        assert!(matches!(
            src.parse_lookup(
                &json!({"lineage": "lin-1", "rows": [], "nonempty": true, "snapshot_atomic": true}),
                &[Key::Int(10)]
            ),
            Err(Error::Hold(_))
        ));
        let snap = src.parse_lookup(
            &json!({"lineage": "lin-1", "rows": [row], "nonempty": true, "snapshot_atomic": true, "complete": true}),
            &[Key::Int(10)],
        )?;
        assert!(snap.nonempty);
        assert!(snap.rows.contains_key(&Key::Int(10)));
        // complete=false on /lookup must Hold rather than confirming absence.
        assert!(matches!(
            src.parse_lookup(
                &json!({
                    "lineage": "lin-1",
                    "rows": [],
                    "nonempty": true,
                    "snapshot_atomic": true,
                    "complete": false
                }),
                &[Key::Int(10)]
            ),
            Err(Error::Hold(_))
        ));
        assert!(matches!(
            src.parse_lookup(
                &json!({
                    "lineage": "lin-1",
                    "rows": [],
                    "nonempty": true,
                    "snapshot_atomic": true,
                    "complete": "yes"
                }),
                &[Key::Int(10)]
            ),
            Err(Error::Hold(_))
        ));
        assert!(
            src.parse_lookup(
                &json!({
                    "lineage": "lin-1",
                    "rows": [],
                    "nonempty": true,
                    "snapshot_atomic": true,
                    "complete": true
                }),
                &[Key::Int(10)]
            )?
            .rows
            .is_empty()
        );
        Ok(())
    }

    #[test]
    fn non_atomic_lookup_supports_preserve_and_rejects_mirror_allow_empty() -> Result<()> {
        let src = make_source(false)?;
        let meta = json!({
            "lineage": "lin-na",
            "key": "id",
            "columns": { "id": "int", "amount": "int", "status": "text", "day": "date" },
            "snapshot_atomic_lookup": false,
            "max_page_rows": 512
        });
        let (_lin, _stats, atomic) = src.validate_meta(&meta)?;
        assert!(!atomic);

        // Non-atomic lookup with complete: true and snapshot_atomic: false is accepted.
        let snap = src.parse_lookup(
            &json!({
                "lineage": "lin-1",
                "rows": [],
                "nonempty": true,
                "snapshot_atomic": false,
                "complete": true
            }),
            &[Key::Int(10)],
        )?;
        assert!(snap.nonempty);
        assert!(snap.rows.is_empty());

        // Missing complete field is STILL rejected even when snapshot_atomic_lookup is false.
        assert!(matches!(
            src.parse_lookup(
                &json!({
                    "lineage": "lin-1",
                    "rows": [],
                    "nonempty": true,
                    "snapshot_atomic": false
                }),
                &[Key::Int(10)]
            ),
            Err(Error::Hold(_))
        ));
        // Full-length /page response with complete: false is rejected unconditionally (M9).
        assert!(matches!(
            src.parse_page(
                &json!({
                    "lineage": "lin-1",
                    "complete": false,
                    "rows": [
                        { "id": 1, "amount": 10, "status": "ok", "day": "2026-05-01" }
                    ]
                }),
                None,
                None,
                1,
            ),
            Err(Error::Hold(_))
        ));

        // Verify meta rejects missing or non-boolean snapshot_atomic_lookup.
        assert!(matches!(
            src.validate_meta(&json!({
                "lineage": "lin-na",
                "key": "id",
                "columns": { "id": "int", "amount": "int", "status": "text", "day": "date" },
                "max_page_rows": 512
            })),
            Err(Error::Hold(_))
        ));

        // End-to-end admission check: non-atomic lookup works on Preserve and requires 2-pass confirmation on Mirror.
        let tmp = tempfile::tempdir()?;
        let cfg: crate::Config = serde_json::from_value(json!({
            "hub": { "state_dir": tmp.path().join("state").to_string_lossy(), "page_rows": 4 },
            "source": { "type": "http", "url_env": "API_URL" },
            "tables": [{
                "name": "shop.orders",
                "key": "id",
                "key_kind": "int",
                "columns": { "amount": "int" },
                "routes": [
                    { "id": "pres", "sink": "opensearch", "url_env": "OS_URL", "target": "orders-pres", "deletes": "preserve" },
                    { "id": "mir", "sink": "opensearch", "url_env": "OS_URL", "target": "orders-mir", "deletes": "mirror", "removal_limit": 5, "allow_empty": false }
                ]
            }]
        }))?;
        let mut store = crate::store::Store::open(&cfg, true)?;
        let enroll = crate::store::ops::enroll_or_reconcile_config(
            &mut store,
            &cfg,
            &BTreeMap::from([("shop.orders".into(), "http1:lin-1:shop.orders:id".into())]),
            &BTreeMap::new(),
            &BTreeMap::from([
                ("pres".into(), "os:1".into()),
                ("mir".into(), "os:2".into()),
            ]),
        )?;
        let tid = *enroll
            .table_ids
            .get("shop.orders")
            .ok_or_else(|| Error::Store("missing table_id".into()))?;
        let ct = crate::codec::CompiledTable::compile(
            tid,
            cfg.tables
                .first()
                .ok_or_else(|| Error::Config("missing table".into()))?,
            &enroll.route_ids,
        )?;
        let pres = ct
            .routes
            .iter()
            .find(|r| r.name == "pres")
            .ok_or_else(|| Error::Store("missing pres".into()))?;
        let mir = ct
            .routes
            .iter()
            .find(|r| r.name == "mir")
            .ok_or_else(|| Error::Store("missing mir".into()))?;

        // Seed both routes with live key 10.
        let live_obs = BTreeMap::from([(Key::Int(10), Some(vec![Val::Int(42)]))]);
        crate::store::ops::admit_forced_page_ext(
            &mut store,
            crate::store::ops::ForcedPage {
                table_id: ct.table_id,
                table_gen: Some(ct.table_gen),
                key_kind: ct.key_kind,
                snapshot_atomic_lookup: false,
                route: pres,
                observations: &live_obs,
                quarantined: &[],
                sink_rows: None,
                pre_lookup_issued: None,
                pre_lookup_busy: &BTreeSet::new(),
            },
        )?;
        crate::store::ops::admit_forced_page_ext(
            &mut store,
            crate::store::ops::ForcedPage {
                table_id: ct.table_id,
                table_gen: Some(ct.table_gen),
                key_kind: ct.key_kind,
                snapshot_atomic_lookup: false,
                route: mir,
                observations: &live_obs,
                quarantined: &[],
                sink_rows: None,
                pre_lookup_issued: None,
                pre_lookup_busy: &BTreeSet::new(),
            },
        )?;
        // First absent observation with snapshot_atomic_lookup=false:
        // - Preserve stays intact (no delete emitted).
        // - Mirror marks key 10 suspect instead of immediately deleting!
        let abs_obs = BTreeMap::from([(Key::Int(10), None)]);
        let pres_sum = crate::store::ops::admit_forced_page_ext(
            &mut store,
            crate::store::ops::ForcedPage {
                table_id: ct.table_id,
                table_gen: Some(ct.table_gen),
                key_kind: ct.key_kind,
                snapshot_atomic_lookup: false,
                route: pres,
                observations: &abs_obs,
                quarantined: &[],
                sink_rows: None,
                pre_lookup_issued: None,
                pre_lookup_busy: &BTreeSet::new(),
            },
        )?;
        assert_eq!(pres_sum.enqueued, 0);
        let mir_sum1 = crate::store::ops::admit_forced_page_ext(
            &mut store,
            crate::store::ops::ForcedPage {
                table_id: ct.table_id,
                table_gen: Some(ct.table_gen),
                key_kind: ct.key_kind,
                snapshot_atomic_lookup: false,
                route: mir,
                observations: &abs_obs,
                quarantined: &[],
                sink_rows: None,
                pre_lookup_issued: None,
                pre_lookup_busy: &BTreeSet::new(),
            },
        )?;
        assert_eq!(
            mir_sum1.enqueued, 0,
            "non-atomic mirror must require 2-pass confirmation"
        );
        Ok(())
    }
}
