//! OpenSearch target adapter for ZeroCDC.
//! Supports hyphenated index names, multi-shard/multi-replica indices,
//! 1-HTTP-call ordinary Follow (`POST /<index>/_bulk` without `?refresh=wait_for`),
//! 2-HTTP-call verified Refresh (`_bulk?refresh=wait_for` + `_mget`),
//! exact field-presence vs `null` readback checking, and per-key keyword quarantine.

use super::*;
use crate::config::opensearch_index_name;
use crate::{ApplyOutcome, Change, TargetIdentity};
use async_trait::async_trait;
use serde::Deserialize;

#[derive(Deserialize)]
struct Shards {
    total: u64,
    successful: u64,
    failed: u64,
    #[serde(default)]
    skipped: u64,
}

impl Shards {
    fn complete(&self) -> bool {
        self.total >= 1 && self.successful == self.total && self.failed == 0 && self.skipped == 0
    }
}

#[derive(Deserialize)]
struct PageResp {
    timed_out: bool,
    #[serde(default)]
    terminated_early: bool,
    _shards: Shards,
    hits: Hits,
}

#[derive(Deserialize)]
struct Hits {
    total: Total,
    hits: Vec<Hit>,
}

#[derive(Deserialize)]
struct Total {
    value: usize,
    relation: String,
}

#[derive(Deserialize)]
struct Hit {
    _index: String,
    _id: String,
    #[serde(default)]
    _source: Value,
    #[serde(default)]
    sort: [Value; 1],
}

pub(super) struct Search {
    endpoint: Endpoint,
    index: String,
    spec: Spec,
    lineage: Option<String>,
    schema_hash: Option<String>,
    needs_qualify: bool,
}

impl Search {
    pub(super) fn new(endpoint: Endpoint, route: &Route, spec: Spec) -> Result<Self> {
        if !opensearch_index_name(&route.target)
            || std::iter::once(&spec.key)
                .chain(spec.fields.keys())
                .any(|name| name.starts_with('_'))
        {
            return Err(Error::Config(
                "invalid OpenSearch concrete index name or metadata field name".into(),
            ));
        }
        Ok(Self {
            endpoint,
            index: route.target.clone(),
            spec,
            lineage: None,
            schema_hash: None,
            needs_qualify: true,
        })
    }

    #[cfg(test)]
    fn expected_properties(&self) -> serde_json::Map<String, Value> {
        let mut props = serde_json::Map::new();
        let pk_prop = match self.spec.key_kind {
            KeyKind::Int => json!({"type": "long", "coerce": false}),
            KeyKind::Uuid | KeyKind::Text => json!({"type": "keyword"}),
        };
        props.insert(self.spec.key.clone(), pk_prop);
        for (name, &kind) in &self.spec.fields {
            let prop = match kind {
                Field::Int => json!({"type": "long", "coerce": false}),
                Field::Text | Field::Uuid | Field::Decimal | Field::Json => {
                    json!({"type": "keyword"})
                }
                Field::Date => json!({"type": "date", "format": "strict_date"}),
                Field::Timestamp => {
                    json!({"type": "date", "format": "strict_date_optional_time_nanos"})
                }
                Field::Bool => json!({"type": "boolean"}),
            };
            props.insert(name.clone(), prop);
        }
        props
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

    fn parse_nonneg_setting(settings: &Value, key: &str) -> Option<u64> {
        match settings.get(key) {
            Some(Value::String(s)) => s.parse::<u64>().ok(),
            Some(Value::Number(n)) => n.as_u64(),
            _ => None,
        }
    }

    fn validate_field_mapping(
        name: &str,
        actual: &Value,
        is_pk: bool,
        key_kind: KeyKind,
        field: Option<Field>,
    ) -> Result<()> {
        let Some(obj) = actual.as_object() else {
            return Err(Error::Hold(format!(
                "OpenSearch mapping for field \"{name}\" must be a JSON object"
            )));
        };
        let Some(ty) = obj.get("type").and_then(Value::as_str) else {
            return Err(Error::Hold(format!(
                "OpenSearch mapping for field \"{name}\" is missing string type"
            )));
        };
        let ok = if is_pk {
            match key_kind {
                KeyKind::Int => ty == "long" && obj.get("coerce") != Some(&json!(true)),
                KeyKind::Uuid | KeyKind::Text => ty == "keyword",
            }
        } else {
            match field {
                Some(Field::Int) => ty == "long" && obj.get("coerce") != Some(&json!(true)),
                Some(Field::Text) => ty == "keyword" || ty == "text",
                Some(Field::Uuid | Field::Decimal | Field::Json) => ty == "keyword",
                Some(Field::Date) => {
                    ty == "date" && obj.get("format").is_none_or(|f| f == &json!("strict_date"))
                }
                Some(Field::Timestamp) => {
                    ty == "date"
                        && obj
                            .get("format")
                            .is_none_or(|f| f == &json!("strict_date_optional_time_nanos"))
                }
                Some(Field::Bool) => ty == "boolean",
                None => false,
            }
        };
        if !ok {
            return Err(Error::Hold(format!(
                "OpenSearch mapping type mismatch for field \"{name}\" (got {ty:?})"
            )));
        }
        Ok(())
    }

    fn validate_mappings(&self, mappings: &Value) -> Result<()> {
        let Some(obj) = mappings.as_object() else {
            return Err(hold("OpenSearch mappings must be a JSON object"));
        };
        if self.spec.deletes == Deletes::Mirror {
            if obj.get("dynamic") != Some(&json!("strict")) {
                return Err(hold(
                    "OpenSearch mirror requires mappings.dynamic to be \"strict\"",
                ));
            }
        } else if let Some(dynamic) = obj.get("dynamic")
            && dynamic != &json!("strict")
            && dynamic != &json!("true")
            && dynamic != &json!(true)
        {
            return Err(hold(
                "OpenSearch shared route requires mappings.dynamic to be \"strict\" or \"true\"",
            ));
        }
        let Some(props) = obj.get("properties").and_then(Value::as_object) else {
            return Err(hold("OpenSearch mappings must contain a properties object"));
        };
        match props.get(&self.spec.key) {
            None => {
                return Err(Error::Hold(format!(
                    "OpenSearch mapping is missing field \"{}\"",
                    self.spec.key
                )));
            }
            Some(actual) => {
                Self::validate_field_mapping(
                    &self.spec.key,
                    actual,
                    true,
                    self.spec.key_kind,
                    None,
                )?;
            }
        }
        for (name, &field) in &self.spec.fields {
            match props.get(name) {
                None => {
                    return Err(Error::Hold(format!(
                        "OpenSearch mapping is missing field \"{name}\""
                    )));
                }
                Some(actual) => {
                    Self::validate_field_mapping(
                        name,
                        actual,
                        false,
                        self.spec.key_kind,
                        Some(field),
                    )?;
                }
            }
        }
        if self.spec.deletes == Deletes::Mirror {
            let extra: Vec<&str> = props
                .keys()
                .filter(|k| k.as_str() != self.spec.key && !self.spec.fields.contains_key(*k))
                .map(String::as_str)
                .collect();
            if !extra.is_empty() {
                return Err(Error::Hold(format!(
                    "OpenSearch mirror mapping contains unexpected field(s): {}",
                    extra.join(", ")
                )));
            }
        }
        Ok(())
    }

    fn validate_catalog(&self, body: &Value) -> Result<String> {
        let entries = body
            .as_object()
            .filter(|obj| obj.len() == 1)
            .ok_or_else(unreadable)?;
        let index = entries
            .get(&self.index)
            .ok_or_else(|| hold("use a concrete OpenSearch index"))?;
        let settings = index.pointer("/settings/index").ok_or_else(unreadable)?;
        let mappings = index.get("mappings").ok_or_else(unreadable)?;
        self.validate_mappings(mappings)?;
        let shards = Self::parse_nonneg_setting(settings, "number_of_shards")
            .ok_or_else(|| hold("OpenSearch missing valid number_of_shards"))?;
        if shards < 1 {
            return Err(hold("OpenSearch requires number_of_shards >= 1"));
        }
        let _replicas = Self::parse_nonneg_setting(settings, "number_of_replicas")
            .ok_or_else(|| hold("OpenSearch missing valid number_of_replicas"))?;
        if let Some(provided) = settings.get("provided_name")
            && provided != &json!(self.index)
        {
            return Err(hold("OpenSearch provided_name mismatch"));
        }
        let uuid = settings
            .get("uuid")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty() && *s != "_na_")
            .ok_or_else(unreadable)?;
        Ok(format!("opensearch:{uuid}"))
    }

    fn post(&self, operation: &str) -> RequestBuilder {
        self.endpoint.apply_auth(
            self.endpoint
                .client
                .post(self.endpoint.path(&format!("{}/{operation}", self.index))),
        )
    }

    fn build_bulk_request(&self, bytes: Vec<u8>, verify_readback: bool) -> RequestBuilder {
        let mut bulk_req = self
            .post("_bulk")
            .header("Content-Type", "application/x-ndjson")
            .body(bytes);
        if verify_readback {
            bulk_req = bulk_req.query(&[("refresh", "wait_for")]);
        }
        bulk_req
    }

    fn get_index(&self) -> RequestBuilder {
        self.endpoint
            .apply_auth(self.endpoint.client.get(self.endpoint.path(&self.index)))
    }

    async fn ensure_qualified(&mut self) -> Result<TargetIdentity> {
        if !self.needs_qualify
            && let (Some(lin), Some(sh)) = (&self.lineage, &self.schema_hash)
        {
            return Ok(TargetIdentity {
                lineage: lin.clone(),
                schema_hash: sh.clone(),
                lineage_restricted: false,
                peak_version: None,
                col_formats: BTreeMap::new(),
                endpoint_id: None,
            });
        }
        let body = read_json(self.get_index(), "OpenSearch").await?;
        let lineage = self.validate_catalog(&body)?;
        if let Some(prev) = &self.lineage
            && prev != &lineage
        {
            return Err(hold("OpenSearch physical index changed"));
        }
        let schema_hash = self.compute_schema_hash();
        self.lineage = Some(lineage.clone());
        self.schema_hash = Some(schema_hash.clone());
        self.needs_qualify = false;
        Ok(TargetIdentity {
            lineage,
            schema_hash,
            lineage_restricted: false,
            peak_version: None,
            col_formats: BTreeMap::new(),
            endpoint_id: None,
        })
    }

    fn change_to_doc(&self, change: &Change) -> Result<Value> {
        let Some(row) = &change.row else {
            return Err(hold("cannot serialize deletion as document"));
        };
        if row.key != change.key || row.vals.len() != self.spec.fields.len() {
            return Err(hold("mismatched key or projection width"));
        }
        let mut obj = serde_json::Map::new();
        obj.insert(self.spec.key.clone(), key_to_json(&change.key));
        for ((name, &field), val) in self.spec.fields.iter().zip(&row.vals) {
            if !val.matches_field(field) {
                return Err(Error::Hold(format!(
                    "OpenSearch field {name} at key {} type mismatch",
                    change.key
                )));
            }
            obj.insert(name.clone(), val_to_json(val, false)?);
        }
        Ok(Value::Object(obj))
    }

    /// Partition batch into healthy changes and quarantined keys (e.g., keyword
    /// > 32,766 UTF-8 bytes or unrepresentable text `_id`) without failing siblings.
    fn partition_batch<'a>(&self, changes: &'a [Change]) -> Result<PartitionedBatch<'a>> {
        if changes.len() > MAX_ROWS {
            return Err(Error::Config("OpenSearch batch exceeds max rows".into()));
        }
        let mut seen = BTreeSet::new();
        let mut healthy = Vec::with_capacity(changes.len());
        let mut quarantined = Vec::new();
        for c in changes {
            if c.ord <= 0 || c.key.kind() != self.spec.key_kind {
                return Err(hold("invalid ord or key kind in OpenSearch batch"));
            }
            if !seen.insert(&c.key) {
                return Err(hold("duplicate key in OpenSearch batch"));
            }
            if let Key::Text(s) = &c.key
                && (s.is_empty() || s.len() > MAX_OS_ID_BYTES)
            {
                quarantined.push((
                    c.key.clone(),
                    format!(
                        "OpenSearch text _id length {} outside 1..={MAX_OS_ID_BYTES}",
                        s.len()
                    ),
                ));
                continue;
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
                        "OpenSearch field {name} at key {} type mismatch",
                        c.key
                    )));
                }
                match val {
                    Val::Text(s) if s.len() > MAX_KEYWORD_BYTES => {
                        bad_reason = Some(format!(
                            "OpenSearch keyword {name} has {} UTF-8 bytes, limit {MAX_KEYWORD_BYTES}",
                            s.len()
                        ));
                        break;
                    }
                    Val::Uuid(_) | Val::Decimal(_) | Val::Json(_) => {
                        let rendered = val_to_json(val, false)?;
                        if let Some(s) = rendered.as_str()
                            && s.len() > MAX_KEYWORD_BYTES
                        {
                            bad_reason = Some(format!(
                                "OpenSearch keyword {name} has {} UTF-8 bytes, limit {MAX_KEYWORD_BYTES}",
                                s.len()
                            ));
                            break;
                        }
                    }
                    Val::Date(d) if days_to_date(*d).is_err() => {
                        bad_reason =
                            Some(format!("OpenSearch date {name} outside years 0001..=9999"));
                        break;
                    }
                    _ => {}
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

    fn build_bulk_body(&self, healthy: &[&Change]) -> Result<(Vec<u8>, BTreeMap<Key, Row>)> {
        let mut bytes = Vec::new();
        let mut expected = BTreeMap::new();
        let is_mirror = self.spec.deletes == Deletes::Mirror;
        for c in healthy {
            let id = key_to_id(&c.key);
            if is_mirror {
                let op = if c.row.is_some() { "index" } else { "delete" };
                append_ndjson_line(&mut bytes, &json!({ (op): { "_id": id } }))?;
                if let Some(row) = &c.row {
                    let doc = self.change_to_doc(c)?;
                    append_ndjson_line(&mut bytes, &doc)?;
                    expected.insert(c.key.clone(), row.clone());
                }
            } else {
                let doc = self.change_to_doc(c)?;
                append_ndjson_line(&mut bytes, &json!({ "update": { "_id": id } }))?;
                append_ndjson_line(
                    &mut bytes,
                    &json!({ "doc": doc, "doc_as_upsert": true, "detect_noop": false }),
                )?;
                if let Some(row) = &c.row {
                    expected.insert(c.key.clone(), row.clone());
                }
            }
        }
        Ok((bytes, expected))
    }

    fn parse_receipt(&self, body: &Value, healthy: &[&Change]) -> Result<BTreeSet<Key>> {
        let items = body
            .get("items")
            .and_then(Value::as_array)
            .filter(|items| items.len() == healthy.len())
            .ok_or_else(unreadable)?;
        let is_mirror = self.spec.deletes == Deletes::Mirror;
        let mut conflicts = BTreeSet::new();
        for (item, change) in items.iter().zip(healthy) {
            let op = if !is_mirror {
                "update"
            } else if change.row.is_some() {
                "index"
            } else {
                "delete"
            };
            let result = item
                .as_object()
                .filter(|m| m.len() == 1)
                .and_then(|m| m.get(op))
                .ok_or_else(unreadable)?;
            if result.get("_id") != Some(&json!(key_to_id(&change.key)))
                || result.get("_index") != Some(&json!(self.index))
            {
                return Err(hold("unconfirmed OpenSearch bulk item"));
            }
            let status_code = result.get("status").and_then(Value::as_u64);
            if status_code == Some(409) {
                if is_mirror {
                    return Err(hold(
                        "OpenSearch conflict on mirror route; resolve competing writer",
                    ));
                }
                conflicts.insert(change.key.clone());
                continue;
            }
            if let Some(code) = status_code
                && matches!(code, 408 | 429 | 500 | 502 | 503 | 504)
            {
                return Err(Error::Unavailable {
                    msg: format!("OpenSearch bulk item transient status {code}"),
                    retry_after_ms: None,
                });
            }
            let accepted = matches!(
                (
                    op,
                    status_code,
                    result.get("result").and_then(Value::as_str),
                ),
                ("index", Some(200), Some("updated"))
                    | ("index", Some(201), Some("created"))
                    | ("update", Some(200), Some("updated" | "noop"))
                    | ("update", Some(201), Some("created"))
                    | ("delete", Some(200), Some("deleted"))
                    | ("delete", Some(404), Some("not_found"))
            );
            if !accepted
                || result.get("error").is_some()
                || !result
                    .get("_shards")
                    .cloned()
                    .and_then(|s| serde_json::from_value::<Shards>(s).ok())
                    .is_some_and(|s| s.complete())
            {
                return Err(hold("unconfirmed OpenSearch bulk item"));
            }
        }
        let errors_flag = body.get("errors").and_then(Value::as_bool);
        if (conflicts.is_empty() && errors_flag != Some(false)) || errors_flag.is_none() {
            return Err(hold("OpenSearch bulk failed"));
        }
        Ok(conflicts)
    }

    /// Parse `_mget` readback strictly: every mapped field MUST be explicitly
    /// present in `_source` (`missing != null`!), and on `Deletes::Mirror` zero
    /// extra unmapped fields are permitted.
    fn verify_mget_docs(
        &self,
        body: &Value,
        healthy: &[&Change],
        expected: &BTreeMap<Key, Row>,
    ) -> Result<BTreeSet<Key>> {
        let docs = body
            .get("docs")
            .and_then(Value::as_array)
            .filter(|arr| arr.len() == healthy.len())
            .ok_or_else(unreadable)?;
        let require_exact = self.spec.deletes == Deletes::Mirror;
        let mut disputed = BTreeSet::new();
        for (doc, change) in docs.iter().zip(healthy) {
            let expected_id = change.key.to_string();
            let raw_id = doc
                .get("_id")
                .and_then(Value::as_str)
                .ok_or_else(|| hold("OpenSearch _mget missing _id"))?;
            if doc.get("_index").and_then(Value::as_str) != Some(self.index.as_str()) {
                return Err(unreadable());
            }
            if raw_id != expected_id.as_str() {
                return Err(hold(
                    "OpenSearch _mget returned non-canonical or mismatched _id",
                ));
            }
            if doc.get("error").is_some() {
                return Err(Error::Unavailable {
                    msg: "OpenSearch _mget returned per-item error".into(),
                    retry_after_ms: None,
                });
            }
            let found = doc
                .get("found")
                .and_then(Value::as_bool)
                .ok_or_else(unreadable)?;
            match (expected.get(&change.key), found) {
                (None, false) => {}
                (Some(exp_row), true) => {
                    let Some(src_obj) = doc.get("_source").and_then(Value::as_object) else {
                        disputed.insert(change.key.clone());
                        continue;
                    };
                    match parse_row_strict(
                        src_obj,
                        &change.key,
                        &self.spec.key,
                        &self.spec.fields,
                        require_exact,
                    ) {
                        Ok(actual_row) if actual_row == *exp_row => {}
                        _ => {
                            disputed.insert(change.key.clone());
                        }
                    }
                }
                _ => {
                    disputed.insert(change.key.clone());
                }
            }
        }
        Ok(disputed)
    }

    fn decode_page(&self, body: Value, size: usize) -> Result<Vec<Key>> {
        let page: PageResp = serde_json::from_value(body).map_err(|_| unreadable())?;
        if page.timed_out
            || page.terminated_early
            || !page._shards.complete()
            || page.hits.total.relation != "eq"
            || page.hits.hits.len() != page.hits.total.value.min(size)
        {
            return Err(hold("incomplete OpenSearch page"));
        }
        let mut prev: Option<Key> = None;
        let mut keys = Vec::with_capacity(page.hits.hits.len());
        for Hit {
            _index,
            _id,
            _source,
            sort,
        } in page.hits.hits
        {
            if _index != self.index {
                return Err(hold("OpenSearch hit index mismatch"));
            }
            let key = Key::parse(self.spec.key_kind, &_id)
                .map_err(|_| hold("OpenSearch hit has non-canonical _id"))?;
            if _id != key.to_string() {
                return Err(hold("OpenSearch hit has non-canonical _id"));
            }
            let sort_key = sort
                .first()
                .ok_or_else(unreadable)
                .and_then(|v| json_to_key(self.spec.key_kind, v))?;
            let src_key = _source
                .get(&self.spec.key)
                .ok_or_else(|| hold("OpenSearch hit missing sort field in _source"))
                .and_then(|v| json_to_key(self.spec.key_kind, v))?;
            if sort_key != key || src_key != key {
                return Err(hold("OpenSearch hit identity mismatch"));
            }
            if prev.as_ref().is_some_and(|p| &key <= p) {
                return Err(hold("OpenSearch hit keys are not strictly ascending"));
            }
            prev = Some(key.clone());
            keys.push(key);
        }
        Ok(keys)
    }
    fn combine_outcome(disputed: BTreeSet<Key>, quarantined: Vec<(Key, String)>) -> ApplyOutcome {
        match (disputed.is_empty(), quarantined.is_empty()) {
            (true, true) => ApplyOutcome::Confirmed,
            (false, true) => ApplyOutcome::Disputed {
                keys: disputed.into_iter().collect(),
                observed_high: None,
            },
            (true, false) => ApplyOutcome::PartialQuarantined { quarantined },
            (false, false) => ApplyOutcome::Mixed {
                disputed: disputed.into_iter().collect(),
                observed_high: None,
                quarantined,
            },
        }
    }

    fn decode_mget_lookup_docs(
        &self,
        body: &Value,
        chunk: &[Key],
    ) -> Result<(BTreeMap<Key, Row>, BTreeSet<Key>)> {
        let docs = body
            .get("docs")
            .and_then(Value::as_array)
            .filter(|arr| arr.len() == chunk.len())
            .ok_or_else(unreadable)?;
        let require_exact = self.spec.deletes == Deletes::Mirror;
        let mut out = BTreeMap::new();
        let mut corrupted = BTreeSet::new();
        for (doc, key) in docs.iter().zip(chunk) {
            let expected_id = key_to_id(key);
            let raw_id = doc
                .get("_id")
                .and_then(Value::as_str)
                .ok_or_else(|| hold("OpenSearch _mget missing _id"))?;
            if doc.get("_index").and_then(Value::as_str) != Some(self.index.as_str()) {
                return Err(unreadable());
            }
            if raw_id != expected_id.as_str() {
                return Err(hold(
                    "OpenSearch _mget returned non-canonical or mismatched _id",
                ));
            }
            if doc.get("error").is_some() {
                return Err(Error::Unavailable {
                    msg: "OpenSearch _mget returned per-item error".into(),
                    retry_after_ms: None,
                });
            }
            let found = doc
                .get("found")
                .and_then(Value::as_bool)
                .ok_or_else(unreadable)?;
            if found {
                let Some(src_obj) = doc.get("_source").and_then(Value::as_object) else {
                    corrupted.insert(key.clone());
                    continue;
                };
                match parse_row_strict(
                    src_obj,
                    key,
                    &self.spec.key,
                    &self.spec.fields,
                    require_exact,
                ) {
                    Ok(row) => {
                        out.insert(key.clone(), row);
                    }
                    Err(Error::Hold(_) | Error::Quarantined { .. }) => {
                        // Treat a single undecodable destination document as drift so CBW Refresh
                        // overwrites it and audit reports it as mismatched instead of holding the route.
                        corrupted.insert(key.clone());
                    }
                    Err(err) => return Err(err),
                }
            }
        }
        Ok((out, corrupted))
    }

    fn validate_refresh_response(&self, body: &Value) -> Result<()> {
        let shards: Shards = body
            .get("_shards")
            .cloned()
            .ok_or_else(unreadable)
            .and_then(|s| serde_json::from_value(s).map_err(|_| unreadable()))?;
        if !shards.complete() {
            return Err(Error::Unavailable {
                msg: "OpenSearch _refresh did not complete on all shards".into(),
                retry_after_ms: None,
            });
        }
        Ok(())
    }
}

#[async_trait]
impl Target for Search {
    async fn qualify(&mut self) -> Result<TargetIdentity> {
        self.needs_qualify = true;
        self.ensure_qualified().await
    }

    async fn keys(
        &mut self,
        after: Option<&Key>,
        high: Option<&Key>,
        limit: usize,
        first_page: bool,
    ) -> Result<Vec<Key>> {
        if !check_key_bounds(after, high, self.spec.key_kind)? {
            return Ok(Vec::new());
        }
        check_page_limit(limit)?;
        self.ensure_qualified().await?;
        if first_page {
            let refresh_body = match read_json(self.post("_refresh"), "OpenSearch").await {
                Ok(b) => b,
                Err(e) => {
                    self.needs_qualify = true;
                    return Err(e);
                }
            };
            if let Err(e) = self.validate_refresh_response(&refresh_body) {
                self.needs_qualify = true;
                return Err(e);
            }
        }
        let mut range_obj = serde_json::Map::new();
        if let Some(a) = after {
            range_obj.insert("gt".into(), key_to_json(a));
        }
        if let Some(h) = high {
            range_obj.insert("lte".into(), key_to_json(h));
        }
        let query = if range_obj.is_empty() {
            json!({ "match_all": {} })
        } else {
            json!({
                "bool": {
                    "should": [
                        { "range": { (&self.spec.key): range_obj } },
                        { "bool": { "must_not": { "exists": { "field": self.spec.key } } } }
                    ],
                    "minimum_should_match": 1
                }
            })
        };
        let request = self
            .post("_search")
            .query(&[
                ("allow_partial_search_results", "false"),
                ("request_cache", "false"),
            ])
            .json(&json!({
                "query": query,
                "size": limit + 1,
                "track_total_hits": true,
                "sort": [{ (&self.spec.key): "asc" }]
            }));
        let body = match read_json(request, "OpenSearch").await {
            Ok(b) => b,
            Err(e) => {
                self.needs_qualify = true;
                return Err(e);
            }
        };
        let decoded = self.decode_page(body, limit + 1)?;
        if decoded
            .iter()
            .any(|k| after.is_some_and(|a| k <= a) || high.is_some_and(|h| k > h))
        {
            return Err(unreadable());
        }
        Ok(decoded.into_iter().take(limit).collect())
    }

    async fn lookup(&mut self, keys: &[Key]) -> Result<BTreeMap<Key, Row>> {
        let (rows, _corrupted) = self.lookup_with_corrupted(keys).await?;
        Ok(rows)
    }

    async fn lookup_with_corrupted(
        &mut self,
        keys: &[Key],
    ) -> Result<(BTreeMap<Key, Row>, BTreeSet<Key>)> {
        const MGET_CHUNK: usize = 512;
        if keys.is_empty() {
            return Ok((BTreeMap::new(), BTreeSet::new()));
        }
        for k in keys {
            if k.kind() != self.spec.key_kind {
                return Err(Error::Config("OpenSearch lookup key kind mismatch".into()));
            }
        }
        self.ensure_qualified().await?;
        let unique: Vec<Key> = keys
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let mut out = BTreeMap::new();
        let mut corrupted = BTreeSet::new();
        for chunk in unique.chunks(MGET_CHUNK) {
            let ids: Vec<String> = chunk.iter().map(key_to_id).collect();
            let req = self.post("_mget").json(&json!({ "ids": ids }));
            let body = match read_json(req, "OpenSearch").await {
                Ok(b) => b,
                Err(e) => {
                    self.needs_qualify = true;
                    return Err(e);
                }
            };
            match self.decode_mget_lookup_docs(&body, chunk) {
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
        let (bytes, expected) = self
            .build_bulk_body(&healthy)
            .map_err(Error::before_effect)?;

        // Ordinary Follow (`verify_readback == false`): strictly 1 HTTP call, NO ?refresh=wait_for.
        let bulk_req = self.build_bulk_request(bytes, verify_readback);

        // First mutating HTTP send starts here; errors from here onward are unwrapped.
        let bulk_body = match read_json(bulk_req, "OpenSearch").await {
            Ok(b) => b,
            Err(e) => {
                self.needs_qualify = true;
                return Err(e);
            }
        };
        let mut disputed = match self.parse_receipt(&bulk_body, &healthy) {
            Ok(d) => d,
            Err(e) => {
                self.needs_qualify = true;
                return Err(e);
            }
        };

        if verify_readback {
            let ids: Vec<String> = healthy.iter().map(|c| key_to_id(&c.key)).collect();
            let mget_req = self.post("_mget").json(&json!({ "ids": ids }));
            let mget_body = match read_json(mget_req, "OpenSearch").await {
                Ok(b) => b,
                Err(e) => {
                    self.needs_qualify = true;
                    return Err(e);
                }
            };
            match self.verify_mget_docs(&mget_body, &healthy, &expected) {
                Ok(d) => disputed.extend(d),
                Err(e) => {
                    self.needs_qualify = true;
                    return Err(e);
                }
            }
        }

        Ok(Self::combine_outcome(disputed, quarantined))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::tests::{demo_change, demo_table_and_route};

    fn make_search(deletes: Deletes) -> Result<Search> {
        let (route, table) = demo_table_and_route(Sink::Opensearch, deletes);
        Search::new(
            Endpoint::new("http://127.0.0.1:9200", 5000)?,
            &route,
            Spec::new(&route, &table)?,
        )
    }

    #[test]
    fn supports_hyphenated_index_multi_shard_and_replicas() -> Result<()> {
        let search = make_search(Deletes::Mirror)?;
        let body = json!({
            "orders-v2-demo": {
                "aliases": {},
                "mappings": {
                    "dynamic": "strict",
                    "properties": search.expected_properties()
                },
                "settings": {
                    "index": {
                        "number_of_shards": "5",
                        "number_of_replicas": "2",
                        "provided_name": "orders-v2-demo",
                        "uuid": "idx-uuid-1"
                    }
                }
            }
        });
        assert_eq!(search.validate_catalog(&body)?, "opensearch:idx-uuid-1");
        assert!(
            Shards {
                total: 5,
                successful: 5,
                failed: 0,
                skipped: 0
            }
            .complete()
        );
        assert!(
            !Shards {
                total: 5,
                successful: 4,
                failed: 1,
                skipped: 0
            }
            .complete()
        );
        assert!(
            !Shards {
                total: 0,
                successful: 0,
                failed: 0,
                skipped: 0
            }
            .complete()
        );

        let mut bad_dyn = body.clone();
        *bad_dyn
            .pointer_mut("/orders-v2-demo/mappings/dynamic")
            .ok_or_else(unreadable)? = json!("true");
        assert!(search.validate_catalog(&bad_dyn).is_err());

        // Read aliases attached to the concrete target index, _meta, default_pipeline,
        // text fields with multi-fields/analyzers/ignore_above are all accepted.
        let prod_body = json!({
            "orders-v2-demo": {
                "aliases": { "orders-read": {} },
                "mappings": {
                    "_meta": { "owner": "analytics" },
                    "dynamic": "strict",
                    "properties": {
                        "id": { "type": "long" },
                        "amount": { "type": "long", "coerce": false },
                        "day": { "type": "date", "format": "strict_date" },
                        "status": {
                            "type": "text",
                            "analyzer": "standard",
                            "fields": { "raw": { "type": "keyword", "ignore_above": 256 } }
                        }
                    }
                },
                "settings": {
                    "index": {
                        "number_of_shards": "3",
                        "number_of_replicas": "1",
                        "default_pipeline": "enrich",
                        "provided_name": "orders-v2-demo",
                        "uuid": "idx-uuid-prod"
                    }
                }
            }
        });
        assert_eq!(
            search.validate_catalog(&prod_body)?,
            "opensearch:idx-uuid-prod"
        );

        // Alias used as the target name (key mismatch) is still rejected.
        let alias_target = json!({
            "orders-v2-demo-backing-0001": prod_body.get("orders-v2-demo").cloned().ok_or_else(unreadable)?
        });
        assert!(search.validate_catalog(&alias_target).is_err());

        // Incompatible base field type is still rejected.
        let mut bad_ty = prod_body.clone();
        *bad_ty
            .pointer_mut("/orders-v2-demo/mappings/properties/amount/type")
            .ok_or_else(unreadable)? = json!("float");
        assert!(search.validate_catalog(&bad_ty).is_err());

        // Explicit coerce: true on long is rejected.
        let mut bad_coerce = prod_body;
        bad_coerce
            .pointer_mut("/orders-v2-demo/mappings/properties/id")
            .and_then(Value::as_object_mut)
            .ok_or_else(unreadable)?
            .insert("coerce".into(), json!(true));
        assert!(search.validate_catalog(&bad_coerce).is_err());

        // Text PK must remain sortable keyword (not text).
        let (troute, mut ttable) = demo_table_and_route(Sink::Opensearch, Deletes::Preserve);
        ttable.key_kind = KeyKind::Text;
        let tsearch = Search::new(
            Endpoint::new("http://127.0.0.1:9200", 5000)?,
            &troute,
            Spec::new(&troute, &ttable)?,
        )?;
        let bad_pk = json!({
            "orders-v2-demo": {
                "aliases": {},
                "mappings": {
                    "properties": {
                        "id": { "type": "text" },
                        "amount": { "type": "long" },
                        "day": { "type": "date" },
                        "status": { "type": "keyword", "normalizer": "lc" }
                    }
                },
                "settings": {
                    "index": {
                        "number_of_shards": "1",
                        "number_of_replicas": "0",
                        "uuid": "idx-uuid-txt"
                    }
                }
            }
        });
        assert!(tsearch.validate_catalog(&bad_pk).is_err());
        Ok(())
    }

    #[test]
    fn mget_readback_rejects_missing_field_instead_of_treating_as_null() -> Result<()> {
        let shared = make_search(Deletes::Preserve)?;
        let c_null = demo_change(7, 1, 100, None, "2026-01-01")?;
        let healthy = vec![&c_null];
        let expected = BTreeMap::from([(Key::Int(7), c_null.row.clone().ok_or_else(unreadable)?)]);

        let ok_mget = json!({
            "docs": [{
                "_index": "orders-v2-demo",
                "_id": "7",
                "found": true,
                "_source": { "id": 7, "amount": 100, "day": "2026-01-01", "status": null, "extra": "ok" }
            }]
        });
        assert!(
            shared
                .verify_mget_docs(&ok_mget, &healthy, &expected)?
                .is_empty()
        );

        let missing_status = json!({
            "docs": [{
                "_index": "orders-v2-demo",
                "_id": "7",
                "found": true,
                "_source": { "id": 7, "amount": 100, "day": "2026-01-01", "extra": "ok" }
            }]
        });
        assert_eq!(
            shared.verify_mget_docs(&missing_status, &healthy, &expected)?,
            BTreeSet::from([Key::Int(7)])
        );

        let mirror = make_search(Deletes::Mirror)?;
        assert_eq!(
            mirror.verify_mget_docs(&ok_mget, &healthy, &expected)?,
            BTreeSet::from([Key::Int(7)])
        );
        Ok(())
    }

    #[test]
    fn oversized_keyword_quarantines_only_affected_key() -> Result<()> {
        let search = make_search(Deletes::Preserve)?;
        let ok_change = demo_change(1, 1, 50, Some("ok"), "2026-01-01")?;
        let big = "a".repeat(MAX_KEYWORD_BYTES + 1);
        let bad_change = demo_change(2, 1, 50, Some(&big), "2026-01-01")?;
        let batch = [ok_change, bad_change];
        let (healthy, quarantined) = search.partition_batch(&batch)?;
        assert_eq!(healthy.len(), 1);
        assert_eq!(healthy.first().map(|c| &c.key), Some(&Key::Int(1)));
        assert_eq!(quarantined.len(), 1);
        assert_eq!(quarantined.first().map(|(k, _)| k), Some(&Key::Int(2)));
        Ok(())
    }

    #[test]
    fn bulk_request_omits_refresh_on_ordinary_follow() -> Result<()> {
        let search = make_search(Deletes::Preserve)?;
        let follow_req = search.build_bulk_request(b"{}\n".to_vec(), false).build();
        let follow_url = follow_req.map_err(|_| unreadable())?.url().to_string();
        assert_eq!(follow_url, "http://127.0.0.1:9200/orders-v2-demo/_bulk");
        assert!(!follow_url.contains("refresh"));

        let refresh_req = search.build_bulk_request(b"{}\n".to_vec(), true).build();
        let refresh_url = refresh_req.map_err(|_| unreadable())?.url().to_string();
        assert_eq!(
            refresh_url,
            "http://127.0.0.1:9200/orders-v2-demo/_bulk?refresh=wait_for"
        );
        Ok(())
    }

    #[test]
    fn decode_page_enforces_strict_ascending_and_multi_shard_complete() -> Result<()> {
        let search = make_search(Deletes::Mirror)?;
        let hit = |k: i64| {
            json!({
                "_index": "orders-v2-demo",
                "_id": k.to_string(),
                "_source": { "id": k },
                "sort": [k]
            })
        };
        let page = json!({
            "timed_out": false,
            "terminated_early": false,
            "_shards": { "total": 3, "successful": 3, "failed": 0, "skipped": 0 },
            "hits": { "total": { "value": 2, "relation": "eq" }, "hits": [hit(10), hit(20)] }
        });
        assert_eq!(
            search.decode_page(page, 3)?,
            vec![Key::Int(10), Key::Int(20)]
        );
        Ok(())
    }

    fn make_uuid_search(deletes: Deletes) -> Result<Search> {
        let (route, mut table) = demo_table_and_route(Sink::Opensearch, deletes);
        table.key_kind = KeyKind::Uuid;
        Search::new(
            Endpoint::new("http://127.0.0.1:9200", 5000)?,
            &route,
            Spec::new(&route, &table)?,
        )
    }

    #[test]
    fn rejects_non_canonical_uuid_id_in_search_and_mget() -> Result<()> {
        let search = make_uuid_search(Deletes::Mirror)?;
        let raw_upper = "550E8400-E29B-41D4-A716-446655440000";
        let raw_lower = "550e8400-e29b-41d4-a716-446655440000";
        let page_upper = json!({
            "timed_out": false,
            "terminated_early": false,
            "_shards": { "total": 1, "successful": 1, "failed": 0, "skipped": 0 },
            "hits": {
                "total": { "value": 1, "relation": "eq" },
                "hits": [{
                    "_index": "orders-v2-demo",
                    "_id": raw_upper,
                    "_source": { "id": raw_lower },
                    "sort": [raw_lower]
                }]
            }
        });
        assert!(matches!(
            search.decode_page(page_upper, 2),
            Err(Error::Hold(_))
        ));

        let key = Key::parse(KeyKind::Uuid, raw_lower)?;
        let ch = Change {
            key: key.clone(),
            ord: 1,
            row: None,
        };
        let mget_upper = json!({
            "docs": [{
                "_index": "orders-v2-demo",
                "_id": raw_upper,
                "found": false
            }]
        });
        assert!(matches!(
            search.verify_mget_docs(&mget_upper, &[&ch], &BTreeMap::new()),
            Err(Error::Hold(_))
        ));
        Ok(())
    }

    #[test]
    fn bulk_transient_statuses_and_mget_errors_classify_unavailable() -> Result<()> {
        let search = make_search(Deletes::Preserve)?;
        let ch = demo_change(7, 1, 100, Some("ok"), "2026-01-01")?;
        for code in [408, 429, 500, 502, 503, 504] {
            let receipt = json!({
                "errors": true,
                "items": [{
                    "update": {
                        "_index": "orders-v2-demo",
                        "_id": "7",
                        "status": code,
                        "error": { "type": "transient" }
                    }
                }]
            });
            assert!(matches!(
                search.parse_receipt(&receipt, &[&ch]),
                Err(Error::Unavailable { .. })
            ));
        }

        let permanent = json!({
            "errors": true,
            "items": [{
                "update": {
                    "_index": "orders-v2-demo",
                    "_id": "7",
                    "status": 400,
                    "error": { "type": "mapper_parsing_exception" }
                }
            }]
        });
        assert!(matches!(
            search.parse_receipt(&permanent, &[&ch]),
            Err(Error::Hold(_))
        ));

        let mget_err = json!({
            "docs": [{
                "_index": "orders-v2-demo",
                "_id": "7",
                "error": { "type": "unavailable_shards_exception" }
            }]
        });
        let expected = BTreeMap::from([(Key::Int(7), ch.row.clone().ok_or_else(unreadable)?)]);
        assert!(matches!(
            search.verify_mget_docs(&mget_err, &[&ch], &expected),
            Err(Error::Unavailable { .. })
        ));
        Ok(())
    }

    #[tokio::test]
    #[ignore = "binds loopback mock HTTP server"]
    async fn keys_issues_pre_walk_refresh_on_first_page_even_with_after() -> Result<()> {
        use std::sync::{Arc, Mutex};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let url = format!("http://{addr}");
        let paths: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let paths_bg = Arc::clone(&paths);
        let (route, table) = demo_table_and_route(Sink::Opensearch, Deletes::Mirror);
        let spec = Spec::new(&route, &table)?;
        let search_template = Search::new(Endpoint::new(&url, 5000)?, &route, spec.clone())?;
        let catalog_body = json!({
            "orders-v2-demo": {
                "aliases": {},
                "mappings": {
                    "dynamic": "strict",
                    "properties": search_template.expected_properties()
                },
                "settings": {
                    "index": {
                        "number_of_shards": "1",
                        "number_of_replicas": "0",
                        "provided_name": "orders-v2-demo",
                        "uuid": "idx-uuid-refresh"
                    }
                }
            }
        })
        .to_string();

        let task = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = vec![0u8; 8192];
                let Ok(n) = stream.read(&mut buf).await else {
                    break;
                };
                let req = String::from_utf8_lossy(buf.get(..n).unwrap_or_default());
                let first_line = req.lines().next().unwrap_or_default().to_owned();
                let target = first_line
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or_default()
                    .to_owned();
                if let Ok(mut guard) = paths_bg.lock() {
                    guard.push(target.clone());
                }
                let body = if target == "/orders-v2-demo" {
                    catalog_body.clone()
                } else if target == "/orders-v2-demo/_refresh" {
                    json!({ "_shards": { "total": 1, "successful": 1, "failed": 0 } }).to_string()
                } else {
                    json!({
                        "timed_out": false,
                        "terminated_early": false,
                        "_shards": { "total": 1, "successful": 1, "failed": 0, "skipped": 0 },
                        "hits": { "total": { "value": 0, "relation": "eq" }, "hits": [] }
                    })
                    .to_string()
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let mut search = Search::new(Endpoint::new(&url, 5000)?, &route, spec)?;
        let _ = search.keys(Some(&Key::Int(6)), None, 10, true).await?;
        let _ = search.keys(Some(&Key::Int(10)), None, 10, false).await?;
        task.abort();

        let recorded = paths.lock().map_err(|_| unreadable())?.clone();
        assert_eq!(recorded.len(), 4);
        assert_eq!(
            recorded.first().map(String::as_str),
            Some("/orders-v2-demo")
        );
        assert_eq!(
            recorded.get(1).map(String::as_str),
            Some("/orders-v2-demo/_refresh")
        );
        assert!(
            recorded
                .get(2)
                .is_some_and(|p| p.starts_with("/orders-v2-demo/_search"))
        );
        assert!(
            recorded
                .get(3)
                .is_some_and(|p| p.starts_with("/orders-v2-demo/_search"))
        );
        Ok(())
    }

    #[test]
    fn mixed_outcome_preserves_both_disputed_and_quarantined() -> Result<()> {
        let out = Search::combine_outcome(
            BTreeSet::from([Key::Int(1)]),
            vec![(Key::Int(2), "oversized keyword".into())],
        );
        assert_eq!(
            out,
            ApplyOutcome::Mixed {
                disputed: vec![Key::Int(1)],
                observed_high: None,
                quarantined: vec![(Key::Int(2), "oversized keyword".into())],
            }
        );

        let search = make_search(Deletes::Preserve)?;
        let mget = json!({
            "docs": [
                {
                    "_index": "orders-v2-demo",
                    "_id": "7",
                    "found": true,
                    "_source": { "id": 7, "amount": 100, "day": "2026-01-01", "status": null, "extra": "ok" }
                },
                {
                    "_index": "orders-v2-demo",
                    "_id": "8",
                    "found": false
                }
            ]
        });
        let (rows, corrupted) =
            search.decode_mget_lookup_docs(&mget, &[Key::Int(7), Key::Int(8)])?;
        assert_eq!(rows.len(), 1);
        assert!(corrupted.is_empty());
        assert_eq!(
            rows.get(&Key::Int(7)).map(|r| &r.vals),
            Some(&vec![
                Val::Int(100),
                Val::Date(parse_strict_date("2026-01-01")?),
                Val::Null
            ])
        );
        // H7: missing mapped field in an existing OpenSearch doc is reported as corrupted, not Hold.
        let mirror_search = make_search(Deletes::Mirror)?;
        let bad_doc = json!({
            "docs": [
                {
                    "_index": "orders-v2-demo",
                    "_id": "7",
                    "found": true,
                    "_source": { "id": 7, "amount": 100 }
                },
                {
                    "_index": "orders-v2-demo",
                    "_id": "8",
                    "found": true,
                    "_source": { "id": 8, "amount": 200, "day": "2026-01-02", "status": "ok" }
                }
            ]
        });
        let (ok_rows, bad_keys) =
            mirror_search.decode_mget_lookup_docs(&bad_doc, &[Key::Int(7), Key::Int(8)])?;
        assert_eq!(ok_rows.len(), 1);
        assert!(ok_rows.contains_key(&Key::Int(8)));
        assert_eq!(bad_keys, BTreeSet::from([Key::Int(7)]));
        let item_err = json!({
            "docs": [{ "_index": "orders-v2-demo", "_id": "7", "error": { "type": "unavailable" } }]
        });
        assert!(matches!(
            search.decode_mget_lookup_docs(&item_err, &[Key::Int(7)]),
            Err(Error::Unavailable { .. })
        ));
        Ok(())
    }
}
