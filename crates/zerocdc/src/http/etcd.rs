//! Read-only etcd v3 HTTP/JSON gRPC-gateway source adapter for ZeroCDC.
//! Uses `base64::engine::general_purpose::STANDARD`, keeps `serializable: false`,
//! pins `header.cluster_id`, and rejects `more: true` on empty probes.

use super::*;
use crate::{Snapshot, Source, SourceIdentity, TableStats};
use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;

const TXN_CHUNK: usize = 64;
const SIGN_BIT: u64 = 1_u64 << 63;

fn b64_encode(input: &[u8]) -> String {
    STANDARD.encode(input)
}

fn b64_decode(input: &str) -> Result<Vec<u8>> {
    STANDARD
        .decode(input)
        .map_err(|_| hold("etcd returned invalid base64 payload"))
}

fn prefix(table_name: &str) -> String {
    format!("{table_name}/")
}

fn prefix_end(table_name: &str) -> String {
    // ASCII '/' (0x2f) + 1 == '0' (0x30), covering the entire "<table_name>/" prefix.
    format!("{table_name}0")
}

fn encode_key(table_name: &str, key: &Key) -> String {
    match key {
        Key::Int(v) => {
            let order = (*v as u64) ^ SIGN_BIT;
            format!("{table_name}/{order:016x}")
        }
        Key::Uuid(b) => format!("{table_name}/{}", Uuid::from_bytes(*b).hyphenated()),
        Key::Text(s) => format!("{table_name}/{s}"),
    }
}

/// Exact lexicographic successor key strictly greater than `key`, or `None` at domain max.
fn successor_key(table_name: &str, key: &Key) -> Option<String> {
    match key {
        Key::Int(i64::MAX) => None,
        Key::Int(v) => {
            let next = ((*v as u64) ^ SIGN_BIT).checked_add(1)?;
            Some(format!("{table_name}/{next:016x}"))
        }
        Key::Uuid(b) => {
            let next = u128::from_be_bytes(*b).checked_add(1)?;
            Some(format!(
                "{table_name}/{}",
                Uuid::from_bytes(next.to_be_bytes()).hyphenated()
            ))
        }
        Key::Text(s) => Some(format!("{table_name}/{s}\0")),
    }
}

fn range_bounds(
    table_name: &str,
    after: Option<&Key>,
    high: Option<&Key>,
) -> Option<(String, String)> {
    let start = match after {
        None => prefix(table_name),
        Some(a) => successor_key(table_name, a)?,
    };
    let end = match high {
        None => prefix_end(table_name),
        Some(h) => successor_key(table_name, h).unwrap_or_else(|| prefix_end(table_name)),
    };
    if start >= end {
        return None;
    }
    Some((start, end))
}

fn decode_key(table_name: &str, kind: KeyKind, raw: &str) -> Result<Key> {
    let pfx = prefix(table_name);
    let suffix = raw
        .strip_prefix(&pfx)
        .ok_or_else(|| hold("etcd returned key outside table prefix"))?;
    match kind {
        KeyKind::Int => {
            if suffix.len() != 16
                || !suffix
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                return Err(hold(
                    "etcd int key must be 16 lowercase hex chars under table prefix",
                ));
            }
            let ordered =
                u64::from_str_radix(suffix, 16).map_err(|_| hold("etcd key hex decode failed"))?;
            Ok(Key::Int((ordered ^ SIGN_BIT) as i64))
        }
        KeyKind::Uuid => {
            let u = Uuid::parse_str(suffix).map_err(|_| hold("etcd uuid key decode failed"))?;
            if u.hyphenated().to_string() != suffix {
                return Err(hold("etcd uuid key must be lowercase hyphenated"));
            }
            Ok(Key::Uuid(*u.as_bytes()))
        }
        KeyKind::Text => Ok(Key::Text(suffix.to_owned())),
    }
}

fn parse_u64_field(
    obj: &serde_json::Map<String, Value>,
    name: &str,
    default_zero: bool,
) -> Result<u64> {
    match obj.get(name) {
        None if default_zero => Ok(0),
        Some(Value::String(s)) if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) => s
            .parse::<u64>()
            .map_err(|_| hold("etcd proto3 integer out of u64 range")),
        Some(Value::Number(n)) => n
            .as_u64()
            .ok_or_else(|| hold("etcd proto3 integer invalid")),
        _ => Err(Error::Hold(format!("etcd response missing valid {name}"))),
    }
}

fn parse_header(body: &Value) -> Result<(String, u64)> {
    let header = body
        .get("header")
        .and_then(Value::as_object)
        .ok_or_else(|| hold("etcd response missing header"))?;
    let cluster_id = parse_u64_field(header, "cluster_id", false)?;
    let revision = parse_u64_field(header, "revision", false)?;
    if cluster_id == 0 || revision == 0 {
        return Err(hold("etcd header cluster_id and revision must be positive"));
    }
    Ok((cluster_id.to_string(), revision))
}

fn classify_etcd_error(status: StatusCode, headers: &HeaderMap, bytes: &[u8]) -> Error {
    let text = serde_json::from_slice::<Value>(bytes)
        .ok()
        .and_then(|v| {
            v.get("message")
                .or_else(|| v.get("error"))
                .and_then(Value::as_str)
                .map(str::to_ascii_lowercase)
        })
        .unwrap_or_default();
    if text.contains("compacted")
        || text.contains("leader")
        || text.contains("timeout")
        || text.contains("deadline")
        || text.contains("unavailable")
        || text.contains("too many requests")
        || text.contains("etcdserver: request timed out")
    {
        return Error::Unavailable {
            msg: format!("etcd transient error (HTTP {})", status.as_u16()),
            retry_after_ms: parse_retry_after_ms(headers),
        };
    }
    if text.contains("unauthenticated")
        || text.contains("permission denied")
        || text.contains("invalid auth token")
        || text.contains("user name is empty")
    {
        return Error::Hold(format!("etcd auth failure (HTTP {})", status.as_u16()));
    }
    classify_http_status(status, headers, "etcd")
}

fn validate_probe_empty_guard(kvs: &[Value], more: bool, count: u64) -> Result<()> {
    if kvs.is_empty() && more {
        return Err(hold("etcd empty probe returned more=true"));
    }
    if kvs.is_empty() && count > 0 {
        return Err(hold("etcd empty probe returned contradictory count > 0"));
    }
    Ok(())
}

fn parse_range_kvs_with_guard(body: &Value) -> Result<(Vec<Value>, bool)> {
    let obj = body
        .as_object()
        .ok_or_else(|| hold("etcd range response must be an object"))?;
    let kvs = match obj.get("kvs") {
        None => Vec::new(),
        Some(Value::Array(arr)) => arr.clone(),
        Some(_) => return Err(hold("etcd kvs field must be an array")),
    };
    let more = match obj.get("more") {
        None => false,
        Some(Value::Bool(flag)) => *flag,
        Some(_) => return Err(hold("etcd more field must be a boolean")),
    };
    let count = parse_u64_field(obj, "count", true)?;
    validate_probe_empty_guard(&kvs, more, count)?;
    Ok((kvs, more))
}

pub(super) struct EtcdSource {
    endpoint: Endpoint,
    table: Table,
    bound_cluster_id: String,
    lineage: String,
    schema_hash: String,
}

impl EtcdSource {
    pub(super) async fn connect(endpoint: Endpoint, table: &Table) -> Result<Self> {
        let schema_hash = mapped_columns_hash(table);
        let mut src = Self {
            endpoint,
            table: table.clone(),
            bound_cluster_id: String::new(),
            lineage: String::new(),
            schema_hash,
        };
        src.qualify().await?;
        Ok(src)
    }

    async fn post_json(&self, path: &str, body: &Value) -> Result<(String, u64, Value)> {
        let req = self
            .endpoint
            .apply_auth(self.endpoint.client.post(self.endpoint.path(path)))
            .json(body);
        let (status, headers, bytes) = send_bytes(req, "etcd").await?;
        if status != StatusCode::OK {
            return Err(classify_etcd_error(status, &headers, &bytes));
        }
        let parsed: Value =
            serde_json::from_slice(&bytes).map_err(|_| hold("etcd returned malformed JSON"))?;
        let (cluster_id, revision) = parse_header(&parsed)?;
        if !self.bound_cluster_id.is_empty() && cluster_id != self.bound_cluster_id {
            return Err(hold("etcd cluster_id changed mid-session"));
        }
        Ok((cluster_id, revision, parsed))
    }

    fn decode_kv_key(&self, kv: &Value) -> Result<Key> {
        let b64 = kv
            .get("key")
            .and_then(Value::as_str)
            .ok_or_else(|| hold("etcd kv missing key"))?;
        let bytes = b64_decode(b64)?;
        let raw = std::str::from_utf8(&bytes).map_err(|_| hold("etcd key is not valid UTF-8"))?;
        decode_key(&self.table.name, self.table.key_kind, raw)
    }

    fn decode_kv_row(&self, kv: &Value) -> Result<Row> {
        let key = self.decode_kv_key(kv)?;
        let val_b64 = kv
            .get("value")
            .and_then(Value::as_str)
            .ok_or_else(|| hold("etcd kv missing value"))?;
        let bytes = b64_decode(val_b64)?;
        let val: Value =
            serde_json::from_slice(&bytes).map_err(|_| hold("etcd value is not valid JSON"))?;
        let obj = val
            .as_object()
            .ok_or_else(|| hold("etcd value must be a JSON object"))?;
        parse_row_strict(obj, &key, &self.table.key, &self.table.columns, false)
    }

    async fn probe_first(&self) -> Result<(String, u64, Vec<Value>, bool)> {
        let start = prefix(&self.table.name);
        let end = prefix_end(&self.table.name);
        let req = json!({
            "key": b64_encode(start.as_bytes()),
            "range_end": b64_encode(end.as_bytes()),
            "limit": "1",
            "keys_only": true,
            "serializable": false
        });
        let (cluster_id, rev, body) = self.post_json("/v3/kv/range", &req).await?;
        let (kvs, more) = parse_range_kvs_with_guard(&body)?;
        Ok((cluster_id, rev, kvs, more))
    }

    fn parse_page_body(
        &self,
        body: &Value,
        after: Option<&Key>,
        high: Option<&Key>,
        limit: usize,
    ) -> Result<Vec<Row>> {
        let (kvs, more) = parse_range_kvs_with_guard(body)?;
        if kvs.len() > limit {
            return Err(hold("etcd returned more rows than requested limit"));
        }
        if more && kvs.len() < limit {
            return Err(hold("etcd returned truncated short page (more=true)"));
        }
        let mut prev: Option<Key> = None;
        let mut rows = Vec::with_capacity(kvs.len());
        for kv in &kvs {
            let row = self.decode_kv_row(kv)?;
            if after.is_some_and(|a| &row.key <= a) || high.is_some_and(|h| &row.key > h) {
                return Err(hold("etcd page returned key outside requested range"));
            }
            if prev.as_ref().is_some_and(|p| &row.key <= p) {
                return Err(hold("etcd page keys are not strictly ascending"));
            }
            prev = Some(row.key.clone());
            rows.push(row);
        }
        Ok(rows)
    }

    fn parse_txn_chunk(&self, chunk: &[Key], body: &Value) -> Result<Vec<Row>> {
        let responses = match body.get("responses") {
            Some(Value::Array(arr)) => arr,
            _ => return Err(hold("etcd txn response missing responses array")),
        };
        if responses.len() != chunk.len() {
            return Err(hold("etcd txn response length mismatch"));
        }
        let mut rows = Vec::new();
        for (expected_key, item) in chunk.iter().zip(responses.iter()) {
            let range = item
                .get("response_range")
                .and_then(Value::as_object)
                .ok_or_else(|| hold("etcd txn item response_range must be an object"))?;
            if let Some(header_val) = range.get("header") {
                let h = header_val
                    .as_object()
                    .ok_or_else(|| hold("etcd txn response header must be an object"))?;
                if h.contains_key("revision") {
                    parse_u64_field(h, "revision", false)?;
                }
                if h.contains_key("cluster_id") {
                    let cid = parse_u64_field(h, "cluster_id", false)?.to_string();
                    if cid != self.bound_cluster_id {
                        return Err(hold("etcd txn response cluster_id mismatch"));
                    }
                }
            }
            match range.get("more") {
                None | Some(Value::Bool(false)) => {}
                Some(_) => return Err(hold("etcd txn single-key lookup returned more=true")),
            }
            let kvs = match range.get("kvs") {
                None => &[][..],
                Some(Value::Array(arr)) => arr.as_slice(),
                Some(_) => return Err(hold("etcd txn range kvs must be an array")),
            };
            if kvs.len() > 1 {
                return Err(hold("etcd txn range item returned multiple kvs"));
            }
            if range.contains_key("count")
                && parse_u64_field(range, "count", false)? != kvs.len() as u64
            {
                return Err(hold("etcd txn range count does not match kvs length"));
            }
            if let Some(kv) = kvs.first() {
                let row = self.decode_kv_row(kv)?;
                if &row.key != expected_key {
                    return Err(hold("etcd txn lookup returned unexpected key"));
                }
                rows.push(row);
            }
        }
        Ok(rows)
    }
}

#[async_trait]
impl Source for EtcdSource {
    async fn qualify(&mut self) -> Result<SourceIdentity> {
        let (cluster_id, _rev, kvs, _more) = self.probe_first().await?;
        if let Some(first) = kvs.first() {
            self.decode_kv_key(first)?;
        }
        if !self.bound_cluster_id.is_empty() && cluster_id != self.bound_cluster_id {
            return Err(hold("etcd cluster_id changed"));
        }
        if self.lineage.is_empty() {
            self.lineage = format!("etcd1:{cluster_id}:{}:{}", self.table.name, self.table.key);
            self.bound_cluster_id = cluster_id;
        }
        Ok(SourceIdentity {
            lineage: self.lineage.clone(),
            schema_hash: Some(self.schema_hash.clone()),
            lineage_restricted: false,
            snapshot_atomic_lookup: true,
            col_formats: BTreeMap::new(),
            endpoint_id: None,
        })
    }

    async fn upper(&mut self, after: Option<&Key>, high: Option<&Key>) -> Result<Option<Key>> {
        if !check_key_bounds(after, high, self.table.key_kind)? {
            return Ok(None);
        }
        let Some((start, end)) = range_bounds(&self.table.name, after, high) else {
            return Ok(None);
        };
        let req = json!({
            "key": b64_encode(start.as_bytes()),
            "range_end": b64_encode(end.as_bytes()),
            "sort_order": "DESCEND",
            "sort_target": "KEY",
            "limit": "1",
            "keys_only": true,
            "serializable": false
        });
        let (_, _, body) = self.post_json("/v3/kv/range", &req).await?;
        let (kvs, _more) = parse_range_kvs_with_guard(&body)?;
        if kvs.len() > 1 {
            return Err(hold("etcd upper returned multiple keys"));
        }
        let Some(first) = kvs.first() else {
            return Ok(None);
        };
        let key = self.decode_kv_key(first)?;
        if after.is_some_and(|a| &key <= a) || high.is_some_and(|h| &key > h) {
            return Err(hold("etcd upper returned key outside requested range"));
        }
        Ok(Some(key))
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
        let Some((start, end)) = range_bounds(&self.table.name, after, high) else {
            return Ok(Vec::new());
        };
        let req = json!({
            "key": b64_encode(start.as_bytes()),
            "range_end": b64_encode(end.as_bytes()),
            "limit": limit.to_string(),
            "serializable": false
        });
        let (_, _, body) = self.post_json("/v3/kv/range", &req).await?;
        self.parse_page_body(&body, after, high, limit)
    }

    async fn lookup(&mut self, keys: &[Key]) -> Result<Snapshot> {
        for k in keys {
            if k.kind() != self.table.key_kind {
                return Err(Error::Config("etcd lookup key kind mismatch".into()));
            }
        }
        let (_cid, rev, kvs, _more) = self.probe_first().await?;
        if let Some(first) = kvs.first() {
            self.decode_kv_key(first)?;
        }
        let nonempty = !kvs.is_empty();
        if !nonempty || keys.is_empty() {
            return Ok(Snapshot {
                rows: BTreeMap::new(),
                nonempty,
                quarantined: Vec::new(),
            });
        }
        let unique: Vec<Key> = keys
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let rev_str = rev.to_string();
        let mut rows = BTreeMap::new();
        for chunk in unique.chunks(TXN_CHUNK) {
            let ops: Vec<Value> = chunk
                .iter()
                .map(|k| {
                    json!({
                        "request_range": {
                            "key": b64_encode(encode_key(&self.table.name, k).as_bytes()),
                            "revision": rev_str,
                            "serializable": false
                        }
                    })
                })
                .collect();
            let req = json!({
                "compare": [],
                "success": ops,
                "failure": []
            });
            let (_, _, body) = self.post_json("/v3/kv/txn", &req).await?;
            for row in self.parse_txn_chunk(chunk, &body)? {
                rows.insert(row.key.clone(), row);
            }
        }
        Ok(Snapshot {
            rows,
            nonempty,
            quarantined: Vec::new(),
        })
    }

    async fn table_stats(&mut self) -> Result<TableStats> {
        let start = prefix(&self.table.name);
        let end = prefix_end(&self.table.name);
        let req = json!({
            "key": b64_encode(start.as_bytes()),
            "range_end": b64_encode(end.as_bytes()),
            "count_only": true,
            "serializable": false
        });
        let (_, _, body) = self.post_json("/v3/kv/range", &req).await?;
        let obj = body
            .as_object()
            .ok_or_else(|| hold("etcd range response must be an object"))?;
        let count = parse_u64_field(obj, "count", true)?;
        Ok(TableStats {
            est_rows: Some(count),
            rel_bytes: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn demo_table() -> Table {
        Table {
            name: "app.orders".into(),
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

    fn make_source() -> Result<EtcdSource> {
        let table = demo_table();
        let schema_hash = mapped_columns_hash(&table);
        Ok(EtcdSource {
            endpoint: Endpoint::new("http://127.0.0.1:2379", 5000)?,
            table,
            bound_cluster_id: "42".into(),
            lineage: "etcd1:42:app.orders:id".into(),
            schema_hash,
        })
    }

    #[test]
    fn base64_uses_standard_engine_and_rejects_contradictory_empty_probes() -> Result<()> {
        assert_eq!(b64_decode(&b64_encode(b"\x00\xff\x80"))?, b"\x00\xff\x80");
        assert!(b64_decode("!!!!").is_err());
        assert!(validate_probe_empty_guard(&[], false, 0).is_ok());
        assert!(validate_probe_empty_guard(&[], true, 0).is_err());
        assert!(validate_probe_empty_guard(&[], false, 3).is_err());
        assert!(validate_probe_empty_guard(&[json!({})], true, 5).is_ok());
        assert!(
            parse_range_kvs_with_guard(&json!({"kvs": [], "more": false, "count": "2"})).is_err()
        );
        assert!(parse_range_kvs_with_guard(&json!({"more": false, "count": 1})).is_err());
        assert_eq!(
            parse_range_kvs_with_guard(&json!({"more": false, "count": "0"}))?
                .0
                .len(),
            0
        );
        Ok(())
    }

    #[test]
    fn signed_i64_uuid_and_text_keys_order_strictly() -> Result<()> {
        let ints = [i64::MIN, -1, 0, 1, i64::MAX];
        let enc: Vec<String> = ints
            .iter()
            .map(|&v| encode_key("app.orders", &Key::Int(v)))
            .collect();
        for pair in enc.windows(2) {
            if let [a, b] = pair {
                assert!(a < b);
            }
        }
        for (&v, s) in ints.iter().zip(&enc) {
            assert_eq!(decode_key("app.orders", KeyKind::Int, s)?, Key::Int(v));
        }
        assert_eq!(successor_key("app.orders", &Key::Int(i64::MAX)), None);
        assert_eq!(
            successor_key("app.orders", &Key::Int(-1)),
            Some("app.orders/8000000000000000".into())
        );

        let u = [0x11; 16];
        let u_enc = encode_key("app.orders", &Key::Uuid(u));
        assert_eq!(
            decode_key("app.orders", KeyKind::Uuid, &u_enc)?,
            Key::Uuid(u)
        );
        assert_eq!(
            decode_key(
                "app.orders",
                KeyKind::Text,
                &encode_key("app.orders", &Key::Text("abc".into()))
            )?,
            Key::Text("abc".into())
        );
        Ok(())
    }

    #[test]
    fn compaction_and_txn_checks_behave_safely() -> Result<()> {
        let src = make_source()?;
        assert!(matches!(
            classify_etcd_error(
                StatusCode::BAD_REQUEST,
                &HeaderMap::new(),
                br#"{"message":"etcdserver: mvcc: required revision has been compacted"}"#,
            ),
            Error::Unavailable { .. }
        ));
        let row_json = json!({"id": 5, "amount": 12, "status": "open", "day": "2026-01-01"});
        let kv = json!({
            "key": b64_encode(encode_key("app.orders", &Key::Int(5)).as_bytes()),
            "value": b64_encode(row_json.to_string().as_bytes())
        });
        let ok_txn = json!({
            "header": { "cluster_id": "42", "revision": "7" },
            "responses": [{ "response_range": { "header": { "revision": "7" }, "kvs": [kv] } }]
        });
        assert_eq!(src.parse_txn_chunk(&[Key::Int(5)], &ok_txn)?.len(), 1);
        let bad_cid = json!({
            "responses": [{ "response_range": { "header": { "cluster_id": "99", "revision": "7" } } }]
        });
        assert!(src.parse_txn_chunk(&[Key::Int(5)], &bad_cid).is_err());
        Ok(())
    }

    #[test]
    fn parse_page_body_rejects_contradictory_empty_count() -> Result<()> {
        let src = make_source()?;
        let bad = json!({
            "header": { "cluster_id": "42", "revision": "7" },
            "count": "1",
            "kvs": [],
            "more": false
        });
        assert!(matches!(
            src.parse_page_body(&bad, None, None, 10),
            Err(Error::Hold(_))
        ));
        let ok = json!({
            "header": { "cluster_id": "42", "revision": "7" },
            "count": "0",
            "kvs": [],
            "more": false
        });
        assert!(src.parse_page_body(&ok, None, None, 10)?.is_empty());
        Ok(())
    }
}
