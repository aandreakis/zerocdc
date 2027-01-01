//! HTTP adapters for ZeroCDC targets (OpenSearch, ClickHouse) and optional
//! extra sources (etcd v3 gRPC-gateway, REST/JSON HTTP API).

#[cfg(feature = "extra-sources")]
mod api_source;
mod clickhouse;
#[cfg(feature = "extra-sources")]
mod etcd;
mod opensearch;

use crate::codec::{
    Key, KeyKind, Row, Val, canonical_decimal, canonical_json, date_to_days, days_to_date,
};
use crate::config::{Deletes, Engine, Hub, Route, Sink, SourceConfig, Table, sql_identifier};
use crate::tls::{load_ca_certs, load_system_ca_certs, validate_http_url};
use crate::{Change, Error, Field, Result, Source, Target};
use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, Utc};
use reqwest::{Certificate, Client, RequestBuilder, StatusCode, header::HeaderMap};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::Duration;
use url::Url;
use uuid::Uuid;

pub(crate) const MAX_BYTES: usize = 32 * 1024 * 1024;
pub(crate) const MAX_ROWS: usize = 4096;
pub(crate) const MAX_KEYWORD_BYTES: usize = 32_766;
pub(crate) const MAX_OS_ID_BYTES: usize = 512;
pub(crate) const MAX_RETRY_AFTER_MS: u64 = 60_000;

pub(crate) type PartitionedBatch<'a> = (Vec<&'a Change>, Vec<(Key, String)>);

pub async fn source(
    config: &SourceConfig,
    table: &Table,
    hub: &Hub,
    url: &str,
) -> Result<Box<dyn Source>> {
    match config.kind {
        #[cfg(feature = "extra-sources")]
        Engine::Etcd => {
            let endpoint = Endpoint::new_with_opts(
                url,
                hub.timeout_ms,
                config.allow_insecure,
                config.ca_cert.as_deref(),
            )?;
            Ok(Box::new(etcd::EtcdSource::connect(endpoint, table).await?))
        }
        #[cfg(feature = "extra-sources")]
        Engine::Http => {
            let endpoint = Endpoint::new_with_opts(
                url,
                hub.timeout_ms,
                config.allow_insecure,
                config.ca_cert.as_deref(),
            )?;
            Ok(Box::new(
                api_source::ApiSource::connect(endpoint, table, hub.page_rows).await?,
            ))
        }
        #[cfg(not(feature = "extra-sources"))]
        Engine::Etcd | Engine::Http => {
            let _ = (table, hub, url);
            Err(Error::Config("extra-sources feature is disabled".into()))
        }
        Engine::Postgres | Engine::Mysql => {
            Err(Error::Config("SQL engines use the SQL adapter".into()))
        }
    }
}

pub async fn target(route: &Route, table: &Table, url: &str) -> Result<Box<dyn Target>> {
    let spec = Spec::new(route, table)?;
    let endpoint =
        Endpoint::new_with_opts(url, 30_000, route.allow_insecure, route.ca_cert.as_deref())?;
    match route.sink {
        Sink::Opensearch => Ok(Box::new(opensearch::Search::new(endpoint, route, spec)?)),
        Sink::Clickhouse => Ok(Box::new(clickhouse::Warehouse::new(endpoint, route, spec)?)),
        Sink::Postgres => Err(Error::Config("PostgreSQL uses the SQL adapter".into())),
    }
}

pub(crate) fn hold(reason: &str) -> Error {
    Error::Hold(reason.into())
}

pub(crate) fn unreadable() -> Error {
    hold("incomplete or malformed HTTP response")
}

pub(crate) fn check_page_limit(limit: usize) -> Result<()> {
    if !(1..=MAX_ROWS).contains(&limit) {
        return Err(Error::Config("invalid HTTP page limit".into()));
    }
    Ok(())
}

pub(crate) fn check_key_bounds(
    after: Option<&Key>,
    high: Option<&Key>,
    expected: KeyKind,
) -> Result<bool> {
    if after.is_some_and(|k| k.kind() != expected) || high.is_some_and(|k| k.kind() != expected) {
        return Err(Error::Config("key kind does not match table schema".into()));
    }
    if let (Some(a), Some(h)) = (after, high)
        && a >= h
    {
        return Ok(false);
    }
    Ok(true)
}

#[derive(Clone)]
pub(crate) struct Spec {
    pub key: String,
    pub key_kind: KeyKind,
    pub fields: BTreeMap<String, Field>,
    pub deletes: Deletes,
}

impl Spec {
    pub(crate) fn new(route: &Route, table: &Table) -> Result<Self> {
        if route.deletes == Deletes::Mirror && route.removal_limit.unwrap_or_default() == 0 {
            return Err(Error::Config(
                "mirror deletes require a positive removal_limit".into(),
            ));
        }
        if let Some(selected) = &route.columns {
            let mut seen = BTreeSet::new();
            if selected.is_empty()
                || selected
                    .iter()
                    .any(|c| !table.columns.contains_key(c) || !seen.insert(c.as_str()))
            {
                return Err(Error::Config(
                    "route columns must be a nonempty unique subset of table columns".into(),
                ));
            }
        }
        let fields = route.effective_columns(table);
        if !sql_identifier(&table.key)
            || fields.is_empty()
            || table.columns.contains_key(&table.key)
            || !table.columns.keys().all(|name| sql_identifier(name))
        {
            return Err(Error::Config("invalid HTTP projection".into()));
        }
        Ok(Self {
            key: table.key.clone(),
            key_kind: table.key_kind,
            fields,
            deletes: route.deletes,
        })
    }
}

pub(crate) struct Endpoint {
    pub url: Url,
    base_path: String,
    pub client: Client,
    auth: Option<(String, Option<String>)>,
}

impl Endpoint {
    #[cfg(test)]
    pub(crate) fn new(raw: &str, timeout_ms: u64) -> Result<Self> {
        Self::new_with_opts(raw, timeout_ms, false, None)
    }

    pub(crate) fn new_with_opts(
        raw: &str,
        timeout_ms: u64,
        allow_insecure: bool,
        ca_cert: Option<&Path>,
    ) -> Result<Self> {
        let mut url = validate_http_url(raw, allow_insecure)?;
        let auth = if !url.username().is_empty() || url.password().is_some() {
            let user = url.username().to_owned();
            let pass = url.password().map(str::to_owned);
            url.set_username("")
                .map_err(|_| Error::Config("failed to strip URL username".into()))?;
            url.set_password(None)
                .map_err(|_| Error::Config("failed to strip URL password".into()))?;
            Some((user, pass))
        } else {
            None
        };
        let base_path = url.path().trim_end_matches('/').to_owned();
        if base_path.is_empty() {
            url.set_path("/");
        } else {
            url.set_path(&base_path);
        }
        let mut builder = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_millis(timeout_ms.max(1)));
        for cert in load_system_ca_certs() {
            if let Ok(req_cert) = Certificate::from_der(cert.as_ref()) {
                builder = builder.add_root_certificate(req_cert);
            }
        }
        if let Some(path) = ca_cert {
            let custom = load_ca_certs(path)?;
            for cert in custom {
                let req_cert = Certificate::from_der(cert.as_ref())
                    .map_err(|e| Error::Config(format!("invalid CA certificate: {e}")))?;
                builder = builder.add_root_certificate(req_cert);
            }
        }
        let client = builder.build().map_err(|_| Error::Unavailable {
            msg: "cannot initialize HTTP client".into(),
            retry_after_ms: None,
        })?;
        Ok(Self {
            url,
            base_path,
            client,
            auth,
        })
    }

    pub(crate) fn path(&self, path: &str) -> Url {
        let mut url = self.url.clone();
        let rel = path.trim_start_matches('/');
        let joined = if self.base_path.is_empty() {
            format!("/{rel}")
        } else if rel.is_empty() {
            self.base_path.clone()
        } else {
            format!("{}/{rel}", self.base_path)
        };
        url.set_path(&joined);
        url
    }

    pub(crate) fn apply_auth(&self, req: RequestBuilder) -> RequestBuilder {
        match &self.auth {
            Some((user, pass)) => req.basic_auth(user, pass.as_deref()),
            None => req,
        }
    }
}

pub(crate) fn parse_retry_after_value_ms(raw: &str, now: DateTime<Utc>) -> Option<u64> {
    let trimmed = raw.trim();
    if let Ok(secs) = trimmed.parse::<u64>() {
        return Some(secs.saturating_mul(1000).min(MAX_RETRY_AFTER_MS));
    }
    let target = DateTime::parse_from_rfc2822(trimmed)
        .ok()?
        .with_timezone(&Utc);
    let delta_ms = (target - now).num_milliseconds();
    if delta_ms <= 0 {
        return Some(0);
    }
    let clamped = u64::try_from(delta_ms).unwrap_or(MAX_RETRY_AFTER_MS);
    Some(clamped.min(MAX_RETRY_AFTER_MS))
}

pub(crate) fn parse_retry_after_ms(headers: &HeaderMap) -> Option<u64> {
    let raw = headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())?;
    parse_retry_after_value_ms(raw, Utc::now())
}

pub(crate) fn classify_http_status(status: StatusCode, headers: &HeaderMap, label: &str) -> Error {
    let code = status.as_u16();
    if status == StatusCode::TOO_MANY_REQUESTS {
        return Error::Unavailable {
            msg: format!("{label} HTTP status 429"),
            retry_after_ms: parse_retry_after_ms(headers),
        };
    }
    if status == StatusCode::REQUEST_TIMEOUT || status.is_server_error() {
        return Error::Unavailable {
            msg: format!("{label} HTTP status {code}"),
            retry_after_ms: None,
        };
    }
    Error::Hold(format!("{label} HTTP status {code}"))
}

pub(crate) fn check_size(size: usize) -> Result<()> {
    if size > MAX_BYTES {
        return Err(hold(
            "HTTP payload exceeds 32 MiB; reduce page size or projection",
        ));
    }
    Ok(())
}

pub(crate) fn append_ndjson_line(bytes: &mut Vec<u8>, object: &Value) -> Result<()> {
    serde_json::to_writer(&mut *bytes, object)?;
    bytes.push(b'\n');
    check_size(bytes.len())
}

pub(crate) fn single_header(headers: &HeaderMap, name: &str, expected: &str) -> bool {
    headers
        .get_all(name)
        .iter()
        .map(|v| v.as_bytes())
        .eq([expected.as_bytes()])
}

pub(crate) async fn send_bytes(
    request: RequestBuilder,
    label: &str,
) -> Result<(StatusCode, HeaderMap, Vec<u8>)> {
    let unavailable = |_: reqwest::Error| Error::Unavailable {
        msg: format!("{label} HTTP request interrupted"),
        retry_after_ms: None,
    };
    let mut response = request.send().await.map_err(unavailable)?;
    let status = response.status();
    let headers = response.headers().clone();
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(unavailable)? {
        check_size(bytes.len().saturating_add(chunk.len()))?;
        bytes.extend_from_slice(&chunk);
    }
    Ok((status, headers, bytes))
}

pub(crate) async fn read_json(request: RequestBuilder, label: &str) -> Result<Value> {
    let (status, headers, bytes) = send_bytes(request, label).await?;
    if status != StatusCode::OK {
        return Err(classify_http_status(status, &headers, label));
    }
    let body: Value = serde_json::from_slice(&bytes).map_err(|_| unreadable())?;
    if body.get("error").is_some()
        && ["status", "_shards", "items"]
            .iter()
            .any(|key| body.get(key).is_some())
    {
        return Err(unreadable());
    }
    Ok(body)
}

#[cfg(feature = "extra-sources")]
pub(crate) fn mapped_columns_hash(table: &Table) -> String {
    let mut hasher = Sha256::new();
    for (name, field) in &table.columns {
        hasher.update(name.as_bytes());
        hasher.update(b":");
        hasher.update(field.tag().as_bytes());
        hasher.update(b"\n");
    }
    hex::encode(hasher.finalize())
}

pub(crate) fn key_to_json(key: &Key) -> Value {
    match key {
        Key::Int(v) => json!(v),
        Key::Uuid(b) => Value::String(Uuid::from_bytes(*b).hyphenated().to_string()),
        Key::Text(s) => Value::String(s.clone()),
    }
}

pub(crate) fn key_to_id(key: &Key) -> String {
    key.display_string()
}

pub(crate) fn json_to_key(kind: KeyKind, value: &Value) -> Result<Key> {
    match (kind, value) {
        (KeyKind::Int, Value::Number(n)) => n
            .as_i64()
            .map(Key::Int)
            .ok_or_else(|| hold("expected exact signed i64 key")),
        (KeyKind::Uuid, Value::String(s)) => {
            let u = Uuid::parse_str(s).map_err(|_| hold("expected valid UUID key"))?;
            Ok(Key::Uuid(*u.as_bytes()))
        }
        (KeyKind::Text, Value::String(s)) => Ok(Key::Text(s.clone())),
        _ => Err(hold("key JSON value does not match configured key_kind")),
    }
}

pub(crate) fn format_date(days: i32) -> Result<String> {
    Ok(days_to_date(days)?.to_string())
}

pub(crate) fn parse_strict_date(s: &str) -> Result<i32> {
    let date = NaiveDate::parse_from_str(s, "%Y-%m-%d")
        .map_err(|_| hold("invalid YYYY-MM-DD date value"))?;
    if date.to_string() != s || !(1..=9999).contains(&date.year()) {
        return Err(hold("non-canonical date value"));
    }
    date_to_days(date)
}

pub(crate) fn format_timestamp_rfc3339(micros: i64) -> Result<String> {
    let dt = DateTime::<Utc>::from_timestamp_micros(micros)
        .ok_or_else(|| hold("timestamp out of range"))?;
    Ok(dt.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string())
}

pub(crate) fn format_timestamp_clickhouse(micros: i64) -> Result<String> {
    let dt = DateTime::<Utc>::from_timestamp_micros(micros)
        .ok_or_else(|| hold("timestamp out of range"))?;
    Ok(dt.format("%Y-%m-%d %H:%M:%S%.6f").to_string())
}

pub(crate) fn parse_timestamp_micros(s: &str) -> Result<i64> {
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        let utc = dt.with_timezone(&Utc);
        if utc.timestamp_subsec_nanos() % 1_000 != 0 {
            return Err(hold(
                "timestamp has unsupported sub-microsecond nanosecond fraction",
            ));
        }
        return Ok(utc.timestamp_micros());
    }
    if let Ok(ndt) = NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f") {
        let utc = ndt.and_utc();
        if utc.timestamp_subsec_nanos() % 1_000 != 0 {
            return Err(hold(
                "timestamp has unsupported sub-microsecond nanosecond fraction",
            ));
        }
        return Ok(utc.timestamp_micros());
    }
    if let Ok(ndt) = NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S") {
        return Ok(ndt.and_utc().timestamp_micros());
    }
    Err(hold("invalid timestamp representation"))
}

pub(crate) fn val_to_json(val: &Val, clickhouse_ts: bool) -> Result<Value> {
    match val {
        Val::Null => Ok(Value::Null),
        Val::Int(n) => Ok(json!(n)),
        Val::Text(s) => Ok(Value::String(s.clone())),
        Val::Bool(b) => Ok(Value::Bool(*b)),
        Val::Date(days) => Ok(Value::String(format_date(*days)?)),
        Val::Timestamp(micros) => Ok(Value::String(if clickhouse_ts {
            format_timestamp_clickhouse(*micros)?
        } else {
            format_timestamp_rfc3339(*micros)?
        })),
        Val::Uuid(b) => Ok(Value::String(Uuid::from_bytes(*b).hyphenated().to_string())),
        Val::Decimal(d) => Ok(Value::String(canonical_decimal(d)?)),
        Val::Json(j) => Ok(Value::String(canonical_json(j)?)),
    }
}

pub(crate) fn json_to_val(field: Field, value: &Value) -> Result<Val> {
    if value.is_null() {
        return Ok(Val::Null);
    }
    match (field, value) {
        (Field::Int, Value::Number(n)) => n
            .as_i64()
            .map(Val::Int)
            .ok_or_else(|| hold("expected exact signed i64 value")),
        (Field::Text, Value::String(s)) => Ok(Val::Text(s.clone())),
        (Field::Bool, Value::Bool(b)) => Ok(Val::Bool(*b)),
        (Field::Date, Value::String(s)) => Ok(Val::Date(parse_strict_date(s)?)),
        (Field::Timestamp, Value::String(s)) => Ok(Val::Timestamp(parse_timestamp_micros(s)?)),
        (Field::Uuid, Value::String(s)) => {
            let u = Uuid::parse_str(s).map_err(|_| hold("expected valid UUID value"))?;
            Ok(Val::Uuid(*u.as_bytes()))
        }
        (Field::Decimal, Value::String(s)) => Ok(Val::Decimal(canonical_decimal(s)?)),
        (Field::Json, Value::String(s)) => Ok(Val::Json(canonical_json(s)?)),
        _ => Err(hold("JSON value does not match declared field type")),
    }
}

/// Decode a positional `Row` strictly from a JSON object, distinguishing missing
/// mapped fields from explicit JSON `null` (`obj.get(name)` MUST be `Some`).
pub(crate) fn parse_row_strict(
    obj: &serde_json::Map<String, Value>,
    key: &Key,
    key_col: &str,
    fields: &BTreeMap<String, Field>,
    require_exact_fields: bool,
) -> Result<Row> {
    let raw_key = obj
        .get(key_col)
        .ok_or_else(|| hold("row missing primary key field"))?;
    if json_to_key(key.kind(), raw_key)? != *key {
        return Err(hold("row primary key field does not match expected key"));
    }
    if require_exact_fields && obj.len() != fields.len() + 1 {
        return Err(hold("row contains unexpected extra field(s)"));
    }
    let mut vals = Vec::with_capacity(fields.len());
    for (name, &field) in fields {
        let raw = obj
            .get(name)
            .ok_or_else(|| Error::Hold(format!("row is missing mapped field {name:?}")))?;
        vals.push(json_to_val(field, raw)?);
    }
    Ok(Row {
        key: key.clone(),
        vals,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::Change;

    pub(crate) fn demo_table_and_route(sink: Sink, deletes: Deletes) -> (Route, Table) {
        let target = match sink {
            Sink::Opensearch => "orders-v2-demo".to_owned(),
            Sink::Clickhouse => "demo.orders".to_owned(),
            Sink::Postgres => "public.orders".to_owned(),
        };
        let route = Route {
            id: "r1".into(),
            sink,
            url_env: "TARGET_URL".into(),
            target,
            deletes,
            removal_limit: (deletes == Deletes::Mirror).then_some(1000),
            max_deletes_per_pass: None,
            max_delete_bps: None,
            allow_empty: false,
            columns: None,
            pending_keys: None,
            flush_every_ms: None,
            force_refresh_every: None,
            readback: None,
            readback_hold_after: None,
            ca_cert: None,
            allow_insecure: false,
        };
        let table = Table {
            name: "public.orders".into(),
            key: "id".into(),
            key_kind: KeyKind::Int,
            columns: BTreeMap::from([
                ("amount".into(), Field::Int),
                ("status".into(), Field::Text),
                ("day".into(), Field::Date),
            ]),
            read_calls_per_second: None,
            bytes_per_second: None,
            routes: vec![route.clone()],
        };
        (route, table)
    }

    pub(crate) fn demo_change(
        key: i64,
        ord: i64,
        amount: i64,
        status: Option<&str>,
        day_str: &str,
    ) -> Result<Change> {
        let days = parse_strict_date(day_str)?;
        Ok(Change {
            key: Key::Int(key),
            ord,
            row: Some(Row {
                key: Key::Int(key),
                vals: vec![
                    Val::Int(amount),
                    Val::Date(days),
                    status.map_or(Val::Null, |s| Val::Text(s.to_owned())),
                ],
            }),
        })
    }

    #[test]
    fn retry_after_capped_and_status_classification_matches_v2() {
        let mut h = HeaderMap::new();
        h.insert(
            reqwest::header::RETRY_AFTER,
            reqwest::header::HeaderValue::from_static("120"),
        );
        let err = classify_http_status(StatusCode::TOO_MANY_REQUESTS, &h, "test");
        assert!(matches!(
            err,
            Error::Unavailable {
                retry_after_ms: Some(60_000),
                ..
            }
        ));
        assert!(matches!(
            classify_http_status(StatusCode::REQUEST_TIMEOUT, &HeaderMap::new(), "test"),
            Error::Unavailable { .. }
        ));
        assert!(matches!(
            classify_http_status(StatusCode::BAD_GATEWAY, &HeaderMap::new(), "test"),
            Error::Unavailable { .. }
        ));
        for s in [
            StatusCode::FOUND,
            StatusCode::BAD_REQUEST,
            StatusCode::UNAUTHORIZED,
            StatusCode::FORBIDDEN,
        ] {
            assert!(matches!(
                classify_http_status(s, &HeaderMap::new(), "test"),
                Error::Hold(_)
            ));
        }
    }

    #[test]
    fn retry_after_supports_http_date_and_clamps_bounds() -> Result<()> {
        let now = DateTime::parse_from_rfc2822("Wed, 21 Oct 2015 07:28:00 GMT")
            .map_err(|_| unreadable())?
            .with_timezone(&Utc);
        assert_eq!(parse_retry_after_value_ms("15", now), Some(15_000));
        assert_eq!(parse_retry_after_value_ms("120", now), Some(60_000));
        assert_eq!(
            parse_retry_after_value_ms("Wed, 21 Oct 2015 07:28:12 GMT", now),
            Some(12_000)
        );
        assert_eq!(
            parse_retry_after_value_ms("Wed, 21 Oct 2015 07:35:00 GMT", now),
            Some(60_000)
        );
        assert_eq!(
            parse_retry_after_value_ms("Wed, 21 Oct 2015 07:27:55 GMT", now),
            Some(0)
        );
        assert_eq!(parse_retry_after_value_ms("not-a-date", now), None);

        let mut h = HeaderMap::new();
        h.insert(
            reqwest::header::RETRY_AFTER,
            reqwest::header::HeaderValue::from_static("Sun, 06 Nov 1994 08:49:37 GMT"),
        );
        assert_eq!(parse_retry_after_ms(&h), Some(0));
        Ok(())
    }

    #[test]
    fn endpoint_allows_https_remotely_and_strips_credentials() -> Result<()> {
        let remote = Endpoint::new("https://user:secret@198.51.100.10:9200/v1/", 5000)?;
        assert!(!remote.url.as_str().contains("secret"));
        assert!(remote.auth.is_some());
        assert_eq!(
            remote.path("orders/_bulk").as_str(),
            "https://198.51.100.10:9200/v1/orders/_bulk"
        );
        assert_eq!(
            remote.path("/v2/kv/range").as_str(),
            "https://198.51.100.10:9200/v1/v2/kv/range"
        );
        assert!(Endpoint::new("https://search.example.com:9200", 5000).is_ok());
        assert!(Endpoint::new("http://search.example.com:9200", 5000).is_err());
        assert!(
            Endpoint::new_with_opts("http://search.example.com:9200/api/", 5000, true, None)
                .is_ok()
        );
        assert!(Endpoint::new("http://127.0.0.1:9200", 5000).is_ok());
        assert!(Endpoint::new("http://[::1]:9200", 5000).is_ok());
        Ok(())
    }

    #[test]
    fn strict_row_decode_distinguishes_missing_field_from_null() -> Result<()> {
        let fields = BTreeMap::from([("status".into(), Field::Text)]);
        let with_null = serde_json::json!({"id": 7, "status": null});
        let obj_null = with_null.as_object().ok_or_else(unreadable)?;
        assert_eq!(
            parse_row_strict(obj_null, &Key::Int(7), "id", &fields, false)?.vals,
            vec![Val::Null]
        );
        let missing = serde_json::json!({"id": 7});
        let obj_missing = missing.as_object().ok_or_else(unreadable)?;
        assert!(parse_row_strict(obj_missing, &Key::Int(7), "id", &fields, false).is_err());
        Ok(())
    }

    #[test]
    fn rejects_sub_microsecond_timestamp_fractions() -> Result<()> {
        assert!(parse_timestamp_micros("2026-01-02T03:04:05.123456Z").is_ok());
        assert!(parse_timestamp_micros("2026-01-02T03:04:05.123456000Z").is_ok());
        assert!(parse_timestamp_micros("2026-01-02 03:04:05.123456").is_ok());
        assert!(parse_timestamp_micros("2026-01-02 03:04:05").is_ok());
        for bad in [
            "2026-01-02T03:04:05.1234561Z",
            "2026-01-02T03:04:05.1234569Z",
            "2026-01-02 03:04:05.1234567",
        ] {
            assert!(
                matches!(parse_timestamp_micros(bad), Err(Error::Hold(_))),
                "expected Hold for sub-microsecond timestamp {bad}"
            );
        }
        Ok(())
    }

    #[cfg(not(feature = "extra-sources"))]
    #[tokio::test]
    async fn extra_sources_disabled_returns_config_error() {
        let (_route, table) = demo_table_and_route(Sink::Opensearch, Deletes::Preserve);
        let cfg = SourceConfig {
            kind: Engine::Etcd,
            url_env: "ETCD_URL".into(),
            allow_replica: false,
            ca_cert: None,
            allow_insecure: false,
        };
        assert!(matches!(
            source(&cfg, &table, &Hub::default(), "http://127.0.0.1:2379").await,
            Err(Error::Config(_))
        ));
    }
}
