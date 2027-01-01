//! MySQL InnoDB source adapter for ZeroCDC.
//! Uses native `rustls` TLS on non-loopback hosts, qualifies on connect/reconnect/error
//! only, and never emits `SELECT *` (preventing unmapped PII column reads).

use super::{Names, Spec, check_key_bounds, naive_to_micros, page_limit, validate_date};
use crate::codec::{Key, KeyKind, Row, Val, canonical_decimal, canonical_json};
use crate::tls::{is_loopback_host, load_ca_certs};
use crate::{Error, Field, PageBatch, Result, Snapshot, Source, SourceIdentity, TableStats};
use async_trait::async_trait;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use mysql_async::{
    Conn, IsolationLevel, Opts, OptsBuilder, Params, Row as MyRow, SslOpts, Transaction, TxOpts,
    Value as MyValue, from_row_opt, prelude::Queryable,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::Duration;
use url::Url;
use uuid::Uuid;

impl From<mysql_async::Error> for Error {
    fn from(e: mysql_async::Error) -> Self {
        classify_mysql_error(e)
    }
}

pub(super) fn classify_mysql_error(e: mysql_async::Error) -> Error {
    match e {
        mysql_async::Error::Server(s) => match s.code {
            1040 | 1053 | 1203 | 1205 | 1213 | 1226 | 1290 | 3024 => Error::Unavailable {
                msg: format!("MySQL transient error (code {})", s.code),
                retry_after_ms: None,
            },
            _ => Error::Hold(format!("MySQL rejected a read (code {})", s.code)),
        },
        _ => Error::Unavailable {
            msg: "MySQL connection or read failed".into(),
            retry_after_ms: None,
        },
    }
}

fn shape_error() -> Error {
    Error::Hold("MySQL result shape or field value is unsupported".into())
}

fn build_opts(url: &str, allow_insecure: bool, ca_cert: Option<&Path>) -> Result<Opts> {
    let mut parsed =
        Url::parse(url).map_err(|_| Error::Config("invalid MySQL connection URL".into()))?;
    let mut explicit_disabled = false;
    let mut kept: Vec<(String, String)> = Vec::new();
    for (k, v) in parsed.query_pairs() {
        if k.eq_ignore_ascii_case("ssl-mode") || k.eq_ignore_ascii_case("ssl_mode") {
            if v.eq_ignore_ascii_case("DISABLED") {
                explicit_disabled = true;
            }
            continue;
        }
        kept.push((k.into_owned(), v.into_owned()));
    }
    if parsed.query().is_some() {
        let mut qp = parsed.query_pairs_mut();
        qp.clear();
        for (k, v) in kept {
            qp.append_pair(&k, &v);
        }
    }
    let clean_url = parsed.to_string();
    let opts = Opts::from_url(&clean_url)
        .map_err(|_| Error::Config("invalid MySQL connection URL".into()))?;
    if opts.user().is_none_or(str::is_empty)
        || opts.db_name().is_none_or(str::is_empty)
        || opts.socket().is_some()
        || !opts.init().is_empty()
        || !opts.setup().is_empty()
        || opts.enable_cleartext_plugin()
        || !opts.secure_auth()
    {
        return Err(Error::Config(
            "MySQL URL requires user, database, secure_auth, and no socket/init overrides".into(),
        ));
    }
    let loopback = is_loopback_host(opts.ip_or_hostname());
    let use_tls = !loopback && !allow_insecure && !explicit_disabled;
    let mut builder = OptsBuilder::from_opts(opts).prefer_socket(false);
    if use_tls {
        let mut ssl = SslOpts::default();
        if let Some(path) = ca_cert {
            let _ = load_ca_certs(path)?;
            ssl = ssl.with_root_certs(vec![path.to_path_buf().into()]);
        }
        builder = builder.ssl_opts(Some(ssl));
    } else if ca_cert.is_some() {
        let mut ssl = SslOpts::default();
        if let Some(path) = ca_cert {
            let _ = load_ca_certs(path)?;
            ssl = ssl.with_root_certs(vec![path.to_path_buf().into()]);
        }
        if !explicit_disabled && !allow_insecure {
            builder = builder.ssl_opts(Some(ssl));
        }
    }
    Ok(Opts::from(builder))
}

async fn start_snapshot(conn: &mut Conn) -> Result<Transaction<'_>> {
    let mut opts = TxOpts::new();
    opts.with_isolation_level(IsolationLevel::RepeatableRead)
        .with_readonly(true)
        .with_consistent_snapshot(true);
    Ok(conn.start_transaction(opts).await?)
}

const PRIMARY_SQL: &str = "
SELECT @@global.server_uuid
WHERE @@global.read_only = 0 AND @@global.super_read_only = 0
  AND @@session.time_zone = '+00:00'
  AND @@session.character_set_client = 'utf8mb4'
  AND @@session.character_set_connection = 'utf8mb4'
  AND @@session.character_set_results = 'utf8mb4'
  AND @@session.sql_select_limit = 18446744073709551615";

const REPLICA_OK_SQL: &str = "
SELECT @@global.server_uuid
WHERE @@session.time_zone = '+00:00'
  AND @@session.character_set_client = 'utf8mb4'
  AND @@session.character_set_connection = 'utf8mb4'
  AND @@session.character_set_results = 'utf8mb4'
  AND @@session.sql_select_limit = 18446744073709551615";

const COLUMNS_SQL: &str = "
SELECT c.TABLE_SCHEMA, c.TABLE_NAME, c.COLUMN_NAME, c.DATA_TYPE, c.COLUMN_TYPE,
       c.IS_NULLABLE, c.CHARACTER_SET_NAME, c.COLLATION_NAME, c.EXTRA
FROM information_schema.COLUMNS c
JOIN information_schema.TABLES t
  ON c.TABLE_SCHEMA = t.TABLE_SCHEMA AND c.TABLE_NAME = t.TABLE_NAME
WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ?
  AND t.TABLE_TYPE = 'BASE TABLE' AND t.ENGINE = 'InnoDB'
ORDER BY c.COLUMN_NAME";

const KEY_SQL: &str = "
SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE
WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND CONSTRAINT_NAME = 'PRIMARY'
ORDER BY ORDINAL_POSITION";

const STATS_SQL: &str = "
SELECT TABLE_ROWS, DATA_LENGTH
FROM information_schema.TABLES
WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND TABLE_TYPE = 'BASE TABLE' AND ENGINE = 'InnoDB'";

type ColumnMeta = (
    String,
    String,
    String,
    String,
    String,
    String,
    Option<String>,
    Option<String>,
    String,
);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UuidStorage {
    Binary16,
    Text36,
}

fn match_uuid_storage(ty: &str, definition: &str) -> Option<UuidStorage> {
    if ty == "binary" && definition == "binary(16)" {
        Some(UuidStorage::Binary16)
    } else if matches!(ty, "char" | "varchar") && matches!(definition, "char(36)" | "varchar(36)") {
        Some(UuidStorage::Text36)
    } else {
        None
    }
}

fn is_binary_mysql_utf8_collation(collation: Option<&str>) -> bool {
    matches!(collation, Some("utf8mb4_0900_bin"))
}

fn compatible_key(
    key_kind: KeyKind,
    ty: &str,
    definition: &str,
    charset: Option<&str>,
    collation: Option<&str>,
) -> Option<Option<UuidStorage>> {
    match key_kind {
        KeyKind::Int if matches!(definition, "bigint" | "bigint(20)") => Some(None),
        KeyKind::Uuid => match_uuid_storage(ty, definition).map(Some),
        KeyKind::Text
            if charset == Some("utf8mb4")
                && is_binary_mysql_utf8_collation(collation)
                && matches!(
                    ty,
                    "varchar" | "tinytext" | "text" | "mediumtext" | "longtext"
                ) =>
        {
            Some(None)
        }
        _ => None,
    }
}

fn compatible_field(
    field: Field,
    ty: &str,
    definition: &str,
    charset: Option<&str>,
) -> Option<Option<UuidStorage>> {
    match field {
        Field::Int if matches!(definition, "bigint" | "bigint(20)") => Some(None),
        Field::Bool if definition == "tinyint(1)" => Some(None),
        Field::Date if definition == "date" => Some(None),
        Field::Timestamp if matches!(ty, "datetime" | "timestamp") => Some(None),
        Field::Uuid => match_uuid_storage(ty, definition).map(Some),
        Field::Decimal if ty == "decimal" => Some(None),
        Field::Json if ty == "json" => Some(None),
        Field::Text
            if charset == Some("utf8mb4")
                && matches!(
                    ty,
                    "varchar" | "tinytext" | "text" | "mediumtext" | "longtext"
                ) =>
        {
            Some(None)
        }
        _ => None,
    }
}

fn privilege_probe_sql(names: &Names) -> String {
    format!(
        "SELECT {} FROM {} LIMIT 0",
        names.projection, names.relation
    )
}

fn optional_u64(raw: Option<&MyValue>) -> Result<Option<u64>> {
    match raw {
        Some(MyValue::NULL) | None => Ok(None),
        Some(MyValue::UInt(n)) => Ok(Some(*n)),
        Some(MyValue::Int(n)) => u64::try_from(*n).map(Some).map_err(|_| shape_error()),
        _ => Err(shape_error()),
    }
}

fn decode_uuid(storage: UuidStorage, raw: &MyValue) -> Result<[u8; 16]> {
    match (storage, raw) {
        (UuidStorage::Binary16, MyValue::Bytes(b)) => {
            b.as_slice().try_into().map_err(|_| shape_error())
        }
        (UuidStorage::Text36, MyValue::Bytes(b)) => {
            let s = std::str::from_utf8(b)
                .map_err(|_| Error::Hold("MySQL textual UUID is not valid UTF-8".into()))?;
            let u = Uuid::parse_str(s)
                .map_err(|_| Error::Hold("MySQL textual UUID failed to parse".into()))?;
            if s != u.hyphenated().to_string() {
                return Err(Error::Hold(
                    "MySQL textual UUID must be canonical lowercase hyphenated form".into(),
                ));
            }
            Ok(*u.as_bytes())
        }
        _ => Err(shape_error()),
    }
}

fn decode_key(key_kind: KeyKind, uuid_storage: Option<UuidStorage>, raw: &MyValue) -> Result<Key> {
    match (key_kind, raw) {
        (KeyKind::Int, MyValue::Int(n)) => Ok(Key::Int(*n)),
        (KeyKind::Uuid, _) => {
            let st = uuid_storage.ok_or_else(shape_error)?;
            Ok(Key::Uuid(decode_uuid(st, raw)?))
        }
        (KeyKind::Text, MyValue::Bytes(b)) => {
            let s = std::str::from_utf8(b).map_err(|_| shape_error())?;
            Ok(Key::Text(s.to_owned()))
        }
        _ => Err(shape_error()),
    }
}

fn key_to_param(key: &Key, uuid_storage: Option<UuidStorage>) -> MyValue {
    match (key, uuid_storage) {
        (Key::Int(n), _) => MyValue::Int(*n),
        (Key::Uuid(b), Some(UuidStorage::Binary16)) => MyValue::Bytes(b.to_vec()),
        (Key::Uuid(b), _) => {
            MyValue::Bytes(Uuid::from_bytes(*b).hyphenated().to_string().into_bytes())
        }
        (Key::Text(s), _) => MyValue::Bytes(s.as_bytes().to_vec()),
    }
}

fn decode_val_for_key(
    key: &Key,
    field: Field,
    uuid_storage: Option<UuidStorage>,
    raw: &MyValue,
) -> Result<Val> {
    match (field, raw) {
        (_, MyValue::NULL) => Ok(Val::Null),
        (Field::Int, MyValue::Int(n)) => Ok(Val::Int(*n)),
        (Field::Text, MyValue::Bytes(b)) => {
            let s = std::str::from_utf8(b).map_err(|_| shape_error())?;
            Ok(Val::Text(s.to_owned()))
        }
        (Field::Bool, MyValue::Int(b @ (0 | 1))) => Ok(Val::Bool(*b == 1)),
        (Field::Bool, MyValue::Int(b)) => Err(Error::Quarantined {
            key: key.clone(),
            reason: format!("MySQL tinyint(1) bool column contains non-boolean value {b}"),
        }),
        (Field::Bool, MyValue::UInt(b)) if *b > 1 => Err(Error::Quarantined {
            key: key.clone(),
            reason: format!("MySQL tinyint(1) bool column contains non-boolean value {b}"),
        }),
        (Field::Date, MyValue::Date(y, m, d, 0, 0, 0, 0)) => {
            let date = NaiveDate::from_ymd_opt((*y).into(), (*m).into(), (*d).into())
                .ok_or_else(shape_error)?;
            Ok(Val::Date(validate_date(date)?))
        }
        (Field::Timestamp, MyValue::Date(y, m, d, hh, mm, ss, us)) => {
            let date = NaiveDate::from_ymd_opt((*y).into(), (*m).into(), (*d).into())
                .ok_or_else(shape_error)?;
            let time = NaiveTime::from_hms_micro_opt((*hh).into(), (*mm).into(), (*ss).into(), *us)
                .ok_or_else(shape_error)?;
            Ok(Val::Timestamp(naive_to_micros(NaiveDateTime::new(
                date, time,
            ))))
        }
        (Field::Uuid, _) => {
            let st = uuid_storage.ok_or_else(shape_error)?;
            Ok(Val::Uuid(decode_uuid(st, raw)?))
        }
        (Field::Decimal, MyValue::Bytes(b)) => {
            let s = std::str::from_utf8(b).map_err(|_| shape_error())?;
            Ok(Val::Decimal(canonical_decimal(s)?))
        }
        (Field::Decimal, MyValue::Int(n)) => Ok(Val::Decimal(n.to_string())),
        (Field::Json, MyValue::Bytes(b)) => {
            let s = std::str::from_utf8(b).map_err(|_| shape_error())?;
            Ok(Val::Json(canonical_json(s)?))
        }
        _ => Err(shape_error()),
    }
}

#[cfg(test)]
fn decode_val(field: Field, uuid_storage: Option<UuidStorage>, raw: &MyValue) -> Result<Val> {
    decode_val_for_key(&Key::Int(0), field, uuid_storage, raw)
}

async fn mysql_timeout<T>(
    timeout_ms: u64,
    fut: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    tokio::time::timeout(Duration::from_millis(timeout_ms.max(1)), fut)
        .await
        .map_err(|_| Error::Unavailable {
            msg: "MySQL operation timed out".into(),
            retry_after_ms: None,
        })?
}

pub(super) struct MySql {
    conn: Option<Conn>,
    opts: Opts,
    timeout_ms: u64,
    allow_replica: bool,
    spec: Spec,
    names: Names,
    server: String,
    schema_hash: String,
    key_uuid_storage: Option<UuidStorage>,
    col_uuid_storage: Vec<Option<UuidStorage>>,
    qualified: bool,
}

impl MySql {
    pub(super) async fn connect(
        url: &str,
        spec: Spec,
        timeout_ms: u64,
        allow_replica: bool,
        allow_insecure: bool,
        ca_cert: Option<&Path>,
    ) -> Result<Self> {
        let opts = build_opts(url, allow_insecure, ca_cert)?;
        let names = spec.quoted('`');
        let mut this = Self {
            conn: None,
            opts,
            timeout_ms,
            allow_replica,
            spec,
            names,
            server: String::new(),
            schema_hash: String::new(),
            key_uuid_storage: None,
            col_uuid_storage: Vec::new(),
            qualified: false,
        };
        this.qualify().await?;
        Ok(this)
    }

    async fn open_conn(&self) -> Result<Conn> {
        let deadline = Duration::from_millis(self.timeout_ms.max(1));
        let mut conn = tokio::time::timeout(deadline, Conn::new(self.opts.clone()))
            .await
            .map_err(|_| Error::Unavailable {
                msg: "MySQL connect timed out".into(),
                retry_after_ms: None,
            })??;
        tokio::time::timeout(
            deadline,
            conn.query_drop("SET SESSION time_zone = '+00:00'"),
        )
        .await
        .map_err(|_| Error::Unavailable {
            msg: "MySQL UTC time_zone setup timed out".into(),
            retry_after_ms: None,
        })??;
        Ok(conn)
    }

    async fn ensure_conn_and_qualified(&mut self) -> Result<Conn> {
        if !self.qualified || self.conn.is_none() {
            self.qualify().await?;
        }
        match self.conn.take() {
            Some(conn) => Ok(conn),
            None => self.open_conn().await,
        }
    }

    async fn run_primary(tx: &mut Transaction<'_>, allow_replica: bool) -> Result<String> {
        let sql = if allow_replica {
            REPLICA_OK_SQL
        } else {
            PRIMARY_SQL
        };
        let row: Option<MyRow> = tx.query_first(sql).await?;
        row.and_then(|r| from_row_opt::<String>(r).ok())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                Error::Hold(
                    "MySQL needs a writable primary (read_only=0, super_read_only=0, or allow_replica: true), utf8mb4, and unrestricted sql_select_limit".into(),
                )
            })
    }

    async fn verify_primary_key(tx: &mut Transaction<'_>, spec: &Spec) -> Result<()> {
        let params = (spec.schema.as_str(), spec.table.as_str());
        let pk_rows: Vec<MyRow> = tx.exec(KEY_SQL, params).await?;
        if pk_rows.len() != 1
            || pk_rows
                .into_iter()
                .next()
                .and_then(|r| from_row_opt::<String>(r).ok())
                .as_ref()
                != Some(&spec.key)
        {
            return Err(Error::Hold(
                "MySQL requires the declared single-column primary key".into(),
            ));
        }
        Ok(())
    }

    async fn inspect(
        tx: &mut Transaction<'_>,
        spec: &Spec,
    ) -> Result<(String, Option<UuidStorage>, Vec<Option<UuidStorage>>)> {
        let params = (spec.schema.as_str(), spec.table.as_str());
        Self::verify_primary_key(tx, spec).await?;

        // COLUMNS_SQL orders by COLUMN_NAME (no ORDINAL_POSITION in hash!).
        let columns: Vec<MyRow> = tx.exec(COLUMNS_SQL, params).await?;
        let mut digest = Sha256::new();
        let mut matched = 0usize;
        let mut key_uuid = None;
        let mut col_uuid_map = BTreeMap::new();

        for row in columns {
            let (schema, table, name, ty, definition, nullable, charset, collation, extra): ColumnMeta =
                from_row_opt(row).map_err(|_| shape_error())?;
            if schema != spec.schema || table != spec.table {
                return Err(Error::Hold(
                    "MySQL catalog name does not match mapping exactly".into(),
                ));
            }
            if name == spec.key {
                let st = compatible_key(
                    spec.key_kind,
                    &ty,
                    &definition,
                    charset.as_deref(),
                    collation.as_deref(),
                )
                .ok_or_else(|| {
                    Error::Hold(format!(
                        "MySQL primary key {}.{}.{name} does not match key_kind {} (text PKs require NO PAD binary collation utf8mb4_0900_bin)",
                        spec.schema, spec.table, spec.key_kind
                    ))
                })?;
                if nullable != "NO" || extra.contains("GENERATED") || extra.contains("INVISIBLE") {
                    return Err(Error::Hold(
                        "MySQL primary key must be NOT NULL, visible, and non-generated".into(),
                    ));
                }
                key_uuid = st;
                digest.update(serde_json::to_vec(&(
                    "pk",
                    &name,
                    &ty,
                    &definition,
                    &nullable,
                    &charset,
                    &collation,
                    &extra,
                ))?);
                matched += 1;
            } else if let Some(&field) = spec.fields.get(&name) {
                let st = compatible_field(field, &ty, &definition, charset.as_deref()).ok_or_else(
                    || {
                        Error::Hold(format!(
                            "MySQL column {}.{}.{name} does not match declared field {}",
                            spec.schema,
                            spec.table,
                            field.tag()
                        ))
                    },
                )?;
                if extra.contains("GENERATED") || extra.contains("INVISIBLE") {
                    return Err(Error::Hold(format!(
                        "MySQL column {}.{}.{name} must not be generated or invisible",
                        spec.schema, spec.table
                    )));
                }
                col_uuid_map.insert(name.clone(), st);
                digest.update(serde_json::to_vec(&(
                    "col",
                    &name,
                    &ty,
                    &definition,
                    &nullable,
                    &charset,
                    &collation,
                    &extra,
                ))?);
                matched += 1;
            }
        }
        if matched != spec.fields.len() + 1 {
            return Err(Error::Hold(
                "MySQL requires an InnoDB base table containing all mapped columns".into(),
            ));
        }
        let col_uuids: Vec<Option<UuidStorage>> = spec
            .fields
            .keys()
            .map(|name| col_uuid_map.get(name).copied().flatten())
            .collect();
        Ok((hex::encode(digest.finalize()), key_uuid, col_uuids))
    }

    fn hot_guard_sql(col_count: usize, allow_replica: bool) -> String {
        let placeholders = vec!["?"; col_count].join(",");
        let primary_clause = if allow_replica {
            ""
        } else {
            "AND @@global.read_only = 0 AND @@global.super_read_only = 0"
        };
        format!(
            "SELECT @@global.server_uuid, c.TABLE_SCHEMA, c.TABLE_NAME,
                    c.COLUMN_NAME, c.DATA_TYPE, c.COLUMN_TYPE,
                    c.IS_NULLABLE, c.CHARACTER_SET_NAME, c.COLLATION_NAME, c.EXTRA
             FROM information_schema.COLUMNS c
             JOIN information_schema.TABLES t
               ON c.TABLE_SCHEMA = t.TABLE_SCHEMA AND c.TABLE_NAME = t.TABLE_NAME
             WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ?
               AND t.TABLE_TYPE = 'BASE TABLE' AND t.ENGINE = 'InnoDB'
               AND c.COLUMN_NAME IN ({placeholders})
               {primary_clause}
               AND @@session.time_zone = '+00:00'
               AND @@session.character_set_client = 'utf8mb4'
               AND @@session.character_set_connection = 'utf8mb4'
               AND @@session.character_set_results = 'utf8mb4'
               AND @@session.sql_select_limit = 18446744073709551615
             ORDER BY c.COLUMN_NAME"
        )
    }

    async fn hot_guard(
        tx: &mut Transaction<'_>,
        spec: &Spec,
        expected_server: &str,
        expected_hash: &str,
        allow_replica: bool,
    ) -> Result<()> {
        Self::verify_primary_key(tx, spec).await?;
        let mut names: Vec<&str> = Vec::with_capacity(spec.fields.len() + 1);
        names.push(spec.key.as_str());
        for col in spec.fields.keys() {
            names.push(col.as_str());
        }
        let sql = Self::hot_guard_sql(names.len(), allow_replica);
        let mut params: Vec<MyValue> = Vec::with_capacity(names.len() + 2);
        params.push(MyValue::from(spec.schema.as_str()));
        params.push(MyValue::from(spec.table.as_str()));
        for n in &names {
            params.push(MyValue::from(*n));
        }
        let rows: Vec<MyRow> = tx.exec(sql, Params::Positional(params)).await?;
        if rows.len() != names.len() {
            return Err(Error::Hold(
                "MySQL primary, InnoDB base-table, UTC session, or mapped column guard failed"
                    .into(),
            ));
        }
        let mut digest = Sha256::new();
        for row in rows {
            type GuardRow = (
                String,
                String,
                String,
                String,
                String,
                String,
                String,
                Option<String>,
                Option<String>,
                String,
            );
            let (server, schema, table, name, ty, definition, nullable, charset, collation, extra): GuardRow =
                from_row_opt(row).map_err(|_| shape_error())?;
            if server != expected_server {
                return Err(Error::Hold("MySQL primary identity changed".into()));
            }
            if schema != spec.schema || table != spec.table {
                return Err(Error::Hold(
                    "MySQL catalog name does not match mapping exactly".into(),
                ));
            }
            let role = if name == spec.key { "pk" } else { "col" };
            digest.update(serde_json::to_vec(&(
                role,
                &name,
                &ty,
                &definition,
                &nullable,
                &charset,
                &collation,
                &extra,
            ))?);
        }
        if hex::encode(digest.finalize()) != expected_hash {
            return Err(Error::Hold(
                "MySQL mapped schema changed mid-session".into(),
            ));
        }
        Ok(())
    }

    async fn hot_read(
        &mut self,
        query: Option<(&str, Params)>,
        check_nonempty: bool,
    ) -> Result<(Vec<MyRow>, bool)> {
        let mut conn = self.ensure_conn_and_qualified().await?;
        let spec = self.spec.clone();
        let expected_server = self.server.clone();
        let expected_hash = self.schema_hash.clone();
        let timeout_ms = self.timeout_ms;
        let allow_replica = self.allow_replica;
        let res: Result<(Vec<MyRow>, bool)> = mysql_timeout(timeout_ms, async {
            let mut tx = start_snapshot(&mut conn).await?;
            Self::hot_guard(
                &mut tx,
                &spec,
                &expected_server,
                &expected_hash,
                allow_replica,
            )
            .await?;
            let rows = match query {
                Some((sql, params)) => tx.exec(sql, params).await?,
                None => Vec::new(),
            };
            let nonempty = if check_nonempty {
                let exists_sql = format!(
                    "SELECT EXISTS(SELECT 1 FROM {} LIMIT 1)",
                    self.names.relation
                );
                let row: Option<MyRow> = tx.exec_first(exists_sql, ()).await?;
                match row.and_then(|r| r.as_ref(0).cloned()) {
                    Some(MyValue::Int(1)) | Some(MyValue::UInt(1)) => true,
                    Some(MyValue::Int(0)) | Some(MyValue::UInt(0)) => false,
                    Some(MyValue::Bytes(b)) if b == b"1" => true,
                    Some(MyValue::Bytes(b)) if b == b"0" => false,
                    _ => return Err(shape_error()),
                }
            } else {
                false
            };
            tx.commit().await?;
            Ok((rows, nonempty))
        })
        .await;

        match res {
            Ok(out) => {
                self.conn = Some(conn);
                Ok(out)
            }
            Err(err) => {
                // Retire cancelled/errored connection and trigger re-qualification on next call.
                self.conn = None;
                self.qualified = false;
                Err(err)
            }
        }
    }

    fn decode_one_row(&self, row: &MyRow) -> Result<Row> {
        if row.len() != self.spec.fields.len() + 1 {
            return Err(shape_error());
        }
        let key_raw = row.as_ref(0).ok_or_else(shape_error)?;
        let key = decode_key(self.spec.key_kind, self.key_uuid_storage, key_raw)?;
        let mut vals = Vec::with_capacity(self.spec.fields.len());
        for (i, ((_, &field), &ust)) in self
            .spec
            .fields
            .iter()
            .zip(&self.col_uuid_storage)
            .enumerate()
        {
            let raw = row.as_ref(i + 1).ok_or_else(shape_error)?;
            vals.push(decode_val_for_key(&key, field, ust, raw)?);
        }
        Ok(Row { key, vals })
    }

    fn decode_rows(&self, rows: Vec<MyRow>) -> Result<Vec<Row>> {
        let mut out = Vec::with_capacity(rows.len());
        let mut seen = BTreeSet::new();
        for row in &rows {
            let decoded = self.decode_one_row(row)?;
            if !seen.insert(decoded.key.clone()) {
                return Err(Error::Hold(
                    "duplicate MySQL primary key in decoded result".into(),
                ));
            }
            out.push(decoded);
        }
        Ok(out)
    }

    fn decode_rows_batch(&self, rows: Vec<MyRow>) -> Result<PageBatch> {
        let mut out = Vec::with_capacity(rows.len());
        let mut quarantined = Vec::new();
        let mut seen = BTreeSet::new();
        for row in &rows {
            match self.decode_one_row(row) {
                Ok(decoded) => {
                    if !seen.insert(decoded.key.clone()) {
                        return Err(Error::Hold(
                            "duplicate MySQL primary key in decoded result".into(),
                        ));
                    }
                    out.push(decoded);
                }
                Err(Error::Quarantined { key, reason }) => {
                    if !seen.insert(key.clone()) {
                        return Err(Error::Hold(
                            "duplicate MySQL primary key in decoded result".into(),
                        ));
                    }
                    quarantined.push((key, reason));
                }
                Err(err) => return Err(err),
            }
        }
        Ok(PageBatch {
            rows: out,
            quarantined,
        })
    }

    fn where_bounds(&self, after: Option<&Key>, high: Option<&Key>) -> (String, Vec<MyValue>) {
        let mut params = Vec::new();
        let k = &self.names.key;
        let clause = match (after, high) {
            (None, None) => String::new(),
            (Some(a), None) => {
                params.push(key_to_param(a, self.key_uuid_storage));
                format!("WHERE {k} > ?")
            }
            (None, Some(h)) => {
                params.push(key_to_param(h, self.key_uuid_storage));
                format!("WHERE {k} <= ?")
            }
            (Some(a), Some(h)) => {
                params.push(key_to_param(a, self.key_uuid_storage));
                params.push(key_to_param(h, self.key_uuid_storage));
                format!("WHERE {k} > ? AND {k} <= ?")
            }
        };
        (clause, params)
    }
}

#[async_trait]
impl Source for MySql {
    async fn qualify(&mut self) -> Result<SourceIdentity> {
        let mut conn = match self.conn.take() {
            Some(c) => c,
            None => self.open_conn().await?,
        };
        let timeout_ms = self.timeout_ms;
        let allow_replica = self.allow_replica;
        let res = mysql_timeout(timeout_ms, async {
            let mut tx = start_snapshot(&mut conn).await?;
            let server = Self::run_primary(&mut tx, allow_replica).await?;
            let (schema_hash, key_uuid, col_uuids) = Self::inspect(&mut tx, &self.spec).await?;
            // Zero SELECT * PII leak: probe strictly PK + mapped columns.
            tx.query_drop(privilege_probe_sql(&self.names)).await?;
            tx.commit().await?;
            Ok::<_, Error>((server, schema_hash, key_uuid, col_uuids))
        })
        .await;
        match res {
            Ok((server, schema_hash, key_uuid, col_uuids)) => {
                if !self.server.is_empty()
                    && (server != self.server || schema_hash != self.schema_hash)
                {
                    self.qualified = false;
                    return Err(Error::Hold(
                        "MySQL primary identity or mapped schema changed".into(),
                    ));
                }
                self.server = server;
                self.schema_hash = schema_hash;
                self.key_uuid_storage = key_uuid;
                self.col_uuid_storage = col_uuids;
                self.conn = Some(conn);
                self.qualified = true;
                Ok(SourceIdentity {
                    lineage: format!(
                        "mysql2:{}:{}.{}",
                        self.server, self.spec.schema, self.spec.table
                    ),
                    schema_hash: Some(self.schema_hash.clone()),
                    lineage_restricted: false,
                    snapshot_atomic_lookup: true,
                    col_formats: BTreeMap::new(),
                    endpoint_id: None,
                })
            }
            Err(err) => {
                self.conn = None;
                self.qualified = false;
                Err(err)
            }
        }
    }

    async fn upper(&mut self, after: Option<&Key>, high: Option<&Key>) -> Result<Option<Key>> {
        if !check_key_bounds(after, high, self.spec.key_kind)? {
            return Ok(None);
        }
        let (where_sql, params) = self.where_bounds(after, high);
        let sql = format!(
            "SELECT {key} FROM {} {where_sql} ORDER BY {key} DESC LIMIT 1",
            self.names.relation,
            key = self.names.key
        );
        let (rows, _) = self
            .hot_read(Some((&sql, Params::Positional(params))), false)
            .await?;
        match rows.first() {
            None => Ok(None),
            Some(row) => {
                let raw = row.as_ref(0).ok_or_else(shape_error)?;
                Ok(Some(decode_key(
                    self.spec.key_kind,
                    self.key_uuid_storage,
                    raw,
                )?))
            }
        }
    }

    async fn page(
        &mut self,
        after: Option<&Key>,
        high: Option<&Key>,
        limit: usize,
    ) -> Result<Vec<Row>> {
        if !check_key_bounds(after, high, self.spec.key_kind)? {
            return Ok(Vec::new());
        }
        let lim = page_limit(limit)?;
        let (where_sql, mut params) = self.where_bounds(after, high);
        params.push(MyValue::Int(lim));
        let sql = format!(
            "SELECT {} FROM {} {where_sql} ORDER BY {key} ASC LIMIT ?",
            self.names.projection,
            self.names.relation,
            key = self.names.key
        );
        let (rows, _) = self
            .hot_read(Some((&sql, Params::Positional(params))), false)
            .await?;
        self.decode_rows(rows)
    }

    async fn page_batch(
        &mut self,
        after: Option<&Key>,
        high: Option<&Key>,
        limit: usize,
    ) -> Result<PageBatch> {
        if !check_key_bounds(after, high, self.spec.key_kind)? {
            return Ok(PageBatch::default());
        }
        let lim = page_limit(limit)?;
        let (where_sql, mut params) = self.where_bounds(after, high);
        params.push(MyValue::Int(lim));
        let sql = format!(
            "SELECT {} FROM {} {where_sql} ORDER BY {key} ASC LIMIT ?",
            self.names.projection,
            self.names.relation,
            key = self.names.key
        );
        let (rows, _) = self
            .hot_read(Some((&sql, Params::Positional(params))), false)
            .await?;
        self.decode_rows_batch(rows)
    }

    async fn lookup(&mut self, keys: &[Key]) -> Result<Snapshot> {
        for k in keys {
            if k.kind() != self.spec.key_kind {
                return Err(Error::Config("MySQL lookup key kind mismatch".into()));
            }
        }
        if keys.is_empty() {
            let (_, nonempty) = self.hot_read(None, true).await?;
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
        if unique.len() > u16::MAX as usize {
            return Err(Error::Hold("MySQL lookup exceeds parameter limit".into()));
        }
        let binds = vec!["?"; unique.len()].join(",");
        let sql = format!(
            "SELECT {} FROM {} WHERE {key} IN ({binds}) ORDER BY {key}",
            self.names.projection,
            self.names.relation,
            key = self.names.key
        );
        let params: Vec<MyValue> = unique
            .iter()
            .map(|k| key_to_param(k, self.key_uuid_storage))
            .collect();
        let (rows, nonempty) = self
            .hot_read(Some((&sql, Params::Positional(params))), true)
            .await?;
        let batch = self.decode_rows_batch(rows)?;
        let mut map = BTreeMap::new();
        for row in batch.rows {
            if map.insert(row.key.clone(), row).is_some() {
                return Err(Error::Hold(
                    "duplicate MySQL primary key in lookup result".into(),
                ));
            }
        }
        let quarantined: Vec<Key> = batch.quarantined.into_iter().map(|(k, _)| k).collect();
        Ok(Snapshot {
            rows: map,
            nonempty,
            quarantined,
        })
    }

    async fn table_stats(&mut self) -> Result<TableStats> {
        let params = (self.spec.schema.as_str(), self.spec.table.as_str()).into();
        let (rows, _) = self.hot_read(Some((STATS_SQL, params)), false).await?;
        let row = rows.first().ok_or_else(shape_error)?;
        Ok(TableStats {
            est_rows: optional_u64(row.as_ref(0))?,
            rel_bytes: optional_u64(row.as_ref(1))?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mysql_error_codes_classify_transients_and_strip_messages() {
        let make = |code| {
            let err = mysql_async::Error::Server(mysql_async::ServerError {
                code,
                state: "HY000".into(),
                message: "private detail".into(),
            });
            let out = classify_mysql_error(err);
            assert!(!out.to_string().contains("private"));
            out
        };
        for code in [1040, 1053, 1203, 1205, 1213, 1226, 1290, 3024] {
            assert!(
                matches!(make(code), Error::Unavailable { .. }),
                "expected Unavailable for MySQL code {code}"
            );
        }
        for code in [1044, 1045, 1054, 1142] {
            assert!(matches!(make(code), Error::Hold(_)));
        }
    }

    #[test]
    fn privilege_probe_never_uses_select_star() -> Result<()> {
        let spec = Spec::new(
            "app.orders",
            "id",
            KeyKind::Int,
            &BTreeMap::from([("status".into(), Field::Text)]),
        )?;
        let probe = privilege_probe_sql(&spec.quoted('`'));
        assert!(!probe.contains('*'));
        assert_eq!(probe, "SELECT `id`,`status` FROM `app`.`orders` LIMIT 0");
        Ok(())
    }

    #[test]
    fn tls_enforced_outside_loopback() -> Result<()> {
        let local = build_opts("mysql://u:p@127.0.0.1:3306/app", false, None)?;
        assert!(local.ssl_opts().is_none());
        let remote = build_opts("mysql://u:p@198.51.100.10:3306/app", false, None)?;
        assert!(remote.ssl_opts().is_some());
        Ok(())
    }

    #[test]
    fn decode_all_v2_types_and_reject_ambiguous_values() -> Result<()> {
        assert_eq!(
            decode_val(Field::Int, None, &MyValue::Int(i64::MIN))?,
            Val::Int(i64::MIN)
        );
        assert_eq!(
            decode_val(Field::Bool, None, &MyValue::Int(1))?,
            Val::Bool(true)
        );
        assert_eq!(
            decode_val(Field::Date, None, &MyValue::Date(1970, 1, 1, 0, 0, 0, 0))?,
            Val::Date(0)
        );
        assert_eq!(
            decode_val(
                Field::Timestamp,
                None,
                &MyValue::Date(1970, 1, 1, 0, 0, 1, 500)
            )?,
            Val::Timestamp(1_000_500)
        );
        let u = [3u8; 16];
        assert_eq!(
            decode_val(
                Field::Uuid,
                Some(UuidStorage::Binary16),
                &MyValue::Bytes(u.to_vec())
            )?,
            Val::Uuid(u)
        );
        let u_str = Uuid::from_bytes(u).hyphenated().to_string();
        assert_eq!(
            decode_val(
                Field::Uuid,
                Some(UuidStorage::Text36),
                &MyValue::Bytes(u_str.into_bytes())
            )?,
            Val::Uuid(u)
        );
        assert_eq!(
            decode_val(Field::Decimal, None, &MyValue::Bytes(b"0012.340".to_vec()))?,
            Val::Decimal("12.34".into())
        );
        assert_eq!(
            decode_val(
                Field::Json,
                None,
                &MyValue::Bytes(br#"{"b":2,"a":1}"#.to_vec())
            )?,
            Val::Json(r#"{"a":1,"b":2}"#.into())
        );
        assert_eq!(decode_val(Field::Text, None, &MyValue::NULL)?, Val::Null);

        assert!(decode_val(Field::Int, None, &MyValue::UInt(1)).is_err());
        assert!(matches!(
            decode_val(Field::Bool, None, &MyValue::Int(2)),
            Err(Error::Quarantined { .. })
        ));
        assert!(matches!(
            decode_val_for_key(&Key::Int(9), Field::Bool, None, &MyValue::Int(2)),
            Err(Error::Quarantined { key, .. }) if key == Key::Int(9)
        ));
        assert!(decode_val(Field::Date, None, &MyValue::Date(0, 0, 0, 0, 0, 0, 0)).is_err());
        assert!(compatible_field(Field::Text, "varchar", "varchar(10)", Some("latin1")).is_none());
        assert!(compatible_field(Field::Int, "bigint", "bigint unsigned", None).is_none());
        assert!(compatible_field(Field::Decimal, "decimal", "decimal(12,2)", None).is_some());
        assert!(compatible_field(Field::Json, "json", "json", None).is_some());
        assert!(compatible_field(Field::Timestamp, "datetime", "datetime(6)", None).is_some());
        Ok(())
    }

    #[test]
    fn mysql_text_pk_requires_binary_utf8mb4_collation() {
        assert!(
            compatible_key(
                KeyKind::Text,
                "varchar",
                "varchar(64)",
                Some("utf8mb4"),
                Some("utf8mb4_bin")
            )
            .is_none(),
            "PAD SPACE utf8mb4_bin must be rejected for text PKs (M5)"
        );
        assert!(
            compatible_key(
                KeyKind::Text,
                "varchar",
                "varchar(64)",
                Some("utf8mb4"),
                Some("utf8mb4_0900_bin")
            )
            .is_some()
        );
        assert!(
            compatible_key(
                KeyKind::Text,
                "varchar",
                "varchar(64)",
                Some("utf8mb4"),
                Some("utf8mb4_0900_ai_ci")
            )
            .is_none()
        );
        assert!(
            compatible_key(
                KeyKind::Text,
                "varchar",
                "varchar(64)",
                Some("utf8mb4"),
                Some("utf8mb4_general_ci")
            )
            .is_none()
        );
        assert!(
            compatible_key(
                KeyKind::Text,
                "varchar",
                "varchar(64)",
                Some("utf8mb4"),
                None
            )
            .is_none()
        );
    }

    #[test]
    fn mysql_textual_uuid_rejects_non_canonical_spellings() -> Result<()> {
        let u = [
            0x12u8, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0, 1, 2, 3, 4, 5, 6, 7, 8,
        ];
        let canon = Uuid::from_bytes(u).hyphenated().to_string();
        let upper = canon.to_ascii_uppercase();
        let simple = Uuid::from_bytes(u).simple().to_string();
        let braced = format!("{{{canon}}}");

        assert_eq!(
            decode_key(
                KeyKind::Uuid,
                Some(UuidStorage::Text36),
                &MyValue::Bytes(canon.into_bytes())
            )?,
            Key::Uuid(u)
        );
        for bad in [upper, simple, braced] {
            assert!(matches!(
                decode_key(
                    KeyKind::Uuid,
                    Some(UuidStorage::Text36),
                    &MyValue::Bytes(bad.clone().into_bytes())
                ),
                Err(Error::Hold(_))
            ));
            assert!(matches!(
                decode_val(
                    Field::Uuid,
                    Some(UuidStorage::Text36),
                    &MyValue::Bytes(bad.into_bytes())
                ),
                Err(Error::Hold(_))
            ));
        }
        Ok(())
    }

    #[test]
    fn mysql_guards_enforce_utc_timezone_innodb_and_base_table() {
        assert!(PRIMARY_SQL.contains("@@session.time_zone = '+00:00'"));
        assert!(!REPLICA_OK_SQL.contains("read_only = 0"));
        let hg = MySql::hot_guard_sql(2, false);
        assert!(hg.contains("@@session.time_zone = '+00:00'"));
        assert!(hg.contains("t.ENGINE = 'InnoDB'"));
        assert!(hg.contains("t.TABLE_TYPE = 'BASE TABLE'"));
        assert!(hg.contains("@@global.read_only = 0"));
        assert!(hg.contains("@@global.super_read_only = 0"));
        assert!(hg.contains("@@session.character_set_client = 'utf8mb4'"));
        let hg_rep = MySql::hot_guard_sql(2, true);
        assert!(!hg_rep.contains("read_only = 0"));
    }

    #[test]
    fn mysql_tls_and_plaintext_opt_in_work() -> Result<()> {
        let remote_tls = build_opts("mysql://reader@10.0.0.1:3306/app", false, None)?;
        assert!(remote_tls.ssl_opts().is_some());
        let remote_disabled = build_opts(
            "mysql://reader@10.0.0.1:3306/app?ssl-mode=DISABLED",
            false,
            None,
        )?;
        assert!(remote_disabled.ssl_opts().is_none());
        let remote_disabled_us = build_opts(
            "mysql://reader@10.0.0.1:3306/app?ssl_mode=DISABLED",
            false,
            None,
        )?;
        assert!(remote_disabled_us.ssl_opts().is_none());
        let remote_insecure = build_opts("mysql://reader@10.0.0.1:3306/app", true, None)?;
        assert!(remote_insecure.ssl_opts().is_none());
        let tmp = tempfile::tempdir()?;
        assert!(
            build_opts(
                "mysql://reader@10.0.0.1:3306/app",
                false,
                Some(&tmp.path().join("missing.pem"))
            )
            .is_err()
        );
        Ok(())
    }
}
