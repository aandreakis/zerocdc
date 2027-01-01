//! PostgreSQL source and target adapter with native `rustls` TLS
//! and catalog qualification on connect, reconnect, and error only.

use super::pg_catalog::{
    Access, Binding, PgColType, PgKeyType, check_numeric_typmod, check_timestamp_typmod,
    probe_system_id, qualify_binding,
};
use super::{Spec, check_key_bounds, days_to_naive_date, page_limit, validate_row_for_spec};
use crate::binding::normalize_pg_endpoint;
use crate::codec::{Key, Row, Val, canonical_decimal, canonical_json};
use crate::config::{Deletes, Route};
use crate::tls::{PgTlsConnector, PgTlsMode, normalize_pg_url, validate_pg_url};
use crate::{
    ApplyOutcome, Change, Error, Field, PageBatch, Result, Snapshot, Source, SourceIdentity,
    TableStats, Target, TargetIdentity,
};
use async_trait::async_trait;
use chrono::NaiveDate;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error as StdError;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio_postgres::config::{Host as PgHost, SslMode};
use tokio_postgres::error::SqlState;
use tokio_postgres::tls::MakeTlsConnect;
use tokio_postgres::types::private::BytesMut;
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type, to_sql_checked};
use tokio_postgres::{Client, Config, IsolationLevel, NoTls, Row as PgRow, Transaction};

const PG_EPOCH_DATE_OFFSET: i32 = 10_957;
const PG_EPOCH_UNIX_MICROS: i64 = 946_684_800_000_000;

impl From<tokio_postgres::Error> for Error {
    fn from(e: tokio_postgres::Error) -> Self {
        classify_pg_state(e.code())
    }
}

pub(super) fn classify_pg_state(state: Option<&SqlState>) -> Error {
    match state.map(SqlState::code) {
        Some(code) if code.starts_with("08") => Error::Unavailable {
            msg: format!("PostgreSQL connection error (SQLSTATE {code})"),
            retry_after_ms: None,
        },
        Some(
            code @ ("40001" | "40P01" | "53100" | "53200" | "53300" | "55P03" | "57014" | "57P01"
            | "57P02" | "57P03"),
        ) => Error::Unavailable {
            msg: format!("PostgreSQL transient error (SQLSTATE {code})"),
            retry_after_ms: None,
        },
        None => Error::Unavailable {
            msg: "PostgreSQL connection or protocol error".into(),
            retry_after_ms: None,
        },
        Some(code) => Error::Hold(format!(
            "PostgreSQL rejected an operation (SQLSTATE {code})"
        )),
    }
}

/// Safe `uuid` wire codec (avoids pulling `tokio-postgres/with-uuid-1`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct PgUuid(pub [u8; 16]);

impl<'a> FromSql<'a> for PgUuid {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn StdError + Sync + Send>> {
        let arr: [u8; 16] = raw
            .try_into()
            .map_err(|_| "invalid PostgreSQL uuid byte length")?;
        Ok(Self(arr))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::UUID
    }
}

impl ToSql for PgUuid {
    fn to_sql(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
    ) -> std::result::Result<IsNull, Box<dyn StdError + Sync + Send>> {
        out.extend_from_slice(&self.0);
        Ok(IsNull::No)
    }

    to_sql_checked!();

    fn accepts(ty: &Type) -> bool {
        *ty == Type::UUID
    }
}

/// Safe `date` wire decoder that surfaces PostgreSQL `infinity` / `-infinity`
/// instead of silently failing or panicking.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PgDate {
    Finite(i32),
    Infinity,
    NegInfinity,
}

impl<'a> FromSql<'a> for PgDate {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn StdError + Sync + Send>> {
        let arr: [u8; 4] = raw
            .try_into()
            .map_err(|_| "invalid PostgreSQL date byte length")?;
        let pg_days = i32::from_be_bytes(arr);
        Ok(match pg_days {
            i32::MAX => Self::Infinity,
            i32::MIN => Self::NegInfinity,
            d => Self::Finite(d),
        })
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::DATE
    }
}

/// Safe `timestamp` / `timestamptz` wire decoder handling `infinity` / `-infinity`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PgTimestamp {
    Finite(i64),
    Infinity,
    NegInfinity,
}

impl<'a> FromSql<'a> for PgTimestamp {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn StdError + Sync + Send>> {
        let arr: [u8; 8] = raw
            .try_into()
            .map_err(|_| "invalid PostgreSQL timestamp byte length")?;
        let pg_micros = i64::from_be_bytes(arr);
        Ok(match pg_micros {
            i64::MAX => Self::Infinity,
            i64::MIN => Self::NegInfinity,
            m => Self::Finite(m),
        })
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::TIMESTAMP || *ty == Type::TIMESTAMPTZ
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct PgMicros(pub i64);

impl ToSql for PgMicros {
    fn to_sql(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
    ) -> std::result::Result<IsNull, Box<dyn StdError + Sync + Send>> {
        let pg_micros = self
            .0
            .checked_sub(PG_EPOCH_UNIX_MICROS)
            .ok_or("timestamp underflow converting to PostgreSQL epoch")?;
        out.extend_from_slice(&pg_micros.to_be_bytes());
        Ok(IsNull::No)
    }

    to_sql_checked!();

    fn accepts(ty: &Type) -> bool {
        *ty == Type::TIMESTAMP || *ty == Type::TIMESTAMPTZ
    }
}

fn pg_date_to_unix_days(key: &Key, col: &str, d: PgDate) -> Result<i32> {
    let pg_days = match d {
        PgDate::Finite(v) => v,
        PgDate::Infinity | PgDate::NegInfinity => {
            return Err(Error::Quarantined {
                key: key.clone(),
                reason: format!("PostgreSQL infinite date in column {col}"),
            });
        }
    };
    let unix_days =
        pg_days
            .checked_add(PG_EPOCH_DATE_OFFSET)
            .ok_or_else(|| Error::Quarantined {
                key: key.clone(),
                reason: format!("PostgreSQL date overflow in column {col}"),
            })?;
    days_to_naive_date(unix_days).map_err(|_| Error::Quarantined {
        key: key.clone(),
        reason: format!("PostgreSQL date outside years 0001..=9999 in column {col}"),
    })?;
    Ok(unix_days)
}

fn pg_ts_to_unix_micros(key: &Key, col: &str, ts: PgTimestamp) -> Result<i64> {
    let pg_micros = match ts {
        PgTimestamp::Finite(v) => v,
        PgTimestamp::Infinity | PgTimestamp::NegInfinity => {
            return Err(Error::Quarantined {
                key: key.clone(),
                reason: format!("PostgreSQL infinite timestamp in column {col}"),
            });
        }
    };
    pg_micros
        .checked_add(PG_EPOCH_UNIX_MICROS)
        .ok_or_else(|| Error::Quarantined {
            key: key.clone(),
            reason: format!("PostgreSQL timestamp overflow in column {col}"),
        })
}

fn build_pg_config(
    raw_url: &str,
    timeout_ms: u64,
    allow_insecure: bool,
) -> Result<(Config, PgTlsMode, String, u16, Option<PathBuf>)> {
    let (url, tls_mode, sslrootcert) = validate_pg_url(raw_url, allow_insecure)?;
    let normalized = normalize_pg_url(&url, tls_mode);
    let mut cfg = normalized
        .as_str()
        .parse::<Config>()
        .map_err(|_| Error::Config("invalid PostgreSQL connection URL".into()))?;
    if cfg.get_hosts().len() != 1
        || !cfg.get_hostaddrs().is_empty()
        || cfg.get_options().is_some()
        || cfg.get_user().is_none_or(str::is_empty)
        || cfg.get_dbname().is_none_or(str::is_empty)
    {
        return Err(Error::Config(
            "PostgreSQL URL requires a single host, user, and database without overrides".into(),
        ));
    }
    let host = match cfg.get_hosts().first() {
        Some(PgHost::Tcp(h)) => h.clone(),
        _ => {
            return Err(Error::Config("PostgreSQL URL must use a TCP host".into()));
        }
    };
    let port = cfg.get_ports().first().copied().unwrap_or(5432);
    match tls_mode {
        PgTlsMode::Disable => {
            cfg.ssl_mode(SslMode::Disable);
        }
        PgTlsMode::Require | PgTlsMode::VerifyFull => {
            cfg.ssl_mode(SslMode::Require);
        }
    }
    cfg.connect_timeout(Duration::from_millis(timeout_ms.max(1)));
    Ok((cfg, tls_mode, host, port, sslrootcert))
}

struct Driver(tokio::task::JoinHandle<std::result::Result<(), tokio_postgres::Error>>);

impl Drop for Driver {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn connect_raw(
    cfg: &Config,
    tls_mode: PgTlsMode,
    host: &str,
    port: u16,
    timeout_ms: u64,
    ca_cert: Option<&Path>,
) -> Result<(Client, Driver)> {
    let deadline = Duration::from_millis(timeout_ms.max(1));
    match tls_mode {
        PgTlsMode::Disable => {
            let (client, connection) = tokio::time::timeout(deadline, cfg.connect(NoTls))
                .await
                .map_err(|_| Error::Unavailable {
                msg: "PostgreSQL connect timed out".into(),
                retry_after_ms: None,
            })??;
            Ok((client, Driver(tokio::spawn(connection))))
        }
        PgTlsMode::Require | PgTlsMode::VerifyFull => {
            let stream = tokio::time::timeout(deadline, TcpStream::connect((host, port)))
                .await
                .map_err(|_| Error::Unavailable {
                    msg: "PostgreSQL TCP connect timed out".into(),
                    retry_after_ms: None,
                })?
                .map_err(|_| Error::Unavailable {
                    msg: "PostgreSQL TCP connect failed".into(),
                    retry_after_ms: None,
                })?;
            let mut connector = PgTlsConnector::new_with_ca(ca_cert)?;
            let tls = connector
                .make_tls_connect(host)
                .map_err(|_| Error::Config("invalid PostgreSQL TLS server name".into()))?;
            let (client, connection) = tokio::time::timeout(deadline, cfg.connect_raw(stream, tls))
                .await
                .map_err(|_| Error::Unavailable {
                    msg: "PostgreSQL TLS handshake timed out".into(),
                    retry_after_ms: None,
                })??;
            Ok((client, Driver(tokio::spawn(connection))))
        }
    }
}

fn collect_lookup_snapshot<T>(
    items: &[T],
    nonempty: bool,
    mut decode: impl FnMut(&T) -> Result<Option<Row>>,
) -> Result<Snapshot> {
    let mut rows = BTreeMap::new();
    let mut quarantined = Vec::new();
    let mut seen = BTreeSet::new();
    for item in items {
        match decode(item) {
            Ok(Some(decoded)) => {
                if !seen.insert(decoded.key.clone()) {
                    return Err(Error::Hold(
                        "duplicate PostgreSQL primary key in lookup".into(),
                    ));
                }
                rows.insert(decoded.key.clone(), decoded);
            }
            Ok(None) => {}
            Err(Error::Quarantined { key, .. }) => {
                if !seen.insert(key.clone()) {
                    return Err(Error::Hold(
                        "duplicate PostgreSQL primary key in lookup".into(),
                    ));
                }
                quarantined.push(key);
            }
            Err(err) => return Err(err),
        }
    }
    Ok(Snapshot {
        rows,
        nonempty,
        quarantined,
    })
}

fn pg_local_timeout_ms(timeout_ms: u64) -> u64 {
    (timeout_ms.max(1).saturating_mul(5) / 6).clamp(1, 25_000)
}

async fn pg_timeout<T>(
    timeout_ms: u64,
    fut: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    tokio::time::timeout(Duration::from_millis(timeout_ms.max(1)), fut)
        .await
        .map_err(|_| Error::Unavailable {
            msg: "PostgreSQL operation timed out".into(),
            retry_after_ms: None,
        })?
}

async fn set_local_timeouts(tx: &Transaction<'_>, timeout_ms: u64) -> Result<()> {
    let local_ms = pg_local_timeout_ms(timeout_ms);
    let sql = format!(
        "SET LOCAL lock_timeout = '{local_ms}ms'; SET LOCAL statement_timeout = '{local_ms}ms'"
    );
    pg_timeout(timeout_ms, async {
        tx.batch_execute(&sql).await?;
        Ok(())
    })
    .await
}

fn collect_page_batch<T>(
    items: &[T],
    mut decode: impl FnMut(&T) -> Result<Row>,
) -> Result<PageBatch> {
    let mut rows = Vec::with_capacity(items.len());
    let mut quarantined = Vec::new();
    let mut seen = BTreeSet::new();
    for item in items {
        match decode(item) {
            Ok(row) => {
                if !seen.insert(row.key.clone()) {
                    return Err(Error::Hold(
                        "duplicate PostgreSQL primary key in page".into(),
                    ));
                }
                rows.push(row);
            }
            Err(Error::Quarantined { key, reason }) => {
                if !seen.insert(key.clone()) {
                    return Err(Error::Hold(
                        "duplicate PostgreSQL primary key in page".into(),
                    ));
                }
                quarantined.push((key, reason));
            }
            Err(err) => return Err(err),
        }
    }
    Ok(PageBatch { rows, quarantined })
}

fn check_target_row_typmod(binding: &Binding, row: &Row) -> std::result::Result<(), String> {
    for (((name, _), (&col_ty, &typmod)), val) in binding
        .spec
        .fields
        .iter()
        .zip(binding.col_types.iter().zip(&binding.col_typmods))
        .zip(&row.vals)
    {
        match (col_ty, val) {
            (PgColType::Numeric, Val::Decimal(dec)) => {
                check_numeric_typmod(typmod, dec).map_err(|reason| format!("{name}: {reason}"))?;
            }
            (PgColType::Timestamp | PgColType::Timestamptz, Val::Timestamp(micros)) => {
                check_timestamp_typmod(typmod, *micros)
                    .map_err(|reason| format!("{name}: {reason}"))?;
            }
            _ => {}
        }
    }
    Ok(())
}

const STATS_SQL: &str = "
SELECT CASE WHEN c.reltuples < 0 THEN NULL ELSE c.reltuples::bigint END,
       CASE WHEN has_function_privilege('pg_catalog.pg_relation_size(regclass)'::regprocedure, 'EXECUTE')
            THEN pg_catalog.pg_relation_size(c.oid)
            ELSE greatest(c.relpages, 0)::bigint * 8192
       END
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND c.relname = $2";

pub(super) struct Postgres {
    cfg: Config,
    tls_mode: PgTlsMode,
    ca_cert: Option<PathBuf>,
    allow_replica: bool,
    host: String,
    port: u16,
    timeout_ms: u64,
    spec: Spec,
    access: Access,
    client: Client,
    driver: Driver,
    binding: Binding,
    qualified: bool,
    readonly: bool,
}

impl Postgres {
    pub(super) async fn connect(
        url: &str,
        spec: Spec,
        route: Option<&Route>,
        timeout_ms: u64,
        allow_replica: bool,
        allow_insecure: bool,
        ca_cert_opt: Option<&Path>,
    ) -> Result<Self> {
        let (cfg, tls_mode, host, port, sslrootcert) =
            build_pg_config(url, timeout_ms, allow_insecure)?;
        let ca_cert = ca_cert_opt.map(Path::to_path_buf).or(sslrootcert);
        let access = match route {
            None => Access::Source,
            Some(r) => Access::Target { deletes: r.deletes },
        };

        let (client, driver) =
            connect_raw(&cfg, tls_mode, &host, port, timeout_ms, ca_cert.as_deref()).await?;
        let system_id = probe_system_id(&client).await?;
        let mut this = Self {
            cfg,
            tls_mode,
            ca_cert,
            allow_replica,
            host,
            port,
            timeout_ms,
            spec: spec.clone(),
            access,
            client,
            driver,
            binding: Binding {
                spec: spec.clone(),
                names: spec.quoted('"'),
                db_name: String::new(),
                key_type: PgKeyType::Int8,
                col_types: Vec::new(),
                col_typmods: Vec::new(),
                lineage: String::new(),
                schema_hash: String::new(),
            },
            qualified: false,
            readonly: false,
        };
        this.qualify_with_system_id(system_id.as_deref()).await?;
        Ok(this)
    }

    fn endpoint_id(&self) -> String {
        normalize_pg_endpoint(
            &self.host,
            self.port,
            &self.binding.db_name,
            &self.binding.spec.schema,
            &self.binding.spec.table,
        )
    }

    async fn ensure_ready(&mut self) -> Result<()> {
        if self.driver.0.is_finished() {
            let (client, driver) = connect_raw(
                &self.cfg,
                self.tls_mode,
                &self.host,
                self.port,
                self.timeout_ms,
                self.ca_cert.as_deref(),
            )
            .await?;
            self.client = client;
            self.driver = driver;
            self.qualified = false;
        }
        if !self.qualified {
            let system_id = probe_system_id(&self.client).await?;
            self.qualify_with_system_id(system_id.as_deref()).await?;
        }
        Ok(())
    }

    async fn qualify_with_system_id(&mut self, system_id: Option<&str>) -> Result<()> {
        let timeout_ms = self.timeout_ms;
        let tx = pg_timeout(timeout_ms, async {
            Ok(self
                .client
                .build_transaction()
                .isolation_level(IsolationLevel::ReadCommitted)
                .read_only(true)
                .start()
                .await?)
        })
        .await?;
        set_local_timeouts(&tx, timeout_ms).await?;
        let eff_access = if self.readonly {
            Access::Source
        } else {
            self.access
        };
        let allow_replica = self.allow_replica && matches!(eff_access, Access::Source);
        let binding = pg_timeout(
            timeout_ms,
            qualify_binding(&tx, self.spec.clone(), eff_access, system_id, allow_replica),
        )
        .await?;
        pg_timeout(timeout_ms, async { Ok(tx.commit().await?) }).await?;
        if !self.binding.lineage.is_empty()
            && (binding.lineage != self.binding.lineage
                || binding.schema_hash != self.binding.schema_hash)
        {
            return Err(Error::Hold(
                "PostgreSQL lineage or mapped schema changed".into(),
            ));
        }
        self.binding = binding;
        self.qualified = true;
        Ok(())
    }

    fn key_param(key: &Key, key_type: PgKeyType) -> Result<Parameter> {
        match (key, key_type) {
            (Key::Int(v), PgKeyType::Int8) => Ok(Box::new(*v)),
            (Key::Uuid(b), PgKeyType::Uuid) => Ok(Box::new(PgUuid(*b))),
            (Key::Text(s), PgKeyType::Text | PgKeyType::Varchar) => {
                if s.contains('\0') {
                    return Err(Error::Hold("PostgreSQL text key contains NUL".into()));
                }
                Ok(Box::new(s.clone()))
            }
            _ => Err(Error::Config("key kind mismatch with PostgreSQL PK".into())),
        }
    }

    fn keys_array_param(keys: &[Key], key_type: PgKeyType) -> Result<Parameter> {
        match key_type {
            PgKeyType::Int8 => {
                let mut v = Vec::with_capacity(keys.len());
                for k in keys {
                    match k {
                        Key::Int(x) => v.push(*x),
                        _ => return Err(Error::Config("key kind mismatch".into())),
                    }
                }
                Ok(Box::new(v))
            }
            PgKeyType::Uuid => {
                let mut v = Vec::with_capacity(keys.len());
                for k in keys {
                    match k {
                        Key::Uuid(b) => v.push(PgUuid(*b)),
                        _ => return Err(Error::Config("key kind mismatch".into())),
                    }
                }
                Ok(Box::new(v))
            }
            PgKeyType::Text | PgKeyType::Varchar => {
                let mut v = Vec::with_capacity(keys.len());
                for k in keys {
                    match k {
                        Key::Text(s) => {
                            if s.contains('\0') {
                                return Err(Error::Hold("PostgreSQL text key contains NUL".into()));
                            }
                            v.push(s.clone());
                        }
                        _ => return Err(Error::Config("key kind mismatch".into())),
                    }
                }
                Ok(Box::new(v))
            }
        }
    }

    fn decode_key_at(row: &PgRow, idx: usize, key_type: PgKeyType) -> Result<Key> {
        match key_type {
            PgKeyType::Int8 => {
                let v: i64 = row
                    .try_get(idx)
                    .map_err(|_| Error::Hold("failed to decode bigint key".into()))?;
                Ok(Key::Int(v))
            }
            PgKeyType::Uuid => {
                let u: PgUuid = row
                    .try_get(idx)
                    .map_err(|_| Error::Hold("failed to decode uuid key".into()))?;
                Ok(Key::Uuid(u.0))
            }
            PgKeyType::Text | PgKeyType::Varchar => {
                let s: String = row
                    .try_get(idx)
                    .map_err(|_| Error::Hold("failed to decode text key".into()))?;
                Ok(Key::Text(s))
            }
        }
    }

    fn decode_optional_key_at(row: &PgRow, idx: usize, key_type: PgKeyType) -> Result<Option<Key>> {
        match key_type {
            PgKeyType::Int8 => row
                .try_get::<_, Option<i64>>(idx)
                .map(|o| o.map(Key::Int))
                .map_err(|_| Error::Hold("failed to decode optional bigint key".into())),
            PgKeyType::Uuid => row
                .try_get::<_, Option<PgUuid>>(idx)
                .map(|o| o.map(|u| Key::Uuid(u.0)))
                .map_err(|_| Error::Hold("failed to decode optional uuid key".into())),
            PgKeyType::Text | PgKeyType::Varchar => row
                .try_get::<_, Option<String>>(idx)
                .map(|o| o.map(Key::Text))
                .map_err(|_| Error::Hold("failed to decode optional text key".into())),
        }
    }

    fn decode_row(binding: &Binding, row: &PgRow) -> Result<Row> {
        let key = Self::decode_key_at(row, 0, binding.key_type)?;
        let mut vals = Vec::with_capacity(binding.spec.fields.len());
        for (i, ((name, &field), &col_ty)) in binding
            .spec
            .fields
            .iter()
            .zip(&binding.col_types)
            .enumerate()
        {
            let idx = i + 1;
            let val = match (field, col_ty) {
                (Field::Int, PgColType::Int8) => row
                    .try_get::<_, Option<i64>>(idx)
                    .map(|o| o.map_or(Val::Null, Val::Int))
                    .map_err(|_| Error::Hold(format!("cannot decode int column {name}")))?,
                (Field::Text, PgColType::Text | PgColType::Varchar) => row
                    .try_get::<_, Option<String>>(idx)
                    .map(|o| o.map_or(Val::Null, Val::Text))
                    .map_err(|_| Error::Hold(format!("cannot decode text column {name}")))?,
                (Field::Bool, PgColType::Bool) => row
                    .try_get::<_, Option<bool>>(idx)
                    .map(|o| o.map_or(Val::Null, Val::Bool))
                    .map_err(|_| Error::Hold(format!("cannot decode bool column {name}")))?,
                (Field::Date, PgColType::Date) => match row
                    .try_get::<_, Option<PgDate>>(idx)
                    .map_err(|_| Error::Hold(format!("cannot decode date column {name}")))?
                {
                    None => Val::Null,
                    Some(d) => Val::Date(pg_date_to_unix_days(&key, name, d)?),
                },
                (Field::Timestamp, PgColType::Timestamp | PgColType::Timestamptz) => match row
                    .try_get::<_, Option<PgTimestamp>>(idx)
                    .map_err(|_| Error::Hold(format!("cannot decode timestamp column {name}")))?
                {
                    None => Val::Null,
                    Some(ts) => Val::Timestamp(pg_ts_to_unix_micros(&key, name, ts)?),
                },
                (Field::Uuid, PgColType::Uuid) => row
                    .try_get::<_, Option<PgUuid>>(idx)
                    .map(|o| o.map_or(Val::Null, |u| Val::Uuid(u.0)))
                    .map_err(|_| Error::Hold(format!("cannot decode uuid column {name}")))?,
                (Field::Decimal, PgColType::Numeric) => {
                    match row
                        .try_get::<_, Option<String>>(idx)
                        .map_err(|_| Error::Hold(format!("cannot decode numeric column {name}")))?
                    {
                        None => Val::Null,
                        Some(raw) => {
                            let norm = canonical_decimal(&raw).map_err(|_| Error::Quarantined {
                                key: key.clone(),
                                reason: format!("non-finite numeric value in column {name}"),
                            })?;
                            Val::Decimal(norm)
                        }
                    }
                }
                (Field::Json, PgColType::Json | PgColType::Jsonb) => {
                    match row
                        .try_get::<_, Option<String>>(idx)
                        .map_err(|_| Error::Hold(format!("cannot decode json column {name}")))?
                    {
                        None => Val::Null,
                        Some(raw) => {
                            let norm = canonical_json(&raw).map_err(|_| {
                                Error::Hold(format!("invalid JSON in column {name}"))
                            })?;
                            Val::Json(norm)
                        }
                    }
                }
                _ => {
                    return Err(Error::Hold(format!(
                        "unsupported PostgreSQL column mapping on {name}"
                    )));
                }
            };
            vals.push(val);
        }
        Ok(Row { key, vals })
    }

    fn where_bounds_sql(
        key_col: &str,
        after: Option<&Key>,
        high: Option<&Key>,
        key_type: PgKeyType,
    ) -> Result<(String, Vec<Parameter>)> {
        let mut params = Vec::new();
        let clause = match (after, high) {
            (None, None) => String::new(),
            (Some(a), None) => {
                params.push(Self::key_param(a, key_type)?);
                format!("WHERE {key_col} > $1")
            }
            (None, Some(h)) => {
                params.push(Self::key_param(h, key_type)?);
                format!("WHERE {key_col} <= $1")
            }
            (Some(a), Some(h)) => {
                params.push(Self::key_param(a, key_type)?);
                params.push(Self::key_param(h, key_type)?);
                format!("WHERE {key_col} > $1 AND {key_col} <= $2")
            }
        };
        Ok((clause, params))
    }

    async fn range_query(
        &mut self,
        after: Option<&Key>,
        high: Option<&Key>,
        limit: usize,
        cols_mode: RangeCols,
        desc: bool,
    ) -> Result<Vec<PgRow>> {
        if !check_key_bounds(after, high, self.binding.spec.key_kind)? {
            return Ok(Vec::new());
        }
        let lim = page_limit(limit)?;
        self.ensure_ready().await?;
        let binding = self.binding.clone();
        let timeout_ms = self.timeout_ms;
        let tx = match pg_timeout(timeout_ms, async {
            Ok(self
                .client
                .build_transaction()
                .isolation_level(IsolationLevel::RepeatableRead)
                .read_only(true)
                .start()
                .await?)
        })
        .await
        {
            Ok(tx) => tx,
            Err(err) => {
                self.qualified = false;
                return Err(err);
            }
        };
        let res: Result<Vec<PgRow>> = pg_timeout(timeout_ms, async {
            set_local_timeouts(&tx, timeout_ms).await?;
            let projection = match cols_mode {
                RangeCols::KeyOnly => binding.names.key.clone(),
                RangeCols::Full => binding.select_projection(),
            };
            let (where_sql, mut params) =
                Self::where_bounds_sql(&binding.names.key, after, high, binding.key_type)?;
            let limit_idx = params.len() + 1;
            params.push(Box::new(lim));
            let dir = if desc { "DESC" } else { "ASC" };
            let sql = format!(
                "SELECT {projection} FROM {} {where_sql} ORDER BY {} {dir} LIMIT ${limit_idx}",
                binding.names.relation, binding.names.key
            );
            let args: Vec<&(dyn ToSql + Sync)> = params.iter().map(|p| p.as_ref() as _).collect();
            let rows = tx.query(&sql, &args).await?;
            Ok(rows)
        })
        .await;
        match res {
            Ok(rows) => {
                if let Err(err) = pg_timeout(timeout_ms, async { Ok(tx.commit().await?) }).await {
                    self.qualified = false;
                    return Err(err);
                }
                Ok(rows)
            }
            Err(err) => {
                self.qualified = false;
                Err(err)
            }
        }
    }

    fn build_upsert_sql(&self) -> String {
        let names = &self.binding.names;
        let mut unnest_args = Vec::with_capacity(self.binding.col_types.len() + 1);
        let mut aliases = Vec::with_capacity(self.binding.col_types.len() + 1);
        let mut select_exprs = Vec::with_capacity(self.binding.col_types.len() + 1);

        unnest_args.push(format!("$1::{}", self.binding.key_type.array_sql()));
        aliases.push("k".to_owned());
        select_exprs.push("u.k".to_owned());

        for (i, &col_ty) in self.binding.col_types.iter().enumerate() {
            let idx = i + 2;
            let alias = format!("c{i}");
            unnest_args.push(format!("${idx}::{}", col_ty.unnest_element_sql()));
            select_exprs.push(col_ty.cast_expr(&format!("u.{alias}")));
            aliases.push(alias);
        }
        let assignments = names
            .fields
            .iter()
            .map(|c| format!("{c} = EXCLUDED.{c}"))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "INSERT INTO {} AS dst ({}) SELECT {} FROM unnest({}) AS u({}) ON CONFLICT ({}) DO UPDATE SET {assignments}",
            names.relation,
            names.projection,
            select_exprs.join(", "),
            unnest_args.join(", "),
            aliases.join(", "),
            names.key
        )
    }

    fn build_upsert_params(&self, puts: &[&Row]) -> Result<Vec<Parameter>> {
        let keys: Vec<Key> = puts.iter().map(|r| r.key.clone()).collect();
        let mut args: Vec<Parameter> = vec![Self::keys_array_param(&keys, self.binding.key_type)?];
        for (idx, ((name, &field), &col_ty)) in self
            .binding
            .spec
            .fields
            .iter()
            .zip(&self.binding.col_types)
            .enumerate()
        {
            let param: Parameter = match (field, col_ty) {
                (Field::Int, PgColType::Int8) => {
                    let mut v = Vec::with_capacity(puts.len());
                    for r in puts {
                        match r.vals.get(idx) {
                            Some(Val::Null) => v.push(None),
                            Some(Val::Int(x)) => v.push(Some(*x)),
                            _ => return Err(Error::Hold(format!("int mismatch on {name}"))),
                        }
                    }
                    Box::new(v)
                }
                (Field::Text, PgColType::Text | PgColType::Varchar) => {
                    let mut v = Vec::with_capacity(puts.len());
                    for r in puts {
                        match r.vals.get(idx) {
                            Some(Val::Null) => v.push(None),
                            Some(Val::Text(s)) => v.push(Some(s.clone())),
                            _ => return Err(Error::Hold(format!("text mismatch on {name}"))),
                        }
                    }
                    Box::new(v)
                }
                (Field::Bool, PgColType::Bool) => {
                    let mut v = Vec::with_capacity(puts.len());
                    for r in puts {
                        match r.vals.get(idx) {
                            Some(Val::Null) => v.push(None),
                            Some(Val::Bool(b)) => v.push(Some(*b)),
                            _ => return Err(Error::Hold(format!("bool mismatch on {name}"))),
                        }
                    }
                    Box::new(v)
                }
                (Field::Date, PgColType::Date) => {
                    let mut v: Vec<Option<NaiveDate>> = Vec::with_capacity(puts.len());
                    for r in puts {
                        match r.vals.get(idx) {
                            Some(Val::Null) => v.push(None),
                            Some(Val::Date(d)) => v.push(Some(days_to_naive_date(*d)?)),
                            _ => return Err(Error::Hold(format!("date mismatch on {name}"))),
                        }
                    }
                    Box::new(v)
                }
                (Field::Timestamp, PgColType::Timestamp | PgColType::Timestamptz) => {
                    let mut v: Vec<Option<PgMicros>> = Vec::with_capacity(puts.len());
                    for r in puts {
                        match r.vals.get(idx) {
                            Some(Val::Null) => v.push(None),
                            Some(Val::Timestamp(m)) => v.push(Some(PgMicros(*m))),
                            _ => return Err(Error::Hold(format!("timestamp mismatch on {name}"))),
                        }
                    }
                    Box::new(v)
                }
                (Field::Uuid, PgColType::Uuid) => {
                    let mut v: Vec<Option<PgUuid>> = Vec::with_capacity(puts.len());
                    for r in puts {
                        match r.vals.get(idx) {
                            Some(Val::Null) => v.push(None),
                            Some(Val::Uuid(b)) => v.push(Some(PgUuid(*b))),
                            _ => return Err(Error::Hold(format!("uuid mismatch on {name}"))),
                        }
                    }
                    Box::new(v)
                }
                (Field::Decimal, PgColType::Numeric) => {
                    let mut v = Vec::with_capacity(puts.len());
                    for r in puts {
                        match r.vals.get(idx) {
                            Some(Val::Null) => v.push(None),
                            Some(Val::Decimal(d)) => v.push(Some(d.clone())),
                            _ => return Err(Error::Hold(format!("decimal mismatch on {name}"))),
                        }
                    }
                    Box::new(v)
                }
                (Field::Json, PgColType::Json | PgColType::Jsonb) => {
                    let mut v = Vec::with_capacity(puts.len());
                    for r in puts {
                        match r.vals.get(idx) {
                            Some(Val::Null) => v.push(None),
                            Some(Val::Json(j)) => v.push(Some(j.clone())),
                            _ => return Err(Error::Hold(format!("json mismatch on {name}"))),
                        }
                    }
                    Box::new(v)
                }
                _ => return Err(Error::Hold(format!("column type mismatch on {name}"))),
            };
            args.push(param);
        }
        Ok(args)
    }

    async fn verify_readback_keys(
        &mut self,
        expected: &BTreeMap<Key, &Change>,
    ) -> Result<Vec<Key>> {
        if expected.is_empty() {
            return Ok(Vec::new());
        }
        let keys: Vec<Key> = expected.keys().cloned().collect();
        let keys_param = Self::keys_array_param(&keys, self.binding.key_type)?;
        let sql = format!(
            "SELECT {} FROM ONLY {} WHERE {} = ANY($1::{})",
            self.binding.select_projection(),
            self.binding.names.relation,
            self.binding.names.key,
            self.binding.key_type.array_sql()
        );
        let timeout_ms = self.timeout_ms;
        let tx = pg_timeout(timeout_ms, async {
            Ok(self
                .client
                .build_transaction()
                .isolation_level(IsolationLevel::ReadCommitted)
                .read_only(true)
                .start()
                .await?)
        })
        .await?;
        let actual = pg_timeout(timeout_ms, async {
            set_local_timeouts(&tx, timeout_ms).await?;
            let raw = tx.query(&sql, &[keys_param.as_ref()]).await?;
            let mut actual = BTreeMap::new();
            for r in &raw {
                let decoded = Self::decode_row(&self.binding, r)?;
                if actual.insert(decoded.key.clone(), decoded).is_some() {
                    return Err(Error::Hold("duplicate PostgreSQL readback key".into()));
                }
            }
            Ok(actual)
        })
        .await?;
        pg_timeout(timeout_ms, async { Ok(tx.commit().await?) }).await?;
        let mut disputed = Vec::new();
        for (k, ch) in expected {
            if actual.get(k) != ch.row.as_ref() {
                disputed.push(k.clone());
            }
        }
        Ok(disputed)
    }

    fn partition_changes<'a>(&self, changes: &'a [Change]) -> Result<PartitionedChanges<'a>> {
        let mut healthy = BTreeMap::new();
        let mut quarantined = Vec::new();
        let mut seen = BTreeSet::new();
        let deletes_allowed = matches!(
            self.access,
            Access::Target {
                deletes: Deletes::Mirror
            }
        );
        for c in changes {
            if c.ord <= 0 || c.key.kind() != self.binding.spec.key_kind {
                return Err(Error::Hold(
                    "invalid change ord or key kind for PostgreSQL target".into(),
                ));
            }
            if !seen.insert(c.key.clone()) {
                return Err(Error::Hold("duplicate key in PostgreSQL batch".into()));
            }
            match &c.row {
                Some(row) => {
                    validate_row_for_spec(&self.binding.spec, &c.key, row, true)?;
                    if let Err(reason) = check_target_row_typmod(&self.binding, row) {
                        quarantined.push((c.key.clone(), reason));
                    } else {
                        healthy.insert(c.key.clone(), c);
                    }
                }
                None if !deletes_allowed => {
                    return Err(Error::Hold(
                        "PostgreSQL deletion requires mirror deletes authority".into(),
                    ));
                }
                None => {
                    healthy.insert(c.key.clone(), c);
                }
            }
        }
        Ok(PartitionedChanges {
            healthy,
            quarantined,
        })
    }
}

struct PartitionedChanges<'a> {
    healthy: BTreeMap<Key, &'a Change>,
    quarantined: Vec<(Key, String)>,
}

enum RangeCols {
    KeyOnly,
    Full,
}

type Parameter = Box<dyn ToSql + Send + Sync>;

#[async_trait]
impl Source for Postgres {
    async fn qualify(&mut self) -> Result<SourceIdentity> {
        if self.driver.0.is_finished() {
            let (client, driver) = connect_raw(
                &self.cfg,
                self.tls_mode,
                &self.host,
                self.port,
                self.timeout_ms,
                self.ca_cert.as_deref(),
            )
            .await?;
            self.client = client;
            self.driver = driver;
        }
        let system_id = probe_system_id(&self.client).await?;
        self.qualify_with_system_id(system_id.as_deref()).await?;
        Ok(SourceIdentity {
            lineage: self.binding.lineage.clone(),
            schema_hash: Some(self.binding.schema_hash.clone()),
            lineage_restricted: system_id.is_none(),
            snapshot_atomic_lookup: true,
            col_formats: self.binding.col_formats(),
            endpoint_id: Some(self.endpoint_id()),
        })
    }

    async fn upper(&mut self, after: Option<&Key>, high: Option<&Key>) -> Result<Option<Key>> {
        let rows = self
            .range_query(after, high, 1, RangeCols::KeyOnly, true)
            .await?;
        rows.first()
            .map(|r| Self::decode_key_at(r, 0, self.binding.key_type))
            .transpose()
    }

    async fn page(
        &mut self,
        after: Option<&Key>,
        high: Option<&Key>,
        limit: usize,
    ) -> Result<Vec<Row>> {
        let rows = self
            .range_query(after, high, limit, RangeCols::Full, false)
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        let mut seen = BTreeSet::new();
        for r in &rows {
            let row = Self::decode_row(&self.binding, r)?;
            if !seen.insert(row.key.clone()) {
                return Err(Error::Hold(
                    "duplicate PostgreSQL primary key in page".into(),
                ));
            }
            out.push(row);
        }
        Ok(out)
    }

    async fn page_batch(
        &mut self,
        after: Option<&Key>,
        high: Option<&Key>,
        limit: usize,
    ) -> Result<PageBatch> {
        let rows = self
            .range_query(after, high, limit, RangeCols::Full, false)
            .await?;
        let binding = self.binding.clone();
        collect_page_batch(&rows, |r| Self::decode_row(&binding, r))
    }

    async fn lookup(&mut self, keys: &[Key]) -> Result<Snapshot> {
        for k in keys {
            if k.kind() != self.binding.spec.key_kind {
                return Err(Error::Config("lookup key kind mismatch".into()));
            }
        }
        self.ensure_ready().await?;
        let binding = self.binding.clone();
        let timeout_ms = self.timeout_ms;
        let tx = match pg_timeout(timeout_ms, async {
            Ok(self
                .client
                .build_transaction()
                .isolation_level(IsolationLevel::RepeatableRead)
                .read_only(true)
                .start()
                .await?)
        })
        .await
        {
            Ok(tx) => tx,
            Err(err) => {
                self.qualified = false;
                return Err(err);
            }
        };

        let result: Result<Snapshot> = pg_timeout(timeout_ms, async {
            set_local_timeouts(&tx, timeout_ms).await?;
            if keys.is_empty() {
                let exists_sql = format!(
                    "SELECT EXISTS(SELECT 1 FROM {} LIMIT 1)",
                    binding.names.relation
                );
                let row = tx.query_one(&exists_sql, &[]).await?;
                let nonempty: bool = row
                    .try_get(0)
                    .map_err(|_| Error::Hold("missing PostgreSQL nonempty flag".into()))?;
                Ok(Snapshot {
                    rows: BTreeMap::new(),
                    nonempty,
                    quarantined: Vec::new(),
                })
            } else {
                let unique: Vec<Key> = keys
                    .iter()
                    .cloned()
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();
                let keys_param = Self::keys_array_param(&unique, binding.key_type)?;
                let sql = format!(
                    "SELECT {}, EXISTS(SELECT 1 FROM {} LIMIT 1) FROM (SELECT 1) AS guard LEFT JOIN {} ON {} = ANY($1::{}) ORDER BY {}",
                    binding.select_projection(),
                    binding.names.relation,
                    binding.names.relation,
                    binding.names.key,
                    binding.key_type.array_sql(),
                    binding.names.key
                );
                let raw = tx.query(&sql, &[keys_param.as_ref()]).await?;
                let first = raw
                    .first()
                    .ok_or_else(|| Error::Hold("missing PostgreSQL existence guard".into()))?;
                let nonempty: bool = first
                    .try_get(binding.spec.fields.len() + 1)
                    .map_err(|_| Error::Hold("missing PostgreSQL nonempty flag".into()))?;
                collect_lookup_snapshot(&raw, nonempty, |r| {
                    if Self::decode_optional_key_at(r, 0, binding.key_type)?.is_some() {
                        Ok(Some(Self::decode_row(&binding, r)?))
                    } else {
                        Ok(None)
                    }
                })
            }
        })
        .await;

        match result {
            Ok(snap) => {
                if let Err(err) = pg_timeout(timeout_ms, async { Ok(tx.commit().await?) }).await {
                    self.qualified = false;
                    return Err(err);
                }
                Ok(snap)
            }
            Err(err) => {
                if !matches!(err, Error::Quarantined { .. }) {
                    self.qualified = false;
                }
                Err(err)
            }
        }
    }

    async fn table_stats(&mut self) -> Result<TableStats> {
        self.ensure_ready().await?;
        let timeout_ms = self.timeout_ms;
        let row = match pg_timeout(timeout_ms, async {
            Ok(self
                .client
                .query_one(
                    STATS_SQL,
                    &[&self.binding.spec.schema, &self.binding.spec.table],
                )
                .await?)
        })
        .await
        {
            Ok(r) => r,
            Err(err) => {
                self.qualified = false;
                return Err(err);
            }
        };
        let est_rows: Option<u64> = row
            .try_get::<_, Option<i64>>(0)
            .ok()
            .flatten()
            .and_then(|v| u64::try_from(v).ok());
        let rel_bytes: Option<u64> = row
            .try_get::<_, Option<i64>>(1)
            .ok()
            .flatten()
            .and_then(|v| u64::try_from(v).ok());
        Ok(TableStats {
            est_rows,
            rel_bytes,
        })
    }
}

#[async_trait]
impl Target for Postgres {
    async fn qualify(&mut self) -> Result<TargetIdentity> {
        self.readonly = false;
        if self.driver.0.is_finished() {
            let (client, driver) = connect_raw(
                &self.cfg,
                self.tls_mode,
                &self.host,
                self.port,
                self.timeout_ms,
                self.ca_cert.as_deref(),
            )
            .await?;
            self.client = client;
            self.driver = driver;
        }
        let system_id = probe_system_id(&self.client).await?;
        self.qualify_with_system_id(system_id.as_deref()).await?;
        Ok(TargetIdentity {
            lineage: self.binding.lineage.clone(),
            schema_hash: self.binding.schema_hash.clone(),
            lineage_restricted: system_id.is_none(),
            peak_version: None,
            col_formats: self.binding.col_formats(),
            endpoint_id: Some(self.endpoint_id()),
        })
    }

    async fn qualify_readonly(&mut self) -> Result<TargetIdentity> {
        self.readonly = true;
        if self.driver.0.is_finished() {
            let (client, driver) = connect_raw(
                &self.cfg,
                self.tls_mode,
                &self.host,
                self.port,
                self.timeout_ms,
                self.ca_cert.as_deref(),
            )
            .await?;
            self.client = client;
            self.driver = driver;
        }
        let system_id = probe_system_id(&self.client).await?;
        self.qualify_with_system_id(system_id.as_deref()).await?;
        Ok(TargetIdentity {
            lineage: self.binding.lineage.clone(),
            schema_hash: self.binding.schema_hash.clone(),
            lineage_restricted: system_id.is_none(),
            peak_version: None,
            col_formats: self.binding.col_formats(),
            endpoint_id: Some(self.endpoint_id()),
        })
    }

    async fn keys(
        &mut self,
        after: Option<&Key>,
        high: Option<&Key>,
        limit: usize,
        _first_page: bool,
    ) -> Result<Vec<Key>> {
        let rows = self
            .range_query(after, high, limit, RangeCols::KeyOnly, false)
            .await?;
        rows.iter()
            .map(|r| Self::decode_key_at(r, 0, self.binding.key_type))
            .collect()
    }

    async fn lookup(&mut self, keys: &[Key]) -> Result<BTreeMap<Key, Row>> {
        let (rows, _corrupted) = self.lookup_with_corrupted(keys).await?;
        Ok(rows)
    }

    async fn lookup_with_corrupted(
        &mut self,
        keys: &[Key],
    ) -> Result<(BTreeMap<Key, Row>, BTreeSet<Key>)> {
        const PG_LOOKUP_CHUNK: usize = 1024;
        if keys.is_empty() {
            return Ok((BTreeMap::new(), BTreeSet::new()));
        }
        for k in keys {
            if k.kind() != self.binding.spec.key_kind {
                return Err(Error::Config(
                    "PostgreSQL target lookup key kind mismatch".into(),
                ));
            }
        }
        self.ensure_ready().await?;
        let binding = self.binding.clone();
        let timeout_ms = self.timeout_ms;
        let unique: Vec<Key> = keys
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let tx = match pg_timeout(timeout_ms, async {
            Ok(self
                .client
                .build_transaction()
                .isolation_level(IsolationLevel::ReadCommitted)
                .read_only(true)
                .start()
                .await?)
        })
        .await
        {
            Ok(tx) => tx,
            Err(err) => {
                self.qualified = false;
                return Err(err);
            }
        };
        let res: Result<(BTreeMap<Key, Row>, BTreeSet<Key>)> = pg_timeout(timeout_ms, async {
            set_local_timeouts(&tx, timeout_ms).await?;
            let sql = format!(
                "SELECT {} FROM ONLY {} WHERE {} = ANY($1::{}) ORDER BY {}",
                binding.select_projection(),
                binding.names.relation,
                binding.names.key,
                binding.key_type.array_sql(),
                binding.names.key
            );
            let mut out = BTreeMap::new();
            let mut corrupted = BTreeSet::new();
            for chunk in unique.chunks(PG_LOOKUP_CHUNK) {
                let keys_param = Self::keys_array_param(chunk, binding.key_type)?;
                let raw = tx.query(&sql, &[keys_param.as_ref()]).await?;
                for r in &raw {
                    match Self::decode_row(&binding, r) {
                        Ok(decoded) => {
                            if out.insert(decoded.key.clone(), decoded).is_some() {
                                return Err(Error::Hold(
                                    "duplicate PostgreSQL primary key in target lookup".into(),
                                ));
                            }
                        }
                        Err(Error::Quarantined { key, .. }) => {
                            // Treat an unreadable existing destination row (e.g. infinite date)
                            // as drift so CBW Refresh overwrites it and audit counts it mismatched.
                            corrupted.insert(key);
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
            Ok((out, corrupted))
        })
        .await;
        match res {
            Ok(pair) => {
                if let Err(err) = pg_timeout(timeout_ms, async { Ok(tx.commit().await?) }).await {
                    self.qualified = false;
                    return Err(err);
                }
                Ok(pair)
            }
            Err(err) => {
                if !matches!(err, Error::Quarantined { .. }) {
                    self.qualified = false;
                }
                Err(err)
            }
        }
    }

    async fn apply(&mut self, changes: &[Change], verify_readback: bool) -> Result<ApplyOutcome> {
        if self.readonly {
            return Err(Error::before_effect(Error::Denied(
                "cannot apply writes through a read-only qualified PostgreSQL target".into(),
            )));
        }
        // Strict BeforeEffect validation phase before any mutating SQL is issued.
        let PartitionedChanges {
            healthy: expected,
            quarantined,
        } = self
            .partition_changes(changes)
            .map_err(Error::before_effect)?;
        if expected.is_empty() {
            return if quarantined.is_empty() {
                Ok(ApplyOutcome::Confirmed)
            } else {
                Ok(ApplyOutcome::PartialQuarantined { quarantined })
            };
        }
        self.ensure_ready().await.map_err(Error::before_effect)?;

        let puts: Vec<&Row> = expected.values().filter_map(|c| c.row.as_ref()).collect();
        let removes: Vec<Key> = expected
            .iter()
            .filter(|&(_, c)| c.row.is_none())
            .map(|(k, _)| k.clone())
            .collect();
        let upsert_params = if puts.is_empty() {
            None
        } else {
            Some(
                self.build_upsert_params(&puts)
                    .map_err(Error::before_effect)?,
            )
        };
        let delete_param = if removes.is_empty() {
            None
        } else {
            Some(
                Self::keys_array_param(&removes, self.binding.key_type)
                    .map_err(Error::before_effect)?,
            )
        };
        let upsert_sql = self.build_upsert_sql();
        let delete_sql = format!(
            "DELETE FROM ONLY {} WHERE {} = ANY($1::{})",
            self.binding.names.relation,
            self.binding.names.key,
            self.binding.key_type.array_sql()
        );

        let timeout_ms = self.timeout_ms;
        let tx = pg_timeout(timeout_ms, async {
            Ok(self
                .client
                .build_transaction()
                .isolation_level(IsolationLevel::ReadCommitted)
                .read_only(false)
                .start()
                .await?)
        })
        .await
        .map_err(|e| {
            self.qualified = false;
            Error::before_effect(e)
        })?;

        set_local_timeouts(&tx, timeout_ms).await.map_err(|e| {
            self.qualified = false;
            Error::before_effect(e)
        })?;

        // First mutating SQL starts below; errors from here onward are NOT wrapped in BeforeEffect
        // unless the transaction is explicitly confirmed rolled back.
        if let Some(params) = &upsert_params {
            let args: Vec<&(dyn ToSql + Sync)> = params.iter().map(|p| p.as_ref() as _).collect();
            let count = match pg_timeout(timeout_ms, async {
                Ok(tx.execute(&upsert_sql, &args).await?)
            })
            .await
            {
                Ok(n) => n,
                Err(e) => {
                    self.qualified = false;
                    return Err(e);
                }
            };
            if count != puts.len() as u64 {
                self.qualified = false;
                return Err(Error::Hold("PostgreSQL upsert row count mismatch".into()));
            }
        }
        if let Some(param) = &delete_param {
            let count = match pg_timeout(timeout_ms, async {
                Ok(tx.execute(&delete_sql, &[param.as_ref()]).await?)
            })
            .await
            {
                Ok(n) => n,
                Err(e) => {
                    self.qualified = false;
                    return Err(e);
                }
            };
            if count > removes.len() as u64 {
                self.qualified = false;
                return Err(Error::Hold("PostgreSQL delete exceeded batch scope".into()));
            }
        }

        if let Err(e) = pg_timeout(timeout_ms, async { Ok(tx.commit().await?) }).await {
            self.qualified = false;
            return Err(e);
        }

        if !verify_readback || expected.is_empty() {
            return if quarantined.is_empty() {
                Ok(ApplyOutcome::Confirmed)
            } else {
                Ok(ApplyOutcome::PartialQuarantined { quarantined })
            };
        }

        let disputed = match self.verify_readback_keys(&expected).await {
            Ok(d) => d,
            Err(e) => {
                if !matches!(e, Error::Quarantined { .. }) {
                    self.qualified = false;
                }
                return Err(e);
            }
        };
        if disputed.is_empty() {
            return if quarantined.is_empty() {
                Ok(ApplyOutcome::Confirmed)
            } else {
                Ok(ApplyOutcome::PartialQuarantined { quarantined })
            };
        }
        if quarantined.is_empty() {
            Ok(ApplyOutcome::Disputed {
                keys: disputed,
                observed_high: None,
            })
        } else {
            Ok(ApplyOutcome::Mixed {
                disputed,
                observed_high: None,
                quarantined,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::KeyKind;
    use chrono::{DateTime, NaiveDate, Utc};

    #[test]
    fn sqlstate_classification_matches_v2_policy() {
        for code in [
            "08000", "08003", "08006", "40001", "40P01", "53100", "53200", "53300", "55P03",
            "57014", "57P01", "57P02", "57P03",
        ] {
            let err = classify_pg_state(Some(&SqlState::from_code(code)));
            assert!(
                matches!(err, Error::Unavailable { .. }),
                "expected Unavailable for SQLSTATE {code}"
            );
        }
        assert!(matches!(classify_pg_state(None), Error::Unavailable { .. }));
        for code in ["23505", "42501", "28P01", "53400", "57P04"] {
            assert!(matches!(
                classify_pg_state(Some(&SqlState::from_code(code))),
                Error::Hold(_)
            ));
        }
    }

    #[test]
    fn pg_epoch_offsets_and_infinity_quarantine_are_exact() -> Result<()> {
        let d2000 =
            NaiveDate::from_ymd_opt(2000, 1, 1).ok_or_else(|| Error::Config("bad date".into()))?;
        assert_eq!(super::super::validate_date(d2000)?, PG_EPOCH_DATE_OFFSET);

        let ts2000 = DateTime::<Utc>::from_timestamp_micros(PG_EPOCH_UNIX_MICROS)
            .ok_or_else(|| Error::Config("bad ts".into()))?;
        assert_eq!(
            ts2000.format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            "2000-01-01T00:00:00Z"
        );

        let k = Key::Int(42);
        assert_eq!(pg_date_to_unix_days(&k, "d", PgDate::Finite(0))?, 10_957);
        assert!(matches!(
            pg_date_to_unix_days(&k, "d", PgDate::Infinity),
            Err(Error::Quarantined { key, .. }) if key == k
        ));
        assert!(matches!(
            pg_date_to_unix_days(&k, "d", PgDate::NegInfinity),
            Err(Error::Quarantined { key, .. }) if key == k
        ));
        assert!(matches!(
            pg_ts_to_unix_micros(&k, "t", PgTimestamp::Infinity),
            Err(Error::Quarantined { key, .. }) if key == k
        ));
        assert_eq!(
            pg_ts_to_unix_micros(&k, "t", PgTimestamp::Finite(0))?,
            PG_EPOCH_UNIX_MICROS
        );
        Ok(())
    }

    #[test]
    fn pg_uuid_wire_codec_round_trips() -> Result<()> {
        let raw = [1u8, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
        let mut buf = BytesMut::new();
        let u = PgUuid(raw);
        let null = u
            .to_sql(&Type::UUID, &mut buf)
            .map_err(|e| Error::Store(e.to_string()))?;
        assert!(matches!(null, IsNull::No));
        let decoded =
            PgUuid::from_sql(&Type::UUID, &buf).map_err(|e| Error::Store(e.to_string()))?;
        assert_eq!(decoded, u);
        assert!(PgUuid::from_sql(&Type::UUID, &[1, 2, 3]).is_err());
        Ok(())
    }

    #[test]
    fn pg_tls_policy_accepts_remote_verify_full_and_opt_in_disable() -> Result<()> {
        let (local_cfg, local_mode, _, _, _) =
            build_pg_config("postgresql://u:p@127.0.0.1:5432/db", 5000, false)?;
        assert_eq!(local_mode, PgTlsMode::Disable);
        assert_eq!(local_cfg.get_ssl_mode(), SslMode::Disable);

        let (remote_default_cfg, remote_default_mode, host, port, _) =
            build_pg_config("postgresql://u:p@198.51.100.10:5432/db", 5000, false)?;
        assert_eq!(remote_default_mode, PgTlsMode::VerifyFull);
        assert_eq!(remote_default_cfg.get_ssl_mode(), SslMode::Require);
        assert_ne!(remote_default_cfg.get_ssl_mode(), SslMode::Prefer);
        assert_eq!(host, "198.51.100.10");
        assert_eq!(port, 5432);

        let (remote_vf_cfg, remote_vf_mode, _, _, _) = build_pg_config(
            "postgresql://u:p@198.51.100.10:5432/db?sslmode=verify-full",
            5000,
            false,
        )?;
        assert_eq!(remote_vf_mode, PgTlsMode::VerifyFull);
        assert_eq!(remote_vf_cfg.get_ssl_mode(), SslMode::Require);

        let (local_vf_cfg, local_vf_mode, _, _, _) = build_pg_config(
            "postgresql://u:p@127.0.0.1:5432/db?sslmode=verify-full",
            5000,
            false,
        )?;
        assert_eq!(local_vf_mode, PgTlsMode::VerifyFull);
        assert_eq!(local_vf_cfg.get_ssl_mode(), SslMode::Require);

        let (remote_dis_cfg, remote_dis_mode, _, _, _) = build_pg_config(
            "postgresql://u:p@198.51.100.10:5432/db?sslmode=disable",
            5000,
            false,
        )?;
        assert_eq!(remote_dis_mode, PgTlsMode::Disable);
        assert_eq!(remote_dis_cfg.get_ssl_mode(), SslMode::Disable);

        let (remote_insec_cfg, remote_insec_mode, _, _, _) =
            build_pg_config("postgresql://u:p@198.51.100.10:5432/db", 5000, true)?;
        assert_eq!(remote_insec_mode, PgTlsMode::Disable);
        assert_eq!(remote_insec_cfg.get_ssl_mode(), SslMode::Disable);

        assert!(
            build_pg_config(
                "postgresql://u:p@127.0.0.1:5432/db?options=-ctest",
                5000,
                false
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn target_typmod_check_quarantines_unrepresentable_rows_only() -> Result<()> {
        let fields = BTreeMap::from([
            ("amount".into(), Field::Decimal),
            ("ts".into(), Field::Timestamp),
        ]);
        let spec = Spec::new("replica.orders", "id", KeyKind::Int, &fields)?;
        let binding = Binding {
            names: spec.quoted('"'),
            spec,
            db_name: "demo".into(),
            key_type: PgKeyType::Int8,
            col_types: vec![PgColType::Numeric, PgColType::Timestamptz],
            col_typmods: vec![((5 << 16) | 2) + 4, 3],
            lineage: "pg2:x".into(),
            schema_hash: "h".into(),
        };
        let ok_row = Row {
            key: Key::Int(1),
            vals: vec![Val::Decimal("12.34".into()), Val::Timestamp(1_000_000)],
        };
        let bad_dec = Row {
            key: Key::Int(2),
            vals: vec![Val::Decimal("1.234".into()), Val::Timestamp(1_000_000)],
        };
        let bad_ts = Row {
            key: Key::Int(3),
            vals: vec![Val::Decimal("1.23".into()), Val::Timestamp(1_000_500)],
        };
        assert!(check_target_row_typmod(&binding, &ok_row).is_ok());
        assert!(check_target_row_typmod(&binding, &bad_dec).is_err());
        assert!(check_target_row_typmod(&binding, &bad_ts).is_err());
        Ok(())
    }

    #[test]
    fn collect_page_batch_isolates_quarantined_rows_and_rejects_duplicates() -> Result<()> {
        let items = [1i64, 2, 3];
        let batch = collect_page_batch(&items, |id| match *id {
            2 => Err(Error::Quarantined {
                key: Key::Int(2),
                reason: "infinite date".into(),
            }),
            other => Ok(Row {
                key: Key::Int(other),
                vals: vec![Val::Int(other)],
            }),
        })?;
        assert_eq!(batch.rows.len(), 2);
        assert_eq!(
            batch.rows.iter().map(|r| &r.key).collect::<Vec<_>>(),
            vec![&Key::Int(1), &Key::Int(3)]
        );
        assert_eq!(
            batch.quarantined,
            vec![(Key::Int(2), "infinite date".into())]
        );

        let dup_items = [1i64, 1];
        assert!(matches!(
            collect_page_batch(&dup_items, |id| Ok(Row {
                key: Key::Int(*id),
                vals: vec![],
            })),
            Err(Error::Hold(_))
        ));

        let hold_items = [1i64];
        assert!(matches!(
            collect_page_batch(&hold_items, |_| Err(Error::Hold("bad".into()))),
            Err(Error::Hold(_))
        ));

        let lookup_items = [Some(1i64), Some(2), None];
        let snap = collect_lookup_snapshot(&lookup_items, true, |id| match *id {
            None => Ok(None),
            Some(2) => Err(Error::Quarantined {
                key: Key::Int(2),
                reason: "infinite date".into(),
            }),
            Some(v) => Ok(Some(Row {
                key: Key::Int(v),
                vals: vec![Val::Int(v)],
            })),
        })?;
        assert!(snap.nonempty);
        assert_eq!(snap.rows.len(), 1);
        assert!(snap.rows.contains_key(&Key::Int(1)));
        assert_eq!(snap.quarantined, vec![Key::Int(2)]);
        assert_eq!(pg_local_timeout_ms(30_000), 25_000);
        assert_eq!(pg_local_timeout_ms(1_200), 1_000);
        Ok(())
    }

    #[test]
    fn upsert_and_select_projection_cast_numeric_and_json_types() -> Result<()> {
        let fields = BTreeMap::from([
            ("amount".into(), Field::Decimal),
            ("meta".into(), Field::Json),
        ]);
        let spec = Spec::new("replica.orders", "id", KeyKind::Uuid, &fields)?;
        let binding = Binding {
            names: spec.quoted('"'),
            spec,
            db_name: "demo".into(),
            key_type: PgKeyType::Uuid,
            col_types: vec![PgColType::Numeric, PgColType::Jsonb],
            col_typmods: vec![-1, -1],
            lineage: "pg2:x".into(),
            schema_hash: "h".into(),
        };
        assert_eq!(
            binding.select_projection(),
            r#""id","amount"::text,"meta"::text"#
        );
        let dummy = PgColType::Numeric.cast_expr("u.c0");
        assert_eq!(dummy, "u.c0::numeric");
        assert_eq!(PgColType::Jsonb.cast_expr("u.c1"), "u.c1::jsonb");
        assert_eq!(PgColType::Json.cast_expr("u.c1"), "u.c1::json");
        assert_eq!(PgKeyType::Uuid.array_sql(), "uuid[]");
        Ok(())
    }
}
