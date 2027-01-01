//! SQL adapters for ZeroCDC.
//! Sessions qualify on connect, reconnect, and SQL error (not on every clean hot-path call).

mod mysql;
mod pg_catalog;
mod postgres;

use crate::codec::{
    Key, KeyKind, Row, Val, canonical_decimal, canonical_json, date_to_days, days_to_date,
};
use crate::config::{Engine, Hub, Route, SourceConfig, Table, sql_identifier};
use crate::{Error, Field, Result, Source, Target};
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use std::collections::BTreeMap;

pub async fn source(
    config: &SourceConfig,
    table: &Table,
    hub: &Hub,
    url: &str,
) -> Result<Box<dyn Source>> {
    let spec = Spec::new(&table.name, &table.key, table.key_kind, &table.columns)?;
    match config.kind {
        Engine::Postgres => Ok(Box::new(
            postgres::Postgres::connect(
                url,
                spec,
                None,
                hub.timeout_ms,
                config.allow_replica,
                config.allow_insecure,
                config.ca_cert.as_deref(),
            )
            .await?,
        )),
        Engine::Mysql => Ok(Box::new(
            mysql::MySql::connect(
                url,
                spec,
                hub.timeout_ms,
                config.allow_replica,
                config.allow_insecure,
                config.ca_cert.as_deref(),
            )
            .await?,
        )),
        Engine::Etcd | Engine::Http => Err(Error::Config(
            "etcd and HTTP sources use the HTTP adapter".into(),
        )),
    }
}

pub async fn target(route: &Route, table: &Table, url: &str) -> Result<Box<dyn Target>> {
    let projected = route.effective_columns(table);
    let spec = Spec::new(&route.target, &table.key, table.key_kind, &projected)?;
    Ok(Box::new(
        postgres::Postgres::connect(
            url,
            spec,
            Some(route),
            30_000,
            false,
            route.allow_insecure,
            route.ca_cert.as_deref(),
        )
        .await?,
    ))
}

#[derive(Clone)]
pub(crate) struct Spec {
    pub schema: String,
    pub table: String,
    pub key: String,
    pub key_kind: KeyKind,
    pub fields: BTreeMap<String, Field>,
}

impl Spec {
    pub(crate) fn new(
        name: &str,
        key: &str,
        key_kind: KeyKind,
        fields: &BTreeMap<String, Field>,
    ) -> Result<Self> {
        let (schema, table) = name
            .split_once('.')
            .ok_or_else(|| Error::Config("SQL target/source requires schema.table".into()))?;
        if table.contains('.')
            || [schema, table, key]
                .into_iter()
                .chain(fields.keys().map(String::as_str))
                .any(|s| !sql_identifier(s))
            || fields.contains_key(key)
            || fields.is_empty()
        {
            return Err(Error::Config("invalid SQL identifier or projection".into()));
        }
        Ok(Self {
            schema: schema.into(),
            table: table.into(),
            key: key.into(),
            key_kind,
            fields: fields.clone(),
        })
    }

    /// Call only after matching the exact supplied names against the catalog.
    pub(crate) fn quoted(&self, quote: char) -> Names {
        let q = |name: &str| format!("{quote}{name}{quote}");
        let key = q(&self.key);
        let fields: Vec<String> = self.fields.keys().map(|name| q(name)).collect();
        Names {
            relation: format!("{}.{}", q(&self.schema), q(&self.table)),
            projection: format!("{key},{}", fields.join(",")),
            key,
            fields,
        }
    }
}

#[derive(Clone)]
pub(crate) struct Names {
    pub relation: String,
    pub key: String,
    pub projection: String,
    pub fields: Vec<String>,
}

pub(crate) fn page_limit(limit: usize) -> Result<i64> {
    i64::try_from(limit)
        .ok()
        .filter(|n| *n > 0)
        .ok_or_else(|| Error::Config("invalid SQL page limit".into()))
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

pub(crate) fn validate_date(date: NaiveDate) -> Result<i32> {
    date_to_days(date)
}

pub(crate) fn days_to_naive_date(days: i32) -> Result<NaiveDate> {
    days_to_date(days)
}

pub(crate) fn naive_to_micros(ndt: NaiveDateTime) -> i64 {
    ndt.and_utc().timestamp_micros()
}

pub(crate) fn micros_to_utc(micros: i64) -> Result<DateTime<Utc>> {
    DateTime::from_timestamp_micros(micros)
        .ok_or_else(|| Error::Hold("timestamp outside supported range".into()))
}

pub(crate) fn validate_val_for_write(
    val: &Val,
    field: Field,
    key: &Key,
    name: &str,
    reject_nul: bool,
) -> Result<()> {
    if !val.matches_field(field) {
        return Err(Error::Hold(format!(
            "SQL field {name} at key {key} does not match expected type {}",
            field.tag()
        )));
    }
    match val {
        Val::Text(s) if reject_nul && s.contains('\0') => Err(Error::Hold(format!(
            "SQL field {name} at key {key} contains NUL byte"
        ))),
        Val::Date(days) => {
            days_to_naive_date(*days)?;
            Ok(())
        }
        Val::Timestamp(micros) => {
            micros_to_utc(*micros)?;
            Ok(())
        }
        Val::Decimal(d) => {
            let norm = canonical_decimal(d)?;
            if norm != *d {
                return Err(Error::Hold(format!(
                    "SQL field {name} at key {key} is not canonical decimal"
                )));
            }
            Ok(())
        }
        Val::Json(j) => {
            let norm = canonical_json(j)?;
            if norm != *j {
                return Err(Error::Hold(format!(
                    "SQL field {name} at key {key} is not canonical JSON"
                )));
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(crate) fn validate_row_for_spec(
    spec: &Spec,
    key: &Key,
    row: &Row,
    reject_nul: bool,
) -> Result<()> {
    if row.key != *key || row.key.kind() != spec.key_kind {
        return Err(Error::Hold("row key does not match change key".into()));
    }
    if row.vals.len() != spec.fields.len() {
        return Err(Error::Hold(
            "row projection width does not match route schema".into(),
        ));
    }
    for ((name, &field), val) in spec.fields.iter().zip(&row.vals) {
        validate_val_for_write(val, field, key, name, reject_nul)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_and_bounds_cannot_change_sql_structure() -> Result<()> {
        let fields = BTreeMap::from([("value".into(), Field::Text)]);
        for name in ["orders", "s.t.v", "s.t\"", "s.t`", "s.", ".t", "s.t\0"] {
            assert!(Spec::new(name, "id", KeyKind::Int, &fields).is_err());
        }
        assert!(Spec::new("s.t", "value", KeyKind::Int, &fields).is_err());
        assert!(Spec::new("s.t", &"x".repeat(64), KeyKind::Int, &fields).is_err());
        let spec = Spec::new("s.order", "select", KeyKind::Uuid, &fields)?;
        assert_eq!(spec.quoted('"').projection, r#""select","value""#);
        assert_eq!(spec.quoted('`').relation, "`s`.`order`");

        assert!(check_key_bounds(None, None, KeyKind::Int)?);
        assert!(check_key_bounds(
            Some(&Key::Int(1)),
            Some(&Key::Int(2)),
            KeyKind::Int
        )?);
        assert!(!check_key_bounds(
            Some(&Key::Int(2)),
            Some(&Key::Int(2)),
            KeyKind::Int
        )?);
        assert!(!check_key_bounds(
            Some(&Key::Int(3)),
            Some(&Key::Int(2)),
            KeyKind::Int
        )?);
        assert!(check_key_bounds(Some(&Key::Text("a".into())), None, KeyKind::Int).is_err());
        Ok(())
    }

    #[test]
    fn validate_all_eight_value_types() -> Result<()> {
        let key = Key::Int(7);
        let dec = canonical_decimal("12.34")?;
        let js = canonical_json(r#"{"a":1}"#)?;
        assert!(validate_val_for_write(&Val::Null, Field::Int, &key, "c", true).is_ok());
        assert!(validate_val_for_write(&Val::Int(5), Field::Int, &key, "c", true).is_ok());
        assert!(
            validate_val_for_write(&Val::Text("ok".into()), Field::Text, &key, "c", true).is_ok()
        );
        assert!(
            validate_val_for_write(&Val::Text("a\0b".into()), Field::Text, &key, "c", true)
                .is_err()
        );
        assert!(validate_val_for_write(&Val::Bool(true), Field::Bool, &key, "c", true).is_ok());
        assert!(validate_val_for_write(&Val::Date(0), Field::Date, &key, "c", true).is_ok());
        assert!(
            validate_val_for_write(&Val::Timestamp(0), Field::Timestamp, &key, "c", true).is_ok()
        );
        assert!(validate_val_for_write(&Val::Uuid([1; 16]), Field::Uuid, &key, "c", true).is_ok());
        assert!(
            validate_val_for_write(&Val::Decimal(dec), Field::Decimal, &key, "c", true).is_ok()
        );
        assert!(
            validate_val_for_write(
                &Val::Decimal("01.00".into()),
                Field::Decimal,
                &key,
                "c",
                true
            )
            .is_err()
        );
        assert!(validate_val_for_write(&Val::Json(js), Field::Json, &key, "c", true).is_ok());
        assert!(
            validate_val_for_write(
                &Val::Json(r#"{"b":1,"a":2}"#.into()),
                Field::Json,
                &key,
                "c",
                true
            )
            .is_err()
        );
        Ok(())
    }
}
