//! PostgreSQL catalog qualification for ZeroCDC.
//! Computes mapped-column `schema_hash` ignoring unmapped columns (so unmapped
//! `ADD COLUMN` does not break binding) and falls back cleanly when
//! `pg_control_system()` raises SQLSTATE `42501`.

use super::{Names, Spec};
use crate::codec::KeyKind;
use crate::config::Deletes;
use crate::{Error, Field, Result};
use sha2::{Digest, Sha256};
use tokio_postgres::error::SqlState;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, Row as PgRow, Transaction};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Access {
    Source,
    Target { deletes: Deletes },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PgKeyType {
    Int8,
    Uuid,
    Text,
    Varchar,
}

impl PgKeyType {
    pub(super) fn array_sql(self) -> &'static str {
        match self {
            Self::Int8 => "bigint[]",
            Self::Uuid => "uuid[]",
            Self::Text | Self::Varchar => "text[]",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PgColType {
    Int8,
    Text,
    Varchar,
    Bool,
    Date,
    Timestamp,
    Timestamptz,
    Uuid,
    Numeric,
    Json,
    Jsonb,
}

impl PgColType {
    pub(super) fn needs_text_cast_on_read(self) -> bool {
        matches!(self, Self::Numeric | Self::Json | Self::Jsonb)
    }

    pub(super) fn unnest_element_sql(self) -> &'static str {
        match self {
            Self::Int8 => "bigint[]",
            Self::Text | Self::Varchar => "text[]",
            Self::Bool => "boolean[]",
            Self::Date => "date[]",
            Self::Timestamp => "timestamp[]",
            Self::Timestamptz => "timestamptz[]",
            Self::Uuid => "uuid[]",
            Self::Numeric => "text[]",
            Self::Json | Self::Jsonb => "text[]",
        }
    }

    pub(super) fn cast_expr(self, alias: &str) -> String {
        match self {
            Self::Numeric => format!("{alias}::numeric"),
            Self::Json => format!("{alias}::json"),
            Self::Jsonb => format!("{alias}::jsonb"),
            _ => alias.to_owned(),
        }
    }
}

#[derive(Clone)]
pub(super) struct Binding {
    pub spec: Spec,
    pub names: Names,
    pub db_name: String,
    pub key_type: PgKeyType,
    pub col_types: Vec<PgColType>,
    pub col_typmods: Vec<i32>,
    pub lineage: String,
    pub schema_hash: String,
}

impl Binding {
    pub(super) fn col_formats(&self) -> std::collections::BTreeMap<String, String> {
        let mut out = std::collections::BTreeMap::new();
        for (name, &col_ty) in self.spec.fields.keys().zip(&self.col_types) {
            match col_ty {
                PgColType::Json => {
                    out.insert(name.clone(), "pg:json".into());
                }
                PgColType::Jsonb => {
                    out.insert(name.clone(), "pg:jsonb".into());
                }
                _ => {}
            }
        }
        out
    }

    pub(super) fn select_projection(&self) -> String {
        let mut cols = Vec::with_capacity(self.spec.fields.len() + 1);
        cols.push(self.names.key.clone());
        for (quoted, &col_ty) in self.names.fields.iter().zip(&self.col_types) {
            if col_ty.needs_text_cast_on_read() {
                cols.push(format!("{quoted}::text"));
            } else {
                cols.push(quoted.clone());
            }
        }
        cols.join(",")
    }
}

const CONTROL_SYSTEM_SQL: &str =
    "SELECT system_identifier::text FROM pg_catalog.pg_control_system()";

const CATALOG_SQL: &str = r#"
SELECT d.oid AS db_oid,
       d.datname::text AS db_name,
       d.datcollate::text AS db_collate,
       c.oid AS rel_oid,
       c.relkind::text AS rel_kind,
       c.relpersistence = 'p'
       AND NOT (c.relrowsecurity OR c.relforcerowsecurity)
       AND NOT c.relhasrules AS base_ok,
       EXISTS (
         SELECT 1 FROM pg_catalog.pg_index i
         JOIN pg_catalog.pg_attribute k ON k.attrelid = c.oid AND k.attnum = i.indkey[0]
         JOIN pg_catalog.pg_opclass op ON op.oid = i.indclass[0]
         WHERE i.indrelid = c.oid
           AND i.indisprimary
           AND i.indisvalid
           AND i.indisready
           AND i.indimmediate
           AND i.indnkeyatts = 1
           AND i.indpred IS NULL
           AND i.indexprs IS NULL
           AND k.attname = $3
           AND k.attnotnull
           AND i.indcollation[0] = k.attcollation
           AND op.opcnamespace = 'pg_catalog'::regnamespace
           AND op.opcdefault
           AND op.opcintype = CASE
             WHEN k.atttypid IN ('text'::regtype, 'varchar'::regtype) THEN 'text'::regtype
             ELSE k.atttypid
           END
       ) AS pk_ok,
       has_schema_privilege(n.oid, 'USAGE') AS can_use,
       has_table_privilege(c.oid, 'DELETE') AS can_delete,
       a.attname::text AS col,
       a.atttypid AS ty,
       a.atttypmod AS typmod,
       a.attnotnull AS required,
       a.attcollation AS collation,
       col.collname::text AS coll_name,
       col.collprovider::text AS coll_provider,
       col.collisdeterministic AS coll_det,
       a.attgenerated::text AS generated,
       a.attidentity::text AS identity,
       a.atthasdef AS has_default,
       pg_catalog.pg_get_expr(ad.adbin, ad.adrelid) AS default_expr,
       has_column_privilege(c.oid, a.attnum, 'SELECT') AS can_read,
       has_column_privilege(c.oid, a.attnum, 'INSERT') AS can_insert,
       has_column_privilege(c.oid, a.attnum, 'UPDATE') AS can_update
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
JOIN pg_catalog.pg_database d ON d.datname = current_database()
JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
LEFT JOIN pg_catalog.pg_collation col ON col.oid = a.attcollation
LEFT JOIN pg_catalog.pg_attrdef ad ON ad.adrelid = c.oid AND ad.adnum = a.attnum
WHERE n.nspname = $1
  AND c.relname = $2
  AND ($4::bool OR NOT pg_catalog.pg_is_in_recovery())
  AND current_setting('server_encoding') = 'UTF8'
  AND current_setting('client_encoding') = 'UTF8'
ORDER BY a.attname"#;

pub(super) fn is_byte_order_pg_collation(
    coll_name: Option<&str>,
    coll_provider: Option<&str>,
    db_collate: &str,
    coll_deterministic: Option<bool>,
) -> bool {
    if coll_deterministic == Some(false) || coll_provider == Some("i") {
        return false;
    }
    let effective = match coll_name {
        Some("default") => db_collate,
        Some(other) => other,
        None => return false,
    };
    matches!(
        effective,
        "C" | "POSIX" | "ucs_basic" | "C.UTF-8" | "C.utf8"
    )
}

pub(super) fn has_safe_default(
    has_default: bool,
    identity: &str,
    generated: &str,
    default_expr: Option<&str>,
) -> bool {
    if !identity.is_empty() || !generated.is_empty() {
        return true;
    }
    if !has_default {
        return false;
    }
    let Some(expr) = default_expr.map(str::trim).filter(|s| !s.is_empty()) else {
        return false;
    };
    if expr == "NULL" || expr.starts_with("NULL::") {
        return false;
    }
    true
}

/// Validate that a canonical decimal fits PostgreSQL `NUMERIC(p, s)` without rounding or overflow.
pub(super) fn check_numeric_typmod(
    typmod: i32,
    canonical_dec: &str,
) -> std::result::Result<(), String> {
    if typmod == -1 {
        return Ok(());
    }
    let raw = typmod
        .checked_sub(4)
        .filter(|_| typmod >= 4)
        .ok_or_else(|| format!("unsupported PostgreSQL numeric typmod {typmod}"))?;
    let precision = (raw >> 16) & 0xFFFF;
    let scale = ((raw & 0x7FF) ^ 0x400) - 0x400;
    if !(1..=1000).contains(&precision) {
        return Err(format!(
            "unsupported PostgreSQL numeric precision {precision} (typmod {typmod})"
        ));
    }
    if canonical_dec == "0" {
        return Ok(());
    }
    let body = canonical_dec.strip_prefix('-').unwrap_or(canonical_dec);
    let (int_part, frac_part) = body.split_once('.').unwrap_or((body, ""));
    if scale >= 0 {
        if frac_part.len() > scale as usize {
            return Err(format!(
                "decimal {canonical_dec} exceeds NUMERIC({precision},{scale}) scale"
            ));
        }
        let max_int_digits = precision - scale;
        if int_part == "0" {
            if max_int_digits < 0 {
                let req_zeros = (-max_int_digits) as usize;
                let leading_zeros = frac_part.bytes().take_while(|b| *b == b'0').count();
                if leading_zeros < req_zeros {
                    return Err(format!(
                        "decimal {canonical_dec} overflows NUMERIC({precision},{scale})"
                    ));
                }
            }
        } else if max_int_digits < 0 || int_part.len() > max_int_digits as usize {
            return Err(format!(
                "decimal {canonical_dec} overflows NUMERIC({precision},{scale})"
            ));
        }
    } else {
        if !frac_part.is_empty() {
            return Err(format!(
                "decimal {canonical_dec} has fractional digits for NUMERIC({precision},{scale})"
            ));
        }
        let req_trailing_zeros = (-scale) as usize;
        let trailing_zeros = int_part.bytes().rev().take_while(|b| *b == b'0').count();
        if trailing_zeros < req_trailing_zeros {
            return Err(format!(
                "decimal {canonical_dec} would be rounded by NUMERIC({precision},{scale})"
            ));
        }
        let max_total_digits = precision.saturating_sub(scale);
        if int_part.len() > max_total_digits as usize {
            return Err(format!(
                "decimal {canonical_dec} overflows NUMERIC({precision},{scale})"
            ));
        }
    }
    Ok(())
}

/// Validate that a microsecond timestamp fits PostgreSQL `TIMESTAMP(p)` / `TIMESTAMPTZ(p)`.
pub(super) fn check_timestamp_typmod(typmod: i32, micros: i64) -> std::result::Result<(), String> {
    if typmod == -1 || typmod == 6 {
        return Ok(());
    }
    if !(0..=5).contains(&typmod) {
        return Err(format!("unsupported PostgreSQL timestamp typmod {typmod}"));
    }
    let exp = u32::try_from(6 - typmod)
        .map_err(|_| format!("invalid PostgreSQL timestamp typmod {typmod}"))?;
    let step = 10_i64.pow(exp);
    if micros.rem_euclid(step) != 0 {
        return Err(format!(
            "timestamp micros {micros} exceeds TIMESTAMP({typmod}) precision"
        ));
    }
    Ok(())
}

pub(super) fn validate_varchar_typmod(
    _is_pk: bool,
    _writes: bool,
    _is_varchar: bool,
    _typmod: i32,
) -> std::result::Result<(), &'static str> {
    Ok(())
}

pub(super) fn match_key_type(key_kind: KeyKind, oid: u32) -> Option<PgKeyType> {
    match key_kind {
        KeyKind::Int if oid == Type::INT8.oid() => Some(PgKeyType::Int8),
        KeyKind::Uuid if oid == Type::UUID.oid() => Some(PgKeyType::Uuid),
        KeyKind::Text if oid == Type::TEXT.oid() => Some(PgKeyType::Text),
        KeyKind::Text if oid == Type::VARCHAR.oid() => Some(PgKeyType::Varchar),
        _ => None,
    }
}

pub(super) fn match_col_type(field: Field, oid: u32) -> Option<PgColType> {
    match field {
        Field::Int if oid == Type::INT8.oid() => Some(PgColType::Int8),
        Field::Text if oid == Type::TEXT.oid() => Some(PgColType::Text),
        Field::Text if oid == Type::VARCHAR.oid() => Some(PgColType::Varchar),
        Field::Bool if oid == Type::BOOL.oid() => Some(PgColType::Bool),
        Field::Date if oid == Type::DATE.oid() => Some(PgColType::Date),
        Field::Timestamp if oid == Type::TIMESTAMPTZ.oid() => Some(PgColType::Timestamptz),
        Field::Timestamp if oid == Type::TIMESTAMP.oid() => Some(PgColType::Timestamp),
        Field::Uuid if oid == Type::UUID.oid() => Some(PgColType::Uuid),
        Field::Decimal if oid == Type::NUMERIC.oid() => Some(PgColType::Numeric),
        Field::Json if oid == Type::JSONB.oid() => Some(PgColType::Jsonb),
        Field::Json if oid == Type::JSON.oid() => Some(PgColType::Json),
        _ => None,
    }
}

pub(super) fn format_lineage(
    system_id: Option<&str>,
    db_name: &str,
    db_oid: u32,
    rel_oid: u32,
    schema: &str,
    table: &str,
) -> (String, bool) {
    match system_id {
        Some(sys_id) if !sys_id.is_empty() => (
            format!("pg2:{sys_id}:{db_oid}:{rel_oid}:{schema}.{table}"),
            false,
        ),
        _ => (format!("pg2:db:{db_name}:{rel_oid}"), true),
    }
}

/// Probe `pg_control_system()` outside the catalog transaction so SQLSTATE `42501`
/// (common on managed services such as RDS/Aurora/Cloud SQL/Supabase) falls back
/// cleanly without aborting the transaction.
pub(super) async fn probe_system_id(client: &Client) -> Result<Option<String>> {
    match client.query_one(CONTROL_SYSTEM_SQL, &[]).await {
        Ok(row) => {
            let sys_id: String = row
                .try_get(0)
                .map_err(|_| Error::Hold("failed to decode system_identifier".into()))?;
            Ok((!sys_id.is_empty()).then_some(sys_id))
        }
        Err(err) if err.code().map(SqlState::code) == Some("42501") => Ok(None),
        Err(err) => Err(err.into()),
    }
}

pub(super) async fn qualify_binding(
    tx: &Transaction<'_>,
    spec: Spec,
    access: Access,
    system_id: Option<&str>,
    allow_replica: bool,
) -> Result<Binding> {
    let rows = tx
        .query(
            CATALOG_SQL,
            &[&spec.schema, &spec.table, &spec.key, &allow_replica],
        )
        .await?;
    inspect_rows(&rows, spec, access, system_id)
}

fn inspect_rows(
    rows: &[PgRow],
    spec: Spec,
    access: Access,
    system_id: Option<&str>,
) -> Result<Binding> {
    let writes = access != Access::Source;
    let first = rows.first().ok_or_else(|| {
        Error::Hold(format!(
            "PostgreSQL relation {}.{} not found or server is not a UTF8 primary (or allow_replica is false)",
            spec.schema, spec.table
        ))
    })?;
    if !first.try_get::<_, bool>("can_use")? {
        return Err(Error::Hold(format!(
            "PostgreSQL requires USAGE on schema {}",
            spec.schema
        )));
    }
    let rel_kind: &str = first.try_get("rel_kind")?;
    let kind_ok = if writes {
        rel_kind == "r"
    } else {
        rel_kind == "r" || rel_kind == "p"
    };
    if !kind_ok || !first.try_get::<_, bool>("base_ok")? {
        return Err(Error::Hold(format!(
            "PostgreSQL {}.{} must be a permanent base table (or partitioned source table) without RLS or rules",
            spec.schema, spec.table
        )));
    }
    if !first.try_get::<_, bool>("pk_ok")? {
        return Err(Error::Hold(format!(
            "PostgreSQL {}.{} requires a single-column primary key {}",
            spec.schema, spec.table, spec.key
        )));
    }
    if matches!(
        access,
        Access::Target {
            deletes: Deletes::Mirror
        }
    ) && !first.try_get::<_, bool>("can_delete")?
    {
        return Err(Error::Hold(format!(
            "PostgreSQL requires DELETE on {}.{}",
            spec.schema, spec.table
        )));
    }

    let db_collate: &str = first.try_get("db_collate")?;
    let mut hash = Sha256::new();
    let mut key_type: Option<PgKeyType> = None;
    let mut col_meta_map = std::collections::BTreeMap::new();
    let mut matched_fields = 0usize;

    for r in rows {
        let name: &str = r.try_get("col")?;
        let oid: u32 = r.try_get("ty")?;
        let typmod: i32 = r.try_get("typmod")?;
        let required: bool = r.try_get("required")?;
        let collation: u32 = r.try_get("collation")?;
        let coll_name: Option<&str> = r.try_get("coll_name")?;
        let coll_provider: Option<&str> = r.try_get("coll_provider")?;
        let coll_det: Option<bool> = r.try_get("coll_det")?;
        let generated: &str = r.try_get("generated")?;
        let identity: &str = r.try_get("identity")?;
        let has_default: bool = r.try_get("has_default")?;
        let default_expr: Option<&str> = r.try_get("default_expr")?;

        if name == spec.key {
            let kt = match_key_type(spec.key_kind, oid).ok_or_else(|| {
                Error::Hold(format!(
                    "PostgreSQL primary key {}.{}.{name} does not match key_kind {}",
                    spec.schema, spec.table, spec.key_kind
                ))
            })?;
            if let Err(reason) =
                validate_varchar_typmod(true, writes, kt == PgKeyType::Varchar, typmod)
            {
                return Err(Error::Hold(format!(
                    "{}.{}.{name}: {reason}",
                    spec.schema, spec.table
                )));
            }
            if spec.key_kind == KeyKind::Text
                && !is_byte_order_pg_collation(coll_name, coll_provider, db_collate, coll_det)
            {
                let effective = match coll_name {
                    Some("default") => db_collate,
                    Some(other) => other,
                    None => "<unknown>",
                };
                return Err(Error::Hold(format!(
                    "PostgreSQL text primary key {}.{}.{name} uses non-byte-order collation {effective:?}; require C, POSIX, ucs_basic, C.UTF-8, or C.utf8",
                    spec.schema, spec.table
                )));
            }
            if !required || !generated.is_empty() {
                return Err(Error::Hold(format!(
                    "PostgreSQL primary key {}.{}.{name} must be NOT NULL and non-generated",
                    spec.schema, spec.table
                )));
            }
            if !r.try_get::<_, bool>("can_read")? {
                return Err(Error::Hold(format!(
                    "PostgreSQL requires SELECT on {}.{}.{name}",
                    spec.schema, spec.table
                )));
            }
            if writes && !r.try_get::<_, bool>("can_insert")? {
                return Err(Error::Hold(format!(
                    "PostgreSQL requires INSERT on {}.{}.{name}",
                    spec.schema, spec.table
                )));
            }
            key_type = Some(kt);
            update_schema_hash(
                &mut hash,
                ColumnShape {
                    role: "pk",
                    name,
                    oid,
                    typmod,
                    required,
                    collation,
                    generated,
                    identity,
                },
            );
        } else if let Some(&field) = spec.fields.get(name) {
            let ct = match_col_type(field, oid).ok_or_else(|| {
                Error::Hold(format!(
                    "PostgreSQL column {}.{}.{name} does not match declared field {}",
                    spec.schema,
                    spec.table,
                    field.tag()
                ))
            })?;
            if let Err(reason) =
                validate_varchar_typmod(false, writes, ct == PgColType::Varchar, typmod)
            {
                return Err(Error::Hold(format!(
                    "{}.{}.{name}: {reason}",
                    spec.schema, spec.table
                )));
            }
            if !generated.is_empty() {
                return Err(Error::Hold(format!(
                    "PostgreSQL column {}.{}.{name} must not be generated",
                    spec.schema, spec.table
                )));
            }
            if !r.try_get::<_, bool>("can_read")? {
                return Err(Error::Hold(format!(
                    "PostgreSQL requires SELECT on {}.{}.{name}",
                    spec.schema, spec.table
                )));
            }
            if writes && !r.try_get::<_, bool>("can_insert")? {
                return Err(Error::Hold(format!(
                    "PostgreSQL requires INSERT on {}.{}.{name}",
                    spec.schema, spec.table
                )));
            }
            if writes && !r.try_get::<_, bool>("can_update")? {
                return Err(Error::Hold(format!(
                    "PostgreSQL requires UPDATE on {}.{}.{name}",
                    spec.schema, spec.table
                )));
            }
            col_meta_map.insert(name.to_owned(), (ct, typmod));
            matched_fields += 1;
            update_schema_hash(
                &mut hash,
                ColumnShape {
                    role: "col",
                    name,
                    oid,
                    typmod,
                    required,
                    collation,
                    generated,
                    identity,
                },
            );
        } else if writes
            && required
            && !has_safe_default(has_default, identity, generated, default_expr)
        {
            return Err(Error::Hold(format!(
                "PostgreSQL target unmapped column {}.{}.{name} is NOT NULL without a safe default",
                spec.schema, spec.table
            )));
        }
    }

    let key_type = key_type.ok_or_else(|| {
        Error::Hold(format!(
            "PostgreSQL primary key {}.{}.{} missing",
            spec.schema, spec.table, spec.key
        ))
    })?;
    if matched_fields != spec.fields.len() {
        return Err(Error::Hold(format!(
            "PostgreSQL {}.{} is missing one or more mapped columns",
            spec.schema, spec.table
        )));
    }
    let mut col_types = Vec::with_capacity(spec.fields.len());
    let mut col_typmods = Vec::with_capacity(spec.fields.len());
    for name in spec.fields.keys() {
        let (ct, typmod) = col_meta_map
            .get(name)
            .copied()
            .ok_or_else(|| Error::Hold(format!("missing matched type for column {name}")))?;
        col_types.push(ct);
        col_typmods.push(typmod);
    }

    let db_oid: u32 = first.try_get("db_oid")?;
    let db_name: &str = first.try_get("db_name")?;
    let rel_oid: u32 = first.try_get("rel_oid")?;
    let (lineage, _pg_control_restricted) = format_lineage(
        system_id,
        db_name,
        db_oid,
        rel_oid,
        &spec.schema,
        &spec.table,
    );
    let schema_hash = hex::encode(hash.finalize());
    let names = spec.quoted('"');

    Ok(Binding {
        spec,
        names,
        db_name: db_name.to_owned(),
        key_type,
        col_types,
        col_typmods,
        lineage,
        schema_hash,
    })
}

struct ColumnShape<'a> {
    role: &'a str,
    name: &'a str,
    oid: u32,
    typmod: i32,
    required: bool,
    collation: u32,
    generated: &'a str,
    identity: &'a str,
}

fn update_schema_hash(hash: &mut Sha256, col: ColumnShape<'_>) {
    hash.update(col.role.as_bytes());
    hash.update(b":");
    hash.update(col.name.as_bytes());
    hash.update(b":");
    hash.update(col.oid.to_be_bytes());
    hash.update(col.typmod.to_be_bytes());
    hash.update([u8::from(col.required)]);
    hash.update(col.collation.to_be_bytes());
    hash.update(col.generated.as_bytes());
    hash.update(b":");
    hash.update(col.identity.as_bytes());
    hash.update(b"\n");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lineage_fallback_matches_pg_control_system_policy() {
        let (lin_full, restricted_full) = format_lineage(
            Some("7400123456"),
            "appdb",
            16384,
            24576,
            "public",
            "orders",
        );
        assert!(!restricted_full);
        assert_eq!(lin_full, "pg2:7400123456:16384:24576:public.orders");

        let (lin_fb, restricted_fb) =
            format_lineage(None, "appdb", 16384, 24576, "public", "orders");
        assert!(restricted_fb);
        assert_eq!(lin_fb, "pg2:db:appdb:24576");
    }

    #[test]
    fn key_and_column_type_matching_covers_all_v2_types() {
        assert_eq!(
            match_key_type(KeyKind::Int, Type::INT8.oid()),
            Some(PgKeyType::Int8)
        );
        assert_eq!(
            match_key_type(KeyKind::Uuid, Type::UUID.oid()),
            Some(PgKeyType::Uuid)
        );
        assert_eq!(
            match_key_type(KeyKind::Text, Type::TEXT.oid()),
            Some(PgKeyType::Text)
        );
        assert_eq!(
            match_key_type(KeyKind::Text, Type::VARCHAR.oid()),
            Some(PgKeyType::Varchar)
        );
        assert_eq!(match_key_type(KeyKind::Int, Type::INT4.oid()), None);

        assert_eq!(
            match_col_type(Field::Int, Type::INT8.oid()),
            Some(PgColType::Int8)
        );
        assert_eq!(
            match_col_type(Field::Text, Type::TEXT.oid()),
            Some(PgColType::Text)
        );
        assert_eq!(
            match_col_type(Field::Text, Type::VARCHAR.oid()),
            Some(PgColType::Varchar)
        );
        assert_eq!(
            match_col_type(Field::Bool, Type::BOOL.oid()),
            Some(PgColType::Bool)
        );
        assert_eq!(
            match_col_type(Field::Date, Type::DATE.oid()),
            Some(PgColType::Date)
        );
        assert_eq!(
            match_col_type(Field::Timestamp, Type::TIMESTAMPTZ.oid()),
            Some(PgColType::Timestamptz)
        );
        assert_eq!(
            match_col_type(Field::Timestamp, Type::TIMESTAMP.oid()),
            Some(PgColType::Timestamp)
        );
        assert_eq!(
            match_col_type(Field::Uuid, Type::UUID.oid()),
            Some(PgColType::Uuid)
        );
        assert_eq!(
            match_col_type(Field::Decimal, Type::NUMERIC.oid()),
            Some(PgColType::Numeric)
        );
        assert_eq!(
            match_col_type(Field::Json, Type::JSONB.oid()),
            Some(PgColType::Jsonb)
        );
        assert_eq!(
            match_col_type(Field::Json, Type::JSON.oid()),
            Some(PgColType::Json)
        );
        assert_eq!(match_col_type(Field::Decimal, Type::FLOAT8.oid()), None);
    }

    #[test]
    fn schema_hash_depends_only_on_mapped_columns_not_position() {
        let mut h1 = Sha256::new();
        update_schema_hash(
            &mut h1,
            ColumnShape {
                role: "pk",
                name: "id",
                oid: Type::INT8.oid(),
                typmod: -1,
                required: true,
                collation: 0,
                generated: "",
                identity: "",
            },
        );
        update_schema_hash(
            &mut h1,
            ColumnShape {
                role: "col",
                name: "a",
                oid: Type::TEXT.oid(),
                typmod: -1,
                required: false,
                collation: 100,
                generated: "",
                identity: "",
            },
        );
        let mut h2 = Sha256::new();
        update_schema_hash(
            &mut h2,
            ColumnShape {
                role: "pk",
                name: "id",
                oid: Type::INT8.oid(),
                typmod: -1,
                required: true,
                collation: 0,
                generated: "",
                identity: "",
            },
        );
        update_schema_hash(
            &mut h2,
            ColumnShape {
                role: "col",
                name: "a",
                oid: Type::TEXT.oid(),
                typmod: -1,
                required: false,
                collation: 100,
                generated: "",
                identity: "",
            },
        );
        let mut h3 = Sha256::new();
        update_schema_hash(
            &mut h3,
            ColumnShape {
                role: "pk",
                name: "id",
                oid: Type::INT8.oid(),
                typmod: -1,
                required: true,
                collation: 0,
                generated: "",
                identity: "",
            },
        );
        update_schema_hash(
            &mut h3,
            ColumnShape {
                role: "col",
                name: "a",
                oid: Type::VARCHAR.oid(),
                typmod: -1,
                required: false,
                collation: 100,
                generated: "",
                identity: "",
            },
        );
        let d1 = h1.finalize();
        let d2 = h2.finalize();
        let d3 = h3.finalize();
        assert_eq!(d1, d2);
        assert_ne!(d1, d3);
    }

    #[test]
    fn byte_order_collation_predicate_accepts_only_binary_order_collations() {
        for name in ["C", "POSIX", "ucs_basic", "C.UTF-8", "C.utf8"] {
            assert!(is_byte_order_pg_collation(
                Some(name),
                Some("c"),
                "en_US.utf8",
                Some(true)
            ));
            assert!(is_byte_order_pg_collation(
                Some("default"),
                Some("d"),
                name,
                Some(true)
            ));
        }
        assert!(is_byte_order_pg_collation(
            Some("C.UTF-8"),
            Some("b"),
            "en_US.utf8",
            Some(true)
        ));
        assert!(!is_byte_order_pg_collation(
            Some("default"),
            Some("d"),
            "en_US.utf8",
            Some(true)
        ));
        assert!(!is_byte_order_pg_collation(
            Some("en-x-icu"),
            Some("i"),
            "C",
            Some(true)
        ));
        assert!(!is_byte_order_pg_collation(
            Some("C"),
            Some("i"),
            "C",
            Some(true)
        ));
        assert!(!is_byte_order_pg_collation(
            Some("C"),
            Some("c"),
            "C",
            Some(false)
        ));
        assert!(!is_byte_order_pg_collation(None, None, "C", None));
    }

    #[test]
    fn safe_default_predicate_rejects_null_and_missing_defaults() {
        assert!(!has_safe_default(false, "", "", None));
        assert!(!has_safe_default(true, "", "", None));
        assert!(!has_safe_default(true, "", "", Some("NULL")));
        assert!(!has_safe_default(true, "", "", Some("NULL::text")));
        assert!(has_safe_default(true, "", "", Some("'NULL'::text")));
        assert!(has_safe_default(true, "", "", Some("0")));
        assert!(has_safe_default(true, "", "", Some("NULLIF('a', 'b')")));
        assert!(has_safe_default(false, "d", "", None));
        assert!(has_safe_default(false, "", "s", None));
    }

    #[test]
    fn numeric_and_timestamp_typmod_checks_catch_rounding_and_overflow() {
        let num_typmod = |p: i32, s: i32| ((p << 16) | (s & 0x7FF)) + 4;
        assert!(check_numeric_typmod(-1, "123456789.987654321").is_ok());
        assert!(check_numeric_typmod(0, "1").is_err());

        let n52 = num_typmod(5, 2);
        assert!(check_numeric_typmod(n52, "0").is_ok());
        assert!(check_numeric_typmod(n52, "999.99").is_ok());
        assert!(check_numeric_typmod(n52, "-1.2").is_ok());
        assert!(check_numeric_typmod(n52, "1000").is_err());
        assert!(check_numeric_typmod(n52, "1.234").is_err());
        assert!(check_numeric_typmod(n52, "0.001").is_err());

        let n24 = num_typmod(2, 4);
        assert!(check_numeric_typmod(n24, "0.0099").is_ok());
        assert!(check_numeric_typmod(n24, "0.01").is_err());

        let n4_neg2 = num_typmod(4, -2);
        assert!(check_numeric_typmod(n4_neg2, "1200").is_ok());
        assert!(check_numeric_typmod(n4_neg2, "999900").is_ok());
        assert!(check_numeric_typmod(n4_neg2, "123").is_err());
        assert!(check_numeric_typmod(n4_neg2, "100.5").is_err());
        assert!(check_numeric_typmod(n4_neg2, "1000000").is_err());

        assert!(check_timestamp_typmod(-1, 1_234_567).is_ok());
        assert!(check_timestamp_typmod(6, 1_234_567).is_ok());
        assert!(check_timestamp_typmod(3, 1_234_000).is_ok());
        assert!(check_timestamp_typmod(3, -1_234_000).is_ok());
        assert!(check_timestamp_typmod(3, 1_234_500).is_err());
        assert!(check_timestamp_typmod(0, 2_000_000).is_ok());
        assert!(check_timestamp_typmod(0, 2_000_001).is_err());
        assert!(check_timestamp_typmod(7, 0).is_err());
        assert!(check_timestamp_typmod(-2, 0).is_err());
    }

    #[test]
    fn catalog_sql_supports_partitioned_sources_and_allow_replica() {
        assert!(CATALOG_SQL.contains("c.relkind::text AS rel_kind"));
        assert!(CATALOG_SQL.contains("$4::bool OR NOT pg_catalog.pg_is_in_recovery()"));
        assert!(CATALOG_SQL.contains("pg_catalog.pg_collation"));
        assert!(CATALOG_SQL.contains("pg_catalog.pg_attrdef"));
        assert!(!CATALOG_SQL.contains("pg_catalog.pg_trigger"));
        assert!(!CATALOG_SQL.contains("pg_catalog.pg_constraint"));
        assert!(!CATALOG_SQL.contains("pg_catalog.pg_inherits"));
    }

    #[test]
    fn varchar_typmod_allowed_while_bpchar_rejected() {
        assert!(validate_varchar_typmod(true, false, true, 5).is_ok());
        assert!(validate_varchar_typmod(true, true, true, 5).is_ok());
        assert!(validate_varchar_typmod(false, true, true, 14).is_ok());
        assert!(validate_varchar_typmod(false, false, true, 14).is_ok());
        assert_eq!(match_key_type(KeyKind::Text, Type::BPCHAR.oid()), None);
        assert_eq!(match_col_type(Field::Text, Type::BPCHAR.oid()), None);
    }
}
