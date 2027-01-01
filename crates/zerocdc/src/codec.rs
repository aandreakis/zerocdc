//! Compact typed binary codec, order-preserving key encoding, and compiled projections.

use crate::config::{Deletes, Readback, Route, Table};
use crate::{Error, Result};
use chrono::{Datelike, NaiveDate};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;
use uuid::Uuid as RawUuid;

/// Schema-bound ordered primary key domain.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum KeyKind {
    #[default]
    Int,
    Uuid,
    Text,
}

impl KeyKind {
    pub fn tag(self) -> &'static str {
        match self {
            Self::Int => "int",
            Self::Uuid => "uuid",
            Self::Text => "text",
        }
    }

    pub fn parse_tag(s: &str) -> Result<Self> {
        match s {
            "int" => Ok(Self::Int),
            "uuid" => Ok(Self::Uuid),
            "text" => Ok(Self::Text),
            _ => Err(Error::Store(format!("unknown key kind {s:?}"))),
        }
    }
}

impl fmt::Display for KeyKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.tag())
    }
}

/// Ordered primary key value encoded lexicographically into SQLite `BLOB` keys.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Key {
    Int(i64),
    Uuid([u8; 16]),
    Text(String),
}

impl Key {
    pub fn kind(&self) -> KeyKind {
        match self {
            Self::Int(_) => KeyKind::Int,
            Self::Uuid(_) => KeyKind::Uuid,
            Self::Text(_) => KeyKind::Text,
        }
    }

    /// Order-preserving byte encoding so SQLite `BLOB` comparison matches `Ord`.
    pub fn to_bytes(&self) -> Vec<u8> {
        match self {
            Self::Int(v) => ((*v as u64) ^ (1u64 << 63)).to_be_bytes().to_vec(),
            Self::Uuid(b) => b.to_vec(),
            Self::Text(s) => s.as_bytes().to_vec(),
        }
    }

    pub fn from_bytes(kind: KeyKind, bytes: &[u8]) -> Result<Self> {
        match kind {
            KeyKind::Int => {
                let arr: [u8; 8] = bytes.try_into().map_err(|_| {
                    Error::Store(format!("invalid int key byte length {}", bytes.len()))
                })?;
                let raw = u64::from_be_bytes(arr) ^ (1u64 << 63);
                Ok(Self::Int(raw as i64))
            }
            KeyKind::Uuid => {
                let arr: [u8; 16] = bytes.try_into().map_err(|_| {
                    Error::Store(format!("invalid uuid key byte length {}", bytes.len()))
                })?;
                Ok(Self::Uuid(arr))
            }
            KeyKind::Text => {
                let s = std::str::from_utf8(bytes)
                    .map_err(|_| Error::Store("invalid UTF-8 text key".into()))?;
                Ok(Self::Text(s.to_owned()))
            }
        }
    }

    pub fn display_string(&self) -> String {
        match self {
            Self::Int(v) => v.to_string(),
            Self::Uuid(b) => RawUuid::from_bytes(*b).hyphenated().to_string(),
            Self::Text(s) => s.clone(),
        }
    }

    pub fn parse(kind: KeyKind, s: &str) -> Result<Self> {
        match kind {
            KeyKind::Int => {
                let v = s
                    .parse::<i64>()
                    .map_err(|_| Error::Config(format!("invalid int key {s:?}")))?;
                if v.to_string() != s {
                    return Err(Error::Config(format!("non-canonical int key {s:?}")));
                }
                Ok(Self::Int(v))
            }
            KeyKind::Uuid => {
                let u = RawUuid::parse_str(s)
                    .map_err(|_| Error::Config(format!("invalid uuid key {s:?}")))?;
                Ok(Self::Uuid(*u.as_bytes()))
            }
            KeyKind::Text => Ok(Self::Text(s.to_owned())),
        }
    }
}

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.display_string())
    }
}

/// Supported column types across ZeroCDC.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Field {
    Int,
    Text,
    Bool,
    Date,
    Timestamp,
    Uuid,
    Decimal,
    Json,
}

impl Field {
    pub fn tag(self) -> &'static str {
        match self {
            Self::Int => "int",
            Self::Text => "text",
            Self::Bool => "bool",
            Self::Date => "date",
            Self::Timestamp => "timestamp",
            Self::Uuid => "uuid",
            Self::Decimal => "decimal",
            Self::Json => "json",
        }
    }
}

/// Compact canonical typed scalar value. `Null` is distinct from row absence.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Val {
    Null,
    Int(i64),
    Text(String),
    Bool(bool),
    /// Days since `1970-01-01`.
    Date(i32),
    /// Microseconds since Unix epoch UTC.
    Timestamp(i64),
    Uuid([u8; 16]),
    /// Canonical decimal text.
    Decimal(String),
    /// Canonical JSON text (sorted object keys).
    Json(String),
}

impl Val {
    pub fn matches_field(&self, field: Field) -> bool {
        matches!(
            (self, field),
            (Self::Null, _)
                | (Self::Int(_), Field::Int)
                | (Self::Text(_), Field::Text)
                | (Self::Bool(_), Field::Bool)
                | (Self::Date(_), Field::Date)
                | (Self::Timestamp(_), Field::Timestamp)
                | (Self::Uuid(_), Field::Uuid)
                | (Self::Decimal(_), Field::Decimal)
                | (Self::Json(_), Field::Json)
        )
    }
}

/// Positional row matching a compiled table or route column order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Row {
    pub key: Key,
    pub vals: Vec<Val>,
}

const UNIX_EPOCH_CE_DAYS: i32 = 719_163;

pub fn date_to_days(date: NaiveDate) -> Result<i32> {
    if !(1..=9999).contains(&date.year()) {
        return Err(Error::Config("date outside years 0001..=9999".into()));
    }
    Ok(date.num_days_from_ce() - UNIX_EPOCH_CE_DAYS)
}

pub fn days_to_date(days: i32) -> Result<NaiveDate> {
    let ce_days = days
        .checked_add(UNIX_EPOCH_CE_DAYS)
        .ok_or_else(|| Error::Store("date day offset overflow".into()))?;
    let date = NaiveDate::from_num_days_from_ce_opt(ce_days)
        .ok_or_else(|| Error::Store("invalid date day offset".into()))?;
    if !(1..=9999).contains(&date.year()) {
        return Err(Error::Store("date outside years 0001..=9999".into()));
    }
    Ok(date)
}

/// Canonicalize a decimal string (`"-0.00"` -> `"0"`, `"0012.340"` -> `"12.34"`).
pub fn canonical_decimal(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(Error::Config("empty decimal value".into()));
    }
    let (neg, body) = match trimmed.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, trimmed.strip_prefix('+').unwrap_or(trimmed)),
    };
    let (int_part, frac_part) = match body.split_once('.') {
        Some((i, f)) => (i, f),
        None => (body, ""),
    };
    if int_part.is_empty()
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
        || (body.contains('.') && frac_part.is_empty())
    {
        return Err(Error::Config(format!("invalid decimal {raw:?}")));
    }
    let int_clean = int_part.trim_start_matches('0');
    let int_norm = if int_clean.is_empty() { "0" } else { int_clean };
    let frac_norm = frac_part.trim_end_matches('0');
    if int_norm == "0" && frac_norm.is_empty() {
        return Ok("0".into());
    }
    let mut out = String::new();
    if neg {
        out.push('-');
    }
    out.push_str(int_norm);
    if !frac_norm.is_empty() {
        out.push('.');
        out.push_str(frac_norm);
    }
    Ok(out)
}

/// Lossless canonical JSON serializer preserving arbitrary-precision numeric lexemes
/// and sorting object keys lexicographically by decoded UTF-8 key string.
pub fn canonical_json(raw: &str) -> Result<String> {
    let mut parser = JsonCanon {
        bytes: raw.as_bytes(),
        pos: 0,
        depth: 0,
    };
    let out = parser.parse_value()?;
    parser.skip_ws();
    if parser.pos != parser.bytes.len() {
        return Err(Error::Config("trailing bytes in JSON value".into()));
    }
    Ok(out)
}

const MAX_JSON_DEPTH: usize = 256;

struct JsonCanon<'a> {
    bytes: &'a [u8],
    pos: usize,
    depth: usize,
}

impl<'a> JsonCanon<'a> {
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn skip_ws(&mut self) {
        while let Some(b) = self.peek() {
            if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn parse_literal(&mut self, lit: &[u8]) -> Result<()> {
        let end = self
            .pos
            .checked_add(lit.len())
            .ok_or_else(|| Error::Config("JSON offset overflow".into()))?;
        if self.bytes.get(self.pos..end) != Some(lit) {
            return Err(Error::Config("invalid JSON literal".into()));
        }
        self.pos = end;
        Ok(())
    }

    fn parse_string_decoded(&mut self) -> Result<String> {
        let start = self.pos;
        if self.peek() != Some(b'"') {
            return Err(Error::Config("expected JSON string".into()));
        }
        self.pos += 1;
        while let Some(b) = self.peek() {
            match b {
                b'"' => {
                    self.pos += 1;
                    let slice = self
                        .bytes
                        .get(start..self.pos)
                        .ok_or_else(|| Error::Config("invalid JSON string slice".into()))?;
                    let text = std::str::from_utf8(slice)
                        .map_err(|_| Error::Config("invalid UTF-8 in JSON string".into()))?;
                    let decoded: String = serde_json::from_str(text)?;
                    return Ok(decoded);
                }
                b'\\' => {
                    self.pos += 1;
                    let Some(esc) = self.peek() else {
                        return Err(Error::Config("unterminated JSON escape".into()));
                    };
                    self.pos += 1;
                    if esc == b'u' {
                        let end = self
                            .pos
                            .checked_add(4)
                            .ok_or_else(|| Error::Config("JSON unicode escape overflow".into()))?;
                        let hex_bytes = self
                            .bytes
                            .get(self.pos..end)
                            .ok_or_else(|| Error::Config("truncated JSON unicode escape".into()))?;
                        if !hex_bytes.iter().all(u8::is_ascii_hexdigit) {
                            return Err(Error::Config("invalid JSON unicode escape".into()));
                        }
                        self.pos = end;
                    }
                }
                0x00..=0x1f => {
                    return Err(Error::Config("unescaped control character in JSON".into()));
                }
                _ => self.pos += 1,
            }
        }
        Err(Error::Config("unterminated JSON string".into()))
    }

    fn parse_number(&mut self) -> Result<String> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => {
                self.pos += 1;
            }
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => return Err(Error::Config("invalid JSON number".into())),
        }
        if self.peek() == Some(b'.') {
            self.pos += 1;
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(Error::Config("invalid JSON fractional number".into()));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(Error::Config("invalid JSON exponent".into()));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        let slice = self
            .bytes
            .get(start..self.pos)
            .ok_or_else(|| Error::Config("invalid JSON number slice".into()))?;
        std::str::from_utf8(slice)
            .map(str::to_owned)
            .map_err(|_| Error::Config("invalid UTF-8 in JSON number".into()))
    }

    fn parse_array(&mut self) -> Result<String> {
        self.depth += 1;
        if self.depth > MAX_JSON_DEPTH {
            return Err(Error::Config("JSON nesting depth exceeded".into()));
        }
        self.pos += 1;
        self.skip_ws();
        let mut out = String::from("[");
        if self.peek() == Some(b']') {
            self.pos += 1;
            out.push(']');
            self.depth -= 1;
            return Ok(out);
        }
        let mut first = true;
        loop {
            if !first {
                out.push(',');
            }
            first = false;
            out.push_str(&self.parse_value()?);
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b']') => {
                    self.pos += 1;
                    out.push(']');
                    self.depth -= 1;
                    return Ok(out);
                }
                _ => return Err(Error::Config("expected ',' or ']' in JSON array".into())),
            }
        }
    }

    fn parse_object(&mut self) -> Result<String> {
        self.depth += 1;
        if self.depth > MAX_JSON_DEPTH {
            return Err(Error::Config("JSON nesting depth exceeded".into()));
        }
        self.pos += 1;
        self.skip_ws();
        let mut entries: BTreeMap<String, String> = BTreeMap::new();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            self.depth -= 1;
            return Ok("{}".into());
        }
        loop {
            self.skip_ws();
            let key = self.parse_string_decoded()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(Error::Config("expected ':' in JSON object".into()));
            }
            self.pos += 1;
            let val = self.parse_value()?;
            entries.insert(key, val);
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b'}') => {
                    self.pos += 1;
                    break;
                }
                _ => return Err(Error::Config("expected ',' or '}' in JSON object".into())),
            }
        }
        self.depth -= 1;
        let mut out = String::from("{");
        for (idx, (k, v)) in entries.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push_str(&serde_json::to_string(k)?);
            out.push(':');
            out.push_str(v);
        }
        out.push('}');
        Ok(out)
    }

    fn parse_value(&mut self) -> Result<String> {
        self.skip_ws();
        match self.peek() {
            Some(b'"') => {
                let s = self.parse_string_decoded()?;
                serde_json::to_string(&s).map_err(Error::from)
            }
            Some(b'[') => self.parse_array(),
            Some(b'{') => self.parse_object(),
            Some(b't') => {
                self.parse_literal(b"true")?;
                Ok("true".into())
            }
            Some(b'f') => {
                self.parse_literal(b"false")?;
                Ok("false".into())
            }
            Some(b'n') => {
                self.parse_literal(b"null")?;
                Ok("null".into())
            }
            Some(b'-' | b'0'..=b'9') => self.parse_number(),
            _ => Err(Error::Config("invalid JSON value".into())),
        }
    }
}

const TAG_NULL: u8 = 0;
const TAG_INT: u8 = 1;
const TAG_TEXT: u8 = 2;
const TAG_BOOL: u8 = 3;
const TAG_DATE: u8 = 4;
const TAG_TIMESTAMP: u8 = 5;
const TAG_UUID: u8 = 6;
const TAG_DECIMAL: u8 = 7;
const TAG_JSON: u8 = 8;

fn push_len_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(bytes);
}

/// Self-delimiting canonical binary encoding of a positional value slice.
pub fn encode_vals(vals: &[Val]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + vals.len().saturating_mul(9));
    let count = u32::try_from(vals.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&count.to_be_bytes());
    for val in vals {
        match val {
            Val::Null => out.push(TAG_NULL),
            Val::Int(v) => {
                out.push(TAG_INT);
                out.extend_from_slice(&v.to_be_bytes());
            }
            Val::Text(s) => {
                out.push(TAG_TEXT);
                push_len_bytes(&mut out, s.as_bytes());
            }
            Val::Bool(b) => {
                out.push(TAG_BOOL);
                out.push(u8::from(*b));
            }
            Val::Date(d) => {
                out.push(TAG_DATE);
                out.extend_from_slice(&d.to_be_bytes());
            }
            Val::Timestamp(ts) => {
                out.push(TAG_TIMESTAMP);
                out.extend_from_slice(&ts.to_be_bytes());
            }
            Val::Uuid(u) => {
                out.push(TAG_UUID);
                out.extend_from_slice(u);
            }
            Val::Decimal(d) => {
                out.push(TAG_DECIMAL);
                push_len_bytes(&mut out, d.as_bytes());
            }
            Val::Json(j) => {
                out.push(TAG_JSON);
                push_len_bytes(&mut out, j.as_bytes());
            }
        }
    }
    out
}

fn take<'a>(buf: &'a [u8], pos: &mut usize, n: usize) -> Result<&'a [u8]> {
    let end = pos
        .checked_add(n)
        .ok_or_else(|| Error::Store("encoded value offset overflow".into()))?;
    let slice = buf
        .get(*pos..end)
        .ok_or_else(|| Error::Store("truncated encoded value blob".into()))?;
    *pos = end;
    Ok(slice)
}

fn take_string(buf: &[u8], pos: &mut usize) -> Result<String> {
    let len_bytes: [u8; 4] = take(buf, pos, 4)?
        .try_into()
        .map_err(|_| Error::Store("invalid string length header".into()))?;
    let len = u32::from_be_bytes(len_bytes) as usize;
    let bytes = take(buf, pos, len)?;
    std::str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|_| Error::Store("invalid UTF-8 in encoded value blob".into()))
}

pub fn decode_vals(bytes: &[u8], fields: &[Field]) -> Result<Vec<Val>> {
    let mut pos = 0usize;
    let count_bytes: [u8; 4] = take(bytes, &mut pos, 4)?
        .try_into()
        .map_err(|_| Error::Store("invalid value count header".into()))?;
    let count = u32::from_be_bytes(count_bytes) as usize;
    if count != fields.len() {
        return Err(Error::Store(format!(
            "encoded value count {count} does not match projection width {}",
            fields.len()
        )));
    }
    let mut vals = Vec::with_capacity(count);
    for &field in fields {
        let tag = take(bytes, &mut pos, 1)?
            .first()
            .copied()
            .ok_or_else(|| Error::Store("missing value tag".into()))?;
        let val = match (tag, field) {
            (TAG_NULL, _) => Val::Null,
            (TAG_INT, Field::Int) => {
                let raw: [u8; 8] = take(bytes, &mut pos, 8)?
                    .try_into()
                    .map_err(|_| Error::Store("invalid int payload".into()))?;
                Val::Int(i64::from_be_bytes(raw))
            }
            (TAG_TEXT, Field::Text) => Val::Text(take_string(bytes, &mut pos)?),
            (TAG_BOOL, Field::Bool) => match take(bytes, &mut pos, 1)?.first().copied() {
                Some(0) => Val::Bool(false),
                Some(1) => Val::Bool(true),
                _ => return Err(Error::Store("invalid bool payload".into())),
            },
            (TAG_DATE, Field::Date) => {
                let raw: [u8; 4] = take(bytes, &mut pos, 4)?
                    .try_into()
                    .map_err(|_| Error::Store("invalid date payload".into()))?;
                Val::Date(i32::from_be_bytes(raw))
            }
            (TAG_TIMESTAMP, Field::Timestamp) => {
                let raw: [u8; 8] = take(bytes, &mut pos, 8)?
                    .try_into()
                    .map_err(|_| Error::Store("invalid timestamp payload".into()))?;
                Val::Timestamp(i64::from_be_bytes(raw))
            }
            (TAG_UUID, Field::Uuid) => {
                let raw: [u8; 16] = take(bytes, &mut pos, 16)?
                    .try_into()
                    .map_err(|_| Error::Store("invalid uuid payload".into()))?;
                Val::Uuid(raw)
            }
            (TAG_DECIMAL, Field::Decimal) => Val::Decimal(take_string(bytes, &mut pos)?),
            (TAG_JSON, Field::Json) => Val::Json(take_string(bytes, &mut pos)?),
            _ => {
                return Err(Error::Store(format!(
                    "encoded tag {tag} does not match field {}",
                    field.tag()
                )));
            }
        };
        vals.push(val);
    }
    if pos != bytes.len() {
        return Err(Error::Store("trailing bytes in encoded value blob".into()));
    }
    Ok(vals)
}

/// SHA-256 digest over canonical encoded values for per-route baseline comparison.
pub fn digest_vals(vals: &[Val]) -> [u8; 32] {
    let encoded = encode_vals(vals);
    let mut hasher = Sha256::new();
    hasher.update(&encoded);
    hasher.finalize().into()
}

/// Project positional table values onto a compiled route column mask.
/// Fails closed with `Error::Store` on any out-of-bounds projection index.
pub fn project_vals(vals: &[Val], mask: &[usize]) -> Result<Vec<Val>> {
    let mut out = Vec::with_capacity(mask.len());
    for &idx in mask {
        let val = vals.get(idx).ok_or_else(|| {
            Error::Store(format!(
                "projection index {idx} out of bounds for row width {}",
                vals.len()
            ))
        })?;
        out.push(val.clone());
    }
    Ok(out)
}

/// Startup-compiled route metadata with positional column mask.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompiledRoute {
    pub route_id: i64,
    pub binding_gen: i64,
    pub name: String,
    pub col_names: Vec<String>,
    pub col_mask: Vec<usize>,
    pub route_fields: Vec<Field>,
    pub deletes: Deletes,
    pub removal_limit: Option<u64>,
    pub max_deletes_per_pass: Option<u64>,
    pub max_delete_bps: Option<u16>,
    pub allow_empty: bool,
    pub pending_keys: usize,
    pub flush_every_ms: u64,
    pub readback: Readback,
    pub readback_hold_after: u32,
}

/// Startup-compiled table metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompiledTable {
    pub table_id: i64,
    pub table_gen: i64,
    pub name: String,
    pub key_col: String,
    pub key_kind: KeyKind,
    pub col_names: Vec<String>,
    pub col_fields: Vec<Field>,
    pub snapshot_atomic_lookup: bool,
    pub routes: Vec<CompiledRoute>,
}

impl CompiledTable {
    pub fn compile(
        table_id: i64,
        table: &Table,
        route_ids: &BTreeMap<String, i64>,
    ) -> Result<Self> {
        Self::compile_with_gens(table_id, 1, table, route_ids, &BTreeMap::new())
    }

    pub fn compile_with_gens(
        table_id: i64,
        table_gen: i64,
        table: &Table,
        route_ids: &BTreeMap<String, i64>,
        route_binding_gens: &BTreeMap<String, i64>,
    ) -> Result<Self> {
        let mut col_names = Vec::with_capacity(table.columns.len());
        let mut col_fields = Vec::with_capacity(table.columns.len());
        let mut index_map = BTreeMap::new();
        for (idx, (name, &field)) in table.columns.iter().enumerate() {
            index_map.insert(name.as_str(), idx);
            col_names.push(name.clone());
            col_fields.push(field);
        }
        let mut routes = Vec::with_capacity(table.routes.len());
        for route in &table.routes {
            let route_id = *route_ids
                .get(&route.id)
                .ok_or_else(|| Error::Store(format!("missing route_id for {:?}", route.id)))?;
            let binding_gen = route_binding_gens.get(&route.id).copied().unwrap_or(1);
            routes.push(compile_route(
                route_id,
                binding_gen,
                table,
                route,
                &index_map,
            )?);
        }
        Ok(Self {
            table_id,
            table_gen,
            name: table.name.clone(),
            key_col: table.key.clone(),
            key_kind: table.key_kind,
            col_names,
            col_fields,
            snapshot_atomic_lookup: true,
            routes,
        })
    }
}

fn compile_route(
    route_id: i64,
    binding_gen: i64,
    table: &Table,
    route: &Route,
    index_map: &BTreeMap<&str, usize>,
) -> Result<CompiledRoute> {
    let effective = route.effective_columns(table);
    let mut col_names = Vec::with_capacity(effective.len());
    let mut col_mask = Vec::with_capacity(effective.len());
    let mut route_fields = Vec::with_capacity(effective.len());
    for (name, field) in effective {
        let idx = *index_map
            .get(name.as_str())
            .ok_or_else(|| Error::Config(format!("route column {name:?} not found on table")))?;
        col_names.push(name);
        col_mask.push(idx);
        route_fields.push(field);
    }
    Ok(CompiledRoute {
        route_id,
        binding_gen,
        name: route.id.clone(),
        col_names,
        col_mask,
        route_fields,
        deletes: route.deletes,
        removal_limit: route.removal_limit,
        max_deletes_per_pass: route.max_deletes_per_pass,
        max_delete_bps: route.max_delete_bps,
        allow_empty: route.allow_empty,
        pending_keys: route.effective_pending_keys(),
        flush_every_ms: route.effective_flush_every_ms(),
        readback: route.effective_readback(),
        readback_hold_after: route.effective_readback_hold_after(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_binary_codec_preserves_order_and_round_trips() -> Result<()> {
        let ints = [
            i64::MIN,
            i64::MIN + 1,
            -100,
            -1,
            0,
            1,
            100,
            i64::MAX - 1,
            i64::MAX,
        ];
        let encoded_ints: Vec<Vec<u8>> = ints.iter().map(|&v| Key::Int(v).to_bytes()).collect();
        for pair in encoded_ints.windows(2) {
            let (Some(a), Some(b)) = (pair.first(), pair.get(1)) else {
                return Err(Error::Store("window missing".into()));
            };
            assert!(a < b, "expected {a:?} < {b:?}");
        }
        for (&v, enc) in ints.iter().zip(&encoded_ints) {
            assert_eq!(Key::from_bytes(KeyKind::Int, enc)?, Key::Int(v));
            assert_eq!(
                Key::parse(KeyKind::Int, &Key::Int(v).display_string())?,
                Key::Int(v)
            );
        }

        let u1 = [0u8; 16];
        let u2 = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
        let u3 = [0xff; 16];
        assert!(Key::Uuid(u1).to_bytes() < Key::Uuid(u2).to_bytes());
        assert!(Key::Uuid(u2).to_bytes() < Key::Uuid(u3).to_bytes());
        for u in [u1, u2, u3] {
            let k = Key::Uuid(u);
            assert_eq!(Key::from_bytes(KeyKind::Uuid, &k.to_bytes())?, k);
            assert_eq!(Key::parse(KeyKind::Uuid, &k.display_string())?, k);
        }

        let texts = ["", "a", "a\0b", "alpha", "beta", "zzz", "α"];
        let encoded_texts: Vec<Vec<u8>> = texts
            .iter()
            .map(|&s| Key::Text(s.into()).to_bytes())
            .collect();
        for pair in encoded_texts.windows(2) {
            let (Some(a), Some(b)) = (pair.first(), pair.get(1)) else {
                return Err(Error::Store("window missing".into()));
            };
            assert!(a < b, "expected {a:?} < {b:?}");
        }
        for (&s, enc) in texts.iter().zip(&encoded_texts) {
            assert_eq!(Key::from_bytes(KeyKind::Text, enc)?, Key::Text(s.into()));
        }
        assert!(Key::from_bytes(KeyKind::Int, &[1, 2, 3]).is_err());
        assert!(Key::from_bytes(KeyKind::Uuid, &[1, 2, 3]).is_err());
        assert!(Key::from_bytes(KeyKind::Text, &[0xff, 0xfe]).is_err());
        Ok(())
    }

    #[test]
    fn all_eight_val_types_round_trip_and_digest_canonically() -> Result<()> {
        let fields = [
            Field::Int,
            Field::Text,
            Field::Bool,
            Field::Date,
            Field::Timestamp,
            Field::Uuid,
            Field::Decimal,
            Field::Json,
        ];
        let date =
            NaiveDate::from_ymd_opt(2026, 5, 1).ok_or_else(|| Error::Config("bad date".into()))?;
        let day_offset = date_to_days(date)?;
        assert_eq!(days_to_date(day_offset)?, date);

        let dec = canonical_decimal("00012.3400")?;
        assert_eq!(dec, "12.34");
        assert_eq!(canonical_decimal("-0.00")?, "0");
        assert_eq!(canonical_decimal("0")?, "0");
        assert!(canonical_decimal("abc").is_err());

        let js = canonical_json(r#"{"b":2,"a":[1,true,null]}"#)?;
        assert_eq!(js, r#"{"a":[1,true,null],"b":2}"#);
        assert_eq!(canonical_json(r#"{"a":[1,true,null],"b":2}"#)?, js);
        // Arbitrary-precision JSON numeric lexemes remain distinct and lossless.
        assert_ne!(
            canonical_json(r#"{"n":9007199254740993}"#)?,
            canonical_json(r#"{"n":9007199254740992}"#)?
        );
        assert_eq!(
            canonical_json(r#"{"\u0061":1.00000000000000000001e309}"#)?,
            r#"{"a":1.00000000000000000001e309}"#
        );
        assert!(canonical_json(r#"{"a":1} trailing"#).is_err());

        let vals = vec![
            Val::Int(-42),
            Val::Text("hello\0world".into()),
            Val::Bool(true),
            Val::Date(day_offset),
            Val::Timestamp(1_700_000_000_123_456),
            Val::Uuid([7; 16]),
            Val::Decimal(dec),
            Val::Json(js),
        ];
        let blob = encode_vals(&vals);
        assert_eq!(decode_vals(&blob, &fields)?, vals);
        assert_eq!(
            digest_vals(&vals),
            digest_vals(&decode_vals(&blob, &fields)?)
        );

        let nulls = vec![Val::Null; fields.len()];
        assert_eq!(decode_vals(&encode_vals(&nulls), &fields)?, nulls);
        assert_ne!(digest_vals(&vals), digest_vals(&nulls));

        // Projection mask picks positional values cleanly and rejects out-of-bounds indices.
        assert_eq!(
            project_vals(&vals, &[2, 0])?,
            vec![Val::Bool(true), Val::Int(-42)]
        );
        assert!(project_vals(&vals, &[99]).is_err());
        // Trailing bytes rejected.
        let mut bad = blob;
        bad.push(0);
        assert!(decode_vals(&bad, &fields).is_err());
        Ok(())
    }
}
