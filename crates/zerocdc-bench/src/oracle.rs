//! Independent fixed-cut oracle. Fixtures only change between checks. Include
//! every key, all fields including nulls, and reject duplicate identities.
use crate::{Duration, Result, Value, endpoint, json, metric, require};
use mysql_async::{Conn, Opts, OptsBuilder, prelude::Queryable};
use reqwest::{Client, RequestBuilder};
use std::collections::BTreeMap;
use tokio_postgres::{Client as Pg, NoTls};

pub type Image = BTreeMap<i64, Value>;
pub const SRC: &str = "SELECT to_jsonb(o) FROM public.orders AS o";
pub const DST: &str = "SELECT to_jsonb(o) FROM replica.orders AS o";
pub const REPORT: &str = "SELECT to_jsonb(o) FROM replica.reporting AS o";

pub async fn postgres() -> Result<Pg> {
    let (client, conn) = tokio_postgres::connect(&endpoint("DEMO_ADMIN")?, NoTls)
        .await
        .map_err(|_| "cannot open demo fixture session")?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(client)
}

fn index(rows: impl IntoIterator<Item = Value>) -> Result<Image> {
    let mut out = Image::new();
    for row in rows {
        let key = row.get("id").and_then(Value::as_i64).ok_or("missing id")?;
        require(out.insert(key, row).is_none(), "duplicate visible id")?;
    }
    Ok(out)
}

pub async fn read(pg: &Pg, sql: &'static str) -> Result<Image> {
    let rows = pg.query(sql, &[]).await?;
    index(
        rows.into_iter()
            .map(|r| r.try_get::<_, Value>(0))
            .collect::<std::result::Result<Vec<_>, _>>()?,
    )
}

pub async fn fresh(pg: &Pg) -> Result<()> {
    let source = index([
        json!({"id":-2,"status":"packed","amount":325,"day":"2026-05-01"}),
        json!({"id":7,"status":"pending","amount":1550,"day":"2026-05-02"}),
        json!({"id":42,"status":null,"amount":900,"day":"2026-05-03"}),
    ])?;
    let extra = index([json!({"id":999,"status":"orphan","amount":0,"day":null})])?;
    require(
        read(pg, SRC).await? == source
            && read(pg, DST).await? == extra
            && read(pg, REPORT).await?.is_empty(),
        "use a fresh disposable PG stack",
    )
}

pub async fn mysql(name: &str) -> Result<Conn> {
    let opts = Opts::from_url(&endpoint(name)?).map_err(|_| "invalid MySQL URL")?;
    Conn::new(OptsBuilder::from_opts(opts).prefer_socket(false))
        .await
        .map_err(|_| "cannot open MySQL fixture session".into())
}

pub async fn mysql_image(reader: &mut Conn) -> Result<Image> {
    type Record = (i64, Option<String>, i64, Option<String>);
    let rows: Vec<mysql_async::Row> = reader
        .query("SELECT id,status,amount,CAST(day AS CHAR) FROM demo.orders")
        .await?;
    let mut values = Vec::new();
    for raw in rows {
        let (id, status, amount, day): Record =
            mysql_async::from_row_opt(raw).map_err(|_| "unexpected MySQL row")?;
        values.push(json!({"id":id,"status":status,"amount":amount,"day":day}));
    }
    index(values)
}

pub struct Readers {
    http: Client,
    search: String,
    warehouse: String,
}

async fn send(request: RequestBuilder) -> Result<reqwest::Response> {
    request
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|_| "independent HTTP request failed".into())
}

async fn response(request: RequestBuilder) -> Result<Value> {
    send(request)
        .await?
        .json()
        .await
        .map_err(|_| "invalid HTTP reader result".into())
}

fn array<'a>(v: &'a Value, path: &str) -> Result<&'a Vec<Value>> {
    v.pointer(path)
        .and_then(Value::as_array)
        .ok_or_else(|| "incomplete reader response".into())
}

fn search_image(raw: &Value) -> Result<Image> {
    let hits = array(raw, "/hits/hits")?;
    require(
        raw.get("timed_out") == Some(&json!(false))
            && raw.get("terminated_early").is_none_or(|v| v == false)
            && raw.pointer("/_shards/total") == Some(&json!(1))
            && raw.pointer("/_shards/successful") == Some(&json!(1))
            && raw.pointer("/_shards/failed") == Some(&json!(0))
            && raw.pointer("/hits/total/relation") == Some(&json!("eq"))
            && raw.pointer("/hits/total/value") == Some(&json!(hits.len())),
        "partial search reader",
    )?;
    let mut values = Vec::new();
    for hit in hits {
        let doc = hit.get("_source").ok_or("missing document")?;
        let k = doc
            .get("id")
            .and_then(Value::as_i64)
            .ok_or("bad document key")?;
        require(
            hit.get("_index") == Some(&json!("orders_demo"))
                && hit.get("_id") == Some(&json!(k.to_string())),
            "document identity mismatch",
        )?;
        values.push(doc.clone());
    }
    index(values)
}

impl Readers {
    pub fn new() -> Result<Self> {
        let http = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self {
            http,
            search: endpoint("SEARCH_URL")?,
            warehouse: endpoint("WAREHOUSE_URL")?,
        })
    }

    pub async fn search(&self) -> Result<Image> {
        let raw = response(
            self.http
                .post(format!("{}/orders_demo/_search", self.search))
                .query(&[
                    ("allow_partial_search_results", "false"),
                    ("request_cache", "false"),
                ])
                .json(&json!({"size":100,"track_total_hits":true,"query":{"match_all":{}}})),
        )
        .await?;
        search_image(&raw)
    }

    pub async fn delayed_extra(&self) -> Result<()> {
        let settings = format!("{}/orders_demo/_settings", self.search);
        send(
            self.http
                .put(&settings)
                .json(&json!({"index.refresh_interval":"-1"})),
        )
        .await?;
        let doc = json!({"id":777,"status":"unseen","amount":42,"day":null});
        let url = format!("{}/orders_demo/_doc/777", self.search);
        send(self.http.put(&url).json(&doc)).await?;
        // Independent writer sees an effect before a fresh search can see
        // the document. A duplicate create already encounters a conflict.
        let duplicate = self
            .http
            .put(&url)
            .query(&[("op_type", "create")])
            .json(&doc)
            .send()
            .await
            .map_err(|_| "independent conflict probe failed")?;
        require(
            duplicate.status() == reqwest::StatusCode::CONFLICT,
            "expected a create conflict",
        )?;
        require(
            !self.search().await?.contains_key(&777),
            "expected unpublished extra",
        )?;
        send(
            self.http
                .post(format!("{}/orders_demo/_refresh", self.search)),
        )
        .await?;
        require(
            self.search().await?.get(&777) == Some(&doc),
            "extra failed to publish",
        )?;
        send(
            self.http
                .put(settings)
                .json(&json!({"index.refresh_interval":null})),
        )
        .await?;
        Ok(())
    }

    fn clickhouse(&self, sql: &'static str) -> RequestBuilder {
        self.http
            .post(&self.warehouse)
            .query(&[
                ("wait_end_of_query", "1"),
                ("output_format_json_quote_64bit_integers", "0"),
                ("use_query_cache", "0"),
            ])
            .body(sql)
    }

    pub async fn warehouse(&self) -> Result<Image> {
        let raw = response(
            self.clickhouse("SELECT id,amount,day,status FROM demo.orders_current FORMAT JSON"),
        )
        .await?;
        let rows = array(&raw, "/data")?;
        require(
            metric(&raw, "rows")? == rows.len() as u64,
            "partial warehouse reader",
        )?;
        index(rows.iter().cloned())
    }

    pub async fn merge(&self) -> Result<()> {
        send(self.clickhouse("OPTIMIZE TABLE demo.orders FINAL")).await?;
        Ok(())
    }

    pub async fn clear_warehouse(&self) -> Result<()> {
        send(self.clickhouse("TRUNCATE TABLE demo.orders")).await?;
        Ok(())
    }

    pub async fn check(&self, pg: &Pg, expected: &Image) -> Result<()> {
        require(
            &read(pg, DST).await? == expected,
            "PostgreSQL differs from fixed cut",
        )?;
        // Ordinary Follow omits ?refresh=wait_for on OpenSearch; refresh here before reading.
        send(
            self.http
                .post(format!("{}/orders_demo/_refresh", self.search)),
        )
        .await?;
        require(
            &self.search().await? == expected,
            "OpenSearch differs from fixed cut",
        )?;
        require(
            &self.warehouse().await? == expected,
            "ClickHouse differs from fixed cut",
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reject_partial_and_duplicate_search() -> Result<()> {
        let hit = json!({"_id":"7","_index":"orders_demo","_source":{"id":7}});
        let raw = |hits: Vec<Value>, total: usize| {
            json!({"timed_out":false,"_shards":{"failed":0,"total":1,"successful":1},
            "hits":{"total":{"value":total,"relation":"eq"},"hits":hits}})
        };
        require(
            search_image(&raw(vec![hit.clone()], 1))?.len() == 1,
            "missing search item",
        )?;
        assert!(search_image(&raw(vec![hit.clone()], 2)).is_err());
        assert!(search_image(&raw(vec![hit.clone(), hit], 2)).is_err());
        Ok(())
    }
}
