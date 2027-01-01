//! Run via scripts/readers.sh. Direct HTTP writes model other writers and
//! delayed packets. Only the adapter under test emits normal deliveries.
#![forbid(unsafe_code)]
use reqwest::{Client, RequestBuilder, Response, StatusCode};
use serde_json::{Value, json};
use std::{env, fs, time::Duration};
use zerocdc::codec::{Key, Row, Val};
use zerocdc::{ApplyOutcome, Change, Error, Table, Target};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn days_from_civil(y: i32, m: u32, d: u32) -> i32 {
    let y = y - i32::from(m <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = if m > 2 { m - 3 } else { m + 9 } as i32;
    let doy = (153 * mp + 2) / 5 + d as i32 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn held<T>(result: zerocdc::Result<T>, cause: &str) -> Result<()> {
    match result.map_err(Error::unwrap_before_effect) {
        Err((_, Error::Hold(message))) if message.contains(cause) => Ok(()),
        Err((_, e)) => Err(e.into()),
        Ok(_) => Err(format!("expected hold for {cause}").into()),
    }
}

async fn send(request: RequestBuilder) -> Result<Response> {
    request
        .send()
        .await
        .map_err(|_| "fixture request failed".into())
}

async fn success(request: RequestBuilder) -> Result<Response> {
    let response = send(request).await?;
    if !response.status().is_success()
        || response
            .headers()
            .contains_key("X-ClickHouse-Exception-Code")
    {
        return Err(format!("fixture operation failed with {}", response.status()).into());
    }
    Ok(response)
}

async fn adapter(url: &str, engine: &str, target: &str) -> Result<Box<dyn Target>> {
    let table: Table = serde_json::from_value(json!({
        "name": "public.orders",
        "key_kind": "int",
        "columns": {"amount": "int", "day": "date", "status": "text"},
        "routes": [{
            "id": "reader",
            "sink": engine,
            "url_env": "FIXTURE",
            "target": target,
            "deletes": "mirror",
            "removal_limit": 10
        }]
    }))?;
    let route = table.routes.first().ok_or("missing reader")?;
    Ok(zerocdc::http::target(route, &table, url).await?)
}

async fn coexist_adapter(url: &str, engine: &str, target: &str) -> Result<Box<dyn Target>> {
    let table: Table = serde_json::from_value(json!({
        "name": "public.orders",
        "key_kind": "int",
        "columns": {"amount": "int", "day": "date", "status": "text"},
        "routes": [{
            "id": "shared",
            "sink": engine,
            "url_env": "FIXTURE",
            "target": target,
            "deletes": "preserve"
        }]
    }))?;
    let route = table.routes.first().ok_or("missing shared reader")?;
    Ok(zerocdc::http::target(route, &table, url).await?)
}

fn live(key: i64, ord: i64, amount: i64, day: (i32, u32, u32), status: Option<&str>) -> Change {
    // Sorted column order: amount, day, status.
    Change {
        key: Key::Int(key),
        ord,
        row: Some(Row {
            key: Key::Int(key),
            vals: vec![
                Val::Int(amount),
                Val::Date(days_from_civil(day.0, day.1, day.2)),
                status.map_or(Val::Null, |s| Val::Text(s.to_owned())),
            ],
        }),
    }
}

fn cut() -> [Change; 4] {
    [
        live(-2, 10, 2, (2024, 2, 10), Some("small")),
        live(7, 11, 11, (2024, 2, 1), Some("packed")),
        live(42, 12, 98, (2024, 2, 29), None),
        live(80, 13, 30, (2024, 3, 1), Some("next")),
    ]
}

fn remove(key: i64, ord: i64) -> Change {
    Change {
        key: Key::Int(key),
        ord,
        row: None,
    }
}

async fn warehouse_winner(http: &Client, url: &str) -> Result<()> {
    let sql = |query: &'static str| {
        http.post(url)
            .query(&[
                ("wait_end_of_query", "1"),
                ("output_format_json_quote_64bit_integers", "0"),
                ("use_query_cache", "0"),
            ])
            .body(query)
    };
    let mut target = adapter(url, "clickhouse", "demo.orders").await?;
    let _ = target.qualify().await?;
    assert_eq!(target.apply(&cut(), true).await?, ApplyOutcome::Confirmed);
    let typed = "SELECT arraySort(groupArray(id)) AS ids, sum(amount) AS total
        FROM demo.orders_current WHERE amount BETWEEN 10 AND 99
        AND day >= toDate32('2024-02-01') AND day < toDate32('2024-03-01') FORMAT JSON";
    let rows = success(sql(typed)).await?.json::<Value>().await?;
    assert_eq!(rows.get("data"), Some(&json!([{"ids":[7,42],"total":109}])));

    assert_eq!(
        target.apply(&[remove(42, 15)], true).await?,
        ApplyOutcome::Confirmed
    );
    success(sql("INSERT INTO demo.orders VALUES
        (7,50,'2024-02-12','late',9,false),
        (7,11,'2024-02-01','packed',11,false),
        (42,60,'2024-02-28','late',14,false)"))
    .await?;
    for merge in [false, true] {
        if merge {
            success(sql("OPTIMIZE TABLE demo.orders FINAL")).await?;
        }
        let query = "SELECT id, amount, day, status, version FROM demo.orders_current ORDER BY id FORMAT JSON";
        let rows = success(sql(query)).await?.json::<Value>().await?;
        assert_eq!(
            rows.get("data"),
            Some(&json!([
                {"id":-2,"amount":2,"day":"2024-02-10","status":"small","version":10},
                {"id":7,"amount":11,"day":"2024-02-01","status":"packed","version":11},
                {"id":80,"amount":30,"day":"2024-03-01","status":"next","version":13}
            ]))
        );
    }

    let mut coexist = coexist_adapter(url, "clickhouse", "demo.orders").await?;
    let _ = coexist.qualify().await?;
    assert_eq!(
        coexist
            .apply(&[live(42, 14, 77, (2024, 2, 29), None)], true)
            .await?,
        ApplyOutcome::Disputed {
            keys: vec![Key::Int(42)],
            observed_high: Some(15),
        }
    );
    held(
        coexist
            .apply(&[live(7, 11, 999, (2024, 2, 1), Some("tie"))], true)
            .await,
        "different content",
    )?;
    assert_eq!(
        coexist
            .apply(&[live(42, 16, 98, (2024, 2, 29), Some("reborn"))], true)
            .await?,
        ApplyOutcome::Confirmed
    );

    // An old equal-order collision must poison history checks.
    success(sql(
        "INSERT INTO demo.orders VALUES (7,51,'2024-02-12','collision',9,false)",
    ))
    .await?;
    held(
        target.apply(&[remove(7, 17)], true).await,
        "conflicting payloads",
    )?;
    let invalid = send(sql("SELECT * FROM demo.orders_current FORMAT JSON")).await?;
    assert!(
        invalid
            .headers()
            .contains_key("X-ClickHouse-Exception-Code")
    );
    println!(
        "{}",
        json!({"drill":"warehouse_winner","february_total":109,"late_after_delete":"hidden",
        "coexist_higher_winner":"disputed_floor_15","historical_tie":"held"})
    );
    Ok(())
}

async fn search_index(
    request: RequestBuilder,
    expected_index: &str,
    body: Value,
    ids: &[&str],
) -> Result<Value> {
    let raw = success(
        request
            .query(&[
                ("allow_partial_search_results", "false"),
                ("request_cache", "false"),
            ])
            .json(&body),
    )
    .await?
    .json::<Value>()
    .await?;
    assert_eq!(raw.get("timed_out"), Some(&json!(false)));
    assert_ne!(raw.get("terminated_early"), Some(&json!(true)));
    assert_eq!(raw.pointer("/_shards/successful"), Some(&json!(1)));
    assert_eq!(raw.pointer("/_shards/failed"), Some(&json!(0)));
    assert_eq!(
        raw.pointer("/hits/total"),
        Some(&json!({"relation":"eq","value":ids.len()}))
    );
    let hits = raw
        .pointer("/hits/hits")
        .and_then(Value::as_array)
        .ok_or("missing hits")?;
    assert_eq!(hits.len(), ids.len());
    for (hit, id) in hits.iter().zip(ids) {
        assert_eq!(hit.get("_id"), Some(&json!(id)));
        assert_eq!(hit.get("_index"), Some(&json!(expected_index)));
    }
    Ok(raw)
}

async fn search(request: RequestBuilder, body: Value, ids: &[&str]) -> Result<Value> {
    search_index(request, "orders_demo", body, ids).await
}

async fn search_publish(http: &Client, url: &str) -> Result<()> {
    let index = format!("{url}/orders_demo");
    let reader = || http.post(format!("{index}/_search"));
    let mut target = adapter(url, "opensearch", "orders_demo").await?;
    let _ = target.qualify().await?;
    assert_eq!(target.apply(&cut(), true).await?, ApplyOutcome::Confirmed);
    let typed = json!({"track_total_hits":true,"sort":[{"id":"asc"}],
        "query":{"bool":{"filter":[
            {"range":{"amount":{"gte":10,"lte":99}}},
            {"range":{"day":{"gte":"2024-02-01","lt":"2024-03-01"}}}
        ]}},"aggs":{"total":{"sum":{"field":"amount"}}}});
    let result = search(reader(), typed, &["7", "42"]).await?;
    assert_eq!(
        result
            .pointer("/aggregations/total/value")
            .and_then(Value::as_f64),
        Some(109.0)
    );
    assert_eq!(
        result.pointer("/hits/hits/1/_source"),
        Some(&json!({"id":42,"amount":98,"day":"2024-02-29","status":null}))
    );

    // 1-call Follow apply (no refresh=wait_for) followed by 2-call Refresh apply.
    let follow_upd = live(7, 14, 55, (2024, 2, 27), None);
    assert_eq!(
        target
            .apply(std::slice::from_ref(&follow_upd), false)
            .await?,
        ApplyOutcome::Confirmed
    );
    assert_eq!(
        target
            .apply(std::slice::from_ref(&follow_upd), true)
            .await?,
        ApplyOutcome::Confirmed
    );
    let point = json!({"track_total_hits":true,"query":{"ids":{"values":["7"]}}});
    let healed = search(reader(), point, &["7"]).await?;
    assert_eq!(
        healed.pointer("/hits/hits/0/_source"),
        Some(&json!({"id":7,"amount":55,"day":"2024-02-27","status":null}))
    );

    // Probe finite gc_deletes tombstone collection window.
    let extra = format!("{index}/_doc/900");
    let retry = || {
        http.put(&extra)
            .query(&[
                ("version_type", "external"),
                ("version", "1"),
                ("refresh", "true"),
            ])
            .json(&json!({"id":900,"amount":10,"day":null,"status":"legacy"}))
    };
    success(retry()).await?;
    success(http.delete(&extra).query(&[
        ("version_type", "external"),
        ("version", "2"),
        ("refresh", "true"),
    ]))
    .await?;
    assert_eq!(send(retry()).await?.status(), StatusCode::CONFLICT);
    success(
        http.put(format!("{index}/_settings"))
            .json(&json!({"index.gc_deletes":"1ms"})),
    )
    .await?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        if tokio::time::Instant::now() >= deadline {
            return Err("delete record did not expire".into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        let status = send(retry()).await?.status();
        if status == StatusCode::CREATED {
            break;
        }
        assert_eq!(status, StatusCode::CONFLICT);
    }
    assert_eq!(
        target.apply(&[remove(900, 17)], true).await?,
        ApplyOutcome::Confirmed
    );

    success(
        http.put(format!("{index}/_doc/07?refresh=true"))
            .json(&json!({"id":7})),
    )
    .await?;
    held(
        target
            .keys(Some(&Key::Int(6)), Some(&Key::Int(8)), 2, true)
            .await,
        "non-canonical",
    )?;
    success(
        http.put(format!("{index}/_mapping"))
            .json(&json!({"properties":{"extra":{"type":"keyword"}}})),
    )
    .await?;
    held(target.qualify().await, "unexpected field(s): extra")?;

    // Coexist partial update preserves unmapped sibling fields and clears explicit null.
    let shared_idx = format!("{url}/orders-coexist");
    success(http.put(&shared_idx).json(&json!({
        "settings":{"number_of_shards":1,"number_of_replicas":0},
        "mappings":{"properties":{
            "id":{"type":"long","coerce":false},
            "amount":{"type":"long","coerce":false},
            "day":{"type":"date","format":"strict_date"},
            "status":{"type":"keyword"},
            "extra_tag":{"type":"keyword"}
        }}
    })))
    .await?;
    success(
        http.put(format!("{shared_idx}/_doc/7?refresh=true"))
            .json(&json!({
                "id":7,"amount":5,"day":"2024-02-01","status":"old","extra_tag":"preserve_me"
            })),
    )
    .await?;
    let mut coexist = coexist_adapter(url, "opensearch", "orders-coexist").await?;
    let _ = coexist.qualify().await?;
    assert_eq!(
        coexist
            .apply(
                &[
                    live(7, 1, 99, (2024, 2, 5), None),
                    live(42, 1, 120, (2024, 2, 29), Some("created")),
                ],
                true,
            )
            .await?,
        ApplyOutcome::Confirmed
    );
    let docs = search_index(
        http.post(format!("{shared_idx}/_search")),
        "orders-coexist",
        json!({"track_total_hits":true,"sort":[{"id":"asc"}]}),
        &["7", "42"],
    )
    .await?;
    assert_eq!(
        docs.pointer("/hits/hits/0/_source"),
        Some(&json!({
            "id":7,"amount":99,"day":"2024-02-05","status":null,"extra_tag":"preserve_me"
        }))
    );
    assert_eq!(
        docs.pointer("/hits/hits/1/_source"),
        Some(&json!({"id":42,"amount":120,"day":"2024-02-29","status":"created"}))
    );
    println!(
        "{}",
        json!({"drill":"search_publish","february_total":109,"follow_1call":true,"refresh_2call":true,
        "ambiguous_id":"held","mapping_drift":"held","coexist_partial_update":"unmapped_preserved_and_null_cleared"})
    );
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    if env::var("ZCDC_FIXTURE")? != "live_readers"
        || !std::path::Path::new(".local/live_readers-project").is_file()
    {
        return Err("run bash scripts/readers.sh".into());
    }
    let fixture = fs::read_to_string(".local/live_readers.env")?;
    let endpoint = |name: &str, prefix: &str| -> Result<String> {
        let start = format!("export {name}={prefix}127.0.0.1:");
        let port: u16 = fixture
            .lines()
            .find_map(|line| line.strip_prefix(&start))
            .ok_or("missing fixture port")?
            .parse()?;
        Ok(format!("{prefix}127.0.0.1:{port}"))
    };
    let http = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .timeout(Duration::from_secs(30))
        .build()?;
    warehouse_winner(&http, &endpoint("WAREHOUSE_URL", "http://demo:demo@")?).await?;
    search_publish(&http, &endpoint("SEARCH_URL", "http://")?).await
}
