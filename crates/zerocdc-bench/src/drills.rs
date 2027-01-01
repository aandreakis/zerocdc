//! Disposable full-stack ZeroCDC drills. All fixture writes happen outside the Hub.
use crate::{
    oracle::{DST, REPORT, Readers, SRC, mysql_image, read},
    *,
};
use mysql_async::prelude::Queryable;
use std::collections::BTreeMap;
use tokio_postgres::Client;
use zerocdc::codec::{Key, Row, Val};
use zerocdc::{ApplyOutcome, Change, Error, binding};

fn routes() -> Vec<Route> {
    vec![mirror("orders"), mirror("search"), mirror("warehouse")]
}

async fn pg_primary(root: &Path, pg: &mut Client, http: &Readers) -> Result<()> {
    let c = config(root, Engine::Postgres, routes());
    let hub = start_hub(c.clone(), true).await?;
    require(
        matches!(start_hub(c.clone(), false).await, Err(Error::Hold(_))),
        "conflicting local owner",
    )?;
    require(
        matches!(
            hub.submit_refresh(request("bad", &["unknown"], Scope::all(), None))
                .await,
            Err(Error::Denied(_))
        ),
        "unknown route accepted",
    )?;
    require(
        matches!(
            hub.submit_refresh(request("bad", &[], Scope::all(), None))
                .await,
            Err(Error::Denied(_))
        ),
        "empty routes accepted",
    )?;
    let seed = pass(&hub).await?;
    let start = read(pg, SRC).await?;
    http.check(pg, &start).await?;
    require(
        metric(route(&seed, "orders")?, "spent")? == 1,
        "missing bootstrap orphan removal",
    )?;
    replay::silent_overwrite(pg, &hub).await?;

    let tx = pg.transaction().await?;
    tx.execute(
        "UPDATE public.orders SET status=NULL,day=NULL,amount=901 WHERE id=7",
        &[],
    )
    .await?;
    pass(&hub).await?;
    tx.commit().await?;
    http.check(pg, &start).await?;
    require(
        hub.enqueue_hint_strings(SOURCE, &["7".into()]),
        "hint enqueue rejected",
    )?;
    pass(&hub).await?;
    let updated = read(pg, SRC).await?;
    require(updated != start, "late commit missing")?;
    http.check(pg, &updated).await?;

    for sql in [
        "UPDATE public.orders SET id=-99 WHERE id=42",
        "DELETE FROM public.orders WHERE id=7",
        "INSERT INTO public.orders VALUES (7,'reused',301,NULL)",
    ] {
        require(pg.execute(sql, &[]).await? == 1, "missing fixture mutation")?;
        pass(&hub).await?;
        http.check(pg, &read(pg, SRC).await?).await?;
    }
    println!(
        "{}",
        json!({"drill":"pg_primary","bootstrap_extra_removed":1,"late_commit":true,"move_delete_reinsert":"exact"})
    );

    http.delayed_extra().await?;
    let before = serde_json::to_value(hub.status().await?)?;
    hub.submit_refresh(request(
        "limited",
        &["search"],
        Scope::range(Key::Int(-100), Key::Int(100)),
        None,
    ))
    .await?;
    pass(&hub).await?;
    require(
        http.search().await?.contains_key(&777),
        "range escaped scope",
    )?;
    hub.submit_refresh(request("search_all", &["search"], Scope::all(), None))
        .await?;
    hub.shutdown().await;
    let hub = start_hub(c.clone(), false).await?;
    let after = pass(&hub).await?;
    for id in ["orders", "warehouse"] {
        require(
            metric(route(&before, id)?, "visible_items")?
                == metric(route(&after, id)?, "visible_items")?,
            "request escaped selected route",
        )?;
    }
    http.check(pg, &read(pg, SRC).await?).await?;
    println!(
        "{}",
        json!({"drill":"search_publish","delayed_extra":777,"out_of_range":"preserved","full_refresh":"exact"})
    );

    let before_empty = read(pg, SRC).await?;
    require(
        pg.execute("DELETE FROM public.orders WHERE id IN (-99,-2,7)", &[])
            .await?
            == 3,
        "empty guard setup",
    )?;
    let held = serde_json::to_value(hub.once().await?)?;
    for id in ["orders", "search", "warehouse"] {
        require(
            route(&held, id)?
                .get("held_reason")
                .is_some_and(|v| !v.is_null()),
            "empty source failed to hold",
        )?;
    }
    http.check(pg, &before_empty).await?;
    hub.shutdown().await;
    pg.batch_execute(
        "INSERT INTO public.orders VALUES
        (-2,'packed',325,DATE '2026-05-01'),(7,'pending',1550,DATE '2026-05-02'),(42,NULL,900,DATE '2026-05-03')",
    )
    .await?;
    let mut changed = c;
    let table = changed.tables.first_mut().ok_or("missing mapping")?;
    table.columns.remove("amount");
    require(
        matches!(start_hub(changed, false).await, Err(Error::Hold(_))),
        "mapping change accepted",
    )?;
    println!(
        "{}",
        json!({"drill":"pg_primary","empty_source":"held","prior_readers":"intact","changed_binding":"held"})
    );
    Ok(())
}

async fn mysql_primary(root: &Path, pg: &Client, http: &Readers) -> Result<()> {
    http.clear_warehouse().await?;
    let mut writer = oracle::mysql("MYSQL_ADMIN").await?;
    let mut reader = oracle::mysql("MYSQL_URL").await?;
    let c = config(root, Engine::Mysql, routes());
    let hub = start_hub(c.clone(), true).await?;
    let start = mysql_image(&mut reader).await?;
    require(start == read(pg, SRC).await?, "unexpected MySQL seed")?;
    pass(&hub).await?;
    http.check(pg, &start).await?;
    writer.query_drop("START TRANSACTION").await?;
    writer
        .query_drop("DELETE FROM demo.orders WHERE id=7")
        .await?;
    pass(&hub).await?;
    writer.query_drop("ROLLBACK").await?;
    http.check(pg, &start).await?;
    writer.query_drop("START TRANSACTION").await?;
    writer
        .exec_drop(
            "UPDATE demo.orders SET status=?,day=NULL WHERE id=7",
            ("新🦀",),
        )
        .await?;
    pass(&hub).await?;
    writer.query_drop("COMMIT").await?;
    http.check(pg, &start).await?;
    let next = mysql_image(&mut reader).await?;
    require(next != start, "MySQL late commit missing")?;
    pass(&hub).await?;
    http.check(pg, &next).await?;
    hub.shutdown().await;
    let hub = start_hub(c.clone(), false).await?;
    for sql in [
        "DELETE FROM demo.orders WHERE id=-2",
        "INSERT INTO demo.orders VALUES (-2,NULL,720,NULL)",
    ] {
        writer.query_drop(sql).await?;
        pass(&hub).await?;
        http.check(pg, &mysql_image(&mut reader).await?).await?;
    }
    hub.shutdown().await;
    writer.query_drop("SET GLOBAL read_only=ON").await?;
    let rejected = start_hub(c.clone(), false).await;
    writer.query_drop("SET GLOBAL read_only=OFF").await?;
    require(
        matches!(rejected, Err(Error::Hold(_))),
        "expected MySQL source-role hold",
    )?;
    println!(
        "{}",
        json!({"drill":"mysql_primary","rollback":"invisible","late_commit":"exact","hub_restart":"exact","delete_reinsert":"exact","read_only_signal":"held"})
    );
    Ok(())
}

async fn warehouse_winner(root: &Path, pg: &Client, http: &Readers) -> Result<()> {
    let route_cfg = mirror("warehouse");
    let c = config(root, Engine::Mysql, vec![route_cfg.clone()]);
    let mut target = zerocdc::http::target(
        &route_cfg,
        c.tables.first().ok_or("missing mapping")?,
        &endpoint(&route_cfg.url_env)?,
    )
    .await?;
    let _ = target.qualify().await?;
    let ord = 100i64;
    let insert = Change {
        key: Key::Int(1234),
        ord,
        row: Some(Row {
            key: Key::Int(1234),
            vals: vec![Val::Int(100), Val::Null, Val::Null],
        }),
    };
    let delete = Change {
        key: Key::Int(1234),
        ord: ord + 1,
        row: None,
    };
    require(
        target.apply(std::slice::from_ref(&insert), true).await? == ApplyOutcome::Confirmed,
        "warehouse initial insert not confirmed",
    )?;
    require(
        target.apply(std::slice::from_ref(&insert), true).await? == ApplyOutcome::Confirmed,
        "warehouse idempotent retry not confirmed",
    )?;
    require(
        http.warehouse().await?.get(&1234)
            == Some(&json!({"id":1234,"status":null,"day":null,"amount":100})),
        "warehouse insert not published",
    )?;
    require(
        matches!(
            target
                .apply(
                    &[Change {
                        key: Key::Int(1234),
                        ord,
                        row: None
                    }],
                    true,
                )
                .await
                .map_err(Error::unwrap_before_effect),
            Err((_, Error::Hold(_)))
        ),
        "equal version conflict accepted",
    )?;
    require(
        target.apply(std::slice::from_ref(&delete), true).await? == ApplyOutcome::Confirmed,
        "warehouse delete not confirmed",
    )?;
    let expected = read(pg, DST).await?;
    require(
        http.warehouse().await? == expected,
        "warehouse deletion missing",
    )?;
    http.merge().await?;
    require(
        matches!(
            target
                .apply(&[insert], true)
                .await
                .map_err(Error::unwrap_before_effect),
            Ok(ApplyOutcome::Disputed { .. }) | Err((_, Error::Hold(_)))
        ),
        "retained deletion lost",
    )?;
    require(
        target.apply(&[delete], true).await? == ApplyOutcome::Confirmed,
        "warehouse delete retry not confirmed",
    )?;
    require(
        http.warehouse().await? == expected,
        "merge changed visible data",
    )?;
    println!(
        "{}",
        json!({"drill":"warehouse_winner","equal_retry":"exact","equal_conflict":"held","stale_after_merge":"rejected","delete_version":ord+1})
    );
    Ok(())
}

async fn local_recovery(root: &Path, pg: &Client) -> Result<()> {
    let limited = Route {
        removal_limit: Some(1),
        ..mirror("orders")
    };
    let c = config(root, Engine::Postgres, vec![limited]);
    let hub = start_hub(c.clone(), true).await?;
    pass(&hub).await?;
    let source = read(pg, SRC).await?;
    hub.shutdown().await;
    for k in [801_i64, 802] {
        pg.execute("INSERT INTO replica.orders VALUES ($1,NULL,0,NULL)", &[&k])
            .await?;
        let hub = start_hub(c.clone(), false).await?;
        let job = if k == 801 { "orphan" } else { "second" };
        hub.submit_refresh(request(
            job,
            &["orders"],
            Scope::key(Key::Int(k)),
            Some(vec![Key::Int(k)]),
        ))
        .await?;
        let status = serde_json::to_value(hub.once().await?)?;
        let item = route(&status, "orders")?;
        require(metric(item, "spent")? == 1, "wrong durable allowance")?;
        if k == 801 {
            require(read(pg, DST).await? == source, "first removal failed")?;
        } else {
            require(
                item.get("held_reason").is_some_and(|v| !v.is_null())
                    && read(pg, DST).await?.contains_key(&802),
                "restart reset allowance",
            )?;
        }
        hub.shutdown().await;
    }
    require(
        matches!(
            binding::recover_offline(&c, "orders", false),
            Err(Error::Denied(_))
        ),
        "implicit offline recover accepted",
    )?;
    binding::recover_offline(&c, "orders", true)?;
    let hub = start_hub(c.clone(), false).await?;
    pass(&hub).await?;
    require(read(pg, DST).await? == source, "renewal failed")?;
    hub.shutdown().await;
    std::fs::rename(root.join("hub.sqlite"), root.join("lost.sqlite"))?;
    require(
        matches!(start_hub(c, false).await, Err(Error::Store(_))),
        "missing store silently initialized",
    )?;
    println!(
        "{}",
        json!({"drill":"local_recovery","removal_limit":1,"restart":"held","renewal":"exact","missing_store":"held"})
    );
    Ok(())
}

async fn store_pressure(root: &Path, pg: &Client) -> Result<()> {
    let mut c = config(root, Engine::Postgres, vec![preserve("orders")]);
    c.hub.max_store_mb = 16;
    let before = read(pg, DST).await?;
    pg.execute(
        "UPDATE public.orders SET status=repeat('x',14680064) WHERE id=-2",
        &[],
    )
    .await?;
    let hub = start_hub(c.clone(), true).await?;
    let failed = hub.once_timeout(Duration::from_secs(10)).await;
    hub.shutdown().await;
    pg.execute("UPDATE public.orders SET status='packed' WHERE id=-2", &[])
        .await?;
    require(
        failed.is_err(),
        "expected capacity failure on oversized row",
    )?;
    require(
        read(pg, DST).await? == before,
        "failed page escaped admission",
    )?;
    let hub = start_hub(c, false).await?;
    let status = pass(&hub).await?;
    require(
        metric(route(&status, "orders")?, "visible_items")? == 3
            && read(pg, DST).await? == read(pg, SRC).await?,
        "failed page did not replay",
    )?;
    hub.shutdown().await;
    println!(
        "{}",
        json!({"drill":"store_pressure","max_store_mb":16,"failed_page":"blocked","restart":"exact"})
    );
    Ok(())
}

async fn projection_and_capacity(root: &Path, pg: &Client) -> Result<()> {
    let saved_dst = read(pg, DST).await?;
    let saved_rep = read(pg, REPORT).await?;
    let narrow = Route {
        columns: Some(vec!["amount".into()]),
        ..preserve("orders")
    };
    let wide = preserve("report");
    let plan_cfg = config(&root.join("plan"), Engine::Postgres, vec![narrow.clone()]);
    let diff = binding::plan_offline(&plan_cfg, &LiveAdapters).await?;
    require(diff.ok && !diff.entries.is_empty(), "plan failed")?;

    let c = config(&root.join("hub"), Engine::Postgres, vec![narrow, wide]);
    let hub = start_hub(c, true).await?;
    let seeded = pass(&hub).await?;
    let narrow_pub0 = metric(route(&seeded, "orders")?, "visible_items")?;
    let wide_pub0 = metric(route(&seeded, "report")?, "visible_items")?;

    pg.execute(
        "UPDATE public.orders SET status='unprojected' WHERE id=7",
        &[],
    )
    .await?;
    let after = pass(&hub).await?;
    let narrow_pub1 = metric(route(&after, "orders")?, "visible_items")?;
    let wide_pub1 = metric(route(&after, "report")?, "visible_items")?;
    require(
        narrow_pub1 == narrow_pub0 && wide_pub1 == wide_pub0 + 1,
        "unprojected column churn was not suppressed on narrow route",
    )?;
    hub.shutdown().await;

    pg.execute("UPDATE public.orders SET status='pending' WHERE id=7", &[])
        .await?;
    pg.batch_execute("TRUNCATE replica.orders, replica.reporting")
        .await?;
    for (table_name, rows) in [
        ("replica.orders", &saved_dst),
        ("replica.reporting", &saved_rep),
    ] {
        for r in rows.values() {
            let id = r.get("id").and_then(Value::as_i64).ok_or("missing id")?;
            let status = r.get("status").and_then(Value::as_str);
            let amount = r
                .get("amount")
                .and_then(Value::as_i64)
                .ok_or("missing amount")?;
            let day = r.get("day").and_then(Value::as_str);
            pg.execute(
                &format!(
                    "INSERT INTO {table_name} (id,status,amount,day) VALUES ($1,$2,$3,$4::text::date)"
                ),
                &[&id, &status, &amount, &day],
            )
            .await?;
        }
    }
    println!(
        "{}",
        json!({"drill":"projection_and_plan","narrow_writes_on_unprojected_churn":0})
    );
    Ok(())
}

async fn http_coexistence(root: &Path, pg: &Client) -> Result<()> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(30))
        .build()?;
    let search_url = endpoint("SEARCH_URL")?;
    let ch_url = endpoint("WAREHOUSE_URL")?;

    let shared_idx = format!("{search_url}/orders-shared");
    client
        .put(&shared_idx)
        .json(&json!({
            "settings":{"number_of_shards":1,"number_of_replicas":0},
            "mappings":{"properties":{
                "id":{"type":"long","coerce":false},
                "amount":{"type":"long","coerce":false},
                "day":{"type":"date","format":"strict_date"},
                "status":{"type":"keyword"},
                "extra_tag":{"type":"keyword"}
            }}
        }))
        .send()
        .await?
        .error_for_status()?;
    client
        .put(format!("{shared_idx}/_doc/7?refresh=true"))
        .json(&json!({
            "id":7,"amount":1,"day":"2026-05-02","status":"legacy","extra_tag":"keep_me"
        }))
        .send()
        .await?
        .error_for_status()?;

    let os_route = Route {
        id: "os_shared".into(),
        target: "orders-shared".into(),
        ..preserve("search")
    };
    let os_cfg = config(&root.join("os"), Engine::Postgres, vec![os_route]);
    let os_hub = start_hub(os_cfg, true).await?;
    pass(&os_hub).await?;
    pg.execute("UPDATE public.orders SET status=NULL WHERE id=7", &[])
        .await?;
    pass(&os_hub).await?;
    let doc7: Value = client
        .get(format!("{shared_idx}/_doc/7"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    require(
        doc7.get("_source")
            == Some(&json!({
                "id":7,"amount":1550,"day":"2026-05-02","status":null,"extra_tag":"keep_me"
            })),
        "OpenSearch Coexist failed to preserve unmapped field or clear null",
    )?;
    os_hub.shutdown().await;
    pg.execute("UPDATE public.orders SET status='pending' WHERE id=7", &[])
        .await?;
    client
        .delete(&shared_idx)
        .send()
        .await?
        .error_for_status()?;

    let ch_exec = |query: &'static str| {
        client
            .post(&ch_url)
            .query(&[
                ("wait_end_of_query", "1"),
                ("output_format_json_quote_64bit_integers", "0"),
                ("use_query_cache", "0"),
            ])
            .body(query)
    };
    ch_exec(
        "CREATE TABLE demo.coexist_orders (
            id Int64, amount Nullable(Int64), day Nullable(Date32), status Nullable(String),
            version Int64, deleted Bool, CONSTRAINT positive_version CHECK version > 0
         ) ENGINE = MergeTree ORDER BY (id, version)",
    )
    .send()
    .await?
    .error_for_status()?;
    ch_exec(
        "CREATE VIEW demo.coexist_orders_current AS
         SELECT id, winner.1 AS amount, winner.2 AS day, winner.3 AS status, latest AS version
         FROM (
             SELECT id, argMax(tuple(amount, day, status, deleted), version) AS winner,
                    max(version) AS latest
             FROM demo.coexist_orders GROUP BY id
             HAVING throwIf(uniqExact(tuple(version, amount, day, status, deleted)) != uniqExact(version)) = 0
         ) WHERE NOT winner.4",
    )
    .send()
    .await?
    .error_for_status()?;

    let ch_route = Route {
        id: "ch_shared".into(),
        target: "demo.coexist_orders".into(),
        ..preserve("warehouse")
    };
    let ch_cfg = config(&root.join("ch"), Engine::Postgres, vec![ch_route]);
    let ch_hub = start_hub(ch_cfg, true).await?;
    pass(&ch_hub).await?;
    ch_exec(
        "INSERT INTO demo.coexist_orders VALUES (7, -999, '2026-05-02', 'external', 50, false)",
    )
    .send()
    .await?
    .error_for_status()?;
    ch_hub
        .submit_refresh(request(
            "ch_overlap",
            &["ch_shared"],
            Scope::key(Key::Int(7)),
            Some(vec![Key::Int(7)]),
        ))
        .await?;
    let disputed_status = pass(&ch_hub).await?;
    let r_rep = route(&disputed_status, "ch_shared")?;
    require(
        metric(r_rep, "disputed_items")? >= 1 && metric(r_rep, "issued")? >= 50,
        "ClickHouse external higher version did not dispute and advance floor",
    )?;
    ch_hub.shutdown().await;

    ch_exec("DROP VIEW demo.coexist_orders_current")
        .send()
        .await?
        .error_for_status()?;
    ch_exec("DROP TABLE demo.coexist_orders")
        .send()
        .await?
        .error_for_status()?;
    println!(
        "{}",
        json!({"drill":"http_coexistence","opensearch":"unmapped_preserved_null_cleared","clickhouse":"disputed_floor_advanced"})
    );
    Ok(())
}

async fn spawn_drill_mock<F>(handler: F) -> Result<(String, tokio::task::JoinHandle<()>)>
where
    F: Fn(&str, &str) -> (u16, String, Vec<(&'static str, String)>) + Send + Sync + 'static,
{
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let h = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let mut buf = vec![0u8; 16_384];
            let Ok(n) = sock.read(&mut buf).await else {
                continue;
            };
            if n == 0 {
                continue;
            }
            let text = buf
                .get(..n)
                .map(|s| String::from_utf8_lossy(s).into_owned())
                .unwrap_or_default();
            let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
            let first_line = head.lines().next().unwrap_or("");
            let (status, resp_body, extra_headers) = handler(first_line, body);
            let reason = match status {
                200 => "OK",
                429 => "Too Many Requests",
                _ => "Error",
            };
            let mut headers = format!(
                "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
                resp_body.len()
            );
            for (k, v) in extra_headers {
                headers.push_str(&format!("{k}: {v}\r\n"));
            }
            headers.push_str("\r\n");
            let _ = sock.write_all(headers.as_bytes()).await;
            let _ = sock.write_all(resp_body.as_bytes()).await;
            let _ = sock.flush().await;
        }
    });
    Ok((format!("http://{addr}"), h))
}

async fn etcd_primary() -> Result<()> {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    // Base64 of "items/8000000000000007" (key 7) and "items/8000000000000009" (key 9)
    // with full PK-bearing JSON values (M9).
    let k7_b64 = "aXRlbXMvODAwMDAwMDAwMDAwMDAwNw==".to_string();
    let v7_b64 = "eyJpZCI6Nywic3RhdHVzIjoib2sifQ==".to_string();
    let k9_b64 = "aXRlbXMvODAwMDAwMDAwMDAwMDAwOQ==".to_string();
    let v9_b64 = "eyJpZCI6OSwic3RhdHVzIjoic2hpcHBlZCJ9".to_string();
    let probe_calls = Arc::new(AtomicUsize::new(0));
    let txn_hits = Arc::new(AtomicUsize::new(0));
    let txn_hits_bg = Arc::clone(&txn_hits);
    let (url, task) = spawn_drill_mock(move |req_line, body| {
        if req_line.contains("/v3/kv/txn") {
            txn_hits_bg.fetch_add(1, Ordering::SeqCst);
            let req_val: Value = serde_json::from_str(body).unwrap_or(Value::Null);
            let mut responses = Vec::new();
            if let Some(ops) = req_val.get("success").and_then(Value::as_array) {
                for op in ops {
                    let req_key = op
                        .pointer("/request_range/key")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let kvs = if req_key == k7_b64 {
                        vec![json!({"key": k7_b64, "value": v7_b64, "mod_revision": "9"})]
                    } else if req_key == k9_b64 {
                        vec![json!({"key": k9_b64, "value": v9_b64, "mod_revision": "9"})]
                    } else {
                        vec![]
                    };
                    let cnt = kvs.len().to_string();
                    responses.push(json!({
                        "response_range": {
                            "header": {"cluster_id": "555", "revision": "9"},
                            "more": false,
                            "count": cnt,
                            "kvs": kvs
                        }
                    }));
                }
            }
            return (
                200,
                json!({
                    "header": {"cluster_id": "555", "revision": "9"},
                    "succeeded": true,
                    "responses": responses
                })
                .to_string(),
                vec![],
            );
        }
        if body.contains("\"limit\":\"1\"") && body.contains("\"keys_only\":true") {
            let n = probe_calls.fetch_add(1, Ordering::SeqCst);
            if n < 3 {
                (
                    200,
                    json!({
                        "header": {"cluster_id": "555", "revision": "9"},
                        "more": false,
                        "count": "1",
                        "kvs": [{"key": k7_b64, "value": v7_b64, "mod_revision": "9"}]
                    })
                    .to_string(),
                    vec![],
                )
            } else {
                // Contradictory empty probe with count > 0 must Hold (M7/M30).
                (
                    200,
                    json!({
                        "header": {"cluster_id": "555", "revision": "9"},
                        "more": false,
                        "count": "1",
                        "kvs": []
                    })
                    .to_string(),
                    vec![],
                )
            }
        } else {
            (
                200,
                json!({
                    "header": {"cluster_id": "555", "revision": "9"},
                    "more": false,
                    "count": "2",
                    "kvs": [
                        {"key": k7_b64, "value": v7_b64, "mod_revision": "9"},
                        {"key": k9_b64, "value": v9_b64, "mod_revision": "9"}
                    ]
                })
                .to_string(),
                vec![],
            )
        }
    })
    .await?;
    let tbl = Table {
        name: "items".into(),
        key: "id".into(),
        key_kind: KeyKind::Int,
        columns: BTreeMap::from([("status".into(), Field::Text)]),
        read_calls_per_second: None,
        bytes_per_second: None,
        routes: vec![],
    };
    let src_cfg = SourceConfig {
        kind: Engine::Etcd,
        url_env: "ETCD_URL".into(),
        allow_replica: false,
        ca_cert: None,
        allow_insecure: false,
    };
    let mut src = zerocdc::http::source(&src_cfg, &tbl, &Hub::default(), &url).await?;
    let sid = src.qualify().await?;
    require(sid.lineage.contains("555"), "etcd cluster_id lineage")?;
    let snap = src.lookup(&[Key::Int(7), Key::Int(9)]).await?;
    require(
        snap.nonempty && snap.rows.len() == 2,
        "etcd multi-key /v3/kv/txn lookup returns both rows",
    )?;
    require(
        txn_hits.load(Ordering::SeqCst) == 1,
        "etcd multi-key lookup must hit /v3/kv/txn",
    )?;
    let bad = src.lookup(&[]).await;
    task.abort();
    require(
        matches!(bad, Err(Error::Hold(_))),
        "etcd contradictory empty probe must Hold",
    )?;
    println!(
        "{}",
        json!({"drill":"etcd_primary","cluster_pinned":true,"txn_multi_key_lookup":true,"contradictory_empty_held":true})
    );
    Ok(())
}

async fn http_primary() -> Result<()> {
    let lookup_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (url, task) = spawn_drill_mock(move |req_line, _body| {
        if req_line.contains("/meta") {
            (
                200,
                json!({
                    "lineage": "api:drill-v2",
                    "key": "id",
                    "snapshot_atomic_lookup": true,
                    "max_page_rows": 16,
                    "columns": {"status": "text"}
                })
                .to_string(),
                vec![],
            )
        } else if req_line.contains("/upper") {
            (
                200,
                json!({"lineage": "api:drill-v2", "upper": 7}).to_string(),
                vec![],
            )
        } else if req_line.contains("/page") {
            (
                200,
                json!({"lineage": "api:drill-v2", "rows": [], "complete": false}).to_string(),
                vec![],
            )
        } else {
            let n = lookup_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n == 0 {
                // Incomplete lookup must Hold (M7/M30).
                (
                    200,
                    json!({
                        "lineage": "api:drill-v2",
                        "rows": [],
                        "nonempty": true,
                        "snapshot_atomic": true,
                        "complete": false
                    })
                    .to_string(),
                    vec![],
                )
            } else if n == 1 {
                // 429 with HTTP-date Retry-After must classify as Unavailable.
                (
                    429,
                    json!({"error": "rate_limited"}).to_string(),
                    vec![("Retry-After", "Wed, 21 Oct 2099 07:28:00 GMT".into())],
                )
            } else {
                (
                    200,
                    json!({
                        "lineage": "api:drill-v2",
                        "rows": [{"id": 7, "status": "ok"}],
                        "nonempty": true,
                        "snapshot_atomic": true,
                        "complete": true
                    })
                    .to_string(),
                    vec![],
                )
            }
        }
    })
    .await?;
    let tbl = Table {
        name: "items".into(),
        key: "id".into(),
        key_kind: KeyKind::Int,
        columns: BTreeMap::from([("status".into(), Field::Text)]),
        read_calls_per_second: None,
        bytes_per_second: None,
        routes: vec![],
    };
    let src_cfg = SourceConfig {
        kind: Engine::Http,
        url_env: "API_URL".into(),
        allow_replica: false,
        ca_cert: None,
        allow_insecure: false,
    };
    let hub = Hub {
        page_rows: 4,
        ..Hub::default()
    };
    let mut src = zerocdc::http::source(&src_cfg, &tbl, &hub, &url).await?;
    let _ = src.qualify().await?;
    let short_page = src.page(None, Some(&Key::Int(7)), 4).await;
    require(
        matches!(short_page, Err(Error::Hold(_))),
        "http incomplete short page must Hold",
    )?;
    let bad_lookup = src.lookup(&[Key::Int(7)]).await;
    require(
        matches!(bad_lookup, Err(Error::Hold(_))),
        "http incomplete lookup must Hold",
    )?;
    let rate_limited = src.lookup(&[Key::Int(7)]).await;
    require(
        matches!(
            rate_limited,
            Err(Error::Unavailable {
                retry_after_ms: Some(_),
                ..
            })
        ),
        "http 429 HTTP-date Retry-After must classify Unavailable with bounded delay",
    )?;
    let ok_snap = src.lookup(&[Key::Int(7)]).await?;
    task.abort();
    require(
        ok_snap.nonempty && ok_snap.rows.contains_key(&Key::Int(7)),
        "http complete snapshot_atomic lookup",
    )?;
    println!(
        "{}",
        json!({"drill":"http_primary","incomplete_lookup_held":true,"http_date_retry_after":true})
    );
    Ok(())
}

pub async fn run(root: &Path, mut pg: Client) -> Result<()> {
    let http = Readers::new()?;
    require(
        http.search().await?.is_empty() && http.warehouse().await?.is_empty(),
        "use fresh HTTP readers",
    )?;
    projection_and_capacity(&root.join("proj"), &pg).await?;
    http_coexistence(&root.join("coexist"), &pg).await?;
    pg_primary(&root.join("pg"), &mut pg, &http).await?;
    replay::pg_apply(&root.join("managed"), &pg).await?;
    mysql_primary(&root.join("mysql"), &pg, &http).await?;
    etcd_primary().await?;
    http_primary().await?;
    warehouse_winner(&root.join("winner"), &pg, &http).await?;
    store_pressure(&root.join("pressure"), &pg).await?;
    local_recovery(&root.join("local"), &pg).await
}
