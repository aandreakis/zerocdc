//! Live Docker adapter suite (`scripts/live.sh adapters`).

use crate::codec::{CompiledTable, Field, Key, KeyKind, Row, Val};
use crate::config::{Deletes, Engine, Hub, Route, Sink, SourceConfig, Table};
use crate::observe::{AuditParams, AuditRouteMeta, HubMeter, audit_table};
use crate::{ApplyOutcome, Change, Error, Result, Scope, http, sql};
use reqwest::Client;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio_postgres::NoTls;

fn env_url(name: &str) -> Result<String> {
    std::env::var(name).map_err(|_| Error::Config(format!("missing env var {name}")))
}

fn unique_suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{nanos}")
}

fn orders_table(route: Route) -> Table {
    Table {
        name: "public.orders".into(),
        key: "id".into(),
        key_kind: KeyKind::Int,
        columns: BTreeMap::from([
            ("amount".into(), Field::Int),
            ("day".into(), Field::Date),
            ("status".into(), Field::Text),
        ]),
        read_calls_per_second: None,
        bytes_per_second: None,
        routes: vec![route],
    }
}

fn make_route(id: &str, sink: Sink, url_env: &str, target: &str, deletes: Deletes) -> Route {
    Route {
        id: id.into(),
        sink,
        url_env: url_env.into(),
        target: target.into(),
        deletes,
        removal_limit: (deletes == Deletes::Mirror).then_some(100),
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
    }
}

fn sample_order_change(id: i64, ord: i64, amount: i64, status: Option<&str>) -> Change {
    Change {
        key: Key::Int(id),
        ord,
        row: Some(Row {
            key: Key::Int(id),
            vals: vec![
                Val::Int(amount),
                Val::Date(20_575),
                status.map_or(Val::Null, |s| Val::Text(s.to_owned())),
            ],
        }),
    }
}

async fn pg_connect(url: &str) -> Result<tokio_postgres::Client> {
    let (client, conn) =
        tokio_postgres::connect(url, NoTls)
            .await
            .map_err(|e| Error::Unavailable {
                msg: e.to_string(),
                retry_after_ms: None,
            })?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(client)
}

#[tokio::test]
#[ignore = "requires live PostgreSQL Docker stack"]
async fn pg_source_target_and_audit() -> Result<()> {
    let src_url = env_url("SOURCE_URL")?;
    let dst_url = env_url("PG_TARGET_URL")?;
    let target_route = make_route(
        "la_target",
        Sink::Postgres,
        "PG_TARGET_URL",
        "replica.orders",
        Deletes::Preserve,
    );
    let mirror_route = make_route(
        "la_mirror",
        Sink::Postgres,
        "PG_TARGET_URL",
        "replica.reporting",
        Deletes::Mirror,
    );
    let tbl = orders_table(mirror_route.clone());
    let src_cfg = SourceConfig {
        kind: Engine::Postgres,
        url_env: "SOURCE_URL".into(),
        allow_replica: false,
        ca_cert: None,
        allow_insecure: false,
    };

    let mut src = sql::source(&src_cfg, &tbl, &Hub::default(), &src_url).await?;
    let sid = src.qualify().await?;
    assert!(!sid.lineage.is_empty());
    assert_eq!(src.upper(None, None).await?, Some(Key::Int(42)));
    let p1 = src.page(None, None, 2).await?;
    assert_eq!(p1.len(), 2);
    let p2 = src.page(p1.last().map(|r| &r.key), None, 2).await?;
    assert_eq!(p2.len(), 1);
    let snap = src.lookup(&[Key::Int(7), Key::Int(9999)]).await?;
    assert!(snap.nonempty);
    assert!(snap.rows.contains_key(&Key::Int(7)));
    assert!(!snap.rows.contains_key(&Key::Int(9999)));

    // Apply + BeforeEffect check on invalid key kind + Target::lookup + zero-write audit.
    let mut shared = sql::target(&target_route, &tbl, &dst_url).await?;
    let _target_tid = shared.qualify().await?;
    let bad_kind = Change {
        key: Key::Text("wrong".into()),
        ord: 1,
        row: None,
    };
    let err = shared.apply(&[bad_kind], false).await;
    assert!(err.as_ref().is_err_and(Error::is_before_effect));
    let ch = sample_order_change(7, 1, 1550, Some("pending"));
    assert_eq!(
        shared.apply(std::slice::from_ref(&ch), true).await?,
        ApplyOutcome::Confirmed
    );
    let pg_rows = shared.lookup(&[Key::Int(7), Key::Int(9999)]).await?;
    assert_eq!(pg_rows.len(), 1);
    assert_eq!(pg_rows.get(&Key::Int(7)), ch.row.as_ref());
    assert!(shared.lookup(&[]).await?.is_empty());

    // Zero-write audit detects missing key (-2, 42) and matched key (7) without modifying target.
    let mut audit_targets = BTreeMap::from([(
        "la_target".to_owned(),
        sql::target(&target_route, &tbl, &dst_url).await?,
    )]);
    let ct_target = CompiledTable::compile(
        1,
        &orders_table(target_route.clone()),
        &BTreeMap::from([("la_target".into(), 1)]),
    )?;
    let meter = Arc::new(Mutex::new(HubMeter::new(&Hub::default())));
    let report = audit_table(AuditParams {
        table_cfg: &orders_table(target_route.clone()),
        compiled_routes: &ct_target.routes,
        route_meta: &BTreeMap::from([("la_target".into(), AuditRouteMeta::default())]),
        source: src.as_mut(),
        targets: &mut audit_targets,
        meter: &meter,
        page_rows: 10,
        scope: &Scope::all(),
        exact_keys: Some(&[Key::Int(7), Key::Int(42)]),
        baseline_store: None,
        offline_state_dir: None,
    })
    .await?;
    let rr = report
        .routes
        .first()
        .ok_or_else(|| Error::Store("missing audit route".into()))?;
    assert_eq!((rr.matched, rr.missing_at_sink), (1, 1));
    assert!(shared.lookup(&[Key::Int(42)]).await?.is_empty());

    // Compare-before-write Refresh skips already-matching key 7 and writes only drifted key 42.
    let tmp_pg = tempfile::tempdir()?;
    let cfg_pg = crate::Config {
        hub: Hub {
            state_dir: tmp_pg.path().join("state"),
            page_rows: 10,
            ..Hub::default()
        },
        source: src_cfg.clone(),
        tables: vec![orders_table(target_route.clone())],
    };
    let mut store_pg = crate::store::Store::open(&cfg_pg, true)?;
    let enroll_pg = crate::store::ops::enroll_or_reconcile_config(
        &mut store_pg,
        &cfg_pg,
        &BTreeMap::from([("public.orders".into(), sid.lineage.clone())]),
        &BTreeMap::new(),
        &BTreeMap::from([("la_target".into(), _target_tid.lineage.clone())]),
    )?;
    let pg_tid = *enroll_pg
        .table_ids
        .get("public.orders")
        .ok_or_else(|| Error::Store("missing tid".into()))?;
    let pg_ct = CompiledTable::compile(
        pg_tid,
        &orders_table(target_route.clone()),
        &enroll_pg.route_ids,
    )?;
    let pg_cr = pg_ct
        .routes
        .first()
        .ok_or_else(|| Error::Store("missing route".into()))?;
    let pg_obs = BTreeMap::from([
        (Key::Int(7), ch.row.as_ref().map(|r| r.vals.clone())),
        (
            Key::Int(42),
            Some(vec![Val::Int(900), Val::Date(20_575), Val::Null]),
        ),
    ]);
    let pg_sink_map = shared.lookup(&[Key::Int(7), Key::Int(42)]).await?;
    let pg_sum = crate::store::ops::admit_forced_page_ext(
        &mut store_pg,
        crate::store::ops::ForcedPage {
            table_id: pg_ct.table_id,
            table_gen: Some(pg_ct.table_gen),
            key_kind: pg_ct.key_kind,
            snapshot_atomic_lookup: true,
            route: pg_cr,
            observations: &pg_obs,
            quarantined: &[],
            sink_rows: Some(&pg_sink_map),
            pre_lookup_issued: None,
            pre_lookup_busy: &std::collections::BTreeSet::new(),
        },
    )?;
    assert_eq!(
        pg_sum.enqueued, 1,
        "compare-before-write Refresh must skip matching key 7"
    );

    // Unified mirror apply: idempotent repeat and clean removal.
    let mut mirror_target = sql::target(&mirror_route, &tbl, &dst_url).await?;
    let _mirror_tid = mirror_target.qualify().await?;
    assert_eq!(
        mirror_target.apply(std::slice::from_ref(&ch), true).await?,
        ApplyOutcome::Confirmed
    );
    assert_eq!(
        mirror_target
            .apply(std::slice::from_ref(&ch), false)
            .await?,
        ApplyOutcome::Confirmed
    );
    let ch2 = sample_order_change(42, 2, 900, None);
    assert_eq!(
        mirror_target.apply(&[ch2], false).await?,
        ApplyOutcome::Confirmed
    );

    // Clean up test rows in replica tables.
    let dst_pg = pg_connect(&dst_url).await?;
    dst_pg
        .execute("DELETE FROM replica.orders WHERE id = 7", &[])
        .await
        .map_err(|e| Error::Store(e.to_string()))?;
    dst_pg
        .execute("DELETE FROM replica.reporting WHERE id IN (7, 42)", &[])
        .await
        .map_err(|e| Error::Store(e.to_string()))?;

    // Optional extended matrix when DEMO_ADMIN is provided: Int/Uuid/Text keys, all 8 Val types,
    // and pg_control_system() fallback on a restricted role.
    if let Ok(admin_url) = std::env::var("DEMO_ADMIN") {
        pg_extended_types_and_fallback(&admin_url).await?;
    }
    Ok(())
}

async fn pg_extended_types_and_fallback(admin_url: &str) -> Result<()> {
    let admin = pg_connect(admin_url).await?;
    let sfx = unique_suffix();
    let schema = format!("zcdc_la_{sfx}");
    let role = format!("zcdc_ro_{sfx}");
    let setup = format!(
        "CREATE SCHEMA {schema};
         CREATE ROLE {role} LOGIN PASSWORD 'demo';
         ALTER ROLE {role} SET default_transaction_read_only = on;
         CREATE TABLE {schema}.all_types (
             id UUID PRIMARY KEY,
             v_int BIGINT,
             v_text TEXT,
             v_bool BOOLEAN,
             v_date DATE,
             v_ts TIMESTAMPTZ,
             v_uuid UUID,
             v_dec NUMERIC(18, 4),
             v_json JSONB
         );
         CREATE TABLE {schema}.txt_keys (
             id TEXT COLLATE \"C\" PRIMARY KEY,
             label TEXT
         );
         CREATE TABLE {schema}.txt_keys_bad (
             id TEXT COLLATE \"en_US.utf8\" PRIMARY KEY,
             label TEXT
         );
         INSERT INTO {schema}.all_types VALUES (
             '00000000-0000-0000-0000-000000000001',
             42, 'ok', true, DATE '2026-05-02', TIMESTAMPTZ '2026-05-02 12:34:56+00',
             '11111111-2222-3333-4444-555555555555', 12.3400, '{{\"a\":1}}'
         );
         INSERT INTO {schema}.txt_keys VALUES ('alpha', 'one'), ('beta', 'two');
         GRANT USAGE ON SCHEMA {schema} TO {role};
         GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO {role};
         REVOKE EXECUTE ON FUNCTION pg_catalog.pg_control_system() FROM PUBLIC, {role};"
    );
    let res: Result<()> = async {
        admin
            .batch_execute(&setup)
            .await
            .map_err(|e| Error::Store(e.to_string()))?;
        let parsed = url::Url::parse(admin_url).map_err(|e| Error::Config(e.to_string()))?;
        let mut ro_url = parsed;
        let _ = ro_url.set_username(&role);
        let _ = ro_url.set_password(Some("demo"));
        let all_tbl = Table {
            name: format!("{schema}.all_types"),
            key: "id".into(),
            key_kind: KeyKind::Uuid,
            columns: BTreeMap::from([
                ("v_bool".into(), Field::Bool),
                ("v_date".into(), Field::Date),
                ("v_dec".into(), Field::Decimal),
                ("v_int".into(), Field::Int),
                ("v_json".into(), Field::Json),
                ("v_text".into(), Field::Text),
                ("v_ts".into(), Field::Timestamp),
                ("v_uuid".into(), Field::Uuid),
            ]),
            read_calls_per_second: None,
            bytes_per_second: None,
            routes: vec![],
        };
        let src_cfg = SourceConfig {
            kind: Engine::Postgres,
            url_env: "SOURCE_URL".into(),
            allow_replica: false,
            ca_cert: None,
            allow_insecure: false,
        };
        let mut uuid_src =
            sql::source(&src_cfg, &all_tbl, &Hub::default(), ro_url.as_str()).await?;
        let id = uuid_src.qualify().await?;
        assert!(id.lineage.starts_with("pg"));
        let rows = uuid_src.page(None, None, 10).await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows.first().map(|r| r.vals.len()), Some(8));

        let txt_tbl = Table {
            name: format!("{schema}.txt_keys"),
            key: "id".into(),
            key_kind: KeyKind::Text,
            columns: BTreeMap::from([("label".into(), Field::Text)]),
            read_calls_per_second: None,
            bytes_per_second: None,
            routes: vec![],
        };
        let mut txt_src = sql::source(&src_cfg, &txt_tbl, &Hub::default(), ro_url.as_str()).await?;
        let trows = txt_src
            .page(Some(&Key::Text("alpha".into())), None, 10)
            .await?;
        assert_eq!(
            trows.first().map(|r| &r.key),
            Some(&Key::Text("beta".into()))
        );

        let bad_txt_tbl = Table {
            name: format!("{schema}.txt_keys_bad"),
            key: "id".into(),
            key_kind: KeyKind::Text,
            columns: BTreeMap::from([("label".into(), Field::Text)]),
            read_calls_per_second: None,
            bytes_per_second: None,
            routes: vec![],
        };
        let mut bad_txt_src =
            sql::source(&src_cfg, &bad_txt_tbl, &Hub::default(), ro_url.as_str()).await?;
        let bad_res = bad_txt_src.qualify().await;
        assert!(
            matches!(bad_res, Err(Error::Hold(_))),
            "non-binary linguistic Text collation must be rejected: {bad_res:?}"
        );
        Ok(())
    }
    .await;
    let cleanup = format!("DROP SCHEMA IF EXISTS {schema} CASCADE; DROP ROLE IF EXISTS {role};");
    let _ = admin.batch_execute(&cleanup).await;
    res
}

#[tokio::test]
#[ignore = "requires live MySQL Docker stack"]
async fn mysql_innodb_source() -> Result<()> {
    let url = env_url("MYSQL_URL")?;
    let route = make_route(
        "my",
        Sink::Postgres,
        "PG_TARGET_URL",
        "replica.orders",
        Deletes::Preserve,
    );
    let mut tbl = orders_table(route);
    tbl.name = "demo.orders".into();
    let cfg = SourceConfig {
        kind: Engine::Mysql,
        url_env: "MYSQL_URL".into(),
        allow_replica: false,
        ca_cert: None,
        allow_insecure: false,
    };
    let mut src = sql::source(&cfg, &tbl, &Hub::default(), &url).await?;
    let id = src.qualify().await?;
    assert!(!id.lineage.is_empty());
    assert_eq!(src.upper(None, None).await?, Some(Key::Int(42)));
    let page = src.page(None, None, 2).await?;
    assert_eq!(page.len(), 2);
    let rest = src.page(page.last().map(|r| &r.key), None, 2).await?;
    assert_eq!(rest.len(), 1);
    let snap = src.lookup(&[Key::Int(-2), Key::Int(12345)]).await?;
    assert!(snap.nonempty);
    assert!(snap.rows.contains_key(&Key::Int(-2)));
    let _ = src.table_stats().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires live OpenSearch Docker stack"]
async fn opensearch_follow_refresh_and_quarantine() -> Result<()> {
    let url = env_url("SEARCH_URL")?;
    let index = format!("orders-v2-{}", unique_suffix());
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()
        .map_err(|e| Error::Store(e.to_string()))?;
    let idx_url = format!("{url}/{index}");
    client
        .put(&idx_url)
        .json(&json!({
            "settings": {"number_of_shards": 2, "number_of_replicas": 0},
            "mappings": {"properties": {
                "id": {"type": "long", "coerce": false},
                "amount": {"type": "long", "coerce": false},
                "day": {"type": "date", "format": "strict_date"},
                "status": {"type": "keyword"}
            }}
        }))
        .send()
        .await
        .map_err(|e| Error::Unavailable {
            msg: e.to_string(),
            retry_after_ms: None,
        })?
        .error_for_status()
        .map_err(|e| Error::Hold(e.to_string()))?;

    let res: Result<()> = async {
        let route = make_route(
            "os_live",
            Sink::Opensearch,
            "SEARCH_URL",
            &index,
            Deletes::Preserve,
        );
        let tbl = orders_table(route.clone());
        let mut target = http::target(&route, &tbl, &url).await?;
        let _ = target.qualify().await?;

        // 1-call Follow apply (no refresh=wait_for, no _mget).
        let follow_ch = sample_order_change(7, 1, 100, Some("follow"));
        assert_eq!(
            target
                .apply(std::slice::from_ref(&follow_ch), false)
                .await?,
            ApplyOutcome::Confirmed
        );
        // 2-call Refresh apply (with refresh=wait_for + _mget).
        let refresh_ch = sample_order_change(42, 2, 200, None);
        assert_eq!(
            target
                .apply(std::slice::from_ref(&refresh_ch), true)
                .await?,
            ApplyOutcome::Confirmed
        );

        // Missing field != explicit null: inject doc 99 omitting "status" and assert Disputed on Refresh readback?
        // Actually Refresh writes first; verify oversized keyword quarantines cleanly without holding healthy doc.
        let huge = "k".repeat(40_000);
        let bad_ch = sample_order_change(88, 3, 1, Some(&huge));
        let ok_ch = sample_order_change(89, 4, 2, Some("fine"));
        match target.apply(&[bad_ch, ok_ch], true).await? {
            ApplyOutcome::PartialQuarantined { quarantined } => {
                assert_eq!(quarantined.first().map(|(k, _)| k), Some(&Key::Int(88)));
            }
            other => {
                return Err(Error::Hold(format!(
                    "expected PartialQuarantined, got {other:?}"
                )));
            }
        }
        let keys = target.keys(None, None, 10, true).await?;
        assert!(keys.contains(&Key::Int(42)));
        assert!(keys.contains(&Key::Int(89)));
        assert!(!keys.contains(&Key::Int(88)));

        // Target::lookup via _mget decodes found docs strictly and omits missing docs.
        let os_lookup = target.lookup(&[Key::Int(42), Key::Int(88)]).await?;
        assert_eq!(os_lookup.len(), 1);
        assert_eq!(os_lookup.get(&Key::Int(42)), refresh_ch.row.as_ref());
        assert!(target.lookup(&[]).await?.is_empty());

        // Compare-before-write Refresh skips matching doc 42 and writes only missing doc 88.
        let os_tmp = tempfile::tempdir()?;
        let os_cfg = crate::Config {
            hub: Hub {
                state_dir: os_tmp.path().join("state"),
                page_rows: 10,
                ..Hub::default()
            },
            source: SourceConfig {
                kind: Engine::Postgres,
                url_env: "SOURCE_URL".into(),
                allow_replica: false,
                ca_cert: None,
                allow_insecure: false,
            },
            tables: vec![tbl.clone()],
        };
        let mut os_store = crate::store::Store::open(&os_cfg, true)?;
        let os_en = crate::store::ops::enroll_or_reconcile_config(
            &mut os_store,
            &os_cfg,
            &BTreeMap::from([("public.orders".into(), "src:os".into())]),
            &BTreeMap::new(),
            &BTreeMap::from([("os_live".into(), "os:live".into())]),
        )?;
        let os_tid = *os_en
            .table_ids
            .get("public.orders")
            .ok_or_else(|| Error::Store("missing tid".into()))?;
        let os_ct = CompiledTable::compile(os_tid, &tbl, &os_en.route_ids)?;
        let os_cr = os_ct
            .routes
            .first()
            .ok_or_else(|| Error::Store("missing route".into()))?;
        let os_obs = BTreeMap::from([
            (
                Key::Int(42),
                refresh_ch.row.as_ref().map(|r| r.vals.clone()),
            ),
            (
                Key::Int(88),
                Some(vec![
                    Val::Int(1),
                    Val::Date(20_575),
                    Val::Text("fixed".into()),
                ]),
            ),
        ]);
        let os_sum = crate::store::ops::admit_forced_page_ext(
            &mut os_store,
            crate::store::ops::ForcedPage {
                table_id: os_ct.table_id,
                table_gen: Some(os_ct.table_gen),
                key_kind: os_ct.key_kind,
                snapshot_atomic_lookup: true,
                route: os_cr,
                observations: &os_obs,
                quarantined: &[],
                sink_rows: Some(&os_lookup),
                pre_lookup_issued: None,
                pre_lookup_busy: &std::collections::BTreeSet::new(),
            },
        )?;
        assert_eq!(
            os_sum.enqueued, 1,
            "OpenSearch compare-before-write Refresh must skip matching key 42"
        );

        // Zero-write audit against live PostgreSQL source detects drift on OpenSearch.
        if let Ok(src_url) = std::env::var("SOURCE_URL") {
            let mut pg_src = sql::source(
                &SourceConfig {
                    kind: Engine::Postgres,
                    url_env: "SOURCE_URL".into(),
                    allow_replica: false,
                    ca_cert: None,
                    allow_insecure: false,
                },
                &tbl,
                &Hub::default(),
                &src_url,
            )
            .await?;
            let mut os_targets = BTreeMap::from([(
                "os_live".to_owned(),
                http::target(&route, &tbl, &url).await?,
            )]);
            let meter = Arc::new(Mutex::new(HubMeter::new(&Hub::default())));
            let audit = audit_table(AuditParams {
                table_cfg: &tbl,
                compiled_routes: &os_ct.routes,
                route_meta: &BTreeMap::from([("os_live".into(), AuditRouteMeta::default())]),
                source: pg_src.as_mut(),
                targets: &mut os_targets,
                meter: &meter,
                page_rows: 10,
                scope: &Scope::all(),
                exact_keys: Some(&[Key::Int(42), Key::Int(7)]),
                baseline_store: None,
                offline_state_dir: None,
            })
            .await?;
            let rr = audit
                .routes
                .first()
                .ok_or_else(|| Error::Store("missing audit route".into()))?;
            assert_eq!(rr.checked, 2);
            assert_eq!(rr.mismatched, 2);
        }

        // Direct missing-field doc vs explicit null check via _source verification on exact target.
        client
            .put(format!("{idx_url}/_doc/100?refresh=true"))
            .json(&json!({"id": 100, "amount": 5, "day": "2026-05-02"}))
            .send()
            .await
            .map_err(|e| Error::Unavailable {
                msg: e.to_string(),
                retry_after_ms: None,
            })?
            .error_for_status()
            .map_err(|e| Error::Hold(e.to_string()))?;
        let verify_doc: Value = client
            .get(format!("{idx_url}/_doc/100"))
            .send()
            .await
            .map_err(|e| Error::Unavailable {
                msg: e.to_string(),
                retry_after_ms: None,
            })?
            .json()
            .await
            .map_err(|e| Error::Store(e.to_string()))?;
        assert!(
            verify_doc
                .pointer("/_source")
                .and_then(Value::as_object)
                .is_some_and(|obj| !obj.contains_key("status"))
        );
        // Apply explicit null via Refresh readback and confirm _source now has "status": null.
        let null_ch = sample_order_change(100, 5, 5, None);
        assert_eq!(
            target.apply(&[null_ch], true).await?,
            ApplyOutcome::Confirmed
        );
        let after_doc: Value = client
            .get(format!("{idx_url}/_doc/100"))
            .send()
            .await
            .map_err(|e| Error::Unavailable {
                msg: e.to_string(),
                retry_after_ms: None,
            })?
            .json()
            .await
            .map_err(|e| Error::Store(e.to_string()))?;
        assert_eq!(after_doc.pointer("/_source/status"), Some(&Value::Null));
        Ok(())
    }
    .await;

    let _ = client.delete(&idx_url).send().await;
    res
}

#[tokio::test]
#[ignore = "requires live ClickHouse Docker stack"]
async fn clickhouse_mergetree_disputed_and_date_quarantine() -> Result<()> {
    let url = env_url("WAREHOUSE_URL")?;
    let sfx = unique_suffix();
    let base = format!("demo.la_orders_{sfx}");
    let view = format!("{base}_current");
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()
        .map_err(|e| Error::Store(e.to_string()))?;
    let ch = |q: String| {
        client
            .post(&url)
            .query(&[("wait_end_of_query", "1"), ("use_query_cache", "0")])
            .body(q)
    };
    ch(format!(
        "CREATE TABLE {base} (
            id Int64, amount Nullable(Int64), day Nullable(Date32), status Nullable(String),
            version Int64, deleted Bool, CONSTRAINT positive_version CHECK version > 0
         ) ENGINE = MergeTree ORDER BY (id, version)"
    ))
    .send()
    .await
    .map_err(|e| Error::Unavailable {
        msg: e.to_string(),
        retry_after_ms: None,
    })?
    .error_for_status()
    .map_err(|e| Error::Hold(e.to_string()))?;
    ch(format!(
        "CREATE VIEW {view} AS
         SELECT id, winner.1 AS amount, winner.2 AS day, winner.3 AS status, latest AS version
         FROM (
             SELECT id, argMax(tuple(amount, day, status, deleted), version) AS winner,
                    max(version) AS latest
             FROM {base} GROUP BY id
             HAVING throwIf(uniqExact(tuple(version, amount, day, status, deleted)) != uniqExact(version)) = 0
         ) WHERE NOT winner.4"
    ))
    .send()
    .await
    .map_err(|e| Error::Unavailable {
        msg: e.to_string(),
        retry_after_ms: None,
    })?
    .error_for_status()
    .map_err(|e| Error::Hold(e.to_string()))?;

    let res: Result<()> = async {
        let route = make_route(
            "ch_live",
            Sink::Clickhouse,
            "WAREHOUSE_URL",
            &base,
            Deletes::Preserve,
        );
        let tbl = orders_table(route.clone());
        let mut target = http::target(&route, &tbl, &url).await?;
        let _ = target.qualify().await?;
        let ch1 = sample_order_change(7, 1, 100, Some("ok"));
        assert_eq!(target.apply(&[ch1], true).await?, ApplyOutcome::Confirmed);

        // External higher version causes Disputed with observed_high.
        ch(format!(
            "INSERT INTO {base} VALUES (7, 999, '2026-05-02', 'ext', 50, false)"
        ))
        .send()
        .await
        .map_err(|e| Error::Unavailable {
            msg: e.to_string(),
            retry_after_ms: None,
        })?
        .error_for_status()
        .map_err(|e| Error::Hold(e.to_string()))?;
        let lower = sample_order_change(7, 2, 101, Some("stale"));
        match target.apply(&[lower], true).await? {
            ApplyOutcome::Disputed {
                keys,
                observed_high,
            } => {
                assert_eq!(keys, vec![Key::Int(7)]);
                assert_eq!(observed_high, Some(50));
            }
            other => return Err(Error::Hold(format!("expected Disputed, got {other:?}"))),
        }

        // Out-of-range Date32 quarantines cleanly.
        let bad_date = Change {
            key: Key::Int(9),
            ord: 51,
            row: Some(Row {
                key: Key::Int(9),
                vals: vec![Val::Int(1), Val::Date(-30_000), Val::Text("old".into())],
            }),
        };
        let good = sample_order_change(10, 52, 2, Some("new"));
        match target.apply(&[bad_date, good.clone()], true).await? {
            ApplyOutcome::PartialQuarantined { quarantined } => {
                assert_eq!(quarantined.first().map(|(k, _)| k), Some(&Key::Int(9)));
            }
            other => {
                return Err(Error::Hold(format!(
                    "expected PartialQuarantined, got {other:?}"
                )));
            }
        }
        let keys = target.keys(None, None, 10, true).await?;
        assert!(keys.contains(&Key::Int(10)));

        // Target::lookup via FORMAT JSONEachRow on <base>_current decodes strictly.
        let ch_lookup = target.lookup(&[Key::Int(10), Key::Int(999)]).await?;
        assert_eq!(ch_lookup.len(), 1);
        assert_eq!(ch_lookup.get(&Key::Int(10)), good.row.as_ref());
        assert!(target.lookup(&[]).await?.is_empty());

        // Compare-before-write Refresh skips matching row 10 and writes only drifted row 7.
        let ch_tmp = tempfile::tempdir()?;
        let ch_cfg = crate::Config {
            hub: Hub {
                state_dir: ch_tmp.path().join("state"),
                page_rows: 10,
                ..Hub::default()
            },
            source: SourceConfig {
                kind: Engine::Postgres,
                url_env: "SOURCE_URL".into(),
                allow_replica: false,
                ca_cert: None,
                allow_insecure: false,
            },
            tables: vec![tbl.clone()],
        };
        let mut ch_store = crate::store::Store::open(&ch_cfg, true)?;
        let ch_en = crate::store::ops::enroll_or_reconcile_config(
            &mut ch_store,
            &ch_cfg,
            &BTreeMap::from([("public.orders".into(), "src:ch".into())]),
            &BTreeMap::new(),
            &BTreeMap::from([("ch_live".into(), "ch:live".into())]),
        )?;
        let ch_tid = *ch_en
            .table_ids
            .get("public.orders")
            .ok_or_else(|| Error::Store("missing tid".into()))?;
        let ch_ct = CompiledTable::compile(ch_tid, &tbl, &ch_en.route_ids)?;
        let ch_cr = ch_ct
            .routes
            .first()
            .ok_or_else(|| Error::Store("missing route".into()))?;
        let ch_obs = BTreeMap::from([
            (Key::Int(10), good.row.as_ref().map(|r| r.vals.clone())),
            (
                Key::Int(7),
                Some(vec![
                    Val::Int(100),
                    Val::Date(20_575),
                    Val::Text("ok".into()),
                ]),
            ),
        ]);
        let ch_sink_map = target.lookup(&[Key::Int(10), Key::Int(7)]).await?;
        let ch_sum = crate::store::ops::admit_forced_page_ext(
            &mut ch_store,
            crate::store::ops::ForcedPage {
                table_id: ch_ct.table_id,
                table_gen: Some(ch_ct.table_gen),
                key_kind: ch_ct.key_kind,
                snapshot_atomic_lookup: true,
                route: ch_cr,
                observations: &ch_obs,
                quarantined: &[],
                sink_rows: Some(&ch_sink_map),
                pre_lookup_issued: None,
                pre_lookup_busy: &std::collections::BTreeSet::new(),
            },
        )?;
        assert_eq!(
            ch_sum.enqueued, 1,
            "ClickHouse compare-before-write Refresh must skip matching key 10"
        );

        // Zero-write audit against live PostgreSQL source detects drift on ClickHouse.
        if let Ok(src_url) = std::env::var("SOURCE_URL") {
            let mut pg_src = sql::source(
                &SourceConfig {
                    kind: Engine::Postgres,
                    url_env: "SOURCE_URL".into(),
                    allow_replica: false,
                    ca_cert: None,
                    allow_insecure: false,
                },
                &tbl,
                &Hub::default(),
                &src_url,
            )
            .await?;
            let mut ch_targets = BTreeMap::from([(
                "ch_live".to_owned(),
                http::target(&route, &tbl, &url).await?,
            )]);
            let meter = Arc::new(Mutex::new(HubMeter::new(&Hub::default())));
            let audit = audit_table(AuditParams {
                table_cfg: &tbl,
                compiled_routes: &ch_ct.routes,
                route_meta: &BTreeMap::from([("ch_live".into(), AuditRouteMeta::default())]),
                source: pg_src.as_mut(),
                targets: &mut ch_targets,
                meter: &meter,
                page_rows: 10,
                scope: &Scope::all(),
                exact_keys: Some(&[Key::Int(7), Key::Int(42)]),
                baseline_store: None,
                offline_state_dir: None,
            })
            .await?;
            let rr = audit
                .routes
                .first()
                .ok_or_else(|| Error::Store("missing audit route".into()))?;
            assert_eq!(rr.checked, 2);
            assert_eq!(rr.mismatched, 1);
            assert_eq!(rr.missing_at_sink, 1);
        }
        Ok(())
    }
    .await;

    let _ = ch(format!("DROP VIEW IF EXISTS {view}")).send().await;
    let _ = ch(format!("DROP TABLE IF EXISTS {base}")).send().await;
    res
}

#[cfg(feature = "extra-sources")]
#[tokio::test]
#[ignore = "binds loopback mock HTTP server"]
async fn etcd_and_http_api_local_mock_servers() -> Result<()> {
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    async fn spawn_mock<F>(handler: F) -> Result<(String, tokio::task::JoinHandle<()>)>
    where
        F: Fn(&str, &str) -> String + Send + Sync + 'static,
    {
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
                let resp_body = handler(first_line, body);
                let frame = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    resp_body.len(),
                    resp_body
                );
                let _ = sock.write_all(frame.as_bytes()).await;
                let _ = sock.flush().await;
            }
        });
        Ok((format!("http://{addr}"), h))
    }

    // 1. etcd mock: qualify probe returns healthy row; empty lookup probe returns more=true -> Hold.
    let key_b64 = STANDARD.encode(format!("items/{:016x}", (7i64 as u64) ^ (1u64 << 63)));
    let val_b64 = STANDARD.encode(r#"{"status":"ok"}"#);
    let probe_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (etcd_url, etcd_task) = spawn_mock(move |_req, body| {
        if body.contains("\"limit\":\"1\"") && body.contains("\"keys_only\":true") {
            let call = probe_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if call < 2 {
                json!({
                    "header": {"cluster_id": "123", "revision": "5"},
                    "more": false,
                    "kvs": [{"key": key_b64, "value": val_b64, "mod_revision": "5"}]
                })
                .to_string()
            } else {
                json!({"header": {"cluster_id": "123", "revision": "5"}, "more": true, "kvs": []})
                    .to_string()
            }
        } else {
            json!({
                "header": {"cluster_id": "123", "revision": "5"},
                "more": false,
                "kvs": [{"key": key_b64, "value": val_b64, "mod_revision": "5"}]
            })
            .to_string()
        }
    })
    .await?;
    let etcd_tbl = Table {
        name: "items".into(),
        key: "id".into(),
        key_kind: KeyKind::Int,
        columns: BTreeMap::from([("status".into(), Field::Text)]),
        read_calls_per_second: None,
        bytes_per_second: None,
        routes: vec![],
    };
    let etcd_cfg = SourceConfig {
        kind: Engine::Etcd,
        url_env: "ETCD_URL".into(),
        allow_replica: false,
        ca_cert: None,
        allow_insecure: false,
    };
    let mut etcd_src = http::source(&etcd_cfg, &etcd_tbl, &Hub::default(), &etcd_url).await?;
    let etcd_id = etcd_src.qualify().await?;
    assert!(etcd_id.lineage.contains("123"));
    let bad_probe = etcd_src.lookup(&[]).await;
    assert!(matches!(bad_probe, Err(Error::Hold(_))));
    etcd_task.abort();

    // 2. HTTP API mock: short page with complete=false MUST Hold; /lookup requires snapshot_atomic.
    let (api_url, api_task) = spawn_mock(|req_line, _body| {
        if req_line.contains("/meta") {
            json!({
                "lineage": "api:v1",
                "key": "id",
                "snapshot_atomic_lookup": true,
                "max_page_rows": 16,
                "columns": {"status": "text"}
            })
            .to_string()
        } else if req_line.contains("/upper") {
            json!({"lineage": "api:v1", "upper": 7}).to_string()
        } else if req_line.contains("/page") {
            json!({"lineage": "api:v1", "rows": [], "complete": false}).to_string()
        } else {
            json!({"lineage": "api:v1", "rows": [{"id": 7, "status": "ok"}], "nonempty": true, "snapshot_atomic": true, "complete": true})
                .to_string()
        }
    })
    .await?;
    let api_cfg = SourceConfig {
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
    let mut api_src = http::source(&api_cfg, &etcd_tbl, &hub, &api_url).await?;
    let _ = api_src.qualify().await?;
    let short_page = api_src.page(None, Some(&Key::Int(7)), 4).await;
    assert!(matches!(short_page, Err(Error::Hold(_))));
    let snap = api_src.lookup(&[Key::Int(7)]).await?;
    assert!(snap.nonempty);
    assert!(snap.rows.contains_key(&Key::Int(7)));
    api_task.abort();
    Ok(())
}
