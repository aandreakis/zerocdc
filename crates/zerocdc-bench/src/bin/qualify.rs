//! Source adapter drills. Only the independent fixture writer mutates data.
#![forbid(unsafe_code)]

use mysql_async::{Conn, OptsBuilder, prelude::Queryable};
use std::{env, time::Duration};
use tokio_postgres::{Client, NoTls};
use zerocdc::codec::{Key, KeyKind, Row, Val};
use zerocdc::{
    Change, Deletes, Engine, Error, Field, Hub, Route, Sink, Source, SourceConfig, Table, sql,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const LOW: i64 = i64::MIN;
const HIGH: i64 = i64::MAX;

enum Writer {
    Pg(Client),
    My(Conn),
}

impl Writer {
    async fn open(kind: Engine, port: u16) -> Result<Self> {
        match kind {
            Engine::Postgres => {
                let (client, task) = tokio_postgres::Config::new()
                    .host("127.0.0.1")
                    .port(port)
                    .dbname("demo")
                    .user("postgres")
                    .password("demo")
                    .connect(NoTls)
                    .await?;
                tokio::spawn(task);
                Ok(Self::Pg(client))
            }
            Engine::Mysql => {
                let opts = OptsBuilder::default()
                    .ip_or_hostname("127.0.0.1")
                    .tcp_port(port)
                    .prefer_socket(false)
                    .db_name(Some("demo"))
                    .user(Some("root"))
                    .pass(Some("demo"));
                Ok(Self::My(Conn::new(opts).await?))
            }
            Engine::Etcd | Engine::Http => {
                Err("SQL qualification supports PostgreSQL and MySQL only".into())
            }
        }
    }

    async fn exec(&mut self, stmt: &'static str) -> Result<()> {
        match self {
            Self::Pg(pg) => pg.batch_execute(stmt).await?,
            Self::My(my) => my.query_drop(stmt).await?,
        }
        Ok(())
    }
}

fn row(key: i64, status: Option<&str>, amount: i64) -> Row {
    // Sorted column order: amount, status.
    Row {
        key: Key::Int(key),
        vals: vec![
            Val::Int(amount),
            status.map_or(Val::Null, |s| Val::Text(s.to_owned())),
        ],
    }
}

async fn check(reader: &mut dyn Source, status: &str) -> Result<()> {
    let expected = [
        row(LOW, Some("low"), HIGH),
        row(-2, Some("packed"), 325),
        row(7, Some(status), 1550),
        row(42, None, 900),
        row(HIGH, Some("high"), LOW),
    ];
    let mut rows = reader.page(None, None, 2).await?;
    rows.extend(reader.page(Some(&Key::Int(-2)), None, 2).await?);
    rows.extend(reader.page(Some(&Key::Int(42)), None, 2).await?);
    let hits = reader
        .lookup(&[Key::Int(HIGH), Key::Int(0), Key::Int(LOW)])
        .await?;
    if reader.upper(None, None).await? != Some(Key::Int(HIGH))
        || rows != expected
        || !hits.nonempty
        || hits.rows.len() != 2
        || hits.rows.get(&Key::Int(LOW)) != Some(&row(LOW, Some("low"), HIGH))
        || hits.rows.get(&Key::Int(HIGH)) != Some(&row(HIGH, Some("high"), LOW))
    {
        return Err("unexpected signed page, point lookup or transaction visibility".into());
    }
    Ok(())
}

async fn exercise_pg_target_not_null(writer: &mut Writer, table: &Table, port: u16) -> Result<()> {
    let route = Route {
        id: "target_probe".into(),
        sink: Sink::Postgres,
        url_env: "PG_TARGET_URL".into(),
        target: "replica.orders".into(),
        deletes: Deletes::Preserve,
        removal_limit: None,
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
    let url = format!("postgresql://publisher:demo@127.0.0.1:{port}/demo");
    let mut sink = sql::target(&route, table, &url).await?;
    let batch = [Change {
        key: Key::Int(7),
        ord: 1,
        row: Some(row(7, Some("late"), 1550)),
    }];
    writer
        .exec(
            "ALTER TABLE replica.orders ADD COLUMN required_unmapped BIGINT NOT NULL DEFAULT 0;
             ALTER TABLE replica.orders ALTER COLUMN required_unmapped DROP DEFAULT",
        )
        .await?;
    let id_res = sink.qualify().await;
    let apply_res = sink
        .apply(&batch, true)
        .await
        .map_err(Error::unwrap_before_effect);
    writer
        .exec("ALTER TABLE replica.orders DROP COLUMN required_unmapped")
        .await?;
    if !matches!(id_res, Err(Error::Hold(_))) || !matches!(apply_res, Err((true, Error::Hold(_)))) {
        return Err("expected PostgreSQL target hold on unmapped NOT NULL column".into());
    }
    Ok(())
}

async fn exercise(
    reader: &mut dyn Source,
    table: &Table,
    port: u16,
    mut writer: Writer,
    baseline_id: &str,
) -> Result<()> {
    writer
        .exec(
            "INSERT INTO orders (id,status,amount) VALUES
        (-9223372036854775808,'low',9223372036854775807),
        (9223372036854775807,'high',-9223372036854775808)",
        )
        .await?;
    writer.exec("BEGIN").await?;
    writer
        .exec("UPDATE orders SET status='late' WHERE id=7")
        .await?;
    check(reader, "pending").await?;
    writer.exec("COMMIT").await?;
    check(reader, "late").await?;

    let unmapped_ddls: &[(&str, &str)] = match writer {
        Writer::Pg(_) => &[(
            "ALTER TABLE orders ADD COLUMN drift BIGINT",
            "ALTER TABLE orders DROP COLUMN drift",
        )],
        Writer::My(_) => &[
            (
                "ALTER TABLE orders ADD COLUMN drift BIGINT",
                "ALTER TABLE orders DROP COLUMN drift",
            ),
            (
                "ALTER TABLE orders ADD COLUMN early_note VARCHAR(32) CHARACTER SET utf8mb4 AFTER id",
                "ALTER TABLE orders DROP COLUMN early_note",
            ),
        ],
    };
    for &(add_col, drop_col) in unmapped_ddls {
        writer.exec(add_col).await?;
        let read_res = check(reader, "late").await;
        let current_id = reader.qualify().await;
        writer.exec(drop_col).await?;
        read_res?;
        if current_id?.lineage != baseline_id {
            return Err("unmapped source ADD COLUMN altered mapped source identity".into());
        }
        check(reader, "late").await?;
    }

    let faults: &[(&str, &str)] = match writer {
        Writer::Pg(_) => &[
            (
                "ALTER TABLE orders ENABLE ROW LEVEL SECURITY",
                "ALTER TABLE orders DISABLE ROW LEVEL SECURITY",
            ),
            (
                "REVOKE SELECT ON public.orders FROM observer",
                "GRANT SELECT ON public.orders TO observer",
            ),
            (
                "ALTER TABLE orders ALTER COLUMN status TYPE VARCHAR(64)",
                "ALTER TABLE orders ALTER COLUMN status TYPE TEXT",
            ),
        ],
        Writer::My(_) => &[
            ("SET GLOBAL super_read_only=ON", "SET GLOBAL read_only=OFF"),
            (
                "REVOKE SELECT ON demo.orders FROM 'observer'@'%'",
                "GRANT SELECT ON demo.orders TO 'observer'@'%'",
            ),
            (
                "ALTER TABLE orders MODIFY COLUMN status VARBINARY(100)",
                "ALTER TABLE orders MODIFY COLUMN status VARCHAR(100) CHARACTER SET utf8mb4",
            ),
        ],
    };
    for &(inject, restore) in faults {
        writer.exec(inject).await?;
        let page = reader.page(None, None, 1).await;
        let point = reader.lookup(&[Key::Int(7)]).await;
        writer.exec(restore).await?;
        if !matches!(page, Err(Error::Hold(_))) || !matches!(point, Err(Error::Hold(_))) {
            return Err(format!(
                "expected held page and lookup after {inject}, got {:?} and {:?}",
                page.err().map(|e| e.code()),
                point.err().map(|e| e.code())
            )
            .into());
        }
        check(reader, "late").await?;
    }
    if matches!(writer, Writer::Pg(_)) {
        exercise_pg_target_not_null(&mut writer, table, port).await?;
    }
    Ok(())
}

async fn run() -> Result<()> {
    let mut args = env::args().skip(1);
    let (kind, scheme, name) = match args.next().as_deref() {
        Some("pg") => (Engine::Postgres, "postgresql", "public.orders"),
        Some("mysql") => (Engine::Mysql, "mysql", "demo.orders"),
        _ => return Err("use bash scripts/qualify.sh".into()),
    };
    let address = args.next().ok_or("missing fixture address")?;
    let port: u16 = address
        .strip_prefix("127.0.0.1:")
        .ok_or("loopback required")?
        .parse()?;
    if env::var("ZCDC_FIXTURE")? != "qualify" || port == 0 {
        return Err("use bash scripts/qualify.sh".into());
    }
    let source = SourceConfig {
        kind,
        url_env: "OBSERVER".into(),
        allow_replica: false,
        ca_cert: None,
        allow_insecure: false,
    };
    let table = Table {
        name: name.into(),
        key: "id".into(),
        key_kind: KeyKind::Int,
        columns: [
            ("amount".into(), Field::Int),
            ("status".into(), Field::Text),
        ]
        .into(),
        read_calls_per_second: None,
        bytes_per_second: None,
        routes: vec![],
    };
    let url = format!("{scheme}://observer:demo@127.0.0.1:{port}/demo");
    let opened = sql::source(&source, &table, &Hub::default(), &url).await;
    let stage = args.next();
    if stage.as_deref() == Some("standby") {
        return match opened {
            Err(Error::Hold(reason)) if reason.contains("primary") => Ok(()),
            _ => Err("PostgreSQL standby did not trigger a primary hold".into()),
        };
    }
    let mut reader = opened?;
    let identity = reader.qualify().await?;
    match stage.as_deref() {
        Some("exercise") => {
            exercise(
                reader.as_mut(),
                &table,
                port,
                Writer::open(kind, port).await?,
                &identity.lineage,
            )
            .await?
        }
        Some("resume") => check(reader.as_mut(), "late").await?,
        _ => return Err("invalid drill stage".into()),
    }
    println!("{}", identity.lineage);
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(45), run()).await?
}
