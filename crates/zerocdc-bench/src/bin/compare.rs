//! Comparison fixture only. Keep mutating designs out of the Hub and its CLI.
#![forbid(unsafe_code)]

#[path = "compare/relay.rs"]
mod relay;
#[path = "compare/study.rs"]
mod study;
#[path = "compare/workload.rs"]
mod workload;

use clap::{Parser, ValueEnum};
use relay::Relay;
use serde_json::{Value, json};
use std::{collections::BTreeMap, env, time::Duration};
use tokio::time::{Instant, sleep, timeout};
use tokio_postgres::{Client, NoTls};
use workload::{Change, Writer};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
type Image = BTreeMap<i64, String>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Mode {
    Bare,
    Timestamp,
    Snapshot,
    Sync,
    Async,
    SqlBroker,
    Outbox,
    XidSnapshot,
    Logical,
    Zerocdc,
}

#[derive(Parser)]
#[command(about = "Disposable PostgreSQL comparison. Run through scripts/compare.sh")]
struct Args {
    #[arg(long, value_enum, value_delimiter = ',')]
    modes: Vec<Mode>,
    #[arg(long, value_delimiter=',', default_value="250,1000", value_parser=clap::value_parser!(u32).range(1..=10000))]
    rates: Vec<u32>,
    #[arg(long,default_value_t=5, value_parser=clap::value_parser!(u32).range(1..=120))]
    seconds: u32,
    #[arg(long,default_value_t=2048, value_parser=clap::value_parser!(u32).range(128..=32768))]
    rows: u32,
    #[arg(long,default_value_t=1024, value_parser=clap::value_parser!(u32).range(32..=4096))]
    width: u32,
    #[arg(long,default_value_t=1, value_parser=clap::value_parser!(u32).range(1..=20))]
    repetitions: u32,
    /// Study scans with observer accounting on a separate comparison fixture.
    #[arg(long)]
    study: bool,
    #[arg(long, requires="study", default_value_t=0, value_parser=clap::value_parser!(u32).range(0..=3000))]
    interval_ms: u32,
    #[arg(long, requires="study", default_value_t=256, value_parser=clap::value_parser!(u32).range(1..=4096))]
    page_rows: u32,
    #[arg(long, requires="study", default_value_t=100, value_parser=clap::value_parser!(u32).range(1..=1000))]
    meter_mb: u32,
    /// Insert distinct settled probes into gaps throughout the seeded key space.
    #[arg(long, requires = "study")]
    inside: bool,
    /// Discard a full loaded window, then reuse its clients and data for timing.
    #[arg(long, requires="study", value_parser=clap::value_parser!(u32).range(1..=30))]
    warmup_seconds: Option<u32>,
    /// Select a deterministic key stream shared by both members of a pair.
    #[arg(long, requires = "study", default_value_t = 0)]
    stream: u32,
    /// Run only the late commit and deletion controls.
    #[arg(long)]
    smoke: bool,
}

const SOURCE: &str = "demo";
const TARGET: &str = "compare_target";
const BROKER: &str = "compare_queue";

async fn connect(db: &str, role: &str) -> Result<Client> {
    let address = env::var("COMPARE_ADDR")?;
    let port: u16 = address
        .strip_prefix("127.0.0.1:")
        .ok_or("loopback required")?
        .parse()?;
    if env::var("ZCDC_FIXTURE")? != "compare"
        || port == 0
        || env::var("SOURCE_URL")? != format!("postgresql://observer:demo@{address}/demo")
        || env::var("PG_TARGET_URL")?
            != format!("postgresql://publisher:demo@{address}/compare_target")
    {
        return Err("use scripts/compare.sh and a fresh fixture".into());
    }
    let (c, task) = tokio_postgres::Config::new()
        .host("127.0.0.1")
        .port(port)
        .dbname(db)
        .user(role)
        .password("demo")
        .connect(NoTls)
        .await?;
    tokio::spawn(task);
    c.query_one("SELECT 'compare'::regnamespace::text", &[])
        .await?;
    Ok(c)
}

struct Fixture {
    source: Client,
    target: Client,
    broker: Client,
}

impl Fixture {
    async fn prepare(&self, mode: Mode, args: &Args) -> Result<()> {
        let stride = if args.inside { workload::STRIDE } else { 1 };
        for (db, seed) in [(&self.source, true), (&self.target, mode != Mode::Zerocdc)] {
            db.batch_execute(
                "CREATE TABLE compare.items(id bigint PRIMARY KEY, payload text NOT NULL);
                 ALTER TABLE compare.items ALTER COLUMN payload SET STORAGE EXTERNAL",
            )
            .await?;
            if seed {
                db.execute(
                    "INSERT INTO compare.items SELECT i*$3::bigint,repeat('x',$2)
                    FROM generate_series(1,$1::int) i",
                    &[&(args.rows as i32), &(args.width as i32), &stride],
                )
                .await?;
            }
        }
        self.source
            .batch_execute("GRANT SELECT ON compare.items TO observer")
            .await?;
        if args.study {
            self.target
                .batch_execute("GRANT SELECT ON compare.items TO observer")
                .await?;
        }
        self.target
            .batch_execute(
                "GRANT SELECT, INSERT, UPDATE, DELETE ON compare.items TO publisher;
            GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO publisher",
            )
            .await?;
        match mode {
            Mode::Timestamp => {
                self.source
                    .batch_execute(
                        "ALTER TABLE compare.items ADD COLUMN changed timestamptz
                NOT NULL DEFAULT clock_timestamp(); CREATE INDEX ON compare.items(changed)",
                    )
                    .await?
            }
            Mode::Outbox | Mode::SqlBroker | Mode::XidSnapshot => {
                let queue = if mode == Mode::SqlBroker {
                    &self.broker
                } else {
                    &self.source
                };
                queue.batch_execute("CREATE TABLE compare.events(seq bigserial PRIMARY KEY, id bigint NOT NULL, payload text);
                    ALTER TABLE compare.events ALTER COLUMN payload SET STORAGE EXTERNAL").await?;
                if mode == Mode::XidSnapshot {
                    queue.batch_execute("ALTER TABLE compare.events ADD COLUMN writer xid8 NOT NULL DEFAULT pg_current_xact_id()").await?;
                }
            }
            Mode::Logical => {
                self.target
                    .batch_execute("CREATE TABLE compare.boundary(id bigint PRIMARY KEY)")
                    .await?;
                self.source
                    .batch_execute("CREATE TABLE compare.boundary(id bigserial PRIMARY KEY)")
                    .await?;
                self.source
                    .batch_execute(
                        "CREATE PUBLICATION compare_pub FOR TABLE compare.items,compare.boundary",
                    )
                    .await?;
                self.source
                    .batch_execute(
                        "SELECT pg_create_logical_replication_slot('compare_slot','pgoutput')",
                    )
                    .await?;
                self.target.batch_execute("CREATE SUBSCRIPTION compare_sub CONNECTION 'dbname=demo user=postgres'
                    PUBLICATION compare_pub WITH (create_slot=false,slot_name='compare_slot',copy_data=false,synchronous_commit='on')").await?;
            }
            _ => {}
        }
        Ok(())
    }

    async fn close(&self, mode: Mode) -> Result<()> {
        if mode == Mode::Logical {
            self.target
                .batch_execute("DROP SUBSCRIPTION compare_sub")
                .await?;
            self.source
                .batch_execute("DROP PUBLICATION compare_pub")
                .await?;
        }
        for c in [&self.target, &self.source, &self.broker] {
            c.batch_execute("DROP TABLE IF EXISTS compare.items,compare.events,compare.boundary")
                .await?;
        }
        Ok(())
    }
}

async fn image(c: &Client) -> Result<Image> {
    c.query("SELECT id,payload FROM compare.items", &[])
        .await?
        .iter()
        .map(|r| Ok((r.try_get(0)?, r.try_get(1)?)))
        .collect()
}

// Only the native worker runs outside our process. Give it a bounded chance
// to publish at the stable cut. Include extra sink keys in the oracle.
async fn cut(f: &Fixture, wait_for_native: bool) -> Result<Value> {
    reader_cut(f, wait_for_native, false).await
}

async fn reader_cut(f: &Fixture, wait_for_native: bool, timed: bool) -> Result<Value> {
    let mut boundary = None;
    if wait_for_native {
        // A temporary match can precede a pending reinsert and delete. Require
        // publication of a later transaction on this same subscription.
        let id: i64 = f
            .source
            .query_one(
                "INSERT INTO compare.boundary DEFAULT VALUES RETURNING id",
                &[],
            )
            .await?
            .try_get(0)?;
        let start = Instant::now();
        let deadline = Duration::from_secs(if timed { 60 } else { 5 });
        let reached = loop {
            if f.target
                .query_opt("SELECT 1 FROM compare.boundary WHERE id=$1", &[&id])
                .await?
                .is_some()
            {
                break true;
            }
            if start.elapsed() >= deadline {
                break false;
            }
            sleep(Duration::from_millis(10)).await;
        };
        if !timed && !reached {
            return Err("native subscription did not publish the control boundary".into());
        }
        let elapsed = start.elapsed().as_micros();
        boundary = Some(json!({"reached":reached,"wait_us":elapsed,"missed_5s":elapsed>5_000_000}));
    }
    let expected = image(&f.source).await?;
    let actual = image(&f.target).await?;
    let missing = expected
        .keys()
        .filter(|id| !actual.contains_key(id))
        .count();
    let extra = actual
        .keys()
        .filter(|id| !expected.contains_key(id))
        .count();
    let wrong = actual
        .iter()
        .filter(|(id, v)| expected.get(id).is_some_and(|x| x != *v))
        .count();
    Ok(json!({"exact":actual==expected,"native_boundary":boundary,
        "missing":missing,"extra":extra,"wrong":wrong,
        "source_rows":expected.len(),"target_rows":actual.len()}))
}

async fn qualify(f: &Fixture, relay: &mut Relay, mode: Mode) -> Result<Value> {
    if mode == Mode::Bare {
        f.source
            .batch_execute("INSERT INTO compare.items VALUES (-1,'reset'),(-2,'reset')")
            .await?;
        return Ok(Value::Null);
    }
    let early = Writer::new(mode, relay).await?;
    let later = Writer::new(mode, relay).await?;
    let held = Change::put(-1, "held".into());
    early.source.batch_execute("BEGIN").await?;
    early.mutate(&held).await?;
    sleep(Duration::from_millis(5)).await;
    later.write(Change::put(-2, "later".into())).await?;
    relay.tick().await?;
    let first = cut(f, mode == Mode::Logical).await?;
    early.source.batch_execute("COMMIT").await?;
    early.forward(held).await?;
    relay.tick().await?;
    let late = cut(f, mode == Mode::Logical).await?;
    later.write(Change::delete(-2)).await?;
    relay.tick().await?;
    let deleted = cut(f, mode == Mode::Logical).await?;
    // Restore both probe keys by ordinary replacements before the load.
    for k in [-1, -2] {
        later.write(Change::put(k, "reset".into())).await?;
    }
    relay.tick().await?;
    let reset = cut(f, mode == Mode::Logical).await?;
    // Exercise the oracle with a row unknown to every delivery path.
    f.target
        .batch_execute("INSERT INTO compare.items VALUES(-3,'oracle')")
        .await?;
    let orphan = cut(f, false).await?;
    f.target
        .batch_execute("DELETE FROM compare.items WHERE id=-3")
        .await?;
    let result = json!({"while_open":first,"after_late":late,"after_delete":deleted,
        "reset":reset,"injected_extra":orphan});
    let late_misses = usize::from(mode == Mode::Timestamp);
    if first.get("exact") != Some(&json!(true))
        || reset.get("exact") != Some(&json!(true))
        || orphan.get("extra") != Some(&json!(1))
        || deleted.get("missing") != Some(&json!(late_misses))
        || late.get("wrong") != Some(&json!(0))
        || late.get("extra") != Some(&json!(0))
        || deleted.get("wrong") != Some(&json!(0))
        || late.get("missing") != Some(&json!(late_misses))
        || deleted.get("extra") != Some(&json!(late_misses))
        || (mode != Mode::Timestamp
            && (late.get("exact") != Some(&json!(true))
                || deleted.get("exact") != Some(&json!(true))))
    {
        return Err(format!("unexpected qualification for {mode:?} {result}").into());
    }
    Ok(result)
}

async fn run(f: &Fixture, mode: Mode, a: &Args, rate: u32, repetition: u32) -> Result<()> {
    f.prepare(mode, a).await?;
    let dir = tempfile::tempdir()?;
    let mut relay = Relay::new(mode, dir.path(), a).await?;
    let qualification = qualify(f, &mut relay, mode).await?;
    let run = if a.smoke {
        Value::Null
    } else {
        workload::measure(f, mode, &mut relay, a, rate).await?
    };
    println!(
        "{}",
        json!({"mode":format!("{mode:?}"),"rows":a.rows,"width":a.width,"repetition":repetition,
        "qualification":qualification,"run":run})
    );
    relay.shutdown().await;
    f.close(mode).await
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let a = Args::parse();
    if a.study
        && (a.modes.is_empty()
            || a.modes
                .iter()
                .any(|m| !matches!(m, Mode::Snapshot | Mode::Zerocdc)))
    {
        return Err("the visibility study compares snapshot and zerocdc".into());
    }
    let f = Fixture {
        source: connect(SOURCE, "postgres").await?,
        target: connect(TARGET, "postgres").await?,
        broker: connect(BROKER, "postgres").await?,
    };
    let settings: Value = f.source.query_one("SELECT json_object_agg(name,setting) FROM pg_settings
        WHERE name IN ('server_version','wal_level','fsync','synchronous_commit','default_transaction_isolation','shared_buffers','block_size')",&[]).await?.try_get(0)?;
    println!(
        "{}",
        json!({"postgres":settings,"payload_storage":"external"})
    );
    let mut modes = if a.modes.is_empty() {
        Mode::value_variants().to_vec()
    } else {
        a.modes.clone()
    };
    for rep in 1..=a.repetitions {
        for &rate in &a.rates {
            for &mode in &modes {
                eprintln!("compare {mode:?} {rate}/s repetition {rep}");
                timeout(
                    Duration::from_secs(120 + u64::from(a.seconds) * 3),
                    run(&f, mode, &a, rate, rep),
                )
                .await??;
            }
            if a.smoke {
                return Ok(());
            }
        }
        modes.rotate_left(1);
    }
    Ok(())
}
