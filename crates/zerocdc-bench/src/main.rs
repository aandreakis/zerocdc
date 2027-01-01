//! Disposable demo fixtures only. The fixture writer and the independent
//! readers are separate from the read-only Hub. Emit one JSON object per cut.
#![forbid(unsafe_code)]

mod drills;
mod measure;
mod oracle;
mod replay;
mod v2_bench;

use clap::{Parser, Subcommand};
use serde_json::{Value, json};
use std::sync::Arc;
use std::{env, path::Path, time::Duration};
use zerocdc::binding::LiveAdapters;
use zerocdc::codec::{Key, KeyKind};
use zerocdc::runtime::HubRuntime;
use zerocdc::{
    Config, Deletes, Engine, Field, Hub, Request, Route, Scope, Sink, SourceConfig, Table,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const SOURCE: &str = "public.orders";
const MYSQL: &str = "demo.orders";

#[derive(Parser)]
#[command(
    about = "Mutates a disposable scripts/demo.sh fixture. Use a fresh stack for each command."
)]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the named reader and recovery checks on a fresh full stack.
    Drills,
    /// Compare small, fixed-cut passes on a fresh PostgreSQL stack.
    Measure {
        #[arg(long, default_value_t = 256, value_parser = clap::value_parser!(u32).range(3..=4096))]
        rows: u32,
    },
    /// Measure live ZeroCDC benchmark metrics on a full Docker stack.
    V2Bench,
    /// Measure unified 3-sink hint read-back latency and primary throughput overhead.
    HintOverhead,
}

fn require(ok: bool, reason: &'static str) -> Result<()> {
    if ok { Ok(()) } else { Err(reason.into()) }
}

fn days_from_civil(y: i32, m: u32, d: u32) -> i32 {
    let y = y - i32::from(m <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = if m > 2 { m - 3 } else { m + 9 } as i32;
    let doy = (153 * mp + 2) / 5 + d as i32 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

// Never send fixture mutations to remote endpoints or follow redirects.
fn endpoint(name: &str) -> Result<String> {
    let raw = env::var(name)
        .map_err(|_| format!("export {name} from the disposable demo environment"))?;
    let url = reqwest::Url::parse(&raw).map_err(|_| "invalid demo endpoint")?;
    let (scheme, path) = match name {
        "SEARCH_URL" | "WAREHOUSE_URL" => ("http", "/"),
        "MYSQL_URL" | "MYSQL_ADMIN" => ("mysql", "/demo"),
        _ => ("postgresql", "/demo"),
    };
    require(
        url.scheme() == scheme
            && url.host_str() == Some("127.0.0.1")
            && url.port().is_some()
            && url.path() == path
            && url.query().is_none()
            && url.fragment().is_none(),
        "use loopback demo endpoints without overrides",
    )?;
    Ok(raw)
}

fn same_fixture(names: &[&str]) -> Result<()> {
    let mut ports = std::collections::BTreeSet::new();
    for name in names {
        let url = reqwest::Url::parse(&endpoint(name)?).map_err(|_| "invalid demo URL")?;
        ports.insert(url.port());
    }
    require(
        ports.len() == 1,
        "fixture credentials refer to different servers",
    )
}

fn mirror(id: &str) -> Route {
    let (sink, url_env, target) = match id {
        "search" => (Sink::Opensearch, "SEARCH_URL", "orders_demo"),
        "warehouse" => (Sink::Clickhouse, "WAREHOUSE_URL", "demo.orders"),
        "report" => (Sink::Postgres, "PG_TARGET_URL", "replica.reporting"),
        _ => (Sink::Postgres, "PG_TARGET_URL", "replica.orders"),
    };
    Route {
        id: id.into(),
        sink,
        url_env: url_env.into(),
        target: target.into(),
        deletes: Deletes::Mirror,
        removal_limit: Some(100),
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

fn preserve(id: &str) -> Route {
    Route {
        deletes: Deletes::Preserve,
        removal_limit: None,
        ..mirror(id)
    }
}

fn config(root: &Path, kind: Engine, routes: Vec<Route>) -> Config {
    let (name, url) = match kind {
        Engine::Postgres => (SOURCE, "SOURCE_URL"),
        Engine::Mysql => (MYSQL, "MYSQL_URL"),
        Engine::Etcd | Engine::Http => (SOURCE, "SOURCE_URL"),
    };
    Config {
        source: SourceConfig {
            kind,
            url_env: url.into(),
            allow_replica: false,
            ca_cert: None,
            allow_insecure: false,
        },
        hub: Hub {
            state_dir: root.to_owned(),
            page_rows: 2,
            max_jobs: 1,
            read_calls_per_second: 1000,
            hint_read_calls_per_second: Some(1000),
            ..Hub::default()
        },
        tables: vec![Table {
            name: name.into(),
            key: "id".into(),
            key_kind: KeyKind::Int,
            columns: [
                ("amount".into(), Field::Int),
                ("day".into(), Field::Date),
                ("status".into(), Field::Text),
            ]
            .into(),
            read_calls_per_second: None,
            bytes_per_second: None,
            routes,
        }],
    }
}

fn request(id: &str, routes: &[&str], scope: Scope, exact_keys: Option<Vec<Key>>) -> Request {
    Request {
        id: id.into(),
        table: SOURCE.into(),
        routes: routes.iter().map(|s| (*s).to_owned()).collect(),
        scope,
        exact_keys,
    }
}

fn route<'a>(status: &'a Value, id: &str) -> Result<&'a Value> {
    status
        .get("routes")
        .and_then(Value::as_array)
        .and_then(|rs| rs.iter().find(|r| r.get("name") == Some(&json!(id))))
        .ok_or_else(|| "missing route report".into())
}

fn metric(v: &Value, key: &str) -> Result<u64> {
    v.get(key)
        .and_then(Value::as_u64)
        .ok_or_else(|| format!("missing counter {key}").into())
}

fn store_bytes(root: &Path) -> u64 {
    ["hub.sqlite", "hub.sqlite-wal"]
        .into_iter()
        .filter_map(|f| std::fs::metadata(root.join(f)).ok().map(|m| m.len()))
        .sum()
}

async fn start_hub(cfg: Config, init: bool) -> zerocdc::Result<HubRuntime> {
    HubRuntime::start(cfg, init, Arc::new(LiveAdapters)).await
}

async fn pass(runtime: &HubRuntime) -> Result<Value> {
    let snap = tokio::time::timeout(Duration::from_secs(120), runtime.once()).await??;
    let report = serde_json::to_value(snap)?;
    if report.get("healthy") != Some(&Value::Bool(true)) {
        for item in report
            .get("routes")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            if let Some(reason) = item.get("held_reason").and_then(Value::as_str) {
                eprintln!("{reason}");
            }
        }
        return Err("unexpected unhealthy pass".into());
    }
    Ok(report)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    if matches!(args.command, Command::HintOverhead | Command::V2Bench) {
        same_fixture(&["SOURCE_URL", "DEMO_ADMIN"])?;
        let _ = endpoint("PG_TARGET_URL")?;
        if env::var_os("PG_TARGET_ADMIN").is_some() {
            let _ = endpoint("PG_TARGET_ADMIN")?;
        }
    } else {
        same_fixture(&["SOURCE_URL", "PG_TARGET_URL", "DEMO_ADMIN"])?;
    }
    if matches!(args.command, Command::Drills) {
        same_fixture(&["MYSQL_URL", "MYSQL_ADMIN"])?;
    }
    let dir = tempfile::tempdir()?;
    let pg = oracle::postgres().await?;
    oracle::fresh(&pg).await?;
    match args.command {
        Command::Drills => drills::run(dir.path(), pg).await,
        Command::Measure { rows } => measure::run(dir.path(), pg, rows).await,
        Command::V2Bench => v2_bench::run(dir.path(), pg).await,
        Command::HintOverhead => v2_bench::run_hint_overhead(dir.path(), pg).await,
    }
}
