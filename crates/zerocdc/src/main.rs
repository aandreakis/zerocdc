#![forbid(unsafe_code)]
use clap::{Parser, Subcommand};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncBufReadExt, BufReader};
use zerocdc::binding::{self, LiveAdapters};
use zerocdc::codec::{CompiledTable, Key};
use zerocdc::control::{self, CallResult, ControlRequest, ControlResponse};
use zerocdc::observe::{self, AuditParams, AuditRouteMeta, HubMeter};
use zerocdc::runtime::HubRuntime;
use zerocdc::store::{self, StatusSnapshot};
use zerocdc::{Config, Error, Request, Result, Scope, Target};

#[derive(Parser)]
#[command(
    name = "zerocdc",
    version,
    about = "Reconcile current state from read-only sources with no source-log access"
)]
struct Args {
    #[arg(long, global = true, help = "Emit compact single-line JSON")]
    json: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Validate configuration offline without opening connections.
    Check { config: PathBuf },
    /// Preview bindings and per-route enrollment/invalidation without writing.
    Plan { config: PathBuf },
    /// Run the event-driven ZeroCDC Hub.
    Run {
        config: PathBuf,
        #[arg(long)]
        init: bool,
        #[arg(long)]
        once: bool,
    },
    /// Inspect status (live via owner.sock when running, offline read-only otherwise).
    Status {
        config: PathBuf,
        #[arg(long)]
        job: Option<String>,
        #[arg(long)]
        prometheus: bool,
    },
    /// Read-only 3-way drift audit (`Source` vs `Target::lookup` and `Target::keys` on mirror).
    Audit {
        table: String,
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        route: Vec<String>,
        #[arg(long, allow_hyphen_values = true, group = "scope")]
        key: Option<String>,
        #[arg(long, num_args = 2, allow_hyphen_values = true, group = "scope")]
        range: Option<Vec<String>>,
        #[arg(long, group = "scope")]
        whole_table: bool,
    },
    /// Submit a Refresh job and optionally wait for completion (or `--dry-run` read-only audit).
    Refresh {
        table: String,
        #[arg(long)]
        config: PathBuf,
        #[arg(long, required = true)]
        route: Vec<String>,
        #[arg(long, allow_hyphen_values = true, group = "scope")]
        key: Option<String>,
        #[arg(long, num_args = 2, allow_hyphen_values = true, group = "scope")]
        range: Option<Vec<String>>,
        #[arg(long, group = "scope")]
        whole_table: bool,
        #[arg(long)]
        id: Option<String>,
        #[arg(long)]
        wait_ms: Option<u64>,
        #[arg(long)]
        dry_run: bool,
    },
    /// Submit best-effort key-only hints over hints.sock (or micro-batched via `--stdin`).
    Hint {
        table: String,
        #[arg(long)]
        config: PathBuf,
        #[arg(long, allow_hyphen_values = true)]
        key: Vec<String>,
        #[arg(long)]
        stdin: bool,
    },
    /// Pause route delivery and forced scanning without changing bindings or discarding outbox rows.
    Pause {
        config: PathBuf,
        #[arg(long, group = "target")]
        table: Option<String>,
        #[arg(long, group = "target")]
        route: Option<String>,
        #[arg(long, group = "target")]
        all: bool,
    },
    /// Resume previously paused routes.
    Resume {
        config: PathBuf,
        #[arg(long, group = "target")]
        table: Option<String>,
        #[arg(long, group = "target")]
        route: Option<String>,
        #[arg(long, group = "target")]
        all: bool,
    },
    /// Reload configuration on a running Hub via owner.sock.
    Reload { config: PathBuf },
    /// Manage routes.
    Route {
        #[command(subcommand)]
        action: RouteCommand,
    },
    /// Recover a held route after verifying safety preconditions.
    Recover {
        config: PathBuf,
        #[arg(long)]
        route: String,
        #[arg(long)]
        renew_allowance: bool,
    },
}

#[derive(Subcommand)]
enum RouteCommand {
    /// Drop an idle route without disturbing sibling routes.
    Drop {
        config: PathBuf,
        #[arg(long)]
        route: String,
    },
}

fn unwrap_response(resp: ControlResponse) -> Result<Value> {
    match resp {
        ControlResponse::Status(s) => Ok(serde_json::to_value(s)?),
        ControlResponse::Plan(p) => Ok(serde_json::to_value(p)?),
        ControlResponse::Refresh { inserted } => Ok(json!({
            "status": if inserted { "accepted" } else { "recognized" },
            "new_work": inserted
        })),
        ControlResponse::Job(j) => Ok(serde_json::to_value(j)?),
        ControlResponse::Audit(a) => Ok(serde_json::to_value(a)?),
        ControlResponse::Count { count } => Ok(json!({"status": "ok", "updated": count})),
        ControlResponse::Ok => Ok(json!({"status": "ok"})),
        ControlResponse::Err { code, message } => match code.as_str() {
            "scope_denied" => Err(Error::Denied(message)),
            "capacity" => Err(Error::Capacity(message)),
            "held" => Err(Error::Hold(message)),
            "invalid_config" => Err(Error::Config(message)),
            _ => Err(Error::Store(message)),
        },
    }
}

async fn execute(cmd: Command) -> Result<Value> {
    match cmd {
        Command::Check { config } => {
            let cfg = Config::load(&config)?;
            Ok(json!({"ok": true, "tables": cfg.tables.len()}))
        }
        Command::Plan { config } => {
            let cfg = Config::load(&config)?;
            if let Ok(CallResult::Response(resp)) = control::try_control_call(
                &cfg.hub.state_dir,
                ControlRequest::Plan {
                    config_path: Some(config.clone()),
                },
            )
            .await
            {
                return unwrap_response(resp);
            }
            let diff = binding::plan_offline(&cfg, &LiveAdapters).await?;
            Ok(serde_json::to_value(diff)?)
        }
        Command::Run { config, init, once } => {
            let cfg = Config::load(&config)?;
            let runtime = HubRuntime::start(cfg, init, Arc::new(LiveAdapters)).await?;
            if once {
                let snap = runtime.run_once().await?;
                return Ok(serde_json::to_value(snap)?);
            }
            control::serve(runtime).await?;
            Ok(json!({"stopped": true}))
        }
        Command::Status {
            config,
            job,
            prometheus,
        } => {
            let cfg = Config::load(&config)?;
            let snap_val = if let Ok(CallResult::Response(resp)) =
                control::try_control_call(&cfg.hub.state_dir, ControlRequest::Status).await
            {
                unwrap_response(resp)?
            } else {
                let snap = store::inspect_offline(&cfg.hub.state_dir)?;
                serde_json::to_value(snap)?
            };
            if prometheus {
                let snap: StatusSnapshot = serde_json::from_value(snap_val)?;
                return Ok(Value::String(render_prometheus(&snap)));
            }
            if let Some(job_id) = job {
                let found = snap_val
                    .get("jobs")
                    .and_then(Value::as_array)
                    .and_then(|jobs| {
                        jobs.iter()
                            .find(|j| j.get("id").and_then(Value::as_str) == Some(job_id.as_str()))
                            .cloned()
                    })
                    .ok_or_else(|| Error::Denied("unknown job".into()))?;
                return Ok(found);
            }
            Ok(snap_val)
        }
        Command::Audit {
            table,
            config,
            route,
            key,
            range,
            whole_table,
        } => {
            let cfg = Config::load(&config)?;
            let (scope, exact_keys) =
                parse_scope(&cfg, &table, key, range.as_deref(), whole_table)?;
            run_audit(&cfg, &table, &route, scope, exact_keys).await
        }
        Command::Hint {
            table,
            config,
            key,
            stdin,
        } => {
            let cfg = Config::load(&config)?;
            let Some(tbl) = cfg.tables.iter().find(|t| t.name == table) else {
                return Err(Error::Denied("unknown table".into()));
            };
            if stdin && !key.is_empty() {
                return Err(Error::Denied(
                    "specify either --key or --stdin, not both".into(),
                ));
            }
            if !stdin && key.is_empty() {
                return Err(Error::Denied(
                    "specify at least one --key or --stdin".into(),
                ));
            }
            if stdin {
                return send_hints_stdin(&cfg, tbl).await;
            }
            for k in &key {
                let _ = Key::parse(tbl.key_kind, k)?;
            }
            let sent = control::send_hints(&cfg.hub.state_dir, &table, &key);
            Ok(json!({"submitted": sent, "best_effort": true}))
        }
        Command::Pause {
            config,
            table,
            route,
            all,
        } => {
            let cfg = Config::load(&config)?;
            if !all && table.is_none() && route.is_none() {
                return Err(Error::Denied(
                    "specify exactly one of --table, --route, or --all".into(),
                ));
            }
            let resp = control::control_call(
                &cfg.hub.state_dir,
                ControlRequest::Pause { table, route, all },
            )
            .await?;
            unwrap_response(resp)
        }
        Command::Resume {
            config,
            table,
            route,
            all,
        } => {
            let cfg = Config::load(&config)?;
            if !all && table.is_none() && route.is_none() {
                return Err(Error::Denied(
                    "specify exactly one of --table, --route, or --all".into(),
                ));
            }
            let resp = control::control_call(
                &cfg.hub.state_dir,
                ControlRequest::Resume { table, route, all },
            )
            .await?;
            unwrap_response(resp)
        }
        Command::Refresh {
            table,
            config,
            route,
            key,
            range,
            whole_table,
            id,
            wait_ms,
            dry_run,
        } => {
            let cfg = Config::load(&config)?;
            let (scope, exact_keys) =
                parse_scope(&cfg, &table, key, range.as_deref(), whole_table)?;
            if dry_run {
                return run_audit(&cfg, &table, &route, scope, exact_keys).await;
            }
            let routes: BTreeSet<String> = route.into_iter().collect();
            let job_id = id.unwrap_or_else(|| {
                format!(
                    "j{}",
                    SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_nanos()
                )
            });
            let mut req = Request {
                id: job_id.clone(),
                table: table.clone(),
                routes,
                scope,
                exact_keys,
            };
            req.canonicalize();
            req.validate(&cfg)?;
            let resp =
                control::control_call(&cfg.hub.state_dir, ControlRequest::Refresh { request: req })
                    .await?;
            let mut val = unwrap_response(resp)?;
            if let Some(obj) = val.as_object_mut() {
                obj.insert("id".into(), json!(job_id));
            }
            if let Some(ms) = wait_ms {
                let w = control::control_call(
                    &cfg.hub.state_dir,
                    ControlRequest::WaitJob {
                        id: job_id,
                        timeout_ms: ms,
                    },
                )
                .await?;
                return unwrap_response(w);
            }
            Ok(val)
        }
        Command::Reload { config } => {
            let cfg = Config::load(&config)?;
            let resp = control::control_call(
                &cfg.hub.state_dir,
                ControlRequest::Reload {
                    config_path: config,
                },
            )
            .await?;
            unwrap_response(resp)
        }
        Command::Route { action } => match action {
            RouteCommand::Drop { config, route } => {
                let cfg = Config::load(&config)?;
                if let Ok(resp) = control::control_call(
                    &cfg.hub.state_dir,
                    ControlRequest::DropRoute {
                        route: route.clone(),
                    },
                )
                .await
                {
                    return unwrap_response(resp);
                }
                binding::drop_route_offline(&cfg, &route)?;
                Ok(json!({"route": route, "status": "dropped"}))
            }
        },
        Command::Recover {
            config,
            route,
            renew_allowance,
        } => {
            let cfg = Config::load(&config)?;
            if let Ok(resp) = control::control_call(
                &cfg.hub.state_dir,
                ControlRequest::Recover {
                    route: route.clone(),
                    renew_allowance,
                },
            )
            .await
            {
                return unwrap_response(resp);
            }
            binding::recover_offline(&cfg, &route, renew_allowance)?;
            Ok(json!({"route": route, "status": "recovered"}))
        }
    }
}

fn parse_scope(
    cfg: &Config,
    table: &str,
    key: Option<String>,
    range: Option<&[String]>,
    whole_table: bool,
) -> Result<(Scope, Option<Vec<Key>>)> {
    let Some(tbl) = cfg.tables.iter().find(|t| t.name == table) else {
        return Err(Error::Denied("unknown table".into()));
    };
    match (key, range, whole_table) {
        (Some(k), None, false) => {
            let parsed = Key::parse(tbl.key_kind, &k)?;
            Ok((Scope::key(parsed.clone()), Some(vec![parsed])))
        }
        (None, Some([lo, hi]), false) => {
            let lo_k = Key::parse(tbl.key_kind, lo)?;
            let hi_k = Key::parse(tbl.key_kind, hi)?;
            Ok((Scope::range(lo_k, hi_k), None))
        }
        (None, None, true) | (None, None, false) => Ok((Scope::all(), None)),
        _ => Err(Error::Denied(
            "specify at most one of --key, --range LOW HIGH, or --whole-table".into(),
        )),
    }
}

async fn run_audit(
    cfg: &Config,
    table: &str,
    routes: &[String],
    scope: Scope,
    exact_keys: Option<Vec<Key>>,
) -> Result<Value> {
    match control::try_control_call(
        &cfg.hub.state_dir,
        ControlRequest::Audit {
            table: table.to_owned(),
            routes: routes.to_vec(),
            scope: scope.clone(),
            exact_keys: exact_keys.clone(),
        },
    )
    .await?
    {
        CallResult::Response(resp) => return unwrap_response(resp),
        CallResult::PostConnectError(e) => return Err(e),
        CallResult::NoOwner => {}
    }
    let table_cfg = cfg
        .tables
        .iter()
        .find(|t| t.name == table)
        .cloned()
        .ok_or_else(|| Error::Denied("unknown table".into()))?;
    let mut filtered_table = table_cfg.clone();
    if !routes.is_empty() {
        filtered_table
            .routes
            .retain(|r| routes.iter().any(|f| f == &r.id));
        if filtered_table.routes.is_empty() {
            return Err(Error::Denied(
                "no matching routes selected for audit".into(),
            ));
        }
    }
    let existing = cfg
        .hub
        .state_dir
        .join("hub.sqlite")
        .try_exists()?
        .then(|| store::inspect_offline(&cfg.hub.state_dir))
        .transpose()?;
    let factory = LiveAdapters;
    use zerocdc::binding::AdapterFactory;
    let mut src = factory
        .open_source(&cfg.source, &table_cfg, &cfg.hub)
        .await?;
    let _ = src.qualify().await?;
    let mut route_ids = BTreeMap::new();
    let mut route_meta = BTreeMap::new();
    let mut targets: BTreeMap<String, Box<dyn Target>> = BTreeMap::new();
    for (idx, route) in filtered_table.routes.iter().enumerate() {
        let rid = (idx as i64) + 1;
        route_ids.insert(route.id.clone(), rid);
        let spent = existing
            .as_ref()
            .and_then(|s| s.routes.iter().find(|r| r.name == route.id))
            .map_or(0, |r| r.spent);
        let (baseline_rows, pass_deleted) = if existing.is_some() {
            match zerocdc::store::load_audit_digests_offline(&cfg.hub.state_dir, &route.id, &[]) {
                Ok((bc, pd, _)) => (Some(bc), pd),
                Err(_) => (None, 0),
            }
        } else {
            (None, 0)
        };
        route_meta.insert(
            route.id.clone(),
            AuditRouteMeta {
                spent,
                pass_deleted,
                baseline_rows,
            },
        );
        let mut dst = factory.open_target(route, &table_cfg).await?;
        let _ = dst.qualify_readonly().await?;
        targets.insert(route.id.clone(), dst);
    }
    let compiled = CompiledTable::compile(1, &filtered_table, &route_ids)?;
    let meter = Arc::new(Mutex::new(HubMeter::new(&cfg.hub)));
    let report = observe::audit_table(AuditParams {
        table_cfg: &table_cfg,
        compiled_routes: &compiled.routes,
        route_meta: &route_meta,
        source: src.as_mut(),
        targets: &mut targets,
        meter: &meter,
        page_rows: cfg.hub.page_rows,
        scope: &scope,
        exact_keys: exact_keys.as_deref(),
        baseline_store: None,
        offline_state_dir: existing.as_ref().map(|_| cfg.hub.state_dir.as_path()),
    })
    .await?;
    Ok(serde_json::to_value(report)?)
}

fn parse_hint_line(line: &str, key_kind: zerocdc::codec::KeyKind) -> Result<Vec<String>> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    if trimmed.starts_with('{') {
        let val: Value = serde_json::from_str(trimmed)?;
        let obj = val
            .as_object()
            .ok_or_else(|| Error::Denied("JSONL hint line must be an object".into()))?;
        if let Some(k) = obj.get("key") {
            let s = match k {
                Value::String(s) => s.clone(),
                Value::Number(n) => n.to_string(),
                _ => return Err(Error::Denied("hint key must be string or integer".into())),
            };
            let _ = Key::parse(key_kind, &s)?;
            return Ok(vec![s]);
        }
        if let Some(Value::Array(arr)) = obj.get("keys") {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                let s = match item {
                    Value::String(s) => s.clone(),
                    Value::Number(n) => n.to_string(),
                    _ => {
                        return Err(Error::Denied(
                            "hint keys entries must be string or integer".into(),
                        ));
                    }
                };
                let _ = Key::parse(key_kind, &s)?;
                out.push(s);
            }
            return Ok(out);
        }
        return Err(Error::Denied(
            "JSONL hint line must contain 'key' or 'keys'".into(),
        ));
    }
    let _ = Key::parse(key_kind, trimmed)?;
    Ok(vec![trimmed.to_owned()])
}

async fn send_hints_stdin(cfg: &Config, tbl: &zerocdc::config::Table) -> Result<Value> {
    let mut reader = BufReader::new(tokio::io::stdin()).lines();
    let mut batch: Vec<String> = Vec::with_capacity(64);
    let mut submitted_batches = 0u64;
    let mut submitted_keys = 0u64;
    let mut dropped_batches = 0u64;
    let flush_window = Duration::from_millis(10);
    let mut deadline: Option<tokio::time::Instant> = None;

    let flush = |batch: &mut Vec<String>,
                 submitted_batches: &mut u64,
                 submitted_keys: &mut u64,
                 dropped_batches: &mut u64| {
        if batch.is_empty() {
            return;
        }
        let n = batch.len() as u64;
        if control::send_hints(&cfg.hub.state_dir, &tbl.name, batch) {
            *submitted_batches += 1;
            *submitted_keys += n;
        } else {
            *dropped_batches += 1;
        }
        batch.clear();
    };

    loop {
        let next_line = match deadline {
            None => reader.next_line().await?,
            Some(dl) => match tokio::time::timeout_at(dl, reader.next_line()).await {
                Ok(res) => res?,
                Err(_) => {
                    flush(
                        &mut batch,
                        &mut submitted_batches,
                        &mut submitted_keys,
                        &mut dropped_batches,
                    );
                    deadline = None;
                    continue;
                }
            },
        };
        let Some(line) = next_line else {
            break;
        };
        for k in parse_hint_line(&line, tbl.key_kind)? {
            if batch.is_empty() {
                deadline = Some(tokio::time::Instant::now() + flush_window);
            }
            batch.push(k);
            if batch.len() >= 64 {
                flush(
                    &mut batch,
                    &mut submitted_batches,
                    &mut submitted_keys,
                    &mut dropped_batches,
                );
                deadline = None;
            }
        }
    }
    flush(
        &mut batch,
        &mut submitted_batches,
        &mut submitted_keys,
        &mut dropped_batches,
    );
    Ok(json!({
        "submitted_batches": submitted_batches,
        "submitted_keys": submitted_keys,
        "dropped_batches": dropped_batches,
        "best_effort": true
    }))
}

fn prom_escape(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('\n', "\\n")
        .replace('"', "\\\"")
}

fn render_prometheus(snap: &StatusSnapshot) -> String {
    let mut out = String::new();
    out.push_str("# TYPE zerocdc_healthy gauge\n");
    out.push_str(&format!("zerocdc_healthy {}\n", u8::from(snap.healthy)));
    for t in &snap.tables {
        let tl = prom_escape(&t.name);
        out.push_str(&format!(
            "zerocdc_table_generation{{table=\"{tl}\"}} {}\n",
            t.generation
        ));
        out.push_str(&format!(
            "zerocdc_table_empty_hold{{table=\"{tl}\"}} {}\n",
            u8::from(t.empty_hold)
        ));
        out.push_str(&format!(
            "zerocdc_table_paused{{table=\"{tl}\"}} {}\n",
            u8::from(t.paused)
        ));
        out.push_str(&format!(
            "zerocdc_table_source_calls_per_sec{{table=\"{tl}\"}} {}\n",
            t.source_calls_per_sec
        ));
        out.push_str(&format!(
            "zerocdc_table_source_bytes_per_sec{{table=\"{tl}\"}} {}\n",
            t.source_bytes_per_sec
        ));
        if let Some(v) = t.last_pass_started_ms {
            out.push_str(&format!(
                "zerocdc_table_last_pass_started_ms{{table=\"{tl}\"}} {v}\n"
            ));
        }
        if let Some(v) = t.last_pass_completed_ms {
            out.push_str(&format!(
                "zerocdc_table_last_pass_completed_ms{{table=\"{tl}\"}} {v}\n"
            ));
        }
        if let Some(v) = t.max_unverified_source_age_ms {
            out.push_str(&format!(
                "zerocdc_table_max_unverified_source_age_ms{{table=\"{tl}\"}} {v}\n"
            ));
        }
        if let Some(v) = t.last_pass_duration_ms {
            out.push_str(&format!(
                "zerocdc_table_last_pass_duration_ms{{table=\"{tl}\"}} {v}\n"
            ));
        }
    }
    for r in &snap.routes {
        let rl = prom_escape(&r.name);
        let tname = snap
            .tables
            .iter()
            .find(|t| t.table_id == r.table_id)
            .map_or("", |t| t.name.as_str());
        let tl = prom_escape(tname);
        out.push_str(&format!(
            "zerocdc_route_held{{table=\"{tl}\",route=\"{rl}\"}} {}\n",
            u8::from(r.held_reason.is_some())
        ));
        out.push_str(&format!(
            "zerocdc_route_paused{{table=\"{tl}\",route=\"{rl}\"}} {}\n",
            u8::from(r.paused)
        ));
        out.push_str(&format!(
            "zerocdc_route_visible_items{{table=\"{tl}\",route=\"{rl}\"}} {}\n",
            r.visible_items
        ));
        out.push_str(&format!(
            "zerocdc_route_disputed_items{{table=\"{tl}\",route=\"{rl}\"}} {}\n",
            r.disputed_items
        ));
        out.push_str(&format!(
            "zerocdc_route_confirmed_drift_items{{table=\"{tl}\",route=\"{rl}\"}} {}\n",
            r.confirmed_drift_items
        ));
        out.push_str(&format!(
            "zerocdc_route_quarantined_count{{table=\"{tl}\",route=\"{rl}\"}} {}\n",
            r.quarantined_count
        ));
        out.push_str(&format!(
            "zerocdc_route_waiting_keys{{table=\"{tl}\",route=\"{rl}\"}} {}\n",
            r.waiting_keys
        ));
        out.push_str(&format!(
            "zerocdc_route_in_flight_keys{{table=\"{tl}\",route=\"{rl}\"}} {}\n",
            r.in_flight_keys
        ));
        out.push_str(&format!(
            "zerocdc_route_dirty_keys{{table=\"{tl}\",route=\"{rl}\"}} {}\n",
            r.dirty_keys
        ));
        out.push_str(&format!(
            "zerocdc_route_pending_deletions{{table=\"{tl}\",route=\"{rl}\"}} {}\n",
            r.pending_deletions
        ));
        out.push_str(&format!(
            "zerocdc_route_spent_removals{{table=\"{tl}\",route=\"{rl}\"}} {}\n",
            r.spent
        ));
        if let Some(v) = r.remaining_removal_allowance {
            out.push_str(&format!(
                "zerocdc_route_remaining_removal_allowance{{table=\"{tl}\",route=\"{rl}\"}} {v}\n"
            ));
        }
        if let Some(v) = r.estimated_convergence_ms {
            out.push_str(&format!(
                "zerocdc_route_estimated_convergence_ms{{table=\"{tl}\",route=\"{rl}\"}} {v}\n"
            ));
        }
    }
    out
}

fn format_json(value: &Value, compact: bool) -> String {
    if compact {
        serde_json::to_string(value)
    } else {
        serde_json::to_string_pretty(value)
    }
    .unwrap_or_else(|_| value.to_string())
}

#[tokio::main]
async fn main() -> ExitCode {
    let compact_fallback = std::env::args().any(|a| a == "--json");
    let args = match Args::try_parse() {
        Ok(args) => args,
        Err(e) if e.use_stderr() => {
            eprintln!(
                "{}",
                format_json(
                    &json!({"error": "invalid_command", "message": e.to_string()}),
                    compact_fallback
                )
            );
            return ExitCode::from(2);
        }
        Err(e) => {
            print!("{e}");
            return ExitCode::SUCCESS;
        }
    };
    let compact = args.json;
    match execute(args.command).await {
        Ok(Value::String(text)) => {
            print!("{text}");
            ExitCode::SUCCESS
        }
        Ok(value) => {
            println!("{}", format_json(&value, compact));
            if value.get("healthy") == Some(&Value::Bool(false))
                || value.get("ok") == Some(&Value::Bool(false))
            {
                ExitCode::FAILURE
            } else {
                ExitCode::SUCCESS
            }
        }
        Err(e) => {
            let body = json!({"error": e.code(), "message": e.to_string()});
            eprintln!("{}", format_json(&body, compact));
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zerocdc::codec::KeyKind;

    #[test]
    fn hint_stdin_parser_supports_plain_and_jsonl() -> Result<()> {
        assert_eq!(parse_hint_line("42\n", KeyKind::Int)?, vec!["42"]);
        assert_eq!(parse_hint_line(r#"{"key":"7"}"#, KeyKind::Int)?, vec!["7"]);
        assert_eq!(
            parse_hint_line(r#"{"keys":[1, "2"]}"#, KeyKind::Int)?,
            vec!["1", "2"]
        );
        assert!(parse_hint_line("  ", KeyKind::Int)?.is_empty());
        assert!(parse_hint_line(r#"{"row":{"x":1}}"#, KeyKind::Int).is_err());
        Ok(())
    }

    #[test]
    fn prometheus_renderer_emits_truth_metrics() {
        let snap = StatusSnapshot {
            healthy: true,
            tables: vec![],
            routes: vec![],
            jobs: vec![],
        };
        let out = render_prometheus(&snap);
        assert!(out.contains("zerocdc_healthy 1\n"));
    }
}
