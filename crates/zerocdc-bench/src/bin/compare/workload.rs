use super::*;
use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{sync::mpsc, task::JoinSet, time::sleep_until};
use tokio_postgres::Statement;

const CLIENTS: u32 = 4;
const POLL: Duration = Duration::from_millis(10);
const PUT: &str = "INSERT INTO compare.items VALUES ($1,$2) ON CONFLICT(id) DO UPDATE SET payload=excluded.payload";
const DELETE: &str = "DELETE FROM compare.items WHERE id=$1";

pub struct Change {
    pub id: i64,
    pub payload: Option<String>,
}

impl Change {
    pub fn put(id: i64, payload: String) -> Self {
        Self {
            id,
            payload: Some(payload),
        }
    }
    pub fn delete(id: i64) -> Self {
        Self { id, payload: None }
    }
}

enum Forward {
    None,
    Sync(Client, Statement, Statement),
    Broker(Client, Statement),
    Channel(mpsc::Sender<Change>),
}

pub struct Writer {
    pub source: Client,
    put: Statement,
    delete: Statement,
    route: Forward,
}

impl Writer {
    pub async fn new(mode: Mode, relay: &Relay) -> Result<Self> {
        let source = connect(SOURCE, "postgres").await?;
        let (put, delete) = match mode {
            Mode::Outbox | Mode::XidSnapshot => (
                "WITH written AS (INSERT INTO compare.items VALUES ($1,$2)
                  ON CONFLICT(id) DO UPDATE SET payload=excluded.payload RETURNING id,payload)
                  INSERT INTO compare.events(id,payload) SELECT id,payload FROM written",
                "WITH removed AS (DELETE FROM compare.items WHERE id=$1 RETURNING id)
                  INSERT INTO compare.events(id) SELECT id FROM removed",
            ),
            Mode::Timestamp => (
                "INSERT INTO compare.items(id,payload) VALUES ($1,$2)
                  ON CONFLICT(id) DO UPDATE SET payload=excluded.payload,changed=excluded.changed",
                DELETE,
            ),
            _ => (PUT, DELETE),
        };
        let route = match mode {
            Mode::Sync => {
                let target = connect(TARGET, "publisher").await?;
                let p = target.prepare(PUT).await?;
                let d = target.prepare(DELETE).await?;
                Forward::Sync(target, p, d)
            }
            Mode::SqlBroker => {
                let broker = connect(BROKER, "postgres").await?;
                let stmt = broker
                    .prepare("INSERT INTO compare.events(id,payload) VALUES ($1,$2)")
                    .await?;
                Forward::Broker(broker, stmt)
            }
            Mode::Async => Forward::Channel(relay.tx.clone()),
            _ => Forward::None,
        };
        let put = source.prepare(put).await?;
        let delete = source.prepare(delete).await?;
        Ok(Self {
            source,
            put,
            delete,
            route,
        })
    }

    pub async fn mutate(&self, c: &Change) -> Result<()> {
        let rows = if let Some(v) = &c.payload {
            self.source.execute(&self.put, &[&c.id, v]).await?
        } else {
            self.source.execute(&self.delete, &[&c.id]).await?
        };
        if rows != 1 {
            return Err("expected one mutation".into());
        }
        Ok(())
    }

    pub async fn forward(&self, c: Change) -> Result<()> {
        match &self.route {
            Forward::None => {}
            Forward::Sync(target, p, d) => {
                if let Some(v) = c.payload {
                    target.execute(p, &[&c.id, &v]).await?;
                } else {
                    target.execute(d, &[&c.id]).await?;
                }
            }
            Forward::Broker(broker, stmt) => {
                broker.execute(stmt, &[&c.id, &c.payload]).await?;
            }
            Forward::Channel(tx) => tx.send(c).await.map_err(|_| "async consumer lost")?,
        }
        Ok(())
    }

    pub async fn write(&self, c: Change) -> Result<()> {
        self.mutate(&c).await?;
        self.forward(c).await
    }
}

pub(super) fn percentiles(mut v: Vec<u64>) -> Value {
    v.sort_unstable();
    let rank = |p: usize| {
        v.get((v.len() * p).div_ceil(100).saturating_sub(1))
            .copied()
    };
    json!({"samples":v.len(),"p50":rank(50usize),"p95":rank(95),"p99":rank(99),"max":v.last()})
}

#[derive(Default)]
struct Sample {
    response: Vec<u64>,
    service: Vec<u64>,
    in_window: usize,
    source_errors: usize,
    probe_source_errors: usize,
    forward_errors: usize,
    deletes: usize,
    inserts: usize,
    keys: BTreeSet<i64>,
    end: Option<Instant>,
}

#[derive(Clone, Copy)]
struct Plan {
    start: Instant,
    rate: u32,
    seconds: u32,
    rows: u32,
    width: u32,
    inside: bool,
    offset: u32,
    stream: u32,
}

impl Plan {
    fn probe_phase(self) -> u32 {
        self.stream % 4 * 25
    }
}

// Larger than every allowed request index. A settled insertion has its
// own offset within a gap and cannot collide with an existing key.
pub(super) const STRIDE: i64 = 2_000_000;

fn probe_key(i: u32, rows: u32, inside: bool, hash: u64) -> i64 {
    if inside {
        (1 + (hash % u64::from(rows - 1)) as i64) * STRIDE + i64::from(i) + 1
    } else {
        i64::from(rows + i + 1)
    }
}

// SplitMix64 mixer with the request index as input. Each lane owns its keys
// so two clients cannot independently reorder writes for the same row.
fn mix(i: u32, stream: u32) -> u64 {
    let mut z = (u64::from(i) | (u64::from(stream) << 32)).wrapping_add(0x9e3779b97f4a7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
    z ^ (z >> 31)
}

struct Probe {
    key: i64,
    expected: String,
    due: Instant,
    committed: Instant,
    start: Instant,
}

struct Lane {
    writer: Writer,
    id: u32,
    absent: BTreeSet<i64>,
}

async fn drive(
    mut lane: Lane,
    plan: Plan,
    probes: Option<mpsc::UnboundedSender<Probe>>,
) -> Result<(Sample, Lane)> {
    let mut sample = Sample::default();
    let w = &lane.writer;
    let absent = &mut lane.absent;
    let until = plan.start + Duration::from_secs(plan.seconds.into());
    for i in (lane.id..plan.rate * plan.seconds).step_by(CLIENTS as usize) {
        let index = plan.offset + i;
        let r = mix(index, plan.stream);
        let probe = i % 101 == plan.probe_phase();
        let slots = plan.rows / CLIENTS;
        let range = if r % 10 < 8 { slots / 10 } else { slots };
        let key = if probe {
            probe_key(index, plan.rows, plan.inside, r)
        } else {
            i64::from(1 + lane.id + CLIENTS * ((r >> 8) % u64::from(range)) as u32)
                * if plan.inside { STRIDE } else { 1 }
        };
        let insert = probe || absent.contains(&key);
        let delete = !insert && (r >> 40).is_multiple_of(10);
        let change = if delete {
            Change::delete(key)
        } else {
            Change::put(
                key,
                format!("order-{index:0width$}", width = plan.width as usize - 6),
            )
        };
        let due =
            plan.start + Duration::from_nanos(u64::from(i) * 1_000_000_000 / u64::from(plan.rate));
        if due > Instant::now() {
            sleep_until(due).await;
        }
        let issued = Instant::now();
        if w.mutate(&change).await.is_err() {
            sample.source_errors += 1;
            sample.probe_source_errors += usize::from(probe);
            sample.end = Some(Instant::now());
            continue;
        }
        let committed = Instant::now();
        if probe && let (Some(tx), Some(payload)) = (&probes, &change.payload) {
            tx.send(Probe {
                key,
                expected: payload.clone(),
                due,
                committed,
                start: plan.start,
            })
            .map_err(|_| "probe reader lost")?;
        }
        let success = w.forward(change).await.is_ok();
        let completed = Instant::now();
        sample.end = Some(completed);
        sample.keys.insert(key);
        if delete {
            sample.deletes += 1;
            absent.insert(key);
        }
        if insert {
            sample.inserts += 1;
            absent.remove(&key);
        }
        if success {
            sample.in_window += usize::from(completed <= until);
            sample.response.push((completed - due).as_micros() as u64);
            sample.service.push((completed - issued).as_micros() as u64);
        } else {
            sample.forward_errors += 1;
        }
    }
    Ok((sample, lane))
}

async fn sample_reader(
    reader: Arc<Client>,
    mut rx: mpsc::UnboundedReceiver<Probe>,
    study: bool,
) -> Result<Value> {
    let mut pending = BTreeMap::new();
    let mut trace = Vec::new();
    let mut visible = Vec::new();
    let mut scheduled = Vec::new();
    let mut closed = None;
    loop {
        while let Ok(probe) = rx.try_recv() {
            pending.insert(probe.key, probe);
        }
        if rx.is_closed() && rx.is_empty() {
            let end = closed.get_or_insert_with(Instant::now);
            if pending.is_empty() || end.elapsed() > Duration::from_secs(5) {
                break;
            }
        }
        if !pending.is_empty() {
            let ids: Vec<i64> = pending.keys().copied().collect();
            let rows = reader
                .query(
                    "SELECT id,payload FROM compare.items WHERE id=ANY($1::bigint[])",
                    &[&ids],
                )
                .await?;
            let seen = Instant::now();
            for row in rows {
                let k: i64 = row.try_get(0)?;
                let probe = pending.remove(&k).ok_or("unexpected probe")?;
                if probe.expected != row.try_get::<_, String>(1)? {
                    return Err("incorrect settled probe".into());
                }
                let lag = (seen - probe.committed).as_micros() as u64;
                if study {
                    trace.push([(probe.committed - probe.start).as_micros() as u64, lag]);
                }
                visible.push(lag);
                scheduled.push((seen - probe.due).as_micros() as u64);
            }
        }
        sleep(POLL).await;
    }
    let mut report = json!({"unresolved":pending.len(),"observed_us":percentiles(visible),"scheduled_us":percentiles(scheduled)});
    if study {
        report
            .as_object_mut()
            .ok_or("invalid probe report")?
            .insert("trace_us".into(), json!(trace));
    }
    Ok(report)
}

async fn wal(c: &Client) -> Result<i64> {
    Ok(c.query_one(
        "SELECT (pg_current_wal_insert_lsn()-'0/0'::pg_lsn)::bigint",
        &[],
    )
    .await?
    .try_get(0)?)
}

async fn storage(c: &Client) -> Result<i64> {
    Ok(c.query_one(
        "SELECT COALESCE(sum(pg_total_relation_size(oid)),0)::bigint
        FROM pg_class WHERE relnamespace='compare'::regnamespace AND relkind='r'",
        &[],
    )
    .await?
    .try_get(0)?)
}

pub async fn measure(
    f: &Fixture,
    mode: Mode,
    relay: &mut Relay,
    a: &Args,
    rate: u32,
) -> Result<Value> {
    let mut lanes = Vec::new();
    for id in 0..CLIENTS {
        lanes.push(Lane {
            writer: Writer::new(mode, relay).await?,
            id,
            absent: BTreeSet::new(),
        });
    }
    let observer = if mode == Mode::Bare {
        None
    } else {
        Some(Arc::new(
            connect(TARGET, if a.study { "observer" } else { "publisher" }).await?,
        ))
    };
    let mut clients = Clients { lanes, observer };
    let mut plan = Plan {
        start: Instant::now(),
        rate,
        seconds: a.seconds,
        rows: a.rows,
        width: a.width,
        inside: a.inside,
        offset: 0,
        stream: a.stream,
    };
    let warmup = if let Some(seconds) = a.warmup_seconds {
        let warm = window(f, mode, relay, a, &mut clients, Plan { seconds, ..plan }).await?;
        // Retain the final image, absent keys and prepared sessions. A new
        // index range makes every timed probe a genuinely new insertion.
        plan.offset = rate * seconds;
        if warm.get("completed") != Some(&json!(plan.offset))
            || warm.pointer("/settled/exact") != Some(&json!(true))
            || warm.pointer("/visibility/unresolved") != Some(&json!(0))
            || warm
                .pointer("/relay/passes")
                .and_then(Value::as_u64)
                .is_none_or(|n| n < 3)
        {
            return Err(format!("incomplete loaded warmup {warm}").into());
        }
        Some(warm)
    } else {
        None
    };
    let mut run = window(f, mode, relay, a, &mut clients, plan).await?;
    if let Some(record) = warmup {
        run.as_object_mut()
            .ok_or("invalid measurement")?
            .insert("warmup".into(), record);
    }
    Ok(run)
}

struct Clients {
    lanes: Vec<Lane>,
    observer: Option<Arc<Client>>,
}

async fn window(
    f: &Fixture,
    mode: Mode,
    relay: &mut Relay,
    a: &Args,
    clients: &mut Clients,
    mut plan: Plan,
) -> Result<Value> {
    let rate = plan.rate;
    let (tx, rx) = mpsc::unbounded_channel();
    let reader = clients
        .observer
        .as_ref()
        .map(|c| tokio::spawn(sample_reader(c.clone(), rx, a.study)));
    let accounting = if a.study {
        Some(study::Start::record(&f.source).await?)
    } else {
        None
    };
    let before = relay.cost().await?;
    let lsn = wal(&f.source).await?;
    plan.start = Instant::now() + Duration::from_millis(20);
    let mut jobs = JoinSet::new();
    for lane in clients.lanes.drain(..) {
        jobs.spawn(drive(lane, plan, reader.as_ref().map(|_| tx.clone())));
    }
    drop(tx);
    let done = Arc::new(AtomicBool::new(false));
    let signal = done.clone();
    let app = async move {
        let mut total = Sample::default();
        while let Some(task) = jobs.join_next().await {
            let (s, lane) = task??;
            clients.lanes.push(lane);
            total.keys.extend(s.keys);
            total.service.extend(s.service);
            total.response.extend(s.response);
            total.in_window += s.in_window;
            total.deletes += s.deletes;
            total.inserts += s.inserts;
            total.source_errors += s.source_errors;
            total.probe_source_errors += s.probe_source_errors;
            total.forward_errors += s.forward_errors;
            total.end = total.end.max(s.end);
        }
        signal.store(true, Ordering::Release);
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(total)
    };
    let background = async {
        if a.study {
            return study::relay_loop(relay, plan.start, a.interval_ms, &done).await;
        }
        sleep_until(plan.start).await;
        loop {
            let final_pass = done.load(Ordering::Acquire);
            let full = relay.tick().await?;
            if final_pass && !full {
                break;
            }
            if !full {
                sleep(POLL).await;
            }
        }
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(Value::Null)
    };
    let (s, cadence) = tokio::try_join!(app, background)?;
    let cpu_end = a.study.then(study::client_ns);
    let elapsed = s.end.ok_or("no attempts")? - plan.start;
    let oracle = if mode == Mode::Bare {
        Value::Null
    } else {
        reader_cut(f, mode == Mode::Logical, true).await?
    };
    let verified = s
        .end
        .map(|t| t.elapsed().as_micros())
        .filter(|_| mode != Mode::Bare);
    let wal_bytes = wal(&f.source).await? - lsn;
    let visibility = if let Some(r) = reader {
        r.await??
    } else {
        Value::Null
    };
    let after = relay.cost().await?;
    let mut costs = serde_json::Map::new();
    for (k, v) in after.as_object().ok_or("missing costs")? {
        if let Some(end) = v.as_u64() {
            let start = before
                .get(k)
                .and_then(Value::as_u64)
                .ok_or("missing initial counter")?;
            costs.insert(
                k.clone(),
                json!(if k == "store_bytes" { end } else { end - start }),
            );
        }
    }
    let counters = if matches!(mode, Mode::Bare | Mode::Logical | Mode::Sync) {
        Value::Null
    } else {
        Value::Object(costs)
    };
    let mut run = json!({"rate":rate,"seconds":plan.seconds,"offered":rate*plan.seconds,"completed":s.response.len(),
        "source_errors":s.source_errors,"probe_source_errors":s.probe_source_errors,"second_write_errors":s.forward_errors,
        "completed_in_window":s.in_window,"elapsed_us":elapsed.as_micros(),
        "achieved_per_second":s.response.len() as f64/elapsed.as_secs_f64().max(plan.seconds.into()),
        "response_us":percentiles(s.response),"service_us":percentiles(s.service),
        "distinct":s.keys.len(),"inserts":s.inserts,"deletes":s.deletes,
        "visibility":visibility,"settled":oracle,"verification_us":verified,
        "cluster_wal_bytes":wal_bytes,"source_table_bytes":storage(&f.source).await?,
        "target_table_bytes":storage(&f.target).await?,"broker_table_bytes":storage(&f.broker).await?,
        "relay":counters});
    if let (Some(start), Some(end)) = (accounting, cpu_end) {
        let measurements = start.finish(&f.source, end).await?;
        run.as_object_mut().ok_or("invalid run report")?.insert(
            "study".into(),
            json!({"cadence":cadence, "stream":plan.stream,"offset":plan.offset,"probe_phase":plan.probe_phase(),"inside":a.inside, "interval_ms":a.interval_ms,
            "page_rows":a.page_rows,"meter_mb":a.meter_mb, "resources":measurements}),
        );
    }
    Ok(run)
}
