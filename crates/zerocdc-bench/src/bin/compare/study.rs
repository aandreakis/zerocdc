//! Extra observations for the isolated visibility experiment. The same
//! workload and independent reader also drive the ten-method comparison.
use super::*;
use rustix::time::{ClockId, clock_gettime};
use std::process::Command;

pub fn client_ns() -> i128 {
    let t = clock_gettime(ClockId::ProcessCPUTime);
    i128::from(t.tv_sec) * 1_000_000_000 + i128::from(t.tv_nsec)
}

struct Cpu {
    hz: u64,
    ticks: BTreeMap<i32, u64>,
}

async fn observer_cpu(c: &Client) -> Result<Cpu> {
    let container = env::var("ZCDC_VISIBILITY_CONTAINER")?;
    if container.len() != 64 || !container.bytes().all(|c| c.is_ascii_hexdigit()) {
        return Err("expected the isolated PostgreSQL fixture".into());
    }
    let backends = c.query(
        "SELECT pid FROM pg_stat_activity WHERE usename='observer' AND datname=current_database()
          AND backend_type='client backend' ORDER BY pid", &[]).await?;
    let mut cmd = Command::new("docker");
    cmd.args([
        "exec",
        &container,
        "sh",
        "-ec",
        "getconf CLK_TCK; cat \"$@\"",
        "sh",
    ]);
    let mut pids = Vec::new();
    for row in backends {
        let pid: i32 = row.try_get(0)?;
        cmd.arg(format!("/proc/{pid}/stat"));
        pids.push(pid);
    }
    if pids.is_empty() {
        return Err("no observer backend".into());
    }
    let output = cmd.output()?;
    if !output.status.success() {
        return Err("observer CPU measurement failed".into());
    }
    let raw = String::from_utf8(output.stdout)?;
    let mut lines = raw.lines();
    let hz = lines.next().ok_or("no clock rate")?.parse::<u64>()?;
    let mut ticks = BTreeMap::new();
    for pid in pids {
        let line = lines.next().ok_or("observer disappeared")?;
        if !line.starts_with(&format!("{pid} (")) {
            return Err("expected observer process".into());
        }
        // Fields after the process name begin at field 3. User and system
        // time are fields 14 and 15, each in units of the guest clock.
        let mut fields = line
            .rsplit_once(')')
            .ok_or("malformed stat")?
            .1
            .split_whitespace()
            .skip(11);
        let user: u64 = fields.next().ok_or("no user time")?.parse()?;
        let system: u64 = fields.next().ok_or("no system time")?.parse()?;
        ticks.insert(pid, user + system);
    }
    if hz == 0 || lines.next().is_some() {
        return Err("invalid observer clock".into());
    }
    Ok(Cpu { hz, ticks })
}

const SUMMARY: &str = r#"
WITH groups AS (
    SELECT CASE WHEN userid='observer'::regrole THEN 'source' ELSE 'target' END AS side,
      CASE
        WHEN query ILIKE '%pg_control_system()%' THEN 'catalog'
        WHEN query ILIKE '%pg_is_in_recovery()%' THEN 'primary'
        WHEN query ILIKE '%guard LEFT JOIN ONLY%' THEN 'lookup'
        WHEN query ILIKE '%FROM ONLY % BETWEEN % DESC %' THEN 'upper'
        WHEN query ILIKE '%FROM ONLY % BETWEEN %' THEN 'page'
        WHEN query ILIKE 'SELECT id,payload FROM compare.items' THEN 'snapshot'
        WHEN query ILIKE 'SELECT % FROM ONLY % LIMIT %' THEN 'pin'
        WHEN query ILIKE 'INSERT %' THEN 'upsert'
        WHEN query ILIKE 'DELETE %' THEN 'delete'
        WHEN query ILIKE 'SELECT % FROM ONLY %' THEN 'readback'
        ELSE 'other' END AS kind,
      calls,plans,total_plan_time,total_exec_time,rows,shared_blks_hit,shared_blks_read
    FROM pg_stat_statements
    WHERE toplevel AND
      ((userid='observer'::regrole AND dbid=(SELECT oid FROM pg_database WHERE datname='demo'))
       OR (userid='publisher'::regrole AND dbid=(SELECT oid FROM pg_database WHERE datname='compare_target')))
), sums AS (
    SELECT side,kind,sum(calls) AS calls,sum(plans) AS plans,sum(rows) AS returned,
      round(sum(total_plan_time)*1000) AS plan_us,round(sum(total_exec_time)*1000) AS exec_us,
      sum(shared_blks_hit) AS hits,sum(shared_blks_read) AS reads
    FROM groups GROUP BY side,kind
)
SELECT coalesce(json_agg(sums ORDER BY side,kind),'[]') FROM sums
"#;

pub struct Start {
    server: Cpu,
    client: i128,
}

impl Start {
    pub async fn record(c: &Client) -> Result<Self> {
        let server = observer_cpu(c).await?;
        c.query_one("SELECT pg_stat_statements_reset()", &[])
            .await?;
        #[cfg(feature = "bench-clocks")]
        zerocdc::bench_clocks::take();
        Ok(Self {
            server,
            client: client_ns(),
        })
    }

    pub async fn finish(self, c: &Client, end: i128) -> Result<Value> {
        let cpu = observer_cpu(c).await?;
        if cpu.hz != self.server.hz || cpu.ticks.keys().ne(self.server.ticks.keys()) {
            return Err("observer sessions changed during measurement".into());
        }
        let server_ticks =
            cpu.ticks.values().sum::<u64>() - self.server.ticks.values().sum::<u64>();
        let sql: Value = c.query_one(SUMMARY, &[]).await?.try_get(0)?;
        #[cfg(feature = "bench-clocks")]
        let clocks = zerocdc::bench_clocks::take();
        #[cfg(not(feature = "bench-clocks"))]
        let clocks = Value::Null;
        Ok(
            json!({"client_cpu_ns":end-self.client, "observer_ticks":server_ticks,
            "ticks_per_second":cpu.hz, "sql":sql, "clocks":clocks}),
        )
    }
}

/// Release at fixed start intervals. An overrun delays the next start,
/// never opening a burst of catch-up passes. Include one final quiet pass.
pub async fn relay_loop(
    relay: &mut Relay,
    start: Instant,
    interval: u32,
    done: &std::sync::atomic::AtomicBool,
) -> Result<Value> {
    let mut previous = None;
    let mut starts = Vec::new();
    let mut gaps = Vec::new();
    let mut elapsed = Vec::new();
    let mut next = start;
    loop {
        tokio::time::sleep_until(next).await;
        let drain = done.load(std::sync::atomic::Ordering::Acquire);
        let began = Instant::now();
        starts.push(began.duration_since(start).as_micros() as u64);
        if let Some(t) = previous {
            gaps.push(began.duration_since(t).as_micros() as u64);
        }
        if relay.tick().await? {
            return Err("expected a scan, not a queue consumer".into());
        }
        let finished = Instant::now();
        let work = finished.duration_since(began).as_micros() as u64;
        if drain {
            return Ok(json!({"pass_us":workload::percentiles(elapsed),
                "starts_us":starts, "start_gap_us":workload::percentiles(gaps), "drain_us":work,
                "span_us":finished.duration_since(start).as_micros()}));
        }
        elapsed.push(work);
        previous = Some(began);
        next = if interval == 0 {
            finished + Duration::from_millis(10)
        } else {
            began + Duration::from_millis(interval.into())
        };
    }
}
