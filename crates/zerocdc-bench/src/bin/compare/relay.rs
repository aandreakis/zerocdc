//! Single-consumer comparison relays. All changes within a batch are
//! coalesced by key, preserving the latest payload or absence.
use super::*;
use std::sync::Arc;
use std::{path::Path, time::SystemTime};
use tokio::sync::mpsc;
use zerocdc::binding::LiveAdapters;
use zerocdc::codec::KeyKind;
use zerocdc::runtime::HubRuntime;
use zerocdc::{Config, Deletes, Engine, Field, Hub, Route, Sink, SourceConfig, Table};

fn config(path: &Path, a: &Args) -> Config {
    Config {
        source: SourceConfig {
            kind: Engine::Postgres,
            url_env: "SOURCE_URL".into(),
            allow_replica: false,
            ca_cert: None,
            allow_insecure: false,
        },
        hub: Hub {
            state_dir: path.join("hub"),
            read_calls_per_second: 1000,
            bytes_per_second: u64::from(a.meter_mb) * 1_000_000,
            page_rows: a.page_rows as usize,
            ..Hub::default()
        },
        tables: vec![Table {
            name: "compare.items".into(),
            key: "id".into(),
            key_kind: KeyKind::Int,
            columns: [("payload".into(), Field::Text)].into(),
            read_calls_per_second: None,
            bytes_per_second: None,
            routes: vec![Route {
                id: "copy".into(),
                sink: Sink::Postgres,
                url_env: "PG_TARGET_URL".into(),
                target: "compare.items".into(),
                deletes: Deletes::Mirror,
                removal_limit: Some(10_000_000),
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
            }],
        }],
    }
}

fn hub_store_bytes(state_dir: &Path) -> u64 {
    ["hub.sqlite", "hub.sqlite-wal"]
        .into_iter()
        .filter_map(|f| std::fs::metadata(state_dir.join(f)).ok().map(|m| m.len()))
        .sum()
}

const LIMIT: usize = 256;
pub struct Relay {
    mode: Mode,
    reader: Client,
    target: Client,
    pub tx: mpsc::Sender<Change>,
    rx: mpsc::Receiver<Change>,
    previous: Image,
    stamp: SystemTime,
    snapshot: String,
    hub: Option<HubRuntime>,
    state_dir: std::path::PathBuf,
    ticks: u64,
    returned: u64,
    bytes: u64,
    sent: u64,
}

impl Relay {
    pub async fn new(mode: Mode, path: &Path, a: &Args) -> Result<Self> {
        let reader = match mode {
            Mode::SqlBroker => connect(BROKER, "postgres").await?,
            Mode::Outbox | Mode::XidSnapshot => connect(SOURCE, "postgres").await?,
            _ => connect(SOURCE, "observer").await?,
        };
        let (tx, rx) = mpsc::channel(4096);
        let previous = if mode == Mode::Snapshot {
            image(&reader).await?
        } else {
            Image::new()
        };
        let markers = reader
            .query_one("SELECT clock_timestamp(),pg_current_snapshot()::text", &[])
            .await?;
        let state_dir = path.join("hub");
        let hub = if mode == Mode::Zerocdc {
            Some(HubRuntime::start(config(path, a), true, Arc::new(LiveAdapters)).await?)
        } else {
            None
        };
        let mut relay = Self {
            mode,
            reader,
            target: connect(TARGET, "publisher").await?,
            tx,
            rx,
            previous,
            stamp: markers.try_get(0)?,
            snapshot: markers.try_get(1)?,
            hub,
            state_dir,
            ticks: 0,
            returned: 0,
            bytes: 0,
            sent: 0,
        };
        if mode == Mode::Zerocdc {
            relay.tick().await?;
        }
        Ok(relay)
    }

    pub async fn shutdown(self) {
        if let Some(hub) = self.hub {
            hub.shutdown().await;
        }
    }

    pub async fn cost(&self) -> Result<Value> {
        if let Some(hub) = &self.hub {
            let status = hub.status().await?;
            let sent = status.routes.first().map_or(0, |r| r.visible_items);
            return Ok(json!({
                "passes": self.ticks,
                "store_bytes": hub_store_bytes(&self.state_dir),
                "sent": sent
            }));
        }
        Ok(
            json!({"passes":self.ticks,"returned":self.returned,"payload_bytes":self.bytes,"sent":self.sent}),
        )
    }

    pub async fn tick(&mut self) -> Result<bool> {
        let mut batch = BTreeMap::new();
        let mut receipts = Vec::new();
        let mut full = false;
        match self.mode {
            Mode::Bare | Mode::Sync | Mode::Logical => return Ok(false),
            Mode::Zerocdc => {
                let status = self.hub.as_ref().ok_or("missing Hub")?.once().await?;
                if !status.healthy {
                    return Err("unhealthy Hub".into());
                }
            }
            Mode::Async => {
                for i in 0..LIMIT {
                    let Ok(change) = self.rx.try_recv() else {
                        break;
                    };
                    batch.insert(change.id, change.payload);
                    full = i + 1 == LIMIT;
                }
            }
            Mode::Snapshot => {
                let current = image(&self.reader).await?;
                self.returned += current.len() as u64;
                for (&k, v) in &current {
                    self.bytes += v.len() as u64;
                    if self.previous.get(&k) != Some(v) {
                        batch.insert(k, Some(v.clone()));
                    }
                }
                for &k in self.previous.keys() {
                    if !current.contains_key(&k) {
                        batch.insert(k, None);
                    }
                }
                self.previous = current;
            }
            Mode::Timestamp => {
                for row in self
                    .reader
                    .query(
                        "SELECT id,payload,changed FROM compare.items WHERE changed > $1",
                        &[&self.stamp],
                    )
                    .await?
                {
                    let payload: String = row.try_get(1)?;
                    self.returned += 1;
                    self.bytes += payload.len() as u64;
                    self.stamp = self.stamp.max(row.try_get(2)?);
                    batch.insert(row.try_get(0)?, Some(payload));
                }
            }
            Mode::Outbox | Mode::SqlBroker | Mode::XidSnapshot => {
                let rows = if self.mode == Mode::XidSnapshot {
                    // One READ COMMITTED statement sees exactly this snapshot.
                    // Preserve the boundary even when the delta is empty.
                    self.reader
                        .query(
                            "SELECT seq,id,payload,pg_current_snapshot()::text
                        FROM (VALUES(1)) marker LEFT JOIN compare.events
                        ON NOT pg_visible_in_snapshot(writer,$1::text::pg_snapshot)
                        ORDER BY seq",
                            &[&self.snapshot],
                        )
                        .await?
                } else {
                    self.reader
                        .query(
                            "SELECT seq,id,payload FROM compare.events ORDER BY seq LIMIT $1",
                            &[&(LIMIT as i64)],
                        )
                        .await?
                };
                for row in rows {
                    if self.mode == Mode::XidSnapshot {
                        self.snapshot = row.try_get(3)?;
                        if row.try_get::<_, Option<i64>>(0)?.is_none() {
                            continue;
                        }
                    } else {
                        receipts.push(row.try_get::<_, i64>(0)?);
                    }
                    let payload: Option<String> = row.try_get(2)?;
                    self.returned += 1;
                    self.bytes += payload.as_ref().map_or(0, |v| v.len() as u64);
                    batch.insert(row.try_get(1)?, payload);
                }
                full = receipts.len() == LIMIT;
            }
        }
        self.ticks += 1;
        if !batch.is_empty() {
            self.sent += batch.len() as u64;
            let mut ids = Vec::new();
            let mut live = Vec::new();
            let mut deleted = Vec::new();
            for (k, v) in batch {
                if let Some(value) = v {
                    ids.push(k);
                    live.push(value);
                } else {
                    deleted.push(k);
                }
            }
            if !ids.is_empty() {
                self.target
                    .execute(
                        "INSERT INTO compare.items SELECT * FROM unnest($1::bigint[],$2::text[])
                    WHERE true ON CONFLICT(id) DO UPDATE SET payload=excluded.payload",
                        &[&ids, &live],
                    )
                    .await?;
            }
            if !deleted.is_empty() {
                self.target
                    .execute(
                        "DELETE FROM compare.items WHERE id=ANY($1::bigint[])",
                        &[&deleted],
                    )
                    .await?;
            }
            if !receipts.is_empty() {
                self.reader
                    .execute(
                        "DELETE FROM compare.events WHERE seq=ANY($1::bigint[])",
                        &[&receipts],
                    )
                    .await?;
            }
        }
        Ok(full)
    }
}
