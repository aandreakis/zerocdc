//! Independent per-route async delivery worker driven by `tokio::sync::Notify` / `mpsc`.

use crate::binding::AdapterFactory;
use crate::codec::{CompiledRoute, Key, KeyKind, Row};
use crate::config::{Route, Table};
use crate::store::{PreparedBatch, StoreHandle, now_ms, ops::BatchOutcome};
use crate::{ApplyOutcome, Error, Result, Target};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinHandle;

/// Owned configuration update pushed through an acknowledged `RouteWorker` reload barrier.
pub struct WorkerConfigUpdate {
    pub compiled: CompiledRoute,
    pub table_cfg: Table,
    pub route_cfg: Route,
    pub reply: oneshot::Sender<()>,
}

/// Messages accepted by a `RouteWorker`.
pub enum WorkerCmd {
    Wake {
        urgent: bool,
    },
    ListKeys {
        after: Option<Key>,
        high: Option<Key>,
        limit: usize,
        first_page: bool,
        reply: oneshot::Sender<Result<Vec<Key>>>,
    },
    Lookup {
        keys: Vec<Key>,
        reply: oneshot::Sender<Result<BTreeMap<Key, Row>>>,
    },
    UpdateConfig(Box<WorkerConfigUpdate>),
    SetPaused(bool),
    Quiesce {
        reply: oneshot::Sender<()>,
    },
    Resume,
    Reconnect,
    Shutdown,
}

/// Notifications sent from a `RouteWorker` back to its owning `TableActor`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkerNotice {
    DirtyKeys { route_id: i64 },
    RecoverRoute { route_id: i64 },
    Drained { route_id: i64 },
}

/// Cloneable handle to interact with one running `RouteWorker`.
#[derive(Clone)]
pub struct RouteWorkerHandle {
    tx: mpsc::Sender<WorkerCmd>,
    wake: Arc<Notify>,
    shutdown_flag: Arc<AtomicBool>,
}

impl RouteWorkerHandle {
    pub fn wake(&self, urgent: bool) {
        if urgent {
            let _ = self.tx.try_send(WorkerCmd::Wake { urgent: true });
        }
        self.wake.notify_one();
    }

    pub fn list_keys(
        &self,
        after: Option<Key>,
        high: Option<Key>,
        limit: usize,
        first_page: bool,
    ) -> oneshot::Receiver<Result<Vec<Key>>> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.try_send(WorkerCmd::ListKeys {
            after,
            high,
            limit,
            first_page,
            reply,
        });
        self.wake.notify_one();
        rx
    }

    pub fn lookup(&self, keys: Vec<Key>) -> oneshot::Receiver<Result<BTreeMap<Key, Row>>> {
        let (reply, rx) = oneshot::channel();
        let _ = self.tx.try_send(WorkerCmd::Lookup { keys, reply });
        self.wake.notify_one();
        rx
    }

    pub async fn set_paused(&self, paused: bool) {
        let _ = tokio::time::timeout(
            Duration::from_secs(5),
            self.tx.send(WorkerCmd::SetPaused(paused)),
        )
        .await;
        self.wake.notify_one();
    }

    pub async fn update_config(
        &self,
        compiled: CompiledRoute,
        table_cfg: Table,
        route_cfg: Route,
    ) -> Result<()> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(WorkerCmd::UpdateConfig(Box::new(WorkerConfigUpdate {
                compiled,
                table_cfg,
                route_cfg,
                reply,
            })))
            .await
            .map_err(|_| Error::Unavailable {
                msg: "route worker stopped during reload".into(),
                retry_after_ms: None,
            })?;
        self.wake.notify_one();
        rx.await.map_err(|_| Error::Unavailable {
            msg: "route worker dropped reload barrier".into(),
            retry_after_ms: None,
        })
    }

    pub async fn quiesce(&self) -> Result<()> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(WorkerCmd::Quiesce { reply })
            .await
            .map_err(|_| Error::Unavailable {
                msg: "route worker stopped during quiesce".into(),
                retry_after_ms: None,
            })?;
        self.wake.notify_one();
        rx.await.map_err(|_| Error::Unavailable {
            msg: "route worker dropped quiesce barrier".into(),
            retry_after_ms: None,
        })
    }

    pub fn resume(&self) {
        let _ = self.tx.try_send(WorkerCmd::Resume);
        self.wake.notify_one();
    }

    pub fn reconnect(&self) {
        let _ = self.tx.try_send(WorkerCmd::Reconnect);
        self.wake.notify_one();
    }

    pub fn shutdown(&self) {
        self.shutdown_flag.store(true, Ordering::Release);
        let _ = self.tx.try_send(WorkerCmd::Shutdown);
        self.wake.notify_one();
    }

    pub async fn shutdown_async(&self) {
        self.shutdown_flag.store(true, Ordering::Release);
        let _ =
            tokio::time::timeout(Duration::from_secs(5), self.tx.send(WorkerCmd::Shutdown)).await;
        self.wake.notify_one();
    }
}

pub struct RouteWorkerInit {
    pub store: StoreHandle,
    pub factory: Arc<dyn AdapterFactory>,
    pub table_cfg: Table,
    pub route_cfg: Route,
    pub compiled: CompiledRoute,
    pub key_kind: KeyKind,
    pub page_rows: usize,
    pub target_lineage: String,
    pub initial_target: Option<Box<dyn Target>>,
    pub table_notice: mpsc::Sender<WorkerNotice>,
    pub job_notify: Arc<Notify>,
}

struct WorkerState {
    factory: Arc<dyn AdapterFactory>,
    table_cfg: Table,
    route_cfg: Route,
    compiled: CompiledRoute,
    expected_lineage: String,
    target: Option<Box<dyn Target>>,
    retry_attempt: u32,
    urgent_pending: bool,
    quiesced: bool,
    paused: bool,
    coalesce_deadline: Option<tokio::time::Instant>,
    /// Outcome persistence barrier: retries committing outcome before any subsequent apply.
    pending_commit: Option<(PreparedBatch, BatchOutcome)>,
}

impl WorkerState {
    async fn reconnect(&mut self) -> Result<()> {
        let mut t = self
            .factory
            .open_target(&self.route_cfg, &self.table_cfg)
            .await?;
        let id = t.qualify().await?;
        if id.lineage != self.expected_lineage {
            return Err(Error::Hold(format!(
                "route {:?}: target lineage changed on reconnect",
                self.route_cfg.id
            )));
        }
        self.target = Some(t);
        self.retry_attempt = 0;
        Ok(())
    }

    async fn list_keys(
        &mut self,
        after: Option<Key>,
        high: Option<Key>,
        limit: usize,
        first_page: bool,
    ) -> Result<Vec<Key>> {
        if self.target.is_none() {
            self.reconnect().await?;
        }
        let Some(t) = self.target.as_mut() else {
            return Err(Error::Unavailable {
                msg: "target disconnected".into(),
                retry_after_ms: Some(100),
            });
        };
        t.keys(after.as_ref(), high.as_ref(), limit, first_page)
            .await
    }

    async fn lookup(&mut self, keys: &[Key]) -> Result<BTreeMap<Key, Row>> {
        if self.target.is_none() {
            self.reconnect().await?;
        }
        let Some(t) = self.target.as_mut() else {
            return Err(Error::Unavailable {
                msg: "target disconnected".into(),
                retry_after_ms: Some(100),
            });
        };
        t.lookup(keys).await
    }

    async fn handle_cmd(&mut self, cmd: WorkerCmd) -> bool {
        match cmd {
            WorkerCmd::Wake { urgent } => {
                if urgent {
                    self.urgent_pending = true;
                    self.coalesce_deadline = None;
                }
                false
            }
            WorkerCmd::UpdateConfig(upd) => {
                let WorkerConfigUpdate {
                    compiled,
                    table_cfg,
                    route_cfg,
                    reply,
                } = *upd;
                self.compiled = compiled;
                self.table_cfg = table_cfg;
                self.route_cfg = route_cfg;
                self.coalesce_deadline = None;
                let _ = reply.send(());
                false
            }
            WorkerCmd::SetPaused(p) => {
                self.paused = p;
                false
            }
            WorkerCmd::Quiesce { reply } => {
                self.quiesced = true;
                let _ = reply.send(());
                false
            }
            WorkerCmd::Resume => {
                self.quiesced = false;
                false
            }
            WorkerCmd::Reconnect => {
                self.target = None;
                self.retry_attempt = 0;
                false
            }
            WorkerCmd::ListKeys {
                after,
                high,
                limit,
                first_page,
                reply,
            } => {
                let res = self.list_keys(after, high, limit, first_page).await;
                let _ = reply.send(res);
                false
            }
            WorkerCmd::Lookup { keys, reply } => {
                let res = self.lookup(&keys).await;
                let _ = reply.send(res);
                false
            }
            WorkerCmd::Shutdown => true,
        }
    }

    async fn wait_idle(&mut self, rx: &mut mpsc::Receiver<WorkerCmd>, wake: &Arc<Notify>) -> bool {
        tokio::select! {
            maybe_cmd = rx.recv() => match maybe_cmd {
                Some(cmd) => self.handle_cmd(cmd).await,
                None => true,
            },
            () = wake.notified() => false,
        }
    }

    async fn wait_for(
        &mut self,
        rx: &mut mpsc::Receiver<WorkerCmd>,
        wake: &Arc<Notify>,
        dur: Duration,
    ) -> bool {
        tokio::select! {
            maybe_cmd = rx.recv() => match maybe_cmd {
                Some(cmd) => self.handle_cmd(cmd).await,
                None => true,
            },
            () = wake.notified() => false,
            () = tokio::time::sleep(dur) => false,
        }
    }
}

fn backoff_ms(attempt: u32, retry_after_ms: Option<u64>) -> u64 {
    if let Some(hint) = retry_after_ms {
        return hint.clamp(10, 60_000);
    }
    let exp = 100u64.saturating_mul(1u64.checked_shl(attempt.min(9)).unwrap_or(512));
    let capped = exp.min(60_000);
    let jitter = now_ms() % (capped / 4).max(1);
    capped.saturating_add(jitter).min(60_000)
}

pub fn spawn_route_worker(init: RouteWorkerInit) -> (RouteWorkerHandle, JoinHandle<()>) {
    let (tx, rx) = mpsc::channel(64);
    let wake = Arc::new(Notify::new());
    let shutdown_flag = Arc::new(AtomicBool::new(false));
    let handle = RouteWorkerHandle {
        tx,
        wake: wake.clone(),
        shutdown_flag: shutdown_flag.clone(),
    };
    let task = tokio::spawn(run_worker(init, rx, wake, shutdown_flag));
    (handle, task)
}

async fn flush_pending_commit(
    store: &StoreHandle,
    st: &mut WorkerState,
    table_notice: &mpsc::Sender<WorkerNotice>,
    job_notify: &Arc<Notify>,
    page_rows: usize,
    waiting_count: usize,
) -> Result<()> {
    let Some((batch, outcome)) = st.pending_commit.clone() else {
        return Ok(());
    };
    let route = st.compiled.clone();
    let info = store
        .commit_batch_outcome(route, batch, outcome.clone(), now_ms())
        .await?;
    st.pending_commit = None;
    st.retry_attempt = 0;
    if info.stale {
        return Ok(());
    }
    match outcome {
        BatchOutcome::Confirmed => {
            let _ = table_notice.try_send(WorkerNotice::Drained {
                route_id: st.compiled.route_id,
            });
            job_notify.notify_waiters();
            if waiting_count <= page_rows {
                st.urgent_pending = false;
            }
        }
        BatchOutcome::Disputed { .. } | BatchOutcome::Mixed { .. } => {
            let _ = table_notice.try_send(WorkerNotice::DirtyKeys {
                route_id: st.compiled.route_id,
            });
            let _ = table_notice.try_send(WorkerNotice::RecoverRoute {
                route_id: st.compiled.route_id,
            });
            let _ = table_notice.try_send(WorkerNotice::Drained {
                route_id: st.compiled.route_id,
            });
            job_notify.notify_waiters();
        }
        BatchOutcome::PartialQuarantined { .. } => {
            let _ = table_notice.try_send(WorkerNotice::Drained {
                route_id: st.compiled.route_id,
            });
            job_notify.notify_waiters();
        }
        BatchOutcome::BeforeEffect | BatchOutcome::BeforeEffectHold { .. } => {
            job_notify.notify_waiters();
        }
        BatchOutcome::MaybeApplied | BatchOutcome::MaybeAppliedHold { .. } => {
            let _ = table_notice.try_send(WorkerNotice::RecoverRoute {
                route_id: st.compiled.route_id,
            });
            job_notify.notify_waiters();
        }
    }
    Ok(())
}

async fn run_worker(
    init: RouteWorkerInit,
    mut rx: mpsc::Receiver<WorkerCmd>,
    wake: Arc<Notify>,
    shutdown_flag: Arc<AtomicBool>,
) {
    let RouteWorkerInit {
        store,
        factory,
        table_cfg,
        route_cfg,
        compiled,
        key_kind,
        page_rows,
        target_lineage,
        initial_target,
        table_notice,
        job_notify,
    } = init;
    let mut st = WorkerState {
        factory,
        table_cfg,
        route_cfg,
        compiled,
        expected_lineage: target_lineage,
        target: initial_target,
        retry_attempt: 0,
        urgent_pending: false,
        quiesced: false,
        paused: false,
        coalesce_deadline: None,
        pending_commit: None,
    };

    loop {
        if shutdown_flag.load(Ordering::Acquire) {
            return;
        }
        while let Ok(cmd) = rx.try_recv() {
            if st.handle_cmd(cmd).await {
                return;
            }
        }
        if shutdown_flag.load(Ordering::Acquire) {
            return;
        }

        // Outcome persistence barrier: never dispatch another batch while an outcome is uncommitted.
        if st.pending_commit.is_some() {
            if let Err(_e) =
                flush_pending_commit(&store, &mut st, &table_notice, &job_notify, page_rows, 0)
                    .await
            {
                let delay = Duration::from_millis(backoff_ms(st.retry_attempt, None));
                st.retry_attempt = st.retry_attempt.saturating_add(1);
                if st.wait_for(&mut rx, &wake, delay).await {
                    return;
                }
            }
            continue;
        }

        if st.quiesced {
            if st.wait_idle(&mut rx, &wake).await {
                return;
            }
            continue;
        }

        let meta = match store.load_waiting_meta(st.compiled.route_id).await {
            Ok(m) => m,
            Err(_) => {
                if st
                    .wait_for(&mut rx, &wake, Duration::from_millis(200))
                    .await
                {
                    return;
                }
                continue;
            }
        };

        if meta.held
            || st.paused
            || meta.paused
            || (meta.waiting_count == 0 && meta.in_flight_count == 0)
        {
            st.coalesce_deadline = None;
            st.urgent_pending = false;
            if st.wait_idle(&mut rx, &wake).await {
                return;
            }
            continue;
        }

        if meta.in_flight_count == 0
            && !meta.has_protected
            && !st.urgent_pending
            && st.compiled.flush_every_ms > 0
        {
            let now = tokio::time::Instant::now();
            let deadline = *st
                .coalesce_deadline
                .get_or_insert_with(|| now + Duration::from_millis(st.compiled.flush_every_ms));
            if deadline > now {
                if st.wait_for(&mut rx, &wake, deadline - now).await {
                    return;
                }
                continue;
            }
        }
        st.coalesce_deadline = None;

        if st.target.is_none()
            && let Err(e) = st.reconnect().await
        {
            let (_, inner) = e.unwrap_before_effect();
            match inner {
                Error::Unavailable { retry_after_ms, .. } => {
                    let delay = Duration::from_millis(backoff_ms(st.retry_attempt, retry_after_ms));
                    st.retry_attempt = st.retry_attempt.saturating_add(1);
                    if st.wait_for(&mut rx, &wake, delay).await {
                        return;
                    }
                }
                other => {
                    let _ = store
                        .set_route_held(st.compiled.route_id, other.to_string())
                        .await;
                    job_notify.notify_waiters();
                }
            }
            continue;
        }

        let batch = match store
            .prepare_batch(st.compiled.clone(), key_kind, page_rows)
            .await
        {
            Ok(Some(b)) => b,
            Ok(None) => {
                st.urgent_pending = false;
                continue;
            }
            Err(Error::Hold(_)) => {
                job_notify.notify_waiters();
                continue;
            }
            Err(_) => {
                let delay = Duration::from_millis(backoff_ms(st.retry_attempt, None));
                st.retry_attempt = st.retry_attempt.saturating_add(1);
                if st.wait_for(&mut rx, &wake, delay).await {
                    return;
                }
                continue;
            }
        };

        let verify_readback = batch.verify_readback;
        let Some(t) = st.target.as_mut() else {
            continue;
        };
        let result = t.apply(&batch.changes, verify_readback).await;
        let (outcome, reconnect_delay) = match result {
            Ok(ApplyOutcome::Confirmed) => (BatchOutcome::Confirmed, None),
            Ok(ApplyOutcome::Disputed {
                keys,
                observed_high,
            }) => (
                BatchOutcome::Disputed {
                    keys,
                    observed_high,
                },
                None,
            ),
            Ok(ApplyOutcome::PartialQuarantined { quarantined }) => {
                (BatchOutcome::PartialQuarantined { quarantined }, None)
            }
            Ok(ApplyOutcome::Mixed {
                disputed,
                observed_high,
                quarantined,
            }) => (
                BatchOutcome::Mixed {
                    disputed,
                    observed_high,
                    quarantined,
                },
                None,
            ),
            Err(e) => {
                let (before, inner) = e.unwrap_before_effect();
                match inner {
                    Error::Unavailable { retry_after_ms, .. } => {
                        let out = if before {
                            BatchOutcome::BeforeEffect
                        } else {
                            BatchOutcome::MaybeApplied
                        };
                        st.target = None;
                        let delay =
                            Duration::from_millis(backoff_ms(st.retry_attempt, retry_after_ms));
                        st.retry_attempt = st.retry_attempt.saturating_add(1);
                        (out, Some(delay))
                    }
                    other => {
                        // Atomic hold + BeforeEffect refund (or MaybeApplied latch) in one tx.
                        let out = if before {
                            BatchOutcome::BeforeEffectHold {
                                reason: other.to_string(),
                            }
                        } else {
                            BatchOutcome::MaybeAppliedHold {
                                reason: other.to_string(),
                            }
                        };
                        (out, None)
                    }
                }
            }
        };

        st.pending_commit = Some((batch, outcome));
        if let Err(_e) = flush_pending_commit(
            &store,
            &mut st,
            &table_notice,
            &job_notify,
            page_rows,
            meta.waiting_count,
        )
        .await
        {
            let delay = Duration::from_millis(backoff_ms(st.retry_attempt, None));
            st.retry_attempt = st.retry_attempt.saturating_add(1);
            if st.wait_for(&mut rx, &wake, delay).await {
                return;
            }
            continue;
        }
        if let Some(delay) = reconnect_delay
            && st.wait_for(&mut rx, &wake, delay).await
        {
            return;
        }
    }
}
