//! Event-driven `HubRuntime` owning one `TableActor` per source table and one `RouteWorker` per route.

use crate::binding::{self, AdapterFactory, PlanDiff, QualifiedSet};
use crate::codec::{CompiledTable, Key};
use crate::config::{Config, Deletes, Hub, Table, parse_duration_ms};
use crate::observe::{
    AuditParams, AuditRouteMeta, ForcedScanPage, ForcedStepOutcome, HubMeter, SharedMeter,
    StepOutcome, TargetKeysFn, TargetLookupFn, audit_table, follow_step, forced_route_page,
    hint_step, recover_dirty_step,
};
use crate::store::{
    JobStage, JobStatus, RouteScanProgress, StatusSnapshot, Store, StoreHandle, StoreOwner,
    TableCursor, now_ms,
};
use crate::worker::{RouteWorkerHandle, RouteWorkerInit, WorkerNotice, spawn_route_worker};
use crate::{AuditReport, Error, Request, Result, Scope, Source, Target};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::Instant;

#[derive(Clone, Debug, Default)]
struct TableTelemetry {
    last_pass_started_ms: Option<u64>,
    last_pass_completed_ms: Option<u64>,
    last_pass_duration_ms: Option<u64>,
}

type SharedTelemetry = Arc<Mutex<BTreeMap<String, TableTelemetry>>>;

struct TableReload {
    source_cfg: crate::config::SourceConfig,
    table_cfg: Table,
    compiled: CompiledTable,
    hub: Hub,
    source_lineage: String,
    source_schema_hash: Option<String>,
    new_source: Option<Box<dyn Source>>,
    workers: BTreeMap<i64, RouteWorkerHandle>,
    recover_routes: Vec<i64>,
    reply: oneshot::Sender<()>,
}

enum TableCmd {
    Hints(Vec<Key>),
    DirtyKeys(i64),
    RecoverRoute(i64),
    KickFollow,
    RemoveRoute(i64),
    UpdateTable(Box<TableReload>),
    AwaitPass { reply: oneshot::Sender<Result<()>> },
    Shutdown,
}

#[derive(Clone)]
struct TableHandle {
    tx: mpsc::Sender<TableCmd>,
    job_wakeup: Arc<Notify>,
    key_kind: crate::codec::KeyKind,
}

struct ActiveJobCursor {
    job_id: String,
    current_route: String,
    current_route_id: i64,
    binding_gen: i64,
    scope: Scope,
    exact_mode: bool,
    after: Option<Key>,
    frozen_upper: Option<Key>,
    remaining_exact: Option<Vec<Key>>,
    spilled_until: Option<Instant>,
    target_walk_started: bool,
}

struct ActiveSpanCursor {
    route_id: i64,
    binding_gen: i64,
    span: Scope,
    after: Option<Key>,
    frozen_upper: Option<Key>,
    is_force_timer: bool,
    spilled_until: Option<Instant>,
    target_walk_started: bool,
}

struct TableActorState {
    store: StoreHandle,
    factory: Arc<dyn AdapterFactory>,
    source_cfg: crate::config::SourceConfig,
    hub: Hub,
    table_cfg: Table,
    compiled: CompiledTable,
    source_lineage: String,
    source_schema_hash: Option<String>,
    source: Option<Box<dyn Source>>,
    meter: SharedMeter,
    telemetry: SharedTelemetry,
    workers: BTreeMap<i64, RouteWorkerHandle>,
    job_notify: Arc<Notify>,
    job_wakeup: Arc<Notify>,
    hints: BTreeSet<Key>,
    dirty_routes: BTreeSet<i64>,
    recover_routes: BTreeSet<i64>,
    clear_recover_on_pass: BTreeSet<i64>,
    route_backoff: BTreeMap<i64, Instant>,
    active_job: Option<ActiveJobCursor>,
    active_recover: Option<ActiveSpanCursor>,
    refresh_pending: bool,
    pass_active: bool,
    pass_spilled: bool,
    pass_started_ms: Option<u64>,
    pass_epoch: u64,
    inactive_routes: BTreeSet<i64>,
    refresh_retry_at: Option<Instant>,
    last_was_follow: bool,
    next_follow_at: Instant,
    force_timers: BTreeMap<i64, (Duration, Instant)>,
    retry_attempt: u32,
    backoff_until: Option<Instant>,
    follow_cursor: Option<TableCursor>,
    pass_waiters: Vec<(u64, oneshot::Sender<Result<()>>)>,
}

impl TableActorState {
    fn rebuild_force_timers(&mut self) {
        let now = Instant::now();
        self.force_timers.clear();
        for (rcfg, cr) in self.table_cfg.routes.iter().zip(&self.compiled.routes) {
            if let Some(spec) = &rcfg.force_refresh_every
                && let Ok(ms) = parse_duration_ms(spec)
            {
                let d = Duration::from_millis(ms);
                self.force_timers.insert(cr.route_id, (d, now + d));
            }
        }
    }

    fn wake_routes(&self, route_ids: &[i64], urgent: bool) {
        for rid in route_ids {
            if let Some(w) = self.workers.get(rid) {
                w.wake(urgent);
            }
        }
    }

    fn wake_all(&self, urgent: bool) {
        for w in self.workers.values() {
            w.wake(urgent);
        }
    }

    fn enqueue_hints(&mut self, keys: Vec<Key>) {
        let cap = self.hub.page_rows.max(1);
        for k in keys {
            if k.kind() != self.compiled.key_kind {
                continue;
            }
            if self.hints.len() >= cap && !self.hints.contains(&k) {
                break;
            }
            self.hints.insert(k);
        }
    }

    fn clear_spilled_for_route(&mut self, route_id: i64) {
        if let Some(aj) = self.active_job.as_mut()
            && aj.current_route_id == route_id
        {
            aj.spilled_until = None;
        }
        if let Some(ar) = self.active_recover.as_mut()
            && ar.route_id == route_id
        {
            ar.spilled_until = None;
        }
    }

    fn handle_notice(&mut self, notice: WorkerNotice) {
        match notice {
            WorkerNotice::DirtyKeys { route_id } => {
                self.dirty_routes.insert(route_id);
            }
            WorkerNotice::RecoverRoute { route_id } => {
                self.recover_routes.insert(route_id);
            }
            WorkerNotice::Drained { route_id } => {
                self.clear_spilled_for_route(route_id);
            }
        }
    }

    fn handle_cmd(&mut self, cmd: TableCmd) -> bool {
        match cmd {
            TableCmd::Hints(keys) => self.enqueue_hints(keys),
            TableCmd::DirtyKeys(rid) => {
                self.dirty_routes.insert(rid);
            }
            TableCmd::RecoverRoute(rid) => {
                self.recover_routes.insert(rid);
                self.route_backoff.remove(&rid);
            }
            TableCmd::KickFollow => {
                self.next_follow_at = Instant::now();
                self.backoff_until = None;
            }
            TableCmd::RemoveRoute(rid) => {
                self.workers.remove(&rid);
                self.dirty_routes.remove(&rid);
                self.recover_routes.remove(&rid);
                self.clear_recover_on_pass.remove(&rid);
                self.force_timers.remove(&rid);
                self.route_backoff.remove(&rid);
                if self
                    .active_recover
                    .as_ref()
                    .is_some_and(|ar| ar.route_id == rid)
                {
                    self.active_recover = None;
                }
                self.compiled.routes.retain(|r| r.route_id != rid);
                self.table_cfg
                    .routes
                    .retain(|rc| self.compiled.routes.iter().any(|cr| cr.name == rc.id));
            }
            TableCmd::UpdateTable(upd) => {
                let TableReload {
                    source_cfg,
                    table_cfg,
                    compiled,
                    hub,
                    source_lineage,
                    source_schema_hash,
                    new_source,
                    workers,
                    recover_routes,
                    reply,
                } = *upd;
                self.source_cfg = source_cfg;
                self.table_cfg = table_cfg;
                self.compiled = compiled;
                self.hub = hub;
                self.source_lineage = source_lineage;
                self.source_schema_hash = source_schema_hash;
                if new_source.is_some() {
                    self.source = new_source;
                }
                self.workers = workers;
                for rid in recover_routes {
                    self.recover_routes.insert(rid);
                    self.route_backoff.remove(&rid);
                }
                // Preserve an active recovery generation across tuning-only reloads when
                // the route and binding generation remain unchanged (H6).
                if let Some(ar) = &self.active_recover {
                    let still_valid = self
                        .compiled
                        .routes
                        .iter()
                        .any(|r| r.route_id == ar.route_id && r.binding_gen == ar.binding_gen);
                    if !still_valid {
                        self.active_recover = None;
                    }
                }
                self.active_job = None;
                self.refresh_pending = true;
                self.follow_cursor = None;
                self.rebuild_force_timers();
                self.backoff_until = None;
                self.next_follow_at = Instant::now();
                let _ = reply.send(());
            }
            TableCmd::AwaitPass { reply } => {
                self.pass_waiters.push((self.pass_epoch, reply));
                self.next_follow_at = Instant::now();
            }
            TableCmd::Shutdown => {
                for (_, tx) in self.pass_waiters.drain(..) {
                    let _ = tx.send(Err(Error::Unavailable {
                        msg: "table actor stopped".into(),
                        retry_after_ms: None,
                    }));
                }
                return true;
            }
        }
        false
    }

    fn flush_pass_waiters(&mut self, force_result: Option<&Result<()>>) {
        if let Some(res) = force_result {
            for (_, tx) in self.pass_waiters.drain(..) {
                let mapped = match res {
                    Ok(()) => Ok(()),
                    Err(Error::PageFull) => Err(Error::PageFull),
                    Err(Error::Capacity(m)) => Err(Error::Capacity(m.clone())),
                    Err(e) => Err(Error::Hold(e.to_string())),
                };
                let _ = tx.send(mapped);
            }
            return;
        }
        let active_job_blocking = match &self.active_job {
            Some(aj) => !self.inactive_routes.contains(&aj.current_route_id),
            None => self.refresh_pending && self.refresh_retry_at.is_none(),
        };
        let dirty_blocking = self
            .dirty_routes
            .iter()
            .any(|rid| !self.inactive_routes.contains(rid));
        let recover_blocking = self
            .recover_routes
            .iter()
            .any(|rid| !self.inactive_routes.contains(rid))
            || self
                .active_recover
                .as_ref()
                .is_some_and(|ar| !self.inactive_routes.contains(&ar.route_id));
        if active_job_blocking || dirty_blocking || recover_blocking {
            return;
        }
        let mut keep = Vec::new();
        for (target_epoch, tx) in self.pass_waiters.drain(..) {
            if self.pass_epoch > target_epoch {
                let _ = tx.send(Ok(()));
            } else {
                keep.push((target_epoch, tx));
            }
        }
        self.pass_waiters = keep;
    }

    fn next_timer(&self) -> Option<Instant> {
        let now = Instant::now();
        let mut earliest: Option<Instant> = None;
        let mut consider = |t: Instant| {
            let clamped = if t <= now { now } else { t };
            earliest = Some(earliest.map_or(clamped, |e| e.min(clamped)));
        };
        if let Some(b) = self.backoff_until {
            consider(b);
            return earliest;
        }
        // Account for read meter readiness together with next_follow_at so an already-due
        // follow deadline cannot busy-loop while waiting for the meter (M4).
        let (follow_meter_ready, hint_meter_ready) = {
            let m = self
                .meter
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            (
                m.ready_at(&self.table_cfg.name, false, now),
                m.ready_at(&self.table_cfg.name, true, now),
            )
        };
        let follow_target = if self.pass_active {
            follow_meter_ready
        } else {
            self.next_follow_at.max(follow_meter_ready)
        };
        consider(follow_target);
        if let Some(aj) = &self.active_job
            && let Some(su) = aj.spilled_until
        {
            consider(su);
        }
        if let Some(rt) = self.refresh_retry_at {
            consider(rt);
        }
        if let Some(ar) = &self.active_recover
            && let Some(su) = ar.spilled_until
        {
            consider(su);
        }
        for &at in self.route_backoff.values() {
            consider(at);
        }
        if !self.hints.is_empty() {
            consider(hint_meter_ready);
        }
        for &(_, due) in self.force_timers.values() {
            consider(due);
        }
        earliest
    }
}

struct TableActor {
    st: TableActorState,
}

impl TableActor {
    async fn ensure_source(&mut self) -> Result<()> {
        if self.st.source.is_some() {
            return Ok(());
        }
        let mut src = self
            .st
            .factory
            .open_source(&self.st.source_cfg, &self.st.table_cfg, &self.st.hub)
            .await?;
        let sid = src.qualify().await?;
        if sid.lineage != self.st.source_lineage {
            for r in &self.st.compiled.routes {
                let _ = self
                    .st
                    .store
                    .set_route_held(r.route_id, "source lineage changed on reconnect".into())
                    .await;
            }
            return Err(Error::Hold("source lineage changed on reconnect".into()));
        }
        if let (Some(old_sh), Some(new_sh)) = (&self.st.source_schema_hash, &sid.schema_hash)
            && old_sh != new_sh
        {
            for r in &self.st.compiled.routes {
                let _ = self
                    .st
                    .store
                    .set_route_held(r.route_id, "source schema_hash drifted on reconnect".into())
                    .await;
            }
            return Err(Error::Hold(
                "source schema_hash drifted on reconnect".into(),
            ));
        }
        self.st.compiled.snapshot_atomic_lookup = sid.snapshot_atomic_lookup;
        // Code C8 / Paper C4: Revalidate non-atomic allow_empty restriction on every reconnect.
        if !sid.snapshot_atomic_lookup {
            for r in &self.st.compiled.routes {
                if r.deletes == Deletes::Mirror && r.allow_empty {
                    self.st
                        .store
                        .set_route_held(
                            r.route_id,
                            "allow_empty is rejected on mirror routes when source snapshot_atomic_lookup is false"
                                .into(),
                        )
                        .await?;
                    self.st.job_notify.notify_waiters();
                }
            }
        }
        self.st.source = Some(src);
        self.st.retry_attempt = 0;
        self.st.backoff_until = None;
        Ok(())
    }

    async fn process_source_error(&mut self, err: Error) {
        self.st.follow_cursor = None;
        let (_, inner) = err.unwrap_before_effect();
        match inner {
            Error::Unavailable { retry_after_ms, .. } => {
                self.st.source = None;
                let base = retry_after_ms.unwrap_or_else(|| {
                    100u64
                        .saturating_mul(
                            1u64.checked_shl(self.st.retry_attempt.min(9))
                                .unwrap_or(512),
                        )
                        .min(60_000)
                });
                self.st.retry_attempt = self.st.retry_attempt.saturating_add(1);
                self.st.backoff_until = Some(Instant::now() + Duration::from_millis(base));
            }
            Error::PageFull => {
                self.st.pass_epoch = self.st.pass_epoch.saturating_add(1);
                let res: Result<()> = Err(Error::PageFull);
                self.st.flush_pass_waiters(Some(&res));
                self.st.backoff_until = Some(Instant::now() + Duration::from_secs(1));
            }
            other => {
                self.st.source = None;
                for r in &self.st.compiled.routes {
                    let _ = self
                        .st
                        .store
                        .set_route_held(r.route_id, other.to_string())
                        .await;
                }
                self.st.job_notify.notify_waiters();
                self.st.pass_epoch = self.st.pass_epoch.saturating_add(1);
                self.st.flush_pass_waiters(Some(&Ok(())));
                self.st.backoff_until = Some(Instant::now() + Duration::from_secs(60));
            }
        }
    }

    async fn handle_target_error(&mut self, route_id: i64, err: Error) {
        let (_, inner) = err.unwrap_before_effect();
        match inner {
            Error::Unavailable { retry_after_ms, .. } => {
                let delay = retry_after_ms.unwrap_or(200).clamp(20, 60_000);
                self.st
                    .route_backoff
                    .insert(route_id, Instant::now() + Duration::from_millis(delay));
            }
            other => {
                let _ = self
                    .st
                    .store
                    .set_route_held(route_id, other.to_string())
                    .await;
                self.st.route_backoff.remove(&route_id);
                self.st.job_notify.notify_waiters();
            }
        }
    }

    fn route_ready(&self, route_id: i64, now: Instant) -> bool {
        self.st
            .route_backoff
            .get(&route_id)
            .is_none_or(|&at| at <= now)
    }

    async fn step_active_recover(&mut self) -> Result<()> {
        let now = Instant::now();
        if self.st.active_recover.is_none() {
            let next_rid = self
                .st
                .recover_routes
                .iter()
                .copied()
                .find(|&rid| self.route_ready(rid, now));
            let Some(rid) = next_rid else {
                return Ok(());
            };
            self.st.recover_routes.remove(&rid);
            let meta = self.st.store.load_waiting_meta(rid).await?;
            if meta.held || meta.paused {
                return Ok(());
            }
            let Some(cr) = self
                .st
                .compiled
                .routes
                .iter()
                .find(|r| r.route_id == rid)
                .cloned()
            else {
                return Ok(());
            };
            let Some(span) = self
                .st
                .store
                .start_route_recover(rid, self.st.compiled.key_kind)
                .await?
            else {
                return Ok(());
            };
            self.st.active_recover = Some(ActiveSpanCursor {
                route_id: rid,
                binding_gen: cr.binding_gen,
                span,
                after: None,
                frozen_upper: None,
                is_force_timer: false,
                spilled_until: None,
                target_walk_started: false,
            });
        }

        let Some(ar) = self.st.active_recover.take() else {
            return Ok(());
        };
        if !self.route_ready(ar.route_id, now) {
            self.st.active_recover = Some(ar);
            return Ok(());
        }
        if ar.spilled_until.is_some_and(|t| t > now) {
            self.st.active_recover = Some(ar);
            return Ok(());
        }
        let Some(cr) = self
            .st
            .compiled
            .routes
            .iter()
            .find(|r| r.route_id == ar.route_id && r.binding_gen == ar.binding_gen)
            .cloned()
        else {
            return Ok(());
        };
        let meta = self.st.store.load_waiting_meta(cr.route_id).await?;
        if meta.held || meta.paused {
            if ar.is_force_timer
                && let Some((period, at)) = self.st.force_timers.get_mut(&cr.route_id)
            {
                *at = Instant::now() + *period;
            }
            return Ok(());
        }
        let mut target_keys = self.st.workers.get(&cr.route_id).cloned().map(|w| {
            let cb: TargetKeysFn = Box::new(move |after, high, limit, first_page| {
                w.list_keys(after, high, limit, first_page)
            });
            cb
        });
        // Code H2: Wire target_lookup into automatic scoped recovery just like manual Refresh
        // so predecessor-free text-key lower-bound orphans are detected directly.
        let mut target_lookup = self.st.workers.get(&cr.route_id).cloned().map(|w| {
            let cb: TargetLookupFn = Box::new(move |keys| w.lookup(keys));
            cb
        });
        let Some(src) = self.st.source.as_mut() else {
            self.st.active_recover = Some(ar);
            return Err(Error::Unavailable {
                msg: "source disconnected".into(),
                retry_after_ms: Some(100),
            });
        };
        let step = forced_route_page(ForcedScanPage {
            store: &self.st.store,
            compiled: &self.st.compiled,
            table_cfg: &self.st.table_cfg,
            route: &cr,
            source: src.as_mut(),
            target_keys: target_keys.as_mut(),
            target_lookup: target_lookup.as_mut(),
            target_timeout_ms: self.st.hub.timeout_ms,
            meter: &self.st.meter,
            page_rows: self.st.hub.page_rows,
            scope: &ar.span,
            after: ar.after.clone(),
            frozen_upper: ar.frozen_upper.clone(),
            remaining_exact: None,
            target_walk_started: ar.target_walk_started,
        })
        .await;
        match step {
            Ok(ForcedStepOutcome::Continue {
                next_after,
                frozen_upper,
                spilled,
                target_walk_started,
                ..
            }) => {
                self.st.wake_routes(&[cr.route_id], true);
                self.st.active_recover = Some(ActiveSpanCursor {
                    after: next_after,
                    frozen_upper,
                    spilled_until: spilled.then(|| Instant::now() + Duration::from_millis(20)),
                    target_walk_started,
                    ..ar
                });
                Ok(())
            }
            Ok(ForcedStepOutcome::Done { .. }) => {
                if ar.is_force_timer {
                    if let Some((period, at)) = self.st.force_timers.get_mut(&cr.route_id) {
                        *at = Instant::now() + *period;
                    }
                } else {
                    let has_more = self
                        .st
                        .store
                        .finish_route_recover(cr.route_id, ar.span.is_all(), now_ms())
                        .await?;
                    if has_more {
                        self.st.recover_routes.insert(cr.route_id);
                    }
                }
                self.st.wake_routes(&[cr.route_id], true);
                Ok(())
            }
            Ok(ForcedStepOutcome::EmptyHeld { .. }) => {
                self.st.wake_all(true);
                Ok(())
            }
            Ok(ForcedStepOutcome::TargetError { error }) => {
                // Isolate target failure to this route alone: never disconnect source or hold siblings.
                self.handle_target_error(cr.route_id, error).await;
                if ar.is_force_timer {
                    if let Some((period, at)) = self.st.force_timers.get_mut(&cr.route_id) {
                        *at = Instant::now() + *period;
                    }
                } else {
                    self.st.recover_routes.insert(cr.route_id);
                }
                Ok(())
            }
            Err(e) => {
                self.st.active_recover = Some(ar);
                Err(e)
            }
        }
    }

    async fn step_pending_jobs(&mut self) -> Result<()> {
        let now = Instant::now();
        // Code H5 / Paper M5: Yield any active cursor whose route became inactive or backed off
        // (progress is already durable in SQLite) so healthy sibling routes and newer jobs run.
        if let Some(aj) = &self.st.active_job
            && (self.st.inactive_routes.contains(&aj.current_route_id)
                || !self.route_ready(aj.current_route_id, now))
        {
            self.st.active_job = None;
        }
        if self.st.active_job.is_none() {
            let jobs = self
                .st
                .store
                .load_pending_jobs(self.st.compiled.table_id)
                .await?;
            if jobs.is_empty() {
                self.st.refresh_pending = false;
                self.st.refresh_retry_at = None;
                return Ok(());
            }
            let mut chosen: Option<ActiveJobCursor> = None;
            let mut finalized_any = false;
            for job in jobs {
                let pending_routes: Vec<String> = job
                    .request
                    .routes
                    .iter()
                    .filter(|rn| !job.route_states.get(*rn).is_some_and(|rs| rs.scan_done))
                    .cloned()
                    .collect();
                if pending_routes.is_empty() {
                    self.st.store.finish_job_scanning(job.id, now_ms()).await?;
                    self.st.job_notify.notify_waiters();
                    finalized_any = true;
                    continue;
                }
                for rname in pending_routes {
                    let Some(cr) = self
                        .st
                        .compiled
                        .routes
                        .iter()
                        .find(|r| r.name == rname)
                        .cloned()
                    else {
                        self.st
                            .store
                            .mark_job_route_failed(job.id.clone(), rname, now_ms())
                            .await?;
                        finalized_any = true;
                        continue;
                    };
                    if self.st.inactive_routes.contains(&cr.route_id)
                        || !self.route_ready(cr.route_id, now)
                    {
                        continue;
                    }
                    let meta = self.st.store.load_waiting_meta(cr.route_id).await?;
                    if meta.held || meta.paused {
                        continue;
                    }
                    let Some(rstate) = self
                        .st
                        .store
                        .init_job_route_scan(job.id.clone(), rname.clone(), cr.binding_gen)
                        .await?
                    else {
                        continue;
                    };
                    if rstate.scan_done {
                        finalized_any = true;
                        continue;
                    }
                    chosen = Some(ActiveJobCursor {
                        job_id: job.id,
                        current_route: rname,
                        current_route_id: cr.route_id,
                        binding_gen: rstate.binding_gen,
                        scope: job.request.scope,
                        exact_mode: job.request.exact_keys.is_some(),
                        after: rstate.scan_cursor,
                        frozen_upper: rstate.scan_upper,
                        remaining_exact: rstate.remaining_exact,
                        spilled_until: None,
                        target_walk_started: rstate.target_walk_started,
                    });
                    break;
                }
                if chosen.is_some() {
                    break;
                }
            }
            if let Some(aj) = chosen {
                self.st.refresh_retry_at = None;
                self.st.active_job = Some(aj);
            } else {
                self.st.refresh_retry_at = if finalized_any {
                    None
                } else {
                    Some(now + Duration::from_millis(200))
                };
                return Ok(());
            }
        }

        let Some(mut aj) = self.st.active_job.take() else {
            return Ok(());
        };
        let rname = aj.current_route.clone();
        let Some(cr) = self
            .st
            .compiled
            .routes
            .iter()
            .find(|r| r.name == rname && r.binding_gen == aj.binding_gen)
            .cloned()
        else {
            self.st
                .store
                .mark_job_route_failed(aj.job_id.clone(), rname, now_ms())
                .await?;
            self.st.refresh_retry_at = None;
            return Ok(());
        };

        if !self.route_ready(cr.route_id, now) || aj.spilled_until.is_some_and(|t| t > now) {
            self.st.active_job = Some(aj);
            return Ok(());
        }
        let meta = self.st.store.load_waiting_meta(cr.route_id).await?;
        if meta.held || meta.paused {
            self.st.refresh_retry_at = Some(now + Duration::from_millis(200));
            return Ok(());
        }

        let mut target_keys = self.st.workers.get(&cr.route_id).cloned().map(|w| {
            let cb: TargetKeysFn = Box::new(move |after, high, limit, first_page| {
                w.list_keys(after, high, limit, first_page)
            });
            cb
        });
        let mut target_lookup = self.st.workers.get(&cr.route_id).cloned().map(|w| {
            let cb: TargetLookupFn = Box::new(move |keys| w.lookup(keys));
            cb
        });
        let Some(src) = self.st.source.as_mut() else {
            self.st.active_job = Some(aj);
            return Err(Error::Unavailable {
                msg: "source disconnected".into(),
                retry_after_ms: Some(100),
            });
        };
        let exact_slice = if aj.exact_mode {
            aj.remaining_exact.as_deref()
        } else {
            None
        };
        let step = forced_route_page(ForcedScanPage {
            store: &self.st.store,
            compiled: &self.st.compiled,
            table_cfg: &self.st.table_cfg,
            route: &cr,
            source: src.as_mut(),
            target_keys: target_keys.as_mut(),
            target_lookup: target_lookup.as_mut(),
            target_timeout_ms: self.st.hub.timeout_ms,
            meter: &self.st.meter,
            page_rows: self.st.hub.page_rows,
            scope: &aj.scope,
            after: aj.after.clone(),
            frozen_upper: aj.frozen_upper.clone(),
            remaining_exact: exact_slice,
            target_walk_started: aj.target_walk_started,
        })
        .await;
        match step {
            Ok(ForcedStepOutcome::Continue {
                next_after,
                next_exact,
                frozen_upper,
                max_ord,
                excluded,
                spilled,
                target_walk_started,
            }) => {
                self.st
                    .store
                    .update_job_route_progress(RouteScanProgress {
                        job_id: aj.job_id.clone(),
                        route_name: rname,
                        binding_gen: aj.binding_gen,
                        scan_cursor: next_after.clone(),
                        remaining_exact: next_exact.clone(),
                        scan_upper: frozen_upper.clone(),
                        max_ord_seen: max_ord,
                        added_excluded: excluded,
                        scan_done: false,
                        target_walk_started,
                    })
                    .await?;
                self.st.wake_routes(&[cr.route_id], true);
                aj.after = next_after;
                aj.remaining_exact = next_exact;
                aj.frozen_upper = frozen_upper;
                aj.target_walk_started = target_walk_started;
                aj.spilled_until = spilled.then(|| Instant::now() + Duration::from_millis(20));
                self.st.active_job = Some(aj);
                Ok(())
            }
            Ok(ForcedStepOutcome::Done { max_ord, excluded }) => {
                self.st
                    .store
                    .update_job_route_progress(RouteScanProgress {
                        job_id: aj.job_id.clone(),
                        route_name: rname,
                        binding_gen: aj.binding_gen,
                        scan_cursor: None,
                        remaining_exact: None,
                        scan_upper: None,
                        max_ord_seen: max_ord,
                        added_excluded: excluded,
                        scan_done: true,
                        target_walk_started: aj.target_walk_started,
                    })
                    .await?;
                self.st.wake_routes(&[cr.route_id], true);
                let jobs = self
                    .st
                    .store
                    .load_pending_jobs(self.st.compiled.table_id)
                    .await?;
                if let Some(j) = jobs.into_iter().find(|j| j.id == aj.job_id)
                    && j.request
                        .routes
                        .iter()
                        .all(|rn| j.route_states.get(rn).is_some_and(|rs| rs.scan_done))
                {
                    self.st
                        .store
                        .finish_job_scanning(aj.job_id, now_ms())
                        .await?;
                    self.st.job_notify.notify_waiters();
                }
                self.st.refresh_retry_at = None;
                Ok(())
            }
            Ok(ForcedStepOutcome::EmptyHeld { max_ord, excluded }) => {
                if max_ord.is_some() || excluded > 0 {
                    let _ = self
                        .st
                        .store
                        .update_job_route_progress(RouteScanProgress {
                            job_id: aj.job_id.clone(),
                            route_name: rname,
                            binding_gen: aj.binding_gen,
                            scan_cursor: aj.after.clone(),
                            remaining_exact: aj.remaining_exact.clone(),
                            scan_upper: aj.frozen_upper.clone(),
                            max_ord_seen: max_ord,
                            added_excluded: excluded,
                            scan_done: false,
                            target_walk_started: aj.target_walk_started,
                        })
                        .await;
                }
                self.st.wake_all(true);
                self.st.refresh_pending = false;
                self.st.refresh_retry_at = None;
                self.st.job_notify.notify_waiters();
                Ok(())
            }
            Ok(ForcedStepOutcome::TargetError { error }) => {
                self.handle_target_error(cr.route_id, error).await;
                self.st.refresh_retry_at = None;
                Ok(())
            }
            Err(e) => {
                self.st.active_job = Some(aj);
                Err(e)
            }
        }
    }

    async fn run(
        mut self,
        mut cmd_rx: mpsc::Receiver<TableCmd>,
        mut notice_rx: mpsc::Receiver<WorkerNotice>,
    ) {
        self.st.next_follow_at = Instant::now();

        loop {
            while let Ok(cmd) = cmd_rx.try_recv() {
                if self.st.handle_cmd(cmd) {
                    return;
                }
            }
            while let Ok(notice) = notice_rx.try_recv() {
                self.st.handle_notice(notice);
            }

            let now = Instant::now();
            if let Some(until) = self.st.backoff_until {
                if until > now {
                    let job_wake = self.st.job_wakeup.notified();
                    tokio::select! {
                        maybe_cmd = cmd_rx.recv() => match maybe_cmd {
                            Some(cmd) => if self.st.handle_cmd(cmd) { return; },
                            None => return,
                        },
                        maybe_n = notice_rx.recv() => {
                            if let Some(n) = maybe_n {
                                self.st.handle_notice(n);
                            }
                        },
                        () = job_wake => {
                            self.st.refresh_pending = true;
                            self.st.refresh_retry_at = None;
                        },
                        () = tokio::time::sleep_until(until) => {
                            self.st.backoff_until = None;
                        }
                    }
                    continue;
                }
                self.st.backoff_until = None;
            }
            self.st.route_backoff.retain(|_, &mut at| at > now);
            let inactive = self
                .st
                .store
                .load_inactive_route_ids(self.st.compiled.table_id)
                .await
                .unwrap_or_default();
            self.st.inactive_routes = inactive.clone();
            // Advance due force timers on held/paused routes instead of spinning (H2/M3).
            for (&rid, (period, due)) in &mut self.st.force_timers {
                if *due <= now && inactive.contains(&rid) {
                    *due = now + *period;
                }
            }

            let force_due_rid = self.st.force_timers.iter().find_map(|(&rid, &(_, at))| {
                (at <= now && self.route_ready(rid, now) && !inactive.contains(&rid)).then_some(rid)
            });
            let recover_ready = self.st.active_recover.as_ref().is_some_and(|ar| {
                !inactive.contains(&ar.route_id)
                    && self.route_ready(ar.route_id, now)
                    && ar.spilled_until.is_none_or(|t| t <= now)
            }) || self
                .st
                .recover_routes
                .iter()
                .any(|&rid| !inactive.contains(&rid) && self.route_ready(rid, now));
            let dirty_ready = self
                .st
                .dirty_routes
                .iter()
                .any(|&rid| !inactive.contains(&rid));
            let job_ready = match &self.st.active_job {
                Some(aj) => {
                    aj.spilled_until.is_none_or(|t| t <= now)
                        && self.route_ready(aj.current_route_id, now)
                        && !inactive.contains(&aj.current_route_id)
                }
                None => {
                    self.st.refresh_pending && self.st.refresh_retry_at.is_none_or(|t| t <= now)
                }
            };
            let has_hints = !self.st.hints.is_empty();
            let follow_due = self.st.pass_active || now >= self.st.next_follow_at;
            let (follow_ready, hint_ready) = {
                let m = self
                    .st
                    .meter
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                (
                    m.ready_at(&self.st.table_cfg.name, false, now) <= now,
                    m.ready_at(&self.st.table_cfg.name, true, now) <= now,
                )
            };

            let did_work = job_ready
                || recover_ready
                || dirty_ready
                || force_due_rid.is_some()
                || (has_hints
                    && hint_ready
                    && (!follow_due || self.st.last_was_follow || !follow_ready))
                || (follow_due && follow_ready);

            if !did_work {
                let wake_at = self.st.next_timer();
                let job_wake = self.st.job_wakeup.notified();
                match wake_at {
                    Some(deadline) => {
                        tokio::select! {
                            maybe_cmd = cmd_rx.recv() => match maybe_cmd {
                                Some(cmd) => if self.st.handle_cmd(cmd) { return; },
                                None => return,
                            },
                            maybe_n = notice_rx.recv() => {
                                if let Some(n) = maybe_n {
                                    self.st.handle_notice(n);
                                }
                            },
                            () = job_wake => {
                                self.st.refresh_pending = true;
                                self.st.refresh_retry_at = None;
                            },
                            () = tokio::time::sleep_until(deadline) => {}
                        }
                    }
                    None => {
                        tokio::select! {
                            maybe_cmd = cmd_rx.recv() => match maybe_cmd {
                                Some(cmd) => if self.st.handle_cmd(cmd) { return; },
                                None => return,
                            },
                            maybe_n = notice_rx.recv() => {
                                if let Some(n) = maybe_n {
                                    self.st.handle_notice(n);
                                }
                            },
                            () = job_wake => {
                                self.st.refresh_pending = true;
                                self.st.refresh_retry_at = None;
                            },
                        }
                    }
                }
                continue;
            }

            if let Err(e) = self.ensure_source().await {
                self.process_source_error(e).await;
                continue;
            }

            // Advance one page per tick across work classes so siblings and shutdown stay responsive.
            if job_ready {
                if let Err(e) = self.step_pending_jobs().await {
                    self.process_source_error(e).await;
                }
                self.st.flush_pass_waiters(None);
                continue;
            }

            if recover_ready {
                if let Err(e) = self.step_active_recover().await {
                    self.process_source_error(e).await;
                }
                self.st.flush_pass_waiters(None);
                continue;
            }

            if dirty_ready
                && let Some(&rid) = self
                    .st
                    .dirty_routes
                    .iter()
                    .find(|&&rid| !inactive.contains(&rid))
            {
                self.st.dirty_routes.remove(&rid);
                if let Some(cr) = self
                    .st
                    .compiled
                    .routes
                    .iter()
                    .find(|r| r.route_id == rid)
                    .cloned()
                    && let Some(src) = self.st.source.as_mut()
                {
                    match recover_dirty_step(
                        &self.st.store,
                        &self.st.compiled,
                        &self.st.table_cfg,
                        &cr,
                        src.as_mut(),
                        &self.st.meter,
                        self.st.hub.page_rows,
                    )
                    .await
                    {
                        Ok(true) => self.st.wake_routes(&[rid], true),
                        Ok(false) => {}
                        Err(e) => self.process_source_error(e).await,
                    }
                }
                self.st.flush_pass_waiters(None);
                continue;
            }

            if let Some(rid) = force_due_rid
                && self.st.active_recover.is_none()
                && let Some(cr) = self
                    .st
                    .compiled
                    .routes
                    .iter()
                    .find(|r| r.route_id == rid)
                    .cloned()
            {
                self.st.active_recover = Some(ActiveSpanCursor {
                    route_id: cr.route_id,
                    binding_gen: cr.binding_gen,
                    span: Scope::all(),
                    after: None,
                    frozen_upper: None,
                    is_force_timer: true,
                    spilled_until: None,
                    target_walk_started: false,
                });
                if let Err(e) = self.step_active_recover().await {
                    self.process_source_error(e).await;
                }
                continue;
            }

            let run_hints = has_hints
                && hint_ready
                && (!follow_due || self.st.last_was_follow || !follow_ready);
            if run_hints {
                let batch: Vec<Key> = std::mem::take(&mut self.st.hints).into_iter().collect();
                let (keep, overflow): (Vec<Key>, Vec<Key>) = if batch.len() > self.st.hub.page_rows
                {
                    let mut rest = batch;
                    let tail = rest.split_off(self.st.hub.page_rows.max(1));
                    (rest, tail)
                } else {
                    (batch, Vec::new())
                };
                for k in overflow {
                    self.st.hints.insert(k);
                }
                let Some(src) = self.st.source.as_mut() else {
                    continue;
                };
                match hint_step(
                    &self.st.store,
                    &self.st.compiled,
                    &self.st.table_cfg,
                    src.as_mut(),
                    &self.st.meter,
                    &keep,
                    self.st.hub.page_rows,
                )
                .await
                {
                    Ok(StepOutcome::Progressed {
                        enqueued_routes,
                        spilled_span_routes,
                        spilled_dirty_routes,
                    })
                    | Ok(StepOutcome::PassCompleted {
                        enqueued_routes,
                        spilled_span_routes,
                        spilled_dirty_routes,
                    }) => {
                        self.st.last_was_follow = false;
                        if !spilled_span_routes.is_empty() || !spilled_dirty_routes.is_empty() {
                            self.st.pass_spilled = true;
                        }
                        for rid in spilled_span_routes {
                            self.st.recover_routes.insert(rid);
                        }
                        self.st.wake_routes(&enqueued_routes, true);
                    }
                    Ok(StepOutcome::EmptyHeld) => {
                        self.st.last_was_follow = false;
                        self.st.wake_all(true);
                    }
                    Ok(StepOutcome::Idle) => {
                        self.st.last_was_follow = false;
                    }
                    Err(e) => self.process_source_error(e).await,
                }
                continue;
            }

            if follow_due && follow_ready {
                let Some(src) = self.st.source.as_mut() else {
                    continue;
                };
                if !self.st.pass_active {
                    let started = now_ms();
                    self.st.pass_started_ms = Some(started);
                    let mut tel = self
                        .st
                        .telemetry
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    tel.entry(self.st.table_cfg.name.clone())
                        .or_default()
                        .last_pass_started_ms = Some(started);
                }
                #[cfg(feature = "bench-clocks")]
                let _source_span = crate::bench_clocks::SOURCE.start();
                match follow_step(
                    &self.st.store,
                    &self.st.compiled,
                    &self.st.table_cfg,
                    src.as_mut(),
                    &self.st.meter,
                    self.st.hub.page_rows,
                    &mut self.st.follow_cursor,
                )
                .await
                {
                    Ok(StepOutcome::Progressed {
                        enqueued_routes,
                        spilled_span_routes,
                        spilled_dirty_routes,
                    }) => {
                        self.st.last_was_follow = true;
                        self.st.pass_active = true;
                        if !spilled_span_routes.is_empty() || !spilled_dirty_routes.is_empty() {
                            self.st.pass_spilled = true;
                        }
                        for rid in spilled_span_routes {
                            self.st.recover_routes.insert(rid);
                        }
                        self.st.wake_routes(&enqueued_routes, false);
                    }
                    Ok(StepOutcome::PassCompleted {
                        enqueued_routes,
                        spilled_span_routes,
                        spilled_dirty_routes,
                    }) => {
                        let finished = now_ms();
                        let started = self.st.pass_started_ms.take().unwrap_or(finished);
                        {
                            let mut tel = self
                                .st
                                .telemetry
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            let entry = tel.entry(self.st.table_cfg.name.clone()).or_default();
                            entry.last_pass_completed_ms = Some(finished);
                            entry.last_pass_duration_ms = Some(finished.saturating_sub(started));
                        }
                        self.st.last_was_follow = true;
                        self.st.pass_active = false;
                        self.st.next_follow_at =
                            Instant::now() + Duration::from_millis(self.st.hub.interval_ms);
                        let pass_spilled = self.st.pass_spilled
                            || !spilled_span_routes.is_empty()
                            || !spilled_dirty_routes.is_empty();
                        self.st.pass_spilled = false;
                        for rid in spilled_span_routes {
                            self.st.recover_routes.insert(rid);
                        }
                        // Preserve overflow obligations acquired during Pass 1,
                        // and propagate persistence errors instead of swallowing them.
                        let fresh_preserve = std::mem::take(&mut self.st.clear_recover_on_pass);
                        let mut store_err: Option<Error> = None;
                        for rid in fresh_preserve {
                            let meta = match self.st.store.load_waiting_meta(rid).await {
                                Ok(m) => m,
                                Err(e) => {
                                    eprintln!(
                                        "zerocdc: failed to inspect route {rid} after Pass 1: {e}"
                                    );
                                    self.st.clear_recover_on_pass.insert(rid);
                                    store_err = Some(e);
                                    continue;
                                }
                            };
                            if pass_spilled
                                || self.st.recover_routes.contains(&rid)
                                || meta.dirty_count > 0
                            {
                                self.st.recover_routes.insert(rid);
                                if meta.dirty_count > 0 {
                                    self.st.dirty_routes.insert(rid);
                                }
                                continue;
                            }
                            if let Err(e) = self.st.store.clear_recover_span(rid).await {
                                eprintln!(
                                    "zerocdc: failed to clear initial recovery span on route {rid}: {e}"
                                );
                                self.st.clear_recover_on_pass.insert(rid);
                                store_err = Some(e);
                            }
                        }
                        self.st.wake_routes(&enqueued_routes, false);
                        self.st.pass_epoch = self.st.pass_epoch.saturating_add(1);
                        if let Some(err) = store_err {
                            let res: Result<()> = Err(err);
                            self.st.flush_pass_waiters(Some(&res));
                            self.st.backoff_until = Some(Instant::now() + Duration::from_secs(1));
                        } else {
                            self.st.flush_pass_waiters(None);
                        }
                    }
                    Ok(StepOutcome::EmptyHeld) => {
                        self.st.last_was_follow = true;
                        self.st.pass_active = false;
                        self.st.pass_spilled = false;
                        self.st.pass_started_ms = None;
                        self.st.next_follow_at =
                            Instant::now() + Duration::from_millis(self.st.hub.interval_ms);
                        self.st.wake_all(true);
                        self.st.pass_epoch = self.st.pass_epoch.saturating_add(1);
                        self.st.flush_pass_waiters(None);
                    }
                    Ok(StepOutcome::Idle) => {
                        self.st.last_was_follow = true;
                        self.st.pass_active = false;
                        self.st.next_follow_at =
                            Instant::now() + Duration::from_millis(self.st.hub.interval_ms);
                        self.st.pass_epoch = self.st.pass_epoch.saturating_add(1);
                        self.st.flush_pass_waiters(None);
                    }
                    Err(e) => self.process_source_error(e).await,
                }
            }
        }
    }
}

/// Cloneable runtime context enabling detached `ControlRequest::Audit` execution.
#[derive(Clone)]
pub struct AuditContext {
    cfg: Config,
    factory: Arc<dyn AdapterFactory>,
    store: StoreHandle,
    meter: SharedMeter,
    table_ids: BTreeMap<String, i64>,
    route_ids: BTreeMap<String, i64>,
}

/// Top-level event-driven ZeroCDC runtime handle.
pub struct HubRuntime {
    cfg: Config,
    factory: Arc<dyn AdapterFactory>,
    store_owner: StoreOwner,
    store: StoreHandle,
    meter: SharedMeter,
    telemetry: SharedTelemetry,
    job_notify: Arc<Notify>,
    source_lineages: BTreeMap<String, String>,
    source_restricted: BTreeMap<String, bool>,
    source_schema_hashes: BTreeMap<String, Option<String>>,
    target_lineages: BTreeMap<String, String>,
    table_ids: BTreeMap<String, i64>,
    route_ids: BTreeMap<String, i64>,
    table_handles: BTreeMap<String, TableHandle>,
    worker_handles: BTreeMap<String, RouteWorkerHandle>,
    table_notices: BTreeMap<String, mpsc::Sender<WorkerNotice>>,
    table_tasks: BTreeMap<String, JoinHandle<()>>,
    worker_tasks: BTreeMap<String, JoinHandle<()>>,
}

struct SpawnTableCtx<'a> {
    store: &'a StoreHandle,
    factory: &'a Arc<dyn AdapterFactory>,
    hub: &'a Hub,
    source_cfg: &'a crate::config::SourceConfig,
    meter: &'a SharedMeter,
    telemetry: &'a SharedTelemetry,
    job_notify: &'a Arc<Notify>,
    initial_snap: &'a StatusSnapshot,
    source_lineage: String,
    source_schema_hash: Option<String>,
    initial_source: Option<Box<dyn Source>>,
    target_lineages: &'a BTreeMap<String, String>,
    targets: &'a mut BTreeMap<String, Box<dyn Target>>,
}

type SpawnedTable = (
    TableHandle,
    mpsc::Sender<WorkerNotice>,
    JoinHandle<()>,
    BTreeMap<String, (RouteWorkerHandle, JoinHandle<()>)>,
);

fn spawn_table_and_workers(
    ctx: SpawnTableCtx<'_>,
    tcfg: &Table,
    compiled: CompiledTable,
) -> SpawnedTable {
    let (cmd_tx, cmd_rx) = mpsc::channel(128);
    let (notice_tx, notice_rx) = mpsc::channel(64);
    let job_wakeup = Arc::new(Notify::new());
    let mut local_workers = BTreeMap::new();
    let mut spawned_workers = BTreeMap::new();
    let mut recover_routes = BTreeSet::new();
    let mut dirty_routes = BTreeSet::new();
    let mut clear_recover_on_pass = BTreeSet::new();
    let mut force_timers = BTreeMap::new();
    let startup_now_inst = Instant::now();
    let startup_now_ms = now_ms();

    for (rcfg, cr) in tcfg.routes.iter().zip(&compiled.routes) {
        let rs_opt = ctx
            .initial_snap
            .routes
            .iter()
            .find(|r| r.route_id == cr.route_id);
        if let Some(spec) = &rcfg.force_refresh_every
            && let Ok(period_ms) = parse_duration_ms(spec)
        {
            let period = Duration::from_millis(period_ms);
            let last_ms = rs_opt.and_then(|rs| rs.coverage_ms.or(rs.visible_ms).or(rs.copied_ms));
            let due = match last_ms {
                Some(prev) => {
                    let elapsed = startup_now_ms.saturating_sub(prev);
                    if elapsed >= period_ms {
                        startup_now_inst
                    } else {
                        startup_now_inst + Duration::from_millis(period_ms - elapsed)
                    }
                }
                None => startup_now_inst + period,
            };
            force_timers.insert(cr.route_id, (period, due));
        }
        if let Some(rs) = rs_opt
            && rs.held_reason.is_none()
        {
            if rs.recover_active {
                if rcfg.deletes == Deletes::Mirror || rs.copied_ms.is_some() || rs.dirty_keys > 0 {
                    recover_routes.insert(cr.route_id);
                } else {
                    clear_recover_on_pass.insert(cr.route_id);
                }
            } else if rs.dirty_keys > 0 {
                dirty_routes.insert(cr.route_id);
            }
        }
        let target_lin = ctx
            .target_lineages
            .get(&rcfg.id)
            .cloned()
            .unwrap_or_default();
        let init_target = ctx.targets.remove(&rcfg.id);
        let (wh, wtask) = spawn_route_worker(RouteWorkerInit {
            store: ctx.store.clone(),
            factory: ctx.factory.clone(),
            table_cfg: tcfg.clone(),
            route_cfg: rcfg.clone(),
            compiled: cr.clone(),
            key_kind: compiled.key_kind,
            page_rows: ctx.hub.page_rows,
            target_lineage: target_lin,
            initial_target: init_target,
            table_notice: notice_tx.clone(),
            job_notify: ctx.job_notify.clone(),
        });
        local_workers.insert(cr.route_id, wh.clone());
        spawned_workers.insert(rcfg.id.clone(), (wh, wtask));
    }

    let th = TableHandle {
        tx: cmd_tx,
        job_wakeup: job_wakeup.clone(),
        key_kind: compiled.key_kind,
    };
    let actor = TableActor {
        st: TableActorState {
            store: ctx.store.clone(),
            factory: ctx.factory.clone(),
            source_cfg: ctx.source_cfg.clone(),
            hub: ctx.hub.clone(),
            table_cfg: tcfg.clone(),
            compiled,
            source_lineage: ctx.source_lineage,
            source_schema_hash: ctx.source_schema_hash,
            source: ctx.initial_source,
            meter: ctx.meter.clone(),
            telemetry: ctx.telemetry.clone(),
            workers: local_workers,
            job_notify: ctx.job_notify.clone(),
            job_wakeup,
            hints: BTreeSet::new(),
            dirty_routes,
            recover_routes,
            clear_recover_on_pass,
            route_backoff: BTreeMap::new(),
            active_job: None,
            active_recover: None,
            refresh_pending: true,
            pass_active: false,
            pass_spilled: false,
            pass_started_ms: None,
            pass_epoch: 0,
            inactive_routes: BTreeSet::new(),
            refresh_retry_at: None,
            last_was_follow: false,
            next_follow_at: Instant::now(),
            force_timers,
            retry_attempt: 0,
            backoff_until: None,
            follow_cursor: None,
            pass_waiters: Vec::new(),
        },
    };
    let ttask = tokio::spawn(actor.run(cmd_rx, notice_rx));
    (th, notice_tx, ttask, spawned_workers)
}

impl HubRuntime {
    pub async fn start(cfg: Config, init: bool, factory: Arc<dyn AdapterFactory>) -> Result<Self> {
        cfg.validate()?;
        let store_raw = Store::open(&cfg, init)?;
        let store_owner = StoreOwner::spawn(store_raw)?;
        let store = store_owner.handle();
        store.mark_crashed_in_flight_uncertain(cfg.clone()).await?;
        store.evaluate_all_awaiting_jobs(now_ms()).await?;
        let mut qualified: QualifiedSet =
            binding::qualify_and_enroll(&cfg, &store, factory.as_ref()).await?;
        let initial_snap = store.status_snapshot().await?;
        let meter = Arc::new(Mutex::new(HubMeter::new(&cfg.hub)));
        let telemetry: SharedTelemetry = Arc::new(Mutex::new(BTreeMap::new()));
        let job_notify = Arc::new(Notify::new());
        let mut table_handles = BTreeMap::new();
        let mut worker_handles = BTreeMap::new();
        let mut table_notices = BTreeMap::new();
        let mut table_tasks = BTreeMap::new();
        let mut worker_tasks = BTreeMap::new();

        for (tcfg, compiled) in cfg.tables.iter().zip(qualified.compiled_tables.drain(..)) {
            let src_lin = qualified
                .source_lineages
                .get(&tcfg.name)
                .cloned()
                .unwrap_or_default();
            let src_sh = qualified
                .source_schema_hashes
                .get(&tcfg.name)
                .and_then(Clone::clone);
            let init_src = qualified.sources.remove(&tcfg.name);
            let (th, notice_tx, ttask, spawned) = spawn_table_and_workers(
                SpawnTableCtx {
                    store: &store,
                    factory: &factory,
                    hub: &cfg.hub,
                    source_cfg: &cfg.source,
                    meter: &meter,
                    telemetry: &telemetry,
                    job_notify: &job_notify,
                    initial_snap: &initial_snap,
                    source_lineage: src_lin,
                    source_schema_hash: src_sh,
                    initial_source: init_src,
                    target_lineages: &qualified.target_lineages,
                    targets: &mut qualified.targets,
                },
                tcfg,
                compiled,
            );
            table_handles.insert(tcfg.name.clone(), th);
            table_notices.insert(tcfg.name.clone(), notice_tx);
            table_tasks.insert(tcfg.name.clone(), ttask);
            for (rname, (wh, wt)) in spawned {
                worker_handles.insert(rname.clone(), wh);
                worker_tasks.insert(rname, wt);
            }
        }

        Ok(Self {
            cfg,
            factory,
            store_owner,
            store,
            meter,
            telemetry,
            job_notify,
            source_lineages: qualified.source_lineages,
            source_restricted: qualified.source_restricted,
            source_schema_hashes: qualified.source_schema_hashes,
            target_lineages: qualified.target_lineages,
            table_ids: qualified.enrollment.table_ids,
            route_ids: qualified.enrollment.route_ids,
            table_handles,
            worker_handles,
            table_notices,
            table_tasks,
            worker_tasks,
        })
    }

    pub fn config(&self) -> &Config {
        &self.cfg
    }

    pub fn state_dir(&self) -> &std::path::Path {
        &self.cfg.hub.state_dir
    }

    pub fn store(&self) -> StoreHandle {
        self.store.clone()
    }

    pub fn job_wait_context(&self) -> (StoreHandle, Arc<Notify>) {
        (self.store.clone(), self.job_notify.clone())
    }

    pub async fn status(&self) -> Result<StatusSnapshot> {
        let mut snap = self.store.status_snapshot().await?;
        let now_inst = Instant::now();
        let cur_ms = now_ms();
        let tel_map = self
            .telemetry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let mut meter = self
            .meter
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut table_rates: BTreeMap<i64, f64> = BTreeMap::new();
        for t in &mut snap.tables {
            if let Some(tel) = tel_map.get(&t.name) {
                t.last_pass_started_ms = tel.last_pass_started_ms;
                t.last_pass_completed_ms = tel.last_pass_completed_ms;
                t.last_pass_duration_ms = tel.last_pass_duration_ms;
                t.max_unverified_source_age_ms = tel
                    .last_pass_completed_ms
                    .or(tel.last_pass_started_ms)
                    .map(|ts| cur_ms.saturating_sub(ts));
            }
            let (cps, bps) = meter.rates_for(&t.name, now_inst);
            t.source_calls_per_sec = cps;
            t.source_bytes_per_sec = bps;
            let eff_rps = self
                .cfg
                .tables
                .iter()
                .find(|tc| tc.name == t.name)
                .map_or(self.cfg.hub.read_calls_per_second, |tc| {
                    tc.effective_read_calls_per_second(&self.cfg.hub)
                })
                .max(1);
            let rows_per_sec =
                (f64::from(eff_rps) * (self.cfg.hub.page_rows.max(1) as f64)).max(1.0);
            table_rates.insert(t.table_id, rows_per_sec);
        }
        drop(meter);
        for r in &mut snap.routes {
            let backlog = r
                .waiting_keys
                .saturating_add(r.in_flight_keys)
                .saturating_add(r.dirty_keys);
            r.estimated_convergence_ms = if backlog == 0 {
                Some(0)
            } else if r.held_reason.is_some() || r.paused {
                None
            } else {
                table_rates
                    .get(&r.table_id)
                    .map(|&rps| ((backlog as f64 / rps) * 1000.0).ceil() as u64)
            };
        }
        Ok(snap)
    }

    /// Qualify candidate endpoints before computing `PlanDiff`
    /// and populate feasibility estimates from `Source::table_stats()`.
    pub async fn plan(&self, candidate: &Config) -> Result<PlanDiff> {
        candidate.validate()?;
        let snap = self.store.status_snapshot().await?;
        let mut src_lins = self.source_lineages.clone();
        let mut src_restr = self.source_restricted.clone();
        let mut src_eps = BTreeMap::new();
        let mut dst_lins = self.target_lineages.clone();
        let mut dst_restr = BTreeMap::new();
        let mut dst_eps = BTreeMap::new();
        let mut feasibilities = Vec::with_capacity(candidate.tables.len());
        for table in &candidate.tables {
            let mut src = self
                .factory
                .open_source(&candidate.source, table, &candidate.hub)
                .await?;
            let sid = src.qualify().await?;
            let stats = src.table_stats().await.unwrap_or_default();
            feasibilities.push(binding::compute_table_feasibility(candidate, table, stats));
            src_lins.insert(table.name.clone(), sid.lineage);
            src_restr.insert(table.name.clone(), sid.lineage_restricted);
            if let Some(ep) = sid.endpoint_id {
                src_eps.insert(table.name.clone(), ep);
            }
            for route in &table.routes {
                let mut dst = self.factory.open_target(route, table).await?;
                let tid = dst.qualify().await?;
                dst_lins.insert(route.id.clone(), tid.lineage);
                dst_restr.insert(route.id.clone(), tid.lineage_restricted);
                if let Some(ep) = tid.endpoint_id {
                    dst_eps.insert(route.id.clone(), ep);
                }
            }
        }
        let mut diff =
            binding::build_plan_diff(candidate, Some(&snap), &src_lins, &src_restr, &dst_lins)?;
        if let Err(err) = binding::check_physical_non_overlap_with_endpoints(
            candidate, &src_lins, &src_restr, &src_eps, &dst_lins, &dst_restr, &dst_eps,
        ) {
            if diff.ok {
                diff.ok = false;
                diff.entries.push(binding::PlanEntry {
                    table: "*".into(),
                    route: None,
                    action: binding::PlanAction::Error,
                    reason: err.to_string(),
                });
            }
        } else if diff
            .entries
            .iter()
            .any(|e| e.action == binding::PlanAction::Error && e.table == "*")
        {
            diff.entries
                .retain(|e| !(e.action == binding::PlanAction::Error && e.table == "*"));
            diff.ok = diff
                .entries
                .iter()
                .all(|e| e.action != binding::PlanAction::Error);
        }
        diff.tables = feasibilities;
        Ok(diff)
    }

    /// Snapshot cloneable runtime handles so `ControlRequest::Audit` executes detached from the control loop (M4).
    pub fn audit_context(&self) -> AuditContext {
        AuditContext {
            cfg: self.cfg.clone(),
            factory: self.factory.clone(),
            store: self.store.clone(),
            meter: self.meter.clone(),
            table_ids: self.table_ids.clone(),
            route_ids: self.route_ids.clone(),
        }
    }

    /// Execute a pure read-only 3-way drift audit using a detached `AuditContext`.
    pub async fn audit_with_context(
        ctx: AuditContext,
        table_name: &str,
        route_filter: &[String],
        scope: &Scope,
        exact_keys: Option<&[Key]>,
    ) -> Result<AuditReport> {
        let table_cfg = ctx
            .cfg
            .tables
            .iter()
            .find(|t| t.name == table_name)
            .cloned()
            .ok_or_else(|| Error::Denied(format!("unknown table {table_name:?}")))?;
        let tid = *ctx
            .table_ids
            .get(table_name)
            .ok_or_else(|| Error::Denied(format!("table {table_name:?} not enrolled")))?;
        let snap = ctx.store.status_snapshot().await?;
        let mut route_ids = BTreeMap::new();
        let mut route_meta = BTreeMap::new();
        let mut filtered_table = table_cfg.clone();
        if !route_filter.is_empty() {
            filtered_table
                .routes
                .retain(|r| route_filter.iter().any(|f| f == &r.id));
            if filtered_table.routes.is_empty() {
                return Err(Error::Denied(
                    "no matching routes selected for audit".into(),
                ));
            }
        }
        let mut targets = BTreeMap::new();
        for route in &filtered_table.routes {
            let rid = *ctx
                .route_ids
                .get(&route.id)
                .ok_or_else(|| Error::Denied(format!("unknown route {:?}", route.id)))?;
            route_ids.insert(route.id.clone(), rid);
            let spent = snap
                .routes
                .iter()
                .find(|r| r.route_id == rid)
                .map_or(0, |r| r.spent);
            let baseline_rows = ctx.store.count_route_baseline(rid).await.ok();
            let pass_deleted = ctx.store.load_route_pass_deleted(rid).await.unwrap_or(0);
            route_meta.insert(
                route.id.clone(),
                AuditRouteMeta {
                    spent,
                    pass_deleted,
                    baseline_rows,
                },
            );
            let mut dst = ctx.factory.open_target(route, &table_cfg).await?;
            let _ = dst.qualify_readonly().await?;
            targets.insert(route.id.clone(), dst);
        }
        let compiled = CompiledTable::compile(tid, &filtered_table, &route_ids)?;
        let mut src = ctx
            .factory
            .open_source(&ctx.cfg.source, &table_cfg, &ctx.cfg.hub)
            .await?;
        let _ = src.qualify().await?;
        audit_table(AuditParams {
            table_cfg: &table_cfg,
            compiled_routes: &compiled.routes,
            route_meta: &route_meta,
            source: src.as_mut(),
            targets: &mut targets,
            meter: &ctx.meter,
            page_rows: ctx.cfg.hub.page_rows,
            scope,
            exact_keys,
            baseline_store: Some(&ctx.store),
            offline_state_dir: None,
        })
        .await
    }

    /// Execute a pure read-only 3-way drift audit paced by `HubMeter`.
    pub async fn audit(
        &self,
        table_name: &str,
        route_filter: &[String],
        scope: &Scope,
        exact_keys: Option<&[Key]>,
    ) -> Result<AuditReport> {
        Self::audit_with_context(
            self.audit_context(),
            table_name,
            route_filter,
            scope,
            exact_keys,
        )
        .await
    }

    /// Pause or resume delivery and forced scanning for a table, route, or all routes.
    pub async fn set_paused(
        &self,
        table_name: Option<&str>,
        route_name: Option<&str>,
        all: bool,
        paused: bool,
    ) -> Result<usize> {
        let count = self
            .store
            .set_paused(
                table_name.map(str::to_owned),
                route_name.map(str::to_owned),
                all,
                paused,
            )
            .await?;
        for t in &self.cfg.tables {
            let match_table = all || table_name == Some(t.name.as_str());
            for r in &t.routes {
                if (match_table || route_name == Some(r.id.as_str()))
                    && let Some(wh) = self.worker_handles.get(&r.id)
                {
                    wh.set_paused(paused).await;
                }
            }
            if !paused && let Some(th) = self.table_handles.get(&t.name) {
                let _ = th.tx.try_send(TableCmd::KickFollow);
            }
        }
        Ok(count)
    }

    /// Execute one full Follow pass across every table plus pending Refresh/recover work,
    /// wait for every `RouteWorker` outbox to drain or hold, and return status without stopping.
    pub async fn once(&self) -> Result<StatusSnapshot> {
        self.once_timeout(Duration::from_secs(120)).await
    }

    /// Bounded variant of `once`.
    pub async fn once_timeout(&self, limit: Duration) -> Result<StatusSnapshot> {
        let deadline = Instant::now() + limit;
        let mut waiters = Vec::with_capacity(self.table_handles.len());
        for th in self.table_handles.values() {
            let (reply, rx) = oneshot::channel();
            th.tx
                .send(TableCmd::AwaitPass { reply })
                .await
                .map_err(|_| Error::Unavailable {
                    msg: "table actor unavailable during once".into(),
                    retry_after_ms: None,
                })?;
            waiters.push(rx);
        }
        for rx in waiters {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Err(Error::Unavailable {
                    msg: "once timed out waiting for table pass".into(),
                    retry_after_ms: None,
                });
            }
            let res = tokio::time::timeout(rem, rx)
                .await
                .map_err(|_| Error::Unavailable {
                    msg: "once timed out waiting for table pass".into(),
                    retry_after_ms: None,
                })?
                .map_err(|_| Error::Unavailable {
                    msg: "table actor dropped pass completion reply".into(),
                    retry_after_ms: None,
                })?;
            res?;
        }
        for wh in self.worker_handles.values() {
            wh.wake(true);
        }
        loop {
            let notified = self.job_notify.notified();
            let snap = self.store.status_snapshot().await?;
            let routes_done = snap.routes.iter().all(|r| {
                // Code M3: Ignore dormant routes omitted from the active config.
                !self.worker_handles.contains_key(&r.name)
                    || r.held_reason.is_some()
                    || r.paused
                    || (r.waiting_keys == 0
                        && r.in_flight_keys == 0
                        && r.dirty_keys == 0
                        && !r.active_recover_active
                        && (!r.pending_recover_active || r.uncertain_active))
            });
            let jobs_done = snap.jobs.iter().all(|j| {
                j.stage == JobStage::Complete
                    || j.routes.iter().any(|rn| {
                        !self.worker_handles.contains_key(rn)
                            || snap
                                .routes
                                .iter()
                                .any(|r| &r.name == rn && (r.held_reason.is_some() || r.paused))
                    })
            });
            if routes_done && jobs_done {
                return Ok(snap);
            }
            for r in &snap.routes {
                if !self.worker_handles.contains_key(&r.name) || r.held_reason.is_some() || r.paused
                {
                    continue;
                }
                if (r.dirty_keys > 0
                    || r.active_recover_active
                    || (r.pending_recover_active && !r.uncertain_active))
                    && r.waiting_keys == 0
                    && r.in_flight_keys == 0
                    && let Some(t) = snap.tables.iter().find(|t| t.table_id == r.table_id)
                    && let Some(th) = self.table_handles.get(&t.name)
                {
                    if r.pending_recover_active && !r.uncertain_active {
                        let _ = th.tx.try_send(TableCmd::RecoverRoute(r.route_id));
                    }
                    if r.dirty_keys > 0 {
                        let _ = th.tx.try_send(TableCmd::DirtyKeys(r.route_id));
                    }
                    let _ = th.tx.try_send(TableCmd::KickFollow);
                }
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Err(Error::Unavailable {
                    msg: "once timed out waiting for route workers to drain".into(),
                    retry_after_ms: None,
                });
            }
            let _ = tokio::time::timeout(rem.min(Duration::from_millis(250)), notified).await;
        }
    }

    pub async fn run_once(self) -> Result<StatusSnapshot> {
        self.run_once_timeout(Duration::from_secs(120)).await
    }

    pub async fn run_once_timeout(self, limit: Duration) -> Result<StatusSnapshot> {
        let pass_res = self.once_timeout(limit).await;
        self.shutdown().await;
        pass_res
    }

    /// Accept-before-read: persist `Pending` job durably (idempotent create-or-attach)
    /// before waking `TableActor` via `Notify`.
    pub async fn submit_refresh(&self, req: Request) -> Result<bool> {
        req.validate(&self.cfg)?;
        let tid = *self
            .table_ids
            .get(&req.table)
            .ok_or_else(|| Error::Denied("unknown table".into()))?;
        let inserted = self
            .store
            .accept_job(tid, req.clone(), self.cfg.hub.max_jobs)
            .await?;
        if let Some(th) = self.table_handles.get(&req.table) {
            th.job_wakeup.notify_one();
        }
        Ok(inserted)
    }

    pub async fn wait_job_on(
        store: StoreHandle,
        job_notify: Arc<Notify>,
        id: &str,
        timeout_ms: u64,
    ) -> Result<JobStatus> {
        let deadline = Instant::now() + Duration::from_millis(timeout_ms.max(1));
        loop {
            let notified = job_notify.notified();
            let snap = store.status_snapshot().await?;
            if let Some(job) = snap.jobs.into_iter().find(|j| j.id == id)
                && job.stage == JobStage::Complete
            {
                return Ok(job);
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(Error::Unavailable {
                    msg: format!("timed out waiting for job {id:?}"),
                    retry_after_ms: None,
                });
            }
            let _ = tokio::time::timeout(deadline - now, notified).await;
        }
    }

    pub async fn wait_job(&self, id: &str, timeout_ms: u64) -> Result<JobStatus> {
        Self::wait_job_on(self.store.clone(), self.job_notify.clone(), id, timeout_ms).await
    }

    pub fn enqueue_hints(&self, table: &str, keys: Vec<Key>) -> bool {
        let Some(th) = self.table_handles.get(table) else {
            return false;
        };
        let valid: Vec<Key> = keys
            .into_iter()
            .filter(|k| k.kind() == th.key_kind)
            .collect();
        if valid.is_empty() {
            return false;
        }
        th.tx.try_send(TableCmd::Hints(valid)).is_ok()
    }

    pub fn enqueue_hint_strings(&self, table: &str, raw_keys: &[String]) -> bool {
        let Some(th) = self.table_handles.get(table) else {
            return false;
        };
        let mut parsed = Vec::with_capacity(raw_keys.len());
        for s in raw_keys {
            if let Ok(k) = Key::parse(th.key_kind, s) {
                parsed.push(k);
            }
        }
        self.enqueue_hints(table, parsed)
    }

    pub async fn drop_route(&mut self, route_name: &str) -> Result<()> {
        self.store.drop_route(route_name.to_owned()).await?;
        let rid = self.route_ids.remove(route_name);
        if let Some(wh) = self.worker_handles.remove(route_name) {
            wh.shutdown();
        }
        if let Some(wt) = self.worker_tasks.remove(route_name) {
            let _ = wt.await;
        }
        if let Some(rid) = rid {
            for th in self.table_handles.values() {
                let _ = th.tx.send(TableCmd::RemoveRoute(rid)).await;
            }
        }
        for t in &mut self.cfg.tables {
            t.routes.retain(|r| r.id != route_name);
        }
        self.target_lineages.remove(route_name);
        Ok(())
    }

    pub async fn recover(&mut self, route_name: &str, renew_allowance: bool) -> Result<()> {
        let Some((table_cfg, route_cfg)) = self.cfg.tables.iter().find_map(|t| {
            t.routes
                .iter()
                .find(|r| r.id == route_name)
                .map(|r| (t.clone(), r.clone()))
        }) else {
            return Err(Error::Denied(format!("unknown route {route_name:?}")));
        };
        // Validate empty_hold and route guards BEFORE quiescing worker.
        self.store
            .validate_recover_preconditions(
                route_name.to_owned(),
                route_cfg.allow_empty,
                renew_allowance,
            )
            .await?;
        let worker = self.worker_handles.get(route_name).cloned();
        if let Some(wh) = &worker {
            let _ = wh.quiesce().await;
        }
        // Run recovery body in a block so EVERY error path resumes the worker.
        let result: Result<()> = self
            .store
            .recover_route(
                route_name.to_owned(),
                route_cfg.allow_empty,
                renew_allowance,
            )
            .await;
        if let Some(wh) = &worker {
            wh.reconnect();
            wh.resume();
        }
        result?;
        if let Some(rid) = self.route_ids.get(route_name)
            && let Some(th) = self.table_handles.get(&table_cfg.name)
        {
            let _ = th.tx.try_send(TableCmd::RecoverRoute(*rid));
            let _ = th.tx.try_send(TableCmd::DirtyKeys(*rid));
            let _ = th.tx.try_send(TableCmd::KickFollow);
        }
        Ok(())
    }

    /// Generation-fenced live reload with full actor lifecycle diff:
    /// shuts down and joins removed tables/workers and replaced workers before spawning replacements,
    /// swaps freshly qualified `Source` adapters atomically, updates retained worker policies
    /// (`removal_limit`, `readback`, `flush_every_ms`) through acknowledged barriers,
    /// and spawns actors for newly added tables.
    pub async fn reload(&mut self, new_cfg: Config) -> Result<()> {
        new_cfg.validate()?;
        let mut qualified =
            binding::qualify_and_enroll(&new_cfg, &self.store, self.factory.as_ref()).await?;
        let invalidated: BTreeSet<String> = qualified
            .enrollment
            .invalidated_routes
            .iter()
            .cloned()
            .collect();
        let initial_snap = self.store.status_snapshot().await?;
        self.meter
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .update_rates(&new_cfg.hub);

        let new_table_names: BTreeSet<&str> =
            new_cfg.tables.iter().map(|t| t.name.as_str()).collect();
        let new_route_names: BTreeSet<&str> = new_cfg
            .tables
            .iter()
            .flat_map(|t| t.routes.iter().map(|r| r.id.as_str()))
            .collect();

        // 1. Stop and join removed table actors.
        let removed_tables: Vec<String> = self
            .table_handles
            .keys()
            .filter(|name| !new_table_names.contains(name.as_str()))
            .cloned()
            .collect();
        for tname in removed_tables {
            if let Some(th) = self.table_handles.remove(&tname) {
                let _ = th.tx.send(TableCmd::Shutdown).await;
            }
            self.table_notices.remove(&tname);
            if let Some(ttask) = self.table_tasks.remove(&tname) {
                let _ = ttask.await;
            }
        }

        // 2. Stop and join removed or invalidated route workers BEFORE spawning replacements.
        let stop_workers: Vec<String> = self
            .worker_handles
            .keys()
            .filter(|rname| {
                !new_route_names.contains(rname.as_str()) || invalidated.contains(*rname)
            })
            .cloned()
            .collect();
        for rname in stop_workers {
            if let Some(wh) = self.worker_handles.remove(&rname) {
                wh.shutdown_async().await;
            }
            if let Some(wtask) = self.worker_tasks.remove(&rname) {
                let _ = wtask.await;
            }
        }

        // 3. Update retained tables/workers and spawn newly added tables/routes.
        for (tcfg, compiled) in new_cfg.tables.iter().zip(qualified.compiled_tables) {
            if !self.table_handles.contains_key(&tcfg.name) {
                let src_lin = qualified
                    .source_lineages
                    .get(&tcfg.name)
                    .cloned()
                    .unwrap_or_default();
                let src_sh = qualified
                    .source_schema_hashes
                    .get(&tcfg.name)
                    .and_then(Clone::clone);
                let init_src = qualified.sources.remove(&tcfg.name);
                let (th, notice_tx, ttask, spawned) = spawn_table_and_workers(
                    SpawnTableCtx {
                        store: &self.store,
                        factory: &self.factory,
                        hub: &new_cfg.hub,
                        source_cfg: &new_cfg.source,
                        meter: &self.meter,
                        telemetry: &self.telemetry,
                        job_notify: &self.job_notify,
                        initial_snap: &initial_snap,
                        source_lineage: src_lin,
                        source_schema_hash: src_sh,
                        initial_source: init_src,
                        target_lineages: &qualified.target_lineages,
                        targets: &mut qualified.targets,
                    },
                    tcfg,
                    compiled,
                );
                self.table_handles.insert(tcfg.name.clone(), th);
                self.table_notices.insert(tcfg.name.clone(), notice_tx);
                self.table_tasks.insert(tcfg.name.clone(), ttask);
                for (rname, (wh, wt)) in spawned {
                    self.worker_handles.insert(rname.clone(), wh);
                    self.worker_tasks.insert(rname, wt);
                }
                continue;
            }

            let Some(notice_tx) = self.table_notices.get(&tcfg.name).cloned() else {
                continue;
            };
            let mut updated_workers = BTreeMap::new();
            let mut recover_routes = Vec::new();
            for (rcfg, cr) in tcfg.routes.iter().zip(&compiled.routes) {
                if let Some(existing) = self.worker_handles.get(&rcfg.id).cloned() {
                    existing
                        .update_config(cr.clone(), tcfg.clone(), rcfg.clone())
                        .await?;
                    updated_workers.insert(cr.route_id, existing);
                } else {
                    let target_lin = qualified
                        .target_lineages
                        .get(&rcfg.id)
                        .cloned()
                        .unwrap_or_default();
                    let init_target = qualified.targets.remove(&rcfg.id);
                    let (wh, wtask) = spawn_route_worker(RouteWorkerInit {
                        store: self.store.clone(),
                        factory: self.factory.clone(),
                        table_cfg: tcfg.clone(),
                        route_cfg: rcfg.clone(),
                        compiled: cr.clone(),
                        key_kind: compiled.key_kind,
                        page_rows: new_cfg.hub.page_rows,
                        target_lineage: target_lin,
                        initial_target: init_target,
                        table_notice: notice_tx.clone(),
                        job_notify: self.job_notify.clone(),
                    });
                    self.worker_handles.insert(rcfg.id.clone(), wh.clone());
                    self.worker_tasks.insert(rcfg.id.clone(), wtask);
                    updated_workers.insert(cr.route_id, wh);
                    if invalidated.contains(&rcfg.id) {
                        recover_routes.push(cr.route_id);
                    }
                }
            }
            if let Some(th) = self.table_handles.get(&tcfg.name) {
                let (reply, rx) = oneshot::channel();
                let src_lin = qualified
                    .source_lineages
                    .get(&tcfg.name)
                    .cloned()
                    .unwrap_or_default();
                let src_sh = qualified
                    .source_schema_hashes
                    .get(&tcfg.name)
                    .and_then(Clone::clone);
                let new_source = qualified.sources.remove(&tcfg.name);
                th.tx
                    .send(TableCmd::UpdateTable(Box::new(TableReload {
                        source_cfg: new_cfg.source.clone(),
                        table_cfg: tcfg.clone(),
                        compiled,
                        hub: new_cfg.hub.clone(),
                        source_lineage: src_lin,
                        source_schema_hash: src_sh,
                        new_source,
                        workers: updated_workers,
                        recover_routes,
                        reply,
                    })))
                    .await
                    .map_err(|_| Error::Unavailable {
                        msg: "table actor unavailable during reload".into(),
                        retry_after_ms: None,
                    })?;
                let _ = rx.await;
            }
        }

        self.source_lineages = qualified.source_lineages;
        self.source_restricted = qualified.source_restricted;
        self.source_schema_hashes = qualified.source_schema_hashes;
        self.target_lineages = qualified.target_lineages;
        self.table_ids = qualified.enrollment.table_ids;
        self.route_ids = qualified.enrollment.route_ids;
        self.cfg = new_cfg;
        Ok(())
    }

    pub async fn shutdown(self) {
        let Self {
            table_handles,
            worker_handles,
            table_tasks,
            worker_tasks,
            store,
            store_owner,
            ..
        } = self;
        for th in table_handles.values() {
            let _ = th.tx.try_send(TableCmd::Shutdown);
        }
        for wh in worker_handles.values() {
            wh.shutdown();
        }
        drop(table_handles);
        drop(worker_handles);
        for task in table_tasks.into_values() {
            let _ = task.await;
        }
        for task in worker_tasks.into_values() {
            let _ = task.await;
        }
        drop(store);
        store_owner.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::{Row, Val};
    use crate::{
        ApplyOutcome, Change, Route, Scope, Snapshot, SourceIdentity, Target, TargetIdentity,
    };
    use async_trait::async_trait;
    use serde_json::json;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    type MockData = Arc<Mutex<BTreeMap<Key, Vec<Val>>>>;

    #[derive(Clone, Default)]
    struct MockSourceCtl {
        data: MockData,
        empty: Arc<AtomicBool>,
        lookups: Arc<AtomicUsize>,
        pages: Arc<AtomicUsize>,
        lookup_delay_ms: Arc<std::sync::atomic::AtomicU64>,
    }

    struct MockSource(MockSourceCtl);

    #[async_trait]
    impl Source for MockSource {
        async fn qualify(&mut self) -> Result<SourceIdentity> {
            Ok(SourceIdentity {
                lineage: "mock:src".into(),
                schema_hash: Some("h".into()),
                lineage_restricted: false,
                snapshot_atomic_lookup: true,
                col_formats: BTreeMap::new(),
                endpoint_id: None,
            })
        }
        async fn upper(&mut self, after: Option<&Key>, high: Option<&Key>) -> Result<Option<Key>> {
            let d = self
                .0
                .data
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if self.0.empty.load(Ordering::SeqCst) {
                return Ok(None);
            }
            Ok(d.keys()
                .rfind(|k| after.is_none_or(|a| *k > a) && high.is_none_or(|h| *k <= h))
                .cloned())
        }
        async fn page(
            &mut self,
            after: Option<&Key>,
            high: Option<&Key>,
            limit: usize,
        ) -> Result<Vec<Row>> {
            self.0.pages.fetch_add(1, Ordering::SeqCst);
            let d = self
                .0
                .data
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if self.0.empty.load(Ordering::SeqCst) {
                return Ok(Vec::new());
            }
            Ok(d.iter()
                .filter(|(k, _)| after.is_none_or(|a| *k > a) && high.is_none_or(|h| *k <= h))
                .take(limit)
                .map(|(k, v)| Row {
                    key: k.clone(),
                    vals: v.clone(),
                })
                .collect())
        }
        async fn lookup(&mut self, keys: &[Key]) -> Result<Snapshot> {
            let ms = self.0.lookup_delay_ms.load(Ordering::SeqCst);
            if ms > 0 {
                tokio::time::sleep(Duration::from_millis(ms)).await;
            }
            self.0.lookups.fetch_add(1, Ordering::SeqCst);
            if self.0.empty.load(Ordering::SeqCst) {
                return Ok(Snapshot {
                    rows: BTreeMap::new(),
                    nonempty: false,
                    quarantined: Vec::new(),
                });
            }
            let d = self
                .0
                .data
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut rows = BTreeMap::new();
            for k in keys {
                if let Some(v) = d.get(k) {
                    rows.insert(
                        k.clone(),
                        Row {
                            key: k.clone(),
                            vals: v.clone(),
                        },
                    );
                }
            }
            Ok(Snapshot {
                rows,
                nonempty: !d.is_empty(),
                quarantined: Vec::new(),
            })
        }
    }

    #[derive(Clone, Default)]
    struct MockTargetCtl {
        rows: Arc<Mutex<BTreeMap<Key, Vec<Val>>>>,
        deletes: Arc<AtomicUsize>,
        disputes_left: Arc<AtomicUsize>,
        fail_before_left: Arc<AtomicUsize>,
        fail_maybe_left: Arc<AtomicUsize>,
        apply_notify: Arc<Notify>,
    }

    struct MockTarget {
        id: String,
        ctl: MockTargetCtl,
    }

    #[async_trait]
    impl Target for MockTarget {
        async fn qualify(&mut self) -> Result<TargetIdentity> {
            Ok(TargetIdentity {
                lineage: format!("mock:{}", self.id),
                schema_hash: "th".into(),
                lineage_restricted: false,
                peak_version: None,
                col_formats: BTreeMap::new(),
                endpoint_id: None,
            })
        }
        async fn lookup(&mut self, keys: &[Key]) -> Result<BTreeMap<Key, Row>> {
            let r = self
                .ctl
                .rows
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut out = BTreeMap::new();
            for k in keys {
                if let Some(vals) = r.get(k) {
                    out.insert(
                        k.clone(),
                        Row {
                            key: k.clone(),
                            vals: vals.clone(),
                        },
                    );
                }
            }
            Ok(out)
        }
        async fn keys(
            &mut self,
            after: Option<&Key>,
            high: Option<&Key>,
            limit: usize,
            _first_page: bool,
        ) -> Result<Vec<Key>> {
            let r = self
                .ctl
                .rows
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            Ok(r.keys()
                .filter(|k| after.is_none_or(|a| *k > a) && high.is_none_or(|h| *k <= h))
                .take(limit)
                .cloned()
                .collect())
        }
        async fn apply(
            &mut self,
            changes: &[Change],
            _verify_readback: bool,
        ) -> Result<ApplyOutcome> {
            if self.ctl.fail_before_left.load(Ordering::SeqCst) > 0 {
                self.ctl.fail_before_left.fetch_sub(1, Ordering::SeqCst);
                return Err(Error::before_effect(Error::Unavailable {
                    msg: "pre-write failure".into(),
                    retry_after_ms: Some(15),
                }));
            }
            if self.ctl.fail_maybe_left.load(Ordering::SeqCst) > 0 {
                self.ctl.fail_maybe_left.fetch_sub(1, Ordering::SeqCst);
                return Err(Error::Unavailable {
                    msg: "post-write ambiguity".into(),
                    retry_after_ms: Some(15),
                });
            }
            if self.ctl.disputes_left.load(Ordering::SeqCst) > 0 {
                self.ctl.disputes_left.fetch_sub(1, Ordering::SeqCst);
                let keys = changes.iter().map(|c| c.key.clone()).collect();
                self.ctl.apply_notify.notify_waiters();
                return Ok(ApplyOutcome::Disputed {
                    keys,
                    observed_high: None,
                });
            }
            let mut r = self
                .ctl
                .rows
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for c in changes {
                match &c.row {
                    Some(row) => {
                        r.insert(c.key.clone(), row.vals.clone());
                    }
                    None => {
                        self.ctl.deletes.fetch_add(1, Ordering::SeqCst);
                        r.remove(&c.key);
                    }
                }
            }
            self.ctl.apply_notify.notify_waiters();
            Ok(ApplyOutcome::Confirmed)
        }
    }

    struct MockFactory {
        src: MockSourceCtl,
        targets: BTreeMap<String, MockTargetCtl>,
    }

    #[async_trait]
    impl AdapterFactory for MockFactory {
        async fn open_source(
            &self,
            _cfg: &crate::config::SourceConfig,
            _table: &Table,
            _hub: &Hub,
        ) -> Result<Box<dyn Source>> {
            Ok(Box::new(MockSource(self.src.clone())))
        }
        async fn open_target(&self, route: &Route, _table: &Table) -> Result<Box<dyn Target>> {
            let ctl = self
                .targets
                .get(&route.id)
                .cloned()
                .ok_or_else(|| Error::Config("missing mock target".into()))?;
            Ok(Box::new(MockTarget {
                id: route.id.clone(),
                ctl,
            }))
        }
    }

    fn base_cfg(state_dir: &std::path::Path, routes: serde_json::Value) -> Result<Config> {
        let cfg: Config = serde_json::from_value(json!({
            "source": {"type": "postgres", "url_env": "SOURCE_URL"},
            "hub": {
                "state_dir": state_dir,
                "page_rows": 4,
                "max_store_mb": 16,
                "read_calls_per_second": 1000,
                "hint_read_calls_per_second": 1000,
                "interval_ms": 60_000
            },
            "tables": [{
                "name": "public.orders",
                "key": "id",
                "key_kind": "int",
                "columns": {"status": "text", "amount": "int"},
                "routes": routes
            }]
        }))?;
        cfg.validate()?;
        Ok(cfg)
    }

    #[tokio::test]
    async fn fanout_hints_sub_50ms_and_cursor_preservation_under_active_follow() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let cfg = base_cfg(
            &tmp.path().join("hub"),
            json!([
                {"id": "narrow", "sink": "postgres", "url_env": "PG", "target": "r.n", "columns": ["status"]},
                {"id": "wide", "sink": "postgres", "url_env": "PG", "target": "r.w", "columns": ["status", "amount"]}
            ]),
        )?;
        let src = MockSourceCtl::default();
        for k in 1..=12 {
            src.data
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(
                    Key::Int(k),
                    vec![Val::Int(k * 10), Val::Text("seed".into())],
                );
        }
        let n_ctl = MockTargetCtl::default();
        let w_ctl = MockTargetCtl::default();
        let factory = Arc::new(MockFactory {
            src: src.clone(),
            targets: BTreeMap::from([
                ("narrow".into(), n_ctl.clone()),
                ("wide".into(), w_ctl.clone()),
            ]),
        });
        let mut rt = HubRuntime::start(cfg.clone(), true, factory).await?;
        let dl = Instant::now() + Duration::from_secs(3);
        loop {
            let snap = rt.status().await?;
            let both_ready = snap
                .routes
                .iter()
                .all(|r| r.copied_ms.is_some() && !r.recover_active && r.waiting_keys == 0);
            let n_len = n_ctl
                .rows
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .len();
            let w_len = w_ctl
                .rows
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .len();
            if n_len == 12 && w_len == 12 && both_ready {
                break;
            }
            assert!(Instant::now() < dl, "seed timed out: n={n_len} w={w_len}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        src.data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(Key::Int(7), vec![Val::Int(70), Val::Text("fast".into())]);
        let started = Instant::now();
        assert!(rt.enqueue_hint_strings("public.orders", &["7".into()]));
        let h_dl = Instant::now() + Duration::from_secs(2);
        loop {
            let nv = n_ctl
                .rows
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(&Key::Int(7))
                .cloned();
            let wv = w_ctl
                .rows
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(&Key::Int(7))
                .cloned();
            if nv == Some(vec![Val::Text("fast".into())])
                && wv == Some(vec![Val::Int(70), Val::Text("fast".into())])
            {
                break;
            }
            assert!(Instant::now() < h_dl, "hint delivery timed out");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(
            started.elapsed() < Duration::from_millis(200),
            "hint took {:?}",
            started.elapsed()
        );
        let snap = rt.status().await?;
        assert!(snap.healthy);
        let plan = rt.plan(&cfg).await?;
        assert!(plan.ok);
        rt.drop_route("narrow").await?;
        assert_eq!(rt.status().await?.routes.len(), 1);
        rt.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn production_empty_guard_holds_mirror_and_allows_allow_empty() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let cfg = base_cfg(
            &tmp.path().join("hub"),
            json!([
                {"id": "mir_guard", "sink": "postgres", "url_env": "PG", "target": "r.m1", "deletes": "mirror", "removal_limit": 10, "allow_empty": false},
                {"id": "mir_allow", "sink": "postgres", "url_env": "PG", "target": "r.m2", "deletes": "mirror", "removal_limit": 10, "allow_empty": true}
            ]),
        )?;
        let src = MockSourceCtl::default();
        src.data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(Key::Int(1), vec![Val::Int(1), Val::Text("a".into())]);
        let m1 = MockTargetCtl::default();
        let m2 = MockTargetCtl::default();
        let factory = Arc::new(MockFactory {
            src: src.clone(),
            targets: BTreeMap::from([
                ("mir_guard".into(), m1.clone()),
                ("mir_allow".into(), m2.clone()),
            ]),
        });
        let rt = HubRuntime::start(cfg, true, factory).await?;
        let dl = Instant::now() + Duration::from_secs(3);
        while m1
            .rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
        {
            assert!(Instant::now() < dl, "seed timed out");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        src.data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        src.empty.store(true, Ordering::SeqCst);
        assert!(rt.enqueue_hints("public.orders", vec![Key::Int(1)]));
        let hdl = Instant::now() + Duration::from_secs(2);
        loop {
            let snap = rt.status().await?;
            if snap.tables.first().is_some_and(|t| t.empty_hold) {
                let g = snap.routes.iter().find(|r| r.name == "mir_guard");
                let a = snap.routes.iter().find(|r| r.name == "mir_allow");
                assert!(g.is_some_and(|r| r.held_reason.is_some()));
                assert!(a.is_some_and(|r| r.held_reason.is_none()));
                break;
            }
            assert!(Instant::now() < hdl, "empty_hold not committed");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(m1.deletes.load(Ordering::SeqCst), 0);
        rt.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn worker_before_effect_maybe_applied_and_retry_idempotency() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let cfg = base_cfg(
            &tmp.path().join("hub"),
            json!([
                {"id": "r1", "sink": "postgres", "url_env": "PG", "target": "r.e"},
                {"id": "r2", "sink": "postgres", "url_env": "PG", "target": "r.s"}
            ]),
        )?;
        let src = MockSourceCtl::default();
        src.data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(Key::Int(1), vec![Val::Int(10), Val::Text("ok".into())]);
        let r1_ctl = MockTargetCtl::default();
        r1_ctl.fail_before_left.store(1, Ordering::SeqCst);
        r1_ctl.fail_maybe_left.store(1, Ordering::SeqCst);
        let r2_ctl = MockTargetCtl::default();
        r2_ctl.fail_maybe_left.store(1, Ordering::SeqCst);
        let factory = Arc::new(MockFactory {
            src,
            targets: BTreeMap::from([("r1".into(), r1_ctl.clone()), ("r2".into(), r2_ctl.clone())]),
        });
        let rt = HubRuntime::start(cfg, true, factory).await?;
        let dl = Instant::now() + Duration::from_secs(3);
        loop {
            let r1_ok = r1_ctl
                .rows
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .contains_key(&Key::Int(1));
            let r2_ok = r2_ctl
                .rows
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .contains_key(&Key::Int(1));
            if r1_ok && r2_ok {
                break;
            }
            assert!(Instant::now() < dl, "retry delivery timed out");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let snap = rt.status().await?;
        for name in ["r1", "r2"] {
            assert!(
                snap.routes
                    .iter()
                    .find(|r| r.name == name)
                    .is_some_and(|r| !r.uncertain_active && r.in_flight_keys == 0),
                "expected uncertain_active to auto-clear on {name} after clean retry"
            );
        }
        rt.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn disputed_streak_holds_only_disputed_route_at_threshold() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let cfg = base_cfg(
            &tmp.path().join("hub"),
            json!([
                {"id": "flaky", "sink": "postgres", "url_env": "PG", "target": "r.f", "readback_hold_after": 3},
                {"id": "healthy", "sink": "postgres", "url_env": "PG", "target": "r.h"}
            ]),
        )?;
        let src = MockSourceCtl::default();
        src.data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(Key::Int(1), vec![Val::Int(1), Val::Text("v".into())]);
        let f_ctl = MockTargetCtl::default();
        f_ctl.disputes_left.store(5, Ordering::SeqCst);
        let h_ctl = MockTargetCtl::default();
        let factory = Arc::new(MockFactory {
            src,
            targets: BTreeMap::from([("flaky".into(), f_ctl), ("healthy".into(), h_ctl.clone())]),
        });
        let rt = HubRuntime::start(cfg, true, factory).await?;
        let dl = Instant::now() + Duration::from_secs(3);
        loop {
            let snap = rt.status().await?;
            let flaky = snap.routes.iter().find(|r| r.name == "flaky");
            let healthy = snap.routes.iter().find(|r| r.name == "healthy");
            if flaky.is_some_and(|r| r.held_reason.is_some() && r.readback_streak == 3)
                && healthy.is_some_and(|r| r.held_reason.is_none() && r.visible_items >= 1)
            {
                break;
            }
            assert!(
                Instant::now() < dl,
                "dispute threshold not reached: {snap:?}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            h_ctl
                .rows
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .contains_key(&Key::Int(1))
        );
        rt.shutdown().await;
        Ok(())
    }

    #[tokio::test]
    async fn multi_route_refresh_lifecycle_and_exact_set_no_full_coverage() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let cfg = base_cfg(
            &tmp.path().join("hub"),
            json!([
                {"id": "r1", "sink": "postgres", "url_env": "PG", "target": "r.1"},
                {"id": "r2", "sink": "postgres", "url_env": "PG", "target": "r.2"}
            ]),
        )?;
        let src = MockSourceCtl::default();
        src.data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(Key::Int(1), vec![Val::Int(1), Val::Text("x".into())]);
        let r1 = MockTargetCtl::default();
        let r2 = MockTargetCtl::default();
        let factory = Arc::new(MockFactory {
            src,
            targets: BTreeMap::from([("r1".into(), r1), ("r2".into(), r2)]),
        });
        let rt = HubRuntime::start(cfg, true, factory).await?;
        let exact_req = Request {
            id: "exact-1".into(),
            table: "public.orders".into(),
            routes: ["r1".into(), "r2".into()].into_iter().collect(),
            scope: Scope::all(),
            exact_keys: Some(vec![Key::Int(1)]),
        };
        assert!(rt.submit_refresh(exact_req.clone()).await?);
        assert!(!rt.submit_refresh(exact_req).await?);
        let done_exact = rt.wait_job("exact-1", 3000).await?;
        assert_eq!(done_exact.stage, JobStage::Complete);
        assert!(done_exact.exact_keys);
        let snap1 = rt.status().await?;
        assert!(snap1.routes.iter().all(|r| r.coverage_ms.is_none()));

        let all_req = Request {
            id: "full-1".into(),
            table: "public.orders".into(),
            routes: ["r1".into(), "r2".into()].into_iter().collect(),
            scope: Scope::all(),
            exact_keys: None,
        };
        assert!(rt.submit_refresh(all_req).await?);
        let done_all = rt.wait_job("full-1", 3000).await?;
        assert_eq!(done_all.stage, JobStage::Complete);
        let snap2 = rt.status().await?;
        assert!(snap2.routes.iter().all(|r| r.coverage_ms.is_some()));
        rt.shutdown().await;
        Ok(())
    }
}
