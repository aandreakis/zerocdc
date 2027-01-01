//! Single production acquisition path for Follow, Fast-Lane Hints, Refresh, and Recovery.

use crate::codec::{CompiledRoute, CompiledTable, Key, Row, Val, digest_vals, project_vals};
use crate::config::{Deletes, Hub, Table};
use crate::store::{
    OwnedCursorUpdate, OwnedForcedPage, OwnedSharedPage, StoreHandle, TableCursor,
    load_audit_digests_offline,
};
use crate::{AuditReport, Error, Result, RouteAuditReport, Scope, Source, Target};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::Instant;

/// Simple token spacing meter (zero floating-point drift on idle gaps).
#[derive(Debug)]
struct CallBucket {
    next_at: Instant,
}

impl CallBucket {
    fn new(now: Instant) -> Self {
        Self { next_at: now }
    }

    fn ready_at(&self) -> Instant {
        self.next_at
    }

    fn reserve(&mut self, now: Instant, rate_per_sec: u32) -> Instant {
        let rate = rate_per_sec.max(1);
        let step = Duration::from_secs_f64(1.0 / f64::from(rate));
        let slot = self.next_at.max(now);
        self.next_at = slot + step;
        slot
    }
}

#[derive(Debug)]
struct ByteBucket {
    next_at: Instant,
}

impl ByteBucket {
    fn new(now: Instant) -> Self {
        Self { next_at: now }
    }

    fn charge(&mut self, now: Instant, bytes_per_sec: u64, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let rate = bytes_per_sec.max(1);
        let nanos = (u128::from(bytes) * 1_000_000_000u128) / u128::from(rate);
        let dur =
            Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX).min(10_000_000_000));
        let base = self.next_at.max(now);
        self.next_at = base + dur;
    }

    fn ready_at(&self) -> Instant {
        self.next_at
    }
}

const RATE_WINDOW: Duration = Duration::from_secs(10);

fn prune_events(events: &mut VecDeque<(Instant, u64)>, now: Instant) {
    while let Some(&(ts, _)) = events.front() {
        if now.saturating_duration_since(ts) > RATE_WINDOW {
            events.pop_front();
        } else {
            break;
        }
    }
}

fn rate_from_events(events: &mut VecDeque<(Instant, u64)>, now: Instant) -> f64 {
    prune_events(events, now);
    let total: u64 = events.iter().map(|(_, n)| *n).sum();
    if total == 0 {
        return 0.0;
    }
    let span = events
        .front()
        .map(|(ts, _)| now.saturating_duration_since(*ts).as_secs_f64())
        .unwrap_or(1.0)
        .max(1.0);
    total as f64 / span
}

/// Global + per-table call/byte rate meter with optional dedicated fast-lane hint bucket
/// and rolling rate telemetry.
pub struct HubMeter {
    global_calls: CallBucket,
    global_bytes: ByteBucket,
    hint_calls: Option<CallBucket>,
    table_calls: BTreeMap<String, CallBucket>,
    table_bytes: BTreeMap<String, ByteBucket>,
    call_events: BTreeMap<String, VecDeque<(Instant, u64)>>,
    byte_events: BTreeMap<String, VecDeque<(Instant, u64)>>,
    hub_call_rate: u32,
    hub_hint_rate: Option<u32>,
    hub_byte_rate: u64,
}

impl HubMeter {
    pub fn new(hub: &Hub) -> Self {
        let now = Instant::now();
        Self {
            global_calls: CallBucket::new(now),
            global_bytes: ByteBucket::new(now),
            hint_calls: hub.hint_read_calls_per_second.map(|_| CallBucket::new(now)),
            table_calls: BTreeMap::new(),
            table_bytes: BTreeMap::new(),
            call_events: BTreeMap::new(),
            byte_events: BTreeMap::new(),
            hub_call_rate: hub.read_calls_per_second,
            hub_hint_rate: hub.hint_read_calls_per_second,
            hub_byte_rate: hub.bytes_per_second,
        }
    }

    pub fn rates_for(&mut self, table: &str, now: Instant) -> (f64, f64) {
        let cps = self
            .call_events
            .get_mut(table)
            .map_or(0.0, |ev| rate_from_events(ev, now));
        let bps = self
            .byte_events
            .get_mut(table)
            .map_or(0.0, |ev| rate_from_events(ev, now));
        (cps, bps)
    }

    pub fn update_rates(&mut self, hub: &Hub) {
        let now = Instant::now();
        self.hub_call_rate = hub.read_calls_per_second;
        self.hub_hint_rate = hub.hint_read_calls_per_second;
        self.hub_byte_rate = hub.bytes_per_second;
        match (self.hint_calls.is_some(), hub.hint_read_calls_per_second) {
            (false, Some(_)) => self.hint_calls = Some(CallBucket::new(now)),
            (true, None) => self.hint_calls = None,
            _ => {}
        }
    }

    pub fn ready_at(&self, table: &str, is_hint: bool, now: Instant) -> Instant {
        if is_hint && let Some(hb) = &self.hint_calls {
            return hb.ready_at().max(now);
        }
        let tc = self
            .table_calls
            .get(table)
            .map(CallBucket::ready_at)
            .unwrap_or(now);
        let tb = self
            .table_bytes
            .get(table)
            .map(ByteBucket::ready_at)
            .unwrap_or(now);
        self.global_calls
            .ready_at()
            .max(self.global_bytes.ready_at())
            .max(tc)
            .max(tb)
            .max(now)
    }

    pub fn reserve_call(&mut self, table: &Table, is_hint: bool) -> Instant {
        let now = Instant::now();
        let ev = self.call_events.entry(table.name.clone()).or_default();
        prune_events(ev, now);
        ev.push_back((now, 1));
        if is_hint && let (Some(hb), Some(rate)) = (&mut self.hint_calls, self.hub_hint_rate) {
            return hb.reserve(now, rate);
        }
        let g = self.global_calls.reserve(now, self.hub_call_rate);
        let t_rate = table.effective_read_calls_per_second(&Hub {
            read_calls_per_second: self.hub_call_rate,
            ..Hub::default()
        });
        let tb = self
            .table_calls
            .entry(table.name.clone())
            .or_insert_with(|| CallBucket::new(now));
        let t_slot = tb.reserve(now, t_rate);
        g.max(t_slot).max(self.global_bytes.ready_at()).max(
            self.table_bytes
                .get(&table.name)
                .map(ByteBucket::ready_at)
                .unwrap_or(now),
        )
    }

    pub fn charge_bytes(&mut self, table: &Table, bytes: u64, is_hint: bool) {
        if bytes == 0 {
            return;
        }
        let now = Instant::now();
        let ev = self.byte_events.entry(table.name.clone()).or_default();
        prune_events(ev, now);
        ev.push_back((now, bytes));
        if is_hint && self.hint_calls.is_some() {
            return;
        }
        self.global_bytes.charge(now, self.hub_byte_rate, bytes);
        let t_rate = table.bytes_per_second.unwrap_or(self.hub_byte_rate);
        let tb = self
            .table_bytes
            .entry(table.name.clone())
            .or_insert_with(|| ByteBucket::new(now));
        tb.charge(now, t_rate, bytes);
    }
}

pub type SharedMeter = Arc<Mutex<HubMeter>>;

pub async fn pace_call(meter: &SharedMeter, table: &Table, is_hint: bool) {
    let slot = meter
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .reserve_call(table, is_hint);
    let now = Instant::now();
    if slot > now {
        tokio::time::sleep_until(slot).await;
    }
}

fn estimate_row_bytes(vals: &[Val]) -> u64 {
    vals.iter().fold(16u64, |acc, v| {
        acc.saturating_add(match v {
            Val::Null => 1,
            Val::Bool(_) => 2,
            Val::Date(_) => 4,
            Val::Int(_) | Val::Timestamp(_) => 8,
            Val::Uuid(_) => 16,
            Val::Text(s) | Val::Decimal(s) | Val::Json(s) => s.len() as u64 + 4,
        })
    })
}

/// Immediate strict predecessor for ordered keys where one exists cleanly.
fn key_predecessor(key: &Key) -> Option<Key> {
    match key {
        Key::Int(v) if *v > i64::MIN => Some(Key::Int(v - 1)),
        Key::Uuid(b) => {
            let n = u128::from_be_bytes(*b);
            if n > 0 {
                Some(Key::Uuid((n - 1).to_be_bytes()))
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Outcome of one Follow or Hint acquisition step.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StepOutcome {
    Idle,
    EmptyHeld,
    Progressed {
        enqueued_routes: Vec<i64>,
        spilled_span_routes: Vec<i64>,
        spilled_dirty_routes: Vec<i64>,
    },
    PassCompleted {
        enqueued_routes: Vec<i64>,
        spilled_span_routes: Vec<i64>,
        spilled_dirty_routes: Vec<i64>,
    },
}

/// Callback used by forced Mirror refresh/recovery to enumerate keys from the owning `RouteWorker`.
pub type TargetKeysFn = Box<
    dyn FnMut(Option<Key>, Option<Key>, usize, bool) -> oneshot::Receiver<Result<Vec<Key>>> + Send,
>;

/// Callback used by compare-before-write Refresh to inspect actual consumer-reader rows.
pub type TargetLookupFn =
    Box<dyn FnMut(Vec<Key>) -> oneshot::Receiver<Result<BTreeMap<Key, Row>>> + Send>;

fn charge_rows_bytes(
    meter: &SharedMeter,
    table_cfg: &Table,
    rows: impl Iterator<Item = usize>,
    is_hint: bool,
) {
    let bytes: u64 = rows.fold(0u64, |acc, b| acc.saturating_add(b as u64));
    meter
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .charge_bytes(table_cfg, bytes, is_hint);
}

/// Single strict-exclusive Follow step (`key > after AND key <= end`).
/// Atomically commits `empty_hold` immediately when `source.upper(None, None)` returns `None`,
/// BEFORE any `max_baseline_key`, pacing sleep, page read, or delete dispatch.
pub async fn follow_step(
    store: &StoreHandle,
    compiled: &CompiledTable,
    table_cfg: &Table,
    source: &mut dyn Source,
    meter: &SharedMeter,
    page_rows: usize,
    cached_cursor: &mut Option<TableCursor>,
) -> Result<StepOutcome> {
    let cursor = match cached_cursor.clone() {
        Some(c) => c,
        None => {
            let loaded = store
                .load_table_cursor(compiled.table_id, compiled.key_kind)
                .await?;
            *cached_cursor = Some(loaded.clone());
            loaded
        }
    };
    let limit = page_rows.max(1);

    // No pass active: open a fresh pass bounded by max(source.upper, max_baseline_key).
    if cursor.cursor.is_none() && cursor.end.is_none() {
        pace_call(meter, table_cfg, false).await;
        let src_upper = source.upper(None, None).await?;
        let Some(src_end) = src_upper else {
            // Immediate atomic empty hold BEFORE max_baseline_key or any second query/sleep.
            store
                .commit_empty_hold(
                    compiled.table_id,
                    compiled.routes.clone(),
                    "source table is empty".into(),
                )
                .await?;
            let has_allow_empty = compiled.routes.iter().any(|r| r.allow_empty);
            if has_allow_empty
                && let Some(end) = store
                    .max_baseline_key(compiled.table_id, compiled.key_kind)
                    .await?
            {
                let generation = store
                    .start_pass(compiled.table_id, Some(end.clone()))
                    .await?;
                *cached_cursor = Some(TableCursor {
                    generation,
                    cursor: None,
                    end: Some(end),
                    empty_hold: true,
                });
                return Ok(StepOutcome::Progressed {
                    enqueued_routes: Vec::new(),
                    spilled_span_routes: Vec::new(),
                    spilled_dirty_routes: Vec::new(),
                });
            }
            *cached_cursor = None;
            return Ok(StepOutcome::EmptyHeld);
        };
        let base_max = store
            .max_baseline_key(compiled.table_id, compiled.key_kind)
            .await?;
        let pass_end = match base_max {
            Some(bm) if bm > src_end => bm,
            _ => src_end,
        };
        if cursor.empty_hold {
            store.clear_empty_hold(compiled.table_id).await?;
        }
        let generation = store
            .start_pass(compiled.table_id, Some(pass_end.clone()))
            .await?;
        *cached_cursor = Some(TableCursor {
            generation,
            cursor: None,
            end: Some(pass_end),
            empty_hold: false,
        });
        return Ok(StepOutcome::Progressed {
            enqueued_routes: Vec::new(),
            spilled_span_routes: Vec::new(),
            spilled_dirty_routes: Vec::new(),
        });
    }

    let after = cursor.cursor.clone();
    let end = cursor.end.clone();
    let generation = cursor.generation;

    pace_call(meter, table_cfg, false).await;
    let batch = source
        .page_batch(after.as_ref(), end.as_ref(), limit)
        .await?;
    let rows = batch.rows;
    let mut quarantined_keys: BTreeSet<Key> =
        batch.quarantined.iter().map(|(k, _)| k.clone()).collect();
    let page_bytes: u64 = rows.iter().map(|r| estimate_row_bytes(&r.vals)).sum();
    meter
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .charge_bytes(table_cfg, page_bytes, false);

    let base_keys = store
        .list_baseline_keys(
            compiled.table_id,
            compiled.key_kind,
            after.clone(),
            end.clone(),
            limit,
        )
        .await?;

    // Exact merged-prefix window: never advance past a truncated stream.
    let src_total = rows.len() + batch.quarantined.len();
    let src_cap = if src_total >= limit {
        rows.last()
            .map(|r| r.key.clone())
            .into_iter()
            .chain(batch.quarantined.iter().map(|(k, _)| k.clone()))
            .max()
    } else {
        None
    };
    let base_cap = if base_keys.len() >= limit {
        base_keys.last().cloned()
    } else {
        None
    };
    let window_end = match (src_cap, base_cap) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };
    let scan_high = window_end.clone().or_else(|| end.clone());

    let mut observations: BTreeMap<Key, Option<Vec<Val>>> = BTreeMap::new();
    for r in &rows {
        if window_end.as_ref().is_none_or(|w| &r.key <= w) {
            observations.insert(r.key.clone(), Some(r.vals.clone()));
        }
    }

    // Collect nominees absent from the source page (excluding quarantined keys).
    let mut nominees: BTreeSet<Key> = BTreeSet::new();
    for k in &base_keys {
        if window_end.as_ref().is_none_or(|w| k <= w)
            && !observations.contains_key(k)
            && !quarantined_keys.contains(k)
        {
            nominees.insert(k.clone());
        }
    }
    for r in &compiled.routes {
        let dirty = store
            .list_dirty_keys(
                r.route_id,
                compiled.key_kind,
                after.clone(),
                scan_high.clone(),
                limit,
            )
            .await?;
        for k in dirty {
            if window_end.as_ref().is_none_or(|w| &k <= w)
                && !observations.contains_key(&k)
                && !quarantined_keys.contains(&k)
            {
                nominees.insert(k);
            }
        }
    }

    if rows.is_empty() && quarantined_keys.is_empty() && nominees.is_empty() && after.is_none() {
        pace_call(meter, table_cfg, false).await;
        let snap = source.lookup(&[]).await?;
        if !snap.nonempty {
            store
                .commit_empty_hold(
                    compiled.table_id,
                    compiled.routes.clone(),
                    "source table is empty".into(),
                )
                .await?;
            *cached_cursor = None;
            return Ok(StepOutcome::EmptyHeld);
        }
    }

    if !nominees.is_empty() {
        let nom_vec: Vec<Key> = nominees.into_iter().collect();
        pace_call(meter, table_cfg, false).await;
        let snap = source.lookup(&nom_vec).await?;
        charge_rows_bytes(
            meter,
            table_cfg,
            snap.rows
                .values()
                .map(|r| estimate_row_bytes(&r.vals) as usize),
            false,
        );
        if !snap.nonempty {
            store
                .commit_empty_hold(
                    compiled.table_id,
                    compiled.routes.clone(),
                    "source table is empty".into(),
                )
                .await?;
            if !compiled.routes.iter().any(|r| r.allow_empty) {
                *cached_cursor = None;
                return Ok(StepOutcome::EmptyHeld);
            }
        }
        let lookup_q: BTreeSet<Key> = snap.quarantined.into_iter().collect();
        for k in nom_vec {
            if lookup_q.contains(&k) {
                quarantined_keys.insert(k);
                continue;
            }
            if let Some(row) = snap.rows.get(&k) {
                observations.insert(k, Some(row.vals.clone()));
            } else {
                observations.insert(k, None);
            }
        }
    }

    let q_in_window: Vec<Key> = quarantined_keys
        .into_iter()
        .filter(|k| window_end.as_ref().is_none_or(|w| k <= w))
        .collect();
    let cursor_update = match window_end {
        Some(w) => OwnedCursorUpdate::Advance { cursor: w, end },
        None => OwnedCursorUpdate::Complete { generation },
    };
    let summary = store
        .admit_shared_page(OwnedSharedPage {
            table_id: compiled.table_id,
            table_gen: Some(compiled.table_gen),
            key_kind: compiled.key_kind,
            snapshot_atomic_lookup: compiled.snapshot_atomic_lookup,
            routes: compiled.routes.clone(),
            observations,
            quarantined: q_in_window,
            cursor: cursor_update.clone(),
            generation: Some(generation),
        })
        .await?;
    if summary.stale {
        *cached_cursor = None;
        return Ok(StepOutcome::Idle);
    }
    let enqueued_routes = if summary.enqueued > 0 {
        compiled.routes.iter().map(|r| r.route_id).collect()
    } else {
        Vec::new()
    };
    let spilled_span_routes = summary.spilled_span_routes;
    let spilled_dirty_routes = summary.spilled_dirty_routes;
    match cursor_update {
        OwnedCursorUpdate::Advance { cursor: next, end } => {
            *cached_cursor = Some(TableCursor {
                generation,
                cursor: Some(next),
                end,
                empty_hold: cursor.empty_hold,
            });
            Ok(StepOutcome::Progressed {
                enqueued_routes,
                spilled_span_routes,
                spilled_dirty_routes,
            })
        }
        OwnedCursorUpdate::Complete { .. } | OwnedCursorUpdate::None => {
            *cached_cursor = None;
            Ok(StepOutcome::PassCompleted {
                enqueued_routes,
                spilled_span_routes,
                spilled_dirty_routes,
            })
        }
    }
}

/// Fast-lane key-only Hint lookup (`CursorUpdate::None` — NEVER touches Follow cursor or `copied_ms`).
pub async fn hint_step(
    store: &StoreHandle,
    compiled: &CompiledTable,
    table_cfg: &Table,
    source: &mut dyn Source,
    meter: &SharedMeter,
    keys: &[Key],
    page_rows: usize,
) -> Result<StepOutcome> {
    if keys.is_empty() {
        return Ok(StepOutcome::Idle);
    }
    let batch: Vec<Key> = keys.iter().take(page_rows.max(1)).cloned().collect();
    pace_call(meter, table_cfg, true).await;
    let snap = source.lookup(&batch).await?;
    let bytes: u64 = snap
        .rows
        .values()
        .map(|r| estimate_row_bytes(&r.vals))
        .sum();
    meter
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .charge_bytes(table_cfg, bytes, true);
    if !snap.nonempty {
        store
            .commit_empty_hold(
                compiled.table_id,
                compiled.routes.clone(),
                "source table is empty".into(),
            )
            .await?;
        return Ok(StepOutcome::EmptyHeld);
    }
    let lookup_q: BTreeSet<Key> = snap.quarantined.into_iter().collect();
    let mut observations: BTreeMap<Key, Option<Vec<Val>>> = BTreeMap::new();
    let mut quarantined: Vec<Key> = Vec::new();
    for k in batch {
        if lookup_q.contains(&k) {
            quarantined.push(k);
            continue;
        }
        observations.insert(k.clone(), snap.rows.get(&k).map(|r| r.vals.clone()));
    }
    let summary = store
        .admit_shared_page(OwnedSharedPage {
            table_id: compiled.table_id,
            table_gen: Some(compiled.table_gen),
            key_kind: compiled.key_kind,
            snapshot_atomic_lookup: compiled.snapshot_atomic_lookup,
            routes: compiled.routes.clone(),
            observations,
            quarantined,
            cursor: OwnedCursorUpdate::None,
            generation: None,
        })
        .await?;
    let enqueued_routes = if summary.enqueued > 0 {
        compiled.routes.iter().map(|r| r.route_id).collect()
    } else {
        Vec::new()
    };
    Ok(StepOutcome::Progressed {
        enqueued_routes,
        spilled_span_routes: summary.spilled_span_routes,
        spilled_dirty_routes: summary.spilled_dirty_routes,
    })
}

/// Drain dirty baseline keys (`digest IS NULL`) for one route without touching sibling baselines.
pub async fn recover_dirty_step(
    store: &StoreHandle,
    compiled: &CompiledTable,
    table_cfg: &Table,
    route: &CompiledRoute,
    source: &mut dyn Source,
    meter: &SharedMeter,
    page_rows: usize,
) -> Result<bool> {
    let meta = store.load_waiting_meta(route.route_id).await?;
    if meta.held || meta.paused {
        return Ok(false);
    }
    let dirty = store
        .list_dirty_keys(
            route.route_id,
            compiled.key_kind,
            None,
            None,
            page_rows.max(1),
        )
        .await?;
    if dirty.is_empty() {
        return Ok(false);
    }
    pace_call(meter, table_cfg, false).await;
    let snap = source.lookup(&dirty).await?;
    charge_rows_bytes(
        meter,
        table_cfg,
        snap.rows
            .values()
            .map(|r| estimate_row_bytes(&r.vals) as usize),
        false,
    );
    if !snap.nonempty {
        store
            .commit_empty_hold(
                compiled.table_id,
                compiled.routes.clone(),
                "source table is empty".into(),
            )
            .await?;
        if !route.allow_empty {
            return Ok(false);
        }
    }
    let lookup_q: BTreeSet<Key> = snap.quarantined.into_iter().collect();
    let mut obs: BTreeMap<Key, Option<Vec<Val>>> = BTreeMap::new();
    let mut quarantined: Vec<Key> = Vec::new();
    for k in dirty {
        if lookup_q.contains(&k) {
            quarantined.push(k);
            continue;
        }
        obs.insert(k.clone(), snap.rows.get(&k).map(|r| r.vals.clone()));
    }
    let sum = store
        .admit_forced_page_ext(OwnedForcedPage {
            table_id: compiled.table_id,
            table_gen: Some(compiled.table_gen),
            key_kind: compiled.key_kind,
            snapshot_atomic_lookup: compiled.snapshot_atomic_lookup,
            route: route.clone(),
            observations: obs,
            quarantined,
            sink_rows: None,
            pre_lookup_issued: None,
            pre_lookup_busy: BTreeSet::new(),
        })
        .await?;
    Ok(!sum.stale && sum.enqueued > 0)
}

/// Inputs for one page of a single-route forced `Refresh` or `recover_span` scan.
pub struct ForcedScanPage<'a> {
    pub store: &'a StoreHandle,
    pub compiled: &'a CompiledTable,
    pub table_cfg: &'a Table,
    pub route: &'a CompiledRoute,
    pub source: &'a mut dyn Source,
    pub target_keys: Option<&'a mut TargetKeysFn>,
    pub target_lookup: Option<&'a mut TargetLookupFn>,
    pub target_timeout_ms: u64,
    pub meter: &'a SharedMeter,
    pub page_rows: usize,
    pub scope: &'a Scope,
    pub after: Option<Key>,
    pub frozen_upper: Option<Key>,
    pub remaining_exact: Option<&'a [Key]>,
    pub target_walk_started: bool,
}

/// Outcome of a single page of forced 3-way scanning (isolating target errors from source errors).
#[derive(Debug)]
pub enum ForcedStepOutcome {
    Continue {
        next_after: Option<Key>,
        next_exact: Option<Vec<Key>>,
        frozen_upper: Option<Key>,
        max_ord: Option<i64>,
        excluded: u64,
        spilled: bool,
        target_walk_started: bool,
    },
    Done {
        max_ord: Option<i64>,
        excluded: u64,
    },
    EmptyHeld {
        max_ord: Option<i64>,
        excluded: u64,
    },
    TargetError {
        error: Error,
    },
}

fn last_key_before(obs: &BTreeMap<Key, Option<Vec<Val>>>, target: &Key) -> Option<Key> {
    obs.keys().take_while(|k| *k < target).last().cloned()
}

/// Execute exactly ONE page of a single-route forced Refresh or recovery scan,
/// merging live source rows + route's own baseline/dirty keys + (on Mirror) sink keys,
/// seeking directly to `scope.low`, checking destination membership at predecessor-free
/// inclusive Mirror lower bounds, latching `empty_hold` immediately on empty `upper(None, None)`,
/// charging decoded bytes, checking `summary.stale`, propagating per-key quarantines,
/// bounding target awaits, and halting without dropping keys on `pending_keys` backpressure.
pub async fn forced_route_page(scan: ForcedScanPage<'_>) -> Result<ForcedStepOutcome> {
    let ForcedScanPage {
        store,
        compiled,
        table_cfg,
        route,
        source,
        mut target_keys,
        mut target_lookup,
        target_timeout_ms,
        meter,
        page_rows,
        scope,
        after,
        mut frozen_upper,
        remaining_exact,
        mut target_walk_started,
    } = scan;
    let limit = page_rows.max(1);
    let tgt_timeout = Duration::from_millis(target_timeout_ms.max(500));

    if let Some(keys) = remaining_exact {
        if keys.is_empty() {
            return Ok(ForcedStepOutcome::Done {
                max_ord: None,
                excluded: 0,
            });
        }
        // Defensively ensure sorted deduplicated chunking matches BTreeMap admission order.
        let mut sorted_buf;
        let ordered_keys: &[Key] = if keys.windows(2).any(|w| match (w.first(), w.get(1)) {
            (Some(a), Some(b)) => a >= b,
            _ => false,
        }) {
            sorted_buf = keys.to_vec();
            sorted_buf.sort();
            sorted_buf.dedup();
            &sorted_buf
        } else {
            keys
        };
        let chunk_len = limit.min(ordered_keys.len());
        let (chunk, tail) = ordered_keys.split_at(chunk_len);
        pace_call(meter, table_cfg, false).await;
        let snap = source.lookup(chunk).await?;
        charge_rows_bytes(
            meter,
            table_cfg,
            snap.rows
                .values()
                .map(|r| estimate_row_bytes(&r.vals) as usize),
            false,
        );
        if !snap.nonempty {
            store
                .commit_empty_hold(
                    compiled.table_id,
                    compiled.routes.clone(),
                    "source table is empty".into(),
                )
                .await?;
            if route.deletes == Deletes::Mirror && !route.allow_empty {
                return Ok(ForcedStepOutcome::EmptyHeld {
                    max_ord: None,
                    excluded: 0,
                });
            }
        }
        let lookup_q: BTreeSet<Key> = snap.quarantined.into_iter().collect();
        let mut obs = BTreeMap::new();
        let mut quarantined = Vec::new();
        for k in chunk {
            if lookup_q.contains(k) {
                quarantined.push(k.clone());
                continue;
            }
            obs.insert(k.clone(), snap.rows.get(k).map(|r| r.vals.clone()));
        }
        let (sink_rows, pre_lookup_issued, pre_lookup_busy) = if let Some(fetch_lookup) =
            target_lookup.as_mut()
            && !obs.is_empty()
        {
            let lookup_keys: Vec<Key> = obs.keys().cloned().collect();
            let (pre_issued, pre_busy) = store
                .load_route_cbw_snapshot(route.route_id, lookup_keys.clone())
                .await?;
            match tokio::time::timeout(tgt_timeout, fetch_lookup(lookup_keys)).await {
                Ok(Ok(Ok(map))) => (Some(map), Some(pre_issued), pre_busy),
                Ok(Ok(Err(error))) => return Ok(ForcedStepOutcome::TargetError { error }),
                Ok(Err(_)) => {
                    return Ok(ForcedStepOutcome::TargetError {
                        error: Error::Unavailable {
                            msg: "target worker dropped lookup".into(),
                            retry_after_ms: Some(100),
                        },
                    });
                }
                Err(_) => {
                    return Ok(ForcedStepOutcome::TargetError {
                        error: Error::Unavailable {
                            msg: "target lookup timed out".into(),
                            retry_after_ms: Some(100),
                        },
                    });
                }
            }
        } else {
            (None, None, BTreeSet::new())
        };
        let sum = store
            .admit_forced_page_ext(OwnedForcedPage {
                table_id: compiled.table_id,
                table_gen: Some(compiled.table_gen),
                key_kind: compiled.key_kind,
                snapshot_atomic_lookup: compiled.snapshot_atomic_lookup,
                route: route.clone(),
                observations: obs,
                quarantined,
                sink_rows,
                pre_lookup_issued,
                pre_lookup_busy,
            })
            .await?;
        if sum.stale {
            return Ok(ForcedStepOutcome::Continue {
                next_after: after,
                next_exact: Some(ordered_keys.to_vec()),
                frozen_upper,
                max_ord: None,
                excluded: 0,
                spilled: true,
                target_walk_started,
            });
        }
        let excluded = sum.skipped_absences as u64
            + sum.quarantined as u64
            + sum.deferred_confirmations as u64;
        if let Some(spill_k) = sum.spilled_at {
            let resume_idx = chunk.iter().position(|k| k == &spill_k).unwrap_or(0);
            let next_exact = ordered_keys
                .get(resume_idx..)
                .unwrap_or(ordered_keys)
                .to_vec();
            return Ok(ForcedStepOutcome::Continue {
                next_after: after,
                next_exact: Some(next_exact),
                frozen_upper,
                max_ord: sum.max_ord,
                excluded,
                spilled: true,
                target_walk_started,
            });
        }
        if tail.is_empty() {
            return Ok(ForcedStepOutcome::Done {
                max_ord: sum.max_ord,
                excluded,
            });
        }
        return Ok(ForcedStepOutcome::Continue {
            next_after: after,
            next_exact: Some(tail.to_vec()),
            frozen_upper,
            max_ord: sum.max_ord,
            excluded,
            spilled: false,
            target_walk_started,
        });
    }

    // Range or whole-table scan: seek directly to scope.low on first page.
    let is_first_page = after.is_none();
    let mut page_after = after.clone();
    let mut obs: BTreeMap<Key, Option<Vec<Val>>> = BTreeMap::new();
    let mut lo_quarantined: Vec<Key> = Vec::new();
    if is_first_page && let Some(lo) = &scope.low {
        if let Some(pred) = key_predecessor(lo) {
            page_after = Some(pred);
        } else if matches!(lo, Key::Text(s) if s.is_empty()) {
            page_after = None;
        } else {
            // Exact lookup for lower boundary without immediate predecessor (e.g. non-empty Text, i64::MIN, zero Uuid).
            pace_call(meter, table_cfg, false).await;
            let snap = source.lookup(std::slice::from_ref(lo)).await?;
            charge_rows_bytes(
                meter,
                table_cfg,
                snap.rows
                    .values()
                    .map(|r| estimate_row_bytes(&r.vals) as usize),
                false,
            );
            if !snap.nonempty {
                store
                    .commit_empty_hold(
                        compiled.table_id,
                        compiled.routes.clone(),
                        "source table is empty".into(),
                    )
                    .await?;
                if route.deletes == Deletes::Mirror && !route.allow_empty {
                    return Ok(ForcedStepOutcome::EmptyHeld {
                        max_ord: None,
                        excluded: 0,
                    });
                }
            }
            let mut lo_sink_rows: Option<BTreeMap<Key, Row>> = None;
            let mut lo_pre_issued: Option<i64> = None;
            let mut lo_pre_busy: BTreeSet<Key> = BTreeSet::new();
            if snap.quarantined.contains(lo) {
                lo_quarantined.push(lo.clone());
            } else if let Some(row) = snap.rows.get(lo) {
                obs.insert(lo.clone(), Some(row.vals.clone()));
            } else if route.deletes == Deletes::Preserve {
                obs.insert(lo.clone(), None);
            } else {
                let in_base = store
                    .max_route_baseline_key(
                        route.route_id,
                        compiled.key_kind,
                        None,
                        Some(lo.clone()),
                    )
                    .await?
                    .is_some_and(|k| &k == lo);
                let in_dirty = store
                    .max_route_dirty_key(route.route_id, compiled.key_kind, None, Some(lo.clone()))
                    .await?
                    .is_some_and(|k| &k == lo);
                // Check destination membership so sink-only orphans at predecessor-free lower endpoints are removed.
                let in_sink = if let Some(fetch_lookup) = target_lookup.as_mut() {
                    let lkeys = vec![lo.clone()];
                    let (pre_issued, pre_busy) = store
                        .load_route_cbw_snapshot(route.route_id, lkeys.clone())
                        .await?;
                    match tokio::time::timeout(tgt_timeout, fetch_lookup(lkeys)).await {
                        Ok(Ok(Ok(map))) => {
                            let found = map.contains_key(lo);
                            lo_sink_rows = Some(map);
                            lo_pre_issued = Some(pre_issued);
                            lo_pre_busy = pre_busy;
                            found
                        }
                        Ok(Ok(Err(error))) => return Ok(ForcedStepOutcome::TargetError { error }),
                        Ok(Err(_)) => {
                            return Ok(ForcedStepOutcome::TargetError {
                                error: Error::Unavailable {
                                    msg: "target worker dropped lookup".into(),
                                    retry_after_ms: Some(100),
                                },
                            });
                        }
                        Err(_) => {
                            return Ok(ForcedStepOutcome::TargetError {
                                error: Error::Unavailable {
                                    msg: "target lookup timed out".into(),
                                    retry_after_ms: Some(100),
                                },
                            });
                        }
                    }
                } else if let Some(fetch_keys) = target_keys.as_mut() {
                    let fp = !target_walk_started;
                    target_walk_started = true;
                    match tokio::time::timeout(
                        tgt_timeout,
                        fetch_keys(None, Some(lo.clone()), limit, fp),
                    )
                    .await
                    {
                        Ok(Ok(Ok(keys))) => keys.iter().any(|k| k == lo),
                        Ok(Ok(Err(error))) => return Ok(ForcedStepOutcome::TargetError { error }),
                        Ok(Err(_)) => {
                            return Ok(ForcedStepOutcome::TargetError {
                                error: Error::Unavailable {
                                    msg: "target worker dropped key listing".into(),
                                    retry_after_ms: Some(100),
                                },
                            });
                        }
                        Err(_) => {
                            return Ok(ForcedStepOutcome::TargetError {
                                error: Error::Unavailable {
                                    msg: "target key listing timed out".into(),
                                    retry_after_ms: Some(100),
                                },
                            });
                        }
                    }
                } else {
                    false
                };
                if in_base || in_dirty || in_sink {
                    obs.insert(lo.clone(), None);
                }
            }
            if !obs.is_empty() || !lo_quarantined.is_empty() {
                if lo_sink_rows.is_none()
                    && !obs.is_empty()
                    && let Some(fetch_lookup) = target_lookup.as_mut()
                {
                    let lkeys: Vec<Key> = obs.keys().cloned().collect();
                    let (pre_issued, pre_busy) = store
                        .load_route_cbw_snapshot(route.route_id, lkeys.clone())
                        .await?;
                    match tokio::time::timeout(tgt_timeout, fetch_lookup(lkeys)).await {
                        Ok(Ok(Ok(map))) => {
                            lo_sink_rows = Some(map);
                            lo_pre_issued = Some(pre_issued);
                            lo_pre_busy = pre_busy;
                        }
                        Ok(Ok(Err(error))) => return Ok(ForcedStepOutcome::TargetError { error }),
                        Ok(Err(_)) => {
                            return Ok(ForcedStepOutcome::TargetError {
                                error: Error::Unavailable {
                                    msg: "target worker dropped lookup".into(),
                                    retry_after_ms: Some(100),
                                },
                            });
                        }
                        Err(_) => {
                            return Ok(ForcedStepOutcome::TargetError {
                                error: Error::Unavailable {
                                    msg: "target lookup timed out".into(),
                                    retry_after_ms: Some(100),
                                },
                            });
                        }
                    }
                }
                let sum = store
                    .admit_forced_page_ext(OwnedForcedPage {
                        table_id: compiled.table_id,
                        table_gen: Some(compiled.table_gen),
                        key_kind: compiled.key_kind,
                        snapshot_atomic_lookup: compiled.snapshot_atomic_lookup,
                        route: route.clone(),
                        observations: obs,
                        quarantined: lo_quarantined,
                        sink_rows: lo_sink_rows,
                        pre_lookup_issued: lo_pre_issued,
                        pre_lookup_busy: lo_pre_busy,
                    })
                    .await?;
                if sum.stale {
                    return Ok(ForcedStepOutcome::Continue {
                        next_after: None,
                        next_exact: None,
                        frozen_upper,
                        max_ord: None,
                        excluded: 0,
                        spilled: true,
                        target_walk_started,
                    });
                }
                let excluded = sum.skipped_absences as u64
                    + sum.quarantined as u64
                    + sum.deferred_confirmations as u64;
                if sum.spilled_at.is_some() {
                    return Ok(ForcedStepOutcome::Continue {
                        next_after: None,
                        next_exact: None,
                        frozen_upper,
                        max_ord: sum.max_ord,
                        excluded,
                        spilled: true,
                        target_walk_started,
                    });
                }
                return Ok(ForcedStepOutcome::Continue {
                    next_after: Some(lo.clone()),
                    next_exact: None,
                    frozen_upper,
                    max_ord: sum.max_ord,
                    excluded,
                    spilled: false,
                    target_walk_started,
                });
            }
            page_after = Some(lo.clone());
        }
    }

    // Freeze finite upper bound across (source.upper, route_baseline_max, route_dirty_max) at scan start.
    // On whole-table upper(None, None) == None, latch empty_hold IMMEDIATELY before any further query/sleep.
    if frozen_upper.is_none() {
        let bound_high = scope.high.clone();
        if let Some(h) = bound_high {
            frozen_upper = Some(h);
        } else {
            pace_call(meter, table_cfg, false).await;
            let src_hi = source.upper(page_after.as_ref(), None).await?;
            if page_after.is_none() && src_hi.is_none() {
                store
                    .commit_empty_hold(
                        compiled.table_id,
                        compiled.routes.clone(),
                        "source table is empty".into(),
                    )
                    .await?;
                if route.deletes == Deletes::Mirror && !route.allow_empty {
                    return Ok(ForcedStepOutcome::EmptyHeld {
                        max_ord: None,
                        excluded: 0,
                    });
                }
            }
            let base_hi = store
                .max_route_baseline_key(route.route_id, compiled.key_kind, page_after.clone(), None)
                .await?;
            let dirty_hi = store
                .max_route_dirty_key(route.route_id, compiled.key_kind, page_after.clone(), None)
                .await?;
            frozen_upper = [src_hi, base_hi, dirty_hi].into_iter().flatten().max();
        }
    }
    let upper = frozen_upper.clone().or_else(|| scope.high.clone());

    pace_call(meter, table_cfg, false).await;
    let src_batch = source
        .page_batch(page_after.as_ref(), upper.as_ref(), limit)
        .await?;
    let rows = src_batch.rows;
    charge_rows_bytes(
        meter,
        table_cfg,
        rows.iter().map(|r| estimate_row_bytes(&r.vals) as usize),
        false,
    );
    let mut quarantined_keys: BTreeSet<Key> = src_batch
        .quarantined
        .iter()
        .map(|(k, _)| k.clone())
        .collect();
    let base_keys = store
        .list_route_baseline_keys(
            route.route_id,
            compiled.key_kind,
            page_after.clone(),
            upper.clone(),
            limit,
        )
        .await?;
    let dirty_keys = store
        .list_dirty_keys(
            route.route_id,
            compiled.key_kind,
            page_after.clone(),
            upper.clone(),
            limit,
        )
        .await?;

    // For Mirror routes, enumerate sink keys across scope.high (not just frozen_upper)
    // so sink-only orphans above source.upper are still swept. Bounded timeout isolates stuck targets.
    let sink_keys = if route.deletes == Deletes::Mirror
        && let Some(fetch_keys) = target_keys
    {
        let fp = !target_walk_started;
        target_walk_started = true;
        let rx = fetch_keys(page_after.clone(), scope.high.clone(), limit, fp);
        match tokio::time::timeout(tgt_timeout, rx).await {
            Ok(Ok(Ok(keys))) => keys,
            Ok(Ok(Err(error))) => return Ok(ForcedStepOutcome::TargetError { error }),
            Ok(Err(_)) => {
                return Ok(ForcedStepOutcome::TargetError {
                    error: Error::Unavailable {
                        msg: "target worker dropped key listing".into(),
                        retry_after_ms: Some(100),
                    },
                });
            }
            Err(_) => {
                return Ok(ForcedStepOutcome::TargetError {
                    error: Error::Unavailable {
                        msg: "target key listing timed out".into(),
                        retry_after_ms: Some(100),
                    },
                });
            }
        }
    } else {
        Vec::new()
    };

    let src_total = rows.len() + src_batch.quarantined.len();
    let src_cap = if src_total >= limit {
        rows.last()
            .map(|r| r.key.clone())
            .into_iter()
            .chain(src_batch.quarantined.iter().map(|(k, _)| k.clone()))
            .max()
    } else {
        None
    };
    let base_cap = if base_keys.len() >= limit {
        base_keys.last().cloned()
    } else {
        None
    };
    let dirty_cap = if dirty_keys.len() >= limit {
        dirty_keys.last().cloned()
    } else {
        None
    };
    let sink_cap = if sink_keys.len() >= limit {
        sink_keys.last().cloned()
    } else {
        None
    };
    let window_end = [src_cap, base_cap, dirty_cap, sink_cap]
        .into_iter()
        .flatten()
        .min();

    for r in &rows {
        if scope.contains(&r.key) && window_end.as_ref().is_none_or(|w| &r.key <= w) {
            obs.insert(r.key.clone(), Some(r.vals.clone()));
        }
    }

    let mut nominees: BTreeSet<Key> = BTreeSet::new();
    for k in base_keys.into_iter().chain(dirty_keys).chain(sink_keys) {
        if scope.contains(&k)
            && window_end.as_ref().is_none_or(|w| &k <= w)
            && !obs.contains_key(&k)
            && !quarantined_keys.contains(&k)
        {
            nominees.insert(k);
        }
    }

    if !nominees.is_empty() {
        let nom_vec: Vec<Key> = nominees.into_iter().collect();
        pace_call(meter, table_cfg, false).await;
        let snap = source.lookup(&nom_vec).await?;
        charge_rows_bytes(
            meter,
            table_cfg,
            snap.rows
                .values()
                .map(|r| estimate_row_bytes(&r.vals) as usize),
            false,
        );
        if !snap.nonempty {
            store
                .commit_empty_hold(
                    compiled.table_id,
                    compiled.routes.clone(),
                    "source table is empty".into(),
                )
                .await?;
            if route.deletes == Deletes::Mirror && !route.allow_empty {
                return Ok(ForcedStepOutcome::EmptyHeld {
                    max_ord: None,
                    excluded: 0,
                });
            }
        }
        let lookup_q: BTreeSet<Key> = snap.quarantined.into_iter().collect();
        for k in nom_vec {
            if lookup_q.contains(&k) {
                quarantined_keys.insert(k);
                continue;
            }
            obs.insert(k.clone(), snap.rows.get(&k).map(|r| r.vals.clone()));
        }
    }

    if rows.is_empty() && obs.is_empty() && quarantined_keys.is_empty() && is_first_page {
        pace_call(meter, table_cfg, false).await;
        let snap = source.lookup(&[]).await?;
        if !snap.nonempty {
            store
                .commit_empty_hold(
                    compiled.table_id,
                    compiled.routes.clone(),
                    "source table is empty".into(),
                )
                .await?;
            if route.deletes == Deletes::Mirror && !route.allow_empty {
                return Ok(ForcedStepOutcome::EmptyHeld {
                    max_ord: None,
                    excluded: 0,
                });
            }
            if route.deletes == Deletes::Preserve {
                return Ok(ForcedStepOutcome::Done {
                    max_ord: None,
                    excluded: 1,
                });
            }
        }
    }

    let q_in_window: Vec<Key> = quarantined_keys
        .into_iter()
        .filter(|k| scope.contains(k) && window_end.as_ref().is_none_or(|w| k <= w))
        .collect();
    let mut max_ord = None;
    let mut excluded = 0u64;
    if !obs.is_empty() || !q_in_window.is_empty() {
        let (sink_rows, pre_lookup_issued, pre_lookup_busy) = if let Some(fetch_lookup) =
            target_lookup.as_mut()
            && !obs.is_empty()
        {
            let lkeys: Vec<Key> = obs.keys().cloned().collect();
            let (pre_issued, pre_busy) = store
                .load_route_cbw_snapshot(route.route_id, lkeys.clone())
                .await?;
            match tokio::time::timeout(tgt_timeout, fetch_lookup(lkeys)).await {
                Ok(Ok(Ok(map))) => (Some(map), Some(pre_issued), pre_busy),
                Ok(Ok(Err(error))) => return Ok(ForcedStepOutcome::TargetError { error }),
                Ok(Err(_)) => {
                    return Ok(ForcedStepOutcome::TargetError {
                        error: Error::Unavailable {
                            msg: "target worker dropped lookup".into(),
                            retry_after_ms: Some(100),
                        },
                    });
                }
                Err(_) => {
                    return Ok(ForcedStepOutcome::TargetError {
                        error: Error::Unavailable {
                            msg: "target lookup timed out".into(),
                            retry_after_ms: Some(100),
                        },
                    });
                }
            }
        } else {
            (None, None, BTreeSet::new())
        };
        let sum = store
            .admit_forced_page_ext(OwnedForcedPage {
                table_id: compiled.table_id,
                table_gen: Some(compiled.table_gen),
                key_kind: compiled.key_kind,
                snapshot_atomic_lookup: compiled.snapshot_atomic_lookup,
                route: route.clone(),
                observations: obs.clone(),
                quarantined: q_in_window,
                sink_rows,
                pre_lookup_issued,
                pre_lookup_busy,
            })
            .await?;
        if sum.stale {
            return Ok(ForcedStepOutcome::Continue {
                next_after: after,
                next_exact: None,
                frozen_upper,
                max_ord: None,
                excluded: 0,
                spilled: true,
                target_walk_started,
            });
        }
        max_ord = sum.max_ord;
        excluded = sum.skipped_absences as u64
            + sum.quarantined as u64
            + sum.deferred_confirmations as u64;
        if let Some(spill_k) = sum.spilled_at {
            let resume_after = last_key_before(&obs, &spill_k).or(after);
            return Ok(ForcedStepOutcome::Continue {
                next_after: resume_after,
                next_exact: None,
                frozen_upper,
                max_ord,
                excluded,
                spilled: true,
                target_walk_started,
            });
        }
    }

    match window_end {
        Some(w) => Ok(ForcedStepOutcome::Continue {
            next_after: Some(w),
            next_exact: None,
            frozen_upper,
            max_ord,
            excluded,
            spilled: false,
            target_walk_started,
        }),
        None => Ok(ForcedStepOutcome::Done { max_ord, excluded }),
    }
}

const AUDIT_SAMPLE_LIMIT: usize = 16;

fn push_sample(samples: &mut Vec<Key>, key: &Key) {
    if samples.len() < AUDIT_SAMPLE_LIMIT && !samples.contains(key) {
        samples.push(key.clone());
    }
}

/// Optional durable context for read-only 3-way blast-radius preview in `audit_table`.
#[derive(Clone, Copy, Debug, Default)]
pub struct AuditRouteMeta {
    pub spent: u64,
    pub pass_deleted: u64,
    pub baseline_rows: Option<u64>,
}

/// Parameters for `audit_table`.
pub struct AuditParams<'a> {
    pub table_cfg: &'a Table,
    pub compiled_routes: &'a [CompiledRoute],
    pub route_meta: &'a BTreeMap<String, AuditRouteMeta>,
    pub source: &'a mut dyn Source,
    pub targets: &'a mut BTreeMap<String, Box<dyn Target>>,
    pub meter: &'a SharedMeter,
    pub page_rows: usize,
    pub scope: &'a Scope,
    pub exact_keys: Option<&'a [Key]>,
    pub baseline_store: Option<&'a StoreHandle>,
    pub offline_state_dir: Option<&'a Path>,
}

async fn fetch_audit_baselines(
    baseline_store: Option<&StoreHandle>,
    offline_state_dir: Option<&Path>,
    route: &CompiledRoute,
    keys: &[Key],
) -> Result<Option<BTreeMap<Key, Option<Vec<u8>>>>> {
    if keys.is_empty() {
        return Ok(None);
    }
    if let Some(store) = baseline_store {
        return Ok(Some(
            store
                .lookup_baseline_digests(route.route_id, keys.to_vec())
                .await?,
        ));
    }
    if let Some(dir) = offline_state_dir
        && dir.join("hub.sqlite").try_exists().unwrap_or(false)
    {
        let (_, _, map) = load_audit_digests_offline(dir, &route.name, keys)?;
        return Ok(Some(map));
    }
    Ok(None)
}

fn check_baseline_diverged(
    bmap: Option<&BTreeMap<Key, Option<Vec<u8>>>>,
    key: &Key,
    projected: Option<&[Val]>,
) -> bool {
    let Some(map) = bmap else {
        return false;
    };
    match (projected, map.get(key)) {
        (Some(proj), Some(Some(bd))) => bd.as_slice() != digest_vals(proj).as_slice(),
        (Some(_), Some(None) | None) => true,
        (None, Some(_)) => true,
        (None, None) => false,
    }
}

/// Pure read-only 3-way drift audit (`Source`, `baseline` digest, and `Target::lookup`, plus
/// `Target::keys` on `mirror` routes) paced by `HubMeter`. Performs zero writes to SQLite, source, or sink.
pub async fn audit_table(params: AuditParams<'_>) -> Result<AuditReport> {
    let AuditParams {
        table_cfg,
        compiled_routes,
        route_meta,
        source,
        targets,
        meter,
        page_rows,
        scope,
        exact_keys,
        baseline_store,
        offline_state_dir,
    } = params;
    let limit = page_rows.max(1);
    let mut reports = Vec::with_capacity(compiled_routes.len());
    for cr in compiled_routes {
        let Some(dst) = targets.get_mut(&cr.name) else {
            return Err(Error::Denied(format!(
                "missing target for route {:?}",
                cr.name
            )));
        };
        let mut rep = RouteAuditReport {
            route: cr.name.clone(),
            ..RouteAuditReport::default()
        };
        if let Some(raw_keys) = exact_keys {
            let mut ordered = raw_keys.to_vec();
            ordered.sort();
            ordered.dedup();
            for chunk in ordered.chunks(limit) {
                pace_call(meter, table_cfg, false).await;
                let snap = source.lookup(chunk).await?;
                charge_rows_bytes(
                    meter,
                    table_cfg,
                    snap.rows
                        .values()
                        .map(|r| estimate_row_bytes(&r.vals) as usize),
                    false,
                );
                let qset: BTreeSet<Key> = snap.quarantined.into_iter().collect();
                let check_keys: Vec<Key> = chunk
                    .iter()
                    .filter(|k| !qset.contains(*k))
                    .cloned()
                    .collect();
                rep.quarantined = rep.quarantined.saturating_add(qset.len() as u64);
                for qk in &qset {
                    push_sample(&mut rep.sample_keys, qk);
                }
                if check_keys.is_empty() {
                    continue;
                }
                let (sink_map, corrupted) = dst.lookup_with_corrupted(&check_keys).await?;
                let bmap =
                    fetch_audit_baselines(baseline_store, offline_state_dir, cr, &check_keys)
                        .await?;
                for k in &check_keys {
                    rep.checked = rep.checked.saturating_add(1);
                    let src_proj = snap
                        .rows
                        .get(k)
                        .map(|srow| project_vals(&srow.vals, &cr.col_mask))
                        .transpose()?;
                    if check_baseline_diverged(bmap.as_ref(), k, src_proj.as_deref()) {
                        rep.baseline_diverged = rep.baseline_diverged.saturating_add(1);
                    }
                    if corrupted.contains(k) {
                        rep.mismatched = rep.mismatched.saturating_add(1);
                        push_sample(&mut rep.sample_keys, k);
                        continue;
                    }
                    match (src_proj.as_deref(), sink_map.get(k)) {
                        (Some(proj), Some(drow)) => {
                            if drow.vals == proj {
                                rep.matched = rep.matched.saturating_add(1);
                            } else {
                                rep.mismatched = rep.mismatched.saturating_add(1);
                                push_sample(&mut rep.sample_keys, k);
                            }
                        }
                        (Some(_), None) => {
                            rep.missing_at_sink = rep.missing_at_sink.saturating_add(1);
                            push_sample(&mut rep.sample_keys, k);
                        }
                        (None, Some(_)) => {
                            rep.extra_at_sink = rep.extra_at_sink.saturating_add(1);
                            if cr.deletes == Deletes::Mirror {
                                rep.predicted_deletes = rep.predicted_deletes.saturating_add(1);
                            }
                            push_sample(&mut rep.sample_keys, k);
                        }
                        (None, None) => {
                            rep.matched = rep.matched.saturating_add(1);
                        }
                    }
                }
            }
        } else {
            let mut after = scope.low.as_ref().and_then(key_predecessor);
            let mut first_page = true;
            let mut check_lo_exact = scope
                .low
                .as_ref()
                .filter(|lo| after.is_none() && !matches!(lo, Key::Text(s) if s.is_empty()))
                .cloned();
            loop {
                if let Some(lo) = check_lo_exact.take() {
                    pace_call(meter, table_cfg, false).await;
                    let snap = source.lookup(std::slice::from_ref(&lo)).await?;
                    if snap.quarantined.contains(&lo) {
                        rep.quarantined = rep.quarantined.saturating_add(1);
                        push_sample(&mut rep.sample_keys, &lo);
                    } else {
                        let (sink_map, corrupted) =
                            dst.lookup_with_corrupted(std::slice::from_ref(&lo)).await?;
                        let bmap = fetch_audit_baselines(
                            baseline_store,
                            offline_state_dir,
                            cr,
                            std::slice::from_ref(&lo),
                        )
                        .await?;
                        rep.checked = rep.checked.saturating_add(1);
                        let src_proj = snap
                            .rows
                            .get(&lo)
                            .map(|srow| project_vals(&srow.vals, &cr.col_mask))
                            .transpose()?;
                        if check_baseline_diverged(bmap.as_ref(), &lo, src_proj.as_deref()) {
                            rep.baseline_diverged = rep.baseline_diverged.saturating_add(1);
                        }
                        if corrupted.contains(&lo) {
                            rep.mismatched = rep.mismatched.saturating_add(1);
                            push_sample(&mut rep.sample_keys, &lo);
                        } else {
                            match (src_proj.as_deref(), sink_map.get(&lo)) {
                                (Some(proj), Some(drow)) => {
                                    if drow.vals == proj {
                                        rep.matched = rep.matched.saturating_add(1);
                                    } else {
                                        rep.mismatched = rep.mismatched.saturating_add(1);
                                        push_sample(&mut rep.sample_keys, &lo);
                                    }
                                }
                                (Some(_), None) => {
                                    rep.missing_at_sink = rep.missing_at_sink.saturating_add(1);
                                    push_sample(&mut rep.sample_keys, &lo);
                                }
                                (None, Some(_)) => {
                                    rep.extra_at_sink = rep.extra_at_sink.saturating_add(1);
                                    if cr.deletes == Deletes::Mirror {
                                        rep.predicted_deletes =
                                            rep.predicted_deletes.saturating_add(1);
                                    }
                                    push_sample(&mut rep.sample_keys, &lo);
                                }
                                (None, None) => {
                                    rep.matched = rep.matched.saturating_add(1);
                                }
                            }
                        }
                    }
                    after = Some(lo);
                    continue;
                }
                pace_call(meter, table_cfg, false).await;
                let batch = source
                    .page_batch(after.as_ref(), scope.high.as_ref(), limit)
                    .await?;
                charge_rows_bytes(
                    meter,
                    table_cfg,
                    batch
                        .rows
                        .iter()
                        .map(|r| estimate_row_bytes(&r.vals) as usize),
                    false,
                );
                let qset: BTreeSet<Key> =
                    batch.quarantined.iter().map(|(k, _)| k.clone()).collect();
                let sink_keys = if cr.deletes == Deletes::Mirror {
                    let fp = first_page;
                    first_page = false;
                    dst.keys(after.as_ref(), scope.high.as_ref(), limit, fp)
                        .await?
                } else {
                    Vec::new()
                };
                let src_total = batch.rows.len() + batch.quarantined.len();
                let src_cap = if src_total >= limit {
                    batch
                        .rows
                        .last()
                        .map(|r| r.key.clone())
                        .into_iter()
                        .chain(batch.quarantined.iter().map(|(k, _)| k.clone()))
                        .max()
                } else {
                    None
                };
                let sink_cap = if sink_keys.len() >= limit {
                    sink_keys.last().cloned()
                } else {
                    None
                };
                let window_end = match (src_cap, sink_cap) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                };
                let mut src_map: BTreeMap<Key, Vec<Val>> = BTreeMap::new();
                for r in batch.rows {
                    if scope.contains(&r.key) && window_end.as_ref().is_none_or(|w| &r.key <= w) {
                        src_map.insert(r.key, r.vals);
                    }
                }
                let q_win: Vec<Key> = qset
                    .into_iter()
                    .filter(|k| scope.contains(k) && window_end.as_ref().is_none_or(|w| k <= w))
                    .collect();
                rep.quarantined = rep.quarantined.saturating_add(q_win.len() as u64);
                for qk in &q_win {
                    push_sample(&mut rep.sample_keys, qk);
                }
                let q_win_set: BTreeSet<Key> = q_win.into_iter().collect();
                let mut check_keys: BTreeSet<Key> = src_map.keys().cloned().collect();
                let mut extras_check = Vec::new();
                for sk in sink_keys {
                    if scope.contains(&sk)
                        && window_end.as_ref().is_none_or(|w| &sk <= w)
                        && !src_map.contains_key(&sk)
                        && !q_win_set.contains(&sk)
                    {
                        extras_check.push(sk);
                    }
                }
                if !check_keys.is_empty() {
                    let kv: Vec<Key> = check_keys.iter().cloned().collect();
                    let (sink_map, corrupted) = dst.lookup_with_corrupted(&kv).await?;
                    let bmap =
                        fetch_audit_baselines(baseline_store, offline_state_dir, cr, &kv).await?;
                    for k in &kv {
                        rep.checked = rep.checked.saturating_add(1);
                        if let Some(svals) = src_map.get(k) {
                            let proj = project_vals(svals, &cr.col_mask)?;
                            if check_baseline_diverged(bmap.as_ref(), k, Some(&proj)) {
                                rep.baseline_diverged = rep.baseline_diverged.saturating_add(1);
                            }
                            if corrupted.contains(k) {
                                rep.mismatched = rep.mismatched.saturating_add(1);
                                push_sample(&mut rep.sample_keys, k);
                                continue;
                            }
                            match sink_map.get(k) {
                                Some(drow) => {
                                    if drow.vals == proj {
                                        rep.matched = rep.matched.saturating_add(1);
                                    } else {
                                        rep.mismatched = rep.mismatched.saturating_add(1);
                                        push_sample(&mut rep.sample_keys, k);
                                    }
                                }
                                None => {
                                    rep.missing_at_sink = rep.missing_at_sink.saturating_add(1);
                                    push_sample(&mut rep.sample_keys, k);
                                }
                            }
                        }
                    }
                }
                if !extras_check.is_empty() {
                    pace_call(meter, table_cfg, false).await;
                    let snap = source.lookup(&extras_check).await?;
                    let extra_q: BTreeSet<Key> = snap.quarantined.into_iter().collect();
                    let mut live_recheck = Vec::new();
                    let mut absent_recheck = Vec::new();
                    for k in extras_check {
                        if extra_q.contains(&k) {
                            rep.quarantined = rep.quarantined.saturating_add(1);
                            push_sample(&mut rep.sample_keys, &k);
                            continue;
                        }
                        if check_keys.insert(k.clone()) {
                            rep.checked = rep.checked.saturating_add(1);
                            if snap.rows.contains_key(&k) {
                                live_recheck.push(k);
                            } else {
                                absent_recheck.push(k);
                            }
                        }
                    }
                    if !absent_recheck.is_empty() {
                        let bmap = fetch_audit_baselines(
                            baseline_store,
                            offline_state_dir,
                            cr,
                            &absent_recheck,
                        )
                        .await?;
                        for k in absent_recheck {
                            if check_baseline_diverged(bmap.as_ref(), &k, None) {
                                rep.baseline_diverged = rep.baseline_diverged.saturating_add(1);
                            }
                            rep.extra_at_sink = rep.extra_at_sink.saturating_add(1);
                            if cr.deletes == Deletes::Mirror {
                                rep.predicted_deletes = rep.predicted_deletes.saturating_add(1);
                            }
                            push_sample(&mut rep.sample_keys, &k);
                        }
                    }
                    // Paper M3 / Code M2: Classify concurrently inserted live rows against the sink
                    // instead of leaving them counted in `checked` without a verdict.
                    if !live_recheck.is_empty() {
                        let (sink_map, corrupted) =
                            dst.lookup_with_corrupted(&live_recheck).await?;
                        let bmap = fetch_audit_baselines(
                            baseline_store,
                            offline_state_dir,
                            cr,
                            &live_recheck,
                        )
                        .await?;
                        for k in live_recheck {
                            let Some(srow) = snap.rows.get(&k) else {
                                continue;
                            };
                            let proj = project_vals(&srow.vals, &cr.col_mask)?;
                            if check_baseline_diverged(bmap.as_ref(), &k, Some(&proj)) {
                                rep.baseline_diverged = rep.baseline_diverged.saturating_add(1);
                            }
                            if corrupted.contains(&k) {
                                rep.mismatched = rep.mismatched.saturating_add(1);
                                push_sample(&mut rep.sample_keys, &k);
                                continue;
                            }
                            match sink_map.get(&k) {
                                Some(drow) if drow.vals == proj => {
                                    rep.matched = rep.matched.saturating_add(1);
                                }
                                Some(_) => {
                                    rep.mismatched = rep.mismatched.saturating_add(1);
                                    push_sample(&mut rep.sample_keys, &k);
                                }
                                None => {
                                    rep.missing_at_sink = rep.missing_at_sink.saturating_add(1);
                                    push_sample(&mut rep.sample_keys, &k);
                                }
                            }
                        }
                    }
                }
                match window_end {
                    Some(w) => after = Some(w),
                    None => break,
                }
            }
        }
        let meta = route_meta.get(&cr.name).copied().unwrap_or_default();
        let rem_exceeded = cr
            .removal_limit
            .is_some_and(|lim| meta.spent.saturating_add(rep.predicted_deletes) > lim);
        let eff_pass_dels = meta.pass_deleted.saturating_add(rep.predicted_deletes);
        let pass_exceeded = cr
            .max_deletes_per_pass
            .is_some_and(|cap| eff_pass_dels > cap);
        let bps_exceeded = cr.max_delete_bps.is_some_and(|bps| {
            let denom = meta.baseline_rows.unwrap_or(rep.checked);
            if eff_pass_dels == 0 {
                false
            } else if denom == 0 {
                bps < 10_000
            } else {
                u128::from(eff_pass_dels) * 10_000u128 > u128::from(denom) * u128::from(bps)
            }
        });
        rep.exceeds_blast_radius = rem_exceeded || pass_exceeded || bps_exceeded;
        reports.push(rep);
    }
    Ok(AuditReport {
        table: table_cfg.name.clone(),
        routes: reports,
    })
}
