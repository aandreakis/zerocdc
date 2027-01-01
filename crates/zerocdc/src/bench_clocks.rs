//! Inclusive elapsed times in a single-Hub diagnostic process. Spans on
//! different tasks overlap. Keep timing disabled in normal and paired runs.
use serde_json::{Value, json};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;

pub(crate) struct Counter {
    calls: AtomicU64,
    elapsed: AtomicU64,
}

pub(crate) struct Span(&'static Counter, Instant);

impl Counter {
    const fn new() -> Self {
        Self {
            calls: AtomicU64::new(0),
            elapsed: AtomicU64::new(0),
        }
    }

    pub(crate) fn start(&'static self) -> Span {
        Span(self, Instant::now())
    }

    fn take(&self) -> Value {
        json!({"n": self.calls.swap(0, Relaxed), "ns": self.elapsed.swap(0, Relaxed)})
    }
}

impl Drop for Span {
    fn drop(&mut self) {
        self.0
            .elapsed
            .fetch_add(self.1.elapsed().as_nanos() as u64, Relaxed);
        self.0.calls.fetch_add(1, Relaxed);
    }
}

macro_rules! counters {
    ($($counter:ident),+) => {
        $(pub(crate) static $counter: Counter = Counter::new();)+

        /// Sample between complete passes, after all workers have drained.
        pub fn take() -> Value {
            json!({$((stringify!($counter)): $counter.take()),+})
        }
    }
}

counters!(
    SOURCE,
    POSTGRES_PIN,
    POSTGRES_CATALOG,
    POSTGRES_FINISH,
    DELIVERY,
    METER_WAIT,
    METER_ENCODE,
    IMAGE,
    TRANSACTION,
    COMMIT,
    IDLE_WAIT,
    INVENTORY
);
