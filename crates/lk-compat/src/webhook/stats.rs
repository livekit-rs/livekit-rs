//! Prometheus webhook dispatch metrics, the `livekit` node exporter's two
//! webhook families (protocol `webhook/stats.go:31-66`).
//!
//! Go registers them once per process with the node's `{node_id,node_type}` const
//! labels (`pkg/telemetry/prometheus/node.go:118`, reached unconditionally from
//! `cmd/server/main.go:300`), so they exist on `/metrics` even when no webhook URL
//! is configured. The dispatch counter is a `CounterVec`: a `(status,reason)`
//! series is created on its first increment, so unobserved combinations stay
//! absent. The queue-length histogram is a single collector, present with every
//! bucket at zero until an event is enqueued.
//!
//! Go's globals are shared by every notifier in the process. This build creates
//! one notifier per process (`livecloud/src/server.rs`), so an instance-owned
//! collector is observationally identical and keeps unit tests independent.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

/// `promWebhookQueueLengthHistogram` buckets (`stats.go:48`), ascending.
pub const QUEUE_LENGTH_BUCKETS: [u64; 9] = [1, 2, 3, 4, 5, 10, 20, 40, 80];

/// `IncDispatchSuccess` (`stats.go:52-54`).
pub const STATUS_SUCCESS: &str = "success";
/// `IncDispatchFailure` (`stats.go:56-58`).
pub const STATUS_FAILURE: &str = "failure";
/// `IncDispatchDrop` (`stats.go:60-62`), the only status carrying a reason.
pub const STATUS_DROP: &str = "drop";

/// Drop reasons Go reaches from `resource_url_notifier.go`. `QueueNotify` returns
/// its filter, notifier-closed and missing-key errors *before* any counter call,
/// so only these two enqueue failures and the dequeue age check become series.
pub const REASON_QUEUE_FULL: &str = "queue is full";
/// `resource_queue.go:30` `errQueueClosed`, returned by `Enqueue` after `Stop`.
pub const REASON_QUEUE_CLOSED: &str = "queue is closed";
/// `resource_url_notifier.go:308` `IncDispatchDrop("age")`.
pub const REASON_AGE: &str = "age";

/// One consistent read of every series, for the `/metrics` renderer.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WebhookSnapshot {
    /// `(status, reason) -> count`; only observed combinations are present, sorted
    /// here. Go collects a `CounterVec`'s children out of a map (`vec.go:333-342`),
    /// so its line order is not stable across scrapes and any comparison sorts.
    pub dispatch: Vec<((String, String), u64)>,
    /// Cumulative counts: one per `QUEUE_LENGTH_BUCKETS` entry, then `+Inf`.
    pub queue_buckets: [u64; QUEUE_LENGTH_BUCKETS.len() + 1],
    pub queue_count: u64,
    pub queue_sum: u64,
}

/// The notifier's webhook counters, shared by every queue it owns.
#[derive(Debug, Default)]
pub struct WebhookStats {
    dispatch: Mutex<BTreeMap<(String, String), u64>>,
    queue: [AtomicU64; QUEUE_LENGTH_BUCKETS.len() + 1],
    queue_count: AtomicU64,
    queue_sum: AtomicU64,
}

impl WebhookStats {
    pub fn new() -> Self {
        Self {
            dispatch: Mutex::new(BTreeMap::new()),
            queue: std::array::from_fn(|_| AtomicU64::new(0)),
            queue_count: AtomicU64::new(0),
            queue_sum: AtomicU64::new(0),
        }
    }

    /// `IncDispatchSuccess`/`IncDispatchFailure` (`stats.go:52-58`): the reason
    /// label stays empty because Go never turns the send error into a label.
    pub fn inc_send_outcome(&self, success: bool) {
        self.inc(
            if success {
                STATUS_SUCCESS
            } else {
                STATUS_FAILURE
            },
            "",
        );
    }

    /// `IncDispatchDrop(reason)` (`stats.go:60-62`).
    pub fn inc_drop(&self, reason: &str) {
        self.inc(STATUS_DROP, reason);
    }

    fn inc(&self, status: &str, reason: &str) {
        let mut dispatch = self
            .dispatch
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *dispatch
            .entry((status.to_owned(), reason.to_owned()))
            .or_insert(0) += 1;
    }

    /// `RecordQueueLength` (`stats.go:64-66`). An observation lands in its own
    /// bucket and every wider one, which is what makes the rendered buckets
    /// cumulative, and always in `+Inf`.
    pub fn record_queue_length(&self, queue_length: usize) {
        let value = queue_length as u64;
        for (bound, bucket) in QUEUE_LENGTH_BUCKETS.iter().zip(self.queue.iter()) {
            if value <= *bound {
                bucket.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.queue[QUEUE_LENGTH_BUCKETS.len()].fetch_add(1, Ordering::Relaxed);
        self.queue_count.fetch_add(1, Ordering::Relaxed);
        self.queue_sum.fetch_add(value, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> WebhookSnapshot {
        let dispatch = self
            .dispatch
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .map(|((status, reason), count)| ((status.clone(), reason.clone()), *count))
            .collect();
        WebhookSnapshot {
            dispatch,
            queue_buckets: std::array::from_fn(|index| self.queue[index].load(Ordering::Relaxed)),
            queue_count: self.queue_count.load(Ordering::Relaxed),
            queue_sum: self.queue_sum.load(Ordering::Relaxed),
        }
    }
}
