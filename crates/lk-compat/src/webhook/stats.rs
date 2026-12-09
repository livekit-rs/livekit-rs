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

/// The queue-length histogram's stored values, all of them moved and read together.
///
/// One observation touches twelve stored numbers: the buckets the depth falls in,
/// `+Inf`, `_count` and `_sum`. Keeping them as independent atomics lets a scrape land
/// in the middle of an observation and export a family no queue ever was — measured on
/// the previous implementation at `d34d461`: `+Inf=125 beside _count=126` and
/// `le=3 (37) above le=4 (36)` out of `snapshot()`, and `buckets are not cumulative:
/// 1546 then 1545` in the rendered `/metrics` block. Go cannot export that reading because
/// client_golang holds the metric's own mutex across the whole write
/// (`prometheus/client_golang@v1.24.1/prometheus/histogram.go:788`) and writes the
/// `+Inf` bucket from the same `count` it writes to `_count` (`:827`). Same shape as
/// this repo's other Prometheus histogram, `rtc_core::forward_stats::ForwardStats`
/// (`forward_stats.rs:149`, mutated at `:211`, read at `:301`).
#[derive(Debug, Default)]
struct QueueLength {
    /// Cumulative counts: one per `QUEUE_LENGTH_BUCKETS` entry, then `+Inf`.
    buckets: [u64; QUEUE_LENGTH_BUCKETS.len() + 1],
    count: u64,
    sum: u64,
}

/// The notifier's webhook counters, shared by every queue it owns.
#[derive(Debug, Default)]
pub struct WebhookStats {
    dispatch: Mutex<BTreeMap<(String, String), u64>>,
    queue: Mutex<QueueLength>,
}

impl WebhookStats {
    pub fn new() -> Self {
        Self {
            dispatch: Mutex::new(BTreeMap::new()),
            queue: Mutex::new(QueueLength::default()),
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
    /// cumulative, and always in `+Inf`. The lock is held across the whole family so
    /// no scrape can see the observation half-applied.
    pub fn record_queue_length(&self, queue_length: usize) {
        let value = queue_length as u64;
        let mut queue = self
            .queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for (bound, bucket) in QUEUE_LENGTH_BUCKETS.iter().zip(queue.buckets.iter_mut()) {
            if value <= *bound {
                *bucket += 1;
            }
        }
        queue.buckets[QUEUE_LENGTH_BUCKETS.len()] += 1;
        queue.count += 1;
        queue.sum += value;
    }

    /// One lock, so `queue_buckets`, `queue_count` and `queue_sum` describe the same
    /// instant. `append_webhook` renders all of them into one scrape body, and the
    /// invariants an operator can rely on (`+Inf == _count`, cumulative buckets, a
    /// reachable `_sum`) only hold if the three came from one snapshot.
    pub fn snapshot(&self) -> WebhookSnapshot {
        let dispatch = self
            .dispatch
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .map(|((status, reason), count)| ((status.clone(), reason.clone()), *count))
            .collect();
        let queue = self
            .queue
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        WebhookSnapshot {
            dispatch,
            queue_buckets: queue.buckets,
            queue_count: queue.count,
            queue_sum: queue.sum,
        }
    }
}

#[cfg(test)]
mod snapshot_consistency_tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    /// Depths that land on each bucket boundary plus one that overflows the widest,
    /// so a torn read has to show up in `sum` as well as in the cumulative counts.
    const DEPTHS: [usize; 9] = [1, 2, 3, 5, 9, 19, 39, 79, 120];
    const THREADS: usize = 4;
    const ROUNDS: usize = 20_000;

    fn depth(thread: usize, round: usize) -> usize {
        DEPTHS[(round + thread * 3) % DEPTHS.len()]
    }

    /// What the same workload looks like when nothing runs concurrently.
    fn expected() -> ([u64; QUEUE_LENGTH_BUCKETS.len() + 1], u64, u64) {
        let mut buckets = [0u64; QUEUE_LENGTH_BUCKETS.len() + 1];
        let (mut count, mut sum) = (0u64, 0u64);
        for thread in 0..THREADS {
            for round in 0..ROUNDS {
                let value = depth(thread, round) as u64;
                for (bound, bucket) in QUEUE_LENGTH_BUCKETS.iter().zip(buckets.iter_mut()) {
                    if value <= *bound {
                        *bucket += 1;
                    }
                }
                *buckets.last_mut().unwrap() += 1;
                count += 1;
                sum += value;
            }
        }
        (buckets, count, sum)
    }

    #[test]
    fn one_observation_moves_buckets_count_and_sum_together() {
        let stats = WebhookStats::new();
        stats.record_queue_length(9);
        let s = stats.snapshot();
        assert_eq!(
            s.queue_buckets,
            [0, 0, 0, 0, 0, 1, 1, 1, 1, 1],
            "9 is above le=5 and below le=10, so only the boundaries from 10 up move"
        );
        assert_eq!(s.queue_count, 1);
        assert_eq!(s.queue_sum, 9);
        assert_eq!(
            s.queue_buckets[QUEUE_LENGTH_BUCKETS.len()],
            s.queue_count,
            "one observation raised +Inf without raising _count"
        );
    }

    /// The histogram is one observation spread over several stored counts, so a
    /// scrape that reads them one at a time can land between two of them and export
    /// `+Inf != _count` or a bucket ordering that no queue depth ever had. Go cannot
    /// produce that reading: client_golang writes a histogram's buckets, count and sum
    /// from one `Write` under that metric's own lock.
    #[test]
    fn a_scrape_never_observes_the_histogram_mid_update() {
        let stats = Arc::new(WebhookStats::new());
        let stop = Arc::new(AtomicBool::new(false));
        let scraper = {
            let (stats, stop) = (Arc::clone(&stats), Arc::clone(&stop));
            std::thread::spawn(move || {
                let (mut scrapes, mut last_count) = (0usize, 0u64);
                loop {
                    let s = stats.snapshot();
                    scrapes += 1;
                    assert_eq!(
                        s.queue_buckets[QUEUE_LENGTH_BUCKETS.len()],
                        s.queue_count,
                        "scrape {scrapes} exported +Inf={} beside _count={}",
                        s.queue_buckets[QUEUE_LENGTH_BUCKETS.len()],
                        s.queue_count
                    );
                    for (i, pair) in s.queue_buckets.windows(2).enumerate() {
                        assert!(
                            pair[0] <= pair[1],
                            "scrape {scrapes} exported le={} ({}) above le={} ({})",
                            QUEUE_LENGTH_BUCKETS[i],
                            pair[0],
                            if i + 1 == QUEUE_LENGTH_BUCKETS.len() {
                                "+Inf".to_owned()
                            } else {
                                QUEUE_LENGTH_BUCKETS[i + 1].to_string()
                            },
                            pair[1]
                        );
                    }
                    assert!(
                        s.queue_sum <= s.queue_count * 120,
                        "scrape {scrapes} exported sum={} over count={}, more than the \
                         deepest observed depth allows",
                        s.queue_sum,
                        s.queue_count
                    );
                    assert!(
                        s.queue_count >= last_count,
                        "_count fell from {last_count} to {} between two scrapes",
                        s.queue_count
                    );
                    last_count = s.queue_count;
                    if stop.load(Ordering::Relaxed) {
                        return scrapes;
                    }
                }
            })
        };
        let producers: Vec<_> = (0..THREADS)
            .map(|thread| {
                let stats = Arc::clone(&stats);
                std::thread::spawn(move || {
                    for round in 0..ROUNDS {
                        stats.record_queue_length(depth(thread, round));
                        stats.inc_send_outcome(round % 2 == 0);
                    }
                })
            })
            .collect();
        let joined: Vec<_> = producers.into_iter().map(|h| h.join()).collect();
        stop.store(true, Ordering::Relaxed);
        let scrapes = scraper.join().expect("the scraping thread panicked");
        assert!(
            joined.iter().all(|r| r.is_ok()),
            "a producing thread panicked: {joined:?}"
        );
        assert!(
            scrapes >= 50,
            "only {scrapes} scrapes ran against {} observations, so the legs never overlapped",
            THREADS * ROUNDS
        );
        let (buckets, count, sum) = expected();
        let final_snapshot = stats.snapshot();
        assert_eq!(
            final_snapshot.queue_buckets, buckets,
            "after {scrapes} scrapes"
        );
        assert_eq!(final_snapshot.queue_count, count);
        assert_eq!(final_snapshot.queue_sum, sum);
        let dispatch: BTreeMap<_, _> = final_snapshot.dispatch.into_iter().collect();
        assert_eq!(
            dispatch.get(&(STATUS_SUCCESS.to_owned(), String::new())),
            Some(&((THREADS * ROUNDS) as u64 / 2)),
            "concurrent increments lost dispatch counts"
        );
        assert_eq!(
            dispatch.get(&(STATUS_FAILURE.to_owned(), String::new())),
            Some(&((THREADS * ROUNDS) as u64 / 2)),
            "concurrent increments lost dispatch counts"
        );
    }
}
