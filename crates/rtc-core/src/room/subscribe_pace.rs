//! Node-wide shadow pacing. No sleeps or changes to subscription admission.
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const BOUNDS_MS: [u64; 14] = [
    0, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10000, 30000, 60000, 120000,
];

#[derive(Clone, Debug, Default)]
pub struct Histogram {
    pub rate: String,
    pub buckets: [u64; BOUNDS_MS.len()],
    pub count: u64,
    pub sum_ms: f64,
}

struct Bucket {
    interval: Duration,
    burst: Duration,
    last: Option<Instant>,
    debt: Duration,
    stats: Histogram,
}

pub struct SubscribePacer(Mutex<Vec<Bucket>>);

impl SubscribePacer {
    pub fn new(rates: &[f64]) -> Option<Arc<Self>> {
        let mut rates: Vec<_> = rates.iter().copied().filter(|r| *r > 0.0).collect();
        rates.sort_by(f64::total_cmp);
        rates.dedup();
        if rates.is_empty() {
            return None;
        }
        let buckets = rates
            .into_iter()
            .map(|rate| {
                let interval = Duration::from_nanos((1e9 / rate) as u64);
                Bucket {
                    interval,
                    burst: Duration::from_secs(1).saturating_sub(interval),
                    last: None,
                    debt: Duration::ZERO,
                    stats: Histogram {
                        rate: if rate.is_infinite() {
                            "+Inf".into()
                        } else {
                            rate.to_string()
                        },
                        ..Default::default()
                    },
                }
            })
            .collect();
        Some(Arc::new(Self(Mutex::new(buckets))))
    }

    pub(super) fn take(&self, now: Instant) -> Vec<Duration> {
        self.0
            .lock()
            .unwrap()
            .iter_mut()
            .map(|bucket| {
                // Store the backlog as a duration so tiny rates cannot overflow Instant.
                let last = bucket.last.unwrap_or(now);
                let debt = bucket
                    .debt
                    .saturating_sub(now.saturating_duration_since(last));
                let wait = debt
                    .saturating_add(last.saturating_duration_since(now))
                    .saturating_sub(bucket.burst);
                bucket.last = Some(last.max(now));
                bucket.debt = debt.saturating_add(bucket.interval);
                wait
            })
            .collect()
    }

    pub(super) fn record(&self, delays: Vec<Duration>) {
        for (bucket, wait) in self.0.lock().unwrap().iter_mut().zip(delays) {
            let stats = &mut bucket.stats;
            stats.count += 1;
            stats.sum_ms += wait.as_nanos() as f64 / 1e6;
            for (count, bound) in stats.buckets.iter_mut().zip(BOUNDS_MS) {
                if wait <= Duration::from_millis(bound) {
                    *count += 1;
                }
            }
        }
    }

    pub fn snapshot(&self) -> Vec<Histogram> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|b| b.stats.count != 0)
            .map(|b| b.stats.clone())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscribe_pace_shadow_bursts_refill_and_duplicate_rates() {
        assert!(SubscribePacer::new(&[0.0, -1.0]).is_none());
        let pacer = SubscribePacer::new(&[10.0, 0.5, 10.0]).unwrap();
        assert!(pacer.snapshot().is_empty());
        let now = Instant::now();
        for _ in 0..12 {
            pacer.record(pacer.take(now));
        }
        let rows = pacer.snapshot();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].rate, "0.5");
        assert_eq!(rows[0].buckets[0], 1);
        assert_eq!(rows[0].sum_ms, 132000.0);
        assert_eq!(rows[1].buckets[..6], [10, 10, 10, 10, 11, 12]);
        assert_eq!(rows[1].sum_ms, 300.0);
        pacer.record(pacer.take(now + Duration::from_secs(30)));
        assert_eq!(pacer.snapshot()[1].buckets[0], 11);
    }
}
