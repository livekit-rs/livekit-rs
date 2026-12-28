//! Source-compatible forwarding transit summaries, shared by every room on a node.
//! Producers report successful original-packet forwarding admission, not socket TX.
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const SUB: usize = 8;
const OCTAVES: usize = 27;
const BUCKETS: usize = SUB * OCTAVES;
const SHARDS: usize = 16;
const SHARD_CAP: usize = 8192;
/// Original Prometheus forwarding-latency histogram boundaries in nanoseconds.
pub const HISTOGRAM_BOUNDS_NS: [i64; 10] = [
    50_000, 100_000, 250_000, 500_000, 1_000_000, 2_000_000, 3_000_000, 5_000_000, 10_000_000,
    20_000_000,
];
/// `livekit_forward_processing_per_write_ns` boundaries (`packets.go:226-229`), fine below
/// 20 us where the per-write cost sits so the quantiles resolve to about a microsecond.
pub const PROCESSING_BOUNDS_NS: [i64; 17] = [
    500, 1_000, 2_000, 3_000, 4_000, 5_000, 6_000, 8_000, 10_000, 12_000, 15_000, 20_000, 30_000,
    50_000, 100_000, 250_000, 1_000_000,
];
/// `forwardstats.go:107-112`: one slot packs transit in the high 40 bits and the
/// per-write processing cost in the low 24 bits at 16 ns resolution, so the second
/// value costs no extra atomic. All 24 bits set means "no processing sample", which
/// is why a genuine 0 ns sample is representable and a saturated one is not.
const PROCESSING_BITS: u32 = 24;
const PROCESSING_SHIFT: u32 = 4;
const NO_PROCESSING: u64 = (1 << PROCESSING_BITS) - 1;
const MAX_TRANSIT_NS: u64 = (1 << (64 - PROCESSING_BITS)) - 1;

/// `packForwardSample`: a negative processing value means the packet carried none.
fn pack_sample(transit_ns: i64, processing_ns: Option<i64>) -> i64 {
    let processing = match processing_ns {
        Some(ns) if ns >= 0 => (ns as u64 >> PROCESSING_SHIFT).min(NO_PROCESSING - 1),
        _ => NO_PROCESSING,
    };
    let transit = (transit_ns.max(0) as u64).min(MAX_TRANSIT_NS);
    ((transit << PROCESSING_BITS) | processing) as i64
}

/// `unpackForwardSample`: the transit is clamped the way the pack clamped it, and the
/// processing component comes back `None` when the sample carried none.
fn unpack_sample(sample: i64) -> (i64, Option<i64>) {
    let bits = sample as u64;
    let transit = (bits >> PROCESSING_BITS) as i64;
    match bits & NO_PROCESSING {
        NO_PROCESSING => (transit, None),
        quantized => (transit, Some((quantized << PROCESSING_SHIFT) as i64)),
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Bucket {
    count: i64,
    min: i64,
    max: i64,
}
impl Bucket {
    fn add(&mut self, value: i64) {
        if self.count == 0 {
            self.min = value;
            self.max = value;
        } else {
            self.min = self.min.min(value);
            self.max = self.max.max(value);
        }
        self.count += 1;
    }
    fn merge(&mut self, other: Self) {
        if other.count == 0 {
            return;
        }
        if self.count == 0 {
            *self = other;
            return;
        }
        self.count += other.count;
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);
    }
}
#[derive(Clone, Debug)]
struct Summary {
    count: i64,
    sum: i64,
    min: i64,
    max: i64,
    buckets: [Bucket; BUCKETS],
}
impl Default for Summary {
    fn default() -> Self {
        Self {
            count: 0,
            sum: 0,
            min: 0,
            max: 0,
            buckets: [Bucket::default(); BUCKETS],
        }
    }
}
fn bucket(ns: i64) -> usize {
    let us = ns / 1000;
    if us <= 0 {
        return 0;
    }
    let e = 63 - (us as u64).leading_zeros() as usize;
    if e >= OCTAVES {
        return BUCKETS - 1;
    }
    let octave = 1i64 << e;
    e * SUB + (((us - octave) * SUB as i64) / octave) as usize
}
impl Summary {
    fn add(&mut self, ns: i64) {
        if self.count == 0 {
            self.min = ns;
            self.max = ns
        } else {
            self.min = self.min.min(ns);
            self.max = self.max.max(ns)
        }
        self.count += 1;
        self.sum += ns;
        self.buckets[bucket(ns)].add(ns);
    }
    fn merge(&mut self, other: &Self) {
        if other.count == 0 {
            return;
        }
        if self.count == 0 {
            *self = other.clone();
            return;
        }
        self.count += other.count;
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);
        self.sum += other.sum;
        for (a, b) in self.buckets.iter_mut().zip(other.buckets) {
            a.merge(b);
        }
    }
    /// `forwardSummary.mean` (`forwardstats.go:256-261`): the integer-division mean of
    /// every sample, which is what the per-write gauge publishes.
    fn mean(&self) -> i64 {
        if self.count == 0 {
            0
        } else {
            self.sum / self.count
        }
    }
    fn percentile(&self, p: f64) -> i64 {
        if self.count == 0 {
            return 0;
        }
        let target = p * self.count as f64;
        let mut cum = 0f64;
        for b in self.buckets {
            let c = b.count as f64;
            if c == 0.0 {
                continue;
            }
            if cum + c >= target {
                return (b.min as f64 + (b.max as f64 - b.min as f64) * (target - cum) / c) as i64;
            }
            cum += c;
        }
        self.max
    }
}
/// One summary interval, transit and per-write processing kept apart.
/// `forwardIntervalSummary` (`forwardstats.go:263-266`).
#[derive(Clone, Debug, Default)]
struct Interval {
    transit: Summary,
    processing: Summary,
}
/// Actual cumulative histogram output plus the last reported rolling p90.
#[derive(Clone, Debug, Default)]
pub struct ForwardStatsSnapshot {
    pub latency_ns: u32,
    pub processing_per_write_ns: u32,
    pub histogram_buckets: [u64; 10],
    pub histogram_count: u64,
    pub histogram_sum_ns: f64,
    pub processing_buckets: [u64; PROCESSING_BOUNDS_NS.len()],
    pub processing_count: u64,
    pub processing_sum_ns: f64,
    pub dropped_samples: u64,
}
#[derive(Debug)]
struct State {
    samples: [VecDeque<i64>; SHARDS],
    dropped: u64,
    ring: Vec<Interval>,
    head: usize,
    len: usize,
    next_summary: Instant,
    next_report: Instant,
    output: ForwardStatsSnapshot,
}
/// A process/manager-scoped collector. Clone the Arc across room media engines;
/// never sum room percentiles. The runtime owns its periodic worker and stop/join.
#[derive(Debug)]
pub struct ForwardStats {
    summary: Duration,
    report: Duration,
    origin: Instant,
    state: Mutex<State>,
}
fn next_tick(deadline: Instant, period: Duration, now: Instant) -> Instant {
    let period_ns = period.as_nanos();
    let steps = now.saturating_duration_since(deadline).as_nanos() / period_ns + 1;
    let advance = period_ns * steps;
    let seconds = (advance / 1_000_000_000).min(u64::MAX as u128) as u64;
    let duration = Duration::new(seconds, (advance % 1_000_000_000) as u32);
    deadline
        .checked_add(duration)
        .or_else(|| now.checked_add(period))
        .unwrap_or(now)
}

/// `saturatingNs` (`forwardstats.go:440-443`): the gauges clamp at ~4.29 s rather than
/// wrapping, so a long-stalled node reports the ceiling instead of a small latency.
fn saturating_ns(ns: i64) -> u32 {
    ns.clamp(0, u32::MAX as i64) as u32
}

impl ForwardStats {
    /// Match original activation and signed window arithmetic. Either ticker must
    /// be positive; a nonpositive report window still creates the original one slot.
    pub fn new(
        summary_ns: i64,
        report_ns: i64,
        window_ns: i64,
        now: Instant,
    ) -> Result<Arc<Self>, &'static str> {
        if summary_ns <= 0 || report_ns <= 0 {
            return Err("non-positive interval for forward stats ticker");
        }
        let cap = (window_ns.wrapping_add(summary_ns).wrapping_sub(1) / summary_ns).max(1) as usize;
        let mut ring = Vec::new();
        ring.try_reserve_exact(cap)
            .map_err(|_| "forward stats window capacity overflow")?;
        ring.resize_with(cap, Interval::default);
        let summary = Duration::from_nanos(summary_ns as u64);
        let report = Duration::from_nanos(report_ns as u64);
        let next_summary = now
            .checked_add(summary)
            .ok_or("forward stats summary deadline overflow")?;
        let next_report = now
            .checked_add(report)
            .ok_or("forward stats report deadline overflow")?;
        Ok(Arc::new(Self {
            summary,
            report,
            origin: now,
            state: Mutex::new(State {
                samples: std::array::from_fn(|_| VecDeque::new()),
                dropped: 0,
                ring,
                head: 0,
                len: 0,
                next_summary,
                next_report,
                output: Default::default(),
            }),
        }))
    }
    /// One sample for each admitted original packet, retaining its own arrival.
    /// Filtering source buffered/out-of-order/recovered packets is the caller's duty.
    /// Upstream `ForwardStats.Update` (`forwardstats.go:313-317`): the packet carried
    /// no measurable per-write work, so only the transit half is packed.
    pub fn record_forward_samples(
        &self,
        left: Instant,
        arrivals: impl IntoIterator<Item = Instant>,
    ) {
        self.record_forward_samples_with_processing(left, None, arrivals);
    }
    /// `ForwardStats.UpdateForwarded` (`forwardstats.go:321-329`) for a whole cohort:
    /// `processing_ns` is the fan-out work per subscriber write, and one sample is
    /// pushed per admitted packet, all sharing it.
    pub fn record_forward_samples_with_processing(
        &self,
        left: Instant,
        processing_ns: Option<i64>,
        arrivals: impl IntoIterator<Item = Instant>,
    ) {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        for arrival in arrivals {
            let ns = if left >= arrival {
                left.duration_since(arrival)
                    .as_nanos()
                    .min(i64::MAX as u128) as i64
            } else {
                -(arrival
                    .duration_since(left)
                    .as_nanos()
                    .min(i64::MAX as u128) as i64)
            };
            let key = arrival
                .checked_duration_since(self.origin)
                .map_or(0, |d| d.as_nanos() as u64);
            let shard = ((key >> 6) & 15) as usize;
            if state.samples[shard].len() == SHARD_CAP {
                state.samples[shard].pop_front();
                state.dropped += 1;
            }
            state.samples[shard].push_back(pack_sample(ns, processing_ns));
        }
    }
    fn flush(state: &mut State) {
        let mut interval = Interval::default();
        for shard in &mut state.samples {
            for sample in shard.drain(..) {
                let (ns, processing_ns) = unpack_sample(sample);
                interval.transit.add(ns);
                state.output.histogram_count += 1;
                state.output.histogram_sum_ns += ns as f64;
                for (i, bound) in HISTOGRAM_BOUNDS_NS.iter().enumerate() {
                    if ns <= *bound {
                        state.output.histogram_buckets[i] += 1;
                    }
                }
                // `flush` observes the processing histogram only for a sample that
                // carries it (`forwardstats.go:366-369`).
                if let Some(processing_ns) = processing_ns {
                    interval.processing.add(processing_ns);
                    state.output.processing_count += 1;
                    state.output.processing_sum_ns += processing_ns as f64;
                    for (i, bound) in PROCESSING_BOUNDS_NS.iter().enumerate() {
                        if processing_ns <= *bound {
                            state.output.processing_buckets[i] += 1;
                        }
                    }
                }
            }
        }
        let head = state.head;
        state.ring[head] = interval;
        state.head = (head + 1) % state.ring.len();
        state.len = (state.len + 1).min(state.ring.len());
    }
    fn summarize(&self, state: &State, window_ns: i64) -> Interval {
        let mut n = state.len;
        if window_ns > 0 {
            let summary_ns = self.summary.as_nanos() as i64;
            let want =
                (window_ns.wrapping_add(summary_ns).wrapping_sub(1) / summary_ns).max(1) as usize;
            n = n.min(want);
        }
        let mut total = Interval::default();
        for i in 0..n {
            let entry = &state.ring[(state.head + state.ring.len() - 1 - i) % state.ring.len()];
            total.transit.merge(&entry.transit);
            total.processing.merge(&entry.processing);
        }
        total
    }
    /// Run due ticks. Like time.Ticker, late consumers coalesce elapsed ticks.
    pub fn tick(&self, now: Instant) {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if now >= state.next_summary {
            Self::flush(&mut state);
            state.next_summary = next_tick(state.next_summary, self.summary, now);
        }
        if now >= state.next_report {
            let window = self.summarize(&state, 0);
            let transit = &window.transit;
            let p90 = transit.percentile(0.9);
            state.output.latency_ns = saturating_ns(p90);
            // `report` publishes the mean of the window's per-write samples, not a
            // quantile, and it is 0 when the window held none (`forwardstats.go:440`).
            state.output.processing_per_write_ns = saturating_ns(window.processing.mean());
            if state.dropped > 0 {
                tracing::warn!(
                    dropped = state.dropped,
                    "forward stats sample buffer overflow"
                );
                state.output.dropped_samples =
                    state.output.dropped_samples.saturating_add(state.dropped);
                state.dropped = 0;
            }
            if transit.count > 0 && transit.max > p90.wrapping_mul(10) {
                tracing::info!(
                    lowest_ns = transit.min,
                    highest_ns = transit.max,
                    count = transit.count,
                    p90_ns = p90,
                    "high spread in forwarding path"
                );
            }
            state.next_report = next_tick(state.next_report, self.report, now);
        }
    }
    /// Duration is rounded up to complete summary spans; <=0 selects the full ring.
    pub fn get_stats_ns(&self, window_ns: i64) -> i64 {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        self.summarize(&state, window_ns).transit.percentile(0.9)
    }
    /// The window mean of per-write processing, i.e. what the report publishes as
    /// `livekit_forward_processing_per_write`. A window with no processing-carrying
    /// sample is 0, matching Go's empty `mean()`.
    pub fn get_processing_per_write_ns(&self, window_ns: i64) -> i64 {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        self.summarize(&state, window_ns).processing.mean()
    }
    pub fn snapshot(&self) -> ForwardStatsSnapshot {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .output
            .clone()
    }
    pub fn next_deadline(&self) -> Instant {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.next_summary.min(state.next_report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn original_bucket_interpolation_and_signed_extremes() {
        let mut s = Summary::default();
        for ns in [1_000_000, 1_000_000, 2_000_000, 3_000_000, 5_000_000] {
            s.add(ns)
        }
        assert_eq!(s.percentile(0.9), 5_000_000);
        assert_eq!(bucket(-1), 0);
        assert_eq!(bucket(134_217_728_000), 215);
        let mut crossing = Summary::default();
        crossing.add(1_000_000);
        crossing.add(1_010_000);
        assert_eq!(crossing.percentile(0.9), 1_009_000);
    }
    #[test]
    fn individual_arrivals_window_aging_and_real_histogram_count() {
        let now = Instant::now();
        let s = ForwardStats::new(100_000_000, 100_000_000, 250_000_000, now).unwrap();
        s.record_forward_samples(
            now + Duration::from_millis(5),
            [now, now + Duration::from_millis(4)],
        );
        s.tick(now + Duration::from_millis(100));
        assert_eq!(s.snapshot().histogram_count, 2);
        assert_eq!(s.snapshot().histogram_sum_ns, 6_000_000.0);
        assert_eq!(s.get_stats_ns(1), 5_000_000);
        for t in [200, 300, 400] {
            s.tick(now + Duration::from_millis(t));
        }
        assert_eq!(s.get_stats_ns(0), 0);
        assert_eq!(s.snapshot().latency_ns, 0);
        assert_eq!(s.snapshot().histogram_count, 2);
    }
    #[test]
    fn bounded_shard_reports_actual_overwritten_samples() {
        let now = Instant::now();
        let s = ForwardStats::new(1, 1, -1, now).unwrap();
        s.record_forward_samples(now, std::iter::repeat_n(now, SHARD_CAP + 3));
        s.tick(now + Duration::from_nanos(1));
        let output = s.snapshot();
        assert_eq!(output.histogram_count, SHARD_CAP as u64);
        assert_eq!(output.dropped_samples, 3);
        assert!(ForwardStats::new(-1, 1, 1, now).is_err());
        assert!(ForwardStats::new(1, 0, 1, now).is_err());
    }
    #[test]
    fn original_window_ceiling_and_uint32_node_output_are_preserved() {
        let now = Instant::now();
        let stats = ForwardStats::new(100_000_000, 100_000_000, 500_000_000, now).unwrap();
        for (slot, value) in (1..=5).zip((1..=5).rev()) {
            let left = now + Duration::from_millis(slot * 100);
            stats.record_forward_samples(left, [left - Duration::from_millis(value)]);
            stats.tick(left);
        }
        assert_eq!(stats.get_stats_ns(0), 5_000_000);
        assert_eq!(stats.get_stats_ns(1), 1_000_000);
        assert_eq!(stats.get_stats_ns(200_000_000), 2_000_000);
        let large = ForwardStats::new(1, 1, 1, now).unwrap();
        let left = now + Duration::from_secs(10);
        large.record_forward_samples(left, [now]);
        large.tick(left);
        assert_eq!(
            large.snapshot().latency_ns,
            u32::MAX,
            "saturatingNs clamps the node gauge instead of wrapping it"
        );
    }
    /// `TestForwardSample_Pack` (`forwardstats_test.go:308-333`).
    #[test]
    fn sample_packing_keeps_16ns_resolution_and_the_no_sample_sentinel() {
        let second = 1_000_000_000;
        assert_eq!(
            unpack_sample(pack_sample(250_000, Some(4_096))),
            (250_000, Some(4_096))
        );
        assert_eq!(
            unpack_sample(pack_sample(250_000, Some(4_100))),
            (250_000, Some(4_096)),
            "per-write processing keeps 16 ns resolution"
        );
        assert_eq!(unpack_sample(pack_sample(1_000, None)), (1_000, None));
        assert_eq!(
            unpack_sample(pack_sample(1_000, Some(0))),
            (1_000, Some(0)),
            "a zero-cost write is a sample, not the sentinel"
        );
        assert_eq!(
            unpack_sample(pack_sample(10 * second, Some(10 * second))),
            (
                10 * second,
                Some(((NO_PROCESSING - 1) << PROCESSING_SHIFT) as i64)
            ),
            "a long stall keeps its transit while processing saturates below the sentinel"
        );
        assert_eq!(
            unpack_sample(pack_sample(i64::MAX, None)).0,
            MAX_TRANSIT_NS as i64
        );
        assert_eq!(unpack_sample(pack_sample(-5, None)).0, 0);
        assert_eq!(unpack_sample(pack_sample(20, Some(-1))), (20, None));
    }
    /// `TestForwardSummary_Mean` + `TestSaturatingNs` (`forwardstats_test.go:335-350`).
    #[test]
    fn per_write_mean_and_the_node_gauge_use_the_original_arithmetic() {
        let mut a = Summary::default();
        a.add(1_000);
        a.add(3_000);
        let mut b = Summary::default();
        b.add(8_000);
        assert_eq!(a.mean(), 2_000);
        a.merge(&b);
        assert_eq!(a.mean(), 4_000);
        assert_eq!(Summary::default().mean(), 0);
        assert_eq!(saturating_ns(1_000_000), 1_000_000);
        assert_eq!(
            saturating_ns(5_000_000_000),
            u32::MAX,
            "a 5s value saturates instead of wrapping to ~705ms"
        );
        assert_eq!(saturating_ns(-1_000_000_000), 0);
    }
    /// `TestForwardStats_ProcessingPerSubscriber` (`forwardstats_test.go:352-372`): the
    /// transit histogram takes every admitted packet, the processing one only the packet
    /// that actually had subscriber writes.
    #[test]
    fn processing_histogram_excludes_a_packet_written_to_no_one() {
        let now = Instant::now();
        let arrival = now;
        let left = now + Duration::from_micros(300);
        let stats = ForwardStats::new(100_000_000, 100_000_000, 0, now).unwrap();
        // dequeued 100us after arrival, fan-out to 50 subscribers done at 300us.
        stats.record_forward_samples_with_processing(left, Some(200_000 / 50), [arrival]);
        stats.record_forward_samples(left, [arrival]);
        stats.record_forward_samples_with_processing(left, None, [arrival]);
        stats.tick(now + Duration::from_millis(100));
        let output = stats.snapshot();
        assert_eq!(output.histogram_count, 3);
        assert_eq!(output.processing_count, 1);
        assert_eq!(output.processing_sum_ns, 4_000.0);
        assert_eq!(
            output.processing_per_write_ns, 4_000,
            "the gauge is the window mean of the per-write samples"
        );
        // 4 us lands in the `le="4000"` bucket and, being cumulative, in every wider one.
        let idx = PROCESSING_BOUNDS_NS
            .iter()
            .position(|b| *b == 4_000)
            .unwrap();
        assert_eq!(output.processing_buckets[idx], 1);
        assert!(output.processing_buckets[idx..].iter().all(|c| *c == 1));
        assert!(output.processing_buckets[..idx].iter().all(|c| *c == 0));
        assert_eq!(stats.get_stats_ns(0), 300_000);
        assert_eq!(stats.get_processing_per_write_ns(0), 4_000);
    }
    #[test]
    fn a_cohort_without_processing_samples_leaves_the_processing_family_empty() {
        let now = Instant::now();
        let stats = ForwardStats::new(100_000_000, 100_000_000, 0, now).unwrap();
        stats.record_forward_samples(now + Duration::from_micros(300), [now]);
        stats.tick(now + Duration::from_millis(100));
        let output = stats.snapshot();
        assert_eq!(output.histogram_count, 1);
        assert_eq!(output.processing_count, 0);
        assert!(output.processing_buckets.iter().all(|c| *c == 0));
        assert_eq!(
            output.processing_per_write_ns, 0,
            "report publishes the mean of an empty processing window as 0 (`forwardstats.go:437`)"
        );
    }
    #[test]
    fn late_ticks_coalesce_without_drifting_the_original_timer_phase() {
        let now = Instant::now();
        let stats = ForwardStats::new(100_000_000, 100_000_000, 1_000_000_000, now).unwrap();
        stats.tick(now + Duration::from_millis(150));
        assert_eq!(stats.next_deadline(), now + Duration::from_millis(200));
        stats.tick(now + Duration::from_millis(260));
        assert_eq!(stats.next_deadline(), now + Duration::from_millis(300));
    }
}
