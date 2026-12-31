//! Active speaker level per audio track (sfu-media.md §5.3, audiolevel.go:88-197).
//!
//! Input: RFC 6464 level (0..=127, -dBov; lower is louder) per packet/frame with
//! its duration (RTP timestamp delta / clock rate).

use std::time::{Duration, Instant};

use rtc_core::config::AudioConfig;

/// Silence level (no observation).
const SILENT_LEVEL: u8 = 127;

#[derive(Clone, Debug)]
pub(crate) struct AudioLevelParams {
    pub active_level: u8,
    pub min_percentile: u8,
    pub update_interval: Duration,
    pub smooth_intervals: u32,
}

impl From<&AudioConfig> for AudioLevelParams {
    fn from(c: &AudioConfig) -> Self {
        Self {
            active_level: c.active_level,
            min_percentile: c.min_percentile,
            update_interval: c.update_interval,
            smooth_intervals: c.smooth_intervals,
        }
    }
}

/// Go's audio detector truncates each packet duration to whole milliseconds.
pub(crate) struct AudioLevel {
    active_level: u8,
    update_interval_ms: u64,
    min_active_ms: u64,
    smooth_factor: f64,
    active_threshold: f64,

    smoothed: f64,
    loudest: u8,
    active_ms: u64,
    observed_ms: u64,
    highest_timestamp: Option<u32>,
    last_observed: Option<Instant>,
    last_probe_level: Option<f32>,
}

impl AudioLevel {
    pub(crate) fn new(p: &AudioLevelParams) -> Self {
        let interval_ms = p.update_interval.as_millis() as u64;
        let smooth_intervals = p.smooth_intervals.max(1) as f64;
        Self {
            active_level: p.active_level,
            update_interval_ms: interval_ms,
            // minActiveDuration = min_percentile * update_interval / 100
            min_active_ms: p.min_percentile as u64 * interval_ms / 100,
            // smoothFactor = 2 / (smooth_intervals + 1)
            smooth_factor: 2.0 / (smooth_intervals + 1.0),
            // activeThreshold = 10^(-active_level/20)
            active_threshold: 10f64.powf(-(p.active_level as f64) / 20.0),
            smoothed: 0.0,
            loudest: SILENT_LEVEL,
            active_ms: 0,
            observed_ms: 0,
            highest_timestamp: None,
            last_observed: None,
            last_probe_level: None,
        }
    }

    pub(crate) fn reset_source(&mut self) {
        self.highest_timestamp = None;
        self.last_observed = None;
        self.reset_window(0.0);
    }

    fn reset_window(&mut self, smoothed: f64) {
        self.smoothed = smoothed;
        self.loudest = SILENT_LEVEL;
        self.active_ms = 0;
        self.observed_ms = 0;
    }

    pub(crate) fn observe_rtp(&mut self, level: u8, timestamp: u32, rate: u32, now: Instant) {
        let delta = timestamp.wrapping_sub(self.highest_timestamp.unwrap_or(timestamp));
        if delta >= 1 << 31 || rate == 0 {
            return;
        }
        // ObserveWithRTPTimestamp uses uint32 arithmetic. Equal timestamps
        // contribute zero duration but refresh arrival time and peak loudness.
        let duration_ms = delta.wrapping_mul(1000) / rate;
        self.highest_timestamp = Some(timestamp);
        self.observe(level, duration_ms as u64, now);
    }

    /// One observation of `level` (-dBov) lasting `duration_ms` milliseconds.
    pub(crate) fn observe(&mut self, level: u8, duration_ms: u64, now: Instant) {
        // Fixed upstream Observe returns before all mutations when disabled.
        if self.update_interval_ms == 0 {
            return;
        }
        self.last_observed = Some(now);
        self.observed_ms += duration_ms;
        if level <= self.active_level {
            self.active_ms += duration_ms;
            self.loudest = self.loudest.min(level);
        }
        if self.observed_ms >= self.update_interval_ms {
            if self.active_ms >= self.min_active_ms {
                // Adjust the loudest level by the fraction of the interval that was active.
                let ratio = self.active_ms as f64 / self.update_interval_ms as f64;
                let adjusted = self.loudest as f64 - 20.0 * ratio.log10();
                let linear = 10f64.powf(-adjusted / 20.0);
                self.smoothed += (linear - self.smoothed) * self.smooth_factor;
            } else {
                self.smoothed = 0.0;
            }
            self.reset_window(self.smoothed);
        }
    }

    // Report changes between room ticks without resetting the detector
    // window when a delayed frame is processed.
    pub(crate) fn probe_change(&mut self, now: Instant) -> Option<f32> {
        let level = if !self.stale(now) && self.smoothed >= self.active_threshold {
            self.smoothed as f32
        } else {
            0.0
        };
        (self.last_probe_level.replace(level) != Some(level)).then_some(level)
    }

    // A new subscriber reads Go GetLevel between room broadcasts. Wake
    // only for a previously active probe, relative to the last accepted RTP.
    pub(crate) fn probe_deadline(&self) -> Option<Instant> {
        if self.last_probe_level? <= 0.0 {
            return None;
        }
        self.last_observed?.checked_add(Duration::from_millis(self.update_interval_ms.checked_mul(2)?))
    }

    fn stale(&self, now: Instant) -> bool {
        self.last_observed.is_none_or(|t| {
            now.saturating_duration_since(t).as_millis() >= 2 * u128::from(self.update_interval_ms)
        })
    }

    /// `(linear smoothed level, active)`. Stale for ≥ 2 update intervals → 0.
    pub(crate) fn level(&mut self, now: Instant) -> (f32, bool) {
        if self.update_interval_ms == 0 {
            return (0.0, false);
        }
        if self.stale(now) {
            self.reset_window(0.0);
        }
        // Fixed Go GetLevel returns the actual EMA without clipping. A frame
        // can cover more than a short configured update interval, giving an
        // activity weight above one; that value reaches speaker notifications.
        let level = self.smoothed;
        (
            level as f32,
            self.smoothed > 0.0 && self.smoothed >= self.active_threshold,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params() -> AudioLevelParams {
        AudioLevelParams {
            active_level: 35,
            min_percentile: 40,
            update_interval: Duration::from_millis(400),
            smooth_intervals: 2,
        }
    }

    #[test]
    fn fixed_go_source_vectors_cover_disabled_and_short_intervals() {
        let vectors = include_str!(
            "../../../tests/fixtures/upstream/evidence/2026-10-25/f02b-oracle/audio.tsv"
        );
        for line in vectors
            .lines()
            .filter(|line| !line.starts_with('#') && !line.is_empty())
        {
            let fields: Vec<_> = line.split_whitespace().collect();
            let number = |index: usize| fields[index].parse::<u64>().unwrap();
            let start = Instant::now();
            let mut params = params();
            params.update_interval = Duration::from_millis(number(0));
            params.smooth_intervals = number(3) as u32;
            let mut detector = AudioLevel::new(&params);
            detector.observe(
                number(2) as u8,
                number(1),
                start + Duration::from_millis(number(1)),
            );
            let (level, active) = detector.level(start + Duration::from_millis(number(4)));
            let expected: f32 = fields[5].parse().unwrap();
            assert!((level - expected).abs() < 1e-6, "{line}: {level}");
            assert_eq!(active, fields[6] == "true", "{line}");
            assert_eq!(
                detector.last_observed.is_some(),
                fields[7] == "true",
                "{line}"
            );
            if number(0) == 0 {
                assert_eq!(detector.observed_ms, 0);
                assert_eq!(detector.active_ms, 0);
                assert_eq!(detector.loudest, SILENT_LEVEL);
            }
        }
    }

    #[test]
    fn loud_speech_becomes_active() {
        let t0 = Instant::now();
        let mut a = AudioLevel::new(&params());
        for i in 0..40 {
            a.observe(20, 20, t0 + Duration::from_millis(20 * i));
        }
        let (level, active) = a.level(t0 + Duration::from_millis(800));
        assert!(active);
        // 10^(-20/20) = 0.1, smoothed over two intervals: 0.0667 then 0.0889
        assert!((level - 0.0889).abs() < 0.001, "level {level}");
        a.reset_source();
        assert_eq!(a.level(t0 + Duration::from_millis(800)), (0.0, false));
    }

    #[test]
    fn short_activity_is_ignored() {
        let t0 = Instant::now();
        let mut a = AudioLevel::new(&params());
        // 100 ms of speech < 160 ms min active duration
        for i in 0..20 {
            let lvl = if i < 5 { 10 } else { 90 };
            a.observe(lvl, 20, t0 + Duration::from_millis(20 * i));
        }
        assert_eq!(a.level(t0 + Duration::from_millis(400)), (0.0, false));
    }

    #[test]
    fn rtp_window_matches_go_across_wrap_reorder_and_stale_speech() {
        let mut a = AudioLevel::new(&AudioLevelParams {
            update_interval: Duration::from_millis(5),
            smooth_intervals: 0,
            ..params()
        });
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        // Go ObserveWithRTPTimestamp at 48 kHz. Each 120-tick delta
        // contributes 2 ms. Only the equal timestamp can raise the peak.
        let base = 0xffff_fff0u32;
        for (i, (offset, level, expected)) in [
            (0, 30, 0.0),
            (120, 30, 0.0),
            (240, 30, 0.0),
            (240, 10, 0.0),
            (239, 0, 0.0),
            (288, 30, 0.31622776),
            (72288, 30, 9.486833),
        ]
        .into_iter()
        .enumerate()
        {
            let now = at(i as u64);
            a.observe_rtp(level, base.wrapping_add(offset), 48000, now);
            let (actual, active) = a.level(now);
            assert!(
                (actual - expected).abs() < 1e-6,
                "offset {offset}: {actual}"
            );
            assert_eq!(active, expected > 0.0);
        }
        a.observe(0, 3, at(7));
        assert_eq!(a.level(at(17)), (0.0, false));
        a.observe(90, 2, at(18));
        assert_eq!(a.level(at(18)), (0.0, false));
    }

    #[test]
    fn stale_level_resets() {
        let t0 = Instant::now();
        let mut a = AudioLevel::new(&params());
        for i in 0..20 {
            a.observe(10, 20, t0 + Duration::from_millis(20 * i));
        }
        assert!(a.level(t0 + Duration::from_millis(400)).1);
        assert_eq!(a.level(t0 + Duration::from_millis(1300)), (0.0, false));
    }
}
