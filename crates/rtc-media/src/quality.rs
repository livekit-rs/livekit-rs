//! Connection quality scoring (sfu-media.md §6.2, connectionquality/scorer.go).
//!
//! Loss-only plus layer distance (upstream defaults: RTT/jitter/bitrate scoring off).
//! Inputs come from str0m's 1 s `MediaIngressStats` / `MediaEgressStats`: the
//! per-interval packet delta and the loss fraction carried by the RTCP receiver
//! reports (sent by us for ingress, received from the client for egress).

use std::time::{Duration, Instant};

use rtc_core::model::ConnectionQuality;

pub(crate) const QUALITY_WINDOW: Duration = Duration::from_secs(5);

const MAX_SCORE: f64 = 100.0;
const MIN_SCORE: f64 = 30.0;
const INCREASE_FACTOR: f64 = 0.4;
const DECREASE_FACTOR: f64 = 0.8;
const DISTANCE_WEIGHT: f64 = 35.0;
const LOST_SCORE: f64 = 20.0;
const POOR_SCORE: f64 = 40.0;

/// Packet-loss weight by codec (connectionstats.go:405-430).
fn loss_weight(mime: &str, fec: bool) -> f64 {
    let divisor = if fec { 1.5 } else { 1.0 };
    let m = mime.to_ascii_lowercase();
    if m == "audio/opus" {
        8.0 / divisor
    } else if m == "audio/red" {
        4.0 / divisor
    } else if m.starts_with("video/") {
        10.0
    } else {
        // Go leaves the loss weight at zero for G.711 and unrecognized audio.
        0.0
    }
}

/// Downlink scoring requires both outgoing primary media and fresh receiver
/// feedback. An idle sender must not inherit the uplink's stale RTCP rule.
#[derive(Default)]
pub(crate) struct SenderFeedback {
    streaming_since: Option<Instant>,
    last_report: Option<Instant>,
    sent: bool,
    local_range: Option<(u64, u64)>,
    previous_highest: Option<u64>,
    // Report time, cumulative sequence span, signed loss, padding and feed gaps.
    baseline: Option<(Instant, u32, u32, u64, u64)>,
    latest: Option<(Instant, u32, u32, u64, u64)>,
    repairs: u64,
    repair_loss: i64,
    repair_span: u64,
    repair_padding: u64,
}

impl SenderFeedback {
    pub(crate) fn observe_local_range(&mut self, range: Option<(u64, u64)>) {
        self.local_range = range;
    }

    pub(crate) fn observe(
        &mut self,
        packets: u64,
        report: Option<(Instant, u32, u32, u64, u64)>,
        (attempts, loss, span, padding): (u64, i64, u64, u64),
    ) {
        self.sent |= packets > 0;
        self.repairs += attempts;
        self.repair_loss += loss;
        self.repair_span += span;
        self.repair_padding += padding;
        let Some(sample @ (at, sequence, _, _, _)) = report else { return };
        if self.last_report.is_some_and(|last| at <= last)
            || self.latest.is_some_and(|(_, prev, _, _, _)| sequence.wrapping_sub(prev) > i32::MAX as u32)
        {
            return;
        }
        self.last_report = Some(at);
        self.latest = Some(sample);
    }

    pub(crate) fn update(&mut self, scorer: &mut Scorer, now: Instant) -> f64 {
        if !std::mem::take(&mut self.sent) {
            self.streaming_since = None;
            return scorer.score();
        }
        let started = *self.streaming_since.get_or_insert(now);
        // Go only takes a sender snapshot when media is flowing. The first
        // measured span starts at the first packet, not the first report.
        // DeltaInfoSender returns a local stream even without a receiver
        // report. Only snapshot while streaming and advance past invalid spans.
        let local_delta = self.local_range.is_some_and(|(first, highest)| {
            let span = self.previous_highest.replace(highest).map_or_else(
                || highest.saturating_sub(first).saturating_add(1),
                |previous| highest.saturating_sub(previous),
            );
            (1..=65536).contains(&span)
        });
        let previous = self.baseline.unwrap_or((started, 0, 0, 0, 0));
        self.baseline = self.latest;
        // A later poll can correct an earlier loss without new RTX attempts.
        let span = std::mem::take(&mut self.repair_span);
        let lost = std::mem::take(&mut self.repair_loss).max(0) as u64;
        let attempts = std::mem::take(&mut self.repairs);
        let padding = std::mem::take(&mut self.repair_padding);
        let (repairs, padding) = if span <= 65536 {
            (attempts.saturating_sub(lost.min(span)), padding)
        } else {
            (0, 0)
        };
        let marker = self.last_report.unwrap_or(started).max(started);
        // Go RTPStatsSender uses the receiver's sequence span, never the
        // traffic sent during the poll that happened to collect the report.
        let mut report_duration = Duration::ZERO;
        let (from, base, old_loss, old_pad, old_feed) = previous;
        if let Some((to, end, new_loss, new_pad, new_feed)) = self.latest
            && self.last_report.is_some_and(|at| at >= started)
            && let packets @ 1..=65536 = end.wrapping_sub(base)
        {
            // Late arrivals can reduce cumulative loss. Clamp once per scoring
            // window so they also cancel losses from earlier polls.
            let total = |loss: u32| ((loss << 8) as i32 >> 8).max(0) as u32;
            let lost = total(new_loss).saturating_sub(total(old_loss)).min(packets);
            let net = u64::from(lost)
                .saturating_sub(repairs)
                .saturating_sub(new_feed.saturating_sub(old_feed));
            report_duration = to.saturating_duration_since(from.max(started));
            // Go ReconcileRTPDeltaInfoWithRTX adds acknowledged probe padding
            // to the denominator while preserving the primary media rate.
            scorer.add_packet_counts(
                u64::from(packets) + padding,
                new_pad.saturating_sub(old_pad) + padding,
                net,
                now,
            );
        } else if !local_delta && now.saturating_duration_since(marker) > Duration::from_secs(30) {
            // Go updateScoreWithAggregate(nil) scores an empty window with
            // no sender-report timestamp, producing POOR rather than LOST.
            scorer.last_rtcp_at = None;
            scorer.add_sample(0, None, now);
        } else {
            return scorer.score();
        }
        scorer.update_window(now, Some(report_duration))
    }
}

pub(crate) struct Scorer {
    weight: f64,
    rates: Box<[u32; 250]>,
    readings: u64,
    mode: usize,
    mode_at: Option<Instant>,
    window_end: Option<Instant>,
    // Unlike the stats clock, this advances only on a measured window.
    last_update_at: Option<Instant>,
    score: f64,
    // current window
    packets: u64,
    padding: u64,
    lost: f64,
    // a stats event landed in the current window: without one there is no window to score
    sampled: bool,
    layer_distance_sum: f64,
    layer_duration: Duration,
    last_layer: Option<(Instant, f64)>,
    last_packet_at: Option<Instant>,
    last_rtcp_at: Option<Instant>,
    unmuted_at: Option<Instant>,
    muted: bool,
    layer_muted: bool,
    paused: bool,
}

impl Scorer {
    pub(crate) fn started(mime: &str, now: Instant) -> Self {
        Self {
            last_update_at: Some(now),
            ..Self::new(mime)
        }
    }

    pub(crate) fn new(mime: &str) -> Self {
        Self {
            weight: loss_weight(mime, true),
            rates: Box::new([0; 250]),
            readings: 0,
            mode: 0,
            mode_at: None,
            window_end: None,
            last_update_at: None,
            score: MAX_SCORE,
            packets: 0,
            padding: 0,
            lost: 0.0,
            sampled: false,
            layer_distance_sum: 0.0,
            layer_duration: Duration::ZERO,
            last_layer: None,
            last_packet_at: None,
            last_rtcp_at: None,
            unmuted_at: None,
            muted: false,
            layer_muted: false,
            paused: false,
        }
    }

    pub(crate) fn set_mime(&mut self, mime: &str) {
        self.set_codec(mime, true);
    }

    pub(crate) fn set_codec(&mut self, mime: &str, fec: bool) {
        self.weight = loss_weight(mime, fec);
    }

    /// One stats sample: `packets` new packets, `loss` fraction (0..=1) if a report
    /// was seen in that interval.
    pub(crate) fn add_sample(&mut self, packets: u64, loss: Option<f32>, now: Instant) {
        self.sampled = true;
        self.packets += packets;
        if packets > 0 {
            self.last_packet_at = Some(now);
        }
        if let Some(l) = loss {
            // Local reception loss can persist across polls without a new sender report.
            self.lost += l.clamp(0.0, 1.0) as f64 * packets as f64;
        }
    }

    pub(crate) fn add_packet_counts(&mut self, span: u64, padding: u64, lost: u64, now: Instant) {
        self.add_sample(span, None, now);
        self.lost += lost as f64;
        self.padding += padding.min(span);
    }

    pub(crate) fn mark_rtcp(&mut self, now: Instant) {
        self.last_rtcp_at = Some(self.last_rtcp_at.map_or(now, |last| last.max(now)));
    }

    // Like Go TimedAggregator, charge the previous grant until the transition.
    pub(crate) fn add_layer_distance(&mut self, distance: f64, now: Instant) {
        if let Some((at, previous)) = self.last_layer {
            let Some(elapsed) = now.checked_duration_since(at) else {
                return;
            };
            self.layer_distance_sum += previous * elapsed.as_secs_f64();
            self.layer_duration += elapsed;
        }
        self.last_layer = Some((now, distance.max(0.0)));
    }

    pub(crate) fn set_muted(&mut self, muted: bool, now: Instant) {
        if self.muted && !muted {
            self.unmuted_at = Some(now);
        }
        if muted && !self.muted && self.score > LOST_SCORE {
            // On mute the score jumps to max unless LOST.
            self.score = MAX_SCORE;
        }
        self.muted = muted;
    }

    // Go uses the shorter of the publisher and layer unmuted intervals.
    // Both clocks run to the same end, so retain the latest transition.
    pub(crate) fn set_layer_muted(&mut self, muted: bool, now: Instant) {
        if self.layer_muted && !muted {
            self.unmuted_at = Some(now);
        }
        if muted && !self.layer_muted {
            self.layer_distance_sum = 0.0;
            self.layer_duration = Duration::ZERO;
            self.last_layer = None;
            self.score = MAX_SCORE;
        }
        self.layer_muted = muted;
    }

    /// Bandwidth pause: POOR immediately (scorer.go:342-355).
    pub(crate) fn set_paused(&mut self, paused: bool) {
        if paused && !self.paused {
            self.layer_distance_sum = 0.0;
            self.layer_duration = Duration::ZERO;
            self.last_layer = None;
            self.score = MIN_SCORE;
        }
        self.paused = paused;
    }

    // Go getAdjustedPacketLossWeight: learn the usual active rate without
    // letting long DTX or static screen-share periods replace it.
    fn adjusted_weight(&mut self, packets: u64, duration: Duration, now: Instant) -> f64 {
        if duration.is_zero() {
            return self.weight;
        }
        let pps = packets as f64 / duration.as_secs_f64();
        let overflow = self.rates.len() - 1;
        let bin = ((pps / 2.0).round() as usize).min(overflow);
        self.rates[bin] += 1;
        self.readings += 1;
        if self.readings > 10
            && self
                .mode_at
                .is_none_or(|at| now.saturating_duration_since(at) > Duration::from_secs(120))
        {
            let mut best = 0;
            for (index, count) in self.rates.iter_mut().enumerate() {
                if index >= 5 && *count > best {
                    best = *count;
                    self.mode = index;
                }
                *count >>= 1;
            }
            self.mode_at = Some(now);
        }
        if self.mode == 0 || self.mode == overflow {
            return self.weight;
        }
        self.weight * (pps / (self.mode as f64 * 2.0)).min(1.0).sqrt()
    }

    /// Close the window and update the score.
    pub(crate) fn update(&mut self, now: Instant) -> f64 {
        self.update_window(now, None)
    }

    fn update_window(&mut self, now: Instant, report_duration: Option<Duration>) -> f64 {
        // No stats event for this window means the transport has no stream to measure, which is not
        // a measurement of silence: fixed Go returns the current score untouched when the delta
        // provider has no streams (connectionstats.go:290-294), and str0m emits nothing for a stream
        // that has never carried a byte. A track whose RTP never arrives must not read as LOST.
        let duration = self
            .window_end
            .replace(now)
            .map_or(QUALITY_WINDOW, |at| now.saturating_duration_since(at));
        if !self.sampled {
            return self.score;
        }
        let packets = std::mem::take(&mut self.packets);
        let lost = std::mem::take(&mut self.lost);
        // Padding belongs in the loss denominator but not the active media rate.
        let media = packets.saturating_sub(std::mem::take(&mut self.padding));
        // Carry the current grant across windows, even without a new allocation.
        if let Some((_, distance)) = self.last_layer {
            self.add_layer_distance(distance, now);
        }
        let dist_sum = std::mem::take(&mut self.layer_distance_sum);
        let seconds = std::mem::take(&mut self.layer_duration).as_secs_f64();
        self.sampled = false;
        // Empty stats polls do not call the Go scorer. Measure grace since
        // the last real score update, independently of the RTCP delta span.
        let elapsed = self
            .last_update_at
            .replace(now)
            .map_or(duration, |last| now.saturating_duration_since(last));
        if self.muted
            || self.layer_muted
            || self.paused
            || self
                .unmuted_at
                .is_some_and(|at| now.saturating_duration_since(at) <= elapsed / 2)
        {
            return self.score;
        }
        let weight = self.adjusted_weight(media, report_duration.unwrap_or(duration), now);
        if packets == 0 {
            // scorer.go:417-424: LOST needs a report that went stale, so the absence of any RTCP
            // sighting is the dry case.
            let rtcp_stale = self
                .last_rtcp_at
                .is_some_and(|t| now.saturating_duration_since(t) > duration);
            self.score = if rtcp_stale { LOST_SCORE } else { POOR_SCORE };
            return self.score;
        }
        let loss_pct = lost * 100.0 / packets as f64;
        let packet_score = (MAX_SCORE - loss_pct * weight).max(0.0);
        let layer_score = if seconds > 0.0 {
            (MAX_SCORE - (dist_sum / seconds) * DISTANCE_WEIGHT).clamp(0.0, MAX_SCORE)
        } else {
            MAX_SCORE
        };
        let raw = packet_score.min(layer_score);
        // Recovery from a dry or stale window also uses the previous score.
        let factor = if raw > self.score {
            INCREASE_FACTOR
        } else {
            DECREASE_FACTOR
        };
        self.score = (factor * raw + (1.0 - factor) * self.score).max(MIN_SCORE);
        self.score
    }

    pub(crate) fn score(&self) -> f64 {
        self.score
    }
}

/// `>80 EXCELLENT, >40 GOOD, >20 POOR, else LOST`.
pub(crate) fn quality_of(score: f64) -> ConnectionQuality {
    if score > 80.0 {
        ConnectionQuality::Excellent
    } else if score > 40.0 {
        ConnectionQuality::Good
    } else if score > 20.0 {
        ConnectionQuality::Poor
    } else {
        ConnectionQuality::Lost
    }
}

/// MOS: `1 + 0.035 s + 7e-6 s (s-60)(100-s)`, clamped to [1, 4.5].
pub(crate) fn mos(score: f64) -> f32 {
    let s = score.clamp(0.0, 100.0);
    let m = 1.0 + 0.035 * s + 0.000007 * s * (s - 60.0) * (100.0 - s);
    m.clamp(1.0, 4.5) as f32
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sender_feedback_discounts_only_new_feed_gaps() {
        let start = Instant::now();
        for (padding, feed, expected) in [(0, 0, 60.0), (0, 1, 68.0), (1, 0, 60.0)] {
            let mut scorer = Scorer::started("video/VP8", start);
            let mut feedback = SenderFeedback::default();
            feedback.observe(100, Some((start, 100, 0, 0, 2)), (0, 0, 0, 0));
            feedback.update(&mut scorer, start);
            let end = start + QUALITY_WINDOW;
            feedback.observe(99, Some((end, 200, 5, padding, 2 + feed)), (0, 0, 0, 0));
            let score = feedback.update(&mut scorer, end);
            assert!((score - expected).abs() < 0.001, "{score}");
        }
    }

    #[test]
    fn sender_feedback_includes_rtx_padding_without_crediting_it_as_repair() {
        let start = Instant::now();
        let end = start + QUALITY_WINDOW;
        for (padding, expected) in [(0, 60.0), (25, 68.0), (100, 80.0)] {
            let mut scorer = Scorer::started("video/VP8", start);
            let mut feedback = SenderFeedback::default();
            feedback.observe(50, None, (0, 0, 0, 0));
            feedback.update(&mut scorer, start);
            feedback.observe(50, Some((end, 100, 6, 0, 0)), (2, 1, 2 + padding, padding));
            let score = feedback.update(&mut scorer, end);
            assert!((score - expected).abs() < 0.001, "{score}");
        }
    }

    #[test]
    fn sender_feedback_applies_late_rtx_corrections_across_polls() {
        let start = Instant::now();
        let mut scorer = Scorer::started("video/VP8", start);
        let mut feedback = SenderFeedback::default();
        feedback.observe(50, Some((start, 50, 0xff_ffff, 0, 0)), (0, 0, 0, 0));
        feedback.update(&mut scorer, start);
        feedback.observe(50, None, (4, 2, 4, 0));
        let end = start + QUALITY_WINDOW;
        feedback.observe(50, Some((end, 150, 5, 0, 0)), (0, -2, 0, 0));
        // Five losses minus four repairs leaves 1% loss.
        let score = feedback.update(&mut scorer, end);
        assert!((score - 92.0).abs() < 0.001, "{score}");
    }

    #[test]
    fn sender_feedback_first_report_after_streaming_counts_initial_loss() {
        let start = Instant::now();
        let mut scorer = Scorer::started("video/VP8", start);
        let mut feedback = SenderFeedback::default();
        feedback.observe(500, None, (0, 0, 0, 0));
        feedback.update(&mut scorer, start);
        let end = start + QUALITY_WINDOW;
        feedback.observe(500, Some((end, 1000, 45, 0, 0)), (0, 0, 0, 0));
        let score = feedback.update(&mut scorer, end);
        assert!((score - 64.0).abs() < 0.001, "{score}");
    }

    #[test]
    fn sender_feedback_uses_covered_padding_and_report_time() {
        let start = Instant::now();
        let mut scorer = Scorer::started("video/VP8", start);
        let mut feedback = SenderFeedback::default();
        let at = |s| start + Duration::from_secs(s);
        for i in 0..=11 {
            let now = at(i * 5);
            feedback.observe(500, Some((now, (i * 500) as u32, 0, 0, 0)), (0, 0, 0, 0));
            feedback.update(&mut scorer, now);
        }
        // Ten seconds between reports, even though the polling clock ticks twice.
        feedback.observe(5, None, (0, 0, 0, 0));
        feedback.update(&mut scorer, at(60));
        feedback.observe(25, Some((at(65), 6000, 10, 460, 0)), (0, 0, 0, 0));
        let score = feedback.update(&mut scorer, at(65));
        assert!((score - 96.8).abs() < 0.001, "{score}");
    }

    #[test]
    fn sender_feedback_uses_the_reported_sequence_span() {
        let start = Instant::now();
        for (lost, repairs, expected) in [(45, 0, 64.0), (0, 0, 100.0), (45, 5, 68.0)] {
            let mut scorer = Scorer::started("video/VP8", start);
            let mut feedback = SenderFeedback::default();
            let base = u32::MAX - 500;
            feedback.observe(100, Some((start, base, 0, 0, 0)), (0, 0, 0, 0));
            feedback.update(&mut scorer, start);
            // Receiver spans 900 then 100, local sends 10 then 990.
            let at = |s| start + Duration::from_secs(s);
            feedback.observe(10, Some((at(2), base.wrapping_add(900), 45, 0, 0)), (0, 0, 0, 0));
            feedback.observe(990, None, (repairs, 0, repairs, 0));
            feedback.observe(0, Some((at(4), base.wrapping_add(1000), lost, 0, 0)), (0, 0, 0, 0));
            let score = feedback.update(&mut scorer, start + QUALITY_WINDOW);
            assert!((score - expected).abs() < 0.001, "{score}");
        }
    }

    #[test]
    fn sender_feedback_distinguishes_idle_from_unreported_media() {
        let start = Instant::now();
        let mut scorer = Scorer::started("video/VP8", start);
        let mut feedback = SenderFeedback::default();
        let mut sent = 0;
        let mut tick = |seconds, packets, sequence, report: Option<u64>| {
            sent += packets;
            feedback.observe_local_range((sent > 0).then_some((1, sent)));
            let at = start + Duration::from_secs(seconds);
            let rr = report.map(|s| (start + Duration::from_secs(s), sequence, 0, 0, 0));
            feedback.observe(packets, rr, (0, 0, 0, 0));
            feedback.update(&mut scorer, at)
        };
        assert_eq!(tick(5, 0, 0, None), MAX_SCORE);
        assert_eq!(tick(10, 50, 0, None), MAX_SCORE);
        assert_eq!(tick(40, 50, 0, None), MAX_SCORE);
        assert_eq!(tick(45, 50, 0, None), MAX_SCORE);
        assert_eq!(tick(50, 0, 0, None), MAX_SCORE);
        assert_eq!(tick(55, 50, 100, Some(54)), MAX_SCORE);
        let recovered = tick(60, 50, 150, Some(59));
        assert_eq!(recovered, MAX_SCORE);
        assert_eq!(tick(65, 50, 150, Some(64)), recovered);
        assert_eq!(tick(94, 50, 150, Some(64)), recovered);
        assert_eq!(tick(95, 50, 150, Some(64)), recovered);
        // No usable local or remote delta. Only now does the timeout apply.
        assert_eq!(tick(100, 65536, 150, None), recovered);
        assert_eq!(tick(105, 65537, 150, None), POOR_SCORE);
    }

    #[test]
    fn thresholds_and_mos() {
        assert_eq!(quality_of(100.0), ConnectionQuality::Excellent);
        assert_eq!(quality_of(80.0), ConnectionQuality::Good);
        assert_eq!(quality_of(40.0), ConnectionQuality::Poor);
        assert_eq!(quality_of(20.0), ConnectionQuality::Lost);
        assert_eq!(mos(100.0), 4.5);
        assert!((mos(0.0) - 1.0).abs() < 1e-6);
        assert!(mos(80.0) > 3.5 && mos(80.0) < 4.5);
    }

    #[test]
    fn loss_lowers_score_fast_and_recovers_slowly() {
        let t0 = Instant::now();
        let mut s = Scorer::new("video/VP8");
        // 5 % loss → packet score 50
        s.add_sample(1000, Some(0.05), t0);
        let v = s.update(t0);
        assert!((v - (0.8 * 50.0 + 0.2 * 100.0)).abs() < 1e-6, "{v}");
        s.add_sample(1000, Some(0.0), t0);
        let w = s.update(t0);
        assert!((w - (0.4 * 100.0 + 0.6 * v)).abs() < 1e-6, "{w}");
    }

    #[test]
    fn static_share_loss_uses_active_rate_even_after_long_silence() {
        let mut s = Scorer::new("video/VP8");
        let t = Instant::now();
        for i in 0..11 {
            let now = t + i * QUALITY_WINDOW;
            s.add_sample(200, Some(0.0), now);
            s.update(now);
        }
        // 10 pps vs 40 pps halves the penalty for 5% loss.
        let now = t + 11 * QUALITY_WINDOW;
        s.add_sample(50, Some(0.05), now);
        assert!((s.update(now) - 80.0).abs() < 0.001);
        for i in 12..120 {
            let now = t + i * QUALITY_WINDOW;
            s.add_sample(0, None, now);
            s.update(now);
        }
        assert_eq!(
            s.adjusted_weight(50, QUALITY_WINDOW, t + 120 * QUALITY_WINDOW),
            5.0
        );
    }

    #[test]
    fn g711_loss_weight_follows_codec_changes() {
        let now = Instant::now();
        let mut s = Scorer::new("audio/PCMU");
        for mime in ["audio/PCMU", "audio/PCMA"] {
            s.set_mime(mime);
            s.add_sample(100, Some(0.125), now);
            assert_eq!(s.update(now), MAX_SCORE);
        }
        s.set_mime("audio/opus");
        s.add_sample(100, Some(0.125), now);
        assert!(s.update(now) < MAX_SCORE);
    }

    #[test]
    fn floor_and_no_packets() {
        let t0 = Instant::now();
        let mut s = Scorer::new("audio/opus");
        s.add_sample(100, Some(1.0), t0);
        assert_eq!(s.update(t0), MIN_SCORE);
        // A window that reports no packets but was measured: dry, so POOR (scorer.go:417-424).
        s.add_sample(0, None, t0 + Duration::from_secs(5));
        assert_eq!(s.update(t0 + Duration::from_secs(5)), POOR_SCORE);
        // and LOST needs an RTCP sighting that went stale, not merely the absence of packets.
        s.mark_rtcp(t0 + Duration::from_secs(10));
        s.add_sample(0, None, t0 + Duration::from_secs(16));
        // Six seconds since RTCP is still inside this eleven-second window.
        assert_eq!(s.update(t0 + Duration::from_secs(16)), POOR_SCORE);
        let end = t0 + Duration::from_secs(19);
        s.mark_rtcp(end);
        s.add_sample(0, None, end);
        assert_eq!(s.update(end), POOR_SCORE);
        let boundary = end + Duration::from_secs(3);
        s.add_sample(0, None, boundary);
        assert_eq!(s.update(boundary), POOR_SCORE);
        let stale = boundary + Duration::from_secs(1);
        s.add_sample(0, None, stale);
        assert_eq!(s.update(stale), LOST_SCORE);
        assert_eq!(quality_of(s.score()), ConnectionQuality::Lost);
    }

    #[test]
    fn an_unmeasured_window_leaves_the_score_alone() {
        // Fixed Go scores a window only when the transport produced stream stats for it:
        // `updateScoreAt` returns the current score when `GetDeltaStats()` is empty
        // (connectionstats.go:290-294), and str0m emits no stats at all for a stream that has never
        // carried a byte (`StreamRxStats::fill`, `StreamTxStats::fill`: `if self.bytes == 0 { return }`).
        // A published video track whose RTP never arrives is exactly that stream, so it must keep
        // EXCELLENT. Scoring it LOST makes the official SDK fire `lostQualityTimeout` ten seconds
        // later and do a full reconnect, which republishes every local track under a new participant
        // sid - and a re-publish is a fresh auto-egress launch for both kinds (SPEC-0077 #368 C368-l).
        let t0 = Instant::now();
        let mut s = Scorer::new("video/VP8");
        for i in 1..4 {
            assert_eq!(s.update(t0 + i * QUALITY_WINDOW), MAX_SCORE);
        }
        assert_eq!(quality_of(s.score()), ConnectionQuality::Excellent);
    }

    #[test]
    fn a_stream_that_started_measuring_still_decays() {
        // The other half of the rule: once stats arrive, a silent window moves the score again, so a
        // publisher that really does stop sending is still reported.
        let t0 = Instant::now();
        let mut s = Scorer::new("video/VP8");
        s.add_sample(500, Some(0.0), t0);
        assert_eq!(s.update(t0), MAX_SCORE);
        s.add_sample(0, None, t0 + QUALITY_WINDOW);
        assert_eq!(s.update(t0 + QUALITY_WINDOW), POOR_SCORE);
    }

    #[test]
    fn unmute_requires_more_than_half_a_window() {
        let t = Instant::now();
        for (ms, skipped) in [(2500, true), (2499, false)] {
            let mut s = Scorer::new("video/VP8");
            s.set_muted(true, t);
            s.set_muted(false, t + Duration::from_millis(ms));
            s.add_sample(0, None, t + QUALITY_WINDOW);
            assert_eq!(s.update(t + QUALITY_WINDOW) == MAX_SCORE, skipped);
            s.add_sample(0, None, t + 2 * QUALITY_WINDOW);
            assert_eq!(s.update(t + 2 * QUALITY_WINDOW), POOR_SCORE);
        }
    }

    #[test]
    fn layer_resume_skips_unmeasured_polls_when_computing_grace() {
        let start = Instant::now();
        let mut s = Scorer::started("video/VP8", start);
        s.mark_rtcp(start);
        s.set_layer_muted(true, start);
        s.update(start + QUALITY_WINDOW);
        s.set_layer_muted(false, start + Duration::from_secs(6));
        let end = start + 2 * QUALITY_WINDOW;
        s.add_sample(0, None, end);
        assert_eq!(s.update(end), MAX_SCORE);
        s.add_sample(0, None, end + QUALITY_WINDOW);
        assert_eq!(s.update(end + QUALITY_WINDOW), LOST_SCORE);
    }

    #[test]
    fn pause_discards_previous_layer_deficit() {
        let mut s = Scorer::new("video/VP8");
        let t = Instant::now();
        s.add_layer_distance(3.0, t - QUALITY_WINDOW);
        s.set_paused(true);
        s.set_paused(false);
        s.add_sample(100, Some(0.0), t);
        assert_eq!(
            s.update(t),
            MIN_SCORE + INCREASE_FACTOR * (MAX_SCORE - MIN_SCORE)
        );
    }

    #[test]
    fn mute_skips_updates() {
        let t0 = Instant::now();
        let mut s = Scorer::new("audio/opus");
        s.add_sample(100, Some(0.5), t0);
        s.update(t0);
        s.set_muted(true, t0);
        assert_eq!(s.update(t0 + QUALITY_WINDOW), MAX_SCORE);
    }

    #[test]
    fn layer_distance_weights_temporal_deficits_by_duration() {
        let mut s = Scorer::new("video/VP8");
        let t = Instant::now();
        s.add_layer_distance(0.5, t);
        s.add_layer_distance(0.5, t + Duration::from_secs(1));
        s.add_layer_distance(-1.0, t + Duration::from_secs(4));
        s.add_sample(500, None, t + QUALITY_WINDOW);
        // Four seconds half a layer down, one second overshooting.
        assert!((s.update(t + QUALITY_WINDOW) - 88.8).abs() < 1e-6);
        s.add_sample(500, None, t + 2 * QUALITY_WINDOW);
        assert!((s.update(t + 2 * QUALITY_WINDOW) - 93.28).abs() < 1e-6);
    }

    #[test]
    fn layer_distance_costs_a_level() {
        let t0 = Instant::now();
        let mut s = Scorer::new("video/VP8");
        s.add_sample(500, Some(0.0), t0);
        s.add_layer_distance(1.0, t0 - QUALITY_WINDOW);
        let v = s.update(t0);
        assert!((v - (0.8 * 65.0 + 0.2 * 100.0)).abs() < 1e-6, "{v}");
        s.add_sample(500, Some(0.0), t0 + QUALITY_WINDOW);
        assert!((s.update(t0 + QUALITY_WINDOW) - 66.4).abs() < 1e-6);
    }

    #[test]
    fn ingress_quality_local_loss_does_not_refresh_sender_reports() {
        let start = Instant::now();
        let end = start + QUALITY_WINDOW;
        for (reported, expected) in [(false, POOR_SCORE), (true, LOST_SCORE)] {
            let mut s = Scorer::started("video/VP8", start);
            if reported {
                s.mark_rtcp(start);
            }
            s.add_sample(100, Some(0.0), start);
            s.update(end);
            s.add_sample(0, Some(0.0), end + QUALITY_WINDOW);
            assert_eq!(s.update(end + QUALITY_WINDOW), expected);
        }
    }
}
