//! Actual downlink receiver-report RTT, separate from TWCC and ICE estimates.
use crate::{
    media::Mid,
    rtp_::{ReceptionReport, Ssrc},
    util::SystemTimeExt,
};
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Instant, SystemTime},
};

/// One changed RTT from an authenticated report for a real sender.
#[derive(Clone, Copy, Debug)]
pub struct ReceiverReportRtt {
    /// Native sender lifetime; changes on SSRC reset or logical rebinding.
    pub source_id: u64,
    /// Strictly increasing report observation sequence within this lifetime.
    pub sequence: u64,
    /// Actual RTCP datagram receipt time, never a periodic stats sampling time.
    pub received_at: Instant,
    /// Negotiated media section of the sender.
    pub mid: Mid,
    /// Primary sender SSRC; repair reports cannot update participant RTT.
    pub ssrc: u32,
    /// Fixed Go GetRttMs result, rounded upwards, without the NACK 70ms fallback.
    pub rtt_ms: u32,
}
/// Fraction loss from an actual authenticated RR block for a live primary
/// sender. Unlike RTT, this is observed even when RTT is unchanged/no LSR.
#[derive(Clone, Copy, Debug)]
pub struct ReceiverReportLoss {
    /// Current native sender lifetime, fenced by the application on rebind.
    pub source_id: u64,
    /// Authenticated RTCP datagram receipt timestamp.
    pub received_at: Instant,
    /// Current negotiated native sender MID.
    pub mid: Mid,
    /// Primary sender SSRC (never an RTX report).
    pub ssrc: u32,
    /// Actual eight-bit fraction loss from this report.
    pub fraction_lost: u8,
}
// Both missing and late media are discounted from downstream loss. A
// padding packet filling a gap replaces that discount with padding instead.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Slot {
    Missing,
    Late,
    Media,
    Padding,
}

static NEXT_SOURCE: AtomicU64 = AtomicU64::new(1);

/// Source IDs allocated after this point cannot own already received feedback.
pub(crate) fn next_source_id() -> u64 {
    NEXT_SOURCE.load(Ordering::Relaxed)
}

#[derive(Debug)]
pub(crate) struct Tracker {
    pub source_id: u64,
    first: Option<u64>,
    highest: u64,
    last_reported: Option<u64>,
    history: std::collections::VecDeque<Slot>,
    feed_reported: u64,
    padding_reported: u64,
    pub quality_report: Option<(Instant, u32, u32, u64, u64)>,
    marker: Option<(u64, Instant)>,
    pub(crate) last_rtt_ms: u32,
    sequence: u64,
    pub pending: Option<ReceiverReportRtt>,
}
impl Default for Tracker {
    fn default() -> Self {
        Self {
            source_id: NEXT_SOURCE.fetch_add(1, Ordering::Relaxed),
            first: None,
            highest: 0,
            last_reported: None,
            history: Default::default(),
            feed_reported: 0,
            padding_reported: 0,
            quality_report: None,
            marker: None,
            last_rtt_ms: 0,
            sequence: 0,
            pending: None,
        }
    }
}
impl Tracker {
    pub(crate) fn primary_range(&self) -> Option<(u64, u64)> {
        self.first.map(|first| (first, self.highest))
    }

    pub(crate) fn has_primary(&self) -> bool {
        self.first.is_some()
    }

    /// A valid primary acknowledgement is sufficient even without an RTT sample.
    pub(crate) fn has_receiver_report(&self) -> bool {
        self.last_reported.is_some()
    }

    pub(crate) fn in_media_range(&self, seq: u64) -> bool {
        self.first.is_some_and(|first| seq >= first)
    }

    const HISTORY_LIMIT: usize = 8192;

    pub fn primary(&mut self, seq: u64) {
        if self.first.is_none() {
            self.first = Some(seq);
            self.highest = seq;
            self.history.push_back(Slot::Media);
        } else if !self.in_media_range(seq) {
            // RTPStatsSender moves the start back for late media only. Never
            // reopen slots already consumed by a receiver report.
            self.first = Some(seq);
            if self.last_reported.is_none() {
                let span = (self.highest - seq).min((Self::HISTORY_LIMIT - 1) as u64) as usize + 1;
                while self.history.len() < span {
                    self.history.push_front(Slot::Missing);
                }
                self.record(seq, Slot::Media);
            }
        } else {
            self.record(seq, Slot::Media);
        }
    }

    pub fn padding(&mut self, seq: u64) {
        if self.first.is_some() {
            self.record(seq, Slot::Padding);
        }
    }

    fn record(&mut self, seq: u64, kind: Slot) {
        // Go DownTrack keeps 8192 primary sequence metadata slots. Older
        // unreported slots have unknown metadata and cannot imply loss.
        if seq > self.highest {
            let advance = (seq - self.highest).min(Self::HISTORY_LIMIT as u64) as usize;
            let discard = (self.history.len() + advance).saturating_sub(Self::HISTORY_LIMIT);
            self.history.drain(..discard);
            self.history.resize(self.history.len() + advance - 1, Slot::Missing);
            self.history.push_back(kind);
            self.highest = seq;
        } else if self.highest - seq < self.history.len() as u64 {
            let index = self.history.len() - 1 - (self.highest - seq) as usize;
            if self.history[index] == Slot::Missing {
                self.history[index] = if kind == Slot::Padding { kind } else { Slot::Late };
            }
        }
    }

    pub fn sender_report(&mut self, ntp: SystemTime, now: Instant) {
        if self.first.is_some() {
            self.marker = Some((ntp.as_ntp_64(), now));
        }
    }
    pub fn report(&mut self, mid: Mid, ssrc: Ssrc, rr: ReceptionReport, now: Instant) {
        if rr.ssrc != ssrc {
            return;
        }
        let Some(first) = self.first else {
            return;
        };
        // RTPStatsSender.UpdateFromReceiverReport distrusts the receiver's
        // cycle count. Resolve the low word against the last sent packet,
        // except that a frozen acknowledgement stays in its original cycle.
        let low = rr.max_seq as u16;
        let reported = match self.last_reported {
            Some(previous) if previous as u16 == low => previous,
            _ => {
                let behind = (self.highest as u16).wrapping_sub(low);
                if behind >= 1 << 15 {
                    return;
                }
                let Some(seq) = self.highest.checked_sub(u64::from(behind)) else {
                    return;
                };
                seq
            }
        };
        if reported < first || self.last_reported.is_some_and(|last| reported < last) {
            return;
        }
        // Even a block without a usable sender-report timestamp establishes
        // the sequence floor for subsequent out-of-order reports.
        self.last_reported = Some(reported);
        let count = self.history.len().saturating_sub((self.highest - reported) as usize);
        for slot in self.history.drain(..count) {
            match slot {
                Slot::Missing | Slot::Late => self.feed_reported += 1,
                Slot::Padding => self.padding_reported += 1,
                Slot::Media => {}
            }
        }
        // Go seeds the receiver snapshot at the first media sequence minus
        // one. Export the inclusive span so the first RR can report loss even
        // when the sender started near a sequence rollover.
        let covered = (reported - first).wrapping_add(1) as u32;
        self.quality_report = Some((now, covered, rr.packets_lost, self.padding_reported, self.feed_reported));
        let Some((ntp, sent_at)) = self.marker else {
            return;
        };
        let Some(rtt_ms) = matched_rtt_ms(ntp, sent_at, rr.last_sr_time, rr.last_sr_delay, now)
        else {
            return;
        };
        if rtt_ms == self.last_rtt_ms {
            return;
        }
        self.last_rtt_ms = rtt_ms;
        // Zero resets the sender's layer retry interval. The subscriber
        // filters it only after updating the per-track estimate.
        self.sequence = self.sequence.checked_add(1).expect("RR sequence exhausted");
        self.pending = Some(ReceiverReportRtt {
            source_id: self.source_id,
            sequence: self.sequence,
            received_at: now,
            mid,
            ssrc: *ssrc,
            rtt_ms,
        });
    }
}
// Original mediatransportutil.GetRttMs uses the most recent actual SR NTP and
// its monotonic emission marker. DLSR=0 is valid; LSR=0/mismatched/stale and
// anachronous (>2^31 tick subtraction) reports are rejected.
fn matched_rtt_ms(ntp: u64, sent_at: Instant, lsr: u32, dlsr: u32, now: Instant) -> Option<u32> {
    if lsr == 0 || lsr != (ntp >> 16) as u32 {
        return None;
    }
    let elapsed = now.checked_duration_since(sent_at)?;
    // Match mediatransportutil's rounded conversions in both directions.
    // Dropping one compact NTP tick can move RTT below the 20 ms FEC gate.
    let at = SystemTime::from_ntp_64(ntp).checked_add(elapsed)?;
    let current = (at.as_ntp_64() >> 16) as u32;
    let diff = current.wrapping_sub(lsr).wrapping_sub(dlsr);
    (diff <= 1 << 31).then(|| ((u64::from(diff) * 1000).div_ceil(65536)) as u32)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn receiver_report_counts_missing_and_late_media_once_across_wrap() {
        let now = Instant::now();
        let mut tracker = Tracker::default();
        tracker.primary(65534);
        tracker.primary(65538);
        tracker.primary(65536);
        tracker.primary(65536);
        tracker.padding(65537);
        let rr = ReceptionReport {
            ssrc: 42.into(), fraction_lost: 0, packets_lost: 3, max_seq: 0,
            jitter: 0, last_sr_time: 0, last_sr_delay: 0,
        };
        tracker.report(Mid::from("v"), rr.ssrc, rr, now);
        assert_eq!(tracker.quality_report, Some((now, 3, 3, 0, 2)));
        tracker.primary(65535);
        tracker.report(Mid::from("v"), rr.ssrc, ReceptionReport { max_seq: 2, ..rr }, now);
        assert_eq!(tracker.quality_report, Some((now, 5, 3, 1, 2)));
    }

    #[test]
    fn late_primary_extends_receiver_range_across_wrap_but_padding_does_not() {
        let now = Instant::now();
        let mut tracker = Tracker::default();
        tracker.primary(65536);
        let rr = ReceptionReport {
            ssrc: 42.into(), fraction_lost: 0, packets_lost: 0, max_seq: 65535,
            jitter: 0, last_sr_time: 0, last_sr_delay: 0,
        };
        tracker.padding(65535);
        tracker.report(Mid::from("v"), rr.ssrc, rr, now);
        assert_eq!(tracker.last_reported, None);
        tracker.primary(65535);
        tracker.report(Mid::from("v"), rr.ssrc, rr, now);
        assert_eq!(tracker.last_reported, Some(65535));
        assert_eq!(tracker.highest, 65536);
        assert_eq!(tracker.history.len(), 1);
        tracker.primary(65532);
        tracker.report(Mid::from("v"), rr.ssrc, rr, now);
        assert_eq!(tracker.history.len(), 1);
        assert_eq!(tracker.last_reported, Some(65535));
    }

    #[test]
    fn padding_only_advances_an_established_sender() {
        let mut tracker = Tracker::default();
        tracker.padding(9);
        assert_eq!(tracker.first, None);
        tracker.primary(10);
        tracker.padding(12);
        tracker.padding(11);
        assert_eq!((tracker.first, tracker.highest), (Some(10), 12));
    }

    #[test]
    fn sender_cycles_and_stale_reports_follow_rtp_stats_sender() {
        let start = Instant::now();
        let mut tracker = Tracker::default();
        tracker.primary(1169);
        tracker.primary(3168);
        tracker.marker = Some((1 << 32, start));
        let report = |tracker: &mut Tracker, max_seq: u32, lsr: u32, elapsed: u64| {
            let rr = ReceptionReport {
                ssrc: 42.into(),
                fraction_lost: 0,
                packets_lost: 0,
                max_seq,
                jitter: 0,
                last_sr_time: lsr,
                last_sr_delay: 0,
            };
            tracker.report(
                Mid::from("v"),
                rr.ssrc,
                rr,
                start + std::time::Duration::from_millis(elapsed),
            );
            tracker.pending.take().map(|sample| sample.rtt_ms)
        };
        let lsr = 1 << 16;
        assert_eq!(report(&mut tracker, 0xffff_0000 | 3000, lsr, 125), Some(125));
        assert_eq!(report(&mut tracker, 2900, lsr, 250), None);
        assert_eq!(report(&mut tracker, 3171, lsr, 250), None);
        // An RR without timing still advances the acknowledged sequence.
        assert_eq!(report(&mut tracker, 3158, 0, 250), None);
        assert_eq!(report(&mut tracker, 3100, lsr, 250), None);
        tracker.primary(73168);
        // A frozen low word cannot migrate to the next cycle and block 3100.
        assert_eq!(report(&mut tracker, 3158, lsr, 375), Some(375));
        assert_eq!(report(&mut tracker, 3100, lsr, 500), Some(500));
        assert_eq!(report(&mut tracker, 3101, lsr, 625), Some(625));
        tracker.marker = Some((2 << 32, start + std::time::Duration::from_secs(1)));
        assert_eq!(report(&mut tracker, 3102, 2 << 16, 1000), Some(0));
        assert_eq!(report(&mut tracker, 3103, 2 << 16, 1000), None);
    }

    #[test]
    fn ntp_rounding_preserves_the_adaptive_fec_rtt_threshold() {
        let start = Instant::now();
        // mediatransportutil converts SR -> time.Time -> NTP before
        // subtracting LSR and DLSR. 1245 ticks round up to 19 ms, 1246 to 20.
        for (fraction, elapsed_ns, delay, expected) in [
            (4, 19_531_249, 34, 20), // SR fraction rounds up to 1 ns
            (0, 19_165_039, 10, 20), // conversion back to NTP rounds up
            (0, 19_165_038, 10, 19),
        ] {
            let marker = (65535u64 << 32) | fraction;
            let now = start + std::time::Duration::from_nanos(elapsed_ns);
            assert_eq!(
                matched_rtt_ms(marker, start, (marker >> 16) as u32, delay, now),
                Some(expected),
                "fraction={fraction}, elapsed={elapsed_ns}"
            );
        }
    }

    #[test]
    fn original_marker_wrap_zero_dlsr_and_round_up_use_no_native_rtt_fallback() {
        let start = Instant::now();
        // Deliberately cross the middle-NTP32 wrap at65536 seconds.
        let marker = (65535u64 << 32) | (3u64 << 30);
        let lsr = (marker >> 16) as u32;
        assert_eq!(
            matched_rtt_ms(
                marker,
                start,
                lsr,
                0,
                start + std::time::Duration::from_millis(500)
            ),
            Some(500)
        );
        assert_eq!(
            matched_rtt_ms(
                marker,
                start,
                lsr,
                8192,
                start + std::time::Duration::from_millis(250)
            ),
            Some(125)
        );
        assert_eq!(matched_rtt_ms(marker, start, lsr, 0, start), Some(0));
        assert_eq!(matched_rtt_ms(marker, start, 0, 0, start), None);
        assert_eq!(
            matched_rtt_ms(marker, start, lsr.wrapping_add(1), 0, start),
            None
        );
        assert_eq!(
            matched_rtt_ms(
                marker,
                start,
                lsr,
                u32::MAX / 2,
                start + std::time::Duration::from_millis(500)
            ),
            None
        );
    }
    #[test]
    #[ignore = "requires actual original RTPStatsSender/SR/RR observer rows"]
    fn original_go_sender_rr_consumer_rows_match_native_marker_clock_brackets() {
        let text = std::fs::read_to_string(
            std::env::var("GO_RPC_MEDIA_RTT_RESULTS").expect("original Go receipt"),
        )
        .unwrap();
        let rows = text
            .lines()
            .filter_map(|l| l.strip_prefix("SOURCE_RPC_RR "))
            .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            rows.len(),
            7,
            "all actual sender/SR/valid/invalid producer branches must execute"
        );
        let start = Instant::now();
        let mut names = std::collections::BTreeSet::new();
        for row in rows {
            let name = row["case"].as_str().unwrap();
            assert!(names.insert(name.to_owned()));
            let valid = name.starts_with("valid_");
            assert_eq!(row["changed"].as_bool().unwrap(), valid);
            let got = row["rtt_ms"].as_u64().unwrap() as u32;
            if !valid {
                assert_eq!(got, 0);
                continue;
            }
            let ntp = row["marker_ntp"].as_u64().unwrap();
            let lsr = row["lsr"].as_u64().unwrap() as u32;
            let dlsr = row["dlsr"].as_u64().unwrap() as u32;
            let before = std::time::Duration::from_nanos(row["before_ns"].as_u64().unwrap());
            let after = std::time::Duration::from_nanos(row["after_ns"].as_u64().unwrap());
            let minimum = matched_rtt_ms(ntp, start, lsr, dlsr, start + before).unwrap();
            let maximum = matched_rtt_ms(ntp, start, lsr, dlsr, start + after).unwrap();
            assert!(
                (minimum..=maximum).contains(&got),
                "actual Go method executes between its measured monotonic clock brackets: {name}: {got} not {minimum}..{maximum}"
            );
            assert!(got > 0);
        }
    }
}
