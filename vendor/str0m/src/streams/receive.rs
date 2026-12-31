use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::config_mod::RtcpReportIntervals;
use crate::media::KeyframeRequestKind;
use crate::packet::MAX_RED_RECOVERY_DEPTH;
use crate::rtp_::MidRid;
use crate::rtp_::{Bitrate, DlrrItem, ExtendedReport, extend_u32};
use crate::rtp_::{Fir, FirEntry, Frequency, MediaTime, Remb};
use crate::rtp_::{Mid, Pli, Pt, ReceiverReport};
use crate::rtp_::{ReportBlock, ReportList, Rid, Rrtr, Rtcp};
use crate::rtp_::{RtcpFb, RtpHeader, SenderInfo, SeqNo};
use crate::rtp_::{SdesType, Ssrc};
use crate::stats::{MediaIngressStats, RemoteEgressStats, StatsSnapshot};
use crate::util::{InstantExt, SystemTimeExt};
use crate::util::{already_happened, calculate_rtt};

use super::RtpPacket;
use super::StreamPaused;
use super::register::ReceiverRegister;

/// How many recent packets to remember for placing RED redundant blocks. Must cover the
/// recovery depth plus some reordering slack.
const RED_RECENT_PACKETS: usize = 32;

/// Incoming encoded stream.
///
/// A stream is a primary SSRC + optional RTX SSRC.
///
/// This is RTP level API. For frame level API see [`Rtc::writer`][crate::Rtc::writer].
#[derive(Debug)]
pub struct StreamRx {
    history: SourceHistory,
    /// Unique idenfier of the remote stream.
    ///
    /// If the remote changes the SSRC, we will create a new stream, not change this id.
    ssrc: Ssrc,
    pub(crate) receive_traffic: crate::receive_traffic::Tracker,
    admitted_timestamp: Option<u64>,
    // Last authenticated primary packet of the previous publication, in
    // transport sequence space (independent of the new media register).
    retired_primary_through: Option<SeqNo>,
    // A former repair SSRC can still have a transport mapping after the
    // publisher buffer it repaired has closed.
    retired_repair: Option<Ssrc>,

    /// Identifier of a resend (RTX) stream. This can be set later, once we discover it.
    rtx: Option<Ssrc>,

    /// Previous main SSRC. This is to ensure we never go "backwards" in terms
    /// of changing SSRC (for FF).
    previous_ssrc: Option<Ssrc>,

    /// The Media mid/rid this stream belongs to.
    midrid: MidRid,

    /// Incoming CNAME in Sdes reports.
    cname: Option<String>,

    /// Whether we explicitly want to supress NACK sending. This is normally done by not
    /// setting an RTX, however this can be toggled off manually despite RTX being there.
    ///
    /// This is also set to true if the SDP negotiation disables RTX.
    ///
    /// Defaults to false.
    suppress_nack: bool,
    audio_nack_bound: bool,

    /// Latest arrival eligible to trigger a publisher reception report.
    last_report_arrival: Option<Instant>,

    /// Last payload type and clock rate, including padding for NACK negotiation.
    last_clock_rate: Option<(Pt, Frequency)>,

    /// Padding alone cannot initialize the sender clock for a new source.
    media_clock_ready: bool,

    /// Last received sender info.
    sender_info: Option<LastSenderInfo>,

    /// ROC to reset with on next incoming packet.
    reset_roc: Option<u64>,

    /// Register of received packets. For NACK handling.
    ///
    /// Set on first ever packet.
    register: Option<ReceiverRegister>,
    publisher_nack: Option<super::publisher_nack::Queue>,

    /// Register of received packets for RTX.
    ///
    /// Set on first ever RTXpacket.
    register_rtx: Option<ReceiverRegister>,
    // During an RTX handoff the prior repair SSRC can still fill holes.
    // Its outer sequence numbers are independent of the replacement's.
    previous_repair: Option<Box<(Ssrc, Option<ReceiverRegister>)>>,

    /// The most recent main-stream packets as `(seq_no, extended rtp time)`, used to place
    /// RFC 2198 RED redundant blocks (which carry a timestamp, not a seq no) at the right
    /// sequence number. Bounded by `RED_RECENT_PACKETS`.
    red_recent: VecDeque<(SeqNo, u64)>,
    highest_red_seq: Option<SeqNo>,
    // Received on the wire but absent from the RED depacketizer's eight slots.
    rejected_red: Vec<SeqNo>,
    red_primary_highest: (u64, u64),

    /// Last observed media time in an RTP packet.
    last_time: Option<MediaTime>,

    /// If we have a pending keyframe request to send.
    pending_request_keyframe: Option<KeyframeRequestKind>,

    /// If we have a pending REMB request to send.
    pending_request_remb: Option<Bitrate>,

    /// Sequence number of the next FIR.
    fir_seq_no: u8,

    /// Last time we produced regular feedback RR.
    last_receiver_report: Instant,

    /// Statistics of incoming data.
    stats: StreamRxStats,

    /// When we need to evaluate the paused state.
    ///
    /// now + pause_threshold
    check_paused_at: Option<Instant>,

    /// Whether we consider this StreamRx paused.
    ///
    /// A stream is considered paused if it has received no packets for some (configurable) duration.
    /// This defaults to 1.5s.
    paused: bool,

    /// Whether we need to emit a paused event for the current paused state.
    need_paused_event: bool,

    /// The configured threshold before considering the lack of packets as going into paused.
    pause_threshold: Duration,
}

/// The last sender info we recieved.
#[derive(Debug)]
pub(crate) struct LastSenderInfo {
    /// When this SenderInfo was received.
    received_at: Instant,
    /// The sender info itself.
    info: SenderInfo,
    /// Whether we have emitted it yet via `poll_sender_info`
    emitted: bool,
}

/// Holder of stats.
#[derive(Debug, Default)]
pub(crate) struct StreamRxStats {
    /// count of bytes received, including retransmissions
    bytes: u64,
    /// count of packets received, including retransmissions
    packets: u64,
    /// count of received packets that carry media payload (not padding-only),
    /// including repaired packets: fixed LiveKit stream trackers observe these
    media_packets: u64,
    /// count of FIR requests sent
    firs: u64,
    /// count of PLI requests sent
    plis: u64,
    /// count of NACKs sent
    nacks: u64,
    /// interarrival jitter (RTP timestamp units) from the last RR we sent
    jitter: u32,
    /// round trip time from the last DLRR, if any
    rtt: Option<Duration>,
    /// fraction of packets lost from the last RR, if any
    loss: Option<f32>,
}

#[derive(Debug, Default)]
struct SourceFloor {
    oldest: AtomicU64,
    // Growth creates empty slots below the previous eviction boundary.
    // Only a subsequent packet insertion makes one of those slots readable.
    repaired: Mutex<BTreeSet<u64>>,
}

impl SourceFloor {
    fn advance(&self, oldest: u64) {
        self.oldest.fetch_max(oldest, Ordering::Relaxed);
    }

    fn readable(&self, ordinal: u64) -> bool {
        ordinal >= self.oldest.load(Ordering::Relaxed)
            || self.repaired.lock().unwrap().contains(&ordinal)
    }
}

// Outgoing caches can stay frozen during a bandwidth pause while the
// publisher keeps filling its packet buffer. Never extend the source lifetime.
#[derive(Clone)]
pub(crate) struct SourceWindow {
    floor: std::sync::Weak<SourceFloor>,
    ordinal: u64,
}

impl SourceWindow {
    // A complete VP8 frame carries its last packet's padding-adjusted
    // ordinal. Each preceding source fragment occupies one older slot.
    pub(crate) fn earlier(&self, distance: usize) -> Self {
        Self {
            floor: self.floor.clone(),
            ordinal: self.ordinal.saturating_sub(distance as u64),
        }
    }

    pub(super) fn readable(&self) -> bool {
        self.floor.upgrade().is_some_and(|floor| floor.readable(self.ordinal))
    }
}

#[derive(Debug, Default)]
struct SourceHistory {
    floor: Arc<SourceFloor>,
    first_repair: Option<u64>,
    head: Option<u64>,
    // (first padding SN, last padding SN, cumulative excluded packets).
    padding: VecDeque<(u64, u64, u64)>,
    prior_padding: u64,
    retired_through: Option<u64>,
    sample_padding: u64,
    // (rate, bucket head) before the first frame supplies the buffer policy.
    pending_growth: Vec<(u64, u64)>,
    // Late ordinal -> number of completed rate samples that raised the peak.
    pending_repairs: BTreeMap<u64, usize>,
    bucket_head: u64,
    slots: u64,
    audio: bool,
    limit: u64,
    sample: Option<(Instant, u64)>,
}

impl SourceHistory {
    fn grow(&mut self, pps: u64) {
        // Go's bucket adds an entire initial allocation even across the limit.
        let step = if self.audio { 70 } else { 300 };
        // BufferBase.BindLocked checks MaxVideoPkts *after* growing once.
        // Subsequent rate samples check the limit before growing.
        let limit = if self.slots == 0 && !self.audio {
            self.limit.max(step * 2)
        } else {
            self.limit
        };
        let requested = pps.min(limit).max(1);
        self.slots = self.slots.max(requested.div_ceil(step).saturating_mul(step));
    }

    fn observe_rate(&mut self, pps: u64) {
        if self.slots != 0 {
            self.grow(pps);
            return;
        }
        // Only record peaks that could grow either kind of bucket. The
        // one-cycle sample limit bounds this even if no frame ever completes.
        let peak = self.pending_growth.last().map_or(70, |&(rate, _)| rate);
        if pps.div_ceil(70) > peak.div_ceil(70) || pps.div_ceil(300) > peak.div_ceil(300) {
            self.pending_growth.push((pps, self.bucket_head));
        }
    }

    fn ordinal(&self, sn: u64) -> Option<u64> {
        if self.retired_through.is_some_and(|end| sn <= end) {
            return None;
        }
        // Like RangeMap.GetValue, exclude the whole padding run. Its
        // sequence numbers must never resolve to adjacent media slots.
        let skipped = match self.padding.iter().rev().find(|&&(start, _, _)| start <= sn) {
            Some(&(_, end, _)) if sn <= end => return None,
            Some(&(_, _, count)) => count,
            None => self.prior_padding,
        };
        Some(sn.saturating_sub(skipped))
    }

    // Rate samples span at most one RTP cycle. Round up to cover both
    // allocation steps, even when forwarding never starts.
    const MAX_GROWN: u64 = 65536_u64.div_ceil(300) * 300;

    fn observe(&mut self, now: Instant, sn: u64, blank: bool) {
        let advances = self.head.is_none_or(|head| sn > head);
        if advances {
            self.head = Some(sn);
        }
        // Only unique packets reach this point. Late padding counts in the
        // current stats interval even when it does not advance the head.
        if blank && self.sample.is_some() {
            self.sample_padding += 1;
        }
        if blank && advances {
            let skipped = self.padding.back().map_or(0, |run| run.2);
            if let Some(run) = self.padding.back_mut()
                && run.1.checked_add(1) == Some(sn)
            {
                run.1 = sn;
                run.2 += 1;
            } else {
                // Match the bounded Go SN range map even before the
                // first subscriber requests a history window.
                if self.padding.len() == 100 {
                    let (_, end, count) = self.padding.pop_front().unwrap();
                    self.prior_padding = count;
                    // The map only translates new lookups. Previously
                    // forwarded packets already have a bucket sequence.
                    self.retired_through = Some(end);
                }
                self.padding.push_back((sn, sn, skipped + 1));
            }
            return;
        }
        // BufferBase inserts late packets (including late padding) into
        // the bucket. They may advance its head past the last media packet
        // even though an excluded padding packet is newer on the wire.
        let Some(ordinal) = self.ordinal(sn) else {
            return;
        };
        if ordinal > self.bucket_head {
            self.bucket_head = ordinal;
            if self.slots > 0 {
                let oldest = ordinal.saturating_sub(self.slots - 1);
                self.floor.advance(oldest);
                // Keep the normal receive path lock-free.
                if self.first_repair.is_some_and(|first| first < oldest) {
                    let mut repaired = self.floor.repaired.lock().unwrap();
                    while repaired.first().is_some_and(|&sn| sn < oldest) {
                        repaired.pop_first();
                    }
                    self.first_repair = repaired.first().copied();
                }
            } else {
                while self.pending_repairs.first_key_value()
                    .is_some_and(|(&sn, _)| ordinal - sn >= Self::MAX_GROWN)
                {
                    self.pending_repairs.pop_first();
                }
            }
        } else if !blank && self.slots == 0 {
            // Before the first forwarded frame, track only holes that could
            // be below the old floor (the smallest initial bucket is audio).
            if let Some(&(_, head)) = self.pending_growth.last()
                && head.saturating_sub(ordinal) >= 70
                && self.bucket_head - ordinal < Self::MAX_GROWN
            {
                self.pending_repairs.insert(ordinal, self.pending_growth.len());
            }
        } else if !blank && self.bucket_head - ordinal < self.slots
            && ordinal < self.floor.oldest.load(Ordering::Relaxed)
        {
            let mut repaired = self.floor.repaired.lock().unwrap();
            repaired.insert(ordinal);
            self.first_repair = repaired.first().copied();
        }
        if blank {
            return;
        }
        if self.slots > 0 && self.slots >= self.limit {
            return;
        }
        // RTPStatsReceiver.DeltaInfo counts the expected sequence span,
        // including losses, less padding. A late repair adds no new span.
        let (at, start) = *self.sample.get_or_insert((now, sn));
        let elapsed = now.saturating_duration_since(at);
        if elapsed >= Duration::from_secs(1) {
            let next = self.head.unwrap().saturating_add(1);
            let expected = next.saturating_sub(start);
            // Go discards an ambiguous snapshot beyond one full RTP cycle.
            if expected <= 1 << 16 {
                let media = expected.saturating_sub(self.sample_padding);
                let pps = u128::from(media) * 1_000_000_000 / elapsed.as_nanos();
                self.observe_rate(pps as u64);
            }
            self.sample = Some((now, next));
            self.sample_padding = 0;
        }
    }

    fn audio_window(&mut self, max_packets: usize, sn: u64) -> SourceWindow {
        // BufferBase starts audio at 70 packets regardless of declared bitrate.
        // Later growth follows the same measured packet rate as video.
        self.audio = true;
        self.window(max_packets, 0, sn)
    }

    fn window(&mut self, max_packets: usize, bitrate: u32, sn: u64) -> SourceWindow {
        if self.slots == 0 {
            self.limit = max_packets as u64;
            self.grow(u64::from(bitrate) / 8 / 1200);
            // Go inserts the triggering packet before growing. Replaying the
            // pre-growth floor prevents late binding from reviving old packets.
            let mut cutoffs = Vec::new();
            for (pps, head) in std::mem::take(&mut self.pending_growth) {
                let cutoff = head.saturating_sub(self.slots - 1);
                self.floor.advance(cutoff);
                if !self.pending_repairs.is_empty() {
                    cutoffs.push(cutoff);
                }
                self.grow(pps);
            }
            let floor = self.bucket_head.saturating_sub(self.slots - 1);
            self.floor.advance(floor);
            if !self.pending_repairs.is_empty() {
                // Each repair must survive every eviction since its arrival.
                cutoffs.push(floor);
                let mut oldest = floor;
                for cutoff in cutoffs.iter_mut().rev() {
                    oldest = oldest.max(*cutoff);
                    *cutoff = oldest;
                }
                let boundary = self.floor.oldest.load(Ordering::Relaxed);
                let mut repaired = self.floor.repaired.lock().unwrap();
                for (sn, stage) in std::mem::take(&mut self.pending_repairs) {
                    if sn < boundary && sn >= cutoffs[stage] {
                        repaired.insert(sn);
                    }
                }
                self.first_repair = repaired.first().copied();
            }
        }
        match self.ordinal(sn) {
            Some(ordinal) => SourceWindow {
                floor: Arc::downgrade(&self.floor),
                ordinal,
            },
            None => SourceWindow {
                floor: std::sync::Weak::new(),
                ordinal: 0,
            },
        }
    }
}

#[cfg(test)]
mod source_history_tests {
    use super::*;

    #[test]
    fn source_history_expires_old_retransmissions_and_accepts_low_sequences_after_rebind() {
        let now = Instant::now();
        for replace_ssrc in [false, true] {
            let mut stream = StreamRx::new(
                7.into(),
                MidRid("mid".into(), None),
                false,
                Duration::from_millis(1500),
            );
            stream.history.observe(now, 65000, false);
            let cached = stream.history.window(500, 0, 65000);
            stream.history.observe(now, 65001, true);
            stream.history.observe(now, 65002, false);
            assert!(!stream.change_ssrc(7.into()));
            assert!(cached.readable());

            if replace_ssrc {
                assert!(stream.change_ssrc(8.into()));
            } else {
                stream.restart_receive_traffic();
            }
            assert!(!cached.readable());
            stream.history.observe(now, 10, false);
            let fresh = stream.history.window(500, 0, 10);
            assert!(fresh.readable());
            assert_eq!(stream.history.ordinal(10), Some(10));
            stream.history.observe(now, 310, false);
            assert!(!fresh.readable());
        }
    }

    #[test]
    fn detected_restart_retains_grown_capacity_but_replaces_source_windows() {
        let now = Instant::now();
        for (audio, step, limit) in [(false, 300, 512), (true, 70, 128)] {
            let mut stream = StreamRx::new(
                7.into(),
                MidRid("mid".into(), None),
                false,
                Duration::from_millis(1500),
            );
            let window = |history: &mut SourceHistory| {
                if audio {
                    history.audio_window(limit, 0)
                } else {
                    history.window(limit, 0, 0)
                }
            };
            stream.history.observe(now, 0, false);
            let old = window(&mut stream.history);
            stream.history.grow(step + 1);
            assert_eq!(stream.history.slots, 2 * step);
            stream.reset_detected_source();
            assert!(!old.readable());
            stream.history.observe(now, 0, false);
            let fresh = window(&mut stream.history);
            stream.history.observe(now, step, false);
            assert!(fresh.readable());
            stream.history.observe(now, step * 2, false);
            assert!(!fresh.readable());

            // Binding a different publication still creates a fresh buffer.
            stream.rebind_publication(None);
            window(&mut stream.history);
            assert_eq!(stream.history.slots, step);
        }
    }

    #[test]
    fn gaps_wrap_padding_and_late_repair_share_one_ring() {
        let now = Instant::now();
        let mut history = SourceHistory::default();
        history.observe(now, 65534, false);
        let first = history.window(500, 0, 65534);
        history.observe(now, 65536, true);
        history.observe(now, 65537, true);
        history.observe(now, 65835, false);
        history.observe(now, 65535, false);
        let repair = history.window(500, 0, 65535);
        assert!(first.readable());
        history.observe(now, 65836, false);
        assert!(!first.readable());
        assert!(repair.readable());
        history.observe(now, 65837, false);
        assert!(!repair.readable());
    }

    #[test]
    fn vp8_source_fragments_expire_independently_across_padding_and_wrap() {
        let now = Instant::now();
        let mut history = SourceHistory::default();
        history.observe(now, 65534, false);
        history.observe(now, 65535, true);
        history.observe(now, 65536, false);
        let tail = history.window(500, 0, 65536);
        let head = tail.earlier(1);
        assert!(head.readable());
        history.observe(now, 65835, false);
        assert!(!head.readable());
        assert!(tail.readable());
        history.observe(now, 65836, false);
        assert!(!tail.readable());
    }

    #[test]
    fn late_media_before_padding_advances_the_publisher_ring() {
        let now = Instant::now();
        for (base, late_padding) in [(65535, false), (200, true)] {
            let mut history = SourceHistory::default();
            history.observe(now, base, false);
            let first = history.window(500, 0, base);
            history.observe(now, base + 299, false);
            history.observe(now, base + 301, true);
            assert!(first.readable());
            history.observe(now, base + 300, late_padding);
            assert!(!first.readable());
            if !late_padding {
                assert!(history.window(500, 0, base + 300).readable());
            }
        }
    }

    #[test]
    fn retiring_padding_offsets_does_not_evict_cached_media() {
        let now = Instant::now();
        let mut history = SourceHistory::default();
        history.observe(now, 100, false);
        let first = history.window(500, 0, 100);
        for sn in 101..=302 {
            history.observe(now, sn, sn % 2 == 1);
        }
        assert!(first.readable());
        history.observe(now, 501, false);
        assert!(!first.readable());
    }

    #[test]
    fn excluded_padding_cannot_alias_media_or_advance_the_ring_on_replay() {
        let now = Instant::now();
        let mut history = SourceHistory::default();
        history.observe(now, 100, false);
        let first = history.window(500, 0, 100);
        history.observe(now, 399, false);
        for sn in 400..=402 {
            history.observe(now, sn, true);
        }
        for sn in 400..=402 {
            history.observe(now, sn, false);
            assert!(!history.window(500, 0, sn).readable());
            assert!(first.readable());
        }
        history.observe(now, 403, false);
        assert!(!first.readable());
        assert!(history.window(500, 0, 403).readable());
    }

    #[test]
    fn bounded_padding_keeps_the_offset_before_the_first_remaining_run() {
        let mut history = SourceHistory::default();
        let now = Instant::now();
        for sn in 0..=202 {
            history.observe(now, sn, sn % 2 == 1);
        }
        assert_eq!(history.padding.len(), 100);
        assert!(!history.window(500, 0, 0).readable());
        assert_eq!(history.ordinal(2), Some(1));
        assert!(history.window(500, 0, 2).readable());
        assert_eq!(history.ordinal(202), Some(101));
    }

    #[test]
    fn source_history_grows_before_first_forwarded_frame_without_reviving_evictions() {
        let now = Instant::now();
        for (audio, step, limit) in [(false, 300, 512), (true, 70, 128)] {
            let mut history = SourceHistory::default();
            history.observe(now, 100, false);
            history.observe(now + Duration::from_secs(1), 480, false);
            // A slow interval after the burst must not dilute the peak.
            history.observe(now + Duration::from_secs(3), 480 + step / 2, false);
            let first = if audio {
                history.audio_window(limit, 480)
            } else {
                history.window(limit, 0, 480)
            };
            assert_eq!(history.slots, 2 * step);
            assert!(first.readable());
            assert!(first.earlier(step as usize - 1).readable());
            assert!(!first.earlier(step as usize).readable());
        }
    }

    #[test]
    fn detected_restart_before_first_frame_keeps_peak_without_old_sequence_floor() {
        let now = Instant::now();
        let mut stream = StreamRx::new(
            7.into(),
            MidRid("mid".into(), None),
            false,
            Duration::from_millis(1500),
        );
        stream.history.observe(now, 60000, false);
        stream.history.observe(now + Duration::from_secs(1), 60400, false);
        stream.reset_detected_source();
        stream.history.observe(now + Duration::from_secs(2), 10, false);
        let fresh = stream.history.window(500, 0, 10);
        stream.history.observe(now + Duration::from_secs(2), 609, false);
        assert!(fresh.readable());
        stream.history.observe(now + Duration::from_secs(2), 610, false);
        assert!(!fresh.readable());
    }

    #[test]
    fn source_history_accepts_only_reinserted_packets_in_new_slots() {
        let now = Instant::now();
        for (audio, step, limit) in [(false, 300, 512), (true, 70, 128)] {
            let mut history = SourceHistory::default();
            let window = |h: &mut SourceHistory, sn| {
                if audio {
                    h.audio_window(limit, sn)
                } else {
                    h.window(limit, 0, sn)
                }
            };
            history.observe(now, 1, false);
            let old = window(&mut history, 1);
            history.observe(now, step + 3, false);
            history.grow(step + 1);
            assert!(!old.readable());
            assert!(!window(&mut history, 2).readable());
            history.observe(now, 2, false);
            let repaired = window(&mut history, 2);
            assert!(repaired.readable());
            assert!(!old.readable());
            assert!(!window(&mut history, 3).readable());
            let tail = window(&mut history, step + 3);
            assert!(tail.earlier(step as usize + 1).readable());
            history.observe(now, 2 * step + 1, false);
            assert!(repaired.readable());
            history.observe(now, 2 * step + 2, false);
            assert!(!repaired.readable());
        }
    }

    #[test]
    fn source_history_replays_pre_frame_repairs_at_their_original_capacity() {
        let now = Instant::now();
        for (audio, step, limit) in [(false, 300, 512), (true, 70, 128)] {
            let mut history = SourceHistory::default();
            history.observe(now, 100, false);
            history.observe(now + Duration::from_secs(1), 480, false);
            let late = 480 - step;
            history.observe(now + Duration::from_secs(1), late, false);
            let tail = if audio {
                history.audio_window(limit, 480)
            } else {
                history.window(limit, 0, 480)
            };
            assert!(tail.earlier(step as usize).readable());
            assert!(!tail.earlier(step as usize + 1).readable());
            history.observe(now + Duration::from_secs(1), late + 2 * step, false);
            assert!(!tail.earlier(step as usize).readable());
        }
    }

    #[test]
    fn later_growth_does_not_revive_an_early_repair() {
        let mut history = SourceHistory::default();
        let now = Instant::now();
        history.observe(now, 100, false);
        history.observe(now + Duration::from_secs(1), 480, false);
        history.observe(now + Duration::from_secs(1), 180, false);
        history.observe(now + Duration::from_secs(2), 1100, false);
        assert!(!history.window(1000, 0, 180).readable());
        assert_eq!(history.slots, 900);
    }

    #[test]
    fn source_history_estimates_loss_from_sequence_span_without_padding() {
        let now = Instant::now();
        let later = now + Duration::from_secs(1);
        for padding in [false, true] {
            let mut history = SourceHistory::default();
            history.observe(now, 100, false);
            let first = history.window(500, 0, 100);
            if padding {
                for sn in 101..=200 {
                    history.observe(now, sn, true);
                }
            }
            history.observe(later, 480, false);
            // The Go receiver reports 381 expected packets or 281 after padding.
            assert_eq!(history.slots, if padding { 300 } else { 600 });
            assert_eq!(first.readable(), padding);
            let recent = history.window(500, 0, 480);
            history.observe(later, 780, false);
            assert_eq!(recent.readable(), !padding);
        }
    }

    #[test]
    fn growth_preserves_survivors_only() {
        let now = Instant::now();
        let mut history = SourceHistory::default();
        history.observe(now, 1, false);
        let first = history.window(500, 0, 1);
        history.observe(now, 2, false);
        let second = history.window(500, 0, 2);
        for sn in 3..=300 {
            history.observe(now, sn, false);
        }
        assert!(first.readable());
        history.observe(now, 301, false);
        assert!(!first.readable());
        assert!(second.readable());
        history.observe(now + Duration::from_secs(1), 302, false);
        assert_eq!(history.slots, 600);
        assert!(!second.readable());
        let recent = history.window(500, 0, 302);
        for sn in 303..=901 {
            history.observe(now + Duration::from_secs(2), sn, false);
        }
        assert!(recent.readable());
        history.observe(now + Duration::from_secs(2), 902, false);
        assert!(!recent.readable());
    }

    #[test]
    fn audio_history_expires_at_seventy_and_grows_in_audio_steps() {
        let now = Instant::now();
        let mut history = SourceHistory::default();
        history.observe(now, 10, false);
        let old = history.audio_window(200, 10);
        for sn in 11..80 {
            history.observe(now, sn, false);
        }
        assert!(old.readable());
        history.observe(now, 80, false);
        assert!(!old.readable());
        history.observe(now + Duration::from_secs(1), 81, false);
        assert_eq!(history.slots, 140);
        assert!(!old.readable());
        let recent = history.audio_window(200, 81);
        history.observe(now + Duration::from_secs(1), 220, false);
        assert!(recent.readable());
        history.observe(now + Duration::from_secs(1), 221, false);
        assert!(!recent.readable());
    }

    #[test]
    fn initial_video_growth_checks_the_limit_after_the_first_step() {
        let now = Instant::now();
        for limit in [100, 300, 500] {
            let mut history = SourceHistory::default();
            history.observe(now, 5, false);
            let first = history.window(limit, 901 * 9600, 5);
            history.observe(now, 604, false);
            assert!(first.readable(), "limit {limit}");
            history.observe(now, 605, false);
            assert!(!first.readable());
        }
    }

    #[test]
    fn first_window_excludes_media_overwritten_before_frame_assembly() {
        let now = Instant::now();
        let mut history = SourceHistory::default();
        for sn in 5..=606 {
            history.observe(now, sn, sn == 7);
        }
        let tail = history.window(100, 301 * 9600, 606);
        assert!(!tail.earlier(600).readable());
        assert!(tail.earlier(599).readable());
        assert!(tail.readable());
    }

    #[test]
    fn declared_rate_uses_integer_packets_per_second() {
        for (pps, slots) in [(300, 300), (301, 600), (901, 600)] {
            let mut history = SourceHistory::default();
            history.window(500, pps * 9600, 0);
            assert_eq!(history.slots, slots);
        }
    }
}

impl StreamRx {
    pub(crate) fn with_receive_traffic(
        mut self,
        registry: crate::receive_traffic::Registry,
    ) -> Self {
        self.receive_traffic.registry = registry;
        self
    }
    // Loss, redundant audio and pending feedback belong to one publication.
    // Leave the transport replay register intact when a MID is reused.
    fn reset_source_recovery(&mut self, history: SourceHistory) {
        self.last_report_arrival = None;
        // Drop the old floor so cached subscriber packets lose their weak
        // source windows, even if the new sequence space starts lower.
        self.history = history;
        if let Some(register) = &mut self.register {
            register.forget_publisher_history();
        }
        if let Some(queue) = &mut self.publisher_nack {
            queue.restart_source();
        }
        self.red_recent.clear();
        self.highest_red_seq = None;
        self.rejected_red.clear();
        self.red_primary_highest = (0, 0);
        self.pending_request_keyframe = None;
        self.pending_request_remb = None;
    }

    pub(crate) fn rebind_publication(&mut self, previous: Option<SeqNo>) {
        self.restart_receive_traffic();
        if self.publisher_nack.is_some() {
            self.retired_primary_through = previous;
            self.retired_repair = self.previous_rtx();
            // Go creates a fresh buffer on bind. Keep the SRTP watermark
            // and outer RTX register but start a new primary report interval.
            self.reset_primary_reports();
        }
    }

    pub(crate) fn retired_repair(&self, ssrc: Ssrc) -> bool {
        self.retired_repair == Some(ssrc)
    }

    pub(crate) fn retired_primary(&self, sequence: SeqNo) -> bool {
        self.retired_primary_through.is_some_and(|last| sequence <= last)
    }

    pub(crate) fn restart_receive_traffic(&mut self) {
        // A new publication or primary SSRC starts a new tracker sample.
        // Keep transport totals, but never replay the old source's packets.
        self.audio_nack_bound = false;
        self.stats.media_packets = 0;
        let tracker = crate::receive_traffic::Tracker::new(
            self.mid(),
            *self.ssrc,
            self.receive_traffic.registry.clone(),
        );
        // A publication can reuse the native stream and SSRC. Until its
        // first media packet, neither queued nor incoming sender reports
        // belong to an initialized receiver clock.
        // A retained transport must not pause a new publication on the
        // old receiver's deadline, or deliver its queued transition.
        self.reset_media_events();
        self.reset_source_recovery(SourceHistory::default());
        self.receive_traffic = tracker;
    }
    pub(crate) fn new(
        ssrc: Ssrc,
        midrid: MidRid,
        suppress_nack: bool,
        pause_threshold: Duration,
    ) -> Self {
        debug!("Create StreamRx for SSRC: {}", ssrc);

        StreamRx {
            history: SourceHistory::default(),
            receive_traffic: crate::receive_traffic::Tracker::new(
                midrid.0,
                *ssrc,
                Default::default(),
            ),
            admitted_timestamp: None,
            retired_primary_through: None,
            retired_repair: None,
            ssrc,
            rtx: None,
            previous_ssrc: None,
            midrid,
            cname: None,
            suppress_nack,
            audio_nack_bound: false,
            last_report_arrival: None,
            last_clock_rate: None,
            media_clock_ready: false,
            sender_info: None,
            reset_roc: None,
            register: None,
            publisher_nack: None,
            register_rtx: None,
            previous_repair: None,
            red_recent: VecDeque::new(),
            highest_red_seq: None,
            rejected_red: Vec::new(),
            red_primary_highest: (0, 0),
            last_time: None,
            pending_request_keyframe: None,
            pending_request_remb: None,
            fir_seq_no: 0,
            last_receiver_report: already_happened(),
            stats: StreamRxStats::default(),
            check_paused_at: None,
            paused: true,
            need_paused_event: false,
            pause_threshold,
        }
    }

    /// The (primary) SSRC of this encoded stream.
    pub fn ssrc(&self) -> Ssrc {
        self.ssrc
    }

    /// The resend (RTX) SSRC of this encoded stream.
    pub fn rtx(&self) -> Option<Ssrc> {
        self.rtx
    }

    pub(crate) fn previous_rtx(&self) -> Option<Ssrc> {
        self.previous_repair.as_ref().map(|old| old.0)
    }

    pub(crate) fn owns_rtx(&self, ssrc: Ssrc) -> bool {
        self.rtx == Some(ssrc) || self.previous_rtx() == Some(ssrc)
    }

    /// Mid for this stream.
    ///
    /// In SDP this corresponds to m-line and "Media".
    pub fn mid(&self) -> Mid {
        self.midrid.mid()
    }

    /// Rid for this stream.
    ///
    /// This is used to separate streams with the same [`Mid`] when using simulcast.
    pub fn rid(&self) -> Option<Rid> {
        self.midrid.rid()
    }

    /// CNAME as sent by remote peer in a Sdes.
    ///
    /// The value is None until we receive a first report with the value set.
    pub fn cname(&self) -> Option<&str> {
        self.cname.as_deref()
    }

    /// Set threshold duration for emitting the paused event.
    ///
    /// This event is emitted when no packet have received for this duration.
    pub fn set_pause_threshold(&mut self, t: Duration) {
        self.pause_threshold = t;
    }

    /// The last time we received a packet.
    ///
    /// Resets if the SSRC changes.
    pub fn last_time(&self) -> Option<MediaTime> {
        self.last_time
    }

    /// Request a keyframe for an incoming encoded stream.
    ///
    /// * SSRC the identifier of the remote encoded stream to request a keyframe for.
    /// * kind PLI or FIR.
    pub fn request_keyframe(&mut self, kind: KeyframeRequestKind) {
        self.pending_request_keyframe = Some(kind);
    }

    /// Request max recv bitrate for an incoming encoded stream.
    ///
    /// * bitrate Bitrate.
    pub fn request_remb(&mut self, bitrate: Bitrate) {
        self.pending_request_remb = Some(bitrate);
    }

    /// Media packets in this publication (excluding padding and rejected SFU layers),
    /// counted on arrival whether or not the frame they belong to is complete.
    pub fn media_packets_received(&self) -> u64 {
        self.stats.media_packets
    }

    pub(crate) fn observe_source_packet(&mut self, now: Instant, packet: &RtpPacket) {
        self.history.observe(now, *packet.seq_no, packet.payload.is_empty());
    }

    /// Current publisher bucket allocation for the FlexFEC media cache.
    /// The forwarding policy selects the initial bitrate on the first frame.
    pub fn video_source_capacity(&self) -> usize {
        self.history.slots.max(300) as usize
    }

    /// Tag forwarded audio with the lifetime of its publisher cache entry.
    pub fn audio_source_window(
        &mut self,
        max_packets: usize,
        sn: u64,
    ) -> impl Clone + Send + Sync + 'static + use<> {
        self.history.audio_window(max_packets, sn)
    }

    /// Tag forwarded video with the lifetime of its publisher cache entry.
    pub fn video_source_window(
        &mut self,
        max_packets: usize,
        bitrate: u32,
        sn: u64,
    ) -> impl Clone + Send + Sync + 'static + use<> {
        self.history.window(max_packets, bitrate, sn)
    }

    /// Suppress NACK sending.
    ///
    /// Normally NACK is disabled by not having an RTX SSRC set. In some situations it might be
    /// desirable to manually suppress NACK sending regardless of RTX setting.
    pub fn suppress_nack(&mut self, suppress: bool) {
        self.suppress_nack = suppress;
    }

    fn is_audio(&self) -> bool {
        self.rtx.is_none() // this is maybe not correct, but it's all we got.
    }

    // Buffer.Write, writeFEC and writeRTX check RTCP even if ingestion
    // rejected a timestamp or duplicate. Never start a source here.
    pub(crate) fn note_report_arrival(&mut self, now: Instant) {
        if let Some(last) = &mut self.last_report_arrival {
            *last = (*last).max(now);
        }
    }

    pub(crate) fn receiver_report_at(&self, intervals: RtcpReportIntervals) -> Option<Instant> {
        if self.publisher_nack.is_some() {
            let arrival = self.last_report_arrival?;
            return (arrival >= self.last_receiver_report + Duration::from_secs(1))
                .then_some(arrival);
        }
        Some(self.last_receiver_report + intervals.for_audio(self.is_audio()))
    }

    pub(crate) fn handle_rtcp(&mut self, now: Instant, fb: RtcpFb) {
        use RtcpFb::*;
        match fb {
            SenderInfo(v) => {
                self.set_sender_info(now, v);
            }
            SourceDescription(v) => {
                for (sdes, st) in v.values {
                    if sdes == SdesType::CNAME {
                        if st.is_empty() {
                            // In simulcast, chrome doesn't send the SSRC lines, but
                            // expects us to infer that from rtp headers. It does
                            // however send the SourceDescription RTCP with an empty
                            // string CNAME. ¯\_(ツ)_/¯
                            return;
                        }

                        // Here we _could_ check CNAME here matches something. But
                        // CNAMEs are a bit unfashionable.
                        self.cname = Some(st);
                        return;
                    }
                }
            }
            DlrrItem(v) => {
                self.set_dlrr_item(now, v);
            }
            Goodbye(_v) => {
                // We get Goodbye at weird times, like SDP renegotiation, which makes
                // pausing on the BYE not a good idea. Chrome also reuses the SSRC it
                // just sent BYE on. Very not helpful.
            }
            _ => {}
        }
    }

    fn set_sender_info(&mut self, now: Instant, mut info: SenderInfo) {
        // Match Go RTPStatsReceiver initialization. A stale report received
        // before media must not block the first valid report after a restart.
        if !self.media_clock_ready {
            return;
        }
        let Some((_, clock_rate)) = self.last_clock_rate else {
            return;
        };

        let raw = info.rtp_time.numer() as u32;
        let extended = if let Some(last) = &self.sender_info {
            let Ok(elapsed) = info.ntp_time.duration_since(last.info.ntp_time) else {
                return;
            };
            let previous = last.info.rtp_time.numer();
            // As in Go's getExtendedSenderReport, use NTP to disambiguate
            // whole RTP cycles when reports resume after a long silence.
            let rate = u128::from(clock_rate.get());
            let ticks = elapsed.as_nanos() * rate / 1_000_000_000;
            let expected = previous.wrapping_add(ticks as u64);
            let error = raw.wrapping_sub(expected as u32) as i32;
            if u128::from(error.unsigned_abs()) <= 60 * rate {
                expected.wrapping_add_signed(i64::from(error))
            } else {
                // Some senders run at a different rate than advertised.
                // Fall back to sequence order without inventing a negative cycle.
                let delta = raw.wrapping_sub(previous as u32) as i32;
                previous
                    .checked_add_signed(i64::from(delta))
                    .unwrap_or(u64::from(raw))
            }
        } else {
            u64::from(raw)
        };

        // Clock rate is that of the last received packet.
        info.rtp_time = MediaTime::new(extended, clock_rate);

        // Do not rewind the SR used for feedback and subsequent RTP packets.
        // A detected source restart clears sender_info before the new epoch.
        if self
            .sender_info
            .as_ref()
            .is_some_and(|last| info.is_older_than(&last.info))
        {
            return;
        }
        self.sender_info = Some(LastSenderInfo {
            received_at: now,
            info,
            emitted: false,
        });
    }

    fn set_dlrr_item(&mut self, now: Instant, dlrr: DlrrItem) {
        let ntp_time = now.to_ntp_duration();
        let rtt = calculate_rtt(ntp_time, dlrr.last_rr_delay, dlrr.last_rr_time);
        self.stats.rtt = rtt;
    }

    pub(crate) fn paused_at(&self) -> Option<Instant> {
        self.check_paused_at
    }

    pub(crate) fn handle_timeout(&mut self, now: Instant) {
        // No scheduled paused check?
        if self.check_paused_at.is_none() {
            return;
        }

        // Not reached scheduled paused check?
        if Some(now) < self.check_paused_at {
            return;
        }

        // Every update() schedules a paused check in the future. If we have reached that
        // future we have implicitly also paused.
        self.check_paused_at = None;

        self.paused = true;
        self.need_paused_event = true;
    }

    /// Drain recovery feedback independently of the forwarded packet queue.
    pub fn take_admission_keyframe_request(&mut self) -> bool {
        self.receive_traffic.descriptor_state.as_mut()
            .is_some_and(|state| state.take_keyframe_request())
    }

    /// Current primary sequence space, independent of transport replay state.
    pub fn receive_source_id(&self) -> u64 {
        self.receive_traffic.source_id()
    }

    pub(crate) fn extend_crypto_seq(
        &mut self,
        header: &RtpHeader,
        is_repair: bool,
        previous: Option<SeqNo>,
    ) -> (SeqNo, bool) {
        if !is_repair {
            if let Some(roc) = self.reset_roc.take() {
                return (
                    ((roc << 16) | u64::from(header.sequence_number)).into(),
                    true,
                );
            }
        }
        (header.sequence_number(previous), false)
    }
    pub(crate) fn ensure_media_register(&mut self, is_repair: bool) {
        let register = if is_repair {
            &mut self.register_rtx
        } else {
            &mut self.register
        };
        register.get_or_insert_with(|| ReceiverRegister::new(None));
    }
    pub(crate) fn set_admitted_timestamp(&mut self, timestamp: u64) {
        self.admitted_timestamp = Some(timestamp);
    }

    pub(crate) fn extend_seq(
        &mut self,
        header: &RtpHeader,
        is_repair: bool,
        max_seq_lookup: impl Fn(Ssrc) -> Option<SeqNo>,
    ) -> SeqNo {
        // Select reference to register to use depending on RTX or not. The RTX has a separate
        // sequence number series to the main register.
        let register_ref = if is_repair {
            &mut self.register_rtx
        } else {
            &mut self.register
        };

        let register =
            register_ref.get_or_insert_with(|| ReceiverRegister::new(max_seq_lookup(header.ssrc)));

        // If the user has called `reset_seq_no`, this is the time to handle it, but only
        // if the incoming packet is for main (not repair).
        let mut reset_seq_no = None;
        if !is_repair {
            if let Some(reset_roc) = self.reset_roc.take() {
                let s: SeqNo = (reset_roc << 16 | header.sequence_number as u64).into();
                reset_seq_no = Some(s);
            }
        }

        if let Some(reset_seq_no) = reset_seq_no {
            reset_seq_no
        } else {
            // Crypto ROC follows every authenticated wire packet, even when
            // original Buffer admission rejects its media timestamp/sequence.
            let crypto_max = max_seq_lookup(header.ssrc);
            let maximum = match (register.max_seq(), crypto_max) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (a, b) => a.or(b),
            };
            header.sequence_number(maximum)
        }
    }

    pub(crate) fn is_new_packet(&self, repair: Option<Ssrc>, seq_no: SeqNo) -> bool {
        let register_ref = if let Some(old) = &self.previous_repair
            && repair == Some(old.0)
        {
            old.1.as_ref()
        } else if repair.is_some() {
            self.register_rtx.as_ref()
        } else {
            self.register.as_ref()
        };

        // Unwrap is OK because we always call extend_seq() for the same is_repair flag beforehand
        register_ref.is_none_or(|register| register.accepts(seq_no))
    }

    fn remember_recent(&mut self, seq_no: SeqNo, time: u64) {
        self.red_recent.push_back((seq_no, time));
        while self.red_recent.len() > RED_RECENT_PACKETS {
            self.red_recent.pop_front();
        }
    }

    /// Mirror RedPrimaryReceiver in arrival order, before jitter buffering.
    /// An inverted copy must leave its slot open for a late original.
    pub(crate) fn admit_red_primary(&mut self, seq: SeqNo, time: u64) -> bool {
        let (high, latest) = self.red_primary_highest;
        if latest != 0 && ((*seq > high && time < latest) || (*seq < high && time > latest)) {
            return false;
        }
        self.red_primary_highest = (high.max(*seq), latest.max(time));
        true
    }

    pub(crate) fn observe_red_carrier(&mut self, now: Instant, seq: SeqNo, blank: bool) {
        self.history.observe(now, *seq, blank);
    }

    /// LiveKit's RED depacketizer starts history at the first carrier and
    /// only considers the preceding eight sequence slots, even on reordering.
    pub(crate) fn livekit_red_depth(&mut self, carrier: SeqNo) -> usize {
        // BufferBase excludes in-order padding before RED sees the carrier.
        let Some(ordinal) = self.history.ordinal(*carrier) else { return 0 };
        let carrier = SeqNo::from(ordinal);
        let previous = self.highest_red_seq.replace(carrier);
        let Some(previous) = previous else { return 0 };
        let highest = previous.max(carrier);
        self.highest_red_seq = Some(highest);
        8u64.saturating_sub(*highest - *carrier).min(2) as usize
    }

    pub(crate) fn reject_red_carrier(&mut self, seq: SeqNo) {
        // Only the eight most recent sequence positions can be recovered.
        let high = self.rejected_red.iter().copied().max().unwrap_or(seq).max(seq);
        self.rejected_red.retain(|old| *high - **old < 8);
        if *high - *seq < 8 && !self.rejected_red.contains(&seq) {
            self.rejected_red.push(seq);
        }
    }

    pub(crate) fn red_missing_at(&self, carrier: SeqNo, distance: usize) -> Option<SeqNo> {
        // Map each media step back to the wire sequence used by the
        // receive register. Skip whole padding runs, including across wrap.
        let mut wire = *carrier;
        for _ in 0..distance {
            wire = wire.checked_sub(1)?;
            if let Some(&(start, _, _)) = self.history.padding.iter().rev()
                .find(|&&(start, end, _)| start <= wire && wire <= end)
            {
                wire = start.checked_sub(1)?;
            }
        }
        self.history.ordinal(wire)?;
        let seq = SeqNo::from(wire);
        (self.register.as_ref()?.accepts(seq) || self.rejected_red.contains(&seq)).then_some(seq)
    }

    /// Work out which (still missing) sequence number a RED redundant block belongs to.
    ///
    /// RFC 2198 blocks carry a timestamp offset, not a sequence number, and the frame duration
    /// is neither signalled nor constant (Opus 10/20/40/60 ms, DTX, CN interleaved on the same
    /// SSRC). Rather than guess a duration from the offsets, bracket the block's time between the
    /// nearest received packets `L` (latest with time before) and `U` (earliest with time after)
    /// and look at the missing sequence numbers between them:
    ///
    /// * exactly one missing: that is the block, whatever the durations were — this case is
    ///   exact;
    /// * several missing: only if `L..U` is uniformly spaced and the block time lands exactly on
    ///   one of the missing slots; otherwise give up. This case *assumes* a constant frame
    ///   duration across the gap, which holds for the fixed-ptime senders seen in practice
    ///   (WebRTC uses 20 ms). Under variable Opus ptime the derived slot can be a neighbouring
    ///   lost sequence number rather than the block's true one, so recovered audio may land one
    ///   or two frames off.
    ///
    /// The bound this always keeps is that a candidate must be a currently *missing* sequence
    /// number (`register.accepts`): recovery only ever fills a hole, and never overwrites a
    /// correctly received frame — the worst case above only reorders audio among frames that
    /// were all lost anyway. `carrier` is the packet the block arrived in; recovery is limited
    /// to `MAX_RED_RECOVERY_DEPTH` packets behind it.
    pub(crate) fn red_locate_seq(&self, carrier: SeqNo, block_time: u64) -> Option<SeqNo> {
        let register = self.register.as_ref()?;

        // A packet (received or already recovered) at exactly this time: nothing to recover.
        if self.red_recent.iter().any(|(_, t)| *t == block_time) {
            return None;
        }

        let below = self
            .red_recent
            .iter()
            .filter(|(_, t)| *t < block_time)
            .max_by_key(|(s, _)| *s)?;
        let above = self
            .red_recent
            .iter()
            .filter(|(_, t)| *t > block_time)
            .min_by_key(|(s, _)| *s)?;

        let (l_seq, l_time) = (*below.0, below.1);
        let (u_seq, u_time) = (*above.0, above.1);

        // Bound the scan: the block must be within recovery depth of the carrier, which also
        // keeps `l_seq..u_seq` small. `checked_sub` guards a stream whose timestamps don't
        // follow its sequence numbers.
        let depth_ok = (*carrier)
            .checked_sub(l_seq)
            .is_some_and(|d| d <= MAX_RED_RECOVERY_DEPTH + 1);
        if u_seq <= l_seq + 1 || !depth_ok {
            return None;
        }

        let mut missing = (l_seq + 1..u_seq)
            .map(SeqNo::from)
            .filter(|s| register.accepts(*s));

        let first = missing.next()?;
        let candidate = if missing.next().is_none() {
            // Exactly one hole between two received packets that bracket the block in time.
            first
        } else {
            // Several holes: only a uniformly spaced span lets us tell which one.
            let span_seq = u_seq - l_seq;
            let span_time = u_time - l_time;
            if span_time % span_seq != 0 {
                return None;
            }
            let d = span_time / span_seq;
            let back = block_time - l_time;
            if back % d != 0 {
                return None;
            }
            let seq: SeqNo = (l_seq + back / d).into();
            if !register.accepts(seq) {
                return None;
            }
            seq
        };

        (*carrier)
            .checked_sub(*candidate)
            .is_some_and(|d| d <= MAX_RED_RECOVERY_DEPTH)
            .then_some(candidate)
    }

    /// Record that `seq_no` was rebuilt from RED redundancy. It was never on the wire, so it is
    /// not counted as received (reception reports still show the loss), but it must neither be
    /// NACKed nor recovered again.
    pub(crate) fn mark_red_recovered(&mut self, seq_no: SeqNo, time: u64) {
        self.rejected_red.retain(|&seq| seq != seq_no);
        if let Some(register) = &mut self.register {
            register.mark_recovered(seq_no);
            if let Some(queue) = &mut self.publisher_nack {
                queue.remove(*seq_no as u16);
            }
        }
        self.remember_recent(seq_no, time);
    }

    /// Keep the media packet just registered lost in the reception report because it arrived as a
    /// repair of a reported loss. Only the media register is charged: the reference SFU reports the
    /// publisher's media sequence space, not the repair one.
    pub(crate) fn charge_repair_as_loss(&mut self) {
        if let Some(register) = &mut self.register {
            register.charge_repair_as_loss();
        }
    }

    #[cfg(test)]
    pub(crate) fn update_register(
        &mut self,
        now: Instant,
        header: &RtpHeader,
        clock_rate: Frequency,
        is_repair: bool,
        seq_no: SeqNo,
    ) -> RegisterUpdateReceipt {
        self.record_arrival(now, header, clock_rate, is_repair, seq_no, true)
    }

    pub(crate) fn record_arrival(
        &mut self,
        now: Instant,
        header: &RtpHeader,
        clock_rate: Frequency,
        is_repair: bool,
        seq_no: SeqNo,
        has_payload: bool,
    ) -> RegisterUpdateReceipt {
        if !is_repair && self.publisher_nack.is_some() {
            // The first packet binds this source. Go Buffer.getRTCPReceiverReport
            // checks elapsed time on ingestion, never on a silent timer tick.
            if self.last_report_arrival.is_none() {
                self.last_receiver_report = now;
                self.last_report_arrival = Some(now);
            } else {
                self.note_report_arrival(now);
            }
        }

        let was_paused = self.paused;

        let register = if is_repair
            && let Some(old) = &mut self.previous_repair
            && old.0 == header.ssrc
        {
            old.1.get_or_insert_with(|| ReceiverRegister::new(None))
        } else if is_repair {
            self.register_rtx.as_mut().unwrap()
        } else {
            self.register.as_mut().unwrap()
        };

        if !is_repair && self.publisher_nack.is_some() {
            register.enable_publisher_history();
        }
        let is_new_packet = register.update(seq_no, now, header.timestamp, clock_rate.get());
        // Go StreamTracker.Observe ignores zero-length payloads. Padding
        // and outer RTX still count for transport and sequence accounting.
        if self.publisher_nack.is_none() || (!is_repair && has_payload && is_new_packet) {
            if was_paused {
                self.paused = false;
                self.need_paused_event = true;
            }
            self.check_paused_at = Some(now + self.pause_threshold);
        }
        let hole_fill = register.filled_hole();
        if !is_repair && let Some(queue) = &mut self.publisher_nack {
            queue.received(*seq_no, now);
        }

        // Get the previous time for comparison
        let previous_time = self.last_time.map(|t| t.numer());

        // Calculate the extended timestamp
        let admitted_timestamp = self.admitted_timestamp.take();
        let mut time_u32 =
            admitted_timestamp.unwrap_or_else(|| extend_u32(previous_time, header.timestamp));

        if admitted_timestamp.is_none() && was_paused && Some(time_u32) < previous_time {
            // In 32-bit RTP timestamps, adding 2^31 (MAX/2) flips to the other half of timestamp space
            // This forces extend_u32 to produce a value in the next cycle
            const HALF_CYCLE: u32 = 1u32 << 31;
            let adjusted_ts = header.timestamp.wrapping_add(HALF_CYCLE);

            // Recalculate extended timestamp with adjusted value
            let adjusted_time_u32 = extend_u32(previous_time, adjusted_ts);

            // If this adjusted timestamp moves time forward, use it
            if adjusted_time_u32 > previous_time.unwrap() {
                time_u32 = adjusted_time_u32;
            } else {
                // Fallback
                time_u32 = header.timestamp as u64;
            }
        }

        let time = MediaTime::new(time_u32, clock_rate);

        if !is_repair {
            self.last_time = Some(time);
            if is_new_packet {
                self.remember_recent(seq_no, time.numer());
            }
        }

        RegisterUpdateReceipt {
            time,
            is_new_packet,
            hole_fill,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn handle_rtp(
        &mut self,
        now: Instant,
        header: RtpHeader,
        payload: Arc<[u8]>,
        seq_no: SeqNo,
        time: MediaTime,
        wire_payload_len: usize,
        supported_layer: bool,
    ) -> RtpPacket {
        let packet = self.make_rtp_packet(now, header, payload, seq_no, time);

        // `payload` may be narrower than what was on the wire (RED unwrapped to its primary
        // block); count what was received, matching the sender's egress accounting.
        self.stats.bytes += wire_payload_len as u64;
        self.stats.packets += 1;
        if !packet.payload.is_empty() {
            self.media_clock_ready = true;
            if supported_layer {
                self.stats.media_packets += 1;
            }
        }

        packet
    }

    /// Build an [`RtpPacket`] WITHOUT counting it in receive stats. Used for RFC 2198
    /// FEC-recovered packets, which were never received on the wire (the carrying packet's
    /// bytes are already counted by `handle_rtp`).
    pub(crate) fn make_rtp_packet(
        &mut self,
        now: Instant,
        header: RtpHeader,
        payload: Arc<[u8]>,
        seq_no: SeqNo,
        time: MediaTime,
    ) -> RtpPacket {
        trace!("Handle RTP: {:?}", header);

        let need_clock_rate = self.last_clock_rate.map(|(pt, _)| pt) != Some(header.payload_type);
        if need_clock_rate {
            self.last_clock_rate = Some((header.payload_type, time.frequency()));

            // Keep the current report in the new payload type’s time base.
            if let Some(i) = &mut self.sender_info {
                i.info.rtp_time = MediaTime::new(i.info.rtp_time.numer(), time.frequency());
            }
        }

        RtpPacket {
            seq_no,
            time,
            header,
            payload,
            vp8_patch: None,
            source_at: now,
            nackable: false,
            last_sender_info: self.sender_info.as_ref().map(|l| l.info),
            timestamp: now,
        }
    }

    /// Rewrites the header to be the un-RTX'd original packet, and returns
    /// `data` with the original sequence number prefix stripped.
    pub(crate) fn un_rtx<'a>(&self, header: &mut RtpHeader, data: &'a [u8], pt: Pt) -> &'a [u8] {
        let mut orig_seq_no_16 = 0;

        let n = RtpHeader::read_original_sequence_number(data, &mut orig_seq_no_16);

        trace!(
            "Repaired seq no {} -> {}",
            header.sequence_number, orig_seq_no_16
        );

        header.sequence_number = orig_seq_no_16;

        header.ssrc = self.ssrc;
        header.payload_type = pt;
        header.ext_vals.rid = header.ext_vals.rid_repair.take();

        &data[n..]
    }

    // LiveKit Buffer.sendPLI, getNACKPacket and getRTCPReceiverReport use
    // the publisher buffer SSRC even on a bidirectional PeerConnection.
    fn feedback_sender(&self, local: Ssrc) -> Ssrc {
        if self.publisher_nack.is_some() { self.ssrc } else { local }
    }

    // Keep transport sequence and replay state while the source is absent.
    // A restored source must receive fresh media before reporting a clock.
    fn reset_media_events(&mut self) {
        self.check_paused_at = None;
        self.paused = true;
        self.need_paused_event = false;
        self.sender_info = None;
        self.media_clock_ready = false;
    }

    pub(crate) fn withdraw_media(&mut self) {
        self.reset_media_events();
        self.red_recent.clear();
        self.highest_red_seq = None;
        self.rejected_red.clear();
        self.red_primary_highest = (0, 0);
        self.pending_request_keyframe = None;
        self.pending_request_remb = None;
        self.last_report_arrival = None;
        if let Some(queue) = &mut self.publisher_nack {
            queue.clear_gaps();
        }
    }

    pub(crate) fn flush_receiver_requests(
        &mut self,
        sender_ssrc: Ssrc,
        feedback: &mut VecDeque<Rtcp>,
        medias: &[crate::media::Media],
    ) {
        if self.pending_request_keyframe.is_none() && self.pending_request_remb.is_none() {
            return;
        }
        // The negotiated source can change between the request and this tick.
        // Discard both requests so reusing the SSRC cannot resurrect them.
        if !super::Streams::reportable_rx(self, medias) {
            self.pending_request_keyframe = None;
            self.pending_request_remb = None;
            return;
        }
        self.maybe_create_keyframe_request(sender_ssrc, feedback);
        self.maybe_create_remb_request(sender_ssrc, feedback);
    }

    fn maybe_create_keyframe_request(
        &mut self,
        sender_ssrc: Ssrc,
        feedback: &mut VecDeque<Rtcp>,
    ) {
        let Some(kind) = self.pending_request_keyframe.take() else {
            return;
        };

        let ssrc = self.ssrc;

        match kind {
            KeyframeRequestKind::Pli => {
                self.stats.plis += 1;
                feedback.push_back(Rtcp::Pli(Pli {
                    sender_ssrc: self.feedback_sender(sender_ssrc),
                    ssrc,
                }))
            }
            KeyframeRequestKind::Fir => {
                self.stats.firs += 1;
                feedback.push_back(Rtcp::Fir(Fir {
                    sender_ssrc,
                    media_ssrc: ssrc,
                    reports: FirEntry {
                        ssrc,
                        seq_no: self.next_fir_seq_no(),
                    }
                    .into(),
                }))
            }
        }
    }

    fn maybe_create_remb_request(
        &mut self,
        sender_ssrc: Ssrc,
        feedback: &mut VecDeque<Rtcp>,
    ) {
        let Some(bitrate) = self.pending_request_remb.take() else {
            return;
        };

        feedback.push_back(Rtcp::Remb(Remb {
            sender_ssrc,
            ssrc: 0.into(),
            bitrate: bitrate.as_f64() as f32,
            ssrcs: vec![*self.ssrc],
        }))
    }

    fn next_fir_seq_no(&mut self) -> u8 {
        let x = self.fir_seq_no;
        self.fir_seq_no = self.fir_seq_no.wrapping_add(1);
        x
    }

    pub(crate) fn need_rr(&self, now: Instant, intervals: RtcpReportIntervals) -> bool {
        if self.ssrc.is_probe() {
            return false;
        }

        self.receiver_report_at(intervals).is_some_and(|at| now >= at)
    }

    pub(crate) fn create_rr_and_update(
        &mut self,
        now: Instant,
        sender_ssrc: Ssrc,
        feedback: &mut VecDeque<Rtcp>,
    ) {
        let (mut rr, telemetry_fraction_lost) = self.create_receiver_report(now);
        self.last_receiver_report = self.last_report_arrival.unwrap_or(now);
        if self.publisher_nack.is_some() && rr.reports.is_empty() {
            return;
        }
        rr.sender_ssrc = self.feedback_sender(sender_ssrc);

        if !rr.reports.is_empty() {
            let report = &rr.reports[rr.reports.len() - 1];
            self.stats.update_loss(telemetry_fraction_lost);
            self.stats.jitter = report.jitter;
        }

        let xr = self.create_extended_receiver_report(now, sender_ssrc);

        trace!(
            "Created feedback RR/XR ({:?}): {:?} {:?}",
            self.midrid, rr, xr
        );
        feedback.push_back(Rtcp::ReceiverReport(rr));
        feedback.push_back(Rtcp::ExtendedReport(xr));
    }

    /// The media reception report for this stream plus the loss fraction its telemetry uses.
    ///
    /// The report counts a repair-filled hole as still lost (see
    /// [`ReceiverRegister::charge_repair_as_loss`]) while the telemetry value keeps the
    /// loss-after-repair caliber, which is what the reference derives track quality from.
    fn create_receiver_report(&mut self, now: Instant) -> (ReceiverReport, u8) {
        let Some((mut report, telemetry_fraction_lost)) = self.register.as_mut().and_then(|r| {
            let report = if self.publisher_nack.is_some() {
                r.publisher_reception_report()
            } else {
                r.reception_report()
            };
            report.map(|rr| (rr, r.telemetry_fraction_lost()))
        }) else {
            return (
                ReceiverReport {
                    sender_ssrc: 0.into(), // set one level up
                    reports: ReportList::new(),
                },
                0,
            );
        };
        report.ssrc = self.ssrc;
        if self.publisher_nack.is_some() {
            report.jitter = self.receive_traffic.publisher_jitter();
        }

        // The middle 32 bits out of 64 in the NTP timestamp (as explained in
        // Section 4) received as part of the most recent RTCP sender report
        // (SR) packet from source SSRC_n.  If no SR has been received yet,
        // the field is set to zero.
        report.last_sr_time = {
            let t64 = self
                .sender_info
                .as_ref()
                .map_or(0u64, |l| l.info.ntp_time.as_ntp_64());

            (t64 >> 16) as u32
        };

        // The delay, expressed in units of 1/65_536 seconds, between
        // receiving the last SR packet from source SSRC_n and sending this
        // reception report block.  If no SR packet has been received yet
        // from SSRC_n, the DLSR field is set to zero.
        report.last_sr_delay = if let Some(l) = self.sender_info.as_ref() {
            let t = l.received_at;
            let delay = now - t;
            ((delay.as_micros() * 65_536) / 1_000_000) as u32
        } else {
            0
        };

        (
            ReceiverReport {
                sender_ssrc: 0.into(), // set one level up
                reports: report.into(),
            },
            telemetry_fraction_lost,
        )
    }

    fn create_extended_receiver_report(&self, now: Instant, sender_ssrc: Ssrc) -> ExtendedReport {
        // we only want to report our time to measure RTT,
        // the source will answer with Dlrr feedback, allowing us to calculate RTT
        let block = ReportBlock::Rrtr(Rrtr {
            ntp_time: now.to_system_time(),
        });
        ExtendedReport {
            ssrc: sender_ssrc,
            blocks: vec![block],
        }
    }

    pub(crate) fn received_pt(&self) -> Option<Pt> {
        self.last_clock_rate.map(|(pt, _)| pt)
    }

    pub(crate) fn bind_audio_nack(&mut self, enabled: bool) {
        // Go restarts the existing NACK queue only if the bound codec had one.
        if !self.audio_nack_bound {
            self.audio_nack_bound = true;
            self.suppress_nack(!enabled);
        }
    }

    pub(crate) fn nack_enabled(&self) -> bool {
        // Deliberately don't look at RTX is_some() here, since when using dynamic SSRC, we might need
        // to send NACK before discovering the remote RTX.
        !self.suppress_nack
    }

    pub(crate) fn with_publisher_nack(mut self, enabled: bool) -> Self {
        self.publisher_nack = enabled.then(Default::default);
        self
    }

    pub(crate) fn has_publisher_xr(&self) -> bool {
        self.publisher_nack.as_ref().is_some_and(|queue| queue.has_xr())
    }

    pub(crate) fn participant_rtt(&mut self, ms: u32) {
        if let Some(queue) = &mut self.publisher_nack {
            queue.participant_rtt(ms);
        }
    }

    pub(crate) fn reset_publisher_nack(&mut self) {
        if let Some(queue) = &mut self.publisher_nack {
            *queue = Default::default();
        }
    }

    pub(crate) fn publisher_nack_at(&self) -> Option<Instant> {
        self.publisher_nack.as_ref()?.deadline()
    }

    pub(crate) fn publisher_xr(&mut self, now: Instant, blocks: &[ReportBlock]) {
        let compact = (now.to_system_time().as_ntp_64() >> 16) as u32;
        if let Some(queue) = &mut self.publisher_nack
            && let Some(rtt) = queue.report(blocks, compact)
        {
            self.stats.rtt = Some(rtt);
        }
    }

    pub(crate) fn maybe_create_nack(
        &mut self,
        now: Instant,
        sender_ssrc: Ssrc,
        feedback: &mut VecDeque<Rtcp>,
    ) -> Option<()> {
        if !self.nack_enabled() {
            return None;
        }

        let sender_ssrc = self.feedback_sender(sender_ssrc);
        let mut emit = |mut nack: crate::rtp_::Nack| {
            nack.sender_ssrc = sender_ssrc;
            nack.ssrc = self.ssrc;

            trace!("Created feedback NACK: {:?}", nack);
            let count = nack
                .reports
                .iter()
                .map(|entry| 1 + entry.blp.count_ones() as u64)
                .sum::<u64>();
            self.stats.nacks = self.stats.nacks.saturating_add(count);
            self.receive_traffic.nack(count);
            feedback.push_back(Rtcp::Nack(nack));
        };
        if let Some(queue) = &mut self.publisher_nack {
            let pairs = queue.pairs(now);
            if pairs.is_empty() {
                return None;
            }
            for reports in ReportList::lists_from_iter(pairs) {
                emit(crate::rtp_::Nack { sender_ssrc, ssrc: self.ssrc, reports });
            }
        } else {
            self.register.as_mut().and_then(|r| r.nack_report())?.for_each(emit);
        }

        Some(())
    }

    pub(crate) fn visit_stats(&self, snapshot: &mut StatsSnapshot, now: Instant, current: bool) {
        if self.ssrc.is_probe() {
            return;
        }

        self.stats
            .fill(snapshot, self.midrid, self.sender_info.as_ref(), current.then_some(&self.receive_traffic), *self.ssrc, now);
    }

    pub(crate) fn poll_paused(&mut self) -> Option<StreamPaused> {
        if self.ssrc.is_probe() {
            return None;
        }

        if !self.need_paused_event {
            return None;
        }

        self.need_paused_event = false;

        debug!(
            "{} StreamRx with {:?} and SSRC: {}",
            if self.paused { "Paused" } else { "Unpaused" },
            self.midrid,
            self.ssrc
        );

        Some(StreamPaused {
            ssrc: self.ssrc,
            mid: self.midrid.mid(),
            rid: self.midrid.rid(),
            paused: self.paused,
        })
    }

    /// Poll the most recent sender info and when it was received
    pub(crate) fn poll_sender_info(&mut self) -> Option<(SenderInfo, Instant)> {
        let i = self.sender_info.as_mut()?;
        if i.emitted {
            return None;
        }

        i.emitted = true;

        Some((i.info, i.received_at))
    }

    pub(crate) fn reset_detected_source(&mut self) {
        // BufferBase restarts the same bucket with ResyncOnNextPacket.
        // Keep its allocation, but start fresh sequence, padding and rate state.
        // Before binding, only the peak survives, never the old sequence floor.
        let mut pending_growth = std::mem::take(&mut self.history.pending_growth);
        if let Some((peak, _)) = pending_growth.pop() {
            pending_growth.clear();
            pending_growth.push((peak, 0));
        }
        self.reset_source_recovery(SourceHistory {
            pending_growth,
            slots: self.history.slots,
            limit: self.history.limit,
            audio: self.history.audio,
            ..SourceHistory::default()
        });
        self.reset_primary_reports();
    }

    fn reset_primary_reports(&mut self) {
        // Keep an empty register object: constructing it from the crypto ROC
        // watermark would mark the very restart packet already received.
        self.register = Some(ReceiverRegister::new(None));
        self.clear_primary_measurements();
    }

    fn clear_primary_measurements(&mut self) {
        self.stats.loss = None;
        self.stats.jitter = 0;
        self.stats.rtt = None;
        self.admitted_timestamp = None;
        self.last_time = None;
        self.last_clock_rate = None;
        self.media_clock_ready = false;
        self.sender_info = None;
        self.last_receiver_report = already_happened();
    }

    pub(crate) fn reset_buffers(&mut self, max_seq_lookup: impl Fn(Ssrc) -> Option<SeqNo>) {
        if let Some(r) = &mut self.register {
            r.clear(max_seq_lookup(self.ssrc));
        }

        if let Some(r) = &mut self.register_rtx {
            r.clear(self.rtx.and_then(&max_seq_lookup));
        }
        if let Some(old) = &mut self.previous_repair
            && let Some(r) = &mut old.1
        {
            r.clear(max_seq_lookup(old.0));
        }
    }

    #[must_use]
    pub(crate) fn change_ssrc(&mut self, ssrc: Ssrc) -> bool {
        // Avoid flapping
        if ssrc == self.ssrc || Some(ssrc) == self.previous_ssrc {
            return false;
        }

        debug!(
            "Change main SSRC: {} -> {} {:?}",
            self.ssrc, ssrc, self.midrid
        );

        // Remember which was the previous in case a stray packet turns up
        // so do we don't go "backwards".
        self.previous_ssrc = Some(self.ssrc);
        self.retired_primary_through = None;
        self.reset_publisher_nack();
        self.cname = None;
        self.ssrc = ssrc;
        self.previous_repair = None;
        self.retired_repair = None;
        self.restart_receive_traffic();

        // The new SSRC initializes its own register on the first packet.
        self.register = None;
        self.clear_primary_measurements();
        self.fir_seq_no = 0;
        self.reset_roc = None;

        // Note: We don't reset the RTX register here, as the RTX SSRC is managed separately
        // via maybe_reset_rtx() and is not directly tied to the main SSRC change.

        true
    }

    pub(crate) fn release_rtx(&mut self, repair: Ssrc) {
        if self.rtx == Some(repair) {
            self.rtx = None;
            self.register_rtx = None;
        }
        if self.previous_rtx() == Some(repair) {
            self.previous_repair = None;
        }
    }

    pub(crate) fn maybe_reset_rtx(&mut self, rtx: Ssrc) {
        if let Some(current) = self.rtx {
            if current == rtx {
                return;
            }

            debug!(
                "Change RTX SSRC {} -> {} for main SSRC: {} {:?}",
                current, rtx, self.ssrc, self.midrid
            );
        } else {
            debug!("SSRC {} associated with RTX: {}", self.ssrc, rtx);
        }

        let restored = self
            .previous_repair
            .take()
            .filter(|old| old.0 == rtx)
            .and_then(|old| old.1);
        self.previous_repair = self
            .rtx
            .map(|ssrc| Box::new((ssrc, self.register_rtx.take())));
        if self.retired_repair(rtx) {
            self.retired_repair = None;
        }
        self.rtx = Some(rtx);
        self.register_rtx = restored;
    }

    /// Reset the current rollover counter (ROC).
    ///
    /// This is used in scenarios where we use a single sequence number across all
    /// receivers of the same stream (as opposed to a sequence number unique per peer).
    ///
    /// [RFC3711](https://datatracker.ietf.org/doc/html/rfc3711#section-3.3.1):
    ///
    /// > Receivers joining an on-going session MUST be given the
    /// > current ROC value using out-of-band signaling such as key-management
    /// > signaling.  Furthermore, the receiver SHALL initialize s_l to the RTP
    /// > sequence number (SEQ) of the first observed SRTP packet (unless the
    /// > initial value is provided by out of band signaling such as key
    /// > management).
    pub fn reset_roc(&mut self, roc: u64) {
        self.retired_primary_through = None;
        self.reset_publisher_nack();
        self.register = None;
        self.register_rtx = None;
        if let Some(old) = &mut self.previous_repair {
            old.1 = None;
        }
        self.red_recent.clear();
        self.highest_red_seq = None;
        self.rejected_red.clear();
        self.red_primary_highest = (0, 0);
        self.reset_roc = Some(roc);
    }

    pub(crate) fn is_midrid(&self, midrid: MidRid) -> bool {
        midrid.special_equals(&self.midrid)
    }
}

impl StreamRxStats {
    fn update_loss(&mut self, fraction_lost: u8) {
        self.loss = Some(fraction_lost as f32 / u8::MAX as f32)
    }

    pub(crate) fn fill(
        &self,
        snapshot: &mut StatsSnapshot,
        midrid: MidRid,
        sender_info: Option<&LastSenderInfo>,
        source: Option<&crate::receive_traffic::Tracker>,
        primary_ssrc: u32,
        now: Instant,
    ) {
        if self.bytes == 0 {
            return;
        }

        let (primary_expected, primary_received, primary_out_of_order, primary_padding) =
            source.map(|s| s.quality_counts()).unwrap_or_default();
        let stats = MediaIngressStats {
            primary_source_id: source.map_or(0, |s| s.source_id()),
            primary_ssrc,
            mid: midrid.mid(),
            rid: midrid.rid(),
            bytes: self.bytes,
            packets: self.packets,
            primary_expected,
            primary_received,
            primary_out_of_order,
            primary_padding,
            firs: self.firs,
            plis: self.plis,
            nacks: self.nacks,
            jitter: self.jitter,
            rtt: self.rtt,
            loss: self.loss,
            timestamp: now,
            remote: sender_info.map(|l| RemoteEgressStats {
                bytes: l.info.sender_octet_count as u64,
                packets: l.info.sender_packet_count as u64,
            }),
        };

        // Several SSRCs can back a given (mid, rid) tuple. For example, Firefox creates new SSRCs
        // when a Transceiver transitions from send -> inactive -> send. In order to continue
        // correctly reporting stats for this (mid, rid) pair we need to merge the stats across all
        // the SSRCs that have been used.
        snapshot
            .ingress
            .entry(midrid)
            .and_modify(|s| s.merge_by_mid_rid(&stats))
            .or_insert(stats);
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct RegisterUpdateReceipt {
    pub time: MediaTime,
    pub is_new_packet: bool,
    /// The packet filled a sequence number already inside the reported range instead of extending
    /// it, i.e. it was a repair of a loss the reception report had already counted.
    pub hole_fill: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replacement_ssrc_starts_a_new_tracker_count_without_losing_transport_totals() {
        let now = Instant::now();
        let mut stream = StreamRx::new(
            7.into(),
            MidRid("mid".into(), None),
            false,
            Duration::from_millis(1500),
        )
        .with_publisher_nack(true);
        let receive = |stream: &mut StreamRx, seq: u64| {
            stream.handle_rtp(
                now,
                RtpHeader { ssrc: stream.ssrc(), ..Default::default() },
                Arc::from([1u8, 2]),
                seq.into(),
                MediaTime::new(seq, Frequency::NINETY_KHZ),
                2,
                true,
            );
        };
        receive(&mut stream, 65535);
        receive(&mut stream, 65536);
        stream.stats.update_loss(64);
        stream.stats.jitter = 900;
        stream.stats.rtt = Some(Duration::from_millis(30));
        assert!(!stream.change_ssrc(7.into()));
        assert_eq!(stream.media_packets_received(), 2);
        assert!(stream.change_ssrc(8.into()));
        assert_eq!(stream.media_packets_received(), 0);
        receive(&mut stream, 1);
        assert!(!stream.change_ssrc(7.into()));
        assert_eq!(stream.media_packets_received(), 1);
        let mut snapshot = StatsSnapshot::new(now);
        stream.visit_stats(&mut snapshot, now, true);
        let stats = &snapshot.ingress[&stream.midrid];
        assert_eq!(stats.primary_ssrc, 8);
        assert_eq!((stats.packets, stats.bytes), (3, 6));
        assert_eq!((stats.loss, stats.jitter, stats.rtt), (None, 0, None));
    }

    #[test]
    fn publisher_nack_and_red_restart_on_reused_publication() {
        let now = Instant::now();
        let mut stream = StreamRx::new(
            7.into(),
            MidRid("mid".into(), None),
            false,
            Duration::from_millis(1500),
        )
        .with_publisher_nack(true);
        let queue = stream.publisher_nack.as_mut().unwrap();
        queue.received(10, now);
        queue.received(12, now);
        assert!(stream.publisher_nack_at().is_some());
        stream.remember_recent(12.into(), 900);
        assert_eq!(stream.livekit_red_depth(12.into()), 0);
        stream.request_keyframe(KeyframeRequestKind::Pli);
        stream.request_remb(Bitrate::bps(100_000));

        stream.restart_receive_traffic();
        let mut feedback = VecDeque::new();
        let later = now + Duration::from_millis(30);
        stream.maybe_create_nack(later, 9.into(), &mut feedback);
        assert!(feedback.is_empty());
        assert!(stream.pending_request_keyframe.is_none());
        assert!(stream.pending_request_remb.is_none());
        assert!(stream.red_recent.is_empty());
        assert_eq!(stream.livekit_red_depth(60.into()), 0);

        // The first packet seeds a new sequence window. Only 61 is missing.
        let queue = stream.publisher_nack.as_mut().unwrap();
        queue.received(60, later);
        assert!(queue.deadline().is_none());
        queue.received(62, later);
        let pairs = queue.pairs(later + Duration::from_millis(30));
        assert_eq!(pairs.len(), 1);
        assert_eq!((pairs[0].pid, pairs[0].blp), (61, 0));
    }

    #[test]
    fn sender_clock_order_waits_for_media_in_each_epoch() {
        let now = already_happened();
        let mut stream = StreamRx::new(
            7.into(),
            MidRid("mid".into(), None),
            false,
            Duration::from_millis(1500),
        );
        let report = |seconds, ticks| SenderInfo {
            ssrc: 7.into(),
            ntp_time: std::time::UNIX_EPOCH + Duration::from_secs(seconds),
            rtp_time: MediaTime::new(ticks, Frequency::SECONDS),
            sender_packet_count: 1,
            sender_octet_count: 100,
        };
        for epoch in 0..3 {
            stream.set_sender_info(now, report(30, 40000));
            assert!(stream.sender_info.is_none());
            for (seq, data) in [(9u64, &[][..]), (10, &[1u8][..])] {
                let header = RtpHeader {
                    payload_type: Pt::new_with_value(96),
                    ssrc: 7.into(),
                    ..Default::default()
                };
                let packet = stream.handle_rtp(
                    now,
                    header,
                    data.into(),
                    seq.into(),
                    MediaTime::new(seq, Frequency::NINETY_KHZ),
                    data.len(),
                    true,
                );
                assert!(packet.last_sender_info.is_none());
                if data.is_empty() {
                    stream.set_sender_info(now, report(30, 40000));
                    assert!(stream.sender_info.is_none());
                }
            }
            stream.set_sender_info(now, report(20, 100));
            assert_eq!(
                stream.poll_sender_info().unwrap().0.rtp_time,
                MediaTime::new(100, Frequency::NINETY_KHZ)
            );
            // 50,000 seconds at 90 kHz spans a complete timestamp cycle.
            stream.set_sender_info(now, report(50_020, 205_032_804));
            assert_eq!(
                stream.poll_sender_info().unwrap().0.rtp_time.numer(),
                4_500_000_100
            );
            if epoch == 0 {
                stream.restart_receive_traffic();
            } else {
                stream.reset_detected_source();
            }
        }
    }

    #[test]
    fn paused_timestamp_repair_moves_time_forward() {
        let now = already_happened();
        let mut stream = StreamRx::new(
            7.into(),
            MidRid("mid".into(), None),
            false,
            Duration::from_millis(1500),
        );
        let previous_time = 1;
        stream.last_time = Some(MediaTime::new(previous_time, Frequency::NINETY_KHZ));
        stream.paused = true;

        let header = RtpHeader {
            payload_type: Pt::new_with_value(96),
            sequence_number: 42,
            timestamp: 0,
            ssrc: 7.into(),
            ..Default::default()
        };

        let seq_no = stream.extend_seq(&header, false, |_| None);
        let receipt = stream.update_register(now, &header, Frequency::NINETY_KHZ, false, seq_no);

        assert!(
            receipt.time.numer() > previous_time,
            "expected repaired media time to move forward"
        );
        assert!(!stream.paused);
    }

    /// Feed packets `(seq, rtp_time)` into a fresh stream, as received on the wire.
    #[test]
    fn audio_nack_survives_timestamp_restart_until_publication_rebind() {
        for enabled in [false, true] {
            let mut stream = stream_with(&[]);
            stream.bind_audio_nack(enabled);
            stream.reset_detected_source();
            stream.bind_audio_nack(!enabled);
            assert_eq!(stream.nack_enabled(), enabled);
            stream.restart_receive_traffic();
            stream.bind_audio_nack(!enabled);
            assert_eq!(stream.nack_enabled(), !enabled);
        }
    }

    #[test]
    fn cname_follows_primary_ssrc_not_timestamp_or_repair_changes() {
        let mut stream = stream_with(&[]);
        let report = |stream: &mut StreamRx, name: &str| {
            let mut values = ReportList::new();
            values.push((SdesType::CNAME, name.to_owned()));
            let sdes = crate::rtp_::Sdes { ssrc: stream.ssrc(), values };
            stream.handle_rtcp(already_happened(), RtcpFb::SourceDescription(sdes));
        };
        report(&mut stream, "previous");
        stream.reset_detected_source();
        stream.maybe_reset_rtx(17.into());
        assert!(!stream.change_ssrc(7.into()));
        assert_eq!(stream.cname(), Some("previous"));

        assert!(stream.change_ssrc(8.into()));
        assert_eq!(stream.cname(), None);
        report(&mut stream, "");
        assert_eq!(stream.cname(), None);
        report(&mut stream, "replacement");
        assert!(!stream.change_ssrc(7.into()));
        assert_eq!(stream.cname(), Some("replacement"));
    }

    fn stream_with(packets: &[(u16, u32)]) -> StreamRx {
        let now = already_happened();
        let mut stream = StreamRx::new(
            7.into(),
            MidRid("mid".into(), None),
            false,
            Duration::from_millis(1500),
        );
        for (seq, ts) in packets {
            let header = RtpHeader {
                payload_type: Pt::new_with_value(111),
                sequence_number: *seq,
                timestamp: *ts,
                ssrc: 7.into(),
                ..Default::default()
            };
            let seq_no = stream.extend_seq(&header, false, |_| None);
            stream.update_register(now, &header, Frequency::FORTY_EIGHT_KHZ, false, seq_no);
        }
        stream
    }

    #[test]
    fn red_locate_seq_single_hole_regardless_of_frame_duration() {
        // 20 ms frames, then a 40 ms frame at seq 12, then 20 ms again. Seq 13 lost.
        let stream = stream_with(&[(10, 0), (11, 960), (12, 1920), (14, 4800)]);

        // Block at the time of seq 13 (1920 + 1920): the only hole between 12 and 14.
        assert_eq!(stream.red_locate_seq(14.into(), 3840), Some(13.into()));
    }

    #[test]
    fn red_locate_seq_several_holes_need_uniform_spacing() {
        // Seq 11, 12, 13 lost; 10 and 14 bracket them 4 frames apart: unambiguous.
        let stream = stream_with(&[(10, 0), (14, 3840)]);
        assert_eq!(stream.red_locate_seq(14.into(), 960), Some(11.into()));
        assert_eq!(stream.red_locate_seq(14.into(), 1920), Some(12.into()));
        assert_eq!(stream.red_locate_seq(14.into(), 2880), Some(13.into()));
        // Not on a slot: skip rather than guess.
        assert_eq!(stream.red_locate_seq(14.into(), 1000), None);

        // Same holes, but one of the lost frames was longer (span not a multiple): every block
        // is skipped, none is misplaced.
        let stream = stream_with(&[(10, 0), (14, 4800)]);
        for t in [960, 1920, 2880, 3840] {
            assert_eq!(stream.red_locate_seq(14.into(), t), None, "time {t}");
        }
    }

    #[test]
    fn red_locate_seq_rejects_known_and_recovered_frames() {
        let mut stream = stream_with(&[(10, 0), (14, 3840)]);

        // A block for a frame we already have is not a recovery.
        assert_eq!(stream.red_locate_seq(14.into(), 0), None);

        // Once recovered, the seq is neither a hole nor NACKed, and a later block for the same
        // frame is rejected instead of being pushed into a neighbouring hole.
        stream.mark_red_recovered(12.into(), 1920);
        assert_eq!(stream.red_locate_seq(14.into(), 1920), None);
        assert!(!stream.is_new_packet(None, 12.into()));
        let nacked: Vec<SeqNo> = stream
            .register
            .as_mut()
            .unwrap()
            .nack_report()
            .into_iter()
            .flatten()
            .flat_map(|n| {
                n.reports
                    .iter()
                    .flat_map(|r| r.into_iter(10.into()))
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(nacked, vec![11.into(), 13.into()]);

        // The remaining holes are still found (11 and 13 are single-hole brackets now).
        assert_eq!(stream.red_locate_seq(14.into(), 960), Some(11.into()));
        assert_eq!(stream.red_locate_seq(14.into(), 2880), Some(13.into()));
    }

    #[test]
    fn red_locate_seq_limits_recovery_depth() {
        let mut packets = vec![(10u16, 0u32)];
        // Seq 11 lost, then 12..=30 received at 20 ms.
        packets.extend((12..=30u16).map(|s| (s, (s as u32 - 10) * 960)));
        let stream = stream_with(&packets);
        assert_eq!(stream.red_locate_seq(30.into(), 960), None);
        assert_eq!(stream.red_locate_seq(19.into(), 960), Some(11.into()));
    }

    #[test]
    fn receiver_report_uses_supplied_intervals() {
        let mut stream = StreamRx::new(
            7.into(),
            MidRid("mid".into(), None),
            false,
            Duration::from_millis(1500),
        );
        let now = Instant::now();
        stream.last_receiver_report = now;

        assert_eq!(
            stream.receiver_report_at(RtcpReportIntervals {
                audio: Duration::from_millis(750),
                video: Duration::from_millis(500),
            }),
            Some(now + Duration::from_millis(750))
        );
    }
}
