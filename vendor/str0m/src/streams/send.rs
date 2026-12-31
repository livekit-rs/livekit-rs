#[path = "send_debug.rs"]
mod debug;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use crate::config_mod::RtcpReportIntervals;
use crate::format::CodecConfig;
use crate::format::PayloadParams;
use crate::io::DATAGRAM_MAX_PACKET_SIZE;
use crate::io::MAX_RTP_OVERHEAD;
use crate::media::KeyframeRequestKind;
use crate::media::Media;
use crate::media::MediaKind;
use crate::pacer::QueuePriority;
use crate::pacer::QueueSnapshot;
use crate::pacer::QueueState;
use crate::packet::Vp8Patch;
use crate::rtp_::MidRid;
use crate::rtp_::{Bitrate, Descriptions, Extension, ExtensionMap, ExtensionValues, Frequency};
use crate::rtp_::{MAX_BLANK_PADDING_PAYLOAD_SIZE, Sdes, SdesType};
use crate::rtp_::{MediaTime, Mid, NackEntry, ReportList, Rtcp, RtpHeader};
use crate::rtp_::{Pt, Rid, RtcpFb, SenderInfo, SenderReport, Ssrc};
use crate::rtp_::{SRTP_BLOCK_SIZE, SeqNo};
use crate::session::PacketReceipt;
use crate::stats::StatsSnapshot;
use crate::util::value_history::ValueHistory;
use crate::util::{InstantExt, already_happened, not_happening};

use super::RtpPacket;
use super::rtx_cache::RtxCache;
use super::send_queue::SendQueue;
use super::send_stats::StreamTxStats;

/// The smallest size of padding for which we attempt to use a spurious resend. For padding
/// requests smaller than this we use blank packets instead.
const MIN_SPURIOUS_PADDING_SIZE: usize = 50;

pub const DEFAULT_RTX_CACHE_DURATION: Duration = Duration::from_secs(3);

pub const DEFAULT_RTX_RATIO_CAP: Option<f32> = Some(0.15f32);

/// The budget never holds less than one full packet.
/// LiveKit Go: `pkg/sfu/rtxbudget.go:38` (`minRTXBurstBytes`).
const MIN_RTX_BURST_BYTES: usize = 1500;
/// LiveKit DownTrack.postRetransmitPackets counts sequence numbers, not RTCP entries.
const MAX_PENDING_NACKS: usize = 5000;

/// A token bucket that caps the bytes one stream retransmits in response to NACKs.
///
/// LiveKit Go: `pkg/sfu/rtxbudget.go:57-115`. Filled by `max_ratio * media bytes sent`, drained by
/// retransmitted bytes, with `burst_bytes` as the ceiling and the initial credit. A retransmission is
/// allowed while the bucket is above zero and may overdraw it, so the check needs no packet size and can run
/// before the packet is read out of the cache. Absent (`max_ratio <= 0`) means every retransmission is allowed,
/// which is Go's default: `DefaultRTXBudgetConfig` sets bursts of 4000 audio / 64000 video bytes and no ratio,
/// so the cap is off until a deployment asks for one.
#[derive(Clone, Copy, Debug)]
struct RtxBudget {
    ratio: f64,
    burst: f64,
    tokens: f64,
    media_bytes: u64,
    media_bytes_seen: u64,
}

impl RtxBudget {
    fn new(max_ratio: f64, burst_bytes: usize) -> Option<Self> {
        if max_ratio <= 0.0 {
            return None;
        }
        let burst = burst_bytes.max(MIN_RTX_BURST_BYTES) as f64;
        Some(RtxBudget {
            ratio: max_ratio,
            burst,
            tokens: burst,
            media_bytes: 0,
            media_bytes_seen: 0,
        })
    }

    fn on_media_sent(&mut self, size: usize) {
        self.media_bytes = self.media_bytes.wrapping_add(size as u64);
    }

    /// Refill from the media bytes sent since the last check, capped at the burst.
    fn allow(&mut self) -> bool {
        let delta = self.media_bytes.wrapping_sub(self.media_bytes_seen);
        self.media_bytes_seen = self.media_bytes;
        // Go's min propagates NaN, including infinity times a zero delta.
        // f64::min would instead grant a fresh burst on every such check.
        self.tokens += self.ratio * delta as f64;
        if self.tokens > self.burst {
            self.tokens = self.burst;
        }
        self.tokens > 0.0
    }

    fn spend(&mut self, size: usize) {
        self.tokens -= size as f64;
    }
}

/// A recently sampled view of an outgoing stream's send queue.
///
/// str0m refreshes this information as part of its regular pacer and bandwidth-estimation
/// processing. Reading it does not cause a new value to be computed.
pub trait StreamTxQueueInfo {
    /// When this queue information was sampled.
    ///
    /// Compare this value between reads to determine whether str0m has computed a new sample.
    fn created_at(&self) -> Instant;

    /// Total number of bytes in the queue.
    fn byte_size(&self) -> usize;

    /// Total number of packets in the queue.
    fn packet_count(&self) -> usize;

    /// When the first packet still in the queue was enqueued.
    fn first_unsent(&self) -> Option<Instant>;
}

impl StreamTxQueueInfo for QueueSnapshot {
    fn created_at(&self) -> Instant {
        self.created_at
    }

    fn byte_size(&self) -> usize {
        self.byte_size
    }

    fn packet_count(&self) -> usize {
        self.packet_count as usize
    }

    fn first_unsent(&self) -> Option<Instant> {
        self.first_unsent
    }
}

/// Outgoing encoded stream.
///
/// RTCP sender history for a temporarily detached downtrack. Publisher
/// clock samples and subscriber RTT observations belong to the old binding.
#[derive(Debug)]
pub struct SenderResumeState {
    ssrc: Ssrc,
    packets: u32,
    octets: u32,
    last_rtp: Option<u64>,
    playout: Option<crate::playout::Playout>,
}

/// A stream is a primary SSRC + optional RTX SSRC.
///
/// This is RTP level API. For frame level API see [`Rtc::writer`][crate::Rtc::writer].
#[derive(Debug)]
pub struct StreamTx {
    /// Per-downtrack estimator participation. Header extensions and TWCC
    /// send registration are suppressed for configured unmanaged tracks only.
    bwe_participating: bool,
    primary_padding_muted: bool,
    primary_padding_paused: bool,
    /// Unique identifier of the remote encoded stream.
    ssrc: Ssrc,

    /// Identifier of a resend (RTX) stream. If we are doing resends.
    rtx: Option<Ssrc>,

    /// The Media mid and rid this stream belongs to.
    midrid: MidRid,

    /// Set on first handle_timeout.
    kind: Option<MediaKind>,

    /// Set on first handle_timeout.
    cname: Option<String>,
    subscription_sdes: bool,

    /// The last main payload clock rate that was sent.
    clock_rate: Option<Frequency>,

    /// If we are doing seq_no ourselves (frame mode or SSRC 0 probing).
    seq_no: SeqNo,

    /// If we are using RTX, this is the seq no counter.
    seq_no_rtx: SeqNo,

    /// The last seq_no that we sent, either by increasing seq_no ourselves (media API), or by
    /// direct RTP mode writing.
    last_sent_seq_no: SeqNo,
    // Extra wire sequence numbers consumed by primary-SSRC padding.
    primary_offset: u64,
    primary_boundary: Option<(Pt, u32, bool)>,
    // Logical gap start -> (exclusive end, primary padding offset at the gap).
    primary_gaps: BTreeMap<u64, (u64, u64)>,
    debug_primary: debug::PrimaryPacketHistory,
    playout: Option<crate::playout::Playout>,
    pub(crate) playout_negotiated: bool,
    rr_rtt: crate::receiver_report_rtt::Tracker,
    // Go RTPStatsSender keeps separate counters for each SSRC.
    publisher_clock_required: bool,
    publisher_paused: bool,
    // SSRC, extended offset, rate and extended input timestamp at the switch.
    publisher_clock: Option<(u32, u64, Frequency, u64)>,
    publisher_report: Option<(SenderInfo, Instant, u64)>,
    // Only simulcast switches allocate storage for the other two layers.
    inactive_reports: Vec<(SenderInfo, Instant, u64)>,
    publisher_sample: Option<(std::time::SystemTime, u64, Frequency)>,
    publisher_slow: bool,
    last_forwarded_sr_rtp: Option<u64>,
    sr_packets: u32,
    sr_octets: u32,

    /// Most recent RTP output across primary, retransmission and padding.
    last_emitted: Option<Instant>,

    /// Last written media + wallclock time.
    rtp_and_wallclock: Option<(u32, Instant)>,
    last_rtp_write_seq: Option<SeqNo>,
    unfinished_timestamp: Option<u32>,

    /// Queue of packets to send.
    ///
    /// The packets here do not have correct sequence numbers, header extension values etc.
    /// They must be updated when we are about to send.
    send_queue: SendQueue,

    /// The queue information sampled during the latest pacer update.
    queue_info: Option<QueueSnapshot>,

    /// Whether this sender is to be unpaced in BWE situations.
    ///
    /// Audio defaults to not being paced.
    unpaced: Option<bool>,

    /// Origin of the logical subscription millisecond retransmission clock.
    nack_epoch: Option<Instant>,
    /// Receiver-policy counters are explicitly enabled, independent of native RTX behavior.
    remote_feedback: Option<crate::remote_feedback::RemoteFeedbackMeter>,
    remote_feedback_rtt: Duration,
    remote_feedback_generation: u64,
    /// Raw requests waiting for the next retransmission batch.
    pending_nacks: VecDeque<u16>,
    /// Scheduled resends due to NACK or spurious padding.
    resends: VecDeque<Resend>,

    /// Requested padding, that has not been turned into packets yet.
    padding: usize,

    /// Dummy packet for resends. Used between poll_packet and poll_packet_padding
    blank_packet: RtpPacket,

    /// Cache of sent packets to be able to answer to NACKs as well as
    /// sending spurious resends as padding.
    rtx_cache: RtxCache,

    pub(crate) retained_opus_nack: bool,
    pub(crate) send_abs_time: bool,
    pub(crate) interceptor_twcc: bool,
    pub(crate) abs_send_time_clock: Option<fn() -> Instant>,

    /// Determines retransmitted bytes ratio value to clear queued resends.
    rtx_ratio_cap: Option<f32>,

    /// Per-stream retransmission byte budget, or `None` when uncapped.
    rtx_budget: Option<RtxBudget>,

    /// NACKed packets dropped because the budget ran out, `[audio, video]`.
    /// LiveKit Go counts these into `livekit_rtx_capped_total{kind}` (`pkg/sfu/downtrack.go:2602`).
    rtx_capped: [u64; 2],

    /// Ignore incoming NACKs (fixed LiveKit `FlagStopRTXOnPLI`): set when the
    /// application forwards a subscriber PLI, cleared when it sends a keyframe.
    nack_throttled: bool,
    rtx_max_spatial: Option<i32>,

    /// Last time we produced a SR.
    last_sender_report: Instant,

    /// If we have a pending incoming keyframe request.
    pending_request_keyframe: Option<KeyframeRequestKind>,

    /// If we have a pending incoming remb request.
    pending_request_remb: Option<Bitrate>,

    /// Statistics of outgoing data.
    ///
    /// Stats are use to calculate the rtx ratio also when statistics events are disabled.
    stats: StreamTxStats,

    // downsampled rtx ratio (value, last calculation)
    rtx_ratio: (f32, Instant),

    // The _main_ PT to use for padding. This is main PT, since the poll_packet() loop
    // figures out the param.resend() RTX PT using main.
    pt_for_padding: Option<Pt>,

    /// Whether a receiver report has been received for this SSRC, thus acknowledging
    /// that the receiver has bound the Mid/Rid tuple to the SSRC and no longer
    /// needs to be sent on every packet
    remote_acked_ssrc: bool,

    // Same as `remote_acked_ssrc`, but for the RTX SSRC
    remote_acked_rtx_ssrc: bool,

    /// MTU warn threshold; used to cap spurious-padding RTX cache lookups.
    mtu_warn: usize,
}

/// RTP packet data to enqueue on a direct RTP send stream.
///
/// The payload is the RTP payload only, without the RTP header.
///
/// Optional RTP fields default to the common unmarked non-nackable packet with
/// no header extension values, no CSRC entries and no VP8 rewrite.
#[derive(Debug)]
pub struct RtpWrite {
    source_at: Instant,
    pt: Pt,
    seq_no: SeqNo,
    time: u32,
    wallclock: Instant,
    marker: bool,
    padding_only: bool,
    ext_vals: ExtensionValues,
    nackable: bool,
    payload: Arc<[u8]>,
    csrc_count: usize,
    csrc: [u32; 15],
    vp8_patch: Option<Vp8Patch>,
}

// Local accounting metadata only. Pion needs an actual audio payload
// with the RTP padding bit clear to fire OnTrack.
struct StartupSilence;

// Local metadata, never serialized as an RTP extension.
pub(crate) struct DecoderFlush;

#[derive(Clone, Copy, Debug)]
struct WirePadding;

impl RtpWrite {
    // The sequencer starts the first retry cooldown at packet arrival,
    // independently of the frame clock used for sender reports.
    pub(crate) fn source_at(mut self, at: Instant) -> Self {
        self.source_at = at;
        self
    }

    /// Exclude decoder flush frames from FlexFEC without counting them as padding.
    pub fn decoder_flush(mut self) -> Self {
        self.ext_vals.user_values.set(DecoderFlush);
        self
    }

    /// Count a silent startup frame as padding without changing the wire header.
    pub fn startup_silence(mut self) -> Self {
        self.ext_vals.user_values.set(StartupSilence);
        self
    }

    /// Create a direct RTP write command.
    ///
    /// The `payload` argument is expected to be only the RTP payload, not the
    /// RTP packet header.
    ///
    /// * `pt` Payload type. Declared in the [`Media`][crate::media::Media] this
    ///        encoded stream belongs to.
    /// * `seq_no` Sequence number to use for this packet.
    /// * `time` Time in whatever the clock rate is for the media in question
    ///          (normally 90_000 for video and 48_000 for audio).
    /// * `wallclock` Real world time that corresponds to the media time in the
    ///               RTP packet. For an SFU, this can be hard to know because
    ///               RTP packets typically only contain the media time (RTP
    ///               time). In the simplest SFU setup, the wallclock could
    ///               simply be the arrival time of the incoming RTP data. For
    ///               better synchronization the SFU probably needs to weigh in
    ///               clock drifts and data provided via the statistics, receiver
    ///               reports etc.
    /// * `payload` RTP packet payload, without header.
    ///
    /// Optional fields default to an unmarked packet with no header extension
    /// values, no CSRC entries, no VP8 patch and no NACK support.
    /// [`RtpWrite::marker`] for video frame boundaries,
    /// [`RtpWrite::ext_vals`] for RTP header extension values,
    /// [`RtpWrite::nackable`] for packets that may answer incoming NACKs,
    /// [`RtpWrite::csrc`] for contributing source identifiers,
    /// [`RtpWrite::vp8_patch`] to apply a prevalidated VP8 payload descriptor patch during RTP serialization.
    pub fn new(
        pt: Pt,
        seq_no: SeqNo,
        time: u32,
        wallclock: Instant,
        payload: impl Into<Arc<[u8]>>,
    ) -> Self {
        Self {
            pt,
            seq_no,
            time,
            wallclock,
            source_at: wallclock,
            marker: false,
            padding_only: false,
            ext_vals: ExtensionValues::default(),
            nackable: false,
            payload: payload.into(),
            csrc_count: 0,
            csrc: [0; 15],
            vp8_patch: None,
        }
    }

    /// Create the one-byte RTP padding used to occupy a deliberately dropped
    /// out-of-order/gap slot while preserving recoverable earlier sequence holes.
    pub fn padding_only(pt: Pt, seq_no: SeqNo, time: u32, wallclock: Instant) -> Self {
        let mut write = Self::new(pt, seq_no, time, wallclock, vec![1]);
        write.padding_only = true;
        write
    }

    /// Send a padding-only RTP packet with the caller's actual wire marker.
    /// Unlike a dropped forwarding slot, this carries no selector boundary.
    pub fn wire_padding(pt: Pt, seq_no: SeqNo, time: u32, wallclock: Instant) -> Self {
        let mut write = Self::padding_only(pt, seq_no, time, wallclock);
        write.ext_vals.user_values.set(WirePadding);
        write
    }

    /// A full padding packet for starting a silent video SSRC.
    pub fn startup_padding(pt: Pt, seq_no: SeqNo, time: u32, wallclock: Instant) -> Self {
        let mut payload = vec![0; 255];
        payload[254] = 255;
        let mut write = Self::new(pt, seq_no, time, wallclock, payload);
        write.padding_only = true;
        write
    }

    /// Set the RTP marker bit. For a dropped slot this records the
    /// selector's frame boundary locally. Dropped slots have M=0 on wire.
    pub fn marker(mut self, marker: bool) -> Self {
        self.marker = marker;
        self
    }

    /// Set RTP header extension values.
    pub fn ext_vals(mut self, ext_vals: ExtensionValues) -> Self {
        self.ext_vals = ext_vals;
        self
    }

    /// Set whether this RTP packet should respond to incoming NACKs.
    pub fn nackable(mut self, nackable: bool) -> Self {
        self.nackable = nackable;
        self
    }

    /// Set contributing source identifiers.
    ///
    /// # Panics
    ///
    /// Panics if more than 15 entries are supplied.
    pub fn csrc(mut self, csrc: &[u32]) -> Self {
        assert!(csrc.len() <= 15, "CSRC count must be <= 15");

        self.csrc = [0; 15];
        self.csrc[..csrc.len()].copy_from_slice(csrc);
        self.csrc_count = csrc.len();
        self
    }

    /// Apply a prevalidated VP8 payload descriptor patch during RTP serialization.
    ///
    /// Build the patch with [`Vp8Descriptor::patch`][crate::rtp::Vp8Descriptor::patch]
    /// when the caller already parsed the VP8 payload descriptor before
    /// constructing this write command.
    pub fn vp8_patch(mut self, patch: Vp8Patch) -> Self {
        self.vp8_patch = Some(patch);
        self
    }
}

fn source_readable(packet: &RtpPacket) -> bool {
    packet.header.ext_vals.user_values.get::<super::receive::SourceWindow>()
        .is_none_or(|window| window.readable())
}

impl StreamTx {
    pub(crate) fn new(
        ssrc: Ssrc,
        rtx: Option<Ssrc>,
        midrid: MidRid,
        enable_stats: bool,
        mtu_warn: usize,
    ) -> Self {
        debug!("Create StreamTx for SSRC: {}", ssrc);

        StreamTx {
            bwe_participating: true,
            primary_padding_muted: false,
            primary_padding_paused: false,
            ssrc,
            rtx,
            midrid,
            kind: None,
            cname: None,
            subscription_sdes: false,
            clock_rate: None,
            seq_no: SeqNo::default(),
            seq_no_rtx: Self::initial_downtrack_sequence(),
            last_sent_seq_no: 0.into(),
            primary_offset: 0,
            primary_boundary: None,
            primary_gaps: BTreeMap::new(),
            debug_primary: Default::default(),
            playout: None,
            // Direct RTP streams have no SDP owner.
            playout_negotiated: true,
            rr_rtt: Default::default(),
            publisher_clock_required: false,
            publisher_paused: false,
            publisher_clock: None,
            publisher_report: None,
            inactive_reports: Vec::new(),
            publisher_sample: None,
            publisher_slow: false,
            last_forwarded_sr_rtp: None,
            sr_packets: 0,
            sr_octets: 0,
            last_emitted: None,
            rtp_and_wallclock: None,
            last_rtp_write_seq: None,
            unfinished_timestamp: None,
            send_queue: SendQueue::new(),
            queue_info: None,
            unpaced: None,
            pending_nacks: VecDeque::new(),
            resends: VecDeque::new(),
            nack_epoch: None,
            remote_feedback: None,
            remote_feedback_rtt: Duration::from_millis(70),
            remote_feedback_generation: 0,
            padding: 0,
            blank_packet: RtpPacket::blank(),
            rtx_cache: RtxCache::new(2000, DEFAULT_RTX_CACHE_DURATION),
            retained_opus_nack: false,
            send_abs_time: true,
            interceptor_twcc: false,
            abs_send_time_clock: None,
            rtx_ratio_cap: DEFAULT_RTX_RATIO_CAP,
            rtx_budget: None,
            rtx_capped: [0, 0],
            nack_throttled: false,
            rtx_max_spatial: None,
            last_sender_report: already_happened(),
            pending_request_keyframe: None,
            pending_request_remb: None,
            stats: StreamTxStats::new(enable_stats),
            rtx_ratio: (0.0, already_happened()),
            pt_for_padding: None,
            remote_acked_ssrc: false,
            remote_acked_rtx_ssrc: false,
            mtu_warn,
        }
    }

    /// Select whether this outgoing SSRC participates in bandwidth estimation.
    /// This does not change SDP negotiation, payload/RTX forwarding, SRTP,
    /// receive feedback, or other streams sharing this transport.
    pub fn set_bwe_participating(&mut self, enabled: bool) {
        self.bwe_participating = enabled;
    }

    /// Current per-stream estimator gate. True until an owner changes it.
    pub fn bwe_participating(&self) -> bool {
        self.bwe_participating
    }

    pub(crate) fn new_probe(mtu_warn: usize) -> Self {
        let mut stream = Self::new(
            0.into(),
            None,
            MidRid(crate::media::MID_PROBE, None),
            false,
            mtu_warn,
        );
        stream.unpaced = Some(false);
        stream
    }

    pub(crate) fn set_probe_media(&mut self, mid: Mid, pt: Pt) {
        debug_assert!(self.ssrc.is_probe());
        self.midrid = MidRid(mid, None);
        self.pt_for_padding = Some(pt);
    }

    // Record actual output for the explicitly enabled receiver-feedback owner.
    pub(crate) fn observe_remote_output(
        &mut self,
        seq: u64,
        bytes: usize,
        primary: bool,
        padding: bool,
        now: Instant,
    ) {
        let position = if primary && !padding {
            self.rtx_cache.media_position(seq).unwrap_or(seq)
        } else {
            seq
        };
        self.output_meter()
            .sent_at_position(seq, position, bytes, primary, padding, now);
    }

    /// Start the downstream sequencer clock at logical subscription bind.
    /// Keep the feedback meter lazy until there is actual sender activity.
    pub fn bind_nack_clock(&mut self, now: Instant) {
        self.nack_epoch = Some(now);
        if let Some(meter) = &mut self.remote_feedback {
            meter.epoch = Some(now);
        }
    }

    fn output_meter(&mut self) -> &mut crate::remote_feedback::RemoteFeedbackMeter {
        let capacity = self.rtx_cache.capacity();
        let meter = self.remote_feedback.get_or_insert_with(|| {
            let mut meter =
                crate::remote_feedback::RemoteFeedbackMeter::new(self.midrid.mid(), capacity);
            meter.epoch = self.nack_epoch;
            meter
        });
        meter.stats.generation = self.remote_feedback_generation;
        meter.stats.ssrc = *self.ssrc;
        meter.stats.rtx_ssrc = self.rtx.map(|ssrc| *ssrc);
        meter
    }

    pub(crate) fn observe_dropped_slot(&mut self, seq: u64) {
        self.output_meter().observe_primary_slot(seq, true);
    }

    pub(crate) fn observe_remote_fec(&mut self, bytes: usize, now: Instant) {
        // The repair SSRC has an independent sequence space. Never insert
        // its packets into the media sender's NACK history.
        let stats = &mut self.output_meter().stats;
        stats.packets_fec += 1;
        stats.bytes_fec += bytes as u64;
        stats.last_output_at = Some(now);
    }
    pub(crate) fn mark_probe_rtx(&mut self, bytes: usize) {
        if let Some(meter) = &mut self.remote_feedback {
            // A replay spends the same probe budget as a blank packet,
            // even when this sender is outside the tracked video set.
            meter.stats.last_padding_at = meter.stats.last_output_at;
            meter.stats.packets_probe_rtx += 1;
            meter.stats.bytes_probe_rtx += bytes as u64;
        }
    }

    pub(crate) fn remote_feedback_stats(&self) -> Option<crate::RemoteFeedbackStats> {
        let mut stats = if let Some(meter) = &self.remote_feedback {
            meter.stats
        } else {
            // Go OnREMB matches bound primary and RTX SSRCs even before media
            // flows. Keep the history lazy and leave all output clocks unset.
            self.nack_epoch?;
            if self.is_audio() {
                return None;
            }
            let mut bound = crate::RemoteFeedbackStats::empty(self.midrid.mid());
            bound.ssrc = *self.ssrc;
            bound.rtx_ssrc = self.rtx.map(|ssrc| *ssrc);
            bound.generation = self.remote_feedback_generation;
            bound
        };
        stats.is_audio = self.is_audio();
        Some(stats)
    }

    /// The (primary) SSRC of this encoded stream.
    pub fn ssrc(&self) -> Ssrc {
        self.ssrc
    }

    /// Capture continuity immediately before retiring a subscription for resume.
    pub fn take_sender_resume_state(&mut self) -> SenderResumeState {
        SenderResumeState {
            ssrc: self.ssrc,
            packets: self.sr_packets,
            octets: self.sr_octets,
            last_rtp: self.last_forwarded_sr_rtp,
            playout: self.playout.take(),
        }
    }

    /// Seed only the same primary source after its new binding is configured.
    pub fn seed_sender_resume_state(&mut self, state: SenderResumeState) {
        if state.ssrc != self.ssrc {
            return;
        }
        self.sr_packets = state.packets;
        self.sr_octets = state.octets;
        self.last_forwarded_sr_rtp = state.last_rtp;
        if let (Some(current), Some(old)) = (&mut self.playout, state.playout) {
            current.seed_snapshot(old);
        }
    }

    /// Cumulative downtrack packet and octet counts used in RTCP sender reports.
    pub fn sender_report_counts(&self) -> (u32, u32) {
        (self.sr_packets, self.sr_octets)
    }

    /// Actual primary sender generation for receiver-report RTT observations.
    pub fn receiver_report_source_id(&self) -> u64 {
        self.rr_rtt.source_id
    }
    pub(crate) fn receiver_report_rtt_ms(&self) -> u32 {
        self.rr_rtt.last_rtt_ms
    }

    /// Retire RTT history when a logical subscription reuses this sender.
    /// Does not reset SRTP, sequence numbers, retransmission caches or BWE.
    pub fn reset_receiver_report_source(&mut self) -> u64 {
        self.rr_rtt = Default::default();
        self.publisher_clock_required = false;
        self.publisher_paused = false;
        self.publisher_clock = None;
        self.inactive_reports.clear();
        self.publisher_sample = None;
        self.publisher_slow = false;
        self.publisher_report = None;
        self.last_forwarded_sr_rtp = None;
        self.sr_packets = 0;
        self.sr_octets = 0;
        self.remote_feedback_rtt = Duration::from_millis(70);
        self.playout = None;
        // These requests are polled by MID. Discard both at retirement and
        // again at bind so late feedback cannot target a replacement track.
        self.pending_request_keyframe = None;
        self.pending_request_remb = None;
        self.stats.reset_report_source();
        self.rr_rtt.source_id
    }

    /// Adapt negotiated video playout delay until acknowledged by the subscriber.
    pub fn set_adaptive_playout(&mut self, limits: (u32, u32), screen: bool) {
        self.playout = Some(crate::playout::Playout::new(limits, screen));
    }

    pub(crate) fn playout_nack(&mut self, count: u64) {
        if let Some(p) = &mut self.playout {
            p.nack(count);
        }
    }

    pub(crate) fn observe_repair_report(&mut self, report: crate::rtp_::ReceptionReport) {
        self.stats.repairs.report(report, true);
    }

    pub(crate) fn observe_receiver_report_rtt(
        &mut self,
        now: Instant,
        report: crate::rtp_::ReceptionReport,
    ) {
        let mid = self.mid();
        self.rr_rtt.report(mid, self.ssrc, report, now);
        self.stats.repairs.report(report, false);
        if let Some(p) = &mut self.playout {
            p.report(report.max_seq as u16, report.jitter, now);
        }
    }
    pub(crate) fn take_receiver_report_rtt(&mut self) -> Option<crate::ReceiverReportRtt> {
        // DownTrack.handleRTCP updates the sequencer once per compound packet.
        // Native transport RTT also accepts SR blocks and unmatched timestamps,
        // which must not change the retransmission cooldown.
        let sample = self.rr_rtt.pending.take()?;
        if sample.rtt_ms != 0 {
            self.remote_feedback_rtt = Duration::from_millis(u64::from(sample.rtt_ms));
        }
        Some(sample)
    }

    /// The resend (RTX) SSRC of this encoded stream.
    pub fn rtx(&self) -> Option<Ssrc> {
        self.rtx
    }

    /// Whether the remote has reported reception for this stream. LiveKit's
    /// `WritePaddingRTP` treats an earlier report as the only proof that the
    /// peer knows this SSRC, so probe padding is refused without it.
    pub(crate) fn has_receiver_report(&self, track_reports: bool) -> bool {
        // Transport statistics survive subscription reuse. LiveKit tracks
        // validated primary RR blocks separately for each logical sender.
        if track_reports {
            self.rr_rtt.has_receiver_report()
        } else {
            self.stats.has_receiver_report()
        }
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

    /// Information sampled during the latest pacer update for this stream's send queue.
    ///
    /// This is `None` until the pacer has observed the stream for the first time.
    /// Calling this method does not refresh the information; use
    /// [`StreamTxQueueInfo::created_at()`] to determine whether a new sample is available.
    pub fn queue_info(&self) -> Option<&dyn StreamTxQueueInfo> {
        self.queue_info
            .as_ref()
            .map(|info| info as &dyn StreamTxQueueInfo)
    }

    /// Configure the RTX (resend) cache.
    ///
    /// This determines how old incoming NACKs we can reply to.
    ///
    /// `rtx_ratio_cap` determines when to clear queued resends because of too many resends,
    /// i.e. if `tx_sum / (rtx_sum + tx_sum) > rtx_ratio_cap`. `None` disables this functionality
    /// so all queued resends will be sent.
    ///
    /// The default is 1024 packets over 3 seconds and RTX cache drop ratio of 0.15.
    pub fn set_rtx_cache(
        &mut self,
        max_packets: usize,
        max_age: Duration,
        rtx_ratio_cap: Option<f32>,
    ) {
        // Dump old cache to avoid having to deal with resizing logic inside the cache impl.
        self.rtx_cache = RtxCache::new(max_packets, max_age);
        self.clear_retransmissions();
        if rtx_ratio_cap.is_some() {
            self.stats
                .bytes_transmitted
                .get_or_insert_with(ValueHistory::default);
            self.stats
                .bytes_retransmitted
                .get_or_insert_with(ValueHistory::default);
        } else {
            self.stats.bytes_transmitted = None;
            self.stats.bytes_retransmitted = None;
        }
        self.rtx_ratio_cap = rtx_ratio_cap;
    }

    /// Cap the bytes this stream retransmits for NACKs, as a fraction of the media bytes it sends.
    ///
    /// LiveKit Go: `newRTXBudget` (`pkg/sfu/rtxbudget.go`). `max_ratio <= 0.0` removes the cap, which is the
    /// upstream default; `burst_bytes` is the credit available before any media bytes have been sent and is
    /// floored at one full packet. This is independent of [`StreamTx::set_rtx_cache`], which bounds the cache by
    /// a ratio of *packet counts* and clears the whole queue when exceeded.
    pub fn set_rtx_budget(&mut self, max_ratio: f64, burst_bytes: usize) {
        self.rtx_budget = RtxBudget::new(max_ratio, burst_bytes);
        self.order_repairs();
    }

    fn order_repairs(&mut self) {
        // Go sorts a budgeted batch once, newest extended sequence first.
        // Without a budget, preserve the receiver's request order.
        if self.rtx_budget.is_some() && self.resends.len() > 1 {
            self.resends
                .make_contiguous()
                .sort_unstable_by_key(|r| std::cmp::Reverse(r.seq_no));
        }
    }

    /// Whether this stream currently caps retransmissions at all.
    pub fn rtx_budget_enabled(&self) -> bool {
        self.rtx_budget.is_some()
    }

    /// NACKed packets dropped for being over the retransmission budget, `[audio, video]`.
    pub(crate) fn rtx_capped(&self) -> [u64; 2] {
        self.rtx_capped
    }

    /// Set whether this stream is unpaced or not.
    ///
    /// This is only relevant when BWE (Bandwidth Estimation) is enabled. By default, audio is unpaced
    /// thus not held to a steady send rate by the Pacer.
    ///
    /// This overrides the default behavior.
    pub fn set_unpaced(&mut self, unpaced: bool) {
        self.unpaced = Some(unpaced);
    }

    /// Write RTP packet to a send stream.
    ///
    /// The write command carries the RTP payload and optional RTP metadata.
    pub fn write_rtp(&mut self, rtp: RtpWrite) {
        let RtpWrite {
            source_at,
            pt,
            seq_no,
            time,
            wallclock,
            marker,
            padding_only,
            mut ext_vals,
            nackable,
            mut payload,
            csrc_count,
            csrc,
            vp8_patch,
        } = rtp;

        if let Some(filter) = ext_vals.user_values.get::<crate::media::PayloadFilter>() {
            (filter.0)(&mut payload, marker);
            ext_vals.user_values.remove::<crate::media::PayloadFilter>();
        }

        if self.seq_no <= seq_no {
            self.seq_no = (*seq_no).saturating_add(1).into();
        }
        let first_call = self.rtp_and_wallclock.is_none();

        if first_call && seq_no.roc() > 0 {
            // TODO: make it possible to supress this.
            warn!(
                "First SeqNo has non-zero ROC ({}), which needs out-of-band signalling \
                to remote peer",
                seq_no.roc()
            );
        }

        // This 1 in clock frequency will be fixed in poll_output.
        let media_time = MediaTime::from_secs(time as u64);
        let Some(wire_seq) = self.map_primary_sequence(seq_no) else {
            return;
        };
        if self.last_rtp_write_seq.is_none_or(|last| seq_no >= last) {
            self.rtp_and_wallclock = Some((time, wallclock));
            self.last_rtp_write_seq = Some(seq_no);
            if (!padding_only && !payload.is_empty()) || (padding_only && payload.len() == 1) {
                self.unfinished_timestamp = (!marker).then_some(time);
            }
        }
        let seq_no = wire_seq;
        // DownTrack.GetDelayExtension runs before pacer.Enqueue. A later
        // report or subscription change cannot rewrite queued extensions.
        if ext_vals.play_delay_min.is_some()
            && let Some(playout) = &mut self.playout
        {
            let delay = if self.playout_negotiated {
                playout.queue_extension(*seq_no as u16)
            } else {
                None
            };
            ext_vals.play_delay_min = delay.map(|(min, _)| MediaTime::from_millis(u64::from(min)));
            ext_vals.play_delay_max = delay.map(|(_, max)| MediaTime::from_millis(u64::from(max)));
        }
        let header = RtpHeader {
            csrc_count,
            has_padding: padding_only,
            sequence_number: *seq_no as u16,
            marker,
            payload_type: pt,
            timestamp: time,
            ssrc: self.ssrc,
            csrc,
            ext_vals,
            ..Default::default()
        };

        let packet = RtpPacket {
            seq_no,
            time: media_time,
            header,
            payload,
            vp8_patch,
            source_at,
            nackable,
            // The overall idea for str0m is to only drive time forward from handle_input. If we
            // used a "now" argument to write_rtp(), we effectively get a second point that also need
            // to move time forward _for all of Rtc_ – that's too complicated.
            //
            // Instead we set a future timestamp here. When time moves forward in the "regular way",
            // in handle_timeout() we delegate to self.send_queue.handle_timeout() to mark the enqueued
            // timestamp of all packets that are about to be sent.
            timestamp: not_happening(),

            // This is only relevant for incoming RTP packets.
            last_sender_info: None,
        };

        self.send_queue.push(packet);
    }

    // As in Go RTPMunger, padding changes the offset for future packets only.
    // A late write must consume its original slot exactly once, never an index
    // already used for padding. Store ranges rather than expanding large gaps.
    fn map_primary_sequence(&mut self, seq: SeqNo) -> Option<SeqNo> {
        let logical = *seq;
        let wire = logical.checked_add(self.primary_offset)?;
        let Some(last) = self.last_rtp_write_seq else {
            return Some(wire.into());
        };
        if seq > last {
            if logical - *last > 1 {
                self.primary_gaps
                    .insert(*last + 1, (logical, self.primary_offset));
            }
            while let Some((_, &(end, offset))) = self.primary_gaps.first_key_value() {
                if wire.saturating_sub(end - 1 + offset) <= 1 << 15 {
                    break;
                }
                self.primary_gaps.pop_first();
            }
            return Some(wire.into());
        }
        if let Some((&start, &(end, offset))) = self.primary_gaps.range(..=logical).next_back() {
            if logical < end {
                self.primary_gaps.remove(&start);
                if start < logical {
                    self.primary_gaps.insert(start, (logical, offset));
                }
                if logical + 1 < end {
                    self.primary_gaps.insert(logical + 1, (end, offset));
                }
                let original = logical + offset;
                return ((*self.last_sent_seq_no).saturating_sub(original) <= 1 << 15)
                    .then(|| original.into());
            }
        }
        // Only an outstanding hole may be filled by late primary RTP.
        // The head and previously repaired slots are already occupied,
        // even before the first padding burst. NACKs use the RTX cache.
        None
    }

    fn padding_enabled(&self) -> bool {
        (self.ssrc.is_probe() || self.rtx.is_some()) && self.pt_for_padding.is_some()
    }

    #[cfg(test)]
    pub(crate) fn poll_packet(
        &mut self,
        now: Instant,
        exts: &ExtensionMap,
        twcc: Option<&mut u64>,
        params: &[PayloadParams],
        buf: &mut Vec<u8>,
    ) -> Option<PacketReceipt> {
        self.poll_packet_inner(now, exts, twcc, params, buf, None, None, None)
    }

    /// Suppress primary-stream padding while the video track is muted.
    pub fn set_primary_padding_muted(&mut self, muted: bool) {
        self.primary_padding_muted = muted;
    }

    /// A paused target restarts on a keyframe, so its last packet can
    /// anchor padding even if the publisher stopped before the marker.
    pub fn set_primary_padding_paused(&mut self, paused: bool) {
        self.primary_padding_paused = paused;
    }

    pub(crate) fn primary_padding_pt(&self) -> Option<Pt> {
        if self.primary_padding_muted || self.ssrc.is_probe() {
            return None;
        }
        let (pt, _, marker) = self.primary_boundary?;
        if !marker && !self.primary_padding_paused {
            return None;
        }
        let last = self.last_rtp_write_seq?;
        (self.send_queue.is_empty() && *last + self.primary_offset == *self.last_sent_seq_no)
            .then_some(pt)
    }

    /// DownTrack.WriteProbePackets inspects exactly the last six output
    /// positions. Skip holes, stale payload types and primary padding.
    pub(crate) fn recent_probe_sequences(&mut self) -> std::collections::VecDeque<u64> {
        let end = *self.last_sent_seq_no;
        // Go's unsigned end - 5 starts above end for low initial sequence
        // numbers. An empty replay list selects RTX padding in that case.
        let Some(start) = end.checked_sub(5) else {
            return Default::default();
        };
        (start..=end)
            .filter(|&seq| self.can_replay_probe(seq))
            .collect()
    }

    pub(crate) fn can_replay_probe(&mut self, seq: u64) -> bool {
        let pt = self.pt_for_padding;
        self.rtx_cache
            .get_cached_packet_by_seq_no(seq.into())
            .is_some_and(|pkt| {
                Some(pkt.header.payload_type) == pt
                    && source_readable(pkt)
                    && !pkt.header.has_padding
                    && !pkt.payload.is_empty()
            })
    }

    /// Independent blank RTP padding; never consumes queued media or NACK RTX.
    /// The scalar authorization exists only during this synchronous poll.
    pub(crate) fn poll_independent_padding(
        &mut self,
        primary: bool,
        full_probe: bool,
        now: Instant,
        exts: &ExtensionMap,
        twcc: Option<&mut u64>,
        params: &[PayloadParams],
        buf: &mut Vec<u8>,
    ) -> Option<PacketReceipt> {
        if self.ssrc.is_probe()
            || (!primary && (self.rtx.is_none() || self.pt_for_padding.is_none()))
            || self.padding != 0
        {
            return None;
        }
        self.padding = MAX_BLANK_PADDING_PAYLOAD_SIZE;
        let result = self.poll_packet_inner(now, exts, twcc, params, buf, Some((primary, full_probe)), None, None);
        self.padding = 0;
        result
    }

    pub(crate) fn poll_packet_inner(
        &mut self,
        now: Instant,
        exts: &ExtensionMap,
        twcc: Option<&mut u64>,
        params: &[PayloadParams],
        buf: &mut Vec<u8>,
        padding_on_primary: Option<(bool, bool)>,
        probe_original: Option<SeqNo>,
        remote_rtx: Option<&[Pt]>,
    ) -> Option<PacketReceipt> {
        self.prepare_nacks(now);
        let independent_padding = padding_on_primary.is_some();
        let (primary_padding, full_probe) = padding_on_primary.unwrap_or_default();
        // Polling returns a packet borrowing this stream. Copy the policy
        // before that borrow, just like the existing MID/SSRC policy fields.
        let bwe_participating = self.bwe_participating;
        let mid = self.midrid.mid();
        let rid = self.midrid.rid();
        let is_probe = self.ssrc.is_probe();
        if is_probe && twcc.is_none() {
            return None;
        }
        let ssrc_rtx = self.rtx;
        let remote_acked_ssrc = self.remote_acked_ssrc;
        let remote_acked_rtx_ssrc = self.remote_acked_rtx_ssrc;
        let send_abs_time = self.send_abs_time;
        let interceptor_twcc = self.interceptor_twcc;
        let abs_send_time_clock = self.abs_send_time_clock;
        let retained_opus_nack = self.retained_opus_nack;

        let retired_head = self.send_queue.front_is_retired();
        let predates_fec = self.send_queue.front_predates_fec();
        let mut first_repair = false;
        let (mut next, is_padding) = if let Some(original) = probe_original {
            let pkt = self.rtx_cache.get_cached_packet_by_seq_no(original)?;
            if !source_readable(pkt)
                || Some(pkt.header.payload_type) != self.pt_for_padding
                || !remote_rtx?.contains(&pkt.header.payload_type)
                || ssrc_rtx.is_none()
            {
                return None;
            }
            (NextPacket {
                kind: NextPacketKind::Resend(original),
                seq_no: self.seq_no_rtx.inc(),
                pkt,
            }, false)
        } else if primary_padding {
            let pt = self.primary_padding_pt()?;
            let (_, timestamp, _) = self.primary_boundary?;
            let seq_no: SeqNo = (*self.last_sent_seq_no + 1).into();
            let pkt = &mut self.blank_packet;
            pkt.header = RtpHeader {
                ssrc: self.ssrc,
                sequence_number: *seq_no as u16,
                payload_type: pt,
                timestamp,
                ..Default::default()
            };
            pkt.seq_no = seq_no;
            (NextPacket {
                kind: NextPacketKind::Blank(MAX_BLANK_PADDING_PAYLOAD_SIZE as u8),
                seq_no,
                pkt,
            }, true)
        } else if independent_padding {
            (self.poll_packet_padding_inner(now, false)?, true)
        } else if let Some((next, repeated)) = self.poll_packet_resend(now, remote_rtx) {
            first_repair = !repeated;
            (next, false)
        } else if let Some(next) = self.poll_packet_regular() {
            // Dropped-slot padding uses the regular send queue for ordering.
            let padding = next.pkt.header.has_padding
                || next
                    .pkt
                    .header
                    .ext_vals
                    .user_values
                    .get::<StartupSilence>()
                    .is_some();
            (next, padding)
        } else {
            let next = self.poll_packet_padding(now)?;
            (next, true)
        };

        let pop_send_queue = next.kind == NextPacketKind::Regular;
        let retired = pop_send_queue && retired_head;

        // Need the header for the receipt and modifications
        // TODO: Can we remove this?
        let header_ref = &mut next.pkt.header;

        let pt_main = header_ref.payload_type;

        // The pt in next.pkt is the "main" pt, or a RED PT folded onto its primary codec.
        let Some(param) = params
            .iter()
            .find(|p| p.pt() == pt_main || p.red() == Some(pt_main))
        else {
            // PT does not exist in the connected media.
            warn!("Media is missing PT ({}) used in RTP packet", pt_main);

            // Get rid of this packet we can't send.
            if pop_send_queue {
                self.send_queue.pop(now);
            }

            return None;
        };

        // A local RTX codec is only an offer. DownTrack retransmits on
        // the original SSRC unless the peer accepted RTX for this PT.
        let use_rtx = ssrc_rtx.is_some()
            && param.resend().is_some()
            && remote_rtx.is_none_or(|pts| pts.contains(&pt_main));
        if probe_original.is_some() && !use_rtx {
            return None;
        }
        let mut set_pt_for_padding = None;
        let mut set_cr = None;

        let mut header = match next.kind {
            NextPacketKind::Regular => {
                // A RED-wrapped packet (pt_main is the RED PT) must not be nackable: an RTX
                // resend carries the RTX PT with the primary codec's apt, so the peer would
                // parse the RED bytes as raw primary codec. RED carries its own redundancy, so
                // it does not need RTX anyway. Plain packets on this PT stay nackable.
                let is_red_packet = param.red() == Some(pt_main);
                // RFC 4585 audio NACK retransmits the original packet on the
                // primary SSRC/PT; audio does not require an RFC 4588 RTX PT.
                let audio_nack = match param.spec().codec {
                    crate::format::Codec::Opus => param.fb_nack() || retained_opus_nack,
                    crate::format::Codec::PCMU | crate::format::Codec::PCMA => param.fb_nack(),
                    _ => false,
                };
                let video_nack = param.spec().codec.is_video() && param.fb_nack();
                let can_resend =
                    !is_padding && (use_rtx || video_nack || audio_nack) && !is_red_packet;

                if !retired && use_rtx && can_resend {
                    // Remember PT We want to set these directly on `self` here, but can't
                    // because we already have a mutable borrow. We are using pt_main
                    // since the above loop figuring out param needs to be correct also
                    // for the NextPacketKind::Blank case.
                    set_pt_for_padding = Some(pt_main);
                }
                if !can_resend {
                    next.pkt.nackable = false;
                }

                let clock_rate = param.spec().rtp_clock_rate();
                set_cr = Some(clock_rate);

                // Modify the cached packet time. This is so write_rtp can use u32 media time without
                // worrying about lengthening or the clock rate.
                let time = MediaTime::new(next.pkt.time.numer(), clock_rate);
                next.pkt.time = time;

                // Modify the original (and also cached) header value.
                header_ref.ext_vals.rid_repair = None;

                header_ref.clone()
            }
            NextPacketKind::Blank(_) if primary_padding => header_ref.clone(),
            NextPacketKind::Blank(_) if is_probe => {
                // Non-media probes use their negotiated main PT and own sequence
                // counter, rather than rewriting the header for an RTX stream.
                let mut header = header_ref.clone();
                header.has_padding = true;
                header.ssrc = 0.into();
                header.sequence_number = *next.seq_no as u16;
                header
            }
            NextPacketKind::Resend(original) if !use_rtx => {
                next.seq_no = original;
                // Primary retransmissions carry no original-sequence prefix.
                header_ref.clone()
            }
            NextPacketKind::Resend(_) | NextPacketKind::Blank(_) => {
                // * For the Resend case, we will not have accepted/cached the packet unless
                //   we have a RTX PT (see logic setting next.pkt.nackable above).
                // * For the Blank case, we will only have produced blank packets if we
                //   got a "real" PTX RT, either via set_pt_for_padding above, or via
                //   the on_first_timeout() further down.
                // Either way, unwrapping this optional _should_ be correct.
                let pt_rtx = param.resend().expect("PT for resend or blank");

                // Clone header to not change the original (cached) header.
                let mut header = header_ref.clone();

                // Update clone of header (to not change the cached value).
                header.payload_type = pt_rtx;
                header.ssrc = ssrc_rtx.expect("Should have RTX SSRC for resends");
                header.sequence_number = *next.seq_no as u16;

                header.ext_vals.rid = None;
                // DownTrack.WriteProbePackets replays cached media without
                // BUNDLE identifiers. Keep the ordinary NACK binding policy.
                let bind_rtx = probe_original.is_none() && !remote_acked_rtx_ssrc;
                header.ext_vals.rid_repair = if bind_rtx { rid } else { None };
                header.ext_vals.mid = bind_rtx.then_some(mid);

                header
            }
        };

        // RTPMunger tracks the selector marker even when DownTrack sends
        // a one-byte padding packet instead of the filtered video payload.
        let dropped_end = header.has_padding
            && header.marker
            && header.ext_vals.user_values.get::<WirePadding>().is_none();
        if dropped_end {
            header.marker = false;
        }

        // Bind BUNDLE identifiers on the outgoing copy only. The cached primary
        // packet can be retransmitted on a separately acknowledged RTX SSRC.
        if Some(header.ssrc) != ssrc_rtx && !remote_acked_ssrc {
            header.ext_vals.mid = Some(mid);
            header.ext_vals.rid = rid;
        }

        // DownTrack.retransmitPacket rebuilds the repair header without
        // playout delay. A cached value can predate the latest RR adjustment.
        if matches!(next.kind, NextPacketKind::Resend(_)) {
            header.ext_vals.play_delay_min = None;
            header.ext_vals.play_delay_max = None;
        }

        // The independent API only selects Blank here. Its receipt/raw metadata
        // must describe the P bit that create_padding_packet writes into the
        // actual datagram below. Preserve the legacy native padding path.
        if independent_padding {
            header.has_padding = true;
        }

        // DownTrack.WriteProbePackets and WritePaddingRTP build fresh
        // headers with timing stamps only. BUNDLE identifiers on the first
        // blank RTX packets would inflate the measured probe byte count.
        if full_probe && matches!(next.kind, NextPacketKind::Blank(_)) {
            header.ext_vals = Default::default();
        }

        // These need to match `Extension::is_supported()` so we are sending what we are
        // declaring we support.

        // Absolute Send Time might not be enabled for this m-line.
        if send_abs_time && bwe_participating && exts.id_of(Extension::AbsoluteSendTime).is_some() {
            header.ext_vals.abs_send_time = Some(abs_send_time_clock.map_or(now, |clock| clock()));
        } else {
            // Do not leak an upstream/cache extension onto an unmanaged SSRC.
            header.ext_vals.abs_send_time = None;
        }

        // TWCC might not be enabled for this m-line.
        let twcc = twcc.filter(|_| bwe_participating);
        if let Some(sequence) = twcc.as_deref() {
            header.ext_vals.transport_cc = Some(*sequence as u16);
        } else {
            // An explicit send-side gate may suppress TWCC while keeping the
            // consolidated SDP extension map and receive feedback unchanged.
            header.ext_vals.transport_cc = None;
        }

        buf.resize(DATAGRAM_MAX_PACKET_SIZE, 0);

        let header_len = header.write_to(buf, exts);
        assert!(header_len % 4 == 0, "RTP header must be multiple of 4");
        header.has_extension = buf[0] & 0x10 != 0;
        header.header_len = header_len;

        let mut body_out = &mut buf[header_len..];

        // For resends, the original seq_no is inserted before the payload.
        let mut original_seq_len = 0;
        if let NextPacketKind::Resend(orig_seq_no) = next.kind
            && use_rtx
        {
            original_seq_len = RtpHeader::write_original_sequence_number(body_out, orig_seq_no);
            body_out = &mut body_out[original_seq_len..];
        }

        let pkt = &next.pkt;

        let body_len = match next.kind {
            NextPacketKind::Regular | NextPacketKind::Resend(_) => {
                let body_len = pkt.payload.len();
                // RTX can add an OSN and repair extensions to a full media packet.
                if body_len > body_out.len() {
                    // A regular packet stays at the FIFO head until explicitly
                    // consumed. Retrying cannot make this datagram fit.
                    if pop_send_queue {
                        self.send_queue.pop(now);
                    }
                    return None;
                }
                if let Some(patch) = pkt.vp8_patch.as_ref() {
                    patch.copy_to(pkt.payload.as_ref(), &mut body_out[..body_len]);
                } else {
                    body_out[..body_len].copy_from_slice(pkt.payload.as_ref());
                }

                // media packets are sent unpadded: the SRTP ciphers handle
                // arbitrary body lengths (the CTR scratch alignment is internal
                // to protect_rtp), and RTP-level padding breaks SFUs that
                // re-marshal forwarded packets without it while keeping the P
                // bit (observed with LiveKit -> Chrome, str0m issue #1014)
                body_len + original_seq_len
            }
            NextPacketKind::Blank(_) if full_probe => {
                // RTP permits 255 bytes. Do not round this to a 256-byte block.
                RtpHeader::do_pad(buf, header_len, 255);
                255
            }
            NextPacketKind::Blank(len) => {
                let len = RtpHeader::create_padding_packet(
                    &mut buf[..],
                    header_len,
                    len,
                    SRTP_BLOCK_SIZE,
                );

                if len == 0 {
                    return None;
                }

                len
            }
        };

        // Commit only when encoding succeeded. Failed writes never enter
        // the transport feedback register and must not consume a wire ID.
        if let Some(sequence) = twcc {
            *sequence += 1;
        }
        buf.truncate(header_len + body_len);

        #[cfg(feature = "_internal_dont_use_log_stats")]
        {
            let queued_at = match next.kind {
                NextPacketKind::Regular => Some(pkt.timestamp),
                _ => {
                    // TODO: We don't have queued at stats for Resends or blank padding.
                    None
                }
            };

            if let Some(delay) = queued_at.map(|i| now.duration_since(i)) {
                crate::log_stat!("QUEUE_DELAY", header.ssrc, delay.as_secs_f64() * 1000.0);
            }
        }

        let seq_no = next.seq_no;
        let kind = next.kind;
        let is_retransmission = matches!(kind, NextPacketKind::Resend(_));
        if Some(header.ssrc) == ssrc_rtx {
            // Go accounts both blank probes and replayed payload probes as padding.
            self.stats.repairs.sent(*seq_no as u32, first_repair, is_padding || probe_original.is_some());
        }
        if !retired && (primary_padding || kind == NextPacketKind::Regular)
            && let Some(playout) = &mut self.playout
        {
            playout.sent(*seq_no, primary_padding || is_padding || header.has_padding);
        }
        if primary_padding {
            self.rr_rtt.padding(*seq_no);
            self.rtx_cache.exclude_primary_padding(*seq_no);
            self.primary_offset += 1;
            // Force the internal boundary only after padding reaches the wire.
            // The padding packet itself keeps its marker clear.
            if let Some((_, _, marker)) = self.primary_boundary.as_mut() {
                *marker = true;
            }
            self.unfinished_timestamp = None;
            self.last_sent_seq_no = seq_no;
        }
        if kind == NextPacketKind::Regular {
            if seq_no >= self.last_sent_seq_no {
                // A dropped slot can finish an existing frame, never start a stream.
                self.primary_boundary = if retired {
                    None
                } else if !is_padding {
                    Some((header.payload_type, header.timestamp, header.marker))
                } else if header.has_padding && body_len == 1 {
                    self.primary_boundary.map(|_| (header.payload_type, header.timestamp, dropped_end))
                } else {
                    None
                };
                self.last_sent_seq_no = seq_no;
            }
            // Wire sequence advances across reuse, but a late acknowledgement
            // of the old subscription must not authorize a new probe.
            if !retired && is_padding {
                self.rr_rtt.padding(*seq_no);
            } else if !retired {
                self.stats.media_packets += 1;
                self.rr_rtt.primary(*seq_no);
                self.debug_primary
                    .observe(*seq_no, header.timestamp, header.marker);
            }
        }

        // DownTrack charges MarshalSize before the transport adds
        // BUNDLE identifiers and Pion TWCC. Keep the full header on the wire.
        let ev = &header.ext_vals;
        let charged = if ev.mid.is_some()
            || ev.rid.is_some()
            || ev.rid_repair.is_some()
            || (interceptor_twcc && ev.transport_cc.is_some())
        {
            let base = 12 + 4 * header.csrc_count;
            base + exts.pacer_block_len(&buf[base..header_len], ev, interceptor_twcc)
        } else {
            header_len
        };
        // Count complete RTP packets, including same-SSRC retransmissions and
        // padding after startup, but not separate RTX or retired subscriptions.
        if !retired
            && header.ssrc == self.ssrc
            && self.rr_rtt.in_media_range(*seq_no)
        {
            self.sr_packets = self.sr_packets.wrapping_add(1);
            self.sr_octets = self.sr_octets.wrapping_add((charged + body_len) as u32);
        }

        // The budget is fed and drained with the byte counts Go attributes to the send: header plus payload for
        // a media packet, and header plus payload including the RTX sequence prefix for the retransmission that
        // was written. Padding and probe packets never touch it.
        if !retired && !is_padding && !is_probe && probe_original.is_none() {
            if let Some(budget) = &mut self.rtx_budget {
                let sent = charged + body_len;
                match kind {
                    // Go writeBlankFrameRTP updates RTP statistics but bypasses
                    // the media credit in DownTrack.WriteRTP.
                    NextPacketKind::Regular => {
                        if header.ext_vals.user_values.get::<DecoderFlush>().is_none() {
                            budget.on_media_sent(sent);
                        }
                    }
                    NextPacketKind::Resend(_) => budget.spend(sent),
                    NextPacketKind::Blank(_) => {}
                }
            }
        }

        self.last_emitted = Some(now);

        // Padding comes in two forms, "spurious resends" of sent packets where
        // the remote side didn't ask for a resend. The other variant are blank
        // packets, containing nothing but zeroes. On media streams these use
        // _some_ RTX PT. A good pick is the RTX for the PT last used to send
        // regular media data.
        //
        // This is set here due to borrow checker.
        if set_pt_for_padding.is_some() && self.pt_for_padding != set_pt_for_padding {
            self.pt_for_padding = set_pt_for_padding;
        }

        if set_cr.is_some() && self.clock_rate != set_cr {
            self.clock_rate = set_cr;
        }

        if pop_send_queue {
            // poll_packet_regular leaves the packet in the head of the send_queue
            let mut pkt = self
                .send_queue
                .pop(now)
                .expect("head of send_queue to be there");
            // pop needs the original enqueue time to debit the pacer backlog.
            // Only successful output advances traffic stats and the RTX clock.
            let len = pkt.payload.len() as u64;
            self.stats.update_packet_counts(len, false);
            if let Some(h) = &mut self.stats.bytes_transmitted {
                h.push(now, len);
            }
            if pkt.nackable {
                pkt.timestamp = now;
                self.rtx_cache.cache_sent_packet(pkt, now);
            }
        }

        let is_padding = is_padding || header.has_padding;
        Some(PacketReceipt {
            binding_bytes: header_len - charged,
            retired,
            predates_fec: pop_send_queue && predates_fec,
            header,
            seq_no,
            is_padding,
            is_retransmission,
            payload_size: body_len,
        })
    }

    fn rtx_ratio_downsampled(&mut self, now: Instant) -> f32 {
        assert!(
            self.stats.bytes_transmitted.is_some(),
            "rtx_ratio_cap must be enabled"
        );
        assert!(
            self.stats.bytes_retransmitted.is_some(),
            "rtx_ratio_cap must be enabled"
        );

        let (value, ts) = self.rtx_ratio;
        if now - ts < Duration::from_millis(50) {
            // not worth re-evaluating, return the old value
            return value;
        }

        // bytes stats refer to the last second by default
        self.stats
            .bytes_transmitted
            .as_mut()
            .unwrap()
            .purge_old(now);
        self.stats
            .bytes_retransmitted
            .as_mut()
            .unwrap()
            .purge_old(now);

        let bytes_transmitted = self.stats.bytes_transmitted.as_mut().unwrap().sum();
        let bytes_retransmitted = self.stats.bytes_retransmitted.as_mut().unwrap().sum();
        let ratio = bytes_retransmitted as f32 / (bytes_retransmitted + bytes_transmitted) as f32;
        let ratio = if ratio.is_finite() { ratio } else { 0_f32 };
        self.rtx_ratio = (ratio, now);
        ratio
    }

    fn poll_packet_resend(
        &mut self,
        now: Instant,
        remote_rtx: Option<&[Pt]>,
    ) -> Option<(NextPacket<'_>, bool)> {
        if let Some(ratio_cap) = self.rtx_ratio_cap {
            let ratio = self.rtx_ratio_downsampled(now);

            // If we hit the cap, stop doing resends by clearing those we have queued.
            if ratio > ratio_cap {
                self.resends.clear();
                return None;
            }
        }

        let (seq_no, repeated) = loop {
            let resend = self.resends.pop_front()?;

            let Some(pkt) = self.rtx_cache.get_cached_packet_by_seq_no(resend.seq_no) else {
                // The seq_no could simply be too old to exist in the buffer, in which
                // case we will not do a resend and no budget is spent on it.
                continue;
            };

            // Cached packets must be nackable. This is ensured before adding the
            // entry to the self.rtx_cache.
            assert!(pkt.nackable);
            let seq_no = pkt.seq_no;

            if let Some(budget) = &mut self.rtx_budget {
                if !budget.allow() {
                    // Over budget: this packet and everything still queued are capped for this batch, and the
                    // next NACK is what queues them again (Go leaves them un-marked in the sequencer instead of
                    // dropping them, `pkg/sfu/downtrack.go:2601-2603`).
                    let slot = if self.is_audio() { 0 } else { 1 };
                    self.rtx_capped[slot] += 1 + self.resends.len() as u64;
                    if let Some(meter) = &mut self.remote_feedback {
                        for pending in std::iter::once(&resend).chain(&self.resends) {
                            if let Some(pos) = self.rtx_cache.media_position(*pending.seq_no) {
                                meter.unmark_capped(pos, pending.queued_at);
                            }
                        }
                    }
                    self.resends.clear();
                    return None;
                }
            }

            let readable = source_readable(pkt);
            if let Some(meter) = &mut self.remote_feedback {
                meter.record_nack_read(readable, resend.repeated);
            }
            if !readable {
                continue;
            }
            break (seq_no, resend.repeated);
        };

        // Borrow checker gymnastics.
        let pkt = self.rtx_cache.get_cached_packet_by_seq_no(seq_no).unwrap();

        let len = pkt.payload.len() as u64;
        self.stats.update_packet_counts(len, true);
        if let Some(h) = &mut self.stats.bytes_retransmitted {
            h.push(now, len);
        }

        let orig_seq_no = pkt.seq_no;
        let seq_no = if self.rtx.is_none()
            || remote_rtx.is_some_and(|pts| !pts.contains(&pkt.header.payload_type))
        {
            orig_seq_no
        } else {
            self.seq_no_rtx.inc()
        };

        let next = NextPacket {
            kind: NextPacketKind::Resend(orig_seq_no),
            seq_no,
            pkt,
        };
        Some((next, repeated))
    }

    fn poll_packet_regular(&mut self) -> Option<NextPacket<'_>> {
        // exit via ? here is ok since that means there is nothing to send.
        // The packet remains in the head of the send queue until we
        // finish poll_packet, at which point we move it to the cache.
        let pkt = self.send_queue.peek()?;
        let seq_no = pkt.seq_no;

        Some(NextPacket {
            kind: NextPacketKind::Regular,
            seq_no,
            pkt,
        })
    }

    fn poll_packet_padding(&mut self, now: Instant) -> Option<NextPacket> {
        self.poll_packet_padding_inner(now, true)
    }

    fn poll_packet_padding_inner(
        &mut self,
        _now: Instant,
        allow_cached: bool,
    ) -> Option<NextPacket> {
        if !self.padding_enabled() {
            self.padding = 0;
            return None;
        }

        if self.padding == 0 {
            return None;
        }

        #[allow(clippy::unnecessary_operation)]
        'outer: {
            if allow_cached && !self.ssrc.is_probe() && self.padding > MIN_SPURIOUS_PADDING_SIZE {
                // Find a historic packet that is smaller than this max size. The max size
                // is a headroom since we can accept slightly larger padding than asked for.
                let max_size = (self.padding * 2).min(self.mtu_warn - MAX_RTP_OVERHEAD);

                let Some(pkt) = self.rtx_cache.get_cached_packet_smaller_than(max_size) else {
                    // Couldn't find spurious packet, try a blank packet instead.
                    break 'outer;
                };

                if !source_readable(pkt) {
                    break 'outer;
                }
                let orig_seq_no = pkt.seq_no;
                let seq_no = self.seq_no_rtx.inc();

                self.padding = self.padding.saturating_sub(pkt.payload.len());

                return Some(NextPacket {
                    kind: NextPacketKind::Resend(orig_seq_no),
                    seq_no,
                    pkt,
                });
            }
        };

        let seq_no = if self.ssrc.is_probe() {
            self.seq_no.inc()
        } else {
            self.seq_no_rtx.inc()
        };

        let pkt = &mut self.blank_packet;
        pkt.seq_no = seq_no;
        // Unwrap here is correct because self.padding_enabled() above checks the we got the PT set.
        // The scratch header may still carry a primary padding timestamp.
        // DownTrack.WriteProbePackets uses timestamp zero on the RTX SSRC.
        pkt.header.timestamp = 0;
        pkt.header.payload_type = self.pt_for_padding.unwrap();

        let len = self
            .padding
            .clamp(SRTP_BLOCK_SIZE, MAX_BLANK_PADDING_PAYLOAD_SIZE);
        assert!(len <= 255); // should fit in a byte

        let charged_len = if self.ssrc.is_probe() {
            len.div_ceil(SRTP_BLOCK_SIZE) * SRTP_BLOCK_SIZE
        } else {
            len
        };
        self.padding = self.padding.saturating_sub(charged_len);

        Some(NextPacket {
            kind: NextPacketKind::Blank(len as u8),
            seq_no,
            pkt,
        })
    }

    fn is_audio(&self) -> bool {
        self.kind.is_some_and(|kind| kind.is_audio())
    }

    pub(crate) fn begin_fec_binding(&mut self) {
        self.send_queue.begin_fec_binding();
    }

    /// Forwarder.resyncLocked clears lastSSRC but preserves reference reports.
    /// Neither padding nor an incoming SR restarts media forwarding.
    pub fn pause_publisher_clock(&mut self) {
        self.publisher_paused = true;
    }

    /// Bind the forwarded RTP timeline to the currently selected publisher SSRC.
    pub fn set_publisher_clock(
        &mut self,
        ssrc: u32,
        input: MediaTime,
        output: MediaTime,
        report: Option<(SenderInfo, Instant)>,
    ) {
        let resumed = std::mem::take(&mut self.publisher_paused);
        let offset = output.numer().wrapping_sub(input.numer());
        if let Some((old, previous, rate, _)) = self.publisher_clock {
            if old == ssrc && rate == output.frequency() {
                if previous == offset && !resumed {
                    return;
                }
                // Keep the old SR paired with its original offset until a
                // post-resume report reaches the new input timestamp.
            } else if rate != output.frequency() {
                self.inactive_reports.clear();
                self.publisher_report = None;
            } else {
                // Go retains each layer's original SR/offset pair. A report
                // cached upstream cannot establish an offset retroactively.
                let restored = self.inactive_reports.iter()
                    .position(|(sr, _, _)| *sr.ssrc == ssrc)
                    .map(|index| self.inactive_reports.remove(index))
                    .filter(|(sr, at, _)| report == Some((*sr, *at)));
                if let Some(active) = self.publisher_report.take() {
                    if self.inactive_reports.len() == 2 {
                        self.inactive_reports.remove(0);
                    }
                    self.inactive_reports.push(active);
                }
                self.publisher_report = restored;
            }
        }
        self.publisher_clock_required = true;
        self.publisher_clock = Some((ssrc, offset, output.frequency(), input.numer()));
    }

    /// Refresh the clock during a gap in media without switching simulcast layers.
    pub fn update_publisher_report(&mut self, sr: SenderInfo, at: Instant) {
        // SetRefSenderReport replaces the layer entry even while inactive.
        self.inactive_reports.retain(|(old, _, _)| old.ssrc != sr.ssrc);
        if let Some((ssrc, offset, _, start)) = &mut self.publisher_clock
            && *sr.ssrc == *ssrc
            && self.publisher_report.is_none_or(|(old, _, _)| !sr.is_older_than(&old))
        {
            // Go compares RtpTimestampExt against lastSwitchExtIncomingTS.
            // Signed wire deltas cannot distinguish reports across long gaps.
            if self.publisher_paused || sr.rtp_time.numer() < *start {
                self.publisher_report = None;
                return;
            }
            self.publisher_report = Some((sr, at, *offset));
        }
    }

    pub(super) fn reportable(&self, require_primary: bool) -> bool {
        // LiveKit GetRtcpSenderReport requires a publisher reference even
        // before the first SSRC mapping. A primary packet alone cannot
        // authorize the generic local-clock fallback for a bound downtrack.
        if self.subscription_sdes && self.publisher_report.is_none() {
            return false;
        }
        !require_primary || (!self.publisher_paused && self.rr_rtt.has_primary()
            && (!self.publisher_clock_required || self.publisher_report.is_some()))
    }

    pub(crate) fn sender_report_at(&self, intervals: RtcpReportIntervals) -> Instant {
        if self.kind.is_none() {
            // First handle_timeout sets the kind. No sender report until then.
            return not_happening();
        }
        self.last_sender_report + intervals.for_audio(self.is_audio())
    }

    pub(crate) fn poll_keyframe_request(&mut self) -> Option<KeyframeRequestKind> {
        self.pending_request_keyframe.take()
    }

    pub(crate) fn poll_remb_request(&mut self) -> Option<Bitrate> {
        self.pending_request_remb.take()
    }

    pub(crate) fn handle_rtcp(&mut self, now: Instant, fb: RtcpFb) {
        use RtcpFb::*;
        match fb {
            ReceptionReport(r) => {
                if r.ssrc != self.ssrc {
                    if self.rtx == Some(r.ssrc) {
                        self.remote_acked_rtx_ssrc = true;
                    }
                    // RTX sequence numbers and loss do not belong to primary statistics.
                    return;
                }
                self.remote_acked_ssrc = true;
                self.stats.update_with_rr(now, self.last_sent_seq_no, r)
            }
            Nack(_, list) => {
                let count = list.iter().map(|entry| 1 + entry.blp.count_ones()).sum::<u32>();
                self.stats.increase_nacks(u64::from(count));
                // DownTrack.UpdateNack counts each PID and BLP bit, even when
                // the repair worker subsequently suppresses the whole batch.
                if let Some(meter) = &mut self.remote_feedback {
                    let stats = &mut meter.stats;
                    stats.packet_nacks = stats.packet_nacks.wrapping_add(count);
                    if self.nack_throttled {
                        stats.throttled_nacks = stats.throttled_nacks.wrapping_add(count);
                    }
                }
                self.enqueue_nacks(list.into_iter());
            }
            Pli(_) => {
                self.stats.increase_plis();
                self.pending_request_keyframe = Some(KeyframeRequestKind::Pli);
            }
            Fir(_) => {
                self.stats.increase_firs();
                self.pending_request_keyframe = Some(KeyframeRequestKind::Fir);
            }
            Remb(r) => {
                self.pending_request_remb = Some(Bitrate::from(r.bitrate as f64));
            }
            Twcc(_) => unreachable!("TWCC should be handled on session level"),
            _ => {}
        }
    }

    /// Stop answering NACKs until cleared (LiveKit `FlagStopRTXOnPLI`): after a
    /// receiver asked for a keyframe, retransmitting older packets only adds load.
    /// A NACK seen while throttled is discarded rather than deferred, already queued
    /// resends are still sent, and the cache keeps filling so the window is short-lived.
    /// Default `false`.
    pub fn set_nack_throttled(&mut self, throttled: bool) {
        // Go's retransmit worker drains pending NACKs even while throttled.
        // Discard the unprocessed batch here so a busy pacer cannot carry it
        // past the next keyframe. Already admitted resends keep their slots.
        if throttled {
            self.pending_nacks.clear();
        }
        self.nack_throttled = throttled;
    }

    /// Restrict repairs to source encodings at or below the given layer.
    /// A negative ceiling blocks all layers. None restores unrestricted repairs.
    pub fn set_rtx_max_spatial(&mut self, max: Option<i32>) {
        self.rtx_max_spatial = max;
    }

    /// Whether incoming NACKs are currently ignored.
    pub fn nack_throttled(&self) -> bool {
        self.nack_throttled
    }

    #[cfg(test)]
    fn handle_nack(&mut self, entries: impl Iterator<Item = NackEntry>, now: Instant) {
        self.enqueue_nacks(entries);
        self.prepare_nacks(now);
    }

    fn enqueue_nacks(&mut self, entries: impl Iterator<Item = NackEntry>) {
        if self.nack_throttled {
            return;
        }
        for seq_no in entries.flat_map(NackEntry::wire_sequences) {
            if self.pending_nacks.len() == MAX_PENDING_NACKS {
                self.pending_nacks.pop_front();
            }
            self.pending_nacks.push_back(seq_no);
        }
    }

    fn prepare_nacks(&mut self, now: Instant) {
        // Finish the active batch before reserving retry slots for another.
        // Dropped requests must not consume a slot or start the RTT cooldown.
        if self.pending_nacks.is_empty() || !self.resends.is_empty() {
            return;
        }
        // Go resolves the wire PID against the sequencer head when draining
        // the batch. Padding can advance that head without evicting media.
        let Some(head) = self.rtx_cache.last_cached_seq_no() else {
            self.pending_nacks.clear();
            return;
        };
        // Go sequencer.getExtPacketMetas samples time once when draining
        // the batch. An RTCP datagram may have waited in the room queue.
        let now = self.abs_send_time_clock.map_or(now, |clock| now.max(clock()));
        for pid in self.pending_nacks.drain(..) {
            let distance = (*head as u16).wrapping_sub(pid);
            if distance > 1 << 15 {
                continue;
            }
            let Some(extended) = head.checked_sub(u64::from(distance)) else {
                continue;
            };
            let seq_no = SeqNo::from(extended);
            let Some(position) = self.rtx_cache.media_position(*seq_no) else {
                continue;
            };
            let Some(packet) = self.rtx_cache.get_cached_packet_by_seq_no(seq_no) else {
                // Packet was not available in RTX cache, it has probably expired.
                continue;
            };

            // Go resolves sequencer eligibility before the spatial filter.
            let repeated = if let Some(meter) = &mut self.remote_feedback {
                match meter.reserve_nack(position, self.remote_feedback_rtt, packet.source_at, now) {
                    Some(repeated) => repeated,
                    None => continue,
                }
            } else {
                false
            };
            if self
                .rtx_max_spatial
                .is_some_and(|max| i32::from(packet.header.ext_vals.rtx_source_spatial) > max)
            {
                continue;
            }
            let resend = Resend {
                seq_no,
                queued_at: now,
                repeated,
                payload_size: packet.payload.len(),
            };
            self.resends.push_back(resend);
        }
        self.order_repairs();
    }

    pub(crate) fn need_sr(&self, now: Instant, intervals: RtcpReportIntervals) -> bool {
        now >= self.sender_report_at(intervals)
    }

    // Sample at downtrack report time, using the translated timestamp so
    // simulcast sources with different RTP origins share one timeline.
    fn slow_publisher_clock(&mut self) -> bool {
        let Some(((_, _, rate, _), (sr, _, offset))) =
            self.publisher_clock.zip(self.publisher_report)
        else {
            return false;
        };
        // Go passes a zero NTP through but never uses it as the clock-rate
        // baseline for the first absolute report.
        if !sr.has_ntp_timestamp() {
            self.publisher_sample = None;
            self.publisher_slow = false;
            return false;
        }
        let ticks = sr.rtp_time.numer().wrapping_add(offset);
        let sample = (sr.ntp_time, ticks, rate);
        if let Some((ntp, previous, frequency)) = self.publisher_sample
            && frequency == rate
            && let Ok(elapsed) = sr.ntp_time.duration_since(ntp)
        {
            if elapsed < Duration::from_secs(1) {
                return self.publisher_slow;
            }
            // Muted RED can advance at 8 kHz instead of 48 kHz. A fast
            // clock across unmute is valid and should restore reports.
            let delta = ticks.wrapping_sub(previous) as i64;
            self.publisher_slow = delta as f64 / elapsed.as_secs_f64()
                < f64::from(rate.get()) / 2.0;
        } else {
            self.publisher_slow = false;
        }
        self.publisher_sample = Some(sample);
        self.publisher_slow
    }

    pub(crate) fn create_sr_and_update(
        &mut self,
        now: Instant,
        feedback: &mut VecDeque<Rtcp>,
        downtrack_counts: bool,
    ) {
        // Skipped reports consume this interval too.
        self.last_sender_report = now;
        if self.slow_publisher_clock() {
            return;
        }
        let mut sr = self.create_sender_report(now);
        if self.publisher_clock_required {
            // A delayed publisher SR can advance its own clock while lagging
            // behind our last extrapolation. Keep the subscriber timeline
            // across layer switches and receiver restarts, including RTP wrap.
            let ticks = sr.sender_info.rtp_time.numer();
            if self.last_forwarded_sr_rtp.is_some_and(|previous| ticks < previous) {
                return;
            }
            self.last_forwarded_sr_rtp = Some(ticks);
            // Only the RTCP wire format truncates the translated clock.
            sr.sender_info.rtp_time = MediaTime::new(
                u64::from(ticks as u32),
                sr.sender_info.rtp_time.frequency(),
            );
        }
        if downtrack_counts {
            sr.sender_info.sender_packet_count = self.sr_packets;
            sr.sender_info.sender_octet_count = self.sr_octets;
        }
        self.rr_rtt.sender_report(sr.sender_info.ntp_time, now);
        if self.debug_primary_packets().0.is_some() {
            self.debug_primary.report = Some(sr.sender_info);
        }

        trace!("Created feedback SR: {:?}", sr);
        feedback.push_back(Rtcp::SenderReport(sr));

        if let Some(ds) = self.create_sdes() {
            feedback.push_back(Rtcp::SourceDescription(ds));
        }
    }

    fn create_sender_report(&self, now: Instant) -> SenderReport {
        SenderReport {
            sender_info: self.sender_info(now),
            reports: ReportList::new(),
        }
    }

    /// Match LiveKit DownTrack.CreateSourceDescriptionChunks for a bound sender.
    pub fn bind_subscription_sdes(&mut self, stream_id: &str) {
        self.subscription_sdes = true;
        // Each SDES item has an octet length. Never wrap an oversized name.
        self.cname = (stream_id.len() <= u8::MAX as usize).then(|| stream_id.to_owned());
    }

    pub(super) fn has_subscription_sdes(&self) -> bool {
        self.subscription_sdes && self.cname.is_some()
    }

    fn create_sdes(&self) -> Option<Descriptions> {
        let cname = self.cname.as_ref()?;
        let mut s = Sdes {
            ssrc: self.ssrc,
            values: ReportList::new(),
        };
        s.values.push((SdesType::CNAME, cname.to_string()));
        if self.subscription_sdes {
            s.values.push((SdesType::Mid, self.mid().to_string()));
        }

        let mut d = Descriptions {
            reports: Box::new(ReportList::new()),
        };
        d.reports.push(s);

        Some(d)
    }

    fn sender_info(&self, now: Instant) -> SenderInfo {
        // Forward both components from the same SR arrival. Reordered media
        // and pacer delay must not move the NTP/RTP synchronization point.
        let translated = self.publisher_clock.zip(self.publisher_report).and_then(
            |((_, _, rate, _), (sr, at, offset))| {
                let elapsed = now.checked_duration_since(at)?;
                let ntp = sr.ntp_time.checked_add(elapsed)?;
                let ticks = elapsed.as_nanos() * u128::from(rate.get()) / 1_000_000_000;
                let rtp = sr.rtp_time.numer().wrapping_add(offset).wrapping_add(ticks as u64);
                Some((ntp, MediaTime::new(rtp, rate)))
            },
        );
        let (ntp_time, rtp_time) = translated.unwrap_or_else(|| {
            (now.to_system_time(), self.current_rtp_time(now).unwrap_or(MediaTime::ZERO))
        });

        SenderInfo {
            ssrc: self.ssrc,
            ntp_time,
            rtp_time,
            sender_packet_count: self.stats.packets as u32,
            sender_octet_count: self.stats.bytes as u32,
        }
    }

    fn current_rtp_time(&self, now: Instant) -> Option<MediaTime> {
        // This is the RTP time and the wallclock from the last written media.
        // We use that as an offset to current time (now), to calculate the
        // current RTP time.
        let (t_u32, w) = self.rtp_and_wallclock?;

        let clock_rate = self.clock_rate?;
        let t = MediaTime::new(t_u32 as u64, clock_rate);

        // Wallclock needs to be in the past.
        if w > now {
            let delta = w - now;
            debug!("write_rtp wallclock is in the future: {:?}", delta);
            return None;
        }
        let offset = now - w;

        // This might be in the wrong base.
        let rtp_time = t + offset.into();

        Some(rtp_time.rebase(clock_rate))
    }

    pub(crate) fn skip_sequence_numbers(&mut self, count: u64) {
        self.seq_no = (*self.seq_no).wrapping_add(count).into();
    }

    // Go DownTrack and Forwarder.maybeStart increment a third-quartile
    // seed before sending. SeqNo::inc returns the value before incrementing.
    fn initial_downtrack_sequence() -> SeqNo {
        let seed = 0x8000 | (str0m_proto::NonCryptographicRng::u16() & 0x3fff);
        (u64::from(seed) + 1).into()
    }

    /// Start a packet-preserving source mapping. Go RTPMunger.SetLastSnTs
    /// starts with zero offset. Only the low 16 bits cross to a new SRTP
    /// sender, whose rollover counter is independent of the publisher's.
    /// Startup padding or prior media already established the outgoing space.
    pub fn next_source_seq_no(&mut self, source: u64) -> SeqNo {
        self.prepare_source_sequence(Some(source as u16), 0);
        self.next_seq_no()
    }

    /// A gap only advances an existing downstream timeline. The first
    /// source number already includes any loss before forwarding started.
    pub fn prepare_source_sequence(&mut self, source: Option<u16>, gap: u64) {
        if let Some(sequence) = source
            && self.last_rtp_write_seq.is_none()
            && self.rtp_and_wallclock.is_none()
        {
            self.seq_no = u64::from(sequence).into();
        } else {
            self.skip_sequence_numbers(gap);
        }
    }

    /// Reserve the first primary sequence for startup media.
    /// Never reseed after the first primary write, including on a rebind.
    pub fn next_startup_seq_no(&mut self) -> SeqNo {
        if self.last_rtp_write_seq.is_none() && self.rtp_and_wallclock.is_none() {
            self.seq_no = Self::initial_downtrack_sequence();
        }
        self.next_seq_no()
    }

    /// Reserve the next native outgoing RTP sequence number for an original
    /// packet forwarding path. Subsequent explicit writes share this counter.
    pub fn next_seq_no(&mut self) -> SeqNo {
        self.seq_no.inc()
    }

    pub(crate) fn last_packet(&self) -> Option<&[u8]> {
        if self.send_queue.is_empty() {
            self.rtx_cache.last_packet()
        } else {
            self.send_queue.last().map(|q| q.payload.as_ref())
        }
    }

    pub(crate) fn visit_stats(&mut self, snapshot: &mut StatsSnapshot, now: Instant) {
        self.stats.quality_report = self.rr_rtt.quality_report;
        self.stats.fill(
            snapshot,
            self.midrid,
            now,
            self.rr_rtt.source_id,
            self.rr_rtt.primary_range(),
        );
    }

    pub(crate) fn queue_state(&mut self, now: Instant) -> QueueState {
        self.prepare_nacks(now);
        // The unpaced flag is set to a default value on first handle_timeout. The
        // default is to not pace audio. We unwrap default to "true" here to not
        // apply any pacing until we know what kind of content we are sending.
        let unpaced = self.unpaced.unwrap_or(true);

        // Padding needs a known PT and either RTX or the non-media probe SSRC.
        let use_for_padding = self.padding_enabled();

        let mut snapshot = self.send_queue.snapshot(now);

        if let Some(snapshot_resend) = self.queue_state_resend(now) {
            snapshot.merge(&snapshot_resend);
        }

        if let Some(snapshot_padding) = self.queue_state_padding(now) {
            snapshot.merge(&snapshot_padding);
        }

        // The pacer rotates equal-priority tracks by actual output. RTX and
        // padding bypass the primary FIFO, and discarded packets also pop it.
        snapshot.last_emitted = self.last_emitted;
        self.queue_info = Some(snapshot);

        QueueState {
            midrid: self.midrid,
            unpaced,
            use_for_padding,
            snapshot,
        }
    }

    fn queue_state_resend(&self, now: Instant) -> Option<QueueSnapshot> {
        if self.resends.is_empty() {
            return None;
        }

        // Outstanding resends
        let mut snapshot = self
            .resends
            .iter()
            .fold(QueueSnapshot::default(), |mut snapshot, r| {
                snapshot.total_queue_time_origin += now.duration_since(r.queued_at);
                snapshot.byte_size += r.payload_size;
                snapshot.packet_count += 1;
                snapshot.first_unsent = snapshot
                    .first_unsent
                    .map(|i| i.min(r.queued_at))
                    .or(Some(r.queued_at));

                snapshot
            });
        snapshot.created_at = now;
        snapshot.update_priority(QueuePriority::Media);

        Some(snapshot)
    }

    fn queue_state_padding(&self, now: Instant) -> Option<QueueSnapshot> {
        if self.padding == 0 {
            return None;
        }

        if self.ssrc.is_probe() {
            return Some(QueueSnapshot {
                created_at: now,
                byte_size: self.padding,
                packet_count: self.padding.div_ceil(MAX_BLANK_PADDING_PAYLOAD_SIZE) as u32,
                first_unsent: Some(now),
                priority: QueuePriority::Padding,
                ..Default::default()
            });
        }

        // TODO: Be more scientific about these factors.
        const AVERAGE_PADDING_PACKET_SIZE: usize = 800;
        const FAKE_PADDING_DURATION_MILLIS: usize = 5;

        let fake_packets = self.padding.div_ceil(AVERAGE_PADDING_PACKET_SIZE);
        let fake_millis = fake_packets * FAKE_PADDING_DURATION_MILLIS;
        let fake_duration = Duration::from_millis(fake_millis as u64);

        Some(QueueSnapshot {
            created_at: now,
            byte_size: self.padding,
            packet_count: fake_packets as u32,
            total_queue_time_origin: fake_duration,
            priority: QueuePriority::Padding,
            ..Default::default()
        })
    }

    pub(crate) fn padding_pt(&self) -> Option<Pt> {
        self.pt_for_padding
    }

    pub(crate) fn generate_padding(&mut self, padding: usize) {
        if !self.padding_enabled() {
            return;
        }
        self.padding += padding;
    }

    /// Drop unsent generated padding when its probe authorization ends.
    /// Queued media, requested RTX, retransmission history and sequence numbers
    /// belong to the live stream and must survive cancelling a padding train.
    pub(crate) fn clear_pending_padding(&mut self) {
        self.padding = 0;
        self.queue_info = None;
    }

    pub(crate) fn need_timeout(&self) -> bool {
        self.send_queue.need_timeout()
    }

    pub(crate) fn handle_timeout<'a>(
        &mut self,
        now: Instant,
        get_media: impl FnOnce() -> (&'a Media, &'a CodecConfig),
    ) {
        // If kind is None, this is the first time we ever get a handle_timeout.
        if self.kind.is_none() {
            let (media, config) = get_media();
            self.on_first_timeout(media, config);
        }

        if let Some(playout) = &mut self.playout {
            playout.timestamp_queue(now);
        }
        self.send_queue.handle_timeout(now);
    }

    fn on_first_timeout(&mut self, media: &Media, config: &CodecConfig) {
        // Always set on first timeout.
        self.kind = Some(media.kind());
        if !self.subscription_sdes {
            self.cname = Some(media.cname().to_string());
        }

        // Set on first timeout, if not set already by configuration.
        if self.unpaced.is_none() {
            // Default audio to be unpaced.
            self.unpaced = Some(media.kind().is_audio());
        }

        // To allow for sending padding on a newly created StreamTx, before any regular
        // packet has been sent, we need any main PT that has associated RTX. This is
        // later be overwritten when we send the first regular packet.
        if self.rtx.is_some() && self.pt_for_padding.is_none() {
            if let Some(pt) = media.first_pt_with_rtx(config) {
                trace!(
                    "StreamTx {:?} PT {} before first regular packet",
                    self.midrid, pt
                );
                self.pt_for_padding = Some(pt);

                // Setting the pt_for_rtx should enable RTX.
                assert!(self.padding_enabled());
            }
        }
    }

    /// Discard retransmission state when a sender codec loses NACK feedback.
    /// Pending primary packets remain queued and sequence numbering is retained.
    pub(crate) fn clear_retransmissions(&mut self) {
        self.rtx_cache.clear();
        self.pending_nacks.clear();
        self.resends.clear();
        if let Some(meter) = &mut self.remote_feedback {
            meter.reset_history(self.rtx_cache.capacity());
        }
    }

    /// Flush old receiver retransmission history without resetting this
    /// subscriber's outgoing RTP sequence, clock, crypto or logical binding.
    pub fn flush_receiver_restart_history(&mut self) {
        // Keep the publisher clock requirement across a receiver restart.
        // The subscriber SSRC is still active, but has no valid mapping yet.
        self.publisher_clock = None;
        self.inactive_reports.clear();
        self.publisher_sample = None;
        self.publisher_slow = false;
        self.publisher_report = None;
        // Even without a padding burst, old sequence holes no longer belong
        // to this receiver. Already paced writes can finish but cannot repopulate RTX.
        self.primary_gaps.clear();
        self.send_queue.retire_retransmissions();
        self.clear_retransmissions();
    }

    /// Timestamp of an unfinished primary frame, including queued writes.
    /// A late repair or padding packet cannot change the current frame boundary.
    pub fn unfinished_frame_timestamp(&self) -> Option<u32> {
        self.unfinished_timestamp
    }

    pub(crate) fn reset_buffers(&mut self) {
        self.unfinished_timestamp = None;
        self.primary_gaps.clear();
        self.send_queue.clear();
        self.last_emitted = None;
        self.queue_info = None;
        self.clear_retransmissions();
        self.padding = 0;
    }

    /// Release the previous downtrack while preserving RTP sequence and SRTP state.
    pub fn retire_subscription(&mut self) {
        if self.subscription_sdes {
            self.cname = None;
        }
        self.send_queue.retire_subscription();
        self.reset_receiver_report_source();
        self.flush_receiver_restart_history();
        self.clear_pending_padding();
        self.primary_padding_paused = false;
        self.primary_boundary = None;
        self.unfinished_timestamp = None;
        self.debug_primary = Default::default();
        self.set_nack_throttled(false);
        self.rtx_max_spatial = None;
        self.nack_epoch = None;
        self.reset_remote_feedback_meter();
    }

    fn reset_remote_feedback_meter(&mut self) {
        self.remote_feedback = None;
        self.remote_feedback_generation = self
            .remote_feedback_generation
            .checked_add(1)
            .expect("sender generation exhausted");
        self.remote_feedback_rtt = Duration::from_millis(70);
    }

    /// Reset this stream to use a new SSRC and optionally a new RTX SSRC.
    ///
    /// This updates the SSRCs and resets all relevant internal fields.
    pub(crate) fn reset_ssrc(&mut self, new_ssrc: Ssrc, new_rtx: Option<Ssrc>) {
        // Update the SSRC and RTX
        self.ssrc = new_ssrc;
        self.rtx = new_rtx;

        self.reset_remote_feedback_meter();
        // Reset sequence numbers
        self.seq_no = SeqNo::default();
        self.seq_no_rtx = Self::initial_downtrack_sequence();
        self.primary_padding_muted = false;
        self.primary_offset = 0;
        self.primary_padding_paused = false;
        self.primary_boundary = None;
        self.primary_gaps.clear();
        self.last_sent_seq_no = 0.into();
        self.debug_primary = Default::default();
        self.rr_rtt = Default::default();
        self.publisher_clock_required = false;
        self.publisher_paused = false;
        self.publisher_clock = None;
        self.inactive_reports.clear();
        self.publisher_sample = None;
        self.publisher_slow = false;
        self.publisher_report = None;
        self.last_forwarded_sr_rtp = None;
        self.sr_packets = 0;
        self.sr_octets = 0;
        if let Some(p) = &mut self.playout {
            p.restart();
        }

        // Reset timing related fields
        self.last_emitted = None;
        self.rtp_and_wallclock = None;
        self.last_rtp_write_seq = None;
        self.last_sender_report = already_happened();

        // Reset blank packet's SSRC
        self.blank_packet.header.ssrc = new_ssrc;

        // Clear any pending requests
        self.pending_request_keyframe = None;
        self.pending_request_remb = None;

        // Reset all statistics - preserve whether stats tracking is enabled
        let stats_enabled = self.stats.bytes_transmitted.is_some();
        self.stats = StreamTxStats::new(stats_enabled);
        self.rtx_ratio = (0.0, already_happened());
        self.remote_acked_ssrc = false;
        self.remote_acked_rtx_ssrc = false;

        // Clear all buffers
        self.reset_buffers();
    }

    pub(crate) fn is_midrid(&self, midrid: MidRid) -> bool {
        midrid.special_equals(&self.midrid)
    }
}

struct NextPacket<'a> {
    kind: NextPacketKind,
    seq_no: SeqNo,
    pkt: &'a mut RtpPacket,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NextPacketKind {
    Regular,
    Resend(SeqNo),
    Blank(u8),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Resend {
    seq_no: SeqNo,
    queued_at: Instant,
    repeated: bool,
    payload_size: usize,
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn explicit_original_packet_holes_and_late_repair_preserve_sender_clock_anchor() {
        let now = Instant::now();
        let mut stream = StreamTx::new(101.into(), None, MidRid(Mid::from("v"), None), true, 1200);
        let base = *stream.next_seq_no();
        stream.write_rtp(RtpWrite::new(98.into(), base.into(), 30000, now, vec![1]));
        stream.write_rtp(RtpWrite::new(
            98.into(),
            (base + 4).into(),
            48000,
            now + Duration::from_millis(200),
            vec![2],
        ));
        stream.write_rtp(RtpWrite::new(
            98.into(),
            (base + 3).into(),
            45000,
            now + Duration::from_millis(300),
            vec![3],
        ));
        assert_eq!(
            stream.rtp_and_wallclock,
            Some((48000, now + Duration::from_millis(200))),
            "late original RTP cannot rewind sender reports"
        );
        assert_eq!(
            *stream.next_seq_no(),
            base + 5,
            "reserved unknown holes are never reused after late repair"
        );
    }

    #[test]
    fn per_stream_estimation_gate_removes_wire_extensions_and_preserves_payload_sequence_and_restore()
     {
        let now = Instant::now();
        let mut codecs = CodecConfig::empty();
        codecs.enable_opus(true, false);
        let mut exts = ExtensionMap::empty();
        exts.set(1, Extension::RtpMid);
        exts.set(2, Extension::AbsoluteSendTime);
        exts.set(3, Extension::TransportSequenceNumber);
        let mut unmanaged = StreamTx::new(
            42.into(),
            None,
            MidRid("unmanaged".into(), None),
            false,
            1200,
        );
        let mut managed =
            StreamTx::new(43.into(), None, MidRid("managed".into(), None), false, 1200);
        let mut sequence = 100u64;
        for (index, (enabled, managed_stream)) in [(false, false), (true, true), (true, false)]
            .into_iter()
            .enumerate()
        {
            let stream = if managed_stream {
                &mut managed
            } else {
                &mut unmanaged
            };
            stream.set_bwe_participating(enabled);
            let mut upstream = crate::rtp_::ExtensionValues::default();
            upstream.abs_send_time = Some(now);
            upstream.transport_cc = Some(999);
            let payload = vec![0xf8, 0xff, 0xfe];
            stream.write_rtp(
                RtpWrite::new(
                    111.into(),
                    ((index + 1) as u64).into(),
                    48_000,
                    now,
                    payload.clone(),
                )
                .ext_vals(upstream),
            );
            let media = Media::from_direct_api(
                stream.mid(),
                0,
                crate::media::MediaKind::Audio,
                exts.clone(),
            );
            // Actual StreamTx lifecycle initializes negotiated media and stamps queued RTP.
            stream.handle_timeout(now, || (&media, &codecs));
            let before = sequence;
            let mut bytes = Vec::new();
            let receipt = stream
                .poll_packet(now, &exts, Some(&mut sequence), codecs.params(), &mut bytes)
                .unwrap();
            let header = RtpHeader::parse(&bytes, &exts).unwrap();
            assert_eq!(header.sequence_number, (index + 1) as u16);
            assert_eq!(&bytes[receipt.header.header_len..], payload);
            assert_eq!(
                receipt.header.ext_vals.abs_send_time,
                enabled.then_some(now)
            );
            assert_eq!(header.ext_vals.abs_send_time.is_some(), enabled);
            assert_eq!(
                header.ext_vals.transport_cc,
                enabled.then_some(before as u16)
            );
            assert_eq!(
                sequence,
                before + u64::from(enabled),
                "unmanaged packet never consumes another stream's transport sequence"
            );
            assert_eq!(stream.bwe_participating(), enabled);
        }
    }

    #[test]
    fn receiver_restart_does_not_recache_paced_packets_or_reopen_old_holes() {
        let start = Instant::now();
        let exts = ExtensionMap::standard();
        let codecs = CodecConfig::new_with_defaults();
        let mut buf = vec![];
        let mut stream = nacked_stream(start, Some(MediaKind::Video));
        let write = |s: &mut StreamTx, seq: u64| {
            s.write_rtp(
                RtpWrite::new(96.into(), seq.into(), 90_000, start, vec![0x10u8; 100])
                    .nackable(true),
            );
        };
        write(&mut stream, 12);
        stream.send_queue.handle_timeout(start);
        stream.flush_receiver_restart_history();
        assert!(stream.resends.is_empty());
        // The old paced packet can finish, without entering the new repair history.
        let old = stream
            .poll_packet(start, &exts, None, codecs.params(), &mut buf)
            .unwrap();
        assert_eq!(*old.seq_no, 12);
        assert!(stream.rtx_cache.last_cached_seq_no().is_none());
        write(&mut stream, 10);
        write(&mut stream, 12);
        assert!(stream.send_queue.is_empty());
        write(&mut stream, 13);
        stream.send_queue.handle_timeout(start);
        buf.clear();
        let fresh = stream
            .poll_packet(start, &exts, None, codecs.params(), &mut buf)
            .unwrap();
        assert_eq!(*fresh.seq_no, 13);
        let nack = NackEntry { pid: 9, blp: 15 };
        stream.handle_nack([nack].into_iter(), start + Duration::from_millis(101));
        let repairs: Vec<_> = stream.resends.iter().map(|r| *r.seq_no).collect();
        assert_eq!(repairs, [13]);
    }

    #[test]
    fn late_repairs_use_their_own_pre_padding_slots_without_rewinding_the_sender() {
        let now = Instant::now();
        let exts = ExtensionMap::standard();
        let codecs = CodecConfig::new_with_defaults();
        let mut buf = vec![];
        let mut stream = StreamTx::new(
            42.into(),
            Some(44.into()),
            MidRid(Mid::from("vid"), None),
            false,
            1200,
        );
        stream.kind = Some(MediaKind::Video);
        stream.set_rtx_cache(32, Duration::MAX, None);
        let media = |s: &mut StreamTx, seq: u64, marker: bool| {
            s.write_rtp(
                RtpWrite::new(96.into(), seq.into(), seq as u32, now, vec![0x10u8; 100])
                    .marker(marker)
                    .nackable(true),
            );
            s.send_queue.handle_timeout(now);
            s.poll_packet(now, &exts, None, codecs.params(), &mut Vec::new())
                .map(|out| *out.seq_no)
        };
        let mut pad = |s: &mut StreamTx| {
            buf.clear();
            let out = s
                .poll_independent_padding(true, false, now, &exts, None, codecs.params(), &mut buf)
                .unwrap();
            *out.seq_no
        };
        assert_eq!(media(&mut stream, 65531, true), Some(65531));
        assert_eq!(media(&mut stream, 65534, true), Some(65534));
        // Before any probe, a repaired hole and the current head are
        // already occupied. Retransmissions go through the NACK cache.
        assert_eq!(media(&mut stream, 65533, false), Some(65533));
        assert_eq!(media(&mut stream, 65533, false), None);
        assert_eq!(media(&mut stream, 65534, false), None);
        assert_eq!(pad(&mut stream), 65535);
        assert_eq!(pad(&mut stream), 65536);
        assert_eq!(media(&mut stream, 65536, true), Some(65538));
        assert_eq!(pad(&mut stream), 65539);
        assert_eq!(media(&mut stream, 65532, false), Some(65532));
        assert_eq!(media(&mut stream, 65535, false), Some(65537));
        assert_eq!(media(&mut stream, 65533, false), None);
        assert_eq!(media(&mut stream, 65532, false), None);
        assert_eq!(media(&mut stream, 65534, false), None);
        assert_eq!(pad(&mut stream), 65540);
        assert_eq!(media(&mut stream, 65537, true), Some(65541));
        // A second loss of a repaired packet must be retransmittable by its
        // original wire index. None of the inserted padding is repairable.
        let nack = NackEntry {
            pid: 65532,
            blp: 0x1ff,
        };
        stream.handle_nack([nack].into_iter(), now);
        let mut twcc = 0;
        let mut rtx = Vec::new();
        for expected in [65532, 65533, 65534, 1, 2, 5] {
            assert_eq!(
                next_repair(&mut stream, now, &exts, codecs.params(), &mut twcc, &mut rtx),
                Some(expected)
            );
        }
        assert!(stream.resends.is_empty());

        assert_eq!(media(&mut stream, 65539, true), Some(65543));
        assert_eq!(pad(&mut stream), 65544);
        stream.flush_receiver_restart_history();
        assert_eq!(media(&mut stream, 65538, false), None);
        assert_eq!(media(&mut stream, 65540, true), Some(65545));
    }

    #[test]
    fn paced_queue_charges_only_packets_still_waiting() {
        let start = Instant::now();
        let mut stream = StreamTx::new(42.into(), None, MidRid(Mid::from("vid"), None), false, 1200);
        let exts = ExtensionMap::standard();
        let codecs = CodecConfig::new_with_defaults();
        let mut buf = vec![];
        for (seq, size) in [(10, 100), (11, 100)] {
            stream.write_rtp(RtpWrite::new(96.into(), seq.into(), 90_000, start, vec![0x10; size]));
        }
        stream.send_queue.handle_timeout(start);
        let later = start + Duration::from_millis(80);
        stream.poll_packet(later, &exts, None, codecs.params(), &mut buf).unwrap();
        let queue = stream.send_queue.snapshot(later);
        assert_eq!(queue.packet_count, 1);
        assert_eq!(queue.total_queue_time_origin, Duration::from_millis(80));
    }

    #[test]
    fn paced_oversized_primary_does_not_block_the_next_frame() {
        let now = Instant::now();
        let mut stream = StreamTx::new(42.into(), None, MidRid(Mid::from("vid"), None), false, 1200);
        let exts = ExtensionMap::standard();
        let codecs = CodecConfig::new_with_defaults();
        let mut buf = vec![];
        for (seq, size) in [(10, DATAGRAM_MAX_PACKET_SIZE), (11, 100)] {
            stream.write_rtp(RtpWrite::new(96.into(), seq.into(), 90_000, now, vec![0x10; size]));
        }
        stream.send_queue.handle_timeout(now);
        // An unsent packet must not create a loss in the receiver's TWCC history.
        let mut twcc = 65535;
        assert!(stream.poll_packet(now, &exts, Some(&mut twcc), codecs.params(), &mut buf).is_none());
        assert_eq!(stream.queue_state(now).snapshot.last_emitted, None);
        let next = stream.poll_packet(now, &exts, Some(&mut twcc), codecs.params(), &mut buf).unwrap();
        assert_eq!(next.header.ext_vals.transport_cc, Some(65535));
        assert_eq!(twcc, 65536);
        assert_eq!(*next.seq_no, 11);
    }

    #[test]
    fn primary_padding_does_not_evict_video_nack_history_across_wrap() {
        let start = Instant::now();
        let exts = ExtensionMap::standard();
        let codecs = CodecConfig::new_with_defaults();
        let mut buf = vec![];
        let mut stream = StreamTx::new(
            42.into(),
            Some(44.into()),
            MidRid(Mid::from("vid"), None),
            false,
            1200,
        );
        stream.kind = Some(MediaKind::Video);
        stream.set_rtx_cache(2, Duration::MAX, None);
        for seq in [65534u64, 65535] {
            stream.write_rtp(
                RtpWrite::new(96.into(), seq.into(), 90_000, start, vec![0x10u8; 100])
                    .marker(true)
                    .nackable(true),
            );
            stream.send_queue.handle_timeout(start);
            buf.clear();
            let out = stream
                .poll_packet(start, &exts, None, codecs.params(), &mut buf)
                .unwrap();
            stream.observe_remote_output(*out.seq_no, buf.len(), true, false, start);
            if seq == 65534 {
                for _ in 0..4 {
                    buf.clear();
                    let pad = stream
                        .poll_independent_padding(true, false, start, &exts, None, codecs.params(), &mut buf)
                        .unwrap();
                    stream.observe_remote_output(*pad.seq_no, buf.len(), true, true, start);
                }
                buf.clear();
                let repair = stream
                    .poll_independent_padding(false, true, start, &exts, None, codecs.params(), &mut buf)
                    .unwrap();
                assert_eq!(*repair.header.ssrc, 44);
                assert_eq!(&buf[4..8], &0u32.to_be_bytes());
            }
        }
        let at = start + Duration::from_millis(101);
        let nack = NackEntry { pid: 65534, blp: 31 };
        stream.handle_nack([nack].into_iter(), at);
        let repairs: Vec<_> = stream.resends.iter().map(|r| *r.seq_no).collect();
        assert_eq!(repairs, [65534, 65539]);
        let mut twcc = 0;
        for expected in [Some(65534), Some(3), None] {
            assert_eq!(
                next_repair(&mut stream, at, &exts, codecs.params(), &mut twcc, &mut buf),
                expected
            );
        }
        let stats = stream.remote_feedback_stats().unwrap();
        assert_eq!((stats.packets_primary, stats.packets_padding), (2, 4));
    }

    #[test]
    fn late_packet_preserves_nack_head_and_newer_repairs_across_wrap() {
        let start = Instant::now();
        let mut stream = nacked_stream(start, Some(MediaKind::Video));
        stream.set_rtx_cache(4, DEFAULT_RTX_CACHE_DURATION, None);
        for seq in [65534u64, 65536, 65535] {
            stream.write_rtp(
                RtpWrite::new(96.into(), seq.into(), 90_000, start, vec![0x10u8; 100])
                    .nackable(true),
            );
            stream.send_queue.handle_timeout(start);
            let packet = stream.send_queue.pop(start).unwrap();
            stream.rtx_cache.cache_sent_packet(packet, start);
            stream.observe_remote_output(seq, 1000, true, false, start);
        }
        let nack = NackEntry { pid: 65535, blp: 1 };
        stream.handle_nack([nack].into_iter(), start + Duration::from_millis(101));
        let repairs: Vec<_> = stream.resends.iter().map(|r| *r.seq_no).collect();
        assert_eq!(repairs, [65535, 65536]);
        assert_eq!(*stream.rtx_cache.last_cached_seq_no().unwrap(), 65536);
    }

    #[test]
    fn dropped_slot_reserves_nack_history_without_probe_credit() {
        let now = Instant::now();
        let mut stream = StreamTx::new(42.into(), None, MidRid(Mid::from("vid"), None), false, 1200);
        for seq in [100, 102] {
            stream.observe_remote_output(seq, 120, true, false, now);
        }
        stream.observe_dropped_slot(101);
        let stats = stream.remote_feedback_stats().unwrap();
        assert_eq!((stats.packets_seen, stats.packets_padding, stats.bytes_padding), (2, 0, 0));
        assert_eq!(stats.last_padding_at, None);
        for seq in [101, 103] {
            stream.observe_remote_output(seq, 120, true, false, now);
        }
        assert_eq!(stream.remote_feedback_stats().unwrap().packets_seen, 3);
    }

    #[test]
    fn remb_identifies_a_bound_video_sender_before_its_first_packet() {
        let now = Instant::now();
        let mut stream = StreamTx::new(
            42.into(),
            Some(44.into()),
            MidRid(Mid::from("vid"), None),
            false,
            1200,
        );
        assert!(stream.remote_feedback_stats().is_none());
        stream.bind_nack_clock(now);
        let bound = stream.remote_feedback_stats().unwrap();
        assert_eq!((bound.ssrc, bound.rtx_ssrc), (42, Some(44)));
        assert_eq!(bound.packets_seen, 1);
        assert_eq!((bound.packets_primary, bound.bytes_primary), (0, 0));
        assert!(bound.last_output_at.is_none());
        assert!(stream.remote_feedback.is_none());
        stream.observe_remote_output(5, 120, true, false, now);
        let first = stream.remote_feedback_stats().unwrap();
        assert_eq!(first.packets_seen, bound.packets_seen);
        assert_eq!((first.packets_primary, first.bytes_primary), (1, 120));
        stream.retire_subscription();
        assert!(stream.remote_feedback_stats().is_none());
    }

    #[test]
    fn nack_clock_uses_bind_time_across_receiver_flush_and_rebind() {
        let start = Instant::now();
        let mut stream = StreamTx::new(
            42.into(),
            Some(44.into()),
            MidRid(Mid::from("vid"), None),
            false,
            1200,
        );
        stream.bind_nack_clock(start);
        assert!(stream.remote_feedback.is_none());
        for seq in 1..=2 {
            let base = start + Duration::from_secs(seq);
            let source = base + Duration::from_micros(900);
            stream.observe_remote_output(seq, 1000, true, false, source);
            let meter = stream.remote_feedback.as_mut().unwrap();
            // 100.1 ms since output, but 101 whole bind-relative ticks.
            let at = base + Duration::from_millis(101);
            let rtt = Duration::from_millis(70);
            assert_eq!(meter.reserve_nack(seq, rtt, source, at), Some(false));
            stream.flush_receiver_restart_history();
        }
        stream.retire_subscription();
        let rebound = start + Duration::from_micros(3_000_900);
        stream.bind_nack_clock(rebound);
        stream.observe_remote_output(3, 1000, true, false, rebound);
        let meter = stream.remote_feedback.as_mut().unwrap();
        let at = rebound + Duration::from_micros(100_100);
        assert_eq!(
            meter.reserve_nack(3, Duration::from_millis(70), rebound, at),
            None
        );
    }

    #[test]
    fn nack_history_tracks_sender_cache_and_flushes_without_resetting_stats() {
        let start = Instant::now();
        let later = start + Duration::from_secs(1);
        let mut stream = nacked_stream(start, Some(MediaKind::Audio));
        stream.set_rtx_cache(2, DEFAULT_RTX_CACHE_DURATION, None);
        assert!(stream.resends.is_empty());
        for seq in 7..=9 {
            stream.observe_remote_output(seq, 1000, true, false, start);
        }
        let meter = stream.remote_feedback.as_mut().unwrap();
        assert_eq!(meter.reserve_nack(7, Duration::ZERO, start, later), None);
        assert_eq!(meter.reserve_nack(8, Duration::ZERO, start, later), Some(false));
        stream.flush_receiver_restart_history();
        let meter = stream.remote_feedback.as_mut().unwrap();
        assert_eq!(meter.reserve_nack(9, Duration::ZERO, start, later), None);
        assert_eq!(meter.stats.packets_primary, 3);
        stream.set_rtx_cache(4, DEFAULT_RTX_CACHE_DURATION, None);
        for seq in 10..=13 {
            stream.observe_remote_output(seq, 1000, true, false, start);
        }
        let meter = stream.remote_feedback.as_mut().unwrap();
        assert_eq!(meter.reserve_nack(10, Duration::ZERO, start, later), Some(false));
        assert_eq!(meter.stats.packets_primary, 7);
    }

    #[test]
    fn nack_cooldown_uses_only_the_final_matched_nonzero_receiver_rtt() {
        use crate::util::SystemTimeExt;
        let start = Instant::now();
        let mut stream = nacked_stream(start, Some(MediaKind::Video));
        stream.resends.clear();
        stream.observe_remote_output(7, 1000, true, false, start);
        let ntp = std::time::UNIX_EPOCH + Duration::from_secs(1);
        stream.rr_rtt.primary(7);
        stream.rr_rtt.sender_report(ntp, start);
        let rr = crate::rtp_::ReceptionReport {
            ssrc: stream.ssrc,
            fraction_lost: 0,
            packets_lost: 0,
            max_seq: 7,
            jitter: 0,
            last_sr_time: (ntp.as_ntp_64() >> 16) as u32,
            last_sr_delay: 0,
        };
        let at = |ms| start + Duration::from_millis(ms);
        stream.observe_receiver_report_rtt(at(12), rr);
        assert_eq!(stream.take_receiver_report_rtt().unwrap().rtt_ms, 12);
        let nack = || [NackEntry { pid: 7, blp: 0 }].into_iter();
        stream.handle_nack(nack(), at(24));
        assert!(stream.resends.is_empty());
        stream.handle_nack(nack(), at(25));
        assert_eq!(stream.resends.len(), 1);

        // The final change to zero suppresses the sequencer update for this compound RR.
        stream.observe_receiver_report_rtt(at(125), rr);
        stream.observe_receiver_report_rtt(at(125), crate::rtp_::ReceptionReport {
            last_sr_delay: 8192,
            ..rr
        });
        assert_eq!(stream.take_receiver_report_rtt().unwrap().rtt_ms, 0);
        assert_eq!(stream.remote_feedback_rtt, Duration::from_millis(12));
        stream.reset_receiver_report_source();
        assert_eq!(stream.remote_feedback_rtt, Duration::from_millis(70));
    }

    #[test]
    fn queued_nacks_use_the_processing_clock_for_retry_spacing() {
        static DISPATCH: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let mut stream = nacked_stream(start, Some(MediaKind::Video));
        stream.resends.clear();
        stream.observe_remote_output(7, 1000, true, false, start);
        DISPATCH.set(at(151)).unwrap();
        stream.abs_send_time_clock = Some(|| *DISPATCH.get().unwrap());
        let nack = || [NackEntry { pid: 7, blp: 0 }].into_iter();
        // The request arrived early, but the sequencer drains it after the cooldown.
        stream.enqueue_nacks(nack());
        stream.queue_state(at(50));
        let first = stream.resends.pop_front().expect("queued repair");
        assert!(!first.repeated);
        assert_eq!(first.queued_at, at(151));
        // The next cooldown starts at admission, even with an older clock sample.
        stream.handle_nack(nack(), at(251));
        assert!(stream.resends.is_empty());
        stream.handle_nack(nack(), at(252));
        assert!(stream.resends.pop_front().unwrap().repeated);
    }

    #[test]
    fn first_nack_uses_source_time_even_after_pacer_delay() {
        let arrival = Instant::now();
        let sent = arrival + Duration::from_millis(95);
        let mut stream = nacked_stream(arrival, Some(MediaKind::Video));
        stream.set_rtx_cache(32, DEFAULT_RTX_CACHE_DURATION, None);
        // nacked_stream already wrote 7 through 9 on this SSRC.
        stream.write_rtp(
            RtpWrite::new(96.into(), 10.into(), 90_000, arrival - Duration::from_millis(30), vec![0x10u8; 100])
                .source_at(arrival)
                .nackable(true),
        );
        stream.send_queue.handle_timeout(sent);
        let packet = stream.send_queue.pop(sent).unwrap();
        assert_eq!(packet.timestamp, sent);
        stream.rtx_cache.cache_sent_packet(packet, sent);
        stream.observe_remote_output(10, 1000, true, false, sent);
        let nack = || [NackEntry { pid: 10, blp: 0 }].into_iter();
        for (elapsed, accepted) in [(100, false), (101, true), (201, false), (202, true)] {
            stream.handle_nack(nack(), arrival + Duration::from_millis(elapsed));
            assert_eq!(!stream.resends.is_empty(), accepted, "elapsed={elapsed}");
            stream.resends.clear();
        }
        assert_eq!(
            stream.remote_feedback_stats().unwrap().last_output_at,
            Some(sent)
        );
    }

    #[test]
    fn nack_half_range_uses_the_head_at_batch_processing() {
        let now = Instant::now();
        let mut stream = StreamTx::new(42.into(), None, MidRid("vid".into(), None), false, 1200);
        stream.set_rtx_cache(2, Duration::MAX, None);
        let seq = 65535u64;
        stream.write_rtp(
            RtpWrite::new(96.into(), seq.into(), 90_000, now, vec![0x10u8; 100]).nackable(true),
        );
        stream.send_queue.handle_timeout(now);
        let packet = stream.send_queue.pop(now).unwrap();
        stream.rtx_cache.cache_sent_packet(packet, now);
        let nack = || [NackEntry { pid: 65535, blp: 0 }].into_iter();
        stream.enqueue_nacks(nack());
        for sn in seq + 1..=seq + 32768 {
            stream.rtx_cache.exclude_primary_padding(sn);
        }
        let later = now + Duration::from_millis(101);
        stream.prepare_nacks(later);
        assert_eq!(*stream.resends.pop_front().unwrap().seq_no, seq);
        // At exactly half a cycle the wire PID still names the old packet.
        stream.handle_nack(nack(), later);
        assert_eq!(*stream.resends.pop_front().unwrap().seq_no, seq);
        stream.enqueue_nacks(nack());
        stream.rtx_cache.exclude_primary_padding(seq + 32769);
        stream.prepare_nacks(later);
        assert!(stream.resends.is_empty());
    }

    #[test]
    fn nack_flood_keeps_the_newest_expanded_requests_before_reserving_retries() {
        let start = Instant::now();
        let mut stream = nacked_stream(start, Some(MediaKind::Video));
        stream.resends.clear();
        stream.observe_remote_output(7, 1000, true, false, start);
        stream.observe_remote_output(8, 1000, true, false, start);
        stream.enqueue_nacks([NackEntry { pid: 7, blp: 1 }].into_iter());
        stream.enqueue_nacks((1..MAX_PENDING_NACKS).map(|_| NackEntry { pid: 42, blp: 0 }));
        assert_eq!(stream.pending_nacks.len(), MAX_PENDING_NACKS);
        let now = start + Duration::from_millis(101);
        stream.queue_state(now);
        assert_eq!(stream.resends.len(), 1);
        assert_eq!(*stream.resends[0].seq_no, 8);
        stream.resends.clear();
        stream.handle_nack([NackEntry { pid: 7, blp: 0 }].into_iter(), now);
        assert_eq!(*stream.resends[0].seq_no, 7);
        assert!(!stream.resends[0].repeated);
        stream.enqueue_nacks([NackEntry { pid: 9, blp: 0 }].into_iter());
        stream.flush_receiver_restart_history();
        assert!(stream.pending_nacks.is_empty());
    }

    #[test]
    fn capped_nacks_refund_retry_slots_and_keep_the_cooldown() {
        let start = Instant::now();
        let exts = ExtensionMap::standard();
        let codecs = CodecConfig::new_with_defaults();
        let mut buf = vec![];
        let mut twcc = 0;
        let mut stream = nacked_stream(start, Some(MediaKind::Video));
        stream.set_rtx_budget(0.5, 0);
        let mut repair = |s: &mut StreamTx, now| {
            next_repair(s, now, &exts, codecs.params(), &mut twcc, &mut buf)
        };
        assert_eq!(repair(&mut stream, start), Some(9));
        assert_eq!(repair(&mut stream, start), Some(8));
        stream.resends.clear();
        // The newest request hits the cap, the other is still queued.
        for seq in [7, 8] {
            stream.observe_remote_output(seq, 1000, true, false, start);
        }
        let nack = || [NackEntry { pid: 7, blp: 1 }].into_iter();
        for i in 1..=4 {
            let at = start + Duration::from_millis(101 * i);
            stream.handle_nack(nack(), at);
            assert_eq!(stream.resends.len(), 2);
            assert_eq!(repair(&mut stream, at), None);
            stream.handle_nack(nack(), at + Duration::from_millis(100));
            assert!(stream.resends.is_empty());
            assert_eq!(stream.remote_feedback_stats().unwrap().repeated_nacks, 0);
        }
        assert_eq!(stream.rtx_capped(), [0, 8]);
        stream.set_rtx_budget(0.0, 0);
        for i in 5..=8 {
            let at = start + Duration::from_millis(101 * i);
            stream.handle_nack(nack(), at);
            assert_eq!(repair(&mut stream, at), (i < 8).then_some(7));
            assert_eq!(repair(&mut stream, at), (i < 8).then_some(8));
        }
        assert_eq!(stream.remote_feedback_stats().unwrap().repeated_nacks, 4);
    }

    #[test]
    fn nack_layer_filter_preserves_cache_and_lower_encodings() {
        let now = Instant::now();
        let mut stream = nacked_stream(now, Some(MediaKind::Video));
        stream.resends.clear();
        for spatial in 0..3u8 {
            let mut ext = crate::rtp::ExtensionValues::default();
            ext.rtx_source_spatial = spatial;
            let seq = u64::from(spatial) + 10;
            stream.write_rtp(
                RtpWrite::new(96.into(), seq.into(), 90_000, now, vec![0x10u8; 100])
                    .ext_vals(ext)
                    .nackable(true),
            );
        }
        stream.send_queue.handle_timeout(now);
        while let Some(pkt) = stream.send_queue.pop(now) {
            stream.rtx_cache.cache_sent_packet(pkt, now);
        }
        for (limit, count) in [(Some(-1), 0), (Some(0), 1), (Some(1), 2), (None, 3)] {
            stream.set_rtx_max_spatial(limit);
            stream.handle_nack([NackEntry { pid: 10, blp: 3 }].into_iter(), now);
            assert_eq!(stream.resends.len(), count);
            for (i, resend) in stream.resends.drain(..).enumerate() {
                assert_eq!(*resend.seq_no, 10 + i as u64);
            }
        }
    }

    #[test]
    fn nack_throttle_ignores_new_nacks_until_cleared() {
        let now = Instant::now();
        let mut codecs = CodecConfig::empty();
        codecs.enable_opus(true, false);
        for p in codecs.iter_mut() {
            p.set_fb_nack(true);
        }
        let mut stream = StreamTx::new(42.into(), None, MidRid("aud".into(), None), false, 1200);
        stream.set_rtx_cache(200, DEFAULT_RTX_CACHE_DURATION, None);
        let exts = ExtensionMap::standard();
        let mut buf = vec![];
        for seq in [100u64, 101] {
            stream.write_rtp(
                RtpWrite::new(111.into(), seq.into(), 48_000, now, vec![0xf8, 0xff, 0xfe])
                    .nackable(true),
            );
        }
        stream.send_queue.handle_timeout(now);
        while stream
            .poll_packet(now, &exts, None, codecs.params(), &mut buf)
            .is_some()
        {}
        let nack = |pid| [NackEntry { pid, blp: 0 }].into_iter();
        assert!(!stream.nack_throttled());
        stream.set_nack_throttled(true);
        stream.handle_nack(nack(100), now);
        assert!(
            stream
                .poll_packet(now, &exts, None, codecs.params(), &mut buf)
                .is_none(),
            "a throttled stream does not answer NACKs"
        );
        stream.set_nack_throttled(false);
        stream.handle_nack(nack(101), now);
        let resend = stream
            .poll_packet(now, &exts, None, codecs.params(), &mut buf)
            .expect("NACKs are answered again once cleared");
        assert_eq!(resend.header.sequence_number, 101);
    }

    #[test]
    fn nack_throttle_gates_the_entry_and_keeps_the_queued_resend() {
        let now = Instant::now();
        let mut codecs = CodecConfig::empty();
        codecs.enable_opus(true, false);
        for p in codecs.iter_mut() {
            p.set_fb_nack(true);
        }
        let mut stream = StreamTx::new(42.into(), None, MidRid("aud".into(), None), false, 1200);
        stream.set_rtx_cache(200, DEFAULT_RTX_CACHE_DURATION, None);
        let exts = ExtensionMap::standard();
        let mut buf = vec![];
        for seq in [100u64, 101] {
            stream.write_rtp(
                RtpWrite::new(111.into(), seq.into(), 48_000, now, vec![0xf8, 0xff, 0xfe])
                    .nackable(true),
            );
        }
        stream.send_queue.handle_timeout(now);
        while stream
            .poll_packet(now, &exts, None, codecs.params(), &mut buf)
            .is_some()
        {}
        let nack = |pid| [NackEntry { pid, blp: 0 }].into_iter();

        stream.handle_nack(nack(100), now);
        // A second RTCP batch arrives while the pacer still owns the first.
        stream.enqueue_nacks(nack(101));
        stream.set_nack_throttled(true);
        let queued = stream
            .poll_packet(now, &exts, None, codecs.params(), &mut buf)
            .expect("a resend scheduled before the window is still sent during it");
        assert_eq!(
            queued.header.sequence_number, 100,
            "the gate does not cancel work already on the resend queue"
        );

        stream.enqueue_nacks(nack(101));
        assert!(
            stream.resends.is_empty(),
            "a NACK arriving while throttled is discarded at the entry, not deferred"
        );
        stream.set_nack_throttled(false);
        let after = stream
            .poll_packet(now, &exts, None, codecs.params(), &mut buf)
            .map(|p| p.header.sequence_number);
        assert_ne!(
            after,
            Some(101),
            "clearing the throttle does not retroactively answer the discarded NACK"
        );
        stream.enqueue_nacks(nack(101));
        let fresh = stream.poll_packet(now, &exts, None, codecs.params(), &mut buf);
        assert_eq!(fresh.map(|p| p.header.sequence_number), Some(101));
    }

    #[test]
    fn nack_throttle_keeps_the_rtx_cache_across_the_window() {
        let now = Instant::now();
        let mut codecs = CodecConfig::empty();
        codecs.enable_opus(true, false);
        for p in codecs.iter_mut() {
            p.set_fb_nack(true);
        }
        let mut stream = StreamTx::new(42.into(), None, MidRid("aud".into(), None), false, 1200);
        stream.set_rtx_cache(200, DEFAULT_RTX_CACHE_DURATION, None);
        let exts = ExtensionMap::standard();
        let mut buf = vec![];
        stream.write_rtp(
            RtpWrite::new(111.into(), 100u64.into(), 48_000, now, vec![0xf8, 0xff, 0xfe])
                .nackable(true),
        );
        stream.send_queue.handle_timeout(now);
        while stream
            .poll_packet(now, &exts, None, codecs.params(), &mut buf)
            .is_some()
        {}
        let nack = |pid| [NackEntry { pid, blp: 0 }].into_iter();

        stream.set_nack_throttled(true);
        stream.write_rtp(
            RtpWrite::new(111.into(), 101u64.into(), 48_000, now, vec![0xf8, 0xff, 0xfe])
                .nackable(true),
        );
        stream.send_queue.handle_timeout(now);
        let media = stream
            .poll_packet(now, &exts, None, codecs.params(), &mut buf)
            .expect("media keeps flowing while NACKs are throttled");
        assert_eq!(media.header.sequence_number, 101);
        assert_eq!(
            stream.rtx_cache.last_cached_seq_no(),
            Some(101u64.into()),
            "the packet sent during the window stays in the retransmit cache"
        );

        stream.set_nack_throttled(false);
        stream.handle_nack(nack(101), now);
        let in_window = stream
            .poll_packet(now, &exts, None, codecs.params(), &mut buf)
            .expect("the packet sent during the window is answerable once cleared");
        assert_eq!(in_window.header.sequence_number, 101);
        stream.handle_nack(nack(100), now);
        let before_window = stream
            .poll_packet(now, &exts, None, codecs.params(), &mut buf)
            .expect("the packet cached before the window is still answerable");
        assert_eq!(before_window.header.sequence_number, 100);
    }

    #[test]
    fn opus_nack_retransmits_original_packet_without_rtx_header_or_sequence() {
        for (nack, red) in [(true, false), (false, false), (true, true)] {
            let now = Instant::now();
            let mut codecs = CodecConfig::empty();
            codecs.enable_opus(true, red);
            for p in codecs.iter_mut() {
                p.set_fb_nack(nack);
            }
            let pt: Pt = if red { 63.into() } else { 111.into() };
            let mut stream =
                StreamTx::new(42.into(), None, MidRid("aud".into(), None), false, 1200);
            stream.rtx_ratio_cap = None;
            stream.set_rtx_cache(200, DEFAULT_RTX_CACHE_DURATION, None);
            let payload = vec![0xf8, 0xff, 0xfe];
            stream.write_rtp(
                RtpWrite::new(pt, 65_535.into(), 48_000, now, payload.clone()).nackable(true),
            );
            stream.send_queue.handle_timeout(now);
            let exts = ExtensionMap::standard();
            let mut buf = vec![];
            let first = stream
                .poll_packet(now, &exts, None, codecs.params(), &mut buf)
                .unwrap();
            assert_eq!(first.header.ssrc, 42.into());
            assert_eq!(first.header.sequence_number, 65_535);
            assert_eq!(&buf[first.header.header_len..], payload);
            stream.handle_nack(
                [NackEntry {
                    pid: 65_535,
                    blp: 0,
                }]
                .into_iter(),
                now,
            );
            let resend = stream.poll_packet(now, &exts, None, codecs.params(), &mut buf);
            if nack && !red {
                let resend = resend.expect("plain Opus NACK must produce an actual RTP packet");
                assert_eq!(resend.header.ssrc, 42.into());
                assert_eq!(resend.header.payload_type, 111.into());
                assert_eq!(resend.header.sequence_number, 65_535);
                assert_eq!(*resend.seq_no, 65_535);
                assert_eq!(
                    &buf[resend.header.header_len..],
                    payload,
                    "plain audio must not carry an RTX OSN prefix"
                );
                // Revoking NACK clears old cached packets as well as queued resends.
                stream.handle_nack(
                    [NackEntry {
                        pid: 65_535,
                        blp: 0,
                    }]
                    .into_iter(),
                    now,
                );
                stream.clear_retransmissions();
                assert!(
                    stream
                        .poll_packet(now, &exts, None, codecs.params(), &mut buf)
                        .is_none()
                );
            } else {
                assert!(
                    resend.is_none(),
                    "RED/no-NACK audio must not enter the resend cache"
                );
                assert!(stream.rtx_cache.last_cached_seq_no().is_none());
            }
        }
    }

    #[test]
    fn cancelling_pending_rtx_padding_preserves_media_resends_cache_and_sequence() {
        let now = Instant::now();
        let mut stream = StreamTx::new(
            42.into(),
            Some(44.into()),
            MidRid("vid".into(), None),
            false,
            1200,
        );
        stream.pt_for_padding = Some(96.into());
        stream.seq_no = 321.into();
        stream.seq_no_rtx = 65_535.into();
        stream.rtx_ratio_cap = None;
        for seq in [7u64, 8] {
            stream.write_rtp(
                RtpWrite::new(96.into(), seq.into(), 90_000, now, vec![0x10u8; 100]).nackable(true),
            );
        }
        let earlier = now - Duration::from_millis(10);
        stream.send_queue.handle_timeout(earlier);
        let cached = stream.send_queue.pop(earlier).unwrap();
        stream.rtx_cache.cache_sent_packet(cached, now);
        stream.resends.push_back(Resend {
            seq_no: 7.into(),
            queued_at: now,
            repeated: false,
            payload_size: 100,
        });
        stream.generate_padding(3000);
        stream.queue_state(now);
        assert!(stream.queue_info().is_some());
        assert!(stream.padding_enabled());

        stream.clear_pending_padding();
        assert_eq!(stream.padding, 0);
        assert!(stream.queue_info().is_none());
        assert_eq!(*stream.seq_no, 321);
        assert_eq!(*stream.seq_no_rtx, 65_535);
        assert_eq!(stream.resends.len(), 1);
        assert_eq!(stream.rtx_cache.last_cached_seq_no(), Some(7.into()));
        assert!(
            stream
                .rtx_cache
                .get_cached_packet_by_seq_no(7.into())
                .is_some()
        );
        assert!(!stream.send_queue.is_empty());
        assert_eq!(stream.queue_state(now).snapshot.packet_count, 2);

        // These are real packet polls after cancellation: the outstanding RTX
        // and queued media remain sendable, but no expired padding follows.
        let exts = ExtensionMap::standard();
        let codecs = CodecConfig::new_with_defaults();
        let mut buf = vec![];
        let mut twcc = 0;
        let resend = stream
            .poll_packet(now, &exts, Some(&mut twcc), codecs.params(), &mut buf)
            .unwrap();
        assert_eq!(resend.header.ssrc, 44.into());
        assert_eq!(*resend.seq_no, 65_535);
        assert!(!resend.is_padding);
        // The next primary competes with other tracks after this RTX send.
        assert_eq!(stream.queue_state(now).snapshot.last_emitted, Some(now));
        // An RTX emission must not masquerade as fresh primary media.
        assert_eq!(stream.debug_primary_packets(), (None, None));
        let media = stream
            .poll_packet(now, &exts, Some(&mut twcc), codecs.params(), &mut buf)
            .unwrap();
        assert_eq!(media.header.ssrc, 42.into());
        assert_eq!(*media.seq_no, 8);
        assert!(!media.is_padding);
        assert_eq!(
            stream.debug_primary_packets(),
            (Some((8, 90_000, false)), None)
        );
        assert!(stream.debug_sender_report(now).is_none());
        let mut feedback = VecDeque::new();
        stream.create_sr_and_update(now, &mut feedback, true);
        let report = stream.debug_sender_report(now).unwrap();
        assert_eq!(report.ssrc, 42.into());
        assert_eq!(report.sender_packet_count, 1);
        assert_eq!(media.binding_bytes, 4); // one-byte MID header plus "vid"
        assert_eq!(report.sender_octet_count as usize + 4, buf.len());
        assert_eq!(
            stream.debug_sender_report(now + Duration::from_secs(1)),
            Some(report)
        );
        assert!(
            stream
                .poll_packet(now, &exts, Some(&mut twcc), codecs.params(), &mut buf)
                .is_none()
        );
        // A new authorization can generate padding again without reusing the
        // previous RTX extended sequence number at the 16-bit rollover.
        stream.generate_padding(32);
        let replacement = stream
            .poll_packet(now, &exts, Some(&mut twcc), codecs.params(), &mut buf)
            .unwrap();
        assert!(replacement.is_padding);
        assert_eq!(*replacement.seq_no, 65_536);
        assert_eq!(
            stream.debug_primary_packets(),
            (Some((8, 90_000, false)), None)
        );
    }

    #[test]
    fn streams_cancel_pending_padding_on_regular_and_fallback_sources() {
        use crate::media::MID_PROBE;
        use crate::streams::Streams;

        let now = Instant::now();
        let mut streams = Streams::new(false, 1200, Duration::from_millis(1500));
        let regular = MidRid("vid".into(), None);
        let stream = streams.declare_stream_tx(42.into(), Some(44.into()), regular);
        stream.pt_for_padding = Some(96.into());
        stream.generate_padding(3000);
        stream.seq_no_rtx = 123.into();
        streams.set_probe_media(Some(("aud".into(), 111.into())));
        let fallback = MidRid(MID_PROBE, None);
        let stream = streams.stream_tx_by_midrid(fallback).unwrap();
        stream.seq_no = 65_536.into();
        stream.generate_padding(480);
        assert!(
            streams
                .send_queue_states(now, |_, _| true)
                .any(|q| q.snapshot.packet_count > 0)
        );

        streams.clear_pending_padding();
        assert!(
            streams
                .send_queue_states(now, |_, _| true)
                .all(|q| q.snapshot.packet_count == 0)
        );
        let stream = streams.stream_tx_by_midrid(regular).unwrap();
        assert_eq!(stream.padding, 0);
        assert_eq!(*stream.seq_no_rtx, 123);
        let stream = streams.stream_tx_by_midrid(fallback).unwrap();
        assert_eq!(stream.padding, 0);
        assert_eq!(*stream.seq_no, 65_536);

        // The same live fallback can serve the next independent probe.
        let exts = ExtensionMap::standard();
        let codecs = CodecConfig::new_with_defaults();
        let mut buf = vec![];
        let mut twcc = 0;
        assert!(
            stream
                .poll_packet(now, &exts, Some(&mut twcc), codecs.params(), &mut buf)
                .is_none()
        );
        stream.generate_padding(240);
        let packet = stream
            .poll_packet(now, &exts, Some(&mut twcc), codecs.params(), &mut buf)
            .unwrap();
        assert!(packet.is_padding);
        assert_eq!(*packet.seq_no, 65_536);
    }

    #[test]
    fn regular_padding_does_not_search_probe_negotiation() {
        let mut streams = crate::streams::Streams::new(false, 1200, Duration::from_millis(1500));
        let stream =
            streams.declare_stream_tx(42.into(), Some(44.into()), MidRid("vid".into(), None));
        stream.pt_for_padding = Some(96.into());
        let queues: Vec<_> = streams
            .send_queue_states(Instant::now(), |_, _| {
                panic!("ordinary padding must not check probe negotiation")
            })
            .collect();
        assert_eq!(queues.len(), 1);
        assert!(queues[0].use_for_padding);
    }

    #[test]
    fn absolute_send_time_excludes_the_inbound_queue_delay() {
        let received = Instant::now() - Duration::from_millis(700);
        let codecs = CodecConfig::new_with_defaults();
        let mut exts = ExtensionMap::empty();
        exts.set(2, Extension::AbsoluteSendTime);
        let mut stream = StreamTx::new(
            42.into(), Some(44.into()), MidRid("vid".into(), None), false, 1200,
        );
        stream.write_rtp(
            RtpWrite::new(96.into(), 7.into(), 90000, received, vec![0x10; 100])
                .nackable(true),
        );
        stream.send_queue.handle_timeout(received);
        let mut buf = vec![];
        stream.abs_send_time_clock = Some(Instant::now);
        let before = Instant::now();
        let receipt = stream
            .poll_packet(received, &exts, None, codecs.params(), &mut buf)
            .unwrap();
        let after = Instant::now();
        let stamp = receipt.header.ext_vals.abs_send_time.unwrap();
        assert!((before..=after).contains(&stamp));
        let mut header = RtpHeader::parse(&buf, &exts).unwrap();
        header.ext_vals.update_absolute_send_time(after + Duration::from_millis(1));
        let wire = header.ext_vals.abs_send_time.unwrap();
        assert!(wire.max(stamp) - wire.min(stamp) < Duration::from_micros(10));
    }

    #[test]
    fn probe_absolute_send_time_follows_negotiated_extensions() {
        let now = Instant::now();
        let codecs = CodecConfig::new_with_defaults();
        for negotiated in [false, true] {
            let mut exts = ExtensionMap::empty();
            exts.set(1, Extension::RtpMid);
            exts.set(3, Extension::TransportSequenceNumber);
            if negotiated {
                exts.set(2, Extension::AbsoluteSendTime);
            }
            let mut stream = StreamTx::new_probe(1200);
            stream.set_probe_media("aud".into(), 111.into());
            stream.generate_padding(240);
            let mut twcc = 42;
            let mut buf = vec![];
            let receipt = stream
                .poll_packet(now, &exts, Some(&mut twcc), codecs.params(), &mut buf)
                .unwrap();
            assert_eq!(
                receipt.header.ext_vals.abs_send_time,
                negotiated.then_some(now)
            );
            let header = RtpHeader::parse(&buf, &exts).unwrap();
            assert_eq!(header.ext_vals.abs_send_time.is_some(), negotiated);
            assert_eq!(header.ext_vals.transport_cc, Some(42));
            assert!(header.ssrc.is_probe());
            assert!(header.has_padding);
        }
    }

    #[test]
    fn padding_accounting_and_sequence_rollover() {
        let now = Instant::now();
        let mut sender = StreamTx::new_probe(1200);
        sender.set_probe_media("aud".into(), 111.into());
        sender.seq_no = 65_535.into();
        let codecs = CodecConfig::new_with_defaults();
        let mut twcc = 131_071;
        let mut buf = vec![];
        let exts = ExtensionMap::standard();
        sender.generate_padding(241);
        let first = sender
            .poll_packet(now, &exts, Some(&mut twcc), codecs.params(), &mut buf)
            .unwrap();
        assert_eq!(first.payload_size, 240);
        assert!(first.header.has_padding);
        assert_eq!(first.header.ext_vals.abs_send_time, Some(now));
        assert_eq!(*first.seq_no, 65_535);
        let second = sender
            .poll_packet(now, &exts, Some(&mut twcc), codecs.params(), &mut buf)
            .unwrap();
        assert_eq!(*second.seq_no, 65_536);
        assert_eq!(second.header.sequence_number, 0);
        assert_eq!(second.header.ext_vals.transport_cc, Some(0));
        assert_eq!(second.payload_size, SRTP_BLOCK_SIZE);
        assert_eq!(buf.len(), second.header.header_len + second.payload_size);
        assert!(
            RtpHeader::unpad_payload(&buf[second.header.header_len..])
                .unwrap()
                .is_empty()
        );
        assert_eq!(sender.queue_state(now).snapshot.packet_count, 0);
        assert_eq!(twcc, 131_073);
    }

    #[test]
    fn probe_stream_rebinding_preserves_srtp_sequence_and_discards_pending_padding() {
        use crate::media::MID_PROBE;
        use crate::rtp_::MidRid;
        use crate::streams::Streams;

        let now = Instant::now();
        let mut streams = Streams::new(false, 1200, Duration::from_millis(1500));
        let queue = MidRid(MID_PROBE, None);
        let mut twcc = 0;
        let mut buf = vec![];
        let exts = ExtensionMap::standard();
        let codecs = CodecConfig::new_with_defaults();
        streams.set_probe_media(Some(("aud".into(), 111.into())));
        let stream = streams.stream_tx_by_midrid(queue).unwrap();
        stream.generate_padding(480);
        let first = stream
            .poll_packet(now, &exts, Some(&mut twcc), codecs.params(), &mut buf)
            .unwrap();
        assert_eq!(first.header.ext_vals.mid, Some("aud".into()));

        // Ending a cluster must drop any unsent padding and remove its source
        // from selection, without resetting the SRTP index for the next cluster.
        streams.set_probe_media(None);
        assert!(streams.stream_tx_by_midrid(queue).is_none());
        assert_eq!(streams.send_queue_states(now, |_, _| true).count(), 0);
        streams.set_probe_media(Some(("vid".into(), 96.into())));
        assert_eq!(streams.streams_tx().count(), 0);
        let stream = streams.stream_tx_by_midrid(queue).unwrap();
        assert!(
            stream
                .poll_packet(now, &exts, Some(&mut twcc), codecs.params(), &mut buf)
                .is_none()
        );
        stream.generate_padding(240);
        let second = stream
            .poll_packet(now, &exts, Some(&mut twcc), codecs.params(), &mut buf)
            .unwrap();
        assert_eq!(*second.seq_no, *first.seq_no + 1);
        assert_eq!(second.header.ext_vals.transport_cc, Some(1));
        assert_eq!(second.header.ext_vals.mid, Some("vid".into()));
        assert_eq!(second.header.payload_type, 96.into());
    }

    #[test]
    fn queue_info_is_cached_on_queue_state_update() {
        let mut stream = StreamTx::new(42.into(), None, MidRid(Mid::from("0"), None), false, 1200);

        assert!(stream.queue_info().is_none());

        let now = Instant::now();
        let first_unsent = now - Duration::from_millis(10);
        stream.resends.push_back(Resend {
            seq_no: 7.into(),
            queued_at: first_unsent,
            repeated: false,
            payload_size: 123,
        });
        stream.queue_state(now);

        let info = stream.queue_info().expect("queue info after pacer update");
        assert_eq!(info.created_at(), now);
        assert_eq!(info.byte_size(), 123);
        assert_eq!(info.packet_count(), 1);
        assert_eq!(info.first_unsent(), Some(first_unsent));

        stream.reset_buffers();
        assert!(stream.queue_info().is_none());
    }

    #[test]
    fn sub_average_padding_is_visible_to_the_pacer() {
        let mut stream = StreamTx::new(42.into(), None, MidRid(Mid::from("0"), None), false, 1200);
        stream.padding = 240;

        let snapshot = stream
            .queue_state_padding(Instant::now())
            .expect("nonzero padding must produce a queue snapshot");

        assert_eq!(snapshot.byte_size, 240);
        assert_eq!(snapshot.packet_count, 1);
    }

    #[test]
    fn inactive_layer_report_cannot_learn_a_new_offset() {
        let mut stream = StreamTx::new(42.into(), None, MidRid(Mid::from("0"), None), false, 1200);
        stream.rr_rtt.primary(1);
        let at = Instant::now();
        let ts = MediaTime::from_90khz;
        let low = SenderInfo {
            ssrc: 7.into(),
            ntp_time: std::time::UNIX_EPOCH,
            rtp_time: ts(500),
            sender_packet_count: 12,
            sender_octet_count: 900,
        };
        let high = SenderInfo { ssrc: 8.into(), ..low };
        stream.set_publisher_clock(7, ts(100), ts(110), None);
        stream.update_publisher_report(low, at);
        stream.update_publisher_report(high, at);
        stream.set_publisher_clock(8, ts(200), ts(220), Some((high, at)));
        assert!(!stream.reportable(true));
        stream.update_publisher_report(high, at);
        assert_eq!(stream.sender_info(at).rtp_time, ts(520));
        // No newer low SR. Restore the old offset, not the new one.
        stream.set_publisher_clock(7, ts(300), ts(330), Some((low, at)));
        assert!(stream.reportable(true));
        assert_eq!(stream.sender_info(at).rtp_time, ts(510));
        let newer = SenderInfo { rtp_time: ts(600), ..high };
        stream.update_publisher_report(newer, at);
        stream.set_publisher_clock(8, ts(400), ts(440), Some((newer, at)));
        assert!(!stream.reportable(true));
        stream.update_publisher_report(newer, at);
        assert_eq!(stream.sender_info(at).rtp_time, ts(640));
    }

    #[test]
    fn publisher_report_checks_the_extended_switch_timestamp() {
        let at = Instant::now();
        let ts = MediaTime::from_90khz;
        let cycle = 1_u64 << 32;
        for (start, ticks, valid) in [
            (100, 2_592_000_100, true), // eight hours at 90 kHz
            (cycle + 100, 150, false),  // same low bits, previous cycle
            (cycle + 100, cycle + 150, true),
        ] {
            let mut stream = StreamTx::new(42.into(), None, MidRid(Mid::from("0"), None), false, 1200);
            stream.rr_rtt.primary(1);
            stream.set_publisher_clock(7, ts(start), ts(start + 10), None);
            let report = SenderInfo {
                ssrc: 7.into(),
                ntp_time: std::time::UNIX_EPOCH,
                rtp_time: ts(ticks),
                sender_packet_count: 1,
                sender_octet_count: 100,
            };
            stream.update_publisher_report(report, at);
            assert_eq!(stream.reportable(true), valid, "{start} -> {ticks}");
            if valid {
                assert_eq!(stream.sender_info(at).rtp_time.numer(), ticks + 10);
            }
        }
    }

    #[test]
    fn delayed_publisher_report_cannot_rewind_forwarded_rtp() {
        let mut stream = StreamTx::new(42.into(), None, MidRid(Mid::from("0"), None), false, 1200);
        let at = Instant::now();
        let start = MediaTime::from_90khz(u64::from(u32::MAX) - 9999);
        let mut sr = SenderInfo {
            ssrc: 7.into(),
            ntp_time: std::time::UNIX_EPOCH,
            rtp_time: start,
            sender_packet_count: 12,
            sender_octet_count: 900,
        };
        stream.set_publisher_clock(7, start, start, None);
        stream.update_publisher_report(sr, at);
        let mut feedback = VecDeque::new();
        let mut check = |stream: &mut StreamTx, ms, expected| {
            let now = at + Duration::from_millis(ms);
            feedback.clear();
            stream.create_sr_and_update(now, &mut feedback, true);
            let actual = match feedback.front() {
                Some(Rtcp::SenderReport(report)) => Some(report.sender_info.rtp_time.numer()),
                None => None,
                _ => panic!("unexpected feedback"),
            };
            assert_eq!(actual, expected);
            assert_eq!(stream.last_sender_report, now);
        };
        check(&mut stream, 0, Some(u64::from(u32::MAX) - 9999));
        check(&mut stream, 500, Some(35000));
        // The incoming SR advanced across wrap but trails our extrapolated SR.
        sr.ntp_time += Duration::from_millis(222);
        sr.rtp_time = MediaTime::from_90khz((1_u64 << 32) + 10000);
        stream.update_publisher_report(sr, at + Duration::from_millis(600));
        check(&mut stream, 600, None);
        check(&mut stream, 800, None);
        check(&mut stream, 1000, Some(46000));
        // Eight hours at 90 kHz exceeds the signed half-cycle.
        let gap = Duration::from_secs(8 * 3600);
        stream.flush_receiver_restart_history();
        sr.ntp_time += gap;
        sr.rtp_time = MediaTime::from_90khz(sr.rtp_time.numer() + 2_592_000_000);
        stream.set_publisher_clock(7, sr.rtp_time, sr.rtp_time, None);
        stream.update_publisher_report(sr, at + Duration::from_millis(600) + gap);
        check(&mut stream, 28_801_000, Some(2_592_046_000));
    }

    #[test]
    fn publisher_clock_keeps_extended_ticks_across_long_unmute() {
        let mut stream = StreamTx::new(42.into(), None, MidRid(Mid::from("0"), None), false, 1200);
        let at = Instant::now();
        let ts = MediaTime::from_90khz;
        stream.set_publisher_clock(7, ts(0), ts(50), None);
        // An unmute can run faster than nominal. A subsequent muted clock
        // can advance by a whole cycle plus a small wire delta.
        for (seconds, ticks, send) in [
            (0, 0, true),
            (28_800, 3_000_000_000, true),
            (128_800, 3_000_100_000 + (1_u64 << 32), false),
            (128_801, 3_000_190_000 + (1_u64 << 32), true),
        ] {
            let elapsed = Duration::from_secs(seconds);
            let sr = SenderInfo {
                ssrc: 7.into(),
                ntp_time: std::time::UNIX_EPOCH + elapsed,
                rtp_time: ts(ticks),
                sender_packet_count: 12,
                sender_octet_count: 900,
            };
            stream.update_publisher_report(sr, at + elapsed);
            let mut feedback = VecDeque::new();
            stream.create_sr_and_update(at + elapsed, &mut feedback, true);
            assert_eq!(feedback.len(), usize::from(send), "{seconds}");
            if send {
                let Some(Rtcp::SenderReport(report)) = feedback.front() else {
                    panic!("missing sender report");
                };
                assert_eq!(report.sender_info.rtp_time.numer(), u64::from((ticks + 50) as u32));
            }
        }
    }

    #[test]
    fn zero_ntp_publisher_report_does_not_start_a_clock_rate_window() {
        let mut stream = StreamTx::new(42.into(), None, MidRid(Mid::from("0"), None), false, 1200);
        let at = Instant::now();
        let epoch = std::time::UNIX_EPOCH - Duration::from_secs(2_208_988_800);
        let ts = MediaTime::from_90khz;
        stream.set_publisher_clock(7, ts(100), ts(150), None);
        stream.rr_rtt.primary(1);
        for (seconds, ticks) in [(0, 100), (3_900_000_000, 200)] {
            let ntp = epoch + Duration::from_secs(seconds);
            let sr = SenderInfo {
                ssrc: 7.into(),
                ntp_time: ntp,
                rtp_time: ts(ticks),
                sender_packet_count: 1,
                sender_octet_count: 100,
            };
            stream.update_publisher_report(sr, at);
            assert!(stream.reportable(true));
            let mut feedback = VecDeque::new();
            stream.create_sr_and_update(at, &mut feedback, true);
            let Some(Rtcp::SenderReport(report)) = feedback.front() else {
                panic!("missing sender report");
            };
            assert_eq!(report.sender_info.ntp_time, ntp);
            assert_eq!(report.sender_info.rtp_time, ts(ticks + 50));
        }
    }

    #[test]
    fn slow_publisher_clock_suppresses_reports_until_recovery() {
        let mut stream = StreamTx::new(42.into(), None, MidRid(Mid::from("0"), None), false, 1200);
        let at = Instant::now();
        let audio = |ticks| MediaTime::new(ticks, Frequency::FORTY_EIGHT_KHZ);
        stream.set_publisher_clock(7, audio(0), audio(50), None);
        let mut feedback = VecDeque::new();
        for (ms, ticks, send) in [
            (0, 0, true),
            (500, 4000, true),
            (1000, 8000, false),
            (1500, 32000, false),
            (2000, 56000, true),
            (3000, 80000, true),
        ] {
            let elapsed = Duration::from_millis(ms);
            let sr = SenderInfo {
                ssrc: 7.into(),
                ntp_time: std::time::UNIX_EPOCH + elapsed,
                rtp_time: audio(ticks),
                sender_packet_count: 12,
                sender_octet_count: 900,
            };
            stream.update_publisher_report(sr, at + elapsed);
            feedback.clear();
            stream.create_sr_and_update(at + elapsed, &mut feedback, true);
            assert_eq!(matches!(feedback.front(), Some(Rtcp::SenderReport(_))), send, "{ms}");
            assert_eq!(stream.last_sender_report, at + elapsed);
        }
    }

    #[test]
    fn bound_sender_sdes_uses_livekit_stream_and_mid_until_retirement() {
        let mut stream = StreamTx::new(42.into(), None, MidRid(Mid::from("7"), None), false, 1200);
        stream.bind_subscription_sdes("PA_a|TR_b");
        let ds = stream.create_sdes().unwrap();
        assert_eq!(ds.reports[0].values[0], (SdesType::CNAME, "PA_a|TR_b".into()));
        assert_eq!(ds.reports[0].values[1], (SdesType::from(15), "7".into()));
        stream.retire_subscription();
        assert!(stream.create_sdes().is_none());
    }

    #[test]
    fn sender_report_translates_publisher_clock_across_wrap_and_layer_switch() {
        let mut stream = StreamTx::new(42.into(), None, MidRid(Mid::from("0"), None), false, 1200);
        let at = Instant::now();
        let ntp = std::time::UNIX_EPOCH + Duration::from_secs(12345);
        let sr = SenderInfo {
            ssrc: 7.into(),
            ntp_time: ntp,
            rtp_time: MediaTime::from_90khz(u64::from(u32::MAX) - 99),
            sender_packet_count: 12,
            sender_octet_count: 900,
        };
        stream.rr_rtt.primary(1);
        stream.set_publisher_clock(
            7,
            MediaTime::from_90khz(u64::from(u32::MAX) - 200),
            MediaTime::from_90khz(u64::from(u32::MAX) - 150),
            None,
        );
        assert!(!stream.reportable(true));
        stream.update_publisher_report(sr, at);
        assert!(stream.reportable(true));
        let info = stream.sender_info(at + Duration::from_millis(500));
        assert_eq!(info.ssrc, 42.into());
        assert_eq!(info.ntp_time, ntp + Duration::from_millis(500));
        assert_eq!(info.rtp_time, MediaTime::from_90khz((1_u64 << 32) + 44_950));
        stream.set_publisher_clock(7, MediaTime::from_90khz(100), MediaTime::from_90khz(900), Some((sr, at)));
        assert_eq!(stream.sender_info(at + Duration::from_millis(500)), info);
        stream.set_publisher_clock(9, MediaTime::from_90khz(1200), MediaTime::from_90khz(100), Some((sr, at)));
        stream.update_publisher_report(sr, at);
        assert!(!stream.reportable(true));
        let next = SenderInfo { ssrc: 9.into(), rtp_time: MediaTime::from_90khz(1500), ..sr };
        stream.update_publisher_report(next, at);
        assert_eq!(stream.sender_info(at).rtp_time, MediaTime::from_90khz(400));
        stream.flush_receiver_restart_history();
        stream.update_publisher_report(next, at);
        assert!(!stream.reportable(true));
        stream.set_publisher_clock(9, MediaTime::from_90khz(10), MediaTime::from_90khz(410), None);
        assert!(!stream.reportable(true));
        let fresh = SenderInfo { rtp_time: MediaTime::from_90khz(20), ..next };
        stream.update_publisher_report(fresh, at);
        assert!(stream.reportable(true));
        assert_eq!(stream.sender_info(at).rtp_time, MediaTime::from_90khz(420));
        stream.pause_publisher_clock();
        stream.rr_rtt.padding(2);
        assert!(!stream.reportable(true));
        // Without an intervening SR, the previous mapping is still valid.
        stream.set_publisher_clock(9, MediaTime::from_90khz(30), MediaTime::from_90khz(430), None);
        assert!(stream.reportable(true));

        stream.pause_publisher_clock();
        let paused = SenderInfo { rtp_time: MediaTime::from_90khz(50), ..fresh };
        stream.update_publisher_report(paused, at);
        stream.set_publisher_clock(
            9,
            MediaTime::from_90khz(40),
            MediaTime::from_90khz(440),
            Some((paused, at)),
        );
        assert!(!stream.reportable(true));
        let resumed = SenderInfo { rtp_time: MediaTime::from_90khz(60), ..fresh };
        stream.update_publisher_report(resumed, at);
        assert!(stream.reportable(true));
        assert_eq!(stream.sender_info(at).rtp_time, MediaTime::from_90khz(460));
    }

    #[test]
    fn subscriber_report_tick_groups_late_audio_and_video_without_bursts() {
        use crate::streams::{StreamTimeoutConfig, Streams};
        let start = Instant::now();
        let period = Duration::from_secs(3);
        let intervals = RtcpReportIntervals { audio: period, video: period };
        let mut streams = Streams::new(false, 1200, Duration::from_secs(1));
        streams.sender_intervals = Some(intervals);
        streams.downtrack_counts = true;
        streams.require_primary_for_sr = true;
        streams.start_subscriber_reports(start);
        let codecs = CodecConfig::empty();
        let tick = |streams: &mut Streams, elapsed| {
            let mut feedback = VecDeque::new();
            streams.handle_timeout(
                start + Duration::from_secs(elapsed),
                1.into(),
                false,
                &[],
                StreamTimeoutConfig { codecs: &codecs, intervals },
                &mut feedback,
            );
            feedback.len()
        };
        let add = |streams: &mut Streams, id: u32, kind| {
            let mid = Mid::from(id.to_string().as_str());
            let stream = streams.declare_stream_tx(id.into(), None, MidRid(mid, None));
            stream.kind = Some(kind);
            stream.bind_subscription_sdes("PA_test");
        };
        let reference = |stream: &mut StreamTx, rate| {
            let ts = MediaTime::new(1000, rate);
            stream.set_publisher_clock(7, ts, ts, None);
            stream.update_publisher_report(SenderInfo {
                ssrc: 7.into(),
                ntp_time: std::time::SystemTime::now(),
                rtp_time: ts,
                sender_packet_count: 1,
                sender_octet_count: 3,
            }, start);
        };
        assert_eq!(tick(&mut streams, 0), 0);
        add(&mut streams, 42, MediaKind::Audio);
        let mut opus = CodecConfig::empty();
        opus.enable_opus(true, false);
        for seq in 1..=2u64 {
            let stream = streams.stream_tx(&42.into()).unwrap();
            let write = RtpWrite::new(111.into(), seq.into(), 1000, start, vec![0xf8, 0xff, 0xfe]);
            stream.write_rtp(if seq == 1 { write.startup_silence() } else { write });
            stream.send_queue.handle_timeout(start);
            stream.poll_packet(start, &ExtensionMap::standard(), None, opus.params(), &mut vec![]).unwrap();
            assert_eq!(stream.rr_rtt.has_primary(), seq == 2);
            // Neither startup padding nor primary media without a reference
            // may cause a local-clock SR to escape on the subscriber tick.
            assert_eq!(tick(&mut streams, seq * 3), 0);
        }
        reference(streams.stream_tx(&42.into()).unwrap(), Frequency::FORTY_EIGHT_KHZ);
        assert_eq!(tick(&mut streams, 7), 0);
        assert_eq!(streams.regular_feedback_at(intervals, &[]), Some(start + period * 3));
        assert_eq!(tick(&mut streams, 9), 2);
        add(&mut streams, 43, MediaKind::Video);
        let video = streams.stream_tx(&43.into()).unwrap();
        video.rr_rtt.primary(1);
        reference(video, Frequency::NINETY_KHZ);
        streams.start_subscriber_reports(start + Duration::from_secs(10));
        assert_eq!(tick(&mut streams, 10), 0);
        assert_eq!(tick(&mut streams, 12), 4);
        streams.stream_tx(&42.into()).unwrap().retire_subscription();
        assert_eq!(tick(&mut streams, 20), 2);
        assert_eq!(tick(&mut streams, 21), 0);
        assert_eq!(tick(&mut streams, 23), 2);
    }

    #[test]
    fn sender_report_uses_supplied_intervals() {
        let mut stream = StreamTx::new(42.into(), None, MidRid(Mid::from("0"), None), false, 1200);
        let now = Instant::now();
        stream.kind = Some(MediaKind::Audio);
        stream.last_sender_report = now;

        assert_eq!(
            stream.sender_report_at(RtcpReportIntervals {
                audio: Duration::from_millis(750),
                video: Duration::from_millis(500),
            }),
            now + Duration::from_millis(750)
        );
    }

    #[test]
    fn rtx_budget_refill_preserves_nonfinite_results_and_counter_wrap() {
        for (ratio, expected) in [
            (f64::NAN, [false, false, false]),
            (f64::INFINITY, [true, false, false]),
            (0.5, [true, true, true]),
        ] {
            let mut budget = RtxBudget::new(ratio, 0).unwrap();
            budget.on_media_sent(200);
            let first = budget.allow();
            budget.spend(100);
            let second = budget.allow();
            budget.on_media_sent(800);
            assert_eq!([first, second, budget.allow()], expected);
        }

        let mut budget = RtxBudget::new(0.5, 0).unwrap();
        budget.media_bytes = u64::MAX - 10;
        assert!(budget.allow());
        budget.spend(1508);
        budget.on_media_sent(20);
        assert!(budget.allow());
        assert_eq!(budget.tokens, 2.0);
    }

    /// Mirrors upstream `TestRTXBudget` (`pkg/sfu/rtxbudget_test.go`) on the ported bucket.
    #[test]
    fn rtx_budget_is_a_ratio_refilled_token_bucket_with_a_one_packet_floor() {
        // "no cap without a ratio": a non-positive ratio leaves the sender unbudgeted.
        assert!(RtxBudget::new(0.0, 100).is_none());
        assert!(RtxBudget::new(-1.0, 100).is_none());

        // "starts with the burst"
        let mut b = RtxBudget::new(0.3, 3000).unwrap();
        assert!(b.allow());
        b.spend(2999);
        assert!(b.allow());
        b.spend(1);
        assert!(!b.allow());

        // "burst holds at least one full packet"
        let mut b = RtxBudget::new(0.3, 0).unwrap();
        b.spend(MIN_RTX_BURST_BYTES - 1);
        assert!(b.allow());

        // "an overdraw is paid back from media sent at the ratio"
        let mut b = RtxBudget::new(0.5, 2000).unwrap();
        b.spend(2900);
        assert!(!b.allow());
        b.on_media_sent(1800);
        assert!(!b.allow());
        b.on_media_sent(2);
        assert!(b.allow());

        // "refill stops at the burst"
        let mut b = RtxBudget::new(0.5, 2000).unwrap();
        b.on_media_sent(1_000_000);
        assert!(b.allow());
        b.spend(2000);
        assert!(!b.allow());
    }

    /// A sender with three cached, nackable 1000-byte packets and a resend queued for each.
    fn nacked_stream(now: Instant, kind: Option<MediaKind>) -> StreamTx {
        let mut stream = StreamTx::new(
            42.into(),
            Some(44.into()),
            MidRid(Mid::from("vid"), None),
            false,
            1200,
        );
        stream.kind = kind;
        // Keep the ratio-based downsample out of the way; this is about the byte budget.
        stream.rtx_ratio_cap = None;
        for seq in 7u64..10 {
            stream.write_rtp(
                RtpWrite::new(96.into(), seq.into(), 90_000, now, vec![0x10u8; 1000])
                    .nackable(true),
            );
        }
        stream.send_queue.handle_timeout(now);
        while let Some(pkt) = stream.send_queue.pop(now) {
            stream.rtx_cache.cache_sent_packet(pkt, now);
        }
        for seq in 7u64..10 {
            stream.resends.push_back(Resend {
                seq_no: seq.into(),
                queued_at: now,
                repeated: false,
                payload_size: 1000,
            });
        }
        stream
    }

    /// Polls one packet and returns the sequence number it repairs, i.e. the RTX original
    /// sequence written ahead of the payload (`streams/send.rs` `write_original_sequence_number`).
    fn next_repair(
        stream: &mut StreamTx,
        now: Instant,
        exts: &ExtensionMap,
        params: &[PayloadParams],
        twcc: &mut u64,
        buf: &mut Vec<u8>,
    ) -> Option<u16> {
        buf.clear();
        let receipt = stream.poll_packet(now, exts, Some(twcc), params, buf)?;
        assert!(receipt.is_retransmission, "only resends are queued");
        let head = receipt.header.header_len;
        assert!(buf.len() > head + 2, "an RTX packet is a header plus the OSN");
        Some(u16::from_be_bytes([buf[head], buf[head + 1]]))
    }

    #[test]
    fn rtx_budget_excludes_bundle_binding_but_charges_timing_and_osn() {
        let now = Instant::now();
        let codecs = CodecConfig::new_with_defaults();
        for (mid_id, timing) in [(4, false), (4, true), (16, true)] {
            let mut exts = ExtensionMap::empty();
            exts.set(mid_id, Extension::RtpMid);
            if timing {
                exts.set(3, Extension::TransportSequenceNumber);
            }
            let mut stream = nacked_stream(now, None);
            // 12 RTP + 8 padded TWCC block + 2 OSN + 1000 payload.
            // One remaining byte permits the final packet of the batch.
            let cost = if timing { 1022 } else { 1014 };
            stream.set_rtx_budget(0.5, 2 * cost + 1);
            let mut buf = vec![];
            let mut twcc = 0;
            for seq in [9, 8, 7] {
                assert_eq!(
                    next_repair(&mut stream, now, &exts, codecs.params(), &mut twcc, &mut buf),
                    Some(seq)
                );
                let header = RtpHeader::parse(&buf, &exts).unwrap();
                assert_eq!(header.ext_vals.mid, Some(Mid::from("vid")));
                assert_eq!(header.ext_vals.transport_cc.is_some(), timing);
            }
            assert_eq!(stream.rtx_budget.unwrap().tokens, 1.0 - cost as f64);
        }
    }

    /// Go serves a budgeted batch newest first and stops at the packet the bucket cannot pay
    /// for, leaving the rest for the next NACK (`pkg/sfu/downtrack.go:2559-2603`).
    #[test]
    fn an_exhausted_rtx_budget_caps_the_newest_first_batch() {
        let now = Instant::now();
        let exts = ExtensionMap::standard();
        let codecs = CodecConfig::new_with_defaults();
        let mut buf = vec![];
        let mut twcc = 0;
        let params = codecs.params();

        // Without a budget the queue keeps its arrival order and nothing is capped.
        let mut plain = nacked_stream(now, None);
        let mut repaired = Vec::new();
        while let Some(seq) = next_repair(&mut plain, now, &exts, params, &mut twcc, &mut buf) {
            repaired.push(seq);
        }
        assert_eq!(repaired, vec![7, 8, 9]);
        assert_eq!(plain.rtx_capped(), [0, 0]);

        let mut invalid = nacked_stream(now, None);
        invalid.set_rtx_budget(f64::NAN, 64000);
        assert_eq!(
            next_repair(&mut invalid, now, &exts, params, &mut twcc, &mut buf),
            None
        );
        assert_eq!(invalid.rtx_capped(), [0, 3]);

        // 1000-byte repairs against the one-packet burst floor: the third is already over budget.
        let mut capped = nacked_stream(now, None);
        assert!(!capped.rtx_budget_enabled());
        capped.set_rtx_budget(0.5, 0);
        assert!(capped.rtx_budget_enabled());
        assert_eq!(
            next_repair(&mut capped, now, &exts, params, &mut twcc, &mut buf),
            Some(9),
            "a budgeted batch starts at the newest NACKed packet"
        );
        assert_eq!(
            next_repair(&mut capped, now, &exts, params, &mut twcc, &mut buf),
            Some(8)
        );
        assert_eq!(
            next_repair(&mut capped, now, &exts, params, &mut twcc, &mut buf),
            None
        );
        assert_eq!(capped.rtx_capped(), [0, 1], "video owns the capped packet");
        assert!(
            capped.resends.is_empty(),
            "a capped batch is dropped, not left queued"
        );

        // The same refusal on an audio stream lands in the audio child of the counter.
        let mut audio = nacked_stream(now, Some(MediaKind::Audio));
        audio.set_rtx_budget(0.5, 0);
        assert_eq!(
            next_repair(&mut audio, now, &exts, params, &mut twcc, &mut buf),
            Some(9)
        );
        assert_eq!(
            next_repair(&mut audio, now, &exts, params, &mut twcc, &mut buf),
            Some(8)
        );
        assert_eq!(
            next_repair(&mut audio, now, &exts, params, &mut twcc, &mut buf),
            None
        );
        assert_eq!(audio.rtx_capped(), [1, 0]);
    }

    #[test]
    fn decoder_flush_is_primary_but_does_not_refill_the_rtx_budget() {
        let now = Instant::now();
        let mut stream = nacked_stream(now, Some(MediaKind::Video));
        stream.resends.clear();
        stream.set_rtx_budget(0.5, 1500);
        stream.rtx_budget.as_mut().unwrap().spend(1500);
        stream.write_rtp(
            RtpWrite::new(96.into(), 11.into(), 93_000, now, vec![0x10; 20])
                .nackable(false)
                .decoder_flush(),
        );
        stream.send_queue.handle_timeout(now);
        let mut buf = Vec::new();
        let receipt = stream
            .poll_packet(
                now,
                &ExtensionMap::standard(),
                None,
                CodecConfig::new_with_defaults().params(),
                &mut buf,
            )
            .unwrap();
        assert!(!receipt.is_padding);
        assert_eq!(receipt.payload_size, 20);
        assert_ne!(stream.debug_primary_packets(), (None, None));
        assert!(stream.rtx_cache.get_cached_packet_by_seq_no(11.into()).is_none());
        assert!(!stream.rtx_budget.as_mut().unwrap().allow());
    }

    #[test]
    fn sender_report_excludes_padding_before_first_primary_across_wrap() {
        let now = Instant::now();
        let mut codecs = CodecConfig::empty();
        codecs.enable_opus(true, false);
        let mut stream = StreamTx::new(42.into(), None, MidRid("aud".into(), None), false, 1200);
        stream.kind = Some(MediaKind::Audio);
        let mut buf = Vec::new();
        for (seq, padding, packets, octets) in [
            (65534u64, true, 0, 0),
            (65536, false, 1, 15),
            (65535, true, 1, 15),
            (65538, false, 2, 30),
            (65537, true, 3, 43),
        ] {
            let write = if padding {
                RtpWrite::padding_only(111.into(), seq.into(), 1000, now)
            } else {
                RtpWrite::new(111.into(), seq.into(), 1000, now, vec![0xf8, 0xff, 0xfe])
            };
            stream.write_rtp(write);
            stream.send_queue.handle_timeout(now);
            let receipt = stream
                .poll_packet(now, &ExtensionMap::empty(), None, codecs.params(), &mut buf)
                .unwrap();
            assert_eq!(*receipt.seq_no, seq);
            assert_eq!(
                (stream.sr_packets, stream.sr_octets),
                (packets, octets),
                "seq={seq}"
            );
        }
    }

    #[test]
    fn dropped_slot_padding_does_not_reopen_an_exhausted_rtx_budget() {
        let now = Instant::now();
        let mut stream = nacked_stream(now, Some(MediaKind::Video));
        stream.resends.clear();
        stream.set_rtx_budget(0.5, 1500);
        stream.rtx_budget.as_mut().unwrap().spend(1500);
        stream.write_rtp(RtpWrite::padding_only(96.into(), 11.into(), 93_000, now));
        stream.send_queue.handle_timeout(now);
        let mut buf = Vec::new();
        let receipt = stream
            .poll_packet(
                now,
                &ExtensionMap::standard(),
                None,
                CodecConfig::new_with_defaults().params(),
                &mut buf,
            )
            .unwrap();
        assert!(receipt.is_padding);
        assert_eq!(receipt.payload_size, 1);
        assert_eq!(stream.debug_primary_packets(), (None, None));
        assert!(stream.rtx_cache.get_cached_packet_by_seq_no(11.into()).is_none());
        assert!(!stream.rtx_budget.as_mut().unwrap().allow());
    }

    /// Only the primary media a sender produces refills the bucket, and only the retransmission
    /// it writes drains it. Padding is neither (`pkg/sfu/downtrack.go:1227`, `:2596`).
    #[test]
    fn subscription_rebind_discards_unpolled_track_feedback() {
        let now = Instant::now();
        let mut stream = StreamTx::new(
            42.into(), Some(44.into()), MidRid(Mid::from("vid"), None), false, 1200,
        );
        let enqueue = |stream: &mut StreamTx| {
            stream.handle_rtcp(now, RtcpFb::Pli(42.into()));
            stream.handle_rtcp(now, RtcpFb::Remb(crate::rtp_::Remb {
                sender_ssrc: 99.into(),
                ssrc: 0.into(),
                bitrate: 500_000.0,
                ssrcs: vec![42],
            }));
        };
        enqueue(&mut stream);
        stream.retire_subscription();
        assert!(stream.poll_keyframe_request().is_none());
        assert!(stream.poll_remb_request().is_none());

        // Late feedback can still reach the retained SSRC before the next bind.
        enqueue(&mut stream);
        stream.reset_receiver_report_source();
        assert!(stream.poll_keyframe_request().is_none());
        assert!(stream.poll_remb_request().is_none());

        enqueue(&mut stream);
        assert!(matches!(stream.poll_keyframe_request(), Some(KeyframeRequestKind::Pli)));
        assert_eq!(stream.poll_remb_request(), Some(Bitrate::from(500_000.0)));
    }

    #[test]
    fn receiver_report_rebind_starts_with_no_media_on_reused_sender() {
        let now = Instant::now();
        let mut stream = StreamTx::new(
            42.into(), Some(44.into()), MidRid(Mid::from("vid"), None), true, 1200,
        );
        stream.kind = Some(MediaKind::Video);
        stream.write_rtp(RtpWrite::new(
            96.into(), 7u64.into(), 90_000, now, vec![0x10u8; 100],
        ));
        stream.send_queue.handle_timeout(now);
        let codecs = CodecConfig::new_with_defaults();
        stream.poll_packet(now, &ExtensionMap::empty(), None, codecs.params(), &mut Vec::new())
            .unwrap();
        let report = |max_seq| RtcpFb::ReceptionReport(crate::rtp_::ReceptionReport {
            ssrc: 42.into(),
            fraction_lost: 64,
            packets_lost: 1,
            max_seq,
            jitter: 90,
            last_sr_time: 0,
            last_sr_delay: 0,
        });
        stream.handle_rtcp(now, report(6));
        stream.handle_rtcp(now, report(7));
        let mut before = StatsSnapshot::new(now);
        stream.visit_stats(&mut before, now);
        let old = before.egress.values().next().unwrap();
        assert!(old.primary_packets > 0);
        assert!(old.remote.is_some());
        assert!(old.loss.is_some());
        let id = stream.reset_receiver_report_source();
        let mut after = StatsSnapshot::new(now);
        stream.visit_stats(&mut after, now);
        let new = after.egress.values().next().unwrap();
        assert_ne!(old.report_source_id, id);
        assert_eq!(new.report_source_id, id);
        assert_eq!(new.primary_packets, 0);
        assert_eq!(new.packets, old.packets);
        assert_eq!(new.quality_report, None);
        assert!(new.remote.is_none());
        assert_eq!(new.last_receiver_report, None);
        assert!(!stream.has_receiver_report(false));

        stream.handle_rtcp(now, report(8));
        let mut fresh = StatsSnapshot::new(now);
        stream.visit_stats(&mut fresh, now);
        let fresh = fresh.egress.values().next().unwrap();
        assert!(fresh.remote.is_some());
        assert_eq!(fresh.loss, None, "first report must start a new loss window");
    }

    #[test]
    fn quality_only_credits_repairs_covered_by_the_rtx_report() {
        let now = Instant::now();
        let mut stream = nacked_stream(now, Some(MediaKind::Video));
        let report = |ssrc: u32, max_seq, packets_lost| crate::rtp_::ReceptionReport {
            ssrc: ssrc.into(),
            fraction_lost: 0,
            packets_lost,
            max_seq,
            jitter: 0,
            last_sr_time: 0,
            last_sr_delay: 0,
        };
        stream.observe_receiver_report_rtt(now, report(42, 100, 0));
        let exts = ExtensionMap::empty();
        let codecs = CodecConfig::new_with_defaults();
        let mut buf = Vec::new();
        let mut sent = Vec::new();
        stream.resends[1].repeated = true;
        for _ in 0..3 {
            let packet = stream
                .poll_packet(now, &exts, None, codecs.params(), &mut buf)
                .unwrap();
            assert_eq!(*packet.header.ssrc, 44);
            sent.push(*packet.seq_no as u32);
        }
        stream.observe_repair_report(report(44, sent[1], 0));
        stream.observe_receiver_report_rtt(now, report(42, 200, 5));
        let mut snapshot = StatsSnapshot::new(now);
        stream.visit_stats(&mut snapshot, now);
        // The second repair is repeated and the third is still unreported.
        let stats = snapshot.egress.values().next().unwrap();
        assert_eq!(stats.repaired_loss, Some(0.04));
        assert_eq!(stats.loss, None);
    }

    #[test]
    fn receiver_reports_bind_primary_and_rtx_mids_independently() {
        let now = Instant::now();
        let mut stream = nacked_stream(now, Some(MediaKind::Video));
        let mut exts = ExtensionMap::empty();
        exts.set(1, Extension::RtpMid);
        let codecs = CodecConfig::new_with_defaults();
        let report = |ssrc: u32| RtcpFb::ReceptionReport(crate::rtp_::ReceptionReport {
            ssrc: ssrc.into(),
            fraction_lost: 0,
            packets_lost: 0,
            max_seq: 9,
            jitter: 0,
            last_sr_time: 0,
            last_sr_delay: 0,
        });
        let mut buf = Vec::new();
        stream.handle_rtcp(now, report(44));
        assert!(!stream.remote_acked_ssrc);
        assert!(!stream.has_receiver_report(false));
        let repair = stream
            .poll_packet(now, &exts, None, codecs.params(), &mut buf)
            .unwrap();
        assert_eq!(*repair.header.ssrc, 44);
        assert_eq!(repair.header.ext_vals.mid, None);
        stream.handle_rtcp(now, report(42));
        assert!(stream.remote_acked_ssrc);
        stream.reset_ssrc(52.into(), Some(54.into()));
        assert!(!stream.remote_acked_ssrc && !stream.remote_acked_rtx_ssrc);
    }

    #[test]
    fn probe_replay_requires_a_representable_six_position_window() {
        let now = Instant::now();
        let codecs = CodecConfig::new_with_defaults();
        let mut stream = StreamTx::new(
            42.into(), Some(44.into()), MidRid(Mid::from("vid"), None), false, 1200,
        );
        for seq in [4u64, 5, 10, 65535, 65537] {
            stream.write_rtp(
                RtpWrite::new(96.into(), seq.into(), 90000, now, vec![0x10; 100])
                    .nackable(true),
            );
            stream.send_queue.handle_timeout(now);
            stream.poll_packet(now, &ExtensionMap::empty(), None, codecs.params(), &mut vec![])
                .unwrap();
            assert!(stream.can_replay_probe(seq));
            let selected = stream.recent_probe_sequences();
            match seq {
                4 => assert!(selected.is_empty()),
                5 => assert_eq!(selected, [4, 5]),
                10 => assert_eq!(selected, [5, 10]),
                65535 => assert_eq!(selected, [65535]),
                _ => assert_eq!(selected, [65535, 65537]),
            }
        }
    }

    #[test]
    fn queued_video_keeps_playout_delay_across_feedback_and_subscription_reuse() {
        let now = Instant::now();
        let mut exts = ExtensionMap::empty();
        exts.set(2, Extension::PlayoutDelay);
        let codecs = CodecConfig::new_with_defaults();
        let mut stream = StreamTx::new(
            42.into(), None, MidRid(Mid::from("vid"), None), false, 1200,
        );
        let queue = |stream: &mut StreamTx, seq: u64, min: u64| {
            stream.write_rtp(
                RtpWrite::new(96.into(), seq.into(), 90000, now, vec![0x10; 100])
                    .ext_vals(ExtensionValues {
                        play_delay_min: Some(MediaTime::from_millis(min)),
                        play_delay_max: Some(MediaTime::from_millis(500)),
                        ..Default::default()
                    }),
            );
            stream.send_queue.handle_timeout(now);
        };
        let send = |stream: &mut StreamTx| {
            let mut buf = vec![];
            stream.poll_packet(now, &exts, None, codecs.params(), &mut buf).unwrap();
            RtpHeader::parse(&buf, &exts).unwrap().ext_vals.play_delay_min
        };
        stream.set_adaptive_playout((100, 500), false);
        stream.playout_negotiated = false;
        queue(&mut stream, 0, 100);
        assert_eq!(send(&mut stream), None);
        stream.playout.as_mut().unwrap().report(0, 900, now);
        stream.playout_negotiated = true;
        queue(&mut stream, 1, 100);
        stream.playout.as_mut().unwrap().timestamp_queue(now);
        assert_eq!(send(&mut stream), Some(MediaTime::from_millis(100)));
        queue(&mut stream, 2, 100);
        stream.playout.as_mut().unwrap().report(1, 1800, now + Duration::from_secs(1));
        assert_eq!(send(&mut stream), Some(MediaTime::from_millis(100)));
        queue(&mut stream, 3, 100);
        assert_eq!(send(&mut stream), Some(MediaTime::from_millis(180)));

        stream.set_adaptive_playout((100, 500), false);
        queue(&mut stream, 4, 100);
        assert_eq!(send(&mut stream), Some(MediaTime::from_millis(100)));
        queue(&mut stream, 5, 100);
        stream.playout.as_mut().unwrap().report(4, 900, now);
        // Acknowledging packet 4 stops future writes, not the queued packet 5.
        assert_eq!(send(&mut stream), Some(MediaTime::from_millis(100)));
        queue(&mut stream, 6, 100);
        assert_eq!(send(&mut stream), None);

        stream.set_adaptive_playout((100, 500), false);
        // An early jitter sample raised the old minimum before enqueue.
        stream.playout.as_mut().unwrap().report(6, 1800, now);
        queue(&mut stream, 7, 100);
        stream.retire_subscription();
        stream.set_adaptive_playout((200, 500), false);
        queue(&mut stream, 8, 200);
        assert_eq!(send(&mut stream), Some(MediaTime::from_millis(180)));
        stream.playout.as_mut().unwrap().report(7, 1800, now);
        assert_eq!(send(&mut stream), Some(MediaTime::from_millis(200)));
        stream.playout.as_mut().unwrap().report(8, 1800, now);
        queue(&mut stream, 9, 200);
        assert_eq!(send(&mut stream), None);
    }

    #[test]
    fn repairs_omit_cached_playout_delay_on_primary_rtx_and_probe() {
        for retire in [false, true] {
            check_repair_playout(retire);
        }
    }

    fn check_repair_playout(retire: bool) {
        let now = Instant::now();
        let mut exts = ExtensionMap::empty();
        exts.set(2, Extension::PlayoutDelay);
        exts.set(3, Extension::AbsoluteCaptureTime);
        exts.set(4, Extension::RtpMid);
        exts.set(5, Extension::RepairedRtpStreamId);
        let capture = crate::rtp_::AbsCaptureTime {
            capture_time: std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000),
            clock_offset: Some(-17),
        };
        let codecs = CodecConfig::new_with_defaults();
        let mut stream = StreamTx::new(
            42.into(),
            Some(44.into()),
            MidRid(Mid::from("vid"), Some(Rid::from("h"))),
            false,
            1200,
        );
        stream.rtx_ratio_cap = None;
        stream.set_adaptive_playout((100, 500), false);
        stream.write_rtp(
            RtpWrite::new(96.into(), 7.into(), 90000, now, vec![0x10; 100])
                .nackable(true)
                .ext_vals(ExtensionValues {
                    abs_capture_time: Some(capture),
                    play_delay_min: Some(MediaTime::from_millis(100)),
                    play_delay_max: Some(MediaTime::from_millis(500)),
                    ..Default::default()
                }),
        );
        stream.send_queue.handle_timeout(now);
        let mut buf = vec![];
        stream
            .poll_packet(now, &exts, None, codecs.params(), &mut buf)
            .unwrap();
        assert!(
            RtpHeader::parse(&buf, &exts)
                .unwrap()
                .ext_vals
                .play_delay_min
                .is_some()
        );
        if retire {
            // The RTCP binding can retire while its cached media still exists.
            stream.reset_receiver_report_source();
        }
        let rtx = [Pt::from(96)];
        for (probe, pts) in [(false, &[][..]), (false, &rtx[..]), (true, &rtx[..])] {
            if !probe {
                stream.handle_nack([NackEntry { pid: 7, blp: 0 }].into_iter(), now);
            }
            buf.clear();
            let receipt = stream
                .poll_packet_inner(
                    now,
                    &exts,
                    None,
                    codecs.params(),
                    &mut buf,
                    None,
                    probe.then_some(7.into()),
                    Some(pts),
                )
                .unwrap();
            assert!(receipt.is_retransmission);
            let header = RtpHeader::parse(&buf, &exts).unwrap();
            assert_eq!(*header.ssrc, if pts.is_empty() { 42 } else { 44 });
            if probe {
                assert_eq!(header.ext_vals.mid, None);
                assert_eq!(header.ext_vals.rid_repair, None);
            } else if !pts.is_empty() {
                assert_eq!(header.ext_vals.mid, Some(Mid::from("vid")));
                assert_eq!(header.ext_vals.rid_repair, Some(Rid::from("h")));
            }
            assert_eq!(header.ext_vals.abs_capture_time, Some(capture));
            assert_eq!(header.ext_vals.play_delay_min, None);
            assert_eq!(header.ext_vals.play_delay_max, None);
        }
    }

    #[test]
    fn primary_media_refills_and_retransmissions_drain_the_rtx_budget() {
        let now = Instant::now();
        let exts = ExtensionMap::standard();
        let codecs = CodecConfig::new_with_defaults();
        let mut buf = vec![];
        let mut twcc = 0;
        let mut stream = StreamTx::new(
            42.into(),
            Some(44.into()),
            MidRid(Mid::from("vid"), None),
            false,
            1200,
        );
        stream.rtx_ratio_cap = None;
        stream.set_rtx_budget(0.5, 1_000_000);
        stream.write_rtp(
            RtpWrite::new(96.into(), 7.into(), 90_000, now, vec![0x10u8; 1000]).nackable(true),
        );
        stream.send_queue.handle_timeout(now);

        let packet = stream
            .poll_packet(now, &exts, Some(&mut twcc), codecs.params(), &mut buf)
            .expect("primary media is sendable");
        assert!(!packet.is_retransmission && !packet.is_padding);
        assert!(
            stream
                .rtx_cache
                .get_cached_packet_by_seq_no(7.into())
                .is_some(),
            "polling a nackable packet caches it for retransmission"
        );
        stream.resends.push_back(Resend {
            seq_no: 7.into(),
            queued_at: now,
            repeated: false,
            payload_size: 1000,
        });

        let after_media = {
            let budget = stream.rtx_budget.as_ref().unwrap();
            (budget.media_bytes, budget.tokens)
        };
        assert!(
            after_media.0 >= 1000,
            "the primary send must feed the bucket, saw {}",
            after_media.0
        );

        let repair = next_repair(&mut stream, now, &exts, codecs.params(), &mut twcc, &mut buf);
        assert_eq!(repair, Some(7));
        let budget = stream.rtx_budget.as_ref().unwrap();
        assert_eq!(
            budget.media_bytes,
            after_media.0,
            "a retransmission is not media"
        );
        assert!(
            budget.tokens < after_media.1 - 1000.0,
            "the retransmission drained the bucket by its packet size, saw {}",
            budget.tokens
        );
        assert_eq!(stream.rtx_capped(), [0, 0]);
    }
}
