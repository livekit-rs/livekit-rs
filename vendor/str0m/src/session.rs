use std::collections::{HashMap, VecDeque};
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::Event;
use crate::bwe::BweKind;
use crate::bwe_::Bwe;
use crate::config::KeyingMaterial;
use crate::config_mod::RtcpReportIntervals;
use crate::crypto::CryptoProvider;
use crate::crypto::dtls::SrtpProfile;
use crate::format::CodecConfig;
use crate::format::PayloadParams;
use crate::format::Vp9PacketizerMode;
use crate::io::DatagramSend;
use crate::media::AppSpecificFeedback;
use crate::media::Media;
use crate::media::{KeyframeRequestKind, MID_PROBE};
use crate::media::{MediaAdded, MediaChanged};
use crate::pacer::PacerControl;
use crate::pacer::{Pacer, PacerImpl};
use crate::packet::{RedBlock, RedDecoder, red_same_pt_blocks};
use crate::rtp::{Extension, RawPacket};
use crate::rtp_::Direction;
use crate::rtp_::ExtensionValues;
use crate::rtp_::MediaTime;
use crate::rtp_::MidRid;
use crate::rtp_::Pli;
use crate::rtp_::Pt;
use crate::rtp_::SRTCP_OVERHEAD;
use crate::rtp_::SeqNo;
use crate::rtp_::{Bitrate, ExtensionMap, Goodbye, Mid, ReportList, Rtcp, RtcpFb};
use crate::rtp_::{Dlrr, DlrrItem, ExtendedReport, ReportBlock};
use crate::rtp_::{RtpHeader, SessionId, TwccPacketId, extend_u16};
use crate::rtp_::{SrtpContext, Ssrc};
use crate::rtp_::{TwccRecvRegister, TwccSendRegister};
use crate::stats::StatsSnapshot;
use crate::streams::{RtpPacket, StreamTimeoutConfig, Streams};
use crate::util::{Soonest, SystemTimeExt, already_happened, not_happening};
use crate::{Reason, net};
use crate::{RtcConfig, RtcError};

/// Minimum time we delay between sending nacks. This should be
/// set high enough to not cause additional problems in very bad
/// network conditions.
const NACK_MIN_INTERVAL: Duration = Duration::from_millis(33);

/// Delay between reports of TWCC. This is deliberately very low.
const TWCC_INTERVAL: Duration = Duration::from_millis(50);

struct LiveKitPublisherTwcc {
    sender_ssrc: Ssrc,
    last_report: Option<Instant>,
    packets_held: usize,
}

impl LiveKitPublisherTwcc {
    fn record(
        &mut self,
        register: &mut TwccRecvRegister,
        header: &RtpHeader,
        sequence: u16,
        now: Instant,
        max_report_bytes: usize,
        feedback: &mut VecDeque<Rtcp>,
    ) {
        self.packets_held += usize::from(register.record_publisher_receipt(sequence, now));
        let should_report = self.packets_held > 20
            && (self.packets_held > 100
                || self.last_report.is_none_or(|last| {
                    let elapsed = now.saturating_duration_since(last);
                    elapsed >= Duration::from_millis(100)
                        || (header.marker && elapsed >= Duration::from_millis(50))
                }));
        if !should_report {
            return;
        }

        self.last_report = Some(now);
        self.packets_held = 0;
        while let Some(mut report) = register.build_publisher_report(max_report_bytes) {
            report.sender_ssrc = self.sender_ssrc;
            report.ssrc = header.ssrc;
            trace!("Created publisher feedback TWCC: {:?}", report);
            register.observe_built(&report, now);
            feedback.push_back(Rtcp::Twcc(report));
        }
    }
}

/// Maximum number of pending RRTR entries before oldest are dropped.
const MAX_PENDING_RRTRS: usize = 300;
/// Bound of the reception-report counter queue an engine that never drains it cannot grow.
const MAX_RECEIVER_REPORT_COUNTERS: usize = 300;

/// Maximum number of DLRR items to include in a single ExtendedReport.
const MAX_DLRR_PER_REPORT: usize = 50;

#[derive(Default)]
struct ReceiverExtensions {
    audio_capture: bool,
    video_capture: bool,
    audio_level: bool,
}

impl ReceiverExtensions {
    fn filter(&self, header: &mut RtpHeader, audio: bool) {
        // BufferBase only samples RFC 6464 from a bound audio receiver.
        if !audio || !self.audio_level {
            header.ext_vals.audio_level = None;
            header.ext_vals.voice_activity = None;
        }
        let negotiated = if audio { self.audio_capture } else { self.video_capture };
        if !negotiated {
            header.ext_vals.abs_capture_time = None;
            header.ext_vals.abs_capture_ntp = None;
        }
    }
}

pub(crate) struct Session {
    id: SessionId,

    // These fields are pub to allow session_sdp.rs modify them.
    // Notice the fields are maybe not in m-line index order since the app
    // might be spliced in somewhere.
    pub medias: Vec<Media>,

    // The actual RTP encoded streams.
    pub streams: Streams,

    /// The app m-line. Spliced into medias above.
    app: Option<(Mid, usize)>,

    reordering_size_audio: usize,
    reordering_size_video: usize,
    reordering_timeout_audio: Option<Duration>,
    resume_opus_after_outage: bool,
    pub(crate) livekit_red_recovery: bool,
    reordering_timeout_video: Option<Duration>,
    intervals: RtcpReportIntervals,
    pub send_buffer_audio: usize,
    pub send_buffer_video: usize,

    /// Extension mappings are _per BUNDLE_, but we can only have one a=group BUNDLE
    /// in WebRTC (one ice connection), so they are effectively per session.
    pub exts: ExtensionMap,

    // Configuration of how we are sending/receiving media.
    pub codec_config: CodecConfig,
    /// See [`crate::RtcConfig::set_answer_in_offer_order`].
    pub(crate) answer_in_offer_order: bool,

    // Payload params for SSRC 0 BWE probes.
    // Lazy init when we see the PT.
    probe_payload_params: Option<PayloadParams>,
    probe_codec_twcc: Option<bool>,
    receiver_extensions: Option<ReceiverExtensions>,

    pub(crate) receiver_report_rtt_enabled: bool,
    pub(crate) downtrack_dlrr: bool,
    pub(crate) require_fir_media_ssrc: bool,
    pub(crate) pion_nack_framing: bool,
    pub(crate) receiver_report_loss: VecDeque<crate::ReceiverReportLoss>,
    pub(crate) receiver_report_rtt: VecDeque<crate::ReceiverReportRtt>,
    /// Reception report counters of senders the engine declared a repair flow for, collected
    /// independently of the RTT telemetry gates because adaptive protection reads them.
    pub(crate) receiver_report_counters: VecDeque<(u64, crate::ReceiverReportCounters)>,
    pub(crate) rtp_stream_restart_detection: bool,
    pub(crate) forwarding_timing_enabled: bool,
    /// Declared LiveKit upstream FlexFEC-03 flows and the authenticated packets that feed them.
    pub(crate) fec: crate::fec_repair::FecIngress,
    /// Declared LiveKit downstream FlexFEC-03 flows, the outbound media offered to the engine and
    /// the repair packets waiting to be written.
    pub(crate) fec_egress: crate::fec_egress::FecEgress,
    pending_media_write: Option<(Instant, usize, MidRid)>,
    srtp_rx: Option<SrtpContext>,
    srtp_tx: Option<SrtpContext>,
    last_nack: Instant,
    last_twcc: Instant,
    livekit_publisher_twcc: Option<LiveKitPublisherTwcc>,
    twcc: u64,
    twcc_rx_register: TwccRecvRegister,
    twcc_tx_register: TwccSendRegister,
    max_rx_seq_lookup: HashMap<Ssrc, SeqNo>,

    bwe: Option<Bwe>,
    bwe_last_event: Option<(Bitrate, bool)>,

    enable_twcc_feedback: bool,
    send_transport_cc: bool,
    pub(crate) interceptor_twcc: bool,
    pub(crate) send_abs_time: bool,
    pub(crate) twcc_send_clock: Option<fn() -> Instant>,
    pub(crate) abs_send_time_clock: Option<fn() -> Instant>,
    rtp_output_started: bool,
    remote_feedback_enabled: bool,
    pub(crate) last_bwe_output: Option<Instant>,
    pub(crate) last_abs_send_time: Option<Instant>,
    send_side_observer: Option<crate::send_side_feedback::SendSideObserver>,
    rtcp_admission: Option<fn(&[u8]) -> bool>,
    pub(crate) rtcp_packet_admission: Option<fn(&[u8]) -> bool>,
    pending_receiver_estimates: VecDeque<(Bitrate, Vec<u32>, u64)>,
    receiver_estimate_drops: u64,
    remote_padding: crate::remote_padding::PaddingExecutor,

    /// A pacer for sending RTP at specific rate.
    pacer: PacerImpl,
    pacer_control: PacerControl,

    // temporary buffer when getting the next (unencrypted) RTP packet from Media line.
    poll_packet_buf: Vec<u8>,

    // Next packet for RtpPacket event.
    pending_packet: Option<RtpPacket>,
    pub(crate) video_admission: Option<crate::rtp::VideoAdmissionFactory>,
    pub(crate) video_packet_events: bool,
    pub(crate) all_video_packet_events: bool,
    pending_media_packets: VecDeque<crate::media::MediaPacket>,

    // Total RTP payload bytes for media, including retransmissions.
    media_bytes_rx: u64,
    pub(crate) node_traffic: crate::MediaTraffic,
    media_bytes_tx: u64,

    pub ice_lite: bool,

    /// Whether we are running in RTP-mode.
    pub rtp_mode: bool,

    /// VP9 packetizer mode.
    vp9_packetizer_mode: Vp9PacketizerMode,

    feedback_tx: VecDeque<Rtcp>,
    feedback_rx: VecDeque<Rtcp>,
    rtp_closing: bool,

    /// Pending RRTRs from remote SSRCs in FIFO order, deduplicated by SSRC.
    /// A new RRTR for an already-pending SSRC updates its value in place.
    /// Capped at 300 entries; at most 50 are consumed per DLRR report.
    pending_rrtrs: VecDeque<(Ssrc, LastRrtr)>,

    raw_packets: Option<VecDeque<Box<RawPacket>>>,

    // Pending application-specific feedback (PSFB FMT=15) messages to emit as events.
    pending_app_feedback: Option<AppSpecificFeedback>,

    /// Target MTU (start) and warn threshold (end). Buffer sizing uses the
    /// target; oversized outgoing datagrams above the warn threshold log a warning.
    mtu: RangeInclusive<usize>,

    #[cfg(feature = "_internal_test_exports")]
    pending_probe: Option<crate::bwe_::ProbeClusterConfig>,
}

/// Last RRTR (Receiver Reference Time Report, RFC 3611 §4.4) received from a remote SSRC.
/// Stored at session level so we can respond with a DLRR regardless of which local stream
/// the remote is observing.
#[derive(Debug, Clone, Copy)]
struct LastRrtr {
    /// Middle 32 bits of the RRTR NTP timestamp (compact NTP / LRR).
    lrr: u32,
    /// When the RRTR arrived locally.
    received_at: Instant,
}

// Pion SRTCP frames the entire datagram before routing its members.
// Compact in place and defer all dispatch until the last boundary is valid.
fn retain_rtcp_packets(raw: &mut Vec<u8>, admit: fn(&[u8]) -> bool) -> Option<()> {
    let mut read = 0;
    let mut kept = 0;
    while read < raw.len() {
        let header = raw.get(read..read + 4)?;
        if header[0] >> 6 != 2 {
            return None;
        }
        let len = (usize::from(u16::from_be_bytes([header[2], header[3]])) + 1) * 4;
        let end = read.checked_add(len)?;
        if admit(raw.get(read..end)?) {
            if read != kept {
                raw.copy_within(read..end, kept);
            }
            kept += len;
        }
        read = end;
    }
    raw.truncate(kept);
    (kept != 0).then_some(())
}

// DownTrack echoes the middle 32 bits of the first RRTR verbatim. Going
// through SystemTime can round the NTP fraction down by one tick.
fn first_rrtr_stamp(mut blocks: &[u8]) -> Option<u32> {
    while blocks.len() >= 4 {
        let words = u16::from_be_bytes([blocks[2], blocks[3]]);
        let (block, rest) = blocks.split_at_checked(4 + usize::from(words) * 4)?;
        if block[0] == 4 {
            let ntp = block.get(4..12)?;
            let stamp = u32::from_be_bytes(ntp[2..6].try_into().ok()?);
            return (stamp != 0).then_some(stamp);
        }
        blocks = rest;
    }
    None
}

// Sample once per packet for the send history, probe meters and idle timer.
// Reuse AST when present so both extensions refer to the same transmission.
fn bwe_send_time(ext: &ExtensionValues, clock: Option<fn() -> Instant>, now: Instant) -> Instant {
    match (ext.abs_send_time, ext.transport_cc, clock) {
        (Some(at), _, _) => at,
        (_, Some(_), Some(read)) => read(),
        _ => now,
    }
}

// Go's RTP bucket reserves a uint16 length inside each 1500-byte slot.
const RTP_SLOT_BYTES: usize = 1500;
const MAX_BUFFERED_RTP_BYTES: usize = RTP_SLOT_BYTES - 2;

impl Session {
    pub fn new(config: &RtcConfig) -> Self {
        let mut id = SessionId::new();
        // Max 2^62 - 1: https://bugzilla.mozilla.org/show_bug.cgi?id=861895
        const MAX_ID: u64 = 2_u64.pow(62) - 1;
        while *id > MAX_ID {
            id = (*id >> 1).into();
        }
        let (pacer, bwe) = if let Some(config) = &config.bwe_config {
            let rate = config.initial_bitrate;
            let pacer = PacerImpl::leaky_bucket(rate * 2.0);
            let bwe = Bwe::new(rate);
            (pacer, Some(bwe))
        } else {
            (PacerImpl::null(), None)
        };

        let enable_stats = config.stats_interval.is_some();

        Session {
            id,
            medias: vec![],
            streams: Streams::new(enable_stats, *config.mtu.end(), config.pause_threshold),
            app: None,
            reordering_size_audio: config.reordering_size_audio,
            reordering_size_video: config.reordering_size_video,
            reordering_timeout_audio: config.reordering_timeout_audio,
            resume_opus_after_outage: config.resume_opus_after_outage,
            livekit_red_recovery: false,
            reordering_timeout_video: config.reordering_timeout_video,
            intervals: config.intervals,
            send_buffer_audio: config.send_buffer_audio,
            send_buffer_video: config.send_buffer_video,
            exts: config.exts.clone(),

            // Both sending and receiving starts from the configured codecs.
            // These can then be changed in the SDP OFFER/ANSWER dance.
            codec_config: config.codec_config.clone(),
            answer_in_offer_order: config.answer_in_offer_order,
            probe_payload_params: None,
            probe_codec_twcc: None,
            receiver_extensions: None,

            receiver_report_rtt_enabled: false,
            downtrack_dlrr: false,
            require_fir_media_ssrc: false,
            pion_nack_framing: false,
            receiver_report_loss: VecDeque::new(),
            receiver_report_rtt: VecDeque::new(),
            receiver_report_counters: VecDeque::new(),
            rtp_stream_restart_detection: false,
            forwarding_timing_enabled: false,
            fec: crate::fec_repair::FecIngress::default(),
            pending_media_write: None,
            fec_egress: crate::fec_egress::FecEgress::default(),
            srtp_rx: None,
            srtp_tx: None,
            last_nack: already_happened(),
            last_twcc: already_happened(),
            livekit_publisher_twcc: None,
            twcc: 0,
            twcc_rx_register: TwccRecvRegister::new(100),
            twcc_tx_register: TwccSendRegister::new(1000),
            max_rx_seq_lookup: HashMap::new(),
            bwe,
            bwe_last_event: None,
            enable_twcc_feedback: false,
            send_transport_cc: true,
            interceptor_twcc: false,
            send_abs_time: true,
            twcc_send_clock: None,
            abs_send_time_clock: None,
            rtp_output_started: false,
            remote_feedback_enabled: false,
            last_bwe_output: None,
            last_abs_send_time: None,
            send_side_observer: None,
            rtcp_admission: None,
            rtcp_packet_admission: None,
            pending_receiver_estimates: VecDeque::new(),
            receiver_estimate_drops: 0,
            remote_padding: Default::default(),
            pacer,
            pacer_control: PacerControl::new(),
            poll_packet_buf: vec![0; 2000],
            pending_packet: None,
            video_admission: None,
            video_packet_events: false,
            all_video_packet_events: false,
            pending_media_packets: VecDeque::new(),
            media_bytes_rx: 0,
            node_traffic: Default::default(),
            media_bytes_tx: 0,
            ice_lite: config.ice_lite,
            rtp_mode: config.rtp_mode,
            vp9_packetizer_mode: config.vp9_packetizer_mode,
            feedback_tx: VecDeque::new(),
            feedback_rx: VecDeque::new(),
            rtp_closing: false,
            pending_rrtrs: VecDeque::new(),
            raw_packets: if config.enable_raw_packets {
                Some(VecDeque::new())
            } else {
                None
            },
            pending_app_feedback: None,
            mtu: config.mtu.clone(),
            #[cfg(feature = "_internal_test_exports")]
            pending_probe: None,
        }
    }

    fn mtu(&self) -> usize {
        *self.mtu.start()
    }

    fn mtu_warn(&self) -> usize {
        *self.mtu.end()
    }

    pub(crate) fn set_send_transport_cc(&mut self, enabled: bool) {
        self.send_transport_cc = enabled;
    }

    /// Choose the stream that executes an outstanding padding request.
    ///
    /// A burst (probe) request is bound to the owner's m-line and carries
    /// LiveKit's `WritePaddingRTP(paddingOnMute = false)` gates: video only, and
    /// only for a source the peer has already reported on. Go refuses padding
    /// on audio and on a stream with no receiver report, and its allocator
    /// probes the video downtracks that feed the estimate, so padding on an
    /// unrelated m-line produces a cluster the estimator cannot attribute.
    /// When the bound m-line is not yet eligible, another eligible video stream
    /// is used, matching Go's per-track gate over the video track list.
    fn select_padding_source(&mut self, bound: Option<Mid>, burst: bool) -> Option<MidRid> {
        self.select_padding_source_where(bound, burst, |_| true)
    }

    fn select_padding_source_where(
        &mut self,
        bound: Option<Mid>,
        burst: bool,
        accept: impl Fn(u32) -> bool,
    ) -> Option<MidRid> {
        let medias = &self.medias;
        let mut fallback = None;
        for stream in self.streams.streams_tx() {
            if !accept(*stream.ssrc()) {
                continue;
            }
            let Some(media) = medias.iter().find(|m| m.mid() == stream.mid()) else {
                continue;
            };
            let rtx = stream.padding_pt().filter(|pt| {
                stream.rtx().is_some() && (!burst || media.remote_rtx.contains(pt))
            });
            let Some(pt) = rtx.or_else(|| {
                if burst { stream.primary_padding_pt() } else { None }
            }) else {
                continue;
            };
            if media.stopped()
                || !media.direction().is_sending()
                || !(media.remote_pts().is_empty() || media.remote_pts().contains(&pt))
            {
                continue;
            }
            if burst {
                // WriteProbePackets delegates to WritePaddingRTP before the
                // timing-extension check when RTX is not negotiated. Primary
                // padding still needs a receiver report and a safe boundary.
                let exts = media.send_extmap();
                // A TWCC extension added by the interceptor after pacing
                // is not DownTrack.WriteProbePackets' transportWideExtID.
                let stamped = (self.send_abs_time && exts.id_of(Extension::AbsoluteSendTime).is_some())
                    || (self.send_transport_cc && !self.interceptor_twcc
                        && exts.id_of(Extension::TransportSequenceNumber).is_some());
                if media.kind() == crate::media::MediaKind::Audio
                    || !stream.has_receiver_report(self.receiver_report_rtt_enabled)
                    || (rtx.is_some() && (!stream.bwe_participating() || !stamped))
                {
                    continue;
                }
            }
            let candidate = MidRid(stream.mid(), stream.rid());
            if burst && Some(stream.mid()) == bound {
                return Some(candidate);
            }
            if fallback.is_none() {
                fallback = Some(candidate);
            }
        }
        fallback
    }

    fn independent_padding_source(&mut self) -> Option<MidRid> {
        let bound = self.remote_padding.bound_mid();
        let burst = self.remote_padding.is_burst();
        let Some(batch) = &self.remote_padding.replay else {
            return self.select_padding_source(bound, burst);
        };
        // Recheck the selected sender at emission time. An exemption or
        // renegotiation can remove its timing extensions after selection.
        let source = batch.source;
        let eligible = self.select_padding_source_where(None, burst, |ssrc| ssrc == source);
        if eligible.is_some() && !self.remote_padding.replaying() {
            return eligible;
        }
        // A receiver restart or cache eviction can invalidate a selection
        // before the pacer polls it. Skip lost packets just like ReadRTP
        // misses in DownTrack.WriteProbePackets, without spending any bytes.
        let pending = self.remote_padding.replay.as_mut().unwrap();
        if let Some(owner) = eligible
            && let Some(stream) = self.streams.stream_tx(&pending.source.into())
        {
            while let Some(&seq) = pending.sequences.front() {
                if stream.can_replay_probe(seq)
                    && stream.rtx().is_some()
                    && stream.padding_pt().is_some_and(|pt| {
                        self.medias.iter().any(|m| m.mid() == owner.mid() && m.remote_rtx.contains(&pt))
                    })
                {
                    return Some(owner);
                }
                pending.sequences.pop_front();
            }
            if !pending.sent_on_source {
                // Only an entirely empty pass falls back to blank padding.
                // A partial pass gives the remaining demand to the next track.
                let packets = pending.remaining.div_ceil(275).min(32_768);
                let sent = self.remote_padding.observation().unwrap().sent_packets;
                self.remote_padding.packet_limit = Some(sent + packets);
                return Some(owner);
            }
        }
        // Go handleSignalSendProbe passes only unsent bytes to the next
        // eligible downtrack. Never revisit a sender in the same batch.
        let mut batch = self.remote_padding.replay.take().unwrap();
        if batch.remaining == 0 {
            // The old sender covered the byte demand before losing eligibility.
            self.remote_padding.stop(crate::PaddingStatus::Completed);
            return None;
        }
        batch.exhausted.push(batch.source);
        let Some(owner) = self.select_padding_source_where(None, true, |ssrc| {
            !batch.exhausted.contains(&ssrc)
        }) else {
            let sent = self.remote_padding.observation()?.sent_packets;
            self.remote_padding.stop(if sent == 0 {
                crate::PaddingStatus::SourceUnavailable
            } else {
                crate::PaddingStatus::Completed
            });
            return None;
        };
        let stream = self.streams.stream_tx_by_midrid(owner)?;
        self.remote_padding.packet_limit = None;
        batch.source = *stream.ssrc();
        batch.sent_on_source = false;
        batch.sequences.clear();
        if stream.rtx().is_some()
            && let Some(pt) = stream.padding_pt()
            && self.medias.iter().any(|m| m.mid() == owner.mid() && m.remote_rtx.contains(&pt))
        {
            batch.sequences = stream.recent_probe_sequences();
        }
        if batch.sequences.is_empty() {
            let sent = self.remote_padding.observation().unwrap().sent_packets;
            self.remote_padding.packet_limit = Some(sent + batch.remaining.div_ceil(275).min(32_768));
        }
        self.remote_padding.replay = Some(batch);
        Some(owner)
    }

    pub(crate) fn request_padding(
        &mut self,
        bytes: u64,
        rate: Bitrate,
        duration: Duration,
        now: Instant,
    ) -> Result<u64, crate::PaddingRequestError> {
        if self.bwe.is_some() {
            return Err(crate::PaddingRequestError::NativeBweEnabled);
        }
        if self.rtp_closing || !self.ready_for_srtp() {
            return Err(crate::PaddingRequestError::NotReady);
        }
        if self.select_padding_source(None, false).is_none() {
            return Err(crate::PaddingRequestError::NoSource);
        }
        self.remote_padding.start(bytes, rate, duration, now)
    }

    /// `mid` binds local probe output to the owner's m-line; `None` keeps the
    /// unbound selection. Binding does not widen the eligibility gates.
    pub(crate) fn request_padding_burst(
        &mut self,
        bytes: u64,
        duration: Duration,
        now: Instant,
        mid: Option<Mid>,
    ) -> Result<u64, crate::PaddingRequestError> {
        self.start_probe_burst(bytes, duration, now, mid, false)
    }

    pub(crate) fn start_probe_burst(
        &mut self,
        bytes: u64,
        duration: Duration,
        now: Instant,
        mid: Option<Mid>,
        allocator: bool,
    ) -> Result<u64, crate::PaddingRequestError> {
        if self.bwe.is_some() && !allocator {
            return Err(crate::PaddingRequestError::NativeBweEnabled);
        }
        if self.rtp_closing || !self.ready_for_srtp() {
            return Err(crate::PaddingRequestError::NotReady);
        }
        if self.select_padding_source(mid, true).is_none() {
            return Err(crate::PaddingRequestError::NoSource);
        }
        self.remote_padding.start_burst(bytes, duration, now, mid)
    }
    pub(crate) fn request_receiver_probe(
        &mut self,
        bytes: u64,
        duration: Duration,
        now: Instant,
        mid: Option<Mid>,
        allocator: bool,
    ) -> Result<u64, crate::PaddingRequestError> {
        use crate::remote_padding::{MAX_PROBE_RTX, Replay};
        if allocator && (self.send_side_observer.is_none() || self.bwe.is_none()
            || self.pacer.active_cluster().is_some())
        {
            return Err(crate::PaddingRequestError::NotReady);
        }
        if bytes == 0 {
            return Err(crate::PaddingRequestError::InvalidLimits);
        }
        if let Some(owner) = self.select_padding_source(mid, true)
            && let Some(stream) = self.streams.stream_tx_by_midrid(owner)
        {
            let source = *stream.ssrc();
            let sequences = if stream.rtx().is_some()
                && let Some(pt) = stream.padding_pt()
                && self.medias.iter().any(|m| m.mid() == owner.mid() && m.remote_rtx.contains(&pt))
            {
                stream.recent_probe_sequences()
            } else {
                Default::default()
            };
            // Keep the byte demand even for an empty first cache. If this
            // sender becomes exempt, its successor may have RTX history.
            let ceiling = bytes.saturating_mul(3)
                .saturating_add(MAX_PROBE_RTX as u64)
                .min(16 * 1024 * 1024);
            let id = self.start_probe_burst(ceiling, duration, now, Some(owner.mid()), allocator)?;
            self.remote_padding.replay = Some(Replay {
                source,
                exhausted: Vec::new(),
                sent_on_source: false,
                sequences,
                remaining: bytes,
            });
            return Ok(id);
        }
        if allocator {
            return Err(crate::PaddingRequestError::NoSource);
        }
        self.request_probe_packets(bytes.div_ceil(275).min(32_768), duration, now, mid)
    }

    pub(crate) fn request_probe_packets(
        &mut self,
        packets: u64,
        duration: Duration,
        now: Instant,
        mid: Option<Mid>,
    ) -> Result<u64, crate::PaddingRequestError> {
        // Reserve worst-case SRTP space independently of the RTP packet goal.
        let budget = packets.saturating_mul(crate::remote_padding::MAX_PADDING_PACKET as u64);
        let id = self.request_padding_burst(budget, duration, now, mid)?;
        self.remote_padding.packet_limit = Some(packets);
        Ok(id)
    }
    pub(crate) fn cancel_padding(&mut self, id: u64) -> bool {
        self.remote_padding.cancel(id)
    }
    pub(crate) fn padding_status(&self) -> Option<crate::PaddingObservation> {
        self.remote_padding.observation()
    }

    fn poll_remote_padding(&mut self, now: Instant) -> Option<DatagramSend> {
        if !self.remote_padding.due(now) {
            return None;
        }
        let Some(source) = self.independent_padding_source() else {
            if self.remote_padding.observation()?.status == crate::PaddingStatus::Active {
                self.remote_padding.stop(crate::PaddingStatus::SourceUnavailable);
            }
            return None;
        };
        let result = self.poll_packet_on(now, source, None, true);
        if result.is_some() {
            self.remote_padding.emitted(source.mid());
        }
        if result.is_none()
            && self
                .remote_padding
                .observation()
                .is_some_and(|o| o.status == crate::PaddingStatus::Active)
        {
            self.remote_padding
                .stop(crate::PaddingStatus::SourceUnavailable);
        }
        result
    }

    pub fn id(&self) -> SessionId {
        self.id
    }

    pub fn set_app(&mut self, mid: Mid, index: usize) -> Result<(), String> {
        if let Some((mid_existing, index_existing)) = self.app {
            if mid_existing != mid {
                return Err(format!("App mid changed {} != {}", mid, mid_existing,));
            }
            if index_existing != index {
                return Err(format!("App index changed {} != {}", index, index_existing,));
            }
        } else {
            self.app = Some((mid, index));
        }
        Ok(())
    }

    pub fn app(&self) -> &Option<(Mid, usize)> {
        &self.app
    }

    pub(crate) fn receive_srtp_auth_tag_len(&self) -> Option<usize> {
        self.srtp_rx.as_ref().map(SrtpContext::rtp_auth_tag_len)
    }

    pub fn set_keying_material(
        &mut self,
        mat: KeyingMaterial,
        crypto: &CryptoProvider,
        srtp_profile: SrtpProfile,
        active: bool,
    ) {
        // TODO: rename this to `initialise_srtp_context`?
        // Whether we're active or passive determines if we use the left or right
        // hand side of the key material to derive input/output.
        let left = active;

        self.srtp_rx = Some(SrtpContext::new(crypto, srtp_profile, &mat, !left));
        self.srtp_tx = Some(SrtpContext::new(crypto, srtp_profile, &mat, left));
    }

    pub fn handle_timeout(&mut self, now: Instant) -> Result<(), RtcError> {
        if self.rtp_closing {
            return Ok(());
        }

        // Payload ready media.
        self.do_payload(now)?;

        let sender_ssrc = self.streams.first_ssrc_local();

        let do_nack = now >= self.nack_at().unwrap_or(not_happening());

        self.streams.handle_timeout(
            now,
            sender_ssrc,
            do_nack,
            &self.medias,
            StreamTimeoutConfig {
                codecs: &self.codec_config,
                intervals: self.intervals,
            },
            &mut self.feedback_tx,
        );

        // Flush any pending RRTRs as a DLRR alongside the Sender Report compound packet.
        // We piggyback on the SR cadence so the DLRR doesn't generate extra standalone
        // RTCP traffic that could perturb bandwidth estimation.
        // Consume at most 50 entries per report; the rest remain for subsequent SRs.
        if !self.pending_rrtrs.is_empty()
            && self
                .feedback_tx
                .iter()
                .any(|r| matches!(r, Rtcp::SenderReport(_)))
        {
            let n = self.pending_rrtrs.len().min(MAX_DLRR_PER_REPORT);
            let items: Vec<DlrrItem> = self
                .pending_rrtrs
                .drain(..n)
                .map(|(ssrc, rrtr)| {
                    let delay = now.saturating_duration_since(rrtr.received_at);
                    let last_rr_delay = ((delay.as_micros() * 65_536) / 1_000_000) as u32;
                    DlrrItem {
                        ssrc,
                        last_rr_time: rrtr.lrr,
                        last_rr_delay,
                    }
                })
                .collect();

            self.feedback_tx
                .push_back(Rtcp::ExtendedReport(ExtendedReport {
                    ssrc: sender_ssrc,
                    blocks: vec![ReportBlock::Dlrr(Dlrr { items })],
                }));
        }

        if do_nack {
            self.last_nack = now;
        }

        let probe_media = self.handle_timeout_bwe(now);
        self.update_queue_state(now, probe_media);

        if let Some(twcc_at) = self.twcc_at() {
            if now >= twcc_at {
                self.create_twcc_feedback(sender_ssrc, now);
            }
        }

        Ok(())
    }

    fn handle_timeout_bwe(&mut self, now: Instant) -> Option<(Mid, Pt)> {
        self.bwe.as_ref()?;

        // We can request probes once SRTP keys are available and a non-stopped,
        // sending media section has both a transport sequence extension and a
        // payload type supporting TWCC feedback. No prior media packet or RTX
        // stream is required. The Direct API uses its configured capabilities.
        let probe_media = self.srtp_tx.as_ref().and_then(|_| self.probe_media());
        let do_probe = probe_media.is_some();
        let bwe = self.bwe.as_mut()?;

        if let Some(probe_config) = bwe.handle_timeout(now, do_probe) {
            // Only start the probe in the pacer if the estimator accepted it.
            if bwe.start_probe(probe_config, now) {
                #[cfg(feature = "_internal_test_exports")]
                {
                    self.pending_probe = Some(probe_config);
                }
                self.pacer.start_probe(probe_config);
            }
        }

        if bwe.validation_should_stop() {
            self.pacer.cancel_probes(true);
        }

        // Drain completion/cancellation events before rebuilding the probe
        // binding. Clear generated padding from regular RTX sources as well as
        // the fallback stream, preserving queued media and retransmissions.
        let mut ended_probe = false;
        while let Some(cluster_id) = self.pacer.check_probe_complete(now) {
            bwe.end_probe(now, cluster_id);
            ended_probe = true;
        }
        if ended_probe {
            self.streams.clear_pending_padding();
            self.streams.set_probe_media(None);
        }
        probe_media
    }

    fn update_queue_state(&mut self, now: Instant, probe_media: Option<(Mid, Pt)>) {
        // Do not make unsendable media/padding ready before DTLS supplies keys.
        // Otherwise an immediate pacer deadline can starve the application's I/O.
        if self.srtp_tx.is_none() {
            return;
        }

        let probe_media = probe_media.filter(|_| self.pacer.active_cluster().is_some());
        self.streams.set_probe_media(probe_media);
        let medias = &self.medias;
        let codecs = &self.codec_config;
        let iter = self.streams.send_queue_states(now, |mid, pt| {
            // Reuse the already-validated fallback binding when it matches.
            probe_media == Some((mid, pt))
                || medias
                    .iter()
                    .find(|m| m.mid() == mid)
                    .is_some_and(|media| Self::probe_pt(media, codecs, Some(pt)).is_some())
        });

        let Some(padding_request) = self.pacer.handle_timeout(now, iter) else {
            return;
        };

        let stream = self
            .streams
            .stream_tx_by_midrid(padding_request.midrid)
            .expect("pacer to use an existing stream");

        stream.generate_padding(padding_request.padding);
    }

    // Use a negotiated PT and MID so browser transports can route the packet to
    // their receive-side congestion controller before discarding the empty payload.
    fn probe_media(&self) -> Option<(Mid, Pt)> {
        self.medias.iter().find_map(|media| {
            Self::probe_pt(media, &self.codec_config, None).map(|pt| (media.mid(), pt))
        })
    }

    // CodecConfig is shared and can retain the first offer's feedback.
    // SDP video uses the latest MID and primary PT, including for RTX.
    // Direct API streams have no SDP feedback table.
    fn allows_twcc(media: &Media, pt: Pt) -> bool {
        media.video_feedback.is_empty()
            || media.video_feedback.iter().any(|f| f.pt == pt && f.transport_cc)
    }

    // Go binds TWCC per receiver. FlexFEC uses the primary buffer, while
    // RTX has its own binding independent of primary codec feedback.
    fn publisher_transport_sequence(
        medias: &[Media],
        mid: Mid,
        active_pt: Option<Pt>,
        rtx: bool,
        session_exts: &ExtensionMap,
        header: &RtpHeader,
        buf: &[u8],
    ) -> Option<u16> {
        let media = medias.iter().find(|m| m.mid() == mid)?;
        if media.video_feedback.is_empty() {
            // Direct API streams do not have an SDP feedback table.
            return header.ext_vals.transport_cc;
        }
        if !rtx
            && !media.video_feedback.iter().any(|f| {
                f.transport_cc && active_pt.is_none_or(|pt| pt == f.pt)
            })
        {
            return None;
        }
        let map = media.remote_extmap();
        let Some(id) = map.id_of(Extension::TransportSequenceNumber) else {
            // Pion passes global video receiver parameters to each stream,
            // even when only one m-line advertised this extension. Do not
            // advertise it back on other m-lines or reinterpret another ID.
            let sequence = header.ext_vals.transport_cc?;
            let shared = session_exts.negotiated_video_id(Extension::TransportSequenceNumber)?;
            return map.lookup(shared).is_none().then_some(sequence);
        };
        if session_exts.id_of(Extension::TransportSequenceNumber) == Some(id) {
            return header.ext_vals.transport_cc;
        }
        RtpHeader::parse(buf, map)?.ext_vals.transport_cc
    }

    // A regular padding source needs feedback for its actual payload type;
    // the SSRC 0 fallback can use any eligible payload type on this media.
    fn probe_pt(media: &Media, codecs: &CodecConfig, padding_pt: Option<Pt>) -> Option<Pt> {
        if media.stopped() || !media.direction().is_sending() {
            return None;
        }
        media
            .send_extmap()
            .id_of(Extension::TransportSequenceNumber)?;
        codecs
            .params()
            .iter()
            .find(|p| {
                padding_pt.is_none_or(|pt| p.pt() == pt)
                    && p.fb_transport_cc()
                    && Self::allows_twcc(media, p.pt())
                    && p.spec().codec.is_audio() == media.kind().is_audio()
                    && (media.remote_pts().is_empty() || media.remote_pts().contains(&p.pt()))
            })
            .map(|p| p.pt())
    }

    fn create_twcc_feedback(&mut self, sender_ssrc: Ssrc, now: Instant) -> Option<()> {
        self.last_twcc = now;
        let mut twcc = self.twcc_rx_register.build_report(self.mtu() - 100)?;

        // These SSRC are on media level, but twcc is on session level,
        // we fill in the first discovered media SSRC in each direction.
        twcc.sender_ssrc = sender_ssrc;
        twcc.ssrc = self.streams.first_ssrc_remote();

        trace!("Created feedback TWCC: {:?}", twcc);
        self.twcc_rx_register.observe_built(&twcc, now);
        self.feedback_tx.push_front(Rtcp::Twcc(twcc));
        Some(())
    }

    /// Enqueue an application-specific feedback message (PSFB FMT=15, PT=206) for
    /// transmission as part of the regular RTCP compound packet.
    pub(crate) fn send_app_specific_feedback(
        &mut self,
        sender_ssrc: Ssrc,
        media_ssrc: Ssrc,
        payload: impl Into<Arc<[u8]>>,
    ) {
        use crate::rtp_::AppSpecificFeedback as RtcpAppFeedback;
        let feedback = RtcpAppFeedback {
            sender_ssrc,
            media_ssrc,
            payload: payload.into(),
        };
        self.feedback_tx
            .push_back(Rtcp::AppSpecificFeedback(feedback));
    }

    /// Enqueue a Picture Loss Indication (PLI, PT=206 FMT=1) for `media_ssrc`, to be
    /// sent as part of the regular RTCP compound packet. The feedback packet's sender
    /// SSRC is set to `sender_ssrc`.
    pub(crate) fn send_pli_feedback(&mut self, sender_ssrc: Ssrc, media_ssrc: Ssrc) {
        self.feedback_tx.push_back(Rtcp::Pli(Pli {
            sender_ssrc,
            ssrc: media_ssrc,
        }));
    }

    pub fn handle_rtp_receive(&mut self, now: Instant, message: &[u8]) {
        let Some(header) = RtpHeader::parse(message, &self.exts) else {
            trace!("Failed to parse RTP header");
            return;
        };

        // A paired repair SSRC is reserved even when the PT is wrong.
        // Falling through would let MID-based routing create a media source.
        if let Some(media) = self.fec.media_of(header.ssrc) {
            self.handle_fec_repair_rtp(now, header, message, media);
            return;
        }

        self.handle_rtp(now, header, message);
    }

    // Feedback may already have left StreamRx but still await SRTCP output.
    // A compound FIR can contain requests for several different publications.
    fn discard_receiver_feedback(&mut self, mid: Mid) {
        if self.feedback_tx.is_empty() {
            return;
        }
        for stream in self.streams.streams_rx_by_mid(mid) {
            Self::discard_source_feedback(&mut self.feedback_tx, stream.ssrc());
        }
    }

    // Reconcile at negotiation time. Waiting for the next RTCP tick lets a
    // layer withdrawn and restored between polls inherit old requests.
    pub(crate) fn discard_withdrawn_sources(&mut self, mid: Mid) {
        let Some(media) = self.medias.iter().find(|m| m.mid() == mid) else {
            return;
        };
        for stream in self.streams.streams_rx_by_mid(mid) {
            if !media.accepts_receive_source(*stream.ssrc(), stream.rid()) {
                stream.withdraw_media();
                let ssrc = stream.ssrc();
                Self::discard_source_feedback(&mut self.feedback_tx, ssrc);
                self.pending_media_packets.retain(|p| p.packet.header.ssrc != ssrc);
                if self.pending_packet.as_ref().is_some_and(|p| p.header.ssrc == ssrc) {
                    self.pending_packet = None;
                }
                self.fec.retire_receiver(ssrc);
            }
        }
    }

    fn discard_source_feedback(feedback: &mut VecDeque<Rtcp>, old: Ssrc) {
        feedback.retain_mut(|packet| match packet {
            Rtcp::ReceiverReport(rr) if rr.reports.iter().any(|r| r.ssrc == old) => {
                for report in std::mem::take(&mut rr.reports) {
                    if report.ssrc != old {
                        rr.reports.push(report);
                    }
                }
                !rr.reports.is_empty()
            }
            Rtcp::Pli(pli) => pli.ssrc != old,
            Rtcp::Nack(nack) => nack.ssrc != old,
            Rtcp::Fir(fir) => {
                for entry in std::mem::take(&mut fir.reports) {
                    if entry.ssrc != old {
                        fir.reports.push(entry);
                    }
                }
                if fir.media_ssrc == old {
                    fir.media_ssrc = 0.into();
                }
                !fir.reports.is_empty()
            }
            Rtcp::Remb(remb) if remb.ssrcs.contains(&*old) => {
                remb.ssrcs.retain(|ssrc| *ssrc != *old);
                !remb.ssrcs.is_empty()
            }
            _ => true,
        });
    }

    pub(crate) fn restart_receive_traffic(&mut self, mid: Mid) {
        self.discard_receiver_feedback(mid);
        if let Some(media) = self.medias.iter_mut().find(|m| m.mid() == mid) {
            media.reset_depayloaders();
        }
        self.pending_media_packets.retain(|packet| packet.mid != mid);
        for stream in self.streams.streams_rx_by_mid(mid) {
            let ssrc = stream.ssrc();
            if self.pending_packet.as_ref().is_some_and(|p| p.header.ssrc == ssrc) {
                self.pending_packet = None;
            }
            stream.rebind_publication(self.max_rx_seq_lookup.get(&ssrc).copied());
            // Retained repair packets must never decode against a new
            // publication, even when the negotiated FEC pair is unchanged.
            self.fec.retire_receiver(stream.ssrc());
        }
    }

    /// Consume a packet from a declared FlexFEC-03 repair stream.
    ///
    /// pion gives the repair stream a buffer that is never bound (`buffer.go:441-446`), so the
    /// stream exists here only long enough to authenticate it: SRTP against the SSRC's own
    /// sequence-number watermark, transport-wide feedback so publisher BWE still sees the
    /// repairs acknowledged, and a hand-off of the plaintext bytes to the decoder the media
    /// engine runs. No media stream, no NACK register, no node ingress accounting — Go counts
    /// repair bytes only in the FEC counters (`prometheus/packets.go:274-290`).
    fn handle_fec_repair_rtp(
        &mut self, now: Instant, header: RtpHeader, buf: &[u8], media_ssrc: Ssrc,
    ) {
        let max_twcc_report_bytes = self.mtu().saturating_sub(100);
        let Some(srtp) = self.srtp_rx.as_mut() else {
            trace!("Rejecting SRTP while missing SrtpContext");
            return;
        };

        let previous = self.max_rx_seq_lookup.get(&header.ssrc).copied();
        let seq_no = header.sequence_number(previous);

        let Some(data) = srtp.unprotect_rtp(buf, &header, *seq_no) else {
            trace!(
                "Failed to unprotect SRTP for FlexFEC SSRC: {} pt: {} seq_no: {}",
                header.ssrc, header.payload_type, seq_no
            );
            return;
        };

        update_max_seq(&mut self.max_rx_seq_lookup, header.ssrc, seq_no);
        // Buffer.Write skips padding-only repairs before writeFEC, which
        // owns TWCC for this unbound SSRC. Preserve the authenticated bytes
        // for padded repairs that do carry a FlexFEC payload.
        if header.has_padding && RtpHeader::unpad_payload(data).is_none_or(|body| body.is_empty()) {
            return;
        }

        // Buffer.writeFEC checks the primary binding before TWCC. A
        // retained repair pair alone cannot authorize a withdrawn layer.
        let Some(primary) = self.streams.stream_rx(&media_ssrc) else {
            return;
        };
        if !Streams::reportable_rx(primary, &self.medias) {
            return;
        }

        // Authenticated arrivals on a bound repair stream still contribute
        // transport feedback even when the decoder rejects the payload type.
        if self.enable_twcc_feedback
            && let Some(profile) = &mut self.livekit_publisher_twcc
            && let Some(transport_cc) = Self::publisher_transport_sequence(
                &self.medias,
                primary.mid(),
                primary.receive_traffic.active_payload_type(),
                false,
                &self.exts,
                &header,
                buf,
            )
        {
            profile.record(
                &mut self.twcc_rx_register,
                &header,
                transport_cc,
                now,
                max_twcc_report_bytes,
                &mut self.feedback_tx,
            );
        }

        if self.fec.accepts_mid(Some(primary.mid()))
            && self.fec.repair_pair(header.ssrc, header.payload_type).is_some()
        {
            primary.note_report_arrival(now);
            let wire = [&buf[..header.header_len], data].concat();
            self.fec.push(crate::fec_repair::FecInput::Repair {
                ssrc: media_ssrc,
                wire,
            });
        }
    }

    /// Commit a media packet that FlexFEC rebuilt from a repair packet.
    ///
    /// Go writes recovered packets into the primary buffer through the path that does not
    /// re-enter the decoder, so they are forwarded downstream and stop the NACKs for their
    /// sequence numbers (`buffer_base.go:1208-1221`, `:1224-1231`). Here they rejoin the same
    /// receive stream as an ordinary media arrival: the register records the sequence number, the
    /// depayer assembles the frame, and a real arrival of the same sequence number later is the
    /// duplicate it would have been in Go.
    pub fn inject_fec_recovered(&mut self, now: Instant, wire: &[u8]) -> bool {
        let Some(mut header) = RtpHeader::parse(wire, &self.exts) else {
            debug!("Could not parse a FlexFEC recovered packet header");
            return false;
        };

        if !self.fec.protects(header.ssrc) {
            return false;
        }

        let Some(params) = main_payload_params(&self.codec_config, header.payload_type) else {
            trace!(
                "No payload params for a FlexFEC recovered packet: {:?}",
                header.payload_type
            );
            return false;
        };
        let clock_rate = params.spec().rtp_clock_rate();

        let Some(stream) = self.streams.stream_rx(&header.ssrc) else {
            return false;
        };
        let mid = stream.mid();
        if !self.fec.accepts_mid(Some(mid)) {
            return false;
        }
        if !self.medias.iter().any(|m| {
            m.mid() == mid && m.accepts_receive_source(*stream.ssrc(), stream.rid())
        }) {
            return false;
        }

        if let Some(extensions) = &self.receiver_extensions {
            extensions.filter(&mut header, params.spec().codec.is_audio());
        }

        // BufferBase feeds accepted FEC recoveries through the same source
        // accounting as RTX. A later original is a duplicate, but recovery
        // itself does not count as a new wire arrival.
        if !stream.receive_traffic.is_started() {
            return false;
        }
        let candidate = stream.extend_seq(&header, false, |_| None);
        // FlexFEC reconstructs the original PT. Unlike RTX, an in-order
        // reconstruction can be the first packet of a new codec. The
        // pre-start guard above and repair loss accounting below still apply.
        let admission = stream.receive_traffic.receive(
            wire.len(),
            params.spec().codec,
            params.pt(),
            false,
            false,
            *candidate,
            None,
            wire.len() > header.header_len,
            header.timestamp,
            clock_rate.get(),
            self.rtp_stream_restart_detection,
            now,
        );
        let Some(flow) = admission.flow() else {
            return false;
        };
        // Go BufferBase accounts for reconstructed RTP before the packet
        // bucket rejects duplicates. RTX may have filled this hole already.
        // Keep the delivery guard separate from source statistics, and
        // never consult the old register for a detected source restart.
        if admission.duplicated()
            || (!admission.restarted() && !stream.is_new_packet(None, candidate))
        {
            return false;
        }
        if admission.restarted() {
            stream.reset_detected_source();
            if let Some(media) = self.medias.iter_mut().find(|media| media.mid() == mid) {
                media.reset_depayloaders_for_rid(stream.rid());
            }
            self.fec.push(crate::fec_repair::FecInput::Reset {
                ssrc: stream.ssrc(),
            });
        }
        let seq_no = flow.seq.into();
        stream.set_admitted_timestamp(flow.timestamp);
        let receipt = stream.record_arrival(now, &header, clock_rate, false, seq_no, wire.len() > header.header_len);
        // The FlexFEC decoder re-enters the media buffer as a repair (buffer_base.go:1220), so the
        // recovered sequence number stays lost in this publisher's reception report. `protects` was
        // checked above, which is the same gate as the reference's FlexFEC payload type.
        if receipt.hole_fill {
            stream.charge_repair_as_loss();
        }
        if wire.len() > MAX_BUFFERED_RTP_BYTES {
            return false;
        }
        let rx_bytes = wire.len() - header.header_len;
        self.media_bytes_rx += rx_bytes as u64;

        let payload: Arc<[u8]> = Arc::from(&wire[header.header_len..]);
        let params = if self.video_packet_events && !flow.in_order {
            video_parser_params(&self.codec_config, *params, stream.receive_traffic.active_payload_type())
        } else {
            *params
        };
        // Keep wire statistics for rejected layers, but exclude them from
        // the cumulative counter sampled by the SFU activity tracker.
        let supported = !self.video_packet_events
            || supported_sfu_layer(
                params.spec().codec,
                &payload,
                &mut header,
                self.video_admission,
                self.rtp_stream_restart_detection.then_some(now),
                &mut stream.receive_traffic.descriptor_state,
            );
        let mut packet = stream.handle_rtp(
            now, header, payload, seq_no, receipt.time, rx_bytes, supported,
        );
        if receipt.is_new_packet {
            stream.observe_source_packet(now, &packet);
        }
        let rid = stream.rid();
        let codec = params.spec().codec;
        if !supported {
            packet.payload = Arc::from([]);
        }
        // One datagram can release multiple repairs before the next output poll.
        // Forward each accepted packet like RTX, without charging another wire arrival.
        if self.forwarding_timing_enabled {
            packet.header.ext_vals.user_values.set(crate::media::ForwardingPacketMeta(
                Some(crate::media::ForwardingPacket {
                    sequence: *seq_no,
                    spatial: None,
                    temporal: None,
                    extension_index: 0,
                    received: now,
                    out_of_order: !flow.in_order,
                    buffered: false,
                }),
            ));
        }
        if supported
            && observes_packet(
                self.video_packet_events,
                self.all_video_packet_events,
                codec,
            )
        {
            self.pending_media_packets
                .push_back(crate::media::MediaPacket {
                    source_id: stream.receive_traffic.source_id(),
                    received_out_of_order: !flow.in_order,
                    logical_rtp_bytes: wire.len(),
                    mid,
                    rid,
                    params,
                    packet: Box::new(packet.clone()),
                });
        }
        let Some(media) = self.medias.iter_mut().find(|m| m.mid() == mid) else {
            return true;
        };
        if self.video_packet_events && !flow.in_order && codec.is_video() {
            packet.header.payload_type = params.pt();
        }
        media.depayload(
            stream.receive_source_id(),
            rid,
            packet,
            if codec == crate::format::Codec::Vp9 { wire.len() } else { 0 },
            self.reordering_size_audio,
            self.reordering_size_video,
            false,
            &self.codec_config,
        );
        true
    }

    pub fn handle_rtcp_receive(&mut self, now: Instant, message: &[u8]) {
        // According to spec, the outer enclosing SRTCP packet should always be a SR or RR,
        // even if it's irrelevant and empty.
        // In practice I'm not sure that is happening, because libWebRTC hates empty packets.
        self.handle_rtcp(now, message);
    }

    fn mid_and_ssrc_for_header(&mut self, now: Instant, header: &RtpHeader) -> Option<(Mid, Ssrc)> {
        let ssrc_header = header.ssrc;

        // SSRC 0 is used for non-media BWE probes from libwebrtc.
        // These probes need TWCC feedback but don't carry actual media.
        if ssrc_header.is_probe() {
            return self.ensure_probe_stream(header.payload_type);
        }

        if let Some(r) = self.streams.mid_ssrc_rx_by_ssrc_or_rtx(now, ssrc_header) {
            return Some(r);
        }

        // Attempt to dynamically map this header to some Media/ReceiveStream.
        self.map_dynamic(header);

        // The dynamic mapping might have added an entry by now.
        if let Some(r) = self.streams.mid_ssrc_rx_by_ssrc_or_rtx(now, ssrc_header) {
            return Some(r);
        }

        None
    }

    /// Creates the probe stream on-demand for handling SSRC 0 BWE probes.
    ///
    /// No Media is created since probes don't carry real media - they only need
    /// SRTP decryption and TWCC feedback.
    fn ensure_probe_stream(&mut self, pt: Pt) -> Option<(Mid, Ssrc)> {
        let ssrc: Ssrc = 0.into();
        let midrid = MidRid(MID_PROBE, None);

        // Add PayloadParams for this PT if not already configured.
        // Probes may use different PTs, so we add them as we see them.
        if self
            .probe_payload_params
            .as_ref()
            .is_none_or(|p| p.pt() != pt)
        {
            self.probe_payload_params = Some(PayloadParams::new_probe(pt));
        }

        // Create the stream with NACK suppressed (probes don't need retransmission).
        // Reusing it must not invalidate the cached NACK state on every packet.
        if !self.streams.has_stream_rx(ssrc) {
            self.streams.expect_stream_rx(ssrc, None, midrid, true);
        }

        Some((MID_PROBE, ssrc))
    }

    fn map_dynamic(&mut self, header: &RtpHeader) {
        // There are two strategies for dynamically mapping SSRC. Both use the RTP "mid"
        // header extension.
        // A) Mid+Rid - used when doing simulcast. Rid points out which
        //              simulcast layer is in use. There is a separate header
        //              to indicate repair (RTX) stream.
        // B) Mid+PT - when not doing simulcast, the PT identifies whether
        //             this is a repair stream.

        let Some(mid) = header.ext_vals.mid else {
            return;
        };
        let rid = header.ext_vals.rid.or(header.ext_vals.rid_repair);

        // The media the mid points out. Bail if the mid points to something
        // we don't know about.
        let Some(media) = self.medias.iter_mut().find(|m| m.mid() == mid) else {
            return;
        };

        // Figure out which payload the PT maps to. Either main or RTX.
        let maybe_payload = self.codec_config.iter().find(|p| {
            p.pt() == header.payload_type
                || p.resend() == Some(header.payload_type)
                || p.red() == Some(header.payload_type)
        });

        // If we don't find it, bail out.
        let Some(payload) = maybe_payload else {
            return;
        };

        let retired = if let Some(rid) = rid {
            // Case A - use the rid_repair header to identify RTX.
            let is_main = header.ext_vals.rid.is_some();

            let midrid = MidRid(mid, Some(rid));

            self.streams
                .map_dynamic_by_rid(header.ssrc, midrid, media, *payload, is_main)
        } else {
            // Case B - the payload type identifies RTX. RED rides the main SSRC, so a RED
            // PT is also "main".
            let is_main =
                payload.pt() == header.payload_type || payload.red() == Some(header.payload_type);

            let midrid = MidRid(mid, None);

            self.streams
                .map_dynamic_by_pt(header.ssrc, midrid, media, *payload, is_main)
        };
        if let Some(old) = retired {
            self.retire_receive_source(old);
        }
    }

    // A repair RID can arrive before its primary, on either a padding probe
    // or a retransmission. Like Pion receiveForRtx and LiveKit Buffer.Write,
    // remember the binding and report transport feedback without forwarding
    // the payload as primary media.
    fn observe_early_rtx(&mut self, now: Instant, header: &RtpHeader, buf: &[u8]) {
        if self.livekit_publisher_twcc.is_none()
            || header.ext_vals.rid.is_some()
            || header.ssrc.is_probe()
        {
            return;
        }
        let (Some(mid), Some(rid)) = (header.ext_vals.mid, header.ext_vals.rid_repair) else {
            return;
        };
        let Some(media) = self.medias.iter_mut().find(|m| m.mid() == mid) else {
            return;
        };
        if !media.kind().is_video()
            || media.disabled()
            || !media.direction().is_receiving()
            || !media.rids_rx().is_specific()
            || !media.rids_rx().contains(rid)
            || self.streams.streams_rx_by_mid(mid).any(|s| s.rid() == Some(rid))
        {
            return;
        }
        let Some(codec) = self.codec_config.iter().find(|p| {
            p.spec().codec.is_video()
                && p.resend() == Some(header.payload_type)
                && media.remote_pts().contains(&p.pt())
                && media.remote_rtx.contains(&p.pt())
        }) else {
            return;
        };

        let Some(srtp) = self.srtp_rx.as_mut() else {
            return;
        };
        let seq = header.sequence_number(self.max_rx_seq_lookup.get(&header.ssrc).copied());
        let Some(data) = srtp.unprotect_rtp(buf, header, *seq) else {
            return;
        };
        if header.has_padding && RtpHeader::unpad_payload(data).is_none() {
            return;
        }
        // receiveForRtx keeps the first repair SSRC even when no TWCC
        // extension was negotiated. Never create a synthetic media source.
        media.early_rtx.entry(rid).or_insert((codec.pt(), header.ssrc));
        if !self.enable_twcc_feedback {
            return;
        }
        let Some(sequence) = Self::publisher_transport_sequence(
            &self.medias, mid, None, true, &self.exts, header, buf,
        ) else {
            return;
        };
        let max_bytes = self.mtu().saturating_sub(100);
        if let Some(profile) = &mut self.livekit_publisher_twcc {
            profile.record(
                &mut self.twcc_rx_register,
                header,
                sequence,
                now,
                max_bytes,
                &mut self.feedback_tx,
            );
        }
    }

    pub(crate) fn handle_rtp(&mut self, now: Instant, mut header: RtpHeader, buf: &[u8]) {
        // Rewrite absolute-send-time (if present) to be relative to now.
        header.ext_vals.update_absolute_send_time(now);

        trace!("Handle RTP: {:?}", header);

        // The ssrc is the _main_ ssrc (no the rtx, that might be in the header).
        let Some((mid, ssrc)) = self.mid_and_ssrc_for_header(now, &header) else {
            self.observe_early_rtx(now, &header, buf);
            debug!("No mid/SSRC for header: {:?}", header);
            return;
        };

        let max_twcc_report_bytes = self.mtu().saturating_sub(100);
        let srtp = match self.srtp_rx.as_mut() {
            Some(v) => v,
            None => {
                trace!("Rejecting SRTP while missing SrtpContext");
                return;
            }
        };

        // mid_and_ssrc_for_header guarantees stream exists.
        // Media may not exist for internal probe streams (SSRC 0).
        let publisher_nack = self.streams.publisher_nack;
        let stream = self.streams.stream_rx(&ssrc).unwrap();

        let maybe_params = if ssrc.is_probe() {
            self.probe_payload_params.as_ref()
        } else {
            main_payload_params(&self.codec_config, header.payload_type)
        };

        let params = match maybe_params {
            Some(p) => p,
            None => {
                trace!(
                    "No payload params could be found (main or RTX) for {:?}",
                    header.payload_type
                );
                return;
            }
        };
        let packet_params = *params;
        let clock_rate = params.spec().rtp_clock_rate();
        let pt = params.pt();
        let is_red = params.red() == Some(header.payload_type);
        // A mapped RTX SSRC stays a repair transport even if a packet
        // incorrectly carries the primary PT. Never admit its outer sequence
        // number into the media stream.
        let rtx_payload = !is_red && pt != header.payload_type;
        let is_repair = stream.owns_rtx(header.ssrc) || rtx_payload;

        // Copy the authenticated SSRC nonce watermark rather than retain a
        // map-borrowing closure across the later authenticated commit.
        let previous_crypto_seq = self.max_rx_seq_lookup.get(&header.ssrc).copied();

        // is_repair controls whether update is updating the main register or the RTX register.
        // Either way we get a seq_no_outer which is used to decrypt the SRTP.
        let (mut seq_no, reset_crypto_roc) =
            stream.extend_crypto_seq(&header, is_repair, previous_crypto_seq);

        let is_new_wire_packet = stream.is_new_packet(is_repair.then_some(header.ssrc), seq_no);

        // The decrypted plaintext borrows from the SRTP scratch buffer. We
        // narrow it down to the actual payload via slicing only, then build
        // the final `Arc<[u8]>` in a single allocation at the end.
        let data = match srtp.unprotect_rtp(buf, &header, *seq_no) {
            Some(d) => d,
            None => {
                trace!(
                    "Failed to unprotect SRTP for SSRC: {} pt: {}  mid: {} \
                    rid: {:?} seq_no: {} is_repair: {}",
                    header.ssrc,
                    pt,
                    stream.mid(),
                    stream.rid(),
                    seq_no,
                    is_repair
                );
                return;
            }
        };

        let authenticated_rtp_bytes = header.header_len + data.len();

        // FlexFEC protects the wire form of the media packet: everything from the fixed
        // 12-byte boundary, extension block included (`recoverPacket`, decoder.go:416-460).
        // Capture it before padding removal and before RED unwapping narrows `data`.
        let fec_media = if !is_repair && self.fec.protects(header.ssrc)
            && self.fec.accepts_mid(Some(mid))
        {
            Some((
                header.ssrc,
                [
                    &buf[..header.header_len],
                    &data[..authenticated_rtp_bytes - header.header_len],
                ]
                .concat(),
            ))
        } else {
            None
        };

        let data = if header.has_padding {
            match RtpHeader::unpad_payload(data) {
                Some(d) => d,
                None => {
                    trace!("unpadding of unprotected payload failed");
                    return;
                }
            }
        } else {
            data
        };

        // Fixed livekit/webrtc-pion warp.6 rejects a repair payload shorter
        // than its two-byte OSN. Exactly two bytes still reach Buffer/RTPStats
        // after a source starts, despite carrying no deliverable media.
        // Media admission must not suppress transport-wide feedback: Pion's
        // TWCC interceptor sees authenticated blank RTX padding before its
        // repair parser discards a payload without a complete OSN.
        // Go Buffer.writeRTX rebuilds RTP in a bucket.RTPMaxPktSize
        // buffer. Exclude the OSN and SRTP tag, but include RTP padding.
        // Reject before media history so an oversized repair cannot clear
        // a pending NACK. The outer RTX sequence and TWCC still advance.
        let logical_rtp_bytes =
            authenticated_rtp_bytes.saturating_sub(if is_repair { 2 } else { 0 });
        let mut media_admission = crate::receive_traffic::Admission::Bypass;
        if !header.ssrc.is_probe() && (!is_repair || data.len() >= 2) {
            self.node_traffic.receive_rtp(logical_rtp_bytes);
            // Buffer.writeRTX checks the current codec before the OSN enters
            // media history. Keep acknowledging the outer transport packet.
            media_admission =
                // Cached SSRC routes outlive SDP changes. Check the primary
                // even for RTX, before updating media history or queuing a
                // forwarded packet. Transport feedback still runs below.
                if self.medias.iter().find(|m| m.mid() == mid).is_some_and(|m| {
                    !m.accepts_receive_source(*stream.ssrc(), stream.rid())
                }) || (!is_repair && stream.retired_primary(seq_no))
                    || (is_repair
                        && ((publisher_nack && logical_rtp_bytes > RTP_SLOT_BYTES)
                            || stream.retired_repair(header.ssrc)
                            || !rtx_payload
                            || !stream.receive_traffic.accepts_rtx_for(pt)))
                {
                    crate::receive_traffic::Admission::Rejected
                } else {
                    let result = stream.receive_traffic.receive(
                        logical_rtp_bytes,
                        params.spec().codec,
                        params.pt(),
                        is_repair,
                        is_red,
                        *seq_no,
                        is_repair.then(|| u16::from_be_bytes([data[0], data[1]])),
                        if is_repair {
                            data.len() > 2
                        } else {
                            !data.is_empty()
                        },
                        header.timestamp,
                        clock_rate.get(),
                        self.rtp_stream_restart_detection,
                        now,
                    );
                    // Accepted packets advance the report clock in record_arrival.
                    // An authenticated duplicate or timestamp rejection still
                    // reaches Buffer.getRTCPPackets, unlike a retired source.
                    if result.rejected() || result.duplicated() {
                        stream.note_report_arrival(now);
                    }
                    result
                };
        }
        // Bind only on an authenticated primary. A later explicit pairing,
        // receiver replacement or reassignment of the SSRC takes precedence.
        let stream = if !is_repair && !ssrc.is_probe()
            && !matches!(media_admission, crate::receive_traffic::Admission::Rejected)
            && let Some(rid) = stream.rid()
            && let Some(media) = self.medias.iter_mut().find(|m| m.mid() == mid)
            && let Some((source_pt, repair)) = media.early_rtx.remove(&rid)
        {
            let allowed = source_pt == pt && media.remote_rtx.contains(&pt)
                && media.accepts_receive_source(*ssrc, Some(rid))
                && stream.rtx().is_none() && !stream.retired_repair(repair);
            let free = allowed && self.streams.mid_ssrc_rx_by_ssrc_or_rtx(now, repair).is_none();
            let primary = self.streams.stream_rx(&ssrc).unwrap();
            if free {
                primary.maybe_reset_rtx(repair);
            }
            primary
        } else {
            stream
        };
        let source_restarted = media_admission.restarted();
        let admitted_flow = media_admission.flow();
        if let Some(raw_packets) = &mut self.raw_packets {
            raw_packets.push_back(Box::new(RawPacket::RtpRx(header.clone(), data.to_vec())));
        }

        // Retain the raw wire observation above. Only negotiated receiver
        // metadata can reach the media, RTX and RED forwarding paths.
        if let Some(extensions) = &self.receiver_extensions {
            extensions.filter(&mut header, packet_params.spec().codec.is_audio());
        }

        // Record authenticated wire RTP before logical media de-duplication.
        let transport_cc = if ssrc.is_probe() {
            header.ext_vals.transport_cc
        } else if self.livekit_publisher_twcc.is_some() && packet_params.spec().codec.is_video() {
            Self::publisher_transport_sequence(
                &self.medias, mid, Some(pt), is_repair, &self.exts, &header, buf,
            )
        } else {
            header.ext_vals.transport_cc.filter(|_| {
                self.medias.iter().find(|m| m.mid() == mid)
                    .is_some_and(|m| Self::allows_twcc(m, pt))
            })
        };
        if let Some(transport_cc) = transport_cc {
            if let Some(profile) = &mut self.livekit_publisher_twcc {
                let video_twcc = if ssrc.is_probe() && let Some(enabled) = self.probe_codec_twcc {
                    enabled && self.exts.negotiated_video_id(Extension::TransportSequenceNumber).is_some()
                } else if ssrc.is_probe() {
                    // Direct API streams have no SDP codec table.
                    self.medias.iter().any(|media| {
                        !media.stopped()
                            && media.kind().is_video()
                            && media.direction().is_receiving()
                            && media
                                .remote_extmap()
                                .id_of(Extension::TransportSequenceNumber)
                                .is_some()
                            && self.codec_config.iter().any(|p| {
                                p.fb_transport_cc() && Self::allows_twcc(media, p.pt())
                                    && media.remote_pts().contains(&p.pt())
                            })
                    })
                } else {
                    packet_params.spec().codec.is_video()
                        && (is_repair || packet_params.fb_transport_cc())
                };
                if self.enable_twcc_feedback && video_twcc {
                    profile.record(
                        &mut self.twcc_rx_register,
                        &header,
                        transport_cc,
                        now,
                        max_twcc_report_bytes,
                        &mut self.feedback_tx,
                    );
                }
            } else {
                let prev = self.twcc_rx_register.max_seq();
                let extended = extend_u16(prev.map(|s| *s), transport_cc);
                self.twcc_rx_register.update_seq(extended.into(), now);
            }
        }

        // Original RTPStats ignores pre-start primary padding. Preserve its
        // transport feedback, but do not let it initialize the primary replay
        // register (and suppress a later real packet with this same SN).
        let source_started = stream.receive_traffic.is_started();
        if !is_repair && data.is_empty() && !source_started {
            return;
        }

        // Store largest seen seq_no for the SSRC. This is used in case we get SSRC changes
        // like A -> B -> A. When we go back to A, we must keep the ROC.
        if reset_crypto_roc {
            self.max_rx_seq_lookup.insert(header.ssrc, seq_no);
        } else {
            update_max_seq(&mut self.max_rx_seq_lookup, header.ssrc, seq_no);
        }

        // Transport feedback precedes logical media de-duplication. A fresh
        // RTX packet can carry an already received OSN (including padding),
        // but its new transport sequence still acknowledges real delivery.
        // Commit the outer crypto/RTX register independently of inner media.
        if media_admission.rejected()
            || media_admission.duplicated()
            || (admitted_flow.is_none() && !is_new_wire_packet)
        {
            if is_repair {
                stream.ensure_media_register(true);
                stream.record_arrival(now, &header, clock_rate, true, seq_no, false);
            }
            return;
        }
        if source_restarted {
            // Keep DTLS/SRTP, ICE, SCTP and logical subscription alive. Only
            // this source's packet history, jitter/reorder and NACK state reset.
            stream.reset_detected_source();
            if let Some(media) = self.medias.iter_mut().find(|media| media.mid() == mid) {
                media.reset_depayloaders_for_rid(stream.rid());
            }
            // Before un_rtx the header still names the repair SSRC.
            let primary = stream.ssrc();
            if self.fec.protects(primary) {
                // Go drops the decoder and rebuilds it: repair packets retained against the
                // previous sequence space would recover against the wrong media
                // (`recreateFECDecoderLocked`, buffer_base.go:1077-1085).
                self.fec
                    .push(crate::fec_repair::FecInput::Reset { ssrc: primary });
            }
        }

        // LiveKit BufferBase binds audio feedback to the source codec, not
        // to the existence of an RTX SSRC. Inspect the authenticated outer PT
        // before RED is unwrapped. Occasional plain Opus on a RED source
        // must not turn on a second loss recovery mechanism.
        if publisher_nack && !is_repair && !data.is_empty() && params.spec().codec.is_audio() {
            stream.bind_audio_nack(!is_red && params.fb_nack());
        }
        stream.ensure_media_register(is_repair);
        if !is_repair {
            if let Some(flow) = admitted_flow {
                seq_no = flow.seq.into();
                stream.set_admitted_timestamp(flow.timestamp);
            }
        }
        // Register reception in nack registers.
        let receipt_outer = stream.record_arrival(now, &header, clock_rate, is_repair, seq_no, !data.is_empty());
        // This is the media parser boundary, after TWCC/transport reception.
        // Blank padding still has to acknowledge its transport sequence.
        if is_repair && (data.len() < 2 || !source_started) {
            // A pre-start RTX must not initialize the primary receive/replay
            // register via its OSN. Only the outer repair transport was received.
            return;
        }

        // RED-recovered packets (frame mode) are collected here and delivered after the
        // primary, filling single-packet losses from the next packet's redundancy.
        let mut red_recovered: Vec<(RtpHeader, Arc<[u8]>, SeqNo, MediaTime)> = Vec::new();

        // Capture the full wire payload length before RED unwrapping narrows `data` to the primary
        // block. The sender counts the whole RED-wrapped payload, so receive stats must too.
        let wire_payload_len = data.len();
        let livekit_red = is_red && !is_repair && !self.rtp_mode && self.livekit_red_recovery;

        // RTX packets must be rewritten to be a normal packet. This only changes the
        // the seq_no, however MediaTime might be different when interpreted against the
        // the "main" register.
        let (receipt, data) = if is_repair {
            // Rewrite the header, and strip the resent seq_no prefix from the body.
            let data = stream.un_rtx(&mut header, data, pt);

            // Buffer media sequence/timestamp extension is independent of the
            // authenticated repair transport's SRTP ROC. A recovered OSN must
            // never advance the primary cipher watermark.
            stream.ensure_media_register(false);
            if let Some(flow) = admitted_flow {
                seq_no = flow.seq.into();
                stream.set_admitted_timestamp(flow.timestamp);
            } else {
                seq_no =
                    stream.extend_seq(&header, false, make_max_seq_lookup(&self.max_rx_seq_lookup));
            }

            // Now update the "main" register with the repaired packet info.
            let receipt = stream.record_arrival(now, &header, clock_rate, false, seq_no, !data.is_empty());
            // A publisher that negotiated FlexFEC is reported the loss before the repair, so a
            // retransmission of an already reported sequence number stays lost in its reception
            // report (`buffer_base.go:919-925`). Publishers without FlexFEC keep the
            // loss-after-repair caliber. The charge happens before the empty payload is dropped,
            // as it does in the reference.
            if receipt.hole_fill
                && self.fec.negotiated_mids.as_ref().map_or_else(
                    || self.fec.protects(header.ssrc),
                    |mids| mids.contains(&stream.mid()),
                )
            {
                stream.charge_repair_as_loss();
            }
            // Even an OSN-only repair changes the publisher-to-bucket mapping.
            if receipt.is_new_packet
                && logical_rtp_bytes <= MAX_BUFFERED_RTP_BYTES
                && self.fec.protects(header.ssrc)
                && self.fec.accepts_mid(Some(mid))
            {
                self.fec.push_rtx(
                    header.ssrc,
                    header.sequence_number,
                    data.is_empty(),
                    stream.video_source_capacity(),
                );
            }
            // Original Buffer counts an initialized OSN-only repair but drops
            // its empty payload before delivery, in frame and RTP modes alike.
            if data.is_empty() {
                return;
            }
            (receipt, data)
        } else if is_red && !self.rtp_mode {
            // Go admits a carrier to the publisher bucket before RedPrimaryReceiver
            // sees it. Preserve wire reception, but do not consume recovery slots
            // or advance the primary timestamp with an undeliverable packet.
            if publisher_nack && logical_rtp_bytes > MAX_BUFFERED_RTP_BYTES {
                if self.livekit_red_recovery && receipt_outer.is_new_packet {
                    stream.reject_red_carrier(seq_no);
                }
                return;
            }
            // BufferBase tracks the outer payload before RED decoding. A
            // malformed carrier still advances the head for late padding,
            // and a nonempty wrapper with an empty primary is not padding.
            if livekit_red && receipt_outer.is_new_packet {
                stream.observe_red_carrier(now, seq_no, data.is_empty());
            }
            // Frame mode: RED rides the main SSRC/seq. Decode to the primary (Opus) payload
            // and rewrite the header PT; drop the packet if the RED structure is malformed.
            // Like Go, count an authenticated carrier in the recovery window
            // even when its RED headers cannot be decoded.
            let depth = self
                .livekit_red_recovery
                .then(|| stream.livekit_red_depth(seq_no));
            let Some(un) = un_red(&mut header, data, pt) else {
                return;
            };
            for (distance, b) in red_same_pt_blocks(&un.redundant, *pt, depth.is_some()) {
                // Skip recovery (rather than inject a bad timestamp) if the offset somehow
                // exceeds the primary's extended media time.
                let Some(numer) = receipt_outer
                    .time
                    .numer()
                    .checked_sub(b.timestamp_offset as u64)
                else {
                    continue;
                };
                // LiveKit uses block order for sequence numbers, leaving
                // timestamp offsets independent of Opus packet duration.
                let missing = match depth {
                    Some(limit) if distance <= limit => stream.red_missing_at(seq_no, distance),
                    Some(_) => None,
                    None => stream.red_locate_seq(seq_no, numer),
                };
                let Some(rec_seq) = missing else {
                    continue;
                };
                // Mark it so the seq is neither NACKed nor recovered again from a later packet.
                // It is not counted as received (it was lost on the wire), so reception reports
                // still carry the real loss.
                if self.livekit_red_recovery && !stream.admit_red_primary(rec_seq, numer) {
                    continue;
                }
                stream.mark_red_recovered(rec_seq, numer);

                let rec_time = MediaTime::new(numer, clock_rate);
                let mut rec_header = header.clone();
                rec_header.sequence_number = *rec_seq as u16;
                rec_header.timestamp = numer as u32;
                // RFC 2198: the marker bit is not carried for redundant blocks. Clearing it also
                // stops a recovered (historical) audio frame being seen as a start-of-talkspurt.
                rec_header.marker = false;
                // RFC 2198 carries no extensions for redundant blocks. LiveKit's
                // RedPrimaryReceiver copies the carrier ExtPacket capture stamp
                // while replacing the RTP packet. Never repeat audio level or TWCC.
                rec_header.ext_vals = ExtensionValues::default();
                if self.livekit_red_recovery {
                    crate::media::CaptureStamp::apply(
                        crate::media::CaptureStamp::read(&header.ext_vals),
                        &mut rec_header.ext_vals,
                    );
                    rec_header
                        .ext_vals
                        .user_values
                        .set(crate::media::RedRecovered);
                }
                red_recovered.push((rec_header, Arc::from(b.payload), rec_seq, rec_time));
            }
            if self.livekit_red_recovery
                && !stream.admit_red_primary(seq_no, receipt_outer.time.numer())
            {
                // Preserve the original RED carrier. Only the Opus leg skips
                // this primary, even if the jitter buffer changes its order.
                header.ext_vals.user_values.set(crate::media::RedPrimaryRejected);
            }
            (receipt_outer, un.primary)
        } else {
            // This is not RTX, the outer seq and time is what we use. The first
            // stream.update will have updated the main register.
            (receipt_outer, data)
        };

        // Probe packets (SSRC 0) contain only padding, no real media to process
        if ssrc.is_probe() {
            return;
        }

        // Go checks bucket capacity after RTPStats and NACK processing.
        // Even an unbufferable primary can complete a pending FEC window.
        if publisher_nack && logical_rtp_bytes > MAX_BUFFERED_RTP_BYTES {
            if let Some((ssrc, wire)) = fec_media {
                self.fec.push_media(ssrc, wire, stream.video_source_capacity());
            }
            return;
        }

        // For RED (frame mode) `data` is now just the unwrapped primary; count the full RED wire
        // payload instead so receive accounting matches the sender's byte count.
        let rx_bytes = if is_red && !self.rtp_mode {
            wire_payload_len
        } else {
            data.len()
        };
        self.media_bytes_rx += rx_bytes as u64;

        // One-shot conversion to Arc<[u8]>: a single allocation that copies
        // only the trimmed payload bytes out of the SRTP scratch buffer.
        let payload: Arc<[u8]> = Arc::from(data);

        let packet_params = if self.video_packet_events && admitted_flow.is_some_and(|f| !f.in_order) {
            video_parser_params(&self.codec_config, packet_params, stream.receive_traffic.active_payload_type())
        } else {
            packet_params
        };
        // Keep wire statistics for rejected layers, but exclude them from
        // the cumulative counter sampled by the SFU activity tracker.
        let supported = !self.video_packet_events
            || supported_sfu_layer(
                packet_params.spec().codec,
                &payload,
                &mut header,
                self.video_admission,
                self.rtp_stream_restart_detection.then_some(now),
                &mut stream.receive_traffic.descriptor_state,
            );
        let mut packet = stream.handle_rtp(
            now, header, payload, seq_no, receipt.time, rx_bytes, supported,
        );
        // BufferBase inserts before maybeGrowBucket. The packet completing
        // a rate sample must still evict entries using the old capacity.
        let fec_capacity = stream.video_source_capacity();
        if receipt.is_new_packet && !livekit_red {
            stream.observe_source_packet(now, &packet);
        }
        if self.forwarding_timing_enabled {
            packet
                .header
                .ext_vals
                .user_values
                .set(crate::media::ForwardingPacketMeta(admitted_flow.map(
                    |flow| crate::media::ForwardingPacket {
                        sequence: flow.seq,
                        spatial: None,
                        temporal: None,
                        extension_index: 0,
                        received: now,
                        out_of_order: !flow.in_order,
                        // Codec assembly is real work, not prebinding replay.
                        buffered: false,
                    },
                )));
        }

        // Retain reception statistics and FlexFEC input even when the SFU
        // cannot forward the layer. RTX has already been unwrapped here.
        if supported
            && receipt.is_new_packet
            && observes_packet(
                self.video_packet_events,
                self.all_video_packet_events,
                packet_params.spec().codec,
            )
        {
            self.pending_media_packets.push_back(crate::media::MediaPacket {
                source_id: stream.receive_traffic.source_id(),
                received_out_of_order: admitted_flow.is_some_and(|flow| !flow.in_order),
                logical_rtp_bytes,
                mid,
                rid: stream.rid(),
                params: packet_params,
                packet: Box::new(packet.clone()),
            });
        }
        if self.rtp_mode {
            // In RTP mode, we store the packet temporarily here for the next poll_output().
            // However only if this is a packet not seen before. This filters out spurious
            // resends for padding.
            if receipt.is_new_packet {
                self.pending_packet = Some(packet);
            }
        } else {
            // Leave an empty sequence placeholder so the jitter buffer
            // does not hold the next valid picture for a nonexistent loss.
            if !supported {
                packet.payload = Arc::from([]);
            }
            // In non-RTP mode, we let the Media use a Depayloader.
            // unwrap is fine because mid_and_ssrc_for_header guarantees it.
            let media = self.medias.iter_mut().find(|m| m.mid() == mid).unwrap();
            let outage_primary = self.resume_opus_after_outage
                && !is_repair
                && !is_red
                && receipt.is_new_packet
                && !packet.payload.is_empty();
            if packet_params.pt() != pt {
                packet.header.payload_type = packet_params.pt();
            }
            media.depayload(
                stream.receive_source_id(),
                stream.rid(),
                packet,
                if packet_params.spec().codec == crate::format::Codec::Vp9 {
                    logical_rtp_bytes
                } else {
                    0
                },
                self.reordering_size_audio,
                self.reordering_size_video,
                outage_primary,
                &self.codec_config,
            );
        }

        // Deliver any RED-recovered packets (frame mode only) through the same depayload
        // path. The jitter buffer orders them and dedups against any later real arrival.
        for (rec_header, rec_payload, rec_seq, rec_time) in red_recovered {
            // make_rtp_packet (not handle_rtp): recovered packets must not inflate RX stats.
            let rec_packet =
                stream.make_rtp_packet(now, rec_header, rec_payload, rec_seq, rec_time);
            let media = self.medias.iter_mut().find(|m| m.mid() == mid).unwrap();
            media.depayload(
                stream.receive_source_id(),
                stream.rid(),
                rec_packet,
                0,
                self.reordering_size_audio,
                self.reordering_size_video,
                false,
                &self.codec_config,
            );
        }

        // Media arrivals feed the FlexFEC decoder after ingestion, exactly like Go: the packet
        // is already in the bucket and counted before `attemptRecovery` runs
        // (buffer_base.go:826-834). A packet rejected above never reaches this line, which
        // matches Go feeding duplicates too: the decoder's own state only moves on a new
        // sequence number.
        if let Some((ssrc, wire)) = fec_media {
            self.fec.push_media(ssrc, wire, fec_capacity);
        }
    }

    fn handle_rtcp(&mut self, now: Instant, buf: &[u8]) -> Option<()> {
        let srtp: &mut SrtpContext = self.srtp_rx.as_mut()?;
        let mut unprotected = srtp.unprotect_rtcp(buf)?;

        // Validate the whole authenticated datagram before *any* native RTCP
        // dispatch, including REMB, repeated NACK, TWCC, stats and raw events.
        // The optional application policy is independent of native GCC.
        if self
            .rtcp_admission
            .is_some_and(|admit| !admit(&unprotected))
        {
            return None;
        }
        if let Some(admit) = self.rtcp_packet_admission {
            retain_rtcp_packets(&mut unprotected, admit)?;
        }
        if let Some(observer) = &mut self.send_side_observer {
            observer.report(now, &unprotected);
        }
        if self.downtrack_dlrr {
            Rtcp::read_packet_with_xr(&unprotected, &mut self.feedback_rx, self.require_fir_media_ssrc, self.pion_nack_framing, |ssrc, blocks| {
                let Some(last_rr_time) = first_rrtr_stamp(blocks) else { return };
                if self.streams.stream_tx(&ssrc).is_none()
                    || self.feedback_tx.len() >= MAX_PENDING_RRTRS
                {
                    return;
                }
                self.feedback_tx.push_back(Rtcp::ExtendedReport(ExtendedReport {
                    ssrc,
                    blocks: vec![ReportBlock::Dlrr(Dlrr {
                        items: vec![DlrrItem { ssrc, last_rr_time, last_rr_delay: 0 }],
                    })],
                }));
            });
        } else if self.require_fir_media_ssrc || self.pion_nack_framing {
            Rtcp::read_packet_with_xr(
                &unprotected,
                &mut self.feedback_rx,
                self.require_fir_media_ssrc,
                self.pion_nack_framing,
                |_, _| {},
            );
        } else {
            Rtcp::read_packet(&unprotected, &mut self.feedback_rx);
        }
        // MediaTrack routes DLRR by the publisher's XR sender SSRC.
        // The inner SSRC identifies the reporter, not the published track.
        if self.streams.publisher_nack {
            for packet in &self.feedback_rx {
                if let Rtcp::ExtendedReport(xr) = packet
                    && let Some(stream) = self.streams.stream_rx(&xr.ssrc)
                {
                    // A retained SSRC can still authenticate after renegotiation.
                    // Its DLRR must not disable participant RTT for the live MID.
                    if !Streams::reportable_rx(stream, &self.medias) {
                        continue;
                    }
                    stream.publisher_xr(now, &xr.blocks);
                    if stream.has_publisher_xr() {
                        let mid = stream.mid();
                        self.streams.mark_publisher_xr(mid);
                    }
                }
            }
        }
        let mut need_configure_pacer = false;

        if let Some(raw_packets) = &mut self.raw_packets {
            for fb in &self.feedback_rx {
                raw_packets.push_back(Box::new(RawPacket::RtcpRx(fb.clone())));
            }
        }

        // Pion delivers each RTCP member separately. Start a new batch at
        // each RR so it sees preceding NACKs and emits its own RTT changes.
        // Native sessions retain compound dispatch.
        while !self.feedback_rx.is_empty() {
            let mut len = self.feedback_rx.len();
            if self.rtcp_packet_admission.is_some() {
                len = self.feedback_rx.iter().skip(1)
                    .position(|packet| matches!(packet, Rtcp::ReceiverReport(_)))
                    .map_or(len, |i| i + 1);
            }
            need_configure_pacer |= self.dispatch_feedback_batch(now, len);
        }

        // Not in the above if due to lifetime issues, still okay because the method
        // doesn't do anything when BWE isn't configured.
        if need_configure_pacer {
            self.configure_pacer();
        }

        Some(())
    }

    fn dispatch_feedback_batch(&mut self, now: Instant, len: usize) -> bool {
        let mut need_configure_pacer = false;
        // Original DownTrack.handleRTCP consumes ReceiverReport packets only,
        // not report blocks piggybacked on SenderReport. Native RtcpFb erases
        // that origin for transport statistics, so preserve it for this owner.
        let receiver_reports = if self.receiver_report_rtt_enabled || self.fec_egress.has_report_consumer() {
            self.feedback_rx
                .iter()
                .take(len)
                .filter_map(|packet| match packet {
                    Rtcp::ReceiverReport(report) => {
                        Some(report.reports.iter().copied().collect::<Vec<_>>())
                    }
                    _ => None,
                })
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };

        // A leading RR snapshots counters before any later NACK in this batch.
        let mut deferred_nacks = Vec::new();
        for fb in RtcpFb::from_rtcp(self.feedback_rx.drain(..len), self.require_fir_media_ssrc) {
            if self.remote_feedback_enabled
                && let RtcpFb::Remb(report) = fb
            {
                // Preserve the actual full identity; old dispatch used only first
                // SSRC and could discard a valid RTX-only/subset report.
                if self.pending_receiver_estimates.len() >= 256 {
                    self.pending_receiver_estimates.pop_front();
                    self.receiver_estimate_drops = self.receiver_estimate_drops.saturating_add(1);
                }
                self.pending_receiver_estimates.push_back((
                    Bitrate::from(report.bitrate as f64),
                    report.ssrcs,
                    crate::receiver_report_rtt::next_source_id(),
                ));
                continue;
            }
            if let RtcpFb::AppSpecificFeedback(asf) = fb {
                self.pending_app_feedback = Some(AppSpecificFeedback {
                    sender_ssrc: asf.sender_ssrc,
                    media_ssrc: asf.media_ssrc,
                    payload: asf.payload,
                });
                continue;
            }

            if let RtcpFb::Twcc(twcc) = fb {
                trace!("Handle TWCC: {:?}", twcc);
                let maybe_records = self.twcc_tx_register.apply_report(twcc, now);

                if let (Some(maybe_records), Some(bwe)) = (maybe_records, &mut self.bwe) {
                    bwe.update(maybe_records, now);
                }
                need_configure_pacer = true;

                // The funky thing about TWCC reports is that they are never stapled
                // together with other RTCP packet. If they were though, we want to
                // handle more packets.
                continue;
            }

            if let RtcpFb::Rrtr((rrtr, ssrc)) = fb {
                if self.downtrack_dlrr {
                    continue;
                }
                // DLRR responder (RFC 3611 §4.5): store the remote's RRTR so we can
                // reply with a DLRR, letting the remote compute RTT.
                let lrr = (rrtr.ntp_time.as_ntp_64() >> 16) as u32;
                let entry = LastRrtr {
                    lrr,
                    received_at: now,
                };

                // Update in place if this SSRC is already pending (preserves queue order).
                if let Some(existing) = self.pending_rrtrs.iter_mut().find(|(s, _)| *s == ssrc) {
                    existing.1 = entry;
                } else {
                    // Cap at 300 entries; drop the oldest if full.
                    if self.pending_rrtrs.len() >= MAX_PENDING_RRTRS {
                        self.pending_rrtrs.pop_front();
                    }
                    self.pending_rrtrs.push_back((ssrc, entry));
                }
                continue;
            }

            if self.streams.publisher_nack && matches!(fb, RtcpFb::DlrrItem(_)) {
                continue;
            }
            if fb.is_for_rx() {
                let Some(stream) = self.streams.stream_rx(&fb.ssrc()) else {
                    continue;
                };
                // Sender reports feed both media timestamps and LSR/DLSR.
                // Retained transport state does not own the negotiated clock.
                if matches!(fb, RtcpFb::SenderInfo(_))
                    && !Streams::reportable_rx(stream, &self.medias)
                {
                    continue;
                }
                stream.handle_rtcp(now, fb);
            } else {
                let Some(stream) = self.streams.stream_tx(&fb.ssrc()) else {
                    // Only reception reports acknowledge the repair SSRC. Never
                    // redirect a NACK or keyframe request to its primary stream.
                    if let RtcpFb::ReceptionReport(report) = &fb
                        && let Some(owner) = self.streams.streams_tx()
                            .find(|s| s.rtx() == Some(report.ssrc))
                    {
                        owner.handle_rtcp(now, fb);
                    }
                    continue;
                };
                if let RtcpFb::Nack(_, reports) = &fb {
                    // Go DownTrack counts every requested SN, including repeated
                    // requests, not one count per RTCP feedback packet.
                    let count = reports
                        .iter()
                        .map(|entry| 1 + entry.blp.count_ones() as u64)
                        .sum::<u64>();
                    if receiver_reports.is_empty() {
                        stream.playout_nack(count);
                    } else {
                        deferred_nacks.push((stream.ssrc(), count));
                    }
                    self.node_traffic.nacks_received =
                        self.node_traffic.nacks_received.saturating_add(count);
                }
                stream.handle_rtcp(now, fb);
            }
        }

        for reports in receiver_reports {
            let mut report_losses: Vec<crate::ReceiverReportLoss> = Vec::new();
            for report in reports {
                if let Some(stream) = self.streams.stream_tx(&report.ssrc) {
                    if stream.ssrc() != report.ssrc {
                        continue;
                    }
                    if self.receiver_report_rtt_enabled {
                        stream.observe_receiver_report_rtt(now, report);
                    }
                    // Snapshot the primary sender's RTT after this block, before the next
                    // report can update it. Watched flows also collect loss while disabled.
                    if self.fec_egress.wants_reports(report.ssrc) {
                        if self.receiver_report_counters.len() >= MAX_RECEIVER_REPORT_COUNTERS {
                            self.receiver_report_counters.pop_front();
                        }
                        let counters = crate::ReceiverReportCounters {
                            mid: stream.mid(),
                            ssrc: report.ssrc,
                            extended_highest: report.max_seq,
                            cumulative_lost: report.packets_lost,
                            rtt_ms: stream.receiver_report_rtt_ms(),
                            received_at: now,
                        };
                        self.receiver_report_counters
                            .push_back((stream.receiver_report_source_id(), counters));
                    }
                    if !self.receiver_report_rtt_enabled {
                        continue;
                    }
                    // RTT change/LSR gates must not erase loss feedback. Bind to the
                    // real primary SSRC, retaining its current logical lifetime.
                    let sample = crate::ReceiverReportLoss {
                        source_id: stream.receiver_report_source_id(),
                        received_at: now,
                        mid: stream.mid(),
                        ssrc: *report.ssrc,
                        fraction_lost: report.fraction_lost,
                    };
                    // Fixed DownTrack filters each real RR to its primary SSRC,
                    // then MediaLossProxy takes max across that RR's valid blocks
                    // BEFORE its strict one-second callback. Preserve this cohort;
                    // the first low block cannot consume the callback prematurely.
                    if let Some(existing) = report_losses
                        .iter_mut()
                        .find(|old| old.ssrc == sample.ssrc && old.source_id == sample.source_id)
                    {
                        existing.fraction_lost = existing.fraction_lost.max(sample.fraction_lost);
                    } else {
                        report_losses.push(sample);
                    }
                } else if self.receiver_report_rtt_enabled
                    && let Some(owner) = self.streams.streams_tx()
                        .find(|s| s.rtx() == Some(report.ssrc))
                {
                    // Only actual RR blocks contribute to the downtrack loss window.
                    owner.observe_repair_report(report);
                }
            }
            self.receiver_report_loss.extend(report_losses);
        }

        for (ssrc, count) in deferred_nacks {
            if let Some(stream) = self.streams.stream_tx(&ssrc) {
                stream.playout_nack(count);
            }
        }

        // DownTrack.handleRTCP reports at most one final changed RTT per
        // sender for this batch, after processing all RR blocks.
        for stream in self.streams.streams_tx() {
            if let Some(sample) = stream.take_receiver_report_rtt() {
                if self.receiver_report_rtt_enabled {
                    self.receiver_report_rtt.push_back(sample);
                }
            }
        }

        need_configure_pacer
    }

    pub fn poll_event(&mut self) -> Option<Event> {
        if let Some(event) = self
            .send_side_observer
            .as_mut()
            .and_then(|observer| observer.poll())
        {
            return Some(Event::SendSideFeedback(event));
        }
        #[cfg(feature = "_internal_test_exports")]
        {
            if let Some(probe) = self.pending_probe.take() {
                return Some(Event::Probe(probe));
            }
        }

        let can_probe =
            self.bwe.is_some() && self.srtp_tx.is_some() && self.probe_media().is_some();
        if let Some(bwe) = &mut self.bwe {
            // Drain estimates even while unavailable so they cannot be delivered later.
            let estimate = bwe.poll_estimate();
            let estimate = match (can_probe, self.bwe_last_event) {
                (false, Some((last, true))) => Some(last),
                (false, _) => None,
                (true, Some((_, true))) => estimate,
                (true, _) => bwe.last_estimate(),
            };
            if let Some(estimate) = estimate {
                self.bwe_last_event = Some((estimate, can_probe));
                let kind = BweKind::Twcc {
                    estimate,
                    can_probe,
                };
                return Some(Event::EgressBitrateEstimate(kind));
            }
        }

        // If we're not ready to flow media, don't send any events.
        if !self.ready_for_srtp() {
            return None;
        }

        if let Some(raw_packets) = &mut self.raw_packets {
            if let Some(p) = raw_packets.pop_front() {
                return Some(Event::RawPacket(p));
            }
        }

        if let Some(feedback) = self.pending_app_feedback.take() {
            return Some(Event::AppSpecificFeedback(feedback));
        }

        // This must be before pending_packet.take() since we need to emit the unpaused event
        // before the first packet causing the unpause.
        if let Some(paused) = self.streams.poll_stream_paused(&self.medias) {
            return Some(Event::StreamPaused(paused));
        }

        // A queued packet can outlive its negotiated layer. Check the
        // receive lifetime too for media events carrying a source ID.
        while let Some(packet) = self.pending_media_packets.pop_front() {
            if let Some(stream) = self.streams.stream_rx(&packet.packet.header.ssrc)
                && stream.receive_source_id() == packet.source_id
                && Streams::reportable_rx(stream, &self.medias)
            {
                return Some(Event::MediaPacket(packet));
            }
        }
        if self.rtp_mode
            && let Some(packet) = self.pending_packet.take()
            && let Some(stream) = self.streams.stream_rx(&packet.header.ssrc)
            && Streams::reportable_rx(stream, &self.medias)
        {
            return Some(Event::RtpPacket(packet));
        }

        if let Some(req) = self.streams.poll_keyframe_request() {
            return Some(Event::KeyframeRequest(req));
        }

        if let Some(report) = self.streams.poll_sender_feedback(&self.medias) {
            return Some(Event::SenderFeedback(report));
        }

        while let Some((estimate, ssrcs, next_source)) = self.pending_receiver_estimates.pop_front() {
            // REMB is one aggregate estimate. Never rewrite its target list or
            // let a newly bound primary/RTX sender claim a queued estimate.
            if next_source != crate::receiver_report_rtt::next_source_id()
                && self.streams.streams_tx().any(|stream| {
                    stream.receiver_report_source_id() >= next_source
                        && (ssrcs.contains(&*stream.ssrc())
                            || stream.rtx().is_some_and(|rtx| ssrcs.contains(&*rtx)))
                })
            {
                continue;
            }
            return Some(Event::EgressBitrateEstimate(BweKind::ReceiverEstimate {
                estimate,
                ssrcs,
            }));
        }
        if let Some((mid, bitrate)) = self.streams.poll_remb_request() {
            return Some(Event::EgressBitrateEstimate(BweKind::Remb {
                estimate: bitrate,
                mid,
            }));
        }

        for media in &mut self.medias {
            if media.need_open_event {
                media.need_open_event = false;

                return Some(Event::MediaAdded(MediaAdded {
                    mid: media.mid(),
                    kind: media.kind(),
                    direction: media.direction(),
                    simulcast: media.simulcast().map(|s| s.clone().into()),
                }));
            }

            if media.need_changed_event {
                media.need_changed_event = false;
                return Some(Event::MediaChanged(MediaChanged {
                    mid: media.mid(),
                    direction: media.direction(),
                }));
            }
        }

        None
    }

    pub fn poll_event_fallible(&mut self, now: Instant) -> Result<Option<Event>, RtcError> {
        // Not relevant in rtp_mode, where the packets are picked up by poll_event().
        if self.rtp_mode {
            return Ok(None);
        }

        for media in &mut self.medias {
            let timeout = if media.kind().is_video() {
                self.reordering_timeout_video
            } else {
                self.reordering_timeout_audio
            };
            if let Some(e) = media.poll_sample(&self.codec_config, now, timeout)? {
                return Ok(Some(Event::MediaData(e)));
            }
        }

        Ok(None)
    }

    fn ready_for_srtp(&self) -> bool {
        self.srtp_rx.is_some() && self.srtp_tx.is_some()
    }

    pub fn poll_datagram(&mut self, now: Instant) -> Option<net::DatagramSend> {
        self.remote_padding.expire(now);
        // Time must have progressed forward from start value.
        if now == already_happened() {
            return None;
        }

        let x = if self.rtp_closing {
            self.poll_feedback(now)
        } else {
            None.or_else(|| self.poll_feedback(now))
                .or_else(|| self.poll_fec_repair(now))
                .or_else(|| self.poll_packet(now))
                .or_else(|| self.poll_remote_padding(now))
        };

        if let Some(x) = &x {
            // In RTP mode we trust the API user feeds the RTP packet sizes they
            // need for the MTU they are targeting. This warning is only for when
            // str0m does the RTP packetization.
            if !self.rtp_mode && x.len() > self.mtu_warn() {
                warn!("RTP above MTU {}: {}", self.mtu_warn(), x.len());
            }
        }

        x
    }

    /// To be called in lieu of [`Self::poll_datagram`] when the owner is not in a position to transmit any
    /// generated feedback, and thus such feedback should be dropped.
    pub fn clear_feedback(&mut self) {
        self.feedback_rx.clear();
        self.feedback_tx.clear();
    }

    pub fn close_rtp(&mut self) {
        if self.rtp_closing {
            return;
        }

        self.rtp_closing = true;
        if let Some(active) = self.remote_padding.observation() {
            self.remote_padding.cancel(active.id);
        }
        self.clear_feedback();
        self.streams.reset_send_buffers();

        for reports in ReportList::lists_from_iter(self.streams.local_sender_ssrcs()) {
            self.feedback_tx
                .push_back(Rtcp::Goodbye(Goodbye { reports }));
        }
    }

    pub fn is_rtp_closed(&self) -> bool {
        self.rtp_closing && self.feedback_tx.is_empty()
    }

    fn poll_feedback(&mut self, now: Instant) -> Option<net::DatagramSend> {
        if self.feedback_tx.is_empty() {
            return None;
        }

        // Round to nearest multiple of 4 bytes.
        let encryptable_mtu: usize = (self.mtu() - SRTCP_OVERHEAD) & !3;
        assert!(encryptable_mtu % 4 == 0);

        let mut data = vec![0_u8; encryptable_mtu];

        let mut raw_packets = self.raw_packets.as_mut();
        let twcc_register = &mut self.twcc_rx_register;
        let output = move |fb| {
            if let Rtcp::Twcc(report) = &fb {
                twcc_register.observe_emitted(report, now);
            }
            if let Some(raw_packets) = &mut raw_packets {
                raw_packets.push_back(Box::new(RawPacket::RtcpTx(fb)));
            }
        };

        let len = Rtcp::write_packet(
            &mut self.feedback_tx, &mut data, self.streams.publisher_nack, output,
        );

        if len == 0 {
            return None;
        }

        data.truncate(len);

        let srtp = self.srtp_tx.as_mut()?;
        let protected = srtp.protect_rtcp(&data);

        assert!(
            protected.len() < self.mtu(),
            "Encrypted SRTCP should be less than MTU"
        );

        Some(protected.into())
    }

    fn poll_packet(&mut self, now: Instant) -> Option<DatagramSend> {
        self.srtp_tx.as_ref()?;
        // Figure out which, if any, queue to poll
        // The cluster_id is captured by the pacer at poll time, before register_send() might clear it
        let (midrid, cluster_id) = self.pacer.poll_queue()?;
        self.poll_packet_on(now, midrid, cluster_id, false)
    }

    fn poll_packet_on(
        &mut self,
        now: Instant,
        midrid: MidRid,
        cluster_id: Option<crate::rtp_::TwccClusterId>,
        independent_padding: bool,
    ) -> Option<DatagramSend> {
        let srtp_tx = self.srtp_tx.as_mut()?;
        let stream = self.streams.stream_tx_by_midrid(midrid)?;
        let Some(media) = self.medias.iter().find(|m| m.mid() == stream.mid()) else {
            trace!("Pacer pointed to mid {} which has no media", midrid.mid());
            return None;
        };
        let buf = &mut self.poll_packet_buf;
        let twcc_seq = self.twcc;

        let params = &self.codec_config;
        let exts = media.send_extmap();
        stream.retained_opus_nack = media.retained_opus_nack;
        stream.send_abs_time = self.send_abs_time;
        stream.interceptor_twcc = self.interceptor_twcc;
        stream.abs_send_time_clock = self.abs_send_time_clock;

        // TWCC might not be enabled for this m-line. Firefox do use TWCC, but not
        // for audio. This is indiciated via the SDP.
        let bwe_participating = stream.bwe_participating();
        let twcc_enabled = self.send_transport_cc
            && bwe_participating
            && exts.id_of(Extension::TransportSequenceNumber).is_some();
        let twcc = twcc_enabled.then_some(&mut self.twcc);

        let replay = independent_padding && self.remote_padding.replaying();
        let receipt = if replay {
            let batch = self.remote_padding.replay.as_mut()?;
            if *stream.ssrc() != batch.source {
                return None;
            }
            let original = batch.sequences.pop_front()?;
            stream.poll_packet_inner(
                now, exts, twcc, params, buf, None, Some(original.into()), Some(&media.remote_rtx),
            )?
        } else if independent_padding {
            let primary = self.remote_padding.is_burst() && (stream.rtx().is_none()
                || !stream.padding_pt().is_some_and(|pt| media.remote_rtx.contains(&pt)));
            stream.poll_independent_padding(
                primary, self.remote_padding.packet_limit.is_some(), now, exts, twcc, params, buf,
            )?
        } else {
            let remote_rtx = (!media.remote_pts().is_empty()).then_some(media.remote_rtx.as_slice());
            stream.poll_packet_inner(now, exts, twcc, params, buf, None, None, remote_rtx)?
        };

        let PacketReceipt {
            binding_bytes,
            retired,
            predates_fec,
            header,
            seq_no,
            is_padding,
            is_retransmission,
            payload_size,
        } = receipt;

        trace!(payload_size, is_padding, "Poll RTP: {:?}", header);

        #[cfg(feature = "_internal_dont_use_log_stats")]
        {
            let kind = if is_padding { "padding" } else { "media" };

            crate::log_stat!("PACKET_SENT", header.ssrc, payload_size, kind);
        }

        if !independent_padding && let Some(raw_packets) = &mut self.raw_packets {
            raw_packets.push_back(Box::new(RawPacket::RtpTx(header.clone(), buf.clone())));
        }

        let primary = header.ssrc == stream.ssrc() && !is_retransmission;
        let plain_size = buf.len();
        // Go attaches an encoder only to forwarded media. Decoder flushes
        // remain primary RTP for statistics but do not create repair groups.
        if primary
            && !retired
            && !is_padding
            && !predates_fec
            && self.fec_egress.protects(header.ssrc)
            && header
                .ext_vals
                .user_values
                .get::<crate::streams::DecoderFlush>()
                .is_none()
        {
            self.fec_egress.push_media(
                crate::fec_egress::FecSendSample {
                    key_frame: header.ext_vals.user_values.get::<crate::FecKeyFrame>().is_some(),
                    ssrc: header.ssrc,
                    seq: header.sequence_number,
                    wire: buf[..plain_size].to_vec(),
                },
                midrid,
            );
        }
        let pion_payload_size =
            plain_size
                .saturating_sub(header.header_len)
                .saturating_sub(if header.has_padding {
                    usize::from(buf.last().copied().unwrap_or(0))
                } else {
                    0
                });
        let protected = srtp_tx.protect_rtp(buf, &header, *seq_no);

        if independent_padding
            && (protected.len() > self.remote_padding.packet_bound()
                || protected.len() as u64 > self.remote_padding.remaining())
        {
            self.remote_padding
                .stop(crate::PaddingStatus::EncodingLimit);
            self.twcc = twcc_seq;
            return None;
        }
        if independent_padding && let Some(raw_packets) = &mut self.raw_packets {
            raw_packets.push_back(Box::new(RawPacket::RtpTx(header.clone(), buf.clone())));
        }

        if !header.ssrc.is_probe() {
            let rtx_prefix = if is_retransmission && header.ssrc != stream.ssrc() {
                2
            } else {
                0
            };
            self.node_traffic.send_rtp(
                plain_size.saturating_sub(rtx_prefix),
                is_retransmission,
                is_padding,
            );
        }
        self.rtp_output_started = true;
        // The pacer observes the packet at serialization. A queued input
        // can predate this send by an entire probe interval.
        let sent_at = bwe_send_time(&header.ext_vals, self.twcc_send_clock, now);
        if let Some(at) = header.ext_vals.abs_send_time {
            self.last_abs_send_time = Some(at);
        }
        if header.ext_vals.abs_send_time.is_some() || header.ext_vals.transport_cc.is_some() {
            self.last_bwe_output = Some(sent_at);
        }
        let sent = crate::SendSidePacket {
            at: sent_at,
            sequence: header.sequence_number,
            ssrc: *header.ssrc,
            header_bytes: header.header_len,
            payload_bytes: pion_payload_size,
            packet_bytes: plain_size,
            binding_bytes,
            is_audio: media.kind() == crate::media::MediaKind::Audio,
            is_padding,
            is_rtx: is_retransmission,
            is_probe_rtx: replay,
            twcc_negotiated: twcc_enabled,
            transport_sequence: header.ext_vals.transport_cc,
        };
        if let Some(observer) = &mut self.send_side_observer {
            observer.push(crate::SendSideFeedback::Sent(sent));
        }
        // Go writeDroppedSlotPadding updates RTPStatsSender but carries no
        // probe cluster ID. Reserve the sequence without advancing probe time.
        if self.remote_feedback_enabled && !retired && sent.is_dropped_slot() {
            if primary {
                stream.observe_dropped_slot(*seq_no);
            }
        } else if self.remote_feedback_enabled && !retired {
            stream.observe_remote_output(
                *seq_no,
                sent.pacer_bytes(),
                primary,
                is_padding,
                sent_at,
            );
            if replay {
                stream.mark_probe_rtx(sent.pacer_bytes());
            }
        }
        if independent_padding && let Some(batch) = self.remote_padding.replay.as_mut() {
            batch.sent_on_source = true;
            batch.remaining = batch.remaining.saturating_sub(sent.pacer_bytes() as u64);
        }

        // Validation budgets and measures the same actually protected datagram
        // bytes. Preserve payload-byte pacing for ordinary Google probes/media.
        let validation = self
            .bwe
            .as_ref()
            .is_some_and(|bwe| bwe.is_validation_cluster(cluster_id));
        let paced_bytes = if validation {
            protected.len()
        } else {
            payload_size
        };
        if independent_padding {
            self.remote_padding.sent(now, protected.len());
        } else {
            self.observe_paced_packet(now, paced_bytes, twcc_seq);
            self.pending_media_write = Some((now, paced_bytes, midrid));
        }

        if twcc_enabled {
            if validation && let (Some(id), Some(bwe)) = (cluster_id, self.bwe.as_mut()) {
                bwe.on_validation_sent(id, twcc_seq, now);
            }
            let packet_id = if let Some(cluster) = cluster_id {
                TwccPacketId::with_cluster(twcc_seq, cluster)
            } else {
                TwccPacketId::new(twcc_seq)
            };
            self.twcc_tx_register.register_seq_with_packet_size(
                packet_id,
                now,
                payload_size,
                protected.len(),
            );
        }

        // Update BWE subsystem
        if bwe_participating && let Some(bwe) = self.bwe.as_mut() {
            bwe.on_media_sent(payload_size.into(), is_padding, now);
        }

        if !is_padding && !header.ssrc.is_probe() {
            self.media_bytes_tx += payload_size as u64;
        }

        Some(protected.into())
    }

    // Go records probe progress before WriteRTP, even on failure. Only the
    // returned byte count contributes to the leaky bucket's scheduling debt.
    fn observe_paced_packet(&mut self, now: Instant, bytes: usize, twcc_seq: u64) {
        if let PacerImpl::LeakyBucket(pacer) = &mut self.pacer {
            pacer.observe_probe(now, bytes.into());
        }
        if let Some(event) = self.pacer.take_validation_credit_discard()
            && let Some(bwe) = self.bwe.as_mut()
        {
            bwe.on_validation_credit_discard(
                event.cluster_id,
                twcc_seq,
                event.sent_at,
                event.discarded,
            );
        }
    }

    fn charge_paced_write(&mut self, at: Instant, bytes: usize, route: MidRid) {
        match &mut self.pacer {
            PacerImpl::LeakyBucket(pacer) => pacer.charge_write(at, bytes.into()),
            PacerImpl::Null(pacer) => pacer.register_send(at, bytes.into(), route),
        }
    }

    pub(crate) fn finish_media_write(&mut self, accepted: bool, wire_bytes: Option<usize>) {
        if let Some((at, bytes, route)) = self.pending_media_write.take()
            && accepted
        {
            // Pion returns the SRTP write length to the Go leaky bucket.
            // Keep payload pacing for standalone poll_output callers.
            let charged = wire_bytes.unwrap_or(bytes);
            self.charge_paced_write(at, charged, route);
        }
    }

    // Go's leaky bucket charges the byte count returned by SendPacket.
    // Failed repair writes return zero, even though TWCC was already stamped.
    pub(crate) fn finish_fec_write(&mut self, accepted: bool) -> Option<crate::FecRepairSent> {
        let (at, route, wire_bytes, receipt) = self.fec_egress.pending_write.take()?;
        if !accepted {
            return None;
        }
        self.charge_paced_write(at, wire_bytes, route);
        Some(receipt)
    }

    /// Write one downstream FlexFEC repair packet that the engine queued. Go hands the encoder
    /// output to the *same* writer as the media it protects, re-adding the sender-owned extension
    /// entries to each repair so the header lengths of a block agree
    /// (`pkg/sfu/pacer/base.go:92-136`). A repair therefore carries a real transport-wide sequence
    /// number, is registered with the TWCC sender, is charged to the pacer budget of the queue its
    /// media came from, and counts as media-plane wire bytes.
    ///
    /// The engine builds the whole packet, extension entries included, because a repair XORs against
    /// the header bytes it actually has; this function only stamps the counter value in place.
    fn poll_fec_repair(&mut self, now: Instant) -> Option<DatagramSend> {
        if !self.fec_egress.has_repair() {
            return None;
        }
        let srtp_tx = self.srtp_tx.as_mut()?;
        while let Some(mut wire) = self.fec_egress.pop_repair() {
            // A repair whose pair or media queue disappeared mid-block describes a stream that no
            // longer has a budget to be charged to, so it never reaches the wire.
            let Some(ssrc) = crate::fec_egress::wire_ssrc(&wire) else {
                continue;
            };
            let Some(pair) = self.fec_egress.pair_by_repair(ssrc).copied() else {
                continue;
            };
            let Some(route) = self.fec_egress.route_for(pair.media) else {
                continue;
            };
            let Some(media) = self.medias.iter().find(|m| m.mid() == route.mid()) else {
                continue;
            };
            let Some(mut header) = RtpHeader::parse(&wire, media.send_extmap()) else {
                continue;
            };
            let exts = media.send_extmap();
            let bwe_participating = self
                .streams
                .stream_tx_by_midrid(route)
                .is_some_and(|s| s.bwe_participating());
            // Go's pacer patches abs-send-time into every packet it writes, repairs included
            // (`pkg/sfu/pacer/base.go:148-163`), under the same m-line gate the media path uses
            // (`streams/send.rs:902-908`), so the entry the engine reserved carries a real send time.
            if self.send_abs_time && bwe_participating && let Some(id) = exts.id_of(Extension::AbsoluteSendTime) {
                header.ext_vals.abs_send_time = Some(self.abs_send_time_clock.map_or(now, |clock| clock()));
                let mut stamped = [0u8; 3];
                if !Extension::AbsoluteSendTime
                    .write_to(&mut stamped, &header.ext_vals)
                    .is_some_and(|_| {
                        crate::fec_egress::set_extension_value(&mut wire, id, &stamped)
                    })
                {
                    header.ext_vals.abs_send_time = None;
                }
            }
            let twcc_enabled = self.send_transport_cc && bwe_participating && pair.twcc_ext_id != 0;
            let mut transport_seq = None;
            if twcc_enabled {
                let seq = self.twcc;
                if crate::fec_egress::set_extension_value(
                    &mut wire,
                    pair.twcc_ext_id,
                    &(seq as u16).to_be_bytes(),
                ) {
                    self.twcc += 1;
                    header.ext_vals.transport_cc = Some(seq as u16);
                    transport_seq = Some(seq);
                }
            }
            // Go reserves AST and native TWCC before observing the repair.
            // Pion adds interceptor TWCC only after that accounting step.
            let binding_bytes = if self.interceptor_twcc && transport_seq.is_some() {
                let base = 12 + 4 * header.csrc_count;
                let block = &wire[base..header.header_len];
                block.len() - exts.pacer_block_len(block, &header.ext_vals, true)
            } else {
                0
            };
            let payload_size = wire.len().saturating_sub(header.header_len);
            let srtp_index = self.fec_egress.ext_seq_for(ssrc, header.sequence_number);
            let protected = srtp_tx.protect_rtp(&wire, &header, srtp_index);

            if let Some(raw_packets) = &mut self.raw_packets {
                raw_packets.push_back(Box::new(RawPacket::RtpTx(header.clone(), wire.clone())));
            }
            self.rtp_output_started = true;
            let sent_at = bwe_send_time(&header.ext_vals, self.twcc_send_clock, now);
            if let Some(at) = header.ext_vals.abs_send_time {
                self.last_abs_send_time = Some(at);
            }
            if header.ext_vals.abs_send_time.is_some() || header.ext_vals.transport_cc.is_some() {
                self.last_bwe_output = Some(sent_at);
            }
            if let Some(observer) = &mut self.send_side_observer {
                observer.push(crate::SendSideFeedback::Sent(crate::SendSidePacket {
                    at: sent_at,
                    sequence: header.sequence_number,
                    ssrc: *ssrc,
                    header_bytes: header.header_len,
                    payload_bytes: payload_size,
                    packet_bytes: wire.len(),
                    binding_bytes,
                    is_audio: false,
                    is_padding: false,
                    is_rtx: false,
                    is_probe_rtx: false,
                    twcc_negotiated: transport_seq.is_some(),
                    transport_sequence: header.ext_vals.transport_cc,
                }));
            }
            if self.remote_feedback_enabled
                && let Some(stream) = self.streams.stream_tx(&pair.media)
                && stream.ssrc() == pair.media
            {
                stream.observe_remote_fec(wire.len() - binding_bytes, sent_at);
            }
            if !ssrc.is_probe() {
                self.node_traffic.send_rtp(wire.len(), false, false);
                self.media_bytes_tx += payload_size as u64;
            }
            if let Some(seq) = transport_seq {
                self.twcc_tx_register.register_seq_with_packet_size(
                    TwccPacketId::new(seq),
                    now,
                    payload_size,
                    protected.len(),
                );
            }
            if bwe_participating && let Some(bwe) = self.bwe.as_mut() {
                bwe.on_media_sent(payload_size.into(), false, now);
            }
            let receipt = crate::FecRepairSent {
                media: pair.media,
                packets: 1,
                payload_bytes: payload_size,
                rtp_bytes: wire.len(),
            };
            self.observe_paced_packet(now, protected.len(), transport_seq.unwrap_or(self.twcc));
            self.fec_egress.pending_write = Some((now, route, protected.len(), receipt));

            return Some(protected.into());
        }
        None
    }

    pub fn poll_timeout(&mut self) -> (Option<Instant>, Reason) {
        if self.rtp_closing {
            return if self.feedback_tx.is_empty() {
                (None, Reason::NotHappening)
            } else {
                (Some(already_happened()), Reason::Feedback)
            };
        }

        let feedback_at = self.regular_feedback_at();
        let nack_at = self.nack_at();
        let twcc_at = self.twcc_at();
        let pacing_at = self.pacer.poll_timeout();
        let packetize_at = self.medias.iter().filter_map(|m| m.poll_timeout()).min();
        let receive_at = self
            .medias
            .iter_mut()
            .filter_map(|media| {
                let timeout = if media.kind().is_video() {
                    self.reordering_timeout_video
                } else {
                    self.reordering_timeout_audio
                };
                media.poll_receive_timeout(timeout)
            })
            .min();
        let paused_at = self.paused_at();
        let send_stream_at = self.streams.send_stream();

        // Gives us built-in reason
        let bwe_at = self
            .bwe
            .as_ref()
            .map(|bwe| bwe.poll_timeout())
            // We should never see this reason.
            .unwrap_or((None, Reason::BweDelayControl));

        (feedback_at, Reason::Feedback)
            .soonest((nack_at, Reason::Nack))
            .soonest((twcc_at, Reason::Twcc))
            .soonest(pacing_at)
            .soonest((receive_at, Reason::ReceiveReorder))
            .soonest((packetize_at, Reason::Packetize))
            .soonest((paused_at, Reason::PauseCheck))
            .soonest((send_stream_at, Reason::SendStream))
            .soonest(bwe_at)
            .soonest((
                self.remote_padding.timeout(),
                Reason::Pacer(crate::pacer::PacerReason::Handle),
            ))
    }

    pub fn has_mid(&self, mid: Mid) -> bool {
        self.medias.iter().any(|m| m.mid() == mid)
    }

    fn regular_feedback_at(&self) -> Option<Instant> {
        self.streams.regular_feedback_at(self.intervals, &self.medias)
    }

    fn paused_at(&self) -> Option<Instant> {
        self.streams.paused_at()
    }

    fn nack_at(&mut self) -> Option<Instant> {
        if self.streams.publisher_nack {
            return self.streams.publisher_nack_at(&self.medias);
        }
        if !self.streams.any_nack_enabled() {
            return None;
        }

        Some(self.last_nack + NACK_MIN_INTERVAL)
    }

    fn twcc_at(&self) -> Option<Instant> {
        if self.livekit_publisher_twcc.is_some() {
            return None;
        }
        let is_receiving = self.streams.is_receiving();
        if is_receiving && self.enable_twcc_feedback && self.twcc_rx_register.has_unreported() {
            Some(self.last_twcc + TWCC_INTERVAL)
        } else {
            None
        }
    }

    pub(crate) fn remember_receiver_parameters(&mut self) {
        // Pion retains receiver extensions by kind across offers. Direct API
        // sessions without SDP continue to use their configured RTP map.
        let extensions = self.receiver_extensions.get_or_insert_with(Default::default);
        for media in self.medias.iter().filter(|m| !m.disabled()) {
            let map = media.remote_extmap();
            let capture = map.id_of(Extension::AbsoluteCaptureTime).is_some();
            if media.kind().is_audio() {
                extensions.audio_capture |= capture;
                extensions.audio_level |= map.id_of(Extension::AudioLevel).is_some();
            } else {
                extensions.video_capture |= capture;
            }
        }

        // Pion creates the implicit SSRC 0 receiver without a transceiver.
        // Its StreamInfo uses the first negotiated video codec, independent
        // of the probe payload type and later additions to the codec list.
        if self.probe_codec_twcc.is_none() {
            self.probe_codec_twcc = self.medias.iter()
                .find_map(|m| m.video_feedback.first())
                .map(|f| f.transport_cc);
        }
    }

    pub(crate) fn enable_livekit_publisher_twcc(&mut self) {
        self.twcc_rx_register.enable_publisher_history();
        self.livekit_publisher_twcc = Some(LiveKitPublisherTwcc {
            sender_ssrc: self.streams.new_ssrc(),
            last_report: None,
            packets_held: 0,
        });
    }

    pub fn enable_twcc_feedback(&mut self) {
        if !self.enable_twcc_feedback {
            debug!("Enable TWCC feedback");
            self.enable_twcc_feedback = true;
        }
    }

    pub fn visit_stats(&mut self, now: Instant, snapshot: &mut StatsSnapshot) {
        for stream in self.streams.streams_tx() {
            stream.visit_stats(snapshot, now);
        }

        for stream in self.streams.streams_rx() {
            // Filter before merging SSRCs by MID/RID. Otherwise a retired
            // stream can displace the live counters in the merged snapshot.
            let current = self.medias.iter().find(|m| m.mid() == stream.mid())
                .is_some_and(|m| m.accepts_receive_source(*stream.ssrc(), stream.rid()));
            stream.visit_stats(snapshot, now, current);
        }

        snapshot.tx = self.media_bytes_tx;
        snapshot.rx = self.media_bytes_rx;
        snapshot.bwe_tx = self.bwe.as_ref().and_then(|bwe| bwe.last_estimate());

        snapshot.egress_loss_fraction = self.twcc_tx_register.loss(Duration::from_secs(1), now);
        snapshot.rtt = self.twcc_tx_register.rtt();
        snapshot.ingress_loss_fraction = self.twcc_rx_register.loss();
    }

    pub fn set_incoming_twcc_observations(&mut self, enabled: bool) {
        self.twcc_rx_register.set_observations_enabled(enabled);
    }

    pub fn incoming_twcc_snapshot(&self) -> Option<crate::bwe::BweIncomingTwccObservation> {
        self.twcc_rx_register.incoming_twcc_snapshot()
    }

    pub fn bwe_snapshot(&self) -> Option<crate::bwe::BweSnapshot> {
        self.bwe.as_ref().map(Bwe::snapshot)
    }

    pub fn set_bwe_desired_bitrate(&mut self, desired_bitrate: Bitrate) {
        if let Some(bwe) = self.bwe.as_mut() {
            bwe.set_desired_bitrate(desired_bitrate);
            self.configure_pacer();
        }
    }

    #[cfg(feature = "_internal_test_exports")]
    pub(crate) fn protect_rtcp_test(&mut self, plain: &[u8]) -> Option<Vec<u8>> {
        // Caller supplies at least a complete RTCP header and sender SSRC.
        if plain.len() < 8 {
            return None;
        }
        Some(self.srtp_tx.as_mut()?.protect_rtcp(plain))
    }

    pub(crate) fn set_rtcp_admission(&mut self, admission: Option<fn(&[u8]) -> bool>) {
        self.rtcp_admission = admission;
    }

    pub(crate) fn set_send_side_feedback(&mut self, enabled: bool) {
        if enabled && self.send_side_observer.is_none() {
            assert!(
                !self.rtp_output_started,
                "select application estimator before first RTP output"
            );
            // LiveKit's native packetTracker starts in the third quartile.
            // Pion interceptor TWCC starts at zero. Media, RTX and FlexFEC
            // all consume this same transport counter across track rebinds.
            if !self.interceptor_twcc && self.twcc == 0 {
                self.twcc = u64::from(0x8000 | (str0m_proto::NonCryptographicRng::u16() & 0x3fff));
            }
            self.send_side_observer = Some(crate::send_side_feedback::SendSideObserver::default());
        } else if !enabled {
            self.send_side_observer = None;
        }
    }
    pub(crate) fn set_remote_feedback_meter(&mut self, enabled: bool) {
        self.remote_feedback_enabled = enabled;
    }
    pub(crate) fn receiver_estimate_drops(&self) -> u64 {
        self.receiver_estimate_drops
    }
    pub(crate) fn remote_feedback_stats(&self) -> Vec<crate::RemoteFeedbackStats> {
        self.streams.remote_feedback_stats()
    }

    pub fn configured_bwe_pacing_rate(&self) -> Option<Bitrate> {
        self.bwe.as_ref()?;
        self.pacer.configured_pacing_rate()
    }

    pub fn set_automatic_probing(&mut self, enabled: bool, now: Instant) {
        let Some(bwe) = self.bwe.as_mut() else {
            return;
        };
        if !bwe.set_automatic_probing(enabled) {
            return;
        }
        if !enabled {
            let (active_cancelled, cancelled) = self.pacer.cancel_automatic_probes();
            for id in cancelled {
                bwe.end_probe(now, id);
            }
            if active_cancelled {
                self.streams.clear_pending_padding();
                self.streams.set_probe_media(None);
            }
        }
    }

    pub fn start_bwe_validation(&mut self, target: Bitrate, now: Instant) -> Option<u64> {
        if self.srtp_tx.is_none() || self.probe_media().is_none() {
            return None;
        }
        let bwe = self.bwe.as_mut()?;
        let config = bwe.begin_validation(target, now)?;
        self.pacer.cancel_probes(false);
        while let Some(id) = self.pacer.check_probe_complete(now) {
            bwe.end_probe(now, id);
        }
        self.streams.clear_pending_padding();
        self.streams.set_probe_media(None);
        self.pacer.start_probe(config);
        Some(*config.cluster())
    }

    pub fn start_bwe_validation_with_pacing(
        &mut self,
        floor: Bitrate,
        pacing: Bitrate,
        now: Instant,
    ) -> Option<u64> {
        if self.srtp_tx.is_none() || self.probe_media().is_none() {
            return None;
        }
        let bwe = self.bwe.as_mut()?;
        let config = bwe.begin_validation_with_pacing(floor, pacing, now)?;
        self.pacer.cancel_probes(false);
        while let Some(id) = self.pacer.check_probe_complete(now) {
            bwe.end_probe(now, id);
        }
        self.streams.clear_pending_padding();
        self.streams.set_probe_media(None);
        self.pacer.start_probe(config);
        Some(*config.cluster())
    }

    pub fn cancel_bwe_validation(&mut self, now: Instant) {
        if let Some(bwe) = self.bwe.as_mut() {
            bwe.cancel_validation(now);
        }
        self.pacer.cancel_probes(true);
        self.streams.clear_pending_padding();
    }

    pub fn reset_bwe(&mut self, init_bitrate: Bitrate) {
        // New estimator IDs must never attach to an old train. This resets only
        // probe/padding state, preserving queued real media, RTX and SRTP keys.
        self.pacer.cancel_probes(false);
        while self
            .pacer
            .check_probe_complete(already_happened())
            .is_some()
        {}
        self.streams.clear_pending_padding();
        self.streams.set_probe_media(None);
        if let Some(bwe) = self.bwe.as_mut() {
            bwe.reset(init_bitrate);
        }
    }

    #[allow(dead_code)]
    pub fn line_count(&self) -> usize {
        self.medias.len() + if self.app.is_some() { 1 } else { 0 }
    }

    pub fn add_media(&mut self, media: Media) {
        self.medias.push(media);
    }

    pub fn medias(&self) -> &[Media] {
        &self.medias
    }

    // Retire queued samples and repairs before an SSRC or MID can be reused.
    // FecEgress::clear retains the SRTP rollover index for the session.
    fn retire_fec_sender(&mut self, ssrc: Ssrc) {
        self.fec_egress.clear(ssrc);
        self.fec_egress.watch_reports(ssrc, false);
        self.receiver_report_counters.retain(|(_, report)| report.ssrc != ssrc);
    }

    pub(crate) fn remove_stream_tx(&mut self, ssrc: Ssrc) -> bool {
        if !self.streams.remove_stream_tx(ssrc) {
            return false;
        }
        self.retire_fec_sender(ssrc);
        true
    }

    // Only an explicit FID binding can turn a primary into a repair
    // source. Retire its media, feedback and cached RTX routes together.
    pub(crate) fn bind_receive_source(
        &mut self,
        primary: Ssrc,
        repair: Option<Ssrc>,
        midrid: MidRid,
        suppress_nack: bool,
    ) -> &mut crate::streams::StreamRx {
        let repair = repair.filter(|id| *id != primary);
        if let Some(id) = repair && self.streams.has_stream_rx(id) {
            self.remove_stream_rx(id);
        }
        self.streams.expect_stream_rx(primary, repair, midrid, suppress_nack)
    }

    pub(crate) fn remove_stream_rx(&mut self, ssrc: Ssrc) -> bool {
        let source = self.streams.stream_rx(&ssrc).map(|s| s.receive_traffic.source_id());
        if !self.streams.remove_stream_rx(ssrc) {
            return false;
        }
        self.retire_receive_source(ssrc);
        if let Some(source) = source {
            self.pending_media_packets.retain(|packet| packet.source_id != source);
        }
        true
    }

    // A primary can disappear without removing its MID or sibling layers.
    fn retire_receive_source(&mut self, ssrc: Ssrc) {
        Self::discard_source_feedback(&mut self.feedback_tx, ssrc);
        if self.pending_packet.as_ref().is_some_and(|p| p.header.ssrc == ssrc) {
            self.pending_packet = None;
        }
        self.fec.retire_receiver(ssrc);
    }

    pub fn remove_media(&mut self, mid: Mid) {
        self.discard_receiver_feedback(mid);
        for stream in self.streams.streams_rx_by_mid(mid) {
            if self.pending_packet.as_ref().is_some_and(|p| p.header.ssrc == stream.ssrc()) {
                self.pending_packet = None;
            }
            self.fec.retire_receiver(stream.ssrc());
        }
        for (ssrc, _) in self.streams.ssrcs_tx(mid) {
            self.retire_fec_sender(ssrc);
        }
        self.pending_media_packets.retain(|packet| packet.mid != mid);
        self.medias.retain(|media| media.mid() != mid);
        self.streams.remove_streams_by_mid(mid);
    }

    fn configure_pacer(&mut self) {
        let Some(bwe) = self.bwe.as_mut() else {
            return;
        };

        let Some(current_estimate) = bwe.last_estimate() else {
            // No estimate yet, no padding
            return;
        };
        let is_overuse = bwe.is_overusing();

        let has_active_media = self.has_active_outgoing_media();

        // Calculate pacing and padding rates
        let result = self
            .pacer_control
            .calculate(has_active_media, current_estimate, is_overuse);

        self.pacer.set_padding_rate(result.padding_rate);
        self.pacer.set_pacing_rate(result.pacing_rate);
    }

    fn has_active_outgoing_media(&self) -> bool {
        self.medias
            .iter()
            .any(|m| m.direction().is_sending() && !m.disabled())
    }

    pub fn media_by_mid(&self, mid: Mid) -> Option<&Media> {
        self.medias.iter().find(|m| m.mid() == mid)
    }

    pub fn media_by_mid_mut(&mut self, mid: Mid) -> Option<&mut Media> {
        self.medias.iter_mut().find(|m| m.mid() == mid)
    }

    fn do_payload(&mut self, now: Instant) -> Result<(), RtcError> {
        let mtu = self.mtu();
        for m in &mut self.medias {
            m.do_payload(
                now,
                &mut self.streams,
                &self.codec_config,
                self.vp9_packetizer_mode,
                mtu,
                self.codec_config.red_distances(),
            )?;
        }

        Ok(())
    }

    /// Remove the sticky default for future senders while preserving Opus
    /// NACK on already negotiated sending m-lines.
    pub fn disable_opus_nack(&mut self) {
        let Some(opus_pt) = self
            .codec_config
            .iter()
            .find(|payload| payload.spec().codec == crate::format::Codec::Opus && payload.fb_nack())
            .map(|payload| payload.pt())
        else {
            return;
        };
        for payload in self.codec_config.iter_mut() {
            if payload.spec().codec == crate::format::Codec::Opus {
                payload.set_fb_nack(false);
            }
        }
        for media in self
            .medias
            .iter_mut()
            .filter(|media| media.kind().is_audio())
        {
            if media.direction().is_sending()
                && !media.disabled()
                && media.remote_pts().contains(&opus_pt)
            {
                media.retained_opus_nack = true;
            } else {
                for stream in self.streams.streams_tx_by_mid(media.mid()) {
                    stream.clear_retransmissions();
                }
            }
        }
    }

    /// Toggle RFC 2198 RED wrapping on the send side at runtime. No renegotiation: RED availability
    /// is fixed at negotiation (or via DirectAPI); this only decides whether we wrap right now.
    /// Returns whether the setting changed.
    pub fn set_red_send(&mut self, mid: Mid, enabled: bool) -> bool {
        let Some(media) = self.media_by_mid_mut(mid) else {
            return false;
        };
        media.set_red_send(enabled)
    }

    pub fn set_direction(&mut self, mid: Mid, direction: Direction) -> bool {
        let Some(media) = self.media_by_mid_mut(mid) else {
            return false;
        };
        let old_dir = media.direction();
        if old_dir == direction {
            return false;
        }

        media.set_direction(direction);

        if old_dir.is_sending() && !direction.is_sending() {
            self.streams.reset_buffers_tx(mid);
        }

        if old_dir.is_receiving() && !direction.is_receiving() {
            self.discard_withdrawn_sources(mid);
            let max_seq_lookup = make_max_seq_lookup(&self.max_rx_seq_lookup);
            self.streams.reset_buffers_rx(mid, max_seq_lookup);
        }

        true
    }

    pub fn stop_media(&mut self, mid: Mid) -> bool {
        let Some(media) = self.media_by_mid_mut(mid) else {
            return false;
        };
        if media.disabled() {
            return false;
        }

        media.mark_stopped();
        self.set_direction(mid, Direction::Inactive);

        true
    }

    pub fn is_request_keyframe_possible(&self, kind: KeyframeRequestKind) -> bool {
        // TODO: It's possible to have different set of feedback enabled for different
        // payload types. I.e. we could have FIR enabled for H264, but not for VP8.
        // We might want to make this check more fine grained by testing which PT is
        // in "active use" right now.
        self.codec_config.iter().any(|r| match kind {
            KeyframeRequestKind::Pli => r.fb_pli,
            KeyframeRequestKind::Fir => r.fb_fir,
        })
    }

    /// Checks whether the SRTP contexts are up.
    pub fn is_connected(&self) -> bool {
        self.srtp_rx.is_some() && self.srtp_tx.is_some()
    }
}

pub struct PacketReceipt {
    pub(crate) binding_bytes: usize,
    pub(crate) retired: bool,
    pub(crate) predates_fec: bool,
    pub header: RtpHeader,
    pub seq_no: SeqNo,
    pub is_padding: bool,
    pub is_retransmission: bool,
    pub payload_size: usize,
}

// LiveKit BufferBase validates codec headers before admitting a packet
// to layer tracking or forwarding. Keep padding in the sequence path.
fn supported_sfu_layer(
    codec: crate::format::Codec,
    payload: &[u8],
    header: &mut RtpHeader,
    video_admission: Option<crate::rtp::VideoAdmissionFactory>,
    restart_clock: Option<Instant>,
    descriptor_state: &mut Option<Box<dyn crate::rtp::VideoAdmission>>,
) -> bool {
    use crate::format::Codec;
    if payload.is_empty() {
        return true;
    }
    if matches!(codec, Codec::Vp8 | Codec::Vp9 | Codec::Av1 | Codec::H264 | Codec::H265)
        && let Some(create) = video_admission
        && !descriptor_state
            .get_or_insert_with(create)
            .admit(codec, header, payload, restart_clock)
    {
        return false;
    }
    match codec {
        Codec::Vp8 => crate::rtp::Vp8Descriptor::parse(payload).is_ok(),
        // The low three bits carry temporal_id_plus1 for layers 0..=3.
        Codec::H265 => payload
            .get(1)
            .is_some_and(|byte| (1..=4).contains(&(byte & 7))),
        _ => true,
    }
}

fn observes_packet(enabled: bool, all_video: bool, codec: crate::format::Codec) -> bool {
    use crate::format::Codec;
    enabled && (matches!(codec, Codec::Av1 | Codec::Vp9) || (all_video && codec.is_video()))
}

// BufferBase changes its video parser only for in-order media. Keep the
// authenticated PT on packet events, but use the active parser for a late
// packet even when it fills a hole from before the codec transition.
fn video_parser_params(
    config: &CodecConfig,
    wire: PayloadParams,
    active: Option<Pt>,
) -> PayloadParams {
    if wire.spec().codec.is_video()
        && let Some(pt) = active
        && pt != wire.pt()
        && let Some(params) = config.iter().find(|p| p.pt() == pt && p.spec().codec.is_video())
    {
        return *params;
    }
    wire
}

/// Find the PayloadParams for the given Pt, either when the Pt is the main Pt for the Codec or
/// when it's the RTX Pt.
fn main_payload_params(c: &CodecConfig, pt: Pt) -> Option<&PayloadParams> {
    c.iter()
        .find(|p| p.pt == pt || p.resend == Some(pt) || p.red == Some(pt))
}

/// A decoded RED (RFC 2198) packet: the primary block plus any redundant (older) blocks.
struct UnRed<'a> {
    primary: &'a [u8],
    redundant: Vec<RedBlock<'a>>,
}

/// Decode a RED packet, rewrite the header to the primary PT, and return the primary payload
/// plus the redundant blocks. Returns `None` (drop) when the RED structure is malformed.
fn un_red<'a>(header: &mut RtpHeader, data: &'a [u8], pt: Pt) -> Option<UnRed<'a>> {
    let blocks = RedDecoder::decode(data).ok()?;
    let mut primary = None;
    let mut redundant = Vec::new();
    for b in blocks {
        if b.is_primary {
            // RFC 2198 lets redundant blocks use a different PT, but the primary block must carry
            // the codec this RED stream negotiated (`pt`, e.g. Opus). A mismatch means this is not
            // the primary we expect, so drop the packet rather than mislabel a foreign codec (e.g.
            // reinterpret a PCMU primary as Opus).
            if b.pt != *pt {
                return None;
            }
            primary = Some(b.payload);
        } else {
            redundant.push(b);
        }
    }
    header.payload_type = pt;
    Some(UnRed {
        primary: primary?,
        redundant,
    })
}

fn make_max_seq_lookup(map: &HashMap<Ssrc, SeqNo>) -> impl Fn(Ssrc) -> Option<SeqNo> + '_ {
    |ssrc| map.get(&ssrc).cloned()
}

fn update_max_seq(map: &mut HashMap<Ssrc, SeqNo>, ssrc: Ssrc, seq_no: SeqNo) {
    let current = map.entry(ssrc).or_insert(seq_no);
    if seq_no > *current {
        *current = seq_no;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::RtcConfig;
    use crate::io::DATAGRAM_MTU_TARGET;
    use crate::packet::RedEncoder;

    #[test]
    fn publisher_twcc_reoffer_learns_and_retains_receiver_id() {
        use crate::{Rtc, change::SdpOffer, media::MediaKind};
        crate::init_crypto_default();
        let now = Instant::now();
        let mut client = Rtc::builder().build(now);
        let mut server = Rtc::builder().build(now);
        server.direct_api().enable_livekit_publisher_twcc();
        let mut change = client.sdp_api();
        change.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
        let (offer, _) = change.apply().unwrap();
        let raw = offer.to_sdp_string().replace("a=extmap:3 ", "a=extmap:13 ");
        for (advertised, bound) in [(false, false), (true, true), (false, true), (true, true)] {
            let text: String = raw.split_inclusive('\n').filter(|line| {
                !line.contains("video-orientation") && (advertised || !line.contains("transport-wide"))
            }).collect();
            let offer = SdpOffer::from_sdp_string(&text).unwrap();
            let answer = server.sdp_api().accept_offer(offer).unwrap();
            assert_eq!(answer.to_sdp_string().contains("a=extmap:13 "), advertised);
            let session = &server.session;
            let media = &session.medias[0];
            let pt = media.video_feedback.iter().find(|f| f.transport_cc).unwrap().pt;
            let mut header = RtpHeader::default();
            header.ext_vals.transport_cc = Some(471);
            let seq = Session::publisher_transport_sequence(
                &session.medias, media.mid(), Some(pt), false, &session.exts, &header, &[],
            );
            assert_eq!(seq, bound.then_some(471));
        }
    }

    #[test]
    fn publisher_twcc_shares_video_receiver_id_without_changing_the_answer() {
        use crate::{Rtc, change::SdpOffer, media::MediaKind};
        crate::init_crypto_default();
        for keep in 0..=2 {
            let now = Instant::now();
            let mut client = Rtc::builder().build(now);
            let mut server = Rtc::builder().build(now);
            server.direct_api().enable_livekit_publisher_twcc();
            let mut change = client.sdp_api();
            for _ in 0..2 {
                change.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
            }
            let (offer, _) = change.apply().unwrap();
            let mut section = 0;
            let text: String = offer.to_sdp_string().split_inclusive('\n').filter(|line| {
                if line.starts_with("m=") {
                    section += 1;
                }
                !line.contains("transport-wide") || section == keep
            }).collect();
            let offer = SdpOffer::from_sdp_string(&text).unwrap();
            let answer = server.sdp_api().accept_offer(offer).unwrap();
            assert_eq!(answer.to_sdp_string().matches("transport-wide").count(), usize::from(keep != 0));
            let session = &server.session;
            let mut header = RtpHeader::default();
            header.ext_vals.transport_cc = Some(471);
            for media in &session.medias {
                let pt = media.video_feedback.iter().find(|f| f.transport_cc).unwrap().pt;
                let seq = Session::publisher_transport_sequence(
                    &session.medias, media.mid(), Some(pt), false, &session.exts, &header, &[],
                );
                assert_eq!(seq, (keep != 0).then_some(471), "keep={keep} mid={:?}", media.mid());
            }
        }
    }

    #[test]
    fn livekit_publisher_twcc_matches_packet_trigger_thresholds() {
        let start = Instant::now();
        let mut session = Session::new(&RtcConfig::default());
        session.enable_twcc_feedback();
        session.enable_livekit_publisher_twcc();
        let profile = session.livekit_publisher_twcc.as_mut().unwrap();
        let sender_ssrc = profile.sender_ssrc;
        let mut receipts = TwccRecvRegister::new(100);
        receipts.enable_publisher_history();
        let mut feedback = VecDeque::new();
        let mut packet = RtpHeader {
            ssrc: 123.into(),
            marker: false,
            ..RtpHeader::default()
        };
        let record = |profile: &mut LiveKitPublisherTwcc,
                      receipts: &mut TwccRecvRegister,
                      feedback: &mut VecDeque<Rtcp>,
                      packet: &RtpHeader,
                      sequence: u16,
                      elapsed_ms: u64| {
            profile.record(
                receipts,
                packet,
                sequence,
                start + Duration::from_millis(elapsed_ms),
                1100,
                feedback,
            );
        };

        for sequence in 1..=20 {
            record(profile, &mut receipts, &mut feedback, &packet, sequence, 0);
        }
        record(profile, &mut receipts, &mut feedback, &packet, 20, 101);
        assert!(feedback.is_empty(), "duplicate does not count as a receipt");
        record(profile, &mut receipts, &mut feedback, &packet, 21, 101);
        assert_eq!(feedback.len(), 1);
        feedback.clear();

        for sequence in 22..=42 {
            record(
                profile,
                &mut receipts,
                &mut feedback,
                &packet,
                sequence,
                149,
            );
        }
        packet.marker = true;
        record(profile, &mut receipts, &mut feedback, &packet, 43, 150);
        assert!(feedback.is_empty(), "marker arrives at 49 ms");
        packet.ssrc = 456.into();
        record(profile, &mut receipts, &mut feedback, &packet, 44, 151);
        let Some(Rtcp::Twcc(report)) = feedback.pop_front() else {
            panic!("marker at 50 ms should trigger a report");
        };
        assert_eq!(report.sender_ssrc, sender_ssrc);
        assert_eq!(report.ssrc, packet.ssrc);
        assert_eq!(report.base_seq, 22);
        assert_eq!(report.status_count, 23);

        packet.marker = false;
        for sequence in 45..=144 {
            record(
                profile,
                &mut receipts,
                &mut feedback,
                &packet,
                sequence,
                151,
            );
        }
        assert!(
            feedback.is_empty(),
            "100 held packets does not trigger a report"
        );
        record(profile, &mut receipts, &mut feedback, &packet, 145, 151);
        assert_eq!(feedback.len(), 1, "101 held packets triggers a report");
        feedback.clear();

        for sequence in 146..=166 {
            record(
                profile,
                &mut receipts,
                &mut feedback,
                &packet,
                sequence,
                250,
            );
        }
        assert!(feedback.is_empty(), "elapsed 99 ms without a marker");
        record(profile, &mut receipts, &mut feedback, &packet, 167, 251);
        assert_eq!(feedback.len(), 1, "elapsed 100 ms without a marker");

        // An armed timer cannot flush a trailing packet in the LiveKit profile.
        session.twcc_rx_register = receipts;
        session.twcc_rx_register.update_seq(168.into(), start);
        assert!(session.twcc_rx_register.has_unreported());
        assert_eq!(session.twcc_at(), None);
    }

    #[test]
    fn livekit_publisher_twcc_matches_pion_receipt_history() {
        struct Case {
            start: Instant,
            profile: LiveKitPublisherTwcc,
            receipts: TwccRecvRegister,
            feedback: VecDeque<Rtcp>,
        }

        impl Case {
            fn new() -> Self {
                let mut receipts = TwccRecvRegister::new(100);
                receipts.enable_publisher_history();
                Self {
                    start: Instant::now(),
                    profile: LiveKitPublisherTwcc {
                        sender_ssrc: 10.into(),
                        last_report: None,
                        packets_held: 0,
                    },
                    receipts,
                    feedback: VecDeque::new(),
                }
            }

            fn push(&mut self, seq: u64, us: u64) {
                self.profile.record(
                    &mut self.receipts,
                    &RtpHeader {
                        ssrc: 123.into(),
                        ..RtpHeader::default()
                    },
                    seq as u16,
                    self.start + Duration::from_micros(us),
                    1100,
                    &mut self.feedback,
                );
            }

            fn check(
                &mut self,
                label: &str,
                packets: usize,
                spans: &[(u16, u16, bool)],
            ) -> Vec<Instant> {
                let mut actual = Vec::<(u16, u16, bool)>::new();
                let mut times = Vec::new();
                let mut sizes = Vec::new();
                while let Some(packet) = self.feedback.pop_front() {
                    let mut encoded = [0u8; 1100];
                    let size =
                        Rtcp::write_packet(&mut VecDeque::from([packet]), &mut encoded, false, |packet| {
                            assert!(matches!(packet, Rtcp::Twcc(_)))
                        });
                    assert!((24..=1100).contains(&size));
                    sizes.push(size);
                    let Rtcp::Twcc(report) = Rtcp::try_from(&encoded[..size]).unwrap() else {
                        panic!("expected wire TWCC");
                    };
                    assert_eq!(report.ssrc, 123.into());
                    let base = u64::from(report.base_seq).into();
                    let count = usize::from(report.status_count);
                    let entries: Vec<_> = report.into_iter(self.start, base).collect();
                    assert_eq!(entries.len(), count);
                    for (seq, _, time) in entries {
                        let seq = *seq as u16;
                        let received = time.is_some();
                        times.extend(time);
                        if let Some((base, count, previous)) = actual.last_mut() {
                            if base.wrapping_add(*count) == seq && *previous == received {
                                *count += 1;
                                continue;
                            }
                        }
                        actual.push((seq, 1, received));
                    }
                }
                assert_eq!(sizes.len(), packets, "{label}");
                assert_eq!(actual, spans, "{label}");
                println!("{label}: {actual:?}; bytes={sizes:?}");
                times
            }
        }

        let mut burst = Case::new();
        for seq in 1..=324 {
            burst.push(seq, seq * 250);
        }
        burst.check("high-rate-initial-4-reports", 4, &[(1, 324, true)]);
        burst.push(10, 100_000);
        for seq in 325..=344 {
            burst.push(seq, 181_000 + (seq - 325) * 250);
        }
        burst.check("retained-duplicate-does-not-trigger-on-20-new", 0, &[]);
        burst.push(345, 186_000);
        let times = burst.check(
            "retained-duplicate-rewinds-336-statuses-with-original-timestamp",
            1,
            &[(10, 336, true)],
        );
        let original_delta = times[1] - times[0];
        assert_eq!(original_delta, Duration::from_micros(250));
        println!(
            "retained-duplicate-relative-micros={}",
            original_delta.as_micros()
        );

        for (age, label, expected) in [
            (
                499_999,
                "499999us-old-prefix-retained",
                &[(10, 33, true)][..],
            ),
            (
                500_000,
                "500000us-old-prefix-expired",
                &[(10, 1, true), (11, 11, false), (22, 20, true)][..],
            ),
        ] {
            let mut window = Case::new();
            for seq in 1..=21 {
                window.push(seq, 0);
            }
            window.check("window-initial", 1, &[(1, 21, true)]);
            window.push(22, age);
            window.push(10, age);
            for seq in 23..=42 {
                window.push(seq, age + 250);
            }
            window.check(label, 1, expected);
        }

        let mut wrap = Case::new();
        for seq in (65_525..=65_546).filter(|seq| *seq != 65_532) {
            wrap.push(seq, (seq - 65_525) * 250);
        }
        wrap.check(
            "wrap-with-gap",
            1,
            &[(65_525, 7, true), (65_532, 1, false), (65_533, 14, true)],
        );
        wrap.push(65_532, 100_000);
        wrap.push(65_530, 100_250);
        for seq in 65_547..=65_566 {
            wrap.push(seq, 100_500 + (seq - 65_547) * 250);
        }
        wrap.check(
            "late-wrap-hole-repaired-and-duplicate-rewind",
            1,
            &[(65_530, 37, true)],
        );

        let mut cap = Case::new();
        for seq in [65_000, 65_200, 64_500, 32_000] {
            cap.push(seq, 0);
        }
        for seq in 65_201..=65_217 {
            cap.push(seq, 250);
        }
        cap.check(
            "late-unwrapping-and-exact-32768-cap",
            1,
            &[
                (64_500, 1, true),
                (64_501, 499, false),
                (65_000, 1, true),
                (65_001, 199, false),
                (65_200, 18, true),
            ],
        );
        for seq in 65_218..=65_238 {
            cap.push(seq, 100_250);
        }
        cap.check("exact-32768-cap-next-report", 1, &[(65_218, 21, true)]);

        for (sequence, label, expected) in [
            (
                32_633,
                "map-range-exactly-32768-includes-edge",
                &[
                    (32_633, 1, true),
                    (32_634, 32_747, false),
                    (65_381, 20, true),
                ][..],
            ),
            (
                32_632,
                "map-range-32769-excludes-edge",
                &[(65_381, 20, true)][..],
            ),
        ] {
            let mut edge = Case::new();
            for seq in (65_382..=65_400).rev() {
                edge.push(seq, 0);
            }
            edge.push(sequence, 250);
            edge.push(65_381, 500);
            edge.check(label, 1, expected);
        }

        let mut gap = Case::new();
        for seq in 1..=21 {
            gap.push(seq, 0);
        }
        gap.check("long-gap-first", 1, &[(1, 21, true)]);
        for seq in 20_000..=20_020 {
            gap.push(seq, 100_000);
        }
        gap.check(
            "long-gap-roundtrip-13-bit-run-length",
            1,
            &[(22, 19_978, false), (20_000, 21, true)],
        );

        let mut mtu = Case::new();
        for seq in 1..=1233 {
            mtu.push(seq, seq * 250);
        }
        mtu.check("high-rate-mtu-baseline", 13, &[(1, 1233, true)]);
        mtu.push(2, 310_000);
        for seq in 1234..=1254 {
            mtu.push(seq, 410_000);
        }
        mtu.check(
            "large-go-feedback-covers-retained-1253-statuses",
            2,
            &[(2, 1253, true)],
        );
    }

    #[test]
    fn livekit_publisher_twcc_reports_missing_sequences_across_reports_and_wrap() {
        let now = Instant::now();
        let mut receipts = TwccRecvRegister::new(100);
        receipts.update_seq(65_533.into(), now);
        let (first, next) = receipts.build_report_from(1100, None).unwrap();
        assert_eq!(first.base_seq, 65_533);
        assert_eq!(*next, 65_534);
        for seq in [65_537, 65_539] {
            receipts.update_seq(seq.into(), now + Duration::from_millis(10));
        }
        let (report, next) = receipts.build_report_from(1100, Some(next)).unwrap();
        assert_eq!(report.base_seq, 65_534);
        assert_eq!(*next, 65_540);
        let received: Vec<_> = report
            .into_iter(now, 65_534.into())
            .map(|(seq, _, time)| (*seq, time.is_some()))
            .collect();
        assert_eq!(
            received,
            [
                (65_534, false),
                (65_535, false),
                (65_536, false),
                (65_537, true),
                (65_538, false),
                (65_539, true)
            ]
        );

        // The previous cursor may be many packets behind after a long gap.
        // Match Pion's maximum leading loss run and split a distant receive time.
        receipts.update_seq(110_000.into(), now + Duration::from_secs(9));
        receipts.update_seq(110_002.into(), now + Duration::from_secs(18));
        let (report, next) = receipts.build_report_from(1100, Some(next)).unwrap();
        assert_eq!(report.base_seq, (110_000 - 0x7ffe) as u16);
        assert_eq!(report.status_count, 0x7fff);
        assert_eq!(*next, 110_001);
        let (report, next) = receipts.build_report_from(1100, Some(next)).unwrap();
        assert_eq!(report.base_seq, 110_001_u32 as u16);
        assert_eq!(report.status_count, 2);
        assert_eq!(*next, 110_003);
    }

    #[test]
    fn receiver_capture_time_and_audio_level_follow_independent_negotiation() {
        use crate::{Rtc, change::SdpOffer, media::MediaKind};
        crate::init_crypto_default();
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let key = KeyingMaterial::new(&vec![0x61; profile.keying_material_len()]);
        for (keep, level) in [(0, 0), (1, 0), (2, 1), (3, 2), (0, 2), (3, 0)] {
            let peer = || Rtc::builder().set_rtp_mode(true)
                .set_extension(7, Extension::AbsoluteCaptureTime).build(now);
            let mut client = peer();
            let mut server = peer();
            let mut change = client.sdp_api();
            for kind in [MediaKind::Audio, MediaKind::Audio, MediaKind::Video] {
                change.add_media(kind, Direction::SendOnly, None, None, None);
            }
            let (offer, _) = change.apply().unwrap();
            let mut section = 0;
            let text: String = offer.to_sdp_string().split_inclusive('\n').filter(|line| {
                if line.starts_with("m=") {
                    section += 1;
                }
                (section == keep || !line.contains("abs-capture-time"))
                    && (section == level || !line.contains("ssrc-audio-level"))
            }).collect();
            server.sdp_api().accept_offer(SdpOffer::from_sdp_string(&text).unwrap()).unwrap();
            let session = &mut server.session;
            let mut tx = SrtpContext::new(crypto, profile, &key, true);
            session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
            for index in 0..3 {
                let media = &session.medias[index];
                let has_level = media.kind().is_audio() && level != 0;
                let enabled = if media.kind().is_audio() { matches!(keep, 1 | 2) } else { keep == 3 };
                let ssrc = *session.streams.streams_rx_by_mid(media.mid()).next().unwrap().ssrc();
                let mut bytes = vec![0x90, *media.remote_pts()[0], 0, 1, 0, 0, 0, 1];
                bytes.extend_from_slice(&ssrc.to_be_bytes());
                bytes.extend_from_slice(&[0xbe, 0xde, 0, 3, 0x77]);
                let ntp = (3_908_988_800u64 << 32) | 3;
                bytes.extend_from_slice(&ntp.to_be_bytes());
                // Even an unnegotiated sender can put RFC 6464 bytes on the wire.
                bytes.extend_from_slice(&[0x10, 0x8a, 0, 0x10, 0, 1]);
                let header = RtpHeader::parse(&bytes, &session.exts).unwrap();
                let wire = tx.protect_rtp(&bytes, &header, 1);
                session.handle_rtp_receive(now, &wire);
                let values = session.pending_packet.take().unwrap().header.ext_vals;
                assert_eq!(values.abs_capture_ntp, enabled.then_some(ntp), "keep={keep} index={index}");
                assert_eq!(values.abs_capture_time.is_some(), enabled);
                assert_eq!(values.audio_level, has_level.then_some(-10), "level={level} index={index}");
                assert_eq!(values.voice_activity, has_level.then_some(true));
            }
        }
    }

    #[test]
    fn probe_twcc_uses_first_video_codec_and_retained_receiver_extension() {
        use crate::{Rtc, change::SdpOffer, media::MediaKind};
        crate::init_crypto_default();
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let key = KeyingMaterial::new(&vec![0x61; profile.keying_material_len()]);
        let mut client = Rtc::builder().build(now);
        let mut change = client.sdp_api();
        change.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
        let (offer, _) = change.apply().unwrap();
        let raw = offer.to_sdp_string();
        let first = raw.lines().find(|l| l.starts_with("m=video")).unwrap()
            .split_whitespace().nth(3).unwrap();
        let fb = format!("a=rtcp-fb:{first} transport-cc");
        assert!(raw.contains(&fb));
        for (enabled, withdraw) in [(false, false), (true, true)] {
            let mut server = Rtc::builder().build(now);
            server.direct_api().enable_livekit_publisher_twcc();
            for remove in [false, withdraw] {
                let text: String = raw.split_inclusive('\n').filter(|line| {
                    (enabled || !line.starts_with(&fb)) && (!remove || !line.contains("transport-wide"))
                }).collect();
                server.sdp_api().accept_offer(SdpOffer::from_sdp_string(&text).unwrap()).unwrap();
            }
            let session = &mut server.session;
            let feedback = &session.medias[0].video_feedback;
            assert_eq!(feedback[0].transport_cc, enabled);
            assert!(feedback.iter().skip(1).any(|f| f.transport_cc));
            let mut tx = SrtpContext::new(crypto, profile, &key, true);
            session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
            let packet = [0xb0, *feedback[0].pt, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0,
                          0xbe, 0xde, 0, 1, 0x31, 0, 1, 0, 0, 0, 0, 4];
            let header = RtpHeader::parse(&packet, &session.exts).unwrap();
            let wire = tx.protect_rtp(&packet, &header, 1);
            session.handle_rtp_receive(now, &wire);
            assert_eq!(session.twcc_rx_register.max_seq().is_some(), enabled, "withdraw={withdraw}");
        }
    }

    #[test]
    fn livekit_publisher_twcc_acknowledges_authenticated_ssrc_zero_video_probes() {
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let key = KeyingMaterial::new(&vec![0x61; profile.keying_material_len()]);
        let mut publisher = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default());
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        session.srtp_tx = Some(SrtpContext::new(crypto, profile, &key, false));
        session.enable_twcc_feedback();
        session.enable_livekit_publisher_twcc();

        let mut extensions = ExtensionMap::empty();
        extensions.set(3, Extension::TransportSequenceNumber);
        session.exts = extensions.clone();
        let vp8 = session
            .codec_config
            .iter()
            .find(|p| p.spec().codec == crate::format::Codec::Vp8)
            .unwrap();
        assert!(vp8.fb_transport_cc());
        let pt = vp8.pt();
        let mut media = Media::from_direct_api(
            Mid::from("v"),
            0,
            crate::media::MediaKind::Video,
            ExtensionMap::empty(),
        );
        media.set_remote_pts(vec![pt]);
        session.add_media(media);

        let mut protect = |sequence: u16| {
            let mut packet = vec![0xb0, *pt, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
            let [hi, lo] = sequence.to_be_bytes();
            packet[2..4].copy_from_slice(&[hi, lo]);
            packet.extend_from_slice(&[0xbe, 0xde, 0, 1, 0x31, hi, lo, 0, 0, 0, 0, 4]);
            let header = RtpHeader::parse(&packet, &extensions).unwrap();
            publisher.protect_rtp(&packet, &header, u64::from(sequence))
        };

        session.handle_rtp_receive(now, &protect(1));
        assert_eq!(session.twcc_rx_register.max_seq(), None);
        session.medias[0].set_remote_extmap(extensions.clone());

        let mut corrupt = protect(2);
        *corrupt.last_mut().unwrap() ^= 1;
        session.handle_rtp_receive(now, &corrupt);
        assert_eq!(session.twcc_rx_register.max_seq(), None);

        let traffic_before = session.node_traffic;
        for sequence in 3..=23 {
            session.handle_rtp_receive(now, &protect(sequence));
        }
        assert_eq!(session.node_traffic, traffic_before);
        assert!(session.pending_packet.is_none());
        let Some(Rtcp::Twcc(report)) = session.feedback_tx.front() else {
            panic!("authenticated video probe should trigger TWCC");
        };
        assert_eq!(report.ssrc, 0.into());
        assert_eq!(report.base_seq, 3);
        assert_eq!(report.status_count, 21);
        assert_eq!(report.delta.len(), 21);
        let wire = session.poll_feedback(now).unwrap();
        assert_eq!(wire[0] & 0x1f, 15);
        assert_eq!(wire[1], 205);
    }

    #[test]
    fn livekit_publisher_twcc_acknowledges_early_simulcast_rtx_padding() {
        check_early_rtx_binding(false, false, true);
    }

    #[test]
    fn early_simulcast_rtx_padding_does_not_survive_receiver_replacement() {
        check_early_rtx_binding(true, false, true);
    }

    #[test]
    fn early_simulcast_rtx_payload_binds_with_and_without_padding() {
        check_early_rtx_binding(false, true, false);
        check_early_rtx_binding(false, true, true);
    }

    fn check_early_rtx_binding(replace_receiver: bool, has_payload: bool, padding: bool) {
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let key = KeyingMaterial::new(&vec![0x61; profile.keying_material_len()]);
        let mut publisher = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default());
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        session.srtp_tx = Some(SrtpContext::new(crypto, profile, &key, false));
        session.enable_twcc_feedback();
        session.enable_livekit_publisher_twcc();

        let mut extensions = ExtensionMap::empty();
        extensions.set(1, Extension::RtpMid);
        extensions.set(2, Extension::RepairedRtpStreamId);
        extensions.set(3, Extension::TransportSequenceNumber);
        extensions.set(4, Extension::RtpStreamId);
        session.exts = extensions.clone();
        let vp8 = session
            .codec_config
            .iter()
            .find(|p| p.spec().codec == crate::format::Codec::Vp8)
            .unwrap();
        assert!(vp8.fb_transport_cc());
        let pt = vp8.pt();
        let rtx = vp8.resend().unwrap();
        let mut media = Media::from_direct_api(
            Mid::from("v"),
            0,
            crate::media::MediaKind::Video,
            ExtensionMap::empty(),
        );
        media.set_remote_pts(vec![pt]);
        media.remote_rtx.push(pt);
        session.add_media(media);

        let mut protect = |sequence: u16| {
            let flags = if padding { 0xb0 } else { 0x90 };
            let mut packet = vec![flags, *rtx, 0, 0, 0, 0, 0, 0, 0, 0, 0, 42];
            let [hi, lo] = sequence.to_be_bytes();
            packet[2..4].copy_from_slice(&[hi, lo]);
            packet.extend_from_slice(&[0xbe, 0xde, 0, 2, 0x10, b'v', 0x20, b'f', 0x31, hi, lo, 0]);
            if has_payload {
                packet.extend_from_slice(&[0, 1, 0x10, 0, 1]);
            }
            if padding {
                packet.extend_from_slice(&[0, 0, 0, 4]);
            }
            let header = RtpHeader::parse(&packet, &extensions).unwrap();
            publisher.protect_rtp(&packet, &header, u64::from(sequence))
        };

        session.medias[0].set_remote_extmap(extensions.clone());
        session.medias[0].set_rid_rx(crate::media::Rids::Specific(vec!["q".into()]));
        session.handle_rtp_receive(now, &protect(1));
        assert_eq!(session.twcc_rx_register.max_seq(), None);
        session.medias[0].set_rid_rx(crate::media::Rids::Specific(vec!["f".into()]));
        session.medias[0].remote_rtx.clear();

        session.handle_rtp_receive(now, &protect(0));
        assert_eq!(session.twcc_rx_register.max_seq(), None);
        session.medias[0].remote_rtx.push(pt);
        let mut corrupt = protect(2);
        *corrupt.last_mut().unwrap() ^= 1;
        session.handle_rtp_receive(now, &corrupt);
        assert_eq!(session.twcc_rx_register.max_seq(), None);

        assert!(session.medias[0].early_rtx.is_empty());
        let traffic_before = session.node_traffic;
        for sequence in 3..=23 {
            session.handle_rtp_receive(now, &protect(sequence));
        }
        assert_eq!(session.node_traffic, traffic_before);
        assert!(session.pending_packet.is_none());
        let Some(Rtcp::Twcc(report)) = session.feedback_tx.front() else {
            panic!("authenticated video probe should trigger TWCC");
        };
        assert_eq!(report.ssrc, 42.into());
        assert_eq!(report.base_seq, 3);
        assert_eq!(report.status_count, 21);
        assert_eq!(report.delta.len(), 21);
        assert!(!session.streams.has_stream_rx(42.into()));
        let wire = session.poll_feedback(now).unwrap();
        assert_eq!(wire[0] & 0x1f, 15);
        assert_eq!(wire[1], 205);
        assert_eq!(session.medias[0].early_rtx.len(), 1);
        if replace_receiver {
            session.medias[0].set_rid_rx(crate::media::Rids::Specific(vec!["q".into()]));
            session.medias[0].set_rid_rx(crate::media::Rids::Specific(vec!["f".into()]));
            assert!(session.medias[0].early_rtx.is_empty());
        }
        // Pion receiveForRtx associates the authenticated repair RID with
        // its receiver before receiveForRid assigns the primary SSRC.
        let mut packet = vec![0x90, *pt, 0, 1, 0, 0, 0, 1, 0, 0, 0, 77];
        packet.extend_from_slice(&[0xbe, 0xde, 0, 1, 0x10, b'v', 0x40, b'f', 0x10, 0, 1]);
        let header = RtpHeader::parse(&packet, &extensions).unwrap();
        let primary = publisher.protect_rtp(&packet, &header, 1);
        session.handle_rtp_receive(now, &primary);
        let stream = session.streams.stream_rx(&77.into()).unwrap();
        if replace_receiver {
            assert_eq!(stream.rtx(), None);
        } else {
            assert_eq!(stream.rtx(), Some(42.into()));
        }
        assert!(session.medias[0].early_rtx.is_empty());
    }

    #[test]
    fn fec_repair_with_media_pt_cannot_claim_dynamic_mid() {
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x61; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut tx = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default().enable_vp9(true));
        session.video_packet_events = true;
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        let params = session
            .codec_config
            .params()
            .iter()
            .find(|p| p.spec().codec == crate::format::Codec::Vp9)
            .copied()
            .unwrap();
        let mid = Mid::from("v");
        let mut media = Media::from_direct_api(
            mid,
            0,
            crate::media::MediaKind::Video,
            ExtensionMap::empty(),
        );
        media.set_remote_pts(vec![params.pt()]);
        session.add_media(media);
        session.enable_twcc_feedback = true;
        session.enable_livekit_publisher_twcc();
        session.exts.set(3, crate::rtp_::Extension::TransportSequenceNumber);
        session.streams.expect_stream_rx(101.into(), None, MidRid(mid, None), false);
        session.exts.set(1, crate::rtp_::Extension::RtpMid);
        session.fec.declare(crate::FecPair {
            media: 101.into(),
            repair: 201.into(),
            payload_type: 119.into(),
        });
        let wire = [
            0x90, *params.pt(), 0, 1, 0, 0, 0, 1, 0, 0, 0, 201,
            0xbe, 0xde, 0, 2, 0x10, b'v', 0x31, 1, 144, 0, 0, 0, 0xa8, 0x81, 0x23, 0x60, 0x82, 1,
        ];
        let header = RtpHeader::parse(&wire, &session.exts).unwrap();
        let packet = tx.protect_rtp(&wire, &header, 1);
        let mut corrupt = packet.to_vec();
        *corrupt.last_mut().unwrap() ^= 1;
        session.handle_rtp_receive(now, &corrupt);
        assert!(session.twcc_rx_register.max_seq().is_none());
        session.handle_rtp_receive(now, &packet);
        assert_eq!(session.twcc_rx_register.max_seq().map(|s| *s), Some(400));
        assert!(!session.streams.has_stream_rx(201.into()));
        assert!(session.fec.take().is_empty());

        session.fec.remove(201.into());
        let mut wire = wire;
        wire[3] = 2;
        wire[20] = 145;
        let header = RtpHeader::parse(&wire, &session.exts).unwrap();
        let packet = tx.protect_rtp(&wire, &header, 2);
        session.handle_rtp_receive(now, &packet);
        assert!(session.streams.has_stream_rx(201.into()));
    }

    #[test]
    fn original_packet_observer_receives_authenticated_incomplete_vp9_before_assembly_and_retires()
    {
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x61; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut tx = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default().enable_vp9(true));
        session.video_packet_events = true;
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        let params = session
            .codec_config
            .params()
            .iter()
            .find(|p| p.spec().codec == crate::format::Codec::Vp9)
            .copied()
            .unwrap();
        let mid = Mid::from("v");
        let mut media = Media::from_direct_api(
            mid,
            0,
            crate::media::MediaKind::Video,
            ExtensionMap::empty(),
        );
        media.set_remote_pts(vec![params.pt()]);
        session.add_media(media);
        session
            .streams
            .expect_stream_rx(101.into(), None, MidRid(mid, None), false);
        let mut actual_source = None;
        for sequence in 100u16..103 {
            let mut bytes = vec![0x80, *params.pt(), 0, 0, 0, 0, 0, 0, 0, 0, 0, 101];
            bytes[2..4].copy_from_slice(&sequence.to_be_bytes());
            bytes[4..8].copy_from_slice(&3000u32.to_be_bytes());
            // Genuine encrypted RTP, intentionally no E/marker or complete codec frame.
            let payload = [0xa8, 0x81, 0x23, 0x60, 0x82, sequence as u8];
            bytes.extend_from_slice(&payload);
            let header = RtpHeader::parse(&bytes, &ExtensionMap::empty()).unwrap();
            let encrypted = tx.protect_rtp(&bytes, &header, u64::from(sequence));
            let mut corrupt = encrypted.clone();
            *corrupt.last_mut().unwrap() ^= 1;
            session.handle_rtp_receive(now, &corrupt);
            assert!(
                session.pending_media_packets.is_empty(),
                "unauthenticated source cannot measure rates"
            );
            session.handle_rtp_receive(now, &encrypted);
            assert!(
                !session.pending_media_packets.is_empty(),
                "actual authenticated native producer queued this original packet before polling"
            );
            if sequence == 100 {
                assert!(
                    !session.ready_for_srtp(),
                    "fixture has not installed its real outgoing SRTP context yet"
                );
                assert!(
                    session.poll_event().is_none(),
                    "production events correctly wait for both SRTP directions"
                );
                assert!(
                    !session.pending_media_packets.is_empty(),
                    "readiness gating retains, rather than loses, the accepted source packet"
                );
                session.srtp_tx = Some(SrtpContext::new(crypto, profile, &key, false));
                assert!(session.ready_for_srtp());
            }
            let mut observed = None;
            while let Some(event) = session.poll_event() {
                match event {
                    Event::MediaPacket(packet) => {
                        assert!(observed.is_none());
                        observed = Some(packet)
                    }
                    Event::MediaData(_) => panic!("incomplete codec frame must not be fabricated"),
                    _ => {}
                }
            }
            assert!(
                session.poll_event_fallible(now).unwrap().is_none(),
                "original incomplete payload must not fabricate an assembled frame"
            );
            let packet =
                observed.expect("every accepted original packet emits before a final fragment");
            assert_ne!(packet.source_id, 0);
            if let Some(first) = actual_source {
                assert_eq!(
                    packet.source_id, first,
                    "one actual receiver lifetime remains stable across original fragments"
                );
            }
            actual_source = Some(packet.source_id);
            assert_eq!(*packet.packet.seq_no, u64::from(sequence));
            assert_eq!(packet.packet.payload.as_ref(), &payload);
            assert!(!packet.packet.header.marker);
            session.handle_rtp_receive(now, &encrypted);
            assert!(
                session.pending_media_packets.is_empty(),
                "duplicate source cannot inflate rates"
            );
        }
        // A single receive turn has an original and two FEC hole fills. None may
        // overwrite the others before the packet-level forwarding engine polls.
        session.fec.declare(crate::FecPair {
            media: 101u32.into(),
            repair: 201u32.into(),
            payload_type: 119u8.into(),
        });
        session.forwarding_timing_enabled = true;
        let mut wire = vec![0x80, *params.pt(), 0, 105, 0, 0, 0x0b, 0xb8, 0, 0, 0, 101];
        wire.extend_from_slice(&[0xa8, 0x81, 0x23, 0x60, 0x82, 105, 0x80]);
        let header = RtpHeader::parse(&wire, &ExtensionMap::empty()).unwrap();
        let encrypted = tx.protect_rtp(&wire, &header, 105);
        session.handle_rtp_receive(now, &encrypted);
        let traffic = session.node_traffic;
        let before = session.streams.take_receive_traffic().pop().unwrap();
        for seq in [103, 104] {
            wire[3] = seq;
            wire[17] = seq;
            assert!(session.inject_fec_recovered(now, &wire));
            assert!(!session.inject_fec_recovered(now, &wire));
        }
        assert_eq!(session.node_traffic, traffic);
        let mut sequences = Vec::new();
        while let Some(event) = session.poll_event() {
            if let Event::MediaPacket(p) = event {
                let seq = *p.packet.seq_no;
                assert_eq!(Some(p.source_id), actual_source);
                assert_eq!(p.received_out_of_order, seq != 105);
                assert_eq!(p.logical_rtp_bytes, wire.len());
                sequences.push(seq);
            }
        }
        assert_eq!(sequences, [105, 103, 104]);
        let recovered = session.streams.take_receive_traffic().pop().expect("recovery updates the media source");
        assert_eq!(recovered.bytes, before.bytes + 4 * wire.len() as u64);
        assert_eq!(recovered.packets, before.packets + 4);
        assert_eq!(recovered.expected_packets, before.expected_packets);
        assert_eq!(recovered.duplicates, before.duplicates + 2);

        // The real 104 arrives after FEC. Count a wire duplicate but never forward it twice.
        let header = RtpHeader::parse(&wire, &ExtensionMap::empty()).unwrap();
        let late = tx.protect_rtp(&wire, &header, 104);
        session.handle_rtp_receive(now, &late);
        let after = session.streams.take_receive_traffic().pop().unwrap();
        assert_eq!(after.duplicates, recovered.duplicates + 1);
        assert_eq!(after.bytes, recovered.bytes + wire.len() as u64);
        assert!(session.pending_media_packets.is_empty());
        // A sustained timestamp discontinuity can also be discovered by
        // reconstructed media before a new original arrives.
        session.rtp_stream_restart_detection = true;
        session.fec.take();
        let traffic = session.node_traffic;
        for i in 1..=5u8 {
            wire[3] = 105 + i;
            wire[4..8].copy_from_slice(&(u32::from(i) * 100).to_be_bytes());
            let at = now + Duration::from_millis(u64::from(i) * 260);
            assert_eq!(session.inject_fec_recovered(at, &wire), i == 5);
        }
        assert_eq!(session.node_traffic, traffic);
        assert!(matches!(session.fec.take().as_slice(),
            [crate::FecInput::Reset { ssrc }] if **ssrc == 101));
        let packet = session.pending_media_packets.pop_front().unwrap();
        assert_ne!(Some(packet.source_id), actual_source);
        assert_eq!(*packet.packet.seq_no, 110);
        session.pending_media_packets.push_back(packet);
        session.restart_receive_traffic("other".into());
        assert_eq!(session.pending_media_packets.len(), 1);
        assert!(session.fec.take().is_empty());
        session.restart_receive_traffic(mid);
        assert!(session.pending_media_packets.is_empty());
        assert!(matches!(session.fec.take().as_slice(),
            [crate::FecInput::Reset { ssrc }] if **ssrc == 101));
        session.remove_media(mid);
        assert!(session.pending_media_packets.is_empty());
        assert!(session.streams.stream_rx(&101.into()).is_none());
        let previous_source = actual_source.unwrap();
        let mut media = Media::from_direct_api(
            mid,
            0,
            crate::media::MediaKind::Video,
            ExtensionMap::empty(),
        );
        media.set_remote_pts(vec![params.pt()]);
        session.add_media(media);
        session
            .streams
            .expect_stream_rx(101.into(), None, MidRid(mid, None), false);
        let mut bytes = vec![0x80, *params.pt(), 0, 200, 0, 0, 0x17, 0x70, 0, 0, 0, 101];
        bytes.extend_from_slice(&[0xac, 7, 0, 7, 0x80]);
        let header = RtpHeader::parse(&bytes, &ExtensionMap::empty()).unwrap();
        let encrypted = tx.protect_rtp(&bytes, &header, 200);
        session.handle_rtp_receive(now + Duration::from_millis(1), &encrypted);
        let fresh = session
            .pending_media_packets
            .front()
            .expect("same SSRC/MID reuse receives real authenticated media in its new lifetime");
        assert_ne!(
            fresh.source_id, previous_source,
            "actual source identity, not merely SSRC, fences retired rate parsers"
        );
        assert!(
            session.ready_for_srtp(),
            "source receiver retirement retained the real transport crypto"
        );
        session.remove_media(mid);
        assert!(session.pending_media_packets.is_empty());
    }

    #[test]
    fn authenticated_primary_padding_reports_original_receive_order_without_timing_observer() {
        for timing in [false, true] {
            let now = Instant::now();
            let crypto = crate::crypto::test_default_provider();
            let profile = SrtpProfile::AES128_CM_SHA1_80;
            let material = vec![0x62; profile.keying_material_len()];
            let key = KeyingMaterial::new(&material);
            let mut tx = SrtpContext::new(crypto, profile, &key, true);
            let mut session = Session::new(&RtcConfig::default().enable_vp9(true));
            session.streams.publisher_nack = true;
            session.video_packet_events = true;
            session.forwarding_timing_enabled = timing;
            session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
            session.srtp_tx = Some(SrtpContext::new(crypto, profile, &key, false));
            let params = session
                .codec_config
                .params()
                .iter()
                .find(|p| p.spec().codec == crate::format::Codec::Vp9)
                .copied()
                .unwrap();
            let mid = Mid::from("v");
            let mut media = Media::from_direct_api(
                mid,
                0,
                crate::media::MediaKind::Video,
                ExtensionMap::empty(),
            );
            media.set_remote_pts(vec![params.pt()]);
            session.add_media(media);
            session
                .streams
                .expect_stream_rx(101.into(), None, MidRid(mid, None), false);
            for (index, (sequence, padding, out_of_order)) in [
                (1000u16, false, false),
                (1002, false, false),
                (1001, true, true),
                (1003, false, false),
                (1004, true, false),
                (1005, false, false),
            ]
            .into_iter()
            .enumerate()
            {
                if sequence == 1005 {
                    session.restart_receive_traffic("other".into());
                    let stream = session.streams.stream_rx(&101.into()).unwrap();
                    assert_eq!(stream.media_packets_received(), 3);
                    session.restart_receive_traffic(mid);
                }
                let mut bytes = vec![
                    if padding { 0xa0 } else { 0x80 },
                    *params.pt() | 0x80,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    101,
                ];
                bytes[2..4].copy_from_slice(&sequence.to_be_bytes());
                bytes[4..8].copy_from_slice(&(3000 * (u32::from(sequence) - 999)).to_be_bytes());
                if padding {
                    bytes.extend_from_slice(&[0, 0, 0, 4]);
                } else {
                    bytes.extend_from_slice(&[0xbc, 0x81, sequence as u8, 0, 0x80, 0]);
                }
                let header = RtpHeader::parse(&bytes, &ExtensionMap::empty()).unwrap();
                let encrypted = tx.protect_rtp(&bytes, &header, u64::from(sequence));
                let at = now + Duration::from_millis(index as u64);
                let deadline = session.streams.stream_rx(&101.into()).unwrap().paused_at();
                session.handle_rtp_receive(at, &encrypted);
                if padding {
                    assert!(deadline.is_some());
                    assert_eq!(session.streams.stream_rx(&101.into()).unwrap().paused_at(), deadline);
                }
                let mut packet = None;
                while let Some(event) = session.poll_event() {
                    if let Event::MediaPacket(value) = event {
                        assert!(packet.is_none());
                        packet = Some(value)
                    }
                }
                let packet=packet.expect("each authenticated nonduplicate initialized primary, including padding, has its actual packet observer event");
                assert_eq!(*packet.packet.seq_no, u64::from(sequence));
                assert_eq!(
                    packet.received_out_of_order, out_of_order,
                    "receive order comes from the source admission flow, never optional telemetry"
                );
                assert_eq!(packet.packet.payload.is_empty(), padding);
                assert_eq!(packet.packet.forwarding_observation().is_some(), timing);
                while session.poll_event_fallible(at).unwrap().is_some() {}
                session.handle_rtp_receive(at, &encrypted);
                assert!(
                    session.pending_media_packets.is_empty(),
                    "authenticated replay cannot produce a second padding/control transition"
                );
            }
            // A new packet tracker starts with no previous count. Its first
            // sample must exclude all packets from the retired publication.
            let stream = session.streams.stream_rx(&101.into()).unwrap();
            assert_eq!(stream.media_packets_received(), 1);
            session.remove_media(mid);
            assert!(session.pending_media_packets.is_empty());
        }
    }

    #[test]
    fn session_mtu_matches_config() {
        let cfg = RtcConfig::default();
        let s = Session::new(&cfg);
        assert_eq!(s.mtu(), DATAGRAM_MTU_TARGET);

        let cfg = RtcConfig::default().set_mtu(900..=1280);
        let s = Session::new(&cfg);
        assert_eq!(s.mtu(), 900);
    }

    #[test]
    fn authenticated_fragmented_frame_preserves_each_arrival_and_original_out_of_order_flag() {
        for enabled in [false, true] {
            let start = Instant::now();
            let crypto = crate::crypto::test_default_provider();
            let profile = SrtpProfile::AES128_CM_SHA1_80;
            let material = vec![0x61; profile.keying_material_len()];
            let key = KeyingMaterial::new(&material);
            let mut tx = SrtpContext::new(crypto, profile, &key, true);
            let mut session = Session::new(&RtcConfig::default());
            session.forwarding_timing_enabled = enabled;
            session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
            let params = session
                .codec_config
                .params()
                .iter()
                .find(|p| p.spec().codec == crate::format::Codec::Vp8)
                .copied()
                .unwrap();
            let mid = Mid::from("v");
            let mut media = Media::from_direct_api(
                mid,
                0,
                crate::media::MediaKind::Video,
                ExtensionMap::empty(),
            );
            media.set_remote_pts(vec![params.pt()]);
            session.add_media(media);
            session
                .streams
                .expect_stream_rx(101.into(), None, MidRid(mid, None), false);
            // A complete codec frame has three distinct real encrypted RTP
            // packets; the middle sequence arrives last and is out of order.
            for (sn, ms, marker, payload) in [
                (100u16, 0u64, false, vec![0x10, 0, 0]),
                (102, 40, true, vec![0, 2]),
                (101, 60, false, vec![0, 1]),
            ] {
                let mut bytes = vec![
                    0x80,
                    *params.pt() | if marker { 0x80 } else { 0 },
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    101,
                ];
                bytes[2..4].copy_from_slice(&sn.to_be_bytes());
                bytes[4..8].copy_from_slice(&3000u32.to_be_bytes());
                bytes.extend_from_slice(&payload);
                let header = RtpHeader::parse(&bytes, &ExtensionMap::empty()).unwrap();
                let encrypted = tx.protect_rtp(&bytes, &header, u64::from(sn));
                session.handle_rtp_receive(start + Duration::from_millis(ms), &encrypted);
            }
            let event = session
                .poll_event_fallible(start + Duration::from_secs(1))
                .unwrap()
                .expect("actual SRTP codec frame must assemble");
            let Event::MediaData(data) = event else {
                panic!("expected actual media frame")
            };
            if enabled {
                assert_eq!(data.forwarding_packets().len(), 3);
                let times = data
                    .forwarding_packets()
                    .iter()
                    .map(|p| {
                        (
                            p.received.duration_since(start).as_millis(),
                            p.out_of_order,
                            p.buffered,
                        )
                    })
                    .collect::<Vec<_>>();
                assert_eq!(
                    times,
                    vec![(0, false, false), (60, true, false), (40, false, false)]
                );
            } else {
                assert!(
                    data.forwarding_packets().is_empty(),
                    "disabled instrumentation must not allocate a packet cohort"
                );
            }
            assert!(
                session
                    .poll_event_fallible(start + Duration::from_secs(1))
                    .unwrap()
                    .is_none(),
                "one frame consumes its timing cohort exactly once"
            );
            drop(data);
            session.remove_media(mid);
            assert!(session.medias.is_empty());
            assert!(
                session.streams.stream_rx(&101.into()).is_none(),
                "retirement releases bounded packet/metadata owners together"
            );
        }
    }

    #[test]
    fn reordered_video_keeps_the_in_order_codec_and_original_wire_pt() {
        use crate::format::Codec;

        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x45; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut tx = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default().enable_vp9(true));
        session.streams.publisher_nack = true;
        session.video_packet_events = true;
        session.all_video_packet_events = true;
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        let pt = |codec| session.codec_config.params().iter()
            .find(|p| p.spec().codec == codec).unwrap().pt();
        let (vp8, vp9) = (pt(Codec::Vp8), pt(Codec::Vp9));
        let mid = Mid::from("v");
        let mut media = Media::from_direct_api(
            mid, 0, crate::media::MediaKind::Video, ExtensionMap::empty(),
        );
        media.set_remote_pts(vec![vp8, vp9]);
        session.add_media(media);
        session.streams.expect_stream_rx(101.into(), Some(202.into()), MidRid(mid, None), false);

        session.fec.declare(crate::FecPair {
            media: 101u32.into(),
            repair: 201u32.into(),
            payload_type: 119u8.into(),
        });
        for (sn, wire, active) in [
            (10u8, vp8, vp8), (12, vp9, vp9), (11, vp8, vp9),
            (13, vp8, vp8), (15, vp8, vp8), (14, vp9, vp8), (16, vp9, vp9),
        ] {
            let bytes = [0x80, *wire | 0x80, 0, sn, 0, 0, 0, sn, 0, 0, 0, 101, 0x1c, 1, 2, 3];
            if matches!(sn, 14 | 16) {
                assert!(session.inject_fec_recovered(now, &bytes));
            } else {
                let header = RtpHeader::parse(&bytes, &ExtensionMap::empty()).unwrap();
                let encrypted = tx.protect_rtp(&bytes, &header, u64::from(sn));
                session.handle_rtp_receive(now, &encrypted);
            }
            let event = session.pending_media_packets.pop_front().unwrap();
            assert_eq!(event.received_out_of_order, matches!(sn, 11 | 14));
            assert_eq!(event.packet.header.payload_type, wire);
            assert_eq!(event.params.pt(), active, "sequence {sn}");
        }

        // FlexFEC recovered the first packet of the new VP9 run. An RTX
        // carrying the old codec cannot consume the next original sequence.
        for (sn, codec) in [(30u8, vp8), (31, vp9), (32, vp9)] {
            let rtx = main_payload_params(&session.codec_config, codec).unwrap().resend().unwrap();
            let bytes = [0x80, *rtx | 0x80, 0, sn, 0, 0, 0, 17, 0, 0, 0, 202, 0, 17, 0x1c, 1, 2, 3];
            let header = RtpHeader::parse(&bytes, &ExtensionMap::empty()).unwrap();
            let encrypted = tx.protect_rtp(&bytes, &header, u64::from(sn));
            let at = if sn == 32 { now + Duration::from_secs(1) } else { now };
            session.handle_rtp_receive(at, &encrypted);
            let packet = session.pending_media_packets.pop_front();
            if codec == vp8 {
                assert!(packet.is_none(), "retired RTX codec admitted after FlexFEC switch");
            } else if sn == 32 {
                assert!(packet.is_none(), "duplicate RTX must not redeliver");
                assert_eq!(session.regular_feedback_at(), Some(at));
            } else {
                let packet = packet.unwrap();
                assert_eq!(packet.params.pt(), vp9);
                assert_eq!(*packet.packet.seq_no, 17);
            }
        }
        let inputs = session.fec.take();
        assert_eq!(inputs.iter().filter(|input| matches!(input,
            crate::FecInput::Rtx { ssrc, seq: 17, padding_only: false } if **ssrc == 101
        )).count(), 1);
        // RTX delivered OSN 17 first. The FEC decoder can still reconstruct
        // it because retransmissions cannot serve as protected media.
        let before = session.streams.take_receive_traffic().pop().unwrap();
        let network = session.node_traffic;
        let recovered = [0x80, *vp9 | 0x80, 0, 17, 0, 0, 0, 17, 0, 0, 0, 101, 0x1c, 1, 2, 3];
        assert!(!session.inject_fec_recovered(now + Duration::from_secs(1), &recovered));
        assert!(session.pending_media_packets.is_empty());
        assert_eq!(session.node_traffic, network);
        let after = session.streams.take_receive_traffic().pop().unwrap();
        assert_eq!(after.duplicates, before.duplicates + 1);
        assert_eq!(after.bytes, before.bytes + recovered.len() as u64);
        assert_eq!(after.expected_packets, before.expected_packets);
    }

    #[test]
    fn withdrawn_layer_does_not_replay_media_or_clock_when_restored_before_poll() {
        use crate::util::InstantExt;

        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x63; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut tx = SrtpContext::new(crypto, profile, &key, true);
        let mut rtc = crate::Rtc::new(now);
        let session = &mut rtc.session;
        session.streams.publisher_nack = true;
        session.rtp_mode = true;
        session.video_packet_events = true;
        session.all_video_packet_events = true;
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        session.srtp_tx = Some(SrtpContext::new(crypto, profile, &key, false));
        let pt = session.codec_config.params().iter()
            .find(|p| p.spec().codec == crate::format::Codec::Vp8).unwrap().pt();
        let mid = Mid::from("v");
        let mut media = Media::from_direct_api(
            mid, 0, crate::media::MediaKind::Video, ExtensionMap::empty(),
        );
        media.set_remote_pts(vec![pt]);
        session.add_media(media);
        for id in [101u32, 102] {
            session.streams.expect_stream_rx(id.into(), None, MidRid(mid, None), false);
        }
        rtc.direct_api().set_depayload_sources(mid, &[101, 102]);
        let mut send = |rtc: &mut crate::Rtc, sn: u8, ssrc: u8| {
            let bytes = [0x80, *pt | 0x80, 0, sn, 0, 0, 0, sn, 0, 0, 0, ssrc, 0x10, 1, 0, 0];
            let header = RtpHeader::parse(&bytes, &ExtensionMap::empty()).unwrap();
            rtc.session.handle_rtp_receive(now, &tx.protect_rtp(&bytes, &header, u64::from(sn)));
            let mut sr = [0u8; 28];
            sr[..4].copy_from_slice(&[0x80, 200, 0, 6]);
            sr[7] = ssrc;
            sr[8..16].copy_from_slice(&now.to_system_time().as_ntp_64().to_be_bytes());
            sr[19] = sn;
            rtc.session.handle_rtcp_receive(now, &tx.protect_rtcp(&sr));
        };
        let drain = |rtc: &mut crate::Rtc| {
            let mut events = Vec::new();
            while let Some(event) = rtc.session.poll_event() {
                match event {
                    Event::StreamPaused(p) if !p.paused => events.push(("resume", *p.ssrc)),
                    Event::MediaPacket(p) => events.push(("media", *p.packet.header.ssrc)),
                    Event::RtpPacket(p) => events.push(("rtp", *p.header.ssrc)),
                    Event::SenderFeedback(f) => events.push(("sr", *f.sender_info.ssrc)),
                    _ => {}
                }
            }
            events
        };
        send(&mut rtc, 1, 102);
        send(&mut rtc, 1, 101);
        rtc.direct_api().set_depayload_sources(mid, &[102]);
        rtc.direct_api().set_depayload_sources(mid, &[101, 102]);
        assert_eq!(drain(&mut rtc), [("resume", 102), ("media", 102), ("sr", 102)]);
        send(&mut rtc, 2, 101);
        assert_eq!(drain(&mut rtc), [("resume", 101), ("media", 101), ("rtp", 101), ("sr", 101)]);
    }

    #[test]
    fn late_srtp_on_removed_rid_cannot_reenter_packet_forwarding() {
        use crate::media::Rids;

        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x63; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut tx = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default());
        session.rtp_mode = true;
        session.video_packet_events = true;
        session.all_video_packet_events = true;
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        session.srtp_tx = Some(SrtpContext::new(crypto, profile, &key, false));
        let pt = session.codec_config.params().iter()
            .find(|p| p.spec().codec == crate::format::Codec::Vp8).unwrap().pt();
        let mid = Mid::from("v");
        let mut media = Media::from_direct_api(
            mid, 0, crate::media::MediaKind::Video, ExtensionMap::empty(),
        );
        media.set_remote_pts(vec![pt]);
        let low = "q".into();
        let high = "f".into();
        media.set_rid_rx(Rids::Specific(vec![low, high]));
        session.add_media(media);
        for (ssrc, rid) in [(101, low), (102, high)] {
            session.streams.expect_stream_rx(ssrc.into(), None, MidRid(mid, Some(rid)), false);
        }
        for (sn, ssrc, expected) in [(1u8, 101, 1), (2, 101, 0), (3, 102, 1), (4, 102, 1)] {
            if sn == 2 {
                session.media_by_mid_mut(mid).unwrap().set_rid_rx(Rids::Specific(vec![high]));
                // The first packet was accepted before renegotiation, but
                // neither its resume nor either packet event may escape now.
                while let Some(event) = session.poll_event() {
                    assert!(!matches!(event,
                        Event::StreamPaused(_) | Event::MediaPacket(_) | Event::RtpPacket(_)
                    ));
                }
            }
            let bytes = [0x80, *pt | 0x80, 0, sn, 0, 0, 0, sn, 0, 0, 0, ssrc, 0x10, 1, 0, 0];
            let header = RtpHeader::parse(&bytes, &ExtensionMap::empty()).unwrap();
            let encrypted = tx.protect_rtp(&bytes, &header, u64::from(sn));
            session.handle_rtp_receive(now, &encrypted);
            assert_eq!(session.pending_media_packets.len(), expected, "packet {sn}");
            if sn == 3 {
                let mut events = Vec::new();
                while let Some(event) = session.poll_event() {
                    match event {
                        Event::StreamPaused(p) if !p.paused => events.push(("resume", *p.ssrc)),
                        Event::MediaPacket(p) => events.push(("media", *p.packet.header.ssrc)),
                        Event::RtpPacket(p) => events.push(("rtp", *p.header.ssrc)),
                        _ => {}
                    }
                }
                assert_eq!(events, [("resume", 102), ("media", 102), ("rtp", 102)]);
            }
        }
        assert_eq!(*session.pending_packet.as_ref().unwrap().header.ssrc, 102);
        assert!(session.remove_stream_rx(101.into()));
        assert!(session.pending_packet.is_some());
        session.remove_media(mid);
        assert!(session.pending_packet.is_none());
    }

    #[test]
    fn actual_srtp_vp9_packet_layers_survive_assembly_without_last_packet_aliasing() {
        let start = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x63; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut tx = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default());
        session.forwarding_timing_enabled = true;
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        let params = session
            .codec_config
            .params()
            .iter()
            .find(|p| p.spec().codec == crate::format::Codec::Vp9)
            .copied()
            .unwrap();
        let mid = Mid::from("v");
        let mut media = Media::from_direct_api(
            mid,
            0,
            crate::media::MediaKind::Video,
            ExtensionMap::empty(),
        );
        media.set_remote_pts(vec![params.pt()]);
        session.add_media(media);
        session
            .streams
            .expect_stream_rx(101.into(), None, MidRid(mid, None), false);
        for (spatial, ms) in [(0u16, 0u64), (2, 40), (1, 60)] {
            let sn = 1000 + spatial;
            let mut bytes = vec![
                0x80,
                *params.pt() | if spatial == 2 { 0x80 } else { 0 },
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                101,
            ];
            bytes[2..4].copy_from_slice(&sn.to_be_bytes());
            bytes[4..8].copy_from_slice(&3000u32.to_be_bytes());
            bytes.extend_from_slice(&[
                0x3c,
                0x20 | ((spatial as u8) << 1) | u8::from(spatial > 0),
                0x80 + spatial as u8,
                0,
            ]);
            let header = RtpHeader::parse(&bytes, &ExtensionMap::empty()).unwrap();
            let encrypted = tx.protect_rtp(&bytes, &header, u64::from(sn));
            session.handle_rtp_receive(start + Duration::from_millis(ms), &encrypted);
        }
        let Event::MediaData(data) = session
            .poll_event_fallible(start + Duration::from_secs(1))
            .unwrap()
            .expect("real encrypted VP9 spatial frame")
        else {
            panic!("expected media")
        };
        let actual = data
            .forwarding_packets()
            .iter()
            .map(|p| {
                (
                    p.sequence,
                    p.spatial,
                    p.temporal,
                    p.extension_index,
                    p.out_of_order,
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            actual,
            vec![
                (1000, Some(0), Some(1), 0, false),
                (1001, Some(1), Some(1), 1, true),
                (1002, Some(2), Some(1), 2, false)
            ]
        );
        assert_eq!(data.data.as_ref(), &[0x80, 0, 0x81, 0, 0x82, 0]);
    }

    // Feedback eligibility is looked up by MID even in direct RTP mode.
    fn add_twcc_video(session: &mut Session, pt: Pt, exts: ExtensionMap) {
        let mut media = Media::from_direct_api(
            Mid::from("v"),
            0,
            crate::media::MediaKind::Video,
            exts,
        );
        media.set_remote_pts(vec![pt]);
        session.add_media(media);
    }

    #[test]
    fn authenticated_duplicate_osn_and_replay_still_acknowledge_fresh_transport_sequences() {
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x62; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut tx = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default().set_rtp_mode(true));
        session.streams.publisher_nack = true;
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        let params = session
            .codec_config
            .params()
            .iter()
            .find(|p| p.spec().codec == crate::format::Codec::Vp8 && p.resend().is_some())
            .copied()
            .unwrap();
        let other = session
            .codec_config
            .params()
            .iter()
            .find(|p| p.spec().codec == crate::format::Codec::Vp9 && p.resend().is_some())
            .copied()
            .unwrap();
        session.streams.expect_stream_rx(
            101.into(),
            Some(201.into()),
            MidRid("v".into(), None),
            false,
        );
        let mut exts = ExtensionMap::empty();
        exts.set(3, Extension::TransportSequenceNumber);
        add_twcc_video(&mut session, params.pt(), exts.clone());
        session.medias[0].set_remote_pts(vec![params.pt(), other.pt()]);
        session.exts = exts.clone();
        let mut feed = |session: &mut Session,
                        repair_pt: Option<crate::rtp_::Pt>,
                        sn: u16,
                        tcc: u16,
                        payload: &[u8]| {
            let mut bytes = vec![
                0x90,
                *repair_pt.unwrap_or(params.pt()),
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
                0,
            ];
            bytes[2..4].copy_from_slice(&sn.to_be_bytes());
            bytes[4..8].copy_from_slice(&3000u32.to_be_bytes());
            bytes[8..12].copy_from_slice(
                &(if repair_pt.is_some() { 201u32 } else { 101u32 }).to_be_bytes(),
            );
            bytes.extend_from_slice(&[0xbe, 0xde, 0, 1, 0x31, (tcc >> 8) as u8, tcc as u8, 0]);
            bytes.extend_from_slice(payload);
            let header = RtpHeader::parse(&bytes, &exts).unwrap();
            let encrypted = tx.protect_rtp(&bytes, &header, u64::from(sn));
            session.handle_rtp_receive(now, &encrypted);
        };
        feed(&mut session, None, 100, 400, &[0x10, 0, 1]);
        assert!(session.pending_packet.take().is_some());
        session.streams.take_receive_traffic();
        for (outer, tcc, payload) in [
            (10u16, 401u16, vec![0, 100]),
            (11, 402, vec![0, 100, 0x10, 0, 1]),
            (11, 403, vec![0, 100, 0x10, 0, 1]),
        ] {
            feed(&mut session, params.resend(), outer, tcc, &payload);
            assert!(
                session.pending_packet.is_none(),
                "duplicate original media must never redeliver"
            );
            assert_eq!(
                session.twcc_rx_register.max_seq().map(|s| *s),
                Some(u64::from(tcc)),
                "fresh transport delivery must not appear lost because media OSN repeats"
            );
            assert_eq!(
                session.max_rx_seq_lookup[&201.into()],
                SeqNo::from(u64::from(outer))
            );
        }
        let source = session.streams.take_receive_traffic().pop().unwrap();
        assert_eq!(
            (source.packets, source.expected_packets, source.duplicates),
            (4, 1, 3)
        );
        // A delayed repair for another negotiated codec must not consume
        // the original sequence number in the active VP8 receiver.
        feed(&mut session, other.resend(), 12, 404, &[0, 101, 0x10, 0, 1]);
        assert!(session.pending_packet.is_none());
        assert_eq!(session.twcc_rx_register.max_seq().map(|s| *s), Some(404));
        assert!(session.streams.take_receive_traffic().is_empty());
        feed(
            &mut session,
            params.resend(),
            13,
            405,
            &[0, 101, 0x10, 0, 1],
        );
        assert_eq!(*session.pending_packet.take().unwrap().seq_no, 101);
        session.streams.take_receive_traffic();
        // A primary PT on the RTX SSRC is not a primary arrival, even if
        // its sequence number is exactly the next expected media packet.
        feed(&mut session, Some(params.pt()), 102, 406, &[0x10, 0, 1]);
        assert!(session.pending_packet.is_none());
        assert_eq!(session.twcc_rx_register.max_seq().map(|s| *s), Some(406));
        assert!(session.streams.take_receive_traffic().is_empty());
        feed(&mut session, None, 102, 407, &[0x10, 0, 1]);
        let packet = session.pending_packet.take().unwrap();
        assert_eq!((*packet.header.ssrc, *packet.seq_no), (101, 102));

        let stream = session.streams.stream_rx(&101.into()).unwrap();
        stream.handle_timeout(stream.paused_at().unwrap());
        assert!(stream.poll_paused().unwrap().paused);
        feed(&mut session, params.resend(), 14, 408, &[0, 103]);
        assert_eq!(session.twcc_rx_register.max_seq().map(|s| *s), Some(408));
        assert!(session.pending_packet.is_none());
        assert!(session.streams.poll_stream_paused(&session.medias).is_none());
        feed(&mut session, None, 104, 409, &[0x10, 0, 1]);
        assert!(!session.streams.poll_stream_paused(&session.medias).unwrap().paused);
    }

    #[test]
    fn authenticated_timestamp_rejection_and_restart_keep_crypto_and_twcc_alive() {
        for (enabled, rtx) in [(false, false), (true, false), (true, true)] {
            let now = Instant::now();
            let crypto = crate::crypto::test_default_provider();
            let profile = SrtpProfile::AES128_CM_SHA1_80;
            let material = vec![0x51; profile.keying_material_len()];
            let key = KeyingMaterial::new(&material);
            let mut tx = SrtpContext::new(crypto, profile, &key, true);
            let mut session = Session::new(&RtcConfig::default().set_rtp_mode(true));
            session.streams.publisher_nack = true;
            session.rtp_stream_restart_detection = enabled;
            session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
            let params = session
                .codec_config
                .params()
                .iter()
                .find(|p| p.spec().codec == crate::format::Codec::Vp8)
                .copied()
                .unwrap();
            let mid = Mid::from("v");
            session.streams.expect_stream_rx(
                101.into(),
                Some(201.into()),
                MidRid(mid, None),
                false,
            );
            session.fec.declare(crate::fec_repair::FecPair {
                media: 101.into(),
                repair: 301.into(),
                payload_type: 119.into(),
            });
            let mut exts = ExtensionMap::empty();
            exts.set(3, Extension::TransportSequenceNumber);
            add_twcc_video(&mut session, params.pt(), exts.clone());
            session.exts = exts.clone();
            let mut feed = |session: &mut Session, sn: u16, ts: u32, transport: u16, ms: u64| {
                let mut bytes = vec![0u8; 12];
                bytes[0] = 0x90;
                bytes[1] = *params.pt();
                bytes[2..4].copy_from_slice(&sn.to_be_bytes());
                bytes[4..8].copy_from_slice(&ts.to_be_bytes());
                bytes[8..12].copy_from_slice(&101u32.to_be_bytes());
                bytes.extend_from_slice(&[
                    0xbe,
                    0xde,
                    0,
                    1,
                    0x31,
                    (transport >> 8) as u8,
                    transport as u8,
                    0,
                ]);
                if rtx && (1001..=1005).contains(&sn) {
                    bytes[1] = *params.resend().unwrap();
                    bytes[8..12].copy_from_slice(&201u32.to_be_bytes());
                    bytes.extend_from_slice(&sn.to_be_bytes());
                }
                bytes.extend_from_slice(&[0x10, 0, 1]);
                let header = RtpHeader::parse(&bytes, &exts).unwrap();
                let protected = tx.protect_rtp(&bytes, &header, u64::from(sn));
                session.handle_rtp_receive(now + Duration::from_millis(ms), &protected);
            };
            feed(&mut session, 1000, 90000, 400, 0);
            assert!(session.pending_packet.take().is_some());
            let old = session.streams.take_receive_traffic().pop().unwrap();
            for i in 1..=5 {
                feed(
                    &mut session,
                    1000 + i,
                    i as u32 * 1000,
                    400 + i,
                    i as u64 * 260,
                );
                assert_eq!(
                    session.twcc_rx_register.max_seq().map(|s| *s),
                    Some(u64::from(400 + i))
                );
                assert_eq!(
                    session.pending_packet.take().is_some(),
                    enabled && i == 5,
                    "fifth rejected packet must replay only when enabled"
                );
                if i == 4 {
                    // Buffer.Write checks RTCP after ingestion even if the
                    // timestamp was rejected. Only SN 1000 entered the report.
                    let at = now + Duration::from_millis(1040);
                    assert_eq!(session.regular_feedback_at(), Some(at), "rtx={rtx}");
                    session.handle_timeout(at).unwrap();
                    assert!(session.feedback_tx.iter().any(|packet| matches!(packet,
                        Rtcp::ReceiverReport(rr) if rr.reports[0].max_seq == 1001
                            && rr.reports[0].packets_lost == 0
                    )));
                    assert_eq!(session.regular_feedback_at(), None);
                }
            }
            let resets: Vec<_> = session
                .fec
                .take()
                .into_iter()
                .filter_map(|input| match input {
                    crate::fec_repair::FecInput::Reset { ssrc } => Some(*ssrc),
                    _ => None,
                })
                .collect();
            assert_eq!(
                resets,
                if enabled { vec![101] } else { vec![] },
                "rtx={rtx}"
            );
            let snapshots = session.streams.take_receive_traffic();
            if enabled {
                assert!(
                    snapshots.iter().any(|s| s.source_id == old.source_id
                        && s.discarded_on_restart
                        && s.retired)
                );
                let new = snapshots
                    .iter()
                    .find(|s| s.restarted_from == Some(old.source_id))
                    .unwrap();
                assert_eq!((new.packets, new.expected_packets, new.bytes), (1, 1, 23));
                assert_ne!(new.source_id, old.source_id);
            } else {
                assert!(
                    snapshots.is_empty(),
                    "disabled detector cannot commit rejected packets"
                );
            }
            feed(
                &mut session,
                1006,
                if enabled { 8000 } else { 93000 },
                406,
                1350,
            );
            assert!(
                session.pending_packet.take().is_some(),
                "future authenticated media must continue without a new DTLS/transport"
            );
            assert!(session.srtp_rx.is_some());
        }
        // Media's forced sequence rollover must never change the SRTP nonce ROC.
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let bytes = vec![0x52; profile.keying_material_len()];
        let key = KeyingMaterial::new(&bytes);
        let mut tx = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default().set_rtp_mode(true));
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        let pt = session
            .codec_config
            .params()
            .iter()
            .find(|p| p.spec().codec == crate::format::Codec::Vp8)
            .unwrap()
            .pt();
        session
            .streams
            .expect_stream_rx(101.into(), None, MidRid("v".into(), None), false);
        for (index, (sn, ts)) in [(30000u16, 100000u32), (1000, 103000), (1001, 106000)]
            .into_iter()
            .enumerate()
        {
            let mut bytes = vec![0x80, *pt, 0, 0, 0, 0, 0, 0, 0, 0, 0, 101];
            bytes[2..4].copy_from_slice(&sn.to_be_bytes());
            bytes[4..8].copy_from_slice(&ts.to_be_bytes());
            bytes.extend_from_slice(&[0x10, 0, 1]);
            let header = RtpHeader::parse(&bytes, &ExtensionMap::empty()).unwrap();
            let encrypted = tx.protect_rtp(&bytes, &header, u64::from(sn));
            session.handle_rtp_receive(now + Duration::from_millis(index as u64 * 33), &encrypted);
            assert!(
                session.pending_packet.take().is_some(),
                "media forced rollover must not poison next SRTP nonce"
            );
        }
        let source = session.streams.take_receive_traffic().pop().unwrap();
        assert_eq!(source.expected_packets, 66538 - 30000);
        assert_eq!(source.packets, 3);
        assert_eq!(session.max_rx_seq_lookup[&101.into()], SeqNo::from(30000));
    }

    #[test]
    fn authenticated_repair_length_boundary_counts_osn_only_without_delivering_empty_media() {
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x41; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut tx = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default().set_rtp_mode(true));
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        let params = session
            .codec_config
            .params()
            .iter()
            .find(|p| p.spec().codec == crate::format::Codec::Vp8 && p.resend().is_some())
            .copied()
            .unwrap();
        session.streams.publisher_nack = true;
        let mid = Mid::from("v");
        session
            .streams
            .expect_stream_rx(101.into(), Some(201.into()), MidRid(mid, None), false);
        // Actual primary padding at SN100 arrives before real media. Its
        // transport sequence399 must be acknowledged without poisoning SN100.
        let mut exts = ExtensionMap::empty();
        exts.set(3, Extension::TransportSequenceNumber);
        add_twcc_video(&mut session, params.pt(), exts.clone());
        session.exts = exts.clone();
        let mut padding = vec![0u8; 12];
        padding[0] = 0xb0;
        padding[1] = *params.pt();
        padding[2..4].copy_from_slice(&100u16.to_be_bytes());
        padding[4..8].copy_from_slice(&3000u32.to_be_bytes());
        padding[8..12].copy_from_slice(&101u32.to_be_bytes());
        padding.extend_from_slice(&[0xbe, 0xde, 0, 1, 0x31, 1, 143, 0]);
        padding.extend_from_slice(&[0, 0, 0, 4]);
        let header = RtpHeader::parse(&padding, &exts).unwrap();
        let protected = tx.protect_rtp(&padding, &header, 100);
        session.handle_rtp_receive(now, &protected);
        assert_eq!(session.twcc_rx_register.max_seq().map(|v| *v), Some(399));
        assert!(session.streams.take_receive_traffic().is_empty());
        assert!(session.pending_packet.is_none());
        let mut feed = |session: &mut Session, repair: bool, seq: u16, payload: &[u8]| {
            let mut bytes = vec![0u8; 12];
            bytes[0] = 0x80;
            bytes[1] = if repair {
                *params.resend().unwrap()
            } else {
                *params.pt()
            };
            bytes[2..4].copy_from_slice(&seq.to_be_bytes());
            bytes[4..8].copy_from_slice(&3000u32.to_be_bytes());
            bytes[8..12].copy_from_slice(&(if repair { 201u32 } else { 101 }).to_be_bytes());
            bytes.extend_from_slice(payload);
            let header = RtpHeader::parse(&bytes, &ExtensionMap::empty()).unwrap();
            let protected = tx.protect_rtp(&bytes, &header, u64::from(seq));
            session.handle_rtp_receive(now, &protected);
        };
        feed(&mut session, true, 8, &[0, 100, 0x10, 0, 1]);
        feed(&mut session, true, 9, &[0, 100]);
        assert!(
            session
                .streams
                .take_receive_traffic()
                .iter()
                .all(|s| s.first_at.is_none())
        );
        assert!(session.pending_packet.is_none());
        feed(&mut session, false, 100, &[0x10, 0, 1]);
        assert!(
            session.pending_packet.take().is_some(),
            "real primary initializes and delivers"
        );
        let started = session.streams.take_receive_traffic().pop().unwrap();
        assert_eq!(
            (started.packets, started.expected_packets, started.bytes),
            (1, 1, 15)
        );
        let raw_before = session.node_traffic;
        feed(&mut session, true, 10, &[0]);
        assert!(
            session.pending_packet.is_none(),
            "authenticated truncated OSN is rejected"
        );
        assert!(session.streams.take_receive_traffic().is_empty());
        assert_eq!(
            session.node_traffic, raw_before,
            "short repair is not a logical RTP input"
        );
        session.fec.declare(crate::FecPair {
            media: 101u32.into(),
            repair: 301u32.into(),
            payload_type: 119u8.into(),
        });
        feed(&mut session, true, 11, &[0, 100]);
        assert!(
            session.pending_packet.is_none(),
            "OSN-only duplicate counts without delivery"
        );
        let duplicated = session.streams.take_receive_traffic().pop().unwrap();
        assert_eq!(
            (
                duplicated.packets,
                duplicated.expected_packets,
                duplicated.duplicates,
                duplicated.bytes
            ),
            (2, 1, 1, 27)
        );
        feed(&mut session, true, 12, &[0, 101]);
        assert!(matches!(session.fec.take().as_slice(), [
            crate::FecInput::Rtx { seq: 101, padding_only: true, .. }
        ]));
        assert!(
            session.pending_packet.is_none(),
            "new OSN-only packet also remains undeliverable"
        );
        let empty = session.streams.take_receive_traffic().pop().unwrap();
        assert_eq!(
            (
                empty.packets,
                empty.expected_packets,
                empty.duplicates,
                empty.bytes
            ),
            (3, 2, 1, 39)
        );
        feed(&mut session, true, 13, &[0, 102, 0x10, 0, 1]);
        assert!(
            session.pending_packet.take().is_some(),
            "later real repair still delivers on the same source"
        );
        let repaired = session.streams.take_receive_traffic().pop().unwrap();
        assert_eq!(
            (
                repaired.packets,
                repaired.expected_packets,
                repaired.duplicates,
                repaired.bytes
            ),
            (4, 3, 1, 54)
        );
        // Leave OSN 103 missing. Go Buffer.writeRTX marshals the reconstructed
        // RTP packet into a 1500-byte bucket before touching the NACK queue.
        feed(&mut session, false, 104, &[0x10, 0, 1]);
        assert!(session.pending_packet.take().is_some());
        let pending = |s: &mut Session| {
            s.streams.stream_rx(&101.into()).unwrap().publisher_nack_at()
        };
        let due = pending(&mut session).unwrap();
        let gap = session.streams.take_receive_traffic().pop().unwrap();
        assert_eq!((gap.packets, gap.bytes), (5, 69));
        let mut repair = vec![0u8; 2 + 1501 - 12];
        repair[..3].copy_from_slice(&[0, 103, 0x10]);
        feed(&mut session, true, 14, &repair);
        assert_eq!(pending(&mut session), Some(due));
        assert!(session.streams.take_receive_traffic().is_empty());
        assert!(session.pending_packet.is_none());
        repair.pop();
        feed(&mut session, true, 15, &repair);
        assert_eq!(pending(&mut session), None);
        assert!(session.pending_packet.is_none());
        let filled = session.streams.take_receive_traffic().pop().unwrap();
        assert_eq!((filled.packets, filled.bytes), (6, 1569));

        // Both packets count as received. Only the first fits the bucket.
        feed(&mut session, false, 105, &[0x10; 1498 - 12]);
        assert!(session.pending_packet.take().is_some());
        feed(&mut session, false, 106, &[0x10; 1499 - 12]);
        assert!(session.pending_packet.is_none());
        let counted = session.streams.take_receive_traffic().pop().unwrap();
        assert_eq!((counted.packets, counted.bytes), (8, 4566));

        // Actual authenticated blank RTX and truncated repair both carry TWCC.
        // They are not logical media, but dropping their transport feedback
        // creates false packet loss and prevents real padding BWE validation.
        let mut exts = ExtensionMap::empty();
        exts.set(3, Extension::TransportSequenceNumber);
        session.exts = exts.clone();
        let before_padding = session.node_traffic;
        for (seq, transport_seq, payload, padding) in [
            (16u16, 400u16, vec![0u8, 0, 0, 4], true),
            (17, 401, vec![0u8], false),
        ] {
            let mut bytes = vec![0u8; 12];
            bytes[0] = if padding { 0xb0 } else { 0x90 };
            bytes[1] = *params.resend().unwrap();
            bytes[2..4].copy_from_slice(&seq.to_be_bytes());
            bytes[4..8].copy_from_slice(&3000u32.to_be_bytes());
            bytes[8..12].copy_from_slice(&201u32.to_be_bytes());
            bytes.extend_from_slice(&[
                0xbe,
                0xde,
                0,
                1,
                0x31,
                (transport_seq >> 8) as u8,
                transport_seq as u8,
                0,
            ]);
            bytes.extend_from_slice(&payload);
            let header = RtpHeader::parse(&bytes, &exts).unwrap();
            assert_eq!(header.ext_vals.transport_cc, Some(transport_seq));
            let protected = tx.protect_rtp(&bytes, &header, u64::from(seq));
            session.handle_rtp_receive(now, &protected);
            assert_eq!(
                session.twcc_rx_register.max_seq().map(|v| *v),
                Some(u64::from(transport_seq)),
                "transport feedback must include authenticated non-media padding/repair"
            );
            assert_eq!(
                session.node_traffic, before_padding,
                "do not manufacture logical RTP traffic"
            );
            assert!(session.streams.take_receive_traffic().is_empty());
            assert!(
                session.pending_packet.is_none(),
                "non-media transport input cannot deliver an RTP payload"
            );
        }
    }

    #[test]
    fn authenticated_malformed_padding_drops_before_publication() {
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x43; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut tx = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(
            &RtcConfig::default()
                .set_rtp_mode(true)
                .enable_raw_packets(true),
        );
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        let params = session
            .codec_config
            .params()
            .iter()
            .find(|p| p.spec().codec == crate::format::Codec::Vp8 && p.resend().is_some())
            .copied()
            .unwrap();
        let mid = Mid::from("v");
        session
            .streams
            .expect_stream_rx(101.into(), Some(201.into()), MidRid(mid, None), false);
        let mut exts = ExtensionMap::empty();
        exts.set(3, Extension::TransportSequenceNumber);
        add_twcc_video(&mut session, params.pt(), exts.clone());
        session.exts = exts.clone();

        let mut send = |session: &mut Session,
                        ssrc: u32,
                        pt: u8,
                        first: u8,
                        seq: u16,
                        transport_seq: u16,
                        tail: &[u8]| {
            let mut bytes = vec![0u8; 12];
            bytes[0] = first;
            bytes[1] = pt;
            bytes[2..4].copy_from_slice(&seq.to_be_bytes());
            bytes[4..8].copy_from_slice(&3000u32.to_be_bytes());
            bytes[8..12].copy_from_slice(&ssrc.to_be_bytes());
            bytes.extend_from_slice(&[
                0xbe,
                0xde,
                0,
                1,
                0x31,
                (transport_seq >> 8) as u8,
                transport_seq as u8,
                0,
            ]);
            bytes.extend_from_slice(tail);
            let header = RtpHeader::parse(&bytes, &exts).unwrap();
            let protected = tx.protect_rtp(&bytes, &header, u64::from(seq));
            session.handle_rtp_receive(now, &protected);
        };

        // Pion rtp.Packet.Unmarshal rejects these before handleUnknownRTPPacket
        // creates a track: zero pad count (errInvalidRTPPadding), a set padding
        // bit with no trailing byte (errTooSmall) and oversize padding. None may
        // emit RawPacket::RtpRx (the publication stimulus), logical traffic or
        // transport feedback on this first-packet path.
        let before = session.node_traffic;
        for (seq, transport_seq, tail) in [
            (97u16, 396u16, vec![0x10, 0, 1, 0]),
            (98, 397, vec![]),
            (99, 398, vec![0, 0, 0, 255]),
        ] {
            send(
                &mut session,
                101,
                *params.pt(),
                0xb0,
                seq,
                transport_seq,
                &tail,
            );
            assert!(
                session.raw_packets.as_ref().unwrap().is_empty(),
                "malformed padding must not reach the publication boundary"
            );
            assert!(session.pending_packet.is_none());
            assert!(session.streams.take_receive_traffic().is_empty());
            assert_eq!(session.node_traffic, before);
            assert!(
                session.twcc_rx_register.max_seq().is_none(),
                "first-packet Unmarshal failure precedes TWCC registration"
            );
        }

        // Valid padding-only primary still publishes metadata without starting
        // media (C66 semantics): RtpRx with an empty payload, TWCC acknowledged.
        send(
            &mut session,
            101,
            *params.pt(),
            0xb0,
            100,
            399,
            &[0, 0, 0, 4],
        );
        assert_eq!(session.twcc_rx_register.max_seq().map(|v| *v), Some(399));
        let raw = session.raw_packets.as_mut().unwrap().pop_front().unwrap();
        assert!(matches!(&*raw, RawPacket::RtpRx(_, payload) if payload.is_empty()));
        assert!(session.pending_packet.is_none());
        assert!(session.streams.take_receive_traffic().is_empty());

        // RTX-only before the primary starts: repair transport is received but
        // no media is delivered and the primary source stays uninitialized.
        send(
            &mut session,
            201,
            *params.resend().unwrap(),
            0x80,
            8,
            400,
            &[0, 100, 0x10, 0, 1],
        );
        assert!(session.pending_packet.is_none());
        assert!(
            session
                .streams
                .take_receive_traffic()
                .iter()
                .all(|s| s.first_at.is_none())
        );
        let raw = session.raw_packets.as_mut().unwrap().pop_front().unwrap();
        assert!(matches!(&*raw, RawPacket::RtpRx(header, _) if *header.ssrc == 201));

        // The real primary frame at the same SN as the padding still delivers:
        // neither malformed drops nor padding poisoned the replay register.
        send(
            &mut session,
            101,
            *params.pt(),
            0x80,
            100,
            401,
            &[0x10, 0, 1],
        );
        assert!(
            session.pending_packet.take().is_some(),
            "real primary initializes and delivers"
        );
        let started = session.streams.take_receive_traffic().pop().unwrap();
        assert!(started.first_at.is_some());
        assert_eq!(started.packets, 1);
    }

    #[test]
    fn actual_srtcp_retired_sender_cannot_advance_clock_on_reused_mid() {
        use crate::rtp_::Frequency;
        use crate::util::InstantExt;

        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x42; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut peer = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default());
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        session.srtp_tx = Some(SrtpContext::new(crypto, profile, &key, false));
        let mid = Mid::from("v");
        let mut media = Media::from_direct_api(
            mid, 0, crate::media::MediaKind::Video, ExtensionMap::empty(),
        );
        media.set_depayload_sources(&[101]);
        session.add_media(media);
        for ssrc in [101u32, 102] {
            let stream = session.streams.expect_stream_rx(
                ssrc.into(), None, MidRid(mid, None), false,
            );
            let header = RtpHeader {
                payload_type: Pt::new_with_value(96),
                ssrc: ssrc.into(),
                ..Default::default()
            };
            stream.handle_rtp(
                now, header, (&[1u8][..]).into(), 10u64.into(),
                MediaTime::new(10, Frequency::NINETY_KHZ), 1, true,
            );
        }
        let mut report = |ssrc: u32, ticks: u32| {
            let mut bytes = [0u8; 28];
            bytes[..4].copy_from_slice(&[0x80, 200, 0, 6]);
            bytes[4..8].copy_from_slice(&ssrc.to_be_bytes());
            bytes[8..16].copy_from_slice(&now.to_system_time().as_ntp_64().to_be_bytes());
            bytes[16..20].copy_from_slice(&ticks.to_be_bytes());
            peer.protect_rtcp(&bytes)
        };
        session.handle_rtcp_receive(now, &report(101, 100));
        session.media_by_mid_mut(mid).unwrap().set_depayload_sources(&[102]);
        session.handle_rtcp_receive(now, &report(101, 200));
        let old = session.streams.stream_rx(&101.into()).unwrap();
        assert_eq!(old.poll_sender_info().unwrap().0.rtp_time.numer(), 100);
        session.handle_rtcp_receive(now, &report(102, 300));
        let current = session.streams.stream_rx(&102.into()).unwrap();
        assert_eq!(current.poll_sender_info().unwrap().0.rtp_time.numer(), 300);

        // A report can also become stale between arrival and event delivery.
        session.handle_rtcp_receive(now, &report(102, 400));
        session.media_by_mid_mut(mid).unwrap().set_depayload_sources(&[101]);
        session.handle_rtcp_receive(now, &report(101, 500));
        let mut delivered = Vec::new();
        while let Some(event) = session.poll_event() {
            if let Event::SenderFeedback(feedback) = event {
                delivered.push(feedback.sender_info.rtp_time.numer());
            }
        }
        assert_eq!(delivered, [500]);
    }

    #[test]
    fn actual_srtcp_retired_xr_cannot_override_replacement_nack_rtt() {
        use crate::util::InstantExt;
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x42; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut peer = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default());
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        session.streams.publisher_nack = true;
        let mid = Mid::from("v");
        let mut media = Media::from_direct_api(
            mid, 0, crate::media::MediaKind::Video, ExtensionMap::empty(),
        );
        media.set_depayload_sources(&[101]);
        session.add_media(media);
        session.streams.expect_stream_rx(102.into(), None, MidRid(mid, None), false);
        let stream = session.streams.expect_stream_rx(
            101.into(), None, MidRid("v".into(), None), false,
        );
        stream.ensure_media_register(false);
        for seq in [100u64, 102] {
            stream.update_register(
                now, &RtpHeader::default(), crate::rtp_::Frequency::NINETY_KHZ, false, seq.into(),
            );
        }
        let first = now + Duration::from_millis(20);
        stream.maybe_create_nack(first, 999.into(), &mut session.feedback_tx);
        assert_eq!(session.nack_at(), Some(first + Duration::from_millis(70)));
        let mut bytes = vec![0x80, 207, 0, 5, 0, 0, 0, 102, 5, 0, 0, 3, 0, 0, 3, 231];
        let ntp = (first.to_system_time().as_ntp_64() >> 16) as u32;
        let stamp = ntp.wrapping_sub(8192).clamp(1, u32::MAX - 1);
        bytes.extend_from_slice(&stamp.to_be_bytes());
        bytes.extend_from_slice(&ntp.wrapping_sub(stamp).wrapping_sub(8192).to_be_bytes());
        session.handle_rtcp_receive(first, &peer.protect_rtcp(&bytes));
        assert!(!session.streams.has_publisher_xr(mid));
        session.streams.set_publisher_rtt(mid, 350);
        assert_eq!(session.nack_at(), Some(first + Duration::from_millis(280)));

        // The same DLRR from the negotiated source must still take precedence.
        bytes[7] = 101;
        session.handle_rtcp_receive(first, &peer.protect_rtcp(&bytes));
        assert!(session.streams.has_publisher_xr(mid));
        assert_eq!(session.nack_at(), Some(first + Duration::from_millis(163)));
    }

    #[test]
    fn actual_srtcp_publisher_nack_uses_outer_xr_sender() {
        use crate::util::InstantExt;
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x42; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut peer = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default());
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        session.streams.publisher_nack = true;
        let stream = session.streams.expect_stream_rx(
            101.into(), None, MidRid("v".into(), None), false,
        );
        stream.ensure_media_register(false);
        for seq in [100u64, 102] {
            stream.update_register(
                now, &RtpHeader::default(), crate::rtp_::Frequency::NINETY_KHZ, false, seq.into(),
            );
        }
        let first = now + Duration::from_millis(20);
        stream.maybe_create_nack(first, 999.into(), &mut session.feedback_tx);
        assert_eq!(session.nack_at(), Some(first + Duration::from_millis(70)));
        let mut bytes = vec![0x80, 207, 0, 5, 0, 0, 0, 101, 5, 0, 0, 3, 0, 0, 3, 231];
        let ntp = (first.to_system_time().as_ntp_64() >> 16) as u32;
        let stamp = ntp.wrapping_sub(8192).clamp(1, u32::MAX - 1);
        bytes.extend_from_slice(&stamp.to_be_bytes());
        bytes.extend_from_slice(&ntp.wrapping_sub(stamp).wrapping_sub(8192).to_be_bytes());
        session.handle_rtcp_receive(first, &peer.protect_rtcp(&bytes));
        assert_eq!(session.nack_at(), Some(first + Duration::from_millis(111)));
        let mid = Mid::from("v");
        assert!(session.streams.has_publisher_xr(mid));
        session.streams.set_publisher_rtt(mid, 350);
        assert_eq!(session.nack_at(), Some(first + Duration::from_millis(111)));
        // Restart rebuilds the loss queue, but the RTCP reader still knows
        // the last XR. A delayed copy must not inflate the fresh queue's RTT.
        let restart = first + Duration::from_millis(300);
        let stream = session.streams.stream_rx(&101.into()).unwrap();
        stream.reset_detected_source();
        assert!(stream.publisher_nack_at().is_none());
        for seq in [200u64, 202] {
            stream.update_register(
                restart,
                &RtpHeader::default(),
                crate::rtp_::Frequency::NINETY_KHZ,
                false,
                seq.into(),
            );
        }
        let retry = restart + Duration::from_millis(20);
        stream.maybe_create_nack(retry, 999.into(), &mut session.feedback_tx);
        session.handle_rtcp_receive(retry, &peer.protect_rtcp(&bytes));
        assert_eq!(session.nack_at(), Some(retry + Duration::from_millis(70)));
        // A newer report must still update the new queue.
        let next = stamp.saturating_add(1);
        let compact = (retry.to_system_time().as_ntp_64() >> 16) as u32;
        bytes[16..20].copy_from_slice(&next.to_be_bytes());
        bytes[20..24].copy_from_slice(&compact.wrapping_sub(next).wrapping_sub(8192).to_be_bytes());
        session.handle_rtcp_receive(retry, &peer.protect_rtcp(&bytes));
        assert_eq!(session.nack_at(), Some(retry + Duration::from_millis(111)));
        session.streams.remove_stream_rx(101.into());
        assert!(session.streams.has_publisher_xr(mid));
        session.streams.clear_publisher_rtt(mid);
        assert!(!session.streams.has_publisher_xr(mid));
        assert_eq!(session.nack_at(), None);
    }

    #[test]
    fn dynamic_primary_without_rid_never_replaces_a_named_layer() {
        let mut session = Session::new(&RtcConfig::default());
        let mid = Mid::from("v");
        let pt = session.codec_config.params().iter()
            .find(|p| p.spec().codec == crate::format::Codec::Vp8).unwrap().pt();
        add_twcc_video(&mut session, pt, ExtensionMap::empty());
        let named = MidRid(mid, Some("f".into()));
        session.streams.expect_stream_rx(101.into(), None, named, false);
        let mut header = RtpHeader { ssrc: 102.into(), payload_type: pt, ..Default::default() };
        header.ext_vals.mid = Some(mid);
        session.map_dynamic(&header);
        assert!(session.streams.stream_rx(&101.into()).unwrap().is_midrid(named));
        assert_eq!(session.streams.stream_rx(&102.into()).unwrap().rid(), None);
    }

    #[test]
    fn dynamic_negotiated_primaries_keep_independent_repair_bindings() {
        let now = Instant::now();
        let mut session = Session::new(&RtcConfig::default());
        let params = session.codec_config.params().iter()
            .find(|p| p.spec().codec == crate::format::Codec::Vp8 && p.resend().is_some())
            .copied().unwrap();
        let mid = Mid::from("v");
        add_twcc_video(&mut session, params.pt(), ExtensionMap::empty());
        session.medias[0].set_depayload_sources(&[101, 102]);
        let id = MidRid(mid, None);
        session.streams.expect_stream_rx(101.into(), Some(201.into()), id, false);
        let mut primary = RtpHeader {
            payload_type: params.pt(), ssrc: 102.into(), ..Default::default()
        };
        primary.ext_vals.mid = Some(mid);
        assert_eq!(session.mid_and_ssrc_for_header(now, &primary), Some((mid, 102.into())));
        let streams = &mut session.streams;
        assert_eq!(streams.mid_ssrc_rx_by_ssrc_or_rtx(now, 101.into()), Some((mid, 101.into())));
        assert_eq!(streams.mid_ssrc_rx_by_ssrc_or_rtx(now, 201.into()), Some((mid, 101.into())));
        assert_eq!(streams.stream_rx(&102.into()).unwrap().rtx(), None);
    }

    #[test]
    fn dynamic_rtx_cannot_choose_between_declared_sources_before_both_arrive() {
        let now = Instant::now();
        let mut session = Session::new(&RtcConfig::default());
        let params = session.codec_config.params().iter()
            .find(|p| p.spec().codec == crate::format::Codec::Vp8 && p.resend().is_some())
            .copied().unwrap();
        let mid = Mid::from("v");
        add_twcc_video(&mut session, params.pt(), ExtensionMap::empty());
        session.medias[0].set_depayload_sources(&[101, 102]);
        session.streams.expect_stream_rx(101.into(), None, MidRid(mid, None), false);
        let mut repair = RtpHeader {
            payload_type: params.resend().unwrap(), ssrc: 202.into(), ..Default::default()
        };
        repair.ext_vals.mid = Some(mid);
        assert_eq!(session.mid_and_ssrc_for_header(now, &repair), None);
        session.streams.expect_stream_rx(102.into(), Some(202.into()), MidRid(mid, None), false);
        assert_eq!(session.mid_and_ssrc_for_header(now, &repair), Some((mid, 102.into())));
    }

    #[test]
    fn repair_ssrc_binding_retires_old_primary_feedback_only() {
        let now = Instant::now();
        let mut rtc = crate::Rtc::new(now);
        let mid = Mid::from("v");
        rtc.session.add_media(Media::from_direct_api(
            mid, 0, crate::media::MediaKind::Video, ExtensionMap::empty(),
        ));
        for id in [101u32, 103] {
            rtc.direct_api().expect_stream_rx(id.into(), None, mid, None)
                .request_keyframe(KeyframeRequestKind::Pli);
        }
        rtc.session.handle_timeout(now).unwrap();
        rtc.direct_api().expect_stream_rx(102.into(), Some(101.into()), mid, None);
        let targets: Vec<_> = rtc.session.feedback_tx.iter().filter_map(|packet| match packet {
            Rtcp::Pli(p) => Some(*p.ssrc),
            _ => None,
        }).collect();
        assert_eq!(targets, [103]);
        let streams = &mut rtc.session.streams;
        assert_eq!(streams.mid_ssrc_rx_by_ssrc_or_rtx(now, 101.into()), Some((mid, 102.into())));
        assert_eq!(streams.mid_ssrc_rx_by_ssrc_or_rtx(now, 103.into()), Some((mid, 103.into())));
    }

    #[test]
    fn repair_ssrc_promoted_to_primary_releases_the_old_route() {
        let now = Instant::now();
        for cached in [true, false] {
            let mut session = Session::new(&RtcConfig::default());
            let streams = &mut session.streams;
            let mid = Mid::from("v");
            let id = MidRid(mid, None);
            streams.expect_stream_rx(101.into(), Some(201.into()), id, false);
            if cached {
                assert_eq!(streams.mid_ssrc_rx_by_ssrc_or_rtx(now, 201.into()), Some((mid, 101.into())));
            }
            streams.expect_stream_rx(201.into(), Some(301.into()), id, false);
            assert!(!streams.stream_rx(&101.into()).unwrap().owns_rtx(201.into()));
            for ssrc in [201u32, 301] {
                assert_eq!(streams.mid_ssrc_rx_by_ssrc_or_rtx(now, ssrc.into()), Some((mid, 201.into())));
            }
        }
    }

    #[test]
    fn dynamic_rtx_waits_for_the_negotiated_primary_on_a_reused_mid() {
        let now = Instant::now();
        let mut session = Session::new(&RtcConfig::default());
        let params = session.codec_config.params().iter()
            .find(|p| p.spec().codec == crate::format::Codec::Vp8 && p.resend().is_some())
            .copied().unwrap();
        let mid = Mid::from("v");
        add_twcc_video(&mut session, params.pt(), ExtensionMap::empty());
        session.streams.expect_stream_rx(101.into(), None, MidRid(mid, None), false);
        session.medias[0].set_depayload_sources(&[102]);
        let mut repair = RtpHeader {
            payload_type: params.resend().unwrap(),
            ssrc: 201.into(),
            ..Default::default()
        };
        repair.ext_vals.mid = Some(mid);
        assert_eq!(session.mid_and_ssrc_for_header(now, &repair), None);
        let mut primary = repair.clone();
        primary.payload_type = params.pt();
        primary.ssrc = 103.into();
        assert_eq!(session.mid_and_ssrc_for_header(now, &primary), None);
        primary.ssrc = 102.into();
        assert_eq!(session.mid_and_ssrc_for_header(now, &primary), Some((mid, 102.into())));
        assert_eq!(session.mid_and_ssrc_for_header(now, &repair), Some((mid, 102.into())));
        assert_eq!(session.streams.stream_rx(&101.into()).unwrap().rtx(), None);
        assert_eq!(session.streams.stream_rx(&102.into()).unwrap().rtx(), Some(201.into()));
    }

    #[test]
    fn repair_ssrc_reassignment_updates_both_cached_and_uncached_owners() {
        let now = Instant::now();
        let mut session = Session::new(&RtcConfig::default());
        let mid = Mid::from("v");
        let id = MidRid(mid, None);
        let streams = &mut session.streams;
        streams.expect_stream_rx(101.into(), Some(201.into()), id, false);
        assert_eq!(streams.mid_ssrc_rx_by_ssrc_or_rtx(now, 201.into()), Some((mid, 101.into())));
        streams.expect_stream_rx(101.into(), Some(202.into()), id, false);
        streams.expect_stream_rx(102.into(), Some(201.into()), id, false);
        assert_eq!(streams.mid_ssrc_rx_by_ssrc_or_rtx(now, 201.into()), Some((mid, 102.into())));
        assert!(!streams.stream_rx(&101.into()).unwrap().owns_rtx(201.into()));
        streams.expect_stream_rx(103.into(), Some(202.into()), id, false);
        assert!(!streams.stream_rx(&101.into()).unwrap().owns_rtx(202.into()));
        assert_eq!(streams.mid_ssrc_rx_by_ssrc_or_rtx(now, 202.into()), Some((mid, 103.into())));
    }

    #[test]
    fn late_primary_ssrc_cannot_recreate_a_replaced_receiver() {
        let now = Instant::now();
        for rid in [None, Some("q".into())] {
            let mut session = Session::new(&RtcConfig::default());
            let params = session
                .codec_config
                .params()
                .iter()
                .find(|p| p.spec().codec == crate::format::Codec::Vp8 && p.resend().is_some())
                .copied()
                .unwrap();
            let mid = Mid::from("v");
            add_twcc_video(&mut session, params.pt(), ExtensionMap::empty());
            let mut header = RtpHeader {
                payload_type: params.pt(),
                ssrc: 101.into(),
                ..Default::default()
            };
            header.ext_vals.mid = Some(mid);
            header.ext_vals.rid = rid;
            let resolve = |s: &mut Session, h: &RtpHeader| s.mid_and_ssrc_for_header(now, h);
            assert_eq!(resolve(&mut session, &header), Some((mid, 101.into())));
            let mut repair = header.clone();
            repair.ssrc = 201.into();
            repair.payload_type = params.resend().unwrap();
            repair.ext_vals.rid = None;
            repair.ext_vals.rid_repair = rid;
            assert_eq!(resolve(&mut session, &repair), Some((mid, 101.into())));
            let mut next = header.clone();
            next.ssrc = 102.into();
            assert_eq!(resolve(&mut session, &next), Some((mid, 102.into())));
            assert_eq!(resolve(&mut session, &header), None);
            assert!(!session.streams.has_stream_rx(101.into()));
            assert_eq!(resolve(&mut session, &repair), Some((mid, 102.into())));
            assert_eq!(resolve(&mut session, &next), Some((mid, 102.into())));

            // Overlapping repair streams each have their own transport sequence
            // space. A late repair may omit MID and RID after initial mapping.
            repair.sequence_number = 500;
            let mut new_repair = repair.clone();
            new_repair.ssrc = 202.into();
            assert_eq!(resolve(&mut session, &new_repair), Some((mid, 102.into())));
            repair.ext_vals = Default::default();
            assert_eq!(resolve(&mut session, &repair), Some((mid, 102.into())));
            let stream = session.streams.stream_rx(&102.into()).unwrap();
            assert_eq!(stream.rtx(), Some(202.into()));
            for (packet, fresh) in [
                (&repair, true),
                (&new_repair, true),
                (&repair, false),
                (&new_repair, false),
            ] {
                let (seq, _) = stream.extend_crypto_seq(packet, true, None);
                stream.ensure_media_register(true);
                let receipt = stream.update_register(
                    now,
                    packet,
                    crate::rtp_::Frequency::NINETY_KHZ,
                    true,
                    seq,
                );
                assert_eq!(receipt.is_new_packet, fresh);
            }
            let mut third = new_repair.clone();
            third.ssrc = 203.into();
            assert_eq!(resolve(&mut session, &third), Some((mid, 102.into())));
            assert_eq!(resolve(&mut session, &repair), None);
            new_repair.ext_vals = Default::default();
            assert_eq!(resolve(&mut session, &new_repair), Some((mid, 102.into())));
        }
    }

    #[test]
    fn keyframe_and_remb_requests_expire_when_their_source_is_replaced() {
        use crate::media::KeyframeRequestKind;

        for kind in [KeyframeRequestKind::Pli, KeyframeRequestKind::Fir] {
            let mut session = Session::new(&RtcConfig::default());
            let mid = Mid::from("v");
            let mut media = Media::from_direct_api(
                mid, 0, crate::media::MediaKind::Video, ExtensionMap::empty(),
            );
            media.set_depayload_sources(&[101]);
            session.add_media(media);
            for ssrc in [101u32, 102] {
                session.media_by_mid_mut(mid).unwrap().set_depayload_sources(&[ssrc]);
                let stream = session.streams.expect_stream_rx(
                    ssrc.into(), None, MidRid(mid, None), false,
                );
                stream.request_keyframe(kind);
                stream.request_remb(Bitrate::bps(100_000));
            }
            for (source, expected) in [(102, vec![102, 102]), (101, vec![])] {
                session.media_by_mid_mut(mid).unwrap().set_depayload_sources(&[source]);
                session.handle_timeout(Instant::now()).unwrap();
                let targets: Vec<_> = session.feedback_tx.drain(..).filter_map(|fb| match fb {
                    Rtcp::Pli(pli) => Some(*pli.ssrc),
                    Rtcp::Fir(fir) => Some(*fir.media_ssrc),
                    Rtcp::Remb(remb) => Some(remb.ssrcs[0]),
                    _ => None,
                }).collect();
                assert_eq!(targets, expected);
            }
        }
    }

    #[test]
    fn probe_cannot_absorb_a_publisher_keyframe_request() {
        let now = Instant::now();
        let mut rtc = crate::Rtc::new(now);
        let mid = Mid::from("v");
        rtc.session.add_media(Media::from_direct_api(
            mid, 0, crate::media::MediaKind::Video, ExtensionMap::empty(),
        ));
        rtc.session.bind_receive_source(0.into(), None, MidRid(mid, None), false);
        assert!(matches!(
            crate::media::Writer::new(&mut rtc.session, mid)
                .request_keyframe(None, KeyframeRequestKind::Pli),
            Err(crate::RtcError::NoReceiverSource(None))
        ));

        rtc.session.bind_receive_source(101.into(), None, MidRid(mid, None), false);
        for sources in [&[][..], &[0, 101]] {
            rtc.direct_api().set_depayload_sources(mid, sources);
            assert_eq!(*rtc.direct_api().stream_rx_by_mid(mid, None).unwrap().ssrc(), 101);
            crate::media::Writer::new(&mut rtc.session, mid)
                .request_keyframe(None, KeyframeRequestKind::Pli).unwrap();
            rtc.session.handle_timeout(now).unwrap();
            let targets: Vec<_> = rtc.session.feedback_tx.drain(..).filter_map(|fb| match fb {
                Rtcp::Pli(pli) => Some(*pli.ssrc),
                _ => None,
            }).collect();
            assert_eq!(targets, [101]);
        }
    }

    #[test]
    fn negotiated_primary_order_drives_registration_and_keyframe_target() {
        let now = Instant::now();
        let mut rtc = crate::Rtc::new(now);
        let mid = Mid::from("v");
        rtc.session.add_media(Media::from_direct_api(
            mid, 0, crate::media::MediaKind::Video, ExtensionMap::empty(),
        ));
        for id in [101u32, 102, 103] {
            rtc.session.streams.expect_stream_rx(id.into(), None, MidRid(mid, None), false);
        }
        // Retained receivers share a MID. Reordering SDP must change both
        // lookups even though the stream table has not changed.
        for sources in [[102, 101], [101, 102], [103, 102]] {
            rtc.direct_api().set_depayload_sources(mid, &sources);
            let selected = *rtc.direct_api().stream_rx_by_mid(mid, None).unwrap().ssrc();
            crate::media::Writer::new(&mut rtc.session, mid)
                .request_keyframe(None, KeyframeRequestKind::Pli).unwrap();
            rtc.session.handle_timeout(now).unwrap();
            let targets: Vec<_> = rtc.session.feedback_tx.drain(..).filter_map(|fb| match fb {
                Rtcp::Pli(pli) => Some(*pli.ssrc),
                _ => None,
            }).collect();
            assert_eq!((selected, targets), (sources[0], vec![sources[0]]));
        }
    }

    #[test]
    fn negotiated_primary_rid_order_is_a_fallback_for_unspecified_layer_only() {
        let mid = Mid::from("v");
        let mut rtc = crate::Rtc::new(Instant::now());
        let mut media = Media::from_direct_api(
            mid, 0, crate::media::MediaKind::Video, ExtensionMap::empty(),
        );
        let low = "q".into();
        let high = "f".into();
        media.set_rid_rx(crate::media::Rids::Specific(vec![low, high]));
        rtc.session.add_media(media);
        for (id, rid) in [(101u32, Some(high)), (102, Some(low)), (103, None)] {
            rtc.session.streams.expect_stream_rx(id.into(), None, MidRid(mid, rid), false);
        }
        let lookup = |rtc: &mut crate::Rtc, rid| {
            *rtc.direct_api().stream_rx_by_mid(mid, rid).unwrap().ssrc()
        };
        assert_eq!(lookup(&mut rtc, None), 102);
        assert_eq!(lookup(&mut rtc, Some(high)), 101);
        rtc.session.medias[0].set_rid_rx(crate::media::Rids::Any);
        assert_eq!(lookup(&mut rtc, None), 103);
        assert_eq!(lookup(&mut rtc, Some(low)), 102);
    }

    #[test]
    fn keyframe_request_tracks_the_negotiated_source_on_a_reused_mid() {
        let mut session = Session::new(&RtcConfig::default());
        let mid = Mid::from("v");
        let mut media = Media::from_direct_api(
            mid, 0, crate::media::MediaKind::Video, ExtensionMap::empty(),
        );
        media.set_depayload_sources(&[102]);
        session.add_media(media);
        session.streams.expect_stream_rx(101.into(), None, MidRid(mid, None), false);
        let request = |session: &mut Session| {
            crate::media::Writer::new(session, mid).request_keyframe(None, KeyframeRequestKind::Pli)
        };
        assert!(matches!(request(&mut session), Err(RtcError::NoReceiverSource(None))));
        session.streams.expect_stream_rx(102.into(), None, MidRid(mid, None), false);
        request(&mut session).unwrap();
        session.handle_timeout(Instant::now()).unwrap();
        let targets: Vec<_> = session.feedback_tx.iter().filter_map(|fb| match fb {
            Rtcp::Pli(pli) => Some(*pli.ssrc),
            _ => None,
        }).collect();
        assert_eq!(targets, [102]);
    }

    #[test]
    fn publisher_feedback_consumes_late_only_windows_without_reporting_zero_loss() {
        let now = Instant::now();
        let mut session = Session::new(&RtcConfig::default());
        session.streams.publisher_nack = true;
        let stream = session.streams.expect_stream_rx(
            101.into(), None, MidRid("v".into(), None), false,
        );
        stream.ensure_media_register(false);
        let mut receive = |seconds, seq: u64| {
            let at = now + Duration::from_secs(seconds);
            session.streams.stream_rx(&101.into()).unwrap().update_register(
                at, &RtpHeader::default(), crate::rtp_::Frequency::NINETY_KHZ, false, seq.into(),
            );
            session.handle_timeout(at).unwrap();
            let reports = session.feedback_tx.drain(..).filter_map(|packet| match packet {
                Rtcp::ReceiverReport(rr) => Some((rr.reports[0].fraction_lost, rr.reports[0].packets_lost)),
                _ => None,
            }).collect::<Vec<_>>();
            assert_eq!(session.regular_feedback_at(), None);
            reports
        };
        assert!(receive(0, 100).is_empty());
        assert_eq!(receive(1, 102), [(85, 1)]);
        assert!(receive(2, 101).is_empty());
        // The late fill was consumed in the previous window. It cannot
        // offset the new hole at 103.
        assert_eq!(receive(3, 104), [(128, 1)]);
    }

    #[test]
    fn fec_withdrawal_resets_only_the_removed_video_section() {
        let mut rtc = crate::Rtc::new(Instant::now());
        let a = Mid::from("a");
        let b = Mid::from("b");
        rtc.set_fec_receive_mids([a, b]);
        for (mid, media, repair) in [(a, 101u32, 201u32), (b, 102, 202)] {
            rtc.session.streams.expect_stream_rx(
                media.into(), None, MidRid(mid, None), false,
            );
            rtc.set_fec_pair(repair.into(), media.into(), 119.into());
            rtc.session.fec.push(crate::FecInput::Media {
                ssrc: media.into(),
                wire: vec![1],
            });
        }
        rtc.set_fec_receive_mids([b]);
        rtc.set_fec_receive_mids([b]);
        rtc.set_fec_receive_mids([a, b]);
        let inputs = rtc.take_fec_inputs();
        assert!(matches!(inputs.as_slice(), [
            crate::FecInput::Media { ssrc: kept, .. },
            crate::FecInput::Reset { ssrc: retired },
        ] if **kept == 102 && **retired == 101));
    }

    #[test]
    fn authenticated_fec_arrival_checks_the_primary_report_without_recovery() {
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x33; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut tx = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default());
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        session.streams.publisher_nack = true;
        session.fec.declare(crate::FecPair {
            media: 101u32.into(), repair: 201u32.into(), payload_type: 119u8.into(),
        });
        let stream = session.streams.expect_stream_rx(
            101.into(), None, MidRid("v".into(), None), false,
        );
        stream.ensure_media_register(false);
        for sn in [10u64, 12] {
            stream.update_register(
                now, &RtpHeader::default(), crate::rtp_::Frequency::NINETY_KHZ, false, sn.into(),
            );
        }
        let deadline = stream.paused_at();
        let at = now + Duration::from_secs(1);
        let bytes = [0x80, 119, 0, 1, 0, 0, 0, 1, 0, 0, 0, 201, 0, 0, 0, 0];
        let header = RtpHeader::parse(&bytes, &ExtensionMap::empty()).unwrap();
        let encrypted = tx.protect_rtp(&bytes, &header, 1);
        session.handle_rtp_receive(at, &encrypted);
        assert_eq!(session.streams.stream_rx(&101.into()).unwrap().paused_at(), deadline);
        assert_eq!(session.regular_feedback_at(), Some(at));
        session.handle_timeout(at).unwrap();
        assert!(session.feedback_tx.iter().any(|packet| matches!(packet,
            Rtcp::ReceiverReport(rr) if *rr.reports[0].ssrc == 101 && rr.reports[0].packets_lost == 1
        )));
    }

    #[test]
    fn rebind_discards_old_pause_deadlines_and_queued_transitions() {
        let now = Instant::now();
        let mut session = Session::new(&RtcConfig::default());
        session.streams.publisher_nack = true;
        let mid = Mid::from("v");
        let stream = session.streams.expect_stream_rx(101.into(), None, MidRid(mid, None), false);
        stream.set_pause_threshold(Duration::from_secs(1));
        for timeout in [false, true] {
            let stream = session.streams.stream_rx(&101.into()).unwrap();
            stream.ensure_media_register(false);
            stream.update_register(
                now, &RtpHeader::default(), crate::rtp_::Frequency::NINETY_KHZ, false, 1.into(),
            );
            assert!(!stream.poll_paused().unwrap().paused);
            if timeout {
                stream.handle_timeout(now + Duration::from_secs(1));
            }
            session.restart_receive_traffic(mid);
            let stream = session.streams.stream_rx(&101.into()).unwrap();
            assert!(stream.paused_at().is_none());
            assert!(stream.poll_paused().is_none());
        }
    }

    #[test]
    fn outer_rtx_does_not_start_or_extend_publisher_pause_timer() {
        let now = Instant::now();
        let mut session = Session::new(&RtcConfig::default());
        session.streams.publisher_nack = true;
        let stream = session.streams.expect_stream_rx(
            101.into(), Some(201.into()), MidRid("v".into(), None), false,
        );
        stream.set_pause_threshold(Duration::from_secs(1));
        let clock = crate::rtp_::Frequency::NINETY_KHZ;
        let header = RtpHeader { ssrc: 201.into(), ..Default::default() };
        stream.ensure_media_register(true);
        stream.update_register(now, &header, clock, true, 1.into());
        assert!(stream.poll_paused().is_none());
        stream.ensure_media_register(false);
        stream.update_register(now, &RtpHeader::default(), clock, false, 1.into());
        assert!(!stream.poll_paused().unwrap().paused);
        stream.update_register(now + Duration::from_millis(900), &header, clock, true, 2.into());
        stream.handle_timeout(now + Duration::from_secs(1));
        assert!(stream.poll_paused().unwrap().paused);
    }

    #[test]
    fn publisher_feedback_requires_fresh_rtp_per_source_after_one_second() {
        let now = Instant::now();
        let mut session = Session::new(&RtcConfig::default());
        session.streams.publisher_nack = true;
        let mid = Mid::from("v");
        for id in [101u32, 102] {
            session.streams.expect_stream_rx(id.into(), None, MidRid(mid, None), false)
                .ensure_media_register(false);
        }
        let receive = |session: &mut Session, id: u32, seq: u64, ms: u64| {
            session.streams.stream_rx(&id.into()).unwrap().update_register(
                now + Duration::from_millis(ms), &RtpHeader::default(),
                crate::rtp_::Frequency::NINETY_KHZ, false, seq.into(),
            );
        };
        let reports = |session: &mut Session, ms: u64| {
            session.handle_timeout(now + Duration::from_millis(ms)).unwrap();
            session.feedback_tx.drain(..).filter_map(|packet| match packet {
                Rtcp::ReceiverReport(rr) => Some(*rr.sender_ssrc),
                _ => None,
            }).collect::<Vec<_>>()
        };
        receive(&mut session, 101, 1, 0);
        receive(&mut session, 102, 1, 400);
        receive(&mut session, 101, 2, 999);
        assert!(reports(&mut session, 999).is_empty());
        receive(&mut session, 101, 3, 1000);
        assert_eq!(session.regular_feedback_at(), Some(now + Duration::from_secs(1)));
        assert_eq!(reports(&mut session, 1000), [101]);
        assert_eq!(session.regular_feedback_at(), None);
        assert!(reports(&mut session, 5000).is_empty());
        receive(&mut session, 102, 2, 5001);
        assert_eq!(reports(&mut session, 5001), [102]);
        receive(&mut session, 101, 4, 5100);
        session.restart_receive_traffic(mid);
        assert_eq!(session.regular_feedback_at(), None);
        receive(&mut session, 101, 5, 5200);
        assert!(reports(&mut session, 5200).is_empty());
        receive(&mut session, 101, 6, 6200);
        assert_eq!(reports(&mut session, 6200), [101]);
    }

    #[test]
    fn publisher_feedback_prunes_withdrawn_ssrc_before_srtcp_even_if_restored() {
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x42; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut peer = SrtpContext::new(crypto, profile, &key, true);
        let mut rtc = crate::Rtc::new(now);
        let mid = Mid::from("v");
        rtc.session.srtp_tx = Some(SrtpContext::new(crypto, profile, &key, true));
        rtc.session.streams.publisher_nack = true;
        rtc.session.add_media(Media::from_direct_api(
            mid, 0, crate::media::MediaKind::Video, ExtensionMap::empty(),
        ));
        rtc.direct_api().set_depayload_sources(mid, &[101, 102]);
        for id in [101u32, 102] {
            let stream = rtc.session.streams.expect_stream_rx(
                id.into(), None, MidRid(mid, None), false,
            );
            stream.ensure_media_register(false);
            for seq in [100u64, 102] {
                stream.update_register(
                    now, &RtpHeader::default(), crate::rtp_::Frequency::NINETY_KHZ, false, seq.into(),
                );
            }
            stream.request_keyframe(KeyframeRequestKind::Pli);
        }
        rtc.session.handle_timeout(now).unwrap();
        assert_eq!(rtc.session.feedback_tx.len(), 2);
        for id in [101u32, 102] {
            rtc.session.streams.stream_rx(&id.into()).unwrap().request_remb(Bitrate::bps(100_000));
        }
        // Both changes land before the next poll. Checking only at send time
        // would incorrectly deliver requests from the withdrawn source.
        rtc.direct_api().set_depayload_sources(mid, &[102]);
        rtc.direct_api().set_depayload_sources(mid, &[101, 102]);
        let due = now + Duration::from_millis(25);
        rtc.session.handle_timeout(due).unwrap();
        let wire = rtc.session.poll_feedback(due).unwrap();
        let mut packets = VecDeque::new();
        Rtcp::read_packet(&peer.unprotect_rtcp(&wire).unwrap(), &mut packets);
        let mut targets = Vec::new();
        for packet in packets {
            match packet {
                Rtcp::Nack(n) => targets.push(("nack", *n.ssrc)),
                Rtcp::Pli(p) => targets.push(("pli", *p.ssrc)),
                Rtcp::Remb(r) => targets.extend(r.ssrcs.into_iter().map(|id| ("remb", id))),
                _ => {}
            }
        }
        targets.sort_unstable();
        assert_eq!(targets, [("nack", 102), ("pli", 102), ("remb", 102)]);

        // A jump during withdrawal is not loss. A new gap after resuming is.
        let restored = rtc.session.streams.stream_rx(&101.into()).unwrap();
        for seq in [200u64, 202] {
            restored.update_register(
                due, &RtpHeader::default(), crate::rtp_::Frequency::NINETY_KHZ, false, seq.into(),
            );
        }
        let next = due + Duration::from_millis(25);
        rtc.session.handle_timeout(next).unwrap();
        let mut missing = Vec::new();
        for packet in &rtc.session.feedback_tx {
            if let Rtcp::Nack(n) = packet && *n.ssrc == 101 {
                missing.extend(n.reports.iter().map(|r| (r.pid, r.blp)));
            }
        }
        assert_eq!(missing, [(201, 0)]);
    }

    #[test]
    fn publisher_feedback_keeps_buffer_ssrc_on_mixed_srtcp_output() {
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x42; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut peer = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default());
        session.srtp_tx = Some(SrtpContext::new(crypto, profile, &key, true));
        session.streams.publisher_nack = true;
        for (index, mid) in ["sub", "v", "other"].into_iter().enumerate() {
            session.add_media(Media::from_direct_api(
                mid.into(), index, crate::media::MediaKind::Video, ExtensionMap::empty(),
            ));
        }
        session.streams.declare_stream_tx(999.into(), None, MidRid("sub".into(), None));
        for (mid, ssrc) in [("v", 101u32), ("other", 202)] {
            let stream = session.streams.expect_stream_rx(
                ssrc.into(), None, MidRid(mid.into(), None), false,
            );
            stream.ensure_media_register(false);
            for seq in [100u64, 102] {
                stream.update_register(
                    now + Duration::from_millis((seq - 100) * 500),
                    &RtpHeader::default(), crate::rtp_::Frequency::NINETY_KHZ, false, seq.into(),
                );
            }
            stream.request_keyframe(KeyframeRequestKind::Pli);
        }
        let at = now + Duration::from_millis(1100);
        session.handle_timeout(at).unwrap();
        let wire = session.poll_feedback(at).unwrap();
        let plain = peer.unprotect_rtcp(&wire).unwrap();
        let mut packets = VecDeque::new();
        Rtcp::read_packet(&plain, &mut packets);
        let mut seen = Vec::new();
        for packet in packets {
            match packet {
                Rtcp::ReceiverReport(rr) => {
                    for block in &rr.reports {
                        seen.push(("rr", *rr.sender_ssrc, *block.ssrc));
                    }
                }
                Rtcp::Pli(p) => seen.push(("pli", *p.sender_ssrc, *p.ssrc)),
                Rtcp::Nack(n) => seen.push(("nack", *n.sender_ssrc, *n.ssrc)),
                Rtcp::SenderReport(sr) => assert!(sr.reports.is_empty()),
                _ => {}
            }
        }
        seen.sort_unstable();
        assert_eq!(seen, [
            ("nack", 101, 101), ("nack", 202, 202),
            ("pli", 101, 101), ("pli", 202, 202),
            ("rr", 101, 101), ("rr", 202, 202),
        ]);
    }

    #[test]
    fn retired_primary_drops_queued_feedback_without_losing_sibling_requests() {
        use crate::rtp_::{Fir, FirEntry, Remb};
        for dynamic in [false, true] {
            let mut session = Session::new(&RtcConfig::default());
            let mid = Mid::from("v");
            let pt = session.codec_config.params().iter()
                .find(|p| p.spec().codec == crate::format::Codec::Vp8).unwrap().pt();
            add_twcc_video(&mut session, pt, ExtensionMap::empty());
            session.streams.expect_stream_rx(101.into(), None, MidRid(mid, None), false);
            session.streams.expect_stream_rx(
                202.into(), None, MidRid(mid, Some("f".into())), false,
            );
            let mut reports = ReportList::new();
            for id in [101u32, 202] {
                session.send_pli_feedback(id.into(), id.into());
                reports.push(FirEntry { ssrc: id.into(), seq_no: 7 });
            }
            session.feedback_tx.push_back(Rtcp::Fir(Fir {
                sender_ssrc: 999.into(), media_ssrc: 101.into(), reports,
            }));
            session.feedback_tx.push_back(Rtcp::Remb(Remb {
                sender_ssrc: 999.into(), ssrc: 0.into(), bitrate: 500_000.0, ssrcs: vec![101, 202],
            }));
            if dynamic {
                let mut header = RtpHeader { ssrc: 103.into(), payload_type: pt, ..Default::default() };
                header.ext_vals.mid = Some(mid);
                session.map_dynamic(&header);
                assert!(session.streams.has_stream_rx(103.into()));
            } else {
                assert!(session.remove_stream_rx(101.into()));
            }
            assert!(!session.streams.has_stream_rx(101.into()));
            assert_eq!(session.feedback_tx.len(), 3);
            assert!(matches!(&session.feedback_tx[0], Rtcp::Pli(p) if *p.ssrc == 202));
            assert!(matches!(&session.feedback_tx[1], Rtcp::Fir(f)
                if *f.media_ssrc == 0 && f.reports.len() == 1 && *f.reports[0].ssrc == 202));
            assert!(matches!(&session.feedback_tx[2], Rtcp::Remb(r) if r.ssrcs == [202]));
        }
    }

    #[test]
    fn keyframe_and_nack_queue_retire_only_the_replaced_publication() {
        let now = Instant::now();
        let mut session = Session::new(&RtcConfig::default());
        session.streams.publisher_nack = true;
        for (mid, ssrc) in [("v", 101u32), ("other", 202)] {
            let stream = session.streams.expect_stream_rx(
                ssrc.into(), None, MidRid(mid.into(), None), false,
            );
            stream.ensure_media_register(false);
            for seq in [100u64, 102] {
                stream.update_register(
                    now + Duration::from_millis((seq - 100) * 500),
                    &RtpHeader::default(), crate::rtp_::Frequency::NINETY_KHZ, false, seq.into(),
                );
            }
            stream.request_keyframe(KeyframeRequestKind::Pli);
        }
        session.handle_timeout(now + Duration::from_millis(1100)).unwrap();
        let targets = |session: &Session| {
            let mut ids: Vec<_> = session.feedback_tx.iter().filter_map(|fb| match fb {
                Rtcp::Pli(pli) => Some(*pli.ssrc),
                Rtcp::Nack(nack) => Some(*nack.ssrc),
                _ => None,
            }).collect();
            ids.sort_unstable();
            ids
        };
        assert_eq!(targets(&session), [101, 101, 202, 202]);
        use crate::rtp_::{Fir, FirEntry, Remb};
        let mut reports = ReportList::new();
        for id in [101u32, 202] {
            reports.push(FirEntry { ssrc: id.into(), seq_no: 7 });
        }
        session.feedback_tx.push_back(Rtcp::Fir(Fir {
            sender_ssrc: 999.into(), media_ssrc: 101.into(), reports,
        }));
        session.feedback_tx.push_back(Rtcp::Remb(Remb {
            sender_ssrc: 999.into(), ssrc: 0.into(), bitrate: 500_000.0, ssrcs: vec![101, 202],
        }));
        session.restart_receive_traffic("v".into());
        assert_eq!(targets(&session), [202, 202]);
        let remaining: Vec<_> = session.feedback_tx.iter().filter_map(|packet| match packet {
            Rtcp::ReceiverReport(rr) => Some(*rr.reports[0].ssrc),
            _ => None,
        }).collect();
        assert_eq!(remaining, [202]);
        assert!(session.feedback_tx.iter().any(|fb| matches!(fb, Rtcp::Fir(fir)
            if *fir.media_ssrc == 0 && fir.reports.len() == 1 && *fir.reports[0].ssrc == 202)));
        assert!(session.feedback_tx.iter().any(|fb| matches!(fb, Rtcp::Remb(r) if r.ssrcs == [202])));
        session.remove_media("other".into());
        assert!(targets(&session).is_empty());
        assert!(!session.feedback_tx.iter().any(|fb| matches!(fb, Rtcp::Fir(_) | Rtcp::Remb(_))));
    }

    #[test]
    fn regular_feedback_excludes_retired_sources_even_when_their_mid_is_due() {
        let now = Instant::now();
        let mut session = Session::new(&RtcConfig::default());
        let mid = Mid::from("v");
        let mut media = Media::from_direct_api(
            mid, 0, crate::media::MediaKind::Video, ExtensionMap::empty(),
        );
        media.set_depayload_sources(&[102]);
        session.add_media(media);
        for ssrc in [101u32, 102] {
            let stream = session.streams.expect_stream_rx(
                ssrc.into(), None, MidRid(mid, None), false,
            );
            stream.ensure_media_register(false);
            for seq in [100u64, 102] {
                stream.update_register(
                    now, &RtpHeader::default(), crate::rtp_::Frequency::NINETY_KHZ, false, seq.into(),
                );
            }
        }
        let due = now + Duration::from_secs(10);
        session.handle_timeout(due).unwrap();
        let mut reports = Vec::new();
        let mut extended = 0;
        for feedback in session.feedback_tx.drain(..) {
            match feedback {
                Rtcp::ReceiverReport(rr) => reports.push(*rr.reports[0].ssrc),
                Rtcp::ExtendedReport(_) => extended += 1,
                _ => {}
            }
        }
        assert_eq!(reports, [102]);
        assert_eq!(extended, 1);
        assert!(session.regular_feedback_at().unwrap() > due);
        session.medias[0].set_depayload_sources(&[103]);
        assert_eq!(session.regular_feedback_at(), None);
    }

    #[test]
    fn publisher_nack_applies_changed_rtt_only_to_bound_buffers() {
        let now = Instant::now();
        let first = now + Duration::from_millis(20);
        let mut session = Session::new(&RtcConfig::default());
        session.streams.publisher_nack = true;
        let mid = Mid::from("v");
        for (ssrc, rid) in [(101u32, "q"), (102, "h")] {
            let stream = session.streams.expect_stream_rx(
                ssrc.into(), None, MidRid(mid, Some(rid.into())), false,
            );
            stream.ensure_media_register(false);
            for seq in [100u64, 102] {
                stream.update_register(
                    now, &RtpHeader::default(), crate::rtp_::Frequency::NINETY_KHZ, false, seq.into(),
                );
            }
            stream.maybe_create_nack(first, 999.into(), &mut session.feedback_tx);
            session.streams.set_publisher_rtt(mid, 150);
            session.streams.set_publisher_rtt(mid, 150);
            session.streams.set_publisher_rtt(mid, 0);
            let layer = session.streams.stream_rx(&ssrc.into()).unwrap();
            // Only the first buffer existed when the RTT changed.
            let retry_ms = if ssrc == 101 { 130 } else { 70 };
            assert_eq!(layer.publisher_nack_at(), Some(first + Duration::from_millis(retry_ms)));
        }
        // Same RID on a new primary SSRC gets a fresh queue with the default RTT.
        assert!(
            session
                .streams
                .change_stream_rx_ssrc(101.into(), 103.into())
        );
        let layer = session.streams.stream_rx(&103.into()).unwrap();
        assert!(layer.publisher_nack_at().is_none());
        layer.ensure_media_register(false);
        for seq in [200u64, 202] {
            layer.update_register(
                now,
                &RtpHeader::default(),
                crate::rtp_::Frequency::NINETY_KHZ,
                false,
                seq.into(),
            );
        }
        layer.maybe_create_nack(first, 999.into(), &mut session.feedback_tx);
        assert_eq!(
            layer.publisher_nack_at(),
            Some(first + Duration::from_millis(70))
        );
        session.streams.set_publisher_rtt(mid, 350);
        for ssrc in [102u32, 103] {
            let layer = session.streams.stream_rx(&ssrc.into()).unwrap();
            assert_eq!(layer.publisher_nack_at(), Some(first + Duration::from_millis(280)));
        }
    }

    #[test]
    fn actual_srtcp_downtrack_replies_to_first_rrtr_on_matching_sender() {
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x42; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut peer = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default());
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        for (ssrc, mid) in [(101, "a"), (102, "b")] {
            session.streams.declare_stream_tx(ssrc.into(), None, MidRid(mid.into(), None));
        }
        session.downtrack_dlrr = true;
        let mut deliver = |session: &mut Session, ssrc: u32, first: u32| {
            let mut bytes = vec![0x80, 207, 0, 7];
            bytes.extend_from_slice(&ssrc.to_be_bytes());
            for stamp in [first, 0x23456789] {
                bytes.extend_from_slice(&[4, 0, 0, 2]);
                bytes.extend_from_slice(&[0xed, 0x12]);
                bytes.extend_from_slice(&stamp.to_be_bytes());
                bytes.extend_from_slice(&[0, 0]);
            }
            session.handle_rtcp_receive(now, &peer.protect_rtcp(&bytes));
        };
        deliver(&mut session, 999, 1);
        deliver(&mut session, 102, 0);
        assert!(session.feedback_tx.is_empty());
        deliver(&mut session, 102, 0x12345678);
        assert!(session.pending_rrtrs.is_empty());
        // Exact Pion rtcp.ExtendedReport encoding: sender 102, one DLRR
        // for 102, first compact NTP unchanged, zero processing delay.
        let mut wire = [0u8; 128];
        let n = Rtcp::write_packet(&mut session.feedback_tx, &mut wire, false, |_| {});
        assert_eq!(
            &wire[..n],
            &[0x80, 207, 0, 5, 0, 0, 0, 102, 5, 0, 0, 3,
              0, 0, 0, 102, 0x12, 0x34, 0x56, 0x78, 0, 0, 0, 0]
        );
        assert!(session.feedback_tx.is_empty());
    }

    #[test]
    fn actual_srtcp_profile_extensions_do_not_report_loss_for_other_tracks() {
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x42; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut peer = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default());
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        for (ssrc, mid) in [(101, "a"), (102, "b")] {
            session
                .streams
                .declare_stream_tx(ssrc.into(), None, MidRid(mid.into(), None));
        }

        session.receiver_report_rtt_enabled = true;
        let mut bytes = Vec::new();
        for (kind, words) in [(201, 13), (200, 18)] {
            // RC=1. The 24-byte profile extension resembles a second block.
            bytes.extend_from_slice(&[0x81, kind, 0, words]);
            bytes.extend_from_slice(&999u32.to_be_bytes());
            if kind == 200 {
                bytes.extend_from_slice(&[0; 20]);
            }
            for (ssrc, loss) in [(101u32, 7), (102, 240)] {
                bytes.extend_from_slice(&ssrc.to_be_bytes());
                bytes.push(loss);
                bytes.extend_from_slice(&[0; 19]);
            }
        }
        session.handle_rtcp_receive(now, &peer.protect_rtcp(&bytes));
        let losses: Vec<_> = session.receiver_report_loss.iter()
            .map(|r| (r.ssrc, r.fraction_lost)).collect();
        assert_eq!(losses, [(101, 7)]);
        let mut packets = VecDeque::new();
        Rtcp::read_packet(&bytes, &mut packets);
        assert!(matches!(packets.pop_front(), Some(Rtcp::ReceiverReport(r)) if r.reports.len() == 1));
        assert!(matches!(packets.pop_front(), Some(Rtcp::SenderReport(r)) if r.reports.len() == 1));
    }

    #[test]
    fn queued_remb_does_not_follow_reused_primary_or_rtx_ssrc() {
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x42; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut peer = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default());
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        session.srtp_tx = Some(SrtpContext::new(crypto, profile, &key, false));
        session.remote_feedback_enabled = true;
        session.streams.declare_stream_tx(101.into(), Some(102.into()), MidRid("a".into(), None));
        session.streams.declare_stream_tx(103.into(), None, MidRid("b".into(), None));
        let mut receive = |session: &mut Session, target: u8| {
            let bytes = [
                0x8f, 206, 0, 5, 0, 0, 0, 9, 0, 0, 0, 0, b'R', b'E', b'M', b'B',
                1, 1, 0xd4, 0xc0, 0, 0, 0, target,
            ];
            session.handle_rtcp_receive(now, &peer.protect_rtcp(&bytes));
        };
        for target in [101, 102, 103] {
            receive(&mut session, target);
        }
        session.streams.stream_tx(&101.into()).unwrap().reset_receiver_report_source();
        receive(&mut session, 102);
        let targets = std::iter::from_fn(|| session.poll_event())
            .filter_map(|event| match event {
                Event::EgressBitrateEstimate(BweKind::ReceiverEstimate { ssrcs, .. }) => Some(ssrcs),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(targets, [vec![103], vec![102]]);
    }

    #[test]
    fn actual_srtcp_padded_nack_uses_pion_length_only_when_enabled() {
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x42; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut peer = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default());
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        session.remote_feedback_enabled = true;
        session.require_fir_media_ssrc = true;
        session.streams.declare_stream_tx(101.into(), None, MidRid("a".into(), None));

        let wire = [
            0xa1, 205, 0, 4, 0, 0, 0, 1, 0, 0, 0, 101, 0, 42, 0, 1, 0, 0, 0, 4,
        ];
        session.handle_rtcp_receive(now, &peer.protect_rtcp(&wire));
        assert_eq!(session.node_traffic.nacks_received, 2);
        session.pion_nack_framing = true;
        session.handle_rtcp_receive(now, &peer.protect_rtcp(&wire));
        // Pion reads both pairs: [42, 43] and [0, 3].
        assert_eq!(session.node_traffic.nacks_received, 2 + 4);
    }

    #[test]
    fn actual_srtcp_rapid_resync_preserves_later_feedback() {
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x42; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut peer = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default());
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        session.remote_feedback_enabled = true;
        session.require_fir_media_ssrc = true;
        session.streams.declare_stream_tx(101.into(), None, MidRid("a".into(), None));

        // Pion accepts RTPFB FMT=5 (Rapid Resynchronization Request).
        // Even without a native handler for it, keep the rest of the compound.
        let bytes = [
            0x85, 205, 0, 2, 0, 0, 0, 9, 0, 0, 0, 101,
            0x81, 205, 0, 3, 0, 0, 0, 9, 0, 0, 0, 101, 0, 7, 0, 3,
            0x8f, 206, 0, 5, 0, 0, 0, 9, 0, 0, 0, 0, b'R', b'E', b'M', b'B',
            1, 1, 0xd4, 0xc0, 0, 0, 0, 101,
            0x81, 206, 0, 2, 0, 0, 0, 9, 0, 0, 0, 101,
        ];
        session.handle_rtcp_receive(now, &peer.protect_rtcp(&bytes));
        assert_eq!(session.node_traffic.nacks_received, 3);
        let (rate, targets, _) = session.pending_receiver_estimates.pop_front().unwrap();
        assert_eq!(rate.as_u64(), 120_000);
        assert_eq!(targets, [101]);
        assert_eq!(session.streams.poll_keyframe_request().unwrap().mid, Mid::from("a"));
    }

    #[test]
    fn actual_srtcp_member_rejection_preserves_siblings_only_with_valid_framing() {
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x42; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut peer = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default());
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        for (ssrc, mid) in [(101, "a"), (102, "b")] {
            session
                .streams
                .declare_stream_tx(ssrc.into(), None, MidRid(mid.into(), None));
        }

        session.rtcp_packet_admission = Some(|packet| packet[0] != 0x84);
        let bytes = [
            0x81, 205, 0, 3, 0, 0, 0, 9, 0, 0, 0, 101, 0, 42, 0, 1,
            0x84, 206, 0, 2, 0, 0, 0, 9, 0, 0, 0, 101,
            0x81, 206, 0, 2, 0, 0, 0, 9, 0, 0, 0, 101,
        ];
        session.handle_rtcp_receive(now, &peer.protect_rtcp(&bytes[..bytes.len() - 4]));
        assert_eq!(session.node_traffic.nacks_received, 0);
        session.handle_rtcp_receive(now, &peer.protect_rtcp(&bytes));
        assert_eq!(session.node_traffic.nacks_received, 2);
        assert_eq!(session.streams.poll_keyframe_request().unwrap().mid, Mid::from("a"));
    }

    #[test]
    fn actual_srtcp_padded_fir_routes_by_pion_declared_length() {
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x42; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut peer = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default());
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        for (ssrc, mid) in [(101, "a"), (102, "b")] {
            session
                .streams
                .declare_stream_tx(ssrc.into(), None, MidRid(mid.into(), None));
        }

        // The second FCI word pair doubles as eight bytes of padding.
        // Native decoding uses only the first target, Pion reads both.
        let bytes = [
            0xa4, 206, 0, 6, 0, 0, 0, 9, 0, 0, 0, 101,
            0, 0, 0, 102, 1, 0, 0, 0, 0, 0, 0, 101, 2, 0, 0, 8,
        ];
        for (strict, expected) in [(false, "b"), (true, "a")] {
            session.require_fir_media_ssrc = strict;
            session.handle_rtcp_receive(now, &peer.protect_rtcp(&bytes));
            let request = session.streams.poll_keyframe_request().unwrap();
            assert_eq!(request.mid, Mid::from(expected));
            assert_eq!(request.kind, KeyframeRequestKind::Fir);
            assert!(session.streams.poll_keyframe_request().is_none());
        }
    }

    #[test]
    fn actual_srtcp_long_nack_and_fir_keep_tail_entries() {
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x42; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut peer = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default());
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        for (ssrc, mid) in [(101, "a"), (102, "b")] {
            session
                .streams
                .declare_stream_tx(ssrc.into(), None, MidRid(mid.into(), None));
        }

        session.require_fir_media_ssrc = true;
        // 63 NACK pairs followed by 32 FIR targets in one datagram.
        let mut bytes = vec![0x81, 205, 0, 65];
        bytes.extend_from_slice(&999u32.to_be_bytes());
        bytes.extend_from_slice(&101u32.to_be_bytes());
        for pid in 0..63u16 {
            bytes.extend_from_slice(&pid.to_be_bytes());
            bytes.extend_from_slice(&u16::from(pid == 62).to_be_bytes());
        }
        bytes.extend_from_slice(&[0x84, 206, 0, 66]);
        bytes.extend_from_slice(&999u32.to_be_bytes());
        bytes.extend_from_slice(&101u32.to_be_bytes());
        for index in 0..32 {
            let target = if index == 31 { 101u32 } else { 102u32 };
            bytes.extend_from_slice(&target.to_be_bytes());
            bytes.extend_from_slice(&[1, 0, 0, 0]);
        }
        session.handle_rtcp_receive(now, &peer.protect_rtcp(&bytes));
        assert_eq!(session.node_traffic.nacks_received, 64);
        let request = session.streams.poll_keyframe_request().unwrap();
        assert_eq!(request.mid, Mid::from("a"));
        assert_eq!(request.kind, KeyframeRequestKind::Fir);
        assert!(session.streams.poll_keyframe_request().is_none());
    }

    #[test]
    fn actual_srtcp_livekit_fir_requires_the_common_media_ssrc_in_the_fci() {
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x42; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut peer = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default());
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        for (ssrc, mid) in [(101, "a"), (102, "b")] {
            session
                .streams
                .declare_stream_tx(ssrc.into(), None, MidRid(mid.into(), None));
        }

        let mut deliver = |session: &mut Session, media: u32, targets: [u32; 2], pli| {
            // Real SRTCP through authentication, RTCP parsing, normalization and
            // SSRC-to-send-stream dispatch. Both FCI targets are valid streams.
            let mut bytes = vec![0x84, 206, 0, 6];
            bytes.extend_from_slice(&999u32.to_be_bytes());
            bytes.extend_from_slice(&media.to_be_bytes());
            for ssrc in targets {
                bytes.extend_from_slice(&ssrc.to_be_bytes());
                bytes.extend_from_slice(&[1, 0, 0, 0]);
            }
            if pli {
                bytes.extend_from_slice(&[0x81, 206, 0, 2]);
                bytes.extend_from_slice(&999u32.to_be_bytes());
                bytes.extend_from_slice(&101u32.to_be_bytes());
            }
            session.handle_rtcp_receive(now, &peer.protect_rtcp(&bytes));
            std::iter::from_fn(|| session.streams.poll_keyframe_request())
                .map(|request| (request.mid, request.kind))
                .collect::<Vec<_>>()
        };

        let native = deliver(&mut session, 0, [101, 102], false);
        assert_eq!(native.len(), 2);
        assert!(native.contains(&("a".into(), KeyframeRequestKind::Fir)));
        assert!(native.contains(&("b".into(), KeyframeRequestKind::Fir)));

        session.require_fir_media_ssrc = true;
        assert!(deliver(&mut session, 0, [101, 102], false).is_empty());
        assert!(deliver(&mut session, 101, [102, 102], false).is_empty());
        assert_eq!(
            deliver(&mut session, 101, [102, 101], false),
            [("a".into(), KeyframeRequestKind::Fir)]
        );
        assert_eq!(
            deliver(&mut session, 101, [101, 101], true),
            [("a".into(), KeyframeRequestKind::Pli)]
        );
    }

    #[test]
    fn fec_reports_follow_subscription_across_pause_and_ssrc_reuse() {
        let now = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x41; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut peer = SrtpContext::new(crypto, profile, &key, true);
        let mut rtc = crate::Rtc::new(now);
        rtc.session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        for (ssrc, mid) in [(101u32, "a"), (102, "b")] {
            rtc.session.streams.declare_stream_tx(ssrc.into(), None, MidRid(mid.into(), None));
            rtc.watch_fec_reports(ssrc.into(), true);
        }
        let mut report = |rtc: &mut crate::Rtc, target: u8, seq: u8, loss: u8| {
            let bytes = [
                0x81, 201, 0, 7, 0, 0, 0, 9,
                0, 0, 0, target, 0, 0, 0, loss, 0, 0, 0, seq,
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            ];
            rtc.session.handle_rtcp_receive(now, &peer.protect_rtcp(&bytes));
        };
        report(&mut rtc, 101, 50, 0);
        report(&mut rtc, 102, 60, 3);
        report(&mut rtc, 101, 100, 25);
        for ssrc in [101u32, 102] {
            rtc.watch_fec_reports(ssrc.into(), false);
            rtc.watch_fec_reports(ssrc.into(), true);
        }
        // Only the first sender changed subscriptions. The second paused FEC.
        rtc.session.streams.stream_tx(&101.into()).unwrap().reset_receiver_report_source();
        report(&mut rtc, 101, 150, 25);
        report(&mut rtc, 102, 110, 5);
        let counters = rtc.take_receiver_report_counters();
        let windows: Vec<_> = counters.iter()
            .map(|r| (*r.ssrc, r.extended_highest, r.cumulative_lost))
            .collect();
        assert_eq!(windows, [(102, 60, 3), (101, 150, 25), (102, 110, 5)]);
    }

    #[test]
    fn actual_srtcp_pion_routes_nack_before_the_next_receiver_report() {
        use crate::streams::RtpWrite;
        let start = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x41; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut peer = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default());
        session.receiver_report_rtt_enabled = true;
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        let params = session.codec_config.params().to_vec();
        let pt = params
            .iter()
            .find(|p| p.spec().codec == crate::format::Codec::Vp8)
            .unwrap()
            .pt();
        let codec_config = session.codec_config.clone();
        let media = Media::from_direct_api(
            "v".into(),
            0,
            crate::media::MediaKind::Video,
            ExtensionMap::empty(),
        );
        session.rtcp_packet_admission = Some(|_| true);
        session.streams.declare_stream_tx(101.into(), None, MidRid("v".into(), None))
            .set_adaptive_playout((100, 200), false);
        let send = |session: &mut Session, seq: u64, now: Instant| {
            let stream = session.streams.stream_tx(&101.into()).unwrap();
            stream.write_rtp(
                RtpWrite::new(pt, seq.into(), seq as u32 * 3000, now, vec![0x10, 0, 1])
                    .ext_vals(ExtensionValues {
                        play_delay_min: Some(MediaTime::from_millis(100)),
                        play_delay_max: Some(MediaTime::from_millis(200)),
                        ..Default::default()
                    }),
            );
            stream.handle_timeout(now, || (&media, &codec_config));
            let mut wire = Vec::new();
            let packet = stream
                .poll_packet(now, &ExtensionMap::empty(), None, &params, &mut wire)
                .unwrap();
            let ext = &packet.header.ext_vals;
            (ext.play_delay_min, ext.play_delay_max)
        };
        send(&mut session, 100, start);
        let mut rr = [0u8; 32];
        rr[..12].copy_from_slice(&[0x81, 201, 0, 7, 0, 0, 0, 9, 0, 0, 0, 101]);
        rr[16..20].copy_from_slice(&100u32.to_be_bytes());
        let mut bytes = vec![0x81, 205, 0, 3, 0, 0, 0, 9, 0, 0, 0, 101, 0, 98, 0, 1];
        bytes.extend_from_slice(&rr);
        let at = start + Duration::from_secs(1);
        session.handle_rtcp_receive(at, &peer.protect_rtcp(&bytes));
        assert_eq!(send(&mut session, 101, at).0, Some(MediaTime::from_millis(180)));
    }

    #[test]
    fn actual_srtcp_receiver_reports_emit_changed_matched_sender_rtt_and_fence_retired_sources() {
        use crate::streams::RtpWrite;
        let start = Instant::now();
        let crypto = crate::crypto::test_default_provider();
        let profile = SrtpProfile::AES128_CM_SHA1_80;
        let material = vec![0x41; profile.keying_material_len()];
        let key = KeyingMaterial::new(&material);
        let mut peer = SrtpContext::new(crypto, profile, &key, true);
        let mut session = Session::new(&RtcConfig::default());
        session.receiver_report_rtt_enabled = true;
        session.srtp_rx = Some(SrtpContext::new(crypto, profile, &key, true));
        let params = session.codec_config.params().to_vec();
        let pt = params
            .iter()
            .find(|p| p.spec().codec == crate::format::Codec::Vp8)
            .unwrap()
            .pt();
        let source;
        let lsr;
        let codec_config = session.codec_config.clone();
        let media = Media::from_direct_api(
            "v".into(),
            0,
            crate::media::MediaKind::Video,
            ExtensionMap::empty(),
        );
        {
            let stream = session.streams.declare_stream_tx(
                101.into(),
                Some(201.into()),
                MidRid("v".into(), None),
            );
            stream.set_rtx_cache(32, Duration::MAX, None);
            stream.set_adaptive_playout((100, 200), false);
            stream.write_rtp(RtpWrite::new(pt, 100.into(), 3000, start, vec![0x10, 0, 1])
                .nackable(true)
                .ext_vals(ExtensionValues {
                    play_delay_min: Some(MediaTime::from_millis(100)),
                    play_delay_max: Some(MediaTime::from_millis(200)),
                    ..Default::default()
                }));
            // Real send lifecycle: write queues with a future sentinel;
            // production handle_timeout stamps admitted packets before polling.
            stream.handle_timeout(start, || (&media, &codec_config));
            let mut wire = Vec::new();
            let packet = stream
                .poll_packet(start, &ExtensionMap::empty(), None, &params, &mut wire)
                .unwrap();
            assert_eq!(*packet.seq_no, 100);
            // Serialize the actual primary emission through the real crypto
            // provider too; initialization comes from poll_packet, not a fake
            // Tracker::primary test hook.
            let mut primary_crypto = SrtpContext::new(crypto, profile, &key, false);
            let protected = primary_crypto.protect_rtp(&wire, &packet.header, 100);
            assert!(protected.len() > wire.len());
            let mut outgoing = VecDeque::new();
            stream.create_sr_and_update(start, &mut outgoing, false);
            let Rtcp::SenderReport(sr) = outgoing.pop_front().unwrap() else {
                panic!("actual SR producer")
            };
            lsr = (sr.sender_info.ntp_time.as_ntp_64() >> 16) as u32;
            assert_ne!(lsr, 0);
            source = stream.receiver_report_source_id();
        }
        let report = |session: &mut Session,
                      peer: &mut SrtpContext,
                      at: Instant,
                      ssrc: u32,
                      lsr: u32,
                      dlsr: u32,
                      bad_auth: bool| {
            let mut bytes = vec![0u8; 32];
            bytes[..4].copy_from_slice(&[0x81, 201, 0, 7]);
            bytes[4..8].copy_from_slice(&999u32.to_be_bytes());
            bytes[8..12].copy_from_slice(&ssrc.to_be_bytes());
            bytes[16..20].copy_from_slice(&100u32.to_be_bytes());
            bytes[24..28].copy_from_slice(&lsr.to_be_bytes());
            bytes[28..32].copy_from_slice(&dlsr.to_be_bytes());
            let mut encrypted = peer.protect_rtcp(&bytes);
            if bad_auth {
                let last = encrypted.last_mut().unwrap();
                *last ^= 1;
            }
            session.handle_rtcp_receive(at, &encrypted);
        };
        let at = start + Duration::from_millis(250);
        // SenderReport report blocks feed native transport stats, but fixed
        // Go DownTrack does not treat them as participant-RPC RTT updates.
        let mut sender_report = vec![0u8; 52];
        sender_report[..4].copy_from_slice(&[0x81, 200, 0, 12]);
        sender_report[4..8].copy_from_slice(&999u32.to_be_bytes());
        sender_report[28..32].copy_from_slice(&101u32.to_be_bytes());
        sender_report[36..40].copy_from_slice(&100u32.to_be_bytes());
        sender_report[44..48].copy_from_slice(&lsr.to_be_bytes());
        sender_report[48..52].copy_from_slice(&8192u32.to_be_bytes());
        let encrypted = peer.protect_rtcp(&sender_report);
        session.handle_rtcp_receive(at, &encrypted);
        assert!(
            session.receiver_report_rtt.is_empty(),
            "piggybacked SR blocks are not the original downtrack RR callback"
        );
        report(&mut session, &mut peer, at, 101, lsr, 8192, true);
        let repair_mid = |session: &mut Session| {
            // Exercise ordinary RTX binding, not a MID-free probe replay.
            // Feed the sender directly to keep the playout loss sample below independent.
            let stream = session.streams.stream_tx(&101.into()).unwrap();
            let mut reports = ReportList::new();
            reports.push(crate::rtp_::NackEntry { pid: 100, blp: 0 });
            stream.handle_rtcp(at, RtcpFb::Nack(101.into(), reports));
            let mut exts = ExtensionMap::empty();
            exts.set(1, crate::rtp_::Extension::RtpMid);
            let mut wire = Vec::new();
            let repair = stream.poll_packet_inner(
                at, &exts, None, &params, &mut wire, None, None, Some(&[pt]),
            ).unwrap();
            assert_eq!(*repair.header.ssrc, 201);
            RtpHeader::parse(&wire, &exts).unwrap().ext_vals.mid
        };
        assert_eq!(repair_mid(&mut session), Some("v".into()));
        report(&mut session, &mut peer, at, 201, lsr, 8192, false);
        assert_eq!(repair_mid(&mut session), None);
        report(
            &mut session,
            &mut peer,
            at,
            101,
            lsr.wrapping_add(1),
            8192,
            false,
        );
        report(&mut session, &mut peer, at, 101, 0, 8192, false);
        assert!(
            session.receiver_report_rtt.is_empty(),
            "bad auth, RTX, unknown and zero LSR must not publish RTT"
        );
        report(&mut session, &mut peer, at, 101, lsr, 8192, false);
        let first = session.receiver_report_rtt.pop_front().unwrap();
        assert_eq!(
            (first.source_id, first.sequence, first.ssrc, first.rtt_ms),
            (source, 1, 101, 125)
        );
        assert_eq!(first.received_at, at);
        let send = |session: &mut Session, seq: u64, now: Instant| {
            let stream = session.streams.stream_tx(&101.into()).unwrap();
            stream.write_rtp(
                RtpWrite::new(pt, seq.into(), seq as u32 * 3000, now, vec![0x10, 0, 1])
                    .ext_vals(ExtensionValues {
                        play_delay_min: Some(MediaTime::from_millis(100)),
                        play_delay_max: Some(MediaTime::from_millis(200)),
                        ..Default::default()
                    }),
            );
            stream.handle_timeout(now, || (&media, &codec_config));
            let mut wire = Vec::new();
            let packet = stream
                .poll_packet(now, &ExtensionMap::empty(), None, &params, &mut wire)
                .unwrap();
            let ext = &packet.header.ext_vals;
            (ext.play_delay_min, ext.play_delay_max)
        };
        assert_eq!(send(&mut session, 101, at), (None, None));

        // A compound RR + NACK requests two missing packets (98 and 99).
        // This RR precedes the NACK, so its snapshot excludes those requests.
        let mut compound = vec![0u8; 48];
        compound[..4].copy_from_slice(&[0x81, 201, 0, 7]);
        compound[4..8].copy_from_slice(&999u32.to_be_bytes());
        compound[8..12].copy_from_slice(&101u32.to_be_bytes());
        compound[16..20].copy_from_slice(&100u32.to_be_bytes());
        compound[32..36].copy_from_slice(&[0x81, 205, 0, 3]);
        compound[36..40].copy_from_slice(&999u32.to_be_bytes());
        compound[40..44].copy_from_slice(&101u32.to_be_bytes());
        compound[44..].copy_from_slice(&[0, 98, 0, 1]);
        let encrypted = peer.protect_rtcp(&compound);
        session.handle_rtcp_receive(at, &encrypted);
        assert_eq!(send(&mut session, 102, at), (None, None));
        // DLSR0 is legal in original GetRttMs; neither the old native helper's
        // rejection nor its 70ms NACK fallback may leak into this producer.
        let at = start + Duration::from_millis(500);
        report(&mut session, &mut peer, at, 101, lsr, 0, false);
        let second = session.receiver_report_rtt.pop_front().unwrap();
        assert_eq!((second.sequence, second.rtt_ms), (2, 500));
        assert_eq!(
            send(&mut session, 103, at),
            (Some(MediaTime::from_millis(140)), Some(MediaTime::from_millis(200)))
        );
        report(&mut session, &mut peer, at, 101, lsr, 0, false);
        assert!(
            session.receiver_report_rtt.is_empty(),
            "unchanged RTT emits no new participant observation"
        );
        report(&mut session, &mut peer, at, 101, lsr, u32::MAX / 2, false);
        assert!(
            session.receiver_report_rtt.is_empty(),
            "anachronous subtraction rejected"
        );
        let replacement = session
            .streams
            .stream_tx(&101.into())
            .unwrap()
            .reset_receiver_report_source();
        assert_ne!(replacement, source);
        report(
            &mut session,
            &mut peer,
            start + Duration::from_secs(1),
            101,
            lsr,
            0,
            false,
        );
        assert!(
            session.receiver_report_rtt.is_empty(),
            "retired SR must not populate replacement logical sender"
        );
    }

    #[test]
    fn un_red_rejects_a_primary_payload_type_mismatch() {
        let expected_primary_pt = Pt::new_with_value(111);
        let data = RedEncoder::encode(0, &[1, 2, 3], &[]);
        let mut header = RtpHeader::default();

        assert!(
            un_red(&mut header, &data, expected_primary_pt).is_none(),
            "RED associated with Opus must not reinterpret a PCMU primary block as Opus"
        );
    }
}

#[cfg(test)]
#[path = "transport_fallback_tests.rs"]
mod transport_fallback_tests;
