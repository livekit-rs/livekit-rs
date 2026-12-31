use std::collections::{HashMap, VecDeque};
use std::fmt::{self};
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use crate::config_mod::RtcpReportIntervals;
use crate::format::CodecConfig;
use crate::format::PayloadParams;
use crate::media::{KeyframeRequest, MID_PROBE, Media, SenderFeedback};
use crate::pacer::QueueState;
use crate::packet::Vp8Patch;
use crate::rtp_::MidRid;
use crate::rtp_::Ssrc;
use crate::rtp_::{Bitrate, Pt};
use crate::rtp_::{MediaTime, SenderInfo};
use crate::rtp_::{Mid, Rid, SeqNo};
use crate::rtp_::{Rtcp, RtpHeader};
use crate::util::already_happened;

pub use self::receive::StreamRx;
pub(crate) use self::receive::SourceWindow;
pub use self::send::{RtpWrite, StreamTx, StreamTxQueueInfo};

mod receive;
pub(crate) mod register;
pub(crate) mod publisher_nack;
pub(crate) mod register_nack;
mod rtx_cache;
pub(crate) mod rtx_cache_buf;
mod send;
mod send_queue;
mod send_stats;

pub(crate) use send::{DEFAULT_RTX_CACHE_DURATION, DEFAULT_RTX_RATIO_CAP, DecoderFlush};

pub(crate) struct StreamTimeoutConfig<'a> {
    pub(crate) codecs: &'a CodecConfig,
    pub(crate) intervals: RtcpReportIntervals,
}

/// Packet of RTP data.
///
/// As emitted by [`Event::RtpPacket`][crate::Event::RtpPacket] when using rtp mode.
#[derive(Clone, PartialEq, Eq)]
pub struct RtpPacket {
    /// Extended sequence number to avoid having to deal with ROC.
    pub seq_no: SeqNo,

    /// Extended RTP time in the clock frequency of the codec. To avoid dealing with ROC.
    ///
    /// For a newly scheduled outgoing packet, the clock_rate is not correctly set until
    /// we do the poll_output().
    pub time: MediaTime,

    /// Parsed RTP header.
    pub header: RtpHeader,

    /// RTP payload. This contains no header.
    pub payload: Arc<[u8]>,

    vp8_patch: Option<Vp8Patch>,

    // The SFU supplies the original network arrival as the RTP write clock.
    // Unlike timestamp, this survives send-queue timestamping and pacing.
    source_at: Instant,

    /// str0m server timestamp.
    ///
    /// This timestamp has nothing to do with RTP itself. For outgoing packets, this is when
    /// the packet was first handed over to str0m and enqueued in the outgoing send buffers.
    /// For incoming packets it's the time we received the network packet.
    pub timestamp: Instant,

    /// Sender information from the most recent Sender Report(SR).
    ///
    /// If no Sender Report(SR) has been received or this packet is being sent by str0m this is [`None`].
    pub last_sender_info: Option<SenderInfo>,

    /// Whether this packet can be nacked.
    ///
    /// This is often false for audio, but might also be false for discardable frames when
    /// using temporal encoding as in a VP8 simulcast situation.
    pub(crate) nackable: bool,
}

/// Event when an encoded stream is considered paused/unpaused.
///
/// This means the stream has not received any data for some time (default 1.5 seconds).
#[derive(Debug)]
pub struct StreamPaused {
    /// The main SSRC of the encoded stream that paused.
    pub ssrc: Ssrc,

    /// The mid the encoded stream belongs to.
    pub mid: Mid,

    /// The rid, if the encoded stream has a rid.
    pub rid: Option<Rid>,

    /// Whether the stream is paused or not.
    pub paused: bool,
}

/// 255 is out of range for a real PT, which is 7 bit.
const BLANK_PACKET_DEFAULT_PT: Pt = Pt::new_with_value(255);

impl RtpPacket {
    /// Actual authenticated original-packet timing, when explicitly enabled.
    /// No frame assembly time or synthetic replay timestamp is substituted.
    pub fn forwarding_observation(&self) -> Option<crate::media::ForwardingPacket> {
        self.header
            .ext_vals
            .user_values
            .get::<crate::media::ForwardingPacketMeta>()
            .and_then(|value| value.0)
    }
    fn blank() -> RtpPacket {
        RtpPacket {
            seq_no: 0.into(),
            time: MediaTime::from_90khz(0),
            header: RtpHeader {
                payload_type: BLANK_PACKET_DEFAULT_PT,
                ..Default::default()
            },
            payload: Arc::default(), // This payload is never used. See RtpHeader::create_padding_packet
            vp8_patch: None,
            source_at: already_happened(),
            nackable: false,
            last_sender_info: None,
            timestamp: already_happened(),
        }
    }
}

/// Holder of incoming/outgoing encoded streams.
///
/// Each encoded stream is uniquely identified by an SSRC. The concept of mid/rid sits on the Media
/// level together with the ability to translate a mid/rid to an encoded stream.
#[derive(Debug)]
pub(crate) struct Streams {
    /// All incoming encoded streams.
    streams_rx: HashMap<Ssrc, StreamRx>,
    receive_traffic: crate::receive_traffic::Registry,

    /// Each incoming SSRC is mapped to a Mid/Ssrc. The Ssrc in the value is for the case
    /// where the incoming SSRC is for an RTX and we want the "main".
    rx_lookup: HashMap<Ssrc, RxLookup>,

    /// Time we last cleaned up unused entries from source_keys_rx.
    last_rx_lookup_cleanup: Instant,

    /// All outgoing encoded streams.
    streams_tx: HashMap<Ssrc, StreamTx>,

    /// RTX capped counts carried out of streams that were removed, `[audio, video]`.
    retired_rtx_capped: [u64; 2],

    /// Non-media padding source. Its sequence counter survives media changes.
    probe_tx: StreamTx,
    probe_media: Option<(Mid, Pt)>,

    /// Local SSRC used before we got any StreamTx. This is used for RTCP if we don't
    /// have any reasonable value to use.
    default_ssrc_tx: Ssrc,

    /// We need to report all RR/SR for a Mid together in one RTCP. This is a dynamic
    /// list that we don't want to allocate on every handle_timeout.
    mids_to_report: Vec<Mid>,

    /// Whether nack reports are enabled. This is an optimization to avoid too frequent
    /// Session::nack_at() when we don't need to send nacks.
    pub(crate) publisher_nack: bool,
    publisher_rtt: HashMap<Mid, u32>,
    // MediaTrack keeps XR precedence across layer and SSRC replacement.
    publisher_xr: std::collections::HashSet<Mid>,
    any_nack_active: Option<bool>,

    /// Whether periodic statistics reports are expected to be generated. This informs us on
    /// whether we should be holding onto data needed for those reports or not.
    enable_stats: bool,

    /// Threshold above which an outgoing RTP packet triggers an MTU warning. Used as a
    /// hard cap when selecting RTX cache entries for spurious padding.
    mtu_warn: usize,
    pub(crate) downtrack_counts: bool,
    pub(crate) require_primary_for_sr: bool,
    pub(crate) sender_intervals: Option<RtcpReportIntervals>,
    subscriber_report_at: Option<Instant>,
    pause_threshold: Duration,
}

/// Delay between cleaning up the RxLookup.
const RX_LOOKUP_CLEANUP_INTERVAL: Duration = Duration::from_millis(10_000);

/// How old an RxLookup entry may be.
const RX_LOOKUP_EXPIRY: Duration = Duration::from_millis(30_000);

#[derive(Debug)]
struct RxLookup {
    mid: Mid,
    main: Ssrc,
    last_used: Instant,
}

impl Streams {
    pub(crate) fn take_receive_traffic(&mut self) -> Vec<crate::ReceiveTraffic> {
        self.receive_traffic.take()
    }
    pub(crate) fn generated_receive_nacks(&self) -> u64 {
        self.receive_traffic.generated_nacks()
    }
    pub(crate) fn new(enable_stats: bool, mtu_warn: usize, pause_threshold: Duration) -> Self {
        Self {
            streams_rx: Default::default(),
            receive_traffic: Default::default(),
            rx_lookup: Default::default(),
            last_rx_lookup_cleanup: already_happened(),
            streams_tx: Default::default(),
            retired_rtx_capped: [0, 0],
            probe_tx: StreamTx::new_probe(mtu_warn),
            probe_media: None,
            default_ssrc_tx: 0.into(), // this will be changed
            mids_to_report: Vec::with_capacity(10),
            publisher_nack: false,
            publisher_rtt: HashMap::new(),
            publisher_xr: Default::default(),
            any_nack_active: None,
            enable_stats,
            mtu_warn,
            downtrack_counts: false,
            require_primary_for_sr: false,
            sender_intervals: None,
            subscriber_report_at: None,
            pause_threshold,
        }
    }

    pub(crate) fn map_dynamic_by_rid(
        &mut self,
        ssrc: Ssrc,
        midrid: MidRid,
        media: &mut Media,
        payload: PayloadParams,
        is_main: bool,
    ) -> Option<Ssrc> {
        // This is the point of the function.
        let rid = midrid
            .rid()
            .expect("map_dynamic_by_rid to be called with Rid");

        // Check if the mid/rid combo is not expected
        if !media.rids_rx().contains(rid) {
            trace!("Mid does not expect rid: {} {}", midrid.mid(), rid);
            return None;
        }

        self.map_dynamic_finish(midrid, ssrc, is_main, media, payload)
    }

    pub(crate) fn map_dynamic_by_pt(
        &mut self,
        ssrc: Ssrc,
        midrid: MidRid,
        media: &mut Media,
        payload: PayloadParams,
        is_main: bool,
    ) -> Option<Ssrc> {
        if media.rids_rx().is_specific() {
            trace!(
                "Media expects rid and RTP packet has only mid: {:?}",
                media.rids_rx()
            );
            return None;
        }

        self.map_dynamic_finish(midrid, ssrc, is_main, media, payload)
    }

    fn map_dynamic_finish(
        &mut self,
        midrid: MidRid,
        ssrc: Ssrc,
        is_main: bool,
        media: &mut Media,
        payload: PayloadParams,
    ) -> Option<Ssrc> {
        // A retained stream on the same MID may belong to an earlier SDP.
        // Select a negotiated primary once, for both lookup and replacement.
        let mut candidates = self.streams_rx.values().filter(|s| {
            // An explicitly declared primary coexists with the other SSRCs
            // on its MID. Only discovery can replace a stream by MID/RID.
            if is_main && !media.depayload_sources().is_empty() && s.ssrc() != ssrc {
                return false;
            }
            s.is_midrid(midrid)
                && (!is_main || s.rid() == midrid.rid())
                && media.accepts_receive_source(*s.ssrc(), s.rid())
        });
        let maybe_stream = candidates.next();
        let (ssrc_main, rtx) = if is_main {
            if !media.accepts_receive_source(*ssrc, midrid.rid()) {
                return None;
            }
            (ssrc, maybe_stream.and_then(|s| s.rtx()))
        } else {
            let Some(stream) = maybe_stream else {
                return None;
            };
            // Without an explicit FID pair, never guess between primaries.
            // A sibling may be negotiated but not yet have sent RTP.
            if candidates.next().is_some()
                || media.depayload_sources().iter().any(|id| *id != *stream.ssrc())
            {
                return None;
            }
            (stream.ssrc(), Some(ssrc))
        };

        let mut retired = None;
        if let Some(stream) = maybe_stream {
            let ssrc_from = stream.ssrc();
            // Only an explicit binding may restore a repair source retired
            // at a publication boundary, even after its lookup expires.
            if rtx.is_some_and(|id| stream.retired_repair(id)) {
                return None;
            }

            // Handle changes in SSRC.
            if ssrc_from != ssrc_main {
                // We got a change in main SSRC for this stream.
                if !self.change_stream_rx_ssrc(ssrc_from, ssrc_main) {
                    // A delayed packet from the previous SSRC must not reach
                    // expect_stream_rx and recreate a second owner of this RID.
                    return None;
                }

                // A replacement SSRC can restart any payload's sequence space.
                retired = Some(ssrc_from);
                media.reset_depayloaders_for_rid(midrid.rid());
            }
        }

        let suppress_nack = if payload.spec().codec.is_video() {
            !media.video_feedback.iter().any(|f| f.requests_repair(self.publisher_nack))
        } else {
            payload.resend.is_none()
        };

        // If stream already exists, this might only "fill in" the RTX.
        self.expect_stream_rx(ssrc_main, rtx, midrid, suppress_nack);
        retired
    }

    pub fn expect_stream_rx(
        &mut self,
        ssrc: Ssrc,
        rtx: Option<Ssrc>,
        midrid: MidRid,
        suppress_nack: bool,
    ) -> &mut StreamRx {
        // New stream might have enabled nacks.
        self.any_nack_active = None;

        // An SDP update can promote a former RTX SSRC to primary or
        // transfer it to a different primary. Retire both lookup paths.
        for source in std::iter::once(ssrc).chain(rtx) {
            if self.rx_lookup.get(&source).is_some_and(|route| route.main != ssrc) {
                self.rx_lookup.remove(&source);
            }
        }
        for old in self.streams_rx.values_mut() {
            if old.ssrc() == ssrc {
                continue;
            }
            if old.owns_rtx(ssrc) {
                old.release_rtx(ssrc);
            }
            if let Some(repair) = rtx.filter(|id| old.owns_rtx(*id)) {
                old.release_rtx(repair);
            }
        }

        let registry = self.receive_traffic.clone();
        let stream = self.streams_rx.entry(ssrc).or_insert_with(|| {
            let mut stream = StreamRx::new(ssrc, midrid, suppress_nack, self.pause_threshold)
                .with_publisher_nack(self.publisher_nack)
                .with_receive_traffic(registry);
            if let Some(&ms) = self.publisher_rtt.get(&stream.mid()) {
                stream.participant_rtt(ms);
            }
            stream
        });

        if let Some(rtx) = rtx {
            if stream.rtx() != Some(rtx)
                && let Some(retired) = stream.previous_rtx()
            {
                self.rx_lookup.remove(&retired);
            }
            stream.maybe_reset_rtx(rtx);
        }

        stream
    }

    pub(crate) fn release_rtx_source(&mut self, repair: Ssrc) {
        for stream in self.streams_rx.values_mut() {
            stream.release_rtx(repair);
        }
    }

    pub fn remove_stream_rx(&mut self, ssrc: Ssrc) -> bool {
        let stream = self.streams_rx.remove(&ssrc);
        let existed = stream.is_some();

        self.rx_lookup.retain(|k, l| *k != ssrc && l.main != ssrc);

        existed
    }

    pub fn declare_stream_tx(
        &mut self,
        ssrc: Ssrc,
        rtx: Option<Ssrc>,
        midrid: MidRid,
    ) -> &mut StreamTx {
        self.streams_tx
            .entry(ssrc)
            .or_insert_with(|| StreamTx::new(ssrc, rtx, midrid, self.enable_stats, self.mtu_warn))
    }

    pub fn remove_stream_tx(&mut self, ssrc: Ssrc) -> bool {
        let Some(stream) = self.streams_tx.remove(&ssrc) else {
            return false;
        };
        let capped = stream.rtx_capped();
        for (total, added) in self.retired_rtx_capped.iter_mut().zip(capped) {
            *total = total.saturating_add(added);
        }
        true
    }

    /// NACKed packets skipped for want of RTX budget, `[audio, video]`, counting live and
    /// removed streams. LiveKit Go: `prometheus.RecordRTXCapped` (`pkg/sfu/downtrack.go:2603`).
    pub(crate) fn rtx_capped(&self) -> [u64; 2] {
        let mut total = self.retired_rtx_capped;
        for stream in self.streams_tx.values().chain(std::iter::once(&self.probe_tx)) {
            let capped = stream.rtx_capped();
            for (t, c) in total.iter_mut().zip(capped) {
                *t = t.saturating_add(c);
            }
        }
        total
    }

    pub(crate) fn local_sender_ssrcs(&self) -> Vec<Ssrc> {
        self.streams_tx
            .values()
            .flat_map(|s| std::iter::once(s.ssrc()).chain(s.rtx()))
            .collect()
    }

    pub(crate) fn reset_send_buffers(&mut self) {
        for stream in self.streams_tx.values_mut() {
            stream.reset_buffers();
        }
    }

    pub fn stream_rx(&mut self, ssrc: &Ssrc) -> Option<&mut StreamRx> {
        self.streams_rx.get_mut(ssrc)
    }

    pub(crate) fn remote_feedback_stats(&self) -> Vec<crate::RemoteFeedbackStats> {
        self.streams_tx
            .values()
            .filter_map(StreamTx::remote_feedback_stats)
            .collect()
    }

    pub fn stream_tx(&mut self, ssrc: &Ssrc) -> Option<&mut StreamTx> {
        self.streams_tx.get_mut(ssrc)
    }

    /// Lookup the "main" SSRC and mid for a given SSRC(main or RTX).
    pub(crate) fn mid_ssrc_rx_by_ssrc_or_rtx(
        &mut self,
        now: Instant,
        ssrc: Ssrc,
    ) -> Option<(Mid, Ssrc)> {
        // A direct hit on SSRC is to prefer. The idea is that mid/rid are only sent
        // for the initial x seconds and then we start using SSRC only instead.
        if let Some(r) = self.rx_lookup.get_mut(&ssrc) {
            r.last_used = now;
            return Some((r.mid, r.main));
        }

        let maybe_stream = self.stream_rx_by_ssrc_or_rtx(ssrc);
        if let Some(stream) = maybe_stream {
            let mid = stream.mid();
            let ssrc_main = stream.ssrc();

            self.rx_lookup.insert(
                ssrc,
                RxLookup {
                    mid,
                    main: ssrc_main,
                    last_used: now,
                },
            );

            return Some((mid, ssrc_main));
        }

        None
    }

    pub(crate) fn reportable_rx(stream: &StreamRx, medias: &[Media]) -> bool {
        !stream.ssrc().is_probe()
            && (medias.is_empty() || medias.iter().find(|m| m.mid() == stream.mid()).is_some_and(|m| {
                m.accepts_receive_source(*stream.ssrc(), stream.rid())
            }))
    }

    // LiveKit starts one subscriberRTCPWorker on initial connection. A
    // subsequent subscription joins its next tick, even after an idle period.
    pub(crate) fn start_subscriber_reports(&mut self, now: Instant) {
        if self.downtrack_counts && self.sender_intervals.is_some() {
            self.subscriber_report_at.get_or_insert(now);
        }
    }

    pub(crate) fn regular_feedback_at(
        &self,
        i: RtcpReportIntervals,
        medias: &[Media],
    ) -> Option<Instant> {
        let r = self
            .streams_rx
            .values()
            .filter(|s| Self::reportable_rx(s, medias))
            .filter_map(|s| s.receiver_report_at(i));
        if let Some(at) = self.subscriber_report_at {
            return r.chain(Some(at)).min();
        }
        let tx = self.sender_intervals.unwrap_or(i);
        let s = self.streams_tx.values()
            .filter(|s| s.reportable(self.require_primary_for_sr))
            .map(|s| s.sender_report_at(tx));
        r.chain(s).min()
    }

    pub(crate) fn paused_at(&self) -> Option<Instant> {
        self.streams_rx.values().find_map(|s| s.paused_at())
    }

    pub(crate) fn send_stream(&self) -> Option<Instant> {
        if self.streams_tx.values().any(|s| s.need_timeout()) {
            Some(already_happened())
        } else {
            None
        }
    }

    pub(crate) fn is_receiving(&self) -> bool {
        !self.streams_rx.is_empty()
    }

    pub(crate) fn handle_timeout(
        &mut self,
        now: Instant,
        sender_ssrc: Ssrc,
        do_nack: bool,
        medias: &[Media],
        config: StreamTimeoutConfig<'_>,
        feedback: &mut VecDeque<Rtcp>,
    ) {
        let StreamTimeoutConfig { codecs, intervals } = config;

        self.mids_to_report.clear(); // Clear for checking StreamRx.
        if !self.publisher_nack {
            for stream in self.streams_rx.values() {
                if stream.need_rr(now, intervals) && Self::reportable_rx(stream, medias) {
                    self.mids_to_report.push(stream.mid());
                }
            }
        }

        for stream in self.streams_rx.values_mut() {
            stream.flush_receiver_requests(sender_ssrc, feedback, medias);

            // Publisher buffers report independently, including simulcast
            // siblings on the same MID. Ordinary peers retain grouped RRs.
            let due = if self.publisher_nack {
                stream.need_rr(now, intervals)
            } else {
                self.mids_to_report.contains(&stream.mid())
            };
            if due && Self::reportable_rx(stream, medias) {
                stream.create_rr_and_update(now, sender_ssrc, feedback);
            }

            // One m-line can switch between codecs with different feedback
            // capabilities. Check the received primary PT, not the RTX PT.
            if do_nack && Self::can_nack(stream, medias, self.publisher_nack) {
                stream.maybe_create_nack(now, sender_ssrc, feedback);
            }

            stream.handle_timeout(now);
        }

        self.mids_to_report.clear(); // start over for StreamTx.
        let tx = self.sender_intervals.unwrap_or(intervals);
        let subscriber_due = self.subscriber_report_at.as_mut().map(|at| {
            if now < *at {
                return false;
            }
            // The worker sleeps after each pass, without replaying missed ticks.
            *at = now + tx.audio;
            true
        });
        if subscriber_due.is_none() {
            for stream in self.streams_tx.values() {
                if stream.reportable(self.require_primary_for_sr) && stream.need_sr(now, tx) {
                    self.mids_to_report.push(stream.mid());
                }
            }
        }

        for stream in self.streams_tx.values_mut() {
            let mid = stream.mid();
            // Ordinary peers group sibling RIDs. LiveKit groups all bound
            // downtracks, retaining each sender's primary and clock gates.
            let due = match subscriber_due {
                Some(due) => due && stream.has_subscription_sdes(),
                None => self.mids_to_report.contains(&mid),
            };
            if due && stream.reportable(self.require_primary_for_sr) {
                stream.create_sr_and_update(now, feedback, self.downtrack_counts);
            }

            // Finding the first (main) PT that also has RTX for the Media is expensive,
            // this closure is run only when needed.
            // The unwrap is okay because we cannot have StreamTx with a Mid without the corresponding Media.
            let get_media = move || (medias.iter().find(|m| m.mid() == mid).unwrap(), codecs);

            stream.handle_timeout(now, get_media);
        }

        if now > self.rx_lookup_at() {
            self.rx_lookup
                .retain(|_, l| now - l.last_used <= RX_LOOKUP_EXPIRY);
            self.last_rx_lookup_cleanup = now;
        }
    }

    pub(crate) fn poll_keyframe_request(&mut self) -> Option<KeyframeRequest> {
        self.streams_tx.values_mut().find_map(|s| {
            let kind = s.poll_keyframe_request()?;
            Some(KeyframeRequest {
                mid: s.mid(),
                rid: s.rid(),
                kind,
            })
        })
    }

    pub(crate) fn poll_sender_feedback(&mut self, medias: &[Media]) -> Option<SenderFeedback> {
        self.streams_rx.values_mut().find_map(|s| {
            let (sender_info, at) = s.poll_sender_info()?;
            // Consume queued reports from a superseded source without emitting
            // them, even if its SSRC is negotiated again later.
            if !Self::reportable_rx(s, medias) {
                return None;
            }

            Some(SenderFeedback {
                mid: s.mid(),
                rid: s.rid(),
                received_at: at,
                sender_info,
            })
        })
    }

    pub(crate) fn poll_remb_request(&mut self) -> Option<(Mid, Bitrate)> {
        self.streams_tx
            .values_mut()
            .find_map(|s| s.poll_remb_request().map(|b| (s.mid(), b)))
    }

    pub(crate) fn poll_stream_paused(&mut self, medias: &[Media]) -> Option<StreamPaused> {
        self.streams_rx.values_mut().find_map(|stream| {
            let event = stream.poll_paused()?;
            Self::reportable_rx(stream, medias).then_some(event)
        })
    }

    pub(crate) fn has_stream_rx(&self, ssrc: Ssrc) -> bool {
        self.streams_rx.contains_key(&ssrc)
    }

    pub(crate) fn has_stream_tx(&self, ssrc: Ssrc) -> bool {
        self.streams_tx.contains_key(&ssrc)
    }

    pub(crate) fn streams_rx(&mut self) -> impl Iterator<Item = &mut StreamRx> {
        self.streams_rx.values_mut()
    }

    pub(crate) fn streams_tx(&mut self) -> impl Iterator<Item = &mut StreamTx> {
        self.streams_tx.values_mut()
    }

    pub(crate) fn ssrcs_tx(&self, mid: Mid) -> Vec<(Ssrc, Option<Ssrc>)> {
        self.streams_tx
            .values()
            .filter(|s| s.mid() == mid)
            .map(|s| (s.ssrc(), s.rtx()))
            .collect()
    }

    pub(crate) fn new_ssrc(&self) -> Ssrc {
        loop {
            // This new guarantees we never get SSRC 0 (reserved for BWE probes)
            let ssrc = Ssrc::new();

            let has_ssrc = self.has_stream_rx(ssrc) || self.has_stream_tx(ssrc);

            if has_ssrc {
                continue;
            }

            // Need to check RTX as well.
            let has_rtx_rx = self.streams_rx.values().any(|s| s.owns_rtx(ssrc));
            if has_rtx_rx {
                continue;
            }

            let has_rtx_tx = self.streams_tx.values().any(|s| s.rtx() == Some(ssrc));
            if has_rtx_tx {
                continue;
            }

            // Not used
            break ssrc;
        }
    }

    pub fn new_ssrc_pair(&self) -> (Ssrc, Ssrc) {
        let ssrc = self.new_ssrc();

        let rtx = loop {
            let proposed = self.new_ssrc();
            // Avoid clashing with just allocated main SSRC.
            if proposed != ssrc {
                break proposed;
            }
        };

        (ssrc, rtx)
    }

    pub(crate) fn first_ssrc_remote(&self) -> Ssrc {
        *self.streams_rx.keys().next().unwrap_or(&0.into())
    }

    pub(crate) fn first_ssrc_local(&mut self) -> Ssrc {
        if let Some(ssrc) = self.streams_tx.keys().next() {
            // If there is some local Tx SSRC, use that.
            *ssrc
        } else {
            // Fallback in case we don't have any Tx SSRC.
            if *self.default_ssrc_tx == 0 {
                // Do not use 0, allocate one that is not in session already.
                self.default_ssrc_tx = self.new_ssrc();
            }
            self.default_ssrc_tx
        }
    }

    /// Bind the probe source only while a cluster is authorized. Changing the
    /// binding drops queued padding but preserves the SSRC's SRTP sequence.
    pub(crate) fn set_probe_media(&mut self, media: Option<(Mid, Pt)>) {
        if media == self.probe_media {
            return;
        }
        self.probe_tx.reset_buffers();
        if let Some((mid, pt)) = media {
            self.probe_tx.set_probe_media(mid, pt);
        }
        self.probe_media = media;
    }

    /// Cancel generated padding on every possible probe source, including
    /// ordinary RTX streams preferred over the fallback probe SSRC. Do not reset
    /// live media/RTX queues or their extended sequence numbers.
    pub(crate) fn clear_pending_padding(&mut self) {
        self.probe_tx.clear_pending_padding();
        for stream in self.streams_tx.values_mut() {
            stream.clear_pending_padding();
        }
    }

    pub(crate) fn send_queue_states(
        &mut self,
        now: Instant,
        mut can_probe: impl FnMut(Mid, Pt) -> bool,
    ) -> impl Iterator<Item = QueueState> {
        // Snapshot each stream once, preferring media/RTX padding over the
        // fallback. No extra stream or retransmission-queue scan is needed.
        let mut media_padding = false;
        let mut probe_queue = self.probe_media.map(|_| {
            let mut queue = self.probe_tx.queue_state(now);
            queue.midrid = MidRid(MID_PROBE, None);
            queue
        });
        let mut streams = self.streams_tx.values_mut();
        std::iter::from_fn(move || {
            if let Some(stream) = streams.next() {
                let mut queue = stream.queue_state(now);
                if probe_queue.is_some() && queue.use_for_padding {
                    // Only negotiated feedback sources can provide probe padding.
                    // Ordinary padding keeps its existing eligibility.
                    queue.use_for_padding = stream
                        .padding_pt()
                        .is_some_and(|pt| can_probe(stream.mid(), pt));
                }
                media_padding |= queue.use_for_padding;
                return Some(queue);
            }
            let mut queue = probe_queue.take()?;
            queue.use_for_padding = !media_padding;
            Some(queue)
        })
    }

    pub(crate) fn stream_tx_by_midrid(&mut self, midrid: MidRid) -> Option<&mut StreamTx> {
        if midrid == MidRid(MID_PROBE, None) {
            self.probe_media?;
            return Some(&mut self.probe_tx);
        }
        self.streams_tx.values_mut().find(|s| s.is_midrid(midrid))
    }

    pub(crate) fn stream_rx_by_midrid(
        &mut self,
        midrid: MidRid,
        media: &Media,
    ) -> Option<&mut StreamRx> {
        // The caller may change the returned stream's NACK setting.
        self.any_nack_active = None;
        // A zero SSRC can be registered on the same MID as real media.
        // Feedback dispatch skips probes, so selecting one would consume
        // the PLI throttle window without sending a keyframe request.
        // SDP registration and feedback must agree on the first available
        // primary. Hash table iteration order is unrelated to the offer.
        if !media.depayload_sources().is_empty() {
            if midrid.rid().is_some() || media.stopped() || !media.direction().is_receiving() {
                return None;
            }
            let primary = media.depayload_sources().iter().copied().find(|id| {
                self.streams_rx.get(&Ssrc::from(*id)).is_some_and(|stream| {
                    !stream.ssrc().is_probe() && stream.mid() == midrid.mid() && stream.rid().is_none()
                })
            })?;
            return self.streams_rx.get_mut(&primary.into());
        }

        // With discovery enabled, prefer an unnamed stream for a MID-only
        // request, retaining the wildcard fallback for RID-only simulcast.
        self.streams_rx.values_mut()
            .filter(|s| {
                !s.ssrc().is_probe()
                    && s.is_midrid(midrid)
                    && media.accepts_receive_source(*s.ssrc(), s.rid())
            })
            .min_by_key(|s| {
                let order = match (media.rids_rx(), s.rid()) {
                    (crate::media::Rids::Specific(rids), Some(rid)) => {
                        rids.iter().position(|r| *r == rid).unwrap_or(usize::MAX)
                    }
                    _ => 0,
                };
                (s.rid() != midrid.rid(), order, *s.ssrc())
            })
    }

    pub(crate) fn has_publisher_xr(&self, mid: Mid) -> bool {
        self.publisher_xr.contains(&mid)
    }

    pub(crate) fn mark_publisher_xr(&mut self, mid: Mid) {
        self.publisher_xr.insert(mid);
    }

    pub(crate) fn set_publisher_rtt(&mut self, mid: Mid, ms: u32) {
        if ms == 0 || self.publisher_rtt.get(&mid) == Some(&ms) || self.has_publisher_xr(mid) {
            return;
        }
        self.publisher_rtt.insert(mid, ms);
        for stream in self.streams_rx_by_mid(mid) {
            stream.participant_rtt(ms);
        }
    }

    pub(crate) fn clear_publisher_rtt(&mut self, mid: Mid) {
        self.publisher_rtt.remove(&mid);
        self.publisher_xr.remove(&mid);
        for stream in self.streams_rx_by_mid(mid) {
            stream.reset_publisher_nack();
        }
    }

    pub(crate) fn remove_streams_by_mid(&mut self, mid: Mid) {
        self.publisher_rtt.remove(&mid);
        self.publisher_xr.remove(&mid);
        self.streams_tx.retain(|_, s| s.mid() != mid);
        self.streams_rx.retain(|_, s| s.mid() != mid);
        self.rx_lookup.retain(|_, v| v.mid != mid);
    }

    /// An iterator over all the tx streams for a given mid.
    pub(crate) fn streams_tx_by_mid(&mut self, mid: Mid) -> impl Iterator<Item = &mut StreamTx> {
        self.streams_tx.values_mut().filter(move |s| s.mid() == mid)
    }

    /// An iterator over all the rx streams for a given mid.
    pub(crate) fn streams_rx_by_mid(&mut self, mid: Mid) -> impl Iterator<Item = &mut StreamRx> {
        self.streams_rx.values_mut().filter(move |s| s.mid() == mid)
    }

    pub(crate) fn reset_buffers_tx(&mut self, mid: Mid) {
        for s in self.streams_tx_by_mid(mid) {
            s.reset_buffers();
        }
    }

    pub(crate) fn reset_buffers_rx(
        &mut self,
        mid: Mid,
        max_seq_lookup: impl Fn(Ssrc) -> Option<SeqNo>,
    ) {
        for s in self.streams_rx_by_mid(mid) {
            s.reset_buffers(&max_seq_lookup);
        }
    }

    pub(crate) fn change_stream_rx_ssrc(&mut self, ssrc_from: Ssrc, ssrc_to: Ssrc) -> bool {
        // This unwrap is OK, because we can't call change_stream_rx_ssrc without first
        // knowing there is such a StreamRx.
        let maybe_change = self.streams_rx.get_mut(&ssrc_from).unwrap();

        // The StreamRx is allowed to not change the SSRC in case it is switching back
        // to the previous SSRC. This is to avoid flapping in case RTP packets arrive
        // out of order.
        let did_change = maybe_change.change_ssrc(ssrc_to);

        if did_change {
            // Go's ReceiverBase.setupBuffer seeds replacement layers with
            // the same cached RTT as newly added layers.
            if let Some(&ms) = self.publisher_rtt.get(&maybe_change.mid()) {
                maybe_change.participant_rtt(ms);
            }

            // Unwrap is OK, see above.
            let to_change = self.streams_rx.remove(&ssrc_from).unwrap();

            // Reinsert under new SSRC key.
            self.streams_rx.insert(ssrc_to, to_change);

            // Remove previous mappings for the SSRC
            self.rx_lookup
                .retain(|k, l| *k != ssrc_from && l.main != ssrc_from);
        }

        did_change
    }

    fn stream_rx_by_ssrc_or_rtx(&self, ssrc: Ssrc) -> Option<&StreamRx> {
        self.streams_rx
            .values()
            .find(|s| s.ssrc() == ssrc || s.owns_rtx(ssrc))
    }

    pub(crate) fn update_video_nack(&mut self, mid: Mid, enabled: bool) {
        self.any_nack_active = None;
        for stream in self.streams_rx_by_mid(mid) {
            stream.suppress_nack(!enabled);
        }
    }

    fn can_nack(stream: &StreamRx, medias: &[Media], publisher: bool) -> bool {
        // Direct RTP sessions may register streams without SDP media.
        if medias.is_empty() {
            return stream.nack_enabled();
        }
        stream.nack_enabled()
            && medias.iter().find(|m| m.mid() == stream.mid()).is_some_and(|m| {
                // A delayed packet can reopen a gap on a retained SRTP stream.
                // Exclude it from both NACK scheduling and feedback generation.
                m.accepts_receive_source(*stream.ssrc(), stream.rid())
                    && (m.kind() != crate::media::MediaKind::Video
                        || m.remote_pts().is_empty()
                        || stream.received_pt().is_none_or(|pt| {
                            m.video_feedback.iter().any(|f| f.pt == pt && f.requests_repair(publisher))
                        }))
            })
    }

    pub(crate) fn publisher_nack_at(&self, medias: &[Media]) -> Option<Instant> {
        self.streams_rx.values()
            .filter_map(|stream| {
                let deadline = stream.publisher_nack_at()?;
                Self::can_nack(stream, medias, self.publisher_nack).then_some(deadline)
            })
            .min()
    }

    pub(crate) fn any_nack_enabled(&mut self) -> bool {
        if self.any_nack_active.is_none() {
            self.any_nack_active = Some(self.streams_rx.values().any(|s| s.nack_enabled()));
        }
        self.any_nack_active.unwrap()
    }

    fn rx_lookup_at(&self) -> Instant {
        self.last_rx_lookup_cleanup + RX_LOOKUP_CLEANUP_INTERVAL
    }
}

impl fmt::Debug for RtpPacket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RtpPacket")
            .field("seq_no", &self.seq_no)
            .field("time", &self.time)
            .field("header", &self.header)
            .field("payload", &self.payload.len())
            .field("nackable", &self.nackable)
            .field("timestamp", &self.timestamp)
            .finish()
    }
}
