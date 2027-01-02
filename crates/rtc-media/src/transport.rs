//! One client peer connection: a str0m `Rtc` plus its signaling, candidate,
//! data-channel and single-PC section bookkeeping. Cross-object logic (down tracks,
//! up tracks) lives in the engine; this module owns the str0m drive loop.

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use rtc_core::ids::TransportId;
use rtc_core::media_api::{DataKind, PcRole, PublishedTrackSpec, TransportSpec};
use str0m::change::SdpPendingOffer;
use str0m::channel::ChannelId;
use str0m::media::{MediaKind, Mid};
use str0m::{Candidate, Event, Input, Output, Rtc, RtcError};

use crate::net::{PacketOut, Proto};

/// Data channel labels (signaling.md §7).
pub(crate) const LABEL_RELIABLE: &str = "_reliable";
pub(crate) const LABEL_LOSSY: &str = "_lossy";
pub(crate) const LABEL_DATA_TRACK: &str = "_data_track";

/// Subscriber answer timeout (§3.4).
pub(crate) const ANSWER_TIMEOUT: Duration = Duration::from_secs(15);
/// ICE disconnected this long → transport failed.
pub(crate) const DISCONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Negotiation debounce (transport.go:2009-2052).
pub(crate) const NEGOTIATE_SHORT: Duration = Duration::from_millis(10);
pub(crate) const NEGOTIATE_LONG: Duration = Duration::from_millis(150);

/// Bound on drain rounds per drive (each round may feed `Input::Timeout(now)` to let
/// str0m packetize queued frames, one per media per round).
const MAX_DRIVE_ROUNDS: usize = 16;
/// Far future used when an `Rtc` is closed.
const FAR: Duration = Duration::from_secs(3600);
/// Recoverable errors tolerated per drive before the `Rtc` is given up.
const MAX_SOFT_ERRORS: usize = 64;

/// Per-frame errors (bad payload from a publisher, a frame for a stream that just
/// went away): str0m has already dropped the offending item, polling may go on.
pub(crate) fn recoverable(e: &RtcError) -> bool {
    matches!(
        e,
        RtcError::Packet(..)
            | RtcError::NoSenderSource
            | RtcError::UnknownPt(_)
            | RtcError::UnknownRid(_)
            | RtcError::WriteWithoutPoll
    )
}

/// Server-offer negotiation state (`negotiationState`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NegState {
    Idle,
    /// Offer sent, waiting for the answer.
    Remote,
    /// Changes arrived while waiting; offer again right after the answer.
    Retry,
}

pub(crate) struct ChannelEntry {
    pub id: ChannelId,
    pub label: String,
    /// `None` for labels other than `_reliable` / `_lossy`.
    pub kind: Option<DataKind>,
}

/// Remote media info captured from the client's offer.
#[derive(Clone, Debug, Default)]
pub(crate) struct RemoteInfo {
    pub opus_fec: crate::sdp_munge::OpusFec,
    pub msid_track_id: String,
    /// Individual negotiated encodings accepted by the RTP receiver.
    pub rids: Vec<String>,
    /// Spatial slots used in TrackInfo and subscriber layer selection.
    pub layer_rids: Vec<String>,
    /// Negotiated codec preference shared by the answer and published track.
    pub preferred_mime: Option<&'static str>,
    /// Current non-RID receiver's declared primary sources. Native receive
    /// streams may outlive an inactive m-line and its previous publication.
    /// RID and undeclared-source discovery have no fixed SSRC list.
    pub primary_ssrcs: Option<Vec<u32>>,
}

impl RemoteInfo {
    /// A native stream can outlive the SDP source that created it.
    pub(crate) fn accepts_source(&self, ssrc: u32, rid: Option<str0m::media::Rid>) -> bool {
        // Removing simulcast from the offer retires every RID. An absent
        // SSRC allowlist permits discovery only on the new RID-less receiver.
        if let Some(sources) = &self.primary_ssrcs {
            return rid.is_none() && sources.contains(&ssrc);
        }
        self.accepts_rid(rid)
    }

    pub(crate) fn accepts_rid(&self, rid: Option<str0m::media::Rid>) -> bool {
        match rid {
            Some(rid) => self.rids.iter().any(|id| id == &*rid),
            None => self.rids.is_empty(),
        }
    }
}

/// First authenticated native primary receiver, retained for late BindTrack.
/// CID guards cached replay, but is not packet-level generation proof for RID
/// sources reusing a MID without a declared SSRC allowlist.
pub(crate) struct PublicationRtp {
    pub cid: String,
    pub ssrc: u32,
    pub mime: String,
    pub payload_type: u8,
    pub receiver: Option<(str0m::media::Rid, u32, u32)>,
    // The remaining simulcast layers share the primary receiver's MID and codec.
    pub siblings: Vec<(str0m::media::Rid, u32, u32)>,
}

/// Pion configureRTPReceivers replaces all tracks on the transceiver
/// if even one of its configured RIDs is missing from the new offer.
pub(crate) fn removes_rid(old: &[String], new: &[String]) -> bool {
    old.iter().any(|rid| !new.contains(rid))
}

impl PublicationRtp {
    /// RTX may be discovered after the primary packet but before BindTrack.
    pub(crate) fn remember_repair(&mut self, rid: str0m::media::Rid, primary: u32, repair: u32) {
        if primary == 0 || repair == 0 || rid.is_empty() {
            return;
        }
        for layer in self.receiver.iter_mut().chain(&mut self.siblings) {
            if layer.0 == rid && layer.1 == primary && layer.2 == 0 {
                layer.2 = repair;
                break;
            }
        }
    }


    pub(crate) fn matches_receiver(&self, info: &RemoteInfo) -> bool {
        self.cid == info.msid_track_id
            && info.accepts_source(self.ssrc, self.receiver.map(|r| r.0))
            && self.siblings.iter().all(|&(rid, ssrc, _)| info.accepts_source(ssrc, Some(rid)))
    }
}

#[derive(Default)]
pub(crate) struct IoCounters {
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub packets_in: u64,
    pub packets_out: u64,
    pub nacks: u64,
    pub plis: u64,
}

#[derive(Clone, Copy)]
pub(crate) struct RecoveryPending {
    pub started: Instant,
    pub deadline: Instant,
    pub sdp_applied: bool,
}

#[derive(Default)]
struct PausedFecSend {
    seed: Option<crate::flexfec_tx::EncoderState>,
    loss: crate::flexfec_tx::LossAggregator,
    watched_media: Option<u32>,
}

pub(crate) struct Transport {
    pub peer_connections: Option<std::sync::Arc<crate::PeerConnectionCounters>>,
    connection_started: bool,
    pub spec: TransportSpec,
    pub recovery_epoch: u64,
    pub recovery_pending: Option<RecoveryPending>,
    pub owned_out: Option<Box<dyn PacketOut>>,
    /// Real accepted remote offer retained only for explicit one-shot finalization.
    pub one_shot_offer: Option<(u32, String)>,
    /// Ready to answer once the current ICE generation finishes gathering.
    pub one_shot_answer_waiting: Option<(u32, String)>,
    pub refresh_one_shot_host: bool,
    pub defer_one_shot_answer: bool,
    pub rtc: Rtc,
    pub ufrag: String,
    /// Local candidates as accepted by str0m (ufrag adopted), in signalling order.
    pub candidates: Vec<Candidate>,
    pub next_timeout: Instant,
    /// Latest time fed to `rtc` (str0m `last_now`). str0m stamps abs-send-time
    /// and paces with it, so `drive` advances it before sending.
    pub rtc_clock: Instant,
    pub has_bwe: bool,
    pub remote_feedback: Option<crate::feedback::Feedback>,

    // ---- signaling ----
    pub local_description_sent: bool,
    /// All local candidates are supplied before create_transport returns. This
    /// marks the first committed local offer, after synchronous host gathering.
    pub local_host_gathering_complete: bool,
    pub last_local_offer_sdp: Option<String>,
    pub candidate_cursor: usize,
    pub gather_srflx: bool,
    pub srflx_pending: bool,
    pub last_local_first_mid: Option<String>,
    pub remote_description_applied: bool,
    /// RFC 2198 payload types the peer advertised per audio m-line. `str0m::media::Media::remote_pts`
    /// folds a `red` mapping onto the codec it protects, so the chain type a peer accepts is
    /// only knowable from its SDP text. Replaced on every accepted remote description.
    pub remote_red_pts: std::collections::HashMap<Mid, Vec<u8>>,
    /// FlexFEC-03 repair flows the peer declared as `a=ssrc-group:FEC-FR`, as
    /// `repair ssrc -> protected media ssrc`. Go records these only while the same negotiation
    /// gate that registers the codec is open (`pkg/rtc/transport.go:1819-1822`, `:3132-3149`)
    /// and hands each pair to the buffer factory.
    pub fec_pairs: std::collections::HashMap<u32, u32>,
    /// The live receive flow of each protected media SSRC: decoder plus the media wire bytes it
    /// may XOR. Go keeps this in the track's `BufferBase` (`pkg/sfu/buffer/buffer_base.go:1053-1071`);
    /// a flow exists exactly while its pair is declared, and str0m only forwards arrivals whose
    /// payload type matches the declared repair type (`:1155-1160`).
    pub fec_flows: std::collections::HashMap<u32, crate::fec_flow::FecFlow>,
    /// Cumulative FlexFEC counters of this transport, the Go equivalent of
    /// `rtpStats.UpdateFEC` per feed (`pkg/sfu/buffer/buffer_base.go:1195-1202`).
    pub fec_stats: crate::flexfec::FecStats,
    /// Repairs this transport sent to its subscribers, i.e. the arguments of
    /// `prometheus.RecordFECDownstream` (`pkg/rtc/subscribedtrack.go:173`).
    pub fec_send_stats: crate::fec_send_flow::FecSendStats,
    /// Virtual pacer timestamp for deterministic packet-loop fixtures.
    #[cfg(test)]
    pub(crate) fec_pacer_time_ns: Option<i64>,
    /// Repair streams this server offered per sending video m-line, as `(media, repair, pt)`.
    /// Go has pion allocate the FEC SSRC when the flexfec-03 codec is registered
    /// (`pkg/rtc/mediaengine.go:139-147`) and reports it back through the transceiver; str0m has no
    /// flexfec-03 codec, so the pair is minted while the offer text is munged and applied at bind.
    /// An entry survives a renegotiation (the repair SSRC must not move under a live encoder) and
    /// is dropped when its section stops offering protection.
    pub fec_send_offers: HashMap<Mid, crate::sdp_munge::FecSendDecl>,
    /// flexfec-03 payload types the peer accepted per m-line, i.e. Go's
    /// `negotiatedCodecParameters` gate in `bindFEC` (`pkg/sfu/downtrack_fec.go:38-40`).
    pub fec_send_answered: HashMap<Mid, u8>,
    /// The live send-side flow of each protected media SSRC: encoder, loss history and the
    /// protection the subscriber asked for. Go keeps this on the `DownTrack`
    /// (`pkg/sfu/downtrack_fec.go:29-52`); a media SSRC is stable across the renegotiations of one
    /// track, which is the same lifetime.
    pub fec_send: HashMap<u32, crate::fec_send_flow::FecSendFlow>,
    /// Repair sequence state saved when a flow closed, i.e. Go's `d.fecState`
    /// (`pkg/sfu/downtrack_fec.go:71-79`). Key by sender MID across temporary SDP refusals.
    /// EncoderState checks the repair SSRC before restoring a sequence number.
    /// Move the loss window together with the encoder seed on every rebind.
    fec_send_states: HashMap<Mid, PausedFecSend>,
    /// A protected flow's reserved overhead moved, i.e. Go's pending `OnSubscriptionChanged`
    /// (`pkg/sfu/downtrack_fec.go:135-137`). Consumed by the drive that produced it.
    pub fec_alloc_due: HashSet<u32>,
    pub queued_remote_candidates: Vec<Candidate>,
    pub queued_candidate_error: bool,
    pub remote_trickle_ufrags: Vec<String>,
    pub trickled_candidates: usize,
    pub trickle_epoch: u64,

    // ---- connection ----
    pub connected: bool,
    /// One notification for native aggregate PC!=New, earlier than DTLS.
    pub established_reported: bool,
    /// A remote description was applied, so the aggregate PC has left New; the
    /// event is emitted by the next drained drive of this transport.
    pub pc_start_pending: bool,
    pub ice_first_connected_at: Option<Instant>,
    pub selected_ice_last_receive: Option<Instant>,
    pub ice_started_at: Option<Instant>,
    pub tcp_ice_deadline: Option<Instant>,
    pub post_ice_deadline: Option<Instant>,
    /// The remote closed DTLS/SCTP on a connected PC. Fixed pion keeps the PC
    /// connected until ICE consent expires, so failure waits for the source
    /// selected-pair deadline instead of firing on the close itself.
    pub remote_closed_at: Option<Instant>,
    /// When ICE checking began on a PC that has never connected (first applied
    /// remote description). Pion fails a checking agent after 10s + 5s
    /// (livekit/ice agent.go connectivityChecks).
    pub ice_checking_since: Option<Instant>,
    /// Next periodic contact of the initial ICE connectivity check loop.
    pub ice_next_check_at: Option<Instant>,
    pub signaling_rtt_ms: u32,
    pub last_ice_path: Option<(rtc_core::transport_fallback::IceConnection, Option<Instant>)>,
    pub first_remote_offer_has_data: Option<bool>,
    pub opened_data_kinds: [bool; 2],
    pub fully_established_reported: bool,
    /// Source resettable peerConnectionLastconnectedAt, separate from transport liveness.
    pub fully_established_connected: bool,
    pub data_connection_seen: bool,
    pub reset_established_on_ice_restart: bool,
    pub remote_offer_ice: Option<(String, String)>,
    pub disconnected_since: Option<Instant>,
    pub failed: bool,

    // ---- server-offer negotiation (dual-PC subscriber) ----
    pub neg: NegState,
    pub pending_offer: Option<SdpPendingOffer>,
    pub offer_seq: u32,
    pub answer_deadline: Option<Instant>,
    pub negotiation_failed: bool,
    pub debounce_at: Option<Instant>,
    pub last_negotiation: Option<Instant>,
    pub ice_restart_pending: bool,
    /// One explicit restart invocation; deferred credentials remain separate.
    pub ice_restart_requested: bool,
    pub pending_restart_ufrag: Option<String>,
    /// Down tracks waiting for an m-line in the next offer.
    pub pending_adds: Vec<usize>,
    /// Mids to stop in the next offer.
    pub pending_stops: Vec<Mid>,
    pub cached_senders: HashMap<rtc_core::ids::TrackSid, crate::downtrack::CachedSender>,
    /// Mids added by the outstanding offer.
    pub offered: Vec<Mid>,
    pub channels_created: bool,

    // ---- data channels ----
    pub channels: Vec<ChannelEntry>,
    // Admission follows SCTP channel lifetime, independent of writer replacement.
    pub local_channel_ids: Vec<ChannelId>,
    pub remote_channel_ids: HashSet<ChannelId>,
    pub data_track_writer: Option<(ChannelId, crate::data_track_writer::DataTrackWriter)>,
    /// Two bounded terminal writer slots, only after an actual open/close pair.
    pub closed_data_kinds: [bool; 2],
    pub ordinary_data_writers: HashMap<ChannelId, crate::ordinary_data_writer::Writer>,

    // ---- publisher side ----
    /// Remote-offered receive mids already reported (RemoteMediaAdded).
    pub remote_mids: HashSet<Mid>,
    pub remote_info: HashMap<Mid, RemoteInfo>,
    /// Go selects preferences only for new MIDs (GetUnmatchMediaForOffer).
    /// A transceiver outlives its publication, including a default codec order.
    pub publisher_codec_preferences: HashMap<Mid, Option<&'static str>>,
    /// Last negotiated encoder hints for each publisher transceiver, retained
    /// on its own MID if the next answer makes that transceiver inactive.
    pub publisher_bitrate_hints: HashMap<Mid, String>,
    /// First authenticated primary packet codec, keyed by current MID/CID.
    pub publication_rtp: HashMap<Mid, PublicationRtp>,
    /// Announced pending publications (ExpectTrack), not yet bound.
    pub expected: Vec<PublishedTrackSpec>,
    pub released_track_cids: HashSet<String>,

    /// Pion transceiver directions for offered RTP MIDs without a bound sender.
    pub idle_directions: HashMap<Mid, str0m::media::Direction>,

    // ---- single PC ----
    /// Client-offered sections we may send on (offer order).
    pub send_sections: Vec<(Mid, MediaKind)>,
    /// Active down tracks per assigned mid.
    pub assigned: Vec<(Mid, usize)>,
    /// Mids that ever carried a down track (never reused for another track).
    pub used_mids: HashSet<Mid>,
    /// Mids whose down track ended; answered `inactive` forever.
    pub retired: HashSet<Mid>,
    /// Down tracks waiting for a client section (FIFO).
    pub pending_single: VecDeque<usize>,
    /// Sections already requested via MediaSectionsRequirement (audio, video).
    pub requested: (u32, u32),
    pub requirement_dirty: bool,
    pub requirement_force: bool,

    // ---- bandwidth ----
    pub estimate_bps: Option<u64>,
    /// Native-mode allocation/probe policy (HEAD semantics). It owns the vendor
    /// str0m BWE validation/pacing decisions; since C74-e2 it no longer produces
    /// the allocation capacity in Go-parity send-side mode, where the committed
    /// channel capacity below is the authority.
    pub probes: crate::probe_controller::ProbeController,
    /// The application-owned Go-parity send-side estimator, native mode only.
    ///
    /// It ingests the real vendor `SendSideFeedback` observations and derives
    /// its own capacity/congestion state and probe clusters. In native mode it is
    /// the allocation authority: its congestion transitions commit
    /// [`Transport::committed_channel_capacity_bps`], which `capacity()` returns.
    pub send_side: Option<crate::send_side_bwe::SendSideBwe>,
    /// Last diagnostic view of [`Self::send_side`]: the detector's own capacity
    /// ceiling plus its congestion state, recorded when an input was handled.
    pub send_side_observed: Option<SendSideObservation>,
    /// Go `StreamAllocator.committedChannelCapacity`. Written only by
    /// `handleSignalCongestionStateChange` (a congested transition with no probe
    /// cluster active) and by a successful probe cluster finalization. Go never
    /// initializes the field, so a cold transport allocates against 0 bps.
    pub committed_channel_capacity_bps: i64,
    /// Go `StreamAllocator.state`, written only by `adjustState`: `true` is
    /// Deficient (some managed track is below its desired layer), `false` Stable.
    pub allocator_deficient: bool,
    /// `stream_allocator.min_channel_capacity`, Go's `Config.MinChannelCapacity`:
    /// floors `getAvailableChannelCapacity` and nothing else (never the probe
    /// goal, which uses the raw committed capacity).
    pub min_channel_capacity_bps: i64,
    /// `Prober.run`'s ticker re-arm: when the bucket clock next wants to run.
    pub prober_deadline: Option<Instant>,
    /// str0m yielded a burst before emitting its remaining packets.
    burst_pending: bool,
    /// Stop a stranded cluster if no eligible video sender becomes available.
    pub native_probe_expiry: Option<Instant>,
    /// Currently authorized bucket, cancelled when the cluster ends.
    pub native_padding_id: Option<u64>,
    pub allocator_ping_at: Option<Instant>,
    /// Lock state used when ranking deficient tracks for padding probes.
    pub probe_locks: Vec<(usize, bool)>,
    /// Native-mode probe outcome telemetry: what this transport's own probe
    /// lifecycle started and how each cluster ended. In native mode this, not
    /// [`Self::probes`], is the source of the engine's probe counters.
    pub native_probes: NativeProbeCounters,
    /// Go `StreamAllocator.lastRTTTime`: the periodic pass pulls the ICE RTT at
    /// most every `cRTTPullInterval` (30 s) and hands it to the estimator.
    pub(crate) last_rtt_pull: Instant,
    pub layer_bitrates: crate::allocator::LayerBitrateCache,
    pub allocated_bps: u64,
    pub allocation_overshoot_bps: u64,
    pub paused_video_tracks: usize,
    /// A TWCC (send-side) estimate was seen; REMB estimates are then ignored.
    pub twcc_estimates: bool,
    pub bw_override_bps: u64,
    pub rtt: Option<Duration>,
}

/// Diagnostic snapshot of the application-owned send-side estimator. Read-only:
/// the allocation authority is the committed channel capacity, which a
/// congestion transition writes through `handleSignalCongestionStateChange`;
/// no consumer of this view may turn it into an allocation decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SendSideObservation {
    /// The detector's own estimated available channel capacity in bits/s.
    pub estimate_bps: i64,
    /// The detector's own congestion state as last observed.
    pub congestion: crate::send_side_bwe::CongestionState,
    /// Wall clock of the observation that produced this view.
    pub at: Instant,
}

/// Native-mode probe outcome accounting, tallied by the forwarding pass from the
/// allocator ping and the prober's own actions.
///
/// Upstream keeps no counters: `handleSignalPeriodicPing` logs
/// `stream allocator: probe result` with the signal, and the regulator reschedules
/// from it. The tally is this port's telemetry, but it is derived from the same
/// Go-parity facts — a cluster the prober started, and the signal its
/// finalization produced — so a probe that never started, or one retired before
/// it could be finalized, is booked as neither a confirmation nor a failure
/// instead of borrowing the vendor validation slot's verdict.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct NativeProbeCounters {
    /// `ProbeClusterStarting`: clusters the prober actually opened.
    pub started: u64,
    /// Finalized `ProbeSignal::NotCongesting`: capacity confirmed.
    pub confirmed: u64,
    /// Finalized `ProbeSignal::Congesting`: the probe made the channel worse.
    pub congested: u64,
    /// Finalized `ProbeSignal::Inconclusive`: too little was measured to decide.
    pub inconclusive: u64,
    /// Cluster starts whose probe window the transport could not open, so the
    /// cluster was retired immediately instead of staying active without traffic.
    pub refused_start: u64,
}

impl Transport {
    pub(crate) fn reset_candidate_budget(&mut self) {
        self.trickled_candidates = 0;
        self.trickle_epoch = self.trickle_epoch.wrapping_add(1);
    }

    pub(crate) fn estimator_congested(&self) -> bool {
        match &self.remote_feedback {
            Some(remote) => remote.is_congested(),
            None => {
                self.has_bwe
                    && self.send_side.as_ref().is_some_and(|send_side| {
                        send_side.congestion_state()
                            == crate::send_side_bwe::CongestionState::Congested
                    })
            }
        }
    }

    // StreamAllocator.allocateTrack requires both a stable allocator and
    // a non-congested estimator before it can grant optimal layers freely.
    pub(crate) fn needs_cooperative_allocation(&self) -> bool {
        self.has_bwe && (self.allocator_deficient || self.estimator_congested())
    }

    /// Match this MID's negotiated codecs, including RED which str0m folds
    /// into the payload it protects. A session-wide RED mapping is insufficient.
    pub(crate) fn any_negotiated_codec(&self, mid: Mid, matches: impl Fn(&str) -> bool) -> bool {
        self.find_negotiated_codec(mid, matches).is_some()
    }

    pub(crate) fn find_negotiated_codec(
        &self,
        mid: Mid,
        matches: impl Fn(&str) -> bool,
    ) -> Option<&'static str> {
        let media = self.rtc.media(mid).filter(|m| !m.disabled())?;
        for param in self.rtc.codec_config().params() {
            if !media.remote_pts().contains(&param.pt()) {
                continue;
            }
            let mime = crate::codecs::mime_of(param.spec().codec);
            if matches(mime) {
                return Some(mime);
            }
            if let Some(red) = param.red()
                && self.remote_red_pts.get(&mid).is_some_and(|pts| pts.contains(&*red))
                && matches("audio/red")
            {
                return Some("audio/red");
            }
        }
        None
    }

    pub(crate) fn new(
        spec: TransportSpec,
        mut rtc: Rtc,
        ufrag: String,
        has_bwe: bool,
        min_channel_capacity_bps: i64,
        now: Instant,
    ) -> Self {
        rtc.set_receiver_report_rtt_enabled(true);
        rtc.set_require_fir_media_ssrc(true);
        rtc.set_pion_nack_framing(true);
        rtc.set_downtrack_dlrr(true);
        // Match ParticipantImpl.subscriberRTCPWorker even on bidirectional transports.
        rtc.set_sender_report_interval(Duration::from_secs(3));
        rtc.set_require_primary_for_sender_reports(true);
        rtc.set_downtrack_report_counts(true);
        rtc.enable_publisher_nack_timing();
        Self {
            spec,
            recovery_epoch: 0,
            recovery_pending: None,
            owned_out: None,
            one_shot_offer: None,
            one_shot_answer_waiting: None,
            refresh_one_shot_host: false,
            defer_one_shot_answer: false,
            rtc,
            ufrag,
            candidates: Vec::new(),
            next_timeout: now,
            rtc_clock: now,
            has_bwe,
            remote_feedback: None,
            local_description_sent: false,
            local_host_gathering_complete: false,
            last_local_offer_sdp: None,
            candidate_cursor: 0,
            gather_srflx: false,
            srflx_pending: false,
            last_local_first_mid: None,
            remote_description_applied: false,
            remote_red_pts: Default::default(),
            fec_pairs: Default::default(),
            fec_flows: Default::default(),
            fec_stats: Default::default(),
            fec_send_stats: Default::default(),
            #[cfg(test)]
            fec_pacer_time_ns: None,
            fec_send_offers: Default::default(),
            fec_send_answered: Default::default(),
            fec_send: Default::default(),
            fec_send_states: Default::default(),
            fec_alloc_due: HashSet::new(),
            queued_remote_candidates: Vec::new(),
            queued_candidate_error: false,
            remote_trickle_ufrags: Vec::new(),
            trickled_candidates: 0,
            trickle_epoch: 0,
            connected: false,
            established_reported: false,
            peer_connections: None,
            connection_started: false,
            pc_start_pending: false,
            ice_first_connected_at: None,
            selected_ice_last_receive: None,
            ice_started_at: None,
            tcp_ice_deadline: None,
            post_ice_deadline: None,
            remote_closed_at: None,
            ice_checking_since: None,
            ice_next_check_at: None,
            signaling_rtt_ms: 0,
            last_ice_path: None,
            first_remote_offer_has_data: None,
            opened_data_kinds: [false; 2],
            fully_established_reported: false,
            fully_established_connected: false,
            data_connection_seen: false,
            reset_established_on_ice_restart: false,
            remote_offer_ice: None,
            disconnected_since: None,
            failed: false,
            neg: NegState::Idle,
            pending_offer: None,
            offer_seq: 0,
            answer_deadline: None,
            negotiation_failed: false,
            debounce_at: None,
            last_negotiation: None,
            ice_restart_pending: false,
            ice_restart_requested: false,
            pending_restart_ufrag: None,
            pending_adds: Vec::new(),
            pending_stops: Vec::new(),
            cached_senders: HashMap::new(),
            offered: Vec::new(),
            channels_created: false,
            channels: Vec::new(),
            local_channel_ids: Vec::new(),
            remote_channel_ids: HashSet::new(),
            data_track_writer: None,
            closed_data_kinds: [false; 2],
            ordinary_data_writers: HashMap::new(),
            remote_mids: HashSet::new(),
            remote_info: HashMap::new(),
            publisher_codec_preferences: HashMap::new(),
            publisher_bitrate_hints: HashMap::new(),
            publication_rtp: HashMap::new(),
            expected: Vec::new(),
            released_track_cids: HashSet::new(),
            idle_directions: HashMap::new(),
            send_sections: Vec::new(),
            assigned: Vec::new(),
            used_mids: HashSet::new(),
            retired: HashSet::new(),
            pending_single: VecDeque::new(),
            requested: (0, 0),
            requirement_dirty: false,
            requirement_force: false,
            // `estimate_bps` is a diagnostic of the vendor estimate only. The
            // allocation authority in native mode is the committed channel
            // capacity (`streamallocator.go:234`: no initializer, so a cold
            // transport allocates against 0 bps), and in the receiver-estimate
            // modes it is the feedback owner's own capacity — neither reads this.
            estimate_bps: has_bwe.then_some(crate::allocator::INITIAL_CAPACITY_BPS),
            probes: crate::probe_controller::ProbeController::new(now),
            send_side: None,
            send_side_observed: None,
            committed_channel_capacity_bps: 0,
            allocator_deficient: false,
            min_channel_capacity_bps,
            prober_deadline: None,
            burst_pending: false,
            native_padding_id: None,
            native_probe_expiry: None,
            allocator_ping_at: None,
            probe_locks: Vec::new(),
            native_probes: NativeProbeCounters::default(),
            last_rtt_pull: now.checked_sub(Duration::from_secs(30)).unwrap_or(now),
            layer_bitrates: Default::default(),
            allocated_bps: 0,
            allocation_overshoot_bps: 0,
            paused_video_tracks: 0,
            twcc_estimates: false,
            bw_override_bps: 0,
            rtt: None,
        }
    }

    pub(crate) fn apply_trickle(&mut self, mut candidate: Candidate) {
        if let Some(ufrag) = candidate.ufrag() {
            if !self.remote_trickle_ufrags.iter().any(|current| current == ufrag) {
                return;
            }
            // The native agent only knows the selected BUNDLE credentials.
            candidate.clear_ufrag();
        }
        self.rtc.add_remote_candidate(candidate);
    }

    pub(crate) fn id(&self) -> TransportId {
        self.spec.id
    }

    pub(crate) fn role(&self) -> PcRole {
        self.spec.role
    }

    /// StreamAllocator polls PCTransport.GetRTT after probing, even if the
    /// selected pair has no sample. Peer reports use a separate RTT clock.
    pub(crate) fn poll_allocator_rtt(&mut self, now: Instant) {
        if now.saturating_duration_since(self.last_rtt_pull) <= Duration::from_secs(30) {
            return;
        }
        self.last_rtt_pull = now;
        let Some(rtt) = self.rtc.selected_ice_rtt() else {
            return;
        };
        if let Some(remote) = &mut self.remote_feedback {
            remote.update_ice_rtt(rtt);
        } else if let Some(send_side) = &mut self.send_side {
            send_side.update_rtt(rtt.as_secs_f64());
        }
    }

    /// Carries down tracks (dual subscriber or single PC).
    pub(crate) fn sends_media(&self) -> bool {
        matches!(self.spec.role, PcRole::Subscriber | PcRole::Single)
    }

    /// Go Participant.onTrackSubscribed connects one-shot senders but never
    /// registers their tracks with the stream allocator. Keep RTCP and BWE
    /// on the sending PC independent of subscription allocation.
    pub(crate) fn allocates_subscriptions(&self) -> bool {
        self.sends_media() && !self.spec.one_shot
    }

    /// Receives published media (dual publisher or single PC).
    pub(crate) fn receives_media(&self) -> bool {
        matches!(self.spec.role, PcRole::Publisher | PcRole::Single)
    }

    pub(crate) fn usable(&self) -> bool {
        !self.failed && self.rtc.is_alive()
    }

    pub(crate) fn probe_output_deadline(&self) -> Option<Instant> {
        // Go sends a bucket synchronously. After str0m's 16-packet yield,
        // service this sender's RTC timer before the next prober tick.
        let poll = self.remote_feedback.as_ref().and_then(|f| f.deadline());
        if self.burst_pending {
            Some(poll.map_or(self.next_timeout, |at| at.min(self.next_timeout)))
        } else {
            poll
        }
    }

    /// Current ICE path state for discovery; `connected` alone is latched after
    /// the first handshake and remains true through a recoverable disconnect.
    pub(crate) fn probe_path_connected(&self) -> bool {
        self.connected && self.disconnected_since.is_none()
    }

    /// The m-line exists and currently sends (writing to a non-sending media would
    /// make str0m fail the next packetize step).
    pub(crate) fn can_send(&self, mid: Mid) -> bool {
        self.rtc
            .media(mid)
            .is_some_and(|m| m.direction().is_sending() && !m.disabled())
    }

    /// What Go reads as the identity of a published audio m-line:
    /// `rtpReceiver.GetParameters().Codecs[0]` (`participant.go:2405-2415`, `fromSdp = true`), which
    /// answers from the transceiver's own codec order (`webrtc-pion rtpreceiver.go:126`,
    /// `rtptransceiver.go:74-98`) and is handed to `sfu.NewTrackRemoteFromSdp` (`participant.go:2425`)
    /// whose `Codec()` returns that codec instead of the one the packet carried
    /// (`pkg/sfu/track_remote.go:46-48`). So the promotion `configureReceiverCodecs` writes with
    /// `SetCodecPreferences` (`transport.go:3377`) is the only thing that moves an audio identity, and
    /// an arriving payload type never does. `None` for a video or unknown m-line, whose published
    /// identity Go does read from the packet it fired the track on.
    pub(crate) fn audio_receiver_codec(&self, mid: Mid) -> Option<&'static str> {
        let media = self.rtc.media(mid)?;
        if !matches!(media.kind(), MediaKind::Audio) {
            return None;
        }
        Some(self.remote_info
            .get(&mid)
            .and_then(|info| info.preferred_mime)
            .unwrap_or_else(|| crate::signaling::mime_of_media(&self.rtc, media)))
    }

    /// Effective egress allocation capacity, including an explicit override.
    pub(crate) fn capacity(&self) -> Option<u64> {
        if self.remote_feedback.is_some() && !self.has_bwe {
            return (self.bw_override_bps > 0).then_some(self.bw_override_bps);
        }
        if self.has_bwe && self.bw_override_bps > 0 {
            // Go replaces, it does not take a minimum with the committed capacity.
            return Some(self.bw_override_bps);
        }
        let estimate = self.recovery_capacity();
        match (estimate, self.bw_override_bps) {
            (Some(e), 0) => Some(e),
            (Some(e), o) => Some(e.min(o)),
            (None, 0) => None,
            (None, o) => Some(o),
        }
    }

    /// Go maybeBoostDeficientTracks reads getAvailableHeadroom(false).
    /// An override blocks new probes but cannot price a finishing cluster.
    pub(crate) fn recovery_capacity(&self) -> Option<u64> {
        if self.has_bwe {
            if let Some(remote) = &self.remote_feedback {
                Some(remote.capacity())
            } else {
                // Native send-side mode (no receiver-estimate Feedback owner):
                // Go `getAvailableChannelCapacity`, the channel capacity the
                // stream allocator committed from send-side observations floored
                // by `min_channel_capacity`. A cold transport has committed
                // nothing, so Go's allocation pass starts at 0 bps.
                Some(
                    self.committed_channel_capacity_bps
                        .max(self.min_channel_capacity_bps)
                        .max(0) as u64,
                )
            }
        } else {
            self.estimate_bps
        }
    }

    /// Which probe outcome counters this transport reports, by feedback mode.
    ///
    /// Native send-side mode reports the clusters the prober started and how the
    /// padding window that was opened for them resolved. Receiver-estimate and
    /// interceptor modes are owned by `Feedback`, whose policy ledger is the
    /// authority there because that controller is the component that requests the
    /// validation; the vendor prober stays idle in those modes.
    pub(crate) fn probe_counters(&self) -> (u64, u64, u64) {
        if let Some(remote) = &self.remote_feedback {
            let c = remote.counters;
            (c.attempts, c.successes, c.failures)
        } else if self.send_side.is_some() {
            let n = self.native_probes;
            (n.started, n.confirmed, n.congested + n.inconclusive)
        } else {
            (
                self.probes.counters.attempts,
                self.probes.counters.successes,
                self.probes.counters.failures,
            )
        }
    }

    /// Congestion observations this transport's allocation authority recorded.
    pub(crate) fn congestion_counter(&self) -> u64 {
        if let Some(remote) = &self.remote_feedback {
            remote.counters.congestion_events
        } else {
            self.probes.counters.congestion_events
        }
    }

    pub(crate) fn data_kind_index(kind: DataKind) -> usize {
        match kind {
            DataKind::Reliable => 0,
            DataKind::Lossy | DataKind::Unrecognized(_) => 1,
        }
    }

    pub(crate) fn fully_established(&self) -> bool {
        self.fully_established_connected
            && (self.spec.one_shot
                || self.first_remote_offer_has_data == Some(false)
                || self.opened_data_kinds == [true, true])
    }

    pub(crate) fn record_stage(&self, stage: crate::engine::ConnectionStage) {
        if let Some(counters) = &self.peer_connections {
            counters.record(self.spec.role, stage);
        }
    }

    pub(crate) fn record_connection_start(&mut self) {
        if !std::mem::replace(&mut self.connection_started, true) {
            self.record_stage(crate::engine::ConnectionStage::Started);
        }
    }

    /// Go PCTransport.setICEConnectedAt bounds DTLS and data channel setup.
    /// Derive from the first ICE pair so path changes never extend the timer.
    pub(crate) fn record_ice_connected(&mut self, connected: Instant) {
        if self.ice_first_connected_at.is_some() {
            return;
        }
        self.record_stage(crate::engine::ConnectionStage::IceConnected);
        self.ice_first_connected_at = Some(connected);
        self.tcp_ice_deadline = None;
        let max_wait = Duration::from_secs(20);
        // A missing checking event corresponds to Go's zero start time.
        let wait = self.ice_started_at.map_or(max_wait, |start| {
            connected
                .saturating_duration_since(start)
                .saturating_mul(3)
                .clamp(Duration::from_secs(10), max_wait)
        });
        self.post_ice_deadline = Some(connected + wait);
    }

    /// Source First is never cleared by resetShortConn; only Last is reset.
    pub(crate) fn record_data_connection_proof(&mut self) -> bool {
        self.fully_established_connected = true;
        let first = !std::mem::replace(&mut self.data_connection_seen, true);
        if first {
            self.record_stage(crate::engine::ConnectionStage::Connected);
        }
        first
    }
    pub(crate) fn consume_short_connection_reset(&mut self) -> bool {
        if !std::mem::take(&mut self.reset_established_on_ice_restart) {
            return false;
        }
        self.fully_established_connected = false;
        self.ice_first_connected_at = None;
        self.ice_started_at = None;
        self.tcp_ice_deadline = None;
        self.post_ice_deadline = None;
        true
    }

    pub(crate) fn has_closed_data_writer(&self, kind: DataKind) -> bool {
        self.closed_data_kinds[Self::data_kind_index(kind)]
    }

    /// Use the negotiated channel with the requested reliability semantics.
    /// A missing reliable channel must never downgrade delivery to lossy.
    pub(crate) fn channel_for(&self, kind: DataKind) -> Option<(ChannelId, DataKind)> {
        if self.spec.one_shot {
            // Both delivery classes use the first unlabeled writer in open order.
            return self.channels.iter()
                .find(|c| c.kind.is_none() && c.label != LABEL_DATA_TRACK)
                .map(|c| (c.id, DataKind::Reliable));
        }
        let kind = kind.delivery_class();
        self.channels
            .iter()
            .find(|c| c.kind == Some(kind))
            .map(|c| (c.id, kind))
    }

    /// Run every FlexFEC input str0m collected from the last datagram through the decoder of its
    /// protected stream and hand each reconstructed packet back to str0m for normal delivery.
    ///
    /// This is the order Go uses (`buffer_base.go:826-834`, `:1186-1216`): the arrival is already
    /// in the bucket and counted, the decoder then runs against it, and a recovery is ingested as
    /// a received media packet before RTCP is generated — which is what stops a NACK for the
    /// sequence number that was just recovered. Draining right after `Input::Receive` and before
    /// the output poll keeps that ordering.
    pub(crate) fn drain_fec(&mut self, now: Instant) {
        let inputs = self.rtc.take_fec_inputs_with_capacity();
        if inputs.is_empty() {
            return;
        }
        for (input, capacity) in &inputs {
            let media = *input.ssrc();
            let Some(flow) = self.fec_flows.get_mut(&media) else {
                continue;
            };
            if let Some(capacity) = capacity {
                flow.set_media_capacity(*capacity);
            }
            let recovered = flow.ingest(input, &mut self.fec_stats);
            for wire in recovered {
                // Each recovered packet is a separate insertion, which can
                // itself trigger growth before the next reconstruction.
                if let Some(rx) = self.rtc.direct_api().stream_rx(&input.ssrc()) {
                    flow.set_media_capacity(rx.video_source_capacity());
                }
                if self.rtc.inject_fec_recovered(now, &wire) {
                    // Injection can detect a restart on this stream. Apply its
                    // reset before caching the first packet of the new source.
                    for reset in self.rtc.take_fec_inputs() {
                        debug_assert!(matches!(reset, str0m::FecInput::Reset { .. }));
                        debug_assert_eq!(*reset.ssrc(), media);
                        flow.ingest(&reset, &mut self.fec_stats);
                    }
                    flow.retain_recovered(wire);
                } else {
                    tracing::debug!(
                        transport = %self.spec.id,
                        media,
                        seq = u16::from_be_bytes([wire[2], wire[3]]),
                        "flexfec recovery not accepted by the receive pipeline"
                    );
                }
            }
        }
    }

    /// Protect the primary media str0m wrote since the last call and queue the repairs it produced.
    /// Returns whether anything joined the queue.
    ///
    /// Go protects inside the pacer write (`pkg/sfu/pacer/base.go:84-136`), so a repair immediately
    /// follows the media of its group; the drive calls this after each transmit and the next poll
    /// writes the repairs before anything else is due.
    /// The engine-facing view of this transport's FlexFEC legs: the receive totals the decoder
    /// reported and the repairs the send flows handed to the pacer.
    pub(crate) fn fec_counters(&self) -> crate::engine::FecCounters {
        crate::engine::FecCounters {
            packets_received: self.fec_stats.fec_packets_received,
            packets_recovered: self.fec_stats.packets_recovered,
            packets_discarded: self.fec_stats.fec_packets_discarded,
            bytes_received: self.fec_stats.fec_bytes_received,
            packets_sent: self.fec_send_stats.packets_sent,
            bytes_sent: self.fec_send_stats.bytes_sent,
        }
    }

    pub(crate) fn drain_fec_send(&mut self) -> bool {
        if self.fec_send.is_empty() || !self.rtc.is_alive() {
            return false;
        }
        let samples = self.rtc.take_fec_send_samples();
        if samples.is_empty() {
            return false;
        }
        let mut repairs = Vec::new();
        // Match the pacer's per-packet RecordSent boundary and keep repairs in
        // media order even when samples from multiple senders are interleaved.
        for sample in &samples {
            let Some(flow) = self.fec_send.get_mut(&sample.ssrc) else {
                continue;
            };
            let sent_at = crate::flexfec_tx::now_ns();
            #[cfg(test)]
            let sent_at = self.fec_pacer_time_ns.unwrap_or(sent_at);
            repairs.extend(flow.encode(std::slice::from_ref(sample), sent_at));
        }
        if repairs.is_empty() {
            return false;
        }
        self.rtc.push_fec_repairs(repairs);
        true
    }

    /// Attribute repair overhead to the spatial layer actually forwarded.
    pub(crate) fn note_fec_layer(&mut self, mid: Mid, spatial: i32) {
        if self.fec_send.is_empty() {
            return;
        }
        let Some(media) = self.fec_media(mid) else {
            return;
        };
        if let Some(flow) = self.fec_send.get_mut(&media) {
            flow.set_measurement_layer(spatial);
            if flow.take_alloc_due() {
                self.fec_alloc_due.insert(media);
            }
        }
    }

    /// Bind a subscriber's send-side FlexFEC flow for one m-line, i.e. Go's `bindFEC`
    /// (`pkg/sfu/downtrack_fec.go:29-52`) plus the pacer's view of it. Nothing happens unless the
    /// offer declared a repair stream, the peer answered with the flexfec-03 codec, and the live
    /// sender still has the SSRC the offer named; that mirrors pion refusing a pair whose FEC SSRC
    /// is zero (`pkg/sfu/downtrack.go:872-874`).
    ///
    /// Returns the media SSRC that is now protected, so the caller can book the overhead.
    pub(crate) fn bind_fec_send(
        &mut self,
        mid: Mid,
        mode: rtc_core::config::FeedbackMode,
        protection: crate::flexfec_tx::Protection,
        measurement_layer: i32,
    ) -> Option<u32> {
        let Some(&decl) = self.fec_send_offers.get(&mid) else {
            // Go updates DownTrack.fecLoss on the primary SSRC even before
            // a later offer first negotiates a repair codec.
            let saved = self.take_paused_fec(mid);
            self.watch_unprotected_video(mid, saved);
            return None;
        };
        // A failed rebind must retire the old encoder and its queued samples.
        // Keep the sequence state in case the same repair SSRC returns.
        if self.fec_send_answered.get(&mid) != Some(&decl.pt) {
            self.close_fec_send(mid);
            return None;
        }
        let sender = self
            .rtc
            .direct_api()
            .stream_tx_by_mid(mid, None)
            .map(|s| *s.ssrc());
        let media = decl.media;
        if sender != Some(media) {
            tracing::debug!(transport = %self.spec.id, %mid, ?sender, offered = media, "flexfec sender unavailable or moved");
            self.close_fec_send(mid);
            return None;
        }
        // Go freezes the ids off the sender's negotiated header extensions (`pkg/sfu/downtrack.go:876-930`):
        // `absSendTimeExtID` and `transportWideExtID` under their own bandwidth-estimation gates, plus the
        // negotiated transport-cc id recorded whether or not anything writes it.
        let exts = self
            .rtc
            .media(mid)
            .map(|m| m.send_extmap().clone())
            .unwrap_or_else(str0m::rtp::ExtensionMap::empty);
        // Preserve eligible ids even if this stream is currently unmanaged.
        // The encoder checks which fields were stamped on each media packet.
        let negotiated_twcc = exts
            .id_of(str0m::rtp::Extension::TransportSequenceNumber)
            .unwrap_or(0);
        let cfg = crate::fec_send_flow::FecSendCfg {
            media,
            repair: decl.repair,
            payload_type: decl.pt,
            abs_send_time_ext_id: 0,
            twcc_ext_id: 0,
            fec_twcc_ext_id: 0,
        }.with_timing(
            mode,
            exts.id_of(str0m::rtp::Extension::AbsoluteSendTime).unwrap_or(0),
            negotiated_twcc,
        );
        // The repair SSRC and PT can stay fixed while renegotiation changes
        // which extension bytes the encoder must zero before computing parity.
        // Preserve in-flight protection groups only for an identical mapping.
        // A removed sender loses its repair pair even if the next sender
        // reuses its SSRC. Never carry a partial group across that boundary.
        let paired = self.rtc.fec_send_pair(media.into()).is_some();
        if let Some(flow) = self.fec_send.get_mut(&media)
            && flow.cfg() == &cfg
            && (!flow.enabled() || paired)
        {
            self.rtc.watch_fec_reports(media.into(), true);
            // Reuse the sequence space, but reconcile settings that may have
            // changed while the sender was absent.
            let changed = flow.set_protection(protection);
            flow.set_measurement_layer(measurement_layer);
            if flow.take_alloc_due() || changed {
                self.fec_alloc_due.insert(media);
            }
            self.sync_fec_send_pair(media);
            return Some(media);
        }
        // Go: `bindFEC` closes whatever the previous binding left first, so its sequence state is
        // saved before the new encoder seeds from it (`pkg/sfu/downtrack_fec.go:31`).
        self.close_fec_send(mid);
        // Go's `bindFEC` replaces the encoder but not `d.fecLoss`, so the aggregation window
        // continues where the previous binding left it (`pkg/sfu/downtrack.go:297`).
        let PausedFecSend { seed, loss, .. } = self.take_paused_fec(mid);
        let flow = crate::fec_send_flow::FecSendFlow::new(
            cfg,
            seed,
            loss,
            protection,
            measurement_layer,
            crate::flexfec_tx::now_ns(),
        );
        // Go feeds the aggregator from every reception report of the media SSRC whether or not
        // protection is currently on (`pkg/sfu/downtrack.go:2203`, `flexfec/encoder.go:78-81`), so
        // an idle flow still has to receive counters, not just a declared one.
        self.rtc.watch_fec_reports(media.into(), true);
        self.fec_send.insert(media, flow);
        self.sync_fec_send_pair(media);
        Some(media)
    }

    /// Keep str0m's declared pair in step with the flow that consumes it: while protection is off,
    /// Go's `getActiveFECEncoder` returns nil, so the media never reaches an encoder at all
    /// (`pkg/sfu/downtrack.go:1139`). Undeclaring drops the queued samples of a stream that just
    /// stopped being protected.
    pub(crate) fn sync_fec_send_pair(&mut self, media: u32) {
        let Some(flow) = self.fec_send.get(&media) else {
            self.rtc.clear_fec_send_pair(media.into());
            return;
        };
        if !flow.enabled() {
            if self.rtc.fec_send_pair(media.into()).is_some() {
                self.rtc.clear_fec_send_pair(media.into());
            }
            return;
        }
        let cfg = *flow.cfg();
        if self.rtc.fec_send_pair(media.into())
            == Some(str0m::FecSendPair {
                media: cfg.media.into(),
                repair: cfg.repair.into(),
                payload_type: cfg.payload_type.into(),
                twcc_ext_id: cfg.twcc_ext_id,
            })
        {
            return;
        }
        self.rtc.set_fec_send_pair(
            cfg.media.into(),
            cfg.repair.into(),
            cfg.payload_type.into(),
            cfg.twcc_ext_id,
        );
    }

    /// Go seeds the next DownTrack with the encoder sequence, but creates
    /// a fresh loss window. Stop watching reports while the sender is idle.
    pub(crate) fn suspend_fec_send(&mut self, mid: Mid) {
        self.close_fec_send(mid);
        let saved = self.take_paused_fec(mid);
        if saved.seed.is_some() {
            self.fec_send_states.insert(mid, PausedFecSend {
                seed: saved.seed,
                ..Default::default()
            });
        }
    }

    /// A detached sender cannot resume, including when its last answer declined FEC.
    pub(crate) fn retire_fec_send(&mut self, mid: Mid) {
        self.close_fec_send(mid);
        self.take_paused_fec(mid);
        self.fec_send_offers.remove(&mid);
        self.fec_send_answered.remove(&mid);
    }

    fn take_paused_fec(&mut self, mid: Mid) -> PausedFecSend {
        let saved = self.fec_send_states.remove(&mid).unwrap_or_default();
        if let Some(media) = saved.watched_media {
            self.rtc.watch_fec_reports(media.into(), false);
        }
        saved
    }

    /// Close the encoder but keep Go's DownTrack.fecLoss on the primary sender.
    /// A declined codec stops repairs, not reception reports for the video.
    pub(crate) fn close_fec_send(&mut self, mid: Mid) {
        // A cached sender already closed its encoder on suspend. An SDP
        // downgrade during that gap must not restart the old report watcher.
        // Go seeds only the repair sequence into the next DownTrack.
        if self.cached_senders.values().any(|sender| sender.mid == mid) {
            return;
        }
        let Some(media) = self.fec_send_offers.get(&mid).map(|decl| decl.media) else {
            return;
        };
        let mut saved = self.take_paused_fec(mid);
        if let Some(mut flow) = self.fec_send.remove(&media) {
            self.fec_alloc_due.remove(&media);
            saved.seed = Some(flow.close());
            saved.loss = flow.loss();
            self.rtc.clear_fec_send_pair(media.into());
        }
        self.rtc.watch_fec_reports(media.into(), false);
        self.watch_unprotected_video(mid, saved);
    }

    fn watch_unprotected_video(&mut self, mid: Mid, mut saved: PausedFecSend) {
        let declared = self.fec_send_offers.get(&mid).map(|decl| decl.media);
        // Do not adopt a replacement SSRC under an obsolete declaration.
        saved.watched_media = self.rtc.direct_api().stream_tx_by_mid(mid, None)
            .map(|stream| *stream.ssrc())
            .filter(|media| declared.is_none_or(|expected| expected == *media));
        if let Some(media) = saved.watched_media {
            self.rtc.watch_fec_reports(media.into(), true);
        }
        self.fec_send_states.insert(mid, saved);
    }

    /// A MID can temporarily lose or replace its sender during renegotiation.
    /// Only the negotiated sender may update this flow or reserve its overhead.
    fn fec_media(&mut self, mid: Mid) -> Option<u32> {
        let decl = self.fec_send_offers.get(&mid)?;
        if self.fec_send_answered.get(&mid) != Some(&decl.pt) {
            return None;
        }
        let mut api = self.rtc.direct_api();
        let stream = api.stream_tx(&decl.media.into())?;
        (stream.mid() == mid && stream.rid().is_none()).then_some(decl.media)
    }

    /// Apply one subscriber's protection request to its own flow, returning whether it changed.
    /// Go re-runs allocation for the track whose protection moved
    /// (`pkg/sfu/downtrack_fec.go:216-240`), which the caller does through the allocator.
    pub(crate) fn set_fec_protection(
        &mut self,
        mid: Mid,
        protection: crate::flexfec_tx::Protection,
    ) -> bool {
        let Some(media) = self.fec_media(mid) else {
            return false;
        };
        let Some(flow) = self.fec_send.get_mut(&media) else {
            return false;
        };
        if !flow.set_protection(protection) {
            return false;
        }
        self.sync_fec_send_pair(media);
        true
    }

    /// Go: `getLayeredBitrateWithFEC` asks the live encoder for the repair percent of each spatial
    /// layer, which is the measured overhead on the forwarded one and the configured percent on the
    /// others (`pkg/sfu/downtrack_fec.go:162-180`). A track with no flow reserves nothing.
    pub(crate) fn fec_overhead_percents(&mut self, mid: Mid) -> [u32; 3] {
        let Some(media) = self.fec_media(mid) else {
            return [0; 3];
        };
        let Some(flow) = self.fec_send.get(&media) else {
            return [0; 3];
        };
        [
            flow.percent_for_layer(0),
            flow.percent_for_layer(1),
            flow.percent_for_layer(2),
        ]
    }

    /// Drain one str0m reception-report block per protected media SSRC into the adaptive loss
    /// history of its flow. Coalesce overhead changes with the next transport drive.
    ///
    /// Go feeds every block of a report matching the track SSRC into `d.fecLoss` and then recomputes
    /// adaptive protection with the current RTT and the forwarded layer's dimensions
    /// (`pkg/sfu/downtrack.go:2192-2205`); the overhead is what triggers the allocation pass
    /// (`downtrack_fec.go:112-118`).
    pub(crate) fn drain_fec_reports(&mut self, dims: impl FnMut(Mid) -> (u32, u32)) {
        if self.fec_send.is_empty() && self.fec_send_states.is_empty() {
            return;
        }
        let reports = self.rtc.take_receiver_report_counters();
        if !reports.is_empty() {
            self.apply_fec_reports(&reports, dims);
        }
    }

    pub(crate) fn apply_fec_reports(
        &mut self,
        reports: &[str0m::ReceiverReportCounters],
        mut dims: impl FnMut(Mid) -> (u32, u32),
    ) {
        for report in reports {
            let media = report.ssrc;
            if let Some(saved) = self.fec_send_states.get_mut(&report.mid) {
                if saved.watched_media == Some(*media)
                    && self.rtc.direct_api().stream_tx_by_mid(report.mid, None)
                        .is_some_and(|stream| stream.ssrc() == media)
                {
                    // Consume complete windows even without an encoder. Only
                    // the unfinished part carries over to a later binding.
                    saved.loss.update(report.extended_highest, report.cumulative_lost);
                }
                continue;
            }
            if self.fec_media(report.mid) != Some(*media) {
                continue;
            }
            let Some(flow) = self.fec_send.get_mut(&media) else {
                continue;
            };
            let (width, height) = dims(report.mid);
            flow.on_receiver_report(
                report.extended_highest,
                report.cumulative_lost,
                i64::from(report.rtt_ms) * 1_000_000,
                width,
                height,
                crate::flexfec_tx::now_ns(),
            );
            if flow.take_alloc_due() {
                self.fec_alloc_due.insert(*media);
            }
        }
    }

    /// Drain str0m output until it reports a future timeout: transmits go straight to
    /// the socket layer, events are queued for the engine (processed after the drain,
    /// so this `Rtc` is at rest before any cross-transport mutation). When str0m's
    /// next timeout is already due (queued frames to packetize, pacer), feed
    /// `Input::Timeout(now)` and drain again.
    pub(crate) fn drive(
        &mut self,
        now: Instant,
        dispatch_clock: Option<fn() -> Instant>,
        out: &dyn PacketOut,
        io: &mut IoCounters,
        sink: &mut VecDeque<(TransportId, Event)>,
    ) {
        // Go's prober ticks at execution time, even when processing queued input.
        // Advance str0m and the probe together so the burst is immediately eligible.
        let now = match (&self.remote_feedback, dispatch_clock) {
            (Some(feedback), Some(clock)) if feedback.deadline().is_some() => now.max(clock()),
            _ => now,
        };
        self.drain_output(now, out, io, sink);
        self.burst_pending = self.rtc.direct_api().padding_status().is_some_and(|p| {
            p.mode == str0m::PaddingMode::Burst && p.status == str0m::PaddingStatus::Active
        });
    }

    fn drain_output(
        &mut self,
        now: Instant,
        out: &dyn PacketOut,
        io: &mut IoCounters,
        sink: &mut VecDeque<(TransportId, Event)>,
    ) {
        let id = self.spec.id;
        // Media written by another transport's event (forwarding) is sent from
        // this poll. Without advancing the clock, str0m would stamp it with the
        // time of this Rtc's last own input; fixed Go stamps abs-send-time at the
        // actual write (pacer pass-through), and Chrome's delay-based estimate
        // reads the stale spread as overuse.
        // The first remote SDP may arrive in the same turn as creation.
        // Pion starts ICE on admission. Give str0m its first tick here so
        // Checking and the TCP fallback deadline do not wait for later I/O.
        let start_ice = self.pc_start_pending
            && now == self.rtc_clock
            && self.rtc.ice_connection_state() == str0m::IceConnectionState::New;
        if (now > self.rtc_clock || start_ice) && self.rtc.is_alive() {
            self.rtc_clock = now;
            if let Err(e) = self.rtc.handle_input(Input::Timeout(now)) {
                if recoverable(&e) {
                    tracing::debug!(transport = %id, error = %e, "rtc clock: frame dropped");
                } else {
                    tracing::warn!(transport = %id, error = %e, "rtc clock advance failed, disconnecting");
                    self.rtc.disconnect();
                }
            }
        }
        let connected = self.probe_path_connected();
        if let Some(remote) = &mut self.remote_feedback {
            remote.service(&mut self.rtc, connected, now);
        }
        let mut soft_errors = 0usize;
        for _ in 0..MAX_DRIVE_ROUNDS {
            let timeout = loop {
                let mut accepted = false;
                let output = self.rtc.poll_output_with_writer(|t| {
                    accepted = self.owned_out.as_deref().unwrap_or(out).try_send(
                        Proto::from_str0m(t.proto),
                        t.source,
                        t.destination,
                        &t.contents,
                    );
                    accepted
                });
                for batch in self.rtc.take_sent_fec_repairs(accepted) {
                    if let Some(flow) = self.fec_send.get_mut(&batch.media) {
                        flow.record_sent(
                            crate::flexfec_tx::now_ns(),
                            batch.packets,
                            batch.payload_bytes,
                            batch.rtp_bytes,
                            &mut self.fec_send_stats,
                        );
                        if flow.take_alloc_due() {
                            self.fec_alloc_due.insert(*batch.media);
                        }
                    }
                }
                match output {
                    Ok(Output::Transmit(t)) => {
                        // Go observes serialized RTP before WriteRTP returns.
                        // Queue rejection still suppresses repair generation below.
                        if let Some(remote) = &mut self.remote_feedback {
                            remote.on_transmit(&mut self.rtc, t.contents.len(), now);
                        }
                        if !accepted {
                            // Go skips FEC.Encode when WriteRTP fails. Never let a rejected
                            // primary sample leak into the following packet's repair group.
                            if !self.fec_send.is_empty() {
                                drop(self.rtc.take_fec_send_samples());
                            }
                            continue;
                        }
                        io.bytes_out += t.contents.len() as u64;
                        io.packets_out += 1;
                        // Go protects inside the pacer write, so a group's repairs leave right
                        // behind the media that completed them (`pkg/sfu/pacer/base.go:84-136`).
                        // The repair queue is drained by the next `poll_output` of this same loop.
                        self.drain_fec_send();
                    }
                    Ok(Output::Event(e)) => sink.push_back((id, e)),
                    Ok(Output::Timeout(t)) => break Some(t),
                    Err(e)
                        if recoverable(&e)
                            && soft_errors < MAX_SOFT_ERRORS
                            && self.rtc.is_alive() =>
                    {
                        soft_errors += 1;
                        tracing::debug!(transport = %id, error = %e, "rtc poll: frame dropped");
                    }
                    Err(e) => {
                        tracing::warn!(transport = %id, error = %e, "rtc poll failed, disconnecting");
                        self.rtc.disconnect();
                        break None;
                    }
                }
            };
            let Some(t) = timeout else {
                self.next_timeout = now + FAR;
                return;
            };
            if t <= now && self.rtc.is_alive() {
                self.rtc_clock = self.rtc_clock.max(now);
                if let Err(e) = self.rtc.handle_input(Input::Timeout(now)) {
                    if recoverable(&e) && soft_errors < MAX_SOFT_ERRORS {
                        soft_errors += 1;
                        tracing::debug!(transport = %id, error = %e, "rtc timeout: frame dropped");
                    } else {
                        tracing::warn!(transport = %id, error = %e, "rtc timeout handling failed, disconnecting");
                        self.rtc.disconnect();
                        self.next_timeout = now + FAR;
                        return;
                    }
                }
                continue;
            }
            self.next_timeout = if self.rtc.is_alive() {
                self.remote_feedback
                    .as_ref()
                    .and_then(|f| f.deadline())
                    .map_or(t, |at| at.min(t))
            } else {
                now + FAR
            };
            return;
        }
        // Still due: the runtime will call handle_timeout right away.
        self.next_timeout = now;
    }
}

#[test]
fn cached_repair_only_fills_matching_primary_and_sibling_once() {
    use str0m::media::Rid;
    let q = Rid::from("q");
    let f = Rid::from("f");
    let mut proof = PublicationRtp {
        cid: "cam".into(),
        ssrc: 7,
        mime: "video/VP8".into(),
        payload_type: 96,
        receiver: Some((q, 7, 0)),
        siblings: vec![(f, 9, 0)],
    };
    proof.remember_repair(f, 7, 99);
    proof.remember_repair(q, 9, 99);
    proof.remember_repair(q, 7, 8);
    proof.remember_repair(f, 9, 10);
    proof.remember_repair(f, 9, 11);
    assert_eq!(proof.receiver, Some((q, 7, 8)));
    assert_eq!(proof.siblings, [(f, 9, 10)]);
}
