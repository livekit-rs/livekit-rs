//! The media engine: owns every str0m `Rtc` of one room, dispatches commands, drives
//! the `Rtc`s and runs the engine timers. Signaling lives in `signaling.rs`, media
//! forwarding and the periodic algorithms in `forward.rs`.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Node counters survive room and transport removal. Rows follow SignalTarget.
#[derive(Default)]
pub struct PeerConnectionCounters([[AtomicU64; 4]; 2]);

pub(crate) enum ConnectionStage {
    Started,
    IceConnected,
    Connected,
    FullyEstablished,
}

impl PeerConnectionCounters {
    pub(crate) fn record(&self, role: PcRole, stage: ConnectionStage) {
        let row = usize::from(role == PcRole::Subscriber);
        self.0[row][stage as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub fn samples(&self) -> Vec<(&'static str, &'static str, u64)> {
        let mut samples = Vec::new();
        for (target, row) in ["PUBLISHER", "SUBSCRIBER"].into_iter().zip(&self.0) {
            let stages = ["started", "ice_connected", "connected", "fully_established"];
            for (state, counter) in stages.into_iter().zip(row) {
                let count = counter.load(Ordering::Relaxed);
                if count != 0 {
                    samples.push((target, state, count));
                }
            }
        }
        samples
    }
}
use std::time::{Duration, Instant};

use rtc_core::config::{AudioConfig, RtcConfig as CoreRtcConfig, VideoConfig};
use rtc_core::ids::{ParticipantSid, TrackSid, TransportId};
use rtc_core::media_api::{MediaCommand, MediaEvent, PcRole, PublishedTrackSpec, TransportSpec};
use rtc_core::model::CodecSpec;
use str0m::bwe::Bitrate;
use str0m::config::{CryptoProvider, DtlsCert};
use str0m::media::Mid;
use str0m::net::{Receive, TcpType};
use str0m::{Candidate, Event, IceConnectionState, IceCreds, Input, Rtc};

use crate::audio_level::AudioLevelParams;
use crate::codecs;
use crate::downtrack::DownTrack;
use crate::error::MediaError;
use crate::net::{Datagram, IceCredentials, LocalCandidate, PacketOut, Proto};
use crate::slab::Slab;
use crate::transport::{DISCONNECT_TIMEOUT, IoCounters, NegState, Transport, recoverable};
use crate::uptrack::UpTrack;

/// Allocation, bitrate windows and target refresh cadence.
pub(crate) const TICK_INTERVAL: Duration = Duration::from_secs(1);
/// Initial str0m BWE estimate on sending transports.
const INITIAL_BWE: Bitrate = Bitrate::bps(crate::allocator::INITIAL_CAPACITY_BPS);
/// Guard against runaway event/drive cycles within one engine call.
const MAX_EVENTS_PER_RUN: usize = 1_000_000;

/// Fixed Go forwards each audio packet on arrival (a late one out of order),
/// so an upstream gap never delays the audio that follows it. str0m's frame
/// buffer would hold audio after a gap for 15 packets or 1 s waiting for a
/// retransmission. Every Opus/G.711 packet is independently decodable; waiting
/// only matters for packets that are merely reordered. 40 ms keeps upstream
/// reordering (measured with 30 ms jitter: no loss, as in Go). A complete Opus
/// packet following a proven long source outage bypasses the repair wait.
/// Other gaps cost at most 40 ms instead of the 300 ms+ concealment seen before
/// (livekit-rs-docs/evidence/2026-11-07/spec0077-m06-media-packets).
pub(crate) const AUDIO_REORDER_WAIT: Duration = Duration::from_millis(40);

pub struct MediaEngineConfig {
    pub rtc: CoreRtcConfig,
    pub audio: AudioConfig,
    pub video: VideoConfig,
    pub enabled_codecs: Vec<CodecSpec>,
    /// `(min_ms, max_ms)` for the playout-delay extension on subscriber video.
    pub playout_delay: Option<(u32, u32)>,
    /// Appended to synthesized frames for encrypted down tracks (§11).
    pub sif_trailer: Vec<u8>,
}

/// Engine counters (cumulative).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EngineStats {
    pub transports: usize,
    pub uptracks: usize,
    pub downtracks: usize,
    /// Actual SubscriptionBound gauge; queued/unnegotiated downtracks do not
    /// count, while muted/paused bound subscriptions retain their lifecycle.
    pub subscribed_tracks: usize,
    /// Source media telemetry: logical authenticated RTP, not raw UDP.
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub packets_in: u64,
    pub packets_out: u64,
    pub retransmit_bytes_out: u64,
    pub retransmit_packets_out: u64,
    /// NACKed packets the sender budget refused, per media kind. Upstream
    /// `livekit_rtx_capped_total{kind}` (`pkg/sfu/downtrack.go:2602-2603`).
    pub rtx_capped_audio: u64,
    pub rtx_capped_video: u64,
    pub data_bytes_out: u64,
    pub data_packets_out: u64,
    /// Socket diagnostics include ICE/DTLS/SRTCP/malformed datagrams and must
    /// never be projected into source NodeStats media counters.
    pub raw_bytes_in: u64,
    pub raw_bytes_out: u64,
    pub raw_packets_in: u64,
    pub raw_packets_out: u64,
    /// Cumulative FlexFEC counters, including the transports that have closed.
    pub fec: FecCounters,
    /// NACKs the engine generated for streams it receives, i.e. sent to publishers.
    /// Upstream `livekit_nack_total{direction="incoming"}` (`telemetry/stats.go:67-70`,
    /// counted per sequence number at `buffer/buffer_base.go:1600-1607`).
    pub nacks_incoming: u64,
    /// NACKs the engine received from subscribers, i.e. requests for its egress.
    /// Upstream `livekit_nack_total{direction="outgoing"}`, per sequence number including
    /// repeats (`downtrack.go:2154-2160`, applied at `:2202`).
    pub nacks_outgoing: u64,
    /// PLIs the engine requested from publishers.
    pub plis: u64,
    pub estimated_capacity_bps: u64,
    pub allocated_bps: u64,
    pub allocation_overshoot_bps: u64,
    pub paused_video_tracks: usize,
    pub probe_attempts: u64,
    pub probe_successes: u64,
    pub probe_failures: u64,
    pub congestion_events: u64,
}

/// Cumulative FlexFEC activity of one engine, i.e. the six children upstream pre-creates for
/// `livekit_fec_total` and `livekit_fec_bytes` (`pkg/telemetry/prometheus/packets.go:103-120`).
/// The incoming leg is what a publisher's decoder saw, the outgoing leg what a subscriber's
/// encoder actually sent.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FecCounters {
    /// `{direction="incoming",type="received"}`: repair packets fed to a decoder.
    pub packets_received: u64,
    /// `{direction="incoming",type="recovered"}`: media packets a repair group reconstructed.
    pub packets_recovered: u64,
    /// `{direction="incoming",type="discarded"}`: repair packets the decoder could not use.
    pub packets_discarded: u64,
    /// `livekit_fec_bytes{direction="incoming",type="received"}`: their RTP payload bytes.
    pub bytes_received: u64,
    /// `{direction="outgoing",type="sent"}`: repair packets this node sent.
    pub packets_sent: u64,
    /// `livekit_fec_bytes{direction="outgoing",type="sent"}`: their RTP payload bytes.
    pub bytes_sent: u64,
}

impl FecCounters {
    /// Fold one room sample into a process-lifetime total: only what moved since that room's
    /// previous sample counts, so a room that closes cannot erase what it already reported.
    pub fn accumulate_delta(&mut self, room: &Self, previous: &mut Self) {
        let field = |total: &mut u64, now: u64, prev: &mut u64| {
            *total = total.saturating_add(now.saturating_sub(*prev));
            *prev = now;
        };
        field(
            &mut self.packets_received,
            room.packets_received,
            &mut previous.packets_received,
        );
        field(
            &mut self.packets_recovered,
            room.packets_recovered,
            &mut previous.packets_recovered,
        );
        field(
            &mut self.packets_discarded,
            room.packets_discarded,
            &mut previous.packets_discarded,
        );
        field(
            &mut self.bytes_received,
            room.bytes_received,
            &mut previous.bytes_received,
        );
        field(
            &mut self.packets_sent,
            room.packets_sent,
            &mut previous.packets_sent,
        );
        field(
            &mut self.bytes_sent,
            room.bytes_sent,
            &mut previous.bytes_sent,
        );
    }
}

impl std::ops::AddAssign for FecCounters {
    fn add_assign(&mut self, rhs: Self) {
        self.packets_received += rhs.packets_received;
        self.packets_recovered += rhs.packets_recovered;
        self.packets_discarded += rhs.packets_discarded;
        self.bytes_received += rhs.bytes_received;
        self.packets_sent += rhs.packets_sent;
        self.bytes_sent += rhs.bytes_sent;
    }
}

pub struct MediaEngine {
    pub(crate) cfg: MediaEngineConfig,
    pub(crate) allocator_estimate_clock: Option<fn() -> Instant>,
    pub(crate) audio_params: AudioLevelParams,
    crypto: Arc<CryptoProvider>,
    cert: DtlsCert,
    pub(crate) out: Box<dyn PacketOut>,

    pub(crate) transports: HashMap<TransportId, Transport>,
    pub(crate) participants: HashMap<ParticipantSid, Vec<TransportId>>,

    pub(crate) ups: Slab<UpTrack>,
    pub(crate) up_by_sid: HashMap<TrackSid, usize>,
    pub(crate) codec_receivers: HashMap<TrackSid, crate::codec_receivers::CodecReceivers>,
    pub(crate) room_participant_count: usize,
    pub(crate) receiver_traffic: crate::receiver_traffic::ReceiverTraffic,
    pub(crate) up_by_mid: HashMap<(TransportId, Mid), usize>,
    /// Latest known spec per track (ExpectTrack / UpdatePublishedTrack).
    pub(crate) published: HashMap<TrackSid, PublishedTrackSpec>,

    pub(crate) downs: Slab<DownTrack>,
    pub(crate) down_by_key: HashMap<(ParticipantSid, TrackSid), usize>,
    pub(crate) down_by_mid: HashMap<(TransportId, Mid), usize>,
    /// Audio dynacast enablement per logical track (Go MediaTrack's
    /// `dynacastManagerAudio`, one per published track, not per codec receiver).
    pub(crate) audio_dynacast: HashMap<TrackSid, crate::dynacast::DynacastAudio>,

    pub(crate) events: Vec<MediaEvent>,
    pub(crate) ufrag_changes: Vec<(TransportId, String)>,
    pub(crate) queue: VecDeque<(TransportId, Event)>,
    pub(crate) dirty: Vec<TransportId>,
    pub(crate) io: IoCounters,
    pub(crate) retired_media_traffic: str0m::MediaTraffic,
    pub(crate) peer_connections: Arc<PeerConnectionCounters>,
    pub(crate) retired_fec: FecCounters,
    pub(crate) accepted_data_out: (u64, u64),
    /// Children of Go's `livekit_track_subscribed_total` GaugeVec, latched when a downtrack
    /// first emits SubscriptionBound and never dropped (`prometheus/rooms.go:90-95,360-374`).
    pub(crate) subscribed_kinds: rtc_core::model::TrackKindTally,

    pub(crate) data_fanout: Vec<crate::data_fanout::Batch>,
    pub(crate) data_replays: std::collections::HashSet<(ParticipantSid, TransportId)>,
    pub(crate) data_clock: Instant,
    pub(crate) data_admissions: std::collections::HashMap<u64, bool>,
    pub(crate) next_data_admission: u64,
    pub(crate) next_data_write: u64,
    pub(crate) next_tick_at: Instant,
    pub(crate) next_level_at: Instant,
    pub(crate) next_quality_at: Instant,
}

impl MediaEngine {
    /// Install the manager's shared counters before adding any transports.
    pub fn set_peer_connection_counters(&mut self, counters: Arc<PeerConnectionCounters>) {
        self.peer_connections = counters;
    }

    pub fn new(
        config: MediaEngineConfig,
        out: Box<dyn PacketOut>,
        now: Instant,
    ) -> Result<MediaEngine, MediaError> {
        let cert = rtc_crypto::dtls_cert().map_err(|e| MediaError::Certificate(e.to_string()))?;
        Ok(Self::with_cert(config, out, cert, now))
    }

    /// Configure dispatch timing for receiver estimates and send-side target changes.
    pub fn with_receiver_estimate_clock(self, clock: fn() -> Instant) -> Self {
        self.with_allocator_estimate_clock(clock)
    }

    /// Timestamp media dispatch, allocator estimates and outgoing TWCC records while draining queued packets.
    /// Configure before creating transports so their send observers use this clock.
    /// By default the engine uses the supplied event time for deterministic replay.
    pub fn with_allocator_estimate_clock(mut self, clock: fn() -> Instant) -> Self {
        self.allocator_estimate_clock = Some(clock);
        self
    }

    /// Construct with an externally provided DTLS certificate (shared by all
    /// transports of this engine).
    pub fn with_cert(
        config: MediaEngineConfig,
        out: Box<dyn PacketOut>,
        cert: DtlsCert,
        now: Instant,
    ) -> MediaEngine {
        let audio_params = AudioLevelParams::from(&config.audio);
        let level_interval = audio_params.update_interval;
        MediaEngine {
            cfg: config,
            allocator_estimate_clock: None,
            audio_params,
            crypto: Arc::new(rtc_crypto::provider()),
            cert,
            out,
            transports: HashMap::new(),
            participants: HashMap::new(),
            ups: Slab::new(),
            up_by_sid: HashMap::new(),
            codec_receivers: HashMap::new(),
            room_participant_count: 0,
            receiver_traffic: Default::default(),
            up_by_mid: HashMap::new(),
            published: HashMap::new(),
            downs: Slab::new(),
            down_by_key: HashMap::new(),
            down_by_mid: HashMap::new(),
            audio_dynacast: HashMap::new(),
            events: Vec::new(),
            ufrag_changes: Vec::new(),
            queue: VecDeque::new(),
            dirty: Vec::new(),
            io: IoCounters::default(),
            retired_media_traffic: Default::default(),
            peer_connections: Default::default(),
            retired_fec: Default::default(),
            accepted_data_out: (0, 0),
            subscribed_kinds: Default::default(),
            data_fanout: Vec::new(),
            data_replays: std::collections::HashSet::new(),
            data_clock: now,
            data_admissions: std::collections::HashMap::new(),
            next_data_admission: 0,
            next_data_write: 0,
            next_tick_at: now + TICK_INTERVAL,
            next_level_at: now + level_interval,
            next_quality_at: now + crate::quality::QUALITY_WINDOW,
        }
    }

    /// Resolved room baseline before each transport applies its client policy.
    /// This observes configuration, not packet transmission or receiver decoding.
    pub fn playout_delay(&self) -> Option<(u32, u32)> {
        self.cfg.playout_delay
    }

    /// CreateTransport: the runtime obtained credentials and candidates from its socket
    /// layer first.
    pub fn create_transport(
        &mut self,
        spec: TransportSpec,
        creds: IceCredentials,
        candidates: Vec<LocalCandidate>,
        now: Instant,
    ) {
        self.create_transport_with_srflx(spec, creds, candidates, false, now);
    }

    /// Create a transport whose socket layer will report one server-reflexive
    /// gathering completion for every ICE generation, even on probe failure.
    pub fn create_transport_with_srflx(
        &mut self,
        spec: TransportSpec,
        creds: IceCredentials,
        candidates: Vec<LocalCandidate>,
        gather_srflx: bool,
        now: Instant,
    ) {
        if self.transports.contains_key(&spec.id) {
            tracing::warn!(transport = %spec.id, "transport already exists");
            return;
        }
        let role = spec.role;
        let has_bwe = self.cfg.rtc.congestion_control.enabled
            && matches!(role, PcRole::Subscriber | PcRole::Single);
        let rtc = self.build_rtc(&spec, &creds, now);
        let tid = spec.id;
        let participant = spec.participant.clone();
        let mut t = Transport::new(
            spec,
            rtc,
            creds.ufrag.clone(),
            has_bwe,
            self.cfg
                .rtc
                .congestion_control
                .stream_allocator
                .min_channel_capacity,
            now,
        );
        t.gather_srflx = gather_srflx && !t.spec.ice_lite;
        t.srflx_pending = t.gather_srflx;
        t.owned_out = self.out.for_transport(tid);
        if matches!(role, PcRole::Subscriber | PcRole::Single)
            && self.cfg.rtc.congestion_control.effective_feedback_mode()
                != rtc_core::config::FeedbackMode::NativeSendSide
        {
            t.remote_feedback = Some(crate::feedback::Feedback::for_transport(
                tid,
                &self.cfg.rtc.congestion_control,
                now,
            ));
        }
        // Native mode additionally gets the application-owned Go-parity
        // send-side estimator, which owns the allocation: its congestion
        // transitions commit `Transport::committed_channel_capacity_bps` and
        // `Transport::capacity()` returns it (Go StreamAllocator). The vendor
        // str0m BWE keeps only the pacing/validation policy role that
        // `Transport::probes` drives. See `MediaEngine::on_native_input`.
        if has_bwe
            && self.cfg.rtc.congestion_control.effective_feedback_mode()
                == rtc_core::config::FeedbackMode::NativeSendSide
        {
            t.send_side = Some(crate::send_side_bwe::SendSideBwe::new(
                &self.cfg.rtc.congestion_control,
                now,
            ));
        }
        for c in candidates {
            let built = match c.proto {
                Proto::Udp => Candidate::builder()
                    .udp()
                    .mapped_host(c.addr, c.base)
                    .build(),
                Proto::Tcp => Candidate::builder()
                    .tcp()
                    .mapped_host(c.addr, c.base)
                    .tcptype(TcpType::Passive)
                    .build(),
            };
            match built {
                Ok(cand) => {
                    if let Some(accepted) = t.rtc.add_local_candidate(cand) {
                        t.candidates.push(accepted.clone());
                    }
                    // Every mutation is followed by a drain (the drive below).
                }
                Err(e) => {
                    tracing::warn!(transport = %tid, addr = %c.addr, error = %e, "invalid local candidate")
                }
            }
        }
        if role == PcRole::Single && t.spec.server_data_channels && !t.spec.one_shot {
            use crate::transport::{LABEL_DATA_TRACK, LABEL_LOSSY, LABEL_RELIABLE};
            use str0m::channel::{ChannelConfig, Reliability};

            // NegotiatedDataChannelID in livekit_rtc.proto. No DCEP or
            // server offer: the client supplies the SCTP m-line.
            for (stream, label) in [
                (100, LABEL_RELIABLE),
                (101, LABEL_LOSSY),
                (102, LABEL_DATA_TRACK),
            ] {
                if label == LABEL_DATA_TRACK && !t.spec.enable_data_tracks {
                    continue;
                }
                let ordered = label == LABEL_RELIABLE;
                let id = t.rtc.direct_api().create_data_channel(ChannelConfig {
                    label: label.into(),
                    negotiated: Some(stream),
                    ordered,
                    reliability: if ordered {
                        Reliability::Reliable
                    } else {
                        Reliability::MaxRetransmits { retransmits: 0 }
                    },
                    ..Default::default()
                });
                t.local_channel_ids.push(id);
            }
            t.channels_created = true;
        }
        t.peer_connections = Some(self.peer_connections.clone());
        if let Some(previous) = self.transports.insert(tid, t) {
            self.retired_media_traffic += previous.rtc.media_traffic_stats();
            self.retired_fec += previous.fec_counters();
        }
        self.participants
            .entry(participant.clone())
            .or_default()
            .push(tid);
        self.mark_dirty(tid);

        // Down tracks subscribed before this transport existed.
        if matches!(role, PcRole::Subscriber | PcRole::Single) {
            let waiting: Vec<usize> = self
                .downs
                .iter()
                .filter(|(_, d)| d.transport.is_none() && d.spec.subscriber == participant)
                .map(|(i, _)| i)
                .collect();
            for di in waiting {
                self.attach_down(di, now);
            }
        }
        // Subscriber-primary dual PC: server data channels go into an immediate first
        // offer (signaling.md §7).
        if role == PcRole::Subscriber
            && self
                .transports
                .get(&tid)
                .is_some_and(|t| t.spec.server_data_channels)
        {
            self.negotiate(tid, true, now);
        }
        self.run(now);
    }

    fn build_rtc(&self, spec: &TransportSpec, creds: &IceCredentials, now: Instant) -> Rtc {
        let rtc_cfg = &self.cfg.rtc;
        // SPEC-0074 C20: WARP's SNAP and authenticated DTLS-in-STUN consumers. Upstream gates `enableWarp` on
        // `!useOneShotSignallingMode` (roommanager.go:487) and then calls
        // `se.EnableSctpSnap(true)` (transport.go:389-393), which is what makes
        // pion put `a=sctp-init` in offers and answers. It logs `Debugw("enable
        // warp")` at the same point; the message is reproduced here.
        let warp = rtc_cfg.enable_warp && !spec.one_shot;
        if warp {
            tracing::debug!(transport = %spec.id, "enable warp");
        }
        let mut cfg = Rtc::builder()
            .set_crypto_provider(self.crypto.clone())
            .set_dtls_cert(self.cert.clone())
            .set_local_ice_credentials(IceCreds {
                ufrag: creds.ufrag.clone(),
                pass: creds.pwd.clone(),
            })
            .set_ice_lite(spec.ice_lite)
            .set_ice_acceptance_min_waits(rtc_cfg.ice_acceptance_min_waits)
            .set_snap_enabled(warp)
            .set_sped_enabled(warp)
            .set_stats_interval(Some(Duration::from_secs(1)))
            .set_sctp_advertised_max_message_size(65535)
            // Upstream Pion has no aggregate SCTP queue cap, and both production
            // writers (`signaling.rs` DataTrack, `data_fanout.rs` ordinary data) own
            // their admission through the per-channel `buffered_amount()` gates and the
            // `rtc.data_channel_*` policy knobs. str0m's session-wide 128 KiB budget
            // would be a second, unconfigurable cap underneath them.
            .set_sctp_max_buffered_amount(usize::MAX)
            .set_sctp_transport_options(str0m::SctpTransportOptions {
                min_cwnd: positive_sctp_u32(rtc_cfg.sctp.min_cwnd),
                fast_rtx_wnd: positive_sctp_u32(rtc_cfg.sctp.fast_rtx_wnd),
                source_partial_reliability: true,
                cwnd_ca_step: positive_sctp_u32(rtc_cfg.sctp.cwnd_ca_step),
            })
            .set_reordering_timeout_audio(Some(AUDIO_REORDER_WAIT))
            .set_resume_opus_after_outage(true)
            // Pion answers in the offerer's codec order (mediaengine.go negotiated codecs).
            .set_answer_in_offer_order(true)
            .set_send_buffer_audio(rtc_cfg.packet_buffer_size_audio.max(1))
            .set_send_buffer_video(rtc_cfg.packet_buffer_size_video.max(1));
        // The single PC registers the union of publish and subscribe codecs.
        let rules = spec.codec_restrictions;
        let filtered;
        let enabled = if rules == Default::default() {
            &self.cfg.enabled_codecs
        } else {
            filtered = self.cfg.enabled_codecs.iter().filter(|codec| {
                if spec.role == PcRole::Publisher && !spec.one_shot {
                    rules.can_publish(&codec.mime)
                } else {
                    rules.can_subscribe(&codec.mime)
                }
            }).cloned().collect::<Vec<_>>();
            &filtered
        };
        cfg = codecs::configure_codecs(
            cfg,
            enabled,
            spec.role,
            spec.one_shot,
            spec.client_supports_red,
        );
        cfg = codecs::configure_extensions(
            cfg,
            // WHIP uses Go's publisher extension table even on a bidirectional PC.
            // Keep the actual role for routing and sender initialization below.
            if spec.one_shot {
                PcRole::Publisher
            } else {
                spec.role
            },
            spec.effective_playout_delay(self.cfg.playout_delay)
                .is_some(),
        );
        let sending = matches!(spec.role, PcRole::Subscriber | PcRole::Single);
        let mode = rtc_cfg.congestion_control.effective_feedback_mode();
        // Go getSubscriberConfig selects exactly one video feedback family.
        // A single PC keeps the publisher union, including both video clocks.
        if spec.role == PcRole::Subscriber {
            let twcc = mode != rtc_core::config::FeedbackMode::ReceiverEstimate;
            for payload in cfg.codec_config().iter_mut() {
                let video = payload.spec().codec.is_video();
                payload.set_fb_transport_cc(twcc && video);
                payload.set_fb_remb(!twcc && video);
            }
            let excluded = if twcc {
                str0m::rtp::Extension::AbsoluteSendTime
            } else {
                str0m::rtp::Extension::TransportSequenceNumber
            };
            let mut extensions = str0m::rtp::ExtensionMap::empty();
            for (id, ext) in cfg.extension_map().iter() {
                if *ext != excluded {
                    extensions.set(id, ext.clone());
                }
            }
            cfg = cfg.set_extension_map(extensions);
        }
        // Apply after rebuilding the map so it also governs remote offers.
        for ext in [
            str0m::rtp::Extension::TransportSequenceNumber,
            str0m::rtp::Extension::AbsoluteSendTime,
            str0m::rtp::Extension::RepairedRtpStreamId,
            str0m::rtp::Extension::PlayoutDelay,
        ] {
            cfg.extension_map()
                .set_media_applicability(ext, false, true);
        }
        if sending && mode == rtc_core::config::FeedbackMode::NativeSendSide {
            cfg = cfg.enable_bwe(Some(INITIAL_BWE));
        }
        // Keep actual authenticated primary-RTP publication registration for
        // all publisher directions, independently of feedback estimate source.
        cfg = cfg.enable_raw_packets(
            spec.one_shot || matches!(spec.role, PcRole::Publisher | PcRole::Single),
        );
        let mut rtc = cfg.build(now);
        // Pion advertises the same local preference for all UDP host and
        // server-reflexive candidates, including those gathered on restart.
        rtc.direct_api()
            .set_ice_local_preference(|candidate: &Candidate, same_kind| {
                if matches!(
                    candidate.kind(),
                    str0m::CandidateKind::Host | str0m::CandidateKind::ServerReflexive
                ) && candidate.proto() == str0m::net::Protocol::Udp
                {
                    u32::from(u16::MAX)
                } else {
                    str0m::ice::default_local_preference(candidate, same_kind)
                }
            });
        if matches!(spec.role, PcRole::Publisher | PcRole::Single)
            && mode != rtc_core::config::FeedbackMode::NativeSendSide
        {
            rtc.direct_api().enable_livekit_publisher_twcc();
        }
        rtc.set_ice_selected_receive_timeout(Some(Duration::from_secs(15)));
        rtc.set_video_packet_events(true);
        rtc.set_video_admission(Some(|| Box::<crate::av1::Admission>::default()));
        rtc.set_livekit_red_recovery(true);
        // VP8 and H.26x need original packet sizes even for incomplete frames.
        rtc.set_all_video_packet_events(
            self.cfg.video.stream_trackers.uses_frame_tracking()
                || matches!(spec.role, PcRole::Publisher | PcRole::Single)
                    && enabled.iter().any(|c| {
                        ["video/VP8", "video/H264", "video/H265"]
                            .iter()
                            .any(|mime| c.mime.eq_ignore_ascii_case(mime))
                    }),
        );
        rtc.set_rtp_stream_restart_detection(rtc_cfg.enable_rtp_stream_restart_detection);
        rtc.set_forwarding_timing_enabled(rtc_cfg.forward_stats.is_some());
        // Pion RTCP readers unmarshal the entire authenticated compound before
        // delivering any REMB/NACK/TWCC, in every feedback mode and direction.
        rtc.direct_api()
            .set_rtcp_admission(Some(crate::pion_gcc::admit_compound));
        // Diagnostic collection is registration-local and default-off. Select
        // it once from the application logger, never from native callsite state.
        rtc.bwe()
            .set_incoming_twcc_observations(tracing::enabled!(tracing::Level::DEBUG));
        // The server's ProbeController owns actual-demand sustained discovery.
        // Keep GCC/TWCC/media pacing, but do not run a second short-train policy.
        rtc.bwe().set_automatic_probing(false);
        if sending && mode != rtc_core::config::FeedbackMode::ReceiverEstimate {
            // A single-PC session may negotiate both AST and TWCC. Stamp AST
            // on the same clock so the observer can reuse that exact sample.
            let mut api = rtc.direct_api();
            api.set_abs_send_time_clock(self.allocator_estimate_clock);
            api.set_twcc_send_clock(self.allocator_estimate_clock);
        }
        if sending && mode != rtc_core::config::FeedbackMode::NativeSendSide {
            // Single-PC negotiates the union of receive and send extensions.
            // Select one outgoing timing source for the Pion feedback modes.
            rtc.direct_api()
                .set_send_abs_time(mode == rtc_core::config::FeedbackMode::ReceiverEstimate);
            if mode == rtc_core::config::FeedbackMode::ReceiverEstimate {
                // Inbound datagrams can wait in the room queue. Their arrival
                // clock is correct for receive statistics, but not outgoing AST.
                rtc.direct_api().set_abs_send_time_clock(Some(Instant::now));
            }
            rtc.direct_api().set_remote_feedback_meter(true);
            rtc.direct_api()
                .set_send_transport_cc(mode == rtc_core::config::FeedbackMode::InterceptorEstimate);
            if mode == rtc_core::config::FeedbackMode::InterceptorEstimate {
                rtc.direct_api().set_send_side_feedback(true);
            }
        } else if sending {
            // Native mode keeps the vendor str0m estimator as the allocation
            // authority (HEAD semantics) and additionally installs the vendor's
            // additive `SendSideObserver` feed. That observer only forwards real
            // authenticated TWCC reports and sending records as
            // `Event::SendSideFeedback`; it neither disables nor competes with
            // the vendor estimate. The observations go to the application-owned
            // Go-parity estimator, which is **not yet** the allocation authority
            // (see `MediaEngine::on_send_side_input`). This must be installed
            // before the first RTP output, which this build order guarantees.
            rtc.direct_api().set_remote_feedback_meter(true);
            rtc.direct_api().set_send_side_feedback(true);
        }
        rtc
    }

    /// All MediaCommand variants except CreateTransport (logged and ignored).
    pub fn handle_command(&mut self, cmd: MediaCommand, now: Instant) {
        self.data_clock = now;
        match cmd {
            MediaCommand::PrepareOneShotOffer { transport, sdp, id } => {
                self.prepare_one_shot_offer(transport, sdp, id, now)
            }
            MediaCommand::FinalizeOneShotAnswer { transport, id } => {
                self.finalize_one_shot_answer(transport, id, now)
            }
            MediaCommand::CreateTransport(spec) => {
                tracing::warn!(transport = %spec.id, "CreateTransport must go through create_transport(); ignored");
            }
            MediaCommand::CloseTransport(tid) => self.close_transport(tid, now),
            MediaCommand::SetSignalingRtt {
                participant,
                rtt_ms,
            } => {
                for transport in self.participants.get(&participant).into_iter().flatten() {
                    if let Some(t) = self.transports.get_mut(transport) {
                        t.signaling_rtt_ms = rtt_ms;
                    }
                }
            }
            MediaCommand::SetIcePreference {
                transport,
                preference,
            } => self.set_ice_preference(transport, preference),
            MediaCommand::RemoteDescription {
                transport,
                kind,
                sdp,
                id,
            } => self.on_remote_description(transport, kind, sdp, id, now),
            MediaCommand::RemoteCandidate {
                transport,
                candidate,
            } => self.on_remote_candidate(transport, candidate),
            MediaCommand::BeginTransportRecovery {
                participant,
                recovery_epoch,
            } => {
                for tid in self.transports_of(&participant) {
                    if let Some(t) = self.transports.get_mut(&tid) {
                        t.recovery_epoch = recovery_epoch;
                        // Signal reconnection alone does not require a publisher
                        // offer. Fence queued events for every PC, but wait for new
                        // credentials only on PCs with real failure/loss evidence.
                        // An unused publisher never had a remote offer; a healthy
                        // publisher retains its authenticated selected generation.
                        if t.failed
                            || t.disconnected_since.is_some()
                            || t.recovery_pending.is_some()
                        {
                            t.recovery_pending = Some(crate::transport::RecoveryPending {
                                started: now,
                                deadline: now + crate::transport::ANSWER_TIMEOUT,
                                sdp_applied: false,
                            });
                            t.selected_ice_last_receive = None;
                            t.disconnected_since = None;
                            t.tcp_ice_deadline = None;
                        }
                    }
                }
            }
            MediaCommand::ArmShortConnectionReset { participant } => {
                for tid in self.transports_of(&participant) {
                    if let Some(t) = self.transports.get_mut(&tid) {
                        t.reset_established_on_ice_restart = true;
                    }
                }
            }
            MediaCommand::RestartPublishedTracks { participant } => {
                self.restart_publisher_dynacast(&participant, now);
            }
            MediaCommand::ResendSubscribedQualities { participant } => {
                self.resend_publisher_dynacast_at(&participant, now);
            }
            MediaCommand::IceRestart { transport } => {
                // Go ParticipantImpl.ICERestart returns before track restart for
                // one-shot participants. Ordinary dual-PC recovery restarts all
                // of the participant's publications, not only this transport.
                if let Some(participant) = self
                    .transports
                    .get(&transport)
                    .filter(|t| !t.spec.one_shot)
                    .map(|t| t.spec.participant.clone())
                {
                    self.restart_publisher_dynacast(&participant, now);
                }
                if let Some(t) = self.transports.get_mut(&transport) {
                    if t.role() == PcRole::Subscriber {
                        t.ice_restart_pending = true;
                        t.ice_restart_requested = true;
                        t.selected_ice_last_receive = None;
                        t.disconnected_since = None;
                        t.tcp_ice_deadline = None;
                        // Go doICERestart bypasses Negotiate. Keep pending
                        // subscription changes and their debounce deadline.
                        self.create_offer(transport, now);
                    } else {
                        tracing::debug!(transport = %transport, "ice restart ignored: client offers on this transport");
                    }
                }
            }
            MediaCommand::SetReleasedTrackCids { transport, cids } => {
                if let Some(t) = self.transports.get_mut(&transport) {
                    let released = cids.into_iter().collect::<std::collections::HashSet<_>>();
                    // A cancelled offer can be observed before or after cancellation.
                    // The room discards it, so a new lifecycle must rediscover the
                    // receiver even when the client reuses both MID and CID.
                    t.remote_info.retain(|mid, info| {
                        let cid = &info.msid_track_id;
                        if released.contains(cid) != t.released_track_cids.contains(cid)
                            && !self.up_by_mid.contains_key(&(transport, *mid))
                        {
                            t.remote_mids.remove(mid);
                            t.publication_rtp.remove(mid);
                            return false;
                        }
                        true
                    });
                    t.released_track_cids = released;
                }
            }
            MediaCommand::ExpectTrack { transport, track } => {
                self.published.insert(track.sid.clone(), track.clone());
                if let Some(t) = self.transports.get_mut(&transport) {
                    t.expected.retain(|e| e.sid != track.sid);
                    t.expected.push(track);
                }
            }
            MediaCommand::BindTrack {
                transport,
                mid,
                track_sid,
            } => self.bind_track(transport, &mid, track_sid, now),
            MediaCommand::UpdateOpusOptions {
                track_sid,
                stereo,
                disable_dtx,
            } => {
                let update = |spec: &mut PublishedTrackSpec| {
                    if spec.sid == track_sid && spec.kind == rtc_core::model::TrackKind::Audio {
                        spec.stereo = stereo;
                        spec.disable_dtx = disable_dtx;
                    }
                };
                if let Some(spec) = self.published.get_mut(&track_sid) {
                    update(spec);
                }
                for transport in self.transports.values_mut() {
                    for spec in &mut transport.expected {
                        update(spec);
                    }
                }
                for (_, up) in self.ups.iter_mut() {
                    update(&mut up.spec);
                }
            }
            MediaCommand::UpdatePublishedTrack { track } => self.update_published(track, now),
            MediaCommand::UnpublishTrack { track_sid } => self.unpublish(&track_sid, now),
            MediaCommand::SetPublisherRtt { publisher, rtt_ms } => {
                // XR takes precedence for the entire logical publication, including
                // its other simulcast layers and backup codec receivers.
                let mut measured = std::collections::HashSet::new();
                for (_, up) in self.ups.iter().filter(|(_, up)| up.publisher == publisher) {
                    if self.transports.get(&up.transport).is_some_and(|t| t.rtc.has_publisher_xr(up.mid)) {
                        measured.insert(up.sid.clone());
                    }
                }
                for (_, up) in self.ups.iter().filter(|(_, up)| up.publisher == publisher) {
                    if !measured.contains(&up.sid)
                        && let Some(t) = self.transports.get_mut(&up.transport)
                    {
                        t.rtc.set_publisher_rtt(up.mid, rtt_ms);
                    }
                }
            }
            MediaCommand::SetPublisherMuted { track_sid, muted } => {
                self.set_publisher_muted(&track_sid, muted, now)
            }
            MediaCommand::Subscribe(spec) => self.subscribe(spec, now),
            MediaCommand::Unsubscribe {
                disable_blank_video,
                subscriber,
                track_sid,
            } => {
                if let Some(di) = self
                    .down_by_key
                    .get(&(subscriber.clone(), track_sid.clone()))
                    .copied()
                {
                    if !self.flush_down(di, disable_blank_video, now) {
                        self.remove_down(di, now);
                    }
                } else {
                    self.events.push(MediaEvent::SubscriptionRemoved {
                        subscriber,
                        track_sid,
                    });
                }
            }
            MediaCommand::UpdateTrackSettings {
                subscriber,
                track_sid,
                settings,
            } => {
                if let Some(di) = self.down_by_key.get(&(subscriber, track_sid)).copied() {
                    let applied = self
                        .downs
                        .get_mut(di)
                        .is_some_and(|d| d.update_settings(settings, now));
                    if applied {
                        self.on_settings_applied(di, now);
                    }
                }
            }
            MediaCommand::SendDataFanout { id, writes } => {
                self.enqueue_data_fanout(Some(id), writes)
            }
            MediaCommand::DataWriteAdmitted { request, write } => {
                self.data_admissions.insert(request, write);
            }
            MediaCommand::ReplayJoiningReliable {
                participant,
                transport,
                writes,
            } => self.enqueue_reliable_replay(participant, transport, writes),
            MediaCommand::ForwardData { source, writes } => self.forward_data(source, writes),
            MediaCommand::SendData { to, kind, payload } => self.send_data(&to, kind, &payload),
            MediaCommand::SendDataTrack { to, payload } => {
                self.send_data_track_at(&to, &payload, now)
            }
            MediaCommand::SetBandwidthOverride { participant, bps } => {
                let tids = self
                    .participants
                    .get(&participant)
                    .cloned()
                    .unwrap_or_default();
                for tid in tids {
                    if let Some(t) = self.transports.get_mut(&tid)
                        && t.sends_media()
                    {
                        t.bw_override_bps = bps;
                        // Go handleSignalSetChannelCapacity runs only this subscriber's
                        // allocator. Clearing the override leaves existing grants intact.
                        if bps > 0 {
                            self.allocate_transport(tid, now);
                        }
                    }
                }
            }
            MediaCommand::RemoveParticipant(p) => self.remove_participant(&p, now),
        }
        self.run(now);
    }

    /// Go hands each media SSRC's reception reports to that track's FlexFEC loss history
    /// (`pkg/sfu/downtrack.go:2192-2202`); the adaptive estimate needs the published dimensions of
    /// the layer now forwarded (`pkg/sfu/downtrack_fec.go:249-280`), and an overhead that moved past
    /// the threshold asks the allocator to reserve it again (`downtrack_fec.go:121-137`).
    fn drain_fec_feedback(&mut self, tid: TransportId) {
        let Self {
            transports,
            ups,
            downs,
            down_by_mid,
            ..
        } = self;
        let Some(t) = transports.get_mut(&tid) else {
            return;
        };
        if t.fec_send.is_empty() {
            return;
        }
        // str0m resolves each media SSRC to its sender MID before queuing the report.
        // Look up dimensions only for a report with a matching repair flow.
        let dims = |mid| -> (u32, u32) {
            let Some(&di) = down_by_mid.get(&(tid, mid)) else {
                return (0, 0);
            };
            let Some(d) = downs.get(di) else {
                return (0, 0);
            };
            if d.current < 0 {
                return (0, 0);
            }
            let Some(up) = ups.get(d.up) else {
                return (0, 0);
            };
            crate::layers::fec_forwarded_dimensions(&up.layers, d.current)
        };
        t.drain_fec_reports(dims);
    }

    pub fn handle_datagram(&mut self, d: Datagram<'_>) {
        tracing::trace!(transport = %d.transport, proto = ?d.proto, source = %d.source,
            destination = %d.destination, len = d.data.len(), first_octet = d.data.first(),
            "media datagram received");
        let now = d.received_at;
        self.io.bytes_in += d.data.len() as u64;
        self.io.packets_in += 1;
        let Some(t) = self.transports.get_mut(&d.transport) else {
            return;
        };
        if !t.rtc.is_alive() {
            return;
        }
        if t.spec.one_shot {
            t.ingress_metrics.wire(d.data, d.received_at);
        }
        let recv = match Receive::new(d.proto.to_str0m(), d.source, d.destination, d.data) {
            Ok(r) => r,
            Err(e) => {
                tracing::trace!(transport = %d.transport, error = %e, "unparseable datagram dropped");
                return;
            }
        };
        t.rtc_clock = t.rtc_clock.max(now);
        if let Err(e) = t.rtc.handle_input(Input::Receive(now, recv)) {
            if recoverable(&e) {
                tracing::debug!(transport = %d.transport, error = %e, "rtc input: frame dropped");
            } else {
                tracing::warn!(transport = %d.transport, error = %e, "rtc input failed, disconnecting");
                t.rtc.disconnect();
            }
        }
        // FlexFEC recoveries have to land before this datagram's outputs are polled, so that a
        // recovered sequence number is already out of the NACK list when str0m builds RTCP.
        t.drain_fec(now);
        self.drain_fec_feedback(d.transport);
        self.mark_dirty(d.transport);
        self.run(now);
    }

    /// Earliest pending packet emission for an active bandwidth probe.
    pub fn next_probe_deadline(&self) -> Option<Instant> {
        self.transports.values().filter(|t| t.rtc.is_alive()).flat_map(|t| {
            [t.prober_deadline, t.probe_output_deadline()]
        }).flatten().min()
    }

    /// Go's allocator ticker also runs between clusters. A busy packet batch
    /// must yield for a ping that can start a probe or settle a finished one.
    pub fn next_probe_wakeup(&self) -> Option<Instant> {
        self.next_probe_deadline()
            .into_iter()
            .chain(self.allocator_ping_deadlines())
            .min()
    }

    fn allocator_ping_deadlines(&self) -> impl Iterator<Item = Instant> + '_ {
        self.transports.values()
            .filter(|t| t.has_bwe && t.sends_media() && t.usable())
            .filter_map(|t| t.allocator_ping_at)
    }

    /// A burst must not delay the allocator that can settle or cancel it.
    pub fn allocator_ping_due(&self, now: Instant) -> bool {
        self.allocator_ping_deadlines().any(|at| at <= now)
    }

    /// Keep probe output moving during long inbound batches without running
    /// room-wide allocation, statistics, or signalling timers per packet.
    pub fn service_due_probes(&mut self, now: Instant) {
        self.prober_clock(now);
        for t in self.transports.values() {
            if t.rtc.is_alive()
                && t.probe_output_deadline().is_some_and(|at| at <= now)
                && !self.dirty.contains(&t.id())
            {
                self.dirty.push(t.id());
            }
        }
        if !self.dirty.is_empty() {
            self.run(now);
        }
    }

    pub fn handle_timeout(&mut self, now: Instant) {
        self.bitrate_report_timers(now);
        self.poll_stream_trackers(now);
        // str0m timers
        let due: Vec<TransportId> = self
            .transports
            .values()
            .filter(|t| t.next_timeout <= now && t.rtc.is_alive())
            .map(|t| t.id())
            .collect();
        for tid in due {
            let Some(t) = self.transports.get_mut(&tid) else {
                continue;
            };
            t.rtc_clock = t.rtc_clock.max(now);
            if let Err(e) = t.rtc.handle_input(Input::Timeout(now)) {
                if recoverable(&e) {
                    tracing::debug!(transport = %tid, error = %e, "rtc timeout: frame dropped");
                } else {
                    tracing::warn!(transport = %tid, error = %e, "rtc timeout failed, disconnecting");
                    t.rtc.disconnect();
                }
            }
            self.mark_dirty(tid);
        }
        self.run(now);

        self.transport_timers(now);
        self.down_timers(now);
        self.dynacast_timers(now);
        self.prober_clock(now);
        if self.next_tick_at <= now {
            self.next_tick_at = now + TICK_INTERVAL;
            self.periodic_tick(now);
        }
        self.probe_ping(now);
        if !self.audio_params.update_interval.is_zero() && self.next_level_at <= now {
            self.next_level_at = now + self.audio_params.update_interval;
            self.emit_audio_levels(now);
        }
        if self.next_quality_at <= now {
            self.next_quality_at = now + crate::quality::QUALITY_WINDOW;
            self.emit_quality(now);
        }
        self.run(now);
    }

    pub fn poll_timeout(&self) -> Option<Instant> {
        let mut min: Option<Instant> = None;
        let mut take = |t: Option<Instant>| {
            if let Some(t) = t {
                min = Some(min.map_or(t, |m| m.min(t)));
            }
        };
        take(self.data_write_deadline());
        take(self.receiver_traffic_deadline());
        for t in self.transports.values() {
            if t.rtc.is_alive() {
                take(Some(t.next_timeout));
            }
            take(t.debounce_at);
            take(t.prober_deadline);
            if t.usable() && t.sends_media() && t.has_bwe {
                take(t.allocator_ping_at);
            }
            take(t.recovery_pending.map(|pending| pending.deadline));
            if !t.negotiation_failed {
                take(t.answer_deadline);
            }
            if !t.failed {
                take(
                    t.remote_closed_at
                        .map(|at| at + crate::ice_fallback::SOURCE_ICE_FAILED_TOTAL),
                );
                take(Self::next_initial_ice_check(t));
                take(t.tcp_ice_deadline);
                take(t.post_ice_deadline);
                take(
                    Self::selected_ice_failure_deadline(t)
                        .or_else(|| t.disconnected_since.map(|s| s + DISCONNECT_TIMEOUT)),
                );
            }
        }
        for (_, d) in self.downs.iter() {
            take(d.next_deadline());
        }
        for group in self.codec_receivers.values() {
            take(group.dynacast_commit.deadline);
        }
        for (_, u) in self.ups.iter() {
            take(u.dynacast.as_ref().and_then(|d| d.next_deadline()));
            take(u.next_bitrate_report());
            take(u.next_temporal_sample());
            take(u.next_layer_change());
            take(u.seed_deadline());
        }
        if !self.transports.is_empty() {
            take(Some(self.next_tick_at));
            take(Some(self.next_quality_at));
            if !self.audio_params.update_interval.is_zero()
                && self.ups.iter().any(|(_, u)| u.audio_level.is_some())
            {
                take(Some(self.next_level_at));
            }
        }
        min
    }

    pub fn drain_events(&mut self, out: &mut Vec<MediaEvent>) {
        out.append(&mut self.events);
    }

    /// Current owner room count, read before every room/media command. Codec
    /// regression evaluates it only when a new real receiver starts.
    pub fn set_room_participant_count(&mut self, count: usize) {
        self.room_participant_count = count;
    }

    pub fn drain_ufrag_changes(&mut self, out: &mut Vec<(TransportId, String)>) {
        out.append(&mut self.ufrag_changes);
    }

    pub fn transports_of(&self, participant: &ParticipantSid) -> Vec<TransportId> {
        self.participants
            .get(participant)
            .cloned()
            .unwrap_or_default()
    }

    pub fn has_transport(&self, id: TransportId) -> bool {
        self.transports.contains_key(&id)
    }

    /// `livekit_track_subscribed_total` per `kind` (`prometheus/rooms.go:90-95`): the bound
    /// downtracks counted exactly as `stats().subscribed_tracks` does, plus a `0` series for every
    /// kind whose last subscription has already ended.
    pub fn subscribed_track_kinds(&self) -> rtc_core::model::TrackKindTally {
        let mut tally = self.subscribed_kinds.clone();
        tally.recount(
            self.downs
                .iter()
                .filter(|(_, d)| d.bound_emitted)
                .map(|(_, d)| d.kind),
        );
        tally
    }

    pub fn stats(&self) -> EngineStats {
        let traffic = self
            .transports
            .values()
            .fold(self.retired_media_traffic, |mut total, t| {
                total += t.rtc.media_traffic_stats();
                total
            });
        let fec = self
            .transports
            .values()
            .fold(self.retired_fec, |mut total, t| {
                total += t.fec_counters();
                total
            });
        EngineStats {
            transports: self.transports.len(),
            fec,
            uptracks: self.ups.len(),
            downtracks: self.downs.len(),
            subscribed_tracks: self.downs.iter().filter(|(_, d)| d.bound_emitted).count(),
            bytes_in: self.receiver_traffic.accepted.bytes_in,
            bytes_out: traffic.bytes_out.saturating_add(self.accepted_data_out.0),
            packets_in: self.receiver_traffic.accepted.packets_in,
            packets_out: traffic.packets_out.saturating_add(self.accepted_data_out.1),
            retransmit_bytes_out: traffic.retransmit_bytes_out,
            retransmit_packets_out: traffic.retransmit_packets_out,
            rtx_capped_audio: traffic.rtx_capped_audio,
            rtx_capped_video: traffic.rtx_capped_video,
            data_bytes_out: self.accepted_data_out.0,
            data_packets_out: self.accepted_data_out.1,
            raw_bytes_in: self.io.bytes_in,
            raw_bytes_out: self.io.bytes_out,
            raw_packets_in: self.io.packets_in,
            raw_packets_out: self.io.packets_out,
            nacks_incoming: self.receiver_traffic.accepted.nacks_sent,
            nacks_outgoing: traffic.nacks_received,
            plis: self.io.plis,
            estimated_capacity_bps: self
                .transports
                .values()
                .filter(|t| t.has_bwe)
                .filter_map(|t| t.capacity())
                .sum(),
            allocated_bps: self.transports.values().map(|t| t.allocated_bps).sum(),
            allocation_overshoot_bps: self
                .transports
                .values()
                .map(|t| t.allocation_overshoot_bps)
                .sum(),
            paused_video_tracks: self
                .transports
                .values()
                .map(|t| t.paused_video_tracks)
                .sum(),
            probe_attempts: self.transports.values().map(|t| t.probe_counters().0).sum(),
            probe_successes: self.transports.values().map(|t| t.probe_counters().1).sum(),
            probe_failures: self.transports.values().map(|t| t.probe_counters().2).sum(),
            congestion_events: self
                .transports
                .values()
                .map(|t| t.congestion_counter())
                .sum(),
        }
    }

    // ------------------------------------------------------------------
    // run loop
    // ------------------------------------------------------------------

    pub(crate) fn mark_dirty(&mut self, tid: TransportId) {
        if !self.dirty.contains(&tid) {
            self.dirty.push(tid);
        }
    }

    fn drive(&mut self, tid: TransportId, now: Instant) {
        let Self {
            transports,
            out,
            io,
            queue,
            events,
            ..
        } = self;
        if let Some(t) = transports.get_mut(&tid) {
            t.drive(now, self.allocator_estimate_clock, &**out, io, queue);
            // The boundary needs a peer connection that survives its own drain: a
            // drive that gave the `Rtc` up, or the shutdown drain of
            // `close_transport`, leaves a PC that never left New. Liveness is the
            // only state the vendor gate can be reproduced with here, and it is
            // enough: the single route into `Closing` is `close_transport`, which
            // drives once and then drops the transport.
            if t.pc_start_pending && !t.established_reported && t.rtc.is_alive() {
                t.pc_start_pending = false;
                t.established_reported = true;
                events.push(MediaEvent::TransportEstablished {
                    participant: t.spec.participant.clone(),
                    transport: tid,
                });
            }
            if t.fec_alloc_due.is_empty() {
                return;
            }
            // Go maybeNotifyFECOverhead posts OnSubscriptionChanged for
            // the protected downtrack. Coalesce reports and repairs from
            // this drive, without reallocating unrelated subscriptions.
            let tracks: Vec<_> = self.downs.iter()
                .filter(|(_, d)| d.transport == Some(tid) && d.negotiated
                    && d.is_video() && d.close_deadline.is_none())
                .filter_map(|(di, d)| {
                    let media = t.fec_send_offers.get(&d.mid?)?.media;
                    t.fec_alloc_due.contains(&media).then_some(di)
                })
                .collect();
            t.fec_alloc_due.clear();
            if !tracks.is_empty() {
                self.allocate_changed_tracks(tid, &tracks, now, false);
            }
        }
    }

    /// Drain every touched `Rtc` to rest, then process one queued str0m event (which
    /// may mutate other `Rtc`s and mark them dirty), repeat. Every mutation of an
    /// `Rtc` is therefore followed by a full drain before the next event is handled.
    pub(crate) fn run(&mut self, now: Instant) {
        self.data_clock = now;
        let mut handled = 0usize;
        loop {
            while let Some(tid) = self.dirty.pop() {
                self.drive(tid, now);
            }
            self.update_tcp_ice_timers(now);
            self.update_selected_ice_liveness(now);
            self.poll_receiver_traffic(now);
            self.poll_subscriber_rtt();
            let Some((tid, ev)) = self.queue.pop_front() else {
                if self.progress_data_fanout(now) {
                    continue;
                }
                break;
            };
            self.handle_event(tid, ev, now);
            handled += 1;
            if handled > MAX_EVENTS_PER_RUN {
                tracing::warn!("media engine event loop did not settle");
                break;
            }
        }
        self.check_dead_transports();
        self.flush_requirements();
    }

    // Actual event consumer, separated only to test observer/action propagation.
    // A supplied snapshot is native in production; regression fixtures label
    // synthetic matched observations explicitly and do not claim wire proof.
    pub(crate) fn on_peer_stats(
        &mut self,
        tid: TransportId,
        p: str0m::stats::PeerStats,
        snapshot: Option<str0m::bwe::BweSnapshot>,
        now: Instant,
    ) {
        let mut reallocate = false;
        if let Some(t) = self.transports.get_mut(&tid) {
            let pair_rtt = p
                .selected_candidate_pair
                .as_ref()
                .and_then(|c| c.current_round_trip_time);
            if let Some(rtt) = p.rtt.or(pair_rtt) {
                t.rtt = Some(rtt);
            }
            if t.has_bwe {
                if t.remote_feedback.is_some() {
                    return;
                }
                let capacity_before = t.capacity();
                let congestion_before = t.probes.counters.congestion_events;
                if let Some(snapshot) = snapshot {
                    t.probes.observe_native(snapshot, now);
                }
                // Both observers always run: a safety no-op does not erase
                // a native budget update or already pending RTC cancellation.
                let safety_reallocated =
                    t.probes
                        .on_feedback(p.egress_loss_fraction, p.rtt, p.bytes_tx, now);
                let capacity_after = t.capacity();
                let native_control_pending = t.probes.has_pending_control();
                let capacity_commit_pending = t.probes.has_pending_capacity_commit();
                reallocate = capacity_before != capacity_after
                    || safety_reallocated
                    || native_control_pending
                    // A finalized probe measurement has not reached the channel
                    // capacity yet, so the receipt that produced it must still
                    // schedule the pass that publishes it and reallocates.
                    || capacity_commit_pending;
                tracing::debug!(transport = %tid, stats_rtt = ?p.rtt,
                    rolling_egress_loss = ?p.egress_loss_fraction,
                    native_feedback = ?snapshot.and_then(|s| s.latest_feedback),
                    native_cause = ?snapshot.map(|s| s.cause),
                    capacity_before, capacity_after,
                    congestion_before, congestion_after = t.probes.counters.congestion_events,
                    safety_reallocated, native_control_pending, reallocate,
                    "transport safety sample inputs and result");
            }
        }
        if reallocate {
            self.allocate_transport(tid, now);
        }
    }

    pub(crate) fn handle_event(&mut self, tid: TransportId, ev: Event, now: Instant) {
        let connected =
            matches!(&ev,Event::IceConnectionStateChange(state) if state.is_connected());
        self.observe_ice_path(tid, connected, now);
        match ev {
            Event::RawPacket(packet) => {
                if let str0m::rtp::RawPacket::RtpRx(header, payload) = *packet {
                    self.observe_publication_rtp(tid, &header, &payload);
                    self.note_wire_red_chain(tid, &header, &payload);
                    self.record_one_shot_rtp(tid, header, &payload);
                }
            }
            Event::Connected => {
                let mut initial_connection = false;
                if let Some(t) = self.transports.get_mut(&tid) {
                    t.connected = true;
                    initial_connection = t.record_data_connection_proof();
                    t.disconnected_since = None;
                    let participant = t.spec.participant.clone();
                    self.events.push(MediaEvent::TransportConnected {
                        participant,
                        transport: tid,
                    });
                }
                self.on_downtracks_writable(tid, now);
                if initial_connection {
                    self.maybe_report_fully_established(tid);
                }
            }
            Event::IceConnectionStateChange(state) => {
                if let Some(t) = self.transports.get_mut(&tid) {
                    match state {
                        IceConnectionState::Disconnected if t.ice_first_connected_at.is_some() => {
                            // Only a formerly connected PC has a recovery window.
                            t.disconnected_since.get_or_insert(now);
                        }
                        IceConnectionState::Connected | IceConnectionState::Completed => {
                            t.disconnected_since = None;
                            // str0m Connected is the initial DTLS event. After a real
                            // ICE restart, an authenticated nominated ICE connection
                            // plus the still-connected DTLS/session is the new PC proof.
                            if t.rtc.is_connected() {
                                t.record_data_connection_proof();
                            }
                        }
                        _ => {}
                    }
                }
                // Source only initial PC Connected notifies fully-established.
                // A post-reset connection restores the proof; it does not replay
                // until a subsequent real channel-open notification.
            }
            Event::MediaAdded(m) => self.on_media_added(tid, m.mid),
            Event::MediaChanged(c) => {
                if !c.direction.is_receiving() {
                    self.report_remote_stopped(tid, c.mid);
                }
            }
            Event::MediaPacket(data) => {
                // Native streams can outlive the offer that created them. Reject
                // retired sources before they seed the layer tracker or selector.
                if self.transports.get(&tid)
                    .and_then(|t| t.remote_info.get(&data.mid))
                    .is_some_and(|info| !info.accepts_source(*data.packet.header.ssrc, data.rid))
                {
                    return;
                }
                // Go StreamTracker.Observe starts its workers when the SFU
                // processes the packet. A queued datagram must not consume
                // part of the first activity or bitrate interval. Keep the
                // packet's ingress timestamp for RTP translation and RTX.
                let now = self.allocator_estimate_clock.map_or(now, |clock| clock());
                let mut keyframe_packet = false;
                // A missing dependency structure can prevent a complete frame
                // from ever reaching the frame path. Seed from the packet first.
                if !data.packet.payload.is_empty()
                    && let Some(&ui) = self.up_by_mid.get(&(tid, data.mid))
                    && let Some(up) = self.ups.get_mut(ui)
                    && up.kind == rtc_core::model::TrackKind::Video
                {
                    if !up.accepts_initial_codec(crate::codecs::mime_of(data.params.spec().codec)) {
                        return;
                    }
                    let codec = data.params.spec().codec;
                    if matches!(codec, str0m::format::Codec::H264 | str0m::format::Codec::H265) {
                        // Bind before seeding: a codec change resets the seed window.
                        up.set_mime(crate::codecs::mime_of(codec), data.packet.timestamp);
                    }
                    keyframe_packet = match codec {
                        str0m::format::Codec::H264 => crate::dd_fallback::h264_seed(&data.packet.payload),
                        str0m::format::Codec::H265 => crate::dd_fallback::h265_seed(&data.packet.payload),
                        str0m::format::Codec::Vp8 => crate::temporal_packet::vp8_packet_fields(&data.packet.payload)
                            .is_some_and(|fields| fields.keyframe()),
                        str0m::format::Codec::Vp9 => crate::dd_fallback::vp9_key(&data.packet.payload),
                        str0m::format::Codec::Av1 => crate::dd_fallback::av1_key(&data.packet.payload),
                        _ => false,
                    };
                    up.observe_seed_frame(data.rid, keyframe_packet, now);
                }
                let arrival = (!data.packet.payload.is_empty()).then_some((data.mid, data.rid));
                let frame = self.up_by_mid.get(&(tid, data.mid)).and_then(|&ui| {
                    self.ups
                        .get(ui)?
                        .frame_tracker_spatial(&data)
                        .map(|spatial| {
                            (
                                ui,
                                spatial,
                                data.packet.header.marker,
                                data.packet.header.timestamp,
                            )
                        })
                });
                if matches!(
                    data.params.spec().codec,
                    str0m::format::Codec::Av1 | str0m::format::Codec::Vp9
                ) {
                    self.observe_temporal_packet(tid, &data);
                    self.on_av1_packet(tid, data, now);
                } else if data.params.spec().codec == str0m::format::Codec::Vp8 {
                    self.observe_temporal_packet(tid, &data);
                    self.on_vp8_dd_packet(tid, &data, now);
                } else if matches!(
                    data.params.spec().codec,
                    str0m::format::Codec::H264 | str0m::format::Codec::H265
                ) && !data.packet.payload.is_empty()
                    && let Some(&ui) = self.up_by_mid.get(&(tid, data.mid))
                    && !self.codec_receiver_unavailable(ui)
                    && let Some(up) = self.ups.get_mut(ui)
                {
                    let codec = data.params.spec().codec;
                    let layer = up.tracker_spatial(data.rid);
                    up.one_dd.bind_frame_source(layer as usize, &data);
                    let temporal = if codec == str0m::format::Codec::H265 {
                        crate::temporal_packet::hevc_temporal(&data.packet.payload)
                    } else {
                        Some(0)
                    };
                    if let Some(temporal) = temporal {
                        up.record_bitrate_bytes(
                            layer,
                            usize::from(temporal),
                            data.logical_rtp_bytes,
                            now,
                        );
                        let hevc = codec == str0m::format::Codec::H265;
                        if keyframe_packet && !up.spec.encrypted
                            && let Some(size) = crate::video_dimensions::h26x_packet(
                                &data.packet.payload, hevc,
                            )
                        {
                            let one_shot = self.transports.get(&tid).is_some_and(|t| t.spec.one_shot);
                            Self::observe_video_sizes(
                                up, &mut self.downs, &mut self.events, layer, false, &[size],
                                one_shot, now,
                            ).apply(self, ui, now, false);
                        }
                        if codec == str0m::format::Codec::H265 {
                            self.observe_temporal_packet(tid, &data);
                        }
                    }
                }
                // Count fragments even when no frame is emitted before the
                // next tracker tick. The cumulative counter also covers the
                // descriptor path and frame delivery without counting twice.
                if let Some((mid, rid)) = arrival
                    && let Some(&ui) = self.up_by_mid.get(&(tid, mid))
                    && !self.codec_receiver_unavailable(ui)
                    && let Some(up) = self.ups.get_mut(ui)
                    && up.packet_tracking_eligible()
                    && let Some(count) = self.transports.get_mut(&tid).and_then(|t| {
                        t.rtc
                            .direct_api()
                            .stream_rx_by_mid(mid, rid)
                            .map(|stream| stream.media_packets_received())
                    })
                {
                    let spatial = up.tracker_spatial(rid);
                    up.observe_layer_count(spatial, count, now);
                }
                // Descriptor-driven SVC can claim the tracker on this very
                // packet. Its availability takes precedence over frame mode.
                if let Some((ui, spatial, marker, timestamp)) = frame
                    && let Some(up) = self.ups.get_mut(ui)
                {
                    up.observe_layer_frame(spatial, marker, timestamp, now);
                }
            }
            Event::MediaData(data) => {
                // SSRC filtering precedes frame assembly. Recheck the RID at delivery.
                if self.transports.get(&tid)
                    .and_then(|t| t.remote_info.get(&data.mid))
                    .is_some_and(|info| !info.accepts_rid(data.rid))
                {
                    return;
                }
                self.on_media_data(tid, data, now);
            }
            Event::KeyframeRequest(req) => self.on_keyframe_request(tid, req.mid, now),
            Event::ChannelOpen(id, label) => self.on_channel_open_at(tid, id, label, now),
            Event::ChannelData(d) => self.on_channel_data(tid, d),
            Event::ChannelClose(id) => {
                if let Some(t) = self.transports.get_mut(&tid) {
                    t.remote_channel_ids.remove(&id);
                    t.local_channel_ids.retain(|local| *local != id);
                    // Record only a real formerly-open data-packet writer. A
                    // close itself is not an error callback; the next actual
                    // attempted write observes the closed-writer result.
                    let kind = t.channels.iter().find(|c| c.id == id).and_then(|c| c.kind);
                    t.channels.retain(|c| c.id != id);
                    t.ordinary_data_writers.remove(&id);
                    if t.data_track_writer
                        .as_ref()
                        .is_some_and(|(writer_id, _)| *writer_id == id)
                    {
                        t.data_track_writer = None;
                    }
                    if let Some(kind) = kind
                        && t.channel_for(kind).is_none()
                    {
                        t.closed_data_kinds[crate::transport::Transport::data_kind_index(kind)] =
                            true;
                    }
                }
            }
            Event::MediaIngressStats(s) => self.on_ingress_stats(tid, s, now),
            Event::MediaEgressStats(s) => self.on_egress_stats(tid, s, now),
            Event::PeerStats(p) => {
                let snapshot = self
                    .transports
                    .get_mut(&tid)
                    .filter(|t| t.has_bwe)
                    .and_then(|t| t.rtc.bwe().snapshot());
                self.on_peer_stats(tid, p, snapshot, now);
            }
            Event::EgressBitrateEstimate(kind) => self.on_bwe(tid, kind, now),
            Event::SendSideFeedback(event) => self.on_send_side_input(tid, event),
            Event::StreamPaused(p) => {
                if p.paused
                    && let Some(&ui) = self.up_by_mid.get(&(tid, p.mid))
                    && let Some(u) = self.ups.get_mut(ui)
                {
                    u.mark_paused(p.rid);
                    u.update_layer_quality(now);
                }
            }
            Event::SenderFeedback(f) => {
                // A retired native stream can still deliver a queued report.
                // Apply the same source check as RTP before updating any clocks.
                if self.transports.get(&tid)
                    .and_then(|t| t.remote_info.get(&f.mid))
                    .is_some_and(|info| !info.accepts_source(*f.sender_info.ssrc, f.rid))
                {
                    return;
                }
                if let Some(&ui) = self.up_by_mid.get(&(tid, f.mid))
                    && let Some(u) = self.ups.get_mut(ui)
                {
                    let layer = u.reference_report_layer(f.rid);
                    let Some(slot) = u.publisher_reports.get_mut(layer as usize) else {
                        return;
                    };
                    // Go only notifies subscribers when the receiver accepts
                    // the report. A stale clock cannot release reference demand.
                    if !f.sender_info.has_ntp_timestamp()
                        || slot.is_some_and(|(old, _)| f.sender_info.is_older_than(&old))
                    {
                        return;
                    }
                    *slot = Some((f.sender_info, f.received_at));
                    u.scorer.mark_rtcp(f.received_at);
                    if let Some(layer) = u.one_dd_layer(&u.mime, f.rid) {
                        u.one_dd.report(layer, f.sender_info);
                    }
                    for di in &u.subscribers {
                        if let Some(down) = self.downs.get_mut(*di) {
                            down.observe_reference_report(layer);
                            if let Some(t) = down.transport.and_then(|id| self.transports.get_mut(&id))
                                && let Some(mid) = down.mid
                                && let Some(stream) = t.rtc.direct_api().stream_tx_by_mid(mid, None)
                            {
                                stream.update_publisher_report(f.sender_info, f.received_at);
                            }
                        }
                    }
                }
            }
            Event::Closed => self.remote_closed(tid, now),
            _ => {}
        }
    }

    // ------------------------------------------------------------------
    // transport lifecycle
    // ------------------------------------------------------------------

    /// str0m reports a received DTLS close_notify or a lost SCTP association as
    /// `Event::Closed`. Fixed pion moves only the DTLS transport to closed: the
    /// PeerConnection stays connected, also while an ICE restart is pending, and
    /// `handleConnectionFailed` runs when ICE fails (selected pair silent for
    /// 10s + 5s, transport.go:81-82). A PC that never connected still fails now.
    fn remote_closed(&mut self, tid: TransportId, now: Instant) {
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        if t.failed || t.remote_closed_at.is_some() {
            return;
        }
        if t.ice_first_connected_at.is_some() {
            t.remote_closed_at = Some(now);
            tracing::debug!(transport = ?tid, "remote closed DTLS/SCTP; waiting for ICE failure");
        } else {
            self.fail_transport(tid, "closed");
        }
    }

    pub(crate) fn fail_transport(&mut self, tid: TransportId, reason: &'static str) {
        self.observe_ice_path(tid, false, self.data_clock);
        if let Some(t) = self.transports.get_mut(&tid)
            && !t.failed
            && t.recovery_pending.is_none()
        {
            t.failed = true;
            t.tcp_ice_deadline = None;
            t.post_ice_deadline = None;
            // A recoverable ICE failure does not close the source interceptor.
            // t.failed fences late input until a real accepted ICE restart.
            let participant = t.spec.participant.clone();
            tracing::info!(%participant, transport = ?tid, reason, "peer connection failed");
            self.events.push(MediaEvent::TransportFailed {
                participant,
                transport: tid,
                recovery_epoch: t.recovery_epoch,
            });
        }
    }

    fn check_dead_transports(&mut self) {
        let dead: Vec<TransportId> = self
            .transports
            .values()
            .filter(|t| {
                !t.failed
                    && t.recovery_pending.is_none()
                    && t.remote_closed_at.is_none()
                    && !t.rtc.is_alive()
            })
            .map(|t| t.id())
            .collect();
        for tid in dead {
            self.fail_transport(tid, "dead");
        }
    }

    fn transport_timers(&mut self, now: Instant) {
        let mut offers = Vec::new();
        let mut failed = Vec::new();
        let mut neg_failed = Vec::new();
        let mut tcp_failed = Vec::new();
        for t in self.transports.values_mut() {
            if let Some(pending) = t.recovery_pending
                && now >= pending.deadline
            {
                t.recovery_pending = None;
                t.failed = false; // emit a current-epoch failure even if old ICE had already failed
                failed.push(t.id());
                continue;
            }
            if t.post_ice_deadline.is_some_and(|deadline| now >= deadline) {
                t.post_ice_deadline = None;
                if !t.failed && t.recovery_pending.is_none() && !t.fully_established() {
                    failed.push(t.id());
                    continue;
                }
            }
            if t.recovery_pending.is_none()
                && t.tcp_ice_deadline.is_some_and(|deadline| deadline <= now)
            {
                t.tcp_ice_deadline = None;
                if !t.failed && t.rtc.ice_connection_state() == str0m::IceConnectionState::Checking
                {
                    t.failed = true;
                    tcp_failed.push((t.spec.participant.clone(), t.id()));
                }
            }
            if t.debounce_at.is_some_and(|d| d <= now) {
                t.debounce_at = None;
                // Count the request even when an outstanding answer forces
                // Retry. Sending that retry later does not reset the window.
                t.last_negotiation = Some(now);
                offers.push(t.id());
            }
            if t.neg != NegState::Idle
                && !t.negotiation_failed
                && t.answer_deadline.is_some_and(|d| d <= now)
            {
                t.answer_deadline = None;
                // Only a connected PC escalates (transport.go: negotiation timeout
                // while connected → full reconnect).
                if t.connected && t.disconnected_since.is_none() {
                    t.negotiation_failed = true;
                    neg_failed.push((t.spec.participant.clone(), t.recovery_epoch));
                }
            }
            if Self::next_initial_ice_check(t).is_some_and(|check| now >= check) {
                if t.ice_checking_since
                    .is_some_and(|at| now > at + crate::ice_fallback::SOURCE_ICE_FAILED_TOTAL)
                {
                    failed.push(t.id());
                    continue;
                }
                // The pinned ICE loop restarts its timer after it contacts
                // candidates. A delayed wake shifts only this PC's cadence.
                t.ice_next_check_at = Some(now + crate::ice_fallback::SOURCE_ICE_CHECK_INTERVAL);
            }
            // No more ICE consent arrives after a remote close: the source ICE
            // failure follows 15s later even without a selected-pair deadline.
            if !t.failed
                && t.recovery_pending.is_none()
                && t.remote_closed_at
                    .is_some_and(|at| now >= at + crate::ice_fallback::SOURCE_ICE_FAILED_TOTAL)
            {
                failed.push(t.id());
                continue;
            }
            let selected_deadline = Self::selected_ice_failure_deadline(t);
            if !t.failed
                && !Self::selected_ice_restart_pending(t)
                && selected_deadline.map_or_else(
                    || {
                        t.disconnected_since
                            .is_some_and(|s| now.saturating_duration_since(s) >= DISCONNECT_TIMEOUT)
                    },
                    |deadline| now >= deadline,
                )
            {
                failed.push(t.id());
            }
        }
        for (participant, transport) in tcp_failed {
            self.events.push(MediaEvent::IceTcpConnectTimedOut {
                participant,
                transport,
                recovery_epoch: self
                    .transports
                    .get(&transport)
                    .map_or(0, |t| t.recovery_epoch),
            });
        }
        for (p, recovery_epoch) in neg_failed {
            self.events.push(MediaEvent::NegotiationFailed {
                participant: p,
                recovery_epoch,
            });
        }
        for tid in failed {
            self.fail_transport(tid, "ice-timeout");
        }
        for tid in offers {
            self.create_offer(tid, now);
        }
        self.run(now);
    }

    fn close_transport(&mut self, tid: TransportId, now: Instant) {
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        if let Some(remote) = &mut t.remote_feedback {
            remote.close_interceptor();
        }
        if t.rtc.is_alive() {
            // Starts the local shutdown (RTCP BYE, SCTP shutdown, DTLS close_notify).
            if let Err(e) = t.rtc.close() {
                tracing::debug!(transport = %tid, error = %e, "rtc close failed");
                t.rtc.disconnect();
            }
        }
        self.drive(tid, now);
        // Events from the closing drain belong to a transport that is going away.
        self.queue.retain(|(t, _)| *t != tid);
        self.dirty.retain(|t| *t != tid);
        self.retire_transport_traffic(tid, now);
        let Some(t) = self.transports.remove(&tid) else {
            return;
        };
        self.retired_media_traffic += t.rtc.media_traffic_stats();
        self.retired_fec += t.fec_counters();
        if let Some(list) = self.participants.get_mut(&t.spec.participant) {
            list.retain(|x| *x != tid);
            if list.is_empty() {
                self.participants.remove(&t.spec.participant);
            }
        }
        // Up tracks stay (the room unpublishes them) but stop receiving media.
        self.up_by_mid.retain(|(t, _), _| *t != tid);
        // Down tracks on this transport become pending for a future transport.
        let detached: Vec<usize> = self
            .downs
            .iter()
            .filter(|(_, d)| d.transport == Some(tid))
            .map(|(i, _)| i)
            .collect();
        self.down_by_mid.retain(|(t, _), _| *t != tid);
        for di in detached {
            if self.downs.get(di).is_some_and(|d| d.close_deadline.is_some()) {
                self.remove_down(di, now);
                continue;
            }
            if let Some(d) = self.downs.get_mut(di) {
                d.transport = None;
                d.mid = None;
                d.negotiated = false;
                d.bound_emitted = false;
                d.reset_report_source(None);
                d.last_pt = None;
                // A replacement subscriber transport binds a new RTP sender.
                d.reset_sender_clock();
                d.startup_next = None;
                d.startup_left = None;
                d.silence_next = None;
                d.silence_left = 0;
                d.stop_forwarding();
            }
        }
    }

    fn remove_participant(&mut self, p: &ParticipantSid, now: Instant) {
        for tid in self.transports_of(p) {
            self.close_transport(tid, now);
        }
        let downs: Vec<usize> = self
            .downs
            .iter()
            .filter(|(_, d)| &d.spec.subscriber == p)
            .map(|(i, _)| i)
            .collect();
        for di in downs {
            self.remove_down(di, now);
        }
        let ups: Vec<TrackSid> = self
            .ups
            .iter()
            .filter(|(_, u)| &u.publisher == p)
            .map(|(_, u)| u.sid.clone())
            .collect();
        for sid in ups {
            self.unpublish(&sid, now);
        }
    }
}

impl MediaEngine {
    /// Native RawPacket::RtpRx is emitted only after SRTP authentication and
    /// padding validation, before depacketizer/full-frame assembly.
    fn observe_publication_rtp(
        &mut self,
        tid: TransportId,
        header: &str0m::rtp::RtpHeader,
        _payload: &[u8],
    ) {
        let Some(t) = self.transports.get_mut(&tid).filter(|t| t.receives_media()) else {
            return;
        };
        // Chromium can announce the repair RID on authenticated padding
        // well after the primary stream was registered.
        if let (Some(mid), Some(rid)) = (header.ext_vals.mid, header.ext_vals.rid_repair)
            && header.ext_vals.rid.is_none()
            && let Some(stream) = t.rtc.direct_api().stream_rx_by_mid(mid, Some(rid))
            && stream.rtx() == Some(header.ssrc)
        {
            let primary = *stream.ssrc();
            if !t.remote_info.get(&mid).is_some_and(|info| info.accepts_source(primary, Some(rid))) {
                return;
            }
            let repair = *header.ssrc;
            if let Some(proof) = t.publication_rtp.get_mut(&mid)
                && t.remote_info.get(&mid).is_some_and(|info| proof.matches_receiver(info))
            {
                proof.remember_repair(rid, primary, repair);
            }
            if let Some(up) = self.up_by_mid.get(&(tid, mid))
                .and_then(|ui| self.ups.get_mut(*ui))
                .filter(|up| !up.stopped_reported)
                && up.observe_repair(primary, repair, &rid)
            {
                self.events.push(MediaEvent::LayerRepairBound {
                    participant: t.spec.participant.clone(),
                    transport: tid,
                    track_sid: up.sid.clone(),
                    primary,
                    repair,
                    rid: rid.to_string(),
                });
            }
            return;
        }
        let receiver = {
            let mut direct = t.rtc.direct_api();
            direct.stream_rx(&header.ssrc).map(|stream| {
                (
                    stream.mid(),
                    stream.rid().map(|rid| {
                        (
                            rid,
                            *stream.ssrc(),
                            stream.rtx().map(|ssrc| *ssrc).unwrap_or(0),
                        )
                    }),
                )
            })
        };
        let Some((mid, receiver)) = receiver else {
            return;
        }; // RTX SSRC does not resolve as primary.
        // An audio publication is identified by its receiver, never by the type of the packet that
        // arrived on it (Go wraps the track in `sfu.NewTrackRemoteFromSdp`, so the codec it stamps is
        // the receiver's first preference: `participant.go:2405-2415, 2425, 3525-3529`). A video
        // publication is the opposite case: Go fires the track on the packet and reads the codec of
        // its payload type (`checkAndUpdateTrack`, webrtc-pion track_remote.go:173-190, reached by the
        // peek at `peerconnection.go:1427`). str0m folds an RFC 2198 chain type onto its primary
        // codec's params, so no `pt()`-only lookup can name a chain type - which is precisely why the
        // audio figure is not taken from the payload params at all.
        let mime = match t.audio_receiver_codec(mid) {
            Some(identity) => identity,
            None => {
                // BUNDLE shares a codec table across MIDs. Only this receiver's
                // negotiated primary video PT can establish its publication.
                let Some(media) = t.rtc.media(mid) else {
                    return;
                };
                if media.kind() != str0m::media::MediaKind::Video
                    || media.disabled()
                    || !media.direction().is_receiving()
                    || !media.remote_pts().contains(&header.payload_type)
                {
                    return;
                }
                let Some(params) = t
                    .rtc
                    .codec_config()
                    .params()
                    .iter()
                    .find(|p| p.pt() == header.payload_type && p.spec().codec.is_video())
                else {
                    return;
                };
                codecs::mime_of(params.spec().codec)
            }
        };
        if mime.is_empty() {
            return;
        } // RTX/FEC/unknown PT is not a negotiated codec.
        let Some(info) = t.remote_info.get(&mid) else {
            return;
        };
        if !info.accepts_source(*header.ssrc, receiver.map(|(rid, _, _)| rid)) {
            // A native stream's MID can survive a publication replacement.
            // Only the current declared source can complete that publication.
            return;
        }
        let cid = info.msid_track_id.clone();
        if let Some(old) = t.publication_rtp.get_mut(&mid)
            && old.cid == cid
            && (old.payload_type != 0 || *header.payload_type == 0)
        {
            // Go binds each simulcast receiver at OnTrack, even if its first
            // packet is only a fragment. Keep the first SSRC for each RID.
            let (Some(first), Some(layer)) = (old.receiver, receiver) else {
                return;
            };
            if first.0 == layer.0
                || old.siblings.len() >= 2
                || old.siblings.iter().any(|r| r.0 == layer.0)
                || !old.mime.eq_ignore_ascii_case(mime)
            {
                return;
            }
            old.siblings.push(layer);
        } else {
            t.publication_rtp.insert(
                mid,
                crate::transport::PublicationRtp {
                    cid,
                    ssrc: *header.ssrc,
                    mime: mime.to_owned(),
                    payload_type: *header.payload_type,
                    receiver,
                    siblings: Vec::new(),
                },
            );
        }
        if let Some(up) = self
            .up_by_mid
            .get(&(tid, mid))
            .and_then(|ui| self.ups.get_mut(*ui))
            .filter(|up| !up.stopped_reported)
        {
            let receiver_layers = up.publication_receiver_layers(mime, receiver, *header.ssrc);
            self.events.push(MediaEvent::PublicationRtpRegistered {
                participant: t.spec.participant.clone(),
                transport: tid,
                track_sid: up.sid.clone(),
                mime_type: mime.into(),
                payload_type: *header.payload_type,
                receiver_layers,
            });
        }
    }

    /// Retain the authenticated RFC 2198 block of a publisher's RED-wrapped audio
    /// packet so a subscriber can be served the published redundancy verbatim
    /// instead of a re-synthesized chain (Go's wrapped receiver forwards as received).
    ///
    /// Frame mode narrows the payload to the primary codec before `MediaData` is
    /// emitted, and the raw event is pushed ahead of that unwrap, so the block is
    /// read back through the sequence range of the frame the depacketizer produced.
    /// Timestamp alone is not the validity condition: a packet the unwrap refused can
    /// share one with a frame, and a retransmission carries the same timestamp twice.
    fn note_wire_red_chain(
        &mut self,
        tid: TransportId,
        header: &str0m::rtp::RtpHeader,
        payload: &[u8],
    ) {
        let Some(t) = self.transports.get_mut(&tid).filter(|t| t.receives_media()) else {
            return;
        };
        let red_pt = header.payload_type;
        // Not the RED type of a negotiated audio codec (RTX, video RED, unknown PT).
        if !t
            .rtc
            .codec_config()
            .params()
            .iter()
            .any(|p| p.red() == Some(red_pt) && p.spec().codec.kind().is_audio())
        {
            return;
        }
        let mut direct = t.rtc.direct_api();
        let Some(mid) = direct.stream_rx(&header.ssrc).map(|stream| stream.mid()) else {
            return;
        };
        if let Some(info) = t.remote_info.get(&mid)
            && info
                .primary_ssrcs
                .as_ref()
                .is_some_and(|sources| !sources.contains(&*header.ssrc))
        {
            // A native stream's MID can survive a publication replacement, but only
            // the current declared source describes what that publication sent.
            return;
        }
        if let Some(up) = self
            .up_by_mid
            .get(&(tid, mid))
            .and_then(|ui| self.ups.get_mut(*ui))
            .filter(|up| !up.stopped_reported)
        {
            up.note_red_chain(header.timestamp, header.sequence_number, payload);
        }
    }

    fn record_one_shot_rtp(
        &mut self,
        tid: TransportId,
        header: str0m::rtp::RtpHeader,
        payload: &[u8],
    ) {
        let Some(t) = self.transports.get_mut(&tid).filter(|t| t.spec.one_shot) else {
            return;
        };
        let Some(auth_tag_len) = t.rtc.receive_srtp_auth_tag_len() else {
            return;
        };
        let mut direct = t.rtc.direct_api();
        let mapping = direct
            .stream_rx(&header.ssrc)
            .map(|stream| (stream.mid(), stream.ssrc(), false));
        let mapping = mapping.or_else(|| {
            self.ups
                .iter()
                .filter(|(_, u)| u.transport == tid)
                .find_map(|(_, u)| {
                    let rids: Vec<_> = if u.sdp_rids.is_empty() {
                        vec![None]
                    } else {
                        u.sdp_rids
                            .iter()
                            .map(|s| Some(str0m::media::Rid::from(s.as_str())))
                            .collect()
                    };
                    rids.into_iter().find_map(|rid| {
                        direct.stream_rx_by_mid(u.mid, rid).and_then(|stream| {
                            if stream.rtx() == Some(header.ssrc) {
                                Some((stream.mid(), stream.ssrc(), true))
                            } else {
                                None
                            }
                        })
                    })
                })
        });
        let Some((_mid, main, repair)) = mapping else {
            return;
        };
        let sequence = if repair {
            let Some(prefix) = payload.get(..2) else {
                return;
            };
            u16::from_be_bytes(prefix.try_into().unwrap())
        } else {
            header.sequence_number
        };
        t.ingress_metrics
            .received(crate::ingress_metrics::AuthenticatedRtp {
                mid: _mid.to_string(),
                outer_ssrc: *header.ssrc,
                outer_seq: header.sequence_number,
                main_ssrc: *main,
                sequence,
                header_len: header.header_len,
                payload_len: payload.len(),
                auth_tag_len,
                repair,
            });
    }
    pub fn published_average_bitrate(&mut self, track: &TrackSid, now: Instant) -> u32 {
        let Some(up) = self.up_by_sid.get(track).and_then(|ui| self.ups.get(*ui)) else {
            return 0;
        };
        self.transports
            .get(&up.transport)
            .map_or(0, |t| t.ingress_metrics.bitrate(&up.mid.to_string(), now))
    }
}

// Fixed RTCConfig tests signed >0 before Go's uint32 conversion. In particular,
// 2^32 is positive yet converts to zero (default), not a clamped maximum.
fn positive_sctp_u32(value: i64) -> u32 {
    if value > 0 { value as u32 } else { 0 }
}
