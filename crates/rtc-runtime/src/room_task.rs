//! The room task: owns one [`Room`] and its [`MediaEngine`], executes effects and
//! drives media I/O and timers. Everything that touches the forwarding graph runs
//! here, sequentially (§4.4: single owner per room, no global locks).

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rtc_core::config::ServerConfig;
use rtc_core::events::{EngineEvent, EventSink, RoomEndReason};
use rtc_core::ids::*;
use rtc_core::media_api::{DataKind, MediaCommand, MediaEvent};
use rtc_core::model::*;
use rtc_core::room::{Effect, OpError, Room};
use rtc_core::session::{
    CandidateInit, JoinError, JoinParams, SessionOutput, SessionRequest, SignalEvent, SignalTarget,
};
use rtc_media::{Datagram, IceCredentials, MediaEngine, MediaEngineConfig, PacketOut, Proto};
use tokio::sync::{mpsc, oneshot, watch};
use tracing::Instrument;

use crate::api::{
    AgentDispatchOptions, AgentDispatchRecord, AgentJobRecord, ApiError, ParticipantUpdate,
    SessionHandle,
};
use crate::net::{
    InboundPacket, LocalCandidate as NetCandidate, NetProto, NetRouter, NetSender, SrflxGather,
    mdns,
};

/// Control inbox depth per room.
pub(crate) const ROOM_INBOX: usize = 1024;
/// Media packets queued towards one room before the socket readers drop.
pub(crate) const ROOM_PACKET_QUEUE: usize = 8192;
/// Signal messages queued towards one session; a slower client is disconnected.
const SESSION_QUEUE: usize = 1024;
/// Packets processed per wakeup before checking other inputs.
const PACKET_BATCH: usize = 256;
/// Diagnostic threshold for `slow media loop iteration` (debug level).
const SLOW_ITERATION: std::time::Duration = std::time::Duration::from_millis(15);
const IDLE_CHECK: Duration = Duration::from_secs(1);
/// Upper bound for one sleep so stats snapshots stay fresh.
const MAX_SLEEP: Duration = Duration::from_millis(500);

pub(crate) enum ApiCall {
    GetRoomInfo(oneshot::Sender<RoomInfo>),
    /// One owner-turn view; never the API participant-store cache.
    GetDebugRoom(oneshot::Sender<rtc_core::room::DebugRoomSnapshot>),
    PublishedMedia {
        identity: Identity,
        sid: ParticipantSid,
        reply: oneshot::Sender<Result<Vec<rtc_core::media_api::PublishedMediaState>, ApiError>>,
    },
    ListParticipants(oneshot::Sender<Vec<ParticipantInfo>>),
    ListStoredParticipants(oneshot::Sender<Vec<ParticipantInfo>>),
    GetStoredParticipant(Identity, oneshot::Sender<Result<ParticipantInfo, OpError>>),
    GetParticipant(Identity, oneshot::Sender<Result<ParticipantInfo, OpError>>),
    SendRpc(ParticipantSid, Vec<u8>, oneshot::Sender<bool>),
    RpcParticipant(
        Identity,
        oneshot::Sender<Result<(ParticipantSid, u32), OpError>>,
    ),
    RemoveParticipant(Identity, oneshot::Sender<Result<(), OpError>>),
    MuteTrack {
        identity: Identity,
        track: TrackSid,
        muted: bool,
        reply: oneshot::Sender<Result<Option<TrackInfo>, OpError>>,
    },
    UpdateParticipant {
        identity: Identity,
        update: ParticipantUpdate,
        reply: oneshot::Sender<Result<ParticipantInfo, OpError>>,
    },
    UpdateSubscriptions {
        identity: Identity,
        track_sids: Vec<TrackSid>,
        subscribe: bool,
        reply: oneshot::Sender<Result<(), OpError>>,
    },
    SendData {
        kind: DataKind,
        payload: Vec<u8>,
        destination_identities: Vec<Identity>,
        destination_sids: Vec<ParticipantSid>,
        nonce: Vec<u8>,
        reply: oneshot::Sender<()>,
    },
    UpdateMetadata(String, oneshot::Sender<RoomInfo>),
    PrepareAgentDispatch(
        AgentDispatchOptions,
        oneshot::Sender<Result<AgentDispatchRecord, ApiError>>,
    ),
    CommitAgentDispatch(
        AgentDispatchRecord,
        oneshot::Sender<Result<Option<String>, ApiError>>,
    ),
    CreateAgentDispatch(
        AgentDispatchOptions,
        oneshot::Sender<Result<AgentDispatchRecord, ApiError>>,
    ),
    ListAgentDispatches(Option<String>, oneshot::Sender<Vec<AgentDispatchRecord>>),
    AgentParticipantScope {
        room_sid: RoomSid,
        identity: Identity,
        reply: oneshot::Sender<Result<crate::api::AgentParticipantLookup, ApiError>>,
    },
    RemoveAgentParticipant {
        room_sid: RoomSid,
        identity: Identity,
        participant_sid: ParticipantSid,
        retired_signal_generation: Option<SessionGeneration>,
        reply: oneshot::Sender<Result<bool, ApiError>>,
    },
    CommitAgentJob {
        launch_id: Option<u64>,
        room_sid: RoomSid,
        job: Box<crate::api::AgentJobRecord>,
        reply: oneshot::Sender<Result<usize, ApiError>>,
    },
    DeleteAgentDispatch(
        String,
        oneshot::Sender<Result<AgentDispatchRecord, ApiError>>,
    ),
    /// The bridge reports one launch's single terminal outcome — success, launch
    /// failure, cancellation, no worker group, or dropped at the bridge. Clears
    /// the actor's in-flight registration so the dispatch can finish or a deferred
    /// delete can complete. Fire-and-forget: no reply channel.
    AgentLaunchSettled {
        room_sid: RoomSid,
        dispatch_id: String,
        launch_id: u64,
    },
}

pub(crate) enum RoomInput {
    ResolvedMdns {
        sid: ParticipantSid,
        generation: SessionGeneration,
        candidate: CandidateInit,
        target: SignalTarget,
        ticket: Option<(TransportId, u64)>,
    },
    NamedSubscriptionsPrepared {
        sid: ParticipantSid,
        generation: SessionGeneration,
        targets: Vec<rtc_core::session::NamedSubscription>,
        reply: oneshot::Sender<bool>,
    },
    ApplySessionRequest {
        sid: ParticipantSid,
        generation: SessionGeneration,
        request: SessionRequest,
        reply: oneshot::Sender<bool>,
    },

    Join {
        params: Box<JoinParams>,
        session_started_at: Instant,
        reply: oneshot::Sender<Result<SessionHandle, JoinError>>,
    },
    Request {
        sid: ParticipantSid,
        generation: SessionGeneration,
        request: SessionRequest,
    },
    SignalClosed {
        sid: ParticipantSid,
        generation: SessionGeneration,
    },
    Api(ApiCall),
    Close(RoomEndReason),
}

/// Live snapshot shared with the manager for listing and stats.
#[derive(Clone, Debug)]
pub(crate) struct RoomSnapshot {
    pub info: RoomInfo,
    /// The room object the durable record holds: the last publication, which is what every upstream
    /// `StoreRoom` was handed (`roommanager.go:608`, `:621`, `:715-717` via `room.go:324-326`). Written
    /// from `Room::published_room`, never from a derive, so `ListRooms` moves with a publication.
    pub stored: RoomInfo,
    pub participants: u32,
    pub tracks_in: u32,
    pub tracks_out: u32,
    pub tracks_in_kinds: rtc_core::model::TrackKindTally,
    pub tracks_out_kinds: rtc_core::model::TrackKindTally,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub packets_in: u64,
    pub packets_out: u64,
    pub nacks_incoming: u64,
    pub nacks_outgoing: u64,
    pub retransmit_bytes_out: u64,
    pub retransmit_packets_out: u64,
    /// Cumulative FlexFEC counters of this room's transports, for the node's
    /// `livekit_fec_*` families.
    pub fec: rtc_media::FecCounters,
    /// Cumulative `livekit_rtx_capped_total{kind}` children for this room's senders.
    pub rtx_capped_audio: u64,
    pub rtx_capped_video: u64,
    /// Live `livekit_track_packet_trailer_total` and its `feature` children of this room's
    /// published video tracks.
    pub packet_trailers: rtc_core::model::PacketTrailerTally,
    pub estimated_capacity_bps: u64,
    pub allocated_bps: u64,
    pub allocation_overshoot_bps: u64,
    pub paused_video_tracks: u64,
    pub probe_attempts: u64,
    pub probe_successes: u64,
    pub probe_failures: u64,
    pub congestion_events: u64,
}

pub(crate) type SharedSnapshot = Arc<Mutex<RoomSnapshot>>;

struct NetOut(NetSender);

impl PacketOut for NetOut {
    fn for_transport(&self, transport: TransportId) -> Option<Box<dyn PacketOut>> {
        self.0
            .for_transport(transport)
            .map(|sender| Box::new(OwnedNetOut(sender)) as Box<dyn PacketOut>)
    }

    fn send(
        &self,
        proto: Proto,
        source: std::net::SocketAddr,
        destination: std::net::SocketAddr,
        data: &[u8],
    ) {
        self.try_send(proto, source, destination, data);
    }

    fn try_send(
        &self,
        proto: Proto,
        source: std::net::SocketAddr,
        destination: std::net::SocketAddr,
        data: &[u8],
    ) -> bool {
        let proto = match proto {
            Proto::Udp => NetProto::Udp,
            Proto::Tcp => NetProto::Tcp,
        };
        self.0.try_send(proto, source, destination, data)
    }
}

struct OwnedNetOut(crate::net::OwnedNetSender);
impl PacketOut for OwnedNetOut {
    fn send(
        &self,
        proto: Proto,
        source: std::net::SocketAddr,
        destination: std::net::SocketAddr,
        data: &[u8],
    ) {
        self.try_send(proto, source, destination, data);
    }

    fn try_send(
        &self,
        proto: Proto,
        source: std::net::SocketAddr,
        destination: std::net::SocketAddr,
        data: &[u8],
    ) -> bool {
        let proto = match proto {
            Proto::Udp => NetProto::Udp,
            Proto::Tcp => NetProto::Tcp,
        };
        self.0.try_send(proto, source, destination, data)
    }
}

struct Session {
    one_shot: bool,
    generation: SessionGeneration,
    tx: mpsc::Sender<SessionOutput>,
}

/// Remote mDNS candidate handling (`rtc.use_mdns`).
///
/// Upstream turns pion's mDNS off when the flag is unset and drops remote
/// `.local`/`.invalid` candidates at the peer-connection boundary
/// (`pkg/rtc/transport.go:2494`/`:2566`); when set, pion runs in `QueryOnly`
/// mode and resolves remote `.local` candidates before using them
/// (`livekit-ice/agent.go:1048`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MdnsPolicy {
    /// Discard remote mDNS candidates.
    Disabled,
    /// Resolve `.local` candidates and accept them.
    Accept,
}

impl MdnsPolicy {
    fn from_config(use_mdns: bool) -> Self {
        if use_mdns {
            MdnsPolicy::Accept
        } else {
            MdnsPolicy::Disabled
        }
    }
}

struct OwnerLifecycle {
    admitted_revision: Option<u64>,
    service: Arc<dyn crate::RoomOwnerLifecycle>,
    owner: crate::RoomOwnerHandle,
    ready: crate::manager::OwnerReadySender,
}

struct DrainingDispatch {
    pending: HashSet<u64>,
    record: AgentDispatchRecord,
}

pub(crate) struct RoomTask {
    region: String,
    node_id: String,
    owner_lifecycle: Option<OwnerLifecycle>,
    deferred_joins: Vec<(
        oneshot::Sender<Result<SessionHandle, JoinError>>,
        SessionHandle,
    )>,
    room: Room,
    recording: Option<rtc_core::auto_egress::RecordingLifecycle>,
    recording_executor: Option<Arc<crate::automatic_recording::RecordingExecutor>>,
    engine: MediaEngine,
    net: NetRouter,
    events: Arc<dyn EventSink>,
    idle_hold: Arc<crate::idle_hold::IdleHoldState>,
    sessions: HashMap<ParticipantSid, Session>,
    // Agent cleanup observes actual room signal state, even after the output
    // slot closes but before the matching transport handle reports EOF.
    agent_signal_retirements: HashMap<ParticipantSid, (SessionGeneration, watch::Sender<()>)>,
    // A resumed signal keeps the same participant and departure notification.
    agent_departures: HashMap<ParticipantSid, watch::Sender<()>>,
    agent_admissions: watch::Sender<()>,
    // The task is the sole owner; disposal never survives into a same-name room.
    agent_dispatches: BTreeMap<String, AgentDispatchRecord>,
    /// Snapshot of `limits.max_agent_dispatches_per_room` (SPEC-0079 U1b): the
    /// cap enforced on dynamic dispatch creates. Zero is unlimited.
    max_agent_dispatches_per_room: i64,
    token_revocation_enabled: bool,
    agent_events: crate::api::AgentEventSender,
    agent_publishers: HashSet<ParticipantSid>,
    // Go handleNewJobs binds identity at acceptance, before the agent joins.
    agent_jobs_by_identity: BTreeMap<String, String>,
    agent_outbox: RefCell<VecDeque<crate::api::AgentWorkEvent>>,
    /// Per-dispatch in-flight launch ids, mirroring Go's `agentDispatch.pending`
    /// (`room.go:177`). Registered synchronously at launch emit (only when the
    /// effect is actually queued) and cleared by the bridge's per-launch settle.
    /// A dispatch holding any entry is not finished (`hasPendingJobs`,
    /// `room.go:210`), so the cap cannot evict it.
    agent_inflight: BTreeMap<String, HashSet<u64>>,
    /// Deleted or replaced generations retain only their pending launches
    /// and job order. They are no longer listed or counted for eviction.
    agent_draining: BTreeMap<String, Vec<DrainingDispatch>>,
    /// Monotonic source of [`AgentLaunch::launch_id`](crate::api::AgentLaunch).
    agent_launch_seq: u64,
    inbox_tx: mpsc::Sender<RoomInput>,
    inbox: mpsc::Receiver<RoomInput>,
    packet_tx: mpsc::Sender<InboundPacket>,
    packets: mpsc::Receiver<InboundPacket>,
    snapshot: SharedSnapshot,
    process_stats: Option<crate::process_stats::Reporter>,
    room_deadline: Instant,
    next_idle_check: Instant,
    media_events: Vec<MediaEvent>,
    next_data_completion: u64,
    data_completions: HashMap<u64, oneshot::Sender<()>>,
    ufrag_changes: Vec<(TransportId, String)>,
    srflx_jobs: tokio::task::JoinSet<SrflxGather>,
    mdns: MdnsPolicy,
    mdns_links: Arc<[mdns::Link]>,
    /// Addresses remote mDNS queries are sent to: the mDNS groups in
    /// production. Tests point this at a unicast responder so resolution is
    /// deterministic.
    mdns_targets: Vec<std::net::SocketAddr>,
}

impl RoomTask {
    pub(crate) fn new(
        room: Room,
        cfg: &ServerConfig,
        net: NetRouter,
        events: Arc<dyn EventSink>,
        snapshot: SharedSnapshot,
        inbox_tx: mpsc::Sender<RoomInput>,
        inbox: mpsc::Receiver<RoomInput>,
    ) -> Result<RoomTask, String> {
        // Match sleep_until's monotonic clock; unpaused Tokio wraps std time.
        // Tests can pause both owner and native peer without splitting epochs.
        let now = tokio::time::Instant::now().into_std();
        let mdns_links = if cfg.rtc.use_mdns {
            let binds: Vec<_> = net.config().interfaces.iter().map(|i| i.bind).collect();
            mdns::links(&binds, cfg.rtc.enable_loopback_candidate).into()
        } else {
            Arc::from([])
        };
        let engine_cfg = MediaEngineConfig {
            rtc: cfg.rtc.clone(),
            audio: cfg.audio.clone(),
            video: cfg.video.clone(),
            enabled_codecs: cfg.room.enabled_codecs.clone(),
            playout_delay: room.playout_delay(),
            sif_trailer: room.sif_trailer().to_vec(),
        };
        let engine = MediaEngine::new(engine_cfg, Box::new(NetOut(net.sender())), now)
            .map_err(|e| e.to_string())?
            .with_user_payload_decoder(room.user_payload_decoder())
            .with_allocator_estimate_clock(|| tokio::time::Instant::now().into_std());
        let (packet_tx, packets) = mpsc::channel(ROOM_PACKET_QUEUE);
        Ok(RoomTask {
            region: cfg.region.clone(),
            node_id: cfg.node_id.clone(),
            owner_lifecycle: None,
            deferred_joins: Vec::new(),
            room,
            recording: None,
            recording_executor: None,
            engine,
            net,
            events,
            idle_hold: Arc::new(crate::idle_hold::IdleHoldState::default()),
            sessions: HashMap::new(),
            agent_signal_retirements: HashMap::new(),
            agent_departures: HashMap::new(),
            agent_admissions: watch::channel(()).0,
            agent_dispatches: BTreeMap::new(),
            max_agent_dispatches_per_room: cfg.limits.max_agent_dispatches_per_room,
            token_revocation_enabled: cfg.token_revocation.enabled,
            agent_events: Arc::new(Mutex::new(None)),
            agent_publishers: HashSet::new(),
            agent_jobs_by_identity: BTreeMap::new(),
            agent_outbox: RefCell::new(VecDeque::new()),
            agent_inflight: BTreeMap::new(),
            agent_draining: BTreeMap::new(),
            agent_launch_seq: 0,
            inbox_tx,
            inbox,
            packet_tx,
            packets,
            snapshot,
            process_stats: None,
            room_deadline: now,
            next_idle_check: now + IDLE_CHECK,
            media_events: Vec::new(),
            next_data_completion: 0,
            data_completions: HashMap::new(),
            ufrag_changes: Vec::new(),
            srflx_jobs: tokio::task::JoinSet::new(),
            mdns_links,
            mdns: MdnsPolicy::from_config(cfg.rtc.use_mdns),
            mdns_targets: mdns::GROUPS.to_vec(),
        })
    }

    pub(crate) fn set_peer_connection_counters(&mut self, counters: Arc<rtc_media::PeerConnectionCounters>) {
        self.engine.set_peer_connection_counters(counters);
    }

    pub(crate) fn set_process_stats(&mut self, reporter: crate::process_stats::Reporter) {
        self.process_stats = Some(reporter);
    }

    pub(crate) fn set_owner_lifecycle(
        &mut self,
        lifecycle: Option<Arc<dyn crate::RoomOwnerLifecycle>>,
        owner: crate::RoomOwnerHandle,
        ready: crate::manager::OwnerReadySender,
    ) {
        self.owner_lifecycle = lifecycle.map(|service| OwnerLifecycle {
            admitted_revision: None,
            service,
            owner,
            ready,
        });
    }

    /// Apply the remote mDNS policy and hand the request to the room.
    ///
    /// Upstream filters and resolves candidate addresses at the peer-connection
    /// boundary (`transport.go:2494`, `:2566`), so the room and media engine only
    /// ever see usable candidates.
    fn dispatch_session_request(
        &mut self,
        sid: ParticipantSid,
        generation: SessionGeneration,
        request: SessionRequest,
        now: Instant,
    ) {
        let Some(request) = self.mdns_filter(&sid, generation, request) else {
            return;
        };
        self.room.handle_request(&sid, generation, request, now);
    }

    fn mdns_filter(
        &mut self,
        sid: &ParticipantSid,
        generation: SessionGeneration,
        request: SessionRequest,
    ) -> Option<SessionRequest> {
        let filter_sdp = |sdp: String, target| {
            // Pion checks the original description before filtering candidates.
            // Keep rejected input intact for the SDK or WHIP rejection path.
            if (!sdp.contains(".local") && !sdp.contains(".invalid"))
                || !rtc_media::remote_sdp_within_limits(&sdp)
            {
                return sdp;
            }
            let (kept, extracted) = mdns::split_sdp_mdns_candidates(&sdp);
            self.forward_mdns_candidates(sid, generation, extracted, target, None);
            kept
        };
        match request {
            SessionRequest::Offer { sdp, id } => Some(SessionRequest::Offer {
                sdp: filter_sdp(sdp, SignalTarget::Publisher),
                id,
            }),
            SessionRequest::Answer { sdp, id } => Some(SessionRequest::Answer {
                sdp: filter_sdp(sdp, SignalTarget::Subscriber),
                id,
            }),
            SessionRequest::PrepareOneShotOffer { sdp, id } => {
                Some(SessionRequest::PrepareOneShotOffer {
                    sdp: filter_sdp(sdp, SignalTarget::Publisher),
                    id,
                })
            }
            SessionRequest::Trickle {
                candidate,
                target,
                last,
            } => {
                if mdns::candidate_address(&candidate.candidate)
                    .is_some_and(|a| mdns::classify(a).is_some())
                {
                    if self.room.participant_generation(sid) != Some(generation) {
                        return None;
                    }
                    if let Some(tid) = self.room.candidate_transport(sid, target)
                        && let Some(epoch) = self.engine.admit_trickle(tid, &candidate.candidate)
                    {
                        let extracted = mdns::ExtractedCandidate {
                            line: candidate.candidate,
                            mid: candidate.sdp_mid,
                            mline: candidate.sdp_mline_index,
                        };
                        self.forward_mdns_candidates(
                            sid,
                            generation,
                            vec![extracted],
                            target,
                            Some((tid, epoch)),
                        );
                    }
                    // Only the original client message refreshes signal activity.
                    Some(SessionRequest::SignalActivity)
                } else {
                    Some(SessionRequest::Trickle {
                        candidate,
                        target,
                        last,
                    })
                }
            }
            other => Some(other),
        }
    }

    /// Accept-and-resolve with mDNS on, drop with it off, mirroring
    /// `IsCandidateMDNS` filtering at the peer-connection boundary.
    fn forward_mdns_candidates(
        &self,
        sid: &ParticipantSid,
        generation: SessionGeneration,
        extracted: Vec<mdns::ExtractedCandidate>,
        target: SignalTarget,
        ticket: Option<(TransportId, u64)>,
    ) {
        // Room::handle_request rejects stale sessions, but DNS work starts
        // before that check. Only the current signal source may trigger it.
        if self.room.participant_generation(sid) != Some(generation) {
            return;
        }
        for candidate in extracted {
            let Some(address) = mdns::candidate_address(&candidate.line) else {
                continue;
            };
            match mdns::classify(address) {
                Some(mdns::MdnsKind::Local) if self.mdns == MdnsPolicy::Accept => {
                    self.spawn_mdns_resolution(sid.clone(), generation, candidate, target, ticket);
                }
                Some(kind) => {
                    // Go `Debugw("ignoring mDNS candidate", ...)`; `.invalid`
                    // names never resolve, so they are dropped for the same
                    // reason they can never produce a valid pair upstream.
                    tracing::debug!(candidate = %candidate.line, kind = ?kind, "ignoring mDNS candidate");
                }
                None => {}
            }
        }
    }

    /// Resolve one `.local` candidate off the room loop, then re-inject it as a
    /// trickle candidate carrying the resolved IP (pion rewrites the candidate
    /// address in `resolveAndAddMulticastCandidate`).
    fn spawn_mdns_resolution(
        &self,
        sid: ParticipantSid,
        generation: SessionGeneration,
        candidate: mdns::ExtractedCandidate,
        target: SignalTarget,
        ticket: Option<(TransportId, u64)>,
    ) {
        let Some(name) = mdns::candidate_address(&candidate.line) else {
            return;
        };
        let name = name.to_string();
        let tx = self.inbox_tx.clone();
        let targets = self.mdns_targets.clone();
        let links = self.mdns_links.clone();
        tokio::spawn(async move {
            let Some(ip) = mdns::resolve_on(&name, mdns::QUERY_TIMEOUT, &targets, &links).await
            else {
                tracing::warn!(name = %name, "failed to discover mDNS candidate");
                return;
            };
            let Some(rewritten) = mdns::rewrite_candidate_address(&candidate.line, &ip.to_string())
            else {
                return;
            };
            let candidate = CandidateInit {
                candidate: rewritten,
                sdp_mid: candidate.mid,
                sdp_mline_index: candidate.mline,
                username_fragment: None,
            };
            let _ = tx
                .send(RoomInput::ResolvedMdns {
                    sid,
                    generation,
                    candidate,
                    target,
                    ticket,
                })
                .await;
        });
    }

    pub(crate) async fn run(self) {
        // Equivalent ownership to LoggerWithRoom(...).WithItemSampler(): one
        // independent sampler per room generation, retained across async polls.
        // No event-field inference: only this explicit logger scope opts in.
        let logger = tracing::info_span!("livekit.room_logger");
        self.run_with_logger().instrument(logger).await;
    }

    async fn run_with_logger(mut self) {
        if let Some(lifecycle) = &self.owner_lifecycle {
            let result = lifecycle.service.opened(lifecycle.owner.clone()).await;
            lifecycle.ready.send_replace(Some(result.clone()));
            if result.is_err() {
                self.events.cancel_room_reservation(&self.room.info());
                lifecycle
                    .service
                    .closed(lifecycle.owner.key().clone(), lifecycle.owner.sid().clone())
                    .await;
                self.inbox.close();
                while let Ok(input) = self.inbox.try_recv() {
                    if let RoomInput::Join { reply, .. } = input {
                        let _ = reply.send(Err(JoinError::RoomClosed));
                    }
                }
                return;
            }
        }

        // Effects of Room::new (room_started).
        self.settle(tokio::time::Instant::now().into_std());
        loop {
            // Guarantee forward progress for control messages even while the
            // packet queue stays ready. Media work remains bounded per wakeup.
            if let Ok(input) = self.inbox.try_recv() {
                self.on_input(input);
            }
            self.refresh_owner_participants().await;
            if self.room.is_closed() {
                break;
            }
            let now = tokio::time::Instant::now().into_std();
            if let Some(due) = self.room.subscription_retry_deadline() {
                self.room_deadline = self.room_deadline.min(due);
            }
            let mut deadline = self
                .room_deadline
                .min(self.next_idle_check)
                .min(now + MAX_SLEEP);
            if let Some(due) = self.room.publisher_flush_deadline() {
                deadline = deadline.min(due);
            }
            if let Some(t) = self.engine.poll_timeout() {
                deadline = deadline.min(t);
            }
            let sleep = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline));

            let agent_sender = self
                .agent_events
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
            let has_agent_work = !self.agent_outbox.borrow().is_empty();
            let woke = std::cell::Cell::new(
                None::<(std::time::Instant, Option<std::time::Instant>, usize)>,
            );
            tokio::select! {
                permit = async { agent_sender.expect("attached sender for queued effects").reserve_owned().await }, if has_agent_work => {
                    match permit {
                        Ok(permit) => { if let Some(event) = self.agent_outbox.get_mut().pop_front() { permit.send(event); } }
                        Err(_) => { self.discard_unsent_agent_work(); }
                    }
                }
                pkt = self.packets.recv() => {
                    let Some(pkt) = pkt else { break };
                    let started = std::time::Instant::now();
                    let oldest = pkt.received_at;
                    self.on_packet(pkt);
                    let mut batch = 1;
                    // Go runs Prober.run independently. A busy packet queue can
                    // span several probe ticks before the next room timeout.
                    let mut probe_at = self.engine.next_probe_wakeup();
                    for _ in 1..PACKET_BATCH {
                        let now = tokio::time::Instant::now().into_std();
                        if now >= deadline || started.elapsed() >= Duration::from_micros(500) {
                            break;
                        }
                        if let Some(at) = probe_at {
                            if now >= at {
                                if self.engine.allocator_ping_due(now) {
                                    break;
                                }
                                self.engine.service_due_probes(now);
                                probe_at = self.engine.next_probe_wakeup();
                            }
                        }
                        match self.packets.try_recv() {
                            Ok(pkt) => { self.on_packet(pkt); batch += 1; }
                            Err(_) => break,
                        }
                    }
                    woke.set(Some((started, Some(oldest), batch)));
                }
                result = self.srflx_jobs.join_next(), if !self.srflx_jobs.is_empty() => {
                    if let Some(Ok(result)) = result
                        && let Some((id, ufrag, candidates)) = self.net.admit_srflx(result)
                    {
                        self.engine.complete_srflx(
                            id, &ufrag, candidates, tokio::time::Instant::now().into_std(),
                        );
                    }
                }
                input = self.inbox.recv() => {
                    let Some(input) = input else { break };
                    self.on_input(input);
                }
                _ = sleep => {}
            }

            let now = tokio::time::Instant::now().into_std();
            self.engine.handle_timeout(now);
            if now >= self.room_deadline {
                self.room_deadline = self.room.tick(now);
            } else {
                // A broadcast may arm a timer between housekeeping ticks.
                // Run only its callback, leaving the periodic deadline intact.
                self.room.flush_due_publisher_updates(now);
            }
            if now >= self.next_idle_check {
                self.next_idle_check = now + IDLE_CHECK;
                if self.room.should_close() {
                    let held = self.idle_hold.clone();
                    held.close_if_unheld(|| self.room.close(RoomEndReason::IdleTimeout, now));
                }
            }
            self.settle(now);
            self.refresh_owner_participants().await;
            self.publish_snapshot();
            if let Some((started, oldest, batch)) = woke.get() {
                // Diagnostic only: a media loop iteration (packet batch plus the
                // following timers) delaying forwarded media past a frame interval.
                let busy = started.elapsed();
                let queued = oldest.map(|at| started.saturating_duration_since(at));
                if busy >= SLOW_ITERATION || queued.is_some_and(|q| q >= SLOW_ITERATION) {
                    tracing::debug!(
                        busy_ms = busy.as_secs_f64() * 1e3,
                        queued_ms = queued.map(|q| q.as_secs_f64() * 1e3),
                        batch,
                        timers_ms = now.elapsed().as_secs_f64() * 1e3,
                        "slow media loop iteration"
                    );
                }
            }

            if self.room.is_closed() {
                break;
            }
        }
        self.shutdown().await;
        self.flush_agent_outbox().await;
    }

    async fn refresh_owner_participants(&mut self) {
        if let Some(lifecycle) = &mut self.owner_lifecycle {
            // Media-only turns should not clone every participant and acquire
            // both RPC topic locks. A join (including resume) still needs an ack.
            let revision = self.room.participant_store_revision();
            if self.deferred_joins.is_empty() && lifecycle.admitted_revision == Some(revision) {
                return;
            }
            let result = lifecycle
                .service
                .participants(
                    lifecycle.owner.clone(),
                    self.room.list_participants_stored(),
                )
                .await;
            if let Err(error) = result {
                tracing::error!(%error, "participant RPC topic admission failed");
                self.room.close(
                    RoomEndReason::Unknown,
                    tokio::time::Instant::now().into_std(),
                );
            } else {
                lifecycle.admitted_revision = Some(revision);
            }
        }
        for (reply, handle) in self.deferred_joins.drain(..) {
            let _ = reply.send(if self.room.is_closed() {
                Err(JoinError::RoomClosed)
            } else {
                Ok(handle)
            });
        }
    }

    fn on_packet(&mut self, pkt: InboundPacket) {
        let proto = match pkt.proto {
            NetProto::Udp => Proto::Udp,
            NetProto::Tcp => Proto::Tcp,
        };
        self.engine.handle_datagram(Datagram {
            transport: pkt.transport,
            proto,
            source: pkt.source,
            destination: pkt.bound,
            data: &pkt.data,
            received_at: pkt.received_at,
        });
        if pkt.proto == NetProto::Udp {
            crate::net::recycle(pkt.data);
        }
    }

    fn on_input(&mut self, input: RoomInput) {
        let now = tokio::time::Instant::now().into_std();
        match input {
            RoomInput::Join {
                params,
                session_started_at,
                reply,
            } => {
                let identity = params.identity.clone();
                let reconnect_reason = params.reconnect_reason;
                // Go retains the published room from before Join for admission analytics.
                let admission_room = self.room.published_room();
                match self
                    .room
                    .join_with_session_start(*params, now, session_started_at)
                {
                    Ok(joined) => {
                        let resumed = joined.resumed;
                        let (tx, rx) = mpsc::channel(SESSION_QUEUE);
                        // Replacing the entry drops the old sender: the previous
                        // signal connection (resume) closes after draining.
                        self.agent_signal_retirements.remove(&joined.sid);
                        self.sessions.insert(
                            joined.sid.clone(),
                            Session {
                                one_shot: joined.one_shot,
                                generation: joined.generation,
                                tx,
                            },
                        );
                        let handle = SessionHandle {
                            client: joined.client,
                            participant_sid: joined.sid,
                            identity,
                            generation: joined.generation,
                            room: self.inbox_tx.clone(),
                            output: rx,
                        };
                        if let Some(recording) = self.recording.as_mut() {
                            recording.registered(
                                self.room.sid(),
                                handle.identity.clone(),
                                handle.participant_sid.clone(),
                            );
                        }
                        // Deliver join effects before the caller starts reading.
                        self.settle(now);
                        if let Ok(participant) = self.room.get_participant(&handle.identity) {
                            if participant.kind == ParticipantKind::Agent {
                                // Closing outgoing signal does not retire the client handle.
                                self.agent_signal_retirements.insert(
                                    handle.participant_sid.clone(),
                                    (handle.generation, watch::channel(()).0),
                                );
                                if !resumed {
                                    self.agent_admissions.send_replace(());
                                }
                            }
                            if resumed {
                                self.events.participant_resumed(
                                    &self.room.published_room(), &participant,
                                    &self.node_id, reconnect_reason,
                                );
                            } else {
                                self.events.participant_admitted(
                                    &admission_room,
                                    &participant,
                                    &handle.client,
                                    &self.region,
                                    &self.node_id,
                                );
                                self.launch_agent_targets(None, Some(participant), 2);
                            }
                        }
                        if self.owner_lifecycle.is_some() {
                            self.deferred_joins.push((reply, handle));
                        } else {
                            let _ = reply.send(Ok(handle));
                        }
                    }
                    Err(e) => {
                        self.settle(now);
                        let _ = reply.send(Err(e));
                    }
                }
            }
            RoomInput::ResolvedMdns {
                sid,
                generation,
                candidate,
                target,
                ticket,
            } => {
                if self.room.participant_generation(&sid) == Some(generation)
                    && let Some(tid) = self.room.candidate_transport(&sid, target)
                {
                    self.engine
                        .apply_resolved_candidate(tid, candidate, ticket, now);
                }
            }
            RoomInput::Request {
                sid,
                generation,
                request,
            } => {
                self.dispatch_session_request(sid, generation, request, now);
            }
            RoomInput::ApplySessionRequest {
                sid,
                generation,
                request,
                reply,
            } => {
                let current = self.room.participant_generation(&sid) == Some(generation);
                if current {
                    self.dispatch_session_request(sid, generation, request, now);
                }
                self.settle(now);
                let _ = reply.send(current);
            }
            RoomInput::NamedSubscriptionsPrepared {
                sid,
                generation,
                targets,
                reply,
            } => {
                let _ = reply.send(
                    self.room
                        .named_subscriptions_prepared(&sid, generation, &targets),
                );
            }
            RoomInput::SignalClosed { sid, generation } => {
                if self
                    .sessions
                    .get(&sid)
                    .is_some_and(|s| s.generation == generation)
                {
                    self.sessions.remove(&sid);
                }
                self.room.signal_closed(&sid, generation, now);
                if self
                    .agent_signal_retirements
                    .get(&sid)
                    .is_some_and(|(captured, _)| *captured == generation)
                {
                    self.agent_signal_retirements.remove(&sid);
                }
            }
            RoomInput::Api(call) => self.on_api(call, now),
            RoomInput::Close(reason) => {
                self.idle_hold.mark_closed();
                self.room.close(reason, now);
            }
        }
    }

    fn on_api(&mut self, call: ApiCall, now: Instant) {
        match call {
            ApiCall::GetDebugRoom(reply) => {
                let mut snapshot = self.room.debug_snapshot();
                snapshot.media = Some(self.engine.debug_snapshot(now));
                let _ = reply.send(snapshot);
            }
            ApiCall::GetRoomInfo(reply) => {
                self.project_directory();
                let _ = reply.send(self.room.info());
            }
            ApiCall::PublishedMedia {
                identity,
                sid,
                reply,
            } => {
                let result = self
                    .room
                    .get_participant(&identity)
                    .map_err(|_| ApiError::NotFound("participant does not exist".into()))
                    .and_then(|p| {
                        if p.sid != sid {
                            return Err(ApiError::NotFound("participant does not exist".into()));
                        }
                        Ok(p.tracks
                            .into_iter()
                            .map(|track| {
                                let average_bitrate =
                                    self.engine.published_average_bitrate(&track.sid, now);
                                rtc_core::media_api::PublishedMediaState {
                                    track,
                                    average_bitrate,
                                }
                            })
                            .collect())
                    });
                self.project_directory();
                let _ = reply.send(result);
            }
            ApiCall::ListStoredParticipants(reply) => {
                self.project_directory();
                let _ = reply.send(self.room.list_participants_stored());
            }
            ApiCall::GetStoredParticipant(identity, reply) => {
                self.project_directory();
                let _ = reply.send(self.room.get_participant_stored(&identity));
            }
            ApiCall::ListParticipants(reply) => {
                self.project_directory();
                let _ = reply.send(self.room.list_participants());
            }
            ApiCall::SendRpc(sid, payload, reply) => {
                let _ = reply.send(self.room.send_rpc_request(sid, payload));
            }
            ApiCall::RpcParticipant(identity, reply) => {
                let _ = reply.send(self.room.rpc_participant(&identity));
            }
            ApiCall::GetParticipant(identity, reply) => {
                self.project_directory();
                let _ = reply.send(self.room.get_participant(&identity));
            }
            ApiCall::RemoveParticipant(identity, reply) => {
                let result = self.room.api_remove_participant(&identity, now);
                self.project_directory();
                let _ = reply.send(result);
            }
            ApiCall::MuteTrack {
                identity,
                track,
                muted,
                reply,
            } => {
                let result = self.room.api_mute_track(&identity, &track, muted, now);
                self.project_directory();
                let _ = reply.send(result);
            }
            ApiCall::UpdateParticipant {
                identity,
                update,
                reply,
            } => {
                let refresh = self.token_revocation_enabled && update.permission.is_some();
                let res = self.room.api_update_participant(
                    &identity,
                    &update.name,
                    &update.metadata,
                    &update.attributes,
                    update.permission,
                    now,
                );
                if refresh && res.is_ok() {
                    self.room.refresh_participant_token(&identity);
                }
                self.project_directory();
                let _ = reply.send(res);
            }
            ApiCall::UpdateSubscriptions {
                identity,
                track_sids,
                subscribe,
                reply,
            } => {
                let result =
                    self.room
                        .api_update_subscriptions(&identity, &track_sids, subscribe, now);
                self.project_directory();
                let _ = reply.send(result);
            }
            ApiCall::SendData {
                kind,
                payload,
                destination_identities,
                destination_sids,
                nonce,
                reply,
            } => {
                let id = self.next_data_completion;
                self.next_data_completion = id
                    .checked_add(1)
                    .expect("data completion identity exhausted");
                self.data_completions.insert(id, reply);
                self.room.api_send_data_tracked(
                    id,
                    kind,
                    payload,
                    &destination_identities,
                    &destination_sids,
                    &nonce,
                );
                self.project_directory();
            }
            ApiCall::UpdateMetadata(metadata, reply) => {
                let result = self.room.api_update_metadata(metadata, now);
                self.project_directory();
                let _ = reply.send(result);
            }
            ApiCall::PrepareAgentDispatch(options, reply) => {
                let result = self
                    .dispatch_eviction(&options.id)
                    .map(|_| self.new_dispatch_record(options));
                let _ = reply.send(result);
            }
            ApiCall::CommitAgentDispatch(record, reply) => {
                let _ = reply.send(self.commit_agent_dispatch(record));
            }
            ApiCall::CreateAgentDispatch(options, reply) => {
                let record = self.new_dispatch_record(options);
                let result = self.commit_agent_dispatch(record.clone()).map(|_| record);
                let _ = reply.send(result);
            }
            ApiCall::AgentParticipantScope {
                room_sid,
                identity,
                reply,
            } => {
                let result = if self.room.is_closed() || self.room.sid() != &room_sid {
                    Err(ApiError::NotFound("room generation changed".into()))
                } else {
                    let scope = self.room.get_participant(&identity).ok().and_then(|p| {
                        if p.kind != ParticipantKind::Agent {
                            return None;
                        }
                        let (generation, _) = self.room.participant_signal_state(&p.sid)?;
                        let session_retirement = self
                            .agent_signal_retirements
                            .get(&p.sid)
                            .filter(|(current, _)| *current == generation)
                            .map(|(_, tx)| tx.subscribe());
                        let job_departure = self.agent_jobs_by_identity.contains_key(&identity.0)
                            .then(|| {
                                self.agent_departures
                                    .entry(p.sid.clone())
                                    .or_insert_with(|| watch::channel(()).0)
                                    .subscribe()
                            });
                        Some(crate::api::AgentParticipantScope {
                            job_departure,
                            participant_sid: p.sid,
                            signal_generation: generation,
                            signal_retired: session_retirement.is_none(),
                            session_retirement,
                        })
                    });
                    Ok(match scope {
                        Some(scope) => crate::api::AgentParticipantLookup::Present(scope),
                        None => crate::api::AgentParticipantLookup::AwaitAdmission(
                            self.agent_admissions.subscribe(),
                        ),
                    })
                };
                self.project_directory();
                let _ = reply.send(result);
            }
            ApiCall::RemoveAgentParticipant {
                room_sid,
                identity,
                participant_sid,
                retired_signal_generation,
                reply,
            } => {
                let result = if self.room.sid() != &room_sid {
                    Err(ApiError::NotFound("room generation changed".into()))
                } else if self
                    .room
                    .get_participant(&identity)
                    .ok()
                    .is_some_and(|p| p.sid == participant_sid)
                {
                    if retired_signal_generation.is_some_and(|generation| {
                        self.room.participant_signal_state(&participant_sid)
                            != Some((generation, false))
                            || self.agent_signal_retirements.contains_key(&participant_sid)
                    }) {
                        Ok(false)
                    } else {
                        self.room
                            .api_remove_participant(&identity, now)
                            .map(|_| true)
                            .map_err(|e| ApiError::Internal(format!("{e:?}")))
                    }
                } else {
                    Err(ApiError::NotFound("participant generation changed".into()))
                };
                self.project_directory();
                let _ = reply.send(result);
            }
            ApiCall::CommitAgentJob {
                launch_id,
                room_sid,
                job,
                reply,
            } => {
                let result = if self.room.is_closed() || self.room.sid() != &room_sid {
                    Err(ApiError::NotFound("room generation changed".into()))
                } else if let Some(position) = self.record_committed_job(*job, launch_id) {
                    Ok(position)
                } else {
                    Err(ApiError::NotFound("dispatch ID not found".into()))
                };
                self.project_directory();
                let _ = reply.send(result);
            }
            ApiCall::ListAgentDispatches(filter, reply) => {
                let records = self
                    .agent_dispatches
                    .values()
                    .filter(|record| filter.as_ref().is_none_or(|id| &record.id == id))
                    .cloned()
                    .collect();
                self.project_directory();
                let _ = reply.send(records);
            }
            ApiCall::DeleteAgentDispatch(id, reply) => {
                let result = self
                    .agent_dispatches
                    .remove(&id)
                    .ok_or_else(|| ApiError::NotFound("dispatch ID not found".into()));
                if let Ok(record) = result.as_ref() {
                    self.emit_agent_work(crate::api::AgentWorkEvent::DeleteDispatch {
                        through_launch_id: self.agent_launch_seq,
                        pending_launches: self.agent_inflight.get(&id).cloned().unwrap_or_default(),
                        job_ids: record.jobs.iter().map(|job| job.id.clone()).collect(),
                        key: self.room.key().clone(),
                        room_sid: self.room.sid().clone(),
                        dispatch_id: id.clone(),
                    });
                    // Align with Go (room.go:921): the dispatch leaves the visible
                    // map immediately and the call returns now, freeing its cap
                    // slot. But an in-flight launch's commit must still find the
                    // record (Go's delete goroutine holds the dispatch object past
                    // removal), so park it for the bridge's settle to drain. Never
                    // block the room loop waiting on the bridge here.
                    self.park_agent_launches(record);
                }
                self.project_directory();
                let _ = reply.send(result);
            }
            ApiCall::AgentLaunchSettled {
                room_sid,
                dispatch_id,
                launch_id,
            } => {
                if self.room.sid() != &room_sid {
                    return;
                }
                self.settle_agent_launch(&dispatch_id, launch_id);
            }
        }
    }

    /// Dynamic CreateDispatch (upstream `room.go` `createAgentDispatch`): once at
    /// the cap, evict the oldest finished dispatch to free its slot; with nothing
    /// finished, reject the create with `ResourceExhausted` and leave the room
    /// untouched. A same-ID create replaces its existing record and never counts
    /// toward the cap. The room-creation path is bounded separately by the
    /// `CreateRoom` request preflight (`limit.max_agent_dispatches_per_room`).
    fn dispatch_eviction(&self, id: &str) -> Result<Option<String>, ApiError> {
        if self.agent_dispatches.contains_key(id)
            || self.agent_dispatch_count_allowed(self.agent_dispatches.len() + 1)
        {
            return Ok(None);
        }
        self.oldest_finished_dispatch_id()
            .map(Some)
            .ok_or_else(|| ApiError::ResourceExhausted("agent dispatch limit exceeded".into()))
    }

    fn commit_agent_dispatch(
        &mut self,
        dispatch: AgentDispatchRecord,
    ) -> Result<Option<String>, ApiError> {
        // A join or publication during persistence can make a candidate busy.
        let evicted = self.dispatch_eviction(&dispatch.id)?;
        if let Some(id) = &evicted {
            let finished = self.agent_dispatches.remove(id).expect("selected finished dispatch");
            self.emit_agent_work(crate::api::AgentWorkEvent::EvictFinishedDispatch {
                job_ids: finished.jobs.into_iter().map(|job| job.id).collect(),
                room_sid: self.room.sid().clone(),
                dispatch_id: id.clone(),
            });
        }
        self.publish_dispatch(&dispatch);
        for participant in self.room.agent_dispatch_targets() {
            if participant.is_publisher {
                self.launch_agent_targets(Some(&dispatch), Some(participant.clone()), 1);
            }
            self.launch_agent_targets(Some(&dispatch), Some(participant), 2);
        }
        self.project_directory();
        Ok(evicted)
    }

    /// Upstream `LimitConfig.CheckAgentDispatchCount`: `0` is unlimited; otherwise
    /// the total including the candidate must fit within the signed limit.
    fn agent_dispatch_count_allowed(&self, count: usize) -> bool {
        self.max_agent_dispatches_per_room == 0
            || count as i64 <= self.max_agent_dispatches_per_room
    }

    /// Oldest finished dispatch by creation time, mirroring
    /// `oldestFinishedAgentDispatchLocked`. The actor is single-threaded, so one
    /// pass under the exclusive borrow is exact where Go re-checks after its store.
    fn oldest_finished_dispatch_id(&self) -> Option<String> {
        self.agent_dispatches
            .values()
            .filter(|record| self.dispatch_is_finished(record))
            .min_by_key(|record| record.created_at_ns)
            .map(|record| record.id.clone())
    }

    /// Upstream `isAgentDispatchFinishedLocked`: finished only once the dispatch has
    /// at least one job, none pending, and every job is a room job (`JT_ROOM` = 0)
    /// that has ended. Only jobs without an agent identity use terminal status. A dispatch with
    /// publisher/participant jobs launches per new participant, so never finishes.
    /// The in-flight set mirrors Go's `hasPendingJobs` (`room.go:210`): an emitted
    /// launch whose terminal result the bridge has not yet reported keeps the
    /// dispatch unfinishable, so the cap cannot evict it out from under the launch.
    fn dispatch_is_finished(&self, record: &AgentDispatchRecord) -> bool {
        !record.jobs.is_empty()
            && self
                .agent_inflight
                .get(&record.id)
                .is_none_or(HashSet::is_empty)
            && record.jobs.iter().all(|job| {
                let Some(state) = &job.state else { return false };
                let identity = &state.participant_identity;
                job.job_type == 0
                    && if identity.is_empty() {
                        matches!(state.status, 2 | 3)
                    } else {
                        self.agent_jobs_by_identity.get(identity) != Some(&job.id)
                    }
            })
    }

    fn park_agent_launches(&mut self, record: &AgentDispatchRecord) {
        if let Some(pending) = self.agent_inflight.remove(&record.id) {
            self.agent_draining.entry(record.id.clone()).or_default().push(DrainingDispatch {
                pending,
                record: record.clone(),
            });
        }
    }

    fn record_committed_job(&mut self, job: AgentJobRecord, launch_id: Option<u64>) -> Option<usize> {
        let id = &job.dispatch_id;
        let current = match launch_id {
            Some(seq) => self.agent_inflight.get(id).is_some_and(|set| set.contains(&seq)),
            None => self.agent_dispatches.contains_key(id),
        };
        let dispatch = if current {
            self.agent_dispatches.get_mut(id)?
        } else {
            let retired = self.agent_draining.get_mut(id)?.iter_mut().rev()
                .find(|old| launch_id.is_none_or(|seq| old.pending.contains(&seq)))?;
            &mut retired.record
        };
        if let Some(position) = dispatch.jobs.iter().position(|old| old.id == job.id) {
            return Some(position);
        }
        if let Some(state) = &job.state
            && !state.participant_identity.is_empty()
        {
            self.agent_jobs_by_identity.insert(state.participant_identity.clone(), job.id.clone());
        }
        let position = dispatch.jobs.len();
        dispatch.jobs.push(job);
        Some(position)
    }

    fn new_dispatch_record(&self, options: AgentDispatchOptions) -> AgentDispatchRecord {
        let created_at_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
            .min(i64::MAX as u128) as i64;
        AgentDispatchRecord {
            jobs: Vec::new(),
            id: options.id,
            agent_name: options.agent_name,
            room: self.room.info().name.0,
            metadata: options.metadata,
            restart_policy: options.restart_policy,
            deployment: options.deployment,
            attributes: options.attributes,
            thread_id: options.thread_id,
            thread_session_channel: options.thread_session_channel,
            created_at_ns,
        }
    }

    fn publish_dispatch(&mut self, dispatch: &AgentDispatchRecord) {
        if let Some(previous) = self.agent_dispatches.insert(dispatch.id.clone(), dispatch.clone()) {
            self.park_agent_launches(&previous);
        }
        self.launch_agent_targets(Some(dispatch), None, 0);
    }

    /// Initializes the new room's internal dispatch configuration exactly once,
    /// before its inbox is served. Empty internal lists mean automatic
    /// unnamed dispatch, not disabling agent discovery.
    pub(crate) async fn initialize_agent_dispatches(
        &mut self,
        agents: Option<&[rtc_core::permission::RoomAgentDispatchOptions]>,
        store: Option<crate::api::InitialDispatchStore>,
    ) {
        debug_assert!(self.agent_dispatches.is_empty());
        let default = [rtc_core::permission::RoomAgentDispatchOptions::default()];
        let agents = agents
            .filter(|agents| !agents.is_empty())
            .unwrap_or(&default);
        for (index, agent) in agents.iter().enumerate() {
            let valid = agent.deployment.len() <= 64
                && agent
                    .deployment
                    .bytes()
                    .all(|byte| byte != b'_' && byte > b' ' && byte != 0x7f);
            if !valid {
                tracing::warn!(
                    agent_index = index,
                    "skipping room agent with invalid deployment"
                );
                continue;
            }
            let dispatch = self.new_dispatch_record(AgentDispatchOptions {
                id: new_sid("AD_"),
                agent_name: agent.agent_name.clone(),
                metadata: agent.metadata.clone(),
                restart_policy: agent.restart_policy,
                deployment: agent.deployment.clone(),
                attributes: agent.attributes.clone(),
                thread_id: agent.thread_id.clone(),
                thread_session_channel: agent.thread_session_channel,
            });
            if let Err(error) = self.dispatch_eviction(&dispatch.id) {
                tracing::warn!(agent_index = index, %error, "skipping room dispatch");
                continue;
            }
            if let Some(save) = &store
                && let Err(error) = save(dispatch.clone()).await
            {
                tracing::warn!(agent_index = index, %error, "could not store room dispatch");
                continue;
            }
            self.agent_dispatches.insert(dispatch.id.clone(), dispatch);
        }
        self.launch_agent_targets(None, None, 0);
    }

    /// Run effects and media events until neither side produces more work.
    fn settle(&mut self, now: Instant) {
        // Bounded to avoid a livelock between room and media on a logic bug.
        for _ in 0..64 {
            let effects = self.room.take_effects();
            let had_effects = !effects.is_empty();
            self.project_directory();
            for effect in effects {
                self.execute(effect, now);
            }
            self.engine.drain_ufrag_changes(&mut self.ufrag_changes);
            for (t, ufrag) in self.ufrag_changes.drain(..) {
                let refresh_dedicated = self.net.uses_dedicated_udp();
                let candidates = self.net.update_ufrag(t, &ufrag, refresh_dedicated);
                self.net.start_srflx(t, &ufrag, false, &mut self.srflx_jobs);
                if refresh_dedicated || self.net.rotates_udp_mux() {
                    self.engine.replace_restarted_udp_host_candidates(
                        t,
                        candidates.into_iter().map(convert_candidate).collect(),
                    );
                    self.engine.complete_one_shot_answer(t, &ufrag, now);
                } else if !candidates.is_empty() {
                    self.engine.add_restarted_udp_candidates(
                        t,
                        candidates.into_iter().map(convert_candidate),
                    );
                }
            }
            self.engine.drain_events(&mut self.media_events);
            let had_events = !self.media_events.is_empty();
            let events = std::mem::take(&mut self.media_events);
            for ev in events {
                if let MediaEvent::DataFanoutCompleted { id } = ev {
                    if let Some(reply) = self.data_completions.remove(&id) {
                        let _ = reply.send(());
                    }
                    continue;
                }
                self.room.handle_media_event(ev, now);
            }
            if !had_effects && !had_events {
                return;
            }
        }
        tracing::warn!(room = %self.room.key().name, "room/media settle did not converge");
    }

    fn execute(&mut self, effect: Effect, now: Instant) {
        match effect {
            Effect::Signal { to, event } => {
                use rtc_media::ServiceOperation as Op;
                let Some(session) = self.sessions.get(&to) else {
                    return;
                };
                // Fixed one-shot source uses a null sink, not an interactive WS queue.
                // Only actual operation answers/errors belong to its owned HTTP adapter.
                // Go still reports a successful join through the null sink.
                if session.one_shot && matches!(event, SignalEvent::Join(_)) {
                    self.engine.record_service_operation(Op::Join);
                    return;
                }
                if session.one_shot
                    && !matches!(
                        event,
                        SignalEvent::Answer { .. } | SignalEvent::RequestResponse { .. }
                    )
                {
                    return;
                }
                let is_answer = matches!(event, SignalEvent::Answer { .. });
                let operation = match &event {
                    SignalEvent::Join(_) => Some((Op::Join, Op::JoinFailed)),
                    SignalEvent::Offer { .. } => Some((Op::Offer, Op::OfferFailed)),
                    SignalEvent::Answer { .. } => Some((Op::Answer, Op::AnswerFailed)),
                    _ => None,
                };
                let failed = session.tx.try_send(SessionOutput::Signal(event)).is_err();
                if let Some((success, failure)) = operation {
                    self.engine.record_service_operation(if failed { failure } else { success });
                }
                if failed {
                    // Slow or gone consumer: drop the signal connection (§4.4).
                    tracing::warn!(participant = %to, "signal queue full or closed, closing session");
                    self.sessions.remove(&to);
                } else if is_answer && let Some(due) = self.room.publisher_answer_sent(&to, now) {
                    self.room_deadline = self.room_deadline.min(due);
                }
            }
            Effect::CloseSignal { to } => {
                if let Some(session) = self.sessions.remove(&to) {
                    // Move the session into a spawned task to ensure the close message is delivered
                    // even if the channel is temporarily full. The session will be dropped after the
                    // send completes or times out.
                    tokio::spawn(async move {
                        let _ = tokio::time::timeout(
                            std::time::Duration::from_secs(2),
                            session.tx.send(SessionOutput::Close),
                        )
                        .await;
                    });
                }
            }
            Effect::TrackPublishRequested(event) => self.events.track_publish_requested(event),
            Effect::TrackPublishedUpdate(event) => self.events.track_published_update(event),
            Effect::MaxSubscribedQuality { event, mime } => {
                self.events.max_subscribed_quality(event, mime);
            }
            Effect::Subscription(event) => self.events.subscription_event(event),
            Effect::MaxLayerChanged(event) => self.events.max_layer_changed(event),
            Effect::TrackMuteChanged(event) => self.events.track_mute_changed(event),
            Effect::Event(ev) => {
                match &ev {
                    EngineEvent::ParticipantJoined { room, participant } => {
                        if let Some((ms, path)) = self.room.participant_connection(&participant.sid, now) {
                            self.events.participant_active(room, participant, ms, path);
                        }
                    }
                    EngineEvent::TrackPublished {
                        room,
                        participant,
                        track,
                    } => {
                        if let (Some(recording), Some(executor)) =
                            (self.recording.as_mut(), self.recording_executor.as_ref())
                        {
                            let actions = recording.published(
                                &room.sid,
                                &participant.identity,
                                &participant.sid,
                                participant.kind,
                                track.sid.clone(),
                                matches!(track.kind, rtc_core::model::TrackKind::Audio),
                            );
                            executor.submit_publication(room, actions.into_iter());
                        }
                        // TrackPublished carries a minimal webhook participant. Go
                        // launchTargetAgents sends the full publisher snapshot.
                        // Never attach a replacement session to an old event.
                        if !self.agent_publishers.contains(&participant.sid)
                            && let Ok(publisher) = self.room.get_participant(&participant.identity)
                            && publisher.sid == participant.sid
                        {
                            self.agent_publishers.insert(publisher.sid.clone());
                            self.launch_agent_targets(None, Some(publisher), 1);
                        }
                    }
                    EngineEvent::ParticipantLeft {
                        participant,
                        reason,
                        ..
                    }
                    | EngineEvent::ParticipantConnectionAborted {
                        participant,
                        reason,
                        ..
                    } => {
                        if let Some(recording) = self.recording.as_mut() {
                            recording.left(
                                self.room.sid(),
                                &participant.identity,
                                &participant.sid,
                                *reason == rtc_core::model::DisconnectReason::DuplicateIdentity,
                            );
                        }
                        self.agent_signal_retirements.remove(&participant.sid);
                        self.agent_departures.remove(&participant.sid);
                        self.agent_publishers.remove(&participant.sid);
                        if let Some(job_id) =
                            self.agent_jobs_by_identity.remove(&participant.identity.0)
                        {
                            self.emit_agent_work(crate::api::AgentWorkEvent::ParticipantLeft {
                                key: self.room.key().clone(),
                                room_sid: self.room.sid().clone(),
                                job_id,
                                identity: participant.identity.clone(),
                            });
                        }
                    }
                    EngineEvent::RoomFinished { room, .. } => {
                        if let Some(recording) = self.recording.as_mut() {
                            recording.closed(&room.sid);
                        }
                        self.emit_agent_work(crate::api::AgentWorkEvent::RoomClosed {
                            key: self.room.key().clone(),
                            room_sid: room.sid.clone(),
                        });
                    }
                    _ => {}
                }
                self.events.emit(ev);
            }
            Effect::Media(cmd) => self.media_command(cmd, now),
        }
    }

    pub(crate) fn set_idle_hold(&mut self, state: Arc<crate::idle_hold::IdleHoldState>) {
        self.idle_hold = state;
    }

    pub(crate) fn initialize_recording(
        &mut self,
        policy: Option<rtc_core::auto_egress::AutomaticRecording>,
        executor: Arc<crate::automatic_recording::RecordingExecutor>,
    ) {
        self.recording = policy.map(|policy| {
            rtc_core::auto_egress::RecordingLifecycle::new(self.room.sid().clone(), policy)
        });
        self.recording_executor = Some(executor);
    }

    pub(crate) fn set_agent_event_sender(&mut self, sender: crate::api::AgentEventSender) {
        self.agent_events = sender;
    }
    fn settle_agent_launch(&mut self, dispatch_id: &str, launch_id: u64) {
        if let Some(pending) = self.agent_inflight.get_mut(dispatch_id)
            && pending.remove(&launch_id)
        {
            if pending.is_empty() {
                self.agent_inflight.remove(dispatch_id);
            }
            return;
        }
        if let Some(retired) = self.agent_draining.get_mut(dispatch_id) {
            retired.retain_mut(|old| {
                old.pending.remove(&launch_id);
                !old.pending.is_empty()
            });
            if retired.is_empty() {
                self.agent_draining.remove(dispatch_id);
            }
        }
    }

    // The bridge cannot acknowledge launches that never left the owner.
    // Already delivered launches still settle through AgentLaunchSettled.
    fn discard_unsent_agent_work(&mut self) {
        tracing::error!("agent bridge closed with unconsumed room work");
        while let Some(event) = self.agent_outbox.get_mut().pop_front() {
            if let crate::api::AgentWorkEvent::Launch(job) = event {
                self.settle_agent_launch(&job.dispatch.id, job.launch_id);
            }
        }
    }

    /// Queue an agent effect. Returns `false` when no bridge is attached, so the
    /// effect is dropped rather than silently lost — callers that registered
    /// in-flight state must only do so on a `true` result (the send-failure case).
    fn emit_agent_work(&self, event: crate::api::AgentWorkEvent) -> bool {
        if self
            .agent_events
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .is_some_and(|sender| !sender.is_closed())
        {
            self.agent_outbox.borrow_mut().push_back(event);
            true
        } else {
            false
        }
    }
    /// A completed owner turn drains before consuming more control input. The
    /// shared bridge channel is bounded; fullness backpressures rather than
    /// silently dropping accepted dispatch effects. No mutex is held across wait.
    async fn flush_agent_outbox(&mut self) {
        let sender = self
            .agent_events
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let Some(sender) = sender else {
            return;
        };
        while !self.agent_outbox.get_mut().is_empty() {
            // Even final teardown must not wait on the bridge while a bridge
            // commit waits on this owner. Keep servicing the owner inbox.
            tokio::select! {
                permit = sender.clone().reserve_owned() => match permit {
                    Ok(permit) => { if let Some(event) = self.agent_outbox.get_mut().pop_front() { permit.send(event); } }
                    Err(_) => { self.discard_unsent_agent_work(); break; }
                },
                input = self.inbox.recv() => { if let Some(input) = input { self.on_input(input); } }
            }
        }
    }
    fn launch_agent_targets(
        &mut self,
        only: Option<&AgentDispatchRecord>,
        participant: Option<ParticipantInfo>,
        job_type: i32,
    ) {
        if participant.as_ref().is_some_and(|p| {
            matches!(p.kind, ParticipantKind::Agent | ParticipantKind::Egress)
                || p.permission.agent
                || p.permission.recorder
        }) {
            return;
        }
        let targets: Vec<AgentDispatchRecord> = only
            .map(|d| vec![d.clone()])
            .unwrap_or_else(|| self.agent_dispatches.values().cloned().collect());
        for dispatch in targets {
            self.agent_launch_seq = self.agent_launch_seq.wrapping_add(1);
            let launch_id = self.agent_launch_seq;
            let emitted = self.emit_agent_work(crate::api::AgentWorkEvent::Launch(Box::new(
                crate::api::AgentLaunch {
                    key: self.room.key().clone(),
                    // Go launchRoomAgents and launchTargetAgents use Room.ToProto()
                    // while the participant snapshot reflects the current publication.
                    room: self.room.published_room(),
                    dispatch: dispatch.clone(),
                    participant: participant.clone(),
                    job_type,
                    launch_id,
                },
            )));
            // Register only when the effect was actually queued. With no bridge
            // attached nothing will ever settle it, so a registration would leak
            // and block the cap forever (the send-failure case).
            if emitted {
                self.agent_inflight
                    .entry(dispatch.id.clone())
                    .or_default()
                    .insert(launch_id);
            }
        }
    }

    fn media_command(&mut self, cmd: MediaCommand, now: Instant) {
        self.engine
            .set_room_participant_count(self.room.participant_count());
        match cmd {
            MediaCommand::CreateTransport(spec) => {
                let creds = IceCredentials::random();
                match self
                    .net
                    .open_transport(spec.id, &creds.ufrag, self.packet_tx.clone())
                {
                    Ok(cands) => {
                        let cands = cands.into_iter().map(convert_candidate).collect();
                        let gather = self.net.server_stun_enabled() && !spec.ice_lite;
                        if gather {
                            self.net
                                .start_srflx(spec.id, &creds.ufrag, true, &mut self.srflx_jobs);
                        }
                        let id = spec.id;
                        let refresh_one_shot = spec.one_shot
                            && (self.net.uses_dedicated_udp() || self.net.rotates_udp_mux());
                        self.engine
                            .create_transport_with_srflx(spec, creds, cands, gather, now);
                        if refresh_one_shot {
                            self.engine.enable_one_shot_host_refresh(id);
                        }
                    }
                    Err(e) => {
                        // Without sockets the participant cannot connect; the join
                        // verification timeout removes it.
                        tracing::error!(error = %e, transport = %spec.id, "could not allocate media sockets");
                    }
                }
            }
            MediaCommand::CloseTransport(id) => {
                self.engine
                    .handle_command(MediaCommand::CloseTransport(id), now);
                self.net.close_transport(id);
            }
            MediaCommand::RemoveParticipant(sid) => {
                let transports = self.engine.transports_of(&sid);
                self.engine
                    .handle_command(MediaCommand::RemoveParticipant(sid), now);
                for t in transports {
                    self.net.close_transport(t);
                }
            }
            other => self.engine.handle_command(other, now),
        }
    }

    /// Publish completed local cached state; this only replaces an in-memory
    /// generation revision, never waits for Redis or consumes a lossy event queue.
    fn project_directory(&self) {
        // Go `Room.ToProto` is a cached proxy read, not an actor request. The record is written
        // from that read, because every `StoreRoom` of a live room passes `room.ToProto()`
        // (`roommanager.go:608`, `:621`, `:714-717`): a count that changed after the last room
        // publication reaches `ListRooms` with the next publication rather than with the next
        // round here. Only the manager's own view stays live; traffic/statistics keep their
        // sampling hook.
        let mut snapshot = self.snapshot.lock().unwrap_or_else(|p| p.into_inner());
        snapshot.info = self.room.info();
        // And the same object the durable projection below is written from, so the profile with no
        // control plane answers `ListRooms` the way the profile with one does -- and the way the
        // baseline's `LocalStore` does without a broker (`localstore.go:100-110`).
        snapshot.stored = self.room.published_room();
        if self.events.wants_room_projection() {
            self.events.project_room(rtc_core::events::RoomProjection {
                room: self.room.published_room(),
                participants: self.room.list_participants_stored(),
                terminal: self.room.is_closed(),
            });
        }
    }

    fn publish_snapshot(&mut self) {
        let stats = self.engine.stats();
        let (data_bytes_in, data_packets_in) = self.room.data_traffic_in();
        let info = self.room.info();
        let snapshot = RoomSnapshot {
            participants: self.room.participant_count() as u32,
            info,
            stored: self.room.published_room(),
            tracks_in: self.room.published_track_count() as u32,
            tracks_out: stats.subscribed_tracks as u32,
            tracks_in_kinds: self.room.published_track_kinds(),
            tracks_out_kinds: self.engine.subscribed_track_kinds(),
            bytes_in: stats.bytes_in.wrapping_add(data_bytes_in),
            bytes_out: stats.bytes_out,
            packets_in: stats.packets_in.wrapping_add(data_packets_in),
            packets_out: stats.packets_out,
            nacks_incoming: stats.nacks_incoming,
            nacks_outgoing: stats.nacks_outgoing,
            retransmit_bytes_out: stats.retransmit_bytes_out,
            retransmit_packets_out: stats.retransmit_packets_out,
            fec: stats.fec,
            rtx_capped_audio: stats.rtx_capped_audio,
            rtx_capped_video: stats.rtx_capped_video,
            packet_trailers: self.room.packet_trailer_tally(),
            estimated_capacity_bps: stats.estimated_capacity_bps,
            allocated_bps: stats.allocated_bps,
            allocation_overshoot_bps: stats.allocation_overshoot_bps,
            paused_video_tracks: stats.paused_video_tracks as u64,
            probe_attempts: stats.probe_attempts,
            probe_successes: stats.probe_successes,
            probe_failures: stats.probe_failures,
            congestion_events: stats.congestion_events,
        };
        if let Some(reporter) = &mut self.process_stats {
            reporter.sample(&snapshot, self.room.lifecycle_counters());
        }
        self.project_directory();
        *self.snapshot.lock().unwrap_or_else(|p| p.into_inner()) = snapshot;
    }

    async fn shutdown(&mut self) {
        self.idle_hold.mark_closed();
        let now = tokio::time::Instant::now().into_std();
        if !self.room.is_closed() {
            self.room.close(RoomEndReason::Unknown, now);
        }
        // `prometheus.RoomEnded(time.Unix(roomInfo.CreationTime, 0))` runs from the close callback
        // the manager registered (`roommanager.go:731-734`), so the room's lifetime is booked once
        // here even when it never held a participant. The creation time is whole Unix seconds,
        // which is how Go truncates it before the subtraction.
        if let Some(reporter) = &self.process_stats {
            let creation_ns = self
                .room
                .info()
                .creation_time_s
                .saturating_mul(1_000_000_000);
            reporter.record_room_close(
                (rtc_core::util::unix_ns().saturating_sub(creation_ns)) as f64 / 1e9,
            );
        }
        self.settle(now);
        // Upstream SendData returns success once room.SendDataPacket returns
        // (roommanager.go1001); a closing room does not turn a pending
        // synchronous fanout into an API error.
        for (_, reply) in self.data_completions.drain() {
            let _ = reply.send(());
        }
        for (_, s) in self.sessions.drain() {
            // Move each session into a spawned task to ensure the close message is delivered even if
            // the channel is temporarily full. The session will be dropped after the send completes
            // or times out.
            tokio::spawn(async move {
                let _ = tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    s.tx.send(SessionOutput::Close),
                )
                .await;
            });
        }
        // Remaining queued inputs: answer joins so callers do not hang.
        self.publish_snapshot();
        // Fixed Room.Close closes participant sessions before OnClose kills
        // its RPC topics. Await acceptance Close ACK before publishing receiver
        // closure (the public manager deletion completion), not before Leave.
        if let Some(lifecycle) = self.owner_lifecycle.take() {
            lifecycle
                .service
                .closed(lifecycle.owner.key().clone(), lifecycle.owner.sid().clone())
                .await;
        }
        for (reply, _) in self.deferred_joins.drain(..) {
            let _ = reply.send(Err(JoinError::RoomClosed));
        }
        self.inbox.close();
        while let Ok(input) = self.inbox.try_recv() {
            if let RoomInput::Join { reply, .. } = input {
                let _ = reply.send(Err(JoinError::RoomClosed));
            }
        }
    }
}

fn convert_candidate(c: NetCandidate) -> rtc_media::LocalCandidate {
    rtc_media::LocalCandidate {
        proto: match c.proto {
            NetProto::Udp => Proto::Udp,
            NetProto::Tcp => Proto::Tcp,
        },
        addr: c.addr,
        base: c.base,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::net::{LocalInterface, NetConfig};
    use rtc_core::config::*;
    use rtc_core::data::{DataHandler, DataSender, DataVerdict};
    use rtc_core::events::NullSink;
    use rtc_core::permission::RoomConfig;
    use std::collections::BTreeMap;
    use std::net::Ipv4Addr;
    use std::sync::atomic::{AtomicBool, Ordering};

    pub(super) fn test_config() -> ServerConfig {
        ServerConfig {
            token_revocation: Default::default(),
            http: HttpConfig {
                port: 7880,
                bind_addresses: None,
                max_request_body: 10 << 20,
            },
            rtc: RtcConfig {
                ice_acceptance_min_waits: [
                    Duration::ZERO,
                    Duration::from_millis(500),
                    Duration::from_secs(1),
                    Duration::from_secs(2),
                ],
                forward_stats: None,
                udp: UdpMode::Mux { ports: vec![7882] },
                tcp_port: Some(7881),
                node_ip: NodeIp::default(),
                use_node_ip_mapping: false,
                advertise_internal_ip: false,
                stun_servers: vec![],
                turn_servers: vec![],
                use_ice_lite: false,
                force_tcp: false,
                use_stun_port_as_ice: false,
                use_external_ip: false,
                skip_external_ip_validation: false,
                external_ip_retries: 0,
                external_ip_retry_interval: std::time::Duration::ZERO,
                external_ip_stun_timeout: std::time::Duration::ZERO,
                external_ip_validation_timeout: std::time::Duration::ZERO,
                external_ip_only: false,
                batch_write_size: 0,
                batch_write_interval: std::time::Duration::ZERO,
                media_batch_io_enabled: false,
                interfaces: Filter::default(),
                ips: Filter::default(),
                enable_loopback_candidate: false,
                use_mdns: false,
                enable_warp: false,
                enable_rtp_stream_restart_detection: false,
                data_channel_slow_threshold: 0,
                data_channel_max_buffered_amount: 0,
                data_channel_lossy_target_latency: rtc_core::config::PolicyDuration::from_nanos(0),
                data_track_target_latency: rtc_core::config::PolicyDuration::from_millis(100),
                sctp: Default::default(),
                packet_buffer_size_video: 500,
                packet_buffer_size_audio: 200,
                rtx_budget: rtc_core::config::RtxBudget::default(),
                pli_throttle: PliThrottle {
                    low: Duration::from_millis(500),
                    mid: Duration::from_secs(1),
                    high: Duration::from_secs(1),
                },
                congestion_control: CongestionControl {
                    enabled: true,
                    allow_pause: false,
                    use_send_side_bwe: false,
                    ..CongestionControl::default()
                },
                flexfec: FlexFec::default(),
                allow_tcp_fallback: true,
                tcp_fallback_rtt_threshold: 0,
                allow_udp_unstable_fallback: false,
                reconnect_on_publication_error: false,
                reconnect_on_subscription_error: false,
                reconnect_on_data_channel_error: false,
            },
            room: RoomDefaults {
                create_room_timeout: rtc_core::config::PolicyDuration::from_secs(10),
                create_room_attempts: 3,
                auto_create: true,
                enabled_codecs: vec![
                    CodecSpec {
                        mime: "audio/opus".into(),
                        fmtp_line: String::new(),
                    },
                    CodecSpec {
                        mime: "video/VP8".into(),
                        fmtp_line: String::new(),
                    },
                    CodecSpec {
                        mime: "video/rtx".into(),
                        fmtp_line: String::new(),
                    },
                ],
                max_participants: 0,
                empty_timeout: Duration::from_secs(300),
                departure_timeout: Duration::from_secs(20),
                enable_remote_unmute: false,
                playout_delay: None,
                sync_streams: false,
                enable_full_room_in_webhooks: false,
                update_batch_target_size: 128 << 10,
                presets: BTreeMap::new(),
            },
            audio: AudioConfig {
                active_level: 35,
                min_percentile: 40,
                update_interval: Duration::from_millis(400),
                smooth_intervals: 2,
                active_red_encoding: false,
            },
            video: VideoConfig {
                codec_regression_threshold: 5,
                dynacast_pause_delay: Duration::from_secs(5),
                bitrate_report: Default::default(),
                stream_trackers: Default::default(),
            },
            turn: TurnConfig {
                enabled: false,
                domain: String::new(),
                cert_file: None,
                key_file: None,
                tls_port: None,
                udp_port: None,
                relay_range: (30000, 40000),
                external_tls: false,
                bind_addresses: vec![],
                per_user_allocation_limit: 12,
                per_allocation_permission_limit: 32,
                ttl: Duration::from_secs(300),
                allow_restricted_peer_cidrs: vec![],
                deny_peer_cidrs: vec![],
                proxy_protocol: false,
                proxy_trusted_cidrs: vec![],
            },
            webhook: WebhookConfig::default(),
            limits: Limits {
                token_room_config_limits_warn_only: false,
                subscribe_pace_shadow_rates: Vec::new(),
                subscription_limit_video: None,
                subscription_limit_audio: None,
                max_metadata_size: Some(512 << 10),
                max_attributes_size: Some(64 << 10),
                max_lk_attributes_size: Some(2 << 10),
                max_room_name_length: 256,
                max_participant_identity_length: 256,
                max_participant_name_length: 256,
                signal_message_size_limit: Some(2 << 20),
                max_data_track_custom_encoding_length: 32,
                max_data_tracks_per_participant: 20,
                max_data_blob_key_length: 256,
                max_data_blob_size: 64000,
                max_agent_dispatches_per_room: 100,
            },
            logging: LoggingConfig {
                level: "info".into(),
                json: false,
                component_levels: BTreeMap::new(),
                ..LoggingConfig::default()
            },
            prometheus: PrometheusConfig::default(),
            keys: vec![("devkey".into(), "secret".into())],
            region: String::new(),
            node_id: "ND_test".into(),
            development: true,
            enable_data_tracks: false,
            enable_participant_data_blob: false,
            enable_psrpc_for_get_list_participants: false,
            extension: None,
        }
    }

    struct DropData;
    impl DataHandler for DropData {
        fn inbound(&self, _: &DataSender<'_>, _: DataKind, _: &str, _: &[u8]) -> DataVerdict {
            DataVerdict::Drop
        }
    }

    /// The current-thread executor makes the old enqueue-only implementation
    /// fail deterministically: create/send do not yield to the room owner, so an
    /// immediate list would still contain it. Completion must await the owner.
    #[tokio::test]
    async fn delete_room_completes_before_list_and_same_name_recreation() {
        let cfg = Arc::new(test_config());
        let net = NetRouter::start(NetConfig {
            udp_enabled: false,
            udp_port: None,
            port_range: (0, 0),
            tcp_port: None,
            interfaces: vec![LocalInterface {
                bind: Ipv4Addr::LOCALHOST.into(),
                advertise: Ipv4Addr::LOCALHOST.into(),
            }],
        })
        .await
        .unwrap();
        let manager = crate::RoomManager::new(crate::RuntimeDeps {
            config: cfg,
            net: net.clone(),
            events: Arc::new(NullSink),
            data: Arc::new(DropData),
        });
        let key = RoomKey::new(ProjectId::local(), "delete-and-recreate");
        let mut previous_sid = None;
        for _ in 0..16 {
            let created = manager
                .create_room(key.clone(), crate::CreateRoomOptions::default())
                .await
                .unwrap();
            assert!(manager.room_exists(&key));
            assert_eq!(
                manager
                    .list_rooms(&key.project, std::slice::from_ref(&key.name))
                    .len(),
                1
            );
            if let Some(previous) = previous_sid {
                assert_ne!(created.sid, previous);
            }
            previous_sid = Some(created.sid);
            manager.delete_room(&key).await.unwrap();
            assert!(
                !manager.room_exists(&key),
                "DeleteRoom acknowledged before registry removal"
            );
            assert!(
                manager
                    .list_rooms(&key.project, std::slice::from_ref(&key.name))
                    .is_empty()
            );
        }
        assert!(matches!(
            manager.delete_room(&key).await,
            Err(crate::ApiError::NotFound(_))
        ));
        net.shutdown();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_is_processed_under_continuous_media_load() {
        let cfg = Arc::new(test_config());
        let net = NetRouter::start(NetConfig {
            udp_enabled: false,
            udp_port: None,
            port_range: (0, 0),
            tcp_port: None,
            interfaces: vec![LocalInterface {
                bind: Ipv4Addr::LOCALHOST.into(),
                advertise: Ipv4Addr::LOCALHOST.into(),
            }],
        })
        .await
        .unwrap();
        let room = Room::new(
            RoomKey::new(ProjectId::local(), "busy"),
            Arc::new(rtc_core::config::RoomPolicy::from(cfg.as_ref())),
            Arc::new(DropData),
            &RoomConfig::default(),
            Instant::now(),
        );
        let snapshot = Arc::new(Mutex::new(RoomSnapshot {
            info: room.info(),
            stored: room.published_room(),
            participants: 0,
            tracks_in: 0,
            tracks_out: 0,
            tracks_in_kinds: Default::default(),
            tracks_out_kinds: Default::default(),
            bytes_in: 0,
            bytes_out: 0,
            packets_in: 0,
            packets_out: 0,
            nacks_incoming: 0,
            nacks_outgoing: 0,
            retransmit_bytes_out: 0,
            retransmit_packets_out: 0,
            fec: Default::default(),
            rtx_capped_audio: 0,
            rtx_capped_video: 0,
            packet_trailers: Default::default(),
            estimated_capacity_bps: 0,
            allocated_bps: 0,
            allocation_overshoot_bps: 0,
            paused_video_tracks: 0,
            probe_attempts: 0,
            probe_successes: 0,
            probe_failures: 0,
            congestion_events: 0,
        }));
        let (tx, rx) = mpsc::channel(ROOM_INBOX);
        let task = RoomTask::new(
            room,
            &cfg,
            net.clone(),
            Arc::new(NullSink),
            snapshot,
            tx.clone(),
            rx,
        )
        .unwrap();
        let packets = task.packet_tx.clone();
        let packet = || InboundPacket {
            transport: TransportId(999),
            proto: NetProto::Udp,
            source: "127.0.0.1:10000".parse().unwrap(),
            destination: "127.0.0.1:20000".parse().unwrap(),
            bound: "127.0.0.1:20000".parse().unwrap(),
            data: vec![0; 32],
            received_at: Instant::now(),
        };
        for _ in 0..ROOM_PACKET_QUEUE {
            packets.try_send(packet()).unwrap();
        }
        let stop = Arc::new(AtomicBool::new(false));
        let producer_stop = stop.clone();
        let producer = std::thread::spawn(move || {
            while !producer_stop.load(Ordering::Relaxed) {
                let _ = packets.try_send(packet());
                std::thread::yield_now();
            }
        });
        tx.send(RoomInput::Close(RoomEndReason::ServerShutdown))
            .await
            .unwrap();
        let mut running = tokio::spawn(task.run());
        let result = tokio::time::timeout(Duration::from_secs(2), &mut running).await;
        stop.store(true, Ordering::Relaxed);
        producer.join().unwrap();
        if result.is_err() {
            running.abort();
        }
        result
            .expect("media traffic must not starve room shutdown")
            .unwrap();
        net.shutdown();
    }

    #[tokio::test]
    async fn process_traffic_survives_terminal_room_and_replacement_generation() {
        // Keep the original32/48-byte lifetime, no-double-count and generation
        // reconstruction assertions, now driven by real ICE/DTLS/SCTP messages.
        super::network_owner_consumers::process_traffic_lifetime_with_authenticated_messages()
            .await;
    }

    pub(super) async fn dispatch_manager() -> (crate::RoomManager, NetRouter) {
        let net = NetRouter::start(NetConfig {
            udp_enabled: false,
            udp_port: None,
            port_range: (0, 0),
            tcp_port: None,
            interfaces: vec![LocalInterface {
                bind: Ipv4Addr::LOCALHOST.into(),
                advertise: Ipv4Addr::LOCALHOST.into(),
            }],
        })
        .await
        .unwrap();
        let manager = crate::RoomManager::new(crate::RuntimeDeps {
            config: Arc::new(test_config()),
            net: net.clone(),
            events: Arc::new(NullSink),
            data: Arc::new(DropData),
        });
        (manager, net)
    }

    pub(super) async fn dispatch_manager_with_limit(
        max_agent_dispatches_per_room: i64,
    ) -> (crate::RoomManager, NetRouter) {
        let (manager, net) = dispatch_manager().await;
        // Rebuild with a capped limit; the actor snapshots this at RoomTask::new.
        drop(manager);
        let mut cfg = test_config();
        cfg.limits.max_agent_dispatches_per_room = max_agent_dispatches_per_room;
        let manager = crate::RoomManager::new(crate::RuntimeDeps {
            config: Arc::new(cfg),
            net: net.clone(),
            events: Arc::new(NullSink),
            data: Arc::new(DropData),
        });
        (manager, net)
    }

    #[tokio::test]
    async fn dispatch_registry_is_room_owned_shared_and_project_isolated() {
        let (manager, net) = dispatch_manager().await;
        let first_key = RoomKey::new(ProjectId::local(), "same-name");
        let other_key = RoomKey::new(ProjectId("other-project".into()), "same-name");
        for key in [&first_key, &other_key] {
            assert!(matches!(
                manager.list_agent_dispatches(key, None).await,
                Err(ApiError::NotFound(_))
            ));
            manager
                .create_room(key.clone(), Default::default())
                .await
                .unwrap();
        }
        let options = AgentDispatchOptions {
            id: "AD_same-id".into(),
            agent_name: "worker-name".into(),
            metadata: "first".into(),
            restart_policy: 1,
            deployment: "prod".into(),
            attributes: [("key".into(), "value".into())].into_iter().collect(),
            thread_id: "AT_23456789ABCD".into(),
            thread_session_channel: 6,
        };
        let before_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as i64;
        let created = manager
            .create_agent_dispatch(&first_key, options.clone())
            .await
            .unwrap();
        let after_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as i64;
        assert!((before_ns..=after_ns).contains(&created.created_at_ns));
        assert_eq!(created.room, "same-name");
        assert_eq!(created.restart_policy, 1);
        assert_eq!(created.attributes, options.attributes);
        assert_eq!(created.thread_id, options.thread_id);
        assert_eq!(
            created.thread_session_channel,
            options.thread_session_channel
        );
        let other_defaults = manager
            .list_agent_dispatches(&other_key, None)
            .await
            .unwrap();
        assert_eq!(other_defaults.len(), 1);
        assert!(other_defaults[0].agent_name.is_empty());
        let copy = manager.clone();
        let mut listed = copy
            .list_agent_dispatches(&first_key, Some("AD_same-id"))
            .await
            .unwrap();
        assert_eq!(listed, vec![created.clone()]);
        listed[0].metadata.clear();
        let all = manager
            .list_agent_dispatches(&first_key, Some(""))
            .await
            .unwrap();
        assert_eq!(all.len(), 2);
        assert!(all.contains(&created));
        assert!(
            manager
                .list_agent_dispatches(&first_key, Some("AD_missing"))
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            matches!(manager.delete_agent_dispatch(&other_key, "AD_same-id").await,
                         Err(ApiError::NotFound(message)) if message == "dispatch ID not found")
        );
        assert_eq!(
            copy.delete_agent_dispatch(&first_key, "AD_same-id")
                .await
                .unwrap(),
            created
        );
        let remaining = manager
            .list_agent_dispatches(&first_key, None)
            .await
            .unwrap();
        assert_eq!(remaining.len(), 1);
        assert!(remaining[0].agent_name.is_empty());
        manager.close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn dispatch_requests_stay_with_their_room_generation_and_concurrent_creates_survive() {
        let (manager, net) = dispatch_manager().await;
        let key = RoomKey::new(ProjectId::local(), "recreated-dispatches");
        for generation in 0..8 {
            manager
                .create_room(key.clone(), Default::default())
                .await
                .unwrap();
            let defaults = manager.list_agent_dispatches(&key, None).await.unwrap();
            assert_eq!(defaults.len(), 1);
            assert!(defaults[0].agent_name.is_empty());
            let options = |id: &str| AgentDispatchOptions {
                id: id.into(),
                metadata: generation.to_string(),
                ..Default::default()
            };
            let copy = manager.clone();
            let (left, right) = tokio::join!(
                manager.create_agent_dispatch(&key, options("AD_left")),
                copy.create_agent_dispatch(&key, options("AD_right")),
            );
            left.unwrap();
            right.unwrap();
            let records = manager.list_agent_dispatches(&key, None).await.unwrap();
            assert_eq!(records.len(), 3);
            assert!(
                records
                    .iter()
                    .filter(|record| record.id == "AD_left" || record.id == "AD_right")
                    .all(|record| record.metadata == generation.to_string())
            );
            manager.delete_room(&key).await.unwrap();
            assert!(matches!(
                manager
                    .create_agent_dispatch(&key, options("AD_left"))
                    .await,
                Err(ApiError::NotFound(_))
            ));
        }
        net.shutdown();
    }

    #[tokio::test]
    async fn dynamic_dispatch_over_limit_rejects_then_evicts_oldest_finished() {
        let (manager, net) = dispatch_manager_with_limit(2).await;
        let key = RoomKey::new(ProjectId::local(), "cap");
        let room = manager
            .create_room(key.clone(), Default::default())
            .await
            .unwrap();
        // A fresh room carries one automatic (unfinished) default dispatch.
        let default_id = manager.list_agent_dispatches(&key, None).await.unwrap()[0]
            .id
            .clone();
        // Fill to the cap: len 1 -> 2 still fits (Check(2) within max 2).
        manager
            .create_agent_dispatch(
                &key,
                AgentDispatchOptions {
                    id: "AD_second".into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            manager
                .list_agent_dispatches(&key, None)
                .await
                .unwrap()
                .len(),
            2
        );
        // At the cap with nothing finished, a third create is rejected and is inert.
        assert!(matches!(
            manager
                .create_agent_dispatch(
                    &key,
                    AgentDispatchOptions {
                        id: "AD_third".into(),
                        ..Default::default()
                    },
                )
                .await,
            Err(ApiError::ResourceExhausted(message))
                if message == "agent dispatch limit exceeded"
        ));
        let after_reject = manager.list_agent_dispatches(&key, None).await.unwrap();
        assert_eq!(after_reject.len(), 2, "a rejected create adds no dispatch");
        assert!(
            !after_reject.iter().any(|d| d.id == "AD_third"),
            "a rejected create leaves no stored record"
        );
        // Finish the oldest (the automatic default) with an ended room job, then the
        // third create succeeds by evicting exactly that finished dispatch.
        let job = crate::api::AgentJobRecord {
            id: "AJ_finish".into(),
            dispatch_id: default_id.clone(),
            job_type: 0,
            room: room.clone(),
            participant: None,
            namespace: String::new(),
            metadata: String::new(),
            agent_name: String::new(),
            deployment: String::new(),
            attributes: BTreeMap::new(),
            enable_recording: false,
            enable_redaction: false,
            thread_id: String::new(),
            thread_session_channel: 0,
            state: Some(crate::api::AgentJobState {
                status: 2, // JS_SUCCESS
                error: String::new(),
                started_at_ns: 1,
                accepted_at_ns: 0,
                assigned_at_ns: 0,
                ended_at_ns: 1,
                updated_at_ns: 1,
                participant_identity: String::new(),
                worker_id: "AW_fixture".into(),
                ..Default::default()
            }),
        };
        manager
            .commit_agent_job(&key, room.sid.clone(), job)
            .await
            .unwrap();
        manager
            .create_agent_dispatch(
                &key,
                AgentDispatchOptions {
                    id: "AD_third".into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let final_records = manager.list_agent_dispatches(&key, None).await.unwrap();
        assert_eq!(
            final_records.len(),
            2,
            "eviction keeps the count at the cap"
        );
        assert!(
            !final_records.iter().any(|d| d.id == default_id),
            "the oldest finished dispatch is evicted"
        );
        assert!(
            final_records.iter().any(|d| d.id == "AD_second"),
            "the unfinished dispatch survives eviction"
        );
        assert!(
            final_records.iter().any(|d| d.id == "AD_third"),
            "the new dispatch is accepted"
        );
        manager.close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn same_id_dynamic_dispatch_replaces_without_counting_toward_cap() {
        let (manager, net) = dispatch_manager_with_limit(1).await;
        let (events, mut receiver) = mpsc::channel(ROOM_INBOX);
        manager.attach_agent_events(events).unwrap();
        let key = RoomKey::new(ProjectId::local(), "replace");
        manager
            .create_room(key.clone(), Default::default())
            .await
            .unwrap();
        let default_id = manager.list_agent_dispatches(&key, None).await.unwrap()[0]
            .id
            .clone();
        // The room sits exactly at the cap (1). A same-ID create replaces, not counts.
        let replaced = manager
            .create_agent_dispatch(
                &key,
                AgentDispatchOptions {
                    id: default_id.clone(),
                    metadata: "replaced".into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(replaced.metadata, "replaced");
        let records = manager.list_agent_dispatches(&key, None).await.unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].metadata, "replaced");
        // A different ID at the cap, with nothing finished, is still rejected.
        assert!(matches!(
            manager
                .create_agent_dispatch(
                    &key,
                    AgentDispatchOptions {
                        id: "AD_new".into(),
                        ..Default::default()
                    },
                )
                .await,
            Err(ApiError::ResourceExhausted(_))
        ));
        let (_, previous) = next_launch(&mut receiver).await;
        let (_, replacement) = next_launch(&mut receiver).await;
        manager.delete_agent_dispatch(&key, &default_id).await.unwrap();
        let Some(crate::api::AgentWorkEvent::DeleteDispatch { pending_launches, .. }) =
            receiver.recv().await else { panic!("expected dispatch deletion") };
        assert_ne!(previous, replacement);
        assert_eq!(pending_launches, HashSet::from([replacement]));
        manager.close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn zero_dispatch_limit_is_unlimited() {
        let (manager, net) = dispatch_manager_with_limit(0).await;
        let key = RoomKey::new(ProjectId::local(), "unlimited");
        manager
            .create_room(key.clone(), Default::default())
            .await
            .unwrap();
        for index in 0..10 {
            manager
                .create_agent_dispatch(
                    &key,
                    AgentDispatchOptions {
                        id: format!("AD_{index}"),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
        assert_eq!(
            manager
                .list_agent_dispatches(&key, None)
                .await
                .unwrap()
                .len(),
            11,
            "zero disables the cap entirely"
        );
        manager.close_all().await;
        net.shutdown();
    }

    // Upstream `isAgentJobEndedLocked` / `hasPendingJobs`: a dispatch whose jobs are not
    // all ended (PENDING = 0 / RUNNING = 1) is not finished, so it can never be chosen as
    // an eviction victim. At the cap with no finished dispatch to free, a create is
    // rejected and mutates nothing; the live job survives untouched until the slot is freed.
    #[tokio::test]
    async fn non_terminal_job_blocks_eviction_until_it_ends() {
        use rtc_core::permission::RoomAgentDispatchOptions;
        let (manager, net) = dispatch_manager_with_limit(2).await;
        let key = RoomKey::new(ProjectId::local(), "pending-block");
        let room = manager
            .create_room(
                key.clone(),
                crate::CreateRoomOptions {
                    config: RoomConfig {
                        agent_dispatches: Some(vec![RoomAgentDispatchOptions {
                            agent_name: "active".into(),
                            deployment: "東京-prod".into(),
                            ..Default::default()
                        }]),
                        ..Default::default()
                    },
                },
            )
            .await
            .unwrap();
        let active_id = manager.list_agent_dispatches(&key, None).await.unwrap()[0]
            .id
            .clone();
        // Fill to the cap (2): AD_active (auto) + one more.
        manager
            .create_agent_dispatch(
                &key,
                AgentDispatchOptions {
                    id: "AD_second".into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        // Give AD_second an in-flight room job (JS_RUNNING = 1); it is not finished.
        let job = crate::api::AgentJobRecord {
            id: "AJ_active".into(),
            dispatch_id: "AD_second".into(),
            job_type: 0,
            room: room.clone(),
            participant: None,
            namespace: String::new(),
            metadata: String::new(),
            agent_name: String::new(),
            deployment: String::new(),
            attributes: BTreeMap::new(),
            enable_recording: false,
            enable_redaction: false,
            thread_id: String::new(),
            thread_session_channel: 0,
            state: Some(crate::api::AgentJobState {
                status: 1, // JS_RUNNING
                error: String::new(),
                started_at_ns: 1,
                accepted_at_ns: 0,
                assigned_at_ns: 0,
                ended_at_ns: 0,
                updated_at_ns: 1,
                participant_identity: String::new(),
                worker_id: "AW_fixture".into(),
                ..Default::default()
            }),
        };
        manager
            .commit_agent_job(&key, room.sid.clone(), job.clone())
            .await
            .unwrap();
        // At the cap, the only non-default dispatch carries a live job, so nothing can
        // be evicted: the create is rejected and the room is untouched.
        assert!(matches!(
            manager
                .create_agent_dispatch(
                    &key,
                    AgentDispatchOptions {
                        id: "AD_third".into(),
                        ..Default::default()
                    },
                )
                .await,
            Err(ApiError::ResourceExhausted(message))
                if message == "agent dispatch limit exceeded"
        ));
        let after_reject = manager.list_agent_dispatches(&key, None).await.unwrap();
        assert_eq!(after_reject.len(), 2, "a rejected create adds no dispatch");
        assert!(
            !after_reject.iter().any(|d| d.id == "AD_third"),
            "the rejected create leaves no stored record"
        );
        assert!(
            after_reject
                .iter()
                .any(|d| d.id == "AD_second" && d.jobs.iter().any(|j| j.state.as_ref().is_some_and(|s| s.status == 1))),
            "the live job survives the rejected create"
        );
        // Removing the live-job dispatch frees its slot because it is gone, not evicted.
        manager
            .delete_agent_dispatch(&key, "AD_second")
            .await
            .unwrap();
        assert_eq!(
            manager
                .list_agent_dispatches(&key, None)
                .await
                .unwrap()
                .len(),
            1,
            "deleting the live-job dispatch frees its slot"
        );
        // Now under the cap (1 + candidate = 2 <= 2) with no eviction needed: the create
        // succeeds even though the survivor carries an unfinished job.
        manager
            .create_agent_dispatch(
                &key,
                AgentDispatchOptions {
                    id: "AD_third".into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let final_records = manager.list_agent_dispatches(&key, None).await.unwrap();
        assert_eq!(
            final_records.len(),
            2,
            "the freed slot is refilled to the cap"
        );
        assert!(
            final_records.iter().any(|d| d.id == "AD_third"),
            "the create under the cap succeeds"
        );
        assert!(
            final_records.iter().any(|d| d.id == active_id),
            "the automatic default dispatch is untouched"
        );
        manager.close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn room_internal_default_dispatch_can_be_deleted_and_is_fresh_on_recreation() {
        let (manager, net) = dispatch_manager().await;
        let key = RoomKey::new(ProjectId::local(), "defaults");
        let mut prior = None;
        for agents in [None, Some(Vec::new()), None] {
            manager
                .create_room(
                    key.clone(),
                    crate::CreateRoomOptions {
                        config: RoomConfig {
                            agent_dispatches: agents,
                            ..Default::default()
                        },
                    },
                )
                .await
                .unwrap();
            let defaults = manager.list_agent_dispatches(&key, None).await.unwrap();
            assert_eq!(defaults.len(), 1);
            let default = defaults[0].clone();
            assert!(default.agent_name.is_empty());
            assert_eq!(default.room, "defaults");
            assert!(default.id.starts_with("AD_"));
            assert_ne!(prior.as_ref(), Some(&default.id));
            prior = Some(default.id.clone());
            assert_eq!(
                manager
                    .delete_agent_dispatch(&key, &default.id)
                    .await
                    .unwrap(),
                default
            );
            assert!(
                manager
                    .list_agent_dispatches(&key, None)
                    .await
                    .unwrap()
                    .is_empty()
            );
            assert!(
                matches!(manager.delete_agent_dispatch(&key, &default.id).await,
                            Err(ApiError::NotFound(message)) if message == "dispatch ID not found")
            );
            manager.delete_room(&key).await.unwrap();
        }
        net.shutdown();
    }

    #[tokio::test]
    async fn explicit_room_agents_skip_invalid_deployments_without_synthesizing_default() {
        use rtc_core::permission::RoomAgentDispatchOptions;
        let (manager, net) = dispatch_manager().await;
        let key = RoomKey::new(ProjectId::local(), "explicit");
        let good = RoomAgentDispatchOptions {
            agent_name: "configured".into(),
            metadata: "context".into(),
            restart_policy: 1,
            deployment: "東京-prod".into(),
            attributes: [("k".into(), "v".into())].into_iter().collect(),
            thread_id: "AT_23456789ABCD".into(),
            thread_session_channel: 6,
        };
        let invalid = RoomAgentDispatchOptions {
            deployment: "bad_name".into(),
            ..Default::default()
        };
        manager
            .create_room(
                key.clone(),
                crate::CreateRoomOptions {
                    config: RoomConfig {
                        agent_dispatches: Some(vec![invalid.clone(), good.clone()]),
                        ..Default::default()
                    },
                },
            )
            .await
            .unwrap();
        let records = manager.list_agent_dispatches(&key, None).await.unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].agent_name, good.agent_name);
        assert_eq!(records[0].attributes, good.attributes);
        assert_eq!(records[0].thread_id, good.thread_id);
        assert_eq!(
            records[0].thread_session_channel,
            good.thread_session_channel
        );
        assert_eq!(records[0].restart_policy, 1);
        manager.delete_room(&key).await.unwrap();
        manager
            .create_room(
                key.clone(),
                crate::CreateRoomOptions {
                    config: RoomConfig {
                        agent_dispatches: Some(vec![invalid]),
                        ..Default::default()
                    },
                },
            )
            .await
            .unwrap();
        assert!(
            manager
                .list_agent_dispatches(&key, None)
                .await
                .unwrap()
                .is_empty(),
            "an invalid nonempty list is skipped, not converted to an unnamed default"
        );
        manager.close_all().await;
        net.shutdown();
    }

    /// A committed, ended `JT_ROOM` job (`JS_SUCCESS` = 2) for `dispatch_id`, the
    /// same fixture shape the cap/eviction tests use.
    fn ended_room_job(dispatch_id: &str, room: RoomInfo) -> AgentJobRecord {
        AgentJobRecord {
            id: format!("AJ_{dispatch_id}"),
            dispatch_id: dispatch_id.into(),
            job_type: 0,
            room,
            participant: None,
            namespace: String::new(),
            metadata: String::new(),
            agent_name: String::new(),
            deployment: String::new(),
            attributes: BTreeMap::new(),
            enable_recording: false,
            enable_redaction: false,
            thread_id: String::new(),
            thread_session_channel: 0,
            state: Some(crate::api::AgentJobState {
                status: 2,
                error: String::new(),
                started_at_ns: 1,
                accepted_at_ns: 0,
                assigned_at_ns: 0,
                ended_at_ns: 1,
                updated_at_ns: 1,
                participant_identity: String::new(),
                worker_id: "AW_fixture".into(),
                ..Default::default()
            }),
        }
    }

    /// Drain the next agent event and return its dispatch id and launch id.
    async fn next_launch(
        receiver: &mut mpsc::Receiver<crate::api::AgentWorkEvent>,
    ) -> (String, u64) {
        match tokio::time::timeout(Duration::from_secs(2), receiver.recv())
            .await
            .expect("agent event within 2s")
            .expect("agent channel open")
        {
            crate::api::AgentWorkEvent::Launch(work) => (work.dispatch.id.clone(), work.launch_id),
            other => panic!("expected an agent launch, got {other:?}"),
        }
    }

    /// SPEC-0079 U1b §8 item 1 (divergence A, FIXED): at the cap, a dispatch that
    /// carries a committed ended room job AND an emitted-but-unsettled launch must
    /// NOT be evicted — the create is rejected and the dispatch is kept (Go scenario
    /// 1, `hasPendingJobs` protects the cap). Once the launch settles the dispatch
    /// becomes finished and evictable.
    #[tokio::test]
    async fn in_flight_launch_blocks_cap_eviction_until_settled() {
        let (manager, net) = dispatch_manager_with_limit(1).await;
        let (events, mut receiver) = mpsc::channel(ROOM_INBOX);
        manager.attach_agent_events(events).unwrap();
        let key = RoomKey::new(ProjectId::local(), "inflight-evict");
        let room = manager
            .create_room(key.clone(), Default::default())
            .await
            .unwrap();
        // The automatic default dispatch's creation launch is emitted but unsettled.
        let (default_id, launch_id) = next_launch(&mut receiver).await;
        // Commit an ended room job so the stored jobs are all finished; the only
        // thing left blocking finished-ness is the in-flight launch.
        manager
            .commit_agent_job(
                &key,
                room.sid.clone(),
                ended_room_job(&default_id, room.clone()),
            )
            .await
            .unwrap();
        // At the cap with the launch still in flight, the create is rejected and the
        // protected dispatch is kept.
        assert!(
            matches!(
                manager
                    .create_agent_dispatch(
                        &key,
                        AgentDispatchOptions {
                            id: "AD_second".into(),
                            ..Default::default()
                        },
                    )
                    .await,
                Err(ApiError::ResourceExhausted(_))
            ),
            "an in-flight launch must block cap eviction"
        );
        assert!(
            manager
                .list_agent_dispatches(&key, None)
                .await
                .unwrap()
                .iter()
                .any(|d| d.id == default_id),
            "the protected dispatch is kept"
        );
        // Settle the in-flight launch: the dispatch is now finished and evictable.
        manager
            .notify_agent_launch_settled(&key, room.sid.clone(), default_id.clone(), launch_id)
            .await
            .unwrap();
        assert!(
            manager
                .create_agent_dispatch(
                    &key,
                    AgentDispatchOptions {
                        id: "AD_second".into(),
                        ..Default::default()
                    },
                )
                .await
                .is_ok(),
            "a settled in-flight launch frees the dispatch for eviction"
        );
        assert!(matches!(
            receiver.recv().await,
            Some(crate::api::AgentWorkEvent::EvictFinishedDispatch { room_sid, dispatch_id, .. })
                if room_sid == room.sid && dispatch_id == default_id
        ));
        manager.close_all().await;
        net.shutdown();
    }

    /// SPEC-0079 U1b §8 item 2 (divergence B, FIXED): deleting a dispatch while a
    /// launch is in flight makes it invisible immediately and returns, but the
    /// in-flight launch's commit still succeeds (the record is parked for the drain)
    /// instead of returning `NotFound`; once the launch settles the parked record is
    /// gone. Mirrors Go scenario 2 (`waitForPendingJobs` then terminate, no orphan).
    #[tokio::test]
    async fn delete_during_in_flight_launch_parks_dispatch_for_commit() {
        let (manager, net) = dispatch_manager_with_limit(2).await;
        let (events, mut receiver) = mpsc::channel(ROOM_INBOX);
        manager.attach_agent_events(events).unwrap();
        let key = RoomKey::new(ProjectId::local(), "delete-inflight");
        let room = manager
            .create_room(key.clone(), Default::default())
            .await
            .unwrap();
        let (default_id, launch_id) = next_launch(&mut receiver).await;
        // Delete while the creation launch is in flight: invisible + return now.
        let deleted = manager
            .delete_agent_dispatch(&key, &default_id)
            .await
            .unwrap();
        assert_eq!(deleted.id, default_id);
        assert!(
            manager
                .list_agent_dispatches(&key, None)
                .await
                .unwrap()
                .is_empty(),
            "a deleted dispatch is invisible immediately"
        );
        // The in-flight launch's commit still lands (parked for the drain), not NotFound.
        manager
            .commit_agent_job(
                &key,
                room.sid.clone(),
                ended_room_job(&default_id, room.clone()),
            )
            .await
            .expect("a deleted-but-draining dispatch must accept its in-flight job");
        // Settling the last in-flight launch drops the parked record.
        manager
            .notify_agent_launch_settled(&key, room.sid.clone(), default_id.clone(), launch_id)
            .await
            .unwrap();
        assert!(
            matches!(
                manager
                    .commit_agent_job(
                        &key,
                        room.sid.clone(),
                        ended_room_job(&default_id, room.clone())
                    )
                    .await,
                Err(ApiError::NotFound(_))
            ),
            "the parked record is gone once the launch settles"
        );
        manager.close_all().await;
        net.shutdown();
    }

    /// SPEC-0079 U1b §8 item 8 (concurrency): a dispatch carrying TWO in-flight
    /// launches is protected until BOTH settle, so the cap cannot evict it out from
    /// under the later launch. Re-creating the same dispatch id takes the replace
    /// path but still re-launches (`insert_agent_dispatch` always launches), so two
    /// unique launch ids accumulate under one dispatch. Settling one leaves the other
    /// in flight and the create stays rejected; only after both drain does it succeed.
    #[tokio::test]
    async fn two_in_flight_launches_on_one_dispatch_drain_independently() {
        let (manager, net) = dispatch_manager_with_limit(1).await;
        let (events, mut receiver) = mpsc::channel(ROOM_INBOX);
        manager.attach_agent_events(events).unwrap();
        let key = RoomKey::new(ProjectId::local(), "concurrent-launches");
        let room = manager
            .create_room(key.clone(), Default::default())
            .await
            .unwrap();
        let (dispatch_id, first) = next_launch(&mut receiver).await;
        // Re-create the same dispatch id: the replace re-launches under one dispatch
        // id, accumulating a second in-flight launch id on the same record.
        let replaced = manager
            .create_agent_dispatch(
                &key,
                AgentDispatchOptions {
                    id: dispatch_id.clone(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(replaced.id, dispatch_id);
        let (relaunched_id, second) = next_launch(&mut receiver).await;
        assert_eq!(relaunched_id, dispatch_id);
        assert_ne!(first, second, "each launch carries a unique id");
        // The previous dispatch object still accepts late jobs, but they
        // must not leak into the replacement's job list or append order.
        for position in 0..2 {
            let mut late = ended_room_job(&dispatch_id, room.clone());
            late.id = format!("AJ_old_{position}");
            assert_eq!(
                manager.commit_agent_launch_job(&key, room.sid.clone(), Some(first), late)
                    .await.unwrap(),
                position
            );
        }
        assert!(manager.list_agent_dispatches(&key, None).await.unwrap()[0].jobs.is_empty());
        // Commit an ended room job so the in-flight set is the only blocker to finish.
        manager
            .commit_agent_job(
                &key,
                room.sid.clone(),
                ended_room_job(&dispatch_id, room.clone()),
            )
            .await
            .unwrap();
        // Both launches in flight: the cap cannot evict the protected dispatch.
        assert!(
            matches!(
                manager
                    .create_agent_dispatch(
                        &key,
                        AgentDispatchOptions {
                            id: "AD_second".into(),
                            ..Default::default()
                        },
                    )
                    .await,
                Err(ApiError::ResourceExhausted(_))
            ),
            "two in-flight launches must block cap eviction"
        );
        // Settle ONE launch: the other is still in flight, so the dispatch stays protected.
        manager
            .notify_agent_launch_settled(&key, room.sid.clone(), dispatch_id.clone(), first)
            .await
            .unwrap();
        assert!(
            matches!(
                manager
                    .create_agent_dispatch(
                        &key,
                        AgentDispatchOptions {
                            id: "AD_second".into(),
                            ..Default::default()
                        },
                    )
                    .await,
                Err(ApiError::ResourceExhausted(_))
            ),
            "settling one of two in-flight launches must not free the dispatch"
        );
        // Settle the SECOND launch: the dispatch is now finished and evictable.
        manager
            .notify_agent_launch_settled(&key, room.sid.clone(), dispatch_id.clone(), second)
            .await
            .unwrap();
        assert!(
            manager
                .create_agent_dispatch(
                    &key,
                    AgentDispatchOptions {
                        id: "AD_second".into(),
                        ..Default::default()
                    },
                )
                .await
                .is_ok(),
            "both launches drained, the dispatch is evictable"
        );
        manager.close_all().await;
        net.shutdown();
    }

    /// SPEC-0079 U1b §8 (no consumer / send failure): the in-flight registration must
    /// only exist for a launch something can actually settle. With no agent bridge
    /// attached, `emit_agent_work` returns `false` and nothing is registered, so the
    /// dispatch can still finish and give up its cap slot. Had the actor registered
    /// anyway, no settle could ever arrive and the cap would reject every create that
    /// Go satisfies by evicting the ended dispatch.
    #[tokio::test]
    async fn launch_without_a_bridge_is_never_registered_in_flight() {
        let (manager, net) = dispatch_manager_with_limit(1).await;
        // Deliberately no `attach_agent_events`: this room has no agent consumer.
        let key = RoomKey::new(ProjectId::local(), "no-bridge");
        let room = manager
            .create_room(key.clone(), Default::default())
            .await
            .unwrap();
        let default_id = manager
            .list_agent_dispatches(&key, None)
            .await
            .unwrap()
            .remove(0)
            .id;
        manager
            .commit_agent_job(
                &key,
                room.sid.clone(),
                ended_room_job(&default_id, room.clone()),
            )
            .await
            .unwrap();
        let created = manager
            .create_agent_dispatch(
                &key,
                AgentDispatchOptions {
                    id: "AD_second".into(),
                    ..Default::default()
                },
            )
            .await;
        assert!(
            created.is_ok(),
            "an unattachable launch must not pin the dispatch: {created:?}"
        );
        let kept = manager.list_agent_dispatches(&key, None).await.unwrap();
        assert_eq!(
            kept.iter().map(|d| d.id.as_str()).collect::<Vec<_>>(),
            vec!["AD_second"],
            "the finished dispatch gave up its slot to the new one"
        );
        manager.close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn accepted_agent_identity_holds_even_a_successful_room_job() {
        assert_dispatch_held(true).await;
    }

    #[tokio::test]
    async fn job_without_state_cannot_be_evicted_as_finished() {
        assert_dispatch_held(false).await;
    }

    async fn assert_dispatch_held(with_identity: bool) {
        let (manager, net) = dispatch_manager_with_limit(1).await;
        let (events, mut receiver) = mpsc::channel(ROOM_INBOX);
        manager.attach_agent_events(events).unwrap();
        let key = RoomKey::new(ProjectId::local(), "identity-present");
        let room = manager
            .create_room(key.clone(), Default::default())
            .await
            .unwrap();
        let (dispatch_id, launch_id) = next_launch(&mut receiver).await;
        manager
            .notify_agent_launch_settled(&key, room.sid.clone(), dispatch_id.clone(), launch_id)
            .await
            .unwrap();
        let mut job = ended_room_job(&dispatch_id, room.clone());
        if with_identity {
            job.state.as_mut().unwrap().participant_identity = "agent-x".into();
        } else {
            job.state = None;
        }
        manager
            .commit_agent_job(&key, room.sid.clone(), job)
            .await
            .unwrap();
        assert!(matches!(
            manager
                .create_agent_dispatch(
                    &key,
                    AgentDispatchOptions {
                        id: "AD_second".into(),
                        ..Default::default()
                    },
                )
                .await,
            Err(ApiError::ResourceExhausted(_))
        ));
        manager.close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn departed_agent_identity_releases_a_running_room_job() {
        let (manager, net) = dispatch_manager_with_limit(1).await;
        let (events, mut receiver) = mpsc::channel(ROOM_INBOX);
        manager.attach_agent_events(events).unwrap();
        let key = RoomKey::new(ProjectId::local(), "identity-departed");
        let room = manager
            .create_room(key.clone(), Default::default())
            .await
            .unwrap();
        let (dispatch_id, launch_id) = next_launch(&mut receiver).await;
        manager
            .notify_agent_launch_settled(&key, room.sid.clone(), dispatch_id.clone(), launch_id)
            .await
            .unwrap();
        let mut params = super::owner_metadata_api_tests::owner_params("agent-gone", 17, true);
        params.room = key.clone();
        params.grants.video.room = key.name.0.clone();
        params.grants.video.agent = true;
        let _session = manager.join(params).await.unwrap();
        let mut job = ended_room_job(&dispatch_id, room.clone());
        job.state.as_mut().unwrap().participant_identity = "agent-gone".into();
        job.state.as_mut().unwrap().status = 1;
        let mut prior = job.clone();
        prior.id = "AJ_prior".into();
        manager
            .commit_agent_job(&key, room.sid.clone(), prior)
            .await
            .unwrap();
        let latest = job.id.clone();
        manager
            .commit_agent_job(&key, room.sid.clone(), job)
            .await
            .unwrap();
        manager
            .remove_participant(&key, &Identity::from("agent-gone"))
            .await
            .unwrap();
        let departed = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if let crate::api::AgentWorkEvent::ParticipantLeft { job_id, .. } =
                    receiver.recv().await.unwrap()
                {
                    break job_id;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(departed, latest);
        let owner = manager.capture_room_owner(&key, &room.sid).unwrap();
        let (_, commit) = owner
            .prepare_agent_dispatch(AgentDispatchOptions {
                id: "AD_second".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        // The candidate is evictable now, but a new acceptance during HSET
        // must protect it when commit rechecks the limit.
        let mut accepted = ended_room_job(&dispatch_id, room.clone());
        accepted.id = "AJ_new".into();
        accepted.state.as_mut().unwrap().participant_identity = "agent-new".into();
        manager
            .commit_agent_job(&key, room.sid.clone(), accepted)
            .await
            .unwrap();
        assert!(matches!(commit.await, Err(ApiError::ResourceExhausted(_))));
        assert_eq!(
            owner.list_agent_dispatches(None).await.unwrap()[0].id,
            dispatch_id
        );
        manager.close_all().await;
        net.shutdown();
    }
}

#[cfg(test)]
mod room_playout_consumer_tests {
    use super::*;
    use crate::net::{LocalInterface, NetConfig};
    use rtc_core::config::RoomPolicy;
    use rtc_core::data::{DataHandler, DataSender, DataVerdict};
    use rtc_core::events::NullSink;
    use rtc_core::permission::RoomConfig;

    struct DropData;
    impl DataHandler for DropData {
        fn inbound(&self, _: &DataSender<'_>, _: DataKind, _: &str, _: &[u8]) -> DataVerdict {
            DataVerdict::Drop
        }
    }

    #[tokio::test]
    async fn resolved_room_pair_reaches_actual_media_engine_without_global_crosstalk() {
        let mut cfg = super::tests::test_config();
        cfg.room.playout_delay = Some((100, 200));
        let net = NetRouter::start(NetConfig {
            udp_enabled: false,
            udp_port: None,
            port_range: (0, 0),
            tcp_port: None,
            interfaces: vec![LocalInterface {
                bind: std::net::Ipv4Addr::LOCALHOST.into(),
                advertise: std::net::Ipv4Addr::LOCALHOST.into(),
            }],
        })
        .await
        .unwrap();
        let mut prior_sid = None;
        for (min, max, expected) in [
            (None, None, Some((100, 200))),
            (Some(30), None, Some((30, 0))),
            (None, Some(90), Some((0, 90))),
            (Some(30), Some(90), Some((30, 90))),
            (Some(0), Some(0), Some((100, 200))),
        ] {
            let room = Room::new(
                RoomKey::new(ProjectId::local(), "per-generation-playout"),
                Arc::new(RoomPolicy::from(&cfg)),
                Arc::new(DropData),
                &RoomConfig {
                    min_playout_delay: min,
                    max_playout_delay: max,
                    ..Default::default()
                },
                Instant::now(),
            );
            let sid = room.sid().clone();
            if let Some(previous) = prior_sid {
                assert_ne!(sid, previous);
            }
            prior_sid = Some(sid);
            let snapshot = Arc::new(Mutex::new(RoomSnapshot {
                info: room.info(),
                stored: room.published_room(),
                participants: 0,
                tracks_in: 0,
                tracks_out: 0,
                tracks_in_kinds: Default::default(),
                tracks_out_kinds: Default::default(),
                bytes_in: 0,
                bytes_out: 0,
                packets_in: 0,
                packets_out: 0,
                nacks_incoming: 0,
                nacks_outgoing: 0,
                retransmit_bytes_out: 0,
                retransmit_packets_out: 0,
                fec: Default::default(),
                rtx_capped_audio: 0,
                rtx_capped_video: 0,
                packet_trailers: Default::default(),
                estimated_capacity_bps: 0,
                allocated_bps: 0,
                allocation_overshoot_bps: 0,
                paused_video_tracks: 0,
                probe_attempts: 0,
                probe_successes: 0,
                probe_failures: 0,
                congestion_events: 0,
            }));
            let (tx, rx) = mpsc::channel(ROOM_INBOX);
            let task = RoomTask::new(
                room,
                &cfg,
                net.clone(),
                Arc::new(NullSink),
                snapshot,
                tx,
                rx,
            )
            .unwrap();
            assert_eq!(task.engine.playout_delay(), expected);
            assert_eq!(cfg.room.playout_delay, Some((100, 200)));
        }
        net.shutdown();
    }
    #[tokio::test]
    async fn agent_effect_backpressure_preserves_launch_and_real_result_is_generation_guarded() {
        let (manager, net) = super::tests::dispatch_manager().await;
        let (events, mut receiver) = mpsc::channel(1);
        manager.attach_agent_events(events).unwrap();
        let key = RoomKey::new(ProjectId::local(), "agent-generation");
        let original = manager
            .create_room(key.clone(), Default::default())
            .await
            .unwrap();
        let dispatch = manager
            .create_agent_dispatch(
                &key,
                AgentDispatchOptions {
                    id: "AD_named".into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        // A full channel must not discard the next accepted create effect.
        let first = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            first,
            crate::api::AgentWorkEvent::Launch(ref work) if work.job_type == 0
        ));
        let second = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(second,crate::api::AgentWorkEvent::Launch(ref work) if work.dispatch.id==dispatch.id && work.job_type==0)
        );
        let job = crate::api::AgentJobRecord {
            id: "AJ_adapter_result".into(),
            dispatch_id: dispatch.id.clone(),
            job_type: 0,
            room: original.clone(),
            participant: None,
            namespace: String::new(),
            metadata: String::new(),
            agent_name: String::new(),
            deployment: String::new(),
            attributes: BTreeMap::new(),
            enable_recording: false,
            enable_redaction: false,
            thread_id: String::new(),
            thread_session_channel: 0,
            state: Some(crate::api::AgentJobState {
                status: 1,
                error: String::new(),
                started_at_ns: 1,
                accepted_at_ns: 0,
                assigned_at_ns: 0,
                ended_at_ns: 0,
                updated_at_ns: 1,
                participant_identity: "agent".into(),
                worker_id: "AW_fixture".into(),
                ..Default::default()
            }),
        };
        manager
            .commit_agent_job(&key, original.sid.clone(), job.clone())
            .await
            .unwrap();
        manager
            .commit_agent_job(&key, original.sid.clone(), job.clone())
            .await
            .unwrap();
        assert_eq!(
            manager
                .list_agent_dispatches(&key, Some("AD_named"))
                .await
                .unwrap()[0]
                .jobs
                .len(),
            1
        );
        manager.delete_room(&key).await.unwrap();
        assert!(matches!(
            receiver.recv().await.unwrap(),
            crate::api::AgentWorkEvent::RoomClosed { .. }
        ));
        let replacement = manager
            .create_room(key.clone(), Default::default())
            .await
            .unwrap();
        assert_ne!(replacement.sid, original.sid);
        receiver.recv().await.unwrap();
        assert!(matches!(
            manager.commit_agent_job(&key, original.sid, job).await,
            Err(ApiError::NotFound(_))
        ));
        assert!(
            manager
                .list_agent_dispatches(&key, None)
                .await
                .unwrap()
                .iter()
                .all(|d| d.jobs.is_empty())
        );
        manager.delete_room(&key).await.unwrap();
        receiver.recv().await.unwrap();
        net.shutdown();
    }
}

#[cfg(test)]
mod participant_api_owner_tests {
    use super::*;
    use crate::net::{LocalInterface, NetConfig};
    use rtc_core::data::{DataHandler, DataSender, DataVerdict};
    use rtc_core::events::NullSink;
    use std::net::Ipv4Addr;

    struct DropData;
    impl DataHandler for DropData {
        fn inbound(&self, _: &DataSender<'_>, _: DataKind, _: &str, _: &[u8]) -> DataVerdict {
            DataVerdict::Drop
        }
    }
    async fn manager(live: bool) -> (crate::RoomManager, NetRouter) {
        let mut cfg = super::tests::test_config();
        cfg.enable_psrpc_for_get_list_participants = live;
        let net = NetRouter::start(NetConfig {
            udp_enabled: false,
            udp_port: None,
            port_range: (0, 0),
            tcp_port: None,
            interfaces: vec![LocalInterface {
                bind: Ipv4Addr::LOCALHOST.into(),
                advertise: Ipv4Addr::LOCALHOST.into(),
            }],
        })
        .await
        .unwrap();
        let manager = crate::RoomManager::new(crate::RuntimeDeps {
            config: Arc::new(cfg),
            net: net.clone(),
            events: Arc::new(NullSink),
            data: Arc::new(DropData),
        });
        (manager, net)
    }

    #[tokio::test]
    async fn live_participant_reads_wait_for_a_real_late_room_owner_inside_original_deadline() {
        let (manager, net) = manager(true).await;
        let key = RoomKey::new(ProjectId::local(), "late-live-owner");
        let a = manager.clone();
        let ka = key.clone();
        let list = tokio::spawn(async move {
            a.list_participants_for_api(&ka, Duration::from_secs(3))
                .await
        });
        let a = manager.clone();
        let ka = key.clone();
        let get = tokio::spawn(async move {
            a.get_participant_for_api(&ka, &Identity("absent".into()), Duration::from_secs(3))
                .await
        });
        tokio::task::yield_now().await;
        assert!(
            !list.is_finished(),
            "no owner is not immediate empty success"
        );
        assert!(!get.is_finished(), "no owner is not cached NotFound");
        manager
            .create_room(key.clone(), crate::CreateRoomOptions::default())
            .await
            .unwrap();
        assert!(
            list.await.unwrap().unwrap().is_empty(),
            "real newly registered owner answers its actual empty room"
        );
        assert_eq!(
            get.await.unwrap(),
            Err(ApiError::NotFound("participant does not exist".into())),
            "active owner provides the actual participant lookup error"
        );
        manager.delete_room(&key).await.unwrap();
        net.shutdown();
    }

    #[tokio::test]
    async fn live_no_owner_deadline_and_cached_store_absence_are_distinct() {
        let (live, live_net) = manager(true).await;
        let key = RoomKey::new(ProjectId::local(), "never-created");
        let duration = Duration::from_millis(20);
        let at = Instant::now();
        let absent = Identity("absent".into());
        let (list, get) = tokio::join!(
            live.list_participants_for_api(&key, duration),
            live.get_participant_for_api(&key, &absent, duration)
        );
        assert_eq!(
            list,
            Err(ApiError::Unavailable("no response from servers".into()))
        );
        assert_eq!(
            get,
            Err(ApiError::Unavailable("no response from servers".into()))
        );
        assert!(
            at.elapsed() >= duration,
            "configured owner deadline must actually elapse"
        );
        let (cached, cached_net) = manager(false).await;
        assert!(
            tokio::time::timeout(
                Duration::from_secs(1),
                cached.list_participants_for_api(&key, duration)
            )
            .await
            .unwrap()
            .unwrap()
            .is_empty()
        );
        assert_eq!(
            cached
                .get_participant_for_api(&key, &Identity("absent".into()), duration)
                .await,
            Err(ApiError::NotFound("participant does not exist".into()))
        );
        live_net.shutdown();
        cached_net.shutdown();
    }

    #[tokio::test]
    async fn cancelled_waiter_does_not_block_a_later_actual_owner_or_other_reader() {
        let (manager, net) = manager(true).await;
        let key = RoomKey::new(ProjectId::local(), "cancelled-owner-wait");
        let a = manager.clone();
        let ka = key.clone();
        let cancelled = tokio::spawn(async move {
            a.list_participants_for_api(&ka, Duration::from_secs(3))
                .await
        });
        tokio::task::yield_now().await;
        assert!(!cancelled.is_finished());
        cancelled.abort();
        assert!(cancelled.await.unwrap_err().is_cancelled());
        let a = manager.clone();
        let ka = key.clone();
        let surviving = tokio::spawn(async move {
            a.list_participants_for_api(&ka, Duration::from_secs(3))
                .await
        });
        tokio::task::yield_now().await;
        assert!(!surviving.is_finished());
        manager
            .create_room(key.clone(), crate::CreateRoomOptions::default())
            .await
            .unwrap();
        assert!(surviving.await.unwrap().unwrap().is_empty());
        manager.delete_room(&key).await.unwrap();
        assert_eq!(
            manager
                .list_participants_for_api(&key, Duration::from_millis(20))
                .await,
            Err(ApiError::Unavailable("no response from servers".into())),
            "deleted owner is not empty cached success"
        );
        net.shutdown();
    }
}

#[cfg(test)]
mod owner_metadata_api_tests {
    use super::*;
    use crate::net::{LocalInterface, NetConfig};
    use rtc_core::data::{DataHandler, DataSender, DataVerdict};
    use rtc_core::events::NullSink;
    use rtc_core::permission::{Grants, VideoGrant};
    use rtc_core::session::*;
    use std::net::Ipv4Addr;
    struct DropData;
    impl DataHandler for DropData {
        fn inbound(&self, _: &DataSender<'_>, _: DataKind, _: &str, _: &[u8]) -> DataVerdict {
            DataVerdict::Drop
        }
    }
    pub(super) fn owner_params(identity: &str, protocol: i32, single_pc: bool) -> JoinParams {
        JoinParams {
            room: RoomKey::new(ProjectId::local(), "r1"),
            grants: Grants {
                identity: identity.into(),
                video: VideoGrant {
                    room_join: true,
                    room: "r1".into(),
                    ..Default::default()
                },
                ..Default::default()
            },
            identity: identity.into(),
            name: String::new(),
            metadata: String::new(),
            attributes: BTreeMap::new(),
            client: ClientMeta {
                sdk: SdkKind::Js,
                protocol,
                ..Default::default()
            },
            capabilities: ClientCapabilities {
                video_publication_requires_rtp: false,
                codec_switch_requires_renegotiation: false,
                incomplete_rtcp_sender_reports: false,
                ice_tcp: true,
                one_shot: false,
                subscriber_primary: true,
                speaker_changed: true,
                connection_quality: true,
                ice_lite: true,
                unpublish: true,
                fast_start: true,
                disconnected_update: true,
                sync_stream_id: true,
                disable_playout_delay_for_sync: false,
                connection_quality_lost: true,
                identity_based_reconnection: true,
                regions_in_leave: true,
                non_error_signal_response: true,
                request_response: true,
                audio_red: true,
                suppress_reconnect_response: false,
                ignores_answer_codec_order: false,
            },
            auto_subscribe: true,
            auto_subscribe_data_track: false,
            adaptive_stream: false,
            single_pc,
            disable_ice_lite: false,
            subscriber_allow_pause: None,
            reconnect: false,
            reconnect_reason: 0,
            candidate_protocol: Default::default(),
            last_pong_timestamp: 0,
            participant_sid: None,
            add_tracks: vec![],
            publisher_offer: None,
        }
    }
    async fn setup() -> (crate::RoomManager, NetRouter, RoomKey, SessionHandle) {
        let mut config = super::tests::test_config();
        config.limits.max_participant_name_length = -1;
        setup_with_config(config).await
    }

    #[tokio::test]
    async fn token_revocation_refreshes_unchanged_permissions() {
        let mut config = super::tests::test_config();
        config.token_revocation.enabled = true;
        let (manager, net, key, mut session) = setup_with_config(config).await;
        let before = manager.get_participant(&key, &session.identity).await.unwrap();
        manager
            .update_participant(
                &key,
                &session.identity,
                ParticipantUpdate {
                    permission: Some(before.permission.clone()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while let Some(output) = session.output.recv().await {
                if let SessionOutput::Signal(SignalEvent::ClaimsChanged(claims)) = output {
                    assert_eq!(claims.participant.permission, before.permission);
                    return;
                }
            }
            panic!("session closed before token refresh");
        })
        .await
        .unwrap();
        drop(session);
        manager.close_all().await;
        net.shutdown();
    }

    async fn setup_with_config(
        config: ServerConfig,
    ) -> (crate::RoomManager, NetRouter, RoomKey, SessionHandle) {
        let net = NetRouter::start(NetConfig {
            udp_enabled: false,
            udp_port: None,
            port_range: (0, 0),
            tcp_port: None,
            interfaces: vec![LocalInterface {
                bind: Ipv4Addr::LOCALHOST.into(),
                advertise: Ipv4Addr::LOCALHOST.into(),
            }],
        })
        .await
        .unwrap();
        let manager = crate::RoomManager::new(crate::RuntimeDeps {
            config: Arc::new(config),
            net: net.clone(),
            events: Arc::new(NullSink),
            data: Arc::new(DropData),
        });
        let mut params = owner_params("runtime-owner", 17, true);
        params.name = "existing".into();
        params.grants.video.can_update_own_metadata = Some(false);
        let key = params.room.clone();
        let session = manager.join(params).await.unwrap();
        (manager, net, key, session)
    }

    #[tokio::test]
    async fn owner_runtime_api_rejection_is_real_owner_call_without_identity_permission_mutation() {
        let (manager, net, key, session) = setup().await;
        assert!(matches!(
            manager
                .update_participant(&key, &"missing".into(), ParticipantUpdate::default())
                .await,
            Err(ApiError::NotFound(_))
        ));
        let before = manager
            .get_participant(&key, &"runtime-owner".into())
            .await
            .unwrap();
        let mut permission = before.permission.clone();
        permission.can_publish = !permission.can_publish;
        let outcome = manager
            .update_participant(
                &key,
                &"runtime-owner".into(),
                ParticipantUpdate {
                    name: String::new(),
                    metadata: "attempted-runtime".into(),
                    attributes: BTreeMap::from([("x".into(), "é".into())]),
                    permission: Some(permission),
                },
            )
            .await;
        let after = manager
            .get_participant(&key, &"runtime-owner".into())
            .await
            .unwrap();
        // Close genuine task/network resources before expected baseline RED.
        drop(session);
        manager.close_all().await;
        net.shutdown();
        assert_eq!(
            outcome.unwrap_err().to_string(),
            "name length exceeds limits"
        );
        assert_eq!(after.name, before.name);
        assert_eq!(after.metadata, before.metadata);
        assert_eq!(after.attributes, before.attributes);
        assert_eq!(after.permission, before.permission);
    }

    #[tokio::test]
    async fn owner_runtime_rejection_delivers_actual_attempt_echo_to_existing_session() {
        let (manager, net, key, mut session) = setup().await;
        let before = manager
            .get_participant(&key, &"runtime-owner".into())
            .await
            .unwrap();
        assert!(
            !before.permission.can_update_metadata,
            "admin owner update is distinct from own-metadata permission"
        );
        let attributes =
            BTreeMap::from([("x".into(), "é".into()), ("remove".into(), String::new())]);
        assert_eq!(
            manager
                .update_participant(
                    &key,
                    &"runtime-owner".into(),
                    ParticipantUpdate {
                        name: String::new(),
                        metadata: "attempted-runtime".into(),
                        attributes: attributes.clone(),
                        permission: None
                    }
                )
                .await
                .unwrap_err()
                .to_string(),
            "name length exceeds limits"
        );
        let request = tokio::time::timeout(Duration::from_secs(2), async {
            while let Some(output) = session.output.recv().await {
                if let SessionOutput::Signal(SignalEvent::OwnedMetadataRequestResponse {
                    request,
                    outcome,
                    message,
                }) = output
                {
                    assert_eq!(outcome, rtc_core::session::RequestOutcome::LimitExceeded);
                    assert_eq!(message, "exceeds name length limit");
                    return request;
                }
            }
            panic!("actual session closed without owner rejection echo");
        })
        .await
        .expect("actual RoomTask output, no injected SignalEvent");
        assert_eq!(request.request_id, 0);
        assert!(request.name.is_empty());
        assert_eq!(request.metadata, "attempted-runtime");
        assert_eq!(request.attributes, attributes);
        drop(session);
        manager.close_all().await;
        net.shutdown();
    }
}

#[cfg(test)]
mod auto_egress_creation_tests {
    use super::tests::dispatch_manager;
    use super::*;
    use rtc_core::permission::RoomConfig;
    #[tokio::test]
    async fn create_lease_holds_idle_generation_and_returns_latest_same_sid_snapshot() {
        let (manager, net) = dispatch_manager().await;
        let key = RoomKey::new(ProjectId::local(), "auto-egress-held");
        let opts = crate::CreateRoomOptions {
            config: RoomConfig {
                empty_timeout_s: Some(1),
                ..Default::default()
            },
        };
        let a = manager.clone();
        let b = manager.clone();
        let (left, right) = tokio::join!(
            a.create_room_lease(key.clone(), opts.clone()),
            b.create_room_lease(key.clone(), opts),
        );
        let left = left.unwrap();
        let right = right.unwrap();
        assert_eq!(left.snapshot().sid, right.snapshot().sid);
        assert_ne!(left.created(), right.created());
        let old_sid = left.snapshot().sid;
        drop(right);
        // Represents a real external initialization await, not simulated worker
        // success. Real clock exceeds the configured empty timeout.
        tokio::time::sleep(Duration::from_millis(2200)).await;
        assert!(manager.room_exists(&key), "hold must defeat idle expiry");
        manager
            .update_room_metadata(&key, "changed-during-launch".into())
            .await
            .unwrap();
        assert_eq!(left.snapshot().sid, old_sid);
        assert_eq!(
            left.current_snapshot().await.metadata,
            "changed-during-launch"
        );
        drop(left); // same behavior on worker error/caller cancellation
        tokio::time::timeout(Duration::from_secs(3), async {
            while manager.room_exists(&key) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("released empty room must close normally");
        let fresh = manager
            .create_room_lease(key.clone(), Default::default())
            .await
            .unwrap();
        assert!(fresh.created());
        assert_ne!(fresh.snapshot().sid, old_sid);
        drop(fresh);
        manager.close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn explicit_delete_and_recreate_are_not_blocked_or_released_by_old_lease() {
        let (manager, net) = dispatch_manager().await;
        let key = RoomKey::new(ProjectId::local(), "auto-egress-explicit-close");
        let old = manager
            .create_room_lease(key.clone(), Default::default())
            .await
            .unwrap();
        let old_sid = old.snapshot().sid;
        manager.delete_room(&key).await.unwrap();
        let new = manager
            .create_room_lease(
                key.clone(),
                crate::CreateRoomOptions {
                    config: RoomConfig {
                        empty_timeout_s: Some(1),
                        metadata: Some("replacement-generation".into()),
                        ..Default::default()
                    },
                },
            )
            .await
            .unwrap();
        assert_ne!(new.snapshot().sid, old_sid);
        let old_final = old.current_snapshot().await;
        assert_eq!(
            old_final.sid, old_sid,
            "closed original owner's final snapshot, not name lookup"
        );
        assert_ne!(old_final.metadata, "replacement-generation");
        assert_eq!(
            new.current_snapshot().await.metadata,
            "replacement-generation"
        );
        drop(old);
        tokio::time::sleep(Duration::from_millis(2200)).await;
        assert!(manager.room_exists(&key));
        assert_eq!(
            manager.list_rooms(&key.project, std::slice::from_ref(&key.name))[0].sid,
            new.snapshot().sid
        );
        drop(new);
        manager.close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn aborting_actual_lease_holder_releases_only_its_generation() {
        let (manager, net) = dispatch_manager().await;
        let key = RoomKey::new(ProjectId::local(), "auto-egress-cancel-owner");
        let owned = manager.clone();
        let owned_key = key.clone();
        let (acquired, ready) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let lease = owned
                .create_room_lease(
                    owned_key,
                    crate::CreateRoomOptions {
                        config: RoomConfig {
                            empty_timeout_s: Some(1),
                            ..Default::default()
                        },
                    },
                )
                .await
                .unwrap();
            let _ = acquired.send(lease.snapshot().sid);
            // This pending initialization represents cancellation lifetime only;
            // no worker reply or worker error is fabricated by this test.
            std::future::pending::<()>().await;
            drop(lease);
        });
        let sid = tokio::time::timeout(Duration::from_secs(2), ready)
            .await
            .unwrap()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(2200)).await;
        assert_eq!(
            manager.list_rooms(&key.project, std::slice::from_ref(&key.name))[0].sid,
            sid
        );
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        tokio::time::timeout(Duration::from_secs(3), async {
            while manager.room_exists(&key) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("aborted future must release the real owner's idle hold");
        let replacement = manager
            .create_room_lease(key, Default::default())
            .await
            .unwrap();
        assert_ne!(replacement.snapshot().sid, sid);
        drop(replacement);
        manager.close_all().await;
        net.shutdown();
    }
}

#[cfg(test)]
mod automatic_recording_owner_tests {
    use super::*;
    use rtc_core::data::{DataHandler, DataSender, DataVerdict};
    use rtc_core::{
        auto_egress::*,
        permission::{Grants, RoomConfig, VideoGrant},
        session::*,
    };
    struct DropData;
    impl DataHandler for DropData {
        fn inbound(
            &self,
            _: &DataSender<'_>,
            _: rtc_core::media_api::DataKind,
            _: &str,
            _: &[u8],
        ) -> DataVerdict {
            DataVerdict::Drop
        }
    }
    use crate::automatic_recording::{RecordingExecutor, RecordingLauncher};
    use rtc_core::events::NullSink;
    use std::{future::Future, pin::Pin};
    struct Recorder(mpsc::UnboundedSender<RecordingLaunch>);
    impl RecordingLauncher for Recorder {
        fn launch(
            &self,
            _room: RoomInfo,
            action: RecordingLaunch,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>> {
            let sender = self.0.clone();
            Box::pin(async move {
                sender.send(action).map_err(|e| e.to_string())?;
                Ok(())
            })
        }
    }
    fn params(identity: &str, protocol: i32, single_pc: bool) -> JoinParams {
        JoinParams {
            room: RoomKey::new(ProjectId::local(), "r1"),
            grants: Grants {
                identity: identity.into(),
                video: VideoGrant {
                    room_join: true,
                    room: "r1".into(),
                    ..Default::default()
                },
                ..Default::default()
            },
            identity: identity.into(),
            name: String::new(),
            metadata: String::new(),
            attributes: BTreeMap::new(),
            client: ClientMeta {
                sdk: SdkKind::Js,
                protocol,
                ..Default::default()
            },
            capabilities: ClientCapabilities {
                video_publication_requires_rtp: false,
                codec_switch_requires_renegotiation: false,
                incomplete_rtcp_sender_reports: false,
                ice_tcp: true,
                one_shot: false,
                subscriber_primary: true,
                speaker_changed: true,
                connection_quality: true,
                ice_lite: true,
                unpublish: true,
                fast_start: true,
                disconnected_update: true,
                sync_stream_id: true,
                disable_playout_delay_for_sync: false,
                connection_quality_lost: true,
                identity_based_reconnection: true,
                regions_in_leave: true,
                non_error_signal_response: true,
                request_response: true,
                audio_red: true,
                suppress_reconnect_response: false,
                ignores_answer_codec_order: false,
            },
            auto_subscribe: true,
            auto_subscribe_data_track: false,
            adaptive_stream: false,
            single_pc,
            disable_ice_lite: false,
            subscriber_allow_pause: None,
            reconnect: false,
            reconnect_reason: 0,
            candidate_protocol: Default::default(),
            last_pong_timestamp: 0,
            participant_sid: None,
            add_tracks: vec![],
            publisher_offer: None,
        }
    }

    #[tokio::test]
    async fn add_track_ack_does_not_launch_until_owner_media_registration_and_duplicate_does_not_relaunch()
     {
        check_recording_registration(rtc_core::media_api::PublicationRegistration::SdpReceiver).await;
    }

    #[tokio::test]
    async fn only_the_current_publisher_frame_starts_automatic_recording() {
        check_recording_registration(rtc_core::media_api::PublicationRegistration::Pending).await;
    }

    async fn check_recording_registration(registration: rtc_core::media_api::PublicationRegistration) {
        let (manager, net) = super::tests::dispatch_manager().await;
        let cfg = manager.config();
        let now = Instant::now();
        let room = Room::new(
            RoomKey::new(ProjectId::local(), "r1"),
            Arc::new(rtc_core::config::RoomPolicy::from(cfg.as_ref())),
            Arc::new(DropData),
            &RoomConfig::default(),
            now,
        );
        let snapshot = Arc::new(Mutex::new(RoomSnapshot {
            info: room.info(),
            stored: room.published_room(),
            participants: 0,
            tracks_in: 0,
            tracks_out: 0,
            tracks_in_kinds: Default::default(),
            tracks_out_kinds: Default::default(),
            bytes_in: 0,
            bytes_out: 0,
            packets_in: 0,
            packets_out: 0,
            nacks_incoming: 0,
            nacks_outgoing: 0,
            retransmit_bytes_out: 0,
            retransmit_packets_out: 0,
            fec: Default::default(),
            rtx_capped_audio: 0,
            rtx_capped_video: 0,
            packet_trailers: Default::default(),
            estimated_capacity_bps: 0,
            allocated_bps: 0,
            allocation_overshoot_bps: 0,
            paused_video_tracks: 0,
            probe_attempts: 0,
            probe_successes: 0,
            probe_failures: 0,
            congestion_events: 0,
        }));
        let (tx, rx) = mpsc::channel(ROOM_INBOX);
        let mut task =
            RoomTask::new(room, cfg, net.clone(), Arc::new(NullSink), snapshot, tx, rx).unwrap();
        let executor = Arc::new(RecordingExecutor::default());
        let (events, mut received) = mpsc::unbounded_channel();
        executor.install(Arc::new(Recorder(events))).unwrap();
        task.initialize_recording(
            Some(AutomaticRecording {
                participant: Some(Default::default()),
                tracks: Some(Default::default()),
                ..Default::default()
            }),
            executor.clone(),
        );
        let (agent_tx, _agent_rx) = mpsc::channel(8);
        *task.agent_events.lock().unwrap() = Some(agent_tx);
        let dispatch = task.new_dispatch_record(AgentDispatchOptions {
            id: "AD_publisher".into(),
            ..Default::default()
        });
        task.publish_dispatch(&dispatch);
        let mut publisher = params("human", 17, false);
        publisher.name = "Presenter".into();
        publisher.metadata = "stage".into();
        let (reply, joined) = oneshot::channel();
        task.on_input(RoomInput::Join {
            params: Box::new(publisher),
            session_started_at: tokio::time::Instant::now().into_std(),
            reply,
        });
        let joined = joined.await.unwrap().unwrap();
        assert!(received.try_recv().is_err());
        task.room.handle_request(
            &joined.participant_sid,
            joined.generation,
            SessionRequest::AddTrack(AddTrack {
                token: 1, description_size: 0,
                cid: "actual-audio".into(),
                name: String::new(),
                kind: TrackKind::Audio,
                width: 0,
                height: 0,
                muted: false,
                disable_dtx: false,
                source: TrackSource::Microphone,
                layers: vec![],
                simulcast_codecs: vec![],
                sid: None,
                stereo: false,
                disable_red: false,
                encryption: EncryptionType::None,
                stream: String::new(),
                backup_codec_policy: BackupCodecPolicy::PreferRegression,
                audio_features: vec![],
                packet_trailer_features: vec![],
            }),
            now,
        );

        let effects = task.room.take_effects();
        let (transport, track_sid) = effects
            .iter()
            .find_map(|e| match e {
                Effect::Media(MediaCommand::ExpectTrack { transport, track }) => {
                    Some((*transport, track.sid.clone()))
                }
                _ => None,
            })
            .expect("actual AddTrack effect carries publisher transport");
        for effect in effects {
            task.execute(effect, now);
        }
        assert!(
            received.try_recv().is_err(),
            "AddTrack ACK is not media publication"
        );
        let media = MediaEvent::RemoteMediaAdded(rtc_core::media_api::RemoteMedia {
            registration,
            receiver_ssrc: None,
            participant: joined.participant_sid.clone(),
            transport,
            mid: "0".into(),
            kind: TrackKind::Audio,
            msid_track_id: "actual-audio".into(),
            rids: vec![],
            mime_type: "audio/opus".into(),
        });
        // Media only arrives over a connected (DTLS) publisher transport.
        task.room.handle_media_event(
            MediaEvent::TransportConnected {
                participant: joined.participant_sid.clone(),
                transport,
            },
            now,
        );
        task.room.handle_media_event(media.clone(), now);
        task.settle(now);
        if registration == rtc_core::media_api::PublicationRegistration::Pending {
            let frame = |transport| MediaEvent::TrackMediaStarted {
                participant: joined.participant_sid.clone(),
                transport,
                track_sid: track_sid.clone(),
                mime_type: "audio/opus".into(),
                layers: vec![],
            };
            task.room.handle_media_event(frame(TransportId::next()), now);
            task.settle(now);
            assert_eq!(task.room.published_track_count(), 0);
            assert!(received.try_recv().is_err());
            task.room.handle_media_event(frame(transport), now);
            task.settle(now);
        }
        let first = tokio::time::timeout(Duration::from_secs(2), received.recv())
            .await
            .unwrap()
            .unwrap();
        let second = tokio::time::timeout(Duration::from_secs(2), received.recv())
            .await
            .unwrap()
            .unwrap();
        let actions = [first, second];
        assert_eq!(actions.iter().filter(|a|matches!(a,RecordingLaunch::Participant{participant_sid,..}if participant_sid==&joined.participant_sid)).count(),1);
        assert_eq!(actions.iter().filter(|a|matches!(a,RecordingLaunch::Track{participant_sid,..}if participant_sid==&joined.participant_sid)).count(),1);
        task.room.handle_media_event(media, now);
        task.settle(now);
        // Go retains launchedTrackEgresses until RemoveParticipant, even
        // after unpublish or a worker failure. Replay the same track SID.
        let participant = task.room.get_participant(&joined.identity).unwrap();
        let track = participant.tracks[0].clone();
        let room = task.room.info();
        task.execute(
            Effect::Event(EngineEvent::TrackUnpublished {
                room: room.clone(),
                participant: participant.clone(),
                track: track.clone(),
            }),
            now,
        );
        task.execute(
            Effect::Event(EngineEvent::TrackPublished { room, participant, track }),
            now,
        );
        executor.drain().await;
        assert!(
            received.try_recv().is_err(),
            "duplicate actual owner publication cannot issue another worker attempt"
        );
        let jobs = task.agent_outbox.borrow();
        let published_room = task.room.published_room();
        let mut publishers = jobs.iter().filter_map(|event| match event {
            crate::api::AgentWorkEvent::Launch(job) if job.job_type == 1 => {
                assert_eq!(job.room, published_room);
                job.participant.as_ref()
            }
            _ => None,
        });
        let publisher = publishers.next().expect("first publication launches a publisher job");
        assert_eq!(publisher.sid, joined.participant_sid);
        assert_eq!(publisher.name, "Presenter");
        assert_eq!(publisher.metadata, "stage");
        assert!(publisher.tracks.iter().any(|t| t.sid == track_sid));
        assert!(publishers.next().is_none());
        net.shutdown();
    } // This recorder captures authorized work only. It returns an error so no
    // test can mistake an observed launch intention for successful worker IO.
    struct CreationRecorder(mpsc::UnboundedSender<(RoomInfo, RoomRecordingLeg)>);
    impl RecordingLauncher for CreationRecorder {
        fn launch_room(
            &self,
            room: RoomInfo,
            leg: RoomRecordingLeg,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>> {
            let sender = self.0.clone();
            Box::pin(async move {
                sender.send((room, leg)).map_err(|e| e.to_string())?;
                Ok(())
            })
        }
        fn launch(
            &self,
            _: RoomInfo,
            _: RecordingLaunch,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>> {
            Box::pin(async { Err("test only expects create-composite consumer".into()) })
        }
    }
    #[tokio::test]
    async fn direct_create_room_launches_once_and_propagates_launcher_failure() {
        let (manager, net) = super::tests::dispatch_manager().await;
        let (tx, mut rx) = mpsc::unbounded_channel();
        manager
            .attach_recording_launcher(Arc::new(CreationRecorder(tx)))
            .unwrap();
        let key = RoomKey::new(ProjectId::local(), "record-on-create");
        let opts = || crate::CreateRoomOptions {
            config: RoomConfig {
                automatic_recording: Some(AutomaticRecording {
                    room: Some(RoomCompositeRecordingPolicy::default()),
                    ..Default::default()
                }),
                ..Default::default()
            },
        };
        let (first, second) = tokio::join!(
            manager.create_room(key.clone(), opts()),
            manager.create_room(key, opts()),
        );
        let (room, leg) = rx.try_recv().expect("created room must launch recording");
        assert_eq!(room, first.unwrap().identity_only());
        assert_eq!(room.sid, second.unwrap().sid);
        assert!(matches!(leg, RoomRecordingLeg::Composite(_)));
        assert!(rx.try_recv().is_err());

        drop(rx);
        let failed = RoomKey::new(ProjectId::local(), "worker-unavailable");
        assert!(manager.create_room(failed.clone(), opts()).await.is_err());
        // Go releases the hold on failure, leaving the room registered.
        assert!(manager.room_exists(&failed));
        manager.create_room(failed, opts()).await.unwrap();
        manager.close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn owner_join_inherits_whole_preset_and_existing_owner_does_not_relaunch() {
        let (_, net) = super::tests::dispatch_manager().await;
        let mut config = super::tests::test_config();
        config.room.presets.insert(
            "record".into(),
            Some(RoomConfig {
                automatic_recording: Some(AutomaticRecording {
                    room: Some(RoomCompositeRecordingPolicy {
                        layout: "preset-layout".into(),
                        audio_only: true,
                        ..Default::default()
                    }),
                    tracks: Some(Default::default()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        );
        config.room.presets.insert(
            "dual".into(),
            Some(RoomConfig {
                automatic_recording: Some(AutomaticRecording {
                    room: Some(RoomCompositeRecordingPolicy {
                        layout: "preset-layout".into(),
                        ..Default::default()
                    }),
                    // `livekit.StartEgressRequest{room_name:"v2"}`, the shape a
                    // v2 YAML preset produces.
                    room_egress_wire: Some(vec![0x0a, 0x02, b'v', b'2']),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        );
        let manager = crate::RoomManager::new(crate::RuntimeDeps {
            config: Arc::new(config),
            net: net.clone(),
            events: Arc::new(NullSink),
            data: Arc::new(DropData),
        });
        let (tx, mut rx) = mpsc::unbounded_channel();
        manager
            .attach_recording_launcher(Arc::new(CreationRecorder(tx)))
            .unwrap();
        let mut first = params("first", 17, false);
        first.grants.room_preset = "record".into();
        let one = manager.join(first.clone()).await.unwrap();
        let (room, leg) = rx.try_recv().unwrap();
        let RoomRecordingLeg::Composite(policy) = leg else {
            panic!("a v1-only preset launches the composite arm");
        };
        assert_eq!(policy.layout, "preset-layout");
        assert!(policy.audio_only);
        let mut second = params("second", 17, false);
        second.grants.room_preset = "missing-but-existing-owner".into();
        let two = manager.join(second).await.unwrap();
        assert!(rx.try_recv().is_err());
        assert_eq!(room.name.0, "r1");
        let mut empty = params("third", 17, false);
        empty.room = RoomKey::new(ProjectId::local(), "explicit-empty");
        empty.grants.video.room = "explicit-empty".into();
        empty.grants.room_preset = "record".into();
        empty.grants.room_config = Some(RoomConfig {
            automatic_recording: Some(Default::default()),
            ..Default::default()
        });
        let three = manager.join(empty).await.unwrap();
        assert!(
            rx.try_recv().is_err(),
            "empty Egress suppresses entire preset including composite"
        );
        let mut dual = params("fourth", 17, false);
        dual.room = RoomKey::new(ProjectId::local(), "dual-arms");
        dual.grants.video.room = "dual-arms".into();
        dual.grants.room_preset = "dual".into();
        let four = manager.join(dual).await.unwrap();
        let (_, leg) = rx.try_recv().unwrap();
        assert_eq!(
            leg,
            RoomRecordingLeg::StartEgress(vec![0x0a, 0x02, b'v', b'2']),
            "presence of the v2 arm outranks the v1 composite in one generation"
        );
        assert!(
            rx.try_recv().is_err(),
            "one created generation issues one room-level launch"
        );
        drop((one, two, three, four));
        manager.close_all().await;
        net.shutdown();
    }

    struct IntentOnly(mpsc::UnboundedSender<RecordingLaunch>);
    impl RecordingLauncher for IntentOnly {
        fn launch(
            &self,
            _: RoomInfo,
            action: RecordingLaunch,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>> {
            let sender = self.0.clone();
            Box::pin(async move {
                sender.send(action).map_err(|e| e.to_string())?;
                Err("owner-boundary capture; no worker was called".into())
            })
        }
    }
    async fn video_owner() -> (
        RoomTask,
        Arc<RecordingExecutor>,
        mpsc::UnboundedReceiver<RecordingLaunch>,
        NetRouter,
    ) {
        let (manager, net) = super::tests::dispatch_manager().await;
        let mut cfg = manager.config().as_ref().clone();
        if !cfg
            .room
            .enabled_codecs
            .iter()
            .any(|c| c.mime.eq_ignore_ascii_case("video/vp8"))
        {
            cfg.room.enabled_codecs.push(CodecSpec {
                mime: "video/VP8".into(),
                fmtp_line: String::new(),
            });
        }
        let now = Instant::now();
        let room = Room::new(
            RoomKey::new(ProjectId::local(), "r1"),
            Arc::new(rtc_core::config::RoomPolicy::from(&cfg)),
            Arc::new(DropData),
            &RoomConfig::default(),
            now,
        );
        let snapshot = Arc::new(Mutex::new(RoomSnapshot {
            info: room.info(),
            stored: room.published_room(),
            participants: 0,
            tracks_in: 0,
            tracks_out: 0,
            tracks_in_kinds: Default::default(),
            tracks_out_kinds: Default::default(),
            bytes_in: 0,
            bytes_out: 0,
            packets_in: 0,
            packets_out: 0,
            nacks_incoming: 0,
            nacks_outgoing: 0,
            retransmit_bytes_out: 0,
            retransmit_packets_out: 0,
            fec: Default::default(),
            rtx_capped_audio: 0,
            rtx_capped_video: 0,
            packet_trailers: Default::default(),
            estimated_capacity_bps: 0,
            allocated_bps: 0,
            allocation_overshoot_bps: 0,
            paused_video_tracks: 0,
            probe_attempts: 0,
            probe_successes: 0,
            probe_failures: 0,
            congestion_events: 0,
        }));
        let (tx, rx) = mpsc::channel(ROOM_INBOX);
        let mut task = RoomTask::new(
            room,
            &cfg,
            net.clone(),
            Arc::new(NullSink),
            snapshot,
            tx,
            rx,
        )
        .unwrap();
        let executor = Arc::new(RecordingExecutor::default());
        let (send, receive) = mpsc::unbounded_channel();
        executor.install(Arc::new(IntentOnly(send))).unwrap();
        task.initialize_recording(
            Some(AutomaticRecording {
                room: None,
                participant: Some(Default::default()),
                tracks: Some(Default::default()),
                ..Default::default()
            }),
            executor.clone(),
        );
        (task, executor, receive, net)
    }
    #[tokio::test]
    async fn closed_agent_bridge_releases_unsent_launches() {
        let (mut task, _, _, net) = video_owner().await;
        let (tx, rx) = mpsc::channel(1);
        *task.agent_events.lock().unwrap() = Some(tx);
        let dispatch = task.new_dispatch_record(AgentDispatchOptions {
            id: "AD_closed".into(),
            ..Default::default()
        });
        task.publish_dispatch(&dispatch);
        assert_eq!(task.agent_inflight[&dispatch.id].len(), 1);
        let (reply, deleted) = oneshot::channel();
        task.on_api(ApiCall::DeleteAgentDispatch(dispatch.id.clone(), reply), Instant::now());
        deleted.await.unwrap().unwrap();
        assert!(task.agent_draining.contains_key(&dispatch.id));
        drop(rx);
        task.flush_agent_outbox().await;
        assert!(task.agent_inflight.is_empty());
        assert!(task.agent_draining.is_empty());
        task.launch_agent_targets(Some(&dispatch), None, 0);
        assert!(task.agent_outbox.borrow().is_empty());
        assert!(task.agent_inflight.is_empty());
        net.shutdown();
    }

    async fn owner_join(task: &mut RoomTask, request: JoinParams) -> SessionHandle {
        let (reply, result) = oneshot::channel();
        task.on_input(RoomInput::Join {
            params: Box::new(request),
            session_started_at: tokio::time::Instant::now().into_std(),
            reply,
        });
        result.await.unwrap().unwrap()
    }
    mod publisher_answer_enqueue_tests {
        use super::*;

        async fn join_with_bounded_queue(
            task: &mut RoomTask,
            identity: &str,
            one_shot: bool,
        ) -> SessionHandle {
            let mut request = params(identity, 17, false);
            request.capabilities.one_shot = one_shot;
            let mut joined = owner_join(task, request).await;
            // Isolate enqueue admission from join traffic, using a real bounded queue.
            let (tx, rx) = mpsc::channel(1);
            task.sessions.get_mut(&joined.participant_sid).unwrap().tx = tx;
            joined.output = rx;
            task.room.take_effects();
            joined
        }

        fn answer() -> SignalEvent {
            SignalEvent::Answer {
                sdp: "v=0\r\n".into(),
                id: 59,
                mid_to_track_id: BTreeMap::from([("0".into(), "TR_answer".into())]),
            }
        }

        fn enqueue_answer(task: &mut RoomTask, sid: &ParticipantSid, now: Instant) {
            task.execute(
                Effect::Signal {
                    to: sid.clone(),
                    event: answer(),
                },
                now,
            );
        }

        fn receive_answer(joined: &mut SessionHandle) {
            let SessionOutput::Signal(SignalEvent::Answer {
                sdp,
                id,
                mid_to_track_id,
            }) = joined.output.try_recv().expect("Answer must be enqueued")
            else {
                panic!("expected the accepted Answer payload");
            };
            assert_eq!(sdp, "v=0\r\n");
            assert_eq!(id, 59);
            assert_eq!(
                mid_to_track_id,
                BTreeMap::from([("0".into(), "TR_answer".into())])
            );
            assert!(matches!(
                joined.output.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
        }

        fn tick_resends(task: &mut RoomTask, now: Instant) -> Vec<ParticipantSid> {
            task.room.tick(now);
            task.room
                .take_effects()
                .into_iter()
                .filter_map(|effect| match effect {
                    Effect::Media(MediaCommand::ResendSubscribedQualities { participant }) => {
                        Some(participant)
                    }
                    _ => None,
                })
                .collect()
        }

        #[tokio::test]
        async fn successful_answer_arms_once_after_two_seconds_including_one_shot() {
            for one_shot in [false, true] {
                let (mut task, _, _, net) = video_owner().await;
                let mut joined = join_with_bounded_queue(&mut task, "owner", one_shot).await;
                let now = Instant::now();
                task.room_deadline = task.room.tick(now);
                assert!(task.room_deadline > now + Duration::from_secs(2));
                enqueue_answer(&mut task, &joined.participant_sid, now);
                assert_eq!(task.room_deadline, now + Duration::from_secs(2));
                receive_answer(&mut joined);
                assert!(task.sessions.contains_key(&joined.participant_sid));
                assert!(tick_resends(&mut task, now + Duration::from_millis(1999)).is_empty());
                assert_eq!(
                    tick_resends(&mut task, now + Duration::from_secs(2)),
                    [joined.participant_sid.clone()]
                );
                assert!(tick_resends(&mut task, now + Duration::from_secs(8)).is_empty());
                net.shutdown();
            }
        }

        #[tokio::test]
        async fn successful_answer_preserves_an_earlier_room_deadline() {
            let (mut task, _, _, net) = video_owner().await;
            let mut joined = join_with_bounded_queue(&mut task, "owner", false).await;
            let now = Instant::now();
            task.room_deadline = now + Duration::from_millis(500);
            enqueue_answer(&mut task, &joined.participant_sid, now);
            receive_answer(&mut joined);
            assert_eq!(task.room_deadline, now + Duration::from_millis(500));
            task.room_deadline = task.room.tick(task.room_deadline);
            assert_eq!(task.room_deadline, now + Duration::from_secs(2));
            assert_eq!(
                tick_resends(&mut task, now + Duration::from_secs(2)),
                [joined.participant_sid.clone()]
            );
            net.shutdown();
        }

        #[tokio::test]
        async fn offer_does_not_arm_and_one_shot_still_filters_it() {
            for one_shot in [false, true] {
                let (mut task, _, _, net) = video_owner().await;
                let mut joined = join_with_bounded_queue(&mut task, "owner", one_shot).await;
                let now = Instant::now();
                task.execute(
                    Effect::Signal {
                        to: joined.participant_sid.clone(),
                        event: SignalEvent::Offer {
                            sdp: "v=0\r\n".into(),
                            id: 59,
                            mid_to_track_id: BTreeMap::new(),
                        },
                    },
                    now,
                );
                if !one_shot {
                    assert!(matches!(
                        joined.output.try_recv(),
                        Ok(SessionOutput::Signal(SignalEvent::Offer {
                            sdp, id: 59, mid_to_track_id,
                        })) if sdp == "v=0\r\n" && mid_to_track_id.is_empty()
                    ));
                }
                assert!(matches!(
                    joined.output.try_recv(),
                    Err(mpsc::error::TryRecvError::Empty)
                ));
                assert!(task.sessions.contains_key(&joined.participant_sid));
                for millis in [1999, 2000, 8000] {
                    assert!(
                        tick_resends(&mut task, now + Duration::from_millis(millis)).is_empty()
                    );
                }
                net.shutdown();
            }
        }

        #[derive(Clone, Copy, Debug)]
        enum FailedQueue {
            Full,
            Closed,
            Missing,
        }

        async fn failed_answer_does_not_change_due(earlier_success: bool) {
            for failure in [FailedQueue::Full, FailedQueue::Closed, FailedQueue::Missing] {
                for one_shot in [false, true] {
                    let (mut task, _, _, net) = video_owner().await;
                    let mut joined = join_with_bounded_queue(&mut task, "owner", one_shot).await;
                    let sid = joined.participant_sid.clone();
                    let now = Instant::now();
                    if earlier_success {
                        enqueue_answer(&mut task, &sid, now);
                        receive_answer(&mut joined);
                    }
                    match failure {
                        FailedQueue::Full => task.sessions[&sid]
                            .tx
                            .try_send(SessionOutput::Close)
                            .expect("fill the single-slot queue"),
                        FailedQueue::Closed => joined.output.close(),
                        FailedQueue::Missing => {
                            task.sessions.remove(&sid).unwrap();
                        }
                    }
                    let deadline_before = task.room_deadline;
                    enqueue_answer(&mut task, &sid, now + Duration::from_secs(1));
                    assert_eq!(task.room_deadline, deadline_before);
                    assert!(!task.sessions.contains_key(&sid), "{failure:?}");
                    if matches!(failure, FailedQueue::Full) {
                        assert!(matches!(joined.output.try_recv(), Ok(SessionOutput::Close)));
                    }
                    assert!(matches!(
                        joined.output.try_recv(),
                        Err(mpsc::error::TryRecvError::Disconnected)
                    ));
                    assert!(tick_resends(&mut task, now + Duration::from_millis(1999)).is_empty());
                    let expected = if earlier_success { vec![sid] } else { vec![] };
                    assert_eq!(
                        tick_resends(&mut task, now + Duration::from_secs(2)),
                        expected,
                        "{failure:?}, one_shot={one_shot}"
                    );
                    for seconds in [3, 8, 9] {
                        assert!(
                            tick_resends(&mut task, now + Duration::from_secs(seconds)).is_empty()
                        );
                    }
                    net.shutdown();
                }
            }
        }

        #[tokio::test]
        async fn service_operation_distinguishes_success_from_backpressure() {
            let (mut task, _, _, net) = video_owner().await;
            let counters = Arc::new(rtc_media::PeerConnectionCounters::default());
            task.set_peer_connection_counters(counters.clone());
            let joined = owner_join(&mut task, params("owner", 17, false)).await;
            let sid = joined.participant_sid.clone();
            let now = Instant::now();
            task.settle(now);
            let (tx, _rx) = mpsc::channel(1);
            task.sessions.get_mut(&sid).unwrap().tx = tx;
            enqueue_answer(&mut task, &sid, now);
            enqueue_answer(&mut task, &sid, now);
            let rows = counters.service_operations();
            assert!(rows.contains(&("participant_join", "", 1)), "{rows:?}");
            assert!(rows.contains(&("answer", "", 1)), "{rows:?}");
            assert!(rows.contains(&("answer", "write_message", 1)), "{rows:?}");
            net.shutdown();
        }

        #[tokio::test]
        async fn full_closed_and_missing_session_do_not_arm() {
            failed_answer_does_not_change_due(false).await;
        }

        #[tokio::test]
        async fn later_failed_answer_does_not_extend_successful_answers_due() {
            failed_answer_does_not_change_due(true).await;
        }

        #[tokio::test]
        async fn accepted_answer_only_arms_its_target_owner() {
            let (mut task, _, _, net) = video_owner().await;
            let mut owner = owner_join(&mut task, params("owner", 17, false)).await;
            let mut other = join_with_bounded_queue(&mut task, "other", false).await;
            // Replace the owner's queue only after both joins have settled.
            let (tx, rx) = mpsc::channel(1);
            task.sessions.get_mut(&owner.participant_sid).unwrap().tx = tx;
            owner.output = rx;
            let now = Instant::now();
            enqueue_answer(&mut task, &owner.participant_sid, now);
            receive_answer(&mut owner);
            assert!(matches!(
                other.output.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
            assert!(tick_resends(&mut task, now + Duration::from_millis(1999)).is_empty());
            assert_eq!(
                tick_resends(&mut task, now + Duration::from_secs(2)),
                [owner.participant_sid.clone()]
            );
            assert!(tick_resends(&mut task, now + Duration::from_secs(8)).is_empty());
            net.shutdown();
        }

        #[tokio::test]
        async fn close_signal_delivers_when_queue_full() {
            // Regression for f90a14e: Effect::CloseSignal must deliver SessionOutput::Close even
            // when the session output channel is temporarily full. The fix spawns a blocking send
            // with a 2-second timeout instead of using try_send, which could fail silently.
            let (mut task, _, _, net) = video_owner().await;
            let mut joined = join_with_bounded_queue(&mut task, "owner", false).await;
            let sid = joined.participant_sid.clone();

            // join_with_bounded_queue creates a channel with capacity 1. Fill it.
            let _ = task.sessions[&sid].tx.try_send(SessionOutput::Signal(
                SignalEvent::ParticipantUpdate(vec![]),
            ));

            // The queue is now full. Trigger Effect::CloseSignal, which should still deliver the
            // close message via the spawned blocking send.
            let now = Instant::now();
            task.execute(Effect::CloseSignal { to: sid.clone() }, now);

            // The session should be removed from the map immediately.
            assert!(!task.sessions.contains_key(&sid));

            // Drain the queued message to make room for the close.
            assert!(joined.output.try_recv().is_ok());

            // The close message should arrive within the 2-second timeout.
            let close = tokio::time::timeout(Duration::from_secs(3), joined.output.recv())
                .await
                .expect("close must arrive within timeout")
                .expect("channel must not close before close is sent");
            assert!(matches!(close, SessionOutput::Close));

            net.shutdown();
        }
    }

    async fn no_intent(receive: &mut mpsc::UnboundedReceiver<RecordingLaunch>) {
        tokio::task::yield_now().await;
        assert!(
            receive.try_recv().is_err(),
            "this owner phase must not authorize automatic work"
        );
    }
    async fn two_intents(
        receive: &mut mpsc::UnboundedReceiver<RecordingLaunch>,
        sid: &ParticipantSid,
    ) {
        let first = tokio::time::timeout(Duration::from_secs(2), receive.recv())
            .await
            .unwrap()
            .unwrap();
        let second = tokio::time::timeout(Duration::from_secs(2), receive.recv())
            .await
            .unwrap()
            .unwrap();
        let values = [first, second];
        assert_eq!(values.iter().filter(|a|matches!(a,RecordingLaunch::Participant {participant_sid,..} if participant_sid==sid)).count(),1);
        assert_eq!(values.iter().filter(|a|matches!(a,RecordingLaunch::Track {participant_sid,..} if participant_sid==sid)).count(),1);
        no_intent(receive).await;
    }
    fn video_ack(task: &mut RoomTask, joined: &SessionHandle, cid: &str, mid: &str) -> MediaEvent {
        let now = Instant::now();
        task.room.handle_request(
            &joined.participant_sid,
            joined.generation,
            SessionRequest::AddTrack(AddTrack {
                token: 1, description_size: 0,
                cid: cid.into(),
                name: String::new(),
                kind: TrackKind::Video,
                width: 640,
                height: 360,
                muted: false,
                disable_dtx: false,
                source: TrackSource::Camera,
                layers: vec![],
                simulcast_codecs: vec![],
                sid: None,
                stereo: false,
                disable_red: false,
                encryption: EncryptionType::None,
                stream: String::new(),
                backup_codec_policy: BackupCodecPolicy::PreferRegression,
                audio_features: vec![],
                packet_trailer_features: vec![],
            }),
            now,
        );
        let effects = task.room.take_effects();
        assert!(
            effects.iter().any(|e| matches!(
                e,
                Effect::Signal {
                    event: SignalEvent::TrackPublished { .. },
                    ..
                }
            )),
            "real AddTrack produces its ACK"
        );
        let transport = effects
            .iter()
            .find_map(|e| match e {
                Effect::Media(MediaCommand::ExpectTrack { transport, .. }) => Some(*transport),
                _ => None,
            })
            .expect("actual AddTrack authorizes publisher transport");
        for effect in effects {
            task.execute(effect, now);
        }
        MediaEvent::RemoteMediaAdded(rtc_core::media_api::RemoteMedia {
            registration: rtc_core::media_api::PublicationRegistration::SdpReceiver,
            receiver_ssrc: None,
            participant: joined.participant_sid.clone(),
            transport,
            mid: mid.into(),
            kind: TrackKind::Video,
            msid_track_id: cid.into(),
            rids: vec![],
            mime_type: "video/VP8".into(),
        })
    }
    fn accepted_video(task: &mut RoomTask, event: MediaEvent, identity: &str) {
        let now = Instant::now();
        // Media only arrives over a connected (DTLS) publisher transport; fixed Go publishes a
        // declared-SSRC section from pion OnTrack once that transport is established.
        if let MediaEvent::RemoteMediaAdded(media) = &event {
            task.room.handle_media_event(
                MediaEvent::TransportConnected {
                    participant: media.participant.clone(),
                    transport: media.transport,
                },
                now,
            );
        }
        task.room.handle_media_event(event, now);
        task.settle(now);
        let info = task.room.get_participant(&identity.into()).unwrap();
        assert!(
            info.tracks.iter().any(|t| t.kind == TrackKind::Video),
            "real core video publication committed"
        );
    }
    #[tokio::test]
    async fn active_only_and_add_track_ack_do_not_launch_but_video_publication_does() {
        let (mut task, executor, mut received, net) = video_owner().await;
        let joined = owner_join(&mut task, params("video-only", 17, true)).await;
        no_intent(&mut received).await;
        let ids = task.engine.transports_of(&joined.participant_sid);
        assert_eq!(ids.len(), 1);
        let now = Instant::now();
        task.room.handle_media_event(
            MediaEvent::TransportConnected {
                participant: joined.participant_sid.clone(),
                transport: ids[0],
            },
            now,
        );
        task.settle(now);
        assert_eq!(
            task.room
                .get_participant(&"video-only".into())
                .unwrap()
                .state,
            ParticipantState::Active
        );
        no_intent(&mut received).await;
        let media = video_ack(&mut task, &joined, "video-first", "0");
        no_intent(&mut received).await;
        accepted_video(&mut task, media, "video-only");
        two_intents(&mut received, &joined.participant_sid).await;
        task.shutdown().await;
        executor.drain().await;
        net.shutdown();
    }
    #[tokio::test]
    async fn admission_analytics_distinguish_active_and_resume() {
        #[derive(Default)]
        struct Capture(std::sync::Mutex<Vec<String>>);
        impl rtc_core::events::EventSink for Capture {
            fn emit(&self, _: rtc_core::events::EngineEvent) {}
            fn participant_admitted(
                &self,
                _: &rtc_core::model::RoomInfo,
                _: &rtc_core::model::ParticipantInfo,
                _: &rtc_core::session::ClientMeta,
                _: &str,
                node: &str,
            ) {
                self.0.lock().unwrap().push(node.into());
            }
            fn participant_active(
                &self,
                _: &rtc_core::model::RoomInfo,
                _: &rtc_core::model::ParticipantInfo,
                _: u32,
                path: &str,
            ) {
                self.0.lock().unwrap().push(path.into());
            }
        }
        let (mut task, executor, _received, net) = video_owner().await;
        let sink = std::sync::Arc::new(Capture::default());
        task.events = sink.clone();
        let joined = owner_join(&mut task, params("owner", 17, true)).await;
        assert_eq!(*sink.0.lock().unwrap(), ["ND_test"]);
        let transport = task.engine.transports_of(&joined.participant_sid)[0];
        let now = Instant::now();
        task.room.handle_media_event(MediaEvent::IcePath {
            transport,
            connection: rtc_core::transport_fallback::IceConnection::Turn,
            first_connected: Some(now),
        }, now);
        task.room.handle_media_event(MediaEvent::TransportConnected {
            participant: joined.participant_sid.clone(),
            transport,
        }, now);
        task.settle(now);
        let mut request = params("owner", 17, true);
        request.reconnect = true;
        request.participant_sid = Some(joined.participant_sid.clone());
        let _resumed = owner_join(&mut task, request).await;
        assert_eq!(*sink.0.lock().unwrap(), ["ND_test", "turn"]);
        task.shutdown().await;
        executor.drain().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn resume_analytics_only_after_successful_resume() {
        struct Resumes(std::sync::Mutex<Vec<(String, String, String, i32)>>);
        impl rtc_core::events::EventSink for Resumes {
            fn emit(&self, _: rtc_core::events::EngineEvent) {}
            fn participant_resumed(
                &self,
                room: &rtc_core::model::RoomInfo,
                p: &rtc_core::model::ParticipantInfo,
                node: &str,
                reason: i32,
            ) {
                self.0.lock().unwrap().push((
                    room.sid.0.clone(), p.sid.0.clone(), node.into(), reason,
                ));
            }
        }
        let (mut task, executor, _received, net) = video_owner().await;
        let sink = std::sync::Arc::new(Resumes(Default::default()));
        task.events = sink.clone();
        let joined = owner_join(&mut task, params("resume-owner", 17, true)).await;
        assert!(sink.0.lock().unwrap().is_empty());
        let mut request = params("resume-owner", 17, true);
        request.reconnect = true;
        request.reconnect_reason = 3;
        request.participant_sid = Some(joined.participant_sid.clone());
        let resumed = owner_join(&mut task, request).await;
        assert_eq!(*sink.0.lock().unwrap(), vec![(
            task.room.sid().0.clone(), resumed.participant_sid.0.clone(), "ND_test".into(), 3,
        )]);
        task.shutdown().await;
        executor.drain().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn same_sid_resume_retains_participant_attempt_but_new_video_has_its_own_track_attempt() {
        let (mut task, executor, mut received, net) = video_owner().await;
        let joined = owner_join(&mut task, params("resume-owner", 17, true)).await;
        let media = video_ack(&mut task, &joined, "video-before-resume", "0");
        accepted_video(&mut task, media.clone(), "resume-owner");
        two_intents(&mut received, &joined.participant_sid).await;
        let mut request = params("resume-owner", 17, true);
        request.reconnect = true;
        request.participant_sid = Some(joined.participant_sid.clone());
        let resumed = owner_join(&mut task, request).await;
        assert_eq!(resumed.participant_sid, joined.participant_sid);
        assert_ne!(resumed.generation, joined.generation);
        task.room.handle_media_event(media, Instant::now());
        task.settle(Instant::now());
        no_intent(&mut received).await;
        let next = video_ack(&mut task, &resumed, "video-after-resume", "1");
        accepted_video(&mut task, next, "resume-owner");
        let action = tokio::time::timeout(Duration::from_secs(2), received.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(action,RecordingLaunch::Track {participant_sid,..} if participant_sid==resumed.participant_sid)
        );
        no_intent(&mut received).await;
        task.shutdown().await;
        executor.drain().await;
        net.shutdown();
    }
    #[tokio::test]
    async fn replacement_sid_gets_new_first_publication_and_stale_old_media_does_not_clear_it() {
        let (mut task, executor, mut received, net) = video_owner().await;
        let old = owner_join(&mut task, params("replacement-owner", 17, true)).await;
        let old_media = video_ack(&mut task, &old, "video-old-owner", "0");
        accepted_video(&mut task, old_media.clone(), "replacement-owner");
        two_intents(&mut received, &old.participant_sid).await;
        let new = owner_join(&mut task, params("replacement-owner", 17, true)).await;
        assert_ne!(new.participant_sid, old.participant_sid);
        no_intent(&mut received).await;
        task.room.handle_media_event(old_media, Instant::now());
        task.settle(Instant::now());
        no_intent(&mut received).await;
        let media = video_ack(&mut task, &new, "video-new-owner", "0");
        accepted_video(&mut task, media.clone(), "replacement-owner");
        // `room.go:1169` keys the participant memo by identity and `room.go:1487-1495` keeps it
        // through a duplicate-identity eviction, while `launchedTrackEgresses` is deleted. So the
        // replacement session publishes with the track launch only.
        let action = tokio::time::timeout(Duration::from_secs(2), received.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(action,RecordingLaunch::Track {participant_sid,..} if participant_sid==new.participant_sid),
            "the replacement session must not re-launch participant egress for the same identity"
        );
        no_intent(&mut received).await;
        task.room.handle_media_event(media, Instant::now());
        task.settle(Instant::now());
        no_intent(&mut received).await;
        task.shutdown().await;
        executor.drain().await;
        net.shutdown();
    }
    // Fixed Go pkg/rtc/room.go:1138 gates only the auto-track branch on
    // `participant.Kind() != livekit.ParticipantInfo_EGRESS`; the auto-participant
    // branch above it has no kind predicate. The engine event used to arrive with
    // the webhook-reduced kind, which made that exclusion unreachable here.
    #[tokio::test]
    async fn egress_kind_publisher_keeps_participant_attempt_but_never_auto_track() {
        let (mut task, executor, mut received, net) = video_owner().await;
        let mut request = params("egress-side", 17, true);
        request.grants.kind = ParticipantKind::Egress;
        let joined = owner_join(&mut task, request).await;
        let media = video_ack(&mut task, &joined, "video-from-egress", "0");
        accepted_video(&mut task, media, "egress-side");
        let action = tokio::time::timeout(Duration::from_secs(2), received.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(action,RecordingLaunch::Participant {participant_sid,..} if participant_sid==joined.participant_sid),
            "auto-participant must still attempt for an EGRESS-kind publisher"
        );
        no_intent(&mut received).await;
        let second = video_ack(&mut task, &joined, "video-from-egress-2", "1");
        accepted_video(&mut task, second, "egress-side");
        no_intent(&mut received).await;
        let standard = owner_join(&mut task, params("standard-side", 17, true)).await;
        let control = video_ack(&mut task, &standard, "video-from-standard", "0");
        accepted_video(&mut task, control, "standard-side");
        two_intents(&mut received, &standard.participant_sid).await;
        task.shutdown().await;
        executor.drain().await;
        net.shutdown();
    }
}

#[cfg(test)]
mod shared_catalog_generation_tests {
    use super::tests::dispatch_manager;
    use super::*;
    use rtc_core::permission::{RoomAgentDispatchOptions, RoomConfig};

    #[tokio::test]
    async fn catalog_bootstrap_uses_one_real_actor_and_current_dispatch_initialization() {
        let (manager, net) = dispatch_manager().await;
        let key = RoomKey::new(ProjectId::local(), "catalog-actor");
        let seed = manager
            .create_room_lease(key.clone(), Default::default())
            .await
            .unwrap();
        let mut catalog = seed.snapshot();
        manager.delete_room(&key).await.unwrap();
        drop(seed);
        catalog.num_participants = 37;
        catalog.num_publishers = 19;
        catalog.active_recording = true;
        catalog.metadata = "catalog-metadata".into();
        let options = crate::CreateRoomOptions {
            config: RoomConfig {
                agent_dispatches: Some(vec![RoomAgentDispatchOptions {
                    agent_name: "catalog-agent".into(),
                    ..Default::default()
                }]),
                ..Default::default()
            },
        };
        let left_manager = manager.clone();
        let right_manager = manager.clone();
        let (left, right) = tokio::join!(
            left_manager.create_room_lease_from_catalog(
                key.clone(),
                options.clone(),
                catalog.clone()
            ),
            right_manager.create_room_lease_from_catalog(key.clone(), options, catalog.clone()),
        );
        let left = left.unwrap();
        let right = right.unwrap();
        assert_ne!(left.created(), right.created());
        assert_eq!(left.snapshot().sid, catalog.sid);
        assert_eq!(right.snapshot().sid, catalog.sid);
        let actual = left.current_snapshot().await;
        assert_eq!(actual.metadata, "catalog-metadata");
        assert_eq!(actual.num_participants, 0);
        assert_eq!(actual.num_publishers, 0);
        // The counts are the owner's, the recording flag is the record's. Go restores the
        // persisted flag through `LoadRoom` -> `CreateRoom` -> `rtc.NewRoom`
        // (`roomallocator.go:106-131`, `room.go:295-305`) and only re-reads it when a
        // recorder departs (`room.go:1441-1455`), so a generation that starts from a record
        // whose recorder never left reports it as stored.
        assert!(actual.active_recording);
        let dispatches = manager.list_agent_dispatches(&key, None).await.unwrap();
        assert_eq!(dispatches.len(), 1);
        assert_eq!(dispatches[0].agent_name, "catalog-agent");
        let mut wrong_generation = catalog.clone();
        wrong_generation.sid = RoomSid::generate();
        assert!(matches!(
            manager
                .create_room_lease_from_catalog(key.clone(), Default::default(), wrong_generation)
                .await,
            Err(crate::api::ApiError::FailedPrecondition(_))
        ));
        assert_eq!(manager.list_rooms(&key.project, &[])[0].sid, catalog.sid);
        drop(left);
        drop(right);
        manager.close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn catalog_lease_holds_exact_generation_but_explicit_delete_fences_replacement() {
        let (manager, net) = dispatch_manager().await;
        let key = RoomKey::new(ProjectId::local(), "catalog-held");
        let seed = manager
            .create_room_lease(key.clone(), Default::default())
            .await
            .unwrap();
        let mut catalog = seed.snapshot();
        manager.delete_room(&key).await.unwrap();
        drop(seed);
        catalog.empty_timeout_s = 1;
        let held = manager
            .create_room_lease_from_catalog(key.clone(), Default::default(), catalog.clone())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(2200)).await;
        assert!(
            manager.room_exists(&key),
            "actual idle hold must span external awaits"
        );
        manager
            .update_room_metadata(&key, "changed-during-worker-await".into())
            .await
            .unwrap();
        assert_eq!(
            held.current_snapshot().await.metadata,
            "changed-during-worker-await"
        );
        manager.delete_room(&key).await.unwrap();
        let replacement = manager
            .create_room_lease(key.clone(), Default::default())
            .await
            .unwrap();
        assert_ne!(replacement.snapshot().sid, catalog.sid);
        assert_eq!(held.current_snapshot().await.sid, catalog.sid);
        drop(held);
        assert_eq!(
            replacement.current_snapshot().await.sid,
            replacement.snapshot().sid
        );
        assert!(manager.room_exists(&key));
        drop(replacement);
        manager.close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn invalid_catalog_identity_does_not_create_or_mutate_an_owner() {
        let (manager, net) = dispatch_manager().await;
        let key = RoomKey::new(ProjectId::local(), "catalog-invalid");
        let held = manager
            .create_room_lease(key.clone(), Default::default())
            .await
            .unwrap();
        let original = held.snapshot();
        let mut invalid = original.clone();
        invalid.sid = RoomSid(String::new());
        assert!(matches!(
            manager
                .create_room_lease_from_catalog(key.clone(), Default::default(), invalid)
                .await,
            Err(crate::api::ApiError::FailedPrecondition(_))
        ));
        let mut invalid = original.clone();
        invalid.name = RoomName("another-room".into());
        assert!(matches!(
            manager
                .create_room_lease_from_catalog(key.clone(), Default::default(), invalid)
                .await,
            Err(crate::api::ApiError::FailedPrecondition(_))
        ));
        assert_eq!(held.current_snapshot().await.sid, original.sid);
        assert_eq!(manager.list_rooms(&key.project, &[]).len(), 1);
        drop(held);
        manager.close_all().await;
        net.shutdown();
    }
}

#[cfg(test)]
mod captured_owner_generation_tests {
    use super::tests::dispatch_manager;
    use super::*;
    #[tokio::test]
    async fn captured_dispatch_owner_never_resolves_replacement_by_name() {
        let (manager, net) = dispatch_manager().await;
        let key = RoomKey::new(ProjectId::local(), "captured-dispatch-owner");
        let old = manager
            .create_room_lease(key.clone(), Default::default())
            .await
            .unwrap();
        let captured = manager
            .capture_room_owner(&key, &old.snapshot().sid)
            .unwrap();
        manager.delete_room(&key).await.unwrap();
        let fresh = manager
            .create_room_lease(key.clone(), Default::default())
            .await
            .unwrap();
        let id = "AD_same-id";
        assert!(
            captured
                .create_agent_dispatch(crate::api::AgentDispatchOptions {
                    id: id.into(),
                    ..Default::default()
                })
                .await
                .is_err()
        );
        assert!(captured.list_agent_dispatches(None).await.is_err());
        assert!(captured.delete_agent_dispatch(id).await.is_err());
        assert!(
            manager
                .list_agent_dispatches(&key, Some(id))
                .await
                .unwrap()
                .is_empty()
        );
        assert!(manager.capture_room_owner(&key, captured.sid()).is_err());
        let new_owner = manager
            .capture_room_owner(&key, &fresh.snapshot().sid)
            .unwrap();
        let created = new_owner
            .create_agent_dispatch(crate::api::AgentDispatchOptions {
                id: id.into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(created.id, id);
        assert_eq!(new_owner.sid(), &fresh.snapshot().sid);
        assert_ne!(new_owner.sid(), captured.sid());
        drop(old);
        drop(fresh);
        manager.close_all().await;
        net.shutdown();
    }
    #[tokio::test]
    async fn captured_owner_capability_is_not_an_idle_hold() {
        let (manager, net) = dispatch_manager().await;
        let key = RoomKey::new(ProjectId::local(), "captured-owner-not-hold");
        let lease = manager
            .create_room_lease(
                key.clone(),
                crate::CreateRoomOptions {
                    config: rtc_core::permission::RoomConfig {
                        empty_timeout_s: Some(1),
                        ..Default::default()
                    },
                },
            )
            .await
            .unwrap();
        let captured = manager
            .capture_room_owner(&key, &lease.snapshot().sid)
            .unwrap();
        drop(lease);
        tokio::time::timeout(Duration::from_secs(3), async {
            while manager.room_exists(&key) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("RPC registration must not hold an empty generation alive");
        assert!(captured.list_agent_dispatches(None).await.is_err());
        manager.close_all().await;
        net.shutdown();
    }
}

#[cfg(test)]
mod network_owner_consumers;

#[cfg(test)]
mod mdns_candidates;

#[cfg(test)]
mod mdns_e2e;

#[cfg(test)]
mod missing_subscription_owner;

#[cfg(test)]
#[path = "room_task/permission_restore_epoch.rs"]
mod permission_restore_epoch;

#[cfg(test)]
#[path = "room_task/subscription_settings_lifetime.rs"]
mod subscription_settings_lifetime;

#[cfg(test)]
mod stored_room_projection;

#[cfg(test)]
#[path = "room_task/join_egress_gate.rs"]
mod join_egress_gate;
