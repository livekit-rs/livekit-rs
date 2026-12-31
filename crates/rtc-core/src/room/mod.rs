//! Room state machine. Pure logic: every method mutates state and appends
//! [`Effect`]s; the runtime executes them (signals to sessions, media commands,
//! lifecycle events). Upstream behavior references: impl-notes/signaling.md,
//! impl-notes/sfu-media.md, impl-notes/api-auth-webhook.md.

mod api;
mod broadcast;
mod data;
mod data_blob;
mod data_track;
mod debug;
mod dedup;
mod error_supervision;
mod join;
mod media_events;
mod participant;
mod participant_updates;
mod publish;
mod requests;
mod subscribe;
pub mod subscribe_pace;
#[cfg(test)]
mod tests;
mod transport_fallback;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::config::RoomPolicy;
use crate::data::DataHandler;
use crate::events::{EngineEvent, RoomEndReason};
use crate::ids::*;
use crate::media_api::MediaCommand;
use crate::model::*;
use crate::permission::RoomConfig;
use crate::session::{LeaveAction, SignalEvent};

mod lifecycle;
mod media_rtt;
pub use lifecycle::{StreamLabels, STREAM_MS, OUTCOME_MS, DURATION_MS, LifecycleCounters, MAX_METRIC_PROTOCOL, START_MS, SessionTiming};

pub use api::OpError;
pub use debug::{DebugParticipantSnapshot, DebugPendingTracks, DebugRoomSnapshot};
pub use join::Joined;
pub(crate) use participant::{Participant, UpdateInfo};
pub use participant_updates::ParticipantUpdateSizer;

/// Upstream `PingIntervalSeconds` / `PingTimeoutSeconds`.
pub const PING_INTERVAL_S: i32 = 5;
pub const PING_TIMEOUT_S: i32 = 15;
/// Non-publisher participant updates are batched and flushed at this interval.
const PUBLISHER_UPDATE_INTERVAL: Duration = Duration::from_millis(100);
const UPDATE_BATCH_INTERVAL: Duration = Duration::from_secs(3);
/// Go `roomUpdateInterval` (`pkg/rtc/room.go:68`): the shortest spacing between two room
/// publishes, measured from the publish that last changed the object.
const ROOM_UPDATE_INTERVAL: Duration = Duration::from_secs(5);

// Room.changeUpdateWorker uses periodic Go tickers. Skip missed ticks
// without shifting subsequent deadlines by the worker's scheduling delay.
fn next_room_tick(due: Instant, now: Instant, period: Duration) -> Instant {
    let late = now.duration_since(due);
    let phase = (late.as_nanos() % period.as_nanos()) as u64;
    now + (period - Duration::from_nanos(phase))
}

/// A participant must reach ACTIVE within this time.
const JOIN_VERIFY_TIMEOUT: Duration = Duration::from_secs(60);
/// After a transport failure the participant is closed unless it resumes.
const DISCONNECT_CLEANUP: Duration = Duration::from_secs(5);

// Go arms independent timers. A delayed room tick must honor whichever
// deadline came first. Preserve join verification priority on an exact tie.
fn close_deadline(p: &Participant) -> Option<(Instant, DisconnectReason)> {
    let cleanup = p.transport_failed_at.map(|at| at + DISCONNECT_CLEANUP);
    if !p.ever_active && cleanup.is_none_or(|at| p.join_deadline <= at) {
        Some((p.join_deadline, DisconnectReason::JoinFailure))
    } else {
        cleanup.map(|at| (at, DisconnectReason::ConnectionTimeout))
    }
}

const MAX_PENDING_TRACKS: usize = 20;
const MAX_QUEUED_PER_CID: usize = 3;
const MAX_DATA_TRACK_DESCRIPTION_BYTES: usize = 4096;
const MAX_TRACK_IDENTIFIER_BYTES: usize = 256;
const MAX_TRACK_DESCRIPTION_BYTES: usize = 16 * 1024;
const MAX_SIMULCAST_CODECS: usize = 4;
const MAX_VIDEO_LAYERS: usize = 3;
const MAX_TRACK_SOURCE: i32 = 36;
const DYNACAST_RESEND_DELAY: Duration = Duration::from_secs(2);
const DYNACAST_RESEND_MAX_DELAY: Duration = Duration::from_secs(8);

/// Which of upstream's per-track unpublish routes a removal belongs to. Go's track close hook always
/// marks the participant dirty (`participant.go:4133`); what differs by route is whether the room
/// *reads* the participant afterwards, and a read is what spends a version.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum TrackClose {
    /// The participant is still open, so `room.onTrackUnpublished` announces the shrink and takes the
    /// room-store read (`room.go:1213-1221`).
    Announce,
    /// `p.Close()` drove the teardown while the room still held the participant's listener --
    /// transport death (`participant.go:3068`), a signal drop (`:1134`), the room's own teardown
    /// (`room.go:841`). `!p.IsClosed()` suppresses the broadcast (`room.go:1215`, data `:1261`) but
    /// the unguarded `onParticipantChanged` still reads (`:1218-1220`, data `:1264-1266`).
    Closing,
    /// Simulated migration and node failure close with isExpectedToResume.
    SimulatedResume,
    /// `Room.RemoveParticipant` cleared the participant listener (`room.go:1555`) *before* it drove
    /// `p.Close()` (`:1558`), so `p.listener()` is the null implementation
    /// (`participant.go:528-537`, cleared at `:539`) and the hook never reaches the room at all: no
    /// read happens, so the marks survive and the departure read collapses them into one version.
    Evicted,
}

/// Which caller reached a published data-track removal. Go keeps the two sites as separate functions
/// and they differ in what they emit: `HandleUnpublishDataTrackRequest`
/// (`participant_data_track.go:176-206`) is the only sender of `UnpublishDataTrackResponse`
/// (SignalResponse field 28, `:203`) and the only place a data handle sets `dirty` (`:205`), while
/// `UpDataTrackManager.RemovePublishedDataTrack`/`Close` (`updatatrackmanager.go:119-134`, `:60-78`)
/// -- a `SetPermission` revoke (`participant.go:985-989`) or any teardown -- drop the handle and
/// announce without either. Media is deliberately asymmetric: `removePublishedTrack`
/// (`participant.go:2553-2561`) does answer with `TrackUnpublishedResponse`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum DataUnpub {
    /// A `SignalRequest{unpublishDataTrackRequest}` from this participant, with its `request_id`.
    Request { token: u32 },
    /// The manager route: a permission revoke or a teardown.
    Manager,
}

/// Something the runtime must do on behalf of the room.
#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "Effects are moved through a room-local queue; keep the stable adapter contract without an allocation per event."
)]
pub enum Effect {
    Signal {
        to: ParticipantSid,
        event: SignalEvent,
    },
    /// Flush and close the participant's current signal connection.
    CloseSignal {
        to: ParticipantSid,
    },
    Media(MediaCommand),
    Event(EngineEvent),
    Subscription(crate::events::SubscriptionEvent),
    MaxSubscribedQuality {
        event: crate::events::MaxLayerEvent,
        mime: String,
    },
    MaxLayerChanged(crate::events::MaxLayerEvent),
    TrackPublishedUpdate(crate::events::TrackSnapshotEvent),
    TrackPublishRequested(crate::events::TrackPublishRequestEvent),
    TrackMuteChanged(crate::events::TrackMuteEvent),
}

/// One slot of Go's `room.batchedUpdates`, which is a `*ParticipantUpdate` rather than a
/// `*ParticipantInfo` (`room.go:2494-2499`) because the fan-out needs two facts the message itself
/// cannot carry: whether the row was written by the sid-change branch instead of by a real close, and the
/// close reason it announces.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct BatchedUpdate {
    pub info: ParticipantInfo,
    /// `IsSynthesizedDisconnect` (`:2542`): an older session of the same identity, forced to DISCONNECTED
    /// so a modern client learns about the switch without being shown a row for a session it never had.
    pub synthesized: bool,
}

impl BatchedUpdate {
    /// A slot written straight from a row, i.e. one a real participant change produced (`:2562`/`:2565`).
    fn queued(info: &ParticipantInfo) -> Self {
        Self {
            info: info.clone(),
            synthesized: false,
        }
    }
}

/// `room.go:2464-2492`: join time in seconds, then milliseconds when both rows carry one, then the sid,
/// because two sessions that started inside the same second still need a stable ordering.
pub(crate) fn compare_participant(a: &ParticipantInfo, b: &ParticipantInfo) -> i32 {
    let (ja, jb) = (
        a.joined_at_ms.div_euclid(1000),
        b.joined_at_ms.div_euclid(1000),
    );
    if ja != jb {
        return if ja < jb { -1 } else { 1 };
    }
    if a.joined_at_ms != 0 && b.joined_at_ms != 0 && a.joined_at_ms != b.joined_at_ms {
        return if a.joined_at_ms < b.joined_at_ms {
            -1
        } else {
            1
        };
    }
    if a.sid != b.sid {
        return if a.sid < b.sid { -1 } else { 1 };
    }
    0
}

pub struct Room {
    subscribe_pacer: Option<Arc<subscribe_pace::SubscribePacer>>,
    lifecycle: LifecycleCounters,
    key: RoomKey,
    info: RoomInfo,
    policy: Arc<RoomPolicy>,
    data: Arc<dyn DataHandler>,
    /// Application messages accepted by participant permission/state, before
    /// decoding or reliable-sequence suppression (fixed participant.go2491).
    data_bytes_in: u64,
    data_packets_in: u64,
    sif_trailer: Vec<u8>,
    participants: BTreeMap<ParticipantSid, Participant>,
    by_identity: HashMap<Identity, ParticipantSid>,
    /// Immutable copies updated by real participant changes, not private receiver metadata.
    stored_participants: BTreeMap<Identity, ParticipantInfo>,
    participant_store_revision: u64,
    track_owner: HashMap<TrackSid, ParticipantSid>,
    /// Kind of every entry in `track_owner`, written and removed at the same two statements, so
    /// the per-kind counts of `livekit_track_published_total` sum to `published_track_count`.
    track_kinds: HashMap<TrackSid, TrackKind>,
    /// Children of the same gauge, which outlive the tracks that created them.
    published_kinds: TrackKindTally,
    /// Packet-trailer features of every qualifying entry in `track_owner`, written and removed at
    /// the same two statements, so `livekit_track_packet_trailer_*` stays a live recount rather
    /// than an Inc/Dec tally that a lost unpublish could strand.
    track_features: HashMap<TrackSid, u8>,
    /// Unix seconds; first join of a non-dependent participant.
    joined_at_s: i64,
    /// Unix seconds; last removal of any participant.
    left_at_s: i64,
    closed: bool,
    effects: Vec<Effect>,
    batch_pending: Vec<(Identity, BatchedUpdate)>,
    participant_update_sizer: Option<Arc<dyn ParticipantUpdateSizer>>,
    reliable_cache: data::ReliableCache,
    next_batch_flush: Instant,
    /// Go `room.publisherUpdatesSentAt` (`room.go:144`): when the last publisher row for an identity
    /// went out. A key is removed by that identity's departure row (`:1642`), never by a timer.
    publisher_updates_sent_at: HashMap<Identity, Instant>,
    /// Go `room.batchedUpdates` as seen by `flushPublisherUpdates` (`:1662-1673`): the held row
    /// itself, so the release carries the state the row was taken at, not a fresh snapshot. Same slot
    /// semantics as `batch_pending`; the two exist because each worker releases only its own half of
    /// Go's one map (`:1738` skips publisher rows, `:1663` skips the others).
    publisher_pending: BTreeMap<Identity, BatchedUpdate>,
    /// Go `publisherUpdatesFlushQueued` plus the single `AfterFunc` deadline it guards (`:1645-1647`).
    next_publisher_flush: Option<Instant>,
    next_subscription_retry: Option<Instant>,
    /// Go `protoProxy.dirty` (`protoproxy.go:37`): a change is waiting for the window to run out.
    room_update_dirty: bool,
    /// Go `protoProxy.refreshedAt` (`:38`): when the room object last changed under a push.
    room_refreshed_at: Instant,
    /// Go `worker()`'s ticker (`protoproxy.go:57`, `:143-157`): the next instant at which a deferred
    /// rebuild is attempted at all. It is a property of the proxy rather than of the pending change,
    /// which is why it keeps stepping by the interval from the room's construction even on a tick
    /// that finds nothing to do.
    room_next_publish: Instant,
    /// Go `protoProxy.message` (`:30`): what that push carried, so a rebuild that equals it
    /// notifies nobody (`:123-131`).
    room_proto_cache: Option<RoomInfo>,
    /// Latest raw level per active speaker. Periodic deltas compare quantized levels.
    speakers: BTreeMap<ParticipantSid, f32>,
    microphone_levels: BTreeMap<TrackSid, f32>,
    /// `simulate speaker_update`: inactive speaker updates due at the given time.
    simulated_speaker_clears: Vec<(Instant, ParticipantSid)>,
    // Resume simulations follow the identity across signal generations.
    disconnect_after_resume: HashMap<Identity, Instant>,
    disconnect_before_resume: HashMap<Identity, (Instant, u8)>,
    publication_monitors:
        BTreeMap<(ParticipantSid, TrackSid), error_supervision::PublicationMonitor>,
    subscription_monitors:
        BTreeMap<(ParticipantSid, TrackSid), error_supervision::SubscriptionMonitor>,
    publisher_connected: std::collections::BTreeSet<ParticipantSid>,
    next_error_supervision: Instant,
    /// user_packet_deduper.go:28-33 - the room's nonce chain.
    dedup: dedup::UserPacketDeduper,
    sync_streams: bool,
    playout_delay: Option<(u32, u32)>,
}

impl Room {
    pub fn set_subscribe_pacer(&mut self, pacer: Option<Arc<subscribe_pace::SubscribePacer>>) {
        self.subscribe_pacer = pacer;
    }

    /// Create a room. `overrides` are CreateRoom / token room config values (> 0
    /// or non-empty overrides the configured default).
    pub fn new(
        key: RoomKey,
        policy: Arc<RoomPolicy>,
        data: Arc<dyn DataHandler>,
        overrides: &RoomConfig,
        now: Instant,
    ) -> Room {
        Self::construct(key, policy, data, overrides, now, None)
    }

    /// Instantiate the sole local owner using a catalog-allocated identity. Live
    /// participant counts are always computed by this owner, while the recording flag
    /// belongs to the record and is restored with it.
    pub fn from_bootstrap(
        key: RoomKey,
        policy: Arc<RoomPolicy>,
        data: Arc<dyn DataHandler>,
        overrides: &RoomConfig,
        now: Instant,
        mut info: RoomInfo,
    ) -> Result<Room, &'static str> {
        if info.sid.0.is_empty() || info.name != key.name {
            return Err("invalid shared room identity");
        }
        info.num_participants = 0;
        info.num_publishers = 0;
        Ok(Self::construct(
            key,
            policy,
            data,
            overrides,
            now,
            Some(info),
        ))
    }

    fn construct(
        key: RoomKey,
        policy: Arc<RoomPolicy>,
        data: Arc<dyn DataHandler>,
        overrides: &RoomConfig,
        now: Instant,
        bootstrap: Option<RoomInfo>,
    ) -> Room {
        let d = &policy;
        let pick = |v: Option<u32>, default: u32| v.filter(|v| *v > 0).unwrap_or(default);
        let mut info = bootstrap.unwrap_or_else(|| {
            // One instant seeds both fields, as the fixed allocator does
            // (`roomallocator.go:76-83`).
            let now_ms = crate::util::unix_ms();
            RoomInfo {
                sid: RoomSid::generate(),
                name: key.name.clone(),
                empty_timeout_s: pick(overrides.empty_timeout_s, d.empty_timeout.as_secs() as u32),
                departure_timeout_s: pick(
                    overrides.departure_timeout_s,
                    d.departure_timeout.as_secs() as u32,
                ),
                max_participants: pick(overrides.max_participants, d.max_participants),
                creation_time_s: now_ms / 1000,
                creation_time_ms: now_ms,
                metadata: overrides.metadata.clone().unwrap_or_default(),
                num_participants: 0,
                num_publishers: 0,
                active_recording: false,
                enabled_codecs: d.enabled_codecs.clone(),
                version: TimedVersion::now(),
                turn_password: crate::util::random_secret(),
            }
        });
        // Upstream repairs the room object rather than the stored record: a persisted 0
        // timeout means the writer left it unset, not "retire at once" (`rtc.NewRoom`,
        // `room.go:295-300`).
        if info.empty_timeout_s == 0 {
            info.empty_timeout_s = d.empty_timeout.as_secs() as u32;
        }
        if info.departure_timeout_s == 0 {
            info.departure_timeout_s = d.departure_timeout.as_secs() as u32;
        }
        // `rtc.NewRoom` stamps the creation pair only when the seconds field is missing
        // (`room.go:301-305`), so a record written before `creation_time_ms` existed keeps
        // that field unset instead of gaining a derived one.
        if info.creation_time_s == 0 {
            let now_ms = crate::util::unix_ms();
            info.creation_time_s = now_ms / 1000;
            info.creation_time_ms = now_ms;
        }
        let sync_streams = overrides.sync_streams.unwrap_or(d.sync_streams);
        // Upstream replaces the entire pair if either request endpoint is set.
        let min = overrides.min_playout_delay.unwrap_or(0);
        let max = overrides.max_playout_delay.unwrap_or(0);
        let playout_delay = if min > 0 || max > 0 {
            Some((min, max))
        } else {
            d.playout_delay
        };
        let mut room = Room {
            subscribe_pacer: None,
            lifecycle: Default::default(),
            key,
            info,
            policy,
            data,
            sif_trailer: random_trailer(),
            participants: BTreeMap::new(),
            by_identity: HashMap::new(),
            stored_participants: BTreeMap::new(),
            participant_store_revision: 0,
            track_owner: HashMap::new(),
            track_kinds: HashMap::new(),
            published_kinds: TrackKindTally::default(),
            track_features: HashMap::new(),
            joined_at_s: 0,
            left_at_s: 0,
            closed: false,
            effects: Vec::new(),
            batch_pending: Vec::new(),
            publisher_updates_sent_at: HashMap::new(),
            publisher_pending: BTreeMap::new(),
            next_subscription_retry: None,
            next_publisher_flush: None,
            data_bytes_in: 0,
            data_packets_in: 0,
            participant_update_sizer: None,
            reliable_cache: data::ReliableCache::new(now),
            next_batch_flush: now + UPDATE_BATCH_INTERVAL,
            room_update_dirty: false,
            room_refreshed_at: now,
            room_next_publish: now + ROOM_UPDATE_INTERVAL,
            room_proto_cache: None,
            speakers: BTreeMap::new(),
            microphone_levels: BTreeMap::new(),
            simulated_speaker_clears: Vec::new(),
            disconnect_after_resume: HashMap::new(),
            disconnect_before_resume: HashMap::new(),
            publication_monitors: BTreeMap::new(),
            subscription_monitors: BTreeMap::new(),
            publisher_connected: Default::default(),
            next_error_supervision: now + Duration::from_secs(1),
            dedup: dedup::UserPacketDeduper::new(),
            sync_streams,
            playout_delay,
        };
        // Go seeds the proxy cache and its clock without notifying: `performUpdate(true,
        // time.Now())` runs inside `NewProtoProxy` (`protoproxy.go:55`), so the window that the
        // first change is measured against opens with the room.
        let snapshot = room.info();
        room.room_proto_cache = Some(snapshot.clone());
        room.effects
            .push(Effect::Event(EngineEvent::RoomStarted { room: snapshot }));
        room
    }

    /// Resolved per-generation playout pair passed to the media owner.
    pub fn playout_delay(&self) -> Option<(u32, u32)> {
        self.playout_delay
    }

    pub fn key(&self) -> &RoomKey {
        &self.key
    }

    pub fn sid(&self) -> &RoomSid {
        &self.info.sid
    }

    pub fn sif_trailer(&self) -> &[u8] {
        &self.sif_trailer
    }

    pub fn is_closed(&self) -> bool {
        self.closed
    }

    /// Room snapshot with live participant/publisher counts.
    ///
    /// Go recomputes both fields in `Room.updateProto` (`pkg/rtc/room.go:1693-1712`), which skips
    /// hidden members first and only then applies the dependent filter to `NumParticipants`;
    /// `NumPublishers` is unfiltered by dependency but equally skips hidden.
    pub fn info(&self) -> RoomInfo {
        let mut info = self.info.clone();
        let live = self.participants.values().filter(|p| !p.is_disconnected());
        let mut n = 0u32;
        let mut publishers = 0u32;
        for p in live {
            if p.is_hidden() {
                continue;
            }
            if !p.is_grant_dependent() {
                n += 1;
            }
            if p.info.is_publisher {
                publishers += 1;
            }
        }
        info.num_participants = n;
        info.num_publishers = publishers;
        info
    }

    pub fn participant_count(&self) -> usize {
        self.participants.len()
    }

    /// The room object as last published. Go reads nothing else: `Room.ToProto()` returns
    /// `protoProxy.Get()` (`pkg/rtc/room.go:324-326`), a clone of the cached message
    /// (`protoproxy.go:86-90`) and never a fresh derive, so this is both what a joiner is served
    /// (`room.go:1051`) and what every write of the durable room record carries -- `StoreRoom` is
    /// handed `room.ToProto()` on the join (`roommanager.go:608`), on a participant's close
    /// (`:621`) and from the `OnRoomUpdated` hook (`:714-717`); the close callback hands that same
    /// message to `Telemetry.ParticipantLeft` (`:623`), which picks between `participant_leave`
    /// and `participant_connection_aborted` (`events.go:214-220`), and `:704-705` builds the room's
    /// own `room_finished` notice from it. Seeded at proxy construction (`protoproxy.go:55`),
    /// mirrored here, so a snapshot exists for every reader; the fallback is an `Option` guard.
    pub fn published_room(&self) -> RoomInfo {
        self.room_proto_cache.clone().unwrap_or_else(|| self.info())
    }

    pub fn user_payload_decoder(&self) -> crate::data::UserPayloadDecoder {
        self.data.user_payload_decoder()
    }

    /// Ordinary data messages count before decoding. Data-track packets count
    /// only after parsing and matching a published handle. Excludes SCTP framing.
    pub fn data_traffic_in(&self) -> (u64, u64) {
        (self.data_bytes_in, self.data_packets_in)
    }

    pub fn lifecycle_counters(&self) -> LifecycleCounters {
        self.lifecycle.clone()
    }

    pub fn published_track_count(&self) -> usize {
        self.track_owner.len()
    }

    /// `livekit_track_published_total` per `kind` (`prometheus/rooms.go:218-226`): counts of the
    /// tracks still owned, plus a `0` series for every kind this room has published earlier.
    pub fn published_track_kinds(&self) -> TrackKindTally {
        debug_assert_eq!(
            self.track_kinds.len(),
            self.track_owner.len(),
            "track kinds must cover every published track"
        );
        let mut tally = self.published_kinds.clone();
        tally.recount(self.track_kinds.values().copied());
        tally
    }

    /// `livekit_track_packet_trailer_total` and its `feature` children, recounted from the tracks
    /// that are published right now. Go reaches the same numbers by adding on the publish
    /// telemetry and subtracting on the unpublished one when the track was published locally
    /// (`events.go:254`, `events.go:383-387`), and both legs run over the same live publication.
    pub fn packet_trailer_tally(&self) -> crate::model::PacketTrailerTally {
        let mut tally = crate::model::PacketTrailerTally::default();
        for mask in self.track_features.values().copied() {
            tally.observe(mask);
        }
        tally
    }

    pub fn take_effects(&mut self) -> Vec<Effect> {
        std::mem::take(&mut self.effects)
    }

    pub fn participant_connection(&self, sid: &ParticipantSid, now: Instant) -> Option<(u32, &'static str)> {
        use crate::transport_fallback::IceConnection;
        let p = self.participants.get(sid)?;
        // Go checks the publisher first, then the subscriber, skipping unknown paths.
        let path = std::iter::once(p.publish_transport())
            .chain(p.transports.iter().map(|(id, _)| *id))
            .find_map(|id| match p.fallback.kind(id) {
                IceConnection::Unknown => None,
                IceConnection::Udp => Some("udp"),
                IceConnection::Tcp => Some("tcp"),
                IceConnection::Turn => Some("turn"),
            })
            .unwrap_or_default();
        Some((now.saturating_duration_since(p.connected_at).as_millis() as u32, path))
    }

    pub fn participant_generation(&self, sid: &ParticipantSid) -> Option<SessionGeneration> {
        self.participants.get(sid).map(|p| p.generation)
    }

    pub fn publisher_answer_sent(&mut self, sid: &ParticipantSid, now: Instant) -> Option<Instant> {
        if self.closed {
            return None;
        }
        let p = self.participants.get_mut(sid)?;
        if p.is_disconnected() {
            return None;
        }
        let deadline = p
            .dynacast_resend
            .map_or(now + DYNACAST_RESEND_MAX_DELAY, |(_, deadline)| deadline);
        let due = (now + DYNACAST_RESEND_DELAY).min(deadline);
        p.dynacast_resend = Some((due, deadline));
        Some(due)
    }

    /// Periodic housekeeping. Returns the next time `tick` must run.
    pub fn tick(&mut self, now: Instant) -> Instant {
        self.disconnect_after_resume.retain(|_, until| now < *until);
        self.disconnect_before_resume
            .retain(|_, (until, _)| now < *until);
        self.flush_due_publisher_updates(now);
        if now >= self.next_batch_flush {
            self.flush_batched_updates(now);
            self.next_batch_flush =
                next_room_tick(self.next_batch_flush, now, UPDATE_BATCH_INTERVAL);
        }
        // ProtoProxy.worker tests time.Since(refreshedAt) when it handles
        // the tick, then stamps the changed snapshot with the ticker time.
        // A stalled worker receives one pending tick and skips missed periods.
        if now >= self.room_next_publish {
            let boundary = self.room_next_publish;
            self.room_next_publish = next_room_tick(boundary, now, ROOM_UPDATE_INTERVAL);
            if self.room_update_dirty
                && now.saturating_duration_since(self.room_refreshed_at) >= ROOM_UPDATE_INTERVAL
            {
                self.refresh_room_update(boundary);
            }
        }
        let due: Vec<ParticipantSid> = {
            let (due, pending): (Vec<_>, Vec<_>) =
                std::mem::take(&mut self.simulated_speaker_clears)
                    .into_iter()
                    .partition(|(at, _)| now >= *at);
            self.simulated_speaker_clears = pending;
            due.into_iter().map(|(_, sid)| sid).collect()
        };
        for sid in due {
            self.send_speaker_changes(vec![SpeakerInfo {
                sid,
                level: 0.0,
                active: false,
            }]);
        }
        self.reconcile_missing_subscriptions(now);
        self.supervise_errors(now);

        // Join verification and post-failure cleanup.
        let mut to_close = Vec::new();
        for p in self.participants.values() {
            if let Some((at, reason)) = close_deadline(p)
                && now >= at
            {
                to_close.push((p.sid().clone(), reason, reason == DisconnectReason::JoinFailure));
            }
        }
        for (sid, reason, send_leave) in to_close {
            self.remove_participant(&sid, reason, send_leave, now);
        }

        let mut resend = Vec::new();
        for p in self.participants.values_mut() {
            if p.dynacast_resend.is_some_and(|(due, _)| due <= now) {
                p.dynacast_resend = None;
                if !p.is_disconnected() {
                    resend.push(p.sid().clone());
                }
            }
        }
        for participant in resend {
            self.media(MediaCommand::ResendSubscribedQualities { participant });
        }

        // Go's `demandOffTimer` (`datatrack.go:269-286`): the `DynacastPauseDelay` callback re-checks
        // that no subscriber returned and that the track was not closed in the meantime -- the second
        // half is automatic here, because unpublishing drops the demand entry (`data_track.rs`).
        let mut demand_off = Vec::new();
        for (publisher, p) in self.participants.iter_mut() {
            for (track, demand) in &mut p.data_track_demand {
                if demand.off_at.is_some_and(|due| due <= now) {
                    demand.off_at = None;
                    demand_off.push((publisher.clone(), track.clone()));
                }
            }
        }
        for (publisher, track) in demand_off {
            if !self.data_track_wants(&track) {
                self.report_data_demand(&publisher, &track, false);
            }
        }

        let mut next = self.next_batch_flush.min(self.reliable_cache.prune(now));
        if let Some(due) = self.next_subscription_retry {
            next = next.min(due);
        }
        if let Some(due) = self.next_publisher_flush {
            next = next.min(due);
        }
        if !self.publication_monitors.is_empty() || !self.subscription_monitors.is_empty() {
            next = next.min(self.next_error_supervision);
        }
        if self.room_update_dirty {
            next = next.min(self.room_next_publish);
        }
        for (at, _) in &self.simulated_speaker_clears {
            next = next.min(*at);
        }
        for p in self.participants.values() {
            if let Some((due, _)) = p.dynacast_resend {
                next = next.min(due);
            }
            for demand in p.data_track_demand.values() {
                if let Some(due) = demand.off_at {
                    next = next.min(due);
                }
            }
            // Settings and unresolved data tracks share the subscriber's
            // reconciliation clock and entry budget with pending media.
            if p.subscriptions.values().any(|s| {
                !s.requested && (s.desired_since.is_some() || s.keep_until.is_some())
            }) || p.data_subscriptions.values().any(|s| {
                s.keep_until.is_some() || (p.info.permission.can_subscribe && !s.observing_source)
            }) {
                next = next.min(p.next_subscription_reconcile);
            }
            if let Some((at, _)) = close_deadline(p) {
                next = next.min(at);
            }
        }
        next
    }

    /// Idle rules (api-auth-webhook.md §3), evaluated by the runtime every second.
    ///
    /// The emptiness test is Go's `IsDependent`, so a fixed-source (WHIP) publisher holds the
    /// room open exactly like an SDK publisher does; only agents and recorders are exempt.
    pub fn should_close(&self) -> bool {
        if self.closed {
            return false;
        }
        if self.participants.values().any(|p| !p.is_grant_dependent()) {
            return false;
        }
        let now_s = crate::util::unix_s();
        if self.joined_at_s > 0 && self.left_at_s > 0 {
            now_s - self.left_at_s >= i64::from(self.info.departure_timeout_s)
        } else {
            now_s - self.info.creation_time_s >= i64::from(self.info.empty_timeout_s)
        }
    }

    /// Close the room, disconnecting everyone.
    pub fn close(&mut self, reason: RoomEndReason, now: Instant) {
        if self.closed {
            return;
        }
        let participant_reason = match reason {
            RoomEndReason::ApiDelete => DisconnectReason::RoomDeleted,
            RoomEndReason::ServerShutdown => DisconnectReason::ServerShutdown,
            RoomEndReason::IdleTimeout | RoomEndReason::Superseded => DisconnectReason::RoomClosed,
            // Go maps an unsuccessful open or unspecified close to
            // ParticipantCloseReasonNone, while RoomFinished keeps its reason.
            RoomEndReason::OpenFailed | RoomEndReason::Unknown => DisconnectReason::Unknown,
        };
        let sids: Vec<ParticipantSid> = self.participants.keys().cloned().collect();
        for sid in sids {
            self.remove_participant(&sid, participant_reason, true, now);
        }
        self.closed = true;
        // `RoomManager`'s closer reads `roomInfo := newRoom.ToProto()` (`roommanager.go:704`) and
        // gives that object to `RoomEnded` (`:705`, `events.go:60-66`), so the finished notice carries
        // the published snapshot rather than the room the removals above just emptied: each removal
        // marked the proxy dirty with `immediateChange` (`room.go:1437-1457`), which an ordinary exit
        // leaves false, and `protoProxy.Stop` (`room.go:828`) publishes nothing new.
        let room = self.published_room();
        self.effects
            .push(Effect::Event(EngineEvent::RoomFinished { room, reason }));
    }

    // ----- helpers shared by the submodules -----

    fn signal(&mut self, to: &ParticipantSid, event: SignalEvent) {
        self.effects.push(Effect::Signal {
            to: to.clone(),
            event,
        });
    }

    fn media(&mut self, cmd: MediaCommand) {
        self.effects.push(Effect::Media(cmd));
    }

    fn event(&mut self, ev: EngineEvent) {
        self.effects.push(Effect::Event(ev));
    }

    /// Send a leave honoring the client's protocol version (signaling.md §8).
    fn send_leave(&mut self, sid: &ParticipantSid, reason: DisconnectReason, action: LeaveAction) {
        let Some(p) = self.participants.get(sid) else {
            return;
        };
        // Old clients get nothing for the transport-failure (resume) case.
        if action == LeaveAction::Resume && !p.capabilities.regions_in_leave {
            return;
        }
        self.signal(sid, SignalEvent::Leave { reason, action });
    }

    /// Go `protoProxy.MarkDirty(immediate)` (`protoproxy.go:62-80`): the mark always sets `dirty`,
    /// and the refresh runs at once only when the change is immediate or the window since the last
    /// changed push has already elapsed. Otherwise the next ticker boundary past the window picks it
    /// up, so when a change arrives does not move the cadence, only whether there is one pending.
    fn mark_room_dirty(&mut self, immediate: bool, now: Instant) {
        self.room_update_dirty = true;
        if immediate || now - self.room_refreshed_at > ROOM_UPDATE_INTERVAL {
            // Go hands this to the proxy worker through `queueUpdate`; the handoff is a channel
            // send, so treating it as synchronous is what `room.go:1618-1622` observes anyway.
            self.refresh_room_update(now);
        }
    }

    /// Go `protoProxy.performUpdate(false, now)` (`protoproxy.go:108-140`): `dirty` is cleared
    /// before the rebuild, and an object that equals the cached one skips both the notification
    /// and the `refreshedAt` move. `room.go:1618-1622` is what turns the notification into the
    /// store and the push, so a suppressed rebuild is silent on both sides.
    fn refresh_room_update(&mut self, now: Instant) {
        self.room_update_dirty = false;
        let room = self.info();
        if self.room_proto_cache.as_ref() == Some(&room) {
            return;
        }
        self.room_proto_cache = Some(room.clone());
        self.room_refreshed_at = now;
        self.send_room_update(room);
    }

    fn sid_by_identity(&self, identity: &Identity) -> Option<ParticipantSid> {
        self.by_identity.get(identity).cloned()
    }

    fn enabled_publish_codecs(
        &self,
        rules: crate::client_codecs::CodecRestrictions,
    ) -> Vec<CodecSpec> {
        // ParticipantImpl.setupEnabledCodecs prepends each VP8, then H264,
        // then other video and finally audio. RTX stays internal to negotiation.
        let mut codecs = Vec::new();
        let mut video = Vec::new();
        let mut audio = Vec::new();
        for c in &self.info.enabled_codecs {
            if !rules.can_publish(&c.mime) || c.mime.eq_ignore_ascii_case("video/rtx") {
                continue;
            }
            if c.mime.eq_ignore_ascii_case("video/vp8") {
                codecs.insert(0, c.clone());
            } else if c.mime.eq_ignore_ascii_case("video/h264") {
                codecs.push(c.clone());
            } else if c.mime.get(..6).is_some_and(|m| m.eq_ignore_ascii_case("audio/")) {
                audio.push(c.clone());
            } else {
                video.push(c.clone());
            }
        }
        codecs.extend(video);
        codecs.extend(audio);
        codecs
    }

    /// Stream id for a down track (sfu-media.md §10).
    fn stream_id_for(
        &self,
        subscriber: &Participant,
        publisher: &ParticipantSid,
        track: &TrackInfo,
    ) -> String {
        if self.sync_streams && subscriber.capabilities.sync_stream_id && !track.stream.is_empty() {
            format!("{}|{}", publisher, track.stream)
        } else {
            format!("{}|{}", publisher, track.sid)
        }
    }
}

/// Per-room SIF trailer: ASCII base62 of 32 random bytes (signaling.md §2.1).
fn random_trailer() -> Vec<u8> {
    const ALPHABET: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let mut bytes = [0u8; 32];
    crate::util::fill_random(&mut bytes);
    // Repeated division of the 256-bit big-endian number by 62.
    let mut num = bytes.to_vec();
    let mut out = Vec::with_capacity(44);
    while num.iter().any(|b| *b != 0) {
        let mut rem: u32 = 0;
        for b in num.iter_mut() {
            let acc = (rem << 8) | u32::from(*b);
            *b = (acc / 62) as u8;
            rem = acc % 62;
        }
        out.push(ALPHABET[rem as usize]);
    }
    out.reverse();
    out
}
