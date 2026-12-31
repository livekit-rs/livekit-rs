//! Lifecycle events for webhooks and telemetry (impl-notes/api-auth-webhook.md §4.2).

use crate::model::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoomEndReason {
    Unknown,
    ApiDelete,
    IdleTimeout,
    ServerShutdown,
    Superseded,
    OpenFailed,
}

#[derive(Clone, Debug)]
pub enum EngineEvent {
    RoomStarted {
        room: RoomInfo,
    },
    RoomFinished {
        room: RoomInfo,
        reason: RoomEndReason,
    },
    /// Participant became ACTIVE (media connected).
    ParticipantJoined {
        room: RoomInfo,
        participant: ParticipantInfo,
    },
    /// Participant left after having been ACTIVE.
    ///
    /// The reason distinguishes the automatic-recording memo rules: a duplicate-identity
    /// eviction replaces a session of an identity that stays in the room, so the identity's
    /// participant-egress memo survives it (`room.go:1487-1495`).
    ParticipantLeft {
        room: RoomInfo,
        participant: ParticipantInfo,
        reason: DisconnectReason,
    },
    /// Participant closed without ever becoming ACTIVE.
    ParticipantConnectionAborted {
        room: RoomInfo,
        participant: ParticipantInfo,
        reason: DisconnectReason,
    },
    TrackPublished {
        room: RoomInfo,
        participant: ParticipantInfo,
        track: TrackInfo,
    },
    TrackUnpublished {
        room: RoomInfo,
        participant: ParticipantInfo,
        track: TrackInfo,
    },
}

/// Complete owner-local directory view, not a wire protocol or a Redis command.
/// The participant rows are the cached store view, excluding transient live
/// dimension reads. Terminal projections remain owned until acknowledged.
#[derive(Clone, Debug, PartialEq)]
pub struct RoomProjection {
    /// Source room generation and current cached directory fields.
    pub room: RoomInfo,
    /// Complete owner-local stored participant inventory for this generation.
    pub participants: Vec<ParticipantInfo>,
    /// Actual owner close state; retained until external cleanup is acknowledged.
    pub terminal: bool,
}

#[derive(Clone, Debug)]
pub struct TrackSnapshotEvent {
    pub room_sid: crate::ids::RoomSid,
    pub room_name: crate::ids::RoomName,
    pub participant: crate::ids::ParticipantSid,
    pub track: TrackInfo,
}

pub type TrackMuteEvent = TrackSnapshotEvent;

#[derive(Clone, Debug)]
pub struct TrackPublishRequestEvent {
    pub room_sid: crate::ids::RoomSid,
    pub room_name: crate::ids::RoomName,
    pub participant: crate::ids::ParticipantSid,
    pub identity: crate::ids::Identity,
    pub track: TrackInfo,
}

/// Sparse track snapshot emitted by Go NotifyMaxLayerChange.
#[derive(Clone, Debug)]
pub struct MaxLayerEvent {
    pub room_sid: crate::ids::RoomSid,
    pub room_name: crate::ids::RoomName,
    pub participant: crate::ids::ParticipantSid,
    pub track: crate::ids::TrackSid,
    pub quality: VideoQuality,
    pub width: u32,
    pub height: u32,
}

#[derive(Clone, Debug)]
pub enum SubscriptionChange {
    Requested,
    Failed(&'static str),
    Bound {
        publisher: crate::ids::ParticipantSid,
        identity: crate::ids::Identity,
        track: Box<TrackInfo>,
    },
    Unsubscribed(TrackKind),
}

#[derive(Clone, Debug)]
pub struct SubscriptionEvent {
    pub room_sid: crate::ids::RoomSid,
    pub room_name: crate::ids::RoomName,
    pub subscriber: crate::ids::ParticipantSid,
    pub track_sid: crate::ids::TrackSid,
    pub change: SubscriptionChange,
}

pub trait EventSink: Send + Sync + 'static {
    /// Must not block; implementations queue.
    fn emit(&self, event: EngineEvent);
    /// Analytics only. Mute transitions do not produce webhooks.
    fn track_mute_changed(&self, _event: TrackMuteEvent) {}
    /// Accepted declarations, including queued replacements, before media arrives.
    fn track_publish_requested(&self, _event: TrackPublishRequestEvent) {}
    fn track_published_update(&self, _event: TrackSnapshotEvent) {}
    /// Dynacast demand is independent of the layers currently arriving.
    fn max_subscribed_quality(&self, _event: MaxLayerEvent, _mime: String) {}
    fn max_layer_changed(&self, _event: MaxLayerEvent) {}
    /// Initial admission is separate from the ACTIVE webhook and from session resume.
    fn participant_admitted(
        &self,
        _room: &RoomInfo,
        _participant: &ParticipantInfo,
        _client: &crate::session::ClientMeta,
        _region: &str,
        _node: &str,
    ) {}
    fn participant_active(&self, _room: &RoomInfo, _participant: &ParticipantInfo, _elapsed_ms: u32, _path: &str) {}
    /// Successful resume is analytics-only and keeps the existing participant SID.
    fn participant_resumed(
        &self, _room: &RoomInfo, _participant: &ParticipantInfo, _node: &str, _reason: i32,
    ) {}
    fn subscription_event(&self, _event: SubscriptionEvent) {}
    fn reserve_room(&self, _room: &RoomInfo) -> Result<(), String> {
        Ok(())
    }
    fn cancel_room_reservation(&self, _room: &RoomInfo) {}
    fn wants_room_projection(&self) -> bool {
        false
    }
    fn project_room(&self, _projection: RoomProjection) {}
}

/// Sink that drops everything (no webhooks configured).
pub struct NullSink;

impl EventSink for NullSink {
    fn emit(&self, _event: EngineEvent) {}
}
