//! Protocol-neutral automatic recording policy and generation-owned publication
//! authorization. This module never interprets protobuf bytes, calls workers or
//! treats a launch request as recording success.
use crate::ids::{Identity, ParticipantSid, RoomSid, TrackSid};
use crate::model::ParticipantKind;
use std::collections::{BTreeMap, HashMap, HashSet};

/// Exact floating point configuration payload without making RoomConfig's Eq
/// depend on IEEE floating-point comparison (including signed zero).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FloatBits(pub u64);
impl FloatBits {
    pub fn from_value(value: f64) -> Self {
        Self(value.to_bits())
    }
    pub fn value(self) -> f64 {
        f64::from_bits(self.0)
    }
}
#[derive(Clone, Default, PartialEq, Eq)]
pub struct UploadProxy {
    pub url: String,
    pub username: String,
    pub password: String,
}
#[derive(Clone, Default, PartialEq, Eq)]
pub struct S3Destination {
    pub access_key: String,
    pub secret: String,
    pub region: String,
    pub endpoint: String,
    pub bucket: String,
    pub force_path_style: bool,
    pub metadata: BTreeMap<String, String>,
    pub tagging: String,
    pub content_disposition: String,
    pub proxy: Option<UploadProxy>,
    pub session_token: String,
    pub assume_role_arn: String,
    pub assume_role_external_id: String,
}
#[derive(Clone, Default, PartialEq, Eq)]
pub struct GcpDestination {
    pub credentials: String,
    pub bucket: String,
    pub proxy: Option<UploadProxy>,
}
#[derive(Clone, Default, PartialEq, Eq)]
pub struct AzureDestination {
    pub account_name: String,
    pub account_key: String,
    pub container_name: String,
}
#[derive(Clone, Default, PartialEq, Eq)]
pub struct AliOssDestination {
    pub access_key: String,
    pub secret: String,
    pub region: String,
    pub endpoint: String,
    pub bucket: String,
}
#[derive(Clone, PartialEq, Eq)]
pub enum UploadDestination {
    /// V2 StorageConfig is present but its provider oneof is unset.
    EmptyStorage,
    S3(Box<S3Destination>),
    Gcp(GcpDestination),
    Azure(AzureDestination),
    AliOss(AliOssDestination),
}
impl std::fmt::Debug for UploadDestination {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::EmptyStorage => "StorageConfig {}",
            Self::S3(_) => "S3(<redacted>)",
            Self::Gcp(_) => "Gcp(<redacted>)",
            Self::Azure(_) => "Azure(<redacted>)",
            Self::AliOss(_) => "AliOss(<redacted>)",
        })
    }
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AdvancedEncoding {
    pub width: i32,
    pub height: i32,
    pub depth: i32,
    pub framerate: i32,
    pub audio_codec: i32,
    pub audio_bitrate: i32,
    pub audio_frequency: i32,
    pub video_codec: i32,
    pub video_bitrate: i32,
    pub key_frame_interval: FloatBits,
    pub audio_quality: i32,
    pub video_quality: i32,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecordingEncoding {
    Preset(i32),
    Advanced(AdvancedEncoding),
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EncodedFilePolicy {
    pub file_type: i32,
    pub filepath: String,
    pub disable_manifest: bool,
    pub destination: Option<UploadDestination>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SegmentedFilePolicy {
    pub protocol: i32,
    pub filename_prefix: String,
    pub playlist_name: String,
    pub segment_duration: u32,
    pub disable_manifest: bool,
    pub filename_suffix: i32,
    pub live_playlist_name: String,
    pub destination: Option<UploadDestination>,
}
/// Opaque launch options for worker versions newer than the server.
/// Share within a room generation and never log storage credentials.
#[derive(Clone, PartialEq, Eq)]
pub struct RecordingSource(pub std::sync::Arc<[u8]>);

impl std::fmt::Debug for RecordingSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RecordingSource(<redacted>)")
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ParticipantRecordingPolicy {
    pub source: Option<RecordingSource>,
    pub encoding: Option<RecordingEncoding>,
    pub files: Vec<EncodedFilePolicy>,
    pub segments: Vec<SegmentedFilePolicy>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TrackRecordingPolicy {
    pub source: Option<RecordingSource>,
    pub filepath: String,
    /// `AutoTrackEgress.disable_manifest`, copied by the auto-track builder like the
    /// other four switch fields (`egress/auto.go:142-155`). Retained through the
    /// token/preset roundtrip.
    pub disable_manifest: bool,
    pub destination: Option<UploadDestination>,
}
/// `livekit.StreamDestination`: a named stream target the egress service resolves
/// `StreamOutput.add_destinations` against.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct StreamDestinationPolicy {
    pub id: String,
    pub url: String,
}
#[derive(Clone, Default, PartialEq, Eq)]
pub struct StreamRecordingPolicy {
    pub protocol: i32,
    pub urls: Vec<String>,
    /// Named destinations; empty means the plain `urls` form.
    pub destinations: Vec<StreamDestinationPolicy>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ImageRecordingPolicy {
    pub capture_interval: u32,
    pub width: i32,
    pub height: i32,
    pub filename_prefix: String,
    pub filename_suffix: i32,
    pub image_codec: i32,
    pub disable_manifest: bool,
    pub destination: Option<UploadDestination>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecordingEventFilter {
    pub include_events: Vec<String>,
    pub exclude_events: Vec<String>,
}
#[derive(Clone, Default, PartialEq, Eq)]
pub struct RecordingWebhook {
    pub url: String,
    pub signing_key: String,
    pub filter: Option<RecordingEventFilter>,
}
impl std::fmt::Debug for RecordingWebhook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecordingWebhook")
            .field("url", &"[REDACTED]")
            .field("signing_key", &"[REDACTED]")
            .field("filter", &self.filter)
            .finish()
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompositeLegacyOutput {
    File(EncodedFilePolicy),
    Stream(StreamRecordingPolicy),
    Segments(SegmentedFilePolicy),
}
/// Create-only full composite policy; the runtime holds the actual generation
/// while awaiting its adapter launcher. No protobuf type or bytes enter core.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct RoomCompositeRecordingPolicy {
    pub room_name: String,
    pub layout: String,
    pub audio_only: bool,
    pub audio_mixing: i32,
    pub video_only: bool,
    pub custom_base_url: String,
    pub legacy_output: Option<CompositeLegacyOutput>,
    pub encoding: Option<RecordingEncoding>,
    pub files: Vec<EncodedFilePolicy>,
    pub streams: Vec<StreamRecordingPolicy>,
    pub segments: Vec<SegmentedFilePolicy>,
    pub images: Vec<ImageRecordingPolicy>,
    pub webhooks: Vec<RecordingWebhook>,
}
/// `livekit.FileOutput`: the v2 file target. Unlike the v1 `EncodedFileOutput`, its storage lives on
/// the carrier `Output`, so this mirror has no destination field.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConfigFilePolicy {
    pub file_type: i32,
    pub filepath: String,
    pub disable_manifest: bool,
}
/// One `livekit.Output` of a v2 config. Upstream moves the list verbatim into the launch request, so
/// the mirror keeps a single ordered list instead of the v1 per-kind vectors.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigOutput {
    pub kind: ConfigOutputKind,
    pub storage: Option<UploadDestination>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConfigOutputKind {
    File(ConfigFilePolicy),
    Stream(StreamRecordingPolicy),
    Segments(SegmentedFilePolicy),
    Images(ImageRecordingPolicy),
    /// The carrier was stored with no oneof case. Upstream counts it as an output, so the entry stays.
    Empty,
}
/// `livekit.ParticipantEgressConfig`, the v2 alternative stored in `RoomInternal` field 9.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ParticipantConfigPolicy {
    pub source: Option<RecordingSource>,
    pub prefer_screen_share: bool,
    pub capture_data: bool,
    pub encoding: Option<RecordingEncoding>,
    pub outputs: Vec<ConfigOutput>,
    pub storage: Option<UploadDestination>,
    pub webhooks: Vec<RecordingWebhook>,
}
/// `livekit.TrackEgressConfig`, the v2 alternative stored in `RoomInternal` field 10.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TrackConfigPolicy {
    pub source: Option<RecordingSource>,
    pub encoding: Option<RecordingEncoding>,
    pub outputs: Vec<ConfigOutput>,
    pub storage: Option<UploadDestination>,
    pub webhooks: Vec<RecordingWebhook>,
}
/// This is RoomInternal's recording subset. RoomComposite is a create-only
/// request and must be resolved separately before obtaining the actual owner.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct AutomaticRecording {
    pub room: Option<RoomCompositeRecordingPolicy>,
    pub participant: Option<ParticipantRecordingPolicy>,
    pub tracks: Option<TrackRecordingPolicy>,
    /// The v2 legs of the same record. `egress/auto.go:42,93` prefers them over the v1 pair, so a
    /// generation holding both shapes must launch only these.
    pub participant_config: Option<ParticipantConfigPolicy>,
    pub track_config: Option<TrackConfigPolicy>,
    /// `RoomEgress.room_egress` (field 4): a whole `livekit.StartEgressRequest` kept as its wire
    /// encoding, the same opaque carrier `model::DataBlob` uses, because this crate cannot name a
    /// protobuf type. Like `room` it is create-request-only material that `RoomInternal` has no
    /// field for, and `egress/auto.go:29-32` launches it verbatim with only `room_name` replaced,
    /// so the adapter must be able to re-emit it byte-for-byte.
    pub room_egress_wire: Option<Vec<u8>>,
}

/// Which room-level launch a merged recording config selects.
#[derive(Clone, PartialEq, Eq)]
#[allow(
    clippy::large_enum_variant,
    reason = "Resolved once per room creation and moved by value into the launcher, so boxing the v1 composite would add an allocation without relieving any hot path."
)]
pub enum RoomRecordingLeg {
    /// The v1 `RoomEgress.room` composite.
    Composite(RoomCompositeRecordingPolicy),
    /// The v2 `RoomEgress.room_egress`: a `livekit.StartEgressRequest` wire encoding, opaque here
    /// because this crate cannot name a protobuf type.
    StartEgress(Vec<u8>),
}

// Stream keys can occur in both paths and queries. The opaque v2 room
// request can also contain storage credentials, even as a byte array.
macro_rules! redact_recording_debug {
    ($($ty:ident),+) => {$(
        impl std::fmt::Debug for $ty {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(concat!(stringify!($ty), "(<redacted>)"))
            }
        }
    )+};
}
redact_recording_debug!(
    StreamDestinationPolicy,
    StreamRecordingPolicy,
    RoomCompositeRecordingPolicy,
    RoomRecordingLeg,
    AutomaticRecording
);

impl AutomaticRecording {
    /// Separate the one-shot room launch from the RoomInternal publication
    /// policy. Neither room request (including its storage credentials) should
    /// be retained by the room task once the creation lease is released.
    pub fn into_launch_parts(mut self) -> (Option<RoomRecordingLeg>, Option<Self>) {
        let composite = self.room.take();
        let room = self
            .room_egress_wire
            .take()
            .map(RoomRecordingLeg::StartEgress)
            .or_else(|| composite.map(RoomRecordingLeg::Composite));
        let on_publish = self.participant.is_some()
            || self.tracks.is_some()
            || self.participant_config.is_some()
            || self.track_config.is_some();
        (room, on_publish.then_some(self))
    }


    /// `protocol@74479d5d egress/auto.go:29-40` returns the v2 request whenever the field is
    /// *present*, so `room_egress: {}` launches an otherwise empty request; only its absence falls
    /// through to the v1 composite.
    pub fn room_leg(&self) -> Option<RoomRecordingLeg> {
        self.room_egress_wire
            .as_ref()
            .map(|v| RoomRecordingLeg::StartEgress(v.clone()))
            .or_else(|| {
                self.room
                    .as_ref()
                    .map(|v| RoomRecordingLeg::Composite(v.clone()))
            })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecordingLaunch {
    Participant {
        room_sid: RoomSid,
        participant_sid: ParticipantSid,
        identity: Identity,
        policy: ParticipantRecordingPolicy,
    },
    Track {
        room_sid: RoomSid,
        participant_sid: ParticipantSid,
        identity: Identity,
        track_sid: TrackSid,
        policy: TrackRecordingPolicy,
    },
    ParticipantConfig {
        room_sid: RoomSid,
        participant_sid: ParticipantSid,
        identity: Identity,
        policy: ParticipantConfigPolicy,
    },
    TrackConfig {
        room_sid: RoomSid,
        participant_sid: ParticipantSid,
        identity: Identity,
        track_sid: TrackSid,
        /// `egress/auto.go:100` splits on AUDIO alone: every other track kind, including a kind this
        /// port cannot name, becomes a `video_track_id` source.
        audio: bool,
        policy: TrackConfigPolicy,
    },
}
struct Publisher {
    sid: ParticipantSid,
    // room.go:1189-1195,1495 retains every attempted SID until participant
    // removal. Neither worker failure nor unpublish permits another attempt.
    tracks: HashSet<TrackSid>,
}
// Keep only the selected publication legs in each room task. Room starts
// and superseded v1 credentials have no role after allocation.
#[derive(Default)]
struct PublicationPolicy {
    participant: Option<Box<ParticipantRecordingPolicy>>,
    tracks: Option<Box<TrackRecordingPolicy>>,
    participant_config: Option<Box<ParticipantConfigPolicy>>,
    track_config: Option<Box<TrackConfigPolicy>>,
}

impl From<AutomaticRecording> for PublicationPolicy {
    fn from(policy: AutomaticRecording) -> Self {
        Self {
            participant: policy
                .participant
                .filter(|_| policy.participant_config.is_none())
                .map(Box::new),
            tracks: policy
                .tracks
                .filter(|_| policy.track_config.is_none())
                .map(Box::new),
            participant_config: policy.participant_config.map(Box::new),
            track_config: policy.track_config.map(Box::new),
        }
    }
}

/// Exactly one room generation owns this object; never a name-only global map.
/// Attempts are marked synchronously before the returned launch is scheduled.
/// A failure does not undo dedupe; leave/room close clear ownership, and a
/// duplicate-identity replacement clears only the session-scoped track memo.
/// No retry/result queue is hidden here: the runtime must consume both returned
/// launches reliably and route actual failure events through the adapter.
pub struct RecordingLifecycle {
    room_sid: RoomSid,
    policy: PublicationPolicy,
    publishers: HashMap<Identity, Publisher>,
    /// Go `room.go:1169 launchedParticipantEgress`, keyed by identity rather than session because
    /// the job records the identity and survives a duplicate-identity replacement
    /// (`room.go:1487-1495`). The track memo is session-scoped and lives in `Publisher`.
    participant_launched: HashSet<Identity>,
    closed: bool,
}
impl RecordingLifecycle {
    pub fn new(room_sid: RoomSid, policy: AutomaticRecording) -> Self {
        Self {
            room_sid,
            policy: policy.into(),
            publishers: HashMap::new(),
            participant_launched: HashSet::new(),
            closed: false,
        }
    }
    /// Invoke on actual owner participant registration, not a stale publication
    /// or a telemetry sink. Resume of the same SID retains prior attempt state.
    pub fn registered(&mut self, room_sid: &RoomSid, identity: Identity, sid: ParticipantSid) {
        if self.closed || room_sid != &self.room_sid {
            return;
        }
        if self.publishers.get(&identity).is_some_and(|p| p.sid == sid) {
            return;
        }
        self.publishers.insert(
            identity,
            Publisher {
                sid,
                tracks: HashSet::new(),
            },
        );
    }
    /// Call only after actual media publication, not AddTrack/TrackPublished
    /// acknowledgement and not data-track publication. At most two actions.
    /// `egress/auto.go:42,93` prefer the v2 config of a leg over its v1 pair, so a generation
    /// carrying both shapes launches the v2 arm only.
    pub fn published(
        &mut self,
        room_sid: &RoomSid,
        identity: &Identity,
        sid: &ParticipantSid,
        kind: ParticipantKind,
        track_sid: TrackSid,
        audio: bool,
    ) -> Vec<RecordingLaunch> {
        if self.closed || room_sid != &self.room_sid {
            return Vec::new();
        }
        let Some(p) = self.publishers.get_mut(identity).filter(|p| &p.sid == sid) else {
            return Vec::new();
        };
        // Recording policy is fixed for this room generation. Only retain an
        // identity across session replacement if a participant job can exist.
        let participant = (self.policy.participant_config.is_some() || self.policy.participant.is_some())
            && !self.participant_launched.contains(identity);
        // EGRESS publishers are excluded only from track recording.
        let track = kind != ParticipantKind::Egress
            && (self.policy.track_config.is_some() || self.policy.tracks.is_some())
            && !p.tracks.contains(&track_sid);
        let mut actions = Vec::with_capacity(usize::from(participant) + usize::from(track));
        if participant {
            self.participant_launched.insert(identity.clone());
            if let Some(policy) = self.policy.participant_config.as_deref() {
                actions.push(RecordingLaunch::ParticipantConfig {
                    room_sid: self.room_sid.clone(),
                    participant_sid: sid.clone(),
                    identity: identity.clone(),
                    policy: policy.clone(),
                });
            } else if let Some(policy) = self.policy.participant.as_deref() {
                actions.push(RecordingLaunch::Participant {
                    room_sid: self.room_sid.clone(),
                    participant_sid: sid.clone(),
                    identity: identity.clone(),
                    policy: policy.clone(),
                });
            }
        }
        if track {
            p.tracks.insert(track_sid.clone());
            if let Some(policy) = self.policy.track_config.as_deref() {
                actions.push(RecordingLaunch::TrackConfig {
                    room_sid: self.room_sid.clone(),
                    participant_sid: sid.clone(),
                    identity: identity.clone(),
                    track_sid,
                    audio,
                    policy: policy.clone(),
                });
            } else if let Some(policy) = self.policy.tracks.as_deref() {
                actions.push(RecordingLaunch::Track {
                    room_sid: self.room_sid.clone(),
                    participant_sid: sid.clone(),
                    identity: identity.clone(),
                    track_sid,
                    policy: policy.clone(),
                });
            }
        }
        actions
    }
    /// `duplicate_identity` is Go's `reason == ParticipantCloseReasonDuplicateIdentity`: the
    /// identity stays in the room under a new session, so its running participant job keeps the
    /// memo. Every other delete clears it, and a stale leave deletes nothing at all
    /// (`room.go:1470-1495`).
    pub fn left(
        &mut self,
        room_sid: &RoomSid,
        identity: &Identity,
        sid: &ParticipantSid,
        duplicate_identity: bool,
    ) {
        if room_sid != &self.room_sid {
            return;
        }
        let Some(p) = self.publishers.get(identity) else {
            return;
        };
        if &p.sid != sid {
            return;
        }
        self.publishers.remove(identity);
        if !duplicate_identity {
            self.participant_launched.remove(identity);
        }
    }
    pub fn closed(&mut self, room_sid: &RoomSid) {
        if room_sid == &self.room_sid {
            self.closed = true;
            self.policy = PublicationPolicy::default();
            self.publishers.clear();
            self.participant_launched.clear();
        }
    }
}
/// Exact fixed Go rtc/egress.go getFilePath: first byte '.' in the whole path,
/// not filepath.Ext or the final basename. Known awkward directory-dot behavior
/// remains observable and must not be silently corrected by this compatibility layer.
pub fn auto_track_filepath(path: &str) -> String {
    track_id_filepath(path, "{track_id}")
}
/// `protocol@74479d5d egress/auto.go:165-175 trackFilepath`. The v1 auto-track source passes the
/// token itself as the id, which makes a templated path a no-op; the v2 source passes a real track SID.
pub fn track_id_filepath(path: &str, track_id: &str) -> String {
    if path.contains("{track_id}") {
        return path.replace("{track_id}", track_id);
    }
    if path.is_empty() || path.ends_with('/') {
        return path.into();
    }
    match path.find('.') {
        Some(i) => format!("{}-{}{}", &path[..i], track_id, &path[i..]),
        None => format!("{path}-{track_id}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn ids() -> (RoomSid, Identity, ParticipantSid) {
        ("RM_old".into(), "publisher".into(), "PA_old".into())
    }
    fn policy() -> AutomaticRecording {
        AutomaticRecording {
            participant: Some(Default::default()),
            tracks: Some(Default::default()),
            ..Default::default()
        }
    }
    #[test]
    fn track_only_replacement_keeps_no_participant_job_or_duplicate_action_buffer() {
        let (room, id, old) = ids();
        let mut life = RecordingLifecycle::new(room.clone(), AutomaticRecording {
            tracks: Some(Default::default()),
            ..Default::default()
        });
        for sid in [old, "PA_new".into()] {
            life.registered(&room, id.clone(), sid.clone());
            let mut publish = || {
                life.published(&room, &id, &sid, ParticipantKind::Standard, "TR_a".into(), true)
            };
            assert!(matches!(publish().as_slice(), [RecordingLaunch::Track { .. }]));
            let duplicate = publish();
            assert!(duplicate.is_empty());
            assert_eq!(duplicate.capacity(), 0);
            life.left(&room, &id, &sid, true);
            assert!(life.participant_launched.is_empty());
        }
    }

    #[test]
    fn attempts_only_after_registered_actual_publication_and_deduped_even_after_failure() {
        let (room, id, sid) = ids();
        let mut life = RecordingLifecycle::new(room.clone(), policy());

        assert!(
            life.published(
                &room,
                &id,
                &sid,
                ParticipantKind::Standard,
                "TR_a".into(),
                false
            )
            .is_empty()
        );
        life.registered(&room, id.clone(), sid.clone());
        let first = life.published(
            &room,
            &id,
            &sid,
            ParticipantKind::Standard,
            "TR_a".into(),
            false,
        );
        assert_eq!(first.len(), 2);
        assert!(
            life.published(
                &room,
                &id,
                &sid,
                ParticipantKind::Standard,
                "TR_a".into(),
                false
            )
            .is_empty()
        );
        // Returning an actual RPC error must not reset source attempt state.
        let next = life.published(
            &room,
            &id,
            &sid,
            ParticipantKind::Standard,
            "TR_b".into(),
            false,
        );
        assert!(
            matches!(next.as_slice(),[RecordingLaunch::Track{track_sid,..}]if track_sid.0=="TR_b")
        );
        life.registered(&room, id.clone(), sid.clone()); // resume preserves attempts
        assert!(
            life.published(
                &room,
                &id,
                &sid,
                ParticipantKind::Standard,
                "TR_b".into(),
                false
            )
            .is_empty()
        );
    }
    #[test]
    fn replacement_and_stale_leave_are_sid_fenced_not_name_only() {
        let (room, id, old) = ids();
        let new: ParticipantSid = "PA_new".into();
        let mut life = RecordingLifecycle::new(room.clone(), policy());
        life.registered(&room, id.clone(), old.clone());
        assert_eq!(
            life.published(
                &room,
                &id,
                &old,
                ParticipantKind::Standard,
                "TR_a".into(),
                false
            )
            .len(),
            2
        );
        life.registered(&room, id.clone(), new.clone());
        life.left(&room, &id, &old, false);
        assert!(
            life.published(
                &room,
                &id,
                &old,
                ParticipantKind::Standard,
                "TR_a".into(),
                false
            )
            .is_empty()
        );
        // The stale leave was fenced, so this only shows that replacing the session does not
        // re-open the identity-scoped participant memo the old session had already claimed.
        assert!(matches!(
            life.published(
                &room,
                &id,
                &new,
                ParticipantKind::Standard,
                "TR_a".into(),
                false
            )
            .as_slice(),
            [RecordingLaunch::Track { .. }]
        ));
        life.left(&room, &id, &new, false);
        assert!(
            life.published(
                &room,
                &id,
                &new,
                ParticipantKind::Standard,
                "TR_b".into(),
                false
            )
            .is_empty()
        );
    }
    /// Go `room.go:1487-1495`: a duplicate-identity eviction keeps the participant memo because
    /// the recorded identity stays in the room, so the replacement session must not start a
    /// second job over the same tracks. An ordinary departure clears it and the next session
    /// of that identity records again.
    #[test]
    fn duplicate_identity_eviction_keeps_the_participant_memo() {
        let (room, id, old) = ids();
        let new: ParticipantSid = "PA_new".into();
        for replace_first in [false, true] {
            let mut life = RecordingLifecycle::new(room.clone(), policy());
            life.registered(&room, id.clone(), old.clone());
            assert_eq!(
                life.published(
                    &room,
                    &id,
                    &old,
                    ParticipantKind::Standard,
                    "TR_a".into(),
                    false
                )
                .len(),
                2
            );
            if replace_first {
                life.registered(&room, id.clone(), new.clone());
                life.left(&room, &id, &old, true);
            } else {
                life.left(&room, &id, &old, true);
                life.registered(&room, id.clone(), new.clone());
            }
            assert!(
                matches!(
                    life.published(
                        &room,
                        &id,
                        &new,
                        ParticipantKind::Standard,
                        "TR_a".into(),
                        false
                    )
                    .as_slice(),
                    [RecordingLaunch::Track { .. }]
                ),
                "replace_first {replace_first}"
            );
            life.left(&room, &id, &new, false);
            life.registered(&room, id.clone(), "PA_third".into());
            assert_eq!(
                life.published(
                    &room,
                    &id,
                    &"PA_third".into(),
                    ParticipantKind::Standard,
                    "TR_a".into(),
                    false
                )
                .len(),
                2,
                "an ordinary leave lets the next session launch both legs"
            );
        }
    }
    #[test]
    fn egress_exclusion_is_only_track_and_other_room_cannot_clear() {
        let (room, id, sid) = ids();
        let mut life = RecordingLifecycle::new(room.clone(), policy());
        life.registered(&room, id.clone(), sid.clone());
        let actions = life.published(
            &room,
            &id,
            &sid,
            ParticipantKind::Egress,
            "TR_a".into(),
            false,
        );
        assert!(matches!(
            actions.as_slice(),
            [RecordingLaunch::Participant { .. }]
        ));
        life.closed(&RoomSid("RM_new".into()));
        assert!(
            life.published(
                &room,
                &id,
                &sid,
                ParticipantKind::Egress,
                "TR_b".into(),
                false
            )
            .is_empty()
        );
        life.closed(&room);
        life.registered(&room, id.clone(), sid.clone());
        assert!(
            life.published(
                &room,
                &id,
                &sid,
                ParticipantKind::Standard,
                "TR_b".into(),
                false
            )
            .is_empty()
        );
    }
    #[test]
    fn filepath_uses_fixed_source_first_dot_and_preserves_utf8() {
        for (input, output) in [
            ("", ""),
            ("dir/", "dir/"),
            ("{track_id}.ogg", "{track_id}.ogg"),
            ("x", "x-{track_id}"),
            ("x.ogg", "x-{track_id}.ogg"),
            ("dir.with.dot/x", "dir-{track_id}.with.dot/x"),
            ("é.ogg", "é-{track_id}.ogg"),
        ] {
            assert_eq!(auto_track_filepath(input), output);
        }
    }
    #[test]
    fn v2_config_legs_prefer_their_arm_over_the_v1_pair_of_the_same_leg() {
        let (room, id, sid) = ids();
        let mut life = RecordingLifecycle::new(
            room.clone(),
            AutomaticRecording {
                participant: Some(Default::default()),
                tracks: Some(Default::default()),
                participant_config: Some(Default::default()),
                track_config: Some(Default::default()),
                ..Default::default()
            },
        );
        life.registered(&room, id.clone(), sid.clone());
        assert!(matches!(
            life.published(
                &room,
                &id,
                &sid,
                ParticipantKind::Standard,
                "TR_a".into(),
                true
            )
            .as_slice(),
            [
                RecordingLaunch::ParticipantConfig { .. },
                RecordingLaunch::TrackConfig { audio: true, .. }
            ]
        ));
        // A second track of the same publisher is only the track leg, and a non-audio
        // publication keeps the `video_track_id` source that `auto.go:100` gives it.
        assert!(matches!(
            life.published(&room, &id, &sid, ParticipantKind::Standard, "TR_b".into(), false)
                .as_slice(),
            [RecordingLaunch::TrackConfig { audio: false, track_sid, .. }]
                if track_sid.0 == "TR_b"
        ));
    }
    #[test]
    fn v2_config_legs_alone_are_enough_and_egress_kind_still_skips_only_the_track() {
        let (room, id, sid) = ids();
        let mut life = RecordingLifecycle::new(
            room.clone(),
            AutomaticRecording {
                participant_config: Some(Default::default()),
                track_config: Some(Default::default()),
                ..Default::default()
            },
        );
        life.registered(&room, id.clone(), sid.clone());
        assert!(matches!(
            life.published(
                &room,
                &id,
                &sid,
                ParticipantKind::Egress,
                "TR_a".into(),
                true
            )
            .as_slice(),
            [RecordingLaunch::ParticipantConfig { .. }]
        ));
    }
    #[test]
    fn no_leg_of_either_shape_leaves_the_track_memo_untouched() {
        // `room.go:1183-1195` only records a track SID once a builder returned a request, so an
        // unconfigured generation must not consume the SID it saw.
        let (room, id, sid) = ids();
        let mut life = RecordingLifecycle::new(room.clone(), AutomaticRecording::default());
        life.registered(&room, id.clone(), sid.clone());
        assert!(
            life.published(
                &room,
                &id,
                &sid,
                ParticipantKind::Standard,
                "TR_a".into(),
                true
            )
            .is_empty()
        );
        assert!(
            life.published(
                &room,
                &id,
                &sid,
                ParticipantKind::Standard,
                "TR_a".into(),
                true
            )
            .is_empty()
        );
    }
    #[test]
    fn track_id_filepath_substitutes_the_actual_sid_on_every_v2_shape() {
        for (input, output) in [
            ("", ""),
            ("t/dir/", "t/dir/"),
            ("t/{track_id}.mcap", "t/TR_1.mcap"),
            ("t/noext", "t/noext-TR_1"),
            ("t/plain.mp4", "t/plain-TR_1.mp4"),
            ("dir.with.dot/x", "dir-TR_1.with.dot/x"),
            ("{track_id}", "TR_1"),
        ] {
            assert_eq!(track_id_filepath(input, "TR_1"), output);
        }
        // The v1 source passes the token as the id, which makes a templated path a no-op.
        assert_eq!(
            auto_track_filepath("t/{track_id}.mcap"),
            "t/{track_id}.mcap"
        );
        assert_eq!(auto_track_filepath("t/plain.mp4"), "t/plain-{track_id}.mp4");
    }
    #[test]
    fn publication_policy_releases_unused_and_closed_recording_options() {
        let (room, _, _) = ids();
        let mut cfg = policy();
        let bytes: std::sync::Arc<[u8]> = vec![91, 92, 93].into();
        cfg.tracks.as_mut().unwrap().source = Some(RecordingSource(bytes.clone()));
        cfg.track_config = Some(TrackConfigPolicy {
            source: Some(RecordingSource(bytes.clone())),
            ..Default::default()
        });
        cfg.room_egress_wire = Some(bytes.to_vec());
        assert!(!format!("{cfg:?} {:?}", cfg.room_leg()).contains("91, 92, 93"));
        let mut lifecycle = RecordingLifecycle::new(room.clone(), cfg);
        assert_eq!(std::sync::Arc::strong_count(&bytes), 2);
        lifecycle.closed(&room);
        assert_eq!(std::sync::Arc::strong_count(&bytes), 1);
    }

    #[test]
    fn config_keeps_optional_zero_and_sensitive_debug_redacts() {
        assert_ne!(
            AutomaticRecording::default(),
            AutomaticRecording {
                tracks: Some(Default::default()),
                ..Default::default()
            }
        );
        assert_ne!(None, Some(RecordingEncoding::Preset(0)));
        let value = UploadDestination::Gcp(GcpDestination {
            credentials: "sensitive-test".into(),
            ..Default::default()
        });
        assert!(!format!("{value:?}").contains("sensitive-test"));
        let stream = StreamRecordingPolicy {
            urls: vec!["rtmps://example.com/live/sensitive-test".into()],
            ..Default::default()
        };
        let webhook = RecordingWebhook {
            url: "https://example.com/?token=sensitive-test".into(),
            ..Default::default()
        };
        assert!(!format!("{stream:?} {webhook:?}").contains("sensitive-test"));
        let negative_zero = FloatBits::from_value(-0.0);
        assert_eq!(negative_zero.value().to_bits(), (-0.0f64).to_bits());
    }
    /// `protocol@74479d5d egress/auto.go:29-40` decides the room arm by field presence before it
    /// looks at contents, so an empty v2 request outranks a populated v1 composite.
    #[test]
    fn room_leg_is_consumed_without_retaining_create_requests_on_publish() {
        let mut mixed = policy();
        mixed.room = Some(Default::default());
        mixed.room_egress_wire = Some(vec![10, 1, b'r']);
        let expected = mixed.room_leg();
        let (room, publishing) = mixed.into_launch_parts();
        assert_eq!(room, expected);
        assert_eq!(publishing, Some(policy()));

        let room_only = AutomaticRecording {
            room: Some(Default::default()),
            ..Default::default()
        };
        assert_eq!(room_only.clone().into_launch_parts(), (room_only.room_leg(), None));
        assert_eq!(AutomaticRecording::default().into_launch_parts(), (None, None));
        for publishing in [
            policy(),
            AutomaticRecording {
                participant_config: Some(Default::default()),
                ..Default::default()
            },
            AutomaticRecording {
                track_config: Some(Default::default()),
                ..Default::default()
            },
        ] {
            assert_eq!(publishing.clone().into_launch_parts(), (None, Some(publishing)));
        }
    }

    #[test]
    fn room_leg_resolves_v2_presence_over_the_v1_composite() {
        assert_eq!(AutomaticRecording::default().room_leg(), None);
        assert_eq!(
            AutomaticRecording {
                participant: Some(Default::default()),
                ..Default::default()
            }
            .room_leg(),
            None,
            "a publish-side leg is never a create-side room launch"
        );
        let composite = AutomaticRecording {
            room: Some(RoomCompositeRecordingPolicy {
                audio_only: true,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(matches!(
            composite.room_leg(),
            Some(RoomRecordingLeg::Composite(ref p)) if p.audio_only
        ));
        assert_eq!(
            AutomaticRecording {
                room_egress_wire: Some(Vec::new()),
                ..composite.clone()
            }
            .room_leg(),
            Some(RoomRecordingLeg::StartEgress(Vec::new())),
            "presence, not emptiness, selects the v2 arm"
        );
        assert_eq!(
            AutomaticRecording {
                room_egress_wire: Some(vec![0x0a, 0x01, b'r']),
                ..composite
            }
            .room_leg(),
            Some(RoomRecordingLeg::StartEgress(vec![0x0a, 0x01, b'r'])),
            "the carrier bytes reach the launch unchanged"
        );
    }
}
