//! Protocol-agnostic domain model. Field sets mirror what the LiveKit adapter needs,
//! but nothing here depends on generated wire types (ARCH-01).

use std::collections::BTreeMap;

use crate::ids::*;
use crate::permission::ParticipantPermission;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TrackKind {
    Audio,
    Video,
    Data,
    /// Open protocol type, retained until the owner checks AUDIO/VIDEO.
    Unrecognized(UnrecognizedTrackKind),
}

/// Private inner value prevents a second representation of known0..2.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct UnrecognizedTrackKind(i32);

impl TrackKind {
    /// Match the receiver kind before consuming a pending track (Go validMediaTrackCodec).
    pub(crate) fn accepts_media_mime(self, mime: &str) -> bool {
        match self {
            Self::Audio => mime.starts_with("audio/"),
            Self::Video => mime.starts_with("video/"),
            Self::Data | Self::Unrecognized(_) => false,
        }
    }


    pub fn from_i32(value: i32) -> Self {
        match value {
            0 => Self::Audio,
            1 => Self::Video,
            2 => Self::Data,
            value => Self::Unrecognized(UnrecognizedTrackKind(value)),
        }
    }

    pub fn as_i32(self) -> i32 {
        match self {
            Self::Audio => 0,
            Self::Video => 1,
            Self::Data => 2,
            Self::Unrecognized(value) => value.0,
        }
    }

    /// The `kind` label of the two track gauges: upstream passes `track.Type.String()`
    /// (`telemetry/events.go:253,327,366`), whose protoc-gen-go fallback for a value outside
    /// the enum is its decimal.
    pub fn prom_label(self) -> String {
        match self {
            Self::Audio => "AUDIO".to_string(),
            Self::Video => "VIDEO".to_string(),
            Self::Data => "DATA".to_string(),
            Self::Unrecognized(value) => value.0.to_string(),
        }
    }
}

/// The `kind` children behind `livekit_track_published_total` and
/// `livekit_track_subscribed_total` (`prometheus/rooms.go:84-95`). Go mutates them with
/// `AddPublishedTrack`/`SubPublishedTrack` (`rooms.go:218-226`) and
/// `RecordTrackSubscribeSuccess`/`RecordTrackUnsubscribed` (`rooms.go:360-374`), so a kind that
/// has been sighted once stays a GaugeVec child and keeps exporting `0` after its last track is
/// gone. The set of children is therefore not derivable from the live tracks at scrape time.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TrackKindTally {
    children: Vec<(TrackKind, u32)>,
}

impl TrackKindTally {
    /// Creates the child Go creates when the first track of this kind is published or subscribed.
    pub fn observe(&mut self, kind: TrackKind) {
        if !self.children.iter().any(|(seen, _)| *seen == kind) {
            self.children.push((kind, 0));
        }
    }

    /// Rewrites every child's value from the currently live kinds and never drops a child.
    pub fn recount<I: Iterator<Item = TrackKind>>(&mut self, live: I) {
        for (_, count) in self.children.iter_mut() {
            *count = 0;
        }
        for kind in live {
            self.observe(kind);
            if let Some((_, count)) = self.children.iter_mut().find(|(seen, _)| *seen == kind) {
                *count += 1;
            }
        }
    }

    /// Node view: union of the rooms' children with their counts added, which is what one
    /// per-node GaugeVec holding every room's increments exports.
    pub fn merge(&mut self, other: &Self) {
        for (kind, count) in &other.children {
            self.observe(*kind);
            if let Some(slot) = self.children.iter_mut().find(|(seen, _)| seen == kind) {
                slot.1 = slot.1.saturating_add(*count);
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.children.is_empty()
    }

    pub fn total(&self) -> u32 {
        self.children.iter().map(|(_, count)| count).sum()
    }

    /// `client_golang` sorts the metrics inside a family by label values, so the export order is
    /// the order of the `kind` strings (`AUDIO` < `DATA` < `VIDEO`).
    pub fn sorted(&self) -> Vec<(String, u32)> {
        let mut rows: Vec<(String, u32)> = self
            .children
            .iter()
            .map(|(kind, count)| (kind.prom_label(), *count))
            .collect();
        rows.sort();
        rows
    }
}

/// `livekit_quality_rating` and `livekit_quality_score` (`prometheus/quality.go:29-45`): the two
/// node histograms that every connection-quality probe feeds. Go records them inside
/// `ParticipantImpl.GetConnectionQuality` (`participant.go:2058`), which the room's
/// `connectionQualityWorker` calls once per 5 s for each ACTIVE participant (`room.go:1800-1810`),
/// including one whose tracks have not been negotiated yet.
///
/// Bucket counts are cumulative in declaration order plus the `+Inf` slot, i.e. exactly the
/// exported `_bucket` lines.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct QualityStats {
    /// `le="0"`, `le="1"`, `le="2"`, `le="+Inf"`.
    pub rating_buckets: [u64; 4],
    pub rating_sum: f64,
    pub rating_count: u64,
    /// `le="1"` … `le="4.5"`, then `le="+Inf"`.
    pub score_buckets: [u64; 11],
    pub score_sum: f64,
    pub score_count: u64,
}

impl QualityStats {
    /// `Buckets: []float64{0, 1, 2}`.
    pub const RATING_BOUNDS: [f64; 3] = [0.0, 1.0, 2.0];
    /// `Buckets: []float64{1.0, 2.0, 2.5, 3.0, 3.25, 3.5, 3.75, 4.0, 4.25, 4.5}`.
    pub const SCORE_BOUNDS: [f64; 10] = [1.0, 2.0, 2.5, 3.0, 3.25, 3.5, 3.75, 4.0, 4.25, 4.5];
    /// `connectionquality.MaxMOS` (`scorer.go:30`): the score a probe reports when it sees no
    /// track at all, because Go seeds the fold with it and only ever lowers it.
    pub const MAX_MOS: f32 = 4.5;

    /// One participant probe. The rating is the raw proto number: Go observes it before the
    /// LOST-to-POOR downgrade that only old protocol versions get (`participant.go:2060-2063`),
    /// and the score is the float32 MOS widened to float64, so `sum` accumulates exactly the same
    /// sequence of values (each add is exact for a 24-bit mantissa below 2^29).
    pub fn observe(&mut self, rating: ConnectionQuality, score: f32) {
        let rating = f64::from(rating.prom_number());
        for (index, bound) in Self::RATING_BOUNDS.iter().enumerate() {
            if rating <= *bound {
                self.rating_buckets[index] += 1;
            }
        }
        self.rating_buckets[Self::RATING_BOUNDS.len()] += 1;
        self.rating_sum += rating;
        self.rating_count += 1;
        let score = f64::from(score);
        for (index, bound) in Self::SCORE_BOUNDS.iter().enumerate() {
            if score <= *bound {
                self.score_buckets[index] += 1;
            }
        }
        self.score_buckets[Self::SCORE_BOUNDS.len()] += 1;
        self.score_sum += score;
        self.score_count += 1;
    }

    /// Node view: add the growth of a room's cumulative tally since the previous sample.
    /// Re-sampling an unchanged room books nothing, and a room whose tally is never seen again
    /// keeps the observations it already made.
    pub fn accumulate_delta(&mut self, current: &Self, previous: &mut Self) {
        for index in 0..self.rating_buckets.len() {
            self.rating_buckets[index] = self.rating_buckets[index].saturating_add(
                current.rating_buckets[index].saturating_sub(previous.rating_buckets[index]),
            );
        }
        for index in 0..self.score_buckets.len() {
            self.score_buckets[index] = self.score_buckets[index].saturating_add(
                current.score_buckets[index].saturating_sub(previous.score_buckets[index]),
            );
        }
        self.rating_sum += (current.rating_sum - previous.rating_sum).max(0.0);
        self.rating_count = self
            .rating_count
            .saturating_add(current.rating_count.saturating_sub(previous.rating_count));
        self.score_sum += (current.score_sum - previous.score_sum).max(0.0);
        self.score_count = self
            .score_count
            .saturating_add(current.score_count.saturating_sub(previous.score_count));
        *previous = *current;
    }
}

/// `livekit_room_duration_seconds` (`prometheus/rooms.go:65-72`): one observation per closed room,
/// booked by the manager's close callback as `prometheus.RoomEnded(time.Unix(creationTime, 0))`
/// (`roommanager.go:733`). Process-lifetime, like Go's single registered histogram.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct RoomDurationStats {
    /// Cumulative counts for the ten entries of `BOUNDS_S`, then `le="+Inf"`.
    pub buckets: [u64; 11],
    pub sum_s: f64,
    pub count: u64,
}

impl RoomDurationStats {
    /// `[]float64{5, 10, 60, 5*60, 10*60, 30*60, 60*60, 2*60*60, 5*60*60, 10*60*60}`.
    pub const BOUNDS_S: [f64; 10] = [
        5.0, 10.0, 60.0, 300.0, 600.0, 1800.0, 3600.0, 7200.0, 18000.0, 36000.0,
    ];

    /// `float64(time.Since(startedAt)) / float64(time.Second)` where `startedAt` is the room's
    /// creation time truncated to whole Unix seconds.
    pub fn observe(&mut self, seconds: f64) {
        for (index, bound) in Self::BOUNDS_S.iter().enumerate() {
            if seconds <= *bound {
                self.buckets[index] += 1;
            }
        }
        self.buckets[Self::BOUNDS_S.len()] += 1;
        self.sum_s += seconds;
        self.count += 1;
    }
}

/// Label order of `livekit_track_packet_trailer_feature_total`: the three names Go pre-creates at
/// Init (`rooms.go:110-113`, one `Set(0)` child per `PacketTrailerFeature_name` entry) plus the
/// `UNKNOWN` fallback (`rooms.go:254-259`), in the order `client_golang` sorts them by value.
pub const PACKET_TRAILER_FEATURE_LABELS: [&str; 4] = [
    "PTF_FRAME_ID",
    "PTF_USER_DATA",
    "PTF_USER_TIMESTAMP",
    "UNKNOWN",
];

/// Bits of a `packet_trailer_feature_mask` slot, i.e. which entry of
/// `PACKET_TRAILER_FEATURE_LABELS` a published video track lights up.
pub const PACKET_TRAILER_FRAME_ID: u8 = 1 << 0;
pub const PACKET_TRAILER_USER_DATA: u8 = 1 << 1;
pub const PACKET_TRAILER_USER_TIMESTAMP: u8 = 1 << 2;
pub const PACKET_TRAILER_UNKNOWN: u8 = 1 << 3;

/// The feature children of one track's `packet_trailer_features`, deduped by label the way
/// `packetTrailerFeatureLabels` dedupes (`rooms.go:252-266`): a repeated or unmapped value adds at
/// most one to each child, and an unmapped value -- including one the pinned schema has no name for
/// -- shares the single `UNKNOWN` label.
pub fn packet_trailer_feature_mask(features: &[i32]) -> u8 {
    let mut mask = 0;
    for feature in features.iter().copied() {
        mask |= match feature {
            1 => PACKET_TRAILER_FRAME_ID,
            2 => PACKET_TRAILER_USER_DATA,
            0 => PACKET_TRAILER_USER_TIMESTAMP,
            _ => PACKET_TRAILER_UNKNOWN,
        };
    }
    mask
}

/// `livekit_track_packet_trailer_total` and its `feature`-labelled sibling (`rooms.go:96-113`):
/// published video tracks that have at least one packet trailer feature, and the same count per
/// feature. Go moves them with `AddPacketTrailerTrack`/`SubPacketTrailerTrack` from the
/// publish/unpublish telemetry (`events.go:254`, `events.go:386`); both return early for a
/// non-video track or an empty label set (`rooms.go:236-245`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PacketTrailerTally {
    pub tracks: u32,
    /// One count per slot of `PACKET_TRAILER_FEATURE_LABELS`.
    pub features: [u32; 4],
}

impl PacketTrailerTally {
    /// Books one track whose mask came from `packet_trailer_feature_mask`.
    pub fn observe(&mut self, mask: u8) {
        if mask == 0 {
            return;
        }
        self.tracks += 1;
        for (index, slot) in self.features.iter_mut().enumerate() {
            if mask & (1 << index) != 0 {
                *slot += 1;
            }
        }
    }

    /// Node view: the live tracks of every room added together, which is what one per-node gauge
    /// holding each publish and unpublish exports.
    pub fn merge(&mut self, other: &Self) {
        self.tracks = self.tracks.saturating_add(other.tracks);
        for (slot, count) in self.features.iter_mut().zip(other.features) {
            *slot = slot.saturating_add(count);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
pub enum TrackSource {
    #[default]
    Unknown,
    Camera,
    Microphone,
    ScreenShare,
    ScreenShareAudio,
    /// Open protocol values outside the five currently modeled source names.
    /// Use from_i32: the opaque inner value cannot alias a known variant.
    Unrecognized(UnrecognizedTrackSource),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct UnrecognizedTrackSource(i32);

impl TrackSource {
    pub fn from_i32(value: i32) -> Self {
        match value {
            0 => Self::Unknown,
            1 => Self::Camera,
            2 => Self::Microphone,
            3 => Self::ScreenShare,
            4 => Self::ScreenShareAudio,
            other => Self::Unrecognized(UnrecognizedTrackSource(other)),
        }
    }
    pub fn as_i32(self) -> i32 {
        match self {
            Self::Unknown => 0,
            Self::Camera => 1,
            Self::Microphone => 2,
            Self::ScreenShare => 3,
            Self::ScreenShareAudio => 4,
            Self::Unrecognized(value) => value.0,
        }
    }
}
impl Ord for TrackSource {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.as_i32().cmp(&other.as_i32())
    }
}
impl PartialOrd for TrackSource {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Open protobuf quality. Comparisons use the original signed int32 value,
/// including values unknown to this server, as in fixed Go's enum consumers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum VideoQuality {
    Low,
    Medium,
    High,
    Off,
    Unrecognized(UnrecognizedVideoQuality),
}

/// Canonical unknown value: known numbers cannot alias this variant.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct UnrecognizedVideoQuality(i32);

impl Ord for VideoQuality {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.as_i32().cmp(&other.as_i32())
    }
}
impl PartialOrd for VideoQuality {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl VideoQuality {
    pub fn from_i32(value: i32) -> Self {
        match value {
            0 => Self::Low,
            1 => Self::Medium,
            2 => Self::High,
            3 => Self::Off,
            value => Self::Unrecognized(UnrecognizedVideoQuality(value)),
        }
    }
    pub fn as_i32(self) -> i32 {
        match self {
            Self::Low => 0,
            Self::Medium => 1,
            Self::High => 2,
            Self::Off => 3,
            Self::Unrecognized(value) => value.0,
        }
    }
    pub fn spatial_index(self) -> Option<usize> {
        match self {
            VideoQuality::Low => Some(0),
            VideoQuality::Medium => Some(1),
            VideoQuality::High => Some(2),
            VideoQuality::Off | VideoQuality::Unrecognized(_) => None,
        }
    }

    pub fn from_spatial_index(i: usize) -> VideoQuality {
        match i {
            0 => VideoQuality::Low,
            1 => VideoQuality::Medium,
            _ => VideoQuality::High,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum VideoLayerMode {
    #[default]
    Unused,
    OneSpatialLayerPerStream,
    MultipleSpatialLayersPerStream,
    OneSpatialLayerPerStreamIncompleteRtcpSr,
    Unrecognized(UnrecognizedVideoLayerMode),
}

/// A signed protobuf mode that does not name a known layer layout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnrecognizedVideoLayerMode(i32);

impl VideoLayerMode {
    pub const fn from_i32(value: i32) -> Self {
        match value {
            0 => Self::Unused,
            1 => Self::OneSpatialLayerPerStream,
            2 => Self::MultipleSpatialLayersPerStream,
            3 => Self::OneSpatialLayerPerStreamIncompleteRtcpSr,
            other => Self::Unrecognized(UnrecognizedVideoLayerMode(other)),
        }
    }

    pub const fn as_i32(self) -> i32 {
        match self {
            Self::Unused => 0,
            Self::OneSpatialLayerPerStream => 1,
            Self::MultipleSpatialLayersPerStream => 2,
            Self::OneSpatialLayerPerStreamIncompleteRtcpSr => 3,
            Self::Unrecognized(value) => value.0,
        }
    }
}

pub(crate) const RIDS_QHF: [&str; 3] = ["q", "h", "f"];
const RIDS_210: [&str; 3] = ["2", "1", "0"];

/// Rids from `a=simulcast` (in offer order, `~` already stripped) into the fixed
/// 3-slot rid space, normalised to the known q/h/f or 2/1/0 order
/// (`NormalizeVideoLayersRid`). Missing slots are "".
pub fn rid_space_from_sdp(sdp_rids: &[String]) -> [String; 3] {
    let mut out: [String; 3] = Default::default();
    for (i, r) in sdp_rids.iter().take(3).enumerate() {
        out[i] = r.trim_start_matches('~').to_string();
    }
    let known = |set: &[&str; 3]| {
        out.iter()
            .all(|r| r.is_empty() || set.contains(&r.as_str()))
    };
    for set in [&RIDS_QHF, &RIDS_210] {
        if known(set) && out.iter().any(|r| !r.is_empty()) {
            let present: Vec<&str> = set
                .iter()
                .copied()
                .filter(|k| out.iter().any(|r| r == k))
                .collect();
            // Go overwrites only the prefix, retaining the tail for gaps and duplicates.
            let mut normalised = out.clone();
            for (i, k) in present.iter().enumerate() {
                normalised[i] = (*k).to_string();
            }
            return normalised;
        }
    }
    out
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VideoLayer {
    pub quality: VideoQuality,
    pub width: u32,
    pub height: u32,
    pub bitrate: u32,
    pub ssrc: u32,
    pub spatial_layer: i32,
    pub rid: String,
    pub repair_ssrc: u32,
}

impl VideoLayer {
    /// A late RTX mapping may fill a missing repair SSRC, never rebind a layer.
    pub fn bind_repair(&mut self, primary: u32, repair: u32, rid: &str) -> bool {
        if primary == 0 || repair == 0 || rid.is_empty() || self.ssrc != primary
            || self.repair_ssrc != 0 || (!self.rid.is_empty() && self.rid != rid)
        {
            return false;
        }
        self.repair_ssrc = repair;
        true
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum EncryptionType {
    #[default]
    None,
    Gcm,
    Custom,
    Unrecognized(UnrecognizedEncryptionType),
}

/// Canonical opaque protocol value; known enum numbers cannot alias this case.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct UnrecognizedEncryptionType(i32);

impl EncryptionType {
    pub fn from_i32(value: i32) -> Self {
        match value {
            0 => Self::None,
            1 => Self::Gcm,
            2 => Self::Custom,
            value => Self::Unrecognized(UnrecognizedEncryptionType(value)),
        }
    }

    pub fn as_i32(self) -> i32 {
        match self {
            Self::None => 0,
            Self::Gcm => 1,
            Self::Custom => 2,
            Self::Unrecognized(value) => value.0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AudioFeature {
    Stereo,
    NoDtx,
    AutoGainControl,
    EchoCancellation,
    NoiseSuppression,
    EnhancedNoiseCancellation,
    PreconnectBuffer,
    Unrecognized(UnrecognizedAudioFeature),
}

/// Canonical opaque protocol value; known enum numbers cannot alias this case.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct UnrecognizedAudioFeature(i32);

impl AudioFeature {
    pub fn from_i32(value: i32) -> Self {
        match value {
            0 => Self::Stereo,
            1 => Self::NoDtx,
            2 => Self::AutoGainControl,
            3 => Self::EchoCancellation,
            4 => Self::NoiseSuppression,
            5 => Self::EnhancedNoiseCancellation,
            6 => Self::PreconnectBuffer,
            value => Self::Unrecognized(UnrecognizedAudioFeature(value)),
        }
    }

    pub fn as_i32(self) -> i32 {
        match self {
            Self::Stereo => 0,
            Self::NoDtx => 1,
            Self::AutoGainControl => 2,
            Self::EchoCancellation => 3,
            Self::NoiseSuppression => 4,
            Self::EnhancedNoiseCancellation => 5,
            Self::PreconnectBuffer => 6,
            Self::Unrecognized(value) => value.0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum BackupCodecPolicy {
    #[default]
    PreferRegression,
    Simulcast,
    Regression,
    Unrecognized(UnrecognizedBackupCodecPolicy),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnrecognizedBackupCodecPolicy(i32);

impl BackupCodecPolicy {
    pub fn from_i32(value: i32) -> Self {
        match value {
            0 => Self::PreferRegression,
            1 => Self::Simulcast,
            2 => Self::Regression,
            value => Self::Unrecognized(UnrecognizedBackupCodecPolicy(value)),
        }
    }

    pub fn as_i32(self) -> i32 {
        match self {
            Self::PreferRegression => 0,
            Self::Simulcast => 1,
            Self::Regression => 2,
            Self::Unrecognized(value) => value.0,
        }
    }
}

/// One codec of a published track (primary or backup simulcast codec).
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct TrackCodec {
    pub mime_type: String,
    pub mid: String,
    pub cid: String,
    pub sdp_cid: String,
    pub layers: Vec<VideoLayer>,
    pub layer_mode: VideoLayerMode,
}

/// Monotonic version as used by upstream `TimedVersion` (unix ns + ticks).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Default)]
pub struct TimedVersion {
    pub unix_micro: i64,
    pub ticks: i32,
}

impl TimedVersion {
    pub fn now() -> Self {
        Self {
            unix_micro: crate::util::unix_ns() / 1_000,
            ticks: 0,
        }
    }

    /// Advance so the result is strictly greater than `self`.
    pub fn advance(&mut self) {
        let now = crate::util::unix_ns() / 1_000;
        if now > self.unix_micro {
            self.unix_micro = now;
            self.ticks = 0;
        } else {
            self.ticks = self.ticks.saturating_add(1);
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct TrackInfo {
    pub sid: TrackSid,
    pub kind: TrackKind,
    pub name: String,
    pub muted: bool,
    pub width: u32,
    pub height: u32,
    pub simulcast: bool,
    pub source: TrackSource,
    pub layers: Vec<VideoLayer>,
    pub mime_type: String,
    pub mid: String,
    pub codecs: Vec<TrackCodec>,
    pub disable_red: bool,
    pub disable_dtx: bool,
    pub stereo: bool,
    pub encryption: EncryptionType,
    pub stream: String,
    pub version: TimedVersion,
    pub audio_features: Vec<AudioFeature>,
    /// Raw signed feature numbers; native packet-trailer consumption is separate.
    pub packet_trailer_features: Vec<i32>,
    pub backup_codec_policy: BackupCodecPolicy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum ParticipantState {
    #[default]
    Joining,
    Joined,
    Active,
    Disconnected,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum ParticipantKind {
    #[default]
    Standard,
    Ingress,
    Egress,
    Sip,
    Agent,
    Connector,
    Bridge,
}

/// Why a participant left. Mirrors upstream `DisconnectReason` semantics.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum DisconnectReason {
    #[default]
    Unknown,
    ClientInitiated,
    DuplicateIdentity,
    ServerShutdown,
    ParticipantRemoved,
    RoomDeleted,
    StateMismatch,
    JoinFailure,
    Migration,
    SignalClose,
    RoomClosed,
    UserUnavailable,
    UserRejected,
    SipTrunkFailure,
    ConnectionTimeout,
    MediaFailure,
    AgentError,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ParticipantInfo {
    pub sid: ParticipantSid,
    pub identity: Identity,
    pub name: String,
    pub state: ParticipantState,
    pub tracks: Vec<TrackInfo>,
    /// Published raw data tracks, independent of audio/video RTP tracks.
    pub data_tracks: Vec<DataTrackInfo>,
    pub metadata: String,
    pub attributes: BTreeMap<String, String>,
    pub joined_at_ms: i64,
    pub version: u32,
    /// Whether the participant snapshot carries the permission submessage.
    /// Reconnect replay rows have no grants, even when local defaults are permissive.
    pub permission_present: bool,
    pub permission: ParticipantPermission,
    pub region: String,
    pub is_publisher: bool,
    pub kind: ParticipantKind,
    /// Raw `ParticipantInfo.KindDetail` numbers from the joiner's token, served back
    /// unchanged on every row about this participant. Not a second `kind`: the two are
    /// different protocol enums, and the list keeps claim order and duplicates.
    pub kind_details: Vec<i32>,
    pub disconnect_reason: DisconnectReason,
    /// Protocol version the client announced; adapters gate behavior on it.
    pub client_protocol: i32,
    /// Raw `ClientInfo.Capability` enum values the client declared at connect,
    /// echoed back like upstream `ParticipantImpl.ToProtoWithVersion`.
    pub capabilities: Vec<i32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodecSpec {
    pub mime: String,
    pub fmtp_line: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RoomInfo {
    pub sid: RoomSid,
    pub name: RoomName,
    pub empty_timeout_s: u32,
    pub departure_timeout_s: u32,
    pub max_participants: u32,
    /// `Room.creation_time` (field 5) and `Room.creation_time_ms` (field 15) stay separate:
    /// the baseline's idle rule measures the seconds field (`room.go:798`) and a record
    /// persisted before field 15 existed carries seconds only, which nothing backfills.
    pub creation_time_s: i64,
    pub creation_time_ms: i64,
    pub metadata: String,
    pub num_participants: u32,
    pub num_publishers: u32,
    pub active_recording: bool,
    pub enabled_codecs: Vec<CodecSpec>,
    pub version: TimedVersion,
    /// `Room.turn_password`: `utils.RandomSecret()` fixed at room creation.
    pub turn_password: String,
}

impl RoomInfo {
    /// Copy only the room name and generation SID for consumers that need
    /// neither room metadata nor the TURN credential.
    pub fn identity_only(&self) -> Self {
        RoomInfo {
            sid: self.sid.clone(),
            name: self.name.clone(),
            empty_timeout_s: 0,
            departure_timeout_s: 0,
            max_participants: 0,
            creation_time_s: 0,
            creation_time_ms: 0,
            metadata: String::new(),
            num_participants: 0,
            num_publishers: 0,
            active_recording: false,
            enabled_codecs: Vec::new(),
            version: TimedVersion::default(),
            turn_password: String::new(),
        }
    }
}

/// Per-participant subscribe/publish speaker info for SpeakersChanged.
#[derive(Clone, Debug, PartialEq)]
pub struct SpeakerInfo {
    pub sid: ParticipantSid,
    pub level: f32,
    pub active: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionQuality {
    Poor,
    Good,
    Excellent,
    Lost,
}

impl ConnectionQuality {
    /// The `ConnectionQuality` proto number, which is what Go's rating histogram observes:
    /// POOR=0, GOOD=1, EXCELLENT=2, LOST=3 (`livekit_models.pb.go:505-508` of the pinned
    /// protocol). The declaration order above is not this order.
    pub fn prom_number(self) -> i32 {
        match self {
            Self::Poor => 0,
            Self::Good => 1,
            Self::Excellent => 2,
            Self::Lost => 3,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ConnectionQualityInfo {
    pub participant_sid: ParticipantSid,
    pub quality: ConnectionQuality,
    pub score: f32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamState {
    Active,
    Paused,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamStateInfo {
    pub participant_sid: ParticipantSid,
    pub track_sid: TrackSid,
    pub state: StreamState,
}

/// Subscriber demand for one quality of one codec, sent to the publisher (dynacast).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubscribedQuality {
    pub quality: VideoQuality,
    pub enabled: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubscribedCodec {
    pub codec: String,
    pub qualities: Vec<SubscribedQuality>,
}

/// Subscriber's codec enablement for one audio mime, sent to the publisher
/// (Go `livekit.SubscribedAudioCodec`, built per committed mime in
/// `enqueueSubscribedChange`, dynacastmanageraudio.go:183-189).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SubscribedAudioCodec {
    pub codec: String,
    pub enabled: bool,
}

/// Subscriber's requested FlexFEC protection (Go `livekit.FECProtection`). The enum numbers are
/// carried as sent: the SFU maps an unknown mode to disabled and an unknown level to unspecified
/// (`pkg/sfu/downtrack_fec.go:199-213`), so the mapping must happen after transport decoding.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FecProtection {
    pub mode: i32,
    pub level: i32,
}

/// Subscriber's requested settings for a subscribed track (adaptive stream / manual).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrackSettings {
    pub disabled: bool,
    pub quality: VideoQuality,
    pub width: u32,
    pub height: u32,
    pub fps: u32,
    pub priority: u32,
    /// `None` means the client omitted the field, which keeps the previous protection rather than
    /// disabling it (`pkg/rtc/subscribedtrack_fec.go:28-31`).
    pub fec: Option<FecProtection>,
}

impl Default for TrackSettings {
    fn default() -> Self {
        Self {
            disabled: false,
            quality: VideoQuality::High,
            width: 0,
            height: 0,
            fps: 0,
            priority: 0,
            fec: None,
        }
    }
}

/// Publisher-side permission for who may subscribe to its tracks.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct SubscriptionPermission {
    pub all_participants: bool,
    pub track_permissions: Vec<TrackPermission>,
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct TrackPermission {
    pub participant_sid: Option<ParticipantSid>,
    pub participant_identity: Option<Identity>,
    pub all_tracks: bool,
    pub track_sids: Vec<TrackSid>,
}

/// Encoding oneof retained without restricting unknown well-known enum values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DataTrackEncoding {
    Unset,
    WellKnown(i32),
    Custom(String),
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataTrackSchema {
    pub name: String,
    pub encoding: Option<DataTrackEncoding>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct DataTrackInfo {
    pub sid: TrackSid,
    pub pub_handle: u32,
    pub name: String,
    pub encryption: EncryptionType,
    pub frame_encoding: Option<DataTrackEncoding>,
    pub schema: Option<DataTrackSchema>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataTrackHandleInfo {
    pub publisher_identity: Identity,
    pub publisher_sid: ParticipantSid,
    pub track_sid: TrackSid,
}

impl TrackInfo {
    /// Apply actual receiver video dimensions (MediaTrackReceiver.UpdateVideoSize).
    /// This pure projection does not authorize a source or advance a track version;
    /// the room checks the publication and source before applying the observation.
    pub fn apply_observed_video_sizes(&mut self, mime: &str, sizes: &[(u32, u32)]) -> bool {
        if self.kind != TrackKind::Video || sizes.len() > 3 {
            return false;
        }
        let announced = self
            .codecs
            .iter()
            .find(|c| c.mime_type.eq_ignore_ascii_case(mime))
            .map(|c| &c.layers)
            .filter(|layers| !layers.is_empty())
            .unwrap_or(&self.layers);
        if announced.len() > sizes.len() {
            return false;
        }
        let (mut width, mut height) = (0, 0);
        for &(w, h) in sizes {
            if w > width {
                width = w;
                height = h;
            }
        }
        let mut changed = self.width != width || self.height != height;
        self.width = width;
        self.height = height;
        for codec in self
            .codecs
            .iter_mut()
            .filter(|c| c.mime_type.eq_ignore_ascii_case(mime))
        {
            for (layer, &(w, h)) in codec.layers.iter_mut().zip(sizes) {
                if (w != 0 || h != 0) && (layer.width != w || layer.height != h) {
                    layer.width = w;
                    layer.height = h;
                    changed = true;
                }
            }
        }
        if changed
            && let Some(primary) = self.codecs.first()
            && primary.mime_type.eq_ignore_ascii_case(mime)
        {
            self.layers.clone_from(&primary.layers);
        }
        changed
    }
}

/// Identifying known fields, kept separate from request-owned protobuf provenance.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DataBlobKeyValue {
    Unset,
    Generic(String),
    Schema(DataTrackSchema),
}
/// Text-equivalent identity is independent of exact encoded representation.
/// The adapter normalizes unknown values according to pinned Go prototext;
/// normal/core callers have no extension identity or wire provenance.
#[derive(Clone, Debug)]
pub struct DataBlobKey {
    pub value: DataBlobKeyValue,
    pub identity_extensions: Vec<Vec<u8>>,
    pub wire: Option<Vec<u8>>,
}
impl PartialEq for DataBlobKey {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value && self.identity_extensions == other.identity_extensions
    }
}
impl Eq for DataBlobKey {}
impl DataBlobKey {
    pub fn known(value: DataBlobKeyValue) -> Self {
        Self {
            value,
            identity_extensions: Vec::new(),
            wire: None,
        }
    }
    pub fn unset() -> Self {
        Self::known(DataBlobKeyValue::Unset)
    }
    pub fn generic(value: String) -> Self {
        Self::known(DataBlobKeyValue::Generic(value))
    }
    pub fn schema(value: DataTrackSchema) -> Self {
        Self::known(DataBlobKeyValue::Schema(value))
    }
    /// Identifying UTF-8 content, not serialized protobuf/text length.
    pub fn identifying_len(&self) -> usize {
        match &self.value {
            DataBlobKeyValue::Unset => 0,
            DataBlobKeyValue::Generic(value) => value.len(),
            DataBlobKeyValue::Schema(schema) => {
                schema.name.len()
                    + match &schema.encoding {
                        Some(DataTrackEncoding::Custom(value)) => value.len(),
                        _ => 0,
                    }
            }
        }
    }
}
#[derive(Clone, Debug)]
pub struct DataBlob {
    pub key: Option<DataBlobKey>,
    pub contents: Vec<u8>,
    /// Entire request-owned source blob, including unknown fields at every level.
    pub wire: Option<Vec<u8>>,
}
impl PartialEq for DataBlob {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.contents == other.contents
    }
}
impl Eq for DataBlob {}

#[cfg(test)]
mod open_video_quality_tests {
    use super::VideoQuality;
    #[test]
    fn signed_protocol_identity_order_and_known_indices_are_independent() {
        for raw in [i32::MIN, -1, 0, 1, 2, 3, 4, 77, i32::MAX] {
            let q = VideoQuality::from_i32(raw);
            assert_eq!(q.as_i32(), raw);
            assert_eq!(
                q.spatial_index(),
                (0..=2).contains(&raw).then_some(raw as usize)
            );
        }
        let mut values = [77, 3, 0, -1, 2].map(VideoQuality::from_i32);
        values.sort();
        assert_eq!(values.map(VideoQuality::as_i32), [-1, 0, 2, 3, 77]);
        assert_eq!(VideoQuality::from_i32(0), VideoQuality::Low);
        assert_eq!(VideoQuality::from_i32(3), VideoQuality::Off);
    }
}

#[cfg(test)]
mod track_kind_tally_tests {
    use super::{TrackKind, TrackKindTally};

    fn kinds(raw: &[i32]) -> Vec<TrackKind> {
        raw.iter().copied().map(TrackKind::from_i32).collect()
    }

    #[test]
    fn labels_are_the_go_enum_names_and_the_decimal_fallback() {
        // protoc-gen-go's String() returns the decimal for a value outside the enum, which is the
        // only way a `kind` label can be anything but AUDIO/VIDEO/DATA.
        assert_eq!(TrackKind::Audio.prom_label(), "AUDIO");
        assert_eq!(TrackKind::Video.prom_label(), "VIDEO");
        assert_eq!(TrackKind::Data.prom_label(), "DATA");
        assert_eq!(TrackKind::from_i32(7).prom_label(), "7");
        assert_eq!(TrackKind::from_i32(-1).prom_label(), "-1");
    }

    #[test]
    fn a_fresh_tally_has_no_child_so_the_family_stays_absent() {
        let tally = TrackKindTally::default();
        assert!(tally.is_empty());
        assert_eq!(tally.total(), 0);
        assert!(tally.sorted().is_empty());
    }

    #[test]
    fn recount_moves_counts_without_dropping_a_child_and_sorts_by_label() {
        let mut tally = TrackKindTally::default();
        tally.recount(kinds(&[1, 1, 0]).into_iter());
        assert_eq!(
            tally.sorted(),
            vec![("AUDIO".to_owned(), 1), ("VIDEO".to_owned(), 2)]
        );
        // The video tracks are gone: the children remain, one of them at zero.
        tally.recount(std::iter::empty());
        assert_eq!(
            tally.sorted(),
            vec![("AUDIO".to_owned(), 0), ("VIDEO".to_owned(), 0)]
        );
        assert_eq!(tally.total(), 0);
    }

    #[test]
    fn observing_the_same_kind_twice_creates_one_child() {
        let mut tally = TrackKindTally::default();
        tally.observe(TrackKind::Audio);
        tally.observe(TrackKind::Audio);
        assert_eq!(tally.sorted(), vec![("AUDIO".to_owned(), 0)]);
    }

    #[test]
    fn an_open_kind_keeps_its_own_child_and_sorts_before_the_letters() {
        let mut tally = TrackKindTally::default();
        tally.recount(kinds(&[7, 0]).into_iter());
        assert_eq!(
            tally.sorted(),
            vec![("7".to_owned(), 1), ("AUDIO".to_owned(), 1)],
            "client_golang sorts label values byte-wise, so a decimal precedes an enum name"
        );
    }

    #[test]
    fn merge_unions_the_children_of_two_rooms_and_adds_their_counts() {
        let mut node = TrackKindTally::default();
        let mut a = TrackKindTally::default();
        a.recount(kinds(&[0, 1]).into_iter());
        let mut b = TrackKindTally::default();
        b.recount(kinds(&[1]).into_iter());
        b.observe(TrackKind::Data);
        node.merge(&a);
        node.merge(&b);
        assert_eq!(
            node.sorted(),
            vec![
                ("AUDIO".to_owned(), 1),
                ("DATA".to_owned(), 0),
                ("VIDEO".to_owned(), 2)
            ]
        );
        assert_eq!(node.total(), a.total() + b.total());
    }
}

#[cfg(test)]
mod f8_metric_shape_tests {
    use super::{
        ConnectionQuality, PACKET_TRAILER_FRAME_ID, PACKET_TRAILER_UNKNOWN,
        PACKET_TRAILER_USER_DATA, PACKET_TRAILER_USER_TIMESTAMP, PacketTrailerTally, QualityStats,
        RoomDurationStats, packet_trailer_feature_mask,
    };

    fn cumulative(bounds: &[f64], values: &[f64]) -> Vec<u64> {
        let mut out: Vec<u64> = bounds
            .iter()
            .map(|b| values.iter().filter(|v| *v <= b).count() as u64)
            .collect();
        out.push(values.len() as u64);
        out
    }

    /// client_golang writes each `le` as the number of observations *less than or equal to* it, so
    /// a bucket count is derived from the whole sequence rather than from the value that landed in
    /// it. That is the invariant these histograms must keep, and the +Inf slot must equal `_count`.
    #[test]
    fn quality_buckets_are_cumulative_and_the_top_slot_equals_the_count() {
        let probes = [
            (ConnectionQuality::Poor, 1.0f32),
            (ConnectionQuality::Good, 3.25),
            (ConnectionQuality::Excellent, QualityStats::MAX_MOS),
            (ConnectionQuality::Lost, 2.4),
        ];
        let mut stats = QualityStats::default();
        for (rating, score) in probes {
            stats.observe(rating, score);
        }
        assert_eq!(probes.len(), stats.rating_count as usize);
        assert_eq!(stats.rating_count, stats.score_count);
        assert_eq!(
            stats.rating_buckets.to_vec(),
            cumulative(
                &QualityStats::RATING_BOUNDS,
                &probes
                    .iter()
                    .map(|(r, _)| f64::from(r.prom_number()))
                    .collect::<Vec<_>>(),
            ),
            "POOR is inside every finite bound, LOST is inside none of them"
        );
        assert_eq!(
            stats.score_buckets.to_vec(),
            cumulative(
                &QualityStats::SCORE_BOUNDS,
                &probes
                    .iter()
                    .map(|(_, s)| f64::from(*s))
                    .collect::<Vec<_>>(),
            ),
        );
        assert_eq!(stats.rating_buckets.last(), Some(&stats.rating_count));
        assert_eq!(stats.score_buckets.last(), Some(&stats.score_count));
        // The sums are the raw values: POOR=0, GOOD=1, EXCELLENT=2, LOST=3, so the rating sum
        // alone cannot tell a LOST observation from a POOR one -- the buckets carry that.
        // Every score enters as the float32 the probe reported, widened exactly as Go's
        // `RecordQuality` widens it (`quality.go:48-51`), in arrival order.
        assert_eq!(
            (stats.rating_sum, stats.score_sum),
            (
                0.0 + 1.0 + 2.0 + 3.0,
                f64::from(1.0f32) + f64::from(3.25f32) + f64::from(4.5f32) + f64::from(2.4f32)
            )
        );
        let mut poor_only = QualityStats::default();
        poor_only.observe(ConnectionQuality::Poor, 1.0);
        let mut lost_only = QualityStats::default();
        lost_only.observe(ConnectionQuality::Lost, 1.0);
        assert_eq!(
            (poor_only.rating_buckets, lost_only.rating_buckets),
            ([1, 1, 1, 1], [0, 0, 0, 1]),
            "the downgraded POOR and the recorded LOST are distinguishable in the histogram"
        );
        assert_eq!((poor_only.rating_sum, lost_only.rating_sum), (0.0, 3.0));
    }

    /// The node view folds a room's cumulative tally by delta, so the same three rules hold as for
    /// every other process-lifetime counter: growth only, no double count, no retreat.
    #[test]
    fn quality_delta_folds_only_the_growth_of_a_room() {
        let mut process = QualityStats::default();
        let mut previous = QualityStats::default();
        let mut room = QualityStats::default();
        room.observe(ConnectionQuality::Excellent, QualityStats::MAX_MOS);
        process.accumulate_delta(&room, &mut previous);
        assert_eq!(process, room, "the first sample books the whole room tally");
        process.accumulate_delta(&room, &mut previous);
        assert_eq!(
            process, room,
            "re-reporting an unchanged tally adds nothing"
        );
        room.observe(ConnectionQuality::Lost, 2.0);
        process.accumulate_delta(&room, &mut previous);
        assert_eq!((process.rating_count, process.score_count), (2, 2));
        assert_eq!(process.rating_sum, 2.0 + 3.0);
        assert_eq!(process.score_sum, QualityStats::MAX_MOS as f64 + 2.0);
        assert_eq!(process.rating_buckets, [0, 0, 1, 2]);
        // The room's tally is replaced (a retired generation reported by a fresh actor): the
        // exported node counters cannot retreat.
        process.accumulate_delta(&QualityStats::default(), &mut previous);
        assert_eq!((process.rating_count, process.rating_sum), (2, 5.0));
        assert_eq!(process.rating_buckets, [0, 0, 1, 2]);
    }

    #[test]
    fn a_closed_room_lands_in_the_bound_that_includes_its_lifetime() {
        let mut stats = RoomDurationStats::default();
        for seconds in [4.999_999, 5.0, 60.0, 3600.0, 36000.0, 36000.1] {
            stats.observe(seconds);
        }
        assert_eq!(stats.count, 6);
        assert_eq!(
            stats.buckets[0], 2,
            "le=5 is inclusive, so a room that lived exactly 5s counts in it"
        );
        assert_eq!(
            stats.buckets[1], 2,
            "60s leaves le=10 but stays inside le=60"
        );
        assert_eq!(stats.buckets[9], 5, "everything up to and including 10h");
        assert_eq!(
            stats.buckets[10], 6,
            "the +Inf slot counts the overshoot too"
        );
        assert_eq!(
            stats.sum_s,
            4.999_999 + 5.0 + 60.0 + 3600.0 + 36000.0 + 36000.1
        );
    }

    #[test]
    fn trailer_features_dedupe_by_label_and_unmapped_values_share_unknown() {
        // `PacketTrailerFeature_name` of the pinned schema: 0 USER_TIMESTAMP, 1 FRAME_ID, 2 USER_DATA.
        assert_eq!(
            packet_trailer_feature_mask(&[1, 1, 2]),
            PACKET_TRAILER_FRAME_ID | PACKET_TRAILER_USER_DATA,
            "a repeated feature lights its child once"
        );
        assert_eq!(packet_trailer_feature_mask(&[]), 0);
        assert_eq!(
            packet_trailer_feature_mask(&[0, 1]),
            PACKET_TRAILER_USER_TIMESTAMP | PACKET_TRAILER_FRAME_ID
        );
        assert_eq!(
            packet_trailer_feature_mask(&[7, -1, 7]),
            PACKET_TRAILER_UNKNOWN,
            "values with no name in the enum collapse onto one UNKNOWN child"
        );
        assert_eq!(
            packet_trailer_feature_mask(&[1, 9]),
            PACKET_TRAILER_FRAME_ID | PACKET_TRAILER_UNKNOWN
        );
    }

    #[test]
    fn trailer_tally_counts_tracks_once_and_merges_across_rooms() {
        let mut node = PacketTrailerTally::default();
        let mut room = PacketTrailerTally::default();
        // Go returns before touching either gauge when the label set is empty (`rooms.go:240-245`).
        room.observe(packet_trailer_feature_mask(&[]));
        assert_eq!(room, PacketTrailerTally::default());
        room.observe(packet_trailer_feature_mask(&[1, 1]));
        room.observe(packet_trailer_feature_mask(&[1, 9]));
        node.merge(&room);
        assert_eq!(
            (node.tracks, node.features),
            (2, [2, 0, 0, 1]),
            "children follow PACKET_TRAILER_FEATURE_LABELS: FRAME_ID, USER_DATA, USER_TIMESTAMP, UNKNOWN"
        );
        let mut other = PacketTrailerTally::default();
        other.observe(packet_trailer_feature_mask(&[0]));
        node.merge(&other);
        assert_eq!((node.tracks, node.features), (3, [2, 0, 1, 1]));
    }
}
