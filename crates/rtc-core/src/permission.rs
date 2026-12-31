//! Permissions and token grants in engine terms. The adapter parses JWTs and fills
//! [`Grants`]; the engine only enforces them.

use std::collections::BTreeMap;

use crate::model::{ParticipantKind, TrackSource};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParticipantPermission {
    pub can_subscribe: bool,
    pub can_publish: bool,
    pub can_publish_data: bool,
    /// Empty means every source is allowed.
    pub can_publish_sources: Vec<TrackSource>,
    pub hidden: bool,
    pub recorder: bool,
    pub can_update_metadata: bool,
    pub agent: bool,
    pub can_subscribe_metrics: bool,
    pub can_manage_agent_session: bool,
    /// Sorted and deduplicated, with `SC_NONE` and unrecognized numbers already dropped:
    /// the projection of the grant claim by `normalizeSensitivityClasses`.
    pub can_receive_sensitive_data: Vec<SensitivityClass>,
}

impl Default for ParticipantPermission {
    fn default() -> Self {
        Self {
            can_subscribe: true,
            can_publish: true,
            can_publish_data: true,
            can_publish_sources: Vec::new(),
            hidden: false,
            recorder: false,
            can_update_metadata: false,
            agent: false,
            can_subscribe_metrics: false,
            can_manage_agent_session: false,
            can_receive_sensitive_data: Vec::new(),
        }
    }
}

impl ParticipantPermission {
    pub fn can_publish_source(&self, source: TrackSource) -> bool {
        if !self.can_publish {
            return false;
        }
        self.can_publish_sources.is_empty() || self.can_publish_sources.contains(&source)
    }

    /// The `canReceiveSensitiveData` claim that
    /// `VideoGrant.SetCanReceiveSensitiveData` writes for this permission.
    pub fn sensitive_data_claim(&self) -> Vec<String> {
        normalize_sensitivity_classes(self.can_receive_sensitive_data.iter().copied())
            .into_iter()
            .map(|c| c.canonical_name().to_owned())
            .collect()
    }
}

/// `livekit.SensitivityClass` (`livekit_models.proto:103`). Delivery is decided outside
/// this server, so the engine only carries and echoes the classes. An unrecognized
/// number is not a class: upstream drops it, so this enum stays closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum SensitivityClass {
    #[default]
    None,
    CallInput,
}

impl SensitivityClass {
    /// `SC_NONE` and any value missing from `SensitivityClass_name` yield `None`,
    /// which is what upstream normalization removes.
    pub fn from_i32(value: i32) -> Option<Self> {
        match value {
            1 => Some(Self::CallInput),
            _ => None,
        }
    }

    pub fn as_i32(self) -> i32 {
        match self {
            Self::None => 0,
            Self::CallInput => 1,
        }
    }

    /// Go `sensitivityClassToString`: the proto name lowercased without its `SC_` prefix.
    pub fn canonical_name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::CallInput => "call_input",
        }
    }
}

/// Video grant of an access token. `Option<bool>` distinguishes "unset" from an
/// explicit `false`; upstream defaults unset publish/subscribe/data to `true`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VideoGrant {
    pub room_create: bool,
    pub room_list: bool,
    pub room_record: bool,
    pub room_admin: bool,
    pub room_join: bool,
    pub room: String,
    pub destination_room: String,
    pub can_publish: Option<bool>,
    pub can_subscribe: Option<bool>,
    pub can_publish_data: Option<bool>,
    /// Original JWT source strings. Public enum permission and exact publication
    /// admission deliberately have different projections of these bytes.
    pub can_publish_sources: Vec<String>,
    /// Original JWT sensitivity-class strings (`canReceiveSensitiveData`), e.g.
    /// `["call_input"]`. Only the normalized projection reaches `ParticipantPermission`.
    pub can_receive_sensitive_data: Vec<String>,
    pub can_update_own_metadata: Option<bool>,
    pub ingress_admin: bool,
    pub hidden: bool,
    pub recorder: bool,
    pub agent: bool,
    pub can_subscribe_metrics: Option<bool>,
    pub can_manage_agent_session: Option<bool>,
}

impl VideoGrant {
    /// Apply mutable participant permissions. Agent identity comes from
    /// the signed join grant and survives both admin edits and token refresh.
    pub fn update_from_permission(&mut self, p: &ParticipantPermission) {
        self.can_publish = Some(p.can_publish);
        self.can_subscribe = Some(p.can_subscribe);
        self.can_publish_data = Some(p.can_publish_data);
        self.can_publish_sources = p
            .can_publish_sources
            .iter()
            .map(|s| canonical_source(*s).into_owned())
            .collect();
        self.can_update_own_metadata = Some(p.can_update_metadata);
        self.hidden = p.hidden;
        self.recorder = p.recorder;
        self.can_subscribe_metrics = Some(p.can_subscribe_metrics);
        self.can_manage_agent_session = Some(p.can_manage_agent_session);
        self.can_receive_sensitive_data = p.sensitive_data_claim();
    }

    /// Go VideoGrant.GetCanPublishSource: exact raw string vs canonical name.
    /// This is not the case-folded public ParticipantPermission projection.
    pub fn can_publish_source(&self, source: TrackSource) -> bool {
        self.can_publish.unwrap_or(true)
            && (self.can_publish_sources.is_empty()
                || self
                    .can_publish_sources
                    .iter()
                    .any(|s| s.as_str() == canonical_source(source).as_ref()))
    }

    /// Permission a joining participant receives from this grant.
    pub fn to_permission(&self) -> ParticipantPermission {
        let can_publish = self.can_publish.unwrap_or(true);
        ParticipantPermission {
            can_subscribe: self.can_subscribe.unwrap_or(true),
            can_publish,
            // Upstream: unset canPublishData follows GetCanPublish().
            can_publish_data: self.can_publish_data.unwrap_or(can_publish),
            can_publish_sources: self
                .can_publish_sources
                .iter()
                .map(|s| source_permission(s))
                .collect(),
            hidden: self.hidden,
            recorder: self.recorder,
            can_update_metadata: self.can_update_own_metadata.unwrap_or(false),
            agent: self.agent,
            can_subscribe_metrics: self.can_subscribe_metrics.unwrap_or(false),
            can_manage_agent_session: self.can_manage_agent_session.unwrap_or(false),
            can_receive_sensitive_data: normalize_sensitivity_classes(
                self.can_receive_sensitive_data
                    .iter()
                    .map(|s| sensitivity_class_permission(s)),
            ),
        }
    }
}

/// Verified token contents.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Grants {
    pub api_key: String,
    pub identity: String,
    pub name: String,
    pub metadata: String,
    pub attributes: BTreeMap<String, String>,
    pub video: VideoGrant,
    pub kind: ParticipantKind,
    /// Raw `ParticipantInfo.KindDetail` numbers resolved from the token's `kindDetails`
    /// claim. Echoed on every served `ParticipantInfo`, like upstream
    /// `participant.go:974` reading `grants.GetKindDetails()`.
    pub kind_details: Vec<i32>,
    pub sha256: String,
    pub room_preset: String,
    /// Opaque room configuration carried by the token (adapter-specific encoding).
    pub room_config: Option<RoomConfig>,
    /// Token expiry, unix seconds.
    pub expires_at: i64,
}

/// Protocol-independent specification for dispatching an agent into a new room.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RoomAgentDispatchOptions {
    pub agent_name: String,
    pub metadata: String,
    pub restart_policy: i32,
    pub deployment: String,
    pub attributes: BTreeMap<String, String>,
    /// `AT_` agent thread the dispatched job's call reads and writes; empty keeps no thread.
    pub thread_id: String,
    /// `ThreadSessionChannel` number the thread session runs on.
    pub thread_session_channel: i32,
}

/// Room options a token may carry (`roomConfig`) or CreateRoom may set.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RoomConfig {
    /// Protocol search tags preserved across configuration and JWT projection.
    /// Fixed standalone named-preset allocation does not inherit these tags,
    /// and the standalone owner has no tag-search/index consumer.
    pub tags: BTreeMap<String, String>,
    /// Owner-local automatic recording, independent of the external protocol.
    pub automatic_recording: Option<crate::auto_egress::AutomaticRecording>,
    pub empty_timeout_s: Option<u32>,
    pub departure_timeout_s: Option<u32>,
    pub max_participants: Option<u32>,
    pub metadata: Option<String>,
    pub min_playout_delay: Option<u32>,
    pub max_playout_delay: Option<u32>,
    pub sync_streams: Option<bool>,
    /// None leaves preset defaults available; an empty list still creates the
    /// upstream unnamed default dispatch when a room owner starts.
    pub agent_dispatches: Option<Vec<RoomAgentDispatchOptions>>,
}

impl RoomConfig {
    /// Fixed allocator defaults only unset values. Whole Egress pointer presence
    /// suppresses every preset child, including an explicit empty configuration.
    pub fn inherit(&mut self, p: &Self) {
        self.empty_timeout_s = self.empty_timeout_s.or(p.empty_timeout_s);
        self.departure_timeout_s = self.departure_timeout_s.or(p.departure_timeout_s);
        self.max_participants = self.max_participants.or(p.max_participants);
        self.metadata = self.metadata.take().or_else(|| p.metadata.clone());
        self.min_playout_delay = self.min_playout_delay.or(p.min_playout_delay);
        self.max_playout_delay = self.max_playout_delay.or(p.max_playout_delay);
        self.sync_streams = self.sync_streams.or(p.sync_streams);
        self.agent_dispatches = self
            .agent_dispatches
            .take()
            .or_else(|| p.agent_dispatches.clone());
        self.automatic_recording = self
            .automatic_recording
            .take()
            .or_else(|| p.automatic_recording.clone());
    }
}

#[cfg(test)]
mod automatic_recording_inheritance_tests {
    use super::*;
    use crate::auto_egress::*;
    #[test]
    fn whole_egress_pointer_is_inherited_only_when_absent() {
        let preset = RoomConfig {
            automatic_recording: Some(AutomaticRecording {
                room: Some(Default::default()),
                participant: Some(Default::default()),
                tracks: Some(Default::default()),
                participant_config: Some(Default::default()),
                track_config: Some(Default::default()),
                ..Default::default()
            }),
            metadata: Some("preset".into()),
            ..Default::default()
        };
        let mut absent = RoomConfig::default();
        absent.inherit(&preset);
        assert_eq!(absent.automatic_recording, preset.automatic_recording);
        let mut empty = RoomConfig {
            automatic_recording: Some(Default::default()),
            ..Default::default()
        };
        empty.inherit(&preset);
        assert_eq!(
            empty.automatic_recording,
            Some(AutomaticRecording::default())
        );
        assert_eq!(empty.metadata, Some("preset".into()));
        let mut partial = RoomConfig {
            automatic_recording: Some(AutomaticRecording {
                tracks: Some(Default::default()),
                ..Default::default()
            }),
            ..Default::default()
        };
        partial.inherit(&preset);
        let value = partial.automatic_recording.unwrap();
        assert!(value.tracks.is_some());
        assert!(value.room.is_none());
        assert!(value.participant.is_none());
    }
}

#[cfg(test)]
mod room_tag_source_boundaries {
    use super::*;
    #[test]
    fn named_preset_inheritance_does_not_invent_upstream_tag_defaults() {
        let preset = RoomConfig {
            tags: BTreeMap::from([("preset".into(), "value".into())]),
            ..Default::default()
        };
        let mut request = RoomConfig::default();
        request.inherit(&preset);
        assert!(request.tags.is_empty());
        request.tags.insert("request".into(), "kept".into());
        request.inherit(&preset);
        assert_eq!(
            request.tags,
            BTreeMap::from([("request".into(), "kept".into())])
        );
    }
}

#[cfg(test)]
mod sensitivity_class_tests {
    use super::*;

    fn grant(claims: &[&str]) -> VideoGrant {
        VideoGrant {
            can_receive_sensitive_data: claims.iter().map(|s| (*s).to_owned()).collect(),
            ..Default::default()
        }
    }

    /// Upstream `TestCanReceiveSensitivityClassMatchesGetter` near-miss set: none of these
    /// is a class, so the whole list projects to empty. Dotless i is the reason this is
    /// `EqualFold` rather than the `ToUpper` rule `source_permission` uses.
    #[test]
    fn near_miss_claims_project_to_no_class() {
        for raw in [
            "bogus",
            "none",
            "99",
            "1",
            "",
            " call_input",
            "call_input ",
            "SC_CALL_INPUT",
            "call_ınput",
            "call_input_extra",
            "call",
            "call-input",
        ] {
            assert_eq!(
                grant(&[raw]).to_permission().can_receive_sensitive_data,
                Vec::<SensitivityClass>::new(),
                "{raw:?}"
            );
        }
    }

    #[test]
    fn fold_matching_sorts_and_deduplicates_like_normalize() {
        let p = grant(&[
            "call_input",
            "none",
            "CALL_INPUT",
            "bogus",
            "CaLl_InPuT",
            "call_input",
        ])
        .to_permission();
        assert_eq!(
            p.can_receive_sensitive_data,
            vec![SensitivityClass::CallInput]
        );
    }

    /// `SetCanReceiveSensitiveData` then `GetCanReceiveSensitiveData` must be a fixed point,
    /// which is what makes `MatchesPermission` compare equal on the second request.
    #[test]
    fn grant_claim_round_trip_is_stable() {
        let first = grant(&["CALL_INPUT", "call_input", "none"]).to_permission();
        let claim = first.sensitive_data_claim();
        assert_eq!(claim, vec!["call_input".to_owned()]);
        let again = grant(&["CALL_INPUT", "call_input", "none"]).to_permission();
        assert_eq!(first, again);
        assert_eq!(
            grant(&[claim[0].as_str()]).to_permission(),
            first,
            "canonical claim re-projects to the same permission"
        );
        assert_eq!(
            ParticipantPermission::default().sensitive_data_claim(),
            Vec::<String>::new(),
            "no classes means the omitempty claim stays absent"
        );
    }

    #[test]
    fn unknown_proto_numbers_are_not_classes() {
        for value in [0, 2, 99, -1, i32::MIN, i32::MAX] {
            assert_eq!(SensitivityClass::from_i32(value), None, "{value}");
        }
        assert_eq!(
            SensitivityClass::from_i32(1),
            Some(SensitivityClass::CallInput)
        );
        assert_eq!(SensitivityClass::CallInput.as_i32(), 1);
        assert_eq!(SensitivityClass::None.as_i32(), 0);
    }
}

/// Fixed sourceToString for the modeled neutral TrackSource enum.
pub fn canonical_source(source: TrackSource) -> std::borrow::Cow<'static, str> {
    use std::borrow::Cow;
    match source.as_i32() {
        0 => Cow::Borrowed("unknown"),
        1 => Cow::Borrowed("camera"),
        2 => Cow::Borrowed("microphone"),
        3 => Cow::Borrowed("screen_share"),
        4 => Cow::Borrowed("screen_share_audio"),
        value => Cow::Owned(value.to_string()),
    }
}

/// Fixed sourceToProto uses strings.ToUpper before the enum-name lookup.
/// The original Go CaseRanges ASCII preimage has exactly two non-ASCII
/// scalars: dotless i and long s. The source-bound generator verifies that
/// finite preimage; this helper is not a general Unicode uppercaser.
fn source_permission(raw: &str) -> TrackSource {
    let upper: String = raw
        .chars()
        .map(|c| match c {
            '\u{0131}' => 'I',
            '\u{017f}' => 'S',
            c => c.to_ascii_uppercase(),
        })
        .collect();
    match upper.as_str() {
        "CAMERA" => TrackSource::Camera,
        "MICROPHONE" => TrackSource::Microphone,
        "SCREEN_SHARE" => TrackSource::ScreenShare,
        "SCREEN_SHARE_AUDIO" => TrackSource::ScreenShareAudio,
        _ => TrackSource::Unknown,
    }
}

/// Go `sensitivityClassToProto` compares with `strings.EqualFold` against every proto
/// name after trimming `SC_`, and falls back to `SC_NONE`. The `SC_` prefix belongs to
/// the name only: a claim that carries it does not match. Unlike `source_permission`,
/// which goes through `strings.ToUpper`, this is `EqualFold`: Go's case cycle for `I` is
/// `{I, i}`, so dotless i is a near miss, and no rune of `NONE`/`CALL_INPUT` has a
/// non-ASCII cycle partner. ASCII case-insensitive equality is therefore exact.
fn sensitivity_class_permission(raw: &str) -> SensitivityClass {
    if raw.eq_ignore_ascii_case("call_input") {
        SensitivityClass::CallInput
    } else {
        SensitivityClass::None
    }
}

/// Go `normalizeSensitivityClasses`: drop `SC_NONE` and unknown values, sort by number,
/// deduplicate adjacent equal entries.
pub fn normalize_sensitivity_classes(
    classes: impl IntoIterator<Item = SensitivityClass>,
) -> Vec<SensitivityClass> {
    let mut out: Vec<SensitivityClass> = classes
        .into_iter()
        .filter(|c| *c != SensitivityClass::None)
        .collect();
    out.sort();
    out.dedup();
    out
}
