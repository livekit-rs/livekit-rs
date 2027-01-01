//! Join request parsing and validation for `/rtc` (query) and `/rtc/v1`
//! (`join_request`), signaling.md §1.2–§1.4.

use std::collections::{BTreeMap, HashMap};
use std::io::Read;
use std::sync::OnceLock;

use axum::http::{HeaderMap, StatusCode};
use base64::Engine as _;
use lk_protocol::livekit as pb;
#[cfg(test)]
use prost::Message as _;
use prost_reflect::MessageDescriptor;
use rtc_core::ids::*;
use rtc_core::permission::Grants;
use rtc_core::session::{AddTrack, ClientMeta, JoinParams, SimulcastCodecRequest};
use rtc_core::transport_fallback::IcePreference;

use crate::convert;
use crate::twirp::decode_budget;

/// `http.DefaultMaxHeaderBytes`: limit for the decoded/decompressed join request.
const JOIN_REQUEST_MAX: usize = 1 << 20;

/// HTTP failure before the WebSocket upgrade: status + plain-text body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpFailure {
    pub status: StatusCode,
    pub body: String,
}

impl HttpFailure {
    fn new(status: StatusCode, body: impl Into<String>) -> Self {
        Self {
            status,
            body: body.into(),
        }
    }
}

const NO_PERMISSION: &str = "no permissions to access the room";

/// Parsed join before the room and its owner have passed admission.
pub struct ParsedJoin {
    pub params: JoinParams,
    pub(super) wire: JoinWire,
    metadata_override: String,
    attribute_overrides: BTreeMap<String, String>,
}

/// Preserve protobuf fields that the local engine does not need but a remote owner does.
#[derive(Default)]
pub(crate) struct JoinWire {
    pub tracks: Vec<pb::AddTrackRequest>,
    pub offer: Option<pb::SessionDescription>,
    pub subscribe_data: Option<bool>,
}

impl ParsedJoin {
    /// Go denies an unauthorized override (`utils.go:408`/`:417`) and otherwise merges the request
    /// values into the claims (`:411`/`:427`) before `CheckConnectLimits` (:436) and before the room
    /// catalog (:441), which is the order `prepare` keeps.
    pub(super) fn finish(self) -> Result<JoinParams, HttpFailure> {
        let mut params = self.params;
        if (!self.metadata_override.is_empty() || !self.attribute_overrides.is_empty())
            && !params.grants.video.can_update_own_metadata.unwrap_or(false)
        {
            return Err(HttpFailure::new(StatusCode::UNAUTHORIZED, NO_PERMISSION));
        }
        if !self.metadata_override.is_empty() {
            params.metadata = self.metadata_override;
        }
        params.attributes.extend(
            self.attribute_overrides
                .into_iter()
                .filter(|(_, value)| !value.is_empty()),
        );
        Ok(params)
    }
}

fn bool_value(s: Option<&String>) -> bool {
    matches!(s.map(|s| s.as_str()), Some("1") | Some("true"))
}

// RTCService ignores strconv errors. On 64-bit Go both Atoi and ParseInt
// return a saturated value for overflow and zero for invalid syntax.
fn reconnect_number(value: Option<&String>) -> i64 {
    use std::num::IntErrorKind;
    let Some(value) = value else { return 0 };
    value.parse::<i64>().unwrap_or_else(|err| match err.kind() {
        IntErrorKind::PosOverflow => i64::MAX,
        IntErrorKind::NegOverflow => i64::MIN,
        _ => 0,
    })
}

fn opt_bool(s: Option<&String>) -> Option<bool> {
    s.filter(|v| !v.is_empty()).map(|v| bool_value(Some(v)))
}

/// Go `livekit.CandidateProtocol_value[strings.ToUpper(query.Get("candidate_protocol"))]`
/// (`rtcservice.go:261-263`): the enum renders as UDP/TCP/TLS, and a value outside that set — empty
/// or not — leaves `ParticipantInit` at the zero `UDP`, i.e. no preference.
fn candidate_protocol_by_name(value: &str) -> IcePreference {
    match value.to_uppercase().as_str() {
        "TCP" => IcePreference::Tcp,
        "TLS" => IcePreference::Tls,
        _ => IcePreference::Any,
    }
}

/// Go `livekit.CandidateProtocol_name[int32(cs.CandidateProtocol)] != ""` (`rtcservice.go:293-295`):
/// an out-of-range number is ignored rather than adopted, again reading as the zero UDP.
pub(crate) fn candidate_protocol_by_number(value: i32) -> IcePreference {
    match value {
        1 => IcePreference::Tcp,
        2 => IcePreference::Tls,
        _ => IcePreference::Any,
    }
}

/// Shared query portion of Go ParseClientInfo for RTC and WHIP.
pub(crate) fn client_from_query(query: &HashMap<String, String>) -> ClientMeta {
    let get = |name: &str| query.get(name).cloned().unwrap_or_default();
    let capabilities = query
        .get("capabilities")
        .map(|c| convert::capabilities_from_query(c))
        .unwrap_or_default();
    ClientMeta {
        sdk: convert::sdk_from_query(&get("sdk")),
        version: get("version"),
        protocol: get("protocol").parse().unwrap_or(0),
        client_protocol: get("client_protocol").parse().unwrap_or(0),
        os: get("os"),
        os_version: get("os_version"),
        browser: get("browser"),
        browser_version: get("browser_version"),
        device_model: get("device_model"),
        network: get("network"),
        packet_trailer: capabilities.contains(&(pb::client_info::Capability::CapPacketTrailer as i32)),
        capabilities,
        ..Default::default()
    }
}

/// Build join params. `v1` requires `join_request`; its presence on either path
/// switches to single peer connection. No limit is consulted here: the emptiness clauses of
/// `ValidateConnectRequest` (`utils.go:387`/`:402`) run before the override merge, and every size or
/// length clause belongs to `CheckConnectLimits`, which `signal::prepare` runs on the merged profile.
pub fn parse_join(
    grants: Option<Grants>,
    query: &HashMap<String, String>,
    headers: &HeaderMap,
    remote_addr: Option<std::net::SocketAddr>,
    v1: bool,
    strict: bool,
) -> Result<ParsedJoin, HttpFailure> {
    let Some(grants) = grants else {
        return Err(HttpFailure::new(StatusCode::UNAUTHORIZED, NO_PERMISSION));
    };

    let join_request = query.get("join_request").filter(|s| !s.is_empty());
    if v1 && join_request.is_none() {
        return Err(HttpFailure::new(
            StatusCode::BAD_REQUEST,
            "join_request is required",
        ));
    }

    let mut client;
    let auto_subscribe;
    let adaptive_stream;
    let disable_ice_lite;
    let candidate_protocol;
    let subscriber_allow_pause;
    let reconnect;
    let reconnect_reason;
    let last_pong_timestamp;
    let mut participant_sid = None;
    let mut metadata = String::new();
    let mut attributes: BTreeMap<String, String> = BTreeMap::new();
    let mut wire = JoinWire::default();
    let single_pc = join_request.is_some();

    if let Some(raw) = join_request {
        let jr = decode_join_request(raw)?;
        let ci = jr.client_info.clone().unwrap_or_default();
        client = convert::client_info_to_meta(&ci);
        // v1 defaults: auto_subscribe false unless connection_settings says so.
        let cs = jr.connection_settings.unwrap_or_default();
        auto_subscribe = cs.auto_subscribe;
        adaptive_stream = cs.adaptive_stream;
        subscriber_allow_pause = cs.subscriber_allow_pause;
        disable_ice_lite = cs.disable_ice_lite;
        candidate_protocol = candidate_protocol_by_number(cs.candidate_protocol);
        wire.subscribe_data = Some(cs.auto_subscribe_data_track.unwrap_or(false));
        metadata = jr.metadata.clone();
        attributes = jr
            .participant_attributes
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        wire.tracks = jr.add_track_requests;
        wire.offer = jr.publisher_offer;
        reconnect = jr.reconnect;
        reconnect_reason = jr.reconnect_reason;
        last_pong_timestamp = jr.last_pong_timestamp;
        if !jr.participant_sid.is_empty() {
            participant_sid = Some(ParticipantSid(jr.participant_sid.clone()));
        }
        // Upstream ignores JoinRequest.sync_state on this entry path.
    } else {
        auto_subscribe = opt_bool(query.get("auto_subscribe")).unwrap_or(true);
        wire.subscribe_data = opt_bool(query.get("auto_subscribe_data_track"));
        adaptive_stream = bool_value(query.get("adaptive_stream"));
        disable_ice_lite = bool_value(query.get("disable_ice_lite"));
        candidate_protocol = query
            .get("candidate_protocol")
            .map_or(IcePreference::Any, |value| {
                candidate_protocol_by_name(value)
            });
        subscriber_allow_pause = opt_bool(query.get("subscriber_allow_pause"));
        reconnect = bool_value(query.get("reconnect"));
        reconnect_reason = reconnect_number(query.get("reconnect_reason")) as i32;
        last_pong_timestamp = reconnect_number(query.get("last_pong_timestamp"));
        if reconnect {
            participant_sid = query
                .get("sid")
                .filter(|s| !s.is_empty())
                .map(|s| ParticipantSid(s.clone()));
        }
        client = client_from_query(query);
        if let Some(enc) = query.get("attributes").filter(|s| !s.is_empty()) {
            match decode_attributes(enc) {
                Some(a) => attributes = a,
                None if strict => {
                    return Err(HttpFailure::new(
                        StatusCode::BAD_REQUEST,
                        "cannot decode attributes",
                    ));
                }
                None => {}
            }
        }
    }
    augment_client_info(&mut client, headers, remote_addr);

    if !grants.video.room_join {
        return Err(HttpFailure::new(
            StatusCode::UNAUTHORIZED,
            "permissions denied",
        ));
    }
    // Only the emptiness clauses stay here: Go reaches them at `utils.go:387` and `:402`, ahead of the
    // override merge, while the *length* clauses are `CheckConnectLimits` C1/C2 (`utils.go:476-480`)
    // and are answered by `http_policy::connect_limits` after the merge.
    if grants.identity.is_empty() {
        return Err(HttpFailure::new(
            StatusCode::BAD_REQUEST,
            "identity cannot be empty",
        ));
    }
    let room_name = grants.video.room.clone();
    if room_name.is_empty() {
        return Err(HttpFailure::new(StatusCode::BAD_REQUEST, "no room name"));
    }

    // The legacy v0 `publish=<suffix>` identity rewrite is retired upstream: Go refuses it at
    // `utils.go:432` instead of applying it, so nothing here touches `identity` or `can_subscribe`.
    // `signal::prepare` answers the refusal between the claim merge and the connect gate.
    let name = grants.name.clone();
    let params = JoinParams {
        room: RoomKey::new(ProjectId::local(), room_name),
        identity: Identity(grants.identity.clone()),
        name,
        metadata: grants.metadata.clone(),
        attributes: grants.attributes.clone(),
        capabilities: crate::profile::capabilities(&client),
        client,
        auto_subscribe,
        auto_subscribe_data_track: wire.subscribe_data.unwrap_or(false),
        adaptive_stream,
        single_pc,
        disable_ice_lite,
        candidate_protocol,
        subscriber_allow_pause,
        reconnect,
        reconnect_reason,
        last_pong_timestamp,
        participant_sid,
        add_tracks: wire.tracks
            .iter()
            .enumerate()
            .map(|(i, r)| add_track_from_proto(r, i as u32 + 1))
            .collect(),
        publisher_offer: wire.offer.as_ref().map(|o| (o.sdp.clone(), o.id)),
        grants,
    };
    Ok(ParsedJoin {
        params,
        wire,
        metadata_override: metadata,
        attribute_overrides: attributes,
    })
}

/// no non-empty `join_request` (`rtcservice.go:161-167`) and refused when non-empty (`utils.go:432`).
/// `join_request` is already filtered non-empty by [`parse_join`], so `single_pc` *is* that condition —
/// an absent or empty `join_request` both reach the clause, a valid one suppresses it.
pub(super) fn publish_suffix_requested(single_pc: bool, query: &HashMap<String, String>) -> bool {
    !single_pc && query.get("publish").is_some_and(|value| !value.is_empty())
}

/// `livekit.JoinRequest`'s descriptor, for the structural walk Go applies on the join path.
fn join_request_descriptor() -> Option<&'static MessageDescriptor> {
    static DESC: OnceLock<Option<MessageDescriptor>> = OnceLock::new();
    DESC.get_or_init(|| {
        lk_protocol::json::descriptor_pool().get_message_by_name("livekit.JoinRequest")
    })
    .as_ref()
}

fn join_inner_over_budget(inner: &[u8]) -> bool {
    let Some(input) = join_request_descriptor() else {
        return false;
    };
    decode_budget::exceeded(input, false, inner, JOIN_REQUEST_MAX as u64)
}

// Go's base64.URLEncoding ignores CR/LF and unused tail bits, but requires padding.
fn decode_rtc_query(raw: &str) -> Result<Vec<u8>, base64::DecodeError> {
    use base64::engine::general_purpose::{GeneralPurpose, PAD};
    const URL: GeneralPurpose = GeneralPurpose::new(
        &base64::alphabet::URL_SAFE,
        PAD.with_decode_allow_trailing_bits(true),
    );
    if raw.contains(['\r', '\n']) {
        URL.decode(raw.replace(['\r', '\n'], ""))
    } else {
        URL.decode(raw)
    }
}

fn decode_join_request(raw: &str) -> Result<pb::JoinRequest, HttpFailure> {
    let bytes = decode_rtc_query(raw).map_err(|_| {
        HttpFailure::new(
            StatusCode::BAD_REQUEST,
            "cannot base64 decode wrapped join request",
        )
    })?;
    static WRAPPER: OnceLock<Option<MessageDescriptor>> = OnceLock::new();
    if let Some(desc) = WRAPPER.get_or_init(|| {
        lk_protocol::json::descriptor_pool().get_message_by_name("livekit.WrappedJoinRequest")
    }) && decode_budget::exceeded(desc, false, &bytes, JOIN_REQUEST_MAX as u64) {
        return Err(HttpFailure::new(StatusCode::BAD_REQUEST, "cannot unmarshal wrapped join request"));
    }
    let wrapped =
        lk_protocol::wire::decode::<pb::WrappedJoinRequest>(bytes.as_slice()).map_err(|_| {
            HttpFailure::new(
                StatusCode::BAD_REQUEST,
                "cannot unmarshal wrapped join request",
            )
        })?;
    // RTCService leaves the initialized JoinRequest untouched for unknown codecs.
    let Ok(compression) = pb::wrapped_join_request::Compression::try_from(wrapped.compression) else {
        return Ok(pb::JoinRequest::default());
    };
    let inner = if compression == pb::wrapped_join_request::Compression::Gzip {
        let mut out = Vec::new();
        let mut reader = flate2::read::MultiGzDecoder::new(wrapped.join_request.as_slice())
            .take(JOIN_REQUEST_MAX as u64 + 1);
        reader.read_to_end(&mut out).map_err(|_| {
            HttpFailure::new(
                StatusCode::BAD_REQUEST,
                "cannot read decompressed join request",
            )
        })?;
        if out.len() > JOIN_REQUEST_MAX {
            return Err(HttpFailure::new(
                StatusCode::BAD_REQUEST,
                "join request too large",
            ));
        }
        out
    } else {
        if wrapped.join_request.len() > JOIN_REQUEST_MAX {
            return Err(HttpFailure::new(
                StatusCode::BAD_REQUEST,
                "join request too large",
            ));
        }
        wrapped.join_request
    };
    if join_inner_over_budget(inner.as_slice()) {
        return Err(HttpFailure::new(
            StatusCode::BAD_REQUEST,
            "cannot unmarshal join request",
        ));
    }
    lk_protocol::wire::decode::<pb::JoinRequest>(inner.as_slice())
        .map_err(|_| HttpFailure::new(StatusCode::BAD_REQUEST, "cannot unmarshal join request"))
}

/// `attributes` query param: base64URL(JSON object of strings).
fn decode_attributes(enc: &str) -> Option<BTreeMap<String, String>> {
    let bytes = decode_rtc_query(enc).ok()?;
    // encoding/json accepts null maps and leaves null string entries at their zero value.
    let attrs: Option<BTreeMap<String, Option<String>>> = crate::auth::gojson::decode_text(&bytes)
        .ok()?;
    Some(
        attrs
            .unwrap_or_default()
            .into_iter()
            .map(|(key, value)| (key, value.unwrap_or_default()))
            .collect(),
    )
}

/// `AugmentClientInfo`: client address from proxy headers, browser/OS from UA.
pub(crate) fn augment_client_info(
    client: &mut ClientMeta,
    headers: &HeaderMap,
    remote: Option<std::net::SocketAddr>,
) {
    use rtc_core::session::SdkKind;
    // `utils.go:305-312`. A join may carry any SDK number: one below the bound is **kept** even when
    // this build does not name it, because every Go SDK predicate is an equality against a named
    // value; only a negative or out-of-range one collapses to `UNKNOWN`.
    if let SdkKind::Other(value) = client.sdk
        && !(0..crate::convert::MAX_CLIENT_SDK).contains(&value)
    {
        client.sdk = SdkKind::Unknown;
    }
    // GetClientIP falls through an empty proxy header or empty first XFF hop.
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .filter(|s| !s.is_empty())
    };
    client.address = header("CF-Connecting-IP")
        .or_else(|| {
            header("X-Forwarded-For")?
                .split(',')
                .next()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .or_else(|| header("X-Real-IP"))
        .map(str::to_owned)
        .or_else(|| remote.map(|r| r.ip().to_string()))
        .unwrap_or_default();

    let web = matches!(
        client.sdk,
        SdkKind::Js
            | SdkKind::UnityWeb
            | SdkKind::ReactNative
            | SdkKind::Flutter
            | SdkKind::Unity
            | SdkKind::Unknown
    );
    // The UA gate is by SDK, not by header presence: an absent header is the empty string and still
    // writes the `Other` fallback (`utils.go:321-339`, oracle `B|empty|JS => b=Other|os=Other`).
    if web && (client.browser.is_empty() || client.os.is_empty() || client.device_model.is_empty())
    {
        // Deliberately not the `header` closure above, which trims. Go hands `req.UserAgent()` — the
        // `Header.Get` map value verbatim (`net/http/request.go:428-430`) — straight to the parser, so
        // padding on either side of the header defeats a rule anchored with `^...$`
        // (oracle rows `I|ua171`, `J|anchor_lead`, `J|anchor_trail`, `J|anchor_tab`). Whitespace is
        // removed one layer lower, while the header line is parsed, and the two engines differ there:
        // Go trims leading `" \t"` only (`net/textproto/reader.go:579`), this engine's HTTP layer trims
        // both ends (`httparse-1.10.1/src/lib.rs:1228`). That asymmetry is outside this function's
        // contract and is disclosed in the unit notes rather than papered over here.
        // Go limits the raw header before matching. HeaderValue::to_str would
        // discard even valid browser tokens alongside non-ASCII device names.
        let bytes = headers
            .get("User-Agent")
            .map_or(&[][..], |value| value.as_bytes());
        let ua = String::from_utf8_lossy(&bytes[..bytes.len().min(1024)]);
        let (browser, browser_version, os, os_version, device) = super::uaparse::labels(&ua);
        if client.device_model.is_empty() {
            client.device_model = device;
        }
        if client.browser.is_empty() {
            client.browser = browser;
            client.browser_version = browser_version;
        }
        if client.os.is_empty() {
            client.os = os;
            client.os_version = os_version;
        }
    }
}

/// `AddTrackRequest` → engine `AddTrack`; `token` lets the session echo the
/// original request in a RequestResponse.
pub fn add_track_from_proto(r: &pb::AddTrackRequest, token: u32) -> AddTrack {
    AddTrack {
        token,
        cid: r.cid.clone(),
        name: r.name.clone(),
        kind: convert::track_kind_from_proto(r.r#type),
        width: r.width,
        height: r.height,
        muted: r.muted,
        disable_dtx: r.disable_dtx,
        source: convert::track_source_from_proto(r.source),
        layers: r
            .layers
            .iter()
            .map(convert::video_layer_from_proto)
            .collect(),
        simulcast_codecs: r
            .simulcast_codecs
            .iter()
            .map(|c| SimulcastCodecRequest {
                codec: c.codec.clone(),
                cid: c.cid.clone(),
                layers: c
                    .layers
                    .iter()
                    .map(convert::video_layer_from_proto)
                    .collect(),
                layer_mode: convert::layer_mode_from_proto(c.video_layer_mode),
            })
            .collect(),
        sid: (!r.sid.is_empty()).then(|| TrackSid(r.sid.clone())),
        stereo: r.stereo,
        disable_red: r.disable_red,
        encryption: convert::encryption_from_proto(r.encryption),
        packet_trailer_features: r.packet_trailer_features.clone(),
        stream: r.stream.clone(),
        backup_codec_policy: convert::backup_policy_from_proto(r.backup_codec_policy),
        audio_features: r
            .audio_features
            .iter()
            .map(|f| convert::audio_feature_from_proto(*f))
            .collect(),
        // Go bounds `proto.Size(req)`; prost measures the same encoding of the same message,
        // apart from any fields this build's schema does not know and therefore does not keep.
        description_size: prost::Message::encoded_len(r),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn join_request_round_trip_with_gzip() {
        use std::io::Write;
        let jr = pb::JoinRequest {
            metadata: String::new(),
            reconnect: true,
            ..Default::default()
        };
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(&jr.encode_to_vec()).unwrap();
        let wrapped = pb::WrappedJoinRequest {
            compression: pb::wrapped_join_request::Compression::Gzip as i32,
            join_request: gz.finish().unwrap(),
        };
        let raw = base64::engine::general_purpose::URL_SAFE.encode(wrapped.encode_to_vec());
        let decoded = decode_join_request(&raw).unwrap();
        assert!(decoded.reconnect);
    }

    #[test]
    fn bad_base64_is_400() {
        let err = decode_join_request("@@@").unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert_eq!(err.body, "cannot base64 decode wrapped join request");
    }
}

#[cfg(test)]
mod capability_parse_tests {
    use super::*;
    use rtc_core::permission::VideoGrant;
    use rtc_core::session::SdkKind;

    fn grants() -> Grants {
        Grants {
            identity: "profile-user".into(),
            video: VideoGrant {
                room_join: true,
                room: "profile-room".into(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[test]
    fn empty_subscription_flags_keep_room_defaults() {
        for (raw, subscribe, pause) in [
            ("", true, None),
            ("false", false, Some(false)),
            ("1", true, Some(true)),
        ] {
            let query = HashMap::from([
                ("auto_subscribe".into(), raw.into()),
                ("subscriber_allow_pause".into(), raw.into()),
                ("auto_subscribe_data_track".into(), raw.into()),
                ("reconnect_reason".into(), "4294967297".into()),
                ("last_pong_timestamp".into(), "9223372036854775808".into()),
            ]);
            let parsed = parse_join(Some(grants()), &query, &HeaderMap::new(), None, false, true).unwrap();
            assert_eq!(parsed.params.auto_subscribe, subscribe);
            assert_eq!(parsed.params.subscriber_allow_pause, pause);
            assert_eq!(parsed.wire.subscribe_data, pause);
            assert_eq!(parsed.params.reconnect_reason, 1);
            assert_eq!(parsed.params.last_pong_timestamp, i64::MAX);
        }
    }

    #[test]
    fn legacy_and_v1_project_after_actual_user_agent_augmentation() {
        for (ua, expected_browser, ice_lite, red) in [
            ("Mozilla/5.0 Firefox/156.0", "Firefox", false, false),
            (
                "Mozilla/5.0 Version/18.0 Safari/605.1",
                "Safari",
                true,
                false,
            ),
            (
                "Mozilla/5.0 Chrome/156.0 Safari/537.36",
                "Chrome",
                true,
                true,
            ),
        ] {
            let mut headers = HeaderMap::new();
            headers.insert("User-Agent", ua.parse().unwrap());
            let query = HashMap::from([
                ("protocol".into(), "16".into()),
                ("sdk".into(), "js".into()),
            ]);
            let legacy = parse_join(Some(grants()), &query, &headers, None, false, true).unwrap();
            let jr = pb::JoinRequest {
                client_info: Some(pb::ClientInfo {
                    sdk: pb::client_info::Sdk::Js as i32,
                    protocol: 16,
                    ..Default::default()
                }),
                ..Default::default()
            };
            let wrapped = pb::WrappedJoinRequest {
                compression: pb::wrapped_join_request::Compression::None as i32,
                join_request: jr.encode_to_vec(),
            };
            let query = HashMap::from([(
                "join_request".into(),
                base64::engine::general_purpose::URL_SAFE.encode(wrapped.encode_to_vec()),
            )]);
            let v1 = parse_join(Some(grants()), &query, &headers, None, true, true).unwrap();
            assert_eq!(legacy.params.client.browser, expected_browser);
            assert_eq!(v1.params.client.browser, expected_browser);
            assert_eq!(legacy.params.client.sdk, SdkKind::Js);
            assert_eq!(legacy.params.capabilities, v1.params.capabilities);
            assert_eq!(v1.params.capabilities.ice_lite, ice_lite);
            assert_eq!(v1.params.capabilities.audio_red, red);
            assert_eq!(
                v1.params.capabilities.sync_stream_id,
                expected_browser != "Firefox"
            );
        }
    }

    #[test]
    fn actual_join_parser_preserves_unknown_protocol_zero_and_rust_request_rules() {
        for (sdk, protocol, request_response) in [
            ("unknown", "0", true),
            ("rust", "9", false),
            ("rust", "10", true),
        ] {
            let query = HashMap::from([
                ("sdk".into(), sdk.into()),
                ("protocol".into(), protocol.into()),
            ]);
            let parsed =
                parse_join(Some(grants()), &query, &HeaderMap::new(), None, false, true).unwrap();
            assert_eq!(
                parsed.params.capabilities.request_response,
                request_response
            );
            assert_eq!(parsed.params.client.protocol.to_string(), protocol);
        }
    }
}

/// The join ingress is where v1.14.1 bounds a client-sent SDK number (`utils.go:305-312`) and where
/// the UA-parse scope gained UNITY_WEB (`utils.go:319-324`). Every cell is graded through a
/// capability, not just the representation, so an ablation of either clause has to turn red.
#[cfg(test)]
mod sdk_bound_ingress_tests {
    use super::*;
    use rtc_core::permission::VideoGrant;
    use rtc_core::session::SdkKind;

    fn grants() -> Grants {
        Grants {
            identity: "sdk-bound-user".into(),
            video: VideoGrant {
                room_join: true,
                room: "sdk-bound-room".into(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn join_with_sdk(raw: i32, user_agent: &str) -> JoinParams {
        let jr = pb::JoinRequest {
            client_info: Some(pb::ClientInfo {
                sdk: raw,
                protocol: 16,
                ..Default::default()
            }),
            ..Default::default()
        };
        let wrapped = pb::WrappedJoinRequest {
            compression: pb::wrapped_join_request::Compression::None as i32,
            join_request: jr.encode_to_vec(),
        };
        let query = HashMap::from([(
            "join_request".into(),
            base64::engine::general_purpose::URL_SAFE.encode(wrapped.encode_to_vec()),
        )]);
        let mut headers = HeaderMap::new();
        headers.insert("User-Agent", user_agent.parse().unwrap());
        parse_join(Some(grants()), &query, &headers, None, true, true)
            .unwrap()
            .params
    }

    const IPHONE_SAFARI: &str = "Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) \
        AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.0 Safari/605.1.15";

    #[test]
    fn a_kept_sdk_number_is_not_an_unknown_browser_client() {
        for raw in [16, 20, 46] {
            let params = join_with_sdk(raw, IPHONE_SAFARI);
            assert_eq!(params.client.sdk, SdkKind::Other(raw), "{raw}");
            assert_eq!(
                params.client.browser, "",
                "{raw}: outside the UA-parse scope"
            );
            assert_eq!(params.client.os, "", "{raw}: outside the UA-parse scope");
            // Go `clientinfo.go:77` and `:124-131` compare against named values, so a future SDK is
            // neither of the two values that suppress these capabilities.
            assert!(
                !params.capabilities.codec_switch_requires_renegotiation,
                "{raw}"
            );
            assert!(
                params.capabilities.audio_red,
                "{raw}: no browser was learned"
            );
            assert!(params.capabilities.ice_lite, "{raw}: not Firefox");
        }
    }

    #[test]
    fn only_a_negative_or_out_of_range_sdk_collapses_to_unknown() {
        for raw in [47, 100_000, -1, i32::MIN] {
            let params = join_with_sdk(raw, IPHONE_SAFARI);
            assert_eq!(params.client.sdk, SdkKind::Unknown, "{raw}");
            // Oracle `B|ipad_safari_18|UNKNOWN => b=Mobile Safari UI/WKWebView|bv=18.0|os=iOS|ov=18.0`.
            assert_eq!(params.client.browser, "Mobile Safari UI/WKWebView", "{raw}");
            assert_eq!(params.client.os, "iOS", "{raw}");
            // collapsing to UNKNOWN re-opens the UA gate and re-closes the codec-change one.
            assert!(
                params.capabilities.codec_switch_requires_renegotiation,
                "{raw}"
            );
            // `clientinfo.go:37-45`: WebKit is a `Safari` *name*, or a JS/UnityWeb SDK on iOS. The SDK
            // here collapsed to UNKNOWN and the learned family is not `Safari`, so neither clause holds —
            // RED stays supported. Under the old, wrong `Safari` label this cell passed for the reason
            // that no longer exists.
            assert!(
                params.capabilities.audio_red,
                "{raw}: an UNKNOWN sdk is not a WebKit client"
            );
        }
    }

    #[test]
    fn unity_web_joined_the_user_agent_parser_scope_at_v1_14_1() {
        let crios = "Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15 \
            (KHTML, like Gecko) CriOS/120.0.6099.119 Mobile/15E148 Safari/604.1";
        let params = join_with_sdk(pb::client_info::Sdk::UnityWeb as i32, crios);
        assert_eq!(params.client.sdk, SdkKind::UnityWeb);
        // Oracle `B|crios_120|UNITY_WEB => b=Chrome Mobile iOS|bv=120.0.6099|os=iOS|ov=18.0`; v1.13.10
        // left this empty because UNITY_WEB was outside the parse scope.
        assert_eq!(
            params.client.browser, "Chrome Mobile iOS",
            "v1.13.10 left this empty"
        );
        assert_eq!(params.client.os, "iOS");
        // u22b's is_webkit: the JS/UnityWebGL SDK on iOS is WebKit whatever the browser label says.
        assert!(
            !params.capabilities.audio_red,
            "the RED sender must not be registered"
        );
    }

    /// The label → capability edge on its own row. `unity_web_joined_...` asserts the learned browser
    /// *before* the RED flag, so a scope change that empties the labels aborts there and the WebKit
    /// clause (`clientinfo.go:37-45`: a JS/UnityWeb SDK on a learned iOS) is never the reason a run goes
    /// red. Same header, both directions of the clause.
    #[test]
    fn a_learned_ios_label_is_what_makes_a_web_sdk_a_webkit_client() {
        let crios = "Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15 \
            (KHTML, like Gecko) CriOS/120.0.6099.119 Mobile/15E148 Safari/604.1";
        let web = join_with_sdk(pb::client_info::Sdk::UnityWeb as i32, crios);
        assert_eq!(web.client.os, "iOS", "oracle `B|crios_120|UNITY_WEB`");
        assert!(!web.capabilities.audio_red, "iOS + a web SDK is WebKit");
        let kept = join_with_sdk(16, crios);
        assert_eq!(
            kept.client.os,
            "",
            "{raw}: outside the parse scope",
            raw = 16
        );
        assert!(
            kept.capabilities.audio_red,
            "no learned OS, so neither clause holds"
        );
    }

    #[test]
    fn non_ascii_user_agent_keeps_firefox_codec_restrictions() {
        let query = HashMap::from([("sdk".into(), "js".into())]);
        for prefix in ["设备".as_bytes(), &[0xff]] {
            let mut ua = prefix.to_vec();
            ua.extend_from_slice(
                b" Mozilla/5.0 (X11; Linux x86_64; rv:128.0) Gecko/20100101 Firefox/128.0",
            );
            let mut headers = HeaderMap::new();
            headers.insert("User-Agent", axum::http::HeaderValue::from_bytes(&ua).unwrap());
            let client = parse_join(Some(grants()), &query, &headers, None, false, true)
                .unwrap()
                .params
                .client;
            assert_eq!(client.browser, "Firefox");
            assert_eq!(client.browser_version, "128.0");
            assert_eq!(client.os, "Linux");
            let codecs = rtc_core::client_codecs::CodecRestrictions::for_client(&client);
            assert!(!codecs.can_subscribe("video/AV1"));
        }
    }

    #[test]
    fn the_user_agent_parser_only_sees_the_first_1024_bytes() {
        let early = format!(
            "Mozilla/5.0 Firefox/156.0 {}x",
            "padding-padding-padding-".repeat(60)
        );
        assert!(early.len() > 1100);
        assert_eq!(
            join_with_sdk(pb::client_info::Sdk::Js as i32, &early)
                .client
                .browser,
            "Firefox",
            "a marker inside the window is still read"
        );
        let late = format!("{} Chrome/120.0 Safari/537.36", "x".repeat(1100));
        assert_eq!(
            join_with_sdk(pb::client_info::Sdk::Js as i32, &late)
                .client
                .browser,
            "Other",
            "the marker starts beyond byte 1024, so only the fallback is learned"
        );
        // The byte limit splits this character before the browser marker.
        let straddle = format!("{}é Chrome/120.0", "x".repeat(1023));
        assert_eq!(
            join_with_sdk(pb::client_info::Sdk::Js as i32, &straddle)
                .client
                .browser,
            "Other",
            "a cut at a rune boundary must not pull the window past byte 1024"
        );
    }

    #[test]
    fn the_query_route_cannot_produce_a_carrier_value() {
        // Go `ParseClientInfo` (`utils.go:201-229`) switches over SDK *names*, so a numeric `sdk=`
        // yields UNKNOWN there; only the JoinRequest protobuf carries an arbitrary int.
        for raw in ["20", "-1", "47"] {
            let query =
                HashMap::from([("sdk".into(), raw.into()), ("protocol".into(), "16".into())]);
            let parsed =
                parse_join(Some(grants()), &query, &HeaderMap::new(), None, false, true).unwrap();
            assert_eq!(parsed.params.client.sdk, SdkKind::Unknown, "{raw}");
        }
    }
}

#[cfg(test)]
mod signed_identity_route_tests {
    use super::*;
    use axum::body::{Body, to_bytes};
    use axum::extract::ConnectInfo;
    use axum::http::Request;
    use rtc_core::events::NullSink;
    use rtc_runtime::net::{LocalInterface, NetConfig, NetRouter};
    use std::sync::Arc;
    use tower::ServiceExt;

    #[tokio::test]
    async fn real_validate_routes_preserve_signed_utf8_and_authentication_order() {
        for (limit, identity, expected_status, expected_body) in [
            (
                -1,
                "alice".to_string(),
                StatusCode::BAD_REQUEST,
                "participant identity length exceeds limits: max length -1",
            ),
            (
                i64::MIN,
                "alice".to_string(),
                StatusCode::BAD_REQUEST,
                "participant identity length exceeds limits: max length -9223372036854775808",
            ),
            (
                -1,
                String::new(),
                StatusCode::BAD_REQUEST,
                "identity cannot be empty",
            ),
            (0, "x".repeat(300), StatusCode::OK, "success"),
            (4, "éé".to_string(), StatusCode::OK, "success"),
            (
                4,
                "ééé".to_string(),
                StatusCode::BAD_REQUEST,
                "participant identity length exceeds limits: max length 4",
            ),
        ] {
            let mut config = crate::test_support::config();
            config.limits.max_participant_identity_length = limit;
            let key = config.keys[0].clone();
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
            let state = crate::state::CompatServices::new(Arc::new(config))
                .assemble(net.clone(), Arc::new(NullSink));
            let claims = serde_json::json!({"iss":key.0,"sub":identity,"exp":99999999999_u64,
                "video":{"roomJoin":true,"room":"signed-limit"}})
            .to_string();
            let token = crate::auth::jwt::tests::make_token(r#"{"alg":"HS256"}"#, &claims, &key.1);
            let join = pb::WrappedJoinRequest {
                compression: 0,
                join_request: pb::JoinRequest {
                    client_info: Some(pb::ClientInfo {
                        protocol: 16,
                        ..Default::default()
                    }),
                    ..Default::default()
                }
                .encode_to_vec(),
            };
            let encoded = base64::engine::general_purpose::URL_SAFE.encode(join.encode_to_vec());
            for route in [
                "/rtc/validate?protocol=16".to_string(),
                format!("/rtc/v1/validate?join_request={encoded}"),
            ] {
                let response = crate::http::router(state.clone())
                    .oneshot(
                        Request::get(&route)
                            .extension(ConnectInfo(
                                "127.0.0.1:50000".parse::<std::net::SocketAddr>().unwrap(),
                            ))
                            .header("authorization", format!("Bearer {token}"))
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status(), expected_status, "{limit}, {route}");
                let body = to_bytes(response.into_body(), 16_384).await.unwrap();
                assert_eq!(std::str::from_utf8(&body).unwrap(), expected_body);
                // Failed preflight never creates a room, even with auto-create enabled.
                assert!(!state.manager().room_exists(&state.room_key("signed-limit")));
                let response = crate::http::router(state.clone())
                    .oneshot(
                        Request::get(&route)
                            .extension(ConnectInfo(
                                "127.0.0.1:50000".parse::<std::net::SocketAddr>().unwrap(),
                            ))
                            .body(Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
            }
            state.manager().close_all().await;
            net.shutdown();
        }
    }
}

#[cfg(test)]
mod binary_wire_regressions {
    use super::*;
    #[test]
    fn wrapped_and_nested_join_wrong_wire_is_unknown_not_http400() {
        let mut inner = pb::JoinRequest {
            metadata: "kept".into(),
            ..Default::default()
        }
        .encode_to_vec();
        inner.extend([0x18, 7]); // JoinRequest.metadata#3 wrong varint.
        let mut outer = pb::WrappedJoinRequest {
            join_request: inner,
            ..Default::default()
        }
        .encode_to_vec();
        outer.extend([0x10, 7]); // WrappedJoinRequest.join_request#2 wrong varint.
        assert!(pb::WrappedJoinRequest::decode(outer.as_slice()).is_err());
        let actual =
            decode_join_request(&base64::engine::general_purpose::URL_SAFE.encode(outer)).unwrap();
        assert_eq!(actual.metadata, "kept");
        for inner in [vec![0x1a, 1, 0xff], vec![0x1a, 2, b'x']] {
            let outer = pb::WrappedJoinRequest {
                join_request: inner,
                ..Default::default()
            }
            .encode_to_vec();
            let error =
                decode_join_request(&base64::engine::general_purpose::URL_SAFE.encode(outer))
                    .unwrap_err();
            assert_eq!(error.status, StatusCode::BAD_REQUEST);
            assert_eq!(error.body, "cannot unmarshal join request");
        }
    }
}

#[cfg(test)]
mod connect_gate_tests {
    use super::*;
    use crate::whip::http_policy;
    use rtc_core::permission::VideoGrant;

    fn joined(grants: Grants, query: HashMap<String, String>, v1: bool) -> JoinParams {
        parse_join(Some(grants), &query, &HeaderMap::new(), None, v1, true)
            .expect("the parser no longer consults any limit")
            .finish()
            .expect("no override to authorize")
    }

    /// Every clause of `CheckConnectLimits` (`utils.go:475-501`) violated at once, each cap a distinct
    /// number so an answer names the clause Go would name. C7 offends on an agent thread id because the
    /// room-level `roomConfig` metadata would otherwise reuse C4's text.
    fn all_over() -> (rtc_core::config::ServerConfig, Grants) {
        let mut cfg = crate::test_support::config();
        cfg.limits.max_participant_identity_length = 2;
        cfg.limits.max_room_name_length = 3;
        cfg.limits.max_participant_name_length = 4;
        cfg.limits.max_metadata_size = Some(5);
        cfg.limits.max_attributes_size = Some(6);
        cfg.limits.max_lk_attributes_size = Some(7);
        let grants = Grants {
            identity: "alice".into(),
            name: "display".into(),
            metadata: "metadata".into(),
            attributes: [
                ("k".to_string(), "vvvvvvv".to_string()),
                ("lk.k".to_string(), "vvvvvvvvv".to_string()),
            ]
            .into_iter()
            .collect(),
            video: VideoGrant {
                room_join: true,
                room: "alpha".into(),
                ..Default::default()
            },
            room_config: Some(rtc_core::permission::RoomConfig {
                agent_dispatches: Some(vec![rtc_core::permission::RoomAgentDispatchOptions {
                    thread_id: "AT_bad".into(),
                    ..Default::default()
                }]),
                ..Default::default()
            }),
            ..Default::default()
        };
        (cfg, grants)
    }

    #[test]
    fn candidate_protocol_ingress_reads_only_the_two_go_branches() {
        // Go prices the preference in exactly two mutually exclusive places: the uppercase *name*
        // lookup of the query parameter (`rtcservice.go:261-263`, inside the no-join-request branch)
        // and the numeric `connection_settings` field gated on the enum name map (`:293-295`, inside
        // the join-request branch). Each branch ignores what the other accepts: a digit is not a
        // name, and a number outside the enum has no name.
        let (_, grants) = all_over();
        for (value, expected) in [
            ("tcp", IcePreference::Tcp),
            ("TLS", IcePreference::Tls),
            ("UDP", IcePreference::Any),
            ("1", IcePreference::Any),
            ("2", IcePreference::Any),
            ("bogus", IcePreference::Any),
        ] {
            let mut query = HashMap::new();
            query.insert("candidate_protocol".to_string(), value.to_string());
            assert_eq!(
                joined(grants.clone(), query, false).candidate_protocol,
                expected,
                "query candidate_protocol={value}"
            );
        }
        // An absent parameter takes the zero value too (`rtcservice.go:261`), because the map lookup
        // of the empty name fails.
        assert_eq!(
            joined(grants.clone(), HashMap::new(), false).candidate_protocol,
            IcePreference::Any
        );
        for (number, expected) in [
            (0, IcePreference::Any),
            (1, IcePreference::Tcp),
            (2, IcePreference::Tls),
            (7, IcePreference::Any),
            (-1, IcePreference::Any),
        ] {
            let jr = pb::JoinRequest {
                connection_settings: Some(pb::ConnectionSettings {
                    candidate_protocol: number,
                    ..Default::default()
                }),
                ..Default::default()
            };
            let wrapped = pb::WrappedJoinRequest {
                join_request: jr.encode_to_vec(),
                ..Default::default()
            };
            let mut query = HashMap::new();
            query.insert(
                "join_request".to_string(),
                base64::engine::general_purpose::URL_SAFE.encode(wrapped.encode_to_vec()),
            );
            assert_eq!(
                joined(grants.clone(), query, true).candidate_protocol,
                expected,
                "connection_settings.candidate_protocol={number}"
            );
        }
    }

    #[test]
    fn parse_join_answers_only_the_emptiness_clauses() {
        let (_, mut grants) = all_over();
        let query = HashMap::new();
        grants.identity = String::new();
        assert_eq!(
            parse_join(
                Some(grants.clone()),
                &query,
                &HeaderMap::new(),
                None,
                false,
                false
            )
            .err()
            .unwrap()
            .body,
            "identity cannot be empty"
        );
        grants.identity = "é".into();
        grants.video.room = String::new();
        assert_eq!(
            parse_join(
                Some(grants.clone()),
                &query,
                &HeaderMap::new(),
                None,
                false,
                false
            )
            .err()
            .unwrap()
            .body,
            "no room name"
        );
        // C1/C2 are `CheckConnectLimits` (`utils.go:476-480`), which Go runs after the override merge
        // (`:406-429`, `:436`), so a negative or tiny length cap must not answer inside the parser.
        grants.video.room = "alpha".into();
        assert!(parse_join(Some(grants), &query, &HeaderMap::new(), None, false, false).is_ok());
    }

    #[test]
    fn connect_gate_answers_the_go_clauses_in_order_with_their_own_caps() {
        let (cfg, grants) = all_over();
        let params = joined(grants, HashMap::new(), false);
        let mut limits = cfg.limits.clone();
        let answer = |limits: &rtc_core::config::Limits| {
            http_policy::connect_limits(&params, limits)
                .unwrap_err()
                .message
        };
        assert_eq!(
            answer(&limits),
            "participant identity length exceeds limits: max length 2"
        );
        limits.max_participant_identity_length = 0;
        assert_eq!(
            answer(&limits),
            "room name length exceeds limits: max length 3"
        );
        limits.max_room_name_length = 0;
        assert_eq!(answer(&limits), "name length exceeds limits: max length 4");
        limits.max_participant_name_length = 0;
        assert_eq!(answer(&limits), "metadata size exceeds limits: max size 5");
        limits.max_metadata_size = None;
        assert_eq!(answer(&limits), "attribute size exceeds limits: max size 6");
        limits.max_attributes_size = None;
        assert_eq!(
            answer(&limits),
            "attribute size exceeds limits: lk. attributes max size 7"
        );
        limits.max_lk_attributes_size = None;
        assert_eq!(
            answer(&limits),
            format!(
                "invalid agent thread id: thread id must be an {} agent thread id",
                rtc_core::ids::AGENT_THREAD_PREFIX
            )
        );
        limits.max_participant_identity_length = -1;
        assert_eq!(
            answer(&limits),
            "participant identity length exceeds limits: max length -1",
            "a negative length cap outranks every other clause, as in Go"
        );
    }

    #[test]
    fn connect_gate_treats_zero_as_unlimited_and_equality_as_passing() {
        let (mut cfg, mut grants) = all_over();
        // C7 is not one of the six caps under test here, and its own rejection would mask them.
        grants.room_config = None;
        let params = joined(grants, HashMap::new(), false);
        cfg.limits.max_participant_identity_length = 0;
        cfg.limits.max_room_name_length = 0;
        cfg.limits.max_participant_name_length = 0;
        cfg.limits.max_metadata_size = None;
        cfg.limits.max_attributes_size = None;
        cfg.limits.max_lk_attributes_size = None;
        let mut clear = cfg.clone();
        clear.limits.max_participant_identity_length = 5;
        clear.limits.max_room_name_length = 5;
        clear.limits.max_participant_name_length = 7;
        clear.limits.max_metadata_size = Some(8);
        clear.limits.max_attributes_size = Some(8);
        clear.limits.max_lk_attributes_size = Some(13);
        assert!(
            http_policy::connect_limits(&params, &cfg.limits).is_ok(),
            "an unset cap is unlimited"
        );
        assert!(
            http_policy::connect_limits(&params, &clear.limits).is_ok(),
            "Go's predicate is `limit == 0 || len <= limit`, so equality passes"
        );
        // The measure is bytes, not characters: `ééé` is six bytes against a cap of six.
        let grants = Grants {
            identity: "a".into(),
            name: "ééé".into(),
            video: VideoGrant {
                room_join: true,
                room: "r".into(),
                ..Default::default()
            },
            ..Default::default()
        };
        let mut tight = cfg.clone();
        tight.limits.max_participant_name_length = 6;
        assert!(
            http_policy::connect_limits(
                &joined(grants.clone(), HashMap::new(), false),
                &tight.limits
            )
            .is_ok()
        );
        tight.limits.max_participant_name_length = 5;
        assert_eq!(
            http_policy::connect_limits(&joined(grants, HashMap::new(), false), &tight.limits)
                .unwrap_err()
                .message,
            "name length exceeds limits: max length 5"
        );
    }

    /// Go gates the claims *after* merging (`utils.go:406-429` then `:436`), so an override that fits no
    /// claim-sized value still rejects, and the permission denial for it (`:408`/`:417`) answers first.
    #[test]
    fn connect_gate_measures_merged_overrides_after_the_permission_denial() {
        let mut cfg = crate::test_support::config();
        cfg.limits.max_metadata_size = Some(1024);
        cfg.limits.max_attributes_size = Some(16);
        let mut grants = Grants {
            identity: "alice".into(),
            video: VideoGrant {
                room_join: true,
                room: "room".into(),
                ..Default::default()
            },
            ..Default::default()
        };
        let wrapped = pb::WrappedJoinRequest {
            compression: 0,
            join_request: pb::JoinRequest {
                metadata: "m".repeat(1025),
                participant_attributes: [("k".to_string(), "v".repeat(40))].into_iter().collect(),
                client_info: Some(pb::ClientInfo {
                    protocol: 16,
                    ..Default::default()
                }),
                ..Default::default()
            }
            .encode_to_vec(),
        };
        let query = HashMap::from([(
            "join_request".into(),
            base64::engine::general_purpose::URL_SAFE.encode(wrapped.encode_to_vec()),
        )]);
        grants.video.can_update_own_metadata = Some(true);
        let params = joined(grants.clone(), query.clone(), true);
        assert_eq!(
            params.metadata.len(),
            1025,
            "the claim metadata stayed empty"
        );
        assert_eq!(
            http_policy::connect_limits(&params, &cfg.limits)
                .unwrap_err()
                .message,
            "metadata size exceeds limits: max size 1024"
        );
        cfg.limits.max_metadata_size = None;
        assert_eq!(
            http_policy::connect_limits(&params, &cfg.limits)
                .unwrap_err()
                .message,
            "attribute size exceeds limits: max size 16"
        );
        // Same payload without the grant: the override denial is 401, and it precedes the gate.
        grants.video.can_update_own_metadata = None;
        let parsed = parse_join(Some(grants), &query, &HeaderMap::new(), None, true, true).unwrap();
        let denied = parsed.finish().unwrap_err();
        assert_eq!(denied.status, StatusCode::UNAUTHORIZED);
        assert_eq!(denied.body, NO_PERMISSION);
    }
}

/// The legacy v0 `publish=<suffix>` rewrite is retired upstream (§6-J): the value is refused, never
/// applied. These pin the trigger against the query rules the HTTP surfaces actually use.
#[cfg(test)]
mod publish_retirement_tests {
    use super::*;
    use rtc_core::permission::VideoGrant;

    fn grants() -> Grants {
        Grants {
            identity: "b13-ii".into(),
            video: VideoGrant {
                room_join: true,
                room: "pub-room".into(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// A `join_request` big enough to decode, so a non-empty value really means "single peer connection".
    fn wrapped_join_request() -> String {
        let join = pb::WrappedJoinRequest {
            compression: 0,
            join_request: pb::JoinRequest {
                client_info: Some(pb::ClientInfo {
                    protocol: 16,
                    ..Default::default()
                }),
                ..Default::default()
            }
            .encode_to_vec(),
        };
        base64::engine::general_purpose::URL_SAFE.encode(join.encode_to_vec())
    }

    /// Go reads `publish` only inside `query.Get("join_request") == ""` (`rtcservice.go:161-167`) and
    /// refuses a non-empty value (`utils.go:432`), so the trigger is emptiness — of both keys — and
    /// first-wins duplication, which is what `auth::first_query_values` mirrors.
    #[test]
    fn retired_publish_suffix_fires_exactly_where_go_reads_the_query() {
        let jr = wrapped_join_request();
        for (raw, expected) in [
            ("protocol=16&publish=x", true),
            // key without `=`, empty and escaped-empty values are not a suffix.
            ("protocol=16&publish", false),
            ("protocol=16&publish=", false),
            // An invalid escape drops the pair on both engines, so nothing is requested.
            ("protocol=16&publish=%zz", false),
            // A decoded space is a non-empty suffix.
            ("protocol=16&publish=%20", true),
            ("protocol=16&publish=a%23b", true),
            // First value wins, so an empty first value suppresses a later non-empty one.
            ("protocol=16&publish=x&publish=", true),
            ("protocol=16&publish=&publish=x", false),
            // `;` segments are skipped, but this build does read the fragment after one (§6.2).
            ("protocol=16&bad;seg=1&publish=x", true),
            // An empty `join_request` is absent for Go's read site, and so for `single_pc` (§9.2).
            ("protocol=16&join_request=&publish=x", true),
            (
                "protocol=16&join_request=&join_request={jr}&publish=x",
                true,
            ),
            // A decodable `join_request` moves both engines to the other branch, suppressing the clause.
            ("protocol=16&join_request={jr}&publish=x", false),
            ("protocol=16&join_request={jr}&publish=a%23b", false),
        ] {
            let raw = raw.replace("{jr}", &jr);
            let query = crate::auth::first_query_values(&raw);
            let params = parse_join(Some(grants()), &query, &HeaderMap::new(), None, false, true)
                .unwrap()
                .finish()
                .unwrap();
            assert_eq!(
                publish_suffix_requested(params.single_pc, &query),
                expected,
                "{raw}"
            );
        }
    }

    /// v1 keeps its own requiredness ahead of the clause (`params.rs:94` vs `rtcservice.go:164`), and an
    /// empty `join_request` on that path is still "missing", not a legacy request.
    #[test]
    fn v1_requiredness_precedes_the_retired_publish_clause() {
        for raw in [
            "protocol=16&publish=x",
            "protocol=16&join_request=&publish=x",
        ] {
            let query = crate::auth::first_query_values(raw);
            let err = parse_join(Some(grants()), &query, &HeaderMap::new(), None, true, true)
                .err()
                .expect("v1 needs a usable join request");
            assert_eq!(err.status, StatusCode::BAD_REQUEST, "{raw}");
            assert_eq!(err.body, "join_request is required", "{raw}");
        }

        // Once the requiredness is satisfied the clause is suppressed by that same non-empty value.
        let jr = wrapped_join_request();
        let query =
            crate::auth::first_query_values(&format!("protocol=16&join_request={jr}&publish=x"));
        let params = parse_join(Some(grants()), &query, &HeaderMap::new(), None, true, true)
            .unwrap()
            .finish()
            .unwrap();
        assert!(params.single_pc);
        assert!(!publish_suffix_requested(params.single_pc, &query));
    }

    /// With the rewrite gone, the parser owns no path that touches identity or subscription rights, so
    /// `signal::prepare`'s refusal is the only answer a non-empty suffix gets.
    #[test]
    fn parse_join_applies_no_publish_suffix_to_identity_or_grants() {
        for raw in [
            "protocol=16&publish=x",
            "protocol=16&publish=a%23b",
            "protocol=16&publish=%20",
            "protocol=16&publish=&publish=x",
        ] {
            let query = crate::auth::first_query_values(raw);
            let params = parse_join(Some(grants()), &query, &HeaderMap::new(), None, false, true)
                .unwrap()
                .finish()
                .unwrap();
            assert_eq!(params.identity, Identity("b13-ii".into()), "{raw}");
            assert!(!params.identity.0.contains('#'), "{raw}");
            assert_eq!(
                params.grants.video.can_subscribe, None,
                "{raw}: the old code set this to false"
            );
        }
        // The retired 401 (`canPublish` false beside a suffix) is gone with the block: Go's clause
        // answers 400 regardless of the grant, and the parser has no opinion left.
        let mut denied_publish = grants();
        denied_publish.video.can_publish = Some(false);
        let query = crate::auth::first_query_values("protocol=16&publish=x");
        assert!(
            parse_join(
                Some(denied_publish),
                &query,
                &HeaderMap::new(),
                None,
                false,
                true
            )
            .is_ok()
        );
        // A `#` that the token already carries is data, not a suffix, and stays untouched.
        let mut native = grants();
        native.identity = "ali#native".into();
        let params = parse_join(
            Some(native),
            &crate::auth::first_query_values("protocol=16"),
            &HeaderMap::new(),
            None,
            false,
            true,
        )
        .unwrap()
        .finish()
        .unwrap();
        assert_eq!(params.identity.0, "ali#native");
    }
}

/// Go walks the join message structurally (`rtcservice.go:196/212`), and the gzip arm is what makes the
/// walk observable on Rust: the uncompressed arm needs ≥262 144 wire bytes, where Rust's HTTP/1 layer
/// answers 414/431 before `decode_join_request` runs (SPEC-0079 u1l, `out/join-wrap.json`).
#[cfg(test)]
mod join_budget_tests {
    use super::*;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    /// `utils.DecodeBudget(1 MiB).MaxFields` (`pkg/limits/decode.go:28`, `protobudget.go:37-43`).
    const MAX_FIELDS: usize = JOIN_REQUEST_MAX / 8;
    /// Field 200 is unknown to `livekit.JoinRequest`: a 2-byte tag (`200 << 3`) plus a 1-byte value.
    const UNKNOWN: &[u8] = &[0xa0, 0x0c, 0x01];
    /// One empty `add_track_requests` (field 5, length-delimited) occurrence.
    const EMPTY_TRACK: &[u8] = &[0x2a, 0x00];

    #[test]
    fn gzip_members_share_one_join_limit() {
        let inner = join_with(UNKNOWN, 1);
        let data = [gzip(&inner[..1]), gzip(&inner[1..])].concat();
        let join = decode_join_request(&wrapped(data, true)).unwrap();
        assert_eq!(join.metadata, "m");

        let data = [gzip(&inner), gzip(&vec![0; JOIN_REQUEST_MAX])].concat();
        let err = decode_join_request(&wrapped(data, true)).unwrap_err();
        assert_eq!(err.body, "join request too large");
    }

    #[test]
    fn rtc_query_encoding_and_null_attributes() {
        assert!(decode_attributes("e30").is_none());
        assert!(decode_attributes("e3\r\n1=").unwrap().is_empty());
        let enc = base64::engine::general_purpose::URL_SAFE;
        assert!(decode_attributes(&enc.encode("null")).unwrap().is_empty());
        assert_eq!(decode_attributes(&enc.encode(r#"{"a":null}"#)).unwrap()["a"], "");
        assert!(decode_attributes(&enc.encode(r#"{"a":42}"#)).is_none());
    }

    #[test]
    fn rtc_attribute_unicode_replacement_preserves_claim_checks() {
        let enc = base64::engine::general_purpose::URL_SAFE;
        let query = HashMap::from([(
            "attributes".to_owned(),
            enc.encode(r#"{"name":"\ud800","region":"广州","device":"\ud83d\ude03","escaped":"\\ud800"}"#),
        )]);
        let mut grants = Grants { identity: "alice".into(), ..Default::default() };
        grants.video.room = "r".into();
        grants.video.room_join = true;
        for strict in [false, true] {
            let join = |allowed| {
                let mut claims = grants.clone();
                claims.video.can_update_own_metadata = Some(allowed);
                parse_join(Some(claims), &query, &HeaderMap::new(), None, false, strict)
                    .unwrap().finish()
            };
            assert_eq!(join(false).unwrap_err().status, StatusCode::UNAUTHORIZED);
            let attrs = join(true).unwrap().attributes;
            assert_eq!(attrs["name"], "�");
            assert_eq!(attrs["region"], "广州");
            assert_eq!(attrs["device"], "😃");
            assert_eq!(attrs["escaped"], r"\ud800");
        }
        let broken = enc.encode(b"{\"key\xff\":\"x\xe2\x82\"}");
        assert_eq!(decode_attributes(&broken).unwrap()["key�"], "x��");
        assert!(decode_attributes(&enc.encode(r#"{"name":"\udc01","n":42}"#)).is_none());
        assert!(decode_attributes(&enc.encode(r#"{"name":"\uZZZZ"}"#)).is_none());
    }

    #[test]
    fn unknown_compression_skips_the_inner_payload() {
        for payload in [vec![0xff], join_with(UNKNOWN, 1)] {
            let outer = pb::WrappedJoinRequest {
                compression: 99,
                join_request: payload,
                ..Default::default()
            };
            let raw = base64::engine::general_purpose::URL_SAFE.encode(outer.encode_to_vec());
            assert_eq!(decode_join_request(&raw).unwrap(), pb::JoinRequest::default());
        }
    }

    fn gzip(inner: &[u8]) -> Vec<u8> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::best());
        encoder.write_all(inner).expect("gzip write");
        encoder.finish().expect("gzip finish")
    }

    fn wrapped(inner: Vec<u8>, gzip_arm: bool) -> String {
        let outer = pb::WrappedJoinRequest {
            compression: if gzip_arm {
                pb::wrapped_join_request::Compression::Gzip as i32
            } else {
                pb::wrapped_join_request::Compression::None as i32
            },
            join_request: inner,
            ..Default::default()
        }
        .encode_to_vec();
        base64::engine::general_purpose::URL_SAFE.encode(outer)
    }

    fn join_with(pattern: &[u8], count: usize) -> Vec<u8> {
        let mut inner = pb::JoinRequest {
            metadata: "m".into(),
            ..Default::default()
        }
        .encode_to_vec();
        for _ in 0..count {
            inner.extend_from_slice(pattern);
        }
        inner
    }

    #[test]
    fn join_walk_accepts_max_fields_and_refuses_one_more() {
        // `metadata` is JoinRequest field 3, so the head costs one occurrence: the last accepted rung is
        // `MaxFields - 1` added occurrences, matching Go's measured flip at 131 066 added with a 6-count
        // head (SPEC-0079 u1l, `out/join-cost.json`).
        let at = wrapped(gzip(&join_with(UNKNOWN, MAX_FIELDS - 1)), true);
        let over = wrapped(gzip(&join_with(UNKNOWN, MAX_FIELDS)), true);
        assert_eq!(decode_join_request(&at).unwrap().metadata, "m");
        let error = decode_join_request(&over).unwrap_err();
        assert_eq!(error.status, StatusCode::BAD_REQUEST);
        assert_eq!(error.body, "cannot unmarshal join request");
        assert!(
            join_inner_over_budget(join_with(UNKNOWN, MAX_FIELDS).as_slice()),
            "one occurrence past MaxFields must trip the walk"
        );
        assert!(
            !join_inner_over_budget(join_with(UNKNOWN, MAX_FIELDS - 1).as_slice()),
            "the head plus MaxFields-1 occurrences is inside the budget"
        );
    }

    #[test]
    fn walk_violation_travels_the_gzip_arm_at_a_wire_size_the_transport_allows() {
        // Proves the gate is reachable rather than masked: the refused blob is a few hundred base64 bytes,
        // while the uncompressed equivalent needs ~350 KiB (which Rust's HTTP/1 layer refuses first).
        let over = join_with(UNKNOWN, MAX_FIELDS + 1);
        let gzip_arm = wrapped(gzip(&over), true);
        assert!(
            gzip_arm.len() < 4096,
            "gzip arm must stay far under any request-line cap, measured {}",
            gzip_arm.len()
        );
        assert!(over.len() > 300_000, "the same blob is huge uncompressed");
        let error = decode_join_request(&gzip_arm).unwrap_err();
        assert_eq!(error.body, "cannot unmarshal join request");
        // The in-budget neighbour on the same arm still joins.
        let ok = wrapped(gzip(&join_with(UNKNOWN, MAX_FIELDS / 2)), true);
        assert_eq!(decode_join_request(&ok).unwrap().metadata, "m");
    }

    #[test]
    fn length_arm_still_prices_the_inner_bytes_before_the_walk() {
        // Go checks `len(wrappedJoinRequest.JoinRequest) > DefaultMaxHeaderBytes` (`rtcservice.go:190-195`)
        // before it walks, so an oversized inner keeps its own text on both arms — including the gzip arm,
        // where the decompressed stream is the thing measured (`zip-too-large` in `out/join-wrap.json`).
        let inner = join_with(EMPTY_TRACK, JOIN_REQUEST_MAX / 2 + 2);
        assert!(inner.len() > JOIN_REQUEST_MAX);
        let error = decode_join_request(&wrapped(inner.clone(), false)).unwrap_err();
        assert_eq!(error.body, "join request too large");
        let error = decode_join_request(&wrapped(gzip(&inner), true)).unwrap_err();
        assert_eq!(error.body, "join request too large");
    }

    #[test]
    fn repeated_track_allocations_match_go_on_both_join_paths() {
        // Go Proto.Estimate for metadata "m" and empty add_track_requests.
        let at = join_with(EMPTY_TRACK, 57_533);
        let over = join_with(EMPTY_TRACK, 57_534);
        assert!(!join_inner_over_budget(&at));
        for (bytes, compressed) in [(gzip(&over), true), (over, false)] {
            let err = decode_join_request(&wrapped(bytes, compressed)).unwrap_err();
            assert_eq!(err.body, "cannot unmarshal join request");
        }
    }

    #[test]
    fn wrapper_has_its_own_structural_check() {
        let raw = base64::engine::general_purpose::URL_SAFE.encode([0x0b, 0x0c]);
        let err = decode_join_request(&raw).unwrap_err();
        assert_eq!(err.body, "cannot unmarshal wrapped join request");
    }
}

#[cfg(test)]
/// The v1.14.1 join ingress for `last_pong_timestamp`, whose only consumer is the resume look-back
/// (`participant_signal.go:294-329`). Go assigns it unconditionally on both branches
/// (`rtcservice.go:267` query, `:307` `JoinRequest`) with `0 means not known`, and `ParseInt` leaves 0
/// on a malformed value — so absence, `0`, a negative and an unparseable number all reach the same
/// "unknown" state, while a *future* stamp stays known and is neutralised by the consumer's `Before`
/// test. Whether the value participates at all is decided by `pi.Reconnect`, not by the parser.
mod last_pong_ingress_tests {
    use super::*;
    use rtc_core::permission::VideoGrant;

    fn grants() -> Grants {
        Grants {
            identity: "pong-user".into(),
            video: VideoGrant {
                room_join: true,
                room: "pong-room".into(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn from_query(pairs: &[(&str, &str)]) -> JoinParams {
        let query = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect::<HashMap<String, String>>();
        parse_join(
            Some(grants()),
            &query,
            &HeaderMap::new(),
            None,
            false,
            false,
        )
        .unwrap()
        .params
    }

    fn from_join_request(raw: i64, reconnect: bool) -> JoinParams {
        let jr = pb::JoinRequest {
            last_pong_timestamp: raw,
            reconnect,
            client_info: Some(pb::ClientInfo {
                sdk: 1,
                protocol: 16,
                ..Default::default()
            }),
            ..Default::default()
        };
        let wrapped = pb::WrappedJoinRequest {
            compression: pb::wrapped_join_request::Compression::None as i32,
            join_request: jr.encode_to_vec(),
        };
        let query = HashMap::from([(
            "join_request".into(),
            base64::engine::general_purpose::URL_SAFE.encode(wrapped.encode_to_vec()),
        )]);
        parse_join(Some(grants()), &query, &HeaderMap::new(), None, true, true)
            .unwrap()
            .params
    }

    fn secs_ago(secs: u64) -> String {
        (rtc_core::util::unix_ms() - i64::try_from(secs * 1_000).unwrap()).to_string()
    }

    /// The age is read from the wall clock, so a cell can only bound it.
    fn aged(age: Option<std::time::Duration>, secs: u64) -> bool {
        age.is_some_and(|a| {
            a >= std::time::Duration::from_secs(secs)
                && a < std::time::Duration::from_secs(secs + 1)
        })
    }

    #[test]
    fn a_query_stamp_becomes_an_age_and_absence_stays_unknown() {
        assert_eq!(
            from_query(&[("room", "pong-room"), ("protocol", "16")]).last_pong_age(),
            None,
            "no parameter at all"
        );
        // rtcservice.go ignores ParseInt's error. Positive overflow saturates
        // to MaxInt64, a future timestamp with a known age of zero.
        assert_eq!(
            last_pong_age_raw("99999999999999999999999"),
            Some(std::time::Duration::ZERO)
        );
        for raw in ["0", "-5", "", "abc", "1.5"] {
            assert_eq!(
                last_pong_age_raw(raw),
                None,
                "{raw:?}: Go's ParseInt yields 0, which the consumer treats as not known"
            );
        }
        assert!(
            aged(
                from_query(&[
                    ("room", "pong-room"),
                    ("protocol", "16"),
                    ("last_pong_timestamp", &secs_ago(8))
                ])
                .last_pong_age(),
                8
            ),
            "a stamp 8 s old is an 8 s age"
        );
    }

    /// Helper for the malformed-value table, which has to go through the same parse as the query.
    fn last_pong_age_raw(raw: &str) -> Option<std::time::Duration> {
        from_query(&[
            ("room", "pong-room"),
            ("protocol", "16"),
            ("last_pong_timestamp", raw),
        ])
        .last_pong_age()
    }

    #[test]
    fn a_join_request_stamp_is_parsed_without_the_reconnect_flag() {
        // Go fills `pi.LastPongTimestamp` before it looks at `pi.Reconnect` (`rtcservice.go:305-307`);
        // a resume is what reads it, and that is `join.rs`'s decision, not the parser's.
        assert!(aged(
            from_join_request(rtc_core::util::unix_ms() - 4_000, false).last_pong_age(),
            4
        ));
        assert!(aged(
            from_join_request(rtc_core::util::unix_ms() - 4_000, true).last_pong_age(),
            4
        ));
        assert_eq!(from_join_request(0, true).last_pong_age(), None);
        assert_eq!(from_join_request(-1, true).last_pong_age(), None);
    }

    #[test]
    fn a_stamp_from_the_future_or_the_far_past_is_clamped_not_wrapped() {
        // `time.UnixMilli(future)` is simply not `Before(lastSignalAt)`, and an enormous value cannot
        // overflow a duration. Both must degrade to the signal-only window, never to a huge look-back.
        let future = from_join_request(rtc_core::util::unix_ms() + 60_000, true);
        assert_eq!(future.last_pong_age(), Some(std::time::Duration::ZERO));
        assert_eq!(
            from_join_request(i64::MAX, true).last_pong_age(),
            Some(std::time::Duration::ZERO),
            "a far-future stamp clamps to zero age"
        );
        assert!(
            from_join_request(1, true).last_pong_age()
                > Some(std::time::Duration::from_secs(60 * 60 * 24 * 365 * 50)),
            "an epoch-era stamp is a very long age, never a wrapped or saturating-to-zero one"
        );
        assert_eq!(from_join_request(i64::MIN, true).last_pong_age(), None);
    }
}

#[test]
fn dtls_sdk_ingress_preserves_only_bounded_future_values() {
    use rtc_core::session::SdkKind;
    for (raw, expected) in [
        (-1, SdkKind::Unknown),
        (0, SdkKind::Unknown),
        (20, SdkKind::Other(20)),
        (46, SdkKind::Other(46)),
        (47, SdkKind::Unknown),
    ] {
        let mut client = ClientMeta {
            sdk: convert::sdk_from_proto(raw),
            ..Default::default()
        };
        augment_client_info(&mut client, &HeaderMap::new(), None);
        assert_eq!(client.sdk, expected);
    }
}
