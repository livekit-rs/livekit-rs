//! Pinned routing/interfaces.go ParticipantInit <-> StartSession projection.
use super::*;
use rtc_core::{
    ids::{Identity, ParticipantSid, ProjectId, RoomKey},
    permission::Grants,
    session::JoinParams,
    transport_fallback::IcePreference,
};
use serde_json::json;

/// `livekit.CandidateProtocol` and the engine preference share numbering (UDP=0, TCP=1, TLS=2), as
/// the Go comment at `roommanager.go:1249` states for `ICECandidateType`.
fn preference_to_number(preference: IcePreference) -> i32 {
    match preference {
        IcePreference::Any => 0,
        IcePreference::Tcp => 1,
        IcePreference::Tls => 2,
    }
}

pub(crate) fn rtc_start_session(
    params: &JoinParams,
    wire: &crate::signal::params::JoinWire,
) -> Result<pb::StartSession, RpcError> {
    let mut start = start_session(params, wire.tracks.clone())?;
    start.publisher_offer.clone_from(&wire.offer);
    start.auto_subscribe_data_track = wire.subscribe_data;
    Ok(start)
}

pub(crate) fn start_session(
    params: &JoinParams,
    tracks: Vec<pb::AddTrackRequest>,
) -> Result<pb::StartSession, RpcError> {
    let grants = &params.grants;
    let mut claims = json!({"identity":params.identity.0,"name":params.name,"metadata":params.metadata,"attributes":params.attributes,
        "kind":crate::convert::participant_kind_to_claim(grants.kind),"video":crate::auth::minter::video_grant_json(&grants.video,grants.video.can_manage_agent_session),
        "roomPreset":grants.room_preset,"sha256":grants.sha256});
    if !grants.kind_details.is_empty() {
        let details: Vec<_> = grants.kind_details.iter()
            .filter_map(|&value| pb::participant_info::KindDetail::try_from(value).ok())
            .map(|detail| detail.as_str_name().to_ascii_lowercase())
            .collect();
        claims["kindDetails"] = json!(details);
    }
    if let Some(config) = &grants.room_config {
        // Go marshals ClaimGrants.RoomConfig with ProtoJSON, including numeric
        // unknown enums and signed zero in advanced recording options.
        let config = crate::auth::claims::room_config_to_proto(config);
        claims["roomConfig"] = crate::auth::minter::room_config_json(&config).map_err(failure)?;
    }
    Ok(pb::StartSession {
        room_name: params.room.name.0.clone(),
        identity: params.identity.0.clone(),
        connection_id: rtc_core::ids::new_sid("CO_"),
        reconnect: params.reconnect,
        auto_subscribe: params.auto_subscribe,
        auto_subscribe_data_track: Some(params.auto_subscribe_data_track),
        client: Some(crate::convert::meta_to_client_info(&params.client)),
        name: params.name.clone(),
        grants_json: claims.to_string(),
        adaptive_stream: params.adaptive_stream,
        participant_id: params
            .participant_sid
            .as_ref()
            .map(|s| s.0.clone())
            .unwrap_or_default(),
        reconnect_reason: params.reconnect_reason,
        last_pong_timestamp: params.last_pong_timestamp,
        subscriber_allow_pause: params.subscriber_allow_pause,
        disable_ice_lite: params.disable_ice_lite,
        // Go `ParticipantInit.ToStartSession` (`routing/interfaces.go:282`) carries the raw join
        // preference across nodes; `ToParticipantInit` (`:326`) reads it back unfiltered.
        candidate_protocol: preference_to_number(params.candidate_protocol),
        create_room: Some(crate::room_control::signal_create_request(params)),
        add_track_requests: tracks,
        publisher_offer: params
            .publisher_offer
            .as_ref()
            .map(|(sdp, id)| pb::SessionDescription {
                r#type: "offer".into(),
                sdp: sdp.clone(),
                id: *id,
                ..Default::default()
            }),
        use_single_peer_connection: params.single_pc,
        api_key: grants.api_key.clone(),
        token_expires_at: grants.expires_at,
        ..Default::default()
    })
}
pub(crate) fn join_params(start: &pb::StartSession) -> Result<JoinParams, RpcError> {
    use serde_json::Value;
    let value: Value = serde_json::from_str(&start.grants_json).map_err(|error| {
        if error.is_eof() {
            failure("unexpected end of JSON input")
        } else {
            failure(error)
        }
    })?;
    // Go marshals nil grants as null for a room-only StartSession.
    let value = if value.is_null() && start.identity.is_empty() {
        Value::Object(Default::default())
    } else {
        value
    };
    let object = value.as_object().ok_or_else(|| {
        let kind = match value {
            Value::Array(_) => "array",
            Value::Bool(_) => "bool",
            Value::String(_) => "string",
            Value::Number(_) => "number",
            _ => return failure("invalid grants JSON"),
        };
        failure(format!(
            "json: cannot unmarshal {kind} into Go value of type auth.ClaimGrants"
        ))
    })?;
    let decoded = crate::auth::claims::decode_relay_grants(object).map_err(failure)?;
    let client = crate::convert::client_info_to_meta(&start.client.clone().unwrap_or_default());
    let mut capabilities = crate::profile::capabilities(&client);
    // Fixed ClientInfo.SupportsICETCP distinguishes absent StartSession.client
    // from an explicit Unknown SDK object. Interactive query metadata is present.
    capabilities.ice_tcp &= start.client.is_some();
    let grants = Grants {
        api_key: start.api_key.clone(),
        identity: start.identity.clone(),
        name: decoded.name.clone(),
        metadata: decoded.metadata.clone(),
        attributes: decoded.attributes.clone(),
        video: decoded.video,
        kind: decoded.kind,
        kind_details: decoded.kind_details.clone(),
        sha256: decoded.sha256,
        room_preset: decoded.room_preset,
        room_config: decoded.room_config,
        expires_at: start.token_expires_at.max(0),
    };
    // ParticipantInitFromStartSession falls back only when CreateRoom is absent.
    let room = start
        .create_room
        .as_ref()
        .map(|r| r.name.as_str())
        .unwrap_or(&start.room_name);
    Ok(JoinParams {
        room: RoomKey::new(ProjectId::local(), room),
        identity: Identity(start.identity.clone()),
        name: start.name.clone(),
        metadata: grants.metadata.clone(),
        attributes: grants.attributes.clone(),
        capabilities,
        client,
        auto_subscribe: start.auto_subscribe,
        auto_subscribe_data_track: start.auto_subscribe_data_track.unwrap_or(false),
        adaptive_stream: start.adaptive_stream,
        single_pc: start.use_single_peer_connection,
        disable_ice_lite: start.disable_ice_lite,
        // Go casts the wire number straight into `CandidateProtocol` (`routing/interfaces.go:326`);
        // an out-of-range number lowers to "no preference" in `supportedCandidateProtocol`
        // (`roommanager.go:1261-1270`), which is what the shared decoder reports.
        candidate_protocol: crate::signal::params::candidate_protocol_by_number(
            start.candidate_protocol,
        ),
        subscriber_allow_pause: start.subscriber_allow_pause,
        reconnect: start.reconnect,
        reconnect_reason: start.reconnect_reason,
        last_pong_timestamp: start.last_pong_timestamp,
        participant_sid: (!start.participant_id.is_empty())
            .then(|| ParticipantSid(start.participant_id.clone())),
        add_tracks: start
            .add_track_requests
            .iter()
            .enumerate()
            .map(|(i, req)| crate::signal::params::add_track_from_proto(req, i as u32 + 1))
            .collect(),
        publisher_offer: start
            .publisher_offer
            .as_ref()
            .map(|s| (s.sdp.clone(), s.id)),
        grants,
    })
}
/// Root/repeated children retain their exact source cohorts, including Blob
/// key/schema unknown fields. No protobuf->typed->protobuf relay projection.
pub(super) fn request_batch(seq: u64, close: bool, raw: &[Vec<u8>]) -> Result<Vec<u8>, RpcError> {
    let typed = rpc::RelaySignalRequest {
        seq,
        close,
        ..Default::default()
    };
    let mut value = PreservedMessage::from_message(&typed);
    value.replace_repeated(
        "requests",
        raw.iter()
            .map(|raw| PreservedMessage::decode("livekit.SignalRequest", raw))
            .collect::<Result<Vec<_>, _>>()
            .map_err(failure)?,
    );
    Ok(value.encode_to_vec())
}
pub(super) fn response_batch(seq: u64, close: bool, raw: &[Vec<u8>]) -> Result<Vec<u8>, RpcError> {
    let typed = rpc::RelaySignalResponse {
        seq,
        close,
        ..Default::default()
    };
    let mut value = PreservedMessage::from_message(&typed);
    value.replace_repeated(
        "responses",
        raw.iter()
            .map(|raw| PreservedMessage::decode("livekit.SignalResponse", raw))
            .collect::<Result<Vec<_>, _>>()
            .map_err(failure)?,
    );
    Ok(value.encode_to_vec())
}
pub(super) fn read_batch(
    name: &str,
    field: &str,
    raw: &[u8],
    seq: u64,
    expected: &mut u64,
) -> Result<Vec<Vec<u8>>, RpcError> {
    let value = PreservedMessage::decode(name, raw).map_err(failure)?;
    let mut messages = value
        .repeated(field)
        .into_iter()
        .map(|value| value.encode_to_vec())
        .collect::<Vec<_>>();
    if *expected < seq {
        return Err(RpcError::new("data_loss", "signal message dropped"));
    }
    let skipped = expected.saturating_sub(seq).min(messages.len() as u64) as usize;
    messages.drain(..skipped);
    *expected = expected.saturating_add(messages.len() as u64);
    Ok(messages)
}
