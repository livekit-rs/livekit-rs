//! The seen-field rule of the default ProtoJSON dialect (`json::encode_default`), which is
//! what the webhook sink signs, what the worker and signal sockets write, and what the
//! `sha256` claim of a webhook JWT is taken over.
//!
//! The reference is the pinned oracle's own marshalling options: its webhook bodies come from
//! `protocol/utils/protojson.Marshal`, which sets `AllowPartial` and nothing else
//! (`references/protocol-stable/utils/protojson/protojson.go:31-35`), so `EmitDefaultValues`
//! stays false. Google's rule then keys on presence rather than on value: a field that carries
//! no presence information is absent when it holds its default, while a field that does carry
//! presence — proto3 `optional`, an active oneof case, a message, a list entry — is emitted
//! even when its value is a default.
use lk_protocol::livekit::{
    AudioRoute, DataBlobKey, DataTrackSubscriptionOptions, EgressInfo, EgressSourceType,
    EgressStatus, ParticipantInfo, Room, TrackInfo, TrackType, audio_route, data_blob_key,
};
use prost::Message;

fn render<T: Message + prost::Name>(msg: &T) -> serde_json::Value {
    serde_json::from_slice(&lk_protocol::json::encode_default(msg).unwrap()).unwrap()
}
fn keys(value: &serde_json::Value) -> Vec<String> {
    value
        .as_object()
        .map(|map| map.keys().cloned().collect())
        .unwrap_or_default()
}
#[test]
fn implicit_presence_fields_at_their_default_are_absent() {
    // TrackInfo.type is TrackType::AUDIO, width/height are plain uint32, stream_codec is an
    // empty string: none of them carries presence, so none of them is written.
    assert_eq!(render(&TrackInfo::default()), serde_json::json!({}));
    assert_eq!(
        keys(&render(&ParticipantInfo {
            state: lk_protocol::livekit::participant_info::State::Joining as i32,
            is_publisher: false,
            ..Default::default()
        })),
        Vec::<String>::new(),
        "JOINING is the enum's zero, and an implicit-presence field at zero is not written"
    );
    // The same field one notch away from the default is spelled by name, and the bool next to
    // it joins the body: `participant_left` carries `isPublisher` only once the departure has
    // flipped it, which is what BN's oracle legs show.
    assert_eq!(
        render(&ParticipantInfo {
            state: lk_protocol::livekit::participant_info::State::Active as i32,
            is_publisher: true,
            ..Default::default()
        }),
        serde_json::json!({"isPublisher": true, "state": "ACTIVE"})
    );
    assert_eq!(
        keys(&render(&Room {
            num_participants: 0,
            num_publishers: 0,
            empty_timeout: 0,
            creation_time: 0,
            metadata: String::new(),
            ..Default::default()
        })),
        Vec::<String>::new()
    );
    // An enum value that is a name for zero behaves the same way as the zero itself.
    assert_eq!(
        render(&EgressInfo {
            status: EgressStatus::EgressStarting as i32,
            source_type: EgressSourceType::Web as i32,
            error_code: 0,
            retry_count: 0,
            backup_storage_used: false,
            started_at: 0,
            ended_at: 0,
            ..Default::default()
        }),
        serde_json::json!({})
    );
}
#[test]
fn explicit_optional_and_active_oneof_cases_are_emitted_at_their_default() {
    assert_eq!(
        render(&DataTrackSubscriptionOptions {
            target_fps: Some(0)
        }),
        serde_json::json!({"targetFps": 0})
    );
    assert_eq!(
        render(&DataBlobKey {
            key: Some(data_blob_key::Key::Generic(String::new())),
        }),
        serde_json::json!({"generic": ""})
    );
    assert_eq!(
        render(&AudioRoute {
            r#match: Some(audio_route::Match::TrackId(String::new())),
            ..Default::default()
        }),
        serde_json::json!({"trackId": ""})
    );
    // The same case one notch away from the default is spelled, not numbered.
    assert_eq!(
        render(&AudioRoute {
            r#match: Some(audio_route::Match::ParticipantKind(
                lk_protocol::livekit::participant_info::Kind::Egress as i32,
            )),
            ..Default::default()
        }),
        serde_json::json!({"participantKind": "EGRESS"})
    );
}
#[test]
#[allow(deprecated)]
fn present_messages_and_list_entries_are_emitted_even_when_empty() {
    assert_eq!(
        render(&EgressInfo {
            stream_results: vec![Default::default()],
            ..Default::default()
        }),
        serde_json::json!({"streamResults": [{}]})
    );
    // The deprecated `result` oneof holds a message: setting it to an empty message is still
    // an active case, so the key is written as an object rather than dropped.
    assert_eq!(
        render(&EgressInfo {
            result: Some(lk_protocol::livekit::egress_info::Result::File(
                Default::default()
            )),
            ..Default::default()
        }),
        serde_json::json!({"file": {}})
    );
    let event = render(&lk_protocol::livekit::WebhookEvent {
        event: "track_published".into(),
        room: Some(Room::default()),
        participant: Some(ParticipantInfo::default()),
        track: Some(TrackInfo {
            r#type: TrackType::Video as i32,
            width: 640,
            height: 360,
            ..Default::default()
        }),
        ..Default::default()
    });
    assert_eq!(
        event["track"],
        serde_json::json!({"type": "VIDEO", "width": 640, "height": 360})
    );
    assert_eq!(keys(&event), vec!["event", "participant", "room", "track"]);
    // 64-bit integers are quoted, which is why a clock kept as a string stays one.
    assert_eq!(
        render(&Room {
            creation_time: 1_797_069_252,
            ..Default::default()
        })["creationTime"],
        serde_json::json!("1797069252")
    );
}
