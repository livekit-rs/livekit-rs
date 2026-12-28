//! C368-ff: without a control plane, `ListRooms` is answered from the room record, not from a live derive.
//!
//! Go's `RoomService.ListRooms` reads exactly one object: `s.roomStore.ListRooms`
//! (`pkg/service/roomservice.go:110-133`). Whether a broker is configured only decides *which* store that is
//! -- `LocalStore` walks its own map (`pkg/service/localstore.go:100-110`) and `RedisStore` its hash
//! (`pkg/service/redisstore.go:210`) -- because every write of either hands it `room.ToProto()`
//! (`pkg/service/roommanager.go:601`, `:608-609`, `:715-717`, `pkg/service/roomallocator.go:129`), and
//! `Room.ToProto()` is `protoProxy.Get()` (`pkg/rtc/room.go:324-326` -> protocol `utils/protoproxy.go:86-90`):
//! the last published snapshot and never a fresh derive. A plain join marks the proxy dirty with
//! `immediate = false` (`pkg/rtc/room.go:485-489`), which the refresh gate holds back until the window runs
//! out (protocol `utils/protoproxy.go:62-80`), so between two publications the record the API reads provably
//! predates the member.
//!
//! This engine had no analogue of that read on the no-broker graph. The `ListRooms` handler fell through to
//! `RoomManager::list_rooms`, which clones `snapshot.info` -- the live object -- while `RoomSnapshot::stored`
//! (written by `RoomTask::project_directory` beside the durable projection) already carried the published
//! one for the control-plane profile. Live legs
//! measured the difference: on the same five-member plan the oracle's column steps at the grid boundaries
//! and this engine's walked with every join, before and after the join-notice round.
//!
//! The row served here is the record, so the count that arrives with a publication is what moves it.
//! `RoomOwnerHandle::debug_rooms` keeps the live object: Go's `/debug/rooms` marshals `room.DebugInfo()`
//! (`pkg/service/server.go:427-432`), a fresh derive, and SPEC-0074 C14 pins that split.

use super::*;
use crate::state::AppState;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use rtc_core::permission::{Grants, VideoGrant};
use rtc_core::session::{ClientCapabilities, ClientMeta, JoinParams};
use tower::ServiceExt;

fn join_params(room: &str, identity: &str) -> JoinParams {
    JoinParams {
        room: RoomKey::new(ProjectId::local(), room),
        identity: Identity(identity.into()),
        name: String::new(),
        metadata: String::new(),
        attributes: BTreeMap::new(),
        grants: Grants {
            identity: identity.into(),
            video: VideoGrant {
                room_join: true,
                room: room.into(),
                ..Default::default()
            },
            ..Default::default()
        },
        client: ClientMeta::default(),
        capabilities: ClientCapabilities::default(),
        auto_subscribe: true,
        auto_subscribe_data_track: false,
        adaptive_stream: false,
        single_pc: true,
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

async fn invoke(
    state: &AppState,
    token: &str,
    method: &str,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let resp = crate::http::router(state.clone())
        .oneshot(
            Request::post(format!("/twirp/livekit.RoomService/{method}"))
                .header("authorization", format!("Bearer {token}"))
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 1 << 20).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap_or_default())
}

fn admin_jwt(key: &(String, String), room: &str) -> String {
    crate::auth::jwt::tests::make_token(
        r#"{"alg":"HS256"}"#,
        &serde_json::json!({
            "iss": key.0,
            "sub": "admin",
            "exp": 99999999999_u64,
            "video": {
                "room": room, "roomAdmin": true, "roomCreate": true, "roomList": true
            }
        })
        .to_string(),
        &key.1,
    )
}

/// One room's counts and metadata as `ListRooms` answers it. This codec writes proto field names and keeps a
/// field at its default (`"num_participants":0`), and an absent key is read as zero here rather than as a
/// pass, so a row cannot go green by the field going missing.
async fn listed(state: &AppState, token: &str, room: &str) -> (u64, u64, String) {
    let (status, body) = invoke(state, token, "ListRooms", serde_json::json!({})).await;
    assert_eq!(status, StatusCode::OK, "ListRooms failed for {room}");
    let hit = (body["rooms"].as_array().unwrap())
        .iter()
        .find(|r| r["name"] == serde_json::json!(room))
        .unwrap_or_else(|| panic!("{room} missing from {}", body));
    let num = |k: &str| hit.get(k).and_then(|v| v.as_u64()).unwrap_or(0);
    (
        num("num_participants"),
        num("num_publishers"),
        hit["metadata"].as_str().unwrap_or("").to_string(),
    )
}

/// What Go's `/debug/rooms` would answer, which is a fresh derive of the live room
/// (`pkg/service/server.go:427-432` -> `room.DebugInfo()`), taken here straight off the manager.
fn live(state: &AppState, room: &str) -> u32 {
    state
        .manager
        .debug_rooms()
        .iter()
        .find(|r| r.name.as_str() == room)
        .unwrap_or_else(|| panic!("{room} missing from the live rooms"))
        .num_participants
}

#[tokio::test]
async fn list_rooms_records_the_published_counts_and_moves_only_with_a_publication() {
    let (state, net) = crate::test_support::state().await;
    let key = state.config.keys[0].clone();
    let room = "ff-record-lag";
    let jwt = admin_jwt(&key, room);

    let (status, created) = invoke(
        &state,
        &jwt,
        "CreateRoom",
        serde_json::json!({"name": room}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "CreateRoom: {created}");
    assert_eq!(
        listed(&state, &jwt, room).await,
        (0, 0, String::new()),
        "the record is the create-time object before anything has published"
    );

    // A plain join is `MarkDirty(false)` (`room.go:485-489`), and the room was constructed within the
    // refresh window, so `protoproxy.go:62-80` holds the rebuild back. The member is counted by the live
    // derive and is absent from the object the oracle's `StoreRoom` would have been handed. Each handle is
    // held to the end of the test: dropping one is a leave, which would move the count it witnesses.
    let _m1 = state
        .manager
        .join(join_params(room, "m1"))
        .await
        .expect("m1 joins");
    assert_eq!(
        live(&state, room),
        1,
        "the live view -- which is what Go's /debug/rooms derives -- already counts m1"
    );
    assert_eq!(
        listed(&state, &jwt, room).await,
        (0, 0, String::new()),
        "a count that changed since the last publication must not reach ListRooms"
    );

    // `Room.SetMetadata` marks the proxy dirty immediately (`room.go:847-852`, `api.rs:433-441`), so
    // this publication carries m1 with it. The record moves because a publication ran, not because the
    // read is fresh: the same second call would show 1 on the live derive too.
    let (status, updated) = invoke(
        &state,
        &jwt,
        "UpdateRoomMetadata",
        serde_json::json!({"room": room, "metadata": "ff"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "UpdateRoomMetadata: {updated}");
    assert_eq!(
        listed(&state, &jwt, room).await,
        (1, 0, "ff".into()),
        "the publication lands in the record together with the metadata that triggered it"
    );

    // The refresh above re-anchored the window, so a second held-back join reads the record at 1 again
    // while the live view says 2: the lag is the publish grid, not a one-time staleness.
    let _m2 = state
        .manager
        .join(join_params(room, "m2"))
        .await
        .expect("m2 joins");
    assert_eq!(live(&state, room), 2, "two members are in the room");
    assert_eq!(
        listed(&state, &jwt, room).await,
        (1, 0, "ff".into()),
        "and neither of the two joins that followed a publication reached the record"
    );

    state.manager().close_all().await;
    net.shutdown();
}
