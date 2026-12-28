//! The resume ICE list is minted from the room and the participant the owner holds
//! (`roommanager.go:402` → `resumeICE(room.Name(), participant, apiKey, …)`), not from the JWT the
//! reconnect socket presented. Only the first form keeps a reconnect inside the relay-allocation
//! budget the credential was minted for.

use super::*;
use rtc_core::ids::{Identity, RoomName};
use std::sync::Arc;

#[tokio::test]
async fn a_resume_mints_the_principal_from_the_room_and_identity_it_carries() {
    let (_, net) = crate::test_support::state().await;
    let mut cfg = crate::test_support::config();
    cfg.keys = vec![
        ("AA_first".into(), "secret-one".into()),
        ("BB_token".into(), "secret-two".into()),
    ];
    cfg.turn.enabled = true;
    cfg.turn.udp_port = Some(3478);
    cfg.turn.tls_port = None;
    cfg.rtc.stun_servers.clear();
    let state = crate::state::CompatServices::new(Arc::new(cfg.clone()))
        .assemble(net.clone(), Arc::new(rtc_core::events::NullSink));
    let grants = Grants {
        api_key: "BB_token".into(),
        identity: "grant-id".into(),
        video: rtc_core::permission::VideoGrant {
            room: "grant-room".into(),
            ..Default::default()
        },
        ..Default::default()
    };
    let mut ctx = SessionCtx {
        state,
        grants,
        client: Default::default(),
        cache: Default::default(),
    };
    let sid = rtc_core::ids::ParticipantSid::from("PA_resumed");
    let response = ctx
        .compose(
            SignalEvent::Reconnect(ReconnectInfo {
                ice_preference: rtc_core::transport_fallback::IcePreference::Any,
                last_message_seq: 0,
                room: RoomName::from("carried-room"),
                identity: Identity::from("carried-id"),
            }),
            &sid,
        )
        .expect("reconnect response");
    let Some(Resp::Reconnect(reconnect)) = response.message else {
        panic!("expected a reconnect response")
    };
    let embedded = reconnect
        .ice_servers
        .iter()
        .find(|server| server.urls.iter().any(|u| u.contains("?transport=udp")))
        .expect("embedded TURN entry");
    let decoded = String::from_utf8(crate::turn_auth::decode(&embedded.username).unwrap())
        .expect("signed three-field username");
    let parts: Vec<&str> = decoded.split('|').collect();
    assert_eq!(parts.len(), 3, "{decoded}");
    assert_eq!(parts[0], "AA_first", "the token key never mints TURN");
    assert_eq!(
        parts[1],
        crate::turn_auth::TurnAuth::quota_principal("AA_first", "carried-room", "carried-id")
    );
    assert_ne!(
        parts[1],
        crate::turn_auth::TurnAuth::quota_principal("AA_first", "grant-room", "grant-id"),
        "the resume JWT values must not key the budget: {decoded}"
    );
    net.shutdown();
}
