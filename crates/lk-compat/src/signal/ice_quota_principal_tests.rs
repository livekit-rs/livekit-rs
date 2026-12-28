//! Embedded-TURN credential identity (`roommanager.go:1118-1125`, `turn.go:331-339`): the
//! username's second field is the `(apiKey, room, identity)` quota principal, the API key is the
//! first *configured* pair rather than the participant's token key, and a credential that cannot be
//! minted removes the entry instead of shipping an empty one.

use super::*;
use rtc_core::config::ExternalTurnServer;
use std::sync::Arc;

fn state_with(net: &rtc_runtime::net::NetRouter, cfg: rtc_core::config::ServerConfig) -> AppState {
    crate::state::CompatServices::new(Arc::new(cfg))
        .assemble(net.clone(), Arc::new(rtc_core::events::NullSink))
}

/// The two things the quota is actually keyed by have to reach the credential: without the
/// principal the embedded server hands every rejoin a fresh relay budget, and with the token's own
/// key a participant joining on a secondary key would be counted under a key the TURN node may not
/// even resolve.
#[tokio::test]
async fn the_embedded_credential_carries_the_quota_principal_and_the_first_configured_key() {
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
    let state = state_with(&net, cfg.clone());
    let participant = ParticipantSid::from("PA_quotaprincipal");
    let servers = ice_servers_for_preference(&state, &participant, "quota-room", "alice", false);
    let embedded = servers
        .iter()
        .find(|s| s.urls.iter().any(|u| u.contains("?transport=udp")))
        .expect("embedded TURN entry");
    let decoded = String::from_utf8(crate::turn_auth::decode(&embedded.username).unwrap())
        .expect("username decodes to the signed three-field form");
    let parts: Vec<&str> = decoded.split('|').collect();
    assert_eq!(parts.len(), 3, "apiKey|principal|expiry, got {decoded}");
    assert_eq!(
        parts[0], "AA_first",
        "`roommanager.go:346-348` mints from a configured key pair, never from the token key"
    );
    assert_eq!(
        parts[1],
        TurnAuth::quota_principal("AA_first", "quota-room", "alice")
    );
    assert!(
        parts[1].starts_with("TQ_") && !decoded.contains("PA_quotaprincipal"),
        "the SID must not reach the quota field: {decoded}"
    );
    let ttl = cfg.turn.ttl.as_secs() as i64;
    let expiry: i64 = parts[2].parse().unwrap();
    let now = rtc_core::util::unix_s();
    assert!(
        (now + ttl - 2..=now + ttl + 2).contains(&expiry),
        "expiry {expiry} is not the configured ttl {ttl} from {now}"
    );

    // The field the server counts allocations against is what authentication reports back.
    let (uid, key) = state
        .turn_auth
        .authenticate_at(
            &rtc_turn::AuthRequest {
                username: &embedded.username,
                realm: "livekit",
                method: rtc_turn::Method::Allocate,
                src: "127.0.0.1:9999".parse().unwrap(),
            },
            now,
        )
        .expect("a minted credential authenticates");
    assert_eq!(uid, parts[1]);
    assert_eq!(
        key,
        rtc_turn::long_term_key(&embedded.username, "livekit", &embedded.credential)
    );

    // A reconnect mints a new SID for the same (key, room, identity) and must reuse the budget.
    let rejoined = ice_servers(
        &state,
        &ParticipantSid::from("PA_second"),
        "quota-room",
        "alice",
    );
    let rejoined = rejoined
        .iter()
        .find(|s| s.urls.iter().any(|u| u.contains("?transport=udp")))
        .unwrap();
    let again = String::from_utf8(crate::turn_auth::decode(&rejoined.username).unwrap()).unwrap();
    assert_eq!(
        again.split('|').nth(1).unwrap(),
        parts[1],
        "a new SID is the same quota principal"
    );
    net.shutdown();
}

/// `roommanager.go:1121-1123`: on a mint failure Go logs, does not append the entry and *clears*
/// `hasSTUN`, so the default STUN list still goes out even though the UDP branch had set the flag.
/// An entry with an empty credential would instead hand the client a server it cannot use.
#[tokio::test]
async fn without_a_usable_key_the_embedded_entry_is_omitted_and_default_stun_returns() {
    let (_, net) = crate::test_support::state().await;
    let mut cfg = crate::test_support::config();
    cfg.keys.clear();
    cfg.turn.enabled = true;
    cfg.turn.udp_port = Some(3478);
    cfg.turn.tls_port = None;
    cfg.rtc.stun_servers.clear();
    let state = state_with(&net, cfg);
    let servers = ice_servers(
        &state,
        &ParticipantSid::from("PA_nokey"),
        "nokey-room",
        "alice",
    );
    assert!(
        !servers
            .iter()
            .any(|s| s.urls.iter().any(|u| u.starts_with("turn:"))),
        "no credential, no entry: {servers:?}"
    );
    assert_eq!(
        servers
            .iter()
            .flat_map(|s| s.urls.iter())
            .filter(|u| u.starts_with("stun:"))
            .count(),
        DEFAULT_STUN.len(),
        "the cleared flag restores the default STUN list"
    );
    net.shutdown();
}

/// The external REST branch keeps the real participant SID (`roommanager.go:1152-1166`) — only the
/// embedded server's username carries the digest — but shares the embedded clamp: an oversized
/// configured TTL cannot outlive `TURNMaxTTLSeconds`, and 0 means the external default.
#[tokio::test]
async fn external_rest_credentials_default_then_clamp_their_ttl() {
    let (_, net) = crate::test_support::state().await;
    let mut cfg = crate::test_support::config();
    cfg.turn.enabled = false;
    cfg.rtc.turn_servers = vec![
        ExternalTurnServer {
            host: "huge.example.test".into(),
            port: 3478,
            protocol: IceServerProtocol::Udp,
            username: String::new(),
            credential: String::new(),
            secret: Some(b"secret".to_vec()),
            ttl: Duration::from_secs(1 << 30),
        },
        ExternalTurnServer {
            host: "zero.example.test".into(),
            port: 3478,
            protocol: IceServerProtocol::Udp,
            username: String::new(),
            credential: String::new(),
            secret: Some(b"secret".to_vec()),
            ttl: Duration::ZERO,
        },
    ];
    let state = state_with(&net, cfg);
    let participant = ParticipantSid::from("PA_external");
    let servers = ice_servers(&state, &participant, "ext-room", "alice");
    let now = rtc_core::util::unix_s();
    let mut ages = Vec::new();
    for host in ["huge.example.test", "zero.example.test"] {
        let url = format!("turn:{host}:3478?transport=udp");
        let server = servers
            .iter()
            .find(|s| s.urls.contains(&url))
            .unwrap_or_else(|| panic!("missing {url}"));
        let (expiry, identity) = server
            .username
            .split_once(':')
            .expect("REST username is <expiry>:<SID>");
        assert_eq!(
            identity, "PA_external",
            "the external username is the participant, not the quota digest"
        );
        let expiry: i64 = expiry.parse().unwrap();
        ages.push(expiry - now);
        assert!(
            server.credential
                == base64::engine::general_purpose::STANDARD.encode({
                    let mut mac = <Hmac<sha1::Sha1> as Mac>::new_from_slice(b"secret").unwrap();
                    mac.update(server.username.as_bytes());
                    mac.finalize().into_bytes()
                }),
            "credential is base64(HMAC-SHA1(secret, username))"
        );
    }
    assert!(
        (ages[0] - crate::turn_auth::MAX_TTL_SECS as i64).abs() <= 2,
        "an oversized ttl clamps to 24 h, got {}",
        ages[0]
    );
    assert!(
        (ages[1] - 14_400).abs() <= 2,
        "ttl 0 uses the external default, got {}",
        ages[1]
    );
    net.shutdown();
}

/// WHIP shares the principal rule but not the fallback: `roommanager_service.go:171-179` wraps the
/// whole mint in `if err == nil` around `getFirstKeyPair`, so a keyless server answers with **no**
/// ICE servers — where the signaling path of the same deployment still ships the default STUN list.
#[tokio::test]
async fn whip_uses_the_same_principal_and_nothing_at_all_without_a_key() {
    let (_, net) = crate::test_support::state().await;
    let mut cfg = crate::test_support::config();
    cfg.keys = vec![("AA_first".into(), "secret-one".into())];
    cfg.turn.enabled = true;
    cfg.turn.udp_port = Some(3478);
    cfg.turn.tls_port = None;
    cfg.rtc.stun_servers.clear();
    let state = state_with(&net, cfg.clone());
    let participant = ParticipantSid::from("PA_whip");
    let servers = whip_ice_servers(&state, &participant, "whip-room", "pusher");
    let username = &servers
        .iter()
        .find(|s| s.urls.iter().any(|u| u.contains("?transport=udp")))
        .expect("embedded TURN entry")
        .username;
    let decoded = String::from_utf8(crate::turn_auth::decode(username).unwrap()).unwrap();
    assert_eq!(
        decoded.split('|').nth(1).unwrap(),
        TurnAuth::quota_principal("AA_first", "whip-room", "pusher")
    );

    cfg.keys.clear();
    let state = state_with(&net, cfg);
    assert!(
        whip_ice_servers(&state, &participant, "whip-room", "pusher").is_empty(),
        "a keyless WHIP response carries no ICE servers at all"
    );
    assert_eq!(
        ice_servers(&state, &participant, "whip-room", "pusher").len(),
        1,
        "the signaling path of the same deployment still falls back to default STUN"
    );
    net.shutdown();
}
