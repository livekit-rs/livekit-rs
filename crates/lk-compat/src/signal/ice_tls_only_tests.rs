//! TLS-only ICE serving (`roommanager.go:1099-1102`, `:1134-1139`, `config.go:856-866`): a TLS-only
//! client is served only `turns:` external servers, the *configured list* (not the surviving entries)
//! sets the STUN flag, and the TLS-only preference is dropped only when the deployment offers no TLS
//! TURN at all — which includes an external `tls` server, not just the embedded listener.

use super::*;
use rtc_core::config::ExternalTurnServer;
use std::sync::Arc;

fn state_with(net: &rtc_runtime::net::NetRouter, cfg: rtc_core::config::ServerConfig) -> AppState {
    crate::state::CompatServices::new(Arc::new(cfg))
        .assemble(net.clone(), Arc::new(rtc_core::events::NullSink))
}

fn server(host: &str, protocol: IceServerProtocol) -> ExternalTurnServer {
    ExternalTurnServer {
        host: host.into(),
        port: 3478,
        protocol,
        username: "u".into(),
        credential: "c".into(),
        secret: None,
        ttl: Duration::from_secs(300),
    }
}

fn urls(state: &AppState, tls_only: bool) -> Vec<String> {
    ice_servers_for_preference(
        state,
        &ParticipantSid::from("PA_tlsonly"),
        "tls-room",
        "alice",
        tls_only,
    )
    .into_iter()
    .flat_map(|s| s.urls)
    .collect()
}

/// `config.go:856-866`: an external `tls` server makes `IsTURNSEnabled` true, so the preference
/// survives even with no embedded TLS listener — and a surviving preference suppresses the embedded
/// UDP server. Reading only `turn.tls_port` here would silently un-filter the UDP leg.
#[tokio::test]
async fn an_external_tls_server_alone_keeps_the_preference_and_suppresses_embedded_udp() {
    let (_, net) = crate::test_support::state().await;
    let mut cfg = crate::test_support::config();
    cfg.turn.enabled = true;
    cfg.turn.udp_port = Some(3478);
    cfg.turn.tls_port = None;
    cfg.turn.domain = "turn.example.test".into();
    cfg.rtc.stun_servers.clear();
    cfg.rtc.turn_servers = vec![server("tls.example.test", IceServerProtocol::Tls)];
    let state = state_with(&net, cfg);
    assert!(state.config.turns_enabled());
    let got = urls(&state, true);
    assert!(
        got.iter()
            .any(|u| u == "turns:tls.example.test:3478?transport=tcp"),
        "the external TLS server is served: {got:?}"
    );
    assert!(
        !got.iter().any(|u| u.contains("?transport=udp")),
        "a surviving preference still filters the embedded UDP server: {got:?}"
    );
    assert!(
        !got.iter().any(|u| u.starts_with("stun:")),
        "the non-empty configured list sets the STUN flag: {got:?}"
    );
    net.shutdown();
}

/// `roommanager.go:1137-1139`: every external server whose protocol is not `tls` is skipped, while the
/// embedded `turns:` entry (guarded only by `TLSPort > 0`) is unaffected.
#[tokio::test]
async fn a_tls_only_client_is_served_only_tls_external_servers() {
    let (_, net) = crate::test_support::state().await;
    let mut cfg = crate::test_support::config();
    cfg.turn.enabled = true;
    cfg.turn.udp_port = Some(3478);
    cfg.turn.tls_port = Some(5349);
    cfg.turn.domain = "turn.example.test".into();
    cfg.rtc.stun_servers.clear();
    cfg.rtc.turn_servers = vec![
        server("udp.example.test", IceServerProtocol::Udp),
        server("tcp.example.test", IceServerProtocol::Tcp),
        server("tls.example.test", IceServerProtocol::Tls),
    ];
    let state = state_with(&net, cfg);
    let got = urls(&state, true);
    assert_eq!(
        got,
        vec![
            "turns:turn.example.test:443?transport=tcp".to_string(),
            "turns:tls.example.test:3478?transport=tcp".to_string(),
        ],
        "embedded TLS plus the TLS external server, nothing else"
    );
    // The same deployment for a client without the preference keeps all three.
    let open = urls(&state, false);
    for host in ["udp.example.test", "tcp.example.test", "tls.example.test"] {
        assert!(
            open.iter().any(|u| u.contains(host)),
            "tls_only=false keeps {host}: {open:?}"
        );
    }
    assert!(
        open.iter().any(|u| u.contains("?transport=udp")),
        "and the embedded UDP server: {open:?}"
    );
    net.shutdown();
}

/// Byte-identity with the upstream oracle's own coverage: `TestIceServersForParticipantTLSOnly`
/// (`pkg/service/roommanager_token_test.go:112-135`) builds a `RoomManager` with no embedded TURN and the
/// same three external servers, and asserts `urls(true) == ["turns:tls.example.com:443?transport=tcp"]`.
/// A fixture copied from the reference pins the claim without re-deriving the expectation.
#[tokio::test]
async fn the_oracle_tls_only_fixture_yields_only_the_tls_external_url() {
    let (_, net) = crate::test_support::state().await;
    let mut cfg = crate::test_support::config();
    cfg.turn.enabled = false;
    cfg.rtc.stun_servers.clear();
    cfg.rtc.turn_servers = vec![
        ExternalTurnServer {
            host: "udp.example.com".into(),
            port: 3478,
            protocol: IceServerProtocol::Udp,
            username: String::new(),
            credential: String::new(),
            secret: None,
            ttl: Duration::ZERO,
        },
        ExternalTurnServer {
            host: "tcp.example.com".into(),
            port: 3478,
            protocol: IceServerProtocol::Tcp,
            username: String::new(),
            credential: String::new(),
            secret: None,
            ttl: Duration::ZERO,
        },
        ExternalTurnServer {
            host: "tls.example.com".into(),
            port: 443,
            protocol: IceServerProtocol::Tls,
            username: String::new(),
            credential: String::new(),
            secret: None,
            ttl: Duration::ZERO,
        },
    ];
    let state = state_with(&net, cfg);
    assert_eq!(
        urls(&state, false),
        [
            "turn:udp.example.com:3478?transport=udp",
            "turn:tcp.example.com:3478?transport=tcp",
            "turns:tls.example.com:443?transport=tcp",
        ],
        "upstream urls(false)"
    );
    assert_eq!(
        urls(&state, true),
        ["turns:tls.example.com:443?transport=tcp"],
        "upstream urls(true)"
    );
    net.shutdown();
}

/// The sharpest shape of the flag placement: `hasSTUN = true` is set at `:1135` from
/// `len(TURNServers) > 0`, *before* the filter removes every entry — so a TLS-only client with only
/// UDP external servers gets **no** ICE server besides the embedded TLS one, and *not* the default
/// STUN list either.
#[tokio::test]
async fn a_fully_filtered_external_list_still_counts_as_stun_and_hides_the_default() {
    let (_, net) = crate::test_support::state().await;
    let mut cfg = crate::test_support::config();
    cfg.turn.enabled = true;
    cfg.turn.udp_port = Some(3478);
    cfg.turn.tls_port = Some(5349);
    cfg.turn.domain = "turn.example.test".into();
    cfg.rtc.stun_servers.clear();
    cfg.rtc.turn_servers = vec![server("udp.example.test", IceServerProtocol::Udp)];
    let state = state_with(&net, cfg);
    let got = urls(&state, true);
    assert_eq!(
        got,
        vec!["turns:turn.example.test:443?transport=tcp".to_string()],
        "the UDP external server is dropped without restoring the default STUN list"
    );
    // Without the embedded TLS listener this deployment has no TLS TURN at all, so the same fixture
    // takes the demotion branch instead: preference dropped, UDP servers served.
    let mut cfg = crate::test_support::config();
    cfg.turn.enabled = true;
    cfg.turn.udp_port = Some(3478);
    cfg.turn.tls_port = None;
    cfg.turn.domain = "turn.example.test".into();
    cfg.rtc.stun_servers.clear();
    cfg.rtc.turn_servers = vec![server("udp.example.test", IceServerProtocol::Udp)];
    let state = state_with(&net, cfg);
    let got = urls(&state, true);
    assert!(
        got.iter()
            .any(|u| u == "turn:udp.example.test:3478?transport=udp"),
        "the filter must not run once the preference was dropped: {got:?}"
    );
    assert!(
        got.iter().any(|u| u.contains("?transport=udp")),
        "and the embedded UDP server comes back: {got:?}"
    );
    net.shutdown();
}

#[test]
fn external_turn_expiry_defaults_and_caps_without_overflow() {
    for (input, seconds) in [(0, 14_400), (60, 60), (u64::MAX, 86_400)] {
        let before = rtc_core::util::unix_s();
        let (name, _) = rest_credentials(
            b"test-secret",
            &ParticipantSid::from("PA_external"),
            Duration::from_secs(input),
        );
        let (expiry, sid) = name.split_once(':').unwrap();
        assert_eq!(sid, "PA_external");
        let expiry = expiry.parse::<i64>().unwrap();
        assert!((before + seconds..=rtc_core::util::unix_s() + seconds).contains(&expiry));
    }
}
