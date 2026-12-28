//! The answering DTLS role is a client-info policy upstream, not a constant:
//! `transport.go:465-467` calls `SetAnsweringDTLSRole(DTLSRoleServer)` only when
//! `ClientInfo.SupportsAnswerDTLSRoleServer()` (`clientinfo.go:128-131`), and
//! `transport_test.go:1369-1413` pins the consequence — an UNKNOWN or ESP32 publisher is answered
//! `a=setup:active` and drives the handshake itself. Measured against the sealed Go binary
//! (`u20-whip-dtlsrole-20261224T100841Z-57060`), a WHIP POST with no `?sdk=` (nor `?sdk=esp32`,
//! `?sdk=bogus`, `?protocol=16`) answers `active`, while `?sdk=js|rust|python` answers `passive`;
//! livekit-rs answered `passive` for all nine query variants because str0m resolves
//! `ActPass => Passive` unconditionally (`vendor/str0m/src/change/sdp.rs:770-788`) and nothing on the
//! Rust side consulted client info. These legs grade the rendered role per flag and prove the flipped
//! side still finishes real ICE + DTLS, which is the evidence that the two roles stay complementary.

use super::selected_ice_liveness::exchange;
use super::*;
use str0m::Input;

fn setups(sdp: &str) -> Vec<&str> {
    sdp.lines()
        .filter_map(|line| line.trim().strip_prefix("a=setup:"))
        .collect()
}

/// A publisher transport carrying the role policy under test, plus the answer to a real offer from
/// a real str0m peer on a real packet path. The offer resolving to `passive` in one run and
/// `active` in the other is itself the premise check: str0m mirrors an explicit peer role, so only
/// an `actpass` offer can produce both.
fn negotiate(
    server_role: bool,
    start: Instant,
) -> (
    MediaEngine,
    TransportId,
    Rtc,
    String,
    PacketQueue,
    std::net::SocketAddr,
    std::net::SocketAddr,
) {
    let mut engine = engine(start);
    let queue = PacketQueue::default();
    engine.out = Box::new(queue.clone());
    let tid = TransportId::next();
    let mut spec = transport_spec(tid, PcRole::Publisher);
    spec.answer_dtls_role_server = server_role;
    engine.create_transport(spec, IceCredentials::random(), vec![], start);
    let server: std::net::SocketAddr = "127.0.0.1:20111".parse().unwrap();
    let peer_addr: std::net::SocketAddr = "127.0.0.1:20112".parse().unwrap();
    let candidate = engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .rtc
        .add_local_candidate(str0m::Candidate::host(server, "udp").unwrap())
        .unwrap()
        .clone();
    engine
        .transports
        .get_mut(&tid)
        .unwrap()
        .candidates
        .push(candidate);
    let mut peer = client(start);
    peer.add_local_candidate(str0m::Candidate::host(peer_addr, "udp").unwrap());
    let events = offer(&mut engine, &mut peer, tid, start, |change| {
        change.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    });
    let answer = events
        .iter()
        .find_map(|e| match e {
            MediaEvent::LocalDescription {
                kind: SdpType::Answer,
                sdp,
                ..
            } => Some(sdp.clone()),
            _ => None,
        })
        .expect("server answers a real client offer");
    (engine, tid, peer, answer, queue, server, peer_addr)
}

#[test]
fn an_unknown_or_esp32_client_is_answered_the_active_dtls_role() {
    let start = Instant::now();
    let answers = [(false, "active"), (true, "passive")].map(|(server_role, want)| {
        let (_engine, _tid, _peer, answer, _queue, _server, _peer_addr) =
            negotiate(server_role, start);
        assert_eq!(
            setups(&answer),
            vec![want],
            "answer_dtls_role_server={server_role}"
        );
        answer
    });
    // The role is the only thing the rewrite may move: both answers negotiate the same attributes.
    let keys = |text: &str| -> Vec<String> {
        let mut names: Vec<String> = text
            .lines()
            .filter_map(|line| line.trim().strip_prefix("a="))
            .map(|rest| rest.split([':', ' ']).next().unwrap_or(rest).to_owned())
            .collect();
        names.sort();
        names.dedup();
        names
    };
    assert_eq!(keys(&answers[0]), keys(&answers[1]));
}

#[test]
fn an_active_answering_role_still_completes_real_ice_and_dtls() {
    let start = Instant::now();
    let (mut engine, tid, mut peer, answer, queue, server, peer_addr) = negotiate(false, start);
    assert_eq!(setups(&answer), vec!["active"]);
    let mut connected = false;
    for step in 0..1000 {
        let now = start + Duration::from_millis(step * 10);
        peer.handle_input(Input::Timeout(now)).unwrap();
        exchange(&mut engine, &mut peer, tid, &queue, server, peer_addr, now);
        engine.handle_timeout(now);
        exchange(&mut engine, &mut peer, tid, &queue, server, peer_addr, now);
        if peer.is_connected() && engine.transports[&tid].rtc.is_connected() {
            connected = true;
            break;
        }
    }
    assert!(
        connected,
        "the server taking the active DTLS role did not complete a handshake"
    );
    let mut events = vec![];
    engine.drain_events(&mut events);
    assert!(
        !events.iter().any(|e| matches!(
            e,
            MediaEvent::LocalDescription {
                kind: SdpType::Offer,
                ..
            }
        )),
        "the role flip must not trigger a renegotiation"
    );
}
