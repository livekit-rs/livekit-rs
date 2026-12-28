//! Dual-PC `SwitchCandidateProtocol(TLS)` without TURN/TLS: the rejoined session never
//! connects, so every failure reports `ICEConnectionTypeUnknown`.
//!
//! Under the superseded v1.13.10 pin `handleConnectionFailed` took only `isShortLived`, so the
//! fallback needed two failures inside a minute and the *order* of the signal close decided the
//! outcome. v1.14.1 adds `failed` (`transportmanager.go:846`) and the preference override at
//! `:874-877`: a transport that never established a connection type cannot date itself, so with a
//! preference in force the failure is short-lived by definition. The first failure therefore already
//! reaches `getNext`'s fall-through (`lowest` is Unknown too) and returns `ICT_NONE`, and
//! `isTransportReconfigured` blocks a second move — both event orders now end on the same cached
//! value, which is what the two cells below assert. The `signalSourceValid` leg of the second cell is
//! still what keeps a *participant-less* failure from touching anything at all.
use super::*;
use crate::transport_fallback::IcePreference;

fn tls_session(room: &mut Room, now: Instant) -> (Joined, TransportId, TransportId) {
    let key = room.key.clone();
    room.policy
        .transport_fallback
        .remember(&key, &"tls".into(), IcePreference::Tls, now);
    let joined = room.join(params("tls", 16, false), now).unwrap();
    let effects = room.take_effects();
    let publisher = transport_of(&effects, &joined.sid, PcRole::Publisher);
    let subscriber = transport_of(&effects, &joined.sid, PcRole::Subscriber);
    assert!(
        effects.iter().any(|e| matches!(e, Effect::Media(MediaCommand::CreateTransport(spec)) if spec.ice_preference == IcePreference::Tls)),
        "the rejoin starts with the cached TLS preference"
    );
    (joined, publisher, subscriber)
}

fn failed(room: &mut Room, sid: &ParticipantSid, transport: TransportId, now: Instant) {
    room.handle_media_event(
        MediaEvent::TransportFailed {
            recovery_epoch: 0,
            participant: sid.clone(),
            transport,
        },
        now,
    );
}

#[test]
fn both_pcs_fail_before_signal_close_falls_back_to_any_like_go_ict_none() {
    let (mut room, now) = room();
    let (joined, publisher, subscriber) = tls_session(&mut room, now);
    // The SDK pings every few seconds, keeping the signal recent (hasRecentSignalLocked).
    room.handle_request(
        &joined.sid,
        joined.generation,
        SessionRequest::SignalActivity,
        now + Duration::from_secs(10),
    );
    room.take_effects();
    let at = now + Duration::from_millis(15_100);
    failed(&mut room, &joined.sid, subscriber, at);
    let first = room.take_effects();
    assert!(
        signals_to(&first, &joined.sid).iter().any(|s| matches!(
            s,
            SignalEvent::Leave {
                action: LeaveAction::Resume,
                ..
            }
        )),
        "onAnyTransportFailed: leave with resume"
    );
    assert!(
        first
            .iter()
            .any(|e| matches!(e, Effect::CloseSignal { to } if *to == joined.sid))
    );
    assert_eq!(
        room.policy
            .transport_fallback
            .cached(&room.key, &"tls".into(), at),
        IcePreference::Any,
        "the never-connected failure is short by definition, so one is enough"
    );
    // The second PC fails 24 ms later, before the signal close is processed.
    let second = at + Duration::from_millis(24);
    failed(&mut room, &joined.sid, publisher, second);
    assert_eq!(
        room.policy
            .transport_fallback
            .cached(&room.key, &"tls".into(), second),
        IcePreference::Any,
        "isTransportReconfigured blocks a second move on the same restart"
    );
    // HandleSignalSourceClose then closes the never-connected participant.
    room.signal_closed(
        &joined.sid,
        joined.generation,
        second + Duration::from_millis(1),
    );
    assert!(!room.participants.contains_key(&joined.sid));
    // The next join (SDK full reconnect) uses any transport.
    let next = room
        .join(params("tls", 16, false), second + Duration::from_secs(5))
        .unwrap();
    let effects = room.take_effects();
    assert!(effects.iter().any(|e| matches!(e, Effect::Media(MediaCommand::CreateTransport(spec)) if spec.ice_preference == IcePreference::Any)));
    assert_ne!(next.sid, joined.sid);
}

#[test]
fn signal_close_before_second_failure_still_falls_back_once_and_ignores_the_orphan() {
    // Superseded name: `signal_close_before_second_failure_keeps_tls_like_go_stuck_reconnecting`,
    // which recorded the v1.13.10 pair of outcomes (TLS stayed cached because the participant was
    // gone before the second failure). v1.14.1's `failed == Unknown` override
    // (`transportmanager.go:874-877`) moves on the first failure, so the order no longer decides.
    let (mut room, now) = room();
    let (joined, publisher, subscriber) = tls_session(&mut room, now);
    // The SDK pings every few seconds, keeping the signal recent (hasRecentSignalLocked).
    room.handle_request(
        &joined.sid,
        joined.generation,
        SessionRequest::SignalActivity,
        now + Duration::from_secs(10),
    );
    room.take_effects();
    let at = now + Duration::from_millis(15_100);
    failed(&mut room, &joined.sid, subscriber, at);
    room.take_effects();
    assert_eq!(
        room.policy
            .transport_fallback
            .cached(&room.key, &"tls".into(), at),
        IcePreference::Any,
        "the failure that sent the leave already fell back to ICT_NONE"
    );
    // The close of the signal (leave sent, socket closed) is processed first.
    room.signal_closed(
        &joined.sid,
        joined.generation,
        at + Duration::from_millis(3),
    );
    assert!(
        !room.participants.contains_key(&joined.sid),
        "HandleSignalSourceClose closes a participant that never connected"
    );
    failed(
        &mut room,
        &joined.sid,
        publisher,
        at + Duration::from_millis(24),
    );
    assert_eq!(
        room.policy.transport_fallback.cached(
            &room.key,
            &"tls".into(),
            at + Duration::from_millis(24)
        ),
        IcePreference::Any,
        "a failure without a participant changes nothing; the fallback landed with the first one"
    );
    room.join(params("tls", 16, false), at + Duration::from_secs(5))
        .unwrap();
    let effects = room.take_effects();
    assert!(effects.iter().any(|e| matches!(e, Effect::Media(MediaCommand::CreateTransport(spec)) if spec.ice_preference == IcePreference::Any)));
}

#[test]
fn signal_close_after_either_ice_path_connects_preserves_session_before_dtls() {
    for role in [PcRole::Publisher, PcRole::Subscriber] {
        let (mut room, now) = room();
        let (joined, publisher, subscriber) = tls_session(&mut room, now);
        let transport = if role == PcRole::Publisher {
            publisher
        } else {
            subscriber
        };
        room.handle_media_event(
            MediaEvent::IcePath {
                transport,
                connection: crate::transport_fallback::IceConnection::Udp,
                first_connected: Some(now),
            },
            now,
        );
        assert!(!room.participants[&joined.sid].ever_active);
        room.signal_closed(
            &joined.sid,
            joined.generation,
            now + Duration::from_millis(1),
        );
        assert!(!room.participants[&joined.sid].signal_connected);
        let mut request = params("tls", 16, false);
        request.reconnect = true;
        request.participant_sid = Some(joined.sid.clone());
        let resumed = room.join(request, now + Duration::from_millis(2)).unwrap();
        assert!(resumed.resumed);
        assert_eq!(resumed.sid, joined.sid);
    }
}
