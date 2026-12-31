//! Fixed Go room.onSimulateScenario parity (SPEC-0077 M06, official SDK simulateScenario differential).
use super::*;
use crate::session::Simulate;
use crate::transport_fallback::IcePreference;

#[test]
fn resume_disconnects_have_independent_windows_and_response_order() {
    for expired in [false, true] {
        let (mut room, now) = room();
        let alice = room.join(params("alice", 16, true), now).unwrap();
        room.take_effects();
        simulate(&mut room, &alice, Simulate::DisconnectSignalOnResume, now);
        simulate(
            &mut room,
            &alice,
            Simulate::DisconnectSignalOnResumeNoMessages,
            now,
        );
        assert!(room.take_effects().is_empty());
        for attempt in 0..5 {
            let mut resume = params("alice", 16, true);
            resume.reconnect = true;
            resume.participant_sid = Some(alice.sid.clone());
            let delay = if expired { 5000 } else { 100 * attempt };
            let joined = room
                .join(resume, now + Duration::from_millis(delay))
                .unwrap();
            assert!(joined.resumed);
            let counters = room.lifecycle_counters();
            assert_eq!(counters.participant_rtc_active, attempt + 1);
            assert_eq!(counters.rtc_labels.active.get(&false), Some(&(attempt + 1)));
            assert!(counters.rtc_labels.success.is_empty());
            let effects = room.take_effects();
            let close = effects
                .iter()
                .position(|e| matches!(e, Effect::CloseSignal { .. }));
            assert_eq!(close.is_some(), !expired && attempt < 4);
            if !expired && attempt < 3 {
                assert_eq!(effects.len(), 1);
            } else {
                let response = effects
                    .iter()
                    .position(|e| {
                        matches!(
                            e,
                            Effect::Signal {
                                event: SignalEvent::Reconnect(_),
                                ..
                            }
                        )
                    })
                    .unwrap();
                assert!(close.is_none_or(|index| index > response));
            }
        }
    }
}

fn simulate(room: &mut Room, joined: &Joined, sim: Simulate, now: Instant) {
    room.handle_request(
        &joined.sid,
        joined.generation,
        SessionRequest::Simulate(sim),
        now,
    );
}

#[test]
fn simulated_speaker_is_bounded_deduplicated_and_cancelled_on_departure() {
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    let bob = room.join(params("bob", 16, true), now).unwrap();
    room.take_effects();
    for seconds in [-1, 0, 61, i32::MAX] {
        simulate(&mut room, &alice, Simulate::SpeakerUpdate { seconds }, now);
        assert!(room.take_effects().is_empty());
    }
    for seconds in [60, 1] {
        simulate(&mut room, &alice, Simulate::SpeakerUpdate { seconds }, now);
        assert_eq!(room.take_effects().is_empty(), seconds == 1);
    }
    assert_eq!(room.simulated_speaker_clears.len(), 1);
    room.remove_participant(&alice.sid, DisconnectReason::Migration, false, now);
    room.take_effects();
    assert!(room.simulated_speaker_clears.is_empty());
    room.tick(now + Duration::from_secs(1));
    assert!(
        !signals_to(&room.take_effects(), &bob.sid)
            .iter()
            .any(|e| matches!(e, SignalEvent::SpeakersChanged(_)))
    );
}

#[test]
fn speaker_update_sends_active_now_and_inactive_after_the_requested_seconds() {
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    let bob = room.join(params("bob", 16, true), now).unwrap();
    room.take_effects();
    simulate(
        &mut room,
        &alice,
        Simulate::SpeakerUpdate { seconds: 3 },
        now,
    );
    let effects = room.take_effects();
    assert!(signals_to(&effects, &alice.sid).iter().any(
        |s| matches!(s, SignalEvent::SpeakersChanged(v) if v.len() == 1 && v[0].sid == alice.sid && v[0].active && v[0].level == 0.9)
    ));
    // SignalSpeakerUpdate suppresses the empty list for an unsubscribed peer.
    assert!(
        !signals_to(&effects, &bob.sid)
            .iter()
            .any(|s| matches!(s, SignalEvent::SpeakersChanged(_)))
    );
    // The inactive update waits for the deadline, and tick schedules it.
    assert!(room.tick(now + Duration::from_secs(1)) <= now + Duration::from_secs(3));
    assert!(
        !signals_to(&room.take_effects(), &alice.sid)
            .iter()
            .any(|s| matches!(s, SignalEvent::SpeakersChanged(_)))
    );
    room.tick(now + Duration::from_secs(3));
    assert!(signals_to(&room.take_effects(), &alice.sid).iter().any(
        |s| matches!(s, SignalEvent::SpeakersChanged(v) if v.len() == 1 && v[0].sid == alice.sid && !v[0].active && v[0].level == 0.0)
    ));
    room.tick(now + Duration::from_secs(4));
    assert!(
        !signals_to(&room.take_effects(), &alice.sid)
            .iter()
            .any(|s| matches!(s, SignalEvent::SpeakersChanged(_))),
        "sent once"
    );
}

#[test]
fn node_failure_and_migration_close_the_participant_without_a_leave() {
    for (sim, reason) in [
        (Simulate::NodeFailure, DisconnectReason::ServerShutdown),
        (Simulate::Migration, DisconnectReason::Migration),
    ] {
        let (mut room, now) = room();
        let alice = room.join(params("alice", 16, true), now).unwrap();
        let bob = room.join(params("bob", 16, true), now).unwrap();
        room.take_effects();
        simulate(&mut room, &alice, sim, now);
        // Alice is not a publisher, so her DISCONNECTED row waits for the batch worker
        // (`room.go:1291`, `:2526`); the close itself is what happens now.
        room.tick(now + Duration::from_secs(3));
        let effects = room.take_effects();
        assert!(
            !signals_to(&effects, &alice.sid)
                .iter()
                .any(|s| matches!(s, SignalEvent::Leave { .. })),
            "no leave to the closed participant"
        );
        assert!(
            effects
                .iter()
                .any(|e| matches!(e, Effect::CloseSignal { to } if *to == alice.sid))
        );
        assert!(signals_to(&effects, &bob.sid).iter().any(|s| matches!(s, SignalEvent::ParticipantUpdate(infos)
            if infos.iter().any(|i| i.sid == alice.sid && i.state == ParticipantState::Disconnected))));
        assert!(
            !room.participants.contains_key(&alice.sid)
                || room.participants[&alice.sid].is_disconnected(),
            "participant is closed"
        );
        assert!(
            signals_to(&effects, &bob.sid)
                .iter()
                .any(|s| matches!(s, SignalEvent::ParticipantUpdate(infos)
            if infos.iter().any(|i| i.sid == alice.sid && i.disconnect_reason == reason))),
            "Go ToDisconnectReason"
        );
        // The client's resume finds no session: full reconnect, as fixed Go.
        let mut resume = params("alice", 16, true);
        resume.reconnect = true;
        resume.participant_sid = Some(alice.sid.clone());
        assert!(
            room.join(resume, now + Duration::from_millis(5))
                .map(|j| !j.resumed)
                .unwrap_or(true)
        );
    }
}

#[test]
fn switch_candidate_protocol_reconfigures_both_pcs_and_remembers_only_an_offered_one() {
    // (kind, preference, inherited) — the default policy runs an ICE/TCP listener without TURN
    // (`transport_fallback: Default::default()`), so TCP is a fallback this node can offer and TLS is not.
    // v1.14.1's `SimulateICEFallback` (`participant.go:2005-2015`) reports only the former; the two rows
    // below used to assert the same inheritance for both, which is what a v1.13.10-shaped arm does.
    // `simulate_ice_fallback.rs` walks the full preference x node-offer matrix.
    for (kind, preference, inherited) in [
        (1, IcePreference::Tcp, true),
        (2, IcePreference::Tls, false),
    ] {
        let (mut room, now) = room();
        let alice = room.join(params("alice", 16, false), now).unwrap();
        let initial = room.take_effects();
        let publisher = transport_of(&initial, &alice.sid, PcRole::Publisher);
        let subscriber = transport_of(&initial, &alice.sid, PcRole::Subscriber);
        simulate(
            &mut room,
            &alice,
            Simulate::SwitchCandidateProtocol(kind),
            now,
        );
        let effects = room.take_effects();
        for transport in [publisher, subscriber] {
            assert!(effects.iter().any(|e| matches!(e, Effect::Media(MediaCommand::SetIcePreference { transport: t, preference: p }) if *t == transport && *p == preference)));
        }
        assert!(effects.iter().any(|e| matches!(e, Effect::Media(MediaCommand::IceRestart { transport }) if *transport == subscriber)));
        // The SDK follows with a reconnect: the resumed session carries the preference only when the
        // simulate arm was allowed to report it.
        let mut resume = params("alice", 16, false);
        resume.reconnect = true;
        resume.participant_sid = Some(alice.sid.clone());
        assert!(
            room.join(resume, now + Duration::from_millis(1))
                .unwrap()
                .resumed
        );
        assert!(signals_to(&room.take_effects(), &alice.sid).iter().any(
            |s| matches!(s, SignalEvent::Reconnect(info) if info.ice_preference == if inherited { preference } else { IcePreference::Any })
        ));
    }
}

#[test]
fn simulated_resume_suppresses_track_end_events_but_counts_pending_failures() {
    for (scenario, ending) in [
        (Simulate::Migration, false),
        (Simulate::NodeFailure, false),
        (Simulate::ServerLeave, true),
    ] {
        let (mut room, now) = room();
        let alice = room.join(params("alice", 17, true), now).unwrap();
        let bob = room.join(params("bob", 17, true), now).unwrap();
        for (owner, viewer) in [(&alice, &bob), (&bob, &alice)] {
            let transport = room.participants[&owner.sid].primary;
            let track = video_owner_track(&mut room, now, owner, transport, TrackKind::Video, true);
            room.subscribe(&viewer.sid, &track, now);
            room.subscription_bound(&viewer.sid, &track, now);
            assert!(room.participants[&viewer.sid].subscriptions[&track].bound);
        }
        room.handle_request(
            &alice.sid,
            alice.generation,
            SessionRequest::AddTrack(add_track("pending", TrackKind::Audio, TrackSource::Microphone)),
            now,
        );
        room.take_effects();
        simulate(&mut room, &alice, scenario, now + Duration::from_secs(1));
        let effects = room.take_effects();
        let commands: Vec<_> = effects.iter().filter_map(|effect| match effect {
            Effect::Media(MediaCommand::UnpublishTrack { .. }) => Some(true),
            Effect::Media(MediaCommand::UnpublishTrackForResume { .. }) => Some(false),
            _ => None,
        }).collect();
        assert_eq!(commands, [ending]);
        let counters = room.lifecycle_counters();
        assert_eq!(counters.participant_rtc_canceled, 0);
        assert_eq!(counters.publish_outcomes.get(&("AUDIO".into(), "failure")), Some(&1));
        assert_eq!(effects.iter().filter(|e| matches!(e,
            Effect::Event(crate::events::EngineEvent::TrackUnpublished { .. })
        )).count(), usize::from(ending));
        assert_eq!(effects.iter().filter(|e| matches!(e,
            Effect::Subscription(event) if matches!(
                event.change, crate::events::SubscriptionChange::Unsubscribed(_)
            )
        )).count(), if ending { 2 } else { 0 });
        assert!(effects.iter().any(|e| matches!(e,
            Effect::Media(MediaCommand::RemoveParticipant(sid)) if sid == &alice.sid
        )));
    }
}
