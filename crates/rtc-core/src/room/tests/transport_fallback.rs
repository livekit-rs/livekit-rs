use super::*;
use crate::transport_fallback::{IceConnection, IcePreference};
#[test]
fn actual_room_failure_sets_both_pc_preferences_and_resume_uses_owner_cache_before_signaling() {
    let (mut room, now) = room();
    let joined = room.join(params("fallback", 16, false), now).unwrap();
    let initial = room.take_effects();
    let publisher = transport_of(&initial, &joined.sid, PcRole::Publisher);
    let subscriber = transport_of(&initial, &joined.sid, PcRole::Subscriber);
    for transport in [publisher, subscriber] {
        room.handle_media_event(
            MediaEvent::IcePath {
                transport,
                connection: IceConnection::Udp,
                first_connected: Some(now),
            },
            now,
        );
    }
    room.handle_media_event(
        MediaEvent::TransportFailed {
            recovery_epoch: 0,
            participant: joined.sid.clone(),
            transport: publisher,
        },
        now,
    );
    let effects = room.take_effects();
    for transport in [publisher, subscriber] {
        assert!(effects.iter().any(|effect|matches!(effect,Effect::Media(MediaCommand::SetIcePreference{transport:actual,preference:IcePreference::Tcp}) if *actual==transport)),"both native PCs must receive TCP preference");
    }
    assert!(
        signals_to(&effects, &joined.sid)
            .iter()
            .any(|signal| matches!(
                signal,
                SignalEvent::Leave {
                    action: LeaveAction::Resume,
                    ..
                }
            ))
    );
    let mut resume = params("fallback", 16, false);
    resume.reconnect = true;
    resume.participant_sid = Some(joined.sid.clone());
    let resumed = room.join(resume, now + Duration::from_millis(1)).unwrap();
    assert!(resumed.resumed);
    assert!(signals_to(&room.take_effects(),&joined.sid).iter().any(|signal|matches!(signal,SignalEvent::Reconnect(info) if info.ice_preference==IcePreference::Tcp)));
    let policy = room.policy.clone();
    let key = room.key.clone();
    drop(room);
    let mut replacement = Room::new(
        key,
        policy,
        Arc::new(EchoData),
        &Default::default(),
        now + Duration::from_secs(1),
    );
    let fresh = replacement
        .join(params("fallback", 16, false), now + Duration::from_secs(1))
        .unwrap();
    let effects = replacement.take_effects();
    assert!(signals_to(&effects, &fresh.sid).iter().any(
        |signal| matches!(signal,SignalEvent::Join(info) if info.ice_preference==IcePreference::Tcp)
    ));
    assert!(
        effects
            .iter()
            .filter_map(|effect| match effect {
                Effect::Media(MediaCommand::CreateTransport(spec)) => Some(spec),
                _ => None,
            })
            .all(|spec| spec.ice_preference == IcePreference::Tcp),
        "cached preference is applied before the first native offer"
    );
}
#[test]
fn actual_room_disabled_fallback_or_stale_signal_does_not_change_native_candidates() {
    for (enabled, age) in [(false, 0u64), (true, 15)] {
        let (mut room, now) = room();
        Arc::make_mut(&mut room.policy).transport_fallback.allow_tcp = enabled;
        let joined = room.join(params("no-fallback", 16, true), now).unwrap();
        let transport = transport_of(&room.take_effects(), &joined.sid, PcRole::Single);
        room.handle_media_event(
            MediaEvent::IcePath {
                transport,
                connection: IceConnection::Udp,
                first_connected: Some(now),
            },
            now,
        );
        room.handle_media_event(
            MediaEvent::TransportFailed {
                recovery_epoch: 0,
                participant: joined.sid.clone(),
                transport,
            },
            now + Duration::from_secs(age),
        );
        assert!(!room.take_effects().iter().any(|effect| matches!(
            effect,
            Effect::Media(MediaCommand::SetIcePreference {
                preference: IcePreference::Tcp | IcePreference::Tls,
                ..
            })
        )));
        assert_eq!(
            room.participants[&joined.sid].fallback.preference,
            IcePreference::Any
        );
    }
}

#[test]
fn client_short_failure_is_reflected_in_the_same_resume_response() {
    for reason in [2, 3] {
        let (mut room, now) = room();
        let joined = room.join(params("client-short", 16, false), now).unwrap();
        let initial = room.take_effects();
        for role in [PcRole::Publisher, PcRole::Subscriber] {
            let transport = transport_of(&initial, &joined.sid, role);
            room.handle_media_event(
                MediaEvent::IcePath {
                    transport,
                    connection: IceConnection::Udp,
                    first_connected: Some(now),
                },
                now,
            );
        }
        room.take_effects();
        let mut request = params("client-short", 16, false);
        request.reconnect = true;
        request.participant_sid = Some(joined.sid.clone());
        request.reconnect_reason = reason;
        assert!(
            room.join(request, now + Duration::from_secs(1))
                .unwrap()
                .resumed
        );
        let effects = room.take_effects();
        assert!(signals_to(&effects, &joined.sid).iter().any(|event| matches!(
            event, SignalEvent::Reconnect(info) if info.ice_preference == IcePreference::Tcp
        )));
        let preferences = effects
            .iter()
            .filter_map(|effect| match effect {
                Effect::Media(MediaCommand::SetIcePreference { preference, .. }) => {
                    Some(*preference)
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        assert!(
            preferences.contains(&IcePreference::Tcp),
            "actual client failure callback must run"
        );
        assert_eq!(
            preferences.last(),
            Some(&IcePreference::Tcp),
            "the ICE restart must keep the newly learned preference"
        );
    }
}

#[test]
fn decoded_activity_has_no_rtt_side_effect_and_requires_current_owner_generation() {
    let (mut room, now) = room();
    let joined = room.join(params("activity-only", 16, false), now).unwrap();
    room.take_effects();
    room.handle_request(
        &joined.sid,
        joined.generation,
        SessionRequest::SignalRtt(73),
        now,
    );
    room.take_effects();
    let seen = now + Duration::from_secs(3);
    room.handle_request(
        &joined.sid,
        joined.generation,
        SessionRequest::SignalActivity,
        seen,
    );
    assert_eq!(room.participants[&joined.sid].fallback.last_signal, seen);
    assert_eq!(room.participants[&joined.sid].signal_rtt_ms, 73);
    assert!(
        room.take_effects().is_empty(),
        "activity alone cannot manufacture RTT/native transport work"
    );
    room.handle_request(
        &joined.sid,
        SessionGeneration(joined.generation.0.wrapping_add(1)),
        SessionRequest::SignalActivity,
        seen + Duration::from_secs(1),
    );
    assert_eq!(
        room.participants[&joined.sid].fallback.last_signal, seen,
        "mismatched generation cannot refresh a current owner"
    );
    assert_eq!(room.participants[&joined.sid].signal_rtt_ms, 73);
}

#[test]
fn dual_pc_resume_rejects_queued_old_epoch_failures_but_keeps_new_epoch_failure_real() {
    let (mut room, now) = room();
    let joined = room.join(params("dual-epoch", 16, false), now).unwrap();
    let effects = room.take_effects();
    let publisher = transport_of(&effects, &joined.sid, PcRole::Publisher);
    let subscriber = transport_of(&effects, &joined.sid, PcRole::Subscriber);
    for transport in [publisher, subscriber] {
        room.handle_media_event(
            MediaEvent::IcePath {
                transport,
                connection: IceConnection::Udp,
                first_connected: Some(now),
            },
            now,
        );
    }
    room.handle_media_event(
        MediaEvent::TransportFailed {
            participant: joined.sid.clone(),
            transport: subscriber,
            recovery_epoch: 0,
        },
        now,
    );
    assert!(
        signals_to(&room.take_effects(), &joined.sid)
            .iter()
            .any(|e| matches!(
                e,
                SignalEvent::Leave {
                    action: LeaveAction::Resume,
                    ..
                }
            ))
    );
    let mut resume = params("dual-epoch", 16, false);
    resume.reconnect = true;
    resume.participant_sid = Some(joined.sid.clone());
    assert!(
        room.join(resume, now + Duration::from_millis(1))
            .unwrap()
            .resumed
    );
    let effects = room.take_effects();
    assert!(effects.iter().any(|e| matches!(e, Effect::Media(MediaCommand::BeginTransportRecovery { participant, recovery_epoch: 1 }) if participant == &joined.sid)));
    for transport in [publisher, subscriber] {
        room.handle_media_event(
            MediaEvent::TransportFailed {
                participant: joined.sid.clone(),
                transport,
                recovery_epoch: 0,
            },
            now + Duration::from_millis(8),
        );
        room.handle_media_event(
            MediaEvent::IceTcpConnectTimedOut {
                participant: joined.sid.clone(),
                transport,
                recovery_epoch: 0,
            },
            now + Duration::from_millis(8),
        );
    }
    room.handle_media_event(
        MediaEvent::NegotiationFailed {
            participant: joined.sid.clone(),
            recovery_epoch: 0,
        },
        now + Duration::from_millis(8),
    );
    assert!(
        room.take_effects().is_empty(),
        "queued old epoch cannot trigger second Resume, reset TCP policy or full reconnect"
    );
    assert_eq!(
        room.participants[&joined.sid].fallback.preference,
        IcePreference::Tcp
    );
    room.handle_media_event(
        MediaEvent::TransportFailed {
            participant: joined.sid.clone(),
            transport: publisher,
            recovery_epoch: 1,
        },
        now + Duration::from_secs(1),
    );
    assert!(
        signals_to(&room.take_effects(), &joined.sid)
            .iter()
            .any(|e| matches!(
                e,
                SignalEvent::Leave {
                    action: LeaveAction::Resume,
                    ..
                }
            )),
        "new epoch failure is never time-window deduplicated"
    );
}

#[test]
fn an_answer_seeds_the_signaling_rtt_and_the_last_writer_wins() {
    // Go's second writer: `HandleAnswer` stamps the join-to-answer cost
    // (`participant.go:1431-1432`). Neither writer has an ordering rule, so the pair is last-writer-wins
    // and a *smaller* later ping must be able to replace a larger cost.
    let (mut room, now) = room();
    let joined = room
        .join(params("answer-seed", 16, false), now)
        .expect("join");
    room.take_effects();
    room.handle_request(
        &joined.sid,
        joined.generation,
        SessionRequest::Answer {
            sdp: "v=0\r\n".into(),
            id: 1,
        },
        now + Duration::from_millis(400),
    );
    let effects = room.take_effects();
    let seed_at = effects
        .iter()
        .position(|effect| matches!(effect,Effect::Media(MediaCommand::SetSignalingRtt{participant,rtt_ms:400}) if *participant == joined.sid))
        .expect("the seed must fan out to the native PCs like Go's SetSignalingRTT");
    let answer_at = effects
        .iter()
        .position(|effect| {
            matches!(
                effect,
                Effect::Media(MediaCommand::RemoteDescription {
                    kind: SdpType::Answer,
                    ..
                })
            )
        })
        .expect("the answer still reaches the transport manager");
    assert!(
        seed_at < answer_at,
        "Go stamps before `TransportManager.HandleAnswer` (`participant.go:1431-1433`), so the description must never be set on a PC holding the previous value"
    );
    assert_eq!(room.participants[&joined.sid].signal_rtt_ms, 400);
    room.handle_request(
        &joined.sid,
        joined.generation,
        SessionRequest::SignalRtt(30),
        now + Duration::from_millis(500),
    );
    assert_eq!(
        room.participants[&joined.sid].signal_rtt_ms, 30,
        "a plain ping store (`signalhandler.go:131-133`) still overwrites a larger answer cost"
    );
    room.handle_request(
        &joined.sid,
        joined.generation,
        SessionRequest::Answer {
            sdp: "v=0\r\n".into(),
            id: 2,
        },
        now + Duration::from_millis(600),
    );
    assert_eq!(
        room.participants[&joined.sid].signal_rtt_ms, 600,
        "no max() exists on either side, so a renegotiation answer rewrites the value upward too"
    );
}

#[test]
fn a_resumed_answer_keeps_the_participant_connection_clock() {
    let (mut room, now) = room();
    let joined = room
        .join(params("answer-resume", 16, false), now)
        .expect("join");
    room.take_effects();
    let resumed_at = now + Duration::from_secs(30);
    let mut resume = params("answer-resume", 16, false);
    resume.reconnect = true;
    resume.participant_sid = Some(joined.sid.clone());
    let resumed = room.join(resume, resumed_at).expect("resume");
    room.take_effects();
    room.handle_request(
        &resumed.sid,
        resumed.generation,
        SessionRequest::Answer {
            sdp: "v=0\r\n".into(),
            id: 1,
        },
        resumed_at + Duration::from_millis(120),
    );
    assert_eq!(
        room.participants[&resumed.sid].signal_rtt_ms, 30_120,
        "Go ResumeParticipant keeps the original ConnectedAt"
    );
}

#[test]
fn a_node_without_an_ice_tcp_listener_never_steps_the_ladder_onto_tcp() {
    // Go `canUseICETCP` reads the mux listener, not the client (`transportmanager.go:1136`), and the
    // listener exists only when `rtc.tcp_port` is nonzero. On such a node the client still advertises
    // ICE/TCP support, so without the clause the ladder would prefer a transport this node cannot
    // serve; TURN/TLS has to stay reachable because the clause gates only the TCP step.
    for (turns, expected) in [(false, IcePreference::Any), (true, IcePreference::Tls)] {
        let (mut room, now) = room();
        let policy = Arc::make_mut(&mut room.policy);
        policy.transport_fallback.node_tcp = false;
        policy.transport_fallback.turns_enabled = turns;
        let joined = room.join(params("no-tcp", 16, false), now).unwrap();
        let initial = room.take_effects();
        let publisher = transport_of(&initial, &joined.sid, PcRole::Publisher);
        let subscriber = transport_of(&initial, &joined.sid, PcRole::Subscriber);
        for transport in [publisher, subscriber] {
            room.handle_media_event(
                MediaEvent::IcePath {
                    transport,
                    connection: IceConnection::Udp,
                    first_connected: Some(now),
                },
                now,
            );
        }
        room.take_effects();
        room.handle_media_event(
            MediaEvent::TransportFailed {
                recovery_epoch: 0,
                participant: joined.sid.clone(),
                transport: publisher,
            },
            now,
        );
        let applied: Vec<IcePreference> = room
            .take_effects()
            .iter()
            .filter_map(|effect| match effect {
                Effect::Media(MediaCommand::SetIcePreference { preference, .. }) => {
                    Some(*preference)
                }
                _ => None,
            })
            .collect();
        assert!(
            !applied.contains(&IcePreference::Tcp),
            "turns {turns}: TCP must not be configured on a node that cannot serve it"
        );
        assert_eq!(
            room.participants[&joined.sid].fallback.preference, expected,
            "turns {turns}"
        );
        if turns {
            assert!(
                !applied.is_empty() && applied.iter().all(|p| *p == IcePreference::Tls),
                "the TURN/TLS fallback must survive the narrowed TCP step"
            );
        }
    }
}

#[test]
fn client_candidate_preference_seeds_both_pcs_and_suppresses_fast_publish() {
    // Go lowers the request (`roommanager.go:1261-1270`), resolves it against the cache
    // (`:1246-1258`) and applies the result to both peer connections
    // (`transportmanager.go:962-967`), while `createJoinResponseLocked` (`room.go:1090-1118`)
    // withholds fast publish whenever either preference is not `ICT_NONE`. The participant keeps the
    // raw value (`roommanager.go:567`), which is what a later resume falls back to.
    for (want, turns, expected) in [
        (IcePreference::Any, false, IcePreference::Any),
        (IcePreference::Tcp, false, IcePreference::Tcp),
        (IcePreference::Tls, false, IcePreference::Tcp),
        (IcePreference::Tls, true, IcePreference::Tls),
    ] {
        let (mut room, now) = room();
        let policy = Arc::make_mut(&mut room.policy);
        policy.transport_fallback.turns_enabled = turns;
        let mut request = params("pref", 16, false);
        request.grants.video.can_publish = Some(true);
        request.candidate_protocol = want;
        let joined = room.join(request, now).unwrap();
        let effects = room.take_effects();
        let specs: Vec<_> = effects
            .iter()
            .filter_map(|effect| match effect {
                Effect::Media(MediaCommand::CreateTransport(spec))
                    if spec.participant == joined.sid =>
                {
                    Some(spec)
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            specs.len(),
            2,
            "a protocol-16 join is publisher plus subscriber"
        );
        assert!(
            specs.iter().all(|spec| spec.ice_preference == expected),
            "both PCs are configured with the resolved preference for {want:?}"
        );
        let events = signals_to(&effects, &joined.sid);
        let join = events
            .iter()
            .find_map(|event| match event {
                SignalEvent::Join(info) => Some(info),
                _ => None,
            })
            .expect("join response");
        assert_eq!(join.ice_preference, expected);
        assert_eq!(
            join.fast_publish,
            expected == IcePreference::Any,
            "a preference in force cannot fast-publish ahead of the answer that carries it"
        );
        assert_eq!(
            room.participants[&joined.sid].candidate_protocol, want,
            "the stored join value is the raw request, never the lowered one"
        );
    }
}

#[test]
fn resume_preference_follows_the_request_and_otherwise_the_join_value() {
    // Go `resumeICE` (`roommanager.go:1240-1243`) = `getIceConfig(cache,
    // resumeCandidateProtocol(supported(requested), joined))`. A resume that omits the preference
    // keeps the one the participant joined with; a resume that names one wins even when it is
    // weaker; and an unsupported name is lowered *before* the merge, so it cannot resurrect a
    // preference the node stopped offering.
    use crate::transport_fallback::IcePreference::{Any, Tcp, Tls};
    for (joined_with, requested, turns, expected) in [
        (Tls, Any, true, Tls),
        (Tls, Any, false, Tcp),
        (Tcp, Tls, true, Tls),
        (Tls, Tcp, true, Tcp),
        (Tcp, Tls, false, Tcp),
    ] {
        let (mut room, now) = room();
        let policy = Arc::make_mut(&mut room.policy);
        policy.transport_fallback.turns_enabled = turns;
        let mut first = params("resume-pref", 16, false);
        first.candidate_protocol = joined_with;
        let joined = room.join(first, now).unwrap();
        room.take_effects();
        let mut resume = params("resume-pref", 16, false);
        resume.reconnect = true;
        resume.participant_sid = Some(joined.sid.clone());
        resume.candidate_protocol = requested;
        assert!(
            room.join(resume, now + Duration::from_millis(1))
                .unwrap()
                .resumed
        );
        let effects = room.take_effects();
        let events = signals_to(&effects, &joined.sid);
        let info = events
            .iter()
            .find_map(|event| match event {
                SignalEvent::Reconnect(info) => Some(info),
                _ => None,
            })
            .expect("resume answers with one ICE preference");
        assert_eq!(
            info.ice_preference, expected,
            "joined {joined_with:?} requested {requested:?} turns {turns}"
        );
        assert!(
            !effects.iter().any(|effect| matches!(
                effect,
                Effect::Media(MediaCommand::CreateTransport(spec)) if spec.participant == joined.sid
            )),
            "a resume restarts ICE on the existing peer connections instead of recreating them"
        );
        assert_eq!(
            room.participants[&joined.sid].fallback.preference, expected,
            "the transport state carries the preference the client was told"
        );
        assert_eq!(
            room.participants[&joined.sid].candidate_protocol, joined_with,
            "a resume never rewrites the value the participant joined with"
        );
    }
}

#[test]
fn unsupported_client_preference_still_reaches_a_stronger_learned_cache() {
    // Go `getIceConfig` compares the *lowered* client value with `<=` against the cached row
    // learned TCP fallback survives the join unchanged and still configures both PCs.
    let (mut room, now) = room();
    let key = room.key.clone();
    let policy = room.policy.clone();
    policy
        .transport_fallback
        .remember(&key, &Identity::from("pref"), IcePreference::Tcp, now);
    let mut request = params("pref", 16, false);
    request.candidate_protocol = IcePreference::Tls;
    let joined = room.join(request, now).unwrap();
    let effects = room.take_effects();
    let events = signals_to(&effects, &joined.sid);
    let join = events
        .iter()
        .find_map(|event| match event {
            SignalEvent::Join(info) => Some(info),
            _ => None,
        })
        .expect("join response");
    assert_eq!(
        join.ice_preference,
        IcePreference::Tcp,
        "the cache is stronger than what the request could be lowered to"
    );
    assert!(!join.fast_publish);
    assert_eq!(
        room.participants[&joined.sid].candidate_protocol,
        IcePreference::Tls,
        "the raw TLS request is kept for a later resume even though it was not honoured"
    );
}

#[test]
fn an_unparsable_answer_still_seeds_the_signaling_cost() {
    // Go drops the parse error (`participant.go:1425`: `answer, answerId, _ := ...`), so a description the
    // transport will reject still rewrites the signaling RTT before `HandleAnswer` runs.
    let (mut room, now) = room();
    let joined = room
        .join(params("answer-garbage", 16, false), now)
        .expect("join");
    room.take_effects();
    room.handle_request(
        &joined.sid,
        joined.generation,
        SessionRequest::Answer {
            sdp: String::new(),
            id: 7,
        },
        now + Duration::from_millis(250),
    );
    assert_eq!(room.participants[&joined.sid].signal_rtt_ms, 250);
    assert!(room.take_effects().iter().any(|effect| matches!(
        effect,
        Effect::Media(MediaCommand::SetSignalingRtt{participant,rtt_ms:250}) if *participant == joined.sid
    )));
}

#[test]
fn an_answer_for_a_session_without_a_subscriber_pc_still_seeds() {
    // The stamp sits above the transport lookup in Go, so a single-PC session — whose answer has no
    // subscriber PC to reach — is still measured. Seeding inside the dispatch branch silently loses it.
    let (mut room, now) = room();
    let joined = room
        .join(params("answer-single", 16, true), now)
        .expect("join");
    room.take_effects();
    room.handle_request(
        &joined.sid,
        joined.generation,
        SessionRequest::Answer {
            sdp: "v=0\r\n".into(),
            id: 3,
        },
        now + Duration::from_millis(250),
    );
    assert_eq!(
        room.participants[&joined.sid].signal_rtt_ms, 250,
        "the answer cost is a participant-level measurement"
    );
    assert!(room.take_effects().iter().any(|effect| matches!(
        effect,
        Effect::Media(MediaCommand::SetSignalingRtt{participant,rtt_ms:250}) if *participant == joined.sid
    )));
}

#[test]
fn the_seed_measures_from_the_participant_instant_not_the_admission() {
    // Go stamps `connectedAt` inside `NewParticipant` (`participant.go:413`), which runs when the room
    // actor handles the join. Rust additionally keeps the earlier owner-service admission instant
    // (`session_started_at`), and only the participant instant may feed the answer cost.
    let (mut room, admitted) = room();
    let actor_now = admitted + Duration::from_secs(2);
    let joined = room
        .join_with_session_start(params("answer-admission", 16, false), actor_now, admitted)
        .expect("join");
    room.take_effects();
    room.handle_request(
        &joined.sid,
        joined.generation,
        SessionRequest::Answer {
            sdp: "v=0\r\n".into(),
            id: 1,
        },
        actor_now + Duration::from_millis(150),
    );
    assert_eq!(
        room.participants[&joined.sid].signal_rtt_ms, 150,
        "queue and allocation delay before the participant exists is not signaling cost"
    );
}

#[test]
fn a_late_answer_closes_the_tcp_step_that_an_early_answer_opens() {
    // The seed is not cosmetic: `canUseICETCP` compares it against
    // `rtc.tcp_fallback_rtt_threshold` (`transportmanager.go:1139`), so the answer timing decides whether
    // a later failure may step onto TCP at all.
    for (answer_ms, expected) in [(199u64, IcePreference::Tcp), (200, IcePreference::Any)] {
        let (mut room, now) = room();
        Arc::make_mut(&mut room.policy)
            .transport_fallback
            .rtt_threshold_ms = 200;
        let joined = room
            .join(params("answer-threshold", 16, false), now)
            .expect("join");
        let initial = room.take_effects();
        let publisher = transport_of(&initial, &joined.sid, PcRole::Publisher);
        let subscriber = transport_of(&initial, &joined.sid, PcRole::Subscriber);
        for transport in [publisher, subscriber] {
            room.handle_media_event(
                MediaEvent::IcePath {
                    transport,
                    connection: IceConnection::Udp,
                    first_connected: Some(now),
                },
                now,
            );
        }
        room.take_effects();
        room.handle_request(
            &joined.sid,
            joined.generation,
            SessionRequest::Answer {
                sdp: "v=0\r\n".into(),
                id: 1,
            },
            now + Duration::from_millis(answer_ms),
        );
        room.take_effects();
        room.handle_media_event(
            MediaEvent::TransportFailed {
                recovery_epoch: 0,
                participant: joined.sid.clone(),
                transport: publisher,
            },
            now + Duration::from_millis(answer_ms + 1),
        );
        assert_eq!(
            room.participants[&joined.sid].fallback.preference, expected,
            "answer at {answer_ms} ms against a 200 ms threshold"
        );
        let applied: Vec<IcePreference> = room
            .take_effects()
            .iter()
            .filter_map(|effect| match effect {
                Effect::Media(MediaCommand::SetIcePreference { preference, .. }) => {
                    Some(*preference)
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            applied.contains(&IcePreference::Tcp),
            expected == IcePreference::Tcp,
            "the native PCs must follow the ladder decision, got {applied:?}"
        );
    }
}

#[test]
fn an_answer_at_the_join_instant_resets_a_value_a_ping_seeded() {
    // Only the ping is guarded (`signalhandler.go:132`: `if msg.PingReq.Rtt > 0`); the answer arm stamps
    // unconditionally (`participant.go:1431`), so a same-instant answer writes the value back to zero and
    // reopens the TCP step. Reusing the ping's guard on the answer is a real bug, not a style choice.
    let (mut room, now) = room();
    let joined = room
        .join(params("answer-zero", 16, false), now)
        .expect("join");
    room.take_effects();
    room.handle_request(
        &joined.sid,
        joined.generation,
        SessionRequest::SignalRtt(250),
        now,
    );
    assert_eq!(room.participants[&joined.sid].signal_rtt_ms, 250);
    room.handle_request(
        &joined.sid,
        joined.generation,
        SessionRequest::Answer {
            sdp: "v=0\r\n".into(),
            id: 1,
        },
        now,
    );
    assert_eq!(
        room.participants[&joined.sid].signal_rtt_ms, 0,
        "a zero-cost answer is still an answer: Go stores the measured value, guard or no guard"
    );
    assert!(room.take_effects().iter().any(|effect| matches!(
        effect,
        Effect::Media(MediaCommand::SetSignalingRtt{participant,rtt_ms:0}) if *participant == joined.sid
    )));
}
