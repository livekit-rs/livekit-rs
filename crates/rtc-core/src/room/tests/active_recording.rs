//! `Room.ActiveRecording`, derived where Go derives it: the join check in
//! `pkg/rtc/room.go:485-490`, the rescan in `pkg/rtc/room.go:1441-1455`, and the
//! predicate `pkg/rtc/participant.go:603-606`. The flag is sticky on the way up and
//! is only ever re-read when a recorder departs, so a grant downgrade leaves it set.
//! A restored room starts from the stored value instead of from the derivation, because
//! nothing on the recovery path reads it back (`room.go:295-305` repairs the timeouts and
//! the creation pair only) — see [`a_restored_generation_reports_the_stored_flag`].

use super::*;

fn with_recorder(mut p: JoinParams) -> JoinParams {
    p.grants.video.recorder = true;
    p
}

fn with_egress_kind(mut p: JoinParams) -> JoinParams {
    p.grants.kind = crate::model::ParticipantKind::Egress;
    p
}

fn room_updates(effects: &[Effect], to: &ParticipantSid) -> Vec<RoomInfo> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::Signal {
                to: t,
                event: SignalEvent::RoomUpdate(room),
            } if t == to => Some(room.clone()),
            _ => None,
        })
        .collect()
}

fn joined_room(effects: &[Effect], to: &ParticipantSid) -> RoomInfo {
    effects
        .iter()
        .find_map(|e| match e {
            Effect::Signal {
                to: t,
                event: SignalEvent::Join(join),
            } if t == to => Some(join.room.clone()),
            _ => None,
        })
        .expect("the joiner receives a JoinResponse carrying the room")
}

fn left_room(effects: &[Effect]) -> RoomInfo {
    effects
        .iter()
        .find_map(|e| match e {
            Effect::Event(
                crate::events::EngineEvent::ParticipantLeft { room, .. }
                | crate::events::EngineEvent::ParticipantConnectionAborted { room, .. },
            ) => Some(room.clone()),
            _ => None,
        })
        .expect("a departure reports the room to the engine")
}

#[test]
fn a_recorder_flips_the_flag_and_reaches_the_room_at_once_but_not_its_own_join() {
    for shape in [with_recorder, with_egress_kind] {
        let (mut r, at) = room();
        let viewer = r.join(params("viewer", 17, true), at).unwrap();
        r.take_effects();
        assert!(!r.info().active_recording, "no recorder has arrived yet");

        let rec = r.join(shape(params("recorder", 17, true)), at).unwrap();
        let effects = r.take_effects();
        assert!(r.info().active_recording);
        assert!(
            !joined_room(&effects, &rec.sid).active_recording,
            "the response reads the published snapshot, which the immediate mark cannot have \
             refreshed yet while the join is still in progress — [`join_published_room`] pins \
             the ordering, and this is the shape the oracle serves"
        );
        let pushed = room_updates(&effects, &viewer.sid);
        assert!(
            pushed.iter().any(|room| room.active_recording),
            "Go marks the proxy dirty with immediate=true, so a ready subscriber is \
             told now rather than after the 5 s refresh interval"
        );
        assert!(
            room_updates(&effects, &rec.sid)
                .iter()
                .any(|room| room.active_recording),
            "the recorder was ready before the mark, so the push that carries the flip reaches it \
             too — a moment after the join response that could not"
        );
        r.tick(at + Duration::from_secs(20));
        assert!(
            room_updates(&r.take_effects(), &viewer.sid).is_empty(),
            "the immediate push consumed the pending refresh; nothing is sent twice"
        );
    }
}

#[test]
fn plain_participants_leave_it_false_and_on_the_refresh_interval_only() {
    let (mut r, at) = room();
    let viewer = r.join(params("viewer", 17, true), at).unwrap();
    let late = r.join(params("late", 17, true), at).unwrap();
    let effects = r.take_effects();
    assert!(!r.info().active_recording);
    assert!(!joined_room(&effects, &late.sid).active_recording);
    assert!(
        room_updates(&effects, &viewer.sid).is_empty(),
        "an ordinary join keeps the debounced schedule"
    );
    r.tick(at + Duration::from_secs(20));
    let pushed = room_updates(&r.take_effects(), &viewer.sid);
    assert!(
        pushed.iter().all(|room| !room.active_recording),
        "the debounced count update still says nothing is recording"
    );
}

#[test]
fn a_departing_plain_participant_never_re_reads_the_flag() {
    let (mut r, at) = room();
    let rec = r
        .join(with_recorder(params("recorder", 17, true)), at)
        .unwrap();
    r.take_effects();
    let viewer = r.join(params("viewer", 17, true), at).unwrap();
    r.take_effects();

    r.remove_participant(&viewer.sid, DisconnectReason::ClientInitiated, true, at);
    let effects = r.take_effects();
    assert!(r.info().active_recording);
    assert!(left_room(&effects).active_recording);
    assert!(
        room_updates(&effects, &rec.sid).is_empty(),
        "Go only rescans when the departing participant IsRecorder, so this stays on \
         the interval"
    );
    r.tick(at + Duration::from_secs(20));
    assert!(
        room_updates(&r.take_effects(), &rec.sid)
            .iter()
            .all(|room| room.active_recording)
    );
}

#[test]
fn the_last_recorder_leaving_clears_the_flag_and_pushes_at_once() {
    let (mut r, at) = room();
    let viewer = r.join(params("viewer", 17, true), at).unwrap();
    let rec = r
        .join(with_recorder(params("recorder", 17, true)), at)
        .unwrap();
    r.take_effects();
    assert!(r.info().active_recording);

    r.remove_participant(&rec.sid, DisconnectReason::ClientInitiated, true, at);
    let effects = r.take_effects();
    assert!(!r.info().active_recording);
    assert!(
        !left_room(&effects).active_recording,
        "the departure event carries the room as last published, and for a recorder that publish is the \
         departure's own: the clearing rescan lives in `RemoveParticipant` (`room.go:1441-1455`) and marks \
         with `immediateChange` (`:1457`), which is the one departure whose mark refreshes rather than \
         queues, and the mark is taken before the notice is read (`join.rs:675-676`) -- the order \
         `roommanager.go:621` reaches by doing a store delete (`:616`) first. Reading first answered with \
         the recorder's arrival push, which is the value this row used to expect."
    );
    assert!(
        room_updates(&effects, &viewer.sid)
            .iter()
            .any(|room| !room.active_recording),
        "and the client report on that same departure says it too, so the notice and the push are no \
         longer two different vintages of the flag"
    );
}

#[test]
fn one_recorder_leaving_keeps_the_flag_while_another_remains() {
    let (mut r, at) = room();
    let first = r
        .join(with_recorder(params("first", 17, true)), at)
        .unwrap();
    let second = r
        .join(with_egress_kind(params("second", 17, true)), at)
        .unwrap();
    r.take_effects();
    assert!(r.info().active_recording);

    r.remove_participant(&first.sid, DisconnectReason::ClientInitiated, true, at);
    let effects = r.take_effects();
    assert!(
        r.info().active_recording,
        "the rescan finds the egress participant still recording"
    );
    assert!(
        room_updates(&effects, &second.sid).is_empty(),
        "the value did not change, so nothing is pushed immediately"
    );
    assert!(left_room(&effects).active_recording);
}

#[test]
fn a_downgraded_recorder_leaks_the_flag_exactly_like_go() {
    let (mut r, at) = room();
    let plain = r.join(params("plain", 17, true), at).unwrap();
    let rec = r
        .join(with_recorder(params("recorder", 17, true)), at)
        .unwrap();
    r.take_effects();
    assert!(r.info().active_recording);

    let identity = r.participants[&rec.sid].info.identity.clone();
    let mut permission = r.participants[&rec.sid].info.permission.clone();
    permission.recorder = false;
    r.api_update_participant(
        &identity,
        "",
        "",
        &std::collections::BTreeMap::new(),
        Some(permission),
        at,
    )
    .expect("the grant rewrite is accepted");
    r.take_effects();
    assert!(
        r.info().active_recording,
        "no recompute runs on a permission update; Go has no hook there"
    );

    // The former recorder is no longer one, so its departure does not re-scan either.
    r.remove_participant(&rec.sid, DisconnectReason::ClientInitiated, true, at);
    r.take_effects();
    assert!(
        r.info().active_recording,
        "Go reads IsRecorder from the live grants, so the cleared departure skips the \
         rescan and the flag outlives the recorder"
    );

    // Only a participant that is still a recorder at departure time clears it.
    let egress = r
        .join(with_egress_kind(params("egress", 17, true)), at)
        .unwrap();
    r.take_effects();
    r.remove_participant(&egress.sid, DisconnectReason::ClientInitiated, true, at);
    let effects = r.take_effects();
    assert!(
        !r.info().active_recording,
        "the rescan sees the downgraded participant and nobody else recording"
    );
    assert!(
        room_updates(&effects, &plain.sid)
            .iter()
            .any(|room| !room.active_recording)
    );
}

#[test]
fn a_hidden_recorder_still_counts_as_recording() {
    let (mut r, at) = room();
    let mut p = with_recorder(params("hidden", 17, true));
    p.grants.video.hidden = true;
    let rec = r.join(p, at).unwrap();
    r.take_effects();
    assert!(r.participants[&rec.sid].is_recorder());
    assert!(
        r.info().active_recording,
        "hidden changes the participant count, never the recorder predicate"
    );
    assert_eq!(r.participant_count(), 1);
}

/// A room object rebuilt from the persisted `rooms` hash entry — the path a restarted or
/// drained-and-recovered process takes once the previous generation retired without
/// deleting its record. Go inherits the stored flag: `LoadRoom` hands the whole proto to
/// the allocator, whose merge never assigns `ActiveRecording` (`roomallocator.go:106-131`),
/// and `rtc.NewRoom` repairs only the timeouts and the creation pair (`room.go:295-305`).
/// `updateProto` then recomputes the participant counts alone (`room.go:1610-1640`), so the
/// counts are the new owner's while the flag is still the record's. Witnessed on the pinned
/// tree: `C368BC-RESTORED activeRecording=true numParticipants=0 numPublishers=0`.
#[test]
fn a_restored_generation_reports_the_stored_flag() {
    let at = Instant::now();
    let key = RoomKey::new(ProjectId::local(), "r1");
    let mut room = Room::from_bootstrap(
        key,
        Arc::new(test_policy()),
        Arc::new(EchoData),
        &Default::default(),
        at,
        RoomInfo {
            sid: RoomSid("RM_restored".into()),
            name: RoomName("r1".into()),
            empty_timeout_s: 300,
            departure_timeout_s: 20,
            max_participants: 0,
            creation_time_s: 1_700_000_000,
            creation_time_ms: 1_700_000_000_000,
            metadata: String::new(),
            num_participants: 7,
            num_publishers: 5,
            active_recording: true,
            enabled_codecs: vec![],
            version: TimedVersion::default(),
            turn_password: "restored".into(),
        },
    )
    .unwrap();

    // Recovery itself changes nothing but the counts.
    let info = room.info();
    assert!(
        info.active_recording,
        "the recorder of the retired generation never departed, so its flag survives"
    );
    assert_eq!(info.num_participants, 0);
    assert_eq!(info.num_publishers, 0);
    assert_eq!(room.participant_count(), 0);

    let started = room.take_effects();
    let reported = started
        .iter()
        .find_map(|e| match e {
            Effect::Event(crate::events::EngineEvent::RoomStarted { room }) => Some(room.clone()),
            _ => None,
        })
        .expect("the restored generation reports its room");
    assert!(
        reported.active_recording,
        "the object a `room_started` webhook payload is built from (`webhook/events.rs:36`) \
         carries it too"
    );

    // The first status report to a joiner is the same stored value, not a re-derivation:
    // `room.go:485-490` only ever sets the flag, and a plain participant triggers nothing.
    let viewer = room.join(params("viewer", 17, true), at).unwrap();
    let effects = room.take_effects();
    assert!(joined_room(&effects, &viewer.sid).active_recording);
    room.remove_participant(&viewer.sid, DisconnectReason::ClientInitiated, true, at);
    let effects = room.take_effects();
    assert!(
        room.info().active_recording,
        "a plain departure never re-reads the flag, so an empty restored room keeps it"
    );
    assert!(left_room(&effects).active_recording);

    // It clears on the first recorder departure, exactly like a locally-derived flag:
    // `room.go:1441-1455` rescans the participants left after the removal and finds none.
    let rec = room
        .join(with_recorder(params("recorder", 17, true)), at)
        .unwrap();
    room.take_effects();
    room.remove_participant(&rec.sid, DisconnectReason::ClientInitiated, true, at);
    let effects = room.take_effects();
    assert!(
        !room.info().active_recording,
        "the departing recorder is the first read of the flag since the record was restored"
    );
    assert!(
        room_updates(&effects, &rec.sid)
            .iter()
            .all(|room| !room.active_recording),
        "and no report on the way out still claims the room is recording"
    );
    assert!(
        !left_room(&effects).active_recording,
        "and the engine notice agrees with it. This was the exception, and on the restored room it was \
         the most visible kind of exception: the cache this departure reads was the seed carrying the \
         stored flag (`protoproxy.go:55`), because a recorder arriving while the flag is already set \
         publishes nothing (`room.go:485-490`), so reading before marking announced a room still \
         recording. The recorder's departure is the `immediateChange` case (`room.go:1441-1457`) and the \
         mark now precedes the read (`join.rs:675-676`), so its own flush is what the notice carries."
    );
}

#[test]
fn recorder_disconnect_and_room_finish_keep_distinct_close_reasons() {
    use crate::events::{EngineEvent, RoomEndReason as End};
    use crate::model::DisconnectReason as Disconnect;

    for (end, expected) in [
        (End::Unknown, Disconnect::Unknown),
        (End::OpenFailed, Disconnect::Unknown),
        (End::IdleTimeout, Disconnect::RoomClosed),
        (End::Superseded, Disconnect::RoomClosed),
        (End::ApiDelete, Disconnect::RoomDeleted),
        (End::ServerShutdown, Disconnect::ServerShutdown),
    ] {
        let (mut r, at) = room();
        let recorder = r
            .join(with_egress_kind(params("recorder", 17, true)), at)
            .unwrap();
        let transport = transport_of(&r.take_effects(), &recorder.sid, PcRole::Single);
        r.handle_media_event(
            MediaEvent::TransportConnected {
                participant: recorder.sid,
                transport,
            },
            at,
        );
        r.join(params("pending", 17, true), at).unwrap();
        r.take_effects();
        r.close(end, at);
        let effects = r.take_effects();
        let mut departures = Vec::new();
        for effect in &effects {
            let (active, participant, reason) = match effect {
                Effect::Event(EngineEvent::ParticipantLeft {
                    participant,
                    reason,
                    ..
                }) => (true, participant, reason),
                Effect::Event(EngineEvent::ParticipantConnectionAborted {
                    participant,
                    reason,
                    ..
                }) => (false, participant, reason),
                _ => continue,
            };
            assert_eq!(*reason, expected, "{end:?}");
            assert_eq!(participant.disconnect_reason, expected, "{end:?}");
            departures.push(active);
        }
        departures.sort_unstable();
        assert_eq!(departures, [false, true]);
        assert!(effects.iter().any(|effect| matches!(
            effect,
            Effect::Event(EngineEvent::RoomFinished { reason, .. }) if *reason == end
        )));
    }
}
