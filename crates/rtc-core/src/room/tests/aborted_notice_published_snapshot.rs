//! The `room` object inside a departure notice is the room **as last published**, not the room as it
//! reads once the departure has been carried out. Go reaches that object from one line: the participant's
//! close callback takes `proto := room.ToProto()` (`pkg/service/roommanager.go:621`) and hands that same
//! message to `Telemetry.ParticipantLeft` (`:623`), which only then decides between
//! `participant_connection_aborted` and `participant_leave` (`pkg/telemetry/events.go:214-220`).
//! `ToProto()` is `protoProxy.Get()` (`pkg/rtc/room.go:324-326`): a clone of the cached message
//! (`pkg/utils/protoproxy.go:86-90`) and never a fresh derive.
//!
//! What makes the notice stale rather than wrong is the ordering around it. The work that would change
//! the counts -- `RemoveParticipant`, which drops the member from the map, recomputes the derived fields
//! (`room.go:1589-1606`) and marks the proxy dirty -- is scheduled as its own goroutine by the
//! DISCONNECTED branch of the state handler (`room.go:1288`), so it has not run when the callback reads.
//! And an ordinary departure marks the proxy dirty with `immediateChange` left false
//! (`room.go:1437-1457`), a flag only an active-recording flip sets, so the mark does not republish
//! either unless the five-second window had already run out (`protoproxy.go:62-80`). The member who just
//! left is therefore still counted by the notice for the room they left, whenever a publish counted them.
//!
//! This is the fifth reader of the same snapshot, after the join response (`join.rs:226`), the resume
//! (`join.rs:441`), the durable room record (`room_task.rs:1398`) and the close notice
//! ([`finished_room_published_snapshot`]); the departure path is the one that module deliberately left
//! open. `Room::info()` still answers for the room update pushed to clients and for the publish itself --
//! `refresh_room_update` rebuilds the cache from it (`mod.rs:578-587`) -- so these rows pin when the
//! cache moves, not what the count means.

use super::*;

fn leave(r: &mut Room, p: &Joined, at: Instant) -> Vec<Effect> {
    r.handle_request(
        &p.sid,
        p.generation,
        SessionRequest::Leave {
            reason: DisconnectReason::ClientInitiated,
        },
        at,
    );
    r.take_effects()
}

fn connect_capture(r: &mut Room, p: &Joined, at: Instant) {
    let transport = transport_of(&r.take_effects(), &p.sid, PcRole::Single);
    r.handle_media_event(
        MediaEvent::TransportConnected {
            participant: p.sid.clone(),
            transport,
        },
        at,
    );
    r.take_effects();
}

fn with_recorder(mut p: JoinParams) -> JoinParams {
    p.grants.video.recorder = true;
    p
}

/// The one notice a departure produces, with its event named so that a row cannot silently move from
/// the aborted branch to the left branch (or the reverse) and still pass.
fn departure(effects: &[Effect]) -> (&'static str, RoomInfo, ParticipantInfo) {
    let mut found = effects.iter().filter_map(|e| match e {
        Effect::Event(crate::events::EngineEvent::ParticipantLeft { room, participant }) => {
            Some(("participant_leave", room.clone(), participant.clone()))
        }
        Effect::Event(crate::events::EngineEvent::ParticipantConnectionAborted {
            room,
            participant,
        }) => Some((
            "participant_connection_aborted",
            room.clone(),
            participant.clone(),
        )),
        _ => None,
    });
    let first = found
        .next()
        .expect("removing a participant reports the departure to the engine once");
    assert!(
        found.next().is_none(),
        "`remove_participant` runs the announcement exactly once, whichever branch it took"
    );
    first
}

/// The case the oracle decides, and the one the wire leg measures: a member who was published while the
/// room was alive is still counted by the notice for the connection that ended.
#[test]
fn an_abort_for_a_published_member_is_announced_with_that_member_still_counted() {
    let (mut r, at) = room();
    let member = r.join(params("member", 17, true), at).unwrap();
    r.take_effects();
    r.tick(at + Duration::from_secs(6));
    assert_eq!(
        r.published_room().num_participants,
        1,
        "the window published the arrival, which is the fact the notice will stand on"
    );
    r.take_effects();

    let effects = leave(&mut r, &member, at + Duration::from_secs(7));
    let (name, room, participant) = departure(&effects);
    assert_eq!(
        name, "participant_connection_aborted",
        "a socket that closed without ever reaching ACTIVE is an aborted connection, not a leave"
    );
    assert_eq!(
        (r.info().num_participants, room.num_participants),
        (0, 1),
        "the map is empty at the moment the notice is built and the notice does not know it: Go's \
         count-recomputing removal is the goroutine scheduled at `room.go:1288`, which has not run"
    );
    assert_eq!(
        (participant.identity.as_str(), participant.state),
        ("member", ParticipantState::Disconnected),
        "the participant object beside it is the departing member's own snapshot, so the staleness is \
         confined to the room"
    );

    // The bound: the removal's own mark does land, it only lands late.
    r.tick(at + Duration::from_secs(13));
    assert_eq!(
        r.published_room().num_participants,
        0,
        "six seconds after the last changed push the deferred mark flushes (`protoproxy.go:65`), so \
         the snapshot moves -- reading it is not freezing it"
    );
}

/// Which publish a notice stands on, rather than "one behind": an immediate push from the metadata
/// write is inside it and it carries both members, while the room the notice describes holds one.
#[test]
fn two_departures_stand_on_the_same_publish() {
    let (mut r, at) = room();
    let alice = r.join(params("alice", 17, true), at).unwrap();
    let bob = r
        .join(params("bob", 17, true), at + Duration::from_secs(1))
        .unwrap();
    r.api_update_metadata("written".into(), at + Duration::from_secs(2));
    r.take_effects();
    assert_eq!(
        (
            r.published_room().metadata.as_str(),
            r.published_room().num_participants
        ),
        ("written", 2),
        "a metadata write marks the proxy dirty with `immediateChange` (`room.go:847-852`), so this \
         publish is the one both notices will read"
    );

    let (name, first, _) = departure(&leave(&mut r, &alice, at + Duration::from_secs(3)));
    assert_eq!(name, "participant_connection_aborted");
    assert_eq!(
        (first.metadata.as_str(), first.num_participants),
        ("written", 2),
        "alice is counted by the notice that announces her, and bob is counted beside her"
    );
    assert_eq!(
        r.info().num_participants,
        1,
        "the room itself holds only bob at that instant"
    );

    let (_, second, _) = departure(&leave(&mut r, &bob, at + Duration::from_secs(4)));
    assert_eq!(
        (second.metadata.as_str(), second.num_participants),
        ("written", 2),
        "the second notice reads the same message, so it announces an empty room with two members"
    );
    assert_eq!(
        (
            r.info().num_participants,
            r.published_room().num_participants
        ),
        (0, 2),
        "neither departure republished: `RemoveParticipant`'s mark is deferred for a room whose window \
         has not run out"
    );
}

/// The trigger on the other path that produces an aborted connection: a member that never verified in
/// time is closed by the room itself, and the notice for it still carries the publish that counted it.
#[test]
fn a_join_timeout_abort_carries_the_publish_that_counted_the_member() {
    let (mut r, at) = room();
    r.join(params("slow", 17, true), at).unwrap();
    r.take_effects();
    r.tick(at + Duration::from_secs(61));
    let (name, room, participant) = departure(&r.take_effects());
    assert_eq!(
        name, "participant_connection_aborted",
        "the join verifier closes a member that never reached ACTIVE, which is the aborted shape"
    );
    assert_eq!(
        (
            participant.identity.as_str(),
            participant.state,
            participant.disconnect_reason
        ),
        (
            "slow",
            ParticipantState::Disconnected,
            DisconnectReason::JoinFailure
        ),
        "the verifier's own reason is what the notice carries (`mod.rs:432-433`), where the baseline \
         reaches the same event from its minute join timer (`room.go:500-504`)"
    );
    assert_eq!(
        (r.info().num_participants, room.num_participants),
        (0, 1),
        "fifty-five seconds of grid had passed since the arrival was published, and the verifier's own \
         removal is again the deferred work (`room.go:500-504` for the baseline's minute timer)"
    );
}

/// Nothing is pinned: a departure that arrives before the first boundary stands on the creation seed,
/// which never counted the member, so the notice agrees with the emptied room for that reason alone.
#[test]
fn an_abort_before_the_first_publish_reports_the_creation_seed() {
    let (mut r, at) = room();
    let member = r.join(params("early", 17, true), at).unwrap();
    r.take_effects();
    assert_eq!(
        r.published_room().num_participants,
        0,
        "the join marked the proxy dirty but the window had not run out (`protoproxy.go:65`), so the \
         cache is still the seed taken at construction"
    );
    let (_, room, _) = departure(&leave(&mut r, &member, at + Duration::from_secs(1)));
    assert_eq!(
        room.num_participants, 0,
        "the notice carries that seed, which is the same answer a live derive gives here -- the \
         divergence the round is about needs a publish between the join and the departure"
    );
}

/// The other branch of the same line. Go passes one message to both, so a member that had media
/// standing up is announced from the snapshot too, and the two branches stay distinguishable.
#[test]
fn the_leave_notice_of_an_ever_active_member_reads_the_same_snapshot() {
    let (mut r, at) = room();
    let member = r.join(params("active", 17, true), at).unwrap();
    connect_capture(&mut r, &member, at);
    r.tick(at + Duration::from_secs(6));
    r.take_effects();

    let (name, room, _) = departure(&leave(&mut r, &member, at + Duration::from_secs(7)));
    assert_eq!(
        name, "participant_leave",
        "having reached ACTIVE moves the notice to the other branch of `join.rs:654`"
    );
    assert_eq!(
        (r.info().num_participants, room.num_participants),
        (0, 1),
        "same read, same staleness: the branch chooses the event name, not the room object"
    );
}

/// The field the same object carries besides the counts. A recorder's departure is what clears
/// `ActiveRecording`, and it does so in the removal, which is exactly the step the notice runs ahead of.
#[test]
fn a_departing_recorder_is_announced_while_the_publish_still_said_recording() {
    let (mut r, at) = room();
    let rec = r.join(with_recorder(params("rec", 17, true)), at).unwrap();
    r.take_effects();
    assert!(
        r.published_room().active_recording,
        "the arrival is an `immediateChange` push (`room.go:485-487`), so the flag is published at once"
    );

    let (_, room, _) = departure(&leave(&mut r, &rec, at + Duration::from_secs(1)));
    assert!(
        !r.info().active_recording,
        "the rescan in the removal (`room.go:1441-1455`) sees nobody left recording"
    );
    assert!(
        room.active_recording,
        "yet the notice carries the publish made when the recorder arrived: the flag clears with the \
         next push, which is the same deferred flush the first row of this module measures"
    );
    r.tick(at + Duration::from_secs(7));
    assert!(
        !r.published_room().active_recording,
        "and it does clear there, immediately, because a recorder departure is the one change the \
         baseline pushes without waiting (`room.go:1457`)"
    );
}
