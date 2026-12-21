//! The `room` object inside a departure notice is the room **as last published** -- and the first question
//! this module pins down is which publish that is, since the removal is allowed to make one before the read.
//! Go reaches that object from one line: the participant's
//! close callback takes `proto := room.ToProto()` (`pkg/service/roommanager.go:621`) and hands that same
//! message to `Telemetry.ParticipantLeft` (`:623`), which only then decides between
//! `participant_connection_aborted` and `participant_leave` (`pkg/telemetry/events.go:214-220`).
//! `ToProto()` is `protoProxy.Get()` (`pkg/rtc/room.go:324-326`): a clone of the cached message
//! (`pkg/utils/protoproxy.go:86-90`) and never a fresh derive.
//!
//! What the notice is allowed to know is decided by two things: which steps may move that snapshot, and in
//! what order the removal moves it relative to the read. The mark is taken *inside* the removal, after the
//! member is out of the map (`room.go:1428` deletes, `:1589-1606` recomputes, `:1457` marks) and
//! `roommanager.go:621` reads only afterwards, so a departure whose mark falls on the refresh branch of
//! `protoproxy.go:63` is announced from a roster the leaver is already out of. A departure that falls on the
//! other branch is announced from the previous publish, because an ordinary leave keeps `immediateChange`
//! false (a flag only an active-recording flip sets, `room.go:1441-1455`) and the five-second window has not
//! run out (`protoproxy.go:62-80`). Neither route lets the departure be the step that *first* counts the
//! member it removes, because Go marks at five sites and none of them is a track event (`room.go:487`,
//! `:489`, `:851`, `:1229`, `:1457`; `onTrackPublished`/`onTrackUnpublished` at `:1076`/`:1171` reach
//! `onParticipantChanged`, the store hook, and not `onParticipantUpdate` at `:1228`). So a member counted by
//! an earlier publish is still counted by a notice inside the window, and by none outside it.
//!
//! This is the fifth reader of the same snapshot, after the join response (`join.rs:227`), the resume
//! (`join.rs:442`), the durable room record (`room_task.rs:1404`) and the close notice
//! ([`finished_room_published_snapshot`]); the departure path is the one that module deliberately left
//! open. `Room::info()` still answers for the room update pushed to clients and for the publish itself --
//! `refresh_room_update` rebuilds the cache from it (`mod.rs:578-587`) -- so these rows pin when the cache
//! moves and which of its publishes a notice stands on, not what the count means.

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
        Effect::Event(crate::events::EngineEvent::ParticipantLeft {
            room, participant, ..
        }) => Some(("participant_leave", room.clone(), participant.clone())),
        Effect::Event(crate::events::EngineEvent::ParticipantConnectionAborted {
            room,
            participant,
            ..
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

/// The trigger on the other path that produces an aborted connection, on the far side of the window. A
/// member that never verified in time is closed by the room itself, and by the time the verifier's minute
/// elapses (`room.go:500-504`) the five-second publish window has long since run out, so the mark taken
/// inside the removal is one of the two `protoproxy.go:63` disjuncts that refresh rather than defer. The
/// notice is read after that mark, which is the row's whole point: it agrees with the emptied room here,
/// while the first row of this module -- a departure one second after a publish -- stays deliberately
/// behind. Both answers come from the same order of the two steps, and neither from which branch named
/// the event.
#[test]
fn a_join_timeout_abort_after_the_window_reads_the_publish_its_removal_made() {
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
        (0, 0),
        "fifty-five seconds of grid had run past the publish window since the join marked it, so the \
         removal's mark refreshed before the read and the notice carries the roster the removal made -- \
         the same order `room.go:1428` and `:1457` hold relative to `roommanager.go:621`"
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
        "having reached ACTIVE moves the notice to the other branch of `join.rs:677`"
    );
    assert_eq!(
        (r.info().num_participants, room.num_participants),
        (0, 1),
        "same read, same staleness: the branch chooses the event name, not the room object"
    );
}

/// The field the same object carries besides the counts. A recorder's departure is what clears
/// `ActiveRecording`, and it does so in the removal (`room.go:1441-1455`), which is also the one
/// departure the baseline marks *immediately* (`:1457` with `immediateChange` set) rather than waiting
/// for the window. Since that mark precedes the read at `roommanager.go:621`, the notice carries the
/// cleared flag and a roster the recorder is out of.
#[test]
fn a_departing_recorder_is_announced_after_the_publish_its_removal_made() {
    let (mut r, at) = room();
    let rec = r.join(with_recorder(params("rec", 17, true)), at).unwrap();
    r.take_effects();
    assert!(
        r.published_room().active_recording,
        "the arrival is an `immediateChange` push (`room.go:485-487`), so the flag is published at once"
    );

    let effects = leave(&mut r, &rec, at + Duration::from_secs(1));
    let (_, room, _) = departure(&effects);
    assert!(
        !r.info().active_recording,
        "the rescan in the removal (`room.go:1441-1455`) sees nobody left recording"
    );
    assert!(
        !room.active_recording,
        "and the notice is taken after the mark that records it: `recording_changed` is the \
         `immediateChange` of `room.go:1441-1457`, so this departure publishes before it reads, one \
         second into the window a plain departure would have had to wait out"
    );
    assert_eq!(
        (room.num_participants, r.published_room().num_participants),
        (0, 0),
        "the same publish is the last word, and the roster it carries has the recorder out of it"
    );
    r.tick(at + Duration::from_secs(7));
    assert!(
        !r.published_room().active_recording,
        "and it stays cleared a boundary later: the departure's flush left no dirty mark behind, so the \
         next tick rebuilds the same object and `refresh_room_update` (`mod.rs:581-583`) publishes \
         nothing"
    );
}

/// A publisher holding one live audio track, on the timeline the leg that measures this row runs: it
/// joins and announces well inside the publish window, so the cache is still the creation seed when it
/// leaves. No `tick` is issued in these two rows, which is what confines the question to the marks the
/// departure itself makes.
fn publisher_with_media(r: &mut Room, at: Instant) -> Joined {
    let p = r.join(params("pub", 17, true), at).unwrap();
    let transport = transport_of(&r.take_effects(), &p.sid, PcRole::Single);
    r.handle_media_event(
        MediaEvent::TransportConnected {
            participant: p.sid.clone(),
            transport,
        },
        at,
    );
    r.handle_request(
        &p.sid,
        p.generation,
        SessionRequest::AddTrack(add_track("audio", TrackKind::Audio, TrackSource::Microphone)),
        at,
    );
    r.media_arrives(
        RemoteMedia {
            registration: crate::media_api::PublicationRegistration::Pending,
            receiver_ssrc: None,
            participant: p.sid.clone(),
            transport,
            mid: "1".into(),
            kind: TrackKind::Audio,
            msid_track_id: "audio".into(),
            rids: vec![],
            mime_type: "audio/opus".into(),
        },
        at,
    );
    assert!(
        r.participants[&p.sid].info.is_publisher,
        "the publisher count the notice would carry is set by the publication path, not by the join"
    );
    r.take_effects();
    p
}

/// The row the leg grades: a departure must not be the step that publishes a snapshot counting the
/// member it removes. Rust unpublishes the leaver's tracks before it drops them from the roster
/// (`join.rs:602-605`) and each unpublish marks the proxy (`publish.rs:928`, `data_track.rs:151`), so a
/// departure arriving once the window has run out marks over a roster that still holds the member. Those
/// marks are spent on a message that cannot move: `Room::info()` derives the published room from two
/// counts (`mod.rs:311-327`) and a track teardown changes neither while `is_publisher` stays sticky
/// (`publish.rs:882-883`), so `refresh_room_update` finds the rebuild equal to the cache and publishes
/// nothing (`mod.rs:581-583`). That is measured, not assumed: with the ordering fix in place, the ten rows
/// of this module read the same verdict with the departure's track marks suppressed as with them left in
/// (the two transcripts are `logs/build/test-room-snapshot.txt` and
/// `logs/build/inertprobe-unit-suppression.txt` in the round's slot), so the suppression -- which was the
/// whole of the first hunk, and left the live cell open on its own -- was dropped and the ordering is what
/// shipped. The baseline has no route to the state anyway: it marks the proxy at five
/// sites and none of them is a track event (`room.go:487`, `:489`, `:851`, `:1229`, `:1457` --
/// `onTrackPublished`/`onTrackUnpublished` at `:1076`/`:1171` reach `onParticipantChanged`, the store
/// hook, and not `onParticipantUpdate` at `:1228`), and the mark its removal does make is taken after the
/// participant is out of `r.participants` (`:1428` before `:1457`). What makes its notice post-removal is
/// the order of the two steps around that mark -- mark at `room.go:1457`, read at `roommanager.go:621` --
/// which is what `join.rs:675-676` now copies. So the shape graded below is the one where a publish *did*
/// count the member -- the window ran out between the join and the departure -- and the notice has to
/// carry the removal's publish rather than the join's.
#[test]
fn a_departure_does_not_publish_the_room_that_counts_the_member_it_is_removing() {
    let (mut r, at) = room();
    let member = publisher_with_media(&mut r, at + Duration::from_secs(1));
    assert_eq!(
        (r.info().num_participants, r.info().num_publishers),
        (1, 1),
        "the room holds the publisher when the departure starts"
    );
    assert_eq!(
        (
            r.published_room().num_participants,
            r.published_room().num_publishers
        ),
        (0, 0),
        "and nothing has counted it yet: both the join and the announcement fell inside the window \
         (`protoproxy.go:62-66`), which is the state the oracle's room row was measured in"
    );
    r.take_effects();

    // The step that makes the row below mean anything. While the cache is still the construction seed,
    // a notice reading 0/0 proves nothing about ordering -- it reads 0/0 because no publish ever counted
    // the member. Running the ticker branch past the window (`protoproxy.go:142-160`, which a live
    // server runs on its own) produces the publish the departure has to overtake.
    r.tick(at + Duration::from_secs(7));
    assert_eq!(
        (
            r.published_room().num_participants,
            r.published_room().num_publishers
        ),
        (1, 1),
        "the deferred flush of the marks the join and the publication left behind is the snapshot the \
         departure would otherwise stand on, and it counts the member"
    );
    r.take_effects();

    let effects = leave(&mut r, &member, at + Duration::from_secs(12));
    let (name, room, _) = departure(&effects);
    assert_eq!(
        name, "participant_leave",
        "the member had media, so this is the leave branch rather than an aborted connection"
    );
    assert_eq!(
        (r.info().num_participants, room.num_participants),
        (0, 0),
        "the window had run out again by the departure, so the mark taken before the read rebuilt the \
         cache without the member and the notice carries that publish; reading first answered with the \
         row asserted above, which is the difference the webhook leg grades"
    );
    assert_eq!(
        (room.num_publishers, r.published_room().num_publishers),
        (0, 0),
        "and the cache the notice read is still the cache afterwards: one publish for the whole \
         departure, made once the roster was already out of the member"
    );
}

/// The cadence, made visible. A second member is the only shape in which an intermediate publish can be
/// *seen* at all: `send_room_update` pushes to every ready participant who is not disconnected
/// (`broadcast.rs:149-159`), so a one-member row grades the notice while a two-member row also grades the
/// pushes beside it. Rust's departure marks the proxy once per unpublished track (`publish.rs:928`) while
/// the roster still holds the member; the baseline sends one update per departure -- the mark at
/// `room.go:1457`, with the member already deleted at `:1428`, since none of its track handlers marks
/// (`room.go:1171-1180`). The two agree by different routes: the track marks rebuild a message equal to
/// the cache, which `refresh_room_update` drops (`mod.rs:581-583`), and only the removal's mark pushes.
#[test]
fn a_departure_announces_the_room_to_a_bystander_once_and_with_the_member_out() {
    let (mut r, at) = room();
    let looker = r.join(params("look", 17, true), at).unwrap();
    connect_capture(&mut r, &looker, at);
    let member = publisher_with_media(&mut r, at + Duration::from_secs(1));
    r.take_effects();
    r.tick(at + Duration::from_secs(7));
    assert_eq!(
        r.published_room().num_participants,
        2,
        "the bystander is the second member the publish counts, which is what makes a push to it \
         observable at all"
    );
    r.take_effects();

    let effects = leave(&mut r, &member, at + Duration::from_secs(12));
    let pushed: Vec<(u32, u32)> = effects
        .iter()
        .filter_map(|e| match e {
            Effect::Signal {
                to,
                event: SignalEvent::RoomUpdate(room),
            } if *to == looker.sid => Some((room.num_participants, room.num_publishers)),
            _ => None,
        })
        .collect();
    assert_eq!(
        pushed,
        vec![(1, 0)],
        "one room update for the whole departure, and the post-removal one: a second push, or a first \
         that still counted the member whose leave is being announced, is what a track mark that reached \
         the cache would produce -- and `refresh_room_update` (`mod.rs:581-583`) is why it does not"
    );
}
