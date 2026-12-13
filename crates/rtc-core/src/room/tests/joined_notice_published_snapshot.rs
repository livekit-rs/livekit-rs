//! The `room` object inside a join notice is the room **as last published**, not the room as it reads
//! the moment the member is announced. Go reaches that object from one line: the ACTIVE branch of
//! `Room.onStateChange` hands `r.ToProto()` to `Telemetry.ParticipantActive`
//! (`pkg/rtc/room.go:1264-1266`), and that is the only place the `participant_joined` webhook is
//! produced -- `NotifyEvent(webhook.EventParticipantJoined, Room: room, ...)` at
//! `pkg/telemetry/events.go:120-127`, gated on `!isMigration`. `ToProto()` is `protoProxy.Get()`
//! (`room.go:324-326`): a clone of the cached message (`utils/protoproxy.go:86-90`), never a fresh derive.
//!
//! The `Telemetry.ParticipantJoined` that `RoomManager` calls with the read taken before `Room.Join`
//! (`roommanager.go:315`, handed over at `:612`) is *not* a notification: `events.go:101-106` builds an
//! `AnalyticsEventType_PARTICIPANT_JOINED` and calls `SendEvent`, which is the analytics stream. So the
//! join webhook and the join request are separated by the whole media handshake, and what the webhook
//! carries is the snapshot standing when the transport connected.
//!
//! That snapshot usually predates the joiner. `Room.Join` marks the proxy dirty with `immediate` left
//! false for anyone who is not a recorder (`room.go:485-489`), and `MarkDirty(false)` only queues a
//! rebuild when the last changed publish is already a full interval old (`protoproxy.go:62-80`). A member
//! who arrives inside that window therefore triggers a notice built from a message composed before they
//! were added to `r.participants` (`room.go:492`) -- the first member of a new room is announced to a room
//! with no members, and the second to a room that still has none. `Room::info()` answers none of this: it
//! recomputes both counts over the live map (`room.go:1589-1606`, mirrored at `mod.rs:311-325`), which is
//! why these rows had to move to `published_room()` like the readers before them: the join response
//! (`join.rs:226`), the resume (`:441`), the durable room record (`room_task.rs:1398`), the room's own
//! close ([`finished_room_published_snapshot`]) and the departure notices
//! ([`aborted_notice_published_snapshot`]). `Room::info()` still answers for the room update pushed to
//! clients and for the publish itself -- `refresh_room_update` rebuilds the cache from it
//! (`mod.rs:578-587`) -- so these rows pin when the cache moves, not what the count means.

use super::*;

fn connect_capture(r: &mut Room, p: &Joined, at: Instant) -> Vec<Effect> {
    let transport = transport_of(&r.take_effects(), &p.sid, PcRole::Single);
    r.handle_media_event(
        MediaEvent::TransportConnected {
            participant: p.sid.clone(),
            transport,
        },
        at,
    );
    r.take_effects()
}

fn with_recorder(mut p: JoinParams) -> JoinParams {
    p.grants.video.recorder = true;
    p
}

/// The one join notice a session produces, named so a row cannot silently disappear and still pass.
fn joined(effects: &[Effect]) -> (RoomInfo, ParticipantInfo) {
    let mut found = effects.iter().filter_map(|e| match e {
        Effect::Event(crate::events::EngineEvent::ParticipantJoined { room, participant }) => {
            Some((room.clone(), participant.clone()))
        }
        _ => None,
    });
    let first = found
        .next()
        .expect("reaching ACTIVE announces the join to the engine once");
    assert!(
        found.next().is_none(),
        "one transport-connected turn on the primary is one join notice"
    );
    first
}

/// The case the oracle decides and the wire leg measures: a member who reaches ACTIVE inside the
/// interval is announced from the snapshot that predates them.
#[test]
fn a_first_join_inside_the_interval_is_announced_with_the_room_as_it_stood_before_it() {
    let (mut r, at) = room();
    let member = r.join(params("member", 17, true), at).unwrap();
    let (announced, participant) = joined(&connect_capture(
        &mut r,
        &member,
        at + Duration::from_millis(400),
    ));
    assert_eq!(
        (r.info().num_participants, announced.num_participants),
        (1, 0),
        "the map holds the member at the moment the notice is built and the notice does not know it: \
         `Join`'s mark was not a whole interval old, so nothing republished (`protoproxy.go:65`)"
    );
    assert_eq!(
        (participant.identity.as_str(), participant.state),
        ("member", ParticipantState::Active),
        "the participant object beside it is the joiner's own snapshot, so the staleness is confined \
         to the room -- which is what makes the notice say a room of zero has an ACTIVE member"
    );
}

/// Inside the same window, a second arrival is announced against the same stale message: it counts
/// neither the member it is about nor the one already in the room.
#[test]
fn a_second_join_in_the_same_interval_stands_on_the_first_publish() {
    let (mut r, at) = room();
    let alice = r.join(params("alice", 17, true), at).unwrap();
    joined(&connect_capture(
        &mut r,
        &alice,
        at + Duration::from_millis(400),
    ));
    let bob = r
        .join(params("bob", 17, true), at + Duration::from_secs(1))
        .unwrap();
    let (announced, _) = joined(&connect_capture(&mut r, &bob, at + Duration::from_secs(1)));
    assert_eq!(
        (r.info().num_participants, announced.num_participants),
        (2, 0),
        "bob's own join marked the proxy dirty and the mark was deferred, so the notice he triggers \
         still reads the construction seed"
    );
    assert_eq!(
        (
            r.published_room().num_participants,
            r.info().num_participants
        ),
        (0, 2),
        "the room has been on the map for a second and the published message is still the one from \
         before it existed"
    );
}

/// The bound, and the reason the fix is a read rather than a freeze: past the interval the same join is
/// announced with itself counted, because `MarkDirty(false)` queues when the last changed publish is
/// already older than the interval and the rebuild sees the member in the map.
#[test]
fn a_join_past_the_interval_is_announced_with_the_member_counted() {
    let (mut r, at) = room();
    r.tick(at + Duration::from_secs(3));
    r.take_effects();
    let member = r
        .join(params("member", 17, true), at + Duration::from_secs(6))
        .unwrap();
    let (announced, _) = joined(&connect_capture(
        &mut r,
        &member,
        at + Duration::from_secs(6),
    ));
    assert_eq!(
        (
            announced.num_participants,
            r.published_room().num_participants
        ),
        (1, 1),
        "`room_refreshed_at` is six seconds old at the mark, so the flush happened inside the join \
         turn, after the insertion -- and the notice reads that"
    );

    // And the deferred case still lands: the first notice's room object moves on the next boundary.
    let (mut r, at) = room();
    let late = r.join(params("late", 17, true), at).unwrap();
    let (announced, _) = joined(&connect_capture(
        &mut r,
        &late,
        at + Duration::from_millis(400),
    ));
    assert_eq!(announced.num_participants, 0);
    r.take_effects();
    r.tick(at + Duration::from_secs(6));
    assert_eq!(
        (
            r.published_room().num_participants,
            r.info().num_participants
        ),
        (1, 1),
        "reading the publish is not freezing it: the mark the join queued flushes at the boundary and \
         `refresh_room_update` rebuilds from `info()` (`mod.rs:578-587`)"
    );
}

/// The other half of the same line in Go: a recorder is the one arrival that marks immediately, so its
/// notice carries the flip, while `updateProto`'s dependency test keeps it out of the count either way.
/// This row is a control -- it reads the same before and after the change, and it is here so the change
/// cannot be blamed for it.
#[test]
fn a_recorder_join_is_announced_with_the_immediate_publish_and_no_count() {
    let (mut r, at) = room();
    let rec = r.join(with_recorder(params("rec", 17, true)), at).unwrap();
    let (announced, _) = joined(&connect_capture(
        &mut r,
        &rec,
        at + Duration::from_millis(400),
    ));
    assert_eq!(
        (announced.active_recording, announced.num_participants),
        (true, 0),
        "the recorder flip marks the proxy dirty with `immediate` (`room.go:485-487`), so the flag is \
         in the publish the notice reads, while a dependent member is not counted (`room.go:1596-1599`)"
    );
    assert_eq!(
        (r.info().active_recording, r.info().num_participants),
        (true, 0),
        "the two reads agree here by accident of the grant, not of the timing"
    );
}
