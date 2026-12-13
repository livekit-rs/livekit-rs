//! The `room` object inside the `room_finished` notice is the room **as last published**, not the
//! room as it reads at the instant the close runs. Go's whole chain is one cache read: `Room.Close`
//! closes every participant and stops the proxy before its own closers fire
//! (`pkg/rtc/room.go:824-832`), the manager's closer then takes `roomInfo := newRoom.ToProto()`
//! (`pkg/service/roommanager.go:704`) and hands that same object to `Telemetry.RoomEnded` (`:705`),
//! which puts it in the webhook body verbatim (`pkg/telemetry/events.go:60-66`). `ToProto()` is
//! `protoProxy.Get()` (`room.go:324-326`): a clone of the cached message (`protoproxy.go:86-90`) and
//! never a fresh derive.
//!
//! The counts inside that cached message are the interesting part, because the participants who make
//! them up were removed one line earlier. Each removal went through `RemoveParticipant`, which marks
//! the proxy dirty with `immediateChange` -- a flag set only by an active-recording flip
//! (`room.go:1437-1457`) -- so an ordinary member leaving publishes nothing of its own unless the
//! window since the last *changed* push had already run out (`protoproxy.go:62-80`). The notice
//! therefore reports the population as of the last publish, and `Room::info()` recomputing the same
//! fields from a map the close has already emptied is not a value the baseline ever exports here.
//!
//! This is the fourth reader of the same snapshot, after the join response (`join.rs:226`), the resume
//! (`join.rs:441`) and the durable room record (`room_task.rs:1398`); `Room::published_room` lists the
//! close among the sites Go reaches it from. The two departure notices that same close emits were still
//! read live at `join.rs:644` when this module was filed; they are pinned by
//! [`aborted_notice_published_snapshot`], which is the round that settled that open question.

use super::*;

/// The room carried by the close's own notice, of which there is exactly one.
fn finished_room(effects: &[Effect]) -> RoomInfo {
    let mut found = effects.iter().filter_map(|e| match e {
        Effect::Event(crate::events::EngineEvent::RoomFinished { room, .. }) => Some(room.clone()),
        _ => None,
    });
    let room = found.next().expect("closing the room announces it once");
    assert!(
        found.next().is_none(),
        "`Room::close` is guarded by `self.closed`, so one notice is all a close produces"
    );
    room
}

/// The case the oracle decides: a member who was published while the room was alive is still counted
/// by the notice for the room that closed empty.
#[test]
fn a_room_closed_while_its_last_publish_still_counts_a_member_announces_that_member() {
    let (mut r, at) = room();
    r.join(params("alice", 17, true), at).unwrap();
    r.take_effects();
    r.tick(at + Duration::from_secs(6));
    assert_eq!(
        r.published_room().num_participants,
        1,
        "the window published alice's arrival two seconds ago"
    );
    r.take_effects();

    r.close(RoomEndReason::ApiDelete, at + Duration::from_secs(7));
    let effects = r.take_effects();
    assert_eq!(
        r.info().num_participants,
        0,
        "the close itself did empty the room: `mod.rs:516-519` removes everyone first"
    );
    assert_eq!(
        finished_room(&effects).num_participants,
        1,
        "yet the notice carries the published snapshot, and alice's removal marked the proxy dirty \
         without refreshing it (`room.go:1457`, `protoproxy.go:65`) two seconds into a five-second \
         window"
    );
}

/// Which publish the notice is standing on, rather than "one behind": an immediate push from the
/// metadata write is inside it, and a plain join that arrived after that push is not.
#[test]
fn the_notice_carries_the_immediate_publish_and_not_the_join_that_followed_it() {
    let (mut r, at) = room();
    r.join(params("alice", 17, true), at).unwrap();
    r.take_effects();
    r.tick(at + Duration::from_secs(6));
    r.api_update_metadata("written".into(), at + Duration::from_secs(6));
    r.join(params("bob", 17, true), at + Duration::from_secs(7))
        .unwrap();
    r.take_effects();
    assert_eq!(
        r.info().num_participants,
        2,
        "both members are in the room at the moment the close begins"
    );

    r.close(RoomEndReason::ApiDelete, at + Duration::from_secs(8));
    let finished = finished_room(&r.take_effects());
    assert_eq!(
        (finished.metadata.as_str(), finished.num_participants),
        ("written", 1),
        "the metadata write publishes at once (`room.go:847-852`), so it is in the snapshot the \
         close reads; bob's join two seconds later only marked it dirty (`room.go:489`), and neither \
         removal republished before `roommanager.go:704` read"
    );
}

/// The bound on the staleness: a close that lands past the window has its flush run by the first
/// removal's own mark, so the emptied room is announced with the emptied count. Reading the cache is
/// not the same as freezing it.
#[test]
fn a_close_landing_past_the_window_is_told_about_the_emptied_room() {
    let (mut r, at) = room();
    r.join(params("alice", 17, true), at).unwrap();
    r.take_effects();
    r.tick(at + Duration::from_secs(6));
    assert_eq!(r.published_room().num_participants, 1);
    r.take_effects();

    r.close(RoomEndReason::ApiDelete, at + Duration::from_secs(11));
    assert_eq!(
        finished_room(&r.take_effects()).num_participants,
        0,
        "six seconds after the last changed push the mark's own condition is met \
         (`protoproxy.go:65`), so the refresh runs before the notice is built -- on the baseline the \
         refresh is queued to the proxy worker (`protoproxy.go:73-78`) and `Stop` waits for that \
         worker to return (`protoproxy.go:92-98`), which is the same ordering `mod.rs:562-563` \
         already treats as synchronous"
    );
}
