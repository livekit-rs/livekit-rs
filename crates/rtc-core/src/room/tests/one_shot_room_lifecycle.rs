//! Go reaches for one predicate when it decides what a room's idleness means: `Room.CloseIfEmpty`
//! (`pkg/rtc/room.go:773-808`) returns while any participant fails `IsDependent`, and
//! `firstJoinedAt` (`:470`) is stamped under the same test. `IsDependent`
//! (`pkg/rtc/participant.go:613-621`) reads the token grants alone -- one-shot signalling lives on
//! the transport (`transport.Params.UseOneShotSignallingMode`, `pkg/rtc/transport.go:324`) and never
//! enters a room decision. So a fixed-source (WHIP) publisher holds its room open exactly as an SDK
//! publisher does, and once it is gone the room retires on `departure_timeout` rather than on
//! `empty_timeout`.
//!
//! Rust had folded its Rust-only `capabilities.one_shot` term into both decisions, so a room whose
//! only occupant was a WHIP publisher retired on its empty grace with the publisher still streaming,
//! and after it left the same room sat on the long clock. The pairing measures both halves: with
//! `emptyTimeout=4` and a 12 s WHIP session the oracle still lists the publisher at the 8 s mark and
//! notifies nothing further, while the uncorrected candidate reports `track_unpublished`,
//! `participant_left` (ROOM_CLOSED) and `room_finished` (ROOM_END_IDLE_TIMEOUT) mid-stream.

use super::*;

fn with_one_shot(mut p: JoinParams) -> JoinParams {
    p.capabilities.one_shot = true;
    p
}

fn with_recorder(mut p: JoinParams) -> JoinParams {
    p.grants.video.recorder = true;
    p
}

/// Set the two idle clocks and the age of the room, so a claim is graded on the branch that
/// decides it instead of on a wait.
fn clocks(room: &mut Room, empty_s: u32, departure_s: u32, age_s: i64) {
    room.info.empty_timeout_s = empty_s;
    room.info.departure_timeout_s = departure_s;
    room.info.creation_time_s = crate::util::unix_s() - age_s;
}

#[test]
fn a_fixed_source_publisher_holds_its_room_open_past_the_empty_grace() {
    let (mut room, now) = room();
    clocks(&mut room, 300, 20, 10_000);
    room.join(with_one_shot(params("whip", 17, true)), now)
        .expect("a fixed-source publisher joins");
    room.take_effects();

    assert_ne!(
        room.joined_at_s, 0,
        "room.go:470 stamps firstJoinedAt for anyone grant-nondependent, one-shot included"
    );
    assert_eq!(room.info().num_participants, 1);
    assert!(
        !room.should_close(),
        "room.go:782-787 stops the idle close while a grant-nondependent participant is present, \
         however stale its empty grace is"
    );
}

#[test]
fn a_recorder_neither_stamps_the_join_clock_nor_holds_the_room() {
    let (mut room, now) = room();
    clocks(&mut room, 300, 20, 10_000);
    room.join(with_recorder(params("rec", 17, true)), now)
        .expect("a recorder is admitted");

    assert_eq!(
        room.joined_at_s, 0,
        "the stamp is the grant rule, not merely the fact that somebody arrived"
    );
    assert!(
        room.should_close(),
        "a room holding only a recorder is empty to CloseIfEmpty (`IsDependent`)"
    );
}

#[test]
fn the_departure_clock_runs_from_a_fixed_source_publisher_leaving() {
    let (mut room, now) = room();
    clocks(&mut room, 600, 0, 0);
    let whip = room
        .join(with_one_shot(params("whip", 17, true)), now)
        .unwrap();
    room.take_effects();
    room.remove_participant(&whip.sid, DisconnectReason::ClientInitiated, false, now);
    assert!(
        room.should_close(),
        "with firstJoinedAt stamped the rule measures from left_at against departure_timeout, so a \
         fresh room is already due even though its empty grace has not begun"
    );
}

#[test]
fn a_stale_empty_grace_cannot_retire_a_room_the_departure_clock_governs() {
    let (mut room, now) = room();
    clocks(&mut room, 300, 600, 10_000);
    let whip = room
        .join(with_one_shot(params("whip", 17, true)), now)
        .unwrap();
    room.take_effects();
    room.remove_participant(&whip.sid, DisconnectReason::ClientInitiated, false, now);
    assert!(
        !room.should_close(),
        "and the stale empty grace cannot retire it either: the departure clock governs once a \
         publisher has come and gone"
    );
}
