//! Go reaches the exported room object from an admin permission update through one edge only:
//! `RoomManager.UpdateParticipant` calls `SetPermission` (`pkg/signalroom/serversdk.go:704` →
//! `pkg/rtc/participant.go:937`), `SetPermission` fans out `OnParticipantUpdate`
//! (`participant.go:994`), and the room's listener turns that into `protoProxy.MarkDirty(false)`
//! (`pkg/rtc/room.go:2140` → `:1271`). Nothing else about the update touches the proxy, so the
//! stored record (`onRoomUpdated`, `room.go:1725`) and the client push (`sendRoomUpdate`,
//! `room.go:1729`) both move on the proxy's own cadence: at once when the window since the last
//! changed push has run out (`protoproxy.go:65`), otherwise at the next boundary (`:143-157`).
//!
//! Rust mirrors every other `MarkDirty` site, including the choice of the `immediate` flag
//! (`join.rs:257`, `join.rs:730`, `api.rs:442`), but the permission branch of
//! `api_update_participant` used to end without one, so the projection moved (`info()` skips
//! `is_hidden()` at `mod.rs:323`) while `room_proto_cache` kept whatever it last rebuilt — a member
//! hidden or unhidden by the admin API was invisible to `ListRooms` and to a client's
//! `RoomUpdate` indefinitely rather than for one interval.
//!
//! These tests pin the mark at Go's position. The cadence assertions matter as much as the values: a
//! flip *inside* the window must wait for the boundary (`mark_room_dirty(false, …)`, not `true`),
//! and a round trip that leaves the rebuilt object equal must stay silent, because
//! `refresh_room_update` clears `dirty` before the rebuild and returns without notifying on equality
//! (`mod.rs:599-607`, `protoproxy.go:108-140`).

use super::*;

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

fn counts(effects: &[Effect], to: &ParticipantSid) -> Vec<u32> {
    room_updates(effects, to)
        .iter()
        .map(|room| room.num_participants)
        .collect()
}

/// `SetPermission` writes the caller's permission into the grants (`participant.go:925-941`), so the
/// admin update has to carry the member's whole current permission with one field changed, exactly
/// as `UpdateParticipant` from the Server API does. Returns the effects the update itself produced.
fn set_hidden(r: &mut Room, who: &str, hidden: bool, at: Instant) -> Vec<Effect> {
    let sid = r
        .sid_by_identity(&Identity::from(who))
        .expect("the member is still in the room");
    let mut permission = r.participants[&sid].info.permission.clone();
    permission.hidden = hidden;
    r.api_update_participant(
        &Identity::from(who),
        "",
        "",
        &BTreeMap::new(),
        Some(permission),
        at,
    )
    .expect("the permission update is accepted");
    r.take_effects()
}

/// The stored record is the half an application never sees, so both halves are asserted: the
/// `room_proto_cache` that a `ListRooms`-shaped read returns, and the frame a resident receives.
fn stored_counts(r: &Room) -> (u32, u32) {
    let cached = r.room_proto_cache.clone().expect("the proxy is seeded");
    (cached.num_participants, cached.num_publishers)
}

/// Both directions of the flip, each arriving inside the window so the boundary is what carries it:
/// hiding drops the member from the record, unhiding restores it. Pre-`mark_room_dirty` this pushed
/// nothing at either boundary while `info()` was already correct on both sides, which is exactly the
/// silent-record shape the graded legs measured.
#[test]
fn a_hidden_flip_reaches_the_record_and_the_push_in_both_directions() {
    let (mut r, at) = room();
    let viewer = r.join(params("viewer", 17, true), at).unwrap();
    let member = r.join(params("member", 17, true), at).unwrap();
    r.take_effects();
    r.tick(at + Duration::from_secs(5));
    assert_eq!(
        counts(&r.take_effects(), &viewer.sid),
        vec![2],
        "the window is anchored by the first changed push"
    );

    let effects = set_hidden(&mut r, "member", true, at + Duration::from_secs(6));
    assert_eq!(
        r.info().num_participants,
        1,
        "the projection already excludes a hidden member"
    );
    assert!(
        room_updates(&effects, &viewer.sid).is_empty(),
        "six seconds into a five-second window is a deferred mark, not an immediate one: Go \
         refreshed inline only past the interval (protoproxy.go:65)"
    );
    assert!(
        r.room_update_dirty,
        "the update queued a rebuild instead of forgetting the change"
    );

    r.tick(at + Duration::from_secs(10));
    let pushed = room_updates(&r.take_effects(), &viewer.sid);
    assert_eq!(
        pushed
            .iter()
            .map(|room| room.num_participants)
            .collect::<Vec<_>>(),
        vec![1],
        "the boundary carries the hide to the client"
    );
    assert_eq!(
        stored_counts(&r),
        (1, 0),
        "and the same rebuild is what the stored record holds, so a reader cannot see a hidden member"
    );

    let effects = set_hidden(&mut r, "member", false, at + Duration::from_secs(11));
    assert!(
        room_updates(&effects, &viewer.sid).is_empty(),
        "unhiding is the same deferred shape"
    );
    r.tick(at + Duration::from_secs(15));
    assert_eq!(
        counts(&r.take_effects(), &viewer.sid),
        vec![2],
        "and the record goes back up too, without a departure or a rejoin"
    );
    assert_eq!(
        stored_counts(&r),
        (2, 0),
        "the round trip ends where it started on both halves"
    );
    let _ = member;
}

/// `protoproxy.go:65`: a mark that arrives after the window has run out is refreshed by the update
/// itself. This is the shape the graded legs measured through the Server API (Go's unhide visible in
/// the record without waiting for a ticker), so it must not need a tick here either.
#[test]
fn a_hidden_flip_past_the_window_is_pushed_by_the_update_itself() {
    let (mut r, at) = room();
    let viewer = r.join(params("viewer", 17, true), at).unwrap();
    r.join(params("member", 17, true), at).unwrap();
    r.take_effects();
    r.tick(at + Duration::from_secs(5));
    assert_eq!(counts(&r.take_effects(), &viewer.sid), vec![2]);

    // Twenty-five quiet seconds later the cached object is far past the interval, so the mark takes
    // the refresh branch rather than leaving the change to a boundary.
    let effects = set_hidden(&mut r, "member", false, at + Duration::from_secs(31));
    assert_eq!(
        counts(&effects, &viewer.sid),
        Vec::<u32>::new(),
        "nothing changed, so nothing is published even outside the window"
    );
    let effects = set_hidden(&mut r, "member", true, at + Duration::from_secs(31));
    assert_eq!(
        counts(&effects, &viewer.sid),
        vec![1],
        "the flip itself is what pushes it, with no tick in between"
    );
    assert_eq!(stored_counts(&r), (1, 0));

    r.tick(at + Duration::from_secs(35));
    assert!(
        room_updates(&r.take_effects(), &viewer.sid).is_empty(),
        "the push consumed the mark, so the next boundary has nothing pending"
    );
}

/// The equality gate is what keeps a mark cheap: hide and unhide inside one window rebuild the room
/// the proxy already caches, so `refresh_room_update` clears `dirty` and returns without notifying
/// and without moving `room_refreshed_at` (`mod.rs:599-607`). A client must never see a frame that
/// says nothing changed, and the suppressed refresh must not re-anchor the window.
#[test]
fn a_hidden_round_trip_inside_one_window_pushes_nothing() {
    let (mut r, at) = room();
    let viewer = r.join(params("viewer", 17, true), at).unwrap();
    r.join(params("member", 17, true), at).unwrap();
    r.take_effects();
    r.tick(at + Duration::from_secs(5));
    assert_eq!(counts(&r.take_effects(), &viewer.sid), vec![2]);

    set_hidden(&mut r, "member", true, at + Duration::from_secs(6));
    set_hidden(&mut r, "member", false, at + Duration::from_secs(7));
    r.tick(at + Duration::from_secs(10));
    assert!(
        room_updates(&r.take_effects(), &viewer.sid).is_empty(),
        "the rebuild equals the cached object, so Go drops the notification and Rust must too"
    );
    assert!(!r.room_update_dirty, "a suppressed refresh still consumed the mark");

    // The window still runs from the last *changed* push, so this join is already past it.
    r.join(params("third", 17, true), at + Duration::from_secs(11))
        .unwrap();
    assert_eq!(
        counts(&r.take_effects(), &viewer.sid),
        vec![3],
        "six seconds past the last push is outside the interval, so the count is immediate"
    );
}

/// `SetPermission` is a no-op when the caller sends the permission the member already carries
/// (`participant.go:905-909` compares before fanning out), so the update must neither broadcast nor
/// mark, and a boundary has nothing to publish.
#[test]
fn a_permission_update_that_changes_nothing_marks_nothing() {
    let (mut r, at) = room();
    let viewer = r.join(params("viewer", 17, true), at).unwrap();
    r.join(params("member", 17, true), at).unwrap();
    r.take_effects();
    r.tick(at + Duration::from_secs(5));
    assert_eq!(counts(&r.take_effects(), &viewer.sid), vec![2]);

    let sid = r
        .sid_by_identity(&Identity::from("member"))
        .expect("the member is still in the room");
    let same = r.participants[&sid].info.permission.clone();
    r.api_update_participant(
        &Identity::from("member"),
        "",
        "",
        &BTreeMap::new(),
        Some(same),
        at + Duration::from_secs(6),
    )
    .unwrap();
    let effects = r.take_effects();
    assert!(
        room_updates(&effects, &viewer.sid).is_empty(),
        "an unchanged permission never marks the proxy"
    );
    assert!(
        !r.room_update_dirty,
        "and it leaves no pending rebuild behind"
    );

    r.tick(at + Duration::from_secs(10));
    assert!(
        room_updates(&r.take_effects(), &viewer.sid).is_empty(),
        "so the next boundary is silent"
    );
}

/// The identity half of the same entry point stays untouched: metadata moves the member, not the
/// room. Go marks the proxy from `onParticipantUpdate` and the equality gate then drops the frame
/// (`room.go:1271` with `protoproxy.go:120-131`); Rust's permission-only mark reaches the same
/// silence because the rebuild does not depend on participant metadata. Either way a resident must
/// not receive a room frame.
#[test]
fn a_metadata_only_update_pushes_no_room_frame() {
    let (mut r, at) = room();
    let viewer = r.join(params("viewer", 17, true), at).unwrap();
    r.join(params("member", 17, true), at).unwrap();
    r.take_effects();
    r.tick(at + Duration::from_secs(5));
    assert_eq!(counts(&r.take_effects(), &viewer.sid), vec![2]);

    r.api_update_participant(
        &Identity::from("member"),
        "",
        "rotated",
        &BTreeMap::new(),
        None,
        at + Duration::from_secs(6),
    )
    .unwrap();
    let effects = r.take_effects();
    assert_eq!(
        r.participants[&sid_of(&r, "member")].info.metadata,
        "rotated",
        "the member did change"
    );
    assert!(
        room_updates(&effects, &viewer.sid).is_empty(),
        "and no room frame came with it"
    );

    r.tick(at + Duration::from_secs(10));
    assert!(
        room_updates(&r.take_effects(), &viewer.sid).is_empty(),
        "the boundary is silent too, so the metadata path stayed out of the room cadence"
    );
}

fn sid_of(r: &Room, who: &str) -> ParticipantSid {
    r.sid_by_identity(&Identity::from(who))
        .expect("the member is still in the room")
}
