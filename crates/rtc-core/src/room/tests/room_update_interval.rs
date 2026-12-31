//! Go publishes a room object through one `ProtoProxy`, and its cadence is a rate limiter keyed
//! on the *last push*, not a delay keyed on the mark: `MarkDirty(false)` refreshes at once when
//! `time.Since(refreshedAt) > interval` and otherwise leaves the change to the ticker, which fires
//! only while `dirty` and the window has elapsed (`protoproxy.go:62-80`, `:142-161`), and a refresh
//! that rebuilds an equal proto notifies nobody and does not move `refreshedAt`
//! (`protoproxy.go:108-140`). `room.go:1618-1622` turns that one notification into both halves of
//! the behaviour — `onRoomUpdated` (the stored record) and `sendRoomUpdate` (the client push) — so
//! the interval bounds how often either happens rather than scheduling either.
//!
//! The proxy is seeded at construction by `performUpdate(true, time.Now())`
//! (`protoproxy.go:55`), which caches the initial object and stamps `refreshedAt` without
//! notifying, so the window starts with the room, not with the first change.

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

/// `protoproxy.go:65`: a mark arriving after the window has already run out is refreshed by the
/// mark itself, through `queueUpdate`, and not by the next ticker.
#[test]
fn a_change_past_the_window_is_pushed_by_the_change_itself() {
    let (mut r, at) = room();
    let viewer = r.join(params("viewer", 17, true), at).unwrap();
    r.take_effects();
    r.tick(at + Duration::from_secs(5));
    assert_eq!(
        counts(&r.take_effects(), &viewer.sid),
        vec![1],
        "the window opened with the room, so the first push lands five seconds in"
    );

    // Twenty-five quiet seconds later the cached object is far older than the interval, so Go's
    // MarkDirty(false) queues the refresh and the worker performs it at once.
    r.join(params("second", 17, true), at + Duration::from_secs(30))
        .unwrap();
    assert_eq!(
        counts(&r.take_effects(), &viewer.sid),
        vec![2],
        "the join must carry the count to the client without a tick in between"
    );

    // The push consumed the mark, so the next tick has nothing dirty to do.
    r.tick(at + Duration::from_secs(35));
    assert!(
        room_updates(&r.take_effects(), &viewer.sid).is_empty(),
        "a consumed refresh is not sent again"
    );
}

/// The deferred flush is due at `refreshedAt + interval` (`protoproxy.go:151-157`), so a mark
/// inside the window is picked up by the remainder of that window rather than by a fresh interval
/// measured from the mark.
#[test]
fn a_change_inside_the_window_lands_on_the_interval_from_the_last_push() {
    let (mut r, at) = room();
    let viewer = r.join(params("viewer", 17, true), at).unwrap();
    r.take_effects();
    r.tick(at + Duration::from_secs(4));
    assert!(
        room_updates(&r.take_effects(), &viewer.sid).is_empty(),
        "the seed at construction is what the first window is measured from"
    );
    r.tick(at + Duration::from_secs(5));
    assert_eq!(counts(&r.take_effects(), &viewer.sid), vec![1]);

    r.join(params("second", 17, true), at + Duration::from_secs(6))
        .unwrap();
    r.take_effects();
    r.tick(at + Duration::from_secs(9));
    assert!(
        room_updates(&r.take_effects(), &viewer.sid).is_empty(),
        "four seconds after a push is still inside the interval"
    );
    r.tick(at + Duration::from_secs(10));
    assert_eq!(
        counts(&r.take_effects(), &viewer.sid),
        vec![2],
        "the ticker at the fifth second after the last push is what carries it"
    );
}

/// `protoproxy.go:120-131`: the rebuild is compared against the cached object, and an equal one
/// skips both the notification and the `refreshedAt` move. A burst of marks that leaves the room
/// as it was therefore reaches no client.
#[test]
fn a_refresh_that_rebuilds_the_same_room_pushes_nothing() {
    let (mut r, at) = room();
    let viewer = r.join(params("viewer", 17, true), at).unwrap();
    r.take_effects();
    r.tick(at + Duration::from_secs(5));
    assert_eq!(counts(&r.take_effects(), &viewer.sid), vec![1]);

    // Arrival and departure inside one window: the counts the next rebuild computes are the
    // counts already cached.
    let ghost = r
        .join(params("ghost", 17, true), at + Duration::from_secs(6))
        .unwrap();
    r.take_effects();
    r.remove_participant(
        &ghost.sid,
        DisconnectReason::ClientInitiated,
        true,
        at + Duration::from_secs(7),
    );
    r.take_effects();

    r.tick(at + Duration::from_secs(20));
    assert!(
        room_updates(&r.take_effects(), &viewer.sid).is_empty(),
        "Go drops the notification when the rebuilt proto equals the cached one, so a client \
         never sees a room update that says nothing changed"
    );

    // Skipping the push left the window where it was, so the next real change is still rate
    // limited against the last push rather than against the suppressed one.
    r.join(params("third", 17, true), at + Duration::from_secs(21))
        .unwrap();
    assert_eq!(
        counts(&r.take_effects(), &viewer.sid),
        vec![2],
        "sixteen seconds past the last push is outside the interval, so this one is immediate"
    );
}

/// An immediate mark (`MarkDirty(true)`, `room.go:485-487`/`:851`) always refreshes, but it is
/// still a refresh: it clears `dirty`, so the pending deferred one is not sent a second time.
#[test]
fn an_immediate_mark_carries_a_change_that_was_waiting_on_the_ticker() {
    let (mut r, at) = room();
    let viewer = r.join(params("viewer", 17, true), at).unwrap();
    r.take_effects();

    // A plain join defers; a recorder arrival is immediate (`room.go:485-487`).
    r.join(params("late", 17, true), at + Duration::from_secs(1))
        .unwrap();
    r.take_effects();
    r.join(
        {
            let mut p = params("recorder", 17, true);
            p.grants.video.recorder = true;
            p
        },
        at + Duration::from_secs(2),
    )
    .unwrap();
    let pushed = room_updates(&r.take_effects(), &viewer.sid);
    assert_eq!(
        pushed
            .iter()
            .map(|room| room.num_participants)
            .collect::<Vec<_>>(),
        vec![2],
        "the immediate rebuild reads live participants, so it carries the deferred join too; \
         the recorder itself is dependent and outside the count"
    );
    assert!(
        pushed.iter().all(|room| room.active_recording),
        "and the reason it was immediate"
    );

    r.tick(at + Duration::from_secs(20));
    assert!(
        room_updates(&r.take_effects(), &viewer.sid).is_empty(),
        "the deferred mark was satisfied by that refresh, not left over for the ticker"
    );
}

fn pending_recorder_publication() -> (Room, Instant, Joined) {
    let (mut r, at) = room();
    let viewer = r.join(params("viewer", 17, true), at).unwrap();
    r.tick(at + Duration::from_secs(5));
    assert_eq!(counts(&r.take_effects(), &viewer.sid), vec![1]);

    // The recorder's join is immediate, so it pushes at once and re-anchors the window a second
    // past the boundary the ticker is running on.
    let mut grant = params("recorder", 17, true);
    grant.grants.video.recorder = true;
    let rec = r.join(grant, at + Duration::from_secs(6)).unwrap();
    r.take_effects();

    r.handle_request(
        &rec.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(1, "position")),
        at + Duration::from_secs(7),
    );
    assert_eq!(
        r.info().num_publishers,
        1,
        "the count itself is there the moment the publication lands"
    );
    r.take_effects();

    (r, at, viewer)
}

#[test]
fn delayed_tick_checks_elapsed_time_but_stamps_the_scheduled_boundary() {
    let (mut r, at, viewer) = pending_recorder_publication();
    r.tick(at + Duration::from_secs(11));
    let updates = room_updates(&r.take_effects(), &viewer.sid);
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0].num_publishers, 1);
    assert_eq!(r.room_refreshed_at, at + Duration::from_secs(10));
    assert_eq!(r.room_next_publish, at + Duration::from_secs(15));
    r.tick(at + Duration::from_secs(15));
    assert!(room_updates(&r.take_effects(), &viewer.sid).is_empty());
}

/// The ticker belongs to the proxy, not to the window: `NewProtoProxy` starts `worker()`
/// (`protoproxy.go:55-57`) and the tick branch is therefore evaluated on boundaries counted from the
/// room's construction (`:142-157`), while `refreshedAt` only moves when a rebuild changes the object
/// (`:129-131`). A change that arrives just after an immediate push is thus deferred to the *second*
/// boundary past the push rather than to the remainder of one interval. This is what the auto-egress
/// chain's recorder leg measures: the WHIP publisher flips `NumPublishers`
/// (`room.go:1589-1606`) about a second into the room and the oracle's `ListRooms` still reports zero
/// at six and nine seconds and one at twelve.
#[test]
fn a_deferred_rebuild_waits_for_the_next_boundary_rather_than_the_rest_of_the_window() {
    let (mut r, at, viewer) = pending_recorder_publication();
    r.tick(at + Duration::from_secs(10));
    r.tick(at + Duration::from_secs(11));
    assert!(
        room_updates(&r.take_effects(), &viewer.sid).is_empty(),
        "the window ran out at eleven seconds, but the next boundary is at fifteen, so the count \
         stays unpublished"
    );
    r.tick(at + Duration::from_secs(15));
    assert_eq!(
        room_updates(&r.take_effects(), &viewer.sid)
            .iter()
            .map(|room| room.num_publishers)
            .collect::<Vec<_>>(),
        vec![1],
        "and the boundary is what carries it"
    );
}
