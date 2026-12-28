//! The `publisherUpdateInterval` window: one fan-out row per publisher identity per 100 ms.
//!
//! Go caps a publisher at `pkg/rtc/room.go:67` (`publisherUpdateInterval = 100 * time.Millisecond`)
//! inside `broadcastParticipantState`: `throttled = pi.IsPublisher && !disconnected &&
//! time.Since(r.publisherUpdatesSentAt[identity]) < interval` (`:1631`) feeds `pushAndDequeueUpdates`,
//! which sends for `isImmediate || (pi.IsPublisher && !throttled)` (`:2526`) and otherwise caches the
//! row by identity, latest wins (`:2565`). Three bookkeeping rules ride on the same lock (`:1641-1648`):
//! a departure row deletes the stamp, a row that actually went out for a publisher restamps, and a
//! throttled row arms one `AfterFunc` per room at `sentAt + interval` for `flushPublisherUpdates`
//! (`:1656-1681`), which releases only the rows whose window closed and re-arms for the earliest one
//! that has not. The 3 s `changeUpdateWorker` drains the same cache but skips publisher rows
//! (`:1738`), so nothing but the boundary releases them.

use super::*;

/// Rows about `subject` that arrived at `to`: `(version, data handles, state)`, frame by frame.
fn rows_about(
    effects: &[Effect],
    to: &ParticipantSid,
    subject: &Identity,
) -> Vec<(u32, Vec<u32>, ParticipantState)> {
    signals_to(effects, to)
        .iter()
        .filter_map(|event| match event {
            SignalEvent::ParticipantUpdate(infos) => Some(infos),
            _ => None,
        })
        .flatten()
        .filter(|p| &p.identity == subject)
        .map(|p| {
            (
                p.version,
                p.data_tracks.iter().map(|t| t.pub_handle).collect(),
                p.state,
            )
        })
        .collect()
}

fn publish(room: &mut Room, sid: &ParticipantSid, handle: u32, at: Instant) {
    room.handle_request(
        sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(handle, &format!("dt-{handle}"))),
        at,
    );
}

/// Leg A of the u1x battery, at the unit level: a publish is not itself a publisher row (Go marks
/// after the broadcast, `participant_data_track.go:157-171`), so three publishes in one window are
/// two rows -- the second publish's merged row now, the third's at the boundary.
#[test]
fn three_publisher_rows_in_one_window_arrive_as_two() {
    let (mut room, now) = room();
    let publisher = room.join(params("pub", 17, true), now).unwrap();
    let observer = room.join(params("obs", 17, true), now).unwrap();
    room.take_effects();
    let who = Identity("pub".into());
    publish(&mut room, &publisher.sid, 1, now);
    assert!(
        rows_about(&room.take_effects(), &observer.sid, &who).is_empty(),
        "the row for the first publish is read before `setIsPublisher`, so Go has no reason to send \
         it: it goes to the cache and the second publish ejects it unsent (`room.go:2561`)"
    );
    publish(
        &mut room,
        &publisher.sid,
        2,
        now + Duration::from_millis(20),
    );
    publish(
        &mut room,
        &publisher.sid,
        3,
        now + Duration::from_millis(40),
    );
    let effects = room.take_effects();
    let seen = rows_about(&effects, &observer.sid, &who);
    assert_eq!(
        seen.iter()
            .map(|(_, handles, _)| handles.clone())
            .collect::<Vec<_>>(),
        vec![vec![1, 2]],
        "the marking from the first publish makes the second a publisher row that opens the window; \
         the third is held inside it"
    );
    let held = room.publisher_pending[&who].clone();
    assert_eq!(
        held.info
            .data_tracks
            .iter()
            .map(|t| t.pub_handle)
            .collect::<Vec<_>>(),
        vec![1, 2, 3],
        "the cache keeps the latest row for the identity, not a sid to re-snapshot"
    );
    assert_eq!(
        room.next_publisher_flush,
        Some(now + Duration::from_millis(120)),
        "`room.go:1647` arms the boundary off the stamp, so later rows do not push it out"
    );
    let quiet = room.tick(now + Duration::from_millis(99));
    assert!(
        rows_about(&room.take_effects(), &observer.sid, &who).is_empty(),
        "the window has not run out"
    );
    assert_eq!(quiet, now + Duration::from_millis(120));
    room.flush_due_publisher_updates(now + Duration::from_millis(119));
    assert!(rows_about(&room.take_effects(), &observer.sid, &who).is_empty());
    room.flush_due_publisher_updates(now + Duration::from_millis(120));
    let released = rows_about(&room.take_effects(), &observer.sid, &who);
    assert_eq!(
        released
            .iter()
            .map(|(_, handles, _)| handles.clone())
            .collect::<Vec<_>>(),
        vec![vec![1, 2, 3]],
        "the boundary releases the merged row once"
    );
    assert!(room.publisher_pending.is_empty());
    assert_eq!(
        room.publisher_updates_sent_at[&who],
        now + Duration::from_millis(120),
        "the release starts a new window (`:1672`)"
    );
    assert_eq!(room.next_publisher_flush, None);
}

/// Leg A of the u21h residual: Go keeps **one** timer for the whole room (`publisherUpdatesFlushQueued`,
/// `room.go:1645-1647`), and `flushPublisherUpdates` (`:1656-1678`) releases only the rows whose *own*
/// window has closed, then re-arms for the earliest one still open (`:1675-1677`). Two publishers with
/// staggered windows therefore share one deadline and leave in two steps. The arm is also skipped by a
/// row that goes out (`:1643` wins the exclusive switch), so nothing about a send pushes the timer.
#[test]
fn one_timer_covers_two_publishers_that_leave_in_two_steps() {
    let (mut room, now) = room();
    let a = room.join(params("pa", 17, true), now).unwrap();
    let b = room.join(params("pb", 17, true), now).unwrap();
    let observer = room.join(params("obs", 17, true), now).unwrap();
    room.take_effects();
    let (ida, idb) = (Identity("pa".into()), Identity("pb".into()));
    let handles = |room: &Room, who: &Identity| -> Vec<u32> {
        room.publisher_pending[who]
            .info
            .data_tracks
            .iter()
            .map(|t| t.pub_handle)
            .collect()
    };

    // pa: cached at 0, publisher row (stamp 20) at 20, throttled row at 40 arms the room timer.
    publish(&mut room, &a.sid, 1, now);
    publish(&mut room, &a.sid, 2, now + Duration::from_millis(20));
    publish(&mut room, &a.sid, 3, now + Duration::from_millis(40));
    room.take_effects();
    assert_eq!(
        room.next_publisher_flush,
        Some(now + Duration::from_millis(120)),
        "the arm is `sentAt + interval` (`:1647`), not `now + interval`"
    );

    // pb opens its own window at 60 (a send, which must not touch the timer) and queues at 70 while
    // pa's arm is already in flight.
    publish(&mut room, &b.sid, 1, now + Duration::from_millis(50));
    publish(&mut room, &b.sid, 2, now + Duration::from_millis(60));
    room.take_effects();
    assert_eq!(
        room.next_publisher_flush,
        Some(now + Duration::from_millis(120)),
        "a row that goes out restamps (`:1643-1644`) and leaves the single timer alone"
    );
    publish(&mut room, &b.sid, 3, now + Duration::from_millis(70));
    room.take_effects();
    assert_eq!(
        handles(&room, &idb),
        vec![1, 2, 3],
        "pb is inside its own window"
    );
    assert_eq!(
        room.next_publisher_flush,
        Some(now + Duration::from_millis(120)),
        "`:1645` is `throttled && !publisherUpdatesFlushQueued`, so a second publisher cannot push the \
         deadline the first one armed"
    );

    room.tick(now + Duration::from_millis(120));
    let effects = room.take_effects();
    assert_eq!(
        rows_about(&effects, &observer.sid, &ida)
            .iter()
            .map(|(_, h, _)| h.clone())
            .collect::<Vec<_>>(),
        vec![vec![1, 2, 3]],
        "pa's window closed at the boundary"
    );
    assert!(
        rows_about(&effects, &observer.sid, &idb).is_empty(),
        "pb's row is still 40 ms inside its window, so the flush keeps it (`:1664`)"
    );
    assert_eq!(
        room.next_publisher_flush,
        Some(now + Duration::from_millis(160)),
        "the flush re-arms for the earliest window still open (`:1675-1677`)"
    );
    assert_eq!(
        room.publisher_updates_sent_at[&ida],
        now + Duration::from_millis(120),
        "the release starts pa's new window (`:1672`)"
    );
    assert_eq!(
        room.publisher_updates_sent_at[&idb],
        now + Duration::from_millis(60),
        "pb's stamp is untouched by a flush that did not release it"
    );

    room.tick(now + Duration::from_millis(160));
    let effects = room.take_effects();
    assert_eq!(
        rows_about(&effects, &observer.sid, &idb)
            .iter()
            .map(|(_, h, _)| h.clone())
            .collect::<Vec<_>>(),
        vec![vec![1, 2, 3]],
        "the re-armed timer is what releases pb"
    );
    assert!(room.publisher_pending.is_empty());
    assert_eq!(room.next_publisher_flush, None);
}

/// u21 leg F at the unit level: a lone data-track publish stays in the cache until the 3 s worker, and
/// what that worker sends is the row the push cached (`room.go:2565`, released unmodified at
/// `:1736-1741`) -- not a fresh snapshot of the participant the publish has since flagged.
#[test]
fn a_lone_data_track_publish_is_released_as_the_row_cached_before_the_marking() {
    let (mut room, now) = room();
    let publisher = room.join(params("pub", 17, true), now).unwrap();
    let observer = room.join(params("obs", 17, true), now).unwrap();
    room.take_effects();
    let who = Identity("pub".into());
    let pub_rows = |effects: &[Effect]| -> Vec<(u32, Vec<u32>, bool)> {
        signals_to(effects, &observer.sid)
            .iter()
            .filter_map(|event| match event {
                SignalEvent::ParticipantUpdate(infos) => Some(infos),
                _ => None,
            })
            .flatten()
            .filter(|p| p.identity == who)
            .map(|p| {
                (
                    p.version,
                    p.data_tracks.iter().map(|t| t.pub_handle).collect(),
                    p.is_publisher,
                )
            })
            .collect()
    };

    publish(&mut room, &publisher.sid, 1, now);
    assert!(
        pub_rows(&room.take_effects()).is_empty(),
        "the first publish is not a publisher row yet, so nothing is fanned out"
    );
    assert!(
        room.participants[&publisher.sid].info.is_publisher,
        "the marking did happen, just after the broadcast"
    );
    let queued = room.batch_pending[0].1.clone();
    assert!(
        !queued.info.is_publisher && queued.info.data_tracks.iter().map(|t| t.pub_handle).eq([1]),
        "the held row is the pre-marking snapshot, which is the only thing the tick can send"
    );

    room.tick(now + Duration::from_millis(2_900));
    assert!(
        pub_rows(&room.take_effects()).is_empty(),
        "the subscriber worker runs on its own 3 s tick, not on the publisher window"
    );
    room.tick(now + Duration::from_secs(3));
    assert_eq!(
        pub_rows(&room.take_effects()),
        vec![(queued.info.version, vec![1], false)],
        "the release carries the cached row: still `is_publisher=false`, and no version was spent \
         re-reading the participant"
    );

    publish(&mut room, &publisher.sid, 2, now + Duration::from_secs(4));
    assert_eq!(
        pub_rows(&room.take_effects()),
        vec![(queued.info.version + 1, vec![1, 2], true)],
        "the marking the release left unconsumed is what bumps the next row, exactly once"
    );
}

/// Leg C plus leg E: an unpublish and the departure row follow the same rules -- the teardown row
/// waits for the boundary, and a departure row is exempt and absorbs whatever is held.
#[test]
fn a_departure_row_absorbs_the_held_publisher_row() {
    let (mut room, now) = room();
    let publisher = room.join(params("pub", 17, true), now).unwrap();
    let observer = room.join(params("obs", 17, true), now).unwrap();
    room.take_effects();
    let who = Identity("pub".into());
    publish(&mut room, &publisher.sid, 1, now);
    publish(
        &mut room,
        &publisher.sid,
        2,
        now + Duration::from_millis(20),
    );
    room.take_effects();
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::UnpublishDataTrack {
            token: 71,
            pub_handle: 1,
        },
        now + Duration::from_millis(40),
    );
    assert_eq!(
        room.publisher_pending[&who]
            .info
            .data_tracks
            .iter()
            .map(|t| t.pub_handle)
            .collect::<Vec<_>>(),
        vec![2],
        "the teardown row replaces the held row in the identity-keyed cache"
    );
    room.remove_participant(
        &publisher.sid,
        DisconnectReason::ClientInitiated,
        true,
        now + Duration::from_millis(60),
    );
    let released = rows_about(&room.take_effects(), &observer.sid, &who);
    assert_eq!(
        released
            .iter()
            .map(|(_, handles, state)| (handles.clone(), *state))
            .collect::<Vec<_>>(),
        vec![(Vec::new(), ParticipantState::Disconnected)],
        "`room.go:1631` exempts the departure row, and the immediate send dequeues the held row -- the \
         per-track teardown rows in between were throttled and superseded, so the observer sees the \
         same single `data_handles: []` DISCONNECTED row the u1x Go leg E recorded"
    );
    assert!(room.publisher_pending.is_empty());
    assert!(
        !room.publisher_updates_sent_at.contains_key(&who),
        "a departure row deletes the stamp (`:1642`), so the identity's next join is not throttled"
    );
    assert!(
        room.next_publisher_flush.is_some(),
        "the armed boundary stays armed: Go clears `publisherUpdatesFlushQueued` only inside the \
         timer (`room.go:1658`), and that run finds the entry gone"
    );
    room.tick(now + Duration::from_millis(500));
    assert!(
        rows_about(&room.take_effects(), &observer.sid, &who).is_empty(),
        "nothing is left for the boundary to release"
    );
}

/// The control: the window belongs to publisher rows only, so the shapes that u1x leg D and the
/// plain-join batching keep their existing timing.
#[test]
fn the_window_leaves_non_publisher_rows_to_the_batch_worker() {
    let (mut room, now) = room();
    let member = room.join(params("plain", 17, true), now).unwrap();
    let observer = room.join(params("obs", 17, true), now).unwrap();
    room.take_effects();
    let who = room.participants[&member.sid].info.identity.clone();
    room.api_update_participant(&who, "renamed", "", &BTreeMap::new(), None, now)
        .unwrap();
    room.api_update_participant(&who, "again", "", &BTreeMap::new(), None, now)
        .unwrap();
    let effects = room.take_effects();
    assert_eq!(
        rows_about(&effects, &observer.sid, &who).len(),
        2,
        "`onParticipantUpdate` is `immediate`, which bypasses the throttle on both calls"
    );
    assert!(room.publisher_updates_sent_at.is_empty());
    assert!(room.publisher_pending.is_empty());
    assert!(
        !room
            .batch_pending
            .iter()
            .any(|(pending, _)| pending == &who),
        "the plain member's queued JOINED row left the batch queue only because the immediate API \
         fan-out dequeued it (`room.go:2561`), never because a publisher window released it"
    );
    assert_eq!(
        room.batch_pending
            .iter()
            .map(|(pending, row)| (pending.clone(), row.info.version))
            .collect::<Vec<_>>(),
        vec![(
            Identity("obs".into()),
            room.participants[&observer.sid].info.version
        )],
        "the observer's own queued row is still the 3 s worker's to release, and it is held as a row"
    );
    room.tick(now + Duration::from_millis(120));
    assert!(
        rows_about(&room.take_effects(), &observer.sid, &who).is_empty(),
        "a non-publisher row is not released at 100 ms"
    );
}

/// Go restamps the window for an immediate publisher row too (`:1643-1644`), which is what makes the
/// second half of u1x leg D and an interleaved API write delay the next publish.
#[test]
fn an_immediate_publisher_row_restarts_the_window() {
    let (mut room, now) = room();
    let publisher = room.join(params("pub", 17, true), now).unwrap();
    let observer = room.join(params("obs", 17, true), now).unwrap();
    room.take_effects();
    let who = Identity("pub".into());
    publish(&mut room, &publisher.sid, 1, now);
    room.api_update_participant(
        &who,
        "",
        "meta",
        &BTreeMap::new(),
        None,
        now + Duration::from_millis(50),
    )
    .unwrap();
    let effects = room.take_effects();
    assert_eq!(
        rows_about(&effects, &observer.sid, &who)
            .iter()
            .map(|(_, handles, _)| handles.clone())
            .collect::<Vec<_>>(),
        vec![vec![1]],
        "the API row goes out immediately and restamps the window (`:1643-1644`), and it is the only \
         row so far: it dequeues the publish's cached row instead of joining a second one"
    );
    assert_eq!(
        room.publisher_updates_sent_at[&who],
        now + Duration::from_millis(50)
    );
    publish(
        &mut room,
        &publisher.sid,
        2,
        now + Duration::from_millis(90),
    );
    let effects = room.take_effects();
    assert_eq!(
        rows_about(&effects, &observer.sid, &who).len(),
        0,
        "90 ms after the join is 40 ms after the stamp, so this row waits for `sentAt + 100 ms`"
    );
    room.tick(now + Duration::from_millis(151));
    let released = rows_about(&room.take_effects(), &observer.sid, &who);
    assert_eq!(
        released
            .iter()
            .map(|(_, handles, _)| handles.clone())
            .collect::<Vec<_>>(),
        vec![vec![1, 2]],
        "the boundary is measured from the restamp, not from the first row of the join"
    );
}

/// Legs d3Lx/d3Sx of the u21c battery, at the unit level. Upstream guards the per-track unpublish
/// announcement with `!p.IsClosed()` (`room.go:1215`, `:1262`), and `UpDataTrackManager.Close()`
/// (`participant.go:1748`) drops the handles without `dirty.Store` -- that marking lives in the
/// request handler (`participant_data_track.go:205`). So a publisher leaves with its handles shed
/// silently, and what its departure row costs depends on *who* closed it:
/// `Room.RemoveParticipant` clears the participant listener (`room.go:1555`) before it drives
/// `p.Close()` (`:1558`), so the per-track hook cannot reach the room and the single `sendUpdates`
/// read at `:1560-1564` is the whole cost. Measured on the reference: 3 handles + leave = 3 -> 4.
#[test]
fn a_closing_publisher_sheds_its_handles_without_a_row() {
    let (mut room, now) = room();
    let publisher = room.join(params("pub", 17, true), now).unwrap();
    let observer = room.join(params("obs", 17, true), now).unwrap();
    room.take_effects();
    let who = Identity("pub".into());
    publish(&mut room, &publisher.sid, 1, now);
    publish(
        &mut room,
        &publisher.sid,
        2,
        now + Duration::from_millis(20),
    );
    let seen = rows_about(&room.take_effects(), &observer.sid, &who);
    assert_eq!(seen[0], (2, vec![1, 2], ParticipantState::Joined));
    publish(
        &mut room,
        &publisher.sid,
        3,
        now + Duration::from_millis(40),
    );
    assert!(
        rows_about(&room.take_effects(), &observer.sid, &who).is_empty(),
        "the third publish is inside the window, so nothing is on the wire yet"
    );
    // The held row is what the departure dequeues unsent (`room.go:2561`), so the bumps below are
    // measured against it rather than against the row already on the wire.
    let held = room.publisher_pending[&who].clone();
    room.remove_participant(
        &publisher.sid,
        DisconnectReason::ClientInitiated,
        false,
        now + Duration::from_millis(60),
    );
    let seen = rows_about(&room.take_effects(), &observer.sid, &who);
    assert_eq!(
        seen.iter()
            .map(|(_, handles, state)| (handles.clone(), *state))
            .collect::<Vec<_>>(),
        vec![(vec![], ParticipantState::Disconnected)],
        "no handle-by-handle shrink row: Go's teardown is silent for a closed participant and the \
         departure row carries the empty list"
    );
    assert_eq!(
        seen[0].0,
        held.info.version + 1,
        "the eviction is silent, so the leftover mark from the last publish and the state change \
         collapse into the one `sendUpdates` read (`room.go:1560-1564`): u21c leg d3Lx measures Go at \
         3 -> 4 for three handles and d6Lx at 6 -> 7 for six, i.e. count-independent."
    );
    assert!(
        room.get_participant_stored(&who).is_err(),
        "the room-store row is deleted on the way out (`roommanager.go:643`); on this route it is \
         never even rewritten, because Go's cleared listener (`room.go:1555`) leaves the store alone"
    );
}

/// The other arm of the same data legs: u21b n3 / u21c d3Sx. Transport death closes with the
/// listener attached, so the unguarded `onParticipantChanged` (`room.go:1264-1266`) does spend the
/// mark the last publish left behind before the state change adds its own -- 3 -> 5 for three
/// handles, and `UpDataTrackManager.Close()` still marks nothing, so the count stays irrelevant.
#[test]
fn a_transport_death_spends_the_leftover_data_mark_before_the_departure_row() {
    let (mut room, now) = room();
    let publisher = room.join(params("pub", 17, true), now).unwrap();
    let observer = room.join(params("obs", 17, true), now).unwrap();
    room.take_effects();
    let who = Identity("pub".into());
    for handle in 1..=3u32 {
        publish(
            &mut room,
            &publisher.sid,
            handle,
            now + Duration::from_millis(20 * u64::from(handle)),
        );
    }
    // Drain the row the second publish ejected, so only the departure is left on the wire.
    room.take_effects();
    let held = room.publisher_pending[&who].clone();
    room.remove_participant(
        &publisher.sid,
        DisconnectReason::ConnectionTimeout,
        false,
        now + Duration::from_millis(100),
    );
    let effects = room.take_effects();
    let seen = rows_about(&effects, &observer.sid, &who);
    assert!(
        signals_to(&effects, &publisher.sid)
            .iter()
            .all(|s| !matches!(s, SignalEvent::DataTrackUnpublished(_))),
        "field 28 belongs to the request handler alone (`participant_data_track.go:203`), so a \
         closing publisher is never answered for its own handles"
    );
    assert_eq!(
        seen.iter()
            .map(|(_, handles, state)| (handles.clone(), *state))
            .collect::<Vec<_>>(),
        vec![(vec![], ParticipantState::Disconnected)]
    );
    assert_eq!(
        seen[0].0,
        held.info.version + 2,
        "two versions for three handles: the teardown read plus the state change"
    );
}

/// Legs q3R/q6R of the u21d battery, at the unit level. A `SetPermission` that revokes
/// `canPublishData` reaches each handle through `UpDataTrackManager.RemovePublishedDataTrack`
/// (`participant.go:985-989` -> `updatatrackmanager.go:119-134`), which neither answers field 28 nor
/// marks the participant: the whole call owns one `dirty.Store(true)` (`participant.go:954`). So the
/// per-handle broadcasts Go still sends (`room.go:1262`, unguarded because the participant is open)
/// are reads against one flag, and 3 handles and 6 handles both cost a single version.
#[test]
fn a_permission_revoke_costs_one_version_whatever_the_handle_count() {
    for handles in [3u32, 6] {
        let (mut room, now) = room();
        let publisher = room.join(params("pub", 17, true), now).unwrap();
        let observer = room.join(params("obs", 17, true), now).unwrap();
        room.take_effects();
        let who = Identity("pub".into());
        for handle in 1..=handles {
            publish(
                &mut room,
                &publisher.sid,
                handle,
                now + Duration::from_millis(20 * u64::from(handle)),
            );
        }
        room.tick(now + Duration::from_millis(151));
        let released = rows_about(&room.take_effects(), &observer.sid, &who);
        let anchor = released
            .last()
            .expect("the window released the publish row")
            .0;
        let mut permission = room.participants[&publisher.sid].info.permission.clone();
        permission.can_publish_data = false;
        let info = room
            .api_update_participant(&who, "", "", &BTreeMap::new(), Some(permission), now)
            .unwrap();
        let effects = room.take_effects();
        assert!(
            signals_to(&effects, &publisher.sid)
                .iter()
                .all(|s| !matches!(s, SignalEvent::DataTrackUnpublished(_))),
            "handles {handles}: Go's only sender of `UnpublishDataTrackResponse` is the request \
             handler (`participant_data_track.go:176-206`)"
        );
        let rows = rows_about(&effects, &observer.sid, &who);
        assert!(
            rows.iter().all(|(version, _, _)| *version == anchor + 1),
            "handles {handles}: every row the revoke releases is one version past the anchor, got {rows:?}"
        );
        assert_eq!(
            rows.last().map(|(_, handles, _)| handles.clone()),
            Some(Vec::new()),
            "the last row is the shrunken one"
        );
        assert_eq!(info.version, anchor + 1);
        assert!(info.data_tracks.is_empty());
    }
}

/// Legs q3R/q6R on a clock that runs forward, and the reason u21d saw one row where Go saw two. The
/// signal-only publisher of the battery never establishes a media peer connection, so Go's recomputed
/// value at `participant.go:961` (`canPublish && TransportManager.IsPublisherEstablished()`) is false --
/// but Go only *stores* it at `:992`, after the media loop (`:965-970`), the subscription reconcile
/// (`:971-983`) and the data-handle loop (`:985-989`). Every broadcast those loops raise therefore
/// carries the flag the publish set (`participant_data.go:137`), and for a stale window that makes the
/// first one leave immediately (`!throttled` in `shouldSend`, `room.go:2526`) and restamp (`:1643`)
/// while the rest collapse into one slot (`:2565`) that the `OnParticipantUpdate` fan-out (`:994`,
/// `immediate`) dequeues: two rows, one version. Which handle survives is Go's map order, so the ladder
/// is graded on counts like the battery. The existing revoke test above lands at the fixture's own
/// `now`, where the stamp is in the future, and cannot separate them.
#[test]
fn a_revoke_outside_the_window_releases_its_first_row_immediately() {
    for handles in [3u32, 6] {
        let (mut room, now) = room();
        let publisher = room.join(params("pub", 17, true), now).unwrap();
        let observer = room.join(params("obs", 17, true), now).unwrap();
        room.take_effects();
        let who = Identity("pub".into());
        for handle in 1..=handles {
            publish(
                &mut room,
                &publisher.sid,
                handle,
                now + Duration::from_millis(20 * u64::from(handle)),
            );
        }
        assert!(
            room.participants[&publisher.sid].info.is_publisher,
            "handles {handles}: the publish itself makes the participant a publisher, which is the \
             flag Go still holds while the revoke's loops broadcast"
        );
        // Drain the publish windows so the stamp is old and nothing is cached before the revoke.
        let mut anchor = None;
        for offset in [151, 300] {
            room.tick(now + Duration::from_millis(offset));
            let effects = room.take_effects();
            let rows = rows_about(&effects, &observer.sid, &who);
            if let Some((version, _, _)) = rows.last() {
                anchor = Some(*version);
            }
        }
        let anchor = anchor.expect("the windows released the publish rows");
        let mut permission = room.participants[&publisher.sid].info.permission.clone();
        permission.can_publish_data = false;
        let at = now + Duration::from_millis(700);
        let info = room
            .api_update_participant(&who, "", "", &BTreeMap::new(), Some(permission), at)
            .unwrap();
        let mut ladder: Vec<(u32, usize)> = rows_about(&room.take_effects(), &observer.sid, &who)
            .into_iter()
            .map(|(version, handles, _)| (version, handles.len()))
            .collect();
        let at_revoke = ladder.len();
        room.tick(at + Duration::from_millis(120));
        ladder.extend(
            rows_about(&room.take_effects(), &observer.sid, &who)
                .into_iter()
                .map(|(version, handles, _)| (version, handles.len())),
        );
        assert_eq!(
            ladder,
            vec![(anchor + 1, (handles - 1) as usize), (anchor + 1, 0)],
            "handles {handles}: {at_revoke} row(s) left at the revoke and {} after it, where Go's \
             ladder is the shrunken handle set released unthrottled then the empty one riding the \
             permission row",
            ladder.len() - at_revoke,
        );
        assert!(
            !info.is_publisher,
            "handles {handles}: the recomputed flag still lands -- it is only moved after the loops"
        );
    }
}

/// A publisher holding two real media tracks, with its observer and the publisher window settled so
/// the version anchor carries no unspent mark. Both legs of u21c start from this shape.
fn media_publisher() -> (Room, Instant, Identity, ParticipantSid, ParticipantSid) {
    let (mut room, now) = room();
    let publisher = room.join(params("mpub", 17, true), now).unwrap();
    let observer = room.join(params("mobs", 17, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &publisher.sid, PcRole::Single);
    for (cid, kind, mid) in [
        ("audio", TrackKind::Audio, "0"),
        ("video", TrackKind::Video, "1"),
    ] {
        room.handle_request(
            &publisher.sid,
            publisher.generation,
            SessionRequest::AddTrack(add_track(
                cid,
                kind,
                if kind == TrackKind::Video {
                    TrackSource::Camera
                } else {
                    TrackSource::Microphone
                },
            )),
            now,
        );
        room.media_arrives(
            RemoteMedia {
                registration: crate::media_api::PublicationRegistration::SdpReceiver,
                receiver_ssrc: None,
                participant: publisher.sid.clone(),
                transport,
                mid: mid.into(),
                kind,
                msid_track_id: cid.into(),
                rids: vec![],
                mime_type: if kind == TrackKind::Video {
                    "video/vp8".into()
                } else {
                    "audio/opus".into()
                },
            },
            now,
        );
    }
    room.take_effects();
    room.tick(now + Duration::from_millis(120));
    room.take_effects();
    (
        room,
        now,
        Identity("mpub".into()),
        publisher.sid,
        observer.sid,
    )
}

fn media_version(room: &Room, sid: &ParticipantSid) -> u32 {
    room.participants[sid].info.version
}

/// Legs m1d..m3d vs m1k..m3k of the u21c battery: the *route* decides what a media teardown costs.
/// `Room.RemoveParticipant` evicts the listener before closing, so the per-track hook
/// (`participant.go:4133/4141`) marks but reads nothing and the reference costs +1 for 1, 2 and 3
/// tracks alike; a transport death closes with the hook live, so each track takes the unguarded
/// `onParticipantChanged` read (`room.go:1218-1220`) and the reference costs +N+1 (m1k +2, m2k +3,
/// m3k +4).
#[test]
fn an_eviction_costs_one_media_version_and_a_transport_death_one_per_track() {
    let (mut room, now, who, publisher, observer) = media_publisher();
    assert_eq!(
        room.participants[&publisher].info.tracks.len(),
        2,
        "the fixture publishes media, not just an AddTrack acknowledgement"
    );
    let before = media_version(&room, &publisher);
    room.remove_participant(&publisher, DisconnectReason::ClientInitiated, false, now);
    let seen = rows_about(&room.take_effects(), &observer, &who);
    assert_eq!(
        seen.iter().map(|(_, _, state)| *state).collect::<Vec<_>>(),
        vec![ParticipantState::Disconnected],
        "the room-evicted publisher never announces its track-by-track shrink"
    );
    assert_eq!(
        seen[0].0,
        before + 1,
        "one version for two tracks: only `sendUpdates` reads (`room.go:1560-1564`)"
    );

    let (mut room, now, who, publisher, observer) = media_publisher();
    let before = media_version(&room, &publisher);
    room.remove_participant(&publisher, DisconnectReason::ConnectionTimeout, false, now);
    let seen = rows_about(&room.take_effects(), &observer, &who);
    assert_eq!(
        seen.iter().map(|(_, _, state)| *state).collect::<Vec<_>>(),
        vec![ParticipantState::Disconnected]
    );
    assert_eq!(
        seen[0].0,
        before + 3,
        "the transport death keeps the listener, so +1 per track plus the departure read: u21c m2k"
    );
}
