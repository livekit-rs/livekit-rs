//! Which route a *departure* row takes through Go's participant-update cache.
//!
//! u21b pinned the cache itself and u21c the number of frames a close costs; neither pinned the route of
//! the departure row. Go is asymmetric there: `onStateChange` broadcasts DISCONNECTED with
//! `broadcastOptions{skipSource: true}` and **without** `immediate` (`room.go:1291`), and
//! `pushAndDequeueUpdates` sends for `shouldSend = isImmediate || (pi.IsPublisher && !throttled)`
//! (`:2526`) with `throttled` forced false for a disconnected row (`:1631`). So a **publisher** departs
//! immediately and a **plain subscriber** is left in `batchedUpdates` for `changeUpdateWorker`, which
//! releases it 3 s later to `r.GetParticipants()` (`:1730-1745`) -- the member is already gone from that
//! list, so the notice is a send about a participant that no longer exists. The engine used to fan the
//! departure out on its own loop; these tests pin the queued route, the publisher control, and the two
//! rules that fall out of the shared cache slot: latest-row-wins and the per-recipient chunk choice
//! (`SendParticipantUpdates`, `:2571-2609`). The last one drives a live duplicate-identity eviction,
//! where that same slot turns the queued row into a synthesised disconnect (`session_switch_cache.rs`
//! covers the rest of that branch).

use super::*;

/// Rows about `subject` that arrived at `to`: `(version, state, disconnect_reason)`.
fn rows_about(
    effects: &[Effect],
    to: &ParticipantSid,
    subject: &Identity,
) -> Vec<(u32, ParticipantState, DisconnectReason)> {
    signals_to(effects, to)
        .iter()
        .filter_map(|event| match event {
            SignalEvent::ParticipantUpdate(infos) => Some(infos),
            _ => None,
        })
        .flatten()
        .filter(|p| &p.identity == subject)
        .map(|p| (p.version, p.state, p.disconnect_reason))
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

/// The measured Go legs f1s/f3l/f7m: a plain member's DISCONNECTED row is absent from the close batch
/// and present in the tick batch, once.
#[test]
fn a_plain_members_departure_row_waits_for_the_batch_worker() {
    let (mut room, now) = room();
    let plain = room.join(params("plain", 17, true), now).unwrap();
    let observer = room.join(params("obs", 17, true), now).unwrap();
    room.take_effects();
    let who = Identity("plain".into());
    room.remove_participant(
        &plain.sid,
        DisconnectReason::ClientInitiated,
        true,
        now + Duration::from_millis(120),
    );
    assert!(
        rows_about(&room.take_effects(), &observer.sid, &who).is_empty(),
        "the departure is an `onStateChange`, which is not immediate, so a non-publisher row is cached \
         instead of broadcast (`room.go:1291`, `:2526`)"
    );
    let held = room
        .batch_pending
        .iter()
        .filter(|(pending, _)| pending == &who)
        .map(|(pending, row)| (pending.clone(), row.clone()))
        .collect::<Vec<_>>();
    assert_eq!(
        held.iter()
            .map(|(pending, row)| (pending.clone(), row.info.state))
            .collect::<Vec<_>>(),
        vec![(who.clone(), ParticipantState::Disconnected)],
        "the queue holds the departure row under the identity Go keys the cache by (`:2525`), and it is \
         still there after the participant was deleted from the room"
    );
    room.tick(now + Duration::from_secs(3));
    let effects = room.take_effects();
    assert_eq!(
        rows_about(&effects, &observer.sid, &who),
        vec![(
            held[0].1.info.version,
            ParticipantState::Disconnected,
            DisconnectReason::ClientInitiated
        )],
        "the tick is what informs the watchers, and it releases the cached row unmodified -- the reason \
         and version the close wrote are what arrives 3 s later"
    );
    assert!(
        signals_to(&effects, &plain.sid).is_empty(),
        "the fan-out goes to `r.GetParticipants()` (`:1745`), which no longer contains the leaver"
    );
    assert!(room.batch_pending.is_empty());
    room.tick(now + Duration::from_secs(6));
    assert!(
        rows_about(&room.take_effects(), &observer.sid, &who).is_empty(),
        "released once: the queue entry is gone, so the notice does not repeat"
    );
}

/// Control leg f2p: the same close for a participant that owns a published handle is immediate, because
/// `pi.IsPublisher && !throttled` holds, and it dequeues the slot rather than joining the queue.
#[test]
fn a_publisher_departure_row_is_fanned_out_at_the_close() {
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
    let published = rows_about(&room.take_effects(), &observer.sid, &who);
    let anchor = published
        .last()
        .expect("the second publish is an immediate publisher row")
        .0;
    room.remove_participant(
        &publisher.sid,
        DisconnectReason::ConnectionTimeout,
        false,
        now + Duration::from_millis(40),
    );
    let effects = room.take_effects();
    assert_eq!(
        rows_about(&effects, &observer.sid, &who)
            .iter()
            .map(|(_, state, _)| *state)
            .collect::<Vec<_>>(),
        vec![ParticipantState::Disconnected],
        "a publisher's departure row clears `shouldSend` (`:2526`), so the watcher learns now"
    );
    assert!(
        rows_about(&effects, &observer.sid, &who)[0].0 > anchor,
        "the row is the post-teardown snapshot, not the publish row already on the wire"
    );
    assert!(
        !room
            .batch_pending
            .iter()
            .any(|(pending, _)| pending == &who),
        "an immediate send deletes the cache slot (`room.go:2561`), so the tick cannot repeat the notice"
    );
    room.tick(now + Duration::from_secs(3));
    assert!(
        rows_about(&room.take_effects(), &observer.sid, &who).is_empty(),
        "u21f's Go leg f2p measured one frame at +4 ms and nothing after the tick"
    );
}

/// The consequence of one slot per identity (`room.go:2565`): a member that joins and leaves inside one
/// window is announced only as DISCONNECTED. Go's f1s tick frame carried sub0's DISCONNECTED row and not
/// its JOINED row.
#[test]
fn a_departure_row_replaces_the_join_row_the_worker_has_not_released() {
    let (mut room, now) = room();
    let plain = room.join(params("plain", 17, true), now).unwrap();
    let observer = room.join(params("obs", 17, true), now).unwrap();
    room.take_effects();
    assert_eq!(
        room.batch_pending
            .iter()
            .map(|(pending, _)| pending.as_str())
            .collect::<Vec<_>>(),
        vec!["plain", "obs"],
        "both JOINED rows are still queued at the moment of the close"
    );
    let who = Identity("plain".into());
    room.remove_participant(&plain.sid, DisconnectReason::ClientInitiated, true, now);
    assert_eq!(
        room.batch_pending
            .iter()
            .filter(|(pending, _)| pending == &who)
            .count(),
        1,
        "the departure overwrote the queued join row instead of queueing beside it"
    );
    room.tick(now + Duration::from_secs(3));
    let effects = room.take_effects();
    assert_eq!(
        rows_about(&effects, &observer.sid, &who)
            .iter()
            .map(|(_, state, _)| *state)
            .collect::<Vec<_>>(),
        vec![ParticipantState::Disconnected],
        "the watcher never learns the member joined: it only sees the departure"
    );
    assert_eq!(
        signals_to(&effects, &observer.sid)
            .iter()
            .filter_map(|event| match event {
                SignalEvent::ParticipantUpdate(infos) => Some(infos.len()),
                _ => None,
            })
            .sum::<usize>(),
        2,
        "one frame carries both slots of the cache: the overwritten departure and the observer's own join"
    );
}

/// Legs f4r/f5q/f6d: a session switch under one identity is announced *together*, and the row set is a
/// property of the recipient, not of the event. `pushAndDequeueUpdates` rewrites the older session's
/// queued row to DISCONNECTED + `IsSynthesizedDisconnect` and forces the pair out (`room.go:2537-2543`);
/// `SendParticipantUpdates` then drops that synthesised row and a skippable close reason for a
/// `SupportsIdentityBasedReconnection()` recipient (`:2582-2588`, `IsCloseNotifySkippable` at `:2428-2430`),
/// so the protocol-17 socket sees the new session alone while the protocol-11 socket sees both.
#[test]
fn a_session_switch_sends_the_pair_now_and_hides_the_synthesized_row_from_a_modern_watcher() {
    let (mut room, now) = room();
    let first = room.join(params("dup", 17, true), now).unwrap();
    let modern = room.join(params("watch17", 17, true), now).unwrap();
    let legacy = room.join(params("watch11", 11, true), now).unwrap();
    // Production computes this from the client protocol (`lk-compat/src/profile.rs:49`, `protocol > 11`),
    // which is Go's `SupportsIdentityBasedReconnection` (`protocol_version.go:102-104`); the join fixture
    // hardcodes the capability for every protocol, so the legacy watcher is that predicate written back.
    room.participants
        .get_mut(&legacy.sid)
        .unwrap()
        .capabilities
        .identity_based_reconnection = false;
    room.take_effects();
    let who = Identity("dup".into());
    // The eviction and the replacement join happen inside one `join` call, i.e. in the same
    // wall-clock millisecond, and `CompareParticipant` breaks an exact join-time tie on the sid string
    // (`room.go:2483-2489`). Age the first session on purpose: the rule is about the *older session*,
    // which real elapsed time normally supplies.
    room.participants
        .get_mut(&first.sid)
        .unwrap()
        .info
        .joined_at_ms -= 60_000;
    let second = room.join(params("dup", 17, true), now).unwrap();
    assert_ne!(first.sid, second.sid);
    let effects = room.take_effects();
    assert_eq!(
        rows_about(&effects, &modern.sid, &who)
            .iter()
            .map(|(_, state, reason)| (*state, *reason))
            .collect::<Vec<_>>(),
        vec![(ParticipantState::Joined, DisconnectReason::Unknown)],
        "the modern chunk drops the synthesised row, so this socket learns of the eviction only as the \
         new session appearing -- u21f's Go leg f6d recorded no DISCONNECTED row for it"
    );
    assert_eq!(
        rows_about(&effects, &legacy.sid, &who)
            .iter()
            .map(|(_, state, reason)| (*state, *reason))
            .collect::<Vec<_>>(),
        vec![
            (
                ParticipantState::Disconnected,
                DisconnectReason::DuplicateIdentity
            ),
            (ParticipantState::Joined, DisconnectReason::Unknown),
        ],
        "the sid-change branch dequeues the queued row and releases it in the same frame as the new \
         session (`:2543`, `:2559-2562`): u21f's Go leg f6d measured 2 rows at +11.6 ms for a legacy watcher"
    );
    assert_eq!(
        room.batch_pending
            .iter()
            .map(|(pending, _)| pending.as_str())
            .collect::<Vec<_>>(),
        vec!["watch17", "watch11"],
        "the switch consumed this identity's slot (`delete(cache, identity)` at `:2561`); the watchers' \
         own join rows are still queued"
    );
    room.tick(now + Duration::from_secs(3));
    assert!(
        rows_about(&room.take_effects(), &legacy.sid, &who)
            .iter()
            .all(|(_, state, _)| *state != ParticipantState::Disconnected),
        "released once: the tick has no departure row left to repeat for the evicted session"
    );
}
