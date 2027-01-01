//! One identity's cache slot when a *second* session writes into it.
//!
//! u21f pinned which route a departure row takes; these are the three rules in the same function
//! (`pushAndDequeueUpdates`, `room.go:2515-2569`) that only fire once the cache is keyed by identity
//! (`:2525`) rather than by sid:
//!
//! * a same-sid row older than the held one is dropped (`:2529-2534`) -- a stale read cannot displace a
//!   newer queued row;
//! * a different sid under one identity is the session switch: the held row is rewritten to DISCONNECTED
//!   with `IsSynthesizedDisconnect` (`:2537-2543`) and both rows leave together, forced immediate, which
//!   is why the reference's f5q/f6d watchers saw *one frame of two rows* while the queued route (u21f's
//!   f1s) spreads the same events over the 3 s tick;
//! * with nothing queued but a live member under the identity, a row about the older session is dropped
//!   outright (`:2549-2557`).
//!
//! `CompareParticipant` (`:2464-2492`) orders sessions by join time, then sid, so where two joins here
//! would land in the same wall-clock millisecond the test moves the older row back in time explicitly --
//! the rule is about *which session* a row belongs to, not about the clock.

use super::*;

/// Rows about `subject` that arrived at `to`: `(sid, state, disconnect_reason)`.
fn session_rows(
    effects: &[Effect],
    to: &ParticipantSid,
    subject: &Identity,
) -> Vec<(String, ParticipantState, DisconnectReason)> {
    let mut out = Vec::new();
    for event in signals_to(effects, to) {
        if let SignalEvent::ParticipantUpdate(infos) = event {
            for info in infos.iter().filter(|p| &p.identity == subject) {
                out.push((
                    info.sid.as_str().to_string(),
                    info.state,
                    info.disconnect_reason,
                ));
            }
        }
    }
    out
}

/// How many frames carry a row about `subject` for `to`.
fn frames_about(effects: &[Effect], to: &ParticipantSid, subject: &Identity) -> usize {
    signals_to(effects, to)
        .iter()
        .filter_map(|event| match event {
            SignalEvent::ParticipantUpdate(infos) => Some(infos),
            _ => None,
        })
        .filter(|infos| infos.iter().any(|p| &p.identity == subject))
        .count()
}

/// Legs f4r/f5q: an aborted session whose row is still queued is announced as a synthesised DISCONNECT
/// beside the replacement session's join -- and a client that handles identity-based reconnection never
/// sees that row at all.
#[test]
fn a_rejoin_synthesizes_the_older_sessions_disconnect_and_sends_the_pair_now() {
    let (mut room, now) = room();
    let first = room.join(params("dup", 17, true), now).unwrap();
    let modern = room.join(params("watch17", 17, true), now).unwrap();
    let legacy = room.join(params("watch11", 11, true), now).unwrap();
    // Production derives this from the client protocol (`lk-compat/src/profile.rs:49`, `protocol > 11`),
    // Go's `SupportsIdentityBasedReconnection` (`protocol_version.go:102-104`); the join fixture hardcodes
    // the capability for every protocol, so the legacy watcher is that predicate written back.
    room.participants
        .get_mut(&legacy.sid)
        .unwrap()
        .capabilities
        .identity_based_reconnection = false;
    let who = Identity("dup".into());
    room.remove_participant(
        &first.sid,
        DisconnectReason::ClientInitiated,
        true,
        now + Duration::from_millis(10),
    );
    // u21f's route: a plain member's departure row is queued, not broadcast, so the watchers were not
    // answered at the close and the row is still sitting in the identity's slot.
    let aborted = room.take_effects();
    assert!(
        !any_about(&aborted, &legacy.sid, &who) && !any_about(&aborted, &modern.sid, &who),
        "nothing about this identity reached a watcher before the rejoin"
    );
    // Both joins land in one wall-clock millisecond here and `CompareParticipant` breaks that tie on the
    // sid string (`:2483-2489`), which is random. Move the held row a minute into the past so the slot
    // unambiguously belongs to the older session.
    room.batch_pending
        .iter_mut()
        .find(|(pending, _)| pending == &who)
        .unwrap()
        .1
        .info
        .joined_at_ms -= 60_000;
    let second = room
        .join(params("dup", 17, true), now + Duration::from_millis(20))
        .unwrap();
    assert_ne!(first.sid, second.sid);
    let effects = room.take_effects();
    assert_eq!(
        session_rows(&effects, &legacy.sid, &who),
        vec![
            (
                first.sid.as_str().to_string(),
                ParticipantState::Disconnected,
                DisconnectReason::ClientInitiated
            ),
            (
                second.sid.as_str().to_string(),
                ParticipantState::Joined,
                DisconnectReason::Unknown
            ),
        ],
        "the older row is rewritten to DISCONNECTED and prepended (`:2541-2543`), then the new session's \
         row is appended by the same `shouldSend` tail (`:2559-2562`)"
    );
    assert_eq!(
        frames_about(&effects, &legacy.sid, &who),
        1,
        "both rows ride one frame: u21f's Go leg f5q measured 2 rows in the +210.6 ms frame"
    );
    assert_eq!(
        session_rows(&effects, &modern.sid, &who),
        vec![(
            second.sid.as_str().to_string(),
            ParticipantState::Joined,
            DisconnectReason::Unknown
        )],
        "the filtered chunk drops the synthesised row (`:2584`), so Go's f4r watcher recorded no \
         DISCONNECTED row for the aborted session"
    );
    assert!(
        room.batch_pending
            .iter()
            .all(|(pending, _)| pending != &who),
        "the switch dequeued the slot (`:2561`)"
    );
    room.tick(now + Duration::from_secs(3));
    let late = room.take_effects();
    assert!(
        !any_about(&late, &legacy.sid, &who) && !any_about(&late, &modern.sid, &who),
        "released once: the switch consumed the slot, so the tick has nothing left to repeat"
    );
}

/// `room.go:2529-2534`: the out-of-order guard is on the *version* of the same session, and a row that is
/// not older still replaces the held one (`:2565`).
#[test]
fn an_older_row_for_the_same_session_never_displaces_the_queued_one() {
    let (mut room, now) = room();
    room.join(params("dup", 17, true), now).unwrap();
    room.take_effects();
    let held = room.batch_pending[0].1.info.clone();
    let mut stale = held.clone();
    stale.version = held
        .version
        .checked_sub(1)
        .expect("a join row is version 1");
    stale.metadata = "from-the-past".into();
    assert!(
        room.push_and_dequeue(&stale, false, false).is_empty(),
        "a stale read returns no rows to broadcast"
    );
    assert_eq!(
        room.batch_pending[0].1.info.metadata, held.metadata,
        "and it cannot rewrite the slot either (`:2531-2533`)"
    );
    let mut newer = held.clone();
    newer.version = held.version + 1;
    newer.metadata = "current".into();
    assert!(room.push_and_dequeue(&newer, false, false).is_empty());
    assert_eq!(
        room.batch_pending[0].1.info.metadata, "current",
        "the same session at a newer version replaces the held row, because the slot is one row per \
         identity rather than a history"
    );
}

/// `room.go:2549-2557`: the guard for a row that arrives after its session was already superseded needs
/// no queued slot to fire -- the live member under that identity is enough.
#[test]
fn a_row_for_a_superseded_session_is_dropped_even_with_an_empty_slot() {
    let (mut room, now) = room();
    let old = room.join(params("dup", 17, true), now).unwrap();
    room.tick(now + Duration::from_secs(3));
    room.take_effects();
    // Age the first session on purpose: both joins run in one wall-clock millisecond here, so an unaged
    // row makes `CompareParticipant` tie-break on the random sid string (`:2483-2489`) and the switch below
    // releases either at the join or at a later flush at coin-toss odds (5 of 8 runs took the second route).
    room.participants
        .get_mut(&old.sid)
        .unwrap()
        .info
        .joined_at_ms -= 60_000;
    let current = room
        .join(params("dup", 17, true), now + Duration::from_millis(20))
        .unwrap();
    let live = room.participants[&current.sid].info.clone();
    let effects = room.take_effects();
    assert!(
        any_about(&effects, &current.sid, &live.identity),
        "the setup: the eviction left exactly one slot for this identity, which the switch released beside \
         the synthesised disconnect (`:2537-2543`), so the cache is empty again before the row under test"
    );
    assert!(
        room.batch_pending
            .iter()
            .all(|(pending, _)| pending != &live.identity),
        "nothing is queued for this identity"
    );
    let held = room.batch_pending.clone();
    // A row for the session the rejoin evicted: no cached slot to compare against, but the identity is
    // live under a newer session.
    let mut leftover = live.clone();
    leftover.sid = old.sid.clone();
    leftover.joined_at_ms = live.joined_at_ms - 60_000;
    assert!(room.push_and_dequeue(&leftover, false, false).is_empty());
    assert_eq!(
        room.batch_pending, held,
        "the older session's row is dropped before it can occupy the slot (`:2550-2555`): the room has \
         already announced the newer one, so this would be a step backwards for every watcher"
    );
    // Control on the same branch: nothing is dropped when this *is* the newer session.
    let mut ahead = live.clone();
    ahead.sid = ParticipantSid::from("PA_newer");
    ahead.joined_at_ms = live.joined_at_ms + 60_000;
    assert!(room.push_and_dequeue(&ahead, false, false).is_empty());
    assert_eq!(
        room.batch_pending
            .iter()
            .map(|(pending, row)| (pending.as_str(), row.info.sid.as_str()))
            .collect::<Vec<_>>(),
        vec![("dup", "PA_newer")],
        "a row that is not older is queued like any other non-publisher row"
    );
}

fn any_about(effects: &[Effect], to: &ParticipantSid, subject: &Identity) -> bool {
    signals_to(effects, to).iter().any(|event| {
        matches!(event, SignalEvent::ParticipantUpdate(infos)
            if infos.iter().any(|p| &p.identity == subject))
    })
}
