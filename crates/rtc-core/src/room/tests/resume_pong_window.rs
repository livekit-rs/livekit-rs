//! The resume look-back for replaying DISCONNECTED rows, and the v1.14.1 `last_pong_timestamp`
//! clause that widens it.
//!
//! Go's only consumer of the pong is `ParticipantImpl.GetRecentlyDisconnectedParticipants`
//! (`participant_signal.go:294-329`), which reaches `join.rs`'s replay block through
//! `HandleReconnectAndSendResponse` → `sendDisconnectUpdatesForReconnect` (`:232-239`, gated on
//! `ProtocolVersion.SupportsDisconnectedUpdate()`). Two things matter there and neither is a knob the
//! engine used to have:
//!
//! * the window runs from `TransportManager.LastSeenSignalAt().Add(-3s)` (`:298`), the last signal
//!   *this* participant sent — not from when its socket closed. `UpdateLastSeenSignal` has exactly one
//!   caller (`signalhandler.go:54`), mirrored by `requests.rs:64`, so a client that sends nothing after
//!   joining has a much older basis than its close time;
//! * v1.14.1 added `if lastPongTimestamp > 0 { if lastPongAt := UnixMilli(ts).Add(-1s);
//!   lastPongAt.Before(lastSignalAt) { lastSignalAt = lastPongAt } }` (`:301-305`). Because the pong
//!   replaces the cutoff only when it is *older*, it can lengthen the look-back but never shorten it —
//!   which is the point: Go's own comment says a client that buffered requests moves the signal stamp
//!   to just before the resume while the Pong it actually processed does not move.
//!
//! `Duration` arithmetic is used instead of instant arithmetic because it is equivalent to Go's
//! `min(time)` (`min(a,b)` ⟺ `max(elapsed_a, elapsed_b)`) and cannot underflow a monotonic clock when a
//! client reports a far-past or future-dated stamp.
//!
//! What the walk looks at is the recipient's own `updateCache` (`participant.go:340`), so each scenario
//! below has to get the victim's row *sent* to the resumer for the row to be replayable at all, and the
//! age it compares is the send instant rather than the departure. See `update_cache_replay` for the
//! membership side of that; these cells hold the window arithmetic fixed.

use super::*;

/// Bring both of the session's transports up. ICE on the publisher side is what lets a signal close
/// retire the socket instead of the participant (`join.rs` `signal_closed`); the *primary* one, which
/// `subscriber_primary` puts on the subscribe side, is what stamps `ever_active`
/// (`media_events.rs:528-533`) and so takes the 60 s join-verification deadline (`mod.rs:60`) out of
/// `tick` — otherwise the release tick here would remove the resumer as a failed join.
fn connect(r: &mut Room, sid: &ParticipantSid, now: Instant) {
    let effects = r.take_effects();
    for role in [PcRole::Publisher, PcRole::Subscriber] {
        r.handle_media_event(
            MediaEvent::TransportConnected {
                participant: sid.clone(),
                transport: transport_of(&effects, sid, role),
            },
            now,
        );
    }
    r.take_effects();
}

/// DISCONNECTED rows for `victim` that the resumed participant is sent after this point.
fn replayed(r: &mut Room, resumer: &ParticipantSid, victim: &ParticipantSid) -> usize {
    let effects = r.take_effects();
    signals_to(&effects, resumer)
        .iter()
        .filter_map(|signal| match signal {
            SignalEvent::ParticipantUpdate(infos) => Some(
                infos
                    .iter()
                    .filter(|info| {
                        info.sid == *victim && info.state == ParticipantState::Disconnected
                    })
                    .count(),
            ),
            _ => None,
        })
        .sum()
}

/// Join a resumer and a sacrificial subscriber, then resume the first with `pong`.
///
/// `signal_at` is when the resumer last had an inbound request (its basis), `close_at` when the socket
/// died, `depart_at` when the victim left and `send_at` the batch tick that released the victim's row.
/// All four are offsets from the join, applied in clock order.
///
/// `send_at` is not a detail: the walk reads the resumer's own `updateCache`, and a row enters that cache
/// when it is *sent* (`participant_signal.go:120`), which for a non-publisher departure is the 3 s batch
/// release (`room.go:1745`) rather than the leave. Every age below is measured from `send_at`.
struct Scenario {
    room: Room,
    at: Instant,
    resumer: Joined,
    victim: Joined,
}

fn scenario(signal_at: Option<u64>, close_at: u64, depart_at: u64, send_at: u64) -> Scenario {
    scenario_for_protocol(signal_at, close_at, depart_at, send_at, 16)
}

fn scenario_for_protocol(
    signal_at: Option<u64>,
    close_at: u64,
    depart_at: u64,
    send_at: u64,
    protocol: i32,
) -> Scenario {
    let (mut room, at) = room();
    let mut original = params("returning", protocol, false);
    original.capabilities.disconnected_update = protocol > 8;
    let resumer = room.join(original, at).unwrap();
    let victim = room.join(params("gone", 16, false), at).unwrap();
    connect(&mut room, &resumer.sid, at);
    if let Some(secs) = signal_at {
        room.handle_request(
            &resumer.sid,
            resumer.generation,
            SessionRequest::SignalActivity,
            at + Duration::from_secs(secs),
        );
    }
    let leave = |room: &mut Room| {
        room.handle_request(
            &victim.sid,
            victim.generation,
            SessionRequest::Leave {
                reason: DisconnectReason::ClientInitiated,
            },
            at + Duration::from_secs(depart_at),
        );
    };
    let send = |room: &mut Room| {
        room.tick(at + Duration::from_secs(send_at));
        room.take_effects();
    };
    // The row may be released either side of the close. Before it, the resumer is handed the departure
    // live and the replay only repeats it; after it, the write goes to a sink that is already gone and the
    // replay is the only delivery the client ever gets — which is what caching before the write buys.
    if send_at < close_at {
        leave(&mut room);
        send(&mut room);
        room.signal_closed(
            &resumer.sid,
            resumer.generation,
            at + Duration::from_secs(close_at),
        );
    } else {
        leave(&mut room);
        room.signal_closed(
            &resumer.sid,
            resumer.generation,
            at + Duration::from_secs(close_at),
        );
        send(&mut room);
    }
    room.take_effects();
    Scenario {
        room,
        at,
        resumer,
        victim,
    }
}

fn resume(scenario: &mut Scenario, secs: u64, pong: Option<Duration>) -> usize {
    let mut incoming = params("returning", 16, false);
    incoming.reconnect = true;
    incoming.last_pong_timestamp = pong.map_or(0, |age| crate::util::unix_ms().saturating_sub(age.as_millis() as i64));
    let resumed = scenario
        .room
        .join(incoming, scenario.at + Duration::from_secs(secs))
        .expect("the participant is still in the room to resume into");
    assert_eq!(resumed.sid, scenario.resumer.sid);
    replayed(&mut scenario.room, &resumed.sid, &scenario.victim.sid)
}

/// The basis is the last inbound signal, not the socket close. A client that never sent a request
/// after joining therefore looks back to its join minus 3 s, and a departure it was told about long
/// before the close — which a close-based window drops — is still replayed.
#[test]
fn a_quiet_client_is_measured_from_the_signal_it_last_sent_not_from_its_close() {
    // No inbound request: `last_signal` stays at the join. The victim leaves at +50 s, its row reaches the
    // resumer at the +53 s tick, the socket dies at +60 s and the resume lands at +61 s. The row is 8 s
    // old, while a close-based cutoff would only look back (61−60)+3 = 4 s.
    for pong in [None, Some(Duration::from_secs(0))] {
        let mut scenario = scenario(None, 60, 50, 53);
        assert_eq!(
            resume(&mut scenario, 61, pong),
            1,
            "pong={pong:?}: Go's cutoff is `UnixEpoch`-ish here (`:298` with no request since the join), so the row is inside the window"
        );
    }
}

/// A Pong the client processed *now* must not shorten the window: Go takes the older of the two
/// cutoffs, so `last_pong_timestamp` only ever adds look-back.
#[test]
fn a_fresh_pong_never_shortens_the_window() {
    // Last request at +90 s, the victim's row is released at the +92 s tick, resume at +102 s: the signal
    // window is 15 s and the row is 10 s old.
    let mut without = scenario(Some(90), 101, 89, 92);
    assert_eq!(
        resume(&mut without, 102, None),
        1,
        "the signal-based window alone reaches the row"
    );
    let mut fresh = scenario(Some(90), 101, 89, 92);
    assert_eq!(
        resume(&mut fresh, 102, Some(Duration::from_secs(0))),
        1,
        "a stamp younger than the signal cutoff is ignored (`:302` requires `Before(lastSignalAt)`); \
         letting it replace the cutoff would look back 1 s at a 10 s-old row"
    );
}

/// The v1.14.1 clause itself: a client that buffered requests while offline moves its signal stamp to
/// just before the resume, and only the Pong it confirms having processed reaches back far enough to
/// replay the departure it missed.
#[test]
fn a_stale_pong_reaches_back_past_a_recent_signal_stamp() {
    // Request at +500 s, victim leaves at +100 s and its row is released at the +103 s tick, resume at
    // +502 s: the signal window is 5 s, so without the pong the 399 s-old row is dropped.
    let mut buffered = scenario(Some(500), 501, 100, 103);
    assert_eq!(
        resume(&mut buffered, 502, None),
        0,
        "the signal stamp alone is too new to reach the departure"
    );

    let mut with_pong = scenario(Some(500), 501, 100, 103);
    assert_eq!(
        resume(&mut with_pong, 502, Some(Duration::from_secs(410))),
        1,
        "`last_pong_timestamp` 410 s old puts the cutoff at 411 s back, which covers the 399 s-old row"
    );

    // One second either side of the boundary, because the clause is a comparison and not a heuristic:
    // `Add(-time.Second)` is the whole clock-difference allowance.
    let mut short = scenario(Some(500), 501, 100, 103);
    assert_eq!(
        resume(&mut short, 502, Some(Duration::from_secs(397))),
        0,
        "a 398 s look-back stops 1 s short of the row"
    );
    let mut exact = scenario(Some(500), 501, 100, 103);
    assert_eq!(
        resume(&mut exact, 502, Some(Duration::from_secs(398))),
        1,
        "399 s reaches it exactly (`updatedAt` equal to the cutoff is kept, not skipped)"
    );
}

/// The widened window is still the capability-gated replay, not a new route: a client below
/// `SupportsDisconnectedUpdate()` is sent nothing it did not already have queued.
#[test]
fn the_pong_widens_only_the_capability_gated_replay() {
    let mut ungated = scenario(Some(500), 501, 100, 103);
    assert_eq!(
        resume(&mut ungated, 502, Some(Duration::from_secs(410))),
        1,
        "the same inputs do reach the row once the capability is on"
    );
    let mut gated = scenario_for_protocol(Some(500), 501, 100, 103, 8);
    assert_eq!(
        resume(&mut gated, 502, Some(Duration::from_secs(410))),
        0,
        "`participant_signal.go:232` gates the whole replay, the pong widening included"
    );
}
