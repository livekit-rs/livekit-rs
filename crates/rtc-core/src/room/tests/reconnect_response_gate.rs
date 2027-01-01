//! The resume path's `CanHandleReconnectResponse` gate.
//!
//! Go's predicate (`clientinfo.go:80-88`) is an SDK-label equality plus a three-component version ladder:
//! only a JS client reporting below 1.6.3 is refused. The refusal is not a silent field -- the early return at
//! `participant_signal.go:213-216` goes straight into `reconnectResponseSentAndFlush`, which is what opens the
//! connection, so the resume delivers everything *except* the two writes that follow it: the ReconnectResponse
//! itself and the disconnected replay at `:232-239`.
//!
//! Sealed oracle rows: `out/v1141_rows.txt` legs A (predicate domain), N (nil/absent labels), P (the sink
//! sequence through `HandleReconnectAndSendResponse`) and Q (proof the replay window is open, so an empty P
//! replay means the gate fired rather than that the fixture was empty). Both pins agree, 0 drift.

use super::*;

/// Bring the session's ICE up so the member survives a signal close (`update_cache_replay.rs` does the same).
fn connect(r: &mut Room, sid: &ParticipantSid, now: Instant) {
    let transport = transport_of(&r.take_effects(), sid, PcRole::Publisher);
    r.handle_media_event(
        MediaEvent::TransportConnected {
            participant: sid.clone(),
            transport,
        },
        now,
    );
    r.take_effects();
}

fn leave(r: &mut Room, who: &Joined, at: Instant) {
    r.handle_request(
        &who.sid,
        who.generation,
        SessionRequest::Leave {
            reason: DisconnectReason::ClientInitiated,
        },
        at,
    );
}

/// Resume `identity` with both axes the gated block consults set explicitly.
fn resume(
    r: &mut Room,
    identity: &str,
    at: Instant,
    refused: bool,
    disconnected_update: bool,
) -> Joined {
    let mut incoming = params(identity, 17, false);
    incoming.reconnect = true;
    incoming.capabilities.suppress_reconnect_response = refused;
    incoming.capabilities.disconnected_update = disconnected_update;
    r.join(incoming, at)
        .expect("the member is still in the room to resume into")
}

/// A witness whose update cache holds a released DISCONNECTED row for `victim`, with its signal gone. The
/// replay window is open at this point (`update_cache_replay.rs` pins that shape), so a resume that writes no
/// replay is the gate rather than an empty input.
fn witness_and_departure(legacy: bool, disconnected_update: bool) -> (Room, Joined, ParticipantSid, Instant) {
    let (mut room, at) = room();
    let mut initial = params("witness", 17, false);
    // Resume retains the capabilities negotiated on the original connection.
    initial.capabilities.disconnected_update = disconnected_update;
    initial.capabilities.suppress_reconnect_response = legacy;
    let witness = room.join(initial, at).unwrap();
    let victim = room.join(params("victim", 17, false), at).unwrap();
    connect(&mut room, &witness.sid, at);
    leave(&mut room, &victim, at + Duration::from_secs(1));
    room.tick(at + Duration::from_secs(3));
    assert_eq!(
        room.participants[&witness.sid]
            .update_cache
            .iter_mru()
            .find(|(sid, _)| *sid == &victim.sid)
            .map(|(_, info)| info.state),
        Some(ParticipantState::Disconnected),
        "the batch release wrote the departure row into the witness's cache"
    );
    room.signal_closed(
        &witness.sid,
        witness.generation,
        at + Duration::from_secs(4),
    );
    room.take_effects();
    (room, witness, victim.sid, at)
}

/// The resume frames in order, projected to what distinguishes them.
fn frame_kinds(effects: &[Effect], to: &ParticipantSid) -> Vec<String> {
    signals_to(effects, to)
        .iter()
        .map(|signal| match signal {
            SignalEvent::Reconnect(info) => format!("reconnect(seq={})", info.last_message_seq),
            SignalEvent::ParticipantUpdate(rows) => format!(
                "update({})",
                rows.iter()
                    .map(|r| format!("{}@{}/{:?}", r.sid.0, r.version, r.state))
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            SignalEvent::RoomUpdate(_) => "room".to_string(),
            other => format!("{other:?}")
                .split('(')
                .next()
                .unwrap_or("?")
                .to_string(),
        })
        .collect()
}

fn reconnect_frames(effects: &[Effect], to: &ParticipantSid) -> Vec<u32> {
    signals_to(effects, to)
        .iter()
        .filter_map(|signal| match signal {
            SignalEvent::Reconnect(info) => Some(info.last_message_seq),
            _ => None,
        })
        .collect()
}

fn departure_rows(
    effects: &[Effect],
    to: &ParticipantSid,
    victim: &ParticipantSid,
) -> Vec<ParticipantInfo> {
    signals_to(effects, to)
        .iter()
        .filter_map(|signal| match signal {
            SignalEvent::ParticipantUpdate(rows) => Some(rows.clone()),
            _ => None,
        })
        .flatten()
        .filter(|info| info.sid == *victim && info.state == ParticipantState::Disconnected)
        .collect()
}

/// The refusal: no ReconnectResponse and no replay, but the connection still opens. Go's comment at
/// `participant_signal.go:214` says exactly this -- "no ReconnectResponse opens this connection, so nothing to
/// hold back" -- and the reference's own test asserts `IsReady()` with a zero write count
/// (`participant_internal_test.go:1748-1766`). Oracle row `P|js_old|JS|1.6.2|pv=17|mig=false` shows the same
/// sink content: only the flushed update, no `reconnect` and no trailing replay.
#[test]
fn a_refused_resume_writes_neither_the_response_nor_the_replay() {
    let (mut room, witness, victim, at) = witness_and_departure(true, true);
    let back = resume(
        &mut room,
        "witness",
        at + Duration::from_secs(5),
        true,
        true,
    );
    assert_eq!(back.sid, witness.sid);
    let effects = room.take_effects();
    let frames = frame_kinds(&effects, &back.sid);
    assert_eq!(
        reconnect_frames(&effects, &back.sid),
        Vec::<u32>::new(),
        "P|js_old writes has no `reconnect`: {frames:?}"
    );
    assert_eq!(
        departure_rows(&effects, &back.sid, &victim).len(),
        0,
        "the replay block sits after the early return: {frames:?}"
    );
    assert!(
        room.participants[&back.sid].ready,
        "the flush still opens the connection the response would have opened"
    );
    assert!(
        frames.contains(&"room".to_string()),
        "the resume's room update (`room.go:599`) is outside the gated function: {frames:?}"
    );
    assert_eq!(
        room.participants[&back.sid]
            .update_cache
            .iter_mru()
            .find(|(sid, _)| *sid == &victim)
            .map(|(_, info)| info.state),
        Some(ParticipantState::Disconnected),
        "the refusal is a send decision, not a cache change"
    );
}

/// The same fixture at the bound (oracle row `P|js_at_bound|JS|1.6.3`): the response, the flushed updates,
/// then the replay as its own frame. Without this cell the refusal cell cannot tell a working gate from a
/// fixture that produces nothing to gate.
#[test]
fn the_same_fixture_at_the_bound_writes_the_response_then_the_replay() {
    let (mut room, witness, victim, at) = witness_and_departure(false, true);
    let back = resume(
        &mut room,
        "witness",
        at + Duration::from_secs(5),
        false,
        true,
    );
    assert_eq!(back.sid, witness.sid);
    let effects = room.take_effects();
    assert_eq!(
        reconnect_frames(&effects, &back.sid),
        vec![0],
        "one ReconnectResponse, carrying no reliable sequence"
    );
    assert_eq!(departure_rows(&effects, &back.sid, &victim).len(), 1);
    let frames = frame_kinds(&effects, &back.sid);
    assert_eq!(
        frames.first().map(String::as_str),
        Some("reconnect(seq=0)"),
        "the response is the first frame of the resumed connection: {frames:?}"
    );
    // No placement witness lives here. Go's `:219` runs before the flush is reached at `:224`, but the flush
    // has nothing to reorder against in this fixture: `queued_updates` is only filled while `!ready`
    // (`broadcast.rs:44`), and the resume sets `ready = false` and true again inside one synchronous step, so
    // the queue is structurally empty when it drains. `p.ready = true` at `join.rs` is the sole writer, which is
    // why a cell that primes a row by closing the signal cannot hold it. The response-vs-flush order is graded
    // instead through `resend_data_demand`, the other thing `flush_queued_updates` does: see
    // `data_track_demand.rs::the_demand_resend_survives_a_refused_reconnect_response`.
    // The replay is a frame of its own holding only the cached stub, which is nameless (`:317-322`); the
    // peer-list frame that `Room.ResumeParticipant` sends after it carries full rows (`room.go:594-597`).
    let replay = frames.iter().position(|k| {
        k.starts_with(&format!("update({}@", victim.0)) && k.ends_with("/Disconnected)")
    });
    assert!(
        replay.is_some(),
        "the witness gets its cached departure row back: {frames:?}"
    );
    assert!(
        frames.iter().position(|k| k == "room") > replay,
        "the room update follows the gated block: {frames:?}"
    );
}

/// The two clauses are independent in Go (`:213` guards the response and the whole block below it, `:232`
/// guards only the replay on the capability), so all four corners are asserted. `P|js_new_no_disconnected_update`
/// is the (served, capability-off) row: a response with no replay.
#[test]
fn the_replay_skips_with_the_response_not_with_the_capability() {
    let mut wrong = vec![];
    for (refused, disconnected_update, expect_response, expect_replay) in [
        (true, true, false, false),
        (false, true, true, true),
        (true, false, false, false),
        (false, false, true, false),
    ] {
        let (mut room, _witness, victim, at) = witness_and_departure(refused, disconnected_update);
        let back = resume(
            &mut room,
            "witness",
            at + Duration::from_secs(5),
            refused,
            disconnected_update,
        );
        let effects = room.take_effects();
        let frames = frame_kinds(&effects, &back.sid);
        let got = (
            !reconnect_frames(&effects, &back.sid).is_empty(),
            !departure_rows(&effects, &back.sid, &victim).is_empty(),
        );
        if got != (expect_response, expect_replay) {
            wrong.push(format!(
                "refused={refused} disconnected_update={disconnected_update} want={expect_response}/{expect_replay} got={got:?} frames={frames:?}"
            ));
        }
    }
    // Every corner in one report: the four fixtures are independent, and aborting at the first mismatch
    // would let two mutants that break different corners claim the same red set.
    assert!(
        wrong.is_empty(),
        "2x2 corners disagreed:\n{}",
        wrong.join("\n")
    );
}

/// Readiness is restored, so ordinary fan-out reaches the refused client afterwards. This is the failure a
/// naive "just drop the message" fix produces: the connection would sit forever waiting for a response.
#[test]
fn a_refused_client_still_receives_what_happens_next() {
    let (mut room, witness, _victim, at) = witness_and_departure(true, true);
    let back = resume(
        &mut room,
        "witness",
        at + Duration::from_secs(5),
        true,
        true,
    );
    assert_eq!(back.sid, witness.sid);
    room.take_effects();
    let newcomer = room
        .join(params("newcomer", 17, false), at + Duration::from_secs(6))
        .unwrap();
    // The newcomer is not a publisher, so its row rides the batch release (`room.go:1745`).
    room.tick(at + Duration::from_secs(9));
    let effects = room.take_effects();
    let rows = signals_to(&effects, &back.sid)
        .iter()
        .filter_map(|signal| match signal {
            SignalEvent::ParticipantUpdate(rows) => Some(rows.clone()),
            _ => None,
        })
        .flatten()
        .filter(|info| info.sid == newcomer.sid)
        .collect::<Vec<_>>();
    assert_eq!(
        rows.len(),
        1,
        "the refused resume did not wedge the participant behind a handshake"
    );
    assert_eq!(rows[0].state, ParticipantState::Joined);
    assert!(reconnect_frames(&effects, &back.sid).is_empty());
}

#[test]
fn changing_sdk_metadata_on_resume_does_not_change_the_original_decoder() {
    let (mut room, witness, victim, at) = witness_and_departure(true, true);
    resume(
        &mut room,
        "witness",
        at + Duration::from_secs(5),
        true,
        true,
    );
    assert_eq!(
        departure_rows(&room.take_effects(), &witness.sid, &victim).len(),
        0
    );
    room.signal_closed(
        &witness.sid,
        witness.generation,
        at + Duration::from_secs(6),
    );
    room.take_effects();
    resume(
        &mut room,
        "witness",
        at + Duration::from_secs(7),
        false,
        true,
    );
    assert_eq!(
        departure_rows(&room.take_effects(), &witness.sid, &victim).len(),
        0,
        "replacing the sink retains the original decoder"
    );
}
