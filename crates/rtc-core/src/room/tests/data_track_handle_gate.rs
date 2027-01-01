//! `isValidDataTrackHandle` on both request routes (`participant_data_track.go:29-31`).
//!
//! v1.14.1 gates the *unpublish* route at `:177`, before the narrowing lookup at `:189`; v1.13.10 has no
//! helper at all and narrows straight into the lookup at its `:142`. `pub_handle` is a client-supplied
//! `uint32`, so skipping the gate is not cosmetic: `65537` aliases a track legitimately published under `1`
//! and destroys it. The oracle probe measured exactly that on both trees
//! (`~/Library/Caches/livekit-artifacts/u22u-data-track-handle-20261228T082507Z-20573/out/`): v1.14.1 answers
//! `INVALID_HANDLE` and keeps `len=2 handle1=yes`, v1.13.10 answers nothing and leaves `len=1 handle1=no`.
//!
//! The manager route (Go's `participant.go:985-989`, Rust's `DataUnpub::Manager`) holds the track object
//! already and never consults the predicate, so the gate belongs to the request arm only.

use super::*;

/// Handles a `uint32` client can send that are outside `h > 0 && h <= 65535`.
const OUT_OF_DOMAIN: [u32; 5] = [0, 65536, 65537, 131071, u32::MAX];

fn handles(room: &Room, sid: &ParticipantSid) -> Vec<u32> {
    room.participants[sid]
        .info
        .data_tracks
        .iter()
        .map(|t| t.pub_handle)
        .collect()
}

fn unpublish(room: &mut Room, sid: &ParticipantSid, handle: u32, now: Instant) -> Vec<SignalEvent> {
    room.handle_request(
        sid,
        SessionGeneration::default(),
        SessionRequest::UnpublishDataTrack {
            token: 92,
            pub_handle: handle,
        },
        now,
    );
    signals_to(&room.take_effects(), sid)
}

/// The refusal this unit is about: exactly one `RequestResponse`, and no unpublication announced.
fn refusal(room: &mut Room, sid: &ParticipantSid, handle: u32, now: Instant) -> SignalEvent {
    let signals = unpublish(room, sid, handle, now);
    let refusals: Vec<_> = signals
        .iter()
        .filter(|s| matches!(s, SignalEvent::RequestResponse { .. }))
        .cloned()
        .collect();
    assert!(
        refusals.len() == 1,
        "handle {handle}: {} refusals, Go produces exactly one",
        refusals.len()
    );
    assert!(
        !signals
            .iter()
            .any(|s| matches!(s, SignalEvent::DataTrackUnpublished(_))),
        "handle {handle}: an out-of-domain handle must not announce an unpublication"
    );
    refusals.into_iter().next().unwrap()
}

/// `outcome`, `message`, `request_id`, `token` -- the last is how the adapter finds the request it echoes
/// (`encode.rs`'s `cache.take(token)`), so a refusal that drops it stops naming the request Go clones.
fn outcome_of(signal: &SignalEvent) -> (RequestOutcome, String, u32, u32) {
    let SignalEvent::RequestResponse {
        outcome,
        message,
        request_id,
        token,
    } = signal
    else {
        unreachable!("only refusals are inspected here")
    };
    (*outcome, message.clone(), *request_id, *token)
}

/// Leg B: the refused handles carry Go's exact reason and text, and no `request_id` -- upstream calls
/// `sendRequestResponse` without one, so the frame answers a request the client never numbered.
#[test]
fn unpublish_refuses_every_handle_outside_the_uint16_domain() {
    let (mut room, now) = room();
    let publisher = room.join(params("domain", 17, true), now).unwrap();
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(1, "one")),
        now,
    );
    room.take_effects();
    let mut wrong = vec![];
    for handle in OUT_OF_DOMAIN {
        let (outcome, message, request_id, token) =
            outcome_of(&refusal(&mut room, &publisher.sid, handle, now));
        if outcome != RequestOutcome::InvalidHandle {
            wrong.push(format!("handle {handle}: {outcome:?}"));
        }
        if message != "handle should be > 0 AND < 65536" {
            wrong.push(format!("handle {handle}: message {message:?}"));
        }
        if request_id != 0 {
            wrong.push(format!("handle {handle}: request_id {request_id}"));
        }
        if token != 92 {
            wrong.push(format!("handle {handle}: echo token {token}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "unpublish domain gate: {}",
        wrong.join(", ")
    );
    assert_eq!(handles(&room, &publisher.sid), vec![1]);
}

/// The reason the gate is not cosmetic: `65537` narrows onto `1` and `131071`/`u32::MAX` onto `65535`, so an
/// implementation that validates after narrowing answers the refusal *and* drops the track.
#[test]
fn an_out_of_range_handle_never_destroys_the_track_it_wraps_onto() {
    let (mut room, now) = room();
    let publisher = room.join(params("alias", 17, true), now).unwrap();
    for (handle, name) in [(1u32, "one"), (65535, "max")] {
        room.handle_request(
            &publisher.sid,
            SessionGeneration::default(),
            SessionRequest::PublishDataTrack(data_publish(handle, name)),
            now,
        );
        room.take_effects();
    }
    assert_eq!(handles(&room, &publisher.sid), vec![1, 65535]);
    let mut lost = vec![];
    for handle in OUT_OF_DOMAIN {
        refusal(&mut room, &publisher.sid, handle, now);
        if handles(&room, &publisher.sid) != [1, 65535] {
            lost.push(format!(
                "handle {handle} left {:?}",
                handles(&room, &publisher.sid)
            ));
        }
    }
    assert!(lost.is_empty(), "aliasing unpublish: {}", lost.join(", "));
}

/// Leg B/D2: the gate precedes the lookup, so a handle that narrows onto nothing is refused as
/// `INVALID_HANDLE` rather than answered `NOT_FOUND` -- v1.13.10 answers `NOT_FOUND` for exactly these, which
/// is the pin delta that grades the order -- while an in-domain handle with no track still reaches the
/// lookup, whose refusal carries no message (Go sets only `Reason` and the cloned request, `:192-197`).
#[test]
fn the_domain_gate_precedes_the_lookup_and_not_found_survives_it() {
    let (mut room, now) = room();
    let publisher = room.join(params("order", 17, true), now).unwrap();
    for handle in OUT_OF_DOMAIN {
        let (outcome, _, _, _) = outcome_of(&refusal(&mut room, &publisher.sid, handle, now));
        assert_eq!(
            outcome,
            RequestOutcome::InvalidHandle,
            "handle {handle} must be refused before any lookup"
        );
    }
    let signals = unpublish(&mut room, &publisher.sid, 2, now);
    let refusals: Vec<_> = signals
        .iter()
        .filter(|s| matches!(s, SignalEvent::RequestResponse { .. }))
        .map(outcome_of)
        .collect();
    assert_eq!(
        refusals,
        vec![(RequestOutcome::NotFound, String::new(), 0, 92)],
        "a valid handle that names no track keeps the lookup's own answer"
    );
}

/// The domain edges are usable on both routes: `1` and `65535` publish and unpublish without a refusal, so
/// the bound is inclusive at `65535` and exclusive at `0` on *each* route, not just on publish.
#[test]
fn the_domain_edges_are_publishable_and_unpublishable_on_both_routes() {
    let (mut room, now) = room();
    let publisher = room.join(params("edges", 17, true), now).unwrap();
    for handle in [1u32, 65535] {
        room.handle_request(
            &publisher.sid,
            SessionGeneration::default(),
            SessionRequest::PublishDataTrack(data_publish(handle, "edge")),
            now,
        );
        let signals = signals_to(&room.take_effects(), &publisher.sid);
        assert!(
            signals
                .iter()
                .any(|s| matches!(s, SignalEvent::DataTrackPublished(t) if t.pub_handle == handle)),
            "handle {handle} is inside the domain and must publish"
        );
        assert!(
            !signals.iter().any(|s| matches!(
                s,
                SignalEvent::RequestResponse {
                    outcome: RequestOutcome::InvalidHandle,
                    ..
                }
            )),
            "handle {handle} must not be refused on publish"
        );
        let signals = unpublish(&mut room, &publisher.sid, handle, now);
        assert!(
            signals.iter().any(
                |s| matches!(s, SignalEvent::DataTrackUnpublished(t) if t.pub_handle == handle)
            ),
            "handle {handle} must unpublish by itself"
        );
        assert!(
            !signals.iter().any(|s| matches!(
                s,
                SignalEvent::RequestResponse {
                    outcome: RequestOutcome::InvalidHandle,
                    ..
                }
            )),
            "handle {handle} must not be refused on unpublish"
        );
    }
    assert!(handles(&room, &publisher.sid).is_empty());
}

/// Both routes read one predicate, so the set of handles either refuses as `INVALID_HANDLE` is the same set.
/// Go expresses that sharing as a single `isValidDataTrackHandle` call site pair; restating the bound in one
/// arm is the drift this cell exists to catch.
#[test]
fn both_request_routes_refuse_the_same_handle_domain() {
    let (mut room, now) = room();
    let publisher = room.join(params("shared", 17, true), now).unwrap();
    let mut publish_refused = vec![];
    let mut unpublish_refused = vec![];
    for handle in [1u32, 65535, 0, 65536, 65537, 131071, u32::MAX] {
        room.handle_request(
            &publisher.sid,
            SessionGeneration::default(),
            SessionRequest::PublishDataTrack(data_publish(handle, &format!("probe-{handle}"))),
            now,
        );
        let refused = signals_to(&room.take_effects(), &publisher.sid)
            .iter()
            .any(|s| {
                matches!(
                    s,
                    SignalEvent::RequestResponse {
                        outcome: RequestOutcome::InvalidHandle,
                        ..
                    }
                )
            });
        if refused {
            publish_refused.push(handle);
        }
        let refused = unpublish(&mut room, &publisher.sid, handle, now)
            .iter()
            .any(|s| {
                matches!(
                    s,
                    SignalEvent::RequestResponse {
                        outcome: RequestOutcome::InvalidHandle,
                        ..
                    }
                )
            });
        if refused {
            unpublish_refused.push(handle);
        }
    }
    assert_eq!(
        (publish_refused.clone(), unpublish_refused.clone()),
        (OUT_OF_DOMAIN.to_vec(), OUT_OF_DOMAIN.to_vec()),
        "publish refused {publish_refused:?}, unpublish refused {unpublish_refused:?}"
    );
}

/// Leg E (cross-checking u22t): the refusal travels through the engine's clause-1 gate, so a client that
/// cannot decode a `RequestResponse` hears nothing -- and still keeps its track, because the gate returns
/// before the lookup rather than after the answer.
#[test]
fn a_clause_one_client_hears_nothing_but_keeps_its_track() {
    let (mut room, now) = room();
    let mut input = params("silent", 17, true);
    input.capabilities.request_response = false;
    let publisher = room.join(input, now).unwrap();
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(1, "one")),
        now,
    );
    room.take_effects();
    for handle in OUT_OF_DOMAIN {
        let signals = unpublish(&mut room, &publisher.sid, handle, now);
        assert!(
            !signals
                .iter()
                .any(|s| matches!(s, SignalEvent::RequestResponse { .. })),
            "handle {handle}: clause 1 must silence the refusal"
        );
        assert!(
            !signals
                .iter()
                .any(|s| matches!(s, SignalEvent::DataTrackUnpublished(_))),
            "handle {handle}: a suppressed refusal must not become an unpublication"
        );
    }
    assert_eq!(handles(&room, &publisher.sid), vec![1]);
}

/// Go returns at `:186`, ahead of `RemovePublishedDataTrack` and `dirty.Store(true)` at `:201-205`, so a
/// refused handle costs the participant no version and the room no membership row.
#[test]
fn a_refused_unpublish_neither_bumps_the_version_nor_broadcasts() {
    let (mut room, now) = room();
    let publisher = room.join(params("quiet", 17, true), now).unwrap();
    let watcher = room.join(params("watcher", 17, false), now).unwrap();
    room.take_effects();
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(1, "one")),
        now,
    );
    room.take_effects();
    let before = room.participants[&publisher.sid].info.version;
    for handle in OUT_OF_DOMAIN {
        refusal(&mut room, &publisher.sid, handle, now);
        let after = room.participants[&publisher.sid].info.version;
        assert_eq!(
            after, before,
            "handle {handle} bumped the version to {after}"
        );
        let effects = room.take_effects();
        assert!(
            !signals_to(&effects, &watcher.sid)
                .iter()
                .any(|s| matches!(s, SignalEvent::ParticipantUpdate { .. })),
            "handle {handle} announced a participant row for a request that changed nothing"
        );
    }
    assert_eq!(handles(&room, &publisher.sid), vec![1]);
}
