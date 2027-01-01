//! Which socket receives a participant's own row, and when.
//!
//! Go's `broadcastParticipantState` (`pkg/rtc/room.go:1602-1651`) separates two decisions that the engine had
//! fused: `pushAndDequeueUpdates` returns rows for an immediate fan-out only for
//! `shouldSend = isImmediate || (pi.IsPublisher && !throttled)` (`:2526`) and otherwise caches the row for
//! `changeUpdateWorker`, whose fan-out goes to `r.GetParticipants()` -- the source included (`:1730-1745`,
//! `SendParticipantUpdates` at `:1649-1651`); separately, the deferred self-send at `:1606-1619` is armed only
//! when the caller passed `broadcastOptions{skipSource: false}`, and `selfSent` cancels it when the fan-out
//! happened. So a state-change row -- `onStateChange` broadcasts with `skipSource` (`room.go:1291`) for a member
//! that publishes nothing -- reaches nobody immediately: not the source (skipped), not the others (queued).
//!
//! The rows below pin all three shapes against the same function, because each one is a different observable:
//! a join that pushes nothing to the joiner until the batch tick, an API update that pushes to everyone at once,
//! and a queued row that still has to reach the *others* even though its source was served immediately.

use super::*;

/// Versions of `subject` that arrived at `to` inside `participant_update` frames, in order.
fn updates_about(effects: &[Effect], to: &ParticipantSid, subject: &ParticipantSid) -> Vec<u32> {
    signals_to(effects, to)
        .iter()
        .filter_map(|event| match event {
            SignalEvent::ParticipantUpdate(infos) => Some(infos),
            _ => None,
        })
        .flatten()
        .filter(|p| &p.sid == subject)
        .map(|p| p.version)
        .collect()
}

/// A plain signal join: `JOINING -> JOINED` is an `onStateChange`, so `skipSource` and not immediate.
fn join_only(r: &mut Room, who: &str, at: Instant) -> Joined {
    r.join(params(who, 17, true), at).unwrap()
}

#[test]
fn a_non_publisher_state_change_row_reaches_the_source_only_at_the_batch_flush() {
    let (mut room, now) = room();
    let aa = join_only(&mut room, "aa", now);
    let aa_identity = room.participants[&aa.sid].info.identity.clone();
    let joined = room.take_effects();
    assert!(
        updates_about(&joined, &aa.sid, &aa.sid).is_empty(),
        "the JOINED row is skipSource for a member that publishes nothing, so the source gets no \
         immediate copy: the join response is the only self frame carrying it"
    );
    assert_eq!(
        room.batch_pending
            .iter()
            .map(|(pending, row)| (pending.clone(), row.info.version))
            .collect::<Vec<_>>(),
        vec![(aa_identity.clone(), room.participants[&aa.sid].info.version)],
        "the row itself is cached for the batch fan-out (`room.go:2565`), keyed by identity like Go's \
         one map (`:2525`), so the tick cannot report a state the participant reached after the push"
    );
    let pending = room.participants[&aa.sid].info.version;
    room.flush_batched_updates(now);
    assert_eq!(
        updates_about(&room.take_effects(), &aa.sid, &aa.sid),
        vec![pending],
        "the batch tick carries the joiner its own JOINED row"
    );
}

#[test]
fn an_immediate_api_row_reaches_the_source_and_the_others_in_the_same_broadcast() {
    let (mut room, now) = room();
    let aa = join_only(&mut room, "aa", now);
    let bb = join_only(&mut room, "bb", now);
    room.take_effects();
    let identity = Identity("aa".into());
    room.api_update_participant(&identity, "renamed", "", &BTreeMap::new(), None, now)
        .unwrap();
    let effects = room.take_effects();
    assert_eq!(
        updates_about(&effects, &aa.sid, &aa.sid).len(),
        1,
        "`onParticipantUpdate` broadcasts with immediate=true, so the source is served now even \
         though `skipSource` is false -- the fan-out already covered it (`selfSent`, room.go:1608)"
    );
    assert_eq!(
        updates_about(&effects, &bb.sid, &aa.sid).len(),
        1,
        "the same row rides the immediate fan-out to the others"
    );
    assert!(
        !room
            .batch_pending
            .iter()
            .any(|(pending, _)| pending == &identity),
        "an immediate send dequeues the pending snapshot (`send_to_others`), so the next batch repeats \
         nothing already delivered"
    );
}

#[test]
fn a_queued_row_still_reaches_the_others_though_the_source_was_served_now() {
    let (mut room, now) = room();
    let owner = join_only(&mut room, "pub", now);
    let owner_identity = room.participants[&owner.sid].info.identity.clone();
    let other = join_only(&mut room, "sub", now);
    let transport = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
    room.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::AddTrack(add_track(
            "audio",
            TrackKind::Audio,
            TrackSource::Microphone,
        )),
        now,
    );
    room.media_arrives(
        RemoteMedia {
            registration: crate::media_api::PublicationRegistration::SdpReceiver,
            receiver_ssrc: None,
            participant: owner.sid.clone(),
            transport,
            mid: "0".into(),
            kind: TrackKind::Audio,
            msid_track_id: "audio".into(),
            rids: vec![],
            mime_type: "audio/opus".into(),
        },
        now,
    );
    let track = room.participants[&owner.sid].info.tracks[0].sid.clone();
    room.take_effects();
    // Go reaches `!shouldSend && !skipSource` through its publisher throttle: a second publication
    // inside `publisherUpdateInterval` is `throttled` (`room.go:2513`), so `shouldSend` falls to false
    // even though `pi.IsPublisher` holds. The engine has no throttle window yet, so the row is put in
    // that shape by clearing the flag the `shouldSend` term reads -- the assertion is about what the
    // queued row does to the *other* socket, which no amount of flag-writing changes.
    room.participants
        .get_mut(&owner.sid)
        .unwrap()
        .info
        .is_publisher = false;
    room.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::UpdateAudioTrack {
            token: 91,
            sid: track.clone(),
            features: vec![AudioFeature::Stereo],
        },
        now,
    );
    let queued = room.take_effects();
    assert_eq!(
        updates_about(&queued, &owner.sid, &owner.sid).len(),
        1,
        "`onTrackUpdated` broadcasts with the empty option set, so the deferred self-send fires for \
         a row the fan-out did not carry"
    );
    assert!(
        updates_about(&queued, &other.sid, &owner.sid).is_empty(),
        "a row that is neither immediate nor publisher is not fanned out at all: the others wait \
         for the batch tick"
    );
    assert!(
        room.batch_pending
            .iter()
            .any(|(pending, row)| pending == &owner_identity && !row.info.is_publisher),
        "caching the row -- which the source-only self-send does not replace -- is what informs \
         the others, and the held row is the unsent state rather than a sid to re-read"
    );
    room.flush_batched_updates(now);
    assert_eq!(
        updates_about(&room.take_effects(), &other.sid, &owner.sid).len(),
        1,
        "the batch fan-out carries the deferred row to the other participant"
    );
}
