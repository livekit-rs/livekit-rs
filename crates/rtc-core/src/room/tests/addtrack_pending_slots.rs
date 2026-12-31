//! AddTrack admission at the pending-slot cap.
//!
//! Four faces of `ParticipantImpl.addPendingTrack` (pinned Go v1.13.10, `pkg/rtc/participant.go`):
//! the cap-time reclaim (`:3094-3100`), the cap being decided *before* the same-cid queue branch
//! (`:3102-3113` before `:3282`), the queue cap counting the pending declaration itself with the
//! source's message (`:3294-3305`, `setTrackID` at `:3890-3921`), and the SID branch's message-less
//! NOT_FOUND (`:3076-3086`).
//!
//! `tests/interop/addtrack-pending-slot-reclaim/` measures all four on the wire against a launched
//! node; these legs hold them in-process, where the branch order is pinned even when a response body
//! is what the pair grades. `reconnect_on_publication_error` is false here exactly as it is on a
//! stock node, which is what makes the reclaim the only way out of a full pending set.

use super::*;

/// Verbatim from the source's refusals: `participant.go:3106` and `:3298`.
const PENDING_MSG: &str = "too many pending tracks, rejecting new track, numPendingTracks: 20";
const QUEUE_MSG: &str =
    "too many pending queued tracks, rejecting new track, numPendingTracksQueued: 3";

fn connected_publisher() -> (Room, ParticipantSid, SessionGeneration) {
    let (mut room, at) = room();
    let joined = room.join(params("alice", 16, true), at).unwrap();
    let sid = joined.sid.clone();
    let transport = transport_of(&room.take_effects(), &sid, PcRole::Single);
    // The publication monitor only arms once the publisher peer connection is connected
    // (onPublisherInitialConnected -> SetPublisherPeerConnectionConnected).
    room.handle_media_event(
        MediaEvent::TransportConnected {
            participant: sid.clone(),
            transport,
        },
        at,
    );
    room.take_effects();
    let generation = room.participant_generation(&sid).unwrap();
    (room, sid, generation)
}

fn declare(
    room: &mut Room,
    sid: &ParticipantSid,
    generation: SessionGeneration,
    cid: &str,
    now: Instant,
) -> Vec<SignalEvent> {
    room.handle_request(
        sid,
        generation,
        SessionRequest::AddTrack(add_track(cid, TrackKind::Video, TrackSource::Camera)),
        now,
    );
    signals_to(&room.take_effects(), sid)
}

fn refusal(events: &[SignalEvent]) -> Vec<(RequestOutcome, String, u32)> {
    events
        .iter()
        .filter_map(|e| match e {
            SignalEvent::RequestResponse {
                outcome,
                message,
                request_id,
                ..
            } => Some((*outcome, message.clone(), *request_id)),
            _ => None,
        })
        .collect()
}

fn accepted(events: &[SignalEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|e| match e {
            SignalEvent::TrackPublished { cid, .. } => Some(cid.clone()),
            _ => None,
        })
        .collect()
}

fn withdrawn(events: &[SignalEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|e| match e {
            SignalEvent::TrackUnpublished { track_sid } => Some(track_sid.0.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn abandoned_pending_slots_are_reclaimed_before_the_next_declaration_is_refused() {
    let (mut room, sid, generation) = connected_publisher();
    let now = Instant::now();
    for i in 0..MAX_PENDING_TRACKS {
        let events = declare(&mut room, &sid, generation, &format!("abandoned-{i}"), now);
        assert_eq!(accepted(&events).len(), 1, "declaration {i} takes a slot");
        assert!(refusal(&events).is_empty());
    }
    let probe_early = declare(&mut room, &sid, generation, "probe-inside-wait", now);
    assert_eq!(
        refusal(&probe_early),
        vec![(RequestOutcome::LimitExceeded, PENDING_MSG.to_string(), 0)],
        "nothing has crossed the publish wait yet, so the cap still refuses"
    );

    // The source's publishWaitDuration is 30s and the supervisor refreshes each monitor's error on a
    // 1s tick; past both, the declarations are what TimedOutPublications reports.
    let later = now + Duration::from_secs(31);
    room.supervise_errors(later);
    let events = declare(&mut room, &sid, generation, "probe-after-wait", later);
    let withdrawn = withdrawn(&events);
    assert_eq!(
        withdrawn.len(),
        MAX_PENDING_TRACKS,
        "every abandoned declaration is released, as the baseline's releasePendingTrackLocked does"
    );
    assert_eq!(
        accepted(&events),
        vec!["probe-after-wait".to_string()],
        "the freed slot admits the declaration instead of refusing it"
    );
    assert!(
        refusal(&events).is_empty(),
        "no refusal once slots were freed"
    );

    // The live publication of the group is untouched: only the released declarations went away, and a
    // second declaration of a reclaimed cid starts a fresh slot rather than queueing behind a ghost.
    let again = declare(&mut room, &sid, generation, "abandoned-0", later);
    assert_eq!(accepted(&again).len(), 1);
    assert!(refusal(&again).is_empty());
}

#[test]
fn pending_cap_is_decided_before_the_same_cid_queue() {
    let (mut room, sid, generation) = connected_publisher();
    let now = Instant::now();
    for i in 0..MAX_PENDING_TRACKS {
        declare(&mut room, &sid, generation, &format!("fill-{i}"), now);
    }
    // A cid that already holds a declaration *and* a full queue. The source reports the pending-slot
    // cap here, because that branch runs first; answering the queue cap instead would tell a client
    // to wait for a slot that will never free up.
    let events = declare(&mut room, &sid, generation, "fill-0", now);
    assert_eq!(
        refusal(&events),
        vec![(RequestOutcome::LimitExceeded, PENDING_MSG.to_string(), 0)],
        "the cap is graded before the cid-busy branch, as in addPendingTrack"
    );
}

#[test]
fn same_cid_queue_holds_three_track_infos_and_names_the_count() {
    let (mut room, sid, generation) = connected_publisher();
    let now = Instant::now();
    let host = declare(&mut room, &sid, generation, "shared-cid", now);
    assert_eq!(accepted(&host), vec!["shared-cid".to_string()]);
    for queued in 1..MAX_QUEUED_PER_CID {
        let events = declare(&mut room, &sid, generation, "shared-cid", now);
        assert_eq!(
            refusal(&events),
            vec![(RequestOutcome::Queued, String::new(), 0)],
            "queued entry {queued} is accepted with a bare QUEUED, which carries no message"
        );
    }
    // The declaration itself is the group's first trackInfo, so the third queued entry is the one
    // that trips cMaxPendingQueuedTracks = 3.
    let over = declare(&mut room, &sid, generation, "shared-cid", now);
    assert_eq!(
        refusal(&over),
        vec![(RequestOutcome::LimitExceeded, QUEUE_MSG.to_string(), 0)],
        "the queue cap counts the pending declaration, not just the entries behind it"
    );
    assert_eq!(accepted(&over), Vec::<String>::new());
}

#[test]
fn unknown_sid_is_refused_without_inventing_message_text() {
    let (mut room, sid, generation) = connected_publisher();
    let now = Instant::now();
    let mut req = add_track("multi-codec", TrackKind::Video, TrackSource::Camera);
    req.sid = Some("TR_nonexistent".into());
    room.handle_request(&sid, generation, SessionRequest::AddTrack(req), now);
    let events = signals_to(&room.take_effects(), &sid);
    assert_eq!(
        refusal(&events),
        vec![(RequestOutcome::NotFound, String::new(), 0)],
        "the source sends the reason alone for this branch"
    );
    assert_eq!(accepted(&events), Vec::<String>::new());
    // The AddTrack echo that accompanies this refusal is attached where the signal is encoded
    // (`lk-compat/src/signal/encode.rs` caches the raw request), so the pair test is what grades it;
    // the legs here hold the reason, the empty message and the request id.
}

#[test]
fn published_cid_replacements_share_one_pending_slot_and_promote_at_capacity() {
    for cid in ["live", "codec-id", "sdp-alias"] {
        let (mut room, sid, generation) = connected_publisher();
        let now = Instant::now();
        let mut request = add_track("live", TrackKind::Video, TrackSource::Camera);
        request.simulcast_codecs = vec![SimulcastCodecRequest {
            codec: "vp8".into(),
            cid: "codec-id".into(),
            layers: vec![],
            layer_mode: Default::default(),
        }];
        room.handle_request(&sid, generation, SessionRequest::AddTrack(request), now);
        // A replacement can be queued by signal CID before the first
        // receiver identifies itself by a different SDP and codec CID.
        let early = usize::from(cid == "live");
        if early != 0 {
            assert_eq!(
                refusal(&declare(&mut room, &sid, generation, cid, now)),
                [(RequestOutcome::Queued, String::new(), 0)]
            );
        }
        room.media_arrives(
            RemoteMedia {
                receiver_ssrc: None,
                registration: crate::media_api::PublicationRegistration::Pending,
                participant: sid.clone(),
                transport: room.participants[&sid].primary,
                mid: "1".into(),
                kind: TrackKind::Video,
                msid_track_id: "sdp-alias".into(),
                rids: vec![],
                mime_type: "video/VP8".into(),
            },
            now,
        );
        room.take_effects();
        let track = room.participants[&sid].info.tracks[0].sid.clone();
        for _ in early..MAX_QUEUED_PER_CID {
            let events = declare(&mut room, &sid, generation, cid, now);
            assert_eq!(
                refusal(&events),
                [(RequestOutcome::Queued, String::new(), 0)]
            );
        }
        let over = declare(&mut room, &sid, generation, cid, now);
        assert_eq!(
            refusal(&over),
            [(RequestOutcome::LimitExceeded, QUEUE_MSG.into(), 0)]
        );
        for i in 1..MAX_PENDING_TRACKS {
            let cid = format!("other-{i}");
            assert_eq!(
                accepted(&declare(&mut room, &sid, generation, &cid, now)),
                [cid]
            );
        }
        let full = declare(&mut room, &sid, generation, "overflow", now);
        assert_eq!(
            refusal(&full),
            [(RequestOutcome::LimitExceeded, PENDING_MSG.into(), 0)]
        );
        room.unpublish_track(&sid, &track, false, TrackClose::Announce, now);
        assert_eq!(accepted(&signals_to(&room.take_effects(), &sid)), [cid]);
    }
}

#[test]
fn queued_republish_reuses_only_the_pending_groups_sid() {
    for queued_before_media in [true, false] {
        let (mut room, sid, generation) = connected_publisher();
        let now = Instant::now();
        declare(&mut room, &sid, generation, "camera", now);
        if queued_before_media {
            declare(&mut room, &sid, generation, "camera", now);
        }
        let mut published = Vec::new();
        for (mid, offset) in [("1", 100), ("2", 400), ("3", 1000)] {
            let now = now + Duration::from_millis(offset);
            room.media_arrives(
                RemoteMedia {
                    receiver_ssrc: None,
                    registration: crate::media_api::PublicationRegistration::Pending,
                    participant: sid.clone(),
                    transport: room.participants[&sid].primary,
                    mid: mid.into(),
                    kind: TrackKind::Video,
                    msid_track_id: "camera".into(),
                    rids: vec![],
                    mime_type: "video/VP8".into(),
                },
                now,
            );
            room.take_effects();
            let track = room.participants[&sid].info.tracks[0].sid.clone();
            if queued_before_media && mid != "1" {
                let info = &room.participants[&sid].info.tracks[0];
                assert!(info.muted);
                assert_eq!((info.width, info.height), (960, 540));
            }
            published.push(track.clone());
            if mid == "1" {
                if !queued_before_media {
                    declare(&mut room, &sid, generation, "camera", now);
                }
                declare(&mut room, &sid, generation, "camera", now);
            }
            if mid == "1" {
                room.set_track_muted(&sid, &track, true, now).unwrap();
                assert!(room.update_video_track(&sid, &track, 960, 540, now));
            }
            room.unpublish_track(
                &sid, &track, false, TrackClose::Announce, now + Duration::from_millis(50),
            );
            room.take_effects();
        }
        // The CID clock advances on publication, before unpublish promotes the next entry.
        let metrics = room.lifecycle_counters();
        let timing = &metrics.pubsub_outcomes[&("publish", "VIDEO".into(), "success")];
        assert_eq!((timing.count, timing.sum_ms), (3, 1000));
        assert_eq!(timing.buckets, [1, 1, 2, 3, 3, 3, 3, 3]);
        assert_eq!(published[0] == published[1], queued_before_media);
        assert_eq!(published[1], published[2]);
    }
}

#[test]
fn abandoned_replacements_expire_without_retiring_the_live_track() {
    let (mut room, sid, generation) = connected_publisher();
    let now = Instant::now();
    declare(&mut room, &sid, generation, "live", now);
    room.media_arrives(
        RemoteMedia {
            receiver_ssrc: None,
            registration: crate::media_api::PublicationRegistration::Pending,
            participant: sid.clone(),
            transport: room.participants[&sid].primary,
            mid: "1".into(),
            kind: TrackKind::Video,
            msid_track_id: "live".into(),
            rids: vec![],
            mime_type: "video/VP8".into(),
        },
        now,
    );
    let active = room.participants[&sid].info.tracks[0].sid.clone();
    room.publication_observed(&sid, &active, now);
    for _ in 0..2 {
        declare(&mut room, &sid, generation, "live", now);
    }
    let replacement = room.participants[&sid].queued["live"][0].info.sid.clone();
    assert_ne!(replacement, active);
    let later = now + Duration::from_secs(31);
    room.supervise_errors(later);
    for i in 1..MAX_PENDING_TRACKS {
        declare(&mut room, &sid, generation, &format!("fresh-{i}"), later);
    }
    let events = declare(&mut room, &sid, generation, "probe", later);
    assert_eq!(withdrawn(&events), [replacement.0]);
    assert_eq!(accepted(&events), ["probe"]);
    assert!(room.participants[&sid].published(&active).is_some());
    room.unpublish_track(&sid, &active, false, TrackClose::Announce, later);
    assert!(accepted(&signals_to(&room.take_effects(), &sid)).is_empty());
}

#[test]
fn closing_track_promotes_all_aliases_before_retrying_parked_receivers() {
    let (mut room, sid, generation) = connected_publisher();
    let now = Instant::now();
    let transport = room.participants[&sid].primary;
    let declare_codec = |room: &mut Room, cid: &str, codec: &str| {
        let mut req = add_track(cid, TrackKind::Video, TrackSource::Camera);
        req.simulcast_codecs = vec![SimulcastCodecRequest {
            codec: "vp8".into(),
            cid: codec.into(),
            layers: vec![],
            layer_mode: Default::default(),
        }];
        room.handle_request(&sid, generation, SessionRequest::AddTrack(req), now);
    };
    let media = |mid: &str, cid: &str| RemoteMedia {
        receiver_ssrc: None,
        registration: crate::media_api::PublicationRegistration::Pending,
        participant: sid.clone(),
        transport,
        mid: mid.into(),
        kind: TrackKind::Video,
        msid_track_id: cid.into(),
        rids: vec![],
        mime_type: "video/VP8".into(),
    };
    declare_codec(&mut room, "live", "codec");
    room.media_arrives(media("1", "browser"), now);
    let old = room.participants[&sid].info.tracks[0].sid.clone();
    declare_codec(&mut room, "codec", "new-a");
    declare_codec(&mut room, "browser", "new-b");
    for (mid, cid) in [("2", "new-a"), ("3", "new-b")] {
        room.remote_media_added(media(mid, cid), now);
    }
    assert_eq!(room.participants[&sid].parked_media.len(), 2);
    room.take_effects();
    let a = room.participants[&sid].queued["codec"][0].info.sid.clone();
    let b = room.participants[&sid].queued["browser"][0].info.sid.clone();
    room.unpublish_track(&sid, &old, false, TrackClose::Announce, now);
    let mut announced = 0;
    let mut bound = 0;
    for effect in room.take_effects() {
        match effect {
            Effect::Media(MediaCommand::ExpectTrack { .. }) => announced += 1,
            Effect::Media(MediaCommand::BindTrack { mid, track_sid, .. }) => {
                assert_eq!(announced, 2);
                assert_eq!(&track_sid, if mid == "2" { &a } else { &b });
                bound += 1;
            }
            _ => {}
        }
    }
    assert_eq!(bound, 2);
}
