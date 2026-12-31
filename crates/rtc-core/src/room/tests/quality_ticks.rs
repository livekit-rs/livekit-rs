//! Go's `connectionQualityWorker` (`room.go:1792-1867`) runs on the room rather than on a track:
//! every `connectionquality.UpdateInterval` = 5 s it probes every participant in
//! `ParticipantInfo_ACTIVE`, and `GetConnectionQuality` books `prometheus.RecordQuality`
//! unconditionally (`participant.go:2058`) with the fold's starting pair `EXCELLENT`/`MaxMOS` when
//! the participant has no track at all (`participant.go:2033-2034`). The measurement that put this
//! unit in motion: an official-SDK subscriber with no published track moved
//! `livekit_quality_{rating,score}_count` by 2 on Go v1.14.1 and by 0 on this port, and the SDK was
//! told `excellent` by Go but never received a quality frame here.

use super::*;
use crate::media_api::{QualitySample, QualityTrack};

/// The media layer's tick for a room where nobody has a scored track yet: Go's worker still probes.
fn probe(room: &mut Room, samples: Vec<QualitySample>, now: Instant) -> Vec<Effect> {
    room.handle_media_event(MediaEvent::Quality(samples), now);
    room.take_effects()
}

fn quality_frames(effects: &[Effect], sid: &ParticipantSid) -> Vec<Vec<ConnectionQualityInfo>> {
    signals_to(effects, sid)
        .into_iter()
        .filter_map(|event| match event {
            SignalEvent::ConnectionQuality(infos) => Some(infos),
            _ => None,
        })
        .collect()
}

fn activate(room: &mut Room, params: JoinParams, now: Instant) -> Joined {
    let joined = room.join(params, now).unwrap();
    let transport = transport_of(&room.take_effects(), &joined.sid, PcRole::Single);
    room.handle_media_event(
        MediaEvent::TransportConnected {
            participant: joined.sid.clone(),
            transport,
        },
        now,
    );
    room.take_effects();
    joined
}

#[test]
fn a_trackless_active_participant_is_probed_on_every_tick_and_pushed_once() {
    let (mut room, now) = room();
    assert_eq!(room.lifecycle_counters().quality, QualityStats::default());
    let alice = activate(&mut room, params("alice", 16, true), now);

    let first = probe(&mut room, Vec::new(), now);
    let q = &room.lifecycle_counters().quality;
    assert_eq!(
        (q.rating_count, q.score_count, q.rating_sum, q.score_sum),
        (1, 1, 2.0, 4.5),
        "EXCELLENT is proto number 2 and an untracked probe scores MaxMOS"
    );
    assert_eq!(q.rating_buckets, [0, 0, 1, 1]);
    assert_eq!(q.score_buckets, [0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1]);
    let pushed = quality_frames(&first, &alice.sid);
    assert_eq!(
        pushed,
        vec![vec![ConnectionQualityInfo {
            participant_sid: alice.sid.clone(),
            quality: ConnectionQuality::Excellent,
            score: QualityStats::MAX_MOS,
        }]],
        "a participant new to the worker's previous map is pushed even at the best quality"
    );

    // A change-free tick still records -- the histogram is per probe, not per change -- but pushes
    // nothing, because Go's `sendUpdate` gate is a quality difference (`room.go:1825-1831`).
    let second = probe(&mut room, Vec::new(), now);
    let q = &room.lifecycle_counters().quality;
    assert_eq!((q.rating_count, q.rating_sum, q.score_sum), (2, 4.0, 9.0));
    assert_eq!(q.rating_buckets, [0, 0, 2, 2]);
    assert!(
        quality_frames(&second, &alice.sid).is_empty(),
        "the second identical probe changes nothing the participant can see"
    );
}

#[test]
fn only_active_participants_are_probed() {
    let (mut room, now) = room();
    let alice = activate(&mut room, params("alice", 16, true), now);
    let bob = room.join(params("bob", 16, true), now).unwrap();
    let bob_transport = transport_of(&room.take_effects(), &bob.sid, PcRole::Single);
    room.take_effects();

    probe(&mut room, Vec::new(), now);
    assert_eq!(
        room.lifecycle_counters().quality.rating_count,
        1,
        "alice alone: {alice:?} is ACTIVE, bob is still JOINING/JOINED"
    );

    room.handle_media_event(
        MediaEvent::TransportConnected {
            participant: bob.sid.clone(),
            transport: bob_transport,
        },
        now,
    );
    let effects = room.take_effects();
    assert!(
        quality_frames(&effects, &bob.sid).is_empty(),
        "activation itself is not a quality probe; the next tick is"
    );
    let effects = probe(&mut room, Vec::new(), now);
    let q = &room.lifecycle_counters().quality;
    assert_eq!(q.rating_count, 3, "one tick for alice alone, then both");
    assert_eq!(q.score_sum, 13.5);
    // Bob is a new entrant to the previous map, so this tick pushes -- to both of them only if they
    // are subscribed to each other, which two trackless participants are not.
    let bob_sees = quality_frames(&effects, &bob.sid);
    let alice_sees = quality_frames(&effects, &alice.sid);
    assert_eq!(
        bob_sees
            .iter()
            .flatten()
            .map(|q| q.participant_sid.clone())
            .collect::<Vec<_>>(),
        vec![bob.sid.clone()],
        "bob is told about himself and about nobody else: `GetSubscribedParticipants()` is empty"
    );
    assert_eq!(
        alice_sees
            .iter()
            .flatten()
            .map(|q| q.participant_sid.clone())
            .collect::<Vec<_>>(),
        vec![alice.sid.clone()],
        "an unchanged participant is still sent its own entry, because Go gates the send on the tick"
    );

    // A departed participant drops out of the probe entirely: Go skips non-ACTIVE participants and
    // removes them from the map, so the counters stop growing for them.
    room.remove_participant(&bob.sid, DisconnectReason::ClientInitiated, false, now);
    room.take_effects();
    probe(&mut room, Vec::new(), now);
    assert_eq!(room.lifecycle_counters().quality.rating_count, 4);
}

#[test]
fn the_recorded_rating_is_raw_lost_while_the_pushed_one_is_downgraded() {
    let (mut room, now) = room();
    let (carol, tracks) = microphone_publisher(&mut room, now, "legacy", 1, false);
    let effects = probe(
        &mut room,
        vec![QualitySample {
            track: QualityTrack::Published(tracks[0].clone()),
            participant: carol.sid.clone(),
            quality: ConnectionQuality::Lost,
            score: 1.0,
        }],
        now,
    );
    let q = &room.lifecycle_counters().quality;
    assert_eq!(
        (q.rating_count, q.rating_sum, q.rating_buckets),
        (1, 3.0, [0, 0, 0, 1]),
        "RecordQuality runs before the downgrade, so the histogram sees LOST=3 rather than POOR=0"
    );
    assert_eq!(
        quality_frames(&effects, &carol.sid),
        vec![vec![ConnectionQualityInfo {
            participant_sid: carol.sid.clone(),
            quality: ConnectionQuality::Poor,
            score: 1.0,
        }]],
        "the client with `SupportsConnectionQualityLost() == false` is still shown POOR"
    );
}

/// An ACTIVE publisher holding `n` live audio tracks, with the publisher's own LOST capability
/// chosen so the downgrade can be pinned from either side. Effects up to the last publish are
/// dropped, which leaves the caller free to time a bind against them.
fn publisher_with_tracks(
    room: &mut Room,
    now: Instant,
    n: usize,
    lost_ok: bool,
) -> (Joined, Vec<TrackSid>) {
    microphone_publisher(room, now, "publisher", n, lost_ok)
}

pub(super) fn microphone_publisher(
    room: &mut Room,
    now: Instant,
    identity: &str,
    n: usize,
    lost_ok: bool,
) -> (Joined, Vec<TrackSid>) {
    let mut publisher = params(identity, 17, true);
    publisher.auto_subscribe = false;
    publisher.capabilities.connection_quality_lost = lost_ok;
    let publisher = room.join(publisher, now).unwrap();
    let transport = transport_of(&room.take_effects(), &publisher.sid, PcRole::Single);
    room.handle_media_event(
        MediaEvent::TransportConnected {
            participant: publisher.sid.clone(),
            transport,
        },
        now,
    );
    let mut tracks = Vec::new();
    for index in 0..n {
        let cid = format!("audio{index}");
        room.handle_request(
            &publisher.sid,
            publisher.generation,
            SessionRequest::AddTrack(add_track(&cid, TrackKind::Audio, TrackSource::Microphone)),
            now,
        );
        room.media_arrives(
            RemoteMedia {
                registration: crate::media_api::PublicationRegistration::Pending,
                receiver_ssrc: None,
                participant: publisher.sid.clone(),
                transport,
                mid: index.to_string(),
                kind: TrackKind::Audio,
                msid_track_id: cid,
                rids: vec![],
                mime_type: "audio/opus".into(),
            },
            now,
        );
        tracks.push(
            room.participants[&publisher.sid].info.tracks[index]
                .sid
                .clone(),
        );
    }
    room.take_effects();
    (publisher, tracks)
}

/// A subscriber that only ever watches: auto-subscribe stays off so the bind is the event under
/// test rather than an incidental side effect of activation.
fn viewer(identity: &str) -> JoinParams {
    let mut p = params(identity, 17, true);
    p.auto_subscribe = false;
    p
}

/// The full bind: ask for the track, let the media layer prepare it, then bind the down track.
fn bind(room: &mut Room, subscriber: &Joined, track: &TrackSid, now: Instant) {
    room.handle_request(
        &subscriber.sid,
        subscriber.generation,
        SessionRequest::Subscription {
            track_sids: vec![track.clone()],
            subscribe: true,
        },
        now,
    );
    room.handle_media_event(
        MediaEvent::SubscriptionPrepared {
            subscriber: subscriber.sid.clone(),
            track_sid: track.clone(),
        },
        now,
    );
    room.handle_media_event(
        MediaEvent::SubscriptionBound {
            subscriber: subscriber.sid.clone(),
            track_sid: track.clone(),
            mid: "down".into(),
        },
        now,
    );
}

fn ratings_of(
    effects: &[Effect],
    recipient: &ParticipantSid,
    who: &ParticipantSid,
) -> Vec<ConnectionQuality> {
    quality_frames(effects, recipient)
        .into_iter()
        .flatten()
        .filter(|q| &q.participant_sid == who)
        .map(|q| q.quality)
        .collect()
}

/// Go's `room.go:1369-1392` fires once per (subscriber, publisher) from `markSubscribedTo`, and the
/// observation it books is what made the paired browser leg count five ratings on Go against four
/// here. A publisher that has not been ticked yet reports the seed pair, exactly as
/// `GetConnectionQuality` does when its track loops leave `EXCELLENT`/`MaxMOS` in place.
#[test]
fn the_first_bound_subscription_probes_the_publisher_once() {
    let (mut room, now) = room();
    let (publisher, tracks) = publisher_with_tracks(&mut room, now, 2, true);
    let first = activate(&mut room, viewer("first-viewer"), now);
    let base = {
        let q = &room.lifecycle_counters().quality;
        (q.rating_count, q.score_count)
    };

    bind(&mut room, &first, &tracks[0], now);
    let effects = room.take_effects();
    let q = &room.lifecycle_counters().quality;
    assert_eq!(
        (q.rating_count, q.score_count),
        (base.0 + 1, base.1 + 1),
        "the subscribe hook is one extra probe of the publisher, on top of whatever the ticks booked"
    );
    assert_eq!(
        quality_frames(&effects, &first.sid),
        vec![vec![ConnectionQualityInfo {
            participant_sid: publisher.sid.clone(),
            quality: ConnectionQuality::Excellent,
            score: QualityStats::MAX_MOS,
        }]],
        "a publisher with no tick yet reports the seed pair, and only for itself"
    );

    // A second track from the same publisher keeps Go's `subscribedTo[publisher]` entry alive, so the
    // hook does not run again (`subscriptionmanager.go:1363-1374`).
    bind(&mut room, &first, &tracks[1], now);
    let effects = room.take_effects();
    assert_eq!(room.lifecycle_counters().quality.rating_count, base.0 + 1);
    assert!(quality_frames(&effects, &first.sid).is_empty());

    // Losing one of the two tracks leaves the other, so the rebind stays silent as well.
    room.handle_media_event(
        MediaEvent::SubscriptionFailed {
            subscriber: first.sid.clone(),
            track_sid: tracks[0].clone(),
            error: crate::session::SubscriptionError::CodecUnsupported,
        },
        now,
    );
    room.subscription_removed(&first.sid, &tracks[0], now);
    room.take_effects();
    bind(&mut room, &first, &tracks[0], now);
    let effects = room.take_effects();
    assert_eq!(room.lifecycle_counters().quality.rating_count, base.0 + 1);
    assert!(quality_frames(&effects, &first.sid).is_empty());

    // Only once every route is gone does the publisher leave the map and the hook become armed again.
    for track in &tracks {
        room.handle_media_event(
            MediaEvent::SubscriptionFailed {
                subscriber: first.sid.clone(),
                track_sid: track.clone(),
                error: crate::session::SubscriptionError::CodecUnsupported,
            },
            now,
        );
    }
    for track in &tracks {
        room.subscription_removed(&first.sid, track, now);
    }
    room.take_effects();
    let before_rebind = room.lifecycle_counters().quality.rating_count;
    bind(&mut room, &first, &tracks[1], now);
    let effects = room.take_effects();
    assert_eq!(
        room.lifecycle_counters().quality.rating_count,
        before_rebind + 1
    );
    assert_eq!(ratings_of(&effects, &first.sid, &publisher.sid).len(), 1);

    // A second viewer binds after a tick, and gets the publisher's last probe rather than a fresh
    // read: the media layer only scores on its 5 s worker, so this is the bounded staleness.
    probe(
        &mut room,
        vec![QualitySample {
            track: QualityTrack::Published(tracks[0].clone()),
            participant: publisher.sid.clone(),
            quality: ConnectionQuality::Poor,
            score: 1.0,
        }],
        now,
    );
    room.take_effects();
    let second = activate(&mut room, viewer("second-viewer"), now);
    let before = room.lifecycle_counters().quality.rating_count;
    bind(&mut room, &second, &tracks[0], now);
    let effects = room.take_effects();
    assert_eq!(room.lifecycle_counters().quality.rating_count, before + 1);
    assert_eq!(
        quality_frames(&effects, &second.sid),
        vec![vec![ConnectionQualityInfo {
            participant_sid: publisher.sid.clone(),
            quality: ConnectionQuality::Poor,
            score: 1.0,
        }]],
        "the frame repeats the publisher's last tick value"
    );
}

/// Go's own quality frame is not capability-gated at subscribe time, unlike the 5 s fan-out which
/// skips participants below `SupportsConnectionQuality()` (`room.go:1846`).
#[test]
fn a_legacy_subscriber_still_gets_the_subscribe_probe_but_not_the_ticks() {
    let (mut room, now) = room();
    let (publisher, tracks) = publisher_with_tracks(&mut room, now, 1, true);
    let mut legacy = viewer("legacy");
    legacy.capabilities.connection_quality = false;
    let legacy = activate(&mut room, legacy, now);

    bind(&mut room, &legacy, &tracks[0], now);
    let effects = room.take_effects();
    assert_eq!(
        ratings_of(&effects, &legacy.sid, &publisher.sid),
        vec![ConnectionQuality::Excellent],
        "`SendConnectionQualityUpdate` has no protocol-version check (`participant_signal.go:180`)"
    );

    probe(
        &mut room,
        vec![QualitySample {
            track: QualityTrack::Published(tracks[0].clone()),
            participant: publisher.sid.clone(),
            quality: ConnectionQuality::Poor,
            score: 3.25,
        }],
        now,
    );
    let effects = room.take_effects();
    assert!(
        quality_frames(&effects, &legacy.sid).is_empty(),
        "the worker loop does gate on `SupportsConnectionQuality()`, so the tick stays silent"
    );
}

/// The LOST downgrade happens inside `GetConnectionQuality`, on the participant being probed
/// (`participant.go:2060`), and the worker sends that one value to everyone (`room.go:1849-1855`).
/// A modern subscriber of a legacy publisher therefore sees POOR, and the publisher's own entry is
/// downgraded too. The histogram still books the raw LOST, because the record call precedes it.
#[test]
fn a_legacy_publishers_lost_rating_reaches_its_subscribers_as_poor() {
    let (mut room, now) = room();
    let (publisher, tracks) = publisher_with_tracks(&mut room, now, 1, false);
    let modern = activate(&mut room, viewer("modern"), now);
    bind(&mut room, &modern, &tracks[0], now);
    room.take_effects();
    let base = room.lifecycle_counters().quality.rating_count;

    let effects = probe(
        &mut room,
        vec![QualitySample {
            track: QualityTrack::Published(tracks[0].clone()),
            participant: publisher.sid.clone(),
            quality: ConnectionQuality::Lost,
            score: 2.4,
        }],
        now,
    );
    assert_eq!(
        ratings_of(&effects, &modern.sid, &publisher.sid),
        vec![ConnectionQuality::Poor],
        "the subscriber does not get a rating its own protocol version could not have produced"
    );
    assert_eq!(
        ratings_of(&effects, &publisher.sid, &publisher.sid),
        vec![ConnectionQuality::Poor],
        "and the publisher sees the same downgraded value it publishes"
    );
    let q = &room.lifecycle_counters().quality;
    assert_eq!(
        (q.rating_count - base, q.rating_sum - 2.0),
        (2, 5.0),
        "the tick books raw LOST=3 for the publisher and EXCELLENT=2 for the trackless subscriber"
    );
    assert_eq!(
        q.rating_buckets,
        [0, 0, 2, 3],
        "one of the three ratings is a raw LOST"
    );
}

/// Go scopes both speaker and quality fan-out through `subscribedTo`, which only ever holds tracks
/// whose down track was actually created (`subscriptionmanager.go:1056`). An intent that never
/// bound -- here a subscription the media layer has not answered -- earns no entry.
#[test]
fn an_unbound_request_scopes_no_quality_entry() {
    let (mut room, now) = room();
    let (publisher, tracks) = publisher_with_tracks(&mut room, now, 1, true);
    let waiting = activate(&mut room, viewer("waiting"), now);
    room.handle_request(
        &waiting.sid,
        waiting.generation,
        SessionRequest::Subscription {
            track_sids: vec![tracks[0].clone()],
            subscribe: true,
        },
        now,
    );
    assert!(
        room.participants[&waiting.sid].subscriptions[&tracks[0]].requested,
        "the request reached the media layer"
    );
    assert!(!room.participants[&waiting.sid].subscriptions[&tracks[0]].bound);
    room.take_effects();

    let sample = || {
        vec![QualitySample {
            track: QualityTrack::Published(tracks[0].clone()),
            participant: publisher.sid.clone(),
            quality: ConnectionQuality::Poor,
            score: 1.0,
        }]
    };
    let effects = probe(&mut room, sample(), now);
    assert_eq!(
        ratings_of(&effects, &waiting.sid, &publisher.sid),
        Vec::<ConnectionQuality>::new(),
        "a publisher whose track never binds is not one the subscriber is subscribed to"
    );
    assert_eq!(
        quality_frames(&effects, &waiting.sid),
        vec![vec![ConnectionQualityInfo {
            participant_sid: waiting.sid.clone(),
            quality: ConnectionQuality::Excellent,
            score: QualityStats::MAX_MOS,
        }]],
        "the subscriber is still probed for itself"
    );

    bind(&mut room, &waiting, &tracks[0], now);
    room.take_effects();
    // A rating has to actually move for the tick to fan anything out (Go's `sendUpdate` gate), so
    // this second tick carries a value the first one did not.
    let effects = probe(
        &mut room,
        vec![QualitySample {
            track: QualityTrack::Published(tracks[0].clone()),
            participant: publisher.sid.clone(),
            quality: ConnectionQuality::Good,
            score: 3.25,
        }],
        now,
    );
    assert_eq!(
        ratings_of(&effects, &waiting.sid, &publisher.sid),
        vec![ConnectionQuality::Good],
        "the same tick once the down track exists"
    );
}

/// `subscribeDataTrack` ends in the same `markSubscribedTo` call (`subscriptionmanager.go:1290`),
/// and data handles share Go's one `subscribedTo` map with media tracks, so a data bind is a
/// subscriber's first route to a publisher just as an audio bind is.
#[test]
fn a_data_handle_is_a_first_subscription_to_its_publisher() {
    let (mut room, now) = room();
    let (publisher, tracks) = publisher_with_tracks(&mut room, now, 1, true);
    room.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::PublishDataTrack(data_publish(500, "position")),
        now,
    );
    let data_track = room.participants[&publisher.sid].info.data_tracks[0]
        .sid
        .clone();
    let watcher = room.join(viewer("watcher"), now).unwrap();
    activate_data_participant(&mut room, &watcher.sid, now);
    room.take_effects();
    let base = room.lifecycle_counters().quality.rating_count;

    room.handle_request(
        &watcher.sid,
        watcher.generation,
        SessionRequest::DataSubscription(vec![DataTrackSubscriptionUpdate {
            track_sid: data_track.clone(),
            subscribe: true,
            target_fps: None,
        }]),
        now,
    );
    let effects = room.take_effects();
    assert_eq!(
        room.lifecycle_counters().quality.rating_count,
        base + 1,
        "the data bind books the probe that Go's shared map books"
    );
    assert_eq!(
        ratings_of(&effects, &watcher.sid, &publisher.sid),
        vec![ConnectionQuality::Excellent]
    );

    // The media bind that follows is no longer the subscriber's first route to this publisher.
    bind(&mut room, &watcher, &tracks[0], now);
    let effects = room.take_effects();
    assert_eq!(room.lifecycle_counters().quality.rating_count, base + 1);
    assert!(quality_frames(&effects, &watcher.sid).is_empty());

    // Both routes share one speaker state. The media route remains live until
    // its removal acknowledgement, even after the data handle is released.
    room.unsubscribe(&watcher.sid, &tracks[0], now);
    room.handle_request(
        &watcher.sid,
        watcher.generation,
        SessionRequest::DataSubscription(vec![DataTrackSubscriptionUpdate {
            track_sid: data_track,
            subscribe: false,
            target_fps: None,
        }]),
        now,
    );
    assert!(!signals_to(&room.take_effects(), &watcher.sid)
        .iter()
        .any(|e| matches!(e, SignalEvent::SpeakersChanged(_))));
    room.subscription_removed(&watcher.sid, &tracks[0], now);
    room.subscription_removed(&watcher.sid, &tracks[0], now);
    let events = signals_to(&room.take_effects(), &watcher.sid);
    assert_eq!(events.iter().filter(|e| matches!(e, SignalEvent::SpeakersChanged(v)
        if v.len() == 1 && v[0].sid == publisher.sid && !v[0].active && v[0].level == 0.0))
        .count(), 1);
}

#[test]
fn async_subscription_probes_once_before_binding() {
    let (mut room, now) = room();
    let (publisher, tracks) = publisher_with_tracks(&mut room, now, 1, true);
    let subscriber = activate(&mut room, viewer("viewer"), now);
    let track = &tracks[0];
    room.take_effects();
    room.handle_request(
        &subscriber.sid,
        subscriber.generation,
        SessionRequest::Subscription {
            track_sids: vec![track.clone()],
            subscribe: true,
        },
        now,
    );
    room.handle_media_event(
        MediaEvent::SubscriptionPrepared {
            subscriber: subscriber.sid.clone(),
            track_sid: track.clone(),
        },
        now,
    );
    assert_eq!(
        ratings_of(&room.take_effects(), &subscriber.sid, &publisher.sid),
        vec![ConnectionQuality::Excellent],
    );
    room.handle_media_event(
        MediaEvent::SubscriptionBound {
            subscriber: subscriber.sid.clone(),
            track_sid: track.clone(),
            mid: "down".into(),
        },
        now,
    );
    assert!(ratings_of(&room.take_effects(), &subscriber.sid, &publisher.sid).is_empty());
}

#[test]
fn first_subscription_reports_the_current_speaker_before_quality() {
    let (mut room, now) = room();
    let (publisher, tracks) = publisher_with_tracks(&mut room, now, 2, true);
    let subscriber = activate(&mut room, viewer("listener"), now);
    for level in [0.3, 0.31] {
        room.handle_audio_levels(vec![crate::media_api::AudioLevel {
            participant: publisher.sid.clone(),
            level,
            active: true,
        }]);
    }
    room.take_effects();
    bind(&mut room, &subscriber, &tracks[0], now);
    bind(&mut room, &subscriber, &tracks[1], now);
    let events = signals_to(&room.take_effects(), &subscriber.sid);
    let mut updates = events.iter().filter(|event| {
        matches!(event, SignalEvent::SpeakersChanged(_) | SignalEvent::ConnectionQuality(_))
    });
    assert!(matches!(updates.next(), Some(SignalEvent::SpeakersChanged(v))
        if v.len() == 1 && v[0].sid == publisher.sid && v[0].active && v[0].level == 0.31));
    assert!(matches!(updates.next(), Some(SignalEvent::ConnectionQuality(_))));
    assert!(updates.next().is_none());
}

#[test]
fn one_shot_binding_does_not_join_publisher_notifications() {
    let (mut room, now) = room();
    let (publisher, tracks) = publisher_with_tracks(&mut room, now, 1, true);
    let mut params = viewer("whip");
    params.capabilities.one_shot = true;
    let subscriber = activate(&mut room, params, now);
    bind(&mut room, &subscriber, &tracks[0], now);
    assert!(room.participants[&subscriber.sid].subscriptions[&tracks[0]].bound);
    assert!(!room.subscribes_to_participant(&subscriber.sid, &publisher.sid));
    assert!(quality_frames(&room.take_effects(), &subscriber.sid).is_empty());
}

#[test]
fn fanout_order_uses_raw_audio_levels_and_puts_own_quality_first() {
    let (mut room, now) = room();
    let (publisher, tracks) = publisher_with_tracks(&mut room, now, 2, true);
    let (viewer, _) = microphone_publisher(&mut room, now, "listener", 1, true);
    for track in &tracks {
        bind(&mut room, &viewer, track, now);
    }
    room.take_effects();
    let effects = probe(&mut room, vec![QualitySample {
        track: QualityTrack::Published(tracks[0].clone()),
        participant: publisher.sid.clone(),
        quality: ConnectionQuality::Poor,
        score: 2.0,
    }], now);
    let frames = quality_frames(&effects, &viewer.sid);
    let order: Vec<_> = frames[0].iter().map(|q| &q.participant_sid).collect();
    assert_eq!(order, [&viewer.sid, &publisher.sid]);

    let level = |participant, level| crate::media_api::AudioLevel {
        participant,
        level,
        active: true,
    };
    room.handle_audio_levels(vec![
        level(publisher.sid.clone(), 0.30),
        level(viewer.sid.clone(), 0.34),
    ]);
    let events = signals_to(&room.take_effects(), &viewer.sid);
    let SignalEvent::SpeakersChanged(speakers) = &events[0] else {
        panic!("expected a speaker update");
    };
    assert_eq!(speakers.len(), 2);
    assert_eq!(speakers[0].sid, viewer.sid);
    assert_eq!(speakers[1].sid, publisher.sid);
    assert!(speakers.iter().all(|s| s.level == 0.375));
}

#[test]
fn last_microphone_removal_clears_speech_even_without_another_audio_tick() {
    let (mut room, now) = room();
    let (publisher, tracks) = publisher_with_tracks(&mut room, now, 2, true);
    let sample = || crate::media_api::AudioLevel {
        participant: publisher.sid.clone(),
        level: 0.5,
        active: true,
    };
    room.handle_audio_levels(vec![sample()]);
    room.take_effects();
    room.unpublish_track(&publisher.sid, &tracks[0], false, TrackClose::Announce, now);
    assert!(room.speakers.contains_key(&publisher.sid));
    room.take_effects();
    room.unpublish_track(&publisher.sid, &tracks[1], false, TrackClose::Announce, now);
    assert!(!room.speakers.contains_key(&publisher.sid));
    assert!(signals_to(&room.take_effects(), &publisher.sid).iter().any(|event|
        matches!(event, SignalEvent::SpeakersChanged(v)
            if v.len() == 1 && v[0].sid == publisher.sid && !v[0].active && v[0].level == 0.0)
    ));
    room.handle_audio_levels(vec![sample()]);
    assert!(!room.speakers.contains_key(&publisher.sid));
}

#[test]
fn subscription_quality_excludes_retired_tracks_before_the_next_tick() {
    let (mut room, now) = room();
    let (publisher, tracks) = publisher_with_tracks(&mut room, now, 2, true);
    let viewer = activate(&mut room, viewer("observer"), now);
    probe(
        &mut room,
        vec![QualitySample {
            track: QualityTrack::Published(tracks[0].clone()),
            participant: publisher.sid.clone(),
            quality: ConnectionQuality::Poor,
            score: 1.5,
        }, QualitySample {
            track: QualityTrack::Published(tracks[1].clone()),
            participant: publisher.sid.clone(),
            quality: ConnectionQuality::Good,
            score: 3.25,
        }],
        now,
    );
    room.unpublish_track(&publisher.sid, &tracks[0], false, TrackClose::Announce, now);
    room.take_effects();
    bind(&mut room, &viewer, &tracks[1], now);
    assert_eq!(
        ratings_of(&room.take_effects(), &viewer.sid, &publisher.sid),
        vec![ConnectionQuality::Good],
    );
    room.unpublish_track(&publisher.sid, &tracks[1], false, TrackClose::Announce, now);
    room.take_effects();
    room.subscribe_probe(&viewer.sid, &publisher.sid);
    assert_eq!(
        quality_frames(&room.take_effects(), &viewer.sid)[0][0].score,
        QualityStats::MAX_MOS,
    );
}

#[test]
fn quality_keeps_the_uplink_when_a_self_subscription_closes() {
    let (mut room, now) = room();
    let (publisher, tracks) = publisher_with_tracks(&mut room, now, 1, true);
    let track = &tracks[0];
    bind(&mut room, &publisher, track, now);
    room.take_effects();
    let sample = |track, quality, score| QualitySample {
        participant: publisher.sid.clone(),
        track,
        quality,
        score,
    };
    probe(
        &mut room,
        vec![
            sample(QualityTrack::Subscribed(track.clone()), ConnectionQuality::Lost, 1.0),
            sample(QualityTrack::Published(track.clone()), ConnectionQuality::Good, 3.25),
        ],
        now,
    );
    let quality = |r: &Room| r.participants[&publisher.sid].current_quality().raw;
    assert_eq!(quality(&room), ConnectionQuality::Lost);
    room.unsubscribe(&publisher.sid, track, now);
    room.subscription_removed(&publisher.sid, track, now);
    assert_eq!(quality(&room), ConnectionQuality::Good);
}

#[test]
fn first_subscription_reads_live_microphones_without_consuming_periodic_delta() {
    let (mut room, now) = room();
    let (publisher, tracks) = publisher_with_tracks(&mut room, now, 2, true);
    let subscriber = activate(&mut room, viewer("listener"), now);
    room.take_effects();
    for (track, level) in tracks.iter().zip([0.71, 0.26]) {
        room.handle_media_event(MediaEvent::MicrophoneLevel {
            track_sid: track.clone(),
            level,
        }, now);
    }
    assert!(room.take_effects().is_empty());
    bind(&mut room, &subscriber, &tracks[1], now);
    let events = signals_to(&room.take_effects(), &subscriber.sid);
    assert!(events.iter().any(|e| matches!(e, SignalEvent::SpeakersChanged(v)
        if v[0].sid == publisher.sid && v[0].level == 0.71)));
    room.handle_audio_levels(vec![crate::media_api::AudioLevel {
        participant: publisher.sid.clone(), level: 0.71, active: true,
    }]);
    let events = signals_to(&room.take_effects(), &subscriber.sid);
    assert!(events.iter().any(|e| matches!(e, SignalEvent::SpeakersChanged(v)
        if v[0].level == 0.75)));
    for track in &tracks {
        room.handle_media_event(MediaEvent::MicrophoneLevel {
            track_sid: track.clone(), level: 0.0,
        }, now);
    }
    let late = activate(&mut room, viewer("late"), now);
    room.take_effects();
    bind(&mut room, &late, &tracks[0], now);
    let events = signals_to(&room.take_effects(), &late.sid);
    assert!(!events.iter().any(|e| matches!(e, SignalEvent::SpeakersChanged(_))));
}

#[test]
fn subscription_reads_changed_track_quality_without_consuming_next_broadcast() {
    let (mut room, now) = room();
    let (publisher, tracks) = publisher_with_tracks(&mut room, now, 1, true);
    let listener = activate(&mut room, viewer("listener"), now);
    let sample = |quality, score| QualitySample {
        participant: publisher.sid.clone(),
        track: QualityTrack::Published(tracks[0].clone()),
        quality,
        score,
    };
    probe(&mut room, vec![sample(ConnectionQuality::Poor, 1.5)], now);
    room.handle_media_event(MediaEvent::TrackQualityChanged(
        sample(ConnectionQuality::Excellent, 4.5),
    ), now);
    assert!(room.take_effects().is_empty());
    bind(&mut room, &listener, &tracks[0], now);
    assert_eq!(ratings_of(&room.take_effects(), &listener.sid, &publisher.sid),
        vec![ConnectionQuality::Excellent]);
    let effects = probe(&mut room, vec![sample(ConnectionQuality::Excellent, 4.5)], now);
    assert_eq!(ratings_of(&effects, &listener.sid, &publisher.sid),
        vec![ConnectionQuality::Excellent]);
}
