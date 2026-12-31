use super::*;

#[test]
fn accepted_join_active_resume_and_pending_publish_have_distinct_outcomes() {
    let (mut room, now) = room();
    let participant = room.join(params("alice", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &participant.sid, PcRole::Single);
    assert_eq!(room.lifecycle_counters().participant_rtc_connected, 1);
    assert_eq!(room.lifecycle_counters().participant_rtc_active, 0);
    for _ in 0..2 {
        room.handle_media_event(
            MediaEvent::TransportConnected {
                participant: participant.sid.clone(),
                transport,
            },
            now,
        );
    }
    assert_eq!(room.lifecycle_counters().participant_rtc_active, 1);
    let mut resume = params("alice", 16, true);
    resume.reconnect = true;
    room.join(resume, now).unwrap();
    assert_eq!(room.lifecycle_counters().participant_rtc_connected, 1);
    assert_eq!(room.lifecycle_counters().participant_rtc_active, 2);
    // The label decomposition is independent of `rtc_active`: the first primary
    // connection yields exactly one `rtc_success`, and the in-place resume adds a
    // second active without manufacturing another success or another connected.
    let labels = room.lifecycle_counters().rtc_labels;
    assert_eq!(
        labels.connected,
        [(crate::session::SdkKind::Js, 1)].into_iter().collect(),
        "one session-start connected, warp not carried on this state"
    );
    assert_eq!(
        labels.success,
        [(
            (crate::session::SdkKind::Js, false),
            1
        )]
        .into_iter()
        .collect(),
        "success is the first primary connect only, never reused from active"
    );
    assert!(
        labels.canceled.is_empty(),
        "no cancellation before the ICE-connected removal below"
    );
    // `rtc_active` is the activation event count, so the resume above adds a second
    // one under the same warp key; the map sums to the scalar (upstream: `events.go:141`
    // plus `roommanager.go:412`, both labelled by `IsWarpEnabled()`).
    assert_eq!(
        labels.active,
        [(false, 2)].into_iter().collect(),
        "one activation plus one resume activation on the non-warp key"
    );
    assert_eq!(
        labels.active.values().sum::<u64>(),
        room.lifecycle_counters().participant_rtc_active,
        "the warp-labelled map and the projection scalar agree"
    );
    let generation = room.participant_generation(&participant.sid).unwrap();
    for _ in 0..2 {
        room.handle_request(
            &participant.sid,
            generation,
            SessionRequest::AddTrack(add_track(
                "pending-cid",
                TrackKind::Audio,
                TrackSource::Microphone,
            )),
            now,
        );
    }
    assert_eq!(
        room.lifecycle_counters().track_publish_attempts,
        2,
        "accepted pending and queued requests each have one attempt"
    );
    assert_eq!(room.lifecycle_counters().track_publish_success, 0);
    assert_eq!(
        room.published_track_count(),
        0,
        "signaling TrackPublished acknowledgement is not published media"
    );
    room.remove_participant(
        &participant.sid,
        DisconnectReason::ClientInitiated,
        false,
        now,
    );
    assert_eq!(room.lifecycle_counters().track_publish_cancels, 2);
    assert_eq!(
        room.lifecycle_counters().participant_rtc_canceled,
        0,
        "ICE-connected removal is not canceled RTC admission"
    );
    let after = room.lifecycle_counters().rtc_labels;
    assert!(
        after.canceled.is_empty(),
        "an ICE-connected participant emits no rtc_canceled child"
    );
    assert!(
        after.failure.is_empty(),
        "nor an rtc_failure one: upstream returns at `p.HasICEConnected()` before the branch"
    );
    assert_eq!(after.success.values().sum::<u64>(), 1);
    assert_eq!(after.connected.values().sum::<u64>(), 1);
}

/// The shared `room()` helper pins `enable_warp: false`; the warp bit needs its own
/// policy, matching `RoomPolicy::from_config` (`config.rs:123`).
fn warp_room(enable_warp: bool) -> (Room, Instant) {
    let now = Instant::now();
    let mut policy = test_policy();
    policy.enable_warp = enable_warp;
    let mut room = Room::new(
        RoomKey::new(ProjectId::local(), "r1"),
        Arc::new(policy),
        Arc::new(EchoData),
        &Default::default(),
        now,
    );
    room.take_effects();
    (room, now)
}

/// Upstream resolves the warp bit as `!useOneShotSignallingMode && rtc.enable_warp`
/// (`roommanager.go:510`) and reads it back through `IsWarpEnabled()`
/// (`participant.go:5228`), so `rtc_active` must key on the session's resolved bit
/// rather than on the room setting.
#[test]
fn active_labels_key_on_the_resolved_warp_bit_for_activation_and_resume() {
    for (enable_warp, one_shot, expected) in [
        (true, false, true),
        (true, true, false),
        (false, false, false),
    ] {
        let (mut room, now) = warp_room(enable_warp);
        let mut first = params("alice", 16, true);
        first.capabilities.one_shot = one_shot;
        let joined = room.join(first.clone(), now).unwrap();
        let transport = transport_of(&room.take_effects(), &joined.sid, PcRole::Single);
        room.handle_media_event(
            MediaEvent::TransportConnected {
                participant: joined.sid.clone(),
                transport,
            },
            now,
        );
        let after_connect = room.lifecycle_counters().rtc_labels;
        assert_eq!(
            after_connect.active,
            [(expected, 1)].into_iter().collect(),
            "warp={enable_warp} one_shot={one_shot} first activation"
        );
        assert_eq!(
            after_connect.success,
            [((crate::session::SdkKind::Js, expected), 1)]
                .into_iter()
                .collect(),
            "success takes the same resolved bit and stays independent of active"
        );
        let mut resume = first.clone();
        resume.reconnect = true;
        room.join(resume, now).unwrap();
        let after_resume = room.lifecycle_counters().rtc_labels;
        assert_eq!(
            after_resume.active,
            [(expected, 2)].into_iter().collect(),
            "the resume activation lands on the same warp key"
        );
        assert_eq!(
            after_resume.success.values().sum::<u64>(),
            1,
            "resume never re-counts success"
        );
        assert_eq!(after_resume.connected.values().sum::<u64>(), 1);
        assert_eq!(
            after_resume.active.values().sum::<u64>(),
            room.lifecycle_counters().participant_rtc_active,
            "scalar and labelled map stay equal for the resume path too"
        );
    }
}

#[test]
fn cancellation_uses_source_close_reason_and_short_signal_lifetime() {
    // `(reason, session seconds, rtc_canceled, rtc_failure)`. Upstream decides exactly
    // one outcome for a session that never connected ICE (`participant.go:1652-1658`), so
    // every row is either 1/0 or 0/1: the whitelist half is canceled, everything else
    // including the >=3s signal close is failure.
    for (reason, elapsed, canceled, failure) in [
        (DisconnectReason::ClientInitiated, 10, 1, 0),
        (DisconnectReason::DuplicateIdentity, 10, 1, 0),
        (DisconnectReason::RoomClosed, 10, 1, 0),
        (DisconnectReason::Migration, 10, 1, 0),
        (DisconnectReason::SignalClose, 2, 1, 0),
        (DisconnectReason::ParticipantRemoved, 1, 0, 1),
        (DisconnectReason::RoomDeleted, 10, 0, 1),
        (DisconnectReason::ServerShutdown, 10, 0, 1),
        (DisconnectReason::ConnectionTimeout, 1, 0, 1),
        (DisconnectReason::MediaFailure, 1, 0, 1),
        (DisconnectReason::SignalClose, 3, 0, 1),
        (DisconnectReason::JoinFailure, 60, 0, 1),
    ] {
        let (mut room, now) = room();
        let joined = room.join(params("alice", 16, true), now).unwrap();
        room.remove_participant(
            &joined.sid,
            reason,
            false,
            now + Duration::from_secs(elapsed),
        );
        room.remove_participant(
            &joined.sid,
            reason,
            false,
            now + Duration::from_secs(elapsed),
        );
        assert_eq!(
            room.lifecycle_counters().participant_rtc_canceled,
            canceled,
            "{reason:?} elapsed={elapsed}"
        );
        let labels = room.lifecycle_counters().rtc_labels;
        // Every outcome is a Js participant on a non-warp (one_shot off,
        // enable_warp off) session, and the labelled map sums to the scalar.
        assert_eq!(
            labels.canceled.get(&(crate::session::SdkKind::Js, false)).copied(),
            (canceled > 0).then_some(canceled),
            "{reason:?} elapsed={elapsed} labelled cancellation"
        );
        assert_eq!(labels.canceled.values().sum::<u64>(), canceled);
        assert_eq!(
            labels.failure.get(&(crate::session::SdkKind::Js, false)).copied(),
            (failure > 0).then_some(failure),
            "{reason:?} elapsed={elapsed} labelled failure"
        );
        assert_eq!(labels.failure.values().sum::<u64>(), failure);
        assert_eq!(
            labels.canceled.values().sum::<u64>() + labels.failure.values().sum::<u64>(),
            1,
            "{reason:?} elapsed={elapsed} emits one mutually exclusive outcome"
        );
        assert_eq!(labels.connected.values().sum::<u64>(), 1);
        assert_eq!(labels.success.values().sum::<u64>(), 0);
        assert!(
            labels.active.is_empty(),
            "{reason:?} elapsed={elapsed} never reached ACTIVE, so no activation is labelled"
        );
    }
}

#[test]
fn delayed_close_uses_first_deadline_for_aborted_session() {
    for (failure_at, expected) in [
        (54, DisconnectReason::ConnectionTimeout),
        (56, DisconnectReason::JoinFailure),
    ] {
        let (mut room, now) = room();
        let joined = room.join(params("alice", 17, true), now).unwrap();
        let transport = room.participants[&joined.sid].primary;
        room.handle_media_event(MediaEvent::TransportFailed {
            participant: joined.sid.clone(),
            transport,
            recovery_epoch: 0,
        }, now + Duration::from_secs(failure_at));
        room.take_effects();
        room.tick(now + Duration::from_secs(62));
        let reasons: Vec<_> = room.take_effects().into_iter().filter_map(|e| match e {
            Effect::Event(EngineEvent::ParticipantConnectionAborted { reason, .. }) => Some(reason),
            _ => None,
        }).collect();
        assert_eq!(reasons, [expected]);
    }
}

#[test]
fn pending_publish_classification_matches_rtc_close_outcome() {
    for (reason, cancels) in [
        (DisconnectReason::RoomDeleted, 0),
        (DisconnectReason::ServerShutdown, 0),
        (DisconnectReason::ParticipantRemoved, 0),
        (DisconnectReason::RoomClosed, 1),
        (DisconnectReason::ClientInitiated, 1),
    ] {
        let (mut room, now) = room();
        let joined = room.join(params("alice", 16, true), now).unwrap();
        let generation = room.participant_generation(&joined.sid).unwrap();
        room.handle_request(
            &joined.sid,
            generation,
            SessionRequest::AddTrack(add_track(
                "pending-cid",
                TrackKind::Audio,
                TrackSource::Microphone,
            )),
            now,
        );
        room.remove_participant(&joined.sid, reason, false, now + Duration::from_secs(10));
        let counters = room.lifecycle_counters();
        let failed = counters.pubsub_outcomes.get(&("publish", "AUDIO".into(), "failure"));
        assert_eq!(failed.map(|h| (h.count, h.sum_ms)), (cancels == 0).then_some((1, 10_000)));
        assert_eq!(counters.track_publish_cancels, cancels, "{reason:?}");
        assert_eq!(counters.participant_rtc_canceled, cancels, "{reason:?}");
        assert_eq!(counters.rtc_labels.failure.values().sum::<u64>(), 1 - cancels);
        let stream = counters.stream_times.iter().find(|(k, _)| k.direction == "publish");
        assert_eq!(stream.map(|(_, h)| h.sum_ms), (cancels == 0).then_some(10_000));
    }
}

#[test]
fn pending_subscription_retry_counts_one_attempt_without_async_cancel() {
    let (mut room, now) = room();
    let joined = room.join(params("alice", 16, true), now).unwrap();
    let missing: TrackSid = "TR_missing".into();
    room.subscribe(&joined.sid, &missing, now);
    room.subscribe(&joined.sid, &missing, now + Duration::from_secs(1));
    room.resolve_subscription(&joined.sid, &missing, now + Duration::from_secs(2));
    assert_eq!(room.lifecycle_counters().track_subscribe_attempts, 1);
    assert_eq!(room.lifecycle_counters().track_subscribe_success, 0);
    room.unsubscribe(&joined.sid, &missing, now);
    room.unsubscribe(&joined.sid, &missing, now);
    assert_eq!(room.lifecycle_counters().track_subscribe_cancels, 0);
    room.subscribe(&joined.sid, &missing, now);
    assert_eq!(room.lifecycle_counters().track_subscribe_attempts, 2);
    room.subscription_failed(
        &joined.sid,
        &missing,
        SubscriptionError::CodecUnsupported,
        now,
    );
    room.unsubscribe(&joined.sid, &missing, now);
    assert_eq!(
        room.lifecycle_counters().track_subscribe_cancels,
        0,
        "reported failure is not relabeled cancellation"
    );
}

#[test]
fn delta_accumulation_preserves_retired_generations_and_transport_totals() {
    let mut process = LifecycleCounters {
        participant_signal_connected: 9,
        participant_rtc_init: 4,
        ..Default::default()
    };
    let mut previous = LifecycleCounters::default();
    let mut first = LifecycleCounters {
        track_publish_attempts: 3,
        track_publish_success: 2,
        ..Default::default()
    };
    // Give the first actor a labelled RTC history so the delta fold is exercised
    // per `(sdk, warp)` key, not only on the scalar counters.
    *first.rtc_labels.connected.entry(crate::session::SdkKind::Js).or_default() = 2;
    *first
        .rtc_labels
        .success
        .entry((crate::session::SdkKind::Js, false))
        .or_default() = 1;
    *first
        .rtc_labels
        .canceled
        .entry((crate::session::SdkKind::Unknown, false))
        .or_default() = 3;
    *first
        .rtc_labels
        .failure
        .entry((crate::session::SdkKind::Js, true))
        .or_default() = 1;
    *first.rtc_labels.active.entry(true).or_default() = 2;
    process.accumulate_delta(first.clone(), &mut previous);
    process.accumulate_delta(first.clone(), &mut previous);
    assert_eq!(process.rtc_labels, first.rtc_labels);
    assert_eq!(
        process.rtc_labels.connected.get(&crate::session::SdkKind::Js).copied(),
        Some(2),
        "re-reporting the same snapshot adds nothing to a label key"
    );
    assert_eq!(
        process.rtc_labels.active.get(&true).copied(),
        Some(2),
        "re-reporting the same snapshot adds nothing to the warp key either"
    );
    let mut second = first.clone();
    *second.rtc_labels.connected.entry(crate::session::SdkKind::Js).or_default() = 5;
    *second
        .rtc_labels
        .success
        .entry((crate::session::SdkKind::Js, false))
        .or_default() = 2;
    *second
        .rtc_labels
        .canceled
        .entry((crate::session::SdkKind::Unknown, false))
        .or_default() = 7;
    *second
        .rtc_labels
        .failure
        .entry((crate::session::SdkKind::Js, true))
        .or_default() = 4;
    *second.rtc_labels.active.entry(true).or_default() = 3;
    *second.rtc_labels.active.entry(false).or_default() = 1;
    process.accumulate_delta(second, &mut previous);
    assert_eq!(
        process.rtc_labels.connected.get(&crate::session::SdkKind::Js).copied(),
        Some(5)
    );
    assert_eq!(
        process.rtc_labels.active,
        [(false, 1), (true, 3)].into_iter().collect(),
        "the warp dimension folds independently per key and never merges on retirement"
    );
    assert_eq!(
        process.rtc_labels.success.get(&(crate::session::SdkKind::Js, false)).copied(),
        Some(2)
    );
    assert_eq!(
        process
            .rtc_labels
            .canceled
            .get(&(crate::session::SdkKind::Unknown, false))
            .copied(),
        Some(7)
    );
    assert_eq!(
        process
            .rtc_labels
            .failure
            .get(&(crate::session::SdkKind::Js, true))
            .copied(),
        Some(4),
        "the failure bucket folds its own deltas and keeps the warp bit it was counted under"
    );
    let mut replacement = LifecycleCounters::default();
    process.accumulate_delta(
        LifecycleCounters {
            track_publish_attempts: 1,
            ..Default::default()
        },
        &mut replacement,
    );
    assert_eq!(process.track_publish_attempts, 4);
    assert_eq!(process.track_publish_success, 2);
    assert_eq!(process.participant_signal_connected, 9);
    assert_eq!(process.participant_rtc_init, 4);
}

#[test]
fn actual_publication_and_binding_increment_success_once_without_pending_gauge() {
    let (mut room, now) = room();
    let publisher = room.join(params("publisher", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &publisher.sid, PcRole::Single);
    let subscriber = room.join(params("subscriber", 16, true), now).unwrap();
    room.take_effects();
    room.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::AddTrack(add_track(
            "real-audio",
            TrackKind::Audio,
            TrackSource::Microphone,
        )),
        now,
    );
    let track = signals_to(&room.take_effects(), &publisher.sid)
        .into_iter()
        .find_map(|event| match event {
            SignalEvent::TrackPublished { track, .. } => Some(track.sid),
            _ => None,
        })
        .unwrap();
    assert_eq!(room.published_track_count(), 0);
    assert_eq!(room.lifecycle_counters().track_publish_success, 0);
    room.media_arrives(
        RemoteMedia {
            registration: crate::media_api::PublicationRegistration::Pending,
            receiver_ssrc: None,
            participant: publisher.sid.clone(),
            transport,
            mid: "0".into(),
            kind: TrackKind::Audio,
            msid_track_id: "real-audio".into(),
            rids: vec![],
            mime_type: "audio/opus".into(),
        },
        now,
    );
    assert_eq!(room.published_track_count(), 1);
    assert_eq!(room.lifecycle_counters().track_publish_attempts, 1);
    assert_eq!(room.lifecycle_counters().track_publish_success, 1);
    room.subscribe(&subscriber.sid, &track, now);
    assert_eq!(room.lifecycle_counters().track_subscribe_attempts, 1);
    assert_eq!(room.lifecycle_counters().track_subscribe_success, 0);
    let bound = now + Duration::from_millis(201);
    room.handle_media_event(MediaEvent::SubscriptionPrepared {
        subscriber: subscriber.sid.clone(), track_sid: track.clone(),
    }, now + Duration::from_millis(50));
    room.subscription_bound(&subscriber.sid, &track, bound);
    room.subscription_bound(&subscriber.sid, &track, bound + Duration::from_secs(1));
    room.handle_media_event(MediaEvent::SubscriptionStreamStarted {
        subscriber: subscriber.sid.clone(),
        track_sid: track.clone(),
        elapsed: Duration::from_millis(681),
    }, bound + Duration::from_secs(2));
    let mut node = LifecycleCounters::default();
    let mut previous = LifecycleCounters::default();
    node.accumulate_delta(room.lifecycle_counters(), &mut previous);
    node.accumulate_delta(room.lifecycle_counters(), &mut previous);
    for (direction, elapsed) in [("publish", 0), ("subscribe", 201), ("subscribe-stream-start", 681)] {
        let (labels, timing) = node.stream_times.iter().find(|(k, _)| k.direction == direction).unwrap();
        assert_eq!(labels.source, "MICROPHONE");
        assert_eq!(labels.count, 1);
        assert_eq!((timing.count, timing.sum_ms), (1, elapsed));
    }
    let sample = &node.pubsub_outcomes[&("subscribe", "AUDIO".into(), "success")];
    assert_eq!((sample.count, sample.sum_ms), (1, 201));
    assert_eq!(sample.buckets, [0, 0, 1, 1, 1, 1, 1, 1]);
    assert_eq!(room.lifecycle_counters().track_subscribe_success, 1);
    room.unsubscribe(&subscriber.sid, &track, now);
    assert_eq!(
        room.lifecycle_counters().track_subscribe_cancels,
        0,
        "completed subscription is not pending cancellation"
    );
}

#[test]
fn missing_source_expiry_is_reported_failure_not_user_cancel() {
    let (mut room, now) = room();
    let joined = room.join(params("subscriber", 16, true), now).unwrap();
    let missing: TrackSid = "TR_missing-expiry".into();
    room.subscribe(&joined.sid, &missing, now);
    room.resolve_subscription(&joined.sid, &missing, now + Duration::from_secs(61));
    assert_eq!(room.lifecycle_counters().track_subscribe_attempts, 1);
    assert_eq!(room.lifecycle_counters().track_subscribe_success, 0);
    assert_eq!(room.lifecycle_counters().track_subscribe_cancels, 0);
}

#[test]
fn slow_owner_preparation_is_included_in_short_signal_cancel_boundary() {
    let (mut room, actor_now) = room();
    let started = actor_now.checked_sub(Duration::from_secs(4)).unwrap();
    let joined = room
        .join_with_session_start(params("slow-owner", 16, true), actor_now, started)
        .unwrap();
    room.signal_closed(
        &joined.sid,
        joined.generation,
        actor_now + Duration::from_millis(10),
    );
    assert_eq!(
        room.lifecycle_counters().participant_rtc_canceled,
        0,
        "four seconds before actor execution is an actual failed connection, not quick user cancel"
    );
    assert!(
        room.lifecycle_counters().rtc_labels.canceled.is_empty(),
        "the labelled map stays consistent with the un-counted scalar"
    );
    assert_eq!(
        room.lifecycle_counters()
            .rtc_labels
            .failure
            .values()
            .sum::<u64>(),
        1,
        "and that failed connection is exactly the rtc_failure half upstream records"
    );
}

/// The publication source of `livekit_track_published_total` (`prometheus/rooms.go:218-226`),
/// which Go mutates from the `TrackPublished`/`TrackUnpublished` telemetry of
/// `telemetry/events.go:253,385`. Data tracks are not part of it: they run through
/// `UpDataTrackManager`, which has no telemetry listener at all (`room.go:1223-1257` never reaches
/// the track gauges), so only AUDIO and VIDEO children are reachable on the pinned binary.
fn publish(
    room: &mut Room,
    owner: &Joined,
    transport: TransportId,
    cid: &str,
    kind: TrackKind,
    mid: &str,
    now: Instant,
) {
    let source = if kind == TrackKind::Video {
        TrackSource::Camera
    } else {
        TrackSource::Microphone
    };
    room.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::AddTrack(add_track(cid, kind, source)),
        now,
    );
    room.media_arrives(
        RemoteMedia {
            receiver_ssrc: None,
            registration: crate::media_api::PublicationRegistration::Pending,
            participant: owner.sid.clone(),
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
    room.take_effects();
}

#[test]
fn unsupported_codec_ends_subscription_and_waits_for_removal_before_retry() {
    let (mut room, now) = room();
    let owner = room.join(params("pub", 16, true), now).unwrap();
    let pc = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
    publish(&mut room, &owner, pc, "v", TrackKind::Video, "0", now);
    let track = room
        .participants
        .get_mut(&owner.sid)
        .unwrap()
        .snapshot()
        .tracks[0]
        .sid
        .clone();
    let sid = room.join(params("sub", 16, true), now).unwrap().sid;
    room.subscribe(&sid, &track, now);
    room.take_effects();
    for id in [TrackSid::from("TR_absent"), track.clone(), track.clone()] {
        room.handle_media_event(
            MediaEvent::SubscriptionFailed {
                subscriber: sid.clone(),
                track_sid: id,
                error: SubscriptionError::CodecUnsupported,
            },
            now,
        );
    }
    let sub = &room.participants[&sid].subscriptions[&track];
    assert!(!sub.desired && sub.closing);
    assert!(
        !room
            .subscription_monitors
            .contains_key(&(sid.clone(), track.clone()))
    );
    let effects = room.take_effects();
    assert_eq!(
        effects
            .iter()
            .filter(|e| matches!(e, Effect::Media(MediaCommand::Unsubscribe { .. })))
            .count(),
        1
    );
    assert_eq!(
        signals_to(&effects, &sid)
            .iter()
            .filter(|e| matches!(e, SignalEvent::SubscriptionResponse { .. }))
            .count(),
        1
    );
    assert_eq!(room.lifecycle_counters().track_subscribe_cancels, 0);
    room.subscribe(&sid, &track, now);
    assert!(!room.participants[&sid].subscriptions[&track].requested);
    room.subscription_removed(&sid, &track, now);
    assert!(room.participants[&sid].subscriptions[&track].requested);
}

#[test]
fn subscribe_pace_shadow_only_samples_prepared_async_video() {
    let (mut room, now) = room();
    let pacer = crate::room::subscribe_pace::SubscribePacer::new(&[1.0]).unwrap();
    room.set_subscribe_pacer(Some(pacer.clone()));
    let owner = room.join(params("publisher", 16, true), now).unwrap();
    let pc = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
    publish(&mut room, &owner, pc, "a", TrackKind::Audio, "0", now);
    publish(&mut room, &owner, pc, "v", TrackKind::Video, "1", now);
    let tracks = room
        .participants
        .get_mut(&owner.sid)
        .unwrap()
        .snapshot()
        .tracks;
    let track = |kind| tracks.iter().find(|t| t.kind == kind).unwrap().sid.clone();
    let video = track(TrackKind::Video);
    for name in ["sync", "failed", "ok"] {
        let mut join = params(name, 16, true);
        join.auto_subscribe = false;
        let sid = room.join(join, now).unwrap().sid;
        room.participants.get_mut(&sid).unwrap().capabilities.one_shot = name == "sync";
        for id in [track(TrackKind::Audio), video.clone()] {
            room.subscribe(&sid, &id, now);
            room.subscribe(&sid, &id, now);
            if name == "failed" && id == video {
                room.subscription_failed(&sid, &id, SubscriptionError::CodecUnsupported, now);
                continue;
            }
            for _ in 0..2 {
                room.handle_media_event(
                    MediaEvent::SubscriptionPrepared {
                        subscriber: sid.clone(),
                        track_sid: id.clone(),
                    },
                    now,
                );
            }
        }
    }
    let rows = pacer.snapshot();
    assert_eq!(rows[0].count, 1);
    assert_eq!(rows[0].sum_ms, 1000.0);
}

#[test]
fn published_kind_children_partition_the_total_and_outlive_their_tracks() {
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    let bob = room.join(params("bob", 16, true), now).unwrap();
    let effects = room.take_effects();
    let alice_pc = transport_of(&effects, &alice.sid, PcRole::Single);
    let bob_pc = transport_of(&effects, &bob.sid, PcRole::Single);
    let empty = room.published_track_kinds();
    assert!(
        empty.is_empty(),
        "the GaugeVec has no child before the first publication, so Go exports no family"
    );

    for (owner, pc, cid, kind, mid) in [
        (&alice, alice_pc, "a1", TrackKind::Audio, "0"),
        (&alice, alice_pc, "a2", TrackKind::Audio, "1"),
        (&bob, bob_pc, "v1", TrackKind::Video, "0"),
    ] {
        publish(&mut room, owner, pc, cid, kind, mid, now);
    }
    let mixed = room.published_track_kinds();
    assert_eq!(
        mixed.sorted(),
        vec![("AUDIO".to_owned(), 2), ("VIDEO".to_owned(), 1)],
        "one child per kind, sorted the way client_golang emits them"
    );
    assert_eq!(
        mixed.total() as usize,
        room.published_track_count(),
        "the per-kind children must sum to the total the gauge family replaces"
    );
    assert_eq!(
        room.published_track_kinds().sorted(),
        mixed.sorted(),
        "reading the metric is not a mutation"
    );

    // Alice leaves: Go decrements AUDIO to zero and keeps both children exported.
    room.handle_request(
        &alice.sid,
        alice.generation,
        SessionRequest::Leave {
            reason: DisconnectReason::ClientInitiated,
        },
        now,
    );
    room.take_effects();
    let after_leave = room.published_track_kinds();
    assert_eq!(
        after_leave.sorted(),
        vec![("AUDIO".to_owned(), 0), ("VIDEO".to_owned(), 1)],
        "a kind that has been published once stays a child at zero"
    );
    assert_eq!(
        after_leave.total() as usize,
        room.published_track_count(),
        "and the surviving counts still add up to the total"
    );
}

#[test]
fn session_timing_counts_primary_once_and_skips_canceled_start() {
    let (mut room, now) = room();
    let p = room.join(params("first", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &p.sid, PcRole::Single);
    for ms in [100, 300] {
        room.handle_media_event(
            MediaEvent::TransportConnected {
                participant: p.sid.clone(),
                transport,
            },
            now + Duration::from_millis(ms),
        );
    }
    let mut total = crate::room::LifecycleCounters::default();
    let mut previous = total.clone();
    total.accumulate_delta(room.lifecycle_counters(), &mut previous);
    room.remove_participant(
        &p.sid,
        DisconnectReason::ClientInitiated,
        false,
        now + Duration::from_millis(1100),
    );
    for (id, reason) in [
        ("canceled", DisconnectReason::ClientInitiated),
        ("failed", DisconnectReason::ServerShutdown),
    ] {
        let p = room.join(params(id, 52, true), now).unwrap();
        room.remove_participant(&p.sid, reason, false, now + Duration::from_secs(5));
    }
    for _ in 0..2 {
        total.accumulate_delta(room.lifecycle_counters(), &mut previous);
    }
    let sdk = crate::session::SdkKind::Js;
    let start = &total.session_start[&(Some(16), sdk, false)];
    assert_eq!((start.count, start.sum_ms, start.buckets[0]), (1, 100, 1));
    let failed = &total.session_start[&(None, sdk, false)];
    assert_eq!((failed.count, failed.sum_ms), (1, 5000));
    assert_eq!(total.session_duration.len(), 1);
    let active = &total.session_duration[&Some(16)];
    assert_eq!((active.count, active.sum_ms), (1, 1000));
}

#[test]
fn receiver_retry_bind_deadline_follows_the_attempt_not_each_media_request() {
    for timed_out in [true, false] {
        let (mut room, now) = room();
        let at = |s| now + Duration::from_secs(s);
        let owner = room.join(params("pub", 16, true), now).unwrap();
        let pc = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
        publish(&mut room, &owner, pc, "v", TrackKind::Video, "0", now);
        let track = room.participants[&owner.sid].info.tracks[0].sid.clone();
        let sid = room.join(params("sub", 16, true), now).unwrap().sid;
        let transport = transport_of(&room.take_effects(), &sid, PcRole::Single);
        room.handle_media_event(MediaEvent::TransportConnected {
            participant: sid.clone(),
            transport,
        }, now);
        room.subscribe(&sid, &track, now);
        room.subscription_failed(&sid, &track, SubscriptionError::TrackNotFound, now);
        if timed_out {
            room.resolve_subscription(&sid, &track, at(16));
            room.subscription_failed(&sid, &track, SubscriptionError::TrackNotFound, at(16));
        }
        let retry = if timed_out { 18 } else { 8 };
        room.resolve_subscription(&sid, &track, at(retry));
        room.handle_media_event(MediaEvent::SubscriptionPrepared {
            subscriber: sid.clone(),
            track_sid: track.clone(),
        }, at(retry + 2));
        room.take_effects();
        let start = if timed_out { 20 } else { 0 };
        for (seconds, expected) in [(15, false), (16, true)] {
            room.supervise_errors(at(start + seconds));
            let effects = room.take_effects();
            assert_eq!(signals_to(&effects, &sid).iter().any(|signal| matches!(
                signal, SignalEvent::SubscriptionResponse { track_sid, .. } if track_sid == &track
            )), expected, "timed_out={timed_out}, seconds={seconds}");
        }
    }
}
