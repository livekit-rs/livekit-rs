//! Go exempts egress/recorder participants from *publisher* track permissions on the
//! subscriber side: `IsParticipantExemptFromTrackPermissionsRestrictions`
//! (`pkg/rtc/room.go:2207-2211`) returns `p.IsRecorder()`, and it is OR-ed into
//! `res.HasPermission` in both resolvers (`room.go:734`, `room.go:758`) and used to skip
//! subscribers during revocation (`mediatrackreceiver.go:625`, `datatrack.go:178`).
//! Auto-egress cannot know the publisher's permission list, so it must not be gated by it.
use super::*;

fn denial() -> SubscriptionPermission {
    SubscriptionPermission {
        all_participants: false,
        track_permissions: vec![],
    }
}

fn with_recorder(mut p: JoinParams) -> JoinParams {
    p.grants.video.recorder = true;
    p.auto_subscribe = false;
    p
}

fn with_egress_kind(mut p: JoinParams) -> JoinParams {
    p.grants.kind = crate::model::ParticipantKind::Egress;
    p.auto_subscribe = false;
    p
}

fn ordinary(mut p: JoinParams) -> JoinParams {
    p.auto_subscribe = false;
    p
}

/// Publisher that owns one live audio track, plus a connected subscriber that wants it.
fn publisher_with_audio(r: &mut Room, at: Instant) -> (Joined, TrackSid) {
    let pub_p = r.join(params("publisher", 17, true), at).unwrap();
    let transport = transport_of(&r.take_effects(), &pub_p.sid, PcRole::Single);
    r.handle_media_event(
        MediaEvent::TransportConnected {
            participant: pub_p.sid.clone(),
            transport,
        },
        at,
    );
    r.handle_request(
        &pub_p.sid,
        pub_p.generation,
        SessionRequest::AddTrack(add_track(
            "audio",
            TrackKind::Audio,
            TrackSource::Microphone,
        )),
        at,
    );
    r.media_arrives(
        RemoteMedia {
            registration: crate::media_api::PublicationRegistration::Pending,
            receiver_ssrc: None,
            participant: pub_p.sid.clone(),
            transport,
            mid: "1".into(),
            kind: TrackKind::Audio,
            msid_track_id: "audio".into(),
            rids: vec![],
            mime_type: "audio/opus".into(),
        },
        at,
    );
    let track = r.participants[&pub_p.sid].info.tracks[0].sid.clone();
    r.take_effects();
    (pub_p, track)
}

fn connect(r: &mut Room, p: &Joined, at: Instant) {
    let transport = transport_of(&r.take_effects(), &p.sid, PcRole::Single);
    r.handle_media_event(
        MediaEvent::TransportConnected {
            participant: p.sid.clone(),
            transport,
        },
        at,
    );
    r.take_effects();
}

fn request_media(r: &mut Room, sub: &Joined, track: &TrackSid, at: Instant) {
    r.handle_request(
        &sub.sid,
        sub.generation,
        SessionRequest::Subscription {
            track_sids: vec![track.clone()],
            subscribe: true,
        },
        at,
    );
}

fn allowed_updates(effects: &[Effect], sid: &ParticipantSid) -> Vec<bool> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::Signal {
                to,
                event:
                    SignalEvent::SubscriptionPermissionUpdate {
                        track_sid: _,
                        allowed,
                        ..
                    },
            } if to == sid => Some(*allowed),
            _ => None,
        })
        .collect()
}

fn subscribed(effects: &[Effect], sid: &ParticipantSid, track: &TrackSid) -> bool {
    effects.iter().any(|e| matches!(e,
        Effect::Media(MediaCommand::Subscribe(spec)) if &spec.subscriber == sid && &spec.track_sid == track))
}

fn revoked(effects: &[Effect], sid: &ParticipantSid, track: &TrackSid) -> bool {
    effects.iter().any(|e| {
        matches!(e,
        Effect::Media(MediaCommand::Unsubscribe { subscriber, track_sid, .. })
            if subscriber == sid && track_sid == track)
    })
}

/// The resolve path: a permission list that excludes everyone still admits a recorder.
#[test]
fn a_denial_in_place_before_subscribing_admits_a_recorder_only() {
    for (label, shape) in [
        (
            "recorder grant",
            with_recorder as fn(JoinParams) -> JoinParams,
        ),
        ("egress kind", with_egress_kind),
    ] {
        let (mut r, at) = room();
        let (pub_p, track) = publisher_with_audio(&mut r, at);
        r.handle_request(
            &pub_p.sid,
            pub_p.generation,
            SessionRequest::SubscriptionPermission(denial()),
            at + Duration::from_millis(1),
        );
        r.take_effects();

        let blocked = r.join(ordinary(params("ordinary", 17, true)), at).unwrap();
        connect(&mut r, &blocked, at);
        request_media(&mut r, &blocked, &track, at + Duration::from_millis(2));
        let denied = r.take_effects();
        assert!(
            !subscribed(&denied, &blocked.sid, &track),
            "an ordinary subscriber must stay behind the publisher's permission list"
        );
        assert_eq!(
            allowed_updates(&denied, &blocked.sid),
            vec![false],
            "the ordinary subscriber is told it has no permission"
        );

        let rec = r.join(shape(params("recorder", 17, true)), at).unwrap();
        assert!(r.participants[&rec.sid].is_recorder());
        connect(&mut r, &rec, at);
        request_media(&mut r, &rec, &track, at + Duration::from_millis(3));
        let exempt = r.take_effects();
        assert!(
            subscribed(&exempt, &rec.sid, &track),
            "{label}: a recorder/egress subscriber is exempt from the publisher's permissions"
        );
        assert!(
            !allowed_updates(&exempt, &rec.sid).contains(&false),
            "{label}: a recorder is never told it lacks permission: {:?}",
            allowed_updates(&exempt, &rec.sid)
        );
    }
}

/// The revocation path: Go skips exempt subscribers entirely, so a later denial
/// tears down the ordinary peer and leaves the recorder bound.
#[test]
fn a_denial_after_subscribing_revokes_the_ordinary_peer_and_keeps_the_recorder() {
    for (label, shape) in [
        (
            "recorder grant",
            with_recorder as fn(JoinParams) -> JoinParams,
        ),
        ("egress kind", with_egress_kind),
    ] {
        let (mut r, at) = room();
        let (pub_p, track) = publisher_with_audio(&mut r, at);

        let blocked = r.join(ordinary(params("ordinary", 17, true)), at).unwrap();
        connect(&mut r, &blocked, at);
        request_media(&mut r, &blocked, &track, at + Duration::from_millis(1));
        let rec = r.join(shape(params("recorder", 17, true)), at).unwrap();
        connect(&mut r, &rec, at);
        request_media(&mut r, &rec, &track, at + Duration::from_millis(2));
        for p in [&blocked, &rec] {
            r.handle_media_event(
                MediaEvent::SubscriptionPrepared {
                    subscriber: p.sid.clone(),
                    track_sid: track.clone(),
                },
                at + Duration::from_millis(3),
            );
            r.handle_media_event(
                MediaEvent::SubscriptionBound {
                    subscriber: p.sid.clone(),
                    track_sid: track.clone(),
                    mid: "down".into(),
                },
                at + Duration::from_millis(4),
            );
            assert!(
                r.participants[&p.sid].subscriptions[&track].bound,
                "both peers are forwarding before the denial"
            );
        }
        r.take_effects();

        r.handle_request(
            &pub_p.sid,
            pub_p.generation,
            SessionRequest::SubscriptionPermission(denial()),
            at + Duration::from_millis(5),
        );
        let effects = r.take_effects();
        assert!(
            revoked(&effects, &blocked.sid, &track),
            "the ordinary peer loses the stream it no longer has permission for"
        );
        assert!(
            !revoked(&effects, &rec.sid, &track),
            "{label}: a recorder's stream must survive a permission change"
        );
        assert!(
            r.participants[&rec.sid].subscriptions[&track].requested,
            "{label}: the recorder is not even revisited by revocation"
        );
        assert!(
            r.participants[&rec.sid].subscriptions[&track].bound,
            "and its downtrack stays bound"
        );
    }
}

/// The data-track resolvers: `ResolveDataTrackForSubscriber` (room.go:758) and
/// `DataTrack.RevokeDisallowedSubscribers` (datatrack.go:178) apply the same exemption.
#[test]
fn a_denial_still_routes_data_tracks_to_a_recorder_only() {
    for (label, shape) in [
        (
            "recorder grant",
            with_recorder as fn(JoinParams) -> JoinParams,
        ),
        ("egress kind", with_egress_kind),
    ] {
        let (mut r, at) = room();
        let pub_p = r.join(params("publisher", 17, true), at).unwrap();
        activate_data_participant(&mut r, &pub_p.sid, at);
        r.handle_request(
            &pub_p.sid,
            pub_p.generation,
            SessionRequest::PublishDataTrack(data_publish(500, "position")),
            at,
        );
        let data_track = r.participants[&pub_p.sid].info.data_tracks[0].sid.clone();
        r.take_effects();

        let mut peers = Vec::new();
        for (who, builder) in [
            ("ordinary", ordinary as fn(JoinParams) -> JoinParams),
            ("recorder", shape),
        ] {
            let p = r.join(builder(params(who, 17, true)), at).unwrap();
            activate_data_participant(&mut r, &p.sid, at);
            r.handle_request(
                &p.sid,
                p.generation,
                SessionRequest::DataSubscription(vec![DataTrackSubscriptionUpdate {
                    track_sid: data_track.clone(),
                    subscribe: true,
                    target_fps: None,
                }]),
                at,
            );
            peers.push(p);
        }
        let (blocked, rec) = (peers.remove(0), peers.remove(0));
        assert!(
            r.participants[&blocked.sid].data_subscriptions[&data_track]
                .handle
                .is_some()
                && r.participants[&rec.sid].data_subscriptions[&data_track]
                    .handle
                    .is_some(),
            "both peers hold a handle before any restriction"
        );
        r.take_effects();

        r.handle_request(
            &pub_p.sid,
            pub_p.generation,
            SessionRequest::SubscriptionPermission(denial()),
            at + Duration::from_millis(1),
        );
        let effects = r.take_effects();
        let rec_handle = r.participants[&rec.sid].data_subscriptions[&data_track].handle;
        assert_eq!(
            r.participants[&blocked.sid].data_subscriptions[&data_track].handle, None,
            "{label}: the ordinary peer's data handle is withdrawn"
        );
        assert!(
            rec_handle.is_some(),
            "{label}: the recorder keeps its data handle"
        );
        assert!(effects.iter().any(|e| matches!(
            e,
            Effect::Signal { to, event: SignalEvent::DataTrackSubscriberHandles(_) } if to == &blocked.sid
        )));

        let packet = data_packet(500);
        r.data_received(&pub_p.sid, DataKind::Lossy, "_data_track", &packet);
        let forwarded: Vec<ParticipantSid> = r
            .take_effects()
            .iter()
            .filter_map(|e| match e {
                Effect::Media(MediaCommand::SendDataTrack { to, .. }) => Some(to.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(
            forwarded,
            vec![rec.sid.clone()],
            "only the exempt peer still receives the frames"
        );
    }
}

#[test]
fn only_go_egress_skips_video_flush() {
    for (egress, go) in [(false, true), (true, false), (true, true)] {
        let (mut r, at) = room();
        let (_, track) = publisher_with_audio(&mut r, at);
        let mut p = params("subscriber", 17, true);
        p = if egress { with_egress_kind(p) } else { ordinary(p) };
        p.capabilities.video_publication_requires_rtp = go;
        let sub = r.join(p, at).unwrap();
        connect(&mut r, &sub, at);
        request_media(&mut r, &sub, &track, at);
        r.unsubscribe(&sub.sid, &track, at);
        assert!(r.take_effects().iter().any(|effect| matches!(
            effect, Effect::Media(MediaCommand::Unsubscribe { disable_blank_video, .. })
            if *disable_blank_video == (egress && go)
        )));
    }
}

#[test]
fn recorder_promotion_retries_denied_media_without_a_new_request() {
    let (mut r, at) = room();
    let (publisher, track) = publisher_with_audio(&mut r, at);
    r.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::SubscriptionPermission(denial()),
        at,
    );
    let sub = r.join(ordinary(params("listener", 17, true)), at).unwrap();
    connect(&mut r, &sub, at);
    request_media(&mut r, &sub, &track, at);
    assert_eq!(allowed_updates(&r.take_effects(), &sub.sid), vec![false]);

    let info = &r.participants[&sub.sid].info;
    let identity = info.identity.clone();
    let mut permission = info.permission.clone();
    assert!(permission.can_subscribe);
    permission.recorder = true;
    r.api_update_participant(
        &identity,
        "",
        "",
        &Default::default(),
        Some(permission),
        at + Duration::from_millis(1),
    )
    .unwrap();
    let effects = r.take_effects();
    assert!(subscribed(&effects, &sub.sid, &track));
    assert_eq!(allowed_updates(&effects, &sub.sid), vec![true]);
}

#[test]
fn explicit_media_self_subscription_obeys_publisher_permissions() {
    let (mut r, at) = room();
    let (publisher, track) = publisher_with_audio(&mut r, at);
    assert!(!r.participants[&publisher.sid]
        .subscriptions
        .contains_key(&track));
    request_media(&mut r, &publisher, &track, at);
    assert!(subscribed(&r.take_effects(), &publisher.sid, &track));
    r.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::SubscriptionPermission(denial()),
        at + Duration::from_millis(1),
    );
    assert!(revoked(&r.take_effects(), &publisher.sid, &track));
}

#[test]
fn explicit_media_self_subscription_reports_bind_timeout() {
    let (mut r, at) = room();
    let (publisher, track) = publisher_with_audio(&mut r, at);
    request_media(&mut r, &publisher, &track, at);
    r.handle_media_event(
        MediaEvent::SubscriptionPrepared {
            subscriber: publisher.sid.clone(),
            track_sid: track.clone(),
        },
        at,
    );
    r.take_effects();
    for (seconds, expected) in [(15, false), (16, true)] {
        r.supervise_errors(at + Duration::from_secs(seconds));
        let effects = r.take_effects();
        let notified = signals_to(&effects, &publisher.sid).iter().any(|event| {
            matches!(event, SignalEvent::SubscriptionResponse { track_sid, .. } if track_sid == &track)
        });
        assert_eq!(notified, expected);
    }
}
