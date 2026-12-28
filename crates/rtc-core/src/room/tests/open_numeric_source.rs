use super::*;

// v1.14.1 bounds an unnamed source before it authorises or retains anything: `AddTrack` runs
// `if req.Source < 0 || req.Source >= MaxTrackSource { req.Source = UNKNOWN }`
// (`participant.go:1496-1498`) with `MaxTrackSource = EnumBound[TrackSource]` (`:1478`, i.e. the
// highest named source 4 plus 32), and only then calls `CanPublishSource`. The v1.13.10 record this
// file carried — raw 99 surviving the publication while a `"99"` grant authorised it — is superseded:
// the grant is matched against the bounded value, and `sourceToString(UNKNOWN)` is `"unknown"`.
#[test]
fn actual_core_numeric_source_is_bounded_before_the_grant_and_the_publication() {
    let (mut room, now) = room();
    let mut join = params("open-source-core", 16, true);
    join.grants.video.can_publish_sources = vec!["99".into()];
    let owner = room.join(join, now).unwrap();
    let effects = room.take_effects();
    transport_of(&effects, &owner.sid, PcRole::Single);
    room.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::AddTrack(add_track(
            "open99",
            TrackKind::Video,
            TrackSource::from_i32(99),
        )),
        now,
    );
    let effects = room.take_effects();
    let signals = signals_to(&effects, &owner.sid);
    assert!(
        matches!(signals.as_slice(), [SignalEvent::RequestResponse { token: 1, request_id: 0, outcome: RequestOutcome::NotAllowed, message }] if message.is_empty()),
        "the bounded source, not the raw one, is what the grant sees"
    );
    assert_eq!(room.published_track_count(), 0);
    assert!(room.participants[&owner.sid].info.tracks.is_empty());
}

// With no source restriction the request is admitted, and the publication keeps the bounded value.
#[test]
fn actual_core_bounded_source_survives_the_bind() {
    let (mut room, now) = room();
    let owner = room
        .join(params("open-source-core", 16, true), now)
        .unwrap();
    let transport = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
    room.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::AddTrack(add_track(
            "open99",
            TrackKind::Video,
            TrackSource::from_i32(99),
        )),
        now,
    );
    let sid = signals_to(&room.take_effects(), &owner.sid)
        .into_iter()
        .find_map(|event| match event {
            SignalEvent::TrackPublished { track, .. } => {
                assert_eq!(track.source, TrackSource::Unknown);
                assert!(track.sid.0.starts_with("TR_V"));
                Some(track.sid)
            }
            _ => None,
        })
        .unwrap();
    room.media_arrives(
        RemoteMedia {
            registration: crate::media_api::PublicationRegistration::Pending,
            receiver_ssrc: None,
            participant: owner.sid.clone(),
            transport,
            mid: "0".into(),
            kind: TrackKind::Video,
            msid_track_id: "open99".into(),
            rids: vec![],
            mime_type: "video/VP8".into(),
        },
        now,
    );
    let effects = room.take_effects();
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::Media(MediaCommand::UpdatePublishedTrack { track })
            if track.sid == sid && track.source == TrackSource::Unknown
    )));
    let info = room
        .get_participant(&Identity("open-source-core".into()))
        .unwrap();
    assert_eq!(info.tracks.len(), 1);
    assert_eq!(info.tracks[0].source, TrackSource::Unknown);
}

// A source that is merely newer than this server, below the bound, still passes through untouched:
// `MaxTrackSource` exists so "subscribers can see values that this server does not know".
#[test]
fn actual_core_source_below_the_bound_keeps_its_raw_identity() {
    let (mut room, now) = room();
    let owner = room
        .join(params("open-source-core", 16, true), now)
        .unwrap();
    room.take_effects();
    let newer = TrackSource::from_i32(35);
    assert!(matches!(newer, TrackSource::Unrecognized(_)));
    room.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::AddTrack(add_track("open35", TrackKind::Video, newer)),
        now,
    );
    signals_to(&room.take_effects(), &owner.sid)
        .into_iter()
        .find_map(|event| match event {
            SignalEvent::TrackPublished { track, .. } => {
                assert_eq!(track.source.as_i32(), 35);
                Some(())
            }
            _ => None,
        })
        .expect("35 is below the bound, so it is retained rather than renamed");
}
