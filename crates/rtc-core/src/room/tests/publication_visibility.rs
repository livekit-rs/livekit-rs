//! Fixed Go publication visibility (pion OnTrack with FireOnTrackBySdp): a declared-SSRC SDP section
//! becomes visible once the publisher transport is connected (DTLS), RID / undeclared sections on
//! their first RTP; a publisher whose transport never connects never exposes a track ("ghost track").
use super::*;

fn audio(
    sid: &ParticipantSid,
    transport: TransportId,
    registration: crate::media_api::PublicationRegistration,
    rids: Vec<String>,
) -> RemoteMedia {
    RemoteMedia {
        registration,
        receiver_ssrc: None,
        participant: sid.clone(),
        transport,
        mid: "0".into(),
        kind: TrackKind::Audio,
        msid_track_id: "cid".into(),
        rids,
        mime_type: "audio/opus".into(),
    }
}

/// The same announcement carrying the identity its producer read off the receiver, which for an
/// SDK-chain audio publication is the RFC 2198 chain type
/// (`rtc-media/src/signaling.rs:610-630`).
fn audio_named(
    sid: &ParticipantSid,
    transport: TransportId,
    registration: crate::media_api::PublicationRegistration,
    mime_type: &str,
) -> RemoteMedia {
    RemoteMedia {
        mime_type: mime_type.into(),
        ..audio(sid, transport, registration, vec![])
    }
}

fn setup() -> (Room, Instant, Joined, TransportId) {
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &alice.sid, PcRole::Single);
    room.handle_request(
        &alice.sid,
        alice.generation,
        SessionRequest::AddTrack(add_track("cid", TrackKind::Audio, TrackSource::Microphone)),
        now,
    );
    room.take_effects();
    (room, now, alice, transport)
}

fn connected(room: &mut Room, sid: &ParticipantSid, transport: TransportId, now: Instant) {
    room.handle_media_event(
        MediaEvent::TransportConnected {
            participant: sid.clone(),
            transport,
        },
        now,
    );
}

#[test]
fn sdp_receiver_is_visible_only_after_the_publisher_transport_connects() {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    let (mut room, now, alice, transport) = setup();
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(audio(&alice.sid, transport, SdpReceiver, vec![])),
        now,
    );
    let effects = room.take_effects();
    assert!(
        effects
            .iter()
            .any(|e| matches!(e, Effect::Media(MediaCommand::BindTrack { .. }))),
        "receiver is bound so media can arrive"
    );
    assert_eq!(room.published_track_count(), 0, "not visible before DTLS");
    assert!(!effects.iter().any(|e| matches!(
        e,
        Effect::Event(crate::events::EngineEvent::TrackPublished { .. })
    )));
    connected(&mut room, &alice.sid, transport, now + Duration::from_secs(2));
    assert_eq!(room.published_track_count(), 1);
    let sample = &room.lifecycle_counters().pubsub_outcomes[&("publish", "AUDIO".into(), "success")];
    assert_eq!((sample.count, sample.sum_ms), (1, 0));
    assert!(room.take_effects().iter().any(|e| matches!(
        e,
        Effect::Event(crate::events::EngineEvent::TrackPublished { .. })
    )));
}

#[test]
fn renegotiated_sdp_receiver_on_a_connected_transport_is_visible_immediately() {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    let (mut room, now, alice, transport) = setup();
    connected(&mut room, &alice.sid, transport, now);
    room.take_effects();
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(audio(&alice.sid, transport, SdpReceiver, vec![])),
        now,
    );
    assert_eq!(room.published_track_count(), 1);
}

#[test]
fn rid_or_undeclared_section_waits_for_its_first_rtp_even_when_connected() {
    use crate::media_api::PublicationRegistration::Pending;
    let (mut room, now, alice, transport) = setup();
    connected(&mut room, &alice.sid, transport, now);
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(audio(&alice.sid, transport, Pending, vec![])),
        now,
    );
    assert_eq!(
        room.published_track_count(),
        0,
        "pion OnTrack for undeclared/RID sections needs RTP"
    );
    let track = room.participants[&alice.sid].deferred_publications[0]
        .info
        .sid
        .clone();
    room.handle_media_event(
        MediaEvent::TrackMediaStarted {
            participant: alice.sid.clone(),
            transport,
            track_sid: track,
            mime_type: "audio/opus".into(),
            layers: vec![],
        },
        now,
    );
    assert_eq!(room.published_track_count(), 1);
}

/// What the room does with an identity its producer names, which is the half of the pair visible
/// here: `ti.MimeType` and the single codec entry the AddTrack request left unnamed are stamped once,
/// at publication, and a later frame never revises them (`participant.go:3525-3529`). Which mime an
/// audio event carries is decided upstream - by the receiver's first codec, not by the payload type of
/// the packet that arrived (`participant.go:2405-2425`), graded in `rtc-media`'s
/// `published_audio_identity_is_the_receivers_first_codec_not_the_arriving_payload_type` - while a
/// video publication really is stamped from the packet its track fired on (`checkAndUpdateTrack`,
/// webrtc-pion track_remote.go:173-190). So a publication whose receiver prefers the RFC 2198 chain
/// type keeps `audio/red` as its identity while its m-line's primary codec stays Opus, and the
/// depacketized frames that follow name Opus without undoing the stamp.
#[test]
fn wire_chain_type_stamps_the_audio_identity_and_later_frames_cannot_revert_it() {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    let (mut room, now, alice, transport) = setup();
    connected(&mut room, &alice.sid, transport, now);
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(audio(&alice.sid, transport, SdpReceiver, vec![])),
        now,
    );
    room.take_effects();
    let sid = room.participants[&alice.sid].info.tracks[0].sid.clone();
    assert_eq!(
        room.participants[&alice.sid].info.tracks[0].mime_type, "audio/opus",
        "an announcement that names the primary codec - the one-shot shape, and the pre-fix shape for a \
         chain publication - is listed as it arrived, and only the observed chain type revises it"
    );
    room.handle_media_event(
        MediaEvent::PublicationRtpRegistered {
            participant: alice.sid.clone(),
            transport,
            track_sid: sid.clone(),
            mime_type: "audio/red".into(),
            payload_type: 63,
            receiver_layers: None,
        },
        now,
    );
    let info = room.participants[&alice.sid].info.tracks[0].clone();
    eprintln!(
        "witness wire_identity_metadata: mime={} codecs={:?} version={}",
        info.mime_type,
        info.codecs
            .iter()
            .map(|c| (c.cid.clone(), c.mid.clone(), c.mime_type.clone()))
            .collect::<Vec<_>>(),
        info.version.ticks,
    );
    assert_eq!(
        info.mime_type, "audio/red",
        "the observed chain type is the published identity"
    );
    assert_eq!(info.codecs.len(), 1);
    assert_eq!(
        info.codecs[0].mime_type, "audio/red",
        "Go fills the single codec entry the AddTrack request left unnamed"
    );
    let published = room.take_effects();
    let owner_updates = signals_to(&published, &alice.sid)
        .into_iter()
        .filter_map(|event| match event {
            SignalEvent::ParticipantUpdate(infos) => infos
                .into_iter()
                .find(|info| info.sid == alice.sid)
                .map(|info| info.tracks),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        owner_updates,
        vec![vec![info.clone()]],
        "the revised identity must reach the participant snapshot"
    );
    // The depacketized frame is an Opus frame: str0m resolves the chain type onto the primary
    // codec's payload params, so the media plane keeps naming Opus. It must not undo the stamp.
    room.handle_media_event(
        MediaEvent::TrackMediaStarted {
            participant: alice.sid.clone(),
            transport,
            track_sid: sid.clone(),
            mime_type: "audio/opus".into(),
            layers: vec![],
        },
        now,
    );
    let info = room.participants[&alice.sid].info.tracks[0].clone();
    assert_eq!(info.mime_type, "audio/red", "{info:?}");
    assert_eq!(info.codecs[0].mime_type, "audio/red");
    room.take_effects();
    // Control arm: an event naming the primary codec (the WHIP shape, whose receiver keeps the order
    // the offer carried) leaves the negotiated identity in place, so the stamp is a revision to the
    // identity the producer read rather than a blanket rename.
    let (mut room, now, bob, transport) = setup();
    connected(&mut room, &bob.sid, transport, now);
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(audio(&bob.sid, transport, SdpReceiver, vec![])),
        now,
    );
    room.take_effects();
    let sid = room.participants[&bob.sid].info.tracks[0].sid.clone();
    room.handle_media_event(
        MediaEvent::PublicationRtpRegistered {
            participant: bob.sid.clone(),
            transport,
            track_sid: sid,
            mime_type: "audio/opus".into(),
            payload_type: 111,
            receiver_layers: None,
        },
        now,
    );
    let info = room.participants[&bob.sid].info.tracks[0].clone();
    assert_eq!(info.mime_type, "audio/opus");
    assert_eq!(info.codecs[0].mime_type, "audio/opus");
}

/// The reader half of the SPEC-0077 C368-ff `tracks_live` gap: a publication is listed in the state Go
/// stamps it, never in an intermediate one. Go writes `ti.MimeType` and the `ti.Codecs[0].MimeType` its
/// AddTrack-shaped pending record left unnamed inside `onMediaTrack` (`participant.go:3525-3529`) and the
/// track joins the published set only afterwards (`:3541` -> `:3730`), so a read landing between
/// negotiation and the first packet already names the receiver's codec. `rtc-media` announces that codec
/// for a publication whose receiver prefers the RFC 2198 chain type
/// (`signaling.rs:610-630`, graded by the rtc-media sibling
/// `audio_publication_identity_is_the_negotiated_codec_not_the_red_answer_preference`); what the room owes
/// the announcement is a single stamp reaching both readers - the participant record a snapshot lists and
/// the published-track record the media plane keeps - and no revision on registration. The arms are the
/// two chains the oracle shows: the livekit-client one, whose receiver was configured for the chain type,
/// and the one-shot (WHIP) one, whose receiver kept the offer's order.
#[test]
fn audio_publication_is_listed_stamped_at_the_announcement_not_after_the_first_packet() {
    use crate::media_api::{MediaCommand, PublicationRegistration::SdpReceiver};
    for (chain, announced, pt) in [(true, "audio/red", 63u8), (false, "audio/opus", 111u8)] {
        let (mut room, now, alice, transport) = setup();
        connected(&mut room, &alice.sid, transport, now);
        room.handle_media_event(
            MediaEvent::RemoteMediaAdded(audio_named(
                &alice.sid,
                transport,
                SdpReceiver,
                announced,
            )),
            now,
        );
        let effects = room.take_effects();
        let listed = room.participants[&alice.sid]
            .info
            .tracks
            .first()
            .cloned()
            .expect("a connected publisher's declared section is listed at the announcement");
        assert_eq!(
            (
                listed.mime_type.as_str(),
                listed.codecs[0].mime_type.as_str()
            ),
            (announced, announced),
            "chain={chain}: both mime fields are written before the row is visible at all, so a read with \
             no packet yet cannot name a codec its receiver never preferred"
        );
        let spec = effects
            .iter()
            .find_map(|effect| match effect {
                Effect::Media(MediaCommand::UpdatePublishedTrack { track })
                    if track.sid == listed.sid =>
                {
                    Some(track.clone())
                }
                _ => None,
            })
            .expect("the announcement updates the published-track record too");
        assert_eq!(
            spec.codecs.first().map(|codec| codec.mime_type.as_str()),
            Some(announced),
            "chain={chain}: the identity the second reader keeps moves in the same step"
        );
        eprintln!(
            "witness announcement_stamp: chain={chain} announced={announced} listed_mime={} \
             listed_codecs={:?} spec_codecs={:?} version_ticks={}",
            listed.mime_type,
            listed
                .codecs
                .iter()
                .map(|codec| codec.mime_type.clone())
                .collect::<Vec<_>>(),
            spec.codecs
                .iter()
                .map(|codec| codec.mime_type.clone())
                .collect::<Vec<_>>(),
            listed.version.ticks,
        );
        room.handle_media_event(
            MediaEvent::PublicationRtpRegistered {
                participant: alice.sid.clone(),
                transport,
                track_sid: listed.sid.clone(),
                mime_type: announced.into(),
                payload_type: pt,
                receiver_layers: None,
            },
            now,
        );
        let after = room.participants[&alice.sid].info.tracks[0].clone();
        assert_eq!(
            (after.mime_type.as_str(), after.codecs[0].mime_type.as_str()),
            (announced, announced),
            "chain={chain}: registration of the first packet finds an identity already stamped, so there \
             is no second sighting of this row for a reader to catch"
        );
    }
}

#[test]
fn publisher_whose_transport_never_connects_never_exposes_the_track() {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    let (mut room, now, alice, transport) = setup();
    let bob = room.join(params("bob", 16, true), now).unwrap();
    room.take_effects();
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(audio(&alice.sid, transport, SdpReceiver, vec![])),
        now,
    );
    room.tick(now + Duration::from_secs(5));
    let effects = room.take_effects();
    assert_eq!(room.published_track_count(), 0);
    assert!(
        !signals_to(&effects, &bob.sid)
            .iter()
            .any(|s| matches!(s, SignalEvent::ParticipantUpdate(infos)
        if infos.iter().any(|i| i.sid == alice.sid && !i.tracks.is_empty()))),
        "bob never sees alice's track"
    );
}

#[test]
fn cancelled_deferred_group_releases_browser_and_queued_codec_aliases() {
    use crate::media_api::PublicationRegistration::Pending;
    let (mut room, now, alice, transport) = setup();
    let mut replacement = add_track("cid", TrackKind::Audio, TrackSource::Microphone);
    replacement.simulcast_codecs.push(SimulcastCodecRequest {
        codec: "opus".into(),
        cid: "queued-opus".into(),
        layers: vec![],
        layer_mode: Default::default(),
    });
    room.add_track(&alice.sid, replacement, now);
    let mut section = audio(&alice.sid, transport, Pending, vec![]);
    section.msid_track_id = "browser-id".into();
    room.handle_media_event(MediaEvent::RemoteMediaAdded(section.clone()), now);
    let p = &room.participants[&alice.sid];
    let track_sid = p.deferred_publications[0].info.sid.clone();
    assert_eq!(p.queued["cid"][0].info.sid, track_sid);
    room.handle_media_event(
        MediaEvent::RemoteMediaStopped { transport, participant: alice.sid.clone(), track_sid },
        now,
    );
    let p = &room.participants[&alice.sid];
    assert!(p.queued.is_empty());
    assert!(p.is_released_cid("browser-id"));
    assert!(p.is_released_cid("queued-opus"));
    room.add_track(&alice.sid, add_track("next", TrackKind::Audio, TrackSource::Microphone), now);
    room.handle_media_event(MediaEvent::RemoteMediaAdded(section), now);
    assert_eq!(room.participants[&alice.sid].pending[0].request.cid, "next");
    room.add_track(&alice.sid, add_track("cid", TrackKind::Audio, TrackSource::Microphone), now);
    let p = &room.participants[&alice.sid];
    assert!(!p.is_released_cid("browser-id"));
    assert!(!p.is_released_cid("queued-opus"));
    assert_eq!(p.pending.len(), 2);
}

#[test]
fn section_stopped_before_visibility_is_released_without_a_publication() {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    let (mut room, now, alice, transport) = setup();
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(audio(&alice.sid, transport, SdpReceiver, vec![])),
        now,
    );
    let track = room.participants[&alice.sid].deferred_publications[0]
        .info
        .sid
        .clone();
    room.take_effects();
    room.handle_media_event(
        MediaEvent::RemoteMediaStopped {
            transport,
            participant: alice.sid.clone(),
            track_sid: track.clone(),
        },
        now,
    );
    let effects = room.take_effects();
    assert!(effects.iter().any(|e| matches!(e, Effect::Media(MediaCommand::UnpublishTrack { track_sid }) if *track_sid == track)));
    assert!(
        !effects.iter().any(|e| matches!(
            e,
            Effect::Event(crate::events::EngineEvent::TrackUnpublished { .. })
        )),
        "never published, no unpublish event"
    );
    connected(&mut room, &alice.sid, transport, now);
    assert_eq!(
        room.published_track_count(),
        0,
        "a cancelled section is not published later"
    );
}

/// The WHIP-shaped session the pairing measures: a fixed-source publisher whose offer declared an
/// audio and a video section, each with the receiver the SDP names, added while the transport has
/// still not connected. `derive/whip-hold.mjs` holds `replaceTrack(null)` through negotiation, so the
/// oracle and the candidate both see the sections declared with `outbound-rtp.packetsSent` at zero.
fn fixed_source_sections() -> (Room, Instant, Joined, TransportId, Vec<TrackInfo>) {
    let (mut room, now) = room();
    let mut join = params("whip", 16, true);
    join.capabilities.one_shot = true;
    let alice = room.join(join, now).unwrap();
    let transport = transport_of(&room.take_effects(), &alice.sid, PcRole::Single);
    for (cid, kind, source) in [
        ("a0", TrackKind::Audio, TrackSource::Microphone),
        ("v0", TrackKind::Video, TrackSource::Camera),
    ] {
        room.handle_request(
            &alice.sid,
            alice.generation,
            SessionRequest::AddTrack(add_track(cid, kind, source)),
            now,
        );
    }
    let declared = signals_to(&room.take_effects(), &alice.sid)
        .into_iter()
        .filter_map(|event| match event {
            SignalEvent::TrackPublished { track, .. } => Some(track),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(declared.len(), 2, "both sections were declared");
    assert_eq!(room.published_track_count(), 0, "neither is visible yet");
    (room, now, alice, transport, declared)
}

fn section(
    alice: &Joined,
    transport: TransportId,
    cid: &str,
    kind: TrackKind,
    mid: &str,
    mime: &str,
    registration: crate::media_api::PublicationRegistration,
) -> RemoteMedia {
    RemoteMedia {
        registration,
        receiver_ssrc: None,
        participant: alice.sid.clone(),
        transport,
        mid: mid.into(),
        kind,
        msid_track_id: cid.into(),
        rids: vec![],
        mime_type: mime.into(),
    }
}

/// The track list the join notice carried (`media_events.rs:transport_connected` -> `snapshot()`),
/// which is the body `webhook/events.rs:43-47` marshals into `participant_joined` without stripping.
fn join_payload(effects: &[Effect]) -> Option<Vec<TrackInfo>> {
    effects.iter().find_map(|e| match e {
        Effect::Event(crate::events::EngineEvent::ParticipantJoined { participant, .. }) => {
            Some(participant.tracks.clone())
        }
        _ => None,
    })
}

/// The join and the publication notices of one turn, in emission order — the sequence the webhook
/// queue preserves per event key (`notifier.go:207-225`).
fn join_notice_order(effects: &[Effect]) -> Vec<&'static str> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::Event(crate::events::EngineEvent::ParticipantJoined { .. }) => Some("joined"),
            Effect::Event(crate::events::EngineEvent::TrackPublished { .. }) => Some("published"),
            _ => None,
        })
        .collect()
}

#[test]
fn the_join_notice_carries_sections_the_offer_declared_before_any_rtp() {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    let (mut room, now, alice, transport, declared) = fixed_source_sections();
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(section(
            &alice,
            transport,
            "a0",
            TrackKind::Audio,
            "0",
            "audio/opus",
            SdpReceiver,
        )),
        now,
    );
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(section(
            &alice,
            transport,
            "v0",
            TrackKind::Video,
            "1",
            "video/VP8",
            SdpReceiver,
        )),
        now,
    );
    room.take_effects();
    connected(&mut room, &alice.sid, transport, now);
    let effects = room.take_effects();
    let tracks = join_payload(&effects).expect("the connected primary transport emits the join");
    let sids = |tracks: &[TrackInfo]| tracks.iter().map(|t| t.sid.clone()).collect::<Vec<_>>();
    assert_eq!(
        sids(&tracks),
        sids(&declared),
        "fixed Go marshals the join over ToProtoWithVersion (`participant.go:948-1014`), whose track \
         list is UpTrackManager's published set, and AddPublishedTrack ran synchronously at each \
         OnTrack moment (`:3730`) — which for these sections is this same transport-connected turn"
    );
    assert_eq!(
        join_notice_order(&effects),
        vec!["joined", "published", "published"],
        "only the notice moved relative to the join: Go sends it from the goroutine spawned at the \
         same moment (`:3574-3605`), so it still lands after it"
    );
    assert_eq!(room.published_track_count(), 2);
}

#[test]
fn the_join_notice_excludes_sections_whose_publication_waits_for_its_first_rtp() {
    use crate::media_api::PublicationRegistration::Pending;
    let (mut room, now, alice, transport, declared) = fixed_source_sections();
    for (cid, kind, mid, mime) in [
        ("a0", TrackKind::Audio, "0", "audio/opus"),
        ("v0", TrackKind::Video, "1", "video/VP8"),
    ] {
        room.handle_media_event(
            MediaEvent::RemoteMediaAdded(section(&alice, transport, cid, kind, mid, mime, Pending)),
            now,
        );
    }
    room.take_effects();
    connected(&mut room, &alice.sid, transport, now);
    let effects = room.take_effects();
    assert!(
        join_payload(&effects)
            .expect("the join still fires")
            .is_empty(),
        "pion has not fired OnTrack for an RID or undeclared section, so Go's published set is empty \
         at the join whatever the offer declared"
    );
    assert_eq!(
        join_notice_order(&effects),
        vec!["joined"],
        "and no notice went out either"
    );
    for t in &declared {
        let sid = t.sid.clone();
        room.handle_media_event(
            MediaEvent::TrackMediaStarted {
                participant: alice.sid.clone(),
                transport,
                track_sid: sid,
                mime_type: match t.kind {
                    TrackKind::Audio => "audio/opus",
                    TrackKind::Video => "video/VP8",
                    _ => unreachable!(),
                }.into(),
                layers: vec![],
            },
            now,
        );
    }
    let effects = room.take_effects();
    assert_eq!(
        join_notice_order(&effects),
        vec!["published", "published"],
        "the gate is a delay, not a loss: each section is announced once its RTP arrives"
    );
    assert_eq!(room.published_track_count(), 2);
}

#[test]
fn the_join_notice_carries_only_the_declared_section_of_a_mixed_offer() {
    use crate::media_api::PublicationRegistration::{Pending, SdpReceiver};
    let (mut room, now, alice, transport, _declared) = fixed_source_sections();
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(section(
            &alice,
            transport,
            "a0",
            TrackKind::Audio,
            "0",
            "audio/opus",
            SdpReceiver,
        )),
        now,
    );
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(section(
            &alice,
            transport,
            "v0",
            TrackKind::Video,
            "1",
            "video/VP8",
            Pending,
        )),
        now,
    );
    room.take_effects();
    connected(&mut room, &alice.sid, transport, now);
    let effects = room.take_effects();
    assert_eq!(
        join_payload(&effects)
            .expect("the join still fires")
            .iter()
            .map(|t| t.kind)
            .collect::<Vec<_>>(),
        vec![TrackKind::Audio],
        "the promotion partitions on the same predicate the release does, section by section"
    );
    assert_eq!(join_notice_order(&effects), vec!["joined", "published"]);
    assert_eq!(
        room.participants[&alice.sid].deferred_publications.len(),
        1,
        "the RTP-gated section stays deferred rather than being published early"
    );
}

fn video_metadata_setup(
    rid: &str,
    ssrc: u32,
    repair_ssrc: u32,
) -> (Room, Instant, Joined, TransportId, TrackInfo) {
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &alice.sid, PcRole::Single);
    let mut request = add_track("cid", TrackKind::Video, TrackSource::Camera);
    request.layers = vec![VideoLayer {
        quality: VideoQuality::High,
        width: 1280,
        height: 720,
        bitrate: 800_000,
        ssrc,
        spatial_layer: 2,
        rid: rid.into(),
        repair_ssrc,
    }];
    request.simulcast_codecs = vec![SimulcastCodecRequest {
        codec: "VP8".into(),
        cid: "cid".into(),
        layers: request.layers.clone(),
        layer_mode: VideoLayerMode::OneSpatialLayerPerStream,
    }];
    room.handle_request(
        &alice.sid,
        alice.generation,
        SessionRequest::AddTrack(request),
        now,
    );
    let tracks = signals_to(&room.take_effects(), &alice.sid)
        .into_iter()
        .filter_map(|event| match event {
            SignalEvent::TrackPublished { track, .. } => Some(track),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(tracks.len(), 1);
    assert_eq!(room.published_track_count(), 0);
    (
        room,
        now,
        alice,
        transport,
        tracks.into_iter().next().unwrap(),
    )
}

fn video_media(
    alice: &Joined,
    transport: TransportId,
    registration: crate::media_api::PublicationRegistration,
) -> RemoteMedia {
    RemoteMedia {
        registration,
        receiver_ssrc: None,
        participant: alice.sid.clone(),
        transport,
        mid: "0".into(),
        kind: TrackKind::Video,
        msid_track_id: "cid".into(),
        rids: vec![],
        mime_type: "video/VP8".into(),
    }
}

fn publication_tracks(effects: &[Effect]) -> Vec<TrackInfo> {
    effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::Event(crate::events::EngineEvent::TrackPublished { track, .. }) => {
                Some(track.clone())
            }
            _ => None,
        })
        .collect()
}

#[test]
fn sdp_publication_without_rids_clears_signalled_layer_rids() {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    for rid in ["", "f"] {
        let (mut room, now, alice, transport, ack) = video_metadata_setup(rid, 17, 19);
        connected(&mut room, &alice.sid, transport, now);
        room.take_effects();
        room.handle_media_event(
            MediaEvent::RemoteMediaAdded(video_media(&alice, transport, SdpReceiver)),
            now,
        );
        let tracks = publication_tracks(&room.take_effects());
        assert_eq!(tracks.len(), 1);
        let mut expected = ack.layers;
        expected[0].rid.clear();
        expected[0].spatial_layer = 0;
        assert_eq!(
            tracks[0].layers, expected,
            "top-level signalled RID={rid:?}"
        );
        assert_eq!(
            tracks[0].codecs[0].layers, expected,
            "codec signalled RID={rid:?}"
        );
    }
}

#[test]
fn sdp_receiver_identity_precedes_publication_and_preserves_signalled_ssrc() {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    for already_connected in [false, true] {
        // `ssrc`/`repair` are what the client signalled in AddTrack. v1.14.1 clears them in
        // `clearServerOwnedFields` (participant.go:3379-3386) before the declaration is retained,
        // so the SDP receiver identity is the only SSRC a publication can carry. The offered FID
        // partner is no longer an input here at all — `regression::
        // publication_sdp_receiver_identity_is_available_before_rtp` grades that the
        // native repair SSRC stays out of the core identity.
        for (ssrc, repair) in [(0, 0), (0, 19), (17, 19), (17, 0)] {
            let expected_ssrc = 23;
            let (mut room, now, alice, transport, ack) = video_metadata_setup("f", ssrc, repair);
            if already_connected {
                connected(&mut room, &alice.sid, transport, now);
            }
            room.take_effects();
            let mut media = video_media(&alice, transport, SdpReceiver);
            media.receiver_ssrc = Some(23);
            room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
            let effects = room.take_effects();
            let updated = effects
                .iter()
                .find_map(|effect| match effect {
                    Effect::Media(MediaCommand::UpdatePublishedTrack { track }) => Some(track),
                    _ => None,
                })
                .unwrap();
            let mut expected = ack.layers.clone();
            assert_eq!((expected[0].ssrc, expected[0].repair_ssrc), (0, 0));
            expected[0].rid.clear();
            expected[0].spatial_layer = 0;
            expected[0].ssrc = expected_ssrc;
            // No repair assignment: `ack.layers` already carries the signalled value,
            // and the SDP partner must not add one.
            assert_eq!(updated.layers, expected);
            assert_eq!(updated.codecs[0].layers, expected);
            let tracks = if already_connected {
                publication_tracks(&effects)
            } else {
                assert!(publication_tracks(&effects).is_empty());
                connected(&mut room, &alice.sid, transport, now);
                publication_tracks(&room.take_effects())
            };
            assert_eq!(tracks.len(), 1);
            assert_eq!(tracks[0].sid, ack.sid);
            assert_eq!(tracks[0].mime_type, "video/VP8");
            assert_eq!(tracks[0].codecs[0].mime_type, "video/VP8");
            assert_eq!(tracks[0].layers, expected);
            assert_eq!(tracks[0].codecs[0].layers, expected);
            assert_eq!(room.participants[&alice.sid].info.tracks[0], tracks[0]);
        }
    }
}

#[test]
fn first_rtp_publication_contains_receiver_metadata_before_emitting_snapshot() {
    use crate::media_api::PublicationRegistration::Pending;
    let (mut room, now, alice, transport, ack) = video_metadata_setup("f", 17, 19);
    connected(&mut room, &alice.sid, transport, now);
    let bob = room.join(params("bob", 16, true), now).unwrap();
    room.take_effects();
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(video_media(&alice, transport, Pending)),
        now,
    );
    assert_eq!(room.published_track_count(), 0);
    assert!(publication_tracks(&room.take_effects()).is_empty());
    let mut expected = ack.layers.clone();
    expected[0].rid.clear();
    expected[0].spatial_layer = 0;
    expected[0].ssrc = 23;
    expected[0].repair_ssrc = 29;
    room.handle_media_event(
        MediaEvent::TrackMediaStarted {
            participant: alice.sid.clone(),
            transport,
            track_sid: ack.sid.clone(),
            mime_type: "video/vp8".into(),
            layers: expected.clone(),
        },
        now,
    );
    let effects = room.take_effects();
    let tracks = publication_tracks(&effects);
    assert_eq!(tracks.len(), 1);
    let observer_tracks = signals_to(&effects, &bob.sid)
        .into_iter()
        .filter_map(|event| match event {
            SignalEvent::ParticipantUpdate(infos) => infos
                .into_iter()
                .find(|info| info.sid == alice.sid)
                .map(|info| info.tracks),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(observer_tracks, vec![tracks.clone()]);
    assert_eq!(tracks[0].sid, ack.sid);
    assert_eq!(tracks[0].layers, expected);
    assert_eq!(tracks[0].mime_type, "video/vp8");
    assert_eq!(tracks[0].codecs[0].layers, expected);
    assert_eq!(tracks[0].codecs[0].mime_type, "video/vp8");
    assert_eq!(tracks[0].codecs[0].mid, "0");
    assert_eq!(tracks[0].codecs[0].cid, "cid");
    assert_eq!(room.participants[&alice.sid].info.tracks[0], tracks[0]);
    room.handle_media_event(
        MediaEvent::TrackMediaStarted {
            participant: alice.sid.clone(),
            transport,
            track_sid: ack.sid,
            mime_type: "video/vp8".into(),
            layers: expected,
        },
        now,
    );
    let duplicate = room.take_effects();
    assert!(publication_tracks(&duplicate).is_empty());
    assert!(signals_to(&duplicate, &bob.sid).is_empty());
    assert_eq!(room.participants[&alice.sid].info.tracks[0], tracks[0]);
    assert_eq!(room.published_track_count(), 1);
}

#[test]
fn cancelled_deferred_video_ignores_late_receiver_metadata() {
    use crate::media_api::PublicationRegistration::Pending;
    let (mut room, now, alice, transport, ack) = video_metadata_setup("f", 17, 19);
    connected(&mut room, &alice.sid, transport, now);
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(video_media(&alice, transport, Pending)),
        now,
    );
    assert_eq!(room.participants[&alice.sid].deferred_publications.len(), 1);
    room.handle_media_event(
        MediaEvent::RemoteMediaStopped {
            transport,
            participant: alice.sid.clone(),
            track_sid: ack.sid.clone(),
        },
        now,
    );
    assert!(
        room.participants[&alice.sid]
            .deferred_publications
            .is_empty()
    );
    room.take_effects();
    room.handle_media_event(
        MediaEvent::TrackMediaStarted {
            participant: alice.sid.clone(),
            transport,
            track_sid: ack.sid,
            mime_type: "video/vp8".into(),
            layers: ack.layers,
        },
        now,
    );
    assert!(room.take_effects().is_empty());
    assert_eq!(room.published_track_count(), 0);
    assert!(room.participants[&alice.sid].info.tracks.is_empty());
}

#[test]
fn raw_rid_registration_publishes_complete_metadata_and_completes_supervision() {
    use crate::media_api::PublicationRegistration::Pending;
    for backup in [false, true] {
        let (mut room, now, alice, transport, ack) = video_metadata_setup("f", 0, 0);
        Arc::make_mut(&mut room.policy).reconnect_on_publication_error = true;
        connected(&mut room, &alice.sid, transport, now);
        let bob = room.join(params("bob", 16, true), now).unwrap();
        let mut media = video_media(&alice, transport, Pending);
        media.rids = vec!["f".into()];
        room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
        let deferred = &mut room
            .participants
            .get_mut(&alice.sid)
            .unwrap()
            .deferred_publications[0];
        if backup {
            let mut codec = deferred.info.codecs[0].clone();
            codec.mime_type = "video/VP9".into();
            codec.cid = "backup-cid".into();
            codec.mid = "1".into();
            deferred.info.codecs.push(codec);
        }
        deferred.info.version = crate::model::TimedVersion {
            unix_micro: i64::MAX,
            ticks: 7,
        };
        let before = deferred.info.clone();
        let mut expected = before.layers.clone();
        expected[0].rid = "f".into();
        expected[0].spatial_layer = 0;
        expected[0].ssrc = 23;
        expected[0].repair_ssrc = 29;
        let mime = if backup { "video/VP9" } else { "video/VP8" };
        room.take_effects();
        let registered = || MediaEvent::PublicationRtpRegistered {
            participant: alice.sid.clone(),
            transport,
            track_sid: ack.sid.clone(),
            mime_type: mime.into(),
            payload_type: 96,
            receiver_layers: Some(expected.clone()),
        };
        room.handle_media_event(registered(), now);
        let effects = room.take_effects();
        let tracks = publication_tracks(&effects);
        assert_eq!(tracks.len(), 1);
        let mut complete = before.clone();
        complete.codecs[usize::from(backup)].layers = expected.clone();
        if !backup {
            complete.layers = expected.clone();
        }
        assert_eq!(tracks[0], complete);
        assert_eq!(room.participants[&alice.sid].info.tracks, tracks);
        let observer_tracks = signals_to(&effects, &bob.sid)
            .into_iter()
            .filter_map(|event| match event {
                SignalEvent::ParticipantUpdate(infos) => infos
                    .into_iter()
                    .find(|info| info.sid == alice.sid)
                    .map(|info| info.tracks),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(observer_tracks, vec![tracks.clone()]);
        assert!(
            !room.publication_monitors[&(alice.sid.clone(), ack.sid.clone())]
                .timed_out(now + Duration::from_secs(31))
        );
        room.handle_media_event(registered(), now);
        assert!(
            room.take_effects().is_empty(),
            "duplicate registration is idempotent"
        );
        room.tick(now + Duration::from_secs(31));
        assert!(room.participants.contains_key(&alice.sid));
        assert!(
            !signals_to(&room.take_effects(), &alice.sid)
                .iter()
                .any(|event| matches!(event, SignalEvent::Leave { .. }))
        );
    }
}

#[test]
fn raw_rid_registration_rejects_stale_invalid_and_canceled_publications() {
    use crate::media_api::PublicationRegistration::Pending;
    let (mut room, now, alice, transport, ack) = video_metadata_setup("f", 0, 0);
    room.participants
        .get_mut(&alice.sid)
        .unwrap()
        .capabilities
        .video_publication_requires_rtp = true;
    connected(&mut room, &alice.sid, transport, now);
    let mut media = video_media(&alice, transport, Pending);
    media.rids = vec!["f".into()];
    room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
    let before = room.participants[&alice.sid].deferred_publications[0]
        .info
        .clone();
    let mut layers = before.layers.clone();
    layers[0].ssrc = 23;
    layers[0].repair_ssrc = 29;
    room.take_effects();
    for invalid in 0..9 {
        if invalid == 8 {
            room.participants.get_mut(&alice.sid).unwrap().info.state =
                ParticipantState::Disconnected;
        }
        room.handle_media_event(
            MediaEvent::PublicationRtpRegistered {
                participant: if invalid == 0 {
                    ParticipantSid::from("PA_old")
                } else {
                    alice.sid.clone()
                },
                transport: if invalid == 1 {
                    TransportId::next()
                } else {
                    transport
                },
                track_sid: if invalid == 2 {
                    TrackSid::from("TR_old")
                } else {
                    ack.sid.clone()
                },
                mime_type: match invalid {
                    4 => "audio/opus",
                    5 => "",
                    _ => "video/VP8",
                }
                .into(),
                payload_type: if invalid == 3 { 0 } else { 96 },
                receiver_layers: match invalid {
                    6 => Some(vec![]),
                    7 => None,
                    _ => Some(layers.clone()),
                },
            },
            now,
        );
        assert_eq!(
            room.participants[&alice.sid].deferred_publications[0].info,
            before
        );
        assert_eq!(room.published_track_count(), 0);
        assert!(
            room.publication_monitors[&(alice.sid.clone(), ack.sid.clone())]
                .timed_out(now + Duration::from_secs(31))
        );
        assert!(room.take_effects().is_empty(), "invalid case {invalid}");
    }
    room.participants.get_mut(&alice.sid).unwrap().info.state = ParticipantState::Active;
    room.handle_media_event(
        MediaEvent::RemoteMediaStopped {
            transport,
            participant: alice.sid.clone(),
            track_sid: ack.sid.clone(),
        },
        now,
    );
    room.take_effects();
    room.handle_media_event(
        MediaEvent::PublicationRtpRegistered {
            participant: alice.sid.clone(),
            transport,
            track_sid: ack.sid.clone(),
            mime_type: "video/VP8".into(),
            payload_type: 96,
            receiver_layers: Some(layers),
        },
        now,
    );
    assert!(
        room.participants[&alice.sid]
            .deferred_publications
            .is_empty()
    );
    assert_eq!(room.published_track_count(), 0);
    assert!(
        !room
            .publication_monitors
            .contains_key(&(alice.sid, ack.sid))
    );
    assert!(room.take_effects().is_empty());
}

#[test]
fn go_video_sdp_preference_does_not_replace_declared_codec_identity() {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    let (mut room, now, alice, transport, ack) = video_metadata_setup("f", 0, 0);
    room.participants
        .get_mut(&alice.sid)
        .unwrap()
        .capabilities
        .video_publication_requires_rtp = true;
    connected(&mut room, &alice.sid, transport, now);
    room.take_effects();
    let mut media = video_media(&alice, transport, SdpReceiver);
    media.mime_type = "video/VP9".into();
    room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
    assert!(room.participants[&alice.sid].info.tracks.is_empty());
    room.handle_media_event(
        MediaEvent::PublicationRtpRegistered {
            participant: alice.sid.clone(),
            transport,
            track_sid: ack.sid.clone(),
            mime_type: "video/VP8".into(),
            payload_type: 96,
            receiver_layers: None,
        },
        now,
    );
    let effects = room.take_effects();
    let published = publication_tracks(&effects);
    assert_eq!(published.len(), 1);
    assert_eq!(published[0].codecs[0].mime_type, ack.codecs[0].mime_type);
    let updated = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::Media(MediaCommand::UpdatePublishedTrack { track }) => Some(track),
            _ => None,
        })
        .unwrap();
    assert_eq!(updated.codecs[0].mime_type, ack.codecs[0].mime_type);
}

fn check_no_rid_layer_presence(qualities: &[VideoQuality], spatial: &[i32]) {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &alice.sid, PcRole::Single);
    let mut request = add_track("cid", TrackKind::Video, TrackSource::Camera);
    request.layers = qualities
        .iter()
        .enumerate()
        .map(|(i, quality)| VideoLayer {
            quality: *quality,
            width: 320 * (i as u32 + 1),
            height: 180 * (i as u32 + 1),
            bitrate: 100_000 * (i as u32 + 1),
            ssrc: 0,
            spatial_layer: 17,
            rid: format!("signalled-{i}"),
            repair_ssrc: 0,
        })
        .collect();
    request.simulcast_codecs = vec![SimulcastCodecRequest {
        codec: "VP8".into(),
        cid: "cid".into(),
        layers: request.layers.clone(),
        layer_mode: VideoLayerMode::OneSpatialLayerPerStream,
    }];
    let mut expected = request.layers.clone();
    assert_eq!(expected.len(), spatial.len());
    for (layer, spatial) in expected.iter_mut().zip(spatial) {
        layer.spatial_layer = *spatial;
        layer.rid.clear();
    }
    if let Some(layer) = expected.iter_mut().find(|layer| layer.spatial_layer == 0) {
        // The offered FID partner stays out: `receiver_ssrc` contributes the primary
        // SSRC only, exactly like Go's `SetLayerSsrcsForRid(.., ssrc, 0)`.
        layer.ssrc = 424242;
    }
    room.handle_request(
        &alice.sid,
        alice.generation,
        SessionRequest::AddTrack(request),
        now,
    );
    connected(&mut room, &alice.sid, transport, now);
    room.take_effects();
    let mut media = video_media(&alice, transport, SdpReceiver);
    media.receiver_ssrc = Some(424242);
    room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
    let effects = room.take_effects();
    let tracks = publication_tracks(&effects);
    assert_eq!(tracks.len(), 1);
    assert_eq!(tracks[0].layers, expected);
    assert_eq!(tracks[0].codecs[0].layers, expected);
    let updated = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::Media(MediaCommand::UpdatePublishedTrack { track }) => Some(track),
            _ => None,
        })
        .unwrap();
    assert_eq!(updated.layers, expected);
    assert_eq!(updated.codecs[0].layers, expected);
}

#[test]
fn no_rid_sparse_qualities_use_present_spatial_indices() {
    use VideoQuality::{High, Low, Medium};
    check_no_rid_layer_presence(&[Low, High], &[0, 1]);
    check_no_rid_layer_presence(&[Medium, High], &[0, 1]);
}

/// `buffer.ValidVideoLayers` (`videolayerutils.go:43-71`) refuses the whole declaration, so no
/// spatial-index sharing is observable for a repeated or unnamed quality: the publication never
/// exists. The refusal is a bare `INVALID_REQUEST` — upstream sends no message for this clause.
fn check_no_rid_layers_refused(qualities: &[VideoQuality]) {
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    room.take_effects();
    let mut request = add_track("cid", TrackKind::Video, TrackSource::Camera);
    request.layers = qualities
        .iter()
        .enumerate()
        .map(|(i, quality)| VideoLayer {
            quality: *quality,
            width: 320 * (i as u32 + 1),
            height: 180 * (i as u32 + 1),
            bitrate: 100_000 * (i as u32 + 1),
            ssrc: 0,
            spatial_layer: 17,
            rid: format!("signalled-{i}"),
            repair_ssrc: 0,
        })
        .collect();
    request.simulcast_codecs = vec![SimulcastCodecRequest {
        codec: "VP8".into(),
        cid: "cid".into(),
        layers: request.layers.clone(),
        layer_mode: VideoLayerMode::OneSpatialLayerPerStream,
    }];
    room.handle_request(
        &alice.sid,
        alice.generation,
        SessionRequest::AddTrack(request),
        now,
    );
    let effects = room.take_effects();
    let signals = signals_to(&effects, &alice.sid);
    assert!(
        matches!(signals.as_slice(), [SignalEvent::RequestResponse { outcome: RequestOutcome::InvalidRequest, message, .. }] if message.is_empty()),
        "one bare refusal, got {signals:?}"
    );
    assert_eq!(room.published_track_count(), 0);
    assert!(room.participants[&alice.sid].info.tracks.is_empty());
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::Media(MediaCommand::ExpectTrack { .. })))
    );
}

#[test]
fn no_rid_duplicate_qualities_are_refused_before_publication() {
    use VideoQuality::Low;
    check_no_rid_layers_refused(&[Low, Low, VideoQuality::High]);
}

#[test]
fn no_rid_unknown_quality_is_refused_before_publication() {
    use VideoQuality::{High, Low};
    check_no_rid_layers_refused(&[Low, High, VideoQuality::from_i32(99)]);
}

#[test]
fn unknown_codec_releases_pending_rid_unless_replacement_is_queued() {
    use crate::media_api::PublicationRegistration::Pending;
    for queued in [false, true] {
        let (mut room, now, alice, transport, ack) = video_metadata_setup("f", 0, 0);
        connected(&mut room, &alice.sid, transport, now);
        let mut media = video_media(&alice, transport, Pending);
        media.rids = vec!["f".into()];
        media.msid_track_id = "webrtc-camera".into();
        room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
        let p = room.participants.get_mut(&alice.sid).unwrap();
        let pending = &p.deferred_publications[0];
        let layers = pending.info.layers.clone();
        if queued {
            let request = pending.pending.request.clone();
            room.handle_request(
                &alice.sid,
                alice.generation,
                SessionRequest::AddTrack(request),
                now,
            );
            assert_eq!(room.participants[&alice.sid].queued["cid"].len(), 1);
        }
        room.take_effects();
        room.handle_media_event(
            MediaEvent::PublicationRtpRegistered {
                participant: alice.sid.clone(),
                transport,
                track_sid: ack.sid.clone(),
                mime_type: "video/H265".into(),
                payload_type: 96,
                receiver_layers: Some(layers),
            },
            now,
        );
        // The same packet can also complete a frame. A queued replacement
        // keeps the SID alive, but does not authorize this receiver.
        room.handle_media_event(
            MediaEvent::TrackMediaStarted {
                participant: alice.sid.clone(),
                transport,
                track_sid: ack.sid.clone(),
                mime_type: "video/H265".into(),
                layers: ack.layers.clone(),
            },
            now,
        );
        assert!(room.participants[&alice.sid].info.tracks.is_empty());
        let p = &room.participants[&alice.sid];
        assert_eq!(p.deferred_publications.is_empty(), !queued);
        assert_eq!(p.is_released_cid("webrtc-camera"), !queued);
        assert_eq!(
            room.lifecycle_counters()
                .publish_outcomes
                .get(&("VIDEO".into(), "failure"))
                .copied()
                .unwrap_or(0),
            u64::from(!queued)
        );
        let effects = room.take_effects();
        assert_eq!(signals_to(&effects, &alice.sid).iter().any(|event| {
            matches!(event, SignalEvent::TrackUnpublished { track_sid } if track_sid == &ack.sid)
        }), !queued);
    }
}

#[test]
fn revoked_deferred_tracks_cannot_publish_on_connect_or_first_rtp() {
    use crate::media_api::PublicationRegistration::{Pending, SdpReceiver};
    for registration in [Pending, SdpReceiver] {
        for source_only in [false, true] {
            let (mut room, now, alice, transport) = setup();
            if registration == Pending {
                connected(&mut room, &alice.sid, transport, now);
            }
            let mut replacement = add_track("cid", TrackKind::Audio, TrackSource::Microphone);
            replacement.simulcast_codecs.push(SimulcastCodecRequest {
                codec: "opus".into(),
                cid: "queued-opus".into(),
                layers: vec![],
                layer_mode: Default::default(),
            });
            room.add_track(&alice.sid, replacement, now);
            room.handle_media_event(
                MediaEvent::RemoteMediaAdded(audio(&alice.sid, transport, registration, vec![])),
                now,
            );
            let p = &room.participants[&alice.sid];
            let track = p.deferred_publications[0].info.sid.clone();
            let mut permission = p.info.permission.clone();
            if source_only {
                permission.can_publish_sources = vec![TrackSource::Camera];
            } else {
                permission.can_publish = false;
            }
            room.take_effects();
            room.api_update_participant(
                &Identity::from("alice"),
                "",
                "",
                &BTreeMap::new(),
                Some(permission),
                now,
            )
            .unwrap();
            if registration == SdpReceiver {
                connected(&mut room, &alice.sid, transport, now);
            }
            room.handle_media_event(
                MediaEvent::TrackMediaStarted {
                    participant: alice.sid.clone(),
                    transport,
                    track_sid: track.clone(),
                    mime_type: "audio/opus".into(),
                    layers: vec![],
                },
                now,
            );
            assert_eq!(room.published_track_count(), 0, "{registration:?}");
            let effects = room.take_effects();
            assert!(effects.iter().any(|e| matches!(e,
                Effect::Media(MediaCommand::UnpublishTrack { track_sid }) if track_sid == &track
            )));
            assert!(!effects.iter().any(|e| matches!(e,
                Effect::Event(crate::events::EngineEvent::TrackPublished { .. })
            )));

            // Late media from the revoked queue must not claim a fresh microphone.
            let mut restored = room.participants[&alice.sid].info.permission.clone();
            restored.can_publish = true;
            restored.can_publish_sources = vec![TrackSource::Microphone];
            room.api_update_participant(
                &Identity::from("alice"),
                "",
                "",
                &BTreeMap::new(),
                Some(restored),
                now,
            )
            .unwrap();
            room.add_track(
                &alice.sid,
                add_track("fresh", TrackKind::Audio, TrackSource::Microphone),
                now,
            );
            let mut late = audio(&alice.sid, transport, SdpReceiver, vec![]);
            late.msid_track_id = "queued-opus".into();
            room.handle_media_event(MediaEvent::RemoteMediaAdded(late), now);
            let p = &room.participants[&alice.sid];
            assert_eq!(p.pending.len(), 1, "late queued codec consumed fresh AddTrack");
            assert_eq!(p.pending[0].request.cid, "fresh");
            assert!(p.is_released_cid("queued-opus"));
        }
    }
}

#[test]
fn wrong_kind_signal_or_codec_cid_does_not_consume_an_unrelated_microphone() {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    for cid in ["camera", "camera-vp8"] {
        let (mut room, now, alice, transport) = setup();
        connected(&mut room, &alice.sid, transport, now);
        let mut video = add_track("camera", TrackKind::Video, TrackSource::Camera);
        video.simulcast_codecs = vec![SimulcastCodecRequest {
            codec: "VP8".into(),
            cid: "camera-vp8".into(),
            layers: vec![],
            layer_mode: VideoLayerMode::OneSpatialLayerPerStream,
        }];
        room.add_track(&alice.sid, video, now);
        let mic = room.participants[&alice.sid].pending[0].info.sid.clone();
        room.take_effects();
        let mut wrong = audio(&alice.sid, transport, SdpReceiver, vec![]);
        wrong.msid_track_id = cid.into();
        wrong.mid = "wrong".into();
        room.handle_media_event(MediaEvent::RemoteMediaAdded(wrong), now);
        assert_eq!(room.published_track_count(), 0, "{cid}");
        assert_eq!(room.participants[&alice.sid].pending.len(), 2);
        assert!(
            !room
                .take_effects()
                .iter()
                .any(|effect| matches!(effect, Effect::Media(MediaCommand::BindTrack { .. })))
        );
        room.handle_media_event(
            MediaEvent::RemoteMediaAdded(audio(&alice.sid, transport, SdpReceiver, vec![])),
            now,
        );
        assert_eq!(
            room.participants[&alice.sid].published(&mic).unwrap().mid,
            "0"
        );
    }
}

#[test]
fn repeated_cid_before_first_rtp_keeps_the_next_audio_declaration_free() {
    use crate::media_api::PublicationRegistration::Pending;
    let (mut room, now, alice, transport) = setup();
    connected(&mut room, &alice.sid, transport, now);
    let first = audio(&alice.sid, transport, Pending, vec![]);
    room.handle_media_event(MediaEvent::RemoteMediaAdded(first.clone()), now);
    room.add_track(
        &alice.sid,
        add_track("second", TrackKind::Audio, TrackSource::Microphone),
        now,
    );
    room.handle_media_event(MediaEvent::RemoteMediaAdded(first), now);
    let p = &room.participants[&alice.sid];
    assert_eq!(p.deferred_publications.len(), 1);
    assert_eq!(p.pending[0].request.cid, "second");
}

#[test]
fn reoffer_before_add_track_uses_latest_receiver_without_reopening_it() {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &alice.sid, PcRole::Single);
    connected(&mut room, &alice.sid, transport, now);
    let mut media = video_media(&alice, transport, SdpReceiver);
    media.receiver_ssrc = Some(41);
    room.handle_media_event(MediaEvent::RemoteMediaAdded(media.clone()), now);
    media.receiver_ssrc = Some(42);
    room.handle_media_event(MediaEvent::RemoteMediaRefreshed(media.clone()), now);
    let mut req = add_track("cid", TrackKind::Video, TrackSource::Camera);
    req.layers.push(VideoLayer {
        quality: VideoQuality::High,
        width: 640,
        height: 360,
        bitrate: 400_000,
        spatial_layer: 0,
        rid: String::new(),
        ssrc: 0,
        repair_ssrc: 0,
    });
    req.simulcast_codecs = vec![SimulcastCodecRequest {
        codec: "vp8".into(),
        cid: "cid".into(),
        layers: req.layers.clone(),
        layer_mode: VideoLayerMode::OneSpatialLayerPerStream,
    }];
    room.add_track(&alice.sid, req, now);
    let tracks = publication_tracks(&room.take_effects());
    assert_eq!(tracks.len(), 1);
    assert_eq!(tracks[0].codecs[0].layers[0].ssrc, 42);
    room.handle_media_event(MediaEvent::RemoteMediaRefreshed(media), now);
    assert!(room.participants[&alice.sid].parked_media.is_empty());
    assert!(room.take_effects().is_empty());
}

#[test]
fn inactive_unbound_section_cannot_publish_a_later_microphone() {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &alice.sid, PcRole::Single);
    connected(&mut room, &alice.sid, transport, now);
    let mut media = audio(&alice.sid, transport, SdpReceiver, vec![]);
    media.msid_track_id = "old".into();
    room.handle_media_event(MediaEvent::RemoteMediaAdded(media.clone()), now);
    assert_eq!(room.participants[&alice.sid].parked_media.len(), 1);
    room.handle_media_event(
        MediaEvent::RemoteSectionInactive {
            participant: alice.sid.clone(),
            transport,
            mid: media.mid.clone(),
        },
        now,
    );
    room.add_track(
        &alice.sid,
        add_track("new", TrackKind::Audio, TrackSource::Microphone),
        now,
    );
    assert_eq!(room.published_track_count(), 0);
    media.msid_track_id = "new".into();
    room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
    assert_eq!(room.published_track_count(), 1);
}

#[test]
fn go_video_sdp_receiver_waits_for_first_valid_packet() {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    for connected_first in [false, true] {
        let (mut room, now, alice, transport, ack) = video_metadata_setup("f", 0, 0);
        room.participants
            .get_mut(&alice.sid)
            .unwrap()
            .capabilities
            .video_publication_requires_rtp = true;
        if connected_first {
            connected(&mut room, &alice.sid, transport, now);
        }
        let media = video_media(&alice, transport, SdpReceiver);
        room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
        if !connected_first {
            connected(&mut room, &alice.sid, transport, now);
        }
        assert!(room.participants[&alice.sid].info.tracks.is_empty());
        for payload_type in [0, 96, 96] {
            room.handle_media_event(
                MediaEvent::PublicationRtpRegistered {
                    participant: alice.sid.clone(),
                    transport,
                    track_sid: ack.sid.clone(),
                    mime_type: "video/VP8".into(),
                    payload_type,
                    receiver_layers: None,
                },
                now,
            );
            let tracks = &room.participants[&alice.sid].info.tracks;
            assert_eq!(tracks.len(), usize::from(payload_type != 0));
        }
        assert_eq!(publication_tracks(&room.take_effects()).len(), 1);
    }
}

#[test]
fn undeclared_sdp_video_codec_is_released_at_on_track() {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    for connected_first in [false, true] {
        let (mut room, now, alice, transport, ack) = video_metadata_setup("f", 0, 0);
        if connected_first {
            connected(&mut room, &alice.sid, transport, now);
        }
        let mut media = video_media(&alice, transport, SdpReceiver);
        media.mime_type = "video/H265".into();
        media.msid_track_id = "sdp-camera".into();
        room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
        if !connected_first {
            assert_eq!(room.participants[&alice.sid].deferred_publications.len(), 1);
            connected(&mut room, &alice.sid, transport, now);
        }
        let p = &room.participants[&alice.sid];
        assert!(p.info.tracks.is_empty());
        assert!(p.deferred_publications.is_empty());
        assert!(p.is_released_cid("sdp-camera"));
        let effects = room.take_effects();
        assert!(publication_tracks(&effects).is_empty());
        assert!(signals_to(&effects, &alice.sid).iter().any(|event| {
            matches!(event, SignalEvent::TrackUnpublished { track_sid } if track_sid == &ack.sid)
        }));
    }
}

#[test]
fn undeclared_frame_cannot_replace_published_video_codec_or_layers() {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    let (mut room, now, alice, transport, ack) = video_metadata_setup("f", 0, 0);
    connected(&mut room, &alice.sid, transport, now);
    let media = video_media(&alice, transport, SdpReceiver);
    room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
    let before = room.participants[&alice.sid].info.tracks[0].clone();
    let mut layers = before.layers.clone();
    layers[0].ssrc = 42;
    room.handle_media_event(
        MediaEvent::TrackMediaStarted {
            participant: alice.sid.clone(),
            transport,
            track_sid: ack.sid,
            mime_type: "video/H265".into(),
            layers,
        },
        now,
    );
    assert_eq!(room.participants[&alice.sid].info.tracks[0], before);
}

#[test]
fn publisher_rid_reoffer_updates_bound_video_without_republishing() {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    let (mut room, now, alice, transport, ack) = video_metadata_setup("f", 0, 0);
    let media = video_media(&alice, transport, SdpReceiver);
    room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
    let change = |transport, mid: &str, rid: &str| MediaEvent::PublisherRidsChanged {
        participant: alice.sid.clone(),
        transport,
        track_sid: ack.sid.clone(),
        mid: mid.into(),
        rids: vec![rid.into()],
    };
    room.handle_media_event(change(transport, "0", "h"), now);
    assert!(room.participants[&alice.sid].info.tracks.is_empty());
    connected(&mut room, &alice.sid, transport, now);
    let tracks = publication_tracks(&room.take_effects());
    assert_eq!(tracks.len(), 1);
    let original_layers = tracks[0].layers.clone();
    assert_eq!(original_layers[0].rid, "h");
    assert_eq!(tracks[0].codecs[0].layers[0].rid, "h");
    room.handle_media_event(change(transport, "0", "f"), now);
    room.handle_media_event(change(transport, "1", "q"), now);
    room.handle_media_event(change(TransportId::next(), "0", "q"), now);
    let track = &room.participants[&alice.sid].info.tracks[0];
    assert_eq!(track.layers, original_layers);
    assert_eq!(track.codecs[0].layers[0].rid, "f");
    assert!(room.take_effects().is_empty());

    // A frame queued before the reoffer still carries the previous RID.
    let mut layers = original_layers;
    layers[0].ssrc = 42;
    room.handle_media_event(
        MediaEvent::TrackMediaStarted {
            participant: alice.sid.clone(),
            transport,
            track_sid: ack.sid.clone(),
            mime_type: "video/VP8".into(),
            layers,
        },
        now,
    );
    room.handle_media_event(
        MediaEvent::LayerRepairBound {
            participant: alice.sid.clone(),
            transport,
            track_sid: ack.sid.clone(),
            primary: 42,
            repair: 43,
            rid: "f".into(),
        },
        now,
    );
    let track = &room.participants[&alice.sid].info.tracks[0];
    for layer in [&track.layers[0], &track.codecs[0].layers[0]] {
        assert_eq!(layer.rid, "f");
        assert_eq!((layer.ssrc, layer.repair_ssrc), (42, 43));
    }
}

#[test]
fn resume_during_deferred_publication_preserves_the_track_until_first_rtp() {
    use crate::media_api::PublicationRegistration::Pending;
    let (mut room, now, alice, transport) = setup();
    connected(&mut room, &alice.sid, transport, now);
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(audio(&alice.sid, transport, Pending, vec![])),
        now,
    );
    let track = room.participants[&alice.sid].deferred_publications[0]
        .info
        .sid
        .clone();
    let mut reconnect = params("alice", 16, true);
    reconnect.reconnect = true;
    reconnect.participant_sid = Some(alice.sid.clone());
    let now = now + Duration::from_secs(1);
    let resumed = room.join(reconnect, now).unwrap();
    let sync = |sid| {
        SessionRequest::SyncState(SyncState {
            publish_tracks: vec![sid],
            publish_data_tracks: vec![],
            track_sids_disabled: vec![],
            subscribe: true,
            subscription_track_sids: vec![],
        })
    };
    room.handle_request(&alice.sid, resumed.generation, sync(track.clone()), now);
    assert!(room.participants.contains_key(&alice.sid));
    assert_eq!(room.published_track_count(), 0);
    room.handle_media_event(
        MediaEvent::TrackMediaStarted {
            participant: alice.sid.clone(),
            transport,
            track_sid: track.clone(),
            mime_type: "audio/opus".into(),
            layers: vec![],
        },
        now,
    );
    assert!(room.participants[&alice.sid].published(&track).is_some());
    room.handle_request(
        &alice.sid,
        resumed.generation,
        sync(TrackSid::from("unknown")),
        now,
    );
    assert!(!room.participants.contains_key(&alice.sid));
}

#[test]
fn unmute_before_dtls_reaches_the_already_bound_receiver() {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    let (mut room, now, alice, transport) = setup();
    let track = room.participants[&alice.sid].pending[0].info.sid.clone();
    room.set_track_muted(&alice.sid, &track, true, now).unwrap();
    room.take_effects();
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(audio(&alice.sid, transport, SdpReceiver, vec![])),
        now,
    );
    assert!(room.take_effects().iter().any(|effect| matches!(
        effect,
        Effect::Media(MediaCommand::UpdatePublishedTrack { track: spec })
            if spec.sid == track && spec.muted
    )));
    room.set_track_muted(&alice.sid, &track, false, now).unwrap();
    assert!(matches!(
        room.take_effects().as_slice(),
        [Effect::Media(MediaCommand::SetPublisherMuted { track_sid, muted: false }),
         Effect::TrackMuteChanged(event)]
            if track_sid == &track && event.track.sid == track && !event.track.muted
    ));
    assert_eq!(room.published_track_count(), 0);
    connected(&mut room, &alice.sid, transport, now);
    assert!(!room.participants[&alice.sid].published(&track).unwrap().muted);
}

#[test]
fn sdp_receiver_retains_admin_mute_and_audio_updates_before_dtls() {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    use crate::model::AudioFeature;
    let (mut room, now, alice, transport) = setup();
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(audio(&alice.sid, transport, SdpReceiver, vec![])),
        now,
    );
    let track = room.participants[&alice.sid].deferred_publications[0]
        .info
        .sid
        .clone();
    let replacement = add_track("cid", TrackKind::Audio, TrackSource::Microphone);
    room.add_track(&alice.sid, replacement, now);
    assert_eq!(room.participants[&alice.sid].queued["cid"][0].info.sid, track);
    let muted = room
        .api_mute_track(&Identity("alice".into()), &track, true, now)
        .unwrap()
        .expect("the bound SDP receiver is still a pending track");
    assert!(muted.muted);
    assert!(room.update_audio_track(&alice.sid, &track, vec![AudioFeature::NoDtx], now));
    let queued = &room.participants[&alice.sid].queued["cid"][0].info;
    assert!(queued.muted && queued.disable_dtx);
    assert_eq!(room.published_track_count(), 0);
    room.take_effects();
    connected(&mut room, &alice.sid, transport, now);
    let published = room.participants[&alice.sid].published(&track).unwrap();
    assert!(published.muted && published.disable_dtx);
    assert!(room.take_effects().iter().any(|effect| matches!(
        effect,
        Effect::Media(MediaCommand::SetPublisherMuted { track_sid, muted: true }) if track_sid == &track
    )));
}

#[test]
fn queued_replacement_rechecks_permission_when_parked_media_is_retried() {
    for restore in [false, true] {
        check_queued_replacement(restore);
    }
}

fn check_queued_replacement(restore: bool) {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    let (mut room, now, alice, transport) = setup();
    connected(&mut room, &alice.sid, transport, now);
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(audio(&alice.sid, transport, SdpReceiver, vec![])),
        now,
    );
    let live = room.participants[&alice.sid].info.tracks[0].sid.clone();
    let mut replacement = add_track("cid", TrackKind::Audio, TrackSource::ScreenShareAudio);
    replacement.simulcast_codecs.push(SimulcastCodecRequest {
        codec: "opus".into(),
        cid: "screen-opus".into(),
        layers: vec![],
        layer_mode: Default::default(),
    });
    room.add_track(&alice.sid, replacement, now);
    let p = &room.participants[&alice.sid];
    let next = p.queued["cid"][0].info.sid.clone();
    assert_ne!(next, live);
    let mut permission = p.info.permission.clone();
    permission.can_publish_sources = vec![TrackSource::Microphone];
    room.api_update_participant(
        &Identity::from("alice"),
        "",
        "",
        &BTreeMap::new(),
        Some(permission),
        now,
    )
    .unwrap();
    room.add_track(
        &alice.sid,
        add_track("fresh", TrackKind::Audio, TrackSource::Microphone),
        now,
    );
    let mut late = audio(&alice.sid, transport, SdpReceiver, vec![]);
    late.mid = "2".into();
    late.msid_track_id = "screen-opus".into();
    room.handle_media_event(MediaEvent::RemoteMediaAdded(late), now);
    let p = &room.participants[&alice.sid];
    assert_eq!(p.queued["cid"][0].info.sid, next);
    assert_eq!(p.pending.len(), 1);
    assert!(p.published(&live).is_some());
    assert!(!p.is_released_cid("screen-opus"));
    if restore {
        room.api_update_participant(
            &Identity::from("alice"),
            "",
            "",
            &BTreeMap::new(),
            Some(Default::default()),
            now,
        )
        .unwrap();
    }
    let requests = room.take_effects().into_iter().filter(|effect| matches!(
        effect, Effect::TrackPublishRequested(event) if event.track.sid == next
    )).count();
    assert_eq!(requests, 1);
    room.unpublish_track(&alice.sid, &live, false, TrackClose::Announce, now);
    let effects = room.take_effects();
    assert!(!effects.iter().any(|effect| matches!(
        effect, Effect::TrackPublishRequested(_)
    )));
    assert!(signals_to(&effects, &alice.sid).iter().any(|e| matches!(
        e, SignalEvent::TrackPublished { track, .. } if track.sid == next
    )));
    assert_eq!(
        effects.iter().any(|e| matches!(
            e, Effect::Media(MediaCommand::BindTrack { track_sid, .. }) if track_sid == &next
        )),
        restore
    );
    let p = &room.participants[&alice.sid];
    assert!(p.queued.is_empty());
    assert_eq!(p.pending.len(), 1);
    assert_eq!(p.pending[0].request.cid, "fresh");
    assert_eq!(p.published(&next).is_some(), restore);
    assert_eq!(p.is_released_cid("screen-opus"), !restore);
}

#[test]
fn pending_audio_publishes_on_authenticated_rtp_before_frame_assembly() {
    use crate::media_api::PublicationRegistration::Pending;
    let (mut room, now, alice, transport) = setup();
    connected(&mut room, &alice.sid, transport, now);
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(audio(&alice.sid, transport, Pending, vec![])),
        now,
    );
    let track = room.participants[&alice.sid].deferred_publications[0]
        .info
        .sid
        .clone();
    let registration = |transport| MediaEvent::PublicationRtpRegistered {
        participant: alice.sid.clone(),
        transport,
        track_sid: track.clone(),
        mime_type: "audio/red".into(),
        payload_type: 63,
        receiver_layers: None,
    };
    room.handle_media_event(registration(TransportId::next()), now);
    assert!(publication_tracks(&room.take_effects()).is_empty());
    room.handle_media_event(registration(transport), now);
    let published = publication_tracks(&room.take_effects());
    assert_eq!(published.len(), 1);
    assert_eq!(published[0].mime_type, "audio/red");
    assert_eq!(published[0].codecs[0].mime_type, "audio/red");
    assert!(!room.publication_monitors[&(alice.sid.clone(), track.clone())]
        .timed_out(now + Duration::from_secs(31)));
    room.handle_media_event(
        MediaEvent::TrackMediaStarted {
            participant: alice.sid.clone(),
            transport,
            track_sid: track,
            mime_type: "audio/opus".into(),
            layers: vec![],
        },
        now,
    );
    assert!(publication_tracks(&room.take_effects()).is_empty());
    assert_eq!(room.participants[&alice.sid].info.tracks[0].mime_type, "audio/red");
}

#[test]
fn pending_video_without_rid_publishes_before_frame_assembly() {
    use crate::media_api::PublicationRegistration::Pending;

    for has_rid in [true, false] {
        let (mut room, now, alice, transport, ack) = video_metadata_setup("f", 0, 0);
        connected(&mut room, &alice.sid, transport, now);
        let mut media = video_media(&alice, transport, Pending);
        if has_rid {
            media.rids.push("f".into());
        }
        room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
        assert!(publication_tracks(&room.take_effects()).is_empty());
        let registration = MediaEvent::PublicationRtpRegistered {
            participant: alice.sid.clone(),
            transport,
            track_sid: ack.sid.clone(),
            mime_type: "video/VP8".into(),
            payload_type: 96,
            receiver_layers: None,
        };
        room.handle_media_event(registration, now);
        let published = publication_tracks(&room.take_effects());
        if has_rid {
            assert!(published.is_empty());
            continue;
        }
        assert_eq!(published.len(), 1);
        assert_eq!(published[0].sid, ack.sid);
        assert_eq!(published[0].mime_type, "video/VP8");
        room.handle_media_event(
            MediaEvent::TrackMediaStarted {
                participant: alice.sid.clone(),
                transport,
                track_sid: ack.sid,
                mime_type: "video/VP8".into(),
                layers: ack.layers,
            },
            now,
        );
        assert!(publication_tracks(&room.take_effects()).is_empty());
    }
}

#[test]
fn pending_video_reoffer_uses_current_primary_mid_rids() {
    use crate::media_api::PublicationRegistration::Pending;

    for add_rid in [true, false] {
        let (mut room, now, alice, transport, ack) = video_metadata_setup("f", 0, 0);
        connected(&mut room, &alice.sid, transport, now);
        let mut media = video_media(&alice, transport, Pending);
        if !add_rid {
            media.rids.push("f".into());
        }
        room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
        let change = |transport, mid: &str, enabled| MediaEvent::PublisherRidsChanged {
            participant: alice.sid.clone(),
            transport,
            track_sid: ack.sid.clone(),
            mid: mid.into(),
            rids: if enabled { vec!["f".into()] } else { vec![] },
        };
        room.handle_media_event(change(transport, "0", add_rid), now);
        room.handle_media_event(change(transport, "1", !add_rid), now);
        room.handle_media_event(change(TransportId::next(), "0", !add_rid), now);
        let packet = |receiver_layers| MediaEvent::PublicationRtpRegistered {
            participant: alice.sid.clone(),
            transport,
            track_sid: ack.sid.clone(),
            mime_type: "video/VP8".into(),
            payload_type: 96,
            receiver_layers,
        };
        room.handle_media_event(packet(None), now);
        let published = publication_tracks(&room.take_effects());
        if add_rid {
            assert!(published.is_empty());
            let mut layers = room.participants[&alice.sid].deferred_publications[0].info.layers.clone();
            layers[0].ssrc = 42;
            room.handle_media_event(packet(Some(layers)), now);
            assert_eq!(publication_tracks(&room.take_effects()).len(), 1);
        } else {
            assert_eq!(published.len(), 1);
        }
    }
}

#[test]
fn early_video_packet_and_frame_preserve_sdp_join_order() {
    use crate::media_api::PublicationRegistration::SdpReceiver;

    let (mut room, now, alice, transport, ack) = video_metadata_setup("f", 0, 0);
    let media = video_media(&alice, transport, SdpReceiver);
    room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
    let mut layers = room.participants[&alice.sid].deferred_publications[0].info.layers.clone();
    layers[0].ssrc = 42;
    room.handle_media_event(
        MediaEvent::PublicationRtpRegistered {
            participant: alice.sid.clone(),
            transport,
            track_sid: ack.sid.clone(),
            mime_type: "video/VP8".into(),
            payload_type: 96,
            receiver_layers: Some(layers.clone()),
        },
        now,
    );
    assert!(room.participants[&alice.sid].info.tracks.is_empty());
    room.handle_media_event(
        MediaEvent::TrackMediaStarted {
            participant: alice.sid.clone(),
            transport,
            track_sid: ack.sid.clone(),
            mime_type: "video/VP8".into(),
            layers,
        },
        now,
    );
    assert!(publication_tracks(&room.take_effects()).is_empty());
    connected(&mut room, &alice.sid, transport, now);
    let effects = room.take_effects();
    let published = publication_tracks(&effects);
    assert_eq!(published.len(), 1);
    assert_eq!(published[0].layers[0].ssrc, 42);
    assert_eq!(join_payload(&effects).unwrap()[0].sid, ack.sid);
    assert_eq!(join_notice_order(&effects), ["joined", "published"]);
}

#[test]
fn repair_before_join_reaches_both_track_views_without_republishing() {
    use crate::media_api::PublicationRegistration::SdpReceiver;

    let (mut room, now, alice, transport, ack) = video_metadata_setup("f", 0, 0);
    let mut media = video_media(&alice, transport, SdpReceiver);
    media.receiver_ssrc = Some(42);
    room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
    room.handle_media_event(
        MediaEvent::PublisherRidsChanged {
            participant: alice.sid.clone(),
            transport,
            track_sid: ack.sid.clone(),
            mid: "0".into(),
            rids: vec!["f".into()],
        },
        now,
    );
    let mapping = |transport, repair| MediaEvent::LayerRepairBound {
        participant: alice.sid.clone(),
        transport,
        track_sid: ack.sid.clone(),
        primary: 42,
        repair,
        rid: "f".into(),
    };
    let snapshot = room.participants[&alice.sid].deferred_publications[0].info.layers.clone();
    let frame = |layers| MediaEvent::TrackMediaStarted {
        participant: alice.sid.clone(),
        transport,
        track_sid: ack.sid.clone(),
        mime_type: "video/VP8".into(),
        layers,
    };
    room.handle_media_event(mapping(TransportId::next(), 99), now);
    room.handle_media_event(mapping(transport, 43), now);
    room.handle_media_event(frame(snapshot.clone()), now);
    assert!(publication_tracks(&room.take_effects()).is_empty());
    connected(&mut room, &alice.sid, transport, now);
    let effects = room.take_effects();
    for tracks in [join_payload(&effects).unwrap(), publication_tracks(&effects)] {
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].layers[0].repair_ssrc, 43);
        assert_eq!(tracks[0].codecs[0].layers[0].repair_ssrc, 43);
    }
    room.handle_media_event(mapping(transport, 44), now);
    let mut conflict = snapshot;
    for (ssrc, repair) in [(42, 45), (0, 0), (88, 89)] {
        conflict[0].ssrc = ssrc;
        conflict[0].repair_ssrc = repair;
        room.handle_media_event(frame(conflict.clone()), now);
        let track = &room.participants[&alice.sid].info.tracks[0];
        for layer in [&track.layers[0], &track.codecs[0].layers[0]] {
            assert_eq!((layer.ssrc, layer.repair_ssrc), (42, 43));
        }
    }
    assert!(room.take_effects().is_empty());
}

#[test]
fn stale_stop_cannot_cancel_a_pending_or_live_publication() {
    use crate::media_api::PublicationRegistration::SdpReceiver;

    let (mut room, now, alice, transport, ack) = video_metadata_setup("f", 0, 0);
    let media = video_media(&alice, transport, SdpReceiver);
    room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
    let stop = |transport| MediaEvent::RemoteMediaStopped {
        participant: alice.sid.clone(),
        transport,
        track_sid: ack.sid.clone(),
    };
    room.take_effects();
    let old = TransportId::next();
    room.handle_media_event(stop(old), now);
    assert_eq!(room.participants[&alice.sid].deferred_publications.len(), 1);
    assert!(room.take_effects().is_empty());
    connected(&mut room, &alice.sid, transport, now);
    assert_eq!(publication_tracks(&room.take_effects()).len(), 1);
    room.handle_media_event(stop(old), now);
    assert_eq!(room.published_track_count(), 1);
    assert!(room.take_effects().is_empty());
    room.handle_media_event(stop(transport), now);
    assert_eq!(room.published_track_count(), 0);
}

#[test]
fn frame_from_retired_transport_cannot_publish_or_rewrite_video() {
    use crate::media_api::PublicationRegistration::Pending;
    let (mut room, now, alice, transport, ack) = video_metadata_setup("f", 0, 0);
    connected(&mut room, &alice.sid, transport, now);
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(video_media(&alice, transport, Pending)),
        now,
    );
    let frame = |participant, transport, ssrc| {
        let mut layers = ack.layers.clone();
        layers[0].ssrc = ssrc;
        MediaEvent::TrackMediaStarted {
            participant,
            transport,
            track_sid: ack.sid.clone(),
            mime_type: "video/VP8".into(),
            layers,
        }
    };
    room.take_effects();
    let old = TransportId::next();
    room.handle_media_event(frame(alice.sid.clone(), old, 11), now);
    room.handle_media_event(frame(ParticipantSid::from("PA_other"), transport, 12), now);
    assert!(room.take_effects().is_empty());
    assert_eq!(room.published_track_count(), 0);
    room.handle_media_event(frame(alice.sid.clone(), transport, 42), now);
    assert_eq!(publication_tracks(&room.take_effects()).len(), 1);
    room.handle_media_event(frame(alice.sid.clone(), old, 99), now);
    assert_eq!(room.participants[&alice.sid].info.tracks[0].layers[0].ssrc, 42);
    assert!(room.take_effects().is_empty());
}

#[test]
fn wrong_kind_media_cannot_consume_or_publish_a_microphone() {
    use crate::media_api::PublicationRegistration::Pending;
    let (mut room, now, alice, transport) = setup();
    connected(&mut room, &alice.sid, transport, now);
    let mut media = audio(&alice.sid, transport, Pending, vec![]);
    let mut wrong = media.clone();
    wrong.mime_type = "video/VP8".into();
    room.take_effects();
    room.handle_media_event(MediaEvent::RemoteMediaAdded(wrong), now);
    assert_eq!(room.participants[&alice.sid].pending.len(), 1);
    assert!(room.take_effects().is_empty());
    media.mime_type = "audio/red".into();
    room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
    let track_sid = room.participants[&alice.sid].deferred_publications[0].info.sid.clone();
    let frame = |mime: &str| MediaEvent::TrackMediaStarted {
        participant: alice.sid.clone(),
        transport,
        track_sid: track_sid.clone(),
        mime_type: mime.into(),
        layers: vec![],
    };
    room.take_effects();
    for mime in ["video/VP8", "application/data", ""] {
        room.handle_media_event(frame(mime), now);
        assert_eq!(room.published_track_count(), 0);
        assert!(room.take_effects().is_empty());
    }
    room.handle_media_event(frame("audio/opus"), now);
    let tracks = publication_tracks(&room.take_effects());
    assert_eq!(tracks.len(), 1);
    assert_eq!(tracks[0].mime_type, "audio/red");
}

#[test]
fn audio_frame_cannot_reject_a_pending_video_codec() {
    use crate::media_api::PublicationRegistration::Pending;
    let (mut room, now, alice, transport, ack) = video_metadata_setup("f", 0, 0);
    connected(&mut room, &alice.sid, transport, now);
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(video_media(&alice, transport, Pending)),
        now,
    );
    let frame = |mime: &str| MediaEvent::TrackMediaStarted {
        participant: alice.sid.clone(),
        transport,
        track_sid: ack.sid.clone(),
        mime_type: mime.into(),
        layers: vec![],
    };
    room.take_effects();
    room.handle_media_event(frame("audio/opus"), now);
    assert!(room.take_effects().is_empty());
    assert_eq!(room.participants[&alice.sid].deferred_publications.len(), 1);
    room.handle_media_event(frame("video/VP8"), now);
    assert_eq!(publication_tracks(&room.take_effects()).len(), 1);
    room.handle_media_event(frame("audio/opus"), now);
    assert!(room.take_effects().is_empty());
}

#[test]
fn receiver_without_mid_waits_for_resolved_section() {
    use crate::media_api::PublicationRegistration::Pending;
    let (mut room, now, alice, transport) = setup();
    connected(&mut room, &alice.sid, transport, now);
    let media = audio(&alice.sid, transport, Pending, vec![]);
    let mut unresolved = media.clone();
    unresolved.mid.clear();
    room.take_effects();
    room.handle_media_event(MediaEvent::RemoteMediaAdded(unresolved), now);
    assert_eq!(room.participants[&alice.sid].pending.len(), 1);
    assert!(room.take_effects().is_empty());
    let mid = media.mid.clone();
    room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
    let p = &room.participants[&alice.sid];
    assert!(p.pending.is_empty());
    assert_eq!(p.deferred_publications.len(), 1);
    assert_eq!(p.deferred_publications[0].info.mid, mid);
}

#[test]
fn update_video_refreshes_bound_receiver_before_announcement() {
    use crate::media_api::PublicationRegistration::SdpReceiver;

    let (mut room, now, owner, transport, ack) = video_metadata_setup("f", 0, 0);
    let media = video_media(&owner, transport, SdpReceiver);
    room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
    room.take_effects();
    video_owner_request(&mut room, &owner, &ack.sid, 540, 960, now);
    let effects = room.take_effects();
    assert!(matches!(effects.as_slice(),
        [Effect::TrackPublishedUpdate(event), Effect::Media(MediaCommand::UpdatePublishedTrack { track })]
            if track.sid == ack.sid && track.cid == "cid" && track.dimensions == (540, 960)
                && event.track.sid == ack.sid && event.participant == owner.sid
                && (event.track.width, event.track.height) == track.dimensions
    ));
    assert_eq!(room.published_track_count(), 0);
    connected(&mut room, &owner.sid, transport, now);
    let tracks = publication_tracks(&room.take_effects());
    assert_eq!(tracks.len(), 1);
    assert_eq!((tracks[0].width, tracks[0].height), (540, 960));
}

#[test]
fn early_whip_size_survives_a_queued_frame_and_reaches_join() {
    use crate::media_api::PublicationRegistration::SdpReceiver;

    let (mut room, now, alice, transport, ack) = video_metadata_setup("f", 0, 0);
    room.participants.get_mut(&alice.sid).unwrap().capabilities.one_shot = true;
    let media = video_media(&alice, transport, SdpReceiver);
    room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
    let mut layers = room.participants[&alice.sid].deferred_publications[0].info.layers.clone();
    layers[0].ssrc = 42;
    room.handle_media_event(
        MediaEvent::TrackVideoSizeChanged {
            participant: alice.sid.clone(),
            transport,
            track_sid: ack.sid.clone(),
            mime_type: "video/VP8".into(),
            sizes: vec![(640, 360)],
        },
        now,
    );
    room.handle_media_event(
        MediaEvent::TrackMediaStarted {
            participant: alice.sid.clone(),
            transport,
            track_sid: ack.sid.clone(),
            mime_type: "video/VP8".into(),
            layers,
        },
        now,
    );
    for (participant, source) in [
        (alice.sid.clone(), TransportId::next()),
        (ParticipantSid::from("PA_unrelated"), transport),
    ] {
        room.handle_media_event(
            MediaEvent::TrackVideoSizeChanged {
                participant,
                transport: source,
                track_sid: ack.sid.clone(),
                mime_type: "video/VP8".into(),
                sizes: vec![(1920, 1080)],
            },
            now,
        );
    }
    let effects = room.take_effects();
    assert!(publication_tracks(&effects).is_empty());
    let sizes = effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::TrackPublishedUpdate(event) => Some((event.track.width, event.track.height)),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(sizes, [(640, 360)]);
    connected(&mut room, &alice.sid, transport, now);
    let effects = room.take_effects();
    assert_eq!(join_notice_order(&effects), ["joined", "published"]);
    for track in [&join_payload(&effects).unwrap()[0], &publication_tracks(&effects)[0]] {
        assert_eq!((track.width, track.height), (640, 360));
        assert_eq!((track.layers[0].width, track.layers[0].height), (640, 360));
        assert_eq!(track.layers[0].ssrc, 42);
        assert_eq!(track.layers, track.codecs[0].layers);
    }
}

#[test]
fn max_layer_change_uses_receiver_quality_and_ignores_stale_transport() {
    use crate::media_api::PublicationRegistration::SdpReceiver;
    let (mut room, now, alice, transport, ack) = video_metadata_setup("f", 0, 0);
    let media = video_media(&alice, transport, SdpReceiver);
    room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
    room.take_effects();
    let info = &room.participants[&alice.sid].deferred_publications[0].info;
    let layer = &info.codecs[0].layers[0];
    let spatial = layer.spatial_layer;
    for (source, index) in [(TransportId::next(), spatial), (transport, spatial), (transport, -1)] {
        room.handle_media_event(MediaEvent::MaxAvailableLayerChanged {
            participant: alice.sid.clone(),
            transport: source,
            track_sid: ack.sid.clone(),
            mime_type: "video/VP8".into(),
            spatial: index,
        }, now);
    }
    let changes = room.take_effects().into_iter().filter_map(|effect| match effect {
        Effect::MaxLayerChanged(e) => Some((e.quality, e.width, e.height)),
        _ => None,
    }).collect::<Vec<_>>();
    assert_eq!(changes, [(VideoQuality::High, 1280, 720), (VideoQuality::Off, 0, 0)]);
}
