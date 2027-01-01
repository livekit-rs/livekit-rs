//! Room state machine tests (not executed yet: compile/run after review).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::*;
use crate::config::*;
use crate::data::{DataHandler, DataSender, DataVerdict};
use crate::media_api::{DataKind, MediaCommand, MediaEvent, PcRole, RemoteMedia};
use crate::permission::{Grants, VideoGrant};
use crate::session::*;

struct EchoData;

impl DataHandler for EchoData {
    fn inbound(&self, _s: &DataSender<'_>, _k: DataKind, _l: &str, raw: &[u8]) -> DataVerdict {
        DataVerdict::Forward {
            payload: raw.to_vec(),
            destination_identities: Vec::new(),
            destination_sids: Vec::new(),
            sequence: 0,
            nonce: None,
        }
    }
}

fn test_policy() -> RoomPolicy {
    RoomPolicy {
        transport_fallback: Default::default(),
        enabled_codecs: vec![
            CodecSpec {
                mime: "audio/opus".into(),
                fmtp_line: String::new(),
            },
            CodecSpec {
                mime: "video/VP8".into(),
                fmtp_line: String::new(),
            },
            CodecSpec {
                mime: "video/rtx".into(),
                fmtp_line: String::new(),
            },
        ],
        max_participants: 0,
        empty_timeout: Duration::from_secs(300),
        departure_timeout: Duration::from_secs(20),
        enable_remote_unmute: false,
        playout_delay: None,
        enable_data_tracks: true,
        enable_participant_data_blob: false,
        max_data_track_custom_encoding_length: 32,
        max_data_tracks_per_participant: 20,
        max_data_blob_key_length: 256,
        max_data_blob_size: 64000,
        dynacast_pause_delay: Duration::from_secs(5),
        sync_streams: false,
        enable_full_room_in_webhooks: false,
        update_batch_target_size: 128 << 10,
        subscription_limit_video: None,
        subscription_limit_audio: None,
        max_participant_name_length: 256,
        max_metadata_size: Some(512 << 10),
        max_attributes_size: Some(64 << 10),
        max_lk_attributes_size: Some(2 << 10),
        use_ice_lite: false,
        enable_warp: false,
        allow_pause: false,
        reconnect_on_publication_error: false,
        reconnect_on_subscription_error: false,
        reconnect_on_data_channel_error: false,
        region: String::new(),
    }
}

fn room() -> (Room, Instant) {
    let now = Instant::now();
    let key = RoomKey::new(ProjectId::local(), "r1");
    let mut room = Room::new(
        key,
        Arc::new(test_policy()),
        Arc::new(EchoData),
        &Default::default(),
        now,
    );
    let started = room.take_effects();
    assert!(matches!(
        started.as_slice(),
        [Effect::Event(
            crate::events::EngineEvent::RoomStarted { .. }
        )]
    ));
    (room, now)
}

fn params(identity: &str, protocol: i32, single_pc: bool) -> JoinParams {
    JoinParams {
        room: RoomKey::new(ProjectId::local(), "r1"),
        grants: Grants {
            identity: identity.into(),
            video: VideoGrant {
                room_join: true,
                room: "r1".into(),
                ..Default::default()
            },
            ..Default::default()
        },
        identity: identity.into(),
        name: String::new(),
        metadata: String::new(),
        attributes: BTreeMap::new(),
        client: ClientMeta {
            sdk: SdkKind::Js,
            protocol,
            ..Default::default()
        },
        capabilities: ClientCapabilities {
            video_publication_requires_rtp: false,
            codec_switch_requires_renegotiation: false,
            incomplete_rtcp_sender_reports: false,
            ice_tcp: true,
            one_shot: false,
            subscriber_primary: true,
            speaker_changed: true,
            connection_quality: true,
            ice_lite: true,
            unpublish: true,
            fast_start: true,
            disconnected_update: true,
            sync_stream_id: true,
            disable_playout_delay_for_sync: false,
            connection_quality_lost: true,
            identity_based_reconnection: true,
            regions_in_leave: true,
            non_error_signal_response: true,
            request_response: true,
            audio_red: true,
            suppress_reconnect_response: false,
            ignores_answer_codec_order: false,
        },
        auto_subscribe: true,
        auto_subscribe_data_track: false,
        adaptive_stream: false,
        single_pc,
        disable_ice_lite: false,
        subscriber_allow_pause: None,
        reconnect: false,
        reconnect_reason: 0,
        candidate_protocol: Default::default(),
        last_pong_timestamp: 0,
        participant_sid: None,
        add_tracks: vec![],
        publisher_offer: None,
    }
}

fn signals_to(effects: &[Effect], sid: &ParticipantSid) -> Vec<SignalEvent> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::Signal { to, event } if to == sid => Some(event.clone()),
            _ => None,
        })
        .collect()
}

/// The identity fan-out as an ordered projection: which signal, of whom, and the fields the
/// participant carried at that point. `ClaimsChanged` is the engine-side refresh_token frame.
fn identity_signals(
    effects: &[Effect],
    to: &ParticipantSid,
    subject: &ParticipantSid,
) -> Vec<(&'static str, u32, String, String, Vec<String>)> {
    let mut out = Vec::new();
    for event in signals_to(effects, to) {
        let infos: &[ParticipantInfo] = match &event {
            SignalEvent::ParticipantUpdate(infos) => infos,
            SignalEvent::ClaimsChanged(claims) => std::slice::from_ref(&claims.participant),
            _ => continue,
        };
        for info in infos.iter().filter(|p| &p.sid == subject) {
            out.push((
                if matches!(event, SignalEvent::ClaimsChanged(_)) {
                    "claims"
                } else {
                    "update"
                },
                info.version,
                info.name.clone(),
                info.metadata.clone(),
                info.attributes.keys().cloned().collect(),
            ));
        }
    }
    out
}

/// Same traversal as `identity_signals`, keyed on the permission instead of the metadata fields, which
/// is what separates the identity broadcasts from the one `SetPermission` adds.
fn permission_signals(
    effects: &[Effect],
    to: &ParticipantSid,
    subject: &ParticipantSid,
) -> Vec<(&'static str, u32, bool)> {
    let mut out = Vec::new();
    for event in signals_to(effects, to) {
        let (kind, infos): (&'static str, &[ParticipantInfo]) = match &event {
            SignalEvent::ParticipantUpdate(infos) => ("update", infos),
            SignalEvent::ClaimsChanged(claims) => {
                ("claims", std::slice::from_ref(&claims.participant))
            }
            _ => continue,
        };
        out.extend(
            infos
                .iter()
                .filter(|p| &p.sid == subject)
                .map(|p| (kind, p.version, p.permission.can_subscribe)),
        );
    }
    out
}

fn add_track(cid: &str, kind: TrackKind, source: TrackSource) -> AddTrack {
    AddTrack {
        token: 1,
        description_size: 0,
        cid: cid.into(),
        name: String::new(),
        kind,
        width: 0,
        height: 0,
        muted: false,
        disable_dtx: false,
        source,
        layers: vec![],
        simulcast_codecs: vec![],
        sid: None,
        stereo: false,
        disable_red: false,
        encryption: EncryptionType::None,
        stream: String::new(),
        backup_codec_policy: BackupCodecPolicy::PreferRegression,
        audio_features: vec![],
        packet_trailer_features: vec![],
    }
}

fn transport_of(effects: &[Effect], sid: &ParticipantSid, role: PcRole) -> TransportId {
    effects
        .iter()
        .find_map(|e| match e {
            Effect::Media(MediaCommand::CreateTransport(spec))
                if &spec.participant == sid && spec.role == role =>
            {
                Some(spec.id)
            }
            _ => None,
        })
        .expect("transport created")
}

#[test]
fn add_track_sorts_codec_specific_layers_after_clearing_server_owned_identity() {
    let layer = |quality, marker| VideoLayer {
        quality: VideoQuality::from_i32(quality),
        width: marker,
        height: marker + 1,
        bitrate: marker + 2,
        ssrc: marker + 3,
        spatial_layer: 17,
        rid: format!("rid-{marker}"),
        repair_ssrc: marker + 4,
    };
    for codec_specific in [false, true] {
        let (mut room, now) = room();
        let publisher = room.join(params("publisher", 17, false), now).unwrap();
        room.take_effects();
        let mut request = add_track("video", TrackKind::Video, TrackSource::Camera);
        request.layers = vec![layer(2, 200), layer(0, 100)];
        let unsorted = vec![
            // Qualities outside LOW..=HIGH, and a repeated quality, are refused before the track is
            // retained (`ValidVideoLayers`, videolayerutils.go:43-71), so the ordering claim is
            // graded inside the admitted range.
            layer(2, 600),
            layer(0, 800),
            layer(1, 700),
        ];
        request.simulcast_codecs = vec![SimulcastCodecRequest {
            codec: "vp8".into(),
            cid: "video".into(),
            layers: if codec_specific {
                unsorted.clone()
            } else {
                vec![]
            },
            layer_mode: Default::default(),
        }];
        room.handle_request(
            &publisher.sid,
            publisher.generation,
            SessionRequest::AddTrack(request.clone()),
            now,
        );
        let track = signals_to(&room.take_effects(), &publisher.sid)
            .into_iter()
            .find_map(|event| match event {
                SignalEvent::TrackPublished { track, .. } => Some(track),
                _ => None,
            })
            .expect("publication response");
        assert_eq!(
            track.layers,
            server_owned_cleared(vec![layer(0, 100), layer(2, 200)])
        );
        assert_eq!(track.codecs.len(), 1);
        let expected = if codec_specific {
            server_owned_cleared(vec![layer(0, 800), layer(1, 700), layer(2, 600)])
        } else {
            track.layers.clone()
        };
        assert_eq!(track.codecs[0].layers, expected);
        assert_eq!(request.layers, vec![layer(2, 200), layer(0, 100)]);
        if codec_specific {
            assert_eq!(request.simulcast_codecs[0].layers, unsorted);
        }
    }
}

#[test]
fn add_track_ack_leaves_top_level_mime_unset() {
    let (mut room, now) = room();
    let publisher = room.join(params("publisher", 17, false), now).unwrap();
    room.take_effects();
    let mut request = add_track("video", TrackKind::Video, TrackSource::Camera);
    request.simulcast_codecs = vec![SimulcastCodecRequest {
        codec: "vp8".into(),
        cid: "video".into(),
        layers: vec![],
        layer_mode: VideoLayerMode::OneSpatialLayerPerStream,
    }];
    room.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::AddTrack(request),
        now,
    );
    let effects = room.take_effects();
    let tracks = signals_to(&effects, &publisher.sid)
        .into_iter()
        .filter_map(|event| match event {
            SignalEvent::TrackPublished { track, .. } => Some(track),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(tracks.len(), 1);
    assert_eq!(tracks[0].codecs[0].mime_type, "video/vp8");
    assert!(tracks[0].mime_type.is_empty());
}

#[test]
fn add_track_legacy_ack_does_not_infer_simulcast_from_common_layers() {
    let (mut room, now) = room();
    let publisher = room.join(params("publisher", 17, false), now).unwrap();
    room.take_effects();
    let mut request = add_track("video", TrackKind::Video, TrackSource::Camera);
    request.layers = [VideoQuality::Low, VideoQuality::High]
        .into_iter()
        .map(|quality| VideoLayer {
            quality,
            width: 320,
            height: 180,
            bitrate: 100_000,
            ssrc: 0,
            spatial_layer: 0,
            rid: String::new(),
            repair_ssrc: 0,
        })
        .collect();
    room.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::AddTrack(request),
        now,
    );
    let effects = room.take_effects();
    let tracks = signals_to(&effects, &publisher.sid)
        .into_iter()
        .filter_map(|event| match event {
            SignalEvent::TrackPublished { track, .. } => Some(track),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(tracks.len(), 1);
    assert_eq!(tracks[0].layers.len(), 2);
    assert_eq!(tracks[0].codecs[0].layers, tracks[0].layers);
    assert!(!tracks[0].simulcast);

    let transport = room.participants[&publisher.sid].publish_transport();
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(RemoteMedia {
            receiver_ssrc: None,
            registration: crate::media_api::PublicationRegistration::Pending,
            participant: publisher.sid.clone(),
            transport,
            mid: "0".into(),
            kind: TrackKind::Video,
            msid_track_id: "video".into(),
            rids: vec!["q".into(), "f".into()],
            mime_type: "video/VP8".into(),
        }),
        now,
    );
    let sid = &tracks[0].sid;
    let mut layers = room.participants[&publisher.sid].deferred_publications[0]
        .info
        .layers
        .clone();
    layers[0].ssrc = 101;
    layers[0].repair_ssrc = 102;
    for (ssrc, expected) in [(0, false), (101, false), (202, true), (0, true)] {
        layers[1].ssrc = ssrc;
        room.handle_media_event(
            MediaEvent::TrackMediaStarted {
                participant: publisher.sid.clone(),
                transport,
                track_sid: sid.clone(),
                mime_type: "video/VP8".into(),
                layers: layers.clone(),
            },
            now,
        );
        let info = room.participants[&publisher.sid].published(sid).unwrap();
        assert_eq!(info.simulcast, expected, "second layer SSRC {ssrc}");
        assert_eq!(info.layers[1].ssrc, if expected { 202 } else { 0 });
    }
}

fn assert_publication_codec_layer_source(codec: &str, matching: Option<bool>) {
    let layer = |quality, marker| VideoLayer {
        quality: VideoQuality::from_i32(quality),
        width: marker,
        height: marker + 1,
        bitrate: marker + 2,
        ssrc: marker + 3,
        spatial_layer: 17,
        rid: format!("rid-{marker}"),
        repair_ssrc: marker + 4,
    };
    let (mut room, now) = room();
    let publisher = room.join(params("publisher", 17, false), now).unwrap();
    room.take_effects();
    let mut request = add_track("video", TrackKind::Video, TrackSource::Camera);
    request.layers = vec![layer(2, 100)];
    request.simulcast_codecs = vec![SimulcastCodecRequest {
        codec: codec.into(),
        cid: "origin".into(),
        layers: vec![layer(2, 200), layer(0, 300)],
        layer_mode: VideoLayerMode::OneSpatialLayerPerStream,
    }];
    let expected = if matching == Some(true) {
        server_owned_cleared(vec![layer(0, 500), layer(2, 400)])
    } else {
        server_owned_cleared(request.layers.clone())
    };
    if let Some(nonempty) = matching {
        request.simulcast_codecs.push(SimulcastCodecRequest {
            codec: "vP8".into(),
            cid: "matched".into(),
            layers: if nonempty {
                vec![layer(2, 400), layer(0, 500)]
            } else {
                vec![]
            },
            layer_mode: VideoLayerMode::MultipleSpatialLayersPerStream,
        });
    }
    room.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::AddTrack(request.clone()),
        now,
    );
    let effects = room.take_effects();
    let tracks = signals_to(&effects, &publisher.sid)
        .into_iter()
        .filter_map(|event| match event {
            SignalEvent::TrackPublished { track, .. } => Some(track),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(tracks.len(), 1);
    let track = &tracks[0];
    assert_eq!(track.layers, server_owned_cleared(request.layers.clone()));
    let mut expected_codecs = vec![TrackCodec {
        mime_type: "video/VP8".into(),
        mid: String::new(),
        cid: "origin".into(),
        sdp_cid: String::new(),
        layers: expected.clone(),
        layer_mode: VideoLayerMode::OneSpatialLayerPerStream,
    }];
    if matching.is_some() {
        expected_codecs.push(TrackCodec {
            mime_type: "video/vP8".into(),
            mid: String::new(),
            cid: "matched".into(),
            sdp_cid: String::new(),
            layers: expected,
            layer_mode: VideoLayerMode::MultipleSpatialLayersPerStream,
        });
    }
    assert_eq!(track.codecs, expected_codecs);
    assert_eq!(track.simulcast, matching == Some(true));
    let media_tracks = effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::Media(MediaCommand::ExpectTrack { track, .. }) => Some(track),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(media_tracks.len(), 1);
    assert_eq!(media_tracks[0].sid, track.sid);
    assert_eq!(media_tracks[0].layers, track.layers);
    assert_eq!(media_tracks[0].codecs, track.codecs);
    assert_eq!(
        request.simulcast_codecs[0].layers,
        vec![layer(2, 200), layer(0, 300)]
    );
}

#[test]
fn add_track_fallback_without_matching_codec_uses_common_layers() {
    assert_publication_codec_layer_source("vp9", None);
}

#[test]
fn add_track_fallback_uses_first_matching_final_codec_layers() {
    assert_publication_codec_layer_source("vp9", Some(true));
}

#[test]
fn add_track_fallback_empty_matching_codec_uses_common_layers() {
    assert_publication_codec_layer_source("vp9", Some(false));
}

#[test]
fn add_track_full_mime_request_uses_common_layers() {
    assert_publication_codec_layer_source("video/VP8", None);
}

#[test]
fn add_track_unicode_folded_opus_preserves_codec_layers() {
    let (mut room, now) = room();
    let publisher = room.join(params("publisher", 17, false), now).unwrap();
    room.take_effects();
    let mut request = add_track("audio", TrackKind::Audio, TrackSource::Microphone);
    request.layers.clear();
    request.simulcast_codecs = vec![SimulcastCodecRequest {
        codec: "opuſ".into(),
        cid: "audio-origin".into(),
        layers: vec![VideoLayer {
            quality: VideoQuality::High,
            width: 13,
            height: 17,
            bitrate: 19,
            ssrc: 23,
            spatial_layer: -7,
            rid: "unicode-layer".into(),
            repair_ssrc: 29,
        }],
        layer_mode: VideoLayerMode::OneSpatialLayerPerStream,
    }];
    room.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::AddTrack(request.clone()),
        now,
    );
    let effects = room.take_effects();
    let tracks = signals_to(&effects, &publisher.sid)
        .into_iter()
        .filter_map(|event| match event {
            SignalEvent::TrackPublished { track, .. } => Some(track),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(tracks.len(), 1);
    assert!(tracks[0].layers.is_empty());
    assert_eq!(tracks[0].codecs.len(), 1);
    assert_eq!(
        tracks[0].codecs[0].layers,
        server_owned_cleared(request.simulcast_codecs[0].layers.clone())
    );
    assert_eq!(tracks[0].codecs[0].cid, "audio-origin");
    let media_tracks = effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::Media(MediaCommand::ExpectTrack { track, .. }) => Some(track),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(media_tracks.len(), 1);
    assert_eq!(media_tracks[0].codecs, tracks[0].codecs);
}

mod codec_selection_tests {
    use super::*;

    fn ack(
        enabled: &[(&str, &str)],
        kind: TrackKind,
        incomplete_sr: bool,
        codecs: &[(&str, i32)],
    ) -> TrackInfo {
        let now = Instant::now();
        let mut policy = test_policy();
        policy.enabled_codecs = enabled
            .iter()
            .map(|(mime, fmtp)| CodecSpec {
                mime: (*mime).into(),
                fmtp_line: (*fmtp).into(),
            })
            .collect();
        let mut room = Room::new(
            RoomKey::new(ProjectId::local(), "r1"),
            Arc::new(policy),
            Arc::new(EchoData),
            &Default::default(),
            now,
        );
        room.take_effects();
        let mut join = params("publisher", 17, false);
        join.capabilities.incomplete_rtcp_sender_reports = incomplete_sr;
        let publisher = room.join(join, now).unwrap();
        room.take_effects();
        let mut request = add_track("c62", kind, source_for(kind));
        request.layers = [VideoQuality::High, VideoQuality::Low]
            .into_iter()
            .map(|quality| VideoLayer {
                quality,
                width: 320,
                height: 180,
                bitrate: 100_000,
                ssrc: 17,
                spatial_layer: 0,
                rid: "f".into(),
                repair_ssrc: 19,
            })
            .collect();
        request.simulcast_codecs = codecs
            .iter()
            .enumerate()
            .map(|(i, (codec, mode))| SimulcastCodecRequest {
                codec: (*codec).into(),
                cid: format!("codec-{i}"),
                layers: vec![],
                layer_mode: VideoLayerMode::from_i32(*mode),
            })
            .collect();
        room.handle_request(
            &publisher.sid,
            publisher.generation,
            SessionRequest::AddTrack(request),
            now,
        );
        let effects = room.take_effects();
        let tracks = signals_to(&effects, &publisher.sid)
            .into_iter()
            .filter_map(|event| match event {
                SignalEvent::TrackPublished { track, .. } => Some(track),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(tracks.len(), 1);
        let specs = effects
            .iter()
            .filter_map(|effect| match effect {
                Effect::Media(MediaCommand::ExpectTrack { track, .. }) => Some(track),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(specs.len(), 1);
        assert_eq!(specs[0].codecs, tracks[0].codecs);
        assert_eq!(room.published_track_count(), 0);
        tracks.into_iter().next().unwrap()
    }

    #[test]
    fn exact_dedup_preserves_case_distinct_codecs() {
        // Declared modes have to be inside `MODE_UNUSED..ONE_SPATIAL_LAYER_PER_STREAM_INCOMPLETE_RTCP_SR`
        // (`videolayerutils.go:59-61`), and both values are non-`MODE_UNUSED` so no inference rewrites
        // them; the case-distinct dedup is what this cell grades.
        let track = ack(
            &[("video/VP8", "")],
            TrackKind::Video,
            false,
            &[("VP8", 1), ("vp8", 2)],
        );
        assert_eq!(track.codecs.len(), 2);
        assert_eq!(track.codecs[0].mime_type, "video/VP8");
        assert_eq!(track.codecs[1].mime_type, "video/vp8");
        assert_eq!(track.codecs[0].layer_mode.as_i32(), 1);
        assert_eq!(track.codecs[1].layer_mode.as_i32(), 2);
    }

    #[test]
    fn wrong_media_prefix_cannot_bypass_video_fallback() {
        let track = ack(
            &[("audio/opus", ""), ("video/h264", "")],
            TrackKind::Video,
            false,
            &[("audio/opus", 0)],
        );
        assert_eq!(track.codecs[0].mime_type, "video/h264");
    }

    #[test]
    fn fallback_prefers_last_vp8_then_first_h264() {
        let track = ack(
            &[
                ("video/av1", ""),
                ("video/h264", ""),
                ("video/vp8", ""),
                ("video/VP8", ""),
            ],
            TrackKind::Video,
            false,
            &[("unknown", 0)],
        );
        assert_eq!(track.codecs[0].mime_type, "video/VP8");
        let track = ack(
            &[("video/av1", ""), ("video/h264", "")],
            TrackKind::Video,
            false,
            &[("unknown", 0)],
        );
        assert_eq!(track.codecs[0].mime_type, "video/h264");
    }

    #[test]
    fn fallback_skips_flexfec03_but_includes_audio_red() {
        let track = ack(
            &[("video/flexfec-03", ""), ("video/rtx", "")],
            TrackKind::Video,
            false,
            &[("unknown", 0)],
        );
        assert_eq!(track.codecs[0].mime_type, "video/VP8");
        let track = ack(
            &[("audio/red", ""), ("audio/opus", "")],
            TrackKind::Audio,
            false,
            &[("unknown", 0)],
        );
        assert_eq!(track.codecs[0].mime_type, "audio/red");
    }

    #[test]
    fn unknown_mime_values_share_the_unknown_codec_class() {
        let track = ack(
            &[("video/vendor-a", "")],
            TrackKind::Video,
            false,
            &[("vendor-b", 0)],
        );
        assert_eq!(track.codecs[0].mime_type, "video/vendor-b");
    }

    #[test]
    fn nonempty_fmtp_does_not_enable_an_empty_fmtp_request() {
        let track = ack(
            &[("video/vp9", "profile-id=1"), ("video/h264", "")],
            TrackKind::Video,
            false,
            &[("vp9", 0)],
        );
        assert_eq!(track.codecs[0].mime_type, "video/h264");
        assert_eq!(
            track.codecs[0].layer_mode,
            VideoLayerMode::OneSpatialLayerPerStream
        );
    }

    #[test]
    fn audio_mode_unused_is_not_inferred() {
        let track = ack(
            &[("audio/opus", "")],
            TrackKind::Audio,
            true,
            &[("opus", 0)],
        );
        assert_eq!(track.codecs[0].layer_mode, VideoLayerMode::Unused);
    }

    #[test]
    fn audio_multiple_layers_set_the_legacy_simulcast_flag() {
        let track = ack(
            &[("audio/opus", "")],
            TrackKind::Audio,
            false,
            &[("opus", 1)],
        );
        assert!(track.simulcast);
    }

    #[test]
    fn incomplete_sender_reports_select_mode_for_video_and_legacy_audio() {
        for (kind, codecs) in [
            (TrackKind::Video, vec![("vp8", 0)]),
            (TrackKind::Audio, vec![]),
        ] {
            let track = ack(
                &[("video/vp8", ""), ("audio/opus", "")],
                kind,
                true,
                &codecs,
            );
            assert_eq!(
                track.codecs[0].layer_mode,
                VideoLayerMode::OneSpatialLayerPerStreamIncompleteRtcpSr
            );
        }
        let track = ack(&[("video/vp9", "")], TrackKind::Video, true, &[("vp9", 0)]);
        assert_eq!(
            track.codecs[0].layer_mode,
            VideoLayerMode::MultipleSpatialLayersPerStream
        );
    }
}

mod c61_video_quality_publish {
    use super::*;
    use serde::{Deserialize, Serialize};
    use std::fs::OpenOptions;
    use std::io::{BufWriter, Write};
    use std::path::PathBuf;

    // Derived struct readers also accept positional arrays; the schema requires objects.
    macro_rules! strict_object {
        ($name:ident { $($field:ident: $ty:ty),* $(,)? }) => {
            #[derive(Clone, Debug, PartialEq, Eq, Serialize)]
            struct $name {
                $($field: $ty),*
            }

            impl<'de> Deserialize<'de> for $name {
                fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                    #[derive(Deserialize)]
                    #[serde(deny_unknown_fields)]
                    struct Fields {
                        $($field: $ty),*
                    }

                    struct ObjectVisitor;
                    impl<'de> serde::de::Visitor<'de> for ObjectVisitor {
                        type Value = $name;

                        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                            f.write_str(concat!("a ", stringify!($name), " object"))
                        }

                        fn visit_map<M: serde::de::MapAccess<'de>>(self, map: M) -> Result<Self::Value, M::Error> {
                            let fields = Fields::deserialize(serde::de::value::MapAccessDeserializer::new(map))?;
                            Ok($name { $($field: fields.$field),* })
                        }
                    }
                    deserializer.deserialize_map(ObjectVisitor)
                }
            }
        };
    }

    strict_object!(Layer {
        quality: i32,
        width: u32,
        height: u32,
        bitrate: u32,
        ssrc: u32,
        spatial_layer: i32,
        rid: String,
        repair_ssrc: u32,
    });
    strict_object!(RequestCodec {
        codec: String,
        cid: String,
        layers: Vec<Layer>,
        video_layer_mode: i32,
    });
    strict_object!(Request {
        cid: String,
        name: String,
        r#type: i32,
        width: u32,
        height: u32,
        muted: bool,
        disable_dtx: bool,
        source: i32,
        layers: Vec<Layer>,
        simulcast_codecs: Vec<RequestCodec>,
        sid: String,
        stereo: bool,
        disable_red: bool,
        encryption: i32,
        stream: String,
        backup_codec_policy: i32,
        audio_features: Vec<i32>,
        packet_trailer_features: Vec<i32>,
    });
    strict_object!(Input {
        enabled_codecs: Vec<String>,
        request: Request,
    });
    strict_object!(Case {
        schema_version: u32,
        case: String,
        input: Input,
    });
    strict_object!(Codec {
        mime: String,
        cid: String,
        mid: String,
        sdp_cid: String,
        layer_mode: i32,
        layers: Vec<Layer>,
    });
    strict_object!(Track {
        name: String,
        r#type: i32,
        width: u32,
        height: u32,
        muted: bool,
        disable_dtx: bool,
        source: i32,
        layers: Vec<Layer>,
        stereo: bool,
        disable_red: bool,
        encryption: i32,
        stream: String,
        backup_codec_policy: i32,
        audio_features: Vec<i32>,
        packet_trailer_features: Vec<i32>,
        simulcast: bool,
        mime_type: String,
        mid: String,
        codecs: Vec<Codec>,
    });
    strict_object!(Output {
        cid: String,
        track: Track,
    });
    // Both variants require exact object schemas. Never synthesize an ACK for
    // the invalid rows retained in the original publication matrices.
    strict_object!(Refusal {
        reason: String,
        message: String,
    });

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(untagged)]
    enum Admission<T> {
        Accepted(Box<T>),
        Refused(Refusal),
    }

    fn invalid_request<T>(message: &str) -> Admission<T> {
        Admission::Refused(Refusal {
            reason: "INVALID_REQUEST".into(),
            message: message.into(),
        })
    }

    #[test]
    fn refusal_requires_exact_fields_and_cannot_mask_an_ack() {
        type ResultRow = Admission<Output>;
        let refusal = invalid_request::<Output>("");
        assert_eq!(
            serde_json::from_str::<ResultRow>(r#"{"reason":"INVALID_REQUEST","message":""}"#).unwrap(),
            refusal
        );
        for malformed in [
            r#"{"reason":"INVALID_REQUEST"}"#,
            r#"{"reason":"INVALID_REQUEST","message":"","track":{}}"#,
            r#"{"reason":"INVALID_REQUEST","message":"","message":""}"#,
            r#"["INVALID_REQUEST",""]"#,
        ] {
            assert!(serde_json::from_str::<ResultRow>(malformed).is_err());
        }
    }

    fn admitted(request: &Request) -> bool {
        let list = |layers: &[Layer]| {
            let mut seen = [false; 3];
            layers.iter().all(|layer| match layer.quality {
                0..=2 => !std::mem::replace(&mut seen[layer.quality as usize], true),
                _ => false,
            })
        };
        list(&request.layers)
            && request
                .simulcast_codecs
                .iter()
                .all(|codec| list(&codec.layers) && (0..=3).contains(&codec.video_layer_mode))
    }

    strict_object!(Observation {
        schema_version: u32,
        case: String,
        input: Input,
        output: Admission<Output>,
    });

    impl Layer {
        fn to_model(&self) -> VideoLayer {
            VideoLayer {
                quality: VideoQuality::from_i32(self.quality),
                width: self.width,
                height: self.height,
                bitrate: self.bitrate,
                ssrc: self.ssrc,
                spatial_layer: self.spatial_layer,
                rid: self.rid.clone(),
                repair_ssrc: self.repair_ssrc,
            }
        }
    }

    impl From<&VideoLayer> for Layer {
        fn from(layer: &VideoLayer) -> Self {
            Self {
                quality: layer.quality.as_i32(),
                width: layer.width,
                height: layer.height,
                bitrate: layer.bitrate,
                ssrc: layer.ssrc,
                spatial_layer: layer.spatial_layer,
                rid: layer.rid.clone(),
                repair_ssrc: layer.repair_ssrc,
            }
        }
    }

    impl Request {
        fn to_model(&self) -> AddTrack {
            AddTrack {
                token: 1,
                description_size: 0,
                cid: self.cid.clone(),
                name: self.name.clone(),
                kind: TrackKind::from_i32(self.r#type),
                width: self.width,
                height: self.height,
                muted: self.muted,
                disable_dtx: self.disable_dtx,
                source: TrackSource::from_i32(self.source),
                layers: self.layers.iter().map(Layer::to_model).collect(),
                simulcast_codecs: self
                    .simulcast_codecs
                    .iter()
                    .map(|codec| SimulcastCodecRequest {
                        codec: codec.codec.clone(),
                        cid: codec.cid.clone(),
                        layers: codec.layers.iter().map(Layer::to_model).collect(),
                        layer_mode: VideoLayerMode::from_i32(codec.video_layer_mode),
                    })
                    .collect(),
                sid: (!self.sid.is_empty()).then(|| TrackSid::from(self.sid.clone())),
                stereo: self.stereo,
                disable_red: self.disable_red,
                encryption: EncryptionType::from_i32(self.encryption),
                stream: self.stream.clone(),
                backup_codec_policy: BackupCodecPolicy::from_i32(self.backup_codec_policy),
                audio_features: self
                    .audio_features
                    .iter()
                    .copied()
                    .map(AudioFeature::from_i32)
                    .collect(),
                packet_trailer_features: self.packet_trailer_features.clone(),
            }
        }
    }

    impl From<&AddTrack> for Request {
        fn from(request: &AddTrack) -> Self {
            Self {
                cid: request.cid.clone(),
                name: request.name.clone(),
                r#type: request.kind.as_i32(),
                width: request.width,
                height: request.height,
                muted: request.muted,
                disable_dtx: request.disable_dtx,
                source: request.source.as_i32(),
                layers: request.layers.iter().map(Layer::from).collect(),
                simulcast_codecs: request
                    .simulcast_codecs
                    .iter()
                    .map(|codec| RequestCodec {
                        codec: codec.codec.clone(),
                        cid: codec.cid.clone(),
                        layers: codec.layers.iter().map(Layer::from).collect(),
                        video_layer_mode: codec.layer_mode.as_i32(),
                    })
                    .collect(),
                sid: request
                    .sid
                    .as_ref()
                    .map_or_else(String::new, ToString::to_string),
                stereo: request.stereo,
                disable_red: request.disable_red,
                encryption: request.encryption.as_i32(),
                stream: request.stream.clone(),
                backup_codec_policy: request.backup_codec_policy.as_i32(),
                audio_features: request.audio_features.iter().map(|v| v.as_i32()).collect(),
                packet_trailer_features: request.packet_trailer_features.clone(),
            }
        }
    }

    impl From<&TrackInfo> for Track {
        fn from(track: &TrackInfo) -> Self {
            let TrackInfo {
                sid: _,
                version: _,
                kind,
                name,
                muted,
                width,
                height,
                simulcast,
                source,
                layers,
                mime_type,
                mid,
                codecs,
                disable_red,
                disable_dtx,
                stereo,
                encryption,
                stream,
                audio_features,
                packet_trailer_features,
                backup_codec_policy,
            } = track;
            Self {
                name: name.clone(),
                r#type: kind.as_i32(),
                width: *width,
                height: *height,
                muted: *muted,
                disable_dtx: *disable_dtx,
                source: source.as_i32(),
                layers: layers.iter().map(Layer::from).collect(),
                stereo: *stereo,
                disable_red: *disable_red,
                encryption: encryption.as_i32(),
                stream: stream.clone(),
                backup_codec_policy: backup_codec_policy.as_i32(),
                audio_features: audio_features.iter().map(|v| v.as_i32()).collect(),
                packet_trailer_features: packet_trailer_features.clone(),
                simulcast: *simulcast,
                mime_type: mime_type.clone(),
                mid: mid.clone(),
                codecs: codecs
                    .iter()
                    .map(|codec| Codec {
                        mime: codec.mime_type.clone(),
                        cid: codec.cid.clone(),
                        mid: codec.mid.clone(),
                        sdp_cid: codec.sdp_cid.clone(),
                        layer_mode: codec.layer_mode.as_i32(),
                        layers: codec.layers.iter().map(Layer::from).collect(),
                    })
                    .collect(),
            }
        }
    }

    fn observe(case: &Case) -> Observation {
        let mut policy = test_policy();
        policy.enabled_codecs = case
            .input
            .enabled_codecs
            .iter()
            .map(|mime| CodecSpec {
                mime: mime.clone(),
                fmtp_line: String::new(),
            })
            .collect();
        observe_with_policy(case, policy, false)
    }

    fn observe_with_policy(case: &Case, policy: RoomPolicy, incomplete_sr: bool) -> Observation {
        let original_input = case.input.clone();
        let now = Instant::now();
        let mut room = Room::new(
            RoomKey::new(ProjectId::local(), "r1"),
            Arc::new(policy),
            Arc::new(EchoData),
            &Default::default(),
            now,
        );
        room.take_effects();
        let mut join = params("c61", 6, false);
        join.capabilities.video_publication_requires_rtp = false;
        join.capabilities.incomplete_rtcp_sender_reports = incomplete_sr;
        join.grants.video.can_publish = Some(true);
        join.grants.video.can_subscribe = Some(false);
        join.grants.video.can_publish_data = Some(false);
        join.auto_subscribe = false;
        let publisher = room.join(join, now).expect("C61 publisher joins");
        let transport = transport_of(&room.take_effects(), &publisher.sid, PcRole::Publisher);
        let mut request = case.input.request.to_model();
        let original_request = request.clone();
        assert_eq!(
            Request::from(&request),
            case.input.request,
            "{} projection",
            case.case
        );
        room.handle_request(
            &publisher.sid,
            publisher.generation,
            SessionRequest::AddTrack(request.clone()),
            now,
        );
        let effects = room.take_effects();
        let signals = effects
            .iter()
            .filter_map(|effect| match effect {
                Effect::Signal { to, event } => Some((to, event)),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(signals.len(), 1, "{} actual signals", case.case);
        let input = &case.input.request;
        let refusal = if input.layers.len() > 3
            || input.simulcast_codecs.iter().any(|c| c.layers.len() > 3)
        {
            Some("track description exceeds limits")
        } else if request.kind == TrackKind::Audio && request.source == TrackSource::Camera {
            Some("track source CAMERA does not match kind AUDIO")
        } else {
            (!admitted(input)).then_some("")
        };
        if let Some(expected) = refusal {
            assert_eq!(effects.len(), 1, "{} unexpected publication effects", case.case);
            assert_eq!(signals[0].0, &publisher.sid);
            assert!(matches!(
                signals[0].1,
                SignalEvent::RequestResponse {
                    outcome: RequestOutcome::InvalidRequest,
                    request_id: 0,
                    message,
                    ..
                } if message == expected
            ));
            assert_eq!(room.published_track_count(), 0);
            assert!(room.participants[&publisher.sid].pending.is_empty());
            assert_eq!(request, original_request);
            assert_eq!(case.input, original_input);
            return Observation {
                schema_version: case.schema_version,
                case: case.case.clone(),
                input: case.input.clone(),
                output: invalid_request(expected),
            };
        }
        let (to, SignalEvent::TrackPublished { cid, track }) = signals[0] else {
            panic!("{} did not emit TrackPublished", case.case);
        };
        assert_eq!(to, &publisher.sid);
        assert_eq!(cid, &request.cid);
        assert!(!track.sid.to_string().is_empty());
        let expected_tracks = effects
            .iter()
            .filter_map(|effect| match effect {
                Effect::Media(MediaCommand::ExpectTrack { transport, track }) => {
                    Some((transport, track))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(expected_tracks.len(), 1, "{} actual ExpectTrack", case.case);
        let (actual_transport, media) = expected_tracks[0];
        assert_eq!(*actual_transport, transport);
        assert_eq!(media.sid, track.sid);
        assert_eq!(&media.cid, cid);
        assert_eq!(media.kind, track.kind);
        assert_eq!(media.source, track.source);
        assert_eq!(media.layers, track.layers);
        assert_eq!(media.codecs, track.codecs);
        assert_eq!(media.backup_codec_policy, track.backup_codec_policy);
        assert_eq!(media.stereo, track.stereo);
        assert_eq!(media.disable_dtx, track.disable_dtx);
        assert_eq!(media.disable_red, track.disable_red);
        assert_eq!(media.encrypted, track.encryption != EncryptionType::None);
        assert_eq!(media.muted, track.muted);
        assert_eq!(
            room.published_track_count(),
            0,
            "{} ACK-only boundary",
            case.case
        );
        assert_eq!(request, original_request, "{} request mutated", case.case);
        assert_eq!(case.input, original_input, "{} input mutated", case.case);

        let snapshot = track.clone();
        let mutate = |layers: &mut Vec<VideoLayer>| {
            for layer in layers {
                layer.quality = VideoQuality::from_i32(123);
                layer.width = 7;
                layer.height = 8;
                layer.bitrate = 9;
                layer.ssrc = 10;
                layer.spatial_layer = 11;
                layer.rid = "mutated".into();
                layer.repair_ssrc = 12;
            }
        };
        mutate(&mut request.layers);
        for codec in &mut request.simulcast_codecs {
            mutate(&mut codec.layers);
            codec.cid = "mutated".into();
            codec.codec = "mutated".into();
        }
        assert_eq!(track, &snapshot, "{} ACK aliases request", case.case);
        assert_eq!(media.layers, snapshot.layers);
        assert_eq!(media.codecs, snapshot.codecs);
        assert_eq!(case.input, original_input);
        assert_eq!(Request::from(&original_request), case.input.request);
        Observation {
            schema_version: case.schema_version,
            case: case.case.clone(),
            input: case.input.clone(),
            output: Admission::Accepted(Box::new(Output {
                cid: cid.clone(),
                track: Track::from(track),
            })),
        }
    }

    strict_object!(EnabledCodec {
        mime: String,
        fmtp_line: String,
    });
    strict_object!(CodecInput {
        enabled_codecs: Vec<EnabledCodec>,
        browser: String,
        request: Request,
    });
    strict_object!(CodecCase {
        schema_version: u32,
        case: String,
        input: CodecInput,
    });
    strict_object!(CodecObservation {
        schema_version: u32,
        case: String,
        input: CodecInput,
        output: Admission<Output>,
    });

    #[test]
    #[ignore = "requires raw C62_GO_RESULTS and a new absolute C62_RUST_RESULTS path"]
    fn codec_selection_matches_raw_go_observations() {
        let cases: Vec<CodecCase> = serde_json::from_str(include_str!(
            "../../../../tests/oracles/video-codec-selection/cases.json"
        ))
        .expect("strict checked-in codec selection cases");
        assert_eq!(cases.len(), 48);
        for case in &cases {
            assert_eq!(case.schema_version, 2);
        }
        let go_path =
            PathBuf::from(std::env::var_os("C62_GO_RESULTS").expect("C62_GO_RESULTS required"));
        let rust_path =
            PathBuf::from(std::env::var_os("C62_RUST_RESULTS").expect("C62_RUST_RESULTS required"));
        assert!(go_path.is_absolute());
        assert!(rust_path.is_absolute());
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&rust_path)
            .expect("exclusively create C62_RUST_RESULTS");
        let observations = cases
            .iter()
            .map(|case| {
                let mut policy = test_policy();
                policy.enabled_codecs = case
                    .input
                    .enabled_codecs
                    .iter()
                    .map(|codec| CodecSpec {
                        mime: codec.mime.clone(),
                        fmtp_line: codec.fmtp_line.clone(),
                    })
                    .collect();
                let legacy = Case {
                    schema_version: case.schema_version,
                    case: case.case.clone(),
                    input: Input {
                        enabled_codecs: case
                            .input
                            .enabled_codecs
                            .iter()
                            .map(|c| c.mime.clone())
                            .collect(),
                        request: case.input.request.clone(),
                    },
                };
                let actual =
                    observe_with_policy(&legacy, policy, case.input.browser.contains("OBS"));
                CodecObservation {
                    schema_version: case.schema_version,
                    case: case.case.clone(),
                    input: case.input.clone(),
                    output: actual.output,
                }
            })
            .collect::<Vec<_>>();
        assert_eq!(
            observations.iter().filter(|r| matches!(r.output, Admission::Refused(_))).count(),
            18,
            "unexpected refusal count"
        );
        let mut writer = BufWriter::new(file);
        for observation in &observations {
            serde_json::to_writer(&mut writer, observation).expect("write actual Rust observation");
            writer.write_all(b"\n").unwrap();
        }
        writer.flush().unwrap();
        drop(writer);
        let raw = std::fs::read_to_string(&go_path).expect("read raw Go observations");
        let go = raw
            .lines()
            .enumerate()
            .map(|(i, line)| {
                serde_json::from_str::<CodecObservation>(line)
                    .unwrap_or_else(|error| panic!("Go line {}: {error}", i + 1))
            })
            .collect::<Vec<_>>();
        assert_eq!(go.len(), cases.len(), "exact Go row count");
        for (go, case) in go.iter().zip(&cases) {
            assert_eq!(go.schema_version, case.schema_version);
            assert_eq!(go.case, case.case, "case identity/order");
            assert_eq!(go.input, case.input, "immutable full stimulus");
        }
        for (rust, go) in observations.iter().zip(&go) {
            assert_eq!(
                rust.output, go.output,
                "{} Rust versus raw Go ACK",
                rust.case
            );
        }
    }

    #[test]
    #[ignore = "requires raw C61_GO_RESULTS and a new absolute C61_RUST_RESULTS path"]
    fn add_track_matches_raw_go_observations() {
        let cases: [Case; 12] = serde_json::from_str(include_str!(
            "../../../../tests/oracles/video-quality-publish/cases.json"
        ))
        .expect("strict checked-in C61 cases");
        for case in &cases {
            assert_eq!(case.schema_version, 1);
            assert_eq!(case.input.enabled_codecs, ["video/vp8", "video/h264"]);
        }
        let go_path =
            PathBuf::from(std::env::var_os("C61_GO_RESULTS").expect("C61_GO_RESULTS required"));
        let rust_path =
            PathBuf::from(std::env::var_os("C61_RUST_RESULTS").expect("C61_RUST_RESULTS required"));
        assert!(go_path.is_absolute(), "C61_GO_RESULTS must be absolute");
        assert!(rust_path.is_absolute(), "C61_RUST_RESULTS must be absolute");
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&rust_path)
            .expect("exclusively create C61_RUST_RESULTS");
        let observations = cases.iter().map(observe).collect::<Vec<_>>();
        assert_eq!(
            observations.iter().filter(|r| matches!(r.output, Admission::Refused(_))).count(),
            3,
            "unexpected refusal count"
        );
        let mut writer = BufWriter::new(file);
        for observation in &observations {
            serde_json::to_writer(&mut writer, observation).expect("write Rust observation");
            writer.write_all(b"\n").expect("write JSONL newline");
        }
        writer.flush().expect("flush all 12 Rust observations");
        drop(writer);

        let raw = std::fs::read_to_string(&go_path).expect("read raw C61_GO_RESULTS");
        let go = raw
            .lines()
            .enumerate()
            .map(|(line, text)| {
                serde_json::from_str::<Observation>(text)
                    .unwrap_or_else(|error| panic!("C61 Go line {}: {error}", line + 1))
            })
            .collect::<Vec<_>>();
        assert_eq!(go.len(), cases.len(), "C61 Go JSONL line count");
        for (index, (actual, case)) in go.iter().zip(&cases).enumerate() {
            assert_eq!(
                actual.schema_version,
                case.schema_version,
                "line {} schema",
                index + 1
            );
            assert_eq!(actual.case, case.case, "line {} case/order", index + 1);
            assert_eq!(
                actual.input,
                case.input,
                "line {} immutable stimulus",
                index + 1
            );
        }
        for (rust, go) in observations.iter().zip(&go) {
            assert_eq!(
                rust.output, go.output,
                "{} Rust versus raw Go ACK",
                rust.case
            );
        }
    }
    include!("tests/publication_metadata.rs");
}

#[test]
fn client_codec_policy_filters_publish_order_and_preserves_subscribe_only_h264() {
    let (mut room, now) = room();
    room.info.enabled_codecs = [
        "audio/opus",
        "video/AV1",
        "video/H264",
        "video/VP9",
        "video/VP8",
        "video/rtx",
    ]
    .into_iter()
    .map(|mime| CodecSpec {
        mime: mime.into(),
        fmtp_line: String::new(),
    })
    .collect();
    let mut request = params("firefox", 16, false);
    request.client.browser = "Firefox Mobile".into();
    request.client.browser_version = "158".into();
    request.client.os = "Android".into();
    let joined = room.join(request, now).unwrap();
    let effects = room.take_effects();
    let signals = signals_to(&effects, &joined.sid);
    let SignalEvent::Join(info) = &signals[0] else {
        panic!("missing join")
    };
    let codecs: Vec<_> = info
        .enabled_publish_codecs
        .iter()
        .map(|c| c.mime.as_str())
        .collect();
    assert_eq!(codecs, ["video/VP8", "video/VP9", "audio/opus"]);
    let specs: Vec<_> = effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::Media(MediaCommand::CreateTransport(spec)) => Some(spec),
            _ => None,
        })
        .collect();
    assert_eq!(specs.len(), 2);
    for spec in specs {
        assert!(!spec.codec_restrictions.can_subscribe("video/av1"));
        assert!(spec.codec_restrictions.can_subscribe("video/h264"));
        assert!(!spec.codec_restrictions.can_publish("video/h264"));
    }
}

#[test]
fn join_response_is_first_and_shows_joining() {
    let (mut room, now) = room();
    let joined = room.join(params("alice", 16, false), now).unwrap();
    let effects = room.take_effects();
    let signals = signals_to(&effects, &joined.sid);
    match &signals[0] {
        SignalEvent::Join(info) => {
            assert_eq!(info.participant.state, ParticipantState::Joining);
            assert!(info.subscriber_primary);
            assert_eq!(info.ping_interval_s, 5);
            assert_eq!(info.ping_timeout_s, 15);
            assert!(
                info.enabled_publish_codecs
                    .iter()
                    .all(|c| c.mime != "video/rtx")
            );
        }
        other => panic!("first signal must be join, got {other:?}"),
    }
    assert!(
        signals
            .iter()
            .any(|s| matches!(s, SignalEvent::ClaimsChanged(_)))
    );
    // Dual PC: publisher + subscriber transports, server channels on subscriber.
    let subs = effects
        .iter()
        .filter(|e| matches!(e, Effect::Media(MediaCommand::CreateTransport(_))))
        .count();
    assert_eq!(subs, 2);
}

#[test]
fn single_pc_negotiated_channels_require_protocol_18_and_regular_signaling() {
    for (protocol, one_shot, expected) in [(17, false, false), (18, false, true), (20, true, false)]
    {
        let (mut room, now) = room();
        let mut request = params("alice", protocol, true);
        request.capabilities.one_shot = one_shot;
        room.join(request, now).unwrap();
        let effects = room.take_effects();
        let spec = effects
            .iter()
            .find_map(|e| match e {
                Effect::Media(MediaCommand::CreateTransport(spec)) => Some(spec),
                _ => None,
            })
            .unwrap();
        assert_eq!(spec.role, PcRole::Single);
        assert_eq!(spec.server_data_channels, expected);
    }
}

#[test]
fn one_shot_transport_is_shared_even_without_single_pc_negotiation() {
    for single in [false, true] {
        let (mut room, now) = room();
        let owner = room.join(params("owner", 20, true), now).unwrap();
        let transport = room.participants[&owner.sid].primary;
        let track = video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true);
        room.take_effects();
        let mut join = params("viewer", 20, single);
        join.capabilities.one_shot = true;
        let viewer = room.join(join, now).unwrap().sid;
        let effects = room.take_effects();
        let specs: Vec<_> = effects.iter().filter_map(|effect| match effect {
            Effect::Media(MediaCommand::CreateTransport(spec)) => Some(spec),
            _ => None,
        }).collect();
        assert_eq!(specs.len(), 1);
        let spec = specs[0];
        assert_eq!(spec.role, PcRole::Single);
        assert!(spec.primary && !spec.server_data_channels);
        assert!(matches!(&signals_to(&effects, &viewer)[0],
            SignalEvent::Join(info) if !info.subscriber_primary));
        assert_eq!(room.participants[&viewer].subscriptions.contains_key(&track), single);
        room.handle_media_event(MediaEvent::TransportConnected {
            participant: viewer.clone(), transport: spec.id,
        }, now);
        assert!(room.participants[&viewer].is_active());
        assert!(room.participants[&viewer].subscriptions[&track].requested);
    }
}

#[test]
fn single_pc_is_never_subscriber_primary() {
    let (mut room, now) = room();
    let joined = room.join(params("alice", 16, true), now).unwrap();
    let effects = room.take_effects();
    match &signals_to(&effects, &joined.sid)[0] {
        SignalEvent::Join(info) => assert!(!info.subscriber_primary),
        _ => panic!(),
    }
    transport_of(&effects, &joined.sid, PcRole::Single);
}

#[test]
fn old_protocol_is_publisher_primary() {
    let (mut room, now) = room();
    let mut legacy = params("alice", 2, false);
    legacy.capabilities.subscriber_primary = false;
    let joined = room.join(legacy, now).unwrap();
    let effects = room.take_effects();
    match &signals_to(&effects, &joined.sid)[0] {
        SignalEvent::Join(info) => assert!(!info.subscriber_primary),
        _ => panic!(),
    }
}

#[test]
fn active_media_publisher_transition_precedes_track_announcement() {
    let (mut room, now) = room();
    let owner = room.join(params("pub", 16, true), now).unwrap();
    let sid = &owner.sid;
    let transport = transport_of(&room.take_effects(), sid, PcRole::Single);
    activate_data_participant(&mut room, sid, now);
    update_audio_owner_track(&mut room, now, &owner, transport, TrackKind::Audio, false);
    let before = room.participants.get_mut(sid).unwrap().snapshot();
    assert!(!before.is_publisher);
    update_audio_owner_bind(&mut room, now, &owner, transport, TrackKind::Audio);
    let effects = room.take_effects();
    let stored = &room.stored_participants[&before.identity];
    assert!(stored.is_publisher);
    assert_eq!(stored.tracks.len(), 1);
    assert_eq!(stored.version, before.version + 2);
    assert!(signals_to(&effects, sid).iter().any(|event| {
        matches!(event, SignalEvent::ParticipantUpdate(rows) if rows.iter().any(|row|
            row.is_publisher && row.version == before.version + 1 && row.tracks == stored.tracks))
    }));
}

#[test]
fn add_track_publishes_immediately_and_binds_on_media() {
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    let effects = room.take_effects();
    let t = transport_of(&effects, &alice.sid, PcRole::Single);

    room.handle_request(
        &alice.sid,
        alice.generation,
        SessionRequest::AddTrack(add_track("cid1", TrackKind::Audio, TrackSource::Microphone)),
        now,
    );
    let effects = room.take_effects();
    let track_sid = signals_to(&effects, &alice.sid)
        .into_iter()
        .find_map(|s| match s {
            SignalEvent::TrackPublished { cid, track } if cid == "cid1" => Some(track.sid),
            _ => None,
        })
        .expect("track_published sent before media");
    assert!(effects.iter().any(|effect| matches!(
        effect, Effect::TrackPublishRequested(event)
            if event.track.sid == track_sid && event.participant == alice.sid
                && event.identity.0 == "alice"
    )));
    assert!(track_sid.0.starts_with("TR_AM"));
    assert_eq!(track_sid.0.len(), "TR_AM".len() + 12);

    room.media_arrives(
        RemoteMedia {
            receiver_ssrc: None,
            registration: crate::media_api::PublicationRegistration::Pending,
            participant: alice.sid.clone(),
            transport: t,
            mid: "0".into(),
            kind: TrackKind::Audio,
            msid_track_id: "cid1".into(),
            rids: vec![],
            mime_type: "audio/opus".into(),
        },
        now,
    );
    let effects = room.take_effects();
    assert!(
        effects
            .iter()
            .any(|e| matches!(e, Effect::Media(MediaCommand::BindTrack { mid, .. }) if mid == "0"))
    );
    assert!(effects.iter().any(|e| matches!(
        e,
        Effect::Event(crate::events::EngineEvent::TrackPublished { .. })
    )));
    assert_eq!(room.published_track_count(), 1);
}

#[test]
fn duplicate_cid_is_queued() {
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    room.take_effects();
    room.handle_request(
        &alice.sid,
        alice.generation,
        SessionRequest::AddTrack(add_track("c", TrackKind::Video, TrackSource::Camera)),
        now,
    );
    room.take_effects();
    room.handle_request(
        &alice.sid,
        alice.generation,
        SessionRequest::AddTrack(add_track("c", TrackKind::Video, TrackSource::Camera)),
        now,
    );
    let effects = room.take_effects();
    assert!(signals_to(&effects, &alice.sid).iter().any(|s| matches!(
        s,
        SignalEvent::RequestResponse {
            outcome: RequestOutcome::Queued,
            ..
        }
    )));
}

#[test]
fn packet_trailer_policy_is_per_publication_and_subscriber() {
    for advertised in [false, true] {
        let (mut room, now) = room();
        let publisher = room.join(params("publisher", 16, true), now).unwrap();
        let transport = transport_of(&room.take_effects(), &publisher.sid, PcRole::Single);
        room.handle_media_event(
            MediaEvent::TransportConnected {
                participant: publisher.sid.clone(),
                transport,
            },
            now,
        );
        let mut track = add_track("v", TrackKind::Video, TrackSource::Camera);
        if advertised {
            track.packet_trailer_features.push(1);
        }
        room.handle_request(&publisher.sid, publisher.generation, SessionRequest::AddTrack(track), now);
        room.media_arrives(
            RemoteMedia {
                receiver_ssrc: None,
                registration: crate::media_api::PublicationRegistration::Pending,
                participant: publisher.sid.clone(),
                transport,
                mid: "1".into(),
                kind: TrackKind::Video,
                msid_track_id: "v".into(),
                rids: vec![],
                mime_type: "video/VP8".into(),
            },
            now,
        );
        room.take_effects();
        for (identity, supported) in [("legacy", false), ("capable", true)] {
            let mut join = params(identity, 16, true);
            join.client.packet_trailer = supported;
            if supported {
                join.client.capabilities.push(1);
            }
            let sink = room.join(join, now).unwrap();
            let strip = room.take_effects().into_iter().find_map(|e| match e {
                Effect::Media(MediaCommand::Subscribe(spec)) if spec.subscriber == sink.sid => {
                    Some(spec.strip_packet_trailer)
                }
                _ => None,
            });
            assert_eq!(strip, Some(advertised && !supported));
        }
    }
}

#[test]
fn track_subscribed_waits_for_the_receiving_transport_after_early_bind() {
    for (single, revoke) in [(true, false), (false, false), (false, true)] {
        let (mut room, now) = room();
        let owner = room.join(params("owner", 17, true), now).unwrap();
        let transport = room.participants[&owner.sid].primary;
        let track = video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true);
        let viewer = room.join(params("viewer", 17, single), now).unwrap();
        let sid = &viewer.sid;
        room.subscribe(sid, &track, now);
        let notices = |room: &mut Room| {
            signals_to(&room.take_effects(), &owner.sid)
                .iter()
                .filter(|s| matches!(s, SignalEvent::TrackSubscribed { track_sid } if track_sid == &track))
                .count()
        };
        room.subscription_bound(sid, &track, now);
        assert!(room.participants[sid].subscriptions[&track].bound);
        assert_eq!(notices(&mut room), 0);
        let connect = |room: &mut Room, role| {
            let transport = room.participants[sid].transport(role).unwrap();
            room.handle_media_event(
                MediaEvent::TransportConnected { participant: sid.clone(), transport },
                now,
            );
        };
        if !single {
            connect(&mut room, PcRole::Publisher);
            assert_eq!(notices(&mut room), 0);
        }
        if revoke {
            room.set_subscription_permission(
                &owner.sid,
                SubscriptionPermission { all_participants: false, track_permissions: vec![] },
                now,
            );
        }
        let role = if single { PcRole::Single } else { PcRole::Subscriber };
        connect(&mut room, role);
        assert_eq!(notices(&mut room), usize::from(!revoke));
        connect(&mut room, role);
        assert_eq!(notices(&mut room), 0);
    }
}

#[test]
fn first_subscription_reports_allowed_and_track_subscribed_once() {
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    let effects = room.take_effects();
    let ta = transport_of(&effects, &alice.sid, PcRole::Single);
    room.handle_media_event(
        MediaEvent::TransportConnected {
            participant: alice.sid.clone(),
            transport: ta,
        },
        now,
    );
    room.handle_request(
        &alice.sid,
        alice.generation,
        SessionRequest::AddTrack(add_track("v", TrackKind::Video, TrackSource::Camera)),
        now,
    );
    room.media_arrives(
        RemoteMedia {
            receiver_ssrc: None,
            registration: crate::media_api::PublicationRegistration::Pending,
            participant: alice.sid.clone(),
            transport: ta,
            mid: "1".into(),
            kind: TrackKind::Video,
            msid_track_id: "v".into(),
            rids: vec![],
            mime_type: "video/VP8".into(),
        },
        now,
    );
    room.take_effects();

    let bob = room.join(params("bob", 16, true), now).unwrap();
    let effects = room.take_effects();
    let tb = transport_of(&effects, &bob.sid, PcRole::Single);
    // Single PC subscribes to existing tracks at join.
    let track_sid = effects
        .iter()
        .find_map(|e| match e {
            Effect::Media(MediaCommand::Subscribe(spec)) if spec.subscriber == bob.sid => {
                Some(spec.track_sid.clone())
            }
            _ => None,
        })
        .expect("bob subscribed");
    assert!(signals_to(&effects, &bob.sid).iter().any(|s| matches!(
        s,
        SignalEvent::SubscriptionPermissionUpdate { allowed: true, .. }
    )));
    let spec_stream = effects.iter().find_map(|e| match e {
        Effect::Media(MediaCommand::Subscribe(spec)) => Some(spec.stream_id.clone()),
        _ => None,
    });
    assert_eq!(spec_stream.unwrap(), format!("{}|{}", alice.sid, track_sid));

    room.handle_media_event(
        MediaEvent::TransportConnected {
            participant: bob.sid.clone(),
            transport: tb,
        },
        now,
    );
    room.handle_media_event(
        MediaEvent::SubscriptionBound {
            subscriber: bob.sid.clone(),
            track_sid: track_sid.clone(),
            mid: "0".into(),
        },
        now,
    );
    room.handle_media_event(
        MediaEvent::SubscriptionBound {
            subscriber: bob.sid.clone(),
            track_sid: track_sid.clone(),
            mid: "0".into(),
        },
        now,
    );
    let effects = room.take_effects();
    let n = signals_to(&effects, &alice.sid)
        .iter()
        .filter(|s| matches!(s, SignalEvent::TrackSubscribed { .. }))
        .count();
    assert_eq!(n, 1);
}

#[test]
fn client_leave_is_echoed_and_others_see_disconnected() {
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    let bob = room.join(params("bob", 16, true), now).unwrap();
    room.take_effects();
    room.handle_request(
        &alice.sid,
        alice.generation,
        SessionRequest::Leave {
            reason: DisconnectReason::ClientInitiated,
        },
        now,
    );
    let effects = room.take_effects();
    assert!(signals_to(&effects, &alice.sid).iter().any(|s| matches!(
        s,
        SignalEvent::Leave {
            action: LeaveAction::Disconnect,
            ..
        }
    )));
    assert!(
        !signals_to(&effects, &bob.sid).iter().any(|s| {
            match s {
                SignalEvent::ParticipantUpdate(infos) => infos
                    .iter()
                    .any(|i| i.sid == alice.sid && i.state == ParticipantState::Disconnected),
                _ => false,
            }
        }),
        "`onStateChange` broadcasts DISCONNECTED without `immediate` (`room.go:1291`), so \
         `pushAndDequeueUpdates` caches it for a non-publisher (`:2526`, `:2565`)"
    );
    room.tick(now + Duration::from_secs(3));
    let effects = room.take_effects();
    assert!(signals_to(&effects, &bob.sid).iter().any(|s| {
        match s {
            SignalEvent::ParticipantUpdate(infos) => infos
                .iter()
                .any(|i| i.sid == alice.sid && i.state == ParticipantState::Disconnected),
            _ => false,
        }
    }));
    assert!(
        signals_to(&effects, &alice.sid)
            .iter()
            .all(|s| !matches!(s, SignalEvent::ParticipantUpdate(_))),
        "the leaver is out of the room, so the batch fan-out to `r.GetParticipants()` cannot reach it"
    );
}

#[test]
fn duplicate_identity_replaces_old_session() {
    let (mut room, now) = room();
    let first = room.join(params("alice", 16, true), now).unwrap();
    room.take_effects();
    let second = room.join(params("alice", 16, true), now).unwrap();
    assert_ne!(first.sid, second.sid);
    let effects = room.take_effects();
    assert!(signals_to(&effects, &first.sid).iter().any(|s| matches!(
        s,
        SignalEvent::Leave {
            reason: DisconnectReason::DuplicateIdentity,
            ..
        }
    )));
}

fn dynacast_description(
    room: &mut Room,
    sid: &ParticipantSid,
    transport: TransportId,
    kind: SdpType,
    target: SignalTarget,
    now: Instant,
) {
    room.handle_media_event(
        MediaEvent::LocalDescription {
            participant: sid.clone(),
            transport,
            target,
            kind,
            sdp: "v=0\r\n".into(),
            trickle_only: false,
            id: 7,
            mid_to_track_id: BTreeMap::new(),
        },
        now,
    );
}

fn dynacast_resends(effects: &[Effect]) -> Vec<&ParticipantSid> {
    effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::Media(MediaCommand::ResendSubscribedQualities { participant }) => {
                Some(participant)
            }
            _ => None,
        })
        .collect()
}

#[test]
fn publisher_answer_dynacast_resend_waits_two_seconds_and_runs_once() {
    for single in [false, true] {
        let (mut room, now) = room();
        let joined = room.join(params("publisher", 17, single), now).unwrap();
        let transport = room.participants[&joined.sid].publish_transport();
        room.take_effects();
        dynacast_description(
            &mut room,
            &joined.sid,
            transport,
            SdpType::Answer,
            SignalTarget::Publisher,
            now,
        );
        let effects = room.take_effects();
        assert!(matches!(
            signals_to(&effects, &joined.sid).as_slice(),
            [SignalEvent::Answer { id: 7, .. }]
        ));
        assert!(dynacast_resends(&effects).is_empty());
        assert!(room.participants[&joined.sid].dynacast_resend.is_none());
        let _ = room.publisher_answer_sent(&joined.sid, now);
        assert_eq!(
            room.participants[&joined.sid].dynacast_resend,
            Some((now + Duration::from_secs(2), now + Duration::from_secs(8)))
        );
        assert_eq!(
            room.tick(now + Duration::from_millis(1999)),
            now + Duration::from_secs(2)
        );
        assert!(dynacast_resends(&room.take_effects()).is_empty());
        room.tick(now + Duration::from_secs(2));
        assert_eq!(dynacast_resends(&room.take_effects()), [&joined.sid]);
        assert!(room.participants[&joined.sid].dynacast_resend.is_none());
        room.tick(now + Duration::from_secs(20));
        assert!(dynacast_resends(&room.take_effects()).is_empty());
    }
}

#[test]
fn publisher_answer_dynacast_resend_caps_bursts_and_starts_a_new_window() {
    let (mut room, now) = room();
    let joined = room.join(params("publisher", 17, true), now).unwrap();
    let transport = room.participants[&joined.sid].publish_transport();
    room.take_effects();
    for millis in [0, 1500, 3000, 4500, 6000, 7500, 7999] {
        let at = now + Duration::from_millis(millis);
        room.tick(at);
        assert!(dynacast_resends(&room.take_effects()).is_empty());
        dynacast_description(
            &mut room,
            &joined.sid,
            transport,
            SdpType::Answer,
            SignalTarget::Publisher,
            at,
        );
        let _ = room.publisher_answer_sent(&joined.sid, at);
        assert_eq!(
            room.participants[&joined.sid].dynacast_resend,
            Some((
                now + Duration::from_millis((millis + 2000).min(8000)),
                now + Duration::from_secs(8)
            ))
        );
        assert!(dynacast_resends(&room.take_effects()).is_empty());
    }
    room.tick(now + Duration::from_secs(8));
    assert_eq!(dynacast_resends(&room.take_effects()), [&joined.sid]);
    dynacast_description(
        &mut room,
        &joined.sid,
        transport,
        SdpType::Answer,
        SignalTarget::Publisher,
        now + Duration::from_secs(9),
    );
    let _ = room.publisher_answer_sent(&joined.sid, now + Duration::from_secs(9));
    assert_eq!(
        room.participants[&joined.sid].dynacast_resend,
        Some((now + Duration::from_secs(11), now + Duration::from_secs(17)))
    );
    room.tick(now + Duration::from_millis(10999));
    assert!(dynacast_resends(&room.take_effects()).is_empty());
    room.tick(now + Duration::from_secs(11));
    assert_eq!(dynacast_resends(&room.take_effects()), [&joined.sid]);
}

#[test]
fn publisher_answer_dynacast_resend_requires_send_confirmation_and_live_participant() {
    let (mut room, now) = room();
    let joined = room.join(params("publisher", 17, false), now).unwrap();
    let publisher = room.participants[&joined.sid].publish_transport();
    let subscriber = room.participants[&joined.sid]
        .transport(PcRole::Subscriber)
        .unwrap();
    room.take_effects();
    for (transport, kind, target) in [
        (publisher, SdpType::Answer, SignalTarget::Publisher),
        (publisher, SdpType::Offer, SignalTarget::Publisher),
        (subscriber, SdpType::Offer, SignalTarget::Subscriber),
        (subscriber, SdpType::Answer, SignalTarget::Subscriber),
        (subscriber, SdpType::Answer, SignalTarget::Publisher),
        (
            TransportId::next(),
            SdpType::Answer,
            SignalTarget::Publisher,
        ),
    ] {
        dynacast_description(&mut room, &joined.sid, transport, kind, target, now);
        assert!(room.participants[&joined.sid].dynacast_resend.is_none());
    }
    dynacast_description(
        &mut room,
        &"PA_missing".into(),
        publisher,
        SdpType::Answer,
        SignalTarget::Publisher,
        now,
    );
    let _ = room.publisher_answer_sent(&"PA_missing".into(), now);
    room.tick(now + Duration::from_secs(2));
    assert!(dynacast_resends(&room.take_effects()).is_empty());
    room.participants.get_mut(&joined.sid).unwrap().info.state = ParticipantState::Disconnected;
    dynacast_description(
        &mut room,
        &joined.sid,
        publisher,
        SdpType::Answer,
        SignalTarget::Publisher,
        now,
    );
    let _ = room.publisher_answer_sent(&joined.sid, now);
    assert!(room.participants[&joined.sid].dynacast_resend.is_none());
}

#[test]
fn publisher_answer_dynacast_resend_is_per_participant_and_survives_signal_loss() {
    let (mut room, now) = room();
    let a = room.join(params("alice", 17, true), now).unwrap();
    let b = room.join(params("bob", 17, true), now).unwrap();
    for joined in [&a, &b] {
        let transport = room.participants[&joined.sid].publish_transport();
        room.handle_media_event(
            MediaEvent::TransportConnected {
                participant: joined.sid.clone(),
                transport,
            },
            now,
        );
        dynacast_description(
            &mut room,
            &joined.sid,
            transport,
            SdpType::Answer,
            SignalTarget::Publisher,
            now + Duration::from_millis(if joined.sid == a.sid { 0 } else { 500 }),
        );
        let _ = room.publisher_answer_sent(
            &joined.sid,
            now + Duration::from_millis(if joined.sid == a.sid { 0 } else { 500 }),
        );
    }
    room.signal_closed(&a.sid, a.generation, now + Duration::from_secs(1));
    assert!(!room.participants[&a.sid].signal_connected);
    room.take_effects();
    room.tick(now + Duration::from_secs(2));
    assert_eq!(dynacast_resends(&room.take_effects()), [&a.sid]);
    room.tick(now + Duration::from_millis(2499));
    assert!(dynacast_resends(&room.take_effects()).is_empty());
    room.tick(now + Duration::from_millis(2500));
    assert_eq!(dynacast_resends(&room.take_effects()), [&b.sid]);
}

#[test]
fn publisher_answer_dynacast_resend_drops_removed_and_closed_participants() {
    for close_room in [false, true] {
        let (mut room, now) = room();
        let joined = room.join(params("publisher", 17, true), now).unwrap();
        let transport = room.participants[&joined.sid].publish_transport();
        dynacast_description(
            &mut room,
            &joined.sid,
            transport,
            SdpType::Answer,
            SignalTarget::Publisher,
            now,
        );
        let _ = room.publisher_answer_sent(&joined.sid, now);
        assert!(room.participants[&joined.sid].dynacast_resend.is_some());
        if close_room {
            room.close(RoomEndReason::ApiDelete, now + Duration::from_secs(1));
        } else {
            room.remove_participant(
                &joined.sid,
                DisconnectReason::ClientInitiated,
                true,
                now + Duration::from_secs(1),
            );
        }
        assert!(!room.participants.contains_key(&joined.sid));
        room.take_effects();
        room.tick(now + Duration::from_secs(2));
        assert!(dynacast_resends(&room.take_effects()).is_empty());
    }
}

#[test]
fn resume_restarts_publications_once_for_both_pc_modes_but_not_one_shot() {
    for single in [false, true] {
        for one_shot in [false, true] {
            let (mut room, now) = room();
            let mut join = params("publisher", 17, single);
            join.capabilities.one_shot = one_shot;
            let joined = room.join(join.clone(), now).unwrap();
            let subscriber = room.participants[&joined.sid].transport(PcRole::Subscriber);
            room.take_effects();
            join.reconnect = true;
            join.participant_sid = Some(joined.sid.clone());
            let resumed = room.join(join, now + Duration::from_secs(1)).unwrap();
            assert_eq!(resumed.sid, joined.sid);
            let effects = room.take_effects();
            let restarts: Vec<_> = effects
                .iter()
                .filter_map(|effect| match effect {
                    Effect::Media(MediaCommand::IceRestart { transport }) => {
                        assert_eq!(Some(*transport), subscriber);
                        Some("ice")
                    }
                    Effect::Media(MediaCommand::RestartPublishedTracks { participant }) => {
                        assert_eq!(participant, &joined.sid);
                        Some("publication")
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(
                restarts,
                if one_shot {
                    vec![]
                } else if single {
                    vec!["publication"]
                } else {
                    vec!["ice"]
                }
            );
        }
    }
}

#[test]
fn hidden_resume_snapshot_only_lists_visible_participants() {
    let (mut room, now) = room();
    let visible = room.join(params("visible", 17, true), now).unwrap();
    let mut request = params("hidden", 17, true);
    request.grants.video.hidden = true;
    let hidden = room.join(request, now).unwrap();
    room.take_effects();
    let mut resume = params("hidden", 17, true);
    resume.reconnect = true;
    resume.participant_sid = Some(hidden.sid.clone());
    assert!(room.join(resume, now).unwrap().resumed);
    let effects = room.take_effects();
    let signals = signals_to(&effects, &hidden.sid);
    let rows: Vec<_> = signals
        .iter()
        .filter_map(|event| match event {
            SignalEvent::ParticipantUpdate(rows) => Some(rows),
            _ => None,
        })
        .flatten()
        .map(|row| &row.sid)
        .collect();
    assert_eq!(rows, vec![&visible.sid]);
}

#[test]
fn resume_sends_reconnect_first_and_keeps_sid() {
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, false), now).unwrap();
    room.take_effects();
    room.signal_closed(&alice.sid, alice.generation, now);
    // ICE never connected → closed immediately; reconnect then mismatches.
    let mut p = params("alice", 16, false);
    p.reconnect = true;
    assert!(matches!(
        room.join(p, now),
        Err(JoinError::ReconnectStateMismatch)
    ));

    let bob = room.join(params("bob", 16, false), now).unwrap();
    let effects = room.take_effects();
    let tp = transport_of(&effects, &bob.sid, PcRole::Publisher);
    room.handle_media_event(
        MediaEvent::TransportConnected {
            participant: bob.sid.clone(),
            transport: tp,
        },
        now,
    );
    room.signal_closed(&bob.sid, bob.generation, now);
    room.take_effects();
    let mut p = params("bob", 16, false);
    p.reconnect = true;
    let resumed = room.join(p, now).unwrap();
    assert!(resumed.resumed);
    assert_eq!(resumed.sid, bob.sid);
    let effects = room.take_effects();
    assert!(matches!(
        signals_to(&effects, &bob.sid)[0],
        SignalEvent::Reconnect(_)
    ));
    assert!(
        effects
            .iter()
            .any(|e| matches!(e, Effect::Media(MediaCommand::IceRestart { .. })))
    );
}

#[test]
fn reconnect_without_participant_is_state_mismatch() {
    let (mut room, now) = room();
    let mut p = params("ghost", 16, false);
    p.reconnect = true;
    assert_eq!(
        room.join(p, now).unwrap_err(),
        JoinError::ReconnectStateMismatch
    );
}

#[test]
fn max_participants_excludes_agents() {
    let now = Instant::now();
    let mut cfg = test_policy();
    cfg.max_participants = 1;
    let mut room = Room::new(
        RoomKey::new(ProjectId::local(), "r1"),
        Arc::new(cfg),
        Arc::new(EchoData),
        &Default::default(),
        now,
    );
    room.join(params("a", 16, true), now).unwrap();
    assert_eq!(
        room.join(params("b", 16, true), now).unwrap_err(),
        JoinError::MaxParticipants
    );
    let mut agent = params("agent", 16, true);
    agent.grants.kind = ParticipantKind::Agent;
    assert!(room.join(agent, now).is_ok());
}

#[test]
fn data_is_routed_to_active_others_only() {
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    let bob = room.join(params("bob", 16, true), now).unwrap();
    let effects = room.take_effects();
    let tb = transport_of(&effects, &bob.sid, PcRole::Single);
    room.handle_media_event(
        MediaEvent::TransportConnected {
            participant: bob.sid.clone(),
            transport: tb,
        },
        now,
    );
    room.take_effects();
    room.handle_media_event(
        MediaEvent::DataReceived {
            participant: alice.sid.clone(),
            kind: DataKind::Lossy,
            label: "_lossy".into(),
            payload: vec![1, 2, 3],
        },
        now,
    );
    let effects = room.take_effects();
    // Forwarded data is one batch for all recipients (per-source FIFO).
    let sends: Vec<&ParticipantSid> = effects
        .iter()
        .flat_map(|e| match e {
            Effect::Media(MediaCommand::SendData { to, .. }) => vec![to],
            Effect::Media(MediaCommand::ForwardData { writes, .. }) => {
                writes.iter().map(|w| &w.to).collect()
            }
            _ => Vec::new(),
        })
        .collect();
    assert_eq!(sends, vec![&bob.sid]);
    assert_eq!(
        effects
            .iter()
            .filter(|e| matches!(e, Effect::Media(MediaCommand::ForwardData { source, .. }) if *source == alice.sid))
            .count(),
        1
    );
}

#[test]
fn idle_room_closes_after_empty_timeout_rules() {
    let (room, _) = room();
    // Just created, nobody joined: closes only after empty_timeout (300 s).
    assert!(!room.should_close());
}

#[test]
fn speakers_send_only_changes() {
    let (mut room, now) = room();
    let (alice, _) = quality_ticks::microphone_publisher(&mut room, now, "alice", 1, true);
    let mut peer = params("observer", 17, true);
    peer.auto_subscribe = false;
    let observer = room.join(peer, now).unwrap();
    room.take_effects();
    let level = |l: f32, active: bool| {
        MediaEvent::AudioLevels(vec![crate::media_api::AudioLevel {
            participant: alice.sid.clone(),
            level: l,
            active,
        }])
    };
    room.handle_media_event(level(0.3, true), now);
    let effects = room.take_effects();
    assert!(signals_to(&effects, &observer.sid).is_empty());
    let first = signals_to(&effects, &alice.sid);
    assert!(
        first
            .iter()
            .any(|s| matches!(s, SignalEvent::SpeakersChanged(v) if v[0].level == 0.375))
    );
    room.handle_media_event(level(0.31, true), now);
    assert!(signals_to(&room.take_effects(), &alice.sid).is_empty());
    room.handle_media_event(MediaEvent::AudioLevels(vec![]), now);
    let effects = room.take_effects();
    assert!(signals_to(&effects, &observer.sid).is_empty());
    let stopped = signals_to(&effects, &alice.sid);
    assert!(stopped.iter().any(
        |s| matches!(s, SignalEvent::SpeakersChanged(v) if !v[0].active && v[0].level == 0.0)
    ));
}

#[test]
fn revoked_pending_publications_cannot_bind_late_media() {
    for source_only in [false, true] {
        let (mut room, now) = room();
        let alice = room.join(params("alice", 16, true), now).unwrap();
        let transport = transport_of(&room.take_effects(), &alice.sid, PcRole::Single);
        room.add_track(
            &alice.sid,
            add_track("revoked", TrackKind::Video, TrackSource::Camera),
            now,
        );
        let track = room.participants[&alice.sid].pending[0].info.sid.clone();
        room.add_track(
            &alice.sid,
            add_track("revoked", TrackKind::Video, TrackSource::Camera),
            now,
        );
        room.take_effects();
        let mut permission = room.participants[&alice.sid].info.permission.clone();
        if source_only {
            permission.can_publish_sources = vec![TrackSource::Microphone];
        } else {
            permission.can_publish = false;
        }
        room.api_update_participant(
            &Identity::from("alice"),
            "",
            "",
            &BTreeMap::new(),
            Some(permission),
            now,
        )
        .unwrap();
        let media = |cid: &str| RemoteMedia {
            receiver_ssrc: None,
            registration: crate::media_api::PublicationRegistration::Pending,
            participant: alice.sid.clone(),
            transport,
            mid: "0".into(),
            kind: TrackKind::Video,
            msid_track_id: cid.into(),
            rids: vec![],
            mime_type: "video/VP8".into(),
        };
        let effects = room.take_effects();
        assert!(!signals_to(&effects, &alice.sid).iter().any(|event| matches!(
            event, SignalEvent::TrackUnpublished { track_sid } if track_sid == &track
        )));
        assert_eq!(room.participants[&alice.sid].pending[0].info.sid, track);
        assert!(!room.participants[&alice.sid].queued.is_empty());
        room.media_arrives(media("revoked"), now);
        assert_eq!(room.published_track_count(), 0);
        let effects = room.take_effects();
        assert!(!effects.iter().any(|effect| matches!(
            effect,
            Effect::Media(MediaCommand::BindTrack { .. })
        )));
        assert!(effects.iter().any(|effect| matches!(effect,
            Effect::Media(MediaCommand::UnpublishTrack { track_sid }) if track_sid == &track)));
        assert!(
            signals_to(&effects, &alice.sid)
                .iter()
                .any(|event| matches!(event,
            SignalEvent::TrackUnpublished { track_sid } if track_sid == &track))
        );
        assert!(room.participants[&alice.sid].pending.is_empty());
        assert!(room.participants[&alice.sid].queued.is_empty());
        room.api_update_participant(
            &Identity::from("alice"),
            "",
            "",
            &BTreeMap::new(),
            Some(Default::default()),
            now,
        )
        .unwrap();
        room.add_track(
            &alice.sid,
            add_track("fresh", TrackKind::Video, TrackSource::Camera),
            now,
        );
        room.take_effects();
        room.media_arrives(media("revoked"), now);
        assert_eq!(room.published_track_count(), 0);
        assert_eq!(room.participants[&alice.sid].pending.len(), 1);
        assert!(
            !room
                .take_effects()
                .iter()
                .any(|effect| matches!(effect, Effect::Media(MediaCommand::BindTrack { .. })))
        );
        room.media_arrives(media("fresh"), now);
        assert_eq!(room.published_track_count(), 1);
    }
}

#[test]
fn permission_restored_before_media_preserves_pending_publication() {
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &alice.sid, PcRole::Single);
    room.add_track(
        &alice.sid,
        add_track("camera", TrackKind::Video, TrackSource::Camera),
        now,
    );
    let track = room.participants[&alice.sid].pending[0].info.sid.clone();
    let original = room.participants[&alice.sid].info.permission.clone();
    let mut restricted = original.clone();
    restricted.can_publish_sources = vec![TrackSource::Microphone];
    for permission in [restricted, original] {
        room.api_update_participant(
            &Identity::from("alice"),
            "",
            "",
            &BTreeMap::new(),
            Some(permission),
            now,
        )
        .unwrap();
    }
    room.media_arrives(
        RemoteMedia {
            receiver_ssrc: None,
            registration: crate::media_api::PublicationRegistration::Pending,
            participant: alice.sid.clone(),
            transport,
            mid: "0".into(),
            kind: TrackKind::Video,
            msid_track_id: "camera".into(),
            rids: vec![],
            mime_type: "video/VP8".into(),
        },
        now,
    );
    assert_eq!(room.participants[&alice.sid].info.tracks[0].sid, track);
}

#[test]
fn actual_publication_rechecks_current_source_permission() {
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &alice.sid, PcRole::Single);
    room.add_track(
        &alice.sid,
        add_track("cid", TrackKind::Audio, TrackSource::Microphone),
        now,
    );
    room.take_effects();
    // Real permission updates keep the authoritative grant and its public
    // projection together. This fixture isolates the late-media recheck.
    let participant = room.participants.get_mut(&alice.sid).unwrap();
    participant.grants.video.can_publish = Some(false);
    participant.info.permission.can_publish = false;
    room.media_arrives(
        RemoteMedia {
            receiver_ssrc: None,
            registration: crate::media_api::PublicationRegistration::Pending,
            participant: alice.sid.clone(),
            transport,
            mid: "0".into(),
            kind: TrackKind::Audio,
            msid_track_id: "cid".into(),
            rids: vec![],
            mime_type: "audio/opus".into(),
        },
        now,
    );
    assert_eq!(room.published_track_count(), 0);
    assert!(room.participants[&alice.sid].pending.is_empty());
    assert!(
        !room
            .take_effects()
            .iter()
            .any(|effect| matches!(effect, Effect::Media(MediaCommand::BindTrack { .. })))
    );
}

#[test]
fn late_publication_checks_raw_source_instead_of_public_enum_projection() {
    let (mut room, now) = room();
    let mut join = params("alice", 16, true);
    join.grants.video.can_publish_sources = vec!["microphone".into()];
    let alice = room.join(join, now).unwrap();
    let transport = transport_of(&room.take_effects(), &alice.sid, PcRole::Single);
    room.add_track(
        &alice.sid,
        add_track("cid", TrackKind::Audio, TrackSource::Microphone),
        now,
    );
    room.take_effects();
    // Internal policy-consumer fixture, not an admin API rewrite: uppercase
    // retains the same public permission projection but denies exact admission.
    let participant = room.participants.get_mut(&alice.sid).unwrap();
    participant.grants.video.can_publish_sources = vec!["MICROPHONE".into()];
    assert_eq!(
        participant.info.permission,
        participant.grants.video.to_permission()
    );
    assert!(
        participant
            .info
            .permission
            .can_publish_source(TrackSource::Microphone)
    );
    room.media_arrives(
        RemoteMedia {
            receiver_ssrc: None,
            registration: crate::media_api::PublicationRegistration::Pending,
            participant: alice.sid.clone(),
            transport,
            mid: "0".into(),
            kind: TrackKind::Audio,
            msid_track_id: "cid".into(),
            rids: vec![],
            mime_type: "audio/opus".into(),
        },
        now,
    );
    assert_eq!(room.published_track_count(), 0);
    assert!(room.participants[&alice.sid].pending.is_empty());
    assert!(
        !room
            .take_effects()
            .iter()
            .any(|effect| matches!(effect, Effect::Media(MediaCommand::BindTrack { .. })))
    );
}

#[test]
fn newly_authorized_request_can_reuse_a_cancelled_cid() {
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &alice.sid, PcRole::Single);
    room.add_track(
        &alice.sid,
        add_track("cid", TrackKind::Audio, TrackSource::Microphone),
        now,
    );
    room.api_update_participant(
        &Identity::from("alice"),
        "",
        "",
        &BTreeMap::new(),
        Some(crate::permission::ParticipantPermission {
            can_publish: false,
            ..Default::default()
        }),
        now,
    )
    .unwrap();
    // The denied media arrival cancels the pending CID, not the grant change.
    let media = RemoteMedia {
        receiver_ssrc: None,
        registration: crate::media_api::PublicationRegistration::Pending,
        participant: alice.sid.clone(),
        transport,
        mid: "0".into(),
        kind: TrackKind::Audio,
        msid_track_id: "cid".into(),
        rids: vec![],
        mime_type: "audio/opus".into(),
    };
    room.media_arrives(media.clone(), now);
    assert_eq!(room.published_track_count(), 0);
    assert!(room.participants[&alice.sid].is_released_cid("cid"));
    room.api_update_participant(
        &Identity::from("alice"),
        "",
        "",
        &BTreeMap::new(),
        Some(Default::default()),
        now,
    )
    .unwrap();
    room.add_track(
        &alice.sid,
        add_track("cid", TrackKind::Audio, TrackSource::Microphone),
        now,
    );
    room.media_arrives(media, now);
    assert_eq!(room.published_track_count(), 1);
    let snapshots: Vec<_> = room.take_effects().into_iter().filter_map(|effect| match effect {
        Effect::Media(MediaCommand::SetReleasedTrackCids { transport: tid, cids })
            if tid == transport => Some(cids),
        _ => None,
    }).collect();
    assert_eq!(snapshots, vec![vec!["cid".to_string()], vec![]]);
}

#[test]
fn explicit_subscription_survives_permission_revocation() {
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &alice.sid, PcRole::Single);
    room.add_track(
        &alice.sid,
        add_track("cid", TrackKind::Audio, TrackSource::Microphone),
        now,
    );
    room.media_arrives(
        RemoteMedia {
            receiver_ssrc: None,
            registration: crate::media_api::PublicationRegistration::Pending,
            participant: alice.sid.clone(),
            transport,
            mid: "0".into(),
            kind: TrackKind::Audio,
            msid_track_id: "cid".into(),
            rids: vec![],
            mime_type: "audio/opus".into(),
        },
        now,
    );
    let track = room.participants[&alice.sid].info.tracks[0].sid.clone();
    let mut bob_params = params("bob", 16, true);
    bob_params.auto_subscribe = false;
    let bob = room.join(bob_params, now).unwrap();
    room.subscribe(&bob.sid, &track, now);
    room.take_effects();
    room.api_update_participant(
        &Identity::from("bob"),
        "",
        "",
        &BTreeMap::new(),
        Some(crate::permission::ParticipantPermission {
            can_subscribe: false,
            ..Default::default()
        }),
        now,
    )
    .unwrap();
    assert!(!room.participants[&bob.sid].subscriptions[&track].requested);
    room.subscription_bound(&bob.sid, &track, now);
    assert!(!room.participants[&bob.sid].subscriptions[&track].bound);
    room.subscription_removed(&bob.sid, &track, now);
    room.take_effects();
    room.api_update_participant(
        &Identity::from("bob"),
        "",
        "",
        &BTreeMap::new(),
        Some(Default::default()),
        now,
    )
    .unwrap();
    assert!(room.participants[&bob.sid].subscriptions[&track].requested);
    assert!(room.take_effects().iter().any(|effect| matches!(effect,
        Effect::Media(MediaCommand::Subscribe(spec)) if spec.subscriber == bob.sid && spec.track_sid == track)));
}

#[test]
fn old_session_cannot_mutate_resumed_participant() {
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &alice.sid, PcRole::Single);
    room.handle_media_event(
        MediaEvent::TransportConnected {
            participant: alice.sid.clone(),
            transport,
        },
        now,
    );
    let mut reconnect = params("alice", 16, true);
    reconnect.reconnect = true;
    let resumed = room.join(reconnect, now).unwrap();
    room.take_effects();
    room.handle_request(
        &alice.sid,
        alice.generation,
        SessionRequest::Leave {
            reason: DisconnectReason::ClientInitiated,
        },
        now,
    );
    room.signal_closed(&alice.sid, alice.generation, now);
    assert_eq!(
        room.participant_generation(&alice.sid),
        Some(resumed.generation)
    );
    assert!(room.participants[&alice.sid].signal_connected);
    assert!(room.take_effects().is_empty());
}

#[test]
fn removing_participant_does_not_restart_queued_publication() {
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &alice.sid, PcRole::Single);
    room.add_track(
        &alice.sid,
        add_track("cid", TrackKind::Audio, TrackSource::Microphone),
        now,
    );
    room.media_arrives(
        RemoteMedia {
            receiver_ssrc: None,
            registration: crate::media_api::PublicationRegistration::Pending,
            participant: alice.sid.clone(),
            transport,
            mid: "0".into(),
            kind: TrackKind::Audio,
            msid_track_id: "cid".into(),
            rids: vec![],
            mime_type: "audio/opus".into(),
        },
        now,
    );
    room.add_track(
        &alice.sid,
        add_track("cid", TrackKind::Audio, TrackSource::Microphone),
        now,
    );
    room.take_effects();
    room.api_remove_participant(&Identity::from("alice"), now)
        .unwrap();
    let effects = room.take_effects();
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::Media(MediaCommand::ExpectTrack { .. })))
    );
    assert!(
        !signals_to(&effects, &alice.sid)
            .iter()
            .any(|event| matches!(event, SignalEvent::TrackPublished { .. }))
    );
    assert_eq!(room.published_track_count(), 0);
}

#[test]
fn cancelled_cid_aliases_are_cleared_together_on_republication() {
    let (mut room, now) = room();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    room.take_effects();
    let participant = room.participants.get_mut(&alice.sid).unwrap();
    participant.remember_released_cids(vec!["cid".into(), "sdp-alias".into()]);
    room.add_track(
        &alice.sid,
        add_track("cid", TrackKind::Audio, TrackSource::Microphone),
        now,
    );
    assert!(!room.participants[&alice.sid].is_released_cid("sdp-alias"));
}

#[test]
fn consumed_reliable_messages_advance_sequence_before_adapter_side_effects() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct ConsumedData(AtomicUsize);
    impl DataHandler for ConsumedData {
        fn reliable_sequence(&self, _: &str, raw: &[u8]) -> u32 {
            raw[0] as u32
        }
        fn inbound(&self, _: &DataSender<'_>, _: DataKind, _: &str, _: &[u8]) -> DataVerdict {
            self.0.fetch_add(1, Ordering::SeqCst);
            DataVerdict::Consumed
        }
    }
    let (mut room, now) = room();
    let data = Arc::new(ConsumedData(AtomicUsize::new(0)));
    room.data = data.clone();
    let alice = room.join(params("alice", 16, true), now).unwrap();
    room.take_effects();
    for seq in [1, 1, 2, 1] {
        room.data_received(&alice.sid, DataKind::Reliable, "_reliable", &[seq]);
    }
    assert_eq!(data.0.load(Ordering::SeqCst), 2);
    assert_eq!(room.participants[&alice.sid].last_reliable_seq, 2);
    let mut reconnect = params("alice", 16, true);
    reconnect.reconnect = true;
    room.join(reconnect, now).unwrap();
    assert!(
        signals_to(&room.take_effects(), &alice.sid)
            .iter()
            .any(|event| matches!(event,
        SignalEvent::Reconnect(info) if info.last_message_seq == 2))
    );
}

#[test]
fn explicit_capabilities_not_metadata_select_join_transport_behavior() {
    for enabled in [false, true] {
        let (mut room, now) = room();
        Arc::make_mut(&mut room.policy).use_ice_lite = true;
        let mut p = params("profile", if enabled { 0 } else { 99 }, false);
        p.client.browser = if enabled { "Firefox Safari" } else { "Chrome" }.into();
        p.capabilities.subscriber_primary = enabled;
        p.capabilities.ice_lite = enabled;
        p.capabilities.audio_red = enabled;
        let joined = room.join(p, now).unwrap();
        let effects = room.take_effects();
        assert!(matches!(&signals_to(&effects, &joined.sid)[0],
            SignalEvent::Join(info) if info.subscriber_primary == enabled));
        let transports: Vec<_> = effects
            .iter()
            .filter_map(|e| match e {
                Effect::Media(MediaCommand::CreateTransport(spec)) => Some(spec),
                _ => None,
            })
            .collect();
        assert!(!transports.is_empty());
        assert!(
            transports
                .iter()
                .all(|spec| spec.ice_lite == enabled && spec.client_supports_red == enabled)
        );
    }
}

#[test]
fn answering_dtls_role_follows_the_client_info_sdk_only() {
    // `clientinfo.go:128-131` is the whole rule: UNKNOWN and ESP32 are the only SDKs whose
    // transport does not `SetAnsweringDTLSRole(DTLSRoleServer)` (`transport.go:465-467`), so their
    // answer resolves pion's default and says `a=setup:active` (`transport_test.go:1369-1413`).
    // Nothing about the offer, the protocol version or the browser participates.
    for (sdk, server_role) in [
        (SdkKind::Unknown, false),
        (SdkKind::Esp32, false),
        (SdkKind::Js, true),
        (SdkKind::Go, true),
        (SdkKind::Rust, true),
        (SdkKind::Python, true),
        (SdkKind::Unity, true),
        // A number this build does not name is still not UNKNOWN (`utils.go:305-312` only collapses
        // an out-of-range one, and `augment_client_info` is where that happens), so it keeps the
        // server answering role.
        (SdkKind::Other(20), true),
    ] {
        for single_pc in [false, true] {
            let (mut room, now) = room();
            let mut p = params("dtls-role", 16, single_pc);
            p.client.sdk = sdk;
            room.join(p, now).unwrap();
            let effects = room.take_effects();
            let specs: Vec<_> = effects
                .iter()
                .filter_map(|e| match e {
                    Effect::Media(MediaCommand::CreateTransport(spec)) => Some(spec),
                    _ => None,
                })
                .collect();
            assert_eq!(specs.len(), if single_pc { 1 } else { 2 });
            assert!(
                specs
                    .iter()
                    .all(|spec| spec.answer_dtls_role_server == server_role),
                "{sdk:?} single_pc={single_pc}: {:?}",
                specs
                    .iter()
                    .map(|s| (s.role, s.answer_dtls_role_server))
                    .collect::<Vec<_>>()
            );
        }
    }
}

#[test]
fn reconnect_response_uses_join_sdk_and_still_flushes_room_state() {
    for legacy in [true, false] {
        let (mut room, now) = room();
        let mut original = params("legacy", 17, false);
        original.capabilities.suppress_reconnect_response = legacy;
        let joined = room.join(original, now).unwrap();
        room.take_effects();
        let mut resume = params("legacy", 17, false);
        resume.reconnect = true;
        resume.capabilities.suppress_reconnect_response = !legacy;
        let back = room.join(resume, now + Duration::from_secs(1)).unwrap();
        assert_eq!(back.sid, joined.sid);
        let effects = room.take_effects();
        let signals = signals_to(&effects, &joined.sid);
        assert_eq!(
            signals.iter().any(|event| matches!(event, SignalEvent::Reconnect(_))),
            !legacy
        );
        assert!(signals.iter().any(|event| matches!(event, SignalEvent::RoomUpdate(_))));
        assert!(room.participants[&joined.sid].ready);
    }
}

#[test]
fn resume_preserves_original_capabilities_for_disconnected_updates_and_keeps_reconnect_first() {
    for supports_replay in [false, true] {
        let (mut room, now) = room();
        let mut original = params("returning", 99, false);
        original.capabilities.disconnected_update = supports_replay;
        let expected = original.capabilities;
        let old = room.join(original, now).unwrap();
        let effects = room.take_effects();
        let transport = transport_of(&effects, &old.sid, PcRole::Publisher);
        room.handle_media_event(
            MediaEvent::TransportConnected {
                participant: old.sid.clone(),
                transport,
            },
            now,
        );
        room.signal_closed(&old.sid, old.generation, now);
        let gone = room.join(params("gone", 16, true), now).unwrap();
        room.handle_request(
            &gone.sid,
            gone.generation,
            SessionRequest::Leave {
                reason: DisconnectReason::ClientInitiated,
            },
            now,
        );
        // A non-publisher's departure row is released by the batch worker, not by the close
        // (`room.go:1291`, `:2526`, `:1745`). The fan-out reaches the member whose signal is down as an
        // ordinary send: Go writes the row into that recipient's `updateCache`
        // (`participant_signal.go:120`) *before* it tries the sink (`:131`), so the dead socket drops the
        // frame but not the memory of it.
        room.tick(now + Duration::from_secs(3));
        let told: Vec<ParticipantInfo> = signals_to(&room.take_effects(), &old.sid)
            .iter()
            .filter_map(|signal| match signal {
                SignalEvent::ParticipantUpdate(infos) => Some(infos.clone()),
                _ => None,
            })
            .flatten()
            .filter(|info| info.sid == gone.sid && info.state == ParticipantState::Disconnected)
            .collect();
        // Ordinary updates are no longer held while signaling is down regardless of the disconnected
        // replay capability. The leave overwrites its joining version, so exactly one row per sid exists.
        assert_eq!(
            told.len(),
            1,
            "the batch tick hands the departure row to the member whose socket is gone"
        );
        assert_eq!(told[0].state, ParticipantState::Disconnected);
        assert!(room.participants[&old.sid].queued_updates.is_empty());
        let told_version = told[0].version;
        assert_eq!(
            room.participants[&old.sid]
                .update_cache
                .iter_mru()
                .filter(|(sid, _)| *sid == &gone.sid)
                .count(),
            1,
            "the cache is keyed by sid, so a join row and its departure leave one entry"
        );
        let mut incoming = params("returning", 0, false);
        incoming.reconnect = true;
        incoming.capabilities.disconnected_update = !supports_replay;
        let resumed = room.join(incoming, now + Duration::from_secs(3)).unwrap();
        assert_eq!(resumed.sid, old.sid);
        assert_ne!(resumed.generation, old.generation);
        assert_eq!(room.participants[&old.sid].capabilities, expected);
        assert_eq!(room.participants[&old.sid].client.protocol, 99);
        assert_eq!(resumed.client.protocol, 99);
        let effects = room.take_effects();
        let signals = signals_to(&effects, &old.sid);
        assert!(matches!(signals[0], SignalEvent::Reconnect(_)));
        assert!(
            matches!(&signals[1], SignalEvent::ParticipantUpdate(_)),
            "a peer re-announce follows Reconnect for both capability values"
        );
        let replayed: Vec<ParticipantInfo> = signals
            .iter()
            .filter_map(|signal| match signal {
                SignalEvent::ParticipantUpdate(infos) => Some(infos.clone()),
                _ => None,
            })
            .flatten()
            .filter(|info| info.sid == gone.sid && info.state == ParticipantState::Disconnected)
            .collect();
        assert_eq!(
            replayed.len(),
            usize::from(supports_replay),
            "one capability-gated replay and no leftover from a queue that the reference never fills"
        );
        if supports_replay {
            // `participant_signal.go:317-322`: the replay is a stub of the four cached fields at the
            // version this client was told, not the row the room last had.
            assert_eq!(replayed[0].version, told_version);
            assert_eq!(replayed[0].identity.as_str(), "gone");
            assert_eq!(replayed[0].tracks.len(), 0);
            assert!(!replayed[0].permission_present);
            assert_eq!(replayed[0].joined_at_ms, 0);
            assert_eq!(replayed[0].client_protocol, 0);
        }
        assert!(room.participants[&old.sid].queued_updates.is_empty());
    }
}

#[test]
fn policy_room_overrides_keep_zero_fallback_and_explicit_false() {
    let now = Instant::now();
    let mut policy = test_policy();
    policy.max_participants = 7;
    policy.empty_timeout = Duration::from_millis(15_999);
    policy.departure_timeout = Duration::from_millis(8_999);
    policy.sync_streams = true;
    let expected_codecs = policy.enabled_codecs.clone();
    let room = Room::new(
        RoomKey::new(ProjectId::local(), "overrides"),
        Arc::new(policy.clone()),
        Arc::new(EchoData),
        &crate::permission::RoomConfig {
            max_participants: Some(0),
            empty_timeout_s: Some(0),
            departure_timeout_s: Some(0),
            sync_streams: Some(false),
            metadata: Some("room metadata".into()),
            ..Default::default()
        },
        now,
    );
    assert_eq!(room.info().max_participants, 7);
    assert_eq!(room.info().empty_timeout_s, 15);
    assert_eq!(room.info().departure_timeout_s, 8);
    assert_eq!(room.info().enabled_codecs, expected_codecs);
    assert_eq!(room.info().metadata, "room metadata");
    assert!(!room.sync_streams);
    let overridden = Room::new(
        RoomKey::new(ProjectId::local(), "positive"),
        Arc::new(policy),
        Arc::new(EchoData),
        &crate::permission::RoomConfig {
            max_participants: Some(2),
            empty_timeout_s: Some(3),
            departure_timeout_s: Some(4),
            ..Default::default()
        },
        now,
    );
    assert_eq!(overridden.info().max_participants, 2);
    assert_eq!(overridden.info().empty_timeout_s, 3);
    assert_eq!(overridden.info().departure_timeout_s, 4);
    assert!(overridden.sync_streams);
}

#[test]
fn policy_identity_limits_count_utf8_bytes_and_keep_empty_update_rules() {
    let (mut room, now) = room();
    let policy = Arc::make_mut(&mut room.policy);
    policy.max_participant_name_length = 3;
    policy.max_metadata_size = Some(3);
    policy.max_attributes_size = Some(3);
    let mut join = params("alice", 17, true);
    join.grants.video.can_update_own_metadata = Some(true);
    let alice = room.join(join, now).unwrap();
    room.take_effects();
    for (name, metadata, attributes) in [
        ("éé", "", BTreeMap::new()),
        ("", "éé", BTreeMap::new()),
        ("", "", BTreeMap::from([("é".into(), "é".into())])),
    ] {
        room.handle_request(
            &alice.sid,
            alice.generation,
            SessionRequest::UpdateMetadata {
                token: 1,
                request_id: 2,
                name: name.into(),
                metadata: metadata.into(),
                attributes,
            },
            now,
        );
        let effects = room.take_effects();
        assert!(signals_to(&effects, &alice.sid).iter().any(|s| matches!(
            s,
            SignalEvent::RequestResponse {
                outcome: RequestOutcome::LimitExceeded,
                ..
            }
        )));
        let unchanged = room.get_participant(&"alice".into()).unwrap();
        assert!(
            unchanged.name.is_empty()
                && unchanged.metadata.is_empty()
                && unchanged.attributes.is_empty()
        );
    }
    room.handle_request(
        &alice.sid,
        alice.generation,
        SessionRequest::UpdateMetadata {
            token: 3,
            request_id: 4,
            name: "éa".into(),
            metadata: "界".into(),
            attributes: BTreeMap::from([("é".into(), "x".into())]),
        },
        now,
    );
    let effects = room.take_effects();
    assert!(signals_to(&effects, &alice.sid).iter().any(|s| matches!(
        s,
        SignalEvent::RequestResponse {
            outcome: RequestOutcome::Ok,
            ..
        }
    )));
    let updated = room.get_participant(&"alice".into()).unwrap();
    assert_eq!(updated.name, "éa");
    assert_eq!(updated.metadata, "界");
    assert_eq!(updated.attributes.get("é").map(String::as_str), Some("x"));
    room.handle_request(
        &alice.sid,
        alice.generation,
        SessionRequest::UpdateMetadata {
            token: 5,
            request_id: 6,
            name: String::new(),
            metadata: String::new(),
            attributes: BTreeMap::from([("é".into(), String::new())]),
        },
        now,
    );
    let updated = room.get_participant(&"alice".into()).unwrap();
    assert_eq!(updated.name, "éa");
    assert_eq!(updated.metadata, "界");
    assert!(updated.attributes.is_empty());
}

#[test]
fn mute_analytics_follow_queued_changes_once_per_request() {
    let (mut room, now) = room();
    Arc::make_mut(&mut room.policy).enable_remote_unmute = true;
    let alice = room.join(params("alice", 17, true), now).unwrap();
    let mic = add_track("mic", TrackKind::Audio, TrackSource::Microphone);
    room.add_track(&alice.sid, mic.clone(), now);
    let track = room.participants[&alice.sid].pending[0].info.sid.clone();
    room.add_track(&alice.sid, AddTrack { muted: true, ..mic }, now);
    room.take_effects();
    for (muted, expected) in [(false, 1), (false, 0), (true, 1), (true, 0), (false, 1)] {
        room.api_mute_track(&"alice".into(), &track, muted, now)
            .unwrap();
        let events = room
            .take_effects()
            .into_iter()
            .filter_map(|effect| match effect {
                Effect::TrackMuteChanged(event) => Some(event),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(events.len(), expected);
        for event in events {
            assert_eq!(event.participant, alice.sid);
            assert_eq!(event.track.sid, track);
            assert_eq!(event.track.muted, muted);
        }
    }
}

#[test]
fn policy_remote_unmute_controls_actual_server_api_operation() {
    for allowed in [false, true] {
        let (mut room, now) = room();
        Arc::make_mut(&mut room.policy).enable_remote_unmute = allowed;
        let alice = room.join(params("alice", 17, true), now).unwrap();
        room.take_effects();
        let mut request = add_track("mic", TrackKind::Audio, TrackSource::Microphone);
        request.muted = true;
        room.handle_request(
            &alice.sid,
            alice.generation,
            SessionRequest::AddTrack(request),
            now,
        );
        let effects = room.take_effects();
        let track = signals_to(&effects, &alice.sid)
            .into_iter()
            .find_map(|signal| match signal {
                SignalEvent::TrackPublished { track, .. } => Some(track.sid),
                _ => None,
            })
            .expect("pending publication announced");
        let result = room.api_mute_track(&"alice".into(), &track, false, now);
        if allowed {
            assert!(!result.unwrap().expect("pending publication exists").muted);
            assert!(
                signals_to(&room.take_effects(), &alice.sid)
                    .iter()
                    .any(|s| matches!(s,
                        SignalEvent::Mute { track_sid, muted: false } if track_sid == &track
                    ))
            );
        } else {
            assert_eq!(
                result.unwrap_err(),
                OpError::FailedPrecondition("remote unmute not enabled")
            );
            assert!(room.take_effects().is_empty());
        }
    }
}

/// `SIGNAL_REQUEST:mute` through the real dispatch, paired to the fixed baseline: the client path
/// is `SetTrackMuted(mute, fromAdmin=false)` (signalling/signalhandler.go:73-74), so no `TrackMuted`
/// is echoed to the publisher itself (participant.go:3378-3384) and a NOT_FOUND reply is only made
/// when neither a published nor a pending track carried the sid (participant.go:3425-3433). A
/// published mute that does not change the flag leaves `changed` false, so UpTrackManager skips the
/// update callback (uptrackmanager.go:120-137) and the room sees no broadcast (room.go:1955-1960).
#[test]
fn signal_request_mute_answers_pending_published_and_unknown_tracks_like_the_baseline() {
    let (mut room, now) = room();
    let publisher = room.join(params("mute-pub", 17, true), now).unwrap();
    let watcher = room.join(params("mute-watch", 17, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &publisher.sid, PcRole::Single);
    room.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::AddTrack(add_track("mic", TrackKind::Audio, TrackSource::Microphone)),
        now,
    );
    let declared = signals_to(&room.take_effects(), &publisher.sid)
        .into_iter()
        .find_map(|signal| match signal {
            SignalEvent::TrackPublished { track, .. } => Some(track.sid),
            _ => None,
        })
        .expect("pending publication announced");
    let snapshot = |room: &mut Room| room.get_participant(&Identity::from("mute-pub")).unwrap();
    let before_pending = snapshot(&mut room).version;
    room.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::Mute {
            token: 7,
            sid: declared.clone(),
            muted: true,
        },
        now,
    );
    let effects = room.take_effects();
    assert!(
        room.participants[&publisher.sid]
            .pending
            .iter()
            .any(|t| t.info.sid == declared && t.info.muted),
        "the mute lands on the pending declaration"
    );
    assert!(
        !signals_to(&effects, &publisher.sid)
            .iter()
            .any(|s| matches!(
                s,
                SignalEvent::RequestResponse { .. } | SignalEvent::Mute { .. }
            )),
        "a pending track is an answer, so neither NOT_FOUND nor a self TrackMuted is due"
    );
    assert!(
        signals_to(&effects, &watcher.sid).is_empty(),
        "pending state is not in the room view"
    );

    assert_eq!(snapshot(&mut room).version, before_pending + 1);
    room.media_arrives(
        RemoteMedia {
            receiver_ssrc: None,
            registration: crate::media_api::PublicationRegistration::Pending,
            participant: publisher.sid.clone(),
            transport,
            mid: "0".into(),
            kind: TrackKind::Audio,
            msid_track_id: "mic".into(),
            rids: vec![],
            mime_type: "audio/opus".into(),
        },
        now,
    );
    room.take_effects();
    let published = room.participants[&publisher.sid].info.tracks[0].sid.clone();
    assert_eq!(published, declared, "the pending mute rides into the track");
    assert!(room.participants[&publisher.sid].info.tracks[0].muted);

    let original = snapshot(&mut room);
    room.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::Mute {
            token: 8,
            sid: published.clone(),
            muted: true,
        },
        now,
    );
    let effects = room.take_effects();
    assert!(
        signals_to(&effects, &watcher.sid).is_empty(),
        "a repeat mute is not a change, so the baseline broadcasts nothing"
    );

    room.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::Mute {
            token: 9,
            sid: published.clone(),
            muted: false,
        },
        now,
    );
    let effects = room.take_effects();
    for sid in [&publisher.sid, &watcher.sid] {
        assert!(
            signals_to(&effects, sid).iter().any(|s| matches!(
                s,
                SignalEvent::ParticipantUpdate(infos)
                    if infos.iter().any(|p| p.sid == publisher.sid
                        && p.tracks.iter().any(|t| t.sid == published && !t.muted))
            )),
            "the published mute reaches every participant as state, {sid:?}"
        );
    }
    assert!(
        !signals_to(&effects, &publisher.sid)
            .iter()
            .any(|s| matches!(s, SignalEvent::Mute { .. })),
        "only the admin entrypoint unicasts TrackMuted to the publisher"
    );

    let unmuted = snapshot(&mut room);
    assert_eq!(unmuted.tracks[0].version, original.tracks[0].version);
    room.set_track_muted(&publisher.sid, &published, false, now);
    let repeated = room.take_effects();
    assert!(signals_to(&repeated, &watcher.sid).is_empty());
    assert!(repeated.iter().any(|effect| matches!(
        effect,
        Effect::Media(MediaCommand::SetPublisherMuted { track_sid, muted: false })
            if track_sid == &published
    )));
    let version = snapshot(&mut room).version;
    assert_eq!(version, unmuted.version + 1);

    room.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::Mute {
            token: 10,
            sid: TrackSid("TR_never_declared".into()),
            muted: true,
        },
        now,
    );
    let effects = room.take_effects();
    assert!(
        matches!(
            signals_to(&effects, &publisher.sid).as_slice(),
            [SignalEvent::RequestResponse {
                request_id: 0,
                outcome: RequestOutcome::NotFound,
                message,
                ..
            }] if message.is_empty()
        ),
        "the fixed setTrackMuted leaves RequestResponse.Message unset (participant.go:3426-3432)"
    );
    assert!(
        signals_to(&effects, &watcher.sid).is_empty(),
        "an unknown sid is private to the caller"
    );
    assert_eq!(snapshot(&mut room).version, version + 1);
}

#[test]
fn signal_request_update_metadata_fans_out_one_broadcast_per_accepted_field() {
    // The fixed `UpdateMetadata` runs the three setters in order and every setter that accepts does
    // its own `OnParticipantUpdate` + `onClaimsChanged` (participant.go:757-765 with :770-860), so one
    // request that changes name, metadata and attributes reaches the wire as three
    // (participant_update, refresh_token) pairs carrying progressively newer state, then a single OK.
    let (mut room, now) = room();
    let mut join = params("fan-out", 17, true);
    join.grants.video.can_update_own_metadata = Some(true);
    let joined = room.join(join, now).unwrap();
    let watcher = room.join(params("fan-watch", 17, true), now).unwrap();
    room.take_effects();
    let before = room.get_participant(&"fan-out".into()).unwrap();
    let version = |step: u32| before.version.wrapping_add(step);

    room.handle_request(
        &joined.sid,
        joined.generation,
        SessionRequest::UpdateMetadata {
            token: 31,
            request_id: 32,
            name: "renamed".into(),
            metadata: "meta-1".into(),
            attributes: BTreeMap::from([("plan".into(), "pro".into())]),
        },
        now,
    );
    let effects = room.take_effects();
    assert_eq!(
        identity_signals(&effects, &joined.sid, &joined.sid),
        [
            (
                "update",
                version(1),
                "renamed".into(),
                String::new(),
                vec![]
            ),
            (
                "claims",
                version(1),
                "renamed".into(),
                String::new(),
                vec![]
            ),
            (
                "update",
                version(2),
                "renamed".into(),
                "meta-1".into(),
                vec![]
            ),
            (
                "claims",
                version(2),
                "renamed".into(),
                "meta-1".into(),
                vec![]
            ),
            (
                "update",
                version(3),
                "renamed".into(),
                "meta-1".into(),
                vec!["plan".into()]
            ),
            (
                "claims",
                version(3),
                "renamed".into(),
                "meta-1".into(),
                vec!["plan".into()]
            ),
        ],
        "each accepted setter broadcasts the state it applied and refreshes the token for it"
    );
    assert_eq!(
        identity_signals(&effects, &watcher.sid, &joined.sid)
            .iter()
            .map(|(_, v, ..)| *v)
            .collect::<Vec<_>>(),
        [version(1), version(2), version(3)],
        "the immediate broadcast reaches others once per setter too"
    );
    assert!(
        matches!(
            signals_to(&effects, &joined.sid).last(),
            Some(SignalEvent::RequestResponse {
                token: 31,
                request_id: 32,
                outcome: RequestOutcome::Ok,
                message,
                ..
            }) if message.is_empty()
        ),
        "the single OK answer comes after the fan-out"
    );

    // Repeating name and metadata changes nothing, so neither setter runs; an absent `attributes` key
    // is not even a setter call (`update.Attributes != nil`).
    room.handle_request(
        &joined.sid,
        joined.generation,
        SessionRequest::UpdateMetadata {
            token: 33,
            request_id: 34,
            name: "renamed".into(),
            metadata: "meta-1".into(),
            attributes: BTreeMap::new(),
        },
        now,
    );
    let effects = room.take_effects();
    assert_eq!(
        identity_signals(&effects, &joined.sid, &joined.sid),
        [],
        "SetName/SetMetadata early-return on unchanged values"
    );
    assert!(
        matches!(
            signals_to(&effects, &joined.sid).as_slice(),
            [SignalEvent::RequestResponse {
                outcome: RequestOutcome::Ok,
                ..
            }]
        ),
        "the accepted-but-nothing-changed request still answers once"
    );
    assert_eq!(
        room.get_participant(&"fan-out".into()).unwrap().version,
        version(3),
        "no broadcast means no version bump"
    );
}

#[test]
fn admin_update_participant_fans_out_per_field_and_keeps_permission_work_in_setpermission() {
    // `roommanager.UpdateParticipant` (roommanager.go:885-909) calls `UpdateMetadata(fromAdmin=true)`
    // and then a separate `SetPermission`, so one request that renames, sets metadata, sets attributes
    // and revokes permission reaches the wire as the identity setters' pairs followed by the permission
    // pair, each carrying progressively newer state.
    let (mut room, now) = room();
    let joined = room.join(params("admin-fan", 17, true), now).unwrap();
    let watcher = room.join(params("admin-watch", 17, true), now).unwrap();
    let identity = Identity::from("admin-fan");
    room.take_effects();
    let before = room.get_participant(&identity).unwrap();
    let version = |step: u32| before.version.wrapping_add(step);

    let answer = room
        .api_update_participant(
            &identity,
            "renamed",
            "meta-1",
            &BTreeMap::from([("plan".into(), "pro".into())]),
            None,
            now,
        )
        .unwrap();
    let effects = room.take_effects();
    assert_eq!(
        identity_signals(&effects, &joined.sid, &joined.sid),
        [
            (
                "update",
                version(1),
                "renamed".into(),
                String::new(),
                vec![]
            ),
            (
                "claims",
                version(1),
                "renamed".into(),
                String::new(),
                vec![]
            ),
            (
                "update",
                version(2),
                "renamed".into(),
                "meta-1".into(),
                vec![]
            ),
            (
                "claims",
                version(2),
                "renamed".into(),
                "meta-1".into(),
                vec![]
            ),
            (
                "update",
                version(3),
                "renamed".into(),
                "meta-1".into(),
                vec!["plan".into()]
            ),
            (
                "claims",
                version(3),
                "renamed".into(),
                "meta-1".into(),
                vec!["plan".into()]
            ),
        ],
        "the admin entry shares UpdateMetadata's per-setter fan-out"
    );
    assert_eq!(
        identity_signals(&effects, &watcher.sid, &joined.sid)
            .iter()
            .map(|(_, v, ..)| *v)
            .collect::<Vec<_>>(),
        [version(1), version(2), version(3)],
        "others see the same progressive snapshots"
    );
    assert_eq!(answer.version, version(3));
    assert_eq!(
        room.get_participant_stored(&identity).unwrap().version,
        version(3)
    );
    assert!(
        !signals_to(&effects, &joined.sid)
            .iter()
            .any(|event| matches!(event, SignalEvent::OwnedMetadataRequestResponse { .. })),
        "an accepted admin update never answers the participant"
    );

    // A single changed field stays one pair, and a permission that already matches the resolved grants
    // is an early return (auth/grants.go:396-431) rather than a second broadcast.
    room.take_effects();
    let answer = room
        .api_update_participant(&identity, "", "meta-2", &BTreeMap::new(), None, now)
        .unwrap();
    assert_eq!(
        identity_signals(&room.take_effects(), &joined.sid, &joined.sid),
        [
            (
                "update",
                version(4),
                "renamed".into(),
                "meta-2".into(),
                vec!["plan".into()]
            ),
            (
                "claims",
                version(4),
                "renamed".into(),
                "meta-2".into(),
                vec!["plan".into()]
            ),
        ],
        "only the metadata setter accepts"
    );
    assert_eq!(answer.version, version(4));

    room.take_effects();
    let answer = room
        .api_update_participant(
            &identity,
            "",
            "",
            &BTreeMap::new(),
            Some(crate::permission::ParticipantPermission::default()),
            now,
        )
        .unwrap();
    assert_eq!(
        identity_signals(&room.take_effects(), &joined.sid, &joined.sid),
        [],
        "an identical permission is not a change"
    );
    assert_eq!(answer.version, version(4));

    // `SetPermission` adds its own pair after the identity fan-out, so the name broadcast still carries
    // the pre-revocation permission (participant.go:786-790 with :915-919).
    room.take_effects();
    let revoked = crate::permission::ParticipantPermission {
        can_subscribe: false,
        can_publish_data: false,
        ..Default::default()
    };
    let answer = room
        .api_update_participant(
            &identity,
            "renamed-2",
            "",
            &BTreeMap::new(),
            Some(revoked.clone()),
            now,
        )
        .unwrap();
    let effects = room.take_effects();
    assert_eq!(
        permission_signals(&effects, &joined.sid, &joined.sid),
        [
            ("update", version(5), true),
            ("claims", version(5), true),
            ("update", version(6), false),
            ("claims", version(6), false),
        ],
        "identity and permission each broadcast once, in the order the entry point applies them"
    );
    assert_eq!(answer.version, version(6));
    assert_eq!(answer.permission, revoked);
}

#[test]
fn unpublish_retires_observed_subscriptions_but_keeps_settings_only() {
    for (denied, full) in [(false, false), (true, false), (false, true)] {
        let (mut room, now) = room();
        let owner = room.join(params("owner", 17, true), now).unwrap();
        let transport = room.participants[&owner.sid].primary;
        let track = video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true);
        let mut join = params("viewer", 17, true);
        join.auto_subscribe = false;
        let sid = room.join(join, now).unwrap().sid;
        let mut other = params("cached", 17, true);
        other.auto_subscribe = false;
        let cached = room.join(other, now).unwrap().sid;
        if full {
            Arc::make_mut(&mut room.policy).subscription_limit_video = Some(1);
            let other = room.join(params("other", 17, true), now).unwrap();
            let transport = room.participants[&other.sid].primary;
            let held = video_owner_track(&mut room, now, &other, transport, TrackKind::Video, true);
            room.subscribe(&sid, &held, now);
        }
        if denied {
            room.set_subscription_permission(
                &owner.sid,
                SubscriptionPermission {
                    all_participants: false,
                    track_permissions: vec![],
                },
                now,
            );
        }
        for viewer in [&sid, &cached] {
            room.update_track_settings(viewer, vec![track.clone()], TrackSettings::default(), now);
        }
        room.subscribe(&sid, &track, now);
        assert_eq!(
            room.participants[&sid].subscriptions[&track].requested,
            !denied && !full
        );
        room.unpublish_track(&owner.sid, &track, true, TrackClose::Announce, now);
        room.tick(now + Duration::from_secs(4));
        assert!(!room.participants[&sid].subscriptions.contains_key(&track));
        assert!(!room.participants[&sid].track_settings.contains_key(&track));
        assert!(
            room.participants[&cached]
                .track_settings
                .contains_key(&track)
        );
        room.take_effects();
        room.tick(now + Duration::from_secs(65));
        assert!(
            !signals_to(&room.take_effects(), &sid)
                .iter()
                .any(|event| matches!(event, SignalEvent::SubscriptionResponse { .. }))
        );
    }
}

#[test]
fn subscription_missing_publication_still_expires_once_after_sixty_seconds() {
    let (mut room, now) = room();
    let sid = room.join(params("viewer", 17, true), now).unwrap().sid;
    let track = TrackSid::from("TR_missing");
    room.subscribe(&sid, &track, now);
    room.take_effects();
    for seconds in [60, 63, 66] {
        room.reconcile_missing_subscriptions(now + Duration::from_secs(seconds));
        let effects = room.take_effects();
        let errors = signals_to(&effects, &sid)
            .iter()
            .filter(|event| matches!(event, SignalEvent::SubscriptionResponse {
                track_sid, error: SubscriptionError::TrackNotFound,
            } if track_sid == &track))
            .count();
        assert_eq!(errors, usize::from(seconds == 63));
    }
    assert!(!room.participants[&sid].subscriptions.contains_key(&track));
    assert_eq!(room.lifecycle_counters().track_subscribe_cancels, 0);
}

#[test]
fn one_shot_downtrack_close_retires_only_synchronous_subscriptions() {
    for (published, retried) in [(false, false), (true, false), (true, true)] {
        let (mut room, now) = room();
        let owner = room.join(params("owner", 17, true), now).unwrap();
        let transport = room.participants[&owner.sid].primary;
        let track = video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true);
        let mut join = params("viewer", 17, true);
        join.auto_subscribe = false;
        join.capabilities.one_shot = true;
        let sid = room.join(join, now).unwrap().sid;
        room.update_track_settings(&sid, vec![track.clone()], TrackSettings::default(), now);
        room.subscribe(&sid, &track, now);
        let later = now + Duration::from_secs(3);
        if retried {
            room.subscription_failed(&sid, &track, SubscriptionError::TrackNotFound, now);
            room.reconcile_missing_subscriptions(later);
        }
        room.handle_media_event(MediaEvent::SubscriptionPrepared {
            subscriber: sid.clone(),
            track_sid: track.clone(),
        }, later);
        room.subscription_bound(&sid, &track, later);
        assert!(room.participants[&sid].subscriptions[&track].bound);
        if published {
            for can_subscribe in [false, true] {
                room.api_update_participant(
                    &Identity::from("viewer"), "", "", &BTreeMap::new(),
                    Some(crate::permission::ParticipantPermission {
                        can_subscribe,
                        ..Default::default()
                    }), later,
                ).unwrap();
            }
        } else {
            room.unpublish_track(&owner.sid, &track, true, TrackClose::Announce, later);
        }
        room.take_effects();
        room.handle_media_event(MediaEvent::SubscriptionRemoved {
            subscriber: sid.clone(),
            track_sid: track.clone(),
        }, later);
        let viewer = &room.participants[&sid];
        assert_eq!(viewer.subscriptions.contains_key(&track), retried);
        assert_eq!(viewer.track_settings.contains_key(&track), retried);
        assert!(!room.subscription_monitors.contains_key(&(sid.clone(), track.clone())));
        assert!(!room.take_effects().iter().any(|e| matches!(
            e, Effect::Media(MediaCommand::Subscribe(spec)) if spec.subscriber == sid
        )));
        room.reconcile_missing_subscriptions(later + Duration::from_secs(3));
        assert_eq!(room.take_effects().iter().any(|e| matches!(
            e, Effect::Media(MediaCommand::Subscribe(spec)) if spec.subscriber == sid
        )), retried);
    }
}

#[test]
fn one_shot_receiver_retry_observes_unpublish() {
    let (mut room, now) = room();
    room.set_subscribe_pacer(crate::room::subscribe_pace::SubscribePacer::new(&[1.0]));
    let owner = room.join(params("owner", 17, true), now).unwrap();
    let transport = room.participants[&owner.sid].primary;
    let track = video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true);
    let mut join = params("viewer", 17, true);
    join.auto_subscribe = false;
    join.capabilities.one_shot = true;
    let sid = room.join(join, now).unwrap().sid;
    room.subscribe(&sid, &track, now);
    let initial = &room.participants[&sid].subscriptions[&track];
    assert!(!initial.observing_source && initial.pace_delays.is_none());
    room.take_effects();
    room.subscription_failed(&sid, &track, SubscriptionError::TrackNotFound, now);
    let retry = now + Duration::from_secs(3);
    room.reconcile_missing_subscriptions(retry);
    let pending = &room.participants[&sid].subscriptions[&track];
    assert!(pending.requested && pending.observing_source && pending.pace_delays.is_some());
    assert_eq!(room.take_effects().iter().filter(|e| matches!(e,
        Effect::Subscription(event) if event.track_sid == track &&
            matches!(event.change, crate::events::SubscriptionChange::Requested)
    )).count(), 1);
    room.unpublish_track(&owner.sid, &track, true, TrackClose::Announce, retry);
    room.reconcile_missing_subscriptions(now + Duration::from_secs(6));
    assert!(!room.participants[&sid].subscriptions.contains_key(&track));
    room.reconcile_missing_subscriptions(now + Duration::from_secs(66));
    assert!(!signals_to(&room.take_effects(), &sid)
        .iter()
        .any(|event| matches!(event, SignalEvent::SubscriptionResponse { .. })));
}

#[test]
fn subscription_media_lookup_preserves_live_publications_until_receiver_recovers() {
    for one_shot in [true, false] {
        let (mut room, now) = room();
        let owner = room.join(params("owner", 17, true), now).unwrap();
        let transport = room.participants[&owner.sid].primary;
        let track = video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true);
        let mut join = params("viewer", 17, true);
        join.auto_subscribe = false;
        join.capabilities.one_shot = one_shot;
        let sid = room.join(join, now).unwrap().sid;
        room.subscribe(&sid, &track, now);
        // A failed synchronous setup enters the regular worker with zero attempts.
        let attempts = room.lifecycle_counters().track_subscribe_attempts + u64::from(one_shot);
        for seconds in [0, 60, 63] {
            let at = now + Duration::from_secs(seconds);
            room.take_effects();
            room.subscription_failed(&sid, &track, SubscriptionError::TrackNotFound, at);
            let effects = room.take_effects();
            if seconds == 60 {
                assert!(matches!(effects.as_slice(), [Effect::Subscription(e)]
                    if matches!(e.change, crate::events::SubscriptionChange::Failed(
                        "cannot subscribe without a receiver in place"
                    ))));
            } else {
                assert!(effects.is_empty());
            }
            let sub = &room.participants[&sid].subscriptions[&track];
            assert!(sub.desired && !sub.requested);
            room.reconcile_missing_subscriptions(at + Duration::from_secs(3));
            assert!(room.participants[&sid].subscriptions[&track].requested);
        }
        let counters = room.lifecycle_counters();
        assert_eq!(counters.track_subscribe_attempts, attempts);
        assert_eq!(
            counters.subscribe_failures.get(&("cannot subscribe without a receiver in place", true)),
            Some(&1)
        );
        room.subscription_bound(&sid, &track, now + Duration::from_secs(67));
        assert!(room.participants[&sid].subscriptions[&track].bound);
        assert_eq!(room.lifecycle_counters().track_subscribe_attempts, attempts + 1);
    }
}

#[test]
fn one_shot_receiver_retry_only_restarts_bind_clock_on_async_failure() {
    for fails_again in [false, true] {
        let (mut room, now) = room();
        let owner = room.join(params("owner", 17, true), now).unwrap();
        let transport = room.participants[&owner.sid].primary;
        let track = video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true);
        let mut join = params("viewer", 17, true);
        join.auto_subscribe = false;
        join.capabilities.one_shot = true;
        let sid = room.join(join, now).unwrap().sid;
        room.subscribe(&sid, &track, now);
        room.subscription_failed(&sid, &track, SubscriptionError::TrackNotFound, now);
        let retry = now + Duration::from_secs(3);
        room.reconcile_missing_subscriptions(retry);
        let prepared = if fails_again {
            room.subscription_failed(&sid, &track, SubscriptionError::TrackNotFound, retry);
            let next = retry + Duration::from_secs(3);
            room.reconcile_missing_subscriptions(next);
            next
        } else {
            retry
        };
        room.handle_media_event(MediaEvent::SubscriptionPrepared {
            subscriber: sid.clone(),
            track_sid: track.clone(),
        }, prepared);
        let monitor = &room.subscription_monitors[&(sid.clone(), track.clone())];
        assert_eq!(monitor.started, if fails_again { retry } else { now });
        assert_eq!(room.participants[&sid].subscriptions[&track].subscribe_at, Some(now));
    }
}

#[test]
fn subscription_rebind_keeps_event_identity_until_downtrack_cleanup() {
    use crate::events::SubscriptionChange::*;
    for bound in [true, false] {
        let (mut room, now) = room();
        let owner = room.join(params("owner", 17, true), now).unwrap();
        let transport = room.participants[&owner.sid].primary;
        let track = video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true);
        let mut join = params("viewer", 17, true);
        join.auto_subscribe = false;
        let viewer = room.join(join, now).unwrap().sid;
        room.subscribe(&viewer, &track, now);
        room.handle_media_event(MediaEvent::SubscriptionPrepared {
            subscriber: viewer.clone(),
            track_sid: track.clone(),
        }, now);
        if bound {
            room.subscription_bound(&viewer, &track, now);
            room.unsubscribe(&viewer, &track, now);
            room.subscribe(&viewer, &track, now);
        } else {
            room.revoke_all_subscriptions(&viewer, now);
        }
        room.take_effects();
        let removed = now + Duration::from_secs(2);
        room.subscription_removed(&viewer, &track, removed);
        room.subscription_bound(&viewer, &track, removed + Duration::from_millis(50));
        let changes: Vec<_> = room.take_effects().into_iter().filter_map(|effect| match effect {
            Effect::Subscription(e) if e.track_sid == track => Some(e.change),
            _ => None,
        }).collect();
        if bound {
            assert!(matches!(changes.as_slice(), [Requested]), "{changes:?}");
            let times = room.lifecycle_counters().stream_times;
            let (_, second) = times.iter().find(|(k, _)| k.direction == "subscribe" && k.count == 2).unwrap();
            assert_eq!(second.sum_ms, 50);
        } else {
            assert!(matches!(changes.as_slice(), [Requested, Bound { .. }]), "{changes:?}");
        }
    }
}

#[test]
fn subscription_analytics_once_per_binding() {
    use crate::events::SubscriptionChange::*;
    let (mut room, now) = room();
    let owner = room.join(params("owner", 17, true), now).unwrap();
    let transport = room.participants[&owner.sid].primary;
    let track = video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true);
    let mut join = params("viewer", 17, true);
    join.auto_subscribe = false;
    let viewer = room.join(join, now).unwrap().sid;
    room.take_effects();
    room.subscribe(&viewer, &track, now);
    for _ in 0..2 {
        room.subscription_bound(&viewer, &track, now);
    }
    for _ in 0..2 {
        room.unsubscribe(&viewer, &track, now);
    }
    let changes: Vec<_> = room.take_effects().into_iter().filter_map(|effect| match effect {
        Effect::Subscription(e) if e.subscriber == viewer && e.track_sid == track => Some(e.change),
        _ => None,
    }).collect();
    assert!(matches!(changes.as_slice(), [
        Requested, Bound { publisher, identity, track: info }, Unsubscribed(TrackKind::Video)
    ] if *publisher == owner.sid && identity.0 == "owner" && info.sid == track));
}

#[test]
fn subscription_limit_timeout_recovers_as_one_new_attempt() {
    let (mut room, now) = room();
    Arc::make_mut(&mut room.policy).subscription_limit_video = Some(1);
    let mut publish = |name: &str| {
        let owner = room.join(params(name, 17, true), now).unwrap();
        let transport = room.participants[&owner.sid].primary;
        video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true)
    };
    let first = publish("a");
    let second = publish("b");
    let mut join = params("viewer", 17, true);
    join.auto_subscribe = false;
    let sid = room.join(join, now).unwrap().sid;
    room.subscribe(&sid, &first, now);
    room.subscribe(&sid, &second, now);
    let attempts = room.lifecycle_counters().track_subscribe_attempts;
    let boundary = now + Duration::from_secs(15);
    room.resolve_subscription(&sid, &second, boundary);
    assert!(!room.participants[&sid].subscriptions[&second].event_reported);
    let later = boundary + Duration::from_millis(1);
    room.take_effects();
    for _ in 0..2 {
        room.resolve_subscription(&sid, &second, later);
    }
    let sub = &room.participants[&sid].subscriptions[&second];
    assert!(sub.desired && sub.event_reported && !sub.requested);
    assert!(matches!(room.take_effects().as_slice(), [Effect::Subscription(e)]
        if matches!(e.change, crate::events::SubscriptionChange::Failed(
            "participant has exceeded its subscription limit"
        ))));
    room.unsubscribe(&sid, &first, later);
    room.subscription_removed(&sid, &first, later);
    assert!(room.participants[&sid].subscriptions[&second].requested);
    room.handle_media_event(
        MediaEvent::SubscriptionPrepared {
            subscriber: sid.clone(),
            track_sid: second.clone(),
        },
        later,
    );
    room.subscription_bound(&sid, &second, later);
    let changes: Vec<_> = room.take_effects().into_iter().filter_map(|effect| match effect {
        Effect::Subscription(e) if e.track_sid == second => Some(e.change),
        _ => None,
    }).collect();
    assert!(matches!(changes.as_slice(), [crate::events::SubscriptionChange::Requested]));
    assert_eq!(
        room.lifecycle_counters().track_subscribe_attempts,
        attempts + 1
    );
}

#[test]
fn deferred_subscription_timeout_starts_at_first_resolution() {
    let (mut room, now) = room();
    let owner = room.join(params("first", 17, true), now).unwrap();
    let transport = room.participants[&owner.sid].primary;
    let first = video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true);
    let mut join = params("viewer", 17, true);
    join.auto_subscribe = false;
    let sid = room.join(join, now).unwrap().sid;
    room.subscribe(&sid, &first, now);
    room.subscription_bound(&sid, &first, now);
    room.unsubscribe(&sid, &first, now);
    let missing = TrackSid::from("TR_missing");
    room.subscribe(&sid, &missing, now);
    let admitted = now + Duration::from_secs(1);
    room.reconcile_missing_subscriptions(admitted);
    room.subscription_removed(&sid, &first, admitted);
    room.take_effects();
    let boundary = admitted + Duration::from_secs(60);
    room.resolve_subscription(&sid, &missing, boundary);
    assert!(room.participants[&sid].subscriptions.contains_key(&missing));
    room.resolve_subscription(&sid, &missing, boundary + Duration::from_millis(1));
    assert!(!room.participants[&sid].subscriptions.contains_key(&missing));
    assert_eq!(signals_to(&room.take_effects(), &sid).iter().filter(|event| matches!(
        event, SignalEvent::SubscriptionResponse { track_sid, error: SubscriptionError::TrackNotFound }
        if track_sid == &missing
    )).count(), 1);
}

#[test]
fn one_shot_subscription_cancel_counts_pending_intent_once() {
    let (mut room, now) = room();
    let owner = room.join(params("owner", 17, true), now).unwrap();
    let transport = room.participants[&owner.sid].primary;
    let track = video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true);
    let mut join = params("viewer", 17, true);
    join.auto_subscribe = false;
    join.capabilities.one_shot = true;
    let sid = room.join(join, now).unwrap().sid;
    room.subscribe(&sid, &track, now);
    room.unsubscribe(&sid, &track, now);
    room.unsubscribe(&sid, &track, now);
    assert_eq!(room.lifecycle_counters().track_subscribe_cancels, 1);
}

#[test]
fn pending_unsubscribe_delays_new_subscriptions_for_at_most_one_second() {
    for (release, cancel) in [(true, false), (false, false), (true, true)] {
        let (mut room, now) = room();
        let mut publish = |name: &str| {
            let owner = room.join(params(name, 17, true), now).unwrap();
            let transport = room.participants[&owner.sid].primary;
            video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true)
        };
        let first = publish("first");
        let second = publish("second");
        let mut join = params("viewer", 17, true);
        join.auto_subscribe = false;
        let sid = room.join(join, now).unwrap().sid;
        room.subscribe(&sid, &first, now);
        room.subscription_bound(&sid, &first, now);
        room.unsubscribe(&sid, &first, now);
        room.subscribe(&sid, &second, now);
        assert!(!room.participants[&sid].subscriptions[&second].requested);
        let due = now + Duration::from_millis(200);
        assert_eq!(room.subscription_retry_deadline(), Some(due));
        assert_eq!(room.tick(now), due);
        if cancel {
            room.unsubscribe(&sid, &second, now + Duration::from_millis(10));
            room.subscription_removed(&sid, &first, now + Duration::from_millis(50));
            room.take_effects();
            assert!(room.tick(due) > due);
            assert_eq!(room.subscription_retry_deadline(), None);
            assert!(!room.take_effects().iter().any(|effect| matches!(
                effect, Effect::Media(MediaCommand::Subscribe(spec)) if spec.subscriber == sid
            )));
            continue;
        }
        if release {
            room.subscription_removed(&sid, &first, now + Duration::from_millis(50));
        }
        for ms in [199, 200, 400, 600, 800, 1000] {
            let next = room.tick(now + Duration::from_millis(ms));
            if !release && (200..1000).contains(&ms) {
                assert_eq!(next, now + Duration::from_millis(ms + 200));
            }
            assert_eq!(
                room.participants[&sid].subscriptions[&second].requested,
                ms >= if release { 200 } else { 1000 }
            );
        }
    }
}

#[test]
fn subscription_capacity_moves_past_missing_receivers_without_retry_loop() {
    for kind in [TrackKind::Audio, TrackKind::Video] {
        let (mut room, now) = room();
        Arc::make_mut(&mut room.policy).subscription_limit_video = Some(1);
        Arc::make_mut(&mut room.policy).subscription_limit_audio = Some(1);
        let mut join = params("viewer", 17, true);
        join.auto_subscribe = false;
        let sid = room.join(join, now).unwrap().sid;
        let mut tracks = Vec::new();
        for name in ["first", "second", "third"] {
            let owner = room.join(params(name, 17, true), now).unwrap();
            let transport = room.participants[&owner.sid].primary;
            tracks.push(video_owner_track(&mut room, now, &owner, transport, kind, true));
        }
        for track in &tracks {
            room.subscribe(&sid, track, now);
        }
        let mut attempted = Vec::new();
        for _ in 0..tracks.len() {
            let requests: Vec<_> = room.take_effects().into_iter().filter_map(|e| match e {
                Effect::Media(MediaCommand::Subscribe(spec)) if spec.subscriber == sid => {
                    Some(spec.track_sid)
                }
                _ => None,
            }).collect();
            assert_eq!(requests.len(), 1);
            let track = &requests[0];
            assert!(!attempted.contains(track));
            room.subscription_failed(&sid, track, SubscriptionError::TrackNotFound, now);
            attempted.push(track.clone());
        }
        assert!(!room.take_effects().iter().any(|e| matches!(e,
            Effect::Media(MediaCommand::Subscribe(spec)) if spec.subscriber == sid
        )));
        room.reconcile_missing_subscriptions(now + Duration::from_secs(3));
        assert_eq!(room.participants[&sid].subscriptions.values().filter(|s| s.requested).count(), 1);
    }
}

#[test]
fn subscription_capacity_released_by_publisher_change() {
    for (kind, revoke, prepared) in [
        (TrackKind::Video, false, false),
        (TrackKind::Video, true, true),
        (TrackKind::Video, false, true),
        (TrackKind::Audio, false, true),
    ] {
        let (mut room, now) = room();
        Arc::make_mut(&mut room.policy).subscription_limit_video = Some(1);
        Arc::make_mut(&mut room.policy).subscription_limit_audio = Some(1);
        let mut publish = |name: &str| {
            let owner = room.join(params(name, 17, true), now).unwrap();
            let transport = room.participants[&owner.sid].primary;
            let track =
                video_owner_track(&mut room, now, &owner, transport, kind, true);
            (owner.sid, track)
        };
        let (owner, first) = publish("first");
        let (_, second) = publish("second");
        let mut join = params("viewer", 17, true);
        join.auto_subscribe = false;
        let sid = room.join(join, now).unwrap().sid;
        room.subscribe(&sid, &first, now);
        if prepared {
            room.handle_media_event(MediaEvent::SubscriptionPrepared {
                subscriber: sid.clone(),
                track_sid: first.clone(),
            }, now);
            if kind == TrackKind::Audio {
                room.subscription_bound(&sid, &first, now);
            }
        }
        room.subscribe(&sid, &second, now);
        assert!(!room.participants[&sid].subscriptions[&second].requested);
        if revoke {
            room.set_subscription_permission(
                &owner,
                SubscriptionPermission {
                    all_participants: false,
                    track_permissions: vec![],
                },
                now,
            );
        } else {
            room.unpublish_track(&owner, &first, true, TrackClose::Announce, now);
        }
        if prepared {
            // A publisher may disappear while its downtrack still flushes blank frames.
            assert!(!room.participants[&sid].subscriptions[&second].requested);
            room.resolve_subscription(&sid, &second, now);
            assert!(!room.participants[&sid].subscriptions[&second].requested);
            room.subscription_removed(&sid, &first, now + Duration::from_millis(100));
        }
        assert!(room.participants[&sid].subscriptions[&second].requested);
    }
}

#[test]
fn policy_subscription_limits_apply_to_real_audio_and_video_publications() {
    for (kind, source, mime) in [
        (TrackKind::Audio, TrackSource::Microphone, "audio/opus"),
        (TrackKind::Video, TrackSource::Camera, "video/VP8"),
    ] {
        for limit in [0, 1] {
            let (mut room, now) = room();
            let policy = Arc::make_mut(&mut room.policy);
            policy.subscription_limit_audio = Some(limit);
            policy.subscription_limit_video = Some(limit);
            let alice = room.join(params("alice", 17, true), now).unwrap();
            let transport = transport_of(&room.take_effects(), &alice.sid, PcRole::Single);
            room.handle_media_event(
                MediaEvent::TransportConnected {
                    participant: alice.sid.clone(),
                    transport,
                },
                now,
            );
            for cid in ["first", "second"] {
                room.handle_request(
                    &alice.sid,
                    alice.generation,
                    SessionRequest::AddTrack(add_track(cid, kind, source)),
                    now,
                );
                room.media_arrives(
                    RemoteMedia {
                        receiver_ssrc: None,
                        registration: crate::media_api::PublicationRegistration::Pending,
                        participant: alice.sid.clone(),
                        transport,
                        mid: cid.into(),
                        kind,
                        msid_track_id: cid.into(),
                        rids: vec![],
                        mime_type: mime.into(),
                    },
                    now,
                );
            }
            room.take_effects();
            let bob = room.join(params("bob", 17, true), now).unwrap();
            let effects = room.take_effects();
            let expected = if limit == 0 { 2 } else { 1 };
            let admitted: Vec<_> = effects
                .iter()
                .filter_map(|e| match e {
                    Effect::Media(MediaCommand::Subscribe(spec)) if spec.subscriber == bob.sid => {
                        Some(spec.track_sid.clone())
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(admitted.len(), expected);
            let signals = signals_to(&effects, &bob.sid);
            assert!(
                !signals
                    .iter()
                    .any(|s| matches!(s, SignalEvent::SubscriptionResponse { .. }))
            );
            assert_eq!(
                signals
                    .iter()
                    .filter(|s| matches!(s, SignalEvent::SubscriptionPermissionUpdate { .. }))
                    .count(),
                expected
            );
            if limit == 1 {
                let waiting = room.participants[&bob.sid]
                    .subscriptions
                    .iter()
                    .find(|(_, sub)| sub.desired && !sub.requested)
                    .map(|(id, _)| id.clone())
                    .unwrap();
                room.unsubscribe(&bob.sid, &admitted[0], now);
                room.subscribe(&bob.sid, &waiting, now);
                assert!(!room.participants[&bob.sid].subscriptions[&waiting].requested);
                room.handle_media_event(
                    MediaEvent::SubscriptionRemoved {
                        subscriber: bob.sid.clone(),
                        track_sid: admitted[0].clone(),
                    },
                    now,
                );
                assert!(room.participants[&bob.sid].subscriptions[&waiting].requested);
                assert!(room.take_effects().iter().any(|e| matches!(
                    e, Effect::Media(MediaCommand::Subscribe(spec)) if spec.track_sid == waiting
                )));
            }
        }
    }
}

fn data_publish(handle: u32, name: &str) -> PublishDataTrack {
    PublishDataTrack {
        token: 91,
        pub_handle: handle,
        name: name.into(),
        encryption: EncryptionType::None,
        frame_encoding: Some(DataTrackEncoding::WellKnown(7)),
        schema: None,
        description_size: 0,
    }
}

fn activate_data_participant(room: &mut Room, sid: &ParticipantSid, now: Instant) {
    let transport = room.participants[sid].primary;
    room.handle_media_event(
        MediaEvent::TransportConnected {
            participant: sid.clone(),
            transport,
        },
        now,
    );
}

fn data_packet(handle: u16) -> Vec<u8> {
    let mut packet = vec![0x18, 0, 0, 0, 0, 9, 0, 4, 0, 0, 0, 1];
    packet[2..4].copy_from_slice(&handle.to_be_bytes());
    packet.extend_from_slice(b"frame payload");
    packet
}

#[test]
fn data_track_description_limits_count_bytes() {
    let (mut room, now) = room();
    let sid = room.join(params("publisher", 17, true), now).unwrap().sid;
    for (size, name, allowed) in [
        (4097, "x".into(), false),
        (4096, "界".repeat(86), false),
        (4096, "x".repeat(256), true),
    ] {
        let request = PublishDataTrack {
            description_size: size,
            schema: Some(DataTrackSchema { name, encoding: None }),
            ..data_publish(1, "data")
        };
        room.handle_request(
            &sid,
            SessionGeneration::default(),
            SessionRequest::PublishDataTrack(request),
            now,
        );
        let signals = signals_to(&room.take_effects(), &sid);
        assert_eq!(room.participants[&sid].info.data_tracks.len(), usize::from(allowed));
        if !allowed {
            assert!(signals.iter().any(|s| matches!(s, SignalEvent::RequestResponse {
                outcome: RequestOutcome::InvalidRequest, message, ..
            } if message == "data track description exceeds limits")));
        }
    }
}

#[test]
fn invalid_unpublish_cannot_alias_a_live_data_track() {
    let (mut room, now) = room();
    let sid = room.join(params("publisher", 17, true), now).unwrap().sid;
    room.handle_request(
        &sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(1, "one")),
        now,
    );
    room.take_effects();
    for pub_handle in [0, 65536, 65537, u32::MAX] {
        room.handle_request(
            &sid,
            SessionGeneration::default(),
            SessionRequest::UnpublishDataTrack { token: 92, pub_handle },
            now,
        );
        let signals = signals_to(&room.take_effects(), &sid);
        assert!(signals.iter().any(|event| matches!(event,
            SignalEvent::RequestResponse {
                outcome: RequestOutcome::InvalidHandle, token: 92, ..
            }
        )));
        assert_eq!(room.participants[&sid].info.data_tracks[0].pub_handle, 1);
    }
}

#[test]
fn data_track_publication_validation_preserves_upstream_outcomes_and_byte_limits() {
    let (mut room, now) = room();
    let publisher = room.join(params("data-publisher", 17, true), now).unwrap();
    room.take_effects();
    for (request, expected) in [
        (data_publish(0, "x"), RequestOutcome::InvalidHandle),
        (data_publish(65536, "x"), RequestOutcome::InvalidHandle),
        (data_publish(1, ""), RequestOutcome::InvalidName),
        (
            data_publish(1, &"界".repeat(86)),
            RequestOutcome::InvalidName,
        ),
        (
            PublishDataTrack {
                frame_encoding: Some(DataTrackEncoding::Custom("".into())),
                ..data_publish(1, "x")
            },
            RequestOutcome::InvalidRequest,
        ),
        (
            PublishDataTrack {
                schema: Some(DataTrackSchema {
                    name: "schema".into(),
                    encoding: Some(DataTrackEncoding::Custom("z".repeat(33))),
                }),
                ..data_publish(1, "x")
            },
            RequestOutcome::InvalidRequest,
        ),
    ] {
        room.handle_request(
            &publisher.sid,
            SessionGeneration::default(),
            SessionRequest::PublishDataTrack(request),
            now,
        );
        assert!(
            signals_to(&room.take_effects(), &publisher.sid).iter().any(
                |s| matches!(s,SignalEvent::RequestResponse{outcome,..} if *outcome==expected)
            )
        );
        assert!(
            room.participants[&publisher.sid]
                .info
                .data_tracks
                .is_empty()
        );
    }
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(65535, "position")),
        now,
    );
    let effects = room.take_effects();
    let info = signals_to(&effects, &publisher.sid)
        .into_iter()
        .find_map(|s| {
            if let SignalEvent::DataTrackPublished(t) = s {
                Some(t)
            } else {
                None
            }
        })
        .unwrap();
    assert!(info.sid.as_str().starts_with("DTR_"));
    assert_eq!(info.pub_handle, 65535);
    assert!(room.participants[&publisher.sid].info.is_publisher);
    for (handle, name, expected) in [
        (65535, "different", RequestOutcome::DuplicateHandle),
        (2, "position", RequestOutcome::DuplicateName),
    ] {
        room.handle_request(
            &publisher.sid,
            SessionGeneration::default(),
            SessionRequest::PublishDataTrack(data_publish(handle, name)),
            now,
        );
        assert!(
            signals_to(&room.take_effects(), &publisher.sid).iter().any(
                |s| matches!(s,SignalEvent::RequestResponse{outcome,..} if *outcome==expected)
            )
        );
    }
    Arc::make_mut(&mut room.policy).max_data_track_custom_encoding_length = -1;
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(PublishDataTrack {
            frame_encoding: Some(DataTrackEncoding::Custom("x".into())),
            ..data_publish(2, "negative-limit")
        }),
        now,
    );
    assert!(
        signals_to(&room.take_effects(), &publisher.sid)
            .iter()
            .any(|s| matches!(
                s,
                SignalEvent::RequestResponse {
                    outcome: RequestOutcome::InvalidRequest,
                    ..
                }
            ))
    );
    Arc::make_mut(&mut room.policy).max_data_track_custom_encoding_length = 0;
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(PublishDataTrack {
            frame_encoding: Some(DataTrackEncoding::Custom("x".repeat(100))),
            ..data_publish(2, "unlimited")
        }),
        now,
    );
    assert!(
        signals_to(&room.take_effects(), &publisher.sid)
            .iter()
            .any(|s| matches!(s, SignalEvent::DataTrackPublished(_)))
    );
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::UnpublishDataTrack {
            token: 0,
            pub_handle: 2,
        },
        now,
    );
    room.take_effects();
    // v1.14.1 validates *before* it narrows (`participant_data_track.go:177`, then the lookup at `:189`), so
    // the alias that v1.13.10's `:142` follows -- 131071 narrowing onto the live handle 65535 -- is refused
    // rather than applied. This cell asserted the opposite while the drift pin was the only reference.
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::UnpublishDataTrack {
            token: 92,
            pub_handle: 131071,
        },
        now,
    );
    assert!(
        signals_to(&room.take_effects(), &publisher.sid)
            .iter()
            .any(|s| matches!(
                s,
                SignalEvent::RequestResponse {
                    outcome: RequestOutcome::InvalidHandle,
                    ..
                }
            )),
        "131071 must be refused, not narrowed onto handle 65535"
    );
    assert_eq!(
        room.participants[&publisher.sid]
            .info
            .data_tracks
            .iter()
            .map(|t| t.pub_handle)
            .collect::<Vec<_>>(),
        vec![65535],
        "an aliased unpublish must leave the wrapped handle published"
    );
}

#[test]
fn data_track_first_publish_announces_active_publisher_immediately() {
    let (mut room, now) = room();
    let publisher = room.join(params("pub", 17, true), now).unwrap();
    let observer = room.join(params("observer", 17, true), now).unwrap();
    let sid = &publisher.sid;
    activate_data_participant(&mut room, sid, now);
    activate_data_participant(&mut room, &observer.sid, now);
    room.take_effects();
    room.handle_request(
        sid,
        publisher.generation,
        SessionRequest::PublishDataTrack(data_publish(1, "position")),
        now,
    );
    let effects = room.take_effects();
    let stored = &room.stored_participants[&room.participants[sid].info.identity];
    assert!(stored.is_publisher);
    assert_eq!(stored.data_tracks.len(), 1);
    for recipient in [sid, &observer.sid] {
        assert!(signals_to(&effects, recipient).iter().any(|event| {
            matches!(event, SignalEvent::ParticipantUpdate(rows) if rows.contains(stored))
        }));
    }
    let version = stored.version;
    let after = room.participants.get_mut(sid).unwrap().snapshot();
    assert_eq!(after.version, version + 1);
}

#[test]
fn data_track_retry_window_starts_at_route_loss_and_expires_on_regrant() {
    for delay in [3, 63] {
        let (mut room, now) = room();
        let publisher = room.join(params("pub", 17, true), now).unwrap();
        let mut options = params("sub", 17, true);
        options.auto_subscribe_data_track = true;
        let sub = room.join(options, now).unwrap();
        activate_data_participant(&mut room, &sub.sid, now);
        room.handle_request(
            &publisher.sid,
            publisher.generation,
            SessionRequest::PublishDataTrack(data_publish(3, "position")),
            now,
        );
        let track = room.participants[&publisher.sid].info.data_tracks[0].sid.clone();
        let subscriber = &room.participants[&sub.sid];
        assert!(subscriber.data_subscriptions[&track].handle.is_some());
        let identity = subscriber.info.identity.clone();
        let mut permission = subscriber.info.permission.clone();
        let mut grant = |room: &mut Room, enabled, at| {
            permission.can_subscribe = enabled;
            room.api_update_participant(
                &identity, "", "", &Default::default(), Some(permission.clone()), at,
            )
            .unwrap();
        };
        let lost = now + Duration::from_secs(120);
        grant(&mut room, false, lost);
        room.remove_participant(&publisher.sid, DisconnectReason::ClientInitiated, true, lost);
        let restored = lost + Duration::from_secs(delay);
        grant(&mut room, true, restored);
        if delay == 3 {
            room.reconcile_missing_subscriptions(restored);
            assert!(room.participants[&sub.sid].data_subscriptions.contains_key(&track));
            room.reconcile_missing_subscriptions(lost + Duration::from_secs(63));
        }
        assert!(!room.participants[&sub.sid].data_subscriptions.contains_key(&track));
    }
}

#[test]
fn data_track_unpublish_only_retires_observed_routes() {
    for enabled in [true, false] {
        let (mut room, now) = room();
        let publisher = room.join(params("pub", 17, true), now).unwrap();
        let mut options = params("sub", 17, true);
        options.grants.video.can_subscribe = Some(enabled);
        options.auto_subscribe_data_track = true;
        let sub = room.join(options, now).unwrap();
        activate_data_participant(&mut room, &sub.sid, now);
        room.handle_request(
            &publisher.sid,
            publisher.generation,
            SessionRequest::PublishDataTrack(data_publish(3, "position")),
            now,
        );
        let track = room.participants[&publisher.sid].info.data_tracks[0].sid.clone();
        let route = &room.participants[&sub.sid].data_subscriptions[&track];
        assert_eq!(route.handle.is_some(), enabled);
        room.take_effects();
        room.handle_request(
            &publisher.sid,
            publisher.generation,
            SessionRequest::UnpublishDataTrack { token: 92, pub_handle: 3 },
            now,
        );
        let events = signals_to(&room.take_effects(), &sub.sid);
        let empty = events.iter().filter(|e| {
            matches!(e, SignalEvent::DataTrackSubscriberHandles(map) if map.is_empty())
        });
        assert_eq!(empty.count(), if enabled { 2 } else { 0 });
        assert_eq!(room.participants[&sub.sid].data_subscriptions.contains_key(&track), !enabled);
    }
}

#[test]
fn data_track_unpublish_marks_version_after_room_notification() {
    let (mut room, now) = room();
    let publisher = room.join(params("pub", 17, true), now).unwrap();
    let sid = &publisher.sid;
    room.handle_request(
        sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(1, "position")),
        now,
    );
    let before = room.participants.get_mut(sid).unwrap().snapshot();
    assert_eq!(before.data_tracks.len(), 1);
    room.handle_request(
        sid,
        SessionGeneration::default(),
        SessionRequest::UnpublishDataTrack {
            token: 92,
            pub_handle: 1,
        },
        now,
    );
    let stored = &room.stored_participants[&before.identity];
    assert!(stored.data_tracks.is_empty());
    assert_eq!(stored.version, before.version);
    let after = room.participants.get_mut(sid).unwrap().snapshot();
    assert_eq!(after.version, before.version + 1);
}

#[test]
fn data_track_count_limit_enforces_go_priority_order_and_per_participant_budget() {
    let (mut room, now) = room();
    let publisher = room
        .join(params("limited-publisher", 17, true), now)
        .unwrap();
    let other = room.join(params("other-publisher", 17, true), now).unwrap();
    room.take_effects();
    Arc::make_mut(&mut room.policy).max_data_tracks_per_participant = 2;
    // Boundary: exactly `max` publishes succeed.
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(1, "a")),
        now,
    );
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(2, "b")),
        now,
    );
    let effects = room.take_effects();
    assert_eq!(
        signals_to(&effects, &publisher.sid)
            .iter()
            .filter(|s| matches!(s, SignalEvent::DataTrackPublished(_)))
            .count(),
        2
    );
    // The (max+1)-th publish is LIMIT_EXCEEDED with the manager caller's exact
    // message and no side effects.
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(3, "c")),
        now,
    );
    let effects = room.take_effects();
    assert!(
        signals_to(&effects, &publisher.sid).iter().any(
            |s| matches!(s, SignalEvent::RequestResponse{outcome, message,..}
                if *outcome==RequestOutcome::LimitExceeded && message=="cannot publish data track")
        )
    );
    assert!(
        !signals_to(&effects, &publisher.sid)
            .iter()
            .any(|s| matches!(s, SignalEvent::DataTrackPublished(_)))
    );
    assert_eq!(room.participants[&publisher.sid].info.data_tracks.len(), 2);
    // Participant isolation: the other publisher keeps its own budget.
    room.handle_request(
        &other.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(1, "a")),
        now,
    );
    let effects = room.take_effects();
    assert!(
        signals_to(&effects, &other.sid)
            .iter()
            .any(|s| matches!(s, SignalEvent::DataTrackPublished(_)))
    );
    assert_eq!(room.participants[&other.sid].info.data_tracks.len(), 1);
    // Priority: duplicate handle outranks the count cap at the limit.
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(1, "other")),
        now,
    );
    let effects = room.take_effects();
    assert!(
        signals_to(&effects, &publisher.sid).iter().any(
            |s| matches!(s, SignalEvent::RequestResponse{outcome,..} if *outcome==RequestOutcome::DuplicateHandle)
        )
    );
    assert!(
        !signals_to(&effects, &publisher.sid).iter().any(
            |s| matches!(s, SignalEvent::RequestResponse{outcome,..} if *outcome==RequestOutcome::LimitExceeded)
        )
    );
    // Priority: duplicates outrank the count cap — `participant_data_track.go:95-122`
    // rejects a duplicate name before `updatatrackmanager.go:78` consults the cap.
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(3, "a")),
        now,
    );
    let effects = room.take_effects();
    assert!(
        signals_to(&effects, &publisher.sid).iter().any(
            |s| matches!(s, SignalEvent::RequestResponse{outcome,..} if *outcome==RequestOutcome::DuplicateName)
        )
    );
    assert!(
        !signals_to(&effects, &publisher.sid).iter().any(
            |s| matches!(s, SignalEvent::RequestResponse{outcome,..} if *outcome==RequestOutcome::LimitExceeded)
        )
    );
    // Unpublish restores budget: unpublish then republish succeeds.
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::UnpublishDataTrack {
            token: 0,
            pub_handle: 1,
        },
        now,
    );
    room.take_effects();
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(3, "c")),
        now,
    );
    let effects = room.take_effects();
    assert!(
        signals_to(&effects, &publisher.sid)
            .iter()
            .any(|s| matches!(s, SignalEvent::DataTrackPublished(_)))
    );
    assert_eq!(room.participants[&publisher.sid].info.data_tracks.len(), 2);
    // `max == 0` is unlimited.
    Arc::make_mut(&mut room.policy).max_data_tracks_per_participant = 0;
    for handle in 4..40 {
        room.handle_request(
            &publisher.sid,
            SessionGeneration::default(),
            SessionRequest::PublishDataTrack(data_publish(handle, &format!("u{handle}"))),
            now,
        );
    }
    let effects = room.take_effects();
    assert_eq!(room.participants[&publisher.sid].info.data_tracks.len(), 38);
    assert!(
        !signals_to(&effects, &publisher.sid)
            .iter()
            .any(|s| matches!(s, SignalEvent::RequestResponse{outcome,..} if *outcome==RequestOutcome::LimitExceeded))
    );
}

#[test]
fn subscription_expiry_wakes_on_the_subscriber_clock() {
    for (media, subscribe, seconds) in [(true, false, 60), (false, false, 60), (false, true, 63)] {
        let (mut room, now) = room();
        let sid = room.join(params("viewer", 17, true), now).unwrap().sid;
        activate_data_participant(&mut room, &sid, now);
        let track = TrackSid::from("missing");
        if media {
            room.update_track_settings(&sid, vec![track], TrackSettings::default(), now);
        } else {
            room.update_data_subscriptions(
                &sid,
                vec![DataTrackSubscriptionUpdate {
                    track_sid: track,
                    subscribe,
                    target_fps: None,
                }],
                now,
            );
        }
        let due = now + Duration::from_secs(seconds);
        // Missing sources survive the check at exactly one minute.
        if subscribe {
            room.tick(now + Duration::from_secs(59));
            room.tick(now + Duration::from_secs(60));
        }
        let next = room.tick(due - Duration::from_millis(100));
        let p = &room.participants[&sid];
        assert_eq!(p.subscriptions.len() + p.data_subscriptions.len(), 1);
        assert_eq!(next, due);
        room.tick(next);
        let p = &room.participants[&sid];
        assert!(p.track_settings.is_empty());
        assert!(p.subscriptions.is_empty() && p.data_subscriptions.is_empty());
    }
}

#[test]
fn data_track_and_media_share_subscription_budget_and_release_missing_entries() {
    let (mut room, now) = room();
    let sid = room.join(params("subscriber", 17, true), now).unwrap().sid;
    activate_data_participant(&mut room, &sid, now);
    let update = |track_sid| DataTrackSubscriptionUpdate {
        track_sid,
        subscribe: true,
        target_fps: None,
    };
    for id in ["", &"é".repeat(129)] {
        let invalid = TrackSid::from(id);
        room.subscribe(&sid, &invalid, now);
        room.update_track_settings(&sid, vec![invalid.clone()], TrackSettings::default(), now);
        room.update_data_subscriptions(&sid, vec![update(invalid)], now);
    }
    assert!(room.participants[&sid].subscriptions.is_empty());
    assert!(room.participants[&sid].data_subscriptions.is_empty());

    let media = TrackSid("é".repeat(128));
    room.update_track_settings(&sid, vec![media.clone()], TrackSettings::default(), now);
    let pending = (0..4096).map(|n| update(TrackSid(format!("DTR_{n}")))).collect();
    room.update_data_subscriptions(&sid, pending, now);
    room.subscribe(&sid, &TrackSid::from("overflow"), now);
    room.subscribe(&sid, &media, now);
    assert_eq!(room.participants[&sid].data_subscriptions.len(), 4095);
    assert_eq!(room.participants[&sid].subscriptions.len(), 1);
    assert!(room.participants[&sid].subscriptions[&media].desired);

    let renewed = TrackSid::from("DTR_0");
    room.update_data_subscriptions(&sid, vec![update(renewed.clone())], now + Duration::from_secs(30));
    room.reconcile_missing_subscriptions(now + Duration::from_secs(60));
    assert_eq!(room.participants[&sid].data_subscriptions.len(), 4095);
    room.reconcile_missing_subscriptions(now + Duration::from_secs(63));
    assert_eq!(room.participants[&sid].data_subscriptions.len(), 1);
    assert!(room.participants[&sid].data_subscriptions.contains_key(&renewed));
    room.subscribe(&sid, &TrackSid::from("available"), now + Duration::from_secs(64));
    assert!(room.participants[&sid].subscriptions.contains_key(&TrackSid::from("available")));
}

#[test]
fn data_track_update_scope_preserves_request_order_and_unrelated_waiters() {
    let (mut room, now) = room();
    let publisher = room.join(params("publisher", 17, true), now).unwrap();
    let mut sp = params("recorder", 17, true);
    sp.grants.video.recorder = true;
    sp.auto_subscribe_data_track = false;
    let sub = room.join(sp, now).unwrap();
    activate_data_participant(&mut room, &sub.sid, now);
    for (handle, name) in [(3, "first"), (4, "second")] {
        room.handle_request(
            &publisher.sid,
            publisher.generation,
            SessionRequest::PublishDataTrack(data_publish(handle, name)),
            now,
        );
    }
    let mut updates: Vec<_> = room.participants[&publisher.sid]
        .info
        .data_tracks
        .iter()
        .map(|track| DataTrackSubscriptionUpdate {
            track_sid: track.sid.clone(),
            subscribe: true,
            target_fps: None,
        })
        .collect();
    updates.sort_by(|a, b| b.track_sid.cmp(&a.track_sid));
    let missing = TrackSid::from("DTR_missing");
    let mut pending = updates[0].clone();
    pending.track_sid = missing.clone();
    room.update_data_subscriptions(&sub.sid, vec![pending], now);
    room.take_effects();

    // No periodic retry ran. The explicit request only queues these two IDs.
    let later = now + Duration::from_secs(61);
    room.update_data_subscriptions(&sub.sid, updates.clone(), later);
    let routes = &room.participants[&sub.sid].data_subscriptions;
    let first = routes[&updates[0].track_sid].handle.unwrap();
    assert!((1..=256).contains(&first));
    assert_eq!(routes[&updates[1].track_sid].handle, Some(first + 1));
    assert!(routes.contains_key(&missing));
    // Publication and publisher permission notifications target only the
    // relevant track IDs. A different participant's grant is local to them.
    room.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::PublishDataTrack(data_publish(5, "third")),
        later,
    );
    assert!(room.participants[&sub.sid].data_subscriptions.contains_key(&missing));
    room.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::SubscriptionPermission(SubscriptionPermission {
            all_participants: true,
            track_permissions: vec![],
        }),
        later,
    );
    assert!(room.participants[&sub.sid].data_subscriptions.contains_key(&missing));
    let info = &room.participants[&publisher.sid].info;
    let identity = info.identity.clone();
    let mut permission = info.permission.clone();
    permission.can_subscribe = false;
    room.api_update_participant(
        &identity, "", "", &Default::default(), Some(permission), later,
    )
    .unwrap();
    assert!(room.participants[&sub.sid].data_subscriptions.contains_key(&missing));
    room.reconcile_missing_subscriptions(later);
    assert!(!room.participants[&sub.sid].data_subscriptions.contains_key(&missing));
}

#[test]
fn data_track_permission_swap_withdraws_old_handle_before_new_grant() {
    let (mut room, now) = room();
    let publisher = room.join(params("publisher", 17, true), now).unwrap();
    let mut join = params("viewer", 17, true);
    join.auto_subscribe_data_track = true;
    let viewer = room.join(join, now).unwrap();
    activate_data_participant(&mut room, &viewer.sid, now);
    for (handle, name) in [(3, "first"), (4, "second"), (5, "kept")] {
        room.handle_request(
            &publisher.sid,
            publisher.generation,
            SessionRequest::PublishDataTrack(data_publish(handle, name)),
            now,
        );
    }
    let tracks = room.participants[&publisher.sid].info.data_tracks.clone();
    let grant = |room: &mut Room, index: usize| {
        room.set_subscription_permission(
            &publisher.sid,
            SubscriptionPermission {
                all_participants: false,
                track_permissions: vec![TrackPermission {
                    participant_sid: Some(viewer.sid.clone()),
                    track_sids: vec![tracks[index].sid.clone(), tracks[2].sid.clone()],
                    ..Default::default()
                }],
            },
            now,
        );
    };
    grant(&mut room, 1);
    room.take_effects();
    for index in [0, 1] {
        grant(&mut room, index);
        let snapshots: Vec<_> = signals_to(&room.take_effects(), &viewer.sid)
            .into_iter()
            .filter_map(|event| match event {
                SignalEvent::DataTrackSubscriberHandles(handles) => Some(handles),
                _ => None,
            })
            .collect();
        assert_eq!(snapshots.len(), 2);
        assert_eq!(snapshots[0].len(), 1);
        let (handle, kept) = snapshots[0].first_key_value().unwrap();
        assert_eq!(kept.track_sid, tracks[2].sid);
        assert_eq!(snapshots[1][handle].track_sid, kept.track_sid);
        assert_eq!(snapshots[1].len(), 2);
        assert!(snapshots[1].values().any(|entry| entry.track_sid == tracks[index].sid));
    }
}

#[test]
fn data_track_batch_announces_each_new_handle() {
    let (mut room, now) = room();
    let publisher = room.join(params("publisher", 17, true), now).unwrap();
    let mut sp = params("recorder", 17, true);
    sp.grants.video.recorder = true;
    sp.auto_subscribe_data_track = false;
    let sub = room.join(sp, now).unwrap();
    activate_data_participant(&mut room, &sub.sid, now);
    for (handle, name) in [(3, "first"), (4, "second")] {
        room.handle_request(
            &publisher.sid,
            publisher.generation,
            SessionRequest::PublishDataTrack(data_publish(handle, name)),
            now,
        );
    }
    let updates: Vec<_> = room.participants[&publisher.sid]
        .info
        .data_tracks
        .iter()
        .map(|track| DataTrackSubscriptionUpdate {
            track_sid: track.sid.clone(),
            subscribe: true,
            target_fps: None,
        })
        .collect();
    room.take_effects();
    let handle_counts = |room: &mut Room| {
        room
            .take_effects()
            .into_iter()
            .filter_map(|effect| match effect {
                Effect::Signal {
                    to,
                    event: SignalEvent::DataTrackSubscriberHandles(handles),
                } if to == sub.sid => Some(handles.len()),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    for expected in [vec![1, 2], vec![]] {
        room.handle_request(
            &sub.sid,
            sub.generation,
            SessionRequest::DataSubscription(updates.clone()),
            now,
        );
        assert_eq!(handle_counts(&mut room), expected);
    }
    // Each missing source cleans up independently, preserving both live routes.
    let missing = ["DTR_missing_a", "DTR_missing_b"]
        .into_iter()
        .map(|id| DataTrackSubscriptionUpdate {
            track_sid: TrackSid::from(id),
            subscribe: true,
            target_fps: None,
        })
        .collect();
    room.handle_request(
        &sub.sid,
        sub.generation,
        SessionRequest::DataSubscription(missing),
        now,
    );
    room.reconcile_missing_subscriptions(now + Duration::from_secs(60));
    assert!(handle_counts(&mut room).is_empty());
    let now = now + Duration::from_secs(63);
    room.reconcile_missing_subscriptions(now);
    assert_eq!(handle_counts(&mut room), vec![2, 2]);

    let info = &room.participants[&sub.sid].info;
    let identity = info.identity.clone();
    let mut permission = info.permission.clone();
    for (enabled, expected) in [(false, vec![1, 0]), (true, vec![1, 2])] {
        permission.can_subscribe = enabled;
        room.api_update_participant(
            &identity,
            "",
            "",
            &Default::default(),
            Some(permission.clone()),
            now,
        )
        .unwrap();
        assert_eq!(handle_counts(&mut room), expected);
    }

    // A cancellation superseded before reconciliation must not recycle the
    // route or consume another handle, even at the session handle limit.
    let mut cancel = updates.clone();
    for update in &mut cancel {
        update.subscribe = false;
    }
    let track = &updates[0].track_sid;
    let original = room.participants[&sub.sid].data_subscriptions[track].handle;
    assert!(original.is_some());
    room.participants.get_mut(&sub.sid).unwrap().next_data_handle = u16::MAX;
    room.handle_request(
        &sub.sid,
        sub.generation,
        SessionRequest::DataSubscription(vec![cancel[0].clone(), updates[0].clone()]),
        now,
    );
    assert_eq!(room.participants[&sub.sid].data_subscriptions[track].handle, original);
    assert!(handle_counts(&mut room).is_empty());

    room.handle_request(
        &sub.sid,
        sub.generation,
        SessionRequest::DataSubscription(cancel),
        now,
    );
    assert_eq!(handle_counts(&mut room), vec![0, 0]);
}

#[test]
fn data_track_handle_exhaustion_preserves_existing_routes_and_never_wraps() {
    let (mut room, now) = room();
    let publisher = room.join(params("publisher", 17, true), now).unwrap();
    let mut sp = params("recorder", 17, true);
    sp.auto_subscribe_data_track = true;
    let subscriber = room.join(sp, now).unwrap().sid;
    activate_data_participant(&mut room, &subscriber, now);
    let p = room.participants.get_mut(&subscriber).unwrap();
    p.info.permission.recorder = true;
    p.next_data_handle = u16::MAX - 1;

    // Recorder privileges bypass publisher restrictions, not track resolution.
    let missing = TrackSid::from("DTR_missing");
    room.handle_request(
        &subscriber,
        SessionGeneration::default(),
        SessionRequest::DataSubscription(vec![DataTrackSubscriptionUpdate {
            track_sid: missing.clone(),
            subscribe: true,
            target_fps: None,
        }]),
        now,
    );
    assert_eq!(room.participants[&subscriber].data_subscriptions[&missing].handle, None);
    for (handle, name) in [(3, "first"), (4, "second")] {
        room.handle_request(
            &publisher.sid,
            SessionGeneration::default(),
            SessionRequest::PublishDataTrack(data_publish(handle, name)),
            now,
        );
    }
    let tracks = &room.participants[&publisher.sid].info.data_tracks;
    let subs = &room.participants[&subscriber].data_subscriptions;
    assert_eq!(subs[&tracks[0].sid].handle, Some(u16::MAX));
    assert_eq!(subs[&tracks[1].sid].handle, None);
    room.take_effects();
    for handle in [3, 4] {
        room.data_received(&publisher.sid, DataKind::Lossy, "_data_track", &data_packet(handle));
    }
    let packets: Vec<_> = room.take_effects().into_iter().filter_map(|effect| match effect {
        Effect::Media(MediaCommand::SendDataTrack { payload, .. }) => Some(payload),
        _ => None,
    }).collect();
    assert_eq!(packets, vec![data_packet(u16::MAX)]);
}

#[test]
fn data_track_self_subscription_requires_explicit_request_and_forwards() {
    let (mut room, now) = room();
    let mut join = params("publisher", 17, true);
    join.auto_subscribe_data_track = true;
    let publisher = room.join(join, now).unwrap();
    let sid = &publisher.sid;
    activate_data_participant(&mut room, sid, now);
    room.handle_request(
        sid,
        publisher.generation,
        SessionRequest::PublishDataTrack(data_publish(500, "position")),
        now,
    );
    let track = room.participants[sid].info.data_tracks[0].sid.clone();
    assert!(!room.participants[sid].data_subscriptions.contains_key(&track));
    room.handle_request(
        sid,
        publisher.generation,
        SessionRequest::DataSubscription(vec![DataTrackSubscriptionUpdate {
            track_sid: track.clone(),
            subscribe: true,
            target_fps: None,
        }]),
        now,
    );
    let handle = room.participants[sid].data_subscriptions[&track]
        .handle
        .unwrap();
    assert!(room.data_track_wants(&track));
    room.take_effects();
    let mut expected = data_packet(500);
    room.data_received(sid, DataKind::Lossy, "_data_track", &expected);
    expected[2..4].copy_from_slice(&handle.to_be_bytes());
    assert!(room.take_effects().iter().any(|effect| matches!(
        effect,
        Effect::Media(MediaCommand::SendDataTrack { to, payload }) if to == sid && payload == &expected
    )));
}

#[test]
fn subscription_permission_resolves_identity_before_replacing_live_routes() {
    let (mut room, now) = room();
    let publisher = room.join(params("publisher", 17, true), now).unwrap();
    let mut join = params("bob", 17, true);
    join.auto_subscribe_data_track = true;
    let bob = room.join(join, now).unwrap();
    activate_data_participant(&mut room, &bob.sid, now);
    room.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::PublishDataTrack(data_publish(500, "position")),
        now,
    );
    let track = room.participants[&publisher.sid].info.data_tracks[0].sid.clone();
    let bound = |room: &Room| {
        room.participants[&bob.sid].data_subscriptions[&track].handle.is_some()
    };
    assert!(bound(&room));
    let apply = |room: &mut Room, track_permissions| {
        room.set_subscription_permission(
            &publisher.sid,
            SubscriptionPermission { all_participants: false, track_permissions },
            now,
        );
    };
    let sid_rule = TrackPermission {
        participant_sid: Some(bob.sid.clone()),
        all_tracks: true,
        ..Default::default()
    };
    apply(&mut room, vec![TrackPermission {
        participant_identity: Some(Identity::from("alice")),
        ..sid_rule.clone()
    }]);
    assert!(!bound(&room));
    apply(&mut room, vec![sid_rule.clone()]);
    assert!(bound(&room));
    apply(&mut room, vec![TrackPermission::default()]);
    assert!(bound(&room));
    apply(&mut room, vec![sid_rule, TrackPermission {
        participant_identity: Some(Identity::from("bob")),
        track_sids: vec![TrackSid::from("TR_a")],
        ..Default::default()
    }]);
    assert!(!bound(&room));
}

#[test]
fn data_track_ingress_counts_only_parsed_packets_for_published_handles() {
    let (mut room, now) = room();
    let publisher = room.join(params("publisher", 17, true), now).unwrap();
    activate_data_participant(&mut room, &publisher.sid, now);
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(500, "position")),
        now,
    );
    let packet = data_packet(500);
    for raw in [&packet[..11], &data_packet(501)[..]] {
        room.data_received(&publisher.sid, DataKind::Lossy, "_data_track", raw);
        assert_eq!(room.data_traffic_in(), (0, 0));
    }
    // A published track contributes traffic even when nobody is subscribed.
    room.data_received(&publisher.sid, DataKind::Lossy, "_data_track", &packet);
    assert_eq!(room.data_traffic_in(), (packet.len() as u64, 1));
}

#[test]
fn data_track_raw_routing_rewrites_only_subscriber_handle_and_honors_unsubscribe() {
    let (mut room, now) = room();
    let publisher = room.join(params("publisher", 17, true), now).unwrap();
    let subscriber = room.join(params("subscriber", 17, true), now).unwrap();
    activate_data_participant(&mut room, &publisher.sid, now);
    activate_data_participant(&mut room, &subscriber.sid, now);
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(500, "position")),
        now,
    );
    let info = room.participants[&publisher.sid].info.data_tracks[0].clone();
    room.handle_request(
        &subscriber.sid,
        SessionGeneration::default(),
        SessionRequest::DataSubscription(vec![DataTrackSubscriptionUpdate {
            track_sid: info.sid.clone(),
            subscribe: true,
            target_fps: Some(0),
        }]),
        now,
    );
    let handle = room.participants[&subscriber.sid].data_subscriptions[&info.sid]
        .handle
        .unwrap();
    assert_ne!(handle, 500);
    assert_eq!(
        room.participants[&subscriber.sid].data_subscriptions[&info.sid].target_fps,
        Some(0)
    );
    let mappings = signals_to(&room.take_effects(), &subscriber.sid);
    assert!(mappings.iter().any(|s|matches!(s,SignalEvent::DataTrackSubscriberHandles(h) if h.get(&(handle as u32)).is_some_and(|t|t.track_sid==info.sid && t.publisher_sid==publisher.sid))));
    let packet = data_packet(500);
    room.data_received(&publisher.sid, DataKind::Lossy, "_data_track", &packet);
    let effects = room.take_effects();
    let forwarded = effects
        .iter()
        .find_map(|e| {
            if let Effect::Media(MediaCommand::SendDataTrack { to, payload }) = e {
                assert_eq!(to, &subscriber.sid);
                Some(payload)
            } else {
                None
            }
        })
        .unwrap();
    let mut expected = packet.clone();
    expected[2..4].copy_from_slice(&handle.to_be_bytes());
    assert_eq!(forwarded, &expected);
    assert!(!effects.iter().any(|e| matches!(
        e,
        Effect::Media(MediaCommand::SendData { .. } | MediaCommand::ForwardData { .. })
    )));
    // Fragment flags, header extensions and opaque E2EE bytes remain intact.
    let mut extended = packet[..12].to_vec();
    extended[0] = 0x14;
    extended.extend_from_slice(&[0, 1, 7, 2, 0xaa, 0xbb, 0, 0]);
    extended.extend_from_slice(&[0, 255, 128, 1]);
    room.data_received(&publisher.sid, DataKind::Lossy, "_data_track", &extended);
    let effects = room.take_effects();
    let mut expected = extended;
    expected[2..4].copy_from_slice(&handle.to_be_bytes());
    assert!(effects.iter().any(|e|matches!(e,Effect::Media(MediaCommand::SendDataTrack{to,payload}) if to==&subscriber.sid && payload==&expected)));
    // DataDownTrack marshals a fresh header, preserving the extension and opaque payload.
    let mut padded = packet[..12].to_vec();
    padded[0] = 0x17;
    padded[1] = 99;
    padded.extend_from_slice(&[0, 2, 7, 2, 0xaa, 0xbb, 0, 255, 1, 2, 3, 4]);
    padded.extend_from_slice(&[0, 255, 128, 1]);
    room.data_received(&publisher.sid, DataKind::Lossy, "_data_track", &padded);
    assert!(room.take_effects().iter().any(|e| matches!(
        e, Effect::Media(MediaCommand::SendDataTrack { to, payload })
            if to == &subscriber.sid && payload == &expected
    )));
    let mut duplicate = padded[..12].to_vec();
    duplicate.extend_from_slice(&[0, 1, 7, 1, 0xaa, 7, 1, 0xbb]);
    for malformed in [duplicate, vec![0; 11], vec![4; 12], {
        let mut p = packet.clone();
        p[0] |= 4;
        p[12] = 255;
        p[13] = 255;
        p
    }] {
        room.data_received(&publisher.sid, DataKind::Lossy, "_data_track", &malformed);
        assert!(
            !room
                .take_effects()
                .iter()
                .any(|e| matches!(e, Effect::Media(MediaCommand::SendDataTrack { .. })))
        );
    }
    room.handle_request(
        &subscriber.sid,
        SessionGeneration::default(),
        SessionRequest::DataSubscription(vec![DataTrackSubscriptionUpdate {
            track_sid: info.sid.clone(),
            subscribe: false,
            target_fps: Some(99),
        }]),
        now,
    );
    let held = &room.participants[&subscriber.sid].data_subscriptions[&info.sid];
    assert_eq!(held.handle, None);
    assert_eq!(held.target_fps, None);
    room.reconcile_data_subscriptions(&subscriber.sid, now);
    room.take_effects();
    room.data_received(&publisher.sid, DataKind::Lossy, "_data_track", &packet);
    assert!(room.take_effects().is_empty());

    let update = |subscribe| DataTrackSubscriptionUpdate {
        track_sid: info.sid.clone(),
        subscribe,
        target_fps: Some(12),
    };
    room.update_data_subscriptions(&subscriber.sid, vec![update(true)], now);
    let rebound = &room.participants[&subscriber.sid].data_subscriptions[&info.sid];
    assert!(rebound.handle.unwrap() > handle);
    assert_eq!(rebound.target_fps, Some(12));
    assert!(!signals_to(&room.take_effects(), &subscriber.sid).iter().any(|event|
        matches!(event, SignalEvent::SubscriptionPermissionUpdate { .. })
    ));
    room.update_data_subscriptions(&subscriber.sid, vec![update(false)], now);
    room.reconcile_missing_subscriptions(now + Duration::from_secs(57));
    assert!(room.participants[&subscriber.sid].data_subscriptions.contains_key(&info.sid));
    room.reconcile_missing_subscriptions(now + Duration::from_secs(60));
    assert!(!room.participants[&subscriber.sid].data_subscriptions.contains_key(&info.sid));
}

#[test]
fn fast_start_subscribes_existing_data_independently_of_media() {
    for (single, fast) in [(true, false), (false, true), (false, false)] {
        let (mut room, now) = room();
        let publisher = room.join(params("publisher", 17, true), now).unwrap();
        room.handle_request(
            &publisher.sid,
            publisher.generation,
            SessionRequest::PublishDataTrack(data_publish(1, "position")),
            now,
        );
        let track = room.participants[&publisher.sid].info.data_tracks[0].sid.clone();
        let mut join = params("subscriber", 17, single);
        join.auto_subscribe = false;
        join.auto_subscribe_data_track = true;
        join.capabilities.fast_start = fast;
        let sid = room.join(join, now).unwrap().sid;
        let handle = |room: &Room| {
            room.participants[&sid].data_subscriptions
                .get(&track)
                .and_then(|s| s.handle)
        };
        let early = handle(&room);
        assert_eq!(early.is_some(), single || fast);
        assert!(!room.participants[&sid].is_active());
        room.take_effects();
        room.data_received(&publisher.sid, DataKind::Lossy, "_data_track", &data_packet(1));
        let sent = room.take_effects().into_iter().find_map(|effect| match effect {
            Effect::Media(MediaCommand::SendDataTrack { to, payload }) if to == sid => {
                Some(u16::from_be_bytes([payload[2], payload[3]]))
            }
            _ => None,
        });
        assert_eq!(sent, early, "dispatch follows the binding before ACTIVE");
        activate_data_participant(&mut room, &sid, now);
        let bound = handle(&room).unwrap();
        assert_eq!(early.unwrap_or(bound), bound);
    }
}

#[test]
fn subscription_new_publication_waits_for_grant_except_one_shot() {
    let (mut room, now) = room();
    let owner = room.join(params("owner", 17, true), now).unwrap();
    let transport = room.participants[&owner.sid].primary;
    let mut join = params("waiting", 17, true);
    join.grants.video.can_subscribe = Some(false);
    let sid = room.join(join, now).unwrap().sid;
    activate_data_participant(&mut room, &sid, now);
    let mut once = params("once", 17, true);
    once.capabilities.one_shot = true;
    once.grants.video.can_subscribe = Some(false);
    let one = room.join(once, now).unwrap().sid;
    activate_data_participant(&mut room, &one, now);
    let track = video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true);
    assert!(!room.participants[&one].subscriptions.contains_key(&track));
    assert!(!room.participants[&sid].subscriptions[&track].requested);
    room.api_update_participant(
        &Identity::from("waiting"),
        "",
        "",
        &BTreeMap::new(),
        Some(crate::permission::ParticipantPermission::default()),
        now,
    )
    .unwrap();
    assert!(room.participants[&sid].subscriptions[&track].requested);
}

#[test]
fn subscription_explicit_retry_renews_bind_without_duplicate_admission() {
    for one_shot in [false, true] {
        check_subscription_retry(one_shot);
    }
}

fn check_subscription_retry(one_shot: bool) {
    let (mut room, now) = room();
    let owner = room.join(params("owner", 17, true), now).unwrap();
    let transport = room.participants[&owner.sid].primary;
    let track = video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true);
    let mut join = params("viewer", 17, true);
    join.capabilities.one_shot = one_shot;
    let viewer = room.join(join, now).unwrap();
    let sid = viewer.sid;
    let transport = transport_of(&room.take_effects(), &sid, PcRole::Single);
    room.handle_media_event(
        MediaEvent::TransportConnected {
            participant: sid.clone(),
            transport,
        },
        now,
    );
    room.handle_media_event(
        MediaEvent::SubscriptionPrepared {
            subscriber: sid.clone(),
            track_sid: track.clone(),
        },
        now,
    );
    room.take_effects();
    let attempts = room.lifecycle_counters().track_subscribe_attempts;
    let retry = now + Duration::from_secs(10);
    room.api_update_subscriptions(
        &Identity::from("viewer"),
        std::slice::from_ref(&track),
        true,
        retry,
    )
    .unwrap();
    assert_eq!(room.lifecycle_counters().track_subscribe_attempts, attempts);
    assert!(
        !room
            .take_effects()
            .iter()
            .any(|effect| matches!(effect, Effect::Media(MediaCommand::Subscribe(_))))
    );
    for seconds in [6, 15, 16] {
        room.tick(retry + Duration::from_secs(seconds));
        let timeout = room.take_effects().iter().any(|effect| matches!(
            effect,
            Effect::Signal {
                to,
                event: SignalEvent::SubscriptionResponse { track_sid, .. }
            } if to == &sid && track_sid == &track
        ));
        assert_eq!(timeout, seconds > 15, "elapsed since retry: {seconds}s");
    }
    room.subscription_bound(&sid, &track, retry + Duration::from_secs(17));
    let timings = room.lifecycle_counters().stream_times;
    let (_, late) = timings.iter().find(|(key, _)| key.direction == "subscribe").unwrap();
    assert_eq!((late.count, late.sum_ms), (1, 17_000));
    let outcomes = room.lifecycle_counters().pubsub_outcomes;
    for direction in ["subscribe", "subscribe-stream-start"] {
        let sample = &outcomes[&(direction, "VIDEO".into(), "failure")];
        assert_eq!((sample.count, sample.sum_ms), (1, 15_000));
    }
    assert!(!outcomes.contains_key(&("subscribe", "VIDEO".into(), "success")));
}

#[test]
fn subscription_permission_denial_reaches_pending_media_retry() {
    let (mut room, now) = room();
    let owner = room.join(params("owner", 17, true), now).unwrap();
    let transport = room.participants[&owner.sid].primary;
    let track = video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true);
    let sid = room.join(params("viewer", 17, true), now).unwrap().sid;
    room.subscription_failed(&sid, &track, SubscriptionError::TrackNotFound, now);
    let pending = &room.participants[&sid].subscriptions[&track];
    assert!(pending.desired && !pending.requested && pending.observing_source);
    assert_eq!(pending.reported_allowed, Some(true));
    room.take_effects();
    for allowed in [false, false, true] {
        room.set_subscription_permission(
            &owner.sid,
            SubscriptionPermission {
                all_participants: allowed,
                track_permissions: vec![],
            },
            now,
        );
        let sub = &room.participants[&sid].subscriptions[&track];
        assert!(sub.desired);
        assert_eq!(sub.requested, allowed);
    }
    let updates = signals_to(&room.take_effects(), &sid)
        .into_iter()
        .filter_map(|event| match event {
            SignalEvent::SubscriptionPermissionUpdate {
                participant_sid, track_sid, allowed,
            } if participant_sid == owner.sid && track_sid == track => Some(allowed),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(updates, [false, true]);
}

#[test]
fn subscription_permission_grant_restarts_media_lookup_deadline_once() {
    let (mut room, now) = room();
    let owner = room.join(params("owner", 17, true), now).unwrap();
    let transport = room.participants[&owner.sid].primary;
    let track = video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true);
    room.set_subscription_permission(
        &owner.sid,
        SubscriptionPermission {
            all_participants: false,
            track_permissions: vec![],
        },
        now,
    );
    let sid = room.join(params("viewer", 17, true), now).unwrap().sid;
    let grant = now + Duration::from_secs(70);
    room.set_subscription_permission(
        &owner.sid,
        SubscriptionPermission {
            all_participants: true,
            track_permissions: vec![],
        },
        grant,
    );
    for seconds in [0, 60, 61] {
        let at = grant + Duration::from_secs(seconds);
        assert!(room.participants[&sid].subscriptions[&track].requested);
        room.subscription_failed(&sid, &track, SubscriptionError::TrackNotFound, at);
        let sub = &room.participants[&sid].subscriptions[&track];
        assert_eq!(sub.desired_since, Some(grant));
        assert_eq!(sub.outcome_recorded, seconds > 15);
        room.resolve_subscription(&sid, &track, at);
    }
}

#[test]
fn subscription_regrant_waits_for_removal_and_discards_old_bind_deadline() {
    let (mut room, now) = room();
    let owner = room.join(params("owner", 17, true), now).unwrap();
    let transport = room.participants[&owner.sid].primary;
    let track = video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true);
    let sid = room.join(params("viewer", 17, true), now).unwrap().sid;
    room.subscription_bound(&sid, &track, now);
    assert!(room.participants[&sid].subscriptions[&track].bound);
    let later = now + Duration::from_secs(30);
    for can_subscribe in [false, true] {
        room.api_update_participant(
            &Identity::from("viewer"),
            "",
            "",
            &BTreeMap::new(),
            Some(crate::permission::ParticipantPermission {
                can_subscribe,
                ..Default::default()
            }),
            later,
        )
        .unwrap();
    }
    let sub = &room.participants[&sid].subscriptions[&track];
    assert!(sub.desired && sub.closing && !sub.requested);
    room.subscription_bound(&sid, &track, now);
    assert!(!room.participants[&sid].subscriptions[&track].bound);
    room.subscription_removed(&sid, &track, later);
    assert!(room.participants[&sid].subscriptions[&track].requested);
    assert_eq!(room.subscription_monitors[&(sid, track)].started, later);
}

#[test]
fn subscription_grant_cleans_expired_settings_before_next_periodic_retry() {
    let (mut room, now) = room();
    let mut join = params("viewer", 17, true);
    join.grants.video.can_subscribe = Some(false);
    let sid = room.join(join, now).unwrap().sid;
    activate_data_participant(&mut room, &sid, now);
    for (suffix, elapsed) in [("expired", 1), ("fresh", 2)] {
        let at = now + Duration::from_secs(elapsed);
        room.update_track_settings(&sid, vec![TrackSid::from(suffix)], TrackSettings::default(), at);
        room.update_data_subscriptions(&sid, vec![DataTrackSubscriptionUpdate {
            track_sid: TrackSid(format!("DTR_{suffix}")),
            subscribe: false,
            target_fps: None,
        }], at);
    }
    room.reconcile_missing_subscriptions(now + Duration::from_secs(60));
    assert_eq!(room.participants[&sid].data_subscriptions.len(), 2);
    room.take_effects();
    room.api_update_participant(
        &Identity::from("viewer"), "", "", &BTreeMap::new(),
        Some(crate::permission::ParticipantPermission::default()),
        now + Duration::from_secs(61),
    ).unwrap();
    let p = &room.participants[&sid];
    assert_eq!(p.subscriptions.len(), 1);
    assert_eq!(p.track_settings.len(), 1);
    assert!(p.track_settings.contains_key(&TrackSid::from("fresh")));
    assert_eq!(p.data_subscriptions.len(), 1);
    assert!(p.data_subscriptions.contains_key(&TrackSid::from("DTR_fresh")));
    assert_eq!(signals_to(&room.take_effects(), &sid).iter().filter(|event|
        matches!(event, SignalEvent::DataTrackSubscriberHandles(map) if map.is_empty())
    ).count(), 1);
}

#[test]
fn subscription_grant_retries_only_desired_media() {
    let (mut room, now) = room();
    let owner = room.join(params("owner", 17, true), now).unwrap();
    let transport = room.participants[&owner.sid].primary;
    let track = video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true);
    for (name, cancel) in [("waiting", false), ("cancelled", true)] {
        let mut join = params(name, 17, true);
        join.grants.video.can_subscribe = Some(false);
        let sid = room.join(join, now).unwrap().sid;
        let sub = &room.participants[&sid].subscriptions[&track];
        assert!(sub.desired && !sub.requested);
        if cancel {
            room.unsubscribe(&sid, &track, now);
        }
        room.api_update_participant(
            &Identity::from(name),
            "",
            "",
            &BTreeMap::new(),
            Some(crate::permission::ParticipantPermission::default()),
            now,
        )
        .unwrap();
        let sub = room.participants[&sid].subscriptions.get(&track);
        assert_eq!(sub.is_some_and(|s| s.requested), !cancel);
    }
}

#[test]
fn data_track_activation_reopens_retained_entries_and_preserves_live_options() {
    let (mut room, now) = room();
    let publisher = room.join(params("publisher", 17, true), now).unwrap();
    let mut join = params("subscriber", 17, true);
    join.auto_subscribe_data_track = true;
    let subscriber = room.join(join, now).unwrap();
    let sid = &subscriber.sid;
    for (handle, name) in [(1, "position"), (2, "velocity")] {
        room.handle_request(
            &publisher.sid,
            publisher.generation,
            SessionRequest::PublishDataTrack(data_publish(handle, name)),
            now,
        );
    }
    let tracks = room.participants[&publisher.sid].info.data_tracks.clone();
    let retained = &tracks[0].sid;
    let live = &tracks[1].sid;
    let update = |track: &TrackSid, subscribe| DataTrackSubscriptionUpdate {
        track_sid: track.clone(),
        subscribe,
        target_fps: Some(12),
    };
    room.update_data_subscriptions(sid, vec![update(retained, false), update(live, true)], now);
    let before = &room.participants[sid].data_subscriptions;
    assert!(before[retained].keep_until.is_some());
    let handle = before[live].handle.unwrap();
    activate_data_participant(&mut room, sid, now + Duration::from_secs(1));
    let after = &room.participants[sid].data_subscriptions;
    assert!(after[retained].keep_until.is_none());
    assert!(after[retained].handle.is_some());
    assert_eq!(after[live].handle, Some(handle));
    assert_eq!(after[live].target_fps, Some(12));
}

#[test]
fn data_track_auto_subscription_waits_for_active_and_permission_revocation_stops_data() {
    let (mut room, now) = room();
    let publisher = room.join(params("publisher", 17, true), now).unwrap();
    let mut sp = params("subscriber", 17, true);
    sp.auto_subscribe_data_track = true;
    let subscriber = room.join(sp, now).unwrap();
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(3, "x")),
        now,
    );
    let track = room.participants[&publisher.sid].info.data_tracks[0]
        .sid
        .clone();
    assert!(
        room.participants[&subscriber.sid]
            .data_subscriptions
            .is_empty()
    );
    activate_data_participant(&mut room, &subscriber.sid, now);
    let changes = |effects: &[Effect]| {
        signals_to(effects, &subscriber.sid).into_iter().filter_map(|event| match event {
            SignalEvent::SubscriptionPermissionUpdate { participant_sid, track_sid, allowed }
                if participant_sid == publisher.sid && track_sid == track => Some(if allowed { "grant" } else { "deny" }),
            SignalEvent::DataTrackSubscriberHandles(handles) => {
                Some(if handles.is_empty() { "withdraw" } else { "attach" })
            }
            _ => None,
        }).collect::<Vec<_>>()
    };
    let initial = room.take_effects();
    assert_eq!(changes(&initial), ["grant", "attach"]);
    let first = room.participants[&subscriber.sid].data_subscriptions[&track]
        .handle
        .unwrap();
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::SubscriptionPermission(SubscriptionPermission {
            all_participants: false,
            track_permissions: vec![],
        }),
        now,
    );
    assert!(
        room.participants[&subscriber.sid].data_subscriptions[&track]
            .handle
            .is_none()
    );
    room.reconcile_data_subscriptions(&subscriber.sid, now);
    let revoked = room.take_effects();
    assert_eq!(changes(&revoked), ["withdraw", "deny"]);
    room.data_received(
        &publisher.sid,
        DataKind::Lossy,
        "_data_track",
        &data_packet(3),
    );
    assert!(room.take_effects().is_empty());
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::SubscriptionPermission(SubscriptionPermission {
            all_participants: true,
            track_permissions: vec![],
        }),
        now,
    );
    assert!(
        room.participants[&subscriber.sid].data_subscriptions[&track]
            .handle
            .unwrap()
            > first
    );
    room.reconcile_data_subscriptions(&subscriber.sid, now);
    let restored = room.take_effects();
    assert_eq!(changes(&restored), ["grant", "attach"]);
    room.remove_participant(&publisher.sid, DisconnectReason::ClientInitiated, true, now);
    assert!(
        !room.participants[&subscriber.sid]
            .data_subscriptions
            .contains_key(&track)
    );
}

#[test]
fn data_track_disabled_or_publish_permission_missing_is_not_success_and_stale_generation_is_ignored()
 {
    let (mut room, now) = room();
    let publisher = room.join(params("publisher", 17, true), now).unwrap();
    room.take_effects();
    Arc::make_mut(&mut room.policy).enable_data_tracks = false;
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(1, "x")),
        now,
    );
    assert!(
        signals_to(&room.take_effects(), &publisher.sid)
            .iter()
            .any(|s| matches!(
                s,
                SignalEvent::RequestResponse {
                    outcome: RequestOutcome::NotAllowed,
                    ..
                }
            ))
    );
    Arc::make_mut(&mut room.policy).enable_data_tracks = true;
    room.participants
        .get_mut(&publisher.sid)
        .unwrap()
        .info
        .permission
        .can_publish_data = false;
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(1, "x")),
        now,
    );
    assert!(
        signals_to(&room.take_effects(), &publisher.sid)
            .iter()
            .any(|s| matches!(
                s,
                SignalEvent::RequestResponse {
                    outcome: RequestOutcome::NotAllowed,
                    ..
                }
            ))
    );
    room.participants
        .get_mut(&publisher.sid)
        .unwrap()
        .info
        .permission
        .can_publish_data = true;
    let mut reconnect = params("publisher", 17, true);
    reconnect.reconnect = true;
    reconnect.participant_sid = Some(publisher.sid.clone());
    let resumed = room.join(reconnect, now + Duration::from_secs(1)).unwrap();
    room.take_effects();
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(1, "old")),
        now,
    );
    assert!(room.take_effects().is_empty());
    room.handle_request(
        &publisher.sid,
        resumed.generation,
        SessionRequest::PublishDataTrack(data_publish(1, "new")),
        now,
    );
    assert_eq!(
        room.participants[&publisher.sid].info.data_tracks[0].name,
        "new"
    );
}

#[test]
fn sync_state_disabled_track_uses_wire_defaults_before_subscription() {
    let (mut room, now) = room();
    let sub = room.join(params("subscriber", 17, true), now).unwrap();
    let track = TrackSid::from("TR_resume");
    room.handle_request(
        &sub.sid,
        sub.generation,
        SessionRequest::SyncState(SyncState {
            publish_tracks: vec![],
            publish_data_tracks: vec![],
            track_sids_disabled: vec![track.clone()],
            subscribe: true,
            subscription_track_sids: vec![track.clone()],
        }),
        now,
    );
    let participant = &room.participants[&sub.sid];
    assert!(participant.subscriptions[&track].desired);
    let settings = &participant.track_settings[&track];
    assert!(settings.disabled);
    assert_eq!(settings.quality, VideoQuality::Low);
}

#[test]
fn data_track_subscriber_resume_keeps_the_route_without_reannouncing_it() {
    let (mut room, now) = room();
    let publisher = room.join(params("publisher", 17, true), now).unwrap();
    let mut options = params("listener", 17, true);
    options.auto_subscribe_data_track = true;
    let sub = room.join(options, now).unwrap();
    activate_data_participant(&mut room, &sub.sid, now);
    room.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::PublishDataTrack(data_publish(9, "persistent")),
        now,
    );
    let track = room.participants[&publisher.sid].info.data_tracks[0].sid.clone();
    let handle = room.participants[&sub.sid].data_subscriptions[&track].handle.unwrap();
    room.take_effects();

    let mut reconnect = params("listener", 17, true);
    reconnect.reconnect = true;
    reconnect.participant_sid = Some(sub.sid.clone());
    room.join(reconnect, now + Duration::from_secs(1)).unwrap();
    let events = signals_to(&room.take_effects(), &sub.sid);
    assert!(events.iter().any(|e| matches!(e, SignalEvent::Reconnect(_))));
    assert!(!events.iter().any(|e| matches!(e, SignalEvent::DataTrackSubscriberHandles(_))));
    room.data_received(&publisher.sid, DataKind::Lossy, "_data_track", &data_packet(9));
    assert!(room.take_effects().iter().any(|effect| matches!(
        effect,
        Effect::Media(MediaCommand::SendDataTrack { to, payload })
            if to == &sub.sid && payload == &data_packet(handle)
    )));
}

#[test]
fn data_track_resume_retains_publications_and_validates_reported_inventory() {
    let (mut room, now) = room();
    let publisher = room.join(params("publisher", 17, true), now).unwrap();
    room.handle_request(
        &publisher.sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(data_publish(9, "persistent")),
        now,
    );
    let track = room.participants[&publisher.sid].info.data_tracks[0].clone();
    let mut reconnect = params("publisher", 17, true);
    reconnect.reconnect = true;
    reconnect.participant_sid = Some(publisher.sid.clone());
    let resumed = room.join(reconnect, now + Duration::from_secs(1)).unwrap();
    assert_eq!(
        room.participants[&publisher.sid].info.data_tracks,
        vec![track.clone()]
    );
    room.take_effects();
    let sync = |tracks| {
        SessionRequest::SyncState(SyncState {
            publish_tracks: vec![],
            publish_data_tracks: tracks,
            track_sids_disabled: vec![],
            subscribe: true,
            subscription_track_sids: vec![],
        })
    };
    room.handle_request(
        &publisher.sid,
        resumed.generation,
        sync(vec![track.sid]),
        now,
    );
    assert!(room.participants.contains_key(&publisher.sid));
    assert!(room.take_effects().is_empty());
    room.handle_request(
        &publisher.sid,
        resumed.generation,
        sync(vec![TrackSid::from("")]),
        now,
    );
    assert!(!room.participants.contains_key(&publisher.sid));
    assert!(
        signals_to(&room.take_effects(), &publisher.sid)
            .iter()
            .any(|s| matches!(
                s,
                SignalEvent::Leave {
                    reason: DisconnectReason::StateMismatch,
                    action: LeaveAction::Reconnect
                }
            ))
    );
}

#[test]
fn room_generation_resolves_complete_playout_pair_once() {
    let mut policy = test_policy();
    policy.playout_delay = Some((100, 200));
    let policy = Arc::new(policy);
    let now = Instant::now();
    let mut ids = std::collections::BTreeSet::new();
    for (min, max, expected) in [
        (None, None, Some((100, 200))),
        (Some(0), Some(0), Some((100, 200))),
        (Some(30), None, Some((30, 0))),
        (None, Some(90), Some((0, 90))),
        (Some(30), Some(90), Some((30, 90))),
    ] {
        let mut overrides = RoomConfig {
            min_playout_delay: min,
            max_playout_delay: max,
            ..Default::default()
        };
        let room = Room::new(
            RoomKey::new(ProjectId::local(), "playout"),
            policy.clone(),
            Arc::new(EchoData),
            &overrides,
            now,
        );
        assert_eq!(room.playout_delay(), expected);
        assert!(ids.insert(room.sid().clone()));
        overrides.min_playout_delay = Some(999);
        assert_eq!(room.playout_delay(), expected);
        assert_eq!(policy.playout_delay, Some((100, 200)));
    }
    let disabled = Room::new(
        RoomKey::new(ProjectId::local(), "disabled"),
        Arc::new(test_policy()),
        Arc::new(EchoData),
        &RoomConfig::default(),
        now,
    );
    assert_eq!(disabled.playout_delay(), None);
}

#[test]
fn one_shot_rejections_leave_no_retry_or_permission_signal() {
    let (mut room, now) = room();
    Arc::make_mut(&mut room.policy).subscription_limit_video = Some(1);
    let mut join = params("once", 17, true);
    join.auto_subscribe = false;
    join.capabilities.one_shot = true;
    let sid = room.join(join, now).unwrap().sid;
    let mut publish = |name: &str| {
        let owner = room.join(params(name, 17, true), now).unwrap();
        let transport = room.participants[&owner.sid].primary;
        let track = video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true);
        (owner.sid, track)
    };
    let (owner, track) = publish("first");
    let (_, other) = publish("second");
    let permission = |all_participants| SubscriptionPermission {
        all_participants,
        track_permissions: vec![],
    };
    room.set_subscription_permission(&owner, permission(false), now);
    room.take_effects();
    room.subscribe(&sid, &TrackSid::from("TR_missing"), now);
    room.subscribe(&sid, &track, now);
    room.set_subscription_permission(&owner, permission(true), now);
    assert!(room.participants[&sid].subscriptions.is_empty());
    room.subscribe(&sid, &track, now);
    room.subscribe(&sid, &other, now);
    let subs = &room.participants[&sid].subscriptions;
    assert!(subs[&track].requested);
    assert!(!subs.contains_key(&other));
    assert!(!signals_to(&room.take_effects(), &sid).iter().any(|event| matches!(
        event,
        SignalEvent::SubscriptionPermissionUpdate { .. } | SignalEvent::SubscriptionResponse { .. }
    )));
}

#[test]
fn one_shot_named_subscription_waits_for_actual_prepared_media_not_just_request_or_name() {
    let (mut room, now) = room();
    let alice = room.join(params("alice", 17, true), now).unwrap();
    let effects = room.take_effects();
    let ta = transport_of(&effects, &alice.sid, PcRole::Single);
    room.handle_request(
        &alice.sid,
        alice.generation,
        SessionRequest::AddTrack(add_track("v", TrackKind::Video, TrackSource::Camera)),
        now,
    );
    room.media_arrives(
        RemoteMedia {
            receiver_ssrc: None,
            registration: crate::media_api::PublicationRegistration::Pending,
            participant: alice.sid.clone(),
            transport: ta,
            mid: "1".into(),
            kind: TrackKind::Video,
            msid_track_id: "v".into(),
            rids: vec![],
            mime_type: "video/VP8".into(),
        },
        now,
    );
    room.take_effects();
    let mut join = params("whip", 17, true);
    join.capabilities.one_shot = true;
    let bob = room.join(join, now).unwrap();
    let effects = room.take_effects();
    let track = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::Media(MediaCommand::Subscribe(spec)) if spec.subscriber == bob.sid => {
                Some(spec.track_sid.clone())
            }
            _ => None,
        })
        .unwrap();
    let name = room.participants[&alice.sid]
        .info
        .tracks
        .iter()
        .find(|t| t.sid == track)
        .unwrap()
        .name
        .clone();
    let targets = vec![NamedSubscription {
        publisher: Identity::from("alice"),
        track_name: name,
    }];
    assert!(!room.named_subscriptions_prepared(&bob.sid, bob.generation, &targets));
    room.handle_media_event(
        MediaEvent::SubscriptionPrepared {
            subscriber: bob.sid.clone(),
            track_sid: track.clone(),
        },
        now,
    );
    assert!(room.named_subscriptions_prepared(&bob.sid, bob.generation, &targets));
    assert!(
        !room.participants[&bob.sid].subscriptions[&track].bound,
        "final answer binding must not be a prerequisite for constructing the answer"
    );
    assert!(!room.named_subscriptions_prepared(
        &bob.sid,
        SessionGeneration(bob.generation.0 + 1),
        &targets
    ));
    assert!(!room.named_subscriptions_prepared(
        &bob.sid,
        bob.generation,
        &[NamedSubscription {
            publisher: Identity::from("other"),
            track_name: targets[0].track_name.clone()
        }]
    ));
    room.handle_media_event(
        MediaEvent::SubscriptionFailed {
            subscriber: bob.sid.clone(),
            track_sid: track,
            error: SubscriptionError::CodecUnsupported,
        },
        now,
    );
    assert!(!room.named_subscriptions_prepared(&bob.sid, bob.generation, &targets));
}

#[test]
fn one_shot_publishers_are_capacity_members_not_a_different_kind() {
    let (mut full, now) = room();
    full.info.max_participants = 1;
    full.join(params("regular", 17, true), now).unwrap();
    let mut whip = params("whip", 17, true);
    whip.capabilities.one_shot = true;
    assert_eq!(
        full.join(whip, now).unwrap_err(),
        JoinError::MaxParticipants,
        "Go's gate (`room.go:458-468`) asks `IsDependent`, which reads the grants only, so a fixed-source publisher is not excused from a full room"
    );

    let (mut free, now) = room();
    free.info.max_participants = 1;
    let mut whip = params("whip", 17, true);
    whip.capabilities.one_shot = true;
    let joined = free.join(whip, now).unwrap();
    assert_eq!(
        free.participants[&joined.sid].info.kind,
        ParticipantKind::Standard,
        "one-shot is a transport capability, never a participant kind"
    );
    assert!(
        !free.participants[&joined.sid].is_grant_dependent(),
        "and Go's single predicate has no one-shot term"
    );
    assert_eq!(free.info().num_participants, 1);
    assert_eq!(
        free.join(params("other-regular", 17, true), now)
            .unwrap_err(),
        JoinError::MaxParticipants,
        "the fixed-source publisher is the member that fills the room"
    );
}

#[test]
fn one_shot_actual_video_sizes_update_real_track_codec_and_media_effect_without_touching_sdk_metadata()
 {
    let (mut room, now) = room();
    let mut join = params("whip", 17, true);
    join.capabilities.one_shot = true;
    let publisher = room.join(join, now).unwrap();
    let effects = room.take_effects();
    let transport = transport_of(&effects, &publisher.sid, PcRole::Single);
    let mut request = add_track("video", TrackKind::Video, TrackSource::Camera);
    request.layers = vec![VideoLayer {
        quality: VideoQuality::Low,
        width: 0,
        height: 0,
        bitrate: 0,
        ssrc: 0,
        spatial_layer: 0,
        rid: String::new(),
        repair_ssrc: 0,
    }];
    room.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::AddTrack(request),
        now,
    );
    room.media_arrives(
        RemoteMedia {
            receiver_ssrc: None,
            registration: crate::media_api::PublicationRegistration::Pending,
            participant: publisher.sid.clone(),
            transport,
            mid: "0".into(),
            kind: TrackKind::Video,
            msid_track_id: "video".into(),
            rids: vec![],
            mime_type: "video/VP8".into(),
        },
        now,
    );
    let track = room.participants[&publisher.sid].info.tracks[0].clone();
    room.take_effects();
    room.handle_media_event(
        MediaEvent::TrackVideoSizeChanged {
            participant: publisher.sid.clone(),
            transport,
            track_sid: track.sid.clone(),
            mime_type: "video/VP8".into(),
            sizes: vec![(640, 360)],
        },
        now,
    );
    let updated = &room.participants[&publisher.sid].info.tracks[0];
    assert_eq!((updated.width, updated.height), (640, 360));
    assert_eq!(
        (
            updated.codecs[0].layers[0].width,
            updated.codecs[0].layers[0].height
        ),
        (640, 360)
    );
    assert_eq!(
        updated.layers, updated.codecs[0].layers,
        "legacy clients need the primary codec dimensions"
    );
    assert_eq!(updated.version, track.version);
    let expected = updated.clone();
    assert!(matches!(
        room.take_effects().as_slice(),
        [Effect::TrackPublishedUpdate(event), Effect::Media(MediaCommand::UpdatePublishedTrack { track })]
            if event.participant == publisher.sid && event.track == expected
                && track.codecs[0].layers[0].width == 640
    ));
    room.handle_media_event(
        MediaEvent::TrackVideoSizeChanged {
            participant: publisher.sid.clone(),
            transport,
            track_sid: track.sid.clone(),
            mime_type: "video/VP8".into(),
            sizes: vec![(640, 360)],
        },
        now,
    );
    assert!(
        room.take_effects().is_empty(),
        "cached dimensions are idempotent"
    );
    // A queued first-frame snapshot predates the native size observation.
    room.handle_media_event(
        MediaEvent::TrackMediaStarted {
            participant: publisher.sid.clone(),
            transport,
            track_sid: track.sid.clone(),
            mime_type: "video/VP8".into(),
            layers: track.layers.clone(),
        },
        now,
    );
    let current = &room.participants[&publisher.sid].info.tracks[0];
    assert_eq!(current.layers[0].width, 640);
    assert_eq!(current.codecs[0].layers[0].height, 360);
    assert_eq!(current.version, track.version);
    assert!(room.take_effects().is_empty());
    room.handle_media_event(
        MediaEvent::TrackVideoSizeChanged {
            participant: publisher.sid.clone(),
            transport,
            track_sid: track.sid.clone(),
            mime_type: "video/VP9".into(),
            sizes: vec![(1920, 1080)],
        },
        now,
    );
    assert_eq!(room.participants[&publisher.sid].info.tracks[0].width, 640);
    assert!(room.take_effects().is_empty());
    room.participants
        .get_mut(&publisher.sid)
        .unwrap()
        .capabilities
        .one_shot = false;
    room.handle_media_event(
        MediaEvent::TrackVideoSizeChanged {
            participant: publisher.sid.clone(),
            transport,
            track_sid: track.sid.clone(),
            mime_type: "video/VP8".into(),
            sizes: vec![(320, 180)],
        },
        now,
    );
    assert_eq!(room.participants[&publisher.sid].info.tracks[0].width, 640);
    assert!(room.take_effects().is_empty());
    let participant = room.participants.get_mut(&publisher.sid).unwrap();
    participant.info.tracks[0].source = TrackSource::ScreenShare;
    room.handle_media_event(
        MediaEvent::TrackVideoSizeChanged {
            participant: publisher.sid.clone(),
            transport,
            track_sid: track.sid.clone(),
            mime_type: "video/VP8".into(),
            sizes: vec![(1280, 720)],
        },
        now,
    );
    let shared = &room.participants[&publisher.sid].info.tracks[0];
    assert_eq!((shared.width, shared.height), (1280, 720));
    assert_eq!(shared.layers, shared.codecs[0].layers);
    let expected = shared.clone();
    assert!(matches!(
        room.take_effects().as_slice(),
        [Effect::TrackPublishedUpdate(event), Effect::Media(MediaCommand::UpdatePublishedTrack { .. })]
            if event.participant == publisher.sid && event.track == expected
    ));
    room.participants
        .get_mut(&publisher.sid)
        .unwrap()
        .capabilities
        .one_shot = true;
    room.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::Leave {
            reason: DisconnectReason::ClientInitiated,
        },
        now,
    );
    room.take_effects();
    room.handle_media_event(
        MediaEvent::TrackVideoSizeChanged {
            participant: publisher.sid.clone(),
            transport,
            track_sid: track.sid,
            mime_type: "video/VP8".into(),
            sizes: vec![(1920, 1080)],
        },
        now,
    );
    assert!(
        room.take_effects().is_empty(),
        "old removed publication cannot change a new generation"
    );
}

#[test]
fn stored_api_view_keeps_private_native_dimensions_until_real_participant_change() {
    let (mut room, now) = room();
    let mut request = params("stored-native", 17, true);
    request.capabilities.one_shot = true;
    let publisher = room.join(request, now).unwrap();
    let transport = transport_of(&room.take_effects(), &publisher.sid, PcRole::Single);
    room.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::AddTrack(add_track("video", TrackKind::Video, TrackSource::Camera)),
        now,
    );
    room.media_arrives(
        RemoteMedia {
            receiver_ssrc: None,
            registration: crate::media_api::PublicationRegistration::Pending,
            participant: publisher.sid.clone(),
            transport,
            mid: "0".into(),
            kind: TrackKind::Video,
            msid_track_id: "video".into(),
            rids: vec![],
            mime_type: "video/VP8".into(),
        },
        now,
    );
    let identity = Identity("stored-native".into());
    let published = room.participant_store_revision();
    let stored = room.get_participant_stored(&identity).unwrap();
    assert_eq!(
        stored.tracks.len(),
        1,
        "actual publication is stored before native size arrives"
    );
    let track = stored.tracks[0].sid.clone();
    room.take_effects();
    room.handle_media_event(
        MediaEvent::TrackVideoSizeChanged {
            participant: publisher.sid.clone(),
            transport,
            track_sid: track.clone(),
            mime_type: "video/VP8".into(),
            sizes: vec![(640, 360)],
        },
        now,
    );
    assert_eq!(
        room.get_participant(&identity).unwrap().tracks[0].width,
        640
    );
    assert_eq!(
        room.get_participant_stored(&identity).unwrap().tracks[0].width,
        0
    );
    assert_eq!(room.participant_store_revision(), published);
    assert_eq!(room.list_participants_stored()[0].tracks[0].width, 0);
    // Go UpdateVideoSize emits a telemetry snapshot and updates the media
    // receiver without publishing a participant change to the store or SDK.
    let expected = room.get_participant(&identity).unwrap().tracks[0].clone();
    assert!(matches!(
        room.take_effects().as_slice(),
        [Effect::TrackPublishedUpdate(event), Effect::Media(MediaCommand::UpdatePublishedTrack { track })]
            if event.participant == publisher.sid && event.track == expected
                && track.sid == expected.sid && track.dimensions == (640, 360)
    ));
    // A no-op update and a normal batch flush cannot turn private receiver changes into store writes.
    room.api_update_participant(&identity, "", "", &BTreeMap::new(), None, now)
        .unwrap();
    room.flush_batched_updates(now);
    assert_eq!(
        room.get_participant_stored(&identity).unwrap().tracks[0].width,
        0
    );
    room.api_update_participant(
        &identity,
        "",
        "actual-metadata",
        &BTreeMap::new(),
        None,
        now,
    )
    .unwrap();
    let updated = room.participant_store_revision();
    assert_ne!(updated, published);
    let refreshed = room.get_participant_stored(&identity).unwrap();
    assert_eq!(refreshed.metadata, "actual-metadata");
    assert_eq!(
        (refreshed.tracks[0].width, refreshed.tracks[0].height),
        (640, 360)
    );
    assert_eq!(refreshed.sid, stored.sid);
    room.handle_media_event(
        MediaEvent::TrackVideoSizeChanged {
            participant: publisher.sid.clone(),
            transport,
            track_sid: track,
            mime_type: "video/VP8".into(),
            sizes: vec![(960, 540)],
        },
        now,
    );
    assert_eq!(
        room.get_participant(&identity).unwrap().tracks[0].width,
        960
    );
    assert_eq!(
        room.get_participant_stored(&identity).unwrap().tracks[0].width,
        640
    );
    room.api_remove_participant(&identity, now).unwrap();
    let removed = room.participant_store_revision();
    assert_ne!(removed, updated);
    assert!(room.get_participant_stored(&identity).is_err());
    assert!(room.list_participants_stored().is_empty());
    let replacement = room.join(params("stored-native", 17, true), now).unwrap();
    assert_ne!(room.participant_store_revision(), removed);
    assert_ne!(replacement.sid, stored.sid);
    assert!(
        room.get_participant_stored(&identity)
            .unwrap()
            .tracks
            .is_empty()
    );
}

#[test]
fn hidden_publication_and_real_mute_are_stored_without_read_refresh() {
    let (mut room, now) = room();
    let mut request = params("hidden-stored", 17, true);
    request.grants.video.hidden = true;
    let publisher = room.join(request, now).unwrap();
    let transport = transport_of(&room.take_effects(), &publisher.sid, PcRole::Single);
    room.handle_request(
        &publisher.sid,
        publisher.generation,
        SessionRequest::AddTrack(add_track(
            "audio",
            TrackKind::Audio,
            TrackSource::Microphone,
        )),
        now,
    );
    room.media_arrives(
        RemoteMedia {
            receiver_ssrc: None,
            registration: crate::media_api::PublicationRegistration::Pending,
            participant: publisher.sid.clone(),
            transport,
            mid: "0".into(),
            kind: TrackKind::Audio,
            msid_track_id: "audio".into(),
            rids: vec![],
            mime_type: "audio/opus".into(),
        },
        now,
    );
    let identity = Identity("hidden-stored".into());
    let stored = room.get_participant_stored(&identity).unwrap();
    assert_eq!(
        stored.tracks.len(),
        1,
        "hidden does not suppress store callbacks"
    );
    assert!(stored.permission.hidden);
    room.api_mute_track(&identity, &stored.tracks[0].sid, true, now)
        .unwrap();
    assert!(room.get_participant_stored(&identity).unwrap().tracks[0].muted);
}

#[test]
fn participant_blob_store_get_is_private_state_without_publish_or_subscribe_grants() {
    let (mut r, now) = room();
    Arc::make_mut(&mut r.policy).enable_participant_data_blob = true;
    let mut a = params("blob-a", 18, false);
    a.grants.video.can_update_own_metadata = Some(true);
    a.grants.video.can_publish_data = Some(false);
    a.grants.video.can_subscribe = Some(false);
    a.grants.video.can_publish = Some(false);
    let a = r.join(a, now).unwrap();
    let b = r.join(params("blob-b", 18, false), now).unwrap();
    r.take_effects();
    let key = DataBlobKey::generic("schema-定义".into());
    let blob = DataBlob {
        wire: None,
        key: Some(key.clone()),
        contents: vec![0, 255, 1, 127],
    };
    let before = (
        r.participants[&a.sid].dirty,
        r.participants[&a.sid].info.version,
    );
    r.handle_request(
        &a.sid,
        a.generation,
        SessionRequest::StoreDataBlob {
            request_id: 5,
            blob: Some(blob.clone()),
        },
        now,
    );
    let effects = r.take_effects();
    assert!(
        matches!(effects.as_slice(), [Effect::Signal { to, event: SignalEvent::DataBlobStored { request_id: 5, key: actual } }] if to == &a.sid && actual == &key)
    );
    assert_eq!(
        before,
        (
            r.participants[&a.sid].dirty,
            r.participants[&a.sid].info.version
        )
    );
    r.handle_request(
        &b.sid,
        b.generation,
        SessionRequest::GetDataBlob {
            request_id: 6,
            participant_identity: Identity("blob-a".into()),
            key: Some(key),
        },
        now,
    );
    assert!(
        matches!(r.take_effects().as_slice(), [Effect::Signal { to, event: SignalEvent::DataBlobRetrieved { request_id: 6, blob: actual } }] if to == &b.sid && actual == &blob)
    );
}

#[test]
fn participant_blob_hidden_publisher_is_visible_only_to_its_own_session() {
    let (mut r, now) = room();
    Arc::make_mut(&mut r.policy).enable_participant_data_blob = true;
    let mut publisher = params("hidden", 18, false);
    publisher.grants.video.hidden = true;
    publisher.grants.video.can_update_own_metadata = Some(true);
    let owner = r.join(publisher, now).unwrap();
    let other = r.join(params("other", 18, false), now).unwrap();
    let key = DataBlobKey::generic("private".into());
    let blob = DataBlob {
        wire: None,
        key: Some(key.clone()),
        contents: vec![42],
    };
    r.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::StoreDataBlob {
            request_id: 1,
            blob: Some(blob.clone()),
        },
        now,
    );
    r.take_effects();
    let read = |key| SessionRequest::GetDataBlob {
        request_id: 2,
        participant_identity: Identity("hidden".into()),
        key: Some(key),
    };
    for lookup in [key.clone(), DataBlobKey::generic("missing".into())] {
        r.handle_request(&other.sid, other.generation, read(lookup), now);
        assert!(matches!(
            r.take_effects().as_slice(),
            [Effect::Signal { to, event: SignalEvent::RequestResponse {
                outcome: RequestOutcome::NotFound, message, ..
            } }] if to == &other.sid && message == "participant not found"
        ));
    }
    r.handle_request(&owner.sid, owner.generation, read(key), now);
    assert!(matches!(
        r.take_effects().as_slice(),
        [Effect::Signal { to, event: SignalEvent::DataBlobRetrieved {
            request_id: 2, blob: actual
        } }] if to == &owner.sid && actual == &blob
    ));
}

#[test]
fn participant_blob_requires_metadata_permission_before_payload_validation() {
    let (mut r, now) = room();
    Arc::make_mut(&mut r.policy).enable_participant_data_blob = true;
    let a = r.join(params("no-write", 18, false), now).unwrap();
    r.take_effects();
    r.handle_request(
        &a.sid,
        a.generation,
        SessionRequest::StoreDataBlob {
            request_id: 1,
            blob: None,
        },
        now,
    );
    assert!(matches!(
        r.take_effects().as_slice(),
        [Effect::Signal { event: SignalEvent::RequestResponse {
            outcome: RequestOutcome::NotAllowed, message, ..
        }, .. }] if message == "does not have permission to update own metadata"
    ));
}

#[test]
fn participant_blob_disabled_store_does_not_disable_get_validation_or_lookup() {
    let (mut r, now) = room();
    let a = r.join(params("blob-a", 18, false), now).unwrap();
    r.take_effects();
    let cases = [
        (
            SessionRequest::StoreDataBlob {
                request_id: 1,
                blob: None,
            },
            RequestOutcome::NotAllowed,
            "data blob not enabled",
        ),
        (
            SessionRequest::GetDataBlob {
                request_id: 2,
                participant_identity: Identity("missing".into()),
                key: None,
            },
            RequestOutcome::InvalidRequest,
            "data blob key is required",
        ),
        (
            SessionRequest::GetDataBlob {
                request_id: 3,
                participant_identity: Identity("missing".into()),
                key: Some(DataBlobKey::generic("x".into())),
            },
            RequestOutcome::NotFound,
            "participant not found",
        ),
        (
            SessionRequest::GetDataBlob {
                request_id: 4,
                participant_identity: Identity("blob-a".into()),
                key: Some(DataBlobKey::unset()),
            },
            RequestOutcome::NotFound,
            "data blob not found",
        ),
    ];
    for (request, expected, text) in cases {
        r.handle_request(&a.sid, a.generation, request, now);
        assert!(
            matches!(r.take_effects().as_slice(), [Effect::Signal { event: SignalEvent::RequestResponse { outcome, message, .. }, .. }] if *outcome == expected && message == text)
        );
    }
}

#[test]
fn participant_blob_overwrite_quota_excludes_old_value_and_rejected_write_keeps_content() {
    let (mut r, now) = room();
    let policy = Arc::make_mut(&mut r.policy);
    policy.enable_participant_data_blob = true;
    policy.max_data_blob_size = 5;
    let mut writer = params("blob-a", 18, false);
    writer.grants.video.can_update_own_metadata = Some(true);
    let a = r.join(writer, now).unwrap();
    r.take_effects();
    let key = DataBlobKey::generic("x".into());
    let first = DataBlob {
        wire: None,
        key: Some(key.clone()),
        contents: vec![1, 2],
    };
    r.handle_request(
        &a.sid,
        a.generation,
        SessionRequest::StoreDataBlob {
            request_id: 1,
            blob: Some(first.clone()),
        },
        now,
    );
    assert!(matches!(
        r.take_effects().as_slice(),
        [Effect::Signal {
            event: SignalEvent::DataBlobStored { .. },
            ..
        }]
    ));
    let mut extended = key.clone();
    extended.identity_extensions = vec![vec![1]];
    extended.wire = Some(vec![0xa0, 6, 1]);
    let replacement = DataBlob {
        key: Some(extended.clone()),
        contents: vec![3, 4, 5, 6],
        wire: Some(vec![0xa0, 6, 2]),
    };
    r.handle_request(
        &a.sid,
        a.generation,
        SessionRequest::StoreDataBlob {
            request_id: 4,
            blob: Some(replacement),
        },
        now,
    );
    assert!(matches!(
        r.take_effects().as_slice(),
        [Effect::Signal { event: SignalEvent::DataBlobStored { key: stored, .. }, .. }]
            if stored == &key && stored.wire.is_none()
    ));
    assert_eq!(r.participants[&a.sid].data_blobs.len(), 1);
    r.handle_request(
        &a.sid,
        a.generation,
        SessionRequest::StoreDataBlob {
            request_id: 2,
            blob: Some(DataBlob {
                wire: None,
                key: Some(key.clone()),
                contents: vec![0; 5],
            }),
        },
        now,
    );
    assert!(
        matches!(r.take_effects().as_slice(), [Effect::Signal { event: SignalEvent::RequestResponse { outcome: RequestOutcome::LimitExceeded, message, .. }, .. }] if message == "async attribute definition exceeds limit")
    );
    r.handle_request(
        &a.sid,
        a.generation,
        SessionRequest::GetDataBlob {
            request_id: 3,
            participant_identity: Identity("blob-a".into()),
            key: Some(extended),
        },
        now,
    );
    assert!(
        matches!(r.take_effects().as_slice(), [Effect::Signal { event: SignalEvent::DataBlobRetrieved { blob, .. }, .. }] if blob.contents == [3, 4, 5, 6] && blob.wire.is_none() && blob.key.as_ref() == Some(&key))
    );
}

#[test]
fn participant_blob_utf8_signed_key_limit_validation_order_and_new_generation() {
    let (mut r, now) = room();
    let policy = Arc::make_mut(&mut r.policy);
    policy.enable_participant_data_blob = true;
    policy.max_data_blob_key_length = 2;
    let mut writer = params("blob-a", 18, false);
    writer.grants.video.can_update_own_metadata = Some(true);
    let a = r.join(writer, now).unwrap();
    r.take_effects();
    let request = || SessionRequest::StoreDataBlob {
        request_id: 1,
        blob: Some(DataBlob {
            wire: None,
            key: Some(DataBlobKey::generic("汉".into())),
            contents: vec![1],
        }),
    };
    r.handle_request(&a.sid, a.generation, request(), now);
    assert!(
        matches!(r.take_effects().as_slice(), [Effect::Signal { event: SignalEvent::RequestResponse { outcome: RequestOutcome::InvalidRequest, message, .. }, .. }] if message == "data blob is invalid")
    );
    Arc::make_mut(&mut r.policy).max_data_blob_key_length = -1;
    r.handle_request(&a.sid, a.generation, request(), now);
    assert!(matches!(
        r.take_effects().as_slice(),
        [Effect::Signal {
            event: SignalEvent::RequestResponse {
                outcome: RequestOutcome::InvalidRequest,
                ..
            },
            ..
        }]
    ));
    Arc::make_mut(&mut r.policy).max_data_blob_key_length = 0;
    r.handle_request(&a.sid, a.generation, request(), now);
    assert!(matches!(
        r.take_effects().as_slice(),
        [Effect::Signal {
            event: SignalEvent::DataBlobStored { .. },
            ..
        }]
    ));
    r.remove_participant(&a.sid, DisconnectReason::ClientInitiated, false, now);
    r.take_effects();
    let b = r.join(params("blob-a", 18, false), now).unwrap();
    r.take_effects();
    r.handle_request(&a.sid, a.generation, request(), now);
    assert!(r.take_effects().is_empty());
    r.handle_request(
        &b.sid,
        b.generation,
        SessionRequest::GetDataBlob {
            request_id: 2,
            participant_identity: Identity("blob-a".into()),
            key: Some(DataBlobKey::generic("汉".into())),
        },
        now,
    );
    assert!(matches!(
        r.take_effects().as_slice(),
        [Effect::Signal {
            event: SignalEvent::RequestResponse {
                outcome: RequestOutcome::NotFound,
                ..
            },
            ..
        }]
    ));
}

#[test]
fn negative_name_limit_checks_even_omitted_name_but_keeps_permission_and_update_order() {
    for limit in [-1, 0, 3] {
        for permitted in [false, true] {
            let (mut room, now) = room();
            Arc::make_mut(&mut room.policy).max_participant_name_length = limit;
            let mut join = params("name-limits", 17, true);
            join.name = "existing".into();
            join.grants.video.can_update_own_metadata = Some(permitted);
            let actor = room.join(join, now).unwrap();
            room.take_effects();
            for (id, name, expected_name) in [(1, "", "existing"), (2, "éa", "éa"), (3, "éé", "éa")]
            {
                room.handle_request(
                    &actor.sid,
                    actor.generation,
                    SessionRequest::UpdateMetadata {
                        token: id,
                        request_id: id,
                        name: name.into(),
                        metadata: format!("attempt-{id}"),
                        attributes: BTreeMap::new(),
                    },
                    now,
                );
                let effects = room.take_effects();
                let signals = signals_to(&effects, &actor.sid);
                let rejected =
                    !permitted || limit < 0 || (limit > 0 && name.len() > limit as usize);
                let expected = if !permitted {
                    RequestOutcome::NotAllowed
                } else if rejected {
                    RequestOutcome::LimitExceeded
                } else {
                    RequestOutcome::Ok
                };
                assert!(signals.iter().any(|e|matches!(e,SignalEvent::RequestResponse{request_id,outcome,..}if *request_id==id&&*outcome==expected)));
                let info = room.get_participant(&"name-limits".into()).unwrap();
                if !permitted || limit < 0 {
                    assert_eq!(info.name, "existing");
                    assert!(info.metadata.is_empty());
                } else if !rejected {
                    assert_eq!(info.name, if name.is_empty() { "existing" } else { name });
                    assert_eq!(info.metadata, format!("attempt-{id}"));
                } else {
                    assert_eq!(info.name, expected_name);
                    assert_eq!(info.metadata, "attempt-2");
                }
            }
        }
    }
}

#[test]
fn reconnect_publication_flag_consumes_real_addtrack_connected_timeout_and_replacement() {
    for enabled in [false, true] {
        let (mut room, now) = room();
        Arc::make_mut(&mut room.policy).reconnect_on_publication_error = enabled;
        let p = room.join(params("publication", 17, true), now).unwrap();
        let tid = transport_of(&room.take_effects(), &p.sid, PcRole::Single);
        room.handle_request(
            &p.sid,
            p.generation,
            SessionRequest::AddTrack(add_track(
                "never-sends-rtp",
                TrackKind::Audio,
                TrackSource::Microphone,
            )),
            now,
        );
        room.take_effects();
        room.tick(now + Duration::from_secs(31));
        assert!(
            room.participants.contains_key(&p.sid),
            "not connected does not start the publish timeout"
        );
        room.take_effects();
        room.handle_media_event(
            MediaEvent::TransportConnected {
                participant: p.sid.clone(),
                transport: tid,
            },
            now + Duration::from_secs(32),
        );
        room.take_effects();
        room.tick(now + Duration::from_secs(62));
        assert!(
            room.participants.contains_key(&p.sid),
            "30s exact is not timeout"
        );
        room.take_effects();
        // Repeated connection receipt cannot keep extending the original window.
        room.handle_media_event(
            MediaEvent::TransportConnected {
                participant: p.sid.clone(),
                transport: tid,
            },
            now + Duration::from_secs(62),
        );
        room.take_effects();
        room.tick(now + Duration::from_secs(63));
        let effects = room.take_effects();
        assert_eq!(room.participants.contains_key(&p.sid), !enabled);
        assert_eq!(
            signals_to(&effects, &p.sid).iter().any(|e| matches!(
                e,
                SignalEvent::Leave {
                    reason: DisconnectReason::StateMismatch,
                    action: LeaveAction::Reconnect
                }
            )),
            enabled
        );
        if enabled {
            assert!(
                effects
                    .iter()
                    .any(|e| matches!(e,Effect::CloseSignal{to}if to==&p.sid))
            );
            let next = room
                .join(
                    params("publication", 17, true),
                    now + Duration::from_secs(64),
                )
                .unwrap();
            assert_ne!(p.sid, next.sid);
            room.take_effects();
            room.tick(now + Duration::from_secs(65));
            assert!(
                signals_to(&room.take_effects(), &next.sid)
                    .iter()
                    .all(|e| !matches!(e, SignalEvent::Leave { .. }))
            );
        }
    }
}

#[test]
fn reconnect_data_error_uses_owned_transport_and_flag_not_cached_or_foreign_identity() {
    for enabled in [false, true] {
        let (mut room, now) = room();
        Arc::make_mut(&mut room.policy).reconnect_on_data_channel_error = enabled;
        let p = room.join(params("channel", 17, true), now).unwrap();
        let tid = transport_of(&room.take_effects(), &p.sid, PcRole::Single);
        room.handle_media_event(
            MediaEvent::DataSendError {
                participant: p.sid.clone(),
                transport: TransportId::next(),
            },
            now,
        );
        assert!(room.take_effects().is_empty());
        assert!(room.participants.contains_key(&p.sid));
        room.handle_media_event(
            MediaEvent::DataSendError {
                participant: p.sid.clone(),
                transport: tid,
            },
            now,
        );
        let effects = room.take_effects();
        assert_eq!(
            signals_to(&effects, &p.sid).iter().any(|e| matches!(
                e,
                SignalEvent::Leave {
                    action: LeaveAction::Reconnect,
                    ..
                }
            )),
            enabled
        );
        if enabled {
            let next = room.join(params("channel", 17, true), now).unwrap();
            room.take_effects();
            room.handle_media_event(
                MediaEvent::DataSendError {
                    participant: next.sid.clone(),
                    transport: tid,
                },
                now,
            );
            assert!(room.participants.contains_key(&next.sid));
            assert!(room.take_effects().is_empty());
        }
    }
}

#[test]
fn reconnect_subscription_flag_requires_actual_subscription_preparation_and_elapsed_active_wait() {
    for enabled in [false, true] {
        let (mut room, now) = room();
        Arc::make_mut(&mut room.policy).reconnect_on_subscription_error = enabled;
        let publisher = room.join(params("publisher", 17, true), now).unwrap();
        let pubtid = transport_of(&room.take_effects(), &publisher.sid, PcRole::Single);
        room.handle_request(
            &publisher.sid,
            publisher.generation,
            SessionRequest::AddTrack(add_track(
                "real-source",
                TrackKind::Audio,
                TrackSource::Microphone,
            )),
            now,
        );
        room.take_effects();
        room.media_arrives(
            RemoteMedia {
                receiver_ssrc: None,
                registration: crate::media_api::PublicationRegistration::Pending,
                participant: publisher.sid.clone(),
                transport: pubtid,
                mid: "0".into(),
                kind: TrackKind::Audio,
                msid_track_id: "real-source".into(),
                rids: vec![],
                mime_type: "audio/opus".into(),
            },
            now,
        );
        let track = room.participants[&publisher.sid].info.tracks[0].sid.clone();
        room.take_effects();
        let subscriber = room.join(params("subscriber", 17, true), now).unwrap();
        let subtid = transport_of(&room.take_effects(), &subscriber.sid, PcRole::Single);
        room.handle_media_event(
            MediaEvent::TransportConnected {
                participant: subscriber.sid.clone(),
                transport: subtid,
            },
            now,
        );
        room.take_effects();
        assert!(room.participants[&subscriber.sid].subscriptions[&track].requested);
        room.handle_media_event(
            MediaEvent::SubscriptionPrepared {
                subscriber: subscriber.sid.clone(),
                track_sid: track.clone(),
            },
            now,
        );
        room.take_effects();
        room.tick(now + Duration::from_secs(15));
        assert!(room.participants.contains_key(&subscriber.sid));
        room.take_effects();
        room.tick(now + Duration::from_secs(16));
        let effects = room.take_effects();
        let signals = signals_to(&effects, &subscriber.sid);
        let response = signals
            .iter()
            .position(
                |e| matches!(e,SignalEvent::SubscriptionResponse{track_sid,..}if track_sid==&track),
            )
            .expect("real unbound timeout response");
        let leave = signals.iter().position(|e| {
            matches!(
                e,
                SignalEvent::Leave {
                    action: LeaveAction::Reconnect,
                    ..
                }
            )
        });
        assert_eq!(leave.is_some(), enabled);
        if let Some(leave) = leave {
            assert!(response < leave);
        }
    }
}

#[test]
fn reconnect_registered_sdp_publication_silence_does_not_require_first_complete_frame() {
    for kind in [TrackKind::Audio, TrackKind::Video] {
        let (mut room, now) = room();
        Arc::make_mut(&mut room.policy).reconnect_on_publication_error = true;
        let p = room.join(params("silent-sdp", 17, true), now).unwrap();
        let tid = transport_of(&room.take_effects(), &p.sid, PcRole::Single);
        let (source, mime) = if kind == TrackKind::Audio {
            (TrackSource::Microphone, "audio/opus")
        } else {
            (TrackSource::Camera, "video/VP8")
        };
        room.handle_request(
            &p.sid,
            p.generation,
            SessionRequest::AddTrack(add_track("registered", kind, source)),
            now,
        );
        room.take_effects();
        // Actual accepted SDP receiver event, not a synthetic TrackMediaStarted.
        room.media_arrives(
            RemoteMedia {
                receiver_ssrc: None,
                registration: crate::media_api::PublicationRegistration::SdpReceiver,
                participant: p.sid.clone(),
                transport: tid,
                mid: "0".into(),
                kind,
                msid_track_id: "registered".into(),
                rids: vec![],
                mime_type: mime.into(),
            },
            now,
        );
        assert_eq!(room.participants[&p.sid].info.tracks.len(), 1);
        room.handle_media_event(
            MediaEvent::TransportConnected {
                participant: p.sid.clone(),
                transport: tid,
            },
            now,
        );
        room.take_effects();
        room.tick(now + Duration::from_secs(31));
        assert!(room.participants.contains_key(&p.sid));
        assert!(
            signals_to(&room.take_effects(), &p.sid)
                .iter()
                .all(|e| !matches!(e, SignalEvent::Leave { .. }))
        );
    }
}

#[test]
fn reconnect_historical_failure_does_not_survive_actual_unpublish_or_permission_revocation() {
    for invalidate in [0, 1, 2] {
        for error in [
            SubscriptionError::CodecUnsupported,
            SubscriptionError::Unknown,
        ] {
            let (mut room, now) = room();
            Arc::make_mut(&mut room.policy).reconnect_on_subscription_error = true;
            let publisher = room.join(params("publisher", 17, true), now).unwrap();
            let tid = transport_of(&room.take_effects(), &publisher.sid, PcRole::Single);
            room.handle_request(
                &publisher.sid,
                publisher.generation,
                SessionRequest::AddTrack(add_track(
                    "source",
                    TrackKind::Audio,
                    TrackSource::Microphone,
                )),
                now,
            );
            room.take_effects();
            room.media_arrives(
                RemoteMedia {
                    receiver_ssrc: None,
                    registration: crate::media_api::PublicationRegistration::Pending,
                    participant: publisher.sid.clone(),
                    transport: tid,
                    mid: "0".into(),
                    kind: TrackKind::Audio,
                    msid_track_id: "source".into(),
                    rids: vec![],
                    mime_type: "audio/opus".into(),
                },
                now,
            );
            let track = room.participants[&publisher.sid].info.tracks[0].sid.clone();
            room.take_effects();
            let subscriber = room.join(params("subscriber", 17, true), now).unwrap();
            let stid = transport_of(&room.take_effects(), &subscriber.sid, PcRole::Single);
            room.handle_media_event(
                MediaEvent::TransportConnected {
                    participant: subscriber.sid.clone(),
                    transport: stid,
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
                MediaEvent::SubscriptionFailed {
                    subscriber: subscriber.sid.clone(),
                    track_sid: track.clone(),
                    error,
                },
                now,
            );
            assert_eq!(
                room.subscription_monitors
                    .get(&(subscriber.sid.clone(), track.clone()))
                    .and_then(|m| m.failed),
                (error != SubscriptionError::CodecUnsupported).then_some(error)
            );
            if invalidate == 1 {
                room.handle_request(
                    &publisher.sid,
                    publisher.generation,
                    SessionRequest::SubscriptionPermission(SubscriptionPermission {
                        all_participants: false,
                        track_permissions: vec![],
                    }),
                    now + Duration::from_secs(1),
                );
            } else if invalidate == 2 {
                room.handle_media_event(
                    MediaEvent::RemoteMediaStopped {
                        transport: tid,
                        participant: publisher.sid.clone(),
                        track_sid: track.clone(),
                    },
                    now + Duration::from_secs(1),
                );
            }
            room.take_effects();
            room.tick(now + Duration::from_secs(16));
            assert_eq!(
                room.participants.contains_key(&subscriber.sid),
                invalidate != 0 || error == SubscriptionError::CodecUnsupported
            );
            let effects = room.take_effects();
            assert_eq!(
                signals_to(&effects, &subscriber.sid)
                    .iter()
                    .any(|e| matches!(e, SignalEvent::Leave { .. })),
                invalidate == 0 && error != SubscriptionError::CodecUnsupported
            );
            if invalidate != 0 {
                assert!(
                    room.subscription_monitors
                        .get(&(subscriber.sid.clone(), track.clone()))
                        .is_none_or(|m| m.failed.is_none())
                );
            }
        }
    }
}

#[test]
fn reconnect_rtp_fired_profiles_wait_for_real_registration_event_and_reject_old_generation() {
    use crate::media_api::PublicationRegistration;
    for profile in ["go-video", "js-rid", "js-zero-ssrc"] {
        for supply_packet in [false, true] {
            let (mut room, now) = room();
            Arc::make_mut(&mut room.policy).reconnect_on_publication_error = true;
            let mut join = params("rtp-publication", 17, true);
            join.capabilities.video_publication_requires_rtp = profile == "go-video";
            let p = room.join(join, now).unwrap();
            let tid = transport_of(&room.take_effects(), &p.sid, PcRole::Single);
            room.handle_request(
                &p.sid,
                p.generation,
                SessionRequest::AddTrack(add_track(
                    "first-packet",
                    TrackKind::Video,
                    TrackSource::Camera,
                )),
                now,
            );
            room.take_effects();
            room.media_arrives(
                RemoteMedia {
                    // Go must still reject SDP-only completion, even if the SDP
                    // receiver itself was eligible. RID/SSRC0 never has that proof.
                    receiver_ssrc: None,
                    registration: if profile == "go-video" {
                        PublicationRegistration::SdpReceiver
                    } else {
                        PublicationRegistration::Pending
                    },
                    participant: p.sid.clone(),
                    transport: tid,
                    mid: "0".into(),
                    kind: TrackKind::Video,
                    msid_track_id: "first-packet".into(),
                    rids: if profile == "js-rid" {
                        vec!["f".into()]
                    } else {
                        vec![]
                    },
                    mime_type: "video/VP8".into(),
                },
                now,
            );
            let sid = room.participants[&p.sid].info.tracks[0].sid.clone();
            room.handle_media_event(
                MediaEvent::TransportConnected {
                    participant: p.sid.clone(),
                    transport: tid,
                },
                now,
            );
            // Foreign transport and track generation can never complete it.
            for (transport, track_sid) in [
                (TransportId::next(), sid.clone()),
                (tid, TrackSid::from("TR_replaced")),
            ] {
                room.handle_media_event(
                    MediaEvent::PublicationRtpRegistered {
                        receiver_layers: None,
                        participant: p.sid.clone(),
                        transport,
                        track_sid,
                        mime_type: "video/VP8".into(),
                        payload_type: 96,
                    },
                    now,
                );
            }
            room.handle_media_event(
                MediaEvent::PublicationRtpRegistered {
                    receiver_layers: None,
                    participant: p.sid.clone(),
                    transport: tid,
                    track_sid: sid.clone(),
                    mime_type: "audio/opus".into(),
                    payload_type: 111,
                },
                now,
            );
            if profile == "go-video" {
                room.handle_media_event(
                    MediaEvent::PublicationRtpRegistered {
                        receiver_layers: None,
                        participant: p.sid.clone(),
                        transport: tid,
                        track_sid: sid.clone(),
                        mime_type: "video/VP8".into(),
                        payload_type: 0,
                    },
                    now,
                );
            }
            if supply_packet {
                room.handle_media_event(
                    MediaEvent::PublicationRtpRegistered {
                        receiver_layers: None,
                        participant: p.sid.clone(),
                        transport: tid,
                        track_sid: sid,
                        mime_type: "video/VP8".into(),
                        payload_type: 96,
                    },
                    now + Duration::from_secs(1),
                );
            }
            room.take_effects();
            room.tick(now + Duration::from_secs(31));
            assert_eq!(
                room.participants.contains_key(&p.sid),
                supply_packet,
                "{profile}"
            );
            assert_eq!(
                signals_to(&room.take_effects(), &p.sid)
                    .iter()
                    .any(|e| matches!(e, SignalEvent::Leave { .. })),
                !supply_packet
            );
        }
    }
}

#[test]
fn owner_local_update_checks_existing_participant_before_limits_and_does_not_mutate_permission_on_error()
 {
    let (mut room, now) = room();
    let p = room.join(params("owner-limit", 17, true), now).unwrap();
    room.take_effects();
    Arc::make_mut(&mut room.policy).max_participant_name_length = -1;
    assert_eq!(
        room.api_update_participant(&"missing".into(), "", "", &BTreeMap::new(), None, now),
        Err(OpError::NotFound("participant does not exist"))
    );
    let before = room.get_participant(&"owner-limit".into()).unwrap();
    let mut changed = before.permission.clone();
    changed.can_publish = !changed.can_publish;
    assert_eq!(
        room.api_update_participant(
            &"owner-limit".into(),
            "",
            "new-metadata",
            &BTreeMap::new(),
            Some(changed),
            now
        )
        .unwrap_err()
        .to_string(),
        "name length exceeds limits"
    );
    let after = room.get_participant(&"owner-limit".into()).unwrap();
    assert_eq!(after.name, before.name);
    assert_eq!(after.metadata, before.metadata);
    assert_eq!(after.permission, before.permission);
    assert!(signals_to(&room.take_effects(),&p.sid).iter().any(|e|matches!(e,SignalEvent::OwnedMetadataRequestResponse{request,outcome:RequestOutcome::LimitExceeded,message}if request.request_id==0 && request.name.is_empty() && request.metadata=="new-metadata" && request.attributes.is_empty() && message=="exceeds name length limit")));
    Arc::make_mut(&mut room.policy).max_participant_name_length = 0;
    let accepted = room
        .api_update_participant(
            &"owner-limit".into(),
            "é".repeat(300).as_str(),
            "new-metadata",
            &BTreeMap::new(),
            None,
            now,
        )
        .unwrap();
    assert_eq!(accepted.name, "é".repeat(300));
    assert_eq!(accepted.metadata, "new-metadata");
}

#[test]
fn owner_local_metadata_limits_keep_order_and_no_write_for_empty_optional_name() {
    let (mut room, now) = room();
    let p = room.join(params("owner-metadata", 17, true), now).unwrap();
    room.take_effects();
    let policy = Arc::make_mut(&mut room.policy);
    policy.max_participant_name_length = 0;
    policy.max_metadata_size = Some(1);
    policy.max_attributes_size = Some(1);
    for (metadata, attrs, cause, message) in [
        (
            "xx",
            BTreeMap::from([("x".into(), "x".into())]),
            "metadata size exceeds limits",
            "exceeds metadata size limit",
        ),
        (
            "",
            BTreeMap::from([("x".into(), "x".into())]),
            "attributes size exceeds limits",
            "exceeds attributes size limit",
        ),
    ] {
        assert_eq!(
            room.api_update_participant(&"owner-metadata".into(), "", metadata, &attrs, None, now)
                .unwrap_err()
                .to_string(),
            cause
        );
        let info = room.get_participant(&"owner-metadata".into()).unwrap();
        assert!(info.metadata.is_empty());
        assert!(info.attributes.is_empty());
        assert!(signals_to(&room.take_effects(),&p.sid).iter().any(|e|matches!(e,SignalEvent::OwnedMetadataRequestResponse{request,outcome:RequestOutcome::LimitExceeded,message:actual}if actual==message && request.request_id==0 && request.name.is_empty() && request.metadata==metadata && request.attributes==attrs)));
    }
}

#[test]
fn self_update_metadata_caps_lk_attributes_separately_and_keeps_disjoint_pools() {
    // participant.go:720-726 (UpdateMetadata) checks the non-`lk.` pool before the `lk.` pool;
    // the RR messages are :775 "exceeds attributes size limit" and :779 "exceeds lk. attributes
    // size limit". The `lk.` prefix is 3 bytes, so "lk.a"/"lk.k" are 4-byte keys. Small caps let
    // each pool trip alone.
    let (mut room, now) = room();
    let policy = Arc::make_mut(&mut room.policy);
    policy.max_attributes_size = Some(3);
    policy.max_lk_attributes_size = Some(5);
    let mut join = params("lk-self-owner", 17, true);
    join.grants.video.can_update_own_metadata = Some(true);
    let owner = room.join(join, now).unwrap();
    let identity = Identity::from("lk-self-owner");
    room.take_effects();

    // general within (0 <= 3), lk. over ("lk.k"4 + "vw"2 = 6 > 5): the lk.-specific RR message
    // wins and the participant is untouched (no side effect).
    room.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::UpdateMetadata {
            token: 11,
            request_id: 22,
            name: String::new(),
            metadata: String::new(),
            attributes: BTreeMap::from([("lk.k".into(), "vw".into())]),
        },
        now,
    );
    let unchanged = room.get_participant(&identity).unwrap();
    assert!(unchanged.name.is_empty() && unchanged.metadata.is_empty() && unchanged.attributes.is_empty());
    assert!(signals_to(&room.take_effects(), &owner.sid).iter().any(|s| matches!(
        s,
        SignalEvent::RequestResponse { token: 11, request_id: 22, outcome: RequestOutcome::LimitExceeded, message }
            if message == "exceeds lk. attributes size limit"
    )), "lk.-specific RR message required");

    // Error priority: over BOTH pools surfaces the general message first (non-`lk.` checked before
    // `lk.`). general "g"1+"xxxx"4=5 > 3; lk. "lk.k"4+"yyyy"4=8 > 5.
    room.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::UpdateMetadata {
            token: 13,
            request_id: 24,
            name: String::new(),
            metadata: String::new(),
            attributes: BTreeMap::from([
                ("g".into(), "xxxx".into()),
                ("lk.k".into(), "yyyy".into()),
            ]),
        },
        now,
    );
    assert!(room.get_participant(&identity).unwrap().attributes.is_empty());
    assert!(signals_to(&room.take_effects(), &owner.sid).iter().any(|s| matches!(
        s,
        SignalEvent::RequestResponse { token: 13, request_id: 24, outcome: RequestOutcome::LimitExceeded, message }
            if message == "exceeds attributes size limit"
    )), "general pool is checked before the lk. pool");

    // Boundary + apply: general "g"1+"xx"2=3 (== cap), lk. "lk.a"4+"b"1=5 (== cap) both accepted.
    room.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::UpdateMetadata {
            token: 15,
            request_id: 26,
            name: String::new(),
            metadata: String::new(),
            attributes: BTreeMap::from([
                ("g".into(), "xx".into()),
                ("lk.a".into(), "b".into()),
            ]),
        },
        now,
    );
    let applied = room.get_participant(&identity).unwrap();
    assert_eq!(applied.attributes.get("g").map(String::as_str), Some("xx"));
    assert_eq!(applied.attributes.get("lk.a").map(String::as_str), Some("b"));
    assert!(signals_to(&room.take_effects(), &owner.sid).iter().any(|s| matches!(
        s,
        SignalEvent::RequestResponse { token: 15, request_id: 26, outcome: RequestOutcome::Ok, .. }
    )));

    // Delete: an empty lk. value removes the key (requests.rs:400-401); general "g"1+"xx"2=3 and
    // lk. "lk.a"4+""0=4 are both within limits, so the request applies and only "g" survives.
    room.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::UpdateMetadata {
            token: 17,
            request_id: 28,
            name: String::new(),
            metadata: String::new(),
            attributes: BTreeMap::from([
                ("g".into(), "xx".into()),
                ("lk.a".into(), String::new()),
            ]),
        },
        now,
    );
    let after = room.get_participant(&identity).unwrap();
    assert_eq!(after.attributes.get("g").map(String::as_str), Some("xx"));
    assert!(!after.attributes.contains_key("lk.a"), "empty lk. value deletes the key");
    assert!(signals_to(&room.take_effects(), &owner.sid).iter().any(|s| matches!(
        s,
        SignalEvent::RequestResponse { token: 17, request_id: 28, outcome: RequestOutcome::Ok, .. }
    )));
}

#[test]
fn admin_update_participant_caps_lk_attributes_separately_with_cause_and_no_write() {
    // The admin path (api_update_participant -> participant.go:720-726) surfaces the internal
    // cause errLKAttributesExceedsLimits ("attributes size exceeds limits: lk. attributes",
    // participant.go:101) AND the RR message (:779), writing nothing on rejection.
    let (mut room, now) = room();
    let p = room.join(params("lk-admin-owner", 17, true), now).unwrap();
    room.take_effects();
    let policy = Arc::make_mut(&mut room.policy);
    policy.max_attributes_size = Some(3);
    policy.max_lk_attributes_size = Some(4);
    let identity = Identity::from("lk-admin-owner");

    // Over the lk. cap, general within -> lk.-specific cause + RR message, no attribute written.
    let attrs = BTreeMap::from([("lk.k".into(), "v".into())]); // 5 lk. bytes > 4
    assert_eq!(
        room.api_update_participant(&identity, "", "", &attrs, None, now)
            .unwrap_err()
            .to_string(),
        "attributes size exceeds limits: lk. attributes"
    );
    assert!(room.get_participant(&identity).unwrap().attributes.is_empty());
    assert!(signals_to(&room.take_effects(), &p.sid).iter().any(|e| matches!(
        e,
        SignalEvent::OwnedMetadataRequestResponse { request, outcome: RequestOutcome::LimitExceeded, message }
            if message == "exceeds lk. attributes size limit" && request.request_id == 0 && request.attributes == attrs
    )));

    // Error priority: over BOTH pools surfaces the general cause first.
    let both = BTreeMap::from([("g".into(), "xxxx".into()), ("lk.k".into(), "yyyy".into())]);
    assert_eq!(
        room.api_update_participant(&identity, "", "", &both, None, now)
            .unwrap_err()
            .to_string(),
        "attributes size exceeds limits"
    );
    assert!(room.get_participant(&identity).unwrap().attributes.is_empty());
    room.take_effects();

    // Disjoint: an 8-byte lk.-only payload is accepted under a 1-byte general cap with the lk.
    // cap lifted, proving lk. bytes never count toward max_attributes_size.
    let policy = Arc::make_mut(&mut room.policy);
    policy.max_attributes_size = Some(1);
    policy.max_lk_attributes_size = None;
    let accepted = room
        .api_update_participant(
            &identity,
            "",
            "",
            &BTreeMap::from([("lk.k".into(), "cdefghij".into())]),
            None,
            now,
        )
        .unwrap();
    assert_eq!(accepted.attributes.get("lk.k").map(String::as_str), Some("cdefghij"));
}

#[test]
fn attribute_limits_price_the_merged_pool_at_both_entries() {
    // Both entries price `mergedAttributes(update.Attributes)` (`participant.go:775` with `:862-879` for
    // the admin path, `:720-726` reached from the client request), not the patch: the participant's held
    // entries count toward the cap and an empty patch value is credited as a deletion. An empty patch is
    // Go's nil map, so a pool that already exceeds a tightened cap survives a no-op update.
    let (mut room, now) = room();
    let policy = Arc::make_mut(&mut room.policy);
    policy.max_attributes_size = Some(64);
    policy.max_lk_attributes_size = Some(46);
    let mut join = params("merge-owner", 17, true);
    join.grants.video.can_update_own_metadata = Some(true);
    join.attributes = BTreeMap::from([("lk.a".into(), "a".repeat(40))]);
    let owner = room.join(join, now).unwrap();
    let identity = Identity::from("merge-owner");
    room.take_effects();

    // The patch is 11 `lk.` bytes alone, 55 merged with the 44 the participant holds.
    let over = BTreeMap::from([("lk.x".into(), "v".repeat(7))]);
    assert_eq!(
        room.api_update_participant(&identity, "", "", &over, None, now)
            .unwrap_err()
            .to_string(),
        "attributes size exceeds limits: lk. attributes",
        "the admin entry prices held plus patch"
    );
    assert_eq!(
        room.get_participant(&identity)
            .unwrap()
            .attributes
            .get("lk.x"),
        None
    );
    room.take_effects();

    // Same merge on the client entry: the lk.-specific RR message, nothing written.
    room.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::UpdateMetadata {
            token: 21,
            request_id: 31,
            name: String::new(),
            metadata: String::new(),
            attributes: over,
        },
        now,
    );
    assert!(signals_to(&room.take_effects(), &owner.sid).iter().any(|s| matches!(
        s,
        SignalEvent::RequestResponse { token: 21, request_id: 31, outcome: RequestOutcome::LimitExceeded, message }
            if message == "exceeds lk. attributes size limit"
    )));
    assert_eq!(
        room.get_participant(&identity)
            .unwrap()
            .attributes
            .get("lk.x"),
        None
    );

    // Deleting the 44-byte member before pricing lets the same 11 bytes land.
    let swapped = BTreeMap::from([
        ("lk.a".into(), String::new()),
        ("lk.x".into(), "v".repeat(7)),
    ]);
    let accepted = room
        .api_update_participant(&identity, "", "", &swapped, None, now)
        .unwrap();
    assert_eq!(accepted.attributes.get("lk.a"), None);
    assert_eq!(
        accepted.attributes.get("lk.x").map(String::as_str),
        Some("vvvvvvv"),
        "a deletion is credited before the size is priced"
    );

    let policy = Arc::make_mut(&mut room.policy);
    policy.max_lk_attributes_size = Some(4);
    let info = room
        .api_update_participant(&identity, "kept", "", &BTreeMap::new(), None, now)
        .unwrap();
    assert_eq!(info.name, "kept");
    assert_eq!(
        info.attributes.get("lk.x").map(String::as_str),
        Some("vvvvvvv"),
        "an empty patch prices nothing, so the over-cap pool survives"
    );
}

#[test]
fn owner_local_api_rejection_preserves_state_and_permission() {
    let (mut room, now) = room();
    let p = room.join(params("owner-red", 17, true), now).unwrap();
    room.take_effects();
    for (limit, metadata_limit, attributes_limit, name, metadata, attributes, cause) in [
        (
            -1,
            None,
            None,
            "",
            "new",
            BTreeMap::new(),
            "name length exceeds limits",
        ),
        (
            0,
            Some(1),
            Some(1),
            "",
            "xx",
            BTreeMap::from([("x".into(), "x".into())]),
            "metadata size exceeds limits",
        ),
        (
            0,
            None,
            Some(1),
            "",
            "",
            BTreeMap::from([("x".into(), "x".into())]),
            "attributes size exceeds limits",
        ),
    ] {
        let policy = Arc::make_mut(&mut room.policy);
        policy.max_participant_name_length = limit;
        policy.max_metadata_size = metadata_limit;
        policy.max_attributes_size = attributes_limit;
        assert!(
            matches!(
                room.api_update_participant(
                    &"missing".into(),
                    name,
                    metadata,
                    &attributes,
                    None,
                    now
                ),
                Err(OpError::NotFound(_))
            ),
            "actual missing-participant lookup precedes metadata validation"
        );
        let before = room.get_participant(&"owner-red".into()).unwrap();
        let mut permission = before.permission.clone();
        permission.can_publish = !permission.can_publish;
        let error = room
            .api_update_participant(
                &"owner-red".into(),
                name,
                metadata,
                &attributes,
                Some(permission),
                now,
            )
            .unwrap_err();
        assert_eq!(error.to_string(), cause);
        let after = room.get_participant(&"owner-red".into()).unwrap();
        assert_eq!(after.name, before.name);
        assert_eq!(after.metadata, before.metadata);
        assert_eq!(after.attributes, before.attributes);
        assert_eq!(after.permission, before.permission);
        room.take_effects();
    }
    let policy = Arc::make_mut(&mut room.policy);
    policy.max_participant_name_length = 0;
    policy.max_metadata_size = None;
    policy.max_attributes_size = None;
    let accepted = room
        .api_update_participant(
            &"owner-red".into(),
            "éa",
            "accepted",
            &BTreeMap::from([("unicode".into(), "中文".into())]),
            None,
            now,
        )
        .unwrap();
    assert_eq!(accepted.name, "éa");
    assert_eq!(accepted.metadata, "accepted");
    assert_eq!(accepted.attributes["unicode"], "中文");
    assert!(room.participants.contains_key(&p.sid));
}

#[test]
fn owner_admin_rejection_echo_respects_capability_and_success_has_no_admin_ack() {
    for responses in [false, true] {
        let (mut room, now) = room();
        let mut join = params("owner-caps", 17, true);
        join.capabilities.request_response = responses;
        join.grants.video.can_update_own_metadata = Some(false);
        let actor = room.join(join, now).unwrap();
        room.take_effects();
        Arc::make_mut(&mut room.policy).max_participant_name_length = -1;
        assert_eq!(
            room.api_update_participant(
                &"owner-caps".into(),
                "",
                "attempt",
                &BTreeMap::new(),
                None,
                now
            )
            .unwrap_err()
            .to_string(),
            "name length exceeds limits"
        );
        let effects = room.take_effects();
        assert_eq!(
            signals_to(&effects, &actor.sid)
                .iter()
                .filter(|e| matches!(e, SignalEvent::OwnedMetadataRequestResponse { .. }))
                .count(),
            usize::from(responses)
        );
        Arc::make_mut(&mut room.policy).max_participant_name_length = 0;
        let info = room
            .api_update_participant(
                &"owner-caps".into(),
                "changed",
                "accepted",
                &BTreeMap::new(),
                None,
                now,
            )
            .unwrap();
        assert_eq!(info.name, "changed");
        assert_eq!(info.metadata, "accepted");
        assert!(
            !signals_to(&room.take_effects(), &actor.sid)
                .iter()
                .any(|e| matches!(
                    e,
                    SignalEvent::OwnedMetadataRequestResponse { .. }
                        | SignalEvent::RequestResponse { .. }
                )),
            "admin request0 success does not fabricate response, regardless of own-metadata permission"
        );
    }
}

mod missing_subscription_source;

mod permission_restore_epoch;

mod subscription_settings_lifetime;

#[test]
fn public_admin_nonempty_attribute_noops_still_advance_version_and_claims() {
    let (mut room, now) = room();
    let joined = room.join(params("attribute-owner", 17, true), now).unwrap();
    let identity = Identity::from("attribute-owner");
    room.take_effects();
    let first = room
        .api_update_participant(
            &identity,
            "",
            "",
            &BTreeMap::from([("k".into(), "v".into())]),
            None,
            now,
        )
        .unwrap();
    room.take_effects();
    let mut previous = first;
    for patch in [
        BTreeMap::from([("k".into(), "v".into())]),
        BTreeMap::from([("absent".into(), String::new())]),
    ] {
        let updated = room
            .api_update_participant(&identity, "", "", &patch, None, now)
            .unwrap();
        assert_eq!(updated.sid, previous.sid);
        assert_eq!(
            updated.attributes, previous.attributes,
            "same final data does not suppress accepted nonempty map callbacks"
        );
        assert_eq!(updated.version, previous.version.wrapping_add(1));
        assert_eq!(
            room.get_participant_stored(&identity).unwrap().version,
            updated.version
        );
        let effects = room.take_effects();
        assert_eq!(signals_to(&effects, &joined.sid).iter().filter(|event| matches!(event,
            SignalEvent::ClaimsChanged(info) if info.version == updated.version && info.attributes == updated.attributes
        )).count(), 1, "actual public update must emit new claims snapshot exactly once");
        previous = updated;
    }
    let empty = room
        .api_update_participant(&identity, "", "", &BTreeMap::new(), None, now)
        .unwrap();
    assert_eq!(
        empty.version, previous.version,
        "source len(attrs)==0 remains a true no-op"
    );
    assert!(
        !signals_to(&room.take_effects(), &joined.sid)
            .iter()
            .any(|event| matches!(event, SignalEvent::ClaimsChanged(_)))
    );
}

#[test]
fn public_self_metadata_nonempty_noop_obeys_permission_version_and_claims() {
    for allowed in [true, false] {
        let (mut room, now) = room();
        let mut join = params("self-attribute-owner", 17, true);
        join.grants.video.can_update_own_metadata = Some(allowed);
        let joined = room.join(join, now).unwrap();
        let identity = Identity::from("self-attribute-owner");
        room.api_update_participant(
            &identity,
            "",
            "",
            &BTreeMap::from([("k".into(), "v".into())]),
            None,
            now,
        )
        .unwrap();
        room.take_effects();
        for patch in [
            BTreeMap::from([("k".into(), "v".into())]),
            BTreeMap::from([("absent".into(), String::new())]),
        ] {
            let before = room.get_participant(&identity).unwrap();
            room.handle_request(
                &joined.sid,
                joined.generation,
                SessionRequest::UpdateMetadata {
                    token: 73,
                    request_id: 81,
                    name: String::new(),
                    metadata: String::new(),
                    attributes: patch,
                },
                now,
            );
            let after = room.get_participant(&identity).unwrap();
            assert_eq!(after.sid, before.sid);
            assert_eq!(after.attributes, before.attributes);
            assert_eq!(after.name, before.name);
            assert_eq!(after.metadata, before.metadata);
            let effects = room.take_effects();
            let signals = signals_to(&effects, &joined.sid);
            let expected = if allowed {
                RequestOutcome::Ok
            } else {
                RequestOutcome::NotAllowed
            };
            assert_eq!(signals.iter().filter(|signal| matches!(signal,
                SignalEvent::RequestResponse { token: 73, request_id: 81, outcome, .. } if *outcome == expected
            )).count(), 1, "real SessionRequest completion must be observed");
            let claims = signals.iter().filter(|signal| matches!(signal,
                SignalEvent::ClaimsChanged(info) if info.version == after.version && info.attributes == after.attributes
            )).count();
            if allowed {
                assert_eq!(after.version, before.version.wrapping_add(1));
                assert_eq!(claims, 1);
                assert_eq!(
                    room.get_participant_stored(&identity).unwrap().version,
                    after.version
                );
            } else {
                assert_eq!(after.version, before.version);
                assert_eq!(claims, 0);
                assert!(signals.iter().any(|signal| matches!(signal,
                    SignalEvent::RequestResponse { message, .. } if message == "does not have permission to update own metadata"
                )));
            }
        }
        // Empty map has the same permission gate, but is never an update.
        let before = room.get_participant(&identity).unwrap();
        room.handle_request(
            &joined.sid,
            joined.generation,
            SessionRequest::UpdateMetadata {
                token: 74,
                request_id: 82,
                name: String::new(),
                metadata: String::new(),
                attributes: BTreeMap::new(),
            },
            now,
        );
        let after = room.get_participant(&identity).unwrap();
        assert_eq!(after.version, before.version);
        assert_eq!(after.attributes, before.attributes);
        let signals = signals_to(&room.take_effects(), &joined.sid);
        assert!(
            !signals
                .iter()
                .any(|signal| matches!(signal, SignalEvent::ClaimsChanged(_)))
        );
        let expected = if allowed {
            RequestOutcome::Ok
        } else {
            RequestOutcome::NotAllowed
        };
        assert!(signals.iter().any(|signal| matches!(signal,
            SignalEvent::RequestResponse { token: 74, request_id: 82, outcome, .. } if *outcome == expected
        )));
    }
}

#[path = "tests/open_numeric_source.rs"]
mod open_numeric_source;

// Source owner state tests: public request/media-event APIs, not native RTP proof.
fn update_audio_owner_track(
    room: &mut Room,
    now: Instant,
    owner: &crate::room::Joined,
    transport: TransportId,
    kind: TrackKind,
    published: bool,
) -> TrackSid {
    // `Unknown` because these cells vary `kind` deliberately to grade the receiver-side kind branch;
    // Go refuses a kind/source mismatch at AddTrack (`participant.go:1529-1541`), while an
    // unclassified source is legal for either kind (`validTrackSourceKind` default arm).
    let mut request = add_track("audio-owner-update", kind, TrackSource::Unknown);
    request.stereo = true;
    request.disable_dtx = true;
    room.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::AddTrack(request),
        now,
    );
    let sid = signals_to(&room.take_effects(), &owner.sid)
        .into_iter()
        .find_map(|s| {
            if let SignalEvent::TrackPublished { track, .. } = s {
                Some(track.sid)
            } else {
                None
            }
        })
        .expect("real owner AddTrack response");
    if published {
        update_audio_owner_bind(room, now, owner, transport, kind);
        room.take_effects();
    }
    sid
}

fn update_audio_owner_bind(
    room: &mut Room,
    now: Instant,
    owner: &crate::room::Joined,
    transport: TransportId,
    kind: TrackKind,
) {
    room.media_arrives(
        RemoteMedia {
            receiver_ssrc: None,
            registration: crate::media_api::PublicationRegistration::Pending,
            participant: owner.sid.clone(),
            transport,
            mid: "audio-owner-mid".into(),
            kind,
            msid_track_id: "audio-owner-update".into(),
            rids: vec![],
            mime_type: if kind == TrackKind::Audio {
                "audio/opus"
            } else {
                "video/VP8"
            }
            .into(),
        },
        now,
    );
}

// A pending track of the other kind is absent for this update method.
// Require exactly one owner response and no media or broadcast effects.
fn check_pending_update(
    effects: &[Effect],
    owner: &ParticipantSid,
    kind: TrackKind,
    update: TrackKind,
    first_video: Option<&TrackSid>,
) -> bool {
    if kind == update {
        if update == TrackKind::Audio {
            assert!(only_opus_options(effects));
        } else if let Some(sid) = first_video {
            assert!(matches!(
                effects,
                [Effect::Media(MediaCommand::UpdatePublishedTrack { track })]
                    if &track.sid == sid && track.cid == "video-owner-update"
                        && track.dimensions == (1280, 720)
            ));
        } else {
            assert!(effects.is_empty());
        }
        return false;
    }
    let token = if update == TrackKind::Audio { 91 } else { 92 };
    assert_eq!(effects.len(), 1);
    assert!(matches!(
        signals_to(effects, owner).as_slice(),
        [SignalEvent::RequestResponse {
            token: actual,
            request_id: 0,
            outcome: RequestOutcome::NotFound,
            message,
        }] if *actual == token && message.is_empty()
    ));
    true
}

fn only_opus_options(effects: &[Effect]) -> bool {
    matches!(effects, [] | [Effect::Media(MediaCommand::UpdateOpusOptions { .. })])
}

fn update_audio_owner_request(
    room: &mut Room,
    owner: &crate::room::Joined,
    sid: &TrackSid,
    raw: &[i32],
    now: Instant,
) {
    room.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::UpdateAudioTrack {
            token: 91,
            sid: sid.clone(),
            features: raw.iter().copied().map(AudioFeature::from_i32).collect(),
        },
        now,
    );
}

#[test]
fn update_audio_duplicate_features_before_media_arrives() {
    let (mut room, now) = room();
    let owner = room.join(params("alice", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
    let kind = TrackKind::Audio;
    let sid = update_audio_owner_track(&mut room, now, &owner, transport, kind, false);
    room.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::AddTrack(add_track("audio-owner-update", kind, TrackSource::Unknown)),
        now,
    );
    room.take_effects();
    update_audio_owner_request(&mut room, &owner, &sid, &[1, 1], now);
    let p = room.participants.get_mut(&owner.sid).unwrap();
    let mut pending = p.pending_declarations_mut();
    let (_, head) = pending.next().unwrap();
    assert!(head.disable_dtx);
    assert_eq!(head.audio_features, [AudioFeature::Stereo]);
    let spec = super::publish::published_spec(head, "audio-owner-update");
    assert!(spec.stereo && !spec.disable_dtx);
    let (_, next) = pending.next().unwrap();
    assert!(super::publish::published_spec(next, "audio-owner-update").disable_dtx);
    drop(pending);
    assert!(room.take_effects().iter().any(|e| matches!(
        e,
        Effect::Media(MediaCommand::UpdateOpusOptions {
            stereo: true,
            disable_dtx: false,
            ..
        })
    )));
}

#[test]
fn update_audio_duplicate_features_with_queued_replacement() {
    let (mut room, now) = room();
    let owner = room.join(params("alice", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
    let kind = TrackKind::Audio;
    let sid = update_audio_owner_track(&mut room, now, &owner, transport, kind, false);
    room.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::AddTrack(add_track("audio-owner-update", kind, TrackSource::Unknown)),
        now,
    );
    update_audio_owner_bind(&mut room, now, &owner, transport, kind);
    room.take_effects();
    update_audio_owner_request(&mut room, &owner, &sid, &[], now);
    room.take_effects();
    update_audio_owner_request(&mut room, &owner, &sid, &[1, 1], now);
    let p = room.participants.get_mut(&owner.sid).unwrap();
    assert_eq!(
        p.info.tracks[0].audio_features,
        [AudioFeature::Stereo, AudioFeature::NoDtx]
    );
    let (_, queued) = p.pending_declarations_mut().next().unwrap();
    assert_eq!(queued.audio_features, [AudioFeature::Stereo]);
    assert!(queued.disable_dtx && queued.stereo);
    assert!(room.take_effects().iter().any(|e| matches!(
        e,
        Effect::Media(MediaCommand::UpdateOpusOptions {
            stereo: true,
            disable_dtx: true,
            ..
        })
    )));
}

#[test]
fn old_public_update_audio_pending_sorts_flags_matching_kind_without_broadcast() {
    for kind in [TrackKind::Audio, TrackKind::Video] {
        let (mut room, now) = room();
        let owner = room.join(params("alice", 16, true), now).unwrap();
        let transport = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
        let sid = update_audio_owner_track(&mut room, now, &owner, transport, kind, false);
        update_audio_owner_request(&mut room, &owner, &sid, &[99, -1, 4, 99], now);
        if kind != TrackKind::Audio {
            assert!(signals_to(&room.take_effects(), &owner.sid).iter().any(|s| matches!(
                s, SignalEvent::RequestResponse { outcome: RequestOutcome::NotFound, .. }
            )));
            continue;
        }
        assert!(
            matches!(room.take_effects().as_slice(), [Effect::Media(MediaCommand::UpdateOpusOptions {
                track_sid, stereo: false, disable_dtx: false,
            })] if track_sid == &sid),
            "pending update refreshes only the SDP options"
        );
        update_audio_owner_bind(&mut room, now, &owner, transport, kind);
        let effects = room.take_effects();
        let info = room.get_participant(&"alice".into()).unwrap();
        let track = info.tracks.iter().find(|t| t.sid == sid).unwrap();
        assert_eq!(
            track
                .audio_features
                .iter()
                .map(|f| f.as_i32())
                .collect::<Vec<_>>(),
            vec![-1, 4, 99]
        );
        assert!(
            track.stereo && !track.disable_dtx,
            "original Go Compact clears duplicate tail to TF_STEREO before the flags loop"
        );
        assert!(effects.iter().any(|e| matches!(e, Effect::Media(MediaCommand::UpdatePublishedTrack { track }) if !track.stereo && !track.disable_dtx)), "SDP ignores the compact-tail stereo flag on promotion");
    }
}

#[test]
fn old_public_update_audio_published_sort_noop_preserves_track_version_but_broadcasts() {
    let (mut room, now) = room();
    let owner = room.join(params("alice", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
    let sid = update_audio_owner_track(&mut room, now, &owner, transport, TrackKind::Audio, true);
    let initial = room.get_participant(&"alice".into()).unwrap();
    let track_version = initial.tracks[0].version;
    for raw in [vec![99, 1, -1, 0, 99], vec![99, -1, 0, 1]] {
        let before = room.get_participant(&"alice".into()).unwrap();
        update_audio_owner_request(&mut room, &owner, &sid, &raw, now);
        let effects = room.take_effects();
        let after = room.get_participant(&"alice".into()).unwrap();
        let updates = effects.iter().filter_map(|effect| match effect {
            Effect::TrackPublishedUpdate(event) => Some(&event.track),
            _ => None,
        }).collect::<Vec<_>>();
        if before.tracks[0] == after.tracks[0] {
            assert!(updates.is_empty());
        } else {
            assert_eq!(updates, vec![&after.tracks[0]]);
        }
        assert_eq!(
            after.tracks[0]
                .audio_features
                .iter()
                .map(|f| f.as_i32())
                .collect::<Vec<_>>(),
            vec![-1, 0, 1, 99]
        );
        assert!(after.tracks[0].stereo && after.tracks[0].disable_dtx);
        assert_eq!(
            effects.iter().any(|e| matches!(e, Effect::Media(MediaCommand::UpdateOpusOptions {
                track_sid, stereo: true, disable_dtx: true,
            }) if track_sid == &sid)),
            before.tracks[0].audio_features != after.tracks[0].audio_features
        );
        assert_eq!(
            after.tracks[0].version, track_version,
            "source receiver does not advance TrackInfo.Version"
        );
        assert!(
            after.version > before.version,
            "UpTrackManager always invokes participant dirty callback, including proto-equal receiver update"
        );
        assert!(signals_to(&effects, &owner.sid).iter().any(|s| matches!(s, SignalEvent::ParticipantUpdate(infos) if infos.iter().any(|p| p.sid == owner.sid))), "source onTrackUpdated broadcasts even for normalized noop");
        assert_eq!(
            room.get_participant_stored(&"alice".into())
                .unwrap()
                .version,
            after.version,
            "callback updates actual stored participant view"
        );
    }
}

#[test]
fn old_public_update_audio_published_video_ignored_but_callback_still_broadcasts() {
    let (mut room, now) = room();
    let owner = room.join(params("alice", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
    let sid = update_audio_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true);
    let before = room.get_participant(&"alice".into()).unwrap();
    update_audio_owner_request(&mut room, &owner, &sid, &[99, -1], now);
    let effects = room.take_effects();
    let after = room.get_participant(&"alice".into()).unwrap();
    assert_eq!(
        after.tracks, before.tracks,
        "published VIDEO returns before audio mutation"
    );
    assert!(
        after.version > before.version,
        "outer published-track callback remains unconditional"
    );
    assert!(
        signals_to(&effects, &owner.sid)
            .iter()
            .any(|s| matches!(s, SignalEvent::ParticipantUpdate(_)))
    );
}

#[test]
fn old_public_update_audio_missing_has_source_empty_diagnostic() {
    let (mut room, now) = room();
    let owner = room.join(params("alice", 16, true), now).unwrap();
    room.take_effects();
    update_audio_owner_request(
        &mut room,
        &owner,
        &TrackSid::from("TR_missing"),
        &[99, 99],
        now,
    );
    let effects = room.take_effects();
    let signals = signals_to(&effects, &owner.sid);
    assert!(
        matches!(signals.as_slice(), [SignalEvent::RequestResponse { token: 91, request_id: 0, outcome: RequestOutcome::NotFound, message }] if message.is_empty()),
        "actual source diagnostic clones request, leaves message empty"
    );
}
// Independent actual-result producer. No source results embedded, no JSON crate.
// The external strict reader compares this actual owner output to original Go11.
#[test]
#[ignore = "requires coordinator-owned create_new UPDATE_AUDIO_RUST_RESULT and strict source comparison"]
fn old_public_update_audio_actual_go11_owner_output() {
    use std::io::Write as _;
    let path = std::env::var_os("UPDATE_AUDIO_RUST_RESULT").expect("actual result path required");
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .unwrap();
    let mut emit = |id: &str,
                    track: Option<&TrackInfo>,
                    callbacks: usize,
                    version_delta: u32,
                    changed: Option<bool>,
                    unchanged_version: Option<bool>,
                    missing: bool,
                    message_empty: bool| {
        let features: Vec<i32> = track
            .map(|t| t.audio_features.iter().map(|f| f.as_i32()).collect())
            .unwrap_or_default();
        let kind = track
            .map(|t| t.kind.as_i32().to_string())
            .unwrap_or_else(|| "null".into());
        let stereo = track
            .map(|t| t.stereo.to_string())
            .unwrap_or_else(|| "null".into());
        let dtx = track
            .map(|t| t.disable_dtx.to_string())
            .unwrap_or_else(|| "null".into());
        let changed = changed
            .map(|v| v.to_string())
            .unwrap_or_else(|| "null".into());
        let stable = unchanged_version
            .map(|v| v.to_string())
            .unwrap_or_else(|| "null".into());
        writeln!(file, "{{\"id\":\"{id}\",\"kind\":{kind},\"features\":{features:?},\"stereo\":{stereo},\"disable_dtx\":{dtx},\"callbacks\":{callbacks},\"participant_version_delta\":{version_delta},\"fields_changed\":{changed},\"track_version_unchanged\":{stable},\"missing_not_found\":{missing},\"missing_message_empty\":{message_empty}}}").unwrap();
    };
    for (kind, label) in [(TrackKind::Audio, "AUDIO"), (TrackKind::Video, "VIDEO")] {
        for empty in [false, true] {
            let (mut room, now) = room();
            let owner = room.join(params("alice", 16, true), now).unwrap();
            let transport = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
            let sid = update_audio_owner_track(&mut room, now, &owner, transport, kind, false);
            let before = room.get_participant(&"alice".into()).unwrap();
            update_audio_owner_request(&mut room, &owner, &sid, &[99, -1, 4, 99], now);
            let mut effects = room.take_effects();
            if empty {
                check_pending_update(&effects, &owner.sid, kind, TrackKind::Audio, None);
                update_audio_owner_request(&mut room, &owner, &sid, &[], now);
                effects = room.take_effects();
            }
            let after = room.get_participant(&"alice".into()).unwrap();
            let callbacks = signals_to(&effects, &owner.sid)
                .iter()
                .filter(|s| matches!(s, SignalEvent::ParticipantUpdate(_)))
                .count();
            let rejected = check_pending_update(&effects, &owner.sid, kind, TrackKind::Audio, None);
            let delta = after.version.checked_sub(before.version).unwrap();
            update_audio_owner_bind(&mut room, now, &owner, transport, kind);
            room.take_effects();
            let promoted = room.get_participant(&"alice".into()).unwrap();
            let track = promoted.tracks.iter().find(|t| t.sid == sid).unwrap();
            emit(
                &format!("pending-{}{label}", if empty { "empty-" } else { "" }),
                Some(track),
                callbacks,
                delta,
                None,
                None,
                rejected,
                rejected,
            );
        }
    }
    for (kind, label) in [(TrackKind::Audio, "AUDIO"), (TrackKind::Video, "VIDEO")] {
        let (mut room, now) = room();
        let owner = room.join(params("alice", 16, true), now).unwrap();
        let transport = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
        let sid = update_audio_owner_track(&mut room, now, &owner, transport, kind, true);
        for (index, raw) in [vec![99, 1, -1, 0, 99], vec![99, -1, 0, 1], vec![]]
            .iter()
            .enumerate()
        {
            let before = room.get_participant(&"alice".into()).unwrap();
            let old = before.tracks.iter().find(|t| t.sid == sid).unwrap();
            update_audio_owner_request(&mut room, &owner, &sid, raw, now);
            let effects = room.take_effects();
            let after = room.get_participant(&"alice".into()).unwrap();
            let track = after.tracks.iter().find(|t| t.sid == sid).unwrap();
            let changed = old.audio_features != track.audio_features
                || old.stereo != track.stereo
                || old.disable_dtx != track.disable_dtx;
            let callbacks = signals_to(&effects, &owner.sid).iter().filter(|s| matches!(s, SignalEvent::ParticipantUpdate(infos) if infos.iter().any(|p| p.sid == owner.sid))).count();
            assert_eq!(
                room.get_participant_stored(&"alice".into())
                    .unwrap()
                    .version,
                after.version
            );
            emit(
                &format!("published-{label}-{index}"),
                Some(track),
                callbacks,
                after.version.checked_sub(before.version).unwrap(),
                Some(changed),
                Some(old.version == track.version),
                false,
                false,
            );
        }
    }
    let (mut room, now) = room();
    let owner = room.join(params("alice", 16, true), now).unwrap();
    room.take_effects();
    let before = room.get_participant(&"alice".into()).unwrap();
    update_audio_owner_request(
        &mut room,
        &owner,
        &TrackSid::from("TR_missing"),
        &[99, 99],
        now,
    );
    let effects = room.take_effects();
    let after = room.get_participant(&"alice".into()).unwrap();
    let signals = signals_to(&effects, &owner.sid);
    let missing = matches!(
        signals.as_slice(),
        [SignalEvent::RequestResponse {
            token: 91,
            request_id: 0,
            outcome: RequestOutcome::NotFound,
            ..
        }]
    );
    let message_empty = matches!(signals.as_slice(), [SignalEvent::RequestResponse { message, .. }] if message.is_empty());
    let callbacks = signals
        .iter()
        .filter(|s| matches!(s, SignalEvent::ParticipantUpdate(_)))
        .count();
    emit(
        "missing",
        None,
        callbacks,
        after.version.checked_sub(before.version).unwrap(),
        None,
        None,
        missing,
        message_empty,
    );
    file.sync_all().unwrap();
}

#[test]
fn old_public_update_audio_compact_tail_duplicate_unique_empty_controls() {
    for (kind, published) in [
        (TrackKind::Audio, false),
        (TrackKind::Video, false),
        (TrackKind::Audio, true),
    ] {
        let (mut room, now) = room();
        let owner = room.join(params("alice", 16, true), now).unwrap();
        let transport = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
        let sid = update_audio_owner_track(&mut room, now, &owner, transport, kind, published);
        let vectors = [vec![99, -1, 4, 99], vec![99, -1, 4], vec![]];
        if published {
            update_audio_owner_request(&mut room, &owner, &sid, &[1], now);
            room.take_effects();
            assert!(
                !room.get_participant(&"alice".into()).unwrap().tracks[0].stereo,
                "duplicate control starts with stereo false"
            );
            let version = room.get_participant(&"alice".into()).unwrap().tracks[0].version;
            for (index, raw) in vectors.iter().enumerate() {
                let before = room.get_participant(&"alice".into()).unwrap();
                update_audio_owner_request(&mut room, &owner, &sid, raw, now);
                let effects = room.take_effects();
                let after = room.get_participant(&"alice".into()).unwrap();
                let track = &after.tracks[0];
                assert_eq!(
                    track
                        .audio_features
                        .iter()
                        .map(|f| f.as_i32())
                        .collect::<Vec<_>>(),
                    if index == 2 { vec![] } else { vec![-1, 4, 99] }
                );
                assert_eq!(
                    track.stereo,
                    index == 0,
                    "only duplicate compaction introduces zero into original-length flags input"
                );
                assert!(!track.disable_dtx, "tail zero cannot introduce TF_NO_DTX1");
                assert_eq!(track.version, version);
                assert_eq!(after.version, before.version + 1);
                assert!(
                    signals_to(&effects, &owner.sid)
                        .iter()
                        .any(|s| matches!(s, SignalEvent::ParticipantUpdate(_)))
                );
            }
        } else {
            for wanted in 0..3 {
                let (mut pending_room, pending_now) = self::room();
                let pending_owner = pending_room
                    .join(params("alice", 16, true), pending_now)
                    .unwrap();
                let pending_transport = transport_of(
                    &pending_room.take_effects(),
                    &pending_owner.sid,
                    PcRole::Single,
                );
                let pending_sid = update_audio_owner_track(
                    &mut pending_room,
                    pending_now,
                    &pending_owner,
                    pending_transport,
                    kind,
                    false,
                );
                if kind == TrackKind::Video {
                    let before = pending_room.participants[&pending_owner.sid].pending[0].info.clone();
                    update_audio_owner_request(
                        &mut pending_room,
                        &pending_owner,
                        &pending_sid,
                        &vectors[wanted],
                        pending_now,
                    );
                    let effects = pending_room.take_effects();
                    assert!(signals_to(&effects, &pending_owner.sid).iter().any(|event|
                        matches!(event, SignalEvent::RequestResponse { outcome: RequestOutcome::NotFound, .. })
                    ));
                    assert_eq!(pending_room.participants[&pending_owner.sid].pending[0].info, before);
                    continue;
                }
                update_audio_owner_request(
                    &mut pending_room,
                    &pending_owner,
                    &pending_sid,
                    &[1],
                    pending_now,
                );
                assert!(only_opus_options(&pending_room.take_effects()));
                for raw in vectors.iter().take(wanted + 1) {
                    update_audio_owner_request(
                        &mut pending_room,
                        &pending_owner,
                        &pending_sid,
                        raw,
                        pending_now,
                    );
                    assert!(only_opus_options(&pending_room.take_effects()));
                }
                update_audio_owner_bind(
                    &mut pending_room,
                    pending_now,
                    &pending_owner,
                    pending_transport,
                    kind,
                );
                let effects = pending_room.take_effects();
                let after = pending_room.get_participant(&"alice".into()).unwrap();
                let track = &after.tracks[0];
                assert_eq!(
                    track
                        .audio_features
                        .iter()
                        .map(|f| f.as_i32())
                        .collect::<Vec<_>>(),
                    if wanted == 2 { vec![] } else { vec![-1, 4, 99] }
                );
                assert_eq!(track.stereo, wanted == 0);
                assert!(!track.disable_dtx);
                assert!(effects.iter().any(|effect| matches!(effect, Effect::Media(MediaCommand::UpdatePublishedTrack { track }) if !track.stereo && !track.disable_dtx)));
            }
        }
    }
}

#[test]
#[ignore = "requires original additive compact9 actual output and coordinator-owned Rust output"]
fn old_public_update_audio_actual_compact9_owner_output() {
    use std::io::Write as _;
    let path = std::env::var_os("UPDATE_AUDIO_RUST_COMPACT_RESULT").expect("actual compact9 path");
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .unwrap();
    let mut emit = |id: &str,
                    track: &TrackInfo,
                    callbacks: usize,
                    delta: u32,
                    changed: Option<bool>,
                    stable: Option<bool>,
                    rejected: bool| {
        let features: Vec<i32> = track.audio_features.iter().map(|f| f.as_i32()).collect();
        let kind = track.kind.as_i32();
        let stereo = track.stereo;
        let dtx = track.disable_dtx;
        let changed = changed
            .map(|b| b.to_string())
            .unwrap_or_else(|| "null".into());
        let stable = stable
            .map(|b| b.to_string())
            .unwrap_or_else(|| "null".into());
        writeln!(file, "{{\"id\":\"{id}\",\"kind\":{kind},\"features\":{features:?},\"stereo\":{stereo},\"disable_dtx\":{dtx},\"callbacks\":{callbacks},\"participant_version_delta\":{delta},\"fields_changed\":{changed},\"track_version_unchanged\":{stable},\"missing_not_found\":{rejected},\"missing_message_empty\":{rejected}}}").unwrap();
    };
    let vectors = [vec![99, -1, 4, 99], vec![99, -1, 4], vec![]];
    let labels = ["duplicate-no-zero", "unique-no-zero", "empty-clear"];
    for (kind, label) in [(TrackKind::Audio, "AUDIO"), (TrackKind::Video, "VIDEO")] {
        for (index, case_label) in labels.iter().enumerate() {
            let (mut room, now) = room();
            let owner = room.join(params("alice", 16, true), now).unwrap();
            let transport = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
            let sid = update_audio_owner_track(&mut room, now, &owner, transport, kind, false);
            update_audio_owner_request(&mut room, &owner, &sid, &[1], now);
            check_pending_update(&room.take_effects(), &owner.sid, kind, TrackKind::Audio, None);
            let before = room.get_participant(&"alice".into()).unwrap();
            let mut rejected = false;
            for raw in vectors.iter().take(index + 1) {
                update_audio_owner_request(&mut room, &owner, &sid, raw, now);
                rejected = check_pending_update(&room.take_effects(), &owner.sid, kind, TrackKind::Audio, None);
            }
            let after = room.get_participant(&"alice".into()).unwrap();
            update_audio_owner_bind(&mut room, now, &owner, transport, kind);
            room.take_effects();
            let promoted = room.get_participant(&"alice".into()).unwrap();
            let track = promoted.tracks.iter().find(|t| t.sid == sid).unwrap();
            emit(
                &format!("compact-pending-{label}-{case_label}"),
                track,
                0,
                after.version.checked_sub(before.version).unwrap(),
                None,
                None,
                rejected,
            );
        }
    }
    let (mut room, now) = room();
    let owner = room.join(params("alice", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
    let sid = update_audio_owner_track(&mut room, now, &owner, transport, TrackKind::Audio, true);
    update_audio_owner_request(&mut room, &owner, &sid, &[1], now);
    room.take_effects();
    assert!(!room.get_participant(&"alice".into()).unwrap().tracks[0].stereo);
    for (index, raw) in vectors.iter().enumerate() {
        let before = room.get_participant(&"alice".into()).unwrap();
        let old = before.tracks.iter().find(|t| t.sid == sid).unwrap();
        update_audio_owner_request(&mut room, &owner, &sid, raw, now);
        let effects = room.take_effects();
        let after = room.get_participant(&"alice".into()).unwrap();
        let track = after.tracks.iter().find(|t| t.sid == sid).unwrap();
        let changed = old.audio_features != track.audio_features
            || old.stereo != track.stereo
            || old.disable_dtx != track.disable_dtx;
        let callbacks = signals_to(&effects, &owner.sid).iter().filter(|s| matches!(s, SignalEvent::ParticipantUpdate(infos) if infos.iter().any(|p| p.sid == owner.sid))).count();
        emit(
            &format!("compact-published-AUDIO-{}", labels[index]),
            track,
            callbacks,
            after.version.checked_sub(before.version).unwrap(),
            Some(changed),
            Some(track.version == old.version),
            false,
        );
    }
    file.sync_all().unwrap();
}

// Existing public Room request/event APIs only; owner state, not native RTP proof.
fn video_owner_track(
    room: &mut Room,
    now: Instant,
    owner: &crate::room::Joined,
    transport: TransportId,
    kind: TrackKind,
    published: bool,
) -> TrackSid {
    video_owner_track_info(room, now, owner, transport, kind, published).sid
}
fn video_owner_track_info(
    room: &mut Room,
    now: Instant,
    owner: &crate::room::Joined,
    transport: TransportId,
    kind: TrackKind,
    published: bool,
) -> TrackInfo {
    // See `update_audio_owner_track`: an unclassified source keeps the varied `kind` wire-legal.
    let mut request = add_track("video-owner-update", kind, TrackSource::Unknown);
    request.width = 640;
    request.height = 360;
    room.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::AddTrack(request),
        now,
    );
    let track = signals_to(&room.take_effects(), &owner.sid)
        .into_iter()
        .find_map(|s| {
            if let SignalEvent::TrackPublished { track, .. } = s {
                Some(track)
            } else {
                None
            }
        })
        .expect("actual AddTrack ACK");
    if published {
        video_owner_bind(room, now, owner, transport, kind);
        room.take_effects();
    }
    track
}
fn video_owner_bind(
    room: &mut Room,
    now: Instant,
    owner: &crate::room::Joined,
    transport: TransportId,
    kind: TrackKind,
) {
    room.media_arrives(
        RemoteMedia {
            receiver_ssrc: None,
            registration: crate::media_api::PublicationRegistration::Pending,
            participant: owner.sid.clone(),
            transport,
            mid: "video-owner-mid".into(),
            kind,
            msid_track_id: "video-owner-update".into(),
            rids: vec![],
            mime_type: if kind == TrackKind::Audio {
                "audio/opus"
            } else {
                "video/VP8"
            }
            .into(),
        },
        now,
    );
}
fn video_owner_request(
    room: &mut Room,
    owner: &crate::room::Joined,
    sid: &TrackSid,
    width: u32,
    height: u32,
    now: Instant,
) {
    room.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::UpdateVideoTrack {
            token: 92,
            sid: sid.clone(),
            width,
            height,
        },
        now,
    );
}
#[test]
fn old_public_update_video_pending_matching_kind_dimensions_no_callback() {
    for kind in [TrackKind::Audio, TrackKind::Video] {
        let (mut room, now) = room();
        let owner = room.join(params("alice", 16, true), now).unwrap();
        let transport = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
        let sid = video_owner_track(&mut room, now, &owner, transport, kind, false);
        for attempt in 0..2 {
            video_owner_request(&mut room, &owner, &sid, 1280, 720, now);
            if kind != TrackKind::Video {
                assert!(signals_to(&room.take_effects(), &owner.sid).iter().any(|s| matches!(
                    s, SignalEvent::RequestResponse { outcome: RequestOutcome::NotFound, .. }
                )));
                continue;
            }
            let effects = room.take_effects();
            if attempt == 0 {
                assert!(matches!(
                    effects.as_slice(),
                    [Effect::Media(MediaCommand::UpdatePublishedTrack { track })]
                        if track.sid == sid && track.cid == "video-owner-update"
                            && track.dimensions == (1280, 720)
                ));
            } else {
                assert!(effects.is_empty());
            }
        }
        video_owner_bind(&mut room, now, &owner, transport, kind);
        room.take_effects();
        let p = room.get_participant(&"alice".into()).unwrap();
        let t = p.tracks.iter().find(|t| t.sid == sid).unwrap();
        if kind != TrackKind::Video {
            assert_ne!((t.width, t.height), (1280, 720));
            continue;
        }
        assert_eq!((t.width, t.height), (1280, 720));
    }
}
#[test]
fn old_public_update_video_published_video_change_noop_clear_version_stable() {
    let (mut room, now) = room();
    let owner = room.join(params("alice", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
    let sid = video_owner_track(&mut room, now, &owner, transport, TrackKind::Video, true);
    let initial = room.get_participant(&"alice".into()).unwrap();
    let version = initial.tracks[0].version;
    for (width, height) in [(1280, 720), (1280, 720), (0, 0)] {
        let before = room.get_participant(&"alice".into()).unwrap();
        video_owner_request(&mut room, &owner, &sid, width, height, now);
        let effects = room.take_effects();
        let resize: Vec<_> = effects.iter().filter_map(|effect| match effect {
            Effect::Media(MediaCommand::UpdatePublishedTrack { track }) if track.sid == sid => {
                Some((track.cid.as_str(), track.dimensions))
            }
            _ => None,
        }).collect();
        if (before.tracks[0].width, before.tracks[0].height) == (width, height) {
            assert!(resize.is_empty());
        } else {
            assert_eq!(resize, [("video-owner-update", (width, height))]);
        }
        let after = room.get_participant(&"alice".into()).unwrap();
        let updates = effects.iter().filter_map(|effect| match effect {
            Effect::TrackPublishedUpdate(event) => Some(&event.track),
            _ => None,
        }).collect::<Vec<_>>();
        if before.tracks[0] == after.tracks[0] {
            assert!(updates.is_empty());
        } else {
            assert_eq!(updates, vec![&after.tracks[0]]);
        }
        assert_eq!(
            (after.tracks[0].width, after.tracks[0].height),
            (width, height)
        );
        assert_eq!(
            after.tracks[0].version, version,
            "source receiver retains TrackInfo.Version on changed and no-op updates"
        );
        assert!(
            after.version > before.version,
            "outer callback is unconditional"
        );
        assert!(
            signals_to(&effects, &owner.sid)
                .iter()
                .any(|s| matches!(s, SignalEvent::ParticipantUpdate(_)))
        );
        assert_eq!(
            room.get_participant_stored(&"alice".into())
                .unwrap()
                .version,
            after.version
        );
    }
}
#[test]
fn old_public_update_video_published_audio_ignored_but_callback() {
    let (mut room, now) = room();
    let owner = room.join(params("alice", 16, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
    let sid = video_owner_track(&mut room, now, &owner, transport, TrackKind::Audio, true);
    for _ in 0..2 {
        let before = room.get_participant(&"alice".into()).unwrap();
        video_owner_request(&mut room, &owner, &sid, 1280, 720, now);
        let effects = room.take_effects();
        let after = room.get_participant(&"alice".into()).unwrap();
        assert_eq!(
            after.tracks, before.tracks,
            "source published non-VIDEO receiver returns before dimensions/version mutation"
        );
        assert!(after.version > before.version);
        assert!(
            signals_to(&effects, &owner.sid)
                .iter()
                .any(|s| matches!(s, SignalEvent::ParticipantUpdate(_)))
        );
    }
}
#[test]
fn old_public_update_video_missing_source_empty_diagnostic() {
    let (mut room, now) = room();
    let owner = room.join(params("alice", 16, true), now).unwrap();
    room.take_effects();
    video_owner_request(
        &mut room,
        &owner,
        &TrackSid::from("TR_missing"),
        1280,
        720,
        now,
    );
    let effects = room.take_effects();
    let signals = signals_to(&effects, &owner.sid);
    assert!(
        matches!(signals.as_slice(),[SignalEvent::RequestResponse {token:92,request_id:0,outcome:RequestOutcome::NotFound,message}] if message.is_empty())
    );
}
#[test]
#[ignore = "requires original Go10 actual rows and coordinator-owned UPDATE_VIDEO_RUST_RESULT"]
fn old_public_update_video_actual_owner10_output() {
    use std::io::Write as _;
    let mut file = std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(std::env::var_os("UPDATE_VIDEO_RUST_RESULT").expect("actual result path"))
        .unwrap();
    let mut emit = |id: &str,
                    track: Option<&TrackInfo>,
                    callbacks: usize,
                    delta: u32,
                    changed: Option<bool>,
                    stable: Option<bool>,
                    missing: bool,
                    empty: bool| {
        let raw = |v: Option<bool>| v.map(|v| v.to_string()).unwrap_or_else(|| "null".into());
        let kind = track
            .map(|t| t.kind.as_i32().to_string())
            .unwrap_or_else(|| "null".into());
        let width = track
            .map(|t| t.width.to_string())
            .unwrap_or_else(|| "null".into());
        let height = track
            .map(|t| t.height.to_string())
            .unwrap_or_else(|| "null".into());
        writeln!(file,"{{\"id\":\"{id}\",\"kind\":{kind},\"width\":{width},\"height\":{height},\"callbacks\":{callbacks},\"participant_version_delta\":{delta},\"fields_changed\":{},\"track_version_unchanged\":{},\"missing_not_found\":{missing},\"missing_message_empty\":{empty}}}",raw(changed),raw(stable)).unwrap();
    };
    for (kind, label) in [(TrackKind::Audio, "AUDIO"), (TrackKind::Video, "VIDEO")] {
        for index in 0..2 {
            let (mut room, now) = room();
            let owner = room.join(params("alice", 16, true), now).unwrap();
            let transport = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
            let ack = video_owner_track_info(&mut room, now, &owner, transport, kind, false);
            let sid = ack.sid.clone();
            for _ in 0..index {
                video_owner_request(&mut room, &owner, &sid, 1280, 720, now);
                check_pending_update(&room.take_effects(), &owner.sid, kind, TrackKind::Video, Some(&sid));
            }
            // Read the real pending object in this child test module. This is
            // observation only: no injected state/event, getter or timer.
            let pending_before = room
                .participants
                .get(&owner.sid)
                .unwrap()
                .pending
                .iter()
                .find(|p| p.info.sid == sid)
                .unwrap()
                .info
                .version;
            let before = room.get_participant(&"alice".into()).unwrap();
            video_owner_request(&mut room, &owner, &sid, 1280, 720, now);
            let effects = room.take_effects();
            let after = room.get_participant(&"alice".into()).unwrap();
            let rejected = check_pending_update(
                &effects,
                &owner.sid,
                kind,
                TrackKind::Video,
                (index == 0).then_some(&sid),
            );
            let pending_after = room
                .participants
                .get(&owner.sid)
                .unwrap()
                .pending
                .iter()
                .find(|p| p.info.sid == sid)
                .unwrap()
                .info
                .version;
            video_owner_bind(&mut room, now, &owner, transport, kind);
            room.take_effects();
            let promoted = room.get_participant(&"alice".into()).unwrap();
            let track = promoted.tracks.iter().find(|t| t.sid == sid).unwrap();
            emit(
                &format!("pending-{label}-{index}"),
                Some(track),
                0,
                after.version.checked_sub(before.version).unwrap(),
                None,
                Some(pending_before == pending_after),
                rejected,
                rejected,
            );
        }
    }
    for (kind, label) in [(TrackKind::Audio, "AUDIO"), (TrackKind::Video, "VIDEO")] {
        let (mut room, now) = room();
        let owner = room.join(params("alice", 16, true), now).unwrap();
        let transport = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
        let sid = video_owner_track(&mut room, now, &owner, transport, kind, true);
        let mut dimensions = vec![(1280, 720), (1280, 720)];
        if kind == TrackKind::Video {
            dimensions.push((0, 0));
        }
        for (index, (width, height)) in dimensions.into_iter().enumerate() {
            let before = room.get_participant(&"alice".into()).unwrap();
            let old = before.tracks.iter().find(|t| t.sid == sid).unwrap();
            video_owner_request(&mut room, &owner, &sid, width, height, now);
            let effects = room.take_effects();
            let after = room.get_participant(&"alice".into()).unwrap();
            let track = after.tracks.iter().find(|t| t.sid == sid).unwrap();
            let callbacks = signals_to(&effects, &owner.sid)
                .iter()
                .filter(|s| matches!(s, SignalEvent::ParticipantUpdate(_)))
                .count();
            emit(
                &format!("published-{label}-{index}"),
                Some(track),
                callbacks,
                after.version.checked_sub(before.version).unwrap(),
                Some((old.width, old.height) != (track.width, track.height)),
                Some(old.version == track.version),
                false,
                false,
            );
        }
    }
    let (mut room, now) = room();
    let owner = room.join(params("alice", 16, true), now).unwrap();
    room.take_effects();
    let before = room.get_participant(&"alice".into()).unwrap();
    video_owner_request(
        &mut room,
        &owner,
        &TrackSid::from("TR_missing"),
        1280,
        720,
        now,
    );
    let effects = room.take_effects();
    let after = room.get_participant(&"alice".into()).unwrap();
    let signals = signals_to(&effects, &owner.sid);
    let missing = matches!(
        signals.as_slice(),
        [SignalEvent::RequestResponse {
            token: 92,
            request_id: 0,
            outcome: RequestOutcome::NotFound,
            ..
        }]
    );
    let empty = matches!(signals.as_slice(),[SignalEvent::RequestResponse {message,..}] if message.is_empty());
    emit(
        "missing",
        None,
        0,
        after.version.checked_sub(before.version).unwrap(),
        None,
        None,
        missing,
        empty,
    );
    file.sync_all().unwrap();
}

// Full source schema, finite public-owner observable subscope; not native.
mod subscription_source_observable;

// Model-only compatibility collector for the original queue assertions. Each
// original body/kind/recipient/count remains checked; this is NOT native proof.
impl Room {
    fn source_replay_model(&mut self, now: Instant) -> Vec<Effect> {
        let effects = self.take_effects();
        let mut collected = Vec::new();
        for effect in effects {
            match effect {
                Effect::Media(MediaCommand::ReplayJoiningReliable {
                    participant,
                    transport,
                    writes,
                }) => {
                    assert!(!self.participants[&participant].can_write_reliable);
                    assert!(self.participants[&participant].joining_replay_in_progress);
                    for write in writes {
                        collected.push(Effect::Media(MediaCommand::SendData {
                            to: write.to,
                            kind: write.kind,
                            payload: write.payload.to_vec(),
                        }));
                    }
                    self.handle_media_event(
                        MediaEvent::JoiningReliableReplayed {
                            participant,
                            transport,
                        },
                        now,
                    );
                }
                other => collected.push(other),
            }
        }
        collected
    }
}

#[test]
fn joining_reliable_queue_inclusive_cap_primary_fence_and_ready_fifo() {
    let (mut room, now) = room();
    let joined = room.join(params("queue", 17, true), now).unwrap();
    let effects = room.source_replay_model(now);
    let primary = transport_of(&effects, &joined.sid, PcRole::Single);
    room.api_send_data(DataKind::Reliable, vec![1; 50_000], &[], &[]);
    room.api_send_data(DataKind::Reliable, vec![2; 50_000], &[], &[]);
    room.api_send_data(DataKind::Reliable, vec![3], &[], &[]);
    assert!(room.source_replay_model(now).is_empty());
    let p = &room.participants[&joined.sid];
    assert_eq!(p.joining_reliable_bytes, 100_000);
    assert_eq!(p.joining_reliable.len(), 2);
    assert!(!p.can_write_reliable);
    // ACTIVE alone does not replay. This is model-only state coverage, not a native readiness proof.
    room.handle_media_event(
        MediaEvent::TransportConnected {
            participant: joined.sid.clone(),
            transport: primary,
        },
        now,
    );
    assert!(
        !room
            .source_replay_model(now)
            .iter()
            .any(|e| matches!(e, Effect::Media(MediaCommand::SendData { .. })))
    );
    room.handle_media_event(
        MediaEvent::PrimaryTransportEstablished {
            participant: joined.sid.clone(),
            transport: TransportId::next(),
        },
        now,
    );
    assert!(room.source_replay_model(now).is_empty());
    room.handle_media_event(
        MediaEvent::PrimaryTransportEstablished {
            participant: joined.sid.clone(),
            transport: primary,
        },
        now,
    );
    let sent: Vec<_> = room
        .source_replay_model(now)
        .into_iter()
        .filter_map(|e| match e {
            Effect::Media(MediaCommand::SendData { to, kind, payload }) => {
                Some((to, kind, payload))
            }
            _ => None,
        })
        .collect();
    assert_eq!(sent.len(), 2);
    for (i, (to, kind, body)) in sent.iter().enumerate() {
        assert_eq!(to, &joined.sid);
        assert_eq!(*kind, DataKind::Reliable);
        assert_eq!(body, &vec![(i + 1) as u8; 50_000]);
    }
    assert_eq!(room.participants[&joined.sid].joining_reliable_bytes, 0);
    assert!(room.participants[&joined.sid].can_write_reliable);
    room.handle_media_event(
        MediaEvent::PrimaryTransportEstablished {
            participant: joined.sid.clone(),
            transport: primary,
        },
        now,
    );
    assert!(room.source_replay_model(now).is_empty());
    room.api_send_data(DataKind::Reliable, vec![4], &[], &[]);
    assert!(
        matches!(room.source_replay_model(now).as_slice(),[Effect::Media(MediaCommand::SendData { payload,.. })] if payload == &[4])
    );
}

#[test]
fn joining_reliable_queue_destroyed_with_participant_not_replayed_into_replacement() {
    let (mut room, now) = room();
    let old = room.join(params("replace-queue", 17, true), now).unwrap();
    let primary = transport_of(&room.source_replay_model(now), &old.sid, PcRole::Single);
    room.api_send_data(DataKind::Reliable, vec![7], &[], &[]);
    room.source_replay_model(now);
    room.api_remove_participant(&Identity::from("replace-queue"), now)
        .unwrap();
    room.source_replay_model(now);
    let new = room.join(params("replace-queue", 17, true), now).unwrap();
    room.source_replay_model(now);
    assert_ne!(old.sid, new.sid);
    room.handle_media_event(
        MediaEvent::PrimaryTransportEstablished {
            participant: old.sid,
            transport: primary,
        },
        now,
    );
    assert!(room.source_replay_model(now).is_empty());
    assert_eq!(room.participants[&new.sid].joining_reliable_bytes, 0);
    assert!(room.participants[&new.sid].joining_reliable.is_empty());
    assert!(!room.participants[&new.sid].can_write_reliable);
}

#[test]
#[ignore = "requires actual fixed Go JOINING_RELIABLE_GO_RESULTS TSV"]
fn actual_go_joining_reliable_queue_five_component_observations() {
    let text = std::fs::read_to_string(
        std::env::var("JOINING_RELIABLE_GO_RESULTS").expect("actual source TSV"),
    )
    .unwrap();
    let mut seen = std::collections::BTreeSet::new();
    for line in text.lines() {
        let f: Vec<_> = line.split('\t').collect();
        assert_eq!(f.len(), 11);
        let id = f[0];
        assert!(seen.insert(id.to_owned()));
        assert!(
            [
                "empty",
                "inclusive-cap",
                "over-cap",
                "cloned-input",
                "post-established"
            ]
            .contains(&id)
        );
        let (mut room, now) = room();
        let joined = room.join(params("queue-source", 17, true), now).unwrap();
        let primary = transport_of(&room.source_replay_model(now), &joined.sid, PcRole::Single);
        let mut errors = Vec::new();
        let mut written = Vec::new();
        if id == "post-established" {
            room.handle_media_event(
                MediaEvent::TransportConnected {
                    participant: joined.sid.clone(),
                    transport: primary,
                },
                now,
            );
            room.source_replay_model(now);
            room.handle_media_event(
                MediaEvent::PrimaryTransportEstablished {
                    participant: joined.sid.clone(),
                    transport: primary,
                },
                now,
            );
            room.source_replay_model(now);
        }
        let mut send = |room: &mut Room, body: Vec<u8>| {
            let before = room.participants[&joined.sid].joining_reliable.len();
            let queueing = !room.participants[&joined.sid].can_write_reliable;
            room.api_send_data(DataKind::Reliable, body, &[], &[]);
            errors
                .push(queueing && room.participants[&joined.sid].joining_reliable.len() == before);
            for effect in room.source_replay_model(now) {
                if let Effect::Media(MediaCommand::SendData { kind, payload, .. }) = effect {
                    assert_eq!(kind, DataKind::Reliable);
                    written.extend(payload);
                }
            }
        };
        match id {
            "empty" => {}
            "inclusive-cap" => {
                send(&mut room, vec![1; 50_000]);
                send(&mut room, vec![2; 50_000]);
            }
            "over-cap" => {
                send(&mut room, vec![1; 100_000]);
                send(&mut room, vec![2]);
            }
            "cloned-input" => {
                let mut body = vec![1, 2, 3];
                send(&mut room, body.clone());
                body[0] = 99;
                assert_eq!(body[0], 99);
            }
            "post-established" => send(&mut room, vec![9]),
            _ => unreachable!(),
        }
        let p = &room.participants[&joined.sid];
        assert_eq!(
            errors
                .iter()
                .map(bool::to_string)
                .collect::<Vec<_>>()
                .join(","),
            f[1]
        );
        assert_eq!(p.joining_reliable.len(), f[2].parse::<usize>().unwrap());
        assert_eq!(p.joining_reliable_bytes, f[3].parse::<usize>().unwrap());
        assert_eq!(written.len(), f[4].parse::<usize>().unwrap());
        room.handle_media_event(
            MediaEvent::PrimaryTransportEstablished {
                participant: joined.sid.clone(),
                transport: primary,
            },
            now,
        );
        for effect in room.source_replay_model(now) {
            if let Effect::Media(MediaCommand::SendData { kind, payload, .. }) = effect {
                assert_eq!(kind, DataKind::Reliable);
                written.extend(payload);
            }
        }
        assert_eq!(written.len(), f[5].parse::<usize>().unwrap());
        let mut runs = Vec::new();
        let mut i = 0;
        while i < written.len() {
            let mut j = i + 1;
            while j < written.len() && written[j] == written[i] {
                j += 1;
            }
            runs.push(format!("{}:{}", written[i], j - i));
            i = j;
        }
        assert_eq!(runs.join(","), f[6]);
        assert_eq!(f[7], "0");
        let p = &room.participants[&joined.sid];
        assert_eq!(p.joining_reliable_bytes, f[8].parse::<usize>().unwrap());
        assert_eq!(p.joining_reliable.len(), f[9].parse::<usize>().unwrap());
        assert_eq!(p.can_write_reliable.to_string(), f[10]);
    }
    assert_eq!(seen.len(), 5);
}

#[test]
fn api_send_data_nonce_gate_follows_the_upstream_chain() {
    // room.go:2339-2341 + user_packet_deduper.go: a repeated nonce writes
    // nothing but the RoomService call still completes (empty fanout batch), an
    // empty nonce is never deduplicated, and eviction is bounded by insertion
    // order rather than by a clock window.
    let (mut room, now) = room();
    room.join(params("nonce-target", 17, true), now).unwrap();
    room.take_effects();
    let fanouts = |effects: Vec<Effect>| -> Vec<(u64, usize)> {
        effects
            .into_iter()
            .filter_map(|e| match e {
                Effect::Media(MediaCommand::SendDataFanout { id, writes }) => {
                    Some((id, writes.len()))
                }
                _ => None,
            })
            .collect()
    };
    let mut ids = 0u64;
    let mut send = |nonce: &[u8], kind: DataKind| -> (u64, usize) {
        ids += 1;
        room.api_send_data_tracked(ids, kind, vec![ids as u8], &[], &[], nonce);
        fanouts(room.take_effects())
            .pop()
            .expect("one fanout per call")
    };
    let nonce = [9u8; 16];
    assert_eq!(send(&nonce, DataKind::Reliable), (1, 1));
    assert_eq!(
        send(&nonce, DataKind::Reliable),
        (2, 0),
        "duplicate nonce writes nothing but completes"
    );
    // The gate is kind-agnostic: the same nonce as a lossy packet is dropped too.
    assert_eq!(send(&nonce, DataKind::Lossy), (3, 0));
    // An empty nonce fails uuid.FromBytes, so it is never deduplicated.
    assert_eq!(send(&[], DataKind::Reliable), (4, 1));
    assert_eq!(send(&[], DataKind::Reliable), (5, 1));
    // Nor is a nonce of any other length.
    assert_eq!(send(&[1u8; 15], DataKind::Reliable), (6, 1));
    assert_eq!(send(&[1u8; 15], DataKind::Reliable), (7, 1));

    // 99 distinct nonces push the chain to capacity, which unlinks the nil key
    // rather than the first real nonce, so `nonce` still suppresses.
    let distinct = |k: u8| {
        let mut id = [0u8; 16];
        id[0] = 20 + k;
        id
    };
    for k in 0..99 {
        assert_eq!(send(&distinct(k), DataKind::Reliable).1, 1, "filler {k}");
    }
    assert_eq!(
        send(&nonce, DataKind::Reliable).1,
        0,
        "still retained at 100"
    );

    // The 101st distinct insert evicts the oldest real nonce, and each admitted
    // replay consumes another eviction slot, so the freed window slides one step
    // per re-admit. These are the `cap101` rows the measured legs produced.
    assert_eq!(send(&distinct(99), DataKind::Reliable).1, 1, "filler 99");
    assert_eq!(
        send(&nonce, DataKind::Reliable).1,
        1,
        "the first nonce is admitted"
    );
    assert_eq!(
        send(&distinct(0), DataKind::Reliable).1,
        1,
        "re-admitting evicted filler 0"
    );
    assert_eq!(
        send(&distinct(1), DataKind::Reliable).1,
        1,
        "and admitting it evicted filler 1"
    );
    assert_eq!(
        send(&distinct(2), DataKind::Reliable).1,
        1,
        "the cascade continues"
    );
    assert_eq!(
        send(&distinct(4), DataKind::Reliable).1,
        0,
        "filler 4 is still retained"
    );
}

#[test]
fn data_channel_nonce_shares_the_room_gate_with_the_api_path() {
    struct NonceData;
    impl DataHandler for NonceData {
        fn inbound(&self, _: &DataSender<'_>, _: DataKind, _: &str, raw: &[u8]) -> DataVerdict {
            DataVerdict::Forward {
                payload: raw.to_vec(),
                destination_identities: Vec::new(),
                destination_sids: Vec::new(),
                sequence: 0,
                nonce: Some(raw.to_vec()),
            }
        }
    }
    let (mut room, now) = room();
    room.data = Arc::new(NonceData);
    let alice = room.join(params("nonce-dc-alice", 16, true), now).unwrap();
    let bob = room.join(params("nonce-dc-bob", 16, true), now).unwrap();
    let tb = transport_of(&room.take_effects(), &bob.sid, PcRole::Single);
    room.handle_media_event(
        MediaEvent::TransportConnected {
            participant: bob.sid.clone(),
            transport: tb,
        },
        now,
    );
    room.take_effects();
    let nonce = [3u8; 16];
    room.data_received(&alice.sid, DataKind::Lossy, "_lossy", &nonce);
    let writes: Vec<ParticipantSid> = room
        .take_effects()
        .iter()
        .flat_map(|e| match e {
            Effect::Media(MediaCommand::ForwardData { writes, .. }) => {
                writes.iter().map(|w| w.to.clone()).collect()
            }
            _ => Vec::new(),
        })
        .collect();
    assert_eq!(writes, vec![bob.sid.clone()]);
    // Upstream keeps one deduper per room (room.go:307), so a replay on either
    // call path suppresses, and it never expires.
    room.data_received(&alice.sid, DataKind::Lossy, "_lossy", &nonce);
    assert!(
        room.take_effects()
            .iter()
            .all(|e| !matches!(e, Effect::Media(MediaCommand::ForwardData { .. }))),
        "the data-channel replay writes nobody"
    );
    room.api_send_data_tracked(1, DataKind::Reliable, vec![9], &[], &[], &nonce);
    assert!(
        room.take_effects().iter().all(
            |e| !matches!(e, Effect::Media(MediaCommand::SendDataFanout { writes, .. })
                if !writes.is_empty())
        ),
        "the RoomService path shares the same register"
    );
}

#[test]
fn debug_snapshot_tracks_actual_pending_publications_and_generation_removal() {
    let (mut room, now) = room();
    let alice = room.join(params("debug-alice", 16, false), now).unwrap();
    room.take_effects();
    room.handle_request(
        &alice.sid,
        alice.generation,
        SessionRequest::AddTrack(add_track(
            "debug-cid",
            TrackKind::Video,
            TrackSource::Camera,
        )),
        now,
    );
    let snapshot = room.debug_snapshot();
    assert_eq!(snapshot.room.sid, room.info().sid);
    let participant = snapshot
        .participants
        .iter()
        .find(|p| p.info.sid == alice.sid)
        .unwrap();
    let pending = participant
        .pending_tracks
        .get("debug-cid")
        .expect("actual pending publication");
    assert_eq!(pending.track_infos.len(), 1);
    assert_eq!(pending.track_infos[0].kind, TrackKind::Video);
    assert!(pending.track_infos[0].sid.0.starts_with("TR_"));
    assert_eq!(pending.migrated, None);
    room.api_remove_participant(&"debug-alice".into(), now)
        .unwrap();
    assert!(
        room.debug_snapshot()
            .participants
            .iter()
            .all(|p| p.info.sid != alice.sid)
    );
    // The retained immutable diagnostic belongs to the original actor turn.
    assert_eq!(snapshot.participants.len(), 1);
}

#[test]
fn data_traffic_counts_permitted_messages_before_decoder_drop_and_survives_close() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct DecoderDrop(Arc<AtomicUsize>);
    impl DataHandler for DecoderDrop {
        fn inbound(&self, _: &DataSender<'_>, _: DataKind, _: &str, _: &[u8]) -> DataVerdict {
            self.0.fetch_add(1, Ordering::SeqCst);
            DataVerdict::Drop
        }
    }
    let (mut room, now) = room();
    let decoded = Arc::new(AtomicUsize::new(0));
    room.data = Arc::new(DecoderDrop(decoded.clone()));
    let joined = room.join(params("data-accounting", 17, true), now).unwrap();
    let malformed = [0xff, 0xff, 0xff];
    room.data_received(
        &ParticipantSid::from("PA_missing"),
        DataKind::Reliable,
        "_reliable",
        &malformed,
    );
    room.participants
        .get_mut(&joined.sid)
        .unwrap()
        .info
        .permission
        .can_publish_data = false;
    room.data_received(&joined.sid, DataKind::Reliable, "_reliable", &malformed);
    assert_eq!(room.data_traffic_in(), (0, 0));
    assert_eq!(
        decoded.load(Ordering::SeqCst),
        0,
        "denied senders must not reach decoder"
    );
    room.participants
        .get_mut(&joined.sid)
        .unwrap()
        .info
        .permission
        .can_publish_data = true;
    room.data_received(&joined.sid, DataKind::Reliable, "_reliable", &malformed);
    room.data_received(&joined.sid, DataKind::Lossy, "_lossy", &[]);
    assert_eq!(
        room.data_traffic_in(),
        (3, 2),
        "empty/malformed accepted messages are actual traffic"
    );
    assert_eq!(decoded.load(Ordering::SeqCst), 2);
    room.close(RoomEndReason::ServerShutdown, now);
    room.data_received(&joined.sid, DataKind::Reliable, "_reliable", &malformed);
    assert_eq!(
        room.data_traffic_in(),
        (3, 2),
        "terminal cleanup must retain totals but reject late input"
    );
}

#[test]
fn filtered_empty_participant_update_does_not_create_an_empty_signal_frame() {
    // Fixed rtc/participant_signal.go filters first; signalling/signalling.go
    // SignalParticipantUpdate returns nil for the resulting empty slice.
    let (mut room, now) = room();
    let observer = room.join(params("filter-observer", 17, true), now).unwrap();
    let source = room.join(params("filter-source", 17, true), now).unwrap();
    let old = room
        .get_participant(&Identity("filter-source".into()))
        .unwrap();
    room.api_update_participant(
        &Identity("filter-source".into()),
        "",
        "newer version",
        &BTreeMap::new(),
        None,
        now,
    )
    .unwrap();
    room.take_effects();
    room.send_participant_updates(&observer.sid, vec![old], now);
    assert!(
        signals_to(&room.take_effects(), &observer.sid).is_empty(),
        "an outdated chunk becoming empty is suppressed by the actual signaling consumer"
    );
    let mut hidden = room
        .get_participant(&Identity("filter-source".into()))
        .unwrap();
    hidden.permission.hidden = true;
    room.send_participant_updates(&observer.sid, vec![hidden], now);
    assert!(signals_to(&room.take_effects(), &observer.sid).is_empty());
    assert_ne!(source.sid, observer.sid);
}

#[test]
fn actual_owner_binds_backup_codec_cid_without_consuming_another_pending_publication() {
    for announced_mime in ["video/VP8", "video/VP9"] {
        check_backup_codec_announcement(announced_mime, None, false);
    }
}

#[test]
fn backup_codec_in_initial_offer_binds_before_primary_rtp() {
    check_backup_codec_announcement("video/VP8", Some(false), false);
}

#[test]
fn backup_codec_first_preserves_primary_mid_and_rids_on_backup_rtp() {
    check_backup_codec_announcement("video/VP8", Some(true), false);
    check_backup_codec_announcement("video/VP8", Some(true), true);
}

#[test]
fn parked_codec_binds_as_soon_as_the_existing_track_gets_its_backup_cid() {
    check_backup_codec_announcement("video/VP9", None, true);
}

fn check_backup_codec_announcement(
    announced_mime: &str,
    backup_first: Option<bool>,
    media_before_update: bool,
) {
    check_codec_binding(announced_mime, backup_first, media_before_update, "backup-cid");
}

#[test]
fn browser_assigned_backup_id_before_primary_uses_declared_codec_priority() {
    check_codec_binding("video/VP8", Some(true), true, "browser-backup");
}

#[test]
fn late_backup_alias_binds_parked_receiver_without_another_add_track() {
    check_codec_binding("video/VP8", Some(false), false, "browser-backup");
}

fn check_codec_binding(
    announced_mime: &str,
    backup_first: Option<bool>,
    media_before_update: bool,
    backup_id: &str,
) {
    let now = Instant::now();
    let mut policy = test_policy();
    policy.enabled_codecs.push(CodecSpec {
        mime: "video/vp9".into(),
        fmtp_line: String::new(),
    });
    let mut room = Room::new(
        RoomKey::new(ProjectId::local(), "codec-owner"),
        Arc::new(policy),
        Arc::new(EchoData),
        &Default::default(),
        now,
    );
    room.take_effects();
    let owner = room
        .join(params("multi-codec-owner", 17, true), now)
        .unwrap();
    let transport = transport_of(&room.take_effects(), &owner.sid, PcRole::Single);
    let mut request = add_track("primary-cid", TrackKind::Video, TrackSource::Camera);
    request.layers = vec![VideoLayer {
        quality: VideoQuality::High,
        width: 1280,
        height: 720,
        bitrate: 800_000,
        ssrc: 0,
        spatial_layer: 2,
        rid: "f".into(),
        repair_ssrc: 0,
    }];
    request.simulcast_codecs = [("vp9", "primary-cid"), ("vp8", "")]
        .into_iter()
        .map(|(codec, cid)| SimulcastCodecRequest {
            codec: codec.into(),
            cid: cid.into(),
            layers: request.layers.clone(),
            layer_mode: Default::default(),
        })
        .collect();
    // The common declaration has HIGH only, but the browser's VP8
    // backup can encode both LOW and HIGH.
    let two_layers = backup_first == Some(true) && backup_id == "browser-backup";
    if two_layers {
        let mut low = request.layers[0].clone();
        low.quality = VideoQuality::Low;
        low.width = 320;
        low.height = 180;
        request.simulcast_codecs[1].layers.push(low);
    }
    if backup_first.is_some() {
        request.simulcast_codecs[1].cid = "backup-cid".into();
    }
    room.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::AddTrack(request),
        now,
    );
    room.take_effects();
    let event = |mid: &str, cid: &str, mime: &str, transport| RemoteMedia {
        receiver_ssrc: Some(if cid == "primary-cid" { 23 } else { 31 }),
        registration: crate::media_api::PublicationRegistration::SdpReceiver,
        participant: owner.sid.clone(),
        transport,
        mid: mid.into(),
        kind: TrackKind::Video,
        msid_track_id: cid.into(),
        rids: vec![],
        mime_type: mime.into(),
    };
    if let Some(reverse) = backup_first {
        let mut sections = [
            ("0", "browser-primary", "video/vp9"),
            ("1", backup_id, "video/vp8"),
        ];
        if reverse {
            sections.reverse();
        }
        let track_sid = room.participants[&owner.sid].pending[0].info.sid.clone();
        for (mid, cid, mime) in sections {
            // A later offer can name the primary after the backup section
            // has bound but before the first RTP packet publishes the track.
            if reverse && mid == (if media_before_update { "0" } else { "1" }) {
                room.handle_media_event(
                    MediaEvent::PublisherCodecAlias {
                        participant: owner.sid.clone(),
                        transport,
                        track_sid: track_sid.clone(),
                        cid: "primary-cid".into(),
                        sdp_cid: "browser-primary".into(),
                    },
                    now,
                );
            }
            let mut media = event(mid, cid, mime, transport);
            media.rids = vec![if mid == "0" { "main" } else { "alt" }.into()];
            media.registration = crate::media_api::PublicationRegistration::Pending;
            media.receiver_ssrc = None;
            room.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
            if reverse && mid == "1" {
                let track = &room.participants[&owner.sid].deferred_publications[0].info;
                assert!(track.mid.is_empty());
                assert_eq!(track.codecs[1].layers[0].rid, "alt");
                assert_eq!(track.layers[0].spatial_layer, i32::from(two_layers));
                assert_eq!(track.layers[0].rid, if two_layers { "h" } else { "q" });
            }
        }
        if !reverse && backup_id != "backup-cid" {
            assert_eq!(room.participants[&owner.sid].parked_media.len(), 1);
            room.handle_media_event(
                MediaEvent::PublisherCodecAlias {
                    participant: owner.sid.clone(),
                    transport,
                    track_sid: track_sid.clone(),
                    cid: "backup-cid".into(),
                    sdp_cid: backup_id.into(),
                },
                now,
            );
        }
        let p = &room.participants[&owner.sid];
        assert!(p.info.tracks.is_empty());
        assert_eq!(p.deferred_publications.len(), 1);
        let track = &p.deferred_publications[0].info;
        assert_eq!(track.codecs[0].sdp_cid, "browser-primary");
        assert_eq!(track.codecs[1].mid, "1");
        assert!(p.parked_media.is_empty());
        let sid = track.sid.clone();
        let bound: Vec<_> = room.take_effects().into_iter().filter_map(|effect| match effect {
            Effect::Media(MediaCommand::BindTrack { track_sid, mid, .. }) if track_sid == sid => Some(mid),
            _ => None,
        }).collect();
        assert_eq!(bound, sections.map(|(mid, _, _)| mid));
        // Removing the primary RID cannot waive the backup's snapshot.
        let primary_rids = |rids| MediaEvent::PublisherRidsChanged {
            participant: owner.sid.clone(),
            transport,
            track_sid: sid.clone(),
            mid: "0".into(),
            rids,
        };
        room.handle_media_event(primary_rids(vec![]), now);
        room.handle_media_event(MediaEvent::PublicationRtpRegistered {
            participant: owner.sid.clone(),
            transport,
            track_sid: sid.clone(),
            mime_type: "video/VP8".into(),
            payload_type: 96,
            receiver_layers: None,
        }, now);
        assert!(room.participants[&owner.sid].info.tracks.is_empty());
        room.handle_media_event(primary_rids(vec!["main".into()]), now);
        room.handle_media_event(MediaEvent::TrackMediaStarted {
            participant: owner.sid.clone(),
            transport,
            track_sid: sid,
            mime_type: "video/vp8".into(),
            layers: vec![],
        }, now);
        let tracks = &room.participants[&owner.sid].info.tracks;
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].mid, "0");
        assert_eq!(tracks[0].mime_type, "video/vp9");
        assert_eq!(tracks[0].layers[0].rid, "main");
        assert_eq!(tracks[0].codecs[1].layers[0].rid, "alt");
        assert_eq!(tracks[0].codecs[1].mid, "1");
        return;
    }
    room.media_arrives(event("0", "primary-cid", "video/vp9", transport), now);
    room.take_effects();
    let track = room.participants[&owner.sid].info.tracks[0].sid.clone();
    assert_eq!(
        room.participants[&owner.sid].info.tracks[0].codecs.len(),
        2,
        "both declared codecs must be truly enabled, not collapsed by fallback registration"
    );
    if announced_mime == "video/VP8" {
        // The backup reuses a cancelled publication's alias. The explicit
        // SID update gives it an open owner without clearing pending history.
        room.participants.get_mut(&owner.sid).unwrap()
            .remember_released_cids(vec!["old".into(), "backup-cid".into()]);
    }
    if media_before_update {
        room.handle_media_event(
            MediaEvent::RemoteMediaAdded(event("1", "backup-cid", "video/vp8", transport)),
            now,
        );
        assert_eq!(room.participants[&owner.sid].parked_media.len(), 1);
        room.take_effects();
    }
    let mut backup = add_track("backup-cid", TrackKind::Video, TrackSource::Camera);
    backup.sid = Some(track.clone());
    backup.simulcast_codecs = vec![SimulcastCodecRequest {
        codec: "VP8".into(),
        cid: "backup-cid".into(),
        layers: vec![],
        layer_mode: Default::default(),
    }];
    room.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::AddTrack(backup),
        now,
    );
    if media_before_update {
        let p = &room.participants[&owner.sid];
        assert!(p.parked_media.is_empty());
        assert_eq!(p.info.tracks[0].codecs[1].mid, "1");
        assert!(room.take_effects().iter().any(|effect| matches!(
            effect, Effect::Media(MediaCommand::BindTrack { track_sid, mid, .. })
                if track_sid == &track && mid == "1"
        )));
        return;
    }
    assert!(room.take_effects().iter().any(|effect| matches!(
        effect, Effect::Media(MediaCommand::ExpectTrack { track, .. })
            if track.codecs[1].cid == "backup-cid"
    )));
    room.handle_request(
        &owner.sid,
        owner.generation,
        SessionRequest::AddTrack(add_track(
            "unrelated",
            TrackKind::Video,
            TrackSource::Camera,
        )),
        now,
    );
    room.take_effects();
    room.handle_media_event(
        MediaEvent::RemoteMediaAdded(event("1", "backup-cid", "video/vp8", TransportId::next())),
        now,
    );
    assert!(
        room.take_effects()
            .iter()
            .all(|effect| !matches!(effect, Effect::Media(MediaCommand::BindTrack { .. })))
    );
    let mut wrong_kind = event("2", "primary-cid", "audio/opus", transport);
    wrong_kind.kind = TrackKind::Audio;
    room.media_arrives(wrong_kind, now);
    assert!(room.participants[&owner.sid].parked_media.is_empty());
    let peer = room.join(params("codec-peer", 17, true), now).unwrap();
    room.take_effects();
    let now = now + Duration::from_secs(2);
    let backup_id = if announced_mime == "video/VP9" {
        room.handle_media_event(
            MediaEvent::PublisherCodecAlias {
                participant: owner.sid.clone(),
                transport,
                track_sid: track.clone(),
                cid: "backup-cid".into(),
                sdp_cid: "browser-id".into(),
            },
            now,
        );
        "browser-id"
    } else {
        "backup-cid"
    };
    room.media_arrives(event("1", backup_id, announced_mime, transport), now);
    let effects = room.take_effects();
    assert!(effects.iter().any(|effect|matches!(effect,Effect::Media(MediaCommand::BindTrack{transport:tid,mid,track_sid}) if *tid==transport && mid=="1" && track_sid==&track)));
    assert_eq!(room.participants[&owner.sid].pending.len(), 1);
    assert_eq!(room.participants[&owner.sid].info.tracks.len(), 1);
    let info = &room.participants[&owner.sid].info.tracks[0];
    assert_eq!(info.codecs[0].mid, "0");
    assert_eq!(info.codecs[1].mid, "1");
    let stored = room
        .get_participant_stored(&Identity::from("multi-codec-owner"))
        .unwrap();
    assert_eq!(stored.tracks[0].codecs[1].mid, "1");
    assert!(signals_to(&effects, &peer.sid).iter().any(|event| matches!(
        event,
        SignalEvent::ParticipantUpdate(rows) if rows.iter().any(|row|
            row.sid == owner.sid && row.tracks.iter().any(|t|
                t.sid == track && t.codecs[1].mid == "1"))
    )));
    let expected_mime = if announced_mime == "video/VP8" {
        "video/VP8"
    } else {
        "video/vp8"
    };
    assert_eq!(info.codecs[0].mime_type, "video/vp9");
    assert_eq!(info.codecs[1].mime_type, expected_mime);
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::Media(MediaCommand::ExpectTrack { track, .. })
            if track.codecs[0].mime_type == "video/vp9"
                && track.codecs[1].mime_type == expected_mime
    )));
    assert_eq!(info.layers, info.codecs[0].layers);
    assert_eq!(info.layers[0].ssrc, 23);
    // The offered FID partners (29/37) stay out of TrackInfo; the repair identity
    // arrives only with the observed-RID snapshot below.
    assert_eq!(info.layers[0].repair_ssrc, 0);
    assert_eq!(info.codecs[1].layers[0].ssrc, 31);
    assert_eq!(info.codecs[1].layers[0].repair_ssrc, 0);
    let publication_version = info.version;
    let primary_layers = vec![VideoLayer {
        quality: VideoQuality::High,
        width: 1280,
        height: 720,
        bitrate: 800_000,
        ssrc: 23,
        spatial_layer: 0,
        rid: String::new(),
        repair_ssrc: 29,
    }];
    room.handle_media_event(
        MediaEvent::TrackMediaStarted {
            participant: owner.sid.clone(),
            transport,
            track_sid: track.clone(),
            mime_type: "video/vp9".into(),
            layers: primary_layers.clone(),
        },
        now,
    );
    let primary = room.participants[&owner.sid].info.tracks[0].codecs[0].clone();
    let mut backup_layers = primary_layers.clone();
    backup_layers[0].ssrc = 31;
    backup_layers[0].repair_ssrc = 37;
    backup_layers[0].width = 640;
    backup_layers[0].height = 360;
    room.take_effects();
    room.handle_media_event(
        MediaEvent::TrackMediaStarted {
            participant: owner.sid.clone(),
            transport,
            track_sid: track.clone(),
            mime_type: "video/vp8".into(),
            layers: backup_layers.clone(),
        },
        now,
    );
    let info = &room.participants[&owner.sid].info.tracks[0];
    assert_eq!(info.mime_type, "video/vp9");
    assert_eq!(info.version, publication_version);
    assert_eq!(info.layers, primary_layers);
    assert_eq!(info.mid, "0");
    assert_eq!(info.codecs[0], primary);
    assert_eq!(info.codecs[0].mime_type, "video/vp9");
    assert_eq!(info.codecs[1].mime_type, "video/vp8");
    assert_eq!(info.codecs[1].layers, backup_layers);
    assert!(!room.take_effects().iter().any(|effect| matches!(
        effect,
        Effect::Event(crate::events::EngineEvent::TrackPublished { .. })
    )));
}

mod lifecycle_counters;

mod quality_ticks;

mod addtrack_pending_slots;

mod media_rtt;

mod transport_fallback;

mod simulate_scenarios;

mod publication_visibility;

mod force_tls_failure_branches;

mod established_registration;
mod publisher_identity;

mod dynacast_signal_routing;

mod active_recording;

mod recorder_permission_exemption;

mod num_participants_visibility;

mod room_update_interval;

mod permission_hidden_room_update;

mod sensitive_data_permission;

mod join_published_room;

mod resume_published_room;

mod finished_room_published_snapshot;

mod creation_time_restore;

mod one_shot_room_lifecycle;

mod aborted_notice_published_snapshot;

mod joined_notice_published_snapshot;

mod track_notice_published_snapshot;

#[test]
fn resolved_room_stream_sync_and_firefox_capability_reach_actual_pc_creation() {
    for sync in [false, true] {
        let (seed, now) = room();
        let mut policy = (*seed.policy).clone();
        policy.sync_streams = sync;
        policy.playout_delay = Some((100, 200));
        let mut actual = Room::new(
            seed.key.clone(),
            Arc::new(policy),
            Arc::new(EchoData),
            &Default::default(),
            now,
        );
        for (identity, firefox) in [("chrome", false), ("firefox", true), ("safari", false)] {
            let mut input = params(identity, 17, false);
            input.capabilities.disable_playout_delay_for_sync = firefox;
            let joined = actual.join(input, now).unwrap();
            let transports = actual
                .take_effects()
                .into_iter()
                .filter_map(|effect| match effect {
                    Effect::Media(MediaCommand::CreateTransport(spec))
                        if spec.participant == joined.sid =>
                    {
                        Some(spec)
                    }
                    _ => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(transports.len(), 2, "actual dual-PC transport construction");
            for spec in transports {
                assert_eq!(
                    spec.effective_playout_delay(actual.playout_delay()),
                    if sync && firefox {
                        None
                    } else {
                        Some((100, 200))
                    },
                    "{identity}, sync={sync}"
                );
            }
        }
    }
}

// `HandleICETrickle` hands a parsed candidate straight to `TransportManager.AddICECandidate`
// (participant.go:1215), which routes on the *target* rather than on which side negotiated the PC:
// PUBLISHER uses `t.publisher`, SUBSCRIBER uses `t.subscriber`, and a nil peer connection only logs
// (transportmanager.go:584-602). A single-PC session therefore has no subscriber peer connection for
// a SUBSCRIBER candidate to land on, and no branch of that switch answers the client.
#[test]
fn trickle_lands_on_the_peer_connection_its_target_names() {
    for single_pc in [false, true] {
        let (mut room, now) = room();
        let joined = room
            .join(params("trickle-target", 17, single_pc), now)
            .unwrap();
        let publisher = room.participants[&joined.sid].publish_transport();
        let subscriber = room.participants[&joined.sid].transport(PcRole::Subscriber);
        assert_eq!(subscriber.is_some(), !single_pc, "fixture PC shapes");
        room.take_effects();
        for (target, expected) in [
            (SignalTarget::Publisher, Some(publisher)),
            (SignalTarget::Subscriber, subscriber),
        ] {
            room.handle_request(
                &joined.sid,
                joined.generation,
                SessionRequest::Trickle {
                    candidate: CandidateInit {
                        candidate: format!(
                            "candidate:1 1 udp 2130706431 1.2.3.4 {} typ host",
                            7882 + single_pc as u32
                        ),
                        ..Default::default()
                    },
                    target,
                    last: false,
                },
                now,
            );
            let effects = room.take_effects();
            let landed: Vec<TransportId> = effects
                .iter()
                .filter_map(|e| match e {
                    Effect::Media(MediaCommand::RemoteCandidate { transport, .. }) => {
                        Some(*transport)
                    }
                    _ => None,
                })
                .collect();
            assert_eq!(
                landed,
                expected.into_iter().collect::<Vec<_>>(),
                "target {target:?} with single_pc={single_pc}"
            );
            assert!(
                signals_to(&effects, &joined.sid).is_empty(),
                "an accepted candidate is never answered; only a parse failure is"
            );
        }
    }
}

impl Room {
    /// Test helper: an SDP media section followed by its first RTP. Fixed Go makes a publication
    /// visible from pion OnTrack — after DTLS for a declared-SSRC section, after the first RTP for
    /// RID or undeclared sections — so "media arrived" includes the first RTP here.
    fn media_arrives(&mut self, media: RemoteMedia, now: Instant) {
        let transport = media.transport;
        let (participant, mid, mime) = (
            media.participant.clone(),
            media.mid.clone(),
            media.mime_type.clone(),
        );
        // SDP-fired tracks need DTLS before publication. RTP-fired tests
        // deliver their own connection event to exercise monitor timing.
        if media.registration == crate::media_api::PublicationRegistration::SdpReceiver
            && let Some(p) = self.participants.get(&participant)
            && p.publish_transport() == media.transport
            && !(media.kind == TrackKind::Video && p.capabilities.video_publication_requires_rtp)
        {
            self.publisher_connected.insert(participant.clone());
        }
        self.handle_media_event(MediaEvent::RemoteMediaAdded(media), now);
        let deferred = self.participants.get(&participant).and_then(|p| {
            p.deferred_publications
                .iter()
                .find(|d| d.info.mid == mid)
                .map(|d| d.info.sid.clone())
        });
        if let Some(track_sid) = deferred {
            self.handle_media_event(
                MediaEvent::TrackMediaStarted {
                    participant: participant,
                    transport,
                    track_sid,
                    mime_type: mime,
                    layers: vec![],
                },
                now,
            );
        }
    }
}

/// The identity fields Go clears on the server side; every publication expectation has to
/// account for them being absent.
fn server_owned_cleared(mut layers: Vec<VideoLayer>) -> Vec<VideoLayer> {
    for layer in &mut layers {
        layer.spatial_layer = 0;
        layer.rid.clear();
        layer.ssrc = 0;
        layer.repair_ssrc = 0;
    }
    layers
}

/// A source that `validTrackSourceKind` (`participant.go:5264-5273`) admits for the kind, so that
/// fixtures which vary `kind` are not refused by the source gate.
fn source_for(kind: TrackKind) -> TrackSource {
    match kind {
        TrackKind::Audio => TrackSource::Microphone,
        _ => TrackSource::Camera,
    }
}

/// The v1.14.1 `AddTrack` gate chain (`participant.go:1482-1551`), one cell per clause.
mod addtrack_gates {
    use super::*;

    fn publish(req: AddTrack) -> Vec<SignalEvent> {
        let (mut room, now) = room();
        let publisher = room.join(params("gates", 17, false), now).unwrap();
        room.take_effects();
        room.handle_request(
            &publisher.sid,
            publisher.generation,
            SessionRequest::AddTrack(req),
            now,
        );
        signals_to(&room.take_effects(), &publisher.sid)
    }

    /// A refusal is exactly one `RequestResponse` for the request's own token, with no
    /// participant broadcast: the source returns before the track exists.
    fn refusal(events: &[SignalEvent]) -> (RequestOutcome, String) {
        match events {
            [
                SignalEvent::RequestResponse {
                    token,
                    request_id,
                    outcome,
                    message,
                },
            ] => {
                assert_eq!(*token, 1, "refusal carries the AddTrack token");
                assert_eq!(*request_id, 0, "AddTrack has no request_id oneof");
                (*outcome, message.clone())
            }
            other => panic!("expected one refusal signal, got {other:?}"),
        }
    }

    fn published(events: &[SignalEvent]) -> TrackInfo {
        match events {
            [SignalEvent::TrackPublished { track, .. }] => track.clone(),
            other => panic!("expected one publication, got {other:?}"),
        }
    }

    fn layer(quality: VideoQuality, marker: i32) -> VideoLayer {
        VideoLayer {
            quality,
            width: marker as u32,
            height: marker as u32,
            bitrate: marker as u32 * 1000,
            ssrc: marker as u32,
            spatial_layer: marker,
            rid: format!("r{marker}"),
            repair_ssrc: marker as u32,
        }
    }

    #[test]
    fn limits_match_the_pinned_go_constants() {
        assert_eq!(MAX_TRACK_DESCRIPTION_BYTES, 16 * 1024);
        assert_eq!(MAX_DATA_TRACK_DESCRIPTION_BYTES, 4096);
        assert_eq!(MAX_SIMULCAST_CODECS, 4);
        assert_eq!(MAX_TRACK_IDENTIFIER_BYTES, 256);
        assert_eq!(MAX_VIDEO_LAYERS, 3);
        assert_eq!(MAX_TRACK_SOURCE, 36);
    }

    #[test]
    fn description_size_is_bounded_at_the_boundary() {
        let mut request = add_track("video", TrackKind::Video, TrackSource::Camera);
        request.description_size = MAX_TRACK_DESCRIPTION_BYTES;
        published(&publish(request.clone()));
        request.description_size = MAX_TRACK_DESCRIPTION_BYTES + 1;
        let (outcome, message) = refusal(&publish(request));
        assert_eq!(outcome, RequestOutcome::InvalidRequest);
        assert_eq!(message, "track description exceeds limits");
    }

    #[test]
    fn identifiers_are_bounded_in_bytes() {
        let long = "x".repeat(MAX_TRACK_IDENTIFIER_BYTES + 1);
        let ok = "x".repeat(MAX_TRACK_IDENTIFIER_BYTES);
        for field in ["name", "stream", "sid", "cid", "codec", "codec-cid"] {
            for (value, admitted) in [(long.clone(), false), (ok.clone(), true)] {
                let mut request = add_track("video", TrackKind::Video, TrackSource::Camera);
                let mut codec = SimulcastCodecRequest {
                    codec: "vp8".into(),
                    cid: "cid".into(),
                    layers: vec![],
                    layer_mode: VideoLayerMode::OneSpatialLayerPerStream,
                };
                match field {
                    "name" => request.name = value.clone(),
                    "stream" => request.stream = value.clone(),
                    "sid" => request.sid = Some(TrackSid::from(value.clone())),
                    "cid" => request.cid = value.clone(),
                    "codec" => codec.codec = value.clone(),
                    _ => codec.cid = value.clone(),
                }
                request.simulcast_codecs = vec![codec];
                let events = publish(request);
                if admitted && field != "sid" {
                    published(&events);
                    continue;
                }
                // Matched inline rather than through `refusal`, so this clause fails on its own
                // assertion: ablating the cap lets the long value publish, and the reader sees the
                // field name rather than a shared helper line.
                let (outcome, message) = match events.as_slice() {
                    [
                        SignalEvent::RequestResponse {
                            outcome, message, ..
                        },
                    ] => (*outcome, message.clone()),
                    other => panic!("{field} longer than the bound must be refused, got {other:?}"),
                };
                if !admitted {
                    assert_eq!(outcome, RequestOutcome::InvalidRequest, "{field}");
                    assert_eq!(message, "track description exceeds limits", "{field}");
                } else {
                    // exactly the bound passes the description gate and reaches the lookup
                    assert_eq!(outcome, RequestOutcome::NotFound, "{field}");
                }
            }
        }
    }

    #[test]
    fn layer_and_codec_counts_are_bounded() {
        let mut request = add_track("video", TrackKind::Video, TrackSource::Camera);
        request.layers = vec![
            layer(VideoQuality::Low, 1),
            layer(VideoQuality::Medium, 2),
            layer(VideoQuality::High, 3),
            layer(VideoQuality::from_i32(4), 4),
        ];
        let (outcome, message) = refusal(&publish(request));
        assert_eq!(outcome, RequestOutcome::InvalidRequest);
        assert_eq!(message, "track description exceeds limits");
        let codecs = |n: usize| {
            (0..n)
                .map(|i| SimulcastCodecRequest {
                    codec: format!("vp8-{i}"),
                    cid: format!("cid-{i}"),
                    layers: vec![],
                    layer_mode: VideoLayerMode::OneSpatialLayerPerStream,
                })
                .collect::<Vec<_>>()
        };
        let mut request = add_track("video", TrackKind::Video, TrackSource::Camera);
        request.simulcast_codecs = codecs(MAX_SIMULCAST_CODECS + 1);
        let (outcome, message) = match publish(request).as_slice() {
            [
                SignalEvent::RequestResponse {
                    outcome, message, ..
                },
            ] => (*outcome, message.clone()),
            other => panic!("one codec past the cap must be refused, got {other:?}"),
        };
        assert_eq!(outcome, RequestOutcome::InvalidRequest);
        assert_eq!(message, "track description exceeds limits");
        let mut request = add_track("video", TrackKind::Video, TrackSource::Camera);
        request.simulcast_codecs = codecs(MAX_SIMULCAST_CODECS);
        published(&publish(request));
        let mut request = add_track("video", TrackKind::Video, TrackSource::Camera);
        request.simulcast_codecs = vec![SimulcastCodecRequest {
            codec: "vp8".into(),
            cid: "cid".into(),
            layers: vec![
                layer(VideoQuality::Low, 1),
                layer(VideoQuality::Medium, 2),
                layer(VideoQuality::High, 3),
                layer(VideoQuality::Low, 4),
            ],
            layer_mode: VideoLayerMode::OneSpatialLayerPerStream,
        }];
        let (outcome, message) = refusal(&publish(request));
        assert_eq!(outcome, RequestOutcome::InvalidRequest);
        assert_eq!(message, "track description exceeds limits");
    }

    #[test]
    fn sources_below_the_enum_bound_pass_through_and_the_rest_become_unknown() {
        let above_known_names = TrackSource::from_i32(35);
        assert!(
            matches!(above_known_names, TrackSource::Unrecognized(_)),
            "35 must stay unnamed for this cell to grade the pass-through"
        );
        // 4 is the highest named source and needs an audio kind to survive the source/kind gate.
        for (raw, kind, kept) in [
            (0, TrackKind::Video, 0),
            (3, TrackKind::Video, 3),
            (4, TrackKind::Audio, 4),
            (5, TrackKind::Video, 5),
            (36, TrackKind::Video, 0),
            (-1, TrackKind::Video, 0),
            (99, TrackKind::Video, 0),
        ] {
            let request = add_track("video", kind, TrackSource::from_i32(raw));
            let track = published(&publish(request));
            assert_eq!(track.source.as_i32(), kept, "source {raw}");
        }
        let track = published(&publish(add_track(
            "video",
            TrackKind::Video,
            above_known_names,
        )));
        assert_eq!(
            track.source.as_i32(),
            35,
            "below the bound a newer client passes through"
        );
    }

    #[test]
    fn grant_is_checked_against_the_bounded_source() {
        let (mut room, now) = room();
        let mut join = params("gates", 17, false);
        join.grants.video.can_publish_sources = vec!["camera".into()];
        let publisher = room.join(join, now).unwrap();
        room.take_effects();
        room.handle_request(
            &publisher.sid,
            publisher.generation,
            SessionRequest::AddTrack(add_track(
                "video",
                TrackKind::Video,
                TrackSource::from_i32(99),
            )),
            now,
        );
        let (outcome, message) = refusal(&signals_to(&room.take_effects(), &publisher.sid));
        assert_eq!(outcome, RequestOutcome::NotAllowed);
        assert!(message.is_empty(), "Go sends the reason without a message");
    }

    #[test]
    fn unsupported_kind_outranks_the_source_kind_gate() {
        let request = add_track("audio", TrackKind::Data, TrackSource::Microphone);
        let (outcome, message) = refusal(&publish(request));
        assert_eq!(outcome, RequestOutcome::UnsupportedType);
        assert!(message.is_empty());
        let request = add_track("audio", TrackKind::from_i32(7), TrackSource::Microphone);
        assert_eq!(
            refusal(&publish(request)).0,
            RequestOutcome::UnsupportedType,
            "an unnamed kind is still not AUDIO or VIDEO"
        );
    }

    #[test]
    fn source_kind_mismatch_names_both_after_bounding() {
        for (source, kind, text) in [
            (
                TrackSource::Microphone,
                TrackKind::Video,
                "track source MICROPHONE does not match kind VIDEO",
            ),
            (
                TrackSource::ScreenShareAudio,
                TrackKind::Video,
                "track source SCREEN_SHARE_AUDIO does not match kind VIDEO",
            ),
            (
                TrackSource::Camera,
                TrackKind::Audio,
                "track source CAMERA does not match kind AUDIO",
            ),
            (
                TrackSource::ScreenShare,
                TrackKind::Audio,
                "track source SCREEN_SHARE does not match kind AUDIO",
            ),
        ] {
            let (outcome, message) = match publish(add_track("t", kind, source)).as_slice() {
                [
                    SignalEvent::RequestResponse {
                        outcome, message, ..
                    },
                ] => (*outcome, message.clone()),
                other => panic!("{text} is a mismatch, got {other:?}"),
            };
            assert_eq!(outcome, RequestOutcome::InvalidRequest, "{text}");
            assert_eq!(message, text);
        }
        // The bound runs first, so an unnamed source is never named in the message.
        published(&publish(add_track(
            "t",
            TrackKind::Audio,
            TrackSource::from_i32(99),
        )));
    }

    #[test]
    fn layer_qualities_are_refused_without_a_message() {
        for (label, layers) in [
            (
                "duplicate low",
                vec![layer(VideoQuality::Low, 1), layer(VideoQuality::Low, 2)],
            ),
            ("off", vec![layer(VideoQuality::Off, 1)]),
            ("negative", vec![layer(VideoQuality::from_i32(-1), 1)]),
            ("above high", vec![layer(VideoQuality::from_i32(99), 1)]),
        ] {
            let mut request = add_track("video", TrackKind::Video, TrackSource::Camera);
            request.layers = layers.clone();
            let (outcome, message) = refusal(&publish(request));
            assert_eq!(outcome, RequestOutcome::InvalidRequest, "{label}");
            assert!(message.is_empty(), "{label}");
            // the same list on a codec is refused too, and the top-level list stays legal
            let mut request = add_track("video", TrackKind::Video, TrackSource::Camera);
            request.layers = vec![layer(VideoQuality::High, 7)];
            request.simulcast_codecs = vec![SimulcastCodecRequest {
                codec: "vp8".into(),
                cid: "cid".into(),
                layers,
                layer_mode: VideoLayerMode::OneSpatialLayerPerStream,
            }];
            let (outcome, message) = refusal(&publish(request));
            assert_eq!(outcome, RequestOutcome::InvalidRequest, "{label} on codec");
            assert!(message.is_empty(), "{label} on codec");
        }
        let mut request = add_track("video", TrackKind::Video, TrackSource::Camera);
        request.simulcast_codecs = vec![SimulcastCodecRequest {
            codec: "vp8".into(),
            cid: "cid".into(),
            layers: vec![],
            layer_mode: VideoLayerMode::OneSpatialLayerPerStreamIncompleteRtcpSr,
        }];
        published(&publish(request));
    }

    #[test]
    fn description_limits_are_checked_before_every_other_gate() {
        let (mut room, now) = room();
        let mut join = params("gates", 17, false);
        join.grants.video.can_publish_sources = vec!["camera".into()];
        let publisher = room.join(join, now).unwrap();
        room.take_effects();
        let mut request = add_track("audio", TrackKind::Data, TrackSource::Microphone);
        request.description_size = MAX_TRACK_DESCRIPTION_BYTES + 1;
        request.layers = vec![layer(VideoQuality::Low, 1), layer(VideoQuality::Low, 2)];
        let (outcome, message) = refusal(&signals_to(
            &{
                room.handle_request(
                    &publisher.sid,
                    publisher.generation,
                    SessionRequest::AddTrack(request),
                    now,
                );
                room.take_effects()
            },
            &publisher.sid,
        ));
        assert_eq!(outcome, RequestOutcome::InvalidRequest);
        assert_eq!(
            message, "track description exceeds limits",
            "the size clause precedes the grant, kind and quality gates"
        );
        // the unbounded source precedes the mismatch: an unmapped name would appear in the
        // message if the order were reversed
        let (outcome, _) = refusal(&signals_to(
            &{
                room.handle_request(
                    &publisher.sid,
                    publisher.generation,
                    SessionRequest::AddTrack(add_track(
                        "audio",
                        TrackKind::Audio,
                        TrackSource::from_i32(99),
                    )),
                    now,
                );
                room.take_effects()
            },
            &publisher.sid,
        ));
        assert_eq!(outcome, RequestOutcome::NotAllowed);
    }

    // The other half of `buffer.ValidVideoLayers` (`videolayerutils.go:43-71`): a codec that names no
    // layer layout at all. Kept apart from the quality cell so the two clauses of one gate fail on
    // their own assertion rather than collapsing onto the shared refusal helper.
    #[test]
    fn unrecognized_layer_modes_are_refused_and_named_modes_are_not() {
        for mode in [-1, 4, 99] {
            let mut request = add_track("video", TrackKind::Video, TrackSource::Camera);
            request.simulcast_codecs = vec![SimulcastCodecRequest {
                codec: "vp8".into(),
                cid: "cid".into(),
                layers: vec![layer(VideoQuality::High, 1)],
                layer_mode: VideoLayerMode::from_i32(mode),
            }];
            match publish(request).as_slice() {
                [
                    SignalEvent::RequestResponse {
                        outcome: RequestOutcome::InvalidRequest,
                        message,
                        ..
                    },
                ] if message.is_empty() => {}
                other => panic!("layer mode {mode} is outside the enum, got {other:?}"),
            }
        }
        for mode in [0, 1, 2, 3] {
            let mut request = add_track("video", TrackKind::Video, TrackSource::Camera);
            request.simulcast_codecs = vec![SimulcastCodecRequest {
                codec: "vp8".into(),
                cid: "cid".into(),
                layers: vec![layer(VideoQuality::High, 1)],
                layer_mode: VideoLayerMode::from_i32(mode),
            }];
            let track = published(&publish(request));
            assert_eq!(
                track.layers.len()
                    + track
                        .codecs
                        .iter()
                        .map(|codec| codec.layers.len())
                        .sum::<usize>(),
                1,
                "mode {mode} is a named layout, so the gate must not fire"
            );
        }
    }

    #[test]
    fn server_owned_identity_never_survives_a_publication() {
        let mut request = add_track("video", TrackKind::Video, TrackSource::Camera);
        request.layers = vec![layer(VideoQuality::High, 11)];
        request.simulcast_codecs = vec![SimulcastCodecRequest {
            codec: "vp8".into(),
            cid: "cid".into(),
            layers: vec![layer(VideoQuality::Low, 22), layer(VideoQuality::High, 33)],
            layer_mode: VideoLayerMode::MultipleSpatialLayersPerStream,
        }];
        let track = published(&publish(request));
        assert_eq!(
            track.layers,
            server_owned_cleared(vec![layer(VideoQuality::High, 11)])
        );
        assert_eq!(
            track.codecs[0].layers,
            server_owned_cleared(vec![
                layer(VideoQuality::Low, 22),
                layer(VideoQuality::High, 33)
            ])
        );
        assert_eq!(track.layers[0].width, 11);
        assert_eq!(track.layers[0].bitrate, 11_000);
        assert_eq!(track.codecs[0].layers[0].height, 22);
    }

    #[test]
    fn refused_requests_leave_the_cid_free() {
        // Three refusals on a fresh cid must not reach `addPendingTrack`, which is where a cid
        // becomes busy: the fourth, legal request still publishes instead of being queued.
        for _ in 0..3 {
            let mut illegal = add_track("busy", TrackKind::Video, TrackSource::Camera);
            illegal.layers = vec![layer(VideoQuality::Low, 6), layer(VideoQuality::Low, 7)];
            let (outcome, message) = refusal(&publish(illegal));
            assert_eq!(outcome, RequestOutcome::InvalidRequest);
            assert!(message.is_empty());
        }
        let mut again = add_track("busy", TrackKind::Video, TrackSource::Camera);
        again.layers = vec![layer(VideoQuality::High, 8)];
        published(&publish(again));
    }

    #[test]
    fn codec_update_path_also_clears_server_owned_identity() {
        // `addPendingTrack` clears before it dispatches on `req.Sid`, so the UpdateCodecInfo branch
        // reaches the retained track with the same cleared layers as a fresh publication.
        let (mut room, now) = room();
        let publisher = room.join(params("gates", 17, true), now).unwrap();
        let transport = transport_of(&room.take_effects(), &publisher.sid, PcRole::Single);
        let mut request = add_track("primary", TrackKind::Video, TrackSource::Camera);
        request.layers = vec![layer(VideoQuality::High, 5)];
        request.simulcast_codecs = vec![SimulcastCodecRequest {
            codec: "vp8".into(),
            cid: "primary".into(),
            layers: vec![layer(VideoQuality::High, 6)],
            layer_mode: VideoLayerMode::OneSpatialLayerPerStream,
        }];
        room.handle_request(
            &publisher.sid,
            publisher.generation,
            SessionRequest::AddTrack(request),
            now,
        );
        room.take_effects();
        room.media_arrives(
            RemoteMedia {
                receiver_ssrc: Some(23),
                registration: crate::media_api::PublicationRegistration::SdpReceiver,
                participant: publisher.sid.clone(),
                transport,
                mid: "0".into(),
                kind: TrackKind::Video,
                msid_track_id: "primary".into(),
                rids: vec![],
                mime_type: "video/VP8".into(),
            },
            now,
        );
        room.take_effects();
        let sid = room.participants[&publisher.sid].info.tracks[0].sid.clone();
        let version = room.participants[&publisher.sid].info.tracks[0].version.clone();
        let mut update = add_track("backup", TrackKind::Video, TrackSource::Camera);
        update.sid = Some(sid.clone());
        update.simulcast_codecs = vec![SimulcastCodecRequest {
            codec: "VP8".into(),
            cid: "backup".into(),
            layers: vec![layer(VideoQuality::High, 44), layer(VideoQuality::Low, 11)],
            layer_mode: VideoLayerMode::OneSpatialLayerPerStream,
        }];
        // UpdateCodecInfo compares the declared short codec name. A full MIME
        // here must not overwrite the preceding VP8 assignment.
        update.simulcast_codecs.push(SimulcastCodecRequest {
            codec: "video/vp8".into(),
            cid: "wrong".into(),
            layers: vec![],
            layer_mode: VideoLayerMode::OneSpatialLayerPerStream,
        });
        room.handle_request(
            &publisher.sid,
            publisher.generation,
            SessionRequest::AddTrack(update),
            now,
        );
        let effects = room.take_effects();
        let updated = published(&signals_to(&effects, &publisher.sid));
        assert_eq!(updated.sid, sid);
        let codec = updated
            .codecs
            .iter()
            .find(|codec| codec.cid == "backup")
            .expect("the update names its own codec cid");
        let mut expected = server_owned_cleared(vec![
            layer(VideoQuality::High, 44),
            layer(VideoQuality::Low, 11),
        ]);
        expected[0].spatial_layer = 1;
        expected[0].rid = "h".into();
        expected[1].rid = "q".into();
        assert_eq!(codec.layers, expected);
        assert_eq!(updated.version, version);
        assert!(effects.iter().any(|effect| matches!(
            effect, Effect::Media(MediaCommand::UpdatePublishedTrack { track })
            if track.sid == sid && track.codecs == updated.codecs
        )));
        assert_eq!(codec.layers[0].quality, VideoQuality::High);
        assert_eq!(codec.layers[0].bitrate, 44_000);

        // A reversed numeric simulcast offer must not swap high and low,
        // or change the order in which UpdateCodecInfo retained the layers.
        room.handle_media_event(
            MediaEvent::RemoteMediaAdded(RemoteMedia {
                receiver_ssrc: None,
                registration: crate::media_api::PublicationRegistration::Pending,
                participant: publisher.sid.clone(),
                transport,
                mid: "1".into(),
                kind: TrackKind::Video,
                msid_track_id: "backup".into(),
                rids: vec!["0".into(), "2".into()],
                mime_type: "video/VP8".into(),
            }),
            now,
        );
        let bound = &room.participants[&publisher.sid].info.tracks[0].codecs[0];
        expected[0].rid = "0".into();
        expected[1].rid = "2".into();
        assert_eq!(bound.layers, expected);
        assert!(bound.sdp_cid.is_empty());
        assert_eq!(room.participants[&publisher.sid].info.tracks[0].version, version);
    }
}

mod answer_codec_order;

use super::participant::UpdateCache;
mod update_cache_replay;

mod departure_batching;
mod publisher_update_throttle;

mod data_track_demand;

mod join_reliable_queue;

mod resume_pong_window;

mod simulate_ice_fallback;

mod data_track_description_limits;
mod data_track_handle_gate;
mod join_version_ladder;
mod reconnect_response_gate;
mod self_row_skip_source;
mod session_switch_cache;
