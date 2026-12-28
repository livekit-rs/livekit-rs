//! The allocator clause set has to be readable from the engine's own recording model: the token join
//! and the WHIP create carry `AutomaticRecording`, not a `RoomEgress` (`roommanager.go:691` ->
//! `roomallocator.go:99`). These cells grade the projection, then the wired join path.
use std::sync::Arc;

use super::*;
use rtc_core::events::NullSink;
use rtc_core::permission::{Grants, RoomConfig, VideoGrant};
use rtc_core::session::{ClientCapabilities, ClientMeta, JoinParams, SdkKind};
use rtc_runtime::net::{LocalInterface, NetConfig, NetRouter};

fn claim(egress: pb::RoomEgress) -> RoomConfig {
    RoomConfig {
        automatic_recording: Some(room_egress_in(&egress)),
        empty_timeout_s: Some(30),
        ..Default::default()
    }
}

fn join(name: &str, room_config: Option<RoomConfig>) -> JoinParams {
    JoinParams {
        room: rtc_core::ids::RoomKey::new(rtc_core::ids::ProjectId::local(), name),
        grants: Grants {
            identity: name.into(),
            video: VideoGrant {
                room_join: true,
                room: name.into(),
                ..Default::default()
            },
            room_config,
            ..Default::default()
        },
        identity: name.into(),
        name: String::new(),
        metadata: String::new(),
        attributes: std::collections::BTreeMap::new(),
        client: ClientMeta {
            sdk: SdkKind::Js,
            protocol: 17,
            ..Default::default()
        },
        capabilities: ClientCapabilities {
            subscriber_primary: true,
            ..Default::default()
        },
        auto_subscribe: true,
        auto_subscribe_data_track: false,
        adaptive_stream: false,
        single_pc: true,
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

/// Every clause `roomallocator.go:99` can emit, reached through `AutomaticRecording` instead of the
/// protobuf, i.e. through the same `room_egress_in`/`room_egress_out` pair the durable record uses. The
/// v2 legs are carried as wire bytes, so each row proves those bytes survive the round trip far enough
/// to be judged; the order-sensitive pairs (`source` before `outputs`, output-count before
/// `capture_data`) are pinned by a row that fails if the switch is reordered.
#[test]
fn the_core_recording_model_reaches_every_allocator_clause() {
    let file = |kind: i32| pb::Output {
        config: Some(pb::output::Config::File(pb::FileOutput {
            file_type: kind,
            filepath: "out".into(),
            disable_manifest: false,
        })),
        ..Default::default()
    };
    let stream = || pb::Output {
        config: Some(pb::output::Config::Stream(pb::StreamOutput {
            protocol: 1,
            urls: vec!["rtmp://d.example.invalid/live".into()],
            destinations: vec![],
        })),
        ..Default::default()
    };
    let room = |source: bool, outputs: Vec<pb::Output>| pb::StartEgressRequest {
        source: source.then_some(pb::start_egress_request::Source::Media(
            pb::MediaSource::default(),
        )),
        outputs,
        ..Default::default()
    };
    let participant = |capture_data: bool, outputs: Vec<pb::Output>| pb::ParticipantEgressConfig {
        capture_data,
        outputs,
        ..Default::default()
    };
    let mcap = pb::EncodedFileType::Mcap as i32;
    let rows: Vec<(&str, pb::RoomEgress, Option<&str>)> = vec![
        (
            "v1 composite plus v2 room leg",
            pb::RoomEgress {
                room: Some(pb::RoomCompositeEgressRequest::default()),
                room_egress: Some(room(true, vec![file(mcap)])),
                ..Default::default()
            },
            Some("room and room_egress are mutually exclusive"),
        ),
        (
            "v1 participant plus v2 participant config",
            pb::RoomEgress {
                participant: Some(pb::AutoParticipantEgress::default()),
                participant_egress: Some(participant(false, vec![file(mcap)])),
                ..Default::default()
            },
            Some("participant and participant_egress are mutually exclusive"),
        ),
        (
            "v1 tracks plus v2 track config",
            pb::RoomEgress {
                tracks: Some(pb::AutoTrackEgress::default()),
                track_egress: Some(pb::TrackEgressConfig::default()),
                ..Default::default()
            },
            Some("tracks and track_egress are mutually exclusive"),
        ),
        (
            "v2 room leg with source and output",
            pb::RoomEgress {
                room_egress: Some(room(true, vec![file(mcap)])),
                ..Default::default()
            },
            None,
        ),
        (
            "v2 room leg without an output",
            pb::RoomEgress {
                room_egress: Some(room(true, vec![])),
                ..Default::default()
            },
            Some("room_egress requires an output"),
        ),
        (
            "v2 room leg without a source",
            pb::RoomEgress {
                room_egress: Some(room(false, vec![file(mcap)])),
                ..Default::default()
            },
            Some("room_egress requires a source"),
        ),
        (
            "v2 participant leg without an output",
            pb::RoomEgress {
                participant_egress: Some(participant(true, vec![])),
                ..Default::default()
            },
            Some("participant_egress requires an output"),
        ),
        (
            "capture_data with a stream output",
            pb::RoomEgress {
                participant_egress: Some(participant(true, vec![stream()])),
                ..Default::default()
            },
            Some("participant_egress capture_data requires a single MCAP file output"),
        ),
        (
            "capture_data with a single MCAP file",
            pb::RoomEgress {
                participant_egress: Some(participant(true, vec![file(mcap)])),
                ..Default::default()
            },
            None,
        ),
        (
            // Go compares against `EncodedFileType_MCAP` only, so the sole MCAP file is the one
            // shape that survives `capture_data`.
            "capture_data with a single MP4 file",
            pb::RoomEgress {
                participant_egress: Some(participant(
                    true,
                    vec![file(pb::EncodedFileType::Mp4 as i32)],
                )),
                ..Default::default()
            },
            Some("participant_egress capture_data requires a single MCAP file output"),
        ),
        (
            "v2 track leg without an output",
            pb::RoomEgress {
                track_egress: Some(pb::TrackEgressConfig::default()),
                ..Default::default()
            },
            Some("track_egress requires an output"),
        ),
        (
            // `egress/auto.go:42`: a present-but-empty v2 room leg still launches, so it is judged
            // like any other present one.
            "empty v2 room leg",
            pb::RoomEgress {
                room_egress: Some(pb::StartEgressRequest::default()),
                ..Default::default()
            },
            Some("room_egress requires a source"),
        ),
        (
            // Go's `RoomEgress{}`: present config, no alternatives, nothing to refuse.
            "present but empty config",
            pb::RoomEgress::default(),
            None,
        ),
    ];
    for (name, egress, expected) in rows {
        let cfg = room_egress_in(&egress);
        assert_eq!(
            validate_recording_shape(&cfg).err().as_deref(),
            expected,
            "{name}"
        );
    }
    // A carrier that is not a `StartEgressRequest` reads as no v2 leg (`room_egress_out`'s documented
    // fallback for bytes outside this projection), so it cannot manufacture a refusal.
    assert_eq!(
        validate_recording_shape(&core::AutomaticRecording {
            room_egress_wire: Some(vec![0xff, 0xff]),
            ..Default::default()
        }),
        Ok(()),
        "an undecodable carrier is not a v2 alternative"
    );
}

/// The gate must fire where Go runs it: inside the allocator, before the room exists and before the
/// launch selector consults the worker bus. A valid shape therefore has to reach the launcher-absent
/// refusal instead.
#[tokio::test]
async fn the_wired_join_refuses_the_shape_before_the_worker_bus() {
    let mut cfg = crate::test_support::config();
    cfg.node_id = rtc_core::ids::new_sid("ND_");
    let local = std::net::Ipv4Addr::LOCALHOST.into();
    let net = NetRouter::start(NetConfig {
        udp_enabled: false,
        udp_port: None,
        port_range: (0, 0),
        tcp_port: None,
        interfaces: vec![LocalInterface {
            bind: local,
            advertise: local,
        }],
    })
    .await
    .unwrap();
    let app =
        crate::state::CompatServices::new(Arc::new(cfg)).assemble(net.clone(), Arc::new(NullSink));
    let dual = claim(pb::RoomEgress {
        room: Some(pb::RoomCompositeEgressRequest::default()),
        room_egress: Some(pb::StartEgressRequest {
            source: Some(pb::start_egress_request::Source::Media(
                pb::MediaSource::default(),
            )),
            outputs: vec![pb::Output {
                config: Some(pb::output::Config::File(pb::FileOutput {
                    file_type: pb::EncodedFileType::Mcap as i32,
                    ..Default::default()
                })),
                ..Default::default()
            }],
            ..Default::default()
        }),
        ..Default::default()
    });
    let error = match app.manager.join(join("dual-arms", Some(dual))).await {
        Ok(_) => panic!("the join must carry the allocator refusal"),
        Err(error) => error,
    };
    assert_eq!(
        error.to_string(),
        "room and room_egress are mutually exclusive"
    );
    assert!(
        !app.manager.room_exists(&rtc_core::ids::RoomKey::new(
            rtc_core::ids::ProjectId::local(),
            "dual-arms"
        )),
        "Go refuses before `StoreRoom`, so no generation is admitted"
    );
    let valid = claim(pb::RoomEgress {
        room: Some(pb::RoomCompositeEgressRequest::default()),
        ..Default::default()
    });
    let accepted = match app.manager.join(join("v1-only", Some(valid))).await {
        Ok(_) => panic!("a valid shape still needs a worker bus"),
        Err(error) => error,
    };
    assert_eq!(
        accepted.to_string(),
        "egress not connected (redis required)",
        "the gate passes the shape on to `roommanager.go:766-778`"
    );
    assert!(
        app.manager.room_exists(&rtc_core::ids::RoomKey::new(
            rtc_core::ids::ProjectId::local(),
            "v1-only"
        )),
        "Go creates the room first and only then fails the launch"
    );
    app.manager.close_all().await;
    net.shutdown();
}
