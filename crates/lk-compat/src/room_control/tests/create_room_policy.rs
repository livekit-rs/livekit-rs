//! Old public RoomService/CreateRoom entry, real Redis RPC and real room owner.
//! Controlled unavailable responses are fixture fault injection, not simulated success.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(super) fn loaded(attempts: i64, timeout: &str, node: &str) -> rtc_core::config::ServerConfig {
    struct Probe;
    impl lk_config::netdetect::NetProbe for Probe {
        fn local_addresses(&self) -> Vec<std::net::IpAddr> {
            vec![std::net::Ipv4Addr::LOCALHOST.into()]
        }
        fn external_ip(&self, _: &[String], _: bool) -> Result<std::net::IpAddr, String> {
            panic!("no discovery")
        }
        fn sleep(&self, _: Duration) {
            panic!("no discovery retry")
        }
    }
    let args: Vec<std::ffi::OsString> = vec![
        "livecloud".into(),
        "--dev".into(),
        "--node-ip=127.0.0.1".into(),
        format!("--room.create_room_attempts={attempts}").into(),
        format!("--room.create_room_timeout={timeout}").into(),
    ];
    let info = lk_config::ProgramInfo {
        binary_name: "livecloud".into(),
        product_version: "test".into(),
        compat_version: "1.13.10",
    };
    let lk_config::EntryAction::RunServer(mut loaded) =
        lk_config::parse_with_probe(args, &lk_config::Env::default(), &info, &Probe).unwrap()
    else {
        panic!("server config")
    };
    loaded.server.node_id = node.into();
    loaded.server
}

async fn request_profile(attempts: i64, failures: usize) {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (_, net) = state(&node).await;
    let mut app = crate::state::CompatServices::new(Arc::new(loaded(attempts, "2s", &node)))
        .assemble(net.clone(), Arc::new(NullSink));
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    control
        .node_server
        .lock()
        .await
        .take()
        .unwrap()
        .close()
        .await;
    let count = Arc::new(AtomicUsize::new(0));
    let weak = Arc::downgrade(&control);
    let observed = count.clone();
    let server = RpcServer::register::<pb::CreateRoomRequest, pb::Room, _, _>(
        control.bus.clone(),
        create_spec(&node),
        control.limits,
        move |_, request| {
            let weak = weak.clone();
            let observed = observed.clone();
            async move {
                let n = observed.fetch_add(1, Ordering::SeqCst);
                if n < failures {
                    return Err(RpcError::new(
                        "unavailable",
                        "owned test recoverable failure",
                    ));
                }
                weak.upgrade().unwrap().create_owner(request).await
            }
        },
        None,
    )
    .await
    .unwrap();
    *control.node_server.lock().await = Some(server);
    let room = rtc_core::ids::new_sid("create-policy-");
    let key = app.room_key(&room);
    let mut auth = VerifiedToken::default();
    auth.grants.video.room_create = true;
    let request = pb::CreateRoomRequest {
        name: room.clone(),
        node_id: node.clone(),
        ..Default::default()
    };
    let result = crate::twirp::room_service::call(
        &app,
        Some(&auth),
        "CreateRoom",
        Codec::Protobuf,
        &request.encode_to_vec(),
    )
    .await;
    if attempts == 1 {
        let error = result.expect_err("first recoverable error must stop at one attempt");
        assert_eq!(error.code.as_str(), "unavailable");
        assert_eq!(count.load(Ordering::SeqCst), 1);
        assert!(!app.manager.room_exists(&key));
    } else {
        let created: pb::Room = response(result.unwrap()).await;
        assert_eq!(count.load(Ordering::SeqCst), failures + 1);
        assert!(app.manager.room_exists(&key));
        // A repeated actual owner create keeps the same SID; after deletion a
        // new successful call must own a distinct generation, not stale cleanup.
        let again = control.create_room(request.clone()).await.unwrap();
        assert_eq!(again.sid, created.sid);
        control
            .delete_room(pb::DeleteRoomRequest { room: room.clone() })
            .await
            .unwrap();
        let replacement = control.create_room(request).await.unwrap();
        assert_ne!(replacement.sid, created.sid);
    }
    assert_eq!(control.client.pending_count(), 0);
    // Match executable shutdown: close actual owners before detaching routing.
    app.manager.close_all().await;
    control.shutdown().await.unwrap();
    assert!(control.generations.lock().await.is_empty());
    app.shutdown_workers().await;
    net.shutdown_and_wait().await;
}
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; real public API/Redis/owner, old-API RED"]
async fn public_create_room_attempt_one_is_not_generic_global_three() {
    request_profile(1, 1).await;
}
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; real public API/Redis/owner, old-API RED"]
async fn public_create_room_zero_and_negative_attempts_reach_real_fifth_owner_call() {
    request_profile(0, 4).await;
    request_profile(-1, 4).await;
}

fn auto_recording(files: &str, tracks: &str) -> pb::RoomEgress {
    pb::RoomEgress {
        participant: Some(pb::AutoParticipantEgress {
            file_outputs: vec![pb::EncodedFileOutput {
                filepath: files.into(),
                ..Default::default()
            }],
            ..Default::default()
        }),
        tracks: Some(pb::AutoTrackEgress {
            filepath: tracks.into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Go's `getOrCreateRoom` returns the held generation at `roommanager.go:654-656`,
/// which precedes the allocator call at `:661`. Everything the allocator does sits
/// behind that early return: the preset lookup that rejects an unknown name
/// (`roomallocator.go:207-214`), the durable merge of metadata/timeouts and the
/// per-field `ParticipantEgress`/`TrackEgress` copy, and the `StoreRoom` write
/// (`:95-131`). So a create for a running room answers from the live room and moves
/// no recording state, whether or not the request is well-formed.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; real live owner, preset authority and durable record"]
async fn public_create_room_on_a_live_room_never_reaches_the_allocator() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (_, net) = state(&node).await;
    let mut app = crate::state::CompatServices::new(Arc::new(loaded(1, "10s", &node)))
        .assemble(net.clone(), Arc::new(NullSink));
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    let room = rtc_core::ids::new_sid("live-alloc-");
    let key = app.room_key(&room);
    let create = |metadata: &str, egress: Option<pb::RoomEgress>, preset: &str| {
        let metadata = metadata.to_owned();
        let preset = preset.to_owned();
        let room = room.clone();
        let node = node.clone();
        pb::CreateRoomRequest {
            name: room,
            node_id: node,
            metadata,
            room_preset: preset,
            egress,
            ..Default::default()
        }
    };
    let started = auto_recording("first.mp4", "first-track");
    let first = control
        .create_room(create("first", Some(started), ""))
        .await
        .unwrap();
    assert!(app.manager.room_exists(&key));
    let stored = control.allocator.catalog.load(&room).await.unwrap();
    assert_eq!(stored.room.message.metadata, "first");
    assert_eq!(
        stored
            .internal
            .as_ref()
            .unwrap()
            .message
            .participant_egress
            .as_ref()
            .unwrap()
            .file_outputs[0]
            .filepath,
        "first.mp4"
    );
    assert_eq!(
        stored
            .internal
            .as_ref()
            .unwrap()
            .message
            .track_egress
            .as_ref()
            .unwrap()
            .filepath,
        "first-track"
    );

    let preset = control
        .create_room(create("preset", None, "preset-absent-from-this-config"))
        .await
        .expect("a live room is returned before any preset validation");
    assert_eq!(preset.sid, first.sid);

    // The same request shape without the preset is the second half of the same
    // divergence: it still answers from the live room and stores nothing.
    let replaced = auto_recording("second.mp4", "second-track");
    let again = control
        .create_room(create("second", Some(replaced), ""))
        .await
        .unwrap();
    assert_eq!(again.sid, first.sid);
    assert_eq!(again.metadata, "first", "the reply is the live room");
    let stored = control.allocator.catalog.load(&room).await.unwrap();
    assert_eq!(
        stored.room.message.metadata, "first",
        "a create for a live room rewrites no durable state"
    );
    assert_eq!(
        stored
            .internal
            .as_ref()
            .unwrap()
            .message
            .participant_egress
            .as_ref()
            .unwrap()
            .file_outputs[0]
            .filepath,
        "first.mp4",
        "the running room keeps the recording policy it started with"
    );
    assert_eq!(
        stored
            .internal
            .as_ref()
            .unwrap()
            .message
            .track_egress
            .as_ref()
            .unwrap()
            .filepath,
        "first-track",
        "the running room keeps the recording policy it started with"
    );
    assert_eq!(control.client.pending_count(), 0);
    control
        .delete_room(pb::DeleteRoomRequest { room })
        .await
        .unwrap();
    control.shutdown().await.unwrap();
    assert!(control.generations.lock().await.is_empty());
    app.manager.close_all().await;
    app.shutdown_workers().await;
    net.shutdown_and_wait().await;
}

/// Go's allocator runs `egress.ValidateRoomEgress` between the named configuration and
/// `StoreRoom` (`roomallocator.go:95-99`), so an impossible v1/v2 shape is refused before any
/// durable room exists, and the rejection text is the caller's only diagnostic.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; real allocator and durable record"]
async fn public_create_room_refuses_the_egress_shapes_upstream_refuses() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (_, net) = state(&node).await;
    let mut app = crate::state::CompatServices::new(Arc::new(loaded(1, "10s", &node)))
        .assemble(net.clone(), Arc::new(NullSink));
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    let mcap = || pb::Output {
        config: Some(pb::output::Config::File(pb::FileOutput {
            file_type: pb::EncodedFileType::Mcap as i32,
            ..Default::default()
        })),
        ..Default::default()
    };
    let rows = [
        (
            "shape-participant",
            pb::RoomEgress {
                participant: Some(pb::AutoParticipantEgress::default()),
                participant_egress: Some(pb::ParticipantEgressConfig {
                    outputs: vec![mcap()],
                    ..Default::default()
                }),
                ..Default::default()
            },
            "participant and participant_egress are mutually exclusive",
        ),
        (
            "shape-track-no-output",
            pb::RoomEgress {
                track_egress: Some(pb::TrackEgressConfig::default()),
                ..Default::default()
            },
            "track_egress requires an output",
        ),
        (
            "shape-capture-data",
            pb::RoomEgress {
                participant_egress: Some(pb::ParticipantEgressConfig {
                    capture_data: true,
                    outputs: vec![pb::Output::default()],
                    ..Default::default()
                }),
                ..Default::default()
            },
            "participant_egress capture_data requires a single MCAP file output",
        ),
    ];
    for (prefix, egress, want) in rows {
        let room = format!("{prefix}-{}", rtc_core::ids::new_sid("shape-"));
        let error = control
            .create_room(pb::CreateRoomRequest {
                name: room.clone(),
                node_id: node.clone(),
                egress: Some(egress),
                ..Default::default()
            })
            .await
            .expect_err("the allocator rejects the shape");
        assert_eq!(error.code, "invalid_argument", "{prefix}");
        assert_eq!(error.message, want, "{prefix}");
        assert!(
            !app.manager.room_exists(&app.room_key(&room)),
            "{prefix}: rejected before the owner exists"
        );
        assert!(
            matches!(
                control.allocator.catalog.load(&room).await,
                Err(crate::room_control::catalog::CatalogError::NotFound)
            ),
            "{prefix}: nothing durable is written"
        );
    }
    // The gate is a shape check only: a well-formed v1 create still lands.
    let ok = rtc_core::ids::new_sid("shape-ok-");
    let room = control
        .create_room(pb::CreateRoomRequest {
            name: ok.clone(),
            node_id: node.clone(),
            egress: Some(auto_recording("ok.mp4", "ok-track")),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(room.name, ok);
    control
        .delete_room(pb::DeleteRoomRequest { room: ok })
        .await
        .unwrap();
    control.shutdown().await.unwrap();
    app.manager.close_all().await;
    app.shutdown_workers().await;
    net.shutdown_and_wait().await;
}

/// `roomallocator.go:115-127` carries both shapes into `RoomInternal` and clears the sibling of the
/// leg a new config replaces, because the publish-time builders prefer v2
/// (`pkg/rtc/room.go:1177-1195`): a stale sibling is the wrong recording later, not an untidy
/// record. Inventory numbers are RoomInternal track_egress 1, participant_egress 2,
/// participant_egress_config 9, track_egress_config 10.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; real allocator carry into room_internal"]
async fn public_create_room_carries_both_egress_shapes_and_clears_their_siblings() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (_, net) = state(&node).await;
    let mut app = crate::state::CompatServices::new(Arc::new(loaded(1, "10s", &node)))
        .assemble(net.clone(), Arc::new(NullSink));
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    let mcap = || pb::Output {
        config: Some(pb::output::Config::File(pb::FileOutput {
            file_type: pb::EncodedFileType::Mcap as i32,
            ..Default::default()
        })),
        ..Default::default()
    };
    let pe = |path: &str| pb::ParticipantEgressConfig {
        outputs: vec![pb::Output {
            config: Some(pb::output::Config::File(pb::FileOutput {
                filepath: path.into(),
                file_type: pb::EncodedFileType::Mcap as i32,
                ..Default::default()
            })),
            ..Default::default()
        }],
        ..Default::default()
    };
    let te = || pb::TrackEgressConfig {
        outputs: vec![mcap()],
        ..Default::default()
    };
    let rows = [
        (
            "v1-participant",
            None,
            pb::RoomEgress {
                participant: Some(leg("request-participant.mp4")),
                ..Default::default()
            },
            pb::RoomInternal {
                participant_egress: Some(leg("request-participant.mp4")),
                ..Default::default()
            },
        ),
        (
            "v2-participant",
            None,
            pb::RoomEgress {
                participant_egress: Some(pe("request-participant.mcap")),
                ..Default::default()
            },
            pb::RoomInternal {
                participant_egress_config: Some(pe("request-participant.mcap")),
                ..Default::default()
            },
        ),
        (
            "v1-participant-v2-track",
            None,
            pb::RoomEgress {
                participant: Some(leg("mixed-participant.mp4")),
                track_egress: Some(te()),
                ..Default::default()
            },
            pb::RoomInternal {
                participant_egress: Some(leg("mixed-participant.mp4")),
                track_egress_config: Some(te()),
                ..Default::default()
            },
        ),
        (
            "v2-both",
            None,
            pb::RoomEgress {
                participant_egress: Some(pe("both-participant.mcap")),
                track_egress: Some(te()),
                ..Default::default()
            },
            pb::RoomInternal {
                participant_egress_config: Some(pe("both-participant.mcap")),
                track_egress_config: Some(te()),
                ..Default::default()
            },
        ),
        // A v1 config retires the stored v2 sibling of the same leg and keeps the other leg.
        (
            "seed-v2-create-v1",
            Some(pb::RoomInternal {
                participant_egress_config: Some(pe("stale-participant.mcap")),
                track_egress_config: Some(te()),
                ..Default::default()
            }),
            pb::RoomEgress {
                participant: Some(leg("new-participant.mp4")),
                ..Default::default()
            },
            pb::RoomInternal {
                participant_egress: Some(leg("new-participant.mp4")),
                track_egress_config: Some(te()),
                ..Default::default()
            },
        ),
        // The other way round: v2 retires the stored v1 pair it replaces.
        (
            "seed-v1-create-v2",
            Some(pb::RoomInternal {
                participant_egress: Some(leg("stale-participant.mp4")),
                track_egress: Some(pb::AutoTrackEgress {
                    filepath: "stale-track".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            pb::RoomEgress {
                participant_egress: Some(pe("new-participant.mcap")),
                track_egress: Some(te()),
                ..Default::default()
            },
            pb::RoomInternal {
                participant_egress_config: Some(pe("new-participant.mcap")),
                track_egress_config: Some(te()),
                ..Default::default()
            },
        ),
        // `roomallocator.go:115`: a request that names neither shape of a leg leaves the pair alone.
        (
            "seed-v1-request-names-nothing",
            Some(pb::RoomInternal {
                participant_egress: Some(leg("kept-participant.mp4")),
                ..Default::default()
            }),
            pb::RoomEgress::default(),
            pb::RoomInternal {
                participant_egress: Some(leg("kept-participant.mp4")),
                ..Default::default()
            },
        ),
    ];
    for (prefix, seed, egress, want) in rows {
        let name = rtc_core::ids::new_sid(&format!("carry-{prefix}-"));
        if let Some(seed) = seed {
            control
                .allocator
                .catalog
                .store(&catalog::SharedRoom {
                    room: WireValue::from_message(pb::Room {
                        sid: rtc_core::ids::new_sid("RM_"),
                        name: name.clone(),
                        creation_time: unix_now(),
                        creation_time_ms: unix_now() * 1000,
                        ..Default::default()
                    }),
                    internal: Some(WireValue::from_message(seed)),
                    version: None,
                })
                .await
                .unwrap();
        }
        control
            .create_room(pb::CreateRoomRequest {
                name: name.clone(),
                node_id: node.clone(),
                egress: Some(egress),
                ..Default::default()
            })
            .await
            .unwrap();
        let stored = control.allocator.catalog.load(&name).await.unwrap();
        let bytes = stored.internal.as_ref().unwrap().encode();
        let carried = pb::RoomInternal::decode(bytes.as_slice()).unwrap();
        assert_eq!(
            carried.participant_egress, want.participant_egress,
            "{prefix}: participant_egress"
        );
        assert_eq!(
            carried.participant_egress_config, want.participant_egress_config,
            "{prefix}: participant_egress_config"
        );
        assert_eq!(
            carried.track_egress, want.track_egress,
            "{prefix}: track_egress"
        );
        assert_eq!(
            carried.track_egress_config, want.track_egress_config,
            "{prefix}: track_egress_config"
        );
        // The bytes themselves, not just this schema's view of them: a cleared sibling must be
        // absent, and a carried one must be present exactly once.
        let mut got: Vec<u32> = crate::test_support::wire_field_numbers(&bytes)
            .into_iter()
            .filter(|f| matches!(f, 1 | 2 | 9 | 10))
            .collect();
        let mut want_fields = vec![];
        for (field, present) in [
            (1, want.track_egress.is_some()),
            (2, want.participant_egress.is_some()),
            (9, want.participant_egress_config.is_some()),
            (10, want.track_egress_config.is_some()),
        ] {
            if present {
                want_fields.push(field);
            }
        }
        got.sort_unstable();
        want_fields.sort_unstable();
        assert_eq!(got, want_fields, "{prefix}: durable field inventory");
        control
            .delete_room(pb::DeleteRoomRequest { room: name })
            .await
            .unwrap();
    }
    control.shutdown().await.unwrap();
    app.manager.close_all().await;
    app.shutdown_workers().await;
    net.shutdown_and_wait().await;
}

/// `roommanager.go:766-778` starts a room-level recording through
/// `protocol@74479d5d egress/auto.go:29-38`, which puts a v2 `room_egress` in the wrapper's
/// `egress` arm (`rpc/egress.proto:58-70`: egress 16, the deprecated room_composite 5) with only
/// the room name rewritten and `roommanager.go:773`'s room id attached. Measured against the sealed
/// Go node: a v2 create publishes on `EgressInternal|StartEgress|REQ`; before this fix Rust
/// published nothing at all and answered in 15 ms where Go took 10 s.
#[tokio::test]
#[ignore = "requires exclusive owned CLUSTER_CONTROL_REDIS_URL; real owner plus a capturing Egress worker"]
async fn public_create_room_launches_the_v2_room_egress_in_the_egress_arm() {
    use crate::{
        service_bus::rpc::{MethodSpec, RpcServer, ServerLimits},
        worker_services::{WorkerConfig, WorkerServices},
        workers::{
            ingress::IngressConfig,
            io_service::{IoEvent, IoEvents},
            retry::RpcPolicy,
        },
    };
    use lk_protocol::rpc as internal;
    use std::sync::Mutex as StdMutex;
    struct SilentEvents;
    impl IoEvents for SilentEvents {
        fn notify(&self, _: IoEvent) {}
    }
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("dedicated owned broker");
    assert!(
        url.starts_with("redis://127.0.0.1:") && !url.contains('@'),
        "local credential-free isolated broker only"
    );
    let node = rtc_core::ids::new_sid("ND_");
    let (_, net) = state(&node).await;
    let mut app = crate::state::CompatServices::new(Arc::new(loaded(1, "10s", &node)))
        .assemble(net.clone(), Arc::new(NullSink));
    app.worker_services = Some(
        WorkerServices::connect(
            WorkerConfig {
                redis: redis::IntoConnectionInfo::into_connection_info(url.clone())
                    .unwrap()
                    .into(),
                rpc: RpcPolicy::from_raw(1, 3_000_000_000, 0, 1000),
                compression: crate::service_bus::wire::CompressionPolicy::default(),
                max_decompressed_size: 1 << 20,
                ingress: IngressConfig::default(),
                ingress_legacy_psrpc: false,
            },
            app.manager.clone(),
            None,
            Arc::new(SilentEvents),
        )
        .await
        .unwrap(),
    );
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    let launches: Arc<StdMutex<Vec<internal::StartEgressRequest>>> = Default::default();
    let worker = RpcServer::register::<internal::StartEgressRequest, pb::EgressInfo, _, _>(
        actual_bus(&url).await,
        MethodSpec {
            service: "EgressInternal".into(),
            method: "StartEgress".into(),
            topics: vec![String::new()],
            require_claim: true,
            queue: false,
        },
        ServerLimits {
            concurrent: 4,
            max_request_duration: Duration::MAX,
            allow_skip_claim: false,
        },
        {
            let observed = launches.clone();
            move |_, request| {
                let observed = observed.clone();
                async move {
                    let room_name = match request.request.as_ref() {
                        Some(internal::start_egress_request::Request::Egress(egress)) => {
                            egress.room_name.clone()
                        }
                        Some(internal::start_egress_request::Request::RoomComposite(composite)) => {
                            composite.room_name.clone()
                        }
                        _ => String::new(),
                    };
                    let egress_id = request.egress_id.clone();
                    observed.lock().unwrap().push(request);
                    Ok(pb::EgressInfo {
                        egress_id,
                        room_name,
                        status: pb::EgressStatus::EgressStarting as i32,
                        ..Default::default()
                    })
                }
            }
        },
        Some(Arc::new(|_| 1.0)),
    )
    .await
    .unwrap();
    let mcap = || pb::Output {
        config: Some(pb::output::Config::File(pb::FileOutput {
            file_type: pb::EncodedFileType::Mcap as i32,
            ..Default::default()
        })),
        ..Default::default()
    };

    // v2: the whole request is the config, so only the room name is rewritten.
    let v2_room = rtc_core::ids::new_sid("launch-v2-");
    let v2_config = pb::StartEgressRequest {
        room_name: "caller-supplied-room".into(),
        source: Some(pb::start_egress_request::Source::Media(pb::MediaSource {
            video: Some(pb::media_source::Video::VideoTrackId("camera".into())),
            ..Default::default()
        })),
        outputs: vec![mcap()],
        ..Default::default()
    };
    let room = control
        .create_room(pb::CreateRoomRequest {
            name: v2_room.clone(),
            node_id: node.clone(),
            egress: Some(pb::RoomEgress {
                room_egress: Some(v2_config.clone()),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    let v2_launch = launches
        .lock()
        .unwrap()
        .iter()
        .find(|r| r.room_id == room.sid)
        .expect("the create publishes its own v2 room_egress")
        .clone();
    let internal::start_egress_request::Request::Egress(egress) =
        v2_launch.request.clone().expect("oneof arm set")
    else {
        panic!("a v2 config must use the egress arm, not the deprecated v1 ones");
    };
    assert_eq!(
        egress.room_name, v2_room,
        "upstream overwrites the caller's room name"
    );
    assert_eq!(
        egress.source, v2_config.source,
        "the source survives the clone"
    );
    assert_eq!(
        egress.outputs, v2_config.outputs,
        "the outputs survive the clone"
    );
    assert!(
        v2_launch.egress_id.starts_with("EG_"),
        "a generated egress id"
    );
    assert_eq!(
        v2_launch.room_id, room.sid,
        "roommanager.go:773 assigns the allocated sid"
    );

    // v1 control: the same entry point keeps publishing the stored composite in its own arm.
    let v1_room = rtc_core::ids::new_sid("launch-v1-");
    let room = control
        .create_room(pb::CreateRoomRequest {
            name: v1_room.clone(),
            node_id: node.clone(),
            egress: Some(pb::RoomEgress {
                room: Some(pb::RoomCompositeEgressRequest {
                    file_outputs: vec![pb::EncodedFileOutput {
                        filepath: "room.mp4".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    let v1_launch = launches
        .lock()
        .unwrap()
        .iter()
        .find(|r| r.room_id == room.sid)
        .expect("the create publishes its own v1 composite")
        .clone();
    assert!(
        matches!(
            v1_launch.request,
            Some(internal::start_egress_request::Request::RoomComposite(_))
        ),
        "a v1 request keeps the arm Go uses for it"
    );

    // A cancelled creator releases only its own name, including for a waiter
    // already registered before cancellation.
    let creating = control.creations.enter("cancelled").await;
    let mut waiting = Box::pin(control.creations.enter("cancelled"));
    assert!(futures_util::poll!(&mut waiting).is_pending());
    let independent = control.creations.enter("independent").await;
    drop(creating);
    drop(tokio::time::timeout(Duration::from_secs(1), waiting).await.unwrap());
    drop(independent);
    assert!(control.creations.0.lock().unwrap().is_empty());

    // Both owner calls start before Redis has answered the first allocation.
    // Only the winner may allocate. The follower must adopt its live SID,
    // without validating another preset or issuing another recording RPC.
    let concurrent = rtc_core::ids::new_sid("concurrent-egress-");
    let first = control.create_owner(pb::CreateRoomRequest {
        name: concurrent.clone(),
        egress: Some(pb::RoomEgress {
            room_egress: Some(v2_config.clone()),
            ..Default::default()
        }),
        ..Default::default()
    });
    let follower = control.create_owner(pb::CreateRoomRequest {
        name: concurrent.clone(),
        room_preset: "must-not-be-evaluated".into(),
        ..Default::default()
    });
    let (created, adopted) = tokio::join!(biased; first, follower);
    let sid = created.unwrap().sid;
    assert_eq!(adopted.unwrap().sid, sid);
    assert_eq!(
        launches
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.room_id == sid)
            .count(),
        1
    );

    for name in [v2_room, v1_room, concurrent] {
        control
            .delete_room(pb::DeleteRoomRequest { room: name })
            .await
            .unwrap();
    }
    worker.shutdown().await;
    control.shutdown().await.unwrap();
    app.manager.close_all().await;
    app.shutdown_workers().await;
    net.shutdown_and_wait().await;
}

#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; actual request expiry, no synthetic timeout error"]
async fn public_create_room_timeout_applies_to_each_real_rpc_attempt_and_releases_handlers() {
    struct Active(Arc<AtomicUsize>);
    impl Drop for Active {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (_, net) = state(&node).await;
    let mut app = crate::state::CompatServices::new(Arc::new(loaded(2, "37ms", &node)))
        .assemble(net.clone(), Arc::new(NullSink));
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    control
        .node_server
        .lock()
        .await
        .take()
        .unwrap()
        .close()
        .await;
    let count = Arc::new(AtomicUsize::new(0));
    let active = Arc::new(AtomicUsize::new(0));
    let n = count.clone();
    let a = active.clone();
    let server = RpcServer::register::<pb::CreateRoomRequest, pb::Room, _, _>(
        control.bus.clone(),
        create_spec(&node),
        control.limits,
        move |_, _| {
            n.fetch_add(1, Ordering::SeqCst);
            a.fetch_add(1, Ordering::SeqCst);
            let lease = Active(a.clone());
            async move {
                let _lease = lease;
                std::future::pending::<Result<pb::Room, RpcError>>().await
            }
        },
        None,
    )
    .await
    .unwrap();
    *control.node_server.lock().await = Some(server);
    let room = rtc_core::ids::new_sid("expiry-room-");
    let error = control
        .create_room(pb::CreateRoomRequest {
            name: room.clone(),
            node_id: node,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(error.code, "deadline_exceeded");
    assert_eq!(count.load(Ordering::SeqCst), 2);
    assert_eq!(control.client.pending_count(), 0);
    assert!(!app.manager.room_exists(&app.room_key(&room)));
    control.shutdown().await.unwrap();
    assert_eq!(active.load(Ordering::SeqCst), 0);
    app.manager.close_all().await;
    app.shutdown_workers().await;
    net.shutdown_and_wait().await;
}

fn leg(files: &str) -> pb::AutoParticipantEgress {
    pb::AutoParticipantEgress {
        file_outputs: vec![pb::EncodedFileOutput {
            filepath: files.into(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// A record written elsewhere can carry timeouts this node's config does not.
/// The allocator merge (`roomallocator.go:95-127`) only replaces a stored value
/// when the request sets one, so the merged record still says 0, and upstream
/// then repairs the *room object*: `rtc.NewRoom` substitutes the server config
/// for a zero `EmptyTimeout`/`DepartureTimeout` (`pkg/rtc/room.go:295-300`),
/// which the CreateRoom reply returns (`roommanager.go:283`) and the idle-close
/// worker measures against (`room.go:789-807`). `MaxParticipants` has no such
/// fallback upstream, so a stored 0 stays unlimited.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; real persisted-not-live record and owner rehydrate"]
async fn public_create_room_rehydration_falls_back_to_the_configured_timeouts() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (_, net) = state(&node).await;
    let mut cfg = loaded(1, "10s", &node);
    cfg.room.empty_timeout = Duration::from_secs(300);
    cfg.room.departure_timeout = Duration::from_secs(20);
    cfg.room.max_participants = 9;
    let mut app =
        crate::state::CompatServices::new(Arc::new(cfg)).assemble(net.clone(), Arc::new(NullSink));
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    let name = rtc_core::ids::new_sid("persisted-");
    let key = app.room_key(&name);
    let sid = rtc_core::ids::new_sid("RM_");
    let now = rtc_core::util::unix_ms();
    control
        .allocator
        .catalog
        .store(&catalog::SharedRoom {
            room: WireValue::from_message(pb::Room {
                sid: sid.clone(),
                name: name.clone(),
                creation_time: now / 1000,
                creation_time_ms: now,
                turn_password: "persisted-secret".into(),
                enabled_codecs: vec![pb::Codec {
                    mime: "audio/opus".into(),
                    ..Default::default()
                }],
                metadata: "persisted".into(),
                ..Default::default()
            }),
            internal: Some(WireValue::from_message(pb::RoomInternal {
                participant_egress: Some(leg("persisted-participant.mp4")),
                track_egress: Some(pb::AutoTrackEgress {
                    filepath: "persisted-track".into(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
            version: None,
        })
        .await
        .unwrap();
    assert!(!app.manager.room_exists(&key));

    // The merge is the allocator's and it invents nothing: `roomallocator.go:95-131`
    // replaces a stored value only when the request sets one, so the record written
    // for this very create still carries the stored zeros.
    control
        .allocator
        .create_for_owner(
            pb::CreateRoomRequest {
                name: name.clone(),
                ..Default::default()
            },
            &node,
        )
        .await
        .unwrap();
    let merged = control.allocator.catalog.load(&name).await.unwrap();
    assert_eq!(merged.room.message.empty_timeout, 0);
    assert_eq!(merged.room.message.departure_timeout, 0);
    assert_eq!(merged.room.message.sid, sid);

    let room: pb::Room = control
        .create_room(pb::CreateRoomRequest {
            name: name.clone(),
            node_id: node.clone(),
            egress: Some(pb::RoomEgress {
                participant: Some(leg("request-participant.mp4")),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    // The generation, TURN secret and codec list come from the record.
    assert_eq!(room.sid, sid);
    assert_eq!(room.turn_password, "persisted-secret");
    assert_eq!(room.enabled_codecs.len(), 1);
    assert_eq!(room.metadata, "persisted");
    assert_eq!(
        room.empty_timeout, 300,
        "a zero stored timeout takes this node's configured empty timeout"
    );
    assert_eq!(
        room.departure_timeout, 20,
        "a zero stored timeout takes this node's configured departure timeout"
    );
    assert_eq!(
        room.max_participants, 0,
        "upstream falls back for timeouts only, never for max_participants"
    );

    // The recording legs follow the merge rules in the durable record. The room
    // hash is not re-checked for timeouts here: the owner republishes its own
    // projection, and upstream defers that write to the first room change
    // (`roommanager.go:714-718` behind `protoproxy.go:55`'s silent first update).
    let stored = control.allocator.catalog.load(&name).await.unwrap();
    assert_eq!(stored.room.message.sid, sid);
    assert_eq!(stored.room.message.metadata, "persisted");
    assert_eq!(
        stored
            .internal
            .as_ref()
            .unwrap()
            .message
            .participant_egress
            .as_ref()
            .unwrap()
            .file_outputs[0]
            .filepath,
        "request-participant.mp4",
        "the request replaces the leg it sends"
    );
    assert_eq!(
        stored
            .internal
            .as_ref()
            .unwrap()
            .message
            .track_egress
            .as_ref()
            .unwrap()
            .filepath,
        "persisted-track",
        "an omitted leg keeps the stored policy"
    );

    // Consequence: the idle worker compares against the room object's timeout,
    // so a rehydrated empty room keeps its grace instead of retiring at once.
    tokio::time::sleep(Duration::from_millis(1300)).await;
    assert!(
        app.manager.room_exists(&key),
        "the rehydrated room must keep the configured empty grace"
    );
    assert_eq!(control.client.pending_count(), 0);
    control
        .delete_room(pb::DeleteRoomRequest { room: name })
        .await
        .unwrap();
    control.shutdown().await.unwrap();
    assert!(control.generations.lock().await.is_empty());
    app.manager.close_all().await;
    app.shutdown_workers().await;
    net.shutdown_and_wait().await;
}

/// `Room.creation_time_ms` is field 15 of the message, added long after field 5, so a room
/// hash persisted by an older release carries seconds only. Both baseline guards on the
/// creation pair test the *seconds* field — `rtc.NewRoom` (`room.go:301-305`) and
/// `RedisStore.StoreRoom` (`redisstore.go:127-132`) — so a seconds-only record stays
/// seconds-only on the room object, and every surface that echoes that object says the same:
/// the CreateRoom reply (`roommanager.go:283`), `JoinResponse.room` (`room.go:1050-1051`),
/// the room_started webhook (`roommanager.go:734`) and the reconciled room hash
/// (`roommanager.go:714-718`). The idle-close worker reads the seconds field directly
/// (`room.go:798`), so the restored room keeps its grace either way. Rust collapsed the pair
/// into one millisecond field and filled it from seconds, which answers those replies with a
/// timestamp the stored record never carried and writes it back on the next projection.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; seconds-only persisted record, real owner rehydrate"]
async fn public_create_room_does_not_invent_a_millisecond_creation_time() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (_, net) = state(&node).await;
    let mut cfg = loaded(1, "10s", &node);
    cfg.room.empty_timeout = Duration::from_secs(300);
    let mut app =
        crate::state::CompatServices::new(Arc::new(cfg)).assemble(net.clone(), Arc::new(NullSink));
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    let legacy =
        |name: &str, sid: &str, creation_time: i64, creation_time_ms: i64| catalog::SharedRoom {
            room: WireValue::from_message(pb::Room {
                sid: sid.into(),
                name: name.into(),
                creation_time,
                creation_time_ms,
                turn_password: "legacy-secret".into(),
                ..Default::default()
            }),
            internal: None,
            version: None,
        };
    let ago = rtc_core::util::unix_ms() / 1000 - 60;
    let name = rtc_core::ids::new_sid("seconds-only-");
    let sid = rtc_core::ids::new_sid("RM_");
    control
        .allocator
        .catalog
        .store(&legacy(&name, &sid, ago, 0))
        .await
        .unwrap();

    let room: pb::Room = control
        .create_room(pb::CreateRoomRequest {
            name: name.clone(),
            node_id: node.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        room.sid, sid,
        "the persisted generation is the restored room"
    );
    assert_eq!(room.creation_time, ago);
    assert_eq!(
        room.creation_time_ms, 0,
        "a create reply cannot report a millisecond field the record never carried"
    );

    // The same object is what the signal join reply and the webhooks project, so the
    // live owner's snapshot has to agree with the reply.
    let live = app.manager.list_rooms(&app.room_key(&name).project, &[]);
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].creation_time_ms, 0);

    // The owner projection write is Go's `OnRoomUpdated -> StoreRoom`; it carries the
    // room object, so the durable hash must stay seconds-only instead of gaining a value.
    control
        .allocator
        .catalog
        .reconcile_generation(
            &rtc_core::events::RoomProjection {
                room: live[0].clone(),
                participants: vec![],
                terminal: false,
            },
            &node,
            // A change-driven store, not the generation's first snapshot: this is the row that
            // follows `OnRoomUpdated`, so the object does reach the record here.
            false,
            || true,
            |_| Some(vec![]),
        )
        .await
        .unwrap();
    let stored = control.allocator.catalog.load(&name).await.unwrap();
    assert_eq!(stored.room.message.creation_time, ago);
    assert_eq!(
        stored.room.message.creation_time_ms, 0,
        "the restore leaves the persisted record's unset field alone"
    );

    // A record that carries both fields is echoed untouched, and the room keeps the idle
    // grace measured from its stored seconds (`room.go:798`).
    let dated = rtc_core::ids::new_sid("both-fields-");
    let dated_sid = rtc_core::ids::new_sid("RM_");
    let dated_ms = ago * 1_000 + 250;
    control
        .allocator
        .catalog
        .store(&legacy(&dated, &dated_sid, ago, dated_ms))
        .await
        .unwrap();
    let room: pb::Room = control
        .create_room(pb::CreateRoomRequest {
            name: dated.clone(),
            node_id: node.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(room.sid, dated_sid);
    assert_eq!(room.creation_time, ago);
    assert_eq!(room.creation_time_ms, dated_ms);
    tokio::time::sleep(Duration::from_millis(1300)).await;
    assert!(
        app.manager.room_exists(&app.room_key(&name)),
        "the seconds-only restore keeps its configured empty grace"
    );
    assert_eq!(control.client.pending_count(), 0);
    for room in [name, dated] {
        control
            .delete_room(pb::DeleteRoomRequest { room })
            .await
            .unwrap();
    }
    control.shutdown().await.unwrap();
    assert!(control.generations.lock().await.is_empty());
    app.manager.close_all().await;
    app.shutdown_workers().await;
    net.shutdown_and_wait().await;
}

/// The allocator's merge stores what the request gave it and invents no config
/// (`roomallocator.go:95-131`), so a create for a record written by another deployment
/// leaves the stored zero timeouts in the hash. Upstream then keeps that repair on the
/// *room object*: `NewProtoProxy` seeds its cache with the first `performUpdate(true, ..)`
/// (`protoproxy.go:55`), which notifies only when the computed message differs
/// (`protoproxy.go:123-134`), so `roommanager.go:714-718`'s `StoreRoom` runs at the first
/// actual room change rather than at room start. `ListRooms` is served from that record
/// (`roomservice.go:110-129`), so the window is publicly readable. Rust's routing authority
/// marks a generation unresolved the moment it starts (`RoomStarted` -> `Ledger::start`),
/// which reconciles the repaired object into the hash before anything changed.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; first durable write after a rehydrate"]
async fn public_create_room_defers_the_repaired_record_to_a_room_change() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (_, net) = state(&node).await;
    let mut cfg = loaded(1, "10s", &node);
    cfg.room.empty_timeout = Duration::from_secs(300);
    cfg.room.departure_timeout = Duration::from_secs(20);
    let mut app =
        crate::state::CompatServices::new(Arc::new(cfg)).assemble(net.clone(), Arc::new(NullSink));
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    let name = rtc_core::ids::new_sid("deferred-");
    let sid = rtc_core::ids::new_sid("RM_");
    let now = rtc_core::util::unix_ms();
    control
        .allocator
        .catalog
        .store(&catalog::SharedRoom {
            room: WireValue::from_message(pb::Room {
                sid: sid.clone(),
                name: name.clone(),
                creation_time: now / 1000,
                creation_time_ms: now,
                turn_password: "persisted-secret".into(),
                metadata: "persisted".into(),
                ..Default::default()
            }),
            internal: Some(WireValue::from_message(pb::RoomInternal {
                participant_egress: Some(leg("persisted-participant.mp4")),
                track_egress: Some(pb::AutoTrackEgress {
                    filepath: "persisted-track".into(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
            version: None,
        })
        .await
        .unwrap();

    let room: pb::Room = control
        .create_room(pb::CreateRoomRequest {
            name: name.clone(),
            node_id: node.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        (room.empty_timeout, room.departure_timeout),
        (300, 20),
        "the reply is the repaired object (`roommanager.go:283`)"
    );

    // Nothing has changed about the room yet, so the record keeps the stored zeros for as
    // long as the owner holds it idle. The recording policy lives in `RoomInternal` and is
    // not what this window moves either way.
    for _ in 0..20 {
        let stored = control.allocator.catalog.load(&name).await.unwrap();
        assert_eq!(
            (
                stored.room.message.empty_timeout,
                stored.room.message.departure_timeout
            ),
            (0, 0),
            "the repaired timeouts reach the record at the first room change, not at startup"
        );
        assert_eq!(stored.room.message.metadata, "persisted");
        assert_eq!(
            stored
                .internal
                .as_ref()
                .unwrap()
                .message
                .participant_egress
                .as_ref()
                .unwrap()
                .file_outputs[0]
                .filepath,
            "persisted-participant.mp4"
        );
        assert_eq!(
            stored
                .internal
                .as_ref()
                .unwrap()
                .message
                .track_egress
                .as_ref()
                .unwrap()
                .filepath,
            "persisted-track"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // The same record is what the public list read returns (`roomservice.go:110-129`).
    let listed = control
        .list_rooms(pb::ListRoomsRequest {
            names: vec![name.clone()],
        })
        .await
        .unwrap();
    assert_eq!(listed.rooms.len(), 1);
    assert_eq!(
        (
            listed.rooms[0].empty_timeout,
            listed.rooms[0].departure_timeout
        ),
        (0, 0),
        "a reader of the record sees the stored zeros while the room is unchanged"
    );

    // An actual room change is what carries the object across, and then the whole object
    // arrives -- `room.SetMetadata` marks the proxy dirty immediately (`room.go:851`), the
    // computed message differs, and `StoreRoom` writes it.
    control
        .update_metadata(pb::UpdateRoomMetadataRequest {
            room: name.clone(),
            metadata: "changed".into(),
        })
        .await
        .unwrap();
    let mut caught_up = None;
    for _ in 0..100 {
        let stored = control.allocator.catalog.load(&name).await.unwrap();
        if stored.room.message.metadata == "changed" && stored.room.message.empty_timeout != 0 {
            caught_up = Some(stored.room.message);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let caught_up = caught_up.expect("the first room change stores the owner's object");
    assert_eq!(
        (caught_up.empty_timeout, caught_up.departure_timeout),
        (300, 20),
        "the deferred repair reaches the record with the change that triggers the write"
    );
    assert_eq!(caught_up.sid, sid);
    assert_eq!(caught_up.turn_password, "persisted-secret");
    assert_eq!(control.client.pending_count(), 0);
    control
        .delete_room(pb::DeleteRoomRequest { room: name })
        .await
        .unwrap();
    control.shutdown().await.unwrap();
    app.manager.close_all().await;
    app.shutdown_workers().await;
    net.shutdown_and_wait().await;
}

/// A second node's `ListRooms` answers from the shared hash, so it reads whatever durable value
/// the owner last wrote. Upstream only ever writes a whole live object: `StoreRoom` marshals the
/// one `Room` it was handed into a single `HSET` (`redisstore.go:127-140`) and all three call
/// sites pass a complete object (`roomallocator.go:129`, `roommanager.go:601`,
/// `roommanager.go:715`). A cross-node reader may lag the owner, but it cannot pair the owner's
/// metadata change with record bytes that the same object had already replaced. Rust patched
/// metadata into the stored record synchronously inside the RPC handler and wrote the ledger's
/// whole projection afterwards, which made that impossible mix the first read of every change.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; cross-node read of the shared record"]
async fn public_create_room_cross_node_reads_are_whole_snapshots() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let owner_node = rtc_core::ids::new_sid("NDA_");
    let reader_node = rtc_core::ids::new_sid("NDB_");

    let (_, net_a) = state(&owner_node).await;
    let mut cfg_a = loaded(1, "10s", &owner_node);
    cfg_a.room.empty_timeout = Duration::from_secs(300);
    cfg_a.room.departure_timeout = Duration::from_secs(20);
    let mut app_a = crate::state::CompatServices::new(Arc::new(cfg_a))
        .assemble(net_a.clone(), Arc::new(NullSink));
    let owner = app_a
        .enable_room_control_component(actual_bus(&url).await, config(&owner_node, &url))
        .await
        .unwrap();

    let (_, net_b) = state(&reader_node).await;
    let mut cfg_b = loaded(1, "10s", &reader_node);
    cfg_b.room.empty_timeout = Duration::from_secs(300);
    cfg_b.room.departure_timeout = Duration::from_secs(20);
    let mut app_b = crate::state::CompatServices::new(Arc::new(cfg_b))
        .assemble(net_b.clone(), Arc::new(NullSink));
    let reader = app_b
        .enable_room_control_component(actual_bus(&url).await, config(&reader_node, &url))
        .await
        .unwrap();

    let now = rtc_core::util::unix_ms();
    let mut probe = redis::Client::open(url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    for round in 0..20 {
        let name = rtc_core::ids::new_sid(&format!("whole-{round}-"));
        let sid = rtc_core::ids::new_sid("RM_");
        owner
            .allocator
            .catalog
            .store(&catalog::SharedRoom {
                room: WireValue::from_message(pb::Room {
                    sid: sid.clone(),
                    name: name.clone(),
                    creation_time: now / 1000,
                    creation_time_ms: now,
                    turn_password: "persisted-secret".into(),
                    metadata: "persisted".into(),
                    ..Default::default()
                }),
                internal: None,
                version: None,
            })
            .await
            .unwrap();
        owner
            .create_room(pb::CreateRoomRequest {
                name: name.clone(),
                node_id: owner_node.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        // A live owner already holds its recording configuration. Neither
        // RoomExists nor the owner's update and close need to decode it again.
        if round == 0 {
            redis::cmd("HSET")
                .arg("room_internal")
                .arg(&name)
                .arg(vec![0xffu8])
                .query_async::<usize>(&mut probe)
                .await
                .unwrap();
            assert!(owner.allocator.catalog.load(&name).await.is_err());
        }
        let metadata = format!("changed-{round}");
        let reply = reader
            .update_metadata(pb::UpdateRoomMetadataRequest {
                room: name.clone(),
                metadata: metadata.clone(),
            })
            .await
            .unwrap();
        assert_eq!(
            (reply.empty_timeout, reply.departure_timeout),
            (300, 20),
            "the caller gets the owner's object (`roommanager.go:1010`)"
        );

        // Every read the second node can make between the change and the catch-up has to be some
        // whole snapshot of the object, so the stored zeros may only travel with the stored
        // metadata. A snapshot that carries the new metadata without the object's timeouts mixes
        // two objects in one durable value.
        let mut caught_up = None;
        for _ in 0..200 {
            let listed = reader
                .list_rooms(pb::ListRoomsRequest {
                    names: vec![name.clone()],
                })
                .await
                .unwrap();
            let room = listed.rooms.into_iter().next().unwrap();
            let shape = (
                room.metadata.as_str(),
                room.empty_timeout,
                room.departure_timeout,
            );
            match shape {
                ("persisted", 0, 0) | ("persisted", 300, 20) => {}
                (m, 300, 20) if m == metadata.as_str() => {
                    caught_up = Some(room);
                    break;
                }
                (m, 0, 0) if m == metadata.as_str() => panic!(
                    "{shape:?} pairs the owner's metadata change with the record's zero timeouts; \
                     upstream stores one whole object per write (`redisstore.go:134-140`)"
                ),
                seen => panic!("unexpected cross-node shape {seen:?}"),
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let caught_up = caught_up.expect("the owner's change reaches the shared record");
        assert_eq!(caught_up.sid, sid, "the write is the same generation");
        assert_eq!(
            caught_up.turn_password, "persisted-secret",
            "the whole-object write keeps what only the record holds"
        );
        assert_eq!(
            (caught_up.creation_time, caught_up.creation_time_ms),
            (now / 1000, now)
        );
        owner
            .delete_room(pb::DeleteRoomRequest { room: name.clone() })
            .await
            .unwrap();
        if round == 0 {
            for key in ["rooms", "room_internal"] {
                let exists: bool = redis::cmd("HEXISTS")
                    .arg(key)
                    .arg(&name)
                    .query_async(&mut probe)
                    .await
                    .unwrap();
                assert!(!exists, "{key} retained a deleted room");
            }
        }
    }

    owner.shutdown().await.unwrap();
    reader.shutdown().await.unwrap();
    app_a.manager.close_all().await;
    app_b.manager.close_all().await;
    app_a.shutdown_workers().await;
    app_b.shutdown_workers().await;
    net_a.shutdown_and_wait().await;
    net_b.shutdown_and_wait().await;
}

/// The two internal fields the room configuration defaults, read back off a
/// durable record: `(enabled, min, max, sync_streams)`.
fn filled_defaults(room: &catalog::SharedRoom) -> (bool, u32, u32, bool) {
    let internal = room.internal.as_ref().expect("record after create");
    let delay = internal.message.playout_delay;
    (
        delay.is_some_and(|d| d.enabled),
        delay.map(|d| d.min).unwrap_or(0),
        delay.map(|d| d.max).unwrap_or(0),
        internal.message.sync_streams,
    )
}

/// `roomallocator.go:89-93` repairs a stored room whose `room_internal` hash field
/// is missing — the comment names a delete racing a store, and `pkg/service/redisstore.go:149-151`
/// reaches it on every `StoreRoom(nil)` — by synthesising a fresh `RoomInternal` and
/// running `applyDefaultRoomInternalConfig` (`:214-221`) over it. Rust used to insert an
/// empty message, so the repaired room lost the configured playout delay and
/// `sync_streams`, which `runtime_config` feeds into the owner's room defaults
/// (`rtc-core/src/room/mod.rs:348-355`) and from there into the down-track stream ids
/// (`room/mod.rs:789`) and the sender's playout-delay header.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; room hash without its room_internal field"]
async fn public_create_room_default_internal_fill_replaces_a_missing_record() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (_, net) = state(&node).await;
    let mut cfg = loaded(1, "10s", &node);
    cfg.room.playout_delay = Some((30, 90));
    cfg.room.sync_streams = true;
    let mut app =
        crate::state::CompatServices::new(Arc::new(cfg)).assemble(net.clone(), Arc::new(NullSink));
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    let name = rtc_core::ids::new_sid("lost-internal-");
    let now = rtc_core::util::unix_ms();
    control
        .allocator
        .catalog
        .store(&catalog::SharedRoom {
            room: WireValue::from_message(pb::Room {
                sid: rtc_core::ids::new_sid("RM_"),
                name: name.clone(),
                creation_time: now / 1000,
                creation_time_ms: now,
                metadata: "persisted".into(),
                ..Default::default()
            }),
            internal: None,
            version: None,
        })
        .await
        .unwrap();
    let before: Option<Vec<u8>> = redis::cmd("HGET")
        .arg("room_internal")
        .arg(&name)
        .query_async(
            &mut redis::Client::open(url.as_str())
                .unwrap()
                .get_multiplexed_async_connection()
                .await
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        before.is_none(),
        "the fixture must really lack the hash field"
    );

    control
        .allocator
        .create_for_owner(
            pb::CreateRoomRequest {
                name: name.clone(),
                ..Default::default()
            },
            &node,
        )
        .await
        .unwrap();
    let stored = control.allocator.catalog.load(&name).await.unwrap();
    assert_eq!(stored.room.message.metadata, "persisted");
    assert_eq!(
        filled_defaults(&stored),
        (true, 30, 90, true),
        "a missing internal record takes the configured defaults, not zeros"
    );
    let policy = catalog::runtime_config(&stored);
    assert_eq!(
        (policy.min_playout_delay, policy.max_playout_delay),
        (Some(30), Some(90)),
        "the fill is what the owner's room defaults are built from"
    );
    assert_eq!(policy.sync_streams, Some(true));
    control.shutdown().await.unwrap();
    app.manager.close_all().await;
    app.shutdown_workers().await;
    net.shutdown_and_wait().await;
}

/// Absence and emptiness are different states in Go: `redisstore.go:186-191` leaves
/// the pointer nil only on a hash miss, while a zero-length value decodes into a
/// non-nil `RoomInternal{}` and therefore skips `roomallocator.go:89-93` entirely.
/// A fill that keyed on "the message is empty" instead of "the field is missing"
/// would rewrite a record another deployment deliberately left at zeros.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; empty-valued room_internal field"]
async fn public_create_room_default_internal_fill_skips_a_record_that_is_present_but_empty() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (_, net) = state(&node).await;
    let mut cfg = loaded(1, "10s", &node);
    cfg.room.playout_delay = Some((30, 90));
    cfg.room.sync_streams = true;
    let mut app =
        crate::state::CompatServices::new(Arc::new(cfg)).assemble(net.clone(), Arc::new(NullSink));
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    let name = rtc_core::ids::new_sid("empty-internal-");
    let now = rtc_core::util::unix_ms();
    control
        .allocator
        .catalog
        .store(&catalog::SharedRoom {
            room: WireValue::from_message(pb::Room {
                sid: rtc_core::ids::new_sid("RM_"),
                name: name.clone(),
                creation_time: now / 1000,
                creation_time_ms: now,
                ..Default::default()
            }),
            internal: None,
            version: None,
        })
        .await
        .unwrap();
    let mut probe = redis::Client::open(url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    redis::cmd("HSET")
        .arg("room_internal")
        .arg(&name)
        .arg("")
        .query_async::<()>(&mut probe)
        .await
        .unwrap();

    control
        .allocator
        .create_for_owner(
            pb::CreateRoomRequest {
                name: name.clone(),
                ..Default::default()
            },
            &node,
        )
        .await
        .unwrap();
    let stored = control.allocator.catalog.load(&name).await.unwrap();
    assert!(
        stored.internal.is_some(),
        "the field still exists after the create"
    );
    assert_eq!(
        filled_defaults(&stored),
        (false, 0, 0, false),
        "an empty record is a record, so no default fill runs"
    );
    let raw: Option<Vec<u8>> = redis::cmd("HGET")
        .arg("room_internal")
        .arg(&name)
        .query_async(&mut probe)
        .await
        .unwrap();
    assert_eq!(
        raw.unwrap_or_default().len(),
        0,
        "the untouched zeros must not gain a playout-delay field"
    );
    control.shutdown().await.unwrap();
    app.manager.close_all().await;
    app.shutdown_workers().await;
    net.shutdown_and_wait().await;
}

/// The repair is gated on `internal == nil` alone (`roomallocator.go:89`), so a stored
/// record with other legs but no delay pair keeps its zeros — and its legs — intact.
/// Together with the empty-valued cell above this pins the boundary: the fill fires on
/// a missing hash field and on nothing else.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; stored internal with other legs only"]
async fn public_create_room_default_internal_fill_never_rewrites_a_stored_record() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (_, net) = state(&node).await;
    let mut cfg = loaded(1, "10s", &node);
    cfg.room.playout_delay = Some((30, 90));
    cfg.room.sync_streams = true;
    let mut app =
        crate::state::CompatServices::new(Arc::new(cfg)).assemble(net.clone(), Arc::new(NullSink));
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    let name = rtc_core::ids::new_sid("kept-internal-");
    let now = rtc_core::util::unix_ms();
    control
        .allocator
        .catalog
        .store(&catalog::SharedRoom {
            room: WireValue::from_message(pb::Room {
                sid: rtc_core::ids::new_sid("RM_"),
                name: name.clone(),
                creation_time: now / 1000,
                creation_time_ms: now,
                ..Default::default()
            }),
            internal: Some(WireValue::from_message(pb::RoomInternal {
                participant_egress: Some(leg("persisted-participant.mp4")),
                ..Default::default()
            })),
            version: None,
        })
        .await
        .unwrap();
    control
        .allocator
        .create_for_owner(
            pb::CreateRoomRequest {
                name: name.clone(),
                ..Default::default()
            },
            &node,
        )
        .await
        .unwrap();
    let stored = control.allocator.catalog.load(&name).await.unwrap();
    assert_eq!(
        filled_defaults(&stored),
        (false, 0, 0, false),
        "a present record is never re-defaulted, however incomplete it looks"
    );
    assert_eq!(
        stored
            .internal
            .as_ref()
            .unwrap()
            .message
            .participant_egress
            .as_ref()
            .unwrap()
            .file_outputs[0]
            .filepath,
        "persisted-participant.mp4"
    );
    control.shutdown().await.unwrap();
    app.manager.close_all().await;
    app.shutdown_workers().await;
    net.shutdown_and_wait().await;
}

/// Order is part of the contract: the repair runs at `roomallocator.go:89-93` and the
/// request overrides at `:131-140`, so the fill is the *base* the request replaces. Go
/// replaces the whole delay pair when either endpoint is set, which a merge-style
/// implementation (keep the configured min, take the requested max) would not do.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; fill then request overrides"]
async fn public_create_room_default_internal_fill_runs_before_the_request_overrides() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (_, net) = state(&node).await;
    let mut cfg = loaded(1, "10s", &node);
    cfg.room.playout_delay = Some((30, 90));
    cfg.room.sync_streams = false;
    let mut app =
        crate::state::CompatServices::new(Arc::new(cfg)).assemble(net.clone(), Arc::new(NullSink));
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    let now = rtc_core::util::unix_ms();
    for (prefix, request, want) in [
        (
            "both",
            pb::CreateRoomRequest {
                min_playout_delay: 5,
                max_playout_delay: 60,
                sync_streams: true,
                ..Default::default()
            },
            (true, 5, 60, true),
        ),
        (
            "max-only",
            pb::CreateRoomRequest {
                max_playout_delay: 900,
                ..Default::default()
            },
            // the configured min does not survive a pair the request replaces
            (true, 0, 900, false),
        ),
        (
            "min-only",
            pb::CreateRoomRequest {
                min_playout_delay: 12,
                ..Default::default()
            },
            (true, 12, 0, false),
        ),
        (
            "neither",
            pb::CreateRoomRequest::default(),
            (true, 30, 90, false),
        ),
    ] {
        let name = rtc_core::ids::new_sid(&format!("order-{prefix}-"));
        control
            .allocator
            .catalog
            .store(&catalog::SharedRoom {
                room: WireValue::from_message(pb::Room {
                    sid: rtc_core::ids::new_sid("RM_"),
                    name: name.clone(),
                    creation_time: now / 1000,
                    creation_time_ms: now,
                    ..Default::default()
                }),
                internal: None,
                version: None,
            })
            .await
            .unwrap();
        control
            .allocator
            .create_for_owner(
                pb::CreateRoomRequest {
                    name: name.clone(),
                    ..request.clone()
                },
                &node,
            )
            .await
            .unwrap();
        let stored = control.allocator.catalog.load(&name).await.unwrap();
        assert_eq!(
            filled_defaults(&stored),
            want,
            "`{prefix}`: fill at :89-93 first, request at :131-140 after"
        );
    }
    control.shutdown().await.unwrap();
    app.manager.close_all().await;
    app.shutdown_workers().await;
    net.shutdown_and_wait().await;
}

/// Go reaches one helper from both branches — `applyDefaultRoomConfig` for a create that
/// found no room (`:86`, `:211`) and the direct call for the repair (`:92`) — so a room
/// written by another deployment converges onto exactly the defaults a room this server
/// created carries. If either call site drifts, the two records disagree.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; create branch vs repair branch"]
async fn public_create_room_default_internal_fill_agrees_with_the_new_room_branch() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (_, net) = state(&node).await;
    let mut cfg = loaded(1, "10s", &node);
    cfg.room.playout_delay = Some((40, 100));
    cfg.room.sync_streams = true;
    let mut app =
        crate::state::CompatServices::new(Arc::new(cfg)).assemble(net.clone(), Arc::new(NullSink));
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    let fresh = rtc_core::ids::new_sid("fresh-create-");
    control
        .allocator
        .create_for_owner(
            pb::CreateRoomRequest {
                name: fresh.clone(),
                ..Default::default()
            },
            &node,
        )
        .await
        .unwrap();
    let repaired = rtc_core::ids::new_sid("repaired-create-");
    let now = rtc_core::util::unix_ms();
    control
        .allocator
        .catalog
        .store(&catalog::SharedRoom {
            room: WireValue::from_message(pb::Room {
                sid: rtc_core::ids::new_sid("RM_"),
                name: repaired.clone(),
                creation_time: now / 1000,
                creation_time_ms: now,
                ..Default::default()
            }),
            internal: None,
            version: None,
        })
        .await
        .unwrap();
    control
        .allocator
        .create_for_owner(
            pb::CreateRoomRequest {
                name: repaired.clone(),
                ..Default::default()
            },
            &node,
        )
        .await
        .unwrap();
    let fresh_record = control.allocator.catalog.load(&fresh).await.unwrap();
    let repaired_record = control.allocator.catalog.load(&repaired).await.unwrap();
    assert_eq!(
        fresh_record.internal.as_ref().unwrap().encode(),
        repaired_record.internal.as_ref().unwrap().encode(),
        "both branches end on the same internal defaults"
    );
    assert_eq!(filled_defaults(&fresh_record), (true, 40, 100, true));
    assert_eq!(filled_defaults(&repaired_record), (true, 40, 100, true));
    control.shutdown().await.unwrap();
    app.manager.close_all().await;
    app.shutdown_workers().await;
    net.shutdown_and_wait().await;
}
