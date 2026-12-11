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
