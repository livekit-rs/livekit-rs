//! Component fixture: the actual `WHIP/Create` owner handler against a real
//! Redis catalog generation. Pinned Go funnels WHIP through the same
//! `getOrCreateRoom` as WS (`whipservice.go:191-198` builds `CreateRoomRequest`
//! and `roommanager.go:296-306` starts the room before any session work), so the
//! stored generation supplies the RoomSID, the create-request participant/track
//! policy lands in `RoomInternal`, and the allocator `created` flag gates the
//! create-only RoomComposite (`roommanager.go:736`).
//! These fixtures drive real PSRPC wire and never claim a WHIP media session.
//! The `EgressInternal.StartEgress` worker seen below is registered by the test
//! against its own broker; a deployment gains no worker from this file.
use super::*;
use crate::{
    service_bus::{
        rpc::{CallOptions, MethodSpec, RpcClient},
        wire,
    },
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

/// The registered production spec (`whip/cluster.rs::spec("WHIP", "Create", topic)`).
fn whip_spec(node: &str) -> MethodSpec {
    MethodSpec {
        service: "WHIP".into(),
        method: "Create".into(),
        topics: vec![node.into()],
        require_claim: true,
        queue: true,
    }
}

/// Front-side `ParticipantInit.ToStartSession`, including the `CreateRoom` the
/// pinned WHIP handler puts on the wire for the selected owner.
fn whip_create(app: &AppState, grants: Grants) -> internal::WhipCreateRequest {
    let params = crate::signal::params::parse_join(
        &app.config,
        Some(grants),
        &Default::default(),
        &Default::default(),
        None,
        false,
        false,
    )
    .expect("fixture join parameters")
    .params;
    internal::WhipCreateRequest {
        start_session: Some(
            crate::cluster_signal::codec::start_session(&params, vec![]).expect("fixture session"),
        ),
        // The owner reaches its room allocation before any SDP is attached.
        offer_sdp: "v=0\r\n".into(),
        ..Default::default()
    }
}

fn publisher(room: &str) -> Grants {
    Grants {
        identity: "whip-publisher".into(),
        video: VideoGrant {
            room: room.into(),
            room_join: true,
            ..Default::default()
        },
        ..Default::default()
    }
}

fn actor_sid(app: &AppState, room: &str) -> String {
    let key = app.room_key(room);
    app.manager
        .list_rooms(&key.project, std::slice::from_ref(&key.name))
        .first()
        .map(|r| r.sid.0.clone())
        .unwrap_or_default()
}

#[tokio::test]
#[ignore = "requires exclusive owned CLUSTER_CONTROL_REDIS_URL; actual WHIP owner Create against a real catalog generation"]
async fn whip_owner_create_serves_the_stored_catalog_generation() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("dedicated owned broker");
    assert!(
        url.starts_with("redis://127.0.0.1:") && !url.contains('@'),
        "local credential-free isolated broker only"
    );
    let node = rtc_core::ids::new_sid("ND_");
    let (_, net) = state(&node).await;
    let loaded = super::create_room_policy::loaded(1, "10s", &node);
    let mut app = crate::state::CompatServices::new(Arc::new(loaded))
        .assemble(net.clone(), Arc::new(NullSink));
    app.worker_services = Some(
        WorkerServices::connect(
            WorkerConfig {
                redis: redis::IntoConnectionInfo::into_connection_info(url.clone())
                    .unwrap()
                    .into(),
                rpc: RpcPolicy::from_raw(1, 3_000_000_000, 0, 1000),
                compression: wire::CompressionPolicy::default(),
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
    let _whip = app
        .enable_whip_rpc(
            actual_bus(&url).await.into(),
            RpcPolicy::from_raw(1, 3_000_000_000, 0, 1000),
        )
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
                        Some(internal::start_egress_request::Request::RoomComposite(composite)) => {
                            composite.room_name.clone()
                        }
                        _ => String::new(),
                    };
                    let egress_id = request.egress_id.clone();
                    observed.lock().unwrap().push(request);
                    // The fixture acknowledges the dispatch and records nothing, so
                    // the owner flow continues past the create-only launch. On the
                    // ordinary startup chain no such worker exists, and the same
                    // launch instead fails as "egress not connected (redis required)".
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
    let client = RpcClient::new(actual_bus(&url).await, 8).unwrap();
    let mut options = CallOptions::new(Duration::from_secs(5));
    options.selection.accept_first = true;

    // (1) A stored generation holding the create-request policy while this node
    // has no actor: what a WHIP publisher meets after the owner restarts or the
    // room is re-selected onto this node.
    let stored = rtc_core::ids::new_sid("whip-stored-");
    let (shared, _) = control
        .allocator
        .create(pb::CreateRoomRequest {
            name: stored.clone(),
            egress: Some(pb::RoomEgress {
                participant: Some(Default::default()),
                tracks: Some(pb::AutoTrackEgress {
                    filepath: "stored-{room_name}-{time}".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();
    let stored_sid = shared.room.message.sid.clone();
    assert!(!app.manager.room_exists(&app.room_key(&stored)));
    assert_eq!(control.select_whip_owner(&stored).await.unwrap(), node);
    let rehydrated = client
        .unary::<_, internal::WhipCreateResponse>(
            &whip_spec(&node),
            &whip_create(&app, publisher(&stored)),
            options.clone(),
        )
        .await;
    let stored_stage = launches.lock().unwrap().clone();

    // (2) A WHIP-first allocation whose only policy source is the JWT inline
    // roomConfig, including the create-only RoomComposite.
    let fresh = rtc_core::ids::new_sid("whip-fresh-");
    let mut grants = publisher(&fresh);
    grants.room_config = Some(rtc_core::permission::RoomConfig {
        automatic_recording: Some(rtc_core::auto_egress::AutomaticRecording {
            room: Some(rtc_core::auto_egress::RoomCompositeRecordingPolicy {
                audio_only: true,
                ..Default::default()
            }),
            participant: Some(Default::default()),
            tracks: Some(rtc_core::auto_egress::TrackRecordingPolicy {
                filepath: "fresh-{time}".into(),
                ..Default::default()
            }),
        }),
        ..Default::default()
    });
    assert_eq!(control.select_whip_owner(&fresh).await.unwrap(), node);
    let created = client
        .unary::<_, internal::WhipCreateResponse>(
            &whip_spec(&node),
            &whip_create(&app, grants),
            options,
        )
        .await;

    let all = launches.lock().unwrap().clone();
    let fresh_state = control
        .allocator
        .catalog
        .load(&fresh)
        .await
        .map(|r| (r.room.message.sid.clone(), r.internal.clone()));
    let fresh_sid = fresh_state
        .as_ref()
        .map(|(sid, _)| sid.clone())
        .unwrap_or_default();
    let witness = serde_json::json!({
        "node": node,
        "stored_sid": stored_sid,
        "stored_actor_sid": actor_sid(&app, &stored),
        "stored_stage_launches": stored_stage
            .iter()
            .map(|r| serde_json::json!({ "room_id": r.room_id }))
            .collect::<Vec<_>>(),
        "rehydrated_error": rehydrated.as_ref().err().map(|e| e.message.clone()),
        "created_error": created.as_ref().err().map(|e| e.message.clone()),
        "fresh_catalog_sid": fresh_sid,
        "fresh_actor_sid": actor_sid(&app, &fresh),
        "all_launches": all
            .iter()
            .map(|r| serde_json::json!({ "room_id": r.room_id }))
            .collect::<Vec<_>>(),
    });

    // The fixture stops each session at the media stage on purpose: these legs
    // grade room resolution, which happens before the offer is attached.
    // Each witness starts with a newline: under `--nocapture` libtest leaves the
    // `test <id> ... ` progress line unterminated, which would otherwise glue the
    // first payload onto it and make the transcript unparsable by line.
    eprintln!("\nwhip owner catalog witness {witness}");
    assert_eq!(
        actor_sid(&app, &stored),
        stored_sid,
        "WHIP owner join must serve the stored catalog generation, not a second room identity"
    );
    assert!(
        stored_stage.is_empty(),
        "a rehydrated generation never re-launches the create-only RoomComposite"
    );
    control
        .prepare_signal_room(pb::CreateRoomRequest {
            name: stored.clone(),
            ..Default::default()
        })
        .await
        .expect("a later WS join resolves the generation WHIP already serves");
    assert_eq!(actor_sid(&app, &stored), stored_sid);
    let retained = control
        .allocator
        .catalog
        .load(&stored)
        .await
        .expect("stored generation");
    let stored_internal = retained.internal.clone().expect("RoomInternal");
    eprintln!(
        "\nwhip stored policy witness {}",
        serde_json::json!({
            "participant_egress": stored_internal.message.participant_egress.is_some(),
            "track_egress": stored_internal.message.track_egress.is_some(),
            "track_filepath": stored_internal
                .message
                .track_egress
                .as_ref()
                .map(|e| e.filepath.clone()),
        })
    );
    assert!(
        stored_internal.message.participant_egress.is_some()
            && stored_internal.message.track_egress.is_some(),
        "a join request carrying no egress must not wipe the stored auto-egress policy"
    );

    let (_, fresh_internal) =
        fresh_state.expect("WHIP-first allocation stores its catalog generation");
    assert_eq!(
        actor_sid(&app, &fresh),
        fresh_sid,
        "the WHIP actor serves the sid it just stored"
    );
    let fresh_launches: Vec<_> = all
        .iter()
        .filter(|r| r.room_id == fresh_sid)
        .cloned()
        .collect();
    assert_eq!(
        fresh_launches.len(),
        1,
        "exactly one create-only RoomComposite for the newly created generation"
    );
    let Some(internal::start_egress_request::Request::RoomComposite(composite)) =
        fresh_launches[0].request.as_ref()
    else {
        panic!("WHIP-first allocation did not send the actual RoomComposite");
    };
    eprintln!(
        "\nwhip fresh composite witness {}",
        serde_json::json!({
            "room_id": fresh_launches[0].room_id,
            "room_name": composite.room_name,
            "audio_only": composite.audio_only,
            "egress_id": fresh_launches[0].egress_id,
        })
    );
    assert_eq!(composite.room_name, fresh);
    assert!(composite.audio_only);
    let fresh_internal = fresh_internal.expect("WHIP-first RoomInternal");
    eprintln!(
        "\nwhip fresh policy witness {}",
        serde_json::json!({
            "participant_egress": fresh_internal.message.participant_egress.is_some(),
            "track_egress": fresh_internal.message.track_egress.is_some(),
            "track_filepath": fresh_internal
                .message
                .track_egress
                .as_ref()
                .map(|e| e.filepath.clone()),
        })
    );
    assert!(
        fresh_internal.message.participant_egress.is_some()
            && fresh_internal.message.track_egress.is_some(),
        "the JWT inline roomConfig policy must reach RoomInternal on the WHIP entry"
    );

    app.shutdown_whip().await;
    worker.shutdown().await;
    let mut stats = control
        .node
        .lock()
        .await
        .message
        .stats
        .clone()
        .expect("real serving-node Stats");
    stats.updated_at = unix_now();
    control.heartbeat(stats).await.unwrap();
    for room in [stored, fresh] {
        control
            .delete_room(pb::DeleteRoomRequest { room })
            .await
            .unwrap();
    }
    control.shutdown().await.unwrap();
    client.close_and_wait().await;
    app.manager.close_all().await;
    app.shutdown_workers().await;
    app.agents().shutdown().await;
    net.shutdown_and_wait().await;
}
