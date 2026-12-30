use super::*;

#[test]
fn start_session_rejects_mistyped_nested_grants() {
    let start = pb::StartSession {
        grants_json: r#"{"messaging":{"send":1}}"#.into(),
        ..Default::default()
    };
    let error = codec::join_params(&start).err().expect("invalid grant");
    assert_eq!(
        error.message,
        "json: cannot unmarshal number into Go struct field ClaimGrants.messaging.send of type bool"
    );
}

#[test]
fn signal_sequence_deduplicates_retried_prefix_and_rejects_gap() {
    let make = |id: u64| pb::SignalRequest {
        message: Some(pb::signal_request::Message::Ping(id as i64)),
    };
    let raw = vec![make(1).encode_to_vec(), make(2).encode_to_vec()];
    let mut expected = 0;
    let batch = codec::request_batch(0, false, &raw).unwrap();
    assert_eq!(
        codec::read_batch(
            "rpc.RelaySignalRequest",
            "requests",
            &batch,
            0,
            &mut expected
        )
        .unwrap(),
        raw
    );
    assert_eq!(expected, 2);
    assert!(
        codec::read_batch(
            "rpc.RelaySignalRequest",
            "requests",
            &batch,
            0,
            &mut expected
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(expected, 2);
    assert!(
        codec::read_batch(
            "rpc.RelaySignalRequest",
            "requests",
            &batch,
            3,
            &mut expected
        )
        .is_err()
    );
    assert_eq!(expected, 2);
}
#[test]
fn relay_keeps_unknown_request_and_blob_children() {
    let mut raw = pb::SignalRequest {
        message: Some(pb::signal_request::Message::GetDataBlobRequest(
            pb::GetDataBlobRequest {
                request_id: 7,
                ..Default::default()
            },
        )),
    }
    .encode_to_vec();
    raw.extend_from_slice(&[0xa0, 0x06, 0x07]);
    let batch = codec::request_batch(0, false, &[raw.clone()]).unwrap();
    let mut seq = 0;
    let output =
        codec::read_batch("rpc.RelaySignalRequest", "requests", &batch, 0, &mut seq).unwrap();
    assert_eq!(output.len(), 1);
    let parsed = PreservedMessage::decode("livekit.SignalRequest", &output[0]).unwrap();
    assert_eq!(parsed.unknown_wire(), &[0xa0, 0x06, 0x07]);
}

fn relay_config() -> RelayConfig {
    RelayConfig {
        retry_timeout: Duration::from_secs(3),
        min_retry_interval: Duration::from_millis(100),
        max_retry_interval: Duration::from_millis(500),
        stream_buffer_size: 64,
        connect_attempts: 2,
    }
}
pub(super) fn join(room: &str, identity: &str) -> JoinParams {
    let grants = rtc_core::permission::Grants {
        identity: identity.into(),
        name: "caller".into(),
        metadata: "source metadata".into(),
        attributes: [("region".into(), "hk".into())].into_iter().collect(),
        expires_at: rtc_core::util::unix_s() + 3600,
        video: rtc_core::permission::VideoGrant {
            room: room.into(),
            room_join: true,
            can_publish: Some(true),
            can_subscribe: Some(false),
            can_publish_data: Some(true),
            can_update_own_metadata: Some(true),
            ..Default::default()
        },
        ..Default::default()
    };
    crate::signal::params::parse_join(
        Some(grants),
        &[
            ("room".into(), room.into()),
            ("protocol".into(), "16".into()),
            ("sdk".into(), "js".into()),
        ]
        .into_iter()
        .collect(),
        &Default::default(),
        None,
        false,
        false,
    )
    .unwrap()
    .params
}
#[test]
fn start_session_preserves_room_configuration_protojson() {
    use crate::auth::claims::{decode_room_config_proto, room_config_from_proto};

    for input in [
        serde_json::json!({"agents":[{"agentName":"dispatch","restartPolicy":123}]}),
        serde_json::json!({"egress":{"participant":{"advanced":{"keyFrameInterval":"-0"}}}}),
        serde_json::json!({"egress":{"room":{"advanced":{"keyFrameInterval":"-0"}}}}),
    ] {
        let config = decode_room_config_proto(&input).unwrap();
        let mut params = join("config-room", "publisher");
        params.grants.room_config = Some(room_config_from_proto(&config));
        let start = codec::start_session(&params, vec![]).unwrap();
        let claims: serde_json::Value = serde_json::from_str(&start.grants_json).unwrap();
        let relayed = decode_room_config_proto(&claims["roomConfig"]).unwrap();
        assert_eq!(relayed.encode_to_vec(), config.encode_to_vec());
        let owner = codec::join_params(&start).unwrap();
        assert_eq!(owner.grants.room_config, params.grants.room_config);
    }
}

#[test]
fn fixed_start_session_round_trip_keeps_permissions_metadata_reconnect_and_offer() {
    let mut params = join("start-room", "participant");
    params.grants.kind_details = vec![5, 0, 3, 5];
    params.grants.api_key = "join-key-2".into();
    params.grants.expires_at = 123456;
    params.reconnect = true;
    params.reconnect_reason = 3;
    params.participant_sid = Some("PA_resume".into());
    params.adaptive_stream = true;
    params.single_pc = true;
    params.subscriber_allow_pause = Some(false);
    params.disable_ice_lite = true;
    params.publisher_offer = Some(("v=0\r\n".into(), 8));
    let track = pb::AddTrackRequest {
        cid: "initial-track".into(),
        name: "microphone".into(),
        ..Default::default()
    };
    let start = codec::start_session(&params, vec![track.clone()]).unwrap();
    assert!(start.connection_id.starts_with("CO_"));
    let restored = codec::join_params(&start).unwrap();
    assert_eq!(restored.grants.api_key, "join-key-2");
    assert_eq!(restored.grants.kind_details, params.grants.kind_details);
    let mut wire = crate::signal::params::JoinWire {
        tracks: vec![track.clone()],
        offer: start.publisher_offer.clone(),
        subscribe_data: None,
    };
    wire.offer.as_mut().unwrap().mid_to_track_id.insert("0".into(), "TR_audio".into());
    let relay = codec::rtc_start_session(&params, &wire).unwrap();
    assert_eq!(relay.publisher_offer, wire.offer);
    assert_eq!(relay.auto_subscribe_data_track, None);
    assert_eq!(relay.add_track_requests, wire.tracks);
    assert_eq!(restored.grants.expires_at, 123456);
    let mut legacy = start.clone();
    legacy.api_key.clear();
    legacy.token_expires_at = -1;
    let legacy = codec::join_params(&legacy).unwrap();
    assert!(legacy.grants.api_key.is_empty());
    assert_eq!(legacy.grants.expires_at, 0);
    assert_eq!(restored.grants.video, params.grants.video);
    assert_eq!(restored.metadata, params.metadata);
    assert_eq!(restored.attributes, params.attributes);
    assert_eq!(restored.client, params.client);
    assert_eq!(restored.reconnect, params.reconnect);
    assert_eq!(restored.reconnect_reason, params.reconnect_reason);
    assert_eq!(restored.participant_sid, params.participant_sid);
    assert_eq!(restored.publisher_offer, params.publisher_offer);
    assert_eq!(restored.single_pc, params.single_pc);
    assert_eq!(
        restored.subscriber_allow_pause,
        params.subscriber_allow_pause
    );
    assert_eq!(restored.add_tracks.len(), 1);
    assert_eq!(restored.add_tracks[0].cid, track.cid);
    assert_eq!(restored.grants.expires_at, params.grants.expires_at);
}

#[test]
fn start_session_carries_the_candidate_protocol_and_a_nameless_number_lowers_to_none() {
    // Go hands the preference to the owning node as `StartSession.candidate_protocol`
    // (`routing/interfaces.go:282`) and reads it back with a raw cast (`:326`). `CandidateProtocol`
    // and `ICECandidateType` share numbering (UDP/NONE, TCP, TLS — the comment at
    // `roommanager.go:1249`), so the wire number *is* the engine preference, and a number this
    // server cannot name renders as no preference through `supportedCandidateProtocol`
    // (`roommanager.go:1261-1270`) rather than becoming a fourth state.
    for (preference, number) in [
        (rtc_core::transport_fallback::IcePreference::Any, 0),
        (rtc_core::transport_fallback::IcePreference::Tcp, 1),
        (rtc_core::transport_fallback::IcePreference::Tls, 2),
    ] {
        let mut params = join("carry-room", "participant");
        params.candidate_protocol = preference;
        let start = codec::start_session(&params, vec![]).unwrap();
        assert_eq!(
            start.candidate_protocol, number,
            "{preference:?} must reach field 28 as its shared enum number"
        );
        assert_eq!(
            codec::join_params(&start)
                .unwrap()
                .candidate_protocol,
            preference
        );
    }
    let params = join("carry-room", "participant");
    let mut start = codec::start_session(&params, vec![]).unwrap();
    start.candidate_protocol = 9;
    assert_eq!(
        codec::join_params(&start)
            .unwrap()
            .candidate_protocol,
        rtc_core::transport_fallback::IcePreference::Any,
        "a newer peer's unnamed number cannot select a transport here"
    );
}

/// Full component integration against one explicitly supplied Redis. No process
/// is launched; coordinator owns the fixture. Nodes/rooms use unique IDs, no
/// fixture-wide deletion is permitted. Production binary+Go paired tests remain
/// separate acceptance gates.
async fn two_node_remote_join_case(
    endpoint: crate::redis_endpoint::RedisEndpoint,
    fail_initial_store: bool,
) {
    use crate::room_control::{ManagedConfig, registry::RedisRegistry, selector};
    use crate::service_bus::{
        redis_transport::TransportLimits,
        rpc::ServerLimits,
        wire::{CompressionPolicy, WireLimits},
    };
    use rtc_core::events::NullSink;
    let mut states = Vec::new();
    let mut nets = Vec::new();
    let mut nodes = Vec::new();
    let mut controls = Vec::new();
    let registry = Arc::new(
        RedisRegistry::connect_endpoint(endpoint.clone(), Duration::from_secs(2), 1 << 20)
            .await
            .unwrap(),
    );
    for _ in 0..2 {
        let (template, net) = crate::test_support::state().await;
        let mut config = (*template.config).clone();
        config.node_id = rtc_core::ids::new_sid("ND_");
        // The owner room must admit participant Blob stores so the cross-node
        // provenance round-trip below exercises the real relay, not NotAllowed.
        config.enable_participant_data_blob = true;
        config.token_revocation.enabled = true;
        let mut state = crate::state::CompatServices::new(Arc::new(config))
            .assemble(net.clone(), Arc::new(NullSink));
        let connection = endpoint.connect(&Default::default()).await.unwrap();
        state.enable_token_revocation(Arc::new(
            crate::token_revocation::RedisRevocationStore::new(connection),
        ));
        let node = Arc::new(
            crate::routing::LocalNode::serving(
                state.config.node_id.clone(),
                "127.0.0.1".into(),
                "hk".into(),
                1,
                rtc_core::util::unix_s(),
            )
            .unwrap(),
        );
        state.enable_node(node.clone());
        registry.register_node(&node.wire_value()).await.unwrap();
        let bus = RedisTransport::connect_endpoint(
            endpoint.clone(),
            TransportLimits {
                wire: WireLimits {
                    encoded_bytes: 1 << 20,
                    decompressed_bytes: 1 << 20,
                },
                compression: CompressionPolicy::default(),
                inbox_messages: 128,
                subscriptions: 512,
                commands: 128,
                io_timeout: Duration::from_secs(2),
            },
        )
        .await
        .unwrap();
        let control = state
            .enable_managed_room_control_component(
                bus.clone(),
                ManagedConfig {
                    timeout: Duration::from_secs(2),
                    max_protobuf_bytes: 1 << 20,
                    max_pending: 32,
                    selector: selector::Config {
                        kind: "any".into(),
                        sort_by: "clients".into(),
                        algorithm: "lowest".into(),
                        cpu_limit: 0.9,
                        sysload_limit: 0.9,
                        region: "hk".into(),
                        regions: vec![],
                        track_limit: 0,
                        bytes_limit: 0.0,
                    },
                    limits: ServerLimits {
                        concurrent: 16,
                        max_request_duration: Duration::from_secs(10),
                        allow_skip_claim: false,
                    },
                },
                endpoint.clone(),
                node.clone(),
            )
            .await
            .unwrap();
        state
            .enable_cluster_signal(bus, relay_config())
            .await
            .unwrap();
        states.push(state);
        nets.push(net);
        nodes.push(node);
        controls.push(control);
    }
    let stop = Cancellation::default();
    let stopping = stop.clone();
    let produce = nodes.clone();
    let producer = registry.clone();
    let refreshing = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(200));
        loop {
            tokio::select! {biased;_=stopping.cancelled()=>break,_=tick.tick()=>for node in &produce{node.update_stats(rtc_core::util::unix_s());producer.register_node(&node.wire_value()).await.unwrap();}}
        }
    });
    let room = rtc_core::ids::new_sid("remote_");
    let identity = rtc_core::ids::new_sid("EG_");
    if !fail_initial_store {
        // RoomManager.StartSession accepts a create-only request on the relay.
        registry.set_node_for_room(&room, &nodes[1].id()).await.unwrap();
        let signal = states[0].cluster_signal.as_ref().unwrap();
        let params = join(&room, &identity);
        let key = params.room.clone();
        let owner = &states[1].manager;
        let before = owner.node_stats().lifecycle;
        let SignalConnection::Remote(mut relay) = signal
            .connect_attempts(params, 1, true, |params| {
                let mut start = codec::start_session(params, vec![])?;
                start.identity.clear();
                start.grants_json = "{}".into();
                Ok(start)
            })
            .await
            .unwrap()
        else {
            panic!("expected remote creation");
        };
        let response = tokio::time::timeout(Duration::from_secs(3), relay.incoming.recv())
            .await
            .expect("room-only relay must finish");
        assert!(response.is_none(), "room creation must not send a participant join");
        assert!(owner.room_exists(&key));
        assert!(!states[0].manager.room_exists(&key));
        assert!(owner.list_participants(&key).await.unwrap().is_empty());
        let after = owner.node_stats().lifecycle;
        assert_eq!(after.participant_rtc_init, before.participant_rtc_init + 1);
        assert_eq!(after.participant_rtc_connected, before.participant_rtc_connected);
        assert_eq!(after.participant_rtc_canceled, before.participant_rtc_canceled);
        relay.close().await;
        // Repeat creation from the owner itself. The local fast path must
        // not open a participant handle or count a second RTC start.
        let mut local = join(&room, &identity);
        local.identity.0.clear();
        local.grants = Default::default();
        let local_result = states[1]
            .cluster_signal
            .as_ref()
            .unwrap()
            .connect(local, vec![])
            .await
            .unwrap();
        assert!(matches!(local_result, SignalConnection::RoomOnly));
        assert!(owner.list_participants(&key).await.unwrap().is_empty());
        let local_stats = owner.node_stats().lifecycle;
        assert_eq!(local_stats.participant_rtc_init, after.participant_rtc_init + 1);
        assert_eq!(local_stats.participant_rtc_connected, after.participant_rtc_connected);
        assert_eq!(local_stats.participant_rtc_canceled, after.participant_rtc_canceled);
        // Route a delayed start to node 1 after its target moved to node 0.
        // The old owner must decline it before starting participant admission.
        let moved = rtc_core::ids::new_sid("moved_");
        registry.set_node_for_room(&moved, &nodes[0].id()).await.unwrap();
        let SignalConnection::Remote(mut stale) = signal
            .connect_attempts(join(&room, &identity), 1, true, |_| {
                codec::start_session(&join(&moved, &identity), vec![])
            })
            .await
            .unwrap()
        else {
            panic!("expected a remote relay");
        };
        let response = tokio::time::timeout(Duration::from_secs(3), stale.incoming.recv())
            .await
            .expect("stale owner must close its signal stream");
        assert!(response.is_none());
        stale.close().await;
        let rejected = owner.node_stats().lifecycle;
        assert_eq!(rejected.participant_rtc_init, local_stats.participant_rtc_init + 1);
        assert_eq!(rejected.participant_rtc_canceled, local_stats.participant_rtc_canceled);
        assert!(!owner.room_exists(&join(&moved, &identity).room));
        registry.clear_room_state(&moved).await.unwrap();
        // A missing preset is resolved by the owner after relay setup.
        // Both entry nodes must see the same closed signal source.
        for entry in &states {
            let rejected_room = rtc_core::ids::new_sid("missing_preset_");
            registry.set_node_for_room(&rejected_room, &nodes[1].id()).await.unwrap();
            let response = rejected_preset_response(entry, &rejected_room).await;
            assert!(response.starts_with("HTTP/1.1 500 "), "{response}");
            assert!(response.ends_with("\r\n\r\nconnection closed by media"), "{response}");
            assert!(!owner.room_exists(&join(&rejected_room, &identity).room));
            registry.clear_room_state(&rejected_room).await.unwrap();
        }
    }
    controls[0]
        .create_room(pb::CreateRoomRequest {
            name: room.clone(),
            node_id: nodes[1].id(),
            ..Default::default()
        })
        .await
        .unwrap();
    let participant_key = format!("room_participants:{room}");
    let fault_connection = if fail_initial_store {
        let connection = endpoint
            .connect(&redis::AsyncConnectionConfig::new())
            .await
            .unwrap();
        let mut commands = connection.begin();
        let _: () = redis::cmd("SET")
            .arg(&participant_key)
            .arg("owned-initial-store-wrongtype")
            .query_async(&mut commands)
            .await
            .unwrap();
        Some(connection)
    } else {
        None
    };
    let connection = states[0]
        .cluster_signal
        .as_ref()
        .unwrap()
        .connect(join(&room, &identity), vec![])
        .await
        .unwrap();
    let SignalConnection::Remote(mut remote) = connection else {
        panic!("entry node must not own the participant")
    };
    let raw = tokio::time::timeout(Duration::from_secs(3), remote.incoming.recv())
        .await
        .unwrap()
        .unwrap();
    let response: pb::SignalResponse = lk_protocol::wire::decode(&raw).unwrap();
    assert!(matches!(
        response.message,
        Some(pb::signal_response::Message::Join(_))
    ));
    assert!(!states[0].manager.room_exists(&rtc_core::ids::RoomKey::new(
        rtc_core::ids::ProjectId::local(),
        room.clone()
    )));
    assert!(states[1].manager.room_exists(&rtc_core::ids::RoomKey::new(
        rtc_core::ids::ProjectId::local(),
        room.clone()
    )));
    let update = pb::SignalRequest {
        message: Some(pb::signal_request::Message::UpdateMetadata(
            pb::UpdateParticipantMetadata {
                request_id: 77,
                metadata: "applied-on-owner".into(),
                name: "remote-name".into(),
                ..Default::default()
            },
        )),
    };
    assert!(remote.send(update.encode_to_vec()).await);
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let raw = remote.incoming.recv().await.expect("signal response");
            let response: pb::SignalResponse = lk_protocol::wire::decode(&raw).unwrap();
            if matches!(
                response.message,
                Some(pb::signal_response::Message::RequestResponse(response)) if response.request_id==77&&response.reason==0
            ) {
                break;
            }
        }
    })
    .await
    .unwrap();
    let participant = states[1]
        .manager
        .get_participant(
            &rtc_core::ids::RoomKey::new(rtc_core::ids::ProjectId::local(), room.clone()),
            &rtc_core::ids::Identity(identity.clone()),
        )
        .await
        .unwrap();
    assert_eq!(participant.metadata, "applied-on-owner");
    // A successful RTC request response is produced by the request pump.
    // Fixed Go starts that pump only after initial topic registration and
    // StoreParticipant attempt; on a healthy broker the cached participant
    // must already be visible. Do not retry the subsequent layout mutator.
    if let Some(connection) = &fault_connection {
        // The RTC metadata request succeeded despite a real WRONGTYPE on the
        // initial store: Go logs that storage error and still starts its pump.
        // Prove the fault remained in place until after the actual response.
        let mut commands = connection.begin();
        let value: String = redis::cmd("GET")
            .arg(&participant_key)
            .query_async(&mut commands)
            .await
            .unwrap();
        assert_eq!(value, "owned-initial-store-wrongtype");
        let _: usize = redis::cmd("DEL")
            .arg(&participant_key)
            .query_async(&mut commands)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if controls[0]
                    .get_participant(pb::RoomParticipantIdentity {
                        room: room.clone(),
                        identity: identity.clone(),
                        ..Default::default()
                    })
                    .await
                    .is_ok()
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("real catalog recovers after removing only owned WRONGTYPE key");
    }
    let stored = controls[0]
        .get_participant(pb::RoomParticipantIdentity {
            room: room.clone(),
            identity: identity.clone(),
            ..Default::default()
        })
        .await
        .expect("RTC metadata ACK must follow healthy initial participant store");
    assert_eq!(stored.sid, participant.sid.0);
    // The relay forwards the original binary request. The owner normalizes
    // keys and contents before storage and never echoes unknown fields.
    {
        let mut key_raw = pb::DataBlobKey {
            key: Some(pb::data_blob_key::Key::Generic("cross-node-blob".into())),
        }
        .encode_to_vec();
        key_raw.extend_from_slice(&[0xa0, 0x06, 7]); // unknown field 100, varint 7
        let key = PreservedMessage::decode("livekit.DataBlobKey", &key_raw).unwrap();
        let mut blob = PreservedMessage::from_message(&pb::DataBlob {
            contents: vec![0, 255, 1],
            ..Default::default()
        });
        blob.replace_nested("key", Some(&key));
        let mut blob_raw = blob.encode_to_vec();
        blob_raw.extend_from_slice(&[0xa8, 0x06, 9]); // unknown field 101, varint 9
        let blob = PreservedMessage::decode("livekit.DataBlob", &blob_raw).unwrap();

        let mut store = PreservedMessage::from_message(&pb::StoreDataBlobRequest {
            request_id: 91,
            ..Default::default()
        });
        store.replace_nested("blob", Some(&blob));
        let mut root = PreservedMessage::from_message(&pb::SignalRequest {
            message: Some(pb::signal_request::Message::StoreDataBlobRequest(
                Default::default(),
            )),
        });
        root.replace_nested("store_data_blob_request", Some(&store));
        assert!(remote.send(root.encode_to_vec()).await);
        let store_resp = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let raw = remote.incoming.recv().await.expect("store blob response");
                let resp = PreservedMessage::decode("livekit.SignalResponse", &raw).unwrap();
                if resp.nested("store_data_blob_response").is_some() {
                    break resp;
                }
            }
        })
        .await
        .unwrap();
        let typed: pb::SignalResponse = store_resp.project();
        let Some(pb::signal_response::Message::StoreDataBlobResponse(sr)) = typed.message else {
            panic!("cross-node Blob store must succeed, got {typed:?}");
        };
        assert_eq!(sr.request_id, 91);
        let resp_key = store_resp
            .nested("store_data_blob_response")
            .unwrap()
            .nested("key")
            .unwrap();
        assert!(resp_key.unknown_wire().is_empty());
        assert_eq!(
            resp_key.project::<pb::DataBlobKey>().key,
            Some(pb::data_blob_key::Key::Generic("cross-node-blob".into()))
        );

        let mut get = PreservedMessage::from_message(&pb::GetDataBlobRequest {
            request_id: 92,
            participant_identity: identity.clone(),
            ..Default::default()
        });
        // The canonical key must find the same value as the extended key.
        get.replace_nested("key", Some(&resp_key));
        let mut root = PreservedMessage::from_message(&pb::SignalRequest {
            message: Some(pb::signal_request::Message::GetDataBlobRequest(
                Default::default(),
            )),
        });
        root.replace_nested("get_data_blob_request", Some(&get));
        assert!(remote.send(root.encode_to_vec()).await);
        let get_resp = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let raw = remote.incoming.recv().await.expect("get blob response");
                let resp = PreservedMessage::decode("livekit.SignalResponse", &raw).unwrap();
                if resp.nested("get_data_blob_response").is_some() {
                    break resp;
                }
            }
        })
        .await
        .unwrap();
        let typed: pb::SignalResponse = get_resp.project();
        let Some(pb::signal_response::Message::GetDataBlobResponse(gr)) = typed.message else {
            panic!("cross-node Blob get must succeed, got {typed:?}");
        };
        assert_eq!(gr.request_id, 92);
        let resp_blob = get_resp
            .nested("get_data_blob_response")
            .unwrap()
            .nested("blob")
            .unwrap();
        assert!(resp_blob.unknown_wire().is_empty());
        assert_eq!(
            resp_blob.project::<pb::DataBlob>().contents,
            vec![0, 255, 1]
        );
        assert!(resp_blob.nested("key").unwrap().unknown_wire().is_empty());
    }
    // These live signal observations precede the helper's genuine public
    // RemoveParticipant, which intentionally retires this exact owner.
    super::signal_activity_tests::remote_owner_activity(
        &states[0],
        &states[1],
        &mut remote,
        &room,
        &identity,
    )
    .await;
    crate::worker_services::cluster_rooms_tests::remote_consumers(
        &states[0],
        &states[1],
        endpoint.clone(),
        &room,
        &identity,
    )
    .await;
    remote.close().await;
    if !fail_initial_store {
        verify_relay_resume_inventory(&states[0], &states[1], &room).await;
    }
    controls[0]
        .delete_room(pb::DeleteRoomRequest { room: room.clone() })
        .await
        .unwrap();
    for state in &states {
        state.shutdown_cluster_signal().await;
    }
    // Stop the actual producer before auditing authority: a still-running
    // heartbeat could mask an illicit HDEL or overwrite by the component.
    stop.cancel();
    refreshing.await.unwrap();
    let mut rows = Vec::new();
    for node in &nodes {
        rows.push(registry.get_node(&node.id()).await.unwrap().encode());
    }
    for control in &controls {
        control.shutdown().await.unwrap();
    }
    for (node, raw) in nodes.iter().zip(rows) {
        assert_eq!(
            registry.get_node(&node.id()).await.unwrap().encode(),
            raw,
            "managed room authority cannot write/delete producer node records"
        );
    }
    for node in &nodes {
        registry.unregister_node(&node.id()).await.unwrap();
    }
    for net in nets {
        net.shutdown();
    }
}

#[test]
fn relay_preserves_nested_blob_schema_unknown_cohort() {
    let mut schema = pb::DataTrackSchemaId::default().encode_to_vec();
    schema.extend_from_slice(&[0xa0, 0x06, 7]);
    let schema = PreservedMessage::decode("livekit.DataTrackSchemaId", &schema).unwrap();
    let mut key = PreservedMessage::from_message(&pb::DataBlobKey {
        key: Some(pb::data_blob_key::Key::SchemaId(Default::default())),
    });
    key.replace_nested("schema_id", Some(&schema));
    let mut request = PreservedMessage::from_message(&pb::GetDataBlobRequest {
        request_id: 1,
        key: Some(Default::default()),
        ..Default::default()
    });
    request.replace_nested("key", Some(&key));
    let mut root = PreservedMessage::from_message(&pb::SignalRequest {
        message: Some(pb::signal_request::Message::GetDataBlobRequest(
            Default::default(),
        )),
    });
    root.replace_nested("get_data_blob_request", Some(&request));
    let batch = codec::request_batch(0, false, &[root.encode_to_vec()]).unwrap();
    let mut seq = 0;
    let raw = codec::read_batch("rpc.RelaySignalRequest", "requests", &batch, 0, &mut seq).unwrap();
    let root = PreservedMessage::decode("livekit.SignalRequest", &raw[0]).unwrap();
    let schema = root
        .nested("get_data_blob_request")
        .unwrap()
        .nested("key")
        .unwrap()
        .nested("schema_id")
        .unwrap();
    assert_eq!(schema.unknown_wire(), &[0xa0, 0x06, 7]);
}

#[tokio::test]
#[ignore = "requires LIVEKIT_TEST_REDIS_URL externally owned fixture"]
async fn real_redis_two_node_remote_join_signal_and_single_node_authority() {
    let url = std::env::var("LIVEKIT_TEST_REDIS_URL").expect("external isolated Redis URL");
    let info = redis::Client::open(url.as_str())
        .unwrap()
        .get_connection_info()
        .clone();
    two_node_remote_join_case(crate::redis_endpoint::RedisEndpoint::simple(info), false).await;
}
#[tokio::test]
#[ignore = "requires LIVEKIT_TEST_REDIS_CLUSTER_NODES comma-separated externally owned fixtures"]
async fn real_redis_cluster_two_node_remote_join_signal_and_single_node_authority() {
    let nodes = std::env::var("LIVEKIT_TEST_REDIS_CLUSTER_NODES")
        .expect("comma-separated Cluster seed URLs");
    let infos = nodes
        .split(',')
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .map(|url| {
            redis::Client::open(url)
                .unwrap()
                .get_connection_info()
                .clone()
        })
        .collect();
    two_node_remote_join_case(
        crate::redis_endpoint::RedisEndpoint::cluster(infos, 8),
        false,
    )
    .await;
}

#[tokio::test]
#[ignore = "requires LIVEKIT_TEST_REDIS_URL externally owned fixture"]
async fn real_redis_initial_participant_store_error_still_starts_request_pump() {
    let url = std::env::var("LIVEKIT_TEST_REDIS_URL").expect("external isolated Redis URL");
    let info = redis::Client::open(url.as_str())
        .unwrap()
        .get_connection_info()
        .clone();
    two_node_remote_join_case(crate::redis_endpoint::RedisEndpoint::simple(info), true).await;
}
#[tokio::test]
#[ignore = "requires LIVEKIT_TEST_REDIS_CLUSTER_NODES externally owned fixtures"]
async fn real_redis_cluster_initial_participant_store_error_still_starts_request_pump() {
    let infos = std::env::var("LIVEKIT_TEST_REDIS_CLUSTER_NODES")
        .unwrap()
        .split(',')
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .map(|url| {
            redis::Client::open(url)
                .unwrap()
                .get_connection_info()
                .clone()
        })
        .collect();
    two_node_remote_join_case(
        crate::redis_endpoint::RedisEndpoint::cluster(infos, 8),
        true,
    )
    .await;
}

#[test]
fn start_session_preserves_the_exact_resume_pong() {
    for stamp in [0, -1, 1_700_000_000_123, i64::MAX] {
        let mut params = join("carry-room", "participant");
        params.last_pong_timestamp = stamp;
        let start = codec::start_session(&params, vec![]).unwrap();
        assert_eq!(start.last_pong_timestamp, stamp);
        let restored = codec::join_params(&start).unwrap();
        assert_eq!(restored.last_pong_timestamp, stamp);
        assert_eq!(restored.last_pong_age().is_some(), stamp > 0);
    }
}

async fn verify_relay_resume_inventory(edge: &AppState, owner: &AppState, room: &str) {
    use crate::token_revocation::{RevocationOutcome, check};
    let signal = edge.cluster_signal.as_ref().unwrap();
    let identity = rtc_core::ids::new_sid("resume_");
    // An unversioned JS client suppresses ReconnectResponse. Use a profile
    // that receives it so a missing original session cannot pass this check.
    let mut params = join(room, &identity);
    params.client.version = "1.6.3".into();
    params.capabilities = crate::profile::capabilities(&params.client);
    let now = rtc_core::util::unix_s();
    let old = edge
        .tokens
        .refresh_token_at(&params.grants, None, now - 120)
        .unwrap();
    let old = crate::auth::verify_token(&edge.keys, &old, now as f64).unwrap();
    params.grants = old.grants.clone();
    let SignalConnection::Remote(mut initial) = signal
        .connect_attempts(params.clone(), 1, true, |params| {
            let mut start = codec::start_session(params, vec![])?;
            // Modern relay senders can omit the legacy room_name.
            start.room_name.clear();
            Ok(start)
        })
        .await
        .unwrap()
    else {
        panic!("expected remote owner")
    };
    let first = tokio::time::timeout(Duration::from_secs(3), initial.incoming.recv())
        .await
        .expect("owner must admit against CreateRoom.name")
        .expect("missing initial join");
    let Some(pb::signal_response::Message::Join(joined)) =
        pb::SignalResponse::decode(first.as_slice())
            .unwrap()
            .message
    else {
        panic!("missing initial join")
    };
    // Change permissions through the edge. The owner signs the replacement
    // and must see the edge's revocation through its own Redis connection.
    let mut admin = params.grants.clone();
    admin.video.room_admin = true;
    let admin = edge.tokens.refresh_token(&admin).unwrap();
    let admin = crate::auth::verify_token(&edge.keys, &admin, now as f64).unwrap();
    let update = pb::UpdateParticipantRequest {
        room: room.into(),
        identity: identity.clone(),
        permission: Some(pb::ParticipantPermission {
            can_publish: false,
            can_subscribe: true,
            ..Default::default()
        }),
        ..Default::default()
    };
    crate::twirp::room_service::call(
        edge,
        Some(&admin),
        "UpdateParticipant",
        crate::twirp::codec::Codec::Protobuf,
        &update.encode_to_vec(),
    )
    .await
    .unwrap();
    assert!(matches!(
        check(&owner.revocations, &old).await,
        RevocationOutcome::Revoked
    ));
    let renewed = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(raw) = initial.incoming.recv().await {
            if let Some(pb::signal_response::Message::RefreshToken(jwt)) =
                pb::SignalResponse::decode(raw.as_slice()).unwrap().message
            {
                let token =
                    crate::auth::verify_token(&edge.keys, &jwt, rtc_core::util::unix_s() as f64)
                        .unwrap();
                if token.grants.video.can_publish == Some(false) {
                    return token;
                }
            }
        }
        panic!("owner closed before refreshing permissions")
    })
    .await
    .expect("permission refresh from owner");
    assert_eq!(renewed.grants.identity, identity);
    assert_eq!(renewed.grants.video.can_subscribe, Some(true));
    assert!(matches!(
        check(&edge.revocations, &renewed).await,
        RevocationOutcome::Allowed
    ));
    params.grants = renewed.grants;
    params.reconnect = true;
    params.participant_sid = Some(rtc_core::ids::ParticipantSid(
        joined.participant.unwrap().sid,
    ));
    let SignalConnection::Remote(mut resumed) = signal
        .connect_attempts(params, 1, true, |params| {
            let mut start = codec::start_session(params, vec![])?;
            start.sync_state = Some(pb::SyncState {
                publish_data_tracks: vec![pb::PublishDataTrackResponse { info: None }],
                ..Default::default()
            });
            Ok(start)
        })
        .await
        .unwrap()
    else {
        panic!("expected remote resume")
    };
    let leave = tokio::time::timeout(Duration::from_secs(3), async {
        let mut reconnected = false;
        while let Some(raw) = resumed.incoming.recv().await {
            match pb::SignalResponse::decode(raw.as_slice()).unwrap().message {
                Some(pb::signal_response::Message::Reconnect(_)) => reconnected = true,
                Some(pb::signal_response::Message::Leave(leave)) => {
                    assert!(
                        reconnected,
                        "must resume an existing session before rejecting inventory"
                    );
                    return leave;
                }
                _ => {}
            }
        }
        panic!("resume closed without Leave")
    })
    .await
    .expect("invalid publication inventory must force a full reconnect");
    assert_eq!(leave.reason, pb::DisconnectReason::StateMismatch as i32);
    assert_eq!(leave.action, pb::leave_request::Action::Reconnect as i32);
    resumed.close().await;
    initial.close().await;
}

#[test]
fn start_session_uses_legacy_room_only_without_a_create_request() {
    let mut start = codec::start_session(&join("owner-room", "alice"), vec![]).unwrap();
    start.room_name = "legacy".into();
    assert_eq!(codec::join_params(&start).unwrap().room.name.0, "owner-room");
    start.create_room.as_mut().unwrap().name.clear();
    assert_eq!(codec::join_params(&start).unwrap().room.name.0, "");
    start.create_room = None;
    assert_eq!(codec::join_params(&start).unwrap().room.name.0, "legacy");
}

#[test]
fn start_session_accepts_nil_grants_for_room_creation_only() {
    let mut start = pb::StartSession {
        room_name: "room-only".into(),
        grants_json: "null".into(),
        ..Default::default()
    };
    let params = codec::join_params(&start).unwrap();
    assert_eq!(params.room.name.0, "room-only");
    assert!(params.identity.0.is_empty());
    assert!(!params.grants.video.room_join);
    start.identity = "participant".into();
    assert!(codec::join_params(&start).is_err());
}

async fn rejected_preset_response(state: &AppState, room: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let token = crate::auth::jwt::tests::make_token(
        r#"{"alg":"HS256"}"#,
        &serde_json::json!({
            "iss":"devkey", "sub":"subscriber", "exp":99999999999_u64,
            "video":{"roomJoin":true, "room":room}, "roomPreset":"missing"
        }).to_string(),
        "secret",
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = crate::http::router(state.clone());
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        ).await.unwrap();
    });
    let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
    let request = format!(
        "GET /rtc?protocol=15 HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\nConnection: Upgrade, close\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
    );
    socket.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    let result = tokio::time::timeout(Duration::from_secs(8), socket.read_to_string(&mut response)).await;
    server.abort();
    let _ = server.await;
    result.unwrap().unwrap();
    response
}

#[tokio::test]
async fn start_session_standalone_preset_rejection_closes_before_upgrade() {
    let (state, net) = crate::test_support::state().await;
    let response = rejected_preset_response(&state, "no-preset").await;
    assert!(response.starts_with("HTTP/1.1 500 "), "{response}");
    assert!(response.ends_with("\r\n\r\nconnection closed by media"), "{response}");
    state.manager.close_all().await;
    state.agents.shutdown().await;
    net.shutdown_and_wait().await;
}
