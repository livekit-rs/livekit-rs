use super::*;
fn claim(server: &str, affinity: f32) -> pb::ClaimRequest {
    pb::ClaimRequest {
        server_id: server.into(),
        affinity,
        ..Default::default()
    }
}

#[test]
fn selection_preserves_best_bid_minimum_early_error_and_empty_outcomes() {
    let mut state = SelectionState::default();
    let options = SelectionOptions {
        minimum_affinity: 0.5,
        ..Default::default()
    };
    assert!(state.claim(claim("low", 0.1), options).is_none());
    assert!(state.claim(claim("best", 0.9), options).is_none());
    assert!(state.claim(claim("less", 0.7), options).is_none());
    state.remote_error = Some(RpcError::new("invalid_argument", "early but outbid"));
    assert_eq!(state.finish().unwrap().server, "best");
    let mut state = SelectionState::default();
    state.claim(claim("low", 0.1), options);
    assert_eq!(
        state.finish().err().unwrap().message,
        "no servers available (received 1 responses)"
    );
    assert_eq!(
        SelectionState::default().finish().err().unwrap().message,
        "no response from servers"
    );
    let state = SelectionState {
        remote_error: Some(RpcError::new("not_found", "missing")),
        ..Default::default()
    };
    assert_eq!(state.finish().err().unwrap().code, "not_found");
}

#[test]
fn selection_max_first_and_zero_affinity_match_fixed_go() {
    let mut state = SelectionState::default();
    let picked = state
        .claim(
            claim("max", 1.0),
            SelectionOptions {
                maximum_affinity: 1.0,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(picked.server, "max");
    let picked = SelectionState::default()
        .claim(
            claim("first", 0.01),
            SelectionOptions {
                accept_first: true,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(picked.server, "first");
    let mut state = SelectionState::default();
    state.claim(claim("zero", 0.0), SelectionOptions::default());
    assert_eq!(state.finish().err().unwrap().code, "unavailable");
}

#[tokio::test]
async fn cancellation_observes_both_existing_and_later_notifications() {
    let cancel = Cancellation::default();
    cancel.cancel();
    tokio::time::timeout(Duration::from_millis(100), cancel.cancelled())
        .await
        .unwrap();
    let cancel = Cancellation::default();
    let copy = cancel.clone();
    let waiting = tokio::spawn(async move {
        copy.cancelled().await;
    });
    cancel.cancel();
    tokio::time::timeout(Duration::from_millis(100), waiting)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn pending_and_claim_guards_release_real_registry_entries_on_drop() {
    let pending = Arc::new(Mutex::new(HashSet::from(["pending".into()])));
    let guard = PendingGuard {
        pending: pending.clone(),
        id: "pending".into(),
    };
    drop(guard);
    assert!(pending.lock().unwrap().is_empty());
    let (tx, _) = oneshot::channel();
    let claims = Arc::new(Mutex::new(HashMap::from([("claim".into(), tx)])));
    let guard = ClaimGuard {
        claims: claims.clone(),
        id: "claim".into(),
    };
    drop(guard);
    assert!(claims.lock().unwrap().is_empty());
}

#[test]
fn remote_equal_code_and_text_cannot_impersonate_local_no_response_or_retry_origin() {
    let local = SelectionState::default().finish().err().unwrap();
    let details = vec![pbjson_types::Any {
        type_url: "fixture.invalid/Detail".into(),
        value: vec![8, 7].into(),
    }];
    let remote = RpcError::remote(pb::Response {
        code: local.code.clone(),
        error: local.message.clone(),
        error_details: details.clone(),
        ..Default::default()
    });
    assert_eq!(local.code, remote.code);
    assert_eq!(local.message, remote.message);
    assert!(local.is_local_no_response());
    assert!(!local.is_remote());
    assert!(remote.is_remote());
    assert!(!remote.is_local_no_response());
    assert_eq!(remote.details, details);
    let application = RpcError::new(&local.code, local.message.clone());
    assert_eq!(application.origin, RpcErrorOrigin::Application);
    assert!(!application.is_local_no_response());
    // A caller's local-no-responder retry branch must inspect provenance, not
    // matching an untrusted worker's identical wire text and status code.
    let retry_no_responder = |error: &RpcError| error.is_local_no_response();
    assert!(retry_no_responder(&local));
    assert!(!retry_no_responder(&remote));
    assert!(!retry_no_responder(&application));
    let state = SelectionState {
        remote_error: Some(remote.clone()),
        ..Default::default()
    };
    assert_eq!(state.finish().err().unwrap(), remote);
}

#[test]
fn local_lifecycle_and_transport_origins_preserve_existing_wire_codes_and_text() {
    for (error, origin, code, text) in [
        (
            RpcError::canceled(),
            RpcErrorOrigin::Canceled,
            "canceled",
            "request canceled",
        ),
        (
            RpcError::closed(),
            RpcErrorOrigin::Closed,
            "canceled",
            "client is closed",
        ),
        (
            RpcError::timed_out(),
            RpcErrorOrigin::Deadline,
            "deadline_exceeded",
            "request timed out",
        ),
        (
            RpcError::from(TransportError::Disconnected),
            RpcErrorOrigin::Transport,
            "unavailable",
            "Redis subscription disconnected",
        ),
    ] {
        assert_eq!(error.origin, origin);
        assert_eq!(error.code, code);
        assert_eq!(error.message, text);
        let remote = RpcError::remote(pb::Response {
            code: error.code.clone(),
            error: error.message.clone(),
            ..Default::default()
        });
        assert!(remote.is_remote());
        assert!(!remote.is_local_no_response());
        assert!(!remote.is_transport());
        assert_eq!(error.is_transport(), origin == RpcErrorOrigin::Transport);
        assert_eq!(error.details, remote.details);
    }
    // psrpc `MalformedResponse` (errors.go:285-287) is a coded application fault:
    // its code is neither DeadlineExceeded nor Unavailable, so
    // middleware.isTimeout (pkg/middleware/retry.go:79-86) ends the attempt loop
    // and the transport classifiers must not claim it either.
    let malformed = RpcError::malformed_response("invalid response envelope");
    assert_eq!(malformed.code, "malformed_result");
    assert_eq!(malformed.origin, RpcErrorOrigin::Application);
    assert!(!malformed.is_transport());
}

#[test]
fn actual_raw_request_projection_retains_noncanonical_unknown_and_known_number_wrong_wire() {
    let mut raw = lk_protocol::livekit::SipInboundTrunkInfo {
        name: "actual-known-value".into(),
        ..Default::default()
    }
    .encode_to_vec();
    raw.extend([0xa0, 6, 0x81, 0]);
    raw.extend([0x10, 7]);
    let decode: RequestDecoder<lk_protocol::livekit::SipInboundTrunkInfo> = Arc::new(|raw| {
        lk_protocol::wire::decode(raw)
            .map_err(|error| RpcError::new("malformed_request", error.to_string()))
    });
    let actual = decode_request(raw.clone(), &decode).unwrap();
    assert_eq!(actual.raw.as_ref(), raw);
    assert_eq!(actual.message.name, "actual-known-value");
    // Known projection intentionally cannot recreate the received unknown wire.
    assert_ne!(actual.message.encode_to_vec(), raw);
    let clone = actual.clone();
    assert!(Arc::ptr_eq(&actual.raw, &clone.raw));
    drop(actual);
    assert_eq!(Arc::strong_count(&clone.raw), 1);
    assert_eq!(clone.raw.as_ref(), raw);
}

#[test]
fn actual_response_wire_survives_typed_projection_and_rejects_stale_known_fields() {
    type Response = lk_protocol::livekit::SipInboundTrunkInfo;
    let mut raw = Response {
        name: "latest".into(),
        ..Default::default()
    }
    .encode_to_vec();
    raw.extend([0xb0, 6, 3, 0xa0, 6, 0x81, 0, 0x10, 7]);
    let actual: RawResponse<Response> = decode_response(raw.clone(), |raw| {
        lk_protocol::wire::decode(raw)
            .map_err(|error| RpcError::malformed_response(error.to_string()))
    })
    .unwrap();
    assert_eq!(actual.raw, raw);
    assert_eq!(actual.message.name, "latest");
    assert_eq!(encode_raw_response(actual.clone()).unwrap(), raw);
    let mut stale = actual;
    stale.message.name = "stale".into();
    let error = encode_raw_response(stale).unwrap_err();
    assert_eq!(error.origin, RpcErrorOrigin::Application);
    assert_eq!(error.code, "internal");
    assert_eq!(error.message, "raw response and typed projection disagree");
}

#[test]
fn preserved_outbound_request_validates_known_values_without_reencoding_unknown_children() {
    type Request = lk_protocol::livekit::SipInboundTrunkInfo;
    let mut raw = Request {
        name: "current".into(),
        ..Default::default()
    }
    .encode_to_vec();
    raw.extend([0xb0, 6, 3, 0xa0, 6, 0x81, 0, 0x10, 7]);
    let typed: Request = lk_protocol::wire::decode(&raw).unwrap();
    let mut request = RawRequest {
        message: typed,
        raw: raw.clone().into(),
    };
    validate_raw_request(&request).unwrap();
    assert_eq!(request.raw.as_ref(), raw);
    request.message.name = "stale".into();
    let error = validate_raw_request(&request).unwrap_err();
    assert_eq!(error.code, "invalid_argument");
    assert_eq!(error.origin, RpcErrorOrigin::Application);
    assert_eq!(error.message, "raw request and typed projection disagree");
    assert_eq!(request.raw.as_ref(), raw);
}

#[test]
fn local_application_metadata_never_becomes_peer_metadata() {
    let error = RpcError::new("invalid_argument", "metadata size exceeds limits")
        .with_application_metadata("argument", "max");
    assert_eq!(
        error
            .application_metadata
            .get("argument")
            .map(String::as_str),
        Some("max")
    );
    assert_eq!(error.origin, RpcErrorOrigin::Application);
    let peer = RpcError::remote(pb::Response {
        code: error.code.clone(),
        error: error.message.clone(),
        error_details: error.details.clone(),
        ..Default::default()
    });
    assert!(peer.application_metadata.is_empty());
    assert_eq!(peer.code, error.code);
    assert_eq!(peer.message, error.message);
    assert_eq!(peer.origin, RpcErrorOrigin::Remote);
}

/// An explicit dedicated Redis fixture is required; ordinary unit tests never
/// start external services. The coordinator runs this against a private broker.
#[tokio::test]
#[ignore = "requires dedicated IO_RPC_TEST_REDIS_URL Redis broker"]
async fn actual_redis_shutdown_drains_held_handler_while_close_kills() {
    use super::super::redis_transport::TransportLimits;
    let url = std::env::var("IO_RPC_TEST_REDIS_URL").expect("dedicated broker URL");
    let bus = RedisTransport::connect(
        &url,
        TransportLimits {
            wire: wire::WireLimits {
                encoded_bytes: 1024 * 1024,
                decompressed_bytes: 1024 * 1024,
            },
            compression: wire::CompressionPolicy::default(),
            inbox_messages: 64,
            subscriptions: 32,
            commands: 16,
            io_timeout: Duration::from_secs(2),
        },
    )
    .await
    .unwrap();
    for kill in [false, true] {
        let spec = MethodSpec {
            service: "HeldShutdownFixture".into(),
            method: "Call".into(),
            topics: vec![rtc_core::ids::new_sid("run_")],
            require_claim: true,
            queue: false,
        };
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let server = RpcServer::register::<String, String, _, _>(
            bus.clone(),
            spec.clone(),
            ServerLimits {
                concurrent: 1,
                max_request_duration: Duration::from_secs(5),
                allow_skip_claim: false,
            },
            {
                let started = started.clone();
                let release = release.clone();
                let completed = completed.clone();
                move |_, value| {
                    let started = started.clone();
                    let release = release.clone();
                    let completed = completed.clone();
                    async move {
                        started.notify_one();
                        release.notified().await;
                        completed.store(true, std::sync::atomic::Ordering::SeqCst);
                        Ok(value)
                    }
                }
            },
            None,
        )
        .await
        .unwrap();
        let client = Arc::new(RpcClient::new(bus.clone(), 2).unwrap());
        let call = tokio::spawn({
            let client = client.clone();
            async move {
                let mut options = CallOptions::new(Duration::from_secs(2));
                options.selection.accept_first = true;
                client
                    .unary::<String, String>(&spec, &"actual held request".to_owned(), options)
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(3), started.notified())
            .await
            .unwrap();
        if kill {
            tokio::time::timeout(Duration::from_secs(1), server.close())
                .await
                .unwrap();
            assert!(!completed.load(std::sync::atomic::Ordering::SeqCst));
            client.close();
            assert!(call.await.unwrap().is_err());
        } else {
            let mut shutdown = tokio::spawn(server.shutdown());
            assert!(
                tokio::time::timeout(Duration::from_millis(20), &mut shutdown)
                    .await
                    .is_err()
            );
            release.notify_one();
            assert_eq!(call.await.unwrap().unwrap(), "actual held request");
            tokio::time::timeout(Duration::from_secs(1), shutdown)
                .await
                .unwrap()
                .unwrap();
            assert!(completed.load(std::sync::atomic::Ordering::SeqCst));
        }
    }
}

#[test]
fn inherited_absolute_expiry_is_never_extended_by_clock_conversion() {
    let now = Instant::now();
    let original = 10_000_000_000i64;
    // Exact deterministic reproduction of positive wall/mono conversion drift.
    assert_eq!(
        wire_expiry_ns(
            now,
            9_000_000_001,
            now + Duration::from_secs(1),
            Some(original)
        ),
        original
    );
    // A shorter child timeout still wins; a past inherited expiry stays past.
    assert_eq!(
        wire_expiry_ns(
            now,
            9_000_000_000,
            now + Duration::from_millis(500),
            Some(original)
        ),
        9_500_000_000
    );
    assert_eq!(
        wire_expiry_ns(
            now,
            original,
            now + Duration::from_secs(1),
            Some(original - 1)
        ),
        original - 1
    );
    assert_eq!(
        wire_expiry_ns(now, 9_000_000_000, now + Duration::from_secs(1), None),
        original
    );
}

#[test]
fn inherited_selected_deadline_uses_original_wire_value_across_retry_clock_samples() {
    let now = Instant::now();
    let parent_deadline = now + Duration::from_secs(1);
    let parent_expiry = 10_000_000_000;
    for jitter in [-200, -1, 0, 1, 200] {
        assert_eq!(
            call_expiry_ns(
                now,
                9_000_000_000 + jitter,
                now + Duration::from_secs(2),
                Some(parent_deadline),
                Some(parent_expiry)
            ),
            parent_expiry
        );
    }
    // A truly shorter child timeout must still win, not gain its parent's time.
    assert_eq!(
        call_expiry_ns(
            now,
            9_000_000_000,
            now + Duration::from_millis(500),
            Some(parent_deadline),
            Some(parent_expiry)
        ),
        9_500_000_000
    );
    // A raw upper bound without a paired monotonic deadline remains a cap.
    assert_eq!(
        call_expiry_ns(
            now,
            9_000_000_001,
            now + Duration::from_secs(1),
            None,
            Some(parent_expiry)
        ),
        parent_expiry
    );
    // Already expired inherited context is never converted back into a future.
    assert_eq!(
        call_expiry_ns(
            now,
            9_000_000_000,
            now + Duration::from_secs(1),
            Some(now),
            Some(8_999_999_999)
        ),
        8_999_999_999
    );
}

#[test]
fn caller_monotonic_deadline_without_wire_cap_still_limits_published_expiry() {
    let now = Instant::now();
    let wall = 9_000_000_000;
    let timeout = now + Duration::from_secs(1);
    assert_eq!(
        call_expiry_ns(
            now,
            wall,
            timeout,
            Some(now + Duration::from_millis(100)),
            None
        ),
        9_100_000_000
    );
    assert_eq!(
        call_expiry_ns(now, wall, timeout, Some(now + Duration::from_secs(2)), None),
        10_000_000_000
    );
    assert_eq!(
        call_expiry_ns(now, wall, timeout, None, None),
        10_000_000_000
    );
    assert_eq!(call_expiry_ns(now, wall, timeout, Some(now), None), wall);
}

/// Source keeps two different bounds on a unary call: the caller's context covers
/// subscribing and publishing, and the method timer is only created once `Publish`
/// returns (psrpc `pkg/client/rpc.go:136-141`). Standing the first one down at that
/// instant is what stops the client's own timeout from landing on the expiry it
/// advertised, which is the race a recorder answering at its deadline can win.
#[tokio::test]
async fn pre_publish_bound_stands_down_once_publish_returns() {
    let (published, waiting) = oneshot::channel::<()>();
    let bound = tokio::spawn(setup_bound(
        Instant::now() + Duration::from_millis(20),
        waiting,
        Cancellation::default(),
    ));
    published.send(()).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(300), bound).await.is_err(),
        "a bound taken before Publish must not fire once the request is on the wire"
    );
}

#[tokio::test]
async fn pre_publish_bound_holds_a_call_that_never_reaches_publish() {
    let (published, waiting) = oneshot::channel::<()>();
    let started = Instant::now();
    let bound = tokio::spawn(setup_bound(
        started + Duration::from_millis(20), waiting, Cancellation::default(),
    ));
    tokio::time::timeout(Duration::from_secs(2), bound)
        .await
        .expect("a stuck subscription cannot leave the caller unbounded")
        .unwrap();
    assert!(started.elapsed() >= Duration::from_millis(20));
    drop(published);
}

/// The non-local branch dials a real broker, so this is a dedicated-fixture test like
/// the one above it: `is_local()` is a variant tag on `RpcBus`, and no in-process
/// transport reaches the stamping under test.
#[tokio::test]
#[ignore = "requires dedicated IO_RPC_TEST_REDIS_URL Redis broker"]
async fn actual_redis_attempt_advertises_the_whole_configured_timeout() {
    use super::super::redis_transport::TransportLimits;
    let url = std::env::var("IO_RPC_TEST_REDIS_URL").expect("dedicated broker URL");
    let limits = TransportLimits {
        wire: wire::WireLimits {
            encoded_bytes: 1024 * 1024,
            decompressed_bytes: 1024 * 1024,
        },
        compression: wire::CompressionPolicy::default(),
        inbox_messages: 64,
        subscriptions: 32,
        commands: 16,
        io_timeout: Duration::from_secs(2),
    };
    let transport = RedisTransport::connect(&url, limits).await.unwrap();
    let bus = RpcBus::from(transport.clone());
    let spec = MethodSpec {
        service: "AttemptStampingFixture".into(),
        method: "Call".into(),
        topics: vec![rtc_core::ids::new_sid("run_")],
        require_claim: false,
        queue: false,
    };
    let client = Arc::new(RpcClient::new(transport.clone(), 2).unwrap());
    let timeout = Duration::from_millis(750);
    let started = Instant::now();
    let request_channel = spec.request_channel();
    let call = tokio::spawn({
        let client = client.clone();
        async move {
            let options = CallOptions::new(timeout);
            client
                .unary::<String, String>(&spec, &"nobody answers".to_owned(), options)
                .await
        }
    });
    let mut observer = bus
        .subscribe::<pb::Request>(&request_channel, false)
        .await
        .unwrap();
    let raw = tokio::time::timeout(Duration::from_secs(2), observer.recv())
        .await
        .unwrap()
        .unwrap();
    let request = wire::decode::<pb::Request>(&raw, limits.wire).unwrap().message;
    // One stamp feeds both fields, so the handler is given the timeout the policy
    // asked for. Stamping SentAt again at publish shortens every attempt by however
    // long the client's own publish took, and that deficit is the whole margin the
    // caller had left between the expiry it advertised and its own timeout.
    assert_eq!(
        request.expiry - request.sent_at,
        timeout.as_nanos() as i64,
        "published wire pair must carry the configured timeout, not that timeout minus the publish"
    );
    let error = call.await.unwrap().unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.message.as_str()),
        ("deadline_exceeded", "request timed out"),
        "an unanswered attempt ends on the caller's own bound, which now sits past the advertised expiry"
    );
    assert!(started.elapsed() >= timeout);
    client.close();
}

#[test]
fn selection_only_starts_positive_timers_on_eligible_bids() {
    let limit = Instant::now() + Duration::from_secs(60);
    let mut opts = SelectionOptions {
        minimum_affinity: 0.5,
        affinity_timeout: Some(Duration::ZERO),
        short_circuit_timeout: Some(Duration::ZERO),
        ..Default::default()
    };
    assert_eq!(opts.deadline(limit), limit);
    let mut state = SelectionState::default();
    state.claim(claim("eligible", 0.5), opts);
    assert_eq!(state.until(limit), limit);

    opts.short_circuit_timeout = Some(Duration::from_secs(1));
    let mut state = SelectionState::default();
    state.claim(claim("low", 0.25), opts);
    assert_eq!(state.until(limit), limit);
    state.claim(claim("first", 0.6), opts);
    let first = state.until(limit);
    assert!(first < limit);
    state.claim(claim("better", 0.9), opts);
    assert_eq!(state.until(limit), first);
    assert_eq!(state.finish().unwrap().server, "better");
}

#[tokio::test]
#[ignore = "requires dedicated IO_RPC_TEST_REDIS_URL Redis broker"]
async fn actual_redis_egress_selection_retains_worker_error_on_cancel() {
    use super::super::redis_transport::TransportLimits;
    let url = std::env::var("IO_RPC_TEST_REDIS_URL").expect("dedicated broker URL");
    let limits = TransportLimits {
        wire: wire::WireLimits {
            encoded_bytes: 1024 * 1024,
            decompressed_bytes: 1024 * 1024,
        },
        compression: wire::CompressionPolicy::default(),
        inbox_messages: 64,
        subscriptions: 32,
        commands: 16,
        io_timeout: Duration::from_secs(2),
    };
    let transport = RedisTransport::connect(&url, limits).await.unwrap();
    let bus = RpcBus::from(transport.clone());
    let spec = MethodSpec {
        service: "EgressInternal".into(),
        method: "StartEgress".into(),
        topics: vec![rtc_core::ids::new_sid("run_")],
        require_claim: true,
        queue: false,
    };
    let mut observer = bus.subscribe::<pb::Request>(&spec.request_channel(), false).await.unwrap();
    let client = RpcClient::new(transport, 2).unwrap();
    let mut options = CallOptions::new(Duration::from_secs(5));
    options.selection.maximum_affinity = 1.0;
    let cancel = options.cancel.clone();
    let worker = async {
        let bytes = observer.recv().await.unwrap();
        let req = bus.decode::<pb::Request>(&bytes).unwrap().message;
        bus.publish(&channels::response(&spec.service, &req.client_id), &pb::Response {
            request_id: req.request_id,
            code: "invalid_argument".into(),
            error: "invalid recording output".into(),
            ..Default::default()
        }).await.unwrap();
        // Give the local broker time to deliver the held error before cancellation.
        tokio::time::sleep(Duration::from_millis(100)).await;
        cancel.cancel();
    };
    let body = String::new();
    let (result, ()) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(client.unary::<String, String>(&spec, &body, options), worker)
    }).await.unwrap();
    let error = result.unwrap_err();
    assert_eq!(error.code, "invalid_argument");
    assert_eq!(error.message, "invalid recording output");
    client.close_and_wait().await;
}
