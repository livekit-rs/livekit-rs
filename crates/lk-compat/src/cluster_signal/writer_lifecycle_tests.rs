//! Actual process-local PSRPC streams and current-thread runtime liveness.
use super::*;
use crate::service_bus::{
    local_transport::LocalTransport,
    redis_transport::TransportLimits,
    wire::{CompressionPolicy, WireLimits},
};

#[test]
fn relay_snapshot_leaves_refilled_slots_for_the_next_send() {
    let (tx, mut rx) = mpsc::channel(2);
    tx.try_send(vec![1]).unwrap();
    tx.try_send(vec![2]).unwrap();
    {
        let mut snapshot = queued_signals(&mut rx);
        assert_eq!(snapshot.next(), Some(vec![1]));
        tx.try_send(vec![3]).unwrap();
        drop(tx);
        assert_eq!(snapshot.next(), Some(vec![2]));
        assert_eq!(snapshot.next(), None);
    }
    assert!(rx.is_closed());
    assert_eq!(queued_signals(&mut rx).collect::<Vec<_>>(), [vec![3]]);
    assert!(rx.is_empty());
}

fn relay_config() -> RelayConfig {
    RelayConfig {
        retry_timeout: Duration::from_secs(10),
        min_retry_interval: Duration::from_millis(20),
        max_retry_interval: Duration::from_millis(80),
        stream_buffer_size: 4,
        connect_attempts: 1,
    }
}
async fn pair() -> (
    RpcStream<rpc::RelaySignalResponse, rpc::RelaySignalRequest>,
    RpcStream<rpc::RelaySignalRequest, rpc::RelaySignalResponse>,
    stream::StreamListener<rpc::RelaySignalResponse, rpc::RelaySignalRequest>,
) {
    let bus: crate::service_bus::rpc_transport::RpcBus = LocalTransport::new(TransportLimits {
        wire: WireLimits {
            encoded_bytes: 1 << 20,
            decompressed_bytes: 1 << 20,
        },
        compression: CompressionPolicy::default(),
        inbox_messages: 100,
        subscriptions: 100,
        commands: 100,
        io_timeout: Duration::from_secs(2),
    })
    .unwrap()
    .into();
    let method = MethodSpec {
        service: "WriterLifecycle".into(),
        method: "RelaySignal".into(),
        topics: vec![rtc_core::ids::new_sid("topic_")],
        require_claim: false,
        queue: false,
    };
    let config = StreamConfig {
        timeout: Duration::from_secs(2),
        channel_size: 1,
        max_streams: 8,
    };
    let mut listener =
        stream::register_stream::<rpc::RelaySignalResponse, rpc::RelaySignalRequest>(
            bus.clone(),
            method.clone(),
            config,
            None,
        )
        .await
        .unwrap();
    let opening = tokio::spawn(async move {
        stream::open_stream::<rpc::RelaySignalRequest, rpc::RelaySignalResponse>(
            bus,
            &method,
            config,
            CallOptions::new(Duration::from_secs(2)),
        )
        .await
        .unwrap()
    });
    let server = listener.accept().await.unwrap();
    let client = opening.await.unwrap();
    (server, client, listener)
}
#[tokio::test(flavor = "current_thread")]
async fn start_preserves_buffered_leave_when_peer_closes_before_ack() {
    let (mut owner, client, mut listener) = pair().await;
    let leave = pb::SignalResponse {
        message: Some(pb::signal_response::Message::Leave(Default::default())),
    };
    owner
        .send(&rpc::RelaySignalResponse {
            responses: vec![leave.clone()],
            close: true,
            ..Default::default()
        })
        .await
        .unwrap();
    owner.close(None).await.unwrap();
    client.closed_signal().cancelled().await;
    let mut session = start_remote(
        client,
        rpc::RelaySignalRequest::default(),
        relay_config(),
        Cancellation::default(),
    )
    .await
    .unwrap();
    assert_eq!(session.incoming.recv().await, Some(leave.encode_to_vec()));
    assert!(session.incoming.recv().await.is_none());
    assert!(!session.send(Vec::new()).await);
    session.close().await;
    listener.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn start_rejects_invalid_or_overflowing_terminal_responses() {
    let valid = pb::SignalResponse {
        message: Some(pb::signal_response::Message::Leave(Default::default())),
    };
    for (seq, responses) in [
        (1, vec![valid.clone()]),
        (0, vec![valid.clone(), pb::SignalResponse::default()]),
        (0, vec![valid; 201]),
    ] {
        let (mut owner, client, mut listener) = pair().await;
        owner
            .send(&rpc::RelaySignalResponse {
                seq,
                responses,
                close: true,
            })
            .await
            .unwrap();
        owner.close(None).await.unwrap();
        client.closed_signal().cancelled().await;
        assert!(
            start_remote(
                client,
                Default::default(),
                relay_config(),
                Cancellation::default()
            )
            .await
            .is_err()
        );
        listener.close().await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn exhausted_request_writer_closes_normally_only_while_draining() {
    for draining in [false, true] {
        let (mut owner, client, mut listener) = pair().await;
        client
            .send(&rpc::RelaySignalRequest::default())
            .await
            .unwrap();
        let (tx, rx) = mpsc::channel(1);
        tx.send(Vec::new()).await.unwrap();
        if draining {
            drop(tx);
        }
        let mut config = relay_config();
        config.retry_timeout = Duration::from_millis(1);
        let result =
            write_batches(client.sender(), rx, config, Cancellation::default(), false).await;
        if draining {
            result.unwrap();
        } else {
            let error = result.unwrap_err();
            assert_eq!(error.code, "unknown");
            assert_eq!(error.message, "signal write failed");
        }
        owner.close(None).await.unwrap();
        listener.close().await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn slow_controller_consumer_retains_only_the_admitted_response_prefix() {
    for count in [200, 201] {
        let (mut owner, client, mut listener) = pair().await;
        let responses: Vec<_> = (0..count)
            .map(|n| pb::SignalResponse {
                message: Some(pb::signal_response::Message::Pong(n)),
            })
            .collect();
        owner
            .send(&rpc::RelaySignalResponse {
                responses: responses.clone(),
                close: count == 200,
                ..Default::default()
            })
            .await
            .unwrap();
        // Let the transport ACK the batch before the application starts.
        // A peer close must not discard an already admitted terminal batch.
        if count == 200 {
            owner.close(None).await.unwrap();
            client.closed_signal().cancelled().await;
        }
        let mut session = remote_session(client, relay_config(), Cancellation::default());
        // The SDK has not read anything yet. Both EOF and overflow must
        // complete without waiting for an SDK read to free a channel slot.
        tokio::time::timeout(Duration::from_secs(2), async {
            while !session.incoming.is_closed() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        for expected in &responses[..200] {
            assert_eq!(
                session.incoming.recv().await,
                Some(expected.encode_to_vec())
            );
        }
        assert!(session.incoming.recv().await.is_none());
        if count == 201 {
            let leave = pb::SignalRequest {
                message: Some(pb::signal_request::Message::Leave(Default::default())),
            };
            assert!(session.send(leave.encode_to_vec()).await);
            session.begin_request_close();
            let batch = owner.recv().await.unwrap();
            assert_eq!(batch.message.requests, [leave]);
            assert!(batch.message.close);
        }
        session.close().await;
        let _ = owner.close(None).await;
        listener.close().await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn owner_reports_start_errors_before_hijack_and_drains_after_admission_failure() {
    let (mut state, net) = crate::test_support::state().await;
    state.room_control = None;
    for (first, expected) in [
        (None, "timeout waiting for start session"),
        (
            Some(rpc::RelaySignalRequest::default()),
            "expected start session message",
        ),
        (
            Some(rpc::RelaySignalRequest {
                start_session: Some(pb::StartSession::default()),
                ..Default::default()
            }),
            "failed to read participant from session: unexpected end of JSON input",
        ),
        (
            Some(rpc::RelaySignalRequest {
                start_session: Some(pb::StartSession {
                    grants_json: "{}".into(),
                    room_name: "rejected".into(),
                    identity: "participant".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            "",
        ),
    ] {
        let (owner, mut client, mut listener) = pair().await;
        let mut config = relay_config();
        if let Some(request) = first {
            client.send(&request).await.unwrap();
        } else {
            config.retry_timeout = Duration::from_millis(10);
        }
        let task = tokio::spawn(run_owner(
            state.clone(),
            owner,
            config,
            Cancellation::default(),
        ));
        if expected.is_empty() {
            let terminal = client.recv().await.unwrap().message;
            assert!(terminal.close && terminal.responses.is_empty());
            assert_eq!(terminal.seq, 0);
        }
        assert!(client.recv().await.is_none());
        let cause = client.error().unwrap();
        if expected.is_empty() {
            assert_eq!(cause.message, "stream closed");
        } else {
            assert_eq!(cause.code, "unknown");
            assert_eq!(cause.message, expected);
        }
        assert!(task.await.unwrap().is_err());
        listener.close().await;
    }
    net.shutdown();
}

#[tokio::test(flavor = "current_thread")]
async fn owner_buffers_individual_requests_and_drains_leave_after_a_retried_prefix() {
    for overflow in [false, true] {
        let (mut owner, client, mut listener) = pair().await;
        let (tx, mut rx) = mpsc::channel(SIGNAL_MESSAGE_CAPACITY);
        let copying = tokio::spawn(async move { copy_owner_requests(&mut owner, tx).await });
        let ping = |n| pb::SignalRequest {
            message: Some(pb::signal_request::Message::Ping(n)),
        };
        let leave = pb::SignalRequest {
            message: Some(pb::signal_request::Message::Leave(Default::default())),
        };
        client
            .send(&rpc::RelaySignalRequest {
                requests: (0..199).map(ping).collect(),
                ..Default::default()
            })
            .await
            .unwrap();
        let mut tail = vec![ping(198), leave.clone()];
        if overflow {
            tail.push(ping(200));
        }
        let _ = client
            .send(&rpc::RelaySignalRequest {
                seq: 198,
                requests: tail,
                close: !overflow,
                ..Default::default()
            })
            .await;
        let result = copying.await.unwrap();
        if overflow {
            assert_eq!(result.unwrap_err().message, "channel is full");
        } else {
            result.unwrap();
        }
        // Admission has not consumed any signals until this point.
        assert_eq!(rx.len(), 200);
        for i in 0..199 {
            assert_eq!(rx.recv().await, Some(ping(i).encode_to_vec()));
        }
        assert_eq!(rx.recv().await, Some(leave.encode_to_vec()));
        assert!(rx.recv().await.is_none());
        listener.close().await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn closed_stream_writer_exits_without_spinning_through_retry_budget() {
    let (mut server, mut client, mut listener) = pair().await;
    client.close(None).await.unwrap();
    assert!(server.recv().await.is_none());
    assert!(server.error().is_some());
    let (send, receive) = mpsc::channel(4);
    send.send(pb::SignalResponse::default().encode_to_vec())
        .await
        .unwrap();
    let started = Instant::now();
    let heartbeat = tokio::spawn(async {
        tokio::task::yield_now().await;
        true
    });
    let result = write_batches(
        server.sender(),
        receive,
        relay_config(),
        Cancellation::default(),
        true,
    )
    .await;
    assert!(result.is_err(), "terminal cause is retained");
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "terminal stream must not consume original ten-second retry window"
    );
    assert!(heartbeat.await.unwrap());
    listener.close().await;
}
#[tokio::test(flavor = "current_thread")]
async fn retry_carries_new_signals_and_close_with_the_original_sequence() {
    let (mut server, client, mut listener) = pair().await;
    // Occupy the only receive slot so the first request cannot be ACKed.
    client
        .send(&rpc::RelaySignalRequest::default())
        .await
        .unwrap();
    let (tx, rx) = mpsc::channel(1);
    let first = pb::SignalRequest {
        message: Some(pb::signal_request::Message::Ping(7)),
    }
    .encode_to_vec();
    let second = pb::SignalRequest {
        message: Some(pb::signal_request::Message::Leave(Default::default())),
    }
    .encode_to_vec();
    tx.send(first.clone()).await.unwrap();
    let writer = tokio::spawn(write_batches(
        client.sender(),
        rx,
        relay_config(),
        Cancellation::default(),
        false,
    ));
    // A size-one queue only admits Leave after the writer takes the first signal.
    tx.send(second.clone()).await.unwrap();
    drop(tx);
    tokio::time::sleep(Duration::from_millis(5)).await;
    server.recv().await.unwrap();
    let retry = tokio::time::timeout(Duration::from_secs(2), server.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retry.message.seq, 0);
    assert!(retry.message.close);
    assert_eq!(retry.message.requests.len(), 2);
    assert_eq!(retry.message.requests[0].encode_to_vec(), first);
    let mut expected = 1;
    let fresh = codec::read_batch(
        "rpc.RelaySignalRequest",
        "requests",
        &retry.raw,
        retry.message.seq,
        &mut expected,
    )
    .unwrap();
    assert_eq!(fresh, [second]);
    assert_eq!(expected, 2);
    writer.await.unwrap().unwrap();
    server.close(None).await.unwrap();
    listener.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn real_unacked_message_preserves_retry_wait_and_remains_cancelable() {
    let (mut server, _client, mut listener) = pair().await;
    // Fill the real peer application's size-one receive channel. Its reader
    // cannot admit/ACK a subsequent stream message until the app consumes it.
    server
        .send(&rpc::RelaySignalResponse::default())
        .await
        .unwrap();
    let (send, receive) = mpsc::channel(4);
    send.send(pb::SignalResponse::default().encode_to_vec())
        .await
        .unwrap();
    let stop = Cancellation::default();
    let cancel = stop.clone();
    let heartbeat = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(60)).await;
        cancel.cancel();
    });
    let started = Instant::now();
    assert!(
        write_batches(server.sender(), receive, relay_config(), stop, true)
            .await
            .is_ok()
    );
    assert!(
        started.elapsed() >= Duration::from_millis(40),
        "live no-ACK path must not be treated as a closed stream"
    );
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "current-thread cancellation/heartbeat must remain schedulable"
    );
    heartbeat.await.unwrap();
    server.close(None).await.unwrap();
    listener.close().await;
}

#[tokio::test(flavor = "current_thread")]
async fn relay_request_close_drains_accepted_leave_before_controller_sink_finishes() {
    let (mut owner, controller, mut listener) = pair().await;
    let mut session = remote_session(controller, relay_config(), Cancellation::default());
    let ping = pb::SignalRequest {
        message: Some(pb::signal_request::Message::Ping(7)),
    }
    .encode_to_vec();
    let leave = pb::SignalRequest {
        message: Some(pb::signal_request::Message::Leave(
            pb::LeaveRequest::default(),
        )),
    }
    .encode_to_vec();
    assert!(session.send(ping.clone()).await);
    assert!(session.send(leave.clone()).await);
    session.begin_request_close();
    assert!(!session.send(ping.clone()).await);

    // The actual LocalTransport relay must deliver all queued requests and
    // application EOF while the controller has not finished closing its sink.
    // In particular, the owner cannot wait on RemoteSession::close() for Leave.
    let received = tokio::time::timeout(Duration::from_secs(2), async {
        let mut received = Vec::new();
        let mut expected = 0;
        loop {
            let frame = owner.recv().await.expect("actual relay request batch");
            received.extend(
                codec::read_batch(
                    "rpc.RelaySignalRequest",
                    "requests",
                    &frame.raw,
                    frame.message.seq,
                    &mut expected,
                )
                .unwrap(),
            );
            if frame.message.close {
                return received;
            }
        }
    })
    .await
    .expect("owner receives terminal request batch before sink completion");
    assert_eq!(received, vec![ping, leave]);
    session.close().await;
    listener.close().await;
}
