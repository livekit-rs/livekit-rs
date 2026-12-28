// u22s: the terminal Close frame must not overtake an in-flight Send.
//
// Ported order (psrpc `internal/stream/stream.go` as pinned by Go v1.14.1's psrpc v0.8.3; v0.8.2, which
// v1.13.10 links, had the publication ahead of the wait):
//   setClosed -> pending.Wait() -> adapter.Send(Stream_Close) -> adapter.Close/cancel/close(recvChan).
// The reference's stated reason is its receiver's own rule -- "the peer drops messages that arrive after
// the close" -- so a Send whose publication has not completed loses its payload. Both pinned revisions
// were run against the same gated-publish probe (`out/go_probe_v082.txt`, `out/go_probe_v083.txt`):
// v0.8.2 publishes Close during the outstanding send (peer_received_tail=false), v0.8.3 waits (true).
use super::*;
use crate::service_bus::local_transport::LocalTransport;
use lk_protocol::livekit as lk;
fn observed(bus: &RpcBus, bytes: Vec<u8>) -> String {
    let value = bus.decode::<pb::Stream>(&bytes).expect("frame").message;
    match value.body {
        Some(Body::Message(_)) => "message".to_string(),
        Some(Body::Close(_)) => "close".to_string(),
        Some(Body::Ack(_)) => "ack".to_string(),
        Some(Body::Open(_)) => "open".to_string(),
        _ => "other".to_string(),
    }
}
async fn watch_target(bus: &RpcBus, target: &Channel) -> RpcSubscription {
    bus.subscribe::<pb::Stream>(target, false).await.unwrap()
}
async fn next_frame(bus: &RpcBus, sub: &mut RpcSubscription, window: Duration) -> Option<String> {
    match tokio::time::timeout(window, sub.recv()).await {
        Err(_) => None,
        Ok(Ok(bytes)) => Some(observed(bus, bytes)),
        Ok(Err(_)) => panic!("the watched channel failed"),
    }
}
/// A Send that has registered its ACK waiter but has not finished: the exact state
/// the pinned reference waits for, without depending on transport timing.
fn outstanding_send(session: &Arc<Session>) -> AckWaiter {
    let (sender, _receiver) = oneshot::channel();
    let request = "u22s-in-flight".to_string();
    lock(&session.state).acks.insert(request.clone(), sender);
    AckWaiter {
        session: session.clone(),
        request,
    }
}

#[tokio::test]
async fn close_publishes_no_terminal_frame_while_a_send_is_outstanding() {
    let bus: RpcBus = LocalTransport::new(limits()).unwrap().into();
    let stream = make_stream::<lk::Room, lk::Room>(
        bus.clone(),
        channels::stream_client("DrainOrder", "peer"),
        id(""),
        config(),
        Weak::new(),
        None,
    );
    let target = stream.session.target.clone();
    let mut probe = watch_target(&bus, &target).await;
    let waiter = outstanding_send(&stream.session);
    let session = stream.session.clone();
    let closing = tokio::spawn(async move { session.close(closed()).await });
    tokio::time::timeout(Duration::from_secs(1), async {
        while stream.session.error().is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        next_frame(&bus, &mut probe, Duration::from_millis(150))
            .await
            .is_none(),
        "the terminal frame must not be published before the in-flight send completes"
    );
    assert!(
        stream.session.close_result.borrow().is_none(),
        "close reported completion while a send was still outstanding"
    );
    drop(waiter);
    assert_eq!(
        next_frame(&bus, &mut probe, Duration::from_secs(1))
            .await
            .as_deref(),
        Some("close"),
        "the terminal frame is published once the send completes"
    );
    tokio::time::timeout(Duration::from_secs(2), closing)
        .await
        .expect("close never completed")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn close_publishes_exactly_one_terminal_frame_when_nothing_is_outstanding() {
    let bus: RpcBus = LocalTransport::new(limits()).unwrap().into();
    let stream = make_stream::<lk::Room, lk::Room>(
        bus.clone(),
        channels::stream_client("DrainIdle", "peer"),
        id(""),
        config(),
        Weak::new(),
        None,
    );
    let target = stream.session.target.clone();
    let mut probe = watch_target(&bus, &target).await;
    let session = stream.session.clone();
    session
        .close(RpcError::new("unavailable", "drained"))
        .await
        .unwrap();
    let cause = stream.session.error().unwrap();
    assert_eq!(
        (cause.code.as_str(), cause.message.as_str()),
        ("unavailable", "drained")
    );
    let mut frames = vec![];
    while let Some(kind) = next_frame(&bus, &mut probe, Duration::from_millis(150)).await {
        frames.push(kind);
    }
    assert_eq!(frames, vec!["close".to_string()]);
    assert!(lock(&stream.session.state).terminated);
}

#[tokio::test]
async fn close_marks_the_terminal_cause_before_it_waits_so_later_sends_are_refused() {
    let bus: RpcBus = LocalTransport::new(limits()).unwrap().into();
    let stream = make_stream::<lk::Room, lk::Room>(
        bus.clone(),
        channels::stream_client("DrainMark", "peer"),
        id(""),
        config(),
        Weak::new(),
        None,
    );
    let target = stream.session.target.clone();
    let mut probe = watch_target(&bus, &target).await;
    let waiter = outstanding_send(&stream.session);
    let session = stream.session.clone();
    let closing = tokio::spawn(async move { session.close(closed()).await });
    tokio::time::timeout(Duration::from_secs(1), async {
        while stream.session.error().is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // The wait is finite only because the closed mark precedes it: a Send that
    // arrives during the drain must be refused rather than extending it.
    let refused = stream
        .sender()
        .send_raw(&request("late").encode_to_vec(), Duration::from_millis(600))
        .await
        .unwrap_err();
    assert_eq!(refused.code, "canceled");
    assert!(
        next_frame(&bus, &mut probe, Duration::from_millis(150))
            .await
            .is_none(),
        "a refused send must not reach the bus"
    );
    drop(waiter);
    tokio::time::timeout(Duration::from_secs(2), closing)
        .await
        .expect("close never completed")
        .unwrap()
        .unwrap();
    assert_eq!(
        next_frame(&bus, &mut probe, Duration::from_secs(1))
            .await
            .as_deref(),
        Some("close")
    );
    let mut rest = vec![];
    while let Some(kind) = next_frame(&bus, &mut probe, Duration::from_millis(150)).await {
        rest.push(kind);
    }
    assert!(
        rest.is_empty(),
        "the refused send published a message frame: {rest:?}"
    );
}

#[tokio::test]
async fn an_abandoned_send_releases_the_drain_rather_than_wedging_close() {
    let bus: RpcBus = LocalTransport::new(limits()).unwrap().into();
    let stream = make_stream::<lk::Room, lk::Room>(
        bus.clone(),
        channels::stream_client("DrainAbandon", "peer"),
        id(""),
        config(),
        Weak::new(),
        None,
    );
    let session = stream.session.clone();
    let waiter = outstanding_send(&session);
    let closing = {
        let session = session.clone();
        tokio::spawn(async move { session.close(closed()).await })
    };
    tokio::time::timeout(Duration::from_secs(1), async {
        while session.error().is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // Dropping the sender (an application that abandoned its Send) is the ACK-less
    // release path; with the drain ahead of the publication it must not stall.
    drop(waiter);
    tokio::time::timeout(Duration::from_secs(1), closing)
        .await
        .expect("close stalled on an abandoned send")
        .unwrap()
        .unwrap();
    assert!(lock(&session.state).terminated);
}

#[tokio::test]
async fn close_does_not_retire_a_stream_with_a_real_send_still_in_flight() {
    let bus: RpcBus = LocalTransport::new(limits()).unwrap().into();
    let stream = make_stream::<lk::Room, lk::Room>(
        bus.clone(),
        channels::stream_client("DrainReal", "peer"),
        id(""),
        config(),
        Weak::new(),
        None,
    );
    let session = stream.session.clone();
    let sender = stream.sender();
    let log: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(vec![]));
    let sending = {
        let log = log.clone();
        tokio::spawn(async move {
            let result = sender
                .send_raw(&request("tail").encode_to_vec(), Duration::from_millis(400))
                .await;
            log.lock().unwrap().push("send-done");
            result
        })
    };
    tokio::time::timeout(Duration::from_secs(1), async {
        while lock(&session.state).acks.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let closing = {
        let log = log.clone();
        tokio::spawn(async move {
            let result = session.close(closed()).await;
            log.lock().unwrap().push("close-done");
            result
        })
    };
    let send = sending.await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), closing)
        .await
        .expect("close never completed")
        .unwrap()
        .unwrap();
    assert_eq!(
        send.unwrap_err().origin,
        RpcErrorOrigin::Deadline,
        "the terminal close retired the stream instead of waiting for its send"
    );
    assert_eq!(
        log.lock().unwrap().clone(),
        vec!["send-done", "close-done"],
        "close completed before the send it must wait for"
    );
}

#[tokio::test]
async fn a_pending_send_and_its_terminal_frame_reach_the_peer_in_order() {
    let bus: RpcBus = LocalTransport::new(limits()).unwrap().into();
    let stream = make_stream::<lk::Room, lk::Room>(
        bus.clone(),
        channels::stream_client("DrainSeen", "peer"),
        id(""),
        config(),
        Weak::new(),
        None,
    );
    let target = stream.session.target.clone();
    let mut probe = watch_target(&bus, &target).await;
    let session = stream.session.clone();
    let sender = stream.sender();
    let sending = tokio::spawn(async move {
        sender
            .send_raw(&request("tail").encode_to_vec(), Duration::from_millis(300))
            .await
    });
    tokio::time::timeout(Duration::from_secs(1), async {
        while lock(&session.state).acks.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let closing = tokio::spawn(async move { session.close(closed()).await });
    sending.await.unwrap().unwrap_err();
    tokio::time::timeout(Duration::from_secs(2), closing)
        .await
        .expect("close never completed")
        .unwrap()
        .unwrap();
    let mut frames = vec![];
    while let Some(kind) = next_frame(&bus, &mut probe, Duration::from_millis(400)).await {
        frames.push(kind);
    }
    assert_eq!(
        frames,
        vec!["message".to_string(), "close".to_string()],
        "the peer must see the payload before the frame that retires it"
    );
}

#[tokio::test]
async fn a_message_frame_on_a_live_stream_is_delivered_and_acked() {
    let bus: RpcBus = LocalTransport::new(limits()).unwrap().into();
    let method = spec(false);
    let mut listener =
        register_stream::<lk::Room, lk::Room>(bus.clone(), method.clone(), config(), None)
            .await
            .unwrap();
    let mut client = open_stream::<lk::Room, lk::Room>(bus.clone(), &method, config(), options())
        .await
        .unwrap();
    let mut server = listener.accept().await.unwrap();
    let mut message = frame(
        &server.session.id.clone(),
        Duration::from_secs(2),
        Body::Message(pb::StreamMessage {
            message: None,
            raw_message: request("injected-live").encode_to_vec(),
        }),
    );
    message.request_id = id("u22s-inj_");
    bus.publish(&stream_channel(&method), &message)
        .await
        .unwrap();
    // Every awaited handle in this module is bounded: a mutation battery must be able to finish, so a mutant
    // that wedges retirement has to surface as a failed assertion rather than a hung suite.
    match tokio::time::timeout(Duration::from_secs(2), server.recv()).await {
        Ok(Some(payload)) => assert_eq!(payload.message.name, "injected-live"),
        Ok(None) => panic!("the live stream closed the channel before delivering the injection"),
        Err(_) => panic!(
            "the injection never reached the application, so the retired-stream anchor is vacuous"
        ),
    }
    assert!(
        matches!(
            tokio::time::timeout(Duration::from_secs(2), client.close(None)).await,
            Ok(Ok(()))
        ),
        "the caller-initiated close did not complete"
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(2), listener.close())
            .await
            .is_ok(),
        "the listener task outlived the terminal close"
    );
}

#[tokio::test]
async fn a_message_frame_that_arrives_after_the_terminal_close_is_discarded() {
    let bus: RpcBus = LocalTransport::new(limits()).unwrap().into();
    let method = spec(false);
    let mut listener =
        register_stream::<lk::Room, lk::Room>(bus.clone(), method.clone(), config(), None)
            .await
            .unwrap();
    let mut client = open_stream::<lk::Room, lk::Room>(bus.clone(), &method, config(), options())
        .await
        .unwrap();
    let mut server = listener.accept().await.unwrap();
    let stream_id = server.session.id.clone();
    let send = |payload: &str| {
        let mut value = frame(
            &stream_id.clone(),
            Duration::from_secs(2),
            Body::Message(pb::StreamMessage {
                message: None,
                raw_message: request(payload).encode_to_vec(),
            }),
        );
        value.request_id = id("u22s-inj_");
        value
    };
    assert!(
        matches!(
            tokio::time::timeout(Duration::from_secs(2), client.close(None)).await,
            Ok(Ok(()))
        ),
        "the caller-initiated close did not complete"
    );
    match tokio::time::timeout(Duration::from_secs(2), server.recv()).await {
        Ok(None) => {}
        Ok(Some(payload)) => panic!(
            "the peer delivered {} instead of retiring on the terminal close",
            payload.message.name
        ),
        Err(_) => panic!("the peer never learned about the close: the drain stopped publishing it"),
    }
    assert_eq!(server.error().unwrap().origin, RpcErrorOrigin::Remote);
    bus.publish(&stream_channel(&method), &send("after-close"))
        .await
        .unwrap();
    // The retired application stream must stay retired: no payload, and no
    // re-arming of a channel that the terminal Close already closed.
    match tokio::time::timeout(Duration::from_millis(300), server.recv()).await {
        Ok(Some(payload)) => panic!(
            "a frame arriving after the close reached the application ({}), so the drain guards nothing",
            payload.message.name
        ),
        Ok(None) => {}
        Err(_) => panic!("the retired stream stayed open instead of discarding the frame"),
    }
    assert!(
        tokio::time::timeout(Duration::from_secs(2), listener.close())
            .await
            .is_ok(),
        "the listener task outlived the terminal close"
    );
}

#[tokio::test]
async fn blocked_inbound_ack_precedes_one_close_even_when_cancel_races() {
    let local = LocalTransport::new(limits()).unwrap();
    let bus: RpcBus = local.clone().into();
    let target = channels::stream_client("DrainInbound", "peer");
    let mut peer = local.subscribe_sized(&target, false, 1).await;
    let mut stream = make_stream::<lk::Room, lk::Room>(
        bus.clone(),
        target.clone(),
        id(""),
        config(),
        Weak::new(),
        None,
    );
    bus.publish(&target, &ack_frame("fill")).await.unwrap();
    let session = stream.session.clone();
    let message = frame(
        stream.id(),
        Duration::from_secs(2),
        Body::Message(pb::StreamMessage {
            message: None,
            raw_message: request("accepted").encode_to_vec(),
        }),
    );
    let mut handling = Box::pin(session.handle(message));
    assert!(futures_util::poll!(&mut handling).is_pending());
    assert_eq!(stream.recv().await.unwrap().message.name, "accepted");
    assert_eq!(lock(&session.state).receiving, 1);
    let mut closing = Box::pin(session.close(closed()));
    assert!(futures_util::poll!(&mut closing).is_pending());
    let mut cancel = Box::pin(session.cancel_peer(canceled()));
    assert!(futures_util::poll!(&mut cancel).is_pending());
    tokio::task::yield_now().await;
    assert_eq!(observed(&bus, peer.recv().await.unwrap()), "ack");
    handling.await.unwrap();
    assert_eq!(observed(&bus, peer.recv().await.unwrap()), "ack");
    closing.await.unwrap();
    cancel.await;
    assert_eq!(observed(&bus, peer.recv().await.unwrap()), "close");
    assert!(futures_util::poll!(Box::pin(peer.recv())).is_pending());
    peer.unsubscribe(&target).await.unwrap();
}
