//! Real-Redis proof that one transport multiplexes every subscription onto a
//! single pub/sub connection (the locked `redisbus` shape) while preserving the
//! accepted per-subscription semantics: fan-out, queue SET NX single delivery,
//! fail-closed Overflow on a full inbox only, explicit disconnect recovery, and
//! connection teardown when the last registration leaves.
//!
//! Requires a dedicated coordinator-owned broker (`IO_RPC_TEST_REDIS_URL`); the
//! recovery vector issues `CLIENT KILL TYPE pubsub`, so it must not share a
//! broker with other live pub/sub owners. Run with `--test-threads=1`.

use super::*;
use crate::service_bus::channels;
use std::time::Duration;

fn limits(inbox: usize) -> TransportLimits {
    TransportLimits {
        wire: WireLimits {
            encoded_bytes: 1 << 20,
            decompressed_bytes: 1 << 20,
        },
        compression: CompressionPolicy::default(),
        inbox_messages: inbox,
        subscriptions: 64,
        commands: 16,
        io_timeout: Duration::from_secs(3),
    }
}

async fn broker() -> Arc<RedisTransport> {
    let url = std::env::var("IO_RPC_TEST_REDIS_URL").expect("dedicated Redis broker");
    RedisTransport::connect(&url, limits(16)).await.unwrap()
}

fn fanout_channel(topic: &str) -> Channel {
    channels::request("SharedSubFanout", "Message", &[topic], false)
}

fn queue_channel(topic: &str) -> Channel {
    channels::request("SharedSubQueue", "Message", &[topic], true)
}

#[tokio::test]
#[ignore = "requires dedicated coordinator-owned IO_RPC_TEST_REDIS_URL broker"]
async fn many_channels_share_one_pubsub_connection_and_fan_out() {
    let bus = broker().await;
    let mut subs = Vec::new();
    let mut chans = Vec::new();
    for _ in 0..8 {
        let topic = rtc_core::ids::new_sid("shared_many_");
        let ch = fanout_channel(&topic);
        subs.push(bus.subscribe(&ch, false).await.unwrap());
        chans.push(ch);
        assert_eq!(
            bus.shared.live_connection_count(),
            1,
            "every subscription must reuse the one shared pub/sub connection"
        );
    }
    // A second registration on an existing channel also stays on one connection.
    let extra = bus.subscribe(&chans[0], false).await.unwrap();
    assert_eq!(bus.shared.live_connection_count(), 1);

    let payload = b"fan-out-to-every-registration".to_vec();
    // Redis counts subscriber *connections*, not local registrations: the one
    // shared pub/sub socket subscribes the channel once (the locked redisbus
    // shape), so PUBLISH reports 1 while the dispatcher fans out to both routes.
    assert_eq!(
        bus.publish_encoded(&chans[0], &payload).await.unwrap(),
        1,
        "one shared subscriber connection backs both local registrations"
    );
    assert_eq!(subs[0].recv().await.unwrap(), payload);
    let mut extra = extra;
    assert_eq!(extra.recv().await.unwrap(), payload);
    for n in 1..8 {
        let p = format!("channel-{n}").into_bytes();
        bus.publish_encoded(&chans[n], &p).await.unwrap();
        assert_eq!(subs[n].recv().await.unwrap(), p);
    }
    extra.unsubscribe(&chans[0]).await.unwrap();
    for (sub, ch) in subs.into_iter().zip(chans.iter()) {
        sub.unsubscribe(ch).await.unwrap();
    }
    assert_eq!(
        bus.shared.live_connection_count(),
        0,
        "the shared socket closes once the last registration leaves"
    );
}

#[tokio::test]
#[ignore = "requires dedicated coordinator-owned IO_RPC_TEST_REDIS_URL broker"]
async fn queue_regions_dedup_to_single_delivery_on_shared_connection() {
    let bus = broker().await;
    let topic = rtc_core::ids::new_sid("shared_queue_");
    let ch = queue_channel(&topic);
    let mut a = bus.subscribe(&ch, true).await.unwrap();
    let mut b = bus.subscribe(&ch, true).await.unwrap();
    assert_eq!(bus.shared.live_connection_count(), 1);
    let payload = format!("queued-once {topic}").into_bytes();
    let lock = STANDARD.encode(Sha256::digest(&payload));
    bus.publish_encoded(&ch, &payload).await.unwrap();
    let ra = tokio::time::timeout(Duration::from_secs(2), a.recv()).await;
    let rb = tokio::time::timeout(Duration::from_millis(200), b.recv()).await;
    let delivered = [ra.is_ok(), rb.is_ok()].iter().filter(|x| **x).count();
    assert_eq!(
        delivered, 1,
        "SET NX dedup must yield exactly one consumer even though both inboxes were fed"
    );
    if let Ok(Ok(bytes)) = ra {
        assert_eq!(bytes, payload);
    }
    if let Ok(Ok(bytes)) = rb {
        assert_eq!(bytes, payload);
    }
    a.unsubscribe(&ch).await.unwrap();
    b.unsubscribe(&ch).await.unwrap();
    let mut command = bus.command.begin();
    redis::cmd("DEL")
        .arg(&lock)
        .query_async::<()>(&mut command)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires dedicated coordinator-owned IO_RPC_TEST_REDIS_URL broker"]
async fn full_inbox_faults_only_that_registration_and_keeps_shared_connection() {
    let bus = broker().await;
    let small_bus = bus.with_inbox_size(1).unwrap();
    let topic = rtc_core::ids::new_sid("shared_overflow_");
    let ch = fanout_channel(&topic);
    let mut big = bus.subscribe(&ch, false).await.unwrap();
    let small = small_bus.subscribe(&ch, false).await.unwrap();
    assert_eq!(bus.shared.live_connection_count(), 1);
    for n in 0..3 {
        let p = format!("burst-{n}").into_bytes();
        bus.publish_encoded(&ch, &p).await.unwrap();
    }
    bus.shared.test_barrier().await.unwrap();
    assert_eq!(
        small.failure(),
        Some(TransportError::Overflow),
        "the capacity-1 inbox fails closed without touching the shared socket"
    );
    assert_eq!(bus.shared.live_connection_count(), 1);
    for n in 0..3 {
        assert_eq!(big.recv().await.unwrap(), format!("burst-{n}").into_bytes());
    }
    drop(small);
    big.unsubscribe(&ch).await.unwrap();
    assert_eq!(bus.shared.live_connection_count(), 0);
}

#[tokio::test]
#[ignore = "requires dedicated coordinator-owned IO_RPC_TEST_REDIS_URL broker; issues CLIENT KILL TYPE pubsub"]
async fn shared_disconnect_recovers_through_one_replacement_connection() {
    let bus = broker().await;
    let topic = rtc_core::ids::new_sid("shared_recover_");
    let ch = fanout_channel(&topic);
    let mut sub = bus.subscribe(&ch, false).await.unwrap();
    assert_eq!(bus.shared.live_connection_count(), 1);
    let killed: i64 = redis::cmd("CLIENT")
        .arg("KILL")
        .arg("TYPE")
        .arg("pubsub")
        .query_async(&mut bus.command.begin())
        .await
        .unwrap();
    assert!(killed >= 1, "the shared pub/sub socket must be killed");
    let event = tokio::time::timeout(Duration::from_secs(3), sub.recv_recovering())
        .await
        .expect("disconnect observed")
        .unwrap();
    assert!(matches!(event, SubscriptionEvent::Disconnected));
    assert_eq!(
        bus.shared.live_connection_count(),
        0,
        "the faulted shared socket is released before replacement"
    );
    let event = tokio::time::timeout(Duration::from_secs(3), sub.recv_recovering())
        .await
        .expect("re-subscribe acknowledged")
        .unwrap();
    assert!(matches!(event, SubscriptionEvent::Restored));
    assert_eq!(bus.shared.live_connection_count(), 1);
    let payload = b"after-recovery".to_vec();
    bus.publish_encoded(&ch, &payload).await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), sub.recv())
            .await
            .unwrap()
            .unwrap(),
        payload
    );
    sub.unsubscribe(&ch).await.unwrap();
    assert_eq!(bus.shared.live_connection_count(), 0);
}

/// `INFO commandstats` on the broker the transport is attached to. Counting the
/// broker's own `subscribe` calls is what prices a registration's round trips;
/// a client-side timer cannot tell one batched command from sixteen.
async fn subscribe_calls(bus: &RedisTransport) -> u64 {
    let info: String = redis::cmd("INFO")
        .arg("commandstats")
        .query_async(&mut bus.command.begin())
        .await
        .unwrap();
    info.lines()
        .find(|line| line.starts_with("cmdstat_subscribe:"))
        .and_then(|line| line.split("calls=").nth(1))
        .and_then(|field| field.split(',').next())
        .and_then(|count| count.parse().ok())
        .unwrap_or(0)
}

/// A group of channels is one SUBSCRIBE command, and a channel-by-channel
/// registration of the same width is one command each. This is the round-trip
/// regression for the room registration batch: the create path used to issue two
/// awaited acks per method, which is where its server-side milliseconds came from.
#[tokio::test]
#[ignore = "requires dedicated coordinator-owned IO_RPC_TEST_REDIS_URL broker"]
async fn group_subscription_costs_one_command_and_every_member_receives() {
    let bus = broker().await;
    let width = 16;
    let grouped: Vec<(Channel, bool)> = (0..width)
        .map(|_| {
            (
                fanout_channel(&rtc_core::ids::new_sid("shared_group_")),
                false,
            )
        })
        .collect();
    let serial: Vec<Channel> = (0..width)
        .map(|_| fanout_channel(&rtc_core::ids::new_sid("shared_serial_")))
        .collect();

    let before = subscribe_calls(&bus).await;
    let mut subs = bus.subscribe_many(&grouped).await.unwrap();
    let batched = subscribe_calls(&bus).await - before;
    assert_eq!(
        batched, 1,
        "{width} channels of one group must be acknowledged by one SUBSCRIBE command"
    );
    assert_eq!(subs.len(), width);
    assert_eq!(bus.shared.live_connection_count(), 1);

    for sub in subs.iter_mut() {
        let payload = format!("grouped-{}", sub.channel.legacy).into_bytes();
        bus.publish_encoded(&sub.channel, &payload).await.unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), sub.recv())
                .await
                .unwrap()
                .unwrap(),
            payload,
            "every member of the batch is really subscribed and keeps its own inbox"
        );
    }

    let before = subscribe_calls(&bus).await;
    let mut each = Vec::new();
    for ch in &serial {
        each.push(bus.subscribe(ch, false).await.unwrap());
    }
    let ungrouped = subscribe_calls(&bus).await - before;
    assert_eq!(
        ungrouped, width as u64,
        "the ungrouped path still costs one command per channel, so the comparison is honest"
    );

    // Dropping the group releases each route; the last departure closes the socket.
    drop(subs);
    for (sub, ch) in each.into_iter().zip(serial.iter()) {
        sub.unsubscribe(ch).await.unwrap();
    }
    assert_eq!(bus.shared.live_connection_count(), 0);
}
