//! Real three-master Cluster legs that make the SPEC-0074 C12 endpoint tests
//! falsifiable.
//!
//! Like `cluster_tls_tests.rs`, nothing here starts a server or mocks a reply: the
//! paired runner owns three fresh `redis-server --cluster-enabled yes` masters and
//! passes them through `REDIS_CLUSTER_TEST_NODES`. The two C12 tests
//! (`cluster_endpoint_connect_and_key_value_round_trip`,
//! `cluster_endpoint_resp3_with_push_sender`) prove the endpoint *answers*; the legs
//! below prove *where the bytes landed* and *which frames the push sender counted*,
//! which is what the C12 pair cannot see on its own.

use super::*;
use redis::IntoConnectionInfo;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};

/// The owned fixture: exactly three masters, as the runner forms them.
fn cluster_nodes() -> Vec<ConnectionInfo> {
    // Matches livecloud::run_cli before any redis-rs dial. No ring/aws-lc.
    let _ = rtc_tls::crypto_provider().install_default();
    let addresses = std::env::var("REDIS_CLUSTER_TEST_NODES")
        .expect("comma-separated cluster node URLs required");
    let nodes = addresses
        .split(',')
        .map(|address| address.trim().to_string())
        .map(|address| address.into_connection_info().expect("valid node URL"))
        .collect::<Vec<_>>();
    assert_eq!(nodes.len(), 3, "dedicated three-master fixture");
    nodes
}

/// `redis://host:port` for one fixture node, so a plain client can bypass the
/// endpoint and speak to that master directly.
fn node_url(node: &ConnectionInfo) -> String {
    let ConnectionAddr::Tcp(host, port) = node.addr() else {
        panic!("fixture nodes are plain tcp: {:?}", node.addr())
    };
    format!("redis://{host}:{port}")
}

/// One blocking connection to a named master, for slot-map introspection only.
fn plain_client(node: &ConnectionInfo) -> redis::Connection {
    redis::Client::open(node_url(node))
        .expect("plain client")
        .get_connection()
        .expect("plain connection")
}

/// `CLUSTER SLOTS` as `(start, stop, master_port)`, read from the first master.
fn slot_ranges(nodes: &[ConnectionInfo]) -> Vec<(u16, u16, u16)> {
    let value: Vec<redis::Value> = redis::cmd("CLUSTER")
        .arg("SLOTS")
        .query(&mut plain_client(&nodes[0]))
        .expect("CLUSTER SLOTS");
    value
        .iter()
        .map(|range| {
            let redis::Value::Array(range) = range else {
                panic!("slot range must be an array: {range:?}")
            };
            let port = match &range[2] {
                redis::Value::Array(master) => match &master[1] {
                    redis::Value::Int(port) => *port,
                    other => panic!("master port: {other:?}"),
                },
                other => panic!("master entry: {other:?}"),
            };
            let start = match &range[0] {
                redis::Value::Int(slot) => *slot,
                other => panic!("slot start: {other:?}"),
            };
            let stop = match &range[1] {
                redis::Value::Int(slot) => *slot,
                other => panic!("slot stop: {other:?}"),
            };
            (start as u16, stop as u16, port as u16)
        })
        .collect()
}

/// The master that owns `slot`; panics if the cluster covers no range for it.
fn owner_port(ranges: &[(u16, u16, u16)], slot: u16) -> u16 {
    ranges
        .iter()
        .find(|(start, stop, _)| *start <= slot && slot <= *stop)
        .map(|(_, _, port)| *port)
        .unwrap_or_else(|| panic!("slot {slot} is not covered by CLUSTER SLOTS"))
}

fn config() -> AsyncConnectionConfig {
    AsyncConnectionConfig::new()
        .set_connection_timeout(Some(Duration::from_secs(5)))
        .set_response_timeout(Some(Duration::from_secs(5)))
}

/// `SET` through the cluster endpoint, then read every master directly.
///
/// The C12 round trip passes as long as *some* connection answers `GET` — which a
/// lone non-clustered server also does, for every key. This leg ties the endpoint to
/// the slot map instead: each key must be present on exactly one master, that master
/// must be the one `CLUSTER KEYSLOT` points at, and 24 keys must reach all three
/// masters rather than piling up on one.
#[tokio::test]
#[ignore = "requires REDIS_CLUSTER_TEST_NODES (running Redis Cluster)"]
async fn real_cluster_write_lands_on_the_slot_owner_only() {
    let nodes = cluster_nodes();
    let shared = RedisEndpoint::cluster(nodes.clone(), 2)
        .connect(&config())
        .await
        .expect("cluster connect");
    let keys: Vec<String> = (0..24)
        .map(|index| format!("c12c3-owner:{index}"))
        .collect();
    for (index, key) in keys.iter().enumerate() {
        let _: () = redis::cmd("SET")
            .arg(key)
            .arg(index)
            .query_async(&mut shared.begin())
            .await
            .expect("cluster SET through the endpoint");
    }
    let ranges = slot_ranges(&nodes);
    let mut owners = BTreeMap::new();
    for (index, key) in keys.iter().enumerate() {
        let slot: u64 = redis::cmd("CLUSTER")
            .arg("KEYSLOT")
            .arg(key)
            .query(&mut plain_client(&nodes[0]))
            .expect("CLUSTER KEYSLOT");
        let expected = owner_port(&ranges, slot as u16);
        // A key that is not this master's must not read back here, whether the
        // master answers -MOVED or simply has nothing stored.
        let held: Vec<u16> = nodes
            .iter()
            .filter_map(|node| {
                let ConnectionAddr::Tcp(_, port) = node.addr() else {
                    unreachable!("plain tcp fixture node")
                };
                let value: redis::RedisResult<String> = redis::cmd("GET")
                    .arg(key)
                    .query(&mut plain_client(node));
                (value.ok().as_deref() == Some(index.to_string().as_str())).then_some(*port)
            })
            .collect();
        assert_eq!(
            held,
            vec![expected],
            "{key}: slot {slot} belongs to :{expected}, found on {held:?}"
        );
        owners.insert(key.clone(), expected);
        // Recorded so a runner can diff this claim against `redis-cli` truth read
        // from the still-live cluster after the test returns.
        println!("ACTUAL cluster-owner {key} slot={slot} port={expected} held={held:?}");
    }
    let spread: BTreeSet<u16> = owners.values().copied().collect();
    println!(
        "ACTUAL cluster-distribution keys={} masters={}",
        owners.len(),
        spread.len()
    );
    assert_eq!(
        spread.len(),
        3,
        "24 keys must be distributed over all three masters, got {spread:?}"
    );
}

/// The push sender must count the subscribed channel and nothing else.
///
/// `cluster_endpoint_resp3_with_push_sender` only requires `count > 0` after a
/// publish, and its closure counts *every* push frame kind — so the subscribe
/// confirmation alone would satisfy it even if no published message ever arrived.
/// This leg filters on `PushKind::Message`, publishes on two channels nobody
/// subscribed to and requires zero, then publishes three on the subscribed channel
/// and requires exactly three.
#[tokio::test]
#[ignore = "requires REDIS_CLUSTER_TEST_NODES (running Redis Cluster)"]
async fn real_cluster_push_sender_counts_only_the_subscribed_channel() {
    let nodes = cluster_nodes();
    let resp3 = RedisEndpoint::cluster(nodes.clone(), 2).with_resp3();
    assert!(resp3.is_cluster(), "resp3 keeps the cluster kind");
    let mut builder = resp3
        .cluster_builder()
        .expect("cluster_builder on a resp3 endpoint");
    let count = Arc::new(AtomicUsize::new(0));
    let seen = count.clone();
    let kinds = Arc::new(std::sync::Mutex::new(BTreeMap::new()));
    let kind_sink = kinds.clone();
    let push = move |info: redis::PushInfo| -> Result<(), ()> {
        *kind_sink
            .lock()
            .unwrap()
            .entry(format!("{:?}", info.kind))
            .or_insert(0) += 1;
        if info.kind == redis::PushKind::Message {
            seen.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    };
    builder = builder.push_sender(push);
    let client = builder.build().expect("build push sender");
    let mut conn = client
        .get_async_connection()
        .await
        .expect("push-aware async connection");
    let channel = "c12c3-push-channel";
    conn.subscribe(channel).await.expect("subscribe");
    let publisher = redis::Client::open(node_url(&nodes[0]))
        .expect("publisher client")
        .get_multiplexed_async_connection()
        .await
        .expect("publisher connection");
    for noise in ["c12c3-other-a", "c12c3-other-b"] {
        let _: u64 = redis::cmd("PUBLISH")
            .arg(noise)
            .arg("ignored")
            .query_async(&mut publisher.clone())
            .await
            .expect("publish on an unsubscribed channel");
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    println!(
        "ACTUAL push-kinds-after-noise message={} kinds={:?}",
        count.load(Ordering::Relaxed),
        kinds.lock().unwrap().clone()
    );
    assert_eq!(
        count.load(Ordering::Relaxed),
        0,
        "only the subscribed channel may reach the push sender as a message; \
         kinds seen so far: {:?}",
        kinds.lock().unwrap().clone()
    );
    for index in 0..3 {
        let received: u64 = redis::cmd("PUBLISH")
            .arg(channel)
            .arg(format!("hello-{index}"))
            .query_async(&mut publisher.clone())
            .await
            .expect("publish on the subscribed channel");
        // Recorded, not asserted: in cluster mode the receiver count a node reports for
        // its own clients is not the delivery the subscriber sees, so the exact-3 count
        // below is the load-bearing claim.
        println!("ACTUAL publish-received index={index} reported={received}");
    }
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while count.load(Ordering::Relaxed) < 3 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    println!(
        "ACTUAL push-kinds-final message={} kinds={:?}",
        count.load(Ordering::Relaxed),
        kinds.lock().unwrap().clone()
    );
    assert_eq!(
        count.load(Ordering::Relaxed),
        3,
        "three publishes on the subscribed channel, no more and no less; kinds: {:?}",
        kinds.lock().unwrap().clone()
    );
}

/// A single cluster-disabled master must not satisfy the cluster legs.
///
/// The negative fixture is one plain `redis-server` (no `--cluster-enabled`), passed
/// through `REDIS_CLUSTER_TEST_NEGATIVE_NODE`. Either discovery or the write has to
/// refuse it: if a lone plain master could serve this endpoint, the C12 tests would
/// be proving nothing about cluster routing.
#[tokio::test]
#[ignore = "requires REDIS_CLUSTER_TEST_NEGATIVE_NODE (one cluster-disabled master)"]
async fn real_cluster_legs_reject_a_single_plain_master() {
    let address = std::env::var("REDIS_CLUSTER_TEST_NEGATIVE_NODE")
        .expect("host:port of one cluster-disabled redis-server");
    let node = address.clone().into_connection_info().expect("negative node URL");
    // The node really is not clustered, or the control proves nothing. `CONFIG GET`
    // answers a flat `[key, value]` array, so a `String` query would fail on every
    // node and the branch below would never decide anything.
    let pairs: redis::RedisResult<Vec<String>> = redis::cmd("CONFIG")
        .arg("GET")
        .arg("cluster-enabled")
        .query(&mut plain_client(&node));
    match pairs {
        Ok(values) => {
            println!("ACTUAL negative-config-reply {values:?}");
            assert!(
                values.last().is_some_and(|flag| flag == "no"),
                "{address} must have cluster support disabled, got {values:?}"
            );
        }
        // A protected/older node may refuse CONFIG; the CLUSTER INFO probe below
        // still has to report the instance as disabled.
        Err(_) => {
            let err = redis::cmd("CLUSTER")
                .arg("INFO")
                .query::<String>(&mut plain_client(&node))
                .expect_err("CLUSTER INFO must fail on a non-clustered node");
            assert!(
                format!("{err}").contains("cluster support disabled"),
                "unexpected refusal: {err}"
            );
        }
    }
    let endpoint = RedisEndpoint::cluster(vec![node], 2);
    assert!(endpoint.is_cluster(), "the endpoint kind is a choice, not a probe");
    match endpoint.connect(&config()).await {
        Err(error) => {
            let text = format!("{error:?} {error}");
            println!("ACTUAL negative-refusal {text}");
            assert!(
                text.to_lowercase().contains("cluster"),
                "discovery must refuse a non-clustered seed, got {text}"
            );
        }
        Ok(connection) => {
            let result: redis::RedisResult<String> = redis::cmd("SET")
                .arg("c12c3-negative")
                .arg("1")
                .query_async(&mut connection.begin())
                .await;
            panic!(
                "a cluster-disabled master must not serve this endpoint: \
                 connect succeeded and SET answered {result:?}"
            );
        }
    }
}
