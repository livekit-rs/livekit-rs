//! Twenty-four generations closing on one idle tick.
//!
//! `ListRooms` is a plain read of the `rooms` hash (`room_control/mod.rs:1004-1026` ->
//! `catalog.rs:267-301`): a finished room stops being listed only once the reconciliation pump's
//! terminal branch reaches its `finish_generation` (`mod.rs:1174-1187`), whose first write is the
//! SID-fenced `HDEL` (`catalog.rs:745-755`). The pump walks `Ledger::pending()` one snapshot at a
//! time (`events.rs:226-240`), so a node whose rooms all time out together — what a fleet sees when
//! a batch of recording jobs ends — retires them inside one sequential pass. A pass that breaks on
//! the first error, a per-pass budget with nothing left to re-arm it, or a snapshot stuck reporting
//! `is_current == false` would leave finished rooms listed *forever* rather than for the few
//! milliseconds measured in livekit-docs
//! `server/evidence/2026-12-12/spec0077-368bq-listrooms-linger-after-finish`.
//!
//! So this pins the end state for the whole cohort: every row, every assignment, every held
//! generation gone. It deliberately does not assert a latency bound — turning a 4-27 ms shared-runner
//! measurement into a CI deadline manufactures flakes, and the divergence that measurement found is
//! recorded as measured-and-not-adopted.

use super::*;
use redis::aio::MultiplexedConnection;

/// `actual_bus` sizes its semaphore for one or two rooms (`tests.rs:394-409`: 128 subscriptions,
/// 32 commands). A generation holds a subscription per registered room method, so a 24-room cohort
/// is refused mid-create with `Redis transport capacity exhausted` — a fixture cap, not the property
/// under test. Same limits otherwise.
async fn cohort_bus(url: &str) -> Arc<RedisTransport> {
    use crate::service_bus::{redis_transport::TransportLimits, wire};
    RedisTransport::connect(
        url,
        TransportLimits {
            wire: wire::WireLimits {
                encoded_bytes: 1 << 20,
                decompressed_bytes: 1 << 20,
            },
            compression: wire::CompressionPolicy::default(),
            inbox_messages: 128,
            subscriptions: 4096,
            commands: 512,
            io_timeout: Duration::from_secs(2),
        },
    )
    .await
    .unwrap()
}

async fn probe(url: &str) -> MultiplexedConnection {
    redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap()
}

async fn hexists(c: &mut MultiplexedConnection, key: &str, field: &str) -> i64 {
    redis::cmd("HEXISTS")
        .arg(key)
        .arg(field)
        .query_async(&mut *c)
        .await
        .unwrap()
}

async fn listed(control: &RoomControl, names: Vec<String>) -> usize {
    control
        .list_rooms(pb::ListRoomsRequest { names })
        .await
        .unwrap()
        .rooms
        .len()
}

/// Rooms that all reach their empty timeout on the same tick all retire: the pump's sequential pass
/// finishes the cohort, it does not deliver a prefix of it.
#[tokio::test]
#[ignore = "requires coordinator-owned exclusive CLUSTER_CONTROL_REDIS_URL; real idle owners closing on one tick"]
async fn a_whole_cohort_timing_out_on_one_tick_retires_entirely() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let bus = cohort_bus(&url).await;
    let node = rtc_core::ids::new_sid("ND_");
    let (mut state, net) = state_profile(&node, false).await;
    let mut cfg = config(&node, &url);
    // The client cap is in-flight RPCs; the cohort's retirements are issued while it is still
    // handling the creates' follow-ups.
    cfg.max_pending = 512;
    let control = state.enable_room_control_component(bus, cfg).await.unwrap();
    let mut rows = probe(&url).await;

    let mut names = Vec::new();
    let mut first_sids = Vec::new();
    for _ in 0..24 {
        let name = rtc_core::ids::new_sid("bq-cohort-");
        let created = control
            .create_room(pb::CreateRoomRequest {
                name: name.clone(),
                empty_timeout: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        names.push(name);
        first_sids.push(created.sid);
    }
    assert_eq!(
        listed(&control, names.clone()).await,
        names.len(),
        "the cohort is live and listed before its idle tick"
    );

    let polls = tokio::time::timeout(Duration::from_secs(30), async {
        let mut polls = 0usize;
        loop {
            polls += 1;
            if listed(&control, names.clone()).await == 0 {
                break polls;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("every generation that closed on the shared tick is retired, not just the first ones");
    assert!(
        polls < 500,
        "convergence took {polls} polls, which is a stalled pump rather than a closed cohort"
    );

    for name in &names {
        assert_eq!(
            hexists(&mut rows, "room_node_map", name).await,
            0,
            "{name} lost its record but kept its assignment"
        );
        assert!(
            !control.generations.lock().await.contains_key(name),
            "{name} is still held as a live generation after its retirement"
        );
        assert!(
            !state.manager.room_exists(&state.room_key(name)),
            "{name} still has a room actor"
        );
        assert_eq!(hexists(&mut rows, "rooms", name).await, 0);
    }

    // The name is reusable afterwards, which is only true if the cohort left nothing behind to fence
    // a replacement generation with.
    let again = control
        .create_room(pb::CreateRoomRequest {
            name: names[0].clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_ne!(again.sid, first_sids[0], "a retired SID came back");
    assert_eq!(
        listed(&control, names.clone()).await,
        1,
        "and only it is listed"
    );
    control
        .delete_room(pb::DeleteRoomRequest {
            room: names[0].clone(),
        })
        .await
        .unwrap();

    state.manager.close_all().await;
    control.shutdown().await.unwrap();
    net.shutdown();
}
