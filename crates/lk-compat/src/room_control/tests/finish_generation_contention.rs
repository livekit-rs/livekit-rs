//! Losing the retirement's compare-and-delete to a store of the same generation.
//!
//! `finish_generation` reads `rooms:<name>`, checks the SID, then deletes exactly the value it read
//! (`REMOVE_ROOM`). The room's own last write can land in between: every projection the owner
//! publishes stores the whole object again (`roommanager.go:714-718` `OnRoomUpdated` -> `StoreRoom`,
//! and the candidate does the same through the pump at `room_control/mod.rs:1274-1289`), so the
//! retirement loses a byte-level race against a value that still belongs to the very generation it
//! is retiring.
//!
//! The oracle cannot lose it in that shape: `RedisStore.DeleteRoom` issues a plain
//! `HDEL rooms <name>` with no value fence (`redisstore.go:245-260`) from inside the close callback
//! (`roommanager.go:707`), which logs a failure and continues. On the candidate a lost CAS left the
//! finished room listed and, because `CatalogError::ReconcileConflict` mapped to the code `unknown`,
//! the reconciliation pump read it as an authority failure (`room_control/events.rs:280-294`) and
//! refused **every** `CreateRoom` on the node with `503 unavailable "routing authority
//! reconciliation is unavailable"` until its 100 ms retry landed
//! (`room_control/mod.rs:1142-1147`, `events/ledger.rs:42-45`). Paired legs — `derive/holdcell.py`,
//! cell `recreate`, 12 candidate and 12 oracle legs: 3 of the 12 candidate creates landed 13-17 ms
//! after their own `room_finished` and were refused that way, each needing 6 further attempts and
//! 122-127 ms to admit, and 2 of the 12 came back with the **finished generation's own SID** (one
//! admitted on its first try at 22 ms, the other at the end of its 122 ms of refusals) — one room id
//! announced `room_started` twice with a `room_finished` in between. All 12 oracle legs answered
//! `200` with a fresh SID 3-5 ms after the notice, as did all 12 candidate legs once the retirement
//! retries.

use super::*;
use crate::room_control::catalog::CatalogError;
use redis::aio::MultiplexedConnection;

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

/// A lost compare-and-delete is retryable, never an authority failure: `aborted` is the one code the
/// reconciliation pump excludes from `Ledger::failed`, so a create keeps being admitted.
#[test]
fn lost_retirement_contention_maps_to_the_code_the_pump_retries() {
    let error = RpcError::from(CatalogError::ReconcileConflict);
    assert_eq!(
        error.code, "aborted",
        "contention must not carry the code that fails the whole node's routing authority"
    );
    assert_eq!(
        error.message,
        "room projection changed during reconciliation"
    );
    assert_eq!(
        RpcError::from(CatalogError::NotFound).code,
        "not_found",
        "the neighbouring mappings are untouched"
    );
}

/// The allocator's egress shape rejection is a caller error with Go's message intact
/// (`egress/auto.go:181`), not an internal failure.
#[test]
fn egress_shape_rejection_maps_to_invalid_argument_with_its_own_message() {
    let error = RpcError::from(CatalogError::EgressShape(
        "tracks and track_egress are mutually exclusive".into(),
    ));
    assert_eq!(error.code, "invalid_argument");
    assert_eq!(
        error.message,
        "tracks and track_egress are mutually exclusive"
    );
    assert_eq!(
        RpcError::from(CatalogError::PresetUnknown).code,
        "invalid_argument",
        "the neighbouring allocator rejection is untouched"
    );
}

/// The owner's final store moving the record must not decide whether the room disappears.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; real retirement CAS contention"]
async fn a_store_that_lands_during_the_retirement_is_retried_and_the_room_still_goes() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (mut app, net) = state(&node).await;
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    let catalog = control.allocator.catalog.clone();
    let mut rows = probe(&url).await;

    let room = rtc_core::ids::new_sid("bp-finish-");
    let created = control
        .create_room(pb::CreateRoomRequest {
            name: room.clone(),
            node_id: node.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(hexists(&mut rows, "rooms", &room).await, 1);

    // Park the retirement with the value it read already in hand, then move that value the way the
    // owner's last store does. The ordering is constructed, not raced.
    let gate = Arc::new(ProjectionGate {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Semaphore::new(0),
    });
    *catalog.finish_cas_gate.lock().unwrap() = Some(gate.clone());
    let retiring = {
        let (catalog, name, sid, owner) = (
            catalog.clone(),
            room.clone(),
            created.sid.clone(),
            node.clone(),
        );
        tokio::spawn(async move { catalog.finish_generation(&name, &sid, &owner).await })
    };
    tokio::time::timeout(Duration::from_secs(2), gate.entered.notified())
        .await
        .unwrap();
    let mut moved = catalog.load(&room).await.unwrap().room.message;
    moved.metadata = "bp-terminal-store".into();
    catalog
        .publish_owner_change(&moved, &node, rtc_core::model::TimedVersion::now())
        .await
        .unwrap();
    assert_eq!(
        catalog.load(&room).await.unwrap().room.message.metadata,
        "bp-terminal-store",
        "the parked retirement is comparing a value that has already moved"
    );
    gate.release.add_permits(1);

    assert!(
        retiring.await.unwrap().unwrap(),
        "the retry deletes the value that moved instead of reporting contention"
    );
    assert_eq!(
        hexists(&mut rows, "rooms", &room).await,
        0,
        "a retired generation leaves no row behind, as the oracle's HDEL does"
    );
    assert_eq!(
        hexists(&mut rows, "room_node_map", &room).await,
        0,
        "the assignment goes with the record"
    );
    assert!(
        control
            .list_rooms(pb::ListRoomsRequest {
                names: vec![room.clone()],
            })
            .await
            .unwrap()
            .rooms
            .is_empty(),
        "the public call sees what the keyspace holds"
    );

    app.manager.close_all().await;
    control.shutdown().await.unwrap();
    net.shutdown();
}

/// The retry loop keeps the SID fence it had before: a record that belongs to a replacement
/// generation is never deleted, however many times the compare-and-delete is attempted.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; real replacement generation"]
async fn retrying_the_retirement_still_leaves_a_replacement_generation_alone() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (mut app, net) = state(&node).await;
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    let catalog = control.allocator.catalog.clone();
    let mut rows = probe(&url).await;

    let room = rtc_core::ids::new_sid("bp-replace-");
    let first = control
        .create_room(pb::CreateRoomRequest {
            name: room.clone(),
            node_id: node.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    control
        .delete_room(pb::DeleteRoomRequest { room: room.clone() })
        .await
        .unwrap();
    assert_eq!(hexists(&mut rows, "rooms", &room).await, 0);
    let again = control
        .create_room(pb::CreateRoomRequest {
            name: room.clone(),
            node_id: node.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_ne!(again.sid, first.sid);

    assert!(
        !catalog
            .finish_generation(&room, &first.sid, &node)
            .await
            .unwrap(),
        "retiring an SID the stored record no longer carries reports that it removed nothing"
    );
    assert_eq!(
        catalog.load(&room).await.unwrap().room.message.sid,
        again.sid,
        "and leaves the live generation's row untouched"
    );
    assert_eq!(hexists(&mut rows, "room_node_map", &room).await, 1);

    control
        .delete_room(pb::DeleteRoomRequest { room })
        .await
        .unwrap();
    app.manager.close_all().await;
    control.shutdown().await.unwrap();
    net.shutdown();
}
