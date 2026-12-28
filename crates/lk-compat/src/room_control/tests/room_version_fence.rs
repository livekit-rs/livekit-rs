//! The durable reconcile fence: stored beside the room record, never inside it.
//!
//! Reference (pinned LiveKit Server v1.14.1 @ 8a74bad9):
//! * `pkg/service/roomallocator.go:74-92` builds a reserved `livekit.Room` with no Version,
//!   and `pkg/rtc/room.go:1693-1713` clones the proto room without adding one, so
//!   `livekit.Room.version` (field 13) has no producer anywhere in the server.
//! * `pkg/service/redisstore.go:127-157` `StoreRoom` writes one `HSET rooms <name>` of the
//!   marshalled object, and `:210-253` `ListRooms` unmarshals every value verbatim, which
//!   `pkg/service/roomservice.go:134-158` returns untouched. A Rust writer of field 13
//!   therefore leaks an upstream-never-seen field through a Go `ListRooms`.
//! * `redisstore.go:255-270` `DeleteRoom` retires every per-room key with the record.
//!
//! The catalog needs an ordering clock for reconciliation, so it keeps one in
//! `{rooms}:versions`, hash-tagged into the `rooms` slot to stay one atomic script.

use super::create_room_policy::loaded;
use super::*;
use crate::room_control::catalog::ROOM_VERSIONS_KEY;
use rtc_core::model::TimedVersion;

fn projection(room: rtc_core::model::RoomInfo) -> rtc_core::events::RoomProjection {
    rtc_core::events::RoomProjection {
        room,
        participants: vec![],
        terminal: false,
    }
}

#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; real reconcile CAS against the fence hash"]
async fn reconcile_orders_on_the_fence_hash_and_room_version_stays_unset() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (_, net) = state(&node).await;
    let mut app = crate::state::CompatServices::new(Arc::new(loaded(1, "10s", &node)))
        .assemble(net.clone(), Arc::new(NullSink));
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    let catalog = &control.allocator.catalog;
    let name = rtc_core::ids::new_sid("fence-");
    let created: pb::Room = control
        .create_room(pb::CreateRoomRequest {
            name: name.clone(),
            node_id: node.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let reserved = catalog.load(&name).await.unwrap();
    assert!(
        reserved.room.message.version.is_none(),
        "a reserved record is stored as the allocator builds it, without field 13"
    );
    assert_eq!(
        reserved.version, None,
        "nothing has been reconciled yet, so the fence is at the origin"
    );

    // A record the previous build left behind: a high field 13 and no fence. The clock a
    // reconciliation compares against now comes from the fence hash alone, so the stale
    // field must not reject the owner's own write — and that write must heal it away.
    let live = app.manager.list_rooms(&app.room_key(&name).project, &[]);
    assert_eq!(live.len(), 1);
    let mut stale = live[0].clone();
    stale.version = TimedVersion {
        unix_micro: rtc_core::util::unix_ns() / 1_000 - 60_000_000,
        ticks: 3,
    };
    let mut legacy = reserved.clone();
    legacy.room.message.version = Some(pb::TimedVersion {
        unix_micro: stale.version.unix_micro + 10_000,
        ticks: i32::MAX,
    });
    legacy.version = None;
    catalog.store(&legacy).await.unwrap();
    assert!(
        catalog
            .load(&name)
            .await
            .unwrap()
            .room
            .message
            .version
            .is_some(),
        "the planted record really does carry field 13"
    );
    assert!(
        catalog
            .reconcile_generation(
                &projection(stale.clone()),
                &node,
                false,
                || true,
                |_| Some(vec![])
            )
            .await
            .unwrap(),
        "a stored field 13 no longer fences a reconciliation"
    );
    let healed = catalog.load(&name).await.unwrap();
    assert!(
        healed.room.message.version.is_none(),
        "the owner write drops field 13 from the durable value"
    );
    assert_eq!(
        healed.version,
        Some(stale.version),
        "and moves the fence that reconciliation actually compares"
    );

    // The fence still fences: a projection older than the stored clock is rejected, so a
    // superseded owner cannot overwrite the record through a participant store.
    let mut older = stale.clone();
    older.version = TimedVersion {
        unix_micro: stale.version.unix_micro - 1,
        ticks: 0,
    };
    assert!(matches!(
        catalog
            .reconcile_generation(&projection(older), &node, false, || true, |_| Some(vec![]))
            .await,
        Err(catalog::CatalogError::ReconcileConflict)
    ));
    // The generation's first snapshot claims the room without changing it, fence included.
    assert!(
        catalog
            .reconcile_generation(
                &projection(stale.clone()),
                &node,
                true,
                || true,
                |_| Some(vec![])
            )
            .await
            .unwrap(),
        "the seeding snapshot still commits"
    );
    assert_eq!(
        catalog.load(&name).await.unwrap().version,
        Some(stale.version),
        "a snapshot that changes nothing leaves the fence alone"
    );

    // An owner change moves the fence with the object it publishes, and no caller can put
    // field 13 back into the record by passing an object that carries it.
    let mut changed = healed.room.message.clone();
    changed.metadata = "owner-change".into();
    let clock = TimedVersion {
        unix_micro: stale.version.unix_micro + 1_000,
        ticks: 0,
    };
    catalog
        .publish_owner_change(&changed, &node, clock)
        .await
        .unwrap();
    let published = catalog.load(&name).await.unwrap();
    assert_eq!(published.room.message.metadata, "owner-change");
    assert!(published.room.message.version.is_none());
    assert_eq!(published.version, Some(clock));
    let mut leaky = published.room.message.clone();
    leaky.metadata = "leak-check".into();
    leaky.version = Some(pb::TimedVersion {
        unix_micro: clock.unix_micro,
        ticks: clock.ticks,
    });
    let later = TimedVersion {
        unix_micro: clock.unix_micro + 1,
        ticks: 0,
    };
    catalog
        .publish_owner_change(&leaky, &node, later)
        .await
        .unwrap();
    let published = catalog.load(&name).await.unwrap();
    assert_eq!(published.room.message.metadata, "leak-check");
    assert!(
        published.room.message.version.is_none(),
        "the clock of a publication belongs to the fence hash, never to the room value"
    );
    assert_eq!(published.version, Some(later));
    // A retried create snapshot is not a room change: it moves neither the object nor the
    // fence, exactly as the whole-object `StoreRoom` re-publish of the stored value did.
    let mut snapshot = published.room.message.clone();
    snapshot.metadata = "stale-snapshot".into();
    catalog.publish_owner_room(&snapshot, &node).await.unwrap();
    let kept = catalog.load(&name).await.unwrap();
    assert_eq!(
        kept.room.message.metadata, "leak-check",
        "the older object must not replace the newer record"
    );
    assert_eq!(kept.version, Some(later));

    // Retirement takes the fence with the record: `DeleteRoom` leaves no ordering state
    // that a room recreated under this name would inherit.
    assert!(
        catalog
            .finish_generation(&name, &created.sid, &node)
            .await
            .unwrap()
    );
    let mut probe = redis::Client::open(url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let fence: Option<String> = redis::cmd("HGET")
        .arg(ROOM_VERSIONS_KEY)
        .arg(&name)
        .query_async(&mut probe)
        .await
        .unwrap();
    assert!(
        fence.is_none(),
        "a retired room leaves no reconcile fence behind"
    );

    // Simulate Go replacing only the public room while a Rust clock survives.
    let mut replacement = created.clone();
    replacement.sid = rtc_core::ids::new_sid("RM_");
    let _: () = redis::pipe()
        .hset("rooms", &name, prost::Message::encode_to_vec(&replacement))
        .ignore()
        .hset(
            ROOM_VERSIONS_KEY,
            &name,
            format!("{}:1:{}", i64::MAX, created.sid),
        )
        .ignore()
        .query_async(&mut probe)
        .await
        .unwrap();
    assert_eq!(catalog.load(&name).await.unwrap().version, None);
    let _: usize = redis::cmd("HSET")
        .arg("room_node_map")
        .arg(&name)
        .arg(&node)
        .query_async(&mut probe)
        .await
        .unwrap();
    replacement.metadata = "new generation".into();
    catalog
        .publish_owner_change(&replacement, &node, clock)
        .await
        .unwrap();
    let fresh = catalog.load(&name).await.unwrap();
    assert_eq!(fresh.version, Some(clock));
    assert_eq!(fresh.room.message.metadata, replacement.metadata);
    assert!(
        catalog
            .finish_generation(&name, &replacement.sid, &node)
            .await
            .unwrap()
    );
}
