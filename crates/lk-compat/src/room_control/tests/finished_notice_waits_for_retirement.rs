//! A finished room's notice waits for the record that says the room exists.
//!
//! `ListRooms` is a plain read of the `rooms` hash (`room_control/mod.rs:1004-1026` ->
//! `catalog.rs:267-301`), and a closed room stops being listed only when the reconciliation pump's
//! terminal branch reaches `catalog.finish_generation` (`room_control/mod.rs:1174-1187`). Until
//! `a8d911e`'s round the candidate published `room_finished` from inside the room actor's close, i.e.
//! *before* that retirement: livekit-docs
//! `server/evidence/2026-12-12/spec0077-368bq-listrooms-linger-after-finish` measured the row still
//! listed at notice+0 in 24 of 24 candidate legs (last seen 3-9 ms, gone by 10 ms) against 0 of 24
//! oracle legs, where `Room.OnClose` queues the notice and deletes the record synchronously in the
//! same goroutine (`roommanager.go:700-712`, `redisstore.go:245-260`). Inside that window a consumer
//! that trusts the notice and calls the room gets `503 unavailable` after ~3.0 s instead of the
//! oracle's `404 not_found` in 1 ms.
//!
//! So `RoutingEvents::emit` parks a `RoomFinished` in its own generation's ledger record and the pump
//! publishes it when it acknowledges the terminal snapshot — a point that is only reachable once
//! `finish_generation` has returned. These tests pin the four things that make that safe: the ordering
//! itself, one publication per generation however the retirement goes, no loss when the pump ends
//! around a parked retirement, and no hold at all when there is no pump to release it (the standalone
//! `webhook-tls.mjs` / `room-create-contract` shape, where `RoomControl` does not exist).
//!
//! Every ordering here is constructed with `RoomCatalog`'s test-only `finish_cas_gate`, which parks the
//! retirement between its read and its fenced `HDEL`. No test asserts a duration.

use super::*;
use redis::aio::MultiplexedConnection;
use rtc_core::events::{EngineEvent, EventSink};

/// What the routing authority handed downstream, in the order it handed it: `(event, room name, sid)`.
type Seen = Arc<std::sync::Mutex<Vec<(&'static str, String, String)>>>;

/// Stands in for the webhook layer: it records what the routing authority published, in order.
#[derive(Clone, Default)]
struct Notices {
    seen: Seen,
}

impl Notices {
    fn count(&self, event: &str, sid: &str) -> usize {
        self.seen
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter(|(name, _, seen)| *name == event && seen == sid)
            .count()
    }
    fn room_finished(&self) -> Vec<String> {
        self.seen
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter(|(name, _, _)| *name == "room_finished")
            .map(|(_, _, sid)| sid.clone())
            .collect()
    }
}

impl EventSink for Notices {
    fn emit(&self, event: EngineEvent) {
        let (name, room) = match &event {
            EngineEvent::RoomStarted { room } => ("room_started", room),
            EngineEvent::RoomFinished { room, .. } => ("room_finished", room),
            _ => return,
        };
        self.seen.lock().unwrap_or_else(|p| p.into_inner()).push((
            name,
            room.name.0.clone(),
            room.sid.0.clone(),
        ));
    }
}

/// `state_profile` with the recorder in the routing path instead of `NullSink`.
async fn notices_state(node: &str) -> (Notices, AppState, NetRouter) {
    let mut cfg = crate::test_support::config();
    cfg.node_id = node.into();
    cfg.enable_psrpc_for_get_list_participants = false;
    let local = std::net::Ipv4Addr::LOCALHOST.into();
    let net = NetRouter::start(NetConfig {
        udp_enabled: false,
        udp_port: None,
        port_range: (0, 0),
        tcp_port: None,
        interfaces: vec![LocalInterface {
            bind: local,
            advertise: local,
        }],
    })
    .await
    .unwrap();
    let notices = Notices::default();
    (
        notices.clone(),
        crate::state::CompatServices::new(Arc::new(cfg)).assemble(net.clone(), Arc::new(notices)),
        net,
    )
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

/// Park the next retirement between its read of `rooms:<name>` and its fenced `HDEL`.
async fn park_retirement(
    catalog: &Arc<crate::room_control::catalog::RoomCatalog>,
) -> Arc<ProjectionGate> {
    let gate = Arc::new(ProjectionGate {
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Semaphore::new(0),
    });
    *catalog.finish_cas_gate.lock().unwrap() = Some(gate.clone());
    gate
}

/// Wait for the room's own idle tick to carry it into the retirement, then settle the notice.
async fn wait_for_finished(notices: &Notices, sid: &str, seconds: u64) -> bool {
    tokio::time::timeout(Duration::from_secs(seconds), async {
        while notices.count("room_finished", sid) == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .is_ok()
}

/// A room that closes on its own: the notice is published only after the row is gone, once, and with
/// the SID that finished.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; real idle close through the reconciliation pump"]
async fn a_naturally_closing_room_publishes_room_finished_after_its_retirement() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (notices, mut state, net) = notices_state(&node).await;
    let control = state
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    let catalog = control.allocator.catalog.clone();
    let mut rows = probe(&url).await;

    // Parked before the create, so the room's own idle tick is certain to meet the gate: the ordering
    // graded below is constructed, not raced.
    let gate = park_retirement(&catalog).await;
    let room = rtc_core::ids::new_sid("bu-finish-");
    let created = control
        .create_room(pb::CreateRoomRequest {
            name: room.clone(),
            node_id: node.clone(),
            empty_timeout: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(notices.count("room_started", &created.sid), 1);
    assert_eq!(
        notices.count("room_finished", &created.sid),
        0,
        "the room is still open"
    );

    tokio::time::timeout(Duration::from_secs(20), gate.entered.notified())
        .await
        .expect("the idle tick closed the room and its retirement reached the fenced delete");

    // This is the divergence: the actor has closed the room and the pump holds its record, but the
    // webhook layer must not have been told yet.
    assert_eq!(
        notices.count("room_finished", &created.sid),
        0,
        "a notice published while the row is still listed is what the oracle never does"
    );
    assert_eq!(
        hexists(&mut rows, "rooms", &room).await,
        1,
        "and the row really is still there at that instant, so this is an ordering claim rather than \
         a probe that simply lost a race"
    );

    gate.release.add_permits(1);
    assert!(
        wait_for_finished(&notices, &created.sid, 20).await,
        "the retirement completing is what publishes the notice"
    );
    assert_eq!(
        hexists(&mut rows, "rooms", &room).await,
        0,
        "by then the record is gone"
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
        "so no ListRooms can still answer for the finished room"
    );
    assert_eq!(notices.room_finished(), vec![created.sid.clone()]);

    // The name is reusable and the fresh generation is a separate notice, not a second copy of the old.
    let again = control
        .create_room(pb::CreateRoomRequest {
            name: room.clone(),
            node_id: node.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_ne!(again.sid, created.sid);
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(
        notices.count("room_finished", &created.sid),
        1,
        "the retired generation published once and its notice does not follow the name"
    );
    assert_eq!(notices.count("room_finished", &again.sid), 0);
    assert_eq!(notices.count("room_started", &again.sid), 1);

    control
        .delete_room(pb::DeleteRoomRequest { room: room.clone() })
        .await
        .unwrap();
    assert!(
        wait_for_finished(&notices, &again.sid, 20).await,
        "an explicit DeleteRoom finishes its generation too"
    );
    assert_eq!(
        hexists(&mut rows, "rooms", &room).await,
        0,
        "and the fence still leaves a live generation alone only while it is live"
    );
    assert_eq!(notices.count("room_finished", &again.sid), 1);
    assert_eq!(notices.count("room_finished", &created.sid), 1);

    state.manager.close_all().await;
    control.shutdown().await.unwrap();
    net.shutdown();
}

/// A retirement that has to retry its compare-and-delete publishes one notice, after the row is gone.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; real retirement CAS retry"]
async fn a_retirement_that_retries_its_compare_and_delete_publishes_one_notice() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (notices, mut state, net) = notices_state(&node).await;
    let control = state
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    let catalog = control.allocator.catalog.clone();
    let mut rows = probe(&url).await;

    let gate = park_retirement(&catalog).await;
    let room = rtc_core::ids::new_sid("bu-retry-");
    let created = control
        .create_room(pb::CreateRoomRequest {
            name: room.clone(),
            node_id: node.clone(),
            empty_timeout: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), gate.entered.notified())
        .await
        .expect("the idle close reached the retirement");
    assert_eq!(
        notices.count("room_finished", &created.sid),
        0,
        "a retirement that has not landed yet has not published anything"
    );

    // The owner's last store moving the value the retirement is comparing: the retry loop re-reads and
    // deletes the value that moved, so this generation retires on its second attempt.
    let mut moved = catalog.load(&room).await.unwrap().room.message;
    moved.metadata = "bu-terminal-store".into();
    catalog
        .publish_owner_change(&moved, &node, rtc_core::model::TimedVersion::now())
        .await
        .unwrap();
    gate.release.add_permits(1);

    assert!(
        wait_for_finished(&notices, &created.sid, 20).await,
        "the notice rides the attempt that actually retired the record"
    );
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(
        notices.count("room_finished", &created.sid),
        1,
        "one generation, one notice, however many times its retirement was attempted"
    );
    assert_eq!(hexists(&mut rows, "rooms", &room).await, 0);
    assert_eq!(hexists(&mut rows, "room_node_map", &room).await, 0);

    state.manager.close_all().await;
    control.shutdown().await.unwrap();
    net.shutdown();
}

/// A pump that ends with the retirement still parked publishes what it was holding, once.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; pump ending around a parked retirement"]
async fn a_pump_that_ends_before_the_retirement_lands_still_publishes_the_notice() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (notices, mut state, net) = notices_state(&node).await;
    let control = state
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    let catalog = control.allocator.catalog.clone();
    let mut rows = probe(&url).await;

    let gate = park_retirement(&catalog).await;
    let room = rtc_core::ids::new_sid("bu-strand-");
    let created = control
        .create_room(pb::CreateRoomRequest {
            name: room.clone(),
            node_id: node.clone(),
            empty_timeout: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), gate.entered.notified())
        .await
        .expect("the idle close reached the retirement");
    assert_eq!(notices.count("room_finished", &created.sid), 0);

    // Never release the gate: the drain budget expires, the pump is abandoned, and the notice must not
    // go with it. Holding it is a window, not a bet on the retirement succeeding.
    let detached = state.routing_events.detach().await;
    assert!(
        wait_for_finished(&notices, &created.sid, 20).await,
        "a notice held by a pump that ended is published anyway (detach said {:?})",
        detached.as_ref().err().map(|e| e.code.clone())
    );
    gate.release.add_permits(1);
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        notices.count("room_finished", &created.sid),
        1,
        "and the retirement that lands afterwards does not publish it a second time"
    );

    let _ = catalog.finish_generation(&room, &created.sid, &node).await;
    assert_eq!(
        hexists(&mut rows, "rooms", &room).await,
        0,
        "the row is retireable by hand, which is only true because the notice was not the fence"
    );

    state.manager.close_all().await;
    let _ = control.shutdown().await;
    net.shutdown();
}

/// No routing authority means no pump, which means nothing may wait: standalone mode (no `redis:`
/// section, so `RoomControl` is never built) delivers the notice exactly as it always did.
#[tokio::test]
async fn a_notice_with_no_pump_attached_is_published_immediately() {
    let node = rtc_core::ids::new_sid("ND_");
    let (notices, _state, net) = notices_state(&node).await;
    let room = rtc_core::model::RoomInfo {
        turn_password: String::new(),
        sid: rtc_core::ids::RoomSid("RM_bu_standalone".into()),
        name: rtc_core::ids::RoomName("bu-standalone".into()),
        empty_timeout_s: 0,
        departure_timeout_s: 0,
        max_participants: 0,
        creation_time_s: 0,
        creation_time_ms: 0,
        metadata: String::new(),
        num_participants: 0,
        num_publishers: 0,
        active_recording: false,
        enabled_codecs: vec![],
        version: Default::default(),
    };
    _state
        .routing_events
        .emit(EngineEvent::RoomStarted { room: room.clone() });
    _state.routing_events.emit(EngineEvent::RoomFinished {
        room: room.clone(),
        reason: rtc_core::events::RoomEndReason::IdleTimeout,
    });
    assert_eq!(notices.count("room_started", &room.sid.0), 1);
    assert_eq!(
        notices.count("room_finished", &room.sid.0),
        1,
        "nothing holds a notice when no pump exists to release it, because every unowned room would \
         otherwise lose its own"
    );
    net.shutdown();
}
