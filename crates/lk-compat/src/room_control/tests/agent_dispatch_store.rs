//! The durable `agent_dispatch:<room>` hash.
//! Go stores each dispatch before making it visible. DeleteDispatch removes
//! its field, and DeleteRoom removes the remaining hash.

use super::*;
use crate::room_control::catalog::{AGENT_DISPATCH_PREFIX, stored_dispatch_value};
use redis::aio::MultiplexedConnection;

async fn probe(url: &str) -> MultiplexedConnection {
    redis::Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap()
}

async fn type_of(c: &mut MultiplexedConnection, key: &str) -> String {
    redis::cmd("TYPE")
        .arg(key)
        .query_async(&mut *c)
        .await
        .unwrap()
}

async fn pttl_ms(c: &mut MultiplexedConnection, key: &str) -> i64 {
    redis::cmd("PTTL")
        .arg(key)
        .query_async(&mut *c)
        .await
        .unwrap()
}

async fn exists(c: &mut MultiplexedConnection, key: &str) -> i64 {
    redis::cmd("EXISTS")
        .arg(key)
        .query_async(&mut *c)
        .await
        .unwrap()
}

/// Sorted (field, value) rows, so an assertion never depends on Redis'
/// unordered HGETALL reply.
async fn rows(c: &mut MultiplexedConnection, key: &str) -> Vec<(String, Vec<u8>)> {
    let mut pairs: Vec<(String, Vec<u8>)> = redis::cmd("HGETALL")
        .arg(key)
        .query_async(&mut *c)
        .await
        .unwrap();
    pairs.sort();
    pairs
}

fn dispatch_row(rows: &[(String, Vec<u8>)], id: &str) -> Result<pb::AgentDispatch, String> {
    let (_, raw) = rows.iter().find(|(field, _)| field == id).ok_or_else(|| {
        format!(
            "no {id} field among {:?}",
            rows.iter().map(|(f, _)| f).collect::<Vec<_>>()
        )
    })?;
    pb::AgentDispatch::decode(raw.as_slice()).map_err(|e| e.to_string())
}

/// The stored value is the dispatch minus its job list and nothing else
/// (`redisstore.go:854-859`), while the caller's live record keeps its jobs.
#[test]
fn stored_agent_dispatch_value_strips_only_the_job_list() {
    // Pin the literal the oracle uses: an expectation derived from the constant
    // could not fail when the constant itself drifts.
    assert_eq!(AGENT_DISPATCH_PREFIX, "agent_dispatch:");
    assert_eq!(
        format!("{AGENT_DISPATCH_PREFIX}dispatch-store"),
        "agent_dispatch:dispatch-store"
    );
    let attributes = [("tier".to_owned(), "gold".to_owned())]
        .into_iter()
        .collect();
    let live = pb::AgentDispatch {
        id: "AD_stored".into(),
        agent_name: "named".into(),
        room: "dispatch-store".into(),
        metadata: "context".into(),
        restart_policy: pb::JobRestartPolicy::JrpNever as i32,
        deployment: "prod".into(),
        attributes,
        thread_id: "AT_23456789ABCD".into(),
        thread_session_channel: 6,
        state: Some(pb::AgentDispatchState {
            jobs: vec![
                pb::Job {
                    id: "AJ_first".into(),
                    ..Default::default()
                },
                pb::Job {
                    id: "AJ_second".into(),
                    ..Default::default()
                },
            ],
            created_at: 1_700_000_000_123_456_789,
            deleted_at: 42,
            trigger: 0,
        }),
    };
    let stored = pb::AgentDispatch::decode(stored_dispatch_value(&live).as_slice()).unwrap();
    assert!(
        stored
            .state
            .as_ref()
            .expect("state is stored, not dropped")
            .jobs
            .is_empty(),
        "Do not store jobs with the dispatch (redisstore.go:856-859)"
    );
    assert_eq!(live.state.as_ref().unwrap().jobs.len(), 2);
    assert_eq!(stored.id, "AD_stored");
    assert_eq!(stored.agent_name, "named");
    assert_eq!(stored.room, "dispatch-store");
    assert_eq!(stored.metadata, "context");
    assert_eq!(stored.restart_policy, pb::JobRestartPolicy::JrpNever as i32);
    assert_eq!(stored.deployment, "prod");
    assert_eq!(stored.thread_id, live.thread_id);
    assert_eq!(stored.thread_session_channel, 6);
    assert_eq!(
        stored.attributes.get("tier").map(String::as_str),
        Some("gold")
    );
    let state = stored.state.unwrap();
    assert_eq!(state.created_at, 1_700_000_000_123_456_789);
    assert_eq!(state.deleted_at, 42, "only State.Jobs is stripped");
}

/// Opening an owner generation is what makes the dispatch set durable: a room
/// with no `agents` still gets the automatic unnamed record, an added dispatch
/// appends a field, a deleted dispatch keeps its field, and only deleting the
/// room removes the hash.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; real owner topics, public API and durable keyspace"]
async fn real_owner_generation_writes_and_retires_the_agent_dispatch_hash() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (mut app, net) = state(&node).await;
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    let mut probe = probe(&url).await;
    let failed = rtc_core::ids::new_sid("dispatch-refused-");
    redis::cmd("SET")
        .arg(format!("{AGENT_DISPATCH_PREFIX}{failed}"))
        .arg("wrong type")
        .query_async::<()>(&mut probe)
        .await
        .unwrap();
    control
        .create_room(pb::CreateRoomRequest {
            name: failed.clone(),
            node_id: node.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let listed = control
        .list_dispatches(pb::ListAgentDispatchRequest {
            room: failed.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        listed.agent_dispatches.is_empty(),
        "failed initial store must not publish a dispatch"
    );
    let empty = rtc_core::ids::new_sid("dispatch-empty-");
    let created = control
        .create_room(pb::CreateRoomRequest {
            name: empty.clone(),
            node_id: node.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(created.name, empty);
    let key = format!("{AGENT_DISPATCH_PREFIX}{empty}");
    assert_eq!(type_of(&mut probe, &key).await, "hash");
    assert_eq!(
        pttl_ms(&mut probe, &key).await,
        -1,
        "the agent store never sets an expiry"
    );
    let mut materialized = rows(&mut probe, &key).await;
    assert_eq!(
        materialized.len(),
        1,
        "an empty agents list still starts one unnamed dispatch (room.go:1902-1906)"
    );
    let (field, value) = materialized.pop().unwrap();
    assert!(field.starts_with("AD_"), "guid.AgentDispatchPrefix");
    let auto = pb::AgentDispatch::decode(value.as_slice()).unwrap();
    assert_eq!(auto.id, field, "the hash field is the record id");
    assert_eq!(auto.room, empty);
    assert!(auto.agent_name.is_empty());
    assert!(
        auto.state.as_ref().unwrap().created_at > 0,
        "State.CreatedAt is Unix nanoseconds (room.go:1864-1866)"
    );
    let listed = control
        .list_dispatches(pb::ListAgentDispatchRequest {
            room: empty.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(listed.agent_dispatches.len(), 1);
    assert_eq!(
        listed.agent_dispatches[0].id, auto.id,
        "the read API and the durable row describe one record"
    );

    let added = control
        .create_dispatch(pb::AgentDispatch {
            id: rtc_core::ids::new_sid("AD_"),
            room: empty.clone(),
            agent_name: "bk-agent".into(),
            metadata: "m1".into(),
            restart_policy: pb::JobRestartPolicy::JrpNever as i32,
            deployment: "prod".into(),
            attributes: [("tier".to_owned(), "gold".to_owned())].into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let stored = rows(&mut probe, &key).await;
    assert_eq!(stored.len(), 2, "CreateDispatch appends a field");
    let record = dispatch_row(&stored, &added.id).unwrap();
    assert_eq!(record.agent_name, "bk-agent");
    assert_eq!(record.metadata, "m1");
    assert_eq!(record.deployment, "prod");
    assert_eq!(
        record.attributes.get("tier").map(String::as_str),
        Some("gold")
    );
    assert!(record.state.unwrap().jobs.is_empty());

    control
        .delete_dispatch(pb::DeleteAgentDispatchRequest {
            room: empty.clone(),
            dispatch_id: added.id.clone(),
        })
        .await
        .unwrap();
    assert_eq!(
        rows(&mut probe, &key).await.len(),
        1,
        "DeleteDispatch must remove the persisted record"
    );
    let listed = control
        .list_dispatches(pb::ListAgentDispatchRequest {
            room: empty.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(listed.agent_dispatches.len(), 1);

    let named = rtc_core::ids::new_sid("dispatch-named-");
    control
        .create_room(pb::CreateRoomRequest {
            name: named.clone(),
            node_id: node.clone(),
            agents: vec![
                pb::RoomAgentDispatch {
                    agent_name: "named".into(),
                    metadata: "context".into(),
                    deployment: "prod".into(),
                    attributes: [("tier".to_owned(), "gold".to_owned())].into(),
                    ..Default::default()
                },
                pb::RoomAgentDispatch {
                    deployment: "bad_name".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        })
        .await
        .unwrap();
    let named_key = format!("{AGENT_DISPATCH_PREFIX}{named}");
    let named_rows = rows(&mut probe, &named_key).await;
    assert_eq!(
        named_rows.len(),
        1,
        "the fallback only applies to an empty list, and an invalid deployment stores nothing (room.go:1883-1884, :1908-1912)"
    );
    let record = pb::AgentDispatch::decode(named_rows[0].1.as_slice()).unwrap();
    assert_eq!(record.agent_name, "named");
    assert_eq!(record.metadata, "context");
    assert_eq!(record.deployment, "prod");
    assert_eq!(record.room, named);

    for room in [failed, empty.clone(), named.clone()] {
        control
            .delete_room(pb::DeleteRoomRequest { room: room.clone() })
            .await
            .unwrap();
        assert_eq!(
            exists(&mut probe, &format!("{AGENT_DISPATCH_PREFIX}{room}")).await,
            0,
            "DeleteRoom pipes DEL on the dispatch key (redisstore.go:255)"
        );
    }
    app.manager.close_all().await;
    control.shutdown().await.unwrap();
    net.shutdown();
}
