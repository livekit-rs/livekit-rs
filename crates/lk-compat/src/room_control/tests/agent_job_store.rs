//! The durable `agent_job:<room>` hash.
//!
//! `redisstore.go:910-935` writes one HSET per job a dispatch of this room
//! actually assigned to a worker: it clones the job, clears the clone's `Room`,
//! reduces `Participant` to the identity alone, marshals that and never sets an
//! expiry. The only production call site is `room.go:1836` inside
//! `handleNewJobs`, which runs on the state a real worker returned, discards the
//! store outcome, and is reached only when a worker accepted the assignment.
//! `DeleteAgentJob` (`redisstore.go:937-944`) has no production caller, so a row
//! outlives dispatch deletion and only the room's retirement
//! (`redisstore.go:256`) removes the key.

use super::*;
use crate::room_control::catalog::{AGENT_JOB_PREFIX, stored_job_value};
use redis::aio::MultiplexedConnection;

/// An assignment as `worker.go:405-485` hands it back: the dispatch's identity
/// fields, the room it belongs to, the participant the job serves, and a running
/// state stamped with the worker that took it.
fn assigned_job(room: &str, job_id: &str, worker_id: &str) -> pb::Job {
    pb::Job {
        id: job_id.into(),
        r#type: pb::JobType::JtParticipant as i32,
        room: Some(pb::Room {
            sid: "RM_bl".into(),
            name: room.into(),
            creation_time: 1_700_000_000,
            ..Default::default()
        }),
        participant: Some(pb::ParticipantInfo {
            sid: "PA_bl".into(),
            identity: "bl-participant".into(),
            name: "bl-name".into(),
            metadata: "bl-metadata".into(),
            kind: 1,
            ..Default::default()
        }),
        namespace: "bl-ns".into(),
        metadata: "bl-context".into(),
        agent_name: "bl-agent".into(),
        state: Some(pb::JobState {
            status: pb::JobStatus::JsRunning as i32,
            started_at: 1_700_000_001_000_000_000,
            updated_at: 1_700_000_001_000_000_000,
            participant_identity: "bl-participant".into(),
            worker_id: worker_id.into(),
            ..Default::default()
        }),
        dispatch_id: "AD_bl".into(),
        enable_recording: true,
        deployment: "bl-prod".into(),
        attributes: [("tier".to_owned(), "gold".to_owned())].into(),
        enable_redaction: true,
        thread_id: "AT_23456789ABCD".into(),
        thread_session_channel: 6,
        created_at: 0,
    }
}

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

async fn hexists(c: &mut MultiplexedConnection, key: &str, field: &str) -> i64 {
    redis::cmd("HEXISTS")
        .arg(key)
        .arg(field)
        .query_async(&mut *c)
        .await
        .unwrap()
}

/// Sorted (field, value) rows, so no assertion depends on Redis' unordered reply.
async fn rows(c: &mut MultiplexedConnection, key: &str) -> Vec<(String, Vec<u8>)> {
    let mut pairs: Vec<(String, Vec<u8>)> = redis::cmd("HGETALL")
        .arg(key)
        .query_async(&mut *c)
        .await
        .unwrap();
    pairs.sort();
    pairs
}

/// The value the catalog writes is the job minus its `Room`, with `Participant`
/// reduced to the identity alone (`redisstore.go:917-927`) while every other
/// field, including the live `State`, is stored verbatim.
#[test]
fn stored_agent_job_value_drops_the_room_and_keeps_only_the_identity() {
    // Pin the literal the oracle uses: an expectation derived from the constant
    // could not fail when the constant itself drifts.
    assert_eq!(AGENT_JOB_PREFIX, "agent_job:");
    assert_eq!(
        format!("{AGENT_JOB_PREFIX}job-store"),
        "agent_job:job-store"
    );
    let live = assigned_job("job-store", "AJ_stored", "AW_bl");
    let stored = pb::Job::decode(stored_job_value(&live).as_slice()).unwrap();
    assert!(
        stored.room.is_none(),
        "the room is the hash key, so it never appears in the value"
    );
    let participant = stored
        .participant
        .as_ref()
        .expect("a participant job keeps its participant");
    assert_eq!(participant.identity, "bl-participant");
    assert!(
        participant.sid.is_empty()
            && participant.name.is_empty()
            && participant.metadata.is_empty()
            && participant.state == 0
            && participant.kind == 0
            && participant.joined_at == 0
            && participant.client_protocol == 0,
        "only the identity survives the reduction (redisstore.go:921-925)"
    );
    assert_eq!(stored.id, "AJ_stored");
    assert_eq!(stored.r#type, pb::JobType::JtParticipant as i32);
    assert_eq!(stored.namespace, "bl-ns");
    assert_eq!(stored.metadata, "bl-context");
    assert_eq!(stored.agent_name, "bl-agent");
    assert_eq!(stored.dispatch_id, "AD_bl");
    assert!(stored.enable_recording);
    assert_eq!(stored.deployment, "bl-prod");
    assert_eq!(
        stored.attributes.get("tier").map(String::as_str),
        Some("gold")
    );
    assert!(stored.enable_redaction);
    assert_eq!(stored.thread_id, live.thread_id);
    assert_eq!(stored.thread_session_channel, 6);
    let state = stored.state.expect("the live state is stored");
    assert_eq!(state.status, pb::JobStatus::JsRunning as i32);
    assert_eq!(state.started_at, 1_700_000_001_000_000_000);
    assert_eq!(state.updated_at, state.started_at);
    assert_eq!(state.worker_id, "AW_bl");
    assert_eq!(state.participant_identity, "bl-participant");
    // The projection leaves the caller's live record alone.
    assert_eq!(live.room.as_ref().unwrap().name, "job-store");
    assert_eq!(live.participant.as_ref().unwrap().sid, "PA_bl");

    // A participant-less job keeps no participant rather than an empty one.
    let bare = pb::Job {
        id: "AJ_bare".into(),
        ..Default::default()
    };
    let stored = pb::Job::decode(stored_job_value(&bare).as_slice()).unwrap();
    assert!(stored.participant.is_none());
    assert!(stored.room.is_none());
    assert_eq!(stored.id, "AJ_bare");
}

/// Assigning a job creates the hash, deleting the dispatch leaves the row alone,
/// a second job appends a field, and only the room's retirement removes the key.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; real store path and durable keyspace"]
async fn agent_job_hash_survives_dispatch_delete_and_dies_with_the_room() {
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (mut app, net) = state(&node).await;
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    // The bridge stores through the handle the assembler binds, which is the same
    // catalog the room records write through.
    app.agents().bind_job_store(control.catalog());
    let mut probe = probe(&url).await;

    let room = rtc_core::ids::new_sid("job-store-");
    control
        .create_room(pb::CreateRoomRequest {
            name: room.clone(),
            node_id: node.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let key = format!("{AGENT_JOB_PREFIX}{room}");
    assert_eq!(
        exists(&mut probe, &key).await,
        0,
        "a room with no assigned job has no key on either engine"
    );

    let dispatch = control
        .create_dispatch(pb::AgentDispatch {
            id: rtc_core::ids::new_sid("AD_"),
            room: room.clone(),
            agent_name: "bl-agent".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        exists(&mut probe, &key).await,
        0,
        "the dispatch is durable on its own; nothing was assigned yet"
    );

    let first = assigned_job(&room, "AJ_first", "AW_one");
    control.catalog().store_agent_job(&first).await.unwrap();
    assert_eq!(type_of(&mut probe, &key).await, "hash");
    assert_eq!(
        pttl_ms(&mut probe, &key).await,
        -1,
        "the agent job store never sets an expiry"
    );
    let stored = rows(&mut probe, &key).await;
    assert_eq!(stored.len(), 1);
    let (field, value) = &stored[0];
    assert_eq!(*field, "AJ_first", "HSET keys the row by job id");
    let record = pb::Job::decode(value.as_slice()).unwrap();
    assert!(record.room.is_none(), "field 3 is cleared");
    assert_eq!(record.dispatch_id, "AD_bl");
    assert_eq!(record.agent_name, "bl-agent");
    assert_eq!(
        record.participant.as_ref().map(|p| p.identity.as_str()),
        Some("bl-participant")
    );
    assert_eq!(
        record
            .participant
            .as_ref()
            .map(|p| p.sid.is_empty() && p.name.is_empty()),
        Some(true)
    );
    assert_eq!(
        record.state.as_ref().unwrap().status,
        pb::JobStatus::JsRunning as i32
    );

    control
        .delete_dispatch(pb::DeleteAgentDispatchRequest {
            room: room.clone(),
            dispatch_id: dispatch.id.clone(),
        })
        .await
        .unwrap();
    assert_eq!(
        rows(&mut probe, &key).await.len(),
        1,
        "DeleteDispatch never reaches DeleteAgentJob, so the row outlives it"
    );

    let second = assigned_job(&room, "AJ_second", "AW_two");
    control.catalog().store_agent_job(&second).await.unwrap();
    assert_eq!(
        rows(&mut probe, &key).await.len(),
        2,
        "the hash accumulates one field per assigned job"
    );

    // `redisstore.go:912-915` returns before writing when the job carries no room.
    let keyless = pb::Job {
        id: "AJ_keyless".into(),
        ..Default::default()
    };
    let error = control
        .catalog()
        .store_agent_job(&keyless)
        .await
        .expect_err("a job with no room cannot be keyed");
    assert!(
        error.to_string().contains("no room"),
        "the refusal names the missing key: {error}"
    );

    control
        .delete_room(pb::DeleteRoomRequest { room: room.clone() })
        .await
        .unwrap();
    assert_eq!(
        exists(&mut probe, &key).await,
        0,
        "DeleteRoom pipes DEL agent_job:<room> (redisstore.go:256)"
    );

    app.manager.close_all().await;
    control.shutdown().await.unwrap();
    net.shutdown();
}

/// The bridge, not the test, performs the write: a worker that accepts an
/// availability offer makes the production commit path create the row, which is
/// the exact behaviour the candidate lacked before `bridge.rs:348-357`.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; real worker assignment through the bridge"]
async fn a_real_accepted_assignment_writes_the_agent_job_hash() {
    use crate::agent::registry::{Outbound, Registration};
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (mut app, net) = state(&node).await;
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    app.agents().bind_job_store(control.catalog());
    let mut probe = probe(&url).await;

    let mut registration = Registration::from_request(
        "AW_bridge".into(),
        1,
        &pb::RegisterWorkerRequest {
            agent_name: "bridge-agent".into(),
            ..Default::default()
        },
    )
    .unwrap();
    // The assignment token is minted against the worker's own key, so an
    // unbacked key silently drops the assignment before it reaches the store.
    registration.api_key = app.keys.single_api_key().expect("devkey").to_owned();
    let (tx, mut outgoing) = tokio::sync::mpsc::channel::<Outbound>(4);
    app.agents().registry.register(registration, tx).unwrap();

    let room = rtc_core::ids::new_sid("bridge-job-");
    control
        .create_room(pb::CreateRoomRequest {
            name: room.clone(),
            node_id: node.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let key = format!("{AGENT_JOB_PREFIX}{room}");
    control
        .create_dispatch(pb::AgentDispatch {
            id: rtc_core::ids::new_sid("AD_"),
            room: room.clone(),
            agent_name: "bridge-agent".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        exists(&mut probe, &key).await,
        0,
        "a dispatch with no accepted assignment stores nothing"
    );

    let offer = tokio::time::timeout(std::time::Duration::from_secs(5), outgoing.recv())
        .await
        .expect("the bridge offers the dispatch to the registered worker")
        .unwrap();
    let Some(pb::server_message::Message::Availability(availability)) =
        offer.message.message.clone()
    else {
        panic!("expected an availability offer, got {:?}", offer.message)
    };
    let job_id = availability
        .job
        .as_ref()
        .expect("offer carries a job")
        .id
        .clone();
    let _ = offer.written.send(Ok(()));
    app.agents()
        .registry
        .availability(
            "AW_bridge",
            pb::AvailabilityResponse {
                job_id: job_id.clone(),
                available: true,
                participant_identity: "bridge-identity".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let assignment = tokio::time::timeout(std::time::Duration::from_secs(5), outgoing.recv())
        .await
        .expect("an accepted offer is followed by the assignment")
        .unwrap();
    assert!(
        matches!(
            assignment.message.message,
            Some(pb::server_message::Message::Assignment(_))
        ),
        "expected an assignment, got {:?}",
        assignment.message
    );
    let _ = assignment.written.send(Ok(()));

    let stored = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let rows = rows(&mut probe, &key).await;
            if !rows.is_empty() {
                return rows;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the accepted assignment is durable (room.go:1836)");
    assert_eq!(type_of(&mut probe, &key).await, "hash");
    assert_eq!(pttl_ms(&mut probe, &key).await, -1);
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].0, job_id);
    let record = pb::Job::decode(stored[0].1.as_slice()).unwrap();
    assert!(record.room.is_none(), "field 3 is cleared");
    assert_eq!(record.r#type, pb::JobType::JtRoom as i32);
    assert_eq!(record.agent_name, "bridge-agent");
    // An API-created dispatch launches a room job with no participant, exactly as
    // the paired oracle row shows; the identity the worker returned lives in the
    // state, which is stored verbatim.
    assert!(
        record.participant.is_none(),
        "no participant to reduce when the launch had none"
    );
    let state = record.state.expect("the accepted state is stored");
    assert_eq!(state.status, pb::JobStatus::JsRunning as i32);
    assert_eq!(state.participant_identity, "bridge-identity");
    assert_eq!(state.worker_id, "AW_bridge");
    assert!(state.started_at > 0 && state.updated_at > 0);
    assert_eq!(state.ended_at, 0, "the job is still running");

    control
        .delete_room(pb::DeleteRoomRequest { room: room.clone() })
        .await
        .unwrap();
    assert_eq!(
        exists(&mut probe, &key).await,
        0,
        "retiring the room is what removes the assignment the worker accepted"
    );

    app.manager.close_all().await;
    control.shutdown().await.unwrap();
    net.shutdown();
}

/// The write is asynchronous with the retirement on both engines, and the cost is
/// shared rather than invented here. `room.go:1792-1806` runs `handleNewJobs` on a
/// goroutine of its own and `roommanager.go:202-211` issues the store deletion from
/// another, so an availability answer that resolves after the pipeline re-creates
/// `agent_job:<room>` for a room that no longer exists: the oracle did it 4.79 s after
/// the release, the candidate 53 ms (`logs/race/race3-go-delete.json`,
/// `logs/race/race3-rust-delete.json`). Nothing cleans that row afterwards:
/// `redisstore.go:245-248` returns before the pipeline when the room row is already
/// gone, so a second `DeleteRoom` is refused with `not_found` on both engines and the
/// orphan survives (`logs/race/race3-*-deletetwice.json`); only a room of the same name,
/// retiring, takes a row it never assigned (`logs/race/race3-*-recreate.json`). This leg
/// pins all three outcomes through the production bridge, with the answer withheld until
/// the retirement is witnessed.
#[tokio::test]
#[ignore = "requires dedicated CLUSTER_CONTROL_REDIS_URL; real bridge acceptance across a retirement"]
async fn an_acceptance_that_lands_after_the_retirement_orphans_the_hash() {
    use crate::agent::registry::{Outbound, Registration};
    let url = std::env::var("CLUSTER_CONTROL_REDIS_URL").expect("exclusive broker");
    let node = rtc_core::ids::new_sid("ND_");
    let (mut app, net) = state(&node).await;
    let control = app
        .enable_room_control_component(actual_bus(&url).await, config(&node, &url))
        .await
        .unwrap();
    app.agents().bind_job_store(control.catalog());
    let mut probe = probe(&url).await;

    let mut registration = Registration::from_request(
        "AW_late".into(),
        1,
        &pb::RegisterWorkerRequest {
            agent_name: "late-agent".into(),
            ..Default::default()
        },
    )
    .unwrap();
    registration.api_key = app.keys.single_api_key().expect("devkey").to_owned();
    let (tx, mut outgoing) = tokio::sync::mpsc::channel::<Outbound>(4);
    app.agents().registry.register(registration, tx).unwrap();

    let room = rtc_core::ids::new_sid("late-");
    let first = control
        .create_room(pb::CreateRoomRequest {
            name: room.clone(),
            node_id: node.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    control
        .create_dispatch(pb::AgentDispatch {
            id: rtc_core::ids::new_sid("AD_"),
            room: room.clone(),
            agent_name: "late-agent".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let key = format!("{AGENT_JOB_PREFIX}{room}");

    let offer = tokio::time::timeout(std::time::Duration::from_secs(5), outgoing.recv())
        .await
        .expect("the bridge offers the dispatch to the registered worker")
        .unwrap();
    let Some(pb::server_message::Message::Availability(availability)) =
        offer.message.message.clone()
    else {
        panic!("expected an availability offer, got {:?}", offer.message)
    };
    let job_id = availability
        .job
        .as_ref()
        .expect("offer carries a job")
        .id
        .clone();
    let _ = offer.written.send(Ok(()));

    // A live worker keeps draining its socket, and the bridge only reaches the
    // store once the assignment that follows the acceptance has been written
    // back, so this leg reads like one. The pairing shows both engines still
    // deliver that assignment for the retired room (`assignment_seen` is true on
    // both sides of `logs/race/race3-*-delete.json`); nothing here depends on
    // that.
    tokio::spawn(async move {
        while let Some(message) = outgoing.recv().await {
            let _ = message.written.send(Ok(()));
        }
    });

    // Retire first, and prove the keyspace saw it before any answer exists. The
    // worker holds the offer, so the ordering is constructed rather than raced.
    control
        .delete_room(pb::DeleteRoomRequest { room: room.clone() })
        .await
        .unwrap();
    assert_eq!(
        exists(&mut probe, &key).await,
        0,
        "nothing was assigned while the room lived"
    );
    assert_eq!(
        hexists(&mut probe, "rooms", &room).await,
        0,
        "the room row is gone"
    );

    app.agents()
        .registry
        .availability(
            "AW_late",
            pb::AvailabilityResponse {
                job_id: job_id.clone(),
                available: true,
                participant_identity: "late-identity".into(),
                ..Default::default()
            },
        )
        .unwrap();
    let stored = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let rows = rows(&mut probe, &key).await;
            if !rows.is_empty() {
                return rows;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("an acceptance that arrives after the retirement is written anyway, as on the oracle");
    assert_eq!(type_of(&mut probe, &key).await, "hash");
    assert_eq!(
        pttl_ms(&mut probe, &key).await,
        -1,
        "the re-created key carries no expiry, because the writer never set one"
    );
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].0, job_id);
    let record = pb::Job::decode(stored[0].1.as_slice()).unwrap();
    assert!(
        record.room.is_none(),
        "the projection is the same for a room that no longer exists"
    );
    assert_eq!(
        record.state.as_ref().expect("state").status,
        pb::JobStatus::JsRunning as i32
    );
    assert_eq!(
        hexists(&mut probe, "rooms", &room).await,
        0,
        "the write does not resurrect the room, only its job hash"
    );

    let error = control
        .delete_room(pb::DeleteRoomRequest { room: room.clone() })
        .await
        .expect_err("a room the store has forgotten cannot be deleted again");
    assert_eq!(error.code, "not_found");
    assert_eq!(
        exists(&mut probe, &key).await,
        1,
        "the refusal happens before the pipeline, so the orphan survives the retry"
    );

    let again = control
        .create_room(pb::CreateRoomRequest {
            name: room.clone(),
            node_id: node.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_ne!(again.sid, first.sid, "the same name is a new incarnation");
    assert_eq!(
        exists(&mut probe, &key).await,
        1,
        "opening a room of that name does not erase what the previous one left"
    );
    control
        .delete_room(pb::DeleteRoomRequest { room: room.clone() })
        .await
        .unwrap();
    assert_eq!(
        exists(&mut probe, &key).await,
        0,
        "the retirement is keyed by name, so the new incarnation clears the old row"
    );

    app.manager.close_all().await;
    control.shutdown().await.unwrap();
    net.shutdown();
}
