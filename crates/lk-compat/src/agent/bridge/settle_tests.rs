// SPEC-0079 U1b §8 (bridge side): every emitted launch must report EXACTLY ONE
// terminal settle to the room actor, whatever happened to it. The actor registers
// `launch_id` as in-flight when it queues the effect, so a missing settle pins the
// dispatch un-finished forever (the cap can never evict it) and a duplicate settle
// would be silently tolerated by the idempotent handler -- neither is observable
// from actor state alone. These tests therefore count the reports the bridge
// actually emits. The harness drives the bridge without its run loop, so
// completed reports remain in the JoinSet until the assertions run.
//
// Terminal shapes covered here mirror Go's `jobsLaunching()` pending channel, which
// closes when the LaunchJob incremental dispatcher finishes regardless of outcome:
// no worker group (no-match), dropped before any job existed (deleted/closed), a
// real fanned-out job still owned, several concurrent launches on one dispatch, and
// a settle whose delivery to the actor fails.
use super::*;
use crate::agent::registry::{Outbound, Registration};
use rtc_core::ids::ProjectId;
use rtc_core::model::RoomInfo;
use rtc_runtime::api::{AgentDispatchRecord, AgentLaunch};
use std::time::Duration;

/// A bridge wired to the real `RoomManager`, with no worker registered yet, driven
/// by direct `runtime_event`/`reap_tombstones` calls instead of the run loop, so the
/// settle accounting is deterministic rather than scheduling-dependent.
fn harness(state: &crate::state::AppState) -> Bridge {
    let (_runtime_tx, runtime_rx) = mpsc::channel(8);
    let (_workers_tx, workers_rx) = mpsc::channel(8);
    let (_stop, stopped) = watch::channel(false);
    Bridge::new(
        state.manager.clone(),
        Registry::new(super::super::registry::Limits::default()),
        state.tokens.clone(),
        runtime_rx,
        workers_rx,
        stopped,
        super::super::service::ServiceConfig::default(),
        Arc::new(Mutex::new(None)),
    )
}

fn dispatch(id: &str, agent_name: &str) -> AgentDispatchRecord {
    AgentDispatchRecord {
        jobs: Vec::new(),
        id: id.into(),
        agent_name: agent_name.into(),
        room: "settle-room".into(),
        metadata: String::new(),
        restart_policy: 0,
        deployment: String::new(),
        attributes: std::collections::BTreeMap::new(),
        created_at_ns: 1,
        thread_id: String::new(),
        thread_session_channel: 0,
    }
}

fn launch_event(
    key: &RoomKey,
    room: &RoomInfo,
    dispatch: AgentDispatchRecord,
    launch_id: u64,
) -> AgentWorkEvent {
    AgentWorkEvent::Launch(Box::new(AgentLaunch {
        key: key.clone(),
        room: room.clone(),
        dispatch,
        participant: None,
        job_type: 0,
        launch_id,
    }))
}

/// A ready room worker for `agent_name`, so the non-cluster fan-out finds a group.
fn register_worker(bridge: &mut Bridge, worker_id: &str, agent_name: &str) {
    drop(worker_outbox(bridge, worker_id, agent_name));
}

fn worker_outbox(
    bridge: &mut Bridge,
    worker_id: &str,
    agent_name: &str,
) -> mpsc::Receiver<Outbound> {
    let registration = Registration::from_request(
        worker_id.into(),
        17,
        &lk_protocol::livekit::RegisterWorkerRequest {
            agent_name: agent_name.into(),
            ..Default::default()
        },
    )
    .unwrap();
    let (tx, rx) = mpsc::channel::<Outbound>(4);
    bridge.registry.register(registration, tx).unwrap();
    rx
}

#[tokio::test]
async fn room_close_drains_queued_and_discovered_jobs_of_accepted_launches() {
    let (state, net) = crate::test_support::state().await;
    let mut bridge = harness(&state);
    let mut outbox = worker_outbox(&mut bridge, "AW_queue", "queued-agent");
    let key = RoomKey::new(ProjectId::local(), "close-before-dequeue");
    let room = state
        .manager
        .create_room(key.clone(), Default::default())
        .await
        .unwrap();
    for id in [1, 2] {
        bridge.runtime_event(launch_event(
            &key,
            &room,
            dispatch("AD_queue", "queued-agent"),
            id,
        ));
    }
    // One job awaits local capacity, another is in the discovery channel.
    let mut expected: std::collections::HashSet<_> =
        bridge.queue.iter().map(|job| job.job.id.clone()).collect();
    assert_eq!(expected.len(), 2);
    let discovered = bridge.queue.pop_back().unwrap();
    bridge.discovered_tx.send(discovered).await.unwrap();
    bridge.runtime_event(AgentWorkEvent::RoomClosed {
        key,
        room_sid: room.sid.clone(),
    });
    let (stop, stopped) = watch::channel(false);
    bridge.shutdown = stopped;
    let task = tokio::spawn(bridge.run());
    for _ in 0..2 {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(2), outbox.recv())
            .await
            .unwrap()
            .unwrap();
        let Some(pb::server_message::Message::Availability(offer)) = frame.message.message else {
            panic!("expected worker availability request")
        };
        let job = offer.job.unwrap();
        assert!(expected.remove(&job.id));
        assert_eq!(job.room.unwrap().sid, room.sid.0);
        frame.written.send(Ok(())).unwrap();
    }
    stop.send(true).unwrap();
    task.await.unwrap();
    state.agents.shutdown().await;
    state.manager.close_all().await;
    net.shutdown();
}

/// No-match: the agent has no worker group, so the launch produces no job at all.
/// The base receipt is the only owner once `runtime_event` returns, so the next reap
/// reports exactly one settle and later reaps must report nothing more.
#[tokio::test]
async fn no_worker_group_launch_settles_exactly_once() {
    let (state, net) = crate::test_support::state().await;
    let mut bridge = harness(&state);
    let key = RoomKey::new(ProjectId::local(), "settle-no-match");
    let room = state
        .manager
        .create_room(key.clone(), Default::default())
        .await
        .unwrap();
    bridge.runtime_event(launch_event(
        &key,
        &room,
        dispatch("AD_a", "absent-agent"),
        11,
    ));
    assert!(
        bridge.queue.is_empty(),
        "an agent with no registered worker fans out to no job"
    );
    assert!(
        bridge
            .launch_settle_receipts
            .contains_key(&(room.sid.clone(), 11)),
        "the emitted launch is registered before any reap"
    );
    assert_eq!(
        bridge.settles.len(),
        0,
        "the report is emitted by a reap pass"
    );
    bridge.reap_tombstones();
    assert_eq!(
        bridge.settles.len(),
        1,
        "a launch that matched no worker group settles once"
    );
    assert!(bridge.launch_settle_receipts.is_empty());
    bridge.reap_tombstones();
    bridge.reap_tombstones();
    assert_eq!(
        bridge.settles.len(),
        1,
        "reaped twice more: a settled launch never settles again"
    );
    state.agents.shutdown().await;
    state.manager.close_all().await;
    net.shutdown();
}

#[tokio::test]
async fn delete_does_not_cancel_a_recreated_dispatch_with_the_same_id() {
    let (state, net) = crate::test_support::state().await;
    let mut bridge = harness(&state);
    let key = RoomKey::new(ProjectId::local(), "dispatch-reuse");
    let room = state.manager.create_room(key.clone(), Default::default()).await.unwrap();
    register_worker(&mut bridge, "AW_reuse", "reuse");
    let launch = |id| launch_event(&key, &room, dispatch("AD_reuse", "reuse"), id);
    let assigned = |context: Launch, id: &str| Assigned {
        worker: "AW_reuse".into(),
        via_rpc: true,
        job: pb::Job {
            id: id.into(),
            state: Some(pb::JobState { status: 1, ..Default::default() }),
            ..context.job.clone()
        },
        context,
    };
    let delete = |through_launch_id| AgentWorkEvent::DeleteDispatch {
        through_launch_id,
        pending_launches: HashSet::from([through_launch_id]),
        job_ids: vec![if through_launch_id == 1 { "AJ_first" } else { "AJ_new" }.into()],
        key: key.clone(),
        room_sid: room.sid.clone(),
        dispatch_id: "AD_reuse".into(),
    };
    bridge.runtime_event(launch(1));
    let old = bridge.queue.pop_front().unwrap();
    bridge.committed(assigned(old.clone(), "AJ_first"), Some(0));
    bridge.runtime_event(delete(1));
    bridge.runtime_event(launch(2));
    assert!(bridge.cancelled(&old));
    assert!(!bridge.cancelled(&bridge.queue[0]));

    let sibling = old.clone();
    bridge.committed(assigned(old.clone(), "AJ_late"), Some(1));
    // A successful RPC with no JobState still adds a job to the old dispatch.
    let mut unreported = assigned(old, "AJ_no_state");
    unreported.job.state = None;
    unreported.worker.clear();
    assert_eq!(to_proto(&to_record(&unreported.job)).state, None);
    bridge.committed(unreported, Some(2));
    for (i, status) in [0, 2, 3, 4, 101].into_iter().enumerate() {
        let mut late = assigned(sibling.clone(), &format!("AJ_status_{status}"));
        late.job.state.as_mut().unwrap().status = status;
        bridge.committed(late, Some(i + 3));
    }
    bridge.reap_tombstones();
    assert!(bridge.cleanup_queue.is_empty(), "wait for the old launch's other worker");
    drop(sibling);
    bridge.reap_tombstones();
    let (jobs, left) = bridge.cleanup_queue.pop_front()
        .expect("the new dispatch cannot hold up deletion of the old one");
    assert!(!left);
    assert_eq!(
        jobs.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(),
        ["AJ_first", "AJ_late", "AJ_no_state", "AJ_status_0", "AJ_status_2",
         "AJ_status_3", "AJ_status_4", "AJ_status_101"]
    );

    let new = bridge.queue.pop_front().unwrap();
    assert!(!bridge.cancelled(&new));
    bridge.committed(assigned(new, "AJ_new"), Some(0));
    bridge.reap_tombstones();
    assert!(bridge.cleanup_queue.is_empty());
    bridge.runtime_event(delete(2));
    bridge.reap_tombstones();
    let (jobs, _) = bridge.cleanup_queue.pop_front().unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].0, "AJ_new");

    // Direct replacement has no intervening delete. The earlier launch
    // must neither delay the replacement's drain nor be terminated by it.
    bridge.runtime_event(launch(3));
    let previous = bridge.queue.pop_front().unwrap();
    bridge.committed(assigned(previous.clone(), "AJ_previous"), Some(0));
    bridge.runtime_event(launch(4));
    let replacement = bridge.queue.pop_front().unwrap();
    bridge.committed(assigned(replacement, "AJ_new"), Some(0));
    bridge.runtime_event(delete(4));
    assert!(!bridge.cancelled(&previous));
    bridge.reap_tombstones();
    let (jobs, _) = bridge.cleanup_queue.pop_front().unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].0, "AJ_new");
    bridge.committed(assigned(previous, "AJ_previous_late"), Some(1));
    bridge.reap_tombstones();
    assert!(bridge.cleanup_queue.is_empty());
    assert!(bridge.owned.contains_key("AJ_previous"));
    assert!(bridge.owned.contains_key("AJ_previous_late"));
    state.agents.shutdown().await;
    state.manager.close_all().await;
    net.shutdown();
}

/// Cancel before the launch is even built: the actor had already registered it, so
/// the bridge must report the settle eagerly (it will never see a job) and must not
/// also register a tombstone that could fire a second report.
#[tokio::test]
async fn launch_dropped_at_the_bridge_settles_eagerly_exactly_once() {
    for cancel in ["deleted", "closed"] {
        let (state, net) = crate::test_support::state().await;
        let mut bridge = harness(&state);
        let key = RoomKey::new(ProjectId::local(), "settle-cancelled");
        let room = state
            .manager
            .create_room(key.clone(), Default::default())
            .await
            .unwrap();
        if cancel == "deleted" {
            bridge
                .deleted
                .insert((room.sid.clone(), "AD_vanished".into()), 21);
        } else {
            bridge.closed.insert(room.sid.clone());
        }
        bridge.runtime_event(launch_event(
            &key,
            &room,
            dispatch("AD_vanished", "any-agent"),
            21,
        ));
        assert_eq!(
            bridge.settles.len(),
            1,
            "{cancel}: dropped before any job existed, so the settle is emitted inline"
        );
        assert!(
            !bridge
                .launch_settle_receipts
                .contains_key(&(room.sid.clone(), 21)),
            "{cancel}: never registered, so no second report can ever fire"
        );
        assert!(bridge.queue.is_empty());
        bridge.reap_tombstones();
        assert_eq!(
            bridge.settles.len(),
            1,
            "{cancel}: the eager settle is the only one"
        );
        state.agents.shutdown().await;
        state.manager.close_all().await;
        net.shutdown();
    }
}

/// A launch that fanned out to a real job must stay unreported while that job is
/// owned, so the cap cannot evict the dispatch out from under it (Go's
/// `hasPendingJobs`). It reports exactly once after the last job clone is released.
#[tokio::test]
async fn fanned_out_launch_waits_for_its_job_then_settles_exactly_once() {
    let (state, net) = crate::test_support::state().await;
    let mut bridge = harness(&state);
    register_worker(&mut bridge, "AW_settle", "live-agent");
    let key = RoomKey::new(ProjectId::local(), "settle-fanned-out");
    let room = state
        .manager
        .create_room(key.clone(), Default::default())
        .await
        .unwrap();
    bridge.runtime_event(launch_event(
        &key,
        &room,
        dispatch("AD_live", "live-agent"),
        31,
    ));
    assert_eq!(bridge.queue.len(), 1, "the launch fanned out to a real job");
    assert!(
        bridge.dispatch_launch_pending(&room.sid, "AD_live"),
        "an accepted launch holds its dispatch pending"
    );
    bridge.reap_tombstones();
    assert_eq!(
        bridge.settles.len(),
        0,
        "a launch whose job is still owned must not settle early"
    );
    assert!(
        bridge
            .launch_settle_receipts
            .contains_key(&(room.sid.clone(), 31))
    );
    // Releasing the queued job is what a completed/failed/aborted assignment does.
    bridge.queue.clear();
    bridge.reap_tombstones();
    assert_eq!(
        bridge.settles.len(),
        1,
        "once the last job clone drops the launch settles once"
    );
    assert!(!bridge.dispatch_launch_pending(&room.sid, "AD_live"));
    bridge.reap_tombstones();
    assert_eq!(bridge.settles.len(), 1, "and never twice");
    state.agents.shutdown().await;
    state.manager.close_all().await;
    net.shutdown();
}

/// Concurrency: two launches under one dispatch. Retiring only the first must leave
/// the second registered and the dispatch still pending, so neither the cap nor a
/// deferred delete can be released before the whole batch settles.
#[tokio::test]
async fn concurrent_launches_on_one_dispatch_settle_independently() {
    let (state, net) = crate::test_support::state().await;
    let mut bridge = harness(&state);
    register_worker(&mut bridge, "AW_pair", "pair-agent");
    let key = RoomKey::new(ProjectId::local(), "settle-pair");
    let room = state
        .manager
        .create_room(key.clone(), Default::default())
        .await
        .unwrap();
    bridge.runtime_event(launch_event(
        &key,
        &room,
        dispatch("AD_pair", "pair-agent"),
        41,
    ));
    bridge.runtime_event(launch_event(
        &key,
        &room,
        dispatch("AD_pair", "pair-agent"),
        42,
    ));
    assert_eq!(bridge.queue.len(), 2);
    assert_eq!(bridge.launch_settle_receipts.len(), 2);
    bridge.reap_tombstones();
    assert_eq!(bridge.settles.len(), 0, "neither launch is finished");
    // Retire only the first job.
    drop(bridge.queue.pop_front().expect("first queued job"));
    bridge.reap_tombstones();
    assert_eq!(
        bridge.settles.len(),
        1,
        "the retired launch settles; the other stays in flight"
    );
    assert!(
        bridge
            .launch_settle_receipts
            .contains_key(&(room.sid.clone(), 42))
    );
    assert!(
        !bridge
            .launch_settle_receipts
            .contains_key(&(room.sid.clone(), 41)),
        "the settled launch is removed, so it cannot settle twice"
    );
    assert!(
        bridge.dispatch_launch_pending(&room.sid, "AD_pair"),
        "the dispatch stays protected while any launch is still in flight"
    );
    drop(bridge.queue.pop_front().expect("second queued job"));
    bridge.reap_tombstones();
    assert_eq!(bridge.settles.len(), 2, "each launch reports exactly once");
    assert!(bridge.launch_settle_receipts.is_empty());
    assert!(!bridge.dispatch_launch_pending(&room.sid, "AD_pair"));
    state.agents.shutdown().await;
    state.manager.close_all().await;
    net.shutdown();
}

/// Send failure: the settle report is removed from the tombstone table *before* it is
/// attempted, so a room that vanished mid-launch must produce one completed attempt,
/// no panic, and no re-arming that could leak or double-report later.
#[tokio::test]
async fn settle_to_a_vanished_room_attempts_once_and_is_not_rearmed() {
    let (state, net) = crate::test_support::state().await;
    let mut bridge = harness(&state);
    register_worker(&mut bridge, "AW_dead", "dead-agent");
    let key = RoomKey::new(ProjectId::local(), "settle-dead-room");
    let room = state
        .manager
        .create_room(key.clone(), Default::default())
        .await
        .unwrap();
    bridge.runtime_event(launch_event(
        &key,
        &room,
        dispatch("AD_dead", "dead-agent"),
        51,
    ));
    state.manager.delete_room(&key).await.unwrap();
    bridge.queue.clear();
    bridge.reap_tombstones();
    assert_eq!(
        bridge.settles.len(),
        1,
        "the settle is attempted once even though the room is gone"
    );
    assert!(bridge.launch_settle_receipts.is_empty());
    // Let the report actually run: its delivery fails, and the task must finish
    // cleanly rather than retry or poison the accounting.
    tokio::time::timeout(Duration::from_secs(2), bridge.settles.join_next())
        .await
        .expect("the settle report completes without the room owner")
        .expect("a settle report task is always reclaimed")
        .expect("the settle task neither panics nor is aborted");
    assert_eq!(
        bridge.settles.len(),
        0,
        "the single attempt finished; nothing is queued for a retry"
    );
    bridge.reap_tombstones();
    assert_eq!(
        bridge.settles.len(),
        0,
        "a failed delivery is not retried and cannot leave a second report"
    );
    state.agents.shutdown().await;
    state.manager.close_all().await;
    net.shutdown();
}

#[tokio::test]
async fn participant_left_only_terminates_the_selected_job_even_during_commit() {
    let (state, net) = crate::test_support::state().await;
    let mut bridge = harness(&state);
    register_worker(&mut bridge, "AW_settle", "live-agent");
    let key = RoomKey::new(ProjectId::local(), "leave-during-commit");
    let room = state
        .manager
        .create_room(key.clone(), Default::default())
        .await
        .unwrap();
    bridge.runtime_event(launch_event(
        &key,
        &room,
        dispatch("AD_live", "live-agent"),
        31,
    ));
    let context = bridge.queue.pop_front().unwrap();
    let assigned = |id: &str| Assigned {
        context: context.clone(),
        worker: "AW_settle".into(),
        via_rpc: true,
        job: pb::Job {
            id: id.into(),
            state: Some(pb::JobState {
                status: 1,
                participant_identity: "same".into(),
                ..Default::default()
            }),
            ..context.job.clone()
        },
    };
    let left = |id: &str| AgentWorkEvent::ParticipantLeft {
        key: key.clone(),
        room_sid: room.sid.clone(),
        identity: "same".into(),
        job_id: id.into(),
    };
    bridge.committed(assigned("AJ_old"), Some(0));
    bridge
        .committing
        .insert("AJ_new".into(), assigned("AJ_new"));
    bridge.runtime_event(left("AJ_new"));
    assert!(bridge.cleanup_queue.is_empty());
    let pending = bridge.committing.remove("AJ_new").unwrap();
    bridge.committed(pending, Some(1));
    bridge.runtime_event(left("AJ_new"));
    assert!(bridge.owned.contains_key("AJ_old"));
    bridge.runtime_event(left("AJ_old"));
    for expected in ["AJ_new", "AJ_old"] {
        let (jobs, agent_left) = bridge.cleanup_queue.pop_front().unwrap();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].0, expected);
        assert!(agent_left);
    }
    assert!(bridge.cleanup_queue.is_empty());

    // A later assignment takes over the identity without a leave. The room
    // can now evict the finished dispatch even if its worker still reports running.
    bridge.committed(assigned("AJ_superseded"), Some(2));
    let mut current = assigned("AJ_current");
    current.job.dispatch_id = "AD_current".into();
    bridge.committed(current, Some(0));
    drop(context);
    bridge.runtime_event(AgentWorkEvent::EvictFinishedDispatch {
        job_ids: vec!["AJ_superseded".into()],
        room_sid: room.sid.clone(),
        dispatch_id: "AD_live".into(),
    });
    bridge.release_completed_dispatches();
    assert!(!bridge.owned.contains_key("AJ_superseded"));
    assert!(bridge.owned.contains_key("AJ_current"));
    assert!(bridge.cleanup_queue.is_empty());
    state.agents.shutdown().await;
    state.manager.close_all().await;
    net.shutdown();
}

#[tokio::test]
async fn delete_remote_dispatch_uses_stored_jobs_even_without_live_workers() {
    use crate::service_bus::{
        local_transport::LocalTransport, redis_transport::TransportLimits,
        wire::{CompressionPolicy, WireLimits},
    };
    let (state, net) = crate::test_support::state().await;
    let mut bridge = harness(&state);
    let bus = LocalTransport::new(TransportLimits {
        wire: WireLimits { encoded_bytes: 1 << 20, decompressed_bytes: 1 << 20 },
        compression: CompressionPolicy::default(),
        inbox_messages: 128,
        subscriptions: 4096,
        commands: 4096,
        io_timeout: Duration::from_secs(3),
    }).unwrap();
    let cluster = crate::agent::cluster::Cluster::start(
        bridge.registry.clone(), state.tokens.clone(), 0.7, bus.into(),
    ).await.unwrap();
    let ids = ["AJ_pending", "AJ_finished", "AJ_cancelled"];
    bridge.runtime_event(AgentWorkEvent::DeleteDispatch {
        through_launch_id: 3,
        pending_launches: HashSet::new(),
        key: RoomKey::new(ProjectId::local(), "stored"),
        room_sid: "RM_stored".into(),
        dispatch_id: "AD_stored".into(),
        job_ids: ids.map(String::from).to_vec(),
    });
    bridge.reap_tombstones();
    let (batch, left) = bridge.cleanup_queue.pop_front().unwrap();
    assert!(!left);
    assert!(batch.iter().all(|(_, job)| job.via_rpc));
    assert_eq!(batch.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>(), ids);
    cluster.shutdown().await;
    state.agents.shutdown().await;
    state.manager.close_all().await;
    net.shutdown();
}
