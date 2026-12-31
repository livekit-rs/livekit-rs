//! One owner translates runtime effects and genuine worker results. No speculative
//! successful job is stored, and registration never relaunches past dispatches.
use super::{
    registry::{Registry, WorkerError, WorkerKey},
    websocket::WorkerEvent,
};
use crate::auth::TokenMinter;
use crate::room_control::catalog::RoomCatalog;
use lk_protocol::livekit as pb;
use rtc_core::ids::{Identity, RoomKey, RoomSid};
use rtc_runtime::{
    RoomManager,
    api::{AgentJobRecord, AgentJobState, AgentWorkEvent},
};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinSet,
};
#[derive(Clone)]
struct Launch {
    launch_id: u64,
    key: RoomKey,
    room_sid: RoomSid,
    job: pb::Job,
    group: WorkerKey,
    // One real accepted launch/discovery lifetime. All queue/task/commit clones
    // retain this receipt; panic/cancel/error Drop releases it without a counter.
    // Named with the leading underscore because the refcount, not a read of the
    // field, is what the `launch_receipts` probes observe.
    _receipt: Arc<()>,
    // Per-launch in-flight receipt (one per emitted `AgentLaunch`, mirroring Go's
    // `jobsLaunching()` pending channel). Every job this launch fans out to clones
    // it; when the last clone drops the actor is notified the launch settled. Also
    // underscore-prefixed: only the refcount is read, by the settle probe.
    _settle_receipt: Arc<()>,
}
/// One emitted launch awaiting its single terminal settle report to the actor.
struct PendingSettle {
    // The first deletion covering this launch owns its cleanup batch.
    deleted_through: Option<u64>,
    receipt: Arc<()>,
    key: RoomKey,
    dispatch_id: String,
}
#[derive(Clone)]
struct Assigned {
    context: Launch,
    worker: String,
    via_rpc: bool,
    job: pb::Job,
}
#[derive(Clone)]
struct Owned {
    launch_id: u64,
    deleted_through: Option<u64>,
    position: usize,
    key: RoomKey,
    room_sid: RoomSid,
    dispatch: String,
    worker: String,
    via_rpc: bool,
    identity: String,
}
pub(super) struct Bridge {
    manager: RoomManager,
    registry: Registry,
    tokens: Arc<TokenMinter>,
    runtime: mpsc::Receiver<AgentWorkEvent>,
    workers: mpsc::Receiver<WorkerEvent>,
    shutdown: watch::Receiver<bool>,
    enable_recording: bool,
    enable_redaction: bool,
    queue: VecDeque<Launch>,
    pub(super) launch_queue_limit: usize,
    pending: HashMap<String, Launch>,
    // The bridge retains exactly one base Arc per room-generation/dispatch.
    // Other strong owners are actual accepted discovery/launch/commit work.
    launch_receipts: HashMap<(RoomSid, String), Arc<()>>,
    // Each room generation numbers its own launches from one. A shared bridge
    // must retain both receipts when two rooms emit the same sequence number.
    launch_settle_receipts: HashMap<(RoomSid, u64), PendingSettle>,
    settles: JoinSet<()>,
    task_jobs: HashMap<tokio::task::Id, String>,
    commit_jobs: HashMap<tokio::task::Id, String>,
    committing: HashMap<String, Assigned>,
    terminate_after_launch: HashSet<String>,
    tasks: JoinSet<(String, Result<Assigned, WorkerError>)>,
    discoveries: JoinSet<()>,
    discovered_tx: mpsc::Sender<Launch>,
    discovered: mpsc::Receiver<Launch>,
    commits: JoinSet<(String, Assigned, Option<usize>)>,
    cleanup: JoinSet<()>,
    cleanup_queue: VecDeque<(Vec<(String, Owned)>, bool)>,
    owned: HashMap<String, Owned>,
    deleted: HashMap<(RoomSid, String), u64>,
    closed: HashSet<RoomSid>,
    ended_before_assignment: HashSet<String>,
    left_during_commit: HashSet<String>,
    /// The durable catalog, installed late by `AgentService::bind_job_store`.
    job_store: Arc<Mutex<Option<Arc<RoomCatalog>>>>,
}
impl Bridge {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        manager: RoomManager,
        registry: Registry,
        tokens: Arc<TokenMinter>,
        runtime: mpsc::Receiver<AgentWorkEvent>,
        workers: mpsc::Receiver<WorkerEvent>,
        shutdown: watch::Receiver<bool>,
        config: super::service::ServiceConfig,
        job_store: Arc<Mutex<Option<Arc<RoomCatalog>>>>,
    ) -> Self {
        let (discovered_tx, discovered) = mpsc::channel(128);
        Self {
            manager,
            registry,
            tokens,
            runtime,
            workers,
            shutdown,
            enable_recording: config.enable_recording,
            enable_redaction: config.enable_redaction,
            queue: VecDeque::new(),
            launch_queue_limit: 4096,
            pending: HashMap::new(),
            launch_receipts: HashMap::new(),
            launch_settle_receipts: HashMap::new(),
            settles: JoinSet::new(),
            task_jobs: HashMap::new(),
            commit_jobs: HashMap::new(),
            committing: HashMap::new(),
            terminate_after_launch: HashSet::new(),
            tasks: JoinSet::new(),
            discoveries: JoinSet::new(),
            discovered_tx,
            discovered,
            commits: JoinSet::new(),
            cleanup: JoinSet::new(),
            cleanup_queue: VecDeque::new(),
            owned: HashMap::new(),
            deleted: HashMap::new(),
            closed: HashSet::new(),
            ended_before_assignment: HashSet::new(),
            left_during_commit: HashSet::new(),
            job_store,
        }
    }
    pub(super) async fn run(mut self) {
        let mut runtime_open = true;
        let mut workers_open = true;
        loop {
            while self.tasks.len() + self.commits.len() < 50 {
                let Some(context) = self.queue.pop_front() else {
                    break;
                };
                let registry = self.registry.clone();
                let tokens = self.tokens.clone();
                let id = context.job.id.clone();
                self.pending.insert(id.clone(), context.clone());
                let task_id = id.clone();
                let task = self
                    .tasks
                    .spawn(async move { (id, assign(registry, tokens, context).await) });
                self.task_jobs.insert(task.id(), task_id);
            }
            self.release_completed_dispatches();
            while self.cleanup.len() < 50 {
                let Some((jobs, agent_left)) = self.cleanup_queue.pop_front() else {
                    break;
                };
                let manager = self.manager.clone();
                let registry = self.registry.clone();
                self.cleanup.spawn(async move {
                    for (id, owned) in jobs {
                        cleanup_job(manager.clone(), registry.clone(), id, owned, agent_left).await;
                    }
                });
            }
            tokio::select! {
             _=self.shutdown.changed()=>{break;},
             event=self.runtime.recv(),if runtime_open&&self.queue.len()<self.launch_queue_limit&&self.discoveries.len()<50=>match event {Some(event)=>self.runtime_event(event),None=>runtime_open=false},
             event=self.workers.recv(),if workers_open=>match event {Some(event)=>self.worker_event(event),None=>workers_open=false},
             discovered=self.discovered.recv(),if self.queue.len()<self.launch_queue_limit&&(!self.discoveries.is_empty()||!self.discovered.is_empty())=>if let Some(context)=discovered{self.queue.push_back(context);},
             _=self.discoveries.join_next(),if !self.discoveries.is_empty()=>{},
             done=self.tasks.join_next_with_id(),if !self.tasks.is_empty()=>{match done {
                Some(Ok((task,(id,result))))=>{self.task_jobs.remove(&task);match result {
                    Ok(assigned)=>self.begin_commit(assigned),
                    Err(error)=>{tracing::warn!(job_id=%id,%error,"agent job launch failed before state commit");self.pending.remove(&id);self.ended_before_assignment.remove(&id);}
                }},
                Some(Err(error))=>{if let Some(id)=self.task_jobs.remove(&error.id()){self.pending.remove(&id);self.ended_before_assignment.remove(&id);}tracing::error!(%error,"agent job launch task failed");},
                None=>{},
             }},
             done=self.commits.join_next_with_id(),if !self.commits.is_empty()=>{match done {
                Some(Ok((task,(id,assigned,stored))))=>{self.commit_jobs.remove(&task);self.committing.remove(&id);self.pending.remove(&id);self.committed(assigned,stored);self.ended_before_assignment.remove(&id);},
                Some(Err(error))=>{if let Some(id)=self.commit_jobs.remove(&error.id()){self.pending.remove(&id);if let Some(assigned)=self.committing.remove(&id){self.committed(assigned,None);}self.ended_before_assignment.remove(&id);}tracing::error!(%error,"agent job state commit task failed");},
                None=>{},
             }},
             _=self.cleanup.join_next(),if !self.cleanup.is_empty()=>{},
             _=self.settles.join_next(),if !self.settles.is_empty()=>{},
             else=>break,
            }
            self.reap_tombstones();
        }
        self.discoveries.abort_all();
        self.tasks.abort_all();
        self.commits.abort_all();
        self.cleanup.abort_all();
        self.settles.abort_all();
        // Complete actual abort/drop receipts before returning service shutdown;
        // discovery and accepted launch ownership cannot leak into a new room.
        while self.discoveries.join_next().await.is_some() {}
        while self.tasks.join_next().await.is_some() {}
        while self.commits.join_next().await.is_some() {}
        while self.cleanup.join_next().await.is_some() {}
        while self.settles.join_next().await.is_some() {}
        self.queue.clear();
        self.pending.clear();
        self.committing.clear();
        self.launch_receipts.clear();
        self.launch_settle_receipts.clear();
    }
    fn cancelled(&self, context: &Launch) -> bool {
        self.closed.contains(&context.room_sid)
            || self.launch_settle_receipts
                .get(&(context.room_sid.clone(), context.launch_id))
                .is_some_and(|pending| pending.deleted_through.is_some())
    }
    fn runtime_event(&mut self, event: AgentWorkEvent) {
        match event {
            AgentWorkEvent::Launch(work) => {
                let rtc_runtime::api::AgentLaunch {
                    key,
                    room,
                    dispatch,
                    participant,
                    job_type,
                    launch_id,
                } = *work;
                if self.closed.contains(&room.sid)
                    || self
                        .deleted
                        .get(&(room.sid.clone(), dispatch.id.clone()))
                        .is_some_and(|last| launch_id <= *last)
                {
                    // Dropped at the bridge before any job existed. The actor
                    // registered this launch at emit, so report the settle anyway
                    // or its in-flight registration (and any deferred delete) leaks.
                    self.spawn_settle(key, room.sid, dispatch.id, launch_id);
                    return;
                }
                // One base per emitted launch. The settle fires once this Arc's
                // last job clone drops; a launch with no worker group keeps the
                // count at one and settles on the next reap.
                let settle_receipt = Arc::new(());
                self.launch_settle_receipts.insert(
                    (room.sid.clone(), launch_id),
                    PendingSettle {
                        deleted_through: None,
                        receipt: settle_receipt.clone(),
                        key: key.clone(),
                        dispatch_id: dispatch.id.clone(),
                    },
                );
                let receipt = self
                    .launch_receipts
                    .entry((room.sid.clone(), dispatch.id.clone()))
                    .or_insert_with(|| Arc::new(()))
                    .clone();
                let template = pb::Job {
                    dispatch_id: dispatch.id.clone(),
                    r#type: job_type,
                    room: Some(crate::convert::room_info_to_proto(&room)),
                    participant: participant
                        .as_ref()
                        .map(crate::convert::participant_info_to_proto),
                    metadata: dispatch.metadata.clone(),
                    agent_name: dispatch.agent_name.clone(),
                    deployment: dispatch.deployment.clone(),
                    attributes: dispatch.attributes.clone().into_iter().collect(),
                    thread_id: dispatch.thread_id.clone(),
                    thread_session_channel: dispatch.thread_session_channel,
                    enable_recording: self.enable_recording,
                    enable_redaction: self.enable_redaction,
                    ..Default::default()
                };
                if let Some(cluster) = self.registry.cluster() {
                    let tx = self.discovered_tx.clone();
                    // The task holds `settle_receipt` for its whole lifetime, so the
                    // launch is never settled while groups are still being
                    // discovered; each discovered job clones it again.
                    let settle_for_jobs = settle_receipt.clone();
                    self.discoveries.spawn(async move {
                        let _discovery = settle_receipt;
                        let mut discovery =
                            cluster.discover(dispatch.agent_name, job_type, dispatch.deployment);
                        while let Some(group) = discovery.recv().await {
                            let mut job = template.clone();
                            job.id = rtc_core::ids::new_sid("AJ_");
                            job.namespace = group.namespace.clone();
                            if tx
                                .send(Launch {
                                    launch_id,
                                    key: key.clone(),
                                    room_sid: room.sid.clone(),
                                    job,
                                    group,
                                    _receipt: receipt.clone(),
                                    _settle_receipt: settle_for_jobs.clone(),
                                })
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                    });
                } else {
                    for group in
                        self.registry
                            .groups(&dispatch.agent_name, job_type, &dispatch.deployment)
                    {
                        let mut job = template.clone();
                        job.id = rtc_core::ids::new_sid("AJ_");
                        job.namespace = group.namespace.clone();
                        self.queue.push_back(Launch {
                            launch_id,
                            key: key.clone(),
                            room_sid: room.sid.clone(),
                            job,
                            group,
                            _receipt: receipt.clone(),
                            _settle_receipt: settle_receipt.clone(),
                        });
                    }
                }
            }
            AgentWorkEvent::EvictFinishedDispatch { room_sid, dispatch_id, job_ids } => {
                for id in job_ids {
                    if self.owned.get(&id).is_some_and(|job| {
                        job.room_sid == room_sid && job.dispatch == dispatch_id && job.deleted_through.is_none()
                    }) {
                        self.owned.remove(&id);
                    }
                }
            }
            AgentWorkEvent::DeleteDispatch {
                through_launch_id,
                pending_launches,
                room_sid,
                dispatch_id,
                key,
                job_ids,
            } => {
                self.deleted.insert((room_sid.clone(), dispatch_id.clone()), through_launch_id);
                // A same-ID replacement leaves the previous dispatch's jobs and
                // outstanding launches alive. Only drain the removed object.
                for seq in pending_launches {
                    if let Some(pending) = self.launch_settle_receipts.get_mut(&(room_sid.clone(), seq))
                        && pending.dispatch_id == dispatch_id
                    {
                        pending.deleted_through.get_or_insert(through_launch_id);
                    }
                }
                let remote = self.registry.cluster().is_some();
                for (position, id) in job_ids.into_iter().enumerate() {
                    // Remote jobs no longer in the live registry still route by ID.
                    if remote {
                        self.owned.entry(id.clone()).or_insert_with(|| Owned {
                            launch_id: through_launch_id,
                            deleted_through: Some(through_launch_id),
                            position,
                            key: key.clone(),
                            room_sid: room_sid.clone(),
                            dispatch: dispatch_id.clone(),
                            worker: String::new(),
                            via_rpc: true,
                            identity: String::new(),
                        });
                    }
                    if let Some(owned) = self.owned.get_mut(&id)
                        && owned.room_sid == room_sid && owned.dispatch == dispatch_id
                        && owned.launch_id <= through_launch_id
                    {
                        owned.deleted_through.get_or_insert(through_launch_id);
                        self.terminate_after_launch.insert(id);
                    }
                }
            }
            AgentWorkEvent::RoomClosed { room_sid, .. } => {
                self.closed.insert(room_sid.clone());
                // Go submits LaunchJob on a background context. Already accepted
                // launches own their queued and discovered namespaces through
                // assignment. Only new Launch events are rejected on close.
                // A late result still commits against the original room SID.
                let ids = self
                    .owned
                    .iter()
                    .filter(|(_, o)| o.room_sid == room_sid)
                    .map(|(id, _)| id.clone())
                    .collect::<Vec<_>>();
                // Room teardown remains independent. The original job's
                // asynchronous cleanup still owns its accepted launch.
                self.terminate_after_launch.extend(ids);
            }
            AgentWorkEvent::ParticipantLeft {
                room_sid,
                identity,
                job_id,
                ..
            } => {
                // The room selected this job at departure. A later assignment
                // may already have reused the identity by the time we read it.
                if self
                    .owned
                    .get(&job_id)
                    .is_some_and(|o| o.room_sid == room_sid && o.identity == identity.0)
                {
                    self.terminate_owned(&job_id, true);
                } else if self.committing.get(&job_id).is_some_and(|a| {
                    a.context.room_sid == room_sid
                        && a.job
                            .state
                            .as_ref()
                            .is_some_and(|s| s.participant_identity == identity.0)
                }) {
                    self.left_during_commit.insert(job_id);
                }
            }
        }
    }
    fn worker_event(&mut self, event: WorkerEvent) {
        match event {
            WorkerEvent::Registered { .. } => {} // future LaunchJob discovers current groups; no speculation retry
            WorkerEvent::Ping { .. } => {} // keepalive observation only; Go worker.go:135 mutates no job/worker state
            WorkerEvent::JobState { job_id, state, .. } => {
                if matches!(state.status, 2 | 3) {
                    if self.owned.get(&job_id).is_some_and(|o| o.via_rpc && o.deleted_through.is_some()) {
                        return;
                    }
                    self.owned.remove(&job_id);
                    self.terminate_after_launch.remove(&job_id);
                    if self.pending.contains_key(&job_id) {
                        self.ended_before_assignment.insert(job_id);
                    }
                }
            }
            WorkerEvent::Disconnected { worker_id, .. } => {
                self.owned.retain(|_, o| o.worker != worker_id || (o.via_rpc && o.deleted_through.is_some()))
            }
        }
    }
    fn begin_commit(&mut self, assigned: Assigned) {
        let manager = self.manager.clone();
        let id = assigned.job.id.clone();
        self.committing.insert(id.clone(), assigned.clone());
        let job_store = self.job_store.clone();
        let task = self.commits.spawn(async move {
            // Upstream stores the job the launch returned *before* it appends the
            // job to the room's in-memory dispatch record, and it discards the
            // store outcome (`room.go:1834-1843`): a broker failure neither drops
            // the assignment nor fails the caller.
            let catalog = job_store
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone();
            if let Some(catalog) = catalog
                && let Err(error) = catalog.store_agent_job(&assigned.job).await
            {
                tracing::warn!(job_id=%assigned.job.id,%error,"agent job store failed");
            }
            // Accepted launches still belong to a draining dispatch. The room
            // rejects stale generations and keeps draining jobs out of listings.
            let stored = match manager
                .commit_agent_launch_job(
                    &assigned.context.key,
                    assigned.context.room_sid.clone(),
                    Some(assigned.context.launch_id),
                    to_record(&assigned.job),
                )
                .await
            {
                Ok(position) => Some(position),
                Err(error) => {
                    tracing::warn!(job_id=%assigned.job.id,%error,"agent job running state commit failed");
                    None
                }
            };
            (assigned.job.id.clone(), assigned, stored)
        });
        self.commit_jobs.insert(task.id(), id);
    }
    fn committed(&mut self, assigned: Assigned, stored: Option<usize>) {
        let left = self.left_during_commit.remove(&assigned.job.id);
        // Go retains a successful remote job without state. DeleteDispatch
        // still terminates it by job ID, with no implied participant.
        let state = assigned.job.state.as_ref();
        let running = state.map_or(assigned.via_rpc, |s| s.status == 1)
            && !self.ended_before_assignment.contains(&assigned.job.id)
            && (assigned.via_rpc
                || self
                    .registry
                    .job_state(&assigned.worker, &assigned.job.id)
                    .is_ok());
        let deleted_through = self.launch_settle_receipts
            .get(&(assigned.context.room_sid.clone(), assigned.context.launch_id))
            .and_then(|pending| pending.deleted_through);
        // Responses arriving after the room snapshot also belong to this deletion.
        if !running && !(assigned.via_rpc && deleted_through.is_some()) {
            return;
        }
        let owned = Owned {
            launch_id: assigned.context.launch_id,
            deleted_through,
            position: stored.unwrap_or(usize::MAX),
            key: assigned.context.key.clone(),
            room_sid: assigned.context.room_sid.clone(),
            dispatch: assigned.job.dispatch_id.clone(),
            worker: assigned.worker,
            via_rpc: assigned.via_rpc,
            identity: state.map(|s| s.participant_identity.clone()).unwrap_or_default(),
        };
        if left {
            self.cleanup_queue
                .push_back((vec![(assigned.job.id, owned)], true));
            return;
        }
        if stored.is_none() || self.cancelled(&assigned.context) {
            // Go DeleteAgentDispatch waits the accepted LaunchJob, including
            // namespace discovery, before terminating its genuine late jobs.
            self.terminate_after_launch.insert(assigned.job.id.clone());
        }
        self.owned.insert(assigned.job.id, owned);
    }
    fn terminate_owned(&mut self, id: &str, agent_left: bool) {
        self.terminate_after_launch.remove(id);
        if let Some(owned) = self.owned.remove(id) {
            self.cleanup_queue
                .push_back((vec![(id.to_owned(), owned)], agent_left));
        }
    }
    fn dispatch_launch_pending(&self, sid: &RoomSid, dispatch: &str) -> bool {
        self.launch_receipts
            .get(&(sid.clone(), dispatch.to_owned()))
            .is_some_and(|receipt| Arc::strong_count(receipt) > 1)
    }
    /// Report one launch's terminal outcome to the room actor. Fire-and-forget on a
    /// dedicated set so the run loop never waits on the actor's inbox; the actor
    /// treats the report as idempotent.
    fn spawn_settle(
        &mut self,
        key: RoomKey,
        room_sid: RoomSid,
        dispatch_id: String,
        launch_id: u64,
    ) {
        let manager = self.manager.clone();
        self.settles.spawn(async move {
            let _ = manager
                .notify_agent_launch_settled(&key, room_sid, dispatch_id, launch_id)
                .await;
        });
    }
    fn release_completed_dispatches(&mut self) {
        if self.terminate_after_launch.is_empty() {
            return;
        }
        // Go waits on the deleted dispatch object. A new dispatch with
        // the same ID must neither delay that wait nor join its job list.
        let pending_deletes: HashSet<_> = self.launch_settle_receipts.iter()
            .filter(|(_, pending)| Arc::strong_count(&pending.receipt) > 1)
            .filter_map(|((sid, _), pending)| {
                pending.deleted_through.map(|last| (sid, &pending.dispatch_id, last))
            })
            .collect();
        let ready = self
            .terminate_after_launch
            .iter()
            .filter(|id| {
                self.owned.get(*id).is_none_or(|owned| {
                    match owned.deleted_through {
                        Some(last) => !pending_deletes.contains(&(&owned.room_sid, &owned.dispatch, last)),
                        None => !self.dispatch_launch_pending(&owned.room_sid, &owned.dispatch),
                    }
                })
            })
            .cloned()
            .collect::<Vec<_>>();
        // Go DeleteAgentDispatch runs one loop per dispatch. A slow worker
        // holds up later jobs in that dispatch only, including the leave grace.
        let mut batches = HashMap::<_, Vec<_>>::new();
        for id in ready {
            self.terminate_after_launch.remove(&id);
            if let Some(owned) = self.owned.remove(&id) {
                batches
                    .entry((owned.room_sid.clone(), owned.dispatch.clone(), owned.deleted_through))
                    .or_default()
                    .push((id, owned));
            }
        }
        for mut jobs in batches.into_values() {
            jobs.sort_by_key(|(_, owned)| owned.position);
            self.cleanup_queue.push_back((jobs, false));
        }
    }
    fn reap_tombstones(&mut self) {
        self.release_completed_dispatches();
        let active = self
            .launch_receipts
            .iter()
            .filter(|(_, receipt)| Arc::strong_count(receipt) > 1)
            .map(|(key, _)| key.clone())
            .collect::<HashSet<_>>();
        self.deleted.retain(|scope, _| active.contains(scope));
        self.closed
            .retain(|sid| active.iter().any(|(room, _)| room == sid));
        self.launch_receipts
            .retain(|_, receipt| Arc::strong_count(receipt) > 1);
        // A launch settles once its receipt's last job clone drops (base only), or
        // immediately when it fanned out to no group. Covers launch failure,
        // cancellation, and the no-worker-group case uniformly; the dropped-at-bridge
        // case is settled eagerly in `runtime_event`.
        let settled = self
            .launch_settle_receipts
            .extract_if(|_, pending| Arc::strong_count(&pending.receipt) == 1)
            .collect::<Vec<_>>();
        for ((room_sid, launch_id), pending) in settled {
            self.spawn_settle(pending.key, room_sid, pending.dispatch_id, launch_id);
        }
    }
}
async fn cleanup_job(
    manager: RoomManager,
    registry: Registry,
    id: String,
    owned: Owned,
    agent_left: bool,
) {
    // DeleteAgentDispatch waits for pending launches, not RTC admission.
    let terminated = if owned.via_rpc {
        match registry.cluster() {
            Some(cluster) => cluster.terminate(&id, agent_left).await,
            None => Err(WorkerError::Closed),
        }
    } else {
        registry
            .terminate_with_clock(&owned.worker, &id, agent_left, now_ns)
            .await
    };
    let state = match terminated {
        Ok(state) => state,
        Err(error) => {
            // A failed write may still end the registry job. It does not
            // authorize removal of a participant from the room.
            tracing::warn!(job_id=%id,%error,"agent job termination failed");
            return;
        }
    };
    if agent_left || state.participant_identity.is_empty() {
        return;
    }
    let identity = Identity(state.participant_identity);
    if let Ok(Some(mut participant)) = manager
        .agent_participant_scope(&owned.key, owned.room_sid.clone(), &identity)
        .await
    {
        // Go DeleteAgentDispatch waits for agentJob.participantLeft, not
        // signal EOF. An ICE-connected agent can still be draining media.
        if let Some(departure) = participant.job_departure.as_mut()
            && tokio::time::timeout(std::time::Duration::from_secs(3), departure.changed())
                .await
                .is_ok()
        {
            return;
        }
        // No tracked job, or the grace period expired. The owner checks both
        // SIDs before removal so a replacement participant cannot be evicted.
        let _ = manager
            .remove_agent_participant(
                &owned.key,
                owned.room_sid,
                identity,
                participant.participant_sid,
                None,
            )
            .await;
    }
}
fn now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(i64::MAX as u128) as i64
}
async fn assign(
    registry: Registry,
    tokens: Arc<TokenMinter>,
    context: Launch,
) -> Result<Assigned, WorkerError> {
    if let Some(cluster) = registry.cluster() {
        let state = cluster.request(&context.job).await?;
        let worker = state.as_ref().map(|s| s.worker_id.clone()).unwrap_or_default();
        let mut job = context.job.clone();
        job.state = state;
        return Ok(Assigned {
            context,
            worker,
            job,
            via_rpc: true,
        });
    }
    let mut attempted = HashSet::new();
    loop {
        let mut random = [0u8; 4];
        getrandom::fill(&mut random)
            .map_err(|e| WorkerError::InvalidRegistration(e.to_string()))?;
        let sample = (u32::from_le_bytes(random) >> 8) as f32 / (1u32 << 24) as f32;
        let worker = registry.select(&context.group, &attempted, sample)?;
        attempted.insert(worker.clone());
        match registry
            .assign(&worker, context.job.clone(), now_ns(), |r, j, a| {
                super::token::mint_assignment(
                    &tokens,
                    &r.api_key,
                    r,
                    j,
                    a,
                    rtc_core::util::unix_ms() / 1000,
                )
            })
            .await
        {
            Ok(state) => {
                let mut job = context.job.clone();
                job.state = Some(state);
                return Ok(Assigned {
                    context,
                    worker,
                    job,
                    via_rpc: false,
                });
            }
            Err(WorkerError::Unavailable | WorkerError::Closed) => continue,
            Err(error) => return Err(error),
        }
    }
}
pub(crate) fn to_proto(job: &AgentJobRecord) -> pb::Job {
    pb::Job {
        id: job.id.clone(),
        dispatch_id: job.dispatch_id.clone(),
        r#type: job.job_type,
        room: Some(crate::convert::room_info_to_proto(&job.room)),
        participant: job
            .participant
            .as_ref()
            .map(crate::convert::participant_info_to_proto),
        namespace: job.namespace.clone(),
        metadata: job.metadata.clone(),
        agent_name: job.agent_name.clone(),
        deployment: job.deployment.clone(),
        attributes: job.attributes.clone().into_iter().collect(),
        enable_recording: job.enable_recording,
        enable_redaction: job.enable_redaction,
        thread_id: job.thread_id.clone(),
        thread_session_channel: job.thread_session_channel,
        state: job.state.as_ref().map(|state| pb::JobState {
            status: state.status,
            error: state.error.clone(),
            started_at: state.started_at_ns,
            accepted_at: state.accepted_at_ns,
            assigned_at: state.assigned_at_ns,
            ended_at: state.ended_at_ns,
            updated_at: state.updated_at_ns,
            participant_identity: state.participant_identity.clone(),
            worker_id: state.worker_id.clone(),
            agent_id: state.agent_id.clone(),
            reason: state.reason,
            attempts: state.attempts,
            first_started_at: state.first_started_at_ns,
            agent_failed_attempts_ns: state.agent_failed_attempts_ns,
            workers_asked: state.workers_asked,
            join_reported_at: state.join_reported_at_ns,
            join_abandoned_at: state.join_abandoned_at_ns,
        }),
        created_at: 0,
    }
}
fn to_record(job: &pb::Job) -> AgentJobRecord {
    AgentJobRecord {
        id: job.id.clone(),
        dispatch_id: job.dispatch_id.clone(),
        job_type: job.r#type,
        room: crate::convert::room_info_from_proto(job.room.as_ref().expect("launch room")),
        participant: job
            .participant
            .as_ref()
            .map(crate::convert::participant_info_from_proto),
        namespace: job.namespace.clone(),
        metadata: job.metadata.clone(),
        agent_name: job.agent_name.clone(),
        deployment: job.deployment.clone(),
        attributes: job.attributes.clone().into_iter().collect(),
        enable_recording: job.enable_recording,
        enable_redaction: job.enable_redaction,
        thread_id: job.thread_id.clone(),
        thread_session_channel: job.thread_session_channel,
        state: job.state.as_ref().map(|state| AgentJobState {
            status: state.status,
            error: state.error.clone(),
            started_at_ns: state.started_at,
            accepted_at_ns: state.accepted_at,
            assigned_at_ns: state.assigned_at,
            ended_at_ns: state.ended_at,
            updated_at_ns: state.updated_at,
            participant_identity: state.participant_identity.clone(),
            worker_id: state.worker_id.clone(),
            agent_id: state.agent_id.clone(),
            reason: state.reason,
            attempts: state.attempts,
            first_started_at_ns: state.first_started_at,
            agent_failed_attempts_ns: state.agent_failed_attempts_ns,
            workers_asked: state.workers_asked,
            join_reported_at_ns: state.join_reported_at,
            join_abandoned_at_ns: state.join_abandoned_at,
        }),
    }
}

#[cfg(test)]
#[path = "bridge/lifecycle_tests.rs"]
mod lifecycle_tests;

#[cfg(test)]
#[path = "bridge/settle_tests.rs"]
mod settle_tests;
