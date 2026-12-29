//! Fixed AgentDispatchInternal topics bound to an instantiated room generation.
//!
//! Public authentication/limits/auto-create stay in the public adapter. This is
//! trusted PSRPC control, not an HTTP loopback or a second dispatch store.
use crate::room_control::catalog::RoomCatalog;
use crate::service_bus::rpc_transport::RpcBus;
use crate::service_bus::{
    redis_transport::RedisTransport,
    rpc::{MethodSpec, RpcError, RpcRetirement, RpcServer, ServerGroup, ServerLimits},
};
use lk_protocol::livekit as pb;
use rtc_core::ids::{RoomKey, RoomSid};
use rtc_runtime::api::{AgentDispatchOptions, AgentDispatchRecord};
use rtc_runtime::{RoomManager, RoomOwnerHandle};
use std::sync::Arc;

pub fn method(room: &str, method: &str) -> MethodSpec {
    MethodSpec {
        service: "AgentDispatchInternal".into(),
        method: method.into(),
        topics: vec![room.into()],
        require_claim: true,
        queue: true,
    }
}

/// Persist the dispatch records a room generation already holds, mirroring the
/// per-record `StoreAgentDispatch` that Go's `NewRoom` performs through
/// `createAgentDispatchesFromRoomAgent` (`room.go:308`, `:1897-1913`).
///
/// A write failure is logged and dropped, exactly like the oracle: the room is
/// created and answers regardless, because the records were inserted in memory
/// before the store was attempted.
pub(crate) async fn persist_materialized(store: &RoomCatalog, owner: &RoomOwnerHandle) {
    let dispatches = match owner.list_agent_dispatches(None).await {
        Ok(dispatches) => dispatches,
        Err(error) => {
            tracing::warn!(?error, "could not read materialized room dispatches");
            return;
        }
    };
    for dispatch in dispatches {
        if let Err(error) = store.store_agent_dispatch(&to_proto(dispatch)).await {
            tracing::warn!(?error, "could not store materialized room dispatch");
        }
    }
}

/// Owns exactly one room generation's three actual subscription groups.
/// This must be stored alongside that generation's RoomTopics, never by name
/// alone; the caller fences retirement against the registered RoomSID.
pub struct AgentDispatchTopics {
    sid: RoomSid,
    servers: Vec<RpcServer>,
    accepted: Arc<crate::room_control::accepted::Accepted>,
    owns_accepted: bool,
}
impl AgentDispatchTopics {
    /// Returns only after all six request/claim subscriptions acknowledge Redis
    /// readiness. Partial failures retire every earlier acceptance group.
    pub async fn register(
        manager: &RoomManager,
        key: &RoomKey,
        sid: &RoomSid,
        bus: Arc<RedisTransport>,
        limits: ServerLimits,
    ) -> Result<Self, RpcError> {
        let owner = manager.capture_room_owner(key, sid).map_err(api_error)?;
        Self::register_captured(owner, bus.into(), limits, None).await
    }
    pub(crate) async fn register_captured(
        owner: RoomOwnerHandle,
        bus: RpcBus,
        limits: ServerLimits,
        dispatch_store: Option<Arc<RoomCatalog>>,
    ) -> Result<Self, RpcError> {
        Self::register_inner(
            owner,
            bus,
            limits,
            Arc::new(crate::room_control::accepted::Accepted::default()),
            true,
            dispatch_store,
            None,
        )
        .await
    }
    pub(crate) async fn register_with_accepted(
        owner: RoomOwnerHandle,
        bus: RpcBus,
        limits: ServerLimits,
        accepted: Arc<crate::room_control::accepted::Accepted>,
        dispatch_store: Option<Arc<RoomCatalog>>,
        group: Option<&mut ServerGroup>,
    ) -> Result<Self, RpcError> {
        Self::register_inner(owner, bus, limits, accepted, false, dispatch_store, group).await
    }
    async fn register_inner(
        owner: RoomOwnerHandle,
        bus: RpcBus,
        limits: ServerLimits,
        accepted: Arc<crate::room_control::accepted::Accepted>,
        owns_accepted: bool,
        dispatch_store: Option<Arc<RoomCatalog>>,
        group: Option<&mut ServerGroup>,
    ) -> Result<Self, RpcError> {
        let mut ungrouped = ServerGroup::sequential(bus.clone());
        let group = group.unwrap_or(&mut ungrouped);
        let key = owner.key().clone();
        let sid = owner.sid().clone();
        let mut servers = Vec::new();
        let result: Result<(), RpcError> = async {
            let captured = owner.clone();
            let operations = accepted.clone();
            let mutations = Arc::new(tokio::sync::Mutex::new(()));
            let create_lock = mutations.clone();
            let store = dispatch_store.clone();
            servers.push(
                RpcServer::register_with_raw_in_group::<pb::AgentDispatch, pb::AgentDispatch, _, _>(
                    method(&key.name.0, "CreateDispatch"),
                    limits,
                    move |_, request| {
                        let owner = captured.clone();
                        let store = store.clone();
                        let lock = create_lock.clone();
                        {
                            let operations = operations.clone();
                            async move {
                                let sid = owner.sid().clone();
                                operations
                                    .run(&sid, async move {
                                        let _guard = lock.lock().await;
                                        create(&owner, store.as_deref(), request.message).await
                                    })
                                    .await
                            }
                        }
                    },
                    None,
                    group,
                )
                .await?,
            );
            let captured = owner.clone();
            let operations = accepted.clone();
            servers.push(
                RpcServer::register_with_raw_in_group::<
                    pb::DeleteAgentDispatchRequest,
                    pb::AgentDispatch,
                    _,
                    _,
                >(
                    method(&key.name.0, "DeleteDispatch"),
                    limits,
                    move |_, request| {
                        let lock = mutations.clone();
                        let store = dispatch_store.clone();
                        let owner = captured.clone();
                        {
                            let operations = operations.clone();
                            async move {
                                let sid = owner.sid().clone();
                                operations
                                    .run(&sid, async move {
                                        let _guard = lock.lock().await;
                                        delete(&owner, store.as_deref(), request.message).await
                                    })
                                    .await
                            }
                        }
                    },
                    None,
                    group,
                )
                .await?,
            );
            let captured = owner.clone();
            let operations = accepted.clone();
            servers.push(
                RpcServer::register_with_raw_in_group::<
                    pb::ListAgentDispatchRequest,
                    pb::ListAgentDispatchResponse,
                    _,
                    _,
                >(
                    method(&key.name.0, "ListDispatch"),
                    limits,
                    move |_, request| {
                        let owner = captured.clone();
                        {
                            let operations = operations.clone();
                            async move {
                                let sid = owner.sid().clone();
                                operations
                                    .run(&sid, async move { list(&owner, request.message).await })
                                    .await
                            }
                        }
                    },
                    None,
                    group,
                )
                .await?,
            );
            Ok(())
        }
        .await;
        if let Err(error) = result {
            // Stop acceptance and retain its acknowledged retirement before any
            // independently accepted body can outlive the registration attempt.
            for server in servers {
                let _ = accepted.retire_server(&sid, server).await;
            }
            if owns_accepted {
                accepted.finish().await;
            }
            return Err(error);
        }
        Ok(Self {
            sid: sid.clone(),
            servers,
            accepted,
            owns_accepted,
        })
    }
    pub fn sid(&self) -> &RoomSid {
        &self.sid
    }
    /// Stop new acceptance. Shared production owners retain receipts and join
    /// application tasks in their external shutdown tracker; the convenience
    /// constructor owns its tracker and completes that join here.
    pub async fn retire(self) -> Result<Vec<RpcRetirement>, RpcError> {
        let mut failure = None;
        for server in self.servers {
            if let Err(error) = self.accepted.retire_server(&self.sid, server).await
                && failure.is_none()
            {
                failure = Some(error);
            }
        }
        // Product owners share their externally joined generation tracker. The
        // convenience constructor owns its tracker and must join it here.
        if self.owns_accepted {
            self.accepted.finish().await;
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(Vec::new()),
        }
    }
}

fn check_room(owner: &RoomOwnerHandle, room: &str) -> Result<(), RpcError> {
    if owner.key().name.0 != room {
        // A trusted caller cannot use one generation capability to mutate some
        // other room. This internal invariant is not a public validation policy.
        return Err(RpcError::new(
            "failed_precondition",
            "owner request room does not match registered topic",
        ));
    }
    Ok(())
}
async fn create(
    owner: &RoomOwnerHandle,
    dispatch_store: Option<&RoomCatalog>,
    request: pb::AgentDispatch,
) -> Result<pb::AgentDispatch, RpcError> {
    check_room(owner, &request.room)?;
    let options = AgentDispatchOptions {
        id: request.id,
        agent_name: request.agent_name,
        metadata: request.metadata,
        restart_policy: request.restart_policy,
        deployment: request.deployment,
        attributes: request.attributes.into_iter().collect(),
        thread_id: request.thread_id,
        thread_session_channel: request.thread_session_channel,
    };
    let Some(store) = dispatch_store else {
        return owner
            .create_agent_dispatch(options)
            .await
            .map(to_proto)
            .map_err(api_error);
    };
    let (record, commit) = owner
        .prepare_agent_dispatch(options)
        .await
        .map_err(api_error)?;
    let record = to_proto(record);
    store
        .store_agent_dispatch(&record)
        .await
        .map_err(RpcError::from)?;
    match commit.await {
        Ok(Some(evicted)) => forget_dispatch(store, &record.room, &evicted).await,
        Ok(None) => {}
        Err(error) => {
            if matches!(error, rtc_runtime::ApiError::ResourceExhausted(_)) {
                forget_dispatch(store, &record.room, &record.id).await;
            }
            return Err(api_error(error));
        }
    }
    Ok(record)
}

async fn forget_dispatch(store: &RoomCatalog, room: &str, id: &str) {
    if let Err(error) = store.delete_agent_dispatch(room, id).await {
        tracing::warn!(?error, id, "could not delete agent dispatch");
    }
}
async fn delete(
    owner: &RoomOwnerHandle,
    store: Option<&RoomCatalog>,
    request: pb::DeleteAgentDispatchRequest,
) -> Result<pb::AgentDispatch, RpcError> {
    check_room(owner, &request.room)?;
    let record = owner
        .delete_agent_dispatch(&request.dispatch_id)
        .await
        .map_err(api_error)?;
    if let Some(store) = store {
        forget_dispatch(store, &record.room, &record.id).await;
    }
    Ok(to_proto(record))
}
async fn list(
    owner: &RoomOwnerHandle,
    request: pb::ListAgentDispatchRequest,
) -> Result<pb::ListAgentDispatchResponse, RpcError> {
    check_room(owner, &request.room)?;
    owner
        .list_agent_dispatches(
            (!request.dispatch_id.is_empty()).then_some(request.dispatch_id.as_str()),
        )
        .await
        .map(|dispatches| pb::ListAgentDispatchResponse {
            agent_dispatches: dispatches.into_iter().map(to_proto).collect(),
        })
        .map_err(api_error)
}
fn api_error(error: rtc_runtime::ApiError) -> RpcError {
    // Retain the current actual public/runtime mapping, including MetadataLimit;
    // no string matching can turn a remote application error into NoResponse.
    let error: crate::twirp::error::TwirpError = error.into();
    let mut result = RpcError::new(error.code.as_str(), error.msg);
    result.application_metadata = error.meta;
    result
}
fn to_proto(dispatch: AgentDispatchRecord) -> pb::AgentDispatch {
    pb::AgentDispatch {
        id: dispatch.id,
        agent_name: dispatch.agent_name,
        room: dispatch.room,
        metadata: dispatch.metadata,
        restart_policy: dispatch.restart_policy,
        deployment: dispatch.deployment,
        attributes: dispatch.attributes.into_iter().collect(),
        thread_id: dispatch.thread_id,
        thread_session_channel: dispatch.thread_session_channel,
        state: Some(pb::AgentDispatchState {
            jobs: dispatch
                .jobs
                .iter()
                .map(crate::agent::bridge::to_proto)
                .collect(),
            created_at: dispatch.created_at_ns,
            deleted_at: 0,
            // The pinned Go server leaves the trigger unspecified.
            trigger: 0,
        }),
    }
}

#[cfg(test)]
mod tests;
