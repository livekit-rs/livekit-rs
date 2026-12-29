//! Agent dispatch request contract from the pinned upstream service.
//!
//! Dispatch persistence belongs to the room owner. A dispatch with no assigned
//! worker has no jobs; accepting it never fabricates an agent job or participant.

use lk_protocol::livekit as pb;

use super::super::codec::{Codec, decode, encode};
use super::super::error::{Code, TwirpError};
use crate::auth::VerifiedToken;
use crate::auth::permissions::ensure_admin;
use crate::state::AppState;
use axum::response::Response;
use lk_protocol::twirp_json::livekit as tj;

// Go pkg/limits.MaxIdentifierLength applies to both agent creation paths.
pub(crate) const MAX_AGENT_NAME_BYTES: usize = 256;

struct DispatchLimits {
    room_name: i64,
    metadata: Option<usize>,
    attributes: Option<usize>,
    lk_attributes: Option<usize>,
}

/// Typed requests after the generated transport decoder and service preflight.
#[derive(Debug)]
pub enum DispatchRequest {
    Create(pb::CreateAgentDispatchRequest),
    Delete(pb::DeleteAgentDispatchRequest),
    List(pb::ListAgentDispatchRequest),
}

/// Decode before authentication, matching generated Twirp handlers. Creation
/// then checks deployment, metadata and attributes in upstream service order.
pub fn prepare(
    auth: Option<&VerifiedToken>,
    method: &str,
    codec: Codec,
    body: &[u8],
    max_metadata: Option<usize>,
    max_attributes: Option<usize>,
    max_lk_attributes: Option<usize>,
) -> Result<DispatchRequest, TwirpError> {
    prepare_with_limits(
        auth,
        method,
        codec,
        body,
        DispatchLimits {
            room_name: 0,
            metadata: max_metadata,
            attributes: max_attributes,
            lk_attributes: max_lk_attributes,
        },
    )
}

fn prepare_with_limits(
    auth: Option<&VerifiedToken>,
    method: &str,
    codec: Codec,
    body: &[u8],
    limits: DispatchLimits,
) -> Result<DispatchRequest, TwirpError> {
    match method {
        "CreateDispatch" => {
            let req: pb::CreateAgentDispatchRequest = decode(codec, body)?;
            ensure_admin(auth, &req.room)?;
            validate_deployment(&req.deployment)?;
            if req.agent_name.len() > MAX_AGENT_NAME_BYTES {
                return Err(TwirpError::new(
                    Code::InvalidArgument,
                    "agent name exceeds limit",
                ));
            }
            crate::twirp::room_service::check_room_name_limit(limits.room_name, &req.room)?;
            if exceeds(limits.metadata, req.metadata.len()) {
                return Err(TwirpError::new(
                    Code::InvalidArgument,
                    "metadata size exceeds limits",
                ));
            }
            // agent_dispatch_service.go:79-83 checks non-`lk.` then `lk.` bytes; the lk. error is
            // `fmt.Errorf("%w: lk. attributes max size %d", ErrAttributeExceedsLimits, MaxLK)`.
            let (general_size, lk_size) = rtc_core::config::split_attributes_size(
                req.attributes.iter().map(|(k, v)| (k.as_str(), v.as_str())),
            );
            if exceeds(limits.attributes, general_size) {
                return Err(TwirpError::new(
                    Code::InvalidArgument,
                    "attribute size exceeds limits",
                ));
            }
            if exceeds(limits.lk_attributes, lk_size) {
                return Err(TwirpError::new(
                    Code::InvalidArgument,
                    format!(
                        "attribute size exceeds limits: lk. attributes max size {}",
                        limits.lk_attributes.unwrap_or(0)
                    ),
                ));
            }
            validate_thread_id(&req.thread_id)?;
            validate_thread_session_channel(req.thread_session_channel)?;
            Ok(DispatchRequest::Create(req))
        }
        "DeleteDispatch" => {
            let req: pb::DeleteAgentDispatchRequest = decode(codec, body)?;
            ensure_admin(auth, &req.room)?;
            Ok(DispatchRequest::Delete(req))
        }
        "ListDispatch" => {
            let req: pb::ListAgentDispatchRequest = decode(codec, body)?;
            ensure_admin(auth, &req.room)?;
            Ok(DispatchRequest::List(req))
        }
        _ => Err(TwirpError::new(
            Code::Unimplemented,
            "unknown agent dispatch method",
        )),
    }
}

fn exceeds(limit: Option<usize>, size: usize) -> bool {
    limit.is_some_and(|limit| limit != 0 && size > limit)
}

/// Upstream validates UTF-8 bytes, not Unicode character categories. Non-ASCII
/// whitespace is therefore accepted, while ASCII controls, DEL and `_` fail.
pub fn validate_deployment(deployment: &str) -> Result<(), TwirpError> {
    if deployment.len() > 64 {
        return Err(TwirpError::new(
            Code::InvalidArgument,
            "deployment exceeds 64 bytes",
        ));
    }
    for (position, byte) in deployment.bytes().enumerate() {
        if byte == b'_' {
            return Err(TwirpError::new(
                Code::InvalidArgument,
                "deployment contains reserved character '_'",
            ));
        }
        if byte <= b' ' || byte == 0x7f {
            return Err(TwirpError::new(
                Code::InvalidArgument,
                format!("deployment contains whitespace or control byte at position {position}"),
            ));
        }
    }
    Ok(())
}

pub fn validate_thread_id(thread_id: &str) -> Result<(), TwirpError> {
    if !thread_id.is_empty() && !rtc_core::ids::is_valid_agent_thread_id(thread_id) {
        return Err(TwirpError::invalid_argument_arg(
            "thread_id",
            &format!(
                "thread id must be an {} agent thread id",
                rtc_core::ids::AGENT_THREAD_PREFIX
            ),
        ));
    }
    Ok(())
}

pub fn validate_thread_session_channel(channel: i32) -> Result<(), TwirpError> {
    if pb::ThreadSessionChannel::try_from(channel).is_err() {
        return Err(TwirpError::invalid_argument_arg(
            "thread_session_channel",
            &format!("unknown thread session channel {channel}"),
        ));
    }
    Ok(())
}

/// Execute against the room task's shared dispatch registry. No agent worker or
/// successful job is inferred from accepting a dispatch record.
pub async fn call(
    state: &AppState,
    auth: Option<&VerifiedToken>,
    method: &str,
    codec: Codec,
    body: &[u8],
) -> Result<Response, TwirpError> {
    let prepared = prepare_with_limits(
        auth,
        method,
        codec,
        body,
        DispatchLimits {
            room_name: state.config.limits.max_room_name_length,
            metadata: state.config.limits.max_metadata_size,
            attributes: state.config.limits.max_attributes_size,
            lk_attributes: state.config.limits.max_lk_attributes_size,
        },
    )?;
    match prepared {
        DispatchRequest::Create(req) => {
            if let Some(router) = &state.room_control {
                if state.config.room.auto_create {
                    router
                        .create_room(pb::CreateRoomRequest {
                            name: req.room.clone(),
                            ..Default::default()
                        })
                        .await
                        .map_err(crate::twirp::worker_error::failure)?;
                }
                let dispatch = router
                    .create_dispatch(pb::AgentDispatch {
                        id: rtc_core::ids::new_sid("AD_"),
                        agent_name: req.agent_name,
                        room: req.room,
                        metadata: req.metadata,
                        restart_policy: req.restart_policy,
                        deployment: req.deployment,
                        attributes: req.attributes,
                        thread_id: req.thread_id,
                        thread_session_channel: req.thread_session_channel,
                        ..Default::default()
                    })
                    .await
                    .map_err(crate::twirp::worker_error::failure)?;
                return Ok(encode::<pb::AgentDispatch, tj::AgentDispatch>(
                    codec, &dispatch,
                ));
            }
            if state.config.room.auto_create {
                // Fixed AgentDispatchService calls router.CreateRoom, including
                // its method-scoped retry/accepted-operation boundary. Reuse
                // that local boundary without RoomService's roomCreate grant.
                crate::twirp::room_service::create_local_owner_request(
                    state,
                    pb::CreateRoomRequest {
                        name: req.room.clone(),
                        ..Default::default()
                    },
                )
                .await?;
            }
            let dispatch = state
                .local_dispatch
                .create(pb::AgentDispatch {
                    id: rtc_core::ids::new_sid("AD_"),
                    agent_name: req.agent_name,
                    room: req.room,
                    metadata: req.metadata,
                    restart_policy: req.restart_policy,
                    deployment: req.deployment,
                    attributes: req.attributes,
                    thread_id: req.thread_id,
                    thread_session_channel: req.thread_session_channel,
                    ..Default::default()
                })
                .await
                .map_err(crate::twirp::worker_error::failure)?;
            Ok(encode::<pb::AgentDispatch, tj::AgentDispatch>(
                codec, &dispatch,
            ))
        }

        DispatchRequest::Delete(req) => {
            if let Some(router) = &state.room_control {
                let dispatch = router
                    .delete_dispatch(req)
                    .await
                    .map_err(crate::twirp::worker_error::failure)?;
                return Ok(encode::<pb::AgentDispatch, tj::AgentDispatch>(
                    codec, &dispatch,
                ));
            }
            let dispatch = state
                .local_dispatch
                .delete(req)
                .await
                .map_err(crate::twirp::worker_error::failure)?;
            Ok(encode::<pb::AgentDispatch, tj::AgentDispatch>(
                codec, &dispatch,
            ))
        }
        DispatchRequest::List(req) => {
            if let Some(router) = &state.room_control {
                let dispatches = router
                    .list_dispatches(req)
                    .await
                    .map_err(crate::twirp::worker_error::failure)?;
                return Ok(encode::<
                    pb::ListAgentDispatchResponse,
                    tj::ListAgentDispatchResponse,
                >(codec, &dispatches));
            }
            let result = state
                .local_dispatch
                .list(req)
                .await
                .map_err(crate::twirp::worker_error::failure)?;
            Ok(encode::<
                pb::ListAgentDispatchResponse,
                tj::ListAgentDispatchResponse,
            >(codec, &result))
        }
    }
}

#[cfg(test)]
mod tests;
