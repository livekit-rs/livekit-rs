//! Server-initiated RPC (`RoomService.PerformRpc`, participant.go:4631-4751).
//!
//! The server sends a reliable `DataPacket{participant_identity: <id>,
//! rpc_request{id, method, payload, response_timeout_ms, version: 1}}` to the
//! destination participant and waits for its `rpc_ack` (7 s) and `rpc_response`
//! (the response timeout, default 15 s). Acks and responses from the destination
//! participant whose request id is pending here are consumed by
//! [`crate::data::LiveKitDataHandler`] and routed to [`RpcRegistry`].
//!
//! The public standalone and distributed paths use real typed PSRPC consumers.
//! A captured owner provides genuine RR media RTT for the wire response budget;
//! the server's absolute ACK and response deadlines retain their full budgets.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use lk_protocol::livekit as pb;
use prost::Message;
use rtc_core::ids::{Identity, ParticipantSid, RoomKey};
use rtc_core::media_api::DataKind;
use rtc_runtime::ApiError;
use tokio::sync::oneshot;

use crate::state::AppState;

/// `DataChannelRpcMaxPayloadBytes`.
pub const MAX_PAYLOAD_BYTES: usize = 15_360;
/// `DataChannelRpcMaxRoundTripLatency`.
pub const ACK_TIMEOUT: Duration = Duration::from_secs(7);
/// `DataChannelRpcDefaultResponseTimeout`.
pub const DEFAULT_RESPONSE_TIMEOUT_MS: u32 = 15_000;

fn response_budget_ms(requested: u32) -> u32 {
    if requested == 0 {
        DEFAULT_RESPONSE_TIMEOUT_MS
    } else {
        requested
    }
}

fn wire_budget_ms(timeout: u32, rtt: u32) -> u32 {
    if rtt < timeout {
        timeout - rtt
    } else {
        timeout
    }
}

fn request_budget(requested: u32) -> Duration {
    Duration::from_millis(u64::from(response_budget_ms(requested))) + ACK_TIMEOUT
}

/// RoomService.PerformRpc gives every PSRPC attempt the full response window
/// plus one ACK round trip. A generic retry timeout must not shorten that window.
pub(crate) async fn call_participant(
    client: &crate::service_bus::rpc::RpcClient,
    policy: crate::workers::retry::RpcPolicy,
    method: &crate::service_bus::rpc::MethodSpec,
    request: &pb::PerformRpcRequest,
) -> Result<pb::PerformRpcResponse, crate::service_bus::rpc::RpcError> {
    let mut retry = crate::workers::retry::GenericRetry::new(policy);
    let mut options = crate::service_bus::rpc::CallOptions::new(policy.request_timeout())
        .with_request_timeout(request_budget(request.response_timeout_ms));
    options.selection.accept_first = true;
    options.selection.affinity_timeout = Some(Duration::from_secs(1));
    loop {
        let attempt = options.retry_attempt(retry.timeout());
        match Box::pin(client.unary(method, request, attempt)).await {
            Ok(response) => return Ok(response),
            Err(error) if retry.next(&error) => error.pace_retry().await,
            Err(error) => return Err(error),
        }
    }
}

/// Bound on concurrently pending server RPCs.
pub const MAX_PENDING: usize = 4_096;

/// Built-in `DataChannelRpcErrorCode`s.
pub mod codes {
    pub const APPLICATION_ERROR: u32 = 1500;
    pub const CONNECTION_TIMEOUT: u32 = 1501;
    pub const RESPONSE_TIMEOUT: u32 = 1502;
    pub const RECIPIENT_DISCONNECTED: u32 = 1503;
    pub const RESPONSE_PAYLOAD_TOO_LARGE: u32 = 1504;
    pub const SEND_FAILED: u32 = 1505;
    pub const UNSUPPORTED_METHOD: u32 = 1400;
    pub const RECIPIENT_NOT_FOUND: u32 = 1401;
    pub const REQUEST_PAYLOAD_TOO_LARGE: u32 = 1402;
    pub const UNSUPPORTED_SERVER: u32 = 1403;
    pub const UNSUPPORTED_VERSION: u32 = 1404;
}

/// psrpc error class an RPC error maps to (`DataChannelRpcError.PsrpcError`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RpcErrorClass {
    Internal,
    Canceled,
    Unavailable,
    InvalidArgument,
    NotFound,
    Unimplemented,
}

/// `utils.DataChannelRpcError`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataChannelRpcError {
    pub code: u32,
    pub message: String,
    pub data: String,
}

impl DataChannelRpcError {
    pub fn built_in(code: u32) -> Self {
        let message = match code {
            codes::APPLICATION_ERROR => "Application error in method handler",
            codes::CONNECTION_TIMEOUT => "Connection timeout",
            codes::RESPONSE_TIMEOUT => "Response timeout",
            codes::RECIPIENT_DISCONNECTED => "Recipient disconnected",
            codes::RESPONSE_PAYLOAD_TOO_LARGE => "Response payload too large",
            codes::SEND_FAILED => "Failed to send",
            codes::UNSUPPORTED_METHOD => "Method not supported at destination",
            codes::RECIPIENT_NOT_FOUND => "Recipient not found",
            codes::REQUEST_PAYLOAD_TOO_LARGE => "Request payload too large",
            codes::UNSUPPORTED_SERVER => "RPC not supported by server",
            codes::UNSUPPORTED_VERSION => "Unsupported RPC version",
            _ => "",
        };
        Self {
            code,
            message: message.to_string(),
            data: String::new(),
        }
    }

    /// psrpc code; MalformedRequest → invalid_argument and MalformedResponse →
    /// internal after the Twirp translation.
    pub fn class(&self) -> RpcErrorClass {
        match self.code {
            codes::CONNECTION_TIMEOUT | codes::RESPONSE_TIMEOUT => RpcErrorClass::Canceled,
            codes::RECIPIENT_DISCONNECTED => RpcErrorClass::Unavailable,
            codes::UNSUPPORTED_METHOD | codes::REQUEST_PAYLOAD_TOO_LARGE => {
                RpcErrorClass::InvalidArgument
            }
            codes::RECIPIENT_NOT_FOUND => RpcErrorClass::NotFound,
            codes::UNSUPPORTED_SERVER | codes::UNSUPPORTED_VERSION => RpcErrorClass::Unimplemented,
            _ => RpcErrorClass::Internal,
        }
    }
}

impl std::fmt::Display for DataChannelRpcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.data.is_empty() {
            write!(f, "RpcError {}: {}", self.code, self.message)
        } else {
            write!(f, "RpcError {}: {}: {}", self.code, self.message, self.data)
        }
    }
}

/// PerformRpc failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RpcFailure {
    Rpc(DataChannelRpcError),
    Api(ApiError),
}

/// What the destination answered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RpcOutcome {
    Payload(String),
    Error(DataChannelRpcError),
}

struct Pending {
    participant: ParticipantSid,
    ack: Option<oneshot::Sender<()>>,
    response: Option<oneshot::Sender<RpcOutcome>>,
}

/// Pending server-initiated RPCs, keyed by request id.
#[derive(Default)]
pub struct RpcRegistry {
    pending: Mutex<RegistryState>,
}

#[derive(Default)]
struct RegistryState {
    calls: HashMap<String, Pending>,
    late_acks: HashMap<String, LateAck>,
}

struct LateAck {
    participant: ParticipantSid,
    recorded: tokio::time::Instant,
    // A response stops the ACK timer. A response timeout leaves it running.
    deadline: Option<tokio::time::Instant>,
}

impl RegistryState {
    fn remember_ack(
        &mut self,
        id: String,
        participant: ParticipantSid,
        deadline: Option<tokio::time::Instant>,
    ) {
        let recorded = tokio::time::Instant::now();
        if self.late_acks.len() >= MAX_PENDING {
            self.late_acks
                .retain(|_, ack| ack.deadline.is_none_or(|d| recorded < d));
            if self.late_acks.len() >= MAX_PENDING
                && let Some(oldest) = self
                    .late_acks
                    .iter()
                    .min_by_key(|(_, ack)| ack.recorded)
                    .map(|(id, _)| id.clone())
            {
                self.late_acks.remove(&oldest);
            }
        }
        self.late_acks.insert(
            id,
            LateAck {
                participant,
                recorded,
                deadline,
            },
        );
    }
}

impl RpcRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a pending server RPC.
    ///
    /// Register before sending so a fast ACK or response can resolve the
    /// call even while the send is still completing.
    pub fn register(
        &self,
        id: &str,
        participant: ParticipantSid,
    ) -> Option<(oneshot::Receiver<()>, oneshot::Receiver<RpcOutcome>)> {
        let mut map = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if map.calls.len() >= MAX_PENDING {
            return None;
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        let (resp_tx, resp_rx) = oneshot::channel();
        map.late_acks.remove(id);
        map.calls.insert(
            id.to_string(),
            Pending {
                participant,
                ack: Some(ack_tx),
                response: Some(resp_tx),
            },
        );
        Some((ack_rx, resp_rx))
    }

    fn remove(&self, id: &str) {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .calls
            .remove(id);
    }

    /// Consume only the first ACK from the targeted participant, even when
    /// the response arrived before the ACK.
    pub fn handle_ack(&self, sender: &ParticipantSid, request_id: &str) -> bool {
        let mut map = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(p) = map.calls.get_mut(request_id) {
            if &p.participant != sender {
                return false;
            }
            let Some(tx) = p.ack.take() else {
                return false;
            };
            let _ = tx.send(());
            return true;
        }
        let Some(ack) = map.late_acks.get(request_id) else {
            return false;
        };
        if &ack.participant != sender {
            return false;
        }
        let deadline = ack.deadline;
        map.late_acks.remove(request_id);
        deadline.is_none_or(|d| tokio::time::Instant::now() < d)
    }

    // ParticipantImpl's response timer removes only the response handler.
    // Keep no channels or payloads while waiting for the original ACK deadline.
    fn expire_response(&self, id: &str, deadline: tokio::time::Instant) {
        let mut map = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((id, pending)) = map.calls.remove_entry(id)
            && pending.ack.is_some()
            && tokio::time::Instant::now() < deadline
        {
            map.remember_ack(id, pending.participant, Some(deadline));
        }
    }

    /// `handleIncomingRpcResponse`: resolves (and removes) the pending RPC.
    pub fn handle_response(
        &self,
        sender: &ParticipantSid,
        request_id: &str,
        outcome: RpcOutcome,
    ) -> bool {
        let mut map = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        let matches = map
            .calls
            .get(request_id)
            .is_some_and(|p| &p.participant == sender);
        if !matches {
            return false;
        }
        if let Some((id, mut p)) = map.calls.remove_entry(request_id) {
            if let Some(tx) = p.ack.take() {
                map.remember_ack(id, p.participant, None);
                let _ = tx.send(());
            }
            if let Some(tx) = p.response.take() {
                let _ = tx.send(outcome);
            }
        }
        true
    }

    /// Participant.Close resolves pending RPCs with 1503 and forgets late ACKs.
    pub(crate) fn disconnect_participant(&self, participant: &ParticipantSid) {
        let mut pending = self.pending.lock().unwrap_or_else(|p| p.into_inner());
        pending
            .late_acks
            .retain(|_, ack| &ack.participant != participant);
        let ids: Vec<_> = pending
            .calls
            .iter()
            .filter(|(_, value)| &value.participant == participant)
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            if let Some(mut value) = pending.calls.remove(&id) {
                if let Some(ack) = value.ack.take() {
                    let _ = ack.send(());
                }
                if let Some(response) = value.response.take() {
                    let _ = response.send(RpcOutcome::Error(DataChannelRpcError::built_in(
                        codes::RECIPIENT_DISCONNECTED,
                    )));
                }
            }
        }
    }
    pub fn pending_count(&self) -> usize {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .calls
            .len()
    }
}

/// Removes the pending entry on every exit path.
struct PendingGuard<'a> {
    registry: &'a RpcRegistry,
    id: String,
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        self.registry.remove(&self.id);
    }
}

/// Random RFC 4122 version-4 UUID string (`uuid.NewString()`).
pub fn new_uuid_v4() -> String {
    let mut b = [0u8; 16];
    rtc_core::util::fill_random(&mut b);
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    let hex: String = b.iter().map(|x| format!("{x:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

/// Encoded `DataPacket` carrying the RPC request.
pub fn rpc_request_packet(
    id: &str,
    method: &str,
    payload: &str,
    response_timeout_ms: u32,
) -> Vec<u8> {
    pb::DataPacket {
        kind: pb::data_packet::Kind::Reliable as i32,
        participant_identity: id.to_string(),
        value: Some(pb::data_packet::Value::RpcRequest(pb::RpcRequest {
            id: id.to_string(),
            method: method.to_string(),
            payload: payload.to_string(),
            response_timeout_ms,
            version: 1,
            ..Default::default()
        })),
        ..Default::default()
    }
    .encode_to_vec()
}

/// Perform an RPC on `destination` in `room`; returns the response payload.
pub async fn perform_rpc(
    state: &AppState,
    room: &RoomKey,
    destination: &Identity,
    method: &str,
    payload: &str,
    response_timeout_ms: u32,
) -> Result<String, RpcFailure> {
    let info = state
        .manager
        .list_rooms(&room.project, std::slice::from_ref(&room.name))
        .into_iter()
        .next()
        .ok_or_else(|| RpcFailure::Api(ApiError::Unavailable("no response from servers".into())))?;
    let owner = state
        .manager
        .capture_room_owner(room, &info.sid)
        .map_err(RpcFailure::Api)?;
    perform_rpc_bound(
        state,
        room,
        destination,
        method,
        payload,
        response_timeout_ms,
        Some(&owner),
    )
    .await
}

/// Accepted PSRPC work retains the exact owner actor across name reuse.
pub(crate) async fn perform_rpc_bound(
    state: &AppState,
    room: &RoomKey,
    destination: &Identity,
    method: &str,
    payload: &str,
    response_timeout_ms: u32,
    owner: Option<&rtc_runtime::RoomOwnerHandle>,
) -> Result<String, RpcFailure> {
    perform_rpc_impl(
        RpcCallContext {
            registry: &state.rpc,
            state: Some(state),
            owner,
            expected_sid: None,
        },
        room,
        destination,
        method,
        payload,
        response_timeout_ms,
    )
    .await
}
pub(crate) async fn perform_rpc_owned(
    registry: &RpcRegistry,
    owner: &rtc_runtime::RoomOwnerHandle,
    destination: &Identity,
    method: &str,
    payload: &str,
    response_timeout_ms: u32,
    expected_sid: &ParticipantSid,
) -> Result<String, RpcFailure> {
    perform_rpc_impl(
        RpcCallContext {
            registry,
            state: None,
            owner: Some(owner),
            expected_sid: Some(expected_sid),
        },
        owner.key(),
        destination,
        method,
        payload,
        response_timeout_ms,
    )
    .await
}
/// The execution context `perform_rpc_impl` runs a data-channel RPC in: which
/// registry answers it, whether standalone state or an accepted owner actor
/// resolves the participant, and the SID a bound call must match. Bundling these
/// fixes clippy's `too_many_arguments` on that function.
struct RpcCallContext<'a> {
    registry: &'a RpcRegistry,
    state: Option<&'a AppState>,
    owner: Option<&'a rtc_runtime::RoomOwnerHandle>,
    expected_sid: Option<&'a ParticipantSid>,
}
async fn perform_rpc_impl(
    context: RpcCallContext<'_>,
    room: &RoomKey,
    destination: &Identity,
    method: &str,
    payload: &str,
    response_timeout_ms: u32,
) -> Result<String, RpcFailure> {
    let RpcCallContext {
        registry,
        state,
        owner,
        expected_sid,
    } = context;
    let timeout_ms = response_budget_ms(response_timeout_ms);
    // Like Go RoomManager.PerformRpc, resolve the accepted target before
    // ParticipantImpl.PerformRpc validates the request payload.
    let lookup = match owner {
        Some(owner) => owner.rpc_participant(destination.clone()).await,
        None => {
            let state = state.expect("standalone caller state");
            let info = state.manager.get_participant(room, destination).await;
            match info {
                Ok(info) => Ok((info.sid, 0)),
                Err(error) => Err(error),
            }
        }
    };
    let (participant, media_rtt_ms) = match lookup {
        Ok(participant) => participant,
        // A participant topic already accepted this call. A departure
        // during dispatch differs from a topic with no responders.
        Err(e @ ApiError::NotFound(_)) if owner.is_some() => return Err(RpcFailure::Api(e)),
        Err(ApiError::NotFound(_)) | Err(ApiError::Unavailable(_)) => {
            return Err(RpcFailure::Api(ApiError::Unavailable(
                "no response from servers".into(),
            )));
        }
        Err(e) => return Err(RpcFailure::Api(e)),
    };

    if expected_sid.is_some_and(|expected| expected != &participant) {
        return Err(RpcFailure::Api(ApiError::Unavailable(
            "no response from servers".into(),
        )));
    }
    if payload.len() > MAX_PAYLOAD_BYTES {
        return Err(RpcFailure::Rpc(DataChannelRpcError::built_in(
            codes::REQUEST_PAYLOAD_TOO_LARGE,
        )));
    }
    let id = new_uuid_v4();
    let Some((ack_rx, resp_rx)) = registry.register(&id, participant.clone()) else {
        return Err(RpcFailure::Api(ApiError::Unavailable(
            "too many pending RPC requests".into(),
        )));
    };
    let _guard = PendingGuard {
        registry,
        id: id.clone(),
    };

    let started = tokio::time::Instant::now();
    let packet = rpc_request_packet(
        &id,
        method,
        payload,
        wire_budget_ms(timeout_ms, media_rtt_ms),
    );
    let sending = async {
        match owner {
            Some(owner) => {
                owner
                    .send_data_with_nonce(
                        DataKind::Reliable,
                        packet,
                        Vec::new(),
                        vec![participant.clone()],
                        Vec::new(),
                    )
                    .await
            }
            None => {
                state
                    .expect("standalone caller state")
                    .manager
                    .send_data(
                        room,
                        DataKind::Reliable,
                        packet,
                        vec![destination.clone()],
                        Vec::new(),
                    )
                    .await
            }
        }
    };
    let result = send_with_outcome(
        started,
        sending,
        ack_rx,
        resp_rx,
        ACK_TIMEOUT,
        Duration::from_millis(timeout_ms as u64),
    )
    .await;
    if matches!(&result, Err(RpcFailure::Rpc(e)) if e.code == codes::RESPONSE_TIMEOUT) {
        registry.expire_response(&id, started + ACK_TIMEOUT);
    }
    result
}

/// Fixed participant.PerformRpc starts its timers before SendDataMessage. A
/// reliable transport waiting for fanout/backpressure cannot postpone either
/// deadline, and a genuine response is observable while that send is pending.
async fn send_with_outcome<SendingFuture>(
    started: tokio::time::Instant,
    sending: SendingFuture,
    ack_rx: oneshot::Receiver<()>,
    resp_rx: oneshot::Receiver<RpcOutcome>,
    ack_timeout: Duration,
    response_timeout: Duration,
) -> Result<String, RpcFailure>
where
    SendingFuture: std::future::Future<Output = Result<(), ApiError>>,
{
    let outcome = wait_for_outcome_at(ack_rx, resp_rx, started, ack_timeout, response_timeout);
    tokio::pin!(outcome, sending);
    tokio::select! {
        biased;
        result = &mut outcome => return result,
        sent = &mut sending => if let Err(error) = sent {
            return Err(RpcFailure::Api(ApiError::Internal(error.to_string())));
        },
    }
    outcome.await
}

/// Compatibility helper for the isolated outcome tests.
#[cfg(test)]
async fn wait_for_outcome(
    ack_rx: oneshot::Receiver<()>,
    resp_rx: oneshot::Receiver<RpcOutcome>,
    ack_timeout: Duration,
    response_timeout: Duration,
) -> Result<String, RpcFailure> {
    wait_for_outcome_at(
        ack_rx,
        resp_rx,
        tokio::time::Instant::now(),
        ack_timeout,
        response_timeout,
    )
    .await
}
async fn wait_for_outcome_at(
    mut ack_rx: oneshot::Receiver<()>,
    mut resp_rx: oneshot::Receiver<RpcOutcome>,
    started: tokio::time::Instant,
    ack_timeout: Duration,
    response_timeout: Duration,
) -> Result<String, RpcFailure> {
    let ack_timer = tokio::time::sleep_until(started + ack_timeout);
    let resp_timer = tokio::time::sleep_until(started + response_timeout);
    tokio::pin!(ack_timer);
    tokio::pin!(resp_timer);
    let mut acked = false;
    loop {
        tokio::select! {
            r = &mut ack_rx, if !acked => {
                // A dropped sender (entry removed) also stops the ack timer; the
                // response branch decides the outcome.
                let _ = r;
                acked = true;
            }
            r = &mut resp_rx => {
                return match r {
                    Ok(RpcOutcome::Payload(p)) => Ok(p),
                    Ok(RpcOutcome::Error(e)) => Err(RpcFailure::Rpc(e)),
                    Err(_) => Err(RpcFailure::Rpc(DataChannelRpcError::built_in(codes::RECIPIENT_DISCONNECTED))),
                };
            }
            _ = &mut ack_timer, if !acked => {
                return Err(RpcFailure::Rpc(DataChannelRpcError::built_in(codes::CONNECTION_TIMEOUT)));
            }
            _ = &mut resp_timer => {
                return Err(RpcFailure::Rpc(DataChannelRpcError::built_in(codes::RESPONSE_TIMEOUT)));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn short_response_timeout_keeps_only_the_remaining_ack_window() {
        let registry = RpcRegistry::new();
        let sender = ParticipantSid("recipient".into());
        let deadline = tokio::time::Instant::now() + ACK_TIMEOUT;
        for id in ["late", "expired", "acked"] {
            registry.register(id, sender.clone()).unwrap();
        }
        assert!(registry.handle_ack(&sender, "acked"));
        tokio::time::advance(Duration::from_secs(1)).await;
        for id in ["late", "expired", "acked"] {
            registry.expire_response(id, deadline);
        }
        assert_eq!(registry.pending_count(), 0);
        assert!(!registry.handle_response(&sender, "late", RpcOutcome::Payload(String::new())));
        assert!(!registry.handle_ack(&sender, "acked"));
        assert!(!registry.handle_ack(&ParticipantSid("other".into()), "late"));
        assert!(registry.handle_ack(&sender, "late"));
        assert!(!registry.handle_ack(&sender, "late"));
        tokio::time::advance(Duration::from_secs(6)).await;
        assert!(!registry.handle_ack(&sender, "expired"));
    }

    #[tokio::test]
    async fn accepted_rpc_resolves_destination_before_payload_limit() {
        let (state, net) = crate::test_support::state().await;
        let key = state.room_key("rpc-accepted-missing");
        let room = state
            .manager
            .create_room(key.clone(), Default::default())
            .await
            .unwrap();
        let owner = state.manager.capture_room_owner(&key, &room.sid).unwrap();
        for payload in ["x".repeat(MAX_PAYLOAD_BYTES + 1), String::new()] {
            let result = perform_rpc_bound(
                &state,
                &key,
                &Identity("departed".into()),
                "echo",
                &payload,
                0,
                Some(&owner),
            )
            .await;
            assert!(
                matches!(result, Err(RpcFailure::Api(ApiError::NotFound(ref msg)))
                if msg == "participant does not exist"),
                "{result:?}"
            );
        }
        assert_eq!(state.rpc.pending_count(), 0);
        state.manager.delete_room(&key).await.unwrap();
        state.shutdown_workers().await;
        net.shutdown();
    }

    #[test]
    fn perform_rpc_budgets_match_go() {
        assert_eq!(response_budget_ms(0), 15_000);
        assert_eq!(request_budget(0), Duration::from_secs(22));
        assert_eq!(request_budget(500), Duration::from_millis(7500));
        assert_eq!(
            request_budget(u32::MAX).as_millis(),
            u128::from(u32::MAX) + 7000
        );
        assert_eq!(wire_budget_ms(500, 100), 400);
        assert_eq!(wire_budget_ms(500, 500), 500);
        assert_eq!(wire_budget_ms(500, 501), 500);
    }

    #[test]
    fn uuid_format() {
        let u = new_uuid_v4();
        assert_eq!(u.len(), 36);
        assert_eq!(&u[14..15], "4");
        assert!(matches!(&u[19..20], "8" | "9" | "a" | "b"));
        assert_ne!(u, new_uuid_v4());
    }

    #[test]
    fn error_text_and_class() {
        let e = DataChannelRpcError::built_in(codes::CONNECTION_TIMEOUT);
        assert_eq!(e.to_string(), "RpcError 1501: Connection timeout");
        assert_eq!(e.class(), RpcErrorClass::Canceled);
        let e = DataChannelRpcError {
            code: 1500,
            message: "boom".into(),
            data: "d".into(),
        };
        assert_eq!(e.to_string(), "RpcError 1500: boom: d");
        assert_eq!(e.class(), RpcErrorClass::Internal);
        assert_eq!(
            DataChannelRpcError::built_in(1402).class(),
            RpcErrorClass::InvalidArgument
        );
        assert_eq!(
            DataChannelRpcError {
                code: 7,
                message: String::new(),
                data: String::new()
            }
            .class(),
            RpcErrorClass::Internal
        );
    }

    #[test]
    fn registry_matches_sender() {
        let r = RpcRegistry::new();
        let alice = ParticipantSid("alice".into());
        let bob = ParticipantSid("bob".into());
        let (_a, _b) = r.register("id1", alice.clone()).unwrap();
        assert!(!r.handle_ack(&bob, "id1"));
        assert!(r.handle_ack(&alice, "id1"));
        assert!(!r.handle_ack(&alice, "id1"));
        assert!(!r.handle_response(&alice, "other", RpcOutcome::Payload(String::new())));
        assert!(r.handle_response(&alice, "id1", RpcOutcome::Payload("x".into())));
        assert_eq!(r.pending_count(), 0);
        assert!(!r.handle_ack(&alice, "id1"));
    }

    #[test]
    fn request_packet_decodes() {
        let bytes = rpc_request_packet("id", "m", "p", 500);
        let dp = pb::DataPacket::decode(bytes.as_slice()).unwrap();
        assert_eq!(dp.participant_identity, "id");
        match dp.value {
            Some(pb::data_packet::Value::RpcRequest(r)) => {
                assert_eq!(r.method, "m");
                assert_eq!(r.version, 1);
                assert_eq!(r.response_timeout_ms, 500);
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
    }

    #[test]
    fn timers() {
        rt().block_on(async {
            let r = RpcRegistry::new();
            let (ack, resp) = r.register("a", ParticipantSid("x".into())).unwrap();
            let e = wait_for_outcome(ack, resp, Duration::from_millis(10), Duration::from_secs(5))
                .await;
            assert_eq!(e, Err(RpcFailure::Rpc(DataChannelRpcError::built_in(1501))));

            let (ack, resp) = r.register("b", ParticipantSid("x".into())).unwrap();
            assert!(r.handle_ack(&ParticipantSid("x".into()), "b"));
            let e = wait_for_outcome(
                ack,
                resp,
                Duration::from_millis(10),
                Duration::from_millis(30),
            )
            .await;
            assert_eq!(e, Err(RpcFailure::Rpc(DataChannelRpcError::built_in(1502))));

            let (ack, resp) = r.register("c", ParticipantSid("x".into())).unwrap();
            assert!(r.handle_response(
                &ParticipantSid("x".into()),
                "c",
                RpcOutcome::Payload("ok".into())
            ));
            let ok = wait_for_outcome(
                ack,
                resp,
                Duration::from_millis(10),
                Duration::from_millis(30),
            )
            .await;
            assert_eq!(ok, Ok("ok".into()));
        });
    }

    #[tokio::test]
    async fn pending_guard_cleans_up_timeout_and_aborted_waiter() {
        let registry = std::sync::Arc::new(RpcRegistry::new());
        let result = {
            let (ack, response) = registry
                .register("timeout", ParticipantSid("recipient".into()))
                .unwrap();
            let _guard = PendingGuard {
                registry: &registry,
                id: "timeout".into(),
            };
            wait_for_outcome(
                ack,
                response,
                Duration::from_millis(1),
                Duration::from_secs(5),
            )
            .await
        };
        assert_eq!(
            result,
            Err(RpcFailure::Rpc(DataChannelRpcError::built_in(
                codes::CONNECTION_TIMEOUT
            )))
        );
        assert_eq!(registry.pending_count(), 0);

        let waiting_registry = registry.clone();
        let (ready, registered) = oneshot::channel();
        let task = tokio::spawn(async move {
            let (ack, response) = waiting_registry
                .register("aborted", ParticipantSid("recipient".into()))
                .unwrap();
            let _guard = PendingGuard {
                registry: &waiting_registry,
                id: "aborted".into(),
            };
            ready.send(()).unwrap();
            wait_for_outcome(
                ack,
                response,
                Duration::from_secs(60),
                Duration::from_secs(60),
            )
            .await
        });
        registered.await.unwrap();
        assert_eq!(registry.pending_count(), 1);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(registry.pending_count(), 0);
    }
}

#[cfg(test)]
mod send_deadline_tests;
