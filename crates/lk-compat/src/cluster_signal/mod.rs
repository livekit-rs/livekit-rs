//! Production Signal/RelaySignal over the fixed PSRPC stream protocol. Room and
//! node ownership remain in RoomControl and NodeRouter respectively.
pub(crate) mod codec;
use crate::{
    service_bus::{
        redis_transport::RedisTransport,
        rpc::{CallOptions, Cancellation, MethodSpec, RpcError},
        stream::{self, ClientStreams, RpcStream, StreamConfig, StreamSender},
    },
    sip::wire::PreservedMessage,
    state::AppState,
};
use lk_protocol::{livekit as pb, rpc};
use prost::Message;
use rtc_core::session::{JoinError, JoinParams, SessionOutput, SignalEvent};
use std::{
    sync::{Arc, Mutex as StdMutex},
    time::{Duration, Instant},
};
use tokio::{
    sync::{Mutex, RwLock, mpsc, watch},
    task::{JoinHandle, JoinSet},
};

#[derive(Clone, Copy, Debug)]
pub struct RelayConfig {
    pub retry_timeout: Duration,
    pub min_retry_interval: Duration,
    pub max_retry_interval: Duration,
    pub stream_buffer_size: usize,
    pub connect_attempts: usize,
}
impl RelayConfig {
    fn validate(self) -> Result<Self, RpcError> {
        if self.retry_timeout.is_zero()
            || self.min_retry_interval.is_zero()
            || self.max_retry_interval < self.min_retry_interval
            || self.stream_buffer_size == 0
        {
            return Err(RpcError::new(
                "invalid_argument",
                "invalid signal relay configuration",
            ));
        }
        Ok(self)
    }
    fn stream(self, bus: &RedisTransport) -> StreamConfig {
        StreamConfig {
            timeout: Duration::from_secs(3),
            channel_size: self.stream_buffer_size,
            max_streams: bus.limits().commands,
        }
    }
}
fn failure(error: impl std::fmt::Display) -> RpcError {
    RpcError::new("unknown", error.to_string())
}
fn method(node: &str) -> MethodSpec {
    MethodSpec {
        service: "Signal".into(),
        method: "RelaySignal".into(),
        topics: vec![node.into()],
        require_claim: false,
        queue: false,
    }
}

pub enum SignalConnection {
    /// An empty-identity start created or retrieved the local room without a session.
    RoomOnly,
    /// The owner ended the session before a response reached the signal source.
    OwnerClosed,
    Local(rtc_runtime::SessionHandle),
    Remote(RemoteSession),
}

impl SignalConnection {
    /// Go uses RelaySignal even for a local owner. Once routing succeeds,
    /// HandleSession failures close the sink without exposing the owner error.
    /// Reconnect mismatches send a Leave response before closing.
    pub(crate) fn owner_failure(error: JoinError) -> Result<Self, JoinError> {
        if matches!(error, JoinError::ReconnectStateMismatch) {
            return Err(error);
        }
        tracing::warn!(%error, "local RTC owner closed the signal session");
        Ok(Self::OwnerClosed)
    }
}

pub struct ClusterSignal {
    state: AppState,
    bus: Arc<RedisTransport>,
    config: RelayConfig,
    stop: Cancellation,
    task: Mutex<Option<JoinHandle<()>>>,
    clients: StdMutex<Vec<watch::Receiver<bool>>>,
    admission: RwLock<()>,
    client: Arc<ClientStreams>,
}
impl ClusterSignal {
    pub async fn start(
        state: AppState,
        bus: Arc<RedisTransport>,
        config: RelayConfig,
    ) -> Result<Arc<Self>, RpcError> {
        let config = config.validate()?;
        if state.room_control.is_none() {
            return Err(RpcError::new(
                "failed_precondition",
                "room authority must be installed before relay",
            ));
        }
        let node = state
            .node
            .as_ref()
            .map(|node| node.id())
            .unwrap_or_else(|| state.config.node_id.clone());
        let mut listener = stream::register_stream::<
            rpc::RelaySignalResponse,
            rpc::RelaySignalRequest,
        >(bus.clone(), method(&node), config.stream(&bus), None)
        .await?;
        let client = Arc::new(ClientStreams::new(bus.clone(), "Signal", &node).await?);
        let stop = Cancellation::default();
        let stopping = stop.clone();
        let owner_state = state.clone();
        let task = tokio::spawn(async move {
            let mut sessions = JoinSet::new();
            loop {
                tokio::select! {biased;_=stopping.cancelled()=>break,_=sessions.join_next(),if !sessions.is_empty()=>{},session=listener.accept()=>{
                    let Some(session)=session else{break};let state=owner_state.clone();let stopping=stopping.clone();sessions.spawn(async move{if let Err(error)=run_owner(state,session,config,stopping).await{tracing::warn!(code=%error.code,error=%error.message,"relay signal session ended");}});
                }}
            }
            listener.close().await;
            while sessions.join_next().await.is_some() {}
        });
        Ok(Arc::new(Self {
            state,
            bus,
            config,
            stop,
            task: Mutex::new(Some(task)),
            clients: StdMutex::new(Vec::new()),
            admission: RwLock::new(()),
            client,
        }))
    }
    pub async fn shutdown(&self) {
        self.stop.cancel();
        let _admission = self.admission.write().await;
        if let Some(task) = self.task.lock().await.take() {
            let _ = task.await;
        }
        let clients = std::mem::take(&mut *self.clients.lock().unwrap_or_else(|e| e.into_inner()));
        for mut client in clients {
            while !*client.borrow() {
                if client.changed().await.is_err() {
                    break;
                }
            }
        }
        self.client.close().await;
    }
    pub async fn connect(
        &self,
        params: JoinParams,
        tracks: Vec<pb::AddTrackRequest>,
    ) -> Result<SignalConnection, JoinError> {
        self.connect_attempts(params, self.config.connect_attempts, false, |join| {
            codec::start_session(join, tracks)
        })
        .await
    }
    /// HTTP RTCService owns complete start+first-message attempts; do not nest
    /// the relay's historical stream-setup retry loop under that policy.
    pub(crate) async fn connect_once(
        &self,
        params: JoinParams,
        wire: &crate::signal::params::JoinWire,
    ) -> Result<SignalConnection, JoinError> {
        self.connect_attempts(params, 1, true, |join| codec::rtc_start_session(join, wire))
            .await
    }
    async fn connect_attempts(
        &self,
        params: JoinParams,
        attempts: usize,
        admission_validated: bool,
        encode: impl FnOnce(&JoinParams) -> Result<pb::StartSession, RpcError>,
    ) -> Result<SignalConnection, JoinError> {
        let _admission = self.admission.read().await;
        if self.stop.is_cancelled() {
            return Err(JoinError::Internal("signal server stopped".into()));
        }
        let control = self
            .state
            .room_control
            .as_ref()
            .expect("assembled room authority");
        let owner = if admission_validated {
            // HTTP already checked room existence once. Fixed Go retries
            // SelectRoomNode and relay setup, not ValidateCreateRoom.
            control.select_signal_owner(&params.room.name.0).await
        } else {
            control.signal_owner(&params).await
        };
        let owner = owner.map_err(|error| {
            if error.code == "not_found" {
                JoinError::RoomNotFound
            } else {
                JoinError::Internal(error.message)
            }
        })?;
        let node = self
            .state
            .node
            .as_ref()
            .map(|node| node.id())
            .unwrap_or_else(|| self.state.config.node_id.clone());
        if owner == node {
            let result = match control
                .prepare_rtc_session(crate::room_control::signal_create_request(&params), &params)
                .await
            {
                Ok(None) => Ok(SignalConnection::RoomOnly),
                Ok(Some(started)) => self
                    .state
                    .manager
                    .join_started(params, started)
                    .await
                    .map(SignalConnection::Local),
                Err(error) => Err(error),
            };
            return if admission_validated {
                result.or_else(SignalConnection::owner_failure)
            } else {
                result
            };
        }
        let start = encode(&params).map_err(|e| JoinError::Internal(e.message))?;
        let mut error = None;
        for _ in 0..attempts {
            if self.stop.is_cancelled() {
                break;
            }
            let mut options = CallOptions::new(Duration::from_secs(3));
            options.cancel = self.stop.clone();
            options.client = Some(self.client.clone());
            match stream::open_stream::<rpc::RelaySignalRequest, rpc::RelaySignalResponse>(
                self.bus.clone(),
                &method(&owner),
                self.config.stream(&self.bus),
                options,
            )
            .await
            {
                Ok(relay) => {
                    let first = rpc::RelaySignalRequest {
                        start_session: Some(start.clone()),
                        ..Default::default()
                    };
                    let remote =
                        match start_remote(relay, first, self.config, self.stop.clone()).await {
                            Ok(remote) => remote,
                            Err(failure) => {
                                error = Some(failure);
                                continue;
                            }
                        };
                    let mut clients = self.clients.lock().unwrap_or_else(|e| e.into_inner());
                    clients.retain(|client| !*client.borrow());
                    clients.push(remote.complete.clone());
                    return Ok(SignalConnection::Remote(remote));
                }
                Err(failure) => error = Some(failure),
            }
        }
        Err(JoinError::Internal(
            error
                .map(|e| e.message)
                .unwrap_or_else(|| "could not connect to signal server".into()),
        ))
    }
}
impl Drop for ClusterSignal {
    fn drop(&mut self) {
        self.stop.cancel();
        self.client.cancel();
    }
}

pub struct RemoteSession {
    outgoing: Option<mpsc::Sender<Vec<u8>>>,
    pub incoming: mpsc::Receiver<Vec<u8>>,
    stop: Cancellation,
    task: Option<JoinHandle<()>>,
    complete: watch::Receiver<bool>,
}
impl RemoteSession {
    pub async fn send(&self, raw: Vec<u8>) -> bool {
        match &self.outgoing {
            Some(sender) => sender.send(raw).await.is_ok(),
            None => false,
        }
    }
    /// Start draining the actual relay request queue. Dropping only the sender
    /// lets its writer forward queued requests, then its terminal Close batch.
    pub(crate) fn begin_request_close(&mut self) {
        self.outgoing.take();
    }

    pub async fn close(&mut self) {
        self.incoming.close();
        self.begin_request_close();
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}
impl Drop for RemoteSession {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// Go's signalMessageSink takes a queue snapshot under its lock. Each
/// receive here frees a channel slot immediately, so stop at the original
/// tail even if another task keeps filling those slots.
fn queued_signals(input: &mut mpsc::Receiver<Vec<u8>>) -> impl Iterator<Item = Vec<u8>> + '_ {
    let count = input.len();
    std::iter::from_fn(|| input.try_recv().ok()).take(count)
}

async fn write_batches<S: Message + Default + prost::Name>(
    sender: StreamSender<S>,
    mut input: mpsc::Receiver<Vec<u8>>,
    config: RelayConfig,
    stop: Cancellation,
    response: bool,
) -> Result<(), RpcError> {
    let mut seq = 0u64;
    'batches: loop {
        if let Some(error) = sender.error() {
            return Err(error);
        }
        let first =
            tokio::select! {biased;_=stop.cancelled()=>return Ok(()),first=input.recv()=>first};
        let mut batch = first.into_iter().collect::<Vec<_>>();
        batch.extend(queued_signals(&mut input));
        let encode = if response {
            codec::response_batch
        } else {
            codec::request_batch
        };
        let mut closing = input.is_closed() && input.is_empty();
        let mut raw = encode(seq, closing, &batch)?;
        let deadline = Instant::now() + config.retry_timeout;
        let mut interval = config.min_retry_interval;
        loop {
            // Fixed signal.go317 checks Stream.Err on every retry. Without
            // this gate an already-closed stream returns immediately forever
            // until RetryTimeout, monopolizing a Tokio worker and starving IO.
            if let Some(error) = sender.error() {
                return Err(error);
            }
            let result = tokio::select! {biased;_=stop.cancelled()=>return Ok(()),result=sender.send_raw(&raw,interval)=>result};
            match result {
                Ok(()) => break,
                Err(error) => {
                    if Instant::now() > deadline {
                        if !response {
                            // The controller closes a draining sink normally before
                            // CloseOnFailure can set ErrSignalWriteFailed.
                            if input.is_closed() {
                                return Ok(());
                            }
                            tracing::warn!(error=%error,"could not send signal message");
                            return Err(RpcError::new("unknown", "signal write failed"));
                        }
                        seq = seq.saturating_add(batch.len() as u64);
                        let dropped = queued_signals(&mut input).count();
                        seq = seq.saturating_add(dropped as u64);
                        // A final message can arrive during that drain. It
                        // still belongs to the next send, including its close bit.
                        if input.is_closed() && input.is_empty() {
                            return Ok(());
                        }
                        tracing::warn!(error=%error,"could not send signal message");
                        continue 'batches;
                    }
                    interval = interval.saturating_mul(2).min(config.max_retry_interval);
                    // Go goroutines are preemptible even when a live transport
                    // fails synchronously. Preserve its timeout/deadline policy
                    // without inventing retry sleeps or blocking other tasks.
                    tokio::task::yield_now().await;

                    // Go signalMessageSink snapshots the queue on every attempt.
                    // Keep the unacknowledged prefix at the same sequence so a
                    // peer that already saw it can skip it and still receive
                    // newly queued signals (especially Leave) and the close bit.
                    let previous_len = batch.len();
                    batch.extend(queued_signals(&mut input));
                    let draining = input.is_closed() && input.is_empty();
                    if batch.len() != previous_len || draining != closing {
                        closing = draining;
                        raw = encode(seq, closing, &batch)?;
                    }
                }
            }
        }
        seq = seq.saturating_add(batch.len() as u64);
        if closing {
            return Ok(());
        }
    }
}
async fn start_remote(
    mut relay: RpcStream<rpc::RelaySignalRequest, rpc::RelaySignalResponse>,
    first: rpc::RelaySignalRequest,
    config: RelayConfig,
    parent: Cancellation,
) -> Result<RemoteSession, RpcError> {
    let failure = match relay.send(&first).await {
        Ok(()) if !parent.is_cancelled() => return Ok(remote_session(relay, config, parent)),
        Ok(()) => RpcError::canceled(),
        Err(error) => error,
    };
    // A room owner can send a final response and close before the StartSession
    // ACK. Go readStartFailureResponses accepts only this exact terminal cause.
    if failure.code == "canceled"
        && failure.message == "stream closed"
        && !parent.is_cancelled()
        && relay.closed_signal().is_cancelled()
        && let Some(session) = buffered_start_responses(&mut relay).await
        && !parent.is_cancelled()
    {
        return Ok(session);
    }
    let _ = relay.close(Some(failure.clone())).await;
    Err(failure)
}

// routing.NewDefaultMessageChannel is independent of the PSRPC stream buffer.
const SIGNAL_MESSAGE_CAPACITY: usize = 200;

async fn buffered_start_responses(
    relay: &mut RpcStream<rpc::RelaySignalRequest, rpc::RelaySignalResponse>,
) -> Option<RemoteSession> {
    // Session::finish drops the inbox sender before signaling closure. Only
    // buffered frames remain. Match routing.DefaultMessageChannelSize and
    // discard the whole result if any response is invalid or exceeds it.
    let (tx, incoming) = mpsc::channel(SIGNAL_MESSAGE_CAPACITY);
    let mut expected = 0;
    while let Some(frame) = relay.recv().await {
        let responses = codec::read_batch(
            "rpc.RelaySignalResponse",
            "responses",
            &frame.raw,
            frame.message.seq,
            &mut expected,
        )
        .ok()?;
        for raw in responses {
            pb::SignalResponse::decode(raw.as_slice()).ok()?.message?;
            tx.try_send(raw).ok()?;
        }
        if frame.message.close {
            break;
        }
    }
    if incoming.is_empty() {
        return None;
    }
    Some(RemoteSession {
        outgoing: None,
        incoming,
        stop: Cancellation::default(),
        task: None,
        complete: watch::channel(true).1,
    })
}

fn remote_session(
    mut relay: RpcStream<rpc::RelaySignalRequest, rpc::RelaySignalResponse>,
    config: RelayConfig,
    parent: Cancellation,
) -> RemoteSession {
    let (outgoing, requests) = mpsc::channel(config.stream_buffer_size);
    let (responses, incoming) = mpsc::channel(SIGNAL_MESSAGE_CAPACITY);
    let stop = Cancellation::default();
    let stopping = stop.clone();
    let (complete, completion) = watch::channel(false);
    let task = tokio::spawn(async move {
        let _completion = Completion(complete);
        let sending = relay.sender();
        let cancel = stopping.clone();
        let mut writer = tokio::spawn(write_batches(sending, requests, config, cancel, false));
        let mut expected = 0u64;
        let mut writer_joined = false;
        let mut responses = Some(responses);
        let closed = relay.closed_signal();
        let mut result = loop {
            tokio::select! {
                biased;
                _ = parent.cancelled() => break Ok(()),
                _ = stopping.cancelled() => break Ok(()),
                // Drain frames admitted before peer closure even if the writer
                // has already observed the terminal stream error.
                value = relay.recv(), if responses.is_some() => {
                    let Some(value) = value else { break Ok(()) };
                    let batch = codec::read_batch(
                        "rpc.RelaySignalResponse",
                        "responses",
                        &value.raw,
                        value.message.seq,
                        &mut expected,
                    );
                    let delivered = batch.and_then(|raw| {
                        let tx = responses.as_ref().expect("response reader active");
                        for response in raw {
                            tx.try_send(response).map_err(|error| match error {
                                mpsc::error::TrySendError::Full(_) => failure("channel is full"),
                                mpsc::error::TrySendError::Closed(_) => failure("channel closed"),
                            })?;
                        }
                        Ok(())
                    });
                    if let Err(error) = delivered {
                        // Go closes the response channel on a copy error. The
                        // request sink can still drain Leave before shutting down.
                        tracing::warn!(error=%error, "remote signal reader ended");
                        responses.take();
                    } else if value.message.close {
                        break Ok(());
                    }
                }
                _ = closed.cancelled(), if responses.is_none() => break Ok(()),
                result = &mut writer => {
                    writer_joined = true;
                    break result.map_err(failure).and_then(|r| r);
                }
            }
        };
        drop(responses);
        stopping.cancel();
        if !writer_joined {
            let completed = (&mut writer)
                .await
                .map_err(failure)
                .and_then(|result| result);
            if result.is_ok() {
                result = completed;
            }
        }
        if let Err(error) = &result {
            tracing::warn!(error=%error,"remote signal pump ended");
        }
        let _ = relay.close(result.err()).await;
    });
    RemoteSession {
        outgoing: Some(outgoing),
        incoming,
        stop,
        task: Some(task),
        complete: completion,
    }
}
struct Completion(watch::Sender<bool>);
impl Drop for Completion {
    fn drop(&mut self) {
        self.0.send_replace(true);
    }
}

// After RelaySignal hijacks the stream, a session without a participant closes the
// application sink first. Use its normal retry and ACK path even for an
// empty final batch so the controller observes EOF before transport close.
async fn finish_without_participant(
    sender: StreamSender<rpc::RelaySignalResponse>,
    config: RelayConfig,
    stop: Cancellation,
    response: Option<Vec<u8>>,
) {
    let (tx, pending) = mpsc::channel(1);
    if let Some(raw) = response {
        let _ = tx.try_send(raw);
    }
    drop(tx);
    let _ = write_batches(sender, pending, config, stop, true).await;
}

async fn run_owner(
    state: AppState,
    mut relay: RpcStream<rpc::RelaySignalResponse, rpc::RelaySignalRequest>,
    config: RelayConfig,
    stop: Cancellation,
) -> Result<(), RpcError> {
    let first = tokio::select! {
        biased;
        _ = stop.cancelled() => return Ok(()),
        value = tokio::time::timeout(config.retry_timeout, relay.recv()) => value,
    };
    // Before Hijack the PSRPC handler returns the setup error directly,
    // without emitting a RelaySignalResponse.
    let setup = match first {
        Ok(None) => return Ok(()),
        Err(_) => Err(failure("timeout waiting for start session")),
        Ok(Some(first)) => first
            .message
            .start_session
            .ok_or_else(|| failure("expected start session message"))
            .and_then(|start| {
                let params = codec::join_params(&start).map_err(|error| {
                    failure(format!(
                        "failed to read participant from session: {}",
                        error.message
                    ))
                })?;
                Ok((start, params))
            }),
    };
    let (start, params) = match setup {
        Ok(session) => session,
        Err(error) => {
            let _ = relay.close(Some(error.clone())).await;
            return Err(error);
        }
    };
    // Go begins copying requests before HandleSession can block on room
    // creation. Keep the reader scoped to this session, including shutdown.
    let (tx, requests) = mpsc::channel(SIGNAL_MESSAGE_CAPACITY);
    let session = owner_session(
        state,
        start,
        params,
        OwnerRelay {
            sender: relay.sender(),
            relay_closed: relay.closed_signal(),
            requests,
            config,
            stop,
        },
    );
    tokio::pin!(session);
    let result = tokio::select! {
        biased;
        copied = copy_owner_requests(&mut relay, tx) => {
            if let Err(error) = copied {
                tracing::warn!(error=%error, "remote signal request reader ended");
            }
            session.await
        }
        result = &mut session => result,
    };
    let _ = relay.close(None).await;
    result
}

async fn copy_owner_requests(
    relay: &mut RpcStream<rpc::RelaySignalResponse, rpc::RelaySignalRequest>,
    requests: mpsc::Sender<Vec<u8>>,
) -> Result<(), RpcError> {
    let mut expected = 0;
    while let Some(frame) = relay.recv().await {
        let batch = codec::read_batch(
            "rpc.RelaySignalRequest",
            "requests",
            &frame.raw,
            frame.message.seq,
            &mut expected,
        )?;
        for raw in batch {
            match requests.try_send(raw) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Closed(_)) => return Ok(()),
                Err(mpsc::error::TrySendError::Full(_)) => return Err(failure("channel is full")),
            }
        }
        if frame.message.close {
            return relay.close(None).await;
        }
    }
    Ok(())
}

struct OwnerRelay {
    sender: StreamSender<rpc::RelaySignalResponse>,
    relay_closed: Cancellation,
    requests: mpsc::Receiver<Vec<u8>>,
    config: RelayConfig,
    stop: Cancellation,
}

async fn owner_session(
    state: AppState,
    start: pb::StartSession,
    params: JoinParams,
    relay: OwnerRelay,
) -> Result<(), RpcError> {
    let OwnerRelay {
        sender,
        relay_closed,
        mut requests,
        config,
        stop,
    } = relay;
    let Some(control) = state.room_control.as_ref() else {
        finish_without_participant(sender, config, stop, None).await;
        return Err(RpcError::new(
            "failed_precondition",
            "room authority missing",
        ));
    };
    // Use the same room for owner selection, join and the admission ledger.
    // The legacy StartSession.room_name may be absent or stale.
    let room = params.room.name.0.clone();
    let create = start.create_room.unwrap_or_else(|| pb::CreateRoomRequest {
        name: room.clone(),
        ..Default::default()
    });
    let session_started_at = match control.prepare_rtc_session(create, &params).await {
        Ok(None) => {
            finish_without_participant(sender, config, stop, None).await;
            return Ok(());
        }
        Ok(Some(started)) => started,
        Err(error) => {
            finish_without_participant(sender, config, stop, None).await;
            return Err(match error {
                JoinError::ProfileLimit(message) => RpcError::new("invalid_argument", message),
                other => failure(other),
            });
        }
    };
    let mut cache = crate::signal::encode::RequestCache::default();
    for (index, request) in start.add_track_requests.iter().enumerate() {
        cache.store_with(
            index as u32 + 1,
            pb::request_response::Request::AddTrack(request.clone()),
        );
    }
    let mut context = crate::signal::session::SessionCtx {
        state: state.clone(),
        grants: params.grants.clone(),
        client: params.client.clone(),
        cache,
    };
    let mut handle = match state.manager.join_started(params, session_started_at).await {
        Ok(handle) => handle,
        Err(JoinError::ReconnectStateMismatch) => {
            let event = SignalEvent::Leave {
                reason: rtc_core::model::DisconnectReason::StateMismatch,
                action: rtc_core::session::LeaveAction::Reconnect,
            };
            let response = context.compose_wire(event, &rtc_core::ids::ParticipantSid::default());
            finish_without_participant(sender, config, stop, response).await;
            return Ok(());
        }
        Err(error) => {
            finish_without_participant(sender, config, stop, None).await;
            return Err(failure(error));
        }
    };
    context.client = handle.client.clone();
    // RoomManager.StartSession applies the relay's inventory only after
    // ResumeParticipant succeeds. Use the same decoder and generation-bound
    // room input as a later SyncState signal, before draining queued requests.
    if start.reconnect
        && let Some(sync) = start.sync_state
    {
        let request = pb::SignalRequest {
            message: Some(pb::signal_request::Message::SyncState(sync)),
        };
        if let crate::signal::encode::Inbound::Forward(request) =
            crate::signal::encode::decode_request(request, &context.client, &mut context.cache)
        {
            tokio::select! {
                biased;
                _ = stop.cancelled() => return Ok(()),
                _ = handle.send(request) => {}
            }
        }
    }
    let sid = handle.participant_sid.clone();
    let identity = handle.identity.clone();
    let admission =
        state
            .routing_events
            .wait_participant_admitted(&room, &identity.0, &sid.0);
    tokio::pin!(admission);
    let mut input_admitted = false;
    // Hold only the initial Join until its own real topic/store attempt.
    // A closed peer can leave a final batch queued for the admitted participant.
    let mut pending_initial_join = None::<SignalEvent>;
    let (responses, input) = mpsc::channel(config.stream_buffer_size);
    let writer_stop = Cancellation::default();
    let mut writer = tokio::spawn(write_batches(
        sender,
        input,
        config,
        writer_stop.clone(),
        true,
    ));
    let mut refresh = crate::signal::session::PeriodicRefresh::default();
    let mut writer_joined = false;
    let mut sent_output = false;
    let mut result:Result<(),RpcError> = async { 'reactor: loop {
        // Keep shutdown and writer failures first. After an owner event,
        // poll admission, token refresh and queued client requests once
        // before more output, even when the room continually emits updates.
        let control_turn = std::mem::take(&mut sent_output);
        tokio::select! {biased;_=stop.cancelled()=>break Ok(()),result=&mut writer,if !writer_joined=>{
            writer_joined=true;
            let result = result.map_err(failure).and_then(|r|r);
            if !relay_closed.is_cancelled() || requests.is_empty() { break result; }
        },_=relay_closed.cancelled(),if pending_initial_join.is_some() && requests.is_empty()=>break Ok(()),
        output = handle.output.recv(), if !control_turn && pending_initial_join.is_none() && !writer_joined => {
            match output{Some(SessionOutput::Signal(event))=>{
                if !input_admitted && matches!(&event, SignalEvent::Join(_)) {
                    pending_initial_join = Some(event);
                    continue;
                }
                sent_output = true;
                refresh.observe(&event);
                if let Some(raw)=context.compose_wire(event,&sid){tokio::select!{biased;_=stop.cancelled()=>break Ok(()),result=responses.send(raw)=>if result.is_err(){break Ok(())}}}
            },Some(SessionOutput::Close)|None=>break Ok(())}
        },admitted=&mut admission,if !input_admitted=>{
            admitted?;
            input_admitted=true;
            if let Some(event) = pending_initial_join.take()
                && !writer_joined
                && let Some(raw) = context.compose_wire(event, &sid)
            {
                tokio::select! {biased;
                    _=stop.cancelled()=>break Ok(()),
                    result=responses.send(raw)=>if result.is_err(){break Ok(())}
                }
            }
        },_=refresh.tick(),if !writer_joined=>{
            // The biased select must service a due refresh even under sustained input.
            if let Some(token) = context.mint_current_token() {
                let response = pb::SignalResponse {
                    message: Some(pb::signal_response::Message::RefreshToken(token)),
                };
                tokio::select! {biased;
                    _=stop.cancelled()=>break Ok(()),
                    result=responses.send(response.encode_to_vec())=>if result.is_err(){break Ok(())}
                }
            }
        },
        // On EOF, drain already queued owner responses before closing.
        value = requests.recv(), if input_admitted && (!control_turn || !requests.is_empty()) => {
            let Some(raw)=value else{break Ok(())};
                let request:pb::SignalRequest=lk_protocol::wire::decode(&raw).map_err(failure)?;
                let inbound=if matches!(&request.message,Some(pb::signal_request::Message::StoreDataBlobRequest(_)|pb::signal_request::Message::GetDataBlobRequest(_))){crate::signal::blob::decode_request(&raw).map_err(failure)?}else{match request.message.as_ref(){
                    Some(pb::signal_request::Message::Ping(_))=>crate::signal::encode::Inbound::Forward(rtc_core::session::SessionRequest::SignalActivity),
                    Some(pb::signal_request::Message::PingReq(ping))=>if ping.rtt>0{crate::signal::encode::Inbound::Forward(rtc_core::session::SessionRequest::SignalRtt(ping.rtt as u32))}else{crate::signal::encode::Inbound::Forward(rtc_core::session::SessionRequest::SignalActivity)},
                    _=>crate::signal::encode::decode_request(request,&context.client,&mut context.cache),
                }};
                use crate::signal::encode::Inbound;
                let mut inbound = inbound;
                crate::signal::publish_size::account(&mut inbound, &raw).map_err(failure)?;
                match inbound{
                    Inbound::Forward(request)=>{if !tokio::select!{biased;_=stop.cancelled()=>false,result=handle.send(request)=>result}{break 'reactor Ok(());}},
                    Inbound::Reply(response)=>{tokio::select!{biased;_=stop.cancelled()=>break 'reactor Ok(()),_=responses.send(response.encode_to_vec())=>{}}},
                    Inbound::ForwardAndReply(request,response)=>{tokio::select!{biased;_=stop.cancelled()=>break 'reactor Ok(()),_=responses.send(response.encode_to_vec())=>{}};if !tokio::select!{biased;_=stop.cancelled()=>false,result=handle.send(*request)=>result}{break 'reactor Ok(());}},Inbound::Ignore=>{}
                }
        },
        _ = std::future::ready(()), if control_turn => continue,
        }
    }}.await;
    drop(handle);
    drop(responses);
    if stop.is_cancelled() || result.is_err() {
        writer_stop.cancel();
    }
    if !writer_joined {
        let completed = (&mut writer)
            .await
            .map_err(failure)
            .and_then(|result| result);
        if result.is_ok() {
            result = completed;
        }
    }
    result
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "writer_lifecycle_tests.rs"]
mod writer_lifecycle_tests;

#[cfg(test)]
mod signal_activity_tests;
