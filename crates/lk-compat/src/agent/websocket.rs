//! Official /agent WebSocket control adapter backed by real worker lifecycle.
use super::{
    codec::WireCodec,
    registry::{Outbound, REGISTER_TIMEOUT, Registration, Registry, WorkerError, send_message},
};
use crate::auth::{KeyStore, TokenMinter};
use axum::{
    Router,
    extract::ws::{Message, WebSocket, WebSocketUpgrade, rejection::WebSocketUpgradeRejection},
    extract::{RawQuery, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::any,
};
use futures_util::{SinkExt, StreamExt};
use lk_protocol::livekit as pb;
use prost_reflect::MessageDescriptor;
use std::{
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinSet,
};

use crate::twirp::decode_budget;

#[derive(Debug)]
pub enum WorkerEvent {
    Registered {
        worker_id: String,
    },
    JobState {
        worker_id: String,
        job_id: String,
        state: pb::JobState,
    },
    /// The worker's application-level `WorkerPing`, observed on the way to its
    /// pong so a real consumer can measure the round trip. Go stamps the pong in
    /// `WorkerPingHandler.HandlePing` (pkg/agent/worker.go:135) and keeps no such
    /// event; this is the Rust-side observation seam, not a protocol change.
    Ping {
        worker_id: String,
        last_timestamp: i64,
        timestamp: i64,
    },
    Disconnected {
        worker_id: String,
        jobs: Vec<String>,
    },
}
#[derive(Clone)]
pub struct WorkerHttpState {
    pub registry: Registry,
    pub keys: Arc<KeyStore>,
    pub tokens: Arc<TokenMinter>,
    pub server_info: pb::ServerInfo,
    /// Positive bounds a complete decompressed message. <=0 disables the source limit.
    pub signal_message_size_limit: i64,
    /// Real room bridge must consume this bounded queue, not a no-op success sink.
    pub events: mpsc::Sender<WorkerEvent>,
    pub shutdown: tokio::sync::watch::Receiver<bool>,
    /// Keeps the [`super::service::AgentService`] (and its job-effect consumer
    /// task) alive for as long as a session references this state. Public so a
    /// non-WebSocket transport (the SPEC-0074 C15 WebTransport listener) can
    /// build the same bag; callers that already hold the service elsewhere may
    /// leave it `None`.
    pub _keepalive: Option<Arc<super::service::AgentService>>,
}
pub fn routes(state: WorkerHttpState) -> Router {
    Router::new()
        .route("/agent", any(upgrade))
        .with_state(state)
}

/// Go `websocket.IsWebSocketUpgrade` (gorilla/websocket v1.5.3 server.go:325-328), the
/// gate `AgentSocketUpgrader.Upgrade` runs first (`pkg/service/agentws.go:49-52`). It is
/// a `1#token` match on both headers, so it accepts a plain GET whose `Connection`
/// already carries `upgrade` — unlike axum's extractor, which also requires
/// `Sec-WebSocket-Key`/Version and would reject the request before the grant check
/// upstream performs at `agentws.go:54-58`.
fn is_websocket_upgrade(headers: &HeaderMap) -> bool {
    token_list_contains_value(headers, header::CONNECTION, "upgrade")
        && token_list_contains_value(headers, header::UPGRADE, "websocket")
}

/// gorilla `tokenListContainsValue` (util.go:202-225): for every header value, skip
/// optional whitespace, read one RFC 7230 token, require the next octet to be `,` or the
/// end of the value, then compare ASCII-case-insensitively. A value that ends without a
/// separator still yields its token (a lone `Connection: Upgrade` matches), and a quoted
/// string produces an empty token, so `Connection: "upgrade"` does not match.
fn token_list_contains_value(headers: &HeaderMap, name: header::HeaderName, token: &str) -> bool {
    for value in headers.get_all(name) {
        let Ok(mut remaining) = value.to_str() else {
            continue;
        };
        loop {
            remaining = skip_space(remaining);
            let (candidate, rest) = next_token(remaining);
            if candidate.is_empty() {
                break;
            }
            remaining = skip_space(rest);
            if !remaining.is_empty() && !remaining.starts_with(',') {
                break;
            }
            if candidate.eq_ignore_ascii_case(token) {
                return true;
            }
            if remaining.is_empty() {
                break;
            }
            remaining = &remaining[1..];
        }
    }
    false
}

/// gorilla `skipSpace` (util.go:120-127): leading spaces and horizontal tabs.
fn skip_space(value: &str) -> &str {
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() && (bytes[index] == b' ' || bytes[index] == b'\t') {
        index += 1;
    }
    &value[index..]
}

/// gorilla `nextToken` (util.go:130-135): the leading token octets and the remainder.
fn next_token(value: &str) -> (&str, &str) {
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() && is_token_octet(bytes[index]) {
        index += 1;
    }
    (&value[..index], &value[index..])
}

/// gorilla `isTokenOctet` (util.go:35-...): the RFC 7230 `tchar` set.
fn is_token_octet(byte: u8) -> bool {
    matches!(
        byte,
        b'!' | b'#'
            | b'$'
            | b'%'
            | b'&'
            | b'\''
            | b'*'
            | b'+'
            | b'-'
            | b'.'
            | b'0'..=b'9'
            | b'A'..=b'Z'
            | b'^'
            | b'_'
            | b'`'
            | b'a'..=b'z'
            | b'|'
            | b'~'
    )
}
fn plain(code: StatusCode, body: &str) -> Response {
    (
        code,
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        body.to_owned(),
    )
        .into_response()
}
async fn upgrade(
    State(state): State<WorkerHttpState>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
    ws: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Response {
    // Upstream order: the upgrade gate first (404 for a non-upgrade request), then the
    // grant check (401 `no permissions to access the room`), and only then the actual
    // upgrade (`pkg/service/agentws.go:49-67`). The extractor is therefore consulted
    // after both, so a GET with an agent grant that cannot complete the handshake still
    // answers 401 like Go, not 404.
    if !is_websocket_upgrade(&headers) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let raw = query.as_deref().unwrap_or("");
    let token = match crate::auth::extract_token(&headers, raw) {
        Ok(token) => token,
        Err(e) => return e.into_response(),
    };
    let grants = match crate::auth::authenticate(&state.keys, token.as_deref()) {
        Ok(Some(grants)) if grants.video.agent => grants,
        Ok(_) => {
            return plain(
                StatusCode::UNAUTHORIZED,
                "no permissions to access the room",
            );
        }
        Err(e) => return e.into_response(),
    };
    let Ok(mut ws) = ws else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let protocol = crate::auth::query_param(raw, "protocol")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(1);
    if state.signal_message_size_limit > 0 {
        let limit = usize::try_from(state.signal_message_size_limit).unwrap_or(usize::MAX);
        ws = ws.max_message_size(limit).max_frame_size(limit);
    } else {
        ws = ws.max_message_size(usize::MAX).max_frame_size(usize::MAX);
    }
    ws.on_upgrade(move |socket| session(state, socket, protocol, grants.api_key))
}
impl WorkerHttpState {
    pub(super) fn simulate_job(
        registry: &Registry,
        tokens: &Arc<TokenMinter>,
        id: &str,
        request: pb::SimulateJobRequest,
        simulated: &mut JoinSet<()>,
    ) -> Result<(), WorkerError> {
        if request.room.is_none() {
            return Err(WorkerError::InvalidJob);
        }
        // Go HandleSimulateJob drops overlapping requests without closing
        // the connection. The slot lasts until assignment returns.
        while simulated.try_join_next().is_some() {}
        if !simulated.is_empty() {
            return Ok(());
        }
        let registry = registry.clone();
        let tokens = tokens.clone();
        let worker = id.to_owned();
        let registration = registry.registration(id).ok_or(WorkerError::Closed)?;
        let job = pb::Job {
            id: rtc_core::ids::new_sid("AJ_"),
            r#type: if request.participant.is_some() { 1 } else { 0 },
            room: request.room,
            participant: request.participant,
            namespace: registration.key.namespace,
            agent_name: registration.key.agent_name,
            ..Default::default()
        };
        simulated.spawn(async move {
            let _ = registry
                .assign(&worker, job, now_ns(), |r, j, a| {
                    super::token::mint_assignment(&tokens, &r.api_key, r, j, a, now_ms() / 1000)
                })
                .await;
        });
        Ok(())
    }
}

fn now_ms() -> i64 {
    rtc_core::util::unix_ms()
}
fn now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(i64::MAX as u128) as i64
}
// Go WorkerPingHandler.HandlePing (pkg/agent/worker.go:135): echo the request
// timestamp, stamp the server clock. Shared with the WebTransport control plane.
pub(super) fn pong_frame(last_timestamp: i64) -> pb::ServerMessage {
    pb::ServerMessage {
        message: Some(pb::server_message::Message::Pong(pb::WorkerPong {
            last_timestamp,
            timestamp: now_ms(),
        })),
    }
}
// The pong is only observable once its actual writer has acknowledged the frame,
// matching Go's WriteServerMessage ordering; the event consumer never resurrects
// a write failure into Ok (Go DispatchAgentWorkerSignal returns false on it).
async fn send_pong(
    outgoing: &mpsc::Sender<Outbound>,
    events: &mpsc::Sender<WorkerEvent>,
    worker_id: &str,
    ping: &pb::WorkerPing,
) -> Result<(), WorkerError> {
    let timestamp = now_ms();
    send_message(outgoing, pong_frame(ping.timestamp)).await?;
    events
        .send(WorkerEvent::Ping {
            worker_id: worker_id.to_owned(),
            last_timestamp: ping.timestamp,
            timestamp,
        })
        .await
        .map_err(|_| WorkerError::Closed)?;
    Ok(())
}
// Fixed wsprotocol.go closeWriteTimeout. Never synthesize a Close on decode errors.
const PEER_CONTROL_TIMEOUT: Duration = Duration::from_secs(5);
struct WriterTask(tokio::task::JoinHandle<()>);
impl Drop for WriterTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}
struct SessionGuard {
    registry: Registry,
    id: String,
    registered: bool,
}
impl SessionGuard {
    fn disconnect(&mut self) -> Vec<String> {
        if !self.registered {
            return Vec::new();
        }
        self.registered = false;
        self.registry.disconnect(&self.id)
    }
}
impl Drop for SessionGuard {
    fn drop(&mut self) {
        self.disconnect();
    }
}
/// `livekit.WorkerMessage` from the pinned pool: the descriptor Go hands the walk
/// (`wsprotocol.go:165/172` passes `msg.ProtoReflect().Descriptor()`).
pub(crate) fn worker_message_descriptor() -> Option<&'static MessageDescriptor> {
    static DESC: OnceLock<Option<MessageDescriptor>> = OnceLock::new();
    DESC.get_or_init(|| {
        lk_protocol::json::descriptor_pool().get_message_by_name("livekit.WorkerMessage")
    })
    .as_ref()
}

/// Go serves `/agent` through the same `WSSignalConnection` as `/rtc`, so `ReadWorkerMessage` prices every
/// worker frame against `AgentSignalMessageSizeLimit / 8` field occurrences (`agentws.go:87` →
/// `wsprotocol.go:165/172`) before decoding it. A violation is an ordinary read error there:
/// `DispatchAgentWorkerSignal` returns false, the loop ends and `ServeHTTP`'s deferred `sigConn.Close()`
/// drops the TCP connection without a Close frame — which is also what a garbled frame does, measured
/// against the sealed binary, so this joins the existing decode-error exit instead of adding one. The
/// WebTransport control stream is priced by the same helper through `wire.readLenPrefixed`
/// (`control.go:74` calls `utils.UnmarshalProtoBounded`), sized there by `wire.MaxControlMessageSize`
/// instead of a config key — see `agent::wt_control::read_control`.
fn worker_frame_over_budget(size_limit: i64, frame: &Message) -> bool {
    let (json, body) = match frame {
        Message::Binary(bytes) => (false, bytes.as_ref()),
        Message::Text(text) => (true, text.as_bytes()),
        _ => return false,
    };
    // A descriptor the pool does not know leaves the guard silent, as in Go, where the decode error is the
    // one that surfaces.
    let Some(input) = worker_message_descriptor() else {
        return false;
    };
    // The agent key reaches here unwalked by `nonzero_usize`, so a non-positive config value is passed on
    // as 0 and `decode_budget` gives it Go's default-sized budget (`protobudget.go` treats ≤0 that way).
    decode_budget::exceeded(input, json, body, size_limit.max(0) as u64)
}

async fn session(mut state: WorkerHttpState, socket: WebSocket, protocol: i64, api_key: String) {
    if *state.shutdown.borrow() {
        return;
    }
    // Hoisted because a `&state` borrow inside the coroutine below collides with its `state.shutdown` read.
    let agent_limit = state.signal_message_size_limit;
    let (mut sink, mut incoming) = socket.split();
    let (outgoing, mut queue) = mpsc::channel::<Outbound>(64);
    // Tungstenite owns the queued peer Close ACK. Only this actual close path
    // wakes the writer to flush it; no Close frame is manually synthesized.
    let (close_ack, mut close_requested) = oneshot::channel::<()>();
    let json = Arc::new(AtomicBool::new(false));
    let writer_json = json.clone();
    let mut writer = WriterTask(tokio::spawn(async move {
        let mut heartbeat = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_secs(10),
            Duration::from_secs(10),
        );
        loop {
            tokio::select! {
             biased;
             requested=&mut close_requested=>{
                if requested.is_ok(){let _=sink.flush().await;}
                break;
             },
             value=queue.recv()=>{let Some(value)=value else {break};let codec=if writer_json.load(Ordering::Acquire){WireCodec::Json}else{WireCodec::Protobuf};let result=match codec.encode(&value.message){Ok(frame)=>sink.send(frame).await.map_err(|_|WorkerError::Closed),Err(e)=>Err(e)};let failed=result.is_err();let _=value.written.send(result);if failed {break;}},
             _=heartbeat.tick()=>{if !matches!(tokio::time::timeout(Duration::from_secs(2),sink.send(Message::Ping(Vec::new().into()))).await,Ok(Ok(()))){break;}}
            }
        }
    }));
    let id = rtc_core::ids::new_sid("AW_");
    let mut guard = SessionGuard {
        registry: state.registry.clone(),
        id: id.clone(),
        registered: false,
    };
    let result = async {
        let until = tokio::time::Instant::now() + REGISTER_TIMEOUT;
        let mut codec = WireCodec::Protobuf;
        loop {
            let frame = tokio::time::timeout_at(until, incoming.next())
                .await
                .map_err(|_| WorkerError::Closed)?
                .ok_or(WorkerError::Closed)?
                .map_err(|_| WorkerError::Closed)?;
            if matches!(&frame, Message::Close(_)) {
                return Ok(());
            }
            if worker_frame_over_budget(agent_limit, &frame) {
                return Err::<(), WorkerError>(WorkerError::InvalidRegistration(
                    decode_budget::COMPLEXITY_MESSAGE.into(),
                ));
            }
            let message = codec.decode(frame)?;
            json.store(codec == WireCodec::Json, Ordering::Release);
            let Some(message) = message else { continue };
            match message.message {
                Some(pb::worker_message::Message::Ping(p)) => {
                    send_pong(&outgoing, &state.events, &id, &p).await?
                }
                Some(pb::worker_message::Message::Register(request)) => {
                    let mut registration =
                        Registration::from_request(id.clone(), protocol, &request)?;
                    registration.api_key = api_key.clone();
                    send_message(
                        &outgoing,
                        pb::ServerMessage {
                            message: Some(pb::server_message::Message::Register(
                                pb::RegisterWorkerResponse {
                                    worker_id: id.clone(),
                                    server_info: Some(state.server_info.clone()),
                                    endpoint_settings: None,
                                },
                            )),
                        },
                    )
                    .await?;
                    state
                        .registry
                        .register_ready(registration, outgoing.clone())
                        .await?;
                    guard.registered = true;
                    state
                        .events
                        .send(WorkerEvent::Registered {
                            worker_id: id.clone(),
                        })
                        .await
                        .map_err(|_| WorkerError::Closed)?;
                    break;
                }
                _ => {
                    return Err::<(), WorkerError>(WorkerError::InvalidRegistration(
                        "unknown or unimplemented worker signal before registration".into(),
                    ));
                }
            }
        }
        let mut simulated = JoinSet::new();
        loop {
            let frame = incoming
                .next()
                .await
                .ok_or(WorkerError::Closed)?
                .map_err(|_| WorkerError::Closed)?;
            if matches!(&frame, Message::Close(_)) {
                return Ok(());
            }
            if worker_frame_over_budget(agent_limit, &frame) {
                return Err::<(), WorkerError>(WorkerError::InvalidRegistration(
                    decode_budget::COMPLEXITY_MESSAGE.into(),
                ));
            }
            let message = codec.decode(frame)?;
            json.store(codec == WireCodec::Json, Ordering::Release);
            let Some(message) = message else { continue };
            match message.message {
                Some(pb::worker_message::Message::Ping(p)) => {
                    send_pong(&outgoing, &state.events, &id, &p).await?
                }
                Some(pb::worker_message::Message::UpdateWorker(update)) => {
                    state.registry.update_worker(&id, &update)?
                }
                Some(pb::worker_message::Message::Availability(response)) => {
                    let _ = state.registry.availability(&id, response);
                }
                Some(pb::worker_message::Message::UpdateJob(update)) => {
                    if let Ok(job_state) = state.registry.update_job(&id, &update, now_ns()) {
                        state
                            .events
                            .send(WorkerEvent::JobState {
                                worker_id: id.clone(),
                                job_id: update.job_id,
                                state: job_state,
                            })
                            .await
                            .map_err(|_| WorkerError::Closed)?;
                    }
                }
                Some(pb::worker_message::Message::MigrateJob(_)) => {} // fixed OSS intentionally no-op
                Some(pb::worker_message::Message::CreateJobToken(request)) => {
                    // `Worker.CreateJobToken` answers every outcome in the response and keeps
                    // the connection open; only a failed write ends the session.
                    let running = state.registry.job_state(&id, &request.job_id).is_ok();
                    let response = super::job_token::create_job_token(
                        &state.tokens,
                        &api_key,
                        running,
                        // `WorkerRegistration.KindDetails` is server-controlled and the pinned
                        // OSS source never populates it, so a job may ask for no kind detail.
                        &[],
                        &request,
                        now_ms() / 1000,
                    );
                    send_message(
                        &outgoing,
                        pb::ServerMessage {
                            message: Some(pb::server_message::Message::CreateJobToken(response)),
                        },
                    )
                    .await?
                }
                Some(pb::worker_message::Message::SimulateJob(request)) => {
                    WorkerHttpState::simulate_job(
                        &state.registry,
                        &state.tokens,
                        &id,
                        request,
                        &mut simulated,
                    )?;
                }
                _ => {
                    return Err::<(), WorkerError>(WorkerError::InvalidRegistration(
                        "unknown or unimplemented worker signal".into(),
                    ));
                }
            }
        }
    };
    let (writer_done, peer_closed) = tokio::select! {
        _=&mut writer.0=>(true,false),
        outcome=result=>(false,outcome.is_ok()),
        _=state.shutdown.changed()=>(false,false),
    };
    if !writer_done {
        if peer_closed {
            let _ = close_ack.send(());
        }
        // Only an actual peer Close permits its already queued ACK to flush.
        // Malformed JSON/protobuf, registration failures and shutdown still
        // abort immediately, preserving the official abrupt-close behavior.
        if !peer_closed
            || tokio::time::timeout(PEER_CONTROL_TIMEOUT, &mut writer.0)
                .await
                .is_err()
        {
            writer.0.abort();
            let _ = (&mut writer.0).await;
        }
    }
    if guard.registered {
        let jobs = guard.disconnect();
        let _ = state
            .events
            .send(WorkerEvent::Disconnected {
                worker_id: id,
                jobs,
            })
            .await;
    }
}

#[cfg(test)]
mod peer_control_tests {
    use super::*;
    use prost::Message as _;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::watch;

    struct Fixture {
        task: tokio::task::JoinHandle<()>,
        shutdown: watch::Sender<bool>,
        address: std::net::SocketAddr,
        token: String,
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            self.shutdown.send_replace(true);
            self.task.abort();
        }
    }
    impl Fixture {
        async fn new() -> Self {
            let keys = Arc::new(KeyStore::new(vec![(
                "peer-control".into(),
                "owned-control-fixture-secret".into(),
            )]));
            let tokens = Arc::new(TokenMinter::new(keys.clone()));
            let token = tokens
                .mint(
                    "peer-control",
                    &crate::auth::TokenClaims {
                        video: Some(rtc_core::permission::VideoGrant {
                            agent: true,
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                    Duration::from_secs(60),
                    now_ms() / 1000,
                )
                .unwrap();
            let (events, mut receiver) = mpsc::channel(4);
            // Nothing here consumes the events, and `session` awaits its `Registered`/`Disconnected`
            // sends, so an undrained channel would stall a test after four connections.
            tokio::spawn(async move { while receiver.recv().await.is_some() {} });
            let (shutdown, shutdown_rx) = watch::channel(false);
            let router = routes(WorkerHttpState {
                registry: Registry::new(super::super::registry::Limits::default()),
                keys,
                tokens,
                server_info: Default::default(),
                signal_message_size_limit: 65536,
                events,
                shutdown: shutdown_rx,
                _keepalive: None,
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let task = tokio::spawn(async move {
                axum::serve(listener, router).await.unwrap();
            });
            Self {
                task,
                shutdown,
                address,
                token,
            }
        }
        async fn connect(&self) -> tokio::net::TcpStream {
            let mut peer = tokio::net::TcpStream::connect(self.address).await.unwrap();
            peer.write_all(format!("GET /agent?protocol=1&access_token={} HTTP/1.1\r\nHost: {}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",self.token,self.address).as_bytes()).await.unwrap();
            let mut response = Vec::new();
            while !response.ends_with(b"\r\n\r\n") {
                assert!(response.len() < 8192, "bounded real handshake");
                response.push(
                    tokio::time::timeout(Duration::from_secs(2), peer.read_u8())
                        .await
                        .unwrap()
                        .unwrap(),
                );
            }
            assert!(response.starts_with(b"HTTP/1.1 101 "));
            peer
        }
    }
    async fn send(peer: &mut tokio::net::TcpStream, opcode: u8, payload: &[u8]) {
        assert!(payload.len() < 126);
        let mask = [1, 2, 3, 4];
        let mut frame = vec![0x80 | opcode, 0x80 | payload.len() as u8];
        frame.extend(mask);
        frame.extend(payload.iter().enumerate().map(|(n, v)| v ^ mask[n % 4]));
        peer.write_all(&frame).await.unwrap();
    }
    async fn receive(peer: &mut tokio::net::TcpStream) -> (u8, Vec<u8>) {
        tokio::time::timeout(Duration::from_secs(2), async {
            let mut header = [0; 2];
            peer.read_exact(&mut header).await.unwrap();
            assert_eq!(header[1] & 128, 0);
            let len = match header[1] & 127 {
                126 => peer.read_u16().await.unwrap() as usize,
                127 => panic!("unbounded fixture response"),
                n => n as usize,
            };
            assert!(len <= 65535);
            let mut bytes = vec![0; len];
            peer.read_exact(&mut bytes).await.unwrap();
            (header[0] & 15, bytes)
        })
        .await
        .expect("real peer Close ACK must flush without the10s heartbeat")
    }
    async fn register_json(peer: &mut tokio::net::TcpStream) {
        send(peer, 1, br#"{"register":{}}"#).await;
        let (kind, body) = receive(peer).await;
        assert_eq!(kind, 1);
        let response: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(
            response.get("register").is_some(),
            "actual registration reply"
        );
    }
    #[tokio::test]
    async fn real_axum_tungstenite_close_ack_flushes_before_and_after_registration() {
        let fixture = Fixture::new().await;
        for registered in [false, true] {
            let mut peer = fixture.connect().await;
            if registered {
                register_json(&mut peer).await;
            }
            send(&mut peer, 8, &1000u16.to_be_bytes()).await;
            assert_eq!(
                receive(&mut peer).await,
                (8, 1000u16.to_be_bytes().to_vec())
            );
        }
    }
    #[tokio::test]
    async fn malformed_json_remains_abrupt_without_invented_normal_close() {
        let fixture = Fixture::new().await;
        for registered in [false, true] {
            let mut peer = fixture.connect().await;
            if registered {
                register_json(&mut peer).await;
            }
            send(&mut peer, 1, b"{").await;
            let result = tokio::time::timeout(Duration::from_secs(2), peer.read_u8())
                .await
                .expect("decode failure must terminate");
            assert!(
                matches!(result,Err(error) if matches!(error.kind(),std::io::ErrorKind::UnexpectedEof|std::io::ErrorKind::ConnectionReset)),
                "no normal Close frame may be synthesized"
            );
        }
    }

    /// The fixture's `send` pins frames under 126 bytes; a budget frame is kilobytes by construction.
    async fn send_frame(peer: &mut tokio::net::TcpStream, opcode: u8, payload: &[u8]) {
        let mask = [1, 2, 3, 4];
        let (flag, ext) = match payload.len() {
            n if n < 126 => (n as u8, Vec::new()),
            n if n < (1 << 16) => (126, (n as u16).to_be_bytes().to_vec()),
            n => panic!("fixture frame of {n} bytes needs a 64-bit length"),
        };
        let mut frame = vec![0x80 | opcode, 0x80 | flag];
        frame.extend(ext);
        frame.extend(mask);
        frame.extend(payload.iter().enumerate().map(|(i, v)| v ^ mask[i % 4]));
        peer.write_all(&frame).await.unwrap();
    }

    fn varint(mut n: u64) -> Vec<u8> {
        let mut out = Vec::new();
        loop {
            let byte = (n & 0x7F) as u8;
            n >>= 7;
            out.push(if n == 0 { byte } else { byte | 0x80 });
            if n == 0 {
                return out;
            }
        }
    }

    fn tag(field: u32, wt: u32) -> Vec<u8> {
        varint(((field as u64) << 3) | wt as u64)
    }

    /// `WorkerMessage{ping}` — the payload every budget frame carries so an in-budget frame is provably
    /// answered rather than merely undropped. Go's loop answers it through `WorkerPingHandler.HandlePing`.
    fn worker_ping() -> Vec<u8> {
        [tag(5, 2).as_slice(), &[2], tag(1, 0).as_slice(), &[11]].concat()
    }

    #[test]
    fn worker_budget_prices_the_ping_inside_the_frame() {
        // The fixture's 65 536-byte agent limit gives MaxFields = 65 536 / 8 = 8 192. Field 200 is unknown
        // to WorkerMessage, so each occurrence costs one count without descending; the embedded
        // `ping{timestamp}` costs two (its own tag plus the inner field).
        let desc =
            worker_message_descriptor().expect("livekit.WorkerMessage is in the pinned pool");
        let one = [tag(200, 0), varint(1)].concat();
        let ping = worker_ping();
        assert!(
            !decode_budget::exceeded(
                desc,
                false,
                &[ping.clone(), one.repeat(8190)].concat(),
                65536
            ),
            "ping (2) + 8 190 unknowns is exactly MaxFields, which Go accepts"
        );
        assert!(
            decode_budget::exceeded(desc, false, &[ping, one.repeat(8191)].concat(), 65536),
            "one occurrence past MaxFields is refused"
        );
        // The same boundary through the protojson walk, with the ping inside the document.
        let doc = |n: usize| {
            format!(
                "{{\"ping\":{{\"timestamp\":11}},\"a\":[{}]}}",
                vec!["1"; n].join(",")
            )
            .into_bytes()
        };
        assert!(!decode_budget::exceeded(desc, true, &doc(100), 65536));
        assert!(
            decode_budget::exceeded(desc, true, &doc(20000), 65536),
            "20 000 elements is far past MaxFields = 8 192"
        );
    }

    #[tokio::test]
    async fn over_budget_worker_frame_terminates_like_a_decode_failure() {
        // Every leg frame carries a `ping`, because a frame the walk accepts still has to be *handled*:
        // Go's dispatcher ends the session on a nil oneof ("unknown worker signal", `agenthandler.go:55`),
        // which would otherwise look identical to a budget refusal. Each case gets its own fixture so a
        // refusal cannot leak into the next connection's registration.
        let one = [tag(200, 0), varint(1)].concat();
        let cases = [
            (
                "json",
                1u8,
                format!(
                    "{{\"ping\":{{\"timestamp\":11}},\"a\":[{}]}}",
                    vec!["1"; 20000].join(",")
                )
                .into_bytes(),
            ),
            // Binary: ping (2 counts) + 8 191 occurrences is MaxFields + 1.
            ("binary", 2u8, [worker_ping(), one.repeat(8191)].concat()),
        ];
        for (label, opcode, payload) in cases {
            let fixture = Fixture::new().await;
            let mut peer = fixture.connect().await;
            register_json(&mut peer).await;
            send_frame(&mut peer, opcode, &payload).await;
            let result = tokio::time::timeout(Duration::from_secs(2), peer.read_u8())
                .await
                .unwrap_or_else(|_| panic!("{label}: an over-budget frame must end the session"));
            assert!(
                matches!(
                    result,
                    Err(error)
                        if matches!(
                            error.kind(),
                            std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset
                        )
                ),
                "{label}: Go closes without a Close frame, so none may be synthesized"
            );
        }
    }

    #[tokio::test]
    async fn ping_inside_the_agent_budget_is_answered_on_both_codecs() {
        // The refusal above is only meaningful if the same frames *inside* the budget are handled.
        let one = [tag(200, 0), varint(1)].concat();
        for (label, opcode, payload) in [
            ("json", 1u8, br#"{"ping":{"timestamp":11}}"#.to_vec()),
            ("binary", 2u8, worker_ping()),
            // ping (2) + 8 000 occurrences: inside MaxFields = 8 192, and still a real ping.
            (
                "binary-near-limit",
                2u8,
                [worker_ping(), one.repeat(8000)].concat(),
            ),
        ] {
            let fixture = Fixture::new().await;
            let mut peer = fixture.connect().await;
            register_json(&mut peer).await;
            send_frame(&mut peer, opcode, &payload).await;
            let (kind, body) = tokio::time::timeout(Duration::from_secs(2), receive(&mut peer))
                .await
                .unwrap_or_else(|_| panic!("{label}: an in-budget ping is answered"));
            // Go's `WSSignalConnection` keeps one codec per connection and switches it on the frame type it
            // just read (`wsprotocol.go:159-176`), so a binary request is answered binary even after a text
            // register. Asserting a fixed opcode here would grade the harness, not the engine.
            assert_eq!(kind, opcode, "{label}: the reply follows the request codec");
            if kind == 2 {
                let message = pb::ServerMessage::decode(body.as_slice())
                    .unwrap_or_else(|error| panic!("{label}: binary pong: {error}"));
                assert!(
                    matches!(
                        message.message,
                        Some(pb::server_message::Message::Pong(pb::WorkerPong {
                            last_timestamp: 11,
                            ..
                        }))
                    ),
                    "{label}: the frame is handled, not silently swallowed"
                );
            } else {
                assert_eq!(
                    serde_json::from_slice::<serde_json::Value>(&body)
                        .unwrap()
                        .pointer("/pong/lastTimestamp"),
                    Some(&serde_json::Value::from("11")),
                    "{label}: the JSON pong echoes the request timestamp"
                );
            }
        }
    }

    #[tokio::test]
    async fn in_budget_worker_frame_is_answered_and_the_session_survives() {
        let fixture = Fixture::new().await;
        // 8 000 elements + key + closing delimiter sits under MaxFields = 8 192, and the embedded ping is
        // what makes "accepted" observable.
        let at = format!(
            "{{\"ping\":{{\"timestamp\":11}},\"a\":[{}]}}",
            vec!["1"; 8000].join(",")
        )
        .into_bytes();
        let mut peer = fixture.connect().await;
        register_json(&mut peer).await;
        send_frame(&mut peer, 1, &at).await;
        let (kind, body) = tokio::time::timeout(Duration::from_secs(2), receive(&mut peer))
            .await
            .expect("pong for the in-budget frame");
        assert_eq!(kind, 1);
        assert!(
            serde_json::from_slice::<serde_json::Value>(&body)
                .unwrap()
                .get("pong")
                .is_some(),
            "the in-budget frame is handled, not silently swallowed"
        );
        // The session is still usable afterwards: a second frame is answered too.
        send_frame(&mut peer, 1, br#"{"ping":{"timestamp":12}}"#).await;
        let (kind, body) = tokio::time::timeout(Duration::from_secs(2), receive(&mut peer))
            .await
            .expect("the session survives the in-budget frame");
        assert_eq!(kind, 1);
        assert!(
            serde_json::from_slice::<serde_json::Value>(&body)
                .unwrap()
                .get("pong")
                .is_some()
        );
    }
}

/// HTTP-level integration tests for the `/agent` route through the full middleware stack.
#[cfg(test)]
mod agent_http_integration_tests {
    use axum::body::{Body, to_bytes};
    use axum::extract::ConnectInfo;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    fn remote_addr() -> ConnectInfo<std::net::SocketAddr> {
        ConnectInfo("127.0.0.1:50000".parse().unwrap())
    }

    async fn send_agent_request(
        state: &crate::state::AppState,
        method: &str,
        uri: &str,
        headers: Vec<(&str, &str)>,
    ) -> (StatusCode, String) {
        let mut builder = Request::builder()
            .method(method)
            .uri(uri)
            .extension(remote_addr());
        for (k, v) in headers {
            builder = builder.header(k, v);
        }
        let resp = crate::http::router(state.clone())
            .oneshot(builder.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = resp.status();
        let bytes = to_bytes(resp.into_body(), 1 << 20).await.unwrap();
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    // Go's chain for mux.Handle("/agent") is recovery, CORS, body limiter, then the API
    // key middleware, which only records grants when a token is present and otherwise
    // calls next (`pkg/service/auth.go:86-119`). agentWSService then answers 404 for
    // every request that is not a WebSocket upgrade, before it looks at credentials
    // (`pkg/service/agentws.go:49-52`). The API-chain CORS middleware keeps a bare
    // OPTIONS as an actual request because rs/cors only treats it as preflight with an
    // `Access-Control-Request-Method` header (`cors@v1.11.1/cors.go:309`).
    #[tokio::test]
    async fn agent_non_upgrade_requests_return_404() {
        let (state, _net) = crate::test_support::state().await;
        let cases: &[(&str, Vec<&str>)] = &[
            ("GET", vec![]),
            ("POST", vec![]),
            ("DELETE", vec![]),
            ("OPTIONS", vec![]),
            // either half of the gorilla conjunction alone is still not an upgrade
            ("GET", vec!["connection: Upgrade"]),
            ("GET", vec!["upgrade: websocket"]),
            ("GET", vec!["connection: keep-alive", "upgrade: websocket2"]),
        ];
        for (method, raw_headers) in cases {
            let headers = raw_headers
                .iter()
                .map(|line| line.split_once(": ").expect("header fixture"))
                .collect();
            let (status, body) = send_agent_request(&state, method, "/agent", headers).await;
            assert_eq!(
                status,
                StatusCode::NOT_FOUND,
                "{method} {raw_headers:?} -> {body}"
            );
        }
    }

    #[tokio::test]
    async fn agent_upgrade_without_credentials_returns_401_permission_denied() {
        let (state, _net) = crate::test_support::state().await;
        // A real upgrade request but no token: auth.go leaves the context without grants,
        // so agentws.go:56-60 reports ErrPermissionDenied as 401 before attempting Upgrade.
        let (status, body) = send_agent_request(
            &state,
            "GET",
            "/agent",
            vec![
                ("upgrade", "websocket"),
                ("connection", "Upgrade"),
                ("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ=="),
                ("sec-websocket-version", "13"),
            ],
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(body, "no permissions to access the room");
    }

    #[tokio::test]
    async fn agent_options_preflight_is_answered_before_the_upgrade_gate() {
        let (state, _net) = crate::test_support::state().await;
        let (status, body) = send_agent_request(
            &state,
            "OPTIONS",
            "/agent",
            vec![
                ("origin", "https://neton.live"),
                ("access-control-request-method", "GET"),
            ],
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "preflight body {body}");
        assert_eq!(body, "");
    }
}

/// Direct coverage of the gorilla `IsWebSocketUpgrade` port, whose token rules decide
/// whether `/agent` answers 404 or proceeds to the grant check.
#[cfg(test)]
mod upgrade_gate_tests {
    use super::is_websocket_upgrade;
    use axum::http::{HeaderMap, HeaderValue, header};

    fn headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (name, value) in pairs {
            map.append(
                header::HeaderName::from_lowercase(name.as_bytes()).unwrap(),
                HeaderValue::from_static(value),
            );
        }
        map
    }

    #[test]
    fn upgrade_gate_follows_gorilla_token_list_rules() {
        let websocket = ("upgrade", "websocket");
        for (desc, pairs, want) in [
            (
                "both tokens",
                &[websocket, ("connection", "Upgrade")][..],
                true,
            ),
            // tokenListContainsValue keeps scanning after a separator, so a lone token
            // with no comma still yields its candidate.
            (
                "lone token, comma first",
                &[websocket, ("connection", "keep-alive, Upgrade")][..],
                true,
            ),
            (
                "lone token trailing",
                &[websocket, ("connection", "Upgrade, keep-alive")][..],
                true,
            ),
            (
                "ows around token",
                &[websocket, ("connection", "  Upgrade  ")][..],
                true,
            ),
            (
                "ascii case folded",
                &[("upgrade", "WebSocket"), ("connection", "upgrade")][..],
                true,
            ),
            (
                "repeated header values",
                &[
                    websocket,
                    ("connection", "keep-alive"),
                    ("connection", "Upgrade"),
                ][..],
                true,
            ),
            ("missing connection", &[websocket][..], false),
            ("missing upgrade", &[("connection", "Upgrade")][..], false),
            (
                "wrong upgrade token",
                &[("upgrade", "websocket2"), ("connection", "Upgrade")][..],
                false,
            ),
            // nextToken stops at a non-tchar and the octet after it must be `,`, so a
            // `;` terminator ends the scan without matching.
            (
                "semicolon terminator",
                &[websocket, ("connection", "Upgrade; x")][..],
                false,
            ),
            // a quoted-string value produces an empty token, which is never a match.
            (
                "quoted value",
                &[websocket, ("connection", "\"Upgrade\"")][..],
                false,
            ),
            ("empty value", &[websocket, ("connection", "")][..], false),
            (
                "token prefix only",
                &[websocket, ("connection", "xUpgrade")][..],
                false,
            ),
        ] {
            assert_eq!(is_websocket_upgrade(&headers(pairs)), want, "{desc}");
        }
    }
}
