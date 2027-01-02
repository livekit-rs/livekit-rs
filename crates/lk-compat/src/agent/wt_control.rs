// Copyright 2024 LiveKit, Inc. Apache-2.0; adapted from fixed
// pkg/agent/endpoint/wire/control.go + pkg/service/agentwt.go + pkg/agent/worker.go.
// See CONTRACT.md and SOURCE.json for implementation and verification boundaries.
//! SPEC-0074 C15: the agent-over-WebTransport control plane.
//!
//! After a worker upgrades `/agent` over WebTransport it opens one bidirectional
//! stream and runs the same `WorkerMessage`/`ServerMessage` exchange as the
//! WebSocket path, but framed as a 4-byte big-endian length prefix followed by
//! the marshalled protobuf (Go `wire.WriteControlMessage`/`ReadControlMessage`,
//! bounded by `MaxControlMessageSize = 1 << 20`). This module reproduces Go's
//! `wtSignalConn` over that framing and shares the transport-agnostic control
//! logic: the `HandshakeAgentWorker` Register loop (`agent.RegisterTimeout`) and
//! the `DispatchWorkerSignal` arms re-entered here mirror `pkg/agent/worker.go`
//! exactly, reusing the same [`Registration::from_request`] validation,
//! [`Registry`] bookkeeping and the production-built [`pb::ServerInfo`].
//!
//! Unlike the WebSocket adapter there is no JSON codec, no 10s keepalive ping
//! and no Close-frame ACK: WebTransport tears the session down at the
//! connection/stream level, which the caller (the `livecloud` listener) performs
//! when [`session`] returns, matching Go's deferred `sigConn.Close()`.

use super::{
    registry::{Outbound, REGISTER_TIMEOUT, Registration, Registry, WorkerError, send_message},
    websocket::{WorkerEvent, WorkerHttpState},
};
use lk_protocol::livekit as pb;
use prost::Message as _;

use super::websocket::worker_message_descriptor;
use crate::twirp::decode_budget;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::mpsc,
    task::JoinSet,
};

/// Go `wire.MaxControlMessageSize`: bound one framed control message so a
/// malformed length prefix cannot make the reader allocate without bound.
const MAX_CONTROL_MESSAGE_SIZE: u32 = 1 << 20;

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

/// `wire.writeLenPrefixed`: marshal the message, write a 4-byte big-endian
/// length, then the body, as one atomic frame on the control stream.
fn encode_control(message: &pb::ServerMessage) -> Result<Vec<u8>, WorkerError> {
    let body = message.encode_to_vec();
    let len = u32::try_from(body.len()).map_err(|_| WorkerError::Closed)?;
    let mut frame = Vec::with_capacity(4 + body.len());
    frame.extend_from_slice(&len.to_be_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}

/// Read exactly `buf.len()` bytes. Returns `Ok(false)` only for a clean
/// end-of-stream with zero bytes read (Go `io.ReadFull` -> `io.EOF`); a partial
/// read is an error (Go `ErrUnexpectedEOF`).
async fn read_full<R: AsyncRead + Unpin>(
    read: &mut R,
    buf: &mut [u8],
) -> Result<bool, WorkerError> {
    let mut filled = 0;
    while filled < buf.len() {
        match read.read(&mut buf[filled..]).await {
            Ok(0) => {
                if filled == 0 {
                    return Ok(false);
                }
                return Err(WorkerError::Closed);
            }
            Ok(n) => filled += n,
            Err(_) => return Err(WorkerError::Closed),
        }
    }
    Ok(true)
}

/// `wire.readLenPrefixed` into a `WorkerMessage`. `Ok(None)` marks a clean
/// stream end at a message boundary (the worker closed the control stream).
async fn read_control<R: AsyncRead + Unpin>(
    read: &mut R,
) -> Result<Option<pb::WorkerMessage>, WorkerError> {
    let mut header = [0u8; 4];
    if !read_full(read, &mut header).await? {
        return Ok(None);
    }
    let len = u32::from_be_bytes(header);
    if len > MAX_CONTROL_MESSAGE_SIZE {
        return Err(WorkerError::InvalidRegistration(format!(
            "message too large: {len} bytes"
        )));
    }
    let mut body = vec![0u8; usize::try_from(len).unwrap_or(usize::MAX)];
    if !read_full(read, &mut body).await? {
        // End of stream mid-body: Go surfaces `io.ErrUnexpectedEOF` and the
        // read loop ends without dispatching a partial message.
        return Err(WorkerError::Closed);
    }
    // Go's `wire.readLenPrefixed` (`control.go:61-74`) never calls `proto.Unmarshal` directly: the framed
    // body goes through `utils.UnmarshalProtoBounded(b, m, int64(max))`, so every control-stream
    // `WorkerMessage` is walked against the same structural budget as the websocket arms — sized here by
    // `MaxControlMessageSize` (1 MiB ⇒ `MaxFields` = 131 072) rather than by a config key. A violation is
    // `agentwt.go:161`'s read error, which ends the session like any undecodable frame.
    if let Some(input) = worker_message_descriptor()
        && decode_budget::exceeded(input, false, &body, u64::from(MAX_CONTROL_MESSAGE_SIZE))
    {
        return Err(WorkerError::InvalidRegistration(
            decode_budget::COMPLEXITY_MESSAGE.into(),
        ));
    }
    let message = pb::WorkerMessage::decode(&body[..])
        .map_err(|_| WorkerError::InvalidRegistration("invalid worker message".into()))?;
    Ok(Some(message))
}

/// Abort the writer task when the session ends, mirroring `websocket::WriterTask`.
struct WriterTask(tokio::task::JoinHandle<()>);
impl Drop for WriterTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Deregister a registered worker exactly once, mirroring `websocket::SessionGuard`.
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
        if self.registered {
            self.disconnect();
        } else {
            // A failed write or cancelled handshake may already own a local route.
            self.registry.endpoints.disconnect(&self.id);
        }
    }
}

/// Serve one worker's WebTransport control stream: run the bounded Register
/// handshake, then the dispatch loop, writing every `ServerMessage` (register
/// reply, pong, job assignment) length-prefixed onto the stream. `read`/`write`
/// are the two halves of a split [`WtBidiStream`]. Returns when the worker
/// closes the stream, a dispatch fails, or shutdown is signaled; the caller
/// then closes the connection (Go's deferred `sigConn.Close()`).
pub async fn session<R, W>(
    state: WorkerHttpState,
    read: R,
    write: W,
    protocol: i64,
    api_key: String,
) where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    session_with_endpoints(state, read, write, protocol, api_key, None).await;
}

/// The endpoint opener belongs to this exact WT session, never another worker
/// or a later reconnect. The plain session entry point preserves control-only
/// fixtures and never advertises a data plane without an actual opener.
pub async fn session_with_endpoints<R, W>(
    mut state: WorkerHttpState,
    read: R,
    write: W,
    protocol: i64,
    api_key: String,
    endpoint_opener: Option<super::endpoint::StreamOpener>,
) where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    if *state.shutdown.borrow() {
        return;
    }
    let (outgoing, mut queue) = mpsc::channel::<Outbound>(64);
    let mut write = write;
    // A single writer owns the send half; every server->worker message goes
    // through the shared `outgoing` channel so writes stay serialized exactly
    // as Go's `wtSignalConn.writeMu` serializes `WriteServerMessage`.
    let mut writer = WriterTask(tokio::spawn(async move {
        while let Some(value) = queue.recv().await {
            let result = match encode_control(&value.message) {
                Ok(frame) => write
                    .write_all(&frame)
                    .await
                    .map_err(|_| WorkerError::Closed),
                Err(e) => Err(e),
            };
            let failed = result.is_err();
            let _ = value.written.send(result);
            if failed {
                break;
            }
        }
    }));
    let mut read = read;
    let id = rtc_core::ids::new_sid("AW_");
    let mut guard = SessionGuard {
        registry: state.registry.clone(),
        id: id.clone(),
        registered: false,
    };

    let result = async {
        // HandshakeAgentWorker: loop until Registered within `RegisterTimeout`.
        let until = tokio::time::Instant::now() + REGISTER_TIMEOUT;
        loop {
            let message = tokio::time::timeout_at(until, read_control(&mut read))
                .await
                .map_err(|_| WorkerError::Closed)??;
            let Some(message) = message else {
                return Ok::<(), WorkerError>(());
            };
            match message.message {
                Some(pb::worker_message::Message::Ping(p)) => {
                    send_message(&outgoing, super::websocket::pong_frame(p.timestamp)).await?
                }
                Some(pb::worker_message::Message::Register(request)) => {
                    let mut registration =
                        Registration::from_request(id.clone(), protocol, &request)?;
                    registration.api_key = api_key.clone();
                    let endpoints = if endpoint_opener.is_some() && !request.endpoints.is_empty() {
                        Some(state.registry.endpoints.negotiate(&request)?)
                    } else {
                        None
                    };
                    let endpoint_settings = endpoints
                        .as_ref()
                        .map(|_| pb::agent_http::AgentEndpointSettings { protocol: 1 });
                    // The peer can issue HTTP as soon as it reads the response.
                    // Publish the local route before acknowledging it, independently
                    // of Redis topic reconciliation. Keep job dispatch behind the ACK.
                    if let (Some(manifest), Some(opener)) = (endpoints, endpoint_opener.clone()) {
                        state
                            .registry
                            .endpoints
                            .register(&registration, manifest, opener);
                    }
                    send_message(
                        &outgoing,
                        pb::ServerMessage {
                            message: Some(pb::server_message::Message::Register(
                                pb::RegisterWorkerResponse {
                                    worker_id: id.clone(),
                                    server_info: Some(state.server_info.clone()),
                                    endpoint_settings,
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

        // handleConnection dispatch loop: unbounded, mirrors DispatchWorkerSignal.
        let mut simulated = JoinSet::new();
        loop {
            let Some(message) = read_control(&mut read).await? else {
                return Ok(());
            };
            match message.message {
                Some(pb::worker_message::Message::Ping(p)) => {
                    send_message(&outgoing, super::websocket::pong_frame(p.timestamp)).await?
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
                    // Same turn as the WebSocket route: every outcome is answered in the
                    // response and the connection stays open (`pkg/agent/worker.go:790-805`).
                    let running = state.registry.job_state(&id, &request.job_id).is_ok();
                    let response = super::job_token::create_job_token(
                        &state.tokens,
                        &api_key,
                        running,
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

    tokio::select! {
        _ = &mut writer.0 => {}
        outcome = result => {
            // Go logs the dispatch error and returns false; the observable
            // effect is that the connection is torn down, done by the caller.
            let _ = outcome;
        }
        _ = state.shutdown.changed() => {}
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
mod tests {
    use super::*;
    use crate::agent::registry::{Limits, Registry};
    use crate::auth::{KeyStore, TokenMinter};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex, split};
    use tokio::sync::{mpsc, watch};

    const MAX: u32 = MAX_CONTROL_MESSAGE_SIZE;

    // The test side mirrors the wire: 4-byte big-endian length + marshalled proto.
    async fn send_worker<W: AsyncWrite + Unpin>(w: &mut W, message: pb::WorkerMessage) {
        let body = message.encode_to_vec();
        let mut frame = Vec::with_capacity(4 + body.len());
        frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
        frame.extend_from_slice(&body);
        w.write_all(&frame).await.unwrap();
        w.flush().await.unwrap();
    }

    async fn recv_server<R: AsyncRead + Unpin>(r: &mut R) -> Option<pb::ServerMessage> {
        let mut header = [0u8; 4];
        match r.read_exact(&mut header).await {
            Ok(_) => {}
            Err(_) => return None,
        }
        let len = usize::try_from(u32::from_be_bytes(header)).unwrap_or(usize::MAX);
        let mut body = vec![0u8; len];
        if r.read_exact(&mut body).await.is_err() {
            return None;
        }
        pb::ServerMessage::decode(&body[..]).ok()
    }

    fn register_request(name: &str) -> pb::WorkerMessage {
        pb::WorkerMessage {
            message: Some(pb::worker_message::Message::Register(
                pb::RegisterWorkerRequest {
                    r#type: 0, // JT_ROOM
                    agent_name: name.to_string(),
                    version: "1.0.0".into(),
                    ..Default::default()
                },
            )),
        }
    }

    fn fixture() -> WorkerHttpState {
        let keys = Arc::new(KeyStore::new(vec![(
            "wt-test".into(),
            "wt-test-secret-0123456789abcdefghij".into(),
        )]));
        let tokens = Arc::new(TokenMinter::new(keys.clone()));
        let (events, mut rx) = mpsc::channel(64);
        tokio::spawn(async move { while rx.recv().await.is_some() {} });
        let (shutdown_tx, shutdown) = watch::channel(false);
        // Mirror production: the `AgentService` holds the shutdown sender for the
        // whole server lifetime, so the session's `shutdown.changed()` stays
        // Pending until a real teardown. Park it on a task here; dropping the
        // sender would resolve `changed()` immediately and tear the session down
        // before any reply is written.
        tokio::spawn(async move {
            let _shutdown_tx = shutdown_tx;
            std::future::pending::<()>().await;
        });
        WorkerHttpState {
            registry: Registry::new(Limits::default()),
            keys,
            tokens,
            server_info: pb::ServerInfo {
                edition: pb::server_info::Edition::Standard as i32,
                version: "1.13.10".into(),
                protocol: 15,
                agent_protocol: lk_protocol::CURRENT_AGENT_PROTOCOL,
                ..Default::default()
            },
            signal_message_size_limit: 2 << 20,
            events,
            shutdown,
            _keepalive: None,
        }
    }

    /// Drive the session on one duplex half; returns the peer end for the test.
    fn spawn_session(state: WorkerHttpState) -> tokio::io::DuplexStream {
        let (peer, sess) = duplex(1 << 16);
        let (sr, sw) = split(sess);
        tokio::spawn(session(state, sr, sw, 1, "wt-test".into()));
        peer
    }

    async fn start_endpoint_registration(
        capacity: usize,
    ) -> (
        Registry,
        tokio::io::DuplexStream,
        tokio::task::JoinHandle<()>,
    ) {
        let state = fixture();
        let registry = state.registry.clone();
        let (node, mut peer) = duplex(capacity);
        let (read, write) = split(node);
        let opener: super::super::endpoint::StreamOpener = Arc::new(|| {
            Box::pin(async { Err(std::io::Error::other("scripted endpoint open failure")) })
        });
        let task = tokio::spawn(session_with_endpoints(
            state,
            read,
            write,
            1,
            "wt-test".into(),
            Some(opener),
        ));
        send_worker(
            &mut peer,
            pb::WorkerMessage {
                message: Some(pb::worker_message::Message::Register(
                    pb::RegisterWorkerRequest {
                        agent_name: "endpoint-agent".into(),
                        instance_id: "epoch".into(),
                        endpoint_protocol: 99,
                        endpoints: vec![pb::agent_http::AgentEndpoint {
                            path: "/echo".into(),
                            methods: vec!["POST".into()],
                            kind: 0,
                            public: false,
                        }],
                        ..Default::default()
                    },
                )),
            },
        )
        .await;
        (registry, peer, task)
    }

    #[tokio::test]
    async fn aborted_registration_reply_revokes_the_pending_route() {
        // A one-byte pipe blocks the writer before it can finish the ACK.
        let (registry, mut peer, task) = start_endpoint_registration(1).await;
        tokio::io::AsyncReadExt::read_exact(&mut peer, &mut [0u8; 1])
            .await
            .unwrap();
        let capacity = || {
            registry
                .endpoints
                .spare_streams("wt-test", "endpoint-agent", "")
        };
        assert_eq!(capacity(), 256);
        drop(peer);
        task.await.unwrap();
        assert_eq!(capacity(), 0);
    }

    #[tokio::test]
    async fn real_endpoint_opener_is_required_for_negotiation_and_disconnect_fences_it() {
        let (registry, mut peer, task) = start_endpoint_registration(1 << 16).await;
        let response = recv_server(&mut peer).await.unwrap();
        let id = match response.message.unwrap() {
            pb::server_message::Message::Register(reply) => {
                assert_eq!(reply.endpoint_settings.unwrap().protocol, 1);
                reply.worker_id
            }
            _ => panic!("expected register"),
        };
        assert_eq!(
            registry
                .endpoints
                .spare_streams("wt-test", "endpoint-agent", ""),
            256,
            "the registration reply must not race endpoint readiness"
        );
        send_worker(
            &mut peer,
            pb::WorkerMessage {
                message: Some(pb::worker_message::Message::Ping(pb::WorkerPing {
                    timestamp: 1,
                })),
            },
        )
        .await;
        assert!(matches!(
            recv_server(&mut peer).await.unwrap().message,
            Some(pb::server_message::Message::Pong(_))
        ));
        assert_eq!(
            registry
                .endpoints
                .spare_streams("wt-test", "endpoint-agent", ""),
            256
        );
        drop(peer);
        task.await.unwrap();
        assert!(registry.registration(&id).is_none());
        assert_eq!(
            registry
                .endpoints
                .spare_streams("wt-test", "endpoint-agent", ""),
            0
        );
    }

    #[tokio::test]
    async fn register_handshake_replies_worker_id_and_server_info() {
        let mut peer = spawn_session(fixture());
        send_worker(&mut peer, register_request("test-agent")).await;
        let response = recv_server(&mut peer).await.expect("register response");
        match response.message {
            Some(pb::server_message::Message::Register(reply)) => {
                assert!(reply.worker_id.starts_with("AW_"), "worker id prefix");
                let info = reply.server_info.expect("server info present");
                assert_eq!(info.version, "1.13.10");
                assert_eq!(
                    info.agent_protocol,
                    lk_protocol::CURRENT_AGENT_PROTOCOL,
                    "agent.CurrentProtocol (pkg/agent/worker.go:98)"
                );
                assert!(reply.endpoint_settings.is_none(), "no endpoint negotiation");
            }
            other => panic!("expected a register response, got {other:?}"),
        }
    }

    /// Protocol 2's `CreateJobToken` is served on the control stream too: a running job
    /// gets a token signed with the worker's own key pair, an unknown job gets the refusal
    /// text in the response, and neither outcome ends the session
    /// (`pkg/agent/worker.go:782-834`).
    #[tokio::test]
    async fn create_job_token_is_answered_on_the_control_stream() {
        let state = fixture();
        let keys = state.keys.clone();
        let registry = state.registry.clone();
        let mut peer = spawn_session(state);
        send_worker(&mut peer, register_request("token-agent")).await;
        let worker_id = match recv_server(&mut peer).await.unwrap().message.unwrap() {
            pb::server_message::Message::Register(reply) => reply.worker_id,
            other => panic!("expected a register response, got {other:?}"),
        };

        // The running job comes from this loop's own simulate arm, so the membership test
        // below is graded against a real `runningJobs` entry rather than a fixture.
        send_worker(
            &mut peer,
            pb::WorkerMessage {
                message: Some(pb::worker_message::Message::SimulateJob(
                    pb::SimulateJobRequest {
                        r#type: 0,
                        room: Some(pb::Room {
                            name: "token-room".into(),
                            ..Default::default()
                        }),
                        participant: None,
                    },
                )),
            },
        )
        .await;
        let job_id = match recv_server(&mut peer).await.unwrap().message.unwrap() {
            pb::server_message::Message::Availability(av) => av.job.unwrap().id,
            other => panic!("expected an availability offer, got {other:?}"),
        };
        assert!(job_id.starts_with("AJ_"));
        send_worker(
            &mut peer,
            pb::WorkerMessage {
                message: Some(pb::worker_message::Message::Availability(
                    pb::AvailabilityResponse {
                        job_id: job_id.clone(),
                        available: true,
                        participant_identity: "token-agent-a".into(),
                        ..Default::default()
                    },
                )),
            },
        )
        .await;
        match recv_server(&mut peer).await.unwrap().message.unwrap() {
            pb::server_message::Message::Assignment(a) => {
                assert!(!a.token.is_empty(), "the assignment carries a join token")
            }
            other => panic!("expected an assignment, got {other:?}"),
        }
        assert!(
            registry.job_state(&worker_id, &job_id).is_ok(),
            "the job is running on this worker"
        );

        assert_eq!(registry.worker_for_job(&job_id), None);
        assert!(!registry.termination_jobs().contains(&job_id));

        send_worker(
            &mut peer,
            pb::WorkerMessage {
                message: Some(pb::worker_message::Message::CreateJobToken(
                    pb::CreateJobTokenRequest {
                        request_id: "req-1".into(),
                        job_id: job_id.clone(),
                        claims: r#"{"identity":"token-agent-a","kind":"agent","video":{"roomJoin":true,"room":"other-room"}}"#
                            .into(),
                    },
                )),
            },
        )
        .await;
        let issued = match recv_server(&mut peer).await.unwrap().message.unwrap() {
            pb::server_message::Message::CreateJobToken(res) => res,
            other => panic!("expected a create_job_token response, got {other:?}"),
        };
        assert_eq!(issued.request_id, "req-1", "the request id is echoed");
        assert!(issued.error.is_empty(), "refused: {}", issued.error);
        let auth = crate::auth::authenticate_token(&keys, Some(&issued.token))
            .unwrap()
            .expect("the minted token verifies");
        assert_eq!(auth.grants.identity, "token-agent-a");
        assert_eq!(auth.grants.kind, rtc_core::model::ParticipantKind::Agent);
        // A job token is not bound to its room (`pkg/agent/jobtoken.go:34-39`).
        assert!(auth.grants.video.room_join);
        assert_eq!(auth.grants.video.room, "other-room");
        let now = rtc_core::util::unix_ms() / 1000;
        assert!(
            (now + 599..=now + 601).contains(&issued.expires_at),
            "agent.JobTokenValidFor: {}",
            issued.expires_at
        );

        // A job this worker does not run is refused in the response, not by the connection.
        send_worker(
            &mut peer,
            pb::WorkerMessage {
                message: Some(pb::worker_message::Message::CreateJobToken(
                    pb::CreateJobTokenRequest {
                        request_id: "req-2".into(),
                        job_id: "AJ_absent".into(),
                        claims: "{}".into(),
                    },
                )),
            },
        )
        .await;
        let refused = match recv_server(&mut peer).await.unwrap().message.unwrap() {
            pb::server_message::Message::CreateJobToken(res) => res,
            other => panic!("expected a create_job_token response, got {other:?}"),
        };
        assert_eq!(refused.request_id, "req-2");
        assert_eq!(refused.error, "job is not running on this worker");
        assert!(refused.token.is_empty(), "a refusal mints nothing");

        // Fence: the turn is still live after both answers.
        send_worker(
            &mut peer,
            pb::WorkerMessage {
                message: Some(pb::worker_message::Message::Ping(pb::WorkerPing {
                    timestamp: 7,
                })),
            },
        )
        .await;
        assert!(matches!(
            recv_server(&mut peer).await.unwrap().message.unwrap(),
            pb::server_message::Message::Pong(p) if p.last_timestamp == 7
        ));
        assert!(registry.registration(&worker_id).is_some());
    }

    #[tokio::test]
    async fn ping_before_and_after_register_replies_pong() {
        let mut peer = spawn_session(fixture());
        // Ping is served during the handshake too (Go embeds WorkerPingHandler).
        send_worker(
            &mut peer,
            pb::WorkerMessage {
                message: Some(pb::worker_message::Message::Ping(pb::WorkerPing {
                    timestamp: 4444,
                })),
            },
        )
        .await;
        let pong = recv_server(&mut peer).await.expect("pre-register pong");
        match pong.message {
            Some(pb::server_message::Message::Pong(p)) => assert_eq!(p.last_timestamp, 4444),
            other => panic!("expected pong, got {other:?}"),
        }
        // Then a real registration followed by another ping/pong round trip.
        send_worker(&mut peer, register_request("test-agent")).await;
        recv_server(&mut peer).await.expect("register response");
        send_worker(
            &mut peer,
            pb::WorkerMessage {
                message: Some(pb::worker_message::Message::Ping(pb::WorkerPing {
                    timestamp: 5555,
                })),
            },
        )
        .await;
        let pong = recv_server(&mut peer).await.expect("post-register pong");
        match pong.message {
            Some(pb::server_message::Message::Pong(p)) => assert_eq!(p.last_timestamp, 5555),
            other => panic!("expected pong, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn simulation_drops_overlap_but_rejects_missing_room_even_when_busy() {
        let mut peer = spawn_session(fixture());
        send_worker(&mut peer, register_request("sim")).await;
        recv_server(&mut peer).await.unwrap();
        let simulate = |room| pb::WorkerMessage {
            message: Some(pb::worker_message::Message::SimulateJob(
                pb::SimulateJobRequest {
                    room,
                    ..Default::default()
                },
            )),
        };
        send_worker(&mut peer, simulate(Some(pb::Room::default()))).await;
        assert!(matches!(
            recv_server(&mut peer).await.unwrap().message,
            Some(pb::server_message::Message::Availability(_))
        ));
        // Hold the first offer open. A second offer or a disconnect is a failure.
        send_worker(&mut peer, simulate(Some(pb::Room::default()))).await;
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), recv_server(&mut peer))
                .await
                .is_err()
        );
        send_worker(&mut peer, simulate(None)).await;
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), recv_server(&mut peer))
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn non_register_signal_before_registration_ends_the_session() {
        let mut peer = spawn_session(fixture());
        // An UpdateJob before Register: dispatch fails and the connection ends.
        send_worker(
            &mut peer,
            pb::WorkerMessage {
                message: Some(pb::worker_message::Message::UpdateJob(
                    pb::UpdateJobStatus {
                        job_id: "AJ_missing".into(),
                        status: 1,
                        ..Default::default()
                    },
                )),
            },
        )
        .await;
        // No server reply is produced; the stream is torn down.
        assert!(
            recv_server(&mut peer).await.is_none(),
            "a failed handshake writes no response and closes"
        );
    }

    /// Raw framing for a leg that must carry bytes no `WorkerMessage` marshals: the same unknown-field
    /// occurrences the websocket battery prices, sent on the control stream.
    async fn send_raw<W: AsyncWrite + Unpin>(w: &mut W, body: &[u8]) {
        let mut frame = Vec::with_capacity(4 + body.len());
        frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
        frame.extend_from_slice(body);
        w.write_all(&frame).await.unwrap();
        w.flush().await.unwrap();
    }

    fn vint(mut n: u64) -> Vec<u8> {
        let mut out = Vec::new();
        loop {
            let byte = (n & 0x7f) as u8;
            n >>= 7;
            if n == 0 {
                out.push(byte);
                return out;
            }
            out.push(byte | 0x80);
        }
    }

    fn rtag(field: u32, wt: u32) -> Vec<u8> {
        vint(((field as u64) << 3) | wt as u64)
    }

    /// `WorkerMessage{ping{timestamp}}` costs two occurrences of the budget (its own tag plus the inner
    /// field), and each unknown field 200 varint costs one, so a frame of `count` unknowns is priced at
    /// `count + 2`. Embedding the ping is what makes "accepted" observable: Go's dispatcher ends the session
    /// on an empty oneof, so a payload-less leg would die for a reason unrelated to the budget.
    fn raw_ping() -> Vec<u8> {
        [rtag(5, 2).as_slice(), &[2], rtag(1, 0).as_slice(), &[11]].concat()
    }

    fn raw_frame(count: usize) -> Vec<u8> {
        let one = [rtag(200, 0), vint(1)].concat();
        [raw_ping(), one.repeat(count)].concat()
    }

    #[tokio::test]
    async fn control_frame_past_the_structural_budget_ends_the_session() {
        // Go reads the control body through `utils.UnmarshalProtoBounded` (`control.go:74`), so the 1 MiB
        // length cap is not the only bound: `MaxFields = MaxControlMessageSize / 8` = 131 072 occurrences.
        // The largest frame here is ~393 KB, well inside the byte cap, so only the walk can refuse it.
        let max_fields = usize::try_from(u64::from(MAX) / 8).unwrap();
        let mut peer = spawn_session(fixture());
        send_worker(&mut peer, register_request("test-agent")).await;
        recv_server(&mut peer).await.expect("register response");
        send_raw(&mut peer, &raw_frame(max_fields - 1)).await;
        assert!(
            recv_server(&mut peer).await.is_none(),
            "ping (2) + MaxFields-1 is one occurrence past the budget, so the session ends unanswered"
        );
    }

    #[tokio::test]
    async fn control_frame_inside_the_structural_budget_is_answered() {
        // The boundary itself is accepted (`decodebudget` refuses only past `MaxFields`), which is what makes
        // the refusal above a budget verdict rather than a blanket rejection of large frames.
        let max_fields = usize::try_from(u64::from(MAX) / 8).unwrap();
        let mut peer = spawn_session(fixture());
        send_worker(&mut peer, register_request("test-agent")).await;
        recv_server(&mut peer).await.expect("register response");
        send_raw(&mut peer, &raw_frame(max_fields - 2)).await;
        let pong = recv_server(&mut peer)
            .await
            .expect("a frame at MaxFields is dispatched, not refused");
        match pong.message {
            Some(pb::server_message::Message::Pong(p)) => assert_eq!(p.last_timestamp, 11),
            other => panic!("expected pong, got {other:?}"),
        }
        // Still usable afterwards: an ordinary ping is answered on the same session.
        send_worker(
            &mut peer,
            pb::WorkerMessage {
                message: Some(pb::worker_message::Message::Ping(pb::WorkerPing {
                    timestamp: 12,
                })),
            },
        )
        .await;
        match recv_server(&mut peer)
            .await
            .expect("session survives")
            .message
        {
            Some(pb::server_message::Message::Pong(p)) => assert_eq!(p.last_timestamp, 12),
            other => panic!("expected pong, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn oversized_frame_length_is_rejected_without_allocating() {
        let mut peer = spawn_session(fixture());
        // A header claiming more than MaxControlMessageSize must be refused
        // before the body is read (Go `message too large`).
        let mut header = Vec::new();
        header.extend_from_slice(&(MAX + 1).to_be_bytes());
        peer.write_all(&header).await.unwrap();
        peer.flush().await.unwrap();
        assert!(
            recv_server(&mut peer).await.is_none(),
            "an oversized length ends the session"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn missing_register_hits_the_handshake_deadline() {
        let mut peer = spawn_session(fixture());
        // Never register: advancing past RegisterTimeout must close the control
        // plane exactly like Go's SetReadDeadline on the registerer.
        tokio::time::advance(REGISTER_TIMEOUT + Duration::from_secs(1)).await;
        // The session task observes the deadline, returns and drops the stream.
        let mut sink = [0u8; 1];
        let read = peer.read(&mut sink).await.unwrap();
        assert_eq!(read, 0, "the deadline closes the stream with no bytes");
    }

    #[tokio::test]
    async fn concurrent_workers_share_one_registry() {
        // Production shares a single registry across every control stream; three
        // concurrent handshakes must each get their own worker id and register.
        let state = fixture();
        let registry = state.registry.clone();
        let mut peers = Vec::new();
        for _ in 0..3 {
            peers.push(spawn_session(state.clone()));
        }
        let mut drivers = Vec::new();
        for (i, mut peer) in peers.into_iter().enumerate() {
            let registry = registry.clone();
            drivers.push(tokio::spawn(async move {
                send_worker(&mut peer, register_request(&format!("agent-{i}"))).await;
                let response = recv_server(&mut peer).await.expect("register response");
                let id = match response.message {
                    Some(pb::server_message::Message::Register(reply)) => reply.worker_id,
                    _ => panic!("expected register response"),
                };
                // Round-trip a ping: the pong is only served from the dispatch
                // loop that begins after `registry.register`, so receiving it
                // proves this worker is already present in the shared registry.
                // Assert while `peer` is still open: dropping it here would let
                // the session EOF-disconnect and remove the worker from the map.
                send_worker(
                    &mut peer,
                    pb::WorkerMessage {
                        message: Some(pb::worker_message::Message::Ping(pb::WorkerPing {
                            timestamp: 777,
                        })),
                    },
                )
                .await;
                recv_server(&mut peer).await.expect("post-register pong");
                assert!(registry.registration(&id).is_some(), "{id} registered");
                (id, peer)
            }));
        }
        let mut ids = Vec::new();
        let mut keepalive = Vec::new();
        for driver in drivers {
            let (id, peer) = driver.await.unwrap();
            ids.push(id);
            keepalive.push(peer);
        }
        // All three registered concurrently with distinct worker ids over the one
        // shared registry (the three sessions never collide on identity or state).
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), 3, "three distinct workers registered");
        // Every worker is visible through the service-level registry handle.
        for id in &ids {
            assert!(state.registry.registration(id).is_some(), "{id} registered");
        }
        drop(keepalive);
    }
}
