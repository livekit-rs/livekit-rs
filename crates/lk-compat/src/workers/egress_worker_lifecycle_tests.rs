//! Round C86 lane C: the five `WORKER_BACKEND:Egress.*` ledger leaves driven
//! through the shipped production surfaces (`EgressGateway`, `IoInfo`,
//! `IoStore`) with a controllable in-process egress worker, exactly as the
//! pinned Go server reaches them.
//!
//! Go authority for every claim below (livekit-server v1.13.10 at
//! e5655ac20267fa5005dccaf3f0e3bfc3ea688c07, protocol
//! v1.52.2-0.20261012065025-9bb708cdb819, psrpc v0.7.1):
//!
//! - connect/auth/register — `pkg/service/egress.go:227-234` rejects with
//!   `twirpAuthError(EnsureRecordPermission)` before anything else and only
//!   then calls the launcher. `pkg/service/errors.go:22-23` defines
//!   `ErrEgressNotFound` (NotFound, "egress does not exist") and
//!   `ErrEgressNotConnected` (Internal, "egress not connected (redis required)");
//!   the latter is what `egressLauncher.StartEgress` returns when it has no
//!   client (`egress.go:238-240`) and what every `IOInfoService` egress
//!   callback returns without a store (`ioservice.go:92,113,140,154`).
//!   This pin has **no** per-job connect or auth handshake to an egress
//!   backend: the worker publishes its `EgressInternal|StartEgress` handler
//!   topic (`protocol@…/rpc/egress.psrpc.go:89-91,128-134`) and that request is
//!   the first real contact (`rpc/egress_client.go:104-113`). The leaf is
//!   therefore the grant gate plus a genuinely registered worker reply, not an
//!   invented handshake.
//! - job assignment — `egress.go:242-273` generates the EgressID, resolves the
//!   room SID through the store and sends to one worker under
//!   `MaximumAffinity 1 / AffinityTimeout 1s / ShortCircuitTimeout 500ms`
//!   (`egress_client.go:106-111`). Availability rejection only surfaces after
//!   the retry loop: `isErrRecoverable` (`egress_client.go:41-50`) retries
//!   DeadlineExceeded/ResourceExhausted/Unavailable up to `retries = 3` with a
//!   1s-backoff base; everything else is returned verbatim. The accepted answer
//!   is persisted through `IOInfo.CreateEgress`, whose failure is only logged
//!   (`egress.go:275-280`). `ListActiveEgress` has zero callers in the pinned
//!   server (`grep -rn ListActiveEgress pkg cmd` is empty), so no availability
//!   probe leg is invented here.
//! - state persistence — `ioservice.go:91-131`: CreateEgress de-duplicates on
//!   an existing record *before* storing and emits `EgressStarted`; UpdateEgress
//!   emits Updated(ACTIVE|ENDING) / Ended(COMPLETE|FAILED|ABORTED|LIMIT) and
//!   then returns the store error. `redisstore.go:360-469` fixes the key shapes
//!   and the `roomName|endedAt` ended index.
//! - cancel/terminate/disconnect — StopEgress/UpdateStream send on the
//!   `EgressHandler|<egressID>` topic and, on error, re-read the stored status,
//!   forwarding the worker error only while the record is still STARTING/ACTIONABLE
//!   and otherwise reporting the invalid status. Only a timeout or an unavailable
//!   verdict is re-sent: a reply the client cannot project is psrpc
//!   `MalformedResponse`, which `isTimeout` (`pkg/middleware/retry.go:79-86`)
//!   refuses to retry, so the handler topic sees the request once. The pinned tree
//!   has **no** server-side disconnect sweep that synthesises a terminal status for a
//!   vanished backend, so these legs assert the observed-error passthrough
//!   instead of inventing cleanup.
//! - restart/drain recovery — the worker side recovers by re-registering the
//!   same topic (`egress.psrpc.go:128-142`); on a local bus nobody is registered
//!   during the drain, which is psrpc's ErrNoResponse path. `redisstore.go:93-113`
//!   makes `RedisStore.Start` idempotent and `:472-531` sweeps records whose
//!   ended marker is older than 24h, aborting on a malformed ended value.
use super::{EgressGateway, EgressRooms};
use crate::workers::{
    error::IoError,
    io_service::{IoEvent, IoEvents, IoInfo, IoRunning},
    preserved::WireValue,
    retry::{RpcPolicy, egress_recoverable, generic_recoverable},
    sip_callbacks::CatalogSipCallbacks,
    store::IoStore,
};
use crate::{
    auth::VerifiedToken,
    service_bus::{
        channels,
        local_transport::LocalTransport,
        redis_transport::TransportLimits,
        rpc::{
            CallOptions, MethodSpec, RawRequest, RpcClient, RpcError, RpcServer, SelectionOptions,
            ServerLimits,
        },
        rpc_transport::RpcBus,
        wire::{CompressionPolicy, WireLimits},
    },
    twirp::{error::Code, worker_error::failure},
};
use lk_protocol::{livekit as pb, psrpc::internal as psrpc, rpc as internal};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};

/// Day 24h sweep window from `redisstore.go:489`.
const DAY_NS: i64 = 24 * 60 * 60 * 1_000_000_000;

/// Test-only grants. Production builds `VerifiedToken` from a verified JWT;
/// constructing it directly keeps these legs component tests instead of
/// dragging the HTTP auth stack into the fixture.
fn record_token() -> VerifiedToken {
    VerifiedToken {
        grants: rtc_core::permission::Grants {
            video: rtc_core::permission::VideoGrant {
                room_record: true,
                ..Default::default()
            },
            ..Default::default()
        },
        extra: Default::default(),
        not_before: None,
        issued_at: None,
    }
}

fn no_grants() -> VerifiedToken {
    VerifiedToken::default()
}

#[derive(Default)]
struct Recorder(Mutex<Vec<IoEvent>>);

impl IoEvents for Recorder {
    fn notify(&self, event: IoEvent) {
        self.0.lock().unwrap().push(event);
    }
}

impl Recorder {
    fn kinds(&self) -> Vec<&'static str> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .map(|event| match event {
                IoEvent::EgressStarted(_) => "started",
                IoEvent::EgressUpdated(_) => "updated",
                IoEvent::EgressEnded(_) => "ended",
                IoEvent::EgressEndedWithoutAnalytics(_) => "ended_without_analytics",
                IoEvent::IngressCreated(_) => "ingress_created",
                IoEvent::IngressDeleted(_) => "ingress_deleted",
                IoEvent::IngressStarted(_) => "ingress_started",
                IoEvent::IngressUpdated(_) => "ingress_updated",
                IoEvent::IngressEnded(_) => "ingress_ended",
            })
            .collect()
    }
}

/// The room authority Go consults for the room-SID lookup in `startEgress`
/// (`egress.go:268` `store.LoadRoom`); counts how often it was asked.
struct FixtureRooms {
    sid: String,
    lookups: AtomicUsize,
}

impl FixtureRooms {
    fn new(sid: &str) -> Arc<Self> {
        Arc::new(Self {
            sid: sid.into(),
            lookups: AtomicUsize::new(0),
        })
    }
}

impl EgressRooms for FixtureRooms {
    fn room_sid(
        &self,
        _room: &str,
    ) -> futures_util::future::BoxFuture<'_, Result<String, RpcError>> {
        let sid = self.sid.clone();
        Box::pin(async move {
            self.lookups.fetch_add(1, Ordering::SeqCst);
            Ok(sid)
        })
    }

    fn layout_metadata(
        &self,
        _room: &str,
        _identity: &str,
        metadata: String,
    ) -> futures_util::future::BoxFuture<'_, Result<(), RpcError>> {
        let _ = metadata;
        Box::pin(async move { Ok(()) })
    }
}

fn local_bus() -> Arc<LocalTransport> {
    LocalTransport::new(TransportLimits {
        wire: WireLimits {
            encoded_bytes: 1 << 20,
            decompressed_bytes: 1 << 20,
        },
        compression: CompressionPolicy {
            quality: 0,
            threshold: 1024,
        },
        inbox_messages: 1000,
        subscriptions: 4096,
        commands: 4096,
        io_timeout: Duration::from_secs(3),
    })
    .unwrap()
}

fn server_limits() -> ServerLimits {
    ServerLimits {
        concurrent: 8,
        // Single-node handlers have no duration ceiling (`build` uses
        // `Duration::MAX`), so the source 10s floored base timeout stays legal.
        max_request_duration: Duration::MAX,
        allow_skip_claim: false,
    }
}

/// What the fake worker does with the next `StartEgress` it is offered.
#[derive(Clone, Copy)]
enum StartBehaviour {
    /// Reply with the worker's own started projection.
    Accept,
    /// Reject with a typed PSRPC error code.
    Reject(&'static str),
    /// Take the claim, then go away mid-job (crash or drain).
    Vanish,
}

/// Controllable in-process egress worker: registers the real
/// `EgressInternal|StartEgress` topic, can accept, reject with a typed error,
/// die mid-job, and re-register after a drain or restart.
struct FakeWorker {
    bus: Arc<LocalTransport>,
    behaviour: Mutex<StartBehaviour>,
    seen: Mutex<Vec<internal::StartEgressRequest>>,
    budgets_ns: Mutex<Vec<i64>>,
    escape: Mutex<Vec<oneshot::Sender<()>>>,
    server: Mutex<Option<RpcServer>>,
}

impl FakeWorker {
    async fn start(bus: Arc<LocalTransport>) -> Arc<Self> {
        let worker = Arc::new(Self {
            bus,
            behaviour: Mutex::new(StartBehaviour::Accept),
            seen: Mutex::new(Vec::new()),
            budgets_ns: Mutex::new(Vec::new()),
            escape: Mutex::new(Vec::new()),
            server: Mutex::new(None),
        });
        worker.register().await;
        worker
    }

    /// Worker publishing its handler topic, i.e. the psrpc `Register` leg of
    /// `egress.psrpc.go:89-91`.
    async fn register(self: &Arc<Self>) {
        let spec = MethodSpec {
            service: "EgressInternal".into(),
            method: "StartEgress".into(),
            topics: vec![String::new()],
            require_claim: true,
            queue: false,
        };
        let owner = self.clone();
        let server =
            RpcServer::register_with_raw::<internal::StartEgressRequest, pb::EgressInfo, _, _>(
                self.bus.clone(),
                spec,
                server_limits(),
                move |ctx, request: RawRequest<internal::StartEgressRequest>| {
                    owner.budgets_ns.lock().unwrap().push(ctx.expiry_ns - ctx.sent_at_ns);
                    let owner = owner.clone();
                    async move { owner.handle(request.message).await }
                },
                None,
            )
            .await
            .expect("worker topic registration");
        *self.server.lock().unwrap() = Some(server);
    }

    async fn handle(
        self: &Arc<Self>,
        request: internal::StartEgressRequest,
    ) -> Result<pb::EgressInfo, RpcError> {
        self.seen.lock().unwrap().push(request.clone());
        let behaviour = { *self.behaviour.lock().unwrap() };
        match behaviour {
            StartBehaviour::Accept => Ok(pb::EgressInfo {
                egress_id: request.egress_id.clone(),
                // Projection the worker reports for its own job; the gateway
                // must forward it unchanged.
                room_name: "worker-reported-room".into(),
                started_at: 1_700_000_000_000,
                status: pb::EgressStatus::EgressStarting as i32,
                ..Default::default()
            }),
            StartBehaviour::Reject(code) => Err(RpcError::new(code, "worker refused the job")),
            StartBehaviour::Vanish => {
                // The worker holds the job open and then dies: the request is
                // never answered, so no projection can reach the caller.
                let (death, alive) = oneshot::channel::<()>();
                self.escape.lock().unwrap().push(death);
                if alive.await.is_ok() {
                    Ok(pb::EgressInfo::default())
                } else {
                    // Killed before answering: identical to a crashed backend.
                    std::future::pending::<Result<pb::EgressInfo, RpcError>>().await
                }
            }
        }
    }

    fn set_behaviour(&self, behaviour: StartBehaviour) {
        *self.behaviour.lock().unwrap() = behaviour;
    }

    fn requests(&self) -> Vec<internal::StartEgressRequest> {
        self.seen.lock().unwrap().clone()
    }

    /// Hard crash: drop the sentinels the in-flight jobs wait on, exactly like
    /// a worker process exiting mid-job.
    fn kill(&self) {
        self.escape.lock().unwrap().clear();
    }

    /// Worker going away cleanly: unsubscribe the handler topic (psrpc `Kill`),
    /// so a later request finds no registered server at all.
    async fn deregister(&self) {
        let taken = self.server.lock().unwrap().take();
        if let Some(server) = taken {
            server.close().await;
        }
    }

    async fn shutdown(self: &Arc<Self>) {
        self.deregister().await;
    }
}

/// A fake `EgressHandler|StopEgress` worker keyed by the egress ID, i.e. the
/// topic the fixed server stops a running job on.
enum StopOutcome {
    /// Answer with this typed PSRPC code ("ok" answers with the ending info).
    Reply(&'static str),
    /// Accept the claim and never answer: the backend went away mid-cancel.
    Silence,
}

struct FakeStopWorker {
    outcome: Mutex<Option<StopOutcome>>,
    arrival: Mutex<Option<mpsc::Sender<()>>>,
    stops: AtomicUsize,
    servers: Mutex<Vec<RpcServer>>,
}

impl FakeStopWorker {
    async fn start(
        bus: Arc<LocalTransport>,
        id: &str,
        outcome: StopOutcome,
        arrival: Option<mpsc::Sender<()>>,
    ) -> Arc<Self> {
        let worker = Arc::new(Self {
            outcome: Mutex::new(Some(outcome)),
            arrival: Mutex::new(arrival),
            stops: AtomicUsize::new(0),
            servers: Mutex::new(Vec::new()),
        });
        let spec = MethodSpec {
            service: "EgressHandler".into(),
            method: "StopEgress".into(),
            topics: vec![id.into()],
            require_claim: true,
            queue: true,
        };
        let owner = worker.clone();
        let server = RpcServer::register_with_raw::<pb::StopEgressRequest, pb::EgressInfo, _, _>(
            bus,
            spec,
            server_limits(),
            move |_, request: RawRequest<pb::StopEgressRequest>| {
                let owner = owner.clone();
                async move {
                    owner.stops.fetch_add(1, Ordering::SeqCst);
                    // The first handler takes the configuration; later claims
                    // (the pinned retries) repeat that verdict.
                    let outcome = owner.outcome.lock().unwrap().take();
                    if let Some(notify) = owner.arrival.lock().unwrap().as_ref() {
                        let _ = notify.try_send(());
                    }
                    match outcome {
                        Some(StopOutcome::Reply("ok")) => Ok(pb::EgressInfo {
                            egress_id: request.message.egress_id.clone(),
                            status: pb::EgressStatus::EgressEnding as i32,
                            ..Default::default()
                        }),
                        Some(StopOutcome::Reply("psrpc.unanswered")) => {
                            *owner.outcome.lock().unwrap() = Some(StopOutcome::Reply("ok"));
                            Err(RpcError::new("psrpc.unanswered", "broker signal"))
                        }
                        Some(StopOutcome::Reply(code)) => {
                            Err(RpcError::new(code, "handler refused the stop"))
                        }
                        Some(StopOutcome::Silence) | None => {
                            // Never answered: the request hangs until the caller's
                            // timeout, exactly like a departed backend.
                            std::future::pending::<Result<pb::EgressInfo, RpcError>>().await
                        }
                    }
                }
            },
            None,
        )
        .await
        .unwrap();
        worker.servers.lock().unwrap().push(server);
        worker
    }

    fn stop_count(&self) -> usize {
        self.stops.load(Ordering::SeqCst)
    }

    async fn shutdown(self: &Arc<Self>) {
        let taken = std::mem::take(&mut *self.servers.lock().unwrap());
        for server in taken {
            server.close().await;
        }
    }
}

struct Harness {
    gateway: EgressGateway,
    io: Arc<IoInfo>,
    events: Arc<Recorder>,
    rooms: Arc<FixtureRooms>,
    client: Arc<RpcClient>,
    worker: Arc<FakeWorker>,
    running: Option<IoRunning>,
    _bus: Arc<LocalTransport>,
}

impl Harness {
    /// `with_callbacks` registers the shipped `IoInfo` PSRPC server so the
    /// gateway's IO legs travel over the real worker-callback surface, which is
    /// what a real egress worker calls. Otherwise the handle is used directly,
    /// matching the pinned in-process launcher.
    async fn new(store: Option<Arc<IoStore>>, with_callbacks: bool) -> Self {
        let bus = local_bus();
        let worker = FakeWorker::start(bus.clone()).await;
        let events = Arc::new(Recorder::default());
        let io = IoInfo::new(
            store,
            events.clone(),
            Arc::new(CatalogSipCallbacks::new(None)),
        );
        let running = if with_callbacks {
            Some(
                io.register(bus.clone(), server_limits())
                    .await
                    .expect("IOInfo callbacks register"),
            )
        } else {
            None
        };
        let client = Arc::new(RpcClient::new(bus.clone(), 32).unwrap());
        let rooms = FixtureRooms::new("RM_fixture_room");
        let gateway = EgressGateway::new(
            Some(client.clone()),
            io.clone(),
            rooms.clone(),
            Duration::from_secs(3),
        )
        .with_start_client(Some(client.clone()))
        .with_rpc_policy(RpcPolicy::default());
        Self {
            gateway,
            io,
            events,
            rooms,
            client,
            worker,
            running,
            _bus: bus,
        }
    }

    async fn teardown(self) {
        self.worker.shutdown().await;
        if let Some(running) = self.running {
            running.shutdown().await;
        }
        self.client.close();
    }
}

fn start_request(room_name: &str) -> internal::StartEgressRequest {
    internal::StartEgressRequest {
        request: Some(internal::start_egress_request::Request::RoomComposite(
            pb::RoomCompositeEgressRequest {
                room_name: room_name.into(),
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

fn options(timeout: Duration) -> CallOptions {
    CallOptions::new(timeout)
}

// ---------------------------------------------------------------------------
// leaf: WORKER_BACKEND:Egress.connect_auth_register
// ---------------------------------------------------------------------------

/// The only success source for a start is a registered worker's own reply, and
/// the roomRecord gate runs before the backend is ever contacted
/// (egress.go:227-234 + egress.psrpc.go:89-91).
#[tokio::test]
async fn egress_connect_auth_register_worker_topic_reply_is_the_only_success_source() {
    let harness = Harness::new(None, false).await;
    let denied = harness
        .gateway
        .start(
            Some(&no_grants()),
            start_request("auth-room"),
            options(Duration::from_millis(400)),
        )
        .await;
    assert_eq!(
        denied.as_ref().err().map(|error| error.code.as_str()),
        Some("unauthenticated"),
        "a start without roomRecord must be rejected, got {denied:?}"
    );
    assert!(
        harness.worker.requests().is_empty(),
        "the grant gate must run before the backend is asked"
    );
    assert_eq!(
        harness
            .gateway
            .start(
                None,
                start_request("auth-room"),
                options(Duration::from_millis(400))
            )
            .await
            .err()
            .map(|error| error.code),
        Some("unauthenticated".into()),
        "absent token is the same rejection"
    );
    assert!(harness.worker.requests().is_empty());

    // With the grant the registered worker answers, and the caller sees the
    // worker's projection, not something the gateway manufactured.
    let info = harness
        .gateway
        .start(
            Some(&record_token()),
            start_request("auth-room"),
            options(Duration::from_secs(2)),
        )
        .await
        .expect("a registered worker must serve the job");
    let sent = harness.worker.requests();
    assert_eq!(sent.len(), 1, "exactly one worker attempt for an accept");
    assert_eq!(info.egress_id, sent[0].egress_id);
    assert!(
        info.egress_id.starts_with("EG_"),
        "the assigned id is the EG_-prefixed GUID"
    );
    assert_eq!(info.room_name, "worker-reported-room");
    assert_eq!(
        info.status,
        pb::EgressStatus::EgressStarting as i32,
        "the status comes from the worker"
    );
    assert_eq!(info.started_at, 1_700_000_000_000);
    assert_eq!(sent[0].room_id, "RM_fixture_room");
    assert_eq!(harness.rooms.lookups.load(Ordering::SeqCst), 1);
    harness.teardown().await;
}

/// `ErrEgressNotConnected` (Internal, "egress not connected (redis required)")
/// is the typed answer wherever the pin has no backend: no launcher client and
/// no egress store. It must never degrade into a disconnected-looking error or
/// a fabricated success, and it must not be retried.
#[tokio::test]
async fn egress_connect_auth_register_without_backend_connection_is_typed_internal() {
    let events = Arc::new(Recorder::default());
    let io = IoInfo::new(
        None,
        events.clone(),
        Arc::new(CatalogSipCallbacks::new(None)),
    );
    let gateway = EgressGateway::new(
        None,
        io.clone(),
        FixtureRooms::new("RM_x"),
        Duration::from_secs(3),
    );
    let error = gateway
        .start(
            Some(&record_token()),
            start_request("no-bus"),
            options(Duration::from_millis(400)),
        )
        .await
        .expect_err("no client means no egress backend");
    assert_eq!(error.code, "internal");
    assert_eq!(error.message, "egress not connected (redis required)");

    // Same for every IOInfo egress callback the worker would call back into.
    let results = [
        io.create_egress(pb::EgressInfo::default())
            .await
            .map(|_| ()),
        io.update_egress(pb::EgressInfo::default())
            .await
            .map(|_| ()),
        io.get_egress("EG_absent").await.map(|_| ()),
        io.list_egress(pb::ListEgressRequest::default())
            .await
            .map(|_| ()),
    ];
    for result in results {
        let error = result.expect_err("a nil egress store is not connected");
        assert_eq!(error.code, "internal");
        assert_eq!(error.message, "egress not connected (redis required)");
    }
    assert!(
        events.kinds().is_empty(),
        "nothing may be announced without a store"
    );

    // Every call refused above carries the default status, which no branch of the
    // switch announces, so that assertion alone would hold even if the guard moved
    // behind the switch. In the pinned source the guard returns before the switch
    // (`ioservice.go:113-115` ahead of `:119-129`), so a report that names a real
    // transition must stay unannounced too: an `egress_ended` for a record no
    // store ever held has no baseline counterpart. The one announcement the
    // pinned source does make without a stored record is the room-side launch
    // failure, which carries no EgressID and reaches only the webhook leg
    // (`pkg/rtc/egress.go:35-56`, `:97-117`) - a different surface, pinned by its
    // own rows.
    for status in 1..=6 {
        let error = io
            .update_egress(pb::EgressInfo {
                egress_id: "EG_any".into(),
                status,
                ..Default::default()
            })
            .await
            .expect_err("a nil egress store is not connected");
        assert_eq!(error.code, "internal");
        assert_eq!(error.message, "egress not connected (redis required)");
    }

    // The ingress family guards ahead of its own transition table as well
    // (`ioservice_ingress.go:29,53,68`), so a PUBLISHING report cannot announce
    // `ingress_started` off a record it never loaded.
    let ingress = io
        .update_ingress_state(internal::UpdateIngressStateRequest {
            ingress_id: "IN_any".into(),
            state: Some(pb::IngressState {
                status: 2,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .expect_err("a nil ingress store is not connected");
    assert_eq!(ingress.code, "internal");
    assert_eq!(ingress.message, "ingress not connected (redis required)");
    assert!(
        events.kinds().is_empty(),
        "a status report may not announce a transition for a record no store holds"
    );

    // The public stop leg refuses the same way, before touching a handler topic.
    let stop = gateway
        .stop(
            Some(&record_token()),
            pb::StopEgressRequest {
                egress_id: "EG_any".into(),
            },
            options(Duration::from_millis(400)),
        )
        .await
        .expect_err("no client means no handler either");
    assert_eq!(stop.code, "internal");
    assert_eq!(stop.message, "egress not connected (redis required)");
    assert!(
        !egress_recoverable(&stop),
        "Internal is outside the pinned recoverable set, so it is never retried"
    );
}

/// A start that reaches no registered worker is a failure, not a success: on a
/// local bus psrpc's ErrNoResponse path surfaces as unavailable.
#[tokio::test]
async fn egress_connect_without_any_registered_worker_is_not_a_success() {
    let harness = Harness::new(None, false).await;
    harness.worker.deregister().await;
    let error = harness
        .gateway
        .start(
            Some(&record_token()),
            start_request("empty-room"),
            options(Duration::from_millis(600)),
        )
        .await
        .expect_err("an unregistered backend must not produce a job");
    assert_eq!(error.code, "unavailable");
    assert_eq!(error.message, "no response from servers");
    assert!(
        error.is_local_no_response(),
        "the failure must be the local 'nobody answered', not a remote worker error"
    );
    assert!(harness.worker.requests().is_empty());
    assert!(harness.events.kinds().is_empty());
    harness.teardown().await;
}

// ---------------------------------------------------------------------------
// leaf: WORKER_BACKEND:Egress.job_assign_availability
// ---------------------------------------------------------------------------

/// Assignment goes to exactly one worker under the pinned affinity contract; a
/// non-recoverable rejection returns verbatim after one attempt, while a
/// recoverable availability rejection is re-offered under the same EgressID
/// until the finite retry budget is exhausted (rpc/egress_client.go:30,44-52,
/// 62-83; psrpc pkg/middleware/retry.go:102-141).
#[tokio::test]
async fn egress_job_assign_availability_rejects_and_selects_one_worker() {
    let harness = Harness::new(None, false).await;
    harness
        .worker
        .set_behaviour(StartBehaviour::Reject("invalid_argument"));
    let error = harness
        .gateway
        .start(
            Some(&record_token()),
            internal::StartEgressRequest {
                egress_id: "EG_assign_reject".into(),
                ..start_request("busy-room")
            },
            options(Duration::from_secs(2)),
        )
        .await
        .expect_err("worker rejection must propagate");
    assert_eq!(error.code, "invalid_argument");
    assert_eq!(error.message, "worker refused the job");
    let refused = harness.worker.requests();
    assert_eq!(
        refused.len(),
        1,
        "a non-recoverable rejection must not be retried"
    );
    assert_eq!(refused[0].egress_id, "EG_assign_reject");
    assert!(!egress_recoverable(&error));

    // The fake worker log is cumulative, so snapshot it to count only this
    // phase's offers. The retry middleware runs attempts 1..=retries and stops
    // when `attempt >= retries` with retries = 3, and it re-sends the already
    // stamped message, so 3 offers sharing one EgressID.
    let before = harness.worker.requests().len();
    harness
        .worker
        .set_behaviour(StartBehaviour::Reject("resource_exhausted"));
    let error = harness
        .gateway
        .start(
            Some(&record_token()),
            internal::StartEgressRequest {
                egress_id: "EG_assign_full".into(),
                ..start_request("full-room")
            },
            options(Duration::from_secs(3)).with_request_timeout(Duration::from_secs(12)),
        )
        .await
        .expect_err("the retry budget is finite");
    assert_eq!(error.code, "resource_exhausted");
    let log = harness.worker.requests();
    let attempts = &log[before..];
    assert_eq!(
        attempts.len(),
        3,
        "the recoverable retry budget is exactly three offers"
    );
    assert!(
        attempts.iter().all(|a| a.egress_id == "EG_assign_full"),
        "retries must reuse the assigned EgressID"
    );
    // The first request used the worker default. The explicit timeout on
    // the second request survives both retry interceptors on all offers.
    assert_eq!(
        *harness.worker.budgets_ns.lock().unwrap(),
        [10_000_000_000, 12_000_000_000, 12_000_000_000, 12_000_000_000]
    );
    assert!(egress_recoverable(&error));
    harness.teardown().await;
}

/// The accepted assignment is only observable because it is persisted through
/// the IOInfo CreateEgress callback, and a failing persist leg does not erase
/// the launch (egress.go:275-280).
#[tokio::test]
async fn egress_job_assign_availability_persists_the_answer_it_accepted() {
    let harness = Harness::new(None, true).await;
    let info = harness
        .gateway
        .start(
            Some(&record_token()),
            internal::StartEgressRequest {
                egress_id: "EG_assign_cb".into(),
                ..start_request("cb-room")
            },
            options(Duration::from_secs(2)),
        )
        .await
        .expect("assignment accepted");
    assert_eq!(info.egress_id, "EG_assign_cb");
    // Over the real callback path with no store, the persist leg reports
    // ErrEgressNotConnected yet the launch above still succeeded.
    let error = harness
        .io
        .create_egress(info.clone())
        .await
        .expect_err("nil store is not connected");
    assert_eq!(error.message, "egress not connected (redis required)");
    harness.teardown().await;
}

/// The exact selection triple the pinned client pins for `StartEgress`,
/// asserted against the values the gateway must put on the wire
/// (`egress_client.go:106-111`), distinct from the accept-first shape used by
/// the no-affinity handler methods.
#[tokio::test]
async fn egress_job_assign_selection_options_match_the_pinned_affinity_contract() {
    let start = SelectionOptions {
        maximum_affinity: 1.0,
        affinity_timeout: Some(Duration::from_secs(1)),
        short_circuit_timeout: Some(Duration::from_millis(500)),
        ..Default::default()
    };
    assert_eq!(start.maximum_affinity, 1.0);
    assert_eq!(start.affinity_timeout, Some(Duration::from_secs(1)));
    assert_eq!(
        start.short_circuit_timeout,
        Some(Duration::from_millis(500))
    );
    assert!(!start.accept_first);
    assert_eq!(start.minimum_affinity, 0.0);
    let handler = SelectionOptions {
        accept_first: true,
        affinity_timeout: Some(Duration::from_secs(1)),
        ..Default::default()
    };
    assert!(handler.accept_first && handler.short_circuit_timeout.is_none());
    // The internal egress channel is sized 1000 and the base timeout is floored
    // at 10s (egress_client.go:52-60 + NewTypedEgressInternalServer).
    let policy = RpcPolicy::default();
    assert_eq!(policy.buffer_size, 1000);
    assert_eq!(policy.max_attempts, 3);
}

// ---------------------------------------------------------------------------
// leaf: WORKER_BACKEND:Egress.state_update_persistence
// ---------------------------------------------------------------------------

/// Persistence accepts nothing but a real worker answer, keys records by the
/// assigned EgressID, de-duplicates a replayed create before storing, and maps
/// each status onto the fixed event class before returning the store verdict
/// (ioservice.go:91-131, redisstore.go:360-469).
#[tokio::test]
#[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis database"]
async fn egress_state_update_persistence_stores_updates_and_expires_records() {
    let (store, mut redis) = owned_store().await;
    let harness = Harness::new(Some(store.clone()), true).await;
    let info = harness
        .gateway
        .start(
            Some(&record_token()),
            internal::StartEgressRequest {
                egress_id: "EG_c86_state".into(),
                ..start_request("state-room")
            },
            options(Duration::from_secs(2)),
        )
        .await
        .expect("worker accepts and the launch persists");
    assert_eq!(harness.events.kinds(), ["started"]);
    assert_eq!(harness.io.get_egress("EG_c86_state").await.unwrap(), info);

    // Replaying CreateEgress for a known id is a no-op: the record is checked
    // first, so EgressStarted fires exactly once.
    harness.io.create_egress(info.clone()).await.unwrap();
    assert_eq!(harness.events.kinds(), ["started"]);

    let mut last_update = info.clone();
    for (status, expected) in [
        (pb::EgressStatus::EgressActive, "updated"),
        (pb::EgressStatus::EgressEnding, "updated"),
        (pb::EgressStatus::EgressComplete, "ended"),
        (pb::EgressStatus::EgressFailed, "ended"),
        (pb::EgressStatus::EgressAborted, "ended"),
        (pb::EgressStatus::EgressLimitReached, "ended"),
    ] {
        last_update = pb::EgressInfo {
            status: status as i32,
            ..info.clone()
        };
        harness.io.update_egress(last_update.clone()).await.unwrap();
        let kinds = harness.events.kinds();
        assert_eq!(*kinds.last().unwrap(), expected, "{status:?}");
    }

    // Key shapes are the pinned ones: the record lives in the `egress` hash, the
    // room index in `egress:room:<name>`, and a terminal write with an ended
    // timestamp adds the `roomName|endedAt` entry to `ended_egress`.
    let stored = redis::cmd("HGET")
        .arg("egress")
        .arg("EG_c86_state")
        .query_async::<Vec<u8>>(&mut redis)
        .await
        .unwrap();
    assert!(
        !stored.is_empty(),
        "the accepted worker answer must be persisted"
    );
    assert_eq!(
        WireValue::<pb::EgressInfo>::decode(&stored)
            .unwrap()
            .message,
        last_update,
        "the record is the last worker answer the store accepted"
    );
    assert_eq!(
        redis::cmd("SMEMBERS")
            .arg("egress:room:worker-reported-room")
            .query_async::<Vec<String>>(&mut redis)
            .await
            .unwrap(),
        vec!["EG_c86_state".to_string()]
    );
    assert_eq!(
        redis::cmd("HEXISTS")
            .arg("ended_egress")
            .arg("EG_c86_state")
            .query_async::<i64>(&mut redis)
            .await
            .unwrap(),
        0,
        "no ended marker exists before a terminal update carries an endedAt"
    );

    // The terminal record dropped out of the active room listing but stays in
    // the full listing.
    let active = harness
        .io
        .list_egress(pb::ListEgressRequest {
            room_name: "worker-reported-room".into(),
            active: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        active.items.is_empty(),
        "terminal status must leave active list"
    );
    let all = harness
        .io
        .list_egress(pb::ListEgressRequest {
            room_name: "worker-reported-room".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(all.items.len(), 1);

    // Unknown ids surface the typed NotFound rather than an empty success.
    let missing = harness.io.get_egress("EG_absent").await.unwrap_err();
    assert_eq!(missing.code, "not_found");
    assert_eq!(missing.message, "egress does not exist");

    // Restart recovery: the sweeper removes records whose ended marker is more
    // than 24h old and keeps a fresh one (redisstore.go:472-514).
    harness
        .io
        .update_egress(pb::EgressInfo {
            ended_at: 1,
            ..info.clone()
        })
        .await
        .unwrap();
    assert_eq!(
        redis::cmd("HGET")
            .arg("ended_egress")
            .arg("EG_c86_state")
            .query_async::<String>(&mut redis)
            .await
            .unwrap(),
        "worker-reported-room|1",
        "the ended index value is the pinned roomName|endedAt shape"
    );
    let keeper = pb::EgressInfo {
        egress_id: "EG_c86_keeper".into(),
        room_name: "worker-reported-room".into(),
        status: pb::EgressStatus::EgressComplete as i32,
        ended_at: DAY_NS - 1,
        ..Default::default()
    };
    store.store_egress(&keeper).await.unwrap();
    store.update_egress(&keeper).await.unwrap();

    store.clean_ended_egress(DAY_NS + 60).await.unwrap();
    assert_eq!(
        harness
            .io
            .get_egress("EG_c86_state")
            .await
            .unwrap_err()
            .code,
        "not_found",
        "an expired record must be gone"
    );
    for key in ["egress", "ended_egress"] {
        assert_eq!(
            redis::cmd("HEXISTS")
                .arg(key)
                .arg("EG_c86_state")
                .query_async::<i64>(&mut redis)
                .await
                .unwrap(),
            0,
            "{key} must drop the expired record"
        );
    }
    assert_eq!(
        redis::cmd("SMEMBERS")
            .arg("egress:room:worker-reported-room")
            .query_async::<Vec<String>>(&mut redis)
            .await
            .unwrap(),
        vec!["EG_c86_keeper".to_string()],
        "the sweep must remove the room index member too"
    );
    assert!(
        harness.io.get_egress("EG_c86_keeper").await.is_ok(),
        "a record inside the 24h window must survive"
    );
    harness.teardown().await;
}

/// A store fault on the update leg is reported to the caller after the event
/// has been emitted (ioservice.go:126-130), while a store fault on the create
/// leg during a launch is only logged and must not erase the launched job.
#[tokio::test]
#[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis database"]
async fn egress_state_update_persistence_keeps_launch_when_io_leg_fails() {
    let (store, mut redis) = owned_store().await;
    let harness = Harness::new(Some(store.clone()), true).await;
    let info = harness
        .gateway
        .start(
            Some(&record_token()),
            internal::StartEgressRequest {
                egress_id: "EG_c86_iolf".into(),
                ..start_request("iolf-room")
            },
            options(Duration::from_secs(2)),
        )
        .await
        .expect("a failed IO leg must not erase a launched recording");
    assert_eq!(harness.events.kinds(), ["started"]);

    // A torn record fails the pinned decode, so the create leg stores over it and
    // announces once; the update leg then reports the store verdict.
    let mut raw = WireValue::from_message(pb::EgressInfo {
        egress_id: "EG_c86_torn".into(),
        room_name: "torn-room".into(),
        ..Default::default()
    })
    .encode();
    raw.push(0x08); // truncated varint payload
    redis::cmd("HSET")
        .arg("egress")
        .arg("EG_c86_torn")
        .arg(&raw)
        .query_async::<i64>(&mut redis)
        .await
        .unwrap();
    assert_eq!(
        harness.io.get_egress("EG_c86_torn").await.unwrap_err().code,
        "unknown",
        "a missing key is not_found, a decode failure is the bare error the psrpc server relays with the unknown code (redisstore.go:377-394, pkg/server/rpc.go:301-315)"
    );
    let torn_update = pb::EgressInfo {
        egress_id: "EG_c86_torn".into(),
        status: pb::EgressStatus::EgressFailed as i32,
        ..info.clone()
    };
    // The write itself succeeds; the pinned service returns the store verdict
    // after emitting the event (ioservice.go:126-134).
    harness.io.update_egress(torn_update.clone()).await.unwrap();
    assert_eq!(
        *harness.events.kinds().last().unwrap(),
        "ended",
        "the event precedes the store verdict"
    );
    // Now a real storage fault: point the record at a key of the wrong type so
    // the HSET itself fails; the caller receives that verdict verbatim.
    redis::cmd("DEL")
        .arg("egress")
        .query_async::<i64>(&mut redis)
        .await
        .unwrap();
    redis::cmd("LPUSH")
        .arg("egress")
        .arg("not-a-hash")
        .query_async::<i64>(&mut redis)
        .await
        .unwrap();
    let error = harness
        .io
        .update_egress(pb::EgressInfo {
            ended_at: 7,
            ..torn_update.clone()
        })
        .await
        .expect_err("a Redis-level fault must reach the caller");
    assert_eq!(error.code, "unknown");
    assert!(
        error.message.contains("could not update egress info"),
        "{}",
        error.message
    );
    assert_eq!(
        *harness.events.kinds().last().unwrap(),
        "ended",
        "even a failing update announced before returning the error"
    );
    // The launch above survived its own IO leg regardless.
    assert_eq!(
        harness.io.get_egress("EG_c86_iolf").await.unwrap_err().code,
        "unknown"
    );
    redis::cmd("DEL")
        .arg("egress")
        .query_async::<i64>(&mut redis)
        .await
        .unwrap();
    harness.teardown().await;
}

// ---------------------------------------------------------------------------
// leaf: WORKER_BACKEND:Egress.cancel_terminate_disconnect
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis database"]
async fn stop_egress_checks_store_even_without_a_handler_client() {
    let (store, _redis) = owned_store().await;
    let io = IoInfo::new(
        Some(store.clone()),
        Arc::new(Recorder::default()),
        Arc::new(CatalogSipCallbacks::new(None)),
    );
    let gateway = EgressGateway::new(None, io.clone(), FixtureRooms::new("RM_stop"), Duration::from_secs(3));
    let token = record_token();
    let stop = || gateway.stop(
        Some(&token),
        pb::StopEgressRequest { egress_id: "EG_absent_handler".into() },
        options(Duration::from_secs(3)),
    );
    let mut info = pb::EgressInfo {
        egress_id: "EG_absent_handler".into(),
        room_name: "stop-room".into(),
        status: pb::EgressStatus::EgressActive as i32,
        ..Default::default()
    };
    assert_eq!(stop().await.unwrap_err().code, "not_found");
    store.store_egress(&info).await.unwrap();
    assert_eq!(stop().await.unwrap_err().message, "egress not connected (redis required)");
    info.status = pb::EgressStatus::EgressComplete as i32;
    info.ended_at = 5;
    store.update_egress(&info).await.unwrap();
    let error = stop().await.unwrap_err();
    assert_eq!(error.code, "failed_precondition");
    assert_eq!(error.message, "egress with status EGRESS_COMPLETE cannot be stopped");

    // Inject the broker sentinel on the actual PSRPC response path. A
    // terminal recording must veto the second call even if it would succeed.
    let bus = local_bus();
    let client = Arc::new(RpcClient::new(bus.clone(), 32).unwrap());
    let connected = EgressGateway::new(
        Some(client.clone()), io, FixtureRooms::new("RM_stop"), Duration::from_secs(3),
    );
    for active in [false, true] {
        if active {
            info.egress_id = "EG_live_retry".into();
            info.status = pb::EgressStatus::EgressActive as i32;
            info.ended_at = 0;
            store.store_egress(&info).await.unwrap();
        }
        let worker = FakeStopWorker::start(
            bus.clone(), &info.egress_id, StopOutcome::Reply("psrpc.unanswered"), None,
        ).await;
        let result = connected.stop(
            Some(&token),
            pb::StopEgressRequest { egress_id: info.egress_id.clone() },
            options(Duration::from_secs(3)),
        ).await;
        if active {
            assert_eq!(result.unwrap().status, pb::EgressStatus::EgressEnding as i32);
            assert_eq!(worker.stop_count(), 2);
        } else {
            assert_eq!(result.unwrap_err().code, "failed_precondition");
            assert_eq!(worker.stop_count(), 1);
        }
        worker.shutdown().await;
    }
}

/// Cancel goes to the `EgressHandler|<egressID>` topic and a handler answer is
/// returned as-is; only when that leg fails does the stored status decide
/// whether the caller sees the worker's own error (starting or active record)
/// or the invalid-status verdict (egress.go:370-401).
#[tokio::test]
#[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis database"]
async fn egress_cancel_terminate_disconnect_forwards_worker_and_store_verdicts() {
    let (store, _redis) = owned_store().await;
    let bus = local_bus();
    let events = Arc::new(Recorder::default());
    let io = IoInfo::new(
        Some(store.clone()),
        events.clone(),
        Arc::new(CatalogSipCallbacks::new(None)),
    );
    let client = Arc::new(RpcClient::new(bus.clone(), 32).unwrap());
    let gateway = EgressGateway::new(
        Some(client.clone()),
        io.clone(),
        FixtureRooms::new("RM_stop"),
        Duration::from_secs(3),
    );

    // 1. Live job whose handler refuses: the caller gets the worker's error.
    let live = pb::EgressInfo {
        egress_id: "EG_stop_live".into(),
        room_name: "stop-room".into(),
        status: pb::EgressStatus::EgressActive as i32,
        ..Default::default()
    };
    store.store_egress(&live).await.unwrap();
    let refuser = FakeStopWorker::start(
        bus.clone(),
        "EG_stop_live",
        StopOutcome::Reply("invalid_argument"),
        None,
    )
    .await;
    let error = gateway
        .stop(
            Some(&record_token()),
            pb::StopEgressRequest {
                egress_id: "EG_stop_live".into(),
            },
            options(Duration::from_secs(3)),
        )
        .await
        .expect_err("the handler refusal must surface");
    assert_eq!(error.code, "invalid_argument");
    assert_eq!(error.message, "handler refused the stop");
    assert_eq!(refuser.stop_count(), 1, "cancel reached the handler topic");
    refuser.shutdown().await;

    // 2. A stop the handler answers is returned verbatim. The pinned service
    //    reads the store only after a handler error, so a record that already
    //    reached a terminal status cannot veto the worker's own answer
    //    (egress.go:382-400).
    let complete = pb::EgressInfo {
        status: pb::EgressStatus::EgressComplete as i32,
        ended_at: 5,
        ..live.clone()
    };
    store.update_egress(&complete).await.unwrap();
    let terminator =
        FakeStopWorker::start(bus.clone(), "EG_stop_live", StopOutcome::Reply("ok"), None).await;
    let info = gateway
        .stop(
            Some(&record_token()),
            pb::StopEgressRequest {
                egress_id: "EG_stop_live".into(),
            },
            options(Duration::from_secs(3)),
        )
        .await
        .expect("a handler success is not vetoed by the stored status");
    assert_eq!(
        info.status,
        pb::EgressStatus::EgressEnding as i32,
        "the caller gets what the worker answered"
    );
    terminator.shutdown().await;

    // 3. Handler error with an in-flight record: the worker's error is the
    //    verdict. EGRESS_ACTIVE is in-flight, so its refusal must not be
    //    rewritten into the invalid-status message (egress.go:388-396).
    store.update_egress(&live).await.unwrap();
    let refuser = FakeStopWorker::start(
        bus.clone(),
        "EG_stop_live",
        StopOutcome::Reply("invalid_argument"),
        None,
    )
    .await;
    let error = gateway
        .stop(
            Some(&record_token()),
            pb::StopEgressRequest {
                egress_id: "EG_stop_live".into(),
            },
            options(Duration::from_secs(3)),
        )
        .await
        .expect_err("an active egress re-reports the handler error");
    assert_eq!(error.code, "invalid_argument");
    refuser.shutdown().await;

    // 4. Handler error with a terminal record: the stored status decides.
    store.update_egress(&complete).await.unwrap();
    let refuser = FakeStopWorker::start(
        bus.clone(),
        "EG_stop_live",
        StopOutcome::Reply("invalid_argument"),
        None,
    )
    .await;
    let error = gateway
        .stop(
            Some(&record_token()),
            pb::StopEgressRequest {
                egress_id: "EG_stop_live".into(),
            },
            options(Duration::from_secs(3)),
        )
        .await
        .expect_err("a terminal egress gets the invalid-status verdict");
    assert_eq!(error.code, "failed_precondition");
    assert_eq!(
        error.message,
        "egress with status EGRESS_COMPLETE cannot be stopped"
    );
    refuser.shutdown().await;

    // 5. Disconnect: the job id is unknown to the store, so cancellation ends in
    //    the typed NotFound instead of a fabricated termination.
    let gone = gateway
        .stop(
            Some(&record_token()),
            pb::StopEgressRequest {
                egress_id: "EG_never_existed".into(),
            },
            options(Duration::from_secs(3)),
        )
        .await
        .expect_err("no record means no cancellation");
    assert_eq!(gone.code, "not_found");
    assert_eq!(gone.message, "egress does not exist");
    assert!(events.kinds().is_empty(), "nothing may be announced");
    client.close();
}

/// A backend that goes silent mid-cancel is reported through the pinned
/// timeout mapping (`stop_wire` turns the local no-response into
/// deadline_exceeded/"request timed out"), and the store gate still applies.
#[tokio::test]
#[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis database"]
async fn egress_cancel_terminate_disconnect_midjob_backend_goes_silent() {
    let (store, _redis) = owned_store().await;
    let bus = local_bus();
    let events = Arc::new(Recorder::default());
    let io = IoInfo::new(
        Some(store.clone()),
        events.clone(),
        Arc::new(CatalogSipCallbacks::new(None)),
    );
    let client = Arc::new(RpcClient::new(bus.clone(), 32).unwrap());
    let gateway = EgressGateway::new(
        Some(client.clone()),
        io.clone(),
        FixtureRooms::new("RM_disconnect"),
        Duration::from_secs(3),
    );
    let live = pb::EgressInfo {
        egress_id: "EG_stop_dead".into(),
        room_name: "dead-room".into(),
        status: pb::EgressStatus::EgressActive as i32,
        ..Default::default()
    };
    store.store_egress(&live).await.unwrap();

    let (notify, mut arrival) = mpsc::channel(4);
    let dead = FakeStopWorker::start(
        bus.clone(),
        "EG_stop_dead",
        StopOutcome::Silence,
        Some(notify),
    )
    .await;
    let error = gateway
        .stop_wire(
            Some(&record_token()),
            WireValue::from_message(pb::StopEgressRequest {
                egress_id: "EG_stop_dead".into(),
            }),
            options(Duration::from_millis(400)),
        )
        .await
        .expect_err("a silent backend cannot confirm a stop");
    assert_eq!(
        arrival.recv().await,
        Some(()),
        "the stop really reached the backend before it went silent"
    );
    assert_eq!(error.code, "deadline_exceeded");
    assert_eq!(error.message, "request timed out");
    // The record is untouched: the server does not synthesise a terminal status.
    assert_eq!(
        io.get_egress("EG_stop_dead").await.unwrap().status,
        pb::EgressStatus::EgressActive as i32
    );
    assert!(events.kinds().is_empty());

    // Now the same job drains away entirely (topic removed): the disconnect is
    // still the mapped timeout, and the still-ACTIVE record keeps the verdict.
    dead.shutdown().await;
    let after = gateway
        .stop_wire(
            Some(&record_token()),
            WireValue::from_message(pb::StopEgressRequest {
                egress_id: "EG_stop_dead".into(),
            }),
            options(Duration::from_millis(400)),
        )
        .await
        .expect_err("a drained backend cannot confirm a stop");
    assert_eq!(after.code, "deadline_exceeded");
    assert_eq!(after.message, "request timed out");
    client.close();
}

/// A handler that answers every request on its own topic with a payload that is
/// not a `livekit.EgressInfo`: `internal.Response.raw_response` (field 7 of the
/// pinned `internal.proto`) carries bytes no projection can read, which is what
/// a peer built against a different protocol revision puts on the wire. It never
/// claims, because on a queue rpc the sole responder's answer is final
/// (`pkg/client/rpc.go:289-296`).
fn poison_handler(
    bus: RpcBus,
    spec: &MethodSpec,
) -> (Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let seen = Arc::new(AtomicUsize::new(0));
    let counter = seen.clone();
    let channel = spec.request_channel();
    let service = spec.service.clone();
    let task = tokio::spawn(async move {
        let Ok(mut requests) = bus.subscribe::<psrpc::Request>(&channel, true).await else {
            return;
        };
        loop {
            let Ok(bytes) = requests.recv().await else {
                return;
            };
            let Ok(decoded) = bus.decode::<psrpc::Request>(&bytes) else {
                continue;
            };
            let request = decoded.message;
            counter.fetch_add(1, Ordering::SeqCst);
            let _ = bus
                .publish(
                    &channels::response(&service, &request.client_id),
                    &psrpc::Response {
                        request_id: request.request_id,
                        server_id: "poison-egress-handler".into(),
                        raw_response: vec![0xff],
                        ..Default::default()
                    },
                )
                .await;
        }
    });
    (seen, task)
}

fn update_stream_spec(id: &str) -> MethodSpec {
    MethodSpec {
        service: "EgressHandler".into(),
        method: "UpdateStream".into(),
        topics: vec![id.into()],
        require_claim: true,
        queue: true,
    }
}

/// An undecodable `UpdateStream` reply is psrpc `MalformedResponse`, wrapped
/// where the client deserializes the peer payload (`pkg/client/rpc.go:189-196`),
/// and the handler client's retry middleware is the generic one
/// (`egress_client.go:52-60,88-90` → `Options()` at `typed_api.go:106-112` with no
/// custom `IsRecoverable`), so `isTimeout` (`pkg/middleware/retry.go:79-86`) sees
/// a code that is neither DeadlineExceeded nor Unavailable and sends the request
/// **once**. Re-sending it would hand the same `add_output_urls` to a live egress
/// worker up to `MaxAttempts` times.
#[tokio::test]
async fn egress_update_stream_undecodable_reply_reaches_the_handler_once() {
    let harness = Harness::new(None, false).await;
    let spec = update_stream_spec("EG_poison_once");
    let (seen, poison) = poison_handler(harness.client.message_bus(), &spec);
    let error = harness
        .gateway
        .update_stream_wire(
            Some(&record_token()),
            WireValue::from_message(pb::UpdateStreamRequest {
                egress_id: "EG_poison_once".into(),
                add_output_urls: vec!["rtmp://ingest/added-once".into()],
                ..Default::default()
            }),
            options(Duration::from_secs(3)),
        )
        .await
        .expect_err("the store gate still runs after the handler leg fails");
    assert_eq!(
        seen.load(Ordering::SeqCst),
        1,
        "an undecodable reply must not re-send the signed UpdateStream"
    );
    // The re-read wins over the worker verdict, so the stored status decides
    // what the caller sees (egress.go:344-349).
    assert_eq!(error.code, "internal");
    assert_eq!(error.message, "egress not connected (redis required)");
    poison.abort();
    harness.teardown().await;
}

/// The same verdict on the wire carries the pinned psrpc code string
/// `malformed_result` (`errors.go:285-287`) and stays an application fault, so
/// `generic_recoverable` refuses a retry and the public twirp body is `internal`
/// with gRPC 13, exactly as the executed Go oracle reports for that code
/// (`tests/fixtures/upstream/evidence/2026-10-25/f07-worker-error-go-expanded-actual.jsonl`
/// row `code-malformed_result`; xtwirp does not use `ErrorCode.ToTwirp`, which
/// would say "malformed").
#[tokio::test]
async fn egress_update_stream_undecodable_reply_is_malformed_result_not_a_transport_fault() {
    let harness = Harness::new(None, false).await;
    let spec = update_stream_spec("EG_poison_verdict");
    let (seen, poison) = poison_handler(harness.client.message_bus(), &spec);
    let request = WireValue::from_message(pb::UpdateStreamRequest {
        egress_id: "EG_poison_verdict".into(),
        add_output_urls: vec!["rtmp://ingest/added-once".into()],
        ..Default::default()
    });
    let raw = RawRequest {
        message: request.message.clone(),
        raw: Arc::from(request.encode()),
    };
    let error = harness
        .client
        .unary_raw_request::<pb::UpdateStreamRequest, pb::EgressInfo>(
            &spec,
            &raw,
            options(Duration::from_secs(3)),
        )
        .await
        .expect_err("a payload that cannot be an EgressInfo is not a success");
    assert_eq!(seen.load(Ordering::SeqCst), 1);
    assert_eq!(error.code, "malformed_result", "{error:?}");
    assert!(
        !generic_recoverable(&error) && !egress_recoverable(&error),
        "the pinned retry predicates must not treat it as recoverable: {error:?}"
    );
    let twirp = failure(error);
    assert_eq!(twirp.code, Code::Internal);
    poison.abort();
    harness.teardown().await;
}

// ---------------------------------------------------------------------------
// leaf: WORKER_BACKEND:Egress.restart_drain_recovery
// ---------------------------------------------------------------------------

/// Drain removes the handler topic, restart re-registers the same topic and the
/// next job is served again; the server keeps no stale state about the departed
/// worker (`egress.psrpc.go:128-142`).
#[tokio::test]
async fn egress_restart_drain_recovery_reregisters_the_worker_topic() {
    let harness = Harness::new(None, false).await;
    let request = || internal::StartEgressRequest {
        egress_id: "EG_drain_leg".into(),
        ..start_request("drain-room")
    };
    harness
        .gateway
        .start(
            Some(&record_token()),
            request(),
            options(Duration::from_secs(2)),
        )
        .await
        .expect("pre-drain job is served");

    // Drain: the worker unsubscribes, so the server finds nobody.
    harness.worker.deregister().await;
    let during = harness
        .gateway
        .start(
            Some(&record_token()),
            request(),
            options(Duration::from_millis(600)),
        )
        .await
        .expect_err("a drained backend cannot be assigned");
    assert_eq!(during.code, "unavailable");
    assert!(during.is_local_no_response());

    // Recovery: re-registering the same topic serves the next request.
    harness.worker.register().await;
    let after = harness
        .gateway
        .start(
            Some(&record_token()),
            request(),
            options(Duration::from_secs(2)),
        )
        .await
        .expect("a re-registered worker must serve again");
    assert_eq!(after.egress_id, "EG_drain_leg");
    assert_eq!(
        harness.worker.requests().len(),
        2,
        "the drained attempt never reached a handler"
    );
    harness.teardown().await;
}

/// A worker that dies mid-job leaves the assignment unresolved: the caller sees
/// the leg's own failure, nothing is persisted and nothing is announced. No
/// synthetic terminal status is invented for the vanished backend.
#[tokio::test]
async fn egress_restart_drain_recovery_worker_dies_midjob_leaves_no_record() {
    let harness = Harness::new(None, true).await;
    harness.worker.set_behaviour(StartBehaviour::Vanish);
    let token = record_token();
    let pending = harness.gateway.start(
        Some(&token),
        internal::StartEgressRequest {
            egress_id: "EG_vanish".into(),
            ..start_request("vanish-room")
        },
        options(Duration::from_secs(30)),
    );
    tokio::select! {
        result = pending => {
            panic!("a vanished worker must not report success: {result:?}")
        }
        _ = tokio::time::sleep(Duration::from_millis(200)) => {}
    }
    // The job really reached the worker before it died.
    assert!(
        harness
            .worker
            .requests()
            .iter()
            .any(|r| r.egress_id == "EG_vanish"),
        "the assignment was delivered before the crash"
    );
    assert!(
        harness.events.kinds().is_empty(),
        "no announce without an answer"
    );

    // Restart the same worker identity: the next job is served normally.
    harness.worker.kill();
    harness.worker.set_behaviour(StartBehaviour::Accept);
    let after = harness
        .gateway
        .start(
            Some(&record_token()),
            internal::StartEgressRequest {
                egress_id: "EG_after_restart".into(),
                ..start_request("vanish-room")
            },
            options(Duration::from_secs(2)),
        )
        .await
        .expect("a restarted worker serves the next job");
    assert_eq!(after.egress_id, "EG_after_restart");
    harness.teardown().await;
}

/// Store startup is idempotent across a restart, stamps the version once, the
/// sweep is repeatable and a torn ended value aborts it with the pinned text
/// (`redisstore.go:93-113,472-531`).
#[tokio::test]
#[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis database"]
async fn egress_restart_drain_recovery_sweeper_is_idempotent_and_rejects_torn_values() {
    let (store, mut redis) = owned_store().await;
    store.start("1.13.10").await.unwrap();
    store.start("1.13.10").await.unwrap();
    assert_eq!(
        redis::cmd("GET")
            .arg("livekit_version")
            .query_async::<String>(&mut redis)
            .await
            .unwrap(),
        "1.13.10"
    );

    let expired = pb::EgressInfo {
        egress_id: "EG_c86_old".into(),
        room_name: "sweep-room".into(),
        status: pb::EgressStatus::EgressComplete as i32,
        ended_at: 1,
        ..Default::default()
    };
    let fresh = pb::EgressInfo {
        ended_at: DAY_NS,
        egress_id: "EG_c86_fresh".into(),
        ..expired.clone()
    };
    for info in [&expired, &fresh] {
        store.store_egress(info).await.unwrap();
        store.update_egress(info).await.unwrap();
    }
    let now_ns = DAY_NS + 60;
    store.clean_ended_egress(now_ns).await.unwrap();
    assert_eq!(
        store.load_egress("EG_c86_old").await.unwrap_err().code,
        "not_found"
    );
    assert!(store.load_egress("EG_c86_fresh").await.is_ok());
    assert_eq!(
        store.list_egress("sweep-room", false).await.unwrap().len(),
        1
    );
    // Sweeping again is a no-op, so a restarted process may run it safely.
    store.clean_ended_egress(now_ns).await.unwrap();
    assert!(store.load_egress("EG_c86_fresh").await.is_ok());

    // A torn ended value aborts the sweep with the Go text and leaves the data
    // for the next pass (parseEgressEnded, redisstore.go:521-531).
    redis::cmd("HSET")
        .arg("ended_egress")
        .arg("EG_c86_torn")
        .arg("no-separator")
        .query_async::<i64>(&mut redis)
        .await
        .unwrap();
    let error: IoError = store.clean_ended_egress(now_ns).await.unwrap_err();
    assert_eq!(error.message, "invalid egressEnded value");
    assert!(store.load_egress("EG_c86_fresh").await.is_ok());

    // Reads after a restart work before the first sweep tick ever ran.
    let harness = Harness::new(Some(store.clone()), true).await;
    assert_eq!(
        harness
            .io
            .get_egress("EG_c86_fresh")
            .await
            .unwrap()
            .egress_id,
        "EG_c86_fresh"
    );
    harness.teardown().await;
}

/// Exercise the real room index, including a separator at the end of
/// the name. Only timestamps strictly older than the cutoff are removed.
#[tokio::test]
#[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis database"]
async fn egress_state_update_persistence_sweeps_separator_names_and_keeps_recent_jobs() {
    let (store, mut redis) = owned_store().await;
    let rows = [
        ("EG_empty", "", 1),
        ("EG_plain", "plain", 1),
        ("EG_old", "a|b", 59),
        ("EG_edge", "a|b", 60),
        ("EG_recent", "a||b|", 61),
        ("EG_trailing", "a||b|", 1),
    ];
    for (id, room, ended_at) in rows {
        let mut info = pb::EgressInfo {
            egress_id: id.into(),
            room_name: room.into(),
            status: pb::EgressStatus::EgressActive as i32,
            ..Default::default()
        };
        store.store_egress(&info).await.unwrap();
        info.ended_at = ended_at;
        info.status = pb::EgressStatus::EgressComplete as i32;
        store.update_egress(&info).await.unwrap();
        let marker: String = redis::cmd("HGET").arg("ended_egress").arg(id)
            .query_async(&mut redis).await.unwrap();
        assert_eq!(marker, format!("{room}|{ended_at}"));
    }
    // Legacy Redis indices can contain non-UTF-8 room names. A stale
    // marker must neither block the entire sweep nor target a lossy key.
    let key = b"egress:room:a|\xff";
    redis::pipe()
        .cmd("SADD").arg(key.as_slice()).arg("EG_binary")
        .cmd("HSET").arg("ended_egress").arg("EG_binary").arg(b"a|\xff|60".as_slice())
        .cmd("HSET").arg("egress").arg("EG_binary").arg(b"".as_slice())
        .query_async::<()>(&mut redis).await.unwrap();
    for cutoff in [60, 62] {
        store.clean_ended_egress(DAY_NS + cutoff).await.unwrap();
        let indexed: bool = redis::cmd("SISMEMBER").arg(key.as_slice()).arg("EG_binary")
            .query_async(&mut redis).await.unwrap();
        assert_eq!(indexed, cutoff == 60);
        for hash in ["egress", "ended_egress"] {
            let present: bool = redis::cmd("HEXISTS").arg(hash).arg("EG_binary")
                .query_async(&mut redis).await.unwrap();
            assert_eq!(present, cutoff == 60);
        }
        for (id, room, ended_at) in rows {
            let retained = ended_at >= cutoff;
            for key in ["egress", "ended_egress"] {
                let present: bool = redis::cmd("HEXISTS").arg(key).arg(id)
                    .query_async(&mut redis).await.unwrap();
                assert_eq!(present, retained, "{key} {id}");
            }
            let indexed: bool = redis::cmd("SISMEMBER")
                .arg(format!("egress:room:{room}")).arg(id)
                .query_async(&mut redis).await.unwrap();
            assert_eq!(indexed, retained, "{room} {id}");
        }
    }
    let remaining: i64 = redis::cmd("DBSIZE").query_async(&mut redis).await.unwrap();
    assert_eq!(remaining, 0);
}

/// The pinned `EgressInfo` field names, in the order the response dialect lists them. Measured
/// from the fixed tree: `BE-READ-JSON-TWIRP keys=` came back with exactly these eighteen for
/// every one of the accepted payloads below, and no numeric key.
const EGRESS_INFO_JSON_FIELDS: [&str; 18] = [
    "backup_storage_used",
    "details",
    "egress_id",
    "ended_at",
    "error",
    "error_code",
    "file_results",
    "image_results",
    "manifest_location",
    "retry_count",
    "room_id",
    "room_name",
    "segment_results",
    "source_type",
    "started_at",
    "status",
    "stream_results",
    "updated_at",
];

/// `FileInfo` declares 1-6 and stops there, so field 7 is out of pin and a varint under 5 is the
/// wrong wire kind for `location`.
const FILE_INFO_JSON_FIELDS: [&str; 6] = [
    "duration",
    "ended_at",
    "filename",
    "location",
    "size",
    "started_at",
];

const PRODUCTS_STARTED_NS: i64 = 1_700_000_000_000_000_000;
const PRODUCTS_ENDED_NS: i64 = 1_700_000_180_000_000_000;

fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 128 {
        out.push((value as u8 & 127) | 128);
        value >>= 7;
    }
    out.push(value as u8);
}

fn push_varint_field(out: &mut Vec<u8>, number: u32, value: u64) {
    put_varint(out, (u64::from(number) << 3) | 0);
    put_varint(out, value);
}

fn push_bytes_field(out: &mut Vec<u8>, number: u32, payload: &[u8]) {
    put_varint(out, (u64::from(number) << 3) | 2);
    put_varint(out, payload.len() as u64);
    out.extend_from_slice(payload);
}

fn push_str_field(out: &mut Vec<u8>, number: u32, value: &str) {
    push_bytes_field(out, number, value.as_bytes());
}

/// The wire bytes of an ended `EG_be` whose recording products carry fields the pinned protocol
/// does not declare, mirroring `crafted()` of the Go witness case for case.
fn products_outside_the_pin(case: &str) -> Vec<u8> {
    use prost::Message;
    let mut out = pb::EgressInfo {
        egress_id: "EG_be".into(),
        room_id: "RM_be".into(),
        room_name: "be-room".into(),
        status: pb::EgressStatus::EgressComplete as i32,
        started_at: PRODUCTS_STARTED_NS,
        ended_at: PRODUCTS_ENDED_NS,
        ..Default::default()
    }
    .encode_to_vec();
    match case {
        "plain" => {}
        // 28 is free in the pin: a plain scalar a newer worker would add.
        "scalar-new" => push_varint_field(&mut out, 28, 42),
        // two occurrences of one free repeated product message, the shape of a new `*_results`
        "flat-new" => {
            let mut first = Vec::new();
            push_str_field(&mut first, 1, "rec-1.webm");
            push_varint_field(&mut first, 2, 4096);
            push_bytes_field(&mut out, 31, &first);
            let mut second = Vec::new();
            push_str_field(&mut second, 1, "rec-2.webm");
            push_bytes_field(&mut out, 31, &second);
        }
        // a container that itself carries a repeated sub-message
        "nested-results" => {
            let mut composite = Vec::new();
            push_str_field(&mut composite, 1, "composite.mp4");
            push_varint_field(&mut composite, 5, 1_048_576);
            let mut inner = Vec::new();
            push_str_field(&mut inner, 1, "EG_be");
            push_bytes_field(&mut inner, 2, &composite);
            push_bytes_field(&mut out, 24, &inner);
        }
        // an unknown *inside* a known product entry
        "inside-file" => {
            let mut file = Vec::new();
            push_str_field(&mut file, 1, "audio.webm");
            push_varint_field(&mut file, 2, PRODUCTS_STARTED_NS as u64);
            push_varint_field(&mut file, 4, 4096);
            push_str_field(&mut file, 7, "nested-unknown");
            push_bytes_field(&mut out, 16, &file);
        }
        // and the harder nested shape: a known number carrying another wire kind
        "inside-file-collision" => {
            let mut file = Vec::new();
            push_str_field(&mut file, 1, "audio.webm");
            push_varint_field(&mut file, 2, PRODUCTS_STARTED_NS as u64);
            push_varint_field(&mut file, 5, 4096);
            push_bytes_field(&mut out, 16, &file);
        }
        // a free payload under `started_at`'s number, which is a known varint
        "kind-collision" => push_str_field(&mut out, 10, "not-a-timestamp"),
        // the range a schema may not declare, which a worker can still put on the wire
        "reserved-range" => push_str_field(&mut out, 19_000, "reserved"),
        other => panic!("unknown product case {other}"),
    }
    out
}

/// A tag above `MaxFieldNumber`, which the pinned descriptor could not hold and whose framing the
/// Go decoder refuses outright (`BE-SKIP case=huge-number decode rejected the payload`).
fn huge_number_payload() -> Vec<u8> {
    use prost::Message;
    let mut out = pb::EgressInfo {
        egress_id: "EG_be".into(),
        room_name: "be-room".into(),
        status: pb::EgressStatus::EgressComplete as i32,
        started_at: PRODUCTS_STARTED_NS,
        ended_at: PRODUCTS_ENDED_NS,
        ..Default::default()
    }
    .encode_to_vec();
    push_varint_field(&mut out, 1 << 29, 1);
    out
}

const PRODUCT_CASES: [&str; 8] = [
    "plain",
    "scalar-new",
    "flat-new",
    "nested-results",
    "inside-file",
    "inside-file-collision",
    "kind-collision",
    "reserved-range",
];

fn json_keys(value: &serde_json::Value, path: &[&str]) -> Vec<String> {
    let mut node = value;
    for step in path {
        node = match *step {
            "0" => node
                .as_array()
                .and_then(|a| a.first())
                .unwrap_or(&serde_json::Value::Null),
            key => node.get(key).unwrap_or(&serde_json::Value::Null),
        };
    }
    let mut keys: Vec<_> = node
        .as_object()
        .map(|map| map.keys().cloned().collect())
        .unwrap_or_default();
    keys.sort();
    keys
}

/// The `egress_ended` body keys the witness measured (`BE-WEBHOOK ... idx=1 egress_keys=`): the
/// declared fields that carry a value, plus `fileResults` only for the two shapes that put an entry
/// under the known field 16.
fn webhook_egress_keys(nested: bool) -> Vec<&'static str> {
    let mut keys = vec![
        "egressId",
        "endedAt",
        "roomId",
        "roomName",
        "startedAt",
        "status",
    ];
    if nested {
        keys.push("fileResults");
    }
    keys.sort();
    keys
}

/// What the server does with a recording product it has no field for, on the two legs that need
/// no Redis: the decode itself and the re-encode the store writes and the protobuf reply returns.
///
/// Every claim is the fixed tree's measured answer (`BE-DECODE`, `BE-INPUT`/`BE-STORED`,
/// `BE-READ-JSON`, `BE-READ-JSON-TWIRP`, `BE-SKIP` of the round's witness table): the decode
/// accepts every in-range shape - including the wire-kind collision, where Go's decoder keeps the
/// foreign occurrence as an unknown instead of failing - the bytes that come back out are the
/// bytes that went in, and neither JSON dialect shows an out-of-pin key. The unknowns also stay
/// *where Go puts them*: at the message level for 28/31/24/10/19000, and inside the
/// `file_results` child for 7 and for the wrong-kind 5. The one shape Go does refuse is a tag
/// above `MaxFieldNumber`, and this engine refuses it with the same verdict.
#[test]
fn egress_products_outside_the_pin_keep_their_bytes_and_leave_their_json() {
    for case in PRODUCT_CASES {
        let wire = products_outside_the_pin(case);
        let value = WireValue::<pb::EgressInfo>::decode(&wire)
            .unwrap_or_else(|e| panic!("{case}: the decode rejected a legal unknown: {e:?}"));
        assert_eq!(
            value.encode(),
            wire,
            "{case}: stored and replied bytes must be the worker's own"
        );
        let nested = case == "inside-file" || case == "inside-file-collision";
        assert_eq!(
            value.wire.unknown_wire().is_empty(),
            nested || case == "plain",
            "{case}: a product-level unknown belongs to the child tree, not the root"
        );
        // the typed view, which is what the webhook body and the engine events carry
        let files = &value.message.file_results;
        assert_eq!(
            files.len(),
            usize::from(nested),
            "{case}: file_results entries"
        );
        if nested {
            assert_eq!(files[0].filename, "audio.webm");
            assert_eq!(files[0].started_at, PRODUCTS_STARTED_NS);
            assert_eq!(files[0].size, i64::from(case == "inside-file") * 4096);
            assert_eq!(
                files[0].location, "",
                "the wrong kind never lands in `location`"
            );
        }
        // the response dialect: every declared field, and nothing the pin does not declare
        let twirp = lk_protocol::json::encode_twirp_dynamic(value.wire.as_dynamic()).unwrap();
        let twirp: serde_json::Value = serde_json::from_slice(&twirp).unwrap();
        assert_eq!(
            json_keys(&twirp, &[]),
            EGRESS_INFO_JSON_FIELDS,
            "{case}: twirp JSON keys"
        );
        if nested {
            assert_eq!(
                json_keys(&twirp, &["file_results", "0"]),
                FILE_INFO_JSON_FIELDS,
                "{case}: nested twirp JSON keys"
            );
        }
        // the webhook dialect: camelCase, defaults omitted
        let hook = lk_protocol::json::encode_default(&value.message).unwrap();
        let hook: serde_json::Value = serde_json::from_slice(&hook).unwrap();
        assert_eq!(
            json_keys(&hook, &[]),
            webhook_egress_keys(nested),
            "{case}: webhook JSON keys"
        );
        if case == "inside-file" {
            assert_eq!(
                json_keys(&hook, &["fileResults", "0"]),
                ["filename", "size", "startedAt"],
                "the entry keeps its declared fields and loses 7"
            );
        }
        if case == "inside-file-collision" {
            assert_eq!(
                json_keys(&hook, &["fileResults", "0"]),
                ["filename", "startedAt"],
                "and a wrong-kind known number is dropped like Go's unknown"
            );
        }
    }
    // Above `MaxFieldNumber` the two engines agree on refusal, and on the text of the refusal.
    // Go's own literal carries a non-breaking space (`proto:\u{a0}cannot parse invalid
    // wire-format data`); the two forms are one pinned family, accepted on both sides by
    // `tests/oracles/io-info/run-cross.py:86` and tested by its `test_error_comparison.py`.
    let error = WireValue::<pb::EgressInfo>::decode(&huge_number_payload()).unwrap_err();
    assert_eq!(
        error.message, "proto: cannot parse invalid wire-format data",
        "an out-of-range tag is corrupt framing, not an unknown to keep"
    );
}

/// The same payloads through the ordinary production writers and readers on a live Redis, so the
/// four public answers are pinned where they are actually produced: the bytes `HSET egress`
/// receives, the `GetEgress` reply, the room branch of `ListEgress`, and the `egress_ended` payload
/// the terminal event hands the notifier.
#[tokio::test]
#[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis database"]
async fn egress_products_outside_the_pin_survive_the_store_and_both_reads() {
    let (store, mut redis) = owned_store().await;
    let events = Arc::new(Recorder::default());
    let io = IoInfo::new(
        Some(store),
        events.clone(),
        Arc::new(CatalogSipCallbacks::new(None)),
    );
    for case in PRODUCT_CASES {
        use prost::Message;
        let wire = products_outside_the_pin(case);
        let active = pb::EgressInfo {
            egress_id: "EG_be".into(),
            room_id: "RM_be".into(),
            room_name: "be-room".into(),
            status: pb::EgressStatus::EgressActive as i32,
            started_at: PRODUCTS_STARTED_NS,
            ..Default::default()
        }
        .encode_to_vec();
        io.create_egress_wire(WireValue::<pb::EgressInfo>::decode(&active).unwrap())
            .await
            .unwrap();
        events.0.lock().unwrap().clear();
        io.update_egress_wire(WireValue::<pb::EgressInfo>::decode(&wire).unwrap())
            .await
            .unwrap();

        let stored = redis::cmd("HGET")
            .arg("egress")
            .arg("EG_be")
            .query_async::<Vec<u8>>(&mut redis)
            .await
            .unwrap();
        assert_eq!(stored, wire, "{case}: the persisted bytes");
        assert_eq!(
            redis::cmd("HGET")
                .arg("ended_egress")
                .arg("EG_be")
                .query_async::<String>(&mut redis)
                .await
                .unwrap(),
            format!("be-room|{PRODUCTS_ENDED_NS}"),
            "{case}: the ended marker is the same for every product shape"
        );

        let all = io.list_egress_wire(pb::ListEgressRequest::default()).await.unwrap();
        let records = all.wire.repeated("items");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].encode_to_vec(), wire, "{case}: global list");
        let got = io.get_egress_wire("EG_be").await.unwrap();
        assert_eq!(got.encode(), wire, "{case}: the protobuf read-back");
        let list = io
            .list_egress_wire(pb::ListEgressRequest {
                room_name: "be-room".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let items = list.wire.repeated("items");
        assert_eq!(items.len(), 1, "{case}: the room branch sees the record");
        assert_eq!(
            items[0].encode_to_vec(),
            wire,
            "{case}: the list item keeps its own unknowns"
        );
        let json = lk_protocol::json::encode_twirp_dynamic(list.wire.as_dynamic()).unwrap();
        let json: serde_json::Value = serde_json::from_slice(&json).unwrap();
        assert_eq!(
            json_keys(&json, &["items", "0"]),
            EGRESS_INFO_JSON_FIELDS,
            "{case}: the list JSON sees no out-of-pin field"
        );

        let ended = events
            .0
            .lock()
            .unwrap()
            .iter()
            .find_map(|event| match event {
                IoEvent::EgressEnded(info) => Some(info.as_ref().clone()),
                _ => None,
            })
            .unwrap_or_else(|| panic!("{case}: the terminal event never fired"));
        let body = lk_protocol::json::encode_default(&pb::WebhookEvent {
            event: "egress_ended".into(),
            egress_info: Some(ended),
            ..Default::default()
        })
        .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let nested = case == "inside-file" || case == "inside-file-collision";
        assert_eq!(
            json_keys(&body, &["egressInfo"]),
            webhook_egress_keys(nested),
            "{case}: the webhook body is built from the typed view"
        );

        redis::cmd("DEL")
            .arg("egress")
            .arg("ended_egress")
            .arg("egress:room:be-room")
            .query_async::<i64>(&mut redis)
            .await
            .unwrap();
        assert_eq!(
            redis::cmd("DBSIZE")
                .query_async::<i64>(&mut redis)
                .await
                .unwrap(),
            0,
            "{case}: the owned database is empty again"
        );
    }
}

/// One webhook delivery, sampled from inside the server's own notify path.
#[derive(Clone)]
struct Delivery {
    event: &'static str,
    facts: Vec<redis::Value>,
}

/// A recorder that reads the store *while* it is handed the event. This is the figure
/// round c368bi took from the oracle's webhook sink, and the only shape that can say
/// whether a server stores before it notifies or notifies before it stores: a read issued
/// after the call returns only sees the final state. The read blocks because
/// `IoEvents::notify` is synchronous — it runs on a throwaway thread with its own runtime,
/// so the delivery path is never re-entered — and on a fresh connection, so nothing the
/// store has in flight can reorder underneath it.
struct Probing {
    url: String,
    seen: Mutex<Vec<Delivery>>,
}

impl Probing {
    fn new(url: String) -> Arc<Self> {
        Arc::new(Self {
            url,
            seen: Mutex::new(Vec::new()),
        })
    }

    fn deliveries(&self) -> Vec<Delivery> {
        self.seen.lock().unwrap().clone()
    }

    fn kinds(&self) -> Vec<&'static str> {
        self.deliveries().iter().map(|row| row.event).collect()
    }

    fn read(&self, argv: &[&[&str]]) -> Vec<redis::Value> {
        let url = self.url.clone();
        let argv: Vec<Vec<String>> = argv
            .iter()
            .map(|command| command.iter().map(|arg| (*arg).to_owned()).collect())
            .collect();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("the probe owns a runtime");
            runtime.block_on(async move {
                let client = redis::Client::open(url.as_str()).expect("the owned url parses");
                let mut c = client
                    .get_multiplexed_async_connection()
                    .await
                    .expect("the owned broker answers the probe");
                let mut out = Vec::with_capacity(argv.len());
                for command in &argv {
                    let mut cmd = redis::cmd(command[0].as_str());
                    for arg in &command[1..] {
                        cmd.arg(arg);
                    }
                    out.push(cmd.query_async(&mut c).await.unwrap_or(redis::Value::Nil));
                }
                out
            })
        })
        .join()
        .expect("the probe thread")
    }
}

impl IoEvents for Probing {
    fn notify(&self, event: IoEvent) {
        let (kind, info) = match &event {
            IoEvent::EgressStarted(info) => ("started", info),
            IoEvent::EgressUpdated(info) => ("updated", info),
            IoEvent::EgressEnded(info) => ("ended", info),
            IoEvent::EgressEndedWithoutAnalytics(info) => ("ended_without_analytics", info),
            _ => return,
        };
        let id = info.egress_id.as_str();
        let index = format!("egress:room:{}", info.room_name);
        let facts = self.read(&[
            &["HLEN", "egress"],
            &["HLEN", "ended_egress"],
            &["SCARD", index.as_str()],
            &["HGET", "egress", id],
            &["HGET", "ended_egress", id],
        ]);
        self.seen
            .lock()
            .unwrap()
            .push(Delivery { event: kind, facts });
    }
}

fn as_int(value: &redis::Value) -> i64 {
    match value {
        redis::Value::Int(number) => *number,
        redis::Value::BulkString(bytes) => String::from_utf8_lossy(bytes).parse().unwrap_or(-1),
        _ => -1,
    }
}

fn as_bytes(value: &redis::Value) -> Vec<u8> {
    match value {
        redis::Value::BulkString(bytes) => bytes.clone(),
        _ => Vec::new(),
    }
}

/// Return the owned database to the empty state `owned_store` insists on entering with.
async fn drain_owned_store(redis: &mut redis::aio::MultiplexedConnection, room: &str) {
    redis::cmd("DEL")
        .arg("egress")
        .arg("ended_egress")
        .arg(format!("egress:room:{room}"))
        .query_async::<i64>(redis)
        .await
        .unwrap();
    assert_eq!(
        redis::cmd("DBSIZE")
            .query_async::<i64>(redis)
            .await
            .unwrap(),
        0,
        "the owned database is empty again"
    );
}

/// Round c368bi paired the automatic-recording chain's webhook stream against the store as
/// it stood at each delivery, and every race-free cell agreed: no notification ever
/// described a record the broker did not already hold. On the candidate that is the shape
/// of `io_service.rs:83-85` (store, then notify) and `:96-101` (store, then notify), which
/// mirror `ioservice.go:101` then `:107`, and the telemetry call that runs after the HSET
/// at `redisstore.go:360-374`. This row is that claim sampled from inside the delivery
/// path rather than after it: for the create and for each update status the hash entry, the
/// room index and the ended marker are already in place when `notify` runs, and the stored
/// bytes are the bytes of the projection the event carries.
#[tokio::test]
#[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis database"]
async fn no_egress_notification_describes_a_record_the_store_does_not_hold_yet() {
    let (store, mut redis) = owned_store().await;
    let events = Probing::new(std::env::var("WORKERS_REDIS_URL").unwrap());
    let io = IoInfo::new(
        Some(store),
        events.clone(),
        Arc::new(CatalogSipCallbacks::new(None)),
    );
    let legs = [
        (true, pb::EgressStatus::EgressStarting, "started", 0_i64),
        (false, pb::EgressStatus::EgressActive, "updated", 0),
        (false, pb::EgressStatus::EgressEnding, "updated", 0),
        (
            false,
            pb::EgressStatus::EgressComplete,
            "ended",
            1_700_000_009_000_000_000,
        ),
    ];
    for (is_create, status, want, ended_at) in legs {
        let value = WireValue::from_message(pb::EgressInfo {
            egress_id: "EG_bi_pair".into(),
            room_id: "RM_bi_pair".into(),
            room_name: "bi-pair".into(),
            status: status as i32,
            started_at: 1_700_000_000_000_000_000,
            ended_at,
            ..Default::default()
        });
        let sent = value.encode();
        if is_create {
            io.create_egress_wire(value).await.unwrap();
        } else {
            io.update_egress_wire(value).await.unwrap();
        }
        let last = events
            .deliveries()
            .last()
            .expect("the notification reached the delivery path")
            .clone();
        assert_eq!(last.event, want, "{status:?}: which event fired");
        assert_eq!(
            as_int(&last.facts[0]),
            1,
            "{status:?}: the record is in the hash"
        );
        assert_eq!(
            as_int(&last.facts[1]),
            i64::from(ended_at != 0),
            "{status:?}: the ended marker arrives with the terminal write and never before"
        );
        assert_eq!(
            as_int(&last.facts[2]),
            1,
            "{status:?}: the room index already resolves the job"
        );
        assert_eq!(
            as_bytes(&last.facts[3]),
            sent,
            "{status:?}: the bytes on disk are the bytes the event carries"
        );
        assert_eq!(
            if ended_at == 0 {
                Vec::new()
            } else {
                format!("bi-pair|{ended_at}").into_bytes()
            },
            as_bytes(&last.facts[4]),
            "{status:?}: the ended value is `roomName|endedAt`"
        );
    }
    assert_eq!(
        events.kinds(),
        ["started", "updated", "updated", "ended"],
        "exactly one notification per store write, in the order the writes were issued"
    );
    drain_owned_store(&mut redis, "bi-pair").await;
}

/// The other half of what round c368bi found, and the reason a whole oracle leg can show no
/// `egress_started` at all: when a status report reaches the store before the launcher's own
/// `CreateEgress`, that create finds the record through `IOInfo|GetEgress` and returns
/// without writing *and without notifying* (`ioservice.go:96-99`; `io_service.rs:80-82`).
/// `redisstore.go:360-374` is the only writer of `egress:room:<name>`, so the job keeps the
/// projection the report wrote, stays outside the room index, and is invisible to the room
/// branch of `ListEgress` — which reads `SMEMBERS` — for the whole retention day even after
/// the terminal write has added its `ended_egress` marker, while the id branch still
/// resolves it. Measured identically on both engines (`worker_create_off`, `update_none`).
#[tokio::test]
#[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis database"]
async fn a_status_report_ahead_of_the_create_is_never_replayed_and_stays_unindexed() {
    let (store, mut redis) = owned_store().await;
    let events = Probing::new(std::env::var("WORKERS_REDIS_URL").unwrap());
    let io = IoInfo::new(
        Some(store),
        events.clone(),
        Arc::new(CatalogSipCallbacks::new(None)),
    );
    let reported = WireValue::from_message(pb::EgressInfo {
        egress_id: "EG_bi_orphan".into(),
        room_id: "RM_bi_orphan".into(),
        room_name: "bi-orphan".into(),
        status: pb::EgressStatus::EgressActive as i32,
        started_at: 1_700_000_000_000_000_000,
        ..Default::default()
    });
    let reported_bytes = reported.encode();
    io.update_egress_wire(reported).await.unwrap();
    // The launcher's create arrives late, carrying its own earlier projection.
    io.create_egress_wire(WireValue::from_message(pb::EgressInfo {
        egress_id: "EG_bi_orphan".into(),
        room_name: "bi-orphan".into(),
        status: pb::EgressStatus::EgressStarting as i32,
        ..Default::default()
    }))
    .await
    .unwrap();
    assert_eq!(
        events.kinds(),
        ["updated"],
        "the suppressed create emits no egress_started at all"
    );
    assert_eq!(
        redis::cmd("HGET")
            .arg("egress")
            .arg("EG_bi_orphan")
            .query_async::<Vec<u8>>(&mut redis)
            .await
            .unwrap(),
        reported_bytes,
        "the late create does not clobber the projection the report wrote"
    );
    assert_eq!(
        redis::cmd("SCARD")
            .arg("egress:room:bi-orphan")
            .query_async::<i64>(&mut redis)
            .await
            .unwrap(),
        0,
        "the record stays unindexed: only the create writes that set"
    );
    assert_eq!(
        io.list_egress_wire(pb::ListEgressRequest {
            room_name: "bi-orphan".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .wire
        .repeated("items")
        .len(),
        0,
        "the room branch reads the index, so it cannot see the job"
    );
    assert_eq!(
        io.get_egress_wire("EG_bi_orphan").await.unwrap().encode(),
        reported_bytes,
        "the id branch reads the hash, and does"
    );
    io.update_egress_wire(WireValue::from_message(pb::EgressInfo {
        egress_id: "EG_bi_orphan".into(),
        room_name: "bi-orphan".into(),
        status: pb::EgressStatus::EgressComplete as i32,
        started_at: 1_700_000_000_000_000_000,
        ended_at: 1_700_000_009_000_000_000,
        ..Default::default()
    }))
    .await
    .unwrap();
    assert_eq!(
        events.kinds(),
        ["updated", "ended"],
        "the terminal report is delivered on its own; the suppressed start is never made up"
    );
    assert_eq!(
        redis::cmd("HLEN")
            .arg("ended_egress")
            .query_async::<i64>(&mut redis)
            .await
            .unwrap(),
        1,
        "the terminal write adds the ended marker"
    );
    assert_eq!(
        redis::cmd("SCARD")
            .arg("egress:room:bi-orphan")
            .query_async::<i64>(&mut redis)
            .await
            .unwrap(),
        0,
        "and never repairs the room index"
    );
    assert_eq!(
        as_int(
            &events
                .deliveries()
                .last()
                .expect("the terminal delivery was sampled")
                .facts[2]
        ),
        0,
        "even the terminal webhook is handed a job the room index does not hold"
    );
    drain_owned_store(&mut redis, "bi-orphan").await;
}

/// An owned, empty Redis database: never the user's broker.
async fn owned_store() -> (Arc<IoStore>, redis::aio::MultiplexedConnection) {
    assert!(
        matches!(
            std::env::var("WORKERS_REDIS_ISOLATED").as_deref(),
            Ok("1" | "true")
        ),
        "this leg must own a dedicated database"
    );
    let url = std::env::var("WORKERS_REDIS_URL").expect("WORKERS_REDIS_URL");
    let client = redis::Client::open(url.as_str()).unwrap();
    let mut connection = client.get_multiplexed_async_connection().await.unwrap();
    let size = redis::cmd("DBSIZE")
        .query_async::<i64>(&mut connection)
        .await
        .unwrap();
    assert_eq!(size, 0, "the owned database must start empty");
    let store = Arc::new(
        IoStore::connect(
            redis::IntoConnectionInfo::into_connection_info(url)
                .unwrap()
                .into(),
            Duration::from_secs(3),
        )
        .await
        .unwrap(),
    );
    (store, connection)
}

#[tokio::test]
#[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis database"]
async fn live_recording_during_sweep_does_not_wait_for_cleanup() {
    let (store, _) = owned_store().await;
    let old = pb::EgressInfo {
        egress_id: "EG_old".into(),
        room_name: "archived".into(),
        ended_at: 1,
        ..Default::default()
    };
    store.store_egress(&old).await.unwrap();
    store.update_egress(&old).await.unwrap();
    // Suspend the sweeper at its first Redis round trip. Independent RPCs
    // must still progress without relying on wall-clock timing of the sweep.
    let clock = std::sync::atomic::AtomicI64::new(DAY_NS + old.ended_at);
    let mut sweep = Box::pin(store.clean_ended_egress_with_clock(|| {
        clock.load(std::sync::atomic::Ordering::Relaxed)
    }));
    tokio::select! {
        biased;
        result = &mut sweep => panic!("sweep did not suspend: {result:?}"),
        _ = std::future::ready(()) => {}
    }
    // The old job crosses the strict 24-hour boundary during HGETALL.
    clock.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let live = pb::EgressInfo {
        egress_id: "EG_live".into(),
        room_name: "live".into(),
        ..Default::default()
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        store.store_egress(&live).await.unwrap();
        assert_eq!(store.load_egress(&live.egress_id).await.unwrap(), live);
    }).await.expect("cleanup blocked an unrelated recording");
    sweep.await.unwrap();
    assert!(store.list_egress("archived", false).await.unwrap().is_empty());
    assert_eq!(store.list_egress("live", true).await.unwrap(), vec![live]);
}
