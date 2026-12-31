//! Webhook notifier (impl-notes/api-auth-webhook.md §4; protocol `webhook/`
//! `ResourceURLNotifier`).
//!
//! * Static URLs each own resource FIFO queues. All extra URLs share one
//!   independent set of resource FIFOs, with URL/signing key owned by each item.
//!   All events of a room share a queue within that notifier, so
//!   per-room order is preserved and rooms are independent. One worker task per
//!   queue delivers sequentially.
//! * `max_depth` (default 200) is enforced at enqueue ("queue is full"),
//!   `max_age` (default 30 s) at dequeue ("age").
//! * Idle queues are cached for up to 5 min. Excess workers retire on drain.
//! * Dispatch and queue-depth Prometheus series are incremented at the same
//!   points as upstream (`stats.rs`).
//! * Every recorded dispatch outcome also builds a Go-shaped `WEBHOOK` analytics
//!   event (`analytics.rs`) and hands it to the intake attached with
//!   `WebhookNotifier::attach_analytics`. With nothing attached the event is
//!   dropped, which is what the pinned Go build does while its analytics client
//!   has no recorder stream dialed.
//! * Body: camelCase protojson of `WebhookEvent` (defaults omitted). Headers:
//!   `Authorization: <raw JWT>` (no `Bearer`), `content-type:
//!   application/webhook+json`, `User-Agent: LiveKit`. The JWT (5 min, `sha256`
//!   of the body) is minted when the event is dequeued and reused across retries.
//!
//! HTTPS uses the explicit RustCrypto TLS 1.3 provider with WebPKI chain,
//! validity and hostname verification, and negotiates ALPN `h2` before
//! `http/1.1` the way upstream's `ForceAttemptHTTP2` transport does, so an
//! HTTP/2-only endpoint gets the event instead of a request line it cannot parse.
//! Like that transport it also bounds the TLS handshake on every hop at 10 s
//! (`cleanhttp.go:33`), so a listener that accepts and never finishes negotiating costs one
//! handshake expiry per attempt. The exchange itself carries the same 10 s total upstream sets
//! (`REQUEST_TOTAL`), so an endpoint that accepts and never answers is cut off and retried rather than
//! waited out, which is what the pinned notifier does.
//! A chain the verifier rejects is terminal, so one event costs one connection
//! instead of five identical rejections; a handshake expiry is not, because an
//! endpoint that was slow to negotiate may answer the next attempt.

pub mod address;
pub mod analytics;
pub mod delivery;
pub mod events;
mod retry_after;
pub mod stats;

use std::collections::HashMap;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use bytes::Bytes;
use rtc_core::config::{PolicyDuration, ServerConfig, WebhookConfig};
use rtc_core::events::{EngineEvent, EventSink};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::auth::{KeyStore, TokenMinter};
use delivery::DeliveryOutcome;
use stats::{REASON_AGE, REASON_QUEUE_CLOSED, REASON_QUEUE_FULL, WebhookStats};

pub const DEFAULT_MAX_AGE: Duration = Duration::from_secs(30);
pub const DEFAULT_MAX_DEPTH: usize = 200;
/// `defaultTimeout`: idle queues are stopped after this long.
pub const QUEUE_IDLE_TIMEOUT: Duration = Duration::from_secs(5 * 60);
/// Maximum number of queues per destination retained for idle reuse.
/// Active resources are admitted independently, like Go's ResourceURLNotifier.
pub const MAX_QUEUES_PER_URL: usize = 10_000;
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// The oracle puts a total over every webhook attempt: `defaultClientTimeout` is assigned to
/// `rhc.HTTPClient.Timeout` unconditionally (`webhook/resource_url_notifier.go:46`, `:154`), and the one
/// override - `params.ClientTimeout > 0` at `:155-156` - is set by no caller in the server. The client
/// itself is `retryablehttp.NewClient()`'s `cleanhttp.DefaultPooledClient()`
/// (`go-retryablehttp@v0.7.8/client.go:442`, `cleanhttp.go:54-58`), whose transport bounds come from
/// `cleanhttp.go:23-39`, so the dial bound above is the transport's own and this is the outer bound over
/// the whole exchange: an endpoint that accepts and never answers is cut off at 10 s per attempt and
/// retried, which is the five arrivals the baseline's hung receiver reports.
pub const REQUEST_TOTAL: Option<Duration> = Some(Duration::from_secs(10));

#[derive(Debug, thiserror::Error)]
pub enum WebhookError {
    #[error("api_key is required to use webhooks")]
    MissingApiKey,
    #[error("{0}")]
    InvalidCidr(String),
    #[error("invalid webhook URL {url:?}: {reason}")]
    InvalidUrl { url: String, reason: String },
    #[error("webhook notifier must be created inside a tokio runtime")]
    NoRuntime,
    #[error("could not build webhook HTTP client: {0}")]
    Client(String),
    #[error("no secret for provided signing key")]
    UnknownSigningKey,
    #[error("no singing key or secret was provided")]
    NoSigningKey,
    #[error("notifier is closed")]
    Closed,
    #[error("queue is full")]
    QueueFull,
    /// Kept for API compatibility. Resource count no longer rejects admission.
    #[error("too many queues")]
    TooManyQueues,
    #[error("could not encode webhook event: {0}")]
    Encoding(String),
}

const OPEN: u8 = 0;
const DRAINING: u8 = 1;
const DROPPING: u8 = 2;

// The first live destination encodes the event. LazyLock drops the captured
// protobuf after encoding, leaving only the shared bytes for slower queues.
type EncodeBody = Box<dyn FnOnce() -> Result<Bytes, String> + Send + Sync>;
type QueuedBody = std::sync::LazyLock<Result<Bytes, String>, EncodeBody>;

struct Item {
    url: String,
    api_key: String,
    event: String,
    body: Arc<QueuedBody>,
    enqueued: Instant,
    /// Wall-clock enqueue time, which is what Go reports as `QueuedAt`.
    queued_at: SystemTime,
    /// Whether the queue that owns this item has a processed hook, i.e. whether its
    /// outcome reaches analytics at all. Go's `DefaultNotifier` registers the hook on
    /// its static notifiers only (`notifier.go:163-167`) and never hands it to the
    /// `extraWebhookNotifier` it builds at `:98-103`, so the extras queue delivers and
    /// counts but reports nothing.
    reports: bool,
    /// The `WebhookInfo` legs that come from the event itself, shared by every
    /// destination of one notification (`analytics::seed_info`).
    seed: Arc<lk_protocol::livekit::WebhookInfo>,
}

struct QueueEntry {
    id: u64,
    tx: mpsc::Sender<Item>,
    worker: JoinHandle<()>,
}

struct UrlQueues {
    url: String,
    queues: Mutex<HashMap<String, QueueEntry>>,
}

struct Inner {
    api_key: String,
    minter: TokenMinter,
    keys: Arc<KeyStore>,
    include: Vec<String>,
    exclude: Vec<String>,
    full_room: bool,
    /// `None` means a negative limit, so every nonnegative queue age expires.
    max_age: Option<Duration>,
    max_depth: usize,
    client: reqwest::Client,
    https_client: rtc_tls::http::HttpsClient,
    /// The policy the two clients above were built with, applied once per attempt to a
    /// destination that is an address literal (`webhook.block_private_addresses`).
    guard: address::DialGuard,
    urls: Vec<Arc<UrlQueues>>,
    extra: Arc<UrlQueues>,
    runtime: Mutex<Option<tokio::runtime::Handle>>,
    state: AtomicU8,
    next_queue_id: AtomicU64,
    dropped: AtomicU64,
    delivered: AtomicU64,
    stats: Arc<WebhookStats>,
    analytics: Arc<analytics::AnalyticsSlot>,
}

/// Engine event sink that posts LiveKit webhooks.
#[derive(Clone)]
pub struct WebhookNotifier {
    inner: Arc<Inner>,
}

/// Optional preflight for a single receiver. The notifier itself checks each
/// destination at delivery time so one invalid URL cannot block other queues.
pub fn validate_url(url: &str) -> Result<(), WebhookError> {
    let parsed = reqwest::Url::parse(url).map_err(|e| WebhookError::InvalidUrl {
        url: url.to_string(),
        reason: e.to_string(),
    })?;
    match parsed.scheme() {
        "http" | "https" => Ok(()),
        other => Err(WebhookError::InvalidUrl {
            url: url.to_string(),
            reason: format!("unsupported scheme {other:?}"),
        }),
    }
}

impl WebhookNotifier {
    pub fn from_server_config(
        config: &ServerConfig,
        keys: Arc<KeyStore>,
    ) -> Result<Self, WebhookError> {
        Self::new(
            &config.webhook,
            keys,
            config.room.enable_full_room_in_webhooks,
        )
    }

    /// Check signing and dial policy at startup. Like Go NewDefaultNotifier,
    /// leave receiver URL errors to the individual delivery attempt.
    pub fn new(
        config: &WebhookConfig,
        keys: Arc<KeyStore>,
        full_room: bool,
    ) -> Result<Self, WebhookError> {
        let mut runtime = None;
        if !config.urls.is_empty() {
            if config.api_key.is_empty() || keys.secret(&config.api_key).is_none() {
                return Err(WebhookError::MissingApiKey);
            }
            runtime =
                Some(tokio::runtime::Handle::try_current().map_err(|_| WebhookError::NoRuntime)?);
        }
        let guard = address::DialGuard::configured(
            config.block_private_addresses,
            &config.blocked_cidrs,
            &config.allowed_cidrs,
        )
        .map_err(WebhookError::InvalidCidr)?;
        let (client, https_client) = Self::attempt_clients(guard.clone())?;
        let urls = config
            .urls
            .iter()
            .map(|u| {
                Arc::new(UrlQueues {
                    url: u.clone(),
                    queues: Mutex::new(HashMap::new()),
                })
            })
            .collect();
        Ok(Self {
            inner: Arc::new(Inner {
                api_key: config.api_key.clone(),
                minter: TokenMinter::new(keys.clone()),
                keys,
                include: config.include_events.clone(),
                exclude: config.exclude_events.clone(),
                full_room,
                max_age: if config.max_age == PolicyDuration::ZERO {
                    Some(DEFAULT_MAX_AGE)
                } else {
                    config.max_age.nonnegative_to_std()
                },
                max_depth: match config.max_depth {
                    0 => DEFAULT_MAX_DEPTH,
                    depth if depth < 0 => 0,
                    // Larger limits exceed addressable queue memory before
                    // they can be reached. Stay within Tokio's permit range.
                    depth => usize::try_from(depth)
                        .unwrap_or(usize::MAX)
                        .min(tokio::sync::Semaphore::MAX_PERMITS),
                },
                client,
                https_client,
                guard,
                urls,
                // One ResourceURLNotifier for every extra destination, grouped
                // only by resource. Destination and key belong to each item.
                extra: Arc::new(UrlQueues {
                    url: String::new(),
                    queues: Mutex::new(HashMap::new()),
                }),
                runtime: Mutex::new(runtime),
                state: AtomicU8::new(OPEN),
                next_queue_id: AtomicU64::new(1),
                dropped: AtomicU64::new(0),
                delivered: AtomicU64::new(0),
                stats: Arc::new(WebhookStats::new()),
                analytics: Arc::new(analytics::AnalyticsSlot::default()),
            }),
        })
    }

    /// The two clients one delivery attempt uses, built from the two constants above and nowhere else,
    /// so `REQUEST_TOTAL` decides what the notifier actually does rather than sitting beside it: a
    /// `reqwest` client for the plain-HTTP leg and an `rtc_tls` client for HTTPS, each with the dial
    /// bound and the exchange bounded only if the policy names a total.
    ///
    /// A guard switches both clients to the shape upstream gives a transport that carries a dial
    /// control: the destination address is refused at connect time, no proxy is consulted, and a
    /// redirect is reported instead of followed (`webhook/notifier.go:87-93`,
    /// `resource_url_notifier.go:166-181`). With `DialGuard::OFF` the construction is the one this
    /// build had before the leaf existed.
    fn attempt_clients(
        guard: address::DialGuard,
    ) -> Result<(reqwest::Client, rtc_tls::http::HttpsClient), WebhookError> {
        let mut builder = reqwest::Client::builder().connect_timeout(CONNECT_TIMEOUT);
        if let Some(total) = REQUEST_TOTAL {
            builder = builder.timeout(total);
        }
        if guard.is_active() {
            builder = builder
                .dns_resolver(address::GuardedResolver(guard.clone()))
                .redirect(reqwest::redirect::Policy::none())
                .no_proxy();
        }
        let plain = builder
            .build()
            .map_err(|e| WebhookError::Client(e.to_string()))?;
        let https = match guard.dial_check() {
            Some(check) => {
                rtc_tls::http::HttpsClient::with_dial_guard(CONNECT_TIMEOUT, REQUEST_TOTAL, check)
            }
            None => rtc_tls::http::HttpsClient::with_optional_request_total(
                CONNECT_TIMEOUT,
                REQUEST_TOTAL,
            ),
        }
        .map_err(|e| WebhookError::Client(e.to_string()))?;
        Ok((plain, https))
    }

    pub fn is_enabled(&self) -> bool {
        !self.inner.urls.is_empty()
    }

    /// Routes the per-delivery `WEBHOOK` analytics events to `sink`. Upstream wires
    /// this once during injection (`pkg/service/wire.go:184`); here the notifier
    /// is built before the runtime knows its collector, so it is attached after.
    /// Until something is attached the events are discarded, which is what the
    /// pinned Go build does with no recorder stream dialed.
    pub fn attach_analytics(&self, sink: Arc<dyn analytics::AnalyticsSink>) {
        self.inner.analytics.attach(sink);
    }

    pub fn analytics_slot(&self) -> Arc<analytics::AnalyticsSlot> {
        self.inner.analytics.clone()
    }

    /// Events dropped (full queue, age, closed, signing failure, delivery failure).
    pub fn dropped_count(&self) -> u64 {
        self.inner.dropped.load(Ordering::Relaxed)
    }

    pub fn delivered_count(&self) -> u64 {
        self.inner.delivered.load(Ordering::Relaxed)
    }

    /// The node's webhook Prometheus series, shared by every queue this notifier
    /// owns. Livecloud renders it at `/metrics` even when webhooks are disabled,
    /// because Go registers both families during Prometheus init.
    pub fn stats(&self) -> Arc<WebhookStats> {
        self.inner.stats.clone()
    }

    /// Stop accepting events. `drain = true` lets every queue finish (upstream
    /// `Stop(false)`); `drain = false` returns immediately, letting active
    /// deliveries finish while discarding the backlog (`Stop(true)`).
    pub async fn stop(&self, drain: bool) {
        let target = if drain { DRAINING } else { DROPPING };
        // A later graceful shutdown must never re-enable a discarded backlog.
        self.inner.state.fetch_max(target, Ordering::SeqCst);
        let mut workers = Vec::new();
        for u in self
            .inner
            .urls
            .iter()
            .chain(std::iter::once(&self.inner.extra))
        {
            let mut map = u.queues.lock().unwrap_or_else(|e| e.into_inner());
            for (_, entry) in map.drain() {
                // Dropping the sender ends the worker after its backlog.
                drop(entry.tx);
                workers.push(entry.worker);
            }
        }
        // Dropping a JoinHandle detaches the worker. Like Go's Process,
        // an active POST can finish before the worker observes DROPPING.
        if drain {
            for w in workers {
                let _ = w.await;
            }
        }
    }
}

impl Inner {
    fn note_drop(&self, url: &str, event: &str, reason: &str) {
        self.dropped.fetch_add(1, Ordering::Relaxed);
        // `logFields` masks the destination's userinfo and query values before it reaches the
        // line (`webhook/notifier.go:249`).
        tracing::warn!(
            url = %delivery::redact_url(url),
            event,
            reason,
            "dropped webhook"
        );
    }

    /// Hands Go's `WEBHOOK` analytics event for one recorded dispatch outcome to the
    /// attached intake (`analytics.rs`).
    ///
    /// The gate is the hook, not the outcome: an item that came off the extras queue
    /// belongs to a notifier that never had one registered, so its outcome is recorded
    /// in the dispatch series and in the logs but not in analytics
    /// (`notifier.go:163-167`).
    fn report(&self, item: &Item, report: analytics::Report<'_>) {
        if !item.reports {
            return;
        }
        let now = SystemTime::now();
        self.analytics.emit(analytics::build(
            &item.seed,
            &item.url,
            item.queued_at,
            now,
            &report,
        ));
    }

    fn enqueue(
        self: &Arc<Self>,
        urlq: &Arc<UrlQueues>,
        key: &str,
        make_item: impl FnOnce() -> Item,
    ) -> Result<(), WebhookError> {
        if self.state.load(Ordering::SeqCst) != OPEN {
            // Go returns `errClosed` before it reaches a counter
            // (`resource_url_notifier.go:197-199`), so this drop has no series.
            let item = make_item();
            self.note_drop(&item.url, &item.event, "notifier is closed");
            return Err(WebhookError::Closed);
        }
        if self.max_depth == 0 {
            let item = make_item();
            self.note_drop(&item.url, &item.event, REASON_QUEUE_FULL);
            self.stats.inc_drop(REASON_QUEUE_FULL);
            self.report(&item, analytics::Report::dropped_at_enqueue());
            return Err(WebhookError::QueueFull);
        }
        let runtime = {
            let mut runtime = self.runtime.lock().unwrap_or_else(|e| e.into_inner());
            if runtime.is_none() {
                *runtime = Some(
                    tokio::runtime::Handle::try_current().map_err(|_| WebhookError::NoRuntime)?,
                );
            }
            runtime.as_ref().expect("runtime present").clone()
        };
        let mut map = urlq.queues.lock().unwrap_or_else(|e| e.into_inner());
        if self.state.load(Ordering::SeqCst) != OPEN {
            drop(map);
            let item = make_item();
            self.note_drop(&item.url, &item.event, "notifier is closed");
            return Err(WebhookError::Closed);
        }
        // Go timestamps each resourceQueue.Enqueue independently, after
        // destination lookup. Earlier destinations must not age this item.
        let item = make_item();
        // A closed channel (idle retirement racing the lookup) is replaced once.
        for _ in 0..2 {
            if !map.contains_key(key) {
                // Do not drop a new room or egress event because unrelated
                // resources have occupied the idle cache. Overflow workers
                // retire under the map lock as soon as their FIFO drains.
                let idle_timeout = if map.len() < MAX_QUEUES_PER_URL {
                    QUEUE_IDLE_TIMEOUT
                } else {
                    Duration::ZERO
                };
                let id = self.next_queue_id.fetch_add(1, Ordering::Relaxed);
                let (tx, rx) = mpsc::channel(self.max_depth);
                let worker = runtime.spawn(run_worker(
                    self.clone(),
                    urlq.clone(),
                    key.to_string(),
                    id,
                    idle_timeout,
                    rx,
                ));
                map.insert(
                    key.to_string(),
                    QueueEntry {
                        id,
                        tx,
                        worker,
                    },
                );
            }
            let tx = map.get(key).expect("queue present").tx.clone();
            match tx.try_reserve() {
                Ok(permit) => {
                    // The reservation counts this item before the worker can take it.
                    // A separate counter can lag a receive and exceed max_depth.
                    let q_len = tx.max_capacity() - tx.capacity();
                    permit.send(item);
                    drop(map);
                    self.stats.record_queue_length(q_len);
                    return Ok(());
                }
                Err(mpsc::error::TrySendError::Full(())) => {
                    // As in Go, invoke the processed hook outside the queue lock.
                    // It may synchronously notify another resource at this URL.
                    drop(map);
                    self.note_drop(&item.url, &item.event, REASON_QUEUE_FULL);
                    self.stats.inc_drop(REASON_QUEUE_FULL);
                    self.report(&item, analytics::Report::dropped_at_enqueue());
                    return Err(WebhookError::QueueFull);
                }
                Err(mpsc::error::TrySendError::Closed(())) => {
                    map.remove(key);
                }
            }
        }
        drop(map);
        self.note_drop(&item.url, &item.event, REASON_QUEUE_CLOSED);
        self.stats.inc_drop(REASON_QUEUE_CLOSED);
        self.report(&item, analytics::Report::dropped_at_enqueue());
        Err(WebhookError::Closed)
    }

    /// Idle timeout: retire the queue unless an item raced in.
    fn retire_or_take(
        &self,
        urlq: &UrlQueues,
        key: &str,
        id: u64,
        rx: &mut mpsc::Receiver<Item>,
    ) -> Option<Item> {
        let mut map = urlq.queues.lock().unwrap_or_else(|e| e.into_inner());
        if let Ok(item) = rx.try_recv() {
            return Some(item);
        }
        if map.get(key).is_some_and(|e| e.id == id) {
            map.remove(key);
        }
        None
    }

    async fn send_with(&self, queue_duration: Duration, item: Item) {
        let url = &item.url;
        // ResourceURLNotifier.Process times encoding, signing and delivery
        // together, and never serializes a dropped or expired event.
        let sent_at = SystemTime::now();
        let send_started = Instant::now();
        let prepared = QueuedBody::force(&item.body)
            .as_ref()
            .map_err(String::as_str)
            .and_then(|body| {
                self.minter
                    .webhook_token(&item.api_key, body, rtc_core::util::unix_s())
                    .map(|jwt| (body.clone(), jwt))
                    .map_err(|_| "no singing key or secret was provided")
            });
        let (body, jwt) = match prepared {
            Ok(pair) => pair,
            Err(reason) => {
                self.note_drop(url, &item.event, reason);
                self.stats.inc_send_outcome(false);
                self.report(
                    &item,
                    analytics::Report::attempted(
                        queue_duration,
                        sent_at,
                        send_started.elapsed(),
                        Some(reason),
                    ),
                );
                return;
            }
        };
        match delivery::deliver_with_https(
            &self.client,
            &self.https_client,
            url,
            &jwt,
            body,
            self.guard.clone(),
        )
        .await
        {
            DeliveryOutcome::Delivered(status) => {
                self.delivered.fetch_add(1, Ordering::Relaxed);
                self.stats.inc_send_outcome(true);
                tracing::debug!(
                    url = %delivery::redact_url(url),
                    event = %item.event,
                    status,
                    "sent webhook"
                );
                // `status` stays out of the payload: `webhookInfo` never fills
                // `http_status_code`, even though the response is in scope at its
                // call sites (`protocol/webhook/notifier.go:276-336`).
                self.report(
                    &item,
                    analytics::Report::attempted(
                        queue_duration,
                        sent_at,
                        send_started.elapsed(),
                        None,
                    ),
                );
            }
            DeliveryOutcome::Failed(reason) => {
                self.note_drop(url, &item.event, &reason);
                self.stats.inc_send_outcome(false);
                self.report(
                    &item,
                    analytics::Report::attempted(
                        queue_duration,
                        sent_at,
                        send_started.elapsed(),
                        Some(&reason),
                    ),
                );
            }
        }
    }
}

async fn run_worker(
    inner: Arc<Inner>,
    urlq: Arc<UrlQueues>,
    key: String,
    id: u64,
    idle_timeout: Duration,
    mut rx: mpsc::Receiver<Item>,
) {
    loop {
        let item = match tokio::time::timeout(idle_timeout, rx.recv()).await {
            Ok(Some(item)) => item,
            Ok(None) => return,
            Err(_) => match inner.retire_or_take(&urlq, &key, id, &mut rx) {
                Some(item) => item,
                None => return,
            },
        };
        if inner.state.load(Ordering::SeqCst) == DROPPING {
            // Go's `Stop(true)` makes the worker return without processing its
            // backlog, so an abandoned item gets no series either.
            inner.note_drop(&item.url, &item.event, "notifier is closed");
            return;
        }
        // Go reads the queue age once at the top of `Process` and reports that same
        // value on both the drop and the attempt leg (`resource_url_notifier.go:302,346`).
        let queue_duration = item.enqueued.elapsed();
        if inner.max_age.is_none_or(|max_age| queue_duration > max_age) {
            inner.note_drop(&item.url, &item.event, REASON_AGE);
            inner.stats.inc_drop(REASON_AGE);
            inner.report(&item, analytics::Report::dropped_now(queue_duration));
            continue;
        }
        inner.send_with(queue_duration, item).await;
    }
}

impl WebhookNotifier {
    /// Queue an actual adapter-owned event using the same signing, filtering,
    /// resource ordering and shutdown lifecycle as RTC room events.
    pub fn notify_webhook(&self, ev: lk_protocol::livekit::WebhookEvent) {
        if let Err(error) = self.notify_webhook_with_extras(ev, &[]) {
            tracing::warn!(%error, "failed to notify webhook");
        }
    }

    /// The fixed DefaultNotifier sends static destinations first and then extras
    /// in request order. Its independent extra notifier has an empty filter;
    /// WebhookConfig.filter_params is not read by that fixed implementation.
    /// Return the first real enqueue/key error and do not process later extras.
    pub fn notify_webhook_with_extras(
        &self,
        mut ev: lk_protocol::livekit::WebhookEvent,
        extras: &[lk_protocol::livekit::WebhookConfig],
    ) -> Result<(), WebhookError> {
        let inner = &self.inner;
        let static_allowed = events::is_allowed(&ev.event, &inner.include, &inner.exclude);
        if (!static_allowed || inner.urls.is_empty()) && extras.is_empty() {
            return Ok(());
        }
        ev.id = rtc_core::ids::new_sid("EV_");
        ev.created_at = rtc_core::util::unix_s();
        let key = events::event_key(&ev);
        let seed = Arc::new(analytics::seed_info(&ev));
        let event = ev.event.clone();
        let body = Arc::new(QueuedBody::new(Box::new(move || {
            lk_protocol::json::encode_default(&ev)
                .map(Bytes::from)
                .map_err(|error| error.to_string())
        })));
        if static_allowed {
            for urlq in &inner.urls {
                inner.enqueue(urlq, &key, || Item {
                    url: urlq.url.clone(),
                    api_key: inner.api_key.clone(),
                    event: event.clone(),
                    body: body.clone(),
                    enqueued: Instant::now(),
                    queued_at: SystemTime::now(),
                    reports: true,
                    seed: seed.clone(),
                })?;
            }
        }
        for extra in extras {
            let api_key = if extra.signing_key.is_empty() {
                &inner.api_key
            } else {
                &extra.signing_key
            };
            // Upstream resolves an explicit signing key before delegation and
            // never inspects the default key there (notifier.go:145-152). The
            // delegated notifier then checks closed before it rejects a missing
            // key or secret (resource_url_notifier.go:197 then :232).
            if !extra.signing_key.is_empty() && inner.keys.secret(api_key).is_none() {
                return Err(WebhookError::UnknownSigningKey);
            }
            if inner.state.load(Ordering::SeqCst) != OPEN {
                return Err(WebhookError::Closed);
            }
            if api_key.is_empty() || inner.keys.secret(api_key).is_none() {
                return Err(WebhookError::NoSigningKey);
            }
            // Per-request filter_params is intentionally ignored by the fixed
            // source; global filters do not leak into this independent queue.
            inner.enqueue(&inner.extra, &key, || Item {
                url: extra.url.clone(),
                api_key: api_key.clone(),
                event: event.clone(),
                body: body.clone(),
                enqueued: Instant::now(),
                queued_at: SystemTime::now(),
                // Upstream's extra-webhook notifier is built without ever
                // receiving the processed hook, so nothing on this queue reports.
                reports: false,
                seed: seed.clone(),
            })?;
        }
        Ok(())
    }
}

impl EventSink for WebhookNotifier {
    fn track_publish_requested(&self, event: rtc_core::events::TrackPublishRequestEvent) {
        if !self.inner.analytics.detached() {
            self.inner.analytics.emit(analytics::publish_request(event));
        }
    }

    fn track_published_update(&self, event: rtc_core::events::TrackSnapshotEvent) {
        if !self.inner.analytics.detached() {
            self.inner.analytics.emit(analytics::published_update(event));
        }
    }

    fn max_subscribed_quality(&self, event: rtc_core::events::MaxLayerEvent, mime: String) {
        if !self.inner.analytics.detached() {
            self.inner.analytics.emit(analytics::max_subscribed_quality(event, mime));
        }
    }

    fn participant_admitted(
        &self,
        room: &rtc_core::model::RoomInfo,
        participant: &rtc_core::model::ParticipantInfo,
        client: &rtc_core::session::ClientMeta,
        region: &str,
        node: &str,
    ) {
        if !self.inner.analytics.detached() {
            self.inner.analytics.emit(analytics::admitted(room, participant, client, region, node));
        }
    }

    fn participant_active(
        &self,
        room: &rtc_core::model::RoomInfo,
        participant: &rtc_core::model::ParticipantInfo,
        elapsed_ms: u32,
        path: &str,
    ) {
        if !self.inner.analytics.detached() {
            self.inner.analytics.emit(analytics::active(room, participant, elapsed_ms, path));
        }
    }

    fn participant_resumed(
        &self,
        room: &rtc_core::model::RoomInfo,
        participant: &rtc_core::model::ParticipantInfo,
        node: &str,
        reason: i32,
    ) {
        if !self.inner.analytics.detached() {
            self.inner.analytics.emit(analytics::resumed(room, participant, node, reason));
        }
    }

    fn subscription_event(&self, event: rtc_core::events::SubscriptionEvent) {
        if !self.inner.analytics.detached() {
            self.inner.analytics.emit(analytics::subscription_event(event));
        }
    }

    fn max_layer_changed(&self, event: rtc_core::events::MaxLayerEvent) {
        if !self.inner.analytics.detached() {
            self.inner.analytics.emit(analytics::max_layer_event(event));
        }
    }

    fn track_mute_changed(&self, event: rtc_core::events::TrackMuteEvent) {
        if !self.inner.analytics.detached() {
            self.inner.analytics.emit(analytics::track_mute_event(event));
        }
    }

    fn emit(&self, event: EngineEvent) {
        self.notify_webhook(events::to_webhook_event(&event, self.inner.full_room));
        if !self.inner.analytics.detached()
            && let Some(record) = analytics::lifecycle_event(&event)
        {
            self.inner.analytics.emit(record);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys() -> Arc<KeyStore> {
        Arc::new(KeyStore::new(vec![("key".into(), "secret".into())]))
    }

    fn cfg(urls: &[&str], api_key: &str) -> WebhookConfig {
        WebhookConfig {
            urls: urls.iter().map(|s| s.to_string()).collect(),
            api_key: api_key.into(),
            ..Default::default()
        }
    }

    #[test]
    fn construction_errors() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let _g = rt.enter();
        assert!(matches!(
            WebhookNotifier::new(&cfg(&["http://x/"], "nokey"), keys(), false),
            Err(WebhookError::MissingApiKey)
        ));
        assert!(WebhookNotifier::new(&cfg(&["https://x/"], "key"), keys(), false).is_ok());
        assert!(validate_url("ftp://x/").is_err());
        assert!(
            WebhookNotifier::new(&cfg(&["http://127.0.0.1:1/hook"], "key"), keys(), false).is_ok()
        );
        // no URLs: no key needed, no runtime needed
        assert!(WebhookNotifier::new(&cfg(&[], ""), keys(), false).is_ok());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn distinct_egress_queues_do_not_consume_each_others_depth() {
        use lk_protocol::livekit as pb;
        let mut c = cfg(&["http://127.0.0.1:1/hook"], "key");
        c.max_depth = 1;
        // Expire on dequeue so this exercises admission without any network traffic.
        c.max_age = PolicyDuration::from_nanos(-1);
        let n = WebhookNotifier::new(&c, keys(), false).unwrap();
        let event = |i| pb::WebhookEvent {
            event: "egress_started".into(),
            egress_info: Some(pb::EgressInfo {
                egress_id: format!("EG_{i}"),
                ..Default::default()
            }),
            ..Default::default()
        };
        // No worker can run until this task yields.
        for i in 0..=10_000 {
            n.notify_webhook_with_extras(event(i), &[]).unwrap();
        }
        assert!(matches!(
            n.notify_webhook_with_extras(event(10_000), &[]),
            Err(WebhookError::QueueFull)
        ));
        tokio::time::timeout(Duration::from_secs(10), async {
            while n.inner.urls[0].queues.lock().unwrap().contains_key("EG_10000") {
                tokio::task::yield_now().await;
            }
        }).await.unwrap();
        n.stop(true).await;
        assert_eq!(n.dropped_count(), 10_002);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn full_egress_queue_hook_can_enqueue_another_recording() {
        use lk_protocol::livekit as pb;

        fn started(id: &str) -> pb::WebhookEvent {
            pb::WebhookEvent {
                event: "egress_started".into(),
                egress_info: Some(pb::EgressInfo {
                    egress_id: id.into(),
                    ..Default::default()
                }),
                ..Default::default()
            }
        }

        struct Hook(std::sync::Weak<Inner>);
        impl analytics::AnalyticsSink for Hook {
            fn send_event(&self, _: pb::AnalyticsEvent) {
                let inner = self.0.upgrade().unwrap();
                // Fail promptly instead of hanging if the callback runs under the lock.
                assert!(inner.urls[0].queues.try_lock().is_ok());
                WebhookNotifier { inner }
                    .notify_webhook_with_extras(started("EG_b"), &[])
                    .unwrap();
            }
        }

        let mut c = cfg(&["http://127.0.0.1:1/hook"], "key");
        c.max_depth = 1;
        let n = WebhookNotifier::new(&c, keys(), false).unwrap();
        n.attach_analytics(Arc::new(Hook(Arc::downgrade(&n.inner))));
        n.notify_webhook_with_extras(started("EG_a"), &[]).unwrap();
        assert!(matches!(
            n.notify_webhook_with_extras(started("EG_a"), &[]),
            Err(WebhookError::QueueFull)
        ));
        assert_eq!(n.inner.urls[0].queues.lock().unwrap().len(), 2);
        n.stop(false).await;
    }

    #[test]
    fn full_queue_drops_at_enqueue() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let _g = rt.enter();
        let mut c = cfg(&["http://127.0.0.1:1/hook"], "key");
        c.max_depth = 1;
        let n = WebhookNotifier::new(&c, keys(), false).unwrap();
        let room = rtc_core::model::RoomInfo {
            turn_password: String::new(),
            sid: rtc_core::ids::RoomSid("RM_a".into()),
            name: rtc_core::ids::RoomName("r".into()),
            empty_timeout_s: 0,
            departure_timeout_s: 0,
            max_participants: 0,
            creation_time_s: 0,
            creation_time_ms: 0,
            metadata: String::new(),
            num_participants: 0,
            num_publishers: 0,
            active_recording: false,
            enabled_codecs: vec![],
            version: Default::default(),
        };
        // The worker has not run yet (current-thread runtime not driven), so the
        // first event fills the single slot and the second is dropped.
        n.emit(EngineEvent::RoomStarted { room: room.clone() });
        n.emit(EngineEvent::RoomStarted { room });
        assert_eq!(n.dropped_count(), 1);
        rt.block_on(n.stop(false));
    }
}

#[cfg(test)]
mod extra_tests {
    use super::*;
    use axum::{
        Router,
        body::Bytes as AxumBytes,
        extract::State,
        http::{HeaderMap, StatusCode, Uri},
        routing::any,
    };
    use lk_protocol::livekit as pb;
    struct Captured {
        path: String,
        headers: HeaderMap,
        body: AxumBytes,
    }
    struct Server {
        url: String,
        rx: mpsc::UnboundedReceiver<Captured>,
        task: JoinHandle<()>,
    }
    impl Drop for Server {
        fn drop(&mut self) {
            self.task.abort();
        }
    }
    async fn receive(
        State(tx): State<mpsc::UnboundedSender<Captured>>,
        uri: Uri,
        headers: HeaderMap,
        body: AxumBytes,
    ) -> StatusCode {
        tx.send(Captured {
            path: uri.path().into(),
            headers,
            body,
        })
        .unwrap();
        StatusCode::OK
    }
    async fn server() -> Server {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let app = Router::new().fallback(any(receive)).with_state(tx);
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Server {
            url: format!("http://{addr}"),
            rx,
            task,
        }
    }
    /// A sink that records the arrival and then withholds its reply, which is what a customer
    /// endpoint doing synchronous work inside the handler looks like from the notifier's side.
    async fn slow_server(hold: Duration) -> Server {
        async fn slow_receive(
            State((tx, hold)): State<(mpsc::UnboundedSender<Captured>, Duration)>,
            uri: Uri,
            headers: HeaderMap,
            body: AxumBytes,
        ) -> StatusCode {
            tx.send(Captured {
                path: uri.path().into(),
                headers,
                body,
            })
            .unwrap();
            tokio::time::sleep(hold).await;
            StatusCode::OK
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let app = Router::new()
            .fallback(any(slow_receive))
            .with_state((tx, hold));
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Server {
            url: format!("http://{addr}"),
            rx,
            task,
        }
    }
    fn keys() -> Arc<KeyStore> {
        Arc::new(KeyStore::new(vec![
            ("key".into(), "secret".into()),
            ("other".into(), "other-secret".into()),
        ]))
    }
    fn config(urls: Vec<String>, api_key: &str) -> WebhookConfig {
        WebhookConfig {
            urls,
            api_key: api_key.into(),
            ..Default::default()
        }
    }
    fn event(name: &str) -> pb::WebhookEvent {
        pb::WebhookEvent {
            event: name.into(),
            egress_info: Some(pb::EgressInfo {
                egress_id: "EG_order".into(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }
    fn extra(url: String, key: &str) -> pb::WebhookConfig {
        pb::WebhookConfig {
            url,
            signing_key: key.into(),
            ..Default::default()
        }
    }
    #[tokio::test]
    async fn invalid_static_receiver_does_not_block_signed_recording_events_or_drain() {
        let mut receiver = server().await;
        let urls = vec![
            "ftp://127.0.0.1/disabled".into(),
            "http://[bad".into(),
            format!("{}/valid", receiver.url),
        ];
        let n = WebhookNotifier::new(&config(urls, "key"), keys(), false).unwrap();
        for name in ["egress_started", "egress_ended"] {
            n.notify_webhook_with_extras(event(name), &[]).unwrap();
        }
        n.stop(true).await;
        assert_eq!(n.delivered_count(), 2);
        assert_eq!(n.dropped_count(), 4);
        for name in ["egress_started", "egress_ended"] {
            let received = receiver.rx.try_recv().unwrap();
            assert_eq!(received.path, "/valid");
            assert_eq!(verify(&received, "key", "secret")["event"], name);
        }
    }

    fn verify(capture: &Captured, issuer: &str, secret: &str) -> serde_json::Value {
        use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode};
        let token = capture
            .headers
            .get("authorization")
            .unwrap()
            .to_str()
            .unwrap();
        assert!(!token.starts_with("Bearer "));
        let claims = decode::<serde_json::Value>(
            token,
            &DecodingKey::from_secret(secret.as_bytes()),
            &Validation::new(Algorithm::HS256),
        )
        .unwrap()
        .claims;
        assert_eq!(claims["iss"], issuer);
        assert_eq!(
            claims["sha256"],
            crate::auth::minter::body_sha256(&capture.body)
        );
        assert_eq!(
            capture.headers["content-type"],
            delivery::CONTENT_TYPE_WEBHOOK
        );
        assert_eq!(capture.headers["user-agent"], "LiveKit");
        serde_json::from_slice(&capture.body).unwrap()
    }
    fn notifier_from_input(
        url: &str,
        property: &str,
        yaml_value: &str,
        env_value: Option<&str>,
        flag_value: Option<&str>,
    ) -> WebhookNotifier {
        use lk_config::{EntryAction, Env, ProgramInfo, netdetect::NetProbe, parse_with_probe};
        use std::net::IpAddr;

        struct NoNetwork;
        impl NetProbe for NoNetwork {
            fn local_addresses(&self) -> Vec<IpAddr> {
                vec![IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)]
            }
            fn external_ip(&self, _: &[String], _: bool) -> Result<IpAddr, String> {
                panic!("webhook fixture must not discover external IP")
            }
            fn sleep(&self, _: Duration) {
                panic!("webhook fixture must not retry IP discovery")
            }
        }

        let yaml = format!(
            "webhook:\n  api_key: key\n  urls: ['{url}']\n  resource_url_notifier:\n    {property}: {yaml_value}\n",
        );
        let mut args = vec![
            "livecloud".into(),
            "--dev".into(),
            "--config-body".into(),
            yaml,
        ];
        if let Some(value) = flag_value {
            args.push(format!(
                "--webhook.resource_url_notifier.{property}={value}"
            ));
        }
        let env = env_value.map_or_else(Env::default, |value| {
            let key = format!(
                "LIVEKIT_WEBHOOK_RESOURCE_URL_NOTIFIER_{}",
                property.to_ascii_uppercase()
            );
            Env::from_os_pairs([(key, value)])
        });
        let info = ProgramInfo {
            binary_name: "livecloud".into(),
            product_version: "webhook-queue-fixture".into(),
            compat_version: "1.13.10",
        };
        let action = parse_with_probe(
            args.into_iter().map(std::ffi::OsString::from).collect(),
            &env,
            &info,
            &NoNetwork,
        )
        .unwrap();
        let EntryAction::RunServer(config) = action else {
            panic!("expected server config for {property}");
        };
        WebhookNotifier::from_server_config(&config.server, keys()).unwrap()
    }

    #[tokio::test]
    async fn signed_queue_age_from_yaml_env_and_cli_controls_actual_webhook_delivery() {
        let mut receiver = server().await;
        for (name, yaml_age, env_age, flag_age, deliver) in [
            ("negative YAML", "-1ns", None, None, false),
            (
                "negative environment over YAML",
                "1h",
                Some("-1ns"),
                None,
                false,
            ),
            (
                "negative CLI over environment",
                "1h",
                Some("1h"),
                Some("-1ns"),
                false,
            ),
            ("zero uses default", "0s", None, None, true),
            ("positive maximum age", "1h", None, None, true),
        ] {
            let notifier =
                notifier_from_input(&receiver.url, "max_age", yaml_age, env_age, flag_age);
            notifier
                .notify_webhook_with_extras(event("egress_started"), &[])
                .unwrap();
            notifier.stop(true).await;
            assert_eq!(notifier.dropped_count(), u64::from(!deliver), "{name}");
            assert_eq!(notifier.delivered_count(), u64::from(deliver), "{name}");
            if deliver {
                let captured = receiver.rx.try_recv().expect("actual webhook POST");
                assert_eq!(
                    verify(&captured, "key", "secret")["event"],
                    "egress_started",
                    "{name}"
                );
            }
            assert!(
                receiver.rx.try_recv().is_err(),
                "unexpected webhook POST for {name}"
            );
        }
    }

    #[tokio::test]
    async fn signed_queue_depth_rejects_negative_yaml_env_and_cli_before_dispatch() {
        let mut receiver = server().await;
        for (name, yaml_depth, env_depth, flag_depth, deliver) in [
            ("negative YAML", "-1", None, None, false),
            (
                "negative environment over YAML",
                "1",
                Some("-1"),
                None,
                false,
            ),
            (
                "negative CLI over environment",
                "1",
                Some("1"),
                Some("-1"),
                false,
            ),
            ("zero uses default", "0", None, None, true),
            ("positive depth", "1", None, None, true),
            (
                "largest signed depth",
                "9223372036854775807",
                None,
                None,
                true,
            ),
        ] {
            let notifier = notifier_from_input(
                &receiver.url,
                "max_depth",
                yaml_depth,
                env_depth,
                flag_depth,
            );
            let queued = notifier.notify_webhook_with_extras(event("egress_started"), &[]);
            if deliver {
                queued.unwrap();
            } else {
                assert!(
                    matches!(queued, Err(WebhookError::QueueFull)),
                    "{name}: {queued:?}"
                );
            }
            notifier.stop(true).await;
            assert_eq!(notifier.dropped_count(), u64::from(!deliver), "{name}");
            assert_eq!(notifier.delivered_count(), u64::from(deliver), "{name}");
            if deliver {
                let captured = receiver.rx.try_recv().expect("actual webhook POST");
                assert_eq!(
                    verify(&captured, "key", "secret")["event"],
                    "egress_started",
                    "{name}"
                );
            }
            assert!(
                receiver.rx.try_recv().is_err(),
                "unexpected webhook POST for {name}"
            );
        }
    }

    #[tokio::test]
    async fn extras_share_one_resource_fifo_across_urls_and_each_item_keeps_its_actual_signing_key()
    {
        let mut server = server().await;
        let n = WebhookNotifier::new(&config(Vec::new(), "key"), keys(), false).unwrap();
        let extra = vec![
            extra(format!("{}/first", server.url), ""),
            extra(format!("{}/second", server.url), "other"),
        ];
        n.notify_webhook_with_extras(event("egress_started"), &extra)
            .unwrap();
        n.notify_webhook_with_extras(event("egress_ended"), &extra)
            .unwrap();
        assert_eq!(
            n.inner.extra.queues.lock().unwrap().len(),
            1,
            "destinations do not create independent maps/notifiers"
        );
        n.stop(true).await;
        let mut captured = Vec::new();
        while let Ok(c) = server.rx.try_recv() {
            captured.push(c);
        }
        assert_eq!(
            captured.iter().map(|c| c.path.as_str()).collect::<Vec<_>>(),
            ["/first", "/second", "/first", "/second"]
        );
        let first = verify(&captured[0], "key", "secret");
        let same = verify(&captured[1], "other", "other-secret");
        assert_eq!(captured[0].body, captured[1].body);
        assert_eq!(first["id"], same["id"]);
        assert_eq!(first["createdAt"], same["createdAt"]);
        let next = verify(&captured[2], "key", "secret");
        assert_ne!(first["id"], next["id"]);
        assert_eq!(next["event"], "egress_ended");
        verify(&captured[3], "other", "other-secret");
        assert_eq!(n.delivered_count(), 4);
        assert_eq!(n.dropped_count(), 0);
    }

    #[tokio::test]
    async fn room_events_of_a_recording_chain_keep_their_order_across_egress_events() {
        // The automatic-recording normal chain posts six room events and three egress
        // events to one URL, and the egress payload names the room too. `EventKey`
        // returns `EgressInfo.EgressId` before it reaches `Room.Name`
        // (`notifier.go:207-225`), so these are two queues and never one. Each queue is
        // one worker doing PopFront then a blocking send (`resource_queue.go:64-120`),
        // which is the only ordering the baseline pins: a key keeps its own enqueue
        // order however the other key interleaves.
        let mut server = server().await;
        let n =
            WebhookNotifier::new(&config(vec![server.url.clone()], "key"), keys(), false).unwrap();
        let room = |event: &str| pb::WebhookEvent {
            event: event.into(),
            room: Some(pb::Room {
                name: "chain-room".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let egress = |event: &str| pb::WebhookEvent {
            event: event.into(),
            room: room("chain-room").room,
            egress_info: Some(pb::EgressInfo {
                egress_id: "EG_order".into(),
                room_name: "chain-room".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let chain = [
            room("room_started"),
            egress("egress_started"),
            egress("egress_updated"),
            room("participant_joined"),
            room("track_published"),
            egress("egress_ended"),
            room("track_unpublished"),
            room("participant_left"),
            room("room_finished"),
        ];
        for ev in chain {
            n.notify_webhook(ev);
        }
        let mut queue_keys: Vec<_> = n.inner.urls[0]
            .queues
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        queue_keys.sort();
        assert_eq!(
            queue_keys,
            ["EG_order", "chain-room"],
            "an egress id takes its own queue even though the payload names the room"
        );
        n.stop(true).await;
        let mut delivered = Vec::new();
        while let Ok(captured) = server.rx.try_recv() {
            delivered.push(
                verify(&captured, "key", "secret")["event"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            );
        }
        let (room_seq, egress_seq): (Vec<_>, Vec<_>) = delivered
            .into_iter()
            .partition(|event| !event.starts_with("egress_"));
        assert_eq!(
            room_seq,
            [
                "room_started",
                "participant_joined",
                "track_published",
                "track_unpublished",
                "participant_left",
                "room_finished"
            ],
            "the room's queue keeps the chain order whatever the egress queue delivered between"
        );
        assert_eq!(
            egress_seq,
            ["egress_started", "egress_updated", "egress_ended"]
        );
        assert_eq!(n.delivered_count(), 9);
        assert_eq!(n.dropped_count(), 0);
    }

    #[tokio::test]
    async fn a_signed_body_carries_exactly_the_key_inventory_the_oracle_legs_signed() {
        // BN filed 46 `closeev` bodies and BP filed the key inventories of 62 auto-egress legs,
        // and the two engines agree on them leaf for leaf. That agreement is Google's seen-field
        // rule rather than any list either engine keeps, so the rule belongs on the sink that
        // signs: over the shapes those legs recorded, an audio `track_published` body carries no
        // `type`/`width`/`height`/`layers` and no `isPublisher`, the same event for a video track
        // carries them, and an `egress_ended` info keeps exactly the eight keys BP's
        // `egress_keys` column names.
        let mut server = server().await;
        let n =
            WebhookNotifier::new(&config(vec![server.url.clone()], "key"), keys(), false).unwrap();
        let audio_track = pb::TrackInfo {
            sid: "TR_audio".into(),
            r#type: lk_protocol::livekit::TrackType::Audio as i32,
            name: "synthesized-microphone".into(),
            source: lk_protocol::livekit::TrackSource::Microphone as i32,
            stream: "camera".into(),
            mime_type: "audio/opus".into(),
            mid: "1".into(),
            disable_dtx: true,
            audio_features: vec![lk_protocol::livekit::AudioTrackFeature::TfNoDtx as i32],
            backup_codec_policy: lk_protocol::livekit::BackupCodecPolicy::Simulcast as i32,
            codecs: vec![pb::SimulcastCodecInfo {
                cid: "cid-audio".into(),
                mid: "1".into(),
                mime_type: "audio/opus".into(),
                video_layer_mode: lk_protocol::livekit::video_layer::Mode::OneSpatialLayerPerStream
                    as i32,
                ..Default::default()
            }],
            version: Some(lk_protocol::livekit::TimedVersion {
                unix_micro: 1_797_069_253_050_110,
                ticks: 0,
            }),
            ..Default::default()
        };
        n.notify_webhook(pb::WebhookEvent {
            event: "track_published".into(),
            room: Some(pb::Room {
                name: "cls-del".into(),
                sid: "RM_del".into(),
                ..Default::default()
            }),
            participant: Some(pb::ParticipantInfo {
                identity: "pub-del".into(),
                sid: "PA_del".into(),
                ..Default::default()
            }),
            track: Some(audio_track.clone()),
            ..Default::default()
        });
        let mut video = audio_track.clone();
        video.sid = "TR_video".into();
        video.r#type = lk_protocol::livekit::TrackType::Video as i32;
        video.name = "synthesized-camera".into();
        video.source = lk_protocol::livekit::TrackSource::Camera as i32;
        video.mime_type = "video/VP8".into();
        video.mid = "0".into();
        video.width = 640;
        video.height = 360;
        // The oracle's layer entry is a message, so it is written; inside it only the ssrc has
        // a value, and the quality/width/height/bitrate that ride along are not.
        let layer = lk_protocol::livekit::VideoLayer {
            ssrc: 1_719_911_188,
            ..Default::default()
        };
        video.layers = vec![layer.clone()];
        video.codecs = vec![pb::SimulcastCodecInfo {
            cid: "cid-video".into(),
            mid: "0".into(),
            mime_type: "video/VP8".into(),
            video_layer_mode: lk_protocol::livekit::video_layer::Mode::OneSpatialLayerPerStream
                as i32,
            layers: vec![layer],
            ..Default::default()
        }];
        video.backup_codec_policy =
            lk_protocol::livekit::BackupCodecPolicy::PreferRegression as i32;
        n.notify_webhook(pb::WebhookEvent {
            event: "track_published".into(),
            room: Some(pb::Room {
                name: "cls-del".into(),
                sid: "RM_del".into(),
                ..Default::default()
            }),
            participant: Some(pb::ParticipantInfo {
                identity: "pub-del".into(),
                sid: "PA_del".into(),
                state: lk_protocol::livekit::participant_info::State::Active as i32,
                is_publisher: true,
                joined_at: 1_797_069_252,
                permission: Some(pb::ParticipantPermission::default()),
                ..Default::default()
            }),
            track: Some(video),
            ..Default::default()
        });
        n.notify_webhook(pb::WebhookEvent {
            event: "egress_ended".into(),
            room: Some(pb::Room {
                name: "cls-del".into(),
                sid: "RM_del".into(),
                ..Default::default()
            }),
            egress_info: Some(pb::EgressInfo {
                egress_id: "EG_inv".into(),
                room_id: "RM_del".into(),
                room_name: "cls-del".into(),
                status: lk_protocol::livekit::EgressStatus::EgressComplete as i32,
                source_type: lk_protocol::livekit::EgressSourceType::Web as i32,
                started_at: 1_797_036_619_109_253_000,
                ended_at: 1_797_036_619_363_362_000,
                file_results: vec![pb::FileInfo {
                    filename: "room_composite-EG_inv-12665772879.mp4".into(),
                    started_at: 1_797_036_619_109_253_000,
                    ended_at: 1_797_036_619_363_362_000,
                    duration: 254_140_000,
                    size: 91_744,
                    ..Default::default()
                }],
                request: Some(pb::egress_info::Request::RoomComposite(
                    pb::RoomCompositeEgressRequest {
                        room_name: "cls-del".into(),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            }),
            ..Default::default()
        });
        n.stop(true).await;
        let mut bodies = Vec::new();
        while let Ok(capture) = server.rx.try_recv() {
            bodies.push(verify(&capture, "key", "secret"));
        }
        assert_eq!(bodies.len(), 3, "one body per notify_webhook");
        // The two track bodies ride the room's queue under one `EventKey` and the egress body
        // another (`notifier.go:207-225`), so the rows are read by what they describe rather
        // than by the order they arrived in.
        let pick = |want: &dyn Fn(&serde_json::Value) -> bool| -> serde_json::Value {
            bodies
                .iter()
                .find(|b| want(b))
                .cloned()
                .unwrap_or_else(|| panic!("no body of the expected shape in {bodies:?}"))
        };
        let audio = pick(&|b| b["track"]["sid"] == "TR_audio");
        let video = pick(&|b| b["track"]["sid"] == "TR_video");
        let egress = pick(&|b| b["event"] == "egress_ended");
        let inventory = |value: &serde_json::Value| -> Vec<String> {
            let mut keys: Vec<String> = value.as_object().unwrap().keys().cloned().collect();
            keys.sort();
            keys
        };
        let field = |value: &serde_json::Value, path: &str| -> Vec<String> {
            let mut node = value;
            for part in path.split('.') {
                node = match part.parse::<usize>() {
                    Ok(i) => &node[i],
                    Err(_) => &node[part],
                };
            }
            inventory(node)
        };
        assert_eq!(
            inventory(&audio),
            ["createdAt", "event", "id", "participant", "room", "track"]
        );
        assert_eq!(field(&audio, "room"), ["name", "sid"]);
        assert_eq!(
            field(&audio, "participant"),
            ["identity", "sid"],
            "JOINING, a false `is_publisher` and an unset `permission` are all implicit, which is
             why BN's audio legs show the identity and the sid and nothing else"
        );
        assert_eq!(
            field(&audio, "track"),
            [
                "audioFeatures",
                "backupCodecPolicy",
                "codecs",
                "disableDtx",
                "mid",
                "mimeType",
                "name",
                "sid",
                "source",
                "stream",
                "version"
            ],
            "no type/width/height/layers: an audio track has nothing to say about them"
        );
        assert_eq!(
            field(&audio, "track.codecs.0"),
            ["cid", "mid", "mimeType", "videoLayerMode"]
        );
        assert_eq!(audio["track"]["backupCodecPolicy"], "SIMULCAST");
        assert_eq!(
            audio["track"]["version"],
            serde_json::json!({"unixMicro": "1797069253050110"}),
            "64-bit clocks ride as strings, which is why a clock kept as a string stays one"
        );
        assert_eq!(
            field(&video, "participant"),
            [
                "identity",
                "isPublisher",
                "joinedAt",
                "permission",
                "sid",
                "state"
            ],
        );
        assert_eq!(
            video["participant"]["permission"],
            serde_json::json!({}),
            "a present message is an active case, so an all-default permission is still `{{}}`"
        );
        assert_eq!(
            field(&video, "track"),
            [
                "audioFeatures",
                "codecs",
                "disableDtx",
                "height",
                "layers",
                "mid",
                "mimeType",
                "name",
                "sid",
                "source",
                "stream",
                "type",
                "version",
                "width"
            ],
            "the same message one notch away from the default spells its fields by name and drops
             `backupCodecPolicy`, which has fallen back to `PREFER_REGRESSION`"
        );
        assert_eq!(video["track"]["type"], "VIDEO");
        assert_eq!(video["track"]["width"], 640);
        assert_eq!(video["track"]["layers"][0]["ssrc"], 1_719_911_188);
        assert_eq!(inventory(&video["track"]["layers"][0]), ["ssrc"]);
        assert_eq!(
            inventory(&egress),
            ["createdAt", "egressInfo", "event", "id", "room"]
        );
        assert_eq!(
            field(&egress, "egressInfo"),
            [
                "egressId",
                "endedAt",
                "fileResults",
                "roomComposite",
                "roomId",
                "roomName",
                "startedAt",
                "status"
            ],
            "a web source, an empty `details`, a zero retry budget and an untouched deprecated
             `result` are absent, while the active `request` case is written even so"
        );
        assert_eq!(field(&egress, "egressInfo.roomComposite"), ["roomName"]);
        assert_eq!(
            field(&egress, "egressInfo.fileResults.0"),
            ["duration", "endedAt", "filename", "size", "startedAt"]
        );
        assert_eq!(egress["egressInfo"]["status"], "EGRESS_COMPLETE");
        assert_eq!(egress["egressInfo"]["startedAt"], "1797036619109253000");
        assert_eq!(
            egress["room"],
            serde_json::json!({"name": "cls-del", "sid": "RM_del"})
        );
        assert_eq!(n.delivered_count(), 3);
        assert_eq!(n.dropped_count(), 0);
    }

    /// Oracle run behind this row (scenario `isolation-slow` of the probe in `/tmp/c368z-go`):
    /// five events for one room, `urls = [slow5, fast]`. Every `fast` hook came back at
    /// 0.003/0.022/0.043/0.064/0.085 s with `send_duration_s: 0`, while `slow5` held its worker
    /// from 0.003 s to 5.003 s and only then dequeued the next item. One `ResourceURLNotifier`
    /// per configured URL (`notifier.go:86-96`), each with its own per-key queue and worker
    /// (`resource_url_notifier.go:236-247`, `resource_queue.go:64`), is what keeps a slow
    /// endpoint inside its own endpoint, and the retries live in that same worker
    /// (`resource_url_notifier.go:124-132`, `:330`, `:388`).
    #[tokio::test]
    async fn one_slow_endpoint_cannot_hold_the_other_configured_endpoints() {
        let mut fast = server().await;
        let slow = slow_server(Duration::from_secs(5)).await;
        let n = WebhookNotifier::new(
            &config(
                vec![format!("{}/slow", slow.url), format!("{}/fast", fast.url)],
                "key",
            ),
            keys(),
            false,
        )
        .unwrap();
        let started = Instant::now();
        for _ in 0..5 {
            n.notify_webhook(event("room_started"));
        }
        let mut seen = 0;
        while seen < 5 {
            match fast.rx.try_recv() {
                Ok(capture) => {
                    assert_eq!(capture.path, "/fast");
                    seen += 1;
                }
                Err(_) if started.elapsed() < Duration::from_secs(4) => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(_) => panic!("the fast endpoint stalled behind the slow one after {seen}"),
            }
        }
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "all five cleared while the slow endpoint was still inside its 5 s hold"
        );
        assert_eq!(n.delivered_count(), 5);
        assert_eq!(n.dropped_count(), 0);
        n.stop(true).await;
    }

    /// The one route by which one endpoint reaches another is the fan-out's own error path, and
    /// it belongs to the baseline: `DefaultNotifier.QueueNotify` returns on the first notifier
    /// error (`notifier.go:128-132`) and `ResourceURLNotifier.QueueNotify` propagates `Enqueue`
    /// verbatim (`resource_url_notifier.go:276`), so an overfull first queue ends that event for
    /// every later destination. Oracle scenario `saturation` of the probe in `/tmp/c368z-go`
    /// (`max_depth: 1`, `urls = [slow5, fast]`, three events for one resource at 300 ms spacing):
    /// the third `QueueNotify` returned `queue is full` at 0.6017 s, `slow5` recorded a drop hook
    /// at 0.6016 s with `queue_duration_s: 0` and `sent_at_zero: true`, and `fast` never saw that
    /// event -- its only two posts arrived at 0.001 s and 0.301 s. A slow endpoint costs a later
    /// endpoint nothing but the events the slow endpoint's own queue had to reject.
    #[tokio::test]
    async fn forced_stop_finishes_only_the_active_delivery() {
        let mut sink = slow_server(Duration::from_millis(200)).await;
        let c = config(vec![sink.url.clone()], "key");
        let n = WebhookNotifier::new(&c, keys(), false).unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            n.notify_webhook(event("room_started"));
            sink.rx.recv().await.unwrap();
            let worker = n.inner.urls[0]
                .queues
                .lock()
                .unwrap()
                .values()
                .next()
                .unwrap()
                .worker
                .abort_handle();
            n.notify_webhook(event("room_started"));
            n.stop(false).await;
            assert!(!worker.is_finished());
            n.stop(true).await;
            while !worker.is_finished() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(n.delivered_count(), 1);
            assert!(sink.rx.try_recv().is_err());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_full_first_endpoint_ends_the_fanout_before_the_later_endpoints() {
        let mut fast = server().await;
        let slow = slow_server(Duration::from_secs(5)).await;
        let mut c = config(
            vec![format!("{}/slow", slow.url), format!("{}/fast", fast.url)],
            "key",
        );
        c.max_depth = 1;
        let n = WebhookNotifier::new(&c, keys(), false).unwrap();
        let mut seen = Vec::new();
        for _ in 0..3 {
            // The held first attempt keeps the `slow` worker busy, so the second item is the one
            // that fills the depth-1 queue and the third has nowhere to go.
            seen.push(
                n.notify_webhook_with_extras(event("room_started"), &[])
                    .err()
                    .map(|e| e.to_string()),
            );
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        assert_eq!(
            seen,
            [None, None, Some("queue is full".into())],
            "the third event is rejected by the first endpoint's queue"
        );
        let mut paths = Vec::new();
        while let Ok(capture) = fast.rx.try_recv() {
            paths.push(capture.path);
        }
        assert_eq!(
            paths,
            ["/fast", "/fast"],
            "a later endpoint loses only the events the earlier queue rejected"
        );
        assert_eq!(n.dropped_count(), 1);
        n.stop(false).await;
    }

    #[tokio::test]
    async fn global_filter_is_independent_and_fixed_source_does_not_consume_extra_filter_params() {
        let mut server = server().await;
        let mut c = config(vec![format!("{}/global", server.url)], "key");
        c.exclude_events = vec!["egress_started".into()];
        let n = WebhookNotifier::new(&c, keys(), false).unwrap();
        let mut e = extra(format!("{}/extra", server.url), "");
        e.filter_params = Some(pb::FilterParams {
            include_events: vec!["ingress_ended".into()],
            exclude_events: Vec::new(),
        });
        n.notify_webhook_with_extras(event("egress_started"), &[e])
            .unwrap();
        n.stop(true).await;
        let delivered = server.rx.try_recv().unwrap();
        assert_eq!(delivered.path, "/extra");
        assert_eq!(
            verify(&delivered, "key", "secret")["event"],
            "egress_started"
        );
        assert!(server.rx.try_recv().is_err());
    }
    #[tokio::test]
    async fn unknown_override_stops_later_extras_without_undoing_prior_static_and_extra_items() {
        let mut server = server().await;
        let n = WebhookNotifier::new(
            &config(vec![format!("{}/global", server.url)], "key"),
            keys(),
            false,
        )
        .unwrap();
        let extras = [
            extra(format!("{}/first", server.url), "other"),
            extra(format!("{}/unknown", server.url), "unknown"),
            extra(format!("{}/never", server.url), "key"),
        ];
        let error = n
            .notify_webhook_with_extras(event("egress_started"), &extras)
            .unwrap_err();
        assert_eq!(error.to_string(), "no secret for provided signing key");
        n.stop(true).await;
        let mut captures = Vec::new();
        while let Ok(c) = server.rx.try_recv() {
            captures.push(c);
        }
        let mut paths = captures.iter().map(|c| c.path.as_str()).collect::<Vec<_>>();
        paths.sort();
        assert_eq!(paths, ["/first", "/global"]);
        assert_eq!(captures[0].body, captures[1].body);
        for c in captures {
            if c.path == "/first" {
                verify(&c, "other", "other-secret");
            } else {
                verify(&c, "key", "secret");
            }
        }
    }
    #[test]
    fn no_global_urls_can_capture_runtime_lazily_and_explicit_extra_key_without_a_default() {
        // Construct outside any Tokio runtime; no task is created yet.
        let n = WebhookNotifier::new(&config(Vec::new(), ""), keys(), false).unwrap();
        assert!(n.inner.runtime.lock().unwrap().is_none());
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut server = server().await;
            let error = n
                .notify_webhook_with_extras(
                    event("egress_started"),
                    &[extra(format!("{}/default", server.url), "")],
                )
                .unwrap_err();
            assert_eq!(error.to_string(), "no singing key or secret was provided");
            n.notify_webhook_with_extras(
                event("egress_started"),
                &[extra(format!("{}/explicit", server.url), "other")],
            )
            .unwrap();
            assert!(n.inner.runtime.lock().unwrap().is_some());
            n.stop(true).await;
            let c = server.rx.try_recv().unwrap();
            assert_eq!(c.path, "/explicit");
            verify(&c, "other", "other-secret");
            assert!(server.rx.try_recv().is_err());
        });
    }
    #[tokio::test]
    async fn forced_stop_cancels_extra_queue_and_rejects_later_default_key_items() {
        let mut server = server().await;
        let n = WebhookNotifier::new(&config(Vec::new(), "key"), keys(), false).unwrap();
        n.notify_webhook_with_extras(
            event("egress_started"),
            &[extra(format!("{}/extra", server.url), "")],
        )
        .unwrap();
        // Current-thread executor has not yielded to the delivery worker.
        n.stop(false).await;
        assert_eq!(n.delivered_count(), 0);
        assert!(server.rx.try_recv().is_err());
        assert!(n.inner.extra.queues.lock().unwrap().is_empty());
        assert!(matches!(
            n.notify_webhook_with_extras(
                event("egress_ended"),
                &[extra(format!("{}/late", server.url), "")]
            ),
            Err(WebhookError::Closed)
        ));
    }
    #[tokio::test]
    async fn extra_idle_retirement_takes_a_racing_item_before_removing_the_resource_entry() {
        let n = WebhookNotifier::new(&config(Vec::new(), "key"), keys(), false).unwrap();
        let (tx, mut rx) = mpsc::channel(2);
        let key = "EG_order";
        n.inner.extra.queues.lock().unwrap().insert(
            key.into(),
            QueueEntry {
                id: 77,
                tx,
                worker: tokio::spawn(async {}),
            },
        );
        n.notify_webhook_with_extras(
            event("egress_started"),
            &[extra("http://fixture.invalid/".into(), "key")],
        )
        .unwrap();
        let item = n
            .inner
            .retire_or_take(&n.inner.extra, key, 77, &mut rx)
            .unwrap();
        assert_eq!(item.api_key, "key");
        assert!(std::sync::LazyLock::get(&item.body).is_none());
        assert_eq!(n.inner.extra.queues.lock().unwrap().len(), 1);
        assert!(
            n.inner
                .retire_or_take(&n.inner.extra, key, 77, &mut rx)
                .is_none()
        );
        assert!(n.inner.extra.queues.lock().unwrap().is_empty());
        n.stop(true).await;
    }
}

#[cfg(test)]
mod default_key_ordering_tests {
    use super::*;
    use axum::{
        Router,
        extract::State,
        http::{HeaderMap, StatusCode, Uri},
        routing::any,
    };
    use lk_protocol::livekit as pb;

    struct Captured {
        path: String,
        authorization: String,
    }
    struct Server {
        url: String,
        rx: mpsc::UnboundedReceiver<Captured>,
        task: JoinHandle<()>,
    }
    impl Drop for Server {
        fn drop(&mut self) {
            self.task.abort();
        }
    }
    async fn capture(
        State(tx): State<mpsc::UnboundedSender<Captured>>,
        uri: Uri,
        headers: HeaderMap,
    ) -> StatusCode {
        let _ = tx.send(Captured {
            path: uri.path().into(),
            authorization: headers
                .get("authorization")
                .map(|v| v.to_str().unwrap_or_default().to_string())
                .unwrap_or_default(),
        });
        StatusCode::OK
    }
    async fn server() -> Server {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let app = Router::new().fallback(any(capture)).with_state(tx);
        let task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Server {
            url: format!("http://{addr}"),
            rx,
            task,
        }
    }

    /// Two keys with distinct secrets so the JWT issuer identifies which key
    /// actually signed a delivered extra webhook.
    fn keys() -> Arc<KeyStore> {
        Arc::new(KeyStore::new(vec![
            ("default-key".into(), "default-secret".into()),
            ("extra-key".into(), "extra-secret".into()),
        ]))
    }

    fn config(urls: Vec<String>, api_key: &str) -> WebhookConfig {
        WebhookConfig {
            urls,
            api_key: api_key.into(),
            ..Default::default()
        }
    }

    fn egress_event(name: &str) -> pb::WebhookEvent {
        pb::WebhookEvent {
            event: name.into(),
            egress_info: Some(pb::EgressInfo {
                egress_id: "EG_order".into(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn extra(url: String, signing_key: &str) -> pb::WebhookConfig {
        pb::WebhookConfig {
            url,
            signing_key: signing_key.into(),
            ..Default::default()
        }
    }

    fn claims(token: &str, secret: &str) -> serde_json::Value {
        use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode};
        decode::<serde_json::Value>(
            token,
            &DecodingKey::from_secret(secret.as_bytes()),
            &Validation::new(Algorithm::HS256),
        )
        .unwrap()
        .claims
    }

    #[tokio::test]
    async fn static_and_inherited_default_extra_items_reach_the_endpoint_signed_with_default_key() {
        let mut server = server().await;
        let static_url = format!("{}/static", server.url);
        let extra_url = format!("{}/extra", server.url);
        let n = WebhookNotifier::new(
            &config(vec![static_url.clone()], "default-key"),
            keys(),
            false,
        )
        .unwrap();
        n.notify_webhook_with_extras(
            egress_event("egress_started"),
            &[extra(extra_url.clone(), "")],
        )
        .unwrap();
        n.stop(true).await;

        let mut paths = Vec::new();
        while let Ok(c) = server.rx.try_recv() {
            paths.push(c);
        }
        assert_eq!(paths.len(), 2, "static and extra destinations both deliver");
        assert_eq!(paths[0].path, "/static");
        assert_eq!(paths[1].path, "/extra");
        for c in &paths {
            let jwt = c.authorization.as_str();
            assert!(!jwt.starts_with("Bearer "));
            // A default-key signature must verify against the default secret.
            assert_eq!(claims(jwt, "default-secret")["iss"], "default-key");
        }
        assert_eq!(n.delivered_count(), 2);
        assert_eq!(n.dropped_count(), 0);
    }

    #[tokio::test]
    async fn closed_notifier_reports_closed_before_a_missing_default_key() {
        // resource_url_notifier.go:197 returns errClosed; the key and secret
        // emptiness test at :232 is never reached, so even a notifier with no
        // usable default key says "notifier is closed" once stopped.
        let n = WebhookNotifier::new(&config(Vec::new(), ""), keys(), false).unwrap();
        n.stop(true).await;
        let error = n
            .notify_webhook_with_extras(egress_event("egress_started"), &[extra(String::new(), "")])
            .unwrap_err();
        assert_eq!(error.to_string(), "notifier is closed");
    }

    #[tokio::test]
    async fn explicit_unknown_signing_key_is_rejected_before_the_closed_check() {
        let n = WebhookNotifier::new(&config(Vec::new(), "default-key"), keys(), false).unwrap();
        n.stop(true).await;
        let error = n
            .notify_webhook_with_extras(
                egress_event("egress_started"),
                &[extra(String::new(), "unknown-key")],
            )
            .unwrap_err();
        assert_eq!(error.to_string(), "no secret for provided signing key");
    }

    #[tokio::test]
    async fn resolved_default_key_overrides_a_blank_configured_secret() {
        let mut server = server().await;
        let extra_url = format!("{}/extra", server.url);
        let blank = Arc::new(KeyStore::new(vec![
            ("default-key".into(), String::new()),
            ("override-key".into(), "override-secret".into()),
        ]));
        let n = WebhookNotifier::new(&config(Vec::new(), "default-key"), blank, false).unwrap();
        n.notify_webhook_with_extras(
            egress_event("egress_started"),
            &[extra(extra_url.clone(), "override-key")],
        )
        .unwrap();
        n.stop(true).await;

        let captured = server.rx.try_recv().expect("extra webhook POST");
        assert_eq!(captured.path, "/extra");
        assert_eq!(
            claims(&captured.authorization, "override-secret")["iss"],
            "override-key"
        );
        assert!(server.rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn empty_signing_key_never_rejects_an_unknown_explicit_key() {
        let mut server = server().await;
        let n = WebhookNotifier::new(&config(Vec::new(), "default-key"), keys(), false).unwrap();
        // The first extra inherits the default key; a later unknown explicit
        // key must still stop processing, and the inherited item stays enqueued.
        let error = n
            .notify_webhook_with_extras(
                egress_event("egress_started"),
                &[
                    extra(format!("{}/extra", server.url), ""),
                    extra(format!("{}/late", server.url), "unknown-key"),
                ],
            )
            .unwrap_err();
        assert_eq!(error.to_string(), "no secret for provided signing key");
        n.stop(true).await;
        assert_eq!(n.delivered_count(), 1);
        assert_eq!(
            server.rx.try_recv().expect("inherited item delivered").path,
            "/extra"
        );
        assert!(server.rx.try_recv().is_err());
    }
}

#[cfg(test)]
mod dispatch_metrics_tests {
    use super::*;
    use lk_protocol::livekit as pb;
    use std::io::{Read as _, Write as _};

    fn keys() -> Arc<KeyStore> {
        Arc::new(KeyStore::new(vec![("key".into(), "secret".into())]))
    }

    fn cfg(urls: &[&str]) -> WebhookConfig {
        WebhookConfig {
            urls: urls.iter().map(|u| (*u).to_owned()).collect(),
            api_key: "key".into(),
            ..Default::default()
        }
    }

    fn room_event(room: &str) -> pb::WebhookEvent {
        pb::WebhookEvent {
            event: "room_started".into(),
            room: Some(pb::Room {
                name: room.into(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    /// A sink that answers every POST with `status` and closes, with no HTTP stack
    /// of its own so the retry policy stays the only variable.
    fn sink(status: &'static str) -> String {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("sink port");
        let url = format!("http://{}/hook", listener.local_addr().expect("sink addr"));
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let mut buf = [0u8; 8192];
                let _ = stream.read(&mut buf);
                let _ = stream.write_all(
                    format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .as_bytes(),
                );
                let _ = stream.shutdown(std::net::Shutdown::Both);
            }
        });
        url
    }

    async fn await_series(stats: &WebhookStats) -> Vec<((String, String), u64)> {
        for _ in 0..300 {
            let dispatch = stats.snapshot().dispatch;
            if !dispatch.is_empty() {
                return dispatch;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        stats.snapshot().dispatch
    }

    fn successes(stats: &WebhookStats) -> u64 {
        stats
            .snapshot()
            .dispatch
            .iter()
            .filter(|((status, _), _)| status == "success")
            .map(|(_, count)| *count)
            .sum()
    }

    #[tokio::test]
    async fn queue_length_is_the_post_push_depth_of_one_resource_queue() {
        let url = sink("200 OK");
        let n = WebhookNotifier::new(&cfg(&[&url]), keys(), false).unwrap();
        // The delivery worker has not been polled yet, so all five items are still
        // held by the room's queue and the depths are exactly 1..=5, the way Go
        // reads `items.Len()` after `PushBack` (`resource_queue.go:96-98`).
        for _ in 0..5 {
            n.notify_webhook(room_event("room-a"));
        }
        let s = n.stats().snapshot();
        assert_eq!(s.queue_count, 5, "one observation per accepted enqueue");
        assert_eq!(s.queue_sum, 15);
        assert_eq!(s.queue_buckets, [1, 2, 3, 4, 5, 5, 5, 5, 5, 5]);
        assert!(s.dispatch.is_empty(), "nothing has been dispatched yet");
        n.stop(true).await;
    }

    #[tokio::test]
    async fn a_queue_only_counts_its_own_resource_backlog() {
        let url = sink("200 OK");
        let n = WebhookNotifier::new(&cfg(&[&url]), keys(), false).unwrap();
        n.notify_webhook(room_event("room-a"));
        n.notify_webhook(room_event("room-b"));
        n.notify_webhook(room_event("room-a"));
        // Nothing has been delivered yet, so room-a's second event sees depth 2 while
        // room-b starts a fresh queue at 1: the observation is per resource queue,
        // never the notifier total (`resource_url_notifier.go:237-250`).
        let s = n.stats().snapshot();
        assert_eq!((s.queue_count, s.queue_sum), (3, 4));
        assert_eq!(s.queue_buckets, [2, 3, 3, 3, 3, 3, 3, 3, 3, 3]);
        n.stop(true).await;
    }

    #[tokio::test]
    async fn an_idle_queue_reports_one_like_the_go_drain_capture() {
        let url = sink("200 OK");
        let n = WebhookNotifier::new(&cfg(&[&url]), keys(), false).unwrap();
        // Four events on one room, each fully delivered before the next is queued, so
        // every post-push depth is 1. That is the exact shape of the committed Go
        // scrape `drain-go-metrics-pre-term.txt`: `status="success"` 4 at :384 and
        // queue_length count 4 / sum 4 / every bucket 4 at :385-398.
        for round in 1..=4u64 {
            n.notify_webhook(room_event("room-idle"));
            let stats = n.stats();
            let mut delivered = 0;
            for _ in 0..300 {
                delivered = successes(&stats);
                if delivered == round {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(delivered, round, "each round must deliver before the next");
        }
        let s = n.stats().snapshot();
        assert_eq!((s.queue_count, s.queue_sum), (4, 4));
        assert_eq!(s.queue_buckets, [4, 4, 4, 4, 4, 4, 4, 4, 4, 4]);
        n.stop(true).await;
    }

    #[tokio::test]
    async fn a_rejected_enqueue_drops_without_recording_a_length() {
        let mut c = cfg(&["http://127.0.0.1:1/hook"]);
        c.max_depth = 1;
        let n = WebhookNotifier::new(&c, keys(), false).unwrap();
        n.notify_webhook(room_event("room-a"));
        n.notify_webhook(room_event("room-a"));
        assert_eq!(
            n.stats().snapshot().dispatch,
            vec![(("drop".to_owned(), "queue is full".to_owned()), 1)]
        );
        let s = n.stats().snapshot();
        assert_eq!(
            (s.queue_count, s.queue_sum),
            (1, 1),
            "Go records the length only for an accepted enqueue"
        );
        n.stop(true).await;

        // A negative limit is the other way into the same reason string: Go keeps
        // the configured value, so `Len() >= MaxDepth` is always true.
        let mut c = cfg(&["http://127.0.0.1:1/hook"]);
        c.max_depth = -1;
        let n = WebhookNotifier::new(&c, keys(), false).unwrap();
        n.notify_webhook(room_event("room-a"));
        assert_eq!(
            n.stats().snapshot().dispatch,
            vec![(("drop".to_owned(), "queue is full".to_owned()), 1)]
        );
        assert_eq!(n.stats().snapshot().queue_count, 0);
    }

    #[tokio::test]
    async fn a_stale_item_drops_with_age_instead_of_dispatching() {
        let mut c = cfg(&[&sink("200 OK")]);
        c.max_age = PolicyDuration::from_micros(1);
        let n = WebhookNotifier::new(&c, keys(), false).unwrap();
        n.notify_webhook(room_event("room-a"));
        // Nothing runs before the first await, so the item is already older than the
        // limit by the time the worker dequeues it.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let s = n.stats().snapshot();
        assert_eq!(
            s.dispatch,
            vec![((String::from("drop"), String::from("age")), 1)]
        );
        assert_eq!(
            (s.queue_count, s.queue_sum),
            (1, 1),
            "the depth was recorded at enqueue, before the age check"
        );
        assert_eq!(n.delivered_count(), 0);
        n.stop(true).await;
    }

    #[tokio::test]
    async fn a_delivered_event_counts_as_success_with_an_empty_reason() {
        let url = sink("200 OK");
        let n = WebhookNotifier::new(&cfg(&[&url]), keys(), false).unwrap();
        n.notify_webhook(room_event("room-a"));
        assert_eq!(
            await_series(&n.stats()).await,
            vec![((String::from("success"), String::new()), 1)]
        );
        assert_eq!(n.delivered_count(), 1);
        n.stop(true).await;
    }

    #[tokio::test]
    async fn a_status_the_retry_policy_ignores_still_counts_as_success() {
        // `go-retryablehttp` returns the response without an error once
        // `CheckRetry` says not to retry (`client.go:807-809`), so Go logs "sent
        // webhook" and counts success for a 404.
        let url = sink("404 Not Found");
        let n = WebhookNotifier::new(&cfg(&[&url]), keys(), false).unwrap();
        n.notify_webhook(room_event("room-a"));
        assert_eq!(
            await_series(&n.stats()).await,
            vec![((String::from("success"), String::new()), 1)]
        );
        n.stop(true).await;
    }

    #[tokio::test]
    async fn a_closed_notifier_drops_without_any_series() {
        let n = WebhookNotifier::new(&cfg(&["http://127.0.0.1:1/hook"]), keys(), false).unwrap();
        n.stop(false).await;
        n.notify_webhook(room_event("room-a"));
        assert!(
            n.stats().snapshot().dispatch.is_empty(),
            "Go returns errClosed before touching a counter (resource_url_notifier.go:197)"
        );
        assert_eq!(n.dropped_count(), 1);
    }
}
