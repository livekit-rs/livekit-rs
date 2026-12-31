//! Analytics events on the worker/telemetry path: the per-delivery `WEBHOOK` record
//! plus the `EGRESS_*`/`INGRESS_*` lifecycle records built beside it.
//!
//! Upstream registers `telemetryService.Webhook` as the notifier's processed hook
//! (`pkg/service/wire.go:181-187`, the registration is `:184`), builds the payload in `webhookInfo`
//! (`protocol/webhook/notifier.go:276-336`) and wraps it as
//! `AnalyticsEvent{Type: WEBHOOK, Timestamp: now, Webhook: whi}`
//! (`pkg/telemetry/events.go:572-581`). This module carries the same payload and
//! envelope on the Rust delivery path and gives the runtime an intake to attach.
//!
//! Emission follows the invariant that the pinned Go build has: exactly one event
//! per *recorded* dispatch outcome on a *hooked* queue. Upstream registers the hook on
//! the static notifiers and never on the extra-webhook notifier it builds alongside
//! them (`notifier.go:163-167`, `:98-103`), so a delegated dispatch is delivered and
//! counted but produces no event. The notifier's own early returns (closed
//! before a counter, the Rust-only per-URL queue bound) record no dispatch series
//! and therefore emit no event, as upstream's `errClosed` path does not reach its
//! hook either (`protocol/webhook/resource_url_notifier.go:197-199`).

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use lk_protocol::livekit::{
    AnalyticsEvent, AnalyticsEventType, EgressInfo, IngressInfo, WebhookEvent, WebhookInfo,
};
use lk_protocol::well_known::Timestamp;

/// Go `telemetry.AnalyticsService` (`pkg/telemetry/analyticsservice.go:34-38`).
///
/// Only `SendEvent` is needed here; the stats and node-room streams stay with
/// whichever collector owns them.
pub trait AnalyticsSink: Send + Sync + 'static {
    fn send_event(&self, event: AnalyticsEvent);
}

/// Go `NullAnalyticService` (`pkg/telemetry/analyticsservice.go:45-51`).
pub struct NullAnalytics;

impl AnalyticsSink for NullAnalytics {
    fn send_event(&self, _event: AnalyticsEvent) {}
}

/// Where a webhook event is delivered for a collector to pick up.
///
/// Upstream's own client drops every event while no recorder stream is dialed
/// (`analyticsservice.go:88-90`), so an unattached slot is the parity behaviour,
/// not a degraded one.
#[derive(Default)]
pub struct AnalyticsSlot {
    sink: Mutex<Option<Arc<dyn AnalyticsSink>>>,
}

fn track_event(
    kind: AnalyticsEventType,
    room_sid: &rtc_core::ids::RoomSid,
    room_name: &rtc_core::ids::RoomName,
    participant: &rtc_core::ids::ParticipantSid,
    identity: Option<&rtc_core::ids::Identity>,
    track: lk_protocol::livekit::TrackInfo,
) -> AnalyticsEvent {
    use lk_protocol::livekit::{ParticipantInfo, Room};
    AnalyticsEvent {
        r#type: kind as i32,
        timestamp: Some(to_timestamp(SystemTime::now())),
        room_id: room_sid.0.clone(),
        room: Some(Room {
            sid: room_sid.0.clone(),
            name: room_name.0.clone(),
            ..Default::default()
        }),
        participant_id: participant.0.clone(),
        participant: Some(ParticipantInfo {
            sid: participant.0.clone(),
            identity: identity.map(|i| i.0.clone()).unwrap_or_default(),
            ..Default::default()
        }),
        track_id: track.sid.clone(),
        track: Some(track),
        ..Default::default()
    }
}

pub(super) fn track_mute_event(event: rtc_core::events::TrackMuteEvent) -> AnalyticsEvent {
    let kind = if event.track.muted {
        AnalyticsEventType::TrackMuted
    } else {
        AnalyticsEventType::TrackUnmuted
    };
    track_event(
        kind,
        &event.room_sid,
        &event.room_name,
        &event.participant,
        None,
        crate::convert::track_info_to_proto(&event.track),
    )
}

pub(super) fn max_subscribed_quality(
    event: rtc_core::events::MaxLayerEvent,
    mime: String,
) -> AnalyticsEvent {
    use lk_protocol::livekit::{TrackInfo, TrackType};
    let mut record = track_event(
        AnalyticsEventType::TrackMaxSubscribedVideoQuality,
        &event.room_sid,
        &event.room_name,
        &event.participant,
        None,
        TrackInfo {
            sid: event.track.0,
            r#type: TrackType::Video as i32,
            width: event.width,
            height: event.height,
            ..Default::default()
        },
    );
    record.mime = mime;
    record.max_subscribed_video_quality = crate::convert::video_quality_to_proto(event.quality);
    record
}

pub(super) fn subscription_event(event: rtc_core::events::SubscriptionEvent) -> AnalyticsEvent {
    use lk_protocol::livekit::{ParticipantInfo, TrackInfo};
    use rtc_core::events::SubscriptionChange;
    let mut track = TrackInfo {
        sid: event.track_sid.0,
        ..Default::default()
    };
    let mut publisher = None;
    let mut error = String::new();
    let kind = match event.change {
        SubscriptionChange::Requested => AnalyticsEventType::TrackSubscribeRequested,
        SubscriptionChange::Failed(reason) => {
            error = reason.into();
            AnalyticsEventType::TrackSubscribeFailed
        }
        SubscriptionChange::Bound { publisher: sid, identity, track: info } => {
            track = crate::convert::track_info_to_proto(&info);
            publisher = Some(ParticipantInfo {
                sid: sid.0,
                identity: identity.0,
                ..Default::default()
            });
            AnalyticsEventType::TrackSubscribed
        }
        SubscriptionChange::Unsubscribed(kind) => {
            track.r#type = crate::convert::track_kind_to_proto(kind);
            AnalyticsEventType::TrackUnsubscribed
        }
    };
    let mut record = track_event(
        kind, &event.room_sid, &event.room_name, &event.subscriber, None, track,
    );
    record.publisher = publisher;
    record.error = error;
    record
}

pub(super) fn max_layer_event(event: rtc_core::events::MaxLayerEvent) -> AnalyticsEvent {
    use lk_protocol::livekit::{TrackInfo, TrackType, VideoLayer};
    track_event(
        AnalyticsEventType::TrackPublishedUpdate,
        &event.room_sid,
        &event.room_name,
        &event.participant,
        None,
        TrackInfo {
            sid: event.track.0,
            r#type: TrackType::Video as i32,
            layers: vec![VideoLayer {
                quality: crate::convert::video_quality_to_proto(event.quality),
                width: event.width,
                height: event.height,
                ..Default::default()
            }],
            ..Default::default()
        },
    )
}

pub(super) fn published_update(event: rtc_core::events::TrackSnapshotEvent) -> AnalyticsEvent {
    track_event(
        AnalyticsEventType::TrackPublishedUpdate,
        &event.room_sid,
        &event.room_name,
        &event.participant,
        None,
        crate::convert::track_info_to_proto(&event.track),
    )
}

pub(super) fn publish_request(event: rtc_core::events::TrackPublishRequestEvent) -> AnalyticsEvent {
    track_event(
        AnalyticsEventType::TrackPublishRequested,
        &event.room_sid,
        &event.room_name,
        &event.participant,
        Some(&event.identity),
        crate::convert::track_info_to_proto(&event.track),
    )
}

fn room_event(kind: AnalyticsEventType, room: &rtc_core::model::RoomInfo) -> AnalyticsEvent {
    AnalyticsEvent {
        r#type: kind as i32,
        timestamp: Some(to_timestamp(SystemTime::now())),
        room_id: room.sid.0.clone(),
        room: Some(crate::convert::room_info_to_proto(room)),
        ..Default::default()
    }
}

fn participant_event(
    kind: AnalyticsEventType,
    room: &rtc_core::model::RoomInfo,
    participant: &rtc_core::model::ParticipantInfo,
) -> AnalyticsEvent {
    AnalyticsEvent {
        participant_id: participant.sid.0.clone(),
        participant: Some(crate::convert::participant_info_to_proto(participant)),
        ..room_event(kind, room)
    }
}

pub(super) fn admitted(
    room: &rtc_core::model::RoomInfo,
    participant: &rtc_core::model::ParticipantInfo,
    client: &rtc_core::session::ClientMeta,
    region: &str,
    node: &str,
) -> AnalyticsEvent {
    AnalyticsEvent {
        client_info: Some(crate::convert::meta_to_client_info(client)),
        client_meta: Some(lk_protocol::livekit::AnalyticsClientMeta {
            region: region.into(),
            node: node.into(),
            ..Default::default()
        }),
        ..participant_event(AnalyticsEventType::ParticipantJoined, room, participant)
    }
}

pub(super) fn active(
    room: &rtc_core::model::RoomInfo,
    participant: &rtc_core::model::ParticipantInfo,
    elapsed_ms: u32,
    path: &str,
) -> AnalyticsEvent {
    AnalyticsEvent {
        client_meta: Some(lk_protocol::livekit::AnalyticsClientMeta {
            client_connect_time: elapsed_ms,
            connection_type: path.into(),
            ..Default::default()
        }),
        ..participant_event(AnalyticsEventType::ParticipantActive, room, participant)
    }
}

pub(super) fn resumed(
    room: &rtc_core::model::RoomInfo,
    participant: &rtc_core::model::ParticipantInfo,
    node: &str,
    reason: i32,
) -> AnalyticsEvent {
    AnalyticsEvent {
        client_meta: Some(lk_protocol::livekit::AnalyticsClientMeta {
            node: node.into(),
            reconnect_reason: reason,
            ..Default::default()
        }),
        ..participant_event(AnalyticsEventType::ParticipantResumed, room, participant)
    }
}

pub(super) fn lifecycle_event(event: &rtc_core::events::EngineEvent) -> Option<AnalyticsEvent> {
    use rtc_core::events::EngineEvent;
    // Go augments TRACK_PUBLISHED with the publisher identity. TRACK_UNPUBLISHED
    // uses newTrackEvent unchanged, even though its webhook includes identity.
    let (kind, room, participant, identity, track) = match event {
        EngineEvent::RoomStarted { room } => {
            // Go uses the creation second and omits the top-level room ID.
            return Some(AnalyticsEvent {
                r#type: AnalyticsEventType::RoomCreated as i32,
                timestamp: Some(Timestamp { seconds: room.creation_time_s, nanos: 0 }),
                room: Some(crate::convert::room_info_to_proto(room)),
                ..Default::default()
            });
        }
        EngineEvent::RoomFinished { room, reason } => {
            return Some(AnalyticsEvent {
                room_end_reason: crate::convert::room_end_reason_to_proto(*reason),
                ..room_event(AnalyticsEventType::RoomEnded, room)
            });
        }
        EngineEvent::ParticipantLeft { room, participant, .. } => {
            return Some(participant_event(AnalyticsEventType::ParticipantLeft, room, participant));
        }
        EngineEvent::ParticipantConnectionAborted { room, participant, .. } => {
            return Some(participant_event(
                AnalyticsEventType::ParticipantConnectionAborted, room, participant,
            ));
        }
        EngineEvent::TrackPublished {
            room,
            participant,
            track,
        } => (
            AnalyticsEventType::TrackPublished,
            room,
            participant,
            Some(&participant.identity),
            track,
        ),
        EngineEvent::TrackUnpublished {
            room,
            participant,
            track,
        } => (
            AnalyticsEventType::TrackUnpublished,
            room,
            participant,
            None,
            track,
        ),
        _ => return None,
    };
    Some(track_event(
        kind,
        &room.sid,
        &room.name,
        &participant.sid,
        identity,
        crate::convert::track_info_to_proto(track),
    ))
}

impl AnalyticsSlot {
    pub fn attach(&self, sink: Arc<dyn AnalyticsSink>) {
        if let Ok(mut slot) = self.sink.lock() {
            *slot = Some(sink);
        }
    }

    pub fn detached(&self) -> bool {
        self.sink
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_none()
    }

    pub(crate) fn emit(&self, event: AnalyticsEvent) {
        let sink = self
            .sink
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        if let Some(sink) = sink {
            sink.send_event(event);
        }
    }
}

/// `timestamppb.New(time.Time{})`: Go passes its zero `time.Time` for the legs it
/// never started (`notifier.go:290` and `:292`), which is 0001-01-01T00:00:00Z, i.e.
/// seconds `-62135596800`. The field stays present rather than unset.
pub(crate) const GO_ZERO_TIME_SECONDS: i64 = -62_135_596_800;

pub(crate) fn zero_timestamp() -> Timestamp {
    Timestamp {
        seconds: GO_ZERO_TIME_SECONDS,
        nanos: 0,
    }
}

pub(crate) fn to_timestamp(at: SystemTime) -> Timestamp {
    let since = at
        .duration_since(UNIX_EPOCH)
        .unwrap_or_else(|early| early.duration());
    Timestamp {
        seconds: since.as_secs() as i64,
        nanos: since.subsec_nanos() as i32,
    }
}

/// Go `newEgressEvent` (`pkg/telemetry/events.go:615-623`): the type, a fresh
/// timestamp, and the two identifiers copied out of the record alongside the whole
/// `EgressInfo`. Nothing else of the event is derived, so a lifecycle transition
/// carries the same request arm the worker reported.
pub fn egress_event(kind: AnalyticsEventType, info: &EgressInfo) -> AnalyticsEvent {
    AnalyticsEvent {
        r#type: kind as i32,
        timestamp: Some(to_timestamp(SystemTime::now())),
        egress_id: info.egress_id.clone(),
        room_id: info.room_id.clone(),
        egress: Some(info.clone()),
        ..Default::default()
    }
}

/// Go `newIngressEvent` (`pkg/telemetry/events.go:625-632`). Unlike the egress
/// builder this one leaves `room_id` unset even though the info carries a room name.
pub fn ingress_event(kind: AnalyticsEventType, info: &IngressInfo) -> AnalyticsEvent {
    AnalyticsEvent {
        r#type: kind as i32,
        timestamp: Some(to_timestamp(SystemTime::now())),
        ingress_id: info.ingress_id.clone(),
        ingress: Some(info.clone()),
        ..Default::default()
    }
}

/// The fields Go reads off the queued `WebhookEvent` (`notifier.go:276-336`).
/// The destination `url` is filled per delivery by [`build`], and
/// `project_id`/`http_status_code` are deliberately left at their defaults:
/// `webhookInfo` never writes them even though the response status is in scope at
/// every call site, and the server never registers a `FieldsHook`.
pub(crate) fn seed_info(ev: &WebhookEvent) -> WebhookInfo {
    let mut info = WebhookInfo {
        event_id: ev.id.clone(),
        event: ev.event.clone(),
        created_at: Some(Timestamp {
            seconds: ev.created_at,
            nanos: 0,
        }),
        queued_at: Some(zero_timestamp()),
        sent_at: Some(zero_timestamp()),
        num_dropped: ev.num_dropped,
        ..Default::default()
    };
    if let Some(room) = &ev.room {
        info.room_name = room.name.clone();
        info.room_id = room.sid.clone();
    }
    if let Some(participant) = &ev.participant {
        info.participant_identity = participant.identity.clone();
        info.participant_id = participant.sid.clone();
    }
    if let Some(track) = &ev.track {
        info.track_id = track.sid.clone();
    }
    if let Some(egress) = &ev.egress_info {
        info.egress_id = egress.egress_id.clone();
        info.service_status = egress_status_name(egress);
        if !egress.error.is_empty() {
            info.service_error_code = egress.error_code;
            info.service_error = egress.error.clone();
        }
    }
    if let Some(ingress) = &ev.ingress_info {
        info.ingress_id = ingress.ingress_id.clone();
        if let Some(state) = &ingress.state {
            info.service_status = ingress_status_name(state.status);
            if !state.error.is_empty() {
                info.service_error = state.error.clone();
            }
        }
    }
    info
}

/// Go `EgressInfo.Status.String()`; an out-of-range value stringifies as its
/// number, which is what `protoc-gen-go` does for an undefined enum value.
fn egress_status_name(egress: &EgressInfo) -> String {
    use lk_protocol::livekit::EgressStatus;
    EgressStatus::try_from(egress.status)
        .map(|status| status.as_str_name().to_string())
        .unwrap_or_else(|_| egress.status.to_string())
}

fn ingress_status_name(status: i32) -> String {
    use lk_protocol::livekit::ingress_state::Status;
    Status::try_from(status)
        .map(|status| status.as_str_name().to_string())
        .unwrap_or_else(|_| status.to_string())
}

/// One delivery outcome, expressed the way the upstream hook is called.
pub(crate) struct Report<'a> {
    /// `None` for the enqueue-side drops, where Go passes a zero `time.Time` and
    /// a `queueDuration` of 0 instead of the real elapsed time.
    pub queue: Option<Duration>,
    /// `None` when no attempt was made, i.e. every age/depth drop.
    pub send: Option<(SystemTime, Duration, Option<&'a str>)>,
    pub is_dropped: bool,
}

impl<'a> Report<'a> {
    pub(crate) fn dropped_now(queue: Duration) -> Self {
        Self {
            queue: Some(queue),
            send: None,
            is_dropped: true,
        }
    }

    pub(crate) fn dropped_at_enqueue() -> Self {
        Self {
            queue: None,
            send: None,
            is_dropped: true,
        }
    }

    pub(crate) fn attempted(
        queue: Duration,
        sent_at: SystemTime,
        send_duration: Duration,
        error: Option<&'a str>,
    ) -> Self {
        Self {
            queue: Some(queue),
            send: Some((sent_at, send_duration, error)),
            is_dropped: false,
        }
    }
}

/// Fills the per-delivery legs and wraps the payload in Go's envelope.
pub(crate) fn build(
    seed: &WebhookInfo,
    url: &str,
    queued_at: SystemTime,
    now: SystemTime,
    report: &Report<'_>,
) -> AnalyticsEvent {
    let mut webhook = seed.clone();
    webhook.url = url.to_string();
    match report.queue {
        Some(queue) => {
            webhook.queued_at = Some(to_timestamp(queued_at));
            webhook.queue_duration_ns = i64::try_from(queue.as_nanos()).unwrap_or(i64::MAX);
        }
        None => {
            webhook.queued_at = Some(zero_timestamp());
            webhook.queue_duration_ns = 0;
        }
    }
    match report.send {
        Some((sent_at, duration, error)) => {
            webhook.sent_at = Some(to_timestamp(sent_at));
            webhook.send_duration_ns = i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX);
            webhook.send_error = error.unwrap_or_default().to_string();
        }
        None => {
            webhook.sent_at = Some(zero_timestamp());
            webhook.send_duration_ns = 0;
            webhook.send_error.clear();
        }
    }
    webhook.is_dropped = report.is_dropped;
    AnalyticsEvent {
        r#type: AnalyticsEventType::Webhook as i32,
        timestamp: Some(to_timestamp(now)),
        webhook: Some(webhook),
        ..Default::default()
    }
}

#[cfg(test)]
mod analytics_tests {
    use super::*;
    use crate::auth::KeyStore;
    use crate::webhook::stats::{
        REASON_AGE, REASON_QUEUE_FULL, STATUS_DROP, STATUS_FAILURE, STATUS_SUCCESS,
    };
    use crate::webhook::{WebhookError, WebhookNotifier};
    use axum::{
        Router,
        extract::State,
        http::{HeaderMap, StatusCode},
        response::{IntoResponse, Response},
        routing::any,
    };
    use lk_protocol::livekit as pb;
    use lk_protocol::livekit::{
        EgressInfo, EgressStatus, IngressInfo, IngressState, ParticipantInfo, Room, TrackInfo,
        ingress_state::Status,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::watch;

    #[derive(Default)]
    struct Capture {
        events: Mutex<Vec<AnalyticsEvent>>,
    }

    impl AnalyticsSink for Capture {
        fn send_event(&self, event: AnalyticsEvent) {
            self.events
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(event);
        }
    }

    impl Capture {
        fn all(&self) -> Vec<AnalyticsEvent> {
            self.events
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone()
        }
    }

    struct Reply {
        hits: Arc<AtomicUsize>,
        status: StatusCode,
        retry_after: Option<&'static str>,
        released: watch::Receiver<bool>,
    }

    async fn hook_reply(State(reply): State<Arc<Reply>>) -> Response {
        reply.hits.fetch_add(1, Ordering::SeqCst);
        let mut released = reply.released.clone();
        if released.wait_for(|hold| !*hold).await.is_err() {
            return StatusCode::BAD_GATEWAY.into_response();
        }
        let mut headers = HeaderMap::new();
        if let Some(value) = reply.retry_after {
            headers.insert("retry-after", value.parse().expect("static retry-after"));
        }
        (reply.status, headers).into_response()
    }

    struct Receiver {
        url: String,
        hits: Arc<AtomicUsize>,
        hold: watch::Sender<bool>,
        task: tokio::task::JoinHandle<()>,
    }

    impl Receiver {
        /// Lets the held POSTs complete.
        fn release(&self) {
            self.hold.send_replace(false);
        }
    }

    impl Drop for Receiver {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    /// `hold` parks every POST inside the handler, which is how the queue is filled
    /// on purpose.
    async fn receiver(
        status: StatusCode,
        retry_after: Option<&'static str>,
        hold: bool,
    ) -> Receiver {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind webhook receiver");
        let addr = listener.local_addr().expect("receiver addr");
        let (hold, released) = watch::channel(hold);
        let reply = Arc::new(Reply {
            hits: Arc::new(AtomicUsize::new(0)),
            status,
            retry_after,
            released,
        });
        let hits = reply.hits.clone();
        let app = Router::new().fallback(any(hook_reply)).with_state(reply);
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Receiver {
            url: format!("http://{addr}"),
            hits,
            hold,
            task,
        }
    }

    fn keys() -> Arc<KeyStore> {
        Arc::new(KeyStore::new(vec![("key".into(), "secret".into())]))
    }

    fn config(url: &str) -> rtc_core::config::WebhookConfig {
        rtc_core::config::WebhookConfig {
            urls: vec![url.into()],
            api_key: "key".into(),
            ..Default::default()
        }
    }

    fn event(name: &str) -> WebhookEvent {
        WebhookEvent {
            event: name.into(),
            ..Default::default()
        }
    }

    fn notifier(url: &str, cap: &Arc<Capture>) -> WebhookNotifier {
        let notifier = WebhookNotifier::new(&config(url), keys(), false).expect("notifier");
        notifier.attach_analytics(cap.clone());
        notifier
    }

    fn info(ev: &AnalyticsEvent) -> &WebhookInfo {
        ev.webhook.as_ref().expect("webhook payload")
    }

    #[tokio::test]
    async fn each_destination_records_its_own_enqueue_time() {
        let first = receiver(StatusCode::OK, None, false).await;
        let second = receiver(StatusCode::OK, None, false).await;
        let mut cfg = config(&first.url);
        cfg.urls.push(second.url.clone());
        let cap = Arc::new(Capture::default());
        let notifier = WebhookNotifier::new(&cfg, keys(), false).unwrap();
        notifier.attach_analytics(cap.clone());
        notifier.notify_webhook(event("egress_started"));
        notifier.stop(true).await;
        let events = cap.all();
        assert_eq!(events.len(), 2);
        assert_ne!(info(&events[0]).queued_at, info(&events[1]).queued_at);
    }

    /// The delivered leg: Go's envelope plus every dispatch field the attempt
    /// records, and the two fields upstream leaves untouched
    /// (`events.go:572-581`, `resource_url_notifier.go:343-358`).
    #[tokio::test]
    async fn a_delivered_webhook_emits_one_webhook_event() {
        let receiver = receiver(StatusCode::OK, None, false).await;
        let cap = Arc::new(Capture::default());
        let notifier = notifier(&receiver.url, &cap);
        let started = to_timestamp(SystemTime::now());
        notifier.notify_webhook(event("room_started"));
        notifier.stop(true).await;
        assert_eq!(receiver.hits.load(Ordering::SeqCst), 1);
        let events = cap.all();
        assert_eq!(events.len(), 1, "one event per recorded outcome");
        let ev = &events[0];
        assert_eq!(ev.r#type, AnalyticsEventType::Webhook as i32);
        // `SendWebhookEvent` leaves the room and participant legs of the envelope
        // empty; only the nested payload identifies the room.
        assert!(
            ev.room_id.is_empty() && ev.participant_id.is_empty(),
            "the envelope must not carry room or participant ids"
        );
        // The undialed analytics client returns before it stamps anything.
        assert!(ev.id.is_empty() && ev.node_id.is_empty() && ev.analytics_key.is_empty());
        let stamp = ev.timestamp.expect("envelope timestamp");
        assert!(
            started.seconds <= stamp.seconds
                && stamp.seconds <= to_timestamp(SystemTime::now()).seconds,
            "envelope stamped outside the test window"
        );
        let whi = info(ev);
        assert_eq!(whi.url, receiver.url);
        assert_eq!(whi.event, "room_started");
        assert!(whi.event_id.starts_with("EV_"), "got {:?}", whi.event_id);
        assert!(
            whi.created_at.expect("created_at").seconds >= started.seconds,
            "created_at is the queue time of the event, not the send"
        );
        assert_eq!(whi.num_dropped, 0);
        assert!(!whi.is_dropped);
        assert!(whi.send_error.is_empty(), "got {:?}", whi.send_error);
        // `webhookInfo` never fills either field, whatever the response said.
        assert_eq!(whi.http_status_code, 0);
        assert!(whi.project_id.is_empty());
        let queued = whi.queued_at.expect("queued_at");
        let sent = whi.sent_at.expect("sent_at");
        assert!(queued.seconds >= started.seconds);
        assert!(sent.seconds >= queued.seconds);
        assert!(whi.queue_duration_ns > 0, "the queue leg never ran");
        assert!(whi.send_duration_ns > 0, "the send leg never ran");
    }

    /// Go fills the identity legs from the queued event and lets the ingress state
    /// overwrite the egress status while the egress error code survives
    /// (`notifier.go:305-331`).
    #[tokio::test]
    async fn a_delivered_webhook_projects_the_queued_event_fields() {
        let receiver = receiver(StatusCode::OK, None, false).await;
        let cap = Arc::new(Capture::default());
        let notifier = notifier(&receiver.url, &cap);
        notifier.notify_webhook(WebhookEvent {
            event: "egress_ended".into(),
            num_dropped: 3,
            room: Some(Room {
                sid: "RM_proj".into(),
                name: "projection".into(),
                ..Default::default()
            }),
            participant: Some(ParticipantInfo {
                sid: "PA_proj".into(),
                identity: "projection-viewer".into(),
                ..Default::default()
            }),
            track: Some(TrackInfo {
                sid: "TR_proj".into(),
                ..Default::default()
            }),
            egress_info: Some(EgressInfo {
                egress_id: "EG_proj".into(),
                status: EgressStatus::EgressComplete as i32,
                error: "egress ran out of disk".into(),
                error_code: 712,
                ..Default::default()
            }),
            ingress_info: Some(IngressInfo {
                ingress_id: "IN_proj".into(),
                state: Some(IngressState {
                    status: Status::EndpointError as i32,
                    error: "ingress stream non-compliant".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        });
        notifier.stop(true).await;
        let events = cap.all();
        assert_eq!(events.len(), 1);
        let whi = info(&events[0]);
        assert_eq!(whi.num_dropped, 3, "the event's own counter is carried");
        assert_eq!(whi.room_id, "RM_proj");
        assert_eq!(whi.room_name, "projection");
        assert_eq!(whi.participant_id, "PA_proj");
        assert_eq!(whi.participant_identity, "projection-viewer");
        assert_eq!(whi.track_id, "TR_proj");
        assert_eq!(whi.egress_id, "EG_proj");
        assert_eq!(whi.ingress_id, "IN_proj");
        assert_eq!(
            whi.service_status, "ENDPOINT_ERROR",
            "ingress overwrites egress"
        );
        assert_eq!(whi.service_error, "ingress stream non-compliant");
        assert_eq!(
            whi.service_error_code, 712,
            "only the egress leg sets a code"
        );
    }

    /// An egress-only event keeps its own status name, and the error legs stay
    /// gated on a non-empty error (`notifier.go:316-322`).
    #[tokio::test]
    async fn an_egress_only_event_keeps_its_status_name() {
        let receiver = receiver(StatusCode::OK, None, false).await;
        let cap = Arc::new(Capture::default());
        let notifier = notifier(&receiver.url, &cap);
        notifier.notify_webhook(WebhookEvent {
            event: "egress_started".into(),
            egress_info: Some(EgressInfo {
                egress_id: "EG_clean".into(),
                status: EgressStatus::EgressActive as i32,
                ..Default::default()
            }),
            ..Default::default()
        });
        notifier.stop(true).await;
        let events = cap.all();
        assert_eq!(events.len(), 1);
        let whi = info(&events[0]);
        assert_eq!(whi.service_status, "EGRESS_ACTIVE");
        assert_eq!(whi.service_error_code, 0);
        assert!(whi.service_error.is_empty());
        assert!(whi.ingress_id.is_empty());
    }

    /// A send that returns an error is still an *attempt*: Go records it with
    /// `isDropped=false` plus the error text, never as a drop
    /// (`resource_url_notifier.go:336-358`).
    #[tokio::test]
    async fn a_failed_send_reports_an_attempt_with_the_send_error() {
        let receiver = receiver(StatusCode::SERVICE_UNAVAILABLE, Some("0"), false).await;
        let cap = Arc::new(Capture::default());
        let notifier = notifier(&receiver.url, &cap);
        notifier.notify_webhook(event("room_started"));
        notifier.stop(true).await;
        assert_eq!(receiver.hits.load(Ordering::SeqCst), 5);
        let events = cap.all();
        assert_eq!(events.len(), 1, "one event for the whole attempt sequence");
        let whi = info(&events[0]);
        assert!(!whi.is_dropped);
        assert_eq!(whi.send_error, "giving up after 5 attempt(s)");
        assert!(whi.sent_at.expect("sent_at").seconds > 0);
        assert!(whi.send_duration_ns > 0);
        assert_eq!(notifier.dropped_count(), 1);
        assert_eq!(notifier.delivered_count(), 0);
    }

    /// The age drop keeps the real queue timestamps and reports a send that never
    /// started, which Go renders as its zero `time.Time` rather than an unset field
    /// (`resource_url_notifier.go:306-325`).
    #[tokio::test]
    async fn an_expired_event_reports_a_year_one_sent_at() {
        let receiver = receiver(StatusCode::OK, None, false).await;
        let cap = Arc::new(Capture::default());
        let mut cfg = config(&receiver.url);
        cfg.max_age = rtc_core::config::PolicyDuration::from_nanos(-1);
        let notifier = WebhookNotifier::new(&cfg, keys(), false).expect("notifier");
        notifier.attach_analytics(cap.clone());
        notifier.notify_webhook(event("room_started"));
        notifier.stop(true).await;
        assert_eq!(receiver.hits.load(Ordering::SeqCst), 0, "nothing is POSTed");
        let events = cap.all();
        assert_eq!(events.len(), 1);
        let ev = &events[0];
        assert_eq!(ev.r#type, AnalyticsEventType::Webhook as i32);
        let whi = info(ev);
        assert!(whi.is_dropped);
        assert!(whi.send_error.is_empty(), "a drop carries no send error");
        assert!(whi.queued_at.expect("queued_at").seconds > 0);
        assert!(whi.queue_duration_ns > 0);
        let sent = whi.sent_at.expect("sent_at");
        assert_eq!(sent.seconds, GO_ZERO_TIME_SECONDS);
        assert_eq!(sent.nanos, 0);
        assert_eq!(whi.send_duration_ns, 0);
        assert_eq!(whi.url, receiver.url);
    }

    /// The enqueue overflow is reported with both timestamps never started, so the
    /// payload carries Go's zero time twice and no durations at all
    /// (`resource_url_notifier.go:250-272`).
    #[tokio::test]
    async fn a_full_queue_reports_two_year_one_timestamps() {
        let receiver = receiver(StatusCode::OK, None, true).await;
        let cap = Arc::new(Capture::default());
        let mut cfg = config(&receiver.url);
        cfg.max_depth = 1;
        let notifier = WebhookNotifier::new(&cfg, keys(), false).expect("notifier");
        notifier.attach_analytics(cap.clone());
        notifier
            .notify_webhook_with_extras(event("room_started"), &[])
            .expect("the first event occupies the queue");
        // The worker is inside its POST, so the held depth is back to zero and the
        // next event is the one that fills the single slot.
        while receiver.hits.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        notifier
            .notify_webhook_with_extras(event("room_started"), &[])
            .expect("the second event fills the slot");
        assert!(matches!(
            notifier.notify_webhook_with_extras(event("room_started"), &[]),
            Err(WebhookError::QueueFull)
        ));
        let events = cap.all();
        assert_eq!(events.len(), 1, "only the overflow is recorded so far");
        let whi = info(&events[0]);
        assert!(whi.is_dropped);
        assert!(whi.send_error.is_empty());
        assert_eq!(
            whi.queued_at.expect("queued_at").seconds,
            GO_ZERO_TIME_SECONDS
        );
        assert_eq!(whi.sent_at.expect("sent_at").seconds, GO_ZERO_TIME_SECONDS);
        assert_eq!(whi.queue_duration_ns, 0);
        assert_eq!(whi.send_duration_ns, 0);
        assert_eq!(whi.url, receiver.url);
        receiver.release();
        notifier.stop(true).await;
        assert_eq!(cap.all().len(), 3, "the two queued events still report");
    }

    /// Go's `errClosed` path returns before it reaches a counter or the hook, so a
    /// closed notifier records nothing at all (`resource_url_notifier.go:197-198`).
    #[tokio::test]
    async fn a_closed_notifier_records_no_event() {
        let receiver = receiver(StatusCode::OK, None, false).await;
        let cap = Arc::new(Capture::default());
        let notifier = notifier(&receiver.url, &cap);
        notifier.stop(true).await;
        assert!(matches!(
            notifier.notify_webhook_with_extras(event("room_started"), &[]),
            Err(WebhookError::Closed)
        ));
        assert!(
            cap.all().is_empty(),
            "a closed drop has no recorded outcome"
        );
        assert_eq!(receiver.hits.load(Ordering::SeqCst), 0);
    }

    /// With no intake attached the notifier behaves like the pinned Go build whose
    /// analytics client has no recorder stream dialed: delivery is unaffected and
    /// the event is discarded.
    #[tokio::test]
    async fn an_unattached_intake_discards_the_event() {
        let receiver = receiver(StatusCode::OK, None, false).await;
        let notifier =
            WebhookNotifier::new(&config(&receiver.url), keys(), false).expect("notifier");
        assert!(notifier.analytics_slot().detached());
        notifier.notify_webhook(event("room_started"));
        notifier.stop(true).await;
        assert_eq!(receiver.hits.load(Ordering::SeqCst), 1);
        assert_eq!(notifier.delivered_count(), 1);
        assert!(notifier.analytics_slot().detached());
    }

    /// The exported no-op intake is what a runtime attaches to keep Go's behaviour
    /// while no collector is dialed.
    /// The exported no-op intake is what a runtime attaches to keep Go's behaviour
    /// while no collector is dialed.
    #[tokio::test]
    async fn a_null_intake_replaces_the_previous_one() {
        let receiver = receiver(StatusCode::OK, None, false).await;
        let cap = Arc::new(Capture::default());
        let notifier = notifier(&receiver.url, &cap);
        notifier.attach_analytics(Arc::new(NullAnalytics));
        assert!(!notifier.analytics_slot().detached());
        notifier.notify_webhook(event("room_started"));
        notifier.stop(true).await;
        assert!(cap.all().is_empty(), "the last intake attached wins");
        assert_eq!(notifier.delivered_count(), 1);
    }

    /// Go's `DefaultNotifier.RegisterProcessedHook` walks `n.notifiers` only
    /// (`notifier.go:163-167`) and `NewDefaultNotifier` never hands the hook to the
    /// `extraWebhookNotifier` it builds at `:98-103`. A delegated dispatch is therefore
    /// delivered and counted but never reported. Pinned-build figures (C368-g witness,
    /// `dual_delivery`/`extras_only`): one `QueueNotify` with an extra POSTs to both
    /// destinations, moves `livekit_webhook_dispatch_total{status="success"}` twice and
    /// yields events naming the static url alone; an extras-only notifier posts once,
    /// counts once and yields no event.
    #[tokio::test]
    async fn an_extras_dispatch_delivers_and_counts_without_reporting() {
        let static_recv = receiver(StatusCode::OK, None, false).await;
        let extra_recv = receiver(StatusCode::OK, None, false).await;
        let cap = Arc::new(Capture::default());
        let mut cfg = config(&static_recv.url);
        cfg.urls = vec![static_recv.url.clone()];
        let notifier = WebhookNotifier::new(&cfg, keys(), false).expect("notifier");
        notifier.attach_analytics(cap.clone());
        let extra = pb::WebhookConfig {
            url: extra_recv.url.clone(),
            ..Default::default()
        };
        // The fan-out leg: this one event goes to the static url and to the extra.
        notifier
            .notify_webhook_with_extras(event("egress_started"), &[extra.clone()])
            .expect("fan-out enqueue");
        // The control leg: a static-only dispatch on the same notifier must report.
        notifier
            .notify_webhook_with_extras(event("egress_ended"), &[])
            .expect("static enqueue");
        notifier.stop(true).await;
        assert_eq!(static_recv.hits.load(Ordering::SeqCst), 2);
        assert_eq!(extra_recv.hits.load(Ordering::SeqCst), 1);
        assert_eq!(notifier.delivered_count(), 3);
        assert_eq!(
            notifier.stats().snapshot().dispatch,
            vec![((STATUS_SUCCESS.to_owned(), String::new()), 3)],
            "the extras dispatch must still move the series"
        );
        let events = cap.all();
        assert_eq!(events.len(), 2, "one event per reported dispatch outcome");
        assert_eq!(
            events
                .iter()
                .map(|ev| info(ev).url.clone())
                .collect::<Vec<_>>(),
            vec![static_recv.url.clone(), static_recv.url.clone()],
            "an extras dispatch produced a WEBHOOK event"
        );
        assert_eq!(
            events[0].webhook.as_ref().expect("info").event,
            "egress_started"
        );
        assert_eq!(
            events[1].webhook.as_ref().expect("info").event,
            "egress_ended"
        );
    }

    /// The same leg with no static url at all, which is what an egress worker's
    /// webhook list looks like (`worker_notifications.rs:25`): delivered, counted,
    /// reported never (`extras_only` in the C368-g witness).
    #[tokio::test]
    async fn an_extras_only_dispatch_reports_nothing() {
        let extra_recv = receiver(StatusCode::OK, None, false).await;
        let cap = Arc::new(Capture::default());
        let mut cfg = config(&extra_recv.url);
        cfg.urls.clear();
        let notifier = WebhookNotifier::new(&cfg, keys(), false).expect("notifier");
        notifier.attach_analytics(cap.clone());
        notifier
            .notify_webhook_with_extras(
                event("egress_started"),
                &[pb::WebhookConfig {
                    url: extra_recv.url.clone(),
                    ..Default::default()
                }],
            )
            .expect("extras enqueue");
        notifier.stop(true).await;
        assert_eq!(extra_recv.hits.load(Ordering::SeqCst), 1);
        assert_eq!(notifier.delivered_count(), 1);
        assert_eq!(
            notifier.stats().snapshot().dispatch,
            vec![((STATUS_SUCCESS.to_owned(), String::new()), 1)]
        );
        assert!(
            cap.all().is_empty(),
            "an extras-only dispatch reported {:?}",
            cap.all()
                .iter()
                .map(|ev| info(ev).url.clone())
                .collect::<Vec<_>>()
        );
    }

    /// The age-drop branch reaches the hook through the same un-registered notifier
    /// (`resource_url_notifier.go:310-325`), so a stale extras item is counted as a
    /// drop and reported never. Pinned figure: `drop_extras` moved
    /// `{success:1, drop/age:1}` with 0 events while `drop_static` moved the identical
    /// series and reported both legs. The static half is `notifier.go`-hooked and
    /// covered by `an_expired_event_reports_a_year_one_sent_at`.
    #[tokio::test]
    async fn an_extras_age_drop_counts_without_reporting() {
        let static_recv = receiver(StatusCode::OK, None, false).await;
        let extra_recv = receiver(StatusCode::OK, None, false).await;
        let cap = Arc::new(Capture::default());
        let mut cfg = config(&static_recv.url);
        cfg.max_age = rtc_core::config::PolicyDuration::from_nanos(-1);
        let notifier = WebhookNotifier::new(&cfg, keys(), false).expect("notifier");
        notifier.attach_analytics(cap.clone());
        notifier
            .notify_webhook_with_extras(
                event("egress_started"),
                &[pb::WebhookConfig {
                    url: extra_recv.url.clone(),
                    ..Default::default()
                }],
            )
            .expect("fan-out enqueue");
        notifier.stop(true).await;
        assert_eq!(
            static_recv.hits.load(Ordering::SeqCst),
            0,
            "nothing is POSTed"
        );
        assert_eq!(extra_recv.hits.load(Ordering::SeqCst), 0);
        assert_eq!(
            notifier.stats().snapshot().dispatch,
            vec![((STATUS_DROP.to_owned(), REASON_AGE.to_owned()), 2)],
            "both the static and the extras age drop must be counted"
        );
        let events = cap.all();
        assert_eq!(events.len(), 1, "only the hooked notifier reports");
        let whi = info(&events[0]);
        assert!(whi.is_dropped);
        assert_eq!(whi.url, static_recv.url);
    }

    /// The enqueue-overflow leg (`resource_url_notifier.go:250-272`), paired with the
    /// static control `a_full_queue_reports_two_year_one_timestamps`.
    #[tokio::test]
    async fn an_extras_overflow_drop_counts_without_reporting() {
        let extra_recv = receiver(StatusCode::OK, None, true).await;
        let cap = Arc::new(Capture::default());
        let mut cfg = config(&extra_recv.url);
        cfg.urls.clear();
        cfg.max_depth = 1;
        let notifier = WebhookNotifier::new(&cfg, keys(), false).expect("notifier");
        notifier.attach_analytics(cap.clone());
        let extra = pb::WebhookConfig {
            url: extra_recv.url.clone(),
            ..Default::default()
        };
        notifier
            .notify_webhook_with_extras(event("egress_started"), &[extra.clone()])
            .expect("the first event occupies the queue");
        while extra_recv.hits.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        notifier
            .notify_webhook_with_extras(event("egress_ended"), &[extra.clone()])
            .expect("the second event fills the slot");
        assert!(matches!(
            notifier.notify_webhook_with_extras(event("participant_joined"), &[extra]),
            Err(WebhookError::QueueFull)
        ));
        assert_eq!(
            notifier.stats().snapshot().dispatch,
            vec![((STATUS_DROP.to_owned(), REASON_QUEUE_FULL.to_owned()), 1)],
            "the extras overflow is still a counted drop"
        );
        assert!(cap.all().is_empty(), "an extras drop reported an event");
        extra_recv.release();
        notifier.stop(true).await;
        assert!(
            cap.all().is_empty(),
            "an extras attempt reported an event: {:?}",
            cap.all()
                .iter()
                .map(|ev| info(ev).url.clone())
                .collect::<Vec<_>>()
        );
        assert_eq!(notifier.delivered_count(), 2);
    }

    /// The failed-send leg (`resource_url_notifier.go:336-358`, `retries_exhausted` in
    /// the witness reported one `failure` series and one event on the hooked notifier);
    /// the static control is `a_failed_send_reports_an_attempt_with_the_send_error`.
    #[tokio::test]
    async fn an_extras_failed_send_counts_without_reporting() {
        let extra_recv = receiver(StatusCode::SERVICE_UNAVAILABLE, Some("0"), false).await;
        let cap = Arc::new(Capture::default());
        let mut cfg = config(&extra_recv.url);
        cfg.urls.clear();
        let notifier = WebhookNotifier::new(&cfg, keys(), false).expect("notifier");
        notifier.attach_analytics(cap.clone());
        notifier
            .notify_webhook_with_extras(
                event("egress_started"),
                &[pb::WebhookConfig {
                    url: extra_recv.url.clone(),
                    ..Default::default()
                }],
            )
            .expect("extras enqueue");
        notifier.stop(true).await;
        assert!(
            extra_recv.hits.load(Ordering::SeqCst) > 1,
            "the retry policy must still run inside one outcome"
        );
        assert_eq!(
            notifier.stats().snapshot().dispatch,
            vec![((STATUS_FAILURE.to_owned(), String::new()), 1)]
        );
        assert!(cap.all().is_empty(), "an extras failure reported an event");
        assert_eq!(notifier.dropped_count(), 1);
    }
}
