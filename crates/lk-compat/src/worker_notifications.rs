// Copyright 2023 LiveKit, Inc. SPDX-License-Identifier: Apache-2.0
//! Actual IOInfo event → public webhook mapping from telemetry/events.go.
//! Ingress Created/Updated are analytics-only in the fixed source, not public
//! webhook events. External worker media processing remains externally owned.
use crate::{
    webhook::{self, WebhookError, WebhookNotifier},
    workers::io_service::{IoEvent, IoEvents},
};
use lk_protocol::livekit::{self as pb, AnalyticsEvent, AnalyticsEventType};
use std::sync::Arc;

#[derive(Clone)]
pub struct WorkerNotifications {
    notifier: WebhookNotifier,
    analytics: Arc<webhook::analytics::AnalyticsSlot>,
}
impl WorkerNotifications {
    pub fn new(notifier: WebhookNotifier) -> Self {
        let analytics = notifier.analytics_slot();
        Self {
            notifier,
            analytics,
        }
    }
    /// Return an actual enqueue/key error to callers that need delivery setup
    /// feedback. As upstream, this does not claim a queued HTTP POST succeeded.
    pub fn notify_event(&self, event: IoEvent) -> Result<(), WebhookError> {
        self.deliver(event, true)
    }
    /// Go's telemetry methods enqueue both legs in one closure
    /// (`pkg/telemetry/events.go:483-506`), and the two are independent: a webhook
    /// queue that is full or closed still reports the transition in analytics, and an
    /// unattached analytics intake never suppresses the webhook.
    fn deliver(&self, event: IoEvent, with_analytics: bool) -> Result<(), WebhookError> {
        let report = with_analytics.then(|| analytics_event(&event)).flatten();
        let result = match to_webhook(event) {
            Some((wh, extra)) => self.notifier.notify_webhook_with_extras(wh, &extra),
            None => Ok(()),
        };
        if let Some(event) = report {
            self.analytics.emit(event);
        }
        result
    }
}
impl IoEvents for WorkerNotifications {
    fn notify(&self, event: IoEvent) {
        if let Err(error) = self.deliver(event, true) {
            tracing::warn!(%error, "failed to notify worker webhook");
        }
    }
    fn notify_without_analytics(&self, event: IoEvent) {
        if let Err(error) = self.deliver(event, false) {
            tracing::warn!(%error, "failed to notify worker webhook");
        }
    }
}
/// The `SendEvent` leg each telemetry method pairs with its notification
/// (`events.go:483-561`). Ingress Created/Deleted/Updated are analytics-only upstream,
/// so they yield a record here while `to_webhook` declines to invent a public event.
fn analytics_event(event: &IoEvent) -> Option<AnalyticsEvent> {
    use webhook::analytics;
    let kind = match event {
        IoEvent::EgressStarted(_) => AnalyticsEventType::EgressStarted,
        IoEvent::EgressUpdated(_) => AnalyticsEventType::EgressUpdated,
        IoEvent::EgressEnded(_) => AnalyticsEventType::EgressEnded,
        IoEvent::IngressCreated(_) => AnalyticsEventType::IngressCreated,
        IoEvent::IngressDeleted(_) => AnalyticsEventType::IngressDeleted,
        IoEvent::IngressStarted(_) => AnalyticsEventType::IngressStarted,
        IoEvent::IngressUpdated(_) => AnalyticsEventType::IngressUpdated,
        IoEvent::IngressEnded(_) => AnalyticsEventType::IngressEnded,
        // The launch-failure notice is the `NotifyEgressEvent` leg on its own.
        IoEvent::EgressEndedWithoutAnalytics(_) => return None,
    };
    match event {
        IoEvent::EgressStarted(i)
        | IoEvent::EgressUpdated(i)
        | IoEvent::EgressEnded(i)
        | IoEvent::EgressEndedWithoutAnalytics(i) => Some(analytics::egress_event(kind, i)),
        IoEvent::IngressCreated(i)
        | IoEvent::IngressDeleted(i)
        | IoEvent::IngressStarted(i)
        | IoEvent::IngressUpdated(i)
        | IoEvent::IngressEnded(i) => Some(analytics::ingress_event(kind, i)),
    }
}
/// Egress GetEgressNotifyOptions reads the actual selected request arm only.
/// The fixed notifier does not consume each WebhookConfig.filter_params field.
pub fn egress_webhooks(info: &pb::EgressInfo) -> &[pb::WebhookConfig] {
    match info.request.as_ref() {
        Some(pb::egress_info::Request::Egress(req)) => &req.webhooks,
        Some(pb::egress_info::Request::Replay(req)) => &req.webhooks,
        Some(pb::egress_info::Request::RoomComposite(req)) => &req.webhooks,
        Some(pb::egress_info::Request::Web(req)) => &req.webhooks,
        Some(pb::egress_info::Request::Participant(req)) => &req.webhooks,
        Some(pb::egress_info::Request::TrackComposite(req)) => &req.webhooks,
        Some(pb::egress_info::Request::Track(req)) => &req.webhooks,
        None => &[],
    }
}
fn egress(event: &str, info: pb::EgressInfo) -> (pb::WebhookEvent, Vec<pb::WebhookConfig>) {
    let extra = egress_webhooks(&info).to_vec();
    (
        pb::WebhookEvent {
            event: event.into(),
            room: Some(pb::Room {
                sid: info.room_id.clone(),
                name: info.room_name.clone(),
                ..Default::default()
            }),
            egress_info: Some(info),
            ..Default::default()
        },
        extra,
    )
}
fn ingress(event: &str, info: pb::IngressInfo) -> (pb::WebhookEvent, Vec<pb::WebhookConfig>) {
    (
        pb::WebhookEvent {
            event: event.into(),
            room: Some(pb::Room {
                name: info.room_name.clone(),
                ..Default::default()
            }),
            ingress_info: Some(info),
            ..Default::default()
        },
        Vec::new(),
    )
}
pub fn to_webhook(event: IoEvent) -> Option<(pb::WebhookEvent, Vec<pb::WebhookConfig>)> {
    match event {
        IoEvent::EgressStarted(info) => Some(egress("egress_started", *info)),
        IoEvent::EgressUpdated(info) => Some(egress("egress_updated", *info)),
        IoEvent::EgressEnded(info) => Some(egress("egress_ended", *info)),
        // `EventEgressEnded` is still the public event for a launch that never reached a
        // worker; only its analytics twin is absent (`pkg/rtc/egress.go:55`, `:116`).
        IoEvent::EgressEndedWithoutAnalytics(info) => Some(egress("egress_ended", *info)),
        IoEvent::IngressStarted(info) => Some(ingress("ingress_started", *info)),
        IoEvent::IngressEnded(info) => Some(ingress("ingress_ended", *info)),
        IoEvent::IngressCreated(_) | IoEvent::IngressUpdated(_) | IoEvent::IngressDeleted(_) => {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::KeyStore;
    use crate::webhook::analytics::{self, AnalyticsSink};
    use axum::{Router, extract::State, http::StatusCode, response::IntoResponse, routing::any};
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    #[derive(Default)]
    struct Capture {
        records: Mutex<Vec<AnalyticsEvent>>,
    }
    impl AnalyticsSink for Capture {
        fn send_event(&self, event: AnalyticsEvent) {
            self.records
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(event);
        }
    }
    impl Capture {
        fn all(&self) -> Vec<AnalyticsEvent> {
            self.records
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone()
        }
    }
    /// The `SendEvent(newEgressEvent/newIngressEvent(...))` leg: a record carrying no
    /// nested `WebhookInfo`.
    fn lifecycle_records(cap: &Capture) -> Vec<AnalyticsEvent> {
        cap.all()
            .into_iter()
            .filter(|ev| ev.webhook.is_none())
            .collect()
    }
    /// The `WEBHOOK` record each dispatched delivery reports through the hook that
    /// `pkg/service/wire.go:184` registers.
    fn webhook_records(cap: &Capture) -> Vec<AnalyticsEvent> {
        cap.all()
            .into_iter()
            .filter(|ev| ev.webhook.is_some())
            .collect()
    }

    struct Receiver {
        url: String,
        hits: Arc<AtomicUsize>,
        task: tokio::task::JoinHandle<()>,
    }
    impl Receiver {
        async fn start() -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind webhook receiver");
            let addr = listener.local_addr().expect("receiver addr");
            let hits = Arc::new(AtomicUsize::new(0));
            let app = Router::new()
                .fallback(any(|State(hits): State<Arc<AtomicUsize>>| async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    StatusCode::OK.into_response()
                }))
                .with_state(hits.clone());
            let task = tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            Self {
                url: format!("http://{addr}"),
                hits,
                task,
            }
        }
        fn hits(&self) -> usize {
            self.hits.load(Ordering::SeqCst)
        }
    }
    impl Drop for Receiver {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    fn keys() -> Arc<KeyStore> {
        Arc::new(KeyStore::new(vec![("key".into(), "secret".into())]))
    }
    fn webhook_config(url: &str) -> rtc_core::config::WebhookConfig {
        rtc_core::config::WebhookConfig {
            urls: vec![url.into()],
            api_key: "key".into(),
            ..Default::default()
        }
    }
    fn webhook_notifier(url: &str, cap: &Arc<Capture>) -> WebhookNotifier {
        let notifier = WebhookNotifier::new(&webhook_config(url), keys(), false).expect("notifier");
        notifier.attach_analytics(cap.clone());
        notifier
    }

    #[test]
    fn actual_worker_events_have_minimal_rooms_and_analytics_do_not_invent_public_events() {
        let e = pb::EgressInfo {
            egress_id: "EG_test".into(),
            room_id: "RM_test".into(),
            room_name: "room".into(),
            ..Default::default()
        };
        for (event, name) in [
            (
                IoEvent::EgressStarted(Box::new(e.clone())),
                "egress_started",
            ),
            (
                IoEvent::EgressUpdated(Box::new(e.clone())),
                "egress_updated",
            ),
            (IoEvent::EgressEnded(Box::new(e.clone())), "egress_ended"),
        ] {
            let (actual, _) = to_webhook(event).unwrap();
            assert_eq!(actual.event, name);
            assert_eq!(actual.egress_info, Some(e.clone()));
            assert_eq!(
                actual.room,
                Some(pb::Room {
                    sid: "RM_test".into(),
                    name: "room".into(),
                    ..Default::default()
                })
            );
            assert!(actual.id.is_empty());
            assert_eq!(actual.created_at, 0);
        }
        let i = pb::IngressInfo {
            ingress_id: "IN_test".into(),
            room_name: "room".into(),
            ..Default::default()
        };
        assert!(to_webhook(IoEvent::IngressCreated(Box::new(i.clone()))).is_none());
        assert!(to_webhook(IoEvent::IngressUpdated(Box::new(i.clone()))).is_none());
        for (event, name) in [
            (
                IoEvent::IngressStarted(Box::new(i.clone())),
                "ingress_started",
            ),
            (IoEvent::IngressEnded(Box::new(i.clone())), "ingress_ended"),
        ] {
            let (actual, extra) = to_webhook(event).unwrap();
            assert_eq!(actual.event, name);
            assert!(extra.is_empty());
            assert_eq!(
                actual.room,
                Some(pb::Room {
                    name: "room".into(),
                    ..Default::default()
                })
            );
            assert_eq!(actual.ingress_info, Some(i.clone()));
        }
    }
    #[test]
    fn every_io_event_maps_to_the_go_webhook_and_analytics_legs() {
        let e = pb::EgressInfo {
            egress_id: "EG_legs".into(),
            room_id: "RM_legs".into(),
            room_name: "legs".into(),
            ..Default::default()
        };
        let i = pb::IngressInfo {
            ingress_id: "IN_legs".into(),
            room_name: "legs".into(),
            ..Default::default()
        };
        // `pkg/telemetry/events.go:473-546`: which leg each telemetry method enqueues.
        let rows: [(IoEvent, Option<&str>, Option<AnalyticsEventType>); 9] = [
            (
                IoEvent::EgressStarted(Box::new(e.clone())),
                Some("egress_started"),
                Some(AnalyticsEventType::EgressStarted),
            ),
            (
                IoEvent::EgressUpdated(Box::new(e.clone())),
                Some("egress_updated"),
                Some(AnalyticsEventType::EgressUpdated),
            ),
            (
                IoEvent::EgressEnded(Box::new(e.clone())),
                Some("egress_ended"),
                Some(AnalyticsEventType::EgressEnded),
            ),
            // The one-sided leg: public event, no analytics twin.
            (
                IoEvent::EgressEndedWithoutAnalytics(Box::new(e.clone())),
                Some("egress_ended"),
                None,
            ),
            (
                IoEvent::IngressCreated(Box::new(i.clone())),
                None,
                Some(AnalyticsEventType::IngressCreated),
            ),
            (
                IoEvent::IngressUpdated(Box::new(i.clone())),
                None,
                Some(AnalyticsEventType::IngressUpdated),
            ),
            (
                IoEvent::IngressDeleted(Box::new(i.clone())),
                None,
                Some(AnalyticsEventType::IngressDeleted),
            ),
            (
                IoEvent::IngressStarted(Box::new(i.clone())),
                Some("ingress_started"),
                Some(AnalyticsEventType::IngressStarted),
            ),
            (
                IoEvent::IngressEnded(Box::new(i.clone())),
                Some("ingress_ended"),
                Some(AnalyticsEventType::IngressEnded),
            ),
        ];
        for (event, webhook_name, kind) in rows {
            let label = webhook_name.unwrap_or("<no public event>");
            let record = analytics_event(&event).map(|ev| ev.r#type);
            let hooked = to_webhook(event).map(|(wh, _)| wh.event);
            eprintln!(
                "telemetry matrix row {{\"io\":\"{label}\",\"expect\":{},\"analytics\":{},\"webhook\":{}}}",
                kind.map(|k| (k as i32).to_string())
                    .unwrap_or_else(|| "null".to_string()),
                record
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "null".to_string()),
                hooked
                    .as_deref()
                    .map(|v| format!("\"{v}\""))
                    .unwrap_or_else(|| "null".to_string())
            );
            assert_eq!(
                record,
                kind.map(|kind| kind as i32),
                "analytics leg for {label}"
            );
            assert_eq!(
                hooked,
                webhook_name.map(str::to_string),
                "webhook leg for {label}"
            );
        }
        // The record builders stay inside their Go field sets, and the ingress one
        // drops the room id even though the info carries a room name.
        let record = analytics::egress_event(AnalyticsEventType::EgressEnded, &e);
        eprintln!(
            "telemetry egress builder witness {{\"type\":{},\"egress_id\":\"{}\",\"room_id\":\"{}\",\"has_ingress\":{}}}",
            record.r#type,
            record.egress_id,
            record.room_id,
            record.ingress.is_some()
        );
        assert_eq!(
            (record.egress_id.as_str(), record.room_id.as_str()),
            ("EG_legs", "RM_legs")
        );
        assert_eq!(record.egress, Some(e));
        assert!(record.ingress.is_none() && record.ingress_id.is_empty());
        assert!(record.webhook.is_none());
        let record = analytics::ingress_event(AnalyticsEventType::IngressEnded, &i);
        eprintln!(
            "telemetry ingress builder witness {{\"type\":{},\"ingress_id\":\"{}\",\"room_id\":\"{}\",\"has_egress\":{}}}",
            record.r#type,
            record.ingress_id,
            record.room_id,
            record.egress.is_some()
        );
        assert_eq!(record.ingress_id, "IN_legs");
        assert_eq!(record.ingress, Some(i.clone()));
        assert!(
            record.room_id.is_empty(),
            "newIngressEvent never sets room_id"
        );
        assert!(record.egress.is_none() && record.egress_id.is_empty());
        assert!(record.timestamp.is_some());
    }

    #[tokio::test]
    async fn egress_transitions_deliver_a_webhook_and_an_analytics_record_each() {
        let recv = Receiver::start().await;
        let cap = Arc::new(Capture::default());
        let notifier = webhook_notifier(&recv.url, &cap);
        let events = WorkerNotifications::new(notifier.clone());
        let info = pb::EgressInfo {
            egress_id: "EG_pair".into(),
            room_id: "RM_pair".into(),
            room_name: "pair".into(),
            ..Default::default()
        };
        for (index, (event, kind, name)) in [
            (
                IoEvent::EgressStarted(Box::new(info.clone())),
                AnalyticsEventType::EgressStarted,
                "egress_started",
            ),
            (
                IoEvent::EgressUpdated(Box::new(info.clone())),
                AnalyticsEventType::EgressUpdated,
                "egress_updated",
            ),
            (
                IoEvent::EgressEnded(Box::new(info.clone())),
                AnalyticsEventType::EgressEnded,
                "egress_ended",
            ),
        ]
        .into_iter()
        .enumerate()
        {
            events.notify_event(event).expect("enqueue");
            let records = lifecycle_records(&cap);
            assert_eq!(
                records.len(),
                index + 1,
                "{name} published {} lifecycle records",
                records.len()
            );
            let last = records.last().expect("lifecycle record");
            assert_eq!(last.r#type, kind as i32, "{name} typed the wrong record");
            assert_eq!(last.egress, Some(info.clone()));
            assert_eq!(
                (last.egress_id.as_str(), last.room_id.as_str()),
                ("EG_pair", "RM_pair")
            );
            assert!(
                last.webhook.is_none(),
                "{name} rode the WEBHOOK record instead of its own"
            );
        }
        notifier.stop(true).await;
        let records = lifecycle_records(&cap);
        let hooked = webhook_records(&cap);
        eprintln!(
            "telemetry pair witness {{\"posts\":{},\"lifecycle\":{:?},\"hook_events\":{:?}}}",
            recv.hits(),
            records.iter().map(|ev| ev.r#type).collect::<Vec<_>>(),
            hooked
                .iter()
                .map(|ev| ev
                    .webhook
                    .as_ref()
                    .map(|w| w.event.clone())
                    .unwrap_or_default())
                .collect::<Vec<_>>()
        );
        assert_eq!(recv.hits(), 3, "one POST per transition");
        assert_eq!(
            records.len(),
            3,
            "three transitions, three lifecycle records"
        );
        assert_eq!(
            hooked.len(),
            3,
            "each delivered dispatch also reports itself"
        );
        assert_eq!(
            hooked
                .iter()
                .map(|ev| ev.webhook.as_ref().expect("info").event.clone())
                .collect::<Vec<_>>(),
            vec!["egress_started", "egress_updated", "egress_ended"]
        );
    }

    /// The two-sided pair above minus its `SendEvent` half, which is what
    /// `pkg/rtc/egress.go:55` and `:116` do for a launch that never reached a worker.
    #[tokio::test]
    async fn a_launch_failure_delivers_the_webhook_but_no_analytics_record() {
        let recv = Receiver::start().await;
        let cap = Arc::new(Capture::default());
        let notifier = webhook_notifier(&recv.url, &cap);
        let events = WorkerNotifications::new(notifier.clone());
        let info = pb::EgressInfo {
            egress_id: "EG_failed".into(),
            room_id: "RM_failed".into(),
            room_name: "failed".into(),
            status: pb::EgressStatus::EgressFailed as i32,
            error: "egress launcher not found".into(),
            ..Default::default()
        };
        events
            .notify_without_analytics(IoEvent::EgressEndedWithoutAnalytics(Box::new(info.clone())));
        // The channel itself is what withholds the record, not only the variant: a
        // queue stopped once rejects later enqueues, so both notices ride the same run.
        events.notify_without_analytics(IoEvent::EgressEnded(Box::new(info.clone())));
        notifier.stop(true).await;
        let hooked = webhook_records(&cap);
        eprintln!(
            "telemetry failure witness {{\"posts\":{},\"lifecycle\":{:?},\"hook_events\":{:?}}}",
            recv.hits(),
            lifecycle_records(&cap)
                .iter()
                .map(|ev| ev.r#type)
                .collect::<Vec<_>>(),
            hooked
                .iter()
                .map(|ev| ev
                    .webhook
                    .as_ref()
                    .map(|w| w.event.clone())
                    .unwrap_or_default())
                .collect::<Vec<_>>()
        );
        assert_eq!(recv.hits(), 2, "both notices are delivered");
        assert!(
            lifecycle_records(&cap).is_empty(),
            "notify_without_analytics published {:?} lifecycle records",
            lifecycle_records(&cap)
        );
        assert_eq!(hooked.len(), 2, "each delivery still reports itself");
        assert!(
            hooked
                .iter()
                .all(|ev| ev.webhook.as_ref().expect("info").event == "egress_ended"),
            "both notices are the public egress_ended event: {:?}",
            hooked
                .iter()
                .map(|ev| ev.webhook.as_ref().expect("info").event.clone())
                .collect::<Vec<_>>()
        );
        assert!(
            hooked
                .iter()
                .all(|ev| ev.webhook.as_ref().expect("info").egress_id == "EG_failed"),
            "the notice carries the info Go sends, not a stub"
        );

        // Same stream, opposite leg: the ordinary transition on the same notifier
        // must produce the record the failure notice withheld.
        let recv2 = Receiver::start().await;
        let cap2 = Arc::new(Capture::default());
        let notifier2 = webhook_notifier(&recv2.url, &cap2);
        let events2 = WorkerNotifications::new(notifier2.clone());
        events2.notify(IoEvent::EgressEnded(Box::new(info)));
        notifier2.stop(true).await;
        let control = lifecycle_records(&cap2)
            .iter()
            .map(|ev| ev.r#type)
            .collect::<Vec<_>>();
        eprintln!(
            "telemetry control witness {{\"posts\":{},\"lifecycle\":{:?}}}",
            recv2.hits(),
            control
        );
        assert_eq!(recv2.hits(), 1);
        assert_eq!(
            control,
            vec![AnalyticsEventType::EgressEnded as i32],
            "the ordinary transition on the same notifier must publish its twin"
        );
    }

    /// A queue that cannot accept the webhook must not swallow the analytics record
    /// either: Go enqueues both legs in one closure and neither depends on the other.
    #[tokio::test]
    async fn a_dropped_webhook_still_publishes_the_analytics_record() {
        let recv = Receiver::start().await;
        let cap = Arc::new(Capture::default());
        let mut cfg = webhook_config(&recv.url);
        cfg.max_depth = -1;
        let notifier = crate::webhook::WebhookNotifier::new(&cfg, keys(), false).expect("notifier");
        notifier.attach_analytics(cap.clone());
        let events = WorkerNotifications::new(notifier.clone());
        events.notify(IoEvent::IngressStarted(Box::new(pb::IngressInfo {
            ingress_id: "IN_saturated".into(),
            room_name: "saturated".into(),
            ..Default::default()
        })));
        notifier.stop(true).await;
        let kinds = lifecycle_records(&cap)
            .iter()
            .map(|ev| ev.r#type)
            .collect::<Vec<_>>();
        eprintln!(
            "telemetry queue-full witness {{\"posts\":{},\"max_depth\":{},\"lifecycle\":{:?}}}",
            recv.hits(),
            cfg.max_depth,
            kinds
        );
        assert_eq!(
            kinds,
            vec![AnalyticsEventType::IngressStarted as i32],
            "the analytics leg runs even when the webhook queue is full"
        );
        assert_eq!(recv.hits(), 0);
    }

    #[test]
    fn all_seven_egress_request_arms_supply_only_their_own_extra_webhooks() {
        let webhooks = vec![pb::WebhookConfig {
            url: "https://fixture.example".into(),
            signing_key: "fixture-key".into(),
            ..Default::default()
        }];
        let arms = [
            pb::egress_info::Request::Egress(pb::StartEgressRequest {
                webhooks: webhooks.clone(),
                ..Default::default()
            }),
            pb::egress_info::Request::Replay(pb::ExportReplayRequest {
                webhooks: webhooks.clone(),
                ..Default::default()
            }),
            pb::egress_info::Request::RoomComposite(pb::RoomCompositeEgressRequest {
                webhooks: webhooks.clone(),
                ..Default::default()
            }),
            pb::egress_info::Request::Web(pb::WebEgressRequest {
                webhooks: webhooks.clone(),
                ..Default::default()
            }),
            pb::egress_info::Request::Participant(pb::ParticipantEgressRequest {
                webhooks: webhooks.clone(),
                ..Default::default()
            }),
            pb::egress_info::Request::TrackComposite(pb::TrackCompositeEgressRequest {
                webhooks: webhooks.clone(),
                ..Default::default()
            }),
            pb::egress_info::Request::Track(pb::TrackEgressRequest {
                webhooks: webhooks.clone(),
                ..Default::default()
            }),
        ];
        for arm in arms {
            let info = pb::EgressInfo {
                request: Some(arm),
                ..Default::default()
            };
            assert_eq!(egress_webhooks(&info), webhooks.as_slice());
        }
        assert!(egress_webhooks(&pb::EgressInfo::default()).is_empty());
    }
}
