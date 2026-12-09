//! Reachability of the webhook-driven analytics path from the ordinary livecloud
//! startup, as opposed to a test that injects a collector.
//!
//! The notifier is built here exactly as `run()` builds it
//! (`crates/livecloud/src/server.rs:489-500`), from a config parsed by the real
//! entry point, so these assertions describe the shipped node rather than a
//! fixture: the config surface has no analytics receiver key, and the startup
//! construction discards every analytics event. `attach_analytics` is the only
//! way out, and it is a public call a downstream embedder makes.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use lk_compat::auth::KeyStore;
use lk_compat::webhook::WebhookNotifier;
use lk_compat::webhook::analytics::{AnalyticsSink, NullAnalytics};
use lk_config::{EntryAction, Env, LoadedConfig, ProgramInfo};
use lk_protocol::livekit::{AnalyticsEvent, AnalyticsEventType, Room, WebhookEvent};

/// One webhook destination per parsed config; the ports never bind because these
/// tests only construct the notifier.
fn load(body: &str) -> Result<Box<LoadedConfig>, String> {
    let media = TcpListener::bind("127.0.0.1:0")
        .expect("reserve a media port for the fixture config")
        .local_addr()
        .expect("fixture media addr")
        .port();
    let info = ProgramInfo {
        binary_name: "livecloud".into(),
        product_version: "test".into(),
        compat_version: crate::COMPAT_VERSION,
    };
    let argv = vec![
        "livecloud".into(),
        "--dev".into(),
        "--config-body".into(),
        format!(
            "{body}rtc:\n  node_ip: 127.0.0.1\n  tcp_port: {media}\n  udp_port: {}\n",
            media + 1
        )
        .into(),
    ];
    match lk_config::parse(argv, &Env::default(), &info) {
        Ok(EntryAction::RunServer(cfg)) => Ok(cfg),
        Ok(other) => Err(format!("unexpected entry action {other:?}")),
        Err(err) => Err(err.to_string()),
    }
}

fn webhook_body(url: &str) -> String {
    format!("keys:\n  devkey: secret\nwebhook:\n  api_key: devkey\n  urls:\n  - {url}\n")
}

/// A webhook destination we own: it records POSTs and always answers 200.
fn sink() -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind webhook sink");
    let addr = listener.local_addr().expect("sink addr");
    let hits = Arc::new(AtomicUsize::new(0));
    let counted = hits.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf);
            counted.fetch_add(1, Ordering::SeqCst);
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n");
        }
    });
    (format!("http://{addr}/hook"), hits)
}

fn notifier_from(cfg: &LoadedConfig) -> WebhookNotifier {
    // The binary installs this during `livecloud::init` (`crates/livecloud/src/lib.rs:47`);
    // a unit test builds the notifier directly, so it installs it the same way.
    let _ = rtc_tls::crypto_provider().install_default();
    WebhookNotifier::new(
        &cfg.server.webhook,
        Arc::new(KeyStore::new(vec![("devkey".into(), "secret".into())])),
        cfg.server.room.enable_full_room_in_webhooks,
    )
    .expect("the notifier run() builds must build here too")
}

fn event(name: &str) -> WebhookEvent {
    WebhookEvent {
        event: name.into(),
        room: Some(Room {
            name: "reach".into(),
            sid: "RM_reach".into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[test]
fn the_config_entry_point_rejects_an_analytics_receiver_key() {
    let (url, _hits) = sink();
    let valid = webhook_body(&url);
    assert!(load(&valid).is_ok(), "the fixture config itself must load");
    // Upstream's `Config` (pkg/config/config.go:78-119) has no analytics or
    // telemetry receiver key, and `NewAnalyticsService` discards its config
    // argument (pkg/telemetry/analyticsservice.go:66-71), so there is no knob
    // here to project either.
    let with_key = valid.replace(
        "  api_key: devkey",
        "  analytics:\n    enabled: true\n  api_key: devkey",
    );
    let err = load(&with_key).expect_err("an analytics leaf must not load");
    assert!(
        err.contains("analytics"),
        "rejection must name the key, got {err}"
    );
}

#[tokio::test]
async fn startup_builds_a_notifier_that_discards_every_analytics_event() {
    let (url, hits) = sink();
    let cfg = load(&webhook_body(&url)).expect("load webhook config");
    let notifier = notifier_from(&cfg);
    assert!(
        notifier.analytics_slot().detached(),
        "the startup construction must not carry a collector"
    );
    notifier.notify_webhook(event("room_started"));
    notifier.stop(true).await;
    // The dispatch really ran, so the silence below is a choice and not an
    // unfinished send.
    assert_eq!(hits.load(Ordering::SeqCst), 1, "webhook must reach its URL");
    assert_eq!(notifier.delivered_count(), 1);
    assert!(
        notifier.analytics_slot().detached(),
        "delivering must not attach a collector on its own"
    );
}

#[tokio::test]
async fn a_collector_attached_from_this_crate_receives_the_events() {
    #[derive(Default)]
    struct Capture {
        events: std::sync::Mutex<Vec<AnalyticsEvent>>,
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
        fn events(&self) -> Vec<AnalyticsEvent> {
            self.events
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone()
        }

        fn kinds(&self) -> Vec<i32> {
            self.events().iter().map(|e| e.r#type).collect()
        }
    }

    let (url, hits) = sink();
    let cfg = load(&webhook_body(&url)).expect("load webhook config");

    // A collector attached through the public API receives what the node dispatched.
    let notifier = notifier_from(&cfg);
    let cap = Arc::new(Capture::default());
    notifier.attach_analytics(cap.clone());
    assert!(!notifier.analytics_slot().detached());
    notifier.notify_webhook(event("room_started"));
    notifier.stop(true).await;
    assert_eq!(
        hits.load(Ordering::SeqCst),
        1,
        "the webhook must reach its URL"
    );
    assert_eq!(cap.kinds(), vec![AnalyticsEventType::Webhook as i32]);
    let collected = cap.events();
    let whi = collected[0].webhook.as_ref().expect("the WEBHOOK payload");
    assert_eq!(whi.url, url);
    assert_eq!(whi.event, "room_started");
    assert!(!whi.is_dropped && whi.num_dropped == 0);

    // `NullAnalytics` is nameable downstream, so an embedder can attach the upstream
    // no-op intake (pkg/telemetry/analyticsservice.go:45-50) instead of a collector.
    let muted = notifier_from(&cfg);
    muted.attach_analytics(Arc::new(NullAnalytics));
    assert!(
        !muted.analytics_slot().detached(),
        "a null intake is still an intake"
    );
    muted.notify_webhook(event("room_finished"));
    muted.stop(true).await;
    assert_eq!(hits.load(Ordering::SeqCst), 2);
    assert_eq!(
        cap.kinds(),
        vec![AnalyticsEventType::Webhook as i32],
        "the first notifier keeps its own intake"
    );
}
