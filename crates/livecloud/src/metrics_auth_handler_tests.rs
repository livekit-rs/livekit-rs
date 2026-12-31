//! Actual production handler, real socket-free RuntimeDeps, actual fixed Go21.
//! No router replacement, mock response, listener, worker, or room actor.
use super::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

struct LocalProbe;
impl lk_config::netdetect::NetProbe for LocalProbe {
    fn local_addresses(&self) -> Vec<std::net::IpAddr> {
        vec![std::net::Ipv4Addr::LOCALHOST.into()]
    }
    fn external_ip(&self, _: &[String], _: bool) -> Result<std::net::IpAddr, String> {
        panic!("handler-only config must not discover external IP")
    }
    fn sleep(&self, _: std::time::Duration) {
        panic!("handler-only config must not retry discovery")
    }
}

#[tokio::test]
async fn actual_handler_matches_fixed_go21_for_all_17_wire_headers() {
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(include_str!("metrics_auth_fixtures/cases.json")).unwrap();
    let rows: Vec<serde_json::Value> =
        include_str!("metrics_auth_fixtures/fixed-go21-actual.jsonl")
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
    let case_ids: BTreeSet<_> = cases
        .iter()
        .map(|case| case["id"].as_str().unwrap())
        .collect();
    let source: BTreeMap<_, _> = rows
        .iter()
        .map(|row| (row["id"].as_str().unwrap(), row))
        .collect();
    assert_eq!(cases.len(), 21);
    assert_eq!(rows.len(), 21);
    assert_eq!(case_ids.len(), 21);
    assert_eq!(source.len(), 21);
    assert_eq!(case_ids, source.keys().copied().collect());
    let info = lk_config::ProgramInfo {
        binary_name: "livecloud".into(),
        product_version: "test".into(),
        compat_version: "1.13.10",
    };
    let args = ["livecloud", "--dev", "--node-ip", "127.0.0.1"]
        .into_iter()
        .map(Into::into)
        .collect();
    let config =
        match lk_config::parse_with_probe(args, &lk_config::Env::default(), &info, &LocalProbe)
            .unwrap()
        {
            lk_config::EntryAction::RunServer(loaded) => loaded.server,
            other => panic!("expected real normalized configuration: {other:?}"),
        };
    let net = rtc_runtime::net::NetRouter::start(rtc_runtime::net::NetConfig {
        udp_enabled: false,
        udp_port: None,
        port_range: (0, 0),
        tcp_port: None,
        interfaces: vec![],
    })
    .await
    .unwrap();
    let manager = RoomManager::new(rtc_runtime::RuntimeDeps {
        config: Arc::new(config),
        net: net.clone(),
        events: Arc::new(rtc_core::events::NullSink),
        data: Arc::new(lk_compat::data::LiveKitDataHandler::new(Arc::new(
            lk_compat::rpc::RpcRegistry::new(),
        ))),
    });
    assert_eq!(manager.node_stats().rooms, 0);
    let mut observed = BTreeSet::new();
    for case in &cases {
        if case["wire_http"] != true {
            continue;
        }
        let id = case["id"].as_str().unwrap();
        assert!(observed.insert(id), "duplicate wire case {id}");
        let expected = source[id];
        let mut headers = HeaderMap::new();
        if let Some(values) = case
            .get("header_values")
            .and_then(serde_json::Value::as_array)
        {
            for value in values {
                headers.append(
                    header::AUTHORIZATION,
                    axum::http::HeaderValue::from_bytes(value.as_str().unwrap().as_bytes())
                        .unwrap(),
                );
            }
        } else if let Some(value) = case["authorization"].as_str() {
            headers.append(
                header::AUTHORIZATION,
                axum::http::HeaderValue::from_bytes(value.as_bytes()).unwrap(),
            );
        }
        // Call the real endpoint, including its actual authorization, registry
        // construction, node_stats consumer, text encoder and response builder.
        let response = metrics(
            State(MetricsState {
                manager: manager.clone(),
                node_id: "owned-handler-node".into(),
                // Empty on purpose: the families must appear even for a node that
                // never dispatched, as the pinned Go binary does.
                webhook: Arc::new(WebhookStats::new()),
                twirp: Arc::new(lk_compat::twirp::stats::TwirpStats::new()),
                streams: Arc::default(),
                basic_auth: Some((
                    case["username"].as_str().unwrap().into(),
                    case["password"].as_str().unwrap().into(),
                )),
            }),
            headers,
        )
        .await;
        assert_eq!(
            u64::from(response.status().as_u16()),
            expected["status"].as_u64().unwrap(),
            "status {id}"
        );
        assert_eq!(
            response
                .headers()
                .get(header::WWW_AUTHENTICATE)
                .map(|h| h.to_str().unwrap())
                .unwrap_or(""),
            expected["www_authenticate"].as_str().unwrap(),
            "challenge {id}"
        );
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .map(|h| h.to_str().unwrap())
            .unwrap_or("")
            .to_owned();
        let body = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        if expected["downstream_called"].as_bool().unwrap() {
            assert_eq!(
                content_type, "application/openmetrics-text; version=1.0.0; charset=utf-8",
                "real metrics type {id}"
            );
            let text = std::str::from_utf8(&body).unwrap();
            assert!(
                text.contains("# HELP livekit_room_total Rooms on this node"),
                "actual registry HELP {id}"
            );
            assert!(
                text.contains(
                    "livekit_room_total{node_id=\"owned-handler-node\",node_type=\"SERVER\"} 0"
                ),
                "actual zero-room node_stats carries Go's const label pair {id}"
            );
            assert!(
                text.ends_with("# EOF\n"),
                "complete actual OpenMetrics {id}"
            );
        } else {
            assert_eq!(
                content_type,
                expected["content_type"].as_str().unwrap(),
                "401 content type {id}"
            );
            assert_eq!(
                body.len() as u64,
                expected["body_length"].as_u64().unwrap(),
                "401 body length {id}"
            );
            assert!(body.is_empty(), "401 body remains empty {id}");
        }
    }
    assert_eq!(observed.len(), 17);
    assert_eq!(
        observed,
        cases
            .iter()
            .filter(|case| case["wire_http"] == true)
            .map(|case| case["id"].as_str().unwrap())
            .collect()
    );
    assert_eq!(
        manager.node_stats().rooms,
        0,
        "handler must not manufacture rooms"
    );
    manager.close_all().await;
    net.shutdown_and_wait().await;
}

#[tokio::test]
async fn forward_stats_shared_collector_reaches_actual_metrics_handler_and_node_protobuf() {
    let info = lk_config::ProgramInfo {
        binary_name: "livecloud".into(),
        product_version: "test".into(),
        compat_version: "1.13.10",
    };
    let args = [
        "livecloud",
        "--dev",
        "--node-ip",
        "127.0.0.1",
        "--config-body",
        "rtc: {forward_stats: {summary_interval: 10s, report_interval: 10s, report_window: 30s}}",
    ]
    .into_iter()
    .map(Into::into)
    .collect();
    let lk_config::EntryAction::RunServer(loaded) =
        lk_config::parse_with_probe(args, &lk_config::Env::default(), &info, &LocalProbe).unwrap()
    else {
        panic!("actual server config")
    };
    let collector = loaded.server.rtc.forward_stats.as_ref().unwrap().clone();
    let net = rtc_runtime::net::NetRouter::start(rtc_runtime::net::NetConfig {
        udp_enabled: false,
        udp_port: None,
        port_range: (0, 0),
        tcp_port: None,
        interfaces: vec![],
    })
    .await
    .unwrap();
    let manager = RoomManager::new(rtc_runtime::RuntimeDeps {
        config: Arc::new(loaded.server),
        net: net.clone(),
        events: Arc::new(rtc_core::events::NullSink),
        data: Arc::new(lk_compat::data::LiveKitDataHandler::new(Arc::new(
            lk_compat::rpc::RpcRegistry::new(),
        ))),
    });
    let now = std::time::Instant::now();
    // The same two admitted packets, now with the fan-out cost a real cohort of 50
    // subscriber writes took: `UpdateForwarded` records both halves in one sample.
    collector.record_forward_samples_with_processing(
        now + std::time::Duration::from_millis(5),
        Some(400_000 / 50),
        [now, now + std::time::Duration::from_millis(4)],
    );
    collector.tick(now + std::time::Duration::from_secs(10));
    assert_eq!(manager.node_stats().forward_stats.latency_ns, 5_000_000);
    let sampler = crate::node_stats::Sampler::new(
        manager.clone(),
        std::time::Duration::from_secs(1),
        vec![],
        false,
    )
    .unwrap();
    let host_sampler = crate::node_stats::Sampler::new(
        manager.clone(),
        std::time::Duration::from_secs(1),
        vec![],
        true,
    )
    .unwrap();
    let host_proto = lk_compat::routing::NodeStatsProvider::sample(&host_sampler, 0, 1).unwrap();
    // SPEC-0079 U1a: `node_stats.host_cpu` reports the real host core count and a bounded load,
    // never a count truncated to 0 — the NodeStats source-selection consumer.
    assert!(
        host_proto.num_cpus > 0,
        "host_cpu must report a positive host core count"
    );
    assert!(
        (0.0..=1.0).contains(&host_proto.cpu_load),
        "host_cpu cpu_load stays within [0,1]: {}",
        host_proto.cpu_load
    );
    let proto = lk_compat::routing::NodeStatsProvider::sample(&sampler, 0, 1).unwrap();
    assert_eq!(
        proto.forward_latency, 5_000_000,
        "actual runtime→node sampler→official protobuf consumer"
    );
    // `node.go:176-177` publishes both report gauges into the same NodeStats message.
    assert_eq!(
        proto.forward_processing_per_write, 8_000,
        "the mean of the per-write samples rides the node report"
    );
    let webhook = Arc::new(WebhookStats::new());
    webhook.inc_send_outcome(true);
    webhook.record_queue_length(1);
    let response = metrics(
        State(MetricsState {
            manager: manager.clone(),
            node_id: "ND_forward_owned".into(),
            webhook: webhook.clone(),
            twirp: Arc::new(lk_compat::twirp::stats::TwirpStats::new()),
            streams: Arc::default(),
            basic_auth: None,
        }),
        HeaderMap::new(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 1_000_000)
        .await
        .unwrap();
    let body = std::str::from_utf8(&bytes).unwrap();
    // The unauthenticated production handler renders the webhook families from the
    // live notifier state, not only the pure helper of `webhook_series_tests`.
    assert!(body.contains("livekit_webhook_dispatch_total{node_id=\"ND_forward_owned\",node_type=\"SERVER\",reason=\"\",status=\"success\"} 1\n"));
    assert!(body.contains(
        "livekit_webhook_queue_length_count{node_id=\"ND_forward_owned\",node_type=\"SERVER\"} 1\n"
    ));
    assert!(body.contains(
        "livekit_forward_latency{node_id=\"ND_forward_owned\",node_type=\"SERVER\"} 5000000\n"
    ));
    assert!(body.contains(
        "livekit_forward_latency_ns_count{node_id=\"ND_forward_owned\",node_type=\"SERVER\"} 2\n"
    ));
    assert!(body.contains("livekit_forward_latency_ns_sum{node_id=\"ND_forward_owned\",node_type=\"SERVER\"} 6000000\n"));
    // The unauthenticated handler is the only reader of the per-write family, and it
    // renders the collector's cumulative buckets rather than replaying them.
    assert!(body.contains(
        "livekit_forward_processing_per_write{node_id=\"ND_forward_owned\",node_type=\"SERVER\"} 8000\n"
    ));
    assert!(body.contains("livekit_forward_processing_per_write_ns_bucket{node_id=\"ND_forward_owned\",node_type=\"SERVER\",le=\"8000\"} 2\n"));
    assert!(body.contains("livekit_forward_processing_per_write_ns_bucket{node_id=\"ND_forward_owned\",node_type=\"SERVER\",le=\"6000\"} 0\n"));
    assert!(body.contains(
        "livekit_forward_processing_per_write_ns_count{node_id=\"ND_forward_owned\",node_type=\"SERVER\"} 2\n"
    ));
    assert_eq!(
        manager.node_stats().rooms,
        0,
        "collector/handler does not invent a media room"
    );
    manager.close_all().await;
    net.shutdown_and_wait().await;
    let stopped = collector.snapshot().histogram_count;
    collector.record_forward_samples(now, [now]);
    std::thread::sleep(std::time::Duration::from_millis(2));
    assert_eq!(
        collector.snapshot().histogram_count,
        stopped,
        "runtime shutdown joined its collector worker"
    );
}

// ---------------------------------------------------------------------------
// SPEC-0079 U1a — `livekit_room_included_total`.
//
// Actual handler + actual RoomManager node_stats consumer; no mock gauge. Mirrors
// upstream rooms_included.go: the metric is exported only when the regex is set,
// counts active rooms whose name does NOT match, and leaves room_total alone.
// ---------------------------------------------------------------------------

async fn handler_manager(config_body: &str) -> (RoomManager, rtc_runtime::net::NetRouter) {
    let info = lk_config::ProgramInfo {
        binary_name: "livecloud".into(),
        product_version: "test".into(),
        compat_version: "1.13.10",
    };
    let args = [
        "livecloud",
        "--dev",
        "--node-ip",
        "127.0.0.1",
        "--config-body",
        config_body,
    ]
    .into_iter()
    .map(Into::into)
    .collect();
    let lk_config::EntryAction::RunServer(loaded) =
        lk_config::parse_with_probe(args, &lk_config::Env::default(), &info, &LocalProbe).unwrap()
    else {
        panic!("actual server config")
    };
    let net = rtc_runtime::net::NetRouter::start(rtc_runtime::net::NetConfig {
        udp_enabled: false,
        udp_port: None,
        port_range: (0, 0),
        tcp_port: None,
        interfaces: vec![],
    })
    .await
    .unwrap();
    let manager = RoomManager::new(rtc_runtime::RuntimeDeps {
        config: Arc::new(loaded.server),
        net: net.clone(),
        events: Arc::new(rtc_core::events::NullSink),
        data: Arc::new(lk_compat::data::LiveKitDataHandler::new(Arc::new(
            lk_compat::rpc::RpcRegistry::new(),
        ))),
    });
    (manager, net)
}

async fn scrape(manager: &RoomManager, node_id: &str) -> String {
    let response = metrics(
        State(MetricsState {
            manager: manager.clone(),
            node_id: node_id.into(),
            webhook: Arc::new(WebhookStats::new()),
            twirp: Arc::new(lk_compat::twirp::stats::TwirpStats::new()),
            streams: Arc::default(),
            basic_auth: None,
        }),
        HeaderMap::new(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    String::from_utf8(bytes.to_vec()).unwrap()
}

#[tokio::test]
async fn room_exclude_regex_gates_the_included_metric_across_room_lifecycle() {
    use rtc_core::ids::{ProjectId, RoomKey};
    let (manager, net) =
        handler_manager("prometheus: {room_exclude_regex: \"^(loadtest|healthcheck)-\"}").await;

    for name in ["interview-1", "loadtest-42", "healthcheck-a"] {
        manager
            .create_room(
                RoomKey::new(ProjectId::local(), name),
                rtc_runtime::CreateRoomOptions::default(),
            )
            .await
            .unwrap();
    }
    let stats = manager.node_stats();
    assert_eq!(stats.rooms, 3, "all rooms still count toward room_total");
    assert_eq!(
        stats.rooms_included,
        Some(1),
        "only the non-matching name is counted included"
    );

    let body = scrape(&manager, "ND_incl").await;
    assert!(
        body.contains("livekit_room_total{node_id=\"ND_incl\",node_type=\"SERVER\"} 3"),
        "room_total must stay the full count: {body}"
    );
    assert!(
        body.contains(
            "# HELP livekit_room_included_total Number of active rooms whose name does not match prometheus.room_exclude_regex"
        ),
        "included HELP must be present: {body}"
    );
    assert!(
        body.contains("livekit_room_included_total{node_id=\"ND_incl\",node_type=\"SERVER\"} 1"),
        "included gauge must report the single non-matching room with node_id + node_type: {body}"
    );

    manager
        .delete_room(&RoomKey::new(ProjectId::local(), "interview-1"))
        .await
        .unwrap();
    let stats = manager.node_stats();
    assert_eq!(stats.rooms, 2, "the two excluded rooms keep counting toward room_total");
    assert_eq!(
        stats.rooms_included,
        Some(0),
        "closing the included room drops the gauge to zero"
    );
    let body = scrape(&manager, "ND_incl").await;
    assert!(
        body.contains("livekit_room_total{node_id=\"ND_incl\",node_type=\"SERVER\"} 2"),
        "{body}"
    );
    assert!(
        body.contains("livekit_room_included_total{node_id=\"ND_incl\",node_type=\"SERVER\"} 0"),
        "{body}"
    );

    manager.close_all().await;
    net.shutdown_and_wait().await;
}

#[tokio::test]
async fn included_metric_is_absent_without_a_regex_and_room_total_is_unaffected() {
    use rtc_core::ids::{ProjectId, RoomKey};
    let (manager, net) = handler_manager("rtc: {use_ice_lite: true}").await;
    manager
        .create_room(
            RoomKey::new(ProjectId::local(), "any-room"),
            rtc_runtime::CreateRoomOptions::default(),
        )
        .await
        .unwrap();
    let stats = manager.node_stats();
    assert_eq!(stats.rooms, 1);
    assert_eq!(
        stats.rooms_included, None,
        "an unset pattern exports nothing (upstream no-op)"
    );
    let body = scrape(&manager, "ND_nop").await;
    assert!(
        !body.contains("livekit_room_included_total"),
        "no regex must not register the gauge: {body}"
    );
    assert!(
        body.contains("livekit_room_total{node_id=\"ND_nop\",node_type=\"SERVER\"} 1"),
        "room_total is unaffected by the missing pattern: {body}"
    );
    manager.close_all().await;
    net.shutdown_and_wait().await;
}

/// SPEC-0079 A1/A3: upstream registers every node collector with the const label pair
/// `node_id` + `node_type` (`pkg/telemetry/prometheus/rooms.go:63-95`, `node.go:60,70`), so
/// no exported `livekit_*` series may carry `node_id` alone. A3 additionally retires the
/// four unlabelled active-room packet gauges in favour of the labelled
/// `livekit_packet_bytes` family that shares their data.
#[tokio::test]
async fn node_series_carry_the_source_const_label_pair() {
    use rtc_core::ids::{ProjectId, RoomKey};
    let (manager, net) = handler_manager("rtc: {use_ice_lite: true}").await;
    manager
        .create_room(
            RoomKey::new(ProjectId::local(), "label-room"),
            rtc_runtime::CreateRoomOptions::default(),
        )
        .await
        .unwrap();
    let body = scrape(&manager, "ND_pair").await;
    let without_node_type: Vec<&str> = body
        .lines()
        .filter(|line| line.starts_with("livekit_") && line.contains("{node_id=\""))
        .filter(|line| !line.contains("node_type=\"SERVER\""))
        .collect();
    assert!(
        without_node_type.is_empty(),
        "every node series must carry node_id + node_type: {without_node_type:?}"
    );
    for retired in [
        "livekit_packet_bytes_in",
        "livekit_packet_bytes_out",
        "livekit_packet_total_in",
        "livekit_packet_total_out",
    ] {
        assert!(
            !body.contains(retired),
            "{retired} duplicates the labelled livekit_packet_bytes family: {body}"
        );
    }
    manager.close_all().await;
    net.shutdown_and_wait().await;
}

/// SPEC-0079 U1 A4: `livekit_track_published_total` and `livekit_track_subscribed_total` are
/// `kind`-labelled GaugeVec children (`pkg/telemetry/prometheus/rooms.go:84-95`) that do not exist
/// until their first mutation. The pinned binary proves it by exporting neither family on an idle
/// process (`~/Library/Caches/livekit-artifacts/u1-a2a4-20261217/a24.go.idle.txt`), where Rust used
/// to answer with an unlabelled `0`. Through the real handler, so the registry path is covered too.
#[tokio::test]
async fn track_kind_gauges_stay_absent_until_a_track_creates_a_child() {
    use rtc_core::ids::{ProjectId, RoomKey};
    let (manager, net) = handler_manager("rtc: {use_ice_lite: true}").await;
    for family in [
        "livekit_track_published_total",
        "livekit_track_subscribed_total",
    ] {
        let body = scrape(&manager, "ND_track_idle").await;
        assert!(
            !body.contains(family),
            "no HELP, TYPE or series before the first child: {family}"
        );
    }
    // A live room with no publication is still no child: the counts come from tracks, not rooms.
    manager
        .create_room(
            RoomKey::new(ProjectId::local(), "track-room"),
            rtc_runtime::CreateRoomOptions::default(),
        )
        .await
        .unwrap();
    let stats = manager.node_stats();
    assert_eq!((stats.tracks_in, stats.tracks_out), (0, 0));
    assert!(
        stats.tracks_in_kinds.is_empty() && stats.tracks_out_kinds.is_empty(),
        "an empty room must not pre-seed a kind"
    );
    let body = scrape(&manager, "ND_track_idle").await;
    assert!(
        !body.contains("livekit_track_published_total")
            && !body.contains("livekit_track_subscribed_total"),
        "a room without tracks still exports neither family: {body}"
    );
    assert!(
        !body.contains("livekit_track_published_total{node_id="),
        "the unlabelled scalar the registry used to render must be gone: {body}"
    );
    manager.close_all().await;
    net.shutdown_and_wait().await;
}

/// SPEC-0079 U1 A2: `livekit_nack_total` is a `direction`/`country` labelled CounterVec
/// (`packets.go:88-93`) whose children are created one at a time, so an idle process must not
/// answer with the unlabelled `livekit_nack_total{node_id=…,node_type="SERVER"} 0` gauge that the
/// registry used to render. Exercised through the real handler, and across a room that is created
/// then closed without ever exchanging a NACK: neither step may create a child, and removing the
/// room may not move the process counters in either direction.
#[tokio::test]
async fn nack_family_stays_absent_until_a_direction_has_a_count() {
    use rtc_core::ids::{ProjectId, RoomKey};
    let (manager, net) = handler_manager("rtc: {use_ice_lite: true}").await;
    let body = scrape(&manager, "ND_nack_idle").await;
    assert!(
        !body.contains("livekit_nack_total"),
        "no HELP, TYPE or series before the first child: {body}"
    );
    manager
        .create_room(
            RoomKey::new(ProjectId::local(), "nack-room"),
            rtc_runtime::CreateRoomOptions::default(),
        )
        .await
        .unwrap();
    let live = manager.node_stats();
    assert_eq!(
        (live.nacks_incoming, live.nacks_outgoing),
        (0, 0),
        "a room without NACK feedback must not pre-seed a direction"
    );
    let body = scrape(&manager, "ND_nack_idle").await;
    assert!(
        !body.contains("livekit_nack_total"),
        "an empty room is still no child: {body}"
    );
    assert!(
        !body.contains("NACKs in active rooms"),
        "the retired active-room gauge help must be gone: {body}"
    );
    manager.close_all().await;
    let closed = manager.node_stats();
    assert_eq!(
        (closed.rooms, closed.nacks_incoming, closed.nacks_outgoing),
        (0, 0, 0)
    );
    let body = scrape(&manager, "ND_nack_idle").await;
    assert!(
        !body.contains("livekit_nack_total"),
        "closing the room cannot conjure a child: {body}"
    );
    net.shutdown_and_wait().await;
}

/// The three single histograms this unit adds are registered at Init (`quality.go:29-45`,
/// `rooms.go:65-72`), so an untouched node exports every bucket at zero instead of hiding the
/// family — unlike the `*Vec` counters, which stay absent until their first child. `livekit_room_duration_seconds`
/// is the one a control-plane-only test can move: closing a room books exactly one observation
/// (`roommanager.go:733` -> `rooms.go:200-206`), and a process-lifetime histogram keeps it after
/// the room is gone. Nothing here may invent a quality observation without a probe.
#[tokio::test]
async fn quality_and_duration_histograms_exist_at_init_and_outlive_their_room() {
    use rtc_core::ids::{ProjectId, RoomKey};
    let (manager, net) = handler_manager("rtc: {use_ice_lite: true}").await;
    let labels = "node_id=\"ND_f8_hist\",node_type=\"SERVER\"";
    let body = scrape(&manager, "ND_f8_hist").await;
    for family in [
        "livekit_quality_rating",
        "livekit_quality_score",
        "livekit_room_duration_seconds",
    ] {
        assert!(
            body.contains(&format!("# TYPE {family} histogram")),
            "{family} is registered at Init, so it exports before its first observation: {body}"
        );
        assert!(
            body.contains(&format!("{family}_count{{{labels}}} 0")),
            "{family} must show an empty count on an idle node: {body}"
        );
    }
    assert!(
        body.contains(&format!(
            "livekit_room_duration_seconds_bucket{{{labels},le=\"5\"}} 0"
        )),
        "the ten configured bounds plus +Inf are all present at zero: {body}"
    );
    for feature in ["PTF_FRAME_ID", "PTF_USER_DATA", "PTF_USER_TIMESTAMP"] {
        assert!(
            body.contains(&format!(
                "livekit_track_packet_trailer_feature_total{{feature=\"{feature}\",{labels}}} 0"
            )),
            "{feature} is pre-created by `initRoomStats`: {body}"
        );
    }
    assert!(
        !body.contains("feature=\"UNKNOWN\""),
        "UNKNOWN is a lazy child, absent until an unmapped feature appears: {body}"
    );

    manager
        .create_room(
            RoomKey::new(ProjectId::local(), "f8-hist-room"),
            rtc_runtime::CreateRoomOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(manager.node_stats().room_duration.count, 0);
    manager.close_all().await;
    let closed = manager.node_stats().room_duration;
    assert_eq!(
        closed.count, 1,
        "one closed room is exactly one RoomEnded observation"
    );
    assert!(
        closed.sum_s > 0.0 && closed.sum_s < 5.0,
        "a millisecond-lived room: {closed:?}"
    );
    let body = scrape(&manager, "ND_f8_hist").await;
    assert!(
        body.contains(&format!(
            "livekit_room_duration_seconds_bucket{{{labels},le=\"5\"}} 1"
        )),
        "the observation lands in the inclusive le=5 bucket: {body}"
    );
    assert!(
        body.contains(&format!(
            "livekit_room_duration_seconds_count{{{labels}}} 1"
        )),
        "the count outlives the room that produced it: {body}"
    );
    assert!(
        body.contains(&format!("livekit_quality_rating_count{{{labels}}} 0")),
        "a room with no participant and no quality probe may not record a rating: {body}"
    );
    assert!(
        body.contains(&format!("livekit_track_packet_trailer_total{{{labels}}} 0")),
        "no published video track means the live gauge is zero, not absent: {body}"
    );
    net.shutdown_and_wait().await;
}
