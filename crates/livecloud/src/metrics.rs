//! Prometheus endpoint (`prometheus.port`). Node-level series in the text
//! exposition format; labels are bounded (no room/participant ids, §9).

use std::borrow::Cow;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use lk_compat::webhook::stats::{QUEUE_LENGTH_BUCKETS, WebhookSnapshot, WebhookStats};
use prometheus_client::encoding::text::encode;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::registry::Registry;
use rtc_runtime::RoomManager;

#[derive(Clone)]
struct MetricsState {
    manager: RoomManager,
    basic_auth: Option<(String, String)>,
    node_id: String,
    webhook: Arc<WebhookStats>,
    twirp: Arc<lk_compat::twirp::stats::TwirpStats>,
    streams: Arc<lk_compat::data::stream_stats::StreamStats>,
}

pub fn router(
    manager: RoomManager,
    basic_auth: Option<(String, String)>,
    node_id: String,
    webhook: Arc<WebhookStats>,
    twirp: Arc<lk_compat::twirp::stats::TwirpStats>,
    streams: Arc<lk_compat::data::stream_stats::StreamStats>,
) -> Router {
    // `pkg/service/server.go:153-168` hands the exposition handler (`:154`) straight to
    // `&http.Server{Handler: promHandler}` (`:165-167`), with the optional negroni BasicAuth stack
    // wrapped around that same object (`:156-159`). There is no mux on this listener, so the handler
    // *is* the whole routing table. A `.route("/metrics", get(metrics))` table would answer 404 for
    // `/`, for a proxy-forwarded prefix and for a trailing slash, and 405 for every method but GET —
    // measured on the pinned oracle in `tests/interop/prom-listener-route-policy/run-pair.py`.
    Router::new().fallback(listener).with_state(MetricsState {
        manager,
        basic_auth,
        node_id,
        webhook,
        twirp,
        streams,
    })
}

/// `net/http` answers `OPTIONS *` in `serverHandler.ServeHTTP`, ahead of the wrapped handler and
/// therefore ahead of the BasicAuth wrapper: the general-form target never reaches the exposition,
/// and the answer is an implicit 200 carrying `Content-Length: 0` and no content type
/// (`globalOptionsHandler.ServeHTTP` sets that header and writes nothing else).
async fn listener(
    method: Method,
    uri: Uri,
    State(st): State<MetricsState>,
    headers: HeaderMap,
) -> Response {
    if method == Method::OPTIONS && uri.path() == "*" {
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_LENGTH, 0)
            .body(Body::empty())
            .expect("valid general-form OPTIONS answer");
    }
    metrics(State(st), headers).await
}

// Go Request.BasicAuth uses a case-insensitive ASCII scheme and the
// non-strict StdEncoding decoder (CR/LF ignored; nonzero pad bits accepted).
// Compare decoded credential bytes: no Unicode replacement or normalization.
fn authorized_bytes(auth: &[u8], expected: &(String, String)) -> bool {
    if auth.len() < 6 || !auth[..6].eq_ignore_ascii_case(b"Basic ") {
        return false;
    }
    let encoded: Vec<u8> = auth[6..]
        .iter()
        .copied()
        .filter(|byte| *byte != b'\r' && *byte != b'\n')
        .collect();
    let decoder = base64::engine::general_purpose::GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        base64::engine::general_purpose::GeneralPurposeConfig::new()
            .with_decode_allow_trailing_bits(true),
    );
    let Ok(decoded) = decoder.decode(encoded) else {
        return false;
    };
    let Some(colon) = decoded.iter().position(|byte| *byte == b':') else {
        return false;
    };
    decoded[..colon] == *expected.0.as_bytes() && decoded[colon + 1..] == *expected.1.as_bytes()
}

fn authorized(headers: &HeaderMap, expected: &(String, String)) -> bool {
    headers
        .get(header::AUTHORIZATION)
        .is_some_and(|value| authorized_bytes(value.as_bytes(), expected))
}

async fn metrics(State(st): State<MetricsState>, headers: HeaderMap) -> Response {
    if let Some(cred) = &st.basic_auth
        && !authorized(&headers, cred)
    {
        return (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Basic realm=\"Protected Area\"")],
        )
            .into_response();
    }
    let s = st.manager.node_stats();
    let mut registry = Registry::with_prefix_and_labels(
        "livekit",
        [
            (Cow::Borrowed("node_id"), Cow::Owned(st.node_id.clone())),
            (Cow::Borrowed("node_type"), Cow::Borrowed("SERVER")),
        ]
        .into_iter(),
    );
    let mut out = String::new();
    let mut gauge = |name: &str, help: &str, value: u64| {
        let metric = Gauge::<i64>::default();
        metric.set(value.min(i64::MAX as u64) as i64);
        registry.register(name, help, metric);
    };
    gauge("room_total", "Rooms on this node", u64::from(s.rooms));
    // SPEC-0079 U1a `livekit_room_included_total` is appended below (not via this
    // registry `gauge`): it is exported only when `prometheus.room_exclude_regex` is set,
    // while registry series are rendered unconditionally. It carries the same const labels
    // as the registry (`node_id`, `node_type`), matching upstream `rooms_included.go`.
    // `room_total` stays untouched.
    gauge(
        "participant_total",
        "Participants on this node",
        u64::from(s.participants),
    );
    // `livekit_track_published_total` / `livekit_track_subscribed_total` are appended below:
    // they are `kind`-labelled GaugeVec children upstream (`rooms.go:84-95`), which the
    // registry's scalar path cannot express, and both stay absent until their first child.
    // `livekit_nack_total` is likewise appended below: upstream declares it as a
    // `direction`/`country` labelled CounterVec (`packets.go:88-93`) that stays absent until its
    // first child, so the registry's scalar path can express neither its labels nor its absence.
    gauge(
        "estimated_capacity_bps",
        "Effective subscriber BWE capacity bits per second in active rooms",
        s.estimated_capacity_bps,
    );
    gauge(
        "allocated_bps",
        "Allocated media budget bits per second in active rooms",
        s.allocated_bps,
    );
    gauge(
        "allocation_overshoot_bps",
        "Mandatory media budget overshoot bits per second in active rooms",
        s.allocation_overshoot_bps,
    );
    gauge(
        "paused_video_tracks",
        "Bandwidth paused video subscriptions in active rooms",
        s.paused_video_tracks,
    );
    gauge(
        "probe_attempts",
        "Scheduled native TWCC probes in active rooms",
        s.probe_attempts,
    );
    gauge(
        "probe_successes",
        "Feedback confirmed probes in active rooms",
        s.probe_successes,
    );
    gauge(
        "probe_failures",
        "Failed probes in active rooms",
        s.probe_failures,
    );
    gauge(
        "congestion_events",
        "Congestion responses in active rooms",
        s.congestion_events,
    );
    if encode(&mut out, &registry).is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    if let Some(included) = s.rooms_included {
        append_room_included(&mut out, &st.node_id, included);
    }
    append_forward_histogram(&mut out, &st.node_id, &s.forward_stats);
    append_packet_bytes(&mut out, &st.node_id, &s);
    append_fec(&mut out, &st.node_id, &s);
    append_room_duration(&mut out, &st.node_id, &s);
    append_peer_connection_states(&mut out, &st.node_id, &st.manager.peer_connection_states());
    append_service_operations(&mut out, &st.node_id, &st.manager.service_operations());
    append_subscribe_pace(&mut out, &st.node_id, &st.manager.subscribe_pace_shadow());
    append_streams(&mut out, &st.node_id, &st.streams);
    append_quality(&mut out, &st.node_id, &s);
    append_rtcp_nack(&mut out, &st.node_id, &s);
    append_rtx_capped(&mut out, &st.node_id, &s);
    append_track_kinds(&mut out, &st.node_id, &s);
    append_publish_outcomes(&mut out, &st.node_id, &s.lifecycle);
    append_subscribe_outcomes(&mut out, &st.node_id, &s.lifecycle);
    append_packet_trailer(&mut out, &st.node_id, &s);
    append_participant_join(&mut out, &st.node_id, &s);
    append_join_latency(&mut out, &st.node_id, &s);
    append_session_timing(&mut out, &st.node_id, &s.lifecycle);
    append_webhook(&mut out, &st.node_id, &st.webhook.snapshot());
    append_twirp(&mut out, &st.node_id, &st.twirp.snapshot());
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "application/openmetrics-text; version=1.0.0; charset=utf-8",
        )],
        out,
    )
        .into_response()
}

/// `livekit_room_included_total` (upstream `pkg/telemetry/prometheus/rooms_included.go`):
/// a gauge with const labels `node_id` AND `node_type="SERVER"`, exported only when
/// `prometheus.room_exclude_regex` is set. Written directly rather than through the
/// registry because registry series are unconditional; its `node_type` matches Go's
/// `ConstLabels` as well as the registry's own labels. Measured on the pinned go114 binary
/// (sha256 9e6f673d27908c60) at
/// `~/Library/Caches/livekit-artifacts/u1a-label-review.*/metrics`. The count is
/// scrape-derived from the live room set (see `RoomManager::node_stats`), equal to Go's
/// Inc/Dec gauge over active included rooms; `room_total` is unaffected.
fn append_room_included(out: &mut String, node_id: &str, included: u32) {
    if out.ends_with("# EOF\n") {
        out.truncate(out.len() - 6);
    }
    let node_id = node_id
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n");
    out.push_str(&format!(
        "# HELP livekit_room_included_total Number of active rooms whose name does not match prometheus.room_exclude_regex\n# TYPE livekit_room_included_total gauge\nlivekit_room_included_total{{node_id=\"{node_id}\",node_type=\"SERVER\"}} {included}\n# EOF\n"
    ));
}

fn append_session_timing(out: &mut String, node: &str, s: &rtc_core::room::LifecycleCounters) {
    use rtc_core::room::{DURATION_MS, MAX_METRIC_PROTOCOL, START_MS, SessionTiming};
    const _: () = assert!(MAX_METRIC_PROTOCOL == lk_protocol::CURRENT_PROTOCOL + 32);
    if s.session_start.is_empty() && s.session_duration.is_empty() && s.pubsub_outcomes.is_empty()
        && s.stream_times.is_empty()
    {
        return;
    }
    if out.ends_with("# EOF\n") {
        out.truncate(out.len() - 6);
    }
    let node = escape(node);
    let labels = |v: Option<i32>| {
        let v = v.map_or_else(|| "unknown".to_owned(), |v| v.to_string());
        format!("node_id=\"{node}\",node_type=\"SERVER\",protocol_version=\"{v}\"")
    };
    fn samples<const N: usize>(out: &mut String, name: &str, labels: &str, h: &SessionTiming<N>, bounds: &[f64; N]) {
        for (bound, count) in bounds.iter().zip(h.buckets) {
            let le = if *bound >= 1e6 {
                let raw = format!("{bound:e}");
                let (base, power) = raw.split_once('e').unwrap();
                format!("{base}e+{power:0>2}")
            } else {
                bound.to_string()
            };
            out.push_str(&format!("{name}_bucket{{{labels},le=\"{le}\"}} {count}\n"));
        }
        out.push_str(&format!(
            "{name}_bucket{{{labels},le=\"+Inf\"}} {}\n{name}_sum{{{labels}}} {}\n{name}_count{{{labels}}} {}\n",
            h.count, h.sum_ms, h.count
        ));
    }
    let name = "livekit_pubsub_outcome_ms";
    if !s.pubsub_outcomes.is_empty() {
        out.push_str(&format!("# HELP {name} Time to publish or subscribe a track, one sample per attempt. A failed attempt records the time it failed at.\n# TYPE {name} histogram\n"));
        for ((direction, kind, outcome), timing) in &s.pubsub_outcomes {
            let key = format!("direction=\"{direction}\",node_id=\"{node}\",node_type=\"SERVER\",outcome=\"{outcome}\",type=\"{kind}\"");
            samples(out, name, &key, timing, &rtc_core::room::OUTCOME_MS);
        }
    }
    let name = "livekit_pubsubtime_ms";
    if !s.stream_times.is_empty() {
        out.push_str(&format!("# HELP {name} \n# TYPE {name} histogram\n"));
        for (labels, timing) in &s.stream_times {
            // OSS participants have no country assigned by the server.
            let count = if labels.count >= 100 { "100+".into() } else { labels.count.to_string() };
            let key = format!(
                "count=\"{count}\",country=\"\",direction=\"{}\",kind=\"{}\",node_id=\"{node}\",node_type=\"SERVER\",sdk=\"{}\",source=\"{}\",type=\"{}\"",
                labels.direction, labels.participant, labels.sdk.prom_label(), labels.source, labels.media,
            );
            samples(out, name, &key, timing, &rtc_core::room::STREAM_MS);
        }
    }
    let name = "livekit_session_start_time_ms";
    if !s.session_start.is_empty() {
        out.push_str(&format!("# HELP {name} \n# TYPE {name} histogram\n"));
        for ((v, sdk, warp), h) in &s.session_start {
            let key = format!("{},sdk=\"{}\",warp=\"{warp}\"", labels(*v), sdk.prom_label());
            samples(out, name, &key, h, &START_MS);
        }
    }
    let name = "livekit_session_duration_ms";
    if !s.session_duration.is_empty() {
        out.push_str(&format!("# HELP {name} \n# TYPE {name} histogram\n"));
        for (v, h) in &s.session_duration {
            samples(out, name, &labels(*v), h, &DURATION_MS);
        }
    }
    out.push_str("# EOF\n");
}

#[test]
fn pubsub_time_exports_capped_count_and_go_stream_labels() {
    let mut stats = rtc_core::room::LifecycleCounters::default();
    let labels = rtc_core::room::StreamLabels {
        direction: "subscribe", source: "CAMERA".into(), media: "VIDEO".into(),
        sdk: rtc_core::session::SdkKind::Go, participant: "STANDARD", count: 100,
    };
    let row = stats.stream_times.entry(labels).or_default();
    row.buckets[3..].fill(1);
    row.count = 1;
    row.sum_ms = 681;
    let mut out = String::from("# EOF\n");
    append_session_timing(&mut out, "ND", &stats);
    assert!(out.contains(r#"livekit_pubsubtime_ms_bucket{count="100+",country="",direction="subscribe",kind="STANDARD",node_id="ND",node_type="SERVER",sdk="GO",source="CAMERA",type="VIDEO",le="700"} 1"#));
    assert_eq!(out.matches("# EOF").count(), 1);
}

#[test]
fn pubsub_outcome_uses_millisecond_buckets_and_track_kind() {
    let mut stats = rtc_core::room::LifecycleCounters::default();
    let row = stats.pubsub_outcomes.entry(("subscribe", "VIDEO".into(), "failure")).or_default();
    row.buckets[7] = 1;
    row.count = 1;
    row.sum_ms = 15000;
    let mut out = String::from("# EOF\n");
    append_session_timing(&mut out, "ND", &stats);
    assert!(out.contains("livekit_pubsub_outcome_ms_bucket{direction=\"subscribe\",node_id=\"ND\",node_type=\"SERVER\",outcome=\"failure\",type=\"VIDEO\",le=\"15000\"} 1\n"));
    assert_eq!(out.matches("# EOF").count(), 1);
}

#[test]
fn session_timing_exports_separate_labels_and_go_exponents() {
    let mut s = rtc_core::room::LifecycleCounters::default();
    let mut out = String::from("# EOF\n");
    s.session_start.entry((Some(20), rtc_core::session::SdkKind::Js, false)).or_default().count = 1;
    s.session_duration.entry(None).or_default().count = 1;
    append_session_timing(&mut out, "n", &s);
    assert!(out.contains("protocol_version=\"20\",sdk=\"JS\",warp=\"false\"} 1\n"));
    assert!(out.contains("protocol_version=\"unknown\",le=\"1.440000000000003e+07\""));
    assert_eq!(out.matches("# EOF").count(), 1);
}

fn append_join_latency(out: &mut String, node_id: &str, s: &rtc_runtime::api::NodeStats) {
    if s.join_latency.is_empty() {
        return;
    }
    if out.ends_with("# EOF\n") {
        out.truncate(out.len() - 6);
    }
    let name = "livekit_session_join_latency_ms";
    out.push_str(&format!("# HELP {name} \n# TYPE {name} histogram\n"));
    let node_id = escape(node_id);
    for (version, h) in &s.join_latency {
        let protocol = version.map_or_else(|| "unknown".to_owned(), |v| v.to_string());
        let labels = format!(
            "node_id=\"{node_id}\",node_type=\"SERVER\",protocol_version=\"{protocol}\""
        );
        for (bound, count) in rtc_runtime::api::JOIN_LATENCY_MS.iter().zip(h.buckets) {
            out.push_str(&format!("{name}_bucket{{{labels},le=\"{bound}\"}} {count}\n"));
        }
        out.push_str(&format!(
            "{name}_bucket{{{labels},le=\"+Inf\"}} {}\n{name}_sum{{{labels}}} {}\n{name}_count{{{labels}}} {}\n",
            h.count, h.sum_ms, h.count
        ));
    }
    out.push_str("# EOF\n");
}

#[test]
fn join_latency_is_lazy_cumulative_and_includes_overflow() {
    let mut stats = rtc_runtime::api::NodeStats::default();
    let mut out = String::from("# EOF\n");
    append_join_latency(&mut out, "node", &stats);
    assert_eq!(out, "# EOF\n");
    let h = stats.join_latency.entry(None).or_default();
    for ms in [10, 16, 10001] {
        h.observe(ms);
    }
    append_join_latency(&mut out, "node", &stats);
    assert!(out.contains("protocol_version=\"unknown\",le=\"10\"} 1\n"));
    assert!(out.contains("le=\"16.37893706954064\"} 2\n"));
    assert!(out.contains("le=\"+Inf\"} 3\n"));
    assert!(out.contains("} 10027\n"));
    assert_eq!(out.matches("# EOF").count(), 1);
}

fn append_participant_join(out: &mut String, node_id: &str, s: &rtc_runtime::api::NodeStats) {
    let samples = [
        ("signal_connected", s.lifecycle.participant_signal_connected),
        ("signal_failed", s.participant_signal_failed),
        (
            "signal_write_initial_response_failed",
            s.participant_signal_write_initial_response_failed,
        ),
        (
            "signal_upgrade_failed",
            s.participant_signal_upgrade_failed,
        ),
        (
            "signal_validation_failed",
            s.participant_signal_validation_failed,
        ),
        (
            "signal_validation_server_failed",
            s.participant_signal_validation_server_failed,
        ),
        // Upstream counts `rtc_init` before any admission decision (`signal.go:101`,
        // `roommanager_service.go:86`) and emits it with both variable labels empty.
        ("rtc_init", s.lifecycle.participant_rtc_init),
    ];
    let labels = &s.lifecycle.rtc_labels;
    if samples.iter().all(|(_, count)| *count == 0)
        && labels.connected.is_empty()
        && labels.success.is_empty()
        && labels.canceled.is_empty()
        && labels.failure.is_empty()
        && labels.active.is_empty()
    {
        return;
    }
    if out.ends_with("# EOF\n") {
        out.truncate(out.len() - 6);
    }
    let node_id = node_id
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n");
    out.push_str(
        "# HELP livekit_participant_join_total \n# TYPE livekit_participant_join_total counter\n",
    );
    for (state, count) in samples {
        if count > 0 {
            out.push_str(&format!(
                "livekit_participant_join_total{{node_id=\"{node_id}\",node_type=\"SERVER\",sdk=\"\",state=\"{state}\",warp=\"\"}} {count}\n"
            ));
        }
    }
    // Upstream `rtc_connected` is the session-start telemetry-worker event, whose
    // `warp` label is empty; `rtc_success`, `rtc_canceled` and `rtc_failure` carry the
    // resolved per-session warp bit and the `participant_sdk.Sdk` enum name for `sdk`.
    for (sdk, count) in &labels.connected {
        if *count > 0 {
            let sdk = sdk.prom_label();
            out.push_str(&format!(
                "livekit_participant_join_total{{node_id=\"{node_id}\",node_type=\"SERVER\",sdk=\"{sdk}\",state=\"rtc_connected\",warp=\"\"}} {count}\n"
            ));
        }
    }
    for ((sdk, warp), count) in &labels.success {
        if *count > 0 {
            let sdk = sdk.prom_label();
            let warp = warp.to_string();
            out.push_str(&format!(
                "livekit_participant_join_total{{node_id=\"{node_id}\",node_type=\"SERVER\",sdk=\"{sdk}\",state=\"rtc_success\",warp=\"{warp}\"}} {count}\n"
            ));
        }
    }
    for ((sdk, warp), count) in &labels.canceled {
        if *count > 0 {
            let sdk = sdk.prom_label();
            let warp = warp.to_string();
            out.push_str(&format!(
                "livekit_participant_join_total{{node_id=\"{node_id}\",node_type=\"SERVER\",sdk=\"{sdk}\",state=\"rtc_canceled\",warp=\"{warp}\"}} {count}\n"
            ));
        }
    }
    // `rtc_failure` is the other half of the same exclusive decision
    // (`participant.go:1652-1658`): a session that never connected ICE and whose close
    // reason is outside `IsConnectionCanceled`. Like `rtc_canceled` it accumulates under
    // the resolved `(sdk, warp)` pair, and it has no `NodeStats` protobuf counterpart
    // upstream, so it exists only as this series.
    for ((sdk, warp), count) in &labels.failure {
        if *count > 0 {
            let sdk = sdk.prom_label();
            let warp = warp.to_string();
            out.push_str(&format!(
                "livekit_participant_join_total{{node_id=\"{node_id}\",node_type=\"SERVER\",sdk=\"{sdk}\",state=\"rtc_failure\",warp=\"{warp}\"}} {count}\n"
            ));
        }
    }
    // `rtc_active` is the activation event count (first ACTIVE plus every resume),
    // so it deliberately has no `sdk` label and its own warp dimension; it must not be
    // folded into `rtc_success`, which only fires on the first primary connection.
    for (warp, count) in &labels.active {
        if *count > 0 {
            let warp = warp.to_string();
            out.push_str(&format!(
                "livekit_participant_join_total{{node_id=\"{node_id}\",node_type=\"SERVER\",sdk=\"\",state=\"rtc_active\",warp=\"{warp}\"}} {count}\n"
            ));
        }
    }
    out.push_str("# EOF\n");
}

/// `expfmt` renders a bucket bound with Go's `%v` for float64, which leaves plain decimal
/// at seven digits: `1e+06`, not `1000000` (`dur_go_loaded.txt:113` of the v1.14.1 scrape).
/// The forward histograms only cross that line on single-digit mantissas.
fn go_bound_label(bound: i64) -> String {
    let plain = bound.to_string();
    if plain.len() < 7 {
        return plain;
    }
    let exponent = plain.len() - 1;
    let mantissa = plain.trim_end_matches('0');
    match mantissa.split_at(1) {
        (head, "") => format!("{head}e+{exponent:02}"),
        (head, rest) => format!("{head}.{rest}e+{exponent:02}"),
    }
}

fn append_forward_histogram(
    out: &mut String,
    node_id: &str,
    snapshot: &rtc_core::forward_stats::ForwardStatsSnapshot,
) {
    // The actual shared collector already owns cumulative histogram buckets.
    // Do not replay its snapshots through Histogram::observe (double counts).
    if out.ends_with("# EOF\n") {
        out.truncate(out.len() - 6);
    }
    let node_id = node_id
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n");
    let labels = format!("node_id=\"{node_id}\",node_type=\"SERVER\"");
    // `packets.go:206-211` and `:222-231` declare the transit gauge and histogram without
    // a Help string, and the encoder still writes the empty directive.
    out.push_str(&format!(
        "# HELP livekit_forward_latency \n# TYPE livekit_forward_latency gauge\nlivekit_forward_latency{{{labels}}} {}\n",
        snapshot.latency_ns
    ));
    append_forward_summary(
        out,
        &labels,
        &ForwardSummary {
            name: "livekit_forward_latency_ns",
            // `packets.go:222-231` declares the transit histogram without a Help string.
            help: "",
            bounds: &rtc_core::forward_stats::HISTOGRAM_BOUNDS_NS,
            buckets: &snapshot.histogram_buckets,
            count: snapshot.histogram_count,
            sum: snapshot.histogram_sum_ns,
        },
    );
    out.push_str(&format!(
        "# HELP livekit_forward_processing_per_write Mean forwarding work per write to a subscriber, in ns: (end of fan-out - dequeue) / writes.\n# TYPE livekit_forward_processing_per_write gauge\nlivekit_forward_processing_per_write{{{labels}}} {}\n",
        snapshot.processing_per_write_ns
    ));
    append_forward_summary(
        out,
        &labels,
        &ForwardSummary {
            name: "livekit_forward_processing_per_write_ns",
            help: "Forwarding work per write to a subscriber of each forwarded packet, in ns: (end of fan-out - dequeue) / writes.",
            bounds: &rtc_core::forward_stats::PROCESSING_BOUNDS_NS,
            buckets: &snapshot.processing_buckets,
            count: snapshot.processing_count,
            sum: snapshot.processing_sum_ns,
        },
    );
    out.push_str("# EOF\n");
}

fn append_service_operations(out: &mut String, node_id: &str, rows: &[(&str, &str, u64)]) {
    if rows.is_empty() {
        return;
    }
    if out.ends_with("# EOF\n") {
        out.truncate(out.len() - 6);
    }
    let name = "livekit_node_service_operation";
    let node_id = escape(node_id);
    out.push_str(&format!("# HELP {name} \n# TYPE {name} counter\n"));
    for (operation, error, count) in rows {
        let status = if error.is_empty() { "success" } else { "error" };
        out.push_str(&format!(
            "{name}{{error_type=\"{error}\",node_id=\"{node_id}\",node_type=\"SERVER\",status=\"{status}\",type=\"{operation}\"}} {count}\n"
        ));
    }
    out.push_str("# EOF\n");
}

#[test]
fn service_operation_labels_follow_go() {
    let mut out = String::from("# EOF\n");
    append_service_operations(&mut out, "n", &[]);
    assert_eq!(out, "# EOF\n");
    append_service_operations(&mut out, "n", &[("offer", "", 2), ("answer", "remote_description", 1)]);
    assert!(out.contains("livekit_node_service_operation{error_type=\"\",node_id=\"n\",node_type=\"SERVER\",status=\"success\",type=\"offer\"} 2\n"));
    assert!(out.ends_with("livekit_node_service_operation{error_type=\"remote_description\",node_id=\"n\",node_type=\"SERVER\",status=\"error\",type=\"answer\"} 1\n# EOF\n"));
}

fn append_peer_connection_states(out: &mut String, node_id: &str, rows: &[(&str, &str, u64)]) {
    if rows.is_empty() {
        return;
    }
    if out.ends_with("# EOF\n") {
        out.truncate(out.len() - 6);
    }
    let name = "livekit_peer_connection_state";
    let node_id = escape(node_id);
    out.push_str(&format!("# HELP {name} \n# TYPE {name} counter\n"));
    for (target, state, count) in rows {
        out.push_str(&format!(
            "{name}{{node_id=\"{node_id}\",node_type=\"SERVER\",state=\"{state}\",transport=\"{target}\"}} {count}\n"
        ));
    }
    out.push_str("# EOF\n");
}

#[test]
fn peer_connection_states_preserve_target_and_single_eof() {
    let mut out = String::from("# EOF\n");
    append_peer_connection_states(&mut out, "ND", &[]);
    assert_eq!(out, "# EOF\n");
    append_peer_connection_states(&mut out, "ND", &[("SUBSCRIBER", "connected", 2)]);
    assert!(out.ends_with("livekit_peer_connection_state{node_id=\"ND\",node_type=\"SERVER\",state=\"connected\",transport=\"SUBSCRIBER\"} 2\n# EOF\n"));
    assert_eq!(out.matches("# EOF").count(), 1);
}

fn append_subscribe_pace(
    out: &mut String,
    node_id: &str,
    rows: &[rtc_core::room::subscribe_pace::Histogram],
) {
    if rows.is_empty() {
        return;
    }
    if out.ends_with("# EOF\n") {
        out.truncate(out.len() - 6);
    }
    let name = "livekit_subscribe_pace_shadow_delay_ms";
    let node_id = escape(node_id);
    out.push_str(&format!(
        "# HELP {name} Wait that pacing video subscribes at each rate would add, per video subscribe.\n# TYPE {name} histogram\n"
    ));
    for row in rows {
        let labels = format!("node_id=\"{node_id}\",node_type=\"SERVER\",rate=\"{}\"", row.rate);
        append_histogram_samples(
            out,
            name,
            &labels,
            &rtc_core::room::subscribe_pace::BOUNDS_MS.map(|ms| ms as i64),
            &row.buckets,
            row.count,
            row.sum_ms,
        );
    }
    out.push_str("# EOF\n");
}

#[test]
fn subscribe_pace_exports_only_observed_rates_with_one_family_header() {
    use rtc_core::room::subscribe_pace::Histogram;
    let mut out = String::from("# EOF\n");
    append_subscribe_pace(&mut out, "n", &[]);
    assert_eq!(out, "# EOF\n");
    let rows = ["0.5", "10"].map(|rate| Histogram {
        rate: rate.into(),
        count: 1,
        buckets: [1; 14],
        ..Default::default()
    });
    append_subscribe_pace(&mut out, "n", &rows);
    assert_eq!(out.matches("# TYPE").count(), 1);
    assert_eq!(out.matches("# EOF").count(), 1);
    assert_eq!(out.matches("_bucket{").count(), 30);
    assert!(out.contains("livekit_subscribe_pace_shadow_delay_ms_count{node_id=\"n\",node_type=\"SERVER\",rate=\"0.5\"} 1\n"));
}

/// One cumulative histogram family as the collector holds it: its declared bounds, the
/// bucket counts, and the totals the Go encoder emits after the buckets.
struct ForwardSummary<'a> {
    name: &'a str,
    help: &'a str,
    bounds: &'a [i64],
    buckets: &'a [u64],
    count: u64,
    sum: f64,
}

/// A histogram family in the order the Go encoder emits it: buckets in bound order,
/// `+Inf`, then `_sum` before `_count`. `labels` is the label list without braces.
fn append_forward_summary(out: &mut String, labels: &str, family: &ForwardSummary) {
    let ForwardSummary {
        name,
        help,
        bounds,
        buckets,
        count,
        sum,
    } = *family;
    out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} histogram\n"));
    append_histogram_samples(out, name, labels, bounds, buckets, count, sum);
}

fn append_histogram_samples(
    out: &mut String,
    name: &str,
    labels: &str,
    bounds: &[i64],
    buckets: &[u64],
    count: u64,
    sum: f64,
) {
    for (bound, bucket) in bounds.iter().zip(buckets) {
        out.push_str(&format!(
            "{name}_bucket{{{labels},le=\"{}\"}} {bucket}\n",
            go_bound_label(*bound)
        ));
    }
    out.push_str(&format!(
        "{name}_bucket{{{labels},le=\"+Inf\"}} {count}\n{name}_sum{{{labels}}} {sum}\n{name}_count{{{labels}}} {count}\n",
    ));
}

/// `livekit_packet_bytes` as the fixed Go server exposes it: a process-lifetime
/// counter, not the active-room gauges above. Measured against the pinned official
/// binary (sha256 4bc2378e636740b29093061036249ffc9ebbef91f4ece1de12177c8dfee1e7dc):
/// the sample name carries no `_total` suffix, labels are sorted, `country` is
/// always empty and the family is absent until traffic has been handled.
/// prometheus_client's OpenMetrics encoder would append `_total`, which the Region
/// Agent's `HasPrefix("livekit_packet_bytes{")` reader does not match, so the family
/// is written directly.
fn append_packet_bytes(out: &mut String, node_id: &str, s: &rtc_runtime::api::NodeStats) {
    // Go creates each direction's child lazily and independently: TrackStats calls
    // IncrementBytes per stats key (telemetry/stats.go:102), so a subscriber-only
    // participant exposes outgoing without incoming.
    let mut samples = Vec::new();
    if s.bytes_in > 0 || s.packets_in > 0 {
        samples.push(("incoming", "initial", s.bytes_in));
    }
    if s.bytes_out > 0 || s.packets_out > 0 {
        // Go splits downstream retransmissions into their own transmission label but
        // folds upstream retransmissions into the initial count (telemetry/stats.go:85-92).
        // str0m reports retransmit_bytes_out as a subset of bytes_out.
        samples.push((
            "outgoing",
            "initial",
            s.bytes_out.saturating_sub(s.retransmit_bytes_out),
        ));
        if s.retransmit_bytes_out > 0 {
            samples.push(("outgoing", "retransmit", s.retransmit_bytes_out));
        }
    }
    if samples.is_empty() {
        return;
    }
    if out.ends_with("# EOF\n") {
        out.truncate(out.len() - 6);
    }
    let node_id = node_id
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n");
    out.push_str("# HELP livekit_packet_bytes \n# TYPE livekit_packet_bytes counter\n");
    for (direction, transmission, value) in samples {
        out.push_str(&format!(
            "livekit_packet_bytes{{country=\"\",direction=\"{direction}\",node_id=\"{node_id}\",node_type=\"SERVER\",transmission=\"{transmission}\"}} {value}\n"
        ));
    }
    out.push_str("# EOF\n");
}

/// `livekit_fec_total` / `livekit_fec_bytes` (`pkg/telemetry/prometheus/packets.go:103-120`).
/// Upstream resolves all six children at `Init` through `WithLabelValues` (`:115-120`), so — unlike
/// the lazily created `livekit_node_twirp_*` pair — an idle node exports them at zero. Measured on
/// the pinned v1.14.1 binary's idle scrape
/// (`~/Library/Caches/livekit-artifacts/f8-twirp-metrics-20261223/go_idle.txt:94-103`).
fn append_fec(out: &mut String, node_id: &str, s: &rtc_runtime::api::NodeStats) {
    if out.ends_with("# EOF\n") {
        out.truncate(out.len() - 6);
    }
    let node_id = node_id
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n");
    let fec = &s.fec;
    out.push_str("# HELP livekit_fec_bytes \n# TYPE livekit_fec_bytes counter\n");
    for (direction, kind, value) in [
        ("incoming", "received", fec.bytes_received),
        ("outgoing", "sent", fec.bytes_sent),
    ] {
        out.push_str(&format!(
            "livekit_fec_bytes{{direction=\"{direction}\",node_id=\"{node_id}\",node_type=\"SERVER\",type=\"{kind}\"}} {value}\n"
        ));
    }
    out.push_str("# HELP livekit_fec_total \n# TYPE livekit_fec_total counter\n");
    for (direction, kind, value) in [
        ("incoming", "discarded", fec.packets_discarded),
        ("incoming", "received", fec.packets_received),
        ("incoming", "recovered", fec.packets_recovered),
        ("outgoing", "sent", fec.packets_sent),
    ] {
        out.push_str(&format!(
            "livekit_fec_total{{direction=\"{direction}\",node_id=\"{node_id}\",node_type=\"SERVER\",type=\"{kind}\"}} {value}\n"
        ));
    }
    out.push_str("# EOF\n");
}

/// `livekit_room_duration_seconds` (`pkg/telemetry/prometheus/rooms.go:65-72`), booked once per
/// closed room by the manager's close callback (`roommanager.go:733` -> `rooms.go:200-206`).
/// Go registers the histogram at Init, so an untouched node already exports all eleven buckets
/// at `0` (measured: `f8-room-quality-trailer-20261223/dur_go_idle.txt`), and `client_golang`
/// writes a plain histogram as buckets in declaration order, then `_sum`, then `_count`.
fn append_room_duration(out: &mut String, node_id: &str, s: &rtc_runtime::api::NodeStats) {
    if out.ends_with("# EOF\n") {
        out.truncate(out.len() - 6);
    }
    let node_id = escape(node_id).into_owned();
    let d = &s.room_duration;
    out.push_str(
        "# HELP livekit_room_duration_seconds \n# TYPE livekit_room_duration_seconds histogram\n",
    );
    let bounds = rtc_core::model::RoomDurationStats::BOUNDS_S
        .iter()
        .map(|bound| bound.to_string())
        .chain(std::iter::once("+Inf".to_owned()));
    for (le, count) in bounds.zip(d.buckets) {
        out.push_str(&format!(
            "livekit_room_duration_seconds_bucket{{node_id=\"{node_id}\",node_type=\"SERVER\",le=\"{le}\"}} {count}\n"
        ));
    }
    out.push_str(&format!(
        "livekit_room_duration_seconds_sum{{node_id=\"{node_id}\",node_type=\"SERVER\"}} {}\nlivekit_room_duration_seconds_count{{node_id=\"{node_id}\",node_type=\"SERVER\"}} {}\n# EOF\n",
        d.sum_s, d.count
    ));
}

/// `livekit_quality_rating` and `livekit_quality_score` (`prometheus/quality.go:29-45`), fed by
/// `RecordQuality` at the end of every connection-quality probe (`participant.go:2058`). Both are
/// registered at Init, so both export their buckets at `0` before the first probe. The rating value
/// is the `ConnectionQuality` proto number, and the score is the float32 MOS widened to float64.
fn append_quality(out: &mut String, node_id: &str, s: &rtc_runtime::api::NodeStats) {
    let q = &s.lifecycle.quality;
    if out.ends_with("# EOF\n") {
        out.truncate(out.len() - 6);
    }
    let node_id = escape(node_id).into_owned();
    for (name, bounds, buckets, sum, count) in [
        (
            "rating",
            &rtc_core::model::QualityStats::RATING_BOUNDS as &[f64],
            &q.rating_buckets as &[u64],
            q.rating_sum,
            q.rating_count,
        ),
        (
            "score",
            &rtc_core::model::QualityStats::SCORE_BOUNDS as &[f64],
            &q.score_buckets as &[u64],
            q.score_sum,
            q.score_count,
        ),
    ] {
        let family = format!("livekit_quality_{name}");
        out.push_str(&format!("# HELP {family} \n# TYPE {family} histogram\n"));
        let bounds = bounds
            .iter()
            .map(|bound| bound.to_string())
            .chain(std::iter::once("+Inf".to_owned()));
        for (le, value) in bounds.zip(buckets) {
            out.push_str(&format!(
                "{family}_bucket{{node_id=\"{node_id}\",node_type=\"SERVER\",le=\"{le}\"}} {value}\n"
            ));
        }
        out.push_str(&format!(
            "{family}_sum{{node_id=\"{node_id}\",node_type=\"SERVER\"}} {sum}\n{family}_count{{node_id=\"{node_id}\",node_type=\"SERVER\"}} {count}\n"
        ));
    }
    out.push_str("# EOF\n");
}

/// `livekit_track_packet_trailer_total` and its `feature` children (`rooms.go:96-113`): published
/// video tracks that carry at least one packet trailer feature. Go sets the three known feature
/// children to `0` at Init (`rooms.go:110-113`), so all three are exported even with no such track,
/// while `UNKNOWN` only appears once a track carries a value the pinned schema has no name for.
fn append_packet_trailer(out: &mut String, node_id: &str, s: &rtc_runtime::api::NodeStats) {
    let tally = &s.packet_trailers;
    if out.ends_with("# EOF\n") {
        out.truncate(out.len() - 6);
    }
    let node_id = escape(node_id).into_owned();
    out.push_str("# HELP livekit_track_packet_trailer_feature_total Current number of published video tracks by enabled packet trailer feature.\n# TYPE livekit_track_packet_trailer_feature_total gauge\n");
    for (index, feature) in rtc_core::model::PACKET_TRAILER_FEATURE_LABELS
        .iter()
        .enumerate()
    {
        // The three named children exist from Init; `UNKNOWN` is a lazy `WithLabelValues` child,
        // so it stays absent until a track carries a value the schema has no name for.
        if index == 3 && tally.features[index] == 0 {
            continue;
        }
        out.push_str(&format!(
            "livekit_track_packet_trailer_feature_total{{feature=\"{feature}\",node_id=\"{node_id}\",node_type=\"SERVER\"}} {}\n",
            tally.features[index]
        ));
    }
    out.push_str("# HELP livekit_track_packet_trailer_total Current number of published video tracks with packet trailers enabled.\n# TYPE livekit_track_packet_trailer_total gauge\n");
    out.push_str(&format!(
        "livekit_track_packet_trailer_total{{node_id=\"{node_id}\",node_type=\"SERVER\"}} {}\n# EOF\n",
        tally.tracks
    ));
}

/// `livekit_nack_total` as the fixed Go server exposes it: a `direction`/`country`
/// labelled counter: `promRTCPLabels` is `{"direction", "country"}` (`packets.go:58`) and the
/// family is the `livekit_nack_total` `CounterVec` of `packets.go:88-93`, registered at
/// `packets.go:187` and moved only by `IncrementRTCP` (`packets.go:240-243`). Written directly
/// for the same reasons as
/// `append_packet_bytes` — the family is absent until its first child and each direction
/// appears on its own, which the registry's scalar path cannot express.
///
/// `direction` is keyed to the media stream the NACK concerns, not the packet's travel
/// (`telemetry/stats.go:67-70`): `incoming` is the NACK the SFU generates for a publisher
/// (`buffer/buffer_base.go:1600-1607`), `outgoing` the NACK it receives from a subscriber
/// (`downtrack.go:2154-2160`, applied at `:2202`). Both count sequence numbers, so a NACK
/// item with a negative packet list contributes `1 + bitcount`.
///
/// `country` reuses the packet-bytes handling: upstream fills it from
/// `Subscriber.GetCountry()`/`ParticipantCountry`, which no locally captured Go sample ever
/// set (`country=""` in every scrape of this batch), and the candidate has no country plumbing
/// to read. The empty value is therefore "no source" rather than a verified match: a non-empty
/// `country` has not been compared against an oracle.
fn append_rtcp_nack(out: &mut String, node_id: &str, s: &rtc_runtime::api::NodeStats) {
    let mut samples = Vec::new();
    if s.nacks_incoming > 0 {
        samples.push(("incoming", s.nacks_incoming));
    }
    if s.nacks_outgoing > 0 {
        samples.push(("outgoing", s.nacks_outgoing));
    }
    if samples.is_empty() {
        return;
    }
    if out.ends_with("# EOF\n") {
        out.truncate(out.len() - 6);
    }
    let node_id = node_id
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n");
    out.push_str("# HELP livekit_nack_total \n# TYPE livekit_nack_total counter\n");
    for (direction, value) in samples {
        out.push_str(&format!(
            "livekit_nack_total{{country=\"\",direction=\"{direction}\",node_id=\"{node_id}\",node_type=\"SERVER\"}} {value}\n"
        ));
    }
    out.push_str("# EOF\n");
}

/// `livekit_rtx_capped_total`, the `kind`-labelled counter of
/// `pkg/telemetry/prometheus/packets.go:127-133`: `RecordRTXCapped(kind, n)`
/// (`:341-346`) is the only writer, called once per retransmission batch whose budget ran
/// out (`pkg/sfu/downtrack.go:2601-2603`), so the family stays absent until a down track has
/// actually capped a NACK. `kind` is pion's `RTPCodecType.String()`, i.e. lowercase
/// `audio`/`video` (`rtpcodec.go:28-37`), not the uppercase spelling
/// `livekit_track_published_total` uses. Written directly for the same reason as
/// `append_packet_bytes`. Unlike the neighbouring families this one declares `Help`.
fn append_rtx_capped(out: &mut String, node_id: &str, s: &rtc_runtime::api::NodeStats) {
    let mut samples = Vec::new();
    if s.rtx_capped_audio > 0 {
        samples.push(("audio", s.rtx_capped_audio));
    }
    if s.rtx_capped_video > 0 {
        samples.push(("video", s.rtx_capped_video));
    }
    if samples.is_empty() {
        return;
    }
    if out.ends_with("# EOF\n") {
        out.truncate(out.len() - 6);
    }
    let node_id = node_id
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n");
    out.push_str(
        "# HELP livekit_rtx_capped_total NACKed packets not retransmitted because the down track was over its retransmission budget.\n\
         # TYPE livekit_rtx_capped_total counter\n",
    );
    for (kind, value) in samples {
        out.push_str(&format!(
            "livekit_rtx_capped_total{{kind=\"{kind}\",node_id=\"{node_id}\",node_type=\"SERVER\"}} {value}\n"
        ));
    }
    out.push_str("# EOF\n");
}

fn append_subscribe_outcomes(
    out: &mut String,
    node_id: &str,
    lifecycle: &rtc_core::room::LifecycleCounters,
) {
    let states = [
        ("attempt", lifecycle.track_subscribe_attempts),
        ("cancel", lifecycle.track_subscribe_cancels),
        ("success", lifecycle.track_subscribe_success),
    ];
    if lifecycle.subscribe_failures.is_empty() && states.iter().all(|(_, n)| *n == 0) {
        return;
    }
    if out.ends_with("# EOF\n") {
        out.truncate(out.len() - 6);
    }
    let name = "livekit_track_subscribe_counter";
    let node_id = escape(node_id);
    out.push_str(&format!("# HELP {name} \n# TYPE {name} counter\n"));
    let mut sample = |state: &str, error: &str, user: &str, n: u64| {
        out.push_str(&format!(
            "{name}{{error=\"{}\",node_id=\"{node_id}\",node_type=\"SERVER\",state=\"{state}\",user_error=\"{user}\"}} {n}\n",
            escape(error)
        ));
    };
    for (state, count) in states {
        if count != 0 {
            sample(state, "", "", count);
        }
    }
    for ((reason, user), count) in &lifecycle.subscribe_failures {
        sample(
            "failure",
            reason,
            if *user { "true" } else { "false" },
            *count,
        );
    }
    out.push_str("# EOF\n");
}

#[test]
fn subscribe_outcomes_separate_node_cancellations_from_failure_labels() {
    let mut stats = rtc_core::room::LifecycleCounters::default();
    let mut out = String::from("# EOF\n");
    append_subscribe_outcomes(&mut out, "ND", &stats);
    assert_eq!(out, "# EOF\n");
    stats.track_subscribe_attempts = 4;
    stats.track_subscribe_cancels = 1;
    stats
        .subscribe_failures
        .insert(("track cannot be found", true), 2);
    stats
        .subscribe_failures
        .insert(("track not bound", false), 1);
    assert_eq!(stats.node_subscribe_cancels(), 3);
    append_subscribe_outcomes(&mut out, "ND", &stats);
    assert!(out.contains("state=\"cancel\",user_error=\"\"} 1\n"));
    assert!(out.contains("state=\"failure\",user_error=\"true\"} 2\n"));
    assert!(out.contains("state=\"failure\",user_error=\"false\"} 1\n"));
    assert_eq!(out.matches("# EOF").count(), 1);
}

fn append_publish_outcomes(
    out: &mut String,
    node_id: &str,
    lifecycle: &rtc_core::room::LifecycleCounters,
) {
    if lifecycle.publish_outcomes.is_empty() {
        return;
    }
    if out.ends_with("# EOF\n") {
        out.truncate(out.len() - 6);
    }
    let node_id = escape(node_id);
    let name = "livekit_track_publish_counter";
    out.push_str(&format!("# HELP {name} \n# TYPE {name} counter\n"));
    for ((kind, state), count) in &lifecycle.publish_outcomes {
        out.push_str(&format!(
            "{name}{{kind=\"{kind}\",node_id=\"{node_id}\",node_type=\"SERVER\",state=\"{state}\"}} {count}\n"
        ));
    }
    out.push_str("# EOF\n");
}

#[test]
fn publish_outcomes_keep_go_labels_and_counter_name() {
    let mut lifecycle = rtc_core::room::LifecycleCounters::default();
    let mut out = String::from("# EOF\n");
    append_publish_outcomes(&mut out, "ND", &lifecycle);
    assert_eq!(out, "# EOF\n");
    lifecycle
        .publish_outcomes
        .insert(("VIDEO".into(), "failure"), 1);
    append_publish_outcomes(&mut out, "ND", &lifecycle);
    assert_eq!(out.matches("# EOF").count(), 1);
    assert!(out.contains(
        "livekit_track_publish_counter{kind=\"VIDEO\",node_id=\"ND\",node_type=\"SERVER\",state=\"failure\"} 1\n"
    ));
}

/// `livekit_track_published_total` and `livekit_track_subscribed_total`, the two `kind`-labelled
/// gauges of `pkg/telemetry/prometheus/rooms.go:84-95` that `AddPublishedTrack`/`SubPublishedTrack`
/// (`:218-226`) and `RecordTrackSubscribeSuccess`/`RecordTrackUnsubscribed` (`:360-374`) move.
/// Written directly for the same reason as `append_packet_bytes`: the registry has no variable-label
/// path, and a family whose `GaugeVec` has no child yet must be absent rather than export a `0`
/// series. A child survives the track that created it, so the zero values Go keeps are kept too:
/// the pinned binary's post-close scrape still carries
/// `livekit_track_published_total{kind="AUDIO",...} 0`
/// (`~/Library/Caches/livekit-artifacts/u1-a2a4-20261217/a24.go.final.txt:805-808`).
/// The empty `# HELP` text mirrors Go's `GaugeOpts`, which sets no `Help` field, and the label order
/// is the sorted one of the measured lines.
fn append_track_kinds(out: &mut String, node_id: &str, s: &rtc_runtime::api::NodeStats) {
    let node_id = node_id
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n");
    for (name, tally) in [
        ("track_published_total", &s.tracks_in_kinds),
        ("track_subscribed_total", &s.tracks_out_kinds),
    ] {
        if tally.is_empty() {
            continue;
        }
        if out.ends_with("# EOF\n") {
            out.truncate(out.len() - 6);
        }
        out.push_str(&format!(
            "# HELP livekit_{name} \n# TYPE livekit_{name} gauge\n"
        ));
        for (kind, count) in tally.sorted() {
            out.push_str(&format!(
                "livekit_{name}{{kind=\"{kind}\",node_id=\"{node_id}\",node_type=\"SERVER\"}} {count}\n"
            ));
        }
        out.push_str("# EOF\n");
    }
}

/// The two webhook families of `webhook/stats.go:31-66`, rendered as the pinned
/// official binary (v1.13.10) exposes them. The shapes below are the committed Go
/// scrapes in `livekit-docs/server/evidence/`: the histogram is present with every
/// bucket at zero before any event (`spec0078-s1-launch-contract/metrics/
/// go-idle-metrics.txt:156-169`), a counter series exists only once its exact
/// `(status, reason)` pair has been incremented (`spec0078-s2-packet-bytes/metrics/
/// drain-go-metrics-pre-term.txt:382-384`), const labels come first and the
/// variable labels follow in declaration order with `le` last, and a histogram ends
/// with `_sum` then `_count` (`.../campaign7-go-after-room-close-p0.txt:563-576`).
/// Written directly for the same reason as `append_packet_bytes`: the registry is
/// rebuilt per scrape, so replaying cumulative buckets through the library's
/// `Histogram::observe` would double count.
fn append_webhook(out: &mut String, node_id: &str, s: &WebhookSnapshot) {
    if out.ends_with("# EOF\n") {
        out.truncate(out.len() - 6);
    }
    let node_id = node_id
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n");
    // Reasons come from the notifier's own constants, never from a peer, so no
    // label value needs escaping here.
    if !s.dispatch.is_empty() {
        out.push_str(
            "# HELP livekit_webhook_dispatch_total \n# TYPE livekit_webhook_dispatch_total counter\n",
        );
        for ((status, reason), count) in &s.dispatch {
            out.push_str(&format!("livekit_webhook_dispatch_total{{node_id=\"{node_id}\",node_type=\"SERVER\",reason=\"{reason}\",status=\"{status}\"}} {count}\n"));
        }
    }
    out.push_str(
        "# HELP livekit_webhook_queue_length \n# TYPE livekit_webhook_queue_length histogram\n",
    );
    let bounds = QUEUE_LENGTH_BUCKETS
        .iter()
        .map(|bound| bound.to_string())
        .chain(std::iter::once("+Inf".to_owned()));
    for (le, count) in bounds.zip(s.queue_buckets) {
        out.push_str(&format!(
            "livekit_webhook_queue_length_bucket{{node_id=\"{node_id}\",node_type=\"SERVER\",le=\"{le}\"}} {count}\n"
        ));
    }
    out.push_str(&format!("livekit_webhook_queue_length_sum{{node_id=\"{node_id}\",node_type=\"SERVER\"}} {}\nlivekit_webhook_queue_length_count{{node_id=\"{node_id}\",node_type=\"SERVER\"}} {}\n# EOF\n",s.queue_sum,s.queue_count));
}

/// `livekit_node_twirp_request_status` and `livekit_node_twirp_request_latency_ms`
/// (upstream `pkg/telemetry/prometheus/node.go:75-93`, recorded per response by
/// `pkg/service/twirp.go:152` and `:237`). Both vectors are `*Vec` collectors, so a family with no
/// child is absent from the exposition: an idle node scrapes without either family, which the
/// pinned binary reproduces (`u1c-metrics-20261217/go_idle.txt`). Children sort by their label
/// pairs in name order (`code, method, service, status` and `method, service, status`), with `le`
/// last, and the histogram ends `_sum` then `_count`.
/// Upstream registers `twirp_request_status` before `twirp_request_latency_ms`
/// (`pkg/telemetry/prometheus/node.go:75-93`) but exports them in the other order: paired
/// v1.14.1 scrapes put the family blocks in metric-name order, so the histogram comes first.
fn append_twirp(
    out: &mut String,
    node_id: &str,
    snapshot: &lk_compat::twirp::stats::TwirpSnapshot,
) {
    if snapshot.is_empty() {
        return;
    }
    if out.ends_with("# EOF\n") {
        out.truncate(out.len() - 6);
    }
    let node_id = node_id
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n");
    out.push_str("# HELP livekit_node_twirp_request_latency_ms \n# TYPE livekit_node_twirp_request_latency_ms histogram\n");
    for child in &snapshot.latency {
        let bounds = lk_compat::twirp::stats::LATENCY_BUCKETS_MS
            .iter()
            .map(|bound| bound.to_string())
            .chain(std::iter::once("+Inf".to_owned()));
        let (method, service, status) = (
            escape(&child.method),
            escape(&child.service),
            escape(&child.status),
        );
        for (le, count) in bounds.zip(&child.buckets) {
            out.push_str(&format!(
                "livekit_node_twirp_request_latency_ms_bucket{{method=\"{method}\",node_id=\"{node_id}\",node_type=\"SERVER\",service=\"{service}\",status=\"{status}\",le=\"{le}\"}} {count}\n"
            ));
        }
        out.push_str(&format!("livekit_node_twirp_request_latency_ms_sum{{method=\"{method}\",node_id=\"{node_id}\",node_type=\"SERVER\",service=\"{service}\",status=\"{status}\"}} {}\nlivekit_node_twirp_request_latency_ms_count{{method=\"{method}\",node_id=\"{node_id}\",node_type=\"SERVER\",service=\"{service}\",status=\"{status}\"}} {}\n",child.sum_ms, child.count));
    }
    out.push_str("# HELP livekit_node_twirp_request_status \n# TYPE livekit_node_twirp_request_status counter\n");
    for child in &snapshot.status {
        out.push_str(&format!("livekit_node_twirp_request_status{{code=\"{}\",method=\"{}\",node_id=\"{node_id}\",node_type=\"SERVER\",service=\"{}\",status=\"{}\"}} {}\n",
            escape(&child.code), escape(&child.method), escape(&child.service), escape(&child.status), child.count));
    }
    out.push_str("# EOF\n");
}

/// A `metricLabels` value can only come from the service/method tables or from
/// `httpStatusFamily`, so this is defensive rather than reachable.
fn escape(value: &str) -> std::borrow::Cow<'_, str> {
    if value.contains(['\\', '"', '\n']) {
        Cow::Owned(
            value
                .replace('\\', "\\\\")
                .replace('"', "\\\"")
                .replace('\n', "\\n"),
        )
    } else {
        Cow::Borrowed(value)
    }
}

#[cfg(test)]
mod participant_join_tests {
    use super::*;
    use rtc_runtime::api::NodeStats;

    #[test]
    fn inactive_signal_children_leave_the_family_absent() {
        let mut out = "# EOF\n".to_owned();
        append_participant_join(&mut out, "ND_join", &NodeStats::default());
        assert_eq!(out, "# EOF\n");
    }

    #[test]
    fn successful_first_write_exports_only_its_existing_counter() {
        let mut stats = NodeStats::default();
        stats.lifecycle.participant_signal_connected = 2;
        stats.participants = 99;
        let mut out = "# EOF\n".to_owned();
        append_participant_join(&mut out, "ND_join", &stats);
        assert_eq!(
            out,
            concat!(
                "# HELP livekit_participant_join_total \n",
                "# TYPE livekit_participant_join_total counter\n",
                "livekit_participant_join_total{node_id=\"ND_join\",node_type=\"SERVER\",sdk=\"\",state=\"signal_connected\",warp=\"\"} 2\n",
                "# EOF\n",
            )
        );
        assert_eq!(stats.participants, 99);
    }

    #[test]
    fn upgrade_and_initial_write_errors_are_distinct_from_start_failures() {
        let stats = NodeStats {
            participant_signal_upgrade_failed: 2,
            participant_signal_write_initial_response_failed: 3,
            ..Default::default()
        };
        let mut out = String::new();
        append_participant_join(&mut out, "ND_join", &stats);
        assert!(out.contains(r#"sdk="",state="signal_upgrade_failed",warp=""} 2"#));
        assert!(out.contains(r#"sdk="",state="signal_write_initial_response_failed",warp=""} 3"#));
        assert!(!out.contains("signal_failed"));
        assert!(!out.contains("signal_connected"));
    }

    #[test]
    fn four_signal_children_and_rtc_init_keep_cumulative_counts_and_five_labels() {
        let mut stats = NodeStats {
            participant_signal_failed: 3,
            participant_signal_validation_failed: 4,
            participant_signal_validation_server_failed: 5,
            ..Default::default()
        };
        stats.lifecycle.participant_signal_connected = 2;
        stats.lifecycle.participant_rtc_init = 100;
        for _ in 0..2 {
            let mut out = "# EOF\n".to_owned();
            append_participant_join(&mut out, "ND_join", &stats);
            let samples = out
                .lines()
                .filter(|line| line.starts_with("livekit_participant_join_total{"))
                .collect::<Vec<_>>();
            assert_eq!(samples.len(), 5);
            for (line, state, count) in [
                (samples[0], "signal_connected", 2),
                (samples[1], "signal_failed", 3),
                (samples[2], "signal_validation_failed", 4),
                (samples[3], "signal_validation_server_failed", 5),
                (samples[4], "rtc_init", 100),
            ] {
                assert_eq!(
                    line,
                    format!(
                        "livekit_participant_join_total{{node_id=\"ND_join\",node_type=\"SERVER\",sdk=\"\",state=\"{state}\",warp=\"\"}} {count}"
                    )
                );
            }
            // `rtc_active` has its own label shape and its own source counter, so an
            // init-only snapshot must not manufacture an active child.
            assert!(!out.contains("rtc_active"));
            assert!(!out.contains("rtc_failure"));
            assert!(!out.contains("upgrade_failed"));
            assert!(!out.contains("write_initial_response_failed"));
            assert_eq!(out.matches("# EOF\n").count(), 1);
        }
    }

    /// Upstream increments `rtc_init` in `signal.go:101`, before any admission
    /// decision, so a session that never reaches RTC still produces the family with
    /// exactly one child and both variable labels empty.
    #[test]
    fn rtc_init_alone_creates_the_family_with_empty_sdk_and_warp() {
        let mut stats = NodeStats::default();
        stats.lifecycle.participant_rtc_init = 7;
        let mut out = String::new();
        append_participant_join(&mut out, "ND_init", &stats);
        assert_eq!(
            out,
            concat!(
                "# HELP livekit_participant_join_total \n",
                "# TYPE livekit_participant_join_total counter\n",
                "livekit_participant_join_total{node_id=\"ND_init\",node_type=\"SERVER\",sdk=\"\",state=\"rtc_init\",warp=\"\"} 7\n",
                "# EOF\n",
            )
        );
    }

    #[test]
    fn rtc_children_export_real_sdk_and_warp_labels() {
        use rtc_core::session::SdkKind;
        let mut stats = NodeStats::default();
        *stats.lifecycle.rtc_labels.connected.entry(SdkKind::Go).or_default() = 2;
        *stats
            .lifecycle
            .rtc_labels
            .success
            .entry((SdkKind::Go, true))
            .or_default() = 1;
        *stats
            .lifecycle
            .rtc_labels
            .canceled
            .entry((SdkKind::Js, false))
            .or_default() = 3;
        *stats.lifecycle.rtc_labels.active.entry(false).or_default() = 1;
        *stats.lifecycle.rtc_labels.active.entry(true).or_default() = 2;
        let mut out = "# EOF\n".to_owned();
        append_participant_join(&mut out, "ND_join", &stats);
        let samples = out
            .lines()
            .filter(|line| line.starts_with("livekit_participant_join_total{"))
            .collect::<Vec<_>>();
        assert_eq!(
            samples.len(),
            5,
            "the family is present from RTC activity alone, with no signal children"
        );
        assert_eq!(
            samples[0],
            "livekit_participant_join_total{node_id=\"ND_join\",node_type=\"SERVER\",sdk=\"GO\",state=\"rtc_connected\",warp=\"\"} 2"
        );
        assert_eq!(
            samples[1],
            "livekit_participant_join_total{node_id=\"ND_join\",node_type=\"SERVER\",sdk=\"GO\",state=\"rtc_success\",warp=\"true\"} 1"
        );
        assert_eq!(
            samples[2],
            "livekit_participant_join_total{node_id=\"ND_join\",node_type=\"SERVER\",sdk=\"JS\",state=\"rtc_canceled\",warp=\"false\"} 3"
        );
        assert_eq!(
            samples[3],
            "livekit_participant_join_total{node_id=\"ND_join\",node_type=\"SERVER\",sdk=\"\",state=\"rtc_active\",warp=\"false\"} 1"
        );
        assert_eq!(
            samples[4],
            "livekit_participant_join_total{node_id=\"ND_join\",node_type=\"SERVER\",sdk=\"\",state=\"rtc_active\",warp=\"true\"} 2"
        );
    }

    /// Upstream has no `NodeStats` protobuf counterpart for the failure category, so the
    /// label vector is its only projection: a failure-only snapshot must still create the
    /// family, once per resolved `(sdk, warp)` pair.
    #[test]
    fn rtc_failure_alone_creates_the_family_under_its_resolved_labels() {
        use rtc_core::session::SdkKind;
        let mut stats = NodeStats::default();
        *stats
            .lifecycle
            .rtc_labels
            .failure
            .entry((SdkKind::Js, false))
            .or_default() = 1;
        *stats
            .lifecycle
            .rtc_labels
            .failure
            .entry((SdkKind::Go, true))
            .or_default() = 2;
        let mut out = String::new();
        append_participant_join(&mut out, "ND_fail", &stats);
        assert_eq!(
            out,
            concat!(
                "# HELP livekit_participant_join_total \n",
                "# TYPE livekit_participant_join_total counter\n",
                "livekit_participant_join_total{node_id=\"ND_fail\",node_type=\"SERVER\",sdk=\"JS\",state=\"rtc_failure\",warp=\"false\"} 1\n",
                "livekit_participant_join_total{node_id=\"ND_fail\",node_type=\"SERVER\",sdk=\"GO\",state=\"rtc_failure\",warp=\"true\"} 2\n",
                "# EOF\n",
            ),
            "the accumulator is additive across close reasons, so one key per warp bit"
        );
    }

    #[test]
    fn rtc_connected_warp_is_empty_even_when_a_canceled_sibling_is_warp() {
        use rtc_core::session::SdkKind;
        let mut stats = NodeStats::default();
        *stats.lifecycle.rtc_labels.connected.entry(SdkKind::Unknown).or_default() = 1;
        *stats
            .lifecycle
            .rtc_labels
            .canceled
            .entry((SdkKind::Unknown, true))
            .or_default() = 7;
        let mut out = String::new();
        append_participant_join(&mut out, "ND_join", &stats);
        assert!(out.contains("sdk=\"UNKNOWN\",state=\"rtc_connected\",warp=\"\"} 1"));
        assert!(out.contains("sdk=\"UNKNOWN\",state=\"rtc_canceled\",warp=\"true\"} 7"));
    }

    #[test]
    fn node_identity_is_escaped_without_extra_labels_or_lines() {
        let mut stats = NodeStats::default();
        stats.lifecycle.participant_signal_connected = 1;
        let mut out = String::new();
        append_participant_join(&mut out, "ND_\\\"\n", &stats);
        assert_eq!(out.lines().count(), 4);
        assert!(out.contains("node_id=\"ND_\\\\\\\"\\n\""));
    }
}

#[cfg(test)]
mod webhook_series_tests {
    use super::*;
    use lk_compat::webhook::stats::{REASON_AGE, REASON_QUEUE_FULL, WebhookStats};

    fn lines<'a>(text: &'a str, family: &str) -> Vec<&'a str> {
        text.lines()
            .filter(|line| line.starts_with(family) && !line.starts_with("# "))
            .collect()
    }

    /// The `livekit_webhook_queue_length` family as an operator parses it: twelve
    /// sample lines whose values have to agree with each other.
    struct Histogram {
        buckets: Vec<u64>,
        count: u64,
        sum: u64,
    }

    impl Histogram {
        fn parse(text: &str) -> Option<Self> {
            let value_of =
                |line: &str| -> Option<u64> { line.rsplit("} ").next()?.trim().parse().ok() };
            let mut buckets = Vec::new();
            let mut count = None;
            let mut sum = None;
            for line in text.lines() {
                if let Some(rest) = line.strip_prefix("livekit_webhook_queue_length_bucket{") {
                    buckets.push(value_of(rest)?);
                } else if let Some(rest) = line.strip_prefix("livekit_webhook_queue_length_count{")
                {
                    count = Some(value_of(rest)?);
                } else if let Some(rest) = line.strip_prefix("livekit_webhook_queue_length_sum{") {
                    sum = Some(value_of(rest)?);
                }
            }
            Some(Self {
                buckets,
                count: count?,
                sum: sum?,
            })
        }

        /// The invariants that hold for *any* sequence of observations, so a scrape
        /// that violated them was not reading a real queue.
        fn check(&self) -> Result<(), String> {
            if self.buckets.len() != QUEUE_LENGTH_BUCKETS.len() + 1 {
                return Err(format!(
                    "rendered {} bucket lines, expected {}",
                    self.buckets.len(),
                    QUEUE_LENGTH_BUCKETS.len() + 1
                ));
            }
            for (bound, got) in QUEUE_LENGTH_BUCKETS.iter().zip(&self.buckets) {
                if got > &self.count {
                    return Err(format!("le={bound} is {got}, above _count={}", self.count));
                }
            }
            for pair in self.buckets.windows(2) {
                if pair[0] > pair[1] {
                    return Err(format!(
                        "buckets are not cumulative: {} then {}",
                        pair[0], pair[1]
                    ));
                }
            }
            if self.buckets.last() != Some(&self.count) {
                return Err(format!(
                    "le=+Inf is {} but _count is {}",
                    self.buckets.last().unwrap(),
                    self.count
                ));
            }
            if !(self.count..=self.count * 200).contains(&self.sum) {
                return Err(format!(
                    "_sum={} is unreachable for _count={} across depths 1..=200",
                    self.sum, self.count
                ));
            }
            Ok(())
        }
    }

    #[test]
    fn idle_node_exports_the_zero_histogram_and_no_counter_like_the_go_capture() {
        let mut out = "# EOF\n".to_string();
        append_webhook(&mut out, "ND_wQY4g65EWLUg", &WebhookStats::new().snapshot());
        // Byte-for-byte the webhook block of the committed idle Go scrape, whose
        // node id is the one in that capture.
        assert_eq!(
            out,
            "# HELP livekit_webhook_queue_length \n\
             # TYPE livekit_webhook_queue_length histogram\n\
             livekit_webhook_queue_length_bucket{node_id=\"ND_wQY4g65EWLUg\",node_type=\"SERVER\",le=\"1\"} 0\n\
             livekit_webhook_queue_length_bucket{node_id=\"ND_wQY4g65EWLUg\",node_type=\"SERVER\",le=\"2\"} 0\n\
             livekit_webhook_queue_length_bucket{node_id=\"ND_wQY4g65EWLUg\",node_type=\"SERVER\",le=\"3\"} 0\n\
             livekit_webhook_queue_length_bucket{node_id=\"ND_wQY4g65EWLUg\",node_type=\"SERVER\",le=\"4\"} 0\n\
             livekit_webhook_queue_length_bucket{node_id=\"ND_wQY4g65EWLUg\",node_type=\"SERVER\",le=\"5\"} 0\n\
             livekit_webhook_queue_length_bucket{node_id=\"ND_wQY4g65EWLUg\",node_type=\"SERVER\",le=\"10\"} 0\n\
             livekit_webhook_queue_length_bucket{node_id=\"ND_wQY4g65EWLUg\",node_type=\"SERVER\",le=\"20\"} 0\n\
             livekit_webhook_queue_length_bucket{node_id=\"ND_wQY4g65EWLUg\",node_type=\"SERVER\",le=\"40\"} 0\n\
             livekit_webhook_queue_length_bucket{node_id=\"ND_wQY4g65EWLUg\",node_type=\"SERVER\",le=\"80\"} 0\n\
             livekit_webhook_queue_length_bucket{node_id=\"ND_wQY4g65EWLUg\",node_type=\"SERVER\",le=\"+Inf\"} 0\n\
             livekit_webhook_queue_length_sum{node_id=\"ND_wQY4g65EWLUg\",node_type=\"SERVER\"} 0\n\
             livekit_webhook_queue_length_count{node_id=\"ND_wQY4g65EWLUg\",node_type=\"SERVER\"} 0\n\
             # EOF\n"
        );
    }

    #[test]
    fn four_immediate_dispatches_reproduce_the_go_success_capture() {
        let stats = WebhookStats::new();
        // `drain-go-metrics-pre-term.txt:382-398`: four events, each queued into an
        // empty queue and each delivered.
        for _ in 0..4 {
            stats.record_queue_length(1);
            stats.inc_send_outcome(true);
        }
        let mut out = String::new();
        append_webhook(&mut out, "ND_RVFfixqzyXqQ", &stats.snapshot());
        assert!(out.contains("livekit_webhook_dispatch_total{node_id=\"ND_RVFfixqzyXqQ\",node_type=\"SERVER\",reason=\"\",status=\"success\"} 4\n"));
        assert!(
            lines(&out, "livekit_webhook_queue_length")
                .iter()
                .all(|line| line.ends_with("} 4"))
        );
        assert!(!out.contains("status=\"failure\""));
        assert!(!out.contains("status=\"drop\""));
    }

    #[test]
    fn a_backlog_reproduces_the_go_cumulative_buckets_and_sum() {
        let stats = WebhookStats::new();
        // `campaign7-go-after-room-close-p0.txt:563-576`: eight enqueues with
        // post-push depths 1,1,2,3,4,5,6,7 against a stalled sink.
        for depth in [1usize, 1, 2, 3, 4, 5, 6, 7] {
            stats.record_queue_length(depth);
        }
        stats.inc_send_outcome(false);
        let s = stats.snapshot();
        assert_eq!(
            s.queue_buckets,
            [2, 3, 4, 5, 6, 8, 8, 8, 8, 8],
            "an observation lands in its own bucket and every wider one"
        );
        assert_eq!((s.queue_count, s.queue_sum), (8, 29));
        let mut out = String::new();
        append_webhook(&mut out, "ND_r6YWtEwEfZh5", &s);
        assert!(out.contains("livekit_webhook_queue_length_bucket{node_id=\"ND_r6YWtEwEfZh5\",node_type=\"SERVER\",le=\"5\"} 6\n"));
        assert!(out.contains("livekit_webhook_queue_length_sum{node_id=\"ND_r6YWtEwEfZh5\",node_type=\"SERVER\"} 29\n"));
        assert!(out.contains("livekit_webhook_queue_length_count{node_id=\"ND_r6YWtEwEfZh5\",node_type=\"SERVER\"} 8\n"));
        assert!(out.contains("reason=\"\",status=\"failure\"} 1\n"));
        assert!(
            out.find("_sum").expect("sum line") < out.find("_count{node_id").expect("count line"),
            "Go writes sum before count"
        );
    }

    #[test]
    fn drop_reasons_are_separate_series_sorted_by_status_then_reason() {
        let stats = WebhookStats::new();
        stats.inc_drop(REASON_AGE);
        stats.inc_drop(REASON_QUEUE_FULL);
        stats.inc_drop(REASON_AGE);
        stats.inc_send_outcome(true);
        let mut out = String::new();
        append_webhook(&mut out, "ND_x", &stats.snapshot());
        let series: Vec<&str> = out
            .lines()
            .filter(|line| line.starts_with("livekit_webhook_dispatch_total{"))
            .map(|line| line.split("node_type=\"SERVER\",").nth(1).expect("labels"))
            .collect();
        assert_eq!(
            series,
            vec![
                "reason=\"age\",status=\"drop\"} 2",
                "reason=\"queue is full\",status=\"drop\"} 1",
                "reason=\"\",status=\"success\"} 1",
            ]
        );
    }

    #[test]
    fn an_observation_above_the_widest_bucket_only_reaches_plus_inf() {
        let stats = WebhookStats::new();
        stats.record_queue_length(200);
        let s = stats.snapshot();
        assert_eq!(&s.queue_buckets[..9], &[0; 9]);
        assert_eq!(s.queue_buckets[9], 1);
        assert_eq!((s.queue_count, s.queue_sum), (1, 200));
    }

    #[test]
    fn node_id_is_escaped_and_the_block_keeps_one_eof() {
        let mut out = "livekit_room_total 1\n# EOF\n".to_string();
        append_webhook(&mut out, "ND_\"x", &WebhookStats::new().snapshot());
        assert!(out.starts_with("livekit_room_total 1\n"));
        assert!(out.contains("node_id=\"ND_\\\"x\",node_type=\"SERVER\",le=\"1\""));
        assert_eq!(out.matches("# EOF").count(), 1);
        assert!(out.ends_with("# EOF\n"));
    }

    /// What an operator actually reads is the exposition text, so the same conserved
    /// quantity is asserted on the rendered lines: every scrape must carry cumulative
    /// buckets, `+Inf == _count`, and a `_sum` the observed depths could add up to.
    /// A scrape that reads the family as independent values can break all three while
    /// each individual counter stays correct.
    #[test]
    fn a_scrape_of_a_busy_notifier_never_renders_an_impossible_histogram() {
        use std::sync::atomic::{AtomicBool, Ordering};

        // (depth, expected sum contribution) pairs that span every boundary.
        const DEPTHS: [usize; 5] = [1, 3, 9, 79, 200];
        const THREADS: usize = 4;
        const ROUNDS: usize = 5_000;

        let stats = Arc::new(WebhookStats::new());
        let stop = Arc::new(AtomicBool::new(false));
        // Start sampling once each writer has published its first observation.
        // Otherwise all four initial samples can precede thread creation.
        let started = Arc::new(std::sync::Barrier::new(THREADS + 1));
        let scraper = {
            let (stats, stop) = (Arc::clone(&stats), Arc::clone(&stop));
            let started = Arc::clone(&started);
            std::thread::spawn(move || {
                started.wait();
                let mut scrapes = 0usize;
                let mut last = (0u64, 0u64);
                loop {
                    let mut block = String::new();
                    append_webhook(&mut block, "ND_concurrent", &stats.snapshot());
                    let observed = match Histogram::parse(&block) {
                        Some(observed) => observed,
                        None => {
                            stop.store(true, Ordering::Relaxed);
                            panic!("scrape {scrapes} rendered no queue-length family:\n{block}");
                        }
                    };
                    scrapes += 1;
                    if scrapes == 1 {
                        assert!(observed.count >= THREADS as u64);
                    }
                    if let Err(why) = observed.check() {
                        stop.store(true, Ordering::Relaxed);
                        panic!("scrape {scrapes}: {why}");
                    }
                    // Two scrapes of a cumulative counter cannot disagree about
                    // direction; the whole family sits behind one lock, so the pair
                    // moves together or not at all.
                    if observed.count < last.0 || observed.sum < last.1 {
                        stop.store(true, Ordering::Relaxed);
                        panic!(
                            "count went {} -> {} and sum {} -> {} across two scrapes",
                            last.0, observed.count, last.1, observed.sum
                        );
                    }
                    last = (observed.count, observed.sum);
                    if stop.load(Ordering::Relaxed) {
                        return scrapes;
                    }
                }
            })
        };
        let producers: Vec<_> = (0..THREADS)
            .map(|thread| {
                let (stats, stop) = (Arc::clone(&stats), Arc::clone(&stop));
                let started = Arc::clone(&started);
                std::thread::spawn(move || {
                    for round in 0..ROUNDS {
                        if stop.load(Ordering::Relaxed) {
                            return;
                        }
                        stats.record_queue_length(DEPTHS[(round + thread) % DEPTHS.len()]);
                        stats.inc_send_outcome(round % 2 == 0);
                        if round == 0 {
                            started.wait();
                        }
                    }
                })
            })
            .collect();
        let joined: Vec<_> = producers.into_iter().map(|h| h.join()).collect();
        stop.store(true, Ordering::Relaxed);
        let scrapes = scraper.join().expect("the scraping thread panicked");
        assert!(
            joined.iter().all(|r| r.is_ok()),
            "a producing thread stopped early: {joined:?}"
        );
        assert!(
            scrapes >= 50,
            "only {scrapes} scrapes overlapped {} observations, so the legs never ran \
             concurrently",
            THREADS * ROUNDS
        );
        let final_block = {
            let mut block = String::new();
            append_webhook(&mut block, "ND_concurrent", &stats.snapshot());
            block
        };
        let final_histogram = Histogram::parse(&final_block)
            .expect("the final scrape must still render the queue-length family");
        // Each thread cycles the five depths 1_000 times, so the cumulative counts are
        // known exactly: le=1/2 hold only depth 1, le=3/4/5 add depth 3, le=10/20/40 add
        // depth 9, le=80 adds 79, and depth 200 reaches only +Inf.
        assert_eq!(
            final_histogram.buckets,
            vec![
                4_000, 4_000, 8_000, 8_000, 8_000, 12_000, 12_000, 12_000, 16_000, 20_000
            ],
            "after {scrapes} scrapes"
        );
        assert_eq!(final_histogram.count, (THREADS * ROUNDS) as u64);
        assert_eq!(
            final_histogram.sum,
            4_000 * 292,
            "sum of the observed depths"
        );
        assert_eq!(
            final_block
                .lines()
                .filter(|line| line.starts_with("livekit_webhook_dispatch_total{"))
                .count(),
            2,
            "the dispatch family must carry exactly the success and failure series"
        );
        assert_eq!(
            lines(&final_block, "livekit_webhook_queue_length").len(),
            12
        );
        final_histogram
            .check()
            .expect("the settled scrape must satisfy the invariants the load loop asserted");
    }
}

#[cfg(test)]
mod packet_bytes_counter_tests {
    use super::*;

    fn stats(bytes_in: u64, bytes_out: u64, retransmit: u64) -> rtc_runtime::NodeStats {
        rtc_runtime::NodeStats {
            bytes_in,
            bytes_out,
            retransmit_bytes_out: retransmit,
            packets_in: u64::from(bytes_in > 0),
            packets_out: u64::from(bytes_out > 0),
            ..Default::default()
        }
    }

    #[test]
    fn idle_process_omits_the_whole_family_like_the_lazy_go_counter() {
        let mut out = "# EOF\n".to_string();
        append_packet_bytes(&mut out, "ND_idle", &stats(0, 0, 0));
        assert_eq!(out, "# EOF\n", "no HELP, TYPE or sample before any traffic");
    }

    #[test]
    fn sample_name_has_no_total_suffix_and_labels_match_the_measured_go_order() {
        let mut out = "# EOF\n".to_string();
        append_packet_bytes(&mut out, "ND_x", &stats(11300, 15019, 0));
        assert_eq!(
            out,
            "# HELP livekit_packet_bytes \n\
             # TYPE livekit_packet_bytes counter\n\
             livekit_packet_bytes{country=\"\",direction=\"incoming\",node_id=\"ND_x\",node_type=\"SERVER\",transmission=\"initial\"} 11300\n\
             livekit_packet_bytes{country=\"\",direction=\"outgoing\",node_id=\"ND_x\",node_type=\"SERVER\",transmission=\"initial\"} 15019\n\
             # EOF\n"
        );
        assert!(!out.contains("livekit_packet_bytes_total"));
        assert_eq!(out.matches("# EOF").count(), 1);
    }

    #[test]
    fn downstream_retransmissions_are_their_own_series_and_leave_initial_disjoint() {
        let mut out = "# EOF\n".to_string();
        append_packet_bytes(&mut out, "ND_x", &stats(0, 1000, 250));
        assert!(out.contains("direction=\"outgoing\",node_id=\"ND_x\",node_type=\"SERVER\",transmission=\"initial\"} 750\n"));
        assert!(out.contains("direction=\"outgoing\",node_id=\"ND_x\",node_type=\"SERVER\",transmission=\"retransmit\"} 250\n"));
        // The Agent sums every outgoing line, so the split must not change the total.
        let total: u64 = out
            .lines()
            .filter(|l| {
                l.starts_with("livekit_packet_bytes{") && l.contains("direction=\"outgoing\"")
            })
            .map(|l| l.rsplit(' ').next().unwrap().parse::<u64>().unwrap())
            .sum();
        assert_eq!(total, 1000);
    }

    #[test]
    fn upstream_retransmissions_stay_folded_into_initial() {
        let mut out = "# EOF\n".to_string();
        append_packet_bytes(&mut out, "ND_x", &stats(500, 0, 0));
        assert!(out.contains("direction=\"incoming\",node_id=\"ND_x\",node_type=\"SERVER\",transmission=\"initial\"} 500\n"));
        assert!(!out.contains("direction=\"incoming\",node_id=\"ND_x\",node_type=\"SERVER\",transmission=\"retransmit\""));
    }

    #[test]
    fn a_subscriber_only_process_exposes_outgoing_without_incoming() {
        let mut out = "# EOF\n".to_string();
        append_packet_bytes(&mut out, "ND_x", &stats(0, 900, 0));
        assert!(out.contains("direction=\"outgoing\""));
        assert!(
            !out.contains("direction=\"incoming\""),
            "Go creates each direction's child separately"
        );
        assert_eq!(out.matches("# EOF").count(), 1);
    }

    #[test]
    fn repeated_scrapes_never_reset_or_double_count_the_process_total() {
        let s = stats(11300, 15019, 0);
        let mut first = "# EOF\n".to_string();
        let mut second = "# EOF\n".to_string();
        append_packet_bytes(&mut first, "ND_x", &s);
        append_packet_bytes(&mut second, "ND_x", &s);
        assert_eq!(first, second, "scraping is not a sampling event");
    }

    #[test]
    fn node_id_is_escaped_once_and_appends_after_an_existing_family() {
        let mut out = "livekit_room_total 1\n# EOF\n".to_string();
        append_packet_bytes(&mut out, "ND_\"x", &stats(1, 1, 0));
        assert!(out.starts_with("livekit_room_total 1\n"));
        assert!(out.contains("node_id=\"ND_\\\"x\""));
        assert_eq!(out.matches("# EOF").count(), 1);
        assert!(out.ends_with("# EOF\n"));
    }
}

#[cfg(test)]
mod rtcp_nack_counter_tests {
    use super::*;

    fn stats(incoming: u64, outgoing: u64) -> rtc_runtime::NodeStats {
        rtc_runtime::NodeStats {
            nacks_incoming: incoming,
            nacks_outgoing: outgoing,
            ..Default::default()
        }
    }

    fn exported(out: &str) -> Vec<(String, u64)> {
        out.lines()
            .filter(|l| l.starts_with("livekit_nack_total{"))
            .map(|l| {
                let direction = l
                    .split("direction=\"")
                    .nth(1)
                    .unwrap()
                    .split('"')
                    .next()
                    .unwrap()
                    .to_string();
                (direction, l.rsplit(' ').next().unwrap().parse().unwrap())
            })
            .collect()
    }

    #[test]
    fn idle_process_omits_the_whole_family_like_the_lazy_go_counter() {
        let mut out = "# EOF\n".to_string();
        append_rtcp_nack(&mut out, "ND_idle", &stats(0, 0));
        assert_eq!(out, "# EOF\n", "no HELP, TYPE or sample before any NACK");
    }

    /// The pinned binary's `outgoing`-only child, copied from
    /// `~/Library/Caches/livekit-artifacts/u1d-432a2-20261217/samples/r1-go/0022.txt:201-203`.
    #[test]
    fn sample_name_has_no_total_suffix_and_labels_match_the_measured_go_order() {
        let mut out = "# EOF\n".to_string();
        append_rtcp_nack(&mut out, "ND_x", &stats(4, 144));
        assert_eq!(
            out,
            "# HELP livekit_nack_total \n\
             # TYPE livekit_nack_total counter\n\
             livekit_nack_total{country=\"\",direction=\"incoming\",node_id=\"ND_x\",node_type=\"SERVER\"} 4\n\
             livekit_nack_total{country=\"\",direction=\"outgoing\",node_id=\"ND_x\",node_type=\"SERVER\"} 144\n\
             # EOF\n"
        );
        assert!(!out.contains("livekit_nack_total_total"));
        assert_eq!(out.matches("# EOF").count(), 1);
    }

    #[test]
    fn a_subscriber_only_process_exposes_outgoing_without_incoming() {
        let mut out = "# EOF\n".to_string();
        append_rtcp_nack(&mut out, "ND_x", &stats(0, 900));
        assert_eq!(exported(&out), vec![("outgoing".into(), 900)]);
        assert_eq!(out.matches("# EOF").count(), 1);
    }

    #[test]
    fn a_publisher_only_process_exposes_incoming_without_outgoing() {
        let mut out = "# EOF\n".to_string();
        append_rtcp_nack(&mut out, "ND_x", &stats(900, 0));
        assert_eq!(exported(&out), vec![("incoming".into(), 900)]);
    }

    #[test]
    fn the_children_sum_to_the_node_rpc_total_exactly_once() {
        let s = stats(41, 144);
        let mut out = "# EOF\n".to_string();
        append_rtcp_nack(&mut out, "ND_x", &s);
        let total: u64 = exported(&out).into_iter().map(|(_, v)| v).sum();
        assert_eq!(
            total,
            s.nacks_incoming + s.nacks_outgoing,
            "`NodeStats.nack_total` is the same sum, so no NACK may be exported twice"
        );
        let mut first = "# EOF\n".to_string();
        let mut second = "# EOF\n".to_string();
        append_rtcp_nack(&mut first, "ND_x", &s);
        append_rtcp_nack(&mut second, "ND_x", &s);
        assert_eq!(first, second, "scraping is not a sampling event");
    }

    #[test]
    fn node_id_is_escaped_once_and_appends_after_an_existing_family() {
        let mut out = "livekit_room_total 1\n# EOF\n".to_string();
        append_rtcp_nack(&mut out, "ND_\"x", &stats(0, 1));
        assert!(out.starts_with("livekit_room_total 1\n"));
        assert!(out.contains("node_id=\"ND_\\\"x\""));
        assert_eq!(out.matches("# EOF").count(), 1);
        assert!(out.ends_with("# EOF\n"));
    }
}

#[cfg(test)]
mod rtx_capped_counter_tests {
    use super::*;

    fn stats(audio: u64, video: u64) -> rtc_runtime::NodeStats {
        rtc_runtime::NodeStats {
            rtx_capped_audio: audio,
            rtx_capped_video: video,
            ..Default::default()
        }
    }

    /// The budget is off by default (`sfu.DefaultRTXBudgetConfig` has no ratio, so
    /// `newRTXBudget` returns nil) and `RecordRTXCapped` is the only writer, so the Go
    /// scrape has no such family until a down track actually caps a NACK. The sealed
    /// paired scrapes of `~/Library/Caches/livekit-artifacts/u1d-432a2-20261217/samples`
    /// carry `livekit_rtx_capped_total: false` on every Go and Rust sample for the same
    /// reason.
    #[test]
    fn idle_process_omits_the_whole_family_like_the_lazy_go_counter() {
        let mut out = "# EOF\n".to_string();
        append_rtx_capped(&mut out, "ND_idle", &stats(0, 0));
        assert_eq!(out, "# EOF\n", "no HELP, TYPE or sample before any cap");
    }

    /// `kind` is pion's `RTPCodecType.String()` (`rtpcodec.go:28-37`), which is lowercase,
    /// and client_golang sorts the label pairs inside each sample
    /// (`registry.go:972-976`), giving `kind,node_id,node_type`.
    #[test]
    fn sample_names_the_kind_in_lower_case_with_labels_in_go_order() {
        let mut out = "# EOF\n".to_string();
        append_rtx_capped(&mut out, "ND_x", &stats(3, 17));
        assert_eq!(
            out,
            "# HELP livekit_rtx_capped_total NACKed packets not retransmitted because the down track was over its retransmission budget.\n\
             # TYPE livekit_rtx_capped_total counter\n\
             livekit_rtx_capped_total{kind=\"audio\",node_id=\"ND_x\",node_type=\"SERVER\"} 3\n\
             livekit_rtx_capped_total{kind=\"video\",node_id=\"ND_x\",node_type=\"SERVER\"} 17\n\
             # EOF\n"
        );
        assert!(!out.contains("livekit_rtx_capped_total_total"));
        assert!(!out.contains("kind=\"VIDEO\""));
        assert_eq!(out.matches("# EOF").count(), 1);
    }

    #[test]
    fn a_video_only_subscriber_exports_one_child_without_an_audio_zero() {
        let mut out = "# EOF\n".to_string();
        append_rtx_capped(&mut out, "ND_x", &stats(0, 900));
        assert_eq!(
            out.lines()
                .filter(|l| l.starts_with("livekit_rtx_capped_total{"))
                .count(),
            1
        );
        assert!(out.contains("kind=\"video\""));
        assert!(!out.contains("kind=\"audio\""));
    }

    #[test]
    fn scraping_is_not_a_sampling_event_and_node_id_escapes_once() {
        let s = stats(41, 144);
        let mut first = "# EOF\n".to_string();
        let mut second = "# EOF\n".to_string();
        append_rtx_capped(&mut first, "ND_x", &s);
        append_rtx_capped(&mut second, "ND_x", &s);
        assert_eq!(first, second);
        let total: u64 = first
            .lines()
            .filter(|l| l.starts_with("livekit_rtx_capped_total{"))
            .map(|l| l.rsplit(' ').next().unwrap().parse::<u64>().unwrap())
            .sum();
        assert_eq!(total, s.rtx_capped_audio + s.rtx_capped_video);
        let mut out = "livekit_room_total 1\n# EOF\n".to_string();
        append_rtx_capped(&mut out, "ND_\"x", &stats(0, 1));
        assert!(out.starts_with("livekit_room_total 1\n"));
        assert!(out.contains("node_id=\"ND_\\\"x\""));
        assert_eq!(out.matches("# EOF").count(), 1);
    }
}

pub async fn serve(
    listener: tokio::net::TcpListener,
    app: Router,
    shutdown: shutdown::Shutdown,
) -> std::io::Result<()> {
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown.wait())
        .await
}

/// Shutdown broadcast shared by the HTTP listeners.
pub mod shutdown {
    use tokio::sync::watch;

    #[derive(Clone)]
    pub struct Shutdown(pub watch::Receiver<bool>);

    impl Shutdown {
        pub async fn wait(mut self) {
            while !*self.0.borrow() {
                if self.0.changed().await.is_err() {
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
mod basic_auth_public_entry_tests {
    use super::*;
    #[test]
    fn existing_authorization_entry_accepts_source_case_insensitive_scheme() {
        let expected = ("owned-user".to_owned(), "owned-pass!".to_owned());
        let encoded = base64::engine::general_purpose::STANDARD.encode(b"owned-user:owned-pass!");
        for scheme in ["Basic", "basic", "bAsIc"] {
            let mut headers = HeaderMap::new();
            headers.insert(
                header::AUTHORIZATION,
                format!("{scheme} {encoded}").parse().unwrap(),
            );
            assert!(
                authorized(&headers, &expected),
                "actual source BasicAuth permits ASCII scheme case"
            );
        }
    }
}

#[cfg(test)]
mod basic_auth_byte_decoder_tests {
    use super::*;
    #[test]
    fn source_decoder_preserves_bytes_and_exact_whitespace_rules() {
        let expected = ("u".to_owned(), "p!".to_owned());
        for auth in [
            b"Basic dTpwIQ==".as_slice(),
            b"Basic dTpwIR==",
            b"basic dTpw\r\nIQ==",
        ] {
            assert!(authorized_bytes(auth, &expected));
        }
        for auth in [
            b"Basic dTpwIQ".as_slice(),
            b"Basic dTpw IQ==",
            b"Basic\tdTpwIQ==",
            b" Basic dTpwIQ==",
            b"Basic  dTpwIQ==",
            b"Basic dTpwIQ===",
            b"Basic dXNlcg==",
            b"Basic dTpwIg==",
        ] {
            assert!(!authorized_bytes(auth, &expected));
        }
        assert!(
            !authorized_bytes(b"Basic dTr/", &("u".into(), "\u{fffd}".into())),
            "invalid decoded UTF8 must not become replacement character"
        );
        let expected = ("u".to_owned(), "p:q".to_owned());
        assert!(authorized_bytes(b"Basic dTpwOnE=", &expected));
        assert!(
            !authorized_bytes(b"Basic dTpwOnE=", &("u:p".into(), "q".into())),
            "split at first colon only"
        );
    }
}

#[cfg(test)]
#[path = "metrics_auth_handler_tests.rs"]
mod metrics_auth_handler_tests;

#[cfg(test)]
#[path = "metrics_route_tests.rs"]
mod metrics_route_tests;

#[cfg(test)]
mod forward_histogram_tests {
    use super::*;
    #[test]
    fn real_collector_histogram_is_exported_once_with_source_units_and_escaping() {
        let now = std::time::Instant::now();
        let collector =
            rtc_core::forward_stats::ForwardStats::new(100_000_000, 100_000_000, 100_000_000, now)
                .unwrap();
        collector.record_forward_samples(
            now + std::time::Duration::from_millis(5),
            [now, now + std::time::Duration::from_millis(4)],
        );
        collector.tick(now + std::time::Duration::from_millis(100));
        let snapshot = collector.snapshot();
        let mut out = "# EOF\n".to_string();
        append_forward_histogram(&mut out, "ND_\"x", &snapshot);
        assert!(out.contains("le=\"1e+06\"} 1\n"));
        assert!(out.contains("le=\"5e+06\"} 2\n"));
        assert!(out.contains("le=\"+Inf\"} 2\n"));
        assert!(out.contains("} 6000000\n"));
        assert!(out.contains("node_id=\"ND_\\\"x\""));
        assert_eq!(out.matches("# EOF").count(), 1);
        let mut next = String::new();
        append_forward_histogram(&mut next, "ND_\"x", &collector.snapshot());
        assert!(
            next.contains("le=\"+Inf\"} 2\n"),
            "scraping never observes cumulative samples a second time"
        );
    }

    /// The four `livekit_forward*` families as the pinned v1.14.1 binary exposes them at idle
    /// (`dur_go_loaded.txt:104-146` of `f8-room-quality-trailer-20261223`, node id
    /// substituted): registration order, the empty `# HELP` of the transit pair versus the
    /// sentence help of the processing pair, `%v` bucket bounds and `_sum` before `_count`.
    #[test]
    fn idle_forward_block_matches_the_recorded_go_scrape_line_for_line() {
        let snapshot = rtc_core::forward_stats::ForwardStatsSnapshot::default();
        let mut out = String::new();
        append_forward_histogram(&mut out, "ND_x", &snapshot);
        let expected = concat!(
            "# HELP livekit_forward_latency \n",
            "# TYPE livekit_forward_latency gauge\n",
            "livekit_forward_latency{node_id=\"ND_x\",node_type=\"SERVER\"} 0\n",
            "# HELP livekit_forward_latency_ns \n",
            "# TYPE livekit_forward_latency_ns histogram\n",
            "livekit_forward_latency_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"50000\"} 0\n",
            "livekit_forward_latency_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"100000\"} 0\n",
            "livekit_forward_latency_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"250000\"} 0\n",
            "livekit_forward_latency_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"500000\"} 0\n",
            "livekit_forward_latency_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"1e+06\"} 0\n",
            "livekit_forward_latency_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"2e+06\"} 0\n",
            "livekit_forward_latency_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"3e+06\"} 0\n",
            "livekit_forward_latency_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"5e+06\"} 0\n",
            "livekit_forward_latency_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"1e+07\"} 0\n",
            "livekit_forward_latency_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"2e+07\"} 0\n",
            "livekit_forward_latency_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"+Inf\"} 0\n",
            "livekit_forward_latency_ns_sum{node_id=\"ND_x\",node_type=\"SERVER\"} 0\n",
            "livekit_forward_latency_ns_count{node_id=\"ND_x\",node_type=\"SERVER\"} 0\n",
            "# HELP livekit_forward_processing_per_write Mean forwarding work per write to a subscriber, in ns: (end of fan-out - dequeue) / writes.\n",
            "# TYPE livekit_forward_processing_per_write gauge\n",
            "livekit_forward_processing_per_write{node_id=\"ND_x\",node_type=\"SERVER\"} 0\n",
            "# HELP livekit_forward_processing_per_write_ns Forwarding work per write to a subscriber of each forwarded packet, in ns: (end of fan-out - dequeue) / writes.\n",
            "# TYPE livekit_forward_processing_per_write_ns histogram\n",
            "livekit_forward_processing_per_write_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"500\"} 0\n",
            "livekit_forward_processing_per_write_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"1000\"} 0\n",
            "livekit_forward_processing_per_write_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"2000\"} 0\n",
            "livekit_forward_processing_per_write_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"3000\"} 0\n",
            "livekit_forward_processing_per_write_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"4000\"} 0\n",
            "livekit_forward_processing_per_write_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"5000\"} 0\n",
            "livekit_forward_processing_per_write_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"6000\"} 0\n",
            "livekit_forward_processing_per_write_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"8000\"} 0\n",
            "livekit_forward_processing_per_write_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"10000\"} 0\n",
            "livekit_forward_processing_per_write_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"12000\"} 0\n",
            "livekit_forward_processing_per_write_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"15000\"} 0\n",
            "livekit_forward_processing_per_write_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"20000\"} 0\n",
            "livekit_forward_processing_per_write_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"30000\"} 0\n",
            "livekit_forward_processing_per_write_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"50000\"} 0\n",
            "livekit_forward_processing_per_write_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"100000\"} 0\n",
            "livekit_forward_processing_per_write_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"250000\"} 0\n",
            "livekit_forward_processing_per_write_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"1e+06\"} 0\n",
            "livekit_forward_processing_per_write_ns_bucket{node_id=\"ND_x\",node_type=\"SERVER\",le=\"+Inf\"} 0\n",
            "livekit_forward_processing_per_write_ns_sum{node_id=\"ND_x\",node_type=\"SERVER\"} 0\n",
            "livekit_forward_processing_per_write_ns_count{node_id=\"ND_x\",node_type=\"SERVER\"} 0\n",
        );
        assert_eq!(out, format!("{expected}# EOF\n"));
    }
}

#[cfg(test)]
mod track_kind_gauge_tests {
    use super::*;
    use rtc_core::model::{TrackKind, TrackKindTally};

    /// The tally a node's rooms leave behind: `live` are the tracks still owned, `seen` kinds whose
    /// last track is gone, which Go keeps as a `0` child of the GaugeVec.
    fn tally(live: &[TrackKind], seen: &[TrackKind]) -> TrackKindTally {
        let mut tally = TrackKindTally::default();
        tally.recount(live.iter().copied());
        for kind in seen {
            tally.observe(*kind);
        }
        tally
    }

    /// `NodeStats` whose totals are the sum of their own `kind` children, the invariant the
    /// collection layer holds (`Room::published_track_kinds`, `MediaEngine::subscribed_track_kinds`).
    fn stats(
        published: &[TrackKind],
        gone: &[TrackKind],
        subscribed: &[TrackKind],
    ) -> rtc_runtime::NodeStats {
        let tracks_in_kinds = tally(published, gone);
        let tracks_out_kinds = tally(subscribed, &[]);
        rtc_runtime::NodeStats {
            tracks_in: tracks_in_kinds.total(),
            tracks_out: tracks_out_kinds.total(),
            tracks_in_kinds,
            tracks_out_kinds,
            ..Default::default()
        }
    }

    /// `(kind, value)` of every series of one family, in export order.
    fn values(out: &str, family: &str) -> Vec<(String, u64)> {
        out.lines()
            .filter_map(|line| line.strip_prefix(&format!("{family}{{")))
            .map(|line| {
                let (labels, value) = line.rsplit_once("} ").unwrap();
                let kind = labels
                    .strip_prefix("kind=\"")
                    .and_then(|rest| rest.split('"').next())
                    .unwrap();
                (kind.to_owned(), value.parse().unwrap())
            })
            .collect()
    }

    #[test]
    fn a_process_that_never_carried_a_track_exports_neither_family() {
        let mut out = "# EOF\n".to_string();
        append_track_kinds(&mut out, "ND_idle", &stats(&[], &[], &[]));
        assert_eq!(
            out, "# EOF\n",
            "an empty GaugeVec exports no HELP, TYPE or series, unlike the scalar the registry rendered"
        );
    }

    #[test]
    fn the_series_match_the_pinned_go_bytes_including_the_empty_help_text() {
        let mut out = "# EOF\n".to_string();
        append_track_kinds(&mut out, "ND_x", &stats(&[TrackKind::Audio], &[], &[]));
        assert_eq!(
            out,
            "# HELP livekit_track_published_total \n\
             # TYPE livekit_track_published_total gauge\n\
             livekit_track_published_total{kind=\"AUDIO\",node_id=\"ND_x\",node_type=\"SERVER\"} 1\n\
             # EOF\n",
            "Go's GaugeOpts sets no Help field, so the HELP line keeps its trailing space"
        );
        assert!(
            !out.contains("track_subscribed_total"),
            "the two GaugeVecs create their children independently"
        );
    }

    #[test]
    fn children_are_sorted_by_kind_and_the_zero_ones_stay_exported() {
        let mut out = "# EOF\n".to_string();
        // Two video tracks live, one audio child left at zero by the unpublish that ended it.
        append_track_kinds(
            &mut out,
            "ND_x",
            &stats(
                &[TrackKind::Video, TrackKind::Video],
                &[TrackKind::Audio],
                &[TrackKind::Video],
            ),
        );
        assert_eq!(
            values(&out, "livekit_track_published_total"),
            vec![("AUDIO".to_owned(), 0), ("VIDEO".to_owned(), 2)],
            "dropping the zero would lose a child Go still exports"
        );
        assert_eq!(
            values(&out, "livekit_track_subscribed_total"),
            vec![("VIDEO".to_owned(), 1)]
        );
        assert_eq!(
            out.matches("# EOF").count(),
            1,
            "both families share one EOF"
        );
    }

    #[test]
    fn the_children_sum_to_the_totals_the_api_reports() {
        let s = stats(
            &[TrackKind::Audio, TrackKind::Video, TrackKind::Audio],
            &[TrackKind::Data],
            &[TrackKind::Audio],
        );
        assert_eq!(s.tracks_in, 3);
        let mut out = "# EOF\n".to_string();
        append_track_kinds(&mut out, "ND_x", &s);
        let published: u64 = values(&out, "livekit_track_published_total")
            .into_iter()
            .map(|(_, value)| value)
            .sum();
        let subscribed: u64 = values(&out, "livekit_track_subscribed_total")
            .into_iter()
            .map(|(_, value)| value)
            .sum();
        assert_eq!(published, u64::from(s.tracks_in));
        assert_eq!(subscribed, u64::from(s.tracks_out));
    }

    #[test]
    fn an_open_protocol_kind_keeps_the_decimal_label_go_prints() {
        let mut out = "# EOF\n".to_string();
        append_track_kinds(
            &mut out,
            "ND_x",
            &stats(&[TrackKind::from_i32(7)], &[], &[]),
        );
        assert_eq!(
            values(&out, "livekit_track_published_total"),
            vec![("7".to_owned(), 1)],
            "protoc-gen-go prints the number for a value outside the enum"
        );
    }

    #[test]
    fn repeated_scrapes_render_the_same_children_and_counts() {
        let s = stats(&[TrackKind::Audio], &[TrackKind::Video], &[]);
        let mut first = "# EOF\n".to_string();
        let mut second = "# EOF\n".to_string();
        append_track_kinds(&mut first, "ND_x", &s);
        append_track_kinds(&mut second, "ND_x", &s);
        assert_eq!(first, second, "scraping is not a sampling event");
    }

    #[test]
    fn node_id_is_escaped_and_the_families_append_after_packet_bytes() {
        let mut out = "livekit_room_total 1\n# EOF\n".to_string();
        append_packet_bytes(
            &mut out,
            "ND_\"x",
            &rtc_runtime::NodeStats {
                bytes_in: 10,
                packets_in: 1,
                ..Default::default()
            },
        );
        append_track_kinds(
            &mut out,
            "ND_\"x",
            &stats(&[TrackKind::Video], &[], &[TrackKind::Video]),
        );
        assert!(out.starts_with("livekit_room_total 1\n"));
        let published = out
            .find("# HELP livekit_track_published_total ")
            .expect("published family");
        assert!(
            out.find("# HELP livekit_packet_bytes ").unwrap() < published
                && published < out.find("# HELP livekit_track_subscribed_total ").unwrap(),
            "{out}"
        );
        assert!(out.contains("node_id=\"ND_\\\"x\",node_type=\"SERVER\""));
        assert_eq!(out.matches("# EOF").count(), 1);
        assert!(out.ends_with("# EOF\n"));
    }
}

#[cfg(test)]
mod twirp_metric_tests {
    use super::*;
    use lk_compat::twirp::stats::{LATENCY_BUCKETS_MS, TwirpStats};
    use std::time::Duration;

    #[test]
    fn an_idle_node_leaves_both_twirp_families_absent() {
        let stats = TwirpStats::new();
        let mut out = "livekit_room_total 1\n# EOF\n".to_string();
        append_twirp(&mut out, "ND_idle", &stats.snapshot());
        assert_eq!(out, "livekit_room_total 1\n# EOF\n");
    }

    /// Line shape comes straight from the pinned v1.14.1 scrape
    /// (`u1c-metrics-20261217/go_loaded.txt:151-205`): empty help with a trailing space,
    /// alphabetical labels with `le` last, `_sum` before `_count`.
    #[test]
    fn rendered_children_match_the_go_line_shape() {
        let stats = TwirpStats::new();
        stats.record(
            "RoomService",
            Some("CreateRoom"),
            200,
            "",
            Duration::from_micros(900),
        );
        stats.record(
            "RoomService",
            Some("CreateRoom"),
            200,
            "",
            Duration::from_millis(7),
        );
        stats.record(
            "RoomService",
            None,
            404,
            "bad_route",
            Duration::from_millis(40),
        );
        let mut out = "# EOF\n".to_string();
        append_twirp(&mut out, "ND_bKCDf4dja9Ck", &stats.snapshot());
        let lines: Vec<&str> = out.trim_end().split('\n').collect();
        let node = "node_id=\"ND_bKCDf4dja9Ck\",node_type=\"SERVER\"";
        // The histogram block comes first, exactly as upstream gathers it.
        assert_eq!(lines[0], "# HELP livekit_node_twirp_request_latency_ms ");
        assert_eq!(
            lines[1],
            "# TYPE livekit_node_twirp_request_latency_ms histogram"
        );
        let per_child = LATENCY_BUCKETS_MS.len() + 3; // buckets, _sum, _count
        let unrouted = 2;
        assert_eq!(
            lines[unrouted],
            format!(
                "livekit_node_twirp_request_latency_ms_bucket{{method=\"\",{node},service=\"RoomService\",status=\"4xx\",le=\"5\"}} 0"
            )
        );
        assert_eq!(
            lines[unrouted + 1],
            format!(
                "livekit_node_twirp_request_latency_ms_bucket{{method=\"\",{node},service=\"RoomService\",status=\"4xx\",le=\"10\"}} 0"
            )
        );
        assert_eq!(
            lines[unrouted + LATENCY_BUCKETS_MS.len() + 1],
            format!(
                "livekit_node_twirp_request_latency_ms_sum{{method=\"\",{node},service=\"RoomService\",status=\"4xx\"}} 40"
            )
        );
        assert_eq!(
            lines[unrouted + LATENCY_BUCKETS_MS.len() + 2],
            format!(
                "livekit_node_twirp_request_latency_ms_count{{method=\"\",{node},service=\"RoomService\",status=\"4xx\"}} 1"
            )
        );
        let create = unrouted + per_child;
        assert_eq!(
            lines[create],
            format!(
                "livekit_node_twirp_request_latency_ms_bucket{{method=\"CreateRoom\",{node},service=\"RoomService\",status=\"200\",le=\"5\"}} 1"
            )
        );
        assert_eq!(
            lines[create + 1],
            format!(
                "livekit_node_twirp_request_latency_ms_bucket{{method=\"CreateRoom\",{node},service=\"RoomService\",status=\"200\",le=\"10\"}} 2"
            )
        );
        assert_eq!(
            lines[create + LATENCY_BUCKETS_MS.len() + 2],
            format!(
                "livekit_node_twirp_request_latency_ms_count{{method=\"CreateRoom\",{node},service=\"RoomService\",status=\"200\"}} 2"
            )
        );
        let status = 2 + 2 * per_child;
        assert_eq!(lines[status], "# HELP livekit_node_twirp_request_status ");
        assert_eq!(
            lines[status + 1],
            "# TYPE livekit_node_twirp_request_status counter"
        );
        assert_eq!(
            lines[status + 2],
            format!(
                "livekit_node_twirp_request_status{{code=\"\",method=\"CreateRoom\",{node},service=\"RoomService\",status=\"200\"}} 2"
            )
        );
        assert_eq!(
            lines[status + 3],
            format!(
                "livekit_node_twirp_request_status{{code=\"bad_route\",method=\"\",{node},service=\"RoomService\",status=\"4xx\"}} 1"
            )
        );
        assert_eq!(lines.last().copied(), Some("# EOF"));
        assert_eq!(out.matches("# EOF").count(), 1);
        // 900 us truncates into 0 ms like Go's `Duration.Milliseconds()`.
        assert_eq!(stats.snapshot().latency[1].sum_ms, 7);
    }

    #[test]
    fn bucket_labels_are_integers_and_the_last_is_infinity() {
        let stats = TwirpStats::new();
        stats.record(
            "Egress",
            Some("ListEgress"),
            500,
            "internal",
            Duration::from_millis(80_000),
        );
        let mut out = String::new();
        append_twirp(&mut out, "ND_b", &stats.snapshot());
        let les: Vec<&str> = out
            .lines()
            .filter(|l| l.starts_with("livekit_node_twirp_request_latency_ms_bucket"))
            .map(|l| l.split_once("le=\"").unwrap().1.split_once('"').unwrap().0)
            .collect();
        assert_eq!(
            les,
            vec![
                "5", "10", "25", "50", "100", "250", "500", "1000", "2500", "5000", "10000",
                "30000", "60000", "+Inf"
            ]
        );
        assert!(out.contains("livekit_node_twirp_request_status{code=\"internal\",method=\"ListEgress\",node_id=\"ND_b\",node_type=\"SERVER\",service=\"Egress\",status=\"5xx\"} 1"));
    }
}

#[cfg(test)]
mod fec_metric_tests {
    use super::*;
    use rtc_runtime::FecCounters;

    fn stats(fec: FecCounters) -> rtc_runtime::NodeStats {
        rtc_runtime::NodeStats {
            fec,
            ..Default::default()
        }
    }

    fn rendered(node_id: &str, fec: FecCounters) -> Vec<String> {
        let mut out = "# EOF\n".to_string();
        append_fec(&mut out, node_id, &stats(fec));
        out.lines().map(str::to_string).collect()
    }

    /// Upstream pre-creates every child, so an idle node exports the family at zero.
    #[test]
    fn an_idle_node_still_exports_all_six_children() {
        assert_eq!(
            rendered("ND_idle", FecCounters::default()),
            vec![
                "# HELP livekit_fec_bytes ",
                "# TYPE livekit_fec_bytes counter",
                "livekit_fec_bytes{direction=\"incoming\",node_id=\"ND_idle\",node_type=\"SERVER\",type=\"received\"} 0",
                "livekit_fec_bytes{direction=\"outgoing\",node_id=\"ND_idle\",node_type=\"SERVER\",type=\"sent\"} 0",
                "# HELP livekit_fec_total ",
                "# TYPE livekit_fec_total counter",
                "livekit_fec_total{direction=\"incoming\",node_id=\"ND_idle\",node_type=\"SERVER\",type=\"discarded\"} 0",
                "livekit_fec_total{direction=\"incoming\",node_id=\"ND_idle\",node_type=\"SERVER\",type=\"received\"} 0",
                "livekit_fec_total{direction=\"incoming\",node_id=\"ND_idle\",node_type=\"SERVER\",type=\"recovered\"} 0",
                "livekit_fec_total{direction=\"outgoing\",node_id=\"ND_idle\",node_type=\"SERVER\",type=\"sent\"} 0",
                "# EOF",
            ],
            "the incoming children sort discarded, received, recovered as Go sorts label values"
        );
    }

    #[test]
    fn counters_are_exported_verbatim_and_the_marker_appears_once() {
        let out = {
            let mut buf = "# HELP livekit_room_total \n# EOF\n".to_string();
            append_fec(
                &mut buf,
                "ND_bKCDf4dja9Ck",
                &stats(FecCounters {
                    packets_received: 41,
                    packets_recovered: 7,
                    packets_discarded: 3,
                    bytes_received: 12_300,
                    packets_sent: 18,
                    bytes_sent: 5_400,
                }),
            );
            buf
        };
        assert!(out.starts_with("# HELP livekit_room_total \n"));
        assert!(out.contains(
            "livekit_fec_bytes{direction=\"incoming\",node_id=\"ND_bKCDf4dja9Ck\",node_type=\"SERVER\",type=\"received\"} 12300"
        ));
        assert!(out.contains("type=\"recovered\"} 7"));
        assert!(out.contains("livekit_fec_total{direction=\"outgoing\",node_id=\"ND_bKCDf4dja9Ck\",node_type=\"SERVER\",type=\"sent\"} 18"));
        assert_eq!(out.matches("# EOF").count(), 1);
        assert!(out.ends_with("# EOF\n"));
    }
}

fn append_streams(
    out: &mut String,
    node_id: &str,
    stats: &lk_compat::data::stream_stats::StreamStats,
) {
    use lk_compat::data::stream_stats::{BYTES, DESTINATIONS};
    let rows = stats.snapshot();
    if rows.is_empty() {
        return;
    }
    if out.ends_with("# EOF\n") {
        out.truncate(out.len() - 6);
    }
    let node = escape(node_id);
    for (family, bounds) in [("bytes", &BYTES[..]), ("dest_count", &DESTINATIONS[..])] {
        let name = format!("livekit_datapacket_stream_{family}");
        let mut started = false;
        for ((mime, kind), row) in &rows {
            let (buckets, count, sum) = if family == "bytes" {
                (&row.bytes.buckets[..], row.bytes.count, row.bytes.sum)
            } else {
                (
                    &row.destinations.buckets[..],
                    row.destinations.count,
                    row.destinations.sum,
                )
            };
            if count == 0 {
                continue;
            }
            if !started {
                out.push_str(&format!("# HELP {name} \n# TYPE {name} histogram\n"));
                started = true;
            }
            let labels = format!(
                "mime_type=\"{mime}\",node_id=\"{node}\",node_type=\"SERVER\",type=\"{kind}\""
            );
            append_histogram_samples(out, &name, &labels, bounds, buckets, count, sum);
        }
    }
    out.push_str("# EOF\n");
}

#[test]
fn datapacket_stream_observes_headers_before_fanout() {
    use lk_compat::data::{LiveKitDataHandler, RELIABLE_LABEL};
    use lk_protocol::livekit::{
        DataPacket,
        data_packet::Value,
        data_stream::{Header, header::ContentHeader},
    };
    use prost::Message;
    use rtc_core::{
        data::{DataHandler, DataSender, DataVerdict},
        ids::{Identity, ParticipantSid},
        media_api::DataKind,
        model::ParticipantKind,
    };
    let handler = LiveKitDataHandler::new(Arc::new(lk_compat::rpc::RpcRegistry::new()));
    let sender = DataSender {
        sid: &ParticipantSid("PA_1".into()),
        identity: &Identity("alice".into()),
        hidden: false,
        is_agent: false,
        kind: ParticipantKind::Standard,
    };
    let publish = |total_length, destination_identities| {
        let packet = DataPacket {
            destination_identities,
            value: Some(Value::StreamHeader(Header {
                mime_type: "TeXT/plain".into(),
                content_header: Some(ContentHeader::TextHeader(Default::default())),
                total_length,
                ..Default::default()
            })),
            ..Default::default()
        };
        assert!(matches!(
            handler.inbound(
                &sender,
                DataKind::Reliable,
                RELIABLE_LABEL,
                &packet.encode_to_vec()
            ),
            DataVerdict::Forward { .. }
        ));
    };
    publish(None, vec![]);
    let mut out = String::from("# EOF\n");
    append_streams(&mut out, "n", &handler.streams);
    assert!(!out.contains("datapacket_stream_bytes"));
    publish(Some(0), vec!["a".into(), "b".into()]);
    publish(Some(129), vec![]);
    out.clear();
    append_streams(&mut out, "n", &handler.streams);
    let labels = r#"mime_type="text",node_id="n",node_type="SERVER",type="text""#;
    for (family, suffix, value) in [
        ("dest_count_count", "", "3"),
        ("dest_count_sum", "", "2"),
        ("dest_count_bucket", ",le=\"1\"", "2"),
        ("bytes_count", "", "2"),
        ("bytes_sum", "", "129"),
        ("bytes_bucket", ",le=\"128\"", "1"),
        ("bytes_bucket", ",le=\"512\"", "2"),
    ] {
        assert!(
            out.contains(&format!(
                "livekit_datapacket_stream_{family}{{{labels}{suffix}}} {value}\n"
            )),
            "{out}"
        );
    }
}
