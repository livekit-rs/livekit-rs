//! C368-p: the dedicated Prometheus listener has no route table and no method table.
//!
//! The pinned baseline builds `promHandler := promhttp.Handler()` and hands it to
//! `&http.Server{Handler: promHandler}` (`pkg/service/server.go:153-168`) — the optional BasicAuth
//! wrapper wraps the same object, so nothing on that port is ever dispatched by path or filtered by
//! method. Every request the listener accepts is answered by the exposition handler, except the
//! `OPTIONS *` form, which `net/http` answers before the handler chain and therefore before the
//! auth wrapper (`serverHandler.ServeHTTP` substitutes `globalOptionsHandler` for
//! `RequestURI == "*"`, and that handler writes no status and only `Content-Length: 0`).
//!
//! Case ids are the sealed matrix in
//! `livekit-docs/server/evidence/2026-10-28/metrics-listener-source96-actual/cases.json`; the paired
//! launched-binary replay lives in `tests/interop/prom-listener-route-policy/run-pair.py`. Two of
//! those ids are asserted there rather than here, because both are decided by the HTTP/1 encoder and
//! `oneshot` runs no encoder: HEAD, whose body the server suppresses while keeping the length, and
//! CONNECT, whose 2xx body hyper refuses to write at all (`proto/h1/role.rs:1304`).

use super::*;
use axum::body::Body;
use axum::http::{Method, Request};
use std::sync::Arc;
use tower::ServiceExt;

struct LocalProbe;
impl lk_config::netdetect::NetProbe for LocalProbe {
    fn local_addresses(&self) -> Vec<std::net::IpAddr> {
        vec![std::net::Ipv4Addr::LOCALHOST.into()]
    }
    fn external_ip(&self, _: &[String], _: bool) -> Result<std::net::IpAddr, String> {
        panic!("route-policy config must not discover external IP")
    }
    fn sleep(&self, _: std::time::Duration) {
        panic!("route-policy config must not retry discovery")
    }
}

async fn listener(auth: Option<(String, String)>) -> Router {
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
        net,
        events: Arc::new(rtc_core::events::NullSink),
        data: Arc::new(lk_compat::data::LiveKitDataHandler::new(Arc::new(
            lk_compat::rpc::RpcRegistry::new(),
        ))),
    });
    router(
        manager,
        auth,
        "owned-route-policy-node".into(),
        Arc::new(WebhookStats::new()),
        Arc::new(lk_compat::twirp::stats::TwirpStats::new()),
        Arc::default(),
    )
}

async fn ask(app: &Router, method: Method, target: &str, auth: Option<&str>) -> Response {
    let mut builder = Request::builder().method(method).uri(target);
    if let Some(value) = auth {
        builder = builder.header(header::AUTHORIZATION, value);
    }
    app.clone()
        .oneshot(builder.body(Body::empty()).unwrap())
        .await
        .unwrap()
}

fn basic(user: &str, pass: &str) -> String {
    use base64::Engine as _;
    let blob = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"));
    format!("Basic {blob}")
}

/// Every path and method the sealed matrix declares answers with the exposition, not with 404 or
/// 405. `//metrics`, `/metrics/`, `/a/../metrics` and `/owned-other` are all unroutable in a router
/// that only knows `GET /metrics`; they are all routable in a server that has no router.
#[tokio::test]
async fn open_listener_answers_every_path_and_method() {
    let app = listener(None).await;
    let canonical = ask(&app, Method::GET, "/metrics", None).await;
    assert_eq!(canonical.status(), StatusCode::OK, "path-canonical");
    let canonical_len = canonical
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let canonical_body = body_of(canonical).await;
    assert!(canonical_body.contains("# HELP"), "path-canonical body");
    assert_eq!(
        canonical_len.as_deref(),
        Some(canonical_body.len().to_string().as_str()),
        "the handler advertises the length of the body it returns"
    );

    // The sealed ids in the order the fixture declares them.
    let paths: [(&str, &str); 6] = [
        ("path-canonical", "/metrics"),
        ("path-root", "/"),
        ("path-unknown", "/owned-other"),
        ("path-trailing-slash", "/metrics/"),
        ("path-double-slash", "//metrics"),
        ("path-dot-segments", "/a/../metrics"),
    ];
    for (id, target) in paths {
        let r = ask(&app, Method::GET, target, None).await;
        assert_eq!(r.status(), StatusCode::OK, "{id} on {target}");
        let body = body_of(r).await;
        assert!(
            body.contains("# HELP"),
            "{id} must be the exposition: {body:?}"
        );
    }

    // A method table would answer 405 for HEAD too. The router runs the handler, which advertises the
    // same length as the GET; that the wire answer carries no body is the encoder's doing, which
    // `oneshot` does not exercise and the paired run grades.
    let head = ask(&app, Method::HEAD, "/metrics", None).await;
    assert_eq!(head.status(), StatusCode::OK, "method-head");
    assert_eq!(
        head.headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok()),
        canonical_len.as_deref(),
        "method-head advertises the same length as the GET body"
    );
    // Each remaining method the matrix declares, including one no HTTP client library emits.
    for (id, method) in [
        ("method-post", Method::POST),
        ("method-put", Method::PUT),
        ("method-patch", Method::PATCH),
        ("method-delete", Method::DELETE),
        ("method-options", Method::OPTIONS),
        ("method-trace", Method::TRACE),
        ("method-owned", Method::from_bytes(b"OWNED").unwrap()),
    ] {
        let r = ask(&app, method, "/metrics", None).await;
        assert_eq!(r.status(), StatusCode::OK, "{id}");
        assert!(body_of(r).await.contains("# HELP"), "{id} body");
    }
}

/// `OPTIONS *` never reaches the exposition handler: the server answers it itself, with no body and
/// no content type — and, because that substitution happens in `serverHandler.ServeHTTP`, it happens
/// ahead of the BasicAuth wrapper too.
#[tokio::test]
async fn options_star_is_answered_before_the_handler_and_before_auth() {
    let open = listener(None).await;
    let r = ask(&open, Method::OPTIONS, "*", None).await;
    assert_eq!(r.status(), StatusCode::OK, "options-star");
    assert!(r.headers().get(header::CONTENT_TYPE).is_none());
    assert_eq!(
        r.headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok()),
        Some("0"),
        "the general OPTIONS answer carries the length the baseline writes"
    );
    assert_eq!(body_of(r).await, "");

    let protected = listener(Some(("owned-prom-user".into(), "owned-prom-pass!".into()))).await;
    let r = ask(&protected, Method::OPTIONS, "*", None).await;
    assert_eq!(
        r.status(),
        StatusCode::OK,
        "options-star-valid on the auth port"
    );
    assert!(
        r.headers().get(header::WWW_AUTHENTICATE).is_none(),
        "the general OPTIONS answer precedes the auth wrapper"
    );
}

/// Authorization still fronts every path and method: the wrapper wraps the handler, so a request
/// that would be answered on the open listener gets the same 401 challenge wherever it points.
#[tokio::test]
async fn protected_listener_challenges_every_path_and_method() {
    let app = listener(Some(("owned-prom-user".into(), "owned-prom-pass!".into()))).await;
    let good = basic("owned-prom-user", "owned-prom-pass!");
    for (id, method, target) in [
        ("path-canonical", Method::GET, "/metrics"),
        ("unauthorized-root", Method::GET, "/"),
        ("unauthorized-unknown", Method::POST, "/owned-other"),
        ("unauthorized-head", Method::HEAD, "/metrics"),
    ] {
        let r = ask(&app, method.clone(), target, None).await;
        assert_eq!(
            r.status(),
            StatusCode::UNAUTHORIZED,
            "{id} without credentials"
        );
        assert_eq!(
            r.headers()
                .get(header::WWW_AUTHENTICATE)
                .and_then(|v| v.to_str().ok()),
            Some("Basic realm=\"Protected Area\""),
            "{id} challenge"
        );
        assert_eq!(
            ask(&app, method, target, Some(&good)).await.status(),
            StatusCode::OK,
            "{id} with credentials"
        );
    }
}

async fn body_of(response: Response) -> String {
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("body within budget");
    String::from_utf8_lossy(&bytes).into_owned()
}
