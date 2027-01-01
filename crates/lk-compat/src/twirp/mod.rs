//! Twirp v8 server for `/twirp/livekit.<Service>/<Method>` (impl-notes §2).
//!
//! Order of checks follows the generated handlers (`livekit_room.twirp.go`):
//! method must be POST → path `[/twirp]/<pkg.Service>/<Method>` → known method →
//! Content-Type → body read/decode → handler (with optional
//! `X-Twirp-Timeout-Ms` deadline). Every failure uses the Twirp JSON envelope.

mod body_reader;
pub mod codec;
pub(crate) mod decode_budget;
pub mod error;
pub mod other_services;
pub mod room_service;
pub mod stats;

use std::panic::AssertUnwindSafe;
use std::time::{Duration, Instant};

use axum::body::to_bytes;
use axum::extract::{Request, State};
use axum::http::{Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures_util::FutureExt;

use crate::auth::RequestAuth;
use crate::state::AppState;
use codec::Codec;
use error::{Code, TwirpError, go_quote};

pub const PATH_PREFIX: &str = "/twirp";
pub const TIMEOUT_HEADER: &str = "x-twirp-timeout-ms";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Service {
    Room,
    AgentDispatch,
    Egress,
    Ingress,
    Sip,
}

impl Service {
    const ALL: [Service; 5] = [
        Service::Room,
        Service::AgentDispatch,
        Service::Egress,
        Service::Ingress,
        Service::Sip,
    ];

    fn name(self) -> &'static str {
        match self {
            Service::Room => room_service::SERVICE,
            Service::AgentDispatch => other_services::AGENT_DISPATCH_SERVICE,
            Service::Egress => other_services::EGRESS_SERVICE,
            Service::Ingress => other_services::INGRESS_SERVICE,
            Service::Sip => other_services::SIP_SERVICE,
        }
    }

    fn methods(self) -> &'static [&'static str] {
        match self {
            Service::Room => room_service::METHODS,
            Service::AgentDispatch => other_services::AGENT_DISPATCH_METHODS,
            Service::Egress => other_services::EGRESS_METHODS,
            Service::Ingress => other_services::INGRESS_METHODS,
            Service::Sip => other_services::SIP_METHODS,
        }
    }

    /// The `service` label of the twirp request metrics: the generated handler stores
    /// `WithServiceName(ctx, "RoomService")` (`livekit_room.twirp.go:1555`), i.e. the service
    /// name without its package, while routing matches the qualified name.
    fn metric_name(self) -> &'static str {
        self.name().strip_prefix("livekit.").unwrap_or(self.name())
    }

    /// Mux registration `/twirp/livekit.<Service>/` (prefix match).
    fn for_path(path: &str) -> Option<Service> {
        Self::ALL.into_iter().find(|s| {
            path.strip_prefix(PATH_PREFIX)
                .and_then(|rest| rest.strip_prefix('/'))
                .and_then(|rest| rest.strip_prefix(s.name()))
                .is_some_and(|rest| rest.starts_with('/'))
        })
    }
}

/// `parseTwirpPath`: (prefix, "pkg.Service", "Method").
pub fn parse_twirp_path(path: &str) -> (String, String, String) {
    let parts: Vec<&str> = path.split('/').collect();
    if parts.len() < 2 {
        return (String::new(), String::new(), String::new());
    }
    let method = parts[parts.len() - 1].to_string();
    let service = parts[parts.len() - 2].to_string();
    let prefix = parts[..parts.len() - 2].join("/");
    (prefix, service, method)
}

fn not_found() -> Response {
    (
        StatusCode::NOT_FOUND,
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        "404 page not found\n",
    )
        .into_response()
}

fn body_limit(configured: u64) -> usize {
    match configured {
        0 => usize::MAX,
        n => usize::try_from(n).unwrap_or(usize::MAX),
    }
}

// Go newAPIDecodeGuard runs after authentication but before mux selection.
// Only the last two path segments determine the descriptor. Check the entire
// bounded body before Twirp frames the first JSON value or starts its hooks.
async fn preflight(req: &mut Request, limit: u64) -> Result<(), TwirpError> {
    use axum::body::Body;
    use futures_util::StreamExt;

    if req.method() != Method::POST {
        return Ok(());
    }
    let mut parts = req.uri().path().rsplit('/');
    let (Some(method), Some(service)) = (parts.next(), parts.next()) else {
        return Ok(());
    };
    let Some(input) = decode_budget::input_descriptor(service, method) else {
        return Ok(());
    };
    let Some(codec) = req.headers().get(header::CONTENT_TYPE)
        .and_then(|v| Codec::from_content_type(&String::from_utf8_lossy(v.as_bytes())))
    else {
        return Ok(());
    };

    let mut stream = std::mem::replace(req.body_mut(), Body::empty()).into_data_stream();
    let mut data = Vec::new();
    let max = body_limit(limit);
    while let Some(chunk) = stream.next().await {
        let error = match chunk {
            Ok(chunk) if chunk.len() <= max - data.len() => {
                data.extend_from_slice(&chunk);
                continue;
            }
            Ok(chunk) => {
                data.extend_from_slice(&chunk[..max - data.len()]);
                axum::Error::new(std::io::Error::other("http: request body too large"))
            }
            Err(error) => error,
        };
        // A read failure skips the guard. Replay the prefix and failure so
        // the selected decoder can still consume a complete first JSON value.
        *req.body_mut() = Body::from_stream(futures_util::stream::iter([
            Ok(bytes::Bytes::from(data)),
            Err(error),
        ]));
        return Ok(());
    }
    if let Some(err) = decode_budget::check(codec, &input, &data, limit) {
        return Err(err);
    }
    *req.body_mut() = Body::from(data);
    Ok(())
}

/// Axum handler for `/twirp/{*rest}` (any method).
pub async fn handle(State(state): State<AppState>, mut req: Request) -> Response {
    if let Err(err) = preflight(&mut req, state.config.http.max_request_body).await {
        return err.into_response();
    }
    let path = req.uri().path().to_string();
    let Some(service) = Service::for_path(&path) else {
        // Not one of the registered prefixes: Go mux default handler. Upstream records no
        // twirp metric here because no hook of the service ran.
        return not_found();
    };
    // `twirpLogger.startedAt` is stamped in `RequestReceived`, before the POST check
    // (`pkg/service/twirp.go:95`), so the whole handler span is measured.
    let started = Instant::now();
    let mut trace = Trace::default();
    let (resp, status, code) = match Box::pin(serve(&state, service, &path, req, &mut trace)).await
    {
        Ok(resp) => {
            let status = resp.status().as_u16();
            (resp, status, String::new())
        }
        Err(e) => {
            let status = e.code.http_status();
            let code = e.code.as_str().to_owned();
            (e.into_response(), status, code)
        }
    };
    if let Some(id) = trace.egress_id.as_deref() {
        tracing::info!(
            egressID = id,
            method = trace.method().unwrap_or_default(),
            sourceType = trace.egress_types.source,
            outputType = trace.egress_types.output,
            status, code = %code, "Twirp egress start"
        );
    }
    state.twirp_stats.record(
        service.metric_name(),
        trace.method(),
        status,
        &code,
        started.elapsed(),
    );
    resp
}

/// The request body, bounded by the same limit the Twirp handler would apply.
async fn read_body(
    codec: Codec,
    body: axum::body::Body,
    limit: usize,
) -> Result<bytes::Bytes, TwirpError> {
    match codec {
        Codec::Json => body_reader::json(body, limit)
            .await
            .map(bytes::Bytes::from)
            .map_err(|_| codec.body_read_error()),
        Codec::Protobuf => to_bytes(body, limit)
            .await
            .map_err(|_| codec.body_read_error()),
    }
}

/// What the hooks knew about a request when `ResponseSent` fired.
#[derive(Default)]
struct Trace {
    /// Set once routing reached the per-method Content-Type switch.
    routed_method: Option<String>,
    egress_id: Option<String>,
    egress_types: other_services::EgressTypes,
}

impl Trace {
    fn routed(&mut self, method: &str) {
        self.routed_method = Some(method.to_owned());
        self.egress_id = (method.starts_with("Start") && method.ends_with("Egress"))
            .then(|| rtc_core::ids::new_sid("EG_"));
    }

    fn method(&self) -> Option<&str> {
        self.routed_method.as_deref()
    }
}

#[tokio::test]
async fn egress_id_survives_decode_failure_only_for_start_methods() {
    let (state, net) = crate::test_support::state().await;
    for method in Service::Egress.methods() {
        let mut trace = Trace::default();
        let path = format!("/twirp/livekit.Egress/{method}");
        let request = axum::http::Request::post(&path)
            .header(header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from("{"))
            .unwrap();
        assert!(
            serve(&state, Service::Egress, &path, request, &mut trace)
                .await
                .is_err()
        );
        assert_eq!(trace.method(), Some(*method));
        if method.starts_with("Start") {
            assert!(trace.egress_id.as_deref().unwrap().starts_with("EG_"));
        } else {
            assert!(trace.egress_id.is_none());
        }
    }
    net.shutdown();
}

async fn serve(
    state: &AppState,
    service: Service,
    path: &str,
    req: Request,
    trace: &mut Trace,
) -> Result<Response, TwirpError> {
    let method = req.method().clone();
    if method != Method::POST {
        return Err(TwirpError::bad_route(
            format!(
                "unsupported method {} (only POST is allowed)",
                go_quote(method.as_str())
            ),
            method.as_str(),
            path,
        ));
    }
    let (prefix, pkg_service, rpc) = parse_twirp_path(path);
    if pkg_service != service.name() {
        return Err(TwirpError::bad_route(
            format!("no handler for path {}", go_quote(path)),
            method.as_str(),
            path,
        ));
    }
    if prefix != PATH_PREFIX {
        return Err(TwirpError::bad_route(
            format!(
                "invalid path prefix {}, expected {}, on path {}",
                go_quote(&prefix),
                go_quote(PATH_PREFIX),
                go_quote(path)
            ),
            method.as_str(),
            path,
        ));
    }
    if !service.methods().contains(&rpc.as_str()) {
        return Err(TwirpError::bad_route(
            format!("no handler for path {}", go_quote(path)),
            method.as_str(),
            path,
        ));
    }

    let content_type = req.headers().get(header::CONTENT_TYPE)
        .map_or(&[][..], |value| value.as_bytes());
    let Some(codec) = Codec::from_content_type(&String::from_utf8_lossy(content_type)) else {
        return Err(TwirpError::bad_route(
            format!("unexpected Content-Type: {}", error::go_quote_bytes(content_type)),
            method.as_str(),
            path,
        ));
    };
    // `WithMethodName` + `callRequestRouted` run at the head of the chosen sub-handler
    // (`livekit_room.twirp.go:1653-1656`), so this — not the method name alone — is what makes
    // the `method` label non-empty. It is set below rather than here because the decode-budget
    // preflight runs ahead of the Twirp handler chain.
    let timeout = req
        .headers()
        .get(TIMEOUT_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<i64>().ok())
        .map(|ms| Duration::from_millis(ms.max(0) as u64));
    let auth = req
        .extensions()
        .get::<RequestAuth>()
        .and_then(|a| a.0.clone());

    let limit = body_limit(state.config.http.max_request_body);
    let body = match read_body(codec, req.into_body(), limit).await {
        Ok(body) => body,
        Err(err) => {
            // Go hands a read failure back to Twirp through an error reader, so the handler and its
            // hooks still run for it; only a budget rejection bypasses them.
            trace.routed(&rpc);
            return Err(err);
        }
    };
    trace.routed(&rpc);

    let call = async {
        match service {
            Service::Room => {
                Box::pin(room_service::call(
                    state,
                    auth.as_deref(),
                    &rpc,
                    codec,
                    &body,
                ))
                .await
            }
            Service::AgentDispatch => {
                Box::pin(other_services::agent_dispatch(
                    state,
                    auth.as_deref(),
                    &rpc,
                    codec,
                    &body,
                ))
                .await
            }
            Service::Egress => {
                Box::pin(other_services::routed_egress(
                    state,
                    trace,
                    auth.as_deref(),
                    &rpc,
                    codec,
                    &body,
                    timeout.and_then(|duration| std::time::Instant::now().checked_add(duration)),
                ))
                .await
            }
            Service::Ingress => {
                Box::pin(other_services::ingress_with_deadline(
                    state,
                    auth.as_deref(),
                    &rpc,
                    codec,
                    &body,
                    timeout.and_then(|duration| std::time::Instant::now().checked_add(duration)),
                ))
                .await
            }
            Service::Sip => {
                Box::pin(other_services::sip_with_deadline(
                    state,
                    auth.as_deref(),
                    &rpc,
                    codec,
                    &body,
                    timeout.and_then(|duration| std::time::Instant::now().checked_add(duration)),
                ))
                .await
            }
        }
    };
    // `ensurePanicResponses`: a handler panic becomes `internal`.
    let guarded = AssertUnwindSafe(call).catch_unwind();
    // The Go Egress start middleware can report its own cancellation when
    // the caller's deadline ends a retry. Give that consumer the deadline
    // instead of replacing its result with the generic HTTP timeout.
    // Ingress Update/Delete likewise handle their own worker deadline. The
    // fixed service still commits catalog changes after a failed worker RPC.
    let timeout = if (service == Service::Egress && rpc.starts_with("Start"))
        || (service == Service::Ingress
            && matches!(rpc.as_str(), "UpdateIngress" | "DeleteIngress"))
    {
        None
    } else {
        timeout
    };
    let result = match timeout {
        Some(t) => match tokio::time::timeout(t, guarded).await {
            Ok(r) => r,
            Err(_) => {
                return Err(TwirpError::new(
                    Code::DeadlineExceeded,
                    "context deadline exceeded",
                ));
            }
        },
        None => guarded.await,
    };
    match result {
        Ok(r) => r,
        Err(_) => Err(TwirpError::internal("Internal service panic")),
    }
}

#[cfg(test)]
mod request_metrics {
    use super::*;
    use axum::body::Body;
    use axum::extract::Request;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    fn jwt(key: &(String, String), grants: serde_json::Value) -> String {
        crate::auth::jwt::tests::make_token(
            r#"{"alg":"HS256"}"#,
            &serde_json::json!({"iss": key.0, "sub": "caller", "exp": 99999999999_u64, "video": grants})
                .to_string(),
            &key.1,
        )
    }

    #[tokio::test]
    async fn route_error_quotes_original_content_type_bytes() {
        let (state, net) = crate::test_support::state().await;
        let request = Request::post("/twirp/livekit.RoomService/ListRooms")
            .header("content-type", &b"text/\xff\xe2\x82\xe2\x80\xa8"[..])
            .body(Body::empty())
            .unwrap();
        let (status, body) = ask(&state, request, None).await;
        assert_eq!(status, 404);
        let error: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(error["msg"], r#"unexpected Content-Type: "text/\xff\xe2\x82\u2028""#);
        state.manager().close_all().await;
        net.shutdown();
    }

    async fn ask(state: &AppState, builder: Request<Body>, token: Option<&str>) -> (u16, String) {
        let mut builder = builder;
        if let Some(jwt) = token {
            builder.headers_mut().insert(
                header::AUTHORIZATION,
                axum::http::HeaderValue::from_str(&format!("Bearer {jwt}")).unwrap(),
            );
        }
        let resp = crate::http::router(state.clone())
            .oneshot(builder)
            .await
            .unwrap();
        let status = resp.status().as_u16();
        let bytes = BodyExt::collect(resp.into_body()).await.unwrap().to_bytes();
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    fn json_post(path: &str, body: &str) -> Request<Body> {
        Request::post(path)
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    }

    /// `pkg/service/twirp.go:174-237` counts one request per response that reached a registered
    /// service, and the `method` label only exists once the generated sub-handler set it.
    #[tokio::test]
    async fn routed_and_unrouted_api_calls_split_into_gos_label_sets() {
        let (state, net) = crate::test_support::state().await;
        let key = state.config.keys[0].clone();
        let admin = jwt(
            &key,
            serde_json::json!({"roomAdmin": true, "roomList": true, "room": "r"}),
        );
        let member = jwt(&key, serde_json::json!({"room": "r"}));

        // Unrouted: the POST check, the Content-Type switch and the method switch all fail
        // before `WithMethodName`, so they share one empty-method child.
        let (status, _) = ask(
            &state,
            Request::get("/twirp/livekit.RoomService/ListRooms")
                .header("content-type", "application/json")
                .body(Body::empty())
                .unwrap(),
            Some(&admin),
        )
        .await;
        assert_eq!(status, 404);
        let (status, _) = ask(
            &state,
            Request::post("/twirp/livekit.RoomService/ListRooms")
                .header("content-type", "text/plain")
                .body(Body::from("{}"))
                .unwrap(),
            Some(&admin),
        )
        .await;
        assert_eq!(status, 404);
        let (status, _) = ask(
            &state,
            json_post("/twirp/livekit.RoomService/NoSuchMethod", "{}"),
            Some(&admin),
        )
        .await;
        assert_eq!(status, 404);

        // Routed: a success and a handler-level permission failure.
        let (status, _) = ask(
            &state,
            json_post("/twirp/livekit.RoomService/ListRooms", "{}"),
            Some(&member),
        )
        .await;
        assert_eq!(status, 401);
        let (status, _) = ask(
            &state,
            json_post("/twirp/livekit.RoomService/ListRooms", "{}"),
            Some(&admin),
        )
        .await;
        assert_eq!(status, 200);

        let snapshot = state.twirp_stats.snapshot();
        assert_eq!(
            snapshot.status,
            vec![
                stats::StatusChild {
                    code: String::new(),
                    method: "ListRooms".into(),
                    service: "RoomService".into(),
                    status: "200".into(),
                    count: 1,
                },
                stats::StatusChild {
                    code: "bad_route".into(),
                    method: String::new(),
                    service: "RoomService".into(),
                    status: "4xx".into(),
                    count: 3,
                },
                stats::StatusChild {
                    code: "unauthenticated".into(),
                    method: "ListRooms".into(),
                    service: "RoomService".into(),
                    status: "4xx".into(),
                    count: 1,
                },
            ],
            "sorted by (code, method, service, status) like the exposition's label sort"
        );
        assert_eq!(
            snapshot
                .latency
                .iter()
                .map(|child| (
                    child.method.clone(),
                    child.service.clone(),
                    child.status.clone(),
                    child.count
                ))
                .collect::<Vec<_>>(),
            vec![
                (String::new(), "RoomService".into(), "4xx".into(), 3),
                ("ListRooms".into(), "RoomService".into(), "200".into(), 1),
                ("ListRooms".into(), "RoomService".into(), "4xx".into(), 1),
            ]
        );
        // Exactly one sample per counted request, and every bucket is cumulative.
        assert_eq!(
            snapshot.latency.iter().map(|c| c.count).sum::<u64>(),
            snapshot.status.iter().map(|c| c.count).sum::<u64>()
        );
        assert!(
            snapshot
                .latency
                .iter()
                .all(|c| c.buckets.len() == stats::LATENCY_BUCKETS_MS.len() + 1
                    && c.buckets.last() == Some(&c.count)
                    && c.buckets.windows(2).all(|pair| pair[0] <= pair[1])),
            "buckets are cumulative and the +Inf slot is the count"
        );
        state.manager().close_all().await;
        net.shutdown();
    }

    /// A request with neither an Authorization header nor `access_token` reaches the handler
    /// unauthenticated (`auth.go:71-85` leaves `authToken` empty and calls next), so the twirp
    /// metric is the service's, not the middleware's. A prefix the mux never mounted records
    /// nothing because no hook ran.
    #[tokio::test]
    async fn refusals_outside_the_service_record_nothing() {
        let (state, net) = crate::test_support::state().await;
        let key = state.config.keys[0].clone();
        let admin = jwt(&key, serde_json::json!({"roomList": true}));
        let (status, body) = ask(
            &state,
            json_post("/twirp/livekit.RoomService/ListRooms", "{}"),
            None,
        )
        .await;
        assert_eq!(status, 401);
        assert_eq!(
            body,
            "{\"code\":\"unauthenticated\",\"msg\":\"permissions denied\"}"
        );
        let snapshot = state.twirp_stats.snapshot();
        assert_eq!(
            snapshot.status,
            vec![stats::StatusChild {
                code: "unauthenticated".into(),
                method: "ListRooms".into(),
                service: "RoomService".into(),
                status: "4xx".into(),
                count: 1,
            }]
        );
        let (status, body) = ask(
            &state,
            json_post("/twirp/livekit.UnknownService/ListRooms", "{}"),
            Some(&admin),
        )
        .await;
        assert_eq!(status, 404);
        assert_eq!(body, "404 page not found\n");
        assert_eq!(state.twirp_stats.snapshot().status, snapshot.status);
        state.manager().close_all().await;
        net.shutdown();
    }

    /// `apibudget.go:34-75` sizes the preflight from `limit.max_api_request_body_size`, the same knob as
    /// the body limiter, and refuses with `twirp.Malformed` before any Twirp hook runs. It sits behind
    /// `NewAPIKeyAuthMiddleware` (`server.go:493-512`), which only aborts on a token that is present and
    /// unreadable — a credential-free request reaches the guard.
    #[tokio::test]
    async fn decode_budget_preflight_refuses_before_twirp_metrics() {
        let mut config = crate::test_support::config();
        // MaxFields = sizeLimit / DecodeBytesPerField = 800 / 8 = 100 field occurrences.
        config.http.max_request_body = 800;
        let (state, net) = crate::test_support::state_with_config(config).await;
        let key = state.config.keys[0].clone();
        let admin = jwt(&key, serde_json::json!({"roomList": true}));
        let post = |body: Body, ctype: &'static str| {
            Request::post("/twirp/livekit.RoomService/ListRooms")
                .header("content-type", ctype)
                .body(body)
                .unwrap()
        };
        let complexity = "{\"code\":\"malformed\",\"msg\":\"message exceeds structural complexity limit\"}";

        // 101 wire tags for `names` (field 1) is one over; 100 is the accepted boundary.
        let over = Body::from(b"\x0a\x00".repeat(101));
        let (status, body) = ask(&state, post(over, "application/protobuf"), Some(&admin)).await;
        assert_eq!(status, 400);
        assert_eq!(body, complexity);
        let over_json = Body::from(format!(
            "{{\"names\":[{}]}}",
            vec!["\"\""; 101].join(",").as_str()
        ));
        let (status, body) = ask(&state, post(over_json, "application/json"), Some(&admin)).await;
        assert_eq!(status, 400);
        assert_eq!(body, complexity);

        // The guard resolves the descriptor even before the mux or
        // generated server rejects extra path segments.
        for path in [
            "/twirp/extra/livekit.RoomService/ListRooms",
            "/twirp/livekit.RoomService/extra/livekit.RoomService/ListRooms",
        ] {
            let request = Request::post(path)
                .header("content-type", "application/protobuf")
                .body(Body::from(b"\x0a\x00".repeat(101)))
                .unwrap();
            let (status, body) = ask(&state, request, Some(&admin)).await;
            assert_eq!(status, 400);
            assert_eq!(body, complexity);
        }

        // The rejection bypasses `WithMetrics`, so neither the status nor the latency child exists.
        assert!(
            state.twirp_stats.snapshot().status.is_empty(),
            "a preflight refusal is not a Twirp request"
        );

        // Inside the budget the same request is served normally and does record.
        let (status, _) = ask(
            &state,
            post(Body::from(b"\x0a\x00".repeat(100)), "application/protobuf"),
            Some(&admin),
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(state.twirp_stats.snapshot().status.len(), 1);

        // A request with no credentials at all still reaches the guard: `auth.go:81-87` leaves the
        // token empty and calls next, so the 401 comes from inside Twirp — which never ran here.
        let (status, body) = ask(
            &state,
            post(Body::from(b"\x0a\x00".repeat(400)), "application/protobuf"),
            None,
        )
        .await;
        assert_eq!(status, 400);
        assert_eq!(body, complexity);
        assert_eq!(
            state.twirp_stats.snapshot().status.len(),
            1,
            "only the served request above is counted"
        );

        // A malformed token aborts in the auth middleware, ahead of the guard, so the budget never
        // speaks for this body.
        let (status, body) = ask(
            &state,
            post(Body::from(b"\x0a\x00".repeat(400)), "application/protobuf"),
            Some("not-a-jwt"),
        )
        .await;
        assert_eq!(status, 401, "{body}");
        assert_eq!(state.twirp_stats.snapshot().status.len(), 1);
        // A body read failure bypasses preflight. JSON may still decode its
        // first value, while protobuf requires a clean EOF.
        let (status, body) = ask(
            &state,
            post(Body::from(format!("{{}}{}", " ".repeat(800))), "application/json"),
            Some(&admin),
        ).await;
        assert_eq!(status, 200, "{body}");
        let (status, body) = ask(
            &state,
            post(Body::from(b"\x0a\x00".repeat(401)), "application/protobuf"),
            Some(&admin),
        ).await;
        assert_eq!(status, 400);
        assert_ne!(body, complexity);
        let (status, _) = ask(
            &state,
            json_post("/twirp/extra/livekit.RoomService/ListRooms", "{}"),
            Some(&admin),
        ).await;
        assert_eq!(status, 404);
        state.manager().close_all().await;
        net.shutdown();
    }

    /// Control for the test above: the identical 101-tag body is served at the default 10 MiB limit,
    /// so the refusal above is the budget and not the shape of the request.
    #[tokio::test]
    async fn same_body_is_served_at_the_default_body_limit() {
        let (state, net) = crate::test_support::state().await;
        let key = state.config.keys[0].clone();
        let admin = jwt(&key, serde_json::json!({"roomList": true}));
        let (status, body) = ask(
            &state,
            Request::post("/twirp/livekit.RoomService/ListRooms")
                .header("content-type", "application/protobuf")
                .body(Body::from(b"\x0a\x00".repeat(101)))
                .unwrap(),
            Some(&admin),
        )
        .await;
        assert_eq!(status, 200, "{body}");
        state.manager().close_all().await;
        net.shutdown();
    }

    #[test]
    fn metric_service_labels_drop_the_package() {
        assert_eq!(Service::Room.metric_name(), "RoomService");
        assert_eq!(Service::AgentDispatch.metric_name(), "AgentDispatchService");
        assert_eq!(Service::Egress.metric_name(), "Egress");
        assert_eq!(Service::Ingress.metric_name(), "Ingress");
        assert_eq!(Service::Sip.metric_name(), "SIP");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_parsing() {
        assert_eq!(
            parse_twirp_path("/twirp/livekit.RoomService/CreateRoom"),
            (
                "/twirp".into(),
                "livekit.RoomService".into(),
                "CreateRoom".into()
            )
        );
        assert_eq!(
            parse_twirp_path("/twirp/livekit.RoomService/a/b"),
            ("/twirp/livekit.RoomService".into(), "a".into(), "b".into())
        );
    }

    #[test]
    fn service_prefixes() {
        assert_eq!(
            Service::for_path("/twirp/livekit.RoomService/X"),
            Some(Service::Room)
        );
        assert_eq!(
            Service::for_path("/twirp/livekit.RoomService/"),
            Some(Service::Room)
        );
        assert_eq!(
            Service::for_path("/twirp/livekit.SIP/ListSIPTrunk"),
            Some(Service::Sip)
        );
        assert_eq!(Service::for_path("/twirp/livekit.RoomService"), None);
        assert_eq!(Service::for_path("/twirp/livekit.RoomServiceX/A"), None);
        assert_eq!(Service::for_path("/twirp/livekit.Unknown/A"), None);
    }
}

pub(crate) mod worker_error;

pub(crate) mod worker_codec;

#[cfg(test)]
#[path = "dispatch_future_size_tests.rs"]
mod dispatch_future_size_tests;
