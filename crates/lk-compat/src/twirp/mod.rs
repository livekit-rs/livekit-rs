//! Twirp v8 server for `/twirp/livekit.<Service>/<Method>` (impl-notes §2).
//!
//! Order of checks follows the generated handlers (`livekit_room.twirp.go`):
//! method must be POST → path `[/twirp]/<pkg.Service>/<Method>` → known method →
//! Content-Type → body read/decode → handler (with optional
//! `X-Twirp-Timeout-Ms` deadline). Every failure uses the Twirp JSON envelope.

mod body_reader;
pub mod codec;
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

/// Axum handler for `/twirp/{*rest}` (any method).
pub async fn handle(State(state): State<AppState>, req: Request) -> Response {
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
    state.twirp_stats.record(
        service.metric_name(),
        trace.method(),
        status,
        &code,
        started.elapsed(),
    );
    resp
}

/// What the hooks knew about a request when `ResponseSent` fired.
#[derive(Default)]
struct Trace {
    /// Set once routing reached the per-method Content-Type switch.
    routed_method: Option<String>,
}

impl Trace {
    fn method(&self) -> Option<&str> {
        self.routed_method.as_deref()
    }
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

    // `Header.Get("Content-Type")`; non-UTF-8 values cannot match either type.
    let content_type = req
        .headers()
        .get(header::CONTENT_TYPE)
        .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned())
        .unwrap_or_default();
    let Some(codec) = Codec::from_content_type(&content_type) else {
        return Err(TwirpError::bad_route(
            format!("unexpected Content-Type: {}", go_quote(&content_type)),
            method.as_str(),
            path,
        ));
    };
    // `WithMethodName` + `callRequestRouted` run at the head of the chosen sub-handler
    // (`livekit_room.twirp.go:1653-1656`), so this — not the method name alone — is what makes
    // the `method` label non-empty.
    trace.routed_method = Some(rpc.clone());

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

    let limit = match state.config.http.max_request_body {
        0 => usize::MAX,
        n => usize::try_from(n).unwrap_or(usize::MAX),
    };
    let body = match codec {
        Codec::Json => body_reader::json(req.into_body(), limit)
            .await
            .map_err(|_| codec.body_read_error())?,
        Codec::Protobuf => to_bytes(req.into_body(), limit)
            .await
            .map_err(|_| codec.body_read_error())?
            .to_vec(),
    };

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
                Box::pin(other_services::egress_with_deadline(
                    state,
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
