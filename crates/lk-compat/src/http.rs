//! Main-port HTTP router (impl-notes §2.1 and §5).
//!
//! Middleware order (outermost first), as in `server.go:483-516`:
//! path normalization → panic recovery → CORS → request body limit → API key
//! auth → routes. Routes: `/` health, `/twirp/...`, the signaling routes from
//! [`crate::signal::routes`], anything else `404 page not found`.
//!
//! The auth middleware stores [`RequestAuth`] in the request extensions for every
//! route (including the signaling routes); handlers decide what an
//! unauthenticated request means.

mod body_limit;
pub(crate) use body_limit::exceeded_limit as api_body_limit;

use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::header::{self, HeaderValue};
use axum::http::uri::{PathAndQuery, Uri};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use futures_util::FutureExt;

use crate::auth::{AuthHttpError, KeyStore, RequestAuth, authenticate_token, extract_token};
use crate::{routing, state::AppState};

pub const CORS_MAX_AGE: &str = "86400";
pub const CORS_ALLOWED_METHODS: &[&str] = &["OPTIONS", "HEAD", "GET", "POST", "PATCH", "DELETE"];
const PREFLIGHT_VARY: &str =
    "Origin, Access-Control-Request-Method, Access-Control-Request-Headers";
const TEXT_PLAIN: &str = "text/plain; charset=utf-8";

/// The API mux's route table without the not-found fallback, so a product
/// assembly can merge its own ServeMux routes into it and hand it back to
/// [`api_router`]: development mode adds the debug handlers
/// (`pkg/service/server.go:120-125`).
pub fn api_routes(state: AppState) -> Router {
    let routes: Router = Router::new()
        .route("/", any(health))
        .route("/twirp/{*rest}", any(crate::twirp::handle))
        .with_state(state.clone());
    routes
        .merge(crate::signal::routes(state.clone()))
        .merge(crate::whip::routes(state.clone()))
        .merge(state.agents.routes())
}

/// Build the node's public HTTP handler around `mux`, exactly as `NewHTTPHandler`
/// wraps the mux it was handed: the `defaultHandler` fallback, then the middleware
/// chain and the agent-front dispatch (`pkg/service/server.go:135-145`).
pub fn api_router(state: AppState, mux: Router) -> Router {
    let api = middleware_chain(
        mux.fallback(not_found),
        state.keys.clone(),
        state.revocations.clone(),
        state.config.http.max_request_body,
    );
    if state.agents.registry.endpoints.disabled() {
        return api.layer(middleware::from_fn(normalize_path_layer));
    }
    dispatch_agent_chain(
        api,
        agent_endpoint_router(state.agents.worker_state(), state.revocations.clone()),
    )
}

pub fn router(state: AppState) -> Router {
    let mux = api_routes(state.clone());
    api_router(state, mux)
}

/// The agent endpoint router with its production CORS, auth and recovery layers. Upstream runs
/// the *same* auth middleware instance on this chain as on the API chain, revocation store
/// included (`server.go:505-510`).
pub fn agent_endpoint_router(
    state: crate::agent::websocket::WorkerHttpState,
    revocations: Arc<crate::token_revocation::TokenRevocation>,
) -> Router {
    let keys = state.keys.clone();
    crate::agent::endpoint::routes(state)
        .fallback(not_found)
        .layer(middleware::from_fn_with_state(
            AuthLayerState {
                keys,
                revocations,
            },
            auth_layer,
        ))
        .layer(middleware::from_fn(agent_cors_layer))
        .layer(middleware::from_fn(recover_layer))
}

/// Fixed NewHTTPHandler: only an enabled agent front owns this exact escaped
/// prefix; every other request keeps the original bounded API middleware.
fn dispatch_agent_chain(api: Router, agents: Router) -> Router {
    use tower::ServiceExt;
    Router::new()
        .fallback(any(move |req: Request| {
            let router = if req.uri().path().starts_with("/agents/") {
                agents.clone()
            } else {
                api.clone()
            };
            async move {
                router
                    .oneshot(req)
                    .await
                    .unwrap_or_else(|never| match never {})
            }
        }))
        .layer(middleware::from_fn(normalize_path_layer))
}

/// Wrap `routes` so that path normalization runs before route matching.
pub fn with_middleware(
    routes: Router,
    keys: Arc<KeyStore>,
    revocations: Arc<crate::token_revocation::TokenRevocation>,
    max_request_body: u64,
) -> Router {
    middleware_chain(routes, keys, revocations, max_request_body)
        .layer(middleware::from_fn(normalize_path_layer))
}
fn middleware_chain(
    routes: Router,
    keys: Arc<KeyStore>,
    revocations: Arc<crate::token_revocation::TokenRevocation>,
    max_request_body: u64,
) -> Router {
    Router::new()
        .fallback_service(routes)
        // Innermost layer: the ServeMux cleanPath redirect sits at the mux boundary,
        // after recovery/CORS/body-limit/auth and before route dispatch, exactly where
        // Go's mux sits inside NewHTTPHandler (server.go:503 api = middlewares(mux)).
        .layer(middleware::from_fn(serve_mux_redirect_layer))
        .layer(middleware::from_fn_with_state(
            AuthLayerState {
                keys,
                revocations,
            },
            auth_layer,
        ))
        .layer(middleware::from_fn_with_state(
            max_request_body,
            body_limit_layer,
        ))
        .layer(middleware::from_fn(cors_layer))
        .layer(middleware::from_fn(recover_layer))
}

/// `LivekitServer.healthCheck` (`server.go:450-464`): 200 "OK" while this node's
/// `stats.updated_at` is within the literal 4 s, otherwise 406 with Go's
/// `time.Time.String()` of that stamp. The stamp advances in `keepaliveWorker`
/// (Redis routing: a psrpc ping that made the round trip; single-node: the local
/// stats tick), so a wedged refresh makes the node report not-ready exactly like
/// upstream. With no node record installed the stamp is Go's zero time, which is
/// 406 rather than a silent 200.
async fn health(State(state): State<AppState>) -> Response {
    let snapshot = state.node().map(|node| node.snapshot());
    let updated_at = snapshot
        .as_ref()
        .and_then(|node| node.stats.as_ref())
        .map(|stats| stats.updated_at);
    let zone = routing::local_zone_at(updated_at.unwrap_or(0));
    match routing::health_body(snapshot.as_ref(), std::time::SystemTime::now(), &zone) {
        Some(body) => (
            StatusCode::NOT_ACCEPTABLE,
            [(header::CONTENT_TYPE, TEXT_PLAIN)],
            body,
        )
            .into_response(),
        None => (StatusCode::OK, [(header::CONTENT_TYPE, TEXT_PLAIN)], "OK").into_response(),
    }
}

/// Go `http.NotFound`.
pub async fn not_found() -> Response {
    (
        StatusCode::NOT_FOUND,
        [
            (header::CONTENT_TYPE, TEXT_PLAIN),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        "404 page not found\n",
    )
        .into_response()
}

fn plain(status: StatusCode, body: &'static str) -> Response {
    (status, [(header::CONTENT_TYPE, TEXT_PLAIN)], body).into_response()
}

/// `RemoveDoubleSlashes`: strip one leading `/` when the raw path starts with `//`.
async fn normalize_path_layer(mut req: Request, next: Next) -> Response {
    if let Some(stripped) = strip_double_slash(req.uri()) {
        *req.uri_mut() = stripped;
    }
    next.run(req).await
}

pub fn strip_double_slash(uri: &Uri) -> Option<Uri> {
    let pq = uri.path_and_query()?;
    if !pq.as_str().starts_with("//") {
        return None;
    }
    let mut parts = uri.clone().into_parts();
    parts.path_and_query = Some(PathAndQuery::try_from(&pq.as_str()[1..]).ok()?);
    Uri::from_parts(parts).ok()
}

/// Go `http.ServeMux.findHandler` (server.go:2676-2697): for every non-CONNECT
/// request the escaped path is cleaned, and when the cleaned path differs from the
/// request's escaped path ServeMux answers a 307 redirect to the cleaned path BEFORE
/// dispatching to any route. This is the downstream router cleaner that the
/// strip-one-leading-slash middleware (`normalize_path_layer`) deliberately leaves in
/// place: `///twirp` -> middleware strips one -> `//twirp` -> cleanPath -> `/twirp` ->
/// 307. Wired as the innermost API layer so auth/CORS/body-limit run first, matching
/// Go's `api = configureMiddlewares(mux, recovery, cors, bodyLimiter, auth)`.
async fn serve_mux_redirect_layer(req: Request, next: Next) -> Response {
    // CONNECT paths are authority-form and are not canonicalized (server.go:2665).
    if req.method() == Method::CONNECT {
        return next.run(req).await;
    }
    let escaped = req.uri().path();
    let cleaned = clean_path(escaped);
    if cleaned == escaped {
        return next.run(req).await;
    }
    let url = redirect_url(&cleaned, req.uri().query());
    let method = req.method().clone();
    serve_mux_redirect(&method, &url)
}

/// Go `http.ServeMux.cleanPath` (server.go:2593-2612) over the ESCAPED path: prepend a
/// root if missing, `path.Clean`, then restore a trailing slash that `path.Clean`
/// removed (except for root). Percent-encoded bytes stay literal — `%2F` is not a
/// separator — because Go cleans `r.URL.EscapedPath()`, not the decoded path.
fn clean_path(p: &str) -> String {
    if p.is_empty() {
        return "/".to_string();
    }
    let rooted;
    let p = if p.as_bytes()[0] != b'/' {
        rooted = format!("/{p}");
        rooted.as_str()
    } else {
        p
    };
    let np = path_clean_rooted(p);
    if p.as_bytes()[p.len() - 1] == b'/' && np != "/" {
        // Fast path: p is already exactly np with one trailing slash.
        if p.len() == np.len() + 1 && p.starts_with(&np) {
            return p.to_string();
        }
        return format!("{np}/");
    }
    np
}

/// Go `path.Clean` for a rooted path (the only input `clean_path` produces): collapse
/// repeated separators, drop `.` elements, resolve `..` against the preceding element
/// without escaping the root. A segment stack reproduces the stdlib lazybuf backtracking
/// exactly for rooted input; `pop` on an empty stack keeps the path at `/`.
fn path_clean_rooted(path: &str) -> String {
    let mut segments: Vec<&str> = Vec::new();
    for seg in path.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                segments.pop();
            }
            s => segments.push(s),
        }
    }
    let mut out = String::with_capacity(path.len());
    out.push('/');
    out.push_str(&segments.join("/"));
    out
}

/// The redirect target: cleaned path plus the raw query verbatim (Go builds
/// `url.URL{Path: cleaned, RawQuery: r.URL.RawQuery}`; an empty-but-present query keeps
/// its `?`). The `url.URL.String()` encodePath re-escape of `%`/space/non-ASCII is the
/// RawPath edge left residual; for the cleaned ASCII path it is identity.
fn redirect_url(cleaned: &str, query: Option<&str>) -> String {
    let mut url = cleaned.to_string();
    if let Some(q) = query {
        url.push('?');
        url.push_str(q);
    }
    url
}

/// Go `http.Redirect` (server.go:2367-2419) at 307: Location is `hexEscapeNonASCII(url)`;
/// GET/HEAD with no prior Content-Type get `text/html; charset=utf-8`; only GET writes the
/// short HTML body `<a href="htmlEscape(url)">Temporary Redirect</a>.\n` plus Fprintln's
/// trailing newline. POST/other methods get Location alone (no Content-Type, no body).
fn serve_mux_redirect(method: &Method, url: &str) -> Response {
    let location = HeaderValue::from_str(&hex_escape_non_ascii(url))
        .expect("cleaned redirect URL is visible ASCII");
    let mut headers = HeaderMap::new();
    headers.insert(header::LOCATION, location);
    // Build the body as `Body`, not `String`: axum's `String: IntoResponse` would
    // inject `text/plain; charset=utf-8`, but Go's Redirect leaves POST/other with no
    // Content-Type at all. Assigning the header map directly keeps exact control.
    let body = if method == Method::GET {
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/html; charset=utf-8"),
        );
        axum::body::Body::from(format!(
            "<a href=\"{}\">Temporary Redirect</a>.\n\n",
            html_escape(url)
        ))
    } else if method == Method::HEAD {
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/html; charset=utf-8"),
        );
        axum::body::Body::empty()
    } else {
        axum::body::Body::empty()
    };
    let mut resp = Response::new(body);
    *resp.status_mut() = StatusCode::TEMPORARY_REDIRECT;
    *resp.headers_mut() = headers;
    resp
}

/// Go `hexEscapeNonASCII`: percent-encode every byte >= 0x80 as uppercase %XX, leaving
/// ASCII untouched.
fn hex_escape_non_ascii(s: &str) -> String {
    if s.is_ascii() {
        return s.to_string();
    }
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        if b >= 0x80 {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0xF) as usize] as char);
        } else {
            out.push(b as char);
        }
    }
    out
}

/// Go `htmlEscape` (server.go:2422-2434): a single simultaneous pass, so the `&` of an
/// emitted entity is not re-escaped.
fn html_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&#34;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(c),
        }
    }
    out
}

/// The API chain's recovery is `negroni.NewRecovery()` with default options
/// (`references/go-modules/negroni-v3.1.1/recovery.go:152-161,164-189`): after
/// `rw.WriteHeader(500)` it writes the `TextPanicFormatter` body — with
/// `PrintStack` true that is `"PANIC: <value>\n<stack>"`, whose first 25 bytes are
/// exactly `"500 Internal Server Error"` (= `NoPrintStackBodyString`, recovery.go:13),
/// and which never sets a Content-Type header itself. Go then sniffs the written
/// bytes (`net/http sniffHandlerContentType`) to `text/plain; charset=utf-8` plus
/// `X-Content-Type-Options: nosniff`. It is NOT `http.Error`: that call only appears
/// in livekit's own `AgentRecovery` (`pkg/service/agentendpointmiddleware.go:37-57`),
/// on the agent chain, where the body is lowercase `"internal server error\n"`.
/// The stack tail beyond the stable prefix is Rust-specific and left unrendered.
fn recovered_panic_response() -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        [
            (header::CONTENT_TYPE, HeaderValue::from_static(TEXT_PLAIN)),
            (
                header::X_CONTENT_TYPE_OPTIONS,
                HeaderValue::from_static("nosniff"),
            ),
        ],
        "500 Internal Server Error",
    )
        .into_response()
}

async fn recover_layer(req: Request, next: Next) -> Response {
    match AssertUnwindSafe(next.run(req)).catch_unwind().await {
        Ok(resp) => resp,
        Err(_) => {
            tracing::error!("panic while serving HTTP request");
            recovered_panic_response()
        }
    }
}

fn cors_method_allowed(method: &str) -> bool {
    method == "OPTIONS" || CORS_ALLOWED_METHODS.contains(&method)
}

/// rs/cors v1.11.1 with any origin, the methods above, allowed/exposed headers
/// `*`, max-age 86400 and 204 preflights.
async fn cors_layer(req: Request, next: Next) -> Response {
    cors(req, next, false).await
}
async fn agent_cors_layer(req: Request, next: Next) -> Response {
    cors(req, next, true).await
}
#[derive(Clone)]
pub(crate) struct AgentResponseDefaults(pub(crate) HeaderMap);

async fn cors(mut req: Request, next: Next, agent: bool) -> Response {
    let origin = req
        .headers()
        .get(header::ORIGIN)
        .filter(|v| !v.as_bytes().is_empty())
        .cloned();
    let origin_present = origin.is_some();
    let request_method = req
        .headers()
        .get(header::ACCESS_CONTROL_REQUEST_METHOD)
        .filter(|v| !v.as_bytes().is_empty())
        .cloned();

    if *req.method() == Method::OPTIONS
        && let Some(acrm) = request_method
    {
        let mut resp = StatusCode::NO_CONTENT.into_response();
        let request_headers: Vec<HeaderValue> = req
            .headers()
            .get_all(header::ACCESS_CONTROL_REQUEST_HEADERS)
            .iter()
            .cloned()
            .collect();
        let h = resp.headers_mut();
        h.append(header::VARY, HeaderValue::from_static(PREFLIGHT_VARY));
        let method_ok = acrm
            .to_str()
            .is_ok_and(|method| cors_method_allowed(method) || (agent && method == "PUT"));
        if origin_present && method_ok {
            h.insert(
                header::ACCESS_CONTROL_ALLOW_ORIGIN,
                origin.clone().expect("nonempty origin checked"),
            );
            h.insert(header::ACCESS_CONTROL_ALLOW_METHODS, acrm);
            if request_headers
                .first()
                .is_some_and(|v| !v.as_bytes().is_empty())
            {
                for v in request_headers {
                    h.append(header::ACCESS_CONTROL_ALLOW_HEADERS, v);
                }
            }
            h.insert(
                header::ACCESS_CONTROL_MAX_AGE,
                HeaderValue::from_static(CORS_MAX_AGE),
            );
        }
        return resp;
    }

    let method_ok =
        cors_method_allowed(req.method().as_str()) || (agent && req.method() == Method::PUT);
    let mut defaults = HeaderMap::new();
    defaults.insert(header::VARY, HeaderValue::from_static("Origin"));
    if let Some(origin) = origin.filter(|_| method_ok) {
        defaults.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
        defaults.insert(
            header::ACCESS_CONTROL_EXPOSE_HEADERS,
            HeaderValue::from_static("*"),
        );
    }
    // rs/cors sets these before invoking the handler. The agent worker's
    // informational heads need that base even before the final response exists.
    if agent {
        req.extensions_mut()
            .insert(AgentResponseDefaults(defaults.clone()));
    }
    let mut resp = next.run(req).await;
    merge_response_defaults(resp.headers_mut(), &defaults);
    resp
}

pub(crate) fn merge_response_defaults(headers: &mut HeaderMap, defaults: &HeaderMap) {
    for (name, value) in defaults {
        headers.entry(name.clone()).or_insert_with(|| value.clone());
    }
}

/// Source RequestBodyLimiter: keep declared-size rejection before auth; install
/// a lazy real-reader bound for chunked/unknown-length bodies. Downstream route
/// validators still decide whether to read the body and how to map read errors.
async fn body_limit_layer(State(max): State<u64>, mut req: Request, next: Next) -> Response {
    if max > 0 {
        let declared = req
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.trim().parse::<u64>().ok());
        if declared.is_some_and(|len| len > max) {
            return plain(StatusCode::PAYLOAD_TOO_LARGE, "request body too large");
        }
        let body = std::mem::replace(req.body_mut(), axum::body::Body::empty());
        *req.body_mut() = body_limit::wrap(body, max);
    }
    next.run(req).await
}

/// `auth.go:113-125`: only a token with an identity, a video grant and a room is looked up. A
/// store failure is 503 with a fixed body — the Redis error text stays in the log — and a revoked
/// token is 401. `Some` means the request is refused with that response.
async fn revocation_refusal(
    revocations: &crate::token_revocation::TokenRevocation,
    token: &crate::auth::VerifiedToken,
) -> Option<Response> {
    match crate::token_revocation::check(revocations, token).await {
        crate::token_revocation::RevocationOutcome::Skipped
        | crate::token_revocation::RevocationOutcome::Allowed => None,
        crate::token_revocation::RevocationOutcome::Revoked => {
            Some(AuthHttpError::Revoked.into_response())
        }
        crate::token_revocation::RevocationOutcome::StoreError(error) => {
            tracing::warn!(%error, "could not check token revocation");
            Some(plain(
                StatusCode::SERVICE_UNAVAILABLE,
                crate::token_revocation::STORE_ERROR_BODY,
            ))
        }
    }
}

/// The disabled client, which is what every harness that does not exercise revocation wants:
/// the middleware then behaves exactly as upstream with a nil store.
#[cfg(test)]
pub(crate) fn disabled_revocations() -> Arc<crate::token_revocation::TokenRevocation> {
    Arc::new(crate::token_revocation::TokenRevocation::disabled())
}

fn is_validate_path(path: &str) -> bool {
    path == "/rtc/validate" || path == "/rtc/v1/validate"
}

/// Everything `APIKeyAuthMiddleware` holds: the key provider and the revocation store are handed
/// to one middleware instance (`auth.go:56-63`).
#[derive(Clone)]
pub struct AuthLayerState {
    pub keys: Arc<KeyStore>,
    pub revocations: Arc<crate::token_revocation::TokenRevocation>,
}

/// `APIKeyAuthMiddleware` (auth.go:63-125).
async fn auth_layer(State(state): State<AuthLayerState>, mut req: Request, next: Next) -> Response {
    let validate = is_validate_path(req.uri().path());
    let result = extract_token(req.headers(), &req.uri().query())
        .and_then(|token| authenticate_token(&state.keys, token.as_deref()));
    let mut resp = match result {
        Err(e) => e.into_response(),
        Ok(Some(token)) => match revocation_refusal(&state.revocations, &token).await {
            Some(refusal) => refusal,
            None => {
                req.extensions_mut().insert(RequestAuth(Some(Arc::new(token))));
                next.run(req).await
            }
        },
        Ok(None) => {
            req.extensions_mut().insert(RequestAuth(None));
            next.run(req).await
        }
    };
    if validate {
        resp.headers_mut().insert(
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            HeaderValue::from_static("*"),
        );
    }
    resp
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::{Body, to_bytes};
    use tower::Service;

    #[tokio::test]
    async fn enabled_agent_chain_streams_above_api_limit_and_put_cors_is_isolated() {
        use tower::ServiceExt;
        async fn consume(req: Request) -> Response {
            match to_bytes(req.into_body(), 1 << 20).await {
                Ok(bytes) => (StatusCode::OK, bytes.len().to_string()).into_response(),
                Err(_) => StatusCode::PAYLOAD_TOO_LARGE.into_response(),
            }
        }
        let keys = Arc::new(KeyStore::default());
        let api_routes = Router::new().fallback(any(consume));
        let agent_routes = Router::new()
            .fallback(any(consume))
            .layer(middleware::from_fn(agent_cors_layer));
        let enabled = dispatch_agent_chain(
            middleware_chain(api_routes.clone(), keys.clone(), disabled_revocations(), 16),
            agent_routes,
        );
        let large = || {
            Body::from_stream(futures_util::stream::iter([
                Ok::<_, std::io::Error>(bytes::Bytes::from(vec![b'a'; 32])),
                Ok(bytes::Bytes::from(vec![b'b'; 4096])),
            ]))
        };
        let response = enabled
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/agents/worker/_/upload")
                    .body(large())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(to_bytes(response.into_body(), 32).await.unwrap(), "4128");
        for uri in [
            "/agents",
            "/agentsish/upload",
            "/%61gents/worker/_/upload",
            "/Agents/worker/_/upload",
        ] {
            let response = enabled
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method("POST")
                        .uri(uri)
                        .body(large())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::PAYLOAD_TOO_LARGE,
                "{uri} bypassed API limit"
            );
        }
        // Disabled front is exactly the original API chain, even on /agents/.
        let disabled = with_middleware(api_routes, keys, disabled_revocations(), 16);
        let response = disabled
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/agents/worker/_/upload")
                    .body(large())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        for (app, path, allowed) in [
            (enabled.clone(), "/agents/worker/_/upload", true),
            (enabled, "/api", false),
            (disabled, "/agents/worker/_/upload", false),
        ] {
            let response = app
                .oneshot(
                    axum::http::Request::builder()
                        .method("OPTIONS")
                        .uri(path)
                        .header("origin", "https://caller.example")
                        .header("access-control-request-method", "PUT")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::NO_CONTENT);
            assert_eq!(
                response
                    .headers()
                    .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN),
                allowed
            );
        }
    }

    /// Middleware fixtures run over the real `/` handler, so the state must carry
    /// a node record: a server with no stamp answers 406, not 200. The state's own
    /// key store is the `devkey`/`secret` pair the config fixture installs, which
    /// the route-level auth tests (`/rtc/validate`) authenticate against; the
    /// `/whoami` assertions use the fixture store (`key`/`secret`) passed to
    /// [`with_middleware`].
    async fn app() -> Router {
        app_with_node(node_stamped_at(now_unix())).await
    }

    /// The same chain with `state.node == None`, i.e. the process before
    /// `NewLocalNode` succeeded (`server.go:453` leaves `s.Node().Stats` nil).
    async fn app_without_node() -> Router {
        let (state, net) = crate::test_support::state().await;
        net.shutdown();
        let routes = Router::new().route("/", any(health)).with_state(state);
        with_middleware(routes, Arc::new(KeyStore::default()), disabled_revocations(), 16)
    }

    /// The production route table (`api_routes`) over a real assembled state, which
    /// is what the launched binary serves; `/rtc/validate` needs the signaling routes
    /// and the state's own key store, so the minimal `/whoami` fixture cannot exercise
    /// those paths. Requests carry the `ConnectInfo` extension the listener installs
    /// via `into_make_service_with_connect_info`.
    async fn app_full() -> (Router, rtc_runtime::net::NetRouter) {
        let (mut state, net) = crate::test_support::state().await;
        state.enable_node(Arc::new(node_stamped_at(now_unix())));
        (crate::http::router(state), net)
    }

    /// One request against the full router on its own runtime, with the media router
    /// shut down afterwards — the teardown discipline every state-backed test here follows.
    fn run_full(
        uri: String,
        authorization: Option<&str>,
    ) -> (StatusCode, axum::http::HeaderMap, String) {
        use axum::extract::ConnectInfo;
        use tower::ServiceExt;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let (app, net) = app_full().await;
            let mut builder = axum::http::Request::get(uri.as_str()).extension(ConnectInfo(
                "127.0.0.1:50000".parse::<std::net::SocketAddr>().unwrap(),
            ));
            if let Some(value) = authorization {
                builder = builder.header("authorization", value);
            }
            let resp = app
                .oneshot(builder.body(Body::empty()).unwrap())
                .await
                .unwrap();
            let status = resp.status();
            let headers = resp.headers().clone();
            let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
            net.shutdown();
            (status, headers, String::from_utf8_lossy(&body).into_owned())
        })
    }

    async fn app_with_node(node: routing::LocalNode) -> Router {
        app_node_revoking(node, disabled_revocations()).await
    }

    /// The same `/whoami` fixture with a caller-supplied revocation handle, so a test can
    /// drive the middleware gate against a store it still holds.
    async fn app_node_revoking(
        node: routing::LocalNode,
        revocations: Arc<crate::token_revocation::TokenRevocation>,
    ) -> Router {
        let (mut state, net) = crate::test_support::state().await;
        state.enable_node(Arc::new(node));
        let routes = Router::new()
            .route("/", any(health))
            .route(
                "/whoami",
                any(|req: Request| async move {
                    let auth = req
                        .extensions()
                        .get::<RequestAuth>()
                        .cloned()
                        .unwrap_or_default();
                    match auth.0 {
                        Some(t) => t.grants.identity.clone(),
                        None => "anonymous".to_string(),
                    }
                }),
            )
            .route("/boom", any(boom))
            .fallback(not_found)
            .with_state(state);
        // None of these routes touch the media plane, and the fixture's own key
        // store (not the state's) drives the auth assertions below.
        net.shutdown();
        let keys = Arc::new(KeyStore::new(vec![("key".into(), "secret".into())]));
        with_middleware(routes, keys, revocations, 16)
    }

    fn node_stamped_at(updated_at: i64) -> routing::LocalNode {
        routing::LocalNode::serving(
            "ND_http_test".into(),
            "127.0.0.1".into(),
            String::new(),
            1,
            updated_at,
        )
        .expect("test node")
    }

    fn now_unix() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
    }

    async fn boom() -> &'static str {
        panic!("boom")
    }

    fn run(req: axum::http::Request<Body>) -> (StatusCode, axum::http::HeaderMap, String) {
        run_with(app(), req)
    }

    fn run_with(
        app: impl std::future::Future<Output = Router>,
        req: axum::http::Request<Body>,
    ) -> (StatusCode, axum::http::HeaderMap, String) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let mut app = app.await;
            call(&mut app, req).await
        })
    }

    /// One request against a live app, so a test can reuse the same service across
    /// requests — that reuse is what proves a recovered panic left it standing.
    async fn call(
        app: &mut Router,
        req: axum::http::Request<Body>,
    ) -> (StatusCode, axum::http::HeaderMap, String) {
        let resp = app.call(req).await.unwrap();
        let status = resp.status();
        let headers = resp.headers().clone();
        let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        (status, headers, String::from_utf8_lossy(&body).into_owned())
    }

    fn get(uri: &str) -> axum::http::request::Builder {
        axum::http::Request::builder().uri(uri)
    }

    /// A token the fixture's key store (`key`/`secret`) verifies, with identity
    /// `alice`. Built here rather than through `crate::auth::jwt::tests::make_token`
    /// so the header/query precedence test can also present a deliberately wrong
    /// signature under a valid header.
    /// The `/whoami` fixture authenticates against its own middleware key store
    /// (`app_with_node` installs `key`/`secret`), not the state's config keys.
    fn test_token() -> String {
        signed_token(r#"{"iss":"key","sub":"alice","exp":99999999999}"#)
    }

    /// HS256 over an arbitrary claim JSON with the shared `secret`; the two stores in
    /// play differ only by `iss` (`key` for the fixture router, `devkey` for the
    /// state-backed one — `lk-config/load.rs:363-366`).
    fn signed_token(claims_json: &str) -> String {
        let header = base64url(r#"{"alg":"HS256","typ":"JWT"}"#);
        let claims = base64url(claims_json);
        let mut mac = <hmac::Hmac<sha2::Sha256> as hmac::Mac>::new_from_slice(b"secret").unwrap();
        hmac::Mac::update(&mut mac, format!("{header}.{claims}").as_bytes());
        let sig = hmac::Mac::finalize(mac).into_bytes();
        format!("{header}.{claims}.{}", base64url_raw(&sig))
    }

    fn base64url(s: &str) -> String {
        base64url_raw(s.as_bytes())
    }

    /// Go `base64.RawURLEncoding`: URL-safe alphabet, no padding.
    fn base64url_raw(bytes: &[u8]) -> String {
        use base64::Engine;
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
    }

    /// The 4 s rule is the handler's own, so a stale stamp has to reach the client
    /// as Go's exact `Not Ready\nNode Updated At <time.Time>` body. Which zone
    /// text the host prints is the reference binary's live differential, not this
    /// test's; here the wiring (status, Content-Type, prefix, stamp rendering) is.
    #[test]
    fn health_reports_406_when_the_node_stamp_is_stale() {
        let stale_at = now_unix() - 5;
        let node = node_stamped_at(stale_at);
        let snapshot = node.snapshot();
        let (s, h, b) = run_with(app_with_node(node), get("/").body(Body::empty()).unwrap());
        assert_eq!(s, StatusCode::NOT_ACCEPTABLE);
        assert_eq!(h.get(header::CONTENT_TYPE).unwrap(), TEXT_PLAIN);
        let expected = format!(
            "Not Ready\nNode Updated At {}",
            routing::go_time_string(stale_at, &routing::local_zone_at(stale_at))
        );
        assert_eq!(b, expected);
        assert!(
            routing::health_body(
                Some(&snapshot),
                std::time::SystemTime::now(),
                &routing::local_zone_at(stale_at)
            )
            .is_some()
        );
    }

    #[test]
    fn health_and_not_found() {
        let (s, _, b) = run(get("/").body(Body::empty()).unwrap());
        assert_eq!((s, b.as_str()), (StatusCode::OK, "OK"));
        let (s, _, b) = run(get("/nope").body(Body::empty()).unwrap());
        assert_eq!(
            (s, b.as_str()),
            (StatusCode::NOT_FOUND, "404 page not found\n")
        );
        // `//` prefix is normalised before routing
        let (s, _, b) = run(get("//").body(Body::empty()).unwrap());
        assert_eq!((s, b.as_str()), (StatusCode::OK, "OK"));
    }

    /// The 4 s window is Go's literal `time.Since(updatedAt) > 4*time.Second`
    /// (`server.go:456`), so a stamp exactly 4 s old is still ready and one 4 s +
    /// 1 ns old is not. The boundary needs sub-second control, which the live `/`
    /// handler cannot give (it reads the wall clock at request time): the fake clock
    /// here drives both directions of the comparison with zero wall-clock drift, and
    /// the chain leg proves the handler wires the same rule end to end. A stamp from
    /// the previous second must answer 200 "OK". The 1 ns leg is only decidable
    /// because the gate compares integer nanoseconds like Go's `time.Duration` does;
    /// measuring it in `f64` seconds instead loses the offset entirely (a 2026 epoch
    /// second leaves ~244 ns of resolution), which would silently make this leg
    /// unfalsifiable.
    #[test]
    fn health_is_ready_within_the_literal_four_second_window() {
        let updated_at = now_unix() - 1;
        let node = node_stamped_at(updated_at);
        let snapshot = node.snapshot();
        let zone = routing::local_zone_at(updated_at);
        // Both directions of Go's `>` at the exact boundary.
        let at = |secs: i64, nanos: u32| {
            std::time::UNIX_EPOCH + std::time::Duration::new(secs.try_into().unwrap(), nanos)
        };
        assert_eq!(
            routing::health_body(Some(&snapshot), at(updated_at + 4, 0), &zone),
            None
        );
        assert!(routing::health_body(Some(&snapshot), at(updated_at + 4, 1), &zone).is_some());

        let (s, h, b) = run_with(app_with_node(node), get("/").body(Body::empty()).unwrap());
        assert_eq!(s, StatusCode::OK, "{b}");
        assert_eq!(h.get(header::CONTENT_TYPE).unwrap(), TEXT_PLAIN);
        assert_eq!(b, "OK");
    }

    /// With no node record installed at all, Go reads `s.Node().Stats == nil`, so
    /// `updatedAt` stays the zero `time.Time` and the answer is 406 with Go's zero-time
    /// text — never a silent 200 for a runtime that has never published stats.
    #[test]
    fn health_without_a_node_record_is_406_zero_time() {
        let (s, h, b) = run_with(app_without_node(), get("/").body(Body::empty()).unwrap());
        assert_eq!(s, StatusCode::NOT_ACCEPTABLE);
        assert_eq!(h.get(header::CONTENT_TYPE).unwrap(), TEXT_PLAIN);
        assert_eq!(
            b,
            format!("Not Ready\nNode Updated At {}", routing::GO_ZERO_TIME_TEXT)
        );
    }

    #[test]
    fn auth_failures_are_plain_401() {
        let (s, h, b) = run(get("/")
            .header("authorization", "Basic x")
            .body(Body::empty())
            .unwrap());
        assert_eq!(s, StatusCode::UNAUTHORIZED);
        assert_eq!(b, "invalid authorization header. Must start with Bearer ");
        assert_eq!(h.get(header::CONTENT_TYPE).unwrap(), TEXT_PLAIN);
        let (s, _, b) = run(get("/whoami?access_token=garbage")
            .body(Body::empty())
            .unwrap());
        assert_eq!(
            (s, b.as_str()),
            (StatusCode::UNAUTHORIZED, "invalid authorization token")
        );
        let (s, _, b) = run(get("/whoami").body(Body::empty()).unwrap());
        assert_eq!((s, b.as_str()), (StatusCode::OK, "anonymous"));
        let (_, h, _) = run(get("/rtc/validate?access_token=garbage")
            .body(Body::empty())
            .unwrap());
        assert_eq!(h.get(header::ACCESS_CONTROL_ALLOW_ORIGIN).unwrap(), "*");
    }

    /// `APIKeyAuthMiddleware` reads the `Authorization` header first and only falls back
    /// to the `access_token` query when the header is absent (`auth.go:68-84`). A present
    /// but malformed header therefore wins over a perfectly valid query token — Go never
    /// reaches the query once the prefix check fails. The route-specific authorization
    /// rides on the same verified grants: `/rtc/validate` authenticates in the middleware
    /// and then the handler's join check (`pkg/service/auth.go:172-190`,
    /// `rtcservice.go Validate`) answers 401 "permissions denied" for a token without
    /// `video.roomJoin`; an admin token for another room fails the exact-room match the
    /// same way, while the matching-room admin token passes to the validation answer.
    #[test]
    fn authorization_header_takes_precedence_over_the_query_token() {
        let jwt = test_token();
        // Header absent → the query token authenticates.
        let (s, _, b) = run_with(
            app(),
            get(&format!("/whoami?access_token={jwt}"))
                .body(Body::empty())
                .unwrap(),
        );
        assert_eq!((s, b.as_str()), (StatusCode::OK, "alice"));
        // The same token in the header authenticates too, so the 401s below are the
        // header's shape rejecting it, not an unknown key or a bad signature.
        let (s, _, b) = run_with(
            app(),
            get("/whoami")
                .header("authorization", format!("Bearer {jwt}"))
                .body(Body::empty())
                .unwrap(),
        );
        assert_eq!((s, b.as_str()), (StatusCode::OK, "alice"));
        for header in ["Token abc", "bearer abc"] {
            let (s, _, b) = run_with(
                app(),
                get(&format!("/whoami?access_token={jwt}"))
                    .header("authorization", header)
                    .body(Body::empty())
                    .unwrap(),
            );
            assert_eq!(s, StatusCode::UNAUTHORIZED, "authorization: {header:?}");
            assert_eq!(b, "invalid authorization header. Must start with Bearer ");
        }
        // An empty header value counts as absent for Go's `Header.Get` (auth.go:69),
        // so here the query token does authenticate.
        let (s, _, b) = run_with(
            app(),
            get(&format!("/whoami?access_token={jwt}"))
                .header("authorization", "")
                .body(Body::empty())
                .unwrap(),
        );
        assert_eq!((s, b.as_str()), (StatusCode::OK, "alice"), "{b}");
        // `Bearer ` with nothing after it selects the header path and yields the
        // unauthenticated pass-through: Go only enters verification when
        // `authToken != ""` (auth.go:85).
        let (s, _, b) = run_with(
            app(),
            get(&format!("/whoami?access_token={jwt}"))
                .header("authorization", "Bearer ")
                .body(Body::empty())
                .unwrap(),
        );
        assert_eq!((s, b.as_str()), (StatusCode::OK, "anonymous"), "{b}");
    }

    /// Route-specific authorization on the production route table (`router(state)`):
    /// Go has two same-named permission sentinels and `/rtc/validate` reaches both.
    /// A context with no grants or no `Video` claim fails `validateInternal`
    /// (`rtcservice.go:147-148`) with 401 `rtc.ErrPermissionDenied`, whose text is
    /// "no permissions to access the room" (`pkg/rtc/errors.go:24`); a token that has
    /// `Video` but not `roomJoin` gets past that check and fails
    /// `EnsureJoinPermission` (`auth.go:172-185`, reached from `utils.go:361`) with 401
    /// the *service* package's `ErrPermissionDenied`, whose text is "permissions
    /// denied" (`auth.go:46`). The room comes from the token grant, never from the
    /// query. The middleware
    /// precedence still runs first, and Go sets `Access-Control-Allow-Origin: *` at the
    /// very top of `APIKeyAuthMiddleware.ServeHTTP` (`auth.go:64-66`), so even the
    /// header-shape rejection on this path carries it. Tokens here authenticate against
    /// the config fixture's `devkey`/`secret` pair — the same store the launched binary
    /// uses for its placeholder keys (`lk-config/load.rs:363-366`).
    #[test]
    fn validate_route_authorization_follows_the_verified_grants() {
        let join = signed_token(
            r#"{"iss":"devkey","sub":"alice","exp":99999999999,"video":{"roomJoin":true,"room":"r"}}"#,
        );
        // No token at all -> validateInternal's rtc.ErrPermissionDenied fires first.
        let (s, _, b) = run_full("/rtc/validate".into(), None);
        assert_eq!(
            (s, b.as_str()),
            (
                StatusCode::UNAUTHORIZED,
                "no permissions to access the room"
            )
        );
        // A syntactically valid JWT with no `video` claim is verified by the
        // middleware and then rejected the same way (claims == nil || Video == nil).
        let no_video = signed_token(r#"{"iss":"devkey","sub":"alice","exp":99999999999}"#);
        let (s, _, b) = run_full(format!("/rtc/validate?access_token={no_video}"), None);
        assert_eq!(
            (s, b.as_str()),
            (
                StatusCode::UNAUTHORIZED,
                "no permissions to access the room"
            )
        );
        // With `video`, the join checks take over: roomJoin passes to the validation
        // answer, and the requested query room does not gate it — Go's validateInternal
        // never reads a `room` form value; the room is the grant's.
        let (s, _, b) = run_full(format!("/rtc/validate?room=r&access_token={join}"), None);
        assert_eq!((s, b.as_str()), (StatusCode::OK, "success"));
        let (s, _, b) = run_full(
            format!("/rtc/validate?room=other&access_token={join}"),
            None,
        );
        assert_eq!((s, b.as_str()), (StatusCode::OK, "success"));
        // The same token without `roomJoin` fails the join check
        // (`params.rs parse_join` mirrors rtcservice.go's res.roomName path).
        let no_join = signed_token(
            r#"{"iss":"devkey","sub":"alice","exp":99999999999,"video":{"room":"r"}}"#,
        );
        let (s, _, b) = run_full(format!("/rtc/validate?access_token={no_join}"), None);
        assert_eq!(
            (s, b.as_str()),
            (StatusCode::UNAUTHORIZED, "permissions denied")
        );
        // Precedence survives into the route: the bad header rejects before the
        // valid query token is ever read, with the middleware's own body.
        let (s, h, b) = run_full(
            format!("/rtc/validate?access_token={join}"),
            Some("Token abc"),
        );
        assert_eq!(s, StatusCode::UNAUTHORIZED);
        assert_eq!(b, "invalid authorization header. Must start with Bearer ");
        assert_eq!(h.get(header::ACCESS_CONTROL_ALLOW_ORIGIN).unwrap(), "*");
    }

    /// The other two authorization families on the same production chain: a
    /// signature-valid token whose `iss` has no configured secret is the middleware's
    /// `invalid API key` (`auth.go:91-95`, GetSecret == ""), and an unknown RPC under a
    /// registered service prefix still reaches its 404 `bad_route` — the twirp
    /// dispatcher checks the method name before any handler code, so authorization
    /// cannot preempt it (the generated `livekit_room.twirp.go` ordering this port
    /// follows in `crate::twirp::serve`).
    #[test]
    fn api_key_and_twirp_route_authorization_boundaries() {
        let foreign = signed_token(
            r#"{"iss":"no-such-key","sub":"alice","exp":99999999999,"video":{"roomJoin":true,"room":"r"}}"#,
        );
        let (s, _, b) = run_full(format!("/rtc/validate?access_token={foreign}"), None);
        assert_eq!(
            (s, b.as_str()),
            (StatusCode::UNAUTHORIZED, "invalid API key")
        );

        let admin = signed_token(
            r#"{"iss":"devkey","sub":"admin","exp":99999999999,"video":{"roomList":true}}"#,
        );
        let post = |uri: &str, token: &str, body: &'static str| {
            use axum::extract::ConnectInfo;
            use tower::ServiceExt;
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let (app, net) = app_full().await;
                let resp = app
                    .oneshot(
                        axum::http::Request::post(uri)
                            .extension(ConnectInfo(
                                "127.0.0.1:50000".parse::<std::net::SocketAddr>().unwrap(),
                            ))
                            .header("authorization", format!("Bearer {token}"))
                            .header("content-type", "application/json")
                            .body(Body::from(body))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let status = resp.status();
                let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
                net.shutdown();
                (status, String::from_utf8_lossy(&body).into_owned())
            })
        };
        // Unknown method: bad_route precedes both the body read and authorization.
        // The twirp envelope carries the generated `badRouteError` meta
        // (`err.WithMeta("twirp_invalid_route", method+" "+url)`, protocol
        // v1.52.2 livekit/cloud_replay.twirp.go:2294-2298).
        let (s, b) = post("/twirp/livekit.RoomService/Nope", &admin, "{}");
        assert_eq!(s, StatusCode::NOT_FOUND);
        assert_eq!(
            b,
            r#"{"code":"bad_route","msg":"no handler for path \"/twirp/livekit.RoomService/Nope\"","meta":{"twirp_invalid_route":"POST /twirp/livekit.RoomService/Nope"}}"#
        );
        // The generated dispatcher decodes the request body *before* it calls the
        // interceptor that holds the permission gate
        // (`serveListRoomsJSON`: `d.Decode(&rawReqBody)` and the `unmarshaler.Unmarshal`
        // both run ahead of `handler := s.RoomService.ListRooms`, protocol v1.52.2
        // livekit/livekit_room.twirp.go:1832-1865), so an undecodable body is a 400
        // `malformed` even where the caller also has no token. The text is only the
        // fixed message: `handleRequestBodyError` wraps the cause with
        // `twirp.WrapError(malformedRequestError(msg), err)` (:1534-1544), and
        // `wrappedErr.Msg()` returns `e.wrapper.Msg()` (twirp v8.1.3
        // errors.go:364), so the decode error is never appended to `msg`.
        let (s, b) = post("/twirp/livekit.RoomService/ListRooms", "", "not json");
        assert_eq!(
            (s, b.as_str()),
            (
                StatusCode::BAD_REQUEST,
                r#"{"code":"malformed","msg":"the json request could not be decoded"}"#
            )
        );
        // Known method with a decodable body and no usable token: the middleware
        // records the unauthenticated pass-through and the handler-level permission
        // gate answers `unauthenticated` in the twirp envelope, not the middleware
        // plain text (`EnsureListPermission` -> `ErrPermissionDenied` "permissions
        // denied", auth.go:209-214, carried by `twirpAuthError`, auth.go:262-264).
        let (s, b) = post("/twirp/livekit.RoomService/ListRooms", "", "{}");
        assert_eq!(s, StatusCode::UNAUTHORIZED);
        assert_eq!(
            b,
            r#"{"code":"unauthenticated","msg":"permissions denied"}"#
        );
        // Same method with the roomList grant: authentication happened at the
        // middleware and the handler proceeds to its business answer.
        let (s, _) = post("/twirp/livekit.RoomService/ListRooms", &admin, "{}");
        assert_eq!(s, StatusCode::OK);
    }

    /// Go builds the verify failure as `fmt.Errorf("%w: %s", ErrInvalidAuthorizationToken,
    /// err)` (`auth.go:101`), so the golang-jwt detail is appended after the fixed
    /// middleware text rather than replacing it. Both families must be visible: the
    /// unverified-parse failure (`ParseAPIToken`, verifier.go:41) carries no detail at
    /// all, while the `Verify` failure (`auth.go:97-101`) does.
    #[test]
    fn invalid_token_carries_the_protocol_parse_detail() {
        // ParseAPIToken error -> bare sentinel (auth.go:86-89).
        let (s, h, b) = run(get("/whoami?access_token=not-a-jwt")
            .body(Body::empty())
            .unwrap());
        assert_eq!(s, StatusCode::UNAUTHORIZED);
        assert_eq!(h.get(header::CONTENT_TYPE).unwrap(), TEXT_PLAIN);
        assert_eq!(b, "invalid authorization token");
        // Verify error -> sentinel + ": " + the golang-jwt message chain. The
        // rejected algorithm fails before any key lookup: parser.go:75 returns
        // `newError("signing method %v is invalid", ErrTokenSignatureInvalid)`, and
        // v5.3.1's newError formats `"%w: %s"` (errors.go:72-86), so the base error
        // text "token signature is invalid" leads and the detail follows.
        let wrong_alg = base64url(r#"{"alg":"HS512","typ":"JWT"}"#);
        let claims = base64url(r#"{"iss":"key","sub":"alice","exp":99999999999}"#);
        let (s, _, b) = run(
            get(&format!("/whoami?access_token={wrong_alg}.{claims}.c2ln"))
                .body(Body::empty())
                .unwrap(),
        );
        assert_eq!(s, StatusCode::UNAUTHORIZED);
        assert_eq!(
            b,
            "invalid authorization token: token signature is invalid: signing method HS512 is invalid"
        );
    }

    #[test]
    fn verified_token_reaches_handler() {
        let jwt = test_token();
        let (s, _, b) = run(get("/whoami")
            .header("authorization", format!("Bearer {jwt}"))
            .body(Body::empty())
            .unwrap());
        assert_eq!((s, b.as_str()), (StatusCode::OK, "alice"));
    }

    /// A token carrying `video.room`, which is what switches the revocation gate on
    /// (`auth.go:114`: identity, a present `video` grant and a non-empty room).
    fn grant_token(identity: &str, room: Option<&str>, nbf: Option<i64>, iat: Option<i64>) -> String {
        let mut parts = vec![
            r#""iss":"key""#.to_owned(),
            format!(r#""sub":"{identity}""#),
            r#""exp":99999999999"#.to_owned(),
        ];
        if let Some(room) = room {
            parts.push(format!(r#""video":{{"room":"{room}"}}"#));
        }
        if let Some(value) = nbf {
            parts.push(format!(r#""nbf":{value}"#));
        }
        if let Some(value) = iat {
            parts.push(format!(r#""iat":{value}"#));
        }
        signed_token(&format!("{{{}}}", parts.join(",")))
    }

    fn epoch_at(secs: i64) -> std::time::SystemTime {
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(secs as u64)
    }

    async fn whoami(app: &mut Router, token: &str) -> (StatusCode, axum::http::HeaderMap, String) {
        call(
            app,
            get(&format!("/whoami?access_token={token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
    }

    /// The revocation gate reached through the real HTTP chain: 401 with Go's exact
    /// `HandleError` body and `text/plain` (`auth.go:124`, `utils.go:86-89`), scoped to the
    /// `(room, identity)` key (`utils.go:545-551`), and admitting a token inside the
    /// one-minute leeway (`auth.go:141-156`).
    #[test]
    fn a_revoked_token_is_refused_by_the_http_chain() {
        use crate::token_revocation::{
            LocalRevocationStore, TokenRevocation, REVOKED_BODY,
        };
        let revocations = Arc::new(TokenRevocation::with_store(
            Arc::new(LocalRevocationStore::default()),
            0,
        ));
        let now = now_unix();
        // `nbf` two minutes back, so any cutoff newer than `nbf + 60` revokes it.
        let revoked = grant_token("alice", Some("room-a"), Some(now - 120), None);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let mut app = app_node_revoking(node_stamped_at(now), revocations.clone()).await;
            // The same token authenticates before anything is revoked, so the 401 below is
            // the store's doing rather than a decode or key failure.
            let (s, _, b) = whoami(&mut app, &revoked).await;
            assert_eq!((s, b.as_str()), (StatusCode::OK, "alice"));

            revocations
                .revoke_token("room-a", "alice", epoch_at(now - 30))
                .await
                .unwrap();

            let (s, h, b) = whoami(&mut app, &revoked).await;
            assert_eq!((s, b.as_str()), (StatusCode::UNAUTHORIZED, REVOKED_BODY));
            assert_eq!(h.get(header::CONTENT_TYPE).unwrap(), TEXT_PLAIN);

            for (token, identity) in [
                // same identity, another room
                (grant_token("alice", Some("room-b"), Some(now - 120), None), "alice"),
                // same room, another identity
                (grant_token("bob", Some("room-a"), Some(now - 120), None), "bob"),
                // `iat` fallback with the leeway: cutoff(now-30) <= iat(now)+60
                (grant_token("alice", Some("room-a"), None, Some(now)), "alice"),
                // no `video` grant at all: the middleware never consults the store
                (grant_token("alice", None, Some(now - 120), None), "alice"),
            ] {
                let (s, _, b) = whoami(&mut app, &token).await;
                assert_eq!((s, b.as_str()), (StatusCode::OK, identity), "{token}");
            }
        });
    }

    /// A store failure must not leak its text: Go logs the wrapped error and writes a fixed
    /// 503 body (`auth.go:116-122`).
    #[test]
    fn a_revocation_store_failure_answers_gos_503_body() {
        use crate::token_revocation::{TokenRevocation, STORE_ERROR_BODY};

        let now = now_unix();
        let token = grant_token("alice", Some("room-a"), Some(now - 120), None);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let mut app = app_node_revoking(
                node_stamped_at(now),
                Arc::new(TokenRevocation::with_store(
                    Arc::new(crate::test_support::RevocationStoreStub {
                        fail_check: true,
                        ..Default::default()
                    }),
                    0,
                )),
            )
            .await;
            let (s, h, b) = whoami(&mut app, &token).await;
            assert_eq!((s, b.as_str()), (StatusCode::SERVICE_UNAVAILABLE, STORE_ERROR_BODY));
            assert_eq!(h.get(header::CONTENT_TYPE).unwrap(), TEXT_PLAIN);
            assert!(
                !b.contains("6379"),
                "the internal address must stay out of the response"
            );
            // Without a `video` grant the store is not consulted, so the outage is invisible.
            let (s, _, b) = whoami(
                &mut app,
                &grant_token("alice", None, Some(now - 120), None),
            )
            .await;
            assert_eq!((s, b.as_str()), (StatusCode::OK, "alice"));
        });
    }

    #[test]
    fn body_limit() {
        let (s, _, b) = run(axum::http::Request::post("/")
            .header("content-length", "17")
            .body(Body::from(vec![0u8; 17]))
            .unwrap());
        assert_eq!(
            (s, b.as_str()),
            (StatusCode::PAYLOAD_TOO_LARGE, "request body too large")
        );
    }

    #[test]
    fn cors() {
        let (s, h, _) = run(axum::http::Request::builder()
            .method("OPTIONS")
            .uri("/twirp/livekit.RoomService/ListRooms")
            .header("origin", "https://app")
            .header("access-control-request-method", "POST")
            .header(
                "access-control-request-headers",
                "authorization, content-type",
            )
            .body(Body::empty())
            .unwrap());
        assert_eq!(s, StatusCode::NO_CONTENT);
        assert_eq!(
            h.get(header::ACCESS_CONTROL_ALLOW_ORIGIN).unwrap(),
            "https://app"
        );
        assert_eq!(h.get(header::ACCESS_CONTROL_ALLOW_METHODS).unwrap(), "POST");
        assert_eq!(
            h.get(header::ACCESS_CONTROL_ALLOW_HEADERS).unwrap(),
            "authorization, content-type"
        );
        assert_eq!(h.get(header::ACCESS_CONTROL_MAX_AGE).unwrap(), "86400");

        let (s, h, _) = run(axum::http::Request::builder()
            .method("OPTIONS")
            .uri("/")
            .header("origin", "https://app")
            .header("access-control-request-method", "PUT")
            .body(Body::empty())
            .unwrap());
        assert_eq!(s, StatusCode::NO_CONTENT);
        assert!(h.get(header::ACCESS_CONTROL_ALLOW_ORIGIN).is_none());

        let (_, h, _) = run(get("/")
            .header("origin", "https://app")
            .body(Body::empty())
            .unwrap());
        assert_eq!(
            h.get(header::ACCESS_CONTROL_ALLOW_ORIGIN).unwrap(),
            "https://app"
        );
        assert_eq!(h.get(header::ACCESS_CONTROL_EXPOSE_HEADERS).unwrap(), "*");
        let (_, h, _) = run(get("/").body(Body::empty()).unwrap());
        assert!(h.get(header::ACCESS_CONTROL_ALLOW_ORIGIN).is_none());
        assert_eq!(h.get(header::VARY).unwrap(), "Origin");
    }

    #[test]
    fn cors_preserves_handler_override_and_reflects_simple_origin() {
        let routes = Router::new().route(
            "/",
            any(|| async {
                (
                    [
                        (header::ACCESS_CONTROL_ALLOW_ORIGIN, "*"),
                        (header::ACCESS_CONTROL_EXPOSE_HEADERS, "*"),
                    ],
                    "explicit WHIP handler",
                )
            }),
        );
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut service =
                with_middleware(routes, Arc::new(KeyStore::new(Default::default())), disabled_revocations(), 0);
            let response = service
                .call(
                    axum::http::Request::builder()
                        .method("OPTIONS")
                        .uri("/")
                        .header("origin", "https://app")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN], "*");
        });
    }

    /// The API chain's recovery is `negroni.NewRecovery()` with its default options
    /// (`recovery.go:152-161`): the panic response is status 500 plus the
    /// `TextPanicFormatter` body `"500 Internal Server Error"` — the formatter runs
    /// after `rw.WriteHeader`, so Go's Content-Type sniffing adds
    /// `text/plain; charset=utf-8` and `X-Content-Type-Options: nosniff`
    /// (`net/http/server.go` sniffResponseContentType). It is NOT `http.Error`: that
    /// only appears in `AgentRecovery`, which livekit writes itself. The service keeps
    /// serving after the panic: one app instance answers the panic and then the next
    /// request.
    #[test]
    fn panic_becomes_500() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut app = app().await;
            let (s, h, b) = call(&mut app, get("/boom").body(Body::empty()).unwrap()).await;
            assert_eq!(s, StatusCode::INTERNAL_SERVER_ERROR);
            assert_eq!(h.get(header::CONTENT_TYPE).unwrap(), TEXT_PLAIN);
            assert_eq!(h.get(header::X_CONTENT_TYPE_OPTIONS).unwrap(), "nosniff");
            assert_eq!(b, "500 Internal Server Error");
            // Same chain, second request: the panic did not take the service down.
            let (s, _, b) = call(&mut app, get("/whoami").body(Body::empty()).unwrap()).await;
            assert_eq!((s, b.as_str()), (StatusCode::OK, "anonymous"));
        });
    }

    #[test]
    fn double_slash() {
        let u: Uri = "//rtc?x=1".parse().unwrap();
        assert_eq!(strip_double_slash(&u).unwrap().to_string(), "/rtc?x=1");
        let u: Uri = "/rtc".parse().unwrap();
        assert!(strip_double_slash(&u).is_none());
    }

    /// Go http.ServeMux.cleanPath over the escaped path: collapse separators, resolve
    /// dot segments, restore a trailing slash, keep percent-encoded bytes literal.
    #[test]
    fn clean_path_matches_go_serve_mux() {
        for (input, want) in [
            ("", "/"),
            ("/", "/"),
            ("//", "/"),
            (
                "///twirp/livekit.RoomService/ListRooms",
                "/twirp/livekit.RoomService/ListRooms",
            ),
            ("//twirp/x", "/twirp/x"),
            ("/twirp//x", "/twirp/x"),
            ("/a/./b", "/a/b"),
            ("/a/../b", "/b"),
            ("/a/b/../../c", "/c"),
            ("/../a", "/a"),
            ("/a/..", "/"),
            ("/a/", "/a/"),
            ("/a//", "/a/"),
            ("/a/./", "/a/"),
            ("//a//b//", "/a/b/"),
            ("/%2F/a", "/%2F/a"),
            ("/a/%2E%2E/b", "/a/%2E%2E/b"),
            ("a/b", "/a/b"),
        ] {
            assert_eq!(clean_path(input), want, "clean_path({input:?})");
        }
    }

    #[test]
    fn redirect_url_preserves_query() {
        assert_eq!(redirect_url("/boom", Some("x=1&y=2")), "/boom?x=1&y=2");
        assert_eq!(redirect_url("/boom", Some("")), "/boom?");
        assert_eq!(redirect_url("/boom", None), "/boom");
    }

    #[test]
    fn redirect_escapes_match_go() {
        assert_eq!(hex_escape_non_ascii("/boom"), "/boom");
        assert_eq!(hex_escape_non_ascii("/café"), "/caf%C3%A9");
        assert_eq!(html_escape("/a?x=1&y=2"), "/a?x=1&amp;y=2");
        assert_eq!(html_escape("<>\"'"), "&lt;&gt;&#34;&#39;");
        // Single simultaneous pass: the '&' of an emitted entity is not re-escaped.
        assert_eq!(html_escape("&amp;"), "&amp;amp;");
    }

    /// The confirmed C36 residual: ///twirp -> middleware strips one -> //twirp ->
    /// ServeMux cleanPath 307 to the cleaned path. POST gets Location alone; GET gets
    /// text/html plus the exact Go body; HEAD gets the Content-Type but no body.
    #[test]
    fn serve_mux_clean_path_redirects_307() {
        let (s, h, b) = run(axum::http::Request::post("///whoami")
            .body(Body::empty())
            .unwrap());
        assert_eq!(s, StatusCode::TEMPORARY_REDIRECT);
        assert_eq!(h.get(header::LOCATION).unwrap(), "/whoami");
        assert!(h.get(header::CONTENT_TYPE).is_none());
        assert_eq!(b, "");

        let (s, h, b) = run(get("/whoami/../boom").body(Body::empty()).unwrap());
        assert_eq!(s, StatusCode::TEMPORARY_REDIRECT);
        assert_eq!(h.get(header::LOCATION).unwrap(), "/boom");
        assert_eq!(
            h.get(header::CONTENT_TYPE).unwrap(),
            "text/html; charset=utf-8"
        );
        assert_eq!(b, "<a href=\"/boom\">Temporary Redirect</a>.\n\n");

        let (s, h, b) = run(axum::http::Request::head("/a/./b")
            .body(Body::empty())
            .unwrap());
        assert_eq!(s, StatusCode::TEMPORARY_REDIRECT);
        assert_eq!(h.get(header::LOCATION).unwrap(), "/a/b");
        assert_eq!(
            h.get(header::CONTENT_TYPE).unwrap(),
            "text/html; charset=utf-8"
        );
        assert_eq!(b, "");

        // Internal double slash and dot segments clean to the canonical path.
        let (s, h, _) = run(get("/twirp//livekit.RoomService/ListRooms")
            .body(Body::empty())
            .unwrap());
        assert_eq!(s, StatusCode::TEMPORARY_REDIRECT);
        assert_eq!(
            h.get(header::LOCATION).unwrap(),
            "/twirp/livekit.RoomService/ListRooms"
        );
    }

    #[test]
    fn serve_mux_redirect_preserves_query() {
        let (s, h, _) = run(get("/whoami/../boom?x=1&y=2").body(Body::empty()).unwrap());
        assert_eq!(s, StatusCode::TEMPORARY_REDIRECT);
        assert_eq!(h.get(header::LOCATION).unwrap(), "/boom?x=1&y=2");
    }

    /// An already-clean path is not redirected: it reaches the route. //whoami is the
    /// C36 middleware behavior (strip one -> /whoami -> cleanPath identity -> route).
    #[test]
    fn clean_path_passthrough_does_not_redirect() {
        let (s, _, b) = run(get("/whoami").body(Body::empty()).unwrap());
        assert_eq!((s, b.as_str()), (StatusCode::OK, "anonymous"));
        let (s, _, b) = run(get("//whoami").body(Body::empty()).unwrap());
        assert_eq!((s, b.as_str()), (StatusCode::OK, "anonymous"));
        // Trailing slash is preserved by cleanPath -> identity -> no redirect.
        let (s, h, _) = run(get("/whoami/").body(Body::empty()).unwrap());
        assert_eq!(s, StatusCode::NOT_FOUND);
        assert!(h.get(header::LOCATION).is_none());
    }

    /// CONNECT is authority-form and Go does not canonicalize it (server.go:2665).
    #[test]
    fn connect_path_is_not_cleaned() {
        let (s, h, _) = run(axum::http::Request::builder()
            .method("CONNECT")
            .uri("/a/../b")
            .body(Body::empty())
            .unwrap());
        assert_ne!(s, StatusCode::TEMPORARY_REDIRECT);
        assert!(h.get(header::LOCATION).is_none());
    }

    /// The agent endpoint chain has no ServeMux (Go's agentMiddlewares wrap agentFront,
    /// not the mux), so it must not cleanPath-redirect; the API branch still does.
    #[tokio::test]
    async fn agent_endpoint_chain_has_no_clean_path_redirect() {
        use tower::ServiceExt;
        async fn ok(_req: Request) -> Response {
            StatusCode::OK.into_response()
        }
        let keys = Arc::new(KeyStore::default());
        let api = middleware_chain(Router::new().fallback(any(ok)), keys.clone(), disabled_revocations(), 0);
        let agents = Router::new().fallback(any(ok));
        let app = dispatch_agent_chain(api, agents);

        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::get("/foo/../bar")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::TEMPORARY_REDIRECT);
        assert_eq!(resp.headers().get(header::LOCATION).unwrap(), "/bar");

        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::get("/agents/../bar")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(resp.headers().get(header::LOCATION).is_none());
    }
}
