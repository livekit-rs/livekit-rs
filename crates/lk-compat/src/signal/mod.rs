//! `/rtc`, `/rtc/validate`, `/rtc/v1`, `/rtc/v1/validate` (signaling.md §1).

pub(crate) mod blob;
pub(crate) mod encode;
pub(crate) mod publish_size;
pub(crate) mod ice;
pub(crate) use ice::server_info;
pub(crate) mod params;
mod remote;
pub(crate) mod session;
mod start;
pub(crate) mod uaparse;
pub use uaparse::prepare_user_agent_parser;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

use axum::Router;
use axum::extract::ws::{CloseFrame, Message, Utf8Bytes, WebSocketUpgrade};
use axum::extract::{ConnectInfo, FromRequestParts, RawQuery, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use futures_util::SinkExt;
use lk_protocol::livekit as pb;
use prost::Message as _;
use rtc_core::model::DisconnectReason;
use rtc_core::session::{ClientMeta, JoinError, JoinParams, LeaveAction, SignalEvent};

use crate::state::AppState;
use encode::{EncodeCtx, RequestCache, encode_signal};
pub use ice::{COMPAT_SERVER_VERSION, PROTOCOL_VERSION};
use params::{HttpFailure, parse_join};

pub fn routes(state: AppState) -> Router {
    // rtcservice.go SetupRoutes uses mux.HandleFunc, which accepts ANY method:
    // connect answers non-WebSocket with a bare 404 and validate runs regardless
    // of method. GET-only routing would 405 on POST/PUT/DELETE/OPTIONS/PATCH.
    Router::new()
        .route("/rtc", any(rtc_v0))
        .route("/rtc/validate", any(validate_v0))
        .route("/rtc/v1", any(rtc_v1))
        .route("/rtc/v1/validate", any(validate_v1))
        .with_state(state)
}

async fn rtc_v0(
    State(state): State<AppState>,
    ConnectInfo(remote): ConnectInfo<SocketAddr>,
    request: axum::extract::Request,
) -> Response {
    connect(state, remote, request.into_parts().0, false).await
}

async fn rtc_v1(
    State(state): State<AppState>,
    ConnectInfo(remote): ConnectInfo<SocketAddr>,
    request: axum::extract::Request,
) -> Response {
    connect(state, remote, request.into_parts().0, true).await
}

async fn validate_v0(
    State(state): State<AppState>,
    ConnectInfo(remote): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    RawQuery(query): RawQuery,
) -> Response {
    with_cors(validate(state, remote, headers, query, false).await)
}

async fn validate_v1(
    State(state): State<AppState>,
    ConnectInfo(remote): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    RawQuery(query): RawQuery,
) -> Response {
    with_cors(validate(state, remote, headers, query, true).await)
}

// Gorilla's tokenListContainsValue stops on a malformed token in one header
// line, but still examines later lines with the same name.
fn has_token(headers: &HeaderMap, name: header::HeaderName, expected: &[u8]) -> bool {
    headers.get_all(name).iter().any(|line| {
        for token in line.as_bytes().split(|&b| b == b',') {
            let token = token.trim_ascii();
            if token.eq_ignore_ascii_case(expected) {
                return true;
            }
            if token.is_empty()
                || !token
                    .iter()
                    .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(b))
            {
                break;
            }
        }
        false
    })
}

fn is_websocket_upgrade(headers: &HeaderMap) -> bool {
    has_token(headers, header::CONNECTION, b"upgrade")
        && has_token(headers, header::UPGRADE, b"websocket")
}

async fn validate_upgrade(
    mut parts: axum::http::request::Parts,
) -> Result<WebSocketUpgrade, Response> {
    use base64::{Engine as _, engine::general_purpose as b64};
    const KEY: b64::GeneralPurpose = b64::GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        b64::PAD.with_decode_allow_trailing_bits(true),
    );
    let reject = |status: StatusCode, reason: &str| {
        (
            status,
            [
                (header::SEC_WEBSOCKET_VERSION, "13"),
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            ],
            format!(
                "{}\nwebsocket: {reason}",
                status.canonical_reason().unwrap()
            ),
        )
            .into_response()
    };
    if parts.method != axum::http::Method::GET {
        return Err(reject(
            StatusCode::METHOD_NOT_ALLOWED,
            "the client is not using the websocket protocol: request method is not GET",
        ));
    }
    let headers = &mut parts.headers;
    if !has_token(headers, header::SEC_WEBSOCKET_VERSION, b"13") {
        return Err(reject(
            StatusCode::BAD_REQUEST,
            "unsupported version: 13 not found in 'Sec-Websocket-Version' header",
        ));
    }
    if !headers
        .get(header::SEC_WEBSOCKET_KEY)
        .is_some_and(|v| v.len() == 24 && KEY.decode_slice(v.as_bytes(), &mut [0; 16]) == Ok(16))
    {
        return Err(reject(
            StatusCode::BAD_REQUEST,
            "not a websocket handshake: 'Sec-WebSocket-Key' header must be Base64 encoded value of 16-byte in length",
        ));
    }
    // Axum reads only the first value and requires an exact Upgrade and
    // version. Pass it the selected tokens only after checking the originals.
    headers.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
    headers.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
    headers.insert(
        header::SEC_WEBSOCKET_VERSION,
        HeaderValue::from_static("13"),
    );
    WebSocketUpgrade::from_request_parts(&mut parts, &())
        .await
        .map_err(|_| StatusCode::NOT_FOUND.into_response())
}

fn with_cors(mut resp: Response) -> Response {
    resp.headers_mut().insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    resp
}

fn plain(status: StatusCode, body: impl Into<String>) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        body.into(),
    )
        .into_response()
}

fn failure(f: HttpFailure) -> Response {
    plain(f.status, f.body)
}

/// The connect gate is shared with WHIP, so it reports that module's failure shape.
fn policy_failure(f: crate::whip::http_policy::Failure) -> Response {
    plain(f.status, f.message)
}

/// Authenticate and parse; shared by connect and validate.
// This HTTP boundary returns Axum's response directly; boxing only the error
// would add an allocation to every rejected handshake without shrinking state.
#[allow(clippy::result_large_err)]
async fn prepare(
    state: &AppState,
    remote: SocketAddr,
    headers: &HeaderMap,
    query: &HashMap<String, String>,
    v1: bool,
    strict: bool,
) -> Result<(JoinParams, params::JoinWire), Response> {
    let token = crate::auth::extract_token(headers, query).map_err(IntoResponse::into_response)?;
    let verified = crate::auth::authenticate_token(&state.keys, token.as_deref())
        .map_err(IntoResponse::into_response)?;
    // Go's join gate is `claims == nil || claims.Video == nil`
    // (`rtcservice.go:147`), one branch with `rtc.ErrPermissionDenied`. A verified
    // token whose JSON has no `video` object therefore has no usable grants at all,
    // which is a different answer from a `video` grant that simply lacks
    // `roomJoin` (that one is `service.ErrPermissionDenied`, `params.rs`).
    let grants = verified
        .filter(|token| token.extra.has_video)
        .map(|token| token.grants);
    let mut parsed = parse_join(grants, query, headers, Some(remote), v1, strict).map_err(failure)?;
    // Go merges the query/`join_request` overrides into the claims (`utils.go:406-429`), runs
    // `CheckConnectLimits` on the merged claims (:436) and only then consults the room catalog and
    // node capacity (:441/:453), so `finish` has to precede both the gate and admission.
    let wire = std::mem::take(&mut parsed.wire);
    let params = parsed.finish().map_err(failure)?;
    // Go retired the legacy v0 `publish=<suffix>` identity rewrite by refusing it outright
    // (`utils.go:432-433`), after the claim merge (:427) and ahead of `CheckConnectLimits` (:436),
    // the room catalog (:441) and node capacity (:453). `params.single_pc` is Go's read-site
    // condition (`rtcservice.go:161-167`): a present non-empty `join_request` never carries `publish`.
    if params::publish_suffix_requested(params.single_pc, query) {
        return Err(failure(HttpFailure {
            status: StatusCode::BAD_REQUEST,
            body: "publish identity suffix is no longer supported".into(),
        }));
    }
    crate::whip::http_policy::connect_limits(&params, &state.config.limits)
        .map_err(policy_failure)?;
    validate_admission(state, &params).await.map_err(failure)?;
    Ok((params, wire))
}

async fn validate(
    state: AppState,
    remote: SocketAddr,
    headers: HeaderMap,
    query: Option<String>,
    v1: bool,
) -> Response {
    let query = crate::auth::first_query_values(query.as_deref().unwrap_or_default());
    match prepare(&state, remote, &headers, &query, v1, true).await {
        Ok(_) => plain(StatusCode::OK, "success"),
        Err(response) => response,
    }
}

// Fixed ValidateConnectRequest checks the public catalog before owner capacity.
// A rejection here precedes the connection retry loop on both RTC endpoints.
// The rejection travels as the same small `HttpFailure` the parser uses, so the
// `Result` stays cheap and `prepare` renders it once at the HTTP boundary.
async fn validate_admission(state: &AppState, params: &JoinParams) -> Result<(), HttpFailure> {
    let may_create = state.config.room.auto_create || params.grants.video.room_create;
    if !may_create {
        let exists = match &state.room_control {
            Some(control) => control
                .signal_room_exists(&params.room.name.0)
                .await
                .map_err(|error| HttpFailure {
                    status: StatusCode::INTERNAL_SERVER_ERROR,
                    body: error.message,
                })?,
            None => state.manager.room_exists(&params.room),
        };
        if !exists {
            return Err(HttpFailure {
                status: StatusCode::NOT_FOUND,
                body: "requested room does not exist".into(),
            });
        }
    }
    if state.rtc_node_at_capacity(&params.room.name.0).await {
        return Err(HttpFailure {
            status: StatusCode::SERVICE_UNAVAILABLE,
            body: "node has exceeded its configured limit".into(),
        });
    }
    Ok(())
}

/// `rtcservice.go:803-812` `stampJoinRequestTime`: a new participant records when the server received
/// its join request, and a resume keeps whatever the session it replaces was stamped with.
fn stamp_join_request_time(params: &mut JoinParams, received_ms: i64) {
    if params.reconnect {
        return;
    }
    params.attributes.insert(
        crate::convert::ATTR_RTC_JOIN_REQUEST_TIME.to_string(),
        received_ms.to_string(),
    );
}

/// The profile-size section of Go's `CheckConnectLimits`, run on the pool the RTC owner holds.
fn profile_size_violation(
    limits: &rtc_core::config::Limits,
    params: &JoinParams,
) -> Option<&'static str> {
    // CheckConnectLimits (utils.go:488-492) checks non-`lk.` then `lk.` bytes at connect; the join
    // rejection is log-only, so the message drops Go's runtime `max size N` suffix.
    let (general_size, lk_size) = rtc_core::config::split_attributes_size(
        params
            .attributes
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str())),
    );
    if limits
        .max_metadata_size
        .is_some_and(|max| params.metadata.len() > max)
    {
        Some("metadata size exceeds limits")
    } else if limits.max_attributes_size.is_some_and(|max| general_size > max) {
        Some("attribute size exceeds limits")
    } else if limits.max_lk_attributes_size.is_some_and(|max| lk_size > max) {
        Some("attribute size exceeds limits: lk. attributes")
    } else {
        None
    }
}

/// The selected RTC owner checks profile sizes before it creates or opens
/// the room. A successful HTTP preflight does not reserve an RTC session.
///
/// Go runs `CheckConnectLimits` twice on a join: pre-stamp inside `validateInternal` (`utils.go:436`,
/// which Rust prices in [`prepare`]) and again on the RTC node in `StartSession`
/// (`roommanager.go:322-326`), where `pi.Grants` already carries `lk.rtc.joinRequestTime` because the
/// stamp is applied before node selection (`rtcservice.go:412-413`). This is the second site, so the
/// stamped entry is priced: a token pool that fits `max_lk_attributes_size` alone is refused once the
/// 36-byte stamp pushes it over, and the refusal reaches the client as the closed-source 500
/// ("connection closed by media", `rtcservice.go:821-823`) rather than as the limit text.
pub(crate) fn check_owner_profile_sizes(
    state: &AppState,
    params: &JoinParams,
) -> Result<(), &'static str> {
    let Some(message) = profile_size_violation(&state.config.limits, params) else {
        return Ok(());
    };
    state.manager.record_rtc_init();
    Err(message)
}

struct JoinTimer {
    started: std::time::Instant,
    protocol: Option<i32>,
}

impl JoinTimer {
    fn new(started: std::time::Instant, protocol: i32) -> Self {
        Self {
            started,
            protocol: (0..lk_protocol::CURRENT_PROTOCOL + 32)
                .contains(&protocol)
                .then_some(protocol),
        }
    }

    fn finish(self, manager: &rtc_runtime::RoomManager) {
        manager.record_signal_connected(self.protocol, self.started.elapsed().as_millis() as u64);
    }
}

#[test]
fn join_latency_bounds_client_protocol_labels() {
    let label = |v| JoinTimer::new(std::time::Instant::now(), v).protocol;
    assert_eq!(label(-1), None);
    assert_eq!(label(0), Some(0));
    assert_eq!(label(51), Some(51));
    assert_eq!(label(52), None);
    assert_eq!(label(i32::MAX), None);
}

async fn connect(
    state: AppState,
    remote: SocketAddr,
    parts: axum::http::request::Parts,
    v1: bool,
) -> Response {
    let started_at = std::time::Instant::now();
    let received_ms = rtc_core::util::unix_ms();
    // rtcservice.go serve: non-WebSocket requests get a bare 404 before any
    // token or join parameter is inspected.
    if !is_websocket_upgrade(&parts.headers) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let query = crate::auth::first_query_values(parts.uri.query().unwrap_or_default());
    let (mut params, wire) = match prepare(&state, remote, &parts.headers, &query, v1, false).await {
        Ok(p) => p,
        Err(r) => {
            state
                .manager
                .record_signal_validation_failed(r.status().as_u16() >= 500);
            return r;
        }
    };
    // rtcservice.go:412-413 stamps before node selection and the connect attempts, so the owner that
    // finally creates the participant records the receiving node's request time rather than its own.
    stamp_join_request_time(&mut params, received_ms);
    let client = params.client.clone();
    let timer = JoinTimer::new(started_at, client.protocol);
    let grants = params.grants.clone();
    let started = start::retry_start(state.signal_connect_attempts, |_, budget| {
        start::attempt(&state, params.clone(), &wire, budget)
    })
    .await;
    if started.is_err() {
        state.manager.record_signal_failed();
    }
    let started = match started {
        Ok(started) => started,
        // Upstream never sees the media node's cap verdict as an error: the signal
        // client returns a nil error whatever the node decides
        // (routing/signal.go:154), so a full room reaches this layer as a closed
        // source and renders the same body (rtcservice.go:821-823, SPEC-0079 U2 §6-M).
        Err(start::StartError::Closed)
        | Err(start::StartError::Join(JoinError::MaxParticipants)) => {
            return plain(
                StatusCode::INTERNAL_SERVER_ERROR,
                "connection closed by media",
            );
        }
        Err(start::StartError::Timeout) => {
            return plain(
                StatusCode::INTERNAL_SERVER_ERROR,
                "timed out while waiting for signal response",
            );
        }
        Err(start::StartError::Join(JoinError::RoomNotFound)) => {
            return plain(StatusCode::NOT_FOUND, "requested room does not exist");
        }
        Err(start::StartError::Join(JoinError::Internal(msg))) => {
            return plain(StatusCode::SERVICE_UNAVAILABLE, msg);
        }
        Err(start::StartError::Join(error)) => {
            return plain(StatusCode::INTERNAL_SERVER_ERROR, error.to_string());
        }
    };

    // Gorilla performs its handshake only after the owner returns a response.
    // Axum checks for a key header but does not validate the decoded nonce.
    let ws = match validate_upgrade(parts).await {
        Ok(ws) => ws,
        Err(response) => {
            state.manager.record_signal_upgrade_failed();
            return response;
        }
    };
    // Fixed rtcservice.go installs a transport read cap only when positive.
    // Override Axum's hidden 64MiB message / 16MiB frame defaults explicitly.
    // usize::MAX is checked lazily; this does not reserve that allocation.
    let limit = state
        .config
        .limits
        .signal_message_size_limit
        .unwrap_or(usize::MAX);
    // RFC6455 control frames retain their independent legal 125-byte bound,
    // even when a configured data-message limit is smaller than that.
    let upgrade_manager = state.manager.clone();
    let ws = ws
        .max_message_size(limit)
        .max_frame_size(limit.max(125))
        .on_failed_upgrade(move |_| upgrade_manager.record_signal_upgrade_failed());
    // rtcservice.go enables Gorilla no-context-takeover compression after auth.
    let ws = ws
        .permessage_deflate(true)
        .max_decompressed_message_size(state.config.limits.signal_message_size_limit)
        .livekit_rtc_reserved_bits();

    let (handle, first) = match started {
        None => {
            return ws.on_upgrade(move |socket| send_empty_initial(socket, state.manager.clone(), timer));
        }
        Some(start::Started::Remote(remote, first)) => {
            return ws.on_upgrade(move |socket| {
                remote::run(
                    socket, remote, first, client, state.manager.clone(),
                    state.config.limits.signal_message_size_limit, timer,
                )
            });
        }
        Some(start::Started::Local(handle, first)) => (handle, *first),
        Some(start::Started::StateMismatch) => {
            return ws
                .on_upgrade(move |socket| send_only_leave(socket, client, state.manager.clone(), timer));
        }
    };

    let mut cache = RequestCache::default();
    // Match the one-based tokens assigned by parse_join.
    for (index, req) in wire.tracks.into_iter().enumerate() {
        let token = index as u32 + 1;
        cache.store_with(token, pb::request_response::Request::AddTrack(req));
    }
    let ctx = session::SessionCtx {
        state,
        grants,
        client: handle.client.clone(),
        cache,
    };
    ws.on_upgrade(move |socket| session::run(socket, handle, first, ctx, timer))
}

/// Fixed nonpositive StartSession loop has no initial response or session.
/// Marshal(nil) is one binary empty frame, then observed normal closure. Safely
/// produce those bytes without reproducing Go's nil-source panic or task leak.
async fn send_empty_initial(
    mut socket: axum::extract::ws::WebSocket,
    manager: rtc_runtime::RoomManager,
    timer: JoinTimer,
) {
    if session::send_initial(&manager, &mut socket, Message::Binary(Vec::new().into()))
        .await
        .is_ok()
    {
        timer.finish(&manager);
    }
    if session::send(
        &manager,
        &mut socket,
        Message::Close(Some(CloseFrame {
            code: 1000,
            reason: Utf8Bytes::from_static(""),
        })),
    )
    .await
    .is_ok()
    {
        // A client can acknowledge immediately. Consume that close before
        // dropping the socket, so unread bytes do not reset the connection.
        let _ = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(Ok(message)) = socket.recv().await {
                if matches!(message, Message::Close(_)) {
                    break;
                }
            }
            socket.close().await
        })
        .await;
    }
}

async fn send_only_leave(
    mut socket: axum::extract::ws::WebSocket,
    client: ClientMeta,
    manager: rtc_runtime::RoomManager,
    timer: JoinTimer,
) {
    let mut cache = RequestCache::default();
    let ev = SignalEvent::Leave {
        reason: DisconnectReason::StateMismatch,
        action: LeaveAction::Reconnect,
    };
    if let Some(resp) = encode_signal(ev, &EncodeCtx { client: &client }, &mut cache)
        && session::send_initial(
            &manager,
            &mut socket,
            Message::Binary(resp.encode_to_vec().into()),
        )
        .await
        .is_ok()
    {
        timer.finish(&manager);
    }
    session::finish_socket(
        &mut socket,
        Some(CloseFrame {
            code: 1000,
            reason: Utf8Bytes::from_static(""),
        }),
    )
    .await;
}

#[cfg(test)]
mod signal_http_integration_tests {
    //! HTTP-level integration tests for `/rtc`, `/rtc/validate`, `/rtc/v1`,
    //! `/rtc/v1/validate` exercising the full middleware stack (auth, CORS,
    //! body limit, path normalization, recovery) before signal handling.

    use super::*;
    use axum::body::{Body, to_bytes};
    use axum::extract::ConnectInfo;
    use axum::http::Request;
    use base64::Engine as _;
    use tower::ServiceExt;

    const TEST_REMOTE: &str = "127.0.0.1:50000";

    fn remote_addr() -> ConnectInfo<std::net::SocketAddr> {
        ConnectInfo(TEST_REMOTE.parse().unwrap())
    }

    fn make_join_jwt(room: &str, identity: &str) -> String {
        crate::auth::jwt::tests::make_token(
            r#"{"alg":"HS256"}"#,
            &serde_json::json!({
                "iss": "devkey",
                "sub": identity,
                "exp": 99999999999_u64,
                "video": {
                    "roomJoin": true,
                    "room": room,
                    "canPublish": true,
                    "canSubscribe": true
                }
            })
            .to_string(),
            "secret",
        )
    }

    async fn get_validate(
        state: &AppState,
        uri: &str,
        token: Option<&str>,
    ) -> (StatusCode, String, bool) {
        let mut builder = Request::get(uri).extension(remote_addr());
        if let Some(t) = token {
            builder = builder.header("authorization", format!("Bearer {t}"));
        }
        let resp = crate::http::router(state.clone())
            .oneshot(builder.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = resp.status();
        let cors = resp.headers().get("access-control-allow-origin").is_some();
        let bytes = to_bytes(resp.into_body(), 1 << 20).await.unwrap();
        (status, String::from_utf8_lossy(&bytes).into_owned(), cors)
    }

    #[tokio::test]
    async fn invalid_handshake_counts_only_upgrade_failure_after_start() {
        let (mut state, net) = crate::test_support::state().await;
        state.signal_connect_attempts = 0;
        let token = make_join_jwt("handshake", "alice");
        for (version, key, reason) in [
            ("12", "dGhlIHNhbXBsZSBub25jZQ==", "unsupported version"),
            ("13", "YWJj", "not a websocket handshake"),
            (
                "13",
                "AAAAAAAAAAAAAAAAAAAAAAAA",
                "not a websocket handshake",
            ),
        ] {
            let request = Request::get("/rtc")
                .extension(remote_addr())
                .header("authorization", format!("Bearer {token}"))
                .header("connection", "Upgrade")
                .header("upgrade", "websocket")
                .header("sec-websocket-version", version)
                .header("sec-websocket-key", key)
                .body(Body::empty())
                .unwrap();
            let response = crate::http::router(state.clone())
                .oneshot(request)
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_eq!(response.headers()["sec-websocket-version"], "13");
            let body = to_bytes(response.into_body(), 512).await.unwrap();
            assert!(body.starts_with(format!("Bad Request\nwebsocket: {reason}").as_bytes()));
        }
        for (connection, expected) in [
            (", Upgrade", StatusCode::NOT_FOUND),
            ("Upgrade", StatusCode::METHOD_NOT_ALLOWED),
        ] {
            let request = Request::post("/rtc")
                .extension(remote_addr())
                .header("authorization", format!("Bearer {token}"))
                .header("connection", connection)
                .header("upgrade", "websocket")
                .body(Body::empty())
                .unwrap();
            let response = crate::http::router(state.clone())
                .oneshot(request)
                .await
                .unwrap();
            assert_eq!(response.status(), expected);
        }
        let stats = state.manager.node_stats();
        assert_eq!(stats.participant_signal_upgrade_failed, 4);
        assert_eq!(stats.participant_signal_write_initial_response_failed, 0);
        assert_eq!(stats.participant_signal_failed, 0);
        assert_eq!(stats.lifecycle.participant_signal_connected, 0);
        net.shutdown();
    }

    #[tokio::test]
    async fn signal_join_validation_excludes_preflight_auth_and_non_websocket_requests() {
        let (state, net) = crate::test_support::state().await;
        for uri in ["/rtc/validate", "/rtc/v1/validate"] {
            let jwt = make_join_jwt("", "alice");
            assert_eq!(
                get_validate(&state, uri, Some(&jwt)).await.0,
                StatusCode::BAD_REQUEST
            );
        }
        for (uri, token, websocket, expected) in [
            ("/rtc", "garbage".to_owned(), true, StatusCode::UNAUTHORIZED),
            (
                "/rtc",
                make_join_jwt("", "alice"),
                false,
                StatusCode::NOT_FOUND,
            ),
        ] {
            let mut request = Request::get(uri)
                .extension(remote_addr())
                .header("authorization", format!("Bearer {token}"));
            if websocket {
                request = request
                    .header("connection", "Upgrade")
                    .header("upgrade", "websocket");
            }
            let response = crate::http::router(state.clone())
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), expected);
        }
        let stats = state.manager.node_stats();
        assert_eq!(stats.participant_signal_validation_failed, 0);
        assert_eq!(stats.participant_signal_validation_server_failed, 0);
        assert_eq!(stats.participant_signal_failed, 0);
        assert_eq!(stats.lifecycle.participant_signal_connected, 0);
        for uri in ["/rtc", "/rtc/v1"] {
            let token = make_join_jwt("", "alice");
            let request = Request::get(uri)
                .extension(remote_addr())
                .header("authorization", format!("Bearer {token}"))
                .header("connection", "Upgrade")
                .header("upgrade", "websocket")
                .body(Body::empty())
                .unwrap();
            let response = crate::http::router(state.clone())
                .oneshot(request)
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        }
        let stats = state.manager.node_stats();
        assert_eq!(stats.participant_signal_validation_failed, 2);
        assert_eq!(stats.participant_signal_validation_server_failed, 0);
        assert_eq!(stats.participant_signal_failed, 0);
        assert_eq!(stats.lifecycle.participant_signal_connected, 0);
        state.manager.close_all().await;
        net.shutdown_and_wait().await;
    }

    #[tokio::test]
    async fn signal_join_validation_uses_the_rendered_server_status_only_on_connect() {
        #[derive(Debug)]
        struct FullNode;
        impl crate::routing::NodeStatsProvider for FullNode {
            fn poll_system(&self) -> Result<(), String> {
                Ok(())
            }
            fn sample(&self, started_at: i64, updated_at: i64) -> Result<pb::NodeStats, String> {
                Ok(pb::NodeStats {
                    started_at,
                    updated_at,
                    num_tracks_in: 1,
                    ..Default::default()
                })
            }
        }
        let (mut state, net) = crate::test_support::state().await;
        let now = rtc_core::util::unix_s();
        let node = std::sync::Arc::new(
            crate::routing::LocalNode::serving(
                "ND_signal_join".into(),
                "127.0.0.1".into(),
                String::new(),
                1,
                now,
            )
            .unwrap(),
        );
        node.set_stats_provider(std::sync::Arc::new(FullNode));
        assert!(node.update_stats(now));
        state.enable_node(node);
        state
            .enable_local_allocation_selector(crate::room_control::selector::Config {
                kind: "any".into(),
                sort_by: "random".into(),
                algorithm: "random".into(),
                cpu_limit: 0.,
                sysload_limit: 0.,
                region: String::new(),
                regions: vec![],
                track_limit: 1,
                bytes_limit: 0.,
            })
            .unwrap();
        let token = make_join_jwt("signal_join", "alice");
        assert_eq!(
            get_validate(&state, "/rtc/validate", Some(&token)).await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            state
                .manager
                .node_stats()
                .participant_signal_validation_server_failed,
            0
        );
        let request = Request::get("/rtc")
            .extension(remote_addr())
            .header("authorization", format!("Bearer {token}"))
            .header("connection", "Upgrade")
            .header("upgrade", "websocket")
            .body(Body::empty())
            .unwrap();
        let response = crate::http::router(state.clone())
            .oneshot(request)
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let stats = state.manager.node_stats();
        assert_eq!(stats.participant_signal_validation_server_failed, 1);
        assert_eq!(stats.participant_signal_validation_failed, 0);
        assert_eq!(stats.participant_signal_failed, 0);
        assert_eq!(stats.lifecycle.participant_signal_connected, 0);
        state.manager.close_all().await;
        net.shutdown_and_wait().await;
    }

    #[tokio::test]
    async fn signal_join_terminal_start_failure_counts_once_after_three_attempts() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        async fn headers(address: SocketAddr, token: &str) -> (tokio::net::TcpStream, u16, String) {
            let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
            stream.write_all(format!("GET /rtc?protocol=15 HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {token}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n").as_bytes()).await.unwrap();
            let mut bytes = Vec::new();
            tokio::time::timeout(Duration::from_secs(5), async {
                while !bytes.ends_with(b"\r\n\r\n") {
                    bytes.push(stream.read_u8().await.unwrap());
                }
            })
            .await
            .unwrap();
            let text = String::from_utf8(bytes).unwrap();
            let code = text.split_whitespace().nth(1).unwrap().parse().unwrap();
            let length = text
                .lines()
                .find(|line| line.to_ascii_lowercase().starts_with("content-length:"))
                .map(|line| {
                    line.split_once(':')
                        .unwrap()
                        .1
                        .trim()
                        .parse::<usize>()
                        .unwrap()
                })
                .unwrap_or(0);
            let mut body = vec![0; length];
            if length > 0 {
                tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut body))
                    .await
                    .unwrap()
                    .unwrap();
            }
            (stream, code, String::from_utf8(body).unwrap())
        }
        let (_, net) = crate::test_support::state().await;
        let mut config = crate::test_support::config();
        config.room.max_participants = 1;
        let state = crate::state::CompatServices::new(std::sync::Arc::new(config))
            .with_signal_connect_attempts(3)
            .assemble(net.clone(), std::sync::Arc::new(rtc_core::events::NullSink));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = crate::http::router(state.clone());
        let (shutdown, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        });
        let (first, status, first_body) =
            headers(address, &make_join_jwt("signal_join", "first")).await;
        assert_eq!(status, 101);
        assert_eq!(first_body, "", "an accepted upgrade carries no body");
        tokio::time::timeout(Duration::from_secs(3), async {
            while state
                .manager
                .node_stats()
                .lifecycle
                .participant_signal_connected
                != 1
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let (second, status, second_body) =
            headers(address, &make_join_jwt("signal_join", "second")).await;
        assert_eq!(status, 500);
        // rtcservice.go:821-823 answers a media-node refusal with this exact 26-byte
        // body; the room-cap reason stays inside the join error, never on the wire.
        assert_eq!(
            second_body, "connection closed by media",
            "the refused join must carry upstream's exact bytes"
        );
        let stats = state.manager.node_stats();
        assert_eq!(stats.participant_signal_failed, 1);
        assert_eq!(stats.lifecycle.participant_signal_connected, 1);
        assert_eq!(stats.join_latency[&Some(15)].count, 1);
        assert_eq!(stats.lifecycle.participant_rtc_init, 4);
        assert_eq!(stats.participant_signal_validation_failed, 0);
        assert_eq!(stats.participant_signal_validation_server_failed, 0);
        // Each of the three MaxParticipants rejections keeps the two-producer
        // cancellation (Close(JoinFailed) + StartSession cancel), so the process
        // scalar is 3 x 2. The labelled map must decompose that same total under the
        // UNKNOWN SDK (no client info on a bare /rtc GET) and the non-warp default.
        let canceled_labels = &stats.lifecycle.rtc_labels.canceled;
        assert_eq!(stats.lifecycle.participant_rtc_canceled, 6);
        assert_eq!(
            canceled_labels.values().sum::<u64>(),
            stats.lifecycle.participant_rtc_canceled,
            "labelled cancellations sum to the scalar"
        );
        assert_eq!(
            canceled_labels
                .get(&(rtc_core::session::SdkKind::Unknown, false))
                .copied(),
            Some(6),
            "capacity cancellations land on the UNKNOWN/non-warp child"
        );
        assert_eq!(
            stats
                .lifecycle
                .rtc_labels
                .connected
                .values()
                .sum::<u64>(),
            stats.lifecycle.participant_rtc_connected,
            "the connected map mirrors its scalar"
        );
        assert!(
            stats.lifecycle.rtc_labels.success.is_empty(),
            "a participant that never reaches ICE-connected produces no success"
        );
        drop(first);
        drop(second);
        state.manager.close_all().await;
        let _ = shutdown.send(());
        server.await.unwrap();
        net.shutdown_and_wait().await;
        assert_eq!(state.manager.node_stats().participant_signal_failed, 1);
        assert_eq!(
            state
                .manager
                .node_stats()
                .lifecycle
                .participant_signal_connected,
            1
        );
    }

    async fn get_rtc_no_ws(state: &AppState, uri: &str) -> StatusCode {
        let resp = crate::http::router(state.clone())
            .oneshot(
                Request::get(uri)
                    .extension(remote_addr())
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        resp.status()
    }

    #[tokio::test]
    async fn validate_v0_no_auth_returns_401_with_cors() {
        let (state, net) = crate::test_support::state().await;
        let (status, _body, cors) = get_validate(&state, "/rtc/validate?room=r", None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(cors, "validate must include CORS headers");
        state.manager().close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn validate_v0_bad_token_returns_401_with_cors() {
        let (state, net) = crate::test_support::state().await;
        let (status, _body, cors) =
            get_validate(&state, "/rtc/validate?access_token=garbage", None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(cors, "validate must include CORS headers");
        state.manager().close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn validate_v0_no_room_returns_400_with_cors() {
        let (state, net) = crate::test_support::state().await;
        let jwt = make_join_jwt("", "alice");
        let (status, _body, cors) = get_validate(&state, "/rtc/validate", Some(&jwt)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(cors, "validate must include CORS headers");
        state.manager().close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn validate_v0_success_returns_200_with_cors() {
        let (state, net) = crate::test_support::state().await;
        let jwt = make_join_jwt("testroom", "alice");
        let (status, body, cors) =
            get_validate(&state, "/rtc/validate?room=testroom", Some(&jwt)).await;
        assert_eq!(status, StatusCode::OK, "body: {body}");
        assert_eq!(body, "success");
        assert!(cors, "validate must include CORS headers");
        state.manager().close_all().await;
        net.shutdown();
    }

    /// Go runs `CheckConnectLimits` (`utils.go:436`) and the override denial (`:408`/`:417`) before the
    /// room catalog (`:441`), on the merged claims, and without touching any counter. The same token is
    /// therefore answered identically on all four RTC surfaces, and a legal token still reaches admission.
    #[tokio::test]
    async fn connect_gate_precedes_admission_on_every_rtc_surface_without_side_effects() {
        let mut config = crate::test_support::config();
        config.limits.max_participant_name_length = 4;
        config.limits.max_metadata_size = Some(8);
        config.room.auto_create = false;
        let (state, net) = crate::test_support::state_with_config(config).await;
        let jwt = |update_granted: bool| {
            crate::auth::jwt::tests::make_token(
                r#"{"alg":"HS256"}"#,
                &serde_json::json!({
                    "iss": "devkey", "sub": "alice", "exp": 99999999999_u64,
                    "video": {"roomJoin": true, "room": "gate-room", "canPublish": true,
                              "canSubscribe": true, "canUpdateOwnMetadata": update_granted},
                    "name": "display-name"
                })
                .to_string(),
                "secret",
            )
        };
        let join_request = |metadata: &str| {
            base64::engine::general_purpose::URL_SAFE.encode(
                pb::WrappedJoinRequest {
                    compression: 0,
                    join_request: pb::JoinRequest {
                        metadata: metadata.into(),
                        client_info: Some(pb::ClientInfo {
                            protocol: 16,
                            ..Default::default()
                        }),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                }
                .encode_to_vec(),
            )
        };
        let ask = |uri: String, token: String, websocket: bool| {
            let state = state.clone();
            async move {
                let mut builder = Request::get(&uri)
                    .extension(remote_addr())
                    .header("authorization", format!("Bearer {token}"));
                if websocket {
                    builder = builder
                        .header("connection", "Upgrade")
                        .header("upgrade", "websocket");
                }
                let response = crate::http::router(state)
                    .oneshot(builder.body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                let status = response.status();
                let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
                (status, String::from_utf8_lossy(&body).into_owned())
            }
        };
        // v0 carries its override in the query, v1 in the join request. The oversized name answers 400
        // even though `gate-room` does not exist, which is the catalog being reached second.
        let b64 = |s: String| base64::engine::general_purpose::URL_SAFE.encode(s);
        let surfaces = |metadata: &str| {
            let jr = join_request(metadata);
            [
                (
                    format!(
                        "/rtc/validate?protocol=16&attributes={}",
                        b64(r#"{"k":"v"}"#.into())
                    ),
                    false,
                ),
                (
                    format!("/rtc/v1/validate?protocol=16&join_request={jr}"),
                    false,
                ),
                (
                    format!("/rtc?protocol=16&attributes={}", b64(r#"{"k":"v"}"#.into())),
                    true,
                ),
                (format!("/rtc/v1?protocol=16&join_request={jr}"), true),
            ]
        };
        // Go gates on `len(params.metadata) != 0` (`utils.go:406`), so an empty payload is no override at
        // all and the name clause answers instead. The payload has to be present and legal-sized.
        for (uri, websocket) in surfaces("m") {
            let (status, body) = ask(uri.clone(), jwt(true), websocket).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
            assert_eq!(body, "name length exceeds limits: max length 4", "{uri}");
            // The override denial (`utils.go:408`) outranks the gate: without
            // `canUpdateOwnMetadata`, the same request answers 401 instead of measuring the name.
            let (status, body) = ask(uri.clone(), jwt(false), websocket).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri}: {body}");
            assert_eq!(body, "no permissions to access the room", "{uri}");
        }
        // A name-sized claim would be answered by C3 first (`utils.go:482`), so isolating the merged
        // metadata needs a legal name: the claim metadata is empty, the join request carries 16 bytes
        // against a cap of 8, and `canUpdateOwnMetadata` lets it merge (`:411`).
        let legal = crate::auth::jwt::tests::make_token(
            r#"{"alg":"HS256"}"#,
            &serde_json::json!({
                "iss": "devkey", "sub": "alice", "exp": 99999999999_u64,
                "video": {"roomJoin": true, "room": "gate-room", "canPublish": true,
                          "canSubscribe": true, "canUpdateOwnMetadata": true},
                "name": "ok"
            })
            .to_string(),
            "secret",
        );
        let v1 = format!(
            "/rtc/v1/validate?protocol=16&join_request={}",
            join_request(&"m".repeat(16))
        );
        let (status, body) = ask(v1, legal.clone(), false).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body, "metadata size exceeds limits: max size 8");
        // A legal request is unaffected by the gate and still reaches admission, which 404s the absent
        // room because `auto_create` is off.
        let (status, body) = ask("/rtc/validate?protocol=16".into(), legal, false).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert_eq!(body, "requested room does not exist");
        let stats = state.manager.node_stats();
        assert_eq!(
            stats.lifecycle.participant_rtc_init, 0,
            "a refusal is not an init"
        );
        assert_eq!(stats.lifecycle.participant_signal_connected, 0);
        assert!(!state.manager.room_exists(&state.room_key("gate-room")));
        state.manager().close_all().await;
        net.shutdown();
    }

    /// Go retired the legacy `publish=<suffix>` join by refusing it (`utils.go:432-433`) at the shared
    /// preflight, ahead of `CheckConnectLimits` (:436), the room catalog (:441) and node capacity (:453).
    /// Every row below is therefore built to also offend C1 and to name an absent room: a missing clause
    /// leaks a later answer instead of hiding behind an accept.
    #[tokio::test]
    async fn retired_publish_suffix_is_refused_before_every_later_clause_on_all_surfaces() {
        const RETIREMENT: &str = "publish identity suffix is no longer supported";
        let mut config = crate::test_support::config();
        config.limits.max_participant_identity_length = 4;
        config.room.auto_create = false;
        let (state, net) = crate::test_support::state_with_config(config).await;
        let jwt = |identity: &str, can_publish: bool, update_granted: bool| {
            crate::auth::jwt::tests::make_token(
                r#"{"alg":"HS256"}"#,
                &serde_json::json!({
                    "iss": "devkey", "sub": identity, "exp": 99999999999_u64,
                    "video": {"roomJoin": true, "room": "pub-room", "canPublish": can_publish,
                              "canSubscribe": true, "canUpdateOwnMetadata": update_granted},
                    "name": "ok"
                })
                .to_string(),
                "secret",
            )
        };
        let wrapped = base64::engine::general_purpose::URL_SAFE.encode(
            pb::WrappedJoinRequest {
                compression: 0,
                join_request: pb::JoinRequest {
                    client_info: Some(pb::ClientInfo {
                        protocol: 16,
                        ..Default::default()
                    }),
                    ..Default::default()
                }
                .encode_to_vec(),
            }
            .encode_to_vec(),
        );
        let attrs = base64::engine::general_purpose::URL_SAFE.encode(r#"{"k":"v"}"#);
        let identity_over_c1 = "participant identity length exceeds limits: max length 4";
        let ask = |uri: String, token: String, websocket: bool| {
            let state = state.clone();
            async move {
                let mut builder = Request::get(&uri)
                    .extension(remote_addr())
                    .header("authorization", format!("Bearer {token}"));
                if websocket {
                    builder = builder
                        .header("connection", "Upgrade")
                        .header("upgrade", "websocket");
                }
                let response = crate::http::router(state)
                    .oneshot(builder.body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                let status = response.status();
                let content_type = response
                    .headers()
                    .get(header::CONTENT_TYPE)
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_string);
                let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
                (
                    status,
                    String::from_utf8_lossy(&body).into_owned(),
                    content_type,
                )
            }
        };

        let granted = jwt("retired", true, true);
        // The clause wins over C1, the catalog and (on the WS legs) the whole upgrade, on both v0 faces.
        for (uri, websocket) in [
            ("/rtc/validate?protocol=16&publish=x".to_string(), false),
            ("/rtc?protocol=16&publish=a%23b".to_string(), true),
            (
                "/rtc/validate?protocol=16&publish=x&publish=".to_string(),
                false,
            ),
            ("/rtc?protocol=16&bad;seg=1&publish=%20".to_string(), true),
        ] {
            let (status, body, content_type) = ask(uri.clone(), granted.clone(), websocket).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
            assert_eq!(body, RETIREMENT, "{uri}");
            assert_eq!(
                body.len(),
                46,
                "{uri}: Go's refusal is 46 bytes, not a prefix of it"
            );
            assert_eq!(
                content_type.as_deref(),
                Some("text/plain; charset=utf-8"),
                "{uri}"
            );
        }
        // An empty or absent suffix is not a suffix, so C1 answers again: the clause did not mask it.
        // Go reads `publish` only while `join_request` is empty, so a decodable one suppresses it too.
        for (uri, websocket) in [
            ("/rtc/validate?protocol=16&publish=".to_string(), false),
            ("/rtc/validate?protocol=16".to_string(), false),
            (
                "/rtc/validate?protocol=16&publish=&publish=x".to_string(),
                false,
            ),
            ("/rtc?protocol=16&publish=".to_string(), true),
            (
                format!("/rtc/validate?protocol=16&join_request={wrapped}&publish=x"),
                false,
            ),
            (
                format!("/rtc/v1/validate?protocol=16&join_request={wrapped}&publish=x"),
                false,
            ),
            (
                format!("/rtc/v1?protocol=16&join_request={wrapped}&publish=x"),
                true,
            ),
        ] {
            let (status, body, _) = ask(uri.clone(), granted.clone(), websocket).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
            assert_eq!(body, identity_over_c1, "{uri}");
        }
        // v1 keeps its own requiredness ahead of the clause (`rtcservice.go:164` before `utils.go:432`),
        // including for the empty `join_request` that the v0 read site treats as absent.
        for (uri, websocket) in [
            ("/rtc/v1/validate?protocol=16&publish=x".to_string(), false),
            ("/rtc/v1?protocol=16&publish=x".to_string(), true),
            (
                "/rtc/v1/validate?protocol=16&join_request=&publish=x".to_string(),
                false,
            ),
        ] {
            let (status, body, _) = ask(uri.clone(), granted.clone(), websocket).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
            assert_eq!(body, "join_request is required", "{uri}");
        }
        // Ordering ahead of the clause is unchanged: the emptiness 400s (`utils.go:387`) and the override
        // denial (`:408`/`:417`) still answer, while the retired `canPublish` 401 that lived inside the
        // deleted rewrite is gone — Go refuses the suffix on its own text (§6.5).
        let (status, body, _) = ask(
            "/rtc/validate?protocol=16&publish=x".into(),
            jwt("", true, true),
            false,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body, "identity cannot be empty");
        let (status, body, _) = ask(
            format!("/rtc/validate?protocol=16&attributes={attrs}&publish=x"),
            jwt("retired", true, false),
            false,
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
        assert_eq!(body, "no permissions to access the room");
        let (status, body, _) = ask(
            format!("/rtc?protocol=16&publish=x&attributes={attrs}"),
            jwt("retired", false, true),
            true,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body, RETIREMENT);

        let stats = state.manager.node_stats();
        assert_eq!(
            stats.lifecycle.participant_rtc_init, 0,
            "a refusal is not an init"
        );
        assert_eq!(stats.lifecycle.participant_signal_connected, 0);
        assert!(!state.manager.room_exists(&state.room_key("pub-room")));
        state.manager().close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn validate_v1_no_auth_returns_401_with_cors() {
        let (state, net) = crate::test_support::state().await;
        let (status, _body, cors) = get_validate(&state, "/rtc/v1/validate", None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(cors, "v1 validate must include CORS headers");
        state.manager().close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn validate_v1_missing_join_request_returns_400_with_cors() {
        let (state, net) = crate::test_support::state().await;
        let jwt = make_join_jwt("testroom", "alice");
        let (status, _body, cors) = get_validate(&state, "/rtc/v1/validate", Some(&jwt)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(cors, "v1 validate must include CORS headers");
        state.manager().close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn rtc_v0_without_websocket_upgrade_returns_404() {
        let (state, net) = crate::test_support::state().await;
        let status = get_rtc_no_ws(&state, "/rtc?room=r").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        state.manager().close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn rtc_v1_without_websocket_upgrade_returns_404() {
        let (state, net) = crate::test_support::state().await;
        let status = get_rtc_no_ws(&state, "/rtc/v1").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        state.manager().close_all().await;
        net.shutdown();
    }

    async fn method_response(state: &AppState, method: &str, uri: &str) -> (StatusCode, bool) {
        let resp = crate::http::router(state.clone())
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .extension(remote_addr())
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status();
        let cors = resp.headers().get("access-control-allow-origin").is_some();
        (status, cors)
    }

    /// rtcservice.go SetupRoutes uses mux.HandleFunc (ANY method). GET-only
    /// routing would 405 on these; connect must answer non-WebSocket with a bare
    /// 404 and validate must run its auth gate (401 + CORS) for every method.
    #[tokio::test]
    async fn rtc_routes_accept_any_http_method_like_go_mux() {
        let (state, net) = crate::test_support::state().await;
        for method in ["POST", "PUT", "DELETE", "OPTIONS", "PATCH"] {
            for uri in ["/rtc?room=r", "/rtc/v1?room=r"] {
                let (status, _cors) = method_response(&state, method, uri).await;
                assert_eq!(
                    status,
                    StatusCode::NOT_FOUND,
                    "{method} {uri} must 404 (non-WS)"
                );
            }
            for uri in ["/rtc/validate?room=r", "/rtc/v1/validate?room=r"] {
                let (status, cors) = method_response(&state, method, uri).await;
                assert_eq!(
                    status,
                    StatusCode::UNAUTHORIZED,
                    "{method} {uri} must run auth (401)"
                );
                assert!(cors, "{method} {uri} validate must include CORS");
            }
        }
        state.manager().close_all().await;
        net.shutdown();
    }
}

#[cfg(test)]
mod binary_join_cache_regressions {
    use super::*;
    use base64::Engine as _;
    #[test]
    fn initial_add_track_echo_cache_uses_same_compatible_decode_as_join() {
        let mut inner = pb::JoinRequest {
            add_track_requests: vec![pb::AddTrackRequest {
                cid: "cid-kept".into(),
                name: "camera".into(),
                ..Default::default()
            }],
            ..Default::default()
        }
        .encode_to_vec();
        inner.extend([0x18, 7]);
        let gzip = |bytes: &[u8]| {
            use std::io::Write;
            let mut writer = flate2::write::GzEncoder::new(Vec::new(), Default::default());
            writer.write_all(bytes).unwrap();
            writer.finish().unwrap()
        };
        let mut outer = pb::WrappedJoinRequest {
            compression: pb::wrapped_join_request::Compression::Gzip as i32,
            join_request: [gzip(&inner[..1]), gzip(&inner[1..])].concat(),
            ..Default::default()
        }
        .encode_to_vec();
        outer.extend([0x10, 7]);
        let query = HashMap::from([(
            "join_request".into(),
            base64::engine::general_purpose::URL_SAFE.encode(outer),
        )]);
        let mut grants = rtc_core::permission::Grants::default();
        grants.identity = "publisher".into();
        grants.video.room_join = true;
        grants.video.room = "test".into();
        let parse = |q| parse_join(Some(grants.clone()), q, &HeaderMap::new(), None, true, false);
        let parsed = parse(&query).unwrap();
        assert_eq!(parsed.wire.subscribe_data, Some(false));
        let tracks = parsed.wire.tracks;
        assert_eq!(tracks.len(), 1);
        assert_eq!(parsed.params.add_tracks[0].token, 1);
        assert_eq!(tracks[0].cid, "cid-kept");
        assert_eq!(tracks[0].name, "camera");
        let invalid = HashMap::from([(
            "join_request".into(),
            base64::engine::general_purpose::URL_SAFE.encode([0x12, 2, 1]),
        )]);
        assert!(parse(&invalid).is_err());
    }
}

#[cfg(test)]
mod rtc_capacity_tests;

#[cfg(test)]
mod uaparse_tests;

#[cfg(test)]
#[path = "nonpositive_attempt_tests.rs"]
mod nonpositive_attempt_tests;

#[cfg(test)]
#[path = "negotiated_dynacast_wire_tests.rs"]
mod negotiated_dynacast_wire_tests;

#[cfg(test)]
mod join_stamp_tests {
    use super::*;
    use crate::convert::ATTR_RTC_JOIN_REQUEST_TIME;
    use rtc_core::permission::{Grants, VideoGrant};

    fn join(reconnect: bool) -> JoinParams {
        let grants = Grants {
            identity: "p".into(),
            attributes: std::collections::BTreeMap::from([(
                "lk.k".to_string(),
                "v".repeat(30),
            )]),
            video: VideoGrant {
                room: "r".into(),
                room_join: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let mut params = params::parse_join(
            Some(grants),
            &HashMap::from([("room".to_string(), "r".to_string())]),
            &HeaderMap::new(),
            None,
            false,
            false,
        )
        .expect("the parser consults no limit")
        .finish()
        .expect("no override to authorize");
        params.reconnect = reconnect;
        params
    }

    /// `rtcservice.go:803-812` writes a 13-digit epoch for a new participant and leaves a resume alone,
    /// so the value survives the hop to the owner inside the claims pool.
    #[test]
    fn only_a_new_join_records_its_request_time() {
        let mut fresh = join(false);
        stamp_join_request_time(&mut fresh, rtc_core::util::unix_ms());
        let stamped = fresh.attributes.get(ATTR_RTC_JOIN_REQUEST_TIME).unwrap();
        assert_eq!(stamped.len(), 13, "unix milliseconds: {stamped}");
        let skew = rtc_core::util::unix_ms() - stamped.parse::<i64>().unwrap();
        assert!(skew.abs() < 5_000, "stamped {stamped}, now-based skew {skew}");

        let mut resume = join(true);
        resume.attributes.insert(
            ATTR_RTC_JOIN_REQUEST_TIME.to_string(),
            "1700000000123".to_string(),
        );
        stamp_join_request_time(&mut resume, rtc_core::util::unix_ms());
        assert_eq!(
            resume.attributes[ATTR_RTC_JOIN_REQUEST_TIME], "1700000000123",
            "a resume keeps the time its session was admitted with"
        );
    }

    /// Go runs `CheckConnectLimits` on both sides of the join stamp: pre-stamp in `validateInternal`
    /// (`utils.go:436`) and again in `StartSession` (`roommanager.go:324`) on the stamped grants. The cap
    /// that binds is therefore the stamped pool, measured against Go v1.14.1 as
    /// `len(AttrRTCJoinRequestTime) + 13 + 10` (`test/singlenode_test.go:602-638`): a token pool with ten
    /// bytes to spare is admitted by the first site and refused by the second.
    #[test]
    fn the_join_is_priced_on_both_sides_of_the_stamp() {
        let limits = rtc_core::config::Limits {
            max_lk_attributes_size: Some("lk.rtc.joinRequestTime".len() + 13 + 10),
            ..Default::default()
        };
        let plain = join(false);
        let mut stamped = join(false);
        stamp_join_request_time(&mut stamped, rtc_core::util::unix_ms());
        assert!(stamped.attributes.contains_key(ATTR_RTC_JOIN_REQUEST_TIME));
        assert_eq!(
            rtc_core::config::split_attributes_size(
                plain
                    .attributes
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_str())),
            ),
            (0, "lk.k".len() + 30),
            "the pool the request carried fits the cap by ten bytes"
        );
        crate::whip::http_policy::connect_limits(&plain, &limits).expect("the pre-stamp site admits");
        assert_eq!(
            profile_size_violation(&limits, &stamped),
            Some("attribute size exceeds limits: lk. attributes"),
            "the owner site prices the stamped pool, which is what Go's `StartSession` sees"
        );
    }
}
