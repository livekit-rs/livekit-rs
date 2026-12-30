//! Native WHIP transport adapter. Fixed source: whipservice.go and
//! roommanager_service.go at v1.13.10, Apache-2.0. Real RTC owns every response.
mod client_info;
pub mod cluster;
mod fragment;
#[cfg(test)]
mod http_envelope_oracle_tests;
pub(crate) mod http_policy;
mod notify;
mod offer;
#[cfg(test)]
mod oracle_tests;
mod runtime;
mod sdp_syntax;
#[cfg(test)]
mod track_oracle_tests;
use crate::{auth::RequestAuth, state::AppState, workers::retry::RpcPolicy};
use axum::{
    Router,
    body::Body,
    extract::{Path, Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    response::Response,
    routing::any,
};
use futures_util::StreamExt;
use rtc_core::{
    ids::{Identity, ParticipantSid, RoomKey},
    permission::{Grants, RoomConfig},
    session::{ClientMeta, JoinParams, NamedSubscription},
};
use runtime::{Failure, WhipSessions};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;
/// One service owns all HTTP session lifetimes, with no AppState/RoomManager cycle.
pub struct WhipService {
    sessions: WhipSessions,
    policy: RpcPolicy,
    notifiers: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}
impl WhipService {
    pub fn new(manager: rtc_runtime::RoomManager, policy: RpcPolicy) -> Arc<Self> {
        Arc::new(Self {
            sessions: WhipSessions::new(manager),
            policy,
            notifiers: Mutex::new(Vec::new()),
        })
    }
    fn deadline(&self) -> Instant {
        let duration = self
            .policy
            .timeout
            .nonnegative_to_std()
            .filter(|v| !v.is_zero())
            .unwrap_or(Duration::from_secs(3));
        Instant::now()
            .checked_add(duration)
            .unwrap_or_else(Instant::now)
    }
    /// Root closes real rooms first; completion watches then finish true Closed RPCs.
    pub async fn shutdown(&self) {
        self.sessions.shutdown().await;
        for task in self.notifiers.lock().await.drain(..) {
            let _ = task.await;
        }
    }
    async fn notify(
        &self,
        state: &AppState,
        room: RoomKey,
        identity: Identity,
        sid: ParticipantSid,
    ) {
        let done = self.sessions.done(&sid).await;
        let client = state
            .worker_services
            .as_ref()
            .map(|w| w.ingress_notify_client());
        let task = tokio::spawn(notify::run(
            state.manager.clone(),
            room,
            identity,
            sid,
            client,
            done,
        ));
        let mut tasks = self.notifiers.lock().await;
        tasks.retain(|task| !task.is_finished());
        tasks.push(task);
    }
}
pub fn routes(state: AppState) -> Router {
    Router::new()
        .route("/whip/v1", any(root))
        .route("/whip/v1/{participant_id}", any(participant))
        .with_state(state)
}
fn response(status: StatusCode, content_type: Option<&str>, body: impl Into<Body>) -> Response {
    let mut response = Response::new(body.into());
    *response.status_mut() = status;
    if let Some(value) = content_type {
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_str(value).expect("static content-type"),
        );
    }
    response
}
fn error(status: StatusCode, content_type: Option<&str>, message: impl AsRef<str>) -> Response {
    // Go json.Encoder newline + HTML escaping. This is the WHIP error envelope,
    // independent of the Twirp public API JSON codec.
    let quoted = serde_json::to_string(message.as_ref())
        .expect("string JSON")
        .replace('&', "\\u0026")
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029");
    response(
        status,
        content_type.or(Some("text/plain; charset=utf-8")),
        format!("{{\"error\":{quoted}}}\n"),
    )
}
fn policy_error(value: http_policy::Failure, content: Option<&str>) -> Response {
    error(value.status, content, value.message)
}
fn principal<'a>(
    state: &AppState,
    request: &'a Request,
    create: bool,
) -> Result<&'a Grants, http_policy::Failure> {
    let auth = request.extensions().get::<RequestAuth>();
    let verified = auth.and_then(|a| a.0.as_deref());
    http_policy::principal(
        verified.map(|v| &v.grants),
        verified.is_some_and(|v| v.extra.has_video),
        create,
        &state.config.limits,
    )?;
    Ok(&verified.expect("principal validated").grants)
}
async fn read_body(request: Request, label: &str) -> Result<Vec<u8>, http_policy::Failure> {
    let mut stream = request.into_body().into_data_stream();
    let mut bytes = Vec::new();
    while let Some(next) = stream.next().await {
        let chunk = next.map_err(|e| {
            if let Some(limit) = crate::http::api_body_limit(&e) {
                http_policy::Failure {
                    status: StatusCode::PAYLOAD_TOO_LARGE,
                    message: format!("request body exceeds {limit} bytes"),
                }
            } else {
                http_policy::Failure {
                    status: StatusCode::BAD_REQUEST,
                    message: format!("body does not have SDP {label}: {e}"),
                }
            }
        })?;
        if chunk.len() > http_policy::BODY_LIMIT - bytes.len() {
            return Err(http_policy::Failure {
                status: StatusCode::PAYLOAD_TOO_LARGE,
                message: format!("request body exceeds {} bytes", http_policy::BODY_LIMIT),
            });
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}
async fn root(State(state): State<AppState>, request: Request) -> Response {
    match *request.method() {
        Method::GET | Method::HEAD => response(StatusCode::NO_CONTENT, None, Body::empty()),
        Method::OPTIONS => {
            let mut r = response(StatusCode::OK, None, Body::empty());
            for (name, value) in [
                ("access-control-allow-origin", "*"),
                ("access-control-allow-headers", "*"),
                (
                    "access-control-allow-methods",
                    "PATCH, OPTIONS, GET, POST, DELETE",
                ),
                ("access-control-expose-headers", "*"),
            ] {
                r.headers_mut()
                    .insert(name, HeaderValue::from_static(value));
            }
            r
        }
        Method::POST => create(state, request).await,
        _ => crate::http::not_found().await,
    }
}
async fn participant(
    State(state): State<AppState>,
    Path(id): Path<String>,
    request: Request,
) -> Response {
    let sid = ParticipantSid(id);
    match *request.method() {
        Method::GET | Method::HEAD => response(StatusCode::NO_CONTENT, None, Body::empty()),
        Method::PATCH => patch(state, request, sid).await,
        Method::DELETE => delete(state, request, sid).await,
        _ => crate::http::not_found().await,
    }
}
fn client(query: Option<&str>, headers: &HeaderMap) -> ClientMeta {
    let param =
        |name: &str| crate::auth::query_param(query.unwrap_or_default(), name).unwrap_or_default();
    let mut client = ClientMeta {
        sdk: crate::convert::sdk_from_query(&param("sdk")),
        version: param("version"),
        client_protocol: param("client_protocol").parse().unwrap_or(0),
        protocol: param("protocol").parse().unwrap_or(0),
        os: param("os"),
        os_version: param("os_version"),
        device_model: param("device_model"),
        browser: param("browser"),
        browser_version: param("browser_version"),
        network: param("network"),
        ..Default::default()
    };
    if client.protocol == 0 {
        client.protocol = lk_protocol::CURRENT_PROTOCOL;
    }
    crate::signal::params::augment_client_info(&mut client, headers, None);
    client
}
fn merge_preset(mut value: RoomConfig, preset: &RoomConfig) -> RoomConfig {
    value.inherit(preset);
    value
}

fn prepare_owner(state: &AppState, grants: &mut Grants) -> Result<(), Failure> {
    let room = state.room_key(&grants.video.room);
    if state
        .config
        .limits
        .max_metadata_size
        .is_some_and(|max| grants.metadata.len() > max)
    {
        state.manager.record_rtc_init();
        return Err(Failure::Internal("metadata size exceeds limits".into()));
    }
    // The node-side copy of `CheckConnectLimits` (utils.go:485-492), which upstream re-runs inside
    // StartSession (`roommanager.go:323`) after `IncrementParticipantRtcInit`, so this failure is
    // counted and stays 503 on the owner side. WHIP's own oversized token is answered earlier and
    // uncounted by `http_policy::metadata`/`http_policy::attributes`; the owner path keeps this as its
    // own trust boundary, as upstream does.
    let (general_size, lk_size) = rtc_core::config::split_attributes_size(
        grants
            .attributes
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str())),
    );
    if state
        .config
        .limits
        .max_attributes_size
        .is_some_and(|max| general_size > max)
    {
        state.manager.record_rtc_init();
        return Err(Failure::Internal("attribute size exceeds limits".into()));
    }
    if state.config.limits.max_lk_attributes_size.is_some_and(|max| lk_size > max) {
        state.manager.record_rtc_init();
        return Err(Failure::Internal(
            "attribute size exceeds limits: lk. attributes".into(),
        ));
    }
    // Real StartSession checks metadata/attributes before getOrCreateRoom applies the preset.
    if !state.manager.room_exists(&room) && !grants.room_preset.is_empty() {
        let Some(preset) = state.config.room.presets.get(&grants.room_preset) else {
            state.manager.record_rtc_init();
            // WHIP is one-shot signalling, so the resolved warp label is always
            // false (Go `!useOneShotSignallingMode && EnableWarp`); the client has
            // no SDK enum here, matching the upstream `UNKNOWN` label.
            state.manager.record_rtc_canceled(
                1,
                rtc_core::session::SdkKind::Unknown,
                false,
            );
            return Err(Failure::Internal(
                "unknown room configuration in create room request".into(),
            ));
        };
        // A nil preset (`name: ~`) is dereferenced upstream; negroni
        // Recovery turns that handler panic into a bare 500.
        let Some(preset) = preset else {
            state.manager.record_rtc_init();
            return Err(Failure::Internal("nil room configuration".into()));
        };
        grants.room_config = Some(merge_preset(
            grants.room_config.clone().unwrap_or_default(),
            preset,
        ));
    }
    Ok(())
}

async fn create(state: AppState, request: Request) -> Response {
    const CONTENT: &str = "application/sdp";
    if let Err(e) = http_policy::content_type(request.headers(), CONTENT) {
        return policy_error(e, None);
    }
    let mut grants = match principal(&state, &request, true) {
        Ok(g) => g.clone(),
        Err(r) => return policy_error(r, Some(CONTENT)),
    };
    // Upstream runs the whole of `CheckConnectLimits` here (`whipservice.go:138`), before
    // `ValidateCreateRoom` (:142) and before the body is read, so an oversized token answers 400 even
    // for an absent room or a broken SDP. Inside that function the order is identity (`utils.go:476-477`),
    // room name (:479-480) -- both already enforced by `principal` above -- then the participant name
    // (:482-483), the metadata claim (:485-486), the two attribute pools (:488-492) and the token
    // `roomConfig` claim (:495-501, `utils.go:504-528`), which is the order the four calls below keep.
    // Measured on v1.14.1 (name-go1141 legs): every Go rejection row carries `rtc_init` +0 and no
    // participant, so these gates stay uncounted. `prepare_owner` keeps its own copies
    // for the node-side `StartSession` recheck, which runs after the counter and therefore stays 503 there.
    if let Err(e) = http_policy::participant_name(&grants, &state.config.limits) {
        return policy_error(e, Some(CONTENT));
    }
    if let Err(e) = http_policy::metadata(&grants, &state.config.limits) {
        return policy_error(e, Some(CONTENT));
    }
    if let Err(e) = http_policy::attributes(&grants, &state.config.limits) {
        return policy_error(e, Some(CONTENT));
    }
    if let Err(e) = http_policy::room_config(&grants, &state.config.limits) {
        return policy_error(e, Some(CONTENT));
    }
    // `WHIPService.validateCreate` runs `RoomAllocator.ValidateCreateRoom`
    // (`whipservice.go:142-147`, `roomallocator.go:190-199`) before it decodes the client-info header
    // or reads the body, so with `room.auto_create: false` and no `roomCreate` grant a missing room
    // answers 404 whatever the SDP offers. `RedisStore.LoadRoom` maps the absent `rooms` hash entry
    // to `ErrRoomNotFound` (`redisstore.go:175-177`), which the handler turns into that status with
    // the text below (`whipservice.go:143-145`, `errors.go:40`). Same dual authority as the
    // websocket admission check: the durable catalog when one is wired, the local map otherwise.
    let room = state.room_key(&grants.video.room);
    if !state.config.room.auto_create && !grants.video.room_create {
        let exists = match &state.room_control {
            Some(control) => match control.signal_room_exists(&room.name.0).await {
                Ok(exists) => exists,
                Err(err) => {
                    return error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Some(CONTENT),
                        err.message,
                    );
                }
            },
            None => state.manager.room_exists(&room),
        };
        if !exists {
            return error(
                StatusCode::NOT_FOUND,
                Some(CONTENT),
                "requested room does not exist",
            );
        }
    }
    let header = request
        .headers()
        .get("x-livekit-clientinfo")
        .map(|v| v.as_bytes())
        .unwrap_or_default();
    let info = if header.is_empty() {
        client_info::ClientInfo::default()
    } else {
        match client_info::decode(header) {
            Ok(v) => v,
            Err(e) => {
                return error(
                    StatusCode::BAD_REQUEST,
                    Some(CONTENT),
                    format!("malformed json in client info header: {e}"),
                );
            }
        }
    };
    // Fixed source decodes ClientIP but does not forward it in WHIPCreateRequest.
    let _client_ip = info.client_ip;
    let from_ingress = request
        .headers()
        .get("x-livekit-ingress")
        .is_some_and(|v| !v.is_empty());
    let meta = client(request.uri().query(), request.headers());
    let body = match read_body(request, "offer").await {
        Ok(v) => v,
        Err(r) => return policy_error(r, Some(CONTENT)),
    };
    if let Err(e) = http_policy::create_body(&body) {
        return policy_error(e, Some(CONTENT));
    }
    // Source Pion grammar only at HTTP; real RTC semantics are checked later.
    if let Err(e) = sdp_syntax::validate(&body) {
        return error(
            StatusCode::BAD_REQUEST,
            Some(CONTENT),
            format!("malformed SDP offer: {e}"),
        );
    }
    // WHIPService.Create selects a node after validateCreate and before
    // StartSession; local routing still applies the configured node limits.
    if let Err(allocation_error) = state.check_local_room_allocation() {
        return error(
            StatusCode::INTERNAL_SERVER_ERROR,
            Some(CONTENT),
            allocation_error.message,
        );
    }
    let offer = match String::from_utf8(body) {
        Ok(v) => v,
        Err(e) => {
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                Some(CONTENT),
                format!("SDP text cannot be represented by native RTC: {e}"),
            );
        }
    };
    if state.whip_rpc.is_none()
        && let Err(e) = prepare_owner(&state, &mut grants)
    {
        if matches!(&e,Failure::Internal(message) if message=="nil room configuration") {
            return axum::response::IntoResponse::into_response(StatusCode::INTERNAL_SERVER_ERROR);
        }
        return runtime_error(e, CONTENT, true, false);
    }
    let identity = Identity(grants.identity.clone());
    let mut capabilities = crate::profile::capabilities(&meta);
    capabilities.one_shot = true;
    let params = JoinParams {
        room: room.clone(),
        identity: identity.clone(),
        name: grants.name.clone(),
        metadata: grants.metadata.clone(),
        attributes: grants.attributes.clone(),
        capabilities,
        client: meta,
        auto_subscribe: true,
        auto_subscribe_data_track: false,
        adaptive_stream: false,
        single_pc: true,
        disable_ice_lite: true,
        subscriber_allow_pause: None,
        reconnect: false,
        reconnect_reason: 0,
        candidate_protocol: Default::default(),
        last_pong_timestamp: 0,
        participant_sid: None,
        add_tracks: offer::synthesize(&offer),
        publisher_offer: None,
        grants,
    };
    let targets = info
        .subscribed
        .into_iter()
        .flat_map(|(publisher, names)| {
            names.into_iter().map(move |track_name| NamedSubscription {
                publisher: Identity(publisher.clone()),
                track_name,
            })
        })
        .collect();
    let (answer, ice_servers) = if let Some(rpc) = &state.whip_rpc {
        match rpc.create(&params, offer, targets, from_ingress).await {
            Ok(result) => (
                runtime::Answer {
                    sid: ParticipantSid(result.participant_id),
                    sdp: result.answer_sdp,
                    ice_session_id: result.ice_session_id,
                },
                result.ice_servers,
            ),
            Err(error) => {
                let status = if error.application_metadata.contains_key("whip_allocation") {
                    StatusCode::INTERNAL_SERVER_ERROR
                } else {
                    StatusCode::SERVICE_UNAVAILABLE
                };
                return self::error(status, Some(CONTENT), error.message);
            }
        }
    } else {
        let answer = match state
            .whip
            .sessions
            .create(params, offer, targets, state.whip.deadline())
            .await
        {
            Ok(v) => v,
            Err(e) => return runtime_error(e, CONTENT, true, false),
        };
        if from_ingress {
            state
                .whip
                .notify(&state, room.clone(), identity.clone(), answer.sid.clone())
                .await;
        }
        let servers = crate::signal::ice::whip_ice_servers(
            &state,
            &answer.sid,
            room.name.as_str(),
            identity.as_str(),
        );
        (answer, servers)
    };
    let mut r = response(StatusCode::CREATED, Some(CONTENT), answer.sdp);
    insert(
        &mut r,
        header::LOCATION,
        format!("/whip/v1/{}", answer.sid.0),
    );
    insert(&mut r, header::ETAG, answer.ice_session_id);
    {
        for server in ice_servers {
            for url in server.urls {
                let mut value = format!("<{url}>; rel=\"ice-server\"");
                for (name, text) in [
                    ("username", &server.username),
                    ("credential", &server.credential),
                ] {
                    if !text.is_empty() {
                        value.push_str(&format!(
                            "; {name}=\"{}\"",
                            text.replace('\\', "\\\\").replace('"', "\\\"")
                        ));
                    }
                }
                if let Ok(value) = HeaderValue::from_str(&value) {
                    r.headers_mut().append(header::LINK, value);
                }
            }
        }
    }
    r
}
fn insert(response: &mut Response, name: header::HeaderName, value: String) {
    if let Ok(value) = HeaderValue::from_str(&value) {
        response.headers_mut().insert(name, value);
    }
}
async fn patch(state: AppState, request: Request, sid: ParticipantSid) -> Response {
    const CONTENT: &str = "application/trickle-ice-sdpfrag";
    if let Err(e) = http_policy::content_type(request.headers(), CONTENT) {
        return policy_error(e, None);
    }
    let tag = match http_policy::if_match(request.headers()) {
        Ok(v) => v,
        Err(e) => return policy_error(e, Some(CONTENT)),
    };
    // Go adds the sdpfrag Content-type (whipservice.go:434) before If-Match and
    // auth, so every later error — including the 428 — carries it.
    if let Err(r) = principal(&state, &request, false) {
        return policy_error(r, Some(CONTENT));
    }
    let grants = request
        .extensions()
        .get::<RequestAuth>()
        .and_then(|a| a.0.as_deref())
        .expect("principal validated")
        .grants
        .clone();
    if sid.0.is_empty() {
        return error(
            StatusCode::BAD_REQUEST,
            Some(CONTENT),
            "participant ID cannot be empty",
        );
    }
    let body = match read_body(request, "fragment").await {
        Ok(v) => v,
        Err(r) => return policy_error(r, Some(CONTENT)),
    };
    let fragment = String::from_utf8_lossy(&body).into_owned();
    let room = state.room_key(&grants.video.room);
    let identity = Identity(grants.identity);
    if let Some(rpc) = &state.whip_rpc {
        return if tag == "*" {
            match rpc.restart(&room, &identity, &sid, fragment).await {
                Ok(answer) => {
                    let mut r = response(StatusCode::OK, Some(CONTENT), answer.sdp_fragment);
                    insert(&mut r, header::ETAG, answer.ice_session_id);
                    r
                }
                Err(e) => runtime_error(e, CONTENT, false, true),
            }
        } else {
            match rpc.trickle(&room, &identity, &sid, tag, fragment).await {
                Ok(()) => response(StatusCode::NO_CONTENT, Some(CONTENT), Body::empty()),
                Err(e) => runtime_error(e, CONTENT, false, false),
            }
        };
    }
    if tag == "*" {
        match state
            .whip
            .sessions
            .restart(&room, &identity, &sid, fragment, state.whip.deadline())
            .await
        {
            Ok(answer) => {
                match fragment::Document::from_validated(&answer.sdp).extract_fragment() {
                    Ok(fragment) => {
                        let mut r = response(StatusCode::OK, Some(CONTENT), fragment.marshal());
                        insert(&mut r, header::ETAG, answer.ice_session_id);
                        r
                    }
                    Err(e) => error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Some(CONTENT),
                        e.to_string(),
                    ),
                }
            }
            Err(e) => runtime_error(e, CONTENT, false, true),
        }
    } else {
        match state
            .whip
            .sessions
            .trickle(&room, &identity, &sid, tag, fragment, state.whip.deadline())
            .await
        {
            Ok(()) => response(StatusCode::NO_CONTENT, Some(CONTENT), Body::empty()),
            Err(e) => runtime_error(e, CONTENT, false, false),
        }
    }
}
async fn delete(state: AppState, request: Request, sid: ParticipantSid) -> Response {
    // DELETE does not set SDP content-type, unlike PATCH/Create.
    let auth = request
        .extensions()
        .get::<RequestAuth>()
        .and_then(|a| a.0.as_deref());
    if let Err(e) = http_policy::principal(
        auth.map(|a| &a.grants),
        auth.is_some_and(|a| a.extra.has_video),
        false,
        &state.config.limits,
    ) {
        return policy_error(e, None);
    }
    let grants = &auth.expect("principal validated").grants;
    let room = state.room_key(&grants.video.room);
    let identity = Identity(grants.identity.clone());
    let result = if let Some(rpc) = &state.whip_rpc {
        rpc.delete(&room, &identity, &sid).await
    } else {
        state
            .whip
            .sessions
            .delete(&room, &identity, &sid, state.whip.deadline())
            .await
    };
    match result {
        Ok(()) => response(StatusCode::OK, None, Body::empty()),
        Err(Failure::RoomNotFound) => {
            error(StatusCode::NOT_FOUND, None, "requested room does not exist")
        }
        Err(e) => error(StatusCode::NOT_FOUND, None, failure_message(e)),
    }
}
fn failure_message(error: Failure) -> String {
    match error {
        Failure::RoomNotFound => "requested room does not exist".into(),
        Failure::NotFound => "participant does not exist".into(),
        Failure::RoomGone => "participant is closed".into(),
        Failure::IcePatch(message) => message,
        Failure::InvalidFragment => "invalid sdp fragment".into(),
        Failure::MidMismatch => "media mid does not match bundle mid".into(),
        Failure::CredentialMismatch => "ice credential mismatch".into(),
        Failure::IceSessionMismatch { expected, got } => {
            format!("ice session mismatch, expected: {expected}, got: {got}")
        }
        Failure::NoResponse => "no response from servers".into(),
        Failure::Deadline => "request timed out".into(),
        Failure::Internal(message) => message,
        Failure::Remote(error) => error.message,
    }
}
fn runtime_error(cause: Failure, content: &str, create: bool, restart: bool) -> Response {
    let status = if create {
        StatusCode::SERVICE_UNAVAILABLE
    } else {
        match cause {
            Failure::Remote(ref error) if error.code == "not_found" => StatusCode::NOT_FOUND,
            Failure::IceSessionMismatch { .. } if !restart => StatusCode::PRECONDITION_FAILED,
            Failure::Remote(ref error) if !restart && error.code == "failed_precondition" => {
                StatusCode::PRECONDITION_FAILED
            }
            Failure::Remote(ref error)
                if error.code == "invalid_argument"
                    && (error.message == "invalid sdp fragment"
                        || (!restart
                            && matches!(
                                error.message.as_str(),
                                "media mid does not match bundle mid" | "ice credential mismatch"
                            ))) =>
            {
                StatusCode::BAD_REQUEST
            }
            Failure::RoomNotFound | Failure::NotFound => StatusCode::NOT_FOUND,
            Failure::InvalidFragment => StatusCode::BAD_REQUEST,
            Failure::MidMismatch | Failure::CredentialMismatch if !restart => {
                StatusCode::BAD_REQUEST
            }
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        }
    };
    error(status, Some(content), failure_message(cause))
}

impl Drop for WhipService {
    fn drop(&mut self) {
        for task in self.notifiers.get_mut().drain(..) {
            task.abort();
        }
    }
}
#[cfg(test)]
mod http_tests {
    use super::*;

    #[test]
    fn stale_trickle_etag_returns_precondition_failed_locally_and_over_rpc() {
        let content = "application/trickle-ice-sdpfrag";
        let remote = || {
            Failure::Remote(crate::service_bus::rpc::RpcError::new(
                "failed_precondition",
                "ice session mismatch, expected: abcd, got: stale",
            ))
        };
        for cause in [
            Failure::IceSessionMismatch {
                expected: "abcd".into(),
                got: "stale".into(),
            },
            remote(),
        ] {
            let response = runtime_error(cause, content, false, false);
            assert_eq!(response.status(), StatusCode::PRECONDITION_FAILED);
        }
        // If-Match: * uses the restart handler, which has no ETag precondition.
        assert_eq!(
            runtime_error(remote(), content, false, true).status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }

    #[test]
    fn whip_defaults_to_server_protocol_and_preserves_explicit_versions() {
        let headers = HeaderMap::new();
        assert_eq!(client(None, &headers).protocol, 20);
        assert_eq!(client(Some("protocol=0"), &headers).protocol, 20);
        assert_eq!(client(Some("protocol=17"), &headers).protocol, 17);
    }

    fn request(
        method: &str,
        uri: &str,
        content: Option<&str>,
        tag: Option<&str>,
        grants: Option<Grants>,
    ) -> Request {
        let mut builder = Request::builder().method(method).uri(uri);
        if let Some(content) = content {
            builder = builder.header("content-type", content);
        }
        if let Some(tag) = tag {
            builder = builder.header("if-match", tag);
        }
        let mut request = builder.body(Body::empty()).unwrap();
        if let Some(grants) = grants {
            request.extensions_mut().insert(RequestAuth(Some(Arc::new(
                crate::auth::VerifiedToken {
                    grants,
                    extra: crate::auth::ExtraGrants {
                        has_video: true,
                        ..Default::default()
                    },
                    not_before: None,
                    issued_at: None,
                },
            ))));
        }
        request
    }
    async fn text(response: Response) -> String {
        String::from_utf8(
            axum::body::to_bytes(response.into_body(), 1 << 20)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap()
    }
    async fn finish(state: &AppState, net: rtc_runtime::net::NetRouter) {
        state.manager.close_all().await;
        state.agents.shutdown().await;
        state.shutdown_whip().await;
        net.shutdown();
    }
    #[tokio::test]
    async fn go_mux_unregistered_methods_are_not_found_without_allow() {
        let (state, net) = crate::test_support::state().await;
        for (method, resource) in [("PUT", false), ("PUT", true), ("OPTIONS", true)] {
            let r = if resource {
                participant(
                    State(state.clone()),
                    Path("PA_absent".into()),
                    request(method, "/whip/v1/PA_absent", None, None, None),
                )
                .await
            } else {
                root(
                    State(state.clone()),
                    request(method, "/whip/v1", None, None, None),
                )
                .await
            };
            assert_eq!(r.status(), StatusCode::NOT_FOUND);
            assert!(!r.headers().contains_key(header::ALLOW));
            assert_eq!(text(r).await, "404 page not found\n");
        }
        finish(&state, net).await;
    }

    /// The graph `test_support::state()` builds, with `room.auto_create` pinned either way.
    async fn state_auto_create(on: bool) -> (AppState, rtc_runtime::net::NetRouter) {
        state_named(on, None).await
    }

    /// `name_limit` overrides `limit.max_participant_name_length` so the handler itself is exercised on
    /// Go's zero-is-unlimited and signed-negative edges, not only the pure predicate.
    async fn state_named(
        on: bool,
        name_limit: Option<i64>,
    ) -> (AppState, rtc_runtime::net::NetRouter) {
        state_tuned(on, |config| {
            if let Some(max) = name_limit {
                config.limits.max_participant_name_length = max;
            }
        })
        .await
    }

    /// The graph `test_support::state()` builds, with `room.auto_create` pinned either way and any
    /// `limit:` overrides applied before the services are assembled.
    async fn state_tuned(
        on: bool,
        tune: impl FnOnce(&mut rtc_core::config::ServerConfig),
    ) -> (AppState, rtc_runtime::net::NetRouter) {
        let local = std::net::Ipv4Addr::LOCALHOST.into();
        let net = rtc_runtime::net::NetRouter::start(rtc_runtime::net::NetConfig {
            udp_enabled: false,
            udp_port: None,
            port_range: (0, 0),
            tcp_port: None,
            interfaces: vec![rtc_runtime::net::LocalInterface {
                bind: local,
                advertise: local,
            }],
        })
        .await
        .unwrap();
        let mut config = crate::test_support::config();
        config.room.auto_create = on;
        tune(&mut config);
        let state = crate::state::CompatServices::new(Arc::new(config))
            .assemble(net.clone(), Arc::new(rtc_core::events::NullSink));
        (state, net)
    }

    /// `limit:` caps for the `roomConfig` gate: tuned small (1 KiB / 1 KiB / 64 B) so the handler is
    /// exercised on kilobyte payloads rather than the shipped 512 KiB defaults, or all zero, which Go
    /// reads as unlimited (`config.go:452-466`).
    async fn state_rc(on: bool, capped: bool) -> (AppState, rtc_runtime::net::NetRouter) {
        state_tuned(on, |config| {
            if capped {
                config.limits.max_metadata_size = Some(1024);
                config.limits.max_attributes_size = Some(1024);
                config.limits.max_lk_attributes_size = Some(64);
            } else {
                config.limits.max_metadata_size = None;
                config.limits.max_attributes_size = None;
                config.limits.max_lk_attributes_size = None;
            }
        })
        .await
    }

    /// Go places `RoomAllocator.ValidateCreateRoom` ahead of the body read in `validateCreate`
    /// (`whipservice.go:142-147`, `roomallocator.go:190-199`), so with `room.auto_create: false` and a
    /// token lacking `roomCreate`, a missing room answers 404 whatever the SDP offers -- measured
    /// identically for an empty body and a junk body against the pinned go114. Before the gate the
    /// candidate answered 400 about the body instead.
    #[tokio::test]
    async fn auto_create_gate_precedes_the_sdp_body() {
        let grants = |create: bool| {
            let mut g = Grants {
                identity: "whip-pusher".into(),
                ..Default::default()
            };
            g.video.room_join = true;
            g.video.room_create = create;
            g.video.room = "absent-room".into();
            g
        };
        let post = |g: Grants| request("POST", "/whip/v1", Some("application/sdp"), None, Some(g));

        let (state, net) = state_auto_create(false).await;
        let r = root(State(state.clone()), post(grants(false))).await;
        assert_eq!(r.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            r.headers()[header::CONTENT_TYPE],
            "application/sdp",
            "Go adds the SDP content type before validateCreate (`whipservice.go:219`), so the 404 \
             envelope keeps it"
        );
        assert_eq!(
            text(r).await,
            "{\"error\":\"requested room does not exist\"}\n"
        );

        // `roomCreate` on the token is the other half of Go's condition, so it restores the
        // pre-existing body error rather than admitting the join.
        let r = root(State(state.clone()), post(grants(true))).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            text(r).await,
            "{\"error\":\"body does not have SDP offer\"}\n"
        );

        // A room that exists in the durable record passes the gate and still fails on the body, which
        // is what separates the gate from a blanket refusal of `auto_create: false`.
        let key = state.room_key("present-room");
        state
            .manager
            .create_room(key, Default::default())
            .await
            .unwrap();
        let mut existing = grants(false);
        existing.video.room = "present-room".into();
        let r = root(State(state.clone()), post(existing)).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            text(r).await,
            "{\"error\":\"body does not have SDP offer\"}\n",
            "an existing room is not what the gate refuses"
        );
        finish(&state, net).await;

        // Control: auto_create=true is what the reproduced pair already agreed on.
        let (state, net) = state_auto_create(true).await;
        let r = root(State(state.clone()), post(grants(false))).await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            text(r).await,
            "{\"error\":\"body does not have SDP offer\"}\n"
        );
        finish(&state, net).await;
    }

    /// Go runs the whole of `CheckConnectLimits` at `whipservice.go:138` -- after auth and the identity
    /// checks, before `ValidateCreateRoom` (:142) and before the body is read -- and answers
    /// `InvalidArgument` with the limit in the text. Inside that function the metadata claim precedes the
    /// attribute pools (`utils.go:485-492`), and the two pools follow each other. Measured against the
    /// pinned go1141 on loopback (attr-go1141 and meta-go1141 legs, defaults with `auto_create` off and on
    /// plus a small explicit `limit:` block): every rejection is 400 and leaves `rtc_init` where it was,
    /// while each accepted session moves it by exactly one. Before the hoist the candidate reached the
    /// node-side copy of the check instead, which counted the join and answered 503 -- or 404 when the room
    /// gate fired first -- and the body checks answered for an oversized token that never got that far.
    #[tokio::test]
    async fn connect_limits_precede_the_room_gate_and_the_sdp_body() {
        // The official defaults the pinned Go build compiles in: 64 KiB general, 2 KiB `lk.`,
        // each pool counted as len(key) + len(value) per attribute, so `total` below is the byte
        // budget the claim gets measured against.
        let token = |room: &str, key: &str, total: usize| {
            let mut g = Grants {
                identity: "whip-pusher".into(),
                ..Default::default()
            };
            g.video.room_join = true;
            g.video.room = room.into();
            g.attributes
                .insert(key.to_string(), "a".repeat(total - key.len()));
            g
        };
        let create =
            |g: Grants| request("POST", "/whip/v1", Some("application/sdp"), None, Some(g));
        let init = |state: &AppState| state.manager.node_stats().lifecycle.participant_rtc_init;

        for auto_create in [false, true] {
            let (state, net) = state_auto_create(auto_create).await;
            let before = init(&state);
            let r = root(
                State(state.clone()),
                create(token("absent-room", "lk.big", 2049)),
            )
            .await;
            assert_eq!(
                r.status(),
                StatusCode::BAD_REQUEST,
                "auto_create {auto_create}"
            );
            assert_eq!(
                r.headers()[header::CONTENT_TYPE],
                "application/sdp",
                "the SDP content type is set before validateCreate (`whipservice.go:219`)"
            );
            assert_eq!(
                text(r).await,
                "{\"error\":\"attribute size exceeds limits: lk. attributes max size 2048\"}\n",
                "the absent room and the empty body must not get to answer first"
            );
            // the disjoint general pool keeps its own text and its own limit
            let r = root(
                State(state.clone()),
                create(token("absent-room", "big", 65537)),
            )
            .await;
            assert_eq!(r.status(), StatusCode::BAD_REQUEST);
            assert_eq!(
                text(r).await,
                "{\"error\":\"attribute size exceeds limits: max size 65536\"}\n"
            );
            assert_eq!(
                init(&state),
                before,
                "Go's HTTP gate is uncounted: only the accepted sessions move rtc_init"
            );

            // Exactly at the limit is admitted, which is what separates the gate from a refusal of the
            // same room; the next check upstream then answers on its own terms.
            let r = root(
                State(state.clone()),
                create(token("absent-room", "lk.big", 2048)),
            )
            .await;
            assert_eq!(
                (r.status(), text(r).await),
                if auto_create {
                    (
                        StatusCode::BAD_REQUEST,
                        "{\"error\":\"body does not have SDP offer\"}\n".to_string(),
                    )
                } else {
                    (
                        StatusCode::NOT_FOUND,
                        "{\"error\":\"requested room does not exist\"}\n".to_string(),
                    )
                }
            );

            // Auth and identity still precede the pools: an unverified principal, a token without
            // `roomJoin` and an empty identity all keep their own answer.
            let unauthenticated = root(
                State(state.clone()),
                request("POST", "/whip/v1", Some("application/sdp"), None, None),
            )
            .await;
            assert_eq!(unauthenticated.status(), StatusCode::UNAUTHORIZED);
            let mut denied = token("absent-room", "lk.big", 4096);
            denied.video.room_join = false;
            assert_eq!(
                (root(State(state.clone()), create(denied)).await).status(),
                StatusCode::UNAUTHORIZED
            );
            let mut blank = token("absent-room", "lk.big", 4096);
            blank.identity.clear();
            let blank = root(State(state.clone()), create(blank)).await;
            assert_eq!(blank.status(), StatusCode::BAD_REQUEST);
            assert_eq!(
                text(blank).await,
                "{\"error\":\"identity cannot be empty\"}\n"
            );
            // content-type is the first thing the handler looks at, ahead of the token claims
            let wrong_type = root(
                State(state.clone()),
                request(
                    "POST",
                    "/whip/v1",
                    Some("text/plain"),
                    None,
                    Some(token("absent-room", "lk.big", 4096)),
                ),
            )
            .await;
            assert_eq!(wrong_type.status(), StatusCode::BAD_REQUEST);
            assert_eq!(
                text(wrong_type).await,
                "{\"error\":\"unsupported content-type: text/plain\"}\n"
            );

            // Metadata sits one claim ahead of the attribute pools inside `CheckConnectLimits`
            // (`utils.go:485-486`), so a token that overflows both is answered with the metadata text;
            // measured on the pinned go1141 (meta-go1141-configured legs), where the same token produced
            // `attribute size exceeds limits: lk. attributes max size 64` once the metadata claim was
            // small enough (`attrs_over_meta_at_limit`).
            let mut both = token("absent-room", "lk.big", 4096);
            both.metadata = "m".repeat(524288 + 1);
            let both = root(State(state.clone()), create(both)).await;
            assert_eq!(both.status(), StatusCode::BAD_REQUEST);
            assert_eq!(
                text(both).await,
                "{\"error\":\"metadata size exceeds limits: max size 524288\"}\n",
                "the metadata claim answers before the pool that is also over its limit"
            );

            // The hoisted check answers the oversized claim itself instead of letting the room gate or
            // the body checks answer for it, and it stays uncounted exactly like the pool checks.
            for heavy_metadata in [
                "m".repeat(524288 + 1),
                "é".repeat(262_145), // 524290 bytes from 262145 characters: bytes are over, chars are not
            ] {
                let mut heavy = token("absent-room", "small", 6);
                heavy.metadata = heavy_metadata.clone();
                let heavy = root(State(state.clone()), create(heavy)).await;
                assert_eq!(
                    (heavy.status(), text(heavy).await),
                    (
                        StatusCode::BAD_REQUEST,
                        "{\"error\":\"metadata size exceeds limits: max size 524288\"}\n"
                            .to_string(),
                    ),
                    "byte length is what Go measures, not the character count"
                );
            }
            assert_eq!(
                init(&state),
                before,
                "no counted join was started by any of these"
            );
            // exactly at the limit is admitted (`config.go:465` compares with `<=`), and the next gate
            // upstream then answers on its own terms
            let mut at_limit = token("absent-room", "small", 6);
            at_limit.metadata = "m".repeat(524288);
            let at_limit = root(State(state.clone()), create(at_limit)).await;
            assert_eq!(
                (at_limit.status(), text(at_limit).await),
                if auto_create {
                    (
                        StatusCode::BAD_REQUEST,
                        "{\"error\":\"body does not have SDP offer\"}\n".to_string(),
                    )
                } else {
                    (
                        StatusCode::NOT_FOUND,
                        "{\"error\":\"requested room does not exist\"}\n".to_string(),
                    )
                }
            );

            // The rejections leave nothing behind: the next ordinary offer is answered as before.
            let ok = root(
                State(state.clone()),
                create(token("absent-room", "small", 6)),
            )
            .await;
            assert_eq!(
                (ok.status(), text(ok).await),
                if auto_create {
                    (
                        StatusCode::BAD_REQUEST,
                        "{\"error\":\"body does not have SDP offer\"}\n".to_string(),
                    )
                } else {
                    (
                        StatusCode::NOT_FOUND,
                        "{\"error\":\"requested room does not exist\"}\n".to_string(),
                    )
                }
            );
            assert_eq!(
                init(&state),
                before,
                "no counted join was started by any of these"
            );
            finish(&state, net).await;
        }
    }

    /// Go tests the participant-name claim inside the same `CheckConnectLimits` call as metadata and the
    /// attribute pools (`whipservice.go:138`), one step ahead of both (`utils.go:482-483` before
    /// `:485-486`), and answers `InvalidArgument` with its own limit (`errors.go:29`). Measured against the
    /// pinned go1141 on loopback (name-go1141 legs, shipped defaults plus a small explicit `limit:` block):
    /// a name that alone exceeds the limit answers 400 and leaves `rtc_init` where it was, while the same
    /// token before the hoist answered 201 and started a counted session.
    #[tokio::test]
    async fn participant_name_gate_precedes_metadata_and_stays_uncounted() {
        let token = |room: &str, name: &str| {
            let mut g = Grants {
                identity: "whip-pusher".into(),
                name: name.to_string(),
                ..Default::default()
            };
            g.video.room_join = true;
            g.video.room = room.into();
            g
        };
        let create =
            |g: Grants| request("POST", "/whip/v1", Some("application/sdp"), None, Some(g));
        let init = |state: &AppState| state.manager.node_stats().lifecycle.participant_rtc_init;
        let rejected =
            || "{\"error\":\"name length exceeds limits: max length 256\"}\n".to_string();

        for auto_create in [false, true] {
            let (state, net) = state_auto_create(auto_create).await;
            let before = init(&state);
            let next_gate = || {
                if auto_create {
                    (
                        StatusCode::BAD_REQUEST,
                        "{\"error\":\"body does not have SDP offer\"}\n".to_string(),
                    )
                } else {
                    (
                        StatusCode::NOT_FOUND,
                        "{\"error\":\"requested room does not exist\"}\n".to_string(),
                    )
                }
            };
            // 257 bytes, and 129 two-byte characters (258 bytes) whose character count still fits: the
            // gate measures bytes, as `len(grants.Name)` does (config.go:461)
            for heavy_name in ["n".repeat(257), "é".repeat(129)] {
                let r = root(
                    State(state.clone()),
                    create(token("absent-room", &heavy_name)),
                )
                .await;
                assert_eq!(
                    r.status(),
                    StatusCode::BAD_REQUEST,
                    "auto_create {auto_create}"
                );
                assert_eq!(
                    r.headers()[header::CONTENT_TYPE],
                    "application/sdp",
                    "the SDP content type is set before validateCreate (`whipservice.go:219`)"
                );
                assert_eq!(text(r).await, rejected());
            }
            // exactly at the limit is admitted, so the next gate answers on its own terms
            let at_limit = root(
                State(state.clone()),
                create(token("absent-room", &"n".repeat(256))),
            )
            .await;
            assert_eq!((at_limit.status(), text(at_limit).await), next_gate());
            // an absent name claim is zero bytes, which a positive limit admits
            let empty_name = root(State(state.clone()), create(token("absent-room", ""))).await;
            assert_eq!((empty_name.status(), text(empty_name).await), next_gate());
            // all three claims overflow, so the name text answers (`utils.go:482` first)
            let mut overflow = token("absent-room", &"n".repeat(300));
            overflow.metadata = "m".repeat(524288 + 1);
            overflow
                .attributes
                .insert("lk.big".into(), "a".repeat(2049 - "lk.big".len()));
            let overflow = root(State(state.clone()), create(overflow)).await;
            assert_eq!(
                (overflow.status(), text(overflow).await),
                (StatusCode::BAD_REQUEST, rejected()),
                "the name claim answers before the metadata and the pool that are also over"
            );
            // the gates ahead of it keep their own answers
            let unauthenticated = root(
                State(state.clone()),
                request("POST", "/whip/v1", Some("application/sdp"), None, None),
            )
            .await;
            assert_eq!(unauthenticated.status(), StatusCode::UNAUTHORIZED);
            let wrong_type = root(
                State(state.clone()),
                request(
                    "POST",
                    "/whip/v1",
                    Some("text/plain"),
                    None,
                    Some(token("absent-room", &"n".repeat(300))),
                ),
            )
            .await;
            assert_eq!(
                (wrong_type.status(), text(wrong_type).await),
                (
                    StatusCode::BAD_REQUEST,
                    "{\"error\":\"unsupported content-type: text/plain\"}\n".to_string(),
                )
            );
            let mut no_identity = token("absent-room", &"n".repeat(300));
            no_identity.identity.clear();
            let no_identity = root(State(state.clone()), create(no_identity)).await;
            assert_eq!(
                (no_identity.status(), text(no_identity).await),
                (
                    StatusCode::BAD_REQUEST,
                    "{\"error\":\"identity cannot be empty\"}\n".to_string(),
                )
            );
            assert_eq!(
                init(&state),
                before,
                "Go's HTTP gate is uncounted: only the accepted sessions move rtc_init"
            );
            // nothing is left behind: the next ordinary token is answered exactly as before
            let after = root(State(state.clone()), create(token("absent-room", "brief"))).await;
            assert_eq!((after.status(), text(after).await), next_gate());
            assert_eq!(
                init(&state),
                before,
                "no counted join was started by any of these"
            );
            finish(&state, net).await;
        }

        // a zero limit means unlimited (config.go:461), so the room gate is what answers
        let (state, net) = state_named(false, Some(0)).await;
        let r = root(
            State(state.clone()),
            create(token("absent-room", &"n".repeat(4096))),
        )
        .await;
        assert_eq!(
            (r.status(), text(r).await),
            (
                StatusCode::NOT_FOUND,
                "{\"error\":\"requested room does not exist\"}\n".to_string(),
            ),
            "a zero name limit never rejects"
        );
        finish(&state, net).await;

        // the signed field rejects every name at a negative limit, including the absent claim
        let (state, net) = state_named(false, Some(-1)).await;
        let before = init(&state);
        for name in ["", "n"] {
            let r = root(State(state.clone()), create(token("absent-room", name))).await;
            assert_eq!(
                (r.status(), text(r).await),
                (
                    StatusCode::BAD_REQUEST,
                    "{\"error\":\"name length exceeds limits: max length -1\"}\n".to_string(),
                ),
                "a negative signed limit rejects {name:?}"
            );
        }
        assert_eq!(init(&state), before, "still uncounted");
        finish(&state, net).await;
    }

    /// `checkTokenRoomConfigLimits` is the last thing `CheckConnectLimits` does (`utils.go:495-528`,
    /// reached at `whipservice.go:138`), so an oversized or malformed token `roomConfig` is refused at the
    /// HTTP gate -- ahead of the room gate and ahead of the body -- rather than reaching a node. Measured
    /// against the pinned go1141 (u2f `rc-go1141-*` legs, 294 pairs): every room-layer refusal carried
    /// `rtc_init` +0 and no participant, while the same tokens before this gate answered 201 on 94 rows
    /// and 503 `Invalid variant N` on 22, because an unknown channel number only failed when the create
    /// request was re-encoded (`room_control/mod.rs:140-158`).
    #[tokio::test]
    async fn room_config_gate_precedes_the_room_and_body_and_stays_uncounted() {
        let dispatch = |metadata: &str, attributes: &[(&str, &str)], thread: &str, channel: i32| {
            rtc_core::permission::RoomAgentDispatchOptions {
                metadata: metadata.into(),
                attributes: attributes
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
                thread_id: thread.into(),
                thread_session_channel: channel,
                ..Default::default()
            }
        };
        let token =
            |metadata: Option<&str>,
             agents: Vec<rtc_core::permission::RoomAgentDispatchOptions>| {
                let mut g = Grants {
                    identity: "whip-pusher".into(),
                    room_config: Some(RoomConfig {
                        metadata: metadata.map(str::to_string),
                        agent_dispatches: (!agents.is_empty()).then_some(agents),
                        ..Default::default()
                    }),
                    ..Default::default()
                };
                g.video.room_join = true;
                g.video.room = "absent-room".into();
                g
            };
        let create =
            |g: Grants| request("POST", "/whip/v1", Some("application/sdp"), None, Some(g));
        let init = |state: &AppState| state.manager.node_stats().lifecycle.participant_rtc_init;
        let thread = "AT_abcdefghijk2";
        let thread_text = "invalid agent thread id: thread id must be an AT_ agent thread id";

        for auto_create in [false, true] {
            let (state, net) = state_rc(auto_create, true).await;
            let before = init(&state);
            let next_gate = || {
                if auto_create {
                    (
                        StatusCode::BAD_REQUEST,
                        "{\"error\":\"body does not have SDP offer\"}\n".to_string(),
                    )
                } else {
                    (
                        StatusCode::NOT_FOUND,
                        "{\"error\":\"requested room does not exist\"}\n".to_string(),
                    )
                }
            };
            let expected = |body: &str| {
                (
                    StatusCode::BAD_REQUEST,
                    format!("{{\"error\":\"{body}\"}}\n"),
                )
            };
            for (grants, want) in [
                (
                    token(Some(&"m".repeat(1025)), vec![]),
                    "metadata size exceeds limits: max size 1024",
                ),
                (
                    token(Some(&"é".repeat(513)), vec![]),
                    "metadata size exceeds limits: max size 1024",
                ),
                (
                    token(None, vec![dispatch(&"m".repeat(1025), &[], thread, 0)]),
                    "metadata size exceeds limits: max size 1024",
                ),
                (
                    token(
                        None,
                        vec![dispatch("", &[("big", &"a".repeat(1022))], thread, 0)],
                    ),
                    "attribute size exceeds limits: max size 1024",
                ),
                (
                    token(
                        None,
                        vec![dispatch("", &[("lk.k", &"b".repeat(61))], thread, 0)],
                    ),
                    "attribute size exceeds limits: lk. attributes max size 64",
                ),
                (
                    token(None, vec![dispatch("", &[], "AT_abcdefghijk1", 0)]),
                    thread_text,
                ),
                (
                    token(None, vec![dispatch("", &[], "at_abcdefghijk2", 0)]),
                    thread_text,
                ),
                (
                    token(None, vec![dispatch("", &[], thread, 7)]),
                    "invalid thread session channel: unknown thread session channel 7",
                ),
                (
                    token(None, vec![dispatch("", &[], thread, -1)]),
                    "invalid thread session channel: unknown thread session channel -1",
                ),
                (
                    token(None, vec![dispatch("", &[], thread, i32::MAX)]),
                    "invalid thread session channel: unknown thread session channel 2147483647",
                ),
            ] {
                let r = root(State(state.clone()), create(grants)).await;
                assert_eq!(
                    (r.status(), text(r).await),
                    expected(want),
                    "auto_create {auto_create} must answer the roomConfig claim itself"
                );
            }
            // the claim pools are tested before the room layer, so a token overflowing both is answered
            // with the claim text (`utils.go:488-492` before `:495-501`)
            let mut both = token(Some(&"m".repeat(1025)), vec![dispatch("", &[], "bad", 9)]);
            both.attributes.insert("big".into(), "a".repeat(1022));
            let r = root(State(state.clone()), create(both)).await;
            assert_eq!(
                (r.status(), text(r).await),
                expected("attribute size exceeds limits: max size 1024")
            );
            // a `roomConfig` inside every limit is untouched by the gate: an absent claim, an empty
            // dispatch list, the empty thread id Go admits, and each channel number the enum names
            for grants in [
                token(None, vec![]),
                token(
                    Some(&"m".repeat(1024)),
                    vec![dispatch(
                        &"m".repeat(1024),
                        &[("lk.k", &"b".repeat(60))],
                        "",
                        0,
                    )],
                ),
                token(None, vec![dispatch("", &[], thread, 6)]),
            ] {
                let r = root(State(state.clone()), create(grants)).await;
                assert_eq!(
                    (r.status(), text(r).await),
                    next_gate(),
                    "a legal roomConfig must reach the next gate"
                );
            }
            assert_eq!(init(&state), before, "no refusal counted a join");
            assert!(
                !state.manager().room_exists(&state.room_key("absent-room")),
                "no refusal created a room"
            );
            finish(&state, net).await;
        }

        // every limit unset is Go's zero, which means unlimited rather than refusing the claim
        let (state, net) = state_rc(false, false).await;
        let before = init(&state);
        let r = root(
            State(state.clone()),
            create(token(
                Some(&"m".repeat(1 << 20)),
                vec![dispatch("", &[], thread, 0)],
            )),
        )
        .await;
        assert_eq!(
            (r.status(), text(r).await),
            (
                StatusCode::NOT_FOUND,
                "{\"error\":\"requested room does not exist\"}\n".to_string()
            ),
            "an unset limit is unlimited, as Go's zero is"
        );
        assert_eq!(init(&state), before);
        finish(&state, net).await;
    }

    #[tokio::test]
    async fn source_validation_order_and_source_error_content_types() {
        let (state, net) = crate::test_support::state().await;
        let r = root(
            State(state.clone()),
            request(
                "POST",
                "/whip/v1",
                Some("application/sdp; charset=utf-8"),
                None,
                None,
            ),
        )
        .await;
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            r.headers()[header::CONTENT_TYPE],
            "text/plain; charset=utf-8"
        );
        assert_eq!(
            text(r).await,
            "{\"error\":\"unsupported content-type: application/sdp; charset=utf-8\"}\n"
        );
        let r = root(
            State(state.clone()),
            request("POST", "/whip/v1", Some("application/sdp"), None, None),
        )
        .await;
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(r.headers()[header::CONTENT_TYPE], "application/sdp");
        assert_eq!(
            text(r).await,
            "{\"error\":\"no permissions to access the room\"}\n"
        );
        let r = participant(
            State(state.clone()),
            Path("PA_missing".into()),
            request(
                "PATCH",
                "/whip/v1/PA_missing",
                Some("application/trickle-ice-sdpfrag"),
                None,
                None,
            ),
        )
        .await;
        assert_eq!(r.status(), StatusCode::PRECONDITION_REQUIRED);
        assert_eq!(text(r).await, "{\"error\":\"missing entity tag\"}\n");
        let r = participant(
            State(state.clone()),
            Path("PA_missing".into()),
            request("GET", "/whip/v1/PA_missing", None, None, None),
        )
        .await;
        assert_eq!(r.status(), StatusCode::NO_CONTENT);
        let r = root(
            State(state.clone()),
            request("OPTIONS", "/whip/v1", None, None, None),
        )
        .await;
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(
            r.headers()["access-control-allow-methods"],
            "PATCH, OPTIONS, GET, POST, DELETE"
        );
        assert!(!r.headers().contains_key(header::LINK));
        finish(&state, net).await;
    }
    #[tokio::test]
    async fn delete_requires_an_actual_registered_whip_identity_topic() {
        let (state, net) = crate::test_support::state().await;
        let mut grants = Grants {
            identity: "owner".into(),
            ..Default::default()
        };
        grants.video.room_join = true;
        grants.video.room = "whip-room".into();
        let r = delete(
            state.clone(),
            request(
                "DELETE",
                "/whip/v1/PA_missing",
                None,
                None,
                Some(grants.clone()),
            ),
            ParticipantSid("PA_missing".into()),
        )
        .await;
        assert_eq!(r.status(), StatusCode::NOT_FOUND);
        assert_eq!(text(r).await, "{\"error\":\"no response from servers\"}\n");
        state
            .manager
            .create_room(state.room_key("whip-room"), Default::default())
            .await
            .unwrap();
        let r = delete(
            state.clone(),
            request("DELETE", "/whip/v1/PA_missing", None, None, Some(grants)),
            ParticipantSid("PA_missing".into()),
        )
        .await;
        assert_eq!(r.status(), StatusCode::NOT_FOUND);
        assert_eq!(text(r).await, "{\"error\":\"no response from servers\"}\n");
        assert!(state.manager.room_exists(&state.room_key("whip-room")));
        finish(&state, net).await;
    }
}

#[cfg(test)]
mod sdp_syntax_oracle_tests;
#[cfg(test)]
mod video_oracle_tests;

#[cfg(test)]
mod whip_http_integration_tests {
    //! HTTP-level integration tests for `/whip/v1` and `/whip/v1/{participant_id}`
    //! exercising the full middleware stack (auth, CORS, body limit, path normalization,
    //! recovery) before WHIP handling.

    use axum::body::{Body, to_bytes};
    use axum::extract::ConnectInfo;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    const TEST_REMOTE: &str = "127.0.0.1:50000";

    fn remote_addr() -> ConnectInfo<std::net::SocketAddr> {
        ConnectInfo(TEST_REMOTE.parse().unwrap())
    }

    async fn send_request(
        state: &crate::state::AppState,
        method: &str,
        uri: &str,
        headers: Vec<(&str, &str)>,
    ) -> (StatusCode, String, bool) {
        let mut builder = Request::builder()
            .method(method)
            .uri(uri)
            .extension(remote_addr());
        for (k, v) in headers {
            builder = builder.header(k, v);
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
    async fn whip_get_root_returns_204() {
        let (state, _net) = crate::test_support::state().await;
        let (status, _body, _cors) = send_request(&state, "GET", "/whip/v1", vec![]).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        state.manager.close_all().await;
        state.agents.shutdown().await;
        state.shutdown_whip().await;
    }

    #[tokio::test]
    async fn whip_options_root_returns_cors() {
        let (state, _net) = crate::test_support::state().await;
        let (status, _body, cors) = send_request(&state, "OPTIONS", "/whip/v1", vec![]).await;
        assert_eq!(status, StatusCode::OK);
        assert!(cors, "WHIP OPTIONS must include CORS headers");
        state.manager.close_all().await;
        state.agents.shutdown().await;
        state.shutdown_whip().await;
    }

    #[tokio::test]
    async fn whip_post_without_auth_returns_401() {
        let (state, _net) = crate::test_support::state().await;
        let (status, _body, _cors) = send_request(
            &state,
            "POST",
            "/whip/v1",
            vec![("content-type", "application/sdp")],
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        state.manager.close_all().await;
        state.agents.shutdown().await;
        state.shutdown_whip().await;
    }

    #[tokio::test]
    async fn whip_patch_without_auth_returns_428_or_401() {
        let (state, _net) = crate::test_support::state().await;
        // PATCH requires If-Match header; without it, returns 428 before auth check.
        // With If-Match but no auth, returns 401.
        let (status_no_tag, _body, _cors) = send_request(
            &state,
            "PATCH",
            "/whip/v1/PA_test123",
            vec![("content-type", "application/trickle-ice-sdpfrag")],
        )
        .await;
        assert!(
            status_no_tag == StatusCode::PRECONDITION_REQUIRED
                || status_no_tag == StatusCode::UNAUTHORIZED,
            "PATCH without If-Match or auth: expected 428 or 401, got {status_no_tag}"
        );
        let (status_with_tag, _body, _cors) = send_request(
            &state,
            "PATCH",
            "/whip/v1/PA_test123",
            vec![
                ("content-type", "application/trickle-ice-sdpfrag"),
                ("if-match", "*"),
            ],
        )
        .await;
        assert_eq!(status_with_tag, StatusCode::UNAUTHORIZED);
        state.manager.close_all().await;
        state.agents.shutdown().await;
        state.shutdown_whip().await;
    }

    #[tokio::test]
    async fn whip_delete_without_auth_returns_401() {
        let (state, _net) = crate::test_support::state().await;
        let (status, _body, _cors) =
            send_request(&state, "DELETE", "/whip/v1/PA_test123", vec![]).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        state.manager.close_all().await;
        state.agents.shutdown().await;
        state.shutdown_whip().await;
    }

    #[tokio::test]
    async fn whip_get_participant_returns_204() {
        let (state, _net) = crate::test_support::state().await;
        let (status, _body, _cors) =
            send_request(&state, "GET", "/whip/v1/PA_test123", vec![]).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        state.manager.close_all().await;
        state.agents.shutdown().await;
        state.shutdown_whip().await;
    }

    #[tokio::test]
    async fn whip_unsupported_method_returns_404() {
        let (state, _net) = crate::test_support::state().await;
        let (status, _body, _cors) = send_request(&state, "PUT", "/whip/v1", vec![]).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        state.manager.close_all().await;
        state.agents.shutdown().await;
        state.shutdown_whip().await;
    }

    #[tokio::test]
    async fn whip_post_wrong_content_type_returns_400() {
        let (state, _net) = crate::test_support::state().await;
        // POST with wrong content-type returns 400 Bad Request (source uses BAD_REQUEST, not 415)
        let (status, _body, _cors) = send_request(
            &state,
            "POST",
            "/whip/v1",
            vec![("content-type", "application/json")],
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        state.manager.close_all().await;
        state.agents.shutdown().await;
        state.shutdown_whip().await;
    }

    #[tokio::test]
    async fn whip_patch_wrong_content_type_returns_400() {
        let (state, _net) = crate::test_support::state().await;
        // PATCH with wrong content-type returns 400 before If-Match/auth checks
        let (status, _body, _cors) = send_request(
            &state,
            "PATCH",
            "/whip/v1/PA_test123",
            vec![("content-type", "application/json"), ("if-match", "*")],
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        state.manager.close_all().await;
        state.agents.shutdown().await;
        state.shutdown_whip().await;
    }
}
