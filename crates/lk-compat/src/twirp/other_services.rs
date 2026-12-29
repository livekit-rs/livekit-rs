//! Supplemental LiveKit services. Agent dispatch CRUD is owned by the actual
//! runtime room; external worker calls use the genuine worker service graph.
//! Worker execution is separate from dispatch CRUD and is never fabricated.

pub mod agent_dispatch;
pub mod egress;
pub mod ingress_api;
pub mod sip_calls;

use axum::response::Response;

use super::codec::{Codec, decode};
use super::error::TwirpError;
use crate::auth::VerifiedToken;
use crate::auth::permissions::*;
use lk_protocol::livekit as pb;

pub const AGENT_DISPATCH_SERVICE: &str = "livekit.AgentDispatchService";
pub const EGRESS_SERVICE: &str = "livekit.Egress";
pub const INGRESS_SERVICE: &str = "livekit.Ingress";
pub const SIP_SERVICE: &str = "livekit.SIP";

pub const AGENT_DISPATCH_METHODS: &[&str] = &["CreateDispatch", "DeleteDispatch", "ListDispatch"];

// One registry owns both public routes and their pinned request types. A route
// cannot be registered without also receiving real protobuf/protojson decoding.
macro_rules! typed_methods {
    ($registry:ident, $decode:ident, {$($method:literal => $request:ident),+ $(,)?}) => {
        pub const $registry: &[&str] = &[$($method),+];
        fn $decode(method: &str, codec: Codec, body: &[u8]) -> Result<(), TwirpError> {
            match method {
                $($method => { let _: pb::$request = decode(codec, body)?; Ok(()) }),+
                _ => Err(TwirpError::new(super::error::Code::BadRoute, "no handler for method")),
            }
        }
    };
}

/// Only retain type labels across the worker await. Never retain request
/// URLs, output credentials or webhook secrets in the response trace.
#[derive(Default)]
pub(super) struct EgressTypes {
    pub source: Option<&'static str>,
    pub output: Option<&'static str>,
}

macro_rules! egress_methods {
    ($($method:literal => $request:ident $(, $classify:ident)?);+ $(;)?) => {
        pub const EGRESS_METHODS: &[&str] = &[$($method),+];
        fn decode_egress(method: &str, codec: Codec, body: &[u8]) -> Result<EgressTypes, TwirpError> {
            match method {
                $($method => {
                    let _request: pb::$request = decode(codec, body)?;
                    Ok(egress_methods!(@types _request $(, $classify)?))
                }),+
                _ => Err(TwirpError::new(super::error::Code::BadRoute, "no handler for method")),
            }
        }
    };
    (@types $req:ident) => { EgressTypes::default() };
    (@types $req:ident, $name:ident) => { egress::$name(&$req) };
}

egress_methods! {
    "StartEgress" => StartEgressRequest, v2_types;
    "UpdateLayout" => UpdateLayoutRequest;
    "UpdateStream" => UpdateStreamRequest;
    "ListEgress" => ListEgressRequest;
    "StopEgress" => StopEgressRequest;
    "StartRoomCompositeEgress" => RoomCompositeEgressRequest, room_types;
    "StartWebEgress" => WebEgressRequest, web_types;
    "StartParticipantEgress" => ParticipantEgressRequest, participant_types;
    "StartTrackCompositeEgress" => TrackCompositeEgressRequest, composite_types;
    "StartTrackEgress" => TrackEgressRequest, track_types;
}

typed_methods!(INGRESS_METHODS, decode_ingress, {
    "CreateIngress" => CreateIngressRequest,
    "UpdateIngress" => UpdateIngressRequest,
    "ListIngress" => ListIngressRequest,
    "DeleteIngress" => DeleteIngressRequest,
});

typed_methods!(SIP_METHODS, decode_sip, {
    "ListSIPTrunk" => ListSipTrunkRequest,
    "CreateSIPInboundTrunk" => CreateSipInboundTrunkRequest,
    "CreateSIPOutboundTrunk" => CreateSipOutboundTrunkRequest,
    "UpdateSIPInboundTrunk" => UpdateSipInboundTrunkRequest,
    "UpdateSIPOutboundTrunk" => UpdateSipOutboundTrunkRequest,
    "GetSIPInboundTrunk" => GetSipInboundTrunkRequest,
    "GetSIPOutboundTrunk" => GetSipOutboundTrunkRequest,
    "ListSIPInboundTrunk" => ListSipInboundTrunkRequest,
    "ListSIPOutboundTrunk" => ListSipOutboundTrunkRequest,
    "DeleteSIPTrunk" => DeleteSipTrunkRequest,
    "CreateSIPDispatchRule" => CreateSipDispatchRuleRequest,
    "UpdateSIPDispatchRule" => UpdateSipDispatchRuleRequest,
    "ListSIPDispatchRule" => ListSipDispatchRuleRequest,
    "DeleteSIPDispatchRule" => DeleteSipDispatchRuleRequest,
    "CreateSIPParticipant" => CreateSipParticipantRequest,
    "TransferSIPParticipant" => TransferSipParticipantRequest,
    "StartSIPSensitiveInput" => StartSipSensitiveInputRequest,
    "StopSIPSensitiveInput" => StopSipSensitiveInputRequest,
    "ListSIPSensitiveInputs" => ListSipSensitiveInputsRequest,
});

type Auth<'a> = Option<&'a VerifiedToken>;

pub async fn agent_dispatch(
    state: &crate::state::AppState,
    auth: Auth<'_>,
    method: &str,
    codec: Codec,
    body: &[u8],
) -> Result<Response, TwirpError> {
    agent_dispatch::call(state, auth, method, codec, body).await
}

#[cfg(test)]
pub async fn egress(
    state: &crate::state::AppState,
    auth: Auth<'_>,
    method: &str,
    codec: Codec,
    body: &[u8],
) -> Result<Response, TwirpError> {
    egress_with_deadline(state, auth, method, codec, body, None).await
}

pub async fn egress_with_deadline(
    state: &crate::state::AppState,
    auth: Auth<'_>,
    method: &str,
    codec: Codec,
    body: &[u8],
    deadline: Option<std::time::Instant>,
) -> Result<Response, TwirpError> {
    routed_egress(state, &mut super::Trace::default(), auth, method, codec, body, deadline).await
}

pub(super) async fn routed_egress(
    state: &crate::state::AppState,
    trace: &mut super::Trace,
    auth: Auth<'_>,
    method: &str,
    codec: Codec,
    body: &[u8],
    deadline: Option<std::time::Instant>,
) -> Result<Response, TwirpError> {
    trace.egress_types = decode_egress(method, codec, body)?;
    ensure_record(auth)?;
    egress::call(state, trace.egress_id.as_deref(), auth, method, codec, body, deadline).await
}

#[cfg(test)]
fn ingress(
    auth: Auth<'_>,
    method: &str,
    codec: Codec,
    body: &[u8],
) -> Result<Response, TwirpError> {
    decode_ingress(method, codec, body)?;
    ensure_ingress_admin(auth)?;
    Err(TwirpError::internal(
        "ingress not connected (redis required)",
    ))
}

pub async fn ingress_with_deadline(
    state: &crate::state::AppState,
    auth: Auth<'_>,
    method: &str,
    codec: Codec,
    body: &[u8],
    deadline: Option<std::time::Instant>,
) -> Result<Response, TwirpError> {
    decode_ingress(method, codec, body)?;
    ingress_api::call(state, auth, method, codec, body, deadline).await
}

pub async fn sip(
    state: &crate::state::AppState,
    auth: Auth<'_>,
    method: &str,
    codec: Codec,
    body: &[u8],
) -> Result<Response, TwirpError> {
    sip_with_deadline(state, auth, method, codec, body, None).await
}
pub async fn sip_with_deadline(
    state: &crate::state::AppState,
    auth: Auth<'_>,
    method: &str,
    codec: Codec,
    body: &[u8],
    deadline: Option<std::time::Instant>,
) -> Result<Response, TwirpError> {
    if matches!(method, "CreateSIPParticipant" | "TransferSIPParticipant") {
        sip_calls::call(state, auth, method, codec, body, deadline).await
    } else {
        decode_sip(method, codec, body)?;
        crate::sip::api::call(state.sip_catalog.as_deref(), auth, method, codec, body).await
    }
}

#[cfg(test)]
mod tests {
    use super::super::error::Code;
    use super::*;
    use crate::test_support::state as test_state;

    #[tokio::test]
    async fn redis_services() {
        let (state, net) = test_state().await;
        let mut t = VerifiedToken::default();
        t.grants.video.room_record = true;
        let e = egress(&state, Some(&t), "StartEgress", Codec::Json, b"{}")
            .await
            .unwrap_err();
        assert_eq!(
            (e.code, e.msg.as_str()),
            (Code::Internal, "egress not connected (redis required)")
        );
        assert_eq!(
            ingress(Some(&t), "CreateIngress", Codec::Json, b"{}")
                .unwrap_err()
                .code,
            Code::Unauthenticated
        );
        t.extra.sip.call = true;
        assert_eq!(
            sip(&state, Some(&t), "ListSIPTrunk", Codec::Json, b"{}")
                .await
                .unwrap_err()
                .code,
            Code::Unauthenticated
        );
        assert_eq!(
            sip(&state, Some(&t), "CreateSIPParticipant", Codec::Json, b"{}")
                .await
                .unwrap_err()
                .msg,
            "sip not connected (redis required)"
        );
        assert_eq!(
            egress(&state, Some(&t), "StartEgress", Codec::Json, b"")
                .await
                .unwrap_err()
                .code,
            Code::Malformed
        );
        net.shutdown();
    }

    #[derive(Clone, Copy)]
    enum Service {
        Egress,
        Ingress,
        Sip,
    }
    impl Service {
        async fn call(
            self,
            state: &crate::state::AppState,
            auth: Auth<'_>,
            method: &str,
            codec: Codec,
            body: &[u8],
        ) -> Result<Response, TwirpError> {
            match self {
                Self::Egress => egress(state, auth, method, codec, body).await,
                Self::Ingress => ingress(auth, method, codec, body),
                Self::Sip => sip(state, auth, method, codec, body).await,
            }
        }
    }

    #[tokio::test]
    async fn all_thirty_three_routes_decode_their_request_before_service_auth() {
        let (state, net) = test_state().await;
        let mut auth = VerifiedToken::default();
        auth.grants.video.room_record = true;
        auth.grants.video.ingress_admin = true;
        auth.extra.sip.admin = true;
        auth.extra.sip.call = true;
        let services: &[(&[&str], Service, &str)] = &[
            (EGRESS_METHODS, Service::Egress, "egress"),
            (INGRESS_METHODS, Service::Ingress, "ingress"),
            (SIP_METHODS, Service::Sip, "sip"),
        ];
        assert_eq!(services.iter().map(|(m, _, _)| m.len()).sum::<usize>(), 33);
        for &(methods, call, label) in services {
            for method in methods {
                // Transfer has explicit missing-field preflight before grants. The
                // LiveKit-Cloud-only sensitive-input RPCs answer their sentinel before any
                // grant check, so even a token-less request reaches 501 rather than 401.
                let unimplemented = matches!(
                    *method,
                    "StartSIPSensitiveInput" | "StopSIPSensitiveInput" | "ListSIPSensitiveInputs"
                );
                let empty_code = if *method == "TransferSIPParticipant" {
                    Code::InvalidArgument
                } else if unimplemented {
                    Code::Unimplemented
                } else {
                    Code::Unauthenticated
                };
                // A valid empty message must reach method-specific preflight,
                // auth or backend, never success.
                for (codec, body) in [(Codec::Json, &b"{}"[..]), (Codec::Protobuf, &b""[..])] {
                    assert_eq!(
                        call.call(&state, None, method, codec, body)
                            .await
                            .unwrap_err()
                            .code,
                        empty_code,
                        "{method}"
                    );
                    let error = call
                        .call(&state, Some(&auth), method, codec, body)
                        .await
                        .unwrap_err();
                    if *method == "TransferSIPParticipant" {
                        assert_eq!(error.code, Code::InvalidArgument);
                        assert_eq!(error.msg, "Missing room name");
                    } else if unimplemented {
                        assert_eq!(error.code, Code::Unimplemented, "{method}");
                        assert_eq!(error.msg, "method is not implemented");
                    } else {
                        assert_eq!(error.code, Code::Internal, "{method}");
                        assert_eq!(error.msg, format!("{label} not connected (redis required)"));
                    }
                }
                // Both generic JSON values and arbitrary protobuf used to pass
                // check_body. Neither may now reach the service's auth check.
                for (codec, body) in [
                    (Codec::Json, &b"[]"[..]),
                    (Codec::Json, &b"42"[..]),
                    (Codec::Protobuf, &b"\xff"[..]),
                    (Codec::Protobuf, &b"\x0a\xff"[..]),
                ] {
                    assert_eq!(
                        call.call(&state, None, method, codec, body)
                            .await
                            .unwrap_err()
                            .code,
                        Code::Malformed,
                        "{method} {codec:?}"
                    );
                }
                // Official protojson discards unknown fields; binary decoders
                // also retain compatibility with future field numbers.
                assert_eq!(
                    call.call(
                        &state,
                        None,
                        method,
                        Codec::Json,
                        br#"{"future_field":true} trailing"#
                    )
                    .await
                    .unwrap_err()
                    .code,
                    empty_code
                );
                assert_eq!(
                    call.call(&state, None, method, Codec::Protobuf, &[0xf8, 0x07, 0x01])
                        .await
                        .unwrap_err()
                        .code,
                    empty_code
                );
            }
            assert_eq!(
                call.call(&state, None, "UnknownMethod", Codec::Json, b"{}")
                    .await
                    .unwrap_err()
                    .code,
                Code::BadRoute
            );
        }
        net.shutdown();
    }

    async fn invoke_transfer(
        state: &crate::state::AppState,
        request: &pb::TransferSipParticipantRequest,
        auth: Auth<'_>,
        codec: Codec,
    ) -> TwirpError {
        let bytes = match codec {
            Codec::Json => serde_json::to_vec(request).unwrap(),
            Codec::Protobuf => prost::Message::encode_to_vec(request),
        };
        sip(state, auth, "TransferSIPParticipant", codec, &bytes)
            .await
            .unwrap_err()
    }

    #[tokio::test]
    async fn transfer_preflight_preserves_presence_grant_and_uri_order() {
        let (state, net) = test_state().await;
        let mut token = VerifiedToken::default();
        for codec in [Codec::Json, Codec::Protobuf] {
            let mut request = pb::TransferSipParticipantRequest::default();
            assert_eq!(
                invoke_transfer(&state, &request, None, codec).await.msg,
                "Missing room name"
            );
            request.room_name = "r".into();
            assert_eq!(
                invoke_transfer(&state, &request, None, codec).await.msg,
                "Missing participant identity"
            );
            request.participant_identity = "p".into();
            assert_eq!(
                invoke_transfer(&state, &request, None, codec).await.code,
                Code::Unauthenticated
            );
            token.extra.sip.call = true;
            token.grants.video.room_admin = false;
            assert_eq!(
                invoke_transfer(&state, &request, Some(&token), codec)
                    .await
                    .code,
                Code::Unauthenticated
            );
            token.grants.video.room_admin = true;
            token.grants.video.room = "different".into();
            assert_eq!(
                invoke_transfer(&state, &request, Some(&token), codec)
                    .await
                    .code,
                Code::Unauthenticated
            );
            token.grants.video.room = "r".into();
            assert_eq!(
                invoke_transfer(&state, &request, Some(&token), codec)
                    .await
                    .msg,
                "missing transfer to"
            );
            request.transfer_to = "https://example.invalid".into();
            assert_eq!(
                invoke_transfer(&state, &request, Some(&token), codec)
                    .await
                    .msg,
                "transfer_to must be a valid SIP(s) or TEL URI (sip:, sips: or tel:)"
            );
            for uri in [
                "sip:p@example.invalid",
                "<sips:p@example.invalid>",
                "tel:+123",
                "<tel:+123>",
            ] {
                request.transfer_to = uri.into();
                let error = invoke_transfer(&state, &request, Some(&token), codec).await;
                // Actual fixed Go JSON/protobuf and both Redis profiles return this owner error.
                assert_eq!(error.code, Code::NotFound);
                assert_eq!(error.msg, "participant does not exist");
                assert!(error.meta.is_empty());
            }
        }
        net.shutdown();
    }

    #[tokio::test]
    async fn typed_sip_maps_oneofs_enums_and_nested_messages_are_not_generic_json() {
        let (state, net) = test_state().await;
        let valid = br#"{"sipTrunkId":"trunk","replace":{"headers":{"X-Test":"v"}}}"#;
        let request: pb::UpdateSipInboundTrunkRequest = decode(Codec::Json, valid).unwrap();
        assert_eq!(request.sip_trunk_id, "trunk");
        assert!(request.action.is_some());
        for body in [
            &br#"{"replace":{},"update":{}}"#[..],
            &br#"{"sip_trunk_id":12}"#[..],
            &br#"{"replace":{"headers":{"X-Test":12}}}"#[..],
        ] {
            assert_eq!(
                sip(&state, None, "UpdateSIPInboundTrunk", Codec::Json, body)
                    .await
                    .unwrap_err()
                    .code,
                Code::Malformed
            );
        }
        for body in [
            &br#"{"participantAttributes":{"k":false}}"#[..],
            &br#"{"ringingTimeout":{}}"#[..],
        ] {
            assert_eq!(
                sip(&state, None, "CreateSIPParticipant", Codec::Json, body)
                    .await
                    .unwrap_err()
                    .code,
                Code::Malformed
            );
        }
        // Fixed Go protojson DiscardUnknown skips unknown symbolic enum
        // values. The literal remains covered, with the official auth error.
        let unknown_enum = sip(
            &state,
            None,
            "CreateSIPParticipant",
            Codec::Json,
            br#"{"includeHeaders":"NOT_A_HEADER_OPTION"}"#,
        )
        .await
        .unwrap_err();
        assert_eq!(unknown_enum.code, Code::Unauthenticated);
        assert_eq!(unknown_enum.msg, "permissions denied");
        let request: pb::CreateSipParticipantRequest = decode(
            Codec::Json,
            br#"{"participant_attributes":{"k":"v"},"ringingTimeout":"1.500s"}"#,
        )
        .unwrap();
        assert_eq!(
            request.participant_attributes.get("k").map(String::as_str),
            Some("v")
        );
        assert_eq!(request.ringing_timeout.as_ref().unwrap().nanos, 500_000_000);
        let wire = prost::Message::encode_to_vec(&request);
        assert_eq!(
            decode::<pb::CreateSipParticipantRequest>(Codec::Protobuf, &wire).unwrap(),
            request
        );
        net.shutdown();
    }

    #[tokio::test]
    async fn typed_egress_and_ingress_reject_schema_errors_before_auth() {
        let (state, net) = test_state().await;
        for body in [
            &br#"{"template":{},"web":{}}"#[..],
            &br#"{"outputs":{}}"#[..],
            &br#"{"roomName":true}"#[..],
        ] {
            assert_eq!(
                egress(&state, None, "StartEgress", Codec::Json, body)
                    .await
                    .unwrap_err()
                    .code,
                Code::Malformed
            );
        }
        for body in [&br#"{"audio":[]}"#[..], &br#"{"enabled":"yes"}"#[..]] {
            assert_eq!(
                ingress(None, "CreateIngress", Codec::Json, body)
                    .unwrap_err()
                    .code,
                Code::Malformed
            );
        }
        let unknown_enum = ingress(
            None,
            "CreateIngress",
            Codec::Json,
            br#"{"inputType":"NOT_AN_INPUT"}"#,
        )
        .unwrap_err();
        assert_eq!(unknown_enum.code, Code::Unauthenticated);
        assert_eq!(unknown_enum.msg, "permissions denied");
        let ingress: pb::CreateIngressRequest = decode(
            Codec::Json,
            br#"{"inputType":"WHIP_INPUT","enabled":false}"#,
        )
        .unwrap();
        assert_eq!(ingress.enabled, Some(false));
        let egress: pb::StartEgressRequest = decode(
            Codec::Json,
            br#"{"room_name":"r","web":{"url":"https://example.invalid"}}"#,
        )
        .unwrap();
        assert!(egress.source.is_some());
        net.shutdown();
    }

    #[test]
    fn service_registry_matches_every_pinned_schema_method() {
        let schemas = [
            (
                EGRESS_METHODS,
                include_str!("../../../lk-protocol/protos/livekit_egress.proto"),
            ),
            (
                INGRESS_METHODS,
                include_str!("../../../lk-protocol/protos/livekit_ingress.proto"),
            ),
            (
                SIP_METHODS,
                include_str!("../../../lk-protocol/protos/livekit_sip.proto"),
            ),
        ];
        for (methods, schema) in schemas {
            let schema_methods: std::collections::BTreeSet<_> = schema
                .lines()
                .filter_map(|line| line.trim().strip_prefix("rpc "))
                .map(|line| line.split('(').next().unwrap().trim())
                .collect();
            assert_eq!(
                methods
                    .iter()
                    .copied()
                    .collect::<std::collections::BTreeSet<_>>(),
                schema_methods
            );
        }
    }
}

/// HTTP-level integration tests for Egress/Ingress/SIP through the full Twirp
/// router (auth middleware → body limit → CORS → path normalization → handler).
#[cfg(test)]
mod http_integration_tests {
    use super::*;
    use crate::test_support::state as test_state;
    use axum::body::{Body, to_bytes};
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    fn make_record_jwt() -> String {
        crate::auth::jwt::tests::make_token(
            r#"{"alg":"HS256"}"#,
            &serde_json::json!({
                "iss": "devkey",
                "sub": "admin",
                "exp": 99999999999_u64,
                "video": {
                    "roomRecord": true
                }
            })
            .to_string(),
            "secret",
        )
    }

    fn make_ingress_jwt() -> String {
        crate::auth::jwt::tests::make_token(
            r#"{"alg":"HS256"}"#,
            &serde_json::json!({
                "iss": "devkey",
                "sub": "admin",
                "exp": 99999999999_u64,
                "video": {
                    "ingressAdmin": true
                }
            })
            .to_string(),
            "secret",
        )
    }

    fn make_sip_jwt() -> String {
        crate::auth::jwt::tests::make_token(
            r#"{"alg":"HS256"}"#,
            &serde_json::json!({
                "iss": "devkey",
                "sub": "admin",
                "exp": 99999999999_u64,
                "sip": {
                    "admin": true,
                    "call": true
                }
            })
            .to_string(),
            "secret",
        )
    }

    async fn invoke_service(
        state: &crate::state::AppState,
        service: &str,
        method: &str,
        token: &str,
        body: serde_json::Value,
    ) -> (StatusCode, serde_json::Value) {
        let resp = crate::http::router(state.clone())
            .oneshot(
                Request::post(format!("/twirp/{service}/{method}"))
                    .header("authorization", format!("Bearer {token}"))
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status();
        let bytes = to_bytes(resp.into_body(), 1 << 20).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or_default();
        (status, json)
    }

    #[tokio::test]
    async fn egress_list_unauthenticated_via_http_returns_401() {
        let (state, net) = test_state().await;
        let resp = crate::http::router(state.clone())
            .oneshot(
                Request::post("/twirp/livekit.Egress/ListEgress")
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        state.manager().close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn egress_list_authenticated_returns_503_redis_required() {
        let (state, net) = test_state().await;
        let jwt = make_record_jwt();
        let (status, json) = invoke_service(
            &state,
            "livekit.Egress",
            "ListEgress",
            &jwt,
            serde_json::json!({}),
        )
        .await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            json["msg"].as_str(),
            Some("egress not connected (redis required)")
        );
        state.manager().close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn ingress_list_unauthenticated_via_http_returns_401() {
        let (state, net) = test_state().await;
        let resp = crate::http::router(state.clone())
            .oneshot(
                Request::post("/twirp/livekit.Ingress/ListIngress")
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        state.manager().close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn sip_list_trunk_unauthenticated_via_http_returns_401() {
        let (state, net) = test_state().await;
        let resp = crate::http::router(state.clone())
            .oneshot(
                Request::post("/twirp/livekit.SIP/ListSIPTrunk")
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        state.manager().close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn sip_list_trunk_authenticated_returns_503_redis_required() {
        let (state, net) = test_state().await;
        let jwt = make_sip_jwt();
        let (status, json) = invoke_service(
            &state,
            "livekit.SIP",
            "ListSIPTrunk",
            &jwt,
            serde_json::json!({}),
        )
        .await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            json["msg"].as_str(),
            Some("sip not connected (redis required)")
        );
        state.manager().close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn all_egress_routes_reachable_via_http() {
        let (state, net) = test_state().await;
        let jwt = make_record_jwt();
        for method in EGRESS_METHODS {
            let (status, json) = invoke_service(
                &state,
                "livekit.Egress",
                method,
                &jwt,
                serde_json::json!({}),
            )
            .await;
            // Every method must reach the service layer (not 404/bad route).
            assert_ne!(
                status,
                StatusCode::NOT_FOUND,
                "{method} must be routable via HTTP"
            );
            // Without Redis, all methods return 500 "egress not connected".
            assert_eq!(
                status,
                StatusCode::INTERNAL_SERVER_ERROR,
                "{method}: expected 500 without Redis, got {status}: {json}"
            );
        }
        state.manager().close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn all_ingress_routes_reachable_via_http() {
        let (state, net) = test_state().await;
        let jwt = make_ingress_jwt();
        for method in INGRESS_METHODS {
            let (status, json) = invoke_service(
                &state,
                "livekit.Ingress",
                method,
                &jwt,
                serde_json::json!({}),
            )
            .await;
            assert_ne!(
                status,
                StatusCode::NOT_FOUND,
                "{method} must be routable via HTTP"
            );
            assert_eq!(
                status,
                StatusCode::INTERNAL_SERVER_ERROR,
                "{method}: expected 500 without Redis, got {status}: {json}"
            );
        }
        state.manager().close_all().await;
        net.shutdown();
    }

    async fn post_ingress_raw(stream: &mut tokio::net::TcpStream, method: &str, jwt: &str) {
        use tokio::io::AsyncWriteExt;
        let body = b"{}";
        let req = format!(
            "POST /twirp/livekit.Ingress/{method} HTTP/1.1\r\nhost: localhost\r\nauthorization: Bearer {jwt}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n",
            body.len()
        );
        stream.write_all(req.as_bytes()).await.unwrap();
        stream.write_all(body).await.unwrap();
    }

    async fn read_http_response(stream: &mut tokio::net::TcpStream) -> (u16, String, String) {
        use tokio::io::AsyncReadExt;
        let mut buf: Vec<u8> = Vec::new();
        let mut tmp = [0u8; 4096];
        let header_end = loop {
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
            let n = stream.read(&mut tmp).await.unwrap();
            assert!(n > 0, "peer closed before a complete response header");
            buf.extend_from_slice(&tmp[..n]);
        };
        let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
        let status = head
            .split_whitespace()
            .nth(1)
            .unwrap()
            .parse::<u16>()
            .unwrap();
        let lower = head.to_lowercase();
        let content_length: usize = lower
            .lines()
            .find_map(|l| l.strip_prefix("content-length:"))
            .map(|v| v.trim().parse().unwrap())
            .unwrap_or(0);
        while buf.len() < header_end + content_length {
            let n = stream.read(&mut tmp).await.unwrap();
            assert!(n > 0, "peer closed before the response body completed");
            buf.extend_from_slice(&tmp[..n]);
        }
        let body =
            String::from_utf8_lossy(&buf[header_end..header_end + content_length]).into_owned();
        (status, lower, body)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ingress_no_redis_wire_reuse_after_disconnected_errors() {
        use tokio::net::{TcpListener, TcpStream};
        let (state, net) = test_state().await;
        let jwt = make_ingress_jwt();
        let router = crate::http::router(state.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await
            .unwrap();
        });

        // Repeat List after Delete to prove all four errors leave the socket reusable.
        let mut guard = TcpStream::connect(addr).await.unwrap();
        for method in [
            "CreateIngress",
            "ListIngress",
            "UpdateIngress",
            "DeleteIngress",
            "ListIngress",
        ] {
            post_ingress_raw(&mut guard, method, &jwt).await;
            let (status, head, body) = read_http_response(&mut guard).await;
            assert_eq!(status, 500, "{method}");
            assert_eq!(
                body, r#"{"code":"internal","msg":"ingress not connected (redis required)"}"#,
                "{method}"
            );
            assert!(
                !head.contains("connection: close"),
                "{method} must not send Connection: close"
            );
        }
        drop(guard);

        server.abort();
        state.manager().close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn sensitive_input_routes_answer_unimplemented_over_http() {
        let (state, net) = test_state().await;
        let jwt = make_sip_jwt();
        for method in [
            "StartSIPSensitiveInput",
            "StopSIPSensitiveInput",
            "ListSIPSensitiveInputs",
        ] {
            let (status, json) =
                invoke_service(&state, "livekit.SIP", method, &jwt, serde_json::json!({})).await;
            assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{method}");
            assert_eq!(json["code"].as_str(), Some("unimplemented"), "{method}");
            assert_eq!(
                json["msg"].as_str(),
                Some("method is not implemented"),
                "{method}"
            );
            // Upstream's middleware accepts a missing Authorization header and these handlers
            // check no grant, so the sentinel is reachable without credentials.
            let resp = crate::http::router(state.clone())
                .oneshot(
                    Request::post(format!("/twirp/livekit.SIP/{method}"))
                        .header("content-type", "application/json")
                        .body(Body::from("{}"))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::NOT_IMPLEMENTED, "{method}");
        }
        // Adding the routes must not widen bad_route into a catch-all 501.
        let (status, _) = invoke_service(
            &state,
            "livekit.SIP",
            "ListSIPSensitiveInputz",
            &jwt,
            serde_json::json!({}),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        state.manager().close_all().await;
        net.shutdown();
    }

    #[tokio::test]
    async fn all_sip_admin_routes_reachable_via_http() {
        let (state, net) = test_state().await;
        let jwt = make_sip_jwt();
        // SIP admin routes (not call routes)
        let admin_methods: Vec<&&str> = SIP_METHODS
            .iter()
            .filter(|m| **m != "CreateSIPParticipant" && **m != "TransferSIPParticipant")
            .collect();
        for method in admin_methods {
            let (status, _json) =
                invoke_service(&state, "livekit.SIP", method, &jwt, serde_json::json!({})).await;
            assert_ne!(
                status,
                StatusCode::NOT_FOUND,
                "{method} must be routable via HTTP"
            );
        }
        state.manager().close_all().await;
        net.shutdown();
    }
}

#[test]
fn egress_trace_distinguishes_v2_outputs_from_legacy_categories() {
    for (method, body, source, output) in [
        ("StartEgress", r#"{"media":{},"outputs":[{"file":{}},{"file":{}}]}"#, Some("media"), Some("multiple")),
        ("StartEgress", "{}", Some("unknown"), Some("unknown")),
        ("StartRoomCompositeEgress", r#"{"stream":{},"fileOutputs":[{},{}]}"#, None, Some("file")),
        ("StartWebEgress", r#"{"segments":{}}"#, None, Some("segments")),
        ("StartParticipantEgress", r#"{"segmentOutputs":[{}],"imageOutputs":[{}]}"#, None, Some("multiple")),
        ("StartTrackEgress", r#"{"websocketUrl":"wss://example.invalid"}"#, None, Some("*livekit.TrackEgressRequest_WebsocketUrl")),
        ("StartTrackEgress", "{}", None, None),
        ("ListEgress", "{}", None, None),
    ] {
        let fields = decode_egress(method, Codec::Json, body.as_bytes()).unwrap();
        assert_eq!((fields.source, fields.output), (source, output), "{method}");
    }
}
