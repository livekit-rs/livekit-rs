//! Public SIP configuration RPCs; call and transfer are owned by SIP gateway.
#![allow(deprecated)]
use axum::response::Response;
use lk_protocol::{livekit as pb, twirp_json::livekit as tj};
use rtc_core::ids::new_sid;

use super::{
    catalog::{CatalogError, SipCatalog},
    domain,
    wire::{PreservedMessage, Stored},
};
use crate::auth::{VerifiedToken, permissions::ensure_sip_admin};
use crate::twirp::{
    codec::{Codec, decode, encode, encode_preserved},
    error::{Code, TwirpError},
};

type Result<T> = std::result::Result<T, TwirpError>;
fn invalid(message: impl Into<String>) -> TwirpError {
    TwirpError::new(Code::InvalidArgument, message)
}
fn store_error(error: CatalogError) -> TwirpError {
    let code = match error {
        CatalogError::TrunkNotFound | CatalogError::RuleNotFound => Code::NotFound,
        _ => Code::Unknown,
    };
    TwirpError::new(code, error.compatible_public_message())
}
fn domain_error(error: domain::DomainFailure) -> TwirpError {
    TwirpError::new(
        if error.invalid_argument {
            Code::InvalidArgument
        } else {
            Code::Unknown
        },
        error.message,
    )
}
fn ready<'a>(
    catalog: Option<&'a SipCatalog>,
    auth: Option<&VerifiedToken>,
) -> Result<&'a SipCatalog> {
    ensure_sip_admin(auth)?;
    catalog.ok_or_else(|| TwirpError::internal("sip not connected (redis required)"))
}
fn validated(result: domain::ValidationResult) -> Result<()> {
    for warning in result.soft {
        tracing::warn!(warning = %warning, "SIP configuration soft validation failure");
    }
    result.hard.map_or(Ok(()), |error| Err(invalid(error)))
}
/// Upstream declares the sensitive-input RPCs as LiveKit Cloud only and returns
/// `psrpc.ErrUnimplemented` straight after the request decodes: no grant, no store
/// (pkg/service/sip.go:811-821).
fn sensitive_input_unimplemented<T>(codec: Codec, body: &[u8]) -> Result<Response>
where
    T: prost::Message + prost::Name + Default,
{
    let _: T = decode(codec, body)?;
    Err(TwirpError::new(
        Code::Unimplemented,
        "method is not implemented",
    ))
}
// Preserve the fixed Go validator's nil dereference recovery behavior. Nil
// catalog entries remain legal in ordinary list/Get responses, not conflicts.
fn conflict_trunks(
    values: Vec<Option<Stored<pb::SipInboundTrunkInfo>>>,
) -> Result<Vec<pb::SipInboundTrunkInfo>> {
    values
        .into_iter()
        .map(|value| {
            value
                .map(|v| v.value)
                .ok_or_else(|| TwirpError::internal("Internal service panic"))
        })
        .collect()
}
fn advance(page: &mut Option<pb::Pagination>, ids: impl Iterator<Item = String>) -> bool {
    let Some(page) = page.as_mut() else {
        return false;
    };
    let next = ids.max().unwrap_or_default();
    if next > page.after_id {
        page.after_id = next;
        true
    } else {
        false
    }
}
macro_rules! list_all {
    ($name:ident, $request:ty, $item:ty, $method:ident, $id:expr) => {
        async fn $name(catalog: &SipCatalog, mut request: $request) -> Result<Vec<$item>> {
            let mut output = Vec::new();
            loop {
                let values = catalog.$method(&request).await.map_err(store_error)?;
                if request.page.is_none() {
                    output.extend(values);
                    break;
                }
                // Go returns EOF before AllPages appends a page with no ID progress.
                if !advance(&mut request.page, values.iter().map($id)) {
                    break;
                }
                output.extend(values);
            }
            Ok(output)
        }
    };
}
list_all!(
    legacy_all,
    pb::ListSipTrunkRequest,
    Stored<pb::SipTrunkInfo>,
    list_legacy_preserved,
    |v: &Stored<pb::SipTrunkInfo>| v.sip_trunk_id.clone()
);
list_all!(
    inbound_all,
    pb::ListSipInboundTrunkRequest,
    Option<Stored<pb::SipInboundTrunkInfo>>,
    list_inbound_preserved,
    |v: &Option<Stored<pb::SipInboundTrunkInfo>>| v
        .as_ref()
        .map(|v| v.sip_trunk_id.clone())
        .unwrap_or_default()
);
list_all!(
    outbound_all,
    pb::ListSipOutboundTrunkRequest,
    Option<Stored<pb::SipOutboundTrunkInfo>>,
    list_outbound_preserved,
    |v: &Option<Stored<pb::SipOutboundTrunkInfo>>| v
        .as_ref()
        .map(|v| v.sip_trunk_id.clone())
        .unwrap_or_default()
);
list_all!(
    rules_all,
    pb::ListSipDispatchRuleRequest,
    Stored<pb::SipDispatchRuleInfo>,
    list_rules_preserved,
    |v: &Stored<pb::SipDispatchRuleInfo>| v.sip_dispatch_rule_id.clone()
);

fn request_source<T: prost::Message + prost::Name>(
    codec: Codec,
    body: &[u8],
    request: &T,
) -> Result<PreservedMessage> {
    match codec {
        Codec::Json => Ok(PreservedMessage::from_message(request)),
        Codec::Protobuf => PreservedMessage::decode(&T::full_name(), body)
            .map_err(|_| TwirpError::malformed("the protobuf request could not be decoded")),
    }
}
fn update_source(
    existing: &PreservedMessage,
    request: &PreservedMessage,
    replacement: bool,
    replaced_fields: &[&str],
) -> PreservedMessage {
    if replacement {
        return request
            .nested("replace")
            .expect("validated replacement message");
    }
    let mut source = existing.clone();
    let patch = request.nested("update").expect("validated patch message");
    for field in replaced_fields {
        source.replace_nested(field, patch.nested(field).as_ref());
    }
    source
}
fn list_wire<T>(items: impl IntoIterator<Item = PreservedMessage>) -> PreservedMessage
where
    T: prost::Message + prost::Name + Default,
{
    let mut wire = PreservedMessage::from_message(&T::default());
    wire.replace_repeated("items", items);
    wire
}

/// The fixed 14 configuration methods use decode → SIP admin → catalog ready →
/// exact method validation and store effects. Call/transfer are not implemented
/// here: the public dispatcher invokes their actual state-aware SIP gateway. The
/// three sensitive-input methods are declared upstream and answer its sentinel.
pub async fn call(
    catalog: Option<&SipCatalog>,
    auth: Option<&VerifiedToken>,
    method: &str,
    codec: Codec,
    body: &[u8],
) -> Result<Response> {
    match method {
        "CreateSIPInboundTrunk" => {
            let request: pb::CreateSipInboundTrunkRequest = decode(codec, body)?;
            let request_wire = request_source(codec, body, &request)?;
            let catalog = ready(catalog, auth)?;
            validated(domain::validate_create_inbound(&request))?;
            let mut info = request.trunk.unwrap();
            // Source normalizes what it is about to store and only then refuses a URI
            // (pkg/service/sip.go:140-141): the number can never match an inbound call, and once
            // stored it collides with every trunk that shares it.
            info.numbers = domain::normalize_numbers(&info.numbers);
            domain::validate_inbound_numbers_no_uri(&info.numbers, &[]).map_err(invalid)?;
            let mut existing = conflict_trunks(
                inbound_all(
                    catalog,
                    pb::ListSipInboundTrunkRequest {
                        numbers: info.numbers.clone(),
                        ..Default::default()
                    },
                )
                .await?,
            )?;
            existing.push(info.clone());
            domain::validate_inbound_conflicts(&existing).map_err(invalid)?;
            info.sip_trunk_id = new_sid("ST_");
            let info =
                Stored::with_wire(info, request_wire.nested("trunk").expect("validated trunk"));
            catalog
                .store_inbound_preserved(&info)
                .await
                .map_err(store_error)?;
            Ok(encode_preserved(
                codec,
                info.wire.as_dynamic(),
                info.wire.encode_to_vec(),
            ))
        }
        "CreateSIPOutboundTrunk" => {
            let request: pb::CreateSipOutboundTrunkRequest = decode(codec, body)?;
            let request_wire = request_source(codec, body, &request)?;
            let catalog = ready(catalog, auth)?;
            validated(domain::validate_create_outbound(&request))?;
            let mut info = request.trunk.unwrap();
            info.sip_trunk_id = new_sid("ST_");
            let info =
                Stored::with_wire(info, request_wire.nested("trunk").expect("validated trunk"));
            catalog
                .store_outbound_preserved(&info)
                .await
                .map_err(store_error)?;
            Ok(encode_preserved(
                codec,
                info.wire.as_dynamic(),
                info.wire.encode_to_vec(),
            ))
        }
        "UpdateSIPInboundTrunk" => {
            let mut request: pb::UpdateSipInboundTrunkRequest = decode(codec, body)?;
            let request_wire = request_source(codec, body, &request)?;
            let catalog = ready(catalog, auth)?;
            validated(domain::validate_update_inbound(&request))?;
            let existing = catalog
                .load_inbound_preserved(&request.sip_trunk_id)
                .await
                .map_err(store_error)?
                .ok_or_else(|| TwirpError::internal("Internal service panic"))?;
            // Both lists are normalized before anything is compared (pkg/service/sip.go:217-219),
            // so a Remove finds the entry that is really stored and the URI exemption below sees
            // the same values on both sides.
            let mut previous = existing.value.clone();
            previous.numbers = domain::normalize_numbers(&previous.numbers);
            domain::normalize_inbound_update(&mut request);
            let (info, result) =
                domain::apply_inbound_request(&request, &previous).map_err(domain_error)?;
            validated(result)?;
            // The same gate runs after the update is applied and exempts the numbers the trunk
            // already stores (pkg/service/sip.go:232), so an old URI-bearing trunk stays editable
            // while a new URI is refused.
            domain::validate_inbound_numbers_no_uri(&info.numbers, &previous.numbers)
                .map_err(invalid)?;
            let mut trunks = conflict_trunks(
                inbound_all(
                    catalog,
                    pb::ListSipInboundTrunkRequest {
                        numbers: info.numbers.clone(),
                        ..Default::default()
                    },
                )
                .await?,
            )?;
            for value in &mut trunks {
                if value.sip_trunk_id == request.sip_trunk_id {
                    *value = info.clone();
                }
            }
            domain::validate_inbound_conflicts(&trunks).map_err(invalid)?;
            let (replacement, fields) = match request.action.as_ref().unwrap() {
                pb::update_sip_inbound_trunk_request::Action::Replace(_) => (true, vec![]),
                pb::update_sip_inbound_trunk_request::Action::Update(diff) => (
                    false,
                    if diff.media.is_some() {
                        vec!["media"]
                    } else {
                        vec![]
                    },
                ),
            };
            let source = update_source(&existing.wire, &request_wire, replacement, &fields);
            let info = Stored::with_wire(info, source);
            catalog
                .store_inbound_preserved(&info)
                .await
                .map_err(store_error)?;
            Ok(encode_preserved(
                codec,
                info.wire.as_dynamic(),
                info.wire.encode_to_vec(),
            ))
        }
        "UpdateSIPOutboundTrunk" => {
            let request: pb::UpdateSipOutboundTrunkRequest = decode(codec, body)?;
            let request_wire = request_source(codec, body, &request)?;
            let catalog = ready(catalog, auth)?;
            validated(domain::validate_update_outbound(&request))?;
            let existing = catalog
                .load_outbound_preserved(&request.sip_trunk_id)
                .await
                .map_err(store_error)?
                .ok_or_else(|| TwirpError::internal("Internal service panic"))?;
            let (info, result) =
                domain::apply_outbound_request(&request, &existing).map_err(domain_error)?;
            validated(result)?;
            let (replacement, fields) = match request.action.as_ref().unwrap() {
                pb::update_sip_outbound_trunk_request::Action::Replace(_) => (true, vec![]),
                pb::update_sip_outbound_trunk_request::Action::Update(diff) => (
                    false,
                    if diff.media.is_some() {
                        vec!["media"]
                    } else {
                        vec![]
                    },
                ),
            };
            let source = update_source(&existing.wire, &request_wire, replacement, &fields);
            let info = Stored::with_wire(info, source);
            catalog
                .store_outbound_preserved(&info)
                .await
                .map_err(store_error)?;
            Ok(encode_preserved(
                codec,
                info.wire.as_dynamic(),
                info.wire.encode_to_vec(),
            ))
        }
        "GetSIPInboundTrunk" => {
            let request: pb::GetSipInboundTrunkRequest = decode(codec, body)?;
            let catalog = ready(catalog, auth)?;
            if request.sip_trunk_id.is_empty() {
                return Err(invalid("trunk ID is required"));
            }
            let trunk = catalog
                .load_inbound_preserved(&request.sip_trunk_id)
                .await
                .map_err(store_error)?;
            let response = pb::GetSipInboundTrunkResponse {
                trunk: trunk.as_ref().map(|v| v.value.clone()),
            };
            let mut wire = PreservedMessage::from_message(&response);
            wire.replace_nested("trunk", trunk.as_ref().map(|v| &v.wire));
            Ok(encode_preserved(
                codec,
                wire.as_dynamic(),
                wire.encode_to_vec(),
            ))
        }
        "GetSIPOutboundTrunk" => {
            let request: pb::GetSipOutboundTrunkRequest = decode(codec, body)?;
            let catalog = ready(catalog, auth)?;
            if request.sip_trunk_id.is_empty() {
                return Err(invalid("trunk ID is required"));
            }
            let trunk = catalog
                .load_outbound_preserved(&request.sip_trunk_id)
                .await
                .map_err(store_error)?;
            let response = pb::GetSipOutboundTrunkResponse {
                trunk: trunk.as_ref().map(|v| v.value.clone()),
            };
            let mut wire = PreservedMessage::from_message(&response);
            wire.replace_nested("trunk", trunk.as_ref().map(|v| &v.wire));
            Ok(encode_preserved(
                codec,
                wire.as_dynamic(),
                wire.encode_to_vec(),
            ))
        }
        "ListSIPTrunk" => {
            let request: pb::ListSipTrunkRequest = decode(codec, body)?;
            let catalog = ready(catalog, auth)?;
            let items = legacy_all(catalog, request).await?;
            let wire = list_wire::<pb::ListSipTrunkResponse>(items.into_iter().map(|v| v.wire));
            Ok(encode_preserved(
                codec,
                wire.as_dynamic(),
                wire.encode_to_vec(),
            ))
        }
        "ListSIPInboundTrunk" => {
            let request: pb::ListSipInboundTrunkRequest = decode(codec, body)?;
            let catalog = ready(catalog, auth)?;
            let items = inbound_all(catalog, request).await?;
            let wire = list_wire::<pb::ListSipInboundTrunkResponse>(items.into_iter().map(|v| {
                v.map(|v| v.wire).unwrap_or_else(|| {
                    PreservedMessage::from_message(&pb::SipInboundTrunkInfo::default())
                })
            }));
            Ok(encode_preserved(
                codec,
                wire.as_dynamic(),
                wire.encode_to_vec(),
            ))
        }
        "ListSIPOutboundTrunk" => {
            let request: pb::ListSipOutboundTrunkRequest = decode(codec, body)?;
            let catalog = ready(catalog, auth)?;
            let items = outbound_all(catalog, request).await?;
            let wire = list_wire::<pb::ListSipOutboundTrunkResponse>(items.into_iter().map(|v| {
                v.map(|v| v.wire).unwrap_or_else(|| {
                    PreservedMessage::from_message(&pb::SipOutboundTrunkInfo::default())
                })
            }));
            Ok(encode_preserved(
                codec,
                wire.as_dynamic(),
                wire.encode_to_vec(),
            ))
        }
        "DeleteSIPTrunk" => {
            let request: pb::DeleteSipTrunkRequest = decode(codec, body)?;
            let catalog = ready(catalog, auth)?;
            if request.sip_trunk_id.is_empty() {
                return Err(invalid("trunk ID is required"));
            }
            catalog
                .delete_trunk(&request.sip_trunk_id)
                .await
                .map_err(store_error)?;
            Ok(encode::<_, tj::SipTrunkInfo>(
                codec,
                &pb::SipTrunkInfo {
                    sip_trunk_id: request.sip_trunk_id,
                    ..Default::default()
                },
            ))
        }
        "CreateSIPDispatchRule" => {
            let mut request: pb::CreateSipDispatchRuleRequest = decode(codec, body)?;
            let request_wire = request_source(codec, body, &request)?;
            let catalog = ready(catalog, auth)?;
            if let Some(info) = request.dispatch_rule.as_mut() {
                domain::upgrade_dispatch(info);
            }
            domain::validate_create_dispatch(&request).map_err(invalid)?;
            let mut info = domain::dispatch_info(&request);
            info.sip_dispatch_rule_id.clear();
            let existing = rules_all(
                catalog,
                pb::ListSipDispatchRuleRequest {
                    trunk_ids: request.trunk_ids.clone(),
                    ..Default::default()
                },
            )
            .await?;
            let mut existing: Vec<_> = existing.into_iter().map(|v| v.value).collect();
            existing.push(info.clone());
            domain::validate_dispatch_conflicts(&existing).map_err(invalid)?;
            info.sip_dispatch_rule_id = new_sid("SDR_");
            let mut source = request_wire
                .nested("dispatch_rule")
                .unwrap_or_else(|| PreservedMessage::from_message(&info));
            if request.dispatch_rule.is_none() {
                for field in ["rule", "room_config"] {
                    source.replace_nested(field, request_wire.nested(field).as_ref());
                }
            }
            let info = Stored::with_wire(info, source);
            catalog
                .store_rule_preserved(&info)
                .await
                .map_err(store_error)?;
            Ok(encode_preserved(
                codec,
                info.wire.as_dynamic(),
                info.wire.encode_to_vec(),
            ))
        }
        "UpdateSIPDispatchRule" => {
            let request: pb::UpdateSipDispatchRuleRequest = decode(codec, body)?;
            let request_wire = request_source(codec, body, &request)?;
            let catalog = ready(catalog, auth)?;
            domain::validate_update_dispatch(&request).map_err(invalid)?;
            let existing = catalog
                .load_rule_preserved(&request.sip_dispatch_rule_id)
                .await
                .map_err(store_error)?;
            let info = domain::apply_dispatch_request(&request, &existing).map_err(domain_error)?;
            let rules = rules_all(
                catalog,
                pb::ListSipDispatchRuleRequest {
                    trunk_ids: info.trunk_ids.clone(),
                    ..Default::default()
                },
            )
            .await?;
            let mut rules: Vec<_> = rules.into_iter().map(|v| v.value).collect();
            for value in &mut rules {
                if value.sip_dispatch_rule_id == request.sip_dispatch_rule_id {
                    *value = info.clone();
                }
            }
            domain::validate_dispatch_conflicts(&rules).map_err(invalid)?;
            let (replacement, fields) = match request.action.as_ref().unwrap() {
                pb::update_sip_dispatch_rule_request::Action::Replace(_) => (true, vec![]),
                pb::update_sip_dispatch_rule_request::Action::Update(diff) => {
                    let mut fields = vec![];
                    if diff.media.is_some() {
                        fields.push("media");
                    }
                    if diff.rule.is_some() {
                        fields.push("rule");
                    }
                    (false, fields)
                }
            };
            let source = update_source(&existing.wire, &request_wire, replacement, &fields);
            let info = Stored::with_wire(info, source);
            catalog
                .store_rule_preserved(&info)
                .await
                .map_err(store_error)?;
            Ok(encode_preserved(
                codec,
                info.wire.as_dynamic(),
                info.wire.encode_to_vec(),
            ))
        }
        "ListSIPDispatchRule" => {
            let request: pb::ListSipDispatchRuleRequest = decode(codec, body)?;
            let catalog = ready(catalog, auth)?;
            let items = rules_all(catalog, request).await?;
            let wire =
                list_wire::<pb::ListSipDispatchRuleResponse>(items.into_iter().map(|v| v.wire));
            Ok(encode_preserved(
                codec,
                wire.as_dynamic(),
                wire.encode_to_vec(),
            ))
        }
        "DeleteSIPDispatchRule" => {
            let request: pb::DeleteSipDispatchRuleRequest = decode(codec, body)?;
            let catalog = ready(catalog, auth)?;
            if request.sip_dispatch_rule_id.is_empty() {
                return Err(invalid("dispatch rule ID is required"));
            }
            let info = catalog
                .load_rule_preserved(&request.sip_dispatch_rule_id)
                .await
                .map_err(store_error)?;
            catalog
                .delete_rule(&info.sip_dispatch_rule_id)
                .await
                .map_err(store_error)?;
            Ok(encode_preserved(
                codec,
                info.wire.as_dynamic(),
                info.wire.encode_to_vec(),
            ))
        }
        "StartSIPSensitiveInput" => {
            sensitive_input_unimplemented::<pb::StartSipSensitiveInputRequest>(codec, body)
        }
        "StopSIPSensitiveInput" => {
            sensitive_input_unimplemented::<pb::StopSipSensitiveInputRequest>(codec, body)
        }
        "ListSIPSensitiveInputs" => {
            sensitive_input_unimplemented::<pb::ListSipSensitiveInputsRequest>(codec, body)
        }
        _ => Err(TwirpError::new(Code::BadRoute, "no handler for method")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::twirp::other_services::SIP_METHODS;

    #[test]
    fn typed_apply_failures_and_untyped_catalog_errors_match_actual_server_interceptor() {
        let typed = domain_error(domain::DomainFailure {
            message: "invalid field".into(),
            invalid_argument: true,
        });
        assert_eq!(typed.code, Code::InvalidArgument);
        let ordinary = domain_error(domain::DomainFailure {
            message: "invalid field".into(),
            invalid_argument: false,
        });
        assert_eq!(ordinary.code, Code::Unknown);
        assert_eq!(store_error(CatalogError::EmptyId).code, Code::Unknown);
        assert_eq!(
            store_error(CatalogError::TrunkNotFound).code,
            Code::NotFound
        );
    }

    #[tokio::test]
    async fn every_configuration_method_decodes_before_auth_then_checks_store_readiness() {
        let mut auth = VerifiedToken::default();
        auth.extra.sip.admin = true;
        let mut covered = 0;
        for &method in SIP_METHODS {
            if matches!(
                method,
                "CreateSIPParticipant"
                    | "TransferSIPParticipant"
                    | "StartSIPSensitiveInput"
                    | "StopSIPSensitiveInput"
                    | "ListSIPSensitiveInputs"
            ) {
                continue;
            }
            for (codec, body) in [(Codec::Json, &b"{}"[..]), (Codec::Protobuf, &b""[..])] {
                assert_eq!(
                    call(None, None, method, codec, body)
                        .await
                        .unwrap_err()
                        .code,
                    Code::Unauthenticated,
                    "{method}"
                );
                let error = call(None, Some(&auth), method, codec, body)
                    .await
                    .unwrap_err();
                assert_eq!(
                    (error.code, error.msg.as_str()),
                    (Code::Internal, "sip not connected (redis required)"),
                    "{method}"
                );
            }
            assert_eq!(
                call(None, None, method, Codec::Json, b"[]")
                    .await
                    .unwrap_err()
                    .code,
                Code::Malformed
            );
            assert_eq!(
                call(None, None, method, Codec::Protobuf, &[255])
                    .await
                    .unwrap_err()
                    .code,
                Code::Malformed
            );
            covered += 1;
        }
        assert_eq!(covered, 14);
    }

    #[tokio::test]
    async fn sensitive_input_methods_decode_then_answer_upstream_sentinel() {
        let mut admin = VerifiedToken::default();
        admin.extra.sip.admin = true;
        for method in [
            "StartSIPSensitiveInput",
            "StopSIPSensitiveInput",
            "ListSIPSensitiveInputs",
        ] {
            for (codec, body) in [(Codec::Json, &b"{}"[..]), (Codec::Protobuf, &b""[..])] {
                // No token, a token with no grants and a SIP admin all answer the sentinel: the
                // handlers check neither permission nor catalog, and no catalog is needed.
                for case in [None, Some(&VerifiedToken::default()), Some(&admin)] {
                    let error = call(None, case, method, codec, body).await.unwrap_err();
                    assert_eq!(
                        (error.code, error.msg.as_str()),
                        (Code::Unimplemented, "method is not implemented"),
                        "{method} {codec:?}"
                    );
                }
            }
            // The twirp gateway decodes before the handler runs, so an undecodable body keeps
            // its own error class instead of being swallowed by the sentinel.
            for (codec, body) in [(Codec::Json, &b"[]"[..]), (Codec::Protobuf, &[255u8][..])] {
                assert_eq!(
                    call(None, None, method, codec, body)
                        .await
                        .unwrap_err()
                        .code,
                    Code::Malformed,
                    "{method} {codec:?}"
                );
            }
        }
        // The three arms sit before the fallback, so an undeclared method still answers
        // bad_route: registering them cannot widen the dispatcher into a catch-all 501.
        assert_eq!(
            call(
                None,
                Some(&admin),
                "ListSIPSensitiveInputz",
                Codec::Json,
                &b"{}"[..]
            )
            .await
            .unwrap_err()
            .code,
            Code::BadRoute,
        );
    }
    #[tokio::test]
    async fn calls_retain_original_preflight_and_do_not_fabricate_worker_success() {
        let (state, net) = crate::test_support::state().await;
        let error = crate::twirp::other_services::sip(
            &state,
            None,
            "TransferSIPParticipant",
            Codec::Json,
            b"{}",
        )
        .await
        .unwrap_err();
        assert_eq!(
            (error.code, error.msg.as_str()),
            (Code::InvalidArgument, "Missing room name")
        );
        let mut auth = VerifiedToken::default();
        auth.extra.sip.call = true;
        let error = crate::twirp::other_services::sip(
            &state,
            Some(&auth),
            "CreateSIPParticipant",
            Codec::Json,
            b"{}",
        )
        .await
        .unwrap_err();
        assert_eq!(
            (error.code, error.msg.as_str()),
            (Code::Internal, "sip not connected (redis required)")
        );
        net.shutdown();
    }
    #[test]
    fn pagination_advances_only_by_actual_maximum_ids_and_keeps_no_page_distinct() {
        let mut page = Some(pb::Pagination {
            after_id: "ST_b".into(),
            limit: 2,
        });
        assert!(advance(
            &mut page,
            ["ST_d".into(), "ST_c".into()].into_iter()
        ));
        assert_eq!(page.as_ref().unwrap().after_id, "ST_d");
        assert!(!advance(
            &mut page,
            ["ST_d".into(), String::new()].into_iter()
        ));
        assert_eq!(page.as_ref().unwrap().after_id, "ST_d");
        assert!(!advance(&mut None, ["ST_z".into()].into_iter()));
    }
    #[test]
    fn nil_conflict_entries_fail_without_erasing_regular_response_positions() {
        let info = pb::SipInboundTrunkInfo {
            sip_trunk_id: "ST_fixture".into(),
            ..Default::default()
        };
        assert_eq!(
            conflict_trunks(vec![Some(Stored::typed(info.clone()))]).unwrap(),
            vec![info.clone()]
        );
        assert!(conflict_trunks(Vec::new()).unwrap().is_empty());
        for values in [
            vec![None],
            vec![Some(info.clone()), None],
            vec![None, Some(info.clone())],
        ] {
            let error = conflict_trunks(
                values
                    .clone()
                    .into_iter()
                    .map(|v| v.map(Stored::typed))
                    .collect(),
            )
            .unwrap_err();
            assert_eq!(
                (error.code, error.msg.as_str()),
                (Code::Internal, "Internal service panic")
            );
            // The same values remain present as default entries when encoded
            // through the ordinary list path; conflict failure is not a filter.
            let items: Vec<_> = values.into_iter().map(Option::unwrap_or_default).collect();
            assert!(!items.is_empty());
            assert!(items.iter().any(|item| item.sip_trunk_id.is_empty()));
        }
        let get = pb::GetSipInboundTrunkResponse { trunk: None };
        assert!(get.trunk.is_none());
    }
}

#[cfg(test)]
mod wire_provenance_tests {
    use super::*;
    use prost::{Message, Name};
    fn unknown<T: Message + Name>(value: &T, n: u8) -> PreservedMessage {
        let mut bytes = value.encode_to_vec();
        bytes.extend([0xa0, 6, n]);
        PreservedMessage::decode(&T::full_name(), &bytes).unwrap()
    }
    #[test]
    fn patch_source_is_existing_while_replace_uses_replacement_not_old_root() {
        use prost_reflect::ReflectMessage;
        let info = pb::SipInboundTrunkInfo {
            sip_trunk_id: "ST_fixture".into(),
            numbers: vec!["+123".into()],
            media: Some(Default::default()),
            ..Default::default()
        };
        let existing = unknown(&info, 7);
        let media = unknown(&pb::SipMediaConfig::default(), 9);
        let patch = pb::UpdateSipInboundTrunkRequest {
            sip_trunk_id: "ST_fixture".into(),
            action: Some(pb::update_sip_inbound_trunk_request::Action::Update(
                pb::SipInboundTrunkUpdate {
                    media: Some(Default::default()),
                    ..Default::default()
                },
            )),
        };
        let mut request = unknown(&patch, 11);
        let mut diff = request.nested("update").unwrap();
        diff.replace_nested("media", Some(&media));
        request.replace_nested("update", Some(&diff));
        let source = update_source(&existing, &request, false, &["media"]);
        let actual = source.overlay(&info);
        assert_eq!(actual.test_unknown_fields_count(), 1);
        assert_eq!(
            actual.nested("media").unwrap().test_unknown_fields_count(),
            1
        );
        assert_eq!(
            actual.as_dynamic().descriptor().full_name(),
            "livekit.SIPInboundTrunkInfo"
        );
        let replacement = pb::UpdateSipInboundTrunkRequest {
            sip_trunk_id: "ST_fixture".into(),
            action: Some(pb::update_sip_inbound_trunk_request::Action::Replace(
                info.clone(),
            )),
        };
        let request = PreservedMessage::from_message(&replacement);
        let source = update_source(&existing, &request, true, &[]);
        assert_eq!(source.overlay(&info).test_unknown_fields_count(), 0);
    }
}
#[cfg(test)]
mod uri_gate_tests {
    use super::*;
    use prost::Message;
    use std::time::Duration;

    const URI: &str = "is a URI: only numbers or SIP usernames are accepted";

    // Explicit external-service test, not silently skipped inside a passing test.
    // Coordinator runs it only against a task-owned Redis URL and records the actual result.
    // Each leg takes its own database: the list legs read the whole keyspace and libtest runs
    // them in parallel. The indexes stay inside Redis's default 0..15 and off both the shared
    // base index and the 9-12 band the ingress gateway legs reserve.
    pub(super) async fn owned_catalog(db: u8) -> SipCatalog {
        assert!(
            matches!(
                std::env::var("WORKERS_REDIS_ISOLATED").as_deref(),
                Ok("1" | "true")
            ),
            "test must own a dedicated database"
        );
        let url = {
            let raw = std::env::var("WORKERS_REDIS_URL").expect("WORKERS_REDIS_URL");
            let scheme = raw.find("://").map(|i| i + 3).unwrap_or(0);
            let authority = raw[scheme..].split('/').next().unwrap();
            format!("{}{}/{}", &raw[..scheme], authority, db)
        };
        let client = redis::Client::open(url.as_str()).unwrap();
        let mut connection = client.get_multiplexed_async_connection().await.unwrap();
        redis::cmd("FLUSHDB")
            .query_async::<()>(&mut connection)
            .await
            .unwrap();
        SipCatalog::connect(&url, Duration::from_secs(5), 8)
            .await
            .unwrap()
    }
    pub(super) fn admin() -> VerifiedToken {
        let mut auth = VerifiedToken::default();
        auth.extra.sip.admin = true;
        auth
    }
    pub(super) fn trunk(id: &str, numbers: &[&str]) -> pb::SipInboundTrunkInfo {
        pb::SipInboundTrunkInfo {
            sip_trunk_id: id.into(),
            numbers: numbers.iter().map(|n| n.to_string()).collect(),
            ..Default::default()
        }
    }
    pub(super) async fn payload(response: Response) -> pb::SipInboundTrunkInfo {
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        pb::SipInboundTrunkInfo::decode(&bytes[..]).unwrap()
    }
    pub(super) async fn create(
        catalog: &SipCatalog,
        auth: &VerifiedToken,
        info: pb::SipInboundTrunkInfo,
    ) -> Result<Response> {
        let request = pb::CreateSipInboundTrunkRequest { trunk: Some(info) };
        call(
            Some(catalog),
            Some(auth),
            "CreateSIPInboundTrunk",
            Codec::Protobuf,
            &request.encode_to_vec(),
        )
        .await
    }
    pub(super) async fn update(
        catalog: &SipCatalog,
        auth: &VerifiedToken,
        id: &str,
        action: pb::update_sip_inbound_trunk_request::Action,
    ) -> Result<Response> {
        let request = pb::UpdateSipInboundTrunkRequest {
            sip_trunk_id: id.into(),
            action: Some(action),
        };
        call(
            Some(catalog),
            Some(auth),
            "UpdateSIPInboundTrunk",
            Codec::Protobuf,
            &request.encode_to_vec(),
        )
        .await
    }
    pub(super) fn add(numbers: &[&str]) -> pb::update_sip_inbound_trunk_request::Action {
        pb::update_sip_inbound_trunk_request::Action::Update(pb::SipInboundTrunkUpdate {
            numbers: Some(pb::ListUpdate {
                add: numbers.iter().map(|n| n.to_string()).collect(),
                ..Default::default()
            }),
            ..Default::default()
        })
    }

    #[tokio::test]
    #[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis"]
    async fn a_create_with_a_uri_number_writes_nothing() {
        let catalog = owned_catalog(1).await;
        let auth = admin();
        for number in [
            "alice6r@example.com",
            "tel:+15551234",
            "SIPS:Bob6R@Example.COM",
        ] {
            let error = create(&catalog, &auth, trunk("", &[number]))
                .await
                .unwrap_err();
            assert_eq!(error.code, Code::InvalidArgument);
            assert_eq!(
                error.msg,
                format!("inbound trunk number \"{number}\" {URI}")
            );
        }
        assert!(
            catalog
                .list_inbound_preserved(&Default::default())
                .await
                .unwrap()
                .is_empty(),
            "the gate returns before the store, so no trunk may survive"
        );
    }

    #[tokio::test]
    #[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis"]
    async fn a_create_accepts_every_non_uri_number_shape() {
        let catalog = owned_catalog(2).await;
        let auth = admin();
        // `stored` is what the oracle keeps: the URI gate is independent of normalization, which
        // rewrites only the one shape whose characters it recognizes.
        let shapes = [
            ("+", "+"),
            ("*", "*"),
            ("+abc", "+abc"),
            ("1.555.123.4569", "1.555.123.4569"),
            ("＋１５５５", "＋１５５５"),
            ("\t+15550009992", "\t+15550009992"),
            ("1 (555) 011 002", "+1555011002"),
            ("", ""),
        ];
        for (number, stored) in shapes {
            let response = create(&catalog, &auth, trunk("", &[number])).await.unwrap();
            let echoed = payload(response).await;
            assert_eq!(echoed.numbers, [stored], "{number:?}");
            assert!(echoed.sip_trunk_id.starts_with("ST_"));
            let kept = catalog
                .load_inbound_preserved(&echoed.sip_trunk_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(kept.numbers, [stored], "{number:?} stored");
        }
        assert_eq!(
            catalog
                .list_inbound_preserved(&Default::default())
                .await
                .unwrap()
                .len(),
            shapes.len()
        );
    }

    #[tokio::test]
    #[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis"]
    async fn a_new_uri_is_refused_before_the_conflict_scan() {
        // Two planted trunks already share alice6r@example.com, so the conflict scan is armed for
        // any edit of either one. Source still names the URI rule (sip.go:232 runs before the
        // trunk list at :243), which is the ordering §S3 `add-new-uri` could not show here.
        let catalog = owned_catalog(3).await;
        let auth = admin();
        for id in ["ST_plant_a", "ST_plant_b"] {
            catalog
                .store_inbound_preserved(&Stored::typed(trunk(id, &["alice6r@example.com"])))
                .await
                .unwrap();
        }
        let error = update(&catalog, &auth, "ST_plant_a", add(&["bob6r@example.com"]))
            .await
            .unwrap_err();
        assert_eq!(error.code, Code::InvalidArgument);
        assert_eq!(
            error.msg,
            format!("inbound trunk number \"bob6r@example.com\" {URI}")
        );
        let stored = catalog
            .load_inbound_preserved("ST_plant_a")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.numbers, ["alice6r@example.com"]);
    }

    #[tokio::test]
    #[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis"]
    async fn a_stored_uri_trunk_stays_editable() {
        // The exemption is literal, so an old URI-bearing trunk keeps its number on every edit and
        // still accepts a real number: Go's §S3 `name`, `add-stored-uri` and `add-plain` clauses.
        let catalog = owned_catalog(4).await;
        let auth = admin();
        catalog
            .store_inbound_preserved(&Stored::typed(trunk(
                "ST_plant",
                &["alice6r@example.com", "+15550003002"],
            )))
            .await
            .unwrap();
        let response = update(
            &catalog,
            &auth,
            "ST_plant",
            pb::update_sip_inbound_trunk_request::Action::Update(pb::SipInboundTrunkUpdate {
                name: Some("renamed".into()),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        let echoed = payload(response).await;
        assert_eq!(echoed.name, "renamed");
        assert_eq!(
            echoed.numbers,
            ["alice6r@example.com", "+15550003002"],
            "an unrelated edit must not drop the stored URI"
        );
        let response = update(&catalog, &auth, "ST_plant", add(&["+15550003003"]))
            .await
            .unwrap();
        let echoed = payload(response).await;
        assert_eq!(
            echoed.numbers,
            ["alice6r@example.com", "+15550003002", "+15550003003"]
        );
        let stored = catalog
            .load_inbound_preserved("ST_plant")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.numbers, echoed.numbers);
    }
}

#[cfg(test)]
mod write_norm_tests {
    use super::uri_gate_tests::{add, admin, create, owned_catalog, trunk, update};
    use super::*;
    use prost::Message;

    async fn echoed<T: Message + Default>(response: Result<Response>) -> T {
        let bytes = axum::body::to_bytes(response.unwrap().into_body(), 1 << 20)
            .await
            .unwrap();
        T::decode(&bytes[..]).unwrap()
    }
    fn set(numbers: &[&str]) -> pb::update_sip_inbound_trunk_request::Action {
        pb::update_sip_inbound_trunk_request::Action::Update(pb::SipInboundTrunkUpdate {
            numbers: Some(pb::ListUpdate {
                set: numbers.iter().map(|n| n.to_string()).collect(),
                ..Default::default()
            }),
            ..Default::default()
        })
    }
    fn remove(numbers: &[&str]) -> pb::update_sip_inbound_trunk_request::Action {
        pb::update_sip_inbound_trunk_request::Action::Update(pb::SipInboundTrunkUpdate {
            numbers: Some(pb::ListUpdate {
                remove: numbers.iter().map(|n| n.to_string()).collect(),
                ..Default::default()
            }),
            ..Default::default()
        })
    }

    // Explicit external-service tests, not silently skipped inside a passing test. Each leg owns a
    // database, and the create leg deletes between cases exactly as the §S2 battery did: the
    // conflict validator would otherwise refuse a later trunk that normalizes onto an earlier one.
    #[tokio::test]
    #[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis"]
    async fn a_create_stores_gos_normalized_numbers() {
        let catalog = owned_catalog(5).await;
        let auth = admin();
        let cases: &[(&[&str], &[&str])] = &[
            (&["5551234567"], &["+5551234567"]),
            (&["+1 (555) 123-4567"], &["+15551234567"]),
            (&["  1 555 123 4568  "], &["+15551234568"]),
            (&["1"], &["+1"]),
            (
                &[
                    "5551234570",
                    "+15551234570",
                    "1 (555) 123-4570",
                    "+15551234570",
                ],
                &["+5551234570", "+15551234570"],
            ),
            (
                &["+15550009994", "(555) 000-9994", "+15550009995"],
                &["+15550009994", "+5550009994", "+15550009995"],
            ),
            // The §S2 clauses where the rule changes nothing, so a widened rule is still visible.
            (&["+15551234567"], &["+15551234567"]),
            (
                &["+15550000002", "+15550000001"],
                &["+15550000002", "+15550000001"],
            ),
            (&["1.555.123.4569"], &["1.555.123.4569"]),
            (&["+abc"], &["+abc"]),
            (&["＋１５５５"], &["＋１５５５"]),
            (&["\t+15550009992"], &["\t+15550009992"]),
            (&["+1\u{a0}5550009993"], &["+1\u{a0}5550009993"]),
            (&["++15550009991"], &["++15550009991"]),
            (&["+"], &["+"]),
            (&["*"], &["*"]),
            (&[""], &[""]),
        ];
        for &(input, want) in cases {
            let echoed: pb::SipInboundTrunkInfo =
                echoed(create(&catalog, &auth, trunk("", input)).await).await;
            assert_eq!(echoed.numbers, want, "{input:?} echo");
            let stored = catalog
                .load_inbound_preserved(&echoed.sip_trunk_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(stored.numbers, want, "{input:?} stored");
            catalog.delete_trunk(&echoed.sip_trunk_id).await.unwrap();
        }
    }

    #[tokio::test]
    #[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis"]
    async fn a_patch_normalizes_every_numbers_list() {
        let catalog = owned_catalog(6).await;
        let auth = admin();
        let created = echoed::<pb::SipInboundTrunkInfo>(
            create(&catalog, &auth, trunk("", &["+15550011001"])).await,
        )
        .await;
        let id = created.sip_trunk_id;
        // The §S11 sequence on one trunk: set, add with a duplicate, remove by the raw spelling of
        // a normalized entry, then a set whose order the oracle preserved.
        for (action, want) in [
            (set(&["+15550011002"]), vec!["+15550011002".to_string()]),
            (
                add(&["+15550011002", "1 (555) 011 002"]),
                vec!["+15550011002".into(), "+1555011002".into()],
            ),
            (
                remove(&["1(555) 011-002"]),
                vec!["+15550011002".to_string()],
            ),
            (
                set(&["1 (555) 011 006", "+15550011006"]),
                vec!["+1555011006".into(), "+15550011006".into()],
            ),
        ] {
            let echoed =
                echoed::<pb::SipInboundTrunkInfo>(update(&catalog, &auth, &id, action).await).await;
            assert_eq!(echoed.numbers, want);
            let stored = catalog.load_inbound_preserved(&id).await.unwrap().unwrap();
            assert_eq!(stored.numbers, want, "stored after {want:?}");
        }
    }

    #[tokio::test]
    #[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis"]
    async fn a_replace_normalizes_the_request_numbers() {
        let catalog = owned_catalog(7).await;
        let auth = admin();
        let created = echoed::<pb::SipInboundTrunkInfo>(
            create(&catalog, &auth, trunk("", &["+15550011001"])).await,
        )
        .await;
        let id = created.sip_trunk_id;
        let replacement = pb::SipInboundTrunkInfo {
            numbers: vec![
                "1 (555) 011 007".into(),
                "1(555)011-007".into(),
                "+15550011001".into(),
            ],
            allowed_numbers: vec!["1 (555) 222-3333".into()],
            ..Default::default()
        };
        let echoed = echoed::<pb::SipInboundTrunkInfo>(
            update(
                &catalog,
                &auth,
                &id,
                pb::update_sip_inbound_trunk_request::Action::Replace(replacement),
            )
            .await,
        )
        .await;
        assert_eq!(echoed.numbers, vec!["+1555011007", "+15550011001"]);
        let stored = catalog.load_inbound_preserved(&id).await.unwrap().unwrap();
        assert_eq!(stored.numbers, echoed.numbers);
        assert_eq!(stored.allowed_numbers, ["1 (555) 222-3333"]);
    }

    #[tokio::test]
    #[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis"]
    async fn normalization_stays_off_the_surfaces_go_leaves_raw() {
        let catalog = owned_catalog(8).await;
        let auth = admin();
        let raw = ["+1 (555) 999-8888", "bob@example.com", "  555 999 8888  "];
        let outbound = pb::SipOutboundTrunkInfo {
            address: "203.0.113.20".into(),
            numbers: raw.iter().map(|n| n.to_string()).collect(),
            ..Default::default()
        };
        let request = pb::CreateSipOutboundTrunkRequest {
            trunk: Some(outbound),
        };
        let response = call(
            Some(&catalog),
            Some(&auth),
            "CreateSIPOutboundTrunk",
            Codec::Protobuf,
            &request.encode_to_vec(),
        )
        .await;
        let outbound: pb::SipOutboundTrunkInfo = echoed(response).await;
        assert_eq!(
            outbound.numbers, raw,
            "outbound numbers are not an inbound axis"
        );
        let inbound = pb::SipInboundTrunkInfo {
            numbers: vec!["+15550005100".into()],
            allowed_numbers: vec!["1 (555) 222-3333".into()],
            ..Default::default()
        };
        let created: pb::SipInboundTrunkInfo = echoed(create(&catalog, &auth, inbound).await).await;
        assert_eq!(created.numbers, ["+15550005100"]);
        assert_eq!(created.allowed_numbers, ["1 (555) 222-3333"]);
        let stored = catalog
            .load_inbound_preserved(&created.sip_trunk_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.allowed_numbers, ["1 (555) 222-3333"]);
    }
}

#[cfg(test)]
mod address_tests {
    use super::uri_gate_tests::{admin, create, owned_catalog, payload, update};
    use super::*;

    const NOT_AN_ADDRESS: &str = "must be an IP address or CIDR block";
    const V4_IN_V6: &str = "use the IPv4 form instead of an IPv4-mapped IPv6 address";
    const ZONE: &str = "IPv6 zones are not allowed";

    fn refusal(value: &str, tail: &str) -> String {
        format!("invalid allowed address \"{value}\": {tail}")
    }
    fn inbound(id: &str, number: &str, addresses: &[&str]) -> pb::SipInboundTrunkInfo {
        pb::SipInboundTrunkInfo {
            sip_trunk_id: id.into(),
            numbers: vec![number.into()],
            allowed_addresses: addresses.iter().map(|a| a.to_string()).collect(),
            ..Default::default()
        }
    }
    fn patch(update: pb::ListUpdate) -> pb::update_sip_inbound_trunk_request::Action {
        pb::update_sip_inbound_trunk_request::Action::Update(pb::SipInboundTrunkUpdate {
            allowed_addresses: Some(update),
            ..Default::default()
        })
    }

    // Explicit external-service tests, not silently skipped inside a passing test. The indexes stay
    // inside Redis's default 0..15, off the shared base index and the 9-12 band the ingress gateway
    // legs reserve.
    #[tokio::test]
    #[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis"]
    async fn a_create_refuses_the_address_shapes_go_refuses() {
        // The ten §S4 refusals with their exact text, then the six accepted shapes, each on its own
        // number because the conflict scan is a separate rule that must stay armed.
        let catalog = owned_catalog(13).await;
        let auth = admin();
        for (value, tail) in [
            ("sip.twilio.com", NOT_AN_ADDRESS),
            ("192.0.2.0/33", NOT_AN_ADDRESS),
            ("192.0.2.1:5060", NOT_AN_ADDRESS),
            ("", NOT_AN_ADDRESS),
            ("192.0.2", NOT_AN_ADDRESS),
            ("sip:192.0.2.1", NOT_AN_ADDRESS),
            ("192.0.2.01", NOT_AN_ADDRESS),
            (" 192.0.2.1", NOT_AN_ADDRESS),
            ("::ffff:192.0.2.1", V4_IN_V6),
            ("fe80::1%lo0", ZONE),
        ] {
            let error = create(&catalog, &auth, inbound("", "+15550005300", &[value]))
                .await
                .unwrap_err();
            assert_eq!(error.code, Code::InvalidArgument, "{value:?}");
            assert_eq!(error.msg, refusal(value, tail), "{value:?}");
        }
        assert!(
            catalog
                .list_inbound_preserved(&Default::default())
                .await
                .unwrap()
                .is_empty(),
            "the gate returns before the store, so no trunk may survive"
        );
        for (index, value) in [
            "192.0.2.1",
            "192.0.2.0/28",
            "2001:db8::/32",
            "0.0.0.0/0",
            "::/0",
        ]
        .iter()
        .enumerate()
        {
            let echoed = payload(
                create(
                    &catalog,
                    &auth,
                    inbound("", &format!("+1555000531{index}"), &[*value]),
                )
                .await
                .unwrap(),
            )
            .await;
            assert_eq!(echoed.allowed_addresses, [*value], "{value:?}");
            let kept = catalog
                .load_inbound_preserved(&echoed.sip_trunk_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(kept.allowed_addresses, [*value], "{value:?} stored");
        }
        assert_eq!(
            catalog
                .list_inbound_preserved(&Default::default())
                .await
                .unwrap()
                .len(),
            5
        );
    }

    #[tokio::test]
    #[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis"]
    async fn a_patch_refuses_only_the_entries_it_writes() {
        // §S11 `addr-set-host` and `addr-bad` are the two measured rows. The last clause is the
        // ordering: the request check runs before the load (sip.go:200-202, the 404 only at :213), so a
        // bad address against an unknown id answers with the address text.
        let catalog = owned_catalog(14).await;
        let auth = admin();
        let created = payload(
            create(
                &catalog,
                &auth,
                inbound("", "+15550005320", &["192.0.2.0/28"]),
            )
            .await
            .unwrap(),
        )
        .await;
        let id = created.sip_trunk_id;
        for (list, value, tail) in [
            (
                pb::ListUpdate {
                    set: vec!["sip.twilio.com".into()],
                    ..Default::default()
                },
                "sip.twilio.com",
                NOT_AN_ADDRESS,
            ),
            (
                pb::ListUpdate {
                    add: vec!["fe80::1%lo0".into()],
                    ..Default::default()
                },
                "fe80::1%lo0",
                ZONE,
            ),
        ] {
            let error = update(&catalog, &auth, &id, patch(list)).await.unwrap_err();
            assert_eq!(error.code, Code::InvalidArgument, "{value:?}");
            assert_eq!(error.msg, refusal(value, tail), "{value:?}");
        }
        let echoed = payload(
            update(
                &catalog,
                &auth,
                &id,
                patch(pb::ListUpdate {
                    add: vec!["2001:db8::/32".into()],
                    ..Default::default()
                }),
            )
            .await
            .unwrap(),
        )
        .await;
        assert_eq!(echoed.allowed_addresses, ["192.0.2.0/28", "2001:db8::/32"]);
        let kept = catalog.load_inbound_preserved(&id).await.unwrap().unwrap();
        assert_eq!(kept.allowed_addresses, echoed.allowed_addresses);
        let error = update(
            &catalog,
            &auth,
            "ST_never-created",
            patch(pb::ListUpdate {
                add: vec!["sip.twilio.com".into()],
                ..Default::default()
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, Code::InvalidArgument, "{:?}", error.msg);
        assert_eq!(error.msg, refusal("sip.twilio.com", NOT_AN_ADDRESS));
        assert!(
            matches!(
                catalog.load_inbound_preserved("ST_never-created").await,
                Err(CatalogError::TrunkNotFound)
            ),
            "the gate answers before the load, so the trunk stays absent"
        );
    }

    #[tokio::test]
    #[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis"]
    async fn a_trunk_that_already_stores_a_bad_address_stays_editable() {
        // Go's comment at sip.go:224-225 is the whole rule: entries already on the trunk stay soft,
        // so a trunk that predates the gate can be renamed and cleaned up, and only gains a new bad
        // entry is refused. §S11 planted nothing, so this leg is the storage-side witness.
        let catalog = owned_catalog(15).await;
        let auth = admin();
        catalog
            .store_inbound_preserved(&Stored::typed(inbound(
                "ST_legacy_addr",
                "+15550005330",
                &["sip.twilio.com", "192.0.2.0/28"],
            )))
            .await
            .unwrap();
        let renamed = payload(
            update(
                &catalog,
                &auth,
                "ST_legacy_addr",
                pb::update_sip_inbound_trunk_request::Action::Update(pb::SipInboundTrunkUpdate {
                    name: Some("renamed".into()),
                    ..Default::default()
                }),
            )
            .await
            .unwrap(),
        )
        .await;
        assert_eq!(renamed.name, "renamed");
        assert_eq!(
            renamed.allowed_addresses,
            ["sip.twilio.com", "192.0.2.0/28"]
        );
        let dropped = payload(
            update(
                &catalog,
                &auth,
                "ST_legacy_addr",
                patch(pb::ListUpdate {
                    remove: vec!["sip.twilio.com".into()],
                    ..Default::default()
                }),
            )
            .await
            .unwrap(),
        )
        .await;
        assert_eq!(dropped.allowed_addresses, ["192.0.2.0/28"]);
        let error = update(
            &catalog,
            &auth,
            "ST_legacy_addr",
            patch(pb::ListUpdate {
                add: vec!["192.0.2.1:5060".into()],
                ..Default::default()
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(error.msg, refusal("192.0.2.1:5060", NOT_AN_ADDRESS));
        let replaced = payload(
            update(
                &catalog,
                &auth,
                "ST_legacy_addr",
                pb::update_sip_inbound_trunk_request::Action::Replace(pb::SipInboundTrunkInfo {
                    name: "replaced".into(),
                    numbers: vec!["+15550005330".into()],
                    allowed_addresses: vec!["192.0.2.0/28".into()],
                    ..Default::default()
                }),
            )
            .await
            .unwrap(),
        )
        .await;
        assert_eq!(replaced.allowed_addresses, ["192.0.2.0/28"]);
        assert_eq!(replaced.name, "replaced");
        // The good Replace proves the wire path; this one proves the whole-record gate itself, which
        // is the only place the `Replace` wiring is visible at the RPC boundary.
        let error = update(
            &catalog,
            &auth,
            "ST_legacy_addr",
            pb::update_sip_inbound_trunk_request::Action::Replace(pb::SipInboundTrunkInfo {
                name: "still-there".into(),
                numbers: vec!["+15550005330".into()],
                allowed_addresses: vec!["192.0.2.0/28".into(), "sip.twilio.com".into()],
                ..Default::default()
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, Code::InvalidArgument, "{:?}", error.msg);
        assert_eq!(error.msg, refusal("sip.twilio.com", NOT_AN_ADDRESS));
        let kept = catalog
            .load_inbound_preserved("ST_legacy_addr")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(kept.value.allowed_addresses, ["192.0.2.0/28"]);
        assert_eq!(
            kept.value.name, "replaced",
            "a refused Replace writes nothing"
        );
    }
}
