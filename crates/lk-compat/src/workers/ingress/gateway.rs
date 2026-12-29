//! Source-bound external Ingress gateway draft, with concrete Go URL/GUID
//! implementations and actual store/RPC/events adapters. NOT_RUN.
use super::validation::{patch, update_transcoding, validate, validate_for_serialization};
use crate::{
    auth::{VerifiedToken, permissions::ensure_ingress_admin},
    service_bus::rpc::{
        CallOptions, MethodSpec, RawRequest, RpcClient, RpcError, SelectionOptions,
    },
    whip::http_policy,
    workers::{
        io_service::IoInfo,
        preserved::WireValue,
        retry::{GenericRetry, RpcPolicy, wait_for_retry, NO_SUBSCRIBER_TIMEOUT, NO_SUBSCRIBER_INTERVAL},
        store::IoStore,
    },
};
use lk_protocol::{livekit as pb, rpc as internal};
use std::sync::Arc;
#[derive(Clone, Debug, Default)]
pub struct IngressConfig {
    pub rtmp_base_url: String,
    pub whip_base_url: String,
    pub enable_udp_url_pull: bool,
    /// `limit.*` as the join path sees them. `CreateIngress`/`UpdateIngress` run the connection limits on
    /// the request's room, identity, name and metadata, because the ingress participant joins with a token
    /// minted from exactly those values. A default (all-zero) limit gates nothing.
    pub limits: rtc_core::config::Limits,
}
pub trait IngressDeleted: Send + Sync {
    fn deleted(&self, info: pb::IngressInfo);
}
pub struct ParsedUrl {
    pub scheme: String,
    pub normalized: String,
}
pub trait GoUrlParser: Send + Sync {
    fn parse(&self, raw: &str) -> Result<ParsedUrl, RpcError>;
}
pub trait IngressIds: Send + Sync {
    fn deterministic(&self, prefix: &str, request_id: &str) -> Result<String, RpcError>;
    fn random(&self, prefix: &str) -> Result<String, RpcError>;
}
pub struct IngressAdapters {
    pub store: Option<Arc<IoStore>>,
    pub client: Option<Arc<RpcClient>>,
    pub io: Arc<IoInfo>,
    pub events: Arc<dyn IngressDeleted>,
    pub urls: Arc<dyn GoUrlParser>,
    pub ids: Arc<dyn IngressIds>,
}
pub struct IngressGateway {
    config: IngressConfig,
    store: Option<Arc<IoStore>>,
    client: Option<Arc<RpcClient>>,
    io: Arc<IoInfo>,
    events: Arc<dyn IngressDeleted>,
    urls: Arc<dyn GoUrlParser>,
    ids: Arc<dyn IngressIds>,
    policy: RpcPolicy,
}
impl IngressGateway {
    pub fn new(config: IngressConfig, adapters: IngressAdapters, policy: RpcPolicy) -> Self {
        Self {
            config,
            store: adapters.store,
            client: adapters.client,
            io: adapters.io,
            events: adapters.events,
            urls: adapters.urls,
            ids: adapters.ids,
            policy,
        }
    }
    fn grant(auth: Option<&VerifiedToken>) -> Result<(), RpcError> {
        ensure_ingress_admin(auth).map_err(|e| RpcError::new("unauthenticated", e.to_string()))
    }
    /// `IngressService.checkLimits` (`ingress.go:239-241`): the four request-carried claims Go hands to
    /// `CheckConnectLimits` (`utils.go:476-486`), measured on the *request* rather than the stored record.
    /// Go builds a bare `ClaimGrants`, so the attribute pools stay empty and the token `roomConfig` stays
    /// nil, which is why only these four can refuse here. The refusal keeps Go's `invalid_argument` code
    /// and text.
    fn check_limits(
        &self,
        room_name: &str,
        identity: &str,
        name: &str,
        metadata: &str,
    ) -> Result<(), RpcError> {
        http_policy::connect_limits_claims(identity, room_name, name, metadata, &self.config.limits)
            .map_err(|f| RpcError::new("invalid_argument", f.message))
    }
    fn store(&self) -> Result<&IoStore, RpcError> {
        self.store
            .as_deref()
            .ok_or_else(|| RpcError::new("internal", "ingress not connected (redis required)"))
    }
    fn client(&self) -> Result<&RpcClient, RpcError> {
        self.client
            .as_deref()
            .ok_or_else(|| RpcError::new("internal", "ingress not connected (redis required)"))
    }
    async fn call<Req, Resp>(
        &self,
        service: &str,
        method: &str,
        topics: Vec<String>,
        queue: bool,
        request: WireValue<Req>,
        mut options: CallOptions,
    ) -> Result<WireValue<Resp>, RpcError>
    where
        Req: prost::Message + prost::Name + Default + PartialEq + Clone,
        Resp: prost::Message + prost::Name + Default,
    {
        let client = self.client()?;
        // This helper currently serves only affinity StartIngress or queued
        // no-affinity handler methods, with fixed psrpc client defaults.
        options.selection = if queue {
            SelectionOptions {
                accept_first: true,
                affinity_timeout: Some(std::time::Duration::from_secs(1)),
                ..Default::default()
            }
        } else {
            SelectionOptions {
                affinity_timeout: Some(std::time::Duration::from_secs(1)),
                short_circuit_timeout: Some(std::time::Duration::from_millis(200)),
                ..Default::default()
            }
        };
        let spec = MethodSpec {
            service: service.into(),
            method: method.into(),
            topics,
            queue,
            require_claim: true,
        };
        let raw = RawRequest {
            message: request.message.clone(),
            raw: Arc::from(request.encode()),
        };
        let mut retry = GenericRetry::new(self.policy);
        loop {
            let mut call = options.clone();
            if let Some(timeout) = retry.timeout() {
                call.timeout = timeout;
            }
            match client.unary_raw_request::<_, Resp>(&spec, &raw, call).await {
                Ok(response) => return WireValue::decode(&response.raw).map_err(Into::into),
                Err(error) => {
                    // Active ingress handlers recheck persisted state before
                    // retrying the broker's explicit no-subscriber signal.
                    if (service == "IngressHandler" && error.is_no_subscriber())
                        || !retry.next(&error)
                    {
                        return Err(error);
                    }
                    wait_for_retry(&options, error.retry_delay()).await?;
                }
            }
        }
    }
    async fn call_active<Req>(
        &self,
        method: &str,
        id: &str,
        request: &WireValue<Req>,
        options: CallOptions,
    ) -> Result<(), RpcError>
    where
        Req: prost::Message + prost::Name + Default + PartialEq + Clone,
    {
        let deadline = std::time::Instant::now() + NO_SUBSCRIBER_TIMEOUT;
        let store = self.store()?;
        loop {
            let error = match self.call::<_, pb::IngressState>(
                "IngressHandler",
                method,
                vec![id.to_owned()],
                true,
                request.clone(),
                options.clone(),
            ).await {
                Ok(_) => return Ok(()),
                Err(error) => error,
            };
            if !error.is_no_subscriber() || std::time::Instant::now() > deadline {
                return Err(error);
            }
            let active = store.load_ingress(id).await.ok()
                .and_then(|info| info.state)
                .is_some_and(|state| matches!(state.status, 1 | 2));
            if !active || wait_for_retry(&options, NO_SUBSCRIBER_INTERVAL).await.is_err() {
                return Err(error);
            }
        }
    }

    pub async fn create(
        &self,
        auth: Option<&VerifiedToken>,
        request: WireValue<pb::CreateIngressRequest>,
        request_id: &str,
        options: CallOptions,
    ) -> Result<WireValue<pb::IngressInfo>, RpcError> {
        // Source's input dispatch precedes the common auth helper.
        let mut url = match request.message.input_type {
            0 => self.config.rtmp_base_url.clone(),
            1 => self.config.whip_base_url.clone(),
            2 => String::new(),
            _ => return Err(RpcError::new("invalid_argument", "invalid ingress type")),
        };
        Self::grant(auth)?;
        let req = &request.message;
        // Source runs the connection limits after the admin grant and before the store guard, so an
        // over-limit request is refused even where the record could never be written.
        self.check_limits(
            &req.room_name,
            &req.participant_identity,
            &req.participant_name,
            &req.participant_metadata,
        )?;
        self.store()?;
        let pull = req.input_type == pb::IngressInput::UrlInput as i32;
        if pull {
            if req.url.is_empty() {
                return Err(RpcError::new(
                    "invalid_argument",
                    "invalid ingress: missing URL parameter",
                ));
            }
            let parsed = self.urls.parse(&req.url)?;
            match parsed.scheme.as_str() {
                "http" | "https" | "srt" => {}
                "udp" if self.config.enable_udp_url_pull => {}
                "udp" => {
                    return Err(RpcError::new(
                        "invalid_argument",
                        "invalid ingress: udp url pull is not enabled",
                    ));
                }
                _ => {
                    return Err(RpcError::new(
                        "invalid_argument",
                        format!("invalid ingress: invalid url scheme {}", parsed.scheme),
                    ));
                }
            }
            url = parsed.normalized;
        }
        let info = pb::IngressInfo {
            // Each URL pull starts a separate session. Allocate once here so
            // retries of the same StartIngress RPC still share its ID.
            ingress_id: if pull {
                self.ids.random("IN_")?
            } else {
                self.ids.deterministic("IN_", request_id)?
            },
            name: req.name.clone(),
            stream_key: if pull {
                String::new()
            } else {
                self.ids.random("")?
            },
            url,
            input_type: req.input_type,
            audio: req.audio.clone(),
            video: req.video.clone(),
            enable_transcoding: req.enable_transcoding,
            room_name: req.room_name.clone(),
            participant_identity: req.participant_identity.clone(),
            participant_name: req.participant_name.clone(),
            participant_metadata: req.participant_metadata.clone(),
            state: Some(pb::IngressState::default()),
            enabled: req.enabled,
            reusable: !pull,
            ..Default::default()
        };
        if pull {
            validate(&info)?;
        } else {
            validate_for_serialization(&info)?;
        }
        let mut info = WireValue::from_message(info);
        // Go constructs a new info but directly copies the actual audio/video children.
        for field in ["audio", "video"] {
            info.wire
                .replace_nested(field, request.wire.nested(field).as_ref());
        }
        update_transcoding(&mut info.message);
        if pull {
            let mut start = WireValue::from_message(internal::StartIngressRequest {
                info: Some(info.message.clone()),
                ..Default::default()
            });
            start
                .wire
                .replace_nested("info", Some(&info.wire.overlay(&info.message)));
            self.call(
                "IngressInternal",
                "StartIngress",
                vec![],
                false,
                start,
                options,
            )
            .await
        } else {
            match self.io.create_ingress_wire_typed(info.clone()).await {
                Ok(response) => {
                    // The sidecar retains the same-source unknowns, while the typed
                    // child may have changed (for example default transcoding).
                    // Materialize current known values before extracting it.
                    if let Some(child) = response.wire.overlay(&response.message).nested("info") {
                        WireValue::decode(&child.encode_to_vec()).map_err(Into::into)
                    } else {
                        Ok(info)
                    }
                }
                Err(error) if error.is_ingress_out_of_date() => Ok(info),
                // Only the local typed sentinel is tolerated; an ordinary or
                // remote equal-text failed_precondition is not that identity.
                Err(error) => Err(error.into()),
            }
        }
    }
    pub async fn list(
        &self,
        auth: Option<&VerifiedToken>,
        request: pb::ListIngressRequest,
    ) -> Result<WireValue<pb::ListIngressResponse>, RpcError> {
        Self::grant(auth)?;
        let store = self.store()?;
        let items = if !request.ingress_id.is_empty() {
            vec![store.load_ingress_wire(&request.ingress_id).await?]
        } else {
            store.list_ingress_wire(&request.room_name).await?
        };
        let mut value = WireValue::from_message(pb::ListIngressResponse {
            items: items.iter().map(|v| v.message.clone()).collect(),
            ..Default::default()
        });
        value
            .wire
            .replace_repeated("items", items.into_iter().map(|v| v.wire));
        Ok(value)
    }
    pub async fn update(
        &self,
        auth: Option<&VerifiedToken>,
        request: WireValue<pb::UpdateIngressRequest>,
        options: CallOptions,
    ) -> Result<WireValue<pb::IngressInfo>, super::failure::IngressFailure> {
        Self::grant(auth)?;
        let req = &request.message;
        // Source checks the limits before it loads the record, so an over-limit update of an unknown or
        // non-reusable ingress reports the limit rather than the record.
        self.check_limits(
            &req.room_name,
            &req.participant_identity,
            &req.participant_name,
            &req.participant_metadata,
        )?;
        self.client()?;
        let store = self.store()?;
        let mut info = store.load_ingress_wire(&request.message.ingress_id).await?;
        // The info and its state live under separate keys, so the state can be gone while the info
        // remains: a concurrent DeleteIngress, or a create whose state write failed. Source substitutes
        // an empty state here (`ingress.go:337-341`), before the reusable check.
        let status = info
            .message
            .state
            .get_or_insert_with(pb::IngressState::default)
            .status;
        if !info.message.reusable {
            return Err(RpcError::new(
                "invalid_argument",
                "ingress is not reusable and cannot be modified",
            )
            .into());
        }
        match status {
            0 | 3 => {
                if status == 3 {
                    info.message.state.as_mut().unwrap().status = 0;
                    let update = internal::UpdateIngressStateRequest {
                        // Reset the same state key used by LoadIngress.
                        ingress_id: request.message.ingress_id.clone(),
                        state: info.message.state.clone(),
                    };
                    let mut update = WireValue::from_message(update);
                    update
                        .wire
                        .replace_nested("state", info.wire.nested("state").as_ref());
                    update.wire = update.wire.overlay(&update.message);
                    if let Err(error) = self
                        .io
                        .update_ingress_state_wire(update.message, Some(update.wire))
                        .await
                    {
                        tracing::warn!(code = error.code, "could not store ingress state");
                    }
                }
                patch(&request.message, &mut info.message)?;
            }
            1 | 2 => {
                patch(&request.message, &mut info.message)?;
                if let Err(error) = self
                    .call_active("UpdateIngress", &request.message.ingress_id, &request, options)
                    .await
                {
                    tracing::warn!(code = error.code, "could not update active ingress");
                }
            }
            _ => {}
        }
        if matches!(status, 0..=3) {
            for field in ["audio", "video"] {
                if let Some(child) = request.wire.nested(field) {
                    info.wire.replace_nested(field, Some(&child));
                }
            }
        }
        store.update_ingress_wire(&info).await?;
        Ok(info)
    }
    pub async fn delete(
        &self,
        auth: Option<&VerifiedToken>,
        request: WireValue<pb::DeleteIngressRequest>,
        options: CallOptions,
    ) -> Result<WireValue<pb::IngressInfo>, super::failure::IngressFailure> {
        Self::grant(auth)?;
        self.client()?;
        let store = self.store()?;
        let mut info = store.load_ingress_wire(&request.message.ingress_id).await?;
        // The same vanished-state shape as `update`: source substitutes an empty state, which reads as
        // inactive and so skips the live-ingress call entirely (`ingress.go:435-438`).
        let status = info
            .message
            .state
            .get_or_insert_with(pb::IngressState::default)
            .status;
        if matches!(status, 1 | 2)
            && let Err(error) = self
                .call_active("DeleteIngress", &request.message.ingress_id, &request, options)
                .await
        {
            tracing::warn!(code = error.code, "could not stop active ingress");
        }
        store.delete_ingress(&info.message).await?;
        info.message.state.as_mut().unwrap().status = 0;
        self.events.deleted(info.message.clone());
        Ok(info)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::claims::ExtraGrants;
    use crate::workers::ingress::{FixedGoUrl, FixedGuid};
    use crate::workers::io_service::{IoEvent, IoEvents, SipCallbacks};
    use futures_util::future::BoxFuture;

    struct Silent;
    impl IoEvents for Silent {
        fn notify(&self, _: IoEvent) {}
    }
    struct NoDeleted;
    impl IngressDeleted for NoDeleted {
        fn deleted(&self, _: pb::IngressInfo) {}
    }
    struct NoSip;
    impl SipCallbacks for NoSip {
        fn authenticate(
            &self,
            _: internal::GetSipTrunkAuthenticationRequest,
        ) -> BoxFuture<'_, Result<WireValue<internal::GetSipTrunkAuthenticationResponse>, RpcError>>
        {
            Box::pin(async { Err(RpcError::new("unimplemented", "unused")) })
        }
        fn evaluate(
            &self,
            _: internal::EvaluateSipDispatchRulesRequest,
        ) -> BoxFuture<'_, Result<WireValue<internal::EvaluateSipDispatchRulesResponse>, RpcError>>
        {
            Box::pin(async { Err(RpcError::new("unimplemented", "unused")) })
        }
    }

    /// A gateway with no store and no client: the connection-limit gate must refuse before either
    /// guard, so the error the caller sees identifies its position.
    fn gateway_with(
        limits: rtc_core::config::Limits,
        store: Option<Arc<IoStore>>,
    ) -> IngressGateway {
        IngressGateway::new(
            IngressConfig {
                limits,
                ..Default::default()
            },
            IngressAdapters {
                client: None,
                io: IoInfo::new(store.clone(), Arc::new(Silent), Arc::new(NoSip)),
                store,
                events: Arc::new(NoDeleted),
                urls: Arc::new(FixedGoUrl),
                ids: Arc::new(FixedGuid),
            },
            RpcPolicy::default(),
        )
    }

    fn gateway(limits: rtc_core::config::Limits) -> IngressGateway {
        gateway_with(limits, None)
    }

    fn admin() -> VerifiedToken {
        let mut token = VerifiedToken {
            grants: rtc_core::permission::Grants::default(),
            extra: ExtraGrants::default(),
            not_before: None,
            issued_at: None,
        };
        token.grants.video.ingress_admin = true;
        token
    }

    /// The battery's configured limits: 24-byte identity/room/name, 64-byte metadata.
    fn limits() -> rtc_core::config::Limits {
        rtc_core::config::Limits {
            max_room_name_length: 24,
            max_participant_identity_length: 24,
            max_participant_name_length: 24,
            max_metadata_size: Some(64),
            ..Default::default()
        }
    }

    fn create_request(
        room: &str,
        identity: &str,
        name: &str,
        metadata: &str,
    ) -> WireValue<pb::CreateIngressRequest> {
        WireValue::from_message(pb::CreateIngressRequest {
            input_type: 0,
            room_name: room.into(),
            participant_identity: identity.into(),
            participant_name: name.into(),
            participant_metadata: metadata.into(),
            ..Default::default()
        })
    }

    fn update_request(
        room: &str,
        identity: &str,
        name: &str,
        metadata: &str,
    ) -> WireValue<pb::UpdateIngressRequest> {
        WireValue::from_message(pb::UpdateIngressRequest {
            ingress_id: "IN_missing".into(),
            room_name: room.into(),
            participant_identity: identity.into(),
            participant_name: name.into(),
            participant_metadata: metadata.into(),
            ..Default::default()
        })
    }

    fn rpc(failure: crate::workers::ingress::IngressFailure) -> RpcError {
        match failure {
            crate::workers::ingress::IngressFailure::Rpc(error) => error,
            crate::workers::ingress::IngressFailure::PanicRecovery => {
                panic!("expected an ordinary Twirp error, got panic recovery")
            }
        }
    }

    #[tokio::test]
    async fn create_refuses_each_connect_limit_clause_with_gos_text() {
        let ok = "a".repeat(24);
        let long = "b".repeat(25);
        let big_meta = "c".repeat(65);
        let cases = [
            (
                "identity",
                create_request(&ok, &long, &ok, ""),
                "participant identity length exceeds limits: max length 24",
            ),
            (
                "room",
                create_request(&long, &ok, &ok, ""),
                "room name length exceeds limits: max length 24",
            ),
            (
                "name",
                create_request(&ok, &ok, &long, ""),
                "name length exceeds limits: max length 24",
            ),
            (
                "metadata",
                create_request(&ok, &ok, &ok, &big_meta),
                "metadata size exceeds limits: max size 64",
            ),
        ];
        for (clause, request, expected) in cases {
            let error = gateway(limits())
                .create(
                    Some(&admin()),
                    request,
                    "req",
                    CallOptions::new(std::time::Duration::from_secs(1)),
                )
                .await
                .expect_err(&format!("{clause} must be refused"));
            // Without the gate the next guard answers internal/"ingress not connected".
            assert_eq!(error.code, "invalid_argument", "{clause}");
            assert_eq!(error.message, expected, "{clause}");
        }
    }

    #[tokio::test]
    async fn create_refuses_every_clause_at_once_in_gos_order() {
        // Go runs the clauses in sequence, so a request that violates all four reports the identity.
        let long = "d".repeat(25);
        let error = gateway(limits())
            .create(
                Some(&admin()),
                create_request(&long, &long, &long, &"e".repeat(65)),
                "req",
                CallOptions::new(std::time::Duration::from_secs(1)),
            )
            .await
            .expect_err("must be refused");
        assert_eq!(
            error.message,
            "participant identity length exceeds limits: max length 24"
        );
    }

    #[tokio::test]
    async fn create_passes_the_boundary_and_an_unset_limit_gates_nothing() {
        let node = gateway(limits());
        let error = node
            .create(
                Some(&admin()),
                create_request(
                    &"f".repeat(24),
                    &"g".repeat(24),
                    &"h".repeat(24),
                    &"i".repeat(64),
                ),
                "req",
                CallOptions::new(std::time::Duration::from_secs(1)),
            )
            .await
            .expect_err("the gateway under test has no store");
        assert_eq!(error.code, "internal", "equality passes the clause");
        assert_eq!(error.message, "ingress not connected (redis required)");
        let unconfigured = gateway(rtc_core::config::Limits::default());
        let error = unconfigured
            .create(
                Some(&admin()),
                create_request(
                    &"j".repeat(4096),
                    &"k".repeat(4096),
                    &"l".repeat(4096),
                    &"m".repeat(4096),
                ),
                "req",
                CallOptions::new(std::time::Duration::from_secs(1)),
            )
            .await
            .expect_err("the gateway under test has no store");
        assert_eq!(
            error.message, "ingress not connected (redis required)",
            "a zero limit is unlimited, like Go"
        );
    }

    #[tokio::test]
    async fn create_rejects_even_empty_values_under_a_negative_clause() {
        // The signed limits keep Go's semantics: `Max == 0 || len <= Max` rejects every length below zero.
        let mut limits = rtc_core::config::Limits::default();
        limits.max_participant_identity_length = -1;
        let error = gateway(limits)
            .create(
                Some(&admin()),
                create_request("", "", "", ""),
                "req",
                CallOptions::new(std::time::Duration::from_secs(1)),
            )
            .await
            .expect_err("a negative limit rejects the empty identity");
        assert_eq!(
            error.message,
            "participant identity length exceeds limits: max length -1"
        );
    }

    #[tokio::test]
    async fn update_checks_limits_before_loading_the_record() {
        // Go runs checkLimits before LoadIngress (`ingress.go:322`), so an over-limit update of an
        // unknown id answers the limit, not the record lookup. Here the store/client guards are the
        // stand-in for that lookup: they must not be reached first.
        let error = gateway(limits())
            .update(
                Some(&admin()),
                update_request(
                    &"n".repeat(25),
                    &"o".repeat(25),
                    &"p".repeat(25),
                    &"q".repeat(65),
                ),
                CallOptions::new(std::time::Duration::from_secs(1)),
            )
            .await
            .err()
            .map(rpc)
            .expect("must be refused");
        assert_eq!(error.code, "invalid_argument");
        assert_eq!(
            error.message,
            "participant identity length exceeds limits: max length 24"
        );
    }

    #[tokio::test]
    async fn delete_carries_no_connection_limit_check() {
        // Go's DeleteIngress never calls checkLimits, so F5 must not add a gate there. The request
        // values are irrelevant to the outcome, which stays the missing-client guard.
        let error = gateway(limits())
            .delete(
                Some(&admin()),
                WireValue::from_message(pb::DeleteIngressRequest {
                    ingress_id: "IN_missing".into(),
                    ..Default::default()
                }),
                CallOptions::new(std::time::Duration::from_secs(1)),
            )
            .await
            .err()
            .map(rpc)
            .expect("must be refused");
        assert_eq!(error.code, "internal");
        assert_eq!(error.message, "ingress not connected (redis required)");
    }

    /// The whole database, rendered as sorted `(key, kind, value)` triples so a refusal can be shown to
    /// have written nothing. Values are hex because the ingress records hold protobuf bytes.
    async fn snapshot(c: &mut redis::aio::MultiplexedConnection) -> Vec<(String, String, String)> {
        let mut keys: Vec<String> = redis::cmd("KEYS")
            .arg("*")
            .query_async(&mut *c)
            .await
            .unwrap();
        keys.sort();
        let mut out = Vec::new();
        for key in keys {
            let kind: String = redis::cmd("TYPE")
                .arg(&key)
                .query_async(&mut *c)
                .await
                .unwrap();
            let hex = |bytes: Vec<u8>| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
            let value = match kind.as_str() {
                "string" => {
                    let raw: Option<Vec<u8>> = redis::cmd("GET")
                        .arg(&key)
                        .query_async(&mut *c)
                        .await
                        .unwrap();
                    raw.map(hex).unwrap_or_default()
                }
                "hash" => {
                    let mut fields: Vec<(Vec<u8>, Vec<u8>)> = redis::cmd("HGETALL")
                        .arg(&key)
                        .query_async(&mut *c)
                        .await
                        .unwrap();
                    fields.sort();
                    fields
                        .into_iter()
                        .map(|(f, v)| format!("{}={}", hex(f), hex(v)))
                        .collect::<Vec<_>>()
                        .join(",")
                }
                "set" => {
                    let mut members: Vec<String> = redis::cmd("SMEMBERS")
                        .arg(&key)
                        .query_async(&mut *c)
                        .await
                        .unwrap();
                    members.sort();
                    members.join(",")
                }
                other => format!("<{other}>"),
            };
            out.push((key, kind, value));
        }
        out
    }

    /// The coordinator's isolated instance, on the database this leg was handed. Each leg needs its own
    /// number because these fixtures read the whole keyspace and libtest runs them in parallel.
    async fn owned_store(db: u8) -> (Arc<IoStore>, redis::aio::MultiplexedConnection) {
        assert!(
            matches!(
                std::env::var("WORKERS_REDIS_ISOLATED").as_deref(),
                Ok("1" | "true")
            ),
            "test must own a dedicated database"
        );
        let url = {
            let raw = std::env::var("WORKERS_REDIS_URL").expect("WORKERS_REDIS_URL");
            if raw.starts_with("redis+unix://") {
                format!("{raw}?db={db}")
            } else {
                let scheme = raw.find("://").map(|i| i + 3).unwrap_or(0);
                let authority = raw[scheme..].split('/').next().unwrap();
                format!("{}{}/{}", &raw[..scheme], authority, db)
            }
        };
        let client = redis::Client::open(url.as_str()).unwrap();
        let mut connection = client.get_multiplexed_async_connection().await.unwrap();
        redis::cmd("FLUSHDB")
            .query_async::<()>(&mut connection)
            .await
            .unwrap();
        let store = Arc::new(
            IoStore::connect(
                redis::IntoConnectionInfo::into_connection_info(url)
                    .unwrap()
                    .into(),
                std::time::Duration::from_secs(3),
            )
            .await
            .unwrap(),
        );
        (store, connection)
    }

    #[tokio::test]
    #[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis"]
    async fn refused_create_and_update_write_nothing() {
        // Go answers the limit before it touches the store, so the record, its state key, the room
        // index and the stream-key index must all still hold exactly what the fixture wrote.
        let (store, mut redis) = owned_store(9).await;
        let fixture = pb::IngressInfo {
            ingress_id: "IN_f5_fixture".into(),
            room_name: "room-f5".into(),
            stream_key: "SK_f5_fixture".into(),
            input_type: 1,
            reusable: true,
            participant_identity: "participant".into(),
            state: Some(pb::IngressState::default()),
            ..Default::default()
        };
        store.store_ingress(&fixture).await.unwrap();
        let before = snapshot(&mut redis).await;
        // The snapshot must render the fixture's real keys, otherwise "unchanged" proves nothing.
        assert_eq!(
            before
                .iter()
                .map(|(key, _, _)| key.as_str())
                .collect::<Vec<_>>(),
            [
                "ingress",
                "room_{ingress}:room-f5",
                "{ingress}_state:IN_f5_fixture",
                "{ingress}_stream_key",
            ],
            "the fixture must reach the info hash, the state key, the room index and the stream key"
        );
        let node = gateway_with(limits(), Some(store.clone()));
        let options = CallOptions::new(std::time::Duration::from_secs(1));
        let error = node
            .create(
                Some(&admin()),
                create_request("room-f5", &"x".repeat(25), "name", ""),
                "req-f5",
                options.clone(),
            )
            .await
            .expect_err("an over-limit create must be refused");
        assert_eq!(error.code, "invalid_argument");
        let error = rpc(node
            .update(
                Some(&admin()),
                update_request("room-f5", &"y".repeat(25), "name", ""),
                options,
            )
            .await
            .expect_err("an over-limit update must be refused"));
        assert_eq!(error.code, "invalid_argument");
        assert_eq!(
            snapshot(&mut redis).await,
            before,
            "a refused create or update must leave every ingress key untouched"
        );
    }
    fn local_client() -> Arc<RpcClient> {
        Arc::new(RpcClient::new(local_bus(), 8).unwrap())
    }

    fn local_bus() -> Arc<crate::service_bus::local_transport::LocalTransport> {
        use crate::service_bus::{
            local_transport::LocalTransport, redis_transport::TransportLimits, wire,
        };
        let bus = LocalTransport::new(TransportLimits {
            wire: wire::WireLimits {
                encoded_bytes: 1 << 20,
                decompressed_bytes: 1 << 20,
            },
            compression: wire::CompressionPolicy::default(),
            inbox_messages: 8,
            subscriptions: 8,
            commands: 8,
            io_timeout: std::time::Duration::from_secs(1),
        })
        .unwrap();
        bus
    }

    fn node_with(store: Option<Arc<IoStore>>, client: Option<Arc<RpcClient>>) -> IngressGateway {
        IngressGateway::new(
            IngressConfig {
                limits: limits(),
                ..Default::default()
            },
            IngressAdapters {
                client,
                io: IoInfo::new(store.clone(), Arc::new(Silent), Arc::new(NoSip)),
                store,
                events: Arc::new(NoDeleted),
                urls: Arc::new(FixedGoUrl),
                ids: Arc::new(FixedGuid),
            },
            RpcPolicy::default(),
        )
    }

    #[tokio::test]
    #[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis"]
    async fn error_reset_uses_the_requested_ingress_state_key() {
        use prost::Message;
        let (store, mut redis) = owned_store(12).await;
        let info = pb::IngressInfo {
            ingress_id: "IN_record".into(),
            stream_key: "SK_record".into(),
            reusable: true,
            input_type: 1,
            room_name: "room".into(),
            participant_identity: "participant".into(),
            ..Default::default()
        };
        store.store_ingress(&info).await.unwrap();
        let id = "IN_lookup";
        redis::cmd("HSET")
            .arg("ingress")
            .arg(id)
            .arg(info.encode_to_vec())
            .query_async::<()>(&mut redis)
            .await
            .unwrap();
        for (key, status) in [(id, 3), ("IN_record", 2)] {
            let state = pb::IngressState { status, ..Default::default() };
            store.update_ingress_state(key, &state).await.unwrap();
        }
        let node = node_with(Some(store.clone()), Some(local_client()));
        node.update(
            Some(&admin()),
            update_request_for(id, "room"),
            CallOptions::new(std::time::Duration::from_secs(3)),
        )
        .await
        .unwrap();
        for (key, status) in [(id, 0), ("IN_record", 2)] {
            let stored = store.load_ingress(key).await.unwrap();
            assert_eq!(stored.state.unwrap().status, status, "{key}");
        }
    }

    #[tokio::test]
    #[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis"]
    async fn active_ingress_reloads_before_retrying_an_unanswered_handler() {
        use crate::service_bus::rpc::{RpcServer, ServerLimits};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;
        let (store, _) = owned_store(13).await;
        let id = "IN_retry";
        store.store_ingress(&pb::IngressInfo {
            ingress_id: id.into(),
            stream_key: "SK_retry".into(),
            input_type: 1,
            reusable: true,
            room_name: "room".into(),
            participant_identity: "participant".into(),
            ..Default::default()
        }).await.unwrap();
        store.update_ingress_state(id, &pb::IngressState {
            status: 2, ..Default::default()
        }).await.unwrap();
        let bus = local_bus();
        let node = node_with(Some(store.clone()), Some(Arc::new(RpcClient::new(bus.clone(), 8).unwrap())));
        let spec = |method: &str| MethodSpec {
            service: "IngressHandler".into(), method: method.into(),
            topics: vec![id.into()], queue: true, require_claim: true,
        };
        let limits = || ServerLimits {
            concurrent: 2, max_request_duration: Duration::MAX, allow_skip_claim: false,
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let server = RpcServer::register::<pb::UpdateIngressRequest, pb::IngressState, _, _>(
            bus.clone(), spec("UpdateIngress"), limits(), move |_, _| {
                let attempt = count.fetch_add(1, Ordering::SeqCst);
                async move {
                    if attempt == 0 {
                        Err(RpcError::new("psrpc.unanswered", "broker signal"))
                    } else {
                        Ok(pb::IngressState::default())
                    }
                }
            }, None,
        ).await.unwrap();
        let opts = || CallOptions::new(Duration::from_secs(3));
        let start = std::time::Instant::now();
        node.update(Some(&admin()), update_request_for(id, "changed"), opts()).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(start.elapsed() >= NO_SUBSCRIBER_INTERVAL);
        assert_eq!(store.load_ingress(id).await.unwrap().room_name, "changed");
        server.close().await;

        let count = calls.clone();
        let backend = store.clone();
        let server = RpcServer::register::<pb::DeleteIngressRequest, pb::IngressState, _, _>(
            bus, spec("DeleteIngress"), limits(), move |_, _| {
                count.fetch_add(1, Ordering::SeqCst);
                let backend = backend.clone();
                async move {
                    backend.update_ingress_state(id, &pb::IngressState::default()).await.unwrap();
                    Err(RpcError::new("psrpc.unanswered", "broker signal"))
                }
            }, None,
        ).await.unwrap();
        node.delete(Some(&admin()), delete_request_for(id), opts()).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert!(store.load_ingress(id).await.is_err());
        server.close().await;
    }

    #[tokio::test]
    #[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis"]
    async fn repeated_request_id_only_reuses_push_ingresses() {
        use crate::service_bus::rpc::{RpcServer, ServerLimits};
        use std::time::Duration;

        let (store, _) = owned_store(9).await;
        let bus = local_bus();
        let client = Arc::new(RpcClient::new(bus.clone(), 8).unwrap());
        let node = node_with(Some(store), Some(client));
        let server = RpcServer::register::<internal::StartIngressRequest, pb::IngressInfo, _, _>(
            bus,
            MethodSpec {
                service: "IngressInternal".into(),
                method: "StartIngress".into(),
                topics: vec![],
                queue: false,
                require_claim: true,
            },
            ServerLimits {
                concurrent: 2,
                max_request_duration: Duration::MAX,
                allow_skip_claim: false,
            },
            |_, request| async move { Ok(request.info.unwrap()) },
            Some(Arc::new(|_| 1.0)),
        ).await.unwrap();
        let auth = admin();
        for input_type in [0, 1, 2] {
            let create = || node.create(
                Some(&auth),
                WireValue::from_message(pb::CreateIngressRequest {
                    input_type,
                    url: "https://example.invalid/stream.m3u8".into(),
                    room_name: "room".into(),
                    participant_identity: "ingress".into(),
                    ..Default::default()
                }),
                "req_repeated",
                CallOptions::new(Duration::from_secs(5)),
            );
            let first = create().await.unwrap().message;
            let second = create().await.unwrap().message;
            assert!(first.ingress_id.starts_with("IN_"));
            assert_eq!(first.ingress_id == second.ingress_id, input_type != 2);
            assert_eq!(first.stream_key.is_empty(), input_type == 2);
        }
        server.close().await;
    }

    #[tokio::test]
    async fn unanswered_start_ingress_preserves_claim_window_and_respects_cancellation() {
        use crate::service_bus::rpc::{RpcServer, ServerLimits};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::{Duration, Instant};

        let bus = local_bus();
        let node = node_with(None, Some(Arc::new(RpcClient::new(bus.clone(), 8).unwrap())));
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let (sent, mut seen) = tokio::sync::mpsc::unbounded_channel();
        let server = RpcServer::register::<internal::StartIngressRequest, pb::IngressInfo, _, _>(
            bus,
            MethodSpec {
                service: "IngressInternal".into(),
                method: "StartIngress".into(),
                topics: vec![],
                queue: false,
                require_claim: true,
            },
            ServerLimits {
                concurrent: 2,
                max_request_duration: Duration::MAX,
                allow_skip_claim: false,
            },
            move |_, _| {
                let attempt = count.fetch_add(1, Ordering::SeqCst);
                sent.send(()).unwrap();
                async move {
                    if attempt == 1 {
                        Ok(pb::IngressInfo::default())
                    } else {
                        Err(RpcError::new("psrpc.unanswered", "broker signal"))
                    }
                }
            },
            Some(Arc::new(|_| 1.0)),
        ).await.unwrap();
        let start = |options| node.call::<_, pb::IngressInfo>(
            "IngressInternal", "StartIngress", vec![], false,
            WireValue::from_message(internal::StartIngressRequest::default()), options,
        );
        let before = Instant::now();
        start(CallOptions::new(Duration::from_secs(5))).await.unwrap();
        assert!(before.elapsed() >= Duration::from_secs(1));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        seen.recv().await.unwrap();
        seen.recv().await.unwrap();
        let options = CallOptions::new(Duration::from_secs(5));
        let cancel = options.cancel.clone();
        let (result, _) = tokio::join!(start(options), async {
            seen.recv().await.unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
            cancel.cancel();
        });
        assert_eq!(result.err().unwrap().code, "canceled");
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        server.close().await;
    }

    fn update_request_for(id: &str, room: &str) -> WireValue<pb::UpdateIngressRequest> {
        WireValue::from_message(pb::UpdateIngressRequest {
            ingress_id: id.into(),
            room_name: room.into(),
            participant_identity: "participant".into(),
            ..Default::default()
        })
    }

    fn delete_request_for(id: &str) -> WireValue<pb::DeleteIngressRequest> {
        WireValue::from_message(pb::DeleteIngressRequest {
            ingress_id: id.into(),
            ..Default::default()
        })
    }

    #[tokio::test]
    async fn missing_store_with_local_client_returns_disconnected() {
        let node = node_with(None, Some(local_client()));
        let options = CallOptions::new(std::time::Duration::from_secs(1));
        let update = node
            .update(
                Some(&admin()),
                update_request_for("IN_none", "room"),
                options.clone(),
            )
            .await;
        let delete = node
            .delete(Some(&admin()), delete_request_for("IN_none"), options)
            .await;
        for result in [update, delete] {
            let error = rpc(result.err().expect("missing store must fail"));
            assert_eq!(error.code, "internal");
            assert_eq!(error.message, "ingress not connected (redis required)");
        }
    }

    #[tokio::test]
    #[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis"]
    async fn update_substitutes_a_vanished_state_and_writes_no_state_key() {
        use prost::Message as _;
        let (store, mut redis) = owned_store(10).await;
        let seeded = pb::IngressInfo {
            ingress_id: "IN_f6_update".into(),
            room_name: "room-f6".into(),
            url: "rtmp://host/app".into(),
            input_type: 1,
            stream_key: "SK_f6_update".into(),
            participant_identity: "participant".into(),
            reusable: true,
            state: None,
            ..Default::default()
        };
        store.store_ingress(&seeded).await.unwrap();
        redis::cmd("DEL")
            .arg(format!("{{ingress}}_state:{}", seeded.ingress_id))
            .query_async::<()>(&mut redis)
            .await
            .unwrap();
        let before = snapshot(&mut redis).await;
        assert!(
            !before
                .iter()
                .any(|(key, _, _)| key.ends_with("IN_f6_update")),
            "the fixture must reach the record without a state key: {before:?}"
        );
        let node = node_with(Some(store.clone()), Some(local_client()));
        let got = node
            .update(
                Some(&admin()),
                update_request_for("IN_f6_update", "room-f6"),
                CallOptions::new(std::time::Duration::from_secs(1)),
            )
            .await
            .expect("a record whose state key is gone updates like an inactive one");
        assert_eq!(got.message.state, Some(pb::IngressState::default()));
        // The typed message alone would pass on a response that drops the field entirely, which is not
        // what Go's body says.
        let on_wire =
            pb::IngressInfo::decode(got.wire.overlay(&got.message).encode_to_vec().as_slice())
                .expect("the response encodes");
        assert_eq!(
            on_wire.state,
            Some(pb::IngressState::default()),
            "the substituted state must reach the wire as an empty field"
        );
        let after = snapshot(&mut redis).await;
        assert!(
            !after
                .iter()
                .any(|(key, _, _)| key.ends_with("IN_f6_update")),
            "an update must not write the state key it never read: {after:?}"
        );
    }

    #[tokio::test]
    #[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis"]
    async fn delete_substitutes_a_vanished_state_and_finishes_the_cleanup() {
        let (store, mut redis) = owned_store(11).await;
        let seeded = pb::IngressInfo {
            ingress_id: "IN_f6_delete".into(),
            room_name: "room-f6".into(),
            url: "https://host/live.m3u8".into(),
            input_type: 2,
            participant_identity: "participant".into(),
            reusable: false,
            state: None,
            ..Default::default()
        };
        store.store_ingress(&seeded).await.unwrap();
        redis::cmd("DEL")
            .arg(format!("{{ingress}}_state:{}", seeded.ingress_id))
            .query_async::<()>(&mut redis)
            .await
            .unwrap();
        assert_eq!(store.list_ingress_wire("").await.unwrap().len(), 1);
        let node = node_with(Some(store.clone()), Some(local_client()));
        let got = node
            .delete(
                Some(&admin()),
                delete_request_for("IN_f6_delete"),
                CallOptions::new(std::time::Duration::from_secs(1)),
            )
            .await
            .expect("a record whose state key is gone still deletes");
        assert_eq!(got.message.state, Some(pb::IngressState::default()));
        assert_eq!(got.message.ingress_id, "IN_f6_delete");
        assert_eq!(
            store.list_ingress_wire("").await.unwrap().len(),
            0,
            "the deleted record must disappear from an unfiltered ListIngress too"
        );
        let after = snapshot(&mut redis).await;
        assert!(
            !after
                .iter()
                .any(|(key, _, value)| key.ends_with("IN_f6_delete")
                    || value.contains("IN_f6_delete")),
            "the delete must leave no index behind: {after:?}"
        );
    }

    #[tokio::test]
    #[ignore = "requires coordinator-owned WORKERS_REDIS_URL isolated Redis"]
    async fn undecodable_state_bytes_stay_a_store_failure() {
        let (store, mut redis) = owned_store(12).await;
        let seeded = pb::IngressInfo {
            ingress_id: "IN_f6_garbage".into(),
            room_name: "room-f6".into(),
            url: "rtmp://host/app".into(),
            input_type: 1,
            stream_key: "SK_f6_garbage".into(),
            participant_identity: "participant".into(),
            reusable: true,
            state: None,
            ..Default::default()
        };
        store.store_ingress(&seeded).await.unwrap();
        redis::cmd("DEL")
            .arg(format!("{{ingress}}_state:{}", seeded.ingress_id))
            .query_async::<()>(&mut redis)
            .await
            .unwrap();
        // A state key that exists but does not parse is a store fault, not the absent-key case.
        redis::cmd("SET")
            .arg("{ingress}_state:IN_f6_garbage")
            .arg(&[0xffu8; 8][..])
            .query_async::<()>(&mut redis)
            .await
            .unwrap();
        let node = node_with(Some(store), Some(local_client()));
        let error = rpc(node
            .update(
                Some(&admin()),
                update_request_for("IN_f6_garbage", "room-f6"),
                CallOptions::new(std::time::Duration::from_secs(1)),
            )
            .await
            .expect_err("undecodable stored state must not be substituted away"));
        assert_eq!(error.code, "unknown");
        assert!(
            error.message.contains("wire-format"),
            "the store's own decode failure must survive: {}",
            error.message
        );
    }
}
