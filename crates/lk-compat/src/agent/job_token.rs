//! Agent protocol v2 `CreateJobToken`: a running job asks the server to sign an access
//! token carrying the claims it names.
//!
//! Mirrors `protocol/agent/token.go` (`ParseJobTokenClaims`, `BuildJobToken`,
//! `JobTokenValidFor`) and `pkg/agent/jobtoken.go` (`authorizeJobToken`,
//! `refusedJobTokenClaim`). A refusal answers in the response's `error` field and leaves
//! the connection open; it never closes the worker.
use crate::auth::gojson::{decode_text, fold_tag};
use crate::convert::kind_detail_from_claim;
use crate::twirp::error::go_quote;
use lk_protocol::livekit as pb;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::Duration;

/// `agent.JobTokenValidFor`: the lifetime of a token a job asks for.
pub const JOB_TOKEN_VALID_FOR: Duration = Duration::from_secs(10 * 60);

/// `auth.ClaimGrants` as the job-token path reads it. Every group is optional because
/// Go's are pointers: an absent group stays absent in the issued token, while `{}`
/// marshals as `{}`. Unknown claims are dropped by the decoder, so a worker built
/// against a newer protocol still gets a token without them.
#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct JobTokenGrants {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub identity: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub name: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub kind: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub kind_details: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub video: Option<VideoClaims>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sip: Option<SipClaims>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub messaging: Option<MessagingClaims>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent: Option<AgentClaims>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inference: Option<InferenceClaims>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observability: Option<ObservabilityClaims>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_endpoint: Option<AgentEndpointClaims>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_thread: Option<AgentThreadClaims>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_database: Option<AgentDatabaseClaims>,
    // Decode the original field before serde_json::Value can collapse duplicate keys.
    #[serde(skip_serializing)]
    pub room_config: Option<pb::RoomConfiguration>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub room_preset: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub sha256: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub metadata: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub attributes: BTreeMap<String, String>,
}

// encoding/json folds only struct field names. Map keys, values and the
// embedded protojson room configuration retain their own decoding rules.
fn grant_name_matches(key: &str, field: &str) -> bool {
    key.chars()
        .map(fold_tag)
        .eq(field.chars().filter(|&c| c != '_'))
}

type Raw = serde_json::value::RawValue;

// Worker-visible errors use the original JSON spelling, including mixed case.
fn grant_type_error(raw: &Raw, target: &str, ty: &str) -> serde_json::Error {
    use serde::de::Error;
    let kind = match raw.get().as_bytes()[0] {
        b'{' => "object",
        b'[' => "array",
        b'"' => "string",
        b't' | b'f' => "bool",
        _ => "number",
    };
    serde_json::Error::custom(format!(
        "json: cannot unmarshal {kind} into {target} of type {ty}"
    ))
}

fn grant_error_message(e: serde_json::Error) -> String {
    let msg = e.to_string();
    if msg.starts_with("json: cannot unmarshal ") {
        if let Some(detail) =
            msg.strip_suffix(&format!(" at line {} column {}", e.line(), e.column()))
        {
            return detail.to_owned();
        }
    }
    msg
}

trait GrantField {
    fn apply(&mut self, raw: &Raw, path: &str) -> serde_json::Result<()>;
}

// A null leaves non-pointer scalars untouched, including on repeated keys.
macro_rules! scalar {
    ($ty:ty,$go:literal) => {
        impl GrantField for $ty {
            fn apply(&mut self, raw: &Raw, path: &str) -> serde_json::Result<()> {
                if let Some(value) = decode_text::<Option<$ty>>(raw.get().as_bytes())
                    .map_err(|_| grant_type_error(raw, path, $go))?
                {
                    *self = value;
                }
                Ok(())
            }
        }
    };
}
scalar!(String, "string");
scalar!(bool, "bool");

impl GrantField for Option<bool> {
    fn apply(&mut self, raw: &Raw, path: &str) -> serde_json::Result<()> {
        *self = serde_json::from_str(raw.get()).map_err(|_| grant_type_error(raw, path, "bool"))?;
        Ok(())
    }
}

impl GrantField for Vec<String> {
    fn apply(&mut self, raw: &Raw, path: &str) -> serde_json::Result<()> {
        let values: Option<Vec<Option<String>>> =
            decode_text(raw.get().as_bytes()).map_err(|e| {
                let Ok(items) = serde_json::from_str::<Vec<&Raw>>(raw.get()) else {
                    return grant_type_error(raw, path, "[]string");
                };
                for (i, item) in items.into_iter().enumerate() {
                    if !item.get().starts_with('"') && item.get() != "null" {
                        let field = path.trim_start_matches("Go struct field ");
                        return grant_type_error(item, &format!("{field}.{i}"), "string");
                    }
                }
                e
            })?;
        *self = values
            .unwrap_or_default()
            .into_iter()
            .map(Option::unwrap_or_default)
            .collect();
        Ok(())
    }
}

// Read in wire order so a duplicate key cannot hide an earlier type error.
impl<'de> serde::de::Visitor<'de> for GrantVisitor<'_, &mut BTreeMap<String, String>> {
    type Value = ();

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a string attribute map")
    }

    fn visit_map<M: serde::de::MapAccess<'de>>(self, mut map: M) -> Result<(), M::Error> {
        use serde::de::Error;
        while let Some((key, raw)) = map.next_entry::<&Raw, &Raw>()? {
            let key: String = decode_text(key.get().as_bytes()).map_err(M::Error::custom)?;
            let value: Option<String> = decode_text(raw.get().as_bytes()).map_err(|_| {
                M::Error::custom(grant_type_error(
                    raw,
                    &format!("{}.{key}", self.1),
                    "string",
                ))
            })?;
            self.0.insert(key, value.unwrap_or_default());
        }
        Ok(())
    }
}

impl GrantField for BTreeMap<String, String> {
    fn apply(&mut self, raw: &Raw, path: &str) -> serde_json::Result<()> {
        use serde::Deserializer;
        if raw.get() == "null" {
            self.clear();
            return Ok(());
        }
        if !raw.get().starts_with('{') {
            return Err(grant_type_error(raw, path, "map[string]string"));
        }
        serde_json::Deserializer::from_str(raw.get()).deserialize_map(GrantVisitor(self, path))
    }
}

impl GrantField for Option<pb::RoomConfiguration> {
    fn apply(&mut self, raw: &Raw, _path: &str) -> serde_json::Result<()> {
        use serde::de::Error;
        let value: Value = serde_json::from_str(raw.get())?;
        *self = if value.is_null() {
            None
        } else {
            Some(
                crate::auth::claims::decode_room_config_bytes(raw.get().as_bytes(), &value)
                    .map_err(serde_json::Error::custom)?,
            )
        };
        Ok(())
    }
}

// Go processes repeated fields in input order, merging an object into an
// existing grant pointer. Decode each occurrence before reading the next
// so an invalid earlier value cannot disappear in a JSON map.
struct GrantVisitor<'a, T>(T, &'a str);

macro_rules! read_grants {
    ($name:ident, $($field:ident),* $(,)?) => {
        impl<'de> serde::de::Visitor<'de> for GrantVisitor<'_,$name> {
            type Value = $name;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a grant object")
            }
            fn visit_map<M: serde::de::MapAccess<'de>>(mut self, mut map: M) -> Result<$name, M::Error> {
                use serde::de::Error;
                // Repair unpaired UTF-16 escapes only in the key. The roomConfig
                // value must reach its protobuf decoder unchanged.
                while let Some((key, raw)) = map.next_entry::<&Raw, &Raw>()? {
                    let key: String = decode_text(key.get().as_bytes()).map_err(M::Error::custom)?;
                    $(
                        if grant_name_matches(&key, stringify!($field)) {
                            self.0.$field.apply(raw,&format!("{}.{}",self.1,key)).map_err(|e|M::Error::custom(grant_error_message(e)))?;
                            continue;
                        }
                    )*
                }
                Ok(self.0)
            }
        }
        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                d.deserialize_map(GrantVisitor(Self::default(),"Go struct field ClaimGrants"))
            }
        }
    };
}

read_grants!(
    JobTokenGrants,
    identity,
    name,
    kind,
    kind_details,
    video,
    sip,
    messaging,
    agent,
    inference,
    observability,
    agent_endpoint,
    agent_thread,
    agent_database,
    room_config,
    room_preset,
    sha256,
    metadata,
    attributes
);

/// Pointer-valued grants are `Option<bool>` so an explicit `false` survives, as it does
/// in Go's `*bool` with `omitempty`.
macro_rules! claims {
    ($name:ident, $($field:ident : $ty:ty),* $(,)?) => {
        #[derive(Debug, Clone, Default, Serialize)]
        #[serde(rename_all = "camelCase")]
        pub struct $name {
            $(
                #[serde(skip_serializing_if = "omit")]
                pub $field: $ty,
            )*
        }
        read_grants!($name, $($field),*);
        impl GrantField for Option<$name> {
            fn apply(&mut self, raw: &Raw,path:&str) -> serde_json::Result<()> {
                use serde::Deserializer;
                *self = if raw.get() == "null" {
                    None
                } else {
                    if !raw.get().starts_with('{') {
                        let grant=match stringify!($name) {
                            "SipClaims"=>"SIP",
                            name=>name.trim_end_matches("Claims"),
                        };
                        return Err(grant_type_error(raw,path,&format!("auth.{grant}Grant")));
                    }
                    let mut d = serde_json::Deserializer::from_str(raw.get());
                    Some(d.deserialize_map(GrantVisitor(self.take().unwrap_or_default(),path))?)
                };
                Ok(())
            }
        }
    };
}
fn omit<T: PartialEq + Default>(v: &T) -> bool {
    *v == T::default()
}
claims!(
    VideoClaims,
    room_create: bool,
    room_list: bool,
    room_record: bool,
    room_admin: bool,
    room_join: bool,
    room: String,
    can_publish: Option<bool>,
    can_subscribe: Option<bool>,
    can_publish_data: Option<bool>,
    can_publish_sources: Vec<String>,
    can_update_own_metadata: Option<bool>,
    ingress_admin: bool,
    hidden: bool,
    recorder: bool,
    agent: bool,
    can_subscribe_metrics: Option<bool>,
    can_manage_agent_session: Option<bool>,
    can_receive_sensitive_data: Vec<String>,
    destination_room: String,
);
claims!(SipClaims, admin: bool, call: bool);
claims!(MessagingClaims, admin: bool, send: bool);
claims!(
    AgentClaims,
    admin: bool,
    simulation_admin: bool,
    dispatch_admin: bool,
);
claims!(InferenceClaims, perform: bool);
claims!(ObservabilityClaims, write: bool, client_write: bool);
claims!(
    AgentEndpointClaims,
    call: bool,
    agent_name: String,
    deployment: String,
);
claims!(
    AgentThreadClaims,
    all: bool,
    scope: String,
    thread_ids: Vec<String>,
    list: bool,
    create: bool,
    write: bool,
    read: bool,
    delete: bool,
    sql: bool,
);
claims!(
    AgentDatabaseClaims,
    database_ids: Vec<String>,
    read: bool,
    write: bool,
    delete: bool,
    create: bool,
    list: bool,
);

/// `protoagent.ErrClaimNotAllowed`, whose `%w` wrapping produces the text the worker
/// sees in `CreateJobTokenResponse.error`.
pub const ERR_CLAIM_NOT_ALLOWED: &str = "claim not allowed";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobTokenError {
    /// `job is not running on this worker` — the job must be one this worker runs.
    JobNotRunning,
    /// The claims were not one JSON object of the access-token shape.
    InvalidClaims(String),
    /// `claim not allowed: <claim>`, naming the first refused claim.
    ClaimNotAllowed(String),
    /// `BuildJobToken` could not sign: no such key, or a roomConfig credential refused.
    Mint(String),
}

impl std::fmt::Display for JobTokenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::JobNotRunning => f.write_str("job is not running on this worker"),
            Self::InvalidClaims(e) => write!(f, "invalid claims: {e}"),
            Self::ClaimNotAllowed(c) => write!(f, "{ERR_CLAIM_NOT_ALLOWED}: {c}"),
            Self::Mint(e) => f.write_str(e),
        }
    }
}

impl std::error::Error for JobTokenError {}

/// `protoagent.ParseJobTokenClaims`. A decoder error, anything after the object, or a
/// claim a job token never carries all refuse the request.
pub fn parse_job_token_claims(claims: &str) -> Result<JobTokenGrants, JobTokenError> {
    // Go scans the entire first value for syntax errors before decoding
    // fields, then checks for extra input only after the typed decode.
    let bytes = claims.as_bytes();
    let end = crate::go_json_scan::value_end(bytes, 0).map_err(JobTokenError::InvalidClaims)?;
    let top = &claims[crate::go_json_scan::ws(bytes, 0)..end];
    let grants = match top.as_bytes()[0] {
        b'n' => JobTokenGrants::default(),
        b'{' => serde_json::from_str(top)
            .map_err(|e| JobTokenError::InvalidClaims(grant_error_message(e)))?,
        other => {
            let kind = match other {
                b'[' => "array",
                b'"' => "string",
                b't' | b'f' => "bool",
                _ => "number",
            };
            return Err(JobTokenError::InvalidClaims(format!(
                "json: cannot unmarshal {kind} into Go value of type auth.ClaimGrants"
            )));
        }
    };
    if crate::go_json_scan::ws(bytes, end) != bytes.len() {
        return Err(JobTokenError::InvalidClaims(
            "unexpected data after claims".into(),
        ));
    }
    check_job_token_grants(&grants)?;
    Ok(grants)
}

/// `protoagent.checkJobTokenGrants`: `sha256` is what a webhook receiver accepts as the
/// hash of a body, and `video.agent` registers an agent worker.
fn check_job_token_grants(grants: &JobTokenGrants) -> Result<(), JobTokenError> {
    if !grants.sha256.is_empty() {
        return Err(JobTokenError::ClaimNotAllowed("sha256".into()));
    }
    if grants.video.as_ref().is_some_and(|v| v.agent) {
        return Err(JobTokenError::ClaimNotAllowed("video.agent".into()));
    }
    Ok(())
}

/// `pkg/agent/jobtoken.go:refusedJobTokenClaim`, in Go's switch order.
fn refused_job_token_claim(g: &JobTokenGrants) -> Option<&'static str> {
    let video = g.video.as_ref();
    let sip = g.sip.as_ref();
    let agent = g.agent.as_ref();
    let thread = g.agent_thread.as_ref();
    let database = g.agent_database.as_ref();
    if video.is_some_and(|v| v.recorder) {
        Some("video.recorder")
    } else if sip.is_some_and(|s| s.admin) {
        Some("sip.admin")
    } else if agent.is_some_and(|a| a.admin) {
        Some("agent.admin")
    } else if agent.is_some_and(|a| a.simulation_admin) {
        Some("agent.simulationAdmin")
    } else if thread.is_some_and(|t| t.all) {
        Some("agentThread.all")
    } else if database.is_some_and(|d| d.create) {
        Some("agentDatabase.create")
    } else if database.is_some_and(|d| d.list) {
        Some("agentDatabase.list")
    } else {
        None
    }
}

/// `Worker.authorizeJobToken`: every claim is allowed except the refused ones. A job
/// calls the server APIs and joins other rooms with these tokens, so they are not bound
/// to its room. The participant kind is limited to the kinds a job's participants have,
/// and kind details to the ones the worker itself was given.
pub fn authorize_job_token(
    grants: &JobTokenGrants,
    worker_kind_details: &[i32],
) -> Result<(), JobTokenError> {
    if let Some(claim) = refused_job_token_claim(grants) {
        return Err(JobTokenError::ClaimNotAllowed(claim.into()));
    }
    // A token's kind is read without regard to case.
    if !matches!(
        grants.kind.to_lowercase().as_str(),
        "" | "standard" | "agent"
    ) {
        return Err(JobTokenError::ClaimNotAllowed(format!(
            "kind {}",
            go_quote(&grants.kind)
        )));
    }
    for d in &grants.kind_details {
        // Read the way the server reads kind details from a token: an upper-case enum
        // name that the worker's own registration also carries.
        match kind_detail_from_claim(d) {
            Some(v) if worker_kind_details.contains(&v) => {}
            _ => {
                return Err(JobTokenError::ClaimNotAllowed(format!(
                    "kindDetails {}",
                    go_quote(d)
                )));
            }
        }
    }
    Ok(())
}

/// The JWT payload Go's `AccessToken.ToJWT` signs for `BuildJobToken`: the given grants
/// and nothing else, with the issuer and the times set here.
pub fn job_token_payload(
    api_key: &str,
    grants: &JobTokenGrants,
    now_s: i64,
) -> Result<Value, JobTokenError> {
    let Value::Object(mut m) = serde_json::to_value(grants)
        .map_err(|e| JobTokenError::Mint(format!("failed to encode claims: {e}")))?
    else {
        return Err(JobTokenError::Mint("no grants".into()));
    };
    if let Some(config) = &grants.room_config {
        let value = crate::auth::minter::room_config_json(config)
            .map_err(|e| JobTokenError::Mint(e.to_string()))?;
        m.insert("roomConfig".into(), value);
    }
    let exp = now_s.saturating_add(JOB_TOKEN_VALID_FOR.as_secs() as i64);
    m.insert("iss".into(), Value::String(api_key.to_string()));
    if !grants.identity.is_empty() {
        m.insert("sub".into(), Value::String(grants.identity.clone()));
    }
    m.insert("iat".into(), Value::from(now_s));
    m.insert("nbf".into(), Value::from(now_s));
    m.insert("exp".into(), Value::from(exp));
    Ok(Value::Object(m))
}

/// The whole `Worker.CreateJobToken` turn, including the response shape: success carries
/// the token and its expiry, refusal carries only `error`. `request_id` is echoed either
/// way, and a refusal is not an error at this layer.
pub fn create_job_token(
    minter: &crate::auth::TokenMinter,
    api_key: &str,
    running: bool,
    worker_kind_details: &[i32],
    req: &pb::CreateJobTokenRequest,
    now_s: i64,
) -> pb::CreateJobTokenResponse {
    let mut res = pb::CreateJobTokenResponse {
        request_id: req.request_id.clone(),
        ..Default::default()
    };
    match build_job_token(minter, api_key, running, worker_kind_details, req, now_s) {
        Ok(token) => {
            res.token = token;
            // Go computes expiresAt before ToJWT reads the clock, so it is at most a
            // second before the token's exp; one clock read makes them equal.
            res.expires_at = now_s.saturating_add(JOB_TOKEN_VALID_FOR.as_secs() as i64);
        }
        Err(e) => res.error = e.to_string(),
    }
    res
}

fn build_job_token(
    minter: &crate::auth::TokenMinter,
    api_key: &str,
    running: bool,
    worker_kind_details: &[i32],
    req: &pb::CreateJobTokenRequest,
    now_s: i64,
) -> Result<String, JobTokenError> {
    if !running {
        return Err(JobTokenError::JobNotRunning);
    }
    let grants = parse_job_token_claims(&req.claims).map_err(|e| match e {
        JobTokenError::ClaimNotAllowed(_) => JobTokenError::InvalidClaims(e.to_string()),
        other => other,
    })?;
    authorize_job_token(&grants, worker_kind_details)?;
    // A running job may request tokens after the worker's registration token expires,
    // so the mint is not bounded by that token's own validity.
    let payload = job_token_payload(api_key, &grants, now_s)?;
    // `ToJWT` refuses a roomConfig that carries credentials unless the caller opted in,
    // and the job-token path never opts in.
    minter
        .mint_payload(api_key, grants.room_config.as_ref(), &payload)
        .map_err(|e| JobTokenError::Mint(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn job_token_syntax_errors_precede_field_errors_like_go() {
        for (raw, expected) in [
            (
                r#"{"video":}"#,
                "invalid character '}' looking for beginning of value",
            ),
            (
                r#"{"identity":true,}"#,
                "invalid character '}' looking for beginning of object key string",
            ),
            (
                r#"{"video" false}"#,
                "invalid character 'f' after object key",
            ),
            (
                r#"{"name":"\q"}"#,
                r"invalid escape sequence `\q` in string",
            ),
            (
                r#"{"kindDetails":[1,]}"#,
                "invalid character ']' looking for beginning of value",
            ),
            (
                r#"{"name":truX}"#,
                "invalid character 'X' in literal true (expecting 'e')",
            ),
        ] {
            assert_eq!(
                parse_job_token_claims(raw).unwrap_err(),
                JobTokenError::InvalidClaims(expected.into())
            );
        }
    }

    #[test]
    fn job_token_unknown_surrogate_keys_do_not_mask_known_grants() {
        let g = parse_job_token_claims(
            r#"{"\ud800":true,"identity":"alice","video":{"\udc00":false,"roomJoin":true}}"#,
        )
        .unwrap();
        assert_eq!(g.identity, "alice");
        assert!(g.video.unwrap().room_join);
        assert_eq!(
            parse_job_token_claims(r#"{"video":{"\ud800":null,"agent":true}}"#)
                .unwrap_err()
                .to_string(),
            "claim not allowed: video.agent"
        );
    }

    #[test]
    fn job_token_attributes_report_first_invalid_entry_in_wire_order() {
        for (raw, expected) in [
            (
                r#"{"Attributes":{"z":1,"a":true,"z":"x"}}"#,
                "json: cannot unmarshal number into Go struct field ClaimGrants.Attributes.z of type string",
            ),
            (
                r#"{"attributes":{"a.b":[]}}"#,
                "json: cannot unmarshal array into Go struct field ClaimGrants.attributes.a.b of type string",
            ),
        ] {
            assert_eq!(
                parse_job_token_claims(raw).unwrap_err(),
                JobTokenError::InvalidClaims(expected.into())
            );
        }
        let g = parse_job_token_claims(r#"{"attributes":{"a":"foo","a":null,"\ud800":"\udc00"}}"#)
            .unwrap();
        assert_eq!(g.attributes["a"], "");
        assert_eq!(g.attributes["�"], "�");
    }

    #[test]
    fn denied_kind_errors_keep_go_claim_quoting() {
        for (raw, expected) in [
            (
                r#"{"kind":"a\u0000\u0007\u200b\u00a0中"}"#,
                r#"kind "a\x00\a\u200b\u00a0中""#,
            ),
            (
                r#"{"kindDetails":["\udb40\udc01\u007f"]}"#,
                r#"kindDetails "\U000e0001\x7f""#,
            ),
        ] {
            let err = authorize_job_token(&claims(raw), &[]).unwrap_err();
            assert_eq!(err.to_string(), format!("claim not allowed: {expected}"));
        }
    }

    #[test]
    fn job_token_grant_names_follow_go_without_folding_attribute_keys() {
        let g = claims(
            r#"{"IDENTITY":"Ada","Video":{"room":"demo"},"VIDEO":{"ROOMJOIN":true,"canPUBLISH":false,"Canſubscribe":false},"Kind":"agent","AgentThread":{"ThreadIDS":["a"]},"ATTRIBUTES":{"NAME":"A","name":"B"}}"#,
        );
        assert_eq!(
            serde_json::to_value(g).unwrap(),
            serde_json::json!({
                "identity":"Ada","kind":"agent","video":{"room":"demo","roomJoin":true,
                    "canPublish":false,"canSubscribe":false},
                "agentThread":{"threadIds":["a"]},"attributes":{"NAME":"A","name":"B"}
            })
        );
        for (raw, denied) in [
            (r#"{"Sha256":"x"}"#, "sha256"),
            (r#"{"VIDEO":{"AGENT":true}}"#, "video.agent"),
        ] {
            assert_eq!(
                parse_job_token_claims(raw).unwrap_err(),
                JobTokenError::ClaimNotAllowed(denied.into())
            );
        }
        assert!(parse_job_token_claims(r#"{"VIDEO":{"ROOMJOIN":1},"video":null}"#).is_err());
        assert!(
            claims(r#"{"video":{"room":"a"},"VIDEO":null}"#)
                .video
                .is_none()
        );
    }

    #[test]
    fn worker_claims_preserve_repaired_values_and_go_decode_order() {
        let g = claims(
            r#"{"identity":"\ud800","attributes":{"x":"\udc00"},"video":{"canPublishSources":["\ud800","camera"]}}"#,
        );
        assert_eq!(g.identity, "�");
        assert_eq!(g.attributes["x"], "�");
        assert_eq!(g.video.unwrap().can_publish_sources, ["�", "camera"]);
        for (raw, expected) in [
            ("", "EOF"),
            (
                r#"{"Video":[]}"#,
                "json: cannot unmarshal array into Go struct field ClaimGrants.Video of type auth.VideoGrant",
            ),
            (
                r#"{"video":{"rOoMjOiN":[]}}"#,
                "json: cannot unmarshal array into Go struct field ClaimGrants.video.rOoMjOiN of type bool",
            ),
            (
                r#"{"video":{"canPublishSources":[false]}}"#,
                "json: cannot unmarshal bool into ClaimGrants.video.canPublishSources.0 of type string",
            ),
            (
                r#"{"identity":0}{}"#,
                "json: cannot unmarshal number into Go struct field ClaimGrants.identity of type string",
            ),
            ("{", "unexpected EOF"),
            (
                "[]",
                "json: cannot unmarshal array into Go value of type auth.ClaimGrants",
            ),
            (r#"{"sha256":"x"}{}"#, "unexpected data after claims"),
        ] {
            assert_eq!(
                parse_job_token_claims(raw).unwrap_err(),
                JobTokenError::InvalidClaims(expected.into())
            );
        }
        assert!(parse_job_token_claims(r#"{"roomConfig":{"name":"\ud800"}}"#).is_err());
    }

    fn claims(json: &str) -> JobTokenGrants {
        parse_job_token_claims(json).expect("parse")
    }

    #[test]
    fn job_token_grants_follow_go_null_and_object_semantics() {
        let grants = claims(
            r#"{
            "identity":null,
            "video":{"roomJoin":null,"canPublish":false,"canSubscribe":null,
                     "canPublishSources":[null,"camera"]},
            "attributes":{"a":null},"agentThread":{"threadIds":null}
        }"#,
        );
        assert_eq!(
            serde_json::to_value(grants).unwrap(),
            serde_json::json!({
                "video":{"canPublish":false,"canPublishSources":["","camera"]},
                "attributes":{"a":""},"agentThread":{}
            })
        );
        for bad in [
            r#"{"video":[]}"#,
            r#"{"agentThread":[]}"#,
            r#"{"video":{"roomJoin":1}}"#,
            r#"{"video":{"canPublishSources":[false]}}"#,
            r#"{"attributes":{"a":true}}"#,
        ] {
            assert!(parse_job_token_claims(bad).is_err(), "accepted {bad}");
        }
    }

    #[test]
    fn parse_keeps_known_claims_drops_unknown_and_refuses_trailing_data() {
        let g = claims(r#"{"identity":"job-A","video":{"roomJoin":true,"canPublish":false}}"#);
        assert_eq!(g.identity, "job-A");
        // An explicit false on a pointer field is a value, not an omission.
        assert_eq!(g.video.unwrap().can_publish, Some(false));
        // `protocol` is not a grant the server knows: dropped, and the request succeeds.
        let g = claims(r#"{"identity":"job-A","protocol":99,"tenant":{"name":"x"}}"#);
        let out = job_token_payload("PA_x", &g, 1_000).unwrap();
        assert_eq!(out["identity"], "job-A");
        assert!(out.get("protocol").is_none());
        assert!(out.get("tenant").is_none());
        assert_eq!(out["exp"], 1_600);
        assert_eq!(out["iat"], 1_000);
        assert_eq!(out["nbf"], 1_000);
        assert_eq!(out["iss"], "PA_x");
        assert_eq!(out["sub"], "job-A");
        // A second value, a wrong top-level type and a bare scalar are all refusals.
        for bad in ["[]", "0", "{\"identity\":\"a\"}{\"name\":\"b\"}"] {
            assert!(parse_job_token_claims(bad).is_err(), "accepted {bad:?}");
        }
        // `{}` is a valid request: an empty grants object, and trailing whitespace is not
        // "data after claims" for Go's decoder either. `null` decodes into the struct
        // pointer without touching it, so it is an empty request too.
        assert_eq!(claims(r#"{"unknown":1e999,"identity":"x"}"#).identity, "x");
        assert_eq!(claims("{}").identity, "");
        assert_eq!(claims("{} ").identity, "");
        assert_eq!(claims("null").identity, "");
    }

    #[test]
    fn parse_refuses_the_claims_a_job_token_never_carries() {
        let cases = [
            (r#"{"sha256":"aaa="}"#, "claim not allowed: sha256"),
            (
                r#"{"video":{"agent":true}}"#,
                "claim not allowed: video.agent",
            ),
        ];
        for (json, want) in cases {
            assert_eq!(parse_job_token_claims(json).unwrap_err().to_string(), want);
        }
        // video.agent false is not a refusal, and the group still rides the token.
        let g = claims(r#"{"video":{"agent":false}}"#);
        assert!(!g.video.unwrap().agent);
    }

    #[test]
    fn authorize_refuses_each_privileged_claim_in_go_order() {
        let cases = [
            (
                r#"{"video":{"recorder":true}}"#,
                "claim not allowed: video.recorder",
            ),
            (r#"{"sip":{"admin":true}}"#, "claim not allowed: sip.admin"),
            (
                r#"{"agent":{"admin":true}}"#,
                "claim not allowed: agent.admin",
            ),
            (
                r#"{"agent":{"simulationAdmin":true}}"#,
                "claim not allowed: agent.simulationAdmin",
            ),
            (
                r#"{"agentThread":{"all":true}}"#,
                "claim not allowed: agentThread.all",
            ),
            (
                r#"{"agentDatabase":{"create":true}}"#,
                "claim not allowed: agentDatabase.create",
            ),
            (
                r#"{"agentDatabase":{"list":true}}"#,
                "claim not allowed: agentDatabase.list",
            ),
            // The first refusal wins, in the order of Go's switch.
            (
                r#"{"agent":{"admin":true},"sip":{"admin":true},"video":{"recorder":true}}"#,
                "claim not allowed: video.recorder",
            ),
        ];
        for (json, want) in cases {
            let g = claims(json);
            assert_eq!(authorize_job_token(&g, &[]).unwrap_err().to_string(), want);
        }
        // Scopes, named databases and dispatch admin are all allowed: a job needs them.
        for json in [
            r#"{"agentThread":{"scope":"srv","threadIds":["AT_1"],"list":true,"sql":true}}"#,
            r#"{"agentDatabase":{"databaseIds":["db"],"read":true,"write":true,"delete":true}}"#,
            r#"{"agent":{"dispatchAdmin":true}}"#,
            r#"{"messaging":{"admin":true,"send":true}}"#,
            r#"{"observability":{"write":true,"clientWrite":true}}"#,
            r#"{"inference":{"perform":true}}"#,
            r#"{"agentEndpoint":{"call":true,"agentName":"a","deployment":"d"}}"#,
        ] {
            let g = claims(json);
            assert!(authorize_job_token(&g, &[0, 5]).is_ok(), "refused {json}");
        }
    }

    #[test]
    fn authorize_limits_kind_to_the_kinds_of_a_jobs_participants() {
        for ok in ["", "standard", "STANDARD", "agent", "Agent"] {
            let g = claims(&format!(r#"{{"kind":"{ok}"}}"#));
            assert!(authorize_job_token(&g, &[]).is_ok(), "refused {ok:?}");
        }
        for bad in ["egress", "sip", "internal", "EGRESS"] {
            let g = claims(&format!(r#"{{"kind":"{bad}"}}"#));
            assert_eq!(
                authorize_job_token(&g, &[]).unwrap_err().to_string(),
                format!("claim not allowed: kind \"{bad}\"")
            );
        }
    }

    #[test]
    fn authorize_confines_kind_details_to_the_worker_own_set() {
        let details = claims(r#"{"kindDetails":["ſımulation","bridge_rtſp","connector_twılıo"]}"#);
        assert!(authorize_job_token(&details, &[3, 4, 5]).is_ok());
        assert_eq!(
            authorize_job_token(&details, &[3, 4])
                .unwrap_err()
                .to_string(),
            "claim not allowed: kindDetails \"ſımulation\""
        );
        // CLOUD_AGENT is 0, SIMULATION is 5; a name is read upper-case.
        let g = claims(r#"{"kindDetails":["cloud_agent","SIMULATION"]}"#);
        assert!(authorize_job_token(&g, &[0, 5]).is_ok());
        // A valid name the worker was not given is still refused.
        assert_eq!(
            authorize_job_token(&claims(r#"{"kindDetails":["FORWARDED"]}"#), &[0])
                .unwrap_err()
                .to_string(),
            "claim not allowed: kindDetails \"FORWARDED\""
        );
        // Not an enum name at all.
        assert_eq!(
            authorize_job_token(&claims(r#"{"kindDetails":["nope"]}"#), &[0, 1, 2, 3, 4, 5])
                .unwrap_err()
                .to_string(),
            "claim not allowed: kindDetails \"nope\""
        );
        assert!(authorize_job_token(&claims(r#"{"kindDetails":[]}"#), &[]).is_ok());
    }

    #[test]
    fn a_refusal_answers_in_the_response_and_keeps_the_turn_valid() {
        let minter = minter();
        let req = pb::CreateJobTokenRequest {
            request_id: "RQ_1".into(),
            job_id: "AJ_missing".into(),
            claims: r#"{"identity":"job-A"}"#.into(),
        };
        let res = create_job_token(&minter, "PA_k", false, &[], &req, 1_000);
        assert_eq!(res.request_id, "RQ_1");
        assert_eq!(res.error, "job is not running on this worker");
        assert_eq!(res.expires_at, 0);
        assert_eq!(res.token, "");

        let req = pb::CreateJobTokenRequest {
            request_id: "RQ_2".into(),
            job_id: "AJ_1".into(),
            claims: r#"{"agent":{"admin":true}}"#.into(),
        };
        let res = create_job_token(&minter, "PA_k", true, &[], &req, 1_000);
        assert_eq!(res.request_id, "RQ_2");
        assert_eq!(res.error, "claim not allowed: agent.admin");

        // `runningJobs` is consulted before the claims are even read, so an unknown job wins
        // over unparseable claims (worker.go:791-800).
        let req = pb::CreateJobTokenRequest {
            request_id: "RQ_2b".into(),
            job_id: "AJ_missing".into(),
            claims: "not json".into(),
        };
        let res = create_job_token(&minter, "PA_k", false, &[], &req, 1_000);
        assert_eq!(res.error, "job is not running on this worker");

        // A parse-time refusal beats the authorize-time one for the same group, because
        // `ParseJobTokenClaims` runs first and `checkJobTokenGrants` sees `video` before
        // `refusedJobTokenClaim` does.
        for (claims, want) in [
            (
                r#"{"sha256":"aaa=","video":{"recorder":true}}"#,
                "invalid claims: claim not allowed: sha256",
            ),
            (
                r#"{"video":{"agent":true,"recorder":true}}"#,
                "invalid claims: claim not allowed: video.agent",
            ),
        ] {
            let req = pb::CreateJobTokenRequest {
                request_id: "RQ_2c".into(),
                job_id: "AJ_1".into(),
                claims: claims.into(),
            };
            let res = create_job_token(&minter, "PA_k", true, &[], &req, 1_000);
            assert_eq!(res.error, want);
        }
    }

    #[test]
    fn an_issued_token_carries_only_the_asked_claims_and_the_server_times() {
        let minter = minter();
        let req = pb::CreateJobTokenRequest {
            request_id: "RQ_3".into(),
            job_id: "AJ_1".into(),
            claims: r#"{"identity":"job-A","name":"A","kind":"agent","video":{"room":"r1","roomJoin":true,"canPublish":true},"attributes":{"k":"v"},"video2":"drop"}"#
                .replace("\"video2\":\"drop\",", ""),
        };
        let res = create_job_token(&minter, "PA_k", true, &[], &req, 1_000);
        assert_eq!(res.error, "");
        assert_eq!(res.expires_at, 1_600);
        let claims = decode(&res.token);
        assert_eq!(claims["identity"], "job-A");
        assert_eq!(claims["sub"], "job-A");
        assert_eq!(claims["kind"], "agent");
        assert_eq!(claims["video"]["room"], "r1");
        assert_eq!(claims["attributes"]["k"], "v");
        assert_eq!(claims["iss"], "PA_k");
        assert_eq!(claims["exp"].as_i64().unwrap() - res.expires_at, 0);
        // Nothing the job did not ask for is granted.
        assert!(claims.get("sip").is_none());
        assert!(claims.get("agentEndpoint").is_none());
        assert!(claims.get("sha256").is_none());
    }

    #[test]
    fn an_unknown_api_key_refuses_instead_of_issuing_an_unsigned_token() {
        let minter = minter();
        let req = pb::CreateJobTokenRequest {
            request_id: "RQ_4".into(),
            job_id: "AJ_1".into(),
            claims: r#"{"identity":"job-A"}"#.into(),
        };
        let res = create_job_token(&minter, "PA_missing", true, &[], &req, 1_000);
        assert!(!res.error.is_empty());
        assert_eq!(res.token, "");
        assert_eq!(res.expires_at, 0);
    }

    #[test]
    fn job_room_config_uses_protojson_before_signing() {
        let signer = minter();
        let issue = |claims: &str| {
            create_job_token(
                &signer,
                "PA_k",
                true,
                &[],
                &pb::CreateJobTokenRequest {
                    claims: claims.into(),
                    ..Default::default()
                },
                1000,
            )
        };
        let ok = issue(r#"{"roomConfig":{"max_participants":5,"empty_timeout":0,"future":true}}"#);
        assert_eq!(
            decode(&ok.token)["roomConfig"],
            serde_json::json!({"maxParticipants":5})
        );
        let duplicate = issue(r#"{"roomConfig":{"maxParticipants":1,"maxParticipants":2}}"#);
        assert!(duplicate.token.is_empty());
        assert!(
            duplicate.error.starts_with("invalid claims:"),
            "{}",
            duplicate.error
        );
        let secret = issue(r#"{"roomConfig":{"egress":{"tracks":{"s3":{"secret":"fixture"}}}}}"#);
        assert!(secret.token.is_empty());
        assert_eq!(
            secret.error,
            "room configuration should not contain sensitive credentials"
        );
    }

    fn minter() -> crate::auth::TokenMinter {
        let keys =
            crate::auth::KeyStore::new(vec![("PA_k".into(), "secret-value-long-enough".into())]);
        crate::auth::TokenMinter::new(std::sync::Arc::new(keys))
    }

    fn decode(token: &str) -> Value {
        let payload = token.split('.').nth(1).expect("jwt payload");
        let body = base64_url_decode(payload);
        serde_json::from_slice(&body).unwrap()
    }

    fn base64_url_decode(s: &str) -> Vec<u8> {
        use base64::Engine;
        base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(s)
            .unwrap_or_default()
    }
}
