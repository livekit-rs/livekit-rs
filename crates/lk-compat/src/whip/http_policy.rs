//! Source-order HTTP policy, intended for actual axum handlers after auth middleware.
//! Pure results are NOT a successful media backend or stand-alone nativeWHIP support.
use axum::http::{HeaderMap, StatusCode};
use rtc_core::{config::Limits, permission::Grants, session::JoinParams};
#[derive(Clone, Debug)]
pub struct Failure {
    pub status: StatusCode,
    pub message: String,
}
fn fail(status: StatusCode, message: impl Into<String>) -> Failure {
    Failure {
        status,
        message: message.into(),
    }
}
/// Absent/nil video has a different source error than present video lacking roomJoin.
pub fn principal(
    grants: Option<&Grants>,
    has_video: bool,
    create: bool,
    limits: &Limits,
) -> Result<(), Failure> {
    let grants = grants.filter(|_| has_video).ok_or_else(|| {
        fail(
            StatusCode::UNAUTHORIZED,
            "no permissions to access the room",
        )
    })?;
    if !grants.video.room_join {
        return Err(fail(StatusCode::UNAUTHORIZED, "permissions denied"));
    }
    if grants.video.room.is_empty() {
        return Err(fail(StatusCode::UNAUTHORIZED, "room name cannot be empty"));
    }
    if create {
        let max = limits.max_room_name_length;
        if !rtc_core::config::signed_byte_length_allowed(max, grants.video.room.len()) {
            return Err(fail(
                StatusCode::BAD_REQUEST,
                format!("room name length exceeds limits: max length {max}"),
            ));
        }
        if grants.identity.is_empty() {
            return Err(fail(StatusCode::BAD_REQUEST, "identity cannot be empty"));
        }
        let max = limits.max_participant_identity_length;
        if !rtc_core::config::signed_byte_length_allowed(max, grants.identity.len()) {
            return Err(fail(
                StatusCode::BAD_REQUEST,
                format!("participant identity length exceeds limits: max length {max}"),
            ));
        }
    } else if grants.identity.is_empty() {
        return Err(fail(
            StatusCode::UNAUTHORIZED,
            "participant identity cannot be empty",
        ));
    }
    Ok(())
}
/// The participant-name claim of `CheckConnectLimits` (`utils.go:482-483`) at the position the WHIP handler
/// runs the whole function (`whipservice.go:138`): after the identity and room-name gates of `principal`
/// (`utils.go:476-480`) and one claim before the metadata. `CheckParticipantNameLength` (`config.go:460-461`)
/// treats a zero limit as unlimited and passes on equality, and the field is a signed `int`, so a negative
/// limit rejects every name including the absent one. Go formats the answer with its own limit
/// (`fmt.Errorf("%w: max length %d", ErrNameExceedsLimits, …)`, `errors.go:29`) as `InvalidArgument`
/// (HTTP 400), and measures `len(grants.Name)` in bytes.
pub fn participant_name(grants: &Grants, limits: &Limits) -> Result<(), Failure> {
    participant_name_length(&grants.name, limits)
}

fn participant_name_length(name: &str, limits: &Limits) -> Result<(), Failure> {
    let max = limits.max_participant_name_length;
    if !rtc_core::config::signed_byte_length_allowed(max, name.len()) {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            format!("name length exceeds limits: max length {max}"),
        ));
    }
    Ok(())
}
/// The four identity-shaped claims C1–C4 of `CheckConnectLimits` (`utils.go:476-486`) in Go's order and
/// byte-length caliber, independent of any transport: a caller that carries the claims as strings — the
/// Ingress API checks them on a token's `Grants` without joining a room (`ingress.go:239-241`) — runs the
/// same gate as [`connect_limits`] up to the metadata claim. Callers own Go's remaining clauses:
/// the attribute pools take an attribute map (`attribute_pools`) and `roomConfig` a
/// [`Grants`]. A refusal is HTTP 400 carrying Go's text, before any store or room access.
pub fn connect_limits_claims(
    identity: &str,
    room_name: &str,
    name: &str,
    metadata: &str,
    limits: &Limits,
) -> Result<(), Failure> {
    let max = limits.max_participant_identity_length;
    if !rtc_core::config::signed_byte_length_allowed(max, identity.len()) {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            format!("participant identity length exceeds limits: max length {max}"),
        ));
    }
    let max = limits.max_room_name_length;
    if !rtc_core::config::signed_byte_length_allowed(max, room_name.len()) {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            format!("room name length exceeds limits: max length {max}"),
        ));
    }
    participant_name_length(name, limits)?;
    metadata_size(metadata.len(), limits)
}
/// `CheckMetadataSize` (`config.go:464-466`) for one byte length: a zero (unset) limit is unlimited and
/// equality passes, so only a strictly larger length rejects, and the answer carries the limit
/// (`fmt.Errorf("%w: max size %d", …)`) as `InvalidArgument` (HTTP 400).
fn metadata_size(actual: usize, limits: &Limits) -> Result<(), Failure> {
    if let Some(max) = limits.max_metadata_size
        && actual > max
    {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            format!("metadata size exceeds limits: max size {max}"),
        ));
    }
    Ok(())
}
/// `CheckAttributesSize` + `CheckLKAttributesSize` (`utils.go:488-492`, `config.go:478-490`) for one
/// attribute map: the general pool is answered before the disjoint `lk.` pool, each with its own limit.
fn attribute_pools(
    attributes: &std::collections::BTreeMap<String, String>,
    limits: &Limits,
) -> Result<(), Failure> {
    let (general_size, lk_size) = rtc_core::config::split_attributes_size(
        attributes.iter().map(|(k, v)| (k.as_str(), v.as_str())),
    );
    if let Some(max) = limits.max_attributes_size
        && general_size > max
    {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            format!("attribute size exceeds limits: max size {max}"),
        ));
    }
    if let Some(max) = limits.max_lk_attributes_size
        && lk_size > max
    {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            format!("attribute size exceeds limits: lk. attributes max size {max}"),
        ));
    }
    Ok(())
}
/// The metadata claim of `CheckConnectLimits` (`utils.go:485-486`) at the position the WHIP handler runs
/// the whole function (`whipservice.go:138`): after auth/identity, one step before the attribute pools,
/// before the room gate and before the body. Measured in bytes, which is what `String::len` reports.
pub fn metadata(grants: &Grants, limits: &Limits) -> Result<(), Failure> {
    metadata_size(grants.metadata.len(), limits)
}
/// The attribute pools of `CheckConnectLimits` (`utils.go:488-492`) at the position the WHIP handler
/// runs them (`whipservice.go:138`): after auth/identity, before the room gate and before the body.
/// Go checks the non-`lk.` pool first and the disjoint `lk.` pool second, each formatted with its own
/// limit, and answers `InvalidArgument` (HTTP 400) rather than a node-side failure.
pub fn attributes(grants: &Grants, limits: &Limits) -> Result<(), Failure> {
    attribute_pools(&grants.attributes, limits)
}
/// The token `roomConfig` claim of `CheckConnectLimits` (`utils.go:495-501`) runs
/// `checkTokenRoomConfigLimits` (`utils.go:504-528`): a nil configuration passes (:505-507), then the
/// room metadata (:508-510), then per agent dispatch in claim order (:511) its metadata (:512), its two
/// attribute pools (:515-519), its thread id (:521) and its thread session channel (:524). The room layer
/// reuses the *same* `LimitConfig` checks as the claim layer, so the texts and the zero-is-unlimited and
/// equality-passes rules are identical, and Go measures every size with `len()` in bytes.
/// `agent.ValidateThreadID` (protocol `agent/environment.go:33-38`) admits an empty id and otherwise
/// requires `AT_` plus exactly `guid.Size` alphabet bytes (`utils/guid/id.go:263-274`);
/// `agent.ValidateThreadSessionChannel` (:43-47) admits any number the pinned protocol enum names,
/// including `TSC_UNSPECIFIED`, and formats the rejected number verbatim.
/// The WHIP handler runs this last inside `CheckConnectLimits`, after the claim-level attribute pools and
/// before the room gate and the body, so an oversized `roomConfig` answers 400 like the claims above.
pub fn room_config(grants: &Grants, limits: &Limits) -> Result<(), Failure> {
    match check_token_room_config(grants, limits) {
        Err(failure) if limits.token_room_config_limits_warn_only => {
            tracing::warn!(
                room = %grants.video.room,
                participant = %grants.identity,
                error = %failure.message,
                "token room configuration exceeds limits"
            );
            Ok(())
        }
        result => result,
    }
}

fn check_token_room_config(grants: &Grants, limits: &Limits) -> Result<(), Failure> {
    let Some(config) = grants.room_config.as_ref() else {
        return Ok(());
    };
    metadata_size(config.metadata.as_deref().unwrap_or_default().len(), limits)?;
    for agent in config.agent_dispatches.iter().flatten() {
        metadata_size(agent.metadata.len(), limits)?;
        attribute_pools(&agent.attributes, limits)?;
        if !agent.thread_id.is_empty() && !rtc_core::ids::is_valid_agent_thread_id(&agent.thread_id)
        {
            return Err(fail(
                StatusCode::BAD_REQUEST,
                format!(
                    "invalid agent thread id: thread id must be an {} agent thread id",
                    rtc_core::ids::AGENT_THREAD_PREFIX
                ),
            ));
        }
        if lk_protocol::livekit::ThreadSessionChannel::try_from(agent.thread_session_channel)
            .is_err()
        {
            return Err(fail(
                StatusCode::BAD_REQUEST,
                format!(
                    "invalid thread session channel: unknown thread session channel {}",
                    agent.thread_session_channel
                ),
            ));
        }
    }
    Ok(())
}
/// `CheckConnectLimits` (`utils.go:436` -> `:475-501`) for the RTC connect surfaces, measured on the
/// merged profile: Go folds the query/`join_request` metadata and attributes into the claims
/// (`utils.go:406-429`, `rtcservice.go:217-218`) *before* it runs the gate, so a caller that holds
/// `JoinParams` must not reuse the claim-level [`metadata`] and [`attributes`] predicates above.
/// C1 identity and C2 room keep Go's measured sources (`claims.Identity`, `res.roomName`, which is
/// `claims.Video.Room` on this path); C3 is the claim name; C7 is the token `roomConfig`, which no
/// override can change. Every refusal is HTTP 400 with Go's own text, before the room catalog, and
/// nothing here counts a metric or touches room state.
pub fn connect_limits(params: &JoinParams, limits: &Limits) -> Result<(), Failure> {
    let grants = &params.grants;
    connect_limits_claims(
        &grants.identity,
        &grants.video.room,
        &grants.name,
        &params.metadata,
        limits,
    )?;
    attribute_pools(&params.attributes, limits)?;
    room_config(grants, limits)
}

pub fn content_type(headers: &HeaderMap, expected: &str) -> Result<(), Failure> {
    let actual = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if actual != expected {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            format!("unsupported content-type: {actual}"),
        ));
    }
    Ok(())
}
pub fn if_match(headers: &HeaderMap) -> Result<String, Failure> {
    let tag = headers
        .get("if-match")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if tag.is_empty() {
        return Err(fail(
            StatusCode::PRECONDITION_REQUIRED,
            "missing entity tag",
        ));
    }
    Ok(tag.to_owned())
}
/// Fixed Go MaxBytesReader bound; use actual HTTP streamed read capped at1MiB.
pub const BODY_LIMIT: usize = 1 << 20;
pub fn create_body(body: &[u8]) -> Result<(), Failure> {
    if body.len() > BODY_LIMIT {
        return Err(fail(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("request body exceeds {BODY_LIMIT} bytes"),
        ));
    }
    if body.is_empty() {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            "body does not have SDP offer",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod signed_limit_order_tests {
    use super::*;
    #[test]
    fn whip_create_room_length_precedes_identity_but_resource_auth_does_not_recheck_name_lengths() {
        let mut limits = crate::test_support::config().limits;
        limits.max_room_name_length = -1;
        limits.max_participant_identity_length = -1;
        let mut grants = Grants::default();
        grants.video.room_join = true;
        grants.video.room = "a".into();
        assert_eq!(
            principal(Some(&grants), true, true, &limits)
                .unwrap_err()
                .message,
            "room name length exceeds limits: max length -1"
        );
        limits.max_room_name_length = 0;
        assert_eq!(
            principal(Some(&grants), true, true, &limits)
                .unwrap_err()
                .message,
            "identity cannot be empty"
        );
        grants.identity = "a".into();
        assert_eq!(
            principal(Some(&grants), true, true, &limits)
                .unwrap_err()
                .message,
            "participant identity length exceeds limits: max length -1"
        );
        assert!(principal(Some(&grants), true, false, &limits).is_ok());
    }

    /// `checkAttributesSize` (config.go:478-490) sums len(key) + len(value) per pool, passes on
    /// equality, and treats a zero limit as unlimited; the general pool is answered before `lk.`.
    #[test]
    fn attribute_pools_are_disjoint_and_report_their_own_limit() {
        let mut limits = crate::test_support::config().limits;
        limits.max_attributes_size = Some(1024);
        limits.max_lk_attributes_size = Some(64);
        let mut grants = Grants::default();
        grants.attributes.insert("big".into(), "a".repeat(1021));
        assert!(
            attributes(&grants, &limits).is_ok(),
            "exactly the limit is allowed"
        );
        grants.attributes.insert("big".into(), "a".repeat(1022));
        assert_eq!(
            attributes(&grants, &limits).unwrap_err().message,
            "attribute size exceeds limits: max size 1024"
        );
        // `lk.` bytes are excluded from the general pool, so a heavy non-lk. payload neither fills the
        // 64-byte lk. allowance nor hides an lk. overflow behind it
        grants.attributes.insert("lk.k".into(), "b".repeat(61));
        assert_eq!(
            attributes(&grants, &limits).unwrap_err().message,
            "attribute size exceeds limits: max size 1024",
            "the general pool is checked first, as in utils.go:488-492"
        );
        grants.attributes.insert("big".into(), "a".repeat(1021));
        assert_eq!(
            attributes(&grants, &limits).unwrap_err().message,
            "attribute size exceeds limits: lk. attributes max size 64"
        );
        grants.attributes.insert("lk.k".into(), "b".repeat(60));
        assert!(attributes(&grants, &limits).is_ok());
        limits.max_attributes_size = None;
        limits.max_lk_attributes_size = None;
        grants.attributes.insert("big".into(), "a".repeat(1 << 16));
        assert!(
            attributes(&grants, &limits).is_ok(),
            "an unset limit is unlimited"
        );
    }

    /// `CheckParticipantNameLength` (config.go:460-461) compares a byte length with `<=`, so equality is
    /// admitted, a zero limit is unlimited, and the signed field rejects every name at a negative limit --
    /// including the empty one, which `principal` does not gate for WHIP. The rejected text carries the
    /// limit (`utils.go:483`), unlike the node-side copies in `room/api.rs` and `twirp/room_service.rs`.
    #[test]
    fn participant_name_claim_is_byte_measured_and_reports_its_own_limit() {
        let mut limits = crate::test_support::config().limits;
        let mut grants = Grants {
            name: "n".repeat(64),
            ..Default::default()
        };
        limits.max_participant_name_length = 64;
        assert!(
            participant_name(&grants, &limits).is_ok(),
            "exactly the limit is allowed"
        );
        grants.name.push('n');
        let over = participant_name(&grants, &limits).unwrap_err();
        assert_eq!(over.status, StatusCode::BAD_REQUEST);
        assert_eq!(over.message, "name length exceeds limits: max length 64");
        // 33 two-byte characters are 66 bytes, so the byte measure rejects where a character count of 33
        // would still pass (Go uses len(), config.go:461)
        grants.name = "é".repeat(33);
        assert_eq!(
            participant_name(&grants, &limits).unwrap_err().message,
            "name length exceeds limits: max length 64"
        );
        grants.name = "é".repeat(32);
        assert!(
            participant_name(&grants, &limits).is_ok(),
            "64 bytes of multi-byte text is still within the limit"
        );
        limits.max_participant_name_length = 0;
        grants.name = "n".repeat(1 << 16);
        assert!(
            participant_name(&grants, &limits).is_ok(),
            "an unset limit is unlimited, as Go's zero is"
        );
        limits.max_participant_name_length = -1;
        let long = "n".repeat(64);
        for name in ["", "n", long.as_str()] {
            grants.name = name.to_string();
            assert_eq!(
                participant_name(&grants, &limits).unwrap_err().message,
                "name length exceeds limits: max length -1",
                "a negative signed limit rejects {name:?}"
            );
        }
    }

    /// Go tests the three claims in a fixed order (`utils.go:482` name, `:485` metadata, `:488-492`
    /// attributes), so a token that overflows all of them is answered with the name text. Each function
    /// keeps its own text because the handler calls them in that order.
    #[test]
    fn participant_name_claim_precedes_metadata_and_attributes() {
        let mut limits = crate::test_support::config().limits;
        limits.max_participant_name_length = 64;
        limits.max_metadata_size = Some(512);
        limits.max_attributes_size = Some(1024);
        limits.max_lk_attributes_size = Some(64);
        let mut grants = Grants {
            name: "n".repeat(65),
            metadata: "m".repeat(513),
            ..Default::default()
        };
        grants
            .attributes
            .insert("lk.big".into(), "a".repeat(65 - "lk.big".len()));
        assert_eq!(
            participant_name(&grants, &limits).unwrap_err().message,
            "name length exceeds limits: max length 64",
            "all three claims overflow, so Go answers with the first one it tests"
        );
        assert_eq!(
            metadata(&grants, &limits).unwrap_err().message,
            "metadata size exceeds limits: max size 512"
        );
        assert_eq!(
            attributes(&grants, &limits).unwrap_err().message,
            "attribute size exceeds limits: lk. attributes max size 64"
        );
    }

    /// `CheckMetadataSize` (config.go:464-466) compares a byte length against the limit with `<=`, and a
    /// zero limit means unlimited; the rejected text carries the limit, unlike the node-side copy.
    #[test]
    fn metadata_claim_is_measured_in_bytes_and_reports_its_own_limit() {
        let mut limits = crate::test_support::config().limits;
        limits.max_metadata_size = Some(512);
        let mut grants = Grants {
            metadata: "m".repeat(512),
            ..Default::default()
        };
        assert!(
            metadata(&grants, &limits).is_ok(),
            "exactly the limit is allowed"
        );
        grants.metadata.push('m');
        let over = metadata(&grants, &limits).unwrap_err();
        assert_eq!(over.status, StatusCode::BAD_REQUEST);
        assert_eq!(over.message, "metadata size exceeds limits: max size 512");
        // 257 two-byte characters are 514 bytes, so the byte measure rejects where a character count
        // would still pass (Go uses len(), config.go:465)
        grants.metadata = "é".repeat(257);
        assert_eq!(
            metadata(&grants, &limits).unwrap_err().message,
            "metadata size exceeds limits: max size 512"
        );
        grants.metadata = "é".repeat(256);
        assert!(
            metadata(&grants, &limits).is_ok(),
            "512 bytes of multi-byte text is still within the limit"
        );
        limits.max_metadata_size = None;
        grants.metadata = "m".repeat(1 << 20);
        assert!(
            metadata(&grants, &limits).is_ok(),
            "an unset limit is unlimited, as Go's zero is"
        );
    }

    fn room_config_limits() -> Limits {
        let mut limits = crate::test_support::config().limits;
        limits.max_metadata_size = Some(1024);
        limits.max_attributes_size = Some(1024);
        limits.max_lk_attributes_size = Some(1024);
        limits
    }
    fn dispatch(
        metadata: &str,
        attributes: &[(&str, &str)],
        thread: &str,
        channel: i32,
    ) -> rtc_core::permission::RoomAgentDispatchOptions {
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
    }
    fn token_room_config(
        metadata: Option<&str>,
        agents: Vec<rtc_core::permission::RoomAgentDispatchOptions>,
    ) -> Grants {
        Grants {
            room_config: Some(rtc_core::permission::RoomConfig {
                metadata: metadata.map(str::to_string),
                agent_dispatches: (!agents.is_empty()).then_some(agents),
                ..Default::default()
            }),
            ..Default::default()
        }
    }
    const THREAD: &str = "AT_abcdefghijk2";

    /// A token without `roomConfig` (the nil case of utils.go:505-507) and an empty agent list pass, and
    /// the room-level metadata claim reuses the connect-layer text and byte measure rather than the
    /// node-side copy that answers 503 after counting the join.
    #[test]
    fn absent_room_config_passes_and_room_metadata_reuses_the_claim_text() {
        let limits = room_config_limits();
        assert!(room_config(&Grants::default(), &limits).is_ok());
        assert!(room_config(&token_room_config(None, vec![]), &limits).is_ok());
        let mut grants = token_room_config(Some(&"m".repeat(1024)), vec![]);
        assert!(
            room_config(&grants, &limits).is_ok(),
            "exactly the limit is allowed"
        );
        grants = token_room_config(Some(&"m".repeat(1025)), vec![]);
        let over = room_config(&grants, &limits).unwrap_err();
        assert_eq!(over.status, StatusCode::BAD_REQUEST);
        assert_eq!(over.message, "metadata size exceeds limits: max size 1024");
        // 513 two-byte characters are 1026 bytes: Go's `len()` measure, not a character count
        grants = token_room_config(Some(&"é".repeat(513)), vec![]);
        assert_eq!(
            room_config(&grants, &limits).unwrap_err().message,
            "metadata size exceeds limits: max size 1024"
        );
        let mut unset = room_config_limits();
        unset.max_metadata_size = None;
        unset.max_attributes_size = None;
        unset.max_lk_attributes_size = None;
        grants = token_room_config(
            Some(&"m".repeat(1 << 20)),
            vec![dispatch("", &[("k", "v")], "", 0)],
        );
        assert!(
            room_config(&grants, &unset).is_ok(),
            "a zero limit is unlimited on the room layer too"
        );
    }

    /// Go walks the dispatches in claim order and returns the first failure, testing room metadata
    /// before any agent (utils.go:508) and, within one agent, metadata, then the general pool, then
    /// `lk.`, then the thread id, then the channel (:512-524).
    #[test]
    fn room_config_answers_the_first_offender_in_go_clause_order() {
        let limits = room_config_limits();
        let mut grants = token_room_config(
            Some(&"m".repeat(1025)),
            vec![dispatch(&"m".repeat(1025), &[], "bad", 9)],
        );
        assert_eq!(
            room_config(&grants, &limits).unwrap_err().message,
            "metadata size exceeds limits: max size 1024",
            "the room metadata claim precedes every dispatch"
        );
        grants = token_room_config(
            None,
            vec![
                dispatch("", &[("k", "v")], "bad", 9),
                dispatch(&"m".repeat(1025), &[], THREAD, 0),
            ],
        );
        assert_eq!(
            room_config(&grants, &limits).unwrap_err().message,
            "invalid agent thread id: thread id must be an AT_ agent thread id",
            "the first dispatch is answered even though a later one overflows its metadata"
        );
        // one dispatch overflowing all four of its own claims: metadata, general pool, then the rest
        grants = token_room_config(
            None,
            vec![dispatch(
                &"m".repeat(1025),
                &[("big", &"a".repeat(1025)), ("lk.k", &"b".repeat(1025))],
                "bad",
                9,
            )],
        );
        assert_eq!(
            room_config(&grants, &limits).unwrap_err().message,
            "metadata size exceeds limits: max size 1024"
        );
        grants = token_room_config(
            None,
            vec![dispatch(
                "",
                &[("big", &"a".repeat(1025)), ("lk.k", &"b".repeat(1025))],
                "bad",
                9,
            )],
        );
        assert_eq!(
            room_config(&grants, &limits).unwrap_err().message,
            "attribute size exceeds limits: max size 1024",
            "the general pool precedes the disjoint lk. pool"
        );
        grants = token_room_config(
            None,
            vec![dispatch("", &[("lk.k", &"b".repeat(1025))], "bad", 9)],
        );
        assert_eq!(
            room_config(&grants, &limits).unwrap_err().message,
            "attribute size exceeds limits: lk. attributes max size 1024"
        );
        grants = token_room_config(None, vec![dispatch("", &[], "bad", 9)]);
        assert_eq!(
            room_config(&grants, &limits).unwrap_err().message,
            "invalid agent thread id: thread id must be an AT_ agent thread id",
            "the thread id precedes the channel"
        );
    }

    /// `ValidateThreadID` (protocol `agent/environment.go:33-38`) admits the empty id, otherwise requires
    /// the `AT_` prefix plus exactly `guid.Size` alphabet bytes; the alphabet excludes `0 1 I l O`, and a
    /// multibyte character breaks the byte length even when it is 15 characters wide.
    #[test]
    fn agent_thread_id_uses_the_protocol_alphabet_and_byte_length() {
        let limits = room_config_limits();
        for id in ["", THREAD, "AT_23456789ABCD", "AT_zzzzzzzzzzzz"] {
            assert!(
                room_config(
                    &token_room_config(None, vec![dispatch("", &[], id, 0)]),
                    &limits
                )
                .is_ok(),
                "{id:?} is a valid thread id or absent"
            );
        }
        let thread_text = "invalid agent thread id: thread id must be an AT_ agent thread id";
        for id in [
            "AT_abcdefghijk1",  // `1` is outside the shortuuid b57 alphabet
            "AT_abc0efghijk",   // `0`
            "AT_abcIefghijk",   // `I`
            "AT_abclEfghijk",   // `l`
            "AT_abcOefghijk",   // `O`
            "AT_short",         // too few body bytes
            "AT_abcdefghijk23", // too many
            "at_abcdefghijk2",  // the prefix comparison is exact
            "XT_abcdefghijk2",
            "AT_",
            "abcdefghijk2lm",
            "AT_ abcdefghij",
            "AT_éhijk2abcdefgh", // 16 bytes: a length check in bytes, not characters
        ] {
            let err = room_config(
                &token_room_config(None, vec![dispatch("", &[], id, 0)]),
                &limits,
            )
            .unwrap_err();
            assert_eq!(err.status, StatusCode::BAD_REQUEST, "{id:?}");
            assert_eq!(err.message, thread_text, "{id:?}");
        }
    }

    /// `ValidateThreadSessionChannel` (protocol `agent/environment.go:43-47`) accepts any number the pinned
    /// enum names, `TSC_UNSPECIFIED` included, and formats the rejected number verbatim -- including a
    /// negative one and `int32` max, which Go's `ThreadSessionChannel_name` lookup does not know.
    #[test]
    fn thread_session_channel_accepts_the_known_numbers() {
        let limits = room_config_limits();
        for channel in 0..=6 {
            assert!(
                room_config(
                    &token_room_config(None, vec![dispatch("", &[], THREAD, channel)]),
                    &limits
                )
                .is_ok(),
                "channel {channel} is named by the protocol enum"
            );
        }
        for channel in [7, 8, 99, -1, i32::MAX] {
            let err = room_config(
                &token_room_config(None, vec![dispatch("", &[], THREAD, channel)]),
                &limits,
            )
            .unwrap_err();
            assert_eq!(err.status, StatusCode::BAD_REQUEST);
            assert_eq!(
                err.message,
                format!("invalid thread session channel: unknown thread session channel {channel}")
            );
        }
    }

    /// The handler calls the four claim gates in Go's order, so a token that overflows both its own
    /// metadata and its `roomConfig` is answered with the claim-level text (`utils.go:485`), and the room
    /// layer only speaks once the earlier pools are within limits.
    #[test]
    fn warning_policy_only_relaxes_token_room_config() {
        let mut limits = room_config_limits();
        let mut grants = token_room_config(Some(&"m".repeat(1025)), vec![]);
        assert!(room_config(&grants, &limits).is_err());
        limits.token_room_config_limits_warn_only = true;
        room_config(&grants, &limits).unwrap();
        grants.metadata = "m".repeat(1025);
        assert!(metadata(&grants, &limits).is_err());
        let invalid = token_room_config(None, vec![dispatch("", &[], "bad", 0)]);
        room_config(&invalid, &limits).unwrap();
    }

    #[test]
    fn claim_gates_precede_the_room_config_gate() {
        let limits = room_config_limits();
        let mut grants = token_room_config(Some(&"m".repeat(4096)), vec![]);
        grants.metadata = "m".repeat(4096);
        grants.attributes.insert("k".into(), "v".repeat(4096));
        assert_eq!(
            metadata(&grants, &limits).unwrap_err().message,
            "metadata size exceeds limits: max size 1024"
        );
        assert_eq!(
            attributes(&grants, &limits).unwrap_err().message,
            "attribute size exceeds limits: max size 1024"
        );
        assert_eq!(
            room_config(&grants, &limits).unwrap_err().message,
            "metadata size exceeds limits: max size 1024",
            "the same text as the claim layer, because Go reuses the check"
        );
        grants.metadata = "m".into();
        grants.attributes.clear();
        assert_eq!(
            room_config(&grants, &limits).unwrap_err().message,
            "metadata size exceeds limits: max size 1024",
            "with the claim layer clean, the room claim is the one refused"
        );
    }
}
