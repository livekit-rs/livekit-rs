//! Source-order HTTP policy, intended for actual axum handlers after auth middleware.
//! Pure results are NOT a successful media backend or stand-alone nativeWHIP support.
use axum::http::{HeaderMap, StatusCode};
use rtc_core::{config::Limits, permission::Grants};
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
/// The metadata claim of `CheckConnectLimits` (`utils.go:485-486`) at the position the WHIP handler runs
/// the whole function (`whipservice.go:138`): after auth/identity, one step before the attribute pools,
/// before the room gate and before the body. `CheckMetadataSize` (`config.go:464-466`) treats a zero
/// limit as unlimited and passes on equality, so only a strictly larger byte length rejects, and the
/// answer carries the limit (`fmt.Errorf("%w: max size %d", …)`) as `InvalidArgument` (HTTP 400).
/// Go measures `len(metadata)` in bytes, which is what `String::len` reports here.
pub fn metadata(grants: &Grants, limits: &Limits) -> Result<(), Failure> {
    if let Some(max) = limits.max_metadata_size
        && grants.metadata.len() > max
    {
        return Err(fail(
            StatusCode::BAD_REQUEST,
            format!("metadata size exceeds limits: max size {max}"),
        ));
    }
    Ok(())
}
/// The attribute pools of `CheckConnectLimits` (`utils.go:488-492`) at the position the WHIP handler
/// runs them (`whipservice.go:138`): after auth/identity, before the room gate and before the body.
/// Go checks the non-`lk.` pool first and the disjoint `lk.` pool second, each formatted with its own
/// limit, and answers `InvalidArgument` (HTTP 400) rather than a node-side failure.
pub fn attributes(grants: &Grants, limits: &Limits) -> Result<(), Failure> {
    let (general_size, lk_size) = rtc_core::config::split_attributes_size(
        grants
            .attributes
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str())),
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
}
