//! `SensitivityClass` is carried, never enforced, by the open-source server: no consumer
//! in the pinned Go tree reads it (`grep -rn CanReceiveSensitiveData` over v1.14.1 outside
//! the vendored `auth` package is empty), so parity is exactly the two projections of
//! `protocol/auth/grants.go`.
//!
//! The join side is `sensitivityClassToProto` + `normalizeSensitivityClasses`
//! (`grants.go:975`, `:984`) reached through `ToPermission` (`:504`): the grant keeps the
//! claim bytes and the served permission keeps only recognized, non-`SC_NONE` classes,
//! sorted and deduplicated. The admin side is `SetCanReceiveSensitiveData` (`:336`)
//! reached through `UpdateFromPermission` (`:489`), which rewrites the claim as canonical
//! lowercase names. The two differ in one observable way: an unrecognized claim entry
//! survives in the grant until an admin update replaces the whole list.

use super::*;
use crate::permission::SensitivityClass;

fn classes(r: &Room, identity: &str) -> Vec<SensitivityClass> {
    let sid = r.sid_by_identity(&identity.into()).unwrap();
    r.participants[&sid]
        .info
        .permission
        .can_receive_sensitive_data
        .clone()
}

fn claim(r: &Room, identity: &str) -> Vec<String> {
    let sid = r.sid_by_identity(&identity.into()).unwrap();
    r.participants[&sid]
        .grants
        .video
        .can_receive_sensitive_data
        .clone()
}

/// A member whose token carries the claim receives the normalized class in every served
/// permission, while the grant still holds the original bytes.
#[test]
fn token_claim_projects_the_normalized_class() {
    let (mut r, now) = room();
    let mut p = params("sensitive", 17, true);
    p.grants.video.can_receive_sensitive_data =
        vec!["call_input".into(), "bogus".into(), "CALL_INPUT".into()];
    r.join(p, now).unwrap();

    assert_eq!(classes(&r, "sensitive"), vec![SensitivityClass::CallInput]);
    assert_eq!(
        claim(&r, "sensitive"),
        vec!["call_input", "bogus", "CALL_INPUT"],
        "the grant holds claim bytes; only the permission projection normalizes"
    );
}

/// `SC_NONE` and every name that is not a class project to nothing, which is the same
/// served permission as a token without the claim at all.
#[test]
fn none_and_prefix_carrying_claims_project_to_nothing() {
    let (mut r, now) = room();
    let mut p = params("plain", 17, true);
    p.grants.video.can_receive_sensitive_data = vec!["none".into(), "SC_CALL_INPUT".into()];
    r.join(p, now).unwrap();
    assert!(classes(&r, "plain").is_empty());
}

/// `UpdateFromPermission` rewrites the whole claim list from the permission it is given,
/// so a duplicate-heavy request lands as one canonical name and an emptied request
/// removes the claim instead of leaving the token bytes behind.
#[test]
fn admin_update_rewrites_the_claim_as_canonical_names() {
    let (mut r, now) = room();
    let mut p = params("writer", 17, true);
    p.grants.video.can_receive_sensitive_data = vec!["bogus".into()];
    r.join(p, now).unwrap();

    let sid = r.sid_by_identity(&"writer".into()).unwrap();
    let mut permission = r.participants[&sid].info.permission.clone();
    permission.can_receive_sensitive_data =
        vec![SensitivityClass::CallInput, SensitivityClass::CallInput];
    let info = r
        .api_update_participant(
            &"writer".into(),
            "",
            "",
            &BTreeMap::new(),
            Some(permission.clone()),
            now,
        )
        .unwrap();
    assert_eq!(
        info.permission.can_receive_sensitive_data,
        vec![SensitivityClass::CallInput]
    );
    assert_eq!(claim(&r, "writer"), vec!["call_input"]);

    permission.can_receive_sensitive_data = Vec::new();
    let info = r
        .api_update_participant(
            &"writer".into(),
            "",
            "",
            &BTreeMap::new(),
            Some(permission),
            now,
        )
        .unwrap();
    assert!(info.permission.can_receive_sensitive_data.is_empty());
    assert!(claim(&r, "writer").is_empty());
}
