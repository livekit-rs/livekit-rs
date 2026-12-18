//! SPEC-0079 U1e F3 — `turn.per_allocation_permission_limit`, whose upstream default is 32.
//!
//! Tier rule (SPEC-0075 §2, the harness `turn_relay_limit_leaf_projection.rs` uses): each leg
//! drives the public loading API and asserts the projected `rtc_core::config::TurnConfig` field
//! `per_allocation_permission_limit` — the number the embedded TURN server is built with at
//! `crates/livecloud/src/turn.rs:126-146` — and consults the official tree only to show where a
//! default came from. Every override leg uses a value the default cannot already have and pins a
//! sibling leaf in the same struct, so a crosswire projection reddens the leg.
//!
//! Go oracle: the 1.14.0 tree behind the pinned artifact `go114` (SHA-256
//! `9e6f673d27908c604eb6166f50f23b6a93df64ccdaeb0937a77bb243fee7b2e3`, `livekit-server version
//! 1.14.0`).
//! - `pkg/config/config.go:79` — `DefaultTURNPerAllocationPermissionLimit = 32`.
//! - `pkg/config/config.go:356-360` — the field, `yaml:"per_allocation_permission_limit,omitempty"`,
//!   and the rule that a value `<= 0` disables the budget.
//! - `pkg/config/config.go:735` — `DefaultTURNConfig` applies the constant.
//! - `pkg/service/turn.go:125-143` — a positive value installs `newTURNPermissionBudget(limit)` as
//!   the server `PermissionHandler`; `:149` logs the effective number as
//!   `turn.per_allocation_permission_limit`.
//!
//! The leaf does not exist in v1.13.10 (`references/livekit-stable @
//! e5655ac20267fa5005dccaf3f0e3bfc3ea688c07`, `pkg/config/config.go:321-326` declares only the
//! per-user relay quota), so no written value can predate it and no migration is involved.

use lk_config::{
    EntryAction, Env, ProgramInfo, generated::specs, netdetect::NetProbe, parse_with_probe,
};
use rtc_core::config::ServerConfig;
use std::{ffi::OsString, net::IpAddr, time::Duration};

struct NoNetwork;
impl NetProbe for NoNetwork {
    fn local_addresses(&self) -> Vec<IpAddr> {
        vec!["127.0.0.1".parse().expect("fixture loopback")]
    }
    fn external_ip(&self, _: &[String], _: bool) -> Result<IpAddr, String> {
        panic!("fixture must not discover external IP")
    }
    fn sleep(&self, _: Duration) {
        panic!("fixture must not retry networking")
    }
}

fn load(args: &[&str], env: &Env) -> ServerConfig {
    let info = ProgramInfo {
        binary_name: "livecloud".into(),
        product_version: "fixture".into(),
        compat_version: "1.13.10",
    };
    let mut argv: Vec<OsString> = ["livecloud", "--dev"]
        .into_iter()
        .map(OsString::from)
        .collect();
    argv.extend(args.iter().map(OsString::from));
    match parse_with_probe(argv, env, &info, &NoNetwork) {
        Ok(EntryAction::RunServer(loaded)) => loaded.server,
        Ok(other) => panic!("expected RunServer, got: {other:?}"),
        Err(e) => panic!("parse_with_probe error: {e}"),
    }
}

/// The official tree beside the projection, so a leg can name the leaf it moved.
fn load_official(args: &[&str], env: &Env) -> i64 {
    let info = ProgramInfo {
        binary_name: "livecloud".into(),
        product_version: "fixture".into(),
        compat_version: "1.13.10",
    };
    let mut argv: Vec<OsString> = ["livecloud", "--dev"]
        .into_iter()
        .map(OsString::from)
        .collect();
    argv.extend(args.iter().map(OsString::from));
    match parse_with_probe(argv, env, &info, &NoNetwork) {
        Ok(EntryAction::RunServer(loaded)) => loaded.official.turn.per_allocation_permission_limit,
        Ok(other) => panic!("expected RunServer, got: {other:?}"),
        Err(e) => panic!("parse_with_probe error: {e}"),
    }
}

/// Absent leaf: `config.go:735` fills 32, and the carrier is a plain copy through the
/// `clamp(0, u32::MAX)` in the turn projection, so the projection shows the same number.
#[test]
fn an_absent_leaf_projects_the_upstream_default() {
    let got = load(&[], &Env::default());
    assert_eq!(
        32, got.turn.per_allocation_permission_limit,
        "U1e F3 the default must be the 1.14.0 constant"
    );
    assert_eq!(32, load_official(&[], &Env::default()), "U1e F3");
    // Siblings in the same struct are untouched by the new leaf. The relay range here is the
    // loader's own fill for an unset range (three ports under `--dev`), so it also pins that the
    // new leaf did not disturb that neighbouring derivation.
    assert_eq!(
        Duration::from_secs(300),
        got.turn.ttl,
        "U1e F3 sibling ttl_seconds"
    );
    assert_eq!(
        (30000, 30002),
        got.turn.relay_range,
        "U1e F3 sibling relay range still comes from the dev-mode fill"
    );
    assert_eq!(
        24, got.turn.per_user_allocation_limit,
        "U1e F3 sibling per-user relay quota"
    );
    assert!(!got.turn.enabled, "U1e F3 sibling enabled");
}

/// A configuration written for v1.13.10: TURN keys that existed then, no permission leaf. It must
/// land on 32, and a file that spells a value keeps it — the leaf is new, so there is nothing to
/// migrate and written numbers are never rewritten.
#[test]
fn a_v1_13_10_config_needs_no_migration_and_a_written_value_survives() {
    let legacy = "turn:\n  enabled: true\n  domain: turn.example.test\n  udp_port: 34780\n  relay_range_start: 40100\n  relay_range_end: 40110\n  ttl_seconds: 600\n";
    let got = load(&["--config-body", legacy], &Env::default());
    assert_eq!(
        32, got.turn.per_allocation_permission_limit,
        "U1e F3 legacy file"
    );
    assert!(got.turn.enabled, "U1e F3 legacy file keeps its own leaves");
    assert_eq!((40100, 40110), got.turn.relay_range, "U1e F3 legacy file");
    assert_eq!(Duration::from_secs(600), got.turn.ttl, "U1e F3 legacy file");

    let pinned = format!("{legacy}  per_allocation_permission_limit: 3\n");
    let got = load(&["--config-body", &pinned], &Env::default());
    assert_eq!(
        3, got.turn.per_allocation_permission_limit,
        "U1e F3 a written value is the value the server enforces"
    );
    assert_eq!(
        32,
        load_official(&["--config-body", legacy], &Env::default()),
        "U1e F3 the file never named the leaf"
    );
    assert_eq!(
        3,
        load_official(&["--config-body", &pinned], &Env::default()),
        "U1e F3"
    );
}

/// Each channel carries its own number, and the precedence order is the upstream one: a flag
/// beats the environment, the environment beats the file.
#[test]
fn turn_permission_limit_yaml_env_cli_projection_and_precedence() {
    let yaml7 = "turn:\n  per_allocation_permission_limit: 7\n";
    assert_eq!(
        7,
        load(&["--config-body", yaml7], &Env::default())
            .turn
            .per_allocation_permission_limit,
        "U1e F3 yaml"
    );

    let env = Env::from_pairs([("LIVEKIT_TURN_PER_ALLOCATION_PERMISSION_LIMIT", "11")]);
    assert_eq!(
        11,
        load(&[], &env).turn.per_allocation_permission_limit,
        "U1e F3 env"
    );

    let cli = &["--turn.per_allocation_permission_limit=9"];
    assert_eq!(
        9,
        load(cli, &Env::default())
            .turn
            .per_allocation_permission_limit,
        "U1e F3 cli"
    );
    assert_eq!(
        9,
        load(&[cli[0]], &env).turn.per_allocation_permission_limit,
        "U1e F3 a flag must beat the environment"
    );
    assert_eq!(
        11,
        load(&["--config-body", yaml7], &env)
            .turn
            .per_allocation_permission_limit,
        "U1e F3 the environment must beat the file"
    );
    assert_eq!(
        9,
        load(&["--config-body", yaml7, cli[0]], &env)
            .turn
            .per_allocation_permission_limit,
        "U1e F3 the flag wins over both"
    );
}

/// `config.go:359` states the rule for the disabled budget as "a value <= 0", while
/// `turn.go:126` installs the handler only for `> 0`. The carrier is `u32`, so a negative leaf
/// collapses to 0 and both spellings of "off" project identically; an out-of-range positive
/// saturates instead of wrapping.
#[test]
fn zero_and_negative_disable_the_budget_and_an_oversized_value_saturates() {
    for off in ["0", "-1", "-32"] {
        let body = format!("turn:\n  per_allocation_permission_limit: {off}\n");
        let got = load(&["--config-body", &body], &Env::default());
        assert_eq!(
            0, got.turn.per_allocation_permission_limit,
            "U1e F3 {off} disables"
        );
        let raw: i64 = off.parse().expect("fixture number");
        assert_eq!(
            raw,
            load_official(&["--config-body", &body], &Env::default()),
            "U1e F3 strict YAML keeps the written number; the projection is what clamps it"
        );
    }

    let big = "4294967296";
    let body = format!("turn:\n  per_allocation_permission_limit: {big}\n");
    let got = load(&["--config-body", &body], &Env::default());
    assert_eq!(
        u32::MAX,
        got.turn.per_allocation_permission_limit,
        "U1e F3 a value above the carrier width saturates rather than wrapping"
    );
}

/// The CLI surface, which is where the default is visible to an operator: the generated row's
/// name, type token, default text and env name are the ones `go114 help-verbose` prints.
#[test]
fn the_generated_flag_row_describes_the_leaf() {
    let spec = specs()
        .iter()
        .find(|s| s.path == "turn.per_allocation_permission_limit")
        .expect("the leaf has a generated flag row");
    assert_eq!("32", spec.default_text, "U1e F3 help-verbose default");
    assert_eq!(
        "LIVEKIT_TURN_PER_ALLOCATION_PERMISSION_LIMIT", spec.env,
        "U1e F3 the env name the go114 row carries"
    );
    assert!(spec.kind.takes_value(), "U1e F3 an int leaf takes a value");
    assert_eq!("int", spec.kind.go_name(), "U1e F3 a bare i64 renders int");
}
