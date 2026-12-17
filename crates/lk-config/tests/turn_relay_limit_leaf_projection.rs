//! SPEC-0079 U1g — `turn.per_user_relay_allocation_limit`, whose upstream default is 24.
//!
//! Tier rule (SPEC-0075 §2, the harness `webhook_leaf_projection.rs` uses): each leg drives the
//! public loading API and asserts the projected `rtc_core::config::TurnConfig` field
//! `per_user_allocation_limit` — the number the embedded TURN server is built with at
//! `crates/livecloud/src/turn.rs:126-141` — and consults the official tree only to show where a
//! default came from. Every override leg uses a value the default cannot already have and pins a
//! sibling leaf in the same struct, so a crosswire projection reddens the leg.
//!
//! Go oracle: the 1.14.0 tree behind the pinned artifact `go114` (SHA-256
//! `9e6f673d27908c604eb6166f50f23b6a93df64ccdaeb0937a77bb243fee7b2e3`, `livekit-server version
//! 1.14.0`).
//! - `pkg/config/config.go:70-77` — `DefaultTURNPerUserRelayAllocationLimit = 24`, with the
//!   rejoin rationale ("the quota spans rejoins, so it allows about three sessions").
//! - `pkg/config/config.go:350-355` — the field, `yaml:"per_user_relay_allocation_limit,omitempty"`,
//!   and the rule that a value `<= 0` disables the quota.
//! - `pkg/config/config.go:734` — `DefaultTURNConfig` applies the constant.
//! - `pkg/service/turn.go:119-121` — a positive value installs `newTURNAllocationQuota(limit)` as
//!   the server `QuotaHandler`; `:148` logs the effective number as
//!   `turn.per_user_relay_allocation_limit`.
//!
//! The 12 this tree used to carry is v1.13.10 (`references/livekit-stable @
//! e5655ac20267fa5005dccaf3f0e3bfc3ea688c07`, `pkg/config/config.go:63-67`), which is also the
//! value the CLI help fixture and the `turn-material-channels` interop runner still describe;
//! those are historical v1.13.10 artifacts and are named in the batch review rather than
//! rewritten here.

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
        Ok(EntryAction::RunServer(loaded)) => loaded.official.turn.per_user_relay_allocation_limit,
        Ok(other) => panic!("expected RunServer, got: {other:?}"),
        Err(e) => panic!("parse_with_probe error: {e}"),
    }
}

/// Absent leaf: `config.go:734` fills 24, and the carrier is a plain copy through the
/// `clamp(0, u32::MAX)` at `normalize.rs:772-773`, so the projection shows the same number.
#[test]
fn an_absent_leaf_projects_the_upstream_default() {
    let got = load(&[], &Env::default());
    assert_eq!(
        24, got.turn.per_user_allocation_limit,
        "U1g the default must be the 1.14.0 constant, not the v1.13.10 one"
    );
    assert_eq!(24, load_official(&[], &Env::default()), "U1g");
    // Siblings in the same struct are untouched by the move. The relay range here is the loader's
    // own fill for an unset range (three ports under `--dev`, `load.rs:650-652`), so it also pins
    // that the leaf move did not disturb that neighbouring derivation.
    assert_eq!(
        Duration::from_secs(300),
        got.turn.ttl,
        "U1g sibling ttl_seconds"
    );
    assert_eq!(
        (30000, 30002),
        got.turn.relay_range,
        "U1g sibling relay range still comes from the dev-mode fill"
    );
    assert!(!got.turn.enabled, "U1g sibling enabled");
}

/// A configuration written for v1.13.10: TURN keys that existed then, no relay-limit leaf. It
/// must land on 24, because the old number was never in the file — it was the parser default.
/// A file that *did* spell 12 keeps 12: the alignment moves the default, not written values.
#[test]
fn a_v1_13_10_config_needs_no_migration_and_a_written_12_survives() {
    let legacy = "turn:\n  enabled: true\n  domain: turn.example.test\n  udp_port: 34780\n  relay_range_start: 40100\n  relay_range_end: 40110\n  ttl_seconds: 600\n";
    let got = load(&["--config-body", legacy], &Env::default());
    assert_eq!(24, got.turn.per_user_allocation_limit, "U1g legacy file");
    assert!(got.turn.enabled, "U1g legacy file keeps its own leaves");
    assert_eq!((40100, 40110), got.turn.relay_range, "U1g legacy file");
    assert_eq!(Duration::from_secs(600), got.turn.ttl, "U1g legacy file");

    let pinned = format!("{legacy}  per_user_relay_allocation_limit: 12\n");
    let got = load(&["--config-body", &pinned], &Env::default());
    assert_eq!(
        12, got.turn.per_user_allocation_limit,
        "U1g an operator who wrote the old default explicitly is not migrated"
    );
    assert_eq!(
        24,
        load_official(&["--config-body", legacy], &Env::default()),
        "U1g the file never named the leaf"
    );
    assert_eq!(
        12,
        load_official(&["--config-body", &pinned], &Env::default()),
        "U1g"
    );
}

/// Each channel carries its own number, and the precedence order is the upstream one: a flag
/// beats the environment, the environment beats the file.
#[test]
fn turn_relay_allocation_limit_yaml_env_cli_projection_and_precedence() {
    let yaml7 = "turn:\n  per_user_relay_allocation_limit: 7\n";
    assert_eq!(
        7,
        load(&["--config-body", yaml7], &Env::default())
            .turn
            .per_user_allocation_limit,
        "U1g yaml"
    );

    let env = Env::from_pairs([("LIVEKIT_TURN_PER_USER_RELAY_ALLOCATION_LIMIT", "11")]);
    assert_eq!(
        11,
        load(&[], &env).turn.per_user_allocation_limit,
        "U1g env"
    );

    let cli = &["--turn.per_user_relay_allocation_limit=9"];
    assert_eq!(
        9,
        load(cli, &Env::default()).turn.per_user_allocation_limit,
        "U1g cli"
    );
    assert_eq!(
        9,
        load(&[cli[0]], &env).turn.per_user_allocation_limit,
        "U1g a flag must beat the environment"
    );
    assert_eq!(
        11,
        load(&["--config-body", yaml7], &env)
            .turn
            .per_user_allocation_limit,
        "U1g the environment must beat the file"
    );
    assert_eq!(
        9,
        load(&["--config-body", yaml7, cli[0]], &env)
            .turn
            .per_user_allocation_limit,
        "U1g the flag wins over both"
    );
}

/// `config.go:354` states the rule for the disabled quota as "a value <= 0", while
/// `turn.go:119` installs the handler only for `> 0`. The carrier is `u32`, so a negative leaf
/// collapses to 0 (`normalize.rs:772-773`) and both spellings of "off" project identically; an
/// out-of-range positive saturates instead of wrapping.
#[test]
fn zero_and_negative_disable_the_quota_and_an_oversized_value_saturates() {
    for off in ["0", "-1", "-24"] {
        let body = format!("turn:\n  per_user_relay_allocation_limit: {off}\n");
        let got = load(&["--config-body", &body], &Env::default());
        assert_eq!(0, got.turn.per_user_allocation_limit, "U1g {off} disables");
    }

    let big = "4294967296";
    let body = format!("turn:\n  per_user_relay_allocation_limit: {big}\n");
    let got = load(&["--config-body", &body], &Env::default());
    assert_eq!(
        u32::MAX,
        got.turn.per_user_allocation_limit,
        "U1g a value above the carrier width saturates rather than wrapping"
    );
}

/// The CLI surface, which is where the default is visible to an operator: the generated row's
/// name, type token, default text and env name are the ones `go114 help-verbose` prints.
#[test]
fn the_generated_flag_row_describes_the_new_default() {
    let spec = specs()
        .iter()
        .find(|s| s.path == "turn.per_user_relay_allocation_limit")
        .expect("the leaf has a generated flag row");
    assert_eq!("24", spec.default_text, "U1g help-verbose default");
    assert_eq!(
        "LIVEKIT_TURN_PER_USER_RELAY_ALLOCATION_LIMIT", spec.env,
        "U1g the env name the go114 row carries"
    );
}
