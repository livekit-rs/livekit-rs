//! Help text in urfave/cli v3's layout (`CLI/template.go`, `CLI/docs.go`):
//! `NAME` / `USAGE` / `VERSION` / `DESCRIPTION` / `COMMANDS` / `GLOBAL OPTIONS`,
//! flag lines `--name value<TAB>usage (default: X) [$ENV]` aligned like Go's
//! tabwriter (padding 2). `help-verbose` additionally lists every generated flag
//! (usage `generated`); upstream prints those in random map order, we print them
//! in tree order.

use crate::ProgramInfo;
use crate::cli::{BASE_FLAGS, BaseKind, HELP_COMMAND_USAGE, SUBCOMMANDS};
use crate::generated::{Kind, specs};

const USAGE: &str = "High performance WebRTC server";
const DESCRIPTION: &str = "run without subcommands to start the server";

/// `--version` line, byte-identical to upstream urfave/cli: `{name} version {ver}`.
pub(crate) fn version_line(info: &ProgramInfo) -> String {
    format!("{} version {}", info.binary_name, info.product_version)
}

/// urfave `unquoteUsage`: a back-quoted word is the value placeholder.
fn unquote_usage(usage: &str) -> (Option<String>, String) {
    if let Some(start) = usage.find('`')
        && let Some(len) = usage[start + 1..].find('`')
    {
        let name = &usage[start + 1..start + 1 + len];
        let text = format!("{}{}{}", &usage[..start], name, &usage[start + 2 + len..]);
        return (Some(name.to_string()), text);
    }
    (None, usage.to_string())
}

struct FlagLine {
    left: String,
    right: String,
}

fn flag_line(
    name: &str,
    short: Option<char>,
    takes_value: bool,
    multi: bool,
    usage: &str,
    default_text: &str,
    env: Option<&str>,
) -> FlagLine {
    let (placeholder, usage) = unquote_usage(usage);
    let placeholder = if takes_value {
        Some(placeholder.unwrap_or_else(|| "string".into()))
    } else {
        None
    };
    let one = |n: &str| {
        let dashes = if n.len() == 1 { "-" } else { "--" };
        match &placeholder {
            Some(p) => format!("{dashes}{n} {p}"),
            None => format!("{dashes}{n}"),
        }
    };
    let mut left = one(name);
    if let Some(s) = short {
        left = format!("{left}, {}", one(&s.to_string()));
    }
    if multi {
        left = format!("{left} [ {left} ]");
    }
    let mut right = usage;
    if !default_text.is_empty() {
        right = format!("{right} (default: {default_text})");
    }
    let mut right = right.trim().to_string();
    if let Some(e) = env {
        right = format!("{right} [${e}]");
    }
    FlagLine { left, right }
}

fn render_columns(out: &mut String, rows: &[FlagLine]) {
    let width = rows
        .iter()
        .map(|r| r.left.chars().count())
        .max()
        .unwrap_or(0)
        + 2;
    for r in rows {
        let pad = width - r.left.chars().count();
        out.push_str("\n   ");
        out.push_str(&r.left);
        out.push_str(&" ".repeat(pad));
        out.push_str(&r.right);
    }
}

fn global_flag_rows(verbose: bool, include_version: bool) -> Vec<FlagLine> {
    let mut rows = Vec::new();
    for f in BASE_FLAGS.iter().filter(|f| !f.hidden) {
        let default = "";
        rows.push(flag_line(
            f.name,
            None,
            f.kind != BaseKind::Bool,
            f.kind == BaseKind::StrSlice,
            f.usage,
            default,
            f.env,
        ));
    }
    if verbose {
        for s in specs() {
            // urfave help uses flag display names, not strconv ENV type names.
            // An unset *int DefaultText is empty, so IntFlag displays its zero.
            let display_default = if s.kind == Kind::Int && s.default_text.is_empty() {
                "0"
            } else {
                &s.default_text
            };
            let mut row = flag_line(
                &s.path,
                None,
                s.kind.takes_value(),
                false,
                "generated",
                display_default,
                Some(s.env.as_str()),
            );
            if s.kind.takes_value() {
                let display_kind = match s.kind {
                    Kind::Int32 => "int",
                    Kind::Float | Kind::Float32 => "float",
                    Kind::Uint8 | Kind::Uint16 | Kind::Uint32 | Kind::Uint64 => "uint",
                    _ => s.kind.go_name(),
                };
                row.left = row.left.replace(" string", &format!(" {display_kind}"));
            }
            rows.push(row);
        }
    }
    // commands.go helpVerbose replaces Flags with base+generated only;
    // unlike initialized root help, ShowAppHelp does not inject help/version.
    if verbose {
        return rows;
    }
    rows.push(flag_line(
        "help",
        Some('h'),
        false,
        false,
        "show help",
        "",
        None,
    ));
    if include_version {
        rows.push(flag_line(
            "version",
            Some('v'),
            false,
            false,
            "print the version",
            "",
            None,
        ));
    }
    rows
}

/// Root help (`--help`, `help`, `help-verbose` with `verbose`).
pub(crate) fn root_help(info: &ProgramInfo, verbose: bool) -> String {
    let name = &info.binary_name;
    let mut out = String::new();
    out.push_str(&format!("NAME:\n   {name} - {USAGE}\n\n"));
    out.push_str(&format!(
        "USAGE:\n   {name} [global options] [command [command options]]\n\n"
    ));
    out.push_str(&format!("VERSION:\n   {}\n\n", info.product_version));
    out.push_str(&format!("DESCRIPTION:\n   {DESCRIPTION}\n\n"));
    out.push_str("COMMANDS:");
    let mut cmds: Vec<(String, &str)> = SUBCOMMANDS
        .iter()
        .filter(|c| !c.hidden)
        .map(|c| (c.name.to_string(), c.usage))
        .collect();
    cmds.push(("help, h".to_string(), HELP_COMMAND_USAGE));
    let width = cmds.iter().map(|(n, _)| n.len()).max().unwrap_or(0) + 2;
    for (n, u) in &cmds {
        out.push_str(&format!("\n   {n}{}{u}", " ".repeat(width - n.len())));
    }
    out.push_str("\n\nGLOBAL OPTIONS:");
    render_columns(&mut out, &global_flag_rows(verbose, true));
    out.push('\n');
    out
}

/// Subcommand help (`<cmd> --help`, `help <cmd>`).
pub(crate) fn command_help(info: &ProgramInfo, command: &str) -> String {
    let name = &info.binary_name;
    if command == "help" {
        let mut out = format!(
            "NAME:\n   {name} help - {HELP_COMMAND_USAGE}\n\nUSAGE:\n   {name} help [command]\n\nGLOBAL OPTIONS:"
        );
        let globals: Vec<FlagLine> = global_flag_rows(false, false)
            .into_iter()
            .filter(|r| !r.left.starts_with("--help"))
            .collect();
        render_columns(&mut out, &globals);
        out.push('\n');
        return out;
    }
    let usage = SUBCOMMANDS
        .iter()
        .find(|c| c.name == command)
        .map(|c| c.usage)
        .unwrap_or(HELP_COMMAND_USAGE);
    let mut out = String::new();
    out.push_str(&format!("NAME:\n   {name} {command} - {usage}\n\n"));
    out.push_str(&format!("USAGE:\n   {name} {command} [options]\n\n"));
    out.push_str("OPTIONS:");
    let mut own = Vec::new();
    if command == "create-join-token" {
        own.push(flag_line(
            "room",
            None,
            true,
            false,
            "name of room to join",
            "",
            None,
        ));
        own.push(flag_line(
            "identity",
            None,
            true,
            false,
            "identity of participant that holds the token",
            "",
            None,
        ));
        own.push(flag_line(
            "recorder",
            None,
            false,
            false,
            "creates a hidden participant that can only subscribe",
            "",
            None,
        ));
    }
    own.push(flag_line(
        "help",
        Some('h'),
        false,
        false,
        "show help",
        "",
        None,
    ));
    render_columns(&mut out, &own);
    out.push_str("\n\nGLOBAL OPTIONS:");
    let globals: Vec<FlagLine> = global_flag_rows(false, false)
        .into_iter()
        .filter(|r| !r.left.starts_with("--help"))
        .collect();
    render_columns(&mut out, &globals);
    out.push('\n');
    out
}

/// Built-in help command below an ordinary command (ShowCommandHelp on its
/// locally registered `help`/`h` topic); it has no local flags.
pub(crate) fn nested_builtin_help(info: &ProgramInfo, parent: &str) -> String {
    let name = &info.binary_name;
    let mut out = format!(
        "NAME:\n   {name} {parent} help - {HELP_COMMAND_USAGE}\n\nUSAGE:\n   {name} {parent} help [command]\n\nGLOBAL OPTIONS:"
    );
    let globals: Vec<FlagLine> = global_flag_rows(false, false)
        .into_iter()
        .filter(|r| !r.left.starts_with("--help"))
        .collect();
    render_columns(&mut out, &globals);
    out.push('\n');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placeholder_from_backticks() {
        let l = flag_line(
            "cpuprofile",
            None,
            true,
            false,
            "write CPU profile to `file`",
            "",
            None,
        );
        assert_eq!(l.left, "--cpuprofile file");
        assert_eq!(l.right, "write CPU profile to file");
        let l = flag_line("bind", None, true, true, "x", "", None);
        assert_eq!(l.left, "--bind string [ --bind string ]");
        let l = flag_line(
            "keys",
            None,
            true,
            false,
            "api keys",
            "",
            Some("LIVEKIT_KEYS"),
        );
        assert_eq!(l.right, "api keys [$LIVEKIT_KEYS]");
    }

    #[test]
    fn verbose_generated_rows_match_actual_fixed_go_cohort() {
        let info = ProgramInfo {
            binary_name: "livekit-server".into(),
            product_version: "0.1.0".into(),
            compat_version: "1.13.10",
        };
        let rendered = root_help(&info, true);
        let mut actual: Vec<String> = rendered
            .lines()
            .filter(|line| line.contains("  generated"))
            .map(|line| line.to_string())
            .collect();
        actual.sort_unstable();
        // Historical baseline: the v1.13.10 Go-cohort fixture, kept verbatim.
        let fixture = include_str!("../tests/fixtures/cli-verbose-generated-v1.13.10.txt");
        let mut expected: Vec<String> = fixture.lines().map(|line| line.to_string()).collect();
        // SPEC-0079 U1a — the ONE verified increment. Derived from the pinned go114
        // binary (SHA-256 prefix `9e6f673d27908c60`): `go114 help-verbose | grep
        // room_exclude_regex` yields `--prometheus.room_exclude_regex string  generated
        // [$LIVEKIT_PROMETHEUS_ROOM_EXCLUDE_REGEX]` (type `string`, empty default, so no
        // `(default:)`). Its 38-char left is shorter than the table's 125-char max, so
        // reusing the existing alignment column leaves every other row byte-identical.
        let anchor = expected
            .iter()
            .find(|line| line.contains("--prometheus.username string"))
            .expect("prometheus.username anchor row");
        let col = anchor.find("generated").expect("generated column");
        let left = "--prometheus.room_exclude_regex string";
        let pad = col.saturating_sub(3 + left.chars().count());
        expected.push(format!(
            "   {left}{}generated [$LIVEKIT_PROMETHEUS_ROOM_EXCLUDE_REGEX]",
            " ".repeat(pad)
        ));
        // SPEC-0079 U1a — the second verified increment: `node_stats.host_cpu`. From the
        // same pinned go114 binary, `help-verbose` yields
        // `--node_stats.host_cpu  generated (default: false) [$LIVEKIT_NODE_STATS_HOST_CPU]`.
        // Booleans render with NO type token (matching the `--development` fixture rows), so
        // the 21-char left is far shorter than the shared column; reusing `col` keeps every
        // other row byte-identical.
        let left = "--node_stats.host_cpu";
        let pad = col.saturating_sub(3 + left.chars().count());
        expected.push(format!(
            "   {left}{}generated (default: false) [$LIVEKIT_NODE_STATS_HOST_CPU]",
            " ".repeat(pad)
        ));
        // SPEC-0079 U1b — the third verified increment: `limit.max_agent_dispatches_per_room`.
        // From the same pinned go114 binary, `help-verbose` yields
        // `--limit.max_agent_dispatches_per_room int  generated (default: 100)
        // [$LIVEKIT_LIMIT_MAX_AGENT_DISPATCHES_PER_ROOM]`. A signed `int` renders the type
        // token (unlike bool) with a non-empty default, mirroring the bare-`i64` limit rows
        // (`max_room_name_length`). Reusing `col` keeps every other row byte-identical.
        let left = "--limit.max_agent_dispatches_per_room int";
        let pad = col.saturating_sub(3 + left.chars().count());
        expected.push(format!(
            "   {left}{}generated (default: 100) [$LIVEKIT_LIMIT_MAX_AGENT_DISPATCHES_PER_ROOM]",
            " ".repeat(pad)
        ));
        // SPEC-0079 U1b — the fourth verified increment:
        // `limit.max_data_tracks_per_participant`. From the same pinned go114 binary,
        // `help-verbose` yields `--limit.max_data_tracks_per_participant int  generated
        // (default: 20) [$LIVEKIT_LIMIT_MAX_DATA_TRACKS_PER_PARTICIPANT]`. A signed `int`
        // with a non-empty default, mirroring the bare-`i64` limit rows. Reusing `col`
        // keeps every other row byte-identical.
        let left = "--limit.max_data_tracks_per_participant int";
        let pad = col.saturating_sub(3 + left.chars().count());
        expected.push(format!(
            "   {left}{}generated (default: 20) [$LIVEKIT_LIMIT_MAX_DATA_TRACKS_PER_PARTICIPANT]",
            " ".repeat(pad)
        ));
        // SPEC-0079 U1b — the fifth verified increment:
        // `limit.max_lk_attributes_size`. From the same pinned go114 binary,
        // `help-verbose` yields `--limit.max_lk_attributes_size uint  generated
        // (default: 2048) [$LIVEKIT_LIMIT_MAX_LK_ATTRIBUTES_SIZE]`. An unsigned `uint32`
        // renders the `uint` type token (same as `limit.max_attributes_size`) with a
        // non-empty default. Reusing `col` keeps every other row byte-identical.
        let left = "--limit.max_lk_attributes_size uint";
        let pad = col.saturating_sub(3 + left.chars().count());
        expected.push(format!(
            "   {left}{}generated (default: 2048) [$LIVEKIT_LIMIT_MAX_LK_ATTRIBUTES_SIZE]",
            " ".repeat(pad)
        ));
        // SPEC-0079 U1c — the sixth through ninth verified increments: the four
        // `external_ip_*` leaves. From the same pinned go114 binary (sealed
        // `go114-help-verbose-u1c.txt` rows 66/76/80/181), `help-verbose` yields
        // `--rtc.external_ip_retries int  generated (default: 0)` plus three
        // `duration  generated (default: 0s)` rows for `external_ip_stun_timeout`,
        // `external_ip_retry_interval` and `external_ip_validation_timeout`
        // (`mediatransportutil pkg/rtcconfig/config.go:56-62`; Go `int` and
        // `time.Duration`, both zero-valued). Every left column is shorter than the
        // table's 127-char max, so reusing `col` keeps all other rows byte-identical.
        for (left, row) in [
            ("--rtc.external_ip_retries int", "0"),
            ("--rtc.external_ip_stun_timeout duration", "0s"),
            ("--rtc.external_ip_retry_interval duration", "0s"),
            ("--rtc.external_ip_validation_timeout duration", "0s"),
        ] {
            let pad = col.saturating_sub(3 + left.chars().count());
            let env = left[2..]
                .split(' ')
                .next()
                .unwrap()
                .to_uppercase()
                .replace('.', "_");
            expected.push(format!(
                "   {left}{}generated (default: {row}) [$LIVEKIT_{env}]",
                " ".repeat(pad)
            ));
        }
        // SPEC-0079 U1e F4 — the next verified increment: `webhook.block_private_addresses`.
        // From the same pinned go114 binary, `help-verbose` yields
        // `--webhook.block_private_addresses  generated (default: false)
        // [$LIVEKIT_WEBHOOK_BLOCK_PRIVATE_ADDRESSES]` (`webhook.WebHookConfig` declares a
        // `bool`, and a bool carries no type token, as `--node_stats.host_cpu` above). Its
        // 33-char left is far shorter than the shared column, so reusing `col` keeps every
        // other row byte-identical.
        let left = "--webhook.block_private_addresses";
        let pad = col.saturating_sub(3 + left.chars().count());
        expected.push(format!(
            "   {left}{}generated (default: false) [$LIVEKIT_WEBHOOK_BLOCK_PRIVATE_ADDRESSES]",
            " ".repeat(pad)
        ));
        // SPEC-0079 U1g — a value move rather than a new row: the fixture carries the v1.13.10
        // default for `--turn.per_user_relay_allocation_limit`. The same pinned go114 binary
        // renders that row with `(default: 24)` (`pkg/config/config.go:70-77`), and because the
        // old and new spellings are both two characters the row keeps its column padding, so this
        // replaces the number alone and leaves every other row byte-identical.
        let row = expected
            .iter()
            .position(|line| line.contains("--turn.per_user_relay_allocation_limit"))
            .expect("turn.per_user_relay_allocation_limit fixture row");
        let moved = expected[row].replace("(default: 12)", "(default: 24)");
        assert_ne!(
            moved, expected[row],
            "the v1.13.10 row must be the one that moves"
        );
        expected[row] = moved;
        // SPEC-0079 U1e F3 — a new row rather than a value move: `turn.per_allocation_permission_limit`
        // does not exist in v1.13.10. From the same pinned go114 binary, `help-verbose` yields
        // `--turn.per_allocation_permission_limit int  generated (default: 32)
        // [$LIVEKIT_TURN_PER_ALLOCATION_PERMISSION_LIMIT]` (`pkg/config/config.go:356-360`, the
        // constant at `:79`). A bare `i64` renders the `int` token exactly like its sibling row,
        // and its 41-char left column is shorter than the shared one, so reusing `col` keeps
        // every other row byte-identical.
        let left = "--turn.per_allocation_permission_limit int";
        let pad = col.saturating_sub(3 + left.chars().count());
        expected.push(format!(
            "   {left}{}generated (default: 32) [$LIVEKIT_TURN_PER_ALLOCATION_PERMISSION_LIMIT]",
            " ".repeat(pad)
        ));
        // SPEC-0079 U1d — the next four verified increments: the `rtc.rtx_budget` leaves. From the
        // same pinned go114 binary (sealed help capture `u2u-u1-help-20261220T215804Z-w4h5fd5i9ja`,
        // rows 48/115/133/253), `help-verbose` yields
        // `--rtc.rtx_budget.audio.burst_bytes int  generated (default: 4000)`,
        // `--rtc.rtx_budget.video.burst_bytes int  generated (default: 64000)` and two
        // `--rtc.rtx_budget.{audio,video}.max_ratio float  generated (default: 0)` rows
        // (`pkg/sfu/rtxbudget.go:25-44` consumed at `pkg/config/config.go:168,670`). `float` is the
        // type token the fixture already uses (`agents.target_load`), and each left column stays
        // shorter than the shared one, so reusing `col` keeps every other row byte-identical.
        for (left, row) in [
            ("--rtc.rtx_budget.audio.burst_bytes int", "4000"),
            ("--rtc.rtx_budget.audio.max_ratio float", "0"),
            ("--rtc.rtx_budget.video.burst_bytes int", "64000"),
            ("--rtc.rtx_budget.video.max_ratio float", "0"),
        ] {
            let pad = col.saturating_sub(3 + left.chars().count());
            let env = left[2..]
                .split(' ')
                .next()
                .unwrap()
                .to_uppercase()
                .replace('.', "_");
            expected.push(format!(
                "   {left}{}generated (default: {row}) [$LIVEKIT_{env}]",
                " ".repeat(pad)
            ));
        }
        // SPEC-0079 U1d — the next two verified increments: the `rtc.flexfec` leaves. From the
        // same pinned go114 binary (sealed `help-go1141.txt` rows 47/251), `help-verbose` yields
        // `--rtc.flexfec.downstream_enabled  generated (default: false)` and the matching
        // upstream row (`pkg/config/config.go:172,270-276`). Both are bare `bool`s, so — as for
        // `webhook.block_private_addresses` above — the row carries no type token. Each left
        // column stays shorter than the shared one, so reusing `col` keeps every other row
        // byte-identical.
        for key in ["flexfec.downstream_enabled", "flexfec.upstream_enabled"] {
            let left = format!("--rtc.{key}");
            let pad = col.saturating_sub(3 + left.chars().count());
            expected.push(format!(
                "   {left}{}generated (default: false) [$LIVEKIT_RTC_{}]",
                " ".repeat(pad),
                key.to_uppercase().replace('.', "_")
            ));
        }
        // SPEC-0079 U1e — the row pair the `token_revocation` section brings: the sealed go114
        // capture (`u2u-u1-help-20261220T215804Z-w4h5fd5i9ja`, rows 203/233) prints
        // `--token_revocation.ttl duration  generated (default: 0s)` and
        // `--token_revocation.enabled  generated (default: false)`
        // (`pkg/config/config.go:133,599-606`). The generator renders the struct's zero values,
        // not the 11 m 10 s default the revocation *client* carries
        // (`revoketokenclient.go:26`), and the bare `bool` drops its type token exactly like
        // `--webhook.block_private_addresses` above. Both left columns are shorter than the
        // shared one, so reusing `col` keeps every other row byte-identical.
        for (left, row) in [
            ("--token_revocation.ttl duration", "0s"),
            ("--token_revocation.enabled", "false"),
        ] {
            let pad = col.saturating_sub(3 + left.chars().count());
            let env = left[2..]
                .split(' ')
                .next()
                .unwrap()
                .to_uppercase()
                .replace('.', "_");
            expected.push(format!(
                "   {left}{}generated (default: {row}) [$LIVEKIT_{env}]",
                " ".repeat(pad)
            ));
        }
        expected.sort_unstable();
        // Only upstream's map-dependent generated-row order is normalized.
        // Full row bytes, default values, multiplicity and column padding match. Any
        // further deviation from baseline-plus-this-verified-row still fails here.
        assert_eq!(actual, expected);
        assert_eq!(Kind::Float.go_name(), "float64");
        assert_eq!(Kind::Uint64.go_name(), "uint64");
    }

    #[test]
    fn hidden_flags_not_listed() {
        let info = ProgramInfo {
            binary_name: "livekit-server".into(),
            product_version: "0.1.0".into(),
            compat_version: "1.13.10",
        };
        let h = root_help(&info, false);
        assert!(h.starts_with("NAME:\n   livekit-server - High performance WebRTC server"));
        assert!(!h.contains("disable-strict-config"));
        assert!(!h.contains("create-join-token"));
        assert!(h.contains("--dev  ") || h.contains("--dev "));
        let v = root_help(&info, true);
        assert!(v.contains("--development"));
        assert!(v.contains("generated (default: 7881) [$LIVEKIT_RTC_TCP_PORT]"));
    }
}
