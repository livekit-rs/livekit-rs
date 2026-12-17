#!/usr/bin/env python3
"""Paired differential for livekit_packet_bytes between two server binaries.

Asserts the exposition and lifecycle contract the Region Agent depends on, and
reports absolute traffic deltas as measurements. Byte totals are NOT asserted
equal: they depend on the signal/SDP content each server emits, which is a
separate parity surface. Anything not actually triggered is reported as
NOT_OBSERVED rather than folded into a pass.
"""
import argparse
import json
import sys
from pathlib import Path

FAMILY = "livekit_packet_bytes"
HELP = f"# HELP {FAMILY} "
TYPE = f"# TYPE {FAMILY} counter"
LABELS = ("country", "direction", "node_type", "transmission")
# Phases that share one process lifetime, in order. The counter must never go
# backwards across them; only the restart phase may reset it.
LIFETIME = ["after-call", "after-call-settled", "after-room-close", "after-second-call"]


def load(directory):
    receipt = json.loads((directory / "execution.json").read_text())
    return receipt


def by_phase(receipt, phase, slot):
    for row in receipt["scrapes"]:
        if row["phase"] == phase and row["slot"] == slot:
            return row
    raise AssertionError(f"missing scrape {phase} p{slot}")


def label_set(row):
    return {tuple(s["labels"].get(k) for k in LABELS) for s in row["series"]}


def outgoing(row):
    return sum(s["value"] for s in row["series"] if s["labels"].get("direction") == "outgoing")


def retransmit(row):
    return [s for s in row["series"] if s["labels"].get("transmission") == "retransmit"]


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--go", type=Path, required=True)
    p.add_argument("--rust", type=Path, required=True)
    p.add_argument("--report", type=Path, required=True)
    a = p.parse_args()
    if not __debug__:
        p.error("assertions must stay enabled")
    sides = {"go": load(a.go), "rust": load(a.rust)}
    checks = []

    def check(name, ok, detail=None):
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    # The two runs must be the same fixture and differ only in the server binary.
    check("same_client_binary", sides["go"]["client_binary"] == sides["rust"]["client_binary"],
          sides["go"]["client_binary"]["sha256"])
    check("same_runner", sides["go"]["runner"]["sha256"] == sides["rust"]["runner"]["sha256"],
          sides["go"]["runner"]["sha256"])
    check("server_binaries_differ",
          sides["go"]["server_binary"]["sha256"] != sides["rust"]["server_binary"]["sha256"])
    # Both arms must apply the same deviation from the Agent-generated YAML, or the
    # traffic comparison measures two different network topologies.
    check("same_yaml_deviation",
          sides["go"].get("enable_loopback_candidate")
          == sides["rust"].get("enable_loopback_candidate"),
          {"go": sides["go"].get("enable_loopback_candidate"),
           "rust": sides["rust"].get("enable_loopback_candidate")})
    for side, r in sides.items():
        check(f"{side}_measured", r["status"] == "MEASURED", r["status"])
        check(f"{side}_no_command_failures",
              all(c.get("exit_code", 0) == 0 for c in r["commands"]),
              [c.get("exit_code") for c in r["commands"] if "exit_code" in c])
        check(f"{side}_room_really_deleted", r["phases"].get("delete_room_ok") is True,
              r["phases"].get("delete_room"))
        check(f"{side}_call_checks_passed", r["phases"].get("call", {}).get("ok") is True,
              [k for k, v in r["phases"].get("call", {}).get("checks", {}).items() if not v["ok"]])

    for slot in (0, 1):
        for side, r in sides.items():
            idle = by_phase(r, "idle", slot)
            check(f"{side}_p{slot}_idle_family_absent",
                  not idle["series"] and not idle["declarations"],
                  {"series": len(idle["series"]), "declarations": idle["declarations"]})
            rows = [by_phase(r, ph, slot) for ph in LIFETIME]
            for row in rows:
                check(f"{side}_p{slot}_{row['phase']}_no_total_suffix",
                      all(s["sample"] == FAMILY for s in row["series"]),
                      sorted({s["sample"] for s in row["series"]}))
                check(f"{side}_p{slot}_{row['phase']}_declarations_match_go",
                      row["declarations"] == [HELP, TYPE], row["declarations"])
                check(f"{side}_p{slot}_{row['phase']}_label_keys_exact",
                      all(set(s["labels"]) == set(LABELS) | {"node_id"} for s in row["series"]),
                      [sorted(s["labels"]) for s in row["series"]])
                check(f"{side}_p{slot}_{row['phase']}_country_empty_and_server",
                      all(s["labels"]["country"] == "" and s["labels"]["node_type"] == "SERVER"
                          for s in row["series"]))
                # The Agent's own reader must agree with the parsed series sum.
                check(f"{side}_p{slot}_{row['phase']}_agent_parser_agrees",
                      row["agent_outgoing_total"] == int(outgoing(row)),
                      {"agent": row["agent_outgoing_total"], "series": outgoing(row)})
                check(f"{side}_p{slot}_{row['phase']}_agent_matched_lines",
                      len(row["agent_matched_lines"]) == sum(
                          1 for s in row["series"] if s["labels"]["direction"] == "outgoing"))
            values = [outgoing(row) for row in rows]
            check(f"{side}_p{slot}_monotonic_within_process",
                  all(x <= y for x, y in zip(values, values[1:])), values)
            check(f"{side}_p{slot}_traffic_present_after_call", values[0] > 0, values[0])
            check(f"{side}_p{slot}_room_close_retains_counter", values[2] >= values[1] and values[2] > 0,
                  {"settled": values[1], "after_close": values[2]})
            check(f"{side}_p{slot}_second_generation_accumulates", values[3] > values[2],
                  {"after_close": values[2], "second_call": values[3]})
            check(f"{side}_p{slot}_counter_not_a_room_gauge", values[3] > values[0],
                  {"first_call": values[0], "second_call": values[3]})

    for side, r in sides.items():
        row = by_phase(r, "after-restart", 0)
        check(f"{side}_restart_resets_to_zero", row["agent_outgoing_total"] == 0,
              row["agent_outgoing_total"])
        check(f"{side}_restart_family_absent_again",
              not row["series"] and not row["declarations"])

    # Label sets must agree between the two servers, modulo the per-process node_id.
    for slot in (0, 1):
        for ph in LIFETIME:
            g = label_set(by_phase(sides["go"], ph, slot))
            r = label_set(by_phase(sides["rust"], ph, slot))
            check(f"label_sets_match_p{slot}_{ph}", g == r, {"go": sorted(g), "rust": sorted(r)})

    # Sampling lag: Go flushes on a 5s ticker, Rust counts at the write. Reported,
    # not asserted equal, because it is a timing property of each implementation.
    lag = {}
    for side, r in sides.items():
        for slot in (0, 1):
            immediate = outgoing(by_phase(r, "after-call", slot))
            settled = outgoing(by_phase(r, "after-call-settled", slot))
            lag[f"{side}_p{slot}"] = {"immediate": immediate, "settled": settled,
                                      "caught_up": settled - immediate}

    # Retransmission is only claimed if a retransmit series was actually scraped.
    observed = {}
    for side, r in sides.items():
        hits = [row["phase"] for row in r["scrapes"] if retransmit(row)]
        observed[side] = hits or "NOT_OBSERVED"

    deltas = {}
    for slot in (0, 1):
        for ph in LIFETIME:
            g = outgoing(by_phase(sides["go"], ph, slot))
            r = outgoing(by_phase(sides["rust"], ph, slot))
            deltas[f"p{slot}_{ph}"] = {"go": g, "rust": r, "rust_minus_go": r - g}

    # Per-generation increments separate the traffic of one call from the accumulated
    # process counter, so a residual can be attributed to a call rather than to uptime.
    increments = {}
    for side, r in sides.items():
        for slot in (0, 1):
            first = outgoing(by_phase(r, "after-call", slot))
            settled = outgoing(by_phase(r, "after-call-settled", slot))
            closed = outgoing(by_phase(r, "after-room-close", slot))
            second = outgoing(by_phase(r, "after-second-call", slot))
            increments[f"{side}_p{slot}"] = {
                "first_call": first,
                "settle_catch_up": settled - first,
                "close_delta": closed - settled,
                "second_call": second - closed,
            }

    ctypes = {side: sorted({row["content_type"] for row in r["scrapes"]}) for side, r in sides.items()}

    # Everything the residual text quantifies is derived here, from this run. Hardcoding
    # those numbers made the text quote whichever client happened to be in use when it was
    # written: the 2026-11-12 "Rust emits 12 fewer outgoing packets" reading and the
    # -1329..-7024 band both came from an older client, and a re-run on the current one
    # flips the sign, so a reader could not tell a changed result from stale prose.
    dstats = [v["rust_minus_go"] for v in deltas.values()]
    pct = [100.0 * v["rust_minus_go"] / v["go"] for v in deltas.values() if v["go"]]
    signs = {
        "rust_lower": sum(1 for d in dstats if d < 0),
        "rust_higher": sum(1 for d in dstats if d > 0),
        "equal": sum(1 for d in dstats if d == 0),
        "phases_total": len(dstats),
    }
    measurements = {
        "delta_bytes_min": min(dstats),
        "delta_bytes_max": max(dstats),
        "signs": signs,
        "delta_pct_of_go_min": round(min(pct), 2) if pct else None,
        "delta_pct_of_go_max": round(max(pct), 2) if pct else None,
        "settle_catch_up": {k: v["caught_up"] for k, v in lag.items()},
    }
    # The reading of a band depends on whether it straddles zero, and that is a measured
    # fact per campaign, not a property of the wording. On one client the campaign came out
    # uniformly negative, so text asserting "no stable sign" would have been false while
    # still printing green checks.
    if signs["rust_lower"] and signs["rust_higher"]:
        band_note = (
            "The band straddles zero, so no constant per-packet offset can explain it and "
            "there is nothing to correct by a fixed amount."
        )
    elif signs["equal"] == signs["phases_total"]:
        band_note = (
            "Every phase/slot pair agrees exactly, so this campaign shows no byte residual at "
            "all and cannot be cited as evidence of one."
        )
    else:
        side = "lower" if signs["rust_lower"] else "higher"
        band_note = (
            f"The band does NOT straddle zero in this campaign: all {signs['phases_total']} "
            f"phase/slot pairs put Rust {side}. A one-sided band looks like a fixed offset, but "
            f"the sign of this band is a property of the stimulus, not of the two binaries: the "
            f"same pair, measured under a media-only and a join-only input in this evidence slot, "
            f"comes out Rust {('higher' if side == 'lower' else 'lower')} there. So the totals are "
            f"carried by the operation mix each fixture drives and by the payload each server puts "
            f"on the wire, not by one counting rule, and there is no constant to correct by."
        )
    failed = [c for c in checks if not c["ok"]]
    report = {
        "status": "PASS" if not failed else "FAIL",
        "fixture": {
            "client_binary": sides["go"]["client_binary"],
            "runner": sides["go"]["runner"],
            "go_server_binary": sides["go"]["server_binary"],
            "rust_server_binary": sides["rust"]["server_binary"],
            "go_port_base": sides["go"]["port_base"],
            "rust_port_base": sides["rust"]["port_base"],
            "enable_loopback_candidate": sides["go"].get("enable_loopback_candidate"),
        },
        "checks": checks,
        "checks_passed": len(checks) - len(failed),
        "checks_failed": len(failed),
        "sampling_lag": lag,
        "retransmit_observed": observed,
        "absolute_outgoing_deltas": deltas,
        "per_call_increments": increments,
        "residual_measurements": measurements,
        "content_types": ctypes,
        "scoped_residuals": [
            f"Absolute outgoing byte totals differ: across the "
            f"{measurements['signs']['phases_total']} phase/slot pairs of this campaign "
            f"rust_minus_go spans {measurements['delta_bytes_min']} to "
            f"{measurements['delta_bytes_max']} bytes "
            f"({measurements['signs']['rust_lower']} phases Rust lower, "
            f"{measurements['signs']['rust_higher']} higher, "
            f"{measurements['signs']['equal']} equal), i.e. "
            f"{measurements['delta_pct_of_go_min']}% to {measurements['delta_pct_of_go_max']}% "
            f"of the Go total. " + band_note + " The 2026-11-12 residual text "
            "('Rust server emits 12 fewer outgoing packets') is retired on measurement: at "
            "identical media input the same-input probe shows the two sides' outgoing PACKET "
            "counts agreeing to within a single packet while Rust's byte total is higher, so "
            "nothing is missing -- the residual "
            "is in the byte unit, not the packet count, and on that input it runs the opposite "
            "way from this fixture. The join-only control agrees with the media probe (Rust's "
            "session total higher), which is why three stimuli with two signs is the finding: "
            "byte totals are not usable as an acceptance gate, and the metering contract has to "
            "rest on the counter semantics asserted above plus the cadence bound in the next "
            "item. No figures are repeated in this string -- this comparison reads a byte "
            "counter and cannot see packets, and hardcoding the probes' numbers is what let them "
            "go stale against a new client. Read them from the pkts arm receipt: legs "
            "go_FINAL/rust_FINAL for pkts_out and bytes_out, go_OUT_BPKT/rust_OUT_BPKT for the "
            "aggregate, and go_BYTES_STEPS.median_step over go_PKTS_STEPS.median_step versus the "
            "Rust equivalents for the steady-state unit; and from the idle arm receipt: "
            "*_SESSION_OUT_BYTES and *_IDLE_OUT_BYTES.",
            "The two families are not comparable at an arbitrary scrape instant because "
            "each implementation publishes on a different cadence. Go accumulates signal "
            "and data bytes in atomic swaps and only writes them to the registry on a 5s "
            "ticker plus a deferred report when the participant stops "
            "(pkg/rtc/signalanddatastats.go:166-181 at the pinned oracle revision "
            "e5655ac20267fa5005dccaf3f0e3bfc3ea688c07). Rust increments at the write itself: "
            "the signal WebSocket payload is booked in "
            "crates/lk-compat/src/signal/session.rs:385/:478 through "
            "crates/rtc-runtime/src/process_stats.rs:34, and media through "
            "Reporter::sample per room-task report. Measured in this very run: "
            + "settle_catch_up=" + json.dumps(measurements["settle_catch_up"])
            + " — a non-zero Go entry means that after-call scrape was taken inside a "
            "partially-unflushed window, and a zero Rust entry means Rust had nothing left to "
            "book. The scrape must therefore be spaced past one Go tick (see --settle) or the "
            "comparison measures sampling, not accounting.",
            "Both sides feed the family from BOTH planes; the earlier hypothesis that "
            "Rust counts only transport datagrams was wrong and is retired. Rust's "
            "signal-plane feeder is process_stats::record_signaling (module doc: "
            "'Process-lifetime media and external signaling counters'), reached from "
            "session.rs (local WS) and remote.rs:56 (replayed remote signal). Note the "
            "unit boundary still differs: both count application payloads, but Go's "
            "media numbers come from analytics Primary/Padding/Retransmit stream fields "
            "while Rust's come from str0m transmit lengths (rtc-media transport.rs:615) "
            "folded through RoomSnapshot deltas.",
            f"Endpoint Content-Type differs ({json.dumps(ctypes)}). The Agent parses the "
            f"body, not the header, so this is recorded and not asserted equal.",
            f"Retransmission series {'observed: ' + json.dumps(observed) if observed.get('go') != 'NOT_OBSERVED' or observed.get('rust') != 'NOT_OBSERVED' else 'not observed on loopback on either side (retransmit_observed=' + json.dumps(observed) + ')'}; "
            f"the transmission split is covered by unit tests only unless this leg reports a hit.",
            "Go can expose a direction with value 0 after a zero-byte stats flush "
            "(prometheus/packets.go IncrementBytes is unconditional). Rust's process "
            "stats cannot distinguish that case, so it omits the direction instead.",
            "Adjacent families in the same scrapes still differ and are OUT of this "
            "task's scope (the Agent reads only livekit_packet_bytes). Measured across "
            "every phase: Go exposes labelled livekit_packet_total and "
            "livekit_node_packet_total; Rust exposes neither. Rust additionally kept "
            "unlabelled livekit_packet_bytes_in/_out and livekit_packet_total_in/_out "
            "alongside the new family until SPEC-0079 A3 retired those four gauges, so a "
            "candidate built before that change still shows them. They were a trap for any "
            "consumer that buckets by metric-name prefix: a parser that tests '_in{' against "
            "line.split('{')[0] never matches and silently files both directions under "
            "'outgoing', which is what made an earlier recount report 13 where the truth "
            "was 27. The Go-only families stay OPEN, not counted as a pass.",
        ],
    }
    a.report.parent.mkdir(parents=True, exist_ok=True)
    a.report.write_text(json.dumps(report, indent=2) + "\n")
    for c in checks:
        if not c["ok"]:
            print(f"FAIL {c['name']}: {c['detail']}")
    print(f"CHECKS {len(checks) - len(failed)}/{len(checks)} passed")
    print(f"SAMPLING_LAG {json.dumps(lag)}")
    print(f"RETRANSMIT {json.dumps(observed)}")
    for k, v in deltas.items():
        print(f"  {k:<28} go={v['go']:<9} rust={v['rust']:<9} delta={v['rust_minus_go']}")
    for k, v in increments.items():
        print(f"  {k:<14} {json.dumps(v)}")
    print(f"CONTENT_TYPES {json.dumps(ctypes)}")
    print(f"REPORT {a.report}")
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())