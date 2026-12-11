#!/usr/bin/env python3
"""C368-q: AddTrack reclaims pending slots whose publication timed out, before it refuses.

The pinned baseline caps how many track declarations a participant may have *pending media* for at
once, and then — this is the part that matters for a client — it frees those slots when it hits the
cap. `pkg/rtc/participant.go:3094-3100` (v1.13.10, pinned commit `e5655ac2`):

    if len(p.pendingTracks) >= cMaxPendingTracks && p.supervisor != nil {
        for _, id := range p.supervisor.TimedOutPublications() {
            p.releasePendingTrackLocked(id)
        }
    }
    if len(p.pendingTracks) >= cMaxPendingTracks { ... LIMIT_EXCEEDED ... }

`releasePendingTrackLocked` (:2986-3028) drops the declaration, removes the supervisor's record and
tells the client with `TrackUnpublished`. So a publisher that abandoned 20 declares — an app that
called `publishTrack` on a device that produced no frames, a page that lost a getUserMedia track
before negotiation, a renegotiation that never completed — is locked out *temporarily*: 20 abandoned
declares cost it the wait up to `publishWaitDuration`, after which the 21st declaration succeeds again.

The candidate had no reclaim step at all: `crates/rtc-core/src/room/publish.rs` counted pending slots
and refused, and nothing in `crates/rtc-core/src/room/error_supervision.rs` was consulted at admission
time. `publishWaitDuration` is 30s in the baseline and `PUBLISH_WAIT` is 30s in the candidate, and
both engines default `reconnect_on_publication_error` to false (`pkg/service/roommanager.go:458-461`,
`crates/lk-config/src/normalize.rs:654`), so on a stock node the state is permanent: the participant
can never publish again on that peer connection. A client recovers only by reconnecting, which no
ordinary app does on a publish refusal.

Three further divergences sit in the same function and are graded here because the same requests
reveal them:

  * ordering — the baseline decides the *pending cap* before the cid-busy/queued branch, so at the cap
    a repeated cid answers LIMIT_EXCEEDED; the candidate checked cid-busy first and answered QUEUED.
  * the per-cid queue cap — the baseline rejects once a cid holds 3 `trackInfos` (i.e. after 2 queued
    entries) with "too many pending queued tracks, rejecting new track, numPendingTracksQueued: %d";
    the candidate accepted a third queued entry and its message is different text with no count.
  * the sid branch — upstream answers NOT_FOUND with an *empty* message; the candidate wrote
    "track not found". (`YAML`-adjacent ledger row
    `SIGNAL:AddTrack.RequestResponse.SourceDiagnosticFields` records the same class of finding.)

Measurement is a real Chromium publisher (livekit-client 2.23.0, fake capture devices) against a
launched node of each engine, on identical config bytes, in either Redis topology. The signal leg is
the SDK's own connection, which is what arms the baseline's monitor (`onPublisherInitialConnected` ->
`SetPublisherPeerConnectionConnected(true)`); the declarations go out through the SDK's
`client.sendRequest` with synthetic cids, because the state under test is "declared, media never
arrived", which no public SDK call can arrange. Every WebSocket frame is mirrored losslessly and
decoded with the pinned `@livekit/protocol`, so the witness is the wire.

Usage:
    python3 tests/interop/addtrack-pending-slot-reclaim/run-pair.py \
        --official /path/to/livekit-server --rust target/release/livecloud --output /tmp/out \
        [--runs 2] [--redis-mode {isolated,shared}] [--wait-ms 31000]

Exits 1 if a graded axis diverges, 2 if a leg did not complete, 0 on alignment.

`--redis-mode`, the per-leg broker audit block and the port reservation are reused from
`tests/interop/prom-listener-route-policy/run-pair.py` (imported here, not reimplemented), so the
topology switch behaves and is recorded identically across the two rounds: `isolated` (default) gives
each engine leg its own owned broker, `shared` runs both against one instance held until teardown and
flushed between legs.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import shutil
import subprocess
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
INTEROP = HERE.parent


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


base = _load("paired_base", INTEROP / "room-create-contract" / "run-paired.py")
prom = _load("prom_route_base", INTEROP / "prom-listener-route-policy" / "run-pair.py")

PUBLISHER = HERE / "publisher.mjs"
ROOM_PREFIX = "owned-addtrack-reclaim"

# The baseline's own numbers, read out of the pinned checkout and asserted against the receipts: a
# run that does not actually reach the cap measures nothing.
C_MAX_PENDING = 20
C_MAX_QUEUED = 3
PUBLISH_WAIT_SECONDS = 30
# The baseline's monitor refreshes each publication's error on a 1s tick
# (participant_supervisor.go:29 `monitorInterval = 1 * time.Second`, :189-195), so a release that is
# *not* gate-driven is uncorrelated with the request that found the cap reached; a gate-driven one is a
# few milliseconds after it. What is graded is therefore "the releases are attributed to this request",
# not the millisecond figure itself: the first green pass of this harness diverged 4 ms vs 2 ms, which is
# host scheduling, not engine behaviour. The raw offsets stay in the receipt either way.
RECLAIM_INSIDE_REQUEST_MS = 1000
# One answer's comparable face. `echo_json` is the whole AddTrackRequest as the server cloned it back,
# so a lost or rewritten declaration field cannot hide behind a matching reason.
ANSWER_AXES = ("case", "reason", "message", "request_id", "echo_cid", "echo_sid", "echo_json",
               "echo_type", "echo_source", "echo_width", "echo_height", "echo_layer")
GRADED = (
    "queued_cap_sequence", "unknown_sid", "fill_declared", "fill_accepted", "fill_cap",
    "cap_dup_cid", "probe", "unpublished_seen", "reclaimed_count", "reclaim_set_matches_stale",
    "live_audio_reclaimed", "reclaim_inside_request",
)
# Axes that must agree before a divergence on any graded axis means anything about the engines.
PRECONDITIONS = ("status", "sdk", "audio_published", "publisher_connected", "page_errors",
                 "last_decl_to_probe_ms_over_wait", "frame_total_nonzero")


def answer(a: dict | None) -> dict | None:
    if not a:
        return None
    return {k: a.get(k) for k in ANSWER_AXES}


def view(run: dict) -> dict:
    """The graded face of one publisher session, taken off the wire the session logged."""
    ph = {p["phase"]: p for p in run.get("phases", [])}
    queued = ph.get("queued-cap", {}).get("answers", [])
    fill = ph.get("fill", {})
    rc = ph.get("reclaim-probe", {})
    audio_sid = ((run.get("audio") or {}).get("shape") or {}).get("sid")
    stale = [s for s in (rc.get("published_sids_before_probe") or []) if s != audio_sid]
    offs = rc.get("reclaimed_offsets_ms") or []
    pcs = run.get("publisher_pc") or {}
    pub = pcs.get("publisher") or {}
    return {
        "status": run.get("status"), "sdk": run.get("sdk"), "wait_ms": run.get("wait_ms"),
        "server_version": (run.get("join") or {}).get("server_version"),
        "join_participant_sid": (run.get("join") or {}).get("participant_sid"),
        "signal_query_keys": (run.get("signal_query") or {}).get("keys"),
        "audio_published": bool((run.get("audio") or {}).get("published")),
        # "the publisher PC connected" is what arms the baseline's monitor, so it is witnessed rather
        # than assumed: the PC this page put local media on reached `connected`.
        "publisher_connected": pub.get("connection") == "connected",
        "publisher_local_sends": pub.get("local_sends"),
        "page_errors": run.get("page_errors"),
        "frame_total": run.get("frame_total"),
        "queued_cap_sequence": [answer(a.get("shape")) for a in queued],
        "unknown_sid": answer(ph.get("unknown-sid", {}).get("answer")),
        "fill_declared": fill.get("declared"), "fill_accepted": fill.get("accepted"),
        "fill_cap": answer(fill.get("cap_answer")),
        "cap_dup_cid": answer(ph.get("cap-dup-cid", {}).get("answer")),
        "probe": answer(rc.get("answer")),
        "unpublished_seen": rc.get("unpublished_seen"),
        "reclaimed_count": len(rc.get("reclaimed_sids") or []),
        "reclaimed_sids": rc.get("reclaimed_sids") or [],
        "stale_sids": stale,
        "reclaim_set_matches_stale": sorted(rc.get("reclaimed_sids") or []) == sorted(stale),
        "live_audio_reclaimed": rc.get("live_audio_reclaimed"),
        "reclaimed_offsets_max_ms": (max(offs) if offs else None),
        "reclaimed_offsets_ms": offs,
        "reclaim_inside_request": bool(offs) and all(0 <= o <= RECLAIM_INSIDE_REQUEST_MS for o in offs),
        "last_decl_to_probe_ms": rc.get("last_decl_to_probe_ms"),
        "cases_after_probe": rc.get("cases_after_probe"),
        "frame_total_nonzero": bool(run.get("frame_total")),
        "last_decl_to_probe_ms_over_wait": (rc.get("last_decl_to_probe_ms") or 0)
        >= PUBLISH_WAIT_SECONDS * 1000,
    }


def run_publisher(node: str, url: str, room: str, out: Path, wait_ms: int, fill_max: int,
                  tag: str, browser_channel: str | None) -> dict:
    env = {k: v for k, v in prom.sp.os_environ().items()
           if not k.startswith(("LIVEKIT_", "LIVECLOUD_"))}
    env.update({"LIVEKIT_URL": url, "LIVEKIT_TOKEN": base.token(room=room), "OUT": str(out),
                "WAIT_MS": str(wait_ms), "FILL_MAX": str(fill_max), "RUN_TAG": tag})
    if browser_channel:
        env["BROWSER_CHANNEL"] = browser_channel
    t0 = time.monotonic()
    proc = subprocess.run([node, str(PUBLISHER)], cwd=str(INTEROP), env=env,
                          capture_output=True, timeout=wait_ms / 1000 + 240)
    (out.parent / (out.stem + ".driver.log")).write_text(
        f"$ node {PUBLISHER.name}  (cwd {INTEROP})\nexit={proc.returncode} "
        f"wall={round(time.monotonic() - t0, 1)}s\n--- stdout\n{proc.stdout.decode(errors='replace')}"
        f"\n--- stderr\n{proc.stderr.decode(errors='replace')}\n")
    if not out.exists():
        raise AssertionError(f"publisher wrote no result: exit {proc.returncode}")
    return json.loads(out.read_text())


def boot(binary: Path, cfg_path: Path, ports: dict, outdir: Path, side: str):
    env = {k: v for k, v in prom.sp.os_environ().items()
           if not k.startswith(("LIVEKIT_", "LIVECLOUD_"))}
    log = (outdir / f"{side}.stdout.log").open("wb")
    elog = (outdir / f"{side}.stderr.log").open("wb")
    child = subprocess.Popen([str(binary.resolve()), "--config", str(cfg_path)],
                             stdin=subprocess.DEVNULL, stdout=log, stderr=elog, env=env)
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        if child.poll() is not None:
            raise AssertionError(f"{side} exited early (code {child.returncode}); "
                                 f"see {side}.stderr.log")
        if base.http_ready(ports["http"]):
            return child, log, elog
        time.sleep(0.05)
    child.kill()
    raise AssertionError(f"{side} 45s startup budget exhausted")


def run_side(side: str, binary: Path, ports: dict, outdir: Path, brokers, runs: int,
             wait_ms: int, fill_max: int, channel: str | None) -> dict:
    obs = {"side": side, "binary_sha256": base.sha(binary), "runs": [], "failures": {}}
    key = side
    brokers.begin(key)
    broker_port = brokers.port()
    cfg = json.loads(base.build_config(ports["http"], ports["tcp"], ports["udp"], ports["debug"]))
    cfg["redis"] = {"address": f"127.0.0.1:{broker_port}"}
    text = json.dumps(cfg, indent=2)
    cfg_path = outdir / f"config-{side}.json"
    cfg_path.write_text(text)
    cfg_path.chmod(0o600)
    masked = json.loads(json.dumps(cfg))
    masked["redis"]["address"] = "127.0.0.1:0"
    obs["config"] = {
        "sha256": hashlib.sha256(text.encode()).hexdigest(),
        "sha256_redis_port_masked":
            hashlib.sha256(json.dumps(masked, indent=2, sort_keys=True).encode()).hexdigest(),
        "redis_port": broker_port, "empty_timeout": cfg["room"]["empty_timeout"],
        "auto_create": cfg["room"]["auto_create"],
    }
    child = None
    try:
        child, log, elog = boot(binary, cfg_path, ports, outdir, side)
        brokers.touch(f"{key}:ready")
        node = shutil.which("node")
        if not node:
            raise AssertionError("node is not on PATH; the publisher leg needs it")
        for i in range(runs):
            room = f"{ROOM_PREFIX}-{side}-{i}"
            raw = outdir / f"frames-{side}-{i}.json"
            rec = run_publisher(node, f"ws://127.0.0.1:{ports['http']}", room, raw,
                                wait_ms, fill_max, f"{side}-{i}", channel)
            brokers.touch(f"{key}:run{i}")
            obs["runs"].append({
                "run": i, "room": room,
                "frames_sha256": hashlib.sha256(raw.read_bytes()).hexdigest(),
                "frames_path": raw.name, "view": view(rec),
                "phases": rec.get("phases", []), "join": rec.get("join"),
                "publisher_pc": rec.get("publisher_pc"), "pc_states": rec.get("pc_states"),
                "pc_states_after_wait": rec.get("pc_states_after_wait"),
                "audio": rec.get("audio"), "signal_query": rec.get("signal_query"),
                "error": rec.get("error"),
            })
        brokers.touch(f"{key}:measured")
    except (AssertionError, subprocess.TimeoutExpired) as e:
        obs["failures"]["run"] = f"{type(e).__name__}: {e}"
    finally:
        if child is not None and child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=15)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
        for fh in (locals().get("log"), locals().get("elog")):
            if fh:
                fh.close()
        obs["redis"] = brokers.end(key)
    return obs


def compare(gv: dict, rv: dict) -> list[dict]:
    out = []
    for axis in GRADED:
        if gv.get(axis) != rv.get(axis):
            out.append({"axis": axis, "go": gv.get(axis), "rust": rv.get(axis)})
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--official", type=Path, required=True)
    ap.add_argument("--rust", type=Path, required=True)
    ap.add_argument("--output", type=Path, required=True)
    ap.add_argument("--broker", type=Path,
                    default=Path("/opt/homebrew/opt/redis/bin/redis-server"))
    ap.add_argument("--redis-mode", choices=("isolated", "shared"), default="isolated")
    ap.add_argument("--runs", type=int, default=2,
                    help="publisher sessions per engine; the reclaim leg is timer-driven, so a single "
                         "observation of it is an anecdote and the repeats are what make it a result")
    ap.add_argument("--wait-ms", type=int, default=31000)
    ap.add_argument("--fill-max", type=int, default=26)
    ap.add_argument("--browser-channel", default=None)
    a = ap.parse_args()

    if base.sha(a.official) != base.GO_ORACLE_SHA256:
        raise SystemExit("pinned Go oracle identity mismatch")
    if not PUBLISHER.exists():
        raise SystemExit(f"missing publisher harness {PUBLISHER}")
    if a.wait_ms <= PUBLISH_WAIT_SECONDS * 1000:
        raise SystemExit(f"--wait-ms must clear the baseline's {PUBLISH_WAIT_SECONDS}s publish wait")
    if a.fill_max < C_MAX_PENDING:
        raise SystemExit(f"--fill-max {a.fill_max} cannot reach cMaxPendingTracks {C_MAX_PENDING}")
    a.output.mkdir(mode=0o700, parents=True, exist_ok=True)
    ports = {k: prom.reserve() for k in ("http", "tcp", "udp", "debug")}
    legs = {}
    brokers = prom.Brokers(a.broker, a.output, a.redis_mode)
    try:
        for side, binary in (("go", a.official), ("rust", a.rust)):
            legs[side] = run_side(side, binary, ports, a.output, brokers, a.runs,
                                  a.wait_ms, a.fill_max, a.browser_channel)
    finally:
        held = brokers.teardown()

    report = {
        "profile": "addtrack-pending-slot-reclaim",
        "binary_identities": {"go": legs["go"]["binary_sha256"], "rust": legs["rust"]["binary_sha256"],
                              "oracle_pin": base.GO_ORACLE_SHA256},
        "ports": ports, "redis_mode": a.redis_mode, "shared_redis": held,
        "baseline_constants": {"cMaxPendingTracks": C_MAX_PENDING, "cMaxQueuedPerCid": C_MAX_QUEUED,
                              "publishWaitDuration_seconds": PUBLISH_WAIT_SECONDS,
                              "reclaim_inside_request_ms": RECLAIM_INSIDE_REQUEST_MS},
        "graded_axes": list(GRADED), "answer_axes": list(ANSWER_AXES),
        "publisher": {"script": str(PUBLISHER.relative_to(HERE.parents[2])), "runs_per_side": a.runs,
                      "wait_ms": a.wait_ms, "fill_max": a.fill_max},
        "legs": legs, "precondition_breaks": [], "diffs": [], "config_identical_bytes": False,
    }
    report["config_identical_bytes"] = (legs["go"].get("config", {}).get("sha256_redis_port_masked")
        == legs["rust"].get("config", {}).get("sha256_redis_port_masked"))
    for i in range(a.runs):
        g = next((r for r in legs["go"]["runs"] if r["run"] == i), None)
        r = next((x for x in legs["rust"]["runs"] if x["run"] == i), None)
        if g is None or r is None:
            continue
        gv, rv = g["view"], r["view"]
        for axis in PRECONDITIONS:
            if gv.get(axis) != rv.get(axis):
                report["precondition_breaks"].append({"run": i, "axis": axis, "go": gv.get(axis),
                                                      "rust": rv.get(axis)})
        for d in compare(gv, rv):
            d["run"] = i
            report["diffs"].append(d)
    report["divergences"] = sorted({f"run{d['run']}/{d['axis']}" for d in report["diffs"]})
    (a.output / "PAIR.json").write_text(json.dumps(report, indent=2))

    for side in ("go", "rust"):
        v = [r["view"] for r in legs[side]["runs"]]
        print(f"{side} {legs[side]['binary_sha256'][:12]} runs={len(v)} "
              f"redis_port={legs[side].get('redis', {}).get('port', '-')} "
              f"peak_clients={[x.get('connected_clients_peak') for x in [legs[side].get('redis', {})]]}")
        for i, x in enumerate(v):
            print(f"  run{i} status={x['status']} audio={x['audio_published']} "
                  f"pc={x['publisher_connected']} accepted={x['fill_accepted']}/{x['fill_declared']} "
                  f"queued={[q['reason'] or q['case'] for q in x['queued_cap_sequence']]} "
                  f"nf={x['unknown_sid'] and (x['unknown_sid']['reason'], x['unknown_sid']['message'])} "
                  f"dup={x['cap_dup_cid'] and (x['cap_dup_cid']['reason'] or x['cap_dup_cid']['case'])} "
                  f"probe={x['probe']['reason'] or x['probe']['case'] if x['probe'] else None} "
                  f"unpub={x['unpublished_seen']} match_stale={x['reclaim_set_matches_stale']} "
                  f"audio_reclaimed={x['live_audio_reclaimed']} inside={x['reclaim_inside_request']} "
                  f"offs={min(x['reclaimed_offsets_ms'] or [0])}..{max(x['reclaimed_offsets_ms'] or [0])}ms")
        if legs[side]["failures"]:
            print(f"  failures: {legs[side]['failures']}")
    incomplete = [s for s in ("go", "rust")
                  if len(legs[s]["runs"]) != a.runs or any(r["view"]["status"] != "DONE"
                                                           for r in legs[s]["runs"])]
    if report["precondition_breaks"]:
        print(f"PRECONDITIONS BROKEN: {report['precondition_breaks']}")
        return 2
    if incomplete:
        print(f"INCOMPLETE legs, no full comparison: {incomplete}")
        return 2
    print(f"graded axes: {len(GRADED)} x {a.runs} runs; identical config bytes modulo redis port: "
          f"{report['config_identical_bytes']}")
    print(f"graded divergences: {len(report['divergences'])}")
    for d in report["diffs"]:
        print(f"  run{d['run']}/{d['axis']}: go={json.dumps(d['go'])[:220]} "
              f"rust={json.dumps(d['rust'])[:220]}")
    return 1 if report["divergences"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
