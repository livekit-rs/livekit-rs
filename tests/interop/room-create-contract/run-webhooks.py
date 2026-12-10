#!/usr/bin/env python3
"""Paired webhook-contract differential for the RoomService control-plane entries.

Round C368-n. The CreateRoom request contract itself matched the pinned Go baseline
on 29 of 30 cases (see run-paired.py), so this launcher probes what the same control
plane *emits*: one launched Go MAIN and one launched Rust MAIN, sequentially, on
IDENTICAL config bytes / argv / ENV and the same reserved ports, each pointed at an
owned loopback webhook receiver. Every API action therefore records the ordered
notification stream the deployment would have delivered, with the decoded body.

Upstream, from the locked sources (v1.13.10, e5655ac2):
  pkg/service/roommanager.go:719 -> telemetry.RoomStarted, :700-710 -> RoomEnded.
  pkg/telemetry/events.go:44-57 enqueues NotifyEvent(WebhookEvent{Event,Room}) plus the
  analytics twin; :59-74 adds RoomEndReason to the room_finished body.
  pkg/webhook/consts.go:38-51 are the event names; pkg/webhook/filter.go:41-55 leaves
  every event enabled when include/exclude lists are both unset.

Usage:
  python3 run-webhooks.py --official /abs/livekit-server --rust /abs/livecloud --output DIR
"""
from __future__ import annotations

import argparse
import http.client
import http.server
import json
import os
import signal
import socket
import socketserver
import subprocess
import threading
import time
from pathlib import Path

import importlib.util

HERE = Path(__file__).resolve().parent
_spec = importlib.util.spec_from_file_location("paired_base", HERE / "run-paired.py")
base = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(base)

# Webhook JSON is emitted in camelCase while the twirp responses use snake_case, so both
# spellings of every identity/timestamp/secret key have to be masked here.
MASK_KEYS = {"sid", "id", "version", "layers", "identity", "participant_sids", "participantSids",
             "turn_password", "turnPassword", "creation_time", "creationTime",
             "creation_time_ms", "creationTimeMs", "created_at", "createdAt",
             "updated_at", "updatedAt", "first_time", "firstTime",
             "last_time", "lastTime", "start_time", "startTime", "end_time", "endTime"}

ACTIONS = [
    ("create", "CreateRoom", {"name": "wh1"}),
    ("metadata", "UpdateRoomMetadata", {"room": "wh1", "metadata": "m1"}),
    ("list", "ListRooms", {}),
    ("delete", "DeleteRoom", {"room": "wh1"}),
    ("create-again", "CreateRoom", {"name": "wh2"}),
    ("repeat-again", "CreateRoom", {"name": "wh2"}),
    ("delete-again", "DeleteRoom", {"room": "wh2"}),
]
SETTLE_S = 2.0


class Receiver(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):  # noqa: N802
        raw = self.rfile.read(int(self.headers.get("Content-Length", 0) or 0))
        try:
            body = json.loads(raw.decode())
        except (ValueError, UnicodeDecodeError):
            body = {"_raw": raw[:300].decode("utf-8", "replace")}
        self.server.events.append({"path": self.path, "body": body})
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, *args):
        pass


def normalise(value, sids: dict):
    """Keep every key and value; mask only identities, timestamps and secrets."""
    if isinstance(value, list):
        return [normalise(v, sids) for v in value]
    if not isinstance(value, dict):
        return value
    out = {}
    for k, v in value.items():
        if k == "sid" and isinstance(v, str) and v:
            key = ("sid", v)
            if key not in sids:
                sids[key] = f"<SID:{sids.get('$next', 0)}>"
                sids["$next"] = sids.get("$next", 0) + 1
            out[k] = sids[key]
        elif k in MASK_KEYS:
            out[k] = "<MASKED>" if v not in ("", None, {}, []) else v
        else:
            out[k] = normalise(v, sids)
    return out


def reserve() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def run_side(side: str, binary: Path, ports: dict, outdir: Path) -> dict:
    side_dir = outdir / side
    side_dir.mkdir(parents=True, exist_ok=True)
    cfg = json.loads(base.build_config(ports["http"], ports["tcp"], ports["udp"], ports["debug"]))
    cfg["webhook"] = {"api_key": base.KEY, "urls": [f"http://127.0.0.1:{ports['recv']}/hook"]}
    text = json.dumps(cfg, indent=2)
    config_path = side_dir / "config.json"
    config_path.write_text(text)
    config_path.chmod(0o600)

    recv = Receiver(("127.0.0.1", ports["recv"]), Handler)
    recv.events = []
    threading.Thread(target=recv.serve_forever, daemon=True).start()

    obs = {"side": side, "binary_sha256": base.sha(binary),
           "config_sha256": __import__("hashlib").sha256(text.encode()).hexdigest(),
           "steps": [], "failure": None}
    log = (side_dir / "stdout.log").open("wb")
    elog = (side_dir / "stderr.log").open("wb")
    env = {k: v for k, v in os.environ.items() if not k.startswith(("LIVEKIT_", "LIVECLOUD_"))}
    child = None
    try:
        child = subprocess.Popen([str(binary.resolve()), "--config", str(config_path)],
                                 stdin=subprocess.DEVNULL, stdout=log, stderr=elog, env=env)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            assert child.poll() is None, f"{side} exited before ready (code {child.returncode})"
            if base.http_ready(ports["http"]):
                break
            time.sleep(0.05)
        else:
            raise AssertionError("30s startup budget exhausted")
        del recv.events[:]
        sids: dict = {}
        for name, method, body in ACTIONS:
            before = len(recv.events)
            status, payload = base.twirp(ports["http"], method, body,
                                         body.get("room") or body.get("name") or "*")
            time.sleep(SETTLE_S)
            obs["steps"].append({
                "action": name, "status": status,
                "response": normalise(payload, sids),
                "events": [normalise(e["body"], sids) for e in recv.events[before:]],
            })
        obs["startup_events"] = [normalise(e["body"], sids) for e in recv.events[:2]]
        obs["event_total"] = len(recv.events)
    except Exception as error:
        obs["failure"] = f"{type(error).__name__}: {error}"
    finally:
        if child and child.poll() is None:
            child.send_signal(signal.SIGINT)
            try:
                child.wait(timeout=15)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
        log.close()
        elog.close()
        recv.shutdown()
        recv.server_close()
    obs["exit_code"] = child.returncode if child else None
    return obs


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("official", "rust", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(mode=0o700, parents=True, exist_ok=True)
    if base.sha(args.official) != base.GO_ORACLE_SHA256:
        raise RuntimeError("pinned Go oracle identity mismatch")

    ports = {"http": reserve(), "tcp": reserve(), "udp": reserve(),
             "debug": reserve(), "recv": reserve()}
    go = run_side("go", args.official, ports, args.output)
    rust = run_side("rust", args.rust, ports, args.output)

    diffs = []
    for i, (name, _, _) in enumerate(ACTIONS):
        g = go["steps"][i] if i < len(go["steps"]) else None
        r = rust["steps"][i] if i < len(rust["steps"]) else None
        if g != r:
            diffs.append({"action": name, "go": g, "rust": r})
    report = {"go_binary_sha256": go["binary_sha256"], "rust_binary_sha256": rust["binary_sha256"],
              "fixed_go_source": "e5655ac20267fa5005dccaf3f0e3bfc3ea688c07", "ports": ports,
              "actions": [a[0] for a in ACTIONS], "go": go, "rust": rust,
              "diff_count": len(diffs), "diffs": diffs}
    (args.output / "BATCH.json").write_text(json.dumps(report, indent=2) + "\n")
    print(f"actions={len(ACTIONS)} go_steps={len(go['steps'])} rust_steps={len(rust['steps'])} "
          f"go_events={go.get('event_total')} rust_events={rust.get('event_total')} diffs={len(diffs)}")
    for side, obs in (("go", go), ("rust", rust)):
        if obs["failure"]:
            print(f"  {side} failure: {obs['failure']}")
    for d in diffs:
        print(f"  DIFF {d['action']}:")
        for side in ("go", "rust"):
            print(f"    {side}:", json.dumps(d[side], sort_keys=True)[:700])
    for side, obs in (("go", go), ("rust", rust)):
        print(f"  [{side}] " + " | ".join(
            f"{s['action']}:{s['status']}/{','.join(e.get('event', '?') for e in s['events']) or '-'}"
            for s in obs["steps"]))
    return 0 if not diffs else 1


if __name__ == "__main__":
    raise SystemExit(main())
