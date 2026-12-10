#!/usr/bin/env python3
"""Paired CreateRoom request-contract differential against the pinned Go baseline.

Round C368-n. Every static comparison of the CreateRoom chain (allocator merge,
composite gate, playout-delay pair, limit rejections) ended in "aligned", so this
launcher asks the two servers directly instead: one launched Go MAIN and one
launched Rust MAIN, sequentially, on IDENTICAL config bytes / argv / ENV and the
same reserved ports, driven through the real /twirp/livekit.RoomService boundary
with the same access token. Each step records the exact HTTP status and decoded
envelope; nondeterministic identities are mapped to per-room tokens so that the
comparison still sees whether a SID was reused or recreated.

Usage:
  python3 run-paired.py --official /abs/livekit-server --rust /abs/livecloud --output DIR
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import http.client
import json
import os
import signal
import socket
import subprocess
import time
from pathlib import Path

KEY = "devkey"
SECRET = "owned-room-create-contract-secret-01234567"
GO_ORACLE_SHA256 = "a88cd5bceb9a082b51d36ed4189c15a8489927f45f0b3b2724756aff7e3425c5"
HERE = Path(__file__).resolve().parent

# sid-like values that must never leak into the comparison as literals.
SID_FIELDS = {"sid", "turn_password", "creation_time", "creation_time_ms",
              "egress_id", "room_id", "dispatch_id", "first_participant_time"}
RESTART_GAP_S = 0.5


def sha(path: Path) -> str:
    # hashlib.file_digest needs 3.11; the harness is graded under the 3.9 system shell.
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def token(room: str = "*") -> str:
    """HS256 livekit access token carrying every public-API grant the sweep exercises.

    EnsureAdminPermission (pkg/service/auth.go:187-197) needs an exact room match and
    no wildcard, so callers pass the room they act on. Ingress needs
    video.ingressAdmin (:224-229) and SIP needs the separate sip claim (:232-246).
    """
    header = b64url(json.dumps({"alg": "HS256", "typ": "JWT"}).encode())
    now = int(time.time())
    body = {
        "iss": KEY, "sub": "parity-probe", "nbf": now - 5, "exp": now + 3600,
        "video": {"room": room, "destinationRoom": room, "roomCreate": True,
                  "roomAdmin": True, "roomList": True, "roomRecord": True,
                  "roomJoin": True, "ingressAdmin": True, "canPublish": True,
                  "canSubscribe": True, "canPublishData": True,
                  "canUpdateOwnMetadata": True},
        "sip": {"admin": True, "call": True},
    }
    payload = b64url(json.dumps(body, separators=(",", ":")).encode())
    signing = f"{header}.{payload}".encode()
    sig = b64url(hmac.new(SECRET.encode(), signing, hashlib.sha256).digest())
    return f"{signing.decode()}.{sig}"


def reservation(kind: int) -> socket.socket:
    sock = socket.socket(socket.AF_INET, kind)
    sock.bind(("127.0.0.1", 0))
    return sock


def http_ready(port: int) -> bool:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=0.3)
    try:
        conn.request("GET", "/")
        return conn.getresponse().status == 200
    except OSError:
        return False
    finally:
        conn.close()


def build_config(http_port: int, tcp: int, udp: int, debug: int) -> str:
    return json.dumps({
        "port": http_port, "keys": {KEY: SECRET}, "bind_addresses": ["127.0.0.1"],
        "rtc": {"node_ip": "127.0.0.1", "use_external_ip": False,
                "enable_loopback_candidate": True, "tcp_port": tcp, "udp_port": udp,
                "ips": {"includes": ["127.0.0.1/32"]}},
        "room": {
            "auto_create": True, "empty_timeout": 300,
            "room_configurations": {
                "gold": {"empty_timeout": 77, "metadata": "preset-meta",
                         "max_participants": 9},
                "nil": None,
            },
        },
        "debug_handler": {"port": debug},
        "turn": {"enabled": False}, "logging": {"level": "info"},
    }, indent=2)


def twirp(port: int, method: str, body: dict, room: str = "*") -> tuple[int, object]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
    raw = json.dumps(body)
    conn.request("POST", f"/twirp/livekit.RoomService/{method}", body=raw, headers={
        "Content-Type": "application/json", "Content-Length": str(len(raw)),
        "Authorization": "Bearer " + token(room),
    })
    res = conn.getresponse()
    payload = res.read()
    conn.close()
    try:
        return res.status, json.loads(payload.decode())
    except (ValueError, UnicodeDecodeError):
        return res.status, {"_raw": payload[:400].decode("utf-8", "replace")}


def normalise(value, sids: dict):
    """Mask identities/times by reference, keep every key and every other value.

    SIDs become tokens allocated in first-seen order, keyed by (owner, value): the
    comparison then still sees whether a repeat call reused the room's SID or minted
    a new one, without comparing random literals across the two sides.
    """
    if isinstance(value, list):
        return [normalise(v, sids) for v in value]
    if not isinstance(value, dict):
        return value
    owner = value.get("name") or value.get("room") or value.get("identity") or sids.get("$room")
    out = {}
    for k, v in value.items():
        if k not in SID_FIELDS:
            out[k] = normalise(v, sids)
        elif k == "sid" and isinstance(v, str) and v:
            key = (owner, v)
            if key not in sids:
                sids[key] = f"<SID:{sids.get('$next', 0)}>"
                sids["$next"] = sids.get("$next", 0) + 1
            out[k] = sids[key]
        elif v == "" or v is None:
            out[k] = v
        else:
            out[k] = "<MASKED>"
    return out


def run_side(side: str, binary: Path, ports: dict, outdir: Path) -> dict:
    side_dir = outdir / side
    side_dir.mkdir(parents=True, exist_ok=True)
    config_text = build_config(ports["http"], ports["tcp"], ports["udp"], ports["debug"])
    config_path = side_dir / "config.json"
    config_path.write_text(config_text)
    config_path.chmod(0o600)
    obs = {"side": side, "binary_sha256": sha(binary),
           "config_sha256": hashlib.sha256(config_text.encode()).hexdigest(),
           "ports": ports, "contract": [], "failure": None}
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
            if http_ready(ports["http"]):
                break
            time.sleep(0.05)
        else:
            raise AssertionError("30s startup budget exhausted")
        time.sleep(RESTART_GAP_S)
        sids: dict = {}
        for case, method, body in CASES:
            sids["$room"] = body.get("name") or body.get("room") or method
            try:
                status, payload = twirp(ports["http"], method, body)
            except Exception as error:  # a crash mid-sequence is itself a finding
                obs["contract"].append({"case": case, "status": None,
                                         "error": f"{type(error).__name__}: {error}"})
                break
            obs["contract"].append({"case": case, "method": method, "request": body,
                                    "status": status, "body": normalise(payload, sids)})
        obs["alive_after"] = child.poll() is None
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
    obs["exit_code"] = child.returncode if child else None
    return obs


CASES = [
    ("basic", "CreateRoom", {"name": "r-basic"}),
    ("basic-repeat", "CreateRoom", {"name": "r-basic"}),
    ("basic-list", "ListRooms", {"names": ["r-basic"]}),
    ("meta-repeat", "CreateRoom", {"name": "r-meta"}),
    ("meta-repeat-with-value", "CreateRoom", {"name": "r-meta", "metadata": "second"}),
    ("meta-list", "ListRooms", {"names": ["r-meta"]}),
    ("et-default", "CreateRoom", {"name": "r-et"}),
    ("et-five", "CreateRoom", {"name": "r-et", "empty_timeout": 5}),
    ("et-list", "ListRooms", {"names": ["r-et"]}),
    ("node-id-bogus", "CreateRoom", {"name": "r-node", "node_id": "bogus-node"}),
    ("node-id-list", "ListRooms", {"names": ["r-node"]}),
    ("preset-unknown", "CreateRoom", {"name": "r-pu", "room_preset": "nope"}),
    ("preset-gold", "CreateRoom", {"name": "r-gold", "room_preset": "gold"}),
    ("preset-gold-override", "CreateRoom", {"name": "r-gold", "room_preset": "gold",
                                            "empty_timeout": 11}),
    ("empty-name", "CreateRoom", {"name": ""}),
    ("tags", "CreateRoom", {"name": "r-tags", "tags": {"tier": "gold"}}),
    ("tags-list", "ListRooms", {"names": ["r-tags"]}),
    ("egress-empty", "CreateRoom", {"name": "r-eg0", "egress": {}}),
    ("egress-tracks", "CreateRoom", {"name": "r-eg", "egress": {"tracks": {}}}),
    ("egress-room", "CreateRoom", {"name": "r-egr",
                                   "egress": {"room": {"file_outputs": [
                                       {"filepath": "x.ogg", "file_type": 1}]}}}),
    ("playout-min", "CreateRoom", {"name": "r-pd", "min_playout_delay": 100}),
    ("sync-streams", "CreateRoom", {"name": "r-sync", "sync_streams": True}),
    ("agents", "CreateRoom", {"name": "r-ag", "agents": [{"agent_name": "a1"}]}),
    ("max-participants", "CreateRoom", {"name": "r-max", "max_participants": 1}),
    ("name-too-long", "CreateRoom", {"name": "n" * 260}),
    ("metadata-too-big", "CreateRoom", {"name": "r-mb", "metadata": "m" * 5000}),
    ("delete-missing", "DeleteRoom", {"room": "nope"}),
    ("basic-delete", "DeleteRoom", {"room": "r-basic"}),
    ("basic-recreate", "CreateRoom", {"name": "r-basic"}),
    # Runs last: the pinned Go handler dereferences a nil named preset and the
    # psrpc CreateRoom chain has no recovery middleware, so the baseline dies here
    # (SIGSEGV, recorded as R03). Rust answers a structured internal error instead.
    ("preset-nil", "CreateRoom", {"name": "r-nil", "room_preset": "nil"}),
]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("official", "rust", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(mode=0o700, parents=True, exist_ok=True)
    if sha(args.official) != GO_ORACLE_SHA256:
        raise RuntimeError("pinned Go oracle identity mismatch")

    with reservation(socket.SOCK_STREAM) as h, reservation(socket.SOCK_STREAM) as t, \
            reservation(socket.SOCK_DGRAM) as u, reservation(socket.SOCK_STREAM) as d:
        ports = {"http": h.getsockname()[1], "tcp": t.getsockname()[1],
                 "udp": u.getsockname()[1], "debug": d.getsockname()[1]}

    go = run_side("go", args.official, ports, args.output)
    rust = run_side("rust", args.rust, ports, args.output)
    gc = {c["case"]: c for c in go["contract"]}
    rc = {c["case"]: c for c in rust["contract"]}
    diffs = []
    for case, _, _ in CASES:
        g, r = gc.get(case), rc.get(case)
        if g != r:
            diffs.append({"case": case, "go": g, "rust": r})
    report = {"go_binary_sha256": go["binary_sha256"], "rust_binary_sha256": rust["binary_sha256"],
              "fixed_go_source": "e5655ac20267fa5005dccaf3f0e3bfc3ea688c07",
              "ports": ports, "case_count": len(CASES), "go": go, "rust": rust,
              "diff_count": len(diffs), "diffs": diffs}
    (args.output / "BATCH.json").write_text(json.dumps(report, indent=2) + "\n")
    print(f"cases={len(CASES)} go_steps={len(go['contract'])} rust_steps={len(rust['contract'])} "
          f"diffs={len(diffs)}")
    for d in diffs:
        print(f"  DIFF {d['case']}:")
        print("    go  :", json.dumps(d["go"], sort_keys=True)[:400])
        print("    rust:", json.dumps(d["rust"], sort_keys=True)[:400])
    for side, obs in (("go", go), ("rust", rust)):
        if obs["failure"]:
            print(f"  {side} failure: {obs['failure']}")
    return 0 if not diffs else 1


if __name__ == "__main__":
    raise SystemExit(main())
