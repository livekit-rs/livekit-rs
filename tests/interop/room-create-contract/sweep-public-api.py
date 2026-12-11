#!/usr/bin/env python3
"""Cross-service public twirp surface sweep: launched Go MAIN versus launched Rust MAIN.

Round C368-n. RoomService itself proved request-contract aligned (run-paired.py) and
its webhook emission matched (run-webhooks.py), so this sweep walks the whole public
API surface that the pinned protocol declares and asks both live servers what they
answer for the same unauthenticated-body call. For every (service, method) it records
the HTTP status, the twirp error code/message, and the top-level response keys, then
diffs the two tables. A route one side does not serve, or an error one side words or
codes differently, shows up here as a wire-visible difference on a normal entry point.

Usage:
  python3 sweep-public-api.py --official /abs/livekit-server --rust /abs/livecloud --output DIR
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import re
import signal
import socket
import subprocess
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
_spec = importlib.util.spec_from_file_location("paired_base", HERE / "run-paired.py")
base = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(base)

PROTOS = Path("/Users/brian/projects/livekit/livekit-rs/references/protocol-stable/protobufs")
SERVICES = ["RoomService", "Egress", "Ingress", "AgentDispatchService", "SIP",
            "Connector", "PhoneNumberService", "Replay", "Webhook", "CreateIngress"]
RPC = re.compile(r"^\s*rpc\s+([A-Za-z0-9_]+)\s*\(", re.M)
SVC = re.compile(r"^service\s+([A-Za-z0-9_]+)\s*\{(.*?)^\}", re.M | re.S)

# With a live Redis but no worker registered, the egress/ingress dispatch calls on BOTH
# servers block in psrpc for ~22 s before answering 503 "no response from servers" (measured:
# Go 20.8/24.0/23.1 s, Rust 21.7/22.3/22.3 s for StartParticipantEgress x2 and
# StartRoomCompositeEgress). A client budget below that shows up as a one-sided transport
# timeout, i.e. a false wire difference, so it has to sit comfortably above the deadline.
CALL_TIMEOUT_S = 60


def methods():
    out = {}
    for proto in sorted(PROTOS.glob("*.proto")):
        for name, body in SVC.findall(proto.read_text()):
            if name in SERVICES:
                out.setdefault(name, [])
                out[name] += RPC.findall(body)
    return {k: sorted(set(v)) for k, v in sorted(out.items())}


def call(port: int, service: str, method: str) -> tuple[dict, int]:
    """Return (compared record, elapsed ms). Timing is recorded separately: it is a property
    of the machine, not of the wire contract, so it must not manufacture a diff."""
    path = f"/twirp/livekit.{service}/{method}"
    conn = http_connection(port)
    raw = "{}"
    started = time.monotonic()
    try:
        conn.request("POST", path, body=raw, headers={
            "Content-Type": "application/json", "Content-Length": str(len(raw)),
            "Authorization": "Bearer " + base.token("*"),
        })
        res = conn.getresponse()
        payload = res.read()
    except OSError as error:
        return ({"transport": f"{type(error).__name__}: {error}"},
                int((time.monotonic() - started) * 1000))
    finally:
        conn.close()
    elapsed = int((time.monotonic() - started) * 1000)
    rec = {"status": res.status}
    try:
        body = json.loads(payload.decode())
    except (ValueError, UnicodeDecodeError):
        return ({"status": res.status, "_raw": payload[:200].decode("utf-8", "replace")}, elapsed)
    if isinstance(body, dict) and "code" in body:
        rec["code"] = body.get("code")
        rec["msg"] = body.get("msg")
        rec["meta"] = body.get("meta")
    elif isinstance(body, dict):
        rec["keys"] = sorted(body.keys())
    else:
        rec["shape"] = type(body).__name__
    return rec, elapsed


def http_connection(port: int):
    import http.client

    return http.client.HTTPConnection("127.0.0.1", port, timeout=CALL_TIMEOUT_S)


def boot(side: str, binary: Path, ports: dict, outdir: Path, redis: str | None,
         extra: dict | None = None):
    """Launch one leg. `extra` merges top-level config sections (e.g. "webhook") for harnesses that
    need a deployment shape the plain sweep does not boot with."""
    side_dir = outdir / side
    side_dir.mkdir(parents=True, exist_ok=True)
    cfg = json.loads(base.build_config(ports["http"], ports["tcp"], ports["udp"], ports["debug"]))
    if redis:
        cfg["redis"] = {"address": redis}
    if extra:
        cfg.update(extra)
    text = json.dumps(cfg, indent=2)
    config_path = side_dir / "config.json"
    config_path.write_text(text)
    config_path.chmod(0o600)
    env = {k: v for k, v in os_environ().items() if not k.startswith(("LIVEKIT_", "LIVECLOUD_"))}
    log = (side_dir / "stdout.log").open("wb")
    elog = (side_dir / "stderr.log").open("wb")
    child = subprocess.Popen([str(binary.resolve()), "--config", str(config_path)],
                             stdin=subprocess.DEVNULL, stdout=log, stderr=elog, env=env)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if child.poll() is not None:
            raise AssertionError(f"{side} exited early (code {child.returncode})")
        if base.http_ready(ports["http"]):
            break
        time.sleep(0.05)
    else:
        child.kill()
        raise AssertionError(f"{side} 30s startup budget exhausted")
    return child, log, elog, config_path


def os_environ():
    import os

    return dict(os.environ)


def sweep(side: str, binary: Path, ports: dict, outdir: Path, table: dict, redis: str | None) -> dict:
    obs = {"side": side, "binary_sha256": base.sha(binary), "table": {}, "timings_ms": {},
           "failure": None}
    child = None
    try:
        child, log, elog, _ = boot(side, binary, ports, outdir, redis)
        for service, ms in table.items():
            for method in ms:
                key = f"livekit.{service}/{method}"
                rec, elapsed = call(ports["http"], service, method)
                obs["table"][key] = rec
                obs["timings_ms"][key] = elapsed
        child.send_signal(signal.SIGINT)
        try:
            child.wait(timeout=15)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()
        log.close()
        elog.close()
    except Exception as error:
        obs["failure"] = f"{type(error).__name__}: {error}"
    obs["exit_code"] = child.returncode if child else None
    return obs


def start_broker(binary: Path, port: int, outdir: Path):
    """Owned single-purpose broker on a reserved port: no persistence, loopback only."""
    if not binary.is_file():
        raise SystemExit(f"no redis broker at {binary}; pass --broker or drop --with-redis")
    out = (outdir / "broker.log").open("wb")
    child = subprocess.Popen([str(binary), "--port", str(port), "--bind", "127.0.0.1",
                              "--save", "", "--appendonly", "no"], stdin=subprocess.DEVNULL,
                             stdout=out, stderr=out)
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.3):
                return child, out
        except OSError:
            if child.poll() is not None:
                raise SystemExit("broker exited before accepting")
            time.sleep(0.05)
    child.kill()
    raise SystemExit("broker 15s startup budget exhausted")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("official", "rust", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--with-redis", action="store_true",
                        help="boot an owned broker and point both sides at it, so the store-backed "
                             "branches execute instead of returning 'not connected (redis required)'")
    parser.add_argument("--broker", type=Path, default=Path("/opt/homebrew/opt/redis/bin/redis-server"))
    parser.add_argument("--redis-cli", type=Path, default=Path("/opt/homebrew/opt/redis/bin/redis-cli"))
    args = parser.parse_args()
    args.output.mkdir(mode=0o700, parents=True, exist_ok=True)
    if base.sha(args.official) != base.GO_ORACLE_SHA256:
        raise RuntimeError("pinned Go oracle identity mismatch")

    table = methods()
    total = sum(len(v) for v in table.values())
    print("surface:", {k: len(v) for k, v in table.items()}, "total", total)

    def reserve():
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.bind(("127.0.0.1", 0))
        p = s.getsockname()[1]
        s.close()
        return p

    ports = {"http": reserve(), "tcp": reserve(), "udp": reserve(), "debug": reserve()}
    broker = broker_out = None
    redis = None
    if args.with_redis:
        ports["redis"] = reserve()
        redis = f"127.0.0.1:{ports['redis']}"
        broker, broker_out = start_broker(args.broker, ports["redis"], args.output)

    def flush():
        if not redis:
            return
        subprocess.run([str(args.redis_cli), "-h", "127.0.0.1", "-p", str(ports["redis"]),
                        "FLUSHALL"], capture_output=True, timeout=10)

    flush()
    go = sweep("go", args.official, ports, args.output, table, redis)
    flush()
    rust = sweep("rust", args.rust, ports, args.output, table, redis)
    flush()
    if broker:
        broker.send_signal(signal.SIGTERM)
        try:
            broker.wait(timeout=10)
        except subprocess.TimeoutExpired:
            broker.kill()
            broker.wait()
        broker_out.close()

    diffs = []
    for key in sorted(set(go["table"]) | set(rust["table"])):
        g, r = go["table"].get(key), rust["table"].get(key)
        if g != r:
            diffs.append({"method": key, "go": g, "rust": r})
    report = {"go": go, "rust": rust, "surface": table, "method_count": total,
              "profile": {"with_redis": args.with_redis, "redis": redis, "ports": ports,
                          "call_timeout_s": CALL_TIMEOUT_S},
              "diff_count": len(diffs), "diffs": diffs,
              "fixed_go_source": "e5655ac20267fa5005dccaf3f0e3bfc3ea688c07",
              "go_binary_sha256": go["binary_sha256"], "rust_binary_sha256": rust["binary_sha256"]}
    (args.output / "BATCH.json").write_text(json.dumps(report, indent=2) + "\n")
    print(f"methods={total} go={len(go['table'])} rust={len(rust['table'])} diffs={len(diffs)}")
    for side, obs in (("go", go), ("rust", rust)):
        if obs["failure"]:
            print(f"  {side} failure: {obs['failure']}")
    for d in diffs[:40]:
        print(f"  DIFF {d['method']}\n    go  : {json.dumps(d['go'], sort_keys=True)[:260]}"
              f"\n    rust: {json.dumps(d['rust'], sort_keys=True)[:260]}")
    return 0 if not diffs else 1


if __name__ == "__main__":
    raise SystemExit(main())
