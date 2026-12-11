#!/usr/bin/env python3
"""Paired IOInfo psrpc differential: the egress terminal-state chain and the ingress state chain.

Round C368-o. The static walk of these chains came out aligned, so the launcher asks the two
deployments directly. Each leg boots its own loopback Redis and its own webhook receiver, then
drives the pinned server through the real psrpc `IOInfo` boundary with driver/driver.go, which
performs exactly one call per process and then dumps the Redis keyspace the server was supposed to
have written. One call per process is what makes the sequencing auditable: after every call the
harness takes its own snapshot of the receiver, so a notification cannot be attributed to the wrong
step. This is the worker-facing half of the surface: run-store-backed.py already walks the public
twirp Ingress/SIP CRUD, but nothing above the twirp layer can reach UpdateIngressState, the
GetIngressInfo lookup precedence, or the CreateEgress replay dedupe.

What the baseline does, from the locked sources (v1.13.10, e5655ac2):
  pkg/service/ioservice.go:91-110  CreateEgress: ErrEgressNotConnected without a store, then a
    LoadEgress dedupe that answers Empty *without* EgressStarted, then StoreEgress, then telemetry.
  pkg/service/ioservice.go:112-137 UpdateEgress: store first, telemetry keyed on status, and the
    webhook still fires when the store write errored because err is returned after the switch.
  pkg/service/redisstore.go:449-469 UpdateEgress pipelines HSET egress + HSET ended_egress
    "<room>|<endedAtNs>" only when ended_at != 0; otherwise it only HSETs egress.
  pkg/service/redisstore.go:359-371 StoreEgress pipelines HSET egress + SADD egress:room:<room>, so
    an UpdateEgress for an id that was never created leaves a member in `egress` that the room set
    does not know about.
  pkg/service/redisstore.go:374-391 LoadEgress maps redis.Nil onto ErrEgressNotFound
    (pkg/service/errors.go:22, psrpc NotFound "egress does not exist").
  pkg/service/ioservice.go:153-175 ListEgress prefers egress_id, else room+active; the active filter
    is `int32(status) < int32(EGRESS_COMPLETE)`, and read-back order is Redis iteration order.
  pkg/service/ioservice.go:177-184 UpdateMetrics writes nothing at all: it logs three fields and
    returns Empty, so the store is identical before and after it. :179 reaches the id through
    req.Info.EgressId rather than req.GetInfo().GetEgressId(), so the same call with no info kills
    the process instead of answering.
  pkg/telemetry/events.go:483-506 the three egress events are enqueued asynchronously, so a notify
    failure (e.g. an extra webhook whose signing key is unknown to the deployment) can never change
    the RPC response.
  references/protocol-stable/egress/notify_options.go:22-67 extras come from the request arm's
    `webhooks`, and no request arm means no notify options at all.
  pkg/service/ioservice_ingress.go:28-41 CreateIngress: StoreIngress, then telemetry, then the
    request object echoed back — including its `state`, which the store deliberately ignores.
  pkg/service/redisstore.go:533-540 StoreIngress is storeIngress + storeIngressState(id, nil), and
    :619-691 refuses to roll a state whose started_at is older: re-creating an ingress that has
    already published fails with ingress.ErrIngressOutOfDate (:24, psrpc FailedPrecondition) *after*
    the info hash was rewritten.
  pkg/service/redisstore.go:542-616 the validation order is Missing IngressId, then Missing
    StreamKey, the latter exempt for URL_INPUT only; the room set is moved only when the name
    changed. Key names are literal: "{ingress}_stream_key", "{ingress}_state:", "room_{ingress}:".
  pkg/service/ioservice_ingress.go:52-65 GetIngressInfo prefers ingress_id over stream_key and names
    the neither case "request needs to specify either IngressId or StreamKey".
  pkg/service/ioservice_ingress.go:67-124 UpdateIngressState loads first (so an unknown id never
    reaches the store), writes, then keys the telemetry on whether the *stored* status changed:
    ERROR/INACTIVE/COMPLETE -> IngressEnded, PUBLISHING -> IngressStarted, BUFFERING or an unchanged
    status -> IngressUpdated. events.go:508-548 makes Created/Updated/Deleted analytics-only, so
    only ingress_started and ingress_ended may reach the receiver.

Compared per step: the driver's call outcome (ok / error text / psrpc error code), the decoded RPC
response, the leg's keyspace (hashes, state strings, per-room sets, TTLs) and the ordered webhook
stream with its decoded bodies. Nondeterministic identities, nanosecond clocks and list order are
masked; the full key list and the other subsystems' keyspace are recorded in the receipt but not
diffed.

--redis-mode controls that Redis: isolated (the default) gives every engine leg its own broker on its
own reserved port, shared runs both legs against one broker that stays up for the whole pair and is
flushed between them. The receipt
carries the port, the pid and the per-leg connection figures (start/peak/opened) for either mode.

Usage:
  python3 run-io-state.py --leg egress --official /abs/livekit-server --rust /abs/livecloud \
      --output DIR [--driver /private/tmp/c368o/driver]
  python3 run-io-state.py --leg ingress --official ... --rust ... --output DIR --driver .../driver-v2
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import signal
import socket
import subprocess
import threading
import time
from pathlib import Path

import importlib.util

HERE = Path(__file__).resolve().parent
_spec = importlib.util.spec_from_file_location("paired_base", HERE / "run-paired.py")
base = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(base)
_sweep_spec = importlib.util.spec_from_file_location("sweep_base", HERE / "sweep-public-api.py")
sp = importlib.util.module_from_spec(_sweep_spec)
_sweep_spec.loader.exec_module(sp)
_wh_spec = importlib.util.spec_from_file_location("webhook_base", HERE / "run-webhooks.py")
wh = importlib.util.module_from_spec(_wh_spec)
_wh_spec.loader.exec_module(wh)

ROOM = "egroom"
OTHER_ROOM = "other-room"
# psrpc returns ErrNoResponse ("no response from servers") the moment a request lease lists no live
# server, without the call ever reaching the handler. Lease refresh is a property of the bus and the
# machine, not of the wire contract, so a step that hits it is retried and the attempt count is
# filed; first-seen flake in the pair1 run was get-eg2 on the Go leg.
NO_RESPONSE = "no response from servers"
MAX_ATTEMPTS = 3
# A second deployment key, so an extra webhook can exercise the real per-extra signing path
# (notifier.go:139-147 resolves kp.GetSecret(signing_key)) instead of only its failure branch.
EXTRA_KEY = "extrakey"
EXTRA_SECRET = "owned-egress-terminal-extras-secret-01234567"
DRIVER_DEFAULT = Path("/private/tmp/c368o/driver-v2")
SETTLE_S = 2.0

# Nanosecond wall clocks and per-node ids: the chain is about which events and which keys appear,
# not about what time the harness happened to run.
MASK_KEYS = {"sid", "identity", "turn_password", "turnPassword", "participant_sids",
             "created_at", "createdAt", "updated_at", "updatedAt", "first_time", "firstTime",
             "last_time", "lastTime", "start_time", "startTime", "end_time", "endTime",
             "started_at", "ended_at", "created_at", "updated_at", "start_at", "end_at",
             "startedAt", "endedAt", "startAt", "endAt", "creation_time", "creationTime",
             "creation_time_ms", "creationTimeMs", "upload_started_at", "upload_ended_at",
             "room_id", "roomId", "node_id", "nodeId", "trace_id", "traceId", "connection_info"}
NS_FLOOR = 1_000_000_000_000_000  # any int64 above this is a nanosecond clock, not a payload value
# In isolated mode the two legs genuinely get different redis addresses; everything else in the
# config bytes stays identical, and this is how the receipt proves that rather than asserting it.
RE_REDIS_ADDR = re.compile(r'"address": "127\.0\.0\.1:\d+"')


def ns(seconds: int) -> int:
    """Fixed, step-stable timestamps: the mask keeps them out of the diff either way."""
    return 1_700_000_000_000_000_000 + seconds * 1_000_000_000


def ing(ingress_id: str, *, input_type: str, stream_key: str | None = None, room: str = ROOM,
        state: dict | None = None, **extra_fields) -> dict:
    body = {"ingress_id": ingress_id, "input_type": input_type, "room_name": room}
    if stream_key is not None:
        body["stream_key"] = stream_key
    if state is not None:
        body["state"] = state
    body.update(extra_fields)
    return body


def st(status: str, started: int, updated: int, **fields) -> dict:
    body = {"status": status, "started_at": started, "updated_at": updated}
    body.update(fields)
    return body


# Each step is one psrpc call. The matrix covers the ingress branches a real ingress server drives
# through this boundary: the id/stream-key lookup precedence, both validation rejections and the
# URL_INPUT exemption, the room-set move, the status-transition telemetry split (only started/ended
# reach a receiver), the two out-of-order refusals in the state write, and re-creating an ingress
# that has already published — which the store rejects as out-of-date *after* rewriting the info.
def build_ingress_steps(recv_port: int, only: list[str] | None = None) -> list[tuple[str, str, dict]]:
    steps = [
    ("create-rtmp", "CreateIngress", ing("IN1", input_type="RTMP_INPUT", stream_key="sk1",
                                         name="n1", participant_identity="pi1")),
    ("create-again-idle", "CreateIngress", ing("IN1", input_type="RTMP_INPUT", stream_key="sk1",
                                               name="n1b", participant_identity="pi1")),
    ("create-changes-room", "CreateIngress", ing("IN1", input_type="RTMP_INPUT", stream_key="sk1",
                                                 name="n1b", room=OTHER_ROOM)),
    ("get-by-id", "GetIngressInfo", {"ingress_id": "IN1"}),
    ("get-by-stream-key", "GetIngressInfo", {"stream_key": "sk1"}),
    ("get-both-prefer-id", "GetIngressInfo", {"ingress_id": "IN1", "stream_key": "nope"}),
    ("get-neither", "GetIngressInfo", {}),
    ("get-unknown-id", "GetIngressInfo", {"ingress_id": "NOPE"}),
    ("get-unknown-key", "GetIngressInfo", {"stream_key": "nope"}),
    ("create-missing-id", "CreateIngress", ing("", input_type="RTMP_INPUT", stream_key="sk9")),
    ("create-missing-key", "CreateIngress", ing("IN4", input_type="RTMP_INPUT")),
    # URL_INPUT is the only input type exempt from the stream-key requirement.
    ("create-url-no-key", "CreateIngress", ing("IN4", input_type="URL_INPUT",
                                               url="https://example.test/a.mp4")),
    ("create-whip-reusable", "CreateIngress", ing("IN2", input_type="WHIP_INPUT", stream_key="sk2",
                                                  reusable=True)),
    # The response echoes the request object, state included, while the store drops it.
    ("create-with-state", "CreateIngress", ing("IN5", input_type="RTMP_INPUT", stream_key="sk5",
                                               state=st("ENDPOINT_PUBLISHING", ns(1), ns(1)))),
    ("create-presence", "CreateIngress", ing("IN7", input_type="RTMP_INPUT", stream_key="sk7",
                                             enable_transcoding=False, enabled=False)),
    ("get-presence", "GetIngressInfo", {"ingress_id": "IN7"}),
    ("state-buffering", "UpdateIngressState",
     {"ingress_id": "IN1", "state": st("ENDPOINT_BUFFERING", ns(1), ns(1))}),
    ("state-publishing", "UpdateIngressState",
     {"ingress_id": "IN1", "state": st("ENDPOINT_PUBLISHING", ns(1), ns(2), room_id="RM1",
                                       resource_id="PI1")}),
    ("state-publishing-again", "UpdateIngressState",
     {"ingress_id": "IN1", "state": st("ENDPOINT_PUBLISHING", ns(1), ns(3), room_id="RM1",
                                        resource_id="PI1",
                                        video={"mime_type": "video/h264", "width": 1280,
                                               "height": 720, "framerate": 30.0,
                                               "average_bitrate": 2_500_000},
                                        audio={"mime_type": "audio/mp4a",
                                               "average_bitrate": 128_000})}),
    ("state-out-of-date", "UpdateIngressState",
     {"ingress_id": "IN1", "state": st("ENDPOINT_PUBLISHING", ns(0), ns(9))}),
    ("state-older-update", "UpdateIngressState",
     {"ingress_id": "IN1", "state": st("ENDPOINT_ERROR", ns(1), ns(2), error="ignored")}),
    ("get-after-states", "GetIngressInfo", {"ingress_id": "IN1"}),
    ("state-error", "UpdateIngressState",
     {"ingress_id": "IN1", "state": st("ENDPOINT_ERROR", ns(1), ns(4), error="bad stream")}),
    ("state-inactive", "UpdateIngressState",
     {"ingress_id": "IN1", "state": st("ENDPOINT_INACTIVE", ns(1), ns(5), ended_at=ns(5))}),
    ("state-complete", "UpdateIngressState",
     {"ingress_id": "IN1", "state": st("ENDPOINT_COMPLETE", ns(1), ns(6), ended_at=ns(6))}),
    # started_at is still ns(1) in the store, so the empty state StoreIngress writes is older:
    # the info hash is rewritten (room moves back) and the call still fails.
    ("recreate-after-publish", "CreateIngress", ing("IN1", input_type="RTMP_INPUT",
                                                    stream_key="sk1", name="n1c", room=ROOM)),
    ("get-after-recreate", "GetIngressInfo", {"ingress_id": "IN1"}),
    ("state-unknown-id", "UpdateIngressState",
     {"ingress_id": "NOPE", "state": st("ENDPOINT_PUBLISHING", ns(7), ns(7))}),
    ("state-empty-id", "UpdateIngressState",
     {"ingress_id": "", "state": st("ENDPOINT_PUBLISHING", ns(7), ns(7))}),
    ("create-key-steal", "CreateIngress", ing("IN6", input_type="RTMP_INPUT", stream_key="sk1",
                                              name="n6", room=ROOM)),
    ("get-by-key-after-steal", "GetIngressInfo", {"stream_key": "sk1"}),
    ("state-on-url-ingress", "UpdateIngressState",
     {"ingress_id": "IN4", "state": st("ENDPOINT_PUBLISHING", ns(8), ns(8), room_id="RM4")}),
    # Last: the pinned handler dereferences req.State for the status comparison, so the baseline
    # takes a nil-pointer panic here (no recovery middleware in the psrpc chain) while Rust answers
    # a structured invalid_argument. Runs last so it cannot truncate the rest of the matrix.
    ("state-missing", "UpdateIngressState", {"ingress_id": "IN2"}),
    ]
    if only:
        steps = [s for s in steps if any(w in s[0] for w in only)]
    return steps


def extra(path: str, key: str | None = None) -> dict:
    """Placeholder url; build_steps rewrites the port once the receiver's is known."""
    cfg = {"url": f"http://127.0.0.1:0{path}"}
    if key:
        cfg["signing_key"] = key
    return cfg


def info(egress_id: str, status: str, *, ended: int = 0, request: dict | None = None,
          started: int | None = None, **extra_fields) -> dict:
    body = {"egress_id": egress_id, "room_name": ROOM, "status": status}
    if started:
        body["started_at"] = started
    if ended:
        body["ended_at"] = ended
    if request:
        body["egress"] = request
    body.update(extra_fields)
    return body


# Each step is one psrpc call. The matrix covers every branch the Go handler can take on a normal,
# stateful entry point: the Create replay, both non-terminal statuses, all four terminal statuses,
# a terminal status with ended_at == 0 (no ended index), an update for an id nobody created, the
# request-arm-vs-no-arm split for notify options, and an extra webhook whose signing key the
# deployment does not know.
def build_egress_steps(recv_port: int, only: list[str] | None = None) -> list[tuple[str, str, dict]]:
    """Bind the placeholder receiver port; the bodies stay otherwise identical across the legs."""
    steps = [
    ("create-starting", "CreateEgress", info(
        "EG1", "EGRESS_STARTING", started=ns(1),
        request={"room_name": ROOM, "webhooks": [extra("/extra1", EXTRA_KEY)]})),
    ("create-replay", "CreateEgress", info(
        "EG1", "EGRESS_STARTING", started=ns(1),
        request={"room_name": ROOM, "webhooks": [extra("/extra1", EXTRA_KEY)]})),
    ("update-active", "UpdateEgress", info("EG1", "EGRESS_ACTIVE", started=ns(1),
                                           request={"room_name": ROOM})),
    ("get-eg1", "GetEgress", {"egress_id": "EG1"}),
    ("list-room-active", "ListEgress", {"room_name": ROOM, "active": True}),
    ("list-all", "ListEgress", {}),
    ("update-ending", "UpdateEgress", info("EG1", "EGRESS_ENDING", started=ns(1),
                                           request={"room_name": ROOM})),
    ("update-complete", "UpdateEgress", info(
        "EG1", "EGRESS_COMPLETE", started=ns(1), ended=ns(2), request={"room_name": ROOM},
        file_results=[{"filename": "f.mp4", "started_at": ns(1), "ended_at": ns(2), "size": 4096,
                       "location": "s3://b/f.mp4"}])),
    ("update-complete-again", "UpdateEgress", info(
        "EG1", "EGRESS_COMPLETE", started=ns(1), ended=ns(2), request={"room_name": ROOM})),
    ("list-room-all", "ListEgress", {"room_name": ROOM, "active": False}),
    ("list-eg1-by-id", "ListEgress", {"egress_id": "EG1"}),
    # No request arm at all: notify_options.go:26 returns nil, so only the static urls are used.
    ("create-no-arm", "CreateEgress", info("EG2", "EGRESS_STARTING", started=ns(3))),
    ("update-failed-no-ended-at", "UpdateEgress", info("EG2", "EGRESS_FAILED", started=ns(3),
                                                       error="boom", error_code=2)),
    ("get-eg2", "GetEgress", {"egress_id": "EG2"}),
    ("create-aborted", "CreateEgress", info("EG3", "EGRESS_STARTING", started=ns(4),
                                            request={"room_name": ROOM})),
    ("update-aborted", "UpdateEgress", info("EG3", "EGRESS_ABORTED", started=ns(4), ended=ns(5),
                                            request={"room_name": ROOM}, details="user aborted")),
    ("update-limit-reached", "UpdateEgress", info(
        "EG3", "EGRESS_LIMIT_REACHED", started=ns(4), ended=ns(6), request={"room_name": ROOM},
        stream_results=[{"status": "ACTIVE", "started_at": ns(4),
                         "url": "rtmp://x/live"}])),
    ("update-stray-id", "UpdateEgress", info("EG-Z", "EGRESS_COMPLETE", started=ns(7),
                                             ended=ns(8), request={"room_name": ROOM})),
    ("list-all-after-stray", "ListEgress", {}),
    ("list-room-active-after-stray", "ListEgress", {"room_name": ROOM, "active": True}),
    ("get-missing", "GetEgress", {"egress_id": "NOPE"}),
    ("list-missing-by-id", "ListEgress", {"egress_id": "NOPE"}),
    ("update-metrics", "UpdateMetrics", {"info": info("EG1", "EGRESS_COMPLETE"),
                                         "avg_cpu_usage": 0.5, "max_cpu_usage": 1.5}),
    ("create-bad-secret", "CreateEgress", info("EG4", "EGRESS_STARTING", started=ns(9),
                                               request={"room_name": ROOM, "webhooks":
                                                        [extra("/extra2", "unknown-key")]})),
    ("update-active-bad-secret", "UpdateEgress", info("EG4", "EGRESS_ACTIVE", started=ns(9),
                                                      request={"room_name": ROOM})),
    # EGRESS_STARTING (the zero value) is in neither telemetry case, so no webhook may be emitted.
    ("update-zero-status", "UpdateEgress", info("EG4", "EGRESS_STARTING", started=ns(9))),
    ("create-empty-id", "CreateEgress", info("", "EGRESS_STARTING", started=ns(10))),
    ("update-empty-id-complete", "UpdateEgress", info("", "EGRESS_COMPLETE", ended=ns(11))),
    # Last, because it is expected to be fatal for the baseline: ioservice.go:179 reads
    # req.Info.EgressId as a field, not through the nil-safe getter, so a metrics report with no
    # info crashes the process. Rust reads the same absence as an empty log field (io_service.rs).
    ("update-metrics-nil-info", "UpdateMetrics", {"avg_cpu_usage": 0.25, "max_cpu_usage": 0.75}),
    ]
    if only:
        steps = [s for s in steps if any(w in s[0] for w in only)]
    text = json.dumps(steps).replace("127.0.0.1:0/extra", f"127.0.0.1:{recv_port}/extra")
    return json.loads(text)


# Per leg: the step builder plus the Redis key prefixes that belong to it. Everything outside them
# belongs to another subsystem and is filed, not compared.
LEGS = {
    "egress": (build_egress_steps, ("egress", "ended_egress")),
    "ingress": (build_ingress_steps, ("ingress", "{ingress}", "room_{ingress}", "ended_egress")),
}


def normalise(value, refs: dict):
    """Keep every key and value; mask clocks/ids by reference and order lists canonically."""
    if isinstance(value, list):
        out = [normalise(v, refs) for v in value]
        if all(isinstance(v, dict) and ("egress_id" in v or "ingress_id" in v) for v in out):
            out.sort(key=lambda v: str(v.get("egress_id") or v.get("ingress_id")))
        return out
    if not isinstance(value, dict):
        if isinstance(value, bool):
            return value
        if isinstance(value, int) and abs(value) > NS_FLOOR:
            return "<NS>"
        return value
    out = {}
    for k, v in value.items():
        if k == "id" and isinstance(v, str) and v.startswith("EV_"):
            # NotifyEvent.Id is a per-delivery guid (events.go:38), not payload.
            out[k] = "<EVENT-ID>"
        elif k in ("egress_id", "ingress_id") and isinstance(v, str):
            out[k] = v if v else "<EMPTY-ID>"
        elif k in MASK_KEYS and v not in ("", None, {}, []):
            out[k] = "<MASKED>"
        else:
            out[k] = normalise(v, refs)
    return out


def split_keyspace(snapshot: dict, prefixes: tuple[str, ...]) -> tuple[dict, dict]:
    """Split the dump into this leg's keyspace (diffed) and the rest (receipt only)."""
    def keep(key: str) -> bool:
        return key.startswith(prefixes)

    entries = snapshot.get("entries") or {}
    keys = snapshot.get("keys") or []
    diffed = {
        "entries": {k: entries[k] for k in sorted(entries) if keep(k)},
        "keys": sorted(k for k in keys if keep(k)),
        "ttls": {k: v for k, v in (snapshot.get("ttls") or {}).items() if keep(k)},
    }
    return diffed, {"other_keys": sorted(k for k in keys if not keep(k))}


def driver_step(driver: Path, redis_addr: str, db: int, name: str, call: str, req: dict,
                prefixes: tuple[str, ...]) -> tuple[dict, dict]:
    payload = json.dumps({"call": call, "req": req, "redis_db": db})
    try:
        res = subprocess.run([str(driver), redis_addr], input=payload.encode(),
                             capture_output=True, timeout=40)
    except subprocess.TimeoutExpired:
        return ({"step": name, "call": call,
                 "driver_failure": "40s driver budget exhausted"}, {})
    rec = {"step": name, "call": call, "exit_code": res.returncode}
    text = res.stdout.decode("utf-8", "replace").strip()
    if not text:
        rec["driver_failure"] = f"no stdout; stderr={res.stderr.decode('utf-8', 'replace')[:400]}"
        return rec, {}
    try:
        parsed = json.loads(text)
    except ValueError as error:
        rec["driver_failure"] = f"bad stdout json ({error}): {text[:400]}"
        return rec, {}
    refs: dict = {}
    rec["ok"] = parsed.get("ok")
    rec["error"] = parsed.get("error")
    rec["error_kind"] = parsed.get("error_kind")
    rec["result"] = normalise(parsed.get("result"), refs)
    diffed, observed = split_keyspace(parsed.get("snapshot") or {}, prefixes)
    rec["redis"] = normalise(diffed, refs)
    return rec, observed


class RedisProbe:
    """One held-open inline-protocol connection used only to read INFO.

    A throwaway client would move `total_connections_received` on every sample and add a phantom slot
    to `connected_clients`, which is the figure the receipt is supposed to be about.
    """

    def __init__(self, port: int):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=3)
        self.buf = b""

    def _line(self) -> bytes:
        while b"\r\n" not in self.buf:
            self._pump()
        line, _, self.buf = self.buf.partition(b"\r\n")
        return line

    def _take(self, count: int) -> bytes:
        while len(self.buf) < count:
            self._pump()
        out, self.buf = self.buf[:count], self.buf[count:]
        return out

    def _pump(self):
        chunk = self.sock.recv(1 << 16)
        if not chunk:
            raise OSError("broker closed the probe connection")
        self.buf += chunk

    def info(self) -> dict:
        self.sock.sendall(b"INFO\r\n")
        head = self._line()
        if not head.startswith(b"$"):
            raise OSError(f"unexpected INFO reply: {head!r}")
        payload = self._take(int(head[1:]) + 2)[:-2]
        fields = {}
        for line in payload.decode("utf-8", "replace").splitlines():
            key, sep, value = line.partition(":")
            if sep:
                fields[key.strip()] = value.strip()
        return fields

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


class Broker:
    """An owned, loopback-only, persistence-off Redis on a reserved free port.

    `isolated` mode gives every engine leg its own instance and its own port; `shared` mode points both
    legs at one instance that stays up for the whole pair. Either way the receipt carries the port, the
    pid and the connection figures, so the mode a run was made in is readable from the artifact.
    """

    def __init__(self, binary: Path, port: int, outdir: Path, name: str, redis_cli: Path):
        self.port = port
        self.redis_cli = redis_cli
        dir_for_log = outdir / name
        dir_for_log.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.proc, self.out = sp.start_broker(binary, port, dir_for_log)
        self.pid = self.proc.pid
        self.probe = RedisProbe(port)
        self.marks = []
        self.cursor = 0
        self.flushes = 0
        self.legs: list[str] = []
        self.mark("attach")

    def mark(self, label: str) -> dict:
        info = self.probe.info()
        entry = {"label": label, "at": round(time.time(), 3),
                 "connected_clients": int(info["connected_clients"]),
                 "total_connections_received": int(info["total_connections_received"])}
        self.marks.append(entry)
        return entry

    def flush(self):
        """A shared instance must not carry the previous leg's records into the next one."""
        subprocess.run([str(self.redis_cli), "-h", "127.0.0.1", "-p", str(self.port), "FLUSHALL"],
                       capture_output=True, timeout=10)
        self.flushes += 1

    def begin(self, side: str):
        self.legs.append(side)
        self.cursor = len(self.marks)
        self.mark(f"{side}:start")

    def audit(self, mode: str, side: str) -> dict:
        last = self.mark(f"{side}:end")
        first = self.marks[self.cursor]
        window = self.marks[self.cursor:]
        return {"mode": mode, "port": self.port, "pid": self.pid, "owned": True,
                "leg": side, "shared_with": list(self.legs), "flushes_before_leg": self.flushes,
                "config_address": f"127.0.0.1:{self.port}",
                "connected_clients_start": first["connected_clients"],
                "connected_clients_end": last["connected_clients"],
                "connected_clients_peak": max(m["connected_clients"] for m in window),
                "connections_opened": (last["total_connections_received"]
                                       - first["total_connections_received"]),
                "alive_before_teardown": self.proc.poll() is None,
                "marks": window}


def run_side(side: str, binary: Path, driver: Path, ports: dict, outdir: Path, leg: str,
             broker: Broker, mode: str, only: list[str] | None = None) -> dict:
    side_dir = outdir / side
    side_dir.mkdir(parents=True, exist_ok=True)
    redis_addr = f"127.0.0.1:{broker.port}"
    cfg = json.loads(base.build_config(ports["http"], ports["tcp"], ports["udp"], ports["debug"]))
    cfg["redis"] = {"address": redis_addr}
    cfg["keys"][EXTRA_KEY] = EXTRA_SECRET
    cfg["webhook"] = {"api_key": base.KEY, "urls": [f"http://127.0.0.1:{ports['recv']}/hook"]}
    text = json.dumps(cfg, indent=2)
    config_path = side_dir / "config.json"
    config_path.write_text(text)
    config_path.chmod(0o600)

    recv = wh.Receiver(("127.0.0.1", ports["recv"]), wh.Handler)
    recv.events = []
    threading.Thread(target=recv.serve_forever, daemon=True).start()

    build, prefixes = LEGS[leg]
    steps = build(ports["recv"], only)
    obs = {"side": side, "leg": leg, "binary_sha256": base.sha(binary), "driver_sha256": sha(driver),
           "config_sha256": hashlib.sha256(text.encode()).hexdigest(),
           "config_sha256_modulo_redis_port": hashlib.sha256(
               RE_REDIS_ADDR.sub('"address": "127.0.0.1:<PORT>"', text).encode()).hexdigest(),
           "setup": None,
           "steps": [], "step_count": len(steps), "keys_prefixes": list(prefixes),
           "retry_attempts": {}, "observed_only": {}, "failure": None}
    child = None
    broker.begin(side)
    try:
        child, _, _, _ = sp.boot(side, binary, ports, outdir, redis_addr,
                                 extra={"webhook": cfg["webhook"]})
        status, body = base.twirp(ports["http"], "CreateRoom", {"name": ROOM}, ROOM)
        refs: dict = {}
        obs["setup"] = {"status": status, "body": normalise(body, refs)}
        time.sleep(SETTLE_S)
        del recv.events[:]
        for name, call, req in steps:
            before = len(recv.events)
            rec, observed = driver_step(driver, redis_addr, 0, name, call, req, prefixes)
            attempts = 1
            while (attempts < MAX_ATTEMPTS and not rec.get("ok")
                   and rec.get("error") == NO_RESPONSE):
                time.sleep(1.0)
                again, more = driver_step(driver, redis_addr, 0, name, call, req, prefixes)
                rec, attempts = again, attempts + 1
                for key, values in more.items():
                    if isinstance(values, list):
                        observed[key] = sorted(set(observed.get(key, [])) | set(values))
            # The retry count describes how the bus behaved on this machine, not what the wire
            # contract says, so it is filed per leg instead of sitting in the compared record.
            obs["retry_attempts"][name] = attempts
            obs["observed_only"][name] = observed
            broker.mark(name)
            time.sleep(SETTLE_S)
            rec["webhooks"] = [{"path": e["path"], "body": normalise(e["body"], refs)}
                               for e in recv.events[before:]]
            obs["steps"].append(rec)
        obs["event_total"] = len(recv.events)
        obs["alive_after"] = child.poll() is None
    except Exception as error:
        obs["failure"] = f"{type(error).__name__}: {error}"
    finally:
        if child is not None and child.poll() is None:
            child.send_signal(signal.SIGINT)
            try:
                child.wait(timeout=15)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
        recv.shutdown()
        recv.server_close()
    obs["exit_code"] = child.returncode if child else None
    broker.mark("detach")
    obs["redis"] = broker.audit(mode, side)
    return obs


def sha(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def reserve() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def skipped(binary: Path, driver: Path) -> dict:
    """A single-side smoke run still fills every compared field so the diff loop stays honest."""
    return {"setup": None, "steps": [], "failure": "leg skipped", "leg": None,
            "binary_sha256": base.sha(binary), "driver_sha256": sha(driver), "exit_code": None}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("official", "rust", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--leg", choices=tuple(LEGS), default="egress")
    parser.add_argument("--driver", type=Path, default=DRIVER_DEFAULT)
    parser.add_argument("--broker", type=Path, default=Path("/opt/homebrew/opt/redis/bin/redis-server"))
    parser.add_argument("--redis-cli", type=Path, default=Path("/opt/homebrew/opt/redis/bin/redis-cli"))
    parser.add_argument("--redis-mode", choices=("isolated", "shared"), default="isolated",
                        help="isolated: one owned broker and one reserved port per engine leg, never "
                             "reused across legs. shared: both legs use one broker on one reserved "
                             "port that stays up for the whole pair and is flushed between them.")
    parser.add_argument("--only", help="comma-separated step-name substrings to run")
    parser.add_argument("--side", choices=("both", "go", "rust"), default="both",
                        help="smoke-test one engine without touching the other")
    args = parser.parse_args()
    args.output.mkdir(mode=0o700, parents=True, exist_ok=True)
    if base.sha(args.official) != base.GO_ORACLE_SHA256:
        raise RuntimeError("pinned Go oracle identity mismatch")
    if not args.driver.is_file():
        raise SystemExit(f"missing driver at {args.driver}; build tests/interop/room-create-contract/driver")
    wanted = [w.strip() for w in (args.only.split(",") if args.only else []) if w.strip()]
    all_names = [s[0] for s in LEGS[args.leg][0](0)]
    names = [n for n in all_names if any(w in n for w in wanted)] if wanted else all_names
    if wanted and not names:
        raise SystemExit(f"--only matched no step: {wanted}")

    ports = {k: reserve() for k in ("http", "tcp", "udp", "debug", "recv")}
    shared = None
    if args.redis_mode == "shared":
        shared = Broker(args.broker, reserve(), args.output, "redis-shared", args.redis_cli)

    def stop(broker: Broker):
        broker.probe.close()
        broker.out.close()
        if broker.proc.poll() is None:
            broker.proc.send_signal(signal.SIGTERM)
            try:
                broker.proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                broker.proc.kill()
                broker.proc.wait()

    def leg(side: str, binary: Path) -> dict:
        if shared is not None:
            broker = shared
            if broker.legs:
                broker.flush()
        else:
            broker = Broker(args.broker, reserve(), args.output, f"redis-{side}", args.redis_cli)
        try:
            return run_side(side, binary, args.driver, ports, args.output, args.leg, broker,
                            args.redis_mode, wanted or None)
        finally:
            if shared is None:
                stop(broker)

    teardown_alive = None
    try:
        go = leg("go", args.official) if args.side in ("both", "go") else skipped(args.official, args.driver)
        if args.side == "both":
            time.sleep(1.0)
        rust = leg("rust", args.rust) if args.side in ("both", "rust") else skipped(args.rust, args.driver)
    finally:
        if shared is not None:
            shared.mark("shared-teardown")
            teardown_alive = shared.proc.poll() is None
            stop(shared)

    diffs = []
    if args.side == "both" and go["setup"] != rust["setup"]:
        diffs.append({"step": "<setup>", "go": go["setup"], "rust": rust["setup"]})
    for i, name in enumerate(names):
        if args.side != "both":
            break
        g = go["steps"][i] if i < len(go["steps"]) else None
        r = rust["steps"][i] if i < len(rust["steps"]) else None
        if g != r:
            diffs.append({"step": name, "go": g, "rust": r})
    report = {"leg": args.leg, "side_scope": args.side, "redis_mode": args.redis_mode,
              "redis": {side: obs.get("redis") for side, obs in (("go", go), ("rust", rust))},
              "shared_redis": None if shared is None else {
                  "port": shared.port, "pid": shared.pid, "legs": shared.legs,
                  "flushes": shared.flushes, "samples_total": len(shared.marks),
                  "alive_until_teardown": teardown_alive},
              "go_binary_sha256": go["binary_sha256"], "rust_binary_sha256": rust["binary_sha256"],
              "driver_sha256": go["driver_sha256"], "ports": ports, "step_names": names,
              "fixed_go_source": "e5655ac20267fa5005dccaf3f0e3bfc3ea688c07",
              "go": go, "rust": rust,
              "diff_count": len(diffs), "diffs": diffs}
    (args.output / "BATCH.json").write_text(json.dumps(report, indent=2) + "\n")
    print(f"leg={args.leg} redis-mode={args.redis_mode} steps={len(names)} "
          f"go={len(go['steps'])} rust={len(rust['steps'])} diffs={len(diffs)}")
    for side, obs in (("go", go), ("rust", rust)):
        if obs["failure"]:
            print(f"  {side} failure: {obs['failure']}")
        audit = obs.get("redis") or {}
        print(f"  {side} redis port={audit.get('port')} pid={audit.get('pid')} "
              f"clients_start={audit.get('connected_clients_start')} "
              f"peak={audit.get('connected_clients_peak')} "
              f"opened={audit.get('connections_opened')} legs={audit.get('shared_with')} "
              f"flushes={audit.get('flushes_before_leg')}")
    if args.side == "both":
        same = (go.get("config_sha256_modulo_redis_port")
                == rust.get("config_sha256_modulo_redis_port"))
        print(f"  config bytes identical modulo the redis port: {same}")
        same_addr = go["redis"]["port"] == rust["redis"]["port"]
        print(f"  redis ports {'shared' if same_addr else 'distinct'} across legs: "
              f"{go['redis']['port']} / {rust['redis']['port']}")
    for d in diffs:
        print(f"  DIFF {d['step']}:")
        for side in ("go", "rust"):
            print(f"    {side}:", json.dumps(d[side], sort_keys=True)[:900])
    for side, obs in (("go", go), ("rust", rust)):
        print(f"  [{args.leg}/{side}] " + " | ".join(
            f"{s['step']}:{'ok' if s.get('ok') else ('ERR:' + str(s.get('error_kind')) if s.get('error') else '?')}"
            f"/{','.join(e['body'].get('event', '?') for e in s.get('webhooks', [])) or '-'}"
            for s in obs["steps"]))
    return 0 if not diffs else 1


if __name__ == "__main__":
    raise SystemExit(main())
