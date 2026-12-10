#!/usr/bin/env python3
"""Paired Go-oracle vs Rust automatic-recording chain over the normal launch path.

One owned Redis + one generated-PSRPC Egress worker + one webhook sink + one server
per engine. Every leg is observed through the worker's JSONL witness, public
RoomService/Egress Twirp reads and the captured webhooks; nothing is inferred.
"""
import argparse
import base64
import hashlib
import http.client
import http.server
import json
import os
import platform
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

KEY = "devkey"
SECRET = "probe-secret-0123456789"
VOLATILE = {"egress_id", "room_id", "sent_at_unix_ns", "wire_budget_ns", "track_id",
            "has_deadline", "phase", "participant_sid"}
# Values that differ per run are replaced by "*" (the key itself stays, so a field one engine
# sets and the other leaves absent still shows as a difference). Both spellings are listed
# because the public Twirp JSON is camelCase while the worker witness is snake_case.
VOLATILE_ITEMS = {"egress_id", "egressId", "room_id", "roomId", "track_id", "trackId",
                  "participant_id", "participantId", "participant_sid",
                  "started_at", "startedAt", "ended_at", "endedAt", "created_at", "createdAt",
                  "updated_at", "updatedAt", "joined_at", "joinedAt", "joined_at_ms",
                  "joinedAtMs", "duration",
                  "trace_id", "traceId", "node_id", "nodeId", "location", "details",
                  "schedule", "backup_storage_used", "backupStorageUsed",
                  # CreateRoom/ListRooms carry wall-clock room creation and a per-room random
                  # TURN credential. Both engines generate them; only presence is a signal.
                  "creation_time", "creationTime", "creation_time_ms", "creationTimeMs",
                  "turn_password", "turnPassword", "version"}
HERE = Path(__file__).resolve().parent
# Debug aid only: --legs filters which legs execute, so a filtered run can never satisfy the
# vacuity gate and is never a receipt.
ONLY = []
RECORDING = {
    "room": {"layout": "speaker", "audioOnly": True, "preset": "H264_1080P_60",
             "fileOutputs": [{"filepath": "preset/room-{room_id}.ogg"}]},
    "participant": {"preset": "H264_720P_60", "fileOutputs": [{"filepath": "preset/part.ogg"}]},
    "tracks": {"filepath": "preset/tracks/{track_id}.ogg"},
}


def identity(path):
    path = Path(path).resolve()
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return {"path": str(path), "sha256": digest.hexdigest()}


def token(identity_name, room, preset=None, room_config=None, recorder=False, room_list=False):
    def enc(value):
        return base64.urlsafe_b64encode(
            json.dumps(value, separators=(",", ":")).encode()).rstrip(b"=")
    claims = {"iss": KEY, "sub": identity_name, "exp": int(time.time()) + 600,
              "video": {"room": room, "roomAdmin": True, "roomCreate": True,
                        "roomRecord": True, "roomJoin": True, "canPublish": True,
                        "canSubscribe": True}}
    if room_list:
        # Go's EnsureListPermission (pkg/service/auth.go:208-214) rejects ListRooms without it.
        claims["video"]["roomList"] = True
    if recorder:
        # Go room.go:485 flips RoomInfo.ActiveRecording for a joining participant whose
        # grant carries `recorder`; the grant alone must do it, with no real recorder present.
        claims["video"]["recorder"] = True
    if preset:
        claims["roomPreset"] = preset
    if room_config:
        claims["roomConfig"] = room_config
    body = enc({"alg": "HS256", "typ": "JWT"}) + b"." + enc(claims)
    return (body + b"." + base64.urlsafe_b64encode(
        hmac_digest(SECRET, body)).rstrip(b"=")).decode()


def hmac_digest(secret, value):
    import hmac
    return hmac.digest(secret.encode(), value, "sha256")


def free_ports(count):
    socks = [socket.socket(socket.AF_INET, socket.SOCK_STREAM) for _ in range(count)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    out = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return out


def port_open(port, udp=False):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM if udp else socket.SOCK_STREAM) as sock:
        if not udp:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", port))


def norm(value, keys=VOLATILE):
    import re
    if isinstance(value, str):
        return re.sub(r"(EG_|RM_|TR_|PA_)[A-Za-z0-9]+", r"\1<id>", value)
    if isinstance(value, list):
        return [norm(v, keys) for v in value]
    if isinstance(value, dict):
        return {k: ("*" if k in keys else norm(v, keys)) for k, v in sorted(value.items())}
    return value


RANDOM_ID_KEYS = {"cid", "sdp_cid"}
SSRC_KEYS = {"ssrc", "repair_ssrc"}


def norm_participants(value):
    """Strip what a fresh session invents from a participant row, keep what the server decided.

    A publication's codec `cid` is the browser's own msid (a random UUID per session) and its layer
    SSRCs are random too, so those can never compare across two runs of anything. A SSRC still
    reports whether it was recorded at all: a zero stays a literal 0 because "Go binds no repair
    SSRC on the SDP path" (`mediatrack.go:565`) is exactly a zero, and a non-zero collapses to "*".
    Track order inside one participant is not a figure either - pinned Go dispatches each track in
    its own goroutine (`peerconnection.go:1417`), so the array is sorted by its normalised content
    and the multiset is what compares.
    """
    if isinstance(value, list):
        return [norm_participants(v) for v in value]
    if isinstance(value, dict):
        out = {}
        for key, val in sorted(value.items()):
            if key in RANDOM_ID_KEYS:
                out[key] = "*" if val else ""
            elif key in SSRC_KEYS:
                out[key] = val if val == 0 else "*"
            elif key == "tracks" and isinstance(val, list):
                out[key] = sorted(norm_participants(val),
                                  key=lambda t: json.dumps(t, sort_keys=True))
            else:
                out[key] = norm_participants(val)
        return out
    return value


# Columns that cannot be compared as published, named exactly once with the reason and the figure
# that is graded instead. An entry here is never "same": the run records it as `excluded`, the
# status rule allows only listed pairs, and the substitute figures stay in the matrix.
NON_COMPARABLE = {
    ("recorder-active-recording", "api"):
        "the ListRooms samples in this leg's api rows carry Go's 5 s room-store refresh "
        "(room.go roomUpdateInterval), which Rust does not have; the graded substitutes are the "
        "filed `detail.recorder_series` timeline and the compared `detail.recorder_converged`",
}

# A known functional difference between the two engines, named per side and per leg: the figure the
# divergent engine actually reaches, the extra whole launches that explains it, and the round that
# owns the fix. Unlike NON_COMPARABLE this never hides a column - every column of a divergent leg is
# still compared, and a column may only read `divergent` when its difference is *exactly* the extra
# rows this declaration allows (same distinct row shapes, higher multiplicity on the named side
# only). Any other shape reads `DIFF`, and a declaration that stops being exercised fails the run.
DIVERGENCE = {
    ("rust", "sdk-rejoin-same-identity"): {
        "delta": {"participant": 3, "track": 3},
        "extra": {"participant": 1, "track": 1},
        "columns": ("entered", "io_create", "io_update", "listings", "list_by_id",
                    "webhook_per_egress", "webhook_counts"),
        "reason":
            "two SDK sessions under one identity in one room: the pinned oracle auto-launches "
            "participant and track egress twice (once per publisher, RemoveParticipant clearing "
            "hasPublished at room.go:1431), Rust launches a third pair, so one extra StartEgress "
            "reaches the worker with its own store rows, webhooks and ids",
        "follow_up": "SPEC-0077 C368-l",
    },
}


def divergence(engine, leg_name):
    return DIVERGENCE.get((engine, leg_name))


def _only_extra_rows(low, high, allowed):
    """True when `high` is `low` plus `allowed` duplicates of rows both sides already report.

    Ids are normalised away before this runs, so an extra launch is indistinguishable in *shape*
    from the launch it mirrors: that is exactly the signature allowed here. A new or missing row
    shape means the two engines disagree on something the declaration does not cover.
    """
    from collections import Counter
    cl, ch = Counter(low), Counter(high)
    if set(cl) != set(ch) or sum(ch.values()) - sum(cl.values()) != allowed:
        return False
    return all(ch[key] >= cl[key] for key in cl)


def divergence_explained(field, oracle, divergent, decl, launches):
    """Grade one column against `decl` rather than against equality.

    Nothing is exempted: the two sides must still agree on every row shape, every status and every
    non-list payload figure, and the divergent side may hold *exactly* the extra whole launches the
    declaration allows - no more, no fewer. Witness-row columns are scaled by the oracle's own
    per-launch cadence (the probe worker writes two `CreateEgress` and an ACTIVE plus a COMPLETE
    `UpdateEgress` per launch), so the shape of the difference is verified, not waved away.
    """
    extra = sum(decl["extra"].values())
    if field == "entered":
        if set(oracle) != set(divergent):
            return False
        return all(_only_extra_rows(oracle[k], divergent[k], decl["extra"].get(k, 0))
                   for k in oracle)
    if field == "listings":
        if set(oracle) != set(divergent):
            return False
        for key in oracle:
            a, b = oracle[key], divergent[key]
            if a["status"] != b["status"] or a["rest"] != b["rest"]:
                return False
            if (a["items"] is None) != (b["items"] is None):
                return False
            if a["items"] is not None and not _only_extra_rows(a["items"], b["items"], extra):
                return False
            if a["count"] != (b["count"] or 0) - extra:
                return False
        return True
    if field in ("io_create", "io_update"):
        if not launches or len(oracle) % launches:
            return False
        return _only_extra_rows(oracle, divergent, extra * (len(oracle) // launches))
    if field in ("list_by_id", "webhook_per_egress", "webhook_counts"):
        return _only_extra_rows(oracle, divergent, extra)
    return False


class Engine:
    """One server process plus its own Redis, worker, webhook sink and witness."""

    def __init__(self, name, binary, worker, redis_binary, out, node_bin, with_worker=True,
                 publish_seconds=12):
        self.name = name
        self.binary = binary
        self.worker = worker
        self.redis_binary = redis_binary
        self.out = out
        self.node_bin = node_bin
        self.publish_seconds = publish_seconds
        self.dir = out / name
        self.dir.mkdir(parents=True, exist_ok=False)
        self.redis_port, self.http_port, self.tcp_port, self.udp_port, self.sink_port = \
            free_ports(5)
        self.procs = []
        self.events = []
        self.with_worker = with_worker
        self.sink = None
        self.lock = threading.Lock()
        self.report = {"engine": name, "ports": {"http": self.http_port},
                       "legs": [], "with_worker": with_worker}
        self.worker_path = self.dir / "worker.jsonl"
        config = {
            "port": self.http_port, "bind_addresses": ["127.0.0.1"],
            "keys": {KEY: SECRET}, "redis": {"address": f"127.0.0.1:{self.redis_port}"},
            "rtc": {"tcp_port": self.tcp_port, "udp_port": self.udp_port,
                    "node_ip": "127.0.0.1", "use_external_ip": False,
                    "enable_loopback_candidate": True, "ips": {"includes": ["127.0.0.1/32"]}},
            "turn": {"enabled": False},
            "room": {"auto_create": True, "room_configurations": {"record": {"egress": RECORDING}}},
            "webhook": {"api_key": KEY, "urls": [f"http://127.0.0.1:{self.sink_port}/egress"]},
            "logging": {"level": "info"},
        }
        self.config_path = self.dir / "main.json"
        self.config_path.write_text(json.dumps(config))
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("LIVEKIT_")}
        self.env.update(WORKER_UPDATE="complete", WORKER_CREATE="1",
                        WORKER_HOLD_FILE=str(self.dir / "hold"))

    # ---------- lifecycle -------------------------------------------------
    def launch(self, name, command, log_name, extra_env=None):
        log = (self.dir / log_name).open("wb")
        proc = subprocess.Popen(command, env=dict(self.env, **(extra_env or {})), stdout=log,
                                stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                start_new_session=True)
        self.procs.append((name, proc, log))
        return proc

    def wait(self, check, label, timeout=30):
        until = time.monotonic() + timeout
        while time.monotonic() < until:
            assert all(p.poll() is None for _, p, _ in self.procs), "owned process died: " + label
            if check():
                return
            time.sleep(.1)
        raise RuntimeError("deadline: " + label)

    def start(self):
        self.launch("redis", [str(self.redis_binary), "--bind", "127.0.0.1",
                              "--port", str(self.redis_port), "--save", "", "--appendonly", "no",
                              "--dir", str(self.dir)], "redis.log")
        self.wait(lambda: self._ping(), "redis")
        if self.with_worker:
            self.launch("worker", [str(self.worker), f"127.0.0.1:{self.redis_port}"],
                        "worker.jsonl")
            self.wait(lambda: self.rows("ready"), "worker ready")
        sink = self

        class Sink(http.server.BaseHTTPRequestHandler):
            def do_POST(self2):
                body = self2.rfile.read(int(self2.headers.get("content-length", "0")))
                try:
                    event = json.loads(body)
                except Exception:
                    event = {"unparsed": body[:120].decode("utf8", "replace")}
                info = event.get("egressInfo") or {}
                with sink.lock:
                    sink.events.append({"event": event.get("event"),
                                        "egress_id": info.get("egressID") or info.get("egressId")
                                        or info.get("egress_id"),
                                        "status": info.get("status")})
                self2.send_response(200)
                self2.end_headers()
                self2.wfile.write(b"{}")

            def log_message(self2, *a):
                pass

        self.sink = http.server.ThreadingHTTPServer(("127.0.0.1", self.sink_port), Sink)
        threading.Thread(target=self.sink.serve_forever, daemon=True).start()
        self.launch("main", [str(self.binary), "--config", str(self.config_path), "--dev"],
                    "main.log")
        self.wait(lambda: self._health(), "server http", 45)
        time.sleep(.5)

    def stop(self):
        for name, proc, log in reversed(self.procs):
            if proc.poll() is None:
                proc.send_signal(signal.SIGINT if name == "main" else signal.SIGTERM)
            try:
                self.report.setdefault("exits", {})[name] = proc.wait(timeout=45)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                self.report.setdefault("exits", {})[name] = "KILLED"
                self.report["forced"] = True
            log.close()
        self.procs = []
        try:
            self.sink.shutdown()
            self.sink.server_close()
        except Exception:
            pass
        try:
            for port in (self.redis_port, self.http_port, self.tcp_port, self.udp_port,
                         self.sink_port):
                port_open(port)
            port_open(self.udp_port, True)
            self.report["ports_released"] = True
        except OSError as error:
            self.report["ports_released"] = False
            self.report["release_error"] = str(error)
        assert all(v == 0 for k, v in self.report.get("exits", {}).items()
                   if k in ("redis", "worker")), "owned helper exited non-zero"

    # ---------- witnesses -------------------------------------------------
    def rows(self, phase=None):
        out = []
        try:
            for line in self.worker_path.read_text().splitlines():
                if line.startswith("{"):
                    row = json.loads(line)
                    if phase is None or row.get("phase") == phase:
                        out.append(row)
        except FileNotFoundError:
            pass
        return out

    def entered(self, kind=None):
        rows = [r for r in self.rows("entered") if kind is None or r["kind"] == kind]
        return rows

    def twirp(self, service, method, body, tok=None, timeout=45):
        conn = http.client.HTTPConnection("127.0.0.1", self.http_port, timeout=timeout)
        try:
            conn.request("POST", "/twirp/livekit.%s/%s" % (service, method), json.dumps(body),
                         {"Content-Type": "application/json",
                          "Authorization": "Bearer " + (tok or token(
                              "api", body.get("room") or body.get("name") or "*",
                              room_list=True))})
            reply = conn.getresponse()
            raw = reply.read()
            try:
                return reply.status, json.loads(raw)
            except Exception:
                return reply.status, raw[:300].decode("utf8", "replace")
        finally:
            conn.close()

    def _ping(self):
        try:
            with socket.create_connection(("127.0.0.1", self.redis_port), timeout=.5) as sock:
                sock.sendall(b"*1\r\n$4\r\nPING\r\n")
                return sock.recv(64) == b"+PONG\r\n"
        except OSError:
            return False

    def _health(self):
        try:
            conn = http.client.HTTPConnection("127.0.0.1", self.http_port, timeout=2)
            conn.request("GET", "/")
            reply = conn.getresponse()
            reply.read()
            conn.close()
            return reply.status == 200
        except OSError:
            return False

    # ---------- legs ------------------------------------------------------
    def run_node(self, script, extra_env, timeout=200):
        path = self.dir / ("out-" + Path(script).stem + "-" + str(int(time.time())) + ".jsonl")
        with path.open("wb") as fh:
            proc = subprocess.Popen([self.node_bin, str(HERE / script)],
                                    env=dict(self.env, **extra_env), stdout=fh,
                                    stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                    start_new_session=True)
            try:
                rc = proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait()
                rc = "TIMEOUT"
        rows = []
        for line in path.read_text().splitlines():
            if line.startswith("{"):
                rows.append(json.loads(line))
        return rc, rows, path.name

    def settle(self, expected, seconds=25):
        """Wait until the entered-kind counts reach `expected` (or the deadline)."""
        until = time.monotonic() + seconds
        while time.monotonic() < until:
            got = {k: len(self.entered(k)) for k in expected}
            if all(got[k] >= v for k, v in expected.items()):
                break
            time.sleep(.25)
        time.sleep(2.0)

    def wait_updates(self, ids, status, seconds=30):
        """True once every listed egress has an `io_update` row carrying `status`."""
        until = time.monotonic() + seconds
        want = set(ids)
        while time.monotonic() < until:
            have = {r["egress_id"] for r in self.rows("io_update") if r.get("status") == status}
            if want <= have:
                return True
            time.sleep(.25)
        return False

    def listing(self, service, method, body, list_key="items", volatile=VOLATILE_ITEMS,
                deep=None, drop=None):
        """One public read reduced to status + an order-independent item multiset.

        The Go store answers ListEgress/ListRooms/ListParticipants straight out of a Redis
        hash, so row order carries no meaning; comparing positionally would grade noise.
        The count is kept beside the multiset so a missing or duplicated row still reads as
        a difference rather than collapsing into an equal set. `deep` is a structural
        normalizer for reads whose rows embed per-session randomness (see `norm_participants`).
        `drop` is a set of pre-leg ids removed from the raw payload *before* normalisation, which
        is what turns a whole-store read into a read of this leg's own rows (see `leg`).
        """
        status, payload = self.twirp(service, method, body)
        if isinstance(payload, dict) and isinstance(payload.get(list_key), list):
            items = payload[list_key]
            hidden = 0
            if drop:
                kept = [it for it in items
                        if str((it or {}).get("egressId") or (it or {}).get("egress_id")
                               or "") not in drop]
                hidden = len(items) - len(kept)
                items = kept
            rest = {k: norm(v, volatile) for k, v in sorted(payload.items()) if k != list_key}
            rows = norm(items, volatile)
            return {"status": status, "count": len(items),
                    "items": jsort(deep(rows) if deep else rows), "rest": rest,
                    "baseline_rows": hidden}
        return {"status": status, "count": None, "items": None, "rest": norm(payload, volatile),
                "baseline_rows": 0}

    def quiesce(self, kinds, idle=2.5, cap=12.0):
        """Wait until no further launch is witnessed, so a count cannot depend on sample timing.

        `settle` stops as soon as the oracle figure is reached, which is fine for a leg both
        engines agree on and misleading for a leg where one side launches more: the extra launch
        would be graded by whether it happened to land inside the trailing sleep. Both engines
        wait under the same rule instead.
        """
        last, until = -1, time.monotonic() + cap
        while time.monotonic() < until:
            now = sum(len(self.entered(k)) for k in kinds)
            if now == last:
                time.sleep(idle)
                if sum(len(self.entered(k)) for k in kinds) == now:
                    return now
            last = now
            time.sleep(.25)
        return sum(len(self.entered(k)) for k in kinds)

    def leg(self, name, expect, action, hold=False):
        kinds = ("room_composite", "participant", "track")
        decl = divergence(self.name, name)
        # The oracle figure is what the pinned Go server is verified to reach; a declared
        # divergence raises only this engine's own target, so a missed expectation still fails.
        expect_self = {k: max(expect.get(k, 0), (decl or {}).get("delta", {}).get(k, 0))
                       for k in kinds}
        before = {k: len(self.entered(k)) for k in kinds}
        baseline = {r["egress_id"] for r in self.entered()}
        if hold:
            # The worker blocks before its terminal UpdateEgress while this file exists, so
            # the mid-flight ACTIVE listing below has rows to find instead of an empty set.
            (self.dir / "hold").write_text("held")
        detail = dict(action() or {})
        self.settle({k: v + before[k] for k, v in expect_self.items()})
        if decl:
            self.quiesce(kinds)
        delta = {k: len(self.entered(k)) - before[k] for k in kinds}
        fresh = {k: self.entered(k)[before[k]:] for k in kinds}
        ids = [r["egress_id"] for k in fresh for r in fresh[k]]
        room_names = sorted({r.get("room_name") for k in fresh for r in fresh[k]
                             if r.get("room_name")})
        mid = None
        if hold:
            active = self.wait_updates(ids, "EGRESS_ACTIVE", seconds=40)
            mid = {"active_rows": len(ids), "all_reached_active": active,
                   # The worker itself records that it blocked: without this a listing could
                   # be "equal and empty" because no ACTIVE window ever existed.
                   "hold_rows": len([r for r in self.rows("hold") if r["egress_id"] in ids]),
                   # Rows already in the store when the leg started are removed: a whole-store
                   # read would otherwise charge this leg for every earlier leg's launches, so one
                   # leg's divergence would surface again as a difference in each later leg.
                   "all": self.listing("Egress", "ListEgress", {"active": True},
                                       drop=baseline)}
            mid["all"]["global_items"] = (mid["all"]["count"] or 0) + mid["all"].pop("baseline_rows")
            for room_name in room_names:
                mid["room-active:" + room_name] = self.listing(
                    "Egress", "ListEgress", {"roomName": room_name, "active": True})
            (self.dir / "hold").unlink(missing_ok=True)
            mid["all_completed"] = self.wait_updates(ids, "EGRESS_COMPLETE", seconds=40)
        # Captured after the hold releases: the terminal webhook arrives then, and taking
        # the snapshot earlier would grade an intentionally truncated event stream.
        with self.lock:
            seen = list(self.events)
        webhooks = {}
        for row in seen:
            if row["egress_id"] in ids:
                webhooks.setdefault(row["egress_id"], []).append(
                    str(row["event"]) + ":" + str(row["status"]))
        listings = {}
        for room_name in room_names:
            listings["room:" + room_name] = self.listing("Egress", "ListEgress",
                                                         {"roomName": room_name})
            listings["room-active:" + room_name] = self.listing(
                "Egress", "ListEgress", {"roomName": room_name, "active": True})
        listings["all"] = self.listing("Egress", "ListEgress", {}, drop=baseline)
        # `baseline_rows` is how many whole-store rows the leg-local read removed. It is filed
        # outside the graded columns: it counts every earlier leg too, so leaving it inside a
        # listing would charge this leg for a divergence that belongs to another one.
        global_rows = {"all_items": (listings["all"]["count"] or 0)
                                  + listings["all"].pop("baseline_rows")}
        by_id = [self.listing("Egress", "ListEgress", {"egressId": i}) for i in ids]
        # What the server actually holds for each publisher: the track kinds it received
        # RTP for. A launch count can only be judged against this, never against what the
        # client asked to publish.
        tracks = {}
        for room_name in room_names:
            tracks["participants:" + room_name] = self.listing(
                "RoomService", "ListParticipants", {"room": room_name}, "participants",
                deep=norm_participants)
        # Every per-egress collection is compared as a sorted multiset of normalised JSON
        # strings: two track launches in one leg share the same `EG_<id>` after
        # normalisation, so a dict keyed by it would silently drop one figure.
        row = {"leg": name, "expect": expect, "expect_self": expect_self, "delta": delta,
               "global_rows": global_rows,
               "api": [norm(x, VOLATILE_ITEMS) for x in detail.pop("api", [])],
               "stats": jsort(detail.pop("stats", [])),
               "entered": {k: jsort(norm(v)) for k, v in fresh.items()},
               "io_create": jsort(norm([r for r in self.rows("io_create")
                                        if r["egress_id"] in ids], VOLATILE_ITEMS)),
               "io_update": jsort(norm([r for r in self.rows("io_update")
                                        if r["egress_id"] in ids], VOLATILE_ITEMS)),
               "webhook_per_egress": jsort([sorted(v) for v in webhooks.values()]),
               "webhook_counts": jsort([[v.count("egress_started:EGRESS_STARTING"),
                                         sum(1 for x in v if x.startswith("egress_updated")),
                                         sum(1 for x in v if x.startswith("egress_ended"))]
                                        for v in webhooks.values()]),
               "listings": listings, "mid": mid, "tracks": tracks,
               "list_by_id": jsort([[v["status"], v["count"], v["items"]] for v in by_id])}
        row["match"] = all(delta[k] == expect_self[k] for k in expect_self)
        row["detail"] = detail
        self.report["legs"].append(row)
        return row


def jsort(value):
    """Sorted JSON strings: an order-independent multiset of normalised rows."""
    return sorted(json.dumps(v, sort_keys=True) for v in value)


def wanted(name):
    return not ONLY or any(part in name for part in ONLY)


def run_engine(name, binary, args, out, with_worker=True):
    engine = Engine(name, binary, args.worker, args.redis, out, args.node, with_worker,
                    args.publish_seconds)
    if ONLY:
        real_leg = engine.leg

        def leg(leg_name, expect, action, hold=False):
            return real_leg(leg_name, expect, action, hold) if wanted(leg_name) else None
        engine.leg = leg
    try:
        engine.start()
    except Exception as error:
        engine.report["error"] = "start: " + type(error).__name__ + ": " + str(error)
        engine.stop()
        return engine.report
    try:
        if with_worker:
            def create(name, body, expect, leg):
                def action():
                    status, payload = engine.twirp("RoomService", "CreateRoom",
                                                   {"name": name, **body})
                    return {"api": [["CreateRoom", status, payload]]}
                engine.leg(leg, expect, action)

            create("ae-body", {"egress": {"room": RECORDING["room"]}},
                   {"room_composite": 1, "participant": 0, "track": 0}, "create-body-composite")
            create("ae-preset", {"roomPreset": "record"},
                   {"room_composite": 1, "participant": 0, "track": 0}, "create-preset-composite")
            # An explicit body `egress` is a whole pointer in the pinned allocator
            # (roomallocator.go:206-250 fills `clone.Egress` only when nil), so the preset's
            # composite and track policies never reach the room: the publish below must launch
            # the body's participant egress and neither a composite nor a track recording.
            def preset_plus_body():
                status, payload = engine.twirp("RoomService", "CreateRoom", {
                    "name": "ae-both", "roomPreset": "record",
                    "egress": {"participant": RECORDING["participant"]}})
                out = leg_publish(engine, "ae-both", join="sdk")
                out["api"] = [["CreateRoom", status, payload]] + out["api"]
                return out
            engine.leg("create-preset-plus-body-publish",
                       {"room_composite": 0, "participant": 1, "track": 0}, preset_plus_body)
            create("ae-unknown", {"roomPreset": "nope"},
                   {"room_composite": 0, "participant": 0, "track": 0}, "unknown-preset")
            # A JWT `roomPreset` on a plain SDK/WS join goes through the same allocator path
            # as WHIP (utils.go:419-426), so the create-only composite must launch here too.
            # `track` counts the launches the server could make: on this host the SDK's
            # simulcast video never delivers RTP, so only the audio track materialises. The
            # pinned Go oracle produces the same single launch, and the `stats`/`tracks`
            # witnesses record which side of that line the missing track sits on.
            engine.leg("sdk-preset-token", {"room_composite": 1, "participant": 1, "track": 1},
                       lambda: leg_publish(engine, "ae-sdk-preset", join="sdk", preset="record"))
            engine.leg("sdk-token-config", {"room_composite": 0, "participant": 1, "track": 1},
                       lambda: leg_publish(engine, "ae-sdk-config", join="sdk",
                                           room_config={"egress": {
                                               "participant": RECORDING["participant"],
                                               "tracks": RECORDING["tracks"]}}),
                       hold=True)
            # Same room, same identity, a second session: RemoveParticipant clears Go's
            # hasPublished (room.go:1431), so the new session is a publisher again.
            engine.leg("sdk-rejoin-same-identity",
                       {"room_composite": 0, "participant": 2, "track": 2},
                       lambda: leg_publish(engine, "ae-sdk-config", join="sdk",
                                           room_config={"egress": {
                                               "participant": RECORDING["participant"],
                                               "tracks": RECORDING["tracks"]}}, sessions=2))
            engine.leg("whip-preset-room", {"room_composite": 1, "participant": 1, "track": 2},
                       lambda: leg_publish(engine, "ae-whip-preset", join="whip",
                                           preset="record"))
            engine.leg("whip-token-config", {"room_composite": 0, "participant": 1, "track": 2},
                       lambda: leg_publish(engine, "ae-whip-config", join="whip",
                                           room_config={"egress": {
                                               "participant": RECORDING["participant"],
                                               "tracks": RECORDING["tracks"]}}))
            engine.leg("whip-into-api-room", {"room_composite": 0, "participant": 1, "track": 2},
                       lambda: leg_publish(engine, "ae-whip-existing", join="whip",
                                           precreate={"participant": RECORDING["participant"],
                                                      "tracks": RECORDING["tracks"]}))
            # No egress policy in this room: the only thing that can move
            # RoomInfo.active_recording is a participant holding the recorder grant.
            engine.leg("recorder-active-recording",
                       {"room_composite": 0, "participant": 0, "track": 0},
                       lambda: leg_recorder(engine, "ae-rec"))
            # The recorder shape that actually records: a publisher whose grant carries
            # `recorder`, joining a room that has both automatic policies. Go's
            # auto-participant branch is guarded by nothing but `hasPublished`
            # (room.go:1114-1137) and the auto-track branch excludes only
            # `Kind() == ParticipantInfo_EGRESS` (room.go:1138), so a recorder-granted
            # participant of kind STANDARD must still launch both recordings. A server that
            # reads the grant instead of the kind launches less than Go here.
            engine.leg("recorder-publish-policy",
                       {"room_composite": 0, "participant": 1, "track": 2},
                       lambda: leg_publish(engine, "ae-rec-policy", join="whip",
                                           precreate={"participant": RECORDING["participant"],
                                                      "tracks": RECORDING["tracks"]},
                                           recorder=True))
        else:
            leg_no_worker(engine)
    except Exception as error:
        engine.report["error"] = type(error).__name__ + ": " + str(error)
    engine.stop()
    return engine.report


def leg_publish(engine, room, join="sdk", preset=None, room_config=None, precreate=None,
                sessions=1, recorder=False):
    api = []
    if precreate is not None:
        api.append(["CreateRoom", *engine.twirp("RoomService", "CreateRoom",
                                                {"name": room, "egress": precreate})])
    tok = token("pub-" + room, room, preset=preset, room_config=room_config, recorder=recorder)
    publishes = []
    for _ in range(sessions):
        if join == "sdk":
            rc, rows, name = engine.run_node("publisher.mjs", {
                "LIVEKIT_URL": "http://127.0.0.1:%d" % engine.http_port,
                "LIVEKIT_TOKEN": tok, "PUBLISH_SECONDS": str(engine.publish_seconds)})
            publishes.append({"script": name, "exit": rc, "legs": [
                norm(r, VOLATILE_ITEMS)
                for r in rows if r.get("phase") in ("published", "closed")]})
        else:
            rc, rows, name = engine.run_node("whip-publisher.mjs", {
                "WHIP_URL": "http://127.0.0.1:%d" % engine.http_port,
                "WHIP_LEGS": json.dumps([{"name": room, "room": room, "token": tok}]),
                "WHIP_SECONDS": str(engine.publish_seconds)})
            publishes.append({"script": name, "exit": rc, "legs": [
                norm(r, VOLATILE | {"location"}) for r in rows if "legs" in r]})
        if sessions > 1:
            # Give the room a chance to run RemoveParticipant before the next session
            # joins under the same identity; a still-present peer would be rejected.
            time.sleep(3)
    return {"api": api, "publish": publishes, "stats": browser_stats(publishes)}


def browser_stats(publishes):
    """Client-side sighting of what RTP left the browser, reduced to presence flags.

    Byte counters differ run to run; whether a kind ever sent a single packet does not,
    and that is what separates "the publisher never sent video" from "the server dropped it".
    """
    out = []
    for entry in publishes:
        rows = []
        for leg in entry.get("legs", []):
            for rep in leg.get("reports") or []:
                rows.append({"kind": rep.get("kind"), "rid": rep.get("rid"),
                             "sent": (rep.get("bytesSent") or 0) > 0,
                             "frames": (rep.get("framesSent") or 0) > 0})
            for rep in leg.get("sent") or []:
                rows.append({"kind": rep.get("kind"), "rid": "",
                             "sent": (rep.get("bytesSent") or 0) > 0,
                             "frames": (rep.get("framesSent") or 0) > 0})
        out.append(jsort(rows))
    return out


# Seconds after the recorder participant's first published track at which ListRooms is read.
# Go refreshes the stored room doc through a cache proxy whose refresh interval is
# `roomUpdateInterval = 5 * time.Second` (pkg/rtc/room.go:68, protocol-stable
# utils/protoproxy.go:62-80, 141-155), so a read taken soon after a count changes can
# legitimately show the previous value. Sampling across that boundary is the only way to tell
# a bounded-stale read apart from a permanent disagreement; the session is held past the last
# offset so no sample can be taken against an already-empty room.
RECORDER_OFFSETS = (0.3, 2.0, 4.0, 6.0, 9.0, 12.0)


def leg_recorder(engine, room):
    """ListRooms across the life of a recorder-granted WHIP publisher.

    Go flips `active_recording` from the join grant (room.go:485-490) and recomputes it on
    every leave (room.go:1440-1455); the room carries no egress policy here, so the flag can
    only come from the participant. `ListRooms` is a pure store read (roomservice.go:123), so
    every figure below is the persisted projection rather than an in-process value.

    The same series also separates two different things that a single read cannot: whether an
    engine counts a dependent publisher at all (`Room.updateProto` filters NumParticipants by
    `!IsDependent()` but NumPublishers by nothing, room.go:1594-1603) and when it lets that
    count reach the stored room doc.
    """
    api = []
    # Measured wall-clock offsets per sample, so a reader can see the sample lands where the
    # label says it does. Kept out of the parity field because it differs by jitter, not fact.
    timeline = []
    series = []

    def sample(label, began):
        status, payload = engine.twirp("RoomService", "ListRooms", {"names": [room]})
        api.append(["ListRooms:" + label, status, payload])
        rows = payload.get("rooms") if isinstance(payload, dict) else None
        info = (rows or [{}])[0]
        series.append([label, status, info.get("num_participants"),
                       info.get("num_publishers"), info.get("active_recording")])
        timeline.append([label, round((time.monotonic() - began) * 1000)])

    def participants():
        status, payload = engine.twirp("RoomService", "ListParticipants", {"room": room})
        return (payload.get("participants") or []) if status == 200 and isinstance(payload, dict) else []

    began = time.monotonic()
    created = engine.twirp("RoomService", "CreateRoom", {"name": room})
    api.append(["CreateRoom", *created])
    sample("before", began)
    first = engine.listing("RoomService", "ListParticipants", {"room": room}, "participants",
                            deep=norm_participants)

    tok = token("rec-" + room, room, recorder=True)
    holder = []
    thread = threading.Thread(target=lambda: holder.append(engine.run_node(
        "whip-publisher.mjs", {
            "WHIP_URL": "http://127.0.0.1:%d" % engine.http_port,
            "WHIP_LEGS": json.dumps([{"name": "rec-" + room, "room": room, "token": tok}]),
            # The series must be sampled while the publisher is still in the room, so this
            # leg ignores a shorter --publish-seconds rather than reading an empty room.
            "WHIP_SECONDS": str(max(engine.publish_seconds,
                                    RECORDER_OFFSETS[-1] + 4))})))
    thread.start()
    try:
        engine.wait(lambda: [p for p in participants() if p.get("tracks")],
                    "recorder participant published a track", 60)
        t0 = time.monotonic()
        for off in RECORDER_OFFSETS:
            while time.monotonic() - t0 < off:
                time.sleep(.05)
            sample("t+%g" % off, began)
        during = engine.listing("RoomService", "ListParticipants", {"room": room}, "participants",
                            deep=norm_participants)
        api.append(["ListParticipants:during", 200, during])
    finally:
        thread.join()
    engine.wait(lambda: not participants(), "recorder participant gone", 60)
    sample("after", began)
    after = engine.listing("RoomService", "ListParticipants", {"room": room}, "participants",
                            deep=norm_participants)
    api.append(["ListParticipants:after", 200, after])
    recorder = []
    for item in during["items"]:
        decoded = json.loads(item)
        if (decoded.get("permission") or {}).get("recorder"):
            recorder.append([decoded.get("identity"), decoded.get("is_publisher"),
                             len(decoded.get("tracks") or [])])
    return {"api": api,
            "recorder_series": series, "recorder_timeline": timeline,
            "recorder_before": first["count"], "recorder_during": recorder,
            # The last in-session sample: state both engines must agree on once every
            # debounce has elapsed. Compared as its own figure so a freshness difference
            # cannot masquerade as a semantic one, or hide behind it.
            "recorder_converged": series[len(RECORDER_OFFSETS)], "recorder_after": after["count"]}


def recorder_sighted(leg):
    """Whether the recorder leg actually saw the thing it claims to grade."""
    d = leg.get("detail") or {}
    series = d.get("recorder_series") or []
    session = [s for s in series if s[0] not in ("before", "after")]
    return (len(session) == len(RECORDER_OFFSETS)
            # [label, status, num_participants, num_publishers, active_recording]
            and any(s[4] for s in session)
            and bool(series) and not series[-1][4]
            and any(s[3] == 1 for s in session)
            and d.get("recorder_before") == 0 and d.get("recorder_after") == 0
            # identity, is_publisher, track count as the store holds them
            and any(entry[1] and entry[2] >= 1 for entry in d.get("recorder_during") or []))


def leg_no_worker(engine):
    body = {"name": "ae-no-worker", "egress": {"room": RECORDING["room"]}}
    began = time.monotonic()
    status, payload = engine.twirp("RoomService", "CreateRoom", body, timeout=60)
    elapsed = round(time.monotonic() - began, 3)
    time.sleep(2)
    engine.report["legs"].append({
        "leg": "create-without-worker", "expect": {"room_composite": 0},
        "delta": {"room_composite": len(engine.entered("room_composite"))},
        "entered": {"room_composite": jsort(norm(engine.entered("room_composite")))},
        "io_create": [], "io_update": [], "api": [["CreateRoom", status,
                                                   norm(payload, VOLATILE_ITEMS)]],
        "webhook_per_egress": [], "webhook_counts": [],
        "listings": {"all": engine.listing("Egress", "ListEgress", {})},
        "list_by_id": [], "stats": [], "mid": None, "tracks": {},
        "match": len(engine.entered("room_composite")) == 0,
        "detail": {"elapsed_s": elapsed}})
    # Reattach a worker in the same Redis domain: the retained generation must not
    # relaunch the create-only composite, while a fresh name must launch once.
    engine.launch("worker", [str(engine.worker), f"127.0.0.1:{engine.redis_port}"],
                  "worker.jsonl")
    engine.wait(lambda: engine.rows("ready"), "worker ready")
    same_status, same = engine.twirp("RoomService", "CreateRoom", body, timeout=60)
    engine.settle({"room_composite": 0}, seconds=6)
    same_count = len(engine.entered("room_composite"))
    same_sid = same.get("sid") if isinstance(same, dict) else None
    fresh_status, fresh = engine.twirp("RoomService", "CreateRoom",
                                      {**body, "name": "ae-after-worker"}, timeout=60)
    engine.settle({"room_composite": 1}, seconds=20)
    entered = engine.entered("room_composite")
    engine.report["legs"].append({
        "leg": "reattach-worker", "expect": {"room_composite": 1},
        "delta": {"room_composite": len(entered)},
        "entered": {"room_composite": jsort(norm(entered))},
        "io_create": jsort(norm(engine.rows("io_create"), VOLATILE_ITEMS)),
        "io_update": jsort(norm(engine.rows("io_update"), VOLATILE_ITEMS)),
        "api": [["CreateRoom", same_status, norm(same, VOLATILE_ITEMS)],
                ["CreateRoom", fresh_status, norm(fresh, VOLATILE_ITEMS)]],
        "webhook_per_egress": [], "webhook_counts": [], "listings": {},
        "list_by_id": [], "stats": [], "mid": None, "tracks": {},
        "match": same_count == 0 and len(entered) == 1,
        "detail": {"same_name_composite_count": same_count,
                   "same_sid_retained": bool(same_sid and isinstance(payload, dict)
                                             and payload.get("sid") == same_sid)}})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--go", type=Path)
    parser.add_argument("--rust", type=Path)
    parser.add_argument("--worker", type=Path)
    parser.add_argument("--redis", type=Path, default=Path("/opt/homebrew/bin/redis-server"))
    parser.add_argument("--node", type=Path, default=Path("node"))
    parser.add_argument("--output", type=Path)
    parser.add_argument("--publish-seconds", type=int, default=12,
                        help="how long each browser session keeps publishing")
    parser.add_argument("--skip-no-worker", action="store_true")
    parser.add_argument("--legs", help="debug only: run legs whose name contains one of these "
                                       "comma-separated substrings; a filtered run is not a receipt")
    parser.add_argument("--selftest-parity", action="store_true",
                        help="grade the grader against mutated twins and exit; starts nothing")
    args = parser.parse_args()
    global ONLY
    ONLY = [part for part in (args.legs or "").split(",") if part]
    if args.selftest_parity:
        results = selftest()
        print(json.dumps({"selftest": results,
                          "status": "PASS" if all(results.values()) else "FAIL"}, indent=2))
        return 0 if all(results.values()) else 1
    assert all((args.go, args.rust, args.worker, args.output)), (
        "--go, --rust, --worker and --output are required for a run")
    assert platform.system() in ("Darwin", "Linux"), "requires a POSIX host"
    for path in (args.go, args.rust, args.worker, args.redis):
        path.resolve(strict=True)
    out = args.output.resolve() if args.output.parent != Path() else (Path.cwd() / args.output)
    out.mkdir(parents=True, exist_ok=False)
    inputs = {"go": identity(args.go), "rust": identity(args.rust),
              "worker": identity(args.worker), "redis": identity(args.redis),
              "runner": identity(Path(__file__).resolve()),
              "harness": {p: identity(HERE / p)
                          for p in ("worker.go", "publisher.mjs", "whip-publisher.mjs",
                                    "README.md") if (HERE / p).exists()}}
    receipt = {"status": "RUNNING", "inputs": inputs,
               "config_template": {"room": {"room_configurations": {"record": RECORDING}}},
               "engines": {}, "scope": "Automatic recording through the normal Redis-configured "
                                       "launch chain with a generated PSRPC Egress worker. "
                                       "Not the real livekit-egress recorder binary."}
    (out / "execution.json").write_text(json.dumps(receipt, indent=2) + "\n")
    try:
        for name, binary in (("rust", args.rust), ("go", args.go)):
            receipt["engines"][name] = run_engine(name, binary.resolve(), args, out)
            (out / "execution.json").write_text(json.dumps(receipt, indent=2) + "\n")
        if not args.skip_no_worker:
            for name, binary in (("rust-no-worker", args.rust), ("go-no-worker", args.go)):
                receipt["engines"][name] = run_engine(name, binary.resolve(), args, out,
                                                      with_worker=False)
                (out / "execution.json").write_text(json.dumps(receipt, indent=2) + "\n")
        compare(receipt)
    except Exception as error:
        receipt["status"] = "FAIL"
        receipt["error"] = type(error).__name__ + ": " + str(error)
    finally:
        text = json.dumps(receipt, indent=2) + "\n"
        (out / "execution.json").write_text(text.replace(SECRET, "<synthetic-secret>"))
    print(json.dumps({"status": receipt["status"], "parity": receipt.get("parity"),
                      "coverage": receipt.get("coverage"), "vacuity": receipt.get("vacuity"),
                      "expectations_met": receipt.get("expectations_met"),
                      "release_clean": receipt.get("release_clean"),
                      "diffs": receipt.get("diffs"),
                      "divergent_columns": receipt.get("divergent_columns"),
                      "declared_divergences": receipt.get("declared_divergences"),
                      "stale_divergences": receipt.get("stale_divergences"),
                      "divergence_shape_mismatch": receipt.get("divergence_shape_mismatch"),
                      "error": receipt.get("error"), "artifacts": str(out)}, indent=2))
    # A filed divergence is still a difference, so the verdict stays PASS_WITH_DIFF; the run counts
    # as successful only when nothing outside the filed columns disagrees.
    return 0 if receipt["status"] in ("PASS", "PASS_WITH_DIFF") and not receipt.get("diffs") else 1


def compare(receipt):
    engines = receipt["engines"]
    checks = {}
    pairs = [("rust", "go"), ("rust-no-worker", "go-no-worker")]
    for a, b in pairs:
        if a not in engines or b not in engines:
            continue
        ea = {l["leg"]: l for l in engines[a]["legs"]}
        eb = {l["leg"]: l for l in engines[b]["legs"]}
        for leg in sorted(set(ea) | set(eb)):
            la, lb = ea.get(leg), eb.get(leg)
            if la is None or lb is None:
                checks["%s/%s" % (leg, "presence")] = "missing on one engine"
                continue
            # A declared divergence names which side is off-oracle, so the direction of every
            # extra row is checked against the declaration rather than assumed from the pair order.
            decl, oracle, off = DIVERGENCE.get((a, leg)), lb, la
            if decl is None:
                decl, oracle, off = DIVERGENCE.get((b, leg)), la, lb
            launches = sum(len(v) for v in (oracle.get("entered") or {}).values())

            def explained(field):
                if field == "delta":
                    return (off["delta"] == decl["delta"] and oracle["delta"]
                            == {k: v for k, v in oracle["expect"].items()})
                return divergence_explained(field, oracle.get(field), off.get(field), decl,
                                           launches)

            for field in ("entered", "io_create", "io_update", "api", "listings",
                          "list_by_id", "webhook_per_egress", "webhook_counts", "stats",
                          "mid", "tracks", "expect", "delta"):
                key = "%s/%s" % (leg, field)
                if json.dumps(la[field], sort_keys=True) == json.dumps(lb[field], sort_keys=True):
                    checks[key] = "same"
                elif (leg, field) in NON_COMPARABLE:
                    checks[key] = "excluded"
                elif decl and field in tuple(decl["columns"]) + ("delta",) and explained(field):
                    checks[key] = "divergent"
                else:
                    checks[key] = "DIFF"
            # A leg may publish a derived figure that is comparable even when its raw read series
            # is not. The recorder leg's `api` column is exempted (see NON_COMPARABLE) because each
            # engine refreshes the stored room doc on a different cadence, so the converged outcome
            # is graded here as its own column instead of the sample times.
            for field in ("recorder_converged",):
                va, vb = (la.get("detail") or {}).get(field), (lb.get("detail") or {}).get(field)
                if va is None and vb is None:
                    continue
                checks["%s/%s" % (leg, field)] = "same" if va == vb else "DIFF"
    receipt["parity"] = checks
    receipt["coverage"] = {name: {
        "legs": len(e["legs"]),
        "entered": sum(len(r) for l in e["legs"] for r in l["entered"].values()),
        "io_create": sum(len(l["io_create"]) for l in e["legs"]),
        "webhook_rows": sum(len(l["webhook_per_egress"]) for l in e["legs"]),
        "list_by_id": sum(len(l["list_by_id"]) for l in e["legs"]),
        "tracks_rows": sum(v["count"] or 0 for l in e["legs"] for v in (l["tracks"] or {}).values()),
        "mid_active_rows": sum((l["mid"] or {}).get("all", {}).get("count") or 0
                               for l in e["legs"]),
    } for name, e in engines.items()}
    # A green parity matrix over an empty run would grade nothing, so the sighting totals are
    # asserted before the verdict.
    worker_runs = [c for n, c in receipt["coverage"].items() if "no-worker" not in n]
    held = [(n, l) for n, e in engines.items() for l in e["legs"] if l.get("mid")]
    rec = [(n, l) for n, e in engines.items() for l in e["legs"]
           if (l.get("detail") or {}).get("recorder_series")]
    receipt["vacuity"] = {
        "leg_sets_present": all(c["legs"] >= 12 for c in worker_runs) and all(
            len(engines[n]["legs"]) == 2 for n in engines if "no-worker" in n),
        "witnesses_observed": all(c["entered"] >= 20 and c["io_create"] >= 20
                                  and c["webhook_rows"] >= 10 and c["list_by_id"] >= 20
                                  and c["tracks_rows"] >= 8
                                  for c in worker_runs),
        # The `active:true` read must have found rows while the worker held them, on both
        # engines, or the whole lifecycle half of the matrix would be comparing empty sets.
        "active_window_observed": len(held) == 2 and all(
            l["mid"]["hold_rows"] >= 1 and l["mid"]["all_reached_active"]
            and l["mid"]["all_completed"] and (l["mid"]["all"]["count"] or 0) >= 1
            for _, l in held),
        # A recorder join that launches nothing is only evidence if the same series proves the
        # recorder was in the room, published, reached the stored room doc as a publisher and
        # then left; otherwise every "same" in that leg compares two empty sets.
        "recorder_window_observed": len(rec) == 2 and all(recorder_sighted(l) for _, l in rec),
        "parity_matrix_populated": len(checks) >= 180 and not any(
            v == "missing on one engine" for v in checks.values()),
    }
    expect_all = all(all(l["delta"].get(k, v) == v
                         for k, v in (l.get("expect_self") or l["expect"]).items())
                     for e in engines.values() for l in e["legs"])
    exits_clean = all(not e.get("forced") and e.get("ports_released") and "error" not in e
                      and all(v == 0 for v in e.get("exits", {}).values())
                      for e in engines.values())
    receipt["expectations_met"] = expect_all
    receipt["release_clean"] = exits_clean
    witnesses = all(receipt["vacuity"].values())
    # Only a pair named in NON_COMPARABLE may read anything other than `same`. Each named pair must
    # still be present in the matrix so an exemption can never quietly stop being exercised, and the
    # pairs that actually needed the exemption are filed with the columns graded in their place.
    named = sorted("%s/%s" % (leg, field) for leg, field in NON_COMPARABLE)
    receipt["non_comparable"] = [
        {"pair": "%s/%s" % (leg, field), "reason": reason,
         "compared": "%s/%s" % (leg, field) in checks,
         "needed": checks.get("%s/%s" % (leg, field)) == "excluded",
         "graded_instead": sorted(k for k in checks
                                  if k.startswith("%s/" % leg)
                                  and k != "%s/%s" % (leg, field)
                                  and checks[k] == "same")}
        for (leg, field), reason in sorted(NON_COMPARABLE.items())]
    receipt["excluded_pairs"] = sorted(k for k, v in checks.items() if v == "excluded")
    receipt["uncompared_exemptions"] = [p for p in named if p not in checks]
    # Each declared divergence is filed with the columns it actually accounted for. A declaration
    # that stops being exercised, or whose extra rows did not have the declared shape, is a defect
    # in the filed claim rather than a difference: it must fail the run instead of quietly turning
    # a real regression into an allowed one.
    receipt["declared_divergences"] = []
    stale, mismatched = [], []
    for (side, leg), decl in sorted(DIVERGENCE.items()):
        prefix = "%s/" % leg
        columns = sorted(k for k in checks if k.startswith(prefix) and checks[k] == "divergent")
        wrong_shape = sorted(k for k in checks if k.startswith(prefix)
                             and checks[k] == "DIFF"
                             and k in [prefix + c for c in decl["columns"]])
        # A leg that never ran is the filtered `--legs` case, which the vacuity gate already
        # rejects; a leg that ran and now agrees is different company - the filed claim about the
        # engine's behaviour has gone stale and must be removed before the run can pass.
        present = "%s/delta" % leg in checks
        receipt["declared_divergences"].append(
            {"engine": side, "leg": leg, "allowed_extra_launches": decl["extra"],
             "oracle_delta": decl.get("delta"), "reason": decl["reason"],
             "follow_up": decl["follow_up"], "columns": columns,
             "compared": present, "exercised": bool(columns),
             "columns_reading_diff": wrong_shape})
        if present and not columns:
            stale.append("%s:%s" % (side, leg))
        if wrong_shape:
            mismatched += wrong_shape
    receipt["stale_divergences"] = stale
    receipt["divergence_shape_mismatch"] = mismatched
    receipt["diffs"] = sorted(k for k, v in checks.items() if v == "DIFF")
    receipt["divergent_columns"] = sorted(k for k, v in checks.items() if v == "divergent")
    # `PASS` is reserved for a run where every graded column agrees apart from the filed
    # exemptions. A declared divergence is a real difference from the oracle, so the verdict says
    # so; `FAIL` covers a run that is not clean, including one whose filed declarations no longer
    # describe what happened.
    disagree = sorted(k for k, v in checks.items() if v not in ("same", "excluded"))
    receipt["status"] = ("FAIL" if not (expect_all and exits_clean and witnesses)
                         or stale or mismatched or receipt["uncompared_exemptions"]
                         else ("PASS" if not disagree else "PASS_WITH_DIFF"))


def selftest():
    """Prove the grader can reject, without starting a single process.

    A parity harness that cannot fail is worth nothing, so the verdict machinery is graded
    against a mutated twin, a missed expectation and an empty run. The listing normalisation is
    graded from both sides - a reordered payload with fresh per-session ids must read equal, and
    a changed published codec, an invented repair SSRC or a missing row must not - because a
    normaliser wide enough to hide those would turn the matrix into a silent PASS machine. The one
    non-comparable column is graded too: allowed, filed, and narrow enough to stop the leg's other
    differences.
    """
    class Fake:
        """A stand-in engine whose only real read is the payload below."""

        def __init__(self, payload):
            self.payload = payload

        def twirp(self, service, method, body):
            return 200, self.payload

    def participants(*rows):
        """Reduce a ListParticipants payload exactly as a WHIP leg publishes it.

        Building the fixture through `Engine.listing` rather than hand-writing the canonical rows
        is what makes these guards grade the normaliser: `norm_participants` runs on the real
        reads, so a guard that bypasses it could not prove the graded fields survive it.
        """
        return {"participants:r": Engine.listing(
            Fake({"participants": list(rows)}), "RoomService", "ListParticipants", {},
            "participants", deep=norm_participants)}

    def publisher(sid, mime="audio/opus", cid="msid-1", ssrc=11, repair=0, kind="AUDIO"):
        return {"sid": sid, "identity_name": "pub", "state": 1,
                "tracks": [{"sid": "TR_" + sid[-4:], "type": kind, "mime_type": mime,
                            "layers": [{"quality": 0, "ssrc": ssrc, "repair_ssrc": repair}],
                            "codecs": [{"mime_type": mime, "cid": cid}]}]}

    def row(**over):
        # The participant row mirrors a real ListParticipants payload: the two figures this
        # harness grades on a WHIP publisher (published codec identity and a layer's repair SSRC)
        # live inside it, and the guards below mutate exactly those fields.
        base = {"leg": "x", "expect": {"room_composite": 1},
                "expect_self": {"room_composite": 1}, "delta": {"room_composite": 1},
                "entered": {"room_composite": ['{"a":%d}' % i for i in range(3)]},
                "io_create": ['{"b":%d}' % i for i in range(3)],
                "io_update": [], "api": [], "stats": [], "mid": None,
                "listings": {"all": {"status": 200, "count": 2, "rest": {},
                                     "items": ['{"i":1}', '{"i":2}']}},
                "tracks": participants(publisher("PA_aaaa")),
                "list_by_id": ['["200",{ "i": %d }]' % i for i in range(3)],
                "webhook_per_egress": ['["egress_started"]'], "webhook_counts": ['[1,0,0]']}
        return {**base, **over}

    def held_row(**over):
        mid = {"active_rows": 2, "all_reached_active": True, "hold_rows": 2,
               "all_completed": True,
               "all": {"status": 200, "count": 2, "rest": {},
                       "items": ['{"i":1}', '{"i":2}']}}
        return row(leg="held", mid=over.pop("mid", mid), **over)

    def recorder_row(**over):
        # Mirrors leg_recorder's published figures: the recorder arrives, publishes, is counted
        # as a publisher in the stored doc, and leaves with the flag cleared.
        series = [["before", 200, 0, 0, False]] + [
            ["t+%g" % off, 200, 0, 1 if off >= 4 else 0, True] for off in RECORDER_OFFSETS
        ] + [["after", 200, 0, 0, False]]
        detail = {"recorder_series": series,
                  "recorder_timeline": [[s[0], 0] for s in series],
                  "recorder_before": 0, "recorder_after": 0,
                  "recorder_during": [["rec-r", True, 1]],
                  "recorder_converged": series[len(RECORDER_OFFSETS)]}
        return row(leg="recorder-active-recording", detail=over.pop("detail", detail), **over)

    def engine(legs=(), **over):
        return {"legs": list(legs), "ports_released": True, "exits": {"main": 0}, **over}

    twin = [row(leg="leg%d" % i) for i in range(10)] + [held_row(), recorder_row()]
    # Named indices: the mutations below must keep targeting the leg they grade.
    HELD, REC = len(twin) - 2, len(twin) - 1
    pair = [row(leg="nw%d" % i) for i in range(2)]
    results = {}
    receipt = {"engines": {"rust": engine(twin), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["clean_twin_passes"] = receipt["status"] == "PASS"

    # Engine.listing() is what makes row order irrelevant, so grade it on a reordered payload
    # rather than on the already-canonical multiset stored in a leg row.
    rows = [{"egress_id": "EG_1", "status": "EGRESS_ACTIVE"},
            {"egress_id": "EG_2", "status": "EGRESS_COMPLETE"}]
    forward = Engine.listing(Fake({"items": rows}), "Egress", "ListEgress", {})
    backward = Engine.listing(Fake({"items": list(reversed(rows))}), "Egress", "ListEgress", {})
    results["listing_order_is_not_a_difference"] = forward == backward
    dropped = Engine.listing(Fake({"items": rows[:1]}), "Egress", "ListEgress", {})
    results["dropped_listing_row_is_a_difference"] = dropped != forward
    mutated_field = Engine.listing(
        Fake({"items": [rows[0], dict(rows[1], status="EGRESS_LIMIT_REACHED")]}),
        "Egress", "ListEgress", {})
    results["changed_listing_field_is_a_difference"] = mutated_field != forward
    results["absent_items_list_still_reads"] = Engine.listing(
        Fake({"error": "boom"}), "Egress", "ListEgress", {})["count"] is None

    import copy
    mutated = copy.deepcopy(twin)
    mutated[0]["entered"] = {"room_composite": ['{"a":9}']}
    receipt = {"engines": {"rust": engine(twin), "go": engine(mutated),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["mutated_witness_reads_as_diff"] = (
        receipt["parity"]["leg0/entered"] == "DIFF"
        and receipt["status"] == "PASS_WITH_DIFF")

    # The published codec identity and the layer repair SSRC are graded inside `tracks`, so prove
    # the normaliser leaves them visible. Without these the round's whole claim — that Rust now
    # publishes the negotiated codec and no SDP repair partner — would be a field the grader never
    # tests it can see, and a normaliser wide enough to hide them would be a silent PASS machine.
    import copy
    key = "participants:r"
    assert '"audio/opus"' in twin[0]["tracks"][key]["items"][0] \
        and '"repair_ssrc": 0' in twin[0]["tracks"][key]["items"][0], \
        "the fixture must reach the leg rows with the fields the guards mutate"

    def mutated(**over):
        one = copy.deepcopy(twin)
        one[0]["tracks"] = participants(publisher("PA_bbbb", **over))
        return one

    for label, change in (("changed_track_codec", dict(mime="audio/red")),
                          ("track_repair_ssrc", dict(repair=99))):
        receipt = {"engines": {"rust": engine(twin), "go": engine(mutated(**change)),
                               "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
        compare(receipt)
        results[label + "_reads_as_diff_after_normalising"] = (
            receipt["parity"]["leg0/tracks"] == "DIFF"
            and receipt["parity"]["leg1/tracks"] == "same"
            and receipt["status"] == "PASS_WITH_DIFF")

    # The other half: a difference that is only the per-session identity a fresh WHIP offer
    # invents (its own msid and SSRCs) and the arrival order of two tracks must read equal,
    # because those are what made the un-normalised matrix useless.
    def two_tracks(*participants):
        one = copy.deepcopy(twin)
        one[1]["tracks"] = {"participants:r": Engine.listing(
            Fake({"participants": list(participants)}), "RoomService", "ListParticipants", {},
            "participants", deep=norm_participants)}
        return one

    base_two = two_tracks(publisher("PA_cccc", ssrc=21),
                          publisher("PA_dddd", ssrc=22, kind="VIDEO"))
    # Deliberately the opposite arrival order: pinned Go dispatches each track in its own
    # goroutine (`peerconnection.go:1417`), so a fresh session can report the video first.
    other_two = two_tracks(publisher("PA_ffff", cid="msid-8", ssrc=9002, kind="VIDEO"),
                           publisher("PA_eeee", cid="msid-9", ssrc=9001))
    receipt = {"engines": {"rust": engine(base_two), "go": engine(other_two),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["fresh_session_identity_is_not_a_difference"] = (
        receipt["parity"]["leg1/tracks"] == "same" and receipt["status"] == "PASS")

    # ... but the identity normaliser must not swallow a track that really is absent: the room
    # holds one publisher instead of two, so both the count and the multiset must move.
    lost = two_tracks(publisher("PA_gggg", ssrc=31))
    receipt = {"engines": {"rust": engine(base_two), "go": engine(lost),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["missing_track_row_is_a_difference"] = (
        receipt["parity"]["leg1/tracks"] == "DIFF"
        and receipt["status"] == "PASS_WITH_DIFF"
        and receipt["engines"]["go"]["legs"][1]["tracks"][key]["count"] == 1
        and receipt["engines"]["rust"]["legs"][1]["tracks"][key]["count"] == 2)

    import copy
    silent_hold = copy.deepcopy(twin)
    silent_hold[HELD]["mid"]["all"]["count"] = 0
    silent_hold[HELD]["mid"]["all"]["items"] = []
    receipt = {"engines": {"rust": engine(silent_hold), "go": engine(silent_hold),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["empty_active_window_is_not_pass"] = (
        receipt["status"] != "PASS" and not receipt["vacuity"]["active_window_observed"])

    import copy
    silent_rec = copy.deepcopy(twin)
    quiet = silent_rec[REC]["detail"]
    quiet["recorder_series"] = [["before", 200, 0, 0, False]] + [
        ["t+%g" % off, 200, 0, 0, False] for off in RECORDER_OFFSETS] + [["after", 200, 0, 0, False]]
    quiet["recorder_converged"] = quiet["recorder_series"][len(RECORDER_OFFSETS)]
    quiet["recorder_during"] = []
    receipt = {"engines": {"rust": engine(silent_rec), "go": engine(silent_rec),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    # Equal on both engines, so the parity matrix is all-green; only the vacuity gate can catch
    # a recorder leg that never saw a recorder.
    results["empty_recorder_window_is_not_pass"] = (
        receipt["status"] != "PASS" and not receipt["vacuity"]["recorder_window_observed"])

    import copy
    late_converged = copy.deepcopy(twin)
    late_converged[REC]["detail"]["recorder_converged"] = ["t+12", 200, 0, 0, True]
    receipt = {"engines": {"rust": engine(twin), "go": engine(late_converged),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["recorder_converged_reads_as_diff"] = (
        receipt["parity"]["recorder-active-recording/recorder_converged"] == "DIFF"
        and receipt["status"] == "PASS_WITH_DIFF")

    # The one exemption in the matrix must stay narrow and visible: a named pair reads `excluded`
    # and is filed with the columns graded in its place, while every neighbouring difference in the
    # same leg, in another leg, and a stale entry that stops being exercised all still block PASS.
    import copy
    staggered = copy.deepcopy(twin)
    staggered[REC]["api"] = ['{"num_publishers":1}']
    receipt = {"engines": {"rust": engine(twin), "go": engine(staggered),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    exempt = next(e for e in receipt["non_comparable"]
                  if e["pair"] == "recorder-active-recording/api")
    results["named_exemption_is_allowed_and_filed"] = (
        receipt["parity"]["recorder-active-recording/api"] == "excluded"
        and receipt["status"] == "PASS"
        and receipt["excluded_pairs"] == ["recorder-active-recording/api"]
        and exempt["needed"] and exempt["compared"]
        and "recorder-active-recording/recorder_converged" in exempt["graded_instead"])

    import copy
    same_leg = copy.deepcopy(twin)
    same_leg[REC]["entered"] = {"room_composite": ['{"a":9}']}
    receipt = {"engines": {"rust": engine(twin), "go": engine(same_leg),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["exemption_covers_one_column_only"] = (
        receipt["parity"]["recorder-active-recording/entered"] == "DIFF"
        and receipt["status"] == "PASS_WITH_DIFF")

    import copy
    other_leg = copy.deepcopy(twin)
    other_leg[0]["api"] = ['{"num_publishers":1}']
    receipt = {"engines": {"rust": engine(twin), "go": engine(other_leg),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["unnamed_api_difference_is_a_diff"] = (
        receipt["parity"]["leg0/api"] == "DIFF" and receipt["status"] == "PASS_WITH_DIFF")

    NON_COMPARABLE[("recorder-never-ran", "api")] = "temporary guard entry"
    try:
        receipt = {"engines": {"rust": engine(twin), "go": engine(twin),
                               "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
        compare(receipt)
        results["unexercised_exemption_is_not_pass"] = (
            receipt["status"] != "PASS"
            and receipt["uncompared_exemptions"] == ["recorder-never-ran/api"])
    finally:
        del NON_COMPARABLE[("recorder-never-ran", "api")]

    import copy
    missed = copy.deepcopy(twin)
    for one in missed:
        one["delta"] = {"room_composite": 4}
    receipt = {"engines": {"rust": engine(missed), "go": engine(missed)}}
    compare(receipt)
    results["missed_expectation_fails"] = (
        not receipt["expectations_met"] and receipt["status"] == "FAIL")

    receipt = {"engines": {"rust": engine(), "go": engine()}}
    compare(receipt)
    results["empty_run_is_not_pass"] = receipt["status"] == "FAIL"

    receipt = {"engines": {"rust": engine(twin), "go": engine()}}
    compare(receipt)
    results["missing_leg_set_is_not_pass"] = receipt["status"] == "FAIL"

    receipt = {"engines": {"rust": engine(twin), "go": engine(twin),
                           "rust-no-worker": engine(pair),
                           "go-no-worker": engine(pair + [row(leg="nw-extra")])}}
    compare(receipt)
    results["absent_leg_name_is_not_pass"] = receipt["status"] == "FAIL"
    # A declared divergence is allowed, counted, and nothing else: it names one engine and one leg,
    # it accounts only for whole extra launches of the declared kinds, and only for the columns it
    # lists. A leg that now agrees, a difference on the other side, a row shape the oracle never
    # reports, a count beyond the declaration and a column it never named are each rejected.
    import copy

    def synthetic_divergence(**over):
        """A declaration shaped exactly like a committed one, for a leg these fixtures do have."""
        decl = {"delta": {"room_composite": 2}, "extra": {"room_composite": 1},
                "columns": ("entered", "io_create", "listings", "list_by_id",
                            "webhook_per_egress", "webhook_counts"),
                "reason": "synthetic guard entry", "follow_up": "SPEC-0077 selftest"}
        return {**decl, **over}

    def diverged(one, decl=None, new_shape=False, late=False):
        """Apply `decl` to leg0: extra rows duplicating shapes both sides already report."""
        decl = decl or synthetic_divergence()
        n = sum(decl["extra"].values())
        leg0 = one[0]
        for field in ("io_create", "list_by_id", "webhook_per_egress", "webhook_counts"):
            leg0[field] = leg0[field] + leg0[field][:1] * n
        for kind, count in decl["extra"].items():
            rows = leg0["entered"].setdefault(kind, ['{"kind": "%s"}' % kind])
            rows.extend([rows[0]] * count)
        for listing in leg0["listings"].values():
            listing["items"] = listing["items"] + listing["items"][:1] * n
            listing["count"] = (listing["count"] or 0) + n
        for kind, value in decl["delta"].items():
            leg0["delta"][kind] = value
        leg0["expect_self"] = dict(leg0["delta"])
        if new_shape:
            leg0["io_create"] = leg0["io_create"] + ['{"kind": "participant", "extra": true}']
        if late:
            # One launch more than declared, and a `delta` that no longer matches the entry.
            for field in ("io_create", "list_by_id", "webhook_per_egress", "webhook_counts"):
                leg0[field] = leg0[field] + leg0[field][:1]
            leg0["entered"]["room_composite"] = leg0["entered"]["room_composite"] + [
                leg0["entered"]["room_composite"][0]]
            leg0["delta"]["room_composite"] = 3
            leg0["expect_self"]["room_composite"] = 3
            for listing in leg0["listings"].values():
                listing["items"] = listing["items"] + listing["items"][-2:-1]
                listing["count"] = (listing["count"] or 0) + 1
        return one

    def twin_receipt(rust_legs, go_legs=None):
        return {"engines": {"rust": engine(rust_legs), "go": engine(go_legs or twin),
                            "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}

    real = dict(DIVERGENCE)
    try:
        DIVERGENCE.clear()
        DIVERGENCE[("rust", "leg0")] = synthetic_divergence()
        receipt = twin_receipt(diverged(copy.deepcopy(twin)))
        compare(receipt)
        filed = receipt["declared_divergences"][0]
        results["declared_divergence_is_allowed_and_filed"] = (
            receipt["parity"]["leg0/delta"] == "divergent"
            and receipt["parity"]["leg0/listings"] == "divergent"
            and receipt["parity"]["leg0/entered"] == "divergent"
            and receipt["parity"]["leg1/delta"] == "same"
            and receipt["diffs"] == [] and receipt["stale_divergences"] == []
            and receipt["status"] == "PASS_WITH_DIFF"
            and filed["exercised"] and filed["engine"] == "rust"
            and filed["follow_up"] == "SPEC-0077 selftest"
            and "leg0/io_create" in filed["columns"])

        receipt = twin_receipt(copy.deepcopy(twin), diverged(copy.deepcopy(twin)))
        compare(receipt)
        results["divergence_direction_is_checked"] = (
            receipt["parity"]["leg0/delta"] == "DIFF"
            and "leg0/listings" in receipt["divergence_shape_mismatch"]
            and receipt["status"] == "FAIL")

        receipt = twin_receipt(copy.deepcopy(twin))
        compare(receipt)
        results["stale_divergence_is_not_pass"] = (
            receipt["status"] == "FAIL" and receipt["stale_divergences"] == ["rust:leg0"]
            and receipt["declared_divergences"][0]["compared"]
            and not receipt["declared_divergences"][0]["exercised"])

        receipt = twin_receipt(diverged(copy.deepcopy(twin), new_shape=True))
        compare(receipt)
        results["unexplained_rows_in_a_divergent_leg_are_diff"] = (
            receipt["parity"]["leg0/io_create"] == "DIFF"
            and receipt["parity"]["leg0/delta"] == "divergent"
            and receipt["divergence_shape_mismatch"] == ["leg0/io_create"]
            and receipt["status"] == "FAIL")

        receipt = twin_receipt(diverged(copy.deepcopy(twin), late=True))
        compare(receipt)
        results["extra_beyond_the_declaration_is_diff"] = (
            receipt["parity"]["leg0/delta"] == "DIFF"
            and receipt["parity"]["leg0/entered"] == "DIFF"
            and receipt["parity"]["leg0/listings"] == "DIFF"
            and receipt["status"] == "FAIL")

        receipt = twin_receipt(diverged(copy.deepcopy(twin)))
        # A different published codec, not a different sid: `norm` rewrites PA_/TR_ ids, so only a
        # graded figure can make this column disagree.
        receipt["engines"]["rust"]["legs"][0]["tracks"] = participants(
            publisher("PA_hhhh", mime="audio/red"))
        compare(receipt)
        results["undeclared_column_in_a_divergent_leg_is_diff"] = (
            receipt["parity"]["leg0/tracks"] == "DIFF"
            and receipt["parity"]["leg0/delta"] == "divergent"
            and receipt["divergence_shape_mismatch"] == []
            and receipt["status"] == "PASS_WITH_DIFF")

        narrow = twin_receipt(diverged(copy.deepcopy(twin)))
        compare(narrow)
        saved = DIVERGENCE[("rust", "leg0")]
        DIVERGENCE[("rust", "leg0")] = synthetic_divergence(columns=("entered",))
        receipt = twin_receipt(diverged(copy.deepcopy(twin)))
        compare(receipt)
        results["divergence_covers_named_columns_only"] = (
            narrow["parity"]["leg0/listings"] == "divergent"
            and receipt["parity"]["leg0/entered"] == "divergent"
            and receipt["parity"]["leg0/delta"] == "divergent"
            and receipt["parity"]["leg0/listings"] == "DIFF"
            and receipt["divergence_shape_mismatch"] == []
            and receipt["diffs"] == ["leg0/io_create", "leg0/list_by_id", "leg0/listings",
                                     "leg0/webhook_counts", "leg0/webhook_per_egress"]
            and receipt["status"] == "PASS_WITH_DIFF")
        DIVERGENCE[("rust", "leg0")] = saved
    finally:
        DIVERGENCE.clear()
        DIVERGENCE.update(real)

    # The committed entries are the ones a filed receipt leans on, so their own shape is checked:
    # `extra` must be exactly what `delta` adds over the oracle's expectation, every column must be
    # a graded field whose difference can only be a count of launches, and no column that grades a
    # per-session figure may be swept up.
    count_columns = {"entered", "io_create", "io_update", "listings", "list_by_id",
                     "webhook_per_egress", "webhook_counts"}
    results["declarations_are_well_formed"] = bool(DIVERGENCE) and all(
        set(decl["columns"]) <= count_columns
        and set(decl["extra"]) <= {"room_composite", "participant", "track"}
        and set(decl["delta"]) == set(decl["extra"])
        and all(decl["delta"][k] > decl["extra"][k] > 0 for k in decl["extra"])
        # Every kind must start from the same oracle count, which is the leg's own expectation.
        and len({decl["delta"][k] - decl["extra"][k] for k in decl["extra"]}) == 1
        and decl.get("reason") and decl.get("follow_up")
        for decl in DIVERGENCE.values())
    return results


if __name__ == "__main__":
    raise SystemExit(main())
