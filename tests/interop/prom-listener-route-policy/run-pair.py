#!/usr/bin/env python3
"""C368-p: the dedicated Prometheus listener answers every path and every method.

The pinned baseline mounts its exposition handler as the *whole* server:
`pkg/service/server.go:153-168` builds `promHandler := promhttp.Handler()` (`:154`), optionally wraps
it in the negroni BasicAuth stack (`:156-159`), and hands it to `&http.Server{Handler: promHandler}`
(`:165-167`). There is no `http.ServeMux` on that listener, so no path is unroutable and no method is
refused — the only thing that can answer is the handler itself (and, for the `OPTIONS *` form,
`net/http` before it: `serverHandler.ServeHTTP` substitutes `globalOptionsHandler` when
`RequestURI == "*"`, and that handler sets only `Content-Length: 0` and writes no status, so it 200s
with an empty body — and it runs *before* the auth wrapper, which is why the protected listener
answers `OPTIONS *` with 200 rather than 401).

Before this round the candidate had `.route("/metrics", get(metrics))` and no fallback, i.e. exactly
one routable method/path pair. That is a migration-breaking difference: a scrape config with
`metrics_path: /`, a proxy that forwards its own prefix, or an uptime probe that issues HEAD all get
404/405 from Rust where the Go node returns the exposition.

This script boots each engine on identical config bytes with `prometheus.port` set — once with no
credentials, once with the `prometheus.username`/`password` pair — and replays the sealed
48-case route/method matrix (`evidence/2026-10-28/metrics-listener-source96-actual/cases.json`,
refused unless it hashes to the filed digest) against the *metrics* port with a raw HTTP/1.1 client.
Raw rather than urllib because the matrix declares methods no Python client will emit (`OWNED`) or
will treat as a tunnel (`CONNECT`), and because the `OPTIONS *` request-target has to go out
byte-exact.

Axes are graded separately, and a case's *scope* decides which of its fields count. The 48 sealed ids
divide 20/28:
  * routing scope — the `path-*`, `method-*`, `unauthorized-*` and `options-star*` ids. Graded on the
    route-policy axes: status, whether a body came back at all, the `WWW-Authenticate` challenge,
    `Allow`, and whether the connection yielded a response line.
  * negotiation scope — the `accept-*`, `encoding-*`, `query-*`, `head-gzip` and `accept-repeated`
    ids. Measured and filed, not graded: the baseline negotiates classic 0.0.4 / OpenMetrics /
    protobuf from Accept, gzip from Accept-Encoding, and filters series on `name[]`, while the
    candidate always answers OpenMetrics 1.0.0 uncompressed with no filter. Filed as counts.

Two buckets come out of the routing axes rather than into them. `Content-Length` vs the body actually
read is left on the representation side because it is encoder framing, not routing: the baseline's
exposition writer is unbuffered, so its HTTP/1 encoder frames the body chunked with no
`Content-Length`, while the candidate returns a sized body and frames it with one. And the `body_read`
of `method-connect` is filed under `framing_open_cases` — see FRAMING_AXES, which records the single
case/axis pair that the HTTP/1 codec rather than the routing table decides, with the reason.

Usage:
    python3 tests/interop/prom-listener-route-policy/run-pair.py \
        --official /path/to/livekit-server --rust target/release/livecloud --output /tmp/out \
        [--redis-mode {isolated,shared}]

The Redis topology is a measurement axis rather than a fixed precondition: `--redis-mode isolated`
(default) gives each of the four engine legs its own owned broker, `shared` runs all four against one
instance that stays up for the whole pair. Each leg's port, pid and connection counts land in
`PAIR.json` (`redis_mode`, `shared_redis`, and `legs.<side>.redis.<profile>`).
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import importlib.util
import json
import re
import signal
import socket
import subprocess
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
PAIR = HERE.parent / "room-create-contract"
_spec = importlib.util.spec_from_file_location("paired_base", PAIR / "run-paired.py")
base = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(base)
_sweep_spec = importlib.util.spec_from_file_location("sweep_base", PAIR / "sweep-public-api.py")
sp = importlib.util.module_from_spec(_sweep_spec)
_sweep_spec.loader.exec_module(sp)

# evidence/2026-10-28/metrics-listener-source96-actual/receipt.json records this digest for the
# unchanged case matrix; a drifted fixture would silently change what "parity" is being graded on.
CASES_SHA256 = "728dbb1bd59f92a04aa03023633197a3df5c75bca58656ba59f2be4fa37dd366"
REPO = HERE.parents[2]
CASES_DEFAULT = (REPO.parent / "livekit-docs" / "server" / "evidence"
                 / "2026-10-28" / "metrics-listener-source96-actual" / "cases.json")
PROM_USER = "owned-prom-user"
PROM_PASS = "owned-prom-pass!"
# The sealed oracle ran its own fixture registry, so its body lengths are not this node's; these
# are the fields that speak about routing rather than about exposition formatting.
# The 20 ids whose answer is decided by routing and auth rather than by content negotiation, i.e. the
# ones this round grades. Derived from the sealed fixture's own id prefixes, and asserted against it
# in main() so a drifted matrix cannot quietly move a case across the scope line.
ROUTING_IDS = (
    "path-canonical", "path-root", "path-unknown", "path-trailing-slash", "path-double-slash",
    "path-dot-segments", "method-head", "method-post", "method-put", "method-patch",
    "method-delete", "method-options", "method-trace", "method-connect", "method-owned",
    "unauthorized-root", "unauthorized-unknown", "unauthorized-head", "options-star",
    "options-star-valid",
)
ROUTE_AXES = ("status", "body_read", "www_authenticate", "allow", "handshake")
REPRESENTATION_AXES = ("content_type", "content_length_matches_body", "content_encoding",
                       "body_length", "body_sha256", "has_help", "has_openmetrics_eof")
# Route axes whose difference is decided by the HTTP/1 codec rather than by any routing decision, and
# which therefore stay on the open side of this round's verdict instead of moving into it. One entry,
# with a mechanism that is checked rather than assumed: hyper's encoder refuses a body on a 2xx
# CONNECT (`hyper-1.13.1/src/proto/h1/role.rs:1304` "Status 2xx to a CONNECT cannot have a body",
# `:541`/`:551` pick the no-body encoder), while Go's writes the exposition anyway. The candidate's
# handler *is* reached on that case — it returns the baseline's 200 and its own exposition
# `Content-Type`, which a routing refusal could not produce — so the residual is framing, and it is
# filed under `framing_open_cases` with both sides' values rather than dropped.
FRAMING_AXES = {("method-connect", "body_read")}


HEADERS_WANTED = ("content-type", "content-encoding", "www-authenticate", "allow",
                  "content-length", "vary", "connection")


def reserve() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def prom_listening(port: int, budget: float = 1.0) -> bool:
    """Readiness for this listener must not depend on the thing being measured.

    `base.http_ready` asks for `GET /` and wants a 200, which is exactly the route policy under
    audit: waiting on it here would make the pre-fix candidate look like a node that never started
    rather than a node that answers 404. So the API port carries the "the engine is up" signal and a
    bare connect carries "the metrics listener is bound".
    """
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=budget):
            return True
    except OSError:
        return False


def raw_request(port: int, method: str, target: str, headers: list[tuple[str, str]],
                budget: float = 6.0) -> dict:
    """One request, one connection, read to EOF; nothing is re-tried or normalised away."""
    line = f"{method} {target} HTTP/1.1\r\n".encode()
    out = [line, f"Host: 127.0.0.1:{port}\r\n".encode(), b"Connection: close\r\n"]
    out += [f"{k}: {v}\r\n".encode() for k, v in headers]
    out.append(b"\r\n")
    try:
        conn = socket.create_connection(("127.0.0.1", port), timeout=budget)
    except OSError as e:
        return {"handshake": f"connect:{type(e).__name__}"}
    conn.settimeout(budget)
    chunks: list[bytes] = []
    err = None
    try:
        conn.sendall(b"".join(out))
        while True:
            try:
                part = conn.recv(65536)
            except socket.timeout:
                err = "read-timeout"
                break
            if not part:
                break
            chunks.append(part)
            if sum(len(c) for c in chunks) > 1 << 20:
                err = "body-over-1MiB"
                break
    except OSError as e:
        err = f"socket:{type(e).__name__}"
    finally:
        conn.close()
    raw = b"".join(chunks)
    head, _, body = raw.partition(b"\r\n\r\n")
    if not head:
        return {"handshake": err or "closed-without-response"}
    rows = head.decode("latin-1").split("\r\n")
    status = None
    m = re.match(r"HTTP/\d(?:\.\d)? (\d{3})", rows[0])
    if m:
        status = int(m.group(1))
    got: dict[str, str] = {}
    for row in rows[1:]:
        k, _, v = row.partition(":")
        if _ and k.lower() in HEADERS_WANTED:
            key = k.lower()
            got[key] = f"{got[key]},{v.strip()}" if key in got else v.strip()
    declared = got.get("content-length")
    return {"handshake": err or "ok", "status": status, "headers": got,
            "body_length": len(body), "body_sha256": hashlib.sha256(body).hexdigest(),
            "body_read": len(body) > 0,
            "content_length_matches_body": (declared is not None and declared.isdigit()
                                            and int(declared) == len(body)),
            "content_type": got.get("content-type", ""),
            "content_encoding": got.get("content-encoding", ""),
            "www_authenticate": got.get("www-authenticate", ""),
            "allow": got.get("allow", ""),
            "has_help": b"# HELP" in body,
            "has_openmetrics_eof": body.endswith(b"# EOF\n")}


class RedisProbe:
    """One held-open inline-protocol connection, used only to read INFO and to flush.

    A throwaway client per sample would move `total_connections_received` on every read and add a
    phantom slot to `connected_clients`, which are the figures the receipt is supposed to report.
    """

    def __init__(self, port: int):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=3)
        self.buf = b""

    def _pump(self):
        chunk = self.sock.recv(1 << 16)
        if not chunk:
            raise OSError("broker closed the probe connection")
        self.buf += chunk

    def _line(self) -> bytes:
        while b"\r\n" not in self.buf:
            self._pump()
        line, _, self.buf = self.buf.partition(b"\r\n")
        return line

    def command(self, *args: str) -> bytes:
        blob = f"*{len(args)}\r\n" + "".join(f"${len(a)}\r\n{a}\r\n" for a in args)
        self.sock.sendall(blob.encode())
        head = self._line()
        if not head.startswith(b"$"):
            return head
        want = int(head[1:]) + 2
        while len(self.buf) < want:
            self._pump()
        out, self.buf = self.buf[:want - 2], self.buf[want:]  # drop the payload's trailing CRLF too
        return out

    def info(self) -> dict:
        fields = {}
        for line in self.command("INFO").decode("utf-8", "replace").splitlines():
            key, sep, value = line.partition(":")
            if sep:
                fields[key.strip()] = value.strip()
        return fields

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass


class Brokers:
    """`--redis-mode`: one owned broker per engine leg, or one held for the whole pair.

    `isolated` is what this harness did before the switch existed and stays the default, so an
    unchanged command line still measures what it measured: every (side, profile) boot gets its own
    instance on its own reserved port and loses it with the leg. `shared` starts one instance before
    the first leg, points all four legs at it, leaves it up until the pair is done, and flushes it
    between legs so no leg reads records an earlier one wrote. Either way the receipt carries the port,
    the pid and the connection counts per leg, so the mode a verdict was measured in is readable from
    the artifact.
    """

    def __init__(self, binary: Path, outdir: Path, mode: str):
        self.mode = mode
        self.binary = binary
        self.outdir = outdir
        self.held: dict | None = None
        self.live: dict | None = None
        self.samples: list[dict] = []
        self.cursor = 0
        self.flushes = 0

    def _spawn(self, name: str) -> dict:
        port = reserve()
        target = self.outdir / name
        target.mkdir(mode=0o700, parents=True, exist_ok=True)
        proc, log = sp.start_broker(self.binary, port, target)
        return {"port": port, "proc": proc, "log": log, "probe": RedisProbe(port), "legs": []}

    def _stop(self, b: dict):
        b["probe"].close()
        if b["proc"].poll() is None:
            b["proc"].send_signal(signal.SIGTERM)
            try:
                b["proc"].wait(timeout=10)
            except subprocess.TimeoutExpired:
                b["proc"].kill()
                b["proc"].wait()
        b["log"].close()

    def _mark(self, label: str) -> dict:
        info = self.live["probe"].info()
        entry = {"label": label, "at": round(time.time(), 3),
                 "connected_clients": int(info["connected_clients"]),
                 "total_connections_received": int(info["total_connections_received"])}
        self.samples.append(entry)
        return entry

    def begin(self, key: str) -> None:
        if self.mode == "isolated":
            self.live = self._spawn(f"redis-{key.replace('/', '-')}")
        else:
            if self.held is None:
                self.held = self._spawn("redis-shared")
            else:
                self.held["probe"].command("FLUSHALL")
                self.flushes += 1
            self.live = self.held
        self.live["legs"].append(key)
        self.cursor = len(self.samples)
        self._mark(f"{key}:start")

    def touch(self, label: str) -> None:
        """Sample the broker while the leg is live, so `connected_clients_peak` is a real peak."""
        self._mark(label)

    def port(self) -> int:
        return self.live["port"]

    def end(self, key: str) -> dict:
        """This leg's redis audit; an isolated instance is torn down here, a shared one is not."""
        last = self._mark(f"{key}:end")
        first = self.samples[self.cursor]
        window = self.samples[self.cursor:]
        b = self.live
        audit = {"mode": self.mode, "port": b["port"], "pid": b["proc"].pid, "owned": True,
                 "leg": key, "shared_with": list(b["legs"]), "flushes_before_leg": self.flushes,
                 "config_address": f"127.0.0.1:{b['port']}",
                 "connected_clients_start": first["connected_clients"],
                 "connected_clients_end": last["connected_clients"],
                 "connected_clients_peak": max(m["connected_clients"] for m in window),
                 "connections_opened": (last["total_connections_received"]
                                        - first["total_connections_received"]),
                 "alive_at_leg_end": b["proc"].poll() is None,
                 "marks": window}
        if self.mode == "isolated":
            self._stop(b)
            self.live = None
        return audit

    def teardown(self) -> dict | None:
        if self.held is None:
            return None
        alive = self.held["proc"].poll() is None
        out = {"mode": "shared", "port": self.held["port"], "pid": self.held["proc"].pid,
               "legs": list(self.held["legs"]), "flushes": self.flushes,
               "alive_until_teardown": alive, "samples_total": len(self.samples)}
        self._stop(self.held)
        self.held = None
        self.live = None
        return out


def classify(case: dict, rec: dict, protected: bool) -> dict:
    """One response, flattened into the routing axes plus the representation fields beside it.

    Body bytes are masked for every case: the sealed oracle ran its own fixture registry while these
    nodes expose the livekit series, so equality of exposition bytes is not what this round grades
    (and the script says so instead of quietly comparing them).
    """
    row = {k: rec.get(k) for k in ROUTE_AXES}
    row.update({k: rec.get(k) for k in REPRESENTATION_AXES if k != "body_sha256"})
    row.update({"id": case["id"], "method": case["method"], "target": case["target"],
                "auth": case["auth"], "protected": protected})
    return row


def run_side(side: str, binary: Path, ports: dict, outdir: Path, cases: list[dict],
             brokers: Brokers) -> dict:
    """Boot once per credential profile; a listener's auth shape is a startup property."""
    obs = {"side": side, "binary_sha256": base.sha(binary), "profiles": {}, "configs": {},
           "redis": {}, "failures": {}}
    for profile, prom in (("open", {"port": ports["prom"]}),
                          ("auth", {"port": ports["prom"], "username": PROM_USER,
                                    "password": PROM_PASS})):
        key = f"{side}/{profile}"
        brokers.begin(key)
        broker_port = brokers.port()
        cfg = json.loads(base.build_config(ports["http"], ports["tcp"], ports["udp"],
                                           ports["debug"]))
        cfg["redis"] = {"address": f"127.0.0.1:{broker_port}"}
        cfg["prometheus"] = prom
        text = json.dumps(cfg, indent=2)
        cfg_path = outdir / f"config-{side}-{profile}.json"
        cfg_path.write_text(text)
        cfg_path.chmod(0o600)
        masked = json.loads(json.dumps(cfg))
        masked["redis"]["address"] = "127.0.0.1:0"
        obs["configs"][profile] = {
            "sha256": hashlib.sha256(text.encode()).hexdigest(),
            "sha256_redis_port_masked":
                hashlib.sha256(json.dumps(masked, indent=2, sort_keys=True).encode()).hexdigest(),
            "redis_port": broker_port, "prom_port": ports["prom"], "prometheus": prom}

        child = None
        rows = []
        try:
            env = {k: v for k, v in sp.os_environ().items()
                   if not k.startswith(("LIVEKIT_", "LIVECLOUD_"))}
            log = (outdir / f"{side}-{profile}.stdout.log").open("wb")
            elog = (outdir / f"{side}-{profile}.stderr.log").open("wb")
            child = subprocess.Popen([str(binary.resolve()), "--config", str(cfg_path)],
                                     stdin=subprocess.DEVNULL, stdout=log, stderr=elog, env=env)
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if child.poll() is not None:
                    raise AssertionError(f"{side}/{profile} exited early (code {child.returncode})")
                if base.http_ready(ports["http"]) and prom_listening(ports["prom"]):
                    brokers.touch(f"{key}:ready")
                    break
                time.sleep(0.05)
            else:
                raise AssertionError(f"{side}/{profile} 30s startup budget exhausted")
            for case in cases:
                headers = [(k, v) for k, v in case["headers"]]
                if case["auth"] == "valid":
                    blob = base64.b64encode(f"{PROM_USER}:{PROM_PASS}".encode()).decode()
                    headers.append(("Authorization", f"Basic {blob}"))
                rows.append(classify(case, raw_request(ports["prom"], case["method"],
                                                       case["target"], headers),
                                     profile == "auth"))
            brokers.touch(f"{key}:measured")
        except (AssertionError, OSError) as e:
            obs["failures"][profile] = str(e)
        finally:
            if child is not None and child.poll() is None:
                if not rows:
                    # Nothing was measured, so there is no graceful-shutdown behaviour to observe;
                    # the next leg reuses these reserved ports and must not wait on this one.
                    child.kill()
                else:
                    child.send_signal(signal.SIGINT)
                try:
                    child.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
            broker_audit = brokers.end(key)
        obs["profiles"][profile] = rows
        obs["redis"][profile] = broker_audit
    return obs


def diff_rows(go: list[dict], rust: list[dict]) -> list[dict]:
    out = []
    for g, r in zip(go, rust):
        assert g["id"] == r["id"] and g["protected"] == r["protected"]
        route = {k for k in ROUTE_AXES if g.get(k) != r.get(k)}
        framing = {k for k in route if (g["id"], k) in FRAMING_AXES}
        graded = route - framing
        rep = {k for k in REPRESENTATION_AXES if g.get(k) != r.get(k)}
        if graded or framing or rep:
            out.append({"id": g["id"], "protected": g["protected"],
                        "scope": "routing" if g["id"] in ROUTING_IDS else "negotiation",
                        "route_axes": sorted(graded), "framing_axes": sorted(framing),
                        "representation_axes": sorted(rep),
                        "go": {k: g.get(k) for k in ("status", "body_read", "content_type")},
                        "rust": {k: r.get(k) for k in ("status", "body_read", "content_type")}})
    return out



def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--official", type=Path, required=True)
    ap.add_argument("--rust", type=Path, required=True)
    ap.add_argument("--output", type=Path, required=True)
    ap.add_argument("--cases", type=Path, default=CASES_DEFAULT)
    ap.add_argument("--broker", type=Path,
                    default=Path("/opt/homebrew/opt/redis/bin/redis-server"))
    ap.add_argument("--redis-mode", choices=("isolated", "shared"), default="isolated",
                    help="isolated: a fresh owned broker per engine leg on its own reserved port "
                         "(the default, and what every filed receipt here was measured with). shared: "
                         "one owned broker held open for the whole pair, flushed between legs.")
    a = ap.parse_args()
    if base.sha(a.official) != base.GO_ORACLE_SHA256:
        raise SystemExit("pinned Go oracle identity mismatch")
    if base.sha(a.cases) != CASES_SHA256:
        raise SystemExit(f"case fixture drifted: {base.sha(a.cases)} != {CASES_SHA256}")
    cases = json.loads(a.cases.read_text())
    if len(cases) != 48:
        raise SystemExit(f"expected the complete 48-case matrix, got {len(cases)}")
    ids = {c["id"] for c in cases}
    if len(ROUTING_IDS) != 20 or set(ROUTING_IDS) - ids:
        raise SystemExit(f"routing scope no longer matches the fixture: {set(ROUTING_IDS) - ids}")
    a.output.mkdir(mode=0o700, parents=True, exist_ok=True)
    ports = {k: reserve() for k in ("http", "tcp", "udp", "debug")}
    ports["prom"] = reserve()
    legs = {}
    brokers = Brokers(a.broker, a.output, a.redis_mode)
    try:
        for side, binary in (("go", a.official), ("rust", a.rust)):
            legs[side] = run_side(side, binary, ports, a.output, cases, brokers)
    finally:
        held = brokers.teardown()
    report = {"binary_identities": {"go": legs["go"]["binary_sha256"],
                                    "rust": legs["rust"]["binary_sha256"],
                                    "oracle_pin": base.GO_ORACLE_SHA256},
              "cases_fixture": {"path": str(a.cases), "sha256": base.sha(a.cases), "n": len(cases)},
              "ports": ports, "route_axes": list(ROUTE_AXES),
              "redis_mode": a.redis_mode, "shared_redis": held,
              "representation_axes": list(REPRESENTATION_AXES), "legs": legs, "diffs": []}
    for profile in ("open", "auth"):
        d = diff_rows(legs["go"]["profiles"][profile], legs["rust"]["profiles"][profile])
        for row in d:
            row["profile"] = profile
        report["diffs"] += d
    report["scope"] = {"routing_ids": list(ROUTING_IDS), "graded_route_axes": list(ROUTE_AXES),
                       "framing_exceptions": [list(k) for k in sorted(FRAMING_AXES)],
                       "negotiation_ids": sorted(ids - set(ROUTING_IDS))}
    # The graded claim: routing-scope cases whose routing axes disagree.
    report["route_diff_cases"] = sorted({f"{d['profile']}/{d['id']}" for d in report["diffs"]
                                        if d["route_axes"] and d["scope"] == "routing"})
    # Route axes left open because the codec, not the routing table, decides them.
    report["framing_open_cases"] = sorted({f"{d['profile']}/{d['id']}" for d in report["diffs"]
                                          if d["framing_axes"]})

    # Routing axes that disagree inside the *negotiation* set, i.e. a difference a routing verdict
    # would otherwise have to explain (the `name[]` filter answers Go an empty body). Filed, graded
    # by whatever round takes up negotiation.
    report["cross_scope_route_axes"] = sorted({f"{d['profile']}/{d['id']}" for d in report["diffs"]
                                              if d["route_axes"] and d["scope"] == "negotiation"})
    report["representation_only_cases"] = sorted({f"{d['profile']}/{d['id']}"
                                                 for d in report["diffs"] if not d["route_axes"]})
    report["config_identical_bytes"] = all(
        legs["go"]["configs"][p]["sha256"] == legs["rust"]["configs"][p]["sha256"]
        for p in ("open", "auth"))
    report["config_identical_modulo_redis_port"] = all(
        legs["go"]["configs"][p]["sha256_redis_port_masked"]
        == legs["rust"]["configs"][p]["sha256_redis_port_masked"] for p in ("open", "auth"))
    (a.output / "PAIR.json").write_text(json.dumps(report, indent=2))
    print(f"cases={len(cases)} profiles=2 requests={2 * len(cases) * 2}")
    print(f"go={report['binary_identities']['go'][:12]} rust={report['binary_identities']['rust'][:12]}")
    print(f"identical config bytes per profile: {report['config_identical_bytes']} "
          f"(modulo the per-leg redis port: {report['config_identical_modulo_redis_port']})")
    print(f"redis-mode={a.redis_mode} ports=" + ",".join(
        f"{s}/{p}:{legs[s].get('redis', {}).get(p, {}).get('port', '-')} " for s in ("go", "rust")
        for p in ("open", "auth"))
        + (f"held-open-until-teardown={held['alive_until_teardown']} flushes={held['flushes']}"
           if held else ""))
    incomplete = [f"{s}/{p}" for s in ("go", "rust") for p in ("open", "auth")
                  if len(legs[s]["profiles"][p]) != len(cases)]
    if incomplete:
        # A leg that measured nothing has no diffs by construction; it must never read as alignment.
        print(f"INCOMPLETE legs, full matrix not measured: {incomplete}")
        for s in ("go", "rust"):
            for p, f in legs[s]["failures"].items():
                print(f"  {s}/{p}: {f}")
        return 2
    print(f"routing-scope cases graded: {len(ROUTING_IDS)} x 2 profiles x "
          f"{len(ROUTE_AXES)} axes")
    print(f"route-policy divergences: {len(report['route_diff_cases'])}")
    for c in report["route_diff_cases"]:
        d = next(x for x in report["diffs"] if f"{x['profile']}/{x['id']}" == c)
        print(f"  {c}: {d['route_axes']} go={d['go']} rust={d['rust']}")
    print(f"codec-framing route axes still open: {len(report['framing_open_cases'])}")
    for c in report["framing_open_cases"]:
        d = next(x for x in report["diffs"] if f"{x['profile']}/{x['id']}" == c)
        print(f"  {c}: {d['framing_axes']} go={d['go']} rust={d['rust']}")
    print(f"cross-scope route axes (negotiation cases): {len(report['cross_scope_route_axes'])}")
    for c in report["cross_scope_route_axes"]:
        d = next(x for x in report["diffs"] if f"{x['profile']}/{x['id']}" == c)
        print(f"  {c}: {d['route_axes']} go={d['go']} rust={d['rust']}")
    print(f"representation-only divergences: {len(report['representation_only_cases'])}"
          f" (content-type/framing/exposition bytes, out of scope here)")
    return 1 if report["route_diff_cases"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
