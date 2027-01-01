#!/usr/bin/env python3
"""Compare real Ingress Twirp responses with a missing store or missing state key."""
import argparse
import base64
import hashlib
import hmac
import json
import os
import signal
import socket
import subprocess
import time
from pathlib import Path

EXPECTED_BODY = b'{"code":"internal","msg":"ingress not connected (redis required)"}'
METHODS = ("UpdateIngress", "DeleteIngress")


def sha(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def compact(value):
    return json.dumps(value, separators=(",", ":")).encode()


def token():
    def encode(value):
        return base64.urlsafe_b64encode(compact(value)).rstrip(b"=")
    data = encode({"alg": "HS256", "typ": "JWT"}) + b"." + encode({
        "iss": "devkey", "sub": "owned-ingress-panic-fixture", "exp": int(time.time()) + 900,
        "video": {"ingressAdmin": True},
    })
    return data + b"." + base64.urlsafe_b64encode(
        hmac.digest(b"owned-ingress-fixture-secret-0123456789", data, "sha256")
    ).rstrip(b"=")


def request(method=None, auth=None, ingress_id="IN_owned_no_store"):
    if method is None:
        return b"GET / HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"
    path = "/twirp/livekit.Ingress/" + method
    body = compact({"ingressId": ingress_id})
    parts = [f"POST {path} HTTP/1.1", "Host: 127.0.0.1",
             "Content-Type: application/json", f"Content-Length: {len(body)}"]
    if auth is not None:
        parts.append("Authorization: Bearer " + auth.decode())
    return "\r\n".join(parts).encode() + b"\r\n\r\n" + body


class Wire:
    def __init__(self, sock):
        self.sock = sock
        self.buf = b""

    def fill(self):
        chunk = self.sock.recv(4096)
        if not chunk:
            raise EOFError("HTTP response ended before boundary")
        self.buf += chunk
        assert len(self.buf) <= 65536

    def until(self, delimiter):
        while delimiter not in self.buf:
            self.fill()
        value, self.buf = self.buf.split(delimiter, 1)
        return value

    def length(self, length):
        assert 0 <= length <= 65536
        while len(self.buf) < length:
            self.fill()
        value, self.buf = self.buf[:length], self.buf[length:]
        return value

    def response(self):
        head = self.until(b"\r\n\r\n").split(b"\r\n")
        assert head[0].startswith(b"HTTP/1.1 "), head[0]
        status = int(head[0].split(b" ")[1])
        headers = {}
        for row in head[1:]:
            name, value = row.split(b":", 1)
            headers.setdefault(name.decode().lower(), []).append(value.decode().strip())
        if "content-length" in headers:
            assert len(headers["content-length"]) == 1
            body = self.length(int(headers["content-length"][0]))
        elif headers.get("transfer-encoding") == ["chunked"]:
            body = bytearray()
            while True:
                count = int(self.until(b"\r\n").split(b";", 1)[0], 16)
                if count == 0:
                    while self.until(b"\r\n"):
                        pass
                    break
                body.extend(self.length(count))
                assert self.length(2) == b"\r\n"
                assert len(body) <= 65536
            body = bytes(body)
        else:
            raise AssertionError("no explicit HTTP body framing")
        return status, headers, body


def verify_listener(process, port, protocol="TCP"):
    args = ["lsof", "-nP", "-t", f"-i{protocol}:{port}"]
    if protocol == "TCP":
        args.append("-sTCP:LISTEN")
    pids = subprocess.check_output(args, text=True, timeout=5).split()
    assert process.poll() is None and set(pids) == {str(process.pid)}, (port, pids)


def seed(redis, method, ingress_id):
    # IngressInfo fields from livekit_ingress.proto. Write the durable record
    # and its indexes only, exactly as after losing the separate state key.
    def field(tag, value):
        data = value.encode()
        assert len(data) < 128
        return bytes([tag * 8 + 2, len(data)]) + data

    update = method == "UpdateIngress"
    stream_key = "SK_" + ingress_id
    info = field(1, ingress_id) + field(8, "room-f6") + field(9, "participant")
    if update:
        info += field(3, stream_key) + field(4, "https://host/whip") + bytes([40, 1, 88, 1])
        assert redis("HSET", "{ingress}_stream_key", stream_key, ingress_id) == "1"
    else:
        info += field(4, "https://host/live.m3u8") + bytes([40, 2])
    assert redis("-x", "HSET", "ingress", ingress_id, data=info) == "1"
    assert redis("SADD", "room_{ingress}:room-f6", ingress_id) == "1"
    assert redis("EXISTS", "{ingress}_state:" + ingress_id) == "0"


def reserve(kind):
    sock = socket.socket(socket.AF_INET, kind)
    sock.bind(("127.0.0.1", 0))
    return sock


def assert_free(port, kind):
    with socket.socket(socket.AF_INET, kind) as sock:
        if kind == socket.SOCK_STREAM:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", port))


def case(binary, label, output, broker=None):
    tcp = [reserve(socket.SOCK_STREAM) for _ in range(2)]
    udp = reserve(socket.SOCK_DGRAM)
    port, rtc_tcp, rtc_udp = [sock.getsockname()[1] for sock in [*tcp, udp]]
    for sock in [*tcp, udp]:
        sock.close()
    config = output / (label + ".json")
    config.write_bytes(compact({
        "port": port, "bind_addresses": ["127.0.0.1"],
        "keys": {"devkey": "owned-ingress-fixture-secret-0123456789"},
        "rtc": {"tcp_port": rtc_tcp, "udp_port": rtc_udp, "node_ip": "127.0.0.1",
                "use_external_ip": False, "enable_loopback_candidate": True,
                "ips": {"includes": ["127.0.0.1/32"]}},
        "turn": {"enabled": False}, "logging": {"level": "info"},
    }))
    if broker:
        process, redis_port = broker
        settings = json.loads(config.read_bytes())
        settings["redis"] = {"address": f"127.0.0.1:{redis_port}"}
        config.write_bytes(compact(settings))

        def redis(*args, data=None):
            verify_listener(process, redis_port)
            return subprocess.check_output(
                ["redis-cli", "-h", "127.0.0.1", "-p", str(redis_port), "--raw", *args],
                input=data, timeout=5,
            ).decode().strip()

    env = {k: v for k, v in os.environ.items() if not k.startswith("LIVEKIT_")
           and k not in ("REDIS_HOST", "REDIS_PASSWORD")}
    result = {"server": label, "binary": str(binary), "binary_sha256": sha(binary),
              "config_sha256": sha(config), "cases": [], "status": "RUNNING"}
    log = (output / (label + ".log")).open("wb")
    proc = None
    def connect():
        return socket.create_connection(("127.0.0.1", port), timeout=4)
    def health():
        with connect() as sock:
            sock.sendall(request())
            return Wire(sock).response()[0] == 200
    try:
        proc = subprocess.Popen([str(binary), "--config", str(config)], env=env,
                                stdout=log, stderr=subprocess.STDOUT)
        result["owned_pid"] = proc.pid
        deadline = time.monotonic() + 20
        while True:
            assert proc.poll() is None, "owned server exited during startup"
            try:
                if health():
                    break
            except (OSError, EOFError):
                pass
            assert time.monotonic() < deadline, "owned health deadline"
            time.sleep(.1)

        # Go starts its listener before publishing running=true after 100ms.
        # Do not signal Stop during that startup window.
        time.sleep(.25)
        verify_listener(proc, port)
        verify_listener(proc, rtc_tcp)
        verify_listener(proc, rtc_udp, "UDP")
        result["ports"] = [port, rtc_tcp, rtc_udp]
        if broker:
            result["redis_pid"] = process.pid
            result["redis_port"] = redis_port
        auth = token()
        with connect() as sock:
            wire = Wire(sock)
            sock.sendall(request("UpdateIngress"))
            unauthenticated = wire.response()[0]
            assert unauthenticated == 401, unauthenticated
            sock.sendall(request())
            assert wire.response()[0] == 200, "ordinary failure must allow reuse"
        result["ordinary_error_reused"] = True
        for method in METHODS:
            for followup in ("sequential", "pipelined"):
                ingress_id = f"IN_{method}_{followup}"
                if broker:
                    seed(redis, method, ingress_id)
                with connect() as sock:
                    wire = Wire(sock)
                    sock.sendall(request())
                    assert wire.response()[0] == 200
                    sock.sendall(request(method, auth, ingress_id) + (request() if followup == "pipelined" else b""))
                    status, headers, body = wire.response()
                    row = {"method": method, "followup": followup, "status": status,
                           "connection_headers": headers.get("connection", []),
                           "content_type": headers.get("content-type", []),
                           "body": body.decode(), "content_length": headers.get("content-length", [])}
                    result["cases"].append(row)
                    assert headers.get("content-type") == ["application/json"], row
                    assert not row["connection_headers"], row
                    if broker:
                        assert status == 200, row
                        info = json.loads(body)
                        assert info["ingress_id"] == ingress_id and info["room_name"] == "room-f6"
                        assert info["state"]["status"] == "ENDPOINT_INACTIVE", info
                        assert redis("EXISTS", "{ingress}_state:" + ingress_id) == "0"
                        present = "1" if method == "UpdateIngress" else "0"
                        assert redis("HEXISTS", "ingress", ingress_id) == present
                        assert redis("SISMEMBER", "room_{ingress}:room-f6", ingress_id) == present
                        if method == "UpdateIngress":
                            assert redis("HGET", "{ingress}_stream_key", "SK_" + ingress_id) == ingress_id
                    else:
                        assert status == 500 and body == EXPECTED_BODY, row
                        assert headers.get("content-length") == [str(len(EXPECTED_BODY))], row
                    if followup == "sequential":
                        sock.sendall(request())
                    assert wire.response()[0] == 200, row
                    row["reused"] = True
                    assert health()
        result["status"] = "PASS"
    except Exception as exc:
        result["status"] = "FAIL"
        result["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        if proc is not None:
            if proc.poll() is None:
                proc.send_signal(signal.SIGINT)
            try:
                result["server_exit"] = proc.wait(timeout=45)
            except subprocess.TimeoutExpired:
                proc.kill()
                result["server_exit"] = proc.wait()
                result["forced"] = True
            if result["server_exit"] != 0:
                result["status"] = "FAIL"
        log.close()
        try:
            for owned in (port, rtc_tcp):
                assert_free(owned, socket.SOCK_STREAM)
            assert_free(rtc_udp, socket.SOCK_DGRAM)
            result["ports_released"] = True
        except OSError as exc:
            result["status"] = "FAIL"
            result["release_error"] = str(exc)
        result["binary_identity_stable"] = result["binary_sha256"] == sha(binary)
        if not result["binary_identity_stable"]:
            result["status"] = "FAIL"
    return result


def main():
    if not __debug__:
        raise RuntimeError("assertions must be enabled")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--go", type=Path, required=True)
    parser.add_argument("--rust", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(mode=0o700, parents=True, exist_ok=False)
    cases = []
    for label, path in [("go", args.go), ("rust", args.rust)]:
        binary = path.resolve(strict=True)
        cases.append(case(binary, label, args.output))
        with reserve(socket.SOCK_STREAM) as sock:
            port = sock.getsockname()[1]
        with (args.output / (label + "-redis.log")).open("wb") as log:
            broker = subprocess.Popen([
                "redis-server", "--bind", "127.0.0.1", "--port", str(port),
                "--save", "", "--appendonly", "no", "--dir", str(args.output.resolve()),
            ], stdout=log, stderr=subprocess.STDOUT)
            try:
                for _ in range(100):
                    assert broker.poll() is None
                    try:
                        with socket.create_connection(("127.0.0.1", port), timeout=.1):
                            break
                    except OSError:
                        time.sleep(.05)
                verify_listener(broker, port)
                cases.append(case(binary, label + "-state", args.output, (broker, port)))
            finally:
                broker.terminate()
                broker.wait(timeout=10)
    # Compare complete response objects, including optional and default fields.
    # The two implementations can serialize JSON object members in different orders.
    for go, rust in zip(cases[:2], cases[2:]):
        if go["status"] == rust["status"] == "PASS":
            assert len(go["cases"]) == len(rust["cases"]) == 4
            for a, b in zip(go["cases"], rust["cases"]):
                for key in ("method", "followup", "status", "content_type", "reused"):
                    if a[key] != b[key]:
                        rust["error"] = f"{a['method']} differs in {key}"
                        rust["status"] = "FAIL"
                if json.loads(a["body"]) != json.loads(b["body"]):
                    rust["error"] = f"{a['method']} body differs"
                    rust["status"] = "FAIL"
    result = {"cases": cases, "script_sha256": sha(Path(__file__)),
              "status": "PASS" if all(row["status"] == "PASS" for row in cases) else "FAIL"}
    (args.output / "execution.json").write_text(json.dumps(result, indent=2) + "\n")
    return result["status"] != "PASS"


if __name__ == "__main__":
    raise SystemExit(main())
