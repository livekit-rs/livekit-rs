"""Compare two local LiveKit servers on macOS. Requires free ports 7880–7882."""
import hashlib
import http.client
import json
from pathlib import Path
import socket
import statistics
import subprocess
import sys
import time


def sample(binary):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 7880))
    start = time.monotonic()
    server = subprocess.Popen([binary, "--dev", "--bind", "127.0.0.1"],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        while time.monotonic() - start < 15:
            if server.poll() is not None:
                raise RuntimeError(f"{binary} exited before readiness")
            conn = http.client.HTTPConnection("127.0.0.1", 7880, timeout=1)
            try:
                conn.request("GET", "/")
                response = conn.getresponse()
                response.read()
                if response.status == 200:
                    break
            except (OSError, http.client.HTTPException):
                pass
            finally:
                conn.close()
            time.sleep(0.01)
        else:
            raise TimeoutError(binary)
        ready = time.monotonic()

        def rss():
            if server.poll() is not None:
                raise RuntimeError(f"{binary} exited during sampling")
            return int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(server.pid)]))

        initial = rss()
        time.sleep(max(0, ready + 5 - time.monotonic()))
        return {"ready_ms": round((ready - start) * 1000, 1),
                "ready_KiB": initial, "idle_5s_KiB": rss()}
    finally:
        server.terminate()
        try:
            server.wait(timeout=10)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()
            raise


def compare(rust, go):
    results = {}
    for name, path in [("Rust", rust), ("Go", go)]:
        results[name] = {"sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                         "bytes": path.stat().st_size, "runs": []}
    for i in range(10):
        pair = [("Rust", rust), ("Go", go)]
        for name, path in reversed(pair) if i % 2 else pair:
            run = sample(path)
            results[name]["runs"].append(run)
            print(name, run, file=sys.stderr, flush=True)
    for result in results.values():
        runs = result["runs"]
        result["median"] = {k: statistics.median(r[k] for r in runs) for k in runs[0]}
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    compare(*(Path(arg).resolve(strict=True) for arg in sys.argv[1:]))
