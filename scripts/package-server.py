"""Smoke-test a native release executable and package it with its notices."""
import http.client
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import time


def smoke(binary):
    subprocess.run([binary, "--version"], check=True, timeout=15)
    server = subprocess.Popen([binary, "--dev", "--bind", "127.0.0.1"])
    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if server.poll() is not None:
                raise RuntimeError("server exited during startup")
            conn = http.client.HTTPConnection("127.0.0.1", 7880, timeout=2)
            try:
                conn.request("GET", "/")
                reply = conn.getresponse()
                reply.read()
                if reply.status == 200 and server.poll() is None:
                    return
            except (OSError, http.client.HTTPException):
                pass
            finally:
                conn.close()
            time.sleep(0.2)
        raise TimeoutError("server readiness failed")
    finally:
        server.terminate()
        try:
            server.wait(timeout=10)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()
            raise


def package(target, label):
    tag = os.environ.get("GITHUB_REF_NAME", "preview") if os.getenv("GITHUB_REF_TYPE") == "tag" else "preview"
    if not re.fullmatch(r"preview|v\d+\.\d+\.\d+-alpha\.\d+", tag):
        raise ValueError(tag)
    arch = {"aarch64": "arm64", "arm64": "arm64", "amd64": "amd64", "x86_64": "amd64"}
    system = {"Linux": "linux", "Darwin": "macos", "Windows": "windows"}[platform.system()]
    if label != f"{system}-{arch[platform.machine().lower()]}":
        raise RuntimeError("incorrect native runner for " + label)
    name = "livekit-server.exe" if system == "windows" else "livekit-server"
    binary = Path(os.getenv("CARGO_TARGET_DIR", "target")) / target / "release" / name
    stem = f"livekit-rs-{tag}-{label}"
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / stem
        root.mkdir()
        shutil.copy2(binary, root / name)
        for path in ("LICENSE", "NOTICE", "README.md", "README.zh-Hans.md"):
            shutil.copy2(path, root)
        shutil.copytree("LICENSES", root / "LICENSES")
        shutil.copy2("examples/standalone.yaml", root)
        shutil.copy2(".github/alpha.md", root / "QUICKSTART.md")
        smoke(root / name)
        fmt = "zip" if system == "windows" else "gztar"
        print(shutil.make_archive(str(Path("packages") / stem), fmt, tmp, stem))


if __name__ == "__main__":
    package(*sys.argv[1:])
