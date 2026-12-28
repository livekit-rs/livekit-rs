#!/usr/bin/env python3
"""Replay the sealed RR repair-charge corpus from the pinned Go receiver, offline.

Stages with prepare.py, builds the producer with the module cache only (no network), runs it, and
grades the produced JSONL against the committed vectors.jsonl byte for byte. Writes RUN.json in the
stage. Refuses to touch an existing stage and never writes into the reference checkout.
"""
import argparse
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from prepare import MANIFEST, require, sha256  # noqa: E402

ENV = {
    "GOTOOLCHAIN": "local", "GOWORK": "off", "GOPROXY": "off", "GOSUMDB": "off",
    "GOENV": "off", "GOFLAGS": "-mod=mod -buildvcs=false", "GOTELEMETRY": "off",
    "GOOS": "darwin", "GOARCH": "arm64", "CGO_ENABLED": "1", "GOMAXPROCS": "2",
}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--livekit-src", required=True, type=Path)
    p.add_argument("--stage", required=True, type=Path,
                   help="fresh task-owned directory (e.g. under ~/Library/Caches/livekit-artifacts)")
    p.add_argument("--go", default="go")
    a = p.parse_args()
    stage = a.stage.resolve()
    require(not stage.exists(), "stage must be fresh; keep prior evidence")
    stage.mkdir(parents=True)

    env = dict(os.environ, **ENV)
    mod = stage / "module"
    receipt = {"status": "INCOMPLETE", "environment": ENV, "go": a.go}
    (stage / "RUN.json").write_text(json.dumps(receipt, indent=2) + "\n")

    def sh(name, argv, cwd=None, **kw):
        out = subprocess.run(argv, capture_output=True, text=True, env=env, cwd=cwd or stage, **kw)
        receipt["commands"].append({
            "name": name, "argv": list(map(str, argv)), "cwd": str(cwd or stage),
            "exit": out.returncode,
            "stdout_sha256": hashlib.sha256(out.stdout.encode()).hexdigest(),
            "stderr_sha256": hashlib.sha256(out.stderr.encode()).hexdigest(),
        })
        (stage / (name + ".stdout")).write_text(out.stdout)
        (stage / (name + ".stderr")).write_text(out.stderr)
        (stage / "RUN.json").write_text(json.dumps(receipt, indent=2) + "\n")
        require(out.returncode == 0, f"{name} failed: {out.stderr[-800:]}")
        return out.stdout

    receipt["commands"] = []
    sh("prepare", [sys.executable, "-B", HERE / "prepare.py",
                   "--livekit-src", str(a.livekit_src), "--out", str(mod)])
    receipt["go_version"] = sh("go-version", [a.go, "version"], cwd=mod).strip()
    sh("build", [a.go, "build", "-o", str(stage / "rrprobe"), "."], cwd=mod)
    produced = sh("produce", [stage / "rrprobe"], cwd=mod)
    got = stage / "actual.jsonl"
    got.write_text(produced)

    committed = (HERE / "vectors.jsonl").read_text()
    same = produced == committed
    receipt["actual_sha256"] = sha256(got)
    receipt["committed_sha256"] = sha256(HERE / "vectors.jsonl")
    receipt["corpus_digests_match"] = receipt["actual_sha256"] == MANIFEST["corpus"]["vectors.jsonl"]
    receipt["byte_identical_to_committed"] = same
    receipt["status"] = "REPRODUCED" if same else "DIVERGED"
    (stage / "RUN.json").write_text(json.dumps(receipt, indent=2) + "\n")
    print(json.dumps({k: receipt[k] for k in
                      ("status", "actual_sha256", "byte_identical_to_committed", "go_version")}, indent=2))
    return 0 if same else 1


if __name__ == "__main__":
    main()
