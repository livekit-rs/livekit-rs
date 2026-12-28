#!/usr/bin/env python3
"""Stage the pinned v1.14.1 publisher-side RR accounting under the repair-charge producer.

Verifies every SOURCE.json hash (sealed reference inputs, committed producer, committed corpus),
refuses an existing stage directory, copies the producer and the whole livekit-server module tree
from the pinned checkout into an isolated Go module, and writes STAGED.json. Never executes Go and
never writes to the sealed checkout.
"""
import argparse
import hashlib
import json
import shutil
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
MANIFEST = json.loads((HERE / "SOURCE.json").read_text())


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def require(condition, message):
    if not condition:
        raise SystemExit("REFUSED: " + message)


def git_head(repo):
    out = subprocess.run(["git", "-C", str(repo), "rev-parse", "HEAD"],
                         capture_output=True, text=True)
    return out.stdout.strip() if out.returncode == 0 else None


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--livekit-src", required=True, type=Path,
                   help="checkout of livekit-server at SOURCE.json fixed_go_commit")
    p.add_argument("--out", required=True, type=Path,
                   help="fresh task-owned stage directory")
    a = p.parse_args()
    src = a.livekit_src.resolve()
    out = a.out.resolve()

    require(src.is_dir(), "missing livekit-server checkout: " + str(src))
    head = git_head(src)
    require(head == MANIFEST["fixed_go_commit"],
            f"checkout HEAD {head} is not the pinned {MANIFEST['fixed_go_commit']}")
    dirty = subprocess.run(["git", "-C", str(src), "status", "--porcelain", "--untracked-files=all"],
                           capture_output=True, text=True).stdout.strip()
    require(not dirty, "dirty reference checkout")
    for name, digest in MANIFEST["sealed_inputs"].items():
        require(sha256(src / name) == digest, "sealed input drift: " + name)
    for name, digest in MANIFEST["helpers"].items():
        require(sha256(HERE / name) == digest, "producer drift: " + name)
    require(sha256(HERE / "vectors.jsonl") == MANIFEST["corpus"]["vectors.jsonl"],
            "committed corpus drift")
    require(not out.exists() and not out.is_symlink(), "fresh isolated stage required")
    require(out.parent.is_dir(), "stage parent must exist: " + str(out.parent))

    out.mkdir(parents=True)
    for name in MANIFEST["helpers"]:
        dst = out / name
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(HERE / name, dst)
    shutil.copytree(src, out / "livekit-server", ignore=shutil.ignore_patterns(".git"))

    (out / "STAGED.json").write_text(json.dumps({
        "status": "STAGED_NOT_RUN",
        "livekit_src": str(src),
        "livekit_src_head": head,
        "source": MANIFEST,
        "algorithm_substitutions": [],
        "note": "the producer imports the pinned module verbatim; nothing in livekit-server is "
                "rewritten, patched or stubbed for this observation",
    }, indent=2) + "\n")
    print(out)


if __name__ == "__main__":
    main()
