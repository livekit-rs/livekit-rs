#!/usr/bin/env python3
"""Verify vendored schema hashes and optional per-path upstream commit blobs."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys

FULL_COMMIT = re.compile(r"\A[0-9a-f]{40}\Z")


def git(reference: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["git", "-C", str(reference), *args], capture_output=True)


def check_lock(lock: dict, failures: list) -> dict:
    """Validate the lock's own shape and return the per-path commit overrides."""
    version = lock.get("schema_version")
    if version not in (1, 2):
        failures.append(f"unsupported schema_version {version!r}")
    default = lock.get("commit")
    if not isinstance(default, str) or not FULL_COMMIT.match(default):
        failures.append(f"lock commit is not a full 40-hex digest: {default!r}")
    per_path = lock.get("path_commits", {})
    if not isinstance(per_path, dict):
        failures.append("path_commits must be an object")
        return {}
    locked = set(lock.get("sha256", {}))
    commits = {}
    for name, value in sorted(per_path.items()):
        if not isinstance(value, str) or not FULL_COMMIT.match(value):
            failures.append(f"path_commits[{name}] is not a full 40-hex digest: {value!r}")
        if name not in locked:
            failures.append(f"path_commits names an unlocked schema file: {name}")
        elif value == default:
            failures.append(f"path_commits[{name}] repeats the default commit")
        else:
            commits[name] = value
    return commits


def main():
    server = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", type=Path, help="optional protocol Git checkout; verify its commit and protobufs")
    parser.add_argument("--psrpc-reference", type=Path, help="optional fixed psrpc checkout")
    args = parser.parse_args()
    protos = server / "crates/lk-protocol/protos"
    lock = json.loads((protos / "schema-lock.json").read_text())
    failures = []
    commits = check_lock(lock, failures)
    if args.reference:
        revision = subprocess.check_output(["git", "-C", str(args.reference), "rev-parse", "HEAD"], text=True).strip()
        if revision != lock["commit"]:
            failures.append(f"reference commit {revision} != {lock['commit']}")
    files = {file.relative_to(protos).as_posix() for file in protos.rglob("*.proto")
             if "psrpc" not in file.relative_to(protos).parts}
    if files != set(lock["sha256"]):
        failures.append("schema file inventory does not match schema-lock.json")
    for name, expected in lock["sha256"].items():
        if not (protos / name).is_file() or hashlib.sha256((protos / name).read_bytes()).hexdigest() != expected:
            failures.append(f"schema hash mismatch: {protos / name}")
        if args.reference:
            commit = commits.get(name, lock["commit"])
            resolved = git(args.reference, "rev-parse", "--verify", f"{commit}^{{commit}}")
            if resolved.returncode != 0 or resolved.stdout.decode().strip() != commit:
                failures.append(f"cannot resolve full commit {commit} for {name} in {args.reference}")
                continue
            blob = git(args.reference, "show", f"{commit}:protobufs/{name}")
            if blob.returncode != 0:
                failures.append(
                    f"cannot resolve {commit}:protobufs/{name} in {args.reference}: "
                    f"{blob.stderr.decode('utf-8', 'replace').strip()}")
            elif hashlib.sha256(blob.stdout).hexdigest() != expected:
                failures.append(f"{commit}:protobufs/{name} differs from schema-lock.json")
            if commit == revision:
                # The checkout physically represents this commit, so its files are hashed too.
                checked = args.reference / "protobufs" / name
                if not checked.is_file() or hashlib.sha256(checked.read_bytes()).hexdigest() != expected:
                    failures.append(f"schema hash mismatch: {checked}")
    rpc_root = protos / "psrpc"
    rpc_lock = json.loads((rpc_root / "schema-lock.json").read_text())
    rpc_files = {file.relative_to(rpc_root).as_posix() for file in rpc_root.rglob("*.proto")}
    if rpc_files != set(rpc_lock["sha256"]):
        failures.append("psrpc schema inventory differs")
    if args.psrpc_reference:
        revision = subprocess.check_output(["git", "-C", str(args.psrpc_reference), "rev-parse", "HEAD"], text=True).strip()
        if revision != rpc_lock["commit"]:
            failures.append("psrpc reference commit differs")
    for name, expected in rpc_lock["sha256"].items():
        paths = [rpc_root / name]
        if args.psrpc_reference:
            reference_path = rpc_lock.get("reference_paths", {}).get(
                name, str(Path(rpc_lock["reference_subdirectory"]) / name))
            paths.append(args.psrpc_reference / reference_path)
        for path in paths:
            if not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != expected:
                failures.append(f"psrpc schema hash mismatch: {path}")
    licenses = [rpc_root / "LICENSE"]
    if args.psrpc_reference:
        licenses.append(args.psrpc_reference / "LICENSE")
    for license_path in licenses:
        if not license_path.is_file() or hashlib.sha256(license_path.read_bytes()).hexdigest() != rpc_lock["license_sha256"]:
            failures.append(f"psrpc license hash mismatch: {license_path}")
    if failures:
        print("\n".join(failures), file=sys.stderr)
        return 1
    pinned = ", ".join(f"{name}@{commit[:12]}" for name, commit in sorted(commits.items()))
    print(f"PASS: {len(files)} public schema files + {len(rpc_files)} psrpc schema files, "
          f"protocol commit {lock['commit']}"
          + (f", per-path pins: {pinned}" if pinned else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
