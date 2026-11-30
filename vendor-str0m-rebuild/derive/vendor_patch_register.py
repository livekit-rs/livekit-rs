#!/usr/bin/env python3
"""Per-file register for the vendored str0m patch chain (C114-d deliverable 1).

Reads only bytes that live in the repository: vendor/str0m/SOURCE.json, every
declared *.patch, the published str0m 0.24.1 inputs under references/crates/str0m-0.24.1
and the vendored tree at the current worktree head. Emits one row per retained patch
with the patch SHA-256, the upstream files it touches, each touched file's digest in the
upstream inputs and in the vendored tree, plus the crate/version it applies over.

Usage:
  python3 derive/vendor_patch_register.py [--repo <path>] [--out receipts/vendor_patch_register.json]
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_path(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def longest_reconstruction(source: dict) -> tuple[str, dict]:
    best_key, best = None, None
    for key, value in source.items():
        if isinstance(value, dict) and isinstance(value.get("reconstruction"), dict):
            rec = value["reconstruction"]
            if best is None or len(rec.get("sequential_patches", [])) > len(
                best.get("sequential_patches", [])
            ):
                best_key, best = key, rec
    if best is None:
        raise SystemExit("SOURCE.json carries no reconstruction block")
    return best_key, best


def patch_declared_meta(source: dict, name: str) -> dict:
    """Find the SOURCE.json entry that declares this patch filename."""
    for key, value in source.items():
        if isinstance(value, dict) and value.get("patch") == name:
            return {
                "source_key": key,
                "status": value.get("status"),
                "declared_patch_sha256": value.get("patch_sha256"),
                "declared_exact_files_sha256": value.get("exact_files_sha256")
                or value.get("files_sha256"),
            }
    return {"source_key": None, "status": None, "declared_patch_sha256": None}


def touched_files(patch_text: str) -> list[str]:
    names = []
    for line in patch_text.splitlines():
        m = re.match(r"^\+\+\+ b/(.+)$", line)
        if m and m.group(1) != "/dev/null":
            names.append(m.group(1))
    seen, out = set(), []
    for n in names:
        if n not in seen:
            seen.add(n)
            out.append(n)
    return out


def index_table(repo: Path) -> dict[str, dict]:
    """Parse the declared patch index table in PATCHES.md (# | patch | key | status)."""
    text = (repo / "vendor/str0m/PATCHES.md").read_text(encoding="utf-8")
    rows = {}
    for line in text.splitlines():
        m = re.match(
            r"^\|\s*(\d+)\s*\|\s*`([^`]+\.patch)`\s*\|\s*`([^`]+)`\s*\|\s*`?([A-Z_0-9]+)`?\s*\|$",
            line.strip(),
        )
        if m:
            rows[m.group(2)] = {
                "index_number": int(m.group(1)),
                "index_source_key": m.group(3),
                "index_status": m.group(4),
            }
    return rows


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--repo", type=Path, default=Path.cwd())
    ap.add_argument("--upstream", type=Path, default=None,
                    help="published input tree; defaults to references/crates/str0m-<version>")
    ap.add_argument("--out", type=Path, default=None)
    args = ap.parse_args()

    repo = args.repo.resolve()
    vendor = repo / "vendor/str0m"
    source = json.loads((vendor / "SOURCE.json").read_text(encoding="utf-8"))
    version = source["version"]
    package = source["package"]
    upstream_commit = source["upstream_commit"]
    upstream = args.upstream or (repo / f"references/crates/{package}-{version}")
    if not upstream.is_dir():
        raise SystemExit(f"published input tree not found: {upstream}")
    chain_key, rec = longest_reconstruction(source)
    chain = rec["sequential_patches"]

    on_disk = sorted(p.name for p in vendor.glob("*.patch"))
    undeclared = sorted(set(on_disk) - set(chain))
    missing = sorted(set(chain) - set(on_disk))

    index = index_table(repo)
    rows = []
    all_touched: dict[str, list[int]] = {}
    for pos, name in enumerate(chain, start=1):
        path = vendor / name
        raw = path.read_bytes()
        text = raw.decode("utf-8", "errors=" + '"replace"' if False else "replace")
        files = touched_files(text)
        declared = patch_declared_meta(source, name)
        for f in files:
            all_touched.setdefault(f, []).append(pos)
        rows.append({
            "position": pos,
            "patch": name,
            "patch_sha256": sha256_bytes(raw),
            "patch_bytes": len(raw),
            "declared_patch_sha256": declared["declared_patch_sha256"],
            "patch_hash_matches_declaration": declared["declared_patch_sha256"]
            == sha256_bytes(raw),
            "source_key": declared["source_key"],
            "status": declared["status"],
            "index_row": index.get(name),
            "touched_files": files,
            "upstream_digests": {
                f: (sha256_path(upstream / f) if (upstream / f).is_file() else None)
                for f in files
            },
            "vendored_digests": {
                f: (sha256_path(vendor / f) if (vendor / f).is_file() else None)
                for f in files
            },
            "applies_over": {"package": package, "version": version,
                             "upstream_commit": upstream_commit},
        })

    # A patch whose SOURCE.json key disagrees with the PATCHES.md index row is a
    # ledger drift: the prose and the machine declaration would name different owners.
    drift = [r["patch"] for r in rows
             if r["index_row"] and r["source_key"]
             and r["index_row"]["index_source_key"] != r["source_key"]]
    missing_index = [r["patch"] for r in rows if r["index_row"] is None]
    duplicate_positions = {f: p for f, p in all_touched.items() if len(p) > 1}

    receipt = {
        "identity": {
            "package": package,
            "version": version,
            "upstream_commit": upstream_commit,
            "repo_head": subprocess.run(["git", "-C", str(repo), "rev-parse", "HEAD"],
                                        capture_output=True, text=True).stdout.strip(),
            "SOURCE.json_sha256": sha256_path(vendor / "SOURCE.json"),
            "PATCHES.md_sha256": sha256_path(vendor / "PATCHES.md"),
            "upstream_input_tree": str(upstream),
            "upstream_file_count_declared": source.get("upstream_file_count"),
            "upstream_tree_manifest_sha256_declared": source.get(
                "upstream_tree_manifest_sha256"),
            "chain_declared_in_key": chain_key,
            "toolchain": subprocess.run(["rustc", "-V"], capture_output=True,
                                        text=True).stdout.strip(),
        },
        "counts": {
            "retained_patches": len(rows),
            "patch_files_on_disk": len(on_disk),
            "unique_touched_files": len(all_touched),
            "undeclared_on_disk": undeclared,
            "declared_but_missing": missing,
            "patches_without_index_row": missing_index,
            "index_key_drift": drift,
        },
        "patches": rows,
        "file_to_patches": {k: v for k, v in sorted(all_touched.items())},
    }
    out = json.dumps(receipt, indent=1, sort_keys=False)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(out + "\n", encoding="utf-8")
    else:
        print(out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
