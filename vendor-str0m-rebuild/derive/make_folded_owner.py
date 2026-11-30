#!/usr/bin/env python3
"""C114-d deliverable 1: *construct* the folded owner patch instead of hand-writing it.

The folded replacement for chain position #47 (`av1-original-packet-send-padding-and-clock.patch`)
has to carry the test-body rewrite that position #49
(`original-packet-sender-reserved-counter-fixture.patch`) used to carry, and it has to apply on the
same tree the owner patch applied on. A hand-written union of the two hunks is not that: the first
attempt (inputs/folded-av1-*.patch, sha256 0d786b784276551ad78a37e227f0bf092234a9fb...) aborted
`git apply --check` at position 47, so the fold was only asserted, never built.

This script builds it by construction, so appliability is a measured property rather than a claim:

  a = published str0m-0.24.1 crate unpacked, chain positions 1..(OWNER-1) applied   [the owner's base]
  b = a + OWNER + FIXTURE                                                          [the folded target]
  inputs/folded-av1-original-packet-send-padding-and-clock.patch = `diff -ruN a b`

Because the snapshot directories are literally named `a` and `b`, the diff headers come out as
`--- a/<path>` / `+++ b/<path>`, i.e. the same shape every retained patch in the chain carries, so
`git apply -p1` (the default) and the `^+++ b/` file-extraction regex used across this lane both
work unchanged.

Self-check before the patch is published: a fresh copy of `a` is patched with the *generated* file
only, and every file in the resulting tree is compared byte-for-byte with `b`. If that check fails
the script exits non-zero and writes nothing to --out-patch.

Usage:
  python3 derive/make_folded_owner.py --repo /private/tmp/c114d-wt \
      --crate ~/.cargo/registry/cache/index.crates.io-1949cf8c6b5b557f/str0m-0.24.1.crate \
      --work /private/tmp/c114d-fold/foldgen \
      --out-patch vendor-str0m-rebuild/inputs/folded-av1-original-packet-send-padding-and-clock.patch \
      --out receipts/fold_make.json
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

OWNER = "av1-original-packet-send-padding-and-clock.patch"
FIXTURE = "original-packet-sender-reserved-counter-fixture.patch"


def sha(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


def run(cmd, cwd=None):
    p = subprocess.run([str(x) for x in cmd], cwd=str(cwd) if cwd else None,
                       capture_output=True, text=True)
    return p.returncode, p.stdout, p.stderr


def chain_of(vendor: Path) -> list[str]:
    source = json.loads((vendor / "SOURCE.json").read_text(encoding="utf-8"))
    best: list[str] = []
    for v in source.values():
        if isinstance(v, dict) and isinstance(v.get("reconstruction"), dict):
            c = v["reconstruction"].get("sequential_patches", [])
            if len(c) > len(best):
                best = c
    return best


def apply_patch(tree: Path, patch: Path) -> dict:
    crc, _, cerr = run(["git", "apply", "--check", str(patch)], tree)
    step = {"patch": patch.name, "check_exit": crc, "apply_exit": crc, "stderr": cerr[:500]}
    if crc == 0:
        arc, _, aerr = run(["git", "apply", str(patch)], tree)
        step["apply_exit"] = arc
        step["stderr"] = (cerr or aerr)[:500]
    return step


def strip_cargo_markers(root: Path) -> None:
    for junk in list(root.rglob(".cargo-checksum.json")) + list(root.rglob(".cargo-ok")):
        junk.unlink()


def normalize_headers(raw: str) -> str:
    """Drop the trailing TAB+timestamp BSD diff appends to --- / +++ header lines.

    The `--- `/`+++ ` prefix stays attached to the path: only the text after the prefix's single
    space is kept up to the next TAB/space. Header shape then matches the retained chain, whose
    patches keep the `diff -ruN ...` banner line but carry bare `--- a/<path>` headers.
    """
    lines = []
    for ln in raw.split("\n"):
        if ln.startswith("--- ") or ln.startswith("+++ "):
            prefix, rest = ln[:4], ln[4:]
            ln = prefix + re.split(r"[\t ]", rest, maxsplit=1)[0]
        lines.append(ln)
    return "\n".join(lines)


def header_only_changes(raw: str, out: str) -> bool:
    """True when every line the normalisation touched was a --- / +++ header."""
    a, b = raw.split("\n"), out.split("\n")
    return len(a) == len(b) and all(
        x == y or x.startswith("--- ") or x.startswith("+++ ") for x, y in zip(a, b))


def tree_rows(root: Path) -> dict[str, str]:
    return {str(p.relative_to(root)): sha(p) for p in sorted(root.rglob("*")) if p.is_file()}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--repo", type=Path, required=True)
    ap.add_argument("--crate", type=Path, required=True)
    ap.add_argument("--work", type=Path, required=True, help="scratch dir this script owns")
    ap.add_argument("--out-patch", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True, help="JSON receipt path")
    args = ap.parse_args()

    repo = args.repo.resolve()
    vendor = repo / "vendor/str0m"
    crate = args.crate.expanduser().resolve()
    chain = chain_of(vendor)
    if OWNER not in chain or FIXTURE not in chain:
        raise SystemExit(f"chain does not carry both halves (len={len(chain)}): "
                         f"owner={OWNER in chain} fixture={FIXTURE in chain}")
    owner_at, fixture_at = chain.index(OWNER), chain.index(FIXTURE)
    if fixture_at < owner_at:
        raise SystemExit("fixture precedes owner in the chain; the fold direction is wrong")
    base = chain[:owner_at]

    work = args.work
    patch_file = args.out_patch
    rel_in_repo = str(patch_file.resolve().relative_to(repo)) if str(
        patch_file.resolve()).startswith(str(repo)) else None
    git_blob = run(["git", "show", "HEAD:%s" % rel_in_repo], repo)[1] if rel_in_repo else ""
    prior = {"path": str(patch_file), "exists": patch_file.is_file(),
             "sha256": sha(patch_file) if patch_file.is_file() else None,
             "bytes": patch_file.stat().st_size if patch_file.is_file() else None,
             "committed_at_head_sha256": hashlib.sha256(git_blob.encode()).hexdigest() if git_blob
             else None}
    if work.exists():
        shutil.rmtree(work)
    (work / "unpack").mkdir(parents=True)
    a_dir, b_dir = work / "a", work / "b"

    argv_log = []

    def log(cmd, cwd):
        argv_log.append({"cwd": str(cwd), "argv": [str(c) for c in cmd]})

    # --- a: crate + positions 1..owner_at ---------------------------------
    rc, _, err = run(["tar", "xzf", str(crate), "-C", work / "unpack"], work)
    log(["tar", "xzf", str(crate), "-C", work / "unpack"], work)
    if rc:
        raise SystemExit("crate unpack failed: " + err[:300])
    top = work / "unpack" / (crate.name[: -len(".crate")])
    if not top.is_dir():
        raise SystemExit("crate did not unpack to the expected top dir")
    shutil.move(str(top), str(a_dir))
    strip_cargo_markers(a_dir)

    base_steps = []
    for pos, name in enumerate(base, start=1):
        st = apply_patch(a_dir, vendor / name)
        st["position"] = pos
        base_steps.append(st)
        log(["git", "apply", str(vendor / name)], a_dir)
        if st["apply_exit"]:
            raise SystemExit(f"base chain aborted at #{pos} {name}: {st['stderr'][:300]}")

    # --- b: a + OWNER + FIXTURE -------------------------------------------
    shutil.copytree(str(a_dir), str(b_dir), symlinks=False)
    fold_steps = [apply_patch(b_dir, vendor / OWNER), apply_patch(b_dir, vendor / FIXTURE)]
    for st, name in zip(fold_steps, (OWNER, FIXTURE)):
        log(["git", "apply", str(vendor / name)], b_dir)
        if st["apply_exit"]:
            raise SystemExit(f"fold aborted on {name}: {st['stderr'][:300]}")

    # --- the patch is literally the diff of the two snapshots -------------
    # BSD/macOS `diff -r` appends "<TAB>YYYY-MM-DD HH:MM:SS" to each --- / +++ header line;
    # the retained chain carries bare `--- a/<path>` / `+++ b/<path>` headers, so the header
    # lines are normalised to their first whitespace-delimited token. Body lines are untouched.
    # Replay:  cd <work> && diff -ruN a b | <this script's normalize_headers step>
    diff_cmd = ["diff", "-ruN", "a", "b"]
    rc, raw, err = run(diff_cmd, work)
    log(diff_cmd, work)
    if rc != 1 or err:
        raise SystemExit(f"diff produced rc={rc} err={err[:300]} (expected rc=1 for a real diff)")
    out = normalize_headers(raw)
    headers = re.findall(r"^\+\+\+ b/(.+)$", out, re.M)
    only_in = [ln for ln in out.splitlines() if ln.startswith("Only in ")]
    if headers != ["src/streams/send.rs"] or only_in:
        raise SystemExit(f"fold is not a single-file test-body rewrite: files={headers} only_in={only_in}")
    if raw != out and not header_only_changes(raw, out):
        raise SystemExit("header normalisation changed a line that is not a --- / +++ header")

    # --- self-check: generated patch alone must turn a into b -------------
    chk = work / "check"
    shutil.copytree(str(a_dir), str(chk), symlinks=False)
    tmp_patch = work / "candidate.patch"
    tmp_patch.write_text(out, encoding="utf-8")
    crc, _, cerr = run(["git", "apply", "--check", str(tmp_patch)], chk)
    log(["git", "apply", "--check", str(tmp_patch)], chk)
    arc = crc
    if crc == 0:
        arc, _, aerr = run(["git", "apply", str(tmp_patch)], chk)
        log(["git", "apply", str(tmp_patch)], chk)
    before, after, vendored = tree_rows(a_dir), tree_rows(b_dir), tree_rows(chk)
    selfcheck = {
        "check_exit": crc, "apply_exit": arc, "stderr": (cerr if crc else aerr)[:500] if arc else "",
        "files_in_a": len(before), "files_in_b": len(after), "files_in_check": len(vendored),
        "a_vs_b_changed_files": sorted(f for f in after if before.get(f) != after[f]),
        "reproduces_b_byte_exact": after == vendored,
        "hunks": len(re.findall(r"^@@ ", out, re.M)),
    }
    if not (crc == 0 and arc == 0 and selfcheck["reproduces_b_byte_exact"]):
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps({"verdict": "FAIL", "selfcheck": selfcheck,
                                        "commands": argv_log}, indent=1) + "\n", encoding="utf-8")
        print("FAIL selfcheck=%s" % json.dumps(selfcheck))
        return 1

    patch_file.parent.mkdir(parents=True, exist_ok=True)
    patch_file.write_text(out, encoding="utf-8")

    receipt = {
        "identity": {
            "repo_head": run(["git", "rev-parse", "HEAD"], repo)[1].strip(),
            "crate": str(crate), "crate_sha256": sha(crate),
            "vendor_SOURCE_json_sha256": sha(vendor / "SOURCE.json"),
            "chain_length_before": len(chain),
            "owner_position": owner_at + 1, "fixture_position": fixture_at + 1,
        },
        "inputs": {
            "owner_patch": str(vendor / OWNER), "owner_patch_sha256": sha(vendor / OWNER),
            "owner_patch_bytes": (vendor / OWNER).stat().st_size,
            "fixture_patch": str(vendor / FIXTURE), "fixture_patch_sha256": sha(vendor / FIXTURE),
            "fixture_patch_bytes": (vendor / FIXTURE).stat().st_size,
        },
        "snapshots": {
            "a": {"path": str(a_dir), "base_chain_applied": len(base_steps),
                  "aborted": [s for s in base_steps if s["apply_exit"]],
                  "send_rs_sha256": before["src/streams/send.rs"], "files": len(before)},
            "b": {"path": str(b_dir), "steps": fold_steps,
                  "send_rs_sha256": after["src/streams/send.rs"], "files": len(after)},
            "vendored_send_rs_sha256": sha(vendor / "src/streams/send.rs"),
            "b_matches_vendored_send_rs": after["src/streams/send.rs"]
            == sha(vendor / "src/streams/send.rs"),
        },
        "generation": {
            "command": "cd %s && diff -ruN a b" % work,
            "header_normalisation": ("for each line beginning '--- ' or '+++ ', keep only the text "
                                     "before the first TAB/space (BSD diff appends a timestamp); "
                                     "verified line-by-line to touch no other line"),
            "diff_exit": rc,
            "diff_raw_sha256": hashlib.sha256(raw.encode()).hexdigest(),
            "diff_normalized_sha256": hashlib.sha256(out.encode()).hexdigest(),
            "header_lines": [ln for ln in out.splitlines()
                             if ln.startswith("--- ") or ln.startswith("+++ ")],
            "argv_log": argv_log,
            "patch_headers": headers,
            "only_in_lines": only_in,
        },
        "selfcheck": selfcheck,
        "output": {
            "path": str(patch_file.resolve()), "sha256": sha(patch_file),
            "bytes": patch_file.stat().st_size, "replaced": prior,
        },
        "verdict": "PASS",
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(receipt, indent=1) + "\n", encoding="utf-8")
    print("PASS folded patch %s bytes=%s sha256=%s files_changed=%s" % (
        patch_file.name, receipt["output"]["bytes"], receipt["output"]["sha256"][:16],
        selfcheck["a_vs_b_changed_files"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
