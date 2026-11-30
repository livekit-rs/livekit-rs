#!/usr/bin/env python3
"""C114-d deliverable 3: rebuild vendored str0m from the published .crate + the retained patch series.

Pipeline, all inside a caller-owned scratch directory:
  1. read ~/.cargo/registry/cache/<idx>/str0m-0.24.1.crate, hash it, compare with what SOURCE.json /
     Cargo.lock declare;
  2. unpack it into <out>/upstream-from-crate (the *crate archive* is the published artefact, so this leg
     proves the reference checkout in references/crates is the same bytes cargo would download);
  3. verify the unpacked input tree against SOURCE.json's declared file count and tree manifest;
  4. apply every retained patch in declared order with `git apply --check` then `git apply`, recording the
     exit code and stderr of each step;
  5. byte-compare EVERY touched file, plus an exhaustive scan of the whole tree, against vendor/str0m at the
     worktree head, and emit the per-file table.

No Cargo, no network. JSON receipt to stdout or --out.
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


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_path(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def tree_manifest(root: Path) -> tuple[int, str]:
    files = sorted(p for p in root.rglob("*") if p.is_file()
                   and p.name not in {".cargo-ok", ".cargo-checksum.json"})
    blob = b"".join(str(p.relative_to(root)).encode() + b"\0"
                    + sha256_bytes(p.read_bytes()).encode() + b"\n" for p in files)
    return len(files), sha256_bytes(blob)


def longest_chain(source: dict) -> list[str]:
    best = []
    for value in source.values():
        if isinstance(value, dict) and isinstance(value.get("reconstruction"), dict):
            c = value["reconstruction"].get("sequential_patches", [])
            if len(c) > len(best):
                best = c
    return best


def touched(patch_text: str) -> list[str]:
    out, seen = [], set()
    for m in re.findall(r"^\+\+\+ b/(.+)$", patch_text, re.M):
        if m != "/dev/null" and m not in seen:
            seen.add(m)
            out.append(m)
    return out


def run(cmd, cwd):
    p = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True)
    return p.returncode, p.stdout, p.stderr


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--repo", type=Path, required=True, help="worktree root")
    ap.add_argument("--out-dir", type=Path, required=True,
                    help="scratch dir this script owns (must be empty or absent)")
    ap.add_argument("--crate", type=Path, default=None)
    ap.add_argument("--reference", type=Path, default=None,
                    help="committed reference tree to cross-check the crate against")
    ap.add_argument("--skip-patch", action="append", default=[],
                    help="counter-example arm: drop these patch filenames from the series")
    ap.add_argument("--order", default="declared", choices=["declared", "reverse"],
                    help="counter-example arm: reverse the declared order")
    ap.add_argument("--duplicate-patch", default=None,
                    help="counter-example arm: apply one patch twice")
    ap.add_argument("--out", type=Path, default=None)
    args = ap.parse_args()

    repo = args.repo.resolve()
    vendor = repo / "vendor/str0m"
    source = json.loads((vendor / "SOURCE.json").read_text(encoding="utf-8"))
    pkg, ver = source["package"], source["version"]
    chain = longest_chain(source)
    if args.skip_patch:
        chain = [c for c in chain if c not in set(args.skip_patch)]
    if args.order == "reverse":
        chain = list(reversed(chain))
    if args.duplicate_patch:
        chain = chain + [args.duplicate_patch]

    # --- 1. the published crate -------------------------------------------
    crate = args.crate
    if crate is None:
        hits = sorted(Path.home().glob(f".cargo/registry/cache/*/{pkg}-{ver}.crate"))
        if not hits:
            raise SystemExit(f"no cached crate found for {pkg}-{ver}")
        crate = hits[0]
    lock = (repo / "Cargo.lock").read_text(encoding="utf-8")
    m = re.search(r'name = "%s"\nversion = "%s"\nsource = "[^"]+"\nchecksum = "([0-9a-f]{64})"'
                  % (pkg, ver), lock)
    declared_lock_checksum = m.group(1) if m else None

    # --- 2. unpack ---------------------------------------------------------
    work = args.out_dir
    if work.exists() and any(work.iterdir()):
        raise SystemExit(f"refusing to reuse a non-empty scratch dir: {work}")
    work.mkdir(parents=True, exist_ok=True)
    rebuilt = work / "upstream-from-crate"
    rc, _, err = run(["tar", "xzf", str(crate), "-C", str(work)], work)
    if rc != 0:
        raise SystemExit(f"crate unpack failed rc={rc}: {err[:400]}")
    extracted = work / f"{pkg}-{ver}"
    if not extracted.is_dir():
        raise SystemExit("crate did not unpack to the expected top-level dir")
    shutil.move(str(extracted), str(rebuilt))
    # cargo keeps these markers out of the reconstructed source tree
    for junk in rebuilt.rglob(".cargo-checksum.json"):
        junk.unlink()
    for junk in rebuilt.rglob(".cargo-ok"):
        junk.unlink()

    n_files, manifest = tree_manifest(rebuilt)
    ref_files = ref_manifest = None
    if args.reference and args.reference.is_dir():
        ref_files, ref_manifest = tree_manifest(args.reference)

    # --- 4. apply the series ----------------------------------------------
    steps = []
    aborted = False
    for pos, name in enumerate(chain, start=1):
        patch = vendor / name
        if not patch.is_file():
            steps.append({"position": pos, "patch": name, "status": "MISSING_PATCH_FILE"})
            aborted = True
            break
        if aborted:
            continue
        crc, cout, cerr = run(["git", "apply", "--check", str(patch)], rebuilt)
        arc, aout, aerr = (crc, cout, cerr), "", ""
        if crc == 0:
            arc, aout, aerr = run(["git", "apply", str(patch)], rebuilt)
        steps.append({
            "position": pos, "patch": name, "patch_sha256": sha256_path(patch),
            "check_exit": crc, "apply_exit": arc,
            "stderr": (cerr or aerr)[:1200],
            "files": touched(patch.read_text(encoding="utf-8", errors="replace")),
        })
        if arc != 0:
            aborted = True

    # --- 5. byte comparison -----------------------------------------------
    all_touched = sorted({f for s in steps for f in s.get("files", [])})
    per_file = []
    for f in all_touched:
        r = rebuilt / f
        v = vendor / f
        rd = sha256_path(r) if r.is_file() else None
        vd = sha256_path(v) if v.is_file() else None
        per_file.append({"file": f, "rebuilt_sha256": rd, "vendored_sha256": vd,
                         "identical": rd is not None and rd == vd})
    # exhaustive: any vendored file that differs from the rebuild without being patch-touched
    # str0m is a workspace member upstream, so the published .crate carries the whole
    # workspace: sub-crates plus files cargo's own `exclude`/ignore rules keep out of the
    # committed vendor tree (*.pcap, *.svg, .vscode). The declared 257-file input tree is
    # the *package* only, so both sides are normalised to package scope before comparing.
    pkg_root = rebuilt
    gitignore = (vendor / ".gitignore")
    patterns = [ln.strip() for ln in gitignore.read_text().splitlines()
                if ln.strip() and not ln.startswith("#")] if gitignore.is_file() else []

    def ignored_by_vendor(rel: str) -> bool:
        name = Path(rel).name
        for pat in patterns:
            if pat.startswith("*"):
                if name.endswith(pat[1:]):
                    return True
            elif pat.endswith("/" ) :
                if rel.startswith(pat.rstrip("/") + "/"):
                    return True
            elif pat == name or rel == pat or rel.startswith(pat + "/"):
                return True
        return False

    # Files the vendor tree carries that no patch creates are attributed to the SOURCE.json
    # entries declaring them (the retained Google WebRTC BSD-3-Clause license and patent text,
    # declared by googcc_alr_ack.license_files / googcc_robust_throughput.license_files).
    # Anything left over is undocumented drift.
    declared_extra = {}
    for key, value in source.items():
        if not isinstance(value, dict):
            continue
        for field in ("license_files", "new_rust_source", "new_files"):
            items = value.get(field)
            if isinstance(items, list):
                for it in items:
                    if isinstance(it, str):
                        declared_extra.setdefault(it, []).append(f"{key}.{field}")
            elif isinstance(items, str):
                declared_extra.setdefault(items, []).append(f"{key}.{field}")
    for f in all_touched:
        declared_extra.setdefault(f, []).append("patch-touched")

    extra = []
    for p in sorted(vendor.rglob("*")):
        if not p.is_file():
            continue
        rel = str(p.relative_to(vendor))
        if rel.endswith(".patch") or rel in {"SOURCE.json", "PATCHES.md"}:
            continue
        r = pkg_root / rel
        if not r.is_file():
            if rel in declared_extra:
                continue
            extra.append({"file": rel, "kind": "only_in_vendor"})
        elif r.read_bytes() != p.read_bytes() and rel not in all_touched:
            extra.append({"file": rel, "kind": "differs_without_declared_patch",
                          "rebuilt_sha256": sha256_path(r), "vendored_sha256": sha256_path(p)})
    outside_package = []
    for p in sorted(pkg_root.rglob("*")):
        if not p.is_file():
            continue
        rel = str(p.relative_to(pkg_root))
        v = vendor / rel
        if not v.is_file():
            if rel.startswith(("crates/", "crypto/", "examples/", "fuzz/")) or ignored_by_vendor(rel):
                outside_package.append({"file": rel,
                                        "kind": "crate_only_ignored_or_subcrate"})
            else:
                outside_package.append({"file": rel, "kind": "only_in_crate_UNEXPECTED"})
    for x in outside_package:
        if x["kind"] == "only_in_crate_UNEXPECTED":
            extra.append(x)

    matched = sum(1 for x in per_file if x["identical"])
    receipt = {
        "inputs": {
            "crate_path": str(crate), "crate_sha256": sha256_path(crate),
            "crate_bytes": crate.stat().st_size,
            "cargo_lock_checksum": declared_lock_checksum,
            "crate_matches_lock_checksum": declared_lock_checksum == sha256_path(crate),
            "registry_index": crate.parent.name,
            "source_json_sha256": sha256_path(vendor / "SOURCE.json"),
            "repo_head": run(["git", "rev-parse", "HEAD"], repo)[1].strip(),
            "toolchain_rustc": run(["rustc", "-V"], repo)[1].strip(),
            "toolchain_cargo": run(["cargo", "-V"], repo)[1].strip(),
        },
        "declared": {
            "upstream_file_count": source.get("upstream_file_count"),
            "upstream_tree_manifest_sha256": source.get("upstream_tree_manifest_sha256"),
            "chain_length": len(longest_chain(json.loads((vendor / "SOURCE.json").read_text()))),
        },
        "unpacked": {"file_count": n_files, "tree_manifest_sha256": manifest,
                     "file_count_matches_declaration": n_files == source.get("upstream_file_count"),
                     "manifest_matches_declaration": manifest == source.get("upstream_tree_manifest_sha256")},
        "reference_crosscheck": None if ref_files is None else {
            "path": str(args.reference), "file_count": ref_files,
            "tree_manifest_sha256": ref_manifest,
            "same_as_crate_unpack": (ref_files, ref_manifest) == (n_files, manifest)},
        "arm": {"skipped": args.skip_patch, "order": args.order,
                "duplicate": args.duplicate_patch, "applied_steps": len(steps),
                "aborted": aborted},
        "apply": steps,
        "comparison": {"touched_files": len(per_file), "identical": matched,
                       "differing": [x["file"] for x in per_file if not x["identical"]],
                       "undocumented_drift": extra,
                       "crate_only_outside_package_scope": len(outside_package),
                       "all_identical": matched == len(per_file) and not extra},
        "per_file": per_file,
        "scope": "Byte-exact native source replay from the published .crate through the delivered "
                 "patch series. No Cargo build, no network, no runtime acceptance.",
    }
    out = json.dumps(receipt, indent=1)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(out + "\n", encoding="utf-8")
    else:
        print(out)
    # exit non-zero when the arm was expected to reproduce the vendor tree and did not
    expected_clean = not args.skip_patch and args.order == "declared" and not args.duplicate_patch
    if expected_clean:
        return 0 if receipt["comparison"]["all_identical"] and not aborted else 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
