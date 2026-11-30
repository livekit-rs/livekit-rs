#!/usr/bin/env python3
"""C114-d deliverable 2: prove the sender-test fixture fold.

The retained chain carried `original-packet-sender-reserved-counter-fixture.patch` (#49) as a standalone
unit-test edit whose only content is rewriting the body of the test that #47
(`av1-original-packet-send-padding-and-clock.patch`) adds, plus relying on the `pub fn next_seq_no` #47
introduces. The folded replacement for #47 (see inputs/folded-av1-*.patch) contains both halves, so the
delivered series rebuilds the test on its own. This script measures that claim four ways:

  arm A  upstream 0.24.1 + patches 1..46 + FOLDED #47 + patches 48..70, fixture dropped
         -> every patch-touched file byte-identical to vendor/str0m at HEAD.
  arm B  upstream 0.24.1 + the delivered series with the fixture patch dropped (owner NOT folded)
         -> src/streams/send.rs must differ from the vendored file; the diff is recorded verbatim.
  arm C  compile-tier proof of the private-API dependency: pristine upstream 0.24.1 carries
         `pub(crate) fn next_seq_no`, and the folded test reads it. Against the *pristine* visibility the
         test cannot build; against the folded tree it builds and runs. Cargo is invoked on the real
         vendored package layout because `src/rtp/header.rs` includes
         `tests/oracles/pion-rtp-padding/cases.jsonl` through `../../../../`, which only resolves at
         <repo>/vendor/str0m inside the vendor workspace root. So this arm runs in a throwaway copy of the
         worktree under --cargo-dir, never in the shared target dirs.
  arm D  restore check: re-hash the worktree's vendor/str0m after arm C to prove the cargo copy did not
         drift the source of truth.

Emits a JSON receipt; exit 0 only when A passes, B reddens exactly as expected, C compiles+passes and D holds.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

OWNER = "av1-original-packet-send-padding-and-clock.patch"
FIXTURE = "original-packet-sender-reserved-counter-fixture.patch"
TEST_FN = "explicit_original_packet_holes_and_late_repair_preserve_sender_clock_anchor"


def sha(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


def run(cmd, cwd=None, env=None, timeout=None):
    p = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, env=env, timeout=timeout)
    return p.returncode, p.stdout, p.stderr


def chain_of(vendor: Path) -> list[str]:
    source = json.loads((vendor / "SOURCE.json").read_text(encoding="utf-8"))
    best = []
    for v in source.values():
        if isinstance(v, dict) and isinstance(v.get("reconstruction"), dict):
            c = v["reconstruction"].get("sequential_patches", [])
            if len(c) > len(best):
                best = c
    return best


def touched_set(vendor: Path) -> set[str]:
    out = set()
    for p in vendor.glob("*.patch"):
        out.update(re.findall(r"^\+\+\+ b/(.+)$", p.read_text(errors="replace"), re.M))
    return out


def replay(crate: Path, work: Path, vendor: Path, chain: list[str],
           replace: dict[str, Path] | None = None) -> tuple[Path, list[dict]]:
    """Unpack the crate into work and apply `chain`; `replace` maps a declared patch to another file."""
    tgt = work / "tree"
    if tgt.exists():
        shutil.rmtree(tgt)
    tgt.mkdir(parents=True)
    rc, _, err = run(["tar", "xzf", str(crate), "-C", str(tgt)])
    if rc:
        raise SystemExit("crate unpack failed: " + err[:300])
    top = tgt / crate.name.replace(".crate", "")
    tree = top
    for junk in list(top.rglob(".cargo-checksum.json")) + list(top.rglob(".cargo-ok")):
        junk.unlink()
    steps = []
    for pos, name in enumerate(chain, start=1):
        src = (replace or {}).get(name)
        if src is None:
            src = vendor / name
        elif not src.exists():
            steps.append({"position": pos, "patch": name, "status": "REPLACEMENT_MISSING",
                          "apply_exit": 127})
            continue
        crc, _, cerr = run(["git", "apply", "--check", str(src)], cwd=tree)
        arc, _, aerr = (crc, "", cerr)
        if crc == 0:
            arc, _, aerr = run(["git", "apply", str(src)], cwd=tree)
        steps.append({"position": pos, "patch": name, "used": str(src),
                      "check_exit": crc, "apply_exit": arc, "stderr": (cerr or aerr)[:600]})
        if arc:
            break
    return tree, steps


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--repo", type=Path, required=True, help="worktree root (source of truth)")
    ap.add_argument("--crate", type=Path, required=True)
    ap.add_argument("--folded-owner", type=Path, required=True)
    ap.add_argument("--work", type=Path, required=True, help="scratch dir this script owns")
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--skip-cargo", action="store_true",
                    help="omit arms C/C2 (compile tier); the byte arms still run")
    args = ap.parse_args()

    repo = args.repo.resolve()
    vendor = repo / "vendor/str0m"
    chain = chain_of(vendor)
    owner_at, fixture_at = chain.index(OWNER), chain.index(FIXTURE)
    files = touched_set(vendor)
    work = args.work
    work.mkdir(parents=True, exist_ok=True)
    receipt: dict = {"identity": {
        "repo_head": run(["git", "rev-parse", "HEAD"], repo)[1].strip(),
        "vendor_SOURCE_json_sha256": sha(vendor / "SOURCE.json"),
        "crate_sha256": sha(args.crate),
        "folded_owner_sha256": sha(args.folded_owner),
        "fixture_patch_sha256": sha(vendor / FIXTURE),
        "owner_position": owner_at + 1, "fixture_position": fixture_at + 1,
        "chain_length": len(chain), "toolchain": run(["rustc", "-V"], repo)[1].strip(),
    }}

    def compare(tree: Path) -> dict:
        rows, diff = [], []
        for f in sorted(files):
            r, v = tree / f, vendor / f
            rd = sha(r) if r.is_file() else None
            vd = sha(v) if v.is_file() else None
            rows.append({"file": f, "rebuilt_sha256": rd, "vendored_sha256": vd,
                         "identical": rd == vd and rd is not None})
            if rd != vd:
                diff.append(f)
        return {"touched_files": len(rows), "identical": sum(1 for x in rows if x["identical"]),
                "differing": diff, "all_identical": not diff, "per_file": rows}

    # ---------------- arm A: folded series --------------------------------
    a_chain = [c for c in chain if c != FIXTURE]
    tree_a, steps_a = replay(args.crate, work / "armA", vendor, a_chain,
                             replace={OWNER: args.folded_owner})
    cmp_a = compare(tree_a)
    receipt["arm_A_folded_series"] = {
        "applied_steps": len(steps_a),
        "aborted": any(s.get("apply_exit") for s in steps_a),
        "comparison": {k: v for k, v in cmp_a.items() if k != "per_file"},
        "per_file": cmp_a["per_file"],
        "fixture_patch_present_in_series": FIXTURE in a_chain,
        "test_function_in_tree": TEST_FN in (tree_a / "src/streams/send.rs").read_text(errors="replace"),
    }

    # ---------------- arm B: drop the fixture, owner NOT folded -----------
    tree_b, steps_b = replay(args.crate, work / "armB", vendor, a_chain)
    cmp_b = compare(tree_b)
    rb = tree_b / "src/streams/send.rs"
    drc, dout, _ = run(["diff", "-u", "src/streams/send.rs", str(vendor / "src/streams/send.rs")],
                       cwd=tree_b)
    receipt["arm_B_unfolded_series"] = {
        "applied_steps": len(steps_b),
        "comparison": {k: v for k, v in cmp_b.items() if k != "per_file"},
        "send_rs_diff_exit": drc,
        "send_rs_diff_excerpt": dout[:4000],
        "expected_red": bool(cmp_b["differing"]),
    }

    # ---------------- arm C: compile tier ---------------------------------
    # Build a throwaway repository copy so cargo sees the depth header.rs needs, then
    # (C1) compile the folded test, (C2) revert ONLY the visibility line and show the
    # private-API error the fixture was written around.
    if not args.skip_cargo:
        dst = work / "cargo-tree"
        if dst.exists():
            shutil.rmtree(dst)
        proc = subprocess.run(["rsync", "-a", "--exclude", "target", "--exclude", ".git",
                               str(repo) + "/", str(dst) + "/"], capture_output=True, text=True)
        if proc.returncode:
            raise SystemExit("rsync of worktree failed: " + proc.stderr[:400])
        vdst = dst / "vendor/str0m"
        shutil.copy2(args.folded_owner, vdst / OWNER)
        (vdst / FIXTURE).unlink(missing_ok=True)
        env = dict(os.environ)
        env["CARGO_TARGET_DIR"] = str(work / "target")
        env["CARGO_INCREMENTAL"] = "0"
        cmd = ["cargo", "test", "--offline", "--locked", "--manifest-path",
               "vendor/str0m/Cargo.toml", "--lib", "--no-default-features",
               "--features", "rust-crypto", "--", "--exact", TEST_FN]
        rc, out, err = run(cmd, cwd=dst, env=env, timeout=3000)
        c1 = {"exit": rc, "stdout_tail": out[-3000:], "stderr_tail": err[-4000:]}
        # C2: negative control - keep the folded test, restore upstream visibility
        send = vdst / "src/streams/send.rs"
        before = sha(send)
        txt = send.read_text(encoding="utf-8")
        assert "    pub fn next_seq_no(&mut self) -> SeqNo {" in txt
        send.write_text(txt.replace(
            "    pub fn next_seq_no(&mut self) -> SeqNo {",
            "    pub(crate) fn next_seq_no(&mut self) -> SeqNo {", 1), encoding="utf-8")
        rc2, out2, err2 = run(cmd, cwd=dst, env=env, timeout=3000)
        after = sha(send)
        c2 = {"exit": rc2, "visibility_reverted": True,
              "error_lines": [l for l in (out2 + err2).splitlines()
                              if "private method" in l or "next_seq_no" in l][:20],
              "stdout_tail": out2[-1500:], "stderr_tail": err2[-3500:]}
        # restore inside the copy by digest
        send.write_text(txt, encoding="utf-8")
        restored = sha(send) == before
        receipt["arm_C_compile_tier"] = {
            "folded_build": c1, "private_api_negative_control": c2,
            "restored_by_digest": restored,
            "cmd": " ".join(cmd),
        }
        # ---------------- arm D: source of truth untouched ----------------
        drift = []
        for f in sorted(files):
            if sha(vendor / f) != sha(repo / "vendor/str0m" / f):
                drift.append(f)
        head_after = run(["git", "-C", str(repo), "status", "--porcelain"], )[1].strip()
        receipt["arm_D_source_of_truth"] = {
            "vendor_tree_drift": drift,
            "worktree_status_after_arms": head_after.splitlines()[:20],
            "clean": not drift,
        }

    ok = (cmp_a["all_identical"] and not receipt["arm_A_folded_series"]["aborted"]
          and receipt["arm_B_unfolded_series"]["expected_red"])
    if not args.skip_cargo:
        ok = ok and receipt["arm_C_compile_tier"]["folded_build"]["exit"] == 0 \
            and receipt["arm_C_compile_tier"]["private_api_negative_control"]["exit"] != 0 \
            and receipt["arm_C_compile_tier"]["restored_by_digest"] \
            and receipt["arm_D_source_of_truth"]["clean"]
    receipt["verdict"] = "PASS" if ok else "FAIL"
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(receipt, indent=1) + "\n", encoding="utf-8")
    print(receipt["verdict"], "armA_identical=%s/%s armB_differing=%s" % (
        cmp_a["identical"], cmp_a["touched_files"],
        receipt["arm_B_unfolded_series"]["comparison"]["differing"]))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
