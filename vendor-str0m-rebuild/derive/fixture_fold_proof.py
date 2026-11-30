#!/usr/bin/env python3
"""C114-d deliverable 2: prove the sender-test fixture fold, byte tier and compile tier.

The retained chain carried `original-packet-sender-reserved-counter-fixture.patch` (#49) as a standalone
unit-test edit whose only content is rewriting the body of the test that #47
(`av1-original-packet-send-padding-and-clock.patch`) adds, plus relying on the `pub fn next_seq_no` #47
introduces. The folded replacement for #47 (inputs/folded-av1-*.patch, built by derive/make_folded_owner.py,
never hand-written) contains both halves, so the delivered series rebuilds the test on its own.

Arms, measured:

  arm A  upstream 0.24.1 + chain 1..46 + FOLDED #47 + the rest of the series, fixture dropped
         -> every patch-touched file byte-identical to vendor/str0m, no aborted step, the test function
            present in the replayed src/streams/send.rs.
  arm B  the same series but with the *unfolded* owner patch (archived input, so the arm survives the
         retirement) -> src/streams/send.rs must differ from the vendored file; diff recorded verbatim.
  arm C  compile tier, run in a throwaway copy of the worktree (--cargo-dir, its own --cargo-target-dir,
         never the shared repo target/):
           C0 baseline        cargo test --lib -- --exact streams::send::test::<fn>   -> green, and the
                              runner output must name the test and report `1 passed; 0 failed`
                              (the str0m lib carries 890 tests, so the rest show up as `filtered out`;
                              the selection proof is the named test line + the pass count, not a zero
                              filter count).
           C0b determinism    the pristine folded body run --sample-runs times -> must be green every
                              time; if the retained test only passes by luck, no red control below means
                              anything.
           C1 reverse body    literal reverse of the fold's fixture half (hard-coded 1000/1004/1003/1005
                              restored), run --sample-runs times because str0m seeds SeqNo::default()
                              randomly in (1, 2^15-1): the arm requires >=1 red and records the split.
                              A single run of this arm is not evidence either way, which is measured, not
                              asserted - see logs/fold_c1_seed_flake.log for byte-identical mutations
                              that came out RED in one run and GREEN in the next.
           C2 flipped assert  literal assertion-constant edit inside the test body -> must go red.
           C3 missing test    the test function deleted from the tree -> the runner must select 0 tests,
                              i.e. the harness reddens instead of silently passing.
           C4 visibility      `pub fn next_seq_no` -> upstream `pub(crate) fn next_seq_no` in the folded
                              copy, measured rather than assumed: the inherited claim from the earlier
                              attempt was that the folded test then fails to build. It does not - the
                              test is inside the crate's own `#[cfg(test)] mod test`, so `pub(crate)` is
                              still callable - and the arm records that as a falsified prior claim.
           C5 workspace       the same visibility edit seen through the real dependency graph:
                              `cargo check -p rtc-media` must be green pristine (the control that must
                              pass) and red with the edit, because rtc-media calls next_seq_no() from
                              outside the crate through `[patch.crates-io] str0m = { path = ... }`.
                              This is where the `pub` widening is actually load-bearing; the rustc error
                              text is recorded verbatim.
           C6 sequence gate   the owner patch's `if self.seq_no <= seq_no { ... }` reservation removed ->
                              the folded test's `base + 5` assertion must fail.
           C7 clock anchor    the owner patch's guarded anchor write restored to upstream's unconditional
                              `self.rtp_and_wallclock = Some((time, wallclock))` -> the test's
                              "late original RTP cannot rewind sender reports" assertion must fail.
         Every mutation is sha256-verified back to its pre-mutation digest after it is observed; no file
         is read while mutated.
  arm D  source-of-truth restore check: re-hash vendor/str0m (every patch-touched file + SOURCE.json +
         PATCHES.md + git status) after the cargo arms.

Emits a JSON receipt; exit 0 only when A passes, B reddens exactly as expected, every C control moved the
outcome it claims to move, and D holds.
"""
from __future__ import annotations

import argparse
import difflib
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
TEST_PATH = "streams::send::test::" + TEST_FN
SEND_RS = "src/streams/send.rs"
RUNTIME: dict = {}          # partial state, so an exception still leaves a receipt on disk

PUB_SIG = "    pub fn next_seq_no(&mut self) -> SeqNo {"
CRATE_SIG = "    pub(crate) fn next_seq_no(&mut self) -> SeqNo {"
RESULT_RE = re.compile(r"test result: \w+\.\s+(\d+) passed;\s+(\d+) failed;\s+(\d+) ignored;"
                       r"\s+\d+ measured;\s+(\d+) filtered out")


def sha(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


def run(cmd, cwd=None, env=None, timeout=None):
    p = subprocess.run([str(x) for x in cmd], cwd=str(cwd) if cwd else None, env=env,
                       capture_output=True, text=True, timeout=timeout)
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
        arc, aerr = crc, cerr
        if crc == 0:
            arc, _, aerr = run(["git", "apply", str(src)], cwd=tree)
        steps.append({"position": pos, "patch": name, "used": str(src),
                      "check_exit": crc, "apply_exit": arc, "stderr": (cerr or aerr)[:600]})
        if arc:
            break
    return tree, steps


def selection(out: str, err: str) -> dict:
    """Pull the libtest runner's own selection evidence out of the output."""
    blob = out + "\n" + err
    m = RESULT_RE.search(blob)
    return {"result_line": (m.group(0).strip() if m else None),
            "passed": int(m.group(1)) if m else None,
            "failed": int(m.group(2)) if m else None,
            "filtered_out": int(m.group(4)) if m else None,
            "test_named_in_output": TEST_FN in blob,
            "selected_ok": bool(m and m.group(1) == "1" and m.group(2) == "0" and TEST_FN in blob)}


def key_lines(blob: str, needles=("error[", "error:", "panicked", "assertion", "test result:"),
              limit=25) -> list[str]:
    hits = []
    for ln in blob.splitlines():
        s = ln.strip()
        if any(n in s for n in needles) and s not in hits:
            hits.append(s[:400])
        if len(hits) >= limit:
            break
    return hits


def test_fn_range_of_lines(lines: list[str]) -> tuple[int, int] | None:
    fn_i = next((i for i, ln in enumerate(lines) if ln.strip() == f"fn {TEST_FN}() {{"), None)
    if fn_i is None:
        return None
    start = fn_i - 1 if fn_i and lines[fn_i - 1].strip() == "#[test]" else fn_i
    depth, opened, end = 0, False, None
    for j in range(fn_i, len(lines)):
        depth += lines[j].count("{") - lines[j].count("}")
        if depth > 0:
            opened = True
        if opened and depth == 0:
            end = j
            break
    return None if end is None else (start + 1, end + 1)


def test_fn_range(path: Path) -> tuple[int, int] | None:
    """Line span (1-based, inclusive) of the folded test function in a send.rs."""
    return test_fn_range_of_lines(path.read_text(errors="replace").split("\n"))


def delete_test_fn(txt: str) -> tuple[str, int]:
    """Remove the folded test function (decorator + body) from the source text."""
    rng = test_fn_range_of_lines(txt.split("\n"))
    if rng is None:
        raise SystemExit("test function anchor not found for the missing-test control")
    start, end = rng
    lines = txt.split("\n")
    return "\n".join(lines[:start - 1] + lines[end:]), end - start + 1


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--repo", type=Path, required=True, help="worktree root (source of truth)")
    ap.add_argument("--crate", type=Path, required=True)
    ap.add_argument("--folded-owner", type=Path, required=True)
    ap.add_argument("--unfolded-owner", type=Path, default=None,
                    help="archived pre-fold owner patch; defaults to the vendor copy (70-patch state)")
    ap.add_argument("--fixture-patch", type=Path, default=None,
                    help="archived fixture patch used by the reverse-body control; defaults to vendor")
    ap.add_argument("--work", type=Path, required=True, help="scratch dir this script owns")
    ap.add_argument("--cargo-dir", type=Path, default=None,
                    help="throwaway worktree copy for arm C (must not be the repo)")
    ap.add_argument("--cargo-target-dir", type=Path, default=None,
                    help="dedicated CARGO_TARGET_DIR for arm C")
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--skip-cargo", action="store_true",
                    help="omit arms C/D (compile tier); the byte arms still run")
    ap.add_argument("--cargo-timeout", type=int, default=2400)
    ap.add_argument("--sample-runs", type=int, default=12,
                    help="runs per sampled arm (C1 and C0b): the sequence literals meet a per-process "
                         "random SeqNo seed, so one exit code proves nothing either way")
    args = ap.parse_args()

    repo = args.repo.resolve()
    vendor = repo / "vendor/str0m"
    crate = args.crate.expanduser().absolute()
    folded = args.folded_owner.expanduser().absolute()
    unfolded = (args.unfolded_owner or vendor / OWNER).expanduser().absolute()
    fixture_src = (args.fixture_patch or vendor / FIXTURE).expanduser().absolute()
    chain = chain_of(vendor)
    files = touched_set(vendor)
    work = args.work.expanduser().absolute()
    work.mkdir(parents=True, exist_ok=True)

    if folded == unfolded:
        raise SystemExit("--folded-owner and --unfolded-owner must be different files")
    receipt: dict = {"identity": {
        "repo_head": run(["git", "rev-parse", "HEAD"], repo)[1].strip(),
        "vendor_SOURCE_json_sha256": sha(vendor / "SOURCE.json"),
        "crate_sha256": sha(crate),
        "folded_owner_sha256": sha(folded),
        "unfolded_owner_sha256": sha(unfolded),
        "vendor_owner_patch_sha256": sha(vendor / OWNER),
        "vendor_owner_is_folded_bytes": sha(vendor / OWNER) == sha(folded),
        "fixture_patch_sha256": sha(fixture_src) if fixture_src.is_file() else None,
        "owner_position": chain.index(OWNER) + 1 if OWNER in chain else None,
        "fixture_position": chain.index(FIXTURE) + 1 if FIXTURE in chain else None,
        "fixture_in_declared_chain": FIXTURE in chain,
        "chain_length": len(chain), "toolchain": run(["rustc", "-V"], repo)[1].strip(),
        "test_path": TEST_PATH,
    }}
    RUNTIME["receipt"] = receipt
    RUNTIME["out"] = args.out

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

    def send_rs_has_test(tree: Path) -> bool:
        p = tree / SEND_RS
        return p.is_file() and TEST_FN in p.read_text(errors="replace")

    # Baseline of the source of truth, taken before any arm can touch it: arm D compares
    # against this snapshot rather than against the same live path it is hashing.
    ledger = ("SOURCE.json", "PATCHES.md")
    vendor_before = {f: sha(vendor / f) for f in sorted(files)}
    vendor_before |= {f: sha(vendor / f) for f in ledger if (vendor / f).is_file()}
    status_before = run(["git", "-C", str(repo), "status", "--porcelain"])[1].strip().splitlines()

    # ---------------- arm A: folded series --------------------------------
    a_chain = [c for c in chain if c != FIXTURE]
    tree_a, steps_a = replay(crate, work / "armA", vendor, a_chain, replace={OWNER: folded})
    cmp_a = compare(tree_a)
    receipt["arm_A_folded_series"] = {
        "series_length": len(a_chain),
        "applied_steps": len(steps_a),
        "aborted": any(s.get("apply_exit") for s in steps_a),
        "failed_steps": [s for s in steps_a if s.get("apply_exit")],
        "comparison": {k: v for k, v in cmp_a.items() if k != "per_file"},
        "per_file": cmp_a["per_file"],
        "fixture_patch_present_in_series": FIXTURE in a_chain,
        "test_function_in_tree": send_rs_has_test(tree_a),
        "replayed_send_rs_sha256": sha(tree_a / SEND_RS) if (tree_a / SEND_RS).is_file() else None,
    }

    # ---------------- arm B: fixture dropped, owner NOT folded ------------
    tree_b, steps_b = replay(crate, work / "armB", vendor, a_chain, replace={OWNER: unfolded})
    cmp_b = compare(tree_b)
    drc, dout, _ = run(["diff", "-u", SEND_RS, str(vendor / SEND_RS)], cwd=tree_b)
    rng_b = test_fn_range(tree_b / SEND_RS)
    hunks = re.findall(r"^@@ -(\d+)(?:,(\d+))? \+\d+", dout, re.M)
    inside = bool(rng_b) and bool(hunks) and all(
        rng_b[0] - 6 <= int(s) and int(s) + int(c or "1") - 1 <= rng_b[1] + 6 for s, c in hunks)
    receipt["arm_B_unfolded_series"] = {
        "series_length": len(a_chain),
        "applied_steps": len(steps_b),
        "aborted": any(s.get("apply_exit") for s in steps_b),
        "comparison": {k: v for k, v in cmp_b.items() if k != "per_file"},
        "send_rs_diff_exit": drc,
        "send_rs_diff": dout[:6000],
        "hunks": [{"minus_start": int(s), "minus_count": int(c or "1")} for s, c in hunks],
        "test_function_line_span_in_unfolded_tree": list(rng_b) if rng_b else None,
        "diff_is_confined_to_the_test_body": inside,
        "expected_red": cmp_b["differing"] == [SEND_RS],
    }

    # ---------------- arm C: compile tier + arm D -------------------------
    if not args.skip_cargo:
        cargo_dir = (args.cargo_dir or work / "cargo-tree").expanduser().absolute()
        target_dir = (args.cargo_target_dir or work / "target").expanduser().absolute()
        if str(cargo_dir).startswith(str(repo) + os.sep) or cargo_dir == repo:
            raise SystemExit("refusing to run the compile arms inside the repo")
        target_dir.mkdir(parents=True, exist_ok=True)
        prc, _, perr = run(["rsync", "-a", "--delete", "--exclude", "target", "--exclude", ".git",
                            str(repo) + "/", str(cargo_dir) + "/"])
        if prc:
            raise SystemExit("rsync of worktree failed rc=%s %s" % (prc, perr[:400]))
        vdst = cargo_dir / "vendor/str0m"
        # the copy must BE the arm-A replay, file for file, inside the package scope
        replay_rows = {str(p.relative_to(tree_a)): p for p in tree_a.rglob("*") if p.is_file()}
        copied, mismatched, vendor_only = [], [], []
        for p in sorted(vdst.rglob("*")):
            if not p.is_file():
                continue
            rel = str(p.relative_to(vdst))
            if rel in replay_rows:
                if p.read_bytes() != replay_rows[rel].read_bytes():
                    shutil.copyfile(replay_rows[rel], p)
                    copied.append(rel)
            elif not (rel.endswith(".patch") or rel in {"SOURCE.json", "PATCHES.md", ".gitignore"}):
                vendor_only.append(rel)
        # Files the published crate carries but the vendored tree does not: workspace sub-crates and
        # the artefacts vendor/str0m/.gitignore keeps out. Anything outside both lists is real drift.
        gi = vdst / ".gitignore"
        patterns = [ln.strip() for ln in gi.read_text().splitlines()
                    if ln.strip() and not ln.startswith("#")] if gi.is_file() else []

        def ignored(rel: str) -> bool:
            name = Path(rel).name
            for pat in patterns:
                if pat.startswith("*") and name.endswith(pat[1:]):
                    return True
                if pat.endswith("/") and rel.startswith(pat.rstrip("/") + "/"):
                    return True
                if pat == name or rel == pat or rel.startswith(pat + "/"):
                    return True
            return False

        replay_only = sorted(r for r in replay_rows if not (vdst / r).is_file())
        replay_only_ignored = [r for r in replay_only
                               if r.startswith(("crates/", "crypto/", "examples/", "fuzz/",
                                                ".github/", "subzero/", "stun/", "turn/"))
                               or ignored(r)]
        replay_only = [r for r in replay_only if r not in replay_only_ignored]
        post = []
        for p in sorted(vdst.rglob("*")):
            rel = str(p.relative_to(vdst))
            if p.is_file() and rel in replay_rows and p.read_bytes() != replay_rows[rel].read_bytes():
                post.append(rel)
        # mtime guard: rsync carries the repo's mtimes, which can be *older* than the artefacts a
        # previous run left in the dedicated target dir. Cargo then judges the crate fresh and runs a
        # stale test binary - that is exactly how run 3's C0 came back red on pristine bytes. Touching
        # the file every arm mutates forces the baseline build to see the current source.
        os.utime(vdst / SEND_RS, None)
        mtime_guard = {"touched": str(vdst / SEND_RS),
                       "mtime_after_touch": os.stat(vdst / SEND_RS).st_mtime,
                       "send_rs_sha256": sha(vdst / SEND_RS)}
        env = dict(os.environ)
        env["CARGO_TARGET_DIR"] = str(target_dir)
        env["CARGO_INCREMENTAL"] = "0"
        test_cmd = ["cargo", "test", "--offline", "--locked", "--manifest-path",
                    "vendor/str0m/Cargo.toml", "--lib", "--no-default-features",
                    "--features", "rust-crypto", "--", "--exact", TEST_PATH]
        check_cmd = ["cargo", "check", "--offline", "--locked", "-p", "rtc-media"]
        send = vdst / SEND_RS
        pristine = sha(send)

        def cargo(cmd, tag):
            rc, out, err = run(cmd, cwd=cargo_dir, env=env, timeout=args.cargo_timeout)
            blob = out + "\n" + err
            recomp = [ln.strip() for ln in blob.splitlines()
                      if ln.startswith(("   Compiling str0m ", "    Checking str0m "))]
            return {"tag": tag, "cmd": " ".join(str(c) for c in cmd), "exit": rc,
                    "selection": selection(out, err), "key_lines": key_lines(blob),
                    "str0m_recompiled": bool(recomp), "recompile_lines": recomp[:4],
                    "stdout_tail": out[-1500:], "stderr_tail": err[-3000:]}

        c0 = cargo(test_cmd, "C0_baseline_folded")
        controls = []
        RUNTIME["controls"] = controls
        RUNTIME["cargo_dir"] = str(cargo_dir)

        def mutate(name, expect, mutate_fn, cmd=None, note="", prior_claim=None):
            """Apply a literal source edit, observe the outcome, revert, hash-verify the revert.

            The mutated file is never read back: the pre-mutation text is held in memory and
            restored from it, and the revert is verified by sha256 only.
            """
            before = sha(send)
            txt = send.read_text(encoding="utf-8")
            new_txt = mutate_fn(txt)
            assert new_txt != txt, f"{name}: mutation was a no-op"
            send.write_text(new_txt, encoding="utf-8")
            mutated = sha(send)
            res = cargo(cmd or test_cmd, name)
            send.write_text(txt, encoding="utf-8")
            reverted = sha(send) == before == pristine
            if cmd is None:                      # cargo test arm: exit *or* lost selection is red
                reddened = res["exit"] != 0 or not res["selection"]["selected_ok"]
            else:                                # cargo check arm: only a non-zero exit is red
                reddened = res["exit"] != 0
            if expect == "red":
                verdict_ok = reddened
            elif expect == "green":
                verdict_ok = not reddened
            elif expect == "measure":            # the arm records an inherited claim, passes either way
                verdict_ok = True
            else:
                raise SystemExit("unknown expectation " + expect)
            controls.append({
                "name": name, "expect": expect, "note": note,
                "prior_claim": prior_claim,
                "went_red_as_predicted": reddened,
                "prior_claim_supported_by_measurement": (reddened if prior_claim else None),
                "verdict_matches_expectation": verdict_ok,
                "pre_mutation_sha256": before, "mutated_sha256": mutated,
                "reverted_sha256": sha(send) if reverted else "MISMATCH",
                "revert_verified_by_sha256": reverted,
                "mutation_diff": "".join(list(difflib.unified_diff(
                    txt.splitlines(keepends=True), new_txt.splitlines(keepends=True),
                    "folded", name, n=1))[:40])[:2000],
                "went_red": reddened, "observed": res, "verdict_ok": verdict_ok,
            })
            return res

        def sampled(name, mutate_fn, runs, expect, note="", prior_claim=None):
            """Run the same built binary `runs` times, with the edit applied (mutate_fn) or not (None).

            mutate_fn=None means the pristine folded body. Revert is sha256-verified; the mutated file
            is never read back. `expect` is ">=1_red" or "all_green".
            """
            before = sha(send)
            txt = send.read_text(encoding="utf-8")
            new_txt = mutate_fn(txt) if mutate_fn else txt
            if mutate_fn:
                assert new_txt != txt, f"{name}: mutation was a no-op"
                send.write_text(new_txt, encoding="utf-8")
            mutated = sha(send)
            obs = [cargo(test_cmd, f"{name}#{n + 1}") for n in range(runs)]
            if mutate_fn:
                send.write_text(txt, encoding="utf-8")
            reverted = sha(send) == before == pristine
            reds = sum(1 for o in obs if o["exit"] != 0 or not o["selection"]["selected_ok"])
            verdict_ok = reds >= 1 if expect == ">=1_red" else reds == 0
            controls.append({
                "name": name, "expect": expect, "note": note, "prior_claim": prior_claim,
                "runs": len(obs), "red_runs": reds, "green_runs": len(obs) - reds,
                "run_outcomes": [{"tag": o["tag"], "exit": o["exit"],
                                   "result": (o["selection"] or {}).get("result_line")} for o in obs],
                "verdict_matches_expectation": verdict_ok,
                "pre_mutation_sha256": before, "mutated_sha256": mutated,
                "reverted_sha256": sha(send) if reverted else "MISMATCH",
                "revert_verified_by_sha256": reverted,
                "mutation_diff": ("".join(list(difflib.unified_diff(
                    txt.splitlines(keepends=True), new_txt.splitlines(keepends=True),
                    "folded", name, n=1))[:40])[:2000]) if mutate_fn else "",
                "observed": obs[-1], "verdict_ok": verdict_ok,
            })
            return obs

        # C1: literal reverse of the fold's fixture half (hard-coded sequence numbers back).
        # Sampled, not single-shot: the body asserts against 1000/1004/1003/1005 while str0m seeds
        # SeqNo::default() randomly in (1, 2^15-1) (src/rtp/id.rs:311), so one exit code says nothing -
        # measured at logs/fold_c1_seed_flake.log, where byte-identical mutations gave RED in one run
        # and GREEN in another. The arm is scored on the split across `--sample-runs` runs of the same
        # built binary: >=1 red proves the literal body is not a reliable pass, 0 red would mean the
        # fold's literals carry nothing.
        n_runs = max(1, int(args.sample_runs))
        sampled("C0b_folded_body_determinism", None, n_runs, "all_green",
                note="the retained (folded) body derives its sequence literals from next_seq_no(), so it "
                     f"must pass {n_runs}/{n_runs} times against one random seed per process; a folded "
                     "body that only passes by luck would make every red control below meaningless")

        def rev_body(t):
            return (t.replace("        let base = *stream.next_seq_no();\n", "", 1)
                     .replace("base.into(), 30000", "1000.into(), 30000", 1)
                     .replace("(base + 4).into(),", "1004.into(),", 1)
                     .replace("(base + 3).into(),", "1003.into(),", 1)
                     .replace("base + 5,", "1005,", 1))
        sampled("C1_reverse_folded_test_body", rev_body, n_runs, ">=1_red",
                note="the un-folded body the retired fixture left behind: with a per-process random "
                     "SeqNo seed the hard-coded literals cannot be a reliable pass, so the arm requires "
                     f"at least one red in {n_runs} runs and records the split")

        # C2: flipped assertion constant inside the folded body.
        def flip(t):
            return t.replace("*stream.next_seq_no(),\n            base + 5,",
                             "*stream.next_seq_no(),\n            base + 4,", 1)
        mutate("C2_flipped_assertion_constant", "red", flip,
               note="proves the runner really executed the folded body, not a cached pass")

        # C3: the test function removed -> the harness must fail to select it.
        mutate("C3_missing_test_function", "red", lambda s: delete_test_fn(s)[0],
               note="a bare/wrong filter is only detectable if absence reddens the arm")

        # C4: upstream visibility restored in the folded copy. The inherited claim from the earlier
        # attempt was that the folded test then fails to build. Measured here instead of assumed:
        # the test lives in `#[cfg(test)] mod test` inside the same crate, so pub(crate) is still
        # visible to it and the arm is expected to stay green. The widening is load-bearing at the
        # workspace tier, which is what C5 measures.
        def priv(t):
            assert PUB_SIG in t, "folded tree does not carry `pub fn next_seq_no`"
            assert CRATE_SIG not in t
            return t.replace(PUB_SIG, CRATE_SIG, 1)
        mutate("C4_upstream_visibility_in_vendor_test", "measure", priv,
               prior_claim="restoring `pub(crate) fn next_seq_no` makes the folded test fail to build",
               note="vendor-tier visibility control; the in-crate test module can call pub(crate) items")

        # C5: the same edit seen through the real workspace dependency graph.
        base_check = cargo(check_cmd, "C5a_rtc_media_check_pristine")
        c5_ok_base = base_check["exit"] == 0
        mutate("C5b_rtc_media_check_with_upstream_visibility", "red", priv, cmd=check_cmd,
               note="vendor/str0m is a path dependency through [patch.crates-io]; an edit outside "
                    "the workspace would be invisible here, which is why this copy is the workspace")

        # C6/C7: the folded test must bind the owner patch's two production changes, not just its name.
        SEQ_GATE = ("        if self.seq_no <= seq_no {\n"
                    "            self.seq_no = (*seq_no).saturating_add(1).into();\n"
                    "        }\n")
        CLOCK_GUARD = ("        if self.last_rtp_write_seq.is_none_or(|last| seq_no >= last) {\n"
                       "            self.rtp_and_wallclock = Some((time, wallclock));\n"
                       "            self.last_rtp_write_seq = Some(seq_no);\n"
                       "        }\n")

        def no_gate(t):
            assert SEQ_GATE in t
            return t.replace(SEQ_GATE, "", 1)
        mutate("C6_owner_sequence_gate_removed", "red", no_gate,
               note="without the reservation gate the counter never advances, so `base + 5` cannot hold")

        def upstream_clock(t):
            assert CLOCK_GUARD in t
            return t.replace(CLOCK_GUARD, "        self.rtp_and_wallclock = Some((time, wallclock));\n", 1)
        mutate("C7_upstream_clock_anchor_restored", "red", upstream_clock,
               note="an unconditional anchor write lets the late repair rewind sender reports, which is "
                    "the regression the folded test asserts against")

        after = sha(send)

        receipt["arm_C_compile_tier"] = {
            "cargo_dir": str(cargo_dir), "cargo_target_dir": str(target_dir),
            "copy_is_the_arm_A_replay": {
                "files_rsynced_from_repo": True, "overlay_files_copied": copied,
                "overlay_files_copied_count": len(copied),
                "vendor_only_non_ledger_files": vendor_only,
                "replay_only_files_classified_out_of_package_scope": len(replay_only_ignored),
                "replay_only_unexpected_files": replay_only,
                "still_mismatching_after_overlay": post,
                "byte_equal_after_overlay": not post and not replay_only,
                "package_scope_files_compared": len(replay_rows) - sum(
                    1 for r in replay_rows if r.startswith(("crates/", "crypto/", "examples/",
                                                            "fuzz/", ".github/", "subzero/"))),
            },
            "mtime_guard": mtime_guard,
            "C0_baseline_folded": c0,
            "controls": controls,
            "C5a_rtc_media_check_pristine": base_check,
            "C5a_must_be_green": c5_ok_base,
            "send_rs_pristine_sha256": pristine,
            "send_rs_sha256_after_all_controls": after,
            "all_controls_reverted_by_sha256": all(c["revert_verified_by_sha256"] for c in controls)
            and after == pristine,
            "controls_ok": all(c["verdict_ok"] for c in controls),
            "controls_measured": [c["name"] for c in controls],
        }
        # ---------------- arm D: source of truth untouched ----------------
        drift = [f for f, d in vendor_before.items()
                 if f in files and (not (vendor / f).is_file() or sha(vendor / f) != d)]
        ledger_drift = [f for f, d in vendor_before.items()
                        if f in ledger and (not (vendor / f).is_file() or sha(vendor / f) != d)]
        status = run(["git", "-C", str(repo), "status", "--porcelain"])[1].strip().splitlines()
        # the throwaway copy must not have been re-pointed at the source of truth
        copy_send = vdst / SEND_RS
        receipt["arm_D_source_of_truth"] = {
            "baseline_snapshot_files": len(vendor_before),
            "baseline_taken_before_arms": True,
            "vendor_tree_drift": drift, "ledger_drift": ledger_drift,
            "vendor_send_rs_sha256": sha(vendor / SEND_RS),
            "cargo_copy_send_rs_sha256": sha(copy_send) if copy_send.is_file() else None,
            "cargo_copy_equals_vendored_send_rs": copy_send.is_file()
            and sha(copy_send) == sha(vendor / SEND_RS),
            "cargo_copy_is_hardlink_free_path": str(cargo_dir) != str(repo),
            "worktree_status_lines_before": len(status_before),
            "worktree_status_lines_after": len(status),
            "cargo_copy_path_outside_repo": not str(cargo_dir).startswith(str(repo)),
            "worktree_status_after_arms": status[:20],
            "worktree_vendor_str0m_status": [s for s in status if "vendor/str0m" in s][:20],
            "clean": not drift and not ledger_drift,
        }

    ok = (cmp_a["all_identical"] and not receipt["arm_A_folded_series"]["aborted"]
          and receipt["arm_A_folded_series"]["test_function_in_tree"]
          and receipt["arm_A_folded_series"]["fixture_patch_present_in_series"] is False
          and receipt["arm_B_unfolded_series"]["expected_red"]
          and receipt["arm_B_unfolded_series"]["send_rs_diff_exit"] == 1)
    if not args.skip_cargo:
        cc = receipt["arm_C_compile_tier"]
        ok = ok and cc["C0_baseline_folded"]["exit"] == 0 \
            and cc["C0_baseline_folded"]["str0m_recompiled"] \
            and cc["C0_baseline_folded"]["selection"]["selected_ok"] \
            and cc["copy_is_the_arm_A_replay"]["byte_equal_after_overlay"] \
            and cc["controls_ok"] and cc["C5a_must_be_green"] \
            and cc["all_controls_reverted_by_sha256"] \
            and receipt["arm_D_source_of_truth"]["clean"]
    receipt["verdict"] = "PASS" if ok else "FAIL"
    receipt["scope"] = ("Byte-exact replay of the published .crate through the folded series plus the "
                        "compile-tier run of one named str0m unit test and one dependent-crate check. "
                        "No network, no runtime/interop acceptance, no verdict on the other patches.")
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(receipt, indent=1) + "\n", encoding="utf-8")
    c = receipt["arm_C_compile_tier"] if not args.skip_cargo else {}
    print("%s armA_identical=%s/%s aborted=%s test_in_tree=%s | armB_differing=%s | "
          "armC_c0=%s controls=%s/%s c5a=%s | armD_clean=%s" % (
              receipt["verdict"], cmp_a["identical"], cmp_a["touched_files"],
              receipt["arm_A_folded_series"]["aborted"],
              receipt["arm_A_folded_series"]["test_function_in_tree"],
              receipt["arm_B_unfolded_series"]["comparison"]["differing"],
              c.get("C0_baseline_folded", {}).get("exit"),
              sum(1 for x in c.get("controls", []) if x["verdict_ok"]),
              len(c.get("controls", [])),
              c.get("C5a_must_be_green"),
              receipt.get("arm_D_source_of_truth", {}).get("clean")))
    return 0 if ok else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except SystemExit:
        raise
    except BaseException as exc:
        import traceback
        r = RUNTIME.get("receipt")
        if r is not None:
            r["verdict"] = "ERROR"
            r["error"] = {"type": type(exc).__name__, "detail": str(exc)[:600],
                          "traceback_tail": traceback.format_exc().strip().splitlines()[-6:],
                          "controls_recorded": [c.get("name") for c in RUNTIME.get("controls", [])]}
            out = RUNTIME.get("out")
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(json.dumps(r, indent=1) + "\n", encoding="utf-8")
            print("ERROR %s: %s" % (type(exc).__name__, str(exc)[:300]), file=sys.stderr)
        raise
