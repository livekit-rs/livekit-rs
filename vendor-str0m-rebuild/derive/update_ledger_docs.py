#!/usr/bin/env python3
"""C114-d deliverable 4: write the fold's measured dispositions into vendor/str0m/PATCHES.md.

Nothing here is typed by hand from memory: every number in the section and in the renumbered index table
is read back from the receipts the derives produced (fold_make.json, the fold proof receipt, the
retirement receipt, the post-retirement rebuild receipt). The script

  * inserts a `## C114-d: ...` section directly before `## Declared patch index`,
  * adds the retired fixture to the C108/C112 retention-receipts table, so the removal/restored pair
    sits beside the other retires instead of only in the new section,
  * deletes the retired fixture row from the index table and renumbers every surviving row so the
    printed ordinal equals the position in the new `SOURCE.json` chain,
  * updates the sentences that state the table size, the chain length and the list of names that are
    known to the document but not in the chain,
  * prints the sampled C0b/C1 figures rather than a single run, because the fixture's sequence literals
    meet a per-process random `SeqNo` seed.

Idempotent: it refuses to run twice on the same tree (the section is a unique marker) and it aborts
before writing if any row ordinal would disagree with the declared chain.

Usage:
  python3 derive/update_ledger_docs.py --repo <wt> --proof receipts/fold_proof_full.json \
      --make receipts/fold_make.json --retire receipts/retire_fixture.json \
      --rebuild receipts/rebuild_after_retire.json [--apply]
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

OWNER = "av1-original-packet-send-padding-and-clock.patch"
FIXTURE = "original-packet-sender-reserved-counter-fixture.patch"
MARK = "## C114-d: the sender-test fixture folds into its owner patch"


def sha(p: Path) -> str:
    import hashlib
    h = hashlib.sha256()
    h.update(p.read_bytes())
    return h.hexdigest()


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--repo", type=Path, required=True)
    ap.add_argument("--proof", type=Path, required=True)
    ap.add_argument("--make", type=Path, required=True)
    ap.add_argument("--retire", type=Path, required=True)
    ap.add_argument("--rebuild", type=Path, required=True)
    ap.add_argument("--gate", type=Path, default=None,
                    help="scripts/check-str0m-reconstruction.py stdout for the 69-patch chain")
    ap.add_argument("--apply", action="store_true")
    args = ap.parse_args()

    repo = args.repo.resolve()
    md_path = repo / "vendor/str0m/PATCHES.md"
    md = md_path.read_text(encoding="utf-8")
    if MARK in md:
        raise SystemExit("PATCHES.md already carries the C114-d section; refusing to duplicate it")
    proof = json.loads(args.proof.read_text(encoding="utf-8"))
    make = json.loads(args.make.read_text(encoding="utf-8"))
    retire = json.loads(args.retire.read_text(encoding="utf-8"))
    rebuild = json.loads(args.rebuild.read_text(encoding="utf-8"))
    gate = json.loads(args.gate.read_text(encoding="utf-8")) if args.gate else None
    if proof.get("verdict") != "PASS" or make.get("verdict") != "PASS":
        raise SystemExit("refusing to publish dispositions from a non-PASS proof")

    a, b, c = (proof["arm_A_folded_series"], proof["arm_B_unfolded_series"],
               proof["arm_C_compile_tier"])
    d = proof["arm_D_source_of_truth"]
    ctrl = {x["name"]: x for x in c["controls"]}

    def line(name):
        o = ctrl[name]["observed"]
        return o["selection"]["result_line"] or (o["key_lines"][0] if o["key_lines"] else "no output")

    rustc = next((l for l in ctrl["C5b_rtc_media_check_with_upstream_visibility"]["observed"]
                  ["key_lines"] if l.startswith("error[")), None)
    if not rustc:
        tail = ctrl["C5b_rtc_media_check_with_upstream_visibility"]["observed"]["stderr_tail"]
        rustc = next((ln.strip() for ln in tail.splitlines() if "error[E" in ln), "not captured")
    rustc = rustc.replace("`", "'")  # the row already wraps it in a code span

    cmp_a, cmp_b = a["comparison"], b["comparison"]
    source = json.loads((repo / "vendor/str0m/SOURCE.json").read_text(encoding="utf-8"))
    owner_key = next(k for k, v in source.items()
                     if isinstance(v, dict) and v.get("patch") == OWNER)
    owner_status = source[owner_key]["status"]
    owner_fold_measured = source[owner_key].get("fold", {}).get("measured", "not recorded")
    section = f"""{MARK}

`{FIXTURE}` ({retire['chain_before']}-patch chain, position {retire['fixture_position_before']}) is retired. Its whole
content was a rewrite of the body of the `#[test]` fn that `{OWNER}` adds, plus reliance on
that patch's `pub fn next_seq_no`, so it is now carried inside that patch. The delivered chain is
**{retire['chain_after']} patches over the same {rebuild['comparison']['touched_files']} patched files** built from the
{rebuild['unpacked']['file_count']}-file published crate, and the replay still lands byte-exact on the
vendored tree.

**The folded patch is constructed, not authored.**
`vendor-str0m-rebuild/derive/make_folded_owner.py` unpacks
`str0m-0.24.1.crate` (sha256 `{make['identity']['crate_sha256'][:12]}…`), applies chain positions
1..{make['identity']['owner_position'] - 1} and snapshots that tree as `a`
(`src/streams/send.rs` `{make['snapshots']['a']['send_rs_sha256'][:12]}…`); it then applies the old
#47 and #49 on a copy and snapshots it as `b` (`{make['snapshots']['b']['send_rs_sha256'][:12]}…`).
The delivered patch is literally

```
{make['generation']['command']}
```

with the BSD `diff` timestamp suffix trimmed off the `--- `/`+++ ` header lines so the shape matches the
rest of the chain (`{make['generation']['diff_raw_sha256'][:12]}…` ->
`{make['generation']['diff_normalized_sha256'][:12]}…`; {make['generation']['header_normalisation']}). Output:
`vendor-str0m-rebuild/inputs/{Path(make['output']['path']).name}`, `{make['output']['bytes']}` bytes,
sha256 `{make['output']['sha256']}`, {make['selfcheck']['hunks']} hunks over
{len(make['selfcheck']['a_vs_b_changed_files'])} file ({', '.join(make['selfcheck']['a_vs_b_changed_files'])}).
The self-check in the same receipt replays that one file onto a fresh copy of `a` and compares every tree
file with `b`: `reproduces_b_byte_exact: {make['selfcheck']['reproduces_b_byte_exact']}`, so appliability at
position {make['identity']['owner_position']} is measured, not asserted. The hand-written first attempt
(sha256 `{make['output']['replaced']['sha256'][:12] if make['output']['replaced']['sha256'] else 'n/a'}…`)
aborted `git apply --check` at position 47; `vendor-str0m-rebuild/receipts/fold_proof_nocargo.json`
keeps that FAIL as the counter-example that motivated this construction.

| arm | claim | measured |
| --- | --- | --- |
| A | upstream + 1..46 + folded #47 + the rest, fixture dropped | `{cmp_a['identical']}/{cmp_a['touched_files']}` patch-touched files identical, `{a['applied_steps']}` steps applied, `aborted: {a['aborted']}`, test function present in `src/streams/send.rs`: {a['test_function_in_tree']} |
| B | same series, owner NOT folded (archived pre-fold patch) | expected red: only `{', '.join(cmp_b['differing'])}` differs, and both hunks ({', '.join(str(h['minus_start']) for h in b['hunks'])}) fall inside the test's own line span {b['test_function_line_span_in_unfolded_tree']} |
| C0 | the folded tree compiles and the named test runs | exit {c['C0_baseline_folded']['exit']}: `{c['C0_baseline_folded']['selection']['result_line']}` for `--exact streams::send::test::explicit_original_packet_holes_and_late_repair_preserve_sender_clock_anchor` (the str0m lib carries {c['C0_baseline_folded']['selection']['filtered_out']} other tests, which is what the `filtered out` column reports; selection is proved by the named test line plus `1 passed; 0 failed`) |
| C0b | the folded body is not seed-lucky | {ctrl['C0b_folded_body_determinism']['green_runs']}/{ctrl['C0b_folded_body_determinism']['runs']} runs green on the unedited tree (`red_runs: {ctrl['C0b_folded_body_determinism']['red_runs']}`), so the C0 verdict is a property of the tree and not of one `SeqNo` seed |
| C1 | reverse the fold's test-body half -> red | {ctrl['C1_reverse_folded_test_body']['red_runs']}/{ctrl['C1_reverse_folded_test_body']['runs']} runs red (last one exit {ctrl['C1_reverse_folded_test_body']['observed']['exit']}: `{line('C1_reverse_folded_test_body')}`). The literal this arm restores compares the sequence numbers it generated against a per-process random `SeqNo::default()` seed (`src/rtp/id.rs:311`), so it is *sometimes* green and a single run cannot discriminate; the arm is scored on "at least one red in {ctrl['C1_reverse_folded_test_body']['runs']}" and `vendor-str0m-rebuild/logs/fold_c1_seed_flake.log` keeps the two opposite outcomes recorded at the identical mutation digest that motivated the change |
| C2 | flip one assertion constant -> red | exit {ctrl['C2_flipped_assertion_constant']['observed']['exit']}: `{line('C2_flipped_assertion_constant')}` |
| C3 | delete the test function -> the harness must notice | exit {ctrl['C3_missing_test_function']['observed']['exit']} with `{line('C3_missing_test_function')}`: 0 passed, so a bare or wrong filter cannot pass this arm |
| C4 | vendor-tier visibility control | **prior claim falsified**: restoring `pub(crate) fn next_seq_no` leaves the test green ({ctrl['C4_upstream_visibility_in_vendor_test']['observed']['exit']} / `{line('C4_upstream_visibility_in_vendor_test')}`), because the test lives in the same crate's `#[cfg(test)] mod test`. The `pub` widening is load-bearing at the workspace tier, not the vendor tier |
| C5 | the same edit through the real dependency graph | `cargo check -p rtc-media` pristine exit {c['C5a_rtc_media_check_pristine']['exit']} (the control that must pass) -> with the edit exit {ctrl['C5b_rtc_media_check_with_upstream_visibility']['observed']['exit']}, `{rustc}` |
| C6 | remove the owner patch's sequence reservation gate -> red | exit {ctrl['C6_owner_sequence_gate_removed']['observed']['exit']}: `{line('C6_owner_sequence_gate_removed')}` |
| C7 | restore upstream's unconditional clock anchor write -> red | exit {ctrl['C7_upstream_clock_anchor_restored']['observed']['exit']}: `{line('C7_upstream_clock_anchor_restored')}` |
| D | source of truth never moved | {d['baseline_snapshot_files']} files snapshotted before the arms, drift `{d['vendor_tree_drift']}`, ledger drift `{d['ledger_drift']}`, cargo copy at `{c['cargo_dir']}` outside the repo |

Every C control is a literal text edit of `vendor/str0m/src/streams/send.rs` inside the throwaway copy,
recorded as a unified diff in the receipt, and every one of them hash-verified back to
`{c['send_rs_pristine_sha256'][:12]}…` (`all_controls_reverted_by_sha256:
{c['all_controls_reverted_by_sha256']}`). The copy was proved to *be* the arm-A replay before anything was
compiled: `{c['copy_is_the_arm_A_replay']['overlay_files_copied_count']}` files needed copying over the
rsync'd worktree and `{len(c['copy_is_the_arm_A_replay']['still_mismatching_after_overlay'])}` mismatched after
(`byte_equal_after_overlay: {c['copy_is_the_arm_A_replay']['byte_equal_after_overlay']}`).

Receipt: `vendor-str0m-rebuild/receipts/{args.proof.name}`
(sha256 `{sha(args.proof)}`), construction receipt
`vendor-str0m-rebuild/receipts/{args.make.name}` (sha256 `{sha(args.make)}`).

**Retirement.** `vendor-str0m-rebuild/derive/retire_fixture_patch.py` replaced the #47 patch bytes with
the folded file, deleted the fixture patch, and removed the filename from
`{retire['lists_scrubbed_count']}` `sequential_patches` lists (every entry prefix at or past the fold point),
so `SOURCE.json` went `{retire['SOURCE_json_sha256_before'][:12]}…` ->
`{retire['SOURCE_json_sha256_after'][:12]}…` at chain length {retire['chain_before']} ->
{retire['chain_after']}. `vendor_patch_register.py` re-derived on the new chain:
`{rebuild['comparison']['touched_files']}` files, `{rebuild['comparison']['identical']}` identical,
`undocumented_drift: {len(rebuild['comparison']['undocumented_drift'])}`,
`all_identical: {rebuild['comparison']['all_identical']}`
(`vendor-str0m-rebuild/receipts/{args.rebuild.name}`, sha256 `{sha(args.rebuild)}`).{
    (" The repository gate `python3 scripts/check-str0m-reconstruction.py` exits 0 on the "
     f"{retire['chain_after']}-patch chain with `exact_file_count: {gate['exact_file_count']}` and "
     f"`source_sha256: {gate['source_sha256'][:12]}…`; "
     "`vendor-str0m-rebuild/logs/gate_reproduction.log` records a second, independent invocation on a "
     "linked worktree whose stdout is byte-identical to the filed receipt, together with the "
     "`--reference-dir` that worktree needs and the non-fatal pyenv `blake2*` stderr noise."
     ) if gate else ""}

No behaviour disposition is claimed for any other patch by this section: the arms above measure the fold
and the retired filename only.

**Where this sits in the move-back classification.** The fixture was class A in the weakest sense the
word is used in this file: it added no behaviour the product consumes, only a `#[test]` body and a
dependency on `{OWNER}`'s `pub fn next_seq_no`. Retiring it therefore removes an input rather than
moving a behaviour into `rtc-media`, and it is the reason the C111-b/C112-b precedents ("a patch whose
lever already exists in released API is droppable") do not by themselves cover it - the fixture's lever
existed only inside another patch's diff, and the fold is what makes the removal safe.

**What this section does *not* change.** `SOURCE.json` still records
`{owner_key}` as `{owner_status}`, and the C114-d arms above do not justify a different word: they
establish that the folded patch *applies, and that its test compiles and runs green in isolation*, not
that the AV1 send-padding/clock-anchor behaviour is verified against the fixed Go at the runtime tier.
Re-cutting that status string would move the `SOURCE.json` digest
(`{retire['SOURCE_json_sha256_after'][:12]}…`) that
`receipts/fold_proof_after_retire.json`, `receipts/rebuild_after_retire.json` and
`receipts/gate_after_retire.json` were taken against, so the register change is left to the batch that
closes the runtime axis. The same entry's `fold.measured` still names
`{owner_fold_measured}` - the pre-retirement run at the chain-70 head - because
`retire_fixture_patch.py` writes the fold block before the post-retirement proof exists; the run this
section reports is `vendor-str0m-rebuild/receipts/fold_proof_after_retire.json` at the chain-69 head.

"""

    # --- index table: drop the fixture row, renumber the rest ---------------
    chain = max((v["reconstruction"]["sequential_patches"] for v in
                 json.loads((repo / "vendor/str0m/SOURCE.json").read_text(encoding="utf-8")).values()
                 if isinstance(v, dict) and isinstance(v.get("reconstruction"), dict)
                 and "sequential_patches" in v["reconstruction"]), key=len)
    lines = md.split("\n")
    head = next(i for i, ln in enumerate(lines) if ln.startswith("| # | patch | SOURCE.json key"))
    rows, out_rows, i = [], [], head + 2
    while i < len(lines) and lines[i].startswith("|"):
        rows.append(lines[i])
        i += 1
    for ln in rows:
        m = re.match(r"^\|\s*(\d+)\s*\|\s*`([^`]+\.patch)`\s*\|", ln)
        if not m:
            raise SystemExit("unparsable index row: " + ln[:80])
        if m.group(2) == FIXTURE:
            continue
        name = m.group(2)
        if name not in chain:
            raise SystemExit("index row names a patch outside the declared chain: " + name)
        out_rows.append("| %d | `%s` |" % (chain.index(name) + 1, name) +
                        ln.split("| `%s` |" % name, 1)[1])
    missing = [n for n in chain if not any("`%s`" % n in r for r in out_rows)]
    if missing:
        raise SystemExit("chain patches missing from the index table: " + str(missing))
    lines = lines[:head + 2] + out_rows + lines[i:]
    md = "\n".join(lines)

    def replace_once(text: str, old: str, new: str, what: str) -> str:
        n = text.count(old)
        if n != 1:
            raise SystemExit("prose anchor for %s matched %d times, expected 1: %r"
                             % (what, n, old[:70]))
        out = text.replace(old, new)
        if out == text:
            raise SystemExit("prose replacement for %s was a no-op" % what)
        return out

    md = replace_once(
        md,
        "## Declared patch index (C109-e2, renumbered in C111-b and C112-b)",
        "## Declared patch index (C109-e2, renumbered in C111-b, C112-b and C114-d)", "index heading")
    md = replace_once(
        md,
        "The vendor chain is seventy sequential patches over fifty-eight changed files on top of",
        "The vendor chain was seventy sequential patches over fifty-eight changed files "
        f"(C114-d takes it to sixty-nine; the file count is unchanged by the fold) on top of",
        "chain-length sentence")
    md = replace_once(
        md, "## C108/C109/C111/C112 retention receipts",
        "## C108/C109/C111/C112/C114 retention receipts", "retention heading")
    md = replace_once(
        md,
        "table now declares 70. Six names do appear above and are *not* in the chain:",
        f"table now declares {retire['chain_before']}. C114-d folded `{FIXTURE}` into "
        f"`{OWNER}` (its owner) and dropped it, so the table now declares {retire['chain_after']}. "
        "Seven names are known to this document and are *not* in the chain:",
        "table-size and six-name sentence")
    md = replace_once(
        md,
        "`zz-c109-gate-probe.patch` (a gate artefact, not a retained input).",
        "`zz-c109-gate-probe.patch` (a gate artefact, not a retained input) and "
        f"`{FIXTURE}` (carried as index row {retire['fixture_position_before']} until C114-d folded it into "
        f"`{OWNER}`, which the section above measures).",
        "not-in-chain list tail")

    # --- retention receipts table: give the retired fixture its own row -------
    lines = md.split("\n")
    snap_rows = [i for i, ln in enumerate(lines)
                 if ln.startswith("| `snap-answer-requires-local-optin.patch`")]
    if len(snap_rows) != 1:
        raise SystemExit("retention-table anchor matched %d lines, expected 1" % len(snap_rows))
    fixture_row = (
        f"| `{FIXTURE}` (retired in C114-d, folded into its owner) | "
        f"`{source[owner_key]['fold']['folded_patch_sha256']}` | "
        f"chain position {retire['fixture_position_before']} of {retire['chain_before']} carried only the "
        f"rewritten `#[test]` body, so the single-variable removal is the unfolded-owner arm: "
        f"`{', '.join(cmp_b['differing'])}` is the one differing file and the clock-anchor test disappears "
        f"with it (the C3 shape, `{line('C3_missing_test_function')}`) | "
        f"C114-d, {retire['chain_after']}-patch chain: its two hunks now live inside `{OWNER}` "
        f"(`{make['output']['sha256'][:12]}…`), the replay reports "
        f"`{cmp_a['identical']}/{cmp_a['touched_files']}` patch-touched files identical, the folded test "
        f"runs green (C0, exit {c['C0_baseline_folded']['exit']}, "
        f"{ctrl['C0b_folded_body_determinism']['green_runs']}/"
        f"{ctrl['C0b_folded_body_determinism']['runs']} runs) and the reconstruction gate exits `0`"
        + (f" on {gate['exact_file_count']} exact files" if gate else "") + " |")
    lines.insert(snap_rows[0] + 1, fixture_row)
    md = "\n".join(lines)
    anchor = "## Declared patch index (C109-e2, renumbered in C111-b, C112-b and C114-d)"
    idx = md.index(anchor)
    md = md[:idx] + section + md[idx:]

    print("index rows: %d -> %d, declared chain: %d" % (len(rows), len(out_rows), len(chain)))
    if args.apply:
        md_path.write_text(md, encoding="utf-8")
        print("PATCHES.md written, sha256 " + sha(md_path))
    else:
        Path("/private/tmp/c114d-fold/PATCHES.md.proposed").write_text(md, encoding="utf-8")
        print("dry run -> /private/tmp/c114d-fold/PATCHES.md.proposed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
