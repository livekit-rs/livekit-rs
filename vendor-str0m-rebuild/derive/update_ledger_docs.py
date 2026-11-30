#!/usr/bin/env python3
"""C114-d deliverable 4: write the fold's measured dispositions into vendor/str0m/PATCHES.md.

Nothing here is typed by hand from memory: every number in the section and in the renumbered index table
is read back from the receipts the derives produced (fold_make.json, the fold proof receipt, the
retirement receipt, the post-retirement rebuild receipt). The script

  * inserts a `## C114-d: ...` section directly before `## Declared patch index`,
  * deletes the retired fixture row from the index table and renumbers every surviving row so the
    printed ordinal equals the position in the new `SOURCE.json` chain,
  * updates the two sentences that state the table size and the chain length,
  * appends the fixture to the "names that are not in the chain" list with its fold target.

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

    cmp_a, cmp_b = a["comparison"], b["comparison"]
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
cd {make['generation']['command'].split(' && ')[0]} && diff -ruN a b
```

with the BSD `diff` timestamp suffix trimmed off the `--- `/`+++ ` header lines so the shape matches the
rest of the chain ({make['generation']['header_normalisation']}). Output:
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
| C1 | reverse the fold's test-body half -> red | exit {ctrl['C1_reverse_folded_test_body']['observed']['exit']}: `{line('C1_reverse_folded_test_body')}` |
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
     f"`source_sha256: {gate['source_sha256'][:12]}…`.") if gate else ""}

No behaviour disposition is claimed for any other patch by this section: the arms above measure the fold
and the retired filename only.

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
        "`original-peer-connection-started.patch`, so the surviving rows shifted down and the\n"
        "table now declares 70.",
        "`original-peer-connection-started.patch`, so the surviving rows shifted down and the\n"
        f"table now declares {retire['chain_before']}. C114-d folded `{FIXTURE}` into\n"
        f"`{OWNER}` and dropped it from the chain, so the table now declares {retire['chain_after']}.",
        "table-size sentence")
    md = replace_once(
        md,
        "The vendor chain is seventy sequential patches over fifty-eight changed files on top of",
        f"The vendor chain was seventy sequential patches over fifty-eight changed files on top of "
        f"(C114-d takes it to {retire['chain_after']}; the file count is unchanged by the fold):",
        "chain-length sentence")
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
