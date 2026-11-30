#!/usr/bin/env python3
"""C114-d deliverable 3: retire the standalone sender-test fixture by folding it into its owner.

Precondition: derive/fixture_fold_proof.py reported PASS (byte tier + compile tier) for the fold.
Nothing here moves a source file: the vendored tree stays byte-identical, only the *ledger* changes -

  * vendor/str0m/av1-original-packet-send-padding-and-clock.patch takes the bytes of the constructed
    folded patch (inputs/folded-av1-*.patch, sha256 213e98d1...), which already contains the fixture's
    test-body rewrite;
  * vendor/str0m/original-packet-sender-reserved-counter-fixture.patch is deleted;
  * every `sequential_patches` list in SOURCE.json - the per-entry prefix chains, at any nesting depth -
    loses that filename, so the delivered chain is 69 patches instead of 70;
  * the owner entry's declared patch digests and its post-state digest for src/streams/send.rs are
    re-measured from the fold snapshots, and both entries carry a machine-readable fold/retirement block
    naming the receipts that prove the claim.

SOURCE.json is re-serialised with `json.dumps(indent=2, ensure_ascii=True) + "\\n"`, which round-trips the
committed file byte-for-byte (verified before this script was written), so the diff is exactly the edits.

The script refuses to run unless the proof receipt passes, dry-runs by default, and verifies after
--apply that the on-disk patch set equals the declared chain, which is what
`scripts/check-str0m-reconstruction.py` requires.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

OWNER = "av1-original-packet-send-padding-and-clock.patch"
FIXTURE = "original-packet-sender-reserved-counter-fixture.patch"
OWNER_KEY = "av1_original_packet_send_padding_and_clock"
FIXTURE_KEY = "original_packet_sender_reserved_counter_fixture"
OLD_OWNER_SHA = "eb666caeba619dbe44ae2c01f099a6c8fee05c9836c44134ca6e7b29a3e41072"
OLD_FIXTURE_SHA = "b22f232e6a9258d3fe00b3274d98e095229edd786d55c5f66b141f32d1916d87"
FOLDED_SHA = "213e98d102cf633c912764ee39772e69c92f625d4fbd2e8e341010249882501b"
# src/streams/send.rs immediately after the folded owner patch (snapshot b of derive/make_folded_owner.py)
FOLDED_POST_SEND_SHA = "807a83337c73b39db4623404d68106ef192c69fb3d05aeaafa698c1face1d358"


def sha(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for c in iter(lambda: f.read(1 << 20), b""):
            h.update(c)
    return h.hexdigest()


def scrub(node, path="$", hits=None):
    """Remove FIXTURE from every list that carries it; record where."""
    if hits is None:
        hits = []
    if isinstance(node, dict):
        for k, v in node.items():
            if k == "sequential_patches" and isinstance(v, list) and FIXTURE in v:
                before = len(v)
                node[k] = [x for x in v if x != FIXTURE]
                hits.append({"path": f"{path}.{k}", "before": before, "after": len(node[k])})
            else:
                scrub(v, f"{path}.{k}", hits)
    elif isinstance(node, list):
        for i, v in enumerate(node):
            if isinstance(v, (dict, list)):
                scrub(v, f"{path}[{i}]", hits)
    return hits


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--repo", type=Path, required=True)
    ap.add_argument("--folded-patch", type=Path, required=True)
    ap.add_argument("--proof", type=Path, required=True, help="fold proof receipt JSON")
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--apply", action="store_true", help="write the changes (default: dry run)")
    ap.add_argument("--archived-fixture", default="vendor-str0m-rebuild/inputs/" + FIXTURE,
                    help="where the retired patch bytes stay archived, relative to the repo")
    args = ap.parse_args()

    repo = args.repo.resolve()
    vendor = repo / "vendor/str0m"
    folded = args.folded_patch.expanduser().absolute()
    proof = json.loads(args.proof.read_text(encoding="utf-8"))

    pre = {"proof_verdict": proof.get("verdict"),
           "arm_A_all_identical": proof.get("arm_A_folded_series", {}).get("comparison", {})
           .get("all_identical"),
           "arm_B_expected_red": proof.get("arm_B_unfolded_series", {}).get("expected_red")}
    if proof.get("verdict") != "PASS":
        raise SystemExit(f"refusing to retire on a non-PASS proof: {pre}")
    if sha(folded) != FOLDED_SHA:
        raise SystemExit("folded patch digest does not match the audited value: " + sha(folded))
    owner_path, fixture_path = vendor / OWNER, vendor / FIXTURE
    if not owner_path.is_file() or sha(owner_path) != OLD_OWNER_SHA:
        raise SystemExit("vendor owner patch is not the pre-fold bytes this retirement was planned for")
    if not fixture_path.is_file() or sha(fixture_path) != OLD_FIXTURE_SHA:
        raise SystemExit("vendor fixture patch is not the archived bytes this retirement was planned for")

    raw = (vendor / "SOURCE.json").read_text(encoding="utf-8")
    source = json.loads(raw)
    roundtrip = json.dumps(source, indent=2, ensure_ascii=True) + "\n"
    if roundtrip != raw:
        raise SystemExit("SOURCE.json does not round-trip; refusing to rewrite the ledger")
    before_chain = max((v["reconstruction"]["sequential_patches"] for v in source.values()
                        if isinstance(v, dict) and isinstance(v.get("reconstruction"), dict)
                        and "sequential_patches" in v["reconstruction"]), key=len)
    if FIXTURE not in before_chain or OWNER not in before_chain or len(before_chain) != 70:
        raise SystemExit(f"unexpected chain shape: len={len(before_chain)}")

    hits = scrub(source)
    source[OWNER_KEY]["patch_sha256"] = FOLDED_SHA
    source[OWNER_KEY]["producer_patch_sha256"] = FOLDED_SHA
    prod = source[OWNER_KEY].get("production_files")
    if isinstance(prod, dict) and "src/streams/send.rs" in prod:
        source[OWNER_KEY]["production_files"]["src/streams/send.rs"] = FOLDED_POST_SEND_SHA
    source[OWNER_KEY]["fold"] = {
        "folded_patch": FIXTURE,
        "folded_patch_sha256": OLD_FIXTURE_SHA,
        "resulting_patch_sha256": FOLDED_SHA,
        "built_by": "vendor-str0m-rebuild/derive/make_folded_owner.py",
        "construction": "diff -ruN of (crate + chain 1..46) against (that tree + owner + fixture); "
                        "see vendor-str0m-rebuild/receipts/fold_make.json",
        "chain_length_before": 70, "chain_length_after": 69,
        "owner_position_before": before_chain.index(OWNER) + 1,
        "post_owner_src_streams_send_sha256": FOLDED_POST_SEND_SHA,
        "measured": "vendor-str0m-rebuild/receipts/" + args.proof.name,
        "date_utc": time.strftime("%Y-%m-%d", time.gmtime()),
    }
    source[FIXTURE_KEY]["status"] = "RETIRED_FOLDED_INTO_AV1_ORIGINAL_PACKET_SEND_PADDING_AND_CLOCK"
    source[FIXTURE_KEY]["retirement"] = {
        "folded_into": OWNER,
        "folded_into_patch_sha256": FOLDED_SHA,
        "retired_patch_sha256": OLD_FIXTURE_SHA,
        "chain_position_before": before_chain.index(FIXTURE) + 1,
        "chain_length_before": 70, "chain_length_after": 69,
        "content": "rewrote only the body of the #[test] fn that the owner patch adds, to derive its "
                   "sequence numbers from next_seq_no() instead of hard-coding them",
        "byte_proof": "vendor-str0m-rebuild/receipts/" + args.proof.name + " arm_A (58/58 patch-touched "
                      "files identical with the fixture dropped and #47 folded)",
        "compile_proof": "vendor-str0m-rebuild/receipts/" + args.proof.name + " arm_C "
                         "(streams::send::test::explicit_original_packet_holes_and_late_repair_"
                         "preserve_sender_clock_anchor)",
        "archived_patch_copy": args.archived_fixture,
        "date_utc": time.strftime("%Y-%m-%d", time.gmtime()),
    }
    after_chain = max((v["reconstruction"]["sequential_patches"] for v in source.values()
                       if isinstance(v, dict) and isinstance(v.get("reconstruction"), dict)
                       and "sequential_patches" in v["reconstruction"]), key=len)
    new_source_text = json.dumps(source, indent=2, ensure_ascii=True) + "\n"

    report = {
        "preconditions": pre,
        "chain_before": len(before_chain), "chain_after": len(after_chain),
        "fixture_position_before": before_chain.index(FIXTURE) + 1,
        "owner_position": after_chain.index(OWNER) + 1,
        "fixture_still_declared_anywhere": [h for h in hits if h["after"] and FIXTURE in h],
        "lists_scrubbed": hits,
        "lists_scrubbed_count": len(hits),
        "declared_owner_patch_sha256": source[OWNER_KEY]["patch_sha256"],
        "declared_fixture_status": source[FIXTURE_KEY]["status"],
        "SOURCE_json_sha256_before": sha(vendor / "SOURCE.json"),
        "SOURCE_json_sha256_after": hashlib.sha256(new_source_text.encode()).hexdigest(),
        "applied": bool(args.apply),
    }

    if args.apply:
        # The pre-fold owner bytes must stay readable after the chain file is overwritten. They are
        # already archived, byte for byte, as inputs/unfolded-<owner> (arm B's input), so the retirement
        # verifies that archive instead of writing a duplicate copy of the same patch under a second name.
        arch = repo / ("vendor-str0m-rebuild/inputs/unfolded-" + OWNER)
        if not arch.is_file() or sha(arch) != OLD_OWNER_SHA:
            raise SystemExit("pre-fold owner archive missing or drifted: " + str(arch))
        arch_fixture = repo / ("vendor-str0m-rebuild/inputs/" + FIXTURE)
        if not arch_fixture.is_file() or sha(arch_fixture) != OLD_FIXTURE_SHA:
            shutil.copyfile(fixture_path, arch_fixture)
        report["archives"] = {
            "unfolded_owner": {"path": str(arch.relative_to(repo)), "sha256": sha(arch),
                               "reused_arm_B_input": True},
            "fixture": {"path": str(arch_fixture.relative_to(repo)), "sha256": sha(arch_fixture)},
        }
        owner_path.write_bytes(folded.read_bytes())
        fixture_path.unlink()
        (vendor / "SOURCE.json").write_text(new_source_text, encoding="utf-8")
        on_disk = sorted(p.name for p in vendor.glob("*.patch"))
        report["verify"] = {
            "on_disk_equals_declared_chain": set(on_disk) == set(after_chain),
            "on_disk_count": len(on_disk),
            "owner_patch_sha256_on_disk": sha(owner_path),
            "owner_patch_matches_folded": sha(owner_path) == FOLDED_SHA,
            "fixture_patch_deleted": not fixture_path.exists(),
            "declared_owner_digest_matches_disk": source[OWNER_KEY]["patch_sha256"] == sha(owner_path),
        }
        if not all(report["verify"].values()):
            raise SystemExit("post-apply verification failed: " + json.dumps(report["verify"]))
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=1) + "\n", encoding="utf-8")
    print("%s chain %d -> %d, lists_scrubbed=%d, SOURCE.json %s -> %s" % (
        "APPLIED" if args.apply else "DRY-RUN", report["chain_before"], report["chain_after"],
        len(hits), report["SOURCE_json_sha256_before"][:12], report["SOURCE_json_sha256_after"][:12]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
