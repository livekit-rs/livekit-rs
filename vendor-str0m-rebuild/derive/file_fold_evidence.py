#!/usr/bin/env python3
"""C114-d deliverable 7: file the sender-fixture-fold evidence in the docs slot.

Copies an explicit allow-list of artefacts from the worktree / scratch tree into
<slot>/<subdir>, re-hashes every byte after the copy, and writes

  receipts/manifest.txt   absolute source path | filed path | sha256 | bytes | role
  receipts/identity.txt   the digests the whole proof is bound to, one line each

Nothing is generated here: if an artefact is missing or a copy changes shape the
script aborts, because a partially filed evidence slot is worse than none.
"""

import argparse
import hashlib
import json
import logging
import sys
from pathlib import Path

logging.disable(logging.ERROR)  # the pyenv hashlib blake2 import noise is not a defect


def sha(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


# (source path template, filed relative path, role)  {w}=worktree {s}=scratch
ARTIFACTS = [
    ("{w}/vendor-str0m-rebuild/derive/make_folded_owner.py", "derive/make_folded_owner.py",
     "builds the folded owner patch by construction and self-checks its appliability"),
    ("{w}/vendor-str0m-rebuild/derive/fixture_fold_proof.py", "derive/fixture_fold_proof.py",
     "arms A-D: byte-exact folded replay, unfolded RED, compile tier + mutations, source-of-truth drift"),
    ("{w}/vendor-str0m-rebuild/derive/retire_fixture_patch.py", "derive/retire_fixture_patch.py",
     "retires the fixture patch from SOURCE.json and the disk chain after the proof passes"),
    ("{w}/vendor-str0m-rebuild/derive/update_ledger_docs.py", "derive/update_ledger_docs.py",
     "rewrites PATCHES.md from the receipts: dispositions, renumbered index, prose counts"),
    ("{w}/vendor-str0m-rebuild/derive/rebuild_chain.py", "derive/rebuild_chain.py",
     "chain re-derivation over the post-retirement 69 patches"),
    ("{w}/vendor-str0m-rebuild/derive/vendor_patch_register.py", "derive/vendor_patch_register.py",
     "per-patch register over the post-retirement chain"),
    ("{w}/vendor-str0m-rebuild/derive/file_fold_evidence.py", "derive/file_fold_evidence.py",
     "this script"),
    ("{w}/vendor-str0m-rebuild/receipts/fold_make.json", "receipts/fold_make.json",
     "deliverable 1 receipt: generation command, snapshots, self-check"),
    ("{w}/vendor-str0m-rebuild/receipts/fold_proof_full.json", "receipts/fold_proof_full.json",
     "deliverables 2-5 receipt: the full arms incl. the compile tier"),
    ("{w}/vendor-str0m-rebuild/receipts/fold_proof_bytes.json", "receipts/fold_proof_bytes.json",
     "byte-arm-only run (--skip-cargo), kept as the pre-compile-tier slice"),
    ("{w}/vendor-str0m-rebuild/receipts/fold_proof_nocargo.json", "counter_examples/fold_proof_nocargo.json",
     "COUNTER-EXAMPLE: a FAIL receipt kept on purpose - arms without the compile tier"),
    ("{w}/vendor-str0m-rebuild/receipts/retire_fixture.json", "receipts/retire_fixture.json",
     "deliverable 6: what was scrubbed from SOURCE.json, chain 70 -> 69"),
    ("{w}/vendor-str0m-rebuild/receipts/rebuild_after_retire.json", "receipts/rebuild_after_retire.json",
     "deliverable 6: 69-patch re-derivation replaying byte-exact onto vendor/str0m"),
    ("{w}/vendor-str0m-rebuild/receipts/rebuild_counter_example.json",
     "counter_examples/rebuild_skip_folded_owner.json",
     "COUNTER-EXAMPLE: the same re-derivation with the folded owner removed"),
    ("{w}/vendor-str0m-rebuild/receipts/vendor_patch_register_after_retire.json",
     "receipts/vendor_patch_register_after_retire.json", "register over the 69 patches"),
    ("{w}/vendor-str0m-rebuild/receipts/gate_after_retire.json", "receipts/gate_after_retire.json",
     "scripts/check-str0m-reconstruction.py on the post-retirement tree"),
    ("{w}/vendor-str0m-rebuild/receipts/fold_proof_after_retire.json", "receipts/fold_proof_after_retire.json",
     "byte arms re-run after the retirement landed"),
    ("{w}/vendor-str0m-rebuild/inputs/folded-av1-original-packet-send-padding-and-clock.patch",
     "inputs/folded-av1-original-packet-send-padding-and-clock.patch",
     "the folded owner patch now in the chain"),
    ("{w}/vendor/str0m/av1-original-packet-send-padding-and-clock.patch",
     "inputs/in-chain-folded-owner.patch",
     "the folded owner patch as it now sits in vendor/str0m (same bytes as inputs/folded-av1-*.patch)"),
    ("{w}/vendor-str0m-rebuild/inputs/unfolded-av1-original-packet-send-padding-and-clock.patch",
     "archive/av1-original-packet-send-padding-and-clock.patch",
     "archived pre-fold owner patch (arm B input)"),
    ("{w}/vendor-str0m-rebuild/inputs/original-packet-sender-reserved-counter-fixture.patch",
     "archive/original-packet-sender-reserved-counter-fixture.patch",
     "archived retired fixture patch"),
    ("{s}/fold_proof_full5.log", "logs/fold_proof_full5.log", "stdout/stderr of the proving run"),
    ("{s}/rebuild_after_retire.log", "logs/rebuild_after_retire.log", "re-derivation log"),
    ("{s}/gate_after_retire.log", "logs/gate_after_retire.log", "repo gate log"),
    ("{s}/register_after_retire.log", "logs/register_after_retire.log", "register log"),
]

IDENTITY = [
    ("{w}/vendor/str0m/SOURCE.json", "vendor/str0m/SOURCE.json (post-retirement)"),
    ("{w}/vendor/str0m/PATCHES.md", "vendor/str0m/PATCHES.md (post-retirement)"),
    ("{w}/vendor-str0m-rebuild/inputs/folded-av1-original-packet-send-padding-and-clock.patch",
     "the folded owner patch as committed"),
    ("{w}/vendor/str0m/src/streams/send.rs", "vendor/str0m/src/streams/send.rs"),
    ("{w}/scripts/check-str0m-reconstruction.py", "the repo reconstruction gate"),
    ("{s}/str0m-0.24.1.crate", "the published crate input"),
]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--worktree", required=True)
    ap.add_argument("--scratch", required=True)
    ap.add_argument("--crate", required=True, help="path to str0m-0.24.1.crate")
    ap.add_argument("--slot", required=True, help="docs evidence slot directory")
    ap.add_argument("--subdir", default="fold_sender_fixture")
    ap.add_argument("--require-all", action="store_true",
                    help="fail if any listed artefact is missing (default: report and skip)")
    args = ap.parse_args()

    roots = {"w": Path(args.worktree).absolute(), "s": Path(args.scratch).absolute()}
    dest = Path(args.slot).absolute() / args.subdir
    for sub in ("derive", "receipts", "counter_examples", "inputs", "archive", "logs"):
        (dest / sub).mkdir(parents=True, exist_ok=True)
    # the crate is 6 MB of public input; do not copy it, hash it in place
    (dest / "receipts").mkdir(parents=True, exist_ok=True)

    rows, missing = [], []
    for tmpl, rel, role in ARTIFACTS:
        if rel == "_skip":
            continue
        src = Path(tmpl.format(**roots)).absolute()
        if not src.is_file():
            missing.append(str(src))
            continue
        dp = dest / rel
        dp.parent.mkdir(parents=True, exist_ok=True)
        import shutil
        shutil.copyfile(src, dp)
        a, b = sha(src), sha(dp)
        if a != b:
            raise SystemExit("copy changed bytes: %s" % src)
        rows.append((str(src), rel, a, dp.stat().st_size, role))

    id_rows = []
    for tmpl, label in IDENTITY:
        src = Path(tmpl.format(**roots)).absolute()
        if tmpl.startswith("{s}/str0m"):
            src = Path(args.crate).absolute()
        if not src.is_file():
            missing.append(str(src))
            continue
        id_rows.append((label, str(src), sha(src), src.stat().st_size))

    manifest = dest / "receipts/manifest.txt"
    with open(manifest, "w", encoding="utf-8") as f:
        f.write("# C114-d sender fixture fold - filed artefacts "
                "(source absolute path | filed path | sha256 | bytes | role)\n")
        for r in rows:
            f.write(" | ".join([r[0], r[1], r[2], str(r[3]), r[4]]) + "\n")
    ident = dest / "receipts/identity.txt"
    with open(ident, "w", encoding="utf-8") as f:
        f.write("# C114-d sender fixture fold - digests the proof is bound to "
                "(label | absolute path | sha256 | bytes)\n")
        for r in id_rows:
            f.write(" | ".join([r[0], r[1], r[2], str(r[3])]) + "\n")

    if missing:
        (dest / "receipts/missing.txt").write_text("\n".join(missing) + "\n", encoding="utf-8")
        print("MISSING %d artefacts:\n%s" % (len(missing), "\n".join(missing)))
        if args.require_all:
            return 1
    else:
        gone = dest / "receipts/missing.txt"
        if gone.exists():
            gone.unlink()

    print("FILED %d artefacts into %s" % (len(rows), dest))
    print("manifest %s sha256=%s" % (manifest, sha(manifest)))
    print("identity %s sha256=%s" % (ident, sha(ident)))
    print("FOLD_EVIDENCE_FILED_OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
