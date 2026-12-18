#!/usr/bin/env python3
"""Positive and negative tests for the protocol schema gate."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True
HERE = os.path.dirname(os.path.abspath(__file__))
GATE = os.path.join(HERE, "check-protocol-schema.py")
SERVER = os.path.dirname(HERE)
C1_PROTO = 'syntax = "proto3";\npackage livekit;\nmessage Room { string name = 1; }\n'
C2_PROTO = C1_PROTO.replace("}", "  string thread_id = 2;\n}\n")
OTHER_PROTO = 'syntax = "proto3";\npackage livekit;\nenum JobStatus { JS_UNSET = 0; }\n'
PSRPC_PROTO = 'syntax = "proto3";\npackage psrpc;\nmessage M { string id = 1; }\n'
PSRPC_LICENSE = "Apache-2.0\n"
sha = lambda data: hashlib.sha256(data).hexdigest()  # noqa: E731


def git(root: str, *args: str) -> str:
    env = dict(os.environ, GIT_AUTHOR_NAME="t", GIT_AUTHOR_EMAIL="t@t", GIT_COMMITTER_NAME="t",
               GIT_COMMITTER_EMAIL="t@t")
    return subprocess.run(["git", "-C", root, *args], capture_output=True, text=True,
                          env=env).stdout.strip()


def make_reference(root: str, second_commit: bool = True) -> tuple[str, str]:
    """A protocol-like checkout: protobufs/{livekit_models,livekit_room}.proto at two commits."""
    os.makedirs(root, exist_ok=True)
    git(root, "init", "-q")
    os.makedirs(os.path.join(root, "protobufs"))
    with open(os.path.join(root, "protobufs", "livekit_models.proto"), "w") as fh:
        fh.write(C1_PROTO)
    with open(os.path.join(root, "protobufs", "livekit_room.proto"), "w") as fh:
        fh.write(OTHER_PROTO)
    git(root, "add", "-A")
    git(root, "commit", "-qm", "first")
    first = git(root, "rev-parse", "HEAD")
    second = first
    if second_commit:
        with open(os.path.join(root, "protobufs", "livekit_models.proto"), "w") as fh:
            fh.write(C2_PROTO)
        git(root, "add", "-A")
        git(root, "commit", "-qm", "add thread_id")
        second = git(root, "rev-parse", "HEAD")
    return first, second


def make_server(root: str, commit: str, path_commits: dict | None, version: int = 2,
                models_text: str = C2_PROTO) -> str:
    """A server tree holding the gate, two locked protos and the psrpc sub-lock."""
    protos = os.path.join(root, "crates", "lk-protocol", "protos")
    os.makedirs(os.path.join(protos, "psrpc"))
    os.makedirs(os.path.join(root, "scripts"))
    shutil.copy(GATE, os.path.join(root, "scripts", "check-protocol-schema.py"))
    with open(os.path.join(protos, "livekit_models.proto"), "w") as fh:
        fh.write(models_text)
    with open(os.path.join(protos, "livekit_room.proto"), "w") as fh:
        fh.write(OTHER_PROTO)
    with open(os.path.join(protos, "psrpc", "m.proto"), "w") as fh:
        fh.write(PSRPC_PROTO)
    with open(os.path.join(protos, "psrpc", "LICENSE"), "w") as fh:
        fh.write(PSRPC_LICENSE)
    lock = {"schema_version": version, "repository": "https://github.com/livekit/protocol",
            "commit": commit,
            "sha256": {"livekit_models.proto": sha(models_text.encode()),
                       "livekit_room.proto": sha(OTHER_PROTO.encode())}}
    if path_commits is not None:
        lock["path_commits"] = path_commits
    with open(os.path.join(protos, "schema-lock.json"), "w") as fh:
        json.dump(lock, fh, indent=2)
    with open(os.path.join(protos, "psrpc", "schema-lock.json"), "w") as fh:
        json.dump({"schema_version": 1, "commit": "f" * 40, "reference_subdirectory": "psrpc",
                   "sha256": {"m.proto": sha(PSRPC_PROTO.encode())},
                   "license_sha256": sha(PSRPC_LICENSE.encode())}, fh, indent=2)
    return root


def run(root: str, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, os.path.join(root, "scripts",
                                                        "check-protocol-schema.py"), *args],
                          capture_output=True, text=True)


class GateTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="protocol-schema-gate-")
        self.addCleanup(self.tmp.cleanup)
        self.base = self.tmp.name

    def fixture(self, path_commits: dict | None = "default", models_text: str = C2_PROTO,
                version: int = 2, second_commit: bool = True) -> tuple[str, str, str, str]:
        """Reference checkout parked at the default commit, server tree per the arguments."""
        ref = os.path.join(self.base, "ref")
        first, second = make_reference(ref, second_commit)
        if second_commit:
            git(ref, "checkout", "-q", first)
        server = make_server(os.path.join(self.base, "server"), first,
                             {"livekit_models.proto": second} if path_commits == "default"
                             else path_commits, version=version, models_text=models_text)
        return server, ref, first, second

    # ---------- positive ----------
    def test_committed_lock_passes_without_a_reference(self):
        out = subprocess.run([sys.executable, GATE], capture_output=True, text=True, cwd=SERVER)
        self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        self.assertIn("PASS:", out.stdout)

    def test_committed_lock_passes_against_a_checkout_holding_both_commits(self):
        ref = os.environ.get("PROTOCOL_REFERENCE", "")
        if not ref or not os.path.isdir(os.path.join(ref, "protobufs")):
            self.skipTest("pinned protocol checkout is not present")
        out = subprocess.run([sys.executable, GATE, "--reference", ref],
                             capture_output=True, text=True, cwd=SERVER)
        self.assertEqual(out.returncode, 0, out.stdout + out.stderr)

    def test_per_path_commit_passes_with_and_without_reference(self):
        server, ref, _, _ = self.fixture()
        plain = run(server)
        self.assertEqual(plain.returncode, 0, plain.stdout + plain.stderr)
        # The work tree is at the first commit, so only a per-path blob check can pass.
        with_ref = run(server, "--reference", ref)
        self.assertEqual(with_ref.returncode, 0, with_ref.stdout + with_ref.stderr)
        self.assertIn("per-path pins", with_ref.stdout)

    def test_legacy_lock_without_path_commits_still_passes(self):
        ref = os.path.join(self.base, "ref")
        first, _ = make_reference(ref, second_commit=False)
        server = make_server(os.path.join(self.base, "server"), first, None, version=1,
                             models_text=C1_PROTO)
        self.assertEqual(run(server).returncode, 0)
        with_ref = run(server, "--reference", ref)
        self.assertEqual(with_ref.returncode, 0, with_ref.stdout + with_ref.stderr)

    # ---------- negative ----------
    def test_tampered_vendored_file_fails(self):
        server, _, _, _ = self.fixture()
        with open(os.path.join(server, "crates/lk-protocol/protos/livekit_models.proto"), "w") as fh:
            fh.write(C1_PROTO)
        self.assertIn("schema hash mismatch", self.failure(server))

    def test_missing_reference_object_fails(self):
        # A checkout that cannot resolve the per-path commit must not be treated as unverified.
        ref = os.path.join(self.base, "ref")
        first, _ = make_reference(ref, second_commit=False)
        server = make_server(os.path.join(self.base, "server"), first,
                             {"livekit_models.proto": "a" * 40})
        out = run(server, "--reference", ref)
        self.assertNotEqual(out.returncode, 0)
        self.assertIn("cannot resolve", out.stderr)

    def test_tree_object_cannot_claim_to_be_a_commit(self):
        server, ref, _, second = self.fixture()
        tree = git(ref, "rev-parse", f"{second}^{{tree}}")
        lock_path = os.path.join(server, "crates/lk-protocol/protos/schema-lock.json")
        with open(lock_path) as fh:
            lock = json.load(fh)
        lock["path_commits"]["livekit_models.proto"] = tree
        with open(lock_path, "w") as fh:
            json.dump(lock, fh)
        self.assertIn("cannot resolve full commit", self.failure(server, ref))

    def test_reference_at_the_wrong_commit_fails(self):
        server, ref, _, second = self.fixture()
        git(ref, "checkout", "-q", second)
        out = run(server, "--reference", ref)
        self.assertNotEqual(out.returncode, 0)
        self.assertIn("reference commit", out.stderr)

    def test_abbreviated_path_commit_fails(self):
        ref = os.path.join(self.base, "ref")
        first, second = make_reference(ref)
        server = make_server(os.path.join(self.base, "server"), first,
                             {"livekit_models.proto": second[:12]})
        self.assertIn("full 40-hex", self.failure(server, ref))

    def test_path_commit_naming_an_unlocked_file_fails(self):
        ref = os.path.join(self.base, "ref")
        first, second = make_reference(ref)
        server = make_server(os.path.join(self.base, "server"), first,
                             {"livekit_sip.proto": second})
        self.assertIn("unlocked schema file", self.failure(server, ref))

    def test_path_commit_repeating_the_default_commit_fails(self):
        ref = os.path.join(self.base, "ref")
        first, _ = make_reference(ref)
        server = make_server(os.path.join(self.base, "server"), first,
                             {"livekit_models.proto": first}, models_text=C1_PROTO)
        self.assertIn("repeats the default commit", self.failure(server, ref))

    def test_wrong_source_blob_for_a_pinned_path_fails(self):
        # The lock pins the file to the second commit but carries the first commit's digest, so the
        # disk copy verifies while the named source does not.
        ref = os.path.join(self.base, "ref")
        first, second = make_reference(ref)
        git(ref, "checkout", "-q", first)
        server = make_server(os.path.join(self.base, "server"), first,
                             {"livekit_models.proto": second}, models_text=C1_PROTO)
        out = run(server, "--reference", ref)
        self.assertNotEqual(out.returncode, 0)
        self.assertIn("differs from schema-lock.json", out.stderr)

    def test_unknown_schema_version_fails(self):
        server, ref, _, _ = self.fixture(version=3)
        self.assertIn("unsupported schema_version", self.failure(server, ref))

    def test_inventory_mismatch_fails(self):
        server, ref, _, _ = self.fixture()
        with open(os.path.join(server, "crates/lk-protocol/protos/livekit_extra.proto"), "w") as fh:
            fh.write(OTHER_PROTO)
        self.assertIn("inventory does not match", self.failure(server, ref))

    def test_psrpc_reference_commit_paths_and_license_checks_are_retained(self):
        server, _, _, _ = self.fixture()
        ref = os.path.join(self.base, "psrpc-ref")
        os.makedirs(os.path.join(ref, "alternate"))
        git(ref, "init", "-q")
        with open(os.path.join(ref, "alternate/m.proto"), "w") as fh:
            fh.write(PSRPC_PROTO)
        with open(os.path.join(ref, "LICENSE"), "w") as fh:
            fh.write(PSRPC_LICENSE)
        git(ref, "add", "alternate/m.proto", "LICENSE")
        git(ref, "commit", "-qm", "psrpc source")
        commit = git(ref, "rev-parse", "HEAD")
        lock_path = os.path.join(server, "crates/lk-protocol/protos/psrpc/schema-lock.json")
        with open(lock_path) as fh:
            lock = json.load(fh)
        lock.update(commit=commit, reference_paths={"m.proto": "alternate/m.proto"})
        with open(lock_path, "w") as fh:
            json.dump(lock, fh)
        positive = run(server, "--psrpc-reference", ref)
        self.assertEqual(positive.returncode, 0, positive.stderr)
        with open(os.path.join(ref, "alternate/m.proto"), "w") as fh:
            fh.write("changed\n")
        with open(os.path.join(ref, "LICENSE"), "w") as fh:
            fh.write("MIT\n")
        git(ref, "add", "alternate/m.proto", "LICENSE")
        git(ref, "commit", "-qm", "wrong source")
        negative = run(server, "--psrpc-reference", ref)
        self.assertNotEqual(negative.returncode, 0)
        for message in ["psrpc reference commit differs", "psrpc schema hash mismatch", "psrpc license hash mismatch"]:
            self.assertIn(message, negative.stderr)

    def test_abbreviated_default_commit_fails(self):
        ref = os.path.join(self.base, "ref")
        first, _ = make_reference(ref, second_commit=False)
        server = make_server(os.path.join(self.base, "server"), first[:12], None, version=1,
                             models_text=C1_PROTO)
        self.assertIn("full 40-hex", self.failure(server))

    def test_tampered_default_reference_worktree_fails(self):
        server, ref, _, _ = self.fixture()
        with open(os.path.join(ref, "protobufs/livekit_room.proto"), "w") as fh:
            fh.write("changed\n")
        self.assertIn("schema hash mismatch", self.failure(server, ref))

    def test_psrpc_checks_are_retained(self):
        server, ref, _, _ = self.fixture()
        with open(os.path.join(server, "crates/lk-protocol/protos/psrpc/m.proto"), "w") as fh:
            fh.write("changed\n")
        self.assertIn("psrpc schema hash mismatch", self.failure(server, ref))
        with open(os.path.join(server, "crates/lk-protocol/protos/psrpc/LICENSE"), "w") as fh:
            fh.write("MIT\n")
        self.assertIn("psrpc license hash mismatch", self.failure(server, ref))

    def failure(self, server: str, ref: str | None = None) -> str:
        args = ("--reference", ref) if ref else ()
        out = run(server, *args)
        self.assertNotEqual(out.returncode, 0, "expected the gate to fail")
        return out.stderr


if __name__ == "__main__":
    unittest.main(verbosity=2)
