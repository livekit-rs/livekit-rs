#!/usr/bin/env python3
"""Stage the sealed v1.14.1 FlexFEC-03 sender package with the vector producer.

Verifies every SOURCE.json hash, refuses an existing stage directory, copies the producer and the
protocol stubs into an isolated Go module, copies the five sealed pkg/sfu/flexfec files plus the
in-package export shim into ./lkflex, and writes STAGED.json. Never executes Go and never writes to
the sealed tree.

Reproduce the corpus from the stage:

    GOFLAGS=-mod=mod GOTOOLCHAIN=local \\
      GOPROXY=file:///Users/brian/go/pkg/mod/cache/download GOSUMDB=off \\
      go run . -mode=produce -out vectors.jsonl

Grade Rust repair packets through the sealed Go decoder with -mode=verify (see SOURCE.json).
"""
import argparse, hashlib, json, shutil
from pathlib import Path

p = argparse.ArgumentParser()
p.add_argument('--livekit-src', required=True, type=Path,
               help='checkout of livekit-server at SOURCE.json fixed_go_commit')
p.add_argument('--out', required=True, type=Path)
a = p.parse_args()
src = a.livekit_src.resolve()
out = a.out.resolve()
here = Path(__file__).resolve().parent
sha = lambda f: hashlib.sha256(f.read_bytes()).hexdigest()
manifest = json.loads((here / 'SOURCE.json').read_text())

sealed = {name: src / name for name in manifest['sealed_inputs']}
for name, digest in manifest['sealed_inputs'].items():
    assert sha(sealed[name]) == digest, 'sealed input drift: ' + name
for name, digest in manifest['helpers'].items():
    assert sha(here / name) == digest, 'producer drift: ' + name
assert sha(here / 'export.go') == manifest['sender_shim']['export.go'], 'export shim drift'
assert sha(here / 'vectors.jsonl') == manifest['corpus']['vectors.jsonl'], 'committed corpus drift'
assert not out.exists(), 'fresh isolated stage required'

for name in manifest['helpers']:
    dst = out / name
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(here / name, dst)
(out / 'lkflex').mkdir(parents=True, exist_ok=True)
for name in sealed:
    shutil.copyfile(sealed[name], out / 'lkflex' / Path(name).name)
shutil.copyfile(here / 'export.go', out / 'lkflex' / 'export.go')

(out / 'STAGED.json').write_text(json.dumps({
    'status': 'STAGED_NOT_RUN',
    'livekit_src': str(src),
    'source': manifest,
    'layout': {
        'module': 'livekit-rs-tests/flexfec03encodeoracle',
        'producer': ['main.go', 'encode.go'],
        'sealed_package': 'lkflex (package flexfec, five verbatim files plus export.go)',
        'stubbed_module': 'protocolstub => github.com/livekit/protocol (logger, utils/mono)',
    },
    'algorithm_substitutions': [
        'protocol/utils/mono.UnixNano reads a virtual clock that only the producer advances; '
        'the sealed encoder reads the clock nowhere else.',
        'protocol/logger is a nop stand-in for the decoder leg of -mode=verify; the sealed '
        'producer never logs.',
    ],
    'non_sealed_files': ['lkflex/export.go (in-package read-only selectors, no arithmetic or branch)'],
}, indent=2) + '\n')
print(out)
