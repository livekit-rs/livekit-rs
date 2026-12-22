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

# The pinned-math probe is a second committed artifact: the Rust port's go_pow is graded against
# it, so its shape is checked here rather than trusted from the digest alone.
probe = manifest['math_probe']
assert sha(here / probe['generator']) == probe['generator_sha256'], 'math probe generator drift'
assert sha(here / probe['file']) == probe['sha256'], 'math probe table drift'
assert (here / probe['file']).stat().st_size == probe['bytes'], 'math probe byte count drift'
probe_lines = (here / probe['file']).read_text().splitlines()
assert len(probe_lines) == probe['rows'], 'math probe row count drift'
tally = {}
for line in probe_lines:
    fields = line.split()
    assert len(fields) == 4, 'malformed probe row: ' + line
    int(fields[1], 16)
    int(fields[2], 16)
    int(fields[3], 16)
    tally[fields[0]] = tally.get(fields[0], 0) + 1
assert tally == probe['kinds'], 'math probe kind tally drift: ' + repr(tally)

assert not out.exists(), 'fresh isolated stage required'

for name in manifest['helpers']:
    dst = out / name
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(here / name, dst)
(out / 'lkflex').mkdir(parents=True, exist_ok=True)
for name in sealed:
    shutil.copyfile(sealed[name], out / 'lkflex' / Path(name).name)
shutil.copyfile(here / 'export.go', out / 'lkflex' / 'export.go')
shutil.copyfile(here / probe['file'], out / probe['file'])
# powprobe.go declares its own package main, so it stages beside the module rather than
# inside it; `go run powprobe.go` from that directory regenerates the table.
(out / 'mathprobe').mkdir(parents=True, exist_ok=True)
shutil.copyfile(here / probe['generator'], out / 'mathprobe' / probe['generator'])

(out / 'STAGED.json').write_text(json.dumps({
    'status': 'STAGED_NOT_RUN',
    'livekit_src': str(src),
    'source': manifest,
    'layout': {
        'module': 'livekit-rs-tests/flexfec03encodeoracle',
        'producer': ['main.go', 'encode.go'],
        'math_probe': probe['file'] + ' (pinned Go math.Pow words, staged as data)',
        'math_probe_generator': 'mathprobe/' + probe['generator']
            + ' (package main of its own; excluded from the producer module)',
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
    'math_probe_regen': 'cd mathprobe && GOTOOLCHAIN=local GOFLAGS=-mod=mod GOPROXY=off '
        'go run powprobe.go > ../' + probe['file'],
}, indent=2) + '\n')
print(out)
