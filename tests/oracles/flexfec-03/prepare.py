#!/usr/bin/env python3
"""Stage the sealed v1.14.1 FlexFEC-03 decoder with the vector producer.

Verifies every SOURCE.json hash, refuses an existing stage directory, copies the
producer, the logger stub and the pinned decoder.go into an isolated Go module,
and writes STAGED.json. Never executes Go and never writes to the sealed tree.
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

for name, digest in manifest['sealed_inputs'].items():
    assert sha(src / name) == digest, 'sealed input drift: ' + name
for name, digest in manifest['helpers'].items():
    assert sha(here / name) == digest, 'producer drift: ' + name
assert sha(here / 'vectors.jsonl') == manifest['corpus']['vectors.jsonl'], 'committed corpus drift'
assert not out.exists(), 'fresh isolated stage required'

(out / 'flexfec').mkdir(parents=True)
for name in manifest['helpers']:
    dst = out / name
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(here / name, dst)
shutil.copyfile(src / 'pkg/sfu/flexfec/decoder.go', out / 'flexfec/decoder.go')

(out / 'STAGED.json').write_text(json.dumps({
    'status': 'STAGED_NOT_RUN',
    'livekit_src': str(src),
    'source': manifest,
    'algorithm_substitutions': [],
}, indent=2) + '\n')
print(out)
