#!/usr/bin/env python3
"""Do the shipped nodes send webhook analytics on their own? A fresh Go/Rust pair run
answers that from the production path rather than from a unit test.

Each side boots from its own binary with `webhook.urls` pointed at a sink we own; a real
authenticated `/rtc` WebSocket join/close makes the node queue and dispatch webhooks;
`/metrics` is scraped. Beside the sink we bind a decoy port standing in for an analytics
collector: nothing in either config points at it, so any connection it accepts came from a
node that decided to report unbidden. Each side's own TCP inventory (`lsof`) is sampled at
three phases, so the silence claim is about the process's sockets, not about a missing log
line. SPEC-0077 C368-f.

Expected outcome, and what the pinned Go source says it must be: Go's analytics stream is
never dialled (`analyticsservice.go:66-71` ignores its config and never assigns `events`,
`:88-90` returns), so both nodes build the WebhookInfo payload and drop it. Rust matches by
leaving its intake unattached (livecloud has no analytics key and never calls
`attach_analytics`). A failed profile is retained, never counted partial. Standard library
only (this host's python3 has no PyYAML).

    python3 -I run-paired.py --go <livekit-server> --rust <livecloud> --node node --output <dir> [--self-test]
"""
import argparse, copy, hashlib, http.server, json, os, pathlib, re, signal, socket, subprocess, threading, time, urllib.request

p = argparse.ArgumentParser()
p.add_argument('--go', required=True, type=pathlib.Path)
p.add_argument('--rust', required=True, type=pathlib.Path)
p.add_argument('--node', default='node')
p.add_argument('--output', required=True, type=pathlib.Path)
p.add_argument('--self-test', action='store_true')
a = p.parse_args()
here = pathlib.Path(__file__).resolve().parent
JOINS = here.parent / 'webhook-dispatch-metrics' / 'run-joins.mjs'
assert JOINS.exists(), ('missing the join driver the sibling leaf ships', str(JOINS))
a.output.mkdir(parents=True, exist_ok=True)

SINK_PORT, DECOY_PORT = 18390, 18391
PORTS = {'go': (18392, 18393), 'rust': (18394, 18395)}


def free(port):
    with socket.socket() as s:
        return s.connect_ex(('127.0.0.1', port)) != 0


needed = [SINK_PORT, DECOY_PORT] + [x for pair in PORTS.values() for x in pair] + \
          [pair[0] + off for pair in PORTS.values() for off in (200, 400)]
busy = [x for x in needed if not free(x)]
assert not busy, ('occupied ports', busy)

SINK = {'posts': [], 'lock': threading.Lock()}
DECOY = {'peers': [], 'lock': threading.Lock()}
PROBES = []


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.0'

    def do_POST(self):
        n = int(self.headers.get('content-length', '0') or 0)
        body = self.rfile.read(n).decode('utf-8', 'replace')
        try:
            ev = json.loads(body).get('event')
        except Exception:
            ev = 'UNPARSED'
        side = (re.search(r'wh-analytics-(go|rust)"', body) or [None, None])[1]
        with SINK['lock']:
            SINK['posts'].append({'event': ev, 'side': side,
                                  'auth': bool(self.headers.get('authorization'))})
        self.send_response(200)
        self.send_header('content-length', '0')
        self.end_headers()

    def log_message(self, *x):
        pass


sink = http.server.ThreadingHTTPServer(('127.0.0.1', SINK_PORT), Handler)
threading.Thread(target=sink.serve_forever, kwargs={'poll_interval': .1}, daemon=True).start()

decoy_sock = socket.socket()
decoy_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
decoy_sock.bind(('127.0.0.1', DECOY_PORT))
decoy_sock.listen(16)


def decoy_accept():
    # A collector would be dialed once and held open. Record every peer for the whole
    # run and close immediately, so a retry loop cannot hide behind a full backlog.
    while True:
        try:
            conn, peer = decoy_sock.accept()
        except OSError:
            return
        with DECOY['lock']:
            DECOY['peers'].append(f'{peer[0]}:{peer[1]}')
        conn.close()


threading.Thread(target=decoy_accept, daemon=True).start()


def decoy_probe(label):
    """Connect to the decoy from this process. Without it the silence claim could just be a
    dead listener, so the probe's own 4-tuple is recorded as the one connection that is
    allowed: a later peer is attributed to a node only if it is not one of these."""
    with socket.create_connection(('127.0.0.1', DECOY_PORT), timeout=5) as s:
        local = s.getsockname()
    PROBES.append({'peer': f'{local[0]}:{local[1]}', 'label': label})


def cfg_yaml(port, prom, mt, mu):
    return (f"port: {port}\nbind_addresses:\n- 127.0.0.1\nrtc:\n  tcp_port: {mt}\n  udp_port: {mu}\n"
            "  node_ip: 127.0.0.1\n  use_external_ip: false\n  enable_loopback_candidate: true\n"
            "  ips:\n    includes:\n    - 127.0.0.1/32\nkeys:\n  devkey: secret\nturn:\n  enabled: false\n"
            "logging:\n  level: error\n"
            f"prometheus:\n  port: {prom}\nwebhook:\n  api_key: devkey\n  urls:\n"
            f"  - http://127.0.0.1:{SINK_PORT}/hook\n")


def wait_ready(url, proc, deadline=40):
    end = time.monotonic() + deadline
    while True:
        assert proc.poll() is None, ('server exited', proc.returncode)
        try:
            with urllib.request.urlopen(url + '/', timeout=1) as r:
                if r.status == 200:
                    return
        except (OSError, TimeoutError):
            if time.monotonic() >= end:
                raise
        time.sleep(.1)


def scrape(prom):
    with urllib.request.urlopen(f'http://127.0.0.1:{prom}/metrics', timeout=5) as r:
        assert r.status == 200, ('metrics scrape', r.status)
        return r.read().decode()


def webhook_lines(text):
    out, pending = [], []
    for line in text.splitlines():
        if line.startswith('#'):
            pending.append(line)
            continue
        if line.startswith('livekit_webhook'):
            out.extend(pending)
            pending = []
            out.append(line)
        else:
            pending = []
    return out


def norm(lines):
    return sorted(re.sub(r'node_id="[^"]*"', 'node_id="ND"', l) for l in lines)


DISPATCH_RE = re.compile(r'^livekit_webhook_dispatch_total\{([^}]*)\} (\d+)$')


def success_count(lines):
    """What the node itself says it delivered, straight off its own exposition."""
    total = 0
    for line in lines:
        m = DISPATCH_RE.match(line)
        if m and 'status="success"' in m.group(1):
            total += int(m.group(2))
    return total


def norm_peer(peer):
    host = peer.rsplit(':', 1)[0] if not peer.startswith('[') else peer[1:].split(']')[0]
    return host


LOOPBACK_RE = re.compile(r'^(127\.\d+\.\d+\.\d+|::1|::ffff:127\.\d+\.\d+\.\d+)$')
LSOF_RE = re.compile(r'TCP\s+(\S+)->(\S+)(?:\s+\((\w+)\))?$')


def inventory(pid):
    """The process's own TCP view. `lsof` failing, or seeing nothing, is a leg failure: an
    empty inventory must never read as "no egress"."""
    r = subprocess.run(['lsof', '-nP', '-a', '-p', str(pid), '-i', 'TCP'],
                       capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, ('lsof failed', pid, r.returncode, r.stderr[:200])
    established, listen = [], []
    for line in r.stdout.splitlines()[1:]:
        m = LSOF_RE.search(line.strip())
        if not m:
            listen.append(line.strip())
            continue
        established.append({'peer': m.group(2), 'state': m.group(3) or ''})
    return {'established': established, 'listeners': len(listen)}


LOG_SCAN_RE = re.compile(r'analytic|ingest|recorder|failed to send event', re.I)


def scan_log(path):
    text = path.read_bytes().decode('utf-8', 'replace')
    return {'bytes': len(text), 'lines': len(text.splitlines()),
            'analytics_hits': [l for l in text.splitlines() if LOG_SCAN_RE.search(l)]}


# --- legs, over a snapshot so the self-test can mutate data without touching the sockets ---
def leg_sink(data):
    for name in ('go', 'rust'):
        s = data['sides'][name]
        assert s['posts'], (name, 'the sink received no webhook, so the production chain never ran')
        assert all(x['auth'] for x in s['posts']), (name, 'a POST lacked the Authorization JWT')
        assert all(x['event'] for x in s['posts']), (name, 'a POST carried no event name', s['posts'])
        # The node's own counter and the destination's POST count must agree; otherwise the
        # "silent toward analytics" observation is just a run where nothing happened.
        assert s['observed']['metrics_success'] == len(s['posts']), \
            (name, 'sink POSTs', len(s['posts']), '!= /metrics dispatch success',
             s['observed']['metrics_success'])
    assert sorted(x['event'] for x in data['sides']['go']['posts']) == \
        sorted(x['event'] for x in data['sides']['rust']['posts']), \
        ('the two servers dispatched different event streams',
         sorted(x['event'] for x in data['sides']['go']['posts']),
         sorted(x['event'] for x in data['sides']['rust']['posts']))


def leg_decoy_listener_live(data):
    probes = [x['peer'] for x in data['decoy_probes']]
    assert len(probes) >= 2, ('both sides must be probed', probes)
    assert set(probes) <= set(data['decoy_peers']), \
        ('the decoy listener missed its own probes, so its silence means nothing',
         probes, data['decoy_peers'])


def leg_no_analytics_contact(data):
    probes = set(x['peer'] for x in data['decoy_probes'])
    extra = [x for x in data['decoy_peers'] if x not in probes]
    assert not extra, ('a node connected to the analytics decoy', extra)


def leg_loopback_only(data):
    for name in ('go', 'rust'):
        s = data['sides'][name]
        peers = [x['peer'] for sample in s['samples'] for x in sample['established']]
        assert len(s['samples']) == 3, (name, 'expected three inventory phases', s['samples'])
        bad = [x for x in peers if not LOOPBACK_RE.match(norm_peer(x))]
        assert not bad, (name, 'a TCP peer is not loopback', bad)
        assert any(x.endswith(f':{SINK_PORT}') for x in peers), \
            (name, 'the inventory never shows the sink socket, so it proves nothing', peers[:6])


def leg_metrics_equal(data):
    for name in ('go', 'rust'):
        block = data['sides'][name]['block']
        assert any(l.startswith('livekit_webhook_dispatch_total') for l in block), \
            (name, 'no dispatch series on /metrics')
        assert any(l.startswith('livekit_webhook_queue_length_bucket') for l in block), \
            (name, 'no queue histogram on /metrics')
    g, r = data['sides']['go']['block'], data['sides']['rust']['block']
    assert g == r, ('the webhook exposition differs from fixed Go',
                    {'go_only': [x for x in g if x not in r],
                     'rust_only': [x for x in r if x not in g]})


def leg_no_analytics_log(data):
    for name in ('go', 'rust'):
        s = data['sides'][name]
        assert s['log_scan']['analytics_hits'] == [], \
            (name, 'the node logged analytics activity', s['log_scan']['analytics_hits'][:3])


LEGS = [leg_sink, leg_decoy_listener_live, leg_no_analytics_contact, leg_loopback_only,
        leg_metrics_equal, leg_no_analytics_log]


def run_legs(data):
    out = {}
    for leg in LEGS:
        try:
            leg(data)
            out[leg.__name__] = None
        except AssertionError as err:
            out[leg.__name__] = ' '.join(str(x) for x in err.args)
        except Exception as err:
            out[leg.__name__] = f'{type(err).__name__}: {err}'
    return out


MUT = [
    ('node-socket-to-analytics-decoy', 'leg_no_analytics_contact',
     lambda d: d['decoy_peers'].append('127.0.0.1:65111')),
    ('external-analytics-peer', 'leg_loopback_only',
     lambda d: d['sides']['rust']['samples'][0]['established'].append(
         {'peer': '93.184.216.34:443', 'state': 'ESTABLISHED'})),
    ('decoy-listener-dead', 'leg_decoy_listener_live',
     lambda d: d['decoy_peers'].clear()),
    ('rust-webhook-series-dropped', 'leg_metrics_equal',
     lambda d: d['sides']['rust']['block'].__setitem__(
         0, 'livekit_webhook_dispatch_total{node_id="ND",node_type="SERVER",reason="",status="success"} 999')),
    ('analytics-log-line', 'leg_no_analytics_log',
     lambda d: d['sides']['go']['log_scan']['analytics_hits'].append(
         'ERROR analytics: failed to send event type=WEBHOOK')),
    ('sink-posts-emptied', 'leg_sink', lambda d: d['sides']['rust']['posts'].clear()),
    ('metrics-success-disagrees', 'leg_sink',
     lambda d: d['sides']['go']['observed'].__setitem__('metrics_success', 42)),
]


def self_test(data):
    results = []
    for name, guard, mutate in MUT:
        clean = run_legs(copy.deepcopy(data))
        assert not [k for k, v in clean.items() if v], (name, 'clean data already failing', clean)
        d = copy.deepcopy(data)
        mutate(d)
        changed = run_legs(d)
        tripped = [k for k, v in changed.items() if v]
        assert guard in tripped, (name, 'guard', guard, 'did not trip', tripped)
        results.append({'mutation': name, 'guard': guard, 'tripped': tripped})
    return results


manifest = {'status': 'INCOMPLETE',
            'scope': 'configured webhook URL + a real /rtc WS signaling join/close against the two '
                     'shipped binaries -> whether either node contacts an analytics collector on its '
                     'own, and whether the Rust webhook exposition still equals fixed Go at this '
                     'commit; not media, not egress execution, not a two-daemon feature diff',
            'binaries': {}, 'ports': {'sink': SINK_PORT, 'analytics_decoy': DECOY_PORT, **{
                k: {'http': v[0], 'prometheus': v[1]} for k, v in PORTS.items()}},
            'profiles': []}


def save():
    (a.output / 'execution.json').write_text(json.dumps(manifest, indent=2) + '\n')


for side in ('go', 'rust'):
    b = getattr(a, side).resolve()
    manifest['binaries'][side] = {'path': str(b),
                                  'sha256': hashlib.sha256(b.read_bytes()).hexdigest(),
                                  'bytes': b.stat().st_size}
    ver = subprocess.run([str(b), '--version'], capture_output=True, text=True, timeout=20)
    manifest['binaries'][side]['version'] = (ver.stdout or ver.stderr).strip()
save()

states, data = {}, {'sides': {}, 'decoy_peers': [], 'decoy_probes': []}
try:
    for side, (http_port, prom) in PORTS.items():
        path = a.output / f'analytics-{side}.yaml'
        path.write_text(cfg_yaml(http_port, prom, http_port + 200, http_port + 400))
        log_path = a.output / f'analytics-{side}.server.log'
        decoy_probe(f'{side}-before-boot')
        log = log_path.open('wb')
        proc = subprocess.Popen([str(getattr(a, side).resolve()), '--dev', '--config', str(path)],
                                stdout=log, stderr=subprocess.STDOUT)
        wait_ready(f'http://127.0.0.1:{http_port}', proc)
        states[side] = {'proc': proc, 'log': log, 'log_path': log_path, 'prom': prom,
                        'pid': proc.pid, 'samples': [],
                        'config_sha256': hashlib.sha256(path.read_bytes()).hexdigest()}
        states[side]['samples'].append({'phase': 'idle', **inventory(proc.pid)})
        decoy_probe(f'{side}-idle')

    for side in PORTS:
        out_path = a.output / f'analytics-{side}.joins.log'
        env = dict(os.environ, SINK_URL=f'http://127.0.0.1:{SINK_PORT}',
                   LIVEKIT_API_KEY='devkey', LIVEKIT_API_SECRET='secret')
        r = subprocess.run([a.node, str(JOINS), f'http://127.0.0.1:{PORTS[side][0]}',
                            f'wh-analytics-{side}', 'simple'], env=env,
                           stdout=out_path.open('wb'), stderr=subprocess.STDOUT, timeout=180)
        assert r.returncode == 0, (side, 'join driver failed; see its .joins.log', r.returncode)

    for side, st in states.items():
        st['samples'].append({'phase': 'during-joins', **inventory(st['pid'])})

    # Wait for the queues to drain, then take the final scrape: `success == posts` is only
    # meaningful against a settled counter.
    deadline = time.monotonic() + 120
    while True:
        final = {s: webhook_lines(scrape(states[s]['prom'])) for s in states}
        posts = {s: len([x for x in SINK['posts'] if x['side'] == s]) for s in states}
        settled = all(success_count(final[s]) == posts[s] >= 2 for s in states)
        if settled or time.monotonic() > deadline:
            assert settled, ('queues never settled',
                             {s: [success_count(final[s]), posts[s]] for s in states})
            break
        time.sleep(1)

    for side, st in states.items():
        st['samples'].append({'phase': 'settled', **inventory(st['pid'])})
        st['final'] = webhook_lines(scrape(st['prom']))
        st['block'] = norm(st['final'])
        st['idle'] = st['samples'][0]
        st['log_scan'] = scan_log(st['log_path'])
        st['posts'] = [x for x in SINK['posts'] if x['side'] == side]
        st['observed'] = {'posts': len(st['posts']),
                          'events': sorted(x['event'] for x in st['posts']),
                          'metrics_success': success_count(st['final']),
                          'established_peers': [x['peer'] for smp in st['samples']
                                                for x in smp['established']]}
        del st['idle']
        st['proc'].send_signal(signal.SIGINT)
        try:
            st['exit'] = st['proc'].wait(timeout=60)
        except subprocess.TimeoutExpired:
            st['proc'].kill()
            st['exit'] = st['proc'].wait()
            st['forced_kill'] = True
        st['log'].close()
    for side in PORTS:
        assert states[side].get('exit') == 0, (side, 'non-zero server exit', states[side].get('exit'))

    with DECOY['lock']:
        data['decoy_peers'] = list(DECOY['peers'])
    data['decoy_probes'] = list(PROBES)
    data['sides'] = {s: {k: v for k, v in d.items() if k not in ('proc', 'log', 'log_path')}
                     for s, d in states.items()}

    legs = run_legs(data)
    failed = [k for k, v in legs.items() if v]
    profile = {'name': 'analytics-egress', 'legs': legs, 'legs_failed': failed,
               'sides': data['sides'], 'decoy_peers': data['decoy_peers'],
               'decoy_probes': data['decoy_probes']}
    manifest['profiles'].append(profile)
    manifest['status'] = 'PASS_WEBHOOK_ANALYTICS_EGRESS_PAIR' if not failed else 'FAIL'
    if not failed:
        manifest['profile_controls'] = {
            'posts_per_side': {s: states[s]['observed']['posts'] for s in PORTS},
            'events_per_side': {s: states[s]['observed']['events'] for s in PORTS},
            'inventory_phases_per_side': {s: [x['phase'] for x in states[s]['samples']] for s in PORTS},
            'lsof_saw_sink_socket': {s: any(x.endswith(f':{SINK_PORT}')
                                            for x in states[s]['observed']['established_peers'])
                                     for s in PORTS},
            'decoy_accepted': len(data['decoy_peers']),
            'decoy_probes': len(data['decoy_probes']),
        }
    save()
    assert not failed, ('legs failed', legs)
    if a.self_test:
        manifest['self_test'] = self_test(data)
finally:
    for st in states.values():
        if st['proc'].poll() is None:
            st['proc'].kill()
        if not st['log'].closed:
            st['log'].close()
    save()
    sink.shutdown()
    decoy_sock.close()

print(json.dumps({'status': manifest['status'],
                  'legs_failed': manifest['profiles'][0]['legs_failed'] if manifest['profiles'] else ['no profile'],
                  'controls': manifest.get('profile_controls'),
                  'self_test': manifest.get('self_test'),
                  'binaries': {k: v['sha256'] for k, v in manifest['binaries'].items()}},
                 indent=2))
sys.exit(0 if manifest['status'] == 'PASS_WEBHOOK_ANALYTICS_EGRESS_PAIR' else 1)
