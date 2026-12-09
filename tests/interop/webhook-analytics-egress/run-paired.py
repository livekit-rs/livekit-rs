#!/usr/bin/env python3
"""Do the shipped nodes send webhook analytics on their own? A fresh Go/Rust pair run
answers that from the production path rather than from a unit test.

Each side boots from its own binary with `webhook.urls` pointed at a sink we own; a real
authenticated `/rtc` WebSocket join/close makes the node queue and dispatch webhooks;
`/metrics` is scraped. Beside the sink we bind a decoy port standing in for an analytics
collector: nothing in either config points at it, so any connection it accepts came from a
node that decided to report unbidden. Each side's own TCP inventory (`lsof`) is polled for the
whole run - the sink withholds each 200 for a second and a half so the node's webhook socket is
definitely in the table - so the silence claim is about the process's sockets, not about a
missing log line. The nodes run at `logging.level: debug` for the same reason: Go writes
`sent webhook` at info and livecloud writes it at debug, so debug is the lowest level where both
logs contain the dispatch - the log leg requires the stream to name the sink at least as often as
the sink was POSTed to, and only then requires zero lines describing analytics traffic leaving;
lines that merely *name* telemetry (a startup dial complaint, say) are published as
`analytics_adjacent` instead of being silently dropped. SPEC-0077 C368-f.

Expected outcome, and what the pinned Go source says it must be: Go's analytics stream is
never dialled (`analyticsservice.go:66-71` ignores its config and never assigns `events`,
`:88-90` returns), so both nodes build the WebhookInfo payload and drop it. Rust matches by
leaving its intake unattached (livecloud has no analytics key and never calls
`attach_analytics`). A failed profile is retained, never counted partial. Standard library
only (this host's python3 has no PyYAML).

    python3 -I run-paired.py --go <livekit-server> --rust <livecloud> --node node --output <dir> [--self-test]
"""
import argparse, copy, hashlib, http.server, json, os, pathlib, re, signal, socket, subprocess, sys, threading, time, urllib.request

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
# The sink withholds its 200 for this long so the node's webhook socket is open across
# several inventory polls; a connection that finishes in a millisecond is not evidence.
SINK_HOLD = 1.5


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
        # The room is deliberately NOT named after analytics: the sink's own POST body carries the
        # room name, and a room called "wh-analytics-go" makes every log line about that room look
        # like analytics traffic. See LOG_SEND_RE.
        side = (re.search(r'wh-dispatch-(go|rust)"', body) or [None, None])[1]
        with SINK['lock']:
            SINK['posts'].append({'event': ev, 'side': side,
                                  'auth': bool(self.headers.get('authorization'))})
        time.sleep(SINK_HOLD)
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
            # `level: debug`, not `error` or `info`: the log leg has to grade a stream that shows the
            # dispatch it claims is silent toward analytics. Go logs `sent webhook` at info, livecloud
            # logs it at debug (lk-compat/src/webhook/mod.rs:495), so debug is the lowest level where
            # both nodes write the neighbouring send into their own log.
            "logging:\n  level: debug\n"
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


def inventory_multi(pids):
    """One `lsof` pass over several PIDs, split by the process that owns each socket.

    Columns are COMMAND PID USER FD TYPE DEVICE SIZE/OFF NODE NAME, so the address lives in
    the last field and `LSOF_RE` is matched against the whole line (it needs the `TCP` type).
    """
    r = subprocess.run(['lsof', '-nP', '-a', '-p', ','.join(str(x) for x in pids), '-i', 'TCP'],
                       capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, ('lsof failed', pids, r.returncode, r.stderr[:200])
    per = {p: {'established': [], 'listeners': 0} for p in pids}
    rows = [l for l in r.stdout.splitlines()[1:] if l.strip()]
    for line in rows:
        f = line.split()
        assert len(f) >= 9 and f[1].isdigit(), ('unparsable lsof row', line)
        m = LSOF_RE.search(line)
        if m:
            per[int(f[1])]['established'].append({'peer': m.group(2), 'state': m.group(3) or ''})
        else:
            per[int(f[1])]['listeners'] += 1
    assert len(rows) or not pids, ('lsof printed no rows at all', pids)
    return per


class Inventory(threading.Thread):
    """Poll every node's own TCP view for the whole run and keep the union of peers seen.

    A snapshot taken between two webhook POSTs shows an idle node whether or not the node
    reports to a collector, so an inventory that never saw the sink socket proves nothing:
    the leg requires the destination to appear, and `lsof` failing or seeing nothing is a
    leg failure rather than a clean result.
    """

    def __init__(self, pids, interval=0.05):
        super().__init__(daemon=True)
        self.pids, self.interval = list(pids), interval
        self.peers = {p: {} for p in pids}
        self.rounds = {p: 0 for p in pids}
        self.listener_max = {p: 0 for p in pids}
        self.phases = set()
        self.errors = []
        self.lock = threading.Lock()
        self.stop_evt = threading.Event()
        self.phase = 'boot'

    def run(self):
        while not self.stop_evt.is_set():
            t0 = time.monotonic()
            try:
                per = inventory_multi(self.pids)
            except Exception as err:
                with self.lock:
                    self.errors.append(f'{self.phase}: {err}')
                per = {}
            with self.lock:
                if per:
                    self.phases.add(self.phase)
                for pid, inv in per.items():
                    self.rounds[pid] += 1
                    self.listener_max[pid] = max(self.listener_max[pid], inv['listeners'])
                    for x in inv['established']:
                        rec = self.peers[pid].setdefault(
                            x['peer'], {'peer': x['peer'], 'state': x['state'], 'phases': []})
                        if self.phase not in rec['phases']:
                            rec['phases'].append(self.phase)
            time.sleep(max(0.0, self.interval - (time.monotonic() - t0)))

    def snapshot(self, pid):
        with self.lock:
            return {'inv_rounds': self.rounds[pid], 'inv_errors': list(self.errors),
                    'inv_listeners': self.listener_max[pid],
                    'inv_phases': sorted(self.phases),
                    'inv_peers': sorted(self.peers[pid].values(), key=lambda x: x['peer'])}


# Two patterns, because "the log names analytics" and "the log shows an analytics send" are
# different claims. A startup line about an undialable collector is honest output and is published
# as `analytics_adjacent`; only a line describing traffic actually leaving is a hit.
LOG_SEND_RE = re.compile(
    r'failed to send event|ingest ?(events|stats|node)|'
    r'analytic\w*.{0,30}\b(send|sends|sending|sent|report|reports|reporting|deliver|delivers|'
    r'delivered|flush|flushes|dial|dialing|connecting)\b|'
    r'\b(send|sends|sending|sent|report|reports|reporting|deliver|delivers|delivered|flush|'
    r'flushes|dial|dialing|connecting)\b.{0,30}analytic',
    re.I)
LOG_ADJ_RE = re.compile(r'analytic|telemetry|ingest|recorder|collector', re.I)
# The payload test is "this stream records the sink traffic", not "the file has N lines": the two
# nodes write very different volumes and formats, so a line count would be an arbitrary number.
LOG_SINK_RE = re.compile(rf'127\.0\.0\.1:{SINK_PORT}')


def scan_log(path):
    text = path.read_bytes().decode('utf-8', 'replace')
    lines = text.splitlines()
    return {'bytes': len(text), 'lines': len(lines),
            'analytics_hits': [l for l in lines if LOG_SEND_RE.search(l)][:8],
            'analytics_adjacent': [l for l in lines if LOG_ADJ_RE.search(l)][:8],
            'sink_lines': [l for l in lines if LOG_SINK_RE.search(l)][:8],
            'head': lines[:3], 'tail': lines[-3:]}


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
    # The decoy's accept loop and the nodes' own socket tables must agree; either alone
    # could be blind (a listener that died, an `lsof` that was not looking).
    for name in ('go', 'rust'):
        seen = [x['peer'] for x in data['sides'][name]['inv_peers']
                if x['peer'].endswith(f':{DECOY_PORT}')]
        assert not seen, (name, 'the inventory shows a socket to the analytics decoy', seen)


def leg_loopback_only(data):
    for name in ('go', 'rust'):
        s = data['sides'][name]
        assert s['inv_rounds'] >= 10, (name, 'the inventory barely polled the process',
                                       s['inv_rounds'])
        assert not s['inv_errors'], (name, 'lsof failed during the run', s['inv_errors'][:3])
        # http + prometheus + the media tcp port: proof the poll was watching a live server,
        # not a PID that had already exited.
        assert s['inv_listeners'] >= 2, (name, 'the polled process owns no listening sockets',
                                        s['inv_listeners'])
        assert {'idle', 'during-joins', 'settled'} <= set(s['inv_phases']), \
            (name, 'the inventory did not cover the whole run', s['inv_phases'])
        peers = [x['peer'] for x in s['inv_peers']]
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
        # Grade a stream that records the run first. The leaf used to run the nodes at
        # `logging.level: error` (both logs 0 bytes) and then at `info` with a bare line count, which
        # livecloud clears with five startup lines and nothing about the dispatch. A silence claim
        # only grades something once the same log shows the webhook traffic to the sink.
        sc = s['log_scan']
        assert sc['bytes'] > 200, (name, 'the node log is empty, so "no analytics line" grades nothing', sc['bytes'])
        assert len(sc['sink_lines']) >= len(s['posts']), \
            (name, 'the node log never names the sink, so it is not evidence about this run',
             len(sc['sink_lines']), 'sink lines vs', len(s['posts']), 'POSTs')
        assert sc['analytics_hits'] == [], \
            (name, 'the node logged analytics traffic leaving',
             sc['analytics_hits'][:3])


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
     lambda d: d['sides']['rust']['inv_peers'].append(
         {'peer': '93.184.216.34:443', 'state': 'ESTABLISHED', 'phases': ['during-joins']})),
    ('analytics-decoy-in-inventory', 'leg_no_analytics_contact',
     lambda d: d['sides']['go']['inv_peers'].append(
         {'peer': f'127.0.0.1:{DECOY_PORT}', 'state': 'ESTABLISHED',
          'phases': ['during-joins']})),
    ('inventory-blind', 'leg_loopback_only',
     lambda d: d['sides']['rust'].__setitem__(
         'inv_peers', [x for x in d['sides']['rust']['inv_peers']
                       if not x['peer'].endswith(f':{SINK_PORT}')])),
    ('inventory-never-polled', 'leg_loopback_only',
     lambda d: d['sides']['go'].__setitem__('inv_rounds', 3)),
    ('inventory-not-a-server', 'leg_loopback_only',
     lambda d: d['sides']['rust'].__setitem__('inv_listeners', 0)),
    ('inventory-phase-gap', 'leg_loopback_only',
     lambda d: d['sides']['go'].__setitem__('inv_phases', ['idle', 'during-joins'])),
    ('inventory-lsof-error', 'leg_loopback_only',
     lambda d: d['sides']['go']['inv_errors'].append('during-joins: lsof: killed')),
    ('decoy-listener-dead', 'leg_decoy_listener_live',
     lambda d: d['decoy_peers'].clear()),
    ('rust-webhook-series-dropped', 'leg_metrics_equal',
     lambda d: d['sides']['rust']['block'].__setitem__(
         0, 'livekit_webhook_dispatch_total{node_id="ND",node_type="SERVER",reason="",status="success"} 999')),
    ('analytics-log-line', 'leg_no_analytics_log',
     lambda d: d['sides']['go']['log_scan']['analytics_hits'].append(
         'ERROR analytics: failed to send event type=WEBHOOK')),
    ('log-silent', 'leg_no_analytics_log',
     lambda d: d['sides']['rust']['log_scan'].update(
         {'sink_lines': [], 'analytics_adjacent': [], 'lines': 0, 'bytes': 0})),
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
inv = None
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
                        'pid': proc.pid,
                        'config_sha256': hashlib.sha256(path.read_bytes()).hexdigest()}

    # Poll both processes from before the first join until after the queues drain.
    inv = Inventory([states[s]['pid'] for s in PORTS])
    inv.phase = 'idle'
    inv.start()
    time.sleep(1.5)
    for side in states:
        decoy_probe(f'{side}-idle')

    inv.phase = 'during-joins'
    for side in PORTS:
        out_path = a.output / f'analytics-{side}.joins.log'
        env = dict(os.environ, SINK_URL=f'http://127.0.0.1:{SINK_PORT}',
                   LIVEKIT_API_KEY='devkey', LIVEKIT_API_SECRET='secret')
        r = subprocess.run([a.node, str(JOINS), f'http://127.0.0.1:{PORTS[side][0]}',
                            f'wh-dispatch-{side}', 'simple'], env=env,
                           stdout=out_path.open('wb'), stderr=subprocess.STDOUT, timeout=180)
        assert r.returncode == 0, (side, 'join driver failed; see its .joins.log', r.returncode)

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

    inv.phase = 'settled'
    time.sleep(1.5)
    inv.stop_evt.set()
    inv.join(timeout=60)

    for side, st in states.items():
        st.update(inv.snapshot(st['pid']))
        st['final'] = webhook_lines(scrape(st['prom']))
        st['block'] = norm(st['final'])
        st['log_scan'] = scan_log(st['log_path'])
        st['posts'] = [x for x in SINK['posts'] if x['side'] == side]
        st['observed'] = {'posts': len(st['posts']),
                          'events': sorted(x['event'] for x in st['posts']),
                          'metrics_success': success_count(st['final']),
                          'established_peers': [x['peer'] for x in st['inv_peers']]}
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
            'inventory_polls_per_side': {s: states[s]['inv_rounds'] for s in PORTS},
            'log_bytes_per_side': {s: states[s]['log_scan']['bytes'] for s in PORTS},
            'log_sink_lines_per_side': {s: len(states[s]['log_scan']['sink_lines']) for s in PORTS},
            'log_analytics_hits_per_side': {s: len(states[s]['log_scan']['analytics_hits'])
                                            for s in PORTS},
            'log_analytics_adjacent_per_side': {s: len(states[s]['log_scan']['analytics_adjacent'])
                                                for s in PORTS},
            'inventory_phases_per_side': {s: states[s]['inv_phases'] for s in PORTS},
            'inventory_peers_per_side': {s: [x['peer'] for x in states[s]['inv_peers']]
                                         for s in PORTS},
            'lsof_saw_sink_socket': {s: any(x['peer'].endswith(f':{SINK_PORT}')
                                            for x in states[s]['inv_peers'])
                                     for s in PORTS},
            'decoy_accepted': len(data['decoy_peers']),
            'decoy_probes': len(data['decoy_probes']),
        }
    save()
    assert not failed, ('legs failed', legs)
    if a.self_test:
        manifest['self_test'] = self_test(data)
finally:
    if inv is not None:
        inv.stop_evt.set()
        inv.join(timeout=60)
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
