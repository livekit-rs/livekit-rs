/** C112-a launched-tier probe: launched server binary + original pinned browser SDK.
 *  Measures the observable data-channel behaviour of one server process at the runtime
 *  boundary where vendored str0m patch #20 used to live (the server's outbound SCTP
 *  association), and repeats the identical script against a second server process of the
 *  other implementation. This file never reads or mutates product sources: it drives two
 *  Chromium peers with livekit-client 2.23.0 plus one Twirp client with @livekit/protocol
 *  1.52.1 and returns counters. Only the server binary/config differs between the runs.
 *
 *  Arms:
 *    A  two concurrent producers on ONE peer connection — a server-originated ordinary
 *       reliable data packet writer (Twirp SendData -> data_fanout -> `_reliable`) and a
 *       browser-published DataTrack relayed to the same subscriber (`_data_track`) — so
 *       the aggregate outbound SCTP queue has more than one producer at a time.
 *    B  oversized payloads plus bursts past the retired vendor's 128 KiB session budget,
 *       recording admitted / delayed / refused with the SDK-visible outcome (resolve,
 *       reject text, throw) and the exact received sequence set on the peer.
 *    C  close/disconnect while writes are still queued, then release semantics: do the
 *       queued frames reach the peer, do the writer promises settle, does bufferedAmount
 *       drain, and is the server still usable afterwards (no hang, no leak).
 *
 *  Delivery is counted from the sequence number inside each payload, so a server-side
 *  refusal shows up as a measured gap pattern instead of an assumption.
 *  Usage: called by run.mjs, which owns the server process: runProbe(opts) -> report. */
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { execFile } from 'node:child_process';

const require = createRequire(import.meta.url);
const { chromium } = require('playwright');
const { AccessToken } = require('livekit-server-sdk');
const { SendDataRequest, DataPacket_Kind } = require('@livekit/protocol');

const key = 'devkey', secret = 'secret';
const sleep = ms => new Promise(r => setTimeout(r, ms));
const rss = pid => new Promise(res => execFile('ps', ['-o', 'rss=', '-p', String(pid)],
  (e, o) => res(e ? null : Number(o.trim()) * 1024)));
const alive = pid => new Promise(res => execFile('kill', ['-0', String(pid)], e => res(!e)));
/** payload = 4-byte big-endian sequence + deterministic filler, so the receiving side can
 *  report exactly which entries the server admitted, delayed or refused. */
function mkPayload(seq, size) {
  const b = new Uint8Array(size);
  new DataView(b.buffer).setUint32(0, seq, false);
  for (let i = 4; i < size; i++) b[i] = (i * 31 + seq * 7) & 0xff;
  return b;
}

const TAP_SCRIPT = () => {
  // Per-label transport counters plus a peak-bufferedAmount observer. Observe only: the
  // listeners are added alongside the SDK's own handlers, nothing is swallowed or reordered.
  window.__tap = {
    pcs: 0, chans: {}, order: [], peakVals: {},
    rec(label) {
      return this.chans[label] ||= { label, created: 0, opened: 0, closed: 0, errs: 0, low: 0,
        msgs: 0, bytes: 0, first_t: 0, last_t: 0, sends: 0, send_bytes: 0, sizes: [], size_hist: {} };
    },
    summary() {
      const o = {};
      for (const [l, r] of Object.entries(this.chans)) o[l] = { created: r.created, opened: r.opened,
        closed: r.closed, errs: r.errs, low: r.low, msgs: r.msgs, bytes: r.bytes, first_t: r.first_t,
        last_t: r.last_t, sends: r.sends, send_bytes: r.send_bytes, options: r.options,
        sizes: r.sizes.slice(0, 40), size_hist: r.size_hist };
      o.__pcs = this.pcs; o.__order = this.order.slice(0, 20);
      return o;
    },
    peak() { return JSON.parse(JSON.stringify(window.__tap.peakVals)); },
    reset() {
      for (const r of Object.values(this.chans)) {
        r.msgs = 0; r.bytes = 0; r.first_t = 0; r.last_t = 0; r.sends = 0; r.send_bytes = 0;
        r.sizes = []; r.size_hist = {}; r.low = 0;
      }
      window.__tap.peakVals = {};
    },
  };
  const origCreate = RTCPeerConnection.prototype.createDataChannel;
  RTCPeerConnection.prototype.createDataChannel = function (label, options) {
    const ch = origCreate.call(this, label, options);
    try {
      const T = window.__tap, r = T.rec(String(label));
      r.created++; T.order.push(String(label));
      r.options = { ordered: ch.ordered, maxRetransmits: ch.maxRetransmits ?? null,
        maxPacketLifeTime: ch.maxPacketLifeTime ?? null, protocol: ch.protocol || null };
      window.__live = window.__live || {};
      window.__pcset = window.__pcset || new Set();
      if (!window.__pcset.has(this)) { window.__pcset.add(this); T.pcs = window.__pcset.size; }
      window.__live[String(label) + '#' + r.created] = ch;
      ch.addEventListener('open', () => { r.opened++; });
      ch.addEventListener('close', () => { r.closed++; });
      ch.addEventListener('error', () => { r.errs++; });
      ch.addEventListener('bufferedamountlow', () => { r.low++; });
      ch.addEventListener('message', ev => {
        const b = (ev.data && (ev.data.byteLength ?? ev.data.size)) || 0;
        r.msgs++; r.bytes += b;
        if (!r.first_t) r.first_t = Date.now();
        r.last_t = Date.now();
        if (r.sizes.length < 40) r.sizes.push(b);
        r.size_hist[b] = (r.size_hist[b] || 0) + 1;
      });
      const origSend = ch.send.bind(ch);
      ch.send = d => {
        const b = (d && d.byteLength) || (typeof d === 'string' ? d.length : 0);
        r.sends++; r.send_bytes += b;
        const cur = ch.bufferedAmount, P = window.__tap.peakVals;
        if (cur > (P[ch.label] || 0)) P[ch.label] = cur;
        return origSend(d);
      };
    } catch (e) { window.__tapErr = String(e); }
    return ch;
  };
};

const HELPERS = `
function mkPayload(seq, size) {
  const b = new Uint8Array(size);
  new DataView(b.buffer).setUint32(0, seq, false);
  for (let i = 4; i < size; i++) b[i] = (i * 31 + seq * 7) & 0xff;
  return b;
}
function seqOf(buf) { return new DataView(buf.buffer, buf.byteOffset, buf.byteLength).getUint32(0, false); }
`;

/** bump whenever arm semantics change, so a receipt can be traced to the code that made it */
const PROBE_REV = 'c112a-3';

const PAGE = `<!doctype html>
<script src="/sdk.js"></script>
<script>${HELPERS}
const L = LivekitClient;
let room = null;
const sdk = { data: [], dt: [], bufStatus: [], errors: [] };
window.h = {
  async connect(u, t) {
    room = new L.Room({ singlePeerConnection: true, adaptiveStream: false, dynacast: false });
    room.on(L.RoomEvent.DataReceived, (payload, participant, kind, topic) => {
      let seq = null; try { seq = seqOf(payload); } catch (e) {}
      sdk.data.push({ topic, bytes: payload.byteLength, kind: String(kind), seq, t: Date.now(),
        from: participant && participant.identity });
      if (sdk.data.length > 20000) sdk.data.length = 20000;
    });
    room.on(L.RoomEvent.DCBufferStatusChanged, (isLow, kind) =>
      sdk.bufStatus.push({ isLow, kind: String(kind), t: Date.now() }));
    room.on(L.RoomEvent.DataTrackPublished, (track) => {
      const name = track.info && track.info.name;
      let reader; try { reader = track.subscribe({ bufferSize: 512 }).getReader(); }
      catch (e) { sdk.errors.push('dt-subscribe:' + String(e)); return; }
      (async () => {
        for (;;) {
          const { value, done } = await reader.read();
          if (done) break;
          let seq = null; try { seq = seqOf(value.payload); } catch (e) {}
          sdk.dt.push({ name, bytes: value.payload.byteLength, seq, t: Date.now() });
          if (sdk.dt.length > 20000) sdk.dt.length = 20000;
        }
      })().catch(e => sdk.errors.push('dt-read:' + String(e)));
    });
    for (const ev of ['Disconnected', 'Reconnecting', 'SignalConnected', 'ParticipantConnected',
      'ParticipantDisconnected', 'Error']) {
      if (L.RoomEvent[ev]) room.on(L.RoomEvent[ev], (...a) =>
        sdk.errors.push('evt:' + ev + ':' + String(a[0] && a[0].message || a[0] || '').slice(0, 180)));
    }
    await room.connect(u, t);
    window.__room = room;
    return { identity: room.localParticipant.identity, sid: room.localParticipant.sid };
  },
  state() {
    try { return { connectionState: room.state, peers: Array.from(room.remoteParticipants.values()).map(x => x.identity) }; }
    catch (e) { return { ERR: String(e) }; }
  },
  async publishDataTrack(name) {
    try {
      const t = await room.localParticipant.publishDataTrack({ name });
      window.__dt = t;
      return { ok: true, info: t.info ? { name: t.info.name, sid: t.info.sid } : null };
    } catch (e) { return { ok: false, name: e.name, message: String(e && e.message || e).slice(0, 200) }; }
  },
  /** frames pushed fire-and-forget: the queue is loaded before anything settles */
  /** reuse the arm-A track when present so arm B measures the same association */
  async ensureDataTrack(name) {
    if (window.__dt) return { ok: true, reused: true };
    return this.publishDataTrack(name);
  },
  async pushBurst(count, size) {
    const t = window.__dt; if (!t) return { ERR: 'no-local-data-track' };
    const out = [], t0 = Date.now(), ps = [];
    window.__dtOut = out;
    for (let i = 0; i < count; i++) {
      ps.push(t.tryPush({ payload: mkPayload(i, size) })
        .then(() => out.push({ seq: i, ok: true, at: Date.now() - t0 }))
        .catch(e => out.push({ seq: i, ok: false, reason: String(e && (e.reason || e.name) || ''),
          message: String(e && e.message || e).slice(0, 160), at: Date.now() - t0 })));
    }
    window.__dtPending = Promise.allSettled(ps);
    return { fired: count, settled_now: out.length, outcomes: out.slice(0, 20) };
  },
  async pushAwaited(count, size) {
    const t = window.__dt; if (!t) return { ERR: 'no-local-data-track' };
    const out = [];
    for (let i = 0; i < count; i++) {
      const a = Date.now();
      try { await t.tryPush({ payload: mkPayload(i, size) }); out.push({ seq: i, ok: true, ms: Date.now() - a }); }
      catch (e) { out.push({ seq: i, ok: false, ms: Date.now() - a, reason: String(e && (e.reason || e.name) || ''),
        message: String(e && e.message || e).slice(0, 160) }); }
    }
    return { settled: out.length, ok: out.filter(x => x.ok).length, outcomes: out.filter(x => !x.ok).slice(0, 10) };
  },
  async settleDt(timeoutMs) {
    const p = window.__dtPending; if (!p) return { ERR: 'no-pending' };
    const w = await Promise.race([p.then(() => 'SETTLED'), sleep0(timeoutMs).then(() => 'TIMEOUT')]);
    return { w };
  },
  async flushDataTrack() {
    const t = window.__dt; if (!t) return { ERR: 'no-local-data-track' };
    const a = Date.now();
    try { await t.flush(); return { ok: true, ms: Date.now() - a }; }
    catch (e) { return { ok: false, ms: Date.now() - a, message: String(e && e.message || e).slice(0, 160) }; }
  },
  /** one SDK-level ordinary data write, outcome captured verbatim */
  async sendOne(topic, seq, size, reliable) {
    const t0 = Date.now();
    try {
      await room.localParticipant.publishData(mkPayload(seq, size), { reliable, topic, destinationIdentities: ['sub'] });
      return { ok: true, ms: Date.now() - t0, topic, size, reliable };
    } catch (e) {
      return { ok: false, ms: Date.now() - t0, topic, size, reliable, name: e.name,
        message: String(e && e.message || e).slice(0, 200) };
    }
  },
  /** burst issued without awaiting, so the send queue is really loaded at disconnect time */
  async sendQueued(topic, count, size, reliable) {
    const t0 = Date.now(), settled = [];
    const ps = [];
    for (let i = 0; i < count; i++) {
      ps.push(room.localParticipant.publishData(mkPayload(i, size), { reliable, topic, destinationIdentities: ['sub'] })
        .then(() => settled.push({ seq: i, ok: true, ms: Date.now() - t0 }))
        .catch(e => settled.push({ seq: i, ok: false, ms: Date.now() - t0, name: e.name,
          message: String(e && e.message || e).slice(0, 200) })));
    }
    window.__pending = Promise.allSettled(ps);
    window.__settled = settled;
    return { fired: count };
  },
  async settlePending(timeoutMs) {
    const p = window.__pending; if (!p) return { ERR: 'no-pending' };
    const w = await Promise.race([p.then(() => 'SETTLED'), sleep0(timeoutMs).then(() => 'TIMEOUT')]);
    const s = (window.__settled || []).slice();
    return { w, settled: s.length, ok: s.filter(x => x.ok).length, rejected: s.filter(x => !x.ok).slice(0, 8) };
  },
  async disconnect() {
    const t0 = Date.now();
    try { await room.disconnect(); return { ok: true, ms: Date.now() - t0 }; }
    catch (e) { return { ok: false, ms: Date.now() - t0, name: e.name, message: String(e && e.message || e).slice(0, 200) }; }
  },
  buffers() {
    const o = {};
    for (const [k, ch] of Object.entries(window.__live || {})) o[k] = [ch.readyState, ch.bufferedAmount];
    return o;
  },
  sample() {
    const chans = {};
    for (const [k, ch] of Object.entries(window.__live || {})) chans[k] = { label: ch.label, state: ch.readyState, buffered: ch.bufferedAmount };
    return { tap: window.__tap.summary(), chans, sdk: { data: sdk.data, dt: sdk.dt,
      bufStatus: sdk.bufStatus.slice(-30), errors: sdk.errors }, state: this.state() };
  },
  reset() {
    sdk.data.length = 0; sdk.dt.length = 0; sdk.bufStatus.length = 0; sdk.errors.length = 0;
    window.__pending = null; window.__settled = null; window.__tap.reset();
  },
  peak() { return window.__tap.peak(); },
};
function sleep0(ms) { return new Promise(r => setTimeout(r, ms)); }
</script>`;

export async function runProbe(opts = {}) {
  const url = opts.url, httpUrl = opts.httpUrl, roomName = opts.roomName;
  const legs = opts.legs || ['A', 'B', 'C'];
  const report = { status: 'RUNNING', probe_rev: PROBE_REV, url, httpUrl, roomName, legs_run: legs, arms: {} };
  // A receipt that dies mid-arm is only usable if it says which page disappeared and when, so
  // page and browser lifecycle is recorded rather than inferred from a stack line.
  const watchdog = { created: [], closed: [], crashed: [], browser_disconnected: null };
  let host, browser; const pages = {};

  const mkTok = async (identity, admin) => {
    const t = admin ? new AccessToken(key, secret) : new AccessToken(key, secret, { identity });
    if (admin) t.addGrant({ roomAdmin: true, room: roomName });
    else t.addGrant({ roomJoin: true, room: roomName, canPublish: true, canSubscribe: true, canPublishData: true });
    return t.toJwt();
  };

  try {
    await mkdir('/tmp/c112a/out', { recursive: true });
    const sdkPath = require.resolve('livekit-client');
    const sdkBytes = await readFile(sdkPath);
    host = createServer(async (req, res) => {
      const noCache = { 'cache-control': 'no-store, no-cache, must-revalidate' };
      if (req.url === '/sdk.js') { res.writeHead(200, { 'content-type': 'text/javascript', ...noCache }); res.end(sdkBytes); return; }
      res.writeHead(200, { 'content-type': 'text/html', ...noCache }); res.end(PAGE);
    });
    await new Promise(r => host.listen(0, '127.0.0.1', r));
    const pageUrl = 'http://127.0.0.1:' + host.address().port;

    browser = await chromium.launch({ headless: true, args: ['--no-sandbox'] });
    browser.on('disconnected', () => { watchdog.browser_disconnected = new Date().toISOString(); });
    const context = await browser.newContext();
    await context.addInitScript(TAP_SCRIPT);

    const mkPage = async identity => {
      const page = await context.newPage();
      pages[identity] = page;
      page.__console = [];
      watchdog.created.push({ page: identity, at: new Date().toISOString() });
      page.on('close', () => watchdog.closed.push({ page: identity, at: new Date().toISOString() }));
      page.on('crash', () => watchdog.crashed.push({ page: identity, at: new Date().toISOString() }));
      page.on('console', m => { if (page.__console.length < 60) page.__console.push(m.type() + ':' + m.text().slice(0, 160)); });
      page.on('pageerror', e => { if (page.__console.length < 60) page.__console.push('pageerror:' + String(e).slice(0, 160)); });
      await page.goto(pageUrl);
      await page.evaluate(a => window.h.connect(...a), [url, await mkTok(identity)]);
      return page;
    };
    const reset = async (...ps) => { for (const p of ps) await p.evaluate(() => window.h.reset()); };
    const state = async p => await p.evaluate(() => window.h.state());
    const sample = async p => await p.evaluate(() => window.h.sample());
    const recvTopic = async (p, topic) => await p.evaluate(t => {
      const s = window.h.sample();
      const pick = s.sdk.data.filter(x => x.topic === t);
      return { msgs: pick.length, bytes: pick.reduce((a, x) => a + x.bytes, 0), seqs: pick.map(x => x.seq) };
    }, topic);
    const recvDt = async p => await p.evaluate(() => {
      const s = window.h.sample();
      return { msgs: s.sdk.dt.length, bytes: s.sdk.dt.reduce((a, x) => a + x.bytes, 0), seqs: s.sdk.dt.map(x => x.seq) };
    });
    /** received set vs fired set: a prefix gap means refused/dropped at the tail, holes mean loss in the middle */
    const gap = (seqs, count) => {
      const set = new Set(seqs.filter(x => typeof x === 'number'));
      let prefix = 0; while (prefix < count && set.has(prefix)) prefix++;
      return { expected: count, received: set.size, prefix, holes: [...Array(count).keys()].filter(i => !set.has(i)).slice(0, 12) };
    };
    /** poll sub until its counters stop moving, bounded */
    const settleCounts = async (p, ms = 25000) => {
      let last = null, same = 0;
      const until = Date.now() + ms;
      while (Date.now() < until) {
        const s = await p.evaluate(() => { const x = window.h.sample(); return [x.sdk.data.length, x.sdk.dt.length, Object.values(x.tap).reduce((a, v) => a + (v && v.msgs || 0), 0)]; });
        const cur = JSON.stringify(s);
        if (cur === last && ++same >= 3) return { quiet: true, counters: s };
        if (cur !== last) { same = 0; last = cur; }
        await sleep(700);
      }
      return { quiet: false, counters: JSON.parse(last || '[]'), settle_timeout: true };
    };

    const twirp = async (method, body) => {
      const t0 = Date.now();
      try {
        const res = await fetch(`${httpUrl}/twirp/livekit.RoomService/${method}`, {
          method: 'POST',
          headers: { authorization: 'Bearer ' + await mkTok(null, true), 'content-type': 'application/protobuf' },
          body: new SendDataRequest(body).toBinary(), signal: AbortSignal.timeout(20000),
        });
        return { status: res.status, ms: Date.now() - t0, body: (await res.text()).slice(0, 160) };
      } catch (e) { return { status: 'ERR', ms: Date.now() - t0, name: e.name, message: String(e.message || e).slice(0, 160) }; }
    };
    const apiBurst = async (topic, count, size, conc = 6) => {
      let next = 0; const results = [];
      const worker = async () => {
        for (;;) {
          const i = next++; if (i >= count) return;
          const r = await twirp('SendData', { room: roomName, topic, kind: DataPacket_Kind.RELIABLE, data: mkPayload(i, size) });
          results.push({ seq: i, status: r.status, ms: r.ms, body: r.body, name: r.name, message: r.message });
        }
      };
      const t0 = Date.now();
      await Promise.all(Array.from({ length: conc }, worker));
      const okc = results.filter(r => r.status === 200 || r.status === 204).length;
      return { topic, count, size, concurrency: conc, wall_ms: Date.now() - t0, ok: okc,
        nonok_sample: results.filter(r => !(r.status === 200 || r.status === 204)).slice(0, 5) };
    };

    const pub = await mkPage('pub');
    const sub = await mkPage('sub');
    await pub.waitForFunction(() => (window.h.state().peers || []).includes('sub'), null, { timeout: 30000 });
    await sub.waitForFunction(() => (window.h.state().peers || []).includes('pub'), null, { timeout: 30000 });
    await sleep(1500);

    report.topology = {
      pub_pcs: (await sample(pub)).tap.__pcs, sub_pcs: (await sample(sub)).tap.__pcs,
      pub_channels: Object.keys((await sample(pub)).chans), sub_channels: Object.keys((await sample(sub)).chans),
      sub_channel_labels: Object.fromEntries(Object.entries((await sample(sub)).chans).map(([k, v]) => [k, v.label])),
      pub_channel_options: (await sample(pub)).tap,
    };

    // ---------------- Arm A: two concurrent producers on one peer connection ---------
    if (legs.includes('A')) {
      await reset(pub, sub);
      const pt = await pub.evaluate(n => window.h.publishDataTrack(n), 'dtburst');
      report.arms.A = { publish_data_track: pt };
      assert.ok(pt.ok, 'data track publish must succeed: ' + JSON.stringify(pt));
      await sleep(1500);
      const [bA, bB] = await Promise.all([
        apiBurst('api-rel', 200, 16384, 6),
        pub.evaluate(() => window.h.pushBurst(80, 8192)),
      ]);
      const dtSettle = await pub.evaluate(() => window.h.settleDt(8000));
      const dtOut = await pub.evaluate(() => {
        const o = window.__dtOut || [];
        return { settled: o.length, ok: o.filter(x => x.ok).length, rejected: o.filter(x => !x.ok).slice(0, 6) };
      });
      const dtFlush = await pub.evaluate(() => window.h.flushDataTrack());
      report.arms.A.data_track_settle = { settle: dtSettle, pushes: dtOut, flush: dtFlush };
      const q = await settleCounts(sub);
      const api = await recvTopic(sub, 'api-rel'), dt = await recvDt(sub);
      report.arms.A.api_burst = bA;
      report.arms.A.data_track_push = bB;
      report.arms.A.received = { api: { ...api, ...gap(api.seqs, 200) }, data_track: { ...dt, ...gap(dt.seqs, 80) } };
      report.arms.A.settle = q;
      report.arms.A.sub_transport = (await sample(sub)).tap;
      report.arms.A.pub_peak = await pub.evaluate(() => window.h.peak());
      report.arms.A.overlap = await sub.evaluate(() => {
        const s = window.h.sample();
        const a = s.sdk.data.filter(x => x.topic === 'api-rel').map(x => x.t), d = s.sdk.dt.map(x => x.t);
        if (!a.length || !d.length) return { interleaved: false, reason: 'one producer delivered nothing' };
        return { api_first: a[0], api_last: a.at(-1), dt_first: d[0], dt_last: d.at(-1),
          interleaved: Math.min(...a) <= Math.max(...d) && Math.min(...d) <= Math.max(...a),
          api_between_dt: a.filter(t => t > Math.min(...d) && t < Math.max(...d)).length };
      });
      report.arms.A.sub_errors = (await sample(sub)).sdk.errors.slice(-8);
    }

    // ---------------- Arm B: oversized payloads and >128 KiB bursts ------------------
    // The pinned SDK refuses a single data packet above its own 64 000-byte limit before
    // anything reaches the wire, so "past 128 KiB" can only be produced as an aggregate of
    // many payloads. Both readings are recorded: the per-message boundary (a client-side
    // fact that must nonetheless match on both servers) and the aggregate burst.
    if (legs.includes('B')) {
      await reset(pub, sub);
      const single = [];
      for (const size of [16384, 63992, 64000, 64001, 65536, 131073]) {
        for (const reliable of [true, false]) {
          const topic = 'b-' + (reliable ? 'r' : 'l') + '-' + size;
          single.push(await pub.evaluate(a => window.h.sendOne(...a), [topic, size, size, reliable]));
          await sleep(300);
        }
      }
      const perTopic = {};
      for (const r of single) perTopic[r.topic] = { sdk: { ok: r.ok, ms: r.ms, name: r.name, message: r.message }, recv: await recvTopic(sub, r.topic) };

      const BURST_N = 40, BURST_SIZE = 63000;   // 2.52 MB aggregate per producer
      const t0 = Date.now();
      await pub.evaluate(a => window.h.sendQueued(...a), ['b-queued', BURST_N, BURST_SIZE, true]);
      const q1settled = await pub.evaluate(() => window.h.settlePending(20000));
      const queued_ms = Date.now() - t0;
      // SDK promises settle when the bytes are handed to the browser association, so the
      // subscriber side must be allowed to go quiet before a count is taken.
      const s1 = await settleCounts(sub);
      const q1 = await recvTopic(sub, 'b-queued');
      const t1 = Date.now();
      const awaited = [];
      for (let i = 0; i < BURST_N; i++) awaited.push(await pub.evaluate(a => window.h.sendOne(...a), ['b-await', i, BURST_SIZE, true]));
      const s2 = await settleCounts(sub);
      const q2 = await recvTopic(sub, 'b-await');
      // server-originated ordinary writer: no client-side payload cap applies here
      const nodeB = await apiBurst('b-api', 128, 32768, 8);   // 4.19 MB
      const s3 = await settleCounts(sub);
      const q3 = await recvTopic(sub, 'b-api');
      // second producer on the same association: the DataTrack relay, frames larger than the
      // SDK's 16 000-byte data-track chunk, issued sequentially and then concurrently.
      const ensure = await pub.evaluate(n => window.h.ensureDataTrack(n), 'dtburst-b');
      await sleep(1200);
      const dtSeq = await pub.evaluate(() => window.h.pushAwaited(40, 60000));
      await pub.evaluate(() => window.h.flushDataTrack());
      const s4 = await settleCounts(sub);
      const q4 = await recvDt(sub);
      const tapSeq = (await sample(sub)).tap._data_track;
      await reset(pub, sub);
      const dtConc = await pub.evaluate(() => window.h.pushBurst(24, 60000));
      const dtConcSettle = await pub.evaluate(() => window.h.settleDt(20000));
      const dtConcPushes = await pub.evaluate(() => {
        const o = window.__dtOut || [];
        return { settled: o.length, ok: o.filter(x => x.ok).length, rejected: o.filter(x => !x.ok).slice(0, 5) };
      });
      await pub.evaluate(() => window.h.flushDataTrack());
      const s5 = await settleCounts(sub);
      const q5 = await recvDt(sub);
      const tapConc = (await sample(sub)).tap._data_track;
      report.arms.B = {
        oversized_single: single, per_topic: perTopic,
        queued_burst: { fired: BURST_N, size: BURST_SIZE, wall_ms: queued_ms, settle: q1settled,
          settle_counts: s1, ...gap(q1.seqs, BURST_N), recv_bytes: q1.bytes },
        awaited_burst: { fired: BURST_N, size: BURST_SIZE, wall_ms: Date.now() - t1,
          ok: awaited.filter(x => x.ok).length, rejected: awaited.filter(x => !x.ok).slice(0, 6),
          slowest_ms: Math.max(...awaited.map(x => x.ms || 0)), settle_counts: s2,
          ...gap(q2.seqs, BURST_N), recv_bytes: q2.bytes },
        api_burst: { ...nodeB, settle_counts: s3, ...gap(q3.seqs, 128), recv_bytes: q3.bytes },
        data_track_sequential: { publish: ensure, pushes: dtSeq, settle_counts: s4,
          ...gap(q4.seqs, 40), recv_bytes: q4.bytes,
          dc_raw: { msgs: tapSeq.msgs, bytes: tapSeq.bytes, size_hist: tapSeq.size_hist } },
        data_track_concurrent: { fired: dtConc, settle: dtConcSettle, pushes: dtConcPushes,
          settle_counts: s5, ...gap(q5.seqs, 24), recv_bytes: q5.bytes,
          dc_raw: { msgs: tapConc.msgs, bytes: tapConc.bytes, size_hist: tapConc.size_hist } },
        pub_peak: await pub.evaluate(() => window.h.peak()),
        sub_transport: (await sample(sub)).tap,
        pub_buf_status: (await sample(pub)).sdk.bufStatus,
        sub_errors: (await sample(sub)).sdk.errors.slice(-8),
      };
    }

    // ---------------- Arm C: close/disconnect while writes are queued ----------------
    if (legs.includes('C')) {
      await reset(pub, sub);
      // C1 publisher disconnects while its own reliable queue is loaded
      await pub.evaluate(() => window.h.sendQueued('c1', 30, 63000, true));
      await sleep(150);
      const bufAt = await pub.evaluate(() => window.h.buffers());
      const disc = await pub.evaluate(() => window.h.disconnect());
      const bufAfter = [];
      for (const w of [100, 500, 1500]) { await sleep(w === 100 ? 100 : 400); bufAfter.push({ at_ms: w, v: await pub.evaluate(() => window.h.buffers()) }); }
      const settled = await pub.evaluate(() => window.h.settlePending(8000));
      const c1settle = await settleCounts(sub);
      const c1 = await recvTopic(sub, 'c1');
      report.arms.C = {
        c1: { disconnect: disc, buffered_at_disconnect: bufAt, buffered_after_disconnect: bufAfter,
          pending_promises: settled, settle_counts: c1settle,
          received: { ...c1, ...gap(c1.seqs, 30) },
          sub_state: await state(sub), sub_errors: (await sample(sub)).sdk.errors.slice(-6) },
      };
      // C2 subscriber destroyed while the server still has a burst queued for it
      const pub2 = await mkPage('pub2');
      await pub2.waitForFunction(() => (window.h.state().peers || []).includes('sub'), null, { timeout: 30000 });
      const pt2 = await pub2.evaluate(n => window.h.publishDataTrack(n), 'dt2');
      await sleep(1200);
      const rssBefore = await rss(opts.serverPid);
      const burstP = apiBurst('c2', 150, 32768, 8);
      await sleep(150);
      const subDisc = await sub.evaluate(() => window.h.disconnect());
      const burst = await burstP;
      await sleep(2000);
      const rssMid = await rss(opts.serverPid);
      // abrupt variant: a second subscriber is closed at the renderer, mid-burst
      const sub3 = await mkPage('sub3');
      await sub3.waitForFunction(() => (window.h.state().peers || []).includes('pub2'), null, { timeout: 30000 });
      const burst2P = apiBurst('c4', 120, 32768, 8);
      await sleep(150);
      await sub3.close();
      const burst2 = await burst2P;
      await sleep(2000);
      const rssAfter = await rss(opts.serverPid);
      // after both departures the server must still serve a fresh subscriber
      const sub4 = await mkPage('sub4');
      await sub4.waitForFunction(() => (window.h.state().peers || []).includes('pub2'), null, { timeout: 30000 });
      await sleep(1000);
      const small = await twirp('SendData', { room: roomName, topic: 'c3', kind: DataPacket_Kind.RELIABLE, data: mkPayload(0, 4096) });
      await sleep(1200);
      const r3 = await recvTopic(sub4, 'c3');
      const push = await pub2.evaluate(() => window.h.pushAwaited(12, 4096));
      await sleep(1500);
      const dt4 = await recvDt(sub4);
      report.arms.C.c2 = {
        graceful_sub_disconnect: subDisc, abrupt_sub_close: { topic: 'c4' },
        api_burst_graceful: { ...burst, ...gap((await recvTopic(sub, 'c2')).seqs, 150) },
        api_burst_abrupt: { ...burst2 },
        data_track_publish: pt2, fresh_sub: {
          twirp_small: small, recv_c3: r3, push_awaited: push, recv_data_track: dt4,
          state: await state(sub4),
        },
        server: { pid: opts.serverPid, rss_before: rssBefore, rss_mid: rssMid, rss_after: rssAfter,
          alive_after: await alive(opts.serverPid) },
        pub2_state: await state(pub2),
      };
      // C3: the same release semantics on the DataTrack writer: frames queued, then the
      // publisher disconnects while the association still holds bytes.
      await reset(pub2, sub4);
      const dtBefore = await recvDt(sub4);
      const bufBefore = await pub2.evaluate(() => window.h.buffers());
      const fired = await pub2.evaluate(() => window.h.pushBurst(30, 60000));
      await sleep(200);
      const bufQueued = await pub2.evaluate(() => window.h.buffers());
      const disc3 = await pub2.evaluate(() => window.h.disconnect());
      await sleep(2500);
      const out3 = await pub2.evaluate(() => {
        const o = window.__dtOut || [];
        return { settled: o.length, ok: o.filter(x => x.ok).length,
          rejected: o.filter(x => !x.ok).slice(0, 6), pending: (window.__dtPending ? 'handle' : 'none') };
      });
      const settle3 = await pub2.evaluate(() => window.h.settleDt(8000));
      const s3c = await settleCounts(sub4);
      const dtAfter = await recvDt(sub4);
      const tapAfter = (await sample(sub4)).tap._data_track;
      report.arms.C.c3_data_track_disconnect = {
        fired, buffered_before: bufBefore, buffered_at_disconnect: bufQueued,
        buffered_after: await pub2.evaluate(() => window.h.buffers()),
        disconnect: disc3, futures: out3, settle: settle3,
        sub_recv_before: dtBefore.msgs, sub_recv_after: { ...dtAfter, ...gap(dtAfter.seqs, 30) },
        sub_dc_raw: { msgs: tapAfter.msgs, bytes: tapAfter.bytes, size_hist: tapAfter.size_hist },
        settle_counts: s3c,
        sub_state: await state(sub4), server_alive: await alive(opts.serverPid),
      };
    }

    report.tap_errors = {};
    for (const [k, p] of Object.entries(pages)) {
      report.tap_errors[k] = await p.evaluate(() => window.__tapErr || null).catch(() => 'page-gone');
    }
    report.page_console = Object.fromEntries(Object.entries(pages).map(([k, p]) => [k, p.__console.slice(-10)]));
    report.watchdog = watchdog;
    report.status = 'PROBE_DONE';
  } catch (e) {
    report.status = 'PROBE_FAIL';
    report.error = String((e && e.stack) || e);
    // which page vanished, and what it printed last — without this a mid-arm failure has no cause
    report.watchdog = watchdog;
    report.page_states = Object.fromEntries(Object.entries(pages).map(([k, p]) =>
      [k, { closed: p.isClosed(), last_console: (p.__console || []).slice(-6) }]));
  } finally {
    if (browser) await browser.close().catch(() => {});
    if (host) host.close();
  }
  return report;
}
