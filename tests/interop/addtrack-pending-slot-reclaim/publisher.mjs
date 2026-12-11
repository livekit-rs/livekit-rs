// Real Chromium publisher driving the AddTrack admission gate against one launched engine.
//
// The signal leg is the pinned SDK's own connection (so the publisher PeerConnection really
// connects, which is what arms fixed Go's publication monitor), while the AddTrack declarations
// themselves go out through `room.engine.client.sendRequest` with synthetic cids: the gate being
// measured is reached by declaring tracks whose media never arrives, which no public SDK call can
// arrange. Every WebSocket frame in both directions is mirrored losslessly and decoded here with
// the pinned @livekit/protocol, so the witness is the wire, not the SDK's interpretation of it.
//
//   LIVEKIT_URL=ws://127.0.0.1:PORT LIVEKIT_TOKEN=... OUT=/abs/result.json node publisher.mjs
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createServer } from 'node:http';
import { createHash } from 'node:crypto';
import { readFile, writeFile } from 'node:fs/promises';

const here = dirname(fileURLToPath(import.meta.url));
const require = createRequire(join(here, '..', 'package.json'));
const sdk = await readFile(require.resolve('livekit-client'));
const { SignalRequest, SignalResponse, AddTrackRequest } = require('@livekit/protocol');

const url = process.env.LIVEKIT_URL;
const token = process.env.LIVEKIT_TOKEN;
const out = process.env.OUT;
if (!url || !token || !out) throw new Error('LIVEKIT_URL, LIVEKIT_TOKEN and OUT are required');
const RUN = process.env.RUN_TAG || 'run';
const WAIT_MS = Number(process.env.WAIT_MS || '31000');
const FILL_MAX = Number(process.env.FILL_MAX || '30');
const SDK_VERSION = JSON.parse(await readFile(join(here, '..', 'node_modules', 'livekit-client',
  'package.json'), 'utf8')).version;

const emit = (o) => process.stdout.write(JSON.stringify(o) + '\n');
const server = createServer((req, res) => {
  res.writeHead(200, { 'content-type': req.url === '/lk.js' ? 'text/javascript' : 'text/html' });
  res.end(req.url === '/lk.js' ? sdk : '<!doctype html><meta charset="utf-8"><script src="/lk.js"></script>');
});
await new Promise((r) => server.listen(0, '127.0.0.1', r));
const pagePort = server.address().port;

const { chromium } = require('playwright');
const browser = await chromium.launch({
  headless: true, channel: process.env.BROWSER_CHANNEL || undefined,
  args: ['--no-sandbox', '--use-fake-device-for-media-capture', '--use-fake-ui-for-media-stream',
    '--autoplay-policy=no-user-gesture-required'],
});

const result = {
  run: RUN, profile: 'addtrack-pending-slot-reclaim', sdk: SDK_VERSION, url, wait_ms: WAIT_MS,
  fill_max: FILL_MAX, phases: [], frames: [], page_errors: [], status: 'FAIL',
};

const REASON = { 0: 'OK', 1: 'NOT_FOUND', 2: 'NOT_ALLOWED', 3: 'LIMIT_EXCEEDED', 4: 'QUEUED',
  5: 'UNSUPPORTED_TYPE', 6: 'UNCLASSIFIED_ERROR' };
const decode = (b64) => SignalResponse.fromBinary(Buffer.from(b64, 'base64'));
const kindOf = (m) => m.message?.case || 'none';
const oneof = (o) => (o && o.case ? o.value : null);

/** The fields that describe one AddTrack answer, taken off the wire. */
function shape(resp) {
  const caseName = kindOf(resp);
  const v = oneof(resp.message) || {};
  if (caseName === 'requestResponse') {
    const echo = oneof(v.request);
    return {
      case: 'requestResponse', reason: REASON[v.reason] ?? v.reason, reason_number: v.reason ?? 0,
      message: v.message ?? '', request_id: v.request_id ?? 0, has_request: !!v.request,
      request_case: v.request?.case ?? null,
      echo_cid: echo?.cid ?? null, echo_sid: echo?.sid ?? null, echo_name: echo?.name ?? null,
      echo_type: String(echo?.type ?? null), echo_source: String(echo?.source ?? null),
      echo_muted: echo?.muted ?? null, echo_width: echo?.width ?? null,
      echo_height: echo?.height ?? null, echo_layer: String(echo?.layer ?? null),
      echo_audio_features: (echo?.audioFeatures || []).length,
      echo_json: echo ? JSON.stringify(echo.toJson({ emitDefaultValues: true })) : null,
    };
  }
  if (caseName === 'trackPublished') {
    return { case: 'trackPublished', cid: v.cid ?? null, sid: v.track?.sid ?? null,
      type: String(v.track?.type ?? null), source: String(v.track?.source ?? null) };
  }
  if (caseName === 'trackUnpublished') {
    return { case: 'trackUnpublished', sid: v.trackSid ?? null };
  }
  if (caseName === 'join') {
    const ci = v.participant?.sdkClientInfo;
    return { case: 'join', server_version: v.serverVersion ?? null,
      node_id: v.nodeId ?? null, peer_id: v.peerId ?? null,
      participant_sid: v.participant?.sid ?? null,
      client_protocol: ci?.protocol ?? null, client_sdk: String(ci?.sdk ?? null),
      client_capabilities: (ci?.capabilities || []).map(String).sort(),
      subscriber_primary: v.subscriberPrimary ?? null,
      codecs: (v.enabledCodecs?.publish || []).map((c) => c.mime).sort() };
  }
  if (caseName === 'offer') { return { case: 'offer', id: v.id ?? null }; }
  if (caseName === 'answer') { return { case: 'answer', id: v.id ?? null }; }
  if (caseName === 'participantUpdate') {
    return { case: 'participantUpdate', state: String(v.state ?? null) };
  }
  return { case: caseName };
}

async function main() {
  const page = await browser.newPage();
  page.on('pageerror', (e) => result.page_errors.push(String(e && e.message || e)));
  await page.goto(`http://127.0.0.1:${pagePort}/`);
  await page.evaluate(async () => {
    // Mirror every frame of every socket the SDK opens, in order, without consuming it.
    window.__frames = [];
    window.__phase = 'join';
    const Orig = window.WebSocket;
    const note = (ws, dir, data) => {
      if (ws.__kind !== 'signal') return;
      const raw = data instanceof ArrayBuffer ? new Uint8Array(data)
        : (data instanceof Uint8Array ? data : null);
      if (!raw) return;
      let bin = '';
      for (let i = 0; i < raw.length; i += 1) bin += String.fromCharCode(raw[i]);
      window.__frames.push({ phase: window.__phase, dir, at: Date.now(),
        b64: btoa(bin), bytes: raw.length });
    };
    window.WebSocket = function (u, protocols) {
      const ws = protocols === undefined ? new Orig(u) : new Orig(u, protocols);
      if (String(u).includes('/rtc')) {
        ws.__kind = 'signal';
        window.__wsUrl = String(u);
        const orig = ws.send.bind(ws);
        ws.send = (data) => { note(ws, 'out', data); return orig(data); };
        ws.addEventListener('message', (ev) => note(ws, 'in', ev.data));
      }
      return ws;
    };
    window.WebSocket.prototype = Orig.prototype;
    for (const k of ['CONNECTING', 'OPEN', 'CLOSING', 'CLOSED']) window.WebSocket[k] = Orig[k];
    window.__pcs = [];
    const OrigPC = window.RTCPeerConnection;
    window.RTCPeerConnection = function (...a) {
      const pc = new OrigPC(...a);
      window.__pcs.push(pc);
      pc.__localSends = 0;
      for (const m of ['addTrack', 'addTransceiver']) {
        const orig = pc[m].bind(pc);
        pc[m] = (...x) => { pc.__localSends += 1; return orig(...x); };
      }
      pc.addEventListener('connectionstatechange', () => {
        window.__pcStates.push({ n: window.__pcs.indexOf(pc), connection: pc.connectionState,
          ice: pc.iceConnectionState, signaling: pc.signalingState, at: Date.now() });
      });
      return pc;
    };
    window.RTCPeerConnection.prototype = OrigPC.prototype;
    window.__pcStates = [];
    // The publisher leg is whichever PC this page put local media on; that is the connection whose
    // "initially connected" edge arms the baseline's publication monitor, so it is named explicitly.
    window.__pcSummary = () => window.__pcs.map((p, n) => ({ n, local_sends: p.__localSends,
      connection: p.connectionState, ice: p.iceConnectionState, signaling: p.signalingState }));
    window.__send = (msg) => {
      const client = window.__room.engine.client;
      if (typeof client.sendRequest !== 'function') throw new Error('SDK internal sendRequest seam changed');
      client.sendRequest(msg);
    };
    window.__setPhase = (p) => { window.__phase = p; };
    window.__take = () => { const f = window.__frames; window.__frames = []; return f; };
  });

  const drain = async () => {
    const raw = await page.evaluate(() => window.__take());
    const rows = raw.map((f) => ({ ...f, phase: f.phase,
    shape: f.dir === 'in' ? shape(decode(f.b64)) : null,
    sent: f.dir === 'out' ? (() => {
      const m = SignalRequest.fromBinary(Buffer.from(f.b64, 'base64'));
      const caseName = m.message?.case;
      if (caseName === 'join') {
        const j = oneof(m.message);
        const ci = j?.clientInfo;
        return { case: 'join', add_track_requests: (j?.addTrackRequests || []).length,
          reconnect: j?.reconnect ?? null, client_protocol: ci?.protocol ?? null,
          sdk: ci?.sdk ?? null, sdk_version: ci?.version ?? null,
          capabilities: (ci?.capabilities || []).map(String).sort() };
      }
      return { case: caseName };
    })() : null }));
    result.frames.push(...rows);
    return rows;
  };
  const since = (mark) => result.frames.slice(mark);
  const addTrack = (cid, extra = {}) => ({ case: 'addTrack',
    value: { cid, name: cid, type: 1, source: 1, width: 640, height: 480, muted: false, layer: 2,
      audioFeatures: [], packetTrailerFeatures: [], ...extra } });
  const setPhase = async (p) => { await drain(); await page.evaluate((x) => window.__setPhase(x), p); };
  const waitFor = async (pred, budget = 8000) => {
    const mark = result.frames.length;
    const until = Date.now() + budget;
    while (Date.now() < until) {
      await new Promise((r) => setTimeout(r, 60));
      await drain();
      const hit = since(mark).find((f) => f.dir === 'in' && pred(f.shape));
      if (hit) return hit;
    }
    return null;
  };

  // ---- join + one genuine publication, so the publisher PC is connected on both engines
  await page.evaluate((u) => { window.__url = u; }, url);
  await page.evaluate(async (t) => {
    window.__room = new window.LivekitClient.Room();
    await window.__room.connect(window.__url, t, { autoSubscribe: false });
  }, token);
  await new Promise((r) => setTimeout(r, 300));
  await drain();
  const joined = result.frames.find((f) => f.dir === 'in' && f.shape.case === 'join');
  result.join = joined?.shape ?? null;
  const audio = await page.evaluate(async () => {
    const stream = await navigator.mediaDevices.getUserMedia({ audio: true });
    const pub = await window.__room.localParticipant.publishTrack(stream.getAudioTracks()[0]);
    return { sid: pub?.trackSid ?? null, cid: pub?.sid ?? null };
  });
  const audioPub = await waitFor((s) => s && s.case === 'trackPublished', 15000);
  result.audio = { ...audio, published: !!audioPub, shape: audioPub?.shape ?? null };
  const pcState = await page.evaluate(() => {
    const all = window.__pcSummary();
    const pub = all.filter((p) => p.local_sends > 0);
    const top = pub.sort((a, b) => b.local_sends - a.local_sends)[0] || null;
    return { publisher: top, pcs: all, candidate_count: pub.length,
      sdkSid: window.__room.localParticipant.sid };
  });
  result.publisher_pc = pcState;
  result.pc_states = await page.evaluate(() => window.__pcStates);
  const wsUrl = await page.evaluate(() => window.__wsUrl || null);
  // The join is carried in the URL query by this SDK build, so the query is the only place the
  // join-time client info is visible. Record which keys are there and a digest of the join body —
  // not the access token, which the receipt must not carry.
  const q = wsUrl ? Object.fromEntries(new URL(wsUrl).searchParams) : {};
  result.signal_query = { keys: Object.keys(q).sort(),
    join_request_sha256: q.join_request ? createHash('sha256').update(q.join_request).digest('hex') : null,
    join_request_bytes: q.join_request ? q.join_request.length : null };
  emit({ phase: 'join', audio: result.audio, pc: pcState });

  // ---- phase A: same-cid queueing on a host cid, measured while there is cap headroom
  await setPhase('queued-cap');
  const queued = [];
  for (let i = 0; i < 6; i += 1) {
    await page.evaluate((m) => window.__send(m), addTrack('owned-q-host'));
    const hit = await waitFor((s) => s && (s.case === 'requestResponse' || s.case === 'trackPublished'), 6000);
    queued.push({ attempt: i, shape: hit?.shape ?? null });
    if (!hit) break;
  }
  result.phases.push({ phase: 'queued-cap', probe: 'owned-q-host', answers: queued });
  emit({ phase: 'queued-cap', answers: queued.map((q) => q.shape) });

  // ---- phase B: AddTrack with a sid that does not exist
  await setPhase('unknown-sid');
  await page.evaluate((m) => window.__send(m), addTrack('owned-sid-probe', { sid: 'TR_nonexistent000000' }));
  const nf = await waitFor((s) => s && s.case === 'requestResponse', 6000);
  result.phases.push({ phase: 'unknown-sid', answer: nf?.shape ?? null });
  emit({ phase: 'unknown-sid', answer: nf?.shape ?? null });

  // ---- phase C: fill the pending slots with declarations whose media never arrives
  await setPhase('fill');
  const fill = [];
  for (let i = 0; i < FILL_MAX; i += 1) {
    const cid = `owned-fill-${i}`;
    await page.evaluate((m) => window.__send(m), addTrack(cid));
    const hit = await waitFor((s) => s && (s.case === 'requestResponse' || s.case === 'trackPublished'), 6000);
    const sh = hit?.shape ?? null;
    fill.push({ i, cid, shape: sh });
    if (!sh) break;
    if (sh.case === 'requestResponse') break; // cap reached (or refused): stop filling
  }
  const capAnswer = fill[fill.length - 1]?.shape;
  const accepted = fill.filter((f) => f.shape && f.shape.case === 'trackPublished').length;
  result.phases.push({ phase: 'fill', declared: fill.length, accepted, cap_answer: capAnswer });
  emit({ phase: 'fill', declared: fill.length, accepted, cap: capAnswer });

  // ---- phase D: at the cap, a cid that already has queued entries. Fixed Go decides the
  // pending-slot cap first, so the answer is LIMIT_EXCEEDED; a gate that checks cid-busy first
  // answers QUEUED instead.
  await setPhase('cap-dup-cid');
  await page.evaluate((m) => window.__send(m), addTrack('owned-q-host'));
  const dup = await waitFor((s) => s && (s.case === 'requestResponse' || s.case === 'trackPublished'), 6000);
  result.phases.push({ phase: 'cap-dup-cid', answer: dup?.shape ?? null });
  emit({ phase: 'cap-dup-cid', answer: dup?.shape ?? null });

  // ---- phase E: cross the 30s publication wait, then declare one more track
  await setPhase('wait');
  await new Promise((r) => setTimeout(r, WAIT_MS));
  result.pc_states_after_wait = await page.evaluate(() => window.__pcSummary());
  await setPhase('reclaim-probe');
  const beforeProbe = result.frames.length;
  await page.evaluate((m) => window.__send(m), addTrack('owned-probe-after-wait'));
  const probe = await waitFor((s) => s && (s.case === 'requestResponse' || s.case === 'trackPublished'), 10000);
  await new Promise((r) => setTimeout(r, 1500));
  await drain();
  const rows = since(beforeProbe);
  const after = rows.filter((f) => f.dir === 'in').map((f) => f.shape);
  // The probe request's timestamp is the zero point: a reclaim that happens *inside* the AddTrack
  // admission gate lands milliseconds after it, while a background sweep would be uncorrelated.
  const reqAt = (rows.find((f) => f.dir === 'out' && f.sent?.case === 'addTrack') || {}).at ?? null;
  const unpub = rows.filter((f) => f.dir === 'in' && f.shape.case === 'trackUnpublished');
  const published = result.frames.filter((f) => f.dir === 'in' && f.shape.case === 'trackPublished'
    && f.phase !== 'reclaim-probe').map((f) => f.shape.sid);
  const lastDecl = Math.max(...result.frames.filter((f) => f.dir === 'in'
    && f.shape.case === 'trackPublished' && f.phase !== 'reclaim-probe')
    .map((f) => f.at).concat([-1]));
  const audioSid = result.audio?.shape?.sid ?? null;
  const reclaimed = unpub.map((f) => f.shape.sid);
  result.phases.push({
    phase: 'reclaim-probe', answer: probe?.shape ?? null,
    unpublished_seen: unpub.length,
    reclaimed_sids: [...reclaimed].sort(),
    reclaimed_offsets_ms: reqAt === null ? null : unpub.map((f) => f.at - reqAt).sort((a, b) => a - b),
    published_sids_before_probe: [...new Set(published)].sort(),
    // The budget the baseline's publishWaitDuration has to be inside of; recorded so a receipt shows
    // the probe really was issued after the wait elapsed rather than trusting WAIT_MS alone.
    last_decl_to_probe_ms: lastDecl < 0 ? null : (reqAt === null ? null : reqAt - lastDecl),
    live_audio_reclaimed: audioSid ? reclaimed.includes(audioSid) : null,
    cases_after_probe: after.reduce((acc, s) => { acc[s.case] = (acc[s.case] || 0) + 1; return acc; }, {}),
  });
  emit({ phase: 'reclaim-probe', answer: probe?.shape ?? null,
    unpublished: unpub.length,
    offsets: result.phases[result.phases.length - 1].reclaimed_offsets_ms });

  await page.evaluate(async () => { await window.__room.disconnect(); });
  await new Promise((r) => setTimeout(r, 400));
  await drain();
  result.frame_total = result.frames.length;
  result.status = 'DONE';
}

let code = 0;
try {
  await main();
} catch (e) {
  result.error = String(e && e.stack || e);
  code = 1;
} finally {
  await browser.close().catch(() => {});
  server.close();
  await writeFile(out, JSON.stringify(result, null, 2));
  emit({ status: result.status, frames: result.frames.length, error: result.error || null });
}
process.exit(code);
