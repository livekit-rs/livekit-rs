/** Event plan for the webhook dispatch-metrics pair: authenticated raw WebSocket
 * signaling joins and closes on one room, the trigger both production servers feed
 * their webhook notifier from. Stage `simple` is one join + close. Stage `synced`
 * connects one client and leaves it connected, waits until the sink has actually
 * received that first event (which proves the queue worker dequeued it and is blocked
 * in the slow response), joins+closes three more clients while it is blocked, then
 * closes the first client. Room names carry the side suffix because the sink is shared
 * by both servers and must attribute each POST.
 * No SDK, no browser, no media/RTP, no fake RPC. */
import assert from 'node:assert/strict';
import {createHmac} from 'node:crypto';
const base = process.argv[2], room = process.argv[3], stage = process.argv[4] || 'simple';
const sinkUrl = process.env.SINK_URL;
assert.ok(base && room, 'server base URL and room name required');
if (stage === 'synced') assert.ok(sinkUrl, 'SINK_URL required for the synced stage');
const key = process.env.LIVEKIT_API_KEY || 'devkey', secret = process.env.LIVEKIT_API_SECRET || 'secret';
function token(identity) {
  const e = (v) => Buffer.from(JSON.stringify(v)).toString('base64url');
  const v = `${e({alg: 'HS256', typ: 'JWT'})}.${e({iss: key, sub: identity,
    exp: Math.floor(Date.now() / 1000) + 3600,
    video: {roomJoin: true, room, canPublish: false, canSubscribe: false}})}`;
  return v + '.' + createHmac('sha256', secret).update(v).digest('base64url');
}
async function connect(identity) {
  const ep = new URL(base);
  ep.protocol = ep.protocol === 'https:' ? 'wss:' : 'ws:';
  ep.pathname = '/rtc'; ep.search = '';
  ep.searchParams.set('access_token', token(identity));
  ep.searchParams.set('protocol', '17');
  ep.searchParams.set('sdk', 'js');
  const sock = new WebSocket(ep);
  sock.binaryType = 'arraybuffer';
  await new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error(identity + ': no JoinResponse')), 15000);
    sock.addEventListener('message', () => { clearTimeout(t); resolve(); }, {once: true});
    sock.addEventListener('error', () => { clearTimeout(t); reject(new Error(identity + ': ws error')); });
    sock.addEventListener('close', () => { clearTimeout(t); reject(new Error(identity + ': closed pre-join')); });
  });
  return sock;
}
async function close(sock) {
  await new Promise((resolve) => {
    if (sock.readyState >= 2) return resolve();
    sock.addEventListener('close', resolve);
    try { sock.close(); } catch { resolve(); }
  });
}
const hold = (ms) => new Promise((r) => setTimeout(r, ms));
async function sinkCount() {
  const r = await fetch(sinkUrl + '/count', {signal: AbortSignal.timeout(3000)});
  return (await r.json()).count;
}
const seen = [];
if (stage === 'simple') {
  const a = await connect('a');
  await hold(400);
  await close(a);
  seen.push('a');
} else {
  const a = await connect('a');
  const end = Date.now() + 25000;
  let count = 0;
  while (count < 1 && Date.now() < end) {
    count = await sinkCount();
    if (count < 1) await hold(50);
  }
  assert.ok(count >= 1, 'the first event must reach the sink before the backlog builds');
  for (const identity of ['b', 'c', 'd']) {
    const peer = await connect(identity);
    await hold(120);
    await close(peer);
    seen.push(identity);
  }
  // Closing `a` last keeps its event out of the blocked window.
  await close(a);
  seen.push('a:late');
}
console.log(JSON.stringify({stage, room, ordered: seen}));
