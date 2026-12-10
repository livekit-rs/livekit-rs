// Real Chromium publish through the ordinary /rtc signaling path (fake capture devices, genuine encode/RTP).
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';

const here = dirname(fileURLToPath(import.meta.url));
const require = createRequire(join(here, '..', 'package.json'));
const sdk = await readFile(require.resolve('livekit-client'));
const url = process.env.LIVEKIT_URL, token = process.env.LIVEKIT_TOKEN;
const duration = Number(process.env.PUBLISH_SECONDS || '12');
const html = '<!doctype html><meta charset="utf-8"><script src="/lk.js"></script>';
const server = createServer((req, res) => {
  res.writeHead(200, { 'content-type': req.url === '/lk.js' ? 'text/javascript' : 'text/html' });
  res.end(req.url === '/lk.js' ? sdk : html);
});
await new Promise((r) => server.listen(0, '127.0.0.1', r));
const port = server.address().port;
const emit = (o) => process.stdout.write(JSON.stringify(o) + '\n');
let status = 'FAIL';
const { chromium } = require('playwright');
const browser = await chromium.launch({ headless: true, channel: process.env.BROWSER_CHANNEL || undefined,
  args: ['--no-sandbox', '--use-fake-device-for-media-capture', '--use-fake-ui-for-media-stream',
    '--autoplay-policy=no-user-gesture-required'] });
try {
  const page = await browser.newPage();
  await page.goto(`http://127.0.0.1:${port}/`);
  const result = await page.evaluate(async (a) => {
    // Capture the SDK's peer connections without depending on its internals: every
    // outbound-rtp counter below is a client-side sighting of what the browser sent.
    const pcs = [];
    const Orig = window.RTCPeerConnection;
    window.RTCPeerConnection = function (...args) { const pc = new Orig(...args); pcs.push(pc); return pc; };
    window.RTCPeerConnection.prototype = Orig.prototype;
    const room = new window.LivekitClient.Room();
    const log = [];
    room.on('localTrackPublished', ({ track }) => log.push({ e: 'published', sid: track.sid, kind: track.kind }));
    room.on('participantConnected', () => log.push({ e: 'connected' }));
    room.on('error', (err) => log.push({ e: 'error', message: String((err && err.message) || err) }));
    const stream = await navigator.mediaDevices.getUserMedia({ audio: true,
      video: { width: 640, height: 360, frameRate: 30 } });
    await room.connect(a.url, a.token);
    for (const track of stream.getTracks()) await room.localParticipant.publishTrack(track);
    await new Promise((r) => setTimeout(r, a.wait));
    const reports = [];
    for (const pc of pcs) {
      try {
        const stats = await pc.getStats();
        stats.forEach((s) => {
          if (s.type === 'outbound-rtp') reports.push({ kind: s.kind, bytesSent: s.bytesSent,
            framesSent: s.framesSent, packetsSent: s.packetsSent, rid: s.rid || '',
            frameWidth: s.frameWidth, frameHeight: s.frameHeight });
        });
      } catch (e) { reports.push({ error: String(e) }); }
    }
    const local = room.localParticipant.trackPublications ? Object.values(room.localParticipant.trackPublications)
      .map((p) => ({ kind: p.kind, sid: p.sid, muted: p.isMuted })) : [];
    return { log, local, reports, sid: room.localParticipant.sid,
      identity: room.localParticipant.identity, engine: room.connectionState };
  }, { url, token, wait: duration * 1000 });
  emit({ phase: 'published', ...result });
  status = result.log.some((x) => x.e === 'published') ? 'PUBLISHED' : 'NO_PUBLISH';
  await page.close();
} finally {
  await browser.close().catch(() => {});
  await new Promise((r) => server.close(r));
  emit({ phase: 'closed', status });
}
process.exit(status === 'PUBLISHED' ? 0 : 1);
