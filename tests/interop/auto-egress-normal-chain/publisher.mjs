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
const media = process.env.PUBLISH_MEDIA || 'both';
if (!['audio', 'video', 'both'].includes(media)) throw new Error('Invalid PUBLISH_MEDIA');
const republish = process.env.REPUBLISH_VIDEO === '1';
if (republish && media !== 'video') throw new Error('REPUBLISH_VIDEO requires PUBLISH_MEDIA=video');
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
const progress = (stage) => {
  if (process.env.RECORD_PROGRESS === '1') emit({ phase: 'progress', stage });
};
progress('launch');
const { chromium } = require('playwright');
const browser = await chromium.launch({ headless: true, channel: process.env.BROWSER_CHANNEL || undefined,
  args: ['--no-sandbox', '--use-fake-device-for-media-capture', '--use-fake-ui-for-media-stream',
    '--autoplay-policy=no-user-gesture-required'] });
try {
  progress('browser');
  const page = await browser.newPage();
  if (process.env.RECORD_PROGRESS === '1') await page.exposeFunction('recordStage', progress);
  await page.goto(`http://127.0.0.1:${port}/`);
  const result = await page.evaluate(async (a) => {
    // Capture the SDK's peer connections without depending on its internals: every
    // outbound-rtp counter below is a client-side sighting of what the browser sent.
    const pcs = [];
    const Orig = window.RTCPeerConnection;
    window.RTCPeerConnection = function (...args) { const pc = new Orig(...args); pcs.push(pc); return pc; };
    window.RTCPeerConnection.prototype = Orig.prototype;
    await window.recordStage?.('capture');
    const room = new window.LivekitClient.Room();
    // The m=audio payload order of each description, with the rtpmap lines it names: the
    // publisher-side record of which audio codec the negotiation put first. Go takes the
    // published identity from codecs[0] of the receiver (participant.go:2405-2415), so the
    // order is the figure, not the payload numbers that spell it out.
    const audioSdp = (sdp) => {
      const rows = (sdp || '').split('\n').map((l) => l.trim());
      const line = rows.find((l) => l.startsWith('m=audio ')) || '';
      const pts = line.split(/\s+/).slice(3);
      const map = {};
      rows.forEach((l) => {
        const m = /^a=rtpmap:(\d+)\s([^\s]+)/.exec(l);
        if (m) map[m[1]] = m[2];
      });
      const opus = pts.find((pt) => /^opus\//i.test(map[pt] || ''));
      const opusFmtp = rows.filter((l) => opus && l.startsWith('a=fmtp:' + opus + ' '));
      return { opusFmtp, pts: pts.join(' '), order: pts.map((p) => map[p] || '?').join(',') };
    };
    const log = [];
    room.on('localTrackPublished', ({ track }) => log.push({ e: 'published', sid: track.sid, kind: track.kind }));
    room.on('participantConnected', () => log.push({ e: 'connected' }));
    room.on('error', (err) => log.push({ e: 'error', message: String((err && err.message) || err) }));
    let stream;
    if (a.media === 'video') {
      // A moving source also works on headless hosts where the fake camera
      // negotiates a track but never produces an encoded frame.
      const canvas = document.createElement('canvas');
      canvas.width = 640;
      canvas.height = 360;
      const ctx = canvas.getContext('2d');
      let frame = 0;
      setInterval(() => {
        ctx.fillStyle = '#172944';
        ctx.fillRect(0, 0, 640, 360);
        ctx.fillStyle = '#44ddaa';
        ctx.fillRect((frame++ * 5) % 560, 90, 80, 180);
      }, 1000 / 30);
      stream = canvas.captureStream(30);
    } else {
      stream = await navigator.mediaDevices.getUserMedia({ audio: true,
        video: a.media === 'both' && { width: 640, height: 360, frameRate: 30 } });
    }
    await window.recordStage?.('connect');
    await room.connect(a.url, a.token);
    await window.recordStage?.('publish');
    for (const track of stream.getTracks()) {
      const options = a.singleLayer && track.kind === 'video'
        ? { simulcast: false, videoCodec: 'vp8' }
        : a.noDtx && track.kind === 'audio' ? { dtx: false } : undefined;
      // Participant Egress selects camera and microphone publications by source.
      // Raw MediaStreamTracks otherwise arrive as UNKNOWN and the worker skips them.
      const source = track.kind === 'video'
        ? window.LivekitClient.Track.Source.Camera : window.LivekitClient.Track.Source.Microphone;
      const publishOptions = a.captureSources ? { ...options, source } : options;
      const publication = await room.localParticipant.publishTrack(track, publishOptions);
      if (a.republish) {
        // Reuse the same live capture and SDK connection across both jobs.
        await new Promise((r) => setTimeout(r, a.wait));
        const first = publication.trackSid;
        await room.localParticipant.unpublishTrack(publication.track, false);
        await new Promise((r) => setTimeout(r, 2000));
        const next = await room.localParticipant.publishTrack(track, publishOptions);
        if (!first || !next.trackSid || first === next.trackSid) throw new Error('Missing new track SID');
        log.push({ e: 'republished', first, second: next.trackSid });
      }
    }
    await window.recordStage?.('published');
    await new Promise((r) => setTimeout(r, a.wait));
    const reports = [];
    const negotiations = [];
    for (const pc of pcs) {
      try {
        const stats = await pc.getStats();
        // The `codec` entry an outbound stream names is what the negotiated answer selected, so
        // it is the publisher-side sighting of the payload type the server will read.
        const codecs = new Map();
        stats.forEach((s) => {
          if (s.type === 'codec') codecs.set(s.id, { mime: s.mimeType, pt: s.payloadType });
        });
        let audio = false;
        stats.forEach((s) => {
          if (s.type === 'outbound-rtp') {
            const c = codecs.get(s.codecId) || {};
            if (s.kind === 'audio') audio = true;
            reports.push({ kind: s.kind, bytesSent: s.bytesSent,
              ...(a.media === 'video' ? { ssrc: s.ssrc, repairSsrc: s.rtxSsrc } : {}),
              framesSent: s.framesSent, packetsSent: s.packetsSent, rid: s.rid || '',
              frameWidth: s.frameWidth, frameHeight: s.frameHeight,
              codec: c.mime || '', codec_pt: c.pt === undefined ? -1 : c.pt });
          }
        });
        // The publisher leg is the pc this page offered on; the subscriber pc carries the
        // server's offer, so its descriptions say nothing about what the publisher negotiated.
        if (audio && pc.localDescription?.type === 'offer') {
          negotiations.push({ offer: audioSdp(pc.localDescription.sdp),
            answer: audioSdp(pc.remoteDescription?.sdp) });
        }
      } catch (e) { reports.push({ error: String(e) }); }
    }
    const pubs = room.localParticipant.trackPublications;
    const local = (pubs instanceof Map ? [...pubs.values()] : Object.values(pubs || {}))
      .map((p) => ({ kind: p.kind, sid: p.sid, muted: p.isMuted }));
    return { log, local, reports, sid: room.localParticipant.sid, negotiation: negotiations[0],
      identity: room.localParticipant.identity, engine: room.connectionState };
  }, { url, token, media, republish, captureSources: process.env.CAPTURE_SOURCES === '1',
    noDtx: process.env.PUBLISH_NO_DTX === '1', singleLayer: process.env.SINGLE_LAYER === '1', wait: duration * 1000 });
  emit({ phase: 'published', ...result });
  status = result.log.some((x) => x.e === 'published') ? 'PUBLISHED' : 'NO_PUBLISH';
  if (media === 'video' && !result.reports.some((r) =>
    r.kind === 'video' && r.framesSent > 0 && r.bytesSent > 0)) status = 'NO_VIDEO_FRAMES';
  await page.close();
} finally {
  await browser.close().catch(() => {});
  await new Promise((r) => server.close(r));
  emit({ phase: 'closed', status });
}
process.exit(status === 'PUBLISHED' ? 0 : 1);
