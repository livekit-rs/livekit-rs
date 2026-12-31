// Usage: node verify-audio.mjs list-egress.json recording.ogg publisher.jsonl manifest.json
// Match the official worker's local file to the public job and the SDK publication.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { basename } from 'node:path';
import { chromium } from 'playwright';

const [listPath, audioPath, publisherPath, manifestPath] = process.argv.slice(2);
const { items } = JSON.parse(await readFile(listPath, 'utf8'));
const events = (await readFile(publisherPath, 'utf8')).trim().split(/\r?\n/).map(line => JSON.parse(line));
assert.ok(events.some(e => e.phase === 'closed' && e.status === 'PUBLISHED'));
const { log, reports } = events.find(e => e.phase === 'published');
const tracks = log.filter(e => e.e === 'published' && e.kind === 'audio');
assert.equal(tracks.length, 1);
assert.ok(tracks[0].sid);
assert.ok(reports.some(r => r.kind === 'audio' && r.bytesSent > 0 && r.packetsSent > 0));
const jobs = items.filter(j => (j.track?.track_id ?? j.track?.trackId) === tracks[0].sid);
assert.equal(jobs.length, 1);
const [job] = jobs;
const manifest = JSON.parse(await readFile(manifestPath, 'utf8'));
assert.ok(manifest.egress_id && manifest.room_id && manifest.room_name);
assert.equal(manifest.egress_id, job.egress_id ?? job.egressId);
assert.equal(manifest.room_id, job.room_id ?? job.roomId);
assert.equal(manifest.room_name, job.room_name ?? job.roomName);
assert.equal(manifest.track_id, tracks[0].sid);
assert.equal(basename(job.manifest_location ?? job.manifestLocation), basename(manifestPath));
assert.equal(job.status, 'EGRESS_COMPLETE');
assert.ok(!job.error);
const bytes = await readFile(audioPath);
assert.equal(manifest.files.length, 1);
assert.deepEqual(job.file_results ?? job.fileResults, [job.file]);
const file = job.file;
assert.equal(manifest.files[0].filename, file.filename);
assert.equal(manifest.files[0].location, file.location);
assert.equal(basename(file.filename), basename(audioPath));
assert.equal(Number(file.size), bytes.length);
assert.equal(bytes.toString('ascii', 0, 4), 'OggS');
assert.ok(bytes.includes(Buffer.from('OpusHead')));

const browser = await chromium.launch();
try {
  const page = await browser.newPage();
  const decoded = await page.evaluate(async data => {
    const raw = Uint8Array.from(atob(data), c => c.charCodeAt(0));
    const context = new OfflineAudioContext(1, 1, 48000);
    const audio = await context.decodeAudioData(raw.buffer);
    const samples = audio.getChannelData(0);
    let energy = 0;
    for (const sample of samples) energy += sample * sample;
    return { seconds: audio.duration, rms: Math.sqrt(energy / samples.length) };
  }, bytes.toString('base64'));
  assert.ok(decoded.seconds > 1 && decoded.rms > 0.0001, 'short or silent recording');
  assert.ok(Math.abs(decoded.seconds - Number(file.duration) / 1e9) < 0.5, 'duration mismatch');
  console.log(JSON.stringify({ track: tracks[0].sid, bytes: bytes.length, ...decoded }));
} finally {
  await browser.close();
}
