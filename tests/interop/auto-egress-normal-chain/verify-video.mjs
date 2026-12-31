// Verify a downloaded single-track WebM or 720p participant or room composite MP4 against its ListEgress record.
import { readFile } from 'node:fs/promises';
import assert from 'node:assert/strict';
import { chromium } from 'playwright';

// For REPUBLISH_VIDEO supply the full ListEgress response, one downloaded
// file, the publisher JSONL transcript, and its leg ("first" or "second").
const [statusPath, videoPath, publisherPath, leg] = process.argv.slice(2);
const response = JSON.parse(await readFile(statusPath, 'utf8'));
const records = response.items ?? response;
const bytes = await readFile(videoPath);
let job;
if (publisherPath) {
  assert.ok(leg === 'first' || leg === 'second');
  const events = (await readFile(publisherPath, 'utf8')).trim().split(/\r?\n/).map(line => JSON.parse(line));
  assert.ok(events.some(e => e.phase === 'closed' && e.status === 'PUBLISHED'));
  const { log } = events.find(e => e.phase === 'published');
  const { first, second } = log.find(e => e.e === 'republished');
  assert.ok(first && second && first !== second);
  assert.deepEqual(log.filter(e => e.e === 'published').map(e => e.sid), [first, second]);
  assert.equal(records.length, 2);
  assert.ok(records[0].room_id && records[0].room_id === records[1].room_id);
  assert.ok(records.every(r => r.egress_id && r.status === 'EGRESS_COMPLETE' && !r.error));
  assert.notEqual(records[0].egress_id, records[1].egress_id);
  assert.deepEqual(new Set(records.map(r => r.track.track_id)), new Set([first, second]));
  job = records.find(r => r.track.track_id === (leg === 'first' ? first : second));
} else {
  assert.equal(records.length, 1);
  [job] = records;
}
assert.equal(job.status, 'EGRESS_COMPLETE');
assert.equal(job.error, '');
assert.equal(Number(job.file.size), bytes.length);
const composite = Boolean(job.room_composite);
const participant = Boolean(job.participant);
const mp4 = composite || participant;
if (mp4) {
  const request = job.room_composite ?? job.participant;
  assert.equal(request.room_name, job.room_name);
  if (participant) assert.ok(request.identity);
  assert.ok(job.room_id && job.room_name);
  const sdk = participant || process.env.SDK_COMPOSITE === '1';
  assert.equal(job.source_type, sdk ? 'EGRESS_SOURCE_TYPE_SDK' : 'EGRESS_SOURCE_TYPE_WEB');
  assert.equal(request.preset, 'H264_720P_30');
  assert.equal(job.file_results.length, 1);
  assert.deepEqual(job.file_results[0], job.file);
  assert.ok(job.file.filename.endsWith('.mp4'));
} else {
  assert.ok(job.file.filename.endsWith('/' + job.track.track_id + '.webm'));
}
const browser = await chromium.launch();
try {
  const page = await browser.newPage();
  const decoded = await page.evaluate(async ({ data, composite, participant }) => {
    const video = document.createElement('video');
    video.muted = true;
    const raw = Uint8Array.from(atob(data), c => c.charCodeAt(0));
    let audioRms;
    if (participant) {
      const context = new OfflineAudioContext(1, 1, 48000);
      const audio = await context.decodeAudioData(raw.slice().buffer);
      const samples = audio.getChannelData(0);
      let energy = 0;
      for (const sample of samples) energy += sample * sample;
      audioRms = Math.sqrt(energy / samples.length);
    }
    video.src = URL.createObjectURL(new Blob([raw], { type: composite || participant ? 'video/mp4' : 'video/webm' }));
    const canvas = document.createElement('canvas');
    canvas.width = 32;
    canvas.height = 18;
    const ctx = canvas.getContext('2d');
    const samples = new Set();
    // A moving clock or a layout change alone must not pass a blank composite.
    const positions = new Set();
    function sample() {
      ctx.drawImage(video, 0, 0, 32, 18);
      samples.add(canvas.toDataURL());
      if (composite) {
        const pixels = ctx.getImageData(0, 0, 32, 18).data;
        let count = 0, sum = 0;
        for (let i = 0; i < pixels.length; i += 4) {
          if (pixels[i] < 110 && pixels[i + 1] > 170 && pixels[i + 2] > 110) {
            count++;
            sum += (i / 4) % 32;
          }
        }
        if (count > 2) positions.add(Math.round(sum / count));
      }
      video.requestVideoFrameCallback(sample);
    }
    video.requestVideoFrameCallback(sample);
    video.playbackRate = composite ? 4 : 2;
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('playback timeout')), 30000);
      video.onended = () => { clearTimeout(timer); resolve(); };
      video.onerror = () => reject(new Error(video.error.message));
      video.play().catch(reject);
    });
    return { audioRms, width: video.videoWidth, height: video.videoHeight,
      frames: video.getVideoPlaybackQuality().totalVideoFrames,
      seconds: video.currentTime, distinct: samples.size, positions: positions.size };
  }, { data: bytes.toString('base64'), composite, participant });
  console.log(JSON.stringify({ egress: job.egress_id, track: job.track?.track_id, bytes: bytes.length, ...decoded }));
  assert.equal(decoded.width, mp4 ? 1280 : 640);
  assert.equal(decoded.height, mp4 ? 720 : 360);
  if (participant) assert.ok(decoded.audioRms > 0.0001, 'missing participant audio');
  if (composite) assert.ok(decoded.positions > 5, 'missing moving publisher video');
  assert.ok(decoded.frames > 30 && decoded.distinct > 10 && decoded.seconds > 1);
} finally {
  await browser.close();
}
