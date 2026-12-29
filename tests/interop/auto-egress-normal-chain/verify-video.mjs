// Verify a downloaded single-track WebM against its ListEgress record.
import { readFile } from 'node:fs/promises';
import assert from 'node:assert/strict';
import { chromium } from 'playwright';

const [statusPath, videoPath] = process.argv.slice(2);
const response = JSON.parse(await readFile(statusPath, 'utf8'));
const records = response.items ?? response;
const bytes = await readFile(videoPath);
assert.equal(records.length, 1);
const [job] = records;
assert.equal(job.status, 'EGRESS_COMPLETE');
assert.equal(job.error, '');
assert.equal(Number(job.file.size), bytes.length);
assert.ok(job.file.filename.endsWith('/' + job.track.track_id + '.webm'));
const browser = await chromium.launch();
try {
  const page = await browser.newPage();
  const decoded = await page.evaluate(async (data) => {
    const video = document.createElement('video');
    video.muted = true;
    const raw = Uint8Array.from(atob(data), c => c.charCodeAt(0));
    video.src = URL.createObjectURL(new Blob([raw], { type: 'video/webm' }));
    const canvas = document.createElement('canvas');
    canvas.width = 32;
    canvas.height = 18;
    const ctx = canvas.getContext('2d');
    const samples = new Set();
    function sample() {
      ctx.drawImage(video, 0, 0, 32, 18);
      samples.add(canvas.toDataURL());
      video.requestVideoFrameCallback(sample);
    }
    video.requestVideoFrameCallback(sample);
    video.playbackRate = 2;
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('playback timeout')), 30000);
      video.onended = () => { clearTimeout(timer); resolve(); };
      video.onerror = () => reject(new Error(video.error.message));
      video.play().catch(reject);
    });
    return { width: video.videoWidth, height: video.videoHeight,
      frames: video.getVideoPlaybackQuality().totalVideoFrames,
      seconds: video.currentTime, distinct: samples.size };
  }, bytes.toString('base64'));
  console.log(JSON.stringify({ track: job.track.track_id, bytes: bytes.length, ...decoded }));
  assert.equal(decoded.width, 640);
  assert.equal(decoded.height, 360);
  assert.ok(decoded.frames > 30 && decoded.distinct > 10 && decoded.seconds > 1);
} finally {
  await browser.close();
}
