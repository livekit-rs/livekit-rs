// Run from the repository with the locked tests/interop dependencies installed.
// Usage: node benchmarks/first-join.mjs /absolute/path/to/livekit-server
import { createRequire } from 'node:module';
import { createServer } from 'node:http';
import { readFileSync, realpathSync } from 'node:fs';
import { spawn, execFileSync } from 'node:child_process';
import { once } from 'node:events';
import { setTimeout as sleep } from 'node:timers/promises';
import assert from 'node:assert/strict';

const require = createRequire(new URL('../tests/interop/package.json', import.meta.url));
const { chromium } = require('playwright');
const { AccessToken } = require('livekit-server-sdk');
const html = readFileSync(new URL('../tests/interop/client.html', import.meta.url));
const sdk = readFileSync(require.resolve('livekit-client'));
const binary = realpathSync(process.argv[2]);
const browser = await chromium.launch({channel:'chromium', args:['--autoplay-policy=no-user-gesture-required']});
const http = createServer((req,res) => {
  const js = req.url === '/sdk.js';
  res.setHeader('content-type', js ? 'text/javascript' : 'text/html');
  res.end(js ? sdk : html);
});
http.listen(0, '127.0.0.1');
await once(http,'listening');

async function call(room) {
  const pages = await Promise.all([browser.newPage(), browser.newPage()]);
  try {
    const args = await Promise.all(pages.map(async (page, i) => {
      await page.goto('http://127.0.0.1:' + http.address().port);
      const token = new AccessToken('devkey','secret',{identity:'user'+i});
      token.addGrant({roomJoin:true, room});
      return {url:'ws://127.0.0.1:7880',token:await token.toJwt(),frequency:440*(i+1),single:true};
    }));
    const start = performance.now();
    await Promise.all(pages.map((p,i) => p.evaluate(arg => interop.connect(arg),args[i])));
    const audioPublishedMs = performance.now()-start;
    await pages[0].evaluate(() => interop.video());
    await pages[1].waitForFunction(() => state.videoFrames > 0, null, {timeout:15000});
    const firstFrameMs = performance.now()-start;
    for (const p of pages) assert.deepEqual(await p.evaluate(() => state.errors),[]);
    return {audioPublishedMs,firstFrameMs};
  } finally {
    await Promise.all(pages.map(async p => {try {await p.evaluate(() => interop.close());} finally {await p.close();}}));
  }
}
try {
  for (let i=0;i<10;i++) {
    const proc=spawn(binary,['--dev','--bind','127.0.0.1'],{stdio:'ignore'});
    const exit=once(proc,'exit');
    try {
      for (let j=0;j<150;j++) {
        if (proc.exitCode!==null) throw Error('server exited');
        if (await fetch('http://127.0.0.1:7880/').then(r=>r.ok).catch(()=>false)) break;
        await sleep(50);
      }
      const pid=execFileSync('lsof',['-nP','-t','-iTCP:7880','-sTCP:LISTEN'],{encoding:'utf8'}).trim();
      assert.equal(pid,String(proc.pid));
      console.log(JSON.stringify({pid,first:await call('first'),second:await call('second')}));
    } finally {
      proc.kill('SIGTERM');
      const timer=setTimeout(()=>proc.kill('SIGKILL'),10000);
      try { await exit; } finally { clearTimeout(timer); }
    }
  }
} finally {http.close(); await browser.close();}
