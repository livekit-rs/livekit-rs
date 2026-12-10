// Real browser WHIP publish: raw RTCPeerConnection -> POST /whip/v1 (audio + video).
// One fresh page per leg so each WHIP session is independent.
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createServer } from 'node:http';

const here = dirname(fileURLToPath(import.meta.url));
const require = createRequire(join(here, '..', 'package.json'));
const { chromium } = require('playwright');

const base = process.env.WHIP_URL;
const seconds = Number(process.env.WHIP_SECONDS || '6');

const pageHtml = `<!doctype html><meta charset=utf-8><script>
window.whipFixture={async run({base,token,seconds}){
 const errors=[];let pc,timer,stream;
 try{
  const audio=await navigator.mediaDevices.getUserMedia({audio:true});
  const canvas=document.createElement('canvas');canvas.width=640;canvas.height=360;
  const c2=canvas.getContext('2d');let phase=0;
  timer=setInterval(()=>{c2.fillStyle='hsl('+(phase++*7%360)+' 90% 50%)';c2.fillRect(0,0,640,360);},50);
  const video=canvas.captureStream(20);
  stream=new MediaStream([].concat(audio.getAudioTracks(),video.getVideoTracks()));
  pc=new RTCPeerConnection({iceServers:[]});
  for(const track of stream.getVideoTracks())pc.addTransceiver(track,{direction:'sendonly',streams:[stream]});
  for(const track of stream.getAudioTracks())pc.addTransceiver(track,{direction:'sendonly',streams:[stream]});
  const offer=await pc.createOffer();await pc.setLocalDescription(offer);
  if(pc.iceGatheringState!=='complete')await new Promise((res,rej)=>{
   const end=setTimeout(()=>rej(Error('ice gather deadline')),10000);
   pc.addEventListener('icegatheringstatechange',()=>{if(pc.iceGatheringState==='complete'){clearTimeout(end);res();}});});
  const response=await fetch(base.replace(/^ws/,'http')+'/whip/v1',{method:'POST',
   headers:{Authorization:'Bearer '+token,'Content-Type':'application/sdp'},body:pc.localDescription.sdp});
  const text=await response.text();
  if(response.status!==201)throw Error('whip http '+response.status+' '+text.slice(0,240));
  await pc.setRemoteDescription({type:'answer',sdp:text});
  if(pc.connectionState!=='connected')await new Promise((res,rej)=>{
   const end=setTimeout(()=>rej(Error('peer connection deadline')),15000);
   pc.addEventListener('connectionstatechange',()=>{if(pc.connectionState==='connected'){clearTimeout(end);res();}});});
  const transceivers=pc.getTransceivers().map(t=>({kind:t.receiver.track.kind}));
  await new Promise(r=>setTimeout(r,seconds*1000));
  const reports=await pc.getStats();const sent=[];
  for(const r of reports.values())if(r.type==='outbound-rtp')sent.push({kind:r.kind,framesSent:r.framesSent||0,packetsSent:r.packetsSent||0,bytesSent:r.bytesSent||0});
  return {status:'PUBLISHED',transceivers,sent,errors,location:response.headers.get('location')};
 }catch(e){errors.push(String(e.message||e));return {status:'ERROR',errors};}
 finally{clearInterval(timer);try{pc&&pc.close();}catch(e){}for(const t of stream?stream.getTracks():[])t.stop();}
}};
</script>`;

let server, browser;
const report = { legs: [] };
try {
  server = createServer((req, res) => {
    res.writeHead(200, { 'content-type': 'text/html' });
    res.end(pageHtml);
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const port = server.address().port;
  browser = await chromium.launch({
    headless: true,
    args: ['--no-sandbox', '--use-fake-device-for-media-stream', '--use-fake-ui-for-media-stream',
      '--autoplay-policy=no-user-gesture-required'],
  });
  for (const leg of JSON.parse(process.env.WHIP_LEGS)) {
    const page = await browser.newPage();
    await page.goto(`http://127.0.0.1:${port}/`);
    const result = await page.evaluate(a => window.whipFixture.run(a),
      { base, token: leg.token, seconds });
    report.legs.push({ name: leg.name, room: leg.room, ...result });
    console.log(JSON.stringify({ phase: 'leg', name: leg.name, status: result.status, sent: result.sent }));
    await page.close();
  }
} finally {
  try { await browser?.close(); } catch {}
  try { server?.close(); } catch {}
}
process.stdout.write(JSON.stringify(report) + '\n');
