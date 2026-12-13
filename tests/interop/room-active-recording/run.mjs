/** Paired `Room.ActiveRecording` witness over the real production path: authenticated
 * raw WebSocket signaling joins carrying a recorder grant / egress kind, plus the
 * twirp ListRooms view of the same room, against a fixed-Go reference and the Rust
 * candidate started from one identical YAML (only ports differ).
 * No SDK mutation, no browser, no media/RTP, no fake RPC. Requires Rust to equal fixed
 * Go on every observed flag value and on the immediacy class of each flip. */
import assert from 'node:assert/strict';
import {createHmac} from 'node:crypto';
import {writeFile} from 'node:fs/promises';
import {fields} from '../signed-name-limits/raw-protocol.mjs';
const wsUrls=[process.env.REFERENCE_WS_URL,process.env.LIVEKIT_WS_URL];
assert.ok(wsUrls.every(Boolean),'both actual reference and Rust WS URLs required');
const httpUrls=wsUrls.map(u=>u.replace(/^ws/,'http').replace(/\/$/,''));
const key=process.env.LIVEKIT_API_KEY||'devkey',secret=process.env.LIVEKIT_API_SECRET||'secret';
const outputPath=process.env.AR_OUTPUT;assert.ok(outputPath,'AR_OUTPUT required');
// Fixed Go: roomUpdateInterval = 5s (pkg/rtc/room.go:68) is the *debounced* delivery
// delay, while a recorder join and the last recorder's leave mark the proxy dirty
// immediately (room.go:485-490, room.go:1441-1457). A flip observed well inside 5s is
// therefore the immediate path; 2500ms keeps a 2x margin for scheduling.
const IMMEDIATE_BOUND_MS=2500,SETTLE_MS=3000;
// `video.recorder` and the top-level `kind` claim are the two halves of Go's
// IsRecorder (pkg/rtc/participant.go:603-606 -> auth/grants.go:189 GetParticipantKind
// reads ClaimGrants.Kind, :820 kindToProto). Kind does NOT live inside `video`.
const PROFILES={'recorder-grant':{video:{recorder:true},claims:{}},
 'egress-kind':{video:{},claims:{kind:'egress'}},'plain-control':{video:{},claims:{}}};
const report={status:'RUNNING',
  scope:'Actual Room.ActiveRecording on the real authenticated /rtc WS signaling join and leave path (recorder grant, egress kind, plain control) plus twirp ListRooms propagation through the room store. Not media/RTP, not egress execution, not webhook delivery, not dependent/hidden participant counts.',
  profiles:{},timings:{reference:{},rust:{}}};
function token(identity,video,claims){
 const e=v=>Buffer.from(JSON.stringify(v)).toString('base64url');
 const v=`${e({alg:'HS256',typ:'JWT'})}.${e(Object.assign({iss:key,sub:identity,exp:Math.floor(Date.now()/1000)+3600},claims,{video}))}`;
 return v+'.'+createHmac('sha256',secret).update(v).digest('base64url');
}
const admin=(room)=>token('admin',{room,roomCreate:true,roomAdmin:true,roomList:true});
async function api(server,method,body){const r=await fetch(`${httpUrls[server]}/twirp/livekit.RoomService/${method}`,{method:'POST',headers:{authorization:`Bearer ${admin(body.room||body.name)}`,'content-type':'application/json'},body:JSON.stringify(body),signal:AbortSignal.timeout(10000)});const t=await r.text();let v;try{v=JSON.parse(t);}catch{v=t;}return{status:r.status,value:v};}
// An unset proto3 scalar may be omitted entirely, and either proto-name or camel
// spelling may appear; absence is false and two spellings at once is a divergence.
function flagOfRoom(value){
 const hits=Object.keys(value||{}).filter(k=>/^active.?recording$/i.test(k));
 assert.ok(hits.length<=1,'duplicate active_recording spellings: '+hits.join(','));
 return hits.length?value[hits[0]]===true:false;
}
const FRAME={1:'join',5:'participant_update',8:'leave',11:'room_update'};
// SignalResponse is a oneof: join=1 / room_update=11 (livekit_rtc.proto:76,94). Only
// those two wrap a Room as field 1 (JoinResponse.room livekit_rtc.proto:245,
// RoomUpdate.room :428) whose active_recording is livekit_models.proto:60 field 10 on
// the varint wire. participant_update/leave carry no Room, so their flag stays null.
function readFrame(buf){
 const out=[];
 for(const f of fields(buf)){
  const name=FRAME[f.number];if(!name)continue;
  if(name!=='join'&&name!=='room_update'){out.push({kind:name,flag:null});continue;}
  const room=fields(f.payload).find(g=>g.number===1&&g.wire===2);
  if(!room){out.push({kind:name,flag:null});continue;}
  const flag=fields(room.payload).find(h=>h.number===10);
  out.push({kind:name,flag:flag?flag.value===1n:false});
 }
 return out;
}
function connect(server,room,identity,shape){
 const ep=new URL(wsUrls[server]);ep.pathname='/rtc';ep.search='';
 const video=Object.assign({roomJoin:true,room,canPublish:false,canSubscribe:false},shape.video||{});
 ep.searchParams.set('access_token',token(identity,video,shape.claims||{}));
 ep.searchParams.set('protocol','17');ep.searchParams.set('sdk','js');
 const sock=new WebSocket(ep);sock.binaryType='arraybuffer';
 const peer={identity,frames:[],joined:false,join_flag:null,parse_errors:0,
   transport_error:false,close_clean:null,close_code:null};
 let started=performance.now();
 const waiters=[];
 function push(kind,flag){
  peer.frames.push({kind,flag,at:performance.now()-started});
  if(kind==='room_update'&&flag!==null)waiters.splice(0).forEach(w=>w());
 }
 // Waits only on frames recorded after `from`, so a phase can never be satisfied by a
 // frame belonging to an earlier phase.
 peer.waitFlag=(from,want)=>new Promise(res=>{
  const hit=()=>peer.frames.slice(from).some(f=>f.kind==='room_update'&&f.flag===want);
  if(hit())return res();
  waiters.push(res);
  setTimeout(()=>{const i=waiters.indexOf(res);if(i>=0)waiters.splice(i,1);res();},IMMEDIATE_BOUND_MS);
 });
 peer.mark=()=>{started=performance.now();return peer.frames.length;};
 peer.collect=(from)=>peer.frames.slice(from).map(f=>({kind:f.kind,flag:f.flag}));
 peer.elapsed=(from,kind,want)=>{const f=peer.frames.slice(from).find(x=>x.kind===kind&&x.flag===want);return f?Math.round(f.at):null;};
 peer.close=()=>new Promise(res=>{if(sock.readyState>=2)return res();sock.addEventListener('close',res);try{sock.close();}catch{res();}});
 sock.addEventListener('message',ev=>{
  let frames;try{frames=readFrame(Buffer.from(ev.data));}catch{peer.parse_errors++;return;}
  for(const f of frames){if(f.kind==='join'){peer.joined=true;peer.join_flag=f.flag;}push(f.kind,f.flag);}
 });
 sock.addEventListener('error',()=>{peer.transport_error=true;});
 sock.addEventListener('close',ev=>{peer.close_clean=ev.wasClean;peer.close_code=ev.code;});
 peer.ready=new Promise(res=>{
  const done=()=>{if(peer.joined||peer.close_code!==null||peer.transport_error)res();};
  sock.addEventListener('open',done);sock.addEventListener('message',done);
  sock.addEventListener('close',done);sock.addEventListener('error',done);
  setTimeout(res,12000);
 });
 return peer;
}
function classOf(ms){return ms===null?'none':(ms<=IMMEDIATE_BOUND_MS?'immediate':'debounced');}
const roomFlags=(frames)=>[...new Set(frames.filter(f=>f.kind==='room_update'&&f.flag!==null).map(f=>f.flag))];
async function scenario(server,profile){
 const room=`ar-${profile}-${server===0?'ref':'rs'}-${process.pid}`;
 const made=await api(server,'CreateRoom',{name:room,empty_timeout:60});
 assert.equal(made.status,200,profile+': admin CreateRoom must succeed');
 const observer=connect(server,room,'observer',{});
 await observer.ready;
 assert.equal(observer.joined,true,profile+': observer must join over real WS signaling');
 // Recorded outside `obs` because it belongs to the joining peer, not the watching one.
 // This is the leg that used to differ: fixed Go hands the joiner the *published* proto
 // (room.go:324-326 ToProto -> protoProxy.Get), which its own arrival cannot have
 // refreshed yet because Join holds the room lock through createJoinResponseLocked
 // (:449, :506), so the joiner sees false and learns the flip on the immediate
 // room_update instead. Rust now reads the same cache for the same reason.
 const obs={observer_join_flag:observer.join_flag,room_flags:{p1:[],p2:[]},
   peer_b_join:false,peer_b_parse_errors:0,observer_parse_errors:0,
   peer_b_transport_error:false,peer_b_close_clean:null,peer_b_membership:false,
   flip_class:'none',clear_class:'none',
   list_rooms_p1:null,list_rooms_p2:null,list_rooms_p3:null,membership_p1:null};
 // The JoinResponse flag this server handed peer-b, recorded outside `obs` (see above).
 let joinFlag=null;
 // Phase 1: the peer whose grant shape is the profile joins while the observer watches.
 const m1=observer.mark(),t1=performance.now();
 const peer=connect(server,room,'peer-b',PROFILES[profile]);
 await peer.ready;
 obs.peer_b_join=peer.joined;joinFlag=peer.join_flag;
 obs.peer_b_parse_errors=peer.parse_errors;obs.peer_b_transport_error=peer.transport_error;
 await observer.waitFlag(m1,true);
 await new Promise(r=>setTimeout(r,Math.max(0,SETTLE_MS-(performance.now()-t1))));
 obs.room_flags.p1=roomFlags(observer.collect(m1));
 obs.flip_class=classOf(observer.elapsed(m1,'room_update',true));
 const listed=await api(server,'ListRooms',{names:[room]});
 assert.equal(listed.status,200,profile+': ListRooms must answer');
 assert.equal(listed.value.rooms?.length,1,profile+': the joined room must be listed');
 obs.list_rooms_p1=flagOfRoom(listed.value.rooms[0]);
 const lp=await api(server,'ListParticipants',{room});
 assert.equal(lp.status,200);
 obs.membership_p1=(lp.value.participants||[]).map(p=>p.identity).sort();
 obs.peer_b_membership=obs.membership_p1.includes('peer-b');
 // Phase 2: the peer disconnects; only a recorder-shaped departure may clear the flag.
 const m2=observer.mark(),t2=performance.now();
 await peer.close();
 obs.peer_b_close_clean=peer.close_clean;
 await observer.waitFlag(m2,false);
 await new Promise(r=>setTimeout(r,Math.max(0,SETTLE_MS-(performance.now()-t2))));
 obs.room_flags.p2=roomFlags(observer.collect(m2));
 obs.clear_class=classOf(observer.elapsed(m2,'room_update',false));
 const after=await api(server,'ListRooms',{names:[room]});
 obs.list_rooms_p2=after.value.rooms?.length?flagOfRoom(after.value.rooms[0]):'room-gone';
 // Phase 3: the observer leaves too; the emptied room's API view must not turn true.
 await observer.close();
 const rest=await api(server,'ListRooms',{names:[room]});
 obs.list_rooms_p3=rest.value.rooms?.length?flagOfRoom(rest.value.rooms[0]):'room-gone';
 obs.observer_parse_errors=observer.parse_errors;
 await api(server,'DeleteRoom',{room});
 return {obs,joinFlag,room,timings:{first_true_ms:observer.elapsed(0,'room_update',true),
   frames:observer.frames.map(f=>({kind:f.kind,flag:f.flag,ms:Math.round(f.at)}))}};
}
try{
 // Every observation must be equal between fixed Go and Rust, the join frame included:
 // neither engine can have published the joiner into its own JoinResponse.
 const JOIN_PATH={'recorder-grant':[false,false],'egress-kind':[false,false],'plain-control':[false,false]};
 for(const profile of Object.keys(PROFILES)){
  const reference=await scenario(0,profile);
  const rust=await scenario(1,profile);
  assert.deepEqual(rust.obs,reference.obs,profile+': Rust ActiveRecording diverged from fixed Go');
  const seen=[reference.joinFlag,rust.joinFlag];
  assert.deepEqual(seen,JOIN_PATH[profile],profile+': join-frame flag path changed: '+JSON.stringify(seen));
  report.profiles[profile]={reference:reference.obs,rust:rust.obs,equal:true,
   join_flag:{reference:seen[0],rust:seen[1],note:'both engines serve the last published snapshot, which their own arrival cannot be in (room.go:449, :506, :1051; protoproxy.go:73-78)'}};
  report.timings.reference[profile]=reference.timings;
  report.timings.rust[profile]=rust.timings;
 }
 const P=report.profiles;
 const go=(p)=>P[p].reference,rs=(p)=>P[p].rust;
 // Fixed-Go expectations (pkg/rtc/participant.go:603-606, room.go:485-490, :1441-1457).
 assert.equal(go('recorder-grant').flip_class,'immediate','fixed Go: the recorder flip is MarkDirty(true)');
 assert.equal(go('recorder-grant').clear_class,'immediate','fixed Go: the last recorder leaving is MarkDirty(true)');
 assert.equal(go('egress-kind').flip_class,'immediate','fixed Go: egress kind also marks the room dirty at once');
 assert.equal(go('plain-control').flip_class,'none','fixed Go: a plain join never flips the flag');
 assert.equal(go('recorder-grant').list_rooms_p1,true,'fixed Go: OnRoomUpdated must reach the room store');
 assert.equal(go('recorder-grant').list_rooms_p2,false,'fixed Go: the store must see the cleared flag');
 assert.equal(go('plain-control').list_rooms_p1,false,'fixed Go: the plain baseline stays false in the store');
 assert.equal(go('recorder-grant').peer_b_membership,true,'fixed Go: the recorder must be a real member');
 assert.ok(go('recorder-grant').room_flags.p1.includes(true),'fixed Go: the observer must be told true');
 // Inside the 3 s watch window a plain join pushes nothing at all; its only room_update is
 // the interval refresh in phase 2 repeating false. So an empty p1 is the real "no
 // immediate push" leg, and clear_class means nothing when the flag was never set.
 assert.deepEqual(go('plain-control').room_flags.p1,[],'fixed Go: a plain join keeps the debounced schedule');
 assert.ok(!go('plain-control').room_flags.p2.includes(true),'fixed Go: plain profile never reports true');
 // The same named expectations must hold for the Rust candidate, not merely match Go.
 assert.equal(rs('recorder-grant').flip_class,'immediate','Rust: recorder flip is immediate like fixed Go');
 assert.equal(rs('recorder-grant').clear_class,'immediate','Rust: last-recorder clear is immediate like fixed Go');
 assert.equal(rs('egress-kind').flip_class,'immediate','Rust: egress kind flips immediately like fixed Go');
 assert.equal(rs('plain-control').flip_class,'none','Rust: a plain join must not flip');
 assert.deepEqual(rs('plain-control').room_flags.p1,[],'Rust: a plain join must keep the debounced schedule');
 assert.ok(!rs('plain-control').room_flags.p2.includes(true),'Rust: a plain departure must never report recording');
 assert.equal(rs('recorder-grant').list_rooms_p1,true,'Rust: the flip must reach the room store view');
 assert.equal(rs('recorder-grant').list_rooms_p2,false,'Rust: the clear must reach the room store view');
 assert.equal(rs('plain-control').list_rooms_p1,false,'Rust: the plain baseline stays false in the store');
 // Cross-profile control: a server that ignored the video grant could never produce
 // both outcomes, so agreement from a grant-blind implementation is impossible.
 assert.notEqual(go('recorder-grant').flip_class,go('plain-control').flip_class,
  'grant ignored on fixed Go: identical flip outcome across profiles');
 assert.notEqual(rs('recorder-grant').flip_class,rs('plain-control').flip_class,
  'grant ignored on Rust: identical flip outcome across profiles');
 report.controls={
  go_recorder_vs_plain_flip:[go('recorder-grant').flip_class,go('plain-control').flip_class],
  rust_recorder_vs_plain_flip:[rs('recorder-grant').flip_class,rs('plain-control').flip_class],
  join_flag_path:'both engines serve JoinResponse.room from the last published snapshot (room.go:1051 -> ToProto -> protoproxy.go:86-90), which excludes the joiner',
  immediate_bound_ms:IMMEDIATE_BOUND_MS,go_room_update_interval_ms:5000};
 report.status='PASS_ACTIVE_RECORDING_PAIR';
}catch(error){
 report.status='FAIL';report.error={name:error.name,message:String(error.message).replace(/eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+/g,'<token>')};process.exitCode=1;
}finally{
 await writeFile(outputPath,JSON.stringify(report,null,2)+'\n');
 console.log(JSON.stringify({status:report.status,
  profiles:Object.keys(report.profiles),
  flips:Object.fromEntries(Object.entries(report.profiles).map(([p,v])=>[p,[v.reference.flip_class,v.rust.flip_class]])),
  error:report.error}));
}
