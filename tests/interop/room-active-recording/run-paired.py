#!/usr/bin/env python3
"""Fresh paired Go/Rust servers for the configured-default `Room.ActiveRecording` path.
One YAML per side, only ports differ. Three grant-shaped profiles run inside one daemon
pair because the behavior is grant-driven, not config-driven:
  recorder-grant (video.recorder: true) -> flag true, pushed immediately, clears on leave
  egress-kind    (top-level kind: "egress") -> same, through the Kind half of IsRecorder
  plain-control  (no recorder grant)        -> flag never flips, no push in the join window
Rust must equal the pinned Go oracle on every observed value, and the oracle's own
recorder/plain outcomes must DIFFER so a grant-blind server could never agree.
A failed profile is retained, never counted partial. The config is emitted as block YAML
literal so the entry point needs nothing beyond the standard library (this host's python3
has no PyYAML)."""
import argparse, hashlib, json, os, pathlib, signal, socket, subprocess, time, urllib.request

p=argparse.ArgumentParser()
p.add_argument('--go',required=True,type=pathlib.Path)
p.add_argument('--rust',required=True,type=pathlib.Path)
p.add_argument('--node',default='node')
p.add_argument('--output',required=True,type=pathlib.Path)
a=p.parse_args()
here=pathlib.Path(__file__).resolve().parent
a.output.mkdir(parents=True,exist_ok=False)
GO_PORT,RUST_PORT=18230,18240
# Each field here is a claim about the pinned Go source (pkg/rtc/participant.go:603-606,
# room.go:485-490, room.go:1441-1457, roommanager.go:714-718) that BOTH binaries must
# satisfy; the pair assertion additionally requires them to agree everywhere.
EXPECT={
 'recorder-grant':{'peer_b_join':True,'flip_class':'immediate',
  'clear_class':'immediate','list_rooms_p1':True,'list_rooms_p2':False,'peer_b_membership':True},
 'egress-kind':{'peer_b_join':True,'flip_class':'immediate',
  'clear_class':'immediate','list_rooms_p1':True,'list_rooms_p2':False,'peer_b_membership':True},
 'plain-control':{'peer_b_join':True,'flip_class':'none',
  'list_rooms_p1':False,'peer_b_membership':True}}
# The join frame is now an agreement leg rather than a documented difference. Fixed Go reads
# JoinResponse.room through the proxy cache (room.go:324-326, protoproxy.go:86-90), and that cache
# provably cannot have been refreshed by this join: MarkDirty only enqueues (:73-78) and the worker's
# rebuild needs the room lock Join holds from :449 through :506. So the recorder's own response says
# false on both servers, and the flip reaches it on the immediate RoomUpdate, which is what
# flip_class measures.
JOIN_PATH={'recorder-grant':[False,False],'egress-kind':[False,False],'plain-control':[False,False]}
def cfg_yaml(port,mt,mu):
 # One fixed block document, byte-identical apart from the three ports.
 return (f"port: {port}\nbind_addresses:\n- 127.0.0.1\nrtc:\n  tcp_port: {mt}\n  udp_port: {mu}\n"
  "  node_ip: 127.0.0.1\n  use_external_ip: false\n  enable_loopback_candidate: true\n"
  "  ips:\n    includes:\n    - 127.0.0.1/32\nkeys:\n  devkey: secret\nturn:\n  enabled: false\n"
  "logging:\n  level: error\n")
manifest={'status':'INCOMPLETE','scope':'configured-default Room.ActiveRecording WS signaling join/leave flag, immediate push and room-store propagation vs pinned Go oracle; not /rtc/validate, media, webhook delivery or egress execution claim','binaries':{},'profiles':list(EXPECT)}
for side in ['go','rust']:
 b=getattr(a,side).resolve();manifest['binaries'][side]={'path':str(b),'sha256':hashlib.sha256(b.read_bytes()).hexdigest()}
def save():(a.output/'execution.json').write_text(json.dumps(manifest,indent=2)+'\n')
save()
def free(port):
 with socket.socket() as s:return s.connect_ex(('127.0.0.1',port))!=0
def wait_ready(url,proc,deadline=40):
 end=time.monotonic()+deadline
 while True:
  assert proc.poll() is None,('server exited',proc.returncode)
  try:
   with urllib.request.urlopen(url+'/',timeout=1) as r:
    if r.status==200:return
  except (OSError,TimeoutError):
   if time.monotonic()>=end:raise
  time.sleep(.1)
try:
 assert free(GO_PORT) and free(RUST_PORT),('occupied base ports',GO_PORT,RUST_PORT)
 servers={};pair=(a.output/'pair.json').resolve()
 for side,(port,mt,mu) in [('go',(GO_PORT,18231,18232)),('rust',(RUST_PORT,18241,18242))]:
  path=a.output/(f'{side}.yaml');path.write_text(cfg_yaml(port,mt,mu))
  manifest[side+'_config_sha256']=hashlib.sha256(path.read_bytes()).hexdigest()
  log=(a.output/(f'{side}.server.log')).open('wb')
  proc=subprocess.Popen([str(getattr(a,side).resolve()),'--dev','--config',str(path)],stdout=log,stderr=subprocess.STDOUT)
  servers[side]=(proc,log);manifest[side+'_pid']=proc.pid
 save()
 try:
  for side,port in [('go',GO_PORT),('rust',RUST_PORT)]:wait_ready(f'http://127.0.0.1:{port}',servers[side][0])
  env=dict(os.environ,REFERENCE_WS_URL=f'ws://127.0.0.1:{GO_PORT}',LIVEKIT_WS_URL=f'ws://127.0.0.1:{RUST_PORT}',
   LIVEKIT_API_KEY='devkey',LIVEKIT_API_SECRET='secret',AR_OUTPUT=str(pair))
  with (a.output/'runner.log').open('wb') as out:
   r=subprocess.run([a.node,str(here/'run.mjs')],env=env,stdout=out,stderr=subprocess.STDOUT,timeout=420)
  manifest['runner_exit']=r.returncode
  assert r.returncode==0,('runner failed; see runner.log',r.returncode)
 finally:
  for side,(proc,log) in servers.items():
   if proc.poll() is None:proc.send_signal(signal.SIGINT)
   try:manifest[side+'_exit']=proc.wait(timeout=30)
   except subprocess.TimeoutExpired:proc.kill();manifest[side+'_exit']=proc.wait();manifest[side+'_forced_kill']=True
   log.close()
 save()
 for side in ['go','rust']:assert manifest.get(side+'_exit')==0,manifest
 pair=json.loads(pair.read_text());manifest['pair_status']=pair['status']
 assert pair['status']=='PASS_ACTIVE_RECORDING_PAIR',(pair.get('error'))
 for name,exp in EXPECT.items():
  ref,rust=pair['profiles'][name]['reference'],pair['profiles'][name]['rust']
  assert ref==rust,(name,'recorded observation equality broken')
  for field,want in exp.items():
   assert ref.get(field)==want,(name,'fixed Go',field,'=',ref.get(field),'expected',want)
   assert rust.get(field)==want,(name,'Rust',field,'=',rust.get(field),'expected',want)
  jp=[pair['profiles'][name]['join_flag']['reference'],pair['profiles'][name]['join_flag']['rust']]
  assert jp==JOIN_PATH[name],(name,'join-frame flag path',jp,'expected',JOIN_PATH[name])
  if name!='plain-control':
   assert True in ref['room_flags']['p1'],(name,'observer never told true')
   assert ref['room_flags']['p2']==[False],(name,'observer never told the clear',[ref['room_flags']['p2']])
  else:
   # clear_class is meaningless here: nothing was ever set, so the only push a plain
   # profile makes is the interval refresh repeating false.
   assert ref['room_flags']['p1']==[],(name,'a plain join pushed inside the watch window',ref['room_flags']['p1'])
   assert True not in ref['room_flags']['p1']+ref['room_flags']['p2'],(name,'plain profile reported true')
  manifest.setdefault('profiles_observed',{})[name]={'join_flag':jp,'flip_class':ref['flip_class'],
   'clear_class':ref['clear_class'],'list_rooms':[ref['list_rooms_p1'],ref['list_rooms_p2'],ref['list_rooms_p3']],
   'membership':ref['membership_p1']}
 save()
 # Independent re-derivation of the control: the oracle's recorder and plain profiles
 # must disagree, otherwise the grant was never read by either server.
 gj=[pair['profiles'][n]['reference']['flip_class'] for n in ['recorder-grant','plain-control']]
 rj=[pair['profiles'][n]['rust']['flip_class'] for n in ['recorder-grant','plain-control']]
 assert gj==['immediate','none'],('fixed Go did not distinguish the recorder grant',gj)
 assert rj==['immediate','none'],('Rust did not distinguish the recorder grant',rj)
 manifest['cross_profile_control']={'go_flip_class':gj,'rust_flip_class':rj,'differs':True}
 manifest['status']='PASS_ACTIVE_RECORDING_FLAG_PAIR'
finally:
 save()
print(json.dumps({'status':manifest['status'],'profiles':list(EXPECT),
 'observed':manifest.get('profiles_observed'),
 'controls':manifest.get('cross_profile_control')}))
