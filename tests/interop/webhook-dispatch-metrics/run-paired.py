#!/usr/bin/env python3
"""Fresh paired Go/Rust servers for the webhook Prometheus families on the real
production path: an authenticated raw WebSocket signaling join makes the node queue a
webhook event, its worker POSTs to a sink we own, and `/metrics` exposes what that cost.
One YAML per side, only ports differ, plus a Go/Rust-identical
`webhook.resource_url_notifier` block per profile.
The profiles reach every emission point of protocol `webhook/stats.go:31-66`:
  baseline     200 sink             -> status="success", one depth-1 observation each
  notfound     404 sink             -> still success: retryablehttp returns the response
  exhaust      500 sink             -> five POSTs per event, then status="failure"
  backlog-age  slow sink, max_age   -> queued depths >1, then status="drop" reason="age"
  depth-full   slow sink, max_depth -> status="drop" reason="queue is full" and NO length
Rust must equal the pinned Go oracle on the normalized exposition text of every block,
and each side must satisfy the arithmetic that follows from where Go increments:
`queue_length_count == success + failure + age drops`, because an enqueue rejected for
depth returns before RecordQueueLength (`resource_queue.go:92-98` vs
`resource_url_notifier.go:274`). A failed profile is retained, never counted partial.
The config is emitted as block literal so the entry point needs nothing beyond the
standard library (this host's python3 has no PyYAML)."""
import argparse, copy, hashlib, http.server, json, os, pathlib, re, signal, socket, subprocess, threading, time, urllib.parse, urllib.request

p=argparse.ArgumentParser()
p.add_argument('--go',required=True,type=pathlib.Path)
p.add_argument('--rust',required=True,type=pathlib.Path)
p.add_argument('--node',default='node')
p.add_argument('--output',required=True,type=pathlib.Path)
p.add_argument('--self-test',action='store_true')
a=p.parse_args()
here=pathlib.Path(__file__).resolve().parent
a.output.mkdir(parents=True,exist_ok=False)
SINK_PORT=18370
BASE_PORT=18371
# promWebhookQueueLengthHistogram buckets (webhook/stats.go:48), then +Inf.
BUCKETS=['1','2','3','4','5','10','20','40','80','+Inf']
NODE_LABELS=r'node_id="[^"]*",node_type="SERVER"'
SINK={'mode':{'status':200,'delay':0.0},'posts':[],'lock':threading.Lock()}
def posts_eq_count(success,failure,age):return success+failure
def posts_eq_success(success,failure,age):return success
def posts_eq_retrymax(success,failure,age):return 5*(success+failure)
PROFILES=[
 {'name':'baseline','status':200,'delay':0.0,'notifier':{},'stage':'simple',
  'posts':posts_eq_count,'require':[('success','')],
  'absent':[('failure',''),('drop','age'),('drop','queue is full'),('drop','queue is closed')]},
 {'name':'notfound','status':404,'delay':0.0,'notifier':{},'stage':'simple',
  'posts':posts_eq_count,'require':[('success','')],
  'absent':[('failure',''),('drop','age'),('drop','queue is full'),('drop','queue is closed')]},
 # RetryMax=4 in go-retryablehttp v0.7.8 NewClient(): attempts at 0,1,2,4,8 s, then
 # Do returns an error, which is a dispatch failure rather than a drop.
 {'name':'exhaust','status':500,'delay':0.0,'notifier':{},'stage':'simple',
  'posts':posts_eq_retrymax,'require':[('failure','')],
  'absent':[('success',''),('drop','age'),('drop','queue is full'),('drop','queue is closed')]},
 # A 3 s hold leaves the three later events queued behind the first; max_age 1500 ms
 # then ages all four out at pop time.
 {'name':'backlog-age','status':200,'delay':3.0,'notifier':{'max_age':'1500ms','max_depth':200},
  'stage':'synced','posts':posts_eq_success,'require':[('success',''),('drop','age')],
  'absent':[('failure',''),('drop','queue is full'),('drop','queue is closed')]},
 {'name':'depth-full','status':200,'delay':3.0,'notifier':{'max_age':'30s','max_depth':1},
  'stage':'synced','posts':posts_eq_success,'require':[('success',''),('drop','queue is full')],
  'absent':[('failure',''),('drop','age'),('drop','queue is closed')]}]
manifest={'status':'INCOMPLETE',
 'scope':'configured webhook URL + real /rtc WS signaling join/close -> '
 'livekit_webhook_dispatch_total and livekit_webhook_queue_length on /metrics vs pinned '
 'Go oracle; not media, not egress execution, not WebhookInfo analytics delivery',
 'binaries':{},'sink_port':SINK_PORT,'profiles':[]}
for side in ['go','rust']:
 b=getattr(a,side).resolve();manifest['binaries'][side]={'path':str(b),'sha256':hashlib.sha256(b.read_bytes()).hexdigest()}
 ver=subprocess.run([str(b),'--version'],capture_output=True,text=True,timeout=20)
 manifest['binaries'][side]['version']=(ver.stdout or ver.stderr).strip()
def save():(a.output/'execution.json').write_text(json.dumps(manifest,indent=2)+'\n')
save()
class Handler(http.server.BaseHTTPRequestHandler):
 protocol_version='HTTP/1.0'
 def _json(self,obj):
  body=json.dumps(obj).encode()
  self.send_response(200);self.send_header('content-type','application/json')
  self.send_header('content-length',str(len(body)));self.end_headers();self.wfile.write(body)
 def do_GET(self):
  if self.path.startswith('/count'):
   with SINK['lock']:return self._json({'count':len(SINK['posts']),
    'events':[x['event'] for x in SINK['posts']]})
  self.send_error(404)
 def do_POST(self):
  n=int(self.headers.get('content-length','0') or 0);body=self.rfile.read(n).decode('utf-8','replace')
  if self.path.startswith('/mode'):
   q=urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
   with SINK['lock']:
    SINK['mode']={'status':int(q['status'][0]),'delay':float(q['delay'][0])};SINK['posts']=[]
   return self._json({'ok':True})
  try:ev=json.loads(body).get('event')
  except Exception:ev='UNPARSED'
  side=(re.search(r'wh-[a-z_]+-(go|rust)"',body) or [None,None])[1]
  with SINK['lock']:SINK['posts'].append({'event':ev,'side':side,
   'auth':bool(self.headers.get('authorization'))})
  # Arrival is recorded before the hold so the driver can tell that the worker dequeued
  # the first event and is now blocked in the response, not merely that it finished.
  delay=SINK['mode']['delay']
  if delay:time.sleep(delay)
  self.send_response(SINK['mode']['status']);self.send_header('content-length','0');self.end_headers()
 def log_message(self,*x):pass
sink=http.server.ThreadingHTTPServer(('127.0.0.1',SINK_PORT),Handler)
threading.Thread(target=sink.serve_forever,kwargs={'poll_interval':.1},daemon=True).start()
def free(*ports):
 for port in ports:
  with socket.socket() as s:
   if s.connect_ex(('127.0.0.1',port))==0:return False
 return True
def cfg_yaml(spec,port,prom,mt,mu):
 # One block document; the two sides differ only in these four ports.
 text=(f"port: {port}\nbind_addresses:\n- 127.0.0.1\nrtc:\n  tcp_port: {mt}\n  udp_port: {mu}\n"
  "  node_ip: 127.0.0.1\n  use_external_ip: false\n  enable_loopback_candidate: true\n"
  "  ips:\n    includes:\n    - 127.0.0.1/32\nkeys:\n  devkey: secret\nturn:\n  enabled: false\n"
  "logging:\n  level: error\n"
  f"prometheus:\n  port: {prom}\nwebhook:\n  api_key: devkey\n  urls:\n"
  f"  - http://127.0.0.1:{SINK_PORT}/hook\n")
 if spec['notifier']:
  text+="  resource_url_notifier:\n"
  for k,v in sorted(spec['notifier'].items()):text+=f"    {k}: {json.dumps(v)}\n"
 return text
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
def scrape(prom):
 with urllib.request.urlopen(f'http://127.0.0.1:{prom}/metrics',timeout=5) as r:
  assert r.status==200,('metrics scrape',r.status)
  return r.read().decode()
def webhook_lines(text):
 # Keep both families with their HELP/TYPE comments, in source order.
 out=[];pending=[]
 for line in text.splitlines():
  if line.startswith('#'):pending.append(line);continue
  if line.startswith('livekit_webhook'):out.extend(pending);pending=[];out.append(line)
  else:pending=[]
 return out
def norm(lines):
 return sorted(re.sub(r'node_id="[^"]*"','node_id="ND"',l) for l in lines)
DISPATCH_RE=re.compile(r'^livekit_webhook_dispatch_total\{([^}]*)\} (\d+)$')
BUCKET_RE=re.compile(r'^livekit_webhook_queue_length_bucket\{([^}]*)\} (\d+)$')
STAT_RE=re.compile(r'^livekit_webhook_queue_length_(sum|count)\{([^}]*)\} (\d+)$')
def derive(lines):
 d={'dispatch':[],'buckets':[],'sum':None,'count':None,'help':[],'type':[],'stat_order':[]}
 for line in lines:
  if line.startswith('# HELP'):d['help'].append(line)
  elif line.startswith('# TYPE'):d['type'].append(line)
  m=DISPATCH_RE.match(line)
  if m:d['dispatch'].append((m.group(1),int(m.group(2))));continue
  m=BUCKET_RE.match(line)
  if m:d['buckets'].append((m.group(1),int(m.group(2))));continue
  m=STAT_RE.match(line)
  if m:
   d[m.group(1)]=int(m.group(3));d['stat_order'].append(m.group(1))
 return d
def labels(raw):return dict(re.findall(r'(\w+)="([^"]*)"',raw))
def value(d,status,reason):
 return sum(v for raw,v in d['dispatch']
  if labels(raw).get('status')==status and labels(raw).get('reason')==reason)
def dispatched(d):
 return value(d,'success','')+value(d,'failure','')
def balanced(d):
 return d['count'] is not None and d['count']==dispatched(d)+value(d,'drop','age')
def sink_posts(side):
 with SINK['lock']:
  return [x for x in SINK['posts'] if x['side']==side]
# Each leg runs against both sides, so every claim about Go's exposition is checked
# against Go's own bytes instead of being assumed.
def leg_format(spec,go,rs):
 for name,side in (('go',go),('rust',rs)):
  d=derive(side['final'])
  assert d['count'] is not None and d['sum'] is not None,(name,spec['name'],'histogram sum/count missing')
  assert '# HELP livekit_webhook_queue_length ' in d['help'],(name,spec['name'],'empty help line lost')
  assert '# TYPE livekit_webhook_queue_length histogram' in d['type'],(name,spec['name'],'histogram type')
  assert '# HELP livekit_webhook_dispatch_total ' in d['help'],(name,spec['name'],'counter help')
  assert '# TYPE livekit_webhook_dispatch_total counter',(name,spec['name'],'counter type')
  assert [labels(r).get('le') for r,_ in d['buckets']]==BUCKETS,(name,spec['name'],
   'bucket le order',[labels(r).get('le') for r,_ in d['buckets']])
  for raw,_ in d['buckets']:
   assert re.fullmatch(NODE_LABELS+r',le="[^"]*"',raw),(name,spec['name'],'bucket label order',raw)
  for raw,v in d['dispatch']:
   assert re.fullmatch(NODE_LABELS+r',reason="[^"]*",status="[^"]*"',raw), \
    (name,spec['name'],'dispatch label order',raw,v)
  assert d['stat_order']==['sum','count'],(name,spec['name'],'sum must precede count',d['stat_order'])
def leg_idle(spec,go,rs):
 for name,side in (('go',go),('rust',rs)):
  d=derive(side['idle'])
  assert d['dispatch']==[],(name,spec['name'],'a fresh node must not expose any dispatch series')
  assert d['count']==0 and d['sum']==0,(name,spec['name'],'idle histogram must be zero',d['count'],d['sum'])
  assert [v for _,v in d['buckets']]==[0]*len(BUCKETS),(name,spec['name'],'idle buckets',d['buckets'])
 assert norm(go['idle'])==norm(rs['idle']),(spec['name'],'idle blocks differ')
def leg_equal(spec,go,rs):
 g,r=norm(go['final']),norm(rs['final'])
 assert g==r,(spec['name'],'Rust webhook block differs from fixed Go',
  {'go_only':[x for x in g if x not in r],'rust_only':[x for x in r if x not in g]})
def leg_balance(spec,go,rs):
 for name,side in (('go',go),('rust',rs)):
  d=derive(side['final'])
  assert d['count']>=1,(name,spec['name'],'nothing was enqueued; the leg is vacuous')
  assert balanced(d),(name,spec['name'],'queue_length_count != success+failure+age drops',
   d['count'],d['dispatch'])
  buckets=[v for _,v in d['buckets']]
  assert buckets==sorted(buckets),(name,spec['name'],'cumulative buckets went backwards',buckets)
  assert buckets[-1]==d['count'],(name,spec['name'],'+Inf must equal count',buckets[-1],d['count'])
def leg_children(spec,go,rs):
 # A CounterVec child exists only after its first increment, so a zero-valued series in
 # the scrape means an implementation pre-created combinations it never observed.
 for name,side in (('go',go),('rust',rs)):
  d=derive(side['final'])
  assert all(v>=1 for _,v in d['dispatch']),(name,spec['name'],'zero-valued child',d['dispatch'])
def leg_sink(spec,go,rs):
 for name,side in (('go',go),('rust',rs)):
  if 'sink_posts' not in side:side['sink_posts']=sink_posts(name)
  posts=side['sink_posts']
  side['posts']=len(posts);side['events']=sorted(x['event'] for x in posts)
  assert all(x['auth'] for x in posts),(name,spec['name'],'a webhook POST lacked the Authorization JWT')
  d=derive(side['final'])
  want=spec['posts'](value(d,'success',''),value(d,'failure',''),value(d,'drop','age'))
  assert side['posts']==want,(name,spec['name'],'sink saw',side['posts'],'POSTs, dispatch implies',want,
   d['dispatch'])
  for st,reason in spec['absent']:
   assert value(d,st,reason)==0,(name,spec['name'],'unexpected series',st,reason)
  for st,reason in spec['require']:
   assert value(d,st,reason)>0,(name,spec['name'],'missing expected series',st,reason)
 assert go.get('events')==rs.get('events'),(spec['name'],
  'the two servers dispatched different event streams',go.get('events'),rs.get('events'))
LEGS=[leg_format,leg_idle,leg_equal,leg_balance,leg_children,leg_sink]
def run_legs(spec,go,rs):
 out={}
 for leg in LEGS:
  try:
   leg(spec,go,rs);out[leg.__name__]=None
  except AssertionError as err:out[leg.__name__]=' '.join(str(x) for x in err.args)
  except Exception as err:out[leg.__name__]=f'{type(err).__name__}: {err}'
 return out
def stop(proc,log,entry,side,grace=40):
 if proc.poll() is None:proc.send_signal(signal.SIGINT)
 try:entry['sides'][side]['exit']=proc.wait(timeout=grace)
 except subprocess.TimeoutExpired:
  proc.kill();entry['sides'][side]['exit']=proc.wait();entry['sides'][side]['forced_kill']=True
 if not log.closed:log.close()
def run_profile(spec,index):
 ports=[BASE_PORT+index*4+k for k in range(4)]
 assert free(*ports),('occupied ports',ports)
 go_http,go_prom,rs_http,rs_prom=ports
 sink_mode(spec['status'],spec['delay'])
 entry={'name':spec['name'],'ports':{'go':[go_http,go_prom],'rust':[rs_http,rs_prom]},
  'notifier':spec['notifier'],'stage':spec['stage'],'sides':{'go':{},'rust':{}}}
 servers={}
 try:
  for side,(http_port,prom,mt,mu) in [('go',(go_http,go_prom,go_http+200,go_http+400)),
   ('rust',(rs_http,rs_prom,rs_http+200,rs_http+400))]:
   path=a.output/(f"{spec['name']}-{side}.yaml")
   path.write_text(cfg_yaml(spec,http_port,prom,mt,mu))
   entry[side+'_config_sha256']=hashlib.sha256(path.read_bytes()).hexdigest()
   log=(a.output/(f"{spec['name']}-{side}.server.log")).open('wb')
   proc=subprocess.Popen([str(getattr(a,side).resolve()),'--dev','--config',str(path)],
    stdout=log,stderr=subprocess.STDOUT)
   servers[side]=(proc,log);entry['sides'][side]['pid']=proc.pid
  for side,port in [('go',go_http),('rust',rs_http)]:
   wait_ready(f'http://127.0.0.1:{port}',servers[side][0])
  # Idle first: this is the leg the committed spec0078-s1 go-idle-metrics capture pins.
  for side,prom in [('go',go_prom),('rust',rs_prom)]:
   entry['sides'][side]['idle']=webhook_lines(scrape(prom))
  for side,port in [('go',go_http),('rust',rs_http)]:
   with (a.output/(f"{spec['name']}-{side}.joins.log")).open('wb') as out:
    env=dict(os.environ,SINK_URL=f'http://127.0.0.1:{SINK_PORT}',
     LIVEKIT_API_KEY='devkey',LIVEKIT_API_SECRET='secret')
    r=subprocess.run([a.node,str(here/'run-joins.mjs'),f'http://127.0.0.1:{port}',
     f"wh-{spec['name'].replace('-','_')}-{side}",spec['stage']],
     env=env,stdout=out,stderr=subprocess.STDOUT,timeout=180)
   entry['sides'][side]['joins_exit']=r.returncode
   assert r.returncode==0,(spec['name'],side,'join driver failed; see its .joins.log',r.returncode)
  deadline=time.monotonic()+170
  while True:
   for side,prom in [('go',go_prom),('rust',rs_prom)]:
    entry['sides'][side]['final']=webhook_lines(scrape(prom))
   if all(balanced(derive(s['final'])) for s in entry['sides'].values()):
    time.sleep(1.5)  # one more interval so a late retry cannot land after the read
    for side,prom in [('go',go_prom),('rust',rs_prom)]:
     entry['sides'][side]['final']=webhook_lines(scrape(prom))
    if all(balanced(derive(s['final'])) for s in entry['sides'].values()):break
   if time.monotonic()>deadline:
    raise AssertionError((spec['name'],'queues never drained',
     [derive(s['final'])['dispatch'] for s in entry['sides'].values()]))
   time.sleep(.5)
  for side in ['go','rust']:
   s=entry['sides'][side]
   s['sink_posts']=sink_posts(side)
   s['block']=norm(s['final'])
   s['idle_block']=norm(s['idle'])
  for side,(proc,log) in list(servers.items()):stop(proc,log,entry,side)
  for side in ['go','rust']:
   assert entry['sides'][side].get('exit')==0,(spec['name'],side,'non-zero server exit',entry['sides'][side])
  entry['legs']=run_legs(spec,entry['sides']['go'],entry['sides']['rust'])
  entry['legs_failed']=[k for k,v in entry['legs'].items() if v]
  for side in ['go','rust']:
   s=entry['sides'][side];d=derive(s['final'])
   s['observed']={'dispatch':d['dispatch'],'sum':d['sum'],'count':d['count'],
    'buckets':[[labels(r).get('le'),v] for r,v in d['buckets']],
    'posts':s.get('posts'),'events':s.get('events')}
  assert not entry['legs_failed'],(spec['name'],'legs failed',entry['legs'])
  return entry
 finally:
  for side,(proc,log) in servers.items():
   if proc.poll() is None:proc.kill()
   if not log.closed:log.close()
def sink_mode(status,delay):
 req=urllib.request.Request(f'http://127.0.0.1:{SINK_PORT}/mode?status={status}&delay={delay}',
  method='POST',data=b'')
 with urllib.request.urlopen(req,timeout=5) as r:json.loads(r.read())
def self_test(by):
 # Every planted mutation must trip the guard named for it, and the unmutated pair of
 # the same profile must still pass, so a guard cannot be silently vacuous.
 spec={x['name']:x for x in PROFILES}
 def clone(profile,side):
  s=copy.deepcopy(by[profile]['sides'][side])
  for key in ('idle','final'):
   if isinstance(s.get(key),list):s[key]=list(s[key])
  return s
 def drop_reason_label(s):
  return [l.replace(',reason=""','') if 'status="success"' in l else l for l in s['final']]
 def reversed_block(s):return list(reversed(s['final']))
 def zero_first_bucket(s):
  return [BUCKET_RE.sub(lambda m:m.group(0).rsplit(' ',1)[0]+' 999',l) if 'le="1"' in l else l
   for l in s['final']]
 def extra_zero_child(s):
  return s['final']+['livekit_webhook_dispatch_total{node_id="ND_x",node_type="SERVER",'
   'reason="never-happened",status="drop"} 0']
 def no_histogram(s):return [l for l in s['final'] if not l.startswith('livekit_webhook_queue_length')]
 def raised_count(s):
  return [('livekit_webhook_queue_length_count{node_id="ND_x",node_type="SERVER"} 999'
   if l.startswith('livekit_webhook_queue_length_count') else l) for l in s['final']]
 def idle_child(s):
  return s['idle']+['livekit_webhook_dispatch_total{node_id="ND_x",node_type="SERVER",'
   'reason="",status="success"} 1']
 MUT=[('dispatch-label-order','leg_format',drop_reason_label,'backlog-age','final'),
  ('sum-after-count','leg_format',reversed_block,'backlog-age','final'),
  ('non-cumulative-buckets','leg_balance',zero_first_bucket,'backlog-age','final'),
  ('zero-valued-drop-series','leg_children',extra_zero_child,'baseline','final'),
  ('histogram-family-removed','leg_format',no_histogram,'baseline','final'),
  ('dispatch-count-raised','leg_balance',raised_count,'baseline','final'),
  ('idle-dispatch-series-added','leg_idle',idle_child,'baseline','idle')]
 results=[]
 for name,guard,mut,profile,key in MUT:
  # Mutate the Rust side only: the Go side stays the untouched oracle.
  go,rs=clone(profile,'go'),clone(profile,'rust')
  clean=[k for k,v in run_legs(spec[profile],go,clone(profile,'rust')).items() if v]
  target=clone(profile,'rust')
  if key=='idle':target['idle']=mut(target)
  else:target['final']=mut(target)
  tripped=[k for k,v in run_legs(spec[profile],go,target).items() if v]
  assert not clean,(name,'clean data already failing',clean)
  assert guard in tripped,(name,'guard',guard,'did not trip',tripped)
  results.append({'mutation':name,'guard':guard,'tripped':tripped})
 return results
try:
 for index,spec in enumerate(PROFILES):
  manifest['profiles'].append(run_profile(spec,index));save()
 by={e['name']:e for e in manifest['profiles']}
 # Independent controls: the profiles must really have exercised the paths they claim.
 for side in ['go','rust']:
  back=by['backlog-age']['sides'][side]['observed']
  assert back['sum']>back['count'],(side,'the backlog never exceeded depth 1',back)
  assert value(derive(by['backlog-age']['sides'][side]['final']),'drop','age')>0,(side,'no age drop seen')
  full=by['depth-full']['sides'][side]['observed']
  assert full['sum']==full['count'],(side,'a rejected enqueue recorded a queue length',full)
  assert value(derive(by['depth-full']['sides'][side]['final']),'drop','queue is full')>0,(side,'no depth drop')
  ex=by['exhaust']['sides'][side]['observed']
  assert ex['posts']==5*ex['count'],(side,'a 500 was not retried RetryMax times',ex)
  ok=by['baseline']['sides'][side]['observed']
  assert ok['posts']==ok['count'],(side,'dispatches and sink POSTs disagree',ok)
 manifest['profile_controls']={'backlog_depth_above_one':True,'age_drop_observed':True,
  'depth_drop_observed':True,'rejected_enqueue_unrecorded':True,'retry_max_five_attempts':True,
  'non_retryable_status_counts_success':True}
 if a.self_test:manifest['self_test']=self_test(by)
 manifest['status']='PASS_WEBHOOK_METRICS_PAIR'
finally:
 save();sink.shutdown()
print(json.dumps({'status':manifest['status'],
 'profiles':[{'name':e['name'],'legs_failed':e['legs_failed'],
  'go':e['sides']['go'].get('observed'),'rust':e['sides']['rust'].get('observed')}
  for e in manifest['profiles']],
 'controls':manifest.get('profile_controls'),'self_test':manifest.get('self_test')}))
