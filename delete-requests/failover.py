# What happens to concrete delete requests when the compactor leader changes? Default compactor mode, 3 replicas, S3.
# Streams: a = deleted through a follower, b = deleted through the leader, c = deleted through the leader right before it is stopped, d = control, never deleted.
import subprocess,json,time,urllib.request,urllib.parse,os,re,sys,tempfile,shutil,collections
IMG,TAG=sys.argv[1:3]; HOW=sys.argv[3] if len(sys.argv)>3 else 'stop'
RUN=f'lokidel-{os.getpid()}'  # names, network and label of this run only
MC_IMG='pgsty/mc@sha256:6dbd022bd3c11bad8242646240b8fcd28f6facc1121b3616f6d0a49771f05080'
H=os.path.dirname(os.path.abspath(__file__)); CFG=open(H+'/loki-s3.yaml').read()
SEC=re.search(r'secret_access_key: ([^}\s]+)',CFG).group(1); S='abcd'; log=[]
def sh(*a,ok=False):
    r=subprocess.run(a,capture_output=True,text=True)
    if ok and r.returncode: raise SystemExit(f'{a[:4]} failed: {r.stderr[-400:]}')
    return r.stdout
def say(*a): print(time.strftime('%H:%M:%S',time.gmtime()),*a,flush=True)
def clean():
    ids=sh('docker','ps','-aq','--filter',f'label=run={RUN}').split()
    if ids: sh('docker','rm','-fv',*ids)
    sh('docker','network','rm',RUN)
def http(i,p,data=None,params=None,t=20):
    u=f'http://127.0.0.1:1330{i}{p}'+('?'+urllib.parse.urlencode(params) if params else '')
    try:
        r=urllib.request.urlopen(urllib.request.Request(u,data=data,method='POST' if data is not None else 'GET',headers={'Content-Type':'application/json'}),timeout=t); return r.status,r.read().decode()
    except urllib.error.HTTPError as e: return e.code,e.read().decode()[:200]
    except Exception as e: return 0,type(e).__name__
def mc(cmd,*v): return subprocess.run(['docker','run','--rm','--memory','100m','--network',RUN,*v,'-e',f'MC_HOST_s=http://loki:{SEC}@lsd-s3:9000','--entrypoint','sh',MC_IMG,'-c',cmd],capture_output=True,text=True)
def ready(i,n=150):
    for _ in range(n):
        if http(i,'/ready',t=2)[0]==200: return True
        time.sleep(1)
    raise SystemExit(f'replica {i} not ready')
def leaders():
    o=[]
    for i in up:
        c,b=http(i,'/metrics',t=5)
        if re.search(r'^loki\w*compactor_running(\{.*\})? 1$',b,re.M): o.append(i)
    return o
def objects():
    # A failed or partial download must never look like "the chunks were deleted": check the exit code, compare with
    # the listing, and require the control stream d. Otherwise stop the test.
    why=''
    for _ in range(3):
        l=mc('mc ls -r --json s/loki/fake/'); d=tempfile.mkdtemp(dir=H,prefix='.obs'); r=mc('mc cp -q -r s/loki/fake/ /out/','-v',d+':/out'); c=collections.Counter()
        for p,_,fs in os.walk(d):
            for f in fs:
                m=re.search(rb'"target":"([abcd])"',open(os.path.join(p,f),'rb').read()); c[m.group(1).decode() if m else '?']+=1
        shutil.rmtree(d,ignore_errors=True); n=sum('"type":"file"' in x.replace(' ','') for x in l.stdout.splitlines())
        if l.returncode==0 and r.returncode==0 and n==sum(c.values()) and c['d'] and not c['?']: return {k:v for k,v in sorted(c.items()) if v}
        why=f'list exit {l.returncode}, copy exit {r.returncode}, listed {n}, copied {dict(c)} {(l.stderr+r.stderr)[-200:]}'; time.sleep(5)
    raise SystemExit('INCONCLUSIVE: cannot verify objects in the bucket: '+why)
def show(label):
    say('==',label,'| leader',leaders(),'| up',up,'| chunk objects',ob:=objects())
    e=dict(label=label,t=time.time(),leader=leaders(),up=list(up),objects=ob,replicas={})
    for i in up:
        c,b=http(i,'/loki/api/v1/delete')
        try: rq=[(r['request_id'],re.search(r'target="(.)"',r['query']).group(1),r['status']) for r in (json.loads(b) or [])]
        except Exception: rq=[('ERR',c,b[:80])]
        say(f'   replica {i}: requests {rq}'); e['replicas'][i]=rq
    log.append(e)
def delete(i,s):
    c,b=http(i,'/loki/api/v1/delete',data=b'',params={'query':'{job="del",target="%s"}'%s,'start':now-700,'end':now-400}); say(f'delete {s} through replica {i}: HTTP {c}')
clean(); up=[1,2,3]
try:
    sh('docker','network','create',RUN,ok=True)
    sh('docker','run','-d','--name',f'{RUN}-s3','--label',f'run={RUN}','--network',RUN,'--network-alias','lsd-s3','--memory','400m','-e','MINIO_ROOT_USER=loki','-e','MINIO_ROOT_PASSWORD='+SEC,'--entrypoint','silo','pgsty/silo:RELEASE.2026-09-16T00-00-00Z','server','/data',ok=True)
    for _ in range(30):
        if mc('mc mb --ignore-existing s/loki').returncode==0: break
        time.sleep(1)
    else: raise SystemExit('object storage did not start')
    for i in up: sh('docker','run','-d','--name',f'{RUN}-{i}','--hostname',f'loki-{i}','--label',f'run={RUN}','--network',RUN,'--network-alias','lsd-seed','-p',f'127.0.0.1:1330{i}:3100','--memory','500m','-e','GOMEMLIMIT=425MiB','-e','GOGC=80','-v',H+'/loki-s3.yaml:/etc/loki/r.yaml:ro',IMG,'-config.file=/etc/loki/r.yaml','-target=all',ok=True)
    for i in up: ready(i)
    time.sleep(20); now=int(time.time())
    body=json.dumps({'streams':[{'stream':{'job':'del','target':t},'values':[[str((now-600+k)*10**9),f'line {k}'] for k in range(100)]} for t in S]}).encode()
    say('image',IMG,'failover by docker',HOW,'| push HTTP',http(1,'/loki/api/v1/push',data=body)[0]); time.sleep(5)
    N3=[f'{RUN}-{i}' for i in up]; sh('docker','stop','-t','90',*N3,ok=True); sh('docker','start',*N3,ok=True)
    for i in up: ready(i)
    time.sleep(40); L=leaders(); assert len(L)==1,L; L=L[0]; F=[i for i in up if i!=L][0]; show('before any delete')
    delete(F,'a'); delete(L,'b'); time.sleep(150); show('150 s after deletes of a (follower) and b (leader)')
    delete(L,'c'); time.sleep(1); say('stopping leader',L); sh('docker',HOW,*(['-t','90'] if HOW=='stop' else []),f'{RUN}-{L}',ok=True); up=[i for i in up if i!=L]; old=L
    seen_f=False
    for n in range(1,6):
        for _ in range(1200):
            N=leaders()
            if len(N)==1: break
            time.sleep(1)
        else: raise SystemExit(f'INCONCLUSIVE: no single leader within 20 min {N}')
        say(f'failover {n}: new leader {N[0]} (the replica that took request a is {F})'); time.sleep(20); show(f'failover {n}, soon after')
        if n==1: sh('docker','start',f'{RUN}-{old}',ok=True); ready(old); up=sorted(up+[old]); say('old leader',old,'is back')
        time.sleep(180); show(f'failover {n}, 200 s later')
        N=leaders()
        if N==[F]: seen_f=True; break
        x=N[0]; say('stopping leader',x); sh('docker','stop','-t','90',f'{RUN}-{x}',ok=True); up=[i for i in up if i!=x]
        for _ in range(180):
            N=leaders()
            if N and N!=[x]: break
            time.sleep(1)
        sh('docker','start',f'{RUN}-{x}',ok=True); ready(x); up=sorted(up+[x])
    say('replica that accepted request a became leader:',seen_f)
finally:
    json.dump(log,open(f'{H}/failover-{TAG}.json','w'),indent=1)
    for i in (1,2,3): open(f'{H}/failover-log-{TAG}-{i}.txt','w').write((lambda r:r.stdout+r.stderr)(subprocess.run(['docker','logs',f'{RUN}-{i}'],capture_output=True,text=True)))
    clean()
