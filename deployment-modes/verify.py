# Read every line of the run back and compare its ID with what the generator sent.
import sys,json,re,os,urllib.request,urllib.parse,concurrent.futures as cf,time,itertools,threading
N,urls=sys.argv[1],sys.argv[2].split(','); D=os.environ['OUT']; j=json.load(open(f'{D}/{N}.json')); t1=time.time()
a=int((j['burst_start']-41*60)*1e9); b=int((j['end']+5)*1e9); K=64; step=(b-a)//K+1; rr=itertools.count(); rx=re.compile(r'"id":"([a-z]+\d*)-(\d+)"'); err=[]
def page(s,e):
    p=urllib.parse.urlencode(dict(query='{job="bench"}',start=s,end=e,limit=5000,direction='forward'))
    for k in range(6):
        try: return json.load(urllib.request.urlopen(urls[next(rr)%len(urls)]+'/loki/api/v1/query_range?'+p,timeout=60))['data']['result']
        except Exception as x: err.append(repr(x)[:120]); time.sleep(1+k)
    raise RuntimeError('page failed: '+err[-1])
def seg(k):
    s,e=a+k*step,min(a+(k+1)*step,b); seen={}
    while s<e:
        n=0; last=s
        for r in page(s,e):
            for t,l in r['values']:
                n+=1; t=int(t); last=max(last,t); m=rx.search(l); seen[(t,m.group(1),int(m.group(2)))]=1
        if n<5000: break
        if last==s: raise RuntimeError('more than 5000 lines at one timestamp')
        s=last  # inclusive: lines with the same timestamp are read again and deduplicated by (timestamp, id)
    return list(seen)
got={}; copies=0
with cf.ThreadPoolExecutor(4) as x:
    for l in x.map(seg,range(K)):
        for t,p,i in l:
            g=got.setdefault(p,{}); copies+= i in g and g[i]!=t; g[i]=t
miss={p:sum(i not in got.get(p,{}) for i in range(n)) for p,n in j['ids'].items()}; extra=sum(i>=j['ids'].get(p,0) for p in got for i in got[p])
o=dict(sent=sum(j['ids'].values()),found=sum(map(len,got.values())),missing=sum(miss.values()),missing_by_sender=miss,unknown_ids=extra,same_id_other_timestamp=copies,read_errors=len(err),seconds=round(time.time()-t1)); print(json.dumps(o))
p=f'{D}/{N}.summary.json'; s=json.load(open(p)); s['verify']=o; json.dump(s,open(p,'w'))
if o['missing']: sys.exit('MISSING LINES')
