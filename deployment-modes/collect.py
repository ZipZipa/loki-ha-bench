# Turn the raw result of one run and its Prometheus metrics into NAME.summary.json
import json,sys,os,urllib.request,urllib.parse
N,T=sys.argv[1:3]; D=os.environ['OUT']
j=json.load(open(f'{D}/{N}.json')); j['queries']=j['queries'] or []; bs,be,qs=j['burst_start'],j['burst_end'],j['query_start']
def qr(e,a,b):
    u='http://127.0.0.1:19091/api/v1/query_range?'+urllib.parse.urlencode(dict(query=e,start=a,end=b,step=2))
    return json.load(urllib.request.urlopen(u,timeout=20))['data']['result']
def total(e,a,b):
    d={}
    for r in qr(e,a,b):
        for t,v in r['values']: d[t]=d.get(t,0)+float(v)
    return list(d.values())
def pct(v,p): v=sorted(v); return round(v[min(len(v)-1,int(len(v)*p))],1) if v else None
def phase(a,b):
    p=[x for x in j['pushes'] if a<=x['t']<b]; ms=[x['ms'] for x in p]
    per={r['metric']['instance']:max(float(v) for _,v in r['values']) for r in qr('process_resident_memory_bytes{job="loki"}',a,b)}
    rss=total('process_resident_memory_bytes{job="loki"}',a,b)
    cpu=sum(max(0,float(r['values'][-1][1])-float(r['values'][0][1])) for r in qr('process_cpu_seconds_total{job="loki"}',a,b))/(b-a)
    return dict(push_p50=pct(ms,.5),push_p99=pct(ms,.99),push_fail=sum(x['code']//100!=2 for x in p),pushes=len(p),cpu_cores=round(cpu,2),rss_total_peak_mb=round(max(rss,default=0)/1e6),rss_node_max_mb=round(max(per.values(),default=0)/1e6))
q=[x['ms'] for x in j['queries'] if x['code']==200]
st={r['metric']['instance']:int(max(float(v) for _,v in r['values'])) for r in qr('sum by(instance)(loki_ingester_memory_streams)',bs,be)}
rate={r['metric']['instance']:round((float(r['values'][-1][1])-float(r['values'][0][1]))/(be-bs)/1e6,2) for r in qr('sum by(instance)(loki_ingester_wal_logged_bytes_total)',bs,be)}
o=dict(name=N,topology=T,write=phase(bs+5,qs),mixed=phase(qs,be),queries_ok=len(q),queries_failed=len(j['queries'])-len(q),q_p50=pct(q,.5),q_p95=pct(q,.95),streams_per_ingester=st,wal_mb_s_per_ingester=rate,backlog_sent=j['backlog']['bytes'],backlog_acked=j['backlog']['acked_bytes'],state=[l.strip() for l in open(f'{D}/{N}.state') if 'oom=true' in l or 'running=false' in l])
if 'query_dur' in j:  # fixed query window, open-loop runs
    e=qs+j['query_dur']; o['window']=phase(qs,e); Q=j['queries']; ev=sorted([(x['t'],1) for x in Q]+[(x['t']+x['ms']/1e3,-1) for x in Q]); n=m=0
    for _,d in ev: n+=d; m=max(m,n)
    o['q_started']=len(Q); o['q_p99']=pct(q,.99); o['q_done_in_window']=sum(x['code']==200 and x['t']+x['ms']/1e3<=e for x in Q); o['q_max_inflight']=m
    w=int(e-qs); v=qr(f'histogram_quantile(0.99, sum by (le) (increase(loki_query_scheduler_queue_duration_seconds_bucket[{w}s])))',e,e+1); o['sched_queue_p99_s']=round(float(v[0]['values'][-1][1]),3) if v else None
    v=qr('sum(loki_discarded_samples_total)',bs,be); o['discarded_samples']=max((float(x) for _,x in v[0]['values']),default=0) if v else 0
json.dump(o,open(f'{D}/{N}.summary.json','w')); print(json.dumps(o))
