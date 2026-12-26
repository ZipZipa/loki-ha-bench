# report.py [DIR]   Print the tables from the run summaries. Default: the published results.
import json,glob,os,sys
D=sys.argv[1] if len(sys.argv)>1 else os.path.join(os.path.dirname(os.path.abspath(__file__)),'results')
R={}
for f in glob.glob(D+'/**/*.summary.json',recursive=True):
    if os.sep+'excluded'+os.sep not in f: d=json.load(open(f)); R[os.path.basename(f)[:-13]]=d
T=(('m1','Monolithic, 1 replica, RF 1'),('m3','Monolithic, 3 replicas, RF 3'),('m6','Monolithic, 6 replicas, RF 3'),('d3','Distributed, 3 ingesters, RF 3'))
runs=lambda p:[R[f'{p}-{i}'] for i in (1,2,3) if f'{p}-{i}' in R]
def rng(v,n=0): v=[x for x in v if x is not None]; return '-' if not v else f'{min(v):.{n}f}' if min(v)==max(v) else f'{min(v):.{n}f}–{max(v):.{n}f}'
oom=lambda d:any('oom=true' in l for l in d['state'])
print('### 75 queries per minute: p99 push latency, ms\n\n| Setup | Before queries | Queries over recent data | Queries over 5-hour-old data |\n|---|---|---|---|')
for t,n in T:
    b,h=runs('OB-'+t),runs('OH-'+t); print(f"| {n} | {rng([d['write']['push_p99'] for d in b+h])} | {rng([d['window']['push_p99'] for d in b])} | {rng([d['window']['push_p99'] for d in h])} |")
print('\n### The same runs: queries\n\n| Setup | Data | p50, ms | p99, ms | Finished in the 2-minute window, of 150 | Failed | Streams per ingester |\n|---|---|---|---|---|---|---|')
for t,n in T:
    for p,l in (('OB','recent'),('OH','5 hours old')):
        r=runs(f'{p}-{t}'); print(f"| {n} | {l} | {rng([d['q_p50'] for d in r])} | {rng([d['q_p99'] for d in r])} | {rng([d['q_done_in_window'] for d in r])} | {sum(d['queries_failed'] for d in r)} | {rng([s for d in r for s in d['streams_per_ingester'].values()])} |")
v=[d['verify'] for k,d in R.items() if d.get('verify')]
print(f"\nRead-back: {sum(x['sent'] for x in v):,} line IDs expected in {len(v)} runs, {sum(x['missing'] for x in v)} missing, {sum(x['read_errors'] for x in v)} failed read requests that were repeated.")
print('\n### 8 parallel queries over 5-hour-old data, with the Go settings\n\n| Setup | p99 push latency, ms | Queries finished in about 1 minute |\n|---|---|---|')
for t,n in T: r=runs('go-H-q8-'+t); print(f"| {n} | {rng([d['mixed']['push_p99'] for d in r])} | {rng([d['queries_ok'] for d in r])} |")
print('\n### Runs with an OOM kill\n\n| Series | Without the Go settings | With them |\n|---|---|---|')
def row(l,ps): a=[d for p in ps for d in runs(p)]; b=[d for p in ps for d in runs('go-'+p)]; print(f'| {l} | {sum(map(oom,a))} of {len(a)} | {sum(map(oom,b))} of {len(b)} |'); return ps
A=row('8 parallel queries, recent and old data, all setups',[f'{g}-{t}' for g in ('B-q8','H-q8') for t,_ in T])+row('2 parallel queries, recent data, all but the single replica',[f'B-q2-{t}' for t in ('m3','m6','d3')])+row('8 parallel queries, stricter query limits, 3 replicas',['GB-all-m3'])
row('**All pairs**',A); row('More data (stress), 1 replica',['A-m1']); row('More data (stress), 3 replicas',['A-m3'])
k=runs('K-m3')+runs('K-d3'); print(f"\nOne node killed under write load: all backlog accepted in {sum(d['backlog_sent']==d['backlog_acked'] for d in k)} of {len(k)} runs, with client retries.")
