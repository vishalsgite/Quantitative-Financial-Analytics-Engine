"""Recompute the actual counts at planned end and deadline without production metrics."""
import csv, json, re, sys, hashlib, statistics, math
from pathlib import Path
from collections import Counter
root=Path(sys.argv[1])
def read(d):
    rep=json.loads((d/'result.json').read_text())
    assert rep['rc']==0
    metrics=dict(re.findall(r'(\w+)=([^ \n]+)','\n'.join([s for s in rep['lines'] if s.startswith('SHADOW_') and not s.startswith('SHADOW_STAGE')])))
    count=60000 if '1000' in d.name else 18000
    rate=count//60
    assert int(metrics["decoded"])==count==int(metrics["identities"])==int(metrics["distinct"])
    assert int(metrics["fanout"])==2 and metrics["unexpected"]=='0'
    p=d/'coordinates.tsv'
    row=dict(run=d.name,rate=rate,offered=count,required_decisions=count*2)
    for key in ['submitted_hz','journal_at_last_submit','complete_at_offer_end','outside_at_least_one_replica','peak_pending_pairs',
                'p50_ms','p95_ms','p99_ms','p99_9_ms','max_ms','cpu_ms','gc_ms','drain_ms','process_allocated_bytes']:
        row[key]=metrics[key]
    row['pairs_last_submit']=row.pop('complete_at_offer_end')
    row['native_commit_exit']=re.search('committed=([0-9]+)','\n'.join(rep['lines'])).group(1)
    row['state_bytes_after_exit']=sum(f.stat().st_size for f in (d/'streams').rglob('*') if f.is_file())
    prof=(d/'profile.txt').read_text()
    for key,label in [('native_seek','NativeMethodSample.leaf'),('lock_ms','JavaMonitorEnter.leaf'),('disk_ms','FileWrite.leaf'),
                      ('socket_ms','SocketWrite.leaf'),('exec','ExecutionSample.owner')]:
        group=re.search('(?m)^'+label+r' (\d+)\n((?:  .*\n)+)',prof)
        if key=='native_seek':
            matches=re.findall(r'(\d+) org.rocksdb.RocksIterator.seek0',group[2])
            row[key]=matches[0] if matches else '<reporting threshold'
        else:row[key]=group[1] if group else 'unobserved'
    if not p.exists():
        assert d.name.startswith('base'), 'missing corrected observer ledger'
        row['receipt_sha256']='unavailable-legacy-observer'
        return row
    planned=60_000_000_000
    limit=planned+90_000_000_000
    def quant(ts,f):return round(sorted(ts)[math.ceil(len(ts)*f)-1]/1e6,3)
    outside=visible=complete=routes=journals=0
    starts,submits,delays,done=[],[],[],[]
    with p.open() as inp:
        for i,r in enumerate(csv.DictReader(inp,delimiter='\t')):
            assert int(r['source_offset'])==i
            assert int(r['market_ms'])==1796876102000+(2*(i//2) if 'moving' in d.name else 0)
            offer=int(r['scheduled_ns'])
            assert offer==i*1000000000//rate
            start,submitted=int(r['start_send_ns']),int(r['sent_ns'])
            assert offer<=start<=submitted
            starts.append(start)
            submits.append(submitted)
            events=[int(r[k+'_ns']) for k in ['journal','first','second']]
            seen=[int(r[k+'_poll_ns']) for k in ['journal','first','second']]
            assert r['first_route'] and all(submitted<=a<=b for a,b in zip(seen,events))
            delays.extend(b-a for a,b in zip(seen,events))
            journals+=events[0]<=planned
            routes+=sum(x<=planned for x in events[1:])
            complete+=max(events)<=planned
            visible+=max(seen)<=planned
            done.append(max(events))
            outside+=r['outside']=='true'
    assert len(done)==count and outside==int(row['outside_at_least_one_replica'])
    assert sum(t<=limit for t in done)==int(metrics['validated'])==count
    assert int(metrics['shards'])==2*count and int(metrics['journals'])==count
    bins=Counter(t//1_000_000_000 for t in submits)
    row.update(visible_60s=visible,journals_60s=journals,routes_60s=routes,fully_checked_60s=complete,
               sent_60s=sum(t<=planned for t in submits),late_vs_offer=count-complete,late_vs_deadline=sum(t>limit for t in done),
               end_minus_start_ms=round((max(done)-min(starts))/1e6,3),
               poll_to_check_p99_ms=quant(delays,.99),max_offer_lag_ms=quant([t-i*1_000_000_000//rate for i,t in enumerate(submits)],1),
               bins_min=min(bins[i] for i in range(60)),bins_max=max(bins[i] for i in range(60)),
               receipt_sha256=hashlib.sha256(p.read_bytes()).hexdigest())
    print(d.name,complete,visible,round(max(done)/1e9,4),outside,flush=True)
    return row
assert __debug__
rows=[read(f.parent) for f in sorted(root.glob('*/result.json')) if f.parent.name.startswith(('base','fix','time'))]
with Path(sys.argv[2]).open('x',newline='') as f:
    writer=csv.DictWriter(f,fieldnames=max(rows,key=len).keys(),delimiter='\t',lineterminator='\n')
    writer.writeheader()
    writer.writerows(rows)
