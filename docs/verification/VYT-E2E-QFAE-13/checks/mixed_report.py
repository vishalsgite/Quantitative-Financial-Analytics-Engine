"""Extract per-episode source, financial and pressure statistics. A missing observation is never a zero delay."""
import sys,math,re,json
from pathlib import Path
from datetime import datetime
assert __debug__
root=Path(sys.argv[1])
def tab(*cells):
    print(*cells,sep='\t')
def summary(xs):
    if not xs:
        return 'unknown'
    xs=sorted(xs)
    return '/'.join(f'{xs[math.ceil(p*len(xs))-1]:.3f}' for p in (.50,.95,.99,1))
def instant(s):
    return datetime.fromisoformat(s)
tab('run','offered and accepted','actual/s','stages','by nominal end','peak pending','drain s after last send','routing p50/95/99/max ms',
    'effective routing/s','CPU ms by worker','GC events','GC pause ms','max sampled pre-GC MiB','planned cuts',
    'planned qualified','extra chains','missing from 96','calculated p50/95/99/max s','observer p50/95/99/max s','computed by last send','SQL visible all chains/children')
for label in ['mixed','explicit','long48','auto2','auto3','two','solo','light','repeat','restarted']:
    folder=root/label/'state'
    if not (folder/'mixed.tsv').exists():
        continue
    log=(root/(label+'.log')).read_text(encoding='utf8',errors='replace')
    n,stages,byEnd,peak,sent,end,ages=re.search(
        r'MIXED (\d+) journals progress=(\d+) at\d+=(\d+) peak=(\d+).*lastSubmitNs=(\d+) finalNs=(\d+) latencyNs=([\d,]+)',log).groups()
    n,sent,end=int(n),int(sent)*1e-9,int(end)*1e-9
    ages=[int(v)*1e-6 for v in ages.split(',')]
    assert sum(1 for line in (folder/'mixed.tsv').open())==1+n
    cpus=re.findall(r'MIXED worker process CPU ms before termination=(\d+)',log)
    gc=[]
    for p in folder.glob('*.log'):
        gc.extend(re.findall(r'Pause .+? (\d+)M->.+? ([0-9.]+)ms',p.read_text(errors='ignore')))
    calc=[]
    seen=[]
    total=extra=missing=during=sql='unknown'
    if (folder/'automatic.tsv').exists() and label!='restarted':
        records=[r.split('\t') for r in (folder/'automatic.tsv').read_text().splitlines()]
        assert all(r[4]=='true' for r in records)
        assert len(records)==len({tuple(r[:2]) for r in records})
        calc=[int(r[2])*1e-9 for r in records]
        seen=[int(r[3])*1e-9 for r in records if int(r[3])>0]
        total=len(calc)
        chains=list(map(json.loads,next(folder.glob('*-chain.jsonl')).open()))
        children=list(map(json.loads,next(folder.glob('*-contract.jsonl')).open()))
        extra=len(chains)-total
        assert len(chains)==len({r['eventId'] for r in chains})==len({(r['cutoffAt'],r['payload']['expiry']) for r in chains})
        assert all(r['eligibleForPointInTime'] and r['payload']['coverage']['sourcePrefixVerified'] for r in chains)
        assert all(0<=(instant(r['calculatedAt'])-instant(r['cutoffAt'])).total_seconds()<=25 for r in chains)
        assert len(children)==4*len(chains)==len({r['eventId'] for r in children})
        legs={(r['eventId'],leg['contract']):(r['revisionId'],r['cutoffAt'],leg) for r in chains for leg in r['payload']['legs']}
        for r in children:
            assert r['eligibleForPointInTime']
            assert legs.pop((r['chainEventId'],r['contract']['contract']))==(r['chainRevisionId'],r['marketCut'],r['contract'])
        assert not legs
        during=sum(instant(r[0]).timestamp()+ns<=int((folder/'origin').read_text())/1000+sent for r,ns in zip(records,calc))
    elif (folder/'arms.jsonl').exists() and label!='restarted':
        records=list(map(json.loads,(folder/'arms.jsonl').read_text().splitlines()))
        assert len(records)==len({r['eventId'] for r in records})==96
        assert all(r['eligibleForPointInTime'] for r in records)
        calc=[(instant(r['calculatedAt'])-instant(r['cutoffAt'])).total_seconds() for r in records]
        seen=[int(b)*1e-9-int(slot) for slot,expiry,a,b in (r.split() for r in (folder/'cut_timing.tsv').read_text().splitlines())]
        total=len(calc)
        extra=0
        during=sum(instant(r['calculatedAt']).timestamp()<=int((folder/'origin').read_text())/1000+sent for r in records)
    if isinstance(total,int):
        missing=96-total
    count=re.search(r'(?:SQL_SNAPSHOT \{chains=|PROJECTED chain=)(\d+),? contracts=(\d+)',log)
    if count:
        sql='/'.join(count.groups())
    tab(label,n,f'{n/sent:.2f}',stages,byEnd,peak,f'{end-sent:.3f}',
        '/'.join(f'{v:.3f}' for v in ages[:3]+ages[-1:]),f'{n/end:.2f}','+'.join(cpus),len(gc),
        round(sum(float(v) for x,v in gc),3),max([int(x) for x,v in gc],default='unknown'),96,total,extra,missing,
        summary(calc),summary(seen) if len(calc)==len(seen) else 'unknown',during,sql)
