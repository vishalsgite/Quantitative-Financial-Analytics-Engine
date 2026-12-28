"""Summarize the raw combined observer after the per-identity and semantic checks."""
from pathlib import Path
from collections import Counter
from datetime import datetime
import re,sys,csv,hashlib,json,statistics
assert __debug__
def summarize(name,log,directory):
    state=Path(directory)/'state'
    text=Path(log).read_text(encoding="utf8",errors="replace")
    def values(line):
        lines=[s for s in text.splitlines() if s.startswith(line)]
        assert len(lines)==1,lines
        return dict(re.findall(r'(\w+)=([^ ]+)',lines[0]))
    mix=values('MIXED 60000 journals')
    cuts=values('CUT_COMMITTED_NS')
    projection=values('PROJECTED chain=')
    rows=values('MIXED BROKER')
    assert (int(rows['evaluated']),int(rows['positions']),int(rows['refused']))==(96,384,0)
    assert (int(projection['chain']),int(projection['contracts']),int(projection['linked']))==(96,384,384)
    assert text.count('MIXED inventory 60000 journals 201820 stages 60000 complete 60000')==1
    assert mix['progress']=='201820'
    coords=state/'mixed.tsv'
    def seconds(n):return round(int(n)/1e9,6)
    rec=dict(trial=name,inputs=60000,journals=60000,shards=65455,all_stages=mix['progress'],
             at60=mix['at60'],peak=mix['peak'],max_ingress_age_ms=mix['ingressMaxAgeMs'],
             last_offer_s=seconds(mix['lastSubmitNs']),final_route_s=seconds(mix['finalNs']))
    for i,key in enumerate(['p50','p95','p99','p999','maximum']):
        rec['route_'+key+'_s']=seconds(mix['latencyNs'].split(',')[i])
        rec['cut_'+key+'_s']=seconds(cuts[key])
    rec.update(requests=192,logical=96,legs=384,eligible_docs=projection['eligible'],
               first_offer_to_sql_s=seconds(projection['firstOfferToObservedNs']),
               first_handler_to_sql_s=seconds(projection['firstHandlerToObservedNs']))
    if int(projection['eligible']):
        assert "tag(result=certified)]} count=192.0" in text
        assert "tag(result=certificate)]} count=192.0" in text
        proof=values("PROOF MeterId{name='qfae.shadow.cut.proof', tags=[tag(result=certified)]}")
        rec.update(certificates=192,successful_proofs=proof['n'],max_proof_ms=proof['max'])
        if 'MIXED INTERRUPT ' in text:
            loss=values('MIXED INTERRUPT ')
            next_owner=values('MIXED REASSIGN ')
            rec.update(complete_routes_at_stop=loss['confirmedRoutes'],submitted_at_stop=loss['submitted'],
                       submitted_at_reassignment=next_owner['submitted'],new_owner_wait_s=seconds(next_owner['durationNs']))
        arms=[json.loads(line) for line in (state/'arms.jsonl').read_text().splitlines()]
        assert len(arms)==len({a['eventId'] for a in arms})==96
        age=[(datetime.fromisoformat(a['calculatedAt'])-datetime.fromisoformat(a['cutoffAt'])).total_seconds() for a in arms]
        rec.update(earliest_market_to_calc_s=min(age),max_market_to_calc_s=max(age))
        assert min(age)>=0 and max(age)<=58
    cut_times=state/'cut_timing.tsv'
    if cut_times.exists():
        assert int(projection['eligible'])==480
        entries=list(csv.reader(cut_times.read_text().splitlines(),delimiter='\t'))
        expected={(i,e) for i in range(48) for e in {a['payload']['expiry'] for a in arms}}
        assert len(entries)==len(expected)==96
        ns=[]
        total=[]
        for i,e,o,a in entries:
            slot=int(i)
            expected.remove((slot,e))
            assert (slot+1)*1_000_000_000-2_000_000<=int(o)<int(a)
            ns.append(int(a)-int(o))
            total.append(int(a)-slot*1_000_000_000)
        assert not expected
        assert [sorted(ns)[i] for i in (47,91,95)]==[int(cuts[k]) for k in ('p50','p95','p99')]
        rec.update(observer_max_from_market_s=seconds(max(total)),seen_by_market_plus_58s=sum(n<=58_000_000_000 for n in total),
                   observed_cuts_by_end_offer=sum(int(x[3])<=60_000_000_000 for x in entries),
                   cut_times_sha256=hashlib.sha256(cut_times.read_bytes()).hexdigest())
    cpu=[int(ms) for ms in re.findall('worker process CPU ms before termination=([0-9]+)',text)]
    if cpu:
        assert all(ms>0 for ms in cpu)
        rec.update(worker_cpu_ms=sum(cpu))
        pauses=[]
        for path in state.glob('*.log'):
            pauses.extend(re.findall(r'Pause [^\n]*?([0-9]+)M->([0-9]+)M\(([0-9]+)M\) ([.0-9]+)ms',
                                     path.read_text(encoding='utf8',errors='replace')))
        assert pauses
        rec.update(gc_pauses=len(pauses),worker_pause_ms=round(sum(float(p[-1]) for p in pauses),3),
                   largest_heap_before_gc_MiB=max(int(p[0]) for p in pauses))
    rec.update(state_file_bytes_after_stop=sum(p.stat().st_size for d in state.iterdir() if d.is_dir()
                                                for p in d.rglob('*') if p.is_file()),
               coordinates_sha256=hashlib.sha256(coords.read_bytes()).hexdigest())
    return rec
assert len(sys.argv)>2 and len(sys.argv[2:])%3==0
results=[summarize(*sys.argv[i:i+3]) for i in range(2,len(sys.argv),3)]
with Path(sys.argv[1]).open('x',encoding='utf8',newline='') as f:
    w=csv.DictWriter(f,dict.fromkeys(k for row in results for k in row),quoting=csv.QUOTE_ALL,delimiter='\t',lineterminator='\n')
    w.writeheader()
    w.writerows(results)
