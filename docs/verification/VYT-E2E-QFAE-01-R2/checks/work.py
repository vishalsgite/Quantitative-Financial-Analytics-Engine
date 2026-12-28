"""Reconcile each supplemental burst, including out-of-process worker and SQL observations."""
from pathlib import Path
import csv,sys,re
assert __debug__
out,*logs=map(Path,sys.argv[1:])
assert len(logs)==4
with out.open('x',newline='',encoding='utf8') as f:
    w=csv.writer(f,delimiter='\t',lineterminator='\n')
    w.writerow('worker_case SQL dispatches calculations legs refusals committed_p50_ns p95_ns p99_ns p999_ns max_ns first_projected_count offer_to_full_SQL_ns first_handler_to_full_SQL_ns'.split())
    for path,mode,project in zip(logs,['death','overlap']*2,[False,False,True,True]):
        s=path.read_text(encoding='utf8',errors='replace')
        assert s.count('COLD BROKER 1056 inputs, 192 requests, 96 terminals, evaluated=96 refused=0 positions=384')==1
        assert s.count('Cold restoration matched journals 1056 and route progress 3552')==1
        assert s.count('Interrupted worker after 572 broker inputs and at least 88 committed journal events')==1
        assert len(set(re.findall(r'CUT_EXIT confirmed pid=(\d+)',s)))==3
        if mode=='death': assert 'CUT_RESTART acknowledgedDispatches=90 witnessedLifecycle=' in s
        else: assert re.findall(r'GROUP active workers (\d+), disjoint assignments 7',s)==['2','1','2','2']
        times,=re.findall(r'CUT_COMMITTED_NS n=96 p50=(\d+) p95=(\d+) p99=(\d+) p999=(\d+) maximum=(\d+)',s)
        assert sorted(times,key=int)==list(times)
        extra=['n/a']*3
        if project:
            count,=re.findall(r'PROJECTED committed at reassignment trigger (\d+)',s)
            clocks,=re.findall(r'PROJECTED chain=96 contracts=384 linked=384 eligible=0 firstOfferToObservedNs=(\d+) firstHandlerToObservedNs=(\d+)',s)
            assert 0<int(count)<480 and int(clocks[0])>=int(clocks[1])>0
            extra=[count,*clocks]
        w.writerow([mode,project,192,96,384,0,*times,*extra])
