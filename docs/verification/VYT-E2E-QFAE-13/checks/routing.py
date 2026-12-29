"""Tabulate committed observations separately from required destinations."""
import json,re,sys
from pathlib import Path
w=Path(sys.argv[1])
def tab(*row):
    print(*row,sep='\t')
tab('run','clock','offered','target/s','actual/s','committed journal','committed destinations','complete by offer end','complete by drain','peak pending pairs','drain ms','p50 ms','p95 ms','p99 ms','max ms','CPU ms','alloc bytes','GC ms','outside history inputs','native committed at exit','status')
for work in ['routing','soak','paced48','paced96','paced240','paced480','paced1000','paced2000','paced5000','quiet']:
    for p in sorted((w/work).glob('*/result.json')):
        r=json.loads(p.read_bytes())
        vals=dict(re.findall(r'(\w+)=([0-9.]+)',' '.join(r['lines'])))
        if r['rc']==0:
            assert vals['complete']==vals['submitted']==vals['validated']==vals['polled']==vals['journals']==vals['identities']==vals['distinct']
            assert int(vals['shards'])==2*int(vals['journals']) and int(vals['unexpected'])==0
        fields='submitted planned_hz submitted_hz journals shards complete_at_offer_end complete peak_pending_pairs drain_ms p50_ms p95_ms p99_ms max_ms cpu_ms process_allocated_bytes gc_ms outside_at_least_one_replica committed'.split()
        tab(work,p.parent.name,*(vals.get(k,'unmeasured') for k in fields),'PASS' if not r['rc'] else 'FAILED')
