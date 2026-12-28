"""Independent obligation and lineage join on read_committed captures from bridge.py."""
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from collections import Counter
import csv,json,re,sys

assert __debug__
root=Path(sys.argv[1])
def read(s):
    f,=root.glob('*'+s+'.json')
    return json.loads(f.read_text(encoding='utf8'),parse_float=Decimal)
def stamp(s):
    d,f=re.fullmatch(r'(.{19})(?:\.(\d{1,9}))?(?:Z|\+00:00)',s).groups()
    sec=(datetime.fromisoformat(d)-datetime(1970,1,1,0,0)).days*86400
    dt=datetime.fromisoformat(d)
    return (sec+3600*dt.hour+60*dt.minute+dt.second)*10**9+int((f or '0').ljust(9,'0'))
def unique(rows,key):
    result={r[key]:r for r in rows}
    assert len(rows)==len(result)
    return result
expected={0:{(k,side) for k in (24950,25000,25050) for side in ['CE','PE']},
          7:{(25000,'CE'),(25000,'PE')}}
a=read('cut-admit')
cert=read('cut-certified')
work=read('cut-work')
lifecycle=read('cut-lifecycle')
assert len(a)==5 and len(cert)==len(work)==8
assert Counter(r['reason'] for r in lifecycle)==dict(CAPTURE_REQUESTED=4,WAITING_FOR_SHARDS=2,EVALUATED=2,ADMISSION_DEADLINE=1)
assert len({r['requestId'] for r in lifecycle if r['reason']=='EVALUATED'})==2
assert all(r['prefix'] and r['prefix']['knowledgeCut']==r['knowledgeCut'] for r in cert)
assert sum(w['route'] is not None for w in work)==4
chains=unique(read('v2-chain'),'eventId')
contracts=unique(read('v2-contract'),'eventId')
assert len(chains)==2 and len(contracts)==8
rev=unique(read('-revisions'),'revisionId')
assert len(rev)==17
out=unique([x for x in rev.values() if x['family']!='WINDOW'],'target')
assert set(out)==chains.keys() | contracts.keys()
rows=[]
for n,e in enumerate(sorted(chains.values(),key=lambda e:e['payload']['expiry'])):
    date=e['payload']['expiry']
    if n==0:near=stamp(date)
    days=n*7
    assert stamp(date)==near+days*86400*10**9
    inp=[r for r in a if r['expiry']==date and r['marketCut']==e['eventAt']]
    assert len(inp)==2 and inp[0]==inp[1]
    assert len([r for r in cert if r['expiry']==date])==4
    assert stamp(e['inputKnownAt'])<=stamp(e['knowledgeCut'])<=stamp(e['calculatedAt'])<=stamp(inp[0]['deadline'])
    assert e['authority']=='SHADOW' and e['eligibleForPointInTime'] and e['completeness']=='COMPLETE'
    cohort=[c for c in contracts.values() if c['chainEventId']==e['eventId']]
    assert len(cohort)==len(expected[days])
    assert {(Decimal(c['contract']['strikeInr']),c['contract']['side']) for c in cohort}==expected[days]
    for c in [e,*cohort]:
        for k in ['authority','knowledgeCut','calculatedAt','calculationConfigHash','referenceSnapshotId','formulaVersion','eligibleForPointInTime']:
            assert c[k]==e[k],(k,c['eventId'])
        target=c['eventId']
        v=out[target]
        assert v['predecessor']==target and v['status']=='WITHDRAWN' and not v['liveEligible']
        assert stamp(c['calculatedAt'])<=stamp(v['knowledgeCut'])<=stamp(v['calculatedAt'])<=stamp(v['durableAvailability'])
        label='CHAIN' if c==e else str(c['contract']['strikeInr'])+c['contract']['side']
        rows.append([days,label,target,c['revisionId'],e['eventAt'],e['knowledgeCut'],e['calculatedAt'],
                    v['revisionId'],v['knowledgeCut'],v['durableAvailability'],c['calculationConfigHash'],c['formulaVersion']])
with Path(sys.argv[2]).open('x',encoding='utf8',newline='') as stream:
    w=csv.writer(stream,delimiter='\t',lineterminator='\n')
    w.writerow('expiry_gap_days leg event original_revision market_cut original_knowledge calculated withdrawal_revision withdrawal_knowledge withdrawal_available policy_hash formula'.split())
    w.writerows(rows)
print('Two cohorts, ten original positions and ten successor withdrawals linked, knowledge clocks and deadlines checked')
