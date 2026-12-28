"""Check a passive cadence capture. Use a fresh SQL export, no application connection."""
from pathlib import Path
from collections import Counter
from datetime import datetime
from decimal import Decimal
import json
import subprocess
import sys

assert __debug__
review,export=map(Path,sys.argv[1:])
def rows(key):
    p,=review.glob('*'+key+'.json')
    return json.loads(p.read_text(encoding='utf8'),parse_float=Decimal)
def by(data,key):
    d={key(v):v for v in data}
    assert len(d)==len(data)
    return d

# One exposure per actual automatic request, including all ineligible results.
request=lambda v:(v['marketCut'],v['knowledgeCut'],v['expiry'])
admissions=by(rows('cut-admit'),request)
assert admissions and len(rows('cut-certified'))==2*len(admissions)
copies={}
for v in rows('cut-certified'):
    k=request(v)
    assert k in admissions and v['prefix'] and copies.setdefault(k,v)==v
    assert {**v,'prefix':None}==admissions[k]
assert Counter(map(request,rows('cut-certified')))=={k:2 for k in admissions}
chains=by(rows('v2-chain'),lambda c:(c['cutoffAt'],c['knowledgeCut'],c['payload']['expiry']))
assert admissions.keys()==chains.keys()
contracts=by(rows('v2-contract'),lambda v:(v['chainEventId'],v['contractId']))
eid=lambda v:v['eventId']
db=[json.loads(line,parse_float=Decimal) for line in export.read_text(encoding='utf-8-sig').splitlines() if line.strip()]
assert by(db,eid)==by(list(chains.values())+list(contracts.values()),eid)
expiry=sorted({v[2] for v in admissions})
assert len(expiry)==2 and (datetime.fromisoformat(expiry[1])-datetime.fromisoformat(expiry[0])).days==7
# The synthetic producer injects its full CE/PE population together once.
options={1282,1538,1794,2050,2306,2562,2818,3074}
members={}
for w in rows('ticks.normalized'):
    meta=w['metadata']
    if meta['instrumentToken'] in options:
        members.setdefault(w['payload']['exchangeTimestamp'],{})[meta['instrumentToken']]=meta['canonicalInstrumentId']
stamp,=[s for s,m in members.items() if m.keys()==options]
eligible=[]
pairs=set()
for (market,knowledge,series),c in chains.items():
    t=datetime.fromisoformat(market)
    assert t.timestamp()%2==0 and c['eventAt']==market==knowledge
    ids={v for k,v in members[stamp].items() if (k<=2562)==(series==expiry[0])}
    complete=t>=datetime.fromisoformat(stamp)
    assert c['eligibleForPointInTime'] is complete
    if complete:
        eligible.append(series)
        assert c['payload']['coverage']['sourcePrefixVerified']
        assert (t-datetime.fromisoformat(stamp)).total_seconds()<=2
    else:
        assert c['payload']['coverage']['observed']<len(ids)
    for cid in ids:
        k=eid(c),cid
        pairs.add(k)
        contract=contracts[k]
        assert contract['eligibleForPointInTime'] is complete
        assert request(contract)==(market,knowledge,series)
assert pairs==contracts.keys() and sorted(eligible)==expiry
life={}
for v in rows('cut-lifecycle'):
    life.setdefault(v['requestId'],[]).append((v['stage'],v['disposition'],v['reason']))
assert len(life)==len(chains)
for steps in life.values():
    assert len(steps)==3 and ('capture','DISPATCHED','CAPTURE_REQUESTED') in steps
    assert ('work','ACCEPTED','WAITING_FOR_SHARDS') in steps
    assert any(('work',status,'EVALUATED') in steps for status in ['COMPLETE','PARTIAL'])
assert sum(('work','COMPLETE','EVALUATED') in s for s in life.values())==2
print('Cadence SQL matches',len(db),'terminals',len(chains),'early withheld',len(chains)-2,flush=True)

# Reuse the checked-in R1 input/price oracle. This passive reader does not
# collect Dhan records. Check those independently on the explicit-cut capture.
base=Path('docs/verification/VYT-E2E-QFAE-01-R1/checks/financial.py').read_text(encoding='utf8')
oracle=base[:base.index("d=distinct(rows('dhan')")]+base[base.index('m.mp.dps='):]
def change(old,new):
    global oracle
    assert oracle.count(old)==1
    oracle=oracle.replace(old,new)
change('else 184) and fields','else 188 if token==3074 else 184) and fields')
change("    assert item['clocks']['lastTradeAt']", """    assert fields.get('extensionRaw')==(-2147483647 if token==3074 else None)
    assert item['clocks']['lastTradeAt']""")
for name in ['v2-chain','v2-contract']:
    change("distinct(rows('"+name+"'),","distinct((x for x in rows('"+name+"') if x['eligibleForPointInTime']),")
change("==obs['clocks']['marketAt']==c['cutoffAt']","==obs['clocks']['marketAt']=="+repr(stamp))
change('dhan=len(d),','')
subprocess.run([sys.executable,'-B','-',review],input=oracle.encode('utf8'),check=True)
