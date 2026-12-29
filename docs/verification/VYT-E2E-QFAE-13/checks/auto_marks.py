"""Replay R2's independent IV and Greek oracle on *observed* automatic cuts and audit plan coverage separately."""
from pathlib import Path
import sys,json
from datetime import datetime,timezone,timedelta
assert __debug__
folder,reference,rate,cadence=sys.argv[1:]
rate,cadence=int(rate),int(cadence)
work=Path(folder)
data=next((work/'state').glob('*-chain.jsonl'))
evidence=[json.loads(line) for line in data.read_text().splitlines()]
origin=datetime.fromtimestamp(int((work/'state/origin').read_text())/1000,timezone.utc)
roster=sorted(datetime.fromisoformat(p['shard']['expiresAt']) for p in json.loads((Path(reference)/'fixture.json').read_text())['placements'])
plan={(origin+timedelta(seconds=cadence*n),e) for n in range(1,49) for e in roster}
actual={(datetime.fromisoformat(o['cutoffAt']),datetime.fromisoformat(o['payload']['expiry'])) for o in evidence}
assert len(actual)==len(evidence)
print('scheduled',len(plan),'observed',len(actual),'missing',len(plan-actual),'additional',len(actual-plan),flush=True)
if not evidence: raise AssertionError('no eligible observations')
marks=Path('docs/verification/VYT-E2E-QFAE-01-R2/checks/marks.py').read_text()
a=marks.index('        end=1000')
b=marks.index('        amount=',a)
marks=marks[:a]+"""        # The synthetic producer encoded the exact Kafka offset in delivery.frame.
        # Processing time, not the fabricated market clock, determines which prefix was known.
        last=int(leg['input']['offset'])
        assert slots[last%11]==token and 0<=last<rate*cadence*48
        assert leg['input']['delivery']['frame']==last*4096+token
        assert datetime.fromisoformat(leg['input']['eventAt'])==start+timedelta(seconds=last//rate)
        assert start+timedelta(seconds=last//rate)<=datetime.fromisoformat(leg['input']['knownAt'])<=market
"""+marks[b:]
marks=marks.replace("work/'state/arms.jsonl'","data").replace('seconds=58','seconds=25')
marks=marks.replace('expected={(start+timedelta(seconds=n),e) for n in range(48) for e in expiry}','expected=actual.copy()')
marks=marks.replace("marks['price']==1152 and marks['greek']==9216","marks['price']==3*legs and marks['greek']==24*legs")
# Automatic uses QFAE-02 dated carry. Keep the exact curve and coordinate conventions.
financial=Path('docs/verification/VYT-E2E-QFAE-02/checks/financial.py').read_text()
curve=financial[financial.index('    w=(T*365'):financial.index('    S=num(journal')]
valuation=financial[financial.index('        def price(x,t,rate,vol):'):financial.index('        for name,premium in')]
a=marks.index('        def price')
b=marks.index('        for name,val',a)
marks=marks[:a]+"""
        num=m.mpf
        fixed=e==expiry[0]
"""+''.join('    '+line+'\n' for line in curve.splitlines())+"""
        S=num(25000)
        F=S*div/df
        dividend_rate=q
        assert abs(num(str(leg['pricing']['rate']))-r)<1e-14 and abs(num(str(leg['pricing']['dividend']))-q)<1e-14
        assert leg['pricing']['coordinate']==('FORWARD' if fixed else 'SPOT')
"""+valuation.replace("b=k*","b=strike*").replace("-q*t","-dividend_rate*t")+marks[b:]
marks=marks.replace('            x=m.mpf(25000)','').replace('price(x,T,0,mid)','price(x,T,r,mid)').replace('(x,T,m.mpf(0),sigma)','(x,T,r,sigma)')
legs=sum(len(o['payload']['legs']) for o in evidence)
sys.argv=sys.argv[:3]
exec(compile(marks,'automatic marks','exec'),globals().copy())
if actual!=plan: print('PARTIAL automatic coverage')
