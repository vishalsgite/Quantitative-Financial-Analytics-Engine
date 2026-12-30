"""Keep the 96-key acceptance decision separate from measurement of any eligible subset."""
from pathlib import Path
import sys,json,collections
from datetime import datetime,timezone,timedelta
assert __debug__
d=Path(sys.argv[1])/'state'
def data(topic):
    return [json.loads(l) for l in next(d.glob('audit-*-'+topic+'.jsonl')).open()]
life=data('lifecycle')
outputs=data('chain')
legs=data('contract')
print('lifecycle',collections.Counter((ev['stage'],ev['disposition'],ev['reason']) for ev in life))
origin=datetime.fromtimestamp(int((d/'origin').read_text())/1000,timezone.utc)
expiries={datetime.fromisoformat(p['shard']['expiresAt']) for p in json.loads((Path(sys.argv[2])/'fixture.json').read_text())['placements']}
plan={(origin+timedelta(seconds=n),e) for n in range(48) for e in expiries}
assert len(plan)==96
seen=set()
parents={}
for ev in outputs:
    if not ev['eligibleForPointInTime']:continue
    key=datetime.fromisoformat(ev['cutoffAt']),datetime.fromisoformat(ev['payload']['expiry'])
    assert key in plan and key not in seen
    seen.add(key)
    for leg in ev['payload']['legs']:
        parents[ev['eventId'],leg['contract']]=(ev['revisionId'],ev['cutoffAt'],leg)
n=len(parents)
for ev in legs:
    if ev['eligibleForPointInTime']:
        assert parents.pop((ev['chainEventId'],ev['contract']['contract']))==(ev['chainRevisionId'],ev['marketCut'],ev['contract'])
assert not parents
print('explicit eligible',len(seen),'of 96, contracts',n,'of 384, missing',len(plan-seen),flush=True)
if seen:
    src=Path('docs/verification/VYT-E2E-QFAE-01-R2/checks/marks.py').read_text()
    src=src.replace("work/'state/arms.jsonl'","next(d.glob('audit-*-chain.jsonl'))")
    src=src.replace('    market=datetime.fromisoformat',"    if not row['eligibleForPointInTime']:continue\n    market=datetime.fromisoformat")
    src=src.replace('expected={(start+timedelta(seconds=n),e) for n in range(48) for e in expiry}','expected=qualified.copy()')
    src=src.replace("marks['price']==1152 and marks['greek']==9216","marks['price']==3*contractsRequired and marks['greek']==24*contractsRequired")
    exec(compile(src,'explicit eligible marks','exec'),dict(globals(),qualified=seen,contractsRequired=n))
assert plan==seen and n==384, 'explicit coverage incomplete'
