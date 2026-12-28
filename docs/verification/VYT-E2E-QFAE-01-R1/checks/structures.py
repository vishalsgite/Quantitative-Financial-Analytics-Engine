"""Independent signed-unit and dated reprice checks for the disconnected packaged command.
Run with a RequestFixture term input (back ATM 6), JAR and empty scratch directory.
"""
import base64
import copy
from datetime import datetime
import json
import math
from pathlib import Path
import statistics
import subprocess
import sys

source, jar, scratch = map(Path, sys.argv[1:])
scratch.mkdir()
req = json.loads(source.read_text())
legs = req['legs']
# First expiry order is C95 P95 C100 P100 C105 P105. Add one more synthetic wing.
ref = copy.deepcopy(req['references']['entries'][5])
raw = copy.deepcopy(req['inputs'][5])
option = copy.deepcopy(legs[4])
cid = '00000000-0000-4000-8000-000000000714'
ref['binding'].update(canonicalId=cid, providerToken=714, strike=110, symbol='C110')
raw['position'].update(key=cid, offset=14)
quote = json.loads(base64.b64decode(raw['envelope']))
quote['metadata'].update(eventId=cid, canonicalInstrumentId=cid, instrumentToken=714)
quote['payload'].update(instrumentToken=714, lastPrice=1)
quote['payload']['marketDepth']['bids'][0]['price'] = .95
quote['payload']['marketDepth']['asks'][0]['price'] = 1.05
raw['envelope'] = base64.b64encode(json.dumps(quote).encode()).decode()
option.update(contract=cid)
req['references']['entries'].append(ref)
req['inputs'].append(raw)
legs.append(option)
# Each tuple pairs an index into that fixed input with a signed lot count.
cases = dict(
    long_straddle=[(2,1),(3,1)], short_straddle=[(2,-1),(3,-1)],
    strangle=[(1,1),(4,1)], bull_call=[(0,1),(2,-1)], bear_put=[(5,1),(3,-1)],
    butterfly=[(0,1),(2,-2),(4,1)], iron_butterfly=[(1,1),(3,-1),(2,-1),(4,1)],
    iron_condor=[(1,1),(3,-1),(4,-1),(12,1)], calendar=[(2,-1),(8,1)],
    diagonal=[(2,-1),(10,1)], ratio=[(0,1),(4,-2)], synthetic=[(2,1),(3,-1)],
    box=[(0,1),(1,-1),(4,-1),(5,1)], risk_reversal=[(1,-1),(4,1)])
cdf = statistics.NormalDist().cdf
spot = 100
def expected(i):
    k = 110 if i == 12 else (95,100,105)[i % 6 // 2]
    s = 1 if i % 2 == 0 else -1
    paid = 1 if i == 12 else (5 if i < 6 else 6) + s * (spot-k) / 2
    # Independent bisection in total volatility with zero carry, ACT/365.
    def premium(x,v):
        d = math.log(x/k)/v+v/2
        return s*(x*cdf(s*d) - k*cdf(s*(d-v)))
    lo,hi = 0,4
    for _ in range(80):
        v = (lo+hi)/2
        if premium(spot,v) < paid:
            lo = v
        else:
            hi = v
    delta = s*cdf(s*(math.log(spot/k)/v + v/2))
    days = (datetime.fromisoformat(legs[i]['expiry'])-datetime.fromisoformat(req['market'])).total_seconds()/86400
    elapsed = 1 if days > 1 else 0
    shocked = premium(spot+1, v * math.sqrt(1-elapsed/days))
    return paid, delta, shocked

bounds = [0]*5
for name, pairs in cases.items():
    expected_values = [expected(i) for i,_ in pairs]
    paid, delta, terminal = (math.fsum(65*n*x[j] for (_,n),x in zip(pairs,expected_values)) for j in range(3))
    inp, out = scratch/(name+'.json'), scratch/(name+'-out.json')
    selected = [dict(legs[i], lots=n, shock=dict(legs[i]['shock'],elapsedYears=1/365)) for i,n in pairs]
    inp.write_text(json.dumps(dict(req,legs=selected)))
    subprocess.run(['java','-Xmx220m','-Dloader.main=com.qfae.ingestion.shadow.ResearchBatch','-cp',jar,
                    'org.springframework.boot.loader.launch.PropertiesLauncher',inp,out],check=True)
    report = json.loads(out.read_text())
    assert report['servingEligible'] is False and report['purpose']=='HYPOTHETICAL'
    h = report['hypothetical']
    assert [(p['contract'],p['signedUnits']) for p in h['repricings']] == [(legs[i]['contract'],65*n) for i,n in pairs]
    actual = (h['signedPremium'],h['initialGreeks']['delta'],h['shockedValue'],h['exactChange'],h['frozenDeltaNeutralChange'])
    oracle = (paid,delta,terminal,terminal-paid,terminal-paid-delta)
    for j,(x,y) in enumerate(zip(actual,oracle)):
        bounds[j] = max(bounds[j],abs(x-y))
        # Each input has 1e-9 price tolerance and at most 4 lots of 65 units.
        assert abs(x-y) < 3e-7,(name,j,x,y)
print('packaged signed leg sets',len(cases),'maximum absolute errors',bounds)
