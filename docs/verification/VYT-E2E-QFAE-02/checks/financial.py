"""Passive offline receipts. No network. Usage: financial.py REVIEW SQL_JSONL."""
from collections import Counter, defaultdict
from datetime import datetime as dt
from decimal import Decimal
from pathlib import Path
from statistics import median
import json, sys
import mpmath as m

assert __debug__
m.mp.dps = 55
review, export = map(Path,sys.argv[1:])
def parse(s):
    return json.loads(s,parse_float=Decimal,parse_int=Decimal)
def rows(name):
    f, = review.glob('*'+name+'.json')
    return parse(f.read_text(encoding='utf8'))
def unique(seq, key):
    d = {}
    for v in seq:
        k = key(v)
        assert k not in d
        d[k] = v
    return d
def num(d):
    return m.mpf(str(d))
def by_request(v):
    return v['marketCut'],v['knowledgeCut'],v['expiry']
admitted = unique(rows('cut-admit'),by_request)
assert Counter(map(by_request,rows('cut-certified'))) == {k:2 for k in admitted}
for c in rows('cut-certified'):
    assert c['prefix'] and dict(c,prefix=None)==admitted[by_request(c)]
    assert (dt.fromisoformat(c['deadline'])-dt.fromisoformat(c['marketCut'])).total_seconds()==25
life = defaultdict(list)
for row in rows('cut-lifecycle'):
    life[row['requestId']].append((row['stage'],row['disposition'],row['reason']))
assert len(life)==len(admitted)
for steps in life.values():
    assert len(steps)==3 and ('capture','DISPATCHED','CAPTURE_REQUESTED') in steps
    assert ('work','ACCEPTED','WAITING_FOR_SHARDS') in steps
    assert any(('work',s,'EVALUATED') in steps for s in ('UNAVAILABLE','PARTIAL','COMPLETE'))
chains, contracts = rows('v2-chain'), rows('v2-contract')
eid = lambda r:r['eventId']
sql = [parse(line) for line in export.read_text(encoding='utf-8-sig').splitlines() if line.strip()]
assert unique(sql,eid)==unique(chains+contracts,eid)
assert len(chains)==len(admitted)
legs = unique(contracts,lambda r:(r['chainEventId'],r['contractId']))
assert len(rows('ticks.normalized'))==17 and len(rows('journal'))==16
journal = unique([r['observation'] for r in rows('journal')],lambda r:r['id'])
ages, latencies, marks, modes = [], [], Counter(), Counter()
expiry = sorted(set(k[2] for k in admitted))
assert len(expiry)==2
errors = defaultdict(list)
def check(label,a,b,tolerance):
    e = abs(num(a)-num(b))
    scale = max(1,abs(b))
    errors[label].append((float(e),float(e/scale)))
    assert e/scale < tolerance,(label,a,b,e)
for c in chains:
    market = c['cutoffAt']
    e = c['carryEvidence']['pricing']['expiry']
    request = admitted.pop((market,c['knowledgeCut'],e))
    t0 = dt.fromisoformat(market)
    assert market==c['knowledgeCut']==c['eventAt'] and t0.timestamp()%2==0
    calc = dt.fromisoformat(c['calculatedAt'])
    assert t0<=calc<=dt.fromisoformat(request['deadline'])
    latencies.append((calc-t0).total_seconds())
    for member in c['expectedContracts']:
        doc = legs.pop((eid(c),member))
        assert by_request(doc)==by_request(request)
        assert doc['eligibleForPointInTime']==c['eligibleForPointInTime']
    if not c['eligibleForPointInTime']:
        assert c['reasons'] and (c['payload'] is None or c['payload']['coverage']['observed']<len(c['expectedContracts']))
        continue
    body = c['payload']
    assert body['coverage']['sourcePrefixVerified'] and len(body['legs'])==(6 if e==expiry[0] else 2)
    fixed = e==expiry[0]
    mode = 'BLACK_76' if fixed else 'BLACK_SCHOLES_MERTON'
    modes[mode]+=1
    T = num((dt.fromisoformat(e)-t0).total_seconds())/31536000
    # Independently interpolate by multiplying discount factors to fractional powers.
    w=(T*365-1)/29
    assert 0<w<1
    df=(1+num('.041')/365)**(w-1)*(1+num('.061')*30/365)**(-w)
    div=num('1.013')**((w-1)/365)*num('1.016')**(-w*30/365)
    r,q=-m.log(df)/T,-m.log(div)/T
    S=num(journal[body['spotContext']['observationId']]['body']['lastPrice'])
    assert S==25000
    F=S*div/df
    pairs={}
    for leg in body['legs']:
        raw=journal[leg['input']['observationId']]
        assert raw['instrument']['canonicalId']==leg['contract']
        assert dt.fromisoformat(raw['clocks']['knownAt'])<=t0
        ages.append((calc-dt.fromisoformat(raw['clocks']['marketAt'])).total_seconds())
        assert ages[-1]-latencies[-1]<=2.000001
        k=num(raw['instrument']['strike'])
        sign=1 if raw['instrument']['side']=='CE' else -1
        a=leg['pricing']
        assert a['model']==mode and a['coordinate']==('FORWARD' if fixed else 'SPOT')
        assert a['selectionReason']==('CARRY_DERIVED_FORWARD' if fixed else 'AUTO_BSM_NO_FORWARD')
        check('rate',a['rate'],r,1e-14)
        check('dividend',a['dividend'],q,1e-14)
        check('forward',a['forward'],F,1e-14)
        check('equivalence',a['comparison']['bsmInr'],a['comparison']['equivalentBlack76Inr'],1e-10)
        depth=raw['body']['marketDepth']
        bid=max(num(b['price']) for b in depth['bids'] if b['quantity']>0)
        ask=min(num(b['price']) for b in depth['asks'] if b['quantity']>0)
        pairs[raw['id']]=k,sign,bid,ask
        values=unique(leg['premiums'],lambda p:p['source'])
        assert set(values)=={'BID','ASK','MID'}
        def price(x,t,rate,vol):
            # Closed truncated lognormal moments, using the independently derived carry.
            a=x*m.exp(-rate*t if fixed else -q*t)
            b=k*m.exp(-rate*t)
            width=vol*m.sqrt(t)
            z=m.log(a/b)/width
            phi=lambda v:m.erfc(-sign*v/m.sqrt(2))/2
            return sign*(a*phi(z+width/2)-b*phi(z-width/2))
        x=F if fixed else S
        for name,premium in [('BID',bid),('ASK',ask),('MID',(bid+ask)/2)]:
            v=values[name]
            assert num(v['observedInrPerUnit'])==premium and v['convergence']=='CONVERGED'
            sigma=num(v['impliedVolatilityDecimal'])
            lo,hi=m.mpf(0),m.mpf(6)
            for _ in range(110):
                mid=(lo+hi)/2
                if price(x,T,r,mid)<premium: lo=mid
                else: hi=mid
            check('IV',sigma,mid,1e-8)
            args=x,T,r,sigma
            model=price(*args)
            errors['price'].append((float(abs(model-premium)),float(abs(model-premium)/max(1,premium))))
            assert abs(model-premium)<1e-6
            diff=lambda *orders:m.diff(price,args,orders)
            ref=dict(delta=diff(1,0,0,0),gamma=diff(2,0,0,0),theta=-diff(0,1,0,0),vega=diff(0,0,0,1),
                     rho=diff(0,0,1,0),vanna=diff(1,0,0,1),volga=diff(0,0,0,2),charm=-diff(1,1,0,0))
            for greek,expected in ref.items():
                check('greek',v['rawGreeksPerUnit'][greek],expected,1e-8)
            check('uncertainty',v['halfTickVolatilityUncertainty'],num('.025')/ref['vega'],1e-11)
            marks[name]+=1
    centers=[]
    for band in body['parity']:
        k,c,cb,ca=pairs[band['callSource']]
        strike,p,pb,pa=pairs[band['putSource']]
        assert k==strike and c==1 and p==-1
        lower=k+(cb-pa)/df
        upper=k+(ca-pb)/df
        centers.append((lower+upper)/2)
        for key,val in [('lower',lower),('upper',upper),('midpoint',centers[-1])]:
            check('band',band[key],val,1e-14)
    assert len(centers)==(3 if fixed else 1)
    if fixed:
        med=median(centers)
        check('median',body['parityEstimate']['median'],med,1e-14)
        check('MAD',body['parityEstimate']['medianAbsoluteDeviation'],median([abs(n-med) for n in centers]),1e-10)
    else:
        assert body.get('parityEstimate') is None
assert not legs and not admitted and modes=={'BLACK_76':1,'BLACK_SCHOLES_MERTON':1}
assert marks=={'BID':8,'ASK':8,'MID':8}
print('SQL=Kafka',len(sql),'chains',len(chains),'contracts',len(contracts),modes,marks)
print('seconds market-to-calculated',min(latencies),max(latencies),'option-to-calculated',min(ages),max(ages))
for label,observations in errors.items():
    print(label,len(observations),'max absolute, scaled:',*[max(v) for v in zip(*observations)])
