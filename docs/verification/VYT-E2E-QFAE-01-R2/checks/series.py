"""Independent controls for the advancing two-expiry synthetic book after marks.py."""
from collections import Counter
from datetime import datetime as date, timedelta, timezone
from decimal import Decimal as D
from pathlib import Path
import json, sys
import mpmath as mp

assert __debug__
mp.mp.dps=45
state=Path(sys.argv[1])/'state'
start=date.fromtimestamp(int((state/'origin').read_text())/1000,timezone.utc)
def read(path):
    return [json.loads(l,parse_float=D) for l in path.read_text().splitlines()]
chains=read(state/'arms.jsonl')
assert len(chains)==96
rates=Counter()
expiry=sorted({r['payload']['expiry'] for r in chains})
assert len(expiry)==2
def elapsed(exp,t):
    return mp.mpf((date.fromisoformat(exp)-t).total_seconds())/31536000
def close(x,y,tol):
    a,b=map(lambda v:mp.mpf(str(v)),[x,y])
    assert mp.isfinite(a) and mp.isfinite(b) and abs(a-b)<=tol*max(1,abs(b)),(a,b,tol)
premium={1282:'100.625',1538:'100.625',1794:'128',2050:'78',2306:'78',2562:'128',2818:'150',3074:'150'}
grid={key:(25000 if key not in (1794,2050,2306,2562) else 24950 if key<2306 else 25050,
            'CE' if key in [1282,1794,2306,2818] else 'PE') for key in premium}
indices=list(premium)
x=mp.mpf(25000)
def idx(second,key):
    stop=(second+1)*1000-1
    return stop-(stop-(3+indices.index(key)))%11
def phi(d):return mp.erfc(-d/mp.sqrt(2))/2
def price(token,T,s):
    k,cp=grid[token]
    z=1 if cp=='CE' else -1
    a=s*mp.sqrt(T)
    d=mp.log(x/k)/a-a/2
    return z*(x*phi(z*(d+a))-k*phi(z*d))
# At r=q=0 an unchanged price and strike imply a fixed total standard deviation.
# Solve once per strike and expiry. Each later IV is that deviation divided by sqrt(T).
total={}
for token,cash in premium.items():
    a,b=mp.mpf(0),mp.mpf(1)
    for _ in range(120):
        mid=(a+b)/2
        if price(token,1,mid)<mp.mpf(cash):a=mid
        else:b=mid
    total[token]=(a+b)/2

byday={}
parents={}
for e in expiry:
    requested=indices[:6] if e==expiry[0] else indices[6:]
    previous=None
    for n,doc in enumerate(sorted([z for z in chains if z['payload']['expiry']==e],key=lambda z:z['cutoffAt'])):
        t=start+timedelta(seconds=n)
        T=elapsed(e,t)
        assert date.fromisoformat(doc['cutoffAt'])==t and doc['eligibleForPointInTime']
        body=doc['payload']
        f,=body['futures']
        assert D(f['futuresInrPerUnit'])==D('100.25') and D(f['spotInrPerUnit'])==x
        assert D(f['basisInrPerUnit'])==D('-24899.75') and D(f['relativeBasis'])==D('-.99599')
        close(f['annualizedLogCarry'],mp.log(mp.mpf('100.25')/x)/elapsed(expiry[0],t),1e-12)
        assert f['theoreticalForwardInrPerUnit']==25000 and f['maturity']==expiry[0]
        assert body['quantityQuality']=='PROVIDER_RAW_MULTIPLIER_UNATTESTED'
        assert body['maxPain'] is None and body['grossExposures']==[]
        rates['basis']+=1
        amount=Counter()
        volume=Counter()
        attributed={a['contract']:a for a in body['attributions']}
        assert len(attributed)==len(body['attributions'])==(len(requested) if n else 0)
        contracts=set()
        for leg in body['legs']:
            k,side=D(leg['strikeInr']),leg['side']
            key,=[i for i in requested if grid[i]==(k,side)]
            assert key not in contracts
            contracts.add(key)
            cid=leg['contract']
            parents[e,n,key]=(doc['eventId'],cid,leg['input'])
            end=idx(n,key)
            oi=100*key+end
            amount[side]+=oi
            assert D(leg['rawOpenInterest'])==oi
            if n==0:
                assert leg['changes'] is None
                continue
            old=idx(n-1,key)
            delta=end-old
            before=100*key+old
            v=end%5000-old%5000
            diff=leg['changes']
            assert D(diff['rawOiChange'])==delta and diff['intervalMillis']==1000
            close(diff['oiChangePercent'],mp.mpf(delta)*100/before,1e-13)
            assert diff['priceOiDirection']=='PRICE_FLAT_OI_UP'
            assert diff['baseline']==parents[e,n-1,key][2] and int(diff['baseline']['offset'])==old
            rates['OI change']+=1
            if v<0:
                assert diff['volumeStatus']=='RESET_OR_REVISED' and diff['rawVolumeDelta'] is None
                rates['reset']+=1
            else:
                assert D(diff['rawVolumeDelta'])==v and diff['volumeStatus']=='OBSERVED_DIFFERENCE'
                volume[side]+=v
                rates['increment']+=1
            a=attributed[cid]
            assert a['baselineChainEventId']==previous['eventId'] and a['startingOption']==diff['baseline']
            assert a['startingKnowledgeCut']==previous['knowledgeCut'] and a['startingMarketCut']==previous['cutoffAt']
            assert a['origin']=='MARKET_CALIBRATED_BOTH_ENDPOINTS'
            oldT=T+mp.mpf(1)/31536000
            sigma=total[key]/mp.sqrt(oldT)
            new=total[key]/mp.sqrt(T)
            for endpoint,years,iv in [('baselineValuation',oldT,sigma),('currentValuation',T,new)]:
                point=a[endpoint]
                assert point['contract']==cid and point['input']['underlying']==25000
                assert point['input']['strike']==k and point['input']['call']==(side=='CE')
                assert point['input']['rate']==point['input']['yield']==0
                assert D(point['marketPremiumInrPerUnit'])==D(premium[key])
                close(point['volatility'],iv,1e-8)
                close(point['input']['time'],years,1e-14)
            change=a['change']
            assert a['observedPremiumChange']==0
            close(change['exactModelChange'],0,1e-8)
            close(a['marketResidual']+change['exactModelChange'],0,1e-12)
            close(change['frozenVolatilityChange'],price(key,T,sigma)-price(key,oldT,sigma),1e-8)
            c=change['components']
            assert all(c[f]==0 for f in ('delta','gamma','rho','yield','vanna','charm'))
            close(c['theta'],-mp.diff(lambda u:price(key,u,sigma),oldT)/31536000,1e-10)
            close(c['vega'],mp.diff(lambda u:price(key,oldT,u),sigma)*(new-sigma),1e-8)
            close(c['volga'],mp.diff(lambda u:price(key,oldT,u),sigma,2)*(new-sigma)**2/2,1e-10)
            close(c['selectedSecondOrder']+change['approximationResidual'],change['exactModelChange'],1e-12)
            rates['attribution']+=1
        assert contracts==set(requested)
        for side,column in [('CE','callRawOi'),('PE','putRawOi')]:
            assert D(body[column])==amount[side]
        close(body['observedOiPcr'],mp.mpf(amount['PE'])/amount['CE'],1e-13)
        if volume:
            close(body['comparableVolumePcr'],mp.mpf(volume['PE'])/volume['CE'],1e-13)
            rates['volume PCR']+=1
        else:assert body['comparableVolumePcr'] is None
        previous=doc
        byday[e,n]=doc
    assert n==47
assert rates['attribution']==rates['OI change']==rates['reset']+rates['increment']==376
print('chain checks',rates)

assert len(sys.argv)==2 or sys.argv[2:]==['contracts']
if sys.argv[2:]:
    file,=state.glob('*.v2-contract.jsonl')
    contracts=read(file)
    assert len(contracts)==len({r['eventId'] for r in contracts})==384
    docs={(r['chainEventId'],r['contractId']):r for r in contracts}
    assert len(docs)==384
    counts=Counter()
    worst=mp.mpf(0)
    for key in indices:
        prior=[]
        valuations=[]
        antecedents=set()
        e=expiry[int(key>=2818)]
        for n in range(48):
            parent=byday[e,n]
            chain,cid,obs=parents[e,n,key]
            row=docs.pop((chain,cid))
            assert row['eligibleForPointInTime'] and row['contract']['input']==obs
            assert row['marketCut']==parent['cutoffAt'] and row['knowledgeCut']==parent['knowledgeCut']
            assert row['calculationConfigHash']==parent['calculationConfigHash']
            info=row['ivHistory']
            assert info['policy']=={'lookbackSeconds':1800,'maxSamples':64,'minSamples':5}
            assert info['sampleCount']==n
            assert info['inputValuations']==valuations and info['valuationId'] not in valuations
            assert set(info['inputChainEvents'])==antecedents and len(info['inputChainEvents'])==n
            assert bool(info['evidenceId'])
            now=total[key]/mp.sqrt(elapsed(e,start+timedelta(seconds=n)))
            if n:
                assert info['firstValuationAt']==byday[e,0]['cutoffAt']
                assert info['lastValuationAt']==byday[e,n-1]['cutoffAt']
            if n<5:
                assert info['status']=='INSUFFICIENT_HISTORY' and info['rank'] is None and info['percentile'] is None
            else:
                assert info['status']=='AVAILABLE'
                rank=(now-min(prior))/(max(prior)-min(prior))
                assert rank>1 and info['rank']>1 and info['percentile']==1
                worst=max(worst,abs(rank-mp.mpf(str(info['rank']))))
                close(info['rank'],rank,1e-6)
            counts[info['status']]+=1
            prior.append(now)
            valuations.append(info['valuationId'])
            antecedents.add(chain)
    assert not docs and counts=={'AVAILABLE':344,'INSUFFICIENT_HISTORY':40}
    print('IV comparisons',counts,'max absolute rank error',float(worst))
