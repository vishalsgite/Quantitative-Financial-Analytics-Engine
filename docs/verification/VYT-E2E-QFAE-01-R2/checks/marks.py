"""Independent mathematical readback of eligible mixed cuts. Run after the SQL and committed ledgers match."""
from collections import Counter
from datetime import datetime,timezone,timedelta
from decimal import Decimal as D
import json,sys,math
from pathlib import Path
import mpmath as m

assert __debug__
m.mp.dps=45
work,fixture=map(Path,sys.argv[1:])
start=datetime.fromtimestamp(int((work/'state/origin').read_text())/1000,timezone.utc)
manifest=json.loads((fixture/'fixture.json').read_text())
slots=[257,513,1026,1282,1538,1794,2050,2306,2562,2818,3074]
options={1282:(25000,'CE','100.25'),1538:(25000,'PE','100.25'),1794:(24950,'CE','128'),2050:(24950,'PE','78'),
         2306:(25050,'CE','78'),2562:(25050,'PE','128'),2818:(25000,'CE','150'),3074:(25000,'PE','150')}
contracts={e['binding']['canonicalId']:e['binding']['providerToken'] for e in manifest['references']['entries']}
expiry=sorted(datetime.fromisoformat(p['shard']['expiresAt']) for p in manifest['placements'])
assert len(expiry)==2 and expiry[1]-expiry[0]==timedelta(days=7)
expected={(start+timedelta(seconds=n),e) for n in range(48) for e in expiry}
seen=set()
marks=Counter()
worst=[0.,0.,0.]
delays=[]
normal=lambda z:m.erfc(-z/m.sqrt(2))/2
for line in (work/'state/arms.jsonl').read_text().splitlines():
    row=json.loads(line,parse_float=D)
    market=datetime.fromisoformat(row['cutoffAt'])
    available=datetime.fromisoformat(row['knowledgeCut'])
    calc=datetime.fromisoformat(row['calculatedAt'])
    assert market<=available<=calc<=market+timedelta(seconds=58)
    delays.append((calc-market).total_seconds())
    body=row['payload']
    e=datetime.fromisoformat(body['expiry'])
    assert (market,e) in expected
    expected.remove((market,e))
    assert row['eventId'] not in seen and row['eligibleForPointInTime'] and row['authority']=='SHADOW'
    seen.add(row['eventId'])
    assert body['coverage']['sourcePrefixVerified']
    needed={k for k in options if (e==expiry[1])==(k>=2818)}
    amounts=Counter()
    for leg in body['legs']:
        token=contracts[leg['contract']]
        needed.remove(token)
        strike,right,premium=options[token]
        assert (D(leg['strikeInr']),leg['side'],D(leg['lastTradedInrPerUnit']))==(strike,right,D(premium))
        assert leg['lotSize']==65 and D(leg['tickSize'])==D('.05')
        end=1000*(int((market-start).total_seconds())+1)
        last=max(range(slots.index(token),end,11))
        assert leg['input']['delivery']['frame']==last*4096+token and datetime.fromisoformat(leg['input']['eventAt'])==market
        amount=token*100+last
        assert D(leg['rawOpenInterest'])==amount and D(leg['rawCumulativeVolume'])==1000000+last%5000
        amounts[right]+=amount
        book=leg['book']
        bid,ask=(D(99),D('102.25')) if token<1794 else (D(premium)-D('.05'),D(premium)+D('.05'))
        assert (D(book['bidInrPerUnit']),D(book['askInrPerUnit']))==(bid,ask)
        b=50+last%53
        assert (D(book['bidVisibleQuantity']),D(book['askVisibleQuantity']))==(210+b,285)
        assert abs(D(book['micropriceInrPerUnit'])-(ask*b+bid*55)/(55+b))<D('.000051')
        assert abs(float(book['topImbalance'])-(b-55)/(b+55))<1e-15
        quotes={p['source']:p for p in leg['premiums']}
        assert len(quotes)==len(leg['premiums'])==3
        T=m.mpf((e-market).total_seconds())/31536000
        sign=1 if right=='CE' else -1
        def price(x,t,r,v):
            a=v*m.sqrt(t)
            d=(m.log(x/strike)+r*t)/a-a/2
            return sign*(x*normal(sign*(d+a))-strike*m.exp(-r*t)*normal(sign*d))
        for name,val in dict(BID=bid,MID=(bid+ask)/2,ASK=ask).items():
            q=quotes[name]
            assert D(q['observedInrPerUnit'])==val and q['convergence']=='CONVERGED'
            sigma=m.mpf(str(q['impliedVolatilityDecimal']))
            cash=m.mpf(str(val))
            lo,hi=m.mpf('0.00001'),m.mpf(6)
            x=m.mpf(25000)
            for _ in range(100):
                mid=(lo+hi)/2
                if price(x,T,0,mid)<cash:lo=mid
                else:hi=mid
            args=(x,T,m.mpf(0),sigma)
            diff=lambda *s:m.diff(price,args,s)
            reference=dict(delta=diff(1,0,0,0),gamma=diff(2,0,0,0),theta=-diff(0,1,0,0),
                           vega=diff(0,0,0,1),rho=diff(0,0,1,0),vanna=diff(1,0,0,1),
                           volga=diff(0,0,0,2),charm=-diff(1,1,0,0))
            worst[0]=max(worst[0],float(abs(price(*args)-cash)))
            worst[1]=max(worst[1],float(abs(sigma-mid)))
            for k,f in reference.items():
                actual=m.mpf(str(q['rawGreeksPerUnit'][k]))
                assert m.isfinite(actual) and m.isfinite(f)
                worst[2]=max(worst[2],float(abs(actual-f)/max(1,abs(f))))
            marks.update(price=1,IV=1,greek=8)
    assert not needed
    if body['observedOiPcr'] is not None:
        assert abs(D(body['observedOiPcr'])-D(amounts['PE'])/amounts['CE'])<D('1e-10')
    else:marks.update(unavailablePCR=1)
assert not expected and marks['price']==1152 and marks['greek']==9216
print('checks',marks,'errors',worst,'market to calculated seconds',min(delays),max(delays))
assert worst[0]<1e-6 and worst[1]<1e-8 and worst[2]<1e-8
