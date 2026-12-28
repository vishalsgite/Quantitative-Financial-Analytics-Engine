"""Independent transmission manifest, exact identity joins and numerical checks. No network."""
import base64
import struct
import math
import sys
from datetime import datetime as time
from pathlib import Path
from collections import Counter
import json
from decimal import Decimal as D
import mpmath as m

# Fixed BEFORE any results are read. These are the exchange-labelled disposable inputs only.
expected={257:(2,25000),513:(1,15),769:(1,100.25),1026:(3,100.25),1282:(2,100.25),
          1538:(2,100.25),1794:(1,128),2050:(1,78),2306:(1,78),2562:(1,128),2818:(1,150),3074:(1,150)}
derivatives={1282:(0,25000,'CE'),1538:(0,25000,'PE'),1794:(0,24950,'CE'),2050:(0,24950,'PE'),
             2306:(0,25050,'CE'),2562:(0,25050,'PE'),2818:(7,25000,'CE'),3074:(7,25000,'PE')}
dhan=[(11,25000,None),(12,15,None),(11,100.25,0),(31,100.5,5000000),(32,100.25,5000000),
      (21,None,0),(21,100.25,5000000),(21,101.25,5000000),(21,99,5100000),
      *[(31,p,5000000) for p in (100,102,98,103)]]
assert __debug__
root=Path(sys.argv[1])
def rows(key):
    path,=root.glob('*'+key+'.json')
    return json.loads(path.read_text(encoding="utf8"),parse_float=D)
def distinct(seq,key):
    a=list(seq)
    d={key(v):v for v in a}
    assert len(d)==len(a)
    return d

wire=distinct(rows('ticks.normalized'),lambda v:v['metadata']['eventId'])
journal=distinct((x['observation'] for x in rows('journal')),lambda y:y['source']['eventId'])
assert Counter(x['metadata']['instrumentToken'] for x in wire.values())==Counter({i:r[0] for i,r in expected.items()})
reject,=rows('disposition')
assert reject['reason']=='MISSING_REFERENCE' and wire[reject['eventId']]['metadata']['instrumentToken']==769
assert set(journal)==wire.keys()-{reject['eventId']}
identities={}
for event,item in journal.items():
    x=wire[event]
    body=item['body']
    token=x['metadata']['instrumentToken']
    source=item['source']
    assert item['instrument']['providerToken']==token and item['instrument']['provider']=='kite'
    assert x['metadata']['canonicalInstrumentId']==item['instrument']['canonicalId']==identities.setdefault(token,item['instrument']['canonicalId'])
    assert x['metadata']['sourceInstanceId']==source['instanceId'] and source['instanceId']
    for field in ('eventId','instrumentToken','traceId','producerEpochNanos','schemaVersion','eventType'):
        assert source[field]==x['metadata'][field]
    raw=x['payload']['wireObservation']
    fields=raw['fields']
    assert source['wire']=={**{k:v for k,v in raw.items() if k!='fields'},**fields}
    assert raw['protocol']=='KITE_V3' and raw['delivery']['provider']=='KITE'
    assert fields['packetLength']==(32 if token<769 else 184) and fields['divisorPowerOfTen']==2
    assert item['clocks']['lastTradeAt']==x['payload']['lastTradedTimestamp']
    price=D(str(expected[token][1]))
    day=tuple(fields[f] for f in ('dayOpen','dayHigh','dayLow','close','indexChangeRaw'))
    if token<769:
        assert day==(price-D('.5'),price+1,price-1,price-D('.25'),-77)
    else:
        assert day==((price,price+1,price-1,price,None) if token>1538 else (98,110,90,97,None))
        for side in ('bids','asks'):
            expected_side=[]
            for i in range(5):
                bid=side=='bids'
                first=price+(D('-.05') if bid else D('.05')) if token>1538 else (99 if bid else D('102.25'))
                level=first+i*(D('-.05') if bid else D('.05'))
                expected_side.append(dict(quantity=(50 if bid else 55)+i,price=level,orderCount=2))
            assert body['marketDepth'][side]==expected_side
    assert item['clocks']['upstreamReceivedAt']==x['payload']['systemIngressTimestamp']
    assert item['clocks']['upstreamPublishedAt']==x['metadata']['timestamp']
    assert item['clocks']['marketAt']==x['payload']['exchangeTimestamp']
    assert item['clocks']['source']=='EXCHANGE_WIRE' and item['quality']['eligible']
    assert body['lastPrice']==D(str(expected[token][1]))
    for k,v in body.items():
        if k!='kind':
            assert x['payload'].get(k)==v,(k,v)
    if token<769:
        assert all(body[k] is None for k in ('marketDepth','totalVolume','openInterest','lastTradedQuantity'))
    else:
        assert body['lastTradedQuantity']==5 and body['totalVolume']==1000000 and body['openInterest']==5000000
        assert body['totalBuyQuantity']==25 and body['totalSellQuantity']==23
        assert body['averagePrice']==(expected[token][1] if token>1538 else 99)
        assert body['oiDayHigh']==6000000 and body['oiDayLow']==4000000
assert len(set(identities.values()))==len(identities)==11
d=distinct(rows('dhan')+rows('wide'),lambda v:v['delivery'])
ordinary=[]
depth=[]
for raw in d.values():
    assert raw['analyticsEligible'] is False and raw['provider']=='DHAN'
    if raw['observations']:
        o,=raw['observations']
        a=o['fields']
        assert o['scope']['canonical']==raw['binding']['canonical'] and o['scope']['generation']==raw['sourceId']
        assert raw['receipt']==o['clocks']['receipt']
        sec=o['scope']['securityId']
        ordinary.append((sec,a.get('PRICE',{}).get('number'),a.get('OI',{}).get('number')))
        data=raw['data']
        packet=base64.b64decode(data['raw'],validate=True)
        code,length,segment,identity=struct.unpack_from('<BHBI',packet)
        assert identity==sec and length==len(packet)==data['length'] and data['code']==code
        assert o['clocks']['knownAt']==raw['receipt']
        if code==5:
            assert len(packet)==12 and struct.unpack_from('<I',packet,8)==(0,) and set(a)=={'OI'}
            assert o['clocks']['lastTrade'] is None
        else:
            assert code in (2,8)
            assert D(struct.unpack_from('<f',packet,8)[0])==a['PRICE']['number']
            seconds,=struct.unpack_from('<I',packet,12 if code==2 else 14)
            assert seconds==time.fromisoformat(o['clocks']['lastTrade']).timestamp()
        if code==8:
            assert length==162
            assert struct.unpack_from('<H',packet,12)==(5,)
            oi=0 if segment==1 else (5100000 if a['PRICE']['number']==99 else 5000000)
            close=D('97.25') if sec==31 else 0
            numbers=dict(LAST_QUANTITY=5,AVERAGE=99,VOLUME=1000000,SELL_TOTAL=23,BUY_TOTAL=25,
                         OI=oi,OI_HIGH=6000000,OI_LOW=4000000,OPEN=98,HIGH=110,LOW=90)
            for name,n in numbers.items():
                assert a[name]==dict(type='number',number=n)
            assert struct.unpack_from('<fIIIIIIffff',packet,18)==(99,1000000,23,25,oi,6000000,4000000,98,close,110,90)
            if close:
                assert a['DAY_CLOSE']['number']==close
            else:
                assert a['DAY_CLOSE']['type']=='missing' and 'number' not in a['DAY_CLOSE']
            for i in range(5):
                bid=4294967295 if (sec,i)==(21,4) else 11+i
                assert struct.unpack_from('<IIHHff',packet,62+20*i)==(bid,18+i,3,4,99-i,102+i)
                assert a['BIDS']['levels'][i]==dict(price=99-i,quantity=bid,orderCount=3)
                assert a['ASKS']['levels'][i]==dict(price=102+i,quantity=18+i,orderCount=4)
    elif raw['product'].startswith('DEPTH'):
        book=raw['data']
        depth.append((book['capacity'],book['side'],len(book['levels'])))
        for i,v in enumerate(book['levels']):
            assert v==dict(price=500-i if book['side']=='BID' else 501+i,rank=i+1,orders=i+7,quantity=i+1)
    else:
        assert raw['product']=='DISCONNECT'
assert len(d)==20 and Counter(ordinary)==Counter(dhan)
assert sorted(depth)==sorted((cap,side,n) for cap in (20,200) for side,n in [('BID',cap),('BID',2),('ASK',cap)])

m.mp.dps=50
cdf=lambda z: m.erfc(-z/m.sqrt(2))/2
chains=distinct(rows('v2-chain'),lambda v:v['eventId'])
contracts=distinct(rows('v2-contract'),lambda v:v['contractId'])
assert len(chains)==2 and len(contracts)==8
assert set(contracts)=={identities[t] for t in derivatives}
near=min(time.fromisoformat(c['payload']['expiry']) for c in chains.values())
checks=Counter()
err=[0.,0.,0.]
for event,c in chains.items():
    p=c['payload']
    assert c['eligibleForPointInTime'] and D(p['observedOiPcr'])==1
    exp=time.fromisoformat(p['expiry'])
    days=(exp-near).total_seconds()/86400
    assert p['estimatedSurface']['status']==('ESTIMATED' if days==0 else 'WITHHELD')
    legs=distinct(p['legs'],lambda v:v['contract'])
    assert legs.keys()=={identities[t] for t,v in derivatives.items() if days==v[0]}
    for cid,leg in legs.items():
        ct=contracts[cid]
        assert ct['contract']==leg and ct['chainEventId']==event and ct['eligibleForPointInTime']
        assert (ct['marketCut'],ct['knowledgeCut'],ct['formulaVersion'],ct['calculationConfigHash'])==(
            c['cutoffAt'],c['knowledgeCut'],c['formulaVersion'],c['calculationConfigHash'])
        token,=[k for k in derivatives if identities[k]==cid]
        inp=leg['input']
        matching=[x for x in journal.values() if x['source']['wire']['delivery']==inp['delivery']]
        obs,=matching
        assert inp['instrumentId']==cid==obs['instrument']['canonicalId'] and inp['provider']=='kite'
        assert inp['eventAt']==obs['clocks']['marketAt']==c['cutoffAt']
        assert (days,D(leg['strikeInr']),leg['side'])==derivatives[token]
        assert leg['lotSize']==65 and D(leg['tickSize'])==D('.05')
        assert (D(leg['rawOpenInterest']),D(leg['rawCumulativeVolume']))==(5000000,1000000)
        premium=D(str(expected[token][1]))
        assert D(leg['lastTradedInrPerUnit'])==premium
        bid,ask=(D(99),D('102.25')) if token<1794 else (premium-D('.05'),premium+D('.05'))
        b=leg['book']
        assert D(b['bidVisibleQuantity'])==260 and D(b['askVisibleQuantity'])==285
        assert D(b['bidInrPerUnit'])==bid and D(b['askInrPerUnit'])==ask
        assert abs(float(b['topImbalance'])+5/105)<1e-15 and abs(float(b['visibleImbalance'])+25/545)<1e-15
        assert abs(D(b['micropriceInrPerUnit'])-(ask*50+bid*55)/105)<D('.000051')
        quotes=distinct(leg['premiums'],lambda v:v['source'])
        assert set(quotes)=={'BID','MID','ASK'}
        K=m.mpf(leg['strikeInr'])
        sign=1 if leg['side']=='CE' else -1
        T=m.mpf((exp-time.fromisoformat(c['cutoffAt'])).total_seconds())/31536000
        def price(x,t,r,v):
            f=x*m.exp(r*t)
            a=v*m.sqrt(t)
            d1=m.log(f/K)/a+a/2
            return sign*m.exp(-r*t)*(f*cdf(sign*d1)-K*cdf(sign*(d1-a)))
        for side,mark in dict(BID=bid,MID=(bid+ask)/2,ASK=ask).items():
            q=quotes[side]
            assert D(q['observedInrPerUnit'])==mark and q['convergence']=='CONVERGED'
            sigma=m.mpf(str(q['impliedVolatilityDecimal']))
            x=m.mpf(25000)
            ref=m.mpf(str(mark))
            lo,hi=m.mpf('0.00001'),m.mpf(6)
            for _ in range(100):
                mid=(lo+hi)/2
                if price(x,T,0,mid)<ref: lo=mid
                else: hi=mid
            args=x,T,m.mpf(0),sigma
            diff=lambda *s:m.diff(price,args,s)
            target=dict(delta=diff(1,0,0,0),gamma=diff(2,0,0,0),theta=-diff(0,1,0,0),
                        vega=diff(0,0,0,1),rho=diff(0,0,1,0),vanna=diff(1,0,0,1),
                        volga=diff(0,0,0,2),charm=-diff(1,1,0,0))
            err[0]=max(err[0],float(abs(price(*args)-ref)))
            err[1]=max(err[1],float(abs(sigma-mid)))
            for key,v in target.items():
                err[2]=max(err[2],float(abs(v-m.mpf(str(q['rawGreeksPerUnit'][key])))/max(1,abs(v))))
            checks.update(quote=1,greeks=8)
print(dict(kite=len(wire),mapped=len(journal),dhan=len(d),chains=len(chains),contracts=len(contracts),**checks),
      'max price, IV, scaled Greeks errors',err)
assert err[0]<1e-6 and err[1]<1e-8 and err[2]<1e-8
