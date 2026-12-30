"""Expand only the isolated 11-token synthetic control, retaining both configured expiries."""
from pathlib import Path
from copy import deepcopy
from uuid import uuid5,NAMESPACE_URL
import sys,json
def expand(src,out,wings):
    assert 1<=wings<=15
    out.mkdir()
    cfg=json.loads((src/'fixture.json').read_bytes())
    entries=cfg['references']['entries']
    ticks='marketdata.ticks.normalized.json'
    quotes=json.loads((src/ticks).read_bytes())
    templates={x['metadata']['instrumentToken']:x for x in quotes}
    expiries=sorted(set(x['expiresAt'] for x in entries if x['expiresAt']))
    assert len(expiries)==2
    unique={(r['expiresAt'],r['binding']['strike'],r['binding']['side']) for r in entries}
    spot=next(r for r in entries if r['binding']['canonicalId']==cfg['autoCuts'][0]['underlying'])
    terms=sorted({x[1] for x in unique if x[1]})
    centre=terms[len(terms)//2]
    grid=min(b-a for a,b in zip(terms,terms[1:]))
    token=max(templates)
    def add(expiry,k,side):
        nonlocal token
        if (expiry,k,side) in unique:return
        source=next(x for x in entries if x['binding']['side']==side and
                    x['binding']['product']==('FUTURE' if not side else 'OPTION') and
                    (not side or x['binding']['strike']==centre))
        y=deepcopy(source)
        b=y['binding']
        symbol='QUAL-'+str(len(entries))
        uid=str(uuid5(NAMESPACE_URL,symbol+'|'+expiry))
        raw=deepcopy(templates[b['providerToken']])
        token+=256
        b.update(symbol=symbol,canonicalId=uid,providerToken=token,expiry=expiry[:10],strike=k)
        y['expiresAt']=expiry
        entries.append(y)
        raw['metadata'].update(instrumentToken=token,canonicalInstrumentId=uid)
        raw['payload'].update(instrumentToken=token)
        quotes.append(raw)
    add(expiries[-1],None,None)
    for expiry in expiries:
        for i in range(-wings,wings+1):
            for right in ('CE','PE'):add(expiry,centre+grid*i,right)
    assert len(entries)==4+4*(2*wings+1)
    # The negative control deliberately copies ATM marks onto wing strikes.
    if '--unaligned' not in sys.argv:
        from math import log,exp,sqrt
        from statistics import NormalDist
        from datetime import datetime
        byToken={x['binding']['providerToken']:x for x in entries}
        for raw in quotes:
            e=byToken.get(raw['metadata']['instrumentToken'])
            if not e or e['binding']['product']=='SPOT':continue
            if e['binding']['product']=='FUTURE':
                if '--unaligned-future' not in sys.argv:
                    p=raw['payload']
                    p.update(lastPrice=centre,averagePrice=centre)
                    p['wireObservation']['fields'].update(dayOpen=centre,dayLow=centre-1,dayHigh=centre+1,close=centre)
                    for side,direction in [('asks',1),('bids',-1)]:
                        for level,row in enumerate(p['marketDepth'][side],1):
                            row['price']=round(centre+direction*level*e['binding']['tickSize'],2)
                continue
            b=e['binding']
            x=centre
            k=b['strike']
            sign=1 if b['side']=='CE' else -1
            t=(datetime.fromisoformat(e['expiresAt'])-datetime.fromisoformat(e['effectiveFrom'])).total_seconds()/31536000
            vol=.18*sqrt(t)
            f=x*exp(.04*t)
            z=log(f/k)/vol+vol/2
            cdf=NormalDist().cdf
            value=sign*exp(-.06*t)*(f*cdf(sign*z)-k*cdf(sign*(z-vol)))
            align=lambda n:round(round(n/b['tickSize'])*b['tickSize'],2)
            price=align(value)
            p=raw['payload']
            p.update(lastPrice=price,averagePrice=price)
            p['wireObservation']['fields'].update(dayOpen=price,dayLow=price-1,dayHigh=price+1,close=price)
            for side,direction in [('asks',1),('bids',-1)]:
                for level,row in enumerate(p['marketDepth'][side],1):
                    row['price']=align(price+direction*level*b['tickSize'])
    for name,doc in [('fixture.json',cfg),(ticks,quotes)]:
        (out/name).write_text(json.dumps(doc,separators=(',',':')))
    print('configured',len(entries),len(expiries),spot['binding']['symbol'])
if __name__=='__main__':expand(Path(sys.argv[1]),Path(sys.argv[2]),int(sys.argv[3]))
