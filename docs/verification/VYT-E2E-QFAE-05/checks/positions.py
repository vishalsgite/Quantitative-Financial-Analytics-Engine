"""Rebuild from the committed cut's original file. Standard library, Decimal, brute force and Lagrange weights."""
from datetime import datetime
from decimal import Decimal as D, getcontext
from pathlib import Path
from statistics import mean, median, stdev
from collections import defaultdict
import json, sys, hashlib
getcontext().prec=54
def decode(s): return json.loads(s,parse_float=D,parse_int=D)
def read(p): return decode(p.read_bytes())
root=Path(sys.argv[1])
observed=defaultdict(lambda:[0,0,0])
def check(n,x,y):
    if x is None or y is None:
        assert x is y,(n,x,y)
        return
    err=abs(x-y)
    rel=err/abs(y) if abs(y)>D('1e-10') else 0
    assert err<=D('2e-10')+D('2e-12')*abs(y),(n,x,y,err)
    k,a,r=observed[n]
    observed[n]=[k+1,max(a,err),max(r,rel)]
def instant(s): return datetime.fromisoformat(s.replace('Z','+00:00'))
def dt(a,b): return D(str((instant(a)-instant(b)).total_seconds()))
def curvature(xs,ts):
    # Second derivative of the quadratic interpolant. No production velocity stages.
    return sum(2*value/((ts[i]-ts[(i+1)%3])*(ts[i]-ts[(i+2)%3])) for i,value in enumerate(xs))
def ratio(a,b): return a/b if b else None
def anomaly(report,current,old):
    if len(old)<2:
        assert report['mean'] is None
        return
    med=median(old)
    mad=median([abs(x-med) for x in old])
    for key,value in dict(mean=mean(old),sampleSd=stdev(old),median=med,mad=mad,
                          percentile=(sum(x<current for x in old)+D('.5')*old.count(current))/len(old),
                          z=ratio(current-mean(old),stdev(old)),robustZ=ratio(D('0.6744897501960817')*(current-med),mad)).items():
        check(65,report[key],value)

quad={(1,1):(54,'LONG_BUILDUP_PROXY'),(-1,1):(55,'SHORT_BUILDUP_PROXY'),
      (-1,-1):(56,'LONG_UNWINDING_PROXY'),(1,-1):(57,'SHORT_COVERING_PROXY')}
def movement(move,price,prev,oi,base,elapsed):
    x=price-prev
    y=oi-base
    if x and y:
        key,label=quad[(1 if x>0 else -1,1 if y>0 else -1)]
        assert move['classification']==label
        check(key,move['points'],x)
        check(key,move['logReturn'],(price/prev).ln())
        check(key,move['percent'],100*x/prev)
    else: assert 'FLAT' in move['classification']
    check(58,move['unitsChange'],y)
    check(58,move['unitsPerSecond'],y/elapsed)
    check(58,move['oiPercent'],ratio(100*y,base))

random=list(map(decode,Path(sys.argv[2]).read_text().splitlines()))
signals=[]
for row in random:
    b=row['mark']
    t=dt(b['cut'],random[0]['mark']['cut'])
    value=b['rawOi']*50
    check(58,row['units'],value)
    if signals:
        ti,price,initial=signals[-1]
        movement(row['movement'],b['price'],price,value,initial,t-ti)
    anomaly(row['oiStats'],value,[s[2] for s in signals[-12:]])
    signals.append((t,b['price'],value))
    if len(signals)>=3: check(59,row['acceleration'],curvature([s[2] for s in signals[-3:]],[s[0] for s in signals[-3:]]))
assert len(signals)==200
for step in (0,2):
    result=read(root/f'committed{step}.json')
    raw=(root/(result['digest']+'.json')).read_bytes()
    assert hashlib.sha256(raw).hexdigest()==result['digest']
    source=decode(raw)
    expiries={e['binding']['canonicalId']:e['expiresAt'] for e in source['references']['entries']}
    grid=defaultdict(dict)
    for s in source['slices']:
        pin=s['pin']
        b=pin['contract']
        identity=b['canonicalId']
        end=pin['closing']
        if expiries[identity] and dt(expiries[identity],end)<=0:continue
        bars=[b for page in s['pages'] for b in page['response']['page']['items']]
        assert len(bars)==5 and all(page['response']['resolvedSnapshotId']==s['snapshot'] for page in s['pages'])
        last=bars[-1]
        factor=b.get('lotSize') or 1
        grid[end][identity]=(b,last['close'],last.get('openInterest',D(0))*factor,sum(r['volume'] for r in bars)*factor)
    past=defaultdict(list)
    curves=defaultdict(list)
    roll=[]
    shifts=[]
    fv=defaultdict(list)
    cuts=result['reconstruction']['positioning']['cuts']
    assert len(cuts)==len(grid)==4
    for c in cuts:
        date=c['at']
        t=dt(date,cuts[0]['at'])
        slots=grid[date]
        spot,= [row[1] for row in slots.values() if row[0]['product']=='SPOT']
        assert len(c['instruments'])==len(slots)-1
        by_expiry=defaultdict(dict)
        futures={}
        for item in c['instruments']:
            key=item['mark']['contract']['canonicalId']
            binding,price,oi,volume=slots[key]
            expiry=expiries[key]
            check(58,item['units'],oi)
            check(64,item['mark']['interval'],volume)
            check(64,item['activity']['turnover'],ratio(volume,oi))
            anomaly(item['oiStats'],oi,[r[2] for r in past[key]])
            if past[key]:
                before,prior,total=past[key][-1]
                movement(item['movement'],price,prior,oi,total,t-before)
                check(64,item['activity']['netShare'],(oi-total)/volume)
                check(64,item['activity']['absoluteShare'],abs(oi-total)/volume)
            else: assert item['movement']['classification']=='NO_PREDECESSOR'
            past[key].append((t,price,oi))
            if len(past[key])>=3:
                check(59,item['acceleration'],curvature([v[2] for v in past[key][-3:]],[v[0] for v in past[key][-3:]]))
            if binding['product']=='OPTION':
                by_expiry[expiry][binding['strike'],binding['side']]=(oi,volume)
            else: futures[expiry]=(price,oi,volume)
        totals=[]
        for chain in c['chains']:
            exp=chain['expiry']
            g=by_expiry[exp]
            strikes=sorted(set(k for k,side in g))
            atm=min(strikes,key=lambda k:(abs(k-spot),k))
            assert chain['atm']==atm and len(g)==len(strikes)*2
            oi=lambda k,side:g[k,side][0]
            total=lambda side:sum(oi(k,side) for k in strikes)
            totals.append(total('CE')+total('PE'))
            ratio_oi=total('PE')/total('CE')
            history=curves[exp]
            for side,label in [('CE','call'),('PE','put')]:
                w=[oi(k,side)/total(side) for k in strikes]
                centre=sum(k*q for k,q in zip(strikes,w))
                view=chain[label]
                check(60,view['centroid'],centre)
                check(60,view['dispersion'],sum(q*(k-centre)**2 for k,q in zip(strikes,w)).sqrt())
                check(60,view['hhi'],sum(q*q for q in w))
                check(60,view['topShare'],sum(sorted(w)[-2:]))
                if history:
                    old=history[-1][3]
                    # Quantile coupling of normalized strike masses, independent of integrated CDF implementation.
                    a=[old[k,side][0]/sum(old[x,side][0] for x in strikes) for k in strikes]
                    b=w[:]
                    cost=0
                    for i,x in enumerate(strikes):
                        for j,y in enumerate(strikes):
                            q=min(a[i],b[j])
                            cost+=q*abs(x-y)
                            a[i]-=q
                            b[j]-=q
                    check(60,view['transportPoints'],cost)
            pain=chain['pain']
            brute={x:sum(max(0,x-k)*oi(k,'CE')+max(0,k-x)*oi(k,'PE') for k in strikes) for x in strikes}
            support=[k for k in strikes if brute[k]==min(brute.values())]
            assert support==pain['distribution']['minimum']['tiedStrikes']
            for candidate in pain['distribution']['candidates']:
                check(63,candidate['total'],brute[candidate['strike']])
            middle=(support[0]+support[-1])/2
            check(63,pain['spotDistance'],middle-spot)
            check(63,pain['forwardDistance'],middle-futures[exp][0])
            p=chain['pcr']
            check(62,p['oi'],ratio_oi)
            check(62,p['interval'],sum(g[k,'PE'][1] for k in strikes)/sum(g[k,'CE'][1] for k in strikes))
            if history:
                before,prior,old_mid,old=history[-1]
                check(62,p['velocity'],(ratio_oi-prior)/(t-before))
                check(63,pain['velocity'],(middle-old_mid)/(t-before))
                for sign,key in [(1,'additions'),(-1,'reductions')]:
                    size=lambda s:sum(max(0,sign*(g[k,s][0]-old[k,s][0])) for k in strikes)
                    check(62,p[key],ratio(size('PE'),size('CE')))
            history.append((t,ratio_oi,middle,g))
            if len(history)>=3:check(62,p['acceleration'],curvature([x[1] for x in history[-3:]],[x[0] for x in history[-3:]]))
        weights=[n/sum(totals) for n in totals]
        for i,point in enumerate(c['expiryFlow']['weights']):
            check(61,point['fraction'],weights[i])
            matched=shifts and len(shifts[-1])==len(weights)
            check(61,point['shift'],weights[i]-shifts[-1][i] if matched else None)
        shifts.append(weights)
        strip=c['futures']
        assert list(sorted(futures))==strip['expected']
        for mark in strip['maturities']:
            exp=mark['maturity']
            f=futures[exp][0]
            T=dt(exp,date)/31536000
            basis=f-spot
            check(66,mark['basis'],basis)
            check(66,mark['continuousCarry'],(f/spot).ln()/T)
            check(66,mark['residual'],f-spot*(D('.047')*T).exp())
            check(66,mark['simpleAnnualizedPercent'],100*basis/(spot*T))
            fv[exp].append((t,basis))
            if len(fv[exp])>=3:check(66,mark['acceleration'],curvature([x[1] for x in fv[exp][-3:]],[x[0] for x in fv[exp][-3:]]))
        if len(futures)>1:
            a,b=[futures[k] for k in sorted(futures)]
            share=b[1]/(a[1]+b[1])
            check(67,strip['nextOfNearNext']['deferredFraction'],share)
            check(67,strip['allDeferred']['deferredFraction'],share)
            check(67,strip['volumeDeferred']['deferredFraction'],b[2]/(a[2]+b[2]))
            check(66,strip['spreads'][0]['difference'],b[0]-a[0])
            if roll:check(67,strip['nextOfNearNext']['change'],share-roll[-1])
            roll.append(share)
        else: assert strip['allDeferred'] is None
for key in range(54,68):
    n,a,r=observed[key]
    assert n>0
    print('%03d %d %.6g %.6g'%(key,n,a,r))
