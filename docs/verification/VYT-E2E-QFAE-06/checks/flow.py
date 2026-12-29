"""Independent calculation from retained, hash-bound captures and private committed outputs."""
from decimal import Decimal as D, getcontext
from pathlib import Path
from collections import defaultdict
from datetime import datetime
import sys, json, hashlib
getcontext().prec=55
root=Path(sys.argv[1])
def load(path):
    return json.loads(path.read_bytes(),parse_float=D,parse_int=D)
def dt(s):
    return datetime.fromisoformat(s.replace('Z','+00:00'))
def elapsed(b,a):
    return D(str((dt(b)-dt(a)).total_seconds()))
checks=defaultdict(list)
def check(n,actual,expected):
    assert actual is not None,(n,expected)
    err=abs(actual-expected)
    assert err<=D('2e-10')+D('2e-12')*abs(expected),(n,actual,expected)
    checks[n].append((err,err/abs(expected) if abs(expected)>D('1e-10') else 0))
def maps(row,key):
    return {x['price']:x['units'] for x in row[key]}
def mid(r):
    return (max(maps(r,'bids'))+min(maps(r,'asks')))/2
def spread(r):
    return min(maps(r,'asks'))-max(maps(r,'bids'))
def ofi(x,y,i):
    b,a,c,d=x['bids'][i],x['asks'][i],y['bids'][i],y['asks'][i]
    return ((c['price']>=b['price'])*c['units']-(c['price']<=b['price'])*b['units']
            -(d['price']<=a['price'])*d['units']+(d['price']>=a['price'])*a['units'])
def original_lane(rows):
    return {r['source']['nativeId']:r for r in rows}
answers=[]
for index in (0,2):
    record=load(root/f'committed{index}.json')
    path=root/(record['digest']+'.json')
    assert hashlib.sha256(path.read_bytes()).hexdigest()==record['digest']
    job=load(path)
    assert job['view']=='SYNTHETIC_REPLAY'
    lanes=original_lane(job['tape']['lanes'])
    report=record['reconstruction']['liquidity']
    answers.append(report)
    assert len(lanes)==len(report['series'])==6
    lookup={}
    for series in report['series']:
        uid=series['source']['nativeId']
        lane=lanes[uid]
        rows=lane['synthetic']
        assert series['status']=='SYNTHETIC_QUALIFICATION'
        assert len(series['points'])==len(rows)==9
        last=[]
        for i,(row,point) in enumerate(zip(rows,series['points'])):
            lookup[uid,row['id']]=row
            native=point['views'][-1]
            assert native['viewDepth']==native['nativeDepth']==lane['depth']
            check(76,native['snapshot']['spreadBps'],10000*spread(row)/mid(row))
            check(77,point['extra']['ask']['fullSweepCost'],100*(min(maps(row,'asks'))-mid(row)))
            if not i:continue
            old=rows[i-1]
            f=point['flow']
            vector=[ofi(old,row,k) for k in range(int(lane['depth']))]
            last.append(vector[0])
            check(69,f['best'],vector[0])
            check(69,f['rolling'],sum(last[-5:]))
            check(69,f['segmentSum'],sum(last))
            check(70,f['weighted'],sum(y/(k+1) for k,y in enumerate(vector)))
            for x,y in zip(f['multi']['byRank'],vector,strict=True):check(70,x,y)
            for side in ('asks','bids'):
                a,b=maps(old,side),maps(row,side)
                changes=[b.get(k,0)-a.get(k,0) for k in set(a)|set(b)]
                check(71,f[side]['removed'],-sum(min(0,x) for x in changes))
                check(72,f[side]['added'],sum(max(0,x) for x in changes))
            check(76,f['spreadChange'],spread(row)-spread(old))
            check(74,point['intensity']['quotes'],D(min(i,5))/elapsed(row['at'],rows[max(i-5,0)]['at']))
        depths=[sum(maps(r,'bids').values()) for r in rows]
        start=next(i for i in range(1,len(rows)) if depths[i]<depths[i-1]*D('.55'))
        for field,threshold in [('halfSeconds',D('.5')),('refillSeconds',D('.9'))]:
            ix=next(i for i in range(start+1,len(rows)) if depths[i]-depths[start]>=threshold*(depths[0]-depths[start]))
            check(73,series['points'][ix]['recovery'][field],elapsed(rows[ix]['at'],rows[start]['at']))
            assert series['points'][ix-1]['recovery'][field] is None
        result=series['trades']
        trades=lane['prints']
        check(75,result['tradesPerSecond'],D(len(trades))/elapsed(lane['close'],lane['open']))
        check(79,result['intradayAmihud'],abs(trades[-1]['price']/trades[0]['price']-1)/sum(t['price']*t['units'] for t in trades))
        x,y=[],[]
        for i,(trade,seen) in enumerate(zip(trades,result['classified'],strict=True)):
            sign=trade['aggressor']
            x.append(sign*trade['units'])
            y.append(mid(rows[i+1])-mid(rows[i]))
            check(80,seen['sign'],sign)
            check(81,seen['cumulative'],sum(x))
            check(81,seen['rolling'],sum(x[-5:]))
            check(77,seen['effectiveSpread'],2*sign*(trade['price']-mid(rows[i])))
            check(77,seen['evaluationOnly']['signedImpact'],sign*y[-1])
            check(77,seen['evaluationOnly']['realizedSpread'],seen['effectiveSpread']-2*sign*y[-1])
        check(81,result['exactCvd'],sum(x))
        # Solve the normal equations using determinants, including an intercept.
        n=len(x)
        beta=(n*sum(a*b for a,b in zip(x,y))-sum(x)*sum(y))/(n*sum(a*a for a in x)-sum(x)**2)
        check(78,result['fit']['lambda'],beta)
        check(78,result['fit']['intercept'],(sum(y)-beta*sum(x))/n)
    assert len(report['comparisons'])==135
    for pair in report['comparisons']:
        a=lookup[pair['a'],pair['first']]
        b=lookup[pair['b'],pair['second']]
        check(82,pair['spreadBps'],10000*(spread(a)/mid(a)-spread(b)/mid(b)))
assert answers[0]['series'][0]!=answers[1]['series'][0]
assert answers[0]['series'][1:]==answers[1]['series'][1:]
assert (root/'committed0.json').read_bytes()==(root/'committed1.json').read_bytes()
assert load(root/'committed3.json')['reconstruction'] is None
for key in range(69,83):
    v=checks[key]
    print('%03d %d %.6g %.6g'%(key,len(v),max(x[0] for x in v),max(x[1] for x in v)))
