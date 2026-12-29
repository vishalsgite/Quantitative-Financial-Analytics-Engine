"""Independent 60-digit close/OHLC and jump controls using raw one-minute input."""
from decimal import Decimal as D, getcontext
from pathlib import Path
import json, sys
getcontext().prec=60
def mean(xs):
    return sum(xs)/len(xs)
def sample(xs):
    return (sum(x*x for x in xs)-sum(xs)**2/len(xs))/(len(xs)-1)
def read(row):
    return json.loads(row,parse_int=D,parse_float=D)
def ln(x): return x.ln()
seen={}
def verify(key,a,b):
    diff=abs(a-b)
    relative=diff/abs(b) if abs(b)>D('1e-14') else D(0)
    assert diff<=D('3e-15')+D('3e-12')*abs(b),(key,a,b)
    n,m,r=seen.get(key,(0,0,0))
    seen[key]=(n+1,max(m,diff),max(r,relative))
root=Path(sys.argv[1])
for line in (root/'oracle.jsonl').read_text().splitlines():
    obj=read(line)
    w=obj['result']
    prices=[list(map(ln,(d[0]['open'],max(b['high'] for b in d),min(b['low'] for b in d),d[-1]['close'])))
            for d in obj['prices']]
    cc=[b[3]-a[3] for a,b in zip(prices,prices[1:])]
    jump=[b[0]-a[3] for a,b in zip(prices,prices[1:])]
    day=[c-o for o,h,l,c in prices[1:]]
    rs=[(h-o)*(h-c)+(l-o)*(l-c) for o,h,l,c in prices]
    n=D(len(day))
    k=D('0.34')*(n-1)/(D('2.34')*n-D('0.34'))
    var=dict(closeToClose=sample(cc),parkinson=mean([(h-l)**2 for o,h,l,c in prices])/(4*ln(D(2))),
             garmanKlass=mean([(h-l)**2/2-(2*ln(D(2))-1)*(c-o)**2 for o,h,l,c in prices]),
             rogersSatchell=mean(rs),yangZhang=sample(jump)+k*sample(day)+(1-k)*mean(rs[1:]))
    for key,v in var.items():
        for field,value in dict(variance=v,volatility=v.sqrt(),annualVariance=v*246,annualVolatility=(v*246).sqrt()).items():
            verify(key,w[key][field],value)
    rv=sum(r*r for r in cc)
    verify('realized',w['realizedVariance'],rv)
    verify('realized',w['realizedVolatility'],rv.sqrt())
    assert len(w['decomposition'])==len(cc)
    for o,d,c,s in zip(jump,day,cc,w['decomposition']):
        for field,value in dict(overnight=o,intraday=d,overnightSquare=o*o,intradaySquare=d*d,
                                cross=c*c-o*o-d*d,closeSquare=c*c).items():
            verify('overnight',s[field],value)
for key,(n,a,r) in seen.items(): print(key,n,'abs %.5g rel %.5g'%(a,r))
assert len(seen)==7 and seen['realized'][0]==132
first,duplicate,changed,withdrawn=[read((root/f'committed{i}.json').read_text()) for i in range(4)]
assert first==duplicate and first['digest']==changed['predecessor'] and withdrawn['predecessor']==changed['digest']
assert withdrawn['reconstruction'] is None and withdrawn['disposition']=='WITHDRAWN'
for obj in [first,changed]:
    result=obj['reconstruction']
    bars={b['id']:b for b in result['bars']}
    print(obj['disposition'],len(bars),sum(b['reason'] is None for b in bars.values()),len(result['windows']))
    assert len(bars)==480 and all(b['reason'] is None for b in bars.values())
    count=0
    for chain in result['chains']:
        assert chain['basis']==bars[chain['future']]['close']-bars[chain['spot']]['close']
        for leg in chain['options']:
            if leg['iv']['status']=='CONVERGED':
                count+=1
                assert abs(leg['inversionCheck']['price']-bars[leg['bar']]['close'])<=D('1e-7')
                assert len(leg['inversionCheck']['greeks'])>=8
    assert count>0
    print('converged',count)
assert first['reconstruction']['windows']!=changed['reconstruction']['windows']
