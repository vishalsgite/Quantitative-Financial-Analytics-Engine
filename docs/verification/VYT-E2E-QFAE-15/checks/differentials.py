"""Independent numerical complement to metrics.py on the synthetic four-cut test.
Use the R2 1e-8 IV and scaled derivative limits. Residual reprice absolute tolerance 1e-8.
"""
import json,sys,math,statistics
from pathlib import Path
from collections import Counter
import mpmath as mp
mp.mp.dps=45
assert __debug__
folder=Path(sys.argv[1])
cache={}
def black(p,target,iv):
    key=(tuple(sorted(p.items())),target,iv)
    if key in cache:return cache[key]
    assert p['model'] in ('BLACK_76','BLACK_SCHOLES_MERTON')
    s=1 if p['call'] else -1
    F,T,r,K=map(lambda k:mp.mpf(str(p[k])),('underlying','time','rate','strike'))
    def price(f,t,r,v):
        if p['model']=='BLACK_SCHOLES_MERTON':f*=mp.exp((r-mp.mpf(str(p['yield'])))*t)
        w=v*mp.sqrt(t)
        z=mp.log(f/K)/w
        cdf=lambda x:mp.erfc(-s*x/mp.sqrt(2))/2
        return s*mp.exp(-r*t)*(f*cdf(z+w/2)-K*cdf(z-w/2))
    args=F,T,r,mp.mpf(str(iv))
    sigma=mp.findroot(lambda x:price(F,T,r,x)-target,(.01,1),solver='bisect',tol=1e-30,maxsteps=120)
    result={'IV':sigma,'ERROR':price(*args)-target}
    for k,powers in zip(('DELTA','GAMMA','THETA','VEGA','RHO','VANNA','VOLGA','CHARM'),
            [(1,0,0,0),(2,0,0,0),(0,1,0,0),(0,0,0,1),(0,0,1,0),(1,0,0,1),(0,0,0,2),(1,1,0,0)],strict=True):
        result[k]=mp.diff(price,args,powers)*(-1 if powers[1] else 1)
    cache[key]=result
    return result

seen=Counter()
worst=Counter()
for f in folder.glob('v2-*.json'):
    d=json.loads(f.read_bytes())
    original=json.loads((folder/f.name[3:]).read_bytes())
    leaves={v['identity']:v['evidence'] for v in d['parent']['observations']}
    for row in d['values']:
        key=row['name']
        values=[leaves[x] for x in row['inputs']]
        if row['usage']=='MODEL_ESTIMATE':
            path=row['origin'].split('/')[1:]
            rec=d if path[0]=='parent' else original
            for k in path:rec=rec[int(k)] if k.isdigit() else rec[k]
            if path[0]=='parent':
                p=rec['evidence']['parameters']
                target=values[0]['fields']['PRICE']
                iv=rec['evidence']['inversion']['impliedVolatility']
                assert p['underlying']==values[-1]['fields']['PRICE']
            else:
                p=rec['input']
                target=values[0]['close']
                iv=rec['iv']['impliedVolatility']
                assert p['underlying']==values[-1]['close']
            val=black(p,target,iv)[key]
        elif key in ('RSI','ATR','EMA','JUMP','BIPOWER','CORRELATION'):
            c=[r['close'] for r in values]
            if key=='ATR':
                a=[max(v['high'],u['close'])-min(v['low'],u['close']) for u,v in zip(values,values[1:])]
                val=(2*sum(a[:3])/3+a[3])/3
            if key=='EMA':val=sum(c[:3])/12+c[3]/4+c[4]/2
            if key=='RSI':
                assert all(x<y for x,y in zip(c,c[1:]))
                val=100
            if key=='CORRELATION':val=statistics.correlation(c[:5],c[5:])
            if key in ('JUMP','BIPOWER'):
                a=[math.log(y/x) for x,y in zip([values[0]['open']]+c,c)]
                bv=math.pi*5/8*sum(abs(x*y) for x,y in zip(a,a[1:]))
                val=bv if key=='BIPOWER' else max(0,sum(x*x for x in a)-bv)
        else:continue
        delta=abs(float(val)-row['value'])/max(1,abs(float(val)))
        assert delta<(1e-8 if row['usage']=='MODEL_ESTIMATE' else 1e-12),(key,val,row['value'])
        worst[key]=max(delta,worst[key])
        seen[key]+=1
print('comparisons',seen.total(),'distinct inversions',len(cache))
for k in sorted(seen):print(k,seen[k],worst[k])
