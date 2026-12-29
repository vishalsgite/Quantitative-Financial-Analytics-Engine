"""Price-only differentiation, independent repricing and private committed readback. Python 3 + mpmath 1.3."""
from pathlib import Path
import json,sys,math,hashlib
from collections import defaultdict
import mpmath as m
m.mp.dps=55
root=Path(sys.argv[1])
def read(file):
    return json.loads((root/file).read_bytes(),parse_float=m.mpf)
errors=defaultdict(list)
def check(key,value,target,tol=3e-10):
    e=abs(value-target)
    assert e<=tol*(1+abs(target)),(key,value,target,e)
    errors[key].append((float(e),float(e/abs(target)) if abs(target)>1e-9 else 0.0))
def price(i,vol):
    x,t,r,k=i['underlying'],i['time'],i['rate'],i['strike']
    fixed=i['model']=='BLACK_76'
    f=x if fixed else x*m.exp((r-i['yield'])*t)
    s=1 if i['call'] else -1
    d=vol*m.sqrt(t)
    z=m.log(f/k)/d-d/2
    return m.exp(-r*t)*s*(f*m.ncdf(s*(z+d))-k*m.ncdf(s*z))
def differentiate(i,v,powers):
    return m.diff(lambda x,u,j,r:price(dict(i,underlying=x,time=i['time']-j,rate=r),u),
                  (i['underlying'],v,0,i['rate']),powers)
orders=dict(delta=(1,0,0,0),gamma=(2,0,0,0),vega=(0,1,0,0),theta=(0,0,1,0),
            rho=(0,0,0,1),vanna=(1,1,0,0),volga=(0,2,0,0),charm=(1,0,1,0),
            speed=(3,0,0,0),color=(2,0,1,0),zomma=(2,1,0,0),ultima=(0,3,0,0),veta=(0,1,1,0))
for case in read('greeks.json'):
    i,v,end,w=[case[k] for k in ['input','vol','end','volEnd']]
    a=case['attribution']
    p=price(i,v)
    check('price',case['mark']['price'],p)
    changes=end['underlying']-i['underlying'],w-v,i['time']-end['time'],end['rate']-i['rate']
    approx=0
    for name,order in orders.items():
        ref=differentiate(i,v,order)
        check(name,{**case['mark']['greeks'],**case['high']}[name],ref)
        approx+=ref*math.prod(s**j/math.factorial(j) for s,j in zip(changes,order))
        if name=='delta' and case['high']['elasticity'] is not None:
            # Check the exact ratio separately from conditioning of the two tail terms.
            check('ratio identity',case['high']['elasticity'],case['mark']['greeks']['delta']*i['underlying']/case['mark']['price'],5e-16)
            tail=min(abs(case['mark']['d1']),abs(case['mark']['d2']))>4
            check('elasticity',case['high']['elasticity'],ref*i['underlying']/p,2e-9 if tail else 3e-10)
    check('Taylor',a['approximation'],approx,2e-8)
    check('residual',a['taylorResidual'],price(end,w)-p-approx,2e-8)
    check('observed',a['marketResidual'],.1)
def profile(r):
    def portfolio(x):
        return sum(n*price(dict(underlying=x,time=m.mpf('.25'),model='BLACK_76',strike=k,call=True,rate=m.mpf('.02')),m.mpf('.18'))
                   for k,n in [(82,1),(100,-1),(124,1)])
    return m.diff(portfolio,r*100,2)*(r*100)**2/100
roots=read('roots.json')['roots']
assert len(roots)==2
for row,guess in zip(roots,[(.8,1),(1,1.25)]):
    check('root',row['ratio'],m.findroot(profile,guess),1e-10)
    check('root residual',row['residual'],profile(row['ratio']),1e-9)
surface=read('transport.json')
t0=surface['curve']['data']['years']
for mode,row in surface['moves'].items():
    i=row['input']
    k=m.log(i['strike']/i['underlying'])
    v=m.mpf('.20')
    if mode not in ('FIXED_IV','STICKY_STRIKE'):
        raw=surface['curve']['svi' if mode.startswith('SVI_') else 'ssvi']['parameters']
        def mark(z):
            d=z-raw['m']
            return m.sqrt((raw['a']+raw['b']*(raw['rho']*d+m.sqrt(d*d+raw['sigma']**2)))/t0)
        def d1(k,t,v):
            return -k/(v*m.sqrt(t))+v*m.sqrt(t)/2
        if mode=='STICKY_FORWARD_DELTA':
            k=m.findroot(lambda z:d1(z,t0,mark(z))-d1(k,i['time'],mark(z)+m.mpf('.005')),k)
        v=mark(k)
    v+=m.mpf('.005')
    check('transport',row['volatility'],v)
    check('smile price',row['value']['price'],price(i,v))
for index in [0,2]:
    result=read('committed%d.json'%index)
    assert hashlib.sha256((root/(result['digest']+'.json')).read_bytes()).hexdigest()==result['digest']
    doc=result['reconstruction']
    lookup={item['bar']:item for chain in doc['chains'] for item in chain['options']}
    weights=[]
    for cut in doc['exposure']['cuts']:
        if cut['status']!='QUALIFIED':
            assert not cut['scenarios'] and not cut['absoluteBounds']
            continue
        signed=0
        gamma=defaultdict(int)
        for pos,h in zip(cut['positions'],cut['scenarios'][1]['adjustments'],strict=True):
            leg=lookup[pos['bar']]
            i,v=leg['input'],leg['iv']['impliedVolatility']
            x=i['underlying']
            qty=pos['rawOi']*65
            check('units',pos['units'],qty)
            q=qty*(1 if i['call'] else -1)
            g=differentiate(i,v,orders['gamma'])
            signed+=q*g
            gamma[i['strike']]+=abs(q)*g
            check('hedge notional',pos['gammaHedgeNotionalOnePct'],abs(q)*differentiate(i,v,orders['gamma'])*x*x/100)
            after=dict(i,underlying=x*m.mpf('1.001'),time=i['time']-m.mpf(30)/31536000)
            w=v+m.mpf('.002')
            check('reprice',h['exactPortfolioMove'],q*(price(after,w)-price(i,v)),5e-7)
            check('hedge delta',h['exactChange'],q*(differentiate(i,v,orders['delta'])-differentiate(after,w,orders['delta'])),2e-9)
            check('residual hedge',h['higherResidual'],h['exactChange']-h['gamma']-h['vanna']-h['charm'])
        check('signed gamma',cut['scenarios'][1]['signed']['GAMMA'],signed)
        total=sum(gamma.values())
        check('centroid',cut['distribution']['GAMMA']['centroid'],sum(k*g for k,g in gamma.items())/total)
        check('hhi',cut['distribution']['GAMMA']['hhi'],sum((g/total)**2 for g in gamma.values()))
        if cut['migration']['status']=='MATCHED':
            movement=cut['migration']['movement']['GAMMA']
            check('gamma velocity',movement['velocity'],(total-weights[-1])/60)
            if len(weights)>1:
                check('gamma acceleration',movement['acceleration'],(total-2*weights[-1]+weights[-2])/3600)
            check('gamma decomposition',sum(cut['migration']['gammaDrivers'].values()),total-weights[-1])
        else:
            weights=[]
        weights.append(total)
assert (root/'committed0.json').read_bytes()==(root/'committed1.json').read_bytes()
assert read('committed3.json')['disposition']=='WITHDRAWN'
for k,values in errors.items():
    print('%s %d %.6g %.6g'%(k,len(values),*map(max,zip(*values))))
print('total',sum(map(len,errors.values())))
