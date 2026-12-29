"""Additional out-of-sample synthetic checks. No access to broker or market observations."""
import sys,json
import numpy as np
from scipy import stats
from pathlib import Path
from decimal import Decimal as D

root=Path(sys.argv[1])
def outputs(key):
    observations={}
    for line in (root/(key+'.log')).read_text().splitlines():
        f,g,s,a,b=line.split()
        sign=int(s.removeprefix('package'))
        observations[int(f),int(g),sign]=(D(a.split('=')[1]),D(b.split('=')[1]))
    assert len(observations)==12
    return observations

old=outputs('before')
current=outputs('converted')
for (f,g,sign),(marked,shock) in old.items():
    artificial=sign*65*D(g-f)*(D(25000)/f-1)
    assert abs(artificial-shock)<D('1e-8') and marked==0
    actual=current[f,g,sign]
    assert actual[0]==marked and abs(actual[1])<D('1e-8')
print('Conversion old and new, both signs, decimal parity',len(old))
data=json.loads((root/'reference.json').read_text())
for i,p in enumerate(data['density']['points'][1:-1],1):
    l,c,r=data['density']['points'][i-1:i+2]
    xx=np.array([o['strike'] for o in (l,c,r)])
    # Exact second derivative of the interpolating quadratic after a central tick shock.
    weights=np.linalg.solve(np.vander(xx-xx[1],increasing=True).T,[0,0,2])
    error=abs(weights[1]*.05*np.exp(.04))
    assert abs(p['directTickSensitivity']-error)<1e-12
print('Observed-grid one-tick sensitivity',len(data['density']['points'])-2)
rng=np.random.default_rng(7113)
for shape,a in zip([-.2,0,.18,.4],data['tails'],strict=True):
    # New independent validation population. Log-loss observations, never used for fitting.
    held=stats.genpareto.rvs(shape,scale=.00085,size=100000,random_state=rng)
    count=(held>a['quantile']).sum()
    ci=stats.binomtest(count,len(held)).proportion_ci(method='wilson')
    print('GPD independent draws',shape,'empirical exceedance',count/len(held),
          'conditional Wilson',round(ci.low,5),round(ci.high,5),
          'ES difference',round(held[held>a['quantile']].mean()-a['es'],7))
for family in ['ANALYTIC','HESTON','MERTON']:
    residuals=[abs(x['residual']) for _,model,x in data['checks'] if family==model]
    print('generator fine',family,max(residuals[3::4]))

# Recompute study scores and expose support by tenor, moneyness, source and regime.
from collections import Counter,defaultdict
from math import exp,log
report=json.loads((root/'research/committed0.json').read_text())['reconstruction']['research']
cut=report['cuts'][0]
print('Same-cut groups',dict(Counter(row['group'] for row in cut['observations'])))
print('Expiry populations',dict(Counter(row['expiry'] for row in cut['observations'])))
print('Spread in ticks',dict(Counter(round((r['ask']-r['bid'])/r['tick'],4) for r in cut['observations'])))
records=defaultdict(list)
for row in cut['observations']:
    i=row['input']
    f=i['underlying']*exp((i['rate']-i['yield'])*i['time']) if i['model']!='BLACK_76' else i['underlying']
    k=log(i['strike']/f)
    delta=(f-i['strike'])*(1 if i['call'] else -1)
    label='AT_FORWARD' if abs(delta)<=row['tick'] else 'ITM' if delta>0 else 'OTM'
    assert label==row['group'].split('/')[0]
    for c in row['estimates']:
        if c['price'] is not None:
            records[c['model']].append((c['price']-row['close'],row['tick'],
                                       row['bid']<=c['price']<=row['ask'],k,i['time']))
for score in cut['comparison']:
    r,t,inside,k,time=np.array(records[score['model']]).T
    assert score['valued']==len(r) and score['paired']==len(inside)
    np.testing.assert_allclose([score['mae'],score['rmse'],score['meanTicks'],score['within']],
                               [np.abs(r).mean(),np.linalg.norm(r)/np.sqrt(len(r)),np.abs(r/t).mean(),inside.mean()],
                               rtol=1e-13,atol=1e-13)
    if score['model']=='HESTON':
        print('Heston log-strike limits',min(k),max(k))
        for tenor in sorted(set(time)):
            for test in [k<0,k>=0]:
                subset=r[(time==tenor)&test]
                print('Heston T, low/high strike, n, MAE',tenor,'below' if np.all(k[test]<0) else 'above',
                      len(subset),np.mean(np.abs(subset)))
print('Model score panels verified',len(records))
