"""Independent repricing of committed conditional scenario portfolios. No QFAE classes imported."""
import json,sys,collections
from pathlib import Path
from math import exp,expm1,sqrt
from scipy.stats import poisson
import QuantLib as ql

root=Path(sys.argv[1])
result=json.loads((root/'research'/'committed0.json').read_text())['reconstruction']
cut=result['research']['cuts'][0]
book=result['portfolio']
paths={x['name']:x for x in book['request']['scenarios']}
inputs={o['bar']:o['input'] for o in cut['observations']}
grid=collections.defaultdict(list)
today=ql.Date(1,2,2025)
ql.Settings.instance().evaluationDate=today
def check(test,a,b,limit):
    error=abs(a-b)
    assert error<=limit,(test,a,b,error)
    grid[test].append(error)

def independent(family,s,k,t,r,q,vol,call):
    f=s*exp((r-q)*t)
    d=exp(-r*t)
    flag=ql.Option.Call if call else ql.Option.Put
    if family=='MERTON':
        mean=.5*t
        step=-.08+.14**2/2
        return sum(poisson.pmf(n,mean)*ql.blackFormula(flag,k,f*exp(n*step-mean*expm1(step)),
                       sqrt(vol**2*t+n*.14**2),d) for n in range(24))
    assert family=='HESTON'
    # Rescale the variance clock to a single year. Allows sub-day times in a date-based library.
    flat=ql.YieldTermStructureHandle(ql.FlatForward(today,0,ql.Actual365Fixed()))
    process=ql.HestonProcess(flat,flat,ql.QuoteHandle(ql.SimpleQuote(100)),vol**2*t,1.7*t,.05*t,.42*t,-.6)
    option=ql.VanillaOption(ql.PlainVanillaPayoff(flag,k*100/f),ql.EuropeanExercise(today+365))
    option.setPricingEngine(ql.AnalyticHestonEngine(ql.HestonModel(process),1e-10,5000))
    return d*f/100*option.NPV()

for scenario in cut['packages']:
    base,=[item for item in book['results'] if item['strategy']==scenario['strategy'] and item['at']==cut['at']]
    positions={m['leg']['order']['id']:m for m in base['positions']}
    for case in scenario['stresses']:
        name=case['name']
        family=case['model']
        p=paths.get(name)
        if p:
            ref=base['stress']['scenarios'][list(paths).index(name)]
            start=ref['beforeFees']
            moves={v['order']:v for v in ref['moves']}
        else:
            start=base['ledger']['beforeFees']
            moves={}
        total=start
        assert case['beforeFees'] is not None
        for leg in case['activeOptions']:
            key=leg['order']
            position=positions[key]
            order=position['leg']['order']
            move=moves.get(key)
            i=inputs[position['bar']]
            s=move['coordinate'] if move else i['underlying']
            t=move['remaining'] if move else i['time']
            r=i['rate']+(p['rate'] if p else 0)
            q=i['yield']+(p['dividend'] if p else 0)
            assert not p or not p['twists']
            vol=.2+(move['volatility']-position['sigma'] if move else 0)
            def value(x):
                return independent(family,x,i['strike'],t,r,q,vol,i['call'])
            point=value(s)
            h=.5
            up,down=value(s+h),value(s-h)
            check(family+' mark',leg['modelPrice'],point,2e-4)
            check(family+' delta',leg['delta'],(up-down)/(2*h),2e-5)
            check(family+' gamma',leg['gamma'],(up-2*point+down)/h**2,5e-6)
            qty=order['quantity']*(1 if order['unit']=='UNITS' else order['lot'])
            assert qty==position['leg']['units']
            pnl=qty*(point-order['entry'])
            total+=pnl-(move['pnl'] if move else position['openPnl'])
        check(family+' total INR',case['beforeFees'],total,.1)
        if name=='first' and scenario['strategy']=='calendar':
            assert len(case['activeOptions'])==1
        if name=='terminal':
            assert not case['activeOptions'] and total==case['beforeFees']
for k,v in sorted(grid.items()):print(k,len(v),format(max(v),'.10g'))
print('overlay comparisons',sum(map(len,grid.values())))
