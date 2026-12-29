"""Independent rational exercise maps, decimal ranks and 55-digit CDF differentiation.
Run with a directory containing StrategyProbe and StudyProbe exports.
"""
import sys, json, math, collections
from fractions import Fraction as Q
from decimal import Decimal as D
from pathlib import Path
import mpmath as mp
mp.mp.dps=55
root=Path(sys.argv[1])
data=json.loads((root/'strategy.json').read_text(),parse_float=D)
stats=collections.defaultdict(list)

def compare(name,actual,expected,absolute=0,relative=0):
    if not (absolute or relative):
        assert actual==expected,(name,actual,expected)
        stats[name].append(0)
    else:
        a,e=float(actual),float(expected)
        assert math.isfinite(a) and abs(a-e)<=absolute+relative*abs(e),(name,a,e,abs(a-e))
        stats[name].append(abs(a-e))

# Right and base-unit recipe specified independently of the Java expansion.
recipes={
 'CALL':'C+', 'PUT':'P+', 'FUTURE':'F+', 'BULL_CALL':'C+C-', 'BEAR_PUT':'P-P+',
 'STRADDLE':'C+P+', 'STRANGLE':'P+C+', 'GUTS':'C+P+', 'STRIP':'C+P2','STRAP':'C2P+',
 'CALL_BUTTERFLY':'C+CxC+','PUT_BUTTERFLY':'P+PxP+','IRON_BUTTERFLY':'P+P-C-C+',
 'CALL_CONDOR':'C+C-C-C+', 'PUT_CONDOR':'P+P-P-P+', 'IRON_CONDOR':'P+P-C-C+',
 'CALL_CALENDAR':'C-C+', 'PUT_CALENDAR':'P-P+', 'DOUBLE_CALENDAR':'P-P+C-C+',
 'CALL_DIAGONAL':'C-C+','PUT_DIAGONAL':'P-P+','DOUBLE_DIAGONAL':'P-P+C-C+',
 'CALL_RATIO':'C+Cx','PUT_RATIO':'PxP+','SYNTHETIC_FORWARD':'C+P-',
 'SYNTHETIC_CALL':'F+P+', 'SYNTHETIC_PUT':'F-C+', 'CONVERSION':'F+P+C-', 'COLLAR':'F+P+C-',
 'BOX':'C+P-C-P+', 'RISK_REVERSAL':'P-C+', 'PROTECTIVE_PUT':'F+P+', 'PROTECTIVE_CALL':'F-C+'
}
def expiry(row,level):
    o=row['order']; b=row['terms']; size=o['quantity']*(1 if o['unit']=='UNDERLYING_UNITS' else o['lot'])
    if b['product']=='FUTURE': paid=level
    else: paid=max(0,(level-Q(b['strike']))*(1 if b['side']=='CE' else -1))
    return size*(paid-Q(o['entry']))

def payoffs():
    seen=collections.Counter()
    for case in data['catalogue']:
        t,legs,answer=case['type'],case['legs'],case['result']
        if t!='CUSTOM':
            sign=[-1,1][seen[t]]
            recipe=recipes[t]
            assert len(recipe)==2*len(legs)
            for i,row in enumerate(legs):
                term=row['terms']
                assert recipe[i*2]==('F' if term['product']=='FUTURE' else term['side'][0])
                compare('template',row['units'],sign*65*{'+':1,'-':-1,'2':2,'x':-2}[recipe[i*2+1]])
            seen[t]+=1
        if len({a['expiry'] for a in legs})>1:
            assert answer['beforeFees'] is None and answer['status']=='PATH_REQUIRED'
            continue
        diagram=answer['beforeFees']
        def pnl(x): return sum(expiry(a,x) for a in legs)
        knots={Q(0)}|{Q(l['terms']['strike']) for l in legs if l['terms']['strike'] is not None}
        assert knots=={Q(seg['left']) for seg in diagram['pieces']}
        for seg in diagram['pieces']:
            lo=Q(seg['left']); hi=Q(seg['right']) if seg['right'] is not None else lo+10**6
            middle=(lo+hi)/2
            compare('slope',Q(seg['slope']),2*(pnl(middle+Q(1,4))-pnl(middle-Q(1,4))))
            for x in (lo,middle,hi):
                compare('payoff',Q(seg['intercept'])+x*Q(seg['slope']),pnl(x))
            if pnl(lo)*pnl(hi)<0:
                assert any(lo<=Q(r['from'])<=hi for r in diagram['breakevens'])
        for r in diagram['breakevens']:
            if r['denominator'] is None:
                compare('flat',pnl(Q(r['from'])+Q(1,8)),0)
            else:
                exact=Q(r['numerator'])/Q(r['denominator'])
                compare('rational root',pnl(exact),0)
                compare('decimal root',r['from'],exact,1e-24,1e-15)
        for name,sign in [('maximumProfit',1),('maximumLoss',-1)]:
            if sign*(pnl(max(knots)+1)-pnl(max(knots)))>0:
                assert diagram[name]['state']=='UNBOUNDED'
            else: compare('finite bound',Q(diagram[name]['amount']),max([0]+[sign*pnl(x) for x in knots]))
    assert set(seen)==set(recipes) and set(seen.values())=={2}
    print('named',len(recipes),'directions',sum(seen.values()),'random',len(data['catalogue'])-sum(seen.values()))

def ranks():
    for n,p,d in data['tails']:
        m=Q(p)*n
        k=math.ceil(m)
        # Sum arithmetic progression of ordered unit losses with fractional last observation.
        loss=n//3-k+1
        es=Q(k-1)*(Q(n//3)-Q(k-2,2))+(m-k+1)*loss
        compare('rank',d['rank'],k)
        compare('VaR',d['historicalVar'],loss)
        compare('ES',d['expectedShortfall'],es/m,2e-12,1e-15)

def decimal(x): return mp.mpf(str(x))
def european(i,x,v,time,rate):
    k=decimal(i['strike']); direction=1 if i['call'] else -1
    f=x if i['model']=='BLACK_76' else x*mp.exp((rate-decimal(i['yield']))*time)
    w=v*mp.sqrt(time)
    left=mp.log(f/k)/w-w/2
    return direction*mp.exp(-rate*time)*(f*mp.ncdf(direction*(left+w))-k*mp.ncdf(direction*left))

orders={'DELTA':(1,0,0,0),'GAMMA':(2,0,0,0),'VEGA':(0,1,0,0),'THETA':(0,0,1,0),'RHO':(0,0,0,1),
        'VANNA':(1,1,0,0),'VOLGA':(0,2,0,0),'CHARM':(1,0,1,0),'SPEED':(3,0,0,0),
        'COLOR':(2,0,1,0),'ZOMMA':(2,1,0,0),'ULTIMA':(0,3,0,0),'VETA':(0,1,1,0)}

def financial(name,chains):
    opt={o['bar']:o['input'] for c in data[chains] for o in c['options']}
    marks=dict(data['marks'])
    lookup={}
    for cut in data[name]['results']:
        assert cut['status']=='MARKED'
        rows=cut['positions']
        by_axis=collections.defaultdict(list)
        ledger=cut['ledger']
        compare('entry charges',ledger['incurred'],11*len(rows))
        for row in rows:
            l=row['leg']
            compare('multiplier',l['units'],l['order']['quantity']*l['terms']['lotSize'])
            compare('entry cash',row['openPnl'],(marks[row['bar']]-l['order']['entry'])*l['units'])
            if row['bar'] not in opt: continue
            i=opt[row['bar']]
            x,v,t,r=map(decimal,(i['underlying'],row['sigma'],i['time'],i['rate']))
            model=european(i,x,v,t,r)
            compare('calibrated model',row['model'],model,3e-10)
            by_axis[row['greeks']['axis']].append((i,l['units'],x,v,t,r))
            if row['bar'] not in lookup:
                def f(dx,dv,dt,dr): return european(i,x+dx,v+dv,t-dt,r+dr)
                lookup[row['bar']]={a:mp.diff(f,(0,0,0,0),order) for a,order in orders.items()}
            for a,b in lookup[row['bar']].items():
                compare('leg Greeks',row['greeks']['raw'][a],b,1e-8,2e-10)
        for axis in cut['exposure']['coordinates']:
            if axis['coordinate'] not in by_axis: continue
            for a in orders:
                contributions=[row['leg']['units']*(lookup[row['bar']][a] if row['bar'] in opt else int(a=='DELTA'))
                  for row in rows if row['greeks']['axis']==axis['coordinate']]
                compare('net Greeks',axis['net'][a],sum(contributions),5e-6,2e-10)
                compare('gross Greeks',axis['gross'][a],sum(map(abs,contributions)),5e-6,2e-10)
            if cut['strategy']=='straddle' and cut['at']==data[name]['results'][0]['at']:
                def portfolio(dx,dv,dt,dr):
                    return sum(q*european(inst,price+dx,vol+dv,time-dt,rate+dr)
                              for inst,q,price,vol,time,rate in by_axis[axis['coordinate']])
                for a,order in orders.items():
                    compare('portfolio differentiation',axis['net'][a],mp.diff(portfolio,(0,0,0,0),order),5e-6,2e-10)
        if cut['strategy']=='straddle':
            hedge=cut['hedges'][0]
            for j in range(2): compare('fractional hedge',hedge['fractionalLots'][j],-1,1e-10)
            for alt in hedge['alternatives']:
                for j,risk in enumerate(['DELTA','GAMMA']):
                    compare('hedge residual',alt['remaining'][j],
                            sum((1+lot)*65*lookup[row['bar']][risk] for lot,row in zip(alt['lots'],rows)),1e-8)
        mapping=cut['exposure']['parallelSpot']
        for metric,key,power in [('DELTA','delta',1),('GAMMA','gamma',2),('SPEED','speed',3),
                                 ('VANNA','vanna',1),('ZOMMA','zomma',2)]:
            mapped=0
            from datetime import datetime
            for row in rows:
                l=row['leg']
                years=(datetime.fromisoformat(l['expiry'])-datetime.fromisoformat(cut['at'])).total_seconds()/31536000
                instrument=l['terms']['product']
                dx=mp.exp(decimal('.047')*years) if name=='fixed' or instrument=='FUTURE' else 1
                raw=lookup[row['bar']][metric] if instrument=='OPTION' else int(metric=='DELTA')
                mapped+=l['units']*raw*dx**power
            compare('mapped Greeks',mapping[key],mapped,5e-7,2e-10)
        if cut['strategy']=='box':
            legs=[row['market'] for row in rows]
            implied=-mp.log(decimal((legs[0]-legs[1]-legs[2]+legs[3])/D(150)))/decimal(opt[rows[0]['bar']]['time'])
            compare('box rate',cut['diagnostics']['boxRate'],implied,1e-11)
        for case in cut['stress']['scenarios']:
            if case['path']=='surface': continue
            total=0
            for row,leg in zip(rows,case['moves']):
                l=row['leg']
                if leg['settlement'] is not None:
                    level=25070 if l['expiry'].startswith('2026-12-04') else 25150
                    actual=expiry(l,Q(level))
                    compare('settlement',leg['pnl'],actual)
                    total+=int(actual)
                else:
                    if row['bar'] in opt:
                        i=opt[row['bar']]
                        x,v,t,r=map(decimal,(i['underlying'],row['sigma'],i['time'],i['rate']))
                        level=european(i,x+(-100 if case['path']=='down' else 70),v+(mp.mpf('.05') if case['path']=='down' else 0),
                            t-mp.mpf({'down':60,'first':173040}[case['path']])/31536000,r+mp.mpf('.001'))
                        compare('survivor or shock',leg['price'],level,5e-10)
                    else: level=decimal(marks[row['bar']])-100
                    total+=l['units']*(level-decimal(l['order']['entry']))
            compare('portfolio path',case['beforeFees'],total,5e-7)
            if case['approximation'] is not None:
                compare('attribution sum',case['approximation']+case['taylorResidual'],case['exactChange'],1e-8)
            if case['path']=='terminal':
                fee=11*len(rows)
                for row,leg in zip(rows,case['moves']):
                    l=row['leg']
                    if l['terms']['product']=='OPTION' and l['units']>0:
                        fee+=D('.002')*l['units']*max(0,(leg['settlement']-l['terms']['strike'])*(1 if l['terms']['side']=='CE' else -1))
                compare('costed path',case['net'],total-fee)
        history=cut['history']
        if history['intervals']:
            x=sorted(sum(row['leg']['units']*(marks[b]-marks[a]) for a,b,row in zip(z['from'],z['to'],rows))
                     for z in history['intervals'])
            compare('marked VaR',history['marked']['loss']['historicalVar'],-x[0])
        if cut['strategy']=='shared':
            if cut['at']!=data[name]['results'][0]['at']:
                assert cut['liquidation']['status']=='MISSING_DEPTH_OR_PROOF'
                continue
            first=cut['liquidation']['estimates'][0]
            compare('shared depth',first['filled'],120)
            compare('unfilled',first['unfilled'],10)


def indicators():
    raw=json.loads((root/'numerics.json').read_text())
    bars=raw['bars']
    h,l,c,o=[[bar[k] for bar in bars] for k in 'hlco']
    # Coordinate reflection puts both sides of SAR into an increasing-price system.
    direction=1 if c[1]>=c[0] else -1
    def floor(t): return l[t] if direction==1 else -h[t]
    def ceiling(t): return h[t] if direction==1 else -l[t]
    trail=min(floor(0),floor(1))
    extreme=max(ceiling(0),ceiling(1))
    count=1
    ranges=[max(h[i]-l[i],abs(h[i]-c[i-1]),abs(l[i]-c[i-1])) for i in range(1,len(c))]
    rising=True
    for i,row in enumerate(raw['technical']):
        v=row['values']
        if i>1:
            proposed=min(floor(i-1),floor(i-2),trail+(extreme-trail)*min(count,10)/50)
            if proposed>floor(i):
                trail=-max(extreme,ceiling(i))
                direction=-direction
                count=1; extreme=ceiling(i)
            else:
                trail=proposed
                count+=int(ceiling(i)>extreme)
                extreme=max(extreme,ceiling(i))
        if i>0: compare('SAR',v['sar'],direction*trail,1e-10)
        if i<14:
            assert 'supertrend' not in v
        else:
            # Direct historical weights for Wilder, including seed.
            k=i-14; beta=13/14
            width=(sum(ranges[:14])*beta**k+sum(z*beta**j for j,z in enumerate(reversed(ranges[14:i]))))/7
            a=(h[i]+l[i])/2-width
            b=(h[i]+l[i])/2+width
            if i==14: support,cap=a,b
            else:
                support=a if a>support or c[i-1]<support else support
                cap=b if b<cap or c[i-1]>cap else cap
            if rising and c[i]<support: rising=False
            elif not rising and c[i]>cap: rising=True
            compare('Supertrend',v['supertrend'],support if rising else cap,1e-10)
        a,b=sorted((c[i],o[i])); body=b-a
        lower=a-l[i]; upper=h[i]-b
        patterns={'DOJI':body<=(h[i]-l[i])/10, 'HAMMER_SHAPE':lower>=body*2 and upper<=body and body>0}
        if body>0 and upper>=body*2 and lower<=body:
            patterns['SHOOTING_STAR_SHAPE' if i>=2 and c[i-2]<c[i-1] else 'INVERTED_HAMMER_SHAPE']=True
        if i:
            left,right=sorted((o[i-1],c[i-1]))
            reverse=(c[i]>o[i])!=(c[i-1]>o[i-1])
            patterns.update(ENGULFING=reverse and a<=left and b>=right,HARAMI=reverse and left<a and right>b,
                            INSIDE=l[i]>l[i-1] and h[i]<h[i-1],OUTSIDE=l[i]<l[i-1] and h[i]>h[i-1])
        if i>1 and right-left<=(h[i-1]-l[i-1])/10:
            middle=(o[i-2]+c[i-2])/2
            patterns.update(MORNING_STAR=right<=c[i-2]<middle<c[i] and o[i]<c[i],
                            EVENING_STAR=left>=c[i-2]>middle>c[i] and o[i]>c[i])
        compare('patterns',set(row['patterns']),{k for k,v in patterns.items() if v})

def worker():
    def read(mode,n):
        return json.loads((root/mode/('committed%d.json'%n)).read_text(),parse_float=D)
    runs=[read('verified',n) for n in range(7)]
    assert runs[0]==runs[1] and runs[-1]['disposition']=='WITHDRAWN'
    assert len({x['digest'] for x in runs})==6
    for i in range(2,len(runs)): assert runs[i]['predecessor']==runs[i-1]['digest']
    for i in [0,2]:
        baseline=read('baseline',i)
        assert 'portfolio' not in baseline['reconstruction']
        assert baseline['reconstruction']=={k:v for k,v in runs[i]['reconstruction'].items() if k!='portfolio'}
    first=runs[0]['reconstruction']
    assert first['portfolio']==data['normal']
    keyed=[r['reconstruction']['portfolio']['results'][5] for r in runs[:-1]]
    assert len({c['logical'] for c in keyed})==1 and len({c['revision'] for c in keyed})==5
    assert keyed[0]['positions'][0]['surface']!=keyed[2]['positions'][0]['surface']
    assert keyed[0]['stress']['scenarios'][1]['net']!=keyed[2]['stress']['scenarios'][1]['net']
    a,b=[runs[i]['reconstruction']['portfolio']['results'][0] for i in [0,2]]
    assert a['positions'][0]['surface']==b['positions'][0]['surface']
    assert a['stress']==b['stress']
    ledgers=[c['ledger'] for c in keyed]
    compare('corrected entry',ledgers[3]['beforeFees']-ledgers[2]['beforeFees'],-130)
    compare('cost revision',ledgers[4]['beforeFees'],ledgers[3]['beforeFees'])
    compare('cost revision',ledgers[4]['incurred']-ledgers[3]['incurred'],D('4.40'))
    compare('definition reversal',ledgers[5]['beforeFees'],-ledgers[4]['beforeFees'])
    curves={(cut['at'],c['data']['expiry']):c for cut in first['volatility']['surfaces'] if cut['fit'] for c in cut['fit']['curves']}
    inputs={o['bar']:o['input'] for c in first['chains'] for o in c['options']}
    for cut in first['portfolio']['results']:
        path=cut['stress']['scenarios'][1]
        for step,row in zip(path['moves'],cut['positions']):
            if row['bar'] not in inputs: continue
            i=inputs[row['bar']]
            curve=curves[cut['at'],row['leg']['expiry']]
            p=curve['ssvi']['parameters']
            a,b,rho,m,sigma=map(decimal,[p[k] for k in ['a','b','rho','m','sigma']])
            r=decimal(i['rate'])+mp.mpf('.001')
            time=decimal(i['time']); x=decimal(i['underlying'])+5
            u=mp.log(decimal(i['strike'])/x)-(r-decimal(i['yield']))*time-m
            vol=mp.sqrt((a+b*(rho*u+mp.sqrt(u*u+sigma*sigma)))/decimal(curve['data']['years']))
            compare('surface vol',step['volatility'],vol,1e-12)
            compare('surface price',step['price'],european(i,x,vol,time,r),5e-10)
    counts=collections.Counter(s['status'] for cut in first['portfolio']['results'] for s in cut['stress']['scenarios'])
    print('worker',counts)
    # Compare independent sets of (bracket,price bin) visits against bar-derived TPO.
    from datetime import datetime
    source=json.loads((root/'verified'/(runs[0]['digest']+'.json')).read_text(),parse_float=D)
    for panel in first['analytics']['profiles']:
        if panel['frame']=='EXECUTIONS':
            s=panel['session']
            lane=next(l for l in source['tape']['lanes'] if l['source']['target']['canonicalId']==panel['instrument'])
            start=datetime.fromisoformat(lane['open'])
            total=set()
            for tx in lane['prints']:
                t=(datetime.fromisoformat(tx['at'])-start).total_seconds()
                total.add((int(t//60),int(Q(tx['price'])//Q(s['binWidth']))))
            compare('print TPO',s['time']['total'],len(total))
            compare('print bins',{a['bin']:a['quantity'] for a in s['time']['levels']},dict(collections.Counter(b for t,b in total)))
            assert panel['developing']['sessionClass']=='UNAVAILABLE'
            continue
        if panel['frame']!='ONE_MINUTE': continue
        s=panel['session']
        if s['phase']!='COMPLETED' or s['time'] is None: continue
        width=Q(s['binWidth'])
        bars=sorted((b for b in first['bars'] if b['contract']['canonicalId']==panel['instrument'] and
            b['frame']=='ONE_MINUTE' and b['session']==s['start']),key=lambda b:b['start'])
        visits=[set(range(int(Q(b['low'])//width),int(Q(b['high'])//width)+1)) for b in bars]
        init=set.union(*visits[:2]); universe=set.union(*visits)
        compare('TPO',s['time']['total'],sum(len(v) for v in visits))
        compare('TPO',s['initialLow'],min(init)); compare('TPO',s['initialHigh'],max(init))
        classification={(False,False):'WITHIN_INITIAL_BALANCE',(True,False):'UPPER_EXTENSION',
                        (False,True):'LOWER_EXTENSION',(True,True):'TWO_SIDED'}
        compare('TPO',s['sessionClass'],classification[max(init)<max(universe),min(init)>min(universe)])

if __name__=='__main__':
    payoffs(); ranks(); indicators()
    financial('normal','bsm'); financial('fixed','b76')
    if '--worker' in sys.argv: worker()
    for name,errors in stats.items(): print(name,len(errors),format(max(errors),'.10g'))
    print('total',sum(map(len,stats.values())))
