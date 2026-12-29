"""Read committed values, compare to independent high precision and quadrature-free references."""
import sys, json, hashlib, math
from pathlib import Path
from decimal import Decimal as D, getcontext
from statistics import median, stdev
from collections import defaultdict
from datetime import datetime
from math import sqrt, exp, log, erfc
getcontext().prec=52
root=Path(sys.argv[1])
stats=defaultdict(list)
def check(number,value,target,tol=2e-11):
    assert value is not None,(number,target)
    v=float(value)
    y=float(target)
    err=abs(v-y)
    assert err<=tol*(1+abs(y)),(number,v,y,err)
    stats[number].append((err,err/abs(y) if abs(y)>1e-9 else 0))
def read(filename):return json.loads((root/filename).read_bytes())
def stamp(t):return datetime.fromisoformat(t.replace('Z','+00:00'))
def year(a,b):return (stamp(b)-stamp(a)).total_seconds()/31536000
def parzen(x):
    if x>=1:return D(0)
    if x>D('.5'):return 2*(1-x)**3
    return 1-6*x**2+6*x**3
pi=D('3.1415926535897932384626433832795028841971693993751058')
jumpCount=0
noise=[]
for line in (root/'variation.jsonl').read_text().splitlines():
    item=json.loads(line,parse_float=D)
    sample=item['r']
    n=len(sample)
    q=item['result']
    lam=D('.92')
    weights=[lam**(n-1)]+[(1-lam)*lam**j for j in reversed(range(n-1))]
    check(35,q['effective'],1/sum(w*w for w in weights))
    check(35,q['ewma'],sum(r*r*w for w,r in zip(weights,sample)))
    rv=sum(r*r for r in sample)
    check(36,q['positive'],sum(max(0,r)**2 for r in sample))
    check(37,q['negative'],sum(min(0,r)**2 for r in sample))
    check(37,q['positive']+q['negative'],rv)
    bv=pi*sum(abs(a*b) for a,b in zip(sample,sample[1:]))*n/(2*(n-1))
    check(38,q['bipower'],bv)
    check(38,q['rawDifference'],rv-bv)
    # Direct full Toeplitz quadratic form, including both end observations.
    K=[parzen(D(i)/3) for i in range(n)]
    kernel=sum(a*b*K[abs(i-j)] for i,a in enumerate(sample) for j,b in enumerate(sample))
    check(39,q['kernel'],kernel)
    if len(stats[39])%2==1 and len(stats[39])%5!=2:noise.append((float(rv),float(kernel)))
    previous=sample[:-1]
    m=median(previous)
    mad=median([abs(r-m) for r in previous])
    if mad:
        z=D('0.6744897501960817')*(sample[-1]-m)/mad
        check(40,q['jump']['statistic'],z)
        detect=erfc(abs(float(z))/sqrt(2))<=.01/64
        assert q['jump']['status']==('NO_REJECTION' if not detect else 'POSITIVE' if z>0 else 'NEGATIVE')
        jumpCount+=int(detect)
    else: assert q['jump']['statistic'] is None
print('rejections',jumpCount,'alternating-noise paths',len(noise),'sum RV kernel',*[sum(x) for x in zip(*noise)])
normal=lambda x:.5*erfc(-x/sqrt(2))
def option(F,K,d,w):
    a=log(F/K)/sqrt(w)+sqrt(w)/2
    return d*(F*normal(a)-K*normal(a-sqrt(w)))
def raw(p,k):return p['a']+p['b']*(p['rho']*(k-p['m'])+math.hypot(k-p['m'],p['sigma']))
def checkShape(s,number):
    dt=s['data']['years']
    w=lambda k:raw(s['ssvi']['parameters'],k)
    vol=lambda k:sqrt(w(k)/dt)
    h=.00001
    slope=(vol(-2*h)-8*vol(-h)+8*vol(h)-vol(2*h))/(12*h)
    curve=(-vol(2*h)+16*vol(h)-30*vol(0)+16*vol(-h)-vol(-2*h))/(12*h*h)
    check(number,s['shape']['slope'],slope,1e-7)
    check('curvature',s['shape']['curvature'],curve,5e-5)
    return slope
def terms(fit,target):
    a=fit['curves']
    for i,term in enumerate(fit['terms']):
        x,y=a[i],a[i+1]
        t1,t2=x['data']['years'],y['data']['years']
        w1,w2=[raw(u['ssvi']['parameters'],0) for u in [x,y]]
        check(49,term['forwardVariance'],(w2-w1)/(t2-t1))
        if t1<=target<=t2:
            check(49,fit['constantIv'],sqrt(((t2-target)*w1+(target-t1)*w2)/((t2-t1)*target)))
worstHoldout=0
parameterError=0
for line in (root/'smiles.jsonl').read_text().splitlines():
    item=json.loads(line)
    fit=item['output']
    assert fit['status']=='FITTED' and fit['sviCalendar']=='GRID_CHECKED'
    for name in ('rho','eta'):
        if all(c['ssvi']['identified'] for c in fit['curves']):
            parameterError=max(parameterError,abs(fit['joint'][name]-item[name]))
            check('identified',fit['joint'][name],item[name],2e-7)
    terms(fit,10/365)
    check(48,fit['constantIv'],item['vol'])
    for c in fit['curves']:
        data=c['data']
        checkShape(c,47)
        assert c['svi']['status']==c['ssvi']['status']=='FITTED'
        if c['heldMaturityError'] is not None:check(48,c['heldMaturityError'],0,1e-7)
        if c['svi']['heldOutError'] is not None:worstHoldout=max(worstHoldout,abs(c['svi']['heldOutError']))
        t=data['years']
        F=25000*exp(.047*t)
        d=exp(-.061*t)
        theta=item['vol']**2*t
        rho=item['rho']
        for key,num in [('svi',46),('ssvi',47)]:
            v=c[key]['parameters']
            call=lambda x:option(F,x,d,raw(v,log(x/F)))
            for j,node in enumerate(data['nodes']):
                k=(j-7)/80
                z=item['eta']*k/sqrt(theta)
                expected=.5*theta*(1+rho*z+sqrt(1+z*z+2*rho*z))
                check(num,raw(v,k),expected,2e-9)
                K=F*exp(k)
                check('price',call(K),option(F,K,d,expected),2e-6)
                # Numerical density sign by central differences of calls on a currency strike grid.
                h=K*.0001
                assert call(K+h)+call(K-h)-2*call(K)>-2e-10
                assert call(K-h)>=call(K+h)-2e-9
                assert c[key]['diagnostics']['minG']>=0
print('held out raw max w error',worstHoldout,'identified joint parameter max',parameterError)
# Committed multi-session checks. Inputs come from the original capture, never a regenerated chain.
outputs=[]
for index in (0,2):
    result=read(f'committed{index}.json')
    rawFile=(root/(result['digest']+'.json')).read_bytes()
    assert hashlib.sha256(rawFile).hexdigest()==result['digest']
    request=json.loads(rawFile)
    assert request['view']=='SYNTHETIC_REPLAY'
    rec=result['reconstruction']
    advanced=rec['volatility']
    outputs.append(advanced)
    assert rec['liquidity']['series'] and rec['positioning']['cuts']
    lookup={b['id']:b for b in rec['bars']}
    byTime={}
    cohorts=defaultdict(list)
    for j,path in enumerate(advanced['path']):
        bar=lookup[path['bar']]
        if j%5==0:
            rv=[]
            before=bar['open']
            state='UNKNOWN'
        current=log(bar['close']/before)
        before=bar['close']
        check(35,path['logReturn'],current)
        goal=sqrt(sum(y*y for y in [*byTime.get('observed',[]),current])) if j%5 else abs(current)
        if j%5==0:byTime['observed']=[]
        byTime['observed'].append(current)
        check(41,path['sample']['volatility'],goal)
        warming=advanced['formula']=='advanced-variation-v2' and len(byTime['observed'])<request['advanced']['rules']['window']
        if warming:
            assert path['realized']['state']=='WINDOW_FILL' and path['realized']['change'] is None
            assert path['realized']['level']['percentile'] is None
            check(45,path['realized']['level']['count'],0)
        if not warming and len(rv)>=3:
            check(41,path['realized']['volOfVol'],stdev([y-x for x,y in zip(rv,rv[1:])]))
        if not warming and len(rv)>=2:
            percentile=sum(1 if y<goal else .5 if y==goal else 0 for y in rv)/len(rv)
            check(45,path['realized']['level']['percentile'],percentile)
            if percentile>=.95 or (state=='EXTREME' and percentile>=.9):state='EXTREME'
            elif percentile>=.7 or (state=='ELEVATED' and percentile>=.65):state='ELEVATED'
            elif percentile<=.2 or (state=='LOW' and percentile<=.25):state='LOW'
            else:state='NORMAL'
        assert path['regime']['regime']==state
        rv.append(goal)
        for entry in path['seasonal']:
            population=cohorts[entry['cohort']]
            summary=entry['previousSessions']
            check(43,summary['count'],len(population))
            if len(population)>=2:
                check(43,summary['median'],median(population))
                check(43,summary['mean'],sum(population)/len(population))
            population.append(entry['value'])
        ctx=advanced['context'][j]
        points=request['advanced']['vix'][j]['body']['lastPrice']
        check(85,ctx['points'],points)
        check(85,ctx['integrated30d'],(points/100)**2*30/365)
        assert ctx['minus30dIv'] is None and ctx['minus30dRv'] is None
        if j%5:
            check(85,ctx['dynamics']['velocity'],.1/60)
            check(85,ctx['returnProduct'],current*.1/(points-.1))
    past={}
    for c in advanced['contracts']:
        old=past.get(c['option'])
        move=c['dynamics']
        if move['baseline'] is not None:
            assert old['at']==move['baseline']
            check(42,move['change'],c['iv']-old['iv'])
            check(42,move['velocity'],(c['iv']-old['iv'])/60)
            a=c['attribution']
            check(42,a['approximationResidual'],a['exactModelChange']-a['components']['selectedSecondOrder'])
        past[c['option']]=c
    premium={}
    for l in request['tape']['lanes']:
        b=l['source']['target']
        if b['product']!='OPTION':continue
        for u in l['synthetic']:
            premium[u['at'],b['expiry'],b['strike'],b['side']]=(u['bids'][0]['price'],u['asks'][0]['price'])
    observed=[x for x in advanced['surfaces'] if x['status']=='FITTED']
    assert len(observed)==3
    for j,cut in enumerate(observed):
        fit=cut['fit']
        terms(fit,10/365)
        for curve,motion in zip(fit['curves'],cut['movements']):
            data=curve['data']
            t=year(cut['at'],data['expiry'])
            F=(25005+j*2)*exp(.047*t)
            d=exp(-.061*t)
            check(48,data['forward'],F)
            check(48,data['discount'],d)
            slope=checkShape(curve,50)
            history=byTime.setdefault(data['expiry'],[])
            if history:
                check(50,motion['slope']['velocity'],(slope-history[-1][0])/60,1e-7)
                if len(history)>1:
                    check(51,motion['slope']['acceleration'],(slope-2*history[-1][0]+history[-2][0])/3600,1e-8)
            levels=[sqrt(raw(curve['ssvi']['parameters'],k)/t) for k in (-.002,0,.002)]
            if history:
                diff=[y-x for x,y in zip(history[-1][1],levels)]
                check(52,motion['deformation'],math.hypot(diff[0]-diff[1],diff[2]-diff[1]))
            history.append((slope,levels))
            for n in data['nodes']:
                K=n['strike']
                side='CE' if K>=F else 'PE'
                bid,ask=premium[cut['at'],data['expiry'][:10],K,side]
                for key,price in [('bidW',bid),('askW',ask),('w',(bid+ask)/2)]:
                    check('inversion',option(F,K,d,n[key])-(0 if K>=F else d*(F-K)),price,1e-8)
                assert n['bidW']<=n['projected']<=n['askW']
assert outputs[0]['surfaces'][5]==outputs[1]['surfaces'][5]
assert outputs[0]['surfaces'][6]!=outputs[1]['surfaces'][6]
assert (root/'committed0.json').read_bytes()==(root/'committed1.json').read_bytes()
assert read('committed3.json')['disposition']=='WITHDRAWN'
h=read('horizons.json')
for j in (5,6,7):
    v=h['vix'][j]
    fit=h['surface'][j]['fit']
    terms(fit,30/365)
    check(84,v['minus30dIv'],v['points']/100-fit['constantIv'])
    check(84,v['persistence'],j-4)
daily=[log((25008+i*5)/(25003+i*5))**2 for i in range(1,6)]
for row in h['spreads']:
    if row['trailingVariance'] is not None:
        end=stamp(row['at']).day-1
        count=(stamp(row['expiry'])-stamp(row['at'])).days
        expected=sum(daily[end-count:end])
        check(44,row['trailingVariance'],expected)
        check(44,row['annualDifference'],(row['proxyVariance']-expected)*365/count)
for chain in h['chains']:
    for item in chain['evaluationOnly']:
        expected=sum(daily[stamp(chain['end']).day-1:])
        check(44,item['integrated']['realizedVariance'],expected)
        check(44,item['integrated']['impliedLessRealized'],item['integrated']['impliedVariance']-expected)
for key in [*range(35,53),84,85,'identified','curvature','inversion','price']:
    errors=stats[key]
    print('%s %d %.6g %.6g'%(key,len(errors),max(x[0] for x in errors),max(x[1] for x in errors)))
