"""Independent deterministic fixtures and comparisons. Run without -O. See run.md."""
from pathlib import Path
import json,sys,math,collections
import numpy as np
import QuantLib as ql
from scipy import integrate,special,stats
from scipy.stats import norm
from math import exp,log,sqrt,pi
root=Path(sys.argv[1])
clock=ql.Date(10,1,2025)
ql.Settings.instance().evaluationDate=clock
year=ql.Actual365Fixed()
def curve(r):
    return ql.YieldTermStructureHandle(ql.FlatForward(clock,r,year))
def heston(days,k,r=.05,q=.05,call=True,p=None):
    if p is None:p=dict(v0=.04,kappa=1.7,theta=.05,xi=.42,rho=-.6)
    opt=ql.VanillaOption(ql.PlainVanillaPayoff(ql.Option.Call if call else ql.Option.Put,k),ql.EuropeanExercise(clock+days))
    process=ql.HestonProcess(curve(r),curve(q),ql.QuoteHandle(ql.SimpleQuote(100)),
                             *[p[x] for x in ('v0','kappa','theta','xi','rho')])
    opt.setPricingEngine(ql.AnalyticHestonEngine(ql.HestonModel(process),1e-10,5000))
    return opt.NPV()
def make():
    with (root/'inputs.csv').open('w') as fp:
        for d in (90,180,365,730):
            for k in range(75,126,5): print('H',d,k,heston(d,k),sep=',',file=fp)
        for k in range(75,126,5):
            s=ql.sabrVolatility(k,100,1,.62,.75,.46,-.22)
            print('S',365,k,ql.blackFormula(ql.Option.Call,k,100,s,exp(-.05)),sep=',',file=fp)
    gen=np.random.default_rng(317)
    tails=[]
    for xi in [-.2,0,.18,.4]:
        tails.append(stats.genpareto.rvs(xi,scale=.00085,size=4096,random_state=gen))
    np.savetxt(root/'tail.csv',tails,delimiter=',')
    labels=[]; population=[]
    for case in ['quiet','positive','negative','two','ramp','bounce','noise','flat','downsample']:
        for _ in range(100):
            x=gen.normal(0,.00055,256)
            planted=[]
            if case in ['positive','negative','two','downsample']:
                planted=[(108,-.008 if case=='negative' else .008)]
                if case=='two':planted.append((191,-.008))
                for j,y in planted:x[j]+=y
            if case=='ramp':x*=np.linspace(1,3,len(x))
            if case=='noise':x+=np.diff(gen.normal(0,.0008,257))
            if case=='bounce':x+=np.tile([.0007,-.0007],128)
            if case=='flat':x[:]=0
            if case=='downsample':
                x=x.reshape(-1,2).sum(axis=1)
                planted=[(j//2,y) for j,y in planted]
            labels.append([case,planted]);population.append(x)
    with (root/'variations.csv').open('w') as fp:
        for x in population:print(*x,sep=',',file=fp)
    (root/'labels.json').write_text(json.dumps(labels))
if '--prepare' in sys.argv:
    make();print(ql.__version__);sys.exit()

data=json.loads((root/'reference.json').read_text())
errors=collections.defaultdict(list)
def check(k,v,t,budget):
    err=abs(float(v)-float(t))
    errors[k].append(err)
    assert np.isfinite(err) and err<=budget,(k,v,t,err,budget)
def black(f,k,d,w,call):
    return ql.blackFormula(ql.Option.Call if call else ql.Option.Put,k,f,sqrt(w),d)
def ref_jump(f,k,d,t,call,lam=.5,mu=-.08,sd=.14):
    n=np.arange(int(max(80,lam*t*2+80)))
    a=mu+.5*sd**2
    forwards=f*np.exp(-lam*t*np.expm1(a)+n*a)
    w=.04*t+n*sd*sd
    z=(np.log(forwards/k)+.5*w)/np.sqrt(w)
    s=1 if call else -1
    return d*np.dot(stats.poisson.pmf(n,lam*t),s*(forwards*special.ndtr(s*z)-k*special.ndtr(s*(z-np.sqrt(w)))))
def fourier(f,k,d,t,call,bates):
    # Independent risk-neutral and share-measure digitals. No half-moment contour.
    def phi(u):
        a=1j*u
        if bates:
            b=1.7+.6*.42*a
            disc=np.sqrt(b*b+.42**2*(u*u+a))
            g=(b-disc)/(b+disc)
            e=np.exp(-disc*t)
            A=1.7*.05/.42**2*((b-disc)*t-2*np.log((1-g*e)/(1-g)))
            B=(b-disc)/.42**2*(1-e)/(1-g*e)
            cont=A+B*.04
            jumps=np.exp(-.08*a+.5*.14**2*a*a)-1-a*np.expm1(-.08+.5*.14**2)
        else:
            cont=.02*t*(a*a-a)
            jumps=.3*16/(16-a)+.7*9/(9+a)-1-a*(.3/15-.7/10)
        return np.exp(cont+.5*t*jumps)
    def tail(shift):
        def ft(u):return (np.exp(1j*u*log(f/k))*phi(u-shift*1j)).imag/u
        return .5+integrate.quad(ft,0,np.inf,epsabs=1e-11,epsrel=1e-11,limit=250)[0]/pi
    return d*(f*tail(1)-k*tail(0)-(0 if call else f-k))
for i,p in data['prices']:
    call,k,r,t=i['call'],i['strike'],i['rate'],i['time']
    q=r if i['model']=='BLACK_76' else i['yield']
    f=100*exp((r-q)*t);d=exp(-r*t)
    price=black(f,k,d,.04*t,call)
    check('closed',p['ANALYTIC']['price'],price,1e-10)
    check('tree1024',p['CRR']['price'],price,.015)
    check('Heston',p['HESTON']['price'],heston(round(365*t),k,r,q,call),3e-7)
    check('Merton',p['MERTON']['price'],ref_jump(f,k,d,t,call),1e-10)
    iv=ql.sabrVolatility(k,f,t,.2,1,.4,-.25)
    check('SABR',p['SABR']['price'],black(f,k,d,iv*iv*t,call),2e-8)
    for family in ['KOU','BATES']:
        check(family,p[family]['price'],fourier(f,k,d,t,call,family=='BATES'),3e-7)
for param,v in data['corners']:
    check('HestonCorners',v['price'],heston(365,100,.05,.02,True,param),2e-6)
for k,s,v in data['sabr']:
    check('SABRVol',v,ql.sabrVolatility(k,100,.5,s['alpha'],s['beta'],s['nu'],s['rho']),1e-7)
for lam,mu,v in data['jumps']:
    check('Poisson',v['price'],ref_jump(100*exp(.03),100,exp(-.05),1,True,lam,mu,.12),3e-9)
def exact_tree(n):
    u=exp(.2/sqrt(n));p=(exp(.03/n)-1/u)/(u-1/u)
    m=np.arange(n+1)
    return exp(-.05)*np.dot(stats.binom.pmf(m,n,p),np.maximum(0,100*(u**(2*m-n)-1)))
for n,v in data['trees']:check('treeDirect',v,exact_tree(n),3e-10)
print('tree n, error',[(n,round(v-9.227005508154,8)) for n,v in data['trees']])
for i,f,row in data['checks']:
    check('generator '+f,row['residual'],0,.002)
    if f=='ANALYTIC':
        a=i['rate'] if i['model']=='BLACK_76' else i['yield']
        t=i['time'];z=(log(100/i['strike'])+(i['rate']-a+.02)*t)/(.2*sqrt(t))
        check('delta',row['delta'],exp(-a*t)*norm.cdf(z),.0001)
        check('gamma',row['gamma'],exp(-a*t)*norm.pdf(z)/(.2*sqrt(t)*100),.00001)
for name,part,fit in data['fits']:
    print('fit',name,part,fit['status'],fit['iterations'],fit['rmse'],fit['heldRmse'],fit['minPivot'])
    assert fit['status']=='LOCAL_FIT'
    for v,t in zip(fit['parameters'],[.04,1.7,.05,.42,-.6] if name=='HESTON' else [.62,.75,-.22,.46]):
        check('parameter '+name,v,t,1e-6)
    if fit['held']:check('holdout',fit['heldRmse'],0,1e-7)
dist=data['density']
law=stats.lognorm(.2,scale=100*exp(-.02))
lo,hi=58,184
check('mass',dist['mass'],law.cdf(hi)-law.cdf(lo),1e-11)
check('first',dist['firstMoment'],integrate.quad(lambda x:x*law.pdf(x),lo,hi)[0],1e-9)
check('median',dist['quantile'],law.median(),1e-9)
for p in dist['points']:
    check('density',p['density'],law.pdf(p['strike']),1e-12)
    check('cdf',p['cdf'],law.cdf(p['strike']),1e-12)
for x in data['local']['midpointVol']: check('localVol',x,.2,1e-12)
check('localPDE',data['local']['fineError'],0,1e-4)
for k,y in data['jumpDensity']:
    n=np.arange(35);w=.04+n*.14**2
    scale=100*np.exp(-.5*np.expm1(-.08+.5*.14**2)-n*.08-.02)
    check('jumpDensity',y,stats.poisson.pmf(n,.5)@stats.lognorm.pdf(k,np.sqrt(w),scale=scale),2e-8)

f=100*exp(.03);df=exp(-.05)
targets={'GBM_MC':black(f,100,df,.04,True),'MERTON_MC':ref_jump(f,100,df,1,True),
         'HESTON_MC':heston(365,100,.05,.02),'BATES_MC':fourier(f,100,df,1,True,True),
         'KOU_MC':fourier(f,100,df,1,True,False)}
for family,y in targets.items():
    obs=[e for model,seed,e in data['simulation'] if family==model]
    assert len(obs)==12
    mean=np.mean([e['price'] for e in obs])
    se=np.linalg.norm([e['error'] for e in obs])/len(obs)
    coverage=sum(e['low']<=y<=e['high'] for e in obs)
    print('MC',family,'error',mean-y,'pooled SE',se,'covered',coverage)
    # Four standard errors for joint mean. Separate 4 cent weak Euler allowance on 100 notional.
    check('MC mean '+family,mean,y,4*se+(.04 if family in ('HESTON_MC','BATES_MC') else 0))
    for e in obs:
        check('martingale',e['terminalRatio'],1,5*e['ratioError'])
        check('paired interval',e['high']-e['low'],3.92*e['error'],1e-12)
        assert e['samples']==8192 and e['paths']==16384
print('step study',[(n,c,round(e['price']-targets['HESTON_MC'],5),round(e['error'],5)) for n,c,e in data['stepStudy']])
def drop(z):
    s=100*exp(.015+.2*sqrt(.5)*z)-3
    return 0 if s<=0 else norm.pdf(z)*exp(-.025)*black(s*exp(.025),100,exp(-.025),.02,True)
check('cash dividend',data['cash']['price'],integrate.quad(drop,-10,10,epsabs=1e-10)[0],5*data['cash']['error'])
check('joint',data['joint']['price'],targets['GBM_MC']-black(100*exp(.06),105,exp(-.1),.08,False),5*data['joint']['error'])
cases=collections.defaultdict(list)
for (case,planted),path,line in zip(json.loads((root/'labels.json').read_text()),(root/'variations.csv').read_text().splitlines(),
                                   (root/'alarms.jsonl').read_text().splitlines(),strict=True):
    values=np.fromstring(path,sep=',');n=len(values)
    sample=json.loads(line)
    check('RV',sample['rv'],values@values,1e-14)
    if case=='flat':
        assert sample['ratioZ'] is None and not sample['candidates']
    else:
        bv=pi/2*n*np.mean(np.abs(values[:-1]*values[1:]))
        triplets=np.lib.stride_tricks.sliding_window_view(values,3)
        moment=2**(2/3)*special.gamma(7/6)/sqrt(pi)
        tq=n*n*np.mean(np.abs(triplets.prod(axis=1))**(4/3))/moment**3
        check('BNS',sample['ratioZ'],sqrt(n)*(1-bv/(values@values))/sqrt((pi*pi/4+pi-5)*max(1,tq/bv**2)),1e-10)
    indexes={e['offset']:e for e in sample['candidates']}
    for j,e in indexes.items():
        r=values[j-24:j]
        check('Student',e['twoSidedP'],2*stats.t.sf(abs(values[j])/np.sqrt(np.mean(r*r)),len(r)),1e-11)
        assert e['simultaneous']==(e['twoSidedP']<=.05/256)
        assert e['confirmationOffset']==(j+1 if j+1<len(values) else None)
        check('LM scale',e['standardized'],values[j]/sqrt(pi/2*np.mean(abs(r[:-1]*r[1:]))),1e-9)
    exact=set(j for j,y in planted)
    hits=[(j,y) for j,y in planted if j in indexes]
    filtered={j for j,v in indexes.items() if v['simultaneous'] and v['retained']}
    cases[case].append([len(planted),len(hits),len(indexes.keys()-exact),n-24-len(planted),
                        sum(values[j]*y>0 for j,y in hits),sum(abs(values[j]-y) for j,y in hits),
                        int(sample['reject']),int(bool(indexes.keys()-exact)),
                        len(filtered&exact),len(filtered-exact),int(bool(filtered-exact))])
for case,rows in cases.items():
    targets,detected,extra,den,correct,error,reject,any_extra,retained,unmatched,windows=map(float,np.sum(rows,axis=0))
    interval=stats.binomtest(int(any_extra),len(rows)).proportion_ci(method='wilson')
    print('detect',case,'hits',int(detected),int(targets),'extra',int(extra),int(den),'correct',int(correct),
          'mae',round(error/max(1,detected),8),'global',int(reject),'extra windows',int(any_extra),round(interval.low,4),round(interval.high,4))
    ci=stats.binomtest(int(windows),len(rows)).proportion_ci(method='wilson')
    print('retained',case,int(retained),int(unmatched),int(windows),round(ci.low,4),round(ci.high,4))
    if targets:assert detected>=.95*targets and correct==detected
for a,fixture,truth in zip(data['tails'],np.loadtxt(root/'tail.csv',delimiter=','),[-.2,0,.18,.4],strict=True):
    excess=fixture[fixture>.001]-.001
    mle=stats.genpareto.fit(excess,floc=0)
    print('GPD',truth,len(excess),a['shape'],a['scale'],a['shapeLow'],a['shapeHigh'],a['quantile'],a['es'],mle[0])
    check('GPD shape vs MLE',a['shape'],mle[0],.14)
    check('GPD shape vs law',a['shape'],truth,.14)
    model=stats.genpareto(a['shape'],scale=a['scale'])
    check('GPD q',a['quantile'],.001+model.isf(.01/a['frequency']),1e-11)
    check('GPD ES',a['es'],.001+model.expect(lb=a['quantile']-.001,conditional=True),1e-8)
if '--worker' in sys.argv:
    read=lambda case,i:json.loads((root/case/('committed%d.json'%i)).read_text())
    runs=[read('research',n) for n in range(5)]
    assert runs[0]==runs[1] and runs[4]['disposition']=='WITHDRAWN'
    assert len(set(r['digest'] for r in runs))==4
    assert all(runs[i]['predecessor']==runs[i-1]['digest'] for i in [2,3,4])
    for i in [0,2]:
        same=read('verified',i)['reconstruction']
        measured=dict(runs[i]['reconstruction'])
        report=measured.pop('research')
        assert same==measured
        if i==0:assert report==json.loads((root/'study.json').read_text())
    cuts=[r['reconstruction']['research']['cuts'][0] for r in runs[:-1]]
    assert len({c['logical'] for c in cuts})==1 and len({c['revision'] for c in cuts})==3
    # Revision changes can propagate through independent SVI warm starts. SSVI is refit on this cut.
    assert cuts[0]['surface']!=cuts[2]['surface'] and cuts[0]['densities']==cuts[2]['densities']
    assert cuts[2]['comparison']!=cuts[3]['comparison']
    assert cuts[0]['market']['evaluationOnly'][0]['state']=='SAME_DIRECTION'
    for row in cuts[0]['observations']:
        d=row['input'];dt=d['time'];coord=d['underlying']*exp((d['rate']-d['yield'])*dt)
        check('committed BSM',row['estimates'][0]['price'],black(coord,d['strike'],exp(-d['rate']*dt),.04*dt,d['call']),2e-8)
    print('worker equality, corrected surfaces, parameter revision, withdrawal passed')
for key,v in errors.items():print(key,len(v),format(max(v),'.10g'))
print('numeric comparisons',sum(map(len,errors.values())))
