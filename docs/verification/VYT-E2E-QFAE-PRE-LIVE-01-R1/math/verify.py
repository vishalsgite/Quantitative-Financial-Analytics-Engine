"""Run from a disposable directory. Supply a quoted JDK classpath argument file for each build."""
import sys
import os
import json
import subprocess
from pathlib import Path
from collections import defaultdict
from mpmath import mp

mp.dps=80
f=mp.mpf
source=Path(__file__).resolve().parent

def check(actual, expected, tolerance='1e-12'):
    assert abs(f(actual)-f(expected))<=f(tolerance)*max(1,abs(f(expected))),(actual,expected)

def run(args, tag, main, *files):
    target=Path('adapters')/tag
    target.mkdir(parents=True,exist_ok=True)
    base=Path(args).read_text(encoding='utf8')
    (target/'args').write_text(base.replace('"','"'+target.resolve().as_posix()+os.pathsep,1),encoding='utf8')
    subprocess.run(['javac','@'+args,'-d',str(target),'-encoding','UTF-8',*[str(source/(name+'.java')) for name in files]],check=True)
    raw=subprocess.check_output(['java','-Xmx512m','-XX:ActiveProcessorCount=2','@'+str(target/'args'),
                                  'com.qfae.ingestion.shadow.'+main],text=True)
    data=defaultdict(list)
    for line in raw.splitlines():
        if line.startswith('row:'):
            key,items=json.loads(line[4:])
            data[key].append(items)
    Path(tag+'.json').write_text(json.dumps(data,indent=2)+'\n',encoding='utf8')
    return data

def core(rows,baseline):
    assert rows['valid']==[['FITTED']]
    assert rows['candle'][0][1]['closeLocation'] is None
    cl=rows['candle'][0][0]['closeLocation']
    check(cl,f(1)/7)
    check((1+cl)/2,f(4)/7)
    for label,count in (('Q12',12),('R1',42),('PATH',28)):
        assert len(rows[label][0])==(2 if label=='PATH' else 1)
        for tail in rows[label][0]:
            assert tail['peaks']==tail['exceedances']==count
            if baseline:
                assert tail['status']=='DESCRIPTIVE' and tail['shape']<-1e15
            else:
                assert tail['status']=='INSUFFICIENT_OR_TIED'
                assert all(tail[k] is None for k in ('shape','scale','higherShape','leaveMaxOut','shapeLow','shapeHigh','quantile','es'))
    for i in ['missingFirst','missingLast']:
        assert rows[i][0][0]==('NullPointerException' if baseline else 'MISSING_EXPIRY')
    assert rows['raw'][0][0]==('FITTED' if baseline else 'MISSING_EXPIRY')
    for i,status in [('law','FITTED_FINITE_SUPPORT'),('local','INTERIOR_ONLY')]:
        assert rows[i][0]==([status] if baseline else ['IllegalArgumentException','MISSING_EXPIRY'])

def gamma(input_data,iv):
    # Second derivative of discounted expected payoff under the terminal lognormal law.
    # Split at the exercise boundary so the numerical derivative sees its motion.
    s,k,t,r,q=[f(input_data[j]) for j in ['underlying','strike','time','rate','yield']]
    assert input_data['model']=='BLACK_SCHOLES_MERTON' and input_data['call']
    sd=f(iv)*mp.sqrt(t)
    def price(x):
        forward=x*mp.exp((r-q)*t)
        lower=(mp.log(k/forward)+sd**2/2)/sd
        return mp.exp(-r*t)*mp.quad(lambda z: (forward*mp.exp(sd*z-sd**2/2)-k)*mp.npdf(z),[lower, 0, 4, 12, 24])
    return mp.diff(price,s,2)

def compare(rows):
    assert rows["capture"]==[[key,"Invalid instrument reference entry"] for key in ("expiresAt","expiry")]
    tied,tail=rows["bootstrap"][0]
    assert tied>10 and tail["status"]=="UNSTABLE"
    assert tail["higherShape"] is not None and tail["leaveMaxOut"] is not None
    assert tail["quantile"] is None and tail["es"] is None
    print("Tied bootstrap replicates",tied)
    for row,case,same,n,loc,next_diff in zip(rows["candle"],['original','reverse','revision','withdrawal'],
                                            [True,True,False,False],[2,2,2,1],[1,1,-3,1],[-2,-2,0,-2]):
        assert row[0]==case and row[1]==same and row[5]==n and row[7] is None and row[8]==next_diff
        check(row[6],f(loc)/7)
    assert len(rows["candle"])==4
    sides=[]
    for i,item in enumerate(rows['migration']):
        at,status,contract,proof,oi,lot,units,migration,drivers,attribution,spec,iv,scaled,hyp=item
        assert status=='QUALIFIED' and oi==10000 and lot==[65,75][i]
        assert units==oi*lot and len(drivers)==0 and attribution is None
        assert migration==['INITIAL','TERMS_SOURCE_OR_GAP'][i]
        g=gamma(spec,iv)
        check(scaled,g*units)
        check(hyp['LONG'],g*units)
        check(hyp['SHORT'],-g*units)
        sides.append((oi,lot,units,g))
    assert len(sides)==2 and rows['migration'][0][2]==rows['migration'][1][2]
    (a,l,n,g),(b,m,p,h)=sides
    flow=(b-a)*l
    terms=b*(m-l)
    risk=p*(h-g)
    assert flow==0 and terms==100000 and p-n==flow+terms
    check(flow*g+terms*g+risk,p*h-n*g)
    print('GREEK-32 OI units, terms units, terms gamma, repricing gamma',flow,terms,float(terms*g),float(risk))

    # Direct discounted mid-quote strip and 30-day time interpolation.
    v=[]
    for dt,r,bid,ask in rows['leg']:
        t=f(dt)
        strip=mp.fsum(f(100)*(f(bid)+f(ask))/2/K**2 for K in range(24200,25801,100))
        v.append((2*mp.exp(f(r)*t)*strip-(f(25010)/25000-1)**2)/t)
    assert len(v)==2 and len(rows['context'])==2
    implied=100*mp.sqrt((9*v[0]*7+37*v[1]*21)/28/30)
    for fresh,rebuilt,provider,spread,n,m,u,w in rows['context']:
        assert n==m==17
        check(u,v[0])
        check(w,v[1])
        check(rebuilt,implied)
        check(implied,'18.2')
        if fresh:
            check(provider,'18.5')
            check(-spread,f(provider)-implied)
            check(-spread,'.3')
        else:
            assert provider is None and spread is None
    assert [r[0] for r in rows['context']]==[True,False]
    print('SURF-16 native fresh spread, provider less rebuilt, stale',rows['context'][0][3],float(f('18.5')-implied),rows['context'][1][3])

    assert len(rows['score'])==2
    first,rev=rows['score']
    assert first[0]==rev[0][::-1] and first[1:]==rev[1:]
    _,cut,ten,rest,*scores=first
    assert len(ten)==10 and len(rest)==18 and len(set(ten+rest))==28
    own={'A':[f('.04')]*10,'B':[f('.01')]*10+[f('.50')]*18}
    assert len(scores)==3
    for entries,lo,hi in zip(scores,[0,0,10],[28,10,28]):
        assert {s['model'] for s in entries}=={'A','B'}
        for record in entries:
            values=own[record['model']][lo:hi]
            n=len(values)
            assert record['valued']==n and record['excluded']==hi-lo-n
            if n:
                check(record['rmse'],mp.sqrt(mp.fsum(a*a for a in values)/n))
                check(record['mae'],mp.fsum(values)/n)
                check(record['within'],f(sum(x<=f('.1') for x in values))/n)
            else: assert record['rmse'] is None
    print('ROUTE-19 own, shared, remaining RMSE',[[row['rmse'] for row in pair] for pair in scores])

if __name__=='__main__':
    baseline,candidate=sys.argv[1:]
    core(run(baseline,'baseline','R1Probe','R1Probe'),True)
    core(run(candidate,'candidate','R1Probe','R1Probe'),False)
    compare(run(candidate,'supplement','Supplement','R1Probe','Supplement'))
