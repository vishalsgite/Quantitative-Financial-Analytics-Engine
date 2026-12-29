"""Independent checks on committed, private synthetic captures. Python 3.11 and mpmath."""
from pathlib import Path
from datetime import datetime
from collections import defaultdict
from mpmath import mp
import sys, json

mp.dps=55
D=mp.mpf
root=Path(sys.argv[1])
errors=defaultdict(list)

def read(path):
    return json.loads(path.read_bytes(),parse_float=D)

def check(label,actual,expected,eps='2e-12'):
    delta=abs(D(actual)-expected)
    assert delta<=D(eps)*max(1,abs(expected)), (label,actual,expected,delta)
    errors[label].append(delta)

def seconds(a,b):
    return D((datetime.fromisoformat(b)-datetime.fromisoformat(a)).total_seconds())

def pooled(w):
    return sum(r['turnover'] for r in w['venues'])/D(sum(r['units'] for r in w['venues']))

def basket(frame,out):
    b=frame['basket']
    cap={}
    groups=defaultdict(int)
    assert len(b['roster'])==len(out['rows'])
    for m in b['members']:
        p=m['price']
        v=pooled(p['window']) if p['route']=='CTS_SETTLEMENT' else p['value']
        c=v*m['shares']*m['iwf']
        cap[m['instrument']]=c
        groups[m['sector']]+=c
    total=sum(cap.values())
    check('capital',out['capital'],total)
    level=total/D(b['divisor'])
    check('level',out['value'],level)
    for r in out['rows']:
        check('member',r['capital'],cap[r['instrument']])
        check('weight',r['weight'],cap[r['instrument']]/total)
    for sector,c in groups.items():
        check('sector',out['sectorWeights'][sector],c/total)
    for obj,field in [(groups,'sectorHhi'),(cap,'hhi')]:
        concentration=sum(x*x for x in obj.values())/total**2
        check('concentration',out[field],concentration)
    check('effective',out['effective'],1/concentration)
    return level

def natural(prices,k):
    # Solve the dense system for the first derivative at every knot, then evaluate a Hermite segment.
    x=sorted(prices)
    if k<=x[0] or k>=x[-1]:
        return None
    n=len(x)
    mat=mp.matrix(n)
    rhs=mp.matrix(n,1)
    h=[b-a for a,b in zip(x,x[1:])]
    d=[(prices[b]-prices[a])/D(b-a) for a,b in zip(x,x[1:])]
    mat[0,0],mat[0,1],rhs[0]=2,1,3*d[0]
    mat[n-1,n-2],mat[n-1,n-1],rhs[n-1]=1,2,3*d[-1]
    for i in range(1,n-1):
        l,r=h[i-1],h[i]
        mat[i,i-1],mat[i,i],mat[i,i+1]=r,2*(l+r),l
        rhs[i]=3*(r*d[i-1]+l*d[i])
    deriv=mp.lu_solve(mat,rhs)
    i=sum(a<k for a in x)-1
    z=(k-x[i])/D(h[i])
    return ((1+2*z)*(1-z)**2*prices[x[i]]+(3-2*z)*z*z*prices[x[i+1]]
            +h[i]*z*(1-z)*((1-z)*deriv[i]-z*deriv[i+1]))

def sheet(at,month,out):
    mins=seconds(at,month['expiry'])/60
    assert mins==out['minutes']
    t=mins/525600
    f=month['last']
    k0=max(p['strike'] for p in month['strikes'] if p['strike']<f)
    assert k0==out['k0']
    sides={}
    for side in ['call','put']:
        knots={}
        for p in month['strikes']:
            q=p[side]
            if q and q['bid']>0 and q['ask']*17<=q['bid']*23:
                knots[p['strike']]=(q['ask']+q['bid'])/D(2)
        sides[side]=knots
    prices={}
    for p,row in zip(month['strikes'],out['strikes'],strict=True):
        k=p['strike']
        assert k==row['strike']
        quotes=[]
        for side in (['put'] if k<k0 else ['call'] if k>k0 else ['call','put']):
            curve=sides[side]
            v=curve[k] if k in curve else natural(curve,k)
            if v is None:
                assert row['selected']=='EXCLUDED' and row['term'] is None
                break
            if k not in curve:
                check('interpolated',row[side]['price'],v)
            quotes.append(v)
        else:
            prices[k]=sum(quotes)/len(quotes)
            check('premium',row['price'],prices[k])
    grid=sorted(prices)
    # Assign half intervals to both neighbours and the extra half to each outer strike.
    widths=defaultdict(int)
    for a,b in zip(grid,grid[1:]):
        widths[a]+=(b-a)/2
        widths[b]+=(b-a)/2
    widths[grid[0]]+=(grid[1]-grid[0])/2
    widths[grid[-1]]+=(grid[-1]-grid[-2])/2
    terms={k:prices[k]*widths[k]*mp.exp(month['rate']*t)/k**2 for k in grid}
    for r in out['strikes']:
        if r['strike'] in terms:
            check('strikeTerm',r['term'],terms[r['strike']],'1e-17')
    variance=(2*sum(terms.values())-((f-k0)/k0)**2)/t
    check('variance',out['variance'],variance)
    return mins,variance

def vix(frame,out):
    months=frame['options']['months']
    (a,x),(b,y)=[sheet(frame['at'],m,out[field]) for m,field in zip(months,['front','back'],strict=True)]
    var=(a*x+(b*y-a*x)*(43200-a)/(b-a))/43200
    point=100*mp.sqrt(var)
    check('points',out['rawPoints'],point)
    if out['observedContext'] is not None:
        check('context',out['minusContext'],point-out['observedContext'])
    return point

def contract(frame,c,out,level,policy):
    terms=c['terms']
    if c['purpose']=='FINAL':
        ref=pooled(c['window']) if c['kind'].startswith('STOCK') else level
        rounded=mp.floor(100*ref+D('.5'))/100
        if terms['call'] is not None:
            check('lotPayoff',out['payoffLot'],max(0,rounded-terms['strike'])*terms['lot'])
        else:
            check('mtm',out['mtmUnit'],rounded-c['priorSettlement'])
    else:
        ref=pooled(c['window'])
        diag=out['diagnostics']
        check('session',diag['sessionVwap'],pooled(c['session']))
        model=c['model']
        spot=model['spot']
        t=seconds(frame['at'],terms['expiry'])/31536000
        r,q=[policy[k]['knots'][0]['decimalRate'] for k in ['rate','dividend']]
        f=spot*mp.exp((r-q)*t)
        check('carry',diag['carryFuture'],f)
        pv=sum(cash['points']*mp.exp(-r*seconds(frame['at'],cash['at'])/31536000) for cash in model['dividends'])
        check('discrete',diag['discreteFuture'],(spot-pv)*mp.exp(r*t))
        if terms['call']:
            for field,underlying in [('bsm',f),('black76',model['matchingForward'])]:
                k=terms['strike']
                v=model['volatility']*mp.sqrt(t)
                d=mp.log(underlying/k)/v-v/2
                premium=mp.exp(-r*t)*(underlying*mp.ncdf(d+v)-k*mp.ncdf(d))
                check(field,diag[field],premium)
        else:
            check('impliedNet',diag['impliedRate'],mp.log(c['mark']['last']/spot)/t)
            check('fairResidual',diag['residual'],c['mark']['last']-f)
    check('reference',out['unrounded'],ref)
    return ref

def verify(job,report):
    frames={f['id']:f for f in job['exchange']['frames']}
    deltas=defaultdict(list)
    def compare(key,out,value):
        diff=out['comparison']
        if diff['status']=='NO_TARGET':
            return
        source,=[x for x in frame['published'] if x['target']==diff['target']]
        d=value-source['value']
        check('signed',diff['signed'],d)
        check('bps',diff['basisPoints'],10000*d/source['value'])
        deltas[frame['venue']+'/'+key].append(abs(d))
    for cut in report['cuts']:
        frame=frames[cut['id']]
        idx=cut['index']['result']
        level=basket(frame,idx)
        compare('INDEX/'+idx['phase'],cut['index'],level)
        if idx['prior']:
            previous=frames[idx['prior']]['basket']
            former={r['instrument']:r for r in previous['members']}
            members=frame['basket']['members']
            movement=sum((m['price']['value']-former[m['instrument']]['price']['value'])*m['shares']*m['iwf']
                         for m in members)/previous['divisor']
            check('indexMovement',idx['breadth']['net'],movement)
            check('indexResidual',idx['reconciliationResidual'],0)
        if cut['vix']:
            v=vix(frame,cut['vix']['result'])
            compare('VIX',cut['vix'],v)
            print('NSE',frame['at'],mp.nstr(level,14),mp.nstr(v,14))
        for c in frame['contracts']:
            row=cut['contracts'][c['id']]
            ref=contract(frame,c,row['result'],level,job['policy'])
            compare(c['kind']+'/'+c['purpose'],row,ref)
    for key,values in deltas.items():
        row=report['statistics'][key]
        assert len(values)==row['compared']
        check('mae',row['mae'],sum(values)/len(values))
        check('rmse',row['rmse'],mp.sqrt(sum(d*d for d in values)/len(values)))
        check('within',row['within'],sum(d<=D('.01') for d in values)/D(len(values)))

def main():
    for i in range(4):
        name=f'committed{i}.json'
        if len(sys.argv)>3:
            assert (Path(sys.argv[3])/name).read_bytes()==(Path(sys.argv[2])/name).read_bytes()
        if i in [0,2]:
            result=read(root/name)
            capture=read(root/(result['digest']+'.json'))
            report=result['reconstruction'].pop('exchange')
            verify(capture,report)
            if len(sys.argv)>2:
                assert result['reconstruction']==read(Path(sys.argv[2])/name)['reconstruction']
            if i==0:
                initial=report
            else:
                assert initial['cuts'][0]==report['cuts'][0]
                assert initial['cuts'][1]['vix']['result']['rawPoints']!=report['cuts'][1]['vix']['result']['rawPoints']
    assert (root/'committed0.json').read_bytes()==(root/'committed1.json').read_bytes()
    assert read(root/'committed3.json')['reconstruction'] is None
    for kind,(frames,cuts) in read(root/'branches.json').items():
        if kind in ['NSE','BSE']:
            f=frames[0]
            c=f['contracts'][0]
            p=c['model']
            years=seconds(f['at'],c['terms']['expiry'])/31536000
            check('illiquid',cuts['result']['unrounded'],p['spot']*mp.exp(p['prescribedRate']*years))
        else:
            a,b=[basket(frame,cut['index']['result']) for frame,cut in zip(frames,cuts)]
            result=cuts[-1]['index']['result']
            delta=D('-7.575') if kind=='ORDINARY' else 0
            check('economic',result['breadth']['net'],delta)
            check('continuity',result['continuityDivisor'],(b-delta)*frames[1]['basket']['divisor']/a)
            check('adjustment',sum(result['mechanical'].values()),b-a-delta)
    if (root/'paper.json').exists():
        frame,out=read(root/'paper.json')
        example=vix(frame,out)
        print('paper strips',mp.nstr(example,14),'within 0.005 point',abs(example-D('26.66'))<=D('.005'))
        assert [out[x]['used'] for x in ['front','back']]==[19,18]
        published=[]
        for key,expected in [('front','0.000916'),('back','0.003600')]:
            sheet_data=out[key]
            individual=[D(row['term']) for row in sheet_data['strikes'] if row['term'] is not None]
            printed=sum(mp.nint(d*1000000) for d in individual)/1000000
            check('printedSum',printed,D(expected))
            t=mp.nint(D(sheet_data['minutes'])/525600*100000)/100000
            published.append((2*printed-(sheet_data['forward']/sheet_data['k0']-1)**2)/t)
        diagnostic=100*mp.sqrt((9*published[0]+111*published[1])/120)
        assert abs(diagnostic-D('26.66'))<=D('.005')
        print('example at displayed precision',mp.nstr(diagnostic,14))
    # Rounded variances in the NSE worked example, elapsed calendar days.
    print('published intermediates',mp.nstr(100*mp.sqrt((9*D('.072979')+3*37*D('.070942'))/120),14))
    for key,sample in errors.items():
        print(key,len(sample),mp.nstr(max(sample),6))
    print('total',sum(len(x) for x in errors.values()))

if __name__=='__main__':
    main()
