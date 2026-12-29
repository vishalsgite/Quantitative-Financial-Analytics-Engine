"""Python 3.12 reference. Args are StudyProbe directory, optional verified and companion baseline dirs."""
import collections
import json
import math
from pathlib import Path
import sys
import warnings
import numpy as np
from scipy import stats
import statsmodels.api as sm
from statsmodels.tsa.stattools import adfuller, kpss, coint
from statsmodels.tools.sm_exceptions import InterpolationWarning
from arch.unitroot import PhillipsPerron
import talib as ta
import mpmath as mp

warnings.simplefilter("ignore", InterpolationWarning)
root=Path(sys.argv[1])
data=json.loads((root/'numerics.json').read_text())
errors=collections.defaultdict(list)
# Thresholds apply to abs(error) / max(1,abs(reference)), fixed before comparison.
def test(key,value,ref,tol=2e-10):
    assert value is not None,(key,value,ref)
    delta=abs(float(value)-float(ref))
    assert math.isfinite(delta) and delta<=tol*max(1,abs(float(ref))),(key,value,ref,delta)
    errors[key].append(delta)

def technical():
    o,h,l,c,v=[np.array([r[k] for r in data['bars']]) for k in ['o','h','l','c','volume']]
    ema=ta.EMA(c,14)
    a=ta.EMA(c,12)-ta.EMA(c,26)
    signal=ta.EMA(a,9)
    up,mid,low=ta.BBANDS(c,timeperiod=14)
    k,d=ta.STOCHF(h,l,c,14,9)
    pos,neg=ta.AROON(h,l,14)
    # RMA initialized on the arithmetic mean of the first 14 valid observations.
    def wilder(x):
        result=np.full_like(x,np.nan)
        first=np.flatnonzero(np.isfinite(x))[0]
        for i in range(first+13,len(x)):
            weights=(13/14)**np.arange(i-first-13,-1,-1)
            result[i]=np.mean(x[first:first+14])*weights[0]+x[first+14:i+1]@weights[1:]/14
        return result
    dh,dl=np.diff(h,prepend=np.nan),-np.diff(l,prepend=np.nan)
    atr=ta.ATR(h,l,c,14)
    plus=wilder(np.r_[np.nan,np.where(dh>np.maximum(0,dl),dh,0)[1:]])/atr*100
    minus=wilder(np.r_[np.nan,np.where(dl>np.maximum(0,dh),dl,0)[1:]])/atr*100
    adx=wilder(100*np.abs(plus-minus)/(plus+minus))
    rsi=ta.RSI(c,14)
    srsi=100*(rsi-ta.MIN(rsi,14))/(ta.MAX(rsi,14)-ta.MIN(rsi,14))
    options=dict(sma=ta.SMA(c,14),ema=ema,macd=a,signal=signal,histogram=a-signal,rma=wilder(c),
        wma=ta.WMA(c,14),dema=ta.DEMA(c,14),tema=ta.TEMA(c,14),
        hma=ta.WMA(2*ta.WMA(c,7)-ta.WMA(c,14),3),rsi=rsi,stochasticRsi=srsi,
        stochasticK=k,stochasticD=d,williamsR=ta.WILLR(h,l,c,14),roc=ta.ROCP(c,14),momentum=ta.MOM(c,14),
        cci=ta.CCI(h,l,c,14),atr=atr,plusDI=plus,minusDI=minus,adx=adx,aroonUp=neg,aroonDown=pos,
        bollingerLower=low,bollingerUpper=up,bandwidth=(up-low)/mid,percentB=(c-low)/(up-low),
        keltnerHigh=ema+2*atr,keltnerLow=ema-2*atr,donchianHigh=ta.MAX(h,14),donchianLow=ta.MIN(l,14),
        obv=ta.OBV(c,v)-v[0],adl=ta.AD(h,l,c,v),mfi=ta.MFI(h,l,c,v,14),
        vwma=ta.SUM(c*v,14)/ta.SUM(v,14),volumeRoc=ta.ROCP(v,14),
        pvt=np.r_[0,np.cumsum(v[1:]*np.diff(c)/c[:-1])],slope=ta.LINEARREG_SLOPE(c,14),
        conversion=(ta.MAX(h,12)+ta.MIN(l,12))/2,base=(ta.MAX(h,26)+ta.MIN(l,26))/2,
        spanBComputed=(ta.MAX(h,52)+ta.MIN(l,52))/2)
    for i,row in enumerate(data['technical']):
        actual=row['values']
        if i>=14:
            test('volume',actual['relativeVolume'],v[i]/v[i-14:i].mean())
            test('volume',actual['cmf'],np.diff(np.r_[0,options['adl']])[i-13:i+1].sum()/v[i-13:i+1].sum())
            test('displacement',actual['atrDisplacement'],(c[i]-ema[i])/atr[i])
        if i>=26:
            test('ichimoku',actual['spanAComputed'],(options['conversion'][i]+options['base'][i])/2)
        if i>=14:
            test('break',actual['breakout'],c[i]-h[i-14:i].max())
            test('break',actual['breakdown'],l[i-14:i].min()-c[i])
        if i>=2:
            assert ('confirmedLow' in actual)==(np.argmin(l[i-2:i+1])==1)
            assert ('confirmedHigh' in actual)==(np.argmax(h[i-2:i+1])==1)
        test('drawdown',actual['drawdown'],c[i]/c[:i+1].max()-1)
        test('pattern',int('DOJI' in row['patterns']),int(abs(c[i]-o[i])<=(h[i]-l[i])*.1))
        for key,ref in options.items():
            if np.isfinite(ref[i]):
                test('indicators',row['values'].get(key),ref[i],1e-8)
        for k1,expected in dict(body=c-o,upperShadow=h-np.maximum(o,c),lowerShadow=np.minimum(o,c)-l,
                            closeLocation=2*(c-l)/(h-l)-1,trueRange=ta.TRANGE(h,l,c)).items():
            if np.isfinite(expected[i]):
                test('candles',row['action'][k1],expected[i])
    print('indicator series',len(options))

def measures():
    gates=collections.Counter()
    for trial,(x,y,z,w,dist,rel,study) in enumerate(data['samples']):
        x,y,z,w=map(np.asarray,[x,y,z,w])
        q=np.quantile(z,[.05,.25,.5,.75,.95])
        a=np.exp(np.cumsum(z))
        underwater=1-a/np.maximum.accumulate(np.r_[1,a])[1:]
        for k,v in dict(mean=z.mean(),weighted=np.average(z,weights=w),median=q[2],lowerTail=q[0],upperTail=q[4],
              q25=q[1],q75=q[3],iqr=q[3]-q[1],populationVariance=z.var(),sampleVariance=z.var(ddof=1),
              sd=z.std(ddof=1),mad=stats.median_abs_deviation(z),meanAbsoluteDeviation=np.mean(abs(z-z.mean())),
              skewness=stats.skew(z),excessKurtosis=stats.kurtosis(z),maxDrawdown=max(underwater),
              historicalVar=-np.quantile(z,.05,method='inverted_cdf'),expectedShortfall=-np.sort(z)[:15].mean(),
              entropy=stats.entropy(np.histogram(z,bins=math.ceil(math.sqrt(len(z))))[0]),
              negativeSemivariance=z[z<0]@z[z<0],geometricReturn=stats.gmean(np.exp(z))-1).items():
            test('distribution',dist[k],v)
        fit=stats.linregress(x,w)
        inv=np.linalg.inv(np.corrcoef([x,w,y]))
        weights=.94**np.arange(len(x)-1,-1,-1)
        for k,v in dict(pearson=fit.rvalue,spearman=stats.spearmanr(x,w).statistic,kendall=stats.kendalltau(x,w).statistic,
                    beta=fit.slope,alpha=fit.intercept,rSquared=fit.rvalue**2,covariance=np.cov(x,w)[0,1],
                    weightedCovariance=np.cov(x,w,aweights=weights,ddof=0)[0,1],
                    partial=-inv[0,1]/math.sqrt(inv[0,0]*inv[1,1])).items():
            test('relationship',rel[k],v,1e-8)
        for lag in rel['lags']:
            t=lag['steps']
            u,v=(x[:-t],w[t:]) if t>0 else (x[-t:],w[:t]) if t<0 else (x,w)
            test('lag',lag['correlation'],stats.pearsonr(u,v).statistic)
            test('lag',lag['covariance'],np.cov(u,v)[0,1])
        for name,series in [('x',x),('y',y)]:
            obj=study[name]
            adf=adfuller(series,maxlag=1,autolag=None,result_object=False)
            test('adf',obj['level']['statistic'],adf[0])
            test('adf',obj['level']['critical'],adf[4]['5%'])
            test('adf',obj['differences']['statistic'],adfuller(np.diff(series),maxlag=1,autolag=None,result_object=False)[0])
            test('kpss',obj['kpss']['statistic'],kpss(series,nlags=4,result_object=False)[0])
            test('pp',obj['pp']['statistic'],PhillipsPerron(series,lags=4).stat,1e-8)
            test('vr',obj['varianceRatio'],(series[3:]-series[:-3]).var(ddof=1)/(3*np.diff(series).var(ddof=1)))
            scales=2**np.arange(int(np.log2(len(series)/4))+1)
            sd=np.array([np.std(series[k:]-series[:-k],ddof=1) for k in scales])
            test('scaling',obj['hurst'],np.polyfit(np.log(scales),np.log(sd),1)[0])
        eg=coint(y,x,maxlag=1,autolag=None)
        test('eg',study['residual']['statistic'],eg[0])
        test('eg',study['residual']['critical'],eg[2][1])
        test('eg',study['hedge'],sm.OLS(y,sm.add_constant(x)).fit().params[1])
        gates[('common' if trial%2==0 else 'independent',study['status'])]+=1
        info=study['discovery']
        if info is None: continue
        delta=np.diff(np.stack((x,y),axis=1),axis=0)
        result=sm.OLS(delta,sm.add_constant((x-y)[:-1])).fit()
        alpha=result.params[1]
        # Orthogonal complement of the adjustment vector.
        vec=np.linalg.svd(alpha[None,:])[2][1]
        vec/=vec.sum()
        test('gg',info['componentX'],vec[0])
        test('gg',info['componentY'],vec[1])
        for order,key in [([0,1],'informationXFirst'),([1,0],'informationXLast')]:
            impacts=vec[order]@np.linalg.cholesky(np.cov(result.resid[:,order].T))
            test('hasbrouck',info[key],impacts[order.index(0)]**2/(impacts@impacts))
    assert errors['gg']
    print('screens',sorted(gates.items()))

def native():
    x,y,result=data['native']
    ax,ay=[np.array([s['time'] for s in a]) for a in (x,y)]
    dx,dy=[np.diff(np.log([s['price'] for s in a])) for a in (x,y)]
    for row in result['hy']:
        u=ax+row['shiftMillis']
        matrix=np.minimum.outer(u[1:],ay[1:])>np.maximum.outer(u[:-1],ay[:-1])
        test('native',row['overlaps'],matrix.sum())
        test('native',row['covariance'],dx@matrix@dy,1e-13)
        test('native',row['normalized'],dx@matrix@dy/(np.linalg.norm(dx[matrix.any(1)])*np.linalg.norm(dy[matrix.any(0)])))
    peak=max(result['hy'],key=lambda r:r['normalized'])
    assert peak['shiftMillis']==1000
    print('native peak',peak,'alignment',result['aligned'])

def findings():
    mp.mp.dps=50
    result=(root/'testcandidate.log').read_text().splitlines()
    rows=[r.split() for r in result if r.startswith('gamma ')]
    assert len(rows)==72
    for _,x,vol,days,units,status,rootvalue in rows:
        f,v,d,q=map(mp.mpf,[x,vol,days,units])
        time=(d-9)/365
        def aggregate(ratio):
            price=f*ratio
            a=v*mp.sqrt(time)
            return sum(q*mp.exp(-mp.mpf('.06')*time)*price*mp.npdf(mp.log(price/k)/a+a/2)/(100*a)
                       for k in (23500,26500))
        assert all(q*aggregate(mp.mpf('.94')+i*mp.mpf('.005'))>0 for i in range(25))
        assert status=='NO_ROOT_DETECTED' and rootvalue=='null'
    for kind in ('INDEX_FUTURE','INDEX_OPTION'):
        for n in [0,100,200]:
            session=n*(173 if kind=='INDEX_OPTION' else 25012)
            terminal=100*(175 if kind=='INDEX_OPTION' else 25015)
            feasible=(n==100 and terminal==session) or (n>100 and session>terminal)
            row=next(r for r in result if r.startswith(f'nested {kind} {n} '))
            assert ('COMPARED true' in row)==feasible
            if not feasible: assert 'CONTRADICTORY_TRADE_WINDOWS withheld' in row
    assert any('close 1 PREMATURE_FINAL_CLOSE withheld' in r for r in result)
    # Signed symmetric three-leg portfolio factors as positive multiplier times
    # sign * (cosh(log(ratio)*d/w**2) - 1 - epsilon).
    for epsilon,sign,profile in data['minima']:
        for node in profile['profile']:
            u=mp.log(mp.mpf(node['ratio']))
            w=mp.mpf('.09')
            d=mp.mpf('.14')
            expected=sign*2*node['ratio']*mp.exp(-mp.mpf('.005')-(d/w)**2/2)*mp.npdf(u/w)/w
            expected*=mp.cosh(u*d/w**2)-1-mp.mpf(epsilon)
            test('extrema',node['gammaNotional'],expected)
        if epsilon>0:
            for side,solution in zip([-1,1],profile['roots'],strict=True):
                test('bracket',solution['ratio'],mp.exp(side*w*w*mp.acosh(1+mp.mpf(epsilon))/d))
                assert solution['type']=='CROSSING'
        else:
            assert profile['nearest'] is None
            if epsilon==0: assert profile['nearestCandidate']['type']=='TANGENCY_CANDIDATE'
            else: assert profile['nearZero']
    # Effective synthetic membership and divisor at the original determination.
    initial=next(r for r in result if r.startswith('close 0 '))
    assert 'COMPARED' in initial
    test('index level',float(initial.split()[3]),23937.25)
    print('admission',len(rows),'portfolios x 25 prices, 6 window, 2 close controls')

def worker(a,b):
    assert (a/'committed0.json').read_bytes()==(a/'committed1.json').read_bytes()
    assert json.loads((a/'committed3.json').read_text())['disposition']=='WITHDRAWN'
    initial=None
    for rep in [0,2]:
        read=lambda folder: json.loads((folder/f'committed{rep}.json').read_text())
        batch=read(a)
        original=read(b)
        capture=json.loads((a/(batch['digest']+'.json')).read_text())
        report=batch['reconstruction'].pop('analytics')
        assert batch['reconstruction']==original['reconstruction']
        assert capture.pop('analytics')==report['request']
        companion=json.loads((b/(original['digest']+'.json')).read_text())
        # The corrected captures name their own predecessor digest.
        capture.pop('predecessor',None)
        companion.pop('predecessor',None)
        assert capture==companion
        if rep==0: initial=report
        else:
            assert report['intervals'][0]==initial['intervals'][0]
            assert report['intervals']!=initial['intervals']
            assert report['relationships']!=initial['relationships']
        for f in capture['exchange']['frames']:
            for c in f['contracts']:
                if c['purpose']=='FINAL' or not c.get('session') or not c.get('window'): continue
                assert c['session']['instrument']==c['window']['instrument']
                for row in c['window']['venues']:
                    for full in c['session']['venues']:
                        if full['venue']==row['venue']:
                            du=full['units']-row['units']
                            dt=full['turnover']-row['turnover']
                            assert (du==dt==0) or (du>0 and dt>0)
        bars={r['id']:r for r in batch['reconstruction']['bars']}
        for row in report['intervals']:
            source=bars[row['bar']]
            if source['contract']['product']=='SPOT':
                assert 'VOLUME' not in row['observations'] and 'obv' not in row['technical']['values']
            if row['technical']:
                test('interval',row['technical']['action']['body'],source['close']-source['open'])
        for panel in report['profiles']:
            item=panel['session']
            if panel['frame']=='EXECUTIONS':
                prints=next(t['prints'] for t in capture['tape']['lanes']
                    if t['source']['target']['canonicalId']==panel['instrument'] and t['open']==item['start'])
                units=sum(t['units'] for t in prints)
                test('vwap',item['executionVwap'],sum(t['units']*t['price'] for t in prints)/units)
                rows=[(t['price'],t['units']) for t in prints]
                tpo=len({(t['at'][:16],math.floor(t['price']/item['binWidth'])) for t in prints})
            else:
                assert item['executionVwap'] is None
                subset=[r for r in bars.values() if r['frame']==panel['frame'] and r['contract']['canonicalId']==panel['instrument']
                        and r['session']==item['start']]
                rows=[(r['close'],r['volume']) for r in subset]
                tpo=sum(math.floor(r['high']/item['binWidth'])-math.floor(r['low']/item['binWidth'])+1 for r in subset)
            test('tpo',item['time']['total'],tpo)
            if not item['volume']: continue
            bins=collections.Counter()
            for price,qty in rows: bins[math.floor(price/item['binWidth'])]+=qty
            test('profile',item['volume']['poc'],min(k for k in bins if bins[k]==max(bins.values())))
            test('profile',item['volume']['total'],sum(bins.values()))
            assert bins=={m['bin']:m['quantity'] for m in item['volume']['levels']}
            keys=list(sorted(bins))
            shares=np.array([bins[k] for k in keys])/sum(bins.values())
            test('node',item['volume']['meanBin'],shares@keys)
            test('node',item['volume']['entropy'],stats.entropy(shares))
            test('node',item['volume']['concentration'],shares@shares)
            chosen={keys[np.argmax(shares)]}
            while sum(bins[k] for k in chosen)<math.ceil(.70*sum(bins.values())):
                adjacent={keys[i] for i,k in enumerate(keys) if k not in chosen and
                          (i and keys[i-1] in chosen or i<len(keys)-1 and keys[i+1] in chosen)}
                chosen.add(min(adjacent,key=lambda k:(-bins[k],k)))
            test('area',item['volume']['low'],min(chosen))
            test('area',item['volume']['high'],max(chosen))
        # A native alert can only use observations before its own event.
        for row in report['nativeAlerts']:
            if row['source']!='TRADE_SEQUENCE': continue
            events=next(t['prints'] for t in capture['tape']['lanes']
                if t['source']['target']['canonicalId']==row['instrument'])
            alert=next(v for v in row['alerts'] if v['field']=='VWAP_DISTANCE')
            history=[t for t in events if t['sequence']<int(row['observation'])]
            u=np.array([v['units'] for v in history])
            p=np.array([v['price'] for v in history])
            d=p-np.cumsum(u*p)/np.cumsum(u)
            test('baseline',alert['median'],np.median(d))
            test('baseline',alert['scale'],np.std(d,ddof=1))
        print('revision',rep,'bars',len(bars),'work',report['operations'],'sizes',
              {k:len(v) for k,v in report.items() if isinstance(v,list)},'measurements',
              collections.Counter(v['status'] for v in report['intervals']),
              collections.Counter(v['status'] for v in report['relationships']))

if __name__=='__main__':
    technical()
    measures()
    native()
    findings()
    if len(sys.argv)==4: worker(Path(sys.argv[2]),Path(sys.argv[3]))
    print('extension bytes',data['bytes'])
    for key,e in errors.items(): print(key,len(e),format(max(e),'.8g'))
    print('all comparisons',sum(map(len,errors.values())))
