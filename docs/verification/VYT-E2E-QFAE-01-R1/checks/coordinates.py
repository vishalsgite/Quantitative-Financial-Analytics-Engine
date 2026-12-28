"""Compare matched cash and futures coordinates against independent 50-digit derivatives.
Supply RequestFixture input with far ATM 6, the packaged QFAE JAR and a new scratch directory.
"""
from datetime import datetime, timedelta
import base64
from pathlib import Path
import copy
import json
import sys
import subprocess
import mpmath as mp
assert __debug__
source, jar, work = map(Path, sys.argv[1:])
work.mkdir()
raw=json.loads(source.read_text())
mp.mp.dps=50

def launch(req, name, succeeds=True):
    inp,out=work/(name+'.json'),work/(name+'-out.json')
    inp.write_text(json.dumps(req))
    p=subprocess.run(['java','-Xmx240m','-Dloader.main=com.qfae.ingestion.shadow.ResearchBatch',
                      '-cp',jar,'org.springframework.boot.loader.launch.PropertiesLauncher',inp,out],
                     stderr=subprocess.PIPE)
    if succeeds:
        assert p.returncode==0,p.stderr[-700:]
        result=json.loads(out.read_text())
        assert result['servingEligible'] is False
        return result
    assert p.returncode!=0 and not out.exists() and b'IllegalArgumentException' in p.stderr,(name,p.stderr[-700:])

def attempt(back,forward):
    req=copy.deepcopy(raw)
    req['legs']=req['legs'][6*back:6*back+6]
    if forward:
        req['model']='BLACK_76'
        item=copy.deepcopy(req['inputs'][0])
        future=copy.deepcopy(req['references']['entries'][6*back+1])
        cid='00000000-0000-4000-8000-000000000800'
        future['binding'].update(canonicalId=cid,providerToken=800,symbol='MATCHED',product='FUTURE',side=None,strike=None)
        item['position'].update(offset=21,key=cid)
        wire=json.loads(base64.b64decode(item['envelope']))
        wire['metadata'].update(instrumentToken=800,canonicalInstrumentId=cid,eventId=cid)
        v=wire['payload']
        v.update(instrumentToken=800,lastTradedTimestamp=v['exchangeTimestamp'],openInterest=0)
        item['envelope']=base64.b64encode(json.dumps(wire).encode()).decode()
        req['inputs'].append(item)
        req['references']['entries'].append(future)
        for leg in req['legs']:
            leg['coordinate']=cid
    return req

def reference(K,sign,T,forward,premium,mark):
    cdf=lambda x:mp.erfc(-x/mp.sqrt(2))/2
    def price(x,t,r,v):
        f=x if forward else x*mp.exp(r*t)
        w=v*mp.sqrt(t)
        a=mp.log(f/K)/w+w/2
        return sign*mp.exp(-r*t)*(f*cdf(sign*a)-K*cdf(sign*(a-w)))
    low,high=mp.mpf('.00001'),mp.mpf(5)
    for _ in range(120):
        s=(low+high)/2
        if price(100,T,0,s)<premium:
            low=s
        else:
            high=s
    inv=mark['inversion']
    assert inv['status']=='CONVERGED' and abs(mp.mpf(str(inv['impliedVolatility']))-s)<1e-9
    assert abs(mp.mpf(str(mark['observedPremium']))-premium)<mp.mpf('1e-13')
    fit=mark['marketCalibratedReprice']
    assert abs(mp.mpf(str(fit['price']))-premium)<1e-9
    # Use independent implied volatility, including its small difference from the production root.
    def derivative(*order):
        return mp.diff(price,(mp.mpf(100),T,mp.mpf(0),s),order)
    expected=dict(delta=derivative(1,0,0,0),gamma=derivative(2,0,0,0),theta=-derivative(0,1,0,0),
                  vega=derivative(0,0,0,1),rho=derivative(0,0,1,0),vanna=derivative(1,0,0,1),
                  volga=derivative(0,0,0,2),charm=-derivative(1,1,0,0))
    return max(float(abs(mp.mpf(str(fit['greeks'][k]))-y)/max(1,abs(y))) for k,y in expected.items())

errors=[]
for back in range(2):
    pair=[]
    for forward in (False,True):
        req=attempt(back,forward)
        name=('forward' if forward else 'cash')+str(back)
        live=launch(req,name)
        cold=launch(req,name+'-cold')
        assert live==cold
        values=live['valuations']
        assert len(values)==6
        pair.append(values)
        date=datetime.fromisoformat('2026-12-29T10:00:00Z')+timedelta(days=7*back)
        T=mp.mpf((date-datetime.fromisoformat('2026-12-10T04:18:00Z')).total_seconds())/31536000
        for i,v in enumerate(values):
            K=95+i//2*5
            sign=1 if i%2==0 else -1
            assert v['inputQuality']=='ACCEPTED' and v['input']['model']==req['model']
            assert v['option']['instrument']['canonicalId']==req['legs'][i]['contract']
            assert v['input']['strike']==K and v['input']['call']==(sign==1)
            if forward:
                assert v['context']['body']['openInterest']==0
            for side,adjust in [('MID','0'),('BID','-0.05'),('ASK','0.05')]:
                premium=5+back+sign*(100-K)/mp.mpf(2)+mp.mpf(adjust)
                errors.append(reference(K,sign,T,forward,premium,v['calibrations'][side]))
    for cash,future in zip(*pair):
        for side in ('BID','MID','ASK'):
            a,b=[v['calibrations'][side] for v in (cash,future)]
            assert abs(a['inversion']['impliedVolatility']-b['inversion']['impliedVolatility'])<1e-10
            assert a['marketCalibratedReprice']['greeks']['rho']!=b['marketCalibratedReprice']['greeks']['rho']

# Reject a monthly future substituted for a different expiry, and a fresh receipt of a stale last trade.
req=attempt(0,True)
req['legs']=copy.deepcopy(raw['legs'][6:])
for leg in req['legs']:
    leg['coordinate']=req['inputs'][-1]['position']['key']
launch(req,'different-maturity',False)
req=attempt(1,True)
wire=json.loads(base64.b64decode(req['inputs'][-1]['envelope']))
wire['payload']['lastTradedTimestamp']='2026-12-10T04:17:50Z'
req['inputs'][-1]['envelope']=base64.b64encode(json.dumps(wire).encode()).decode()
launch(req,'old-trade',False)
assert len(errors)==72 and max(errors)<1e-8, max(errors)
print('four parsed cold pairs, 72 matched side prices and inversions, 576 Greeks, two refusals, max scaled error',max(errors))
