"""Independent private wire verifier. Never enables downstream use."""
import hashlib,json,math,runpy,sys
from decimal import Decimal as D
from pathlib import Path
from statistics import NormalDist
from datetime import datetime
from jsonschema import Draft202012Validator,FormatChecker
assert __debug__
here=Path(__file__).resolve().parent
legacy=here.parents[1]/'VYT-E2E-QFAE-14'
v1=runpy.run_path(str(legacy/'checks/consumer.py'))['check']
def instant(s):
    # preserve the nanoseconds discarded by datetime
    import re
    f=re.search(r'\.(\d+)',s)
    return datetime.fromisoformat(s),int((f.group(1)+'000000000')[:9]) if f else 0
def check(doc,decision=None):
    v1(doc)
    assert instant(doc['available'])>=instant(doc['knowledge'])
    assert instant(doc['market'])<=instant(doc['knowledge'])<=instant(doc['asOf'])
    assert all(instant(doc['available'])>=instant(doc['delivery'][k]) for k in ('projected','calculated','acknowledged'))
    if decision: assert max(instant(doc[k]) for k in ('available','asOf'))<=instant(decision)
    seen={}
    approved=doc['disposition']=='RECONSTRUCTED' and doc['permissionJournal']
    for row in doc['observations']:
        e=row['evidence']
        use=row['usage']
        if not row['financialEvidence']:
            assert use in ('UNAVAILABLE','WITHDRAWN')
            assert not {'fields','inversion','greeks','close','oi','volume','asks','bids'} & e.keys()
            continue
        assert approved
        if use=='DERIVED':
            assert e['contract']['underlyingId']==doc['underlying'] and e['expected']==e['present']>0
            assert instant(e['start'])<instant(e['end'])<=instant(doc['market'])
            assert e['low']<=min(e['open'],e['close'])<=max(e['open'],e['close'])<=e['high']
            continue
        if use=='OBSERVED':
            g=e['group']
            target=e['target']
            assert target['specVersion'] and target['tickSize']>0 and e['permission']
            assert e['clock']==('LAST_TRADE' if g=='TRADE' else 'EXCHANGE')
            assert e['marketCut']==doc['market'] and e['knowledgeCut']==doc['knowledge']
            assert instant(e['at'])<=instant(e['receipt'])<=instant(e['known'])<=instant(doc['knowledge'])
            assert instant(e['at'])<=instant(doc['market'])
            if target['product']=='SPOT':assert g=='PRICE' and target['canonicalId']==doc['underlying']
            else: assert target['lotSize']>0 and target['expiry']
            if g=='BOOK':
                assert e['fields']=={} and e['depth'] in (5,20,200)
                assert e['bids'][0]['price']<e['asks'][0]['price']
            else:
                assert list(e['fields'])==[g]
                n=D(str(e['fields'][g]))
                if g in ('OI','VOLUME'):assert 0<=n<2**63 and n==int(n)
                else:assert g in ('PRICE','TRADE') and n>0 and not n%D(str(target['tickSize']))
            seen[row['identity']]=e
            continue
        assert use=='MODEL_ESTIMATE' and e['method']=='exchange-last-private-v1'
        p=e['parameters']
        iv=e['inversion']
        fixed=p['model']=='BLACK_76'
        assert fixed or p['model']=='BLACK_SCHOLES_MERTON'
        assert fixed==bool(e.get('future'))
        products={'option':'OPTION','spot':'SPOT'}
        if fixed: products['future']='FUTURE'
        assert len(set(e[k] for k in products))==len(products)
        for k,prod in products.items():
            assert e[k] in seen
            leaf=seen[e[k]]
            assert leaf['group']=='PRICE' and leaf['unit']=='INR' and leaf['target']['product']==prod
            assert all(leaf[a]==seen[e['option']][a] for a in ['at','policy','mode'])
            assert leaf['target']['exchange']==seen[e['option']]['target']['exchange']
            assert leaf['source']['session']==seen[e['option']]['source']['session']
        option=seen[e['option']]
        terms=option['target']
        assert terms['canonicalId']==e['instrument'] and terms['expiry']==e['expiry'][:10]
        if fixed: assert seen[e['future']]['target']['expiry']==terms['expiry'] and p['yield']==0
        assert terms['side']==('CE' if p['call'] else 'PE') and terms['strike']==p['strike']>0
        assert p['underlying']==seen[e['future' if fixed else 'spot']]['fields']['PRICE']>0
        assert iv['targetPremium']==option['fields']['PRICE']>0
        t=p['time']
        def ns(x):
            dt,frac=instant(x)
            return int(dt.replace(microsecond=0).timestamp())*10**9+frac
        assert t>0 and math.isclose(t,(ns(e['expiry'])-ns(doc['market']))/(365*86400*1e9),rel_tol=3e-15)
        sig=iv['impliedVolatility']
        assert sig>=0 and iv['status']==('CONVERGED' if sig else 'ZERO_VOL_LIMIT')
        x=p['underlying']
        k=p['strike']
        f=x if fixed else x*math.exp((p['rate']-p['yield'])*t)
        a=1 if p['call'] else -1
        v=sig*math.sqrt(t)
        payoff=max(a*(f-k),0)
        if v:
            z=math.log(f/k)/v+v/2
            cdf=NormalDist().cdf
            payoff=a*(f*cdf(a*z)-k*cdf(a*(z-v)))
        expected=payoff*math.exp(-p['rate']*t)
        assert abs(expected-iv['repricedPremium'])<1e-8
        assert abs(expected-iv['targetPremium']-iv['finalPriceResidual'])<1e-8
    return doc

def verify(directory,phase):
    values={}
    for source in sorted(directory.glob('read-*.json')):
        name=source.stem[5:]
        doc=check(json.loads(source.read_bytes()))
        raw=(directory/(name+'.json')).read_bytes()
        assert hashlib.sha256(raw).hexdigest()==doc['resultHash']
        assert hashlib.sha256((directory/(doc['digest']+'.json')).read_bytes()).hexdigest()==doc['digest']
        committed=json.loads(raw)
        assert all(doc[k]==committed[k] for k in ('series','digest','market','knowledge','revision','cause','predecessor','disposition'))
        if doc['disposition']=='WITHDRAWN':
            assert not any(r['financialEvidence'] for r in doc['observations'])
            values[name]=''
            continue
        # Match every public numeric group to its immutable authority or historical bar.
        parents={f['id']:f for f in committed['authority']['fields']}
        bars={f['id']:f for f in committed['reconstruction']['bars']}
        providers=[]
        for r in doc['observations']:
            e=r['evidence']
            if r['usage']=='OBSERVED':
                f=parents[r['identity']]
                assert f['target']==e['target'] and f['group']==e['group'] and f['selected']['grant']==e['permission']
                fact=f['selected']['fact']
                assert all(e[k]==fact[k] for k in ('clock','at','known','receipt','position','delivery','fields','depth'))
                assert all(v==fact['source'][k] for k,v in e['source'].items())
                if e['group']=='BOOK': assert e['bids']==fact['bids'] and e['asks']==fact['asks']
                providers.append(e['source']['provider'][0])
            elif r['usage']=='DERIVED':
                assert all(bars[r['identity']][k]==v for k,v in e.items())
            elif r['usage']=='MODEL_ESTIMATE':
                p,=committed['authority']['prices']
                assert e['parameters']==p['mark']['input']
                assert all(p['mark']['iv'][k]==v for k,v in e['inversion'].items())
                assert p['mark']['inversionCheck']['greeks']==e['greeks']
        values[name]=''.join(providers[2:5])
    for action in ('REVOKE','DENIED_806','DENY','EXPIRED','OUTAGE'):
        for n in (-1,0,1):
            k=f'authority-{action}_{n}'
            print(k,values[k],values[k+'_RESTORED'])
            assert values[k]==('KDD' if n<0 or (n==0 and phase=='after') else 'DDD')
            assert values[k+'_RESTORED']=='DDD'
    assert values['same']=='KDD' and values['later']=='KKK'
    print('committed/projection/receipt',len(values),'same',values['same'],'later',values['later'])
if __name__=='__main__':verify(Path(sys.argv[1]),sys.argv[2])
