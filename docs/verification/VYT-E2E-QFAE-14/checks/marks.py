"""Direct normal-CDF inversion by bisection, deliberately separate from Brent and the QFAE normal kernel."""
import json, sys, math
from pathlib import Path
root=Path(sys.argv[1])
def load(label):
    return json.loads((root/(label+'.json')).read_text())['authority']
checks=0
maxima=[0.0]*4
for f in root.glob('*.json'):
    if not f.stem.startswith(('authority-','KITE_ONLY-','DHAN_ONLY-','HYBRID-')):continue
    a=load(f.stem)
    selected={o['id']:o['selected']['fact'] for o in a['fields'] if o.get('selected')}
    for p in a['prices']:
        assert p['status']=='INVERTED'
        b=p['mark']
        fixed=f.stem=='HYBRID-L20'
        c=selected[p['option']]['fields']['PRICE']
        x=selected[p['future'] if fixed else p['spot']]['fields']['PRICE']
        T=21/365
        r=0.061
        q=r if fixed else 0.014
        k=25000
        def CDF(z):return math.erfc(-z/math.sqrt(2))/2
        def call(s,v):
            w=v*math.sqrt(T)
            d=(math.log(s/k)+(r-q)*T)/w+w/2
            return s*math.exp(-q*T)*CDF(d)-k*math.exp(-r*T)*CDF(d-w)
        lo,hi=0.,8.
        for _ in range(80):
            v=(lo+hi)/2
            if call(x,v)<c:lo=v
            else:hi=v
        h=0.25
        delta=(call(x+h,v)-call(x-h,v))/(2*h)
        gamma=(call(x+h,v)-2*call(x,v)+call(x-h,v))/(h*h)
        g=b['inversionCheck']['greeks']
        expected=[v,c,delta,gamma]
        actual=[b['iv']['impliedVolatility'],b['inversionCheck']['price'],g['delta'],g['gamma']]
        for j,(ref,value,limit) in enumerate(zip(expected,actual,[1e-8,1e-6,1e-7,1e-8])):
            error=abs(ref-value)
            maxima[j]=max(maxima[j],error)
            assert error<=limit,(f.stem,j,error,limit)
            checks+=1
assert checks==92
for k,status in dict(L5='SAME_PACKET',L20='SAME_PACKET',L200='SAME_PACKET',DELAYED='SAME_PACKET',
    WITHDRAWAL='BOOK_WITHDRAWN',SINGLE='BOOK_WITHDRAWN',ISOLATED='BOOK_WITHDRAWN',RESTORE='SAME_PACKET',
    STALE='STALE',DISJOINT='DISJOINT',UNRELATED='SAME_PACKET',ABSENT_BY_MODE='ABSENT_BY_MODE',
    PROVIDER_UNAVAILABLE='PROVIDER_UNAVAILABLE',INVALID='INVALID_RANK_OR_ORDER',CORRECTION='UNRESOLVED_UPDATE',
    ONE_SIDE='EMPTY_SIDE').items():
    a=load('HYBRID-'+k)
    assert a['prices'][0]['bookStatus']==status
    if status not in ('DISJOINT','SAME_PACKET'): assert a['fields'][-1]['selected'] is None
    assert [f['selected']['fact']['fields'][f['group']] for f in a['fields'][3:5]]==[0,10]
for k,expected in [('HEAD','DDD'),('PRICE_REVOKE','KDD'),('PRICE_RESTORE','DDD'),('OI_REVOKE','DKD'),('OI_RESTORE','DDD')]:
    a=load('authority-'+k)
    assert ''.join(d['selected']['fact']['source']['provider'][0] for d in a['fields'][2:5])==expected
    assert all(d['change'] is None for d in a['fields'])
print('checked',checks,'max IV, price, delta, gamma',maxima,'book 16 authority 5')
