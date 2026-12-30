"""Separate v2 validator, parent linkage and offline numeric comparisons."""
from pathlib import Path
from consumer import check,legacy,here,instant,verify
from jsonschema import Draft202012Validator,FormatChecker
from referencing import Registry,Resource
from collections import Counter
from statistics import stdev
from math import log,sqrt,isclose
import json,sys
assert __debug__
folder=Path(sys.argv[1])
verify(folder,'after')
v1=json.loads((legacy/'analytical-v1.schema.json').read_bytes())
spec=json.loads((here.parent/'analytical-v2.schema.json').read_bytes())
Draft202012Validator.check_schema(spec)
r=Registry().with_resource(v1['$id'],Resource.from_contents(v1))
guard=Draft202012Validator(spec,registry=r,format_checker=FormatChecker())
seen=Counter()
error=0.
total=0
def reconcile(a,b):
    global error,total
    error=max(error,abs(a-b))
    total+=1
    assert isclose(a,b,rel_tol=1e-11,abs_tol=1e-12),(a,b)
for file in sorted(folder.glob('v2-*.json')):
    payload=json.loads(file.read_bytes())
    first=next(guard.iter_errors(payload),None)
    assert not first,(list(first.path),first.message[:200])
    parent=check(payload['parent'])
    assert parent==json.loads((folder/file.name.replace('v2-','read-')).read_bytes())
    missing=set(payload['missing'])
    names={s['name'] for s in payload['values']}
    assert not names&missing and names|missing==set(spec['x-units'])
    facts={f['identity']:f['evidence'] for f in parent['observations'] if f['financialEvidence']}
    ids=set()
    for row in payload['values']:
        name=row['name']
        seen[name]+=1
        assert row['id'] not in ids and spec['x-units'][name]==row['unit']
        ids.add(row['id'])
        refs=[facts[k] for k in row['inputs']]
        assert all(instant(e.get('end',e.get('at')))<=instant(row['end']) for e in refs)
        assert instant(row['start'])<=instant(row['end'])<=instant(parent['market'])
        a=row['value']
        if name=='LOG_RETURN':reconcile(a,log(refs[0]['close'])-log(refs[1]['close']))
        if name=='OI_CHANGE':reconcile(a,refs[0]['oi']-refs[1]['oi'])
        if name=='BASIS':reconcile(a,refs[0]['close']-refs[1]['close'])
        if name in ('REALIZED','HISTORICAL'):
            seq=[log(b['close']/c['close']) for c,b in zip(refs,refs[1:])]
            reconcile(a,sqrt(sum(x*x for x in seq)) if name=='REALIZED' else stdev(seq))
        if name=='SPREAD':reconcile(a,refs[0]['asks'][0]['price']-refs[0]['bids'][0]['price'])
        if name=='TOP_IMBALANCE':
            x,y=[refs[0][s][0]['units'] for s in ['bids','asks']]
            reconcile(a,(x-y)/(x+y))
        if name=='SMA':reconcile(a,sum(x['close'] for x in refs[-3:])/3)
        if name=='PCR_OI':
            q=lambda side:sum(x['oi']*x['contract']['lotSize'] for x in refs if x['contract']['side']==side)
            reconcile(a,q('PE')/q('CE'))
    if 'closed' in file.name:assert parent['disposition']=='WITHDRAWN' and not names
    if 'WITHDRAWAL' in file.name:assert not names&{'TOP_IMBALANCE','SPREAD'}
assert len(list(folder.glob('v2-*.json')))==12
assert set(seen)>={'IV','GAMMA','LOG_RETURN','BASIS','SPREAD','TOP_IMBALANCE','HISTORICAL','REALIZED'}
print('metrics',dict(seen),'reconciled',total,'max absolute error',error)
for key in ('OI_ONLY','REORDER','PRIOR','DESYNC','CROSSED','SHOCK','OFF_TICK','FRACTIONAL_OI'):
    data=json.loads((folder/('HYBRID-'+key+'.json')).read_bytes())['authority']
    price=data['prices'][0]
    assert price['status']==('INCOMPATIBLE_PRICE_CUT' if key=='DESYNC' else 'INVERTED')
    assert price['premium']==(151 if key=='OFF_TICK' else 450 if key=='SHOCK' else 150)
    if key in ('CROSSED','SHOCK'):assert price['bookStatus']!='SAME_PACKET'
    oi=data['fields'][3]['selected']['fact']
    assert oi['fields']['OI']==(900 if key in ('OI_ONLY','REORDER') else 0)
    assert oi['source']['provider']==('KITE' if key=='FRACTIONAL_OI' else 'DHAN')
    print(key,price['status'],price['premium'],price['bookStatus'],oi['source']['provider'],oi['fields']['OI'])

previous=None
for i,(source,premium,book) in enumerate([('DHAN',150,'SAME_PACKET'),('DHAN',450,'MISSING'),
                                          ('KITE',151,'MISSING'),('DHAN',150,'SAME_PACKET')]):
    data=json.loads((folder/f'HYBRID-FLOW{i}.json').read_bytes())
    at=instant(data['market'])
    assert previous is None or previous<at
    previous=at
    fields=data['authority']['fields']
    for d in fields:
        if d.get('selected'):assert d['selected']['fact']['source']['provider']==source
    mark,=data['authority']['prices']
    assert mark['status']=='INVERTED' and (mark['premium'],mark['bookStatus'])==(premium,book)
    print(data['market'],source,premium,book,mark['mark']['iv']['impliedVolatility'])
