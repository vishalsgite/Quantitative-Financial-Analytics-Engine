"""Compare independently read SQL to committed broker documents and recompute Dhan typed values.
The input files must be from the same synthetic run. Only field counts are published.
"""
import csv,json,sys
from decimal import Decimal
from pathlib import Path
from collections import Counter

assert __debug__
review,query,matrix,output=map(Path,sys.argv[1:])
def decode(text):
    return json.loads(text,parse_float=Decimal,parse_int=Decimal)

def read(s):
    f,=review.glob('*'+s+'.json')
    return decode(f.read_text(encoding="utf8"))

def identical(x,y):
    # Explicit null, missing, boolean, numeric and text are different states.
    # jsonb can reformat a number. Compare exact mathematical decimals and array order.
    assert type(x) is type(y),(type(x),type(y))
    if type(x) is dict:
        assert x.keys()==y.keys()
        for k,v in x.items():identical(v,y[k])
    elif type(x) is list:
        assert len(x)==len(y)
        for a,b in zip(x,y):identical(a,b)
    else:assert x==y

def expected_side(which,levels,requested,receipt,stale=None):
    return dict(side=which,requested=Decimal(requested),receipt=receipt,staleAt=stale,
                levels=[dict(rank=Decimal(index),price=item['price'],units=item['quantity'],
                             orders=item.get('orders',item.get('orderCount')))
                        for index,item in enumerate(levels,1)])

def reference(d):
    assert d['provider']=='DHAN' and d['analyticsEligible'] is False
    item=d['binding'] or {}
    key=item.get('key',{})
    tick=d['observations'][0] if d['observations'] else {}
    fields=tick.get('fields',{})
    clocks=tick.get('clocks',{})
    data=d['data']
    sides=[]
    if d['product'].startswith('DEPTH_'):
        side=data['side']
        cap=data['capacity']
        assert d['product']==f'DEPTH_{cap}_{side}'
        sides.append(expected_side(side,data['levels'],cap,d['receipt'],data['staleAt']))
    elif fields:
        for side in ['BID','ASK']:
            book=fields.get(side+'S',{}).get('levels')
            if book is not None:sides.append(expected_side(side,book,5,d['receipt']))
    return dict(delivery=d['delivery'],product=d['product'],master=d['master'],source=d['sourceId'],
                session=d['tradingDate'],canonical=item.get('canonical'),segment=key.get('segment'),
                securityId=key.get('securityId'),mapping=item.get('version'),receipt=d['receipt'],
                known=clocks.get('knownAt',d['receipt']),lastTrade=clocks.get('lastTrade'),
                price=fields.get('PRICE',{}).get('number'),oi=fields.get('OI',{}).get('number'),
                volume=fields.get('VOLUME',{}).get('number'),vendor=None,sides=sides,
                observations=d['observations'],nativeData=data)

def leaves(x,k=''):
    if type(x) is dict:
        for key,value in x.items():yield from leaves(value,(k+'.' if k else '')+key)
    elif type(x) is list:
        for e in x:yield from leaves(e,k+'[]')
    else:yield k,x

planned={}
typed={}
seen=Counter()
for name,route in [('fixture.dhan','dhan'),('fixture.wide','wide')]:
    for e in read(name):
        k='dhan/'+e['delivery']
        assert k not in planned
        planned[k]=(route,e)
        typed[k]=reference(e)
        seen[e['product']]+=1
assert seen==Counter(FULL=10,LAST_PRICE=2,OI_ONLY=1,DISCONNECT=1,
                     DEPTH_20_BID=2,DEPTH_20_ASK=1,DEPTH_200_BID=2,DEPTH_200_ASK=1)
attempts=Counter()
# Notice-topic capture precedes the independently acknowledged gap injection.
reviews=read('notice.v1')
gap=read('gap')
assert len(reviews)==6 and gap['kind']=='COVERAGE_UNCONFIRMED'
for notice in [*reviews,gap]:
    k=notice['id']
    attempts[k]+=1
    group={'HISTORY':'history','QUARANTINE':'quarantine','COVERAGE_UNCONFIRMED':'interruption'}[notice['kind']]
    if k in planned:identical(notice,planned[k][1])
    planned[k]=(group,notice)
    typed[k]=notice
assert sorted(attempts.values())==[1,2,2,2] and len(planned)==24,attempts
assert attempts[gap['id']]==1
count=Counter()
missing=Counter()
components=Counter()
for line in query.read_text(encoding='utf-8-sig').splitlines():
    if not line.strip():continue
    row=decode(line)
    k=row['id']
    group,d=planned.pop(k)
    identical(d,decode(row['wire']))
    identical(d,row['body'])
    identical(typed.pop(k),row['evidence'])
    for path,val in leaves(d):
        if val is None:missing[group,path]+=1
        else:count[group,path]+=1
    components[group]+=1
assert not planned and not typed
with matrix.open(encoding='utf8') as f:
    src=list(csv.DictReader(f,delimiter='\t'))
assert len(src)==1055
with output.open('x',encoding='utf8',newline='') as f:
    w=csv.writer(f,delimiter='\t',lineterminator='\n')
    w.writerow(['id','route','path','nonnull_matches','explicit_null_matches'])
    n=0
    for row in src:
        pair=row['source'],row['path']
        if not row['id'].startswith('PATH-') or not (count[pair] or missing[pair]):continue
        w.writerow([row['id'],*pair,count[pair],missing[pair]])
        n+=1
print('SQL vs committed consumer and separate acknowledged gap',components,'paths',n,
      'all scalar checks',sum(count.values()),'null checks',sum(missing.values()))
