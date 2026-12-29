"""Run against the same rehearsal's two committed acquisition captures and SQL export."""
import sys, json
from pathlib import Path
from decimal import Decimal
from collections import Counter
from datetime import datetime as dt

assert __debug__
out, query = map(Path,sys.argv[1:])
review = out/'review'
# Inherit R2's independent exact type, decimal, field membership and rank controls.
source = (Path(__file__).resolve().parents[2]/'VYT-E2E-QFAE-01-R2/checks/readback.py').read_text(encoding='utf8')
exec(source[source.index('def decode('):source.index('attempts=Counter()')])
assert len(planned)==20
counts = Counter()
paths = set()
plans = set()
for line in query.read_text(encoding='utf-8-sig').splitlines():
    row = decode(line)
    k = row['id']
    group,original = planned.pop(k)
    identical(original,decode(row['wire']))
    identical(original,row['body'])
    saved = row['evidence']
    e = typed[k]
    identical(e,{field:saved[field] for field in e})
    for path,value in leaves(original):
        paths.add((group,path))
        counts['null' if value is None else 'nonnull'] += 1
    assert saved['providerMode']=='HYBRID' and saved['decisions']==dict(status='NO_DATED_LINK',groups=[])
    assert dt.fromisoformat(saved['consumerReceivedAt'])>=dt.fromisoformat(e['known'])
    plans.add(saved['providerPlan'])
    f = saved['financial']
    deny = original['product']=='DISCONNECT'
    assert f['disposition']==('DENIED_806' if deny else 'REFERENCE_ONLY')
    if deny: assert original['data']['reason']==806 and f['disconnectReason']==806
    for a,b in [('product','product'),('delivery','delivery'),('generation','source'),
                ('receipt','receipt'),('available','known'),('lastTrade','lastTrade')]:
        identical(f[a],e[b])
    fields,clocks = {},{}
    for obs in original['observations']:
        t = obs['clocks']
        for name,item in obs['fields'].items():
            if item.get('number') is not None:fields[name]=item['number']
            clocks[name] = ('LAST_TRADE' if name=='LAST_QUANTITY' and t.get('lastTrade')
                else 'EXCHANGE' if t.get('exchange')
                else 'LAST_TRADE' if name=='PRICE' and t.get('lastTrade') else 'RECEIPT_ONLY')
    identical(f['clocks'],clocks)
    identical(f['fields'],fields)
    counts['numbers'] += len(fields)
    counts['clocks'] += len(clocks)
    if e['product']=='OI_ONLY':
        assert fields=={'OI':Decimal(0)} and e['price'] is None and e['volume'] is None
    if group=='wide':
        assert max(level['units'] for side in e['sides'] for level in side['levels'])==4294967295
    if len(e['sides'])==2:
        d = f['display']
        assert d and d['requested']==5
        bids,asks = [side['levels'] for side in e['sides']]
        assert d['mid']==(bids[0]['price']+asks[0]['price'])/2
        for side,levels in [('bids',bids),('asks',asks)]:
            assert d[side]['displayed']==sum(level['units'] for level in levels)
            left,cost = Decimal(20),Decimal(0)
            for level in levels:
                filled = min(left,level['units'])
                left -= filled
                cost += filled*level['price']
            assert d[side]['unfilled']==left and abs(d[side]['vwap']-cost/(20-left))<Decimal('1e-15')
        counts['books'] += 1
    else:assert f['display'] is None
assert len(plans)==1 and len(plans.pop())==64 and not planned
print('SQL wire/body and typed acquisition',seen,'paths',len(paths),counts)
