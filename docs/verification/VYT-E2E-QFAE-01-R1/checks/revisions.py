"""Reconcile upstream physical attempts, analytical grants and private revisions, offline only."""
import calendar
from collections import defaultdict, Counter
from datetime import datetime
from decimal import Decimal
import json
import math
from pathlib import Path
import re
import sys

assert __debug__
root = Path(sys.argv[1])

def ns(stamp):
    m = re.fullmatch(r'(.{19})(?:[.]([0-9]{1,9}))?(Z|[+-][0-9]{2}:[0-9]{2})',stamp)
    assert m,stamp
    instant = datetime.fromisoformat(m[1]+m[3])
    return calendar.timegm(instant.utctimetuple()) * 10**9 + int((m[2] or '').ljust(9,'0'))

def read(suffix):
    path, = root.glob('*'+suffix+'.json')
    return json.loads(path.read_text(encoding='utf8'),parse_float=Decimal)

def value(event,price,volume,oi):
    assert event['formula']=='realized-window-v3'
    assert event['effect']=='REPLACE' and event['status']=='RECALCULATED'
    versions = event['run']['versions']
    row = versions[1] if price==102 else versions[2]
    if price!=102:
        assert row['id']==event['notice']['id']
    assert (row['oi'],row['bar']['close'],row['bar']['volume'])==(oi,price,volume)
    if price in (102,105):
        assert tuple(row['bar'][k] for k in ('open','high','low'))==((100,110,90) if price==102 else (99,112,88))
    assert row['bar']['instrumentToken']==50001 and row['frame']=='ONE_MINUTE'
    x = event['run']['result']['intradayRealizedVariance']
    y = math.log(float(price)/100)**2+math.log(104/float(price))**2
    assert abs(float(x)-y)<1e-14
    return x

source = read('mbdc.market.notice.v1')
attempts = Counter(v['id'] for v in source)
assert len(source)==6 and len(attempts)==3 and set(attempts.values())=={2}
for key in attempts:
    a,b=[v for v in source if v['id']==key]
    assert a==b
changes = read('v1-revisions')
seen, windows, other = set(),defaultdict(list),set()
for e in changes:
    assert e['schemaVersion']==1 and e['liveEligible'] is False
    assert e['revisionId'] not in seen
    seen.add(e['revisionId'])
    assert ns(e['knowledgeCut'])<=ns(e['calculatedAt'])<=ns(e['durableAvailability'])
    if e['family']!='WINDOW':
        assert e['effect']=='WITHDRAW' and e['status']=='WITHDRAWN'
        assert e['notice']['kind']=='COVERAGE_UNCONFIRMED'
        assert e['predecessor']==e['target']==e['original']['eventId']
        assert e['target'] not in other
        other.add(e['target'])
        continue
    chain=windows[e['target']]
    assert e['predecessor']==(chain[-1]['revisionId'] if chain else None)
    if chain:
        assert e['original']==chain[0]['original']
        assert ns(e['knowledgeCut'])>=ns(chain[-1]['knowledgeCut'])
        info=e['notice']
        pos=info['position']
        row=source[pos['physical_offset']]
        assert pos['partition_id']==0 and pos['topic']=='mbdc.market.notice.v1'
        assert row['id']==info['id']==pos['event_key'] and row['root']==info['root']
        assert row['review']==info['approval'] and row['review']['actor']!=row['review']['submitter']
        assert ns(row['availableAt'])<=ns(e['knowledgeCut'])
    chain.append(e)
assert len(windows)==2 and sorted(map(len,windows.values()))==[3,4]
for target,chain in windows.items():
    original, pending, revised, *terminal = chain
    value(original,102,5000,0)
    assert pending['status']=='WITHHELD' and pending['effect']=='WITHDRAW' and pending['notice']['grant'] is None
    info=revised['notice']
    grant=info['grant']
    assert info['id']==pending['notice']['id']==grant['event_key']
    assert grant['actor']!=info['approval']['actor'] and grant['plan_id']==target and grant['verdict']=='APPROVE'
    assert grant['wire_digest']==info['sourceDigest'] and grant['plan_digest']==original['original']['calculationConfigHash']
    assert ns(grant['recorded_at'])<=ns(revised['knowledgeCut'])
    if terminal:
        assert info['kind']=='HISTORY'
        end,=terminal
        assert end['status']=='WITHDRAWN' and end['effect']=='WITHDRAW'
        assert end['notice']['parent']==info['id'] and end['notice']['root']==info['root']
        result=value(revised,105,5015,7)
    else:
        assert info['kind']=='QUARANTINE'
        assert source[info['position']['physical_offset']]['bar']['tickCount']==2
        result=value(revised,Decimal('105.05'),45,0)
    print(info['kind'],len(chain),'decisions, variance',result)
if other:
    assert other=={v['eventId'] for key in ('v2-chain','v2-contract') for v in read(key)}
    assert len(other)==10
print('source attempts',len(source),'identities',len(attempts),'logical effects',len(seen),'gap withdrawals',len(other))
