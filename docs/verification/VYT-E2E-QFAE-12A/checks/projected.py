"""Separate assertions over raw bytes read back by the committed Kafka / SQL witness."""
from pathlib import Path
from hashlib import sha256
from decimal import Decimal
import json,sys
assert __debug__
root=Path(sys.argv[1])
for name in ['bridge','expiry','law','research']:
    directory=root/name
    raw=[p.read_bytes() for p in sorted(directory.glob('committed*.json'))]
    assert len(raw)>=4 and raw[0]==raw[1]
    records=[json.loads(p,parse_float=Decimal) for p in raw[1:]]
    assert records[-1]['disposition']=='WITHDRAWN'
    assert len({r['digest'] for r in records})==len(records)
    for r in records:
        assert r['digest']==sha256((directory/(r['digest']+'.json')).read_bytes()).hexdigest()
    for left,right in zip(records,records[1:]):
        assert left['digest']==right['predecessor'] and left['knowledge']<right['knowledge']
    a,b=(r['reconstruction'] for r in records[:2])
    if name=='bridge':
        assert [p['reason'] for p in records[0]['authority']['fields']]==['PREFERRED','PREFERRED']
        assert [p['reason'] for p in records[1]['authority']['fields']]==['FALLBACK','PREFERRED']
        assert not a['withheld'] and b['withheld']=={'2':'REVOKE'}
        assert len(a['bars'])==len(b['bars'])==120
        assert sum(i==j for i,j in zip(a['bars'],b['bars']))==112
    if name=='expiry':
        for r,value in [(a,-9750),(b,-9815)]:
            expired,calendar=r['research']['cuts'][0]['packages']
            assert expired['status']=='SETTLED' and not expired['stresses'] and not expired['jointOptionValues']
            ledger=r['portfolio']['results'][0]['ledger']
            assert ledger['realized']==value and ledger['incurred']==11 and ledger['afterIncurred']==value-11
            assert calendar['status']=='PARTIALLY_SETTLED' and calendar['stresses'] and calendar['jointOptionValues']
        assert 'kafkaCommitUs=' in (directory/'interrupted.log').read_text()
    if name=='law':
        x,y=[r['research']['cuts'][0]['packages'][0] for r in (a,b)]
        assert x['source']!=y['source'] and x['stresses']==y['stresses']
        shock=x['stresses'][-1]
        assert shock['status']=='REPRICED'
        assert abs(shock['activeOptions'][0]['modelPrice']-Decimal('178.8723756507897517'))<Decimal('1e-8')
    if name=='research':
        assert all(k in a for k in 'bars chains positioning liquidity volatility exposure exchange analytics portfolio research'.split())
    print(name,len(records),'revisions with withdrawal, duplicate bytes identical',list(map(len,raw)))
