"""Compare all original QFAE-04 outputs and inputs across matched packaged runs."""
import sys,json
from pathlib import Path
def read(path):return json.loads(path.read_bytes())
left,right=map(Path,sys.argv[1:3])
for i in range(4):
    a,b=[read(folder/f'committed{i}.json') for folder in (left,right)]
    for key in ['series','view','market','knowledge','revision','cause','disposition']:
        assert a[key]==b[key],key
    if i==3:
        assert a['reconstruction']==b['reconstruction']==None
        continue
    aa=read(left/(a['digest']+'.json'))
    bb=read(right/(b['digest']+'.json'))
    assert aa['slices']==bb['slices'] and aa['references']==bb['references']
    aa.pop('predecessor')
    bb.pop('predecessor')
    bb['policy'].pop('positioning')
    assert aa==bb
    r=b['reconstruction']
    p=r.pop('positioning')
    assert r==a['reconstruction']
    cuts=p['cuts']
    count=lambda field: sum(len(c[field]) for c in cuts)
    print('step',i,'bars',len(r['bars']),'windows',len(r['windows']),'positions',count('instruments'),
          'complete chains',count('chains'),'initial or reset',sum(x['movement']['baseline'] is None for c in cuts for x in c['instruments']))
    assert all(x['coverage']['status']=='COMPLETE' for c in cuts for x in c['chains'])
    assert all(x['years']>0 for c in cuts for x in c['instruments'])
    assert count('chains')==7 and count('instruments')==49
print('all common fields match')
