"""Verify precisely which values changed at and around a market revision in a packaged replay."""
from pathlib import Path
import sys,json
root=Path(sys.argv[1])/'triple'
def result(i):
    return json.loads((root/('committed%d.json'%i)).read_text())
old,duplicate,new,law,revoked=map(result,range(5))
assert old==duplicate and revoked['disposition']=='WITHDRAWN'
for x,y in zip([old,new,law],[new,law,revoked]):
    assert y['predecessor']==x['digest']
def cuts(x):
    return x['reconstruction']['research']['cuts']
a,b,c=cuts(old)
aa,bb,cc=cuts(new)
assert [a['at'],b['at'],c['at']]==sorted(set(r['at'] for r in cuts(old)))
assert a['densities'] and a['densities']==aa['densities']
assert a['surface']==aa['surface'] and a['observations']==aa['observations']
assert b['surface']!=bb['surface'] and b['densities']!=bb['densities']
assert len(b['densities'])==len(bb['densities'])==2
assert all(abs(x['mass']-y['mass'])>1e-4 for x,y in zip(b['densities'],bb['densities']))
assert c['surface']!=cc['surface'] and c['densities']==cc['densities']
def curves(result):
    return next(f['fit']['curves'] for f in result['reconstruction']['volatility']['surfaces'] if f['at']==c['at'])
pairs=list(zip(curves(old),curves(new),strict=True))
assert all(x['ssvi']==y['ssvi'] for x,y in pairs)
assert any(x['svi']!=y['svi'] for x,y in pairs)
for x,y,z in zip(cuts(old),cuts(new),cuts(law),strict=True):
    assert x['logical']==y['logical']==z['logical']
    assert len({u['revision'] for u in (x,y,z)})==3
    assert y['densities']==z['densities'] and y['comparison']!=z['comparison']
    print(x['at'],'mass',*[tuple(round(q['mass'],10) for q in row['densities']) for row in (x,y)])
assert not a['market']['evaluationOnly']
assert b['market']['evaluationOnly'][0]['subsequent'] is None
assert c['market']['evaluationOnly'][0]['subsequent'] is not None
print('Stable prior, changed contemporaneous mass, unchanged later SSVI and changed later SVI. Event available only after window.')
