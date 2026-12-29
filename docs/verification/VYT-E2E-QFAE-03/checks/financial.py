"""Retain all QFAE-02 oracles, then reconcile the new policy evidence."""
from pathlib import Path
base = Path(__file__).resolve().parents[2]/'VYT-E2E-QFAE-02/checks/financial.py'
exec(compile(base.read_text(encoding='utf8'),str(base),'exec'),globals())
policy = parse((review/'fixture.json').read_text(encoding='utf8'))['analytics']['providers']
assert policy['mode']=='HYBRID'
digests = set()
for chain in chains:
    summary = chain['payload']
    if summary is None:
        assert not chain['eligibleForPointInTime'] and chain['reasons']
        continue
    p = summary['providerEvidence']
    digests.add(p['policyId'])
    assert p['authority']=='MBDC_ADMITTED_KITE' and p['mode']==policy['mode'] and p['version']==policy['version']
    assert len(p['frames'])==len(summary['legs'])+1==len(set(p['frames']))
    assert all(len(f)==64 for f in p['frames'])
    assert all(v['input']['provider']=='kite' for v in summary['legs'])
assert len(digests)==1 and len(digests.pop())==64
print('provider policy and frames',len(chains),sum(len(c['payload']['providerEvidence']['frames']) for c in chains if c['payload'] is not None))
