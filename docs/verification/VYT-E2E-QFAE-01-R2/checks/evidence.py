"""Validate published R2 cross-references. This does not substitute for the runtime commands."""
from pathlib import Path
from collections import Counter
import re,csv,ast
root=Path(__file__).resolve().parents[1]
prior=root.with_name('VYT-E2E-QFAE-01-R1')
assert __debug__
def rows(p):
    with p.open(encoding='utf8',newline='') as f:
        data=list(csv.DictReader(f,delimiter='\t'))
    assert all(None not in d and None not in d.values() for d in data),p
    return data

def table(num):
    p,=root.glob('%02d-*.tsv'%num)
    a=rows(p)
    assert len(set(v['id'] for v in a))==len(a)
    return a

for p in root.glob('*.md'):
    for name in re.findall(r'\]\(([^)]+)\)',p.read_text(encoding='utf8')):
        dest=name.split('#')[0]
        if dest and not dest.startswith('https://'): assert (p.parent/dest).exists(),(p,dest)
for p in (root/'checks').glob('*.py'): ast.parse(p.read_text(encoding='utf8'))
assert len(list(root.glob('??-*')))==23
old=rows(prior/'15-ACCEPTANCE.tsv')
paired=table(3)
accept=table(19)
assert len(paired)==len(old)==52
for a,b,c in zip(old,paired,accept):
    assert a['ID']==b['id']==c['id'] and a['Priority']==b['priority']==c['priority']
    assert a['Final disposition']==b['R1 status']==c['prior']
    assert a['Independent expectation']==b['expected']==c['expectation']
    assert a['Requirement']==b['requirement']==c['scope'] and b['R2 verdict']==c['verdict']
assert Counter(v['verdict'] for v in accept[:52])=={'PASS':45,'PARTIAL':7}
print('Acceptance by population',*[Counter(v['verdict'] for v in pop)
      for pop in (accept[:26],accept[26:52],accept[52:])])

old=rows(prior/'08-FIELDS.tsv')
new=table(12)
assert len(new)==len(old)==1055
for a,b in zip(old,new):
    assert (a['row'],a['path'],a['route'])==(b['id'],b['path'],b['source'])
paths=[v for v in new if v['id'].startswith('PATH-')]
ticks=[v for v in paths if v['source']=='TICK_NORMALIZED']
assert len(paths)==892 and len(ticks)==48
assert all(int(v['matched_tick_values'])>0 for v in ticks)
assert sum(int(v['matched_tick_values']) for v in ticks)==1001
assert sum(int(v['nonnull_values'])>0 for v in paths)==856
print('Serialized paths with at least one non-null observation',sum(int(v['nonnull_values'])>0 for v in paths))
print('Unwitnessed by group',Counter(v['source'] for v in paths if int(v['nonnull_values'])==0))
assert {v['id'] for v in table(15)}=={'FR%02d'%n for n in range(1,19)}|{'M%02d'%n for n in range(1,33)}
sources={'none'}|{v['id'] for v in table(20)}
assert len(table(21))==105
for v in table(21):assert set(v['context register'].split(','))<=sources
assert len(table(11))==21
assert Counter(v['verdict'] for v in accept[52:])=={'PASS':42,'PARTIAL':7,'BLOCKED':1}
work=rows(root/'checks/work.tsv')
assert len(work)==4 and all([v['calculations']=='96' and v['legs']=='384' and v['refusals']=='0' for v in work])
trials=rows(root/'checks/trials.tsv')
assert len(trials)==21
assert Counter(v['run'].rstrip('1234567') for v in trials if v['run'].startswith('fix'))=={
    'fix300moving':2,'fix1000moving':7,'fix1000fixed':7}
for v in trials:
    n=int(v['offered'])
    assert n==60*int(v['rate']) and 2*n==int(v['required_decisions'])
    if not v['run'].startswith('base'):
        assert 0<int(v['fully_checked_60s'])<=n
        assert int(v['late_vs_offer'])==n-int(v['fully_checked_60s'])
        assert int(v['late_vs_deadline'])==0 and re.fullmatch('[0-9a-f]{64}',v['receipt_sha256'])
adverse=rows(root/'checks/failed.tsv')
for trial in adverse:
    assert trial['financial_status']=='FAIL' and trial['journals']=='60000'
    assert sum(int(n) for k,n in trial.items() if k.startswith('recorded_') and n.isdigit())+int(
        trial['unclassified_by_publication_counter'])==192
mixed={run['trial']:run for run in rows(root/'checks/mixed.tsv')}
assert set(mixed)=={'mixedB','certMixed4','eligible1','coldpilot','pairedSteady','indexedSteady','indexedRestart','indexedProfile'}
assert len({d['coordinates_sha256'] for d in mixed.values()})==len(mixed)
for label,d in mixed.items():
    counts=['inputs','journals','shards','all_stages','requests','logical','legs']
    assert [int(d[k]) for k in counts]==[60000,60000,65455,201820,192,96,384]
    assert float(d['final_route_s'])<=150 and re.fullmatch('[a-f0-9]{64}',d['coordinates_sha256'])
    assert int(d['eligible_docs'])==(0 if label=='mixedB' else 480)
    if label!='mixedB':
        assert int(d['certificates'])==192 and 48<=int(d['successful_proofs'])<=192
        assert 0<=float(d['earliest_market_to_calc_s'])<=float(d['max_market_to_calc_s'])<=58
    if label.startswith(('paired','indexed')):
        assert 0<=int(d['observed_cuts_by_end_offer'])<=96
        assert re.fullmatch('[a-f0-9]{64}',d['cut_times_sha256'])
        assert 0<=int(d['seen_by_market_plus_58s'])<=96
        assert int(d['worker_cpu_ms'])>0
        if label=='indexedRestart':
            assert int(d['submitted_at_stop'])<int(d['submitted_at_reassignment'])<=60000
numeric=rows(root/'checks/numerics.tsv')
assert {v['trial'] for v in numeric}==set(mixed)-{'mixedB','certMixed4'}
for v in numeric:
    assert v['coordinates_sha256']==mixed[v['trial']]['coordinates_sha256']
    assert [v[k] for k in ('valuations','greeks','cold_chains','cold_contracts')]==['1152','9216','96','384']
    assert float(v['premium_max_abs_inr'])<1e-6 and float(v['iv_max_abs'])<1e-8 and float(v['greek_max_scaled'])<1e-8
for file in ['effects.tsv','effects-final.tsv','effects-indexed.tsv']:
    effects=rows(root/'checks'/file)
    for field in ['event','original_revision','withdrawal_revision']:
        assert len(set(v[field] for v in effects))==len(effects)==10
sql=rows(root/'checks/checked-sql.tsv')
assert len(sql)==len(set(v['id'] for v in sql))==394
identity={p['id']:(p['source'],p['path']) for p in paths}
assert all(identity[v['id']]==(v['route'],v['path']) for v in sql)
assert sum(int(v['nonnull_matches']) for v in sql)==4029
assert sum(int(v['explicit_null_matches']) for v in sql)==100
newset=rows(root/'checks/additional.tsv')
assert { (a['source'],a['path']) for a in newset }.isdisjoint(identity.values())
assert Counter(a['source'] for a in newset)=={'wide':1,'selection':67,'calendar':5}
tests=rows(root/'checks/tests.tsv')
assert len(tests)==len({v['test'] for v in tests})==292
assert Counter(v['R1'] for v in tests)=={'passed':273,'added':18,'skipped':1}
assert Counter(v['R2'] for v in tests)=={'passed':291,'skipped':1}
assert all(v['R1']=='added' or v['R2']==v['R1'] for v in tests)
print('Verified matched IDs, deadline ledger, effects, references and catalog totals')
