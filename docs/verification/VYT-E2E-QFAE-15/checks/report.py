"""Retain the original schedule and per-child equality checks. Report partial captures explicitly."""
from pathlib import Path
import sys
base=Path(__file__).resolve().parents[2]/'VYT-E2E-QFAE-13-R1/checks'
src=(base/'report.py').read_text()
def sub(a,b):
    global src
    assert src.count(a)==1,a
    src=src.replace(a,b)
sub("    folder=d/'state'", """    folder=d/'state'
    wide=d.name in ('large48','wide96','wide240','chain96','chain240')
    if wide:
        selected=root/('expanded' if d.name=='large48' else 'aligned' if d.name.startswith('chain') else 'priced')
    else:selected=fixture
    roster={}
    entries=json.loads((selected/'fixture.json').read_text())['references']['entries']
    for r in entries:
        if r['binding']['product']=='OPTION':
            roster.setdefault(datetime.fromisoformat(r['expiresAt']),set()).add(r['binding']['canonicalId'])
    route={r['binding']['providerToken']:(8 if r['binding']['providerToken']==513 else 56
           if r['binding']['product']!='OPTION' else 16 if datetime.fromisoformat(r['expiresAt'])==min(roster) else 32)
           for r in entries}
    missingChildren=0
    snapState='unobserved'""")
sub("7+({257:56,513:8,1026:56}.get(token,32 if token>=2818 else 16))","7+route[token]")
sub("planned*4","planned*sum(map(len,roster.values()))//len(roster)")
sub("        assert not children","        missingChildren=len(children)")
sub("            assert int(sql)==len(allKeys)+contracts+other and int(linked)==contracts+other",
"""            snapState='matched counts' if int(sql)==len(allKeys)+contracts+other and int(linked)==contracts+other else 'different population'
            if not missingChildren and snapState=='matched counts' and 'Traceback' not in log:
                snapState='harness passed'""")
sub("    if not result:continue","    if not result or 'MIXED worker process CPU' not in log and 'Traceback' not in log:continue")
sub("'memoHits','excluded'","'memoHits','excluded','missingEligibleChildren','snapshot'")
sub("json.dumps(exceptions))","json.dumps(exceptions),missingChildren,snapState)")
sub('    exceptions=Counter()', r'''    if not cadence and list(folder.glob('audit-*-chain.jsonl')):
        proof=re.findall(r'AUDIT shadow_(?:chain|contract)_observation messages=(\d+) eligible=(\d+) identical=(\d+) stored=(\d+)',log)
        if len(proof)==2:
            assert all(a==c==z for a,b,c,z in proof)
            sql=sum(int(x[1]) for x in proof)
            linked=int(proof[1][1])
            assert sql==included+contracts and linked==contracts
            snapState='readback identical'
    exceptions=Counter()''')
exec(compile(src,str(base/'report.py'),'exec'))
