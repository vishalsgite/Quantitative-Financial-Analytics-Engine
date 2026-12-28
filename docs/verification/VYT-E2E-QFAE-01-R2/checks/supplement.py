"""Run from the checkout root with the final jar, R1 synthetic inputs and V27.
All migrations and fixture roles are restricted to disposable qfae_chain_test.
"""
from pathlib import Path
import subprocess as sp
import json,sys,os,re,uuid,time

here=Path(__file__).resolve().parent
r1=here.parents[1]/"VYT-E2E-QFAE-01-R1/checks"
prior=here.parents[1]/"VYT-E2E-QFAE-01/checks"
work=Path(sys.argv[1]).resolve()
cp=Path(sys.argv[2]).resolve(strict=True)
url=sys.argv[3]
example,hand=map(Path,sys.argv[4:6])
assert __debug__ and re.fullmatch('jdbc:postgresql://127[.]0[.]0[.]1:[0-9]+/qfae_chain_test',url)
assert not work.is_relative_to(Path.cwd())
work.mkdir()
jar,=Path("target").glob("*.jar")
script='@'+str(work/'args')
(work/'args').write_text(cp.read_text().replace('-cp "', '-cp "'+work.as_posix()+os.pathsep))
env=dict(os.environ,OPENBLAS_NUM_THREADS='1',OMP_NUM_THREADS='1')
codes={}
def run(tag,*args):
    t=time.monotonic()
    with (work/(tag+'.log')).open('xb') as log:
        ret=sp.call(args,env=env,stdout=log,stderr=sp.STDOUT)
    codes[tag]=ret
    print(tag,ret,round(time.monotonic()-t,2),flush=True)
    (work/'attempt.json').write_text(json.dumps(codes,indent=2))
    return ret==0
java=['java','-Xmx350m','-XX:ActiveProcessorCount=2','-Duser.timezone=UTC']
def launch(tag,c,*args):
    return run(tag,*java,script,'com.qfae.ingestion.shadow.'+c,*args)
def price(tag,*args):
    return run(tag,*java,'-Dloader.main=com.qfae.ingestion.shadow.ResearchBatch','-cp',jar,
               'org.springframework.boot.loader.launch.PropertiesLauncher',*args)
for name in ['RoleWitness.java','Realized.java.inc','realized.py','BrokerWitness.java']:
    (work/name).write_text((r1/name).read_text(encoding='utf8').replace('|25|26)__','|25|26|27)__'),encoding='utf8')
(work/'GridWitness.java').write_text((prior/'GridWitness.java').read_text(encoding='utf8').replace('|22|23)__','|22|23|24|25|26|27)__'),encoding='utf8')
sources=[*work.glob("*.java"),prior/'ReviewWitness.java',prior/'BoundaryWitness.java',
         *[r1/(s+'.java') for s in ('RequestFixture','DailyWitness','LedgerWitness')]]
assert run("compile","javac","-proc:none","-encoding","UTF-8",script,"-d",work,*sources)
launch("example","RequestFixture",work/"example.json")
if price("pair",work/"example.json",work/"report.json"):
    doc=json.loads((work/"report.json").read_text())
    z=doc['hypothetical']
    assert not doc['servingEligible'] and abs(z['exactChange']-65)<1e-7 and abs(z['initialGreeks']['delta']-65)<1e-10 and z['signedPremium']==0
for value in ['6','4.5']:
    key='term'+value
    launch(key,'RequestFixture',work/(key+'.json'),value)
    if price(key+'-run',work/(key+'.json'),work/(key+'-out.json')):
        d=json.loads((work/(key+'-out.json')).read_text())
        assert not d['servingEligible'] and d['forwardAtm'][0]['status']==('DERIVED' if value=='6' else 'CALENDAR')
        if value=='6':assert abs(d['forwardAtm'][0]['annualVariance']-.36154024644878674)<1e-10
for name in ('structures','coordinates'):
    run(name,sys.executable,'-B',r1/(name+'.py'),work/'term6.json',jar,work/name)
launch('ReviewWitness','ReviewWitness',example)
launch('BoundaryWitness','BoundaryWitness',work/'boundary')
launch('GridWitness','GridWitness',url)
launch('LedgerWitness','LedgerWitness',hand,url,sys.argv[6])
if launch('DailyWitness','DailyWitness',url,sys.argv[7]):
    run('daily-oracle',sys.executable,'-B',r1/'daily.py',work/'DailyWitness.log')
run('projection',sys.executable,'-B',r1/'projection.py',work/'extended',cp)
launch('roles','RoleWitness',url)
run('realized',sys.executable,'-B',work/'realized.py',work/'rv',cp,url)
assert all(rc==0 for rc in codes.values()),codes
