"""Run from clean QFAE against sibling MBDC. Only the published disposable test PostgreSQL port is used."""
import os,sys,subprocess as sp,xml.etree.ElementTree as ET,zipfile
from pathlib import Path as P
assert __debug__ and len(sys.argv)==2
q=P.cwd()
v=q/'docs/verification'
s=v/'VYT-E2E-QFAE-12A/checks'
t=v/'VYT-E2E-QFAE-13/checks'
u=q.parent/'Market-Broker-Data-Cluster'
w=P(sys.argv[1]).resolve()
assert not any(w.is_relative_to(p/'src') for p in [q,u])
w.mkdir()
chain='jdbc:postgresql://127.0.0.1:57282/qfae_chain_test'
env={k:v for k,v in os.environ.items() if k.upper() in
    'USERPROFILE LOCALAPPDATA APPDATA PATH JAVA_HOME SYSTEMROOT SYSTEMDRIVE HOMEPATH HOMEDRIVE TEMP TMP USERNAME PROGRAMFILES NUMBER_OF_PROCESSORS OS PATHEXT WINDIR COMSPEC'.split()}
def run(tag,*args,cwd=q):
    f=w/(tag+'.log')
    print(tag,flush=True)
    with f.open('xb') as out:
        sp.run(list(map(str,args)),env=env,cwd=cwd,stdout=out,stderr=sp.STDOUT,check=True)
    return f.read_text(encoding='utf8',errors='replace')

def installed(repo,key):
    folder=w/key
    folder.mkdir()
    jar,=(repo/'target').glob('*.jar')
    with zipfile.ZipFile(jar) as jf:
        for name in jf.namelist():
            if name.startswith('BOOT-INF/classes/') and '..' not in name:
                jf.extract(name,folder)
    xml=next((repo/'target/surefire-reports').glob('TEST-*.xml'))
    cp=ET.parse(xml).find('.//property[@name="java.class.path"]').get('value')
    paths=[P(a).resolve(strict=True) for a in cp.split(os.pathsep) if a]
    assert paths[:2]==[repo/'target/test-classes',repo/'target/classes']
    paths[1]=folder/'BOOT-INF/classes'
    args=folder/'args'
    args.write_text('-cp "'+os.pathsep.join(a.as_posix() for a in [folder,*paths])+'"')
    return folder,jar,'@'+str(args)

ds,jar,classpath=installed(q,'candidate')
up,_,mb=installed(u,'publisher')
run('generate',sys.executable,'-B',t/'packaged.py',ds)
run('compile','javac','-proc:none',classpath,'-d',ds,ds/'Packaged.java',*sorted(s.glob('*.java')))
def probe(tag,cls,*args):
    return run(tag,'java','-Xmx500m','-XX:ActiveProcessorCount=2',classpath,'com.qfae.ingestion.shadow.'+cls,*args)
probe('after','Defects')
probe('seed','Seed',w/'seed.json')
run('sql',sys.executable,'-B',s/'sql.py',w/'srcFixture')
run('compileUp','javac','-proc:none',mb,'-d',up,w/'srcFixture/SqlWitness.java')
wire=run('wire','java','-Xmx340m','-XX:ActiveProcessorCount=2',mb,
    'com.marketdata.historical.qualified.SqlWitness',w/'seed.json',w/'mbdc',cwd=u)
pins=wire.split('BUNDLE ')[1].split()
reviews=wire.split('REVIEW ')[1].split('BUNDLE ')[0].split()
probe('review','Review',w/'mbdc',*reviews,*pins)
probe('ingestion','Bridge',w/'mbdc',*pins)
probe('mutations','Mutations',w/'mbdc',w/'negative',*pins)
for task in ['bridge','expiry','law']:
    probe(task,'Packaged',w/task,jar,chain,task,w/'mbdc',*pins)
probe('research','HistoryRehearsal',w/'research',jar,chain,'research')
run('checked',sys.executable,'-B',s/'projected.py',w)
