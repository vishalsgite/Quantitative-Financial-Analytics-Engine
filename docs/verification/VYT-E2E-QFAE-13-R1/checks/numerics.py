"""Run the existing numerical oracles after rehearse.py, from the QFAE root.
Arguments are the rehearsal scratch, original 10 scratch and original 12 scratch.
Requires the original Python dependencies already installed.
"""
import os,sys,shutil,subprocess
from pathlib import Path as P
assert __debug__ and len(sys.argv)==4
w,prior,old=map(lambda x:P(x).resolve(strict=True),sys.argv[1:])
q=P.cwd()
env={k:v for k,v in os.environ.items() if k.upper() in
    'USERPROFILE LOCALAPPDATA APPDATA PATH JAVA_HOME SYSTEMROOT SYSTEMDRIVE HOMEPATH HOMEDRIVE TEMP TMP USERNAME PROGRAMFILES NUMBER_OF_PROCESSORS OS PATHEXT WINDIR COMSPEC'.split()}
env.update(OMP_NUM_THREADS='1',OPENBLAS_NUM_THREADS='1')
chain='jdbc:postgresql://127.0.0.1:57282/qfae_chain_test'
oracle=sys.executable
def run(tag,*args):
    print(tag,flush=True)
    with (w/(tag+'.log')).open('xb') as out:
        subprocess.run(list(map(str,args)),stdout=out,stderr=subprocess.STDOUT,env=env,check=True)
def rehearsal(tag,mode,cpname='candidate'):
 run('earlierView' if tag=='baseline' else tag,'java','-Xmx550m','-XX:ActiveProcessorCount=2','@'+str(w/cpname/'args'),'com.qfae.ingestion.shadow.HistoryRehearsal',w/tag,next(P('target').glob('*.jar')),chain,mode)

rehearsal('research','research')
rehearsal('verified','portfolio')
rehearsal('baseline','analytics')
v=q/'docs/verification'
c=v/'VYT-E2E-QFAE-11/checks'
b=v/'VYT-E2E-QFAE-10/checks'
def build(tag):
 dest=w/tag
 args='@'+str(dest/'args')
 run('javac'+tag,'javac','-proc:none',args,'-d',dest,v/'VYT-E2E-QFAE-08/checks/GreekProbe.java',b/'StudyProbe.java',b/'Findings.java',b/'Causality.java',c/'StrategyProbe.java',c/'Reproduce.java')
def probe(tag,key,name,*params):
 run(key,'java','-Xmx480m','-XX:ActiveProcessorCount=2','@'+str(w/tag/'args'),'com.qfae.ingestion.shadow.'+name,*params)
new=v/'VYT-E2E-QFAE-12/checks'
env['PYTHONPATH']=os.pathsep.join([str(prior/'packages'),str(old/'libs')])

build('candidate')
run('javac12','javac','-proc:none','@'+str(w/'candidate/args'),'-d',w/'candidate',new/'ModelProbe.java',new/'ConversionProbe.java',c/'BoundaryProbe.java')
for key,target in [('testcandidate','Findings'),('mutation','Causality'),('again','Reproduce'),('study','StudyProbe'),('portfolio','StrategyProbe'),('bounds','BoundaryProbe'),('converted','ConversionProbe')]:
 probe('candidate',key,target,w)
run('integrated',oracle,'-B',c/'reference.py',w,'--worker')
run('recheck10',oracle,'-B',b/'reference.py',w,w/'baseline',prior/'baseline')
run('fixtures',oracle,'-B',new/'reference.py',w,'--prepare')
probe('candidate','numerical','ModelProbe',w)
run('integrated12',oracle,'-B',new/'reference.py',w,'--worker')

v=q/'docs/verification'
shutil.copy(old/'before.log',w/'before.log')
run('javacReplication','javac','-proc:none','@'+str(w/'candidate/args'),'-d',w/'candidate',new/'Replication.java')
probe('candidate','replication','Replication')
run('additional',oracle,'-B',new/'controls.py',w)
run('overlay',oracle,'-B',new/'overlay.py',w)
