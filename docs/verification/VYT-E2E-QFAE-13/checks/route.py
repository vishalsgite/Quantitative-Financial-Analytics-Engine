import subprocess as sp,sys,os,time,datetime,json,shutil
from pathlib import Path as P
root=P.cwd()
out=P(sys.argv[1]).resolve()
report=P(sys.argv[2]).resolve(strict=True)
test=root/'src/test/java/com/qfae/ingestion/shadow/ShadowLoadTest.java'
assert not out.is_relative_to(root/'src')
for case in sys.argv[3:]:
    folder=out/case
    folder.mkdir()
    rate=int(os.environ.get('TEST_RATE',1000))
    moving='moving' in case
    count=rate*int(os.environ.get('TEST_SECONDS',60))
    start=time.time()
    profile=['-XX:StartFlightRecording=settings=profile,filename=profile.jfr,dumponexit=true,maxsize=96m','-Xlog:gc:file=gc.log','-XX:NativeMemoryTracking=summary','-XX:+UnlockDiagnosticVMOptions','-XX:+PrintNMTStatistics']
    args=folder/'args'
    args.write_text(report.read_text().replace('-cp "', '-cp "'+folder.as_posix()+os.pathsep))
    s=test.read_text(encoding='utf8')
    if 'DeadlineWitness' not in s and moving:
        path=root/'docs/verification/VYT-E2E-QFAE-01-R1/checks/advancing.py'
        src=path.read_text()
        src=src[:src.index('p=scratch/')]+'print(original)'
        src=src.replace('scratch.mkdir(exist_ok=False)','')
        java=sp.check_output([sys.executable,'-c',src,folder,report,str(count),str(rate)],text=True)
        name='MovingLoad'
    else:
        java=s.replace('class ShadowLoadTest {','''public class PacedRun {
    public static void main(String[] args) throws Exception {
        var runner=new PacedRun();
        runner.state=Path.of(args[0]);
        runner.pacedSpotFanoutReachesBothShards();
    }''')
        name='PacedRun'
    f=folder/(name+'.java')
    f.write_text(java,encoding='utf8')
    with (out/(case+'.log')).open('xb') as log:
        sp.run(['javac','-proc:none','-encoding','UTF-8','@args','-d','.',f],cwd=folder,stdout=log,stderr=sp.STDOUT,check=True)
        cmd=['java','-Xmx880m','-XX:ActiveProcessorCount=6','-Duser.timezone=UTC',*profile,
             '-Dqfae.shadow.load-count='+str(count),'-Dqfae.shadow.load-rate='+str(rate),
             '-Dqfae.shadow.moving='+str(moving).lower(),'-Dqfae.shadow.audit=coordinates.tsv',
             '@args','com.qfae.ingestion.shadow.'+name,folder]
        print('START',case,datetime.datetime.now(),flush=True)
        with sp.Popen(cmd,cwd=folder,stdout=log,stderr=sp.STDOUT) as p:
            (folder/'pid').write_text(str(p.pid))
            rc=p.wait()
    lines=(out/(case+'.log')).read_text(encoding='utf8',errors='replace').splitlines()
    result=dict(case=case,rc=rc,duration=time.time()-start,lines=[l for l in lines if l.startswith(('SHADOW_','Exception in thread','Caused by:','Total: reserved='))])
    (folder/'result.json').write_text(json.dumps(result,indent=2))
    print(case,rc,result['lines'][:4],flush=True)
