"""Add a fresh two-topic SQL projection to the unpaced, interrupted R2 driver."""
from pathlib import Path
import os,subprocess as sp,sys,re
work,review,cp,ext=map(lambda p:Path(p).resolve(strict=True),sys.argv[1:5])
url,mode=sys.argv[5:]
assert __debug__ and not work.is_relative_to(Path.cwd()) and not list(work.iterdir())
assert mode in ('overload','overlap')
assert re.fullmatch('jdbc:postgresql://127[.]0[.]0[.]1:[0-9]{4,5}/qfae_chain_test',url)
src=(ext/'Backlog.java').read_text(encoding='utf8')
before='            var submitted=new LinkedHashMap<String,ChainCut>();'
after='            check(positions==384,"complete leg set");'
end='        } finally {\n            stop(a);'
for marker in [before,after,end]:assert src.count(marker)==1
src=src.replace(before,"""            try(var projection=new BacklogProjection(System.getProperty("test.fixture.url"),bootstrap,cuts,json)) {
"""+before).replace(after,after+"""
            projection.reconcile(outputs,read(bootstrap,cuts.contracts(),384,b),Collections.min(offered.values()));""")
src=src.replace(end,'            }\n'+end)
java=work/'Backlog.java'
java.write_text(src,encoding='utf8')
arg=work/'args'
classpath=cp.read_text()
assert classpath.startswith('-cp "')
arg.write_text(classpath.replace('-cp "', '-cp "'+work.as_posix()+os.pathsep))
sp.run(['javac','-proc:none','-encoding','UTF-8','@'+str(cp),'-d',work,java,
        Path(__file__).with_name('BacklogProjection.java')],check=True)
sp.run(['java','-Xmx480m','-Duser.timezone=UTC','-Djava.net.preferIPv4Stack=true','-Dtest.fixture.url='+url,
        '@'+str(arg),'com.qfae.ingestion.shadow.Backlog',review,work/'state',arg,mode],check=True)
