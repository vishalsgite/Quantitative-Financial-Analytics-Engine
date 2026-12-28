"""Compile and run a cold financial observer in external scratch. Run from QFAE root."""
from pathlib import Path
import subprocess as sp
import sys,os
assert __debug__
here=Path(__file__).resolve().parent
previous=here.parents[1]/'VYT-E2E-QFAE-01-R1/checks'
original=here.parents[1]/'VYT-E2E-QFAE-01/checks'
name=sys.argv[1]
work,review,cp=[Path(x).resolve() for x in sys.argv[2:5]]
assert cp.is_file() and review.is_dir() and not work.is_relative_to(Path.cwd())
arg=work/'args'
args=[review]
package='com.qfae.ingestion.shadow.'
if name=='ColdContracts':src=here/'ColdContracts.java'
elif name=='ColdSeries':src=here/'ColdSeries.java'
elif name=='Members':
    src=here/'Members.java'
    args=[review.parent]
elif name=='SwitchWitness':
    src=original/'SwitchWitness.java'
    package=''
    args=[review.parent/'transitions.tsv']
elif name in ('Backlog','HotCuts','ColdCuts'):
    src=previous/(name+'.java')
    if name!='ColdCuts':args.append(work/'state')
    if name=='Backlog':
        mode=sys.argv[5]
        assert mode in ('overload','overlap','paced')
        if len(sys.argv)==7:
            src=Path(sys.argv[6]).resolve(strict=True)/'Backlog.java'
        args.append(arg)
        if mode!='paced':args.append(mode)
else: raise ValueError(name)
work.mkdir()
classpath=cp.read_text()
assert classpath.startswith('-cp "')
arg.write_text(classpath.replace('-cp "', '-cp "'+work.as_posix()+os.pathsep))
sp.run(['javac','-proc:none','-encoding','UTF-8','@'+str(cp),'-d',work,src],check=True)
sp.run(['java','-Xmx400m','-Duser.timezone=UTC','-Djava.net.preferIPv4Stack=true','@'+str(arg),package+name,*args],check=True)
