"""Profile one cold mixed offer. Keep JFR files external and all financial checks intact."""
from pathlib import Path
import sys, subprocess
root=Path(__file__).resolve().parent
work,review,cp,ext=map(lambda p:Path(p).resolve(strict=True),sys.argv[1:5])
assert __debug__ and not work.is_relative_to(Path.cwd()) and not list(work.iterdir())
variant=work.with_name(work.name+'-jfr')
variant.mkdir()
s=(ext/'Backlog.java').read_text(encoding='utf8')
before='"-Xmx390m","-XX:ActiveProcessorCount=2"'
assert s.count(before)==1
flag='"-XX:StartFlightRecording=settings=profile,delay=24s,duration=30s,filename="+path.resolve(worker+".jfr")'
(variant/'Backlog.java').write_text(s.replace(before,flag+','+before),encoding='utf8')
subprocess.run([sys.executable,'-B',root/'certified.py',work,review,cp,variant,sys.argv[5],'overload'],check=True)
