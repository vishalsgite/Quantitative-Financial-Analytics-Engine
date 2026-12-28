"""Extend the interrupted diagnostic replay with simultaneous timed sender, economic clock and SQL."""
from pathlib import Path
import sys,subprocess as sp
root=Path(__file__).resolve().parent
work,review,cp,ext=map(lambda p:Path(p).resolve(strict=True),sys.argv[1:5])
assert __debug__ and not work.is_relative_to(Path.cwd()) and not list(work.iterdir())
s=(ext/'Backlog.java').read_text(encoding='utf8')
s=s[:s.index('            var sent=new HashSet<UUID>();')]+s[s.index('            Set<UUID> emitted='):]
s=s[:s.index('            Map<Instant,Set<Instant>> expected=')]+(root/'mixed.inc').read_text(encoding='utf8')+s[s.index('            var terminal=new HashSet'):]
def change(old,new):
    global s
    assert s.count(old)==1,old
    s=s.replace(old,new)
change('a=start(bootstrap,args,"first");','b=start(bootstrap,args,"first");')
change('int last=2*i+1;',"""int highIndex=(i+1)*1000-1;
                    int last=highIndex-Math.floorMod(highIndex-roster.indexOf(token),11);""")
change('1000000+last%65','1000000+last%5000')
change('260+last,','260+last%53,')
change('COLD BROKER 1056 inputs','MIXED BROKER 60000 inputs')
change('Clock.fixed(now,ZoneOffset.UTC)',"""new Clock(){
            final Path file=Path.of(args[1]).getParent().resolve("origin");
            Long base;
            public ZoneId getZone(){return ZoneOffset.UTC;}
            public Clock withZone(ZoneId z){throw new UnsupportedOperationException();}
            public Instant instant(){
                if(base==null) {
                    if(!Files.isRegularFile(file)) return start;
                    try {base=Long.parseLong(Files.readString(file));}
                    catch(java.io.IOException e){throw new IllegalStateException(e);}
                }
                return start.plusMillis(Math.max(0,System.currentTimeMillis()-base));
            }
        }""")
# The diagnostic worker starts before the sender. Its clock then advances
# with wall time for the entire run, including projection and reader delays.
out=work.with_name(work.name+'-source')
out.mkdir()
(out/'Backlog.java').write_text(s,encoding='utf8')
sp.run([sys.executable,'-B',root/'projected.py',work,review,cp,out,sys.argv[5],'overload'],check=True)
