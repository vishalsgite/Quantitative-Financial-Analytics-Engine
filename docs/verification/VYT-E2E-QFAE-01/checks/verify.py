"""Run from QFAE root after clean verify. Use a NEW scratch directory outside any checkout."""
import csv
import os
from pathlib import Path
import subprocess as sp
import sys
import xml.etree.ElementTree as ET
import zipfile

if not __debug__:
    raise SystemExit("Run without -O")
if len(sys.argv) not in (2, 6):
    raise SystemExit("verify.py SCRATCH [MBDC_PRODUCER_JSONL MBDC_CAPTURE_DIR JDBC_LOOPBACK_URL JAR]")
root = Path.cwd()
here = Path(__file__).resolve().parent
work = Path(sys.argv[1]).resolve()
if work.is_relative_to(root):
    raise SystemExit("Use an external scratch directory")
work.mkdir(exist_ok=False)
env = {k: v for k, v in os.environ.items() if k.upper() in (
    "USERPROFILE LOCALAPPDATA APPDATA PATH JAVA_HOME SYSTEMROOT SYSTEMDRIVE HOMEPATH HOMEDRIVE "
    "TEMP TMP USERNAME PROGRAMFILES NUMBER_OF_PROCESSORS OS PATHEXT WINDIR COMSPEC HOME TMPDIR").split()}
env.update(OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1")
report = next((root/"target/surefire-reports").glob("TEST-*.xml"))
cp = ET.parse(report).find(".//property[@name='java.class.path']").get("value")
paths = [Path(p).resolve(strict=True) for p in cp.split(os.pathsep) if p]
build = root/"target/classes"
assert paths[:2] == [root/"target/test-classes", build]
assert all(p.suffix == ".jar" for p in paths[2:])

def execute(cmd, out, err):
    with (work/out).open("xb") as a, (work/err).open("xb") as b:
        sp.run(cmd, cwd=work, env=env, stdout=a, stderr=b, check=True)

if len(sys.argv) == 6:
    jar = Path(sys.argv[5]).resolve(strict=True)
    assert jar.parent == root/"target"
    with zipfile.ZipFile(jar) as source:
        for item in source.namelist():
            if item.startswith("BOOT-INF/classes/") and not item.endswith("/"):
                assert source.read(item) == (build/item[17:]).read_bytes()
                source.extract(item, work)
    paths[1] = work/"BOOT-INF/classes"
(work/"args").write_text('-cp "'+os.pathsep.join(p.as_posix() for p in [work,*paths])+'"\n')
execute(["javac","-proc:none","-encoding","UTF-8","-d",".","@args",
         here/"Probe.java",here/"ChainExtended.java",here/"ApplicationProbe.java",here/"Examples.java"],"compile.log","javac.err")
execute(["java","-Xmx160m","@args","com.qfae.ingestion.shadow.Examples",
         root/"src/test/resources/paired-surface.csv"],"sample.log","sample.err")
execute(["java","-Xmx148m","@args","ChainExtended"],"ext.csv","legs.csv")
for script in ("compare","band","irregular","finite_grid_control"):
    extra = ["bands.csv","control.csv","values.csv"] if script=="finite_grid_control" else []
    execute([sys.executable,"-B",here/(script+".py"),*extra],script+".log",script+".err")
    print((work/(script+".log")).read_text()[:430])
with (work/"fits.csv").open() as f, (work/"control.csv").open() as o:
    data, grid = list(csv.reader(f)), list(csv.reader(o))[1:]
assert len(data)==len(grid)==500
iv, calls, errors = [], [], []
for a,b in zip(data,grid):
    assert a[:4]==b[:4]
    assert a[4]==dict(tick="ESTIMATED",theory="ESTIMATED",outside="EMPTY_PARITY_BAND",
                      bow="JOINTLY_INFEASIBLE",stale="WITHHELD")[a[0]]
    if b[4]=="FEASIBLE":
        assert len(a)==9
        iv.append(abs(float(a[5])-float(b[8])))
        calls.extend(abs(float(x)-float(y)) for x,y in zip(a[6:],b[5:8]))
        if a[0]=="tick":
            errors.append(abs(float(a[5])-float(b[2]))*100)
assert len(iv)==200 and len(errors)==100 and max(iv)<1e-8 and max(calls)<1e-8
print("Fitted vs reference",max(iv),max(calls),"ATM pp",sum(errors)/len(errors),max(errors))
if len(sys.argv)==6:
    execute(["java","-Djava.net.preferIPv4Stack=true","-XX:ActiveProcessorCount=2","-Xmx358m","-Duser.timezone=UTC",
             "@args","com.qfae.ingestion.shadow.ApplicationProbe",jar,Path(sys.argv[2]).resolve(strict=True),
             Path(sys.argv[3]).resolve(strict=True),"app",sys.argv[4]],"app.log","app.err")
    print("\n".join(l for l in (work/"app.log").read_text(errors="replace").splitlines() if l.startswith("PROBE")))
