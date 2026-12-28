"""Observe the real SQL approvals fixture at three knowledge boundaries without changing its inputs."""
import os
from pathlib import Path
import shutil
import subprocess as sp
import sys

root, day, out = (Path(a).resolve() for a in sys.argv[1:])
if out.is_relative_to(root) or not (day/'BOOT-INF/classes').is_dir():
    raise ValueError("Supply an existing packaged upstream rehearsal and a NEW external scratch path")
out.mkdir(exist_ok=False, parents=True)
env = {k:v for k,v in os.environ.items() if k.upper() in (
    "USERPROFILE LOCALAPPDATA APPDATA PATH JAVA_HOME SYSTEMROOT SYSTEMDRIVE HOMEPATH HOMEDRIVE "
    "TEMP TMP USERNAME PROGRAMFILES NUMBER_OF_PROCESSORS OS PATHEXT WINDIR COMSPEC HOME TMPDIR").split()}
base = Path('src/main/resources/db/migration')
(out/base).mkdir(parents=True)
for migration in (root/base).glob('*.sql'):
    shutil.copyfile(migration, out/base/migration.name)
cp = (day/'args').read_text()
assert cp.startswith('-cp "' + day.as_posix() + os.pathsep)
(out/'args').write_text(cp.replace('-cp "', '-cp "' + out.as_posix() + os.pathsep))
name = 'MarketReviewTest.java'
folder = root/'src/test/java/com/marketdata/historical/archive'
test = (folder/name).read_text(encoding='utf8')
for anchor, tap in [
    ('assertEquals(102,store.asOf(root,Instant.now()).at("/bar/close").intValue());', r'''
        var cut=Instant.now();
        var reference=new HistoricalContracts(db).at(
            com.marketdata.instrument.canonical.ProviderName.KITE,TOKEN,START,START.plusSeconds(60),cut).orElseThrow();
        var plan=f.sessions.at(START.atZone(ZoneId.of("Asia/Kolkata")).toLocalDate(),TOKEN,ID,cut);
        var answer=store.asOf(root,cut);
        var capture=JSON.createObjectNode().put("cut",cut.toString()).put("read",Instant.now().toString());
        capture.set("binding",JSON.valueToTree(reference));
        capture.set("calendar",JSON.valueToTree(plan));
        capture.set("initial",answer);
    '''),
    ('var replay=f.store().asOf(root,known);', r'''
        capture.put("reviewedRead",Instant.now().toString());
        capture.set("revised",replay);
    '''),
    ('assertEquals("WITHDRAW",f.store().asOf(root,Instant.now()).path("action").textValue());',r'''
        capture.set("withdrawal",f.store().asOf(root,Instant.now()));
        capture.put("removedRead",Instant.now().toString());
        Files.writeString(Path.of("review.json"),capture.toString(),StandardOpenOption.CREATE_NEW);
    ''')]:
    assert test.count(anchor) == 1
    test = test.replace(anchor,anchor+'\n'+tap)
(out/name).write_text(test,encoding='utf8')
audit = root/'docs/verification/VYT-E2E-10A/rehearsal/Audit.java'
sp.run(['javac','-proc:none','-encoding','UTF-8','-d','.','@args',audit,name],cwd=out,env=env,check=True)
method = 'com.marketdata.historical.archive.MarketReviewTest#fixedNextDayCandidateRequiresScopedIndependentApprovalAndKeepsOriginal'
sp.run(['java','-Xmx320m','-Duser.timezone=UTC','-Djava.net.preferIPv4Stack=true','@args','Audit',method],
       cwd=out,env=env,check=True)
