"""Compare the staged or committed candidate with the R2 occurrence ledger and Git index."""
from pathlib import Path
import collections, csv, hashlib, subprocess, sys, xml.etree.ElementTree as ET

assert __debug__
git = lambda *args: subprocess.check_output(['git', *args])
paths = sorted(git('ls-files', 'src', '.mvn', 'pom.xml').decode().splitlines())
assert not git('ls-files','--others','--exclude-standard','src','.mvn','pom.xml')
assert not git('diff','--name-only','--','src','.mvn','pom.xml')
sha = lambda b: hashlib.sha256(b).hexdigest()
norm = lambda p: p.read_bytes().replace(b'\r\n',b'\n')
serial = ''.join(sha(norm(Path(p)))+'  '+p+'\n' for p in paths)
print('build',len(paths),sha(serial.encode()))
if '--source' in sys.argv:
    sys.exit()
cases = {}
reports = list(Path('target/surefire-reports').glob('TEST-*.xml'))
for report in reports:
    for row in ET.parse(report).getroot().findall('testcase'):
        name = row.get('classname')+'.'+row.get('name')
        assert name not in cases
        cases[name] = next((s for s in ['error','failure','skipped'] if row.find(s) is not None),'passed')
previous = Path(__file__).resolve().parents[2]/'VYT-E2E-QFAE-01-R2/checks/tests.tsv'
with previous.open(encoding='utf8') as f:
    old = {r['test']:r['R2'] for r in csv.DictReader(f,delimiter='\t')}
print('suites',len(reports),'tests',len(cases),collections.Counter(cases.values()))
assert len(old)==292 and all(cases.get(k)==v for k,v in old.items())
extra = set(cases)-set(old)
assert extra and all(cases[k]=='passed' for k in extra)
print('unchanged',len(old),'new',len(extra))
