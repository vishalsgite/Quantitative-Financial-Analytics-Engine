"""Verify source and named JUnit occurrences. Run in a clean checkout after verification."""
from pathlib import Path
from hashlib import sha256
import collections,csv,subprocess,xml.etree.ElementTree as ET
assert __debug__
paths=sorted(p for p in subprocess.check_output(['git','ls-files','src','.mvn','pom.xml']).decode().splitlines() if p)
data=''.join(sha256(Path(k).read_bytes().replace(b'\r\n',b'\n')).hexdigest()+'  '+k+'\n' for k in paths)
print('build',len(paths),sha256(data.encode()).hexdigest())
cases={}
for xml in Path('target/surefire-reports').glob('TEST-*.xml'):
    for test in ET.parse(xml).getroot().findall('testcase'):
        name=test.get('classname')+'.'+test.get('name')
        assert name not in cases
        cases[name]=next((s for s in ['error','failure','skipped'] if test.find(s) is not None),'passed')
if cases:
    with Path(__file__).with_name('tests.tsv').open(encoding='utf8') as f:
        baseline=list(csv.DictReader(f,delimiter='\t'))
        assert cases=={r['test']:r['R2'] for r in baseline}
    print('tests',len(cases),collections.Counter(cases.values()))
