"""Reconcile QFAE-02 against the clean candidate. Preserve every original R2 outcome."""
from pathlib import Path
import re,runpy
base=Path(__file__).resolve().parents[2]/'VYT-E2E-QFAE-02/checks/regression.py'
data=runpy.run_path(str(base))
cases,git,old=data['cases'],data['git'],data['old']
baseline='7086e3bd1a5641341b53681ddc061799ef6422e3'
for suite in ('AutomaticPricingTest','PricingRevisionTest','PricingNumericsTest'):
    path=f'src/test/java/com/qfae/ingestion/shadow/{suite}.java'
    original=git('show',baseline+':'+path).decode()
    tests=re.findall(r'@Test\s+(?:public\s+)?void\s+(\w+)\(',original)
    for test in tests:
        suffix='(Path)' if 'void '+test+'(@TempDir Path ' in original else ''
        old['com.qfae.ingestion.shadow.'+suite+'.'+test+suffix]='passed'
assert len(old)==302 and all(cases.get(k)==v for k,v in old.items())
print('preserved',len(old),'added',len(cases)-len(old))
for case in sorted(set(cases)-set(old)):
    print(cases[case],case)
