"""Check previous occurrences by identity and outcome, including the preserved live skip."""
from pathlib import Path
import runpy
here=Path(__file__).resolve().parent
prior=runpy.run_path(str(here.parents[1]/'VYT-E2E-QFAE-13-R1/checks/regression.py'))
old,cases=prior['old'],prior['cases']
old.update(dict(x.split('\t') for x in (here/'extra.tsv').read_text().splitlines()))
assert len(old)==423 and all(cases.get(k)==v for k,v in old.items())
print('unchanged',len(old))
for name in sorted(set(cases)-set(old)):
    print(cases[name],name)
