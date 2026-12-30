"""Independent pricing and Greek checks on committed auto chains. Membership is checked separately."""
from pathlib import Path
import sys
assert __debug__
origin=Path('docs/verification/VYT-E2E-QFAE-13/checks/auto_marks.py')
n=int(sys.argv.pop())
assert 1<=n<=48
src=origin.read_text().replace('range(1,49)',f'range(1,{n+1})').replace('rate*cadence*48',f'rate*cadence*{n}')
src=src.replace("if actual!=plan: print('PARTIAL automatic coverage')","if plan-actual: print('PARTIAL automatic coverage')")
if (Path(sys.argv[1])/'Backlog.java').read_text().find("static int slot(")>=0:
    src=src.replace('slots[last%11]','slots[(last%23 if last%23<11 else (3,4,9,10)[(last%23-11)%4])]')
# Count every exclusion but never pass null payloads into the price oracle.
src=src.replace("origin=datetime.fromtimestamp", """excluded=[v for v in evidence if not v['eligibleForPointInTime']]
if excluded: print('outside pricing oracle',len(excluded),[v['reasons'] for v in excluded])
evidence=[v for v in evidence if v['eligibleForPointInTime']]
origin=datetime.fromtimestamp""").replace('legs=sum(', """marks=marks.replace('    market=datetime.fromisoformat', "    if not row['eligibleForPointInTime']:continue\\n    market=datetime.fromisoformat")
legs=sum(""")
exec(compile(src,str(origin),'exec'))
