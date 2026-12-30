"""Reuse the original thresholds and accept either explicit audit label."""
from pathlib import Path
base=Path(__file__).resolve().parents[2]/'VYT-E2E-QFAE-13-R1/checks'
src=(base/'marks_table.py').read_text()
src=src.replace("name=='auditFinal'", "name in ('auditFinal','repeatFinal')").replace("'marksauditFinal.log'", "('marks'+name+'.log')")
src=src.replace("('marks'+name+'.log')", "(('hotPost' if name=='hot15' else 'marks'+name)+'.log')")
exec(compile(src,str(base/'marks_table.py'),'exec'))
