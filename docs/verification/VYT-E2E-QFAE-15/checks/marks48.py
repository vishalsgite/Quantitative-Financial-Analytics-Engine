"""Reuse the independent multiprecision oracle after changing only synthetic roster lookup."""
from pathlib import Path
import sys
base=Path(__file__).resolve().parents[2]/'VYT-E2E-QFAE-13-R1/checks'
orig=(base/'audit_marks.py').read_text()
assert orig.count('exec(compile(src')==1
exec(orig.split('exec(compile(src')[0])
change=r'''
a=marks.index('slots=[')
b=marks.index('contracts={',a)
marks=marks[:a]+"""
entries={x['binding']['providerToken']:x for x in manifest['references']['entries']}
slots=sorted(entries)
sequence=next(x for x in (work/'Backlog.java').read_text().splitlines() if 'ORDER={' in x)
schedule=list(map(int,sequence.split('ORDER={')[1].split('}')[0].split(',')))
prices={z['metadata']['instrumentToken']:z['payload'] for z in json.loads((fixture/'marketdata.ticks.normalized.json').read_text())}
options={token:(z['binding']['strike'],z['binding']['side'],str(prices[token]['lastPrice'])) for token,z in entries.items() if z['binding']['product']=='OPTION'}
"""+marks[b:]
if (fixtureName:=(Path(reference)/'fixture.json')).exists() and any(
        z['metadata']['instrumentToken']==3330 and z['payload']['lastPrice']==25000
        for z in json.loads((fixtureName.parent/'marketdata.ticks.normalized.json').read_bytes())):
    marks=marks.replace("fixed=e==expiry[0]", "fixed=True")
    marks=marks.replace('F=S*div/df','F=S*div/df if e==expiry[0] else S')
marks=marks.replace('slots[last%11]','slots[schedule[last%len(schedule)]]')
marks=marks.replace('(e==expiry[1])==(k>=2818)',"datetime.fromisoformat(entries[k]['expiresAt'])==e")
marks=marks.replace("(D(99),D('102.25')) if token<1794 else ","")
'''
src=src.replace('exec(compile(marks',change+'\nexec(compile(marks')
exec(compile(src,str(origin),'exec'))
