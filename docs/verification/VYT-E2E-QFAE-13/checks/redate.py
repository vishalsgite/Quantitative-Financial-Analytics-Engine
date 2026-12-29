"""Roll the synthetic reference day and all expiries by the same whole calendar offset."""
from pathlib import Path
import re,sys,json,datetime as dt
source,target,day=sys.argv[1:]
target=Path(target)
target.mkdir()
first=json.loads((Path(source)/'fixture.json').read_bytes())['references']['sessions'][0]['to'][:10]
shift=dt.date.fromisoformat(day)-dt.date.fromisoformat(first)
for name in ['fixture.json','marketdata.ticks.normalized.json']:
    data=(Path(source)/name).read_text()
    result=re.sub(r'20\d\d-\d\d-\d\d',lambda m:(dt.date.fromisoformat(m[0])+shift).isoformat(),data)
    json.loads(result)
    (target/name).write_text(result)
