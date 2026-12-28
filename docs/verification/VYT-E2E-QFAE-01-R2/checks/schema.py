"""Write only a migration script to stdout for the two scratch schemas used in supplement.py."""
from pathlib import Path
import re,sys
assert __debug__ and len(sys.argv)==3
assert re.fullmatch('r2_[a-z0-9_]{2,32}',sys.argv[1])
assert re.fullmatch('daily[a-z0-9]{2,26}',sys.argv[2])
base=Path('src/main/resources/db/migration')
print("BEGIN;")
print("DO $$ BEGIN IF current_database() <> 'qfae_chain_test' THEN RAISE EXCEPTION 'wrong test database'; END IF; END $$;")
for name in sys.argv[1:]:
    print('CREATE SCHEMA '+name+'; SET LOCAL search_path='+name+';')
    for n in (7,8,9,10,12,13,14,16,17,18,21,22,23,24,25,26,27):
        path,=base.glob('V'+str(n)+'__*.sql')
        print(path.read_text(encoding='utf8'))
print('COMMIT;')
