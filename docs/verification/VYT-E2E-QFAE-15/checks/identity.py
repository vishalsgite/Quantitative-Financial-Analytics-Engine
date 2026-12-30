"""Verify the checked-out implementation and packaged BOOT-INF/classes payload."""
from pathlib import Path
import hashlib
import subprocess
import sys
import zipfile

revision='a7eb56949eda86463bafc1427615355b443d0c24'
expected='a0cf3c2827669dcf6fb705239ca3c1ff314a97239586674c7780d640f666c25e'
def sha(b):
    return hashlib.sha256(b).hexdigest()
def files():
    return sorted(p.as_posix() for name in ('src','.mvn','pom.xml')
                  for p in ([Path(name)] if Path(name).is_file() else Path(name).rglob('*')) if p.is_file())

paths=files()
assert len(paths)==489
subprocess.run(['git','diff','--quiet',revision,'--','src','.mvn','pom.xml'],check=True)
lines=[sha(Path(path).read_bytes().replace(b'\r\n',b'\n'))+'  '+path+'\n' for path in paths]
assert sha(''.join(lines).encode())==expected
jar,=Path('target').glob('*.jar')
prefix='BOOT-INF/classes/'
with zipfile.ZipFile(jar) as jf:
    entries=[n for n in jf.namelist() if n.startswith(prefix) and not n.endswith('/')]
    for n in entries:
        payload=jf.read(n)
        assert payload==(Path('target/classes')/n[len(prefix):]).read_bytes()
        if len(sys.argv)>1:
            assert payload==(Path(sys.argv[1])/n).read_bytes()
print('build',len(paths),expected)
print('packaged',len(entries),sha(jar.read_bytes()))
