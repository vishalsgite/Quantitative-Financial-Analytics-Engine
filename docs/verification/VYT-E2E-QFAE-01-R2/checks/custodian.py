"""Offline independent projection receipt, outside both the SQL writer and verifier."""
from pathlib import Path
import json, hashlib, sys, subprocess, os

def sha(b):
    return hashlib.sha256(b).hexdigest()

def raw(o):
    return json.dumps(o,separators=(',',':'),ensure_ascii=False).encode()

def receipt(manifest):
    proof=json.loads(manifest.read_bytes())
    prior=''
    pos=0
    for part in proof['segments']:
        assert part['previous']==prior and part['from']==pos
        data=(manifest.parent/part['file']).read_bytes()
        assert sha(data)==part['sha256']
        events=data.splitlines()
        assert len(events)==part['records']
        for line in events:
            row=json.loads(line)
            assert pos<=row['offset']<part['until']
            prior=sha(raw(['shadow-projection-v1',prior,part['topic'],part['partition'],row['offset'],
                            row['timestamp'],row['key'],row['value']]))
            pos=row['offset']+1
        assert prior==part['terminal'] and pos==part['until']
    return sha(manifest.read_bytes())

if __name__=='__main__':
    assert __debug__
    d=Path(sys.argv[1]).resolve()
    cp=Path(sys.argv[2]).resolve(strict=True)
    assert not d.is_relative_to(Path.cwd())
    d.mkdir()
    parts=[]
    end=0
    prior=''
    for k in range(4):
        f=d/('part%d.ndjson'%k)
        start=end
        first=prior
        with f.open('xb') as out:
            for j in range(4096):
                ts=1796800000000+end
                key='contract-'+str(end%11)
                value=raw(dict(cut=end,close='105.05',oi=j%17,volume=5000+j)).decode()
                prior=sha(raw(['shadow-projection-v1',prior,'independent',0,end,ts,key,value]))
                out.write(raw(dict(offset=end,timestamp=ts,key=key,value=value))+b'\n')
                end+=1
        parts.append(dict(topic='independent',topicId='A',partition=0,file=f.name,until=end,previous=first,
                          terminal=prior,sha256=sha(f.read_bytes()),records=4096,**{'from':start}))
    m=d/'manifest.json'
    m.write_bytes(raw(dict(version=1,epoch='qualification-1',cluster='synthetic',segments=parts)))
    pin=receipt(m)
    (d/'args').write_text(cp.read_text().replace('-cp "', '-cp "'+d.as_posix()+os.pathsep))
    subprocess.run(['javac','-proc:none','-encoding','UTF-8','@args','-d','.',Path(__file__).resolve().with_name('ArchiveRead.java')],cwd=d,check=True)
    subprocess.run(['java','-Xmx240m','-XX:ActiveProcessorCount=2','@args','com.qfae.ingestion.shadow.ArchiveRead',
                    m,pin,str(end),prior,'mutate'],cwd=d,check=True)
    assert receipt(m)==pin
