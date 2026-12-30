"""Run on new disposable scratch only. All adapter arguments are absolute paths."""
import hashlib,json,shutil,sys,subprocess,tempfile
from pathlib import Path
jdbc,fixture,margs,qargs=sys.argv[1:]
fixture=Path(fixture)
root=Path(tempfile.mkdtemp(dir=Path.cwd(),prefix="archive"))
store=root/'all'
store.mkdir()
def invoke(log,cp,cls,*args):
    path=root/(log+'.log')
    with path.open('wb') as fp:
        done=subprocess.run(['java','-XX:ActiveProcessorCount=2','-Xmx330m','@'+cp,cls,*map(str,args)],stdout=fp,stderr=subprocess.STDOUT)
    text=path.read_text(encoding='utf-8',errors='replace')
    if done.returncode: raise AssertionError(text[-1800:])
    return text
def sha(raw):
    return hashlib.sha256(raw).hexdigest()
def publish(i,prev):
    d=root/str(i)
    d.mkdir()
    src=fixture/str(i)/'seed.json'
    copy=d/'seed.json'
    shutil.copyfile(src,copy)
    p=d/'publisher'
    command=invoke('approve'+str(i),margs,'com.marketdata.historical.qualified.ApprovalSource',copy,p,prev)
    pins=command.split('BUNDLE ')[-1].split()[:4]
    assert len(pins)==4 and len(pins[0])==64
    (d/'pins.txt').write_text(' '.join(pins))
    for file in p.glob('*.json'):
        if file.name=='authority.json' and i: continue
        dst=store/file.name
        if dst.exists(): assert dst.read_bytes()==file.read_bytes()
        else:shutil.copyfile(file,dst)
    manifest=json.loads((store/(pins[0]+'.json')).read_bytes())
    assert manifest.get('previous')==(None if not i else prev)
    pages=manifest['parts'][11]['pages']
    target=[store/(p+'.json') for p in pages]
    assert all(sha(f.read_bytes())==pin for f,pin in zip(target,pages))
    assert len(pages)==4
    assert sum(len(json.loads((store/(name+'.json')).read_bytes())['items']) for part in manifest['parts'] for name in part['pages'])==105
    print('MBDC',i,'revision=',manifest['revision']['id'],'dataset=',manifest['revision']['researchDatasetId'],'metadata=',manifest['revision']['outputContentHash'],'approval=',manifest['approval'],'manifest=',pins[0],'previous=',prev,'rows=105','pages=',pages,flush=True)
    return pins[0],target
def negative(label,mode):
    print('PROBE',label,invoke(label,qargs,'com.qfae.ingestion.shadow.ArchiveAdapter',root,mode,jdbc).strip(),flush=True)
a,(p1,p2,*_)=publish(0,'NONE')
p2bytes=p2.read_bytes()
p2.unlink()
negative('A-page2-absent-before-B','missing')
b,(_,b2,*_)=publish(1,a)
negative('A-page2-absent-after-B','missing')
p2.write_bytes(b2.read_bytes())
negative('B-page2-in-A','corruption')
p2.write_bytes(p2bytes)
approved=p1.read_bytes()
page=json.loads(approved)
assert page['items'][1]['observation']['close']==102
page['items'][1]['observation']['close']=103
assert approved.count(b'"close":102')>=1
mutated=approved.replace(b'"close":102',b'"close":103',1)
assert json.loads(mutated)==page and len(mutated)==len(approved)
p1.write_bytes(mutated)
print('FIELD mutation=observation.close old=102 new=103 original=',sha(approved),'new=',sha(mutated))
negative('changed-close','corruption')
p1.write_bytes(approved)
text=invoke('approved',qargs,'com.qfae.ingestion.shadow.HistoryAdapter',root,'db')
for line in text.splitlines():
    if line.startswith(('ROW ','VIEW ','AS_OF ','LOSER_VIEW','ATTEMPTS')):
        print(line)
assert 'AS_OF K1=true K2=true K3=true' in text
assert 'values=323 beforeAfterByteEqual=true' in text
print('SUCCESS archive')
