"""Create the paired cost and provider timing tables from the saved logs."""
from pathlib import Path
import sys
from collections import Counter
import re

assert __debug__
root,out=map(Path,sys.argv[1:])
def log(label):
    return (root/(label+'.log')).read_text(encoding='utf8',errors='replace').splitlines()

with (out/'cost.tsv').open('x',encoding='utf8',newline='') as f:
    f.write('trial\tjob\tround\tn\tperSec\tmedianNs\tp95Ns\tallocBytes\tCPUcores\theapBytesAtExit\n')
    for trial in ['before','after','after2','before2']:
        rows=log(trial)
        heap,=[line.split('=')[-1] for line in rows if line.startswith('heapUsed=')]
        rounds=Counter()
        for row in rows:
            if ' perSec=' not in row:continue
            label,*args=row.split()
            rounds[label]+=1
            data=[arg.split('=')[1] for arg in args]
            assert len(data)==6
            f.write('\t'.join([trial,label,str(rounds[label]),*data,heap])+'\n')
        assert len(rounds)==10 and set(rounds.values())=={3}

with (out/'provider.tsv').open('x',encoding='utf8',newline='') as f:
    f.write('job\tn\tperSec\tp50ns\tp95ns\tp99ns\tp999ns\tmaxNs\tallocBytes\tCPUcores\tcollections\theapAfterBytes\n')
    rows=log('provider')
    costs=[s for s in rows if s.startswith('COST\t')]
    names = {'Kite-option','Dhan-reference','synthetic-Dhan-pricing','hybrid-reference',
             'two-price-selection','bands-5','bands-20','bands-200','vendor-scenario',
             'transition','transition-with-pricing','replay'}
    assert len(costs)==len(names) and {row.split('\t')[1] for row in costs}==names
    for row in costs:
        f.write(row.split('\t',1)[1]+'\n')
    for line in rows:
        if re.match(r'^(PROFILE|PROVIDER|Total: reserved=|\s*-\s+Java Heap \()',line):print(line)

with (out/'warm.tsv').open('x',encoding='utf8',newline='') as f:
    f.write('trial\tround\tphase\tn\tperSec\tmedianNs\tp95Ns\tallocBytes\tCPUcores\n')
    for trial in ['before','after','after2','before2']:
        rounds=[s.split() for s in log('warm'+trial) if ' perSec=' in s]
        assert [args[0] for args in rounds]==['warm']*4+['measure']*6
        for i,(label,*args) in enumerate(rounds,1):
            f.write('\t'.join([trial,str(i),label,*[arg.split('=')[1] for arg in args]])+'\n')

with (out/'paired.tsv').open('x',encoding='utf8',newline='') as f:
    f.write('trial\tround\tphase\tn\tperSec\tmedianNs\tp95Ns\tallocBytes\tCPUcores\n')
    lines = log('pair')
    assert len(set(row.split()[-1] for row in lines if row.startswith('WORKER ')))==2
    calls=[row.split() for row in lines if ' perSec=' in row]
    assert len(calls)==48
    for i,(label,*args) in enumerate(calls):
        r=i//2+1
        assert label==('before' if (i//2+i)%2==0 else 'after')
        f.write('\t'.join([label,str(r),'warm' if r<=8 else 'measure',*[arg.split('=')[1] for arg in args]])+'\n')
