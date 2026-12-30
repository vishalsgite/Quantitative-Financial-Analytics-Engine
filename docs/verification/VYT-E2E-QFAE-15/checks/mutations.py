"""Black-box v1 tampering cases. Use the published example."""
from copy import deepcopy
from pathlib import Path
import json,sys,runpy
parent=Path(__file__).resolve().parents[2]/'VYT-E2E-QFAE-14'
def cases(sample):
    for i in range(10):
        doc=deepcopy(sample)
        obs=doc['observations']
        model=obs[-1]['evidence']
        if i==0:model['option']=obs[-4]['identity']
        if i==1:model['spot']=model['option']
        if i==2:model['option']=obs[-1]['identity']
        if i==3:model['parameters']['strike']=26000
        if i==4:model['inversion']['impliedVolatility']=.78
        if i==5:model['parameters']['time']=-1
        if i==6:model['inversion']['targetPremium']=-150
        if i==7:model['parameters']['call']=False
        if i==8:doc['disposition']='WITHHELD'
        if i==9:
            doc['available']=doc['market']
            for key in ('calculated','projected','acknowledged'):doc['delivery'][key]=doc['market']
        yield i+1,doc
if __name__=='__main__':
    before=sys.argv[1]=='before'
    test=runpy.run_path(str(parent/'checks/consumer.py' if before else Path(__file__).with_name('consumer.py')))['check']
    payload=json.loads((parent/'example-fields.json').read_bytes())
    test(payload)
    for number,doc in cases(payload):
        try:test(doc)
        except (AssertionError,ValueError): result=False
        else:result=True
        print(number,'accepted' if result else 'rejected')
        assert result==before
