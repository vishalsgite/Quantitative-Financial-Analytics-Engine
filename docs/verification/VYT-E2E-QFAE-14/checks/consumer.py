"""Isolated, deny-by-default wire witness. No live consumer or FE writes."""
from datetime import datetime
from copy import deepcopy
from pathlib import Path
import hashlib, json, sys
from jsonschema import Draft202012Validator, FormatChecker

assert __debug__
home=Path(__file__).resolve().parent.parent
schema=json.loads((home/'analytical-v1.schema.json').read_text())
Draft202012Validator.check_schema(schema)
validator=Draft202012Validator(schema,format_checker=FormatChecker())
def check(payload):
    defect=next(validator.iter_errors(payload),None)
    if defect:
        raise ValueError((list(defect.path),defect.message[:175]))
    t=datetime.fromisoformat
    assert t(payload['market'])<=t(payload['knowledge'])<=t(payload['asOf'])
    assert all(t(payload['available'])>=t(payload['delivery'][x]) for x in ('projected','acknowledged','calculated'))
    # An as-known reconstruction remains an offline replay even on the original historical date.
    assert not payload['featureIngestion'] and not payload['predictionInputs']
    keys=set()
    for sample in payload['observations']:
        assert sample['identity'] not in keys
        keys.add(sample['identity'])
        e=sample['evidence']
        if sample['usage']=='OBSERVED':
            assert t(e['at'])<=t(payload['market']) and t(e['at'])<=t(e['receipt'])<=t(e['known'])<=t(payload['knowledge'])
            assert e['target']['underlyingId']==payload['underlying']
            assert e['clock'] in ('EXCHANGE','LAST_TRADE') and e['source']['nativeId']==e['target']['canonicalId']
        if sample['usage']=='MODEL_ESTIMATE':
            assert e['option'] in keys and e['spot'] in keys
            if e['parameters']['model']=='BLACK_76': assert e['future'] in keys
    return payload

def mutation(payload):
    rejected=0
    for key,value in [('schema','unknown'),('predictionInputs',True),('featureIngestion',True),
                      ('asOf','2001-01-01T00:00:00Z'),('extra',True),('disposition','WITHDRAWN'),
                      ('observation',None),('futureReturn',1)]:
        altered=deepcopy(payload)
        if key=='observation': altered['observations'][0]['financialEvidence']=False
        elif key=='futureReturn': altered['observations'][0]['evidence'][key]=value
        else: altered[key]=value
        try:check(altered)
        except (ValueError,AssertionError):rejected+=1
        else:raise AssertionError(key)
    return rejected

def validate(directory):
    packets={}
    for path in sorted(directory.glob('read-*.json')):
        data=check(json.loads(path.read_bytes()))
        capture=directory/(path.name[5:])
        assert data['resultHash']==hashlib.sha256(capture.read_bytes()).hexdigest()
        assert data['digest']==hashlib.sha256((directory/(data['digest']+'.json')).read_bytes()).hexdigest()
        packets[path.stem[5:]]=data
    assert len(packets)==5
    head=packets['authority-HEAD']
    revoked=packets['authority-PRICE_REVOKE']
    assert head['digest']==revoked['predecessor'] and head['replay']!=revoked['replay']
    def lookup(payload,group):
        return next(m for m in payload['observations'] if m['evidence'].get('group')==group
                    and m['evidence']['target']['product']=='OPTION')
    assert lookup(head,'BOOK')['evidence']['depth']==5
    assert lookup(revoked,'BOOK')['usage']=='WITHDRAWN'
    assert lookup(revoked,'PRICE')['evidence']['source']['provider']=='KITE'
    assert lookup(revoked,'OI')['evidence']['source']['provider']=='DHAN'
    assert lookup(revoked,'OI')['evidence']['fields']['OI']==0
    print('deliveries',len(packets),'items',sum(len(x['observations']) for x in packets.values()),
          'rejected mutations',mutation(head))
    return head

if __name__=='__main__':
    for example in ('example-fields.json','example-withdrawal.json'):
        check(json.loads((home/example).read_bytes()))
    head=validate(Path(sys.argv[1]))
    for name in sys.argv[2:]:
        for f in sorted(Path(name).glob('audit-*.json')):
            data=check(json.loads(f.read_bytes()))
            assert not any(m['financialEvidence'] for m in data['observations'])
            print(f.name,data['disposition'],len(data['sections']))
