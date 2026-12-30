"""Inventory only. Leave every independent campaign disposition untouched."""
from pathlib import Path
import csv,io,hashlib,re,sys,zipfile
assert __debug__
kit,catalog=map(Path,sys.argv[1:])
z=zipfile.ZipFile(kit)
source=z.read('cases.csv')
items=list(csv.DictReader(io.StringIO(source.decode('utf-8-sig'))))
ids={r['ID'] for r in items}
assert len(ids)==len(items)==814 and catalog.read_bytes()==z.read(catalog.name)
assert ids==set(re.findall(r'Q2-[A-Z0-9]+-[0-9]+',catalog.read_text(encoding='utf8')))
print('catalog and cases',len(ids),'unique',hashlib.sha256(source).hexdigest())
root=Path(__file__).resolve().parents[1]
probes=[
('Price rights closed instant','Move denial from T-1ns through T to T+1ns for an older quote.','Both T-1 and T block PRICE. OI and volume survive.'),
('History open end','Repeat with a complete candle ending at T.','A denial effective exactly T does not overlap the earlier interval.'),
('Projection quantization','Query the revision at T and one ns each side.','No round-up to a newer digest.'),
('Late retrospective decision','Correct an original grant at a later known time and replay the old view.','Past view unchanged. New decisions require a new qualified observation or valid retrospective closure.'),
('Dependency graph','Replace a price with OI, self-reference and reuse an option as spot.','Reject every change before downstream receipt.'),
('Terms and numeric integrity','Change strike, right, time, target, IV and one signed Greek in turn.','Reject all mismatches against retained evidence.'),
('Decision time','Reconstruct a prior cut later and submit an early decision.','No receipt until the verified availability instant.'),
('Disposition','Withhold parent while retaining eligible facts.','Reject. Withdrawal emits no numerics.'),
('Scalar evidence','Read returns, IV, change, spread and volatility against referenced source bars and packets.','Correct units, window, scale and exact leaf set. No mixed evaluation object.'),
('Joint curve identification','Supply identified SVI and unidentifiable SSVI.','Withhold joint shape and term values.'),
('Receipt chain','Skip predecessor, retry same bytes in another JVM, then change one number.','Reject gap and change, preserve one economic acknowledgement.'),
('Continuous hybrid','Step 150, 450 with lost book, secondary 151 and restored 150.','Source and IV follow each authorized cut. No fabricated fill or return.'),
('Independent OI','Reorder price-less OI against a complete packet with OI zero.','New OI selected without renewing price.'),
('Book restoration','Withdraw one then both sides, restore complete L200.','Only qualified packet permits spread.'),
('Bounded retry','Run automatic proof under competing historical computation.','No calculation credited after 25 s or under another cutoff.'),
('ATM concentration','Offer 48-token population including 44 options with additional ATM slots.','Reconcile each expiry, every leg, delivery and SQL parent.'),
('Sustained completion','Run 96/s for sixteen minutes with twenty second cuts.','No missing original obligations. Account for subsequent keys separately.'),
('Prefix recovery','Interrupt the 60000-journal run and reassign.','Separate 192 attempts and 96 obligated chains. Respect 58 s.'),
('Cold successor','Kill worker after committed withdrawal before projection.','Earlier view intact and current unavailable pending verified SQL.'),
('Notice receipt','Redeliver same coverage gap at two offsets.','Two physical receipts and one incident. Neither restores coverage.'),
('Clock provenance','Remove original event clock or authorized publisher.','Keep unavailable. Never silently substitute receipt.'),
('One minute budget','Timestamp event, input, calculation, committed observation, projection and consumer receipt.','Report each duration and missing clocks. Do not equate compute success with horizon readiness.')]
with (root/'delta.csv').open('w',encoding='utf8',newline='') as f:
    writer=csv.DictWriter(f,list(items[0]),lineterminator='\n')
    writer.writeheader()
    for i,(label,action,expected) in enumerate(probes,1):
        key=f'Q2-FINAL-{i:02}'
        assert key not in ids
        writer.writerow(dict(ID=key,Stage='QFAE-15',Area='Private offline acceptance',Priority='P0',Smoke=False,
            Title=label,Setup='Isolated Kafka, SQL, synthetic signed-off scopes and frozen baseline.',
            Stimulus=action,Steps='Record baseline. Apply stimulus. Read by identity and as-known time. Repeat after restart.',
            Expected=expected,Evidence='Retain original inputs, decision clocks, positions, payload comparisons and failures.',
            Status='Not run',Reference='VYT-E2E-QFAE-15'))
print(len(probes),'new independent cases, none executed as campaign')
