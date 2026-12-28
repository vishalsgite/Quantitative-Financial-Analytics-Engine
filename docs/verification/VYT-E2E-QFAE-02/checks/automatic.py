"""Extend only the R2 synthetic QFAE schedule. Keep passive producer and SQL assertions."""
from pathlib import Path
import sys

assert __debug__ and len(sys.argv) == 6
root = Path.cwd()/'docs/verification/VYT-E2E-QFAE-01-R2/checks'
work = Path(sys.argv[4]).resolve()
assert not work.is_relative_to(Path.cwd())
source = (root/'members.py').read_text(encoding='utf8')
marker = 'scratch=work.with_name'
assert source.count(marker) == 1
before = '''new ChainCut.Carry(0,0,"mbdc:"+CutIdentity.hash("zero-fixture"),
                "synthetic",start,expiry(d),start)'''
method = """
    static ChainCut.Carry synthetic(UUID spot, LocalDate d) {
        var first = start.plusSeconds(86400);
        var last = start.plusSeconds(30*86400);
        var rate = new DatedCarry.Curve(DatedCarry.Kind.RATE,"synthetic-r1","INR",
                DatedCarry.Quote.SIMPLE,start,last,start,start,
                List.of(new DatedCarry.Knot(first,.041),new DatedCarry.Knot(last,.061)));
        var div = new DatedCarry.Curve(DatedCarry.Kind.DIVIDEND,"synthetic-q1","INR",
                DatedCarry.Quote.ANNUAL_EFFECTIVE,start,last,start,start,
                List.of(new DatedCarry.Knot(first,.013),new DatedCarry.Knot(last,.016)));
        var policy = new PricingInputs.Policy("synthetic-v1",d.equals(day)
                ? PricingInputs.Selection.CARRY_FORWARD : PricingInputs.Selection.AUTO,
                PricingInputs.Convention.EUROPEAN_INR_PER_UNIT,PricingInputs.Authority.OFFLINE_ATTESTED,
                "qualified-fixture",spot,expiry(d),true,rate,div,null,null);
        return new ChainCut.Carry(null,null,rate.reference(),div.reference(),start,last,start,null,policy);
    }
""".replace("DatedCarry.", "com.qfae.pricing.service.DatedCarry.")
source = source.replace(marker, """
assert driver.count(before)==1
driver = driver.replace(before,'synthetic(spot,d)')
driver = driver.replace(edit, "code = code.replace('scan(CUT.lifecycle());', 'scan(CUT.lifecycle()); scan(CUT.work());')\\ncode = "+repr(method)+" + code\\n"+edit)
""" + marker)
sys.argv.append("automatic")
exec(compile(source, str(root/'members.py'), 'exec'), dict(globals(), __file__=str(root/'members.py')))
