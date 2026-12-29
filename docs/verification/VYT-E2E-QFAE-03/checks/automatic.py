"""Preserve QFAE-02 passive price assertions and add provider policy, committed Dhan readers and SQL diagnostics."""
from pathlib import Path
import sys

base = Path(__file__).resolve().parents[2]/'VYT-E2E-QFAE-02/checks/automatic.py'
method3 = """
    static ChainCutAnalytics.Policy providers() throws Exception {
        var rules = new ArrayList<ProviderPolicy.Rule>();
        for (var p : Product.values()) for (var g : ProviderFields.Group.values()) {
            int levels = g == ProviderFields.Group.BOOK ? 5 : 0;
            rules.add(new ProviderPolicy.Rule(p,null,g,List.of(
                    new ProviderPolicy.Choice(ProviderFields.Provider.DHAN,"FULL",Duration.ofSeconds(3),levels),
                    new ProviderPolicy.Choice(ProviderFields.Provider.KITE,"KITE_V3",Duration.ofSeconds(5),levels))));
        }
        var policy = new ProviderPolicy("offline-fixture-03",ProviderPolicy.Mode.HYBRID,"qualified-fixture",
                start.atZone(ZoneId.of("Asia/Kolkata")).toLocalDate(),128,rules);
        var display = new ChainCutAnalytics.Display(BigDecimal.valueOf(200),20);
        J.writeValue(dir.resolve("provider-plan.json").toFile(),new SourceLedger.Plan(policy,display,List.of()));
        var c = ChainCutAnalytics.Policy.defaults();
        return new ChainCutAnalytics.Policy(c.pricing(),c.baselineAge(),c.fitSweeps(),display,null,policy);
    }
"""
# The observer has already obtained the actual input topics, assignments and dates from the upstream rehearsal.
target = "(out/'ApplicationProbe.java').write_text(probe,encoding='utf8')"
update = """probe=probe.replace('"--qfae.evidence.enabled=true",','"--qfae.evidence.enabled=true","--qfae.evidence.provider-plan="+dir.resolve("provider-plan.json"),')
probe=probe.replace('null,2)).toList(),List.of(),null,null);','null,2)).toList(),List.of(),null,null,providers());')
assert 'null,null,providers());' in probe and '--qfae.evidence.provider-plan=' in probe
"""
driver_edit = 'assert script.count('+repr(target)+')==1\nscript=script.replace('+repr(target)+','+repr(update+target)+')\n'+"""(driver/'driver.py').write_text(script,encoding='utf8')\n"""
code = base.read_text(encoding='utf8')
assert code.count('repr(method)') == 1
code = code.replace('repr(method)','repr(method3+method)').replace('scan(CUT.work());','scan(CUT.work()); scan(V1); scan(V2);')
code = code.replace('driver = driver.replace(edit, "code =','driver = driver.replace(edit, driver_edit+"code =')
exec(compile(code,str(base),'exec'),dict(globals(),__file__=str(base)))
