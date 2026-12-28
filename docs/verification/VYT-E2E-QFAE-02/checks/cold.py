"""R2 cold observer extended to compare absent legs and early unavailable cuts."""
from pathlib import Path
import subprocess as sp, sys, os
root = Path('docs/verification/VYT-E2E-QFAE-01-R2/checks')
review, cp, out = [Path(a).resolve() for a in sys.argv[1:]]
assert __debug__ and not out.is_relative_to(Path.cwd()) and cp.is_file()
out.mkdir()
source = (root/'ColdContracts.java').read_text(encoding='utf8')
for old,new in [
    ('events.size()==2 && contracts.size()==8',
     'events.values().stream().filter(ChainCutAnalytics.Envelope::eligibleForPointInTime).count()==2 && contracts.size()>=8'),
    ('Collections.reverse(inputs);','Collections.reverse(inputs); inputs.addAll(List.copyOf(inputs));'),
    ('for(var leg:actual.payload().legs()) {', '''for(var id:actual.expectedContracts()) {
                var leg=actual.payload()==null ? null : actual.payload().legs().stream()
                        .filter(row -> row.contract().equals(id)).findFirst().orElse(null);'''),
    ('leg.contract()', 'id'),
    ('" route captures, 2 chains and 8 contracts including first cohort"',
     '" captures including duplicates, "+covered.size()+" chains, "+reproduced.size()+" contracts"')]:
    assert old in source
    source = source.replace(old,new)
java = out/'ColdContracts.java'
java.write_text(source,encoding='utf8')
args = out/'args'
args.write_text(cp.read_text().replace('-cp "', '-cp "'+out.as_posix()+os.pathsep))
sp.run(['javac','-proc:none','-encoding','UTF-8','@'+str(cp),'-d',out,java],check=True)
sp.run(['java','-Xmx350m','@'+str(args),'com.qfae.ingestion.shadow.ColdContracts',review],check=True)
