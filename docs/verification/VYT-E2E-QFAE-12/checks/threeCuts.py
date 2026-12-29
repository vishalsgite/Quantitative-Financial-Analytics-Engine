"""Compile a second packaged rehearsal using the same driver with three requested times."""
from pathlib import Path
import sys
source=Path('src/test/java/com/qfae/ingestion/shadow/HistoryRehearsal.java').read_text()
assert source.count('ResearchTest.job(')==3 and source.count('measure(root,job);')==1
# Measurement has its own one-cut treatment and control. Retain all transactional and SQL checks.
source=source.replace('measure(root,job);','').replace('ResearchTest.job(','threeCuts(')
driver="""public class ThreeCutDriver {
    static HistoryBatch threeCuts(int stage, String previous) {
        return HistoryTest.change(ResearchTest.job(stage,previous), node -> {
            var cuts=HistoryTest.nodeAt(node,"/research").putArray("cuts");
            for (var at : List.of(PortfolioTest.A,PortfolioTest.B,PortfolioTest.C))
                cuts.add(at.toString());
        });
    }"""
source=source.replace('public class HistoryRehearsal {',driver)
Path(sys.argv[1],'ThreeCutDriver.java').write_text(source,encoding='utf-8')
