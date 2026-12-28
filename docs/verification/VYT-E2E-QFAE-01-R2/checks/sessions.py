"""Read-only S1 fixture plus independent serialization control on the packaged classes."""
from pathlib import Path
from datetime import datetime
import subprocess as sp
import json,sys,shutil,os
repo,day,out=map(lambda x:Path(x).resolve(),sys.argv[1:])
assert __debug__ and not any(out.is_relative_to(p) for p in (repo,day,Path.cwd()))
cp=(day/'args').read_text()
assert cp.startswith('-cp "'+day.as_posix()+os.pathsep)
out.mkdir()
(out/'args').write_text(cp.replace('-cp "', '-cp "'+out.as_posix()+os.pathsep))
shutil.copytree(repo/'src/main/resources/db/migration',out/'src/main/resources/db/migration')
path,=(repo/'src/test').rglob('ContractSessionsTest.java')
s=path.read_text(encoding='utf8')
for before,after in [
 ('var schedule=service.at(DATE,(long)i,null,cut);','emit(schedule);'),
 ('var cas=service.at(earlier,7L,null,Instant.now());','emit(service.at(earlier,7L,null,cut));emit(cas);'),
 ('assertEquals(HALTED,service.at(DATE,1L,null,during).status(end,end.plusSeconds(1)));','emit(service.at(DATE,1L,null,during));')]:
    assert s.count(before)==1
    s=s.replace(before,before+after)
s=s[:s.rindex('}')]+'''
    static void emit(ContractSessions.Schedule v) throws Exception {
        var j=new com.fasterxml.jackson.databind.ObjectMapper().findAndRegisterModules()
          .disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        Files.writeString(Path.of("schedules.jsonl"),j.writeValueAsString(v)+System.lineSeparator(),
                          StandardOpenOption.CREATE,StandardOpenOption.APPEND);
    }
    public static void main(String[] args)throws Exception{
        new ContractSessionsTest().mixedTradingDateAndAllFrames();
        new ContractSessionsTest().auctionScheduleIsNotAnIndexTradeOrAConstituentGrant();
        new ContractSessionsTest().scopedHaltsCorrectionsAndCalendarCutsSurviveReopen();
    }
}
'''
(out/path.name).write_text(s,encoding='utf8')
sp.run(['javac','-proc:none','-encoding','UTF-8','@args','-d','.',path.name],cwd=out,check=True)
sp.run(['java','-Xmx360m','-Duser.timezone=UTC','@args','com.marketdata.historical.coverage.ContractSessionsTest'],cwd=out,check=True)
rows=[json.loads(line) for line in (out/'schedules.jsonl').read_text().splitlines()]
assert len(rows)==10
for n,row in enumerate(rows[:7],1):
    assert n==row['token']
    minutes=(datetime.fromisoformat(row['close'])-datetime.fromisoformat(row['open'])).total_seconds()/60
    assert minutes==(390 if n in [3,4] else 375)
    if n in [2,5]:
        assert row['settlementReferenceStart']=='2026-12-08T09:30:00Z'
        assert row['settlementReferenceEnd']=='2026-12-08T10:00:00Z'
    else:
        assert row['settlementReferenceStart']==row['settlementReferenceEnd']==None
    if n!=7:assert row['auctionEnd']==row['confirmationEnd']==None
assert rows[7]['uncertainFrom']=='2026-12-04T09:45:00Z'
assert rows[8]['auction']=='SCHEDULED' and rows[8]['auctionEnd']=='2026-12-04T10:00:00Z'
assert rows[8]['confirmationEnd']=='2026-12-04T10:05:00Z'
assert rows[9]['exceptions'][0]['action']=='HALT'
print("10 schedules, mixed grid, settlement reference, uncertain interval, auction and halt verified")
