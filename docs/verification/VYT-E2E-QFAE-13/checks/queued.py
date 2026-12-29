"""Queue over-limit research, wrong predecessor, three large revisions, duplicate and withdrawal on one partition."""
from pathlib import Path
import sys
assert __debug__
out=Path(sys.argv[1]).resolve()
assert not out.is_relative_to(Path.cwd()/'src')
base=Path('src/test/java/com/qfae/ingestion/shadow/HistoryRehearsal.java').read_text()
def save(name,s):
    with (out/(name+'.java')).open('x',encoding='utf8') as f:
        f.write(s.replace('class HistoryRehearsal','class '+name))
three="""    static HistoryBatch threeCuts(int stage,String previous) {
        return HistoryTest.change(ResearchTest.job(stage,previous),node->{
            var cuts=HistoryTest.nodeAt(node,"/research").putArray("cuts");
            for(var at:List.of(PortfolioTest.A,PortfolioTest.B,PortfolioTest.C)) cuts.add(at.toString());
        });
    }
"""
base=base.replace('    static final String PREFIX',three+'    static final String PREFIX')
save('ThreeCutDriver',base.replace('ResearchTest.job(0,null)','threeCuts(0,null)').replace('ResearchTest.job(1,initial)','threeCuts(1,initial)').replace('ResearchTest.job(2,corrected)','threeCuts(2,corrected)'))
s=base.replace('        measure(root,job);','''        assertTrue(research);
        var hot=change(threeCuts(0,null),node->node.put("series",id(4517).toString()));
        String large=save(hot,root);''')
s=s.replace('PREFIX,root,LIMITS,30000,1','PREFIX,root,new Limits(id(0),job.view(),7000000,10000,4,10),60000,7')
s=s.replace('                for(var hash:attempts) {','''                producer.send(new ProducerRecord<>(INPUT,hot.series().toString(),large)).get();
                producer.send(new ProducerRecord<>(INPUT,seriesId.toString(),bad)).get();
                for(var hash:attempts) producer.send(new ProducerRecord<>(INPUT,seriesId.toString(),hash)).get();
                for(var hash:attempts) {
                    if(roll==0) {''')
s=s.replace('                    producer.send(new ProducerRecord<>(INPUT,job.series().toString(),hash)).get();','')
s=s.replace('                    var elapsed=(System.nanoTime()-start)/1e6;', '''                    System.out.println("HISTORY seven queued wall_ms="+(System.nanoTime()-start)/1e6);
                    var statuses=sql.queryForList("select disposition from history_attempt where topic=? order by position_id",String.class,INPUT);
                    System.out.println("HISTORY queued dispositions="+statuses);
                    assertEquals(7,statuses.size());
                    assertEquals("QUARANTINE_OUTPUT_BUDGET",statuses.getFirst());
                    assertTrue(statuses.get(1).startsWith("QUARANTINE_"));
                    assertEquals(Collections.nCopies(5,"COMPLETE"),statuses.subList(2,7));
                    assertTrue(local.asOf(hot.series(),hot.knowledge()).isEmpty());
                    }''')
s=s.replace('"HISTORY cold_ms="+elapsed+" bytes="','"HISTORY queued bytes="')
save('Queued',s)
