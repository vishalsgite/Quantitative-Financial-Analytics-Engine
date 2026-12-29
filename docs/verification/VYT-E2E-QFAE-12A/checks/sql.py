"""Generate the cross-build producer with real PostgreSQL queries and disposable temporary tables."""
from pathlib import Path
import sys
path=Path(sys.argv[1]).resolve()
path.mkdir()
test=Path('../Market-Broker-Data-Cluster/src/test/java/com/marketdata/historical/qualified/QualifiedExportTest.java')
s=test.read_text().replace('class QualifiedExportTest','class SqlWitness')
s=s.replace('var db=mock(JdbcTemplate.class);','''var db=new JdbcTemplate(new org.springframework.jdbc.datasource.SingleConnectionDataSource(
                "jdbc:postgresql://127.0.0.1:57282/qfae_chain_test","postgres","",true));
        db.execute("create temporary table research_dataset_constituents (research_dataset_revision_id uuid)");
        db.execute("create temporary table historical_archive_outbox (logical_event_id uuid primary key, revision int, source_system text, created_at timestamptz, payload jsonb)");
        db.execute("create temporary table market_revision (root uuid, revision int, available_at timestamptz, payload jsonb)");
        UUID selected=null;
        HistoricalArchiveRecord sample=null;''')
a=s.index('                    when(db.queryForObject')
b=s.index('                    when(candles',a)
s=s[:a]+'''                    db.update("insert into historical_archive_outbox values(?,?,?,?,?::jsonb)",root,0,a.sourceSystem(),
                            java.sql.Timestamp.from(a.ingestedAt()),JSON.writeValueAsString(a));
                    if(selected==null) { selected=root;sample=a; }
'''+s[b:]
a=s.index('        when(db.queryForObject')
b=s.index('        when(members',a)
s=s[:a]+'''        for(var ignored:parts) db.update("insert into research_dataset_constituents values(?)",revision.id());
'''+s[b:]
s=s.replace('        var journal=', '''        var change=JSON.createObjectNode().put("action","REPLACE").put("kind","HISTORY")
                .put("availableAt",cutoff.toString()).put("root",selected.toString()).put("revision",1)
                .put("analyticsEligible",false);
        change.set("bar",JSON.valueToTree(sample));
        db.update("insert into market_revision values(?,?,?,?::jsonb)",selected,1,java.sql.Timestamp.from(cutoff),change.toString());
        var replace=producer.publish(plan,out);
        assertNotEquals(digest,replace);
        change.remove("bar");
        change.put("revision",2).put("action","WITHDRAW").put("availableAt",cutoff.plusSeconds(1).toString());
        db.update("insert into market_revision values(?,?,?,?::jsonb)",selected,2,java.sql.Timestamp.from(cutoff.plusSeconds(1)),change.toString());
        assertEquals(replace,producer.publish(plan,out));
        var withdraw=producer.publish(new Request(revision.id(),cutoff.plusSeconds(1),cutoff.plusSeconds(1),
                "offline",replace,index,10000,3,4000000),out);
        assertNotEquals(replace,withdraw);
        db.update("delete from historical_archive_outbox where logical_event_id=?",selected);
        assertThrows(org.springframework.dao.EmptyResultDataAccessException.class,()->producer.publish(plan,out));
        System.out.println("REVIEW "+replace+" "+withdraw);
        var journal=''')
a=s.index('                    when(candles.at')
b=s.index('                }',a)
s=s[:b]+s[a:b].replace('Time(),cutoff)', 'Time(),cutoff.plusSeconds(1))')+s[b:]
(path/'SqlWitness.java').write_text(s)
