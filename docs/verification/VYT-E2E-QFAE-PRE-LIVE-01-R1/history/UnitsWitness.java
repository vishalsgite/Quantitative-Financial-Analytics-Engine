package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.*;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.transaction.support.TransactionTemplate;
import static com.qfae.ingestion.shadow.HistoryRehearsal.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static org.junit.jupiter.api.Assertions.*;

/** Synthetic quantity evidence changes at fixed market, archive and revision. */
public class UnitsWitness {
    static final String SCOPE="/slices/8/pages/1";
    static final String ID=id(2).toString();
    static final String RECORD=id(12004).toString();
    static final Instant END=T.plusSeconds(300);
    static final List<String> HASHES=new ArrayList<>();
    static final long[] EXPECTED={-1,6500,-1,6500};
    static final HistoryBatch ORIGINAL=change(PositioningTest.matched(),x->{
        for(String path:List.of("/response/page/items/1","/proofs/1/archive","/proofs/1/decision/eligibleCandle"))
            nodeAt(x,SCOPE+path).put("openInterest",100);
    });
    static final Instant K=ORIGINAL.knowledge();

    static void commands(Path dir) throws Exception {
        for(int n=0;n<=4;n++) {
            final int i=n;
            var job=change(ORIGINAL,x->{
                var t=K.plusSeconds(i);
                x.put("cause",id(500+i).toString()).put("knowledge",t.toString())
                        .put("received",t.toString()).put("approved",t.toString());
                if(i>0)x.put("predecessor",HASHES.getLast());
                if(i%2==0)nodeAt(x,"/policy").putArray("units");
                else nodeAt(x,"/policy/units/0").put("reference","synthetic-oi-"+i).put("knownAt",t.toString());
                if(i==4){x.put("withdraw",true);x.putArray("slices");}
            });
            byte[] cmd=bytes(job);
            String hash=digest(cmd);
            HASHES.add(hash);
            Files.write(dir.resolve(hash+".json"),cmd,StandardOpenOption.CREATE_NEW);
            if(i<4) {
                var input=JSON.readTree(cmd);
                assertEquals(100,input.at(SCOPE+"/proofs/1/archive/openInterest").longValue());
                assertEquals(RECORD,input.at(SCOPE+"/proofs/1/archive/recordId").textValue());
                assertEquals(ID,input.at(SCOPE+"/proofs/1/archive/canonicalInstrumentId").textValue());
                assertEquals(65,input.at("/slices/8/pin/contract/lotSize").intValue());
                assertEquals(i%2,input.at("/policy/units").size());
                assertEquals(1,input.at("/policy/positioning/volumeUnits").size());
                assertEquals(ORIGINAL.revisionId(),job.revisionId());
                assertArrayEquals(bytes(ORIGINAL.slices()),bytes(job.slices()));
            }
            System.out.println("COMMAND i="+i+" digest="+hash+" known="+job.knowledge()+" predecessor="+job.predecessor());
        }
        System.out.println("PIN canonical="+ID+" record="+RECORD+" snapshot="+ORIGINAL.revisionId()+" market="+ORIGINAL.market()+
                " archive="+digest(bytes(ORIGINAL.slices()))+" series="+ORIGINAL.series()+" bucketEnd="+END);
    }
    static void inspect(JsonNode r,int n) {
        if(n==4) {
            assertEquals("WITHDRAWN",r.required("disposition").textValue());
            assertTrue(r.required("reconstruction").isNull());
            System.out.println("OBS i=4 WITHDRAWN");
            return;
        }
        var cuts=r.at("/reconstruction/positioning/cuts");
        assertEquals(4,cuts.size());
        var target=new ArrayList<JsonNode>();
        for(var i:cuts.required(0).required("instruments"))
            if(ID.equals(i.at("/mark/contract/canonicalId").textValue()))target.add(i);
        assertEquals(1,target.size());
        var row=target.getFirst();
        var m=row.required("mark");
        assertEquals(END,Instant.parse(m.required("cut").asText()));
        assertEquals(K.plusSeconds(n),Instant.parse(m.required("known").asText()));
        assertEquals(65,m.at("/contract/lotSize").intValue());
        assertEquals(100,m.required("rawOi").longValue());
        assertEquals(530,m.required("rawInterval").longValue());
        assertEquals(34450,m.required("interval").decimalValue().longValueExact());
        if(EXPECTED[n]<0) {
            assertTrue(m.required("oiMultiplier").isNull());
            assertTrue(row.required("units").isNull());
            assertTrue(row.required("contracts").isNull());
        } else {
            assertEquals(65,m.required("oiMultiplier").intValue());
            assertEquals(EXPECTED[n],row.required("units").decimalValue().longValueExact());
            assertEquals(100,row.required("contracts").decimalValue().longValueExact());
        }
        int matches=0;
        for(var b:r.at("/reconstruction/bars")) {
            if(!m.required("id").equals(b.required("id")))continue;
            matches++;
            assertEquals(RECORD,b.required("records").required(4).asText());
            assertEquals(100,b.required("oi").longValue());
        }
        assertEquals(1,matches);
        System.out.println("OBS i="+n+" mark="+m.get("id")+" known="+m.get("known")+" raw="+m.get("rawOi")+
                " multiplier="+m.get("oiMultiplier")+" contracts="+row.get("contracts")+" units="+row.get("units")+
                " rawVolume="+m.get("rawInterval")+" volumeUnits="+m.get("interval"));
    }
    static void execute(String jdbc,Path dir) throws Exception {
        String schema="hist_"+UUID.randomUUID().toString().replace("-","");
        var ds=new SingleConnectionDataSource(jdbc+"?currentSchema="+schema,"postgres","",true);
        var db=new JdbcTemplate(ds);
        var broker=new EmbeddedKafkaKraftBroker(1,1,INPUT,OUTPUT).brokerProperties(Map.of(
                "offsets.topic.replication.factor","1","group.initial.rebalance.delay.ms","0",
                "transaction.state.log.replication.factor","1","transaction.state.log.min.isr","1","message.max.bytes","8001024"));
        try {
            db.execute("create schema "+schema);
            for(var ddl:List.of("V28__private_history.sql","V29__private_analytical_receipt.sql","V31__history_superseded_captures.sql"))
                try(var in=UnitsWitness.class.getResourceAsStream("/db/migration/"+ddl)) {
                    db.execute(new String(in.readAllBytes(),StandardCharsets.UTF_8));
                }
            ShadowFoundationTest.startIsolatedBroker(broker);
            String server=broker.getBrokersAsString();
            var worker=new HistoryWorker(db,new TransactionTemplate(new DataSourceTransactionManager(ds)),dir,LIMITS);
            var startup=new HistoryApplication.Settings(server,PREFIX,dir,LIMITS,90000,1);
            var rest=new HistoryApplication.Settings(server,PREFIX,dir,LIMITS,90000,5);
            var base=new AnalyticalRead.Query(startup,ORIGINAL.series(),K,dir);
            var sent=List.of(0,1,1,2,3,4);
            try(var producer=new KafkaProducer<>(Map.of("bootstrap.servers",server,"acks","all"),new StringSerializer(),new StringSerializer())) {
                int position=0;
                for(int i:sent)
                    assertEquals(position++,producer.send(new ProducerRecord<>(INPUT,ORIGINAL.series().toString(),HASHES.get(i))).get().offset());
            }
            HistoryApplication.execute(startup,ds);
            var first=AnalyticalRead.read(db,base,true);
            var initial=worker.asOf(ORIGINAL.series(),K).orElseThrow();
            inspect(JSON.readTree(initial),0);
            HistoryApplication.execute(rest,ds);
            assertEquals(sent.stream().map(HASHES::get).toList(),db.queryForList(
                "select digest from history_attempt where disposition='COMPLETE' order by position_id",String.class));
            assertEquals(HASHES,db.queryForList("select digest from history_capture where state='COMPLETE' order by knowledge_at",String.class));
            assertEquals(HASHES,db.queryForList("select digest from history_projection order by position_id",String.class));
            for(int n=0;n<HASHES.size();n++){
                var t=K.plusSeconds(n);
                var query=new AnalyticalRead.Query(rest,ORIGINAL.series(),t,dir);
                var h=AnalyticalRead.head(db,query);
                assertEquals(HASHES.get(n),h.digest());
                assertEquals(HASHES.get(n),digest(h.input()));
                assertEquals(2L*n,h.delivery().offset());
                var doc=JSON.readTree(AnalyticalRead.read(db,query,true));
                assertEquals(h.digest(),doc.at("/parent/digest").asText());
                assertArrayEquals(h.result(),worker.asOf(ORIGINAL.series(),t).orElseThrow());
                assertArrayEquals(h.result(),worker.asOf(ORIGINAL.series(),t.plusSeconds(1).minusNanos(1)).orElseThrow());
                inspect(JSON.readTree(h.result()),n);
                System.out.println("RECONCILED i="+n+" offset="+h.delivery().offset()+" result="+digest(h.result()));
            }
            assertArrayEquals(first,AnalyticalRead.read(db,base,true));
            assertArrayEquals(initial,worker.asOf(ORIGINAL.series(),K).orElseThrow());
            assertFalse(worker.outstanding(INPUT));
            System.out.println("SUCCESS input=6 captures=5 sql=5 kafka=5 oldParentUnchanged=true oldV2Unchanged=true pending=0");
        } finally {
            db.execute("drop schema if exists "+schema+" cascade");
            ds.destroy();
            broker.destroy();
        }
    }
    public static void main(String[] args)throws Exception {
        assertTrue(args[0].matches("jdbc:postgresql://127[.]0[.]0[.]1:[0-9]+/analytics_trigger_test"));
        var dir=Files.createTempDirectory(Path.of("."),"units");
        commands(dir);
        if(args.length==1)execute(args[0],dir);
        else for(int i=0;i<4;i++) {
            var job=parse(Files.readAllBytes(dir.resolve(HASHES.get(i)+".json")),HistoryBatch.class);
            var node=JSON.createObjectNode();
            node.set("reconstruction",JSON.valueToTree(replay(job)));
            inspect(node,i);
        }
    }
}
