package com.qfae.ingestion.shadow;

import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.*;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import static com.qfae.ingestion.shadow.HistoryAdapter.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.HistoryTest.id;
import static com.qfae.ingestion.shadow.HistoryRehearsal.*;
import static org.junit.jupiter.api.Assertions.*;

/** Frozen command sequence presented independently to the two private processing modes. */
public class OverlapCompare {
    static Path root;
    static String server;
    static List<String> keys=new ArrayList<>();
    static String[] kinds={"ONE","RETRY","CONFLICT","RETRY","WITHDRAWAL"};
    static void commands() throws Exception {
        var group=ProviderFields.Group.PRICE;
        var choice=new ProviderPolicy.Choice(ProviderFields.Provider.KITE,"standard",Duration.ofSeconds(2),0);
        var policy=new ProviderPolicy("v1",ProviderPolicy.Mode.KITE_ONLY,"references",LocalDate.parse("2026-12-01"),20,
                List.of(new ProviderPolicy.Rule(CanonicalObservation.Product.FUTURE,id(1),group,List.of(choice))));
        var lane=new MbdcFields.Lane(id(1),group,"CONTRACTS","INTERVAL");
        for(int i=0;i<kinds.length;i++) {
            var s=parse(req[i<3?0:i==3?1:3],MbdcImport.Submission.class);
            var plan=s.calculation();
            var known=K.plusSeconds(i);
            plan.put("cause",id(982+i).toString()).put("received",known.toString()).put("knowledge",known.toString());
            if(i>0)plan.put("predecessor",keys.getLast());
            var capture=i==4?null:Files.readString(root.resolve("capture-"+kinds[i]));
            var fields=i==4?null:new MbdcFields.Request(capture,policy,List.of(lane));
            var raw=bytes(new MbdcImport.Submission(s.manifest(),s.journal(),fields,plan));
            var key=digest(raw);
            keys.add(key);
            Files.write(out.resolve(key+".json"),raw);
            System.out.println("INPUT "+i+" "+kinds[i]+" "+key+" capture="+capture);
        }
    }
    static int reconcile(Result result,int pos) throws Exception {
        var expected=new TreeMap<UUID,com.fasterxml.jackson.databind.JsonNode>();
        var seed=JSON.readTree(Files.readAllBytes(root.resolve((pos==3?"1":"0")+"/seed.json")));
        for(var slice:seed.required("slices"))for(var page:slice.required("pages"))for(var proof:page.required("proofs")) {
            var raw=proof.hasNonNull("amendment")?proof.at("/amendment/bar"):proof.required("archive");
            assertNull(expected.put(UUID.fromString(raw.required("recordId").asText()),raw));
        }
        int count=expected.size();
        assertEquals(105,count);
        for(var b:result.reconstruction().bars()) {
            if(!b.frame().equals("ONE_MINUTE")) continue;
            assertTrue(b.usable());
            assertEquals(1,b.records().size());
            var raw=Objects.requireNonNull(expected.remove(b.records().getFirst()));
            assertEquals(raw.required("canonicalInstrumentId").asText(),b.contract().canonicalId().toString());
            assertEquals(raw.required("providerInstrumentToken").longValue(),b.contract().providerToken());
            assertEquals(raw.required("provider").asText().toLowerCase(Locale.ROOT),b.contract().provider());
            assertEquals(Instant.parse(raw.required("bucketStartTime").asText()),b.start());
            assertEquals(Instant.parse(raw.required("bucketEndTime").asText()),b.end());
            assertEquals(0,raw.required("open").decimalValue().compareTo(b.open()));
            assertEquals(0,raw.required("high").decimalValue().compareTo(b.high()));
            assertEquals(0,raw.required("low").decimalValue().compareTo(b.low()));
            assertEquals(0,raw.required("close").decimalValue().compareTo(b.close()));
            assertEquals(raw.required("volume").longValue(),b.volume());
            if(raw.hasNonNull("openInterest"))assertEquals(raw.required("openInterest").longValue(),b.oi());
            else assertNull(b.oi());
        }
        assertTrue(expected.isEmpty());
        var decision=result.authority().fields().getFirst();
        if(pos==2) {assertFalse(decision.qualified());assertEquals("CONFLICT",decision.reason());}
        else {
            assertTrue(decision.qualified());
            var fact=decision.selected().fact();
            assertEquals(25033,fact.fields().get("PRICE").intValueExact());
        }
        return count;
    }
    static List<String> runMode(String jdbc,String prefix,boolean stream) throws Exception {
        String schema="overlap_"+UUID.randomUUID().toString().replace("-","");
        var ds=new SingleConnectionDataSource(jdbc+"?currentSchema="+schema,"postgres","",true);
        var db=new JdbcTemplate(ds);
        try {
            db.execute("create schema "+schema);
            for(var ddl:List.of("V28__private_history.sql","V29__private_analytical_receipt.sql","V31__history_superseded_captures.sql"))
                try(var in=OverlapCompare.class.getResourceAsStream("/db/migration/"+ddl)) {
                    db.execute(new String(in.readAllBytes(),StandardCharsets.UTF_8));
                }
            var settings=new HistoryApplication.Settings(server,prefix,out,LIMITS,75000,keys.size(),trust);
            try(var producer=new KafkaProducer<>(Map.of("bootstrap.servers",server,"acks","all"),new StringSerializer(),new StringSerializer())) {
                int n=0;
                for(String hash:keys)assertEquals(n++,producer.send(new ProducerRecord<>(settings.input(),series.toString(),hash)).get().offset());
            }
            HistoryApplication.execute(settings,ds,stream);
            assertEquals(keys,db.queryForList("select digest from history_attempt where disposition='COMPLETE' order by position_id",String.class));
            assertEquals(keys,db.queryForList("select digest from history_capture where state='COMPLETE' order by knowledge_at",String.class));
            assertEquals(keys,db.queryForList("select digest from history_projection order by position_id",String.class));
            var checksums=new ArrayList<String>();
            for(int i=0;i<keys.size();i++){
                var query=new AnalyticalRead.Query(settings,series,K.plusSeconds(i),out);
                var parent=AnalyticalRead.head(db,query);
                assertEquals(keys.get(i),parent.digest());
                assertEquals(keys.get(i),digest(parent.input()));
                var doc=JSON.readTree(AnalyticalRead.read(db,query,true));
                var result=parse(parent.result(),Result.class);
                assertEquals(i==0?null:keys.get(i-1),result.predecessor());
                int count=i==4?0:reconcile(result,i);
                if(i==4) {assertNull(result.reconstruction());assertTrue(doc.required("values").isEmpty());}
                String checksum=digest(parent.result());
                checksums.add(checksum);
                System.out.println("COMPARE "+prefix+" i="+i+" offset="+parent.delivery().offset()+" "+result.disposition()+
                        " checkedRows="+count+" selected="+(i==4?"WITHDRAWN":result.authority().fields().getFirst().reason())+
                        " v2="+doc.required("values").size()+" parent="+checksum);
            }
            return checksums;
        }finally{db.execute("drop schema if exists "+schema+" cascade");ds.destroy();}
    }
    public static void main(String[] args) throws Exception {
        root=Path.of(args[0]).toAbsolutePath();
        out=Files.createTempDirectory(root,"r1overlap-");
        store=root.resolve("all");
        trust=new MbdcImport.Trust(store,Set.of("fixture"),4000000,"source");
        seed(root);
        commands();
        String jdbc=args[1];
        assertTrue(jdbc.matches("jdbc:postgresql://127[.]0[.]0[.]1:[0-9]+/qfae_chain_test"));
        String h=PREFIX+"-batch",s=PREFIX+"-stream";
        var broker=new EmbeddedKafkaKraftBroker(1,1,h+".request",h+".result",s+".request",s+".result").brokerProperties(Map.of(
                "offsets.topic.replication.factor","1","group.initial.rebalance.delay.ms","0",
                "transaction.state.log.replication.factor","1","transaction.state.log.min.isr","1","message.max.bytes","8001024"));
        try {
            ShadowFoundationTest.startIsolatedBroker(broker);
            server=broker.getBrokersAsString();
            assertEquals(runMode(jdbc,h,false),runMode(jdbc,s,true));
            System.out.println("SUCCESS overlap paths=2 keys=5 exactPayloadMatches=5 originalBarMatches=840");
        } finally{broker.destroy();}
    }
}
