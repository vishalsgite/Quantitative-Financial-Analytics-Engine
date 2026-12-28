package com.qfae.ingestion.shadow;

import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.time.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import static com.qfae.ingestion.shadow.RevisionQueueTest.*;

/** Run only via broker.py with a fresh disposable loopback qfae_chain_test. */
public final class BrokerWitness {
    static void check(boolean ok,String why) {
        if (!ok) throw new AssertionError(why);
    }
    static List<ConsumerRecord<String,String>> scan(String servers,String name,int count) {
        return scan(servers,name,0,count);
    }
    static List<ConsumerRecord<String,String>> scan(String servers,String name,int floor,int count) {
        var tp=new TopicPartition(name,0);
        try(var c=new KafkaConsumer<>(Map.of("bootstrap.servers",servers,"enable.auto.commit",false,
                "isolation.level","read_committed"),new StringDeserializer(),new StringDeserializer())) {
            c.assign(List.of(tp));
            check(c.beginningOffsets(List.of(tp)).get(tp)==floor,"unexpected retention floor");
            c.seek(tp,floor);
            var end=c.endOffsets(List.of(tp)).get(tp);
            check(end==count,"unexpected high water "+end+" vs "+count);
            var result=new ArrayList<ConsumerRecord<String,String>>();
            long timeout=System.nanoTime()+Duration.ofSeconds(20).toNanos();
            while(c.position(tp)<end && System.nanoTime()<timeout)
                c.poll(Duration.ofMillis(200)).forEach(result::add);
            check(result.size()==count-floor,"short committed scan");
            return result;
        }
    }
    public static void main(String[] args) throws Exception {
        String url=args[0],servers=args[1],schema=args[2];
        check(servers.matches("127[.]0[.]0[.]1:[0-9]+")&&schema.matches("rst_[a-z0-9]{12}")&&
                url.matches("jdbc:postgresql://127[.]0[.]0[.]1:[0-9]+/qfae_chain_test"),"isolated resources");
        boolean first=args[3].equals("start");
        String name="synthetic.source.v1",reader=schema+"_reader";
        var admin=new JdbcTemplate(new DriverManagerDataSource(url,"postgres",""));
        var db=new JdbcTemplate(new DriverManagerDataSource(url+"?currentSchema="+schema,"postgres",""));
        var json=ShadowConfiguration.codec(new com.fasterxml.jackson.databind.ObjectMapper().findAndRegisterModules());
        var tx=transactions(db);
        Path manifest=args.length>=5 ? Path.of(args[4]) : null;
        var archive=manifest==null || first ? ProjectionArchive.NONE :
                new ProjectionArchive(manifest.toString(),args[5],schema);
        var proof=new ProjectionProof(servers,db,tx,Duration.ofSeconds(30),archive);
        var ledger=new SourceLedger(db,json,POLICY);
        var queue=queue(db);
        var tp=new TopicPartition(name,0);
        var source=sample("history");
        var original=json.readTree(source.getFirst());
        String root=original.get("root").asText();
        try(var kafka=Admin.create(Map.of("bootstrap.servers",servers))) {
            System.out.println("WITNESS cluster "+kafka.describeCluster().clusterId().get(35,TimeUnit.SECONDS));
            if(first) {
                kafka.createTopics(List.of(new NewTopic(name,1,(short)1),new NewTopic(TOPIC,1,(short)1))).all().get();
                admin.execute("CREATE SCHEMA "+schema);
                admin.execute("CREATE ROLE "+reader+" NOLOGIN");
                try(var files=Files.list(Path.of("src/main/resources/db/migration"))) {
                    for (var f:files.filter(p->p.getFileName().toString().matches("V(7|8|9|10|12|13|14|16|17|18|21|22|23|24|25|26)__.*"))
                            .sorted(Comparator.comparingInt(p->Integer.parseInt(p.getFileName().toString().split("__")[0].substring(1)))).toList())
                        db.execute(Files.readString(f));
                }
                db.execute("grant usage on schema "+schema+" to "+reader);
                db.execute("grant select on all tables in schema "+schema+" to "+reader);
                db.execute("grant insert on shadow_research_review to "+reader);
                db.execute("insert into shadow_review_authority values('postgres','research','PLAN'),('"+reader+"','research','REVIEW')");
                schedule(db,root,-1);
                materialize(db,1);
            } else if(manifest!=null) {
                var row=scan(servers,name,2).getFirst();
                check(row.value().equals(source.getFirst()),"restarted broker lost evidence before retention");
                kafka.deleteRecords(Map.of(tp,RecordsToDelete.beforeOffset(1))).all().get(20,TimeUnit.SECONDS);
                try {
                    new ProjectionProof(servers,db,tx,Duration.ofSeconds(30)).restore(tp,null);
                    throw new AssertionError("SQL-only recovery");
                } catch (IllegalStateException expected) {
                    check("Unverified independent archive interval".equals(expected.getMessage()),"unexpected cause");
                }
                System.out.println("WITNESS source floor now 1, SQL alone denied");
            }
        }
        UUID id=db.queryForObject("select id from shadow_research_plan",UUID.class);
        try(var p=producer(servers)) {
            long start=proof.restore(tp,null);
            check(start==(first?0:1),"unexpected restart position");
            if(first) {
                p.send(new ProducerRecord<>(name,"review/"+root,source.getFirst())).get();
                var record=scan(servers,name,1).getFirst();
                if(manifest!=null) {
                    var file=manifest.resolveSibling("first.ndjson");
                    var row=new ProjectionArchive.Entry(0,record.timestamp(),record.key(),record.value());
                    Files.writeString(file,json.writeValueAsString(row)+"\n",StandardOpenOption.CREATE_NEW);
                    var digest=java.security.MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file));
                    try(var kafka=Admin.create(Map.of("bootstrap.servers",servers))) {
                        var cluster=kafka.describeCluster().clusterId().get();
                        var uid=kafka.describeTopics(Set.of(name)).allTopicNames().get().get(name).topicId();
                        var segment=new ProjectionArchive.Segment(name,uid.toString(),0,0,1,file.getFileName().toString(),
                                HexFormat.of().formatHex(digest),"",ProjectionProof.digest("",record),1);
                        var attestation=new ProjectionArchive.Manifest(1,schema,cluster,List.of(segment));
                        Files.writeString(manifest,json.writeValueAsString(attestation),StandardOpenOption.CREATE_NEW);
                    }
                }
                proof.project(record,()->ledger.accept(0,record));
                materialize(db,1);
                approve(db,reader,id,original.get("id").textValue());
                materialize(db,1);
                check(read(db,id,Instant.now()).at("/run/versions/2/bar/close").asInt()==105,"revision");
                for(int i=0;i<3;i++) check(queue.deliver((t,k,v)->send(p,k,v)),"missing delivery");
                check(scan(servers,TOPIC,3).size()==3,"witness");
                p.send(new ProducerRecord<>(name,"review/"+root,source.getLast())).get();
                var withdraw=scan(servers,name,2).getLast();
                check(withdraw.value().equals(source.getLast()),"withdrawal");
                System.out.println("WITNESS 2 inputs durable 1 projected 3 outputs, pending withdrawal");
                return;
            }
            var inputs=scan(servers,name,manifest==null ? 0 : 1,2);
            if(manifest==null) check(inputs.getFirst().value().equals(source.getFirst()),"source changed");
            else check(inputs.size()==1 && inputs.getFirst().offset()==1,"suffix position");
            var withdrawal=inputs.getLast();
            check(withdrawal.value().equals(source.getLast()),"withdrawal lost");
            proof.project(withdrawal,()->ledger.accept(0,withdrawal));
            check(read(db,id,Instant.now())==null,"pending");
            materialize(db,1);
            check(queue.deliver((t,k,v)->send(p,k,v)),"not delivered");
            check(!queue.deliver((t,k,v)->send(p,k,v)),"unexpected duplicate");
        }
        var statuses=List.of("RECALCULATED","WITHHELD","RECALCULATED","WITHDRAWN");
        var distinct=new HashSet<String>();
        for(var row:scan(servers,TOPIC,4)) {
            var doc=json.readTree(row.value());
            String rid=doc.required("revisionId").textValue();
            check(row.key().equals(id.toString()) && distinct.add(rid) &&
                    statuses.get((int)row.offset()).equals(doc.required("status").textValue()),"identity");
            check(db.queryForObject("select wire from shadow_private_delivery where revision_id=?::uuid and sent_at is not null",
                    String.class,rid).equals(row.value()),"wire differs");
        }
        check(new ProjectionProof(servers,db,tx,Duration.ofSeconds(30),archive).restore(tp,null)==2,"position");
        db.execute("revoke all on all tables in schema "+schema+" from "+reader);
        db.execute("revoke usage on schema "+schema+" from "+reader);
        admin.execute("drop role "+reader);
        System.out.println("WITNESS 2 inputs projected, original + withheld + approved + withdrawn, exact 4/4");
    }
}
