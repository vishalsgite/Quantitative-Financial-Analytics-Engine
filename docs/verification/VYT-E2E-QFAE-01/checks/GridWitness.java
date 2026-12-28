package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.QuotedChainTest.*;
import static com.qfae.ingestion.shadow.ShadowFoundationTest.JSON;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.*;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.transaction.support.TransactionTemplate;

/** Each trial is a separate synthetic universe. Recompute from retained captures, then reconcile independently. */
public final class GridWitness {
    static final String IN = "pinned-captures";
    static final int N = 500;
    static void require(boolean valid, String label) {
        if (!valid) throw new AssertionError(label);
    }

    record Trial(int n, String[] row, Case mode) {
        UUID id(int family, int leg) { return new UUID(32L*n+family, leg); }
        String source() throws Exception {
            String text = JSON.writeValueAsString(fixture(row, mode, true));
            for (int i=0;i<=6;i++) for (int type : List.of(10,15,16))
                text=text.replace(new UUID(type,i).toString(), id(type,i).toString());
            return text.replace("\"input\"","\"input-"+n+"\"");
        }
        void inspect(ChainCutAnalytics.Envelope event) {
            var p = event.payload();
            var fit = p.estimatedSurface();
            require(event.expectedContracts().size()==6 && p.underlying().equals(id(10,0)),"binding");
            for (int i=1;i<=6;i++) require(event.expectedContracts().contains(id(10,i)),"contract");
            require(event.knowledgeCut().equals(T) && event.cutoffAt().equals(T),"clock");
            require(p.legs().size()==6 && p.parity().size()<=3,"inventory");
            String status = switch(mode) {
                case TICK_SPREAD, EXACT -> "ESTIMATED";
                case OUTSIDE -> "EMPTY_PARITY_BAND";
                case BOW -> "JOINTLY_INFEASIBLE";
                case STALE -> "WITHHELD";
            };
            require(status.equals(fit.status().name()),"estimate "+n);
            if (mode==Case.EXACT || mode==Case.TICK_SPREAD) {
                double target=Double.parseDouble(row[mode==Case.EXACT ? 1 : 13]);
                require(Math.abs(fit.atmIv()-target)<1e-8,"ATM "+n);
                require(event.eligibleForPointInTime(),"eligible");
                if (mode==Case.TICK_SPREAD)
                    for(int i=0;i<3;i++) require(Math.abs(fit.estimates().get(i).call()
                            -Double.parseDouble(row[10+i]))<1e-8,"call");
            } else require(fit.atmIv()==null,"unusable");
            require((p.localAtm()!=null)==(mode==Case.EXACT),"strict");
        }
    }
    static KafkaConsumer<String,String> reader(String servers,String topic) {
        var c=new KafkaConsumer<String,String>(Map.of("bootstrap.servers",servers,
                "isolation.level","read_committed","enable.auto.commit","false"),
                new StringDeserializer(),new StringDeserializer());
        var parts=List.of(new TopicPartition(topic,0));
        c.assign(parts);
        c.seekToBeginning(parts);
        return c;
    }
    static boolean pending(KafkaConsumer<String,String> c,long until) {
        var keys=c.assignment();
        var end=c.endOffsets(keys);
        require(System.nanoTime()<until,"timeout");
        return keys.stream().anyMatch(k->c.position(k)<end.get(k));
    }
    public static void main(String[] args) throws Exception {
        String url=args[0];
        require(url.matches("jdbc:postgresql://127[.]0[.]0[.]1:[0-9]+/qfae_chain_test"),"fixture only");
        var plan=new LinkedHashMap<String,Trial>();
        var lines=Files.readAllLines(Path.of("src/test/resources/paired-surface.csv"));
        for (var line:lines.subList(1,lines.size())) for (var mode:Case.values()) {
            int n=plan.size()+1;
            var trial=new Trial(n,line.split(","),mode);
            plan.put(trial.id(10,0).toString(),trial);
        }
        require(plan.size()==N,"count");
        var broker=new EmbeddedKafkaKraftBroker(1,1,IN,TOPIC).brokerProperties(Map.of(
                "transaction.state.log.replication.factor","1","transaction.state.log.min.isr","1",
                "offsets.topic.replication.factor","1","group.initial.rebalance.delay.ms","0",
                "log.cleaner.backoff.ms","3600000"));
        var admin=new JdbcTemplate(new DriverManagerDataSource(url,"postgres",""));
        String schema="grid_"+UUID.randomUUID().toString().replace("-","");
        admin.execute("CREATE SCHEMA "+schema);
        String test=url+"?currentSchema="+schema;
        try(var ds=new com.zaxxer.hikari.HikariDataSource()) {
            ds.setJdbcUrl(test);
            ds.setUsername("postgres");
            ds.setMaximumPoolSize(3);
            var db=new JdbcTemplate(ds);
            try(var files=Files.list(Path.of("src/main/resources/db/migration"))) {
                for (Path file:files.filter(p->p.getFileName().toString().matches("V(7|8|9|10|12|13|14|16|17|18|21|22|23)__.*"))
                        .sorted(Comparator.comparingInt(p->Integer.parseInt(
                                p.getFileName().toString().split("__")[0].substring(1)))).toList())
                    db.execute(Files.readString(file));
            }
            broker.afterPropertiesSet();
            String servers=broker.getBrokersAsString();
            var expected=new HashMap<String,ChainCutAnalytics.Envelope>();
            try(var producer=new KafkaProducer<String,String>(Map.of("bootstrap.servers",servers,"transactional.id","witness"),
                    new StringSerializer(),new StringSerializer())) {
                producer.initTransactions();
                producer.beginTransaction();
                for (var entry:plan.entrySet())
                    producer.send(new ProducerRecord<>(IN,entry.getKey(),entry.getValue().source()));
                producer.commitTransaction();
                for (int pass=0;pass<2;pass++) {
                    long until=System.nanoTime()+Duration.ofMinutes(2).toNanos();
                    var remaining=new HashMap<>(plan);
                    try(var inputs=reader(servers,IN)) {
                        while(pending(inputs,until)) {
                            producer.beginTransaction();
                            for(var row:inputs.poll(Duration.ofMillis(300))) {
                                var trial=remaining.remove(row.key());
                                require(trial!=null,"extra capture");
                                var cut=JSON.readValue(row.value(),ChainCutCoordinator.Pending.class);
                                var event=WORKER.calculate(cut,T.plusSeconds(pass*86400L),null,TOPIC).event();
                                trial.inspect(event);
                                var prior=expected.putIfAbsent(row.key(),event);
                                if(pass==1) compare(prior,event);
                                producer.send(new ProducerRecord<>(TOPIC,cut.cut().scope(),JSON.writeValueAsString(event)));
                            }
                            producer.commitTransaction();
                        }
                    }
                    require(remaining.isEmpty(),"missing");
                    System.out.println("GRID 500 captures verified pass "+pass);
                }
            }
            var copies=new HashMap<String,Integer>();
            long high=0;
            try(var outputs=reader(servers,TOPIC)) {
                long until=System.nanoTime()+Duration.ofMinutes(2).toNanos();
                while(pending(outputs,until)) for(var row:outputs.poll(Duration.ofMillis(300))) {
                    String key=row.key().split("/")[0];
                    var e=JSON.readValue(row.value(),ChainCutAnalytics.Envelope.class);
                    plan.get(key).inspect(e);
                    compare(expected.get(key),e);
                    int n=copies.merge(key,1,Integer::sum);
                    require(e.calculatedAt().equals(T.plusSeconds(86400L*(n-1))),"pass clock");
                    high=row.offset()+1;
                }
            }
            require(copies.size()==N && copies.values().stream().allMatch(v->v==2),"multiplicity");
            var tx=new TransactionTemplate(new DataSourceTransactionManager(ds));
            for(int round=0;round<2;round++) {
                var proof=new ProjectionProof(servers,db,tx,Duration.ofSeconds(40));
                var listener=ShadowChainProjection.listener(TOPIC,servers,proof,
                        r->ShadowChainProjection.materialize(db,JSON,TOPIC,r.key(),r.value()));
                try {
                    listener.start();
                    long until=System.nanoTime()+Duration.ofMinutes(2).toNanos();
                    var fresh=new JdbcTemplate(new DriverManagerDataSource(test,"postgres",""));
                    String progress="SELECT coalesce(max(next_offset),0) FROM shadow_projection_prefix WHERE last_verified_at IS NOT NULL";
                    while(listener.getAssignedPartitions()==null || listener.getAssignedPartitions().isEmpty()
                            || fresh.queryForObject(progress,Long.class)<high) {
                        require(listener.isRunning() && System.nanoTime()<until,"SQL assignment");
                        Thread.sleep(200);
                    }
                    var seen=new HashSet<String>();
                    for (var s:fresh.queryForList("SELECT payload::text FROM shadow_chain_observation",String.class)) {
                        var e=JSON.readValue(s,ChainCutAnalytics.Envelope.class);
                        String key=e.payload().underlying().toString();
                        require(seen.add(key),"duplicate effect");
                        plan.get(key).inspect(e);
                        compare(expected.get(key),e);
                    }
                    require(seen.equals(plan.keySet()),"SQL membership");
                    require(fresh.queryForObject("SELECT count(*) FROM shadow_chain_latest",Integer.class)==N,"heads");
                    System.out.println("GRID round "+round+" read_committed=1000 SQL=500 heads=500 verified");
                } finally { listener.stop(); }
            }
        } finally {
            broker.destroy();
            admin.execute("DROP SCHEMA "+schema+" CASCADE");
        }
    }
    static void compare(ChainCutAnalytics.Envelope e,ChainCutAnalytics.Envelope copy) {
        require(e.eventId().equals(copy.eventId()) && e.revisionId().equals(copy.revisionId())
                && e.calculationConfigHash().equals(copy.calculationConfigHash())
                && e.formulaVersion().equals(copy.formulaVersion()) && e.authority().equals(copy.authority())
                && e.eligibleForPointInTime()==copy.eligibleForPointInTime()
                && JSON.valueToTree(e.payload()).equals(JSON.valueToTree(copy.payload())),"replay");
    }
}
