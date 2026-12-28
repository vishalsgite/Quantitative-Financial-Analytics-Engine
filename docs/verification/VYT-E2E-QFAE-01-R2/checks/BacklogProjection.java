package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.*;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.transaction.support.TransactionTemplate;

/** Concurrent production listeners and a different connection for the committed readback. */
final class BacklogProjection implements AutoCloseable {
    private final String schema="projected_"+UUID.randomUUID().toString().replace("-","");
    private final HikariDataSource pool=new HikariDataSource();
    private final JdbcTemplate admin,db,observer;
    private final ObjectMapper mapper;
    private final String servers,chain,contract;
    private final AtomicLong first=new AtomicLong();
    private final CompletableFuture<Long> observed;
    private final List<KafkaMessageListenerContainer<String,String>> listeners=new ArrayList<>();

    BacklogProjection(String url,String servers,ShadowTopology.CutTopics cuts,ObjectMapper mapper) throws Exception {
        check(url.matches("jdbc:postgresql://127[.]0[.]0[.]1:[0-9]{4,5}/qfae_chain_test"),"fixture only");
        this.servers=servers;
        this.mapper=mapper;
        chain=cuts.observations();
        contract=cuts.contracts();
        admin=new JdbcTemplate(new DriverManagerDataSource(url,"postgres",""));
        admin.execute("CREATE SCHEMA "+schema);
        String test=url+"?currentSchema="+schema;
        observer=new JdbcTemplate(new DriverManagerDataSource(test,"postgres",""));
        pool.setJdbcUrl(test);
        pool.setUsername("postgres");
        pool.setMaximumPoolSize(4);
        db=new JdbcTemplate(pool);
        try(var files=Files.list(Path.of("src/main/resources/db/migration"))) {
            for (Path file:files.filter(p->p.getFileName().toString().matches("V(7|8|9|10|12|13|14|16|17|18|21|22|23|24|25|26|27)__.*"))
                    .sorted(Comparator.comparingInt(p->Integer.parseInt(
                            p.getFileName().toString().split("__")[0].substring(1)))).toList())
                db.execute(Files.readString(file));
        }
        start();
        observed=CompletableFuture.supplyAsync(()->{
            Set<UUID> old=new HashSet<>();
            long end=System.nanoTime()+Duration.ofSeconds(150).toNanos();
            while(System.nanoTime()<end) {
                var n=observer.queryForObject("SELECT (SELECT count(*) FROM shadow_chain_observation) + "+
                        "(SELECT count(*) FROM shadow_contract_observation)",Long.class);
                check(n<=480,"surplus financial output");
                if(old.isEmpty() && n>0) {
                    // New consumers must re-prove the prefix on both partitions.
                    System.out.println("PROJECTED committed at reassignment trigger "+n);
                    stop();
                    old.addAll(observer.queryForList("SELECT owner_id FROM shadow_projection_prefix",UUID.class));
                    check(old.size()==2,"initial assignment");
                    start();
                } else if(n==480 && observer.queryForObject(
                        "SELECT count(*) FROM shadow_projection_prefix WHERE last_verified_at IS NOT NULL",
                        Integer.class)==2 && Collections.disjoint(old,observer.queryForList(
                                "SELECT owner_id FROM shadow_projection_prefix",UUID.class))) return System.nanoTime();
                try { Thread.sleep(80); }
                catch(InterruptedException e) { throw new IllegalStateException(e); }
            }
            throw new AssertionError("projection deadline");
        });
    }

    private static void check(boolean ok,String why) {
        if(!ok) throw new AssertionError(why);
    }

    private ProjectionProof proof(){
        return new ProjectionProof(servers,db,new TransactionTemplate(new DataSourceTransactionManager(pool)),
                Duration.ofSeconds(30));
    }

    private synchronized void start() {
        listeners.add(ShadowChainProjection.listener(chain,servers,proof(),r->{
            first.compareAndSet(0,System.nanoTime());
            ShadowChainProjection.materialize(db,mapper,chain,r.key(),r.value());
        }));
        listeners.add(ShadowChainProjection.listener(contract,servers,proof(),r->{
            first.compareAndSet(0,System.nanoTime());
            ShadowChainProjection.materializeContract(db,mapper,contract,r.partition(),r.offset(),r.key(),r.value());
        }));
        listeners.forEach(c->c.start());
    }

    private synchronized void stop(){
        listeners.forEach(c->c.stop());
        listeners.clear();
    }

    void reconcile(List<byte[]> chains,List<byte[]> contracts,long offered) throws Exception {
        long seen=observed.get(160,TimeUnit.SECONDS);
        stop();
        compare(chains,96,"shadow_chain_observation");
        compare(contracts,384,"shadow_contract_observation");
        int linked=observer.queryForObject("""
                SELECT count(*) FROM shadow_chain_observation c
                CROSS JOIN LATERAL jsonb_array_elements(c.payload#>'{payload,legs}') leg
                JOIN shadow_contract_observation k ON k.chain_event_id=c.event_id
                    AND k.contract_id=(leg->>'contract')::uuid AND k.payload->'contract'=leg
                WHERE k.payload->>'chainRevisionId'=c.payload->>'revisionId'
                  AND k.payload->>'marketCut'=c.payload->>'cutoffAt'
                  AND k.payload->>'knowledgeCut'=c.payload->>'knowledgeCut'
                  AND k.payload->>'calculationConfigHash'=c.payload->>'calculationConfigHash'
                  AND k.payload->>'formulaVersion'=c.payload->>'formulaVersion'
                """,Integer.class);
        check(linked==384,"cross-topic leg linkage");
        check(observer.queryForObject("SELECT count(*) FROM shadow_result_target",Long.class)==0,
                "uncertified result promoted");
        check(first.get()>offered && seen>first.get(),"projection timing");
        System.out.println("PROJECTED chain=96 contracts=384 linked="+linked+" eligible=0 firstOfferToObservedNs="+
                (seen-offered)+" firstHandlerToObservedNs="+(seen-first.get()));
    }

    private void compare(List<byte[]> messages,int expected,String table) throws Exception {
        check(messages.size()==expected,"physical count");
        var ids=new HashSet<String>();
        var documents=new StringJoiner(",","[","]");
        for(var bytes:messages) {
            var node=mapper.readTree(bytes);
            check(ids.add(node.required("eventId").asText()) &&
                    node.required("eligibleForPointInTime").isBoolean() &&
                    !node.required("eligibleForPointInTime").booleanValue(),"identity or eligibility");
            documents.add(new String(bytes,StandardCharsets.UTF_8));
        }
        check(observer.queryForObject("SELECT count(*) FROM "+table,Integer.class)==expected,"SQL count");
        check(observer.queryForObject("SELECT count(*) FROM jsonb_array_elements(?::jsonb) doc JOIN "+table+
                        " s ON s.event_id=(doc->>'eventId')::uuid AND s.payload=doc",
                Integer.class,documents.toString())==expected,"SQL value or clock");
    }

    public void close() {
        try {stop();}
        finally {
            pool.close();
            admin.execute("DROP SCHEMA "+schema+" CASCADE");
        }
    }
}
