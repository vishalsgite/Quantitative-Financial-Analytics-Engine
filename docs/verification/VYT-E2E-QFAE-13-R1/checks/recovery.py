"""Create a cold consumer witness from the preserved QFAE-13 packaged driver."""
from pathlib import Path
import sys
arg=Path(sys.argv[1])
src=(arg/'Packaged.java').read_text()
a=src.index('                        System.out.println("HISTORY projection interrupted");')
b=src.index('                    }\n                    var child',a)
src=src[:a]+'''                        System.out.println("HISTORY projection interrupted. No request resubmitted.");
                        Files.write(config,bytes(new HistoryApplication.Settings(servers,PREFIX,root,exact,
                                Integer.parseInt(argv[4]),1,trust)));
'''+src[b:]
a=src.index('                    assertEquals(0,child.exitValue());')
b=src.index('                    if(roll==0) assertEquals',a)
src=src[:a]+'''                    if(roll==0 && mode.equals("expiry")) {
                        boolean projected=sql.queryForObject(
                            "select count(*) from history_projection where digest=?",Integer.class,hash)==1;
                        System.out.println("TAKEOVER exit="+child.exitValue()+" projected="+projected);
                        if(!projected) {
                            assertEquals(1,sql.queryForObject(
                                "select count(*) from history_result where digest=? and sent_at is null",Integer.class,hash));
                            assertTrue(local.asOf(job.series(),job.knowledge()).isEmpty());
                            if(child.exitValue()==0) throw new AssertionError("EXIT_ZERO_WITH_UNPROJECTED_RESULT");
                        } else assertTrue(local.asOf(job.series(),job.knowledge()).isPresent());
                    }
                    // The SQL transaction may have succeeded even if the remaining Kafka marker
                    // was not drained before the deliberately short recovery budget.
                    if(roll==0 && mode.equals("expiry") && child.exitValue()!=0) {
                        assertTrue(Files.readString(root.resolve("worker0.log")).contains("HISTORY_RECOVERY_INCOMPLETE"));
                        Files.move(root.resolve("worker0.log"),root.resolve("unprojected.log"));
                        Files.write(config,bytes(new HistoryApplication.Settings(servers,PREFIX,root,exact,30000,1,trust)));
                        var recovery=pb.start();
                        assertTrue(recovery.waitFor(65,java.util.concurrent.TimeUnit.SECONDS));
                        assertEquals(0,recovery.exitValue());
                    } else assertEquals(0,child.exitValue());
'''+src[b:]
if len(sys.argv)>2:
    pos=src.index('            System.out.println("HISTORY schema=')
    src=src[:pos]+'''            var active=parse(Files.readAllBytes(config),HistoryApplication.Settings.class);
            int i=0;
            for(var cut:captures) {
                var query=new AnalyticalRead.Query(active,job.series(),cut.knowledge(),root.resolve("audit-"+i+".json"));
                var payload=AnalyticalRead.read(sql,query);
                Files.write(query.output(),payload);
                var doc=JSON.readTree(payload);
                assertEquals(unique.get(i),doc.path("digest").asText());
                if(i>0) assertEquals(unique.get(i-1),doc.path("predecessor").asText());
                if(i==captures.size()-1) {
                    assertTrue(doc.required("observations").isEmpty());
                    assertEquals("WITHDRAWN",doc.path("disposition").asText());
                }
                // Simulate a receipt gap inside a rolled-back, private fixture transaction.
                var tx=new TransactionTemplate(new DataSourceTransactionManager(db));
                tx.executeWithoutResult(status->{
                    sql.update("update history_result set sent_at=null where digest=?",doc.path("digest").asText());
                    assertTrue(local.asOf(job.series(),cut.knowledge()).isEmpty());
                    assertThrows(IllegalStateException.class,()->AnalyticalRead.head(sql,query));
                    status.setRollbackOnly();
                });
                assertArrayEquals(payload,AnalyticalRead.read(sql,query));
                System.out.println("PROJECTION_FENCE "+i+" "+doc.required("disposition")+" "+payload.length);
                i++;
            }
            // The projection can have committed although its group offset did not. Replay
            // the three committed deliveries and the intervening transaction markers.
            try(var c=new KafkaConsumer<>(Map.of("bootstrap.servers",servers,"group.id",OUTPUT+".v1",
                    "enable.auto.commit",false),new StringDeserializer(),new ByteArrayDeserializer())) {
                c.assign(List.of(topic));
                c.commitSync(Map.of(topic,new OffsetAndMetadata(0)));
            }
            try(var producer=new KafkaProducer<>(Map.of("bootstrap.servers",servers,"acks","all"),
                    new StringSerializer(),new StringSerializer())) {
                producer.send(new ProducerRecord<>(INPUT,job.series().toString(),initial)).get();
            }
            var ran=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                    "-Xmx400m","-XX:ActiveProcessorCount=2","-jar",jar.toString(),"--private-history="+config);
            ran.environment().put("QFAE_HISTORY_JDBC_URL",url+"?currentSchema="+schema);
            ran.environment().put("QFAE_HISTORY_USER","postgres");
            ran.environment().put("QFAE_HISTORY_PASSWORD","");
            var takeover=ran.redirectErrorStream(true).redirectOutput(root.resolve("multi.log").toFile()).start();
            assertTrue(takeover.waitFor(65,java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(0,takeover.exitValue());
            assertEquals(unique.size(),sql.queryForObject("select count(*) from history_projection",Integer.class));
            try(var c=new KafkaConsumer<>(Map.of("bootstrap.servers",servers,"group.id",OUTPUT+".v1",
                    "enable.auto.commit",false,"isolation.level","read_committed"),new StringDeserializer(),new ByteArrayDeserializer())) {
                assertEquals(c.endOffsets(List.of(topic)).get(topic).longValue(),c.committed(Set.of(topic)).get(topic).offset());
            }
            System.out.println("PROJECTION_OFFSET recovered three deliveries without republishing");
'''+src[pos:]
(arg/'NoRetry.java').write_text(src.replace('class Packaged','class NoRetry'))
