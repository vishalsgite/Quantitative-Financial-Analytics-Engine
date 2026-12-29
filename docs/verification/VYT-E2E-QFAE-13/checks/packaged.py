"""Reuse the published isolated SQL, independent read-committed and as-of assertions."""
from pathlib import Path
import sys
root=Path(sys.argv[1])
text=Path('src/test/java/com/qfae/ingestion/shadow/HistoryRehearsal.java').read_text()
text=text.replace('class HistoryRehearsal','class Packaged')
a=text.index('        boolean research=')
b=text.index('        var broker=',a)
text=text[:a]+'''        String mode=argv[3];
        boolean upstream=mode.equals("bridge");
        var trust=upstream?Bridge.trust(Path.of(argv[4])):null;
        var hashes=upstream?Arrays.copyOfRange(argv,5,9):null;
        var captures=new ArrayList<HistoryBatch>();
        var unique=new ArrayList<String>();
        String prior=null;
        for(int i=0;i<3;i++) {
            byte[] command;
            HistoryBatch item;
            if(upstream) {
                command=Bridge.submit(hashes,i,prior,ProviderPolicy.Mode.HYBRID);
                item=new MbdcImport(trust,10000).read(command).job();
            } else {
                final var parent=prior;
                final int step=i;
                var seed=mode.equals("expiry")?Defects.settled(4):Defects.law(i>0);
                item=change(seed,x->{
                    x.put("predecessor",parent).put("knowledge",seed.knowledge().plusSeconds(step).toString())
                        .put("cause",id(777+step).toString());
                    if(step==1 && mode.equals("expiry"))
                        nodeAt(x,"/portfolio/portfolios/0/orders/0").put("entry",151);
                    if(step==2) {
                        x.putArray("slices");
                        x.put("withdraw",true);
                        x.remove(List.of("portfolio","exchange","historyShock","advanced","analytics","tape","exposure","research"));
                    }
                });
                command=bytes(item);
            }
            prior=digest(command);
            Files.write(root.resolve(prior+".json"),command);
            captures.add(item);
            unique.add(prior);
        }
        var job=captures.getFirst();
        var initial=unique.getFirst();
''' + text[b:]
text=text.replace('"message.max.bytes","8000000"','"message.max.bytes","8001024","replica.fetch.max.bytes","8001024"')
text=text.replace('root,LIMITS);','root,LIMITS,trust);')
a=text.index('            var bad=')
b=text.index('            ShadowFoundationTest',a)
text=text[:a]+'''            var answer=replay(job);
            var boundary=bytes(new Result("private-history-v1",initial,job.series(),job.view(),job.revisionId(),job.cause(),
                    null,job.market(),job.knowledge(),answer.withheld().isEmpty() && answer.bars().stream().allMatch(HistoryAnalytics.Bucket::usable)?"RECONSTRUCTED":"PARTIAL",
                    answer,upstream?new MbdcImport(trust,10000).read(Files.readAllBytes(root.resolve(initial+".json"))).evidence():null)).length;
            var low=new Limits(id(0),job.view(),boundary-1,10000,4,10);
            var limited=new HistoryWorker(sql,new TransactionTemplate(new DataSourceTransactionManager(db)),root,low,trust);
            var refused=assertThrows(IllegalArgumentException.class,()->limited.process(
                    new ConsumerRecord<>("limited",0,0,seriesId.toString(),initial),10000));
            assertEquals("OUTPUT_BUDGET",refused.getCause().getMessage());
            assertEquals(0,sql.queryForObject("select count(*) from history_result",Integer.class));
            System.out.println("HISTORY rejected limit="+(boundary-1)+" expected bytes="+boundary);
            var exact=new Limits(id(0),job.view(),boundary,10000,4,10);
''' +text[b:]
text=text.replace('root,LIMITS,30000,1','root,exact,30000,1,trust')
text=text.replace('                    var pb=new ProcessBuilder','''                    if(roll==1) Files.write(config,bytes(new HistoryApplication.Settings(servers,PREFIX,root,LIMITS,30000,1,trust)));
                    var pb=new ProcessBuilder''')
text=text.replace('                    var child=pb.start();','''                    if(roll==0 && mode.equals("expiry")) {
                        // Block the private projection only. Kill the child after its committed output.
                        var block=db.getConnection();
                        block.setAutoCommit(false);
                        sql.execute("lock table history_projection in access exclusive mode");
                        var interrupted=pb.start();
                        try {
                            var log=root.resolve("worker0.log");
                            long deadline=System.nanoTime()+Duration.ofSeconds(55).toNanos();
                            while(interrupted.isAlive() && System.nanoTime()<deadline
                                    && !Files.readString(log).contains("kafkaCommitUs=")) Thread.sleep(50);
                            assertTrue(Files.readString(log).contains("kafkaCommitUs="));
                            assertEquals(0,sql.queryForObject("select count(*) from history_projection",Integer.class));
                        } finally {
                            interrupted.destroyForcibly().waitFor();
                            block.rollback();
                            block.setAutoCommit(true);
                        }
                        Files.move(root.resolve("worker0.log"),root.resolve("interrupted.log"));
                        System.out.println("HISTORY projection interrupted");
                        producer.send(new ProducerRecord<>(INPUT,job.series().toString(),hash)).get();
                    }
                    var child=pb.start();''')
text=text.replace('                    assertEquals(0,child.exitValue());','''                    assertEquals(0,child.exitValue());
                    if(roll==0 && mode.equals("expiry") && sql.queryForObject(
                            "select count(*) from history_projection where digest=?",Integer.class,hash)==0) {
                        // The finite polling window may elapse during reassignment. No new producer request.
                        assertEquals(1,sql.queryForObject(
                                "select count(*) from history_result where digest=? and sent_at is null",Integer.class,hash));
                        Files.move(root.resolve("worker0.log"),root.resolve("unprojected.log"));
                        System.out.println("HISTORY takeover without projection, redriving the consumer only");
                        var recovery=pb.start();
                        assertTrue(recovery.waitFor(65,java.util.concurrent.TimeUnit.SECONDS));
                        assertEquals(0,recovery.exitValue());
                    }
                    if(roll==0) assertEquals(boundary,sql.queryForObject("select octet_length(payload) from history_result where digest=?",Integer.class,hash));''')
(root/'Packaged.java').write_text(text,encoding='utf8')
