    public static void main(String[] args) throws Exception {
        var trial=new RealizedWitness();
        trial.state=Path.of(args[0]);
        trial.committedBrokerWindowsCertifyAndWithdrawThroughCorrectionAndRestart();
    }

    // Invoke the actual container factory against packaged application classes.
    // Every SQL read gets its own connection. Stop between a broken revision and its repair.
    static final class Projection implements AutoCloseable {
        final org.springframework.jdbc.core.JdbcTemplate db;
        final String servers, namespace, topic;
        final Path manifest;
        org.springframework.kafka.listener.KafkaMessageListenerContainer<String,String> listener;
        Projection(String servers,String namespace,ShadowConfiguration.Deployment deployment,String topic,
                   Path state) throws Exception {
            this.servers=servers;
            this.namespace=namespace;
            this.topic=topic;
            this.manifest=state.resolve("test-manifest.json");
            JSON.writeValue(manifest.toFile(),deployment);
            db=VolatilityPrefixCheckpointPostgresTest.isolatedJdbc();
            try(var files=java.nio.file.Files.list(Path.of("src/main/resources/db/migration"))) {
                for (var f:files.filter(p->p.getFileName().toString().matches("V(7|8|9|10|12|13|14|16|17|18|21|22|23|24|25|26)__.*"))
                        .sorted(java.util.Comparator.comparingInt(p->Integer.parseInt(p.getFileName().toString().split("__")[0].substring(1)))).toList())
                    db.execute(java.nio.file.Files.readString(f));
            }
            boot();
        }
        void boot() throws Exception {
            var tx=new org.springframework.jdbc.datasource.DataSourceTransactionManager(db.getDataSource());
            listener=new RealizedProjection().realizedReader(servers,namespace,manifest,Duration.ofSeconds(25),
                    tx,db,JSON,ProjectionArchive.NONE);
            listener.start();
        }
        public void close() { listener.stop(); }
        void until(int count) {
            await().atMost(35,TimeUnit.SECONDS).until(()->db.queryForObject(
                    "select count(*) from shadow_realized_position",Integer.class)==count);
        }
        void scope(Capture capture,Instant first) throws Exception {
            // All three windows start together. [15m,15m+1s) touches only 15m bars.
            String notice="mbdc.market.notice.v1", output=RevisionQueueTest.TOPIC;
            var body=(ObjectNode)JSON.readTree(RevisionQueueTest.sample("interruption").getFirst());
            body.put("from",first.plusSeconds(900).toString()).put("until",first.plusSeconds(901).toString());
            var expected=new java.util.HashSet<String>();
            for (var n:capture.results) if (eligible(n) &&
                    "FIFTEEN_MINUTE".equals(n.at("/payload/window/timeFrame").textValue()))
                expected.add(n.required("eventId").textValue());
            assertThat(expected).hasSize(2);
            var tx=new org.springframework.jdbc.datasource.DataSourceTransactionManager(db.getDataSource());
            var proof=new ProjectionProof(servers,db,RevisionQueueTest.transactions(db),Duration.ofSeconds(25));
            var ledger=new SourceLedger(db,JSON,RevisionQueueTest.POLICY);
            var reader=ShadowChainProjection.listener(notice,servers,proof,row->ledger.accept(0,row));
            var before=Instant.now();
            reader.start();
            try (var producer=RevisionQueueTest.producer(servers)) {
                for(int i=0;i<2;i++)
                    producer.send(new ProducerRecord<>(notice,"gateway/1",body.toString())).get(15,TimeUnit.SECONDS);
                await().atMost(25,TimeUnit.SECONDS).until(()->db.queryForObject(
                        "select count(*) from shadow_input_position",Integer.class)==2);
            } finally {reader.stop();}
            assertThat(db.queryForList("select target::text from shadow_pending_revision",String.class))
                    .containsExactlyInAnyOrderElementsOf(expected);
            String asof="select count(*) from (select distinct logical_key k from shadow_realized_event) keys "+
                    "cross join lateral shadow_realized_as_of(?,k,?,?)";
            assertThat(db.queryForObject(asof,Integer.class,topic,before.getEpochSecond(),before.getNano())).isEqualTo(3);
            var after=Instant.now();
            assertThat(db.queryForObject(asof,Integer.class,topic,after.getEpochSecond(),after.getNano())).isEqualTo(2);
            for (int boot=0;boot<2;boot++) {
                var sink=new PrivateRevisionWorker(db,tx,JSON,servers,output,boot==0 ? 1 : 8,Duration.ofSeconds(15));
                try { sink.tick(); } finally { sink.destroy(); }
                assertThat(db.queryForObject("select count(*) from shadow_pending_revision",Integer.class)).isEqualTo(1-boot);
            }
            try (var scan=consumer(servers)) {
                var tp=new TopicPartition(output,0);
                scan.assign(List.of(tp));
                scan.seek(tp,0);
                assertThat(scan.endOffsets(List.of(tp)).get(tp)).isEqualTo(2);
                long until=System.nanoTime()+Duration.ofSeconds(15).toNanos();
                while(scan.position(tp)<2 && System.nanoTime()<until) for(var record:scan.poll(Duration.ofMillis(250))) {
                    var doc=JSON.readTree(record.value());
                    assertThat(expected.remove(record.key())).isTrue();
                    assertThat(doc.required("target").textValue()).isEqualTo(record.key());
                    assertThat(doc.required("status").textValue()).isEqualTo("WITHDRAWN");
                    assertThat(doc.required("predecessor").textValue()).isEqualTo(record.key());
                    assertThat(doc.at("/notice/id").textValue()).isEqualTo(body.required("id").textValue());
                    var stored=db.queryForObject("select wire from shadow_private_delivery where topic=? and "+
                            "partition_id=0 and record_offset=? and sent_at is not null",String.class,output,record.offset());
                    assertThat(stored).isEqualTo(new String(record.value(),java.nio.charset.StandardCharsets.UTF_8));
                }
                assertThat(expected).isEmpty();
            }
            System.out.println("REALIZED gap [900,901) current 3 -> 2, 2 reviewed positions, 2 precise 15m withdrawals");
        }
        void check(Capture capture,boolean finish) throws Exception {
            until(capture.results.size());
            var byFrame=new java.util.TreeMap<String,Integer>();
            var heads=new java.util.HashMap<String,String>();
            var eligible=new java.util.HashMap<String,Boolean>();
            int invalidations=0;
            for (var node:capture.results) {
                var id=node.required("eventId").textValue();
                var key=node.required("logicalKey").textValue();
                var old=heads.put(key,id);
                assertThat(node.required("supersedesEventId").textValue()).isEqualTo(old);
                String sql="select wire,captured_at from shadow_realized_event where event_id=?::uuid";
                var detail=db.queryForMap(sql,id);
                assertThat(JSON.readTree((String)detail.get("wire"))).isEqualTo(node);
                var now=((java.sql.Timestamp)detail.get("captured_at")).toInstant();
                var query="select event_id::text from shadow_realized_as_of(?,?,?,?)";
                var hits=db.queryForList(query,String.class,topic,key,now.getEpochSecond(),now.getNano());
                boolean available=node.required("eligibleForPointInTime").booleanValue();
                if (available) {
                    assertThat(hits).containsExactly(id);
                    String frame=node.at("/payload/window/timeFrame").textValue();
                    int n=byFrame.merge(frame,1,Integer::sum);
                    int middle=switch(n) {case 1->102; case 2->106; case 3->110;
                        default->throw new AssertionError("extra correction");};
                    double expected=square(Math.log(middle/100.0))+square(Math.log(104.0/middle));
                    assertThat(node.at("/payload/intradayRealizedVariance").doubleValue()).isCloseTo(expected,offset(1e-14));
                } else {
                    assertThat(hits).isEmpty();
                    if (Boolean.TRUE.equals(eligible.get(key))) invalidations++;
                }
                eligible.put(key,available);
            }
            assertThat(invalidations).isPositive();
            assertThat(db.queryForObject("select count(*) from shadow_realized_event",Integer.class)).isEqualTo(capture.results.size());
            if (finish) {
                assertThat(byFrame).isEqualTo(Map.of("ONE_MINUTE",3,"FIVE_MINUTE",2,"FIFTEEN_MINUTE",2));
                assertThat(db.queryForObject("select count(*) from shadow_dependency",Integer.class)).isEqualTo(21);
            } else assertThat(capture.results.getLast().at("/payload/status").textValue()).isEqualTo("CONFLICTING_REVISIONS");
            System.out.println("REALIZED rows "+capture.results.size()+" SQL matched "+byFrame+" withdrawals "+invalidations);
        }
    }
