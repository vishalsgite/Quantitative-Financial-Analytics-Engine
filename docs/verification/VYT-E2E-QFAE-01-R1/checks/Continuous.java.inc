    static final ShadowTopology.CutTopics CUT=ShadowTopology.CutTopics.from(NS,EPOCH);
    static final Map<String,String> ids=new HashMap<>();
    static final Map<Integer,UUID> tokens=new LinkedHashMap<>();
    static LocalDate day;
    static Instant start;
    static Instant expiry(LocalDate day) {
        return day.atTime(15,30).atZone(ZoneId.of("Asia/Kolkata")).toInstant();
    }

    static void setup() throws Exception {
        var spot=tokens.get(257);
        start=day.minusDays(6).atStartOfDay(ZoneId.of("Asia/Kolkata")).toInstant();
        var entries=new ArrayList<ReferenceSnapshot.Entry>();
        var sessions=new ArrayList<ReferenceSnapshot.Session>();
        String[] segments={"INDICES","NSE","NFO-FUT","NFO-OPT"};
        String[] symbols={"NIFTY 50","INDIA VIX","STOCK","R-FUT","R-CE","R-PE","R0","R1","R2","R3","R4","R5"};
        for(int i=0;i<segments.length;i++)
            sessions.add(new ReferenceSnapshot.Session(i<2?"NSE":"NFO",segments[i],start,start.plusSeconds(86399),start));
        int i=0;
        for(var e:tokens.entrySet()) {
            int index=i<2 ? 0 : i==2 ? 1 : i==3 ? 2 : 3;
            var product=i<3 ? Product.SPOT : i==3 ? Product.FUTURE : Product.OPTION;
            var date=i<3 ? null : i<10 ? day : day.plusDays(7);
            if(i!=2) {
                var b=new Binding(e.getValue(),i<3?e.getValue():spot,"kite",e.getKey(),
                        i<3?"NSE":"NFO",segments[index],symbols[i],product,date,
                        i<4?null:BigDecimal.valueOf(i==6||i==7?24950:i==8||i==9?25050:25000),
                        i<4?null:i%2==0?Side.CE:Side.PE,new BigDecimal(".05"),i<3?1:65,"dated");
                entries.add(new ReferenceSnapshot.Entry(b,start,null,start,date==null?null:expiry(date)));
            }
            i++;
        }
        var names=new HashSet<>(OWN.all());
        names.addAll(INPUT);
        names.addAll(CUT.all());
        names.addAll(List.of(NOTICE,NS+".v1-revisions",V1,V2));
        try(var admin=Admin.create(Map.of("bootstrap.servers",brokers))) {
            var existing=admin.listTopics().names().get();
            admin.createTopics(names.stream().filter(n->!existing.contains(n)).map(n->new NewTopic(n,1,(short)1).configs(
                    Map.of("retention.ms","2592000000","retention.bytes","25000000","cleanup.policy","delete"))).toList())
                    .all().get(30,TimeUnit.SECONDS);
            String prefix=NS+"-v1-"+EPOCH+"-";
            var logged=new ArrayList<NewTopic>();
            for(String store:List.of("ingress-epoch-contract-v1","pending-cuts-v1","prior-chain-valuation-v1",
                    "finished-cuts-v1","live-chain-revision-heads-v2","live-option-iv-history-v1","router-epoch-contract-v1",
                    "source-identities-v1","route-progress-v1","quote-timelines-v1","shard-epoch-contract-v1",
                    "candle-versions-v1","quote-counts-v1","context-epoch-contract-v1","context-latest-v1")){
                String internal=prefix+store+"-changelog";
                boolean window=Set.of("finished-cuts-v1","live-chain-revision-heads-v2",
                        "source-identities-v1","candle-versions-v1").contains(store);
                int partitions=store.equals("ingress-epoch-contract-v1") ?
                        admin.describeTopics(INPUT).allTopicNames().get().get(INPUT.getFirst()).partitions().size():1;
                logged.add(new NewTopic(internal,partitions,(short)1).configs(
                        Map.of("cleanup.policy",window?"compact,delete":"compact","retention.ms","2592000000")));
                names.add(internal);
            }
            admin.createTopics(logged).all().get(30,TimeUnit.SECONDS);
            // KRaft creation acknowledgement can precede visibility from the metadata listener.
            long until=System.nanoTime()+Duration.ofSeconds(30).toNanos();
            while (true) {
                try {
                    var topics=admin.describeTopics(names).allTopicNames().get(30,TimeUnit.SECONDS);
                    expect(topics.keySet().equals(names),"missing topic identity");
                    topics.forEach((k,d)->ids.put(k,d.topicId().toString()));
                    break;
                } catch (java.util.concurrent.ExecutionException e) {
                    if (!(e.getCause() instanceof org.apache.kafka.common.errors.UnknownTopicOrPartitionException)
                            || System.nanoTime()>=until) throw e;
                    Thread.sleep(100);
                }
            }
        }
        var placements=new ArrayList<RoutingPlan.Placement>();
        for(var d:List.of(day,day.plusDays(7)))
            placements.add(new RoutingPlan.Placement(new RoutingPlan.Shard(spot,d,0,"NFO","NFO-OPT",expiry(d)),0));
        var refs=new ReferenceSnapshot.Manifest("qualified-fixture",entries,sessions);
        var plan=new ShadowConfiguration.Deployment(EPOCH,1,BigDecimal.valueOf(100000),placements,refs,
                ids,List.of(),List.of(),null,null);
        J.writeValue(dir.resolve("fixture.json").toFile(),plan);
    }
    static void signal(String name) throws Exception { Files.createFile(Path.of(name)); }
    static void waitFile(String name,int seconds) throws Exception {
        long limit=System.nanoTime()+Duration.ofSeconds(seconds).toNanos();
        while(!Files.exists(Path.of(name)) && System.nanoTime()<limit) {
            expect(child.isAlive()&&!Files.exists(Path.of("cancel")),"worker or gateway exited");
            Thread.sleep(80);
        }
        expect(Files.exists(Path.of(name)),"missing "+name);
    }

    static List<JsonNode> scan(String name) throws Exception {
        try(var client=new KafkaConsumer<>(Map.of("bootstrap.servers",brokers,"isolation.level","read_committed",
                "enable.auto.commit",false),new StringDeserializer(),new StringDeserializer())) {
            var parts=client.partitionsFor(name).stream().map(x->new TopicPartition(name,x.partition())).toList();
            client.assign(parts);
            client.seekToBeginning(parts);
            var ends=client.endOffsets(parts);
            long limit=System.nanoTime()+Duration.ofSeconds(16).toNanos();
            var result=new ArrayList<JsonNode>();
            while(parts.stream().anyMatch(p->client.position(p)<ends.get(p))) {
                expect(System.nanoTime()<limit,"readback deadline "+name);
                for(var v:client.poll(Duration.ofMillis(250))) if(v.value()!=null) result.add(J.readTree(v.value()));
            }
            System.out.println("read "+name+" "+result.size());
            J.writeValue(dir.resolve(name+".json").toFile(),result);
            return result;
        }
    }
    static void cut(Instant at) throws Exception {
        try(var producer=new KafkaProducer<>(Map.of("bootstrap.servers",brokers,"acks","all"),new StringSerializer(),new StringSerializer());
            var admin=Admin.create(Map.of("bootstrap.servers",brokers));
            var probe=new KafkaConsumer<>(Map.of("bootstrap.servers",brokers,"isolation.level","read_committed",
                    "auto.offset.reset","none"),new ByteArrayDeserializer(),new ByteArrayDeserializer())) {
            var known=Instant.now();
            for(var date:List.of(day,day.plusDays(7))) {
                var request=new ChainCut(EPOCH,tokens.get(257),"NFO","NFO-OPT",expiry(date),at,known,at.plusSeconds(55),
                        "qualified-fixture",new ChainCut.Carry(0,0,"mbdc:"+CutIdentity.hash("zero-fixture"),
                        "synthetic",start,expiry(date),start));
                var proof=new BrokerCutAttestor(NS+"-v1-"+EPOCH,ids,Clock.systemUTC())
                        .attest(admin,probe,request,INPUT,OWN);
                producer.send(new ProducerRecord<>(CUT.certified(),0,known.toEpochMilli(),request.scope(),
                        J.writeValueAsString(request.withPrefix(proof)))).get();
            }
        }
    }

    public static void main(String[] args) throws Exception {
        jar=Path.of(args[0]);
        url=args[1];
        brokers=args[2];
        day=LocalDate.parse(args[3]);
        expect(url.matches("jdbc:postgresql://127[.]0[.]0[.]1:[0-9]+/qfae_application_test"),"disposable DB only");
        String schema="bridge_"+UUID.randomUUID().toString().replace("-","");
        var admin=new JdbcTemplate(new DriverManagerDataSource(url,"postgres",""));
        admin.execute("CREATE SCHEMA "+schema);
        url+="?currentSchema="+schema+",public";
        db=new JdbcTemplate(new DriverManagerDataSource(url,"postgres",""));
        dir=Files.createDirectory(Path.of("review").toAbsolutePath());
        System.out.println("schema "+schema);
        for(int i=4;i<args.length;i++){
            var pair=args[i].split("=");
            tokens.put(Integer.valueOf(pair[0]),UUID.fromString(pair[1]));
        }
        Process source=null;
        String reviewer=schema+"_reviewer";
        admin.execute("create role "+reviewer+" nologin");
        try {
            setup();
            boot(1);
            db.execute("grant usage on schema "+schema+" to "+reviewer);
            db.execute("grant select on all tables in schema "+schema+" to "+reviewer);
            db.execute("grant insert on shadow_research_review to "+reviewer);
            db.execute("insert into shadow_review_authority values('postgres','research','PLAN'),('"+reviewer+"','research','REVIEW')");
            var javaBin=Path.of(System.getProperty("java.home"),"bin","java").toString();
            source=new ProcessBuilder(javaBin,"-Xmx380m","-XX:ActiveProcessorCount=2","-Duser.timezone=UTC",
                    "-Dapi.version=1.44","-Djava.net.preferIPv4Stack=true","@args",
                    "com.marketdata.historical.archive.FreshMarketReviewTest",brokers,NOTICE)
                    .redirectErrorStream(true).redirectOutput(new File("fresh.log")).start();
            var hist=identity(source,"history");
            var id=RevisionQueueTest.schedule(db,hist[0],-1);
            await(id,1,"RECALCULATED");
            Instant original=Instant.now();
            signal("started");
            waitFile("original",270);
            signal("history.allow");
            await(id,2,"WITHHELD");
            expect(RevisionQueueTest.read(db,id,Instant.now())==null,"pending eligibility");
            scan(OWN.journal());
            scan(OWN.rejected());
            stop();
            RevisionQueueTest.approve(db,reviewer,id,hist[1]);
            boot(2);
            await(id,3,"RECALCULATED");
            verifyBar(id,hist[1],"105",5015,7);
            var withdrawn=identity(source,"withdraw");
            expect(hist[0].equals(withdrawn[0]),"history root");
            signal("withdraw.allow");
            await(id,4,"WITHDRAWN");
            expect(RevisionQueueTest.read(db,id,Instant.now())==null,"withdrawal");
            expect(RevisionQueueTest.read(db,id,original).at("/run/versions/1/bar/close").intValue()==102,"original");
            var quarantine=identity(source,"quarantine");
            var corrected=RevisionQueueTest.schedule(db,quarantine[0],-1);
            await(corrected,1,"RECALCULATED");
            signal("quarantine.allow");
            await(corrected,2,"WITHHELD");
            expect(RevisionQueueTest.read(db,corrected,Instant.now())==null,"no borrowed approval");
            RevisionQueueTest.approve(db,reviewer,corrected,quarantine[1]);
            await(corrected,3,"RECALCULATED");
            verifyBar(corrected,quarantine[1],"105.05",45,0);
            expect(source.waitFor(60,TimeUnit.SECONDS)&&source.exitValue()==0,"upstream approval fixture");
            var submitted=scan(NOTICE);
            expect(submitted.size()==6,"physical source acknowledgements");
            for(var ref:List.of(hist,withdrawn,quarantine)) {
                var events=submitted.stream().filter(v->v.required("id").asText().equals(ref[1])).toList();
                expect(events.size()==2&&events.getFirst().equals(events.getLast()),"inconsistent redelivery");
                expect(db.queryForObject("select count(*) from shadow_input_evidence where event_key=? and body=?::jsonb",
                        Integer.class,ref[1],events.getFirst().toString())==1,"missing durable source identity");
            }
            var changes=scan(NS+".v1-revisions");
            expect(changes.size()==7&&changes.stream().map(c->c.get("revisionId").asText()).distinct().count()==7,
                    "revision multiplicity");
            System.out.println("FRESH cross-service notices 6 physical, 3 identities, 7 window revisions");
            signal("restarted");
            waitFile("injected",90);
            Instant stamp=Instant.ofEpochSecond(Long.parseLong(Files.readString(Path.of("injected"))));
            Thread.sleep(2200);
            try { cut(stamp); }
            finally {
                Thread.sleep(8000);
                for(var name:List.of(INPUT.getFirst(),OWN.journal(),OWN.rejected(),OWN.progress(),V1,V2,
                        CUT.lifecycle(),CUT.work(),CUT.observations(),CUT.contracts())) scan(name);
                for(String table:List.of("shadow_input_position","shadow_input_evidence","shadow_chain_observation",
                        "shadow_contract_observation","shadow_result_target"))
                    System.out.println(table+" "+db.queryForObject("select count(*) from "+table,Integer.class));
            }
            expect(db.queryForObject("select count(*) from shadow_chain_observation",Integer.class)==2,"cuts");
            var targets=new HashSet<String>();
            for(String name:List.of(CUT.observations(),CUT.contracts(),V1,V2)) {
                for(var record:scan(name)) {
                    boolean reference=name.equals(V1)||name.equals(V2);
                    String table=name.equals(CUT.observations()) ? "shadow_chain_observation" : "shadow_contract_observation";
                    String query=reference ? "select count(*) from shadow_input_evidence where event_key=? and body=?::jsonb"
                            : "select count(*) from "+table+" where event_id=?::uuid and payload=?::jsonb";
                    String key=reference?"dhan/"+record.required("delivery").asText():record.required("eventId").asText();
                    expect(db.queryForObject(query,Integer.class,key,record.toString())==1,"SQL projection "+key);
                    if(!reference) expect(targets.add(key),"extra effect");
                }
            }
            expect(targets.size()==10,"eligible targets");
            var gap=(com.fasterxml.jackson.databind.node.ObjectNode)J.readTree(RevisionQueueTest.sample("interruption").getFirst());
            String incident=UUID.randomUUID().toString();
            gap.put("id",incident).put("from",stamp.minusSeconds(1).toString()).put("until",stamp.plusSeconds(1).toString());
            try(var p=new KafkaProducer<String,String>(Map.of("bootstrap.servers",brokers,"acks","all"),
                    new StringSerializer(),new StringSerializer())) {
                p.send(new ProducerRecord<>(NOTICE,"gateway/1",gap.toString())).get();
            }
            for(int i=0;i<140;i++) {
                if(db.queryForObject("select count(*) from shadow_private_revision join shadow_private_delivery using(revision_id) "+
                        "where sent_at is not null and notice_key=? and status='WITHDRAWN'",Integer.class,incident)==10) break;
                Thread.sleep(250);
            }
            var updates=new HashSet<String>();
            for(var value:scan(NS+".v1-revisions")) {
                String key=value.path("revisionId").asText();
                expect(db.queryForObject("select count(*) from shadow_private_delivery where revision_id=?::uuid "+
                        "and sent_at is not null and wire::jsonb=?::jsonb",Integer.class,key,value.toString())==1,"outbox "+key);
                if(!updates.add(key)||value.path("family").asText().equals("WINDOW")) continue;
                expect(value.path("status").asText().equals("WITHDRAWN")&&!value.required("liveEligible").booleanValue()
                        &&targets.remove(value.required("target").asText()),"withdrawal "+key);
            }
            expect(updates.size()==17&&targets.isEmpty(),"incomplete withdrawal");
            System.out.println("SQL JSON equality and withdrawal delivered for both chains and all eight contracts");
        } finally {
            if(source!=null && source.isAlive()) {
                if (!Files.exists(Path.of("cancel"))) signal("cancel");
                if (!source.waitFor(8,TimeUnit.SECONDS)) {
                    source.descendants().forEach(p->p.destroyForcibly());
                    source.destroyForcibly();
                }
            }
            stop();
            admin.execute("revoke all on all tables in schema "+schema+" from "+reviewer);
            admin.execute("revoke usage on schema "+schema+" from "+reviewer);
            admin.execute("drop role "+reviewer);
        }
    }

    static String[] identity(Process source,String phase) throws Exception {
        long limit=System.nanoTime()+Duration.ofSeconds(90).toNanos();
        while(!Files.exists(Path.of(phase+".ready"))) {
            expect(source.isAlive() && System.nanoTime()<limit,"source exited or timeout "+phase);
            Thread.sleep(100);
        }
        var ref=Files.readString(Path.of(phase+".binding")).split(" ");
        expect(ref.length==2 && !ref[0].equals(ref[1]),"invalid upstream binding");
        return ref;
    }

    static void verifyBar(UUID plan,String event,String close,long volume,long oi) throws Exception {
        var result=RevisionQueueTest.read(db,plan,Instant.now());
        var head=result.at("/run/versions/2");
        var value=new BigDecimal(close);
        expect(head.required("id").asText().equals(event) && value.compareTo(head.at("/bar/close").decimalValue())==0
                && head.at("/bar/volume").isIntegralNumber() && head.at("/bar/volume").longValue()==volume
                && head.required("oi").isIntegralNumber() && head.required("oi").longValue()==oi,"bar effect");
        double p=value.doubleValue();
        double independent=Math.pow(Math.log(p/100),2)+Math.pow(Math.log(104/p),2);
        expect(Math.abs(result.at("/run/result/intradayRealizedVariance").asDouble()-independent)<1e-14,
                "adjacent returns");
        System.out.println("FRESH cold SQL "+close+" "+volume+" "+oi+" variance "+independent);
    }

    static void await(UUID id,int count,String expected) throws Exception {
        for(int i=0;i<160;i++) {
            int n=db.queryForObject("select count(*) from shadow_private_revision join shadow_private_delivery using(revision_id) where target=? and sent_at is not null",Integer.class,id);
            if(n==count) {
                expect(expected.equals(RevisionQueueTest.state(db,id)),"revision state "+expected);
                return;
            }
            Thread.sleep(250);
        }
        throw new AssertionError("revision delivery deadline "+count);
    }
}
