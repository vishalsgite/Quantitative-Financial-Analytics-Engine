package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.*;
import com.qfae.ingestion.config.KafkaTopicSubscriptionConfig;
import com.qfae.ingestion.deserializer.*;
import java.io.*;
import java.math.BigDecimal;
import java.net.*;
import java.net.http.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import static com.qfae.ingestion.shadow.CanonicalObservation.*;

/** Feed a packaged shadow worker with MBDC's synthetic Kite bytes, Dhan envelopes and review documents. Local test only. */
public final class ApplicationProbe {
    static final ObjectMapper J = ShadowConfiguration.codec(new ObjectMapper().findAndRegisterModules());
    static final String NS = "qfae-shadow-fixture", EPOCH = "replay", V1="mbdc.dhan.observations.v1",
            V2="mbdc.dhan.observations.v2", NOTICE="mbdc.market.notice.v1";
    static final ShadowTopology.Topics OWN = ShadowTopology.Topics.from(NS,EPOCH);
    static final List<String> INPUT = List.of("marketdata.ticks.normalized","marketdata.candles.1m","marketdata.candles.corrected");
    static Path dir, jar, witnesses;
    static String brokers,url;
    static Process child;
    static JdbcTemplate db;
    static final UUID CONTRACT=UUID.nameUUIDFromBytes("synthetic-FUT".getBytes(java.nio.charset.StandardCharsets.UTF_8));
    static final UUID INDEX=new UUID(3,1);
    static void expect(boolean ok,String tag) { if(!ok) throw new AssertionError(tag); }

    static void setup() throws Exception {
        var start = Instant.parse("2026-01-01T00:00:00Z");
        var end = Instant.parse("2026-01-27T10:00:00Z");
        var day = LocalDate.parse("2026-01-27");
        var spot = new Binding(INDEX,INDEX,"kite",265,"NSE","INDICES","NIFTY",Product.SPOT,
                null,null,null,null,null,"context");
        var fut = new Binding(CONTRACT,INDEX,"kite",258,"NFO","NFO-FUT","NIFTY26JANFUT",Product.FUTURE,
                day,null,null,new BigDecimal("0.05"),65,"synthetic");
        var m = new ReferenceSnapshot.Manifest("qualified-fixture",
                List.of(new ReferenceSnapshot.Entry(spot,start,null,start,null),
                        new ReferenceSnapshot.Entry(fut,start,end,start,end)),
                List.of(new ReferenceSnapshot.Session("NSE","INDICES",Instant.parse("2026-01-02T03:45:00Z"),
                        Instant.parse("2026-01-02T10:00:00Z"),start),
                        new ReferenceSnapshot.Session("NFO","NFO-FUT",Instant.parse("2026-01-02T03:45:00Z"),
                        Instant.parse("2026-01-02T10:00:00Z"),start)));
        var names = new HashSet<>(OWN.all());
        names.addAll(INPUT);
        names.addAll(List.of(V1,V2,NOTICE));
        var ids = new HashMap<String,String>();
        try (var admin = Admin.create(Map.of("bootstrap.servers",brokers))) {
            admin.createTopics(names.stream().map(n->new NewTopic(n,1,(short)1).configs(
                    Map.of("retention.ms",Long.toString(System.currentTimeMillis()),"retention.bytes","25000000","cleanup.policy","delete"))).toList())
                    .all().get(30,TimeUnit.SECONDS);
            admin.describeTopics(names).allTopicNames().get().forEach((k,d)->ids.put(k,d.topicId().toString()));
        }
        var plan = new ShadowConfiguration.Deployment(EPOCH,1,BigDecimal.TEN,
                List.of(new RoutingPlan.Placement(new RoutingPlan.Shard(INDEX,day,10),0)),m,
                ids,List.of(),List.of(),null,null);
        J.writeValue(dir.resolve("fixture.json").toFile(),plan);
    }

    static void boot(int instance) throws Exception {
        int port;
        try(var socket = new ServerSocket(0,1,InetAddress.getByName("127.0.0.1"))) {port=socket.getLocalPort();}
        var command = new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "-XX:ActiveProcessorCount=2","-Xmx420m","-Duser.timezone=UTC","-Djava.net.preferIPv4Stack=true",
                "-jar",jar.toString(),"--spring.profiles.active=shadow-worker",
                "--server.address=127.0.0.1","--server.port="+port,"--spring.data.redis.port=1",
                "--spring.datasource.url="+url,"--spring.datasource.username=postgres",
                "--spring.kafka.bootstrap-servers="+brokers,"--qfae.shadow.bootstrap-servers="+brokers,
                "--qfae.shadow.manifest="+dir.resolve("fixture.json"),"--qfae.shadow.namespace="+NS,
                "--qfae.shadow.state-directory="+dir.resolve("state"+instance),
                "--qfae.shadow.bootstrap-from-earliest=true","--qfae.shadow.chain-cuts-enabled=false",
                "--qfae.shadow.chain-causal-enabled=false","--qfae.shadow.source-topics="+String.join(",",INPUT),
                "--qfae.evidence.enabled=true","--qfae.evidence.dhan-v1="+V1,"--qfae.evidence.dhan-v2="+V2,
                "--qfae.evidence.notice-v1="+NOTICE,"--qfae.evidence.policy=KITE-FIRST/fixture-1","--qfae.evidence.servers="+brokers);
        command.environment().keySet().removeIf(k->!Set.of("PATH","SYSTEMROOT","HOMEDRIVE","HOMEPATH","TEMP",
                "TMP","USERPROFILE","USERNAME","SYSTEMDRIVE","WINDIR","LOCALAPPDATA","APPDATA","JAVA_HOME")
                .contains(k.toUpperCase(Locale.ROOT)));
        command.environment().put("QFAE_MARKET_DATA_BASE_URL","http://127.0.0.1:1");
        child=command.directory(dir.toFile()).redirectErrorStream(true)
                .redirectOutput(dir.resolve("child-"+instance+".log").toFile()).start();
        var http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build();
        var req=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+port+"/actuator/health/readiness"))
                .timeout(Duration.ofSeconds(2)).build();
        for(int i=0;i<150 && child.isAlive();i++) {
            try {
                if(http.send(req,HttpResponse.BodyHandlers.ofString()).statusCode()==200) {
                    System.out.println("PROBE packaged readiness " + instance);
                    return;
                }
            } catch(IOException ignored) { }
            Thread.sleep(1000);
        }
        throw new AssertionError("Readiness unavailable");
    }

    static void stop() throws Exception {
        if(child!=null && child.isAlive()) {
            child.destroyForcibly();
            expect(child.waitFor(30,TimeUnit.SECONDS),"child timeout");
        }
    }

    static final Map<String,JsonNode> inputs = new LinkedHashMap<>();
    static final Map<String,String> raw=new LinkedHashMap<>();
    static List<JsonNode> file(Path path) throws Exception {
        var a = new ArrayList<JsonNode>();
        // The upstream fixture scans from the beginning at each barrier. Remove only
        // identical capture lines. Later checks reject changed bytes for one identity.
        for(String l:new LinkedHashSet<>(Files.readAllLines(path))) a.add(J.readTree(l));
        return a;
    }
    static final List<ProducerRecord<String,String>> events=new ArrayList<>();
    static void prepare(Path producer) throws Exception {
        var calendar=file(witnesses.resolve("calendar.jsonl")).getFirst();
        var decision=file(witnesses.resolve("selection.jsonl")).getFirst();
        var schedule=J.treeToValue(calendar,ContractDay.Schedule.class);
        var match=HybridReference.decode(decision,schedule.canonical(),schedule.token(),decision.at("/decision/policy").asText(),Instant.now());
        expect(!match.analyticsEligible() && match.groups().get("VOLUME").source().equals("KITE") &&
                match.groups().get("OI").source().equals("DHAN") &&
                match.groups().get("BOOK").fields().at("/BIDS/levels/4/quantity").longValue()==4294967295L &&
                match.calendar().equals(schedule.version()),"calendar or hybrid reference");
        expect(!match.groups().get("OI").sourceCanonical().equals(schedule.canonical())
                && !match.current("PRICE",match.groups().get("PRICE").expires()),"identity and expiry");
        var changed=decision.deepCopy();
        ((com.fasterxml.jackson.databind.node.ObjectNode)changed.at("/decision/dhanBinding/instrument")).put("lotSize",66);
        try {
            HybridReference.decode(changed,schedule.canonical(),schedule.token(),decision.at("/decision/policy").asText(),Instant.now());
            throw new AssertionError("conflicting lot size");
        } catch(IllegalArgumentException required) {}
        System.out.println("PROBE independent VOLUME OI BOOK and versioned contract calendar");
        for(var item:file(producer)) {
            String bytes=item.get("value").textValue(),topic=item.get("topic").textValue(),key=item.get("key").textValue();
            var v=J.readTree(bytes);
            String id=v.at("/metadata/eventId").textValue();
            expect((inputs.size()>=7?INDEX:CONTRACT).toString().equals(key) && inputs.put(id,v)==null,"Kite source identity");
            events.add(new ProducerRecord<>(topic,0,item.get("timestamp").longValue(),key,bytes));
        }
        for(String input:List.of("dhan","option")) for(var x:file(witnesses.resolve(input+".jsonl"))) {
            String topic=x.get("schema").intValue()==2?V2:V1;
            expect(raw.put("dhan/"+x.get("delivery").textValue(),x.toString())==null,"Dhan delivery");
            events.add(new ProducerRecord<>(topic,x.at("/binding/canonical").textValue(),x.toString()));
        }
        for(String file:List.of("status","history","quarantine","interruption")) {
            for(var x:file(witnesses.resolve(file+".jsonl"))) {
                String key=switch(x.get("kind").textValue()) {
                    case "SESSION_STATUS" -> "status/"+x.at("/status/incident").asText();
                    case "CALENDAR_REVISION" -> "day/"+x.at("/schedule/canonical").asText()+"/"+x.at("/schedule/day").asText();
                    case "HISTORY","QUARANTINE" -> "review/"+x.get("root").textValue();
                    case "COVERAGE_UNCONFIRMED" -> "gateway/"+x.get("generation").asText();
                    default -> throw new AssertionError();
                };
                expect(raw.put(x.get("id").textValue(),x.toString())==null,"duplicate fixture notice");
                events.add(new ProducerRecord<>(NOTICE,key,x.toString()));
            }
        }
        expect(inputs.size()==10 && raw.size()==30,"input inventory "+inputs.size()+"/"+raw.size());
        try (var p=new KafkaProducer<String,String>(Map.of("bootstrap.servers",brokers,"transactional.id","replay",
                "acks","all"),new StringSerializer(),new StringSerializer())) {
            p.initTransactions();
            p.beginTransaction();
            events.forEach(p::send);
            p.abortTransaction();
            p.beginTransaction();
            events.forEach(p::send);
            p.commitTransaction();
        }
    }

    static void checkEntry(JsonNode v,int index) {
        var y=v.path("observation");
        if (index>=5) {
            var b=y.path("body");
            var w=y.at("/source/wire");
            int i=index-5;
            expect(y.at("/source/instanceId").asText().equals("fixture/kite/accepted-live-v1")
                    && y.at("/instrument/canonicalId").asText().equals((i>=2?INDEX:CONTRACT).toString())
                    && y.at("/instrument/providerToken").asInt()==(i>=2?265:258)
                    && w.path("packetIndex").asInt(-1)==i
                    && w.path("packetLength").asInt()==List.of(8,44,28,32,32).get(i)
                    && w.path("masterVersion").asText().equals(new UUID(4,1).toString()),"multi-packet binding");
            expect(b.path("lastPrice").decimalValue().compareTo(new BigDecimal(i==0?"101.25":i==1?"102.50":"25150.15"))==0
                    && !b.hasNonNull("openInterest") && !b.hasNonNull("marketDepth"),"real shape "+i);
            if(i==1) expect(b.path("lastTradedQuantity").asInt()==4 && b.path("totalVolume").asInt()==95112
                    && b.path("averagePrice").asDouble()==101 && b.path("totalBuyQuantity").asInt()==1830
                    && b.path("totalSellQuantity").asInt()==29,"quote");
            else for(String name:List.of("lastTradedQuantity","averagePrice","totalVolume","totalBuyQuantity",
                    "totalSellQuantity","oiDayHigh","oiDayLow")) expect(!b.hasNonNull(name),"invented "+name);
            if(i>=2) expect(w.path("dayOpen").asDouble()==25000.30 && w.path("dayHigh").asDouble()==25240.05
                    && w.path("dayLow").asDouble()==24758.30 && w.path("close").asDouble()==24999.25
                    && w.path("indexChangeRaw").asInt()==(i==4?-732:92),"index origin");
            expect(y.at("/clocks/source").asText().equals(i<3?"MISSING":"EXCHANGE_WIRE")
                    && y.at("/quality/reason").asText().equals(i<3?"CLOCK_UNVERIFIED":"ACCEPTED"),
                    "shape clock "+i+" "+y.path("quality"));
            return;
        }
        expect(y.at("/source/instanceId").asText().equals("fixture/kite/accepted-live-v1")
                && y.at("/instrument/canonicalId").asText().equals(CONTRACT.toString())
                && y.at("/instrument/providerToken").asInt()==258,"Kite identity "+index);
        JsonNode b=y.path("body");
        if(index<2) {
            expect(b.path("lastPrice").decimalValue().compareTo(new BigDecimal("100.25"))==0
                    && b.path("averagePrice").decimalValue().compareTo(new BigDecimal("99.50"))==0
                    && b.path("lastTradedQuantity").intValue()==5 && b.path("totalVolume").longValue()==1000000
                    && b.path("openInterest").asInt(-1)==0
                    && b.at("/marketDepth/bids/0/quantity").intValue()==801
                    && b.at("/marketDepth/asks/4/orderCount").intValue()==19,
                    "Kite quote fields");
            expect(b.path("totalBuyQuantity").asInt()==1801 && b.path("totalSellQuantity").asInt()==2203
                    && b.path("oiDayHigh").asLong()==500 && b.path("oiDayLow").asLong(-1)==0,"Kite session totals");
            var wire=y.at("/source/wire");
            expect(wire.path("dayOpen").asDouble()==98 && wire.path("dayHigh").asDouble()==105
                    && wire.path("dayLow").asDouble()==97.5 && wire.path("close").asDouble()==98.75
                    && wire.path("divisorPowerOfTen").asInt()==2 && wire.path("packetLength").asInt()==184
                    && wire.path("lastTradeSeconds").asLong()==1767326419L
                    && wire.path("exchangeSeconds").asLong(-1)==(index==0?1767326420L:0)
                    && wire.at("/delivery/frame").asLong()==index+1
                    && wire.path("masterVersion").equals(inputs.get(y.at("/source/eventId").asText())
                            .at("/payload/wireObservation/masterVersion")),"Kite wire");
            expect(Instant.parse(y.at("/clocks/upstreamReceivedAt").asText()).equals(
                    Instant.parse("2026-01-02T04:00:20.200Z")),"receipt");
            for(int i=0;i<10;i++) {
                var level=b.at("/marketDepth/"+(i<5?"bids/":"asks/")+(i%5));
                long paise=i<5?10020-5*i:10030+5*(i-5);
                expect(level.path("quantity").asLong()==801+i && level.path("orderCount").asInt()==10+i
                        && level.path("price").decimalValue().compareTo(BigDecimal.valueOf(paise,2))==0,"L5 rank "+i);
            }
            expect(y.at("/source/wire/delivery/generation").equals(inputs.get(y.at("/source/eventId").asText())
                    .at("/payload/wireObservation/delivery/generation")),"Kite incarnation");
            expect(y.at("/clocks/source").asText().equals(index==0?"EXCHANGE_WIRE":"LAST_TRADED_FALLBACK"),
                    "Kite time source");
        } else if(index==4) {
            expect(b.at("/correctedCandle/volume").asLong()==49 && b.at("/correctedCandle/close").asInt()==103
                    && b.at("/originalCandle/volume").asLong()==45 && b.at("/originalCandle/close").asInt()==102
                    && b.path("correctionSequence").asInt()==1,"Kite correction");
        } else expect(b.path("close").asInt()==102 && b.path("isSynthetic").booleanValue()==(index==3),"Kite candle");
        String reason = index==1?"CLOCK_UNVERIFIED":index==3?"BAR_NOT_ELIGIBLE":"ACCEPTED";
        expect(reason.equals(y.at("/quality/reason").asText()),"Kite authority "+index+" "+y.path("quality"));
    }

    static void committed() throws Exception {
        var bars=new CandleBarDeserializer();
        var legacy=new MarketEventEnvelopeDeserializer(J,new NormalizedTickDeserializer(),bars,
                new CandleCorrectionDeserializer(bars),new KafkaTopicSubscriptionConfig(null));
        try(var c=new KafkaConsumer<String,String>(Map.of("bootstrap.servers",brokers,"enable.auto.commit","false",
                    "isolation.level","read_committed"),new StringDeserializer(),new StringDeserializer())) {
            var assignment=new ArrayList<TopicPartition>();
            for(String topic:INPUT) assignment.add(new TopicPartition(topic,0));
            assignment.add(new TopicPartition(OWN.journal(),0));
            assignment.add(new TopicPartition(OWN.rejected(),0));
            c.assign(assignment);
            c.seekToBeginning(assignment);
            var seen=new HashSet<String>();
            var observations=new HashSet<String>();
            long end=System.nanoTime()+Duration.ofSeconds(80).toNanos();
            while(System.nanoTime()<end) {
                for(var rec:c.poll(Duration.ofMillis(500))) {
                    var x=J.readTree(rec.value());
                    expect(!rec.topic().equals(OWN.rejected()),"rejected "+x);
                    if(rec.topic().equals(OWN.journal())) {
                        expect(rec.key().equals(x.at("/observation/source/eventId").textValue()) &&
                                observations.add(rec.key()),"not unique");
                        int index = new ArrayList<>(inputs.keySet()).indexOf(rec.key());
                        expect(index>=0,"unexpected journal id");
                        checkEntry(x,index);
                    } else {
                        String id=x.at("/metadata/eventId").asText();
                        int index=new ArrayList<>(inputs.keySet()).indexOf(id);
                        expect(seen.add(id)&&inputs.get(id).equals(x),"input mismatch");
                        var result=legacy.deserializeEnvelope(rec.value(),rec.topic(),rec.partition(),rec.offset(),rec.key(),null);
                        expect(result.valid() && result.event().metadata().publisherInstanceId().equals("fixture/kite/accepted-live-v1"),
                                "legacy "+index);
                        if(index==1) expect(result.event().tickPayload().timestampSource().name().equals("LAST_TRADED_FALLBACK"),
                                "legacy lost clock");
                    }
                }
                if(seen.equals(inputs.keySet()) && observations.equals(inputs.keySet())
                        && c.endOffsets(assignment).entrySet().stream().allMatch(e->e.getValue()==c.position(e.getKey()))) {
                    System.out.println("PROBE legacy 10, journal 10, 5 accepted, 3 missing clocks, 1 fallback, 1 synthetic");
                    return;
                }
            }
            throw new AssertionError("committed "+seen.size()+" "+observations.size());
        }
    }

    static void comparePositions(int count) throws Exception {
        var outstanding=new HashMap<String,String>();
        try(var c=new KafkaConsumer<String,String>(Map.of("bootstrap.servers",brokers,"enable.auto.commit","false",
                "isolation.level","read_committed"),new StringDeserializer(),new StringDeserializer())) {
            var parts=List.of(new TopicPartition(V1,0),new TopicPartition(V2,0),new TopicPartition(NOTICE,0));
            c.assign(parts);
            c.seekToBeginning(parts);
            var ends=c.endOffsets(parts);
            long until=System.nanoTime()+TimeUnit.SECONDS.toNanos(30);
            while (parts.stream().anyMatch(k->c.position(k)<ends.get(k))) {
                expect(System.nanoTime()<until,"position drain timeout");
                for(var row:c.poll(Duration.ofMillis(100))) {
                    var body=J.readTree(row.value());
                    var id=row.topic().equals(NOTICE)?body.get("id").asText():"dhan/"+body.get("delivery").asText();
                    expect(row.value().equals(raw.get(id)) && outstanding.put(row.topic()+"/"+row.offset(),id)==null,
                            "position identity");
                }
            }
        }
        expect(outstanding.size()==count,"committed evidence count");
        Map<String,Integer> hits=new HashMap<>();
        for(var row:db.queryForList("SELECT topic,partition_id,physical_offset,event_key FROM shadow_input_position")) {
            String id=(String)row.get("event_key");
            expect(row.get("partition_id").equals(0) && id.equals(outstanding.remove(row.get("topic")+"/"+row.get("physical_offset"))),
                    "committed evidence membership");
            hits.merge(id,1,Integer::sum);
        }
        expect(outstanding.isEmpty() && hits.keySet().equals(raw.keySet())
                && hits.values().stream().allMatch(v->v==count/raw.size()),"replay multiplicity");
    }

    static void sql(int count) throws Exception {

        for(int i=0;i<120 && child.isAlive();i++) {
            if(db.queryForObject("SELECT count(*) FROM shadow_input_position",Integer.class)>=count) break;
            Thread.sleep(500);
        }
        expect(child.isAlive(),"consumer failed");
        expect(db.queryForObject("SELECT count(*) FROM shadow_input_position",Integer.class)==count,"physical SQL positions");
        var keys=new HashSet<String>();
        var bookSides = new TreeMap<Integer,Integer>();
        for(var row:db.queryForList("SELECT event_key,wire,evidence::text FROM shadow_input_evidence")) {
            String id=(String)row.get("event_key");
            expect(keys.add(id)&&row.get("wire").equals(raw.get(id)),"retention "+id);
            var e=J.readTree((String)row.get("evidence"));
            if(!id.startsWith("dhan/")) {
                if ("REPLACE".equals(e.path("action").asText())) {
                    boolean fixed = e.get("kind").asText().equals("HISTORY");
                    expect(e.at("/bar/openInterest").asLong(-1)==(fixed?7:0)
                            && e.at("/bar/volume").asLong(-1)==(fixed?5015:45)
                            && e.at("/bar/close").decimalValue().compareTo(new BigDecimal(fixed?"105":"105.05"))==0
                            && !e.get("analyticsEligible").booleanValue(),"revision amount or authority");
                }
                continue;
            }
            if("CHAIN".equals(e.path("product").asText())) {
                JsonNode leg=e.path("vendor");
                boolean call="CE".equals(leg.path("right").textValue());
                if (leg.path("strike").intValue()==25050) {
                    expect(call && leg.path("oi").asLong(-1)==0 && !leg.hasNonNull("theta") && !leg.hasNonNull("iv"),"sparse");
                } else {
                    expect(leg.path("strike").intValue()==25000 && leg.path("oi").asLong(-1)==(call?0:101)
                            && leg.path("priorOi").asLong(-1)==(call?90:0)
                            && leg.path("volume").asLong()==(call?22:73)
                            && leg.path("priorVolume").asLong()==(call?17:82)
                            && leg.path("bidQuantity").intValue()==(call?9:6)
                            && leg.path("askQuantity").intValue()==(call?4:11),"vendor counts");
                    String[] expected=call ? new String[]{"13.125","0.53","0.011234567890123456789","-3.15","9.81","12.05","12.15"}
                            : new String[]{"15.375","-0.43","0.0185","-4.25","8.77","12.45","12.55"};
                    int i=0;
                    for (String f:List.of("iv","delta","gamma","theta","vega","bid","ask"))
                        expect(leg.get(f).decimalValue().compareTo(new BigDecimal(expected[i++]))==0,f);
                }
            } else if(e.path("product").asText().startsWith("DEPTH_")) {
                int n = Integer.parseInt(e.get("delivery").asText().split("/")[1]);
                var side=e.path("sides").get(0);
                int cap=side.get("requested").intValue();
                bookSides.merge(cap,1,Integer::sum);
                expect(side.path("side").asText().equals(n==2?"ASK":"BID") &&
                        side.path("levels").size()==(n==3?2:cap),"specialist integrity");
                int rank=0;
                for(var level:side.path("levels")) {
                    expect(level.get("price").intValue()==(n==2?501+rank:500-rank)
                            && level.get("units").longValue()==1+rank && level.path("orders").intValue()==7+rank,"rank");
                    rank++;
                }
            } else {
                int n=Integer.parseInt(e.path("delivery").asText().split(":")[3]);
                int[] ids={11,12,11,21,31,32,21,21,21,31,31,31,31};
                double[] px={25000,15,100.25,100.25,100.50,100.25,0,101.25,99,100,102,98,103};
                expect(e.path("securityId").asInt()==ids[n-1],"security "+n);
                if(n==7) expect(e.path("oi").asLong(-1)==0&&!e.hasNonNull("price"),"zero OI only");
                else {
                    expect(e.path("price").asDouble()==px[n-1],"price");
                    if(n>=3) {
                        expect(e.path("volume").asLong()==1000000 &&
                                e.path("oi").asLong(-1)==(n==3?0:n==9?5100000:5000000),"counters");
                        expect(e.at("/sides/0/levels/4/units").asLong()==(ids[n-1]==21?4294967295L:15),"wide");
                        expect(e.at("/sides/1/levels/4/units").asLong()==22,"ask");
                    }
                }
            }
        }
        comparePositions(count);
        expect(keys.equals(raw.keySet())&&bookSides.equals(Map.of(20,3,200,3)),"business identities");
        expect(db.queryForObject("SELECT count(*) FROM shadow_source_invalidations",Integer.class)==8,"invalidations");
        System.out.println("PROBE SQL " +count+" positions, 22 DHAN, 8 invalidations, 0 duplicate effects");
    }

    public static void main(String[] args) throws Exception {
        jar=Path.of(args[0]).toAbsolutePath();
        Path producer=Path.of(args[1]);
        witnesses=Path.of(args[2]);
        dir=Files.createDirectory(Path.of(args[3]).toAbsolutePath());
        url=args[4];
        expect(url.matches("jdbc:postgresql://127[.]0[.]0[.]1:[0-9]+/qfae_application_test"),"fixture DB only");
        String schema="app_"+UUID.randomUUID().toString().replace("-","");
        var admin=new JdbcTemplate(new DriverManagerDataSource(url,"postgres",""));
        admin.execute("CREATE SCHEMA "+schema);
        url+="?currentSchema="+schema+",public";
        db=new JdbcTemplate(new DriverManagerDataSource(url,"postgres",""));
        var broker=new EmbeddedKafkaKraftBroker(1,1)
                .brokerProperties(Map.of("transaction.state.log.replication.factor","1","transaction.state.log.min.isr","1",
                        "offsets.topic.replication.factor","1","group.initial.rebalance.delay.ms","0",
                        "log.cleaner.backoff.ms","3600000","auto.create.topics.enable","false"));
        try {
            broker.afterPropertiesSet();
            brokers=broker.getBrokersAsString();
            var registry=new org.springframework.kafka.config.KafkaListenerEndpointRegistry();
            var probe=new com.qfae.ingestion.config.KafkaListenerStartupCoordinator(registry,brokers);
            probe.startListenersWhenKafkaIsAvailable();
            expect(Boolean.TRUE.equals(probe.health().getDetails().get("brokerAvailable"))
                    && !Boolean.TRUE.equals(probe.health().getDetails().get("listenersRunning")),
                    "broker availability and listener readiness are separate");
            registry.stop();
            setup();
            boot(1);
            prepare(producer);
            sql(30);
            committed();
            stop();
            boot(2);
            try(var p=new KafkaProducer<String,String>(Map.of("bootstrap.servers",brokers,"acks","all"),
                    new StringSerializer(),new StringSerializer())) {
                for(var e:events) if(!INPUT.contains(e.topic())) p.send(e).get();
            }
            sql(60);
            committed();
            // Kill a worker around a committed batch. A further batch is sent while down.
            // Read the actual SQL checkpoint after death. No assumed failure coordinate.
            try(var p=new KafkaProducer<String,String>(Map.of("bootstrap.servers",brokers,"acks","all"),
                    new StringSerializer(),new StringSerializer())) {
                for(var e:events) if(!INPUT.contains(e.topic())) p.send(e);
                p.flush();
                stop();
                int durable=db.queryForObject("SELECT count(*) FROM shadow_input_position",Integer.class);
                expect(durable>=60 && durable<=90,"stopped SQL bound");
                for(var e:events) if(!INPUT.contains(e.topic())) p.send(e).get();
                System.out.println("PROBE stopped at "+durable+" SQL positions, pending "+(120-durable));
            }
            boot(3);
            sql(120);
            committed();
            System.out.println("PROBE application replay PASS");
        } finally {
            stop();
            broker.destroy();
            admin.execute("DROP SCHEMA "+schema+" CASCADE");
        }
    }
}
