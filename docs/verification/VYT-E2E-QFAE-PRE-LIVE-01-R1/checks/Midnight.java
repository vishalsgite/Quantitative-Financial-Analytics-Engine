package com.qfae.ingestion.shadow;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.Probe.emit;
import java.nio.file.*;
import java.time.*;
import java.math.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.*;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.transaction.support.TransactionTemplate;
import static com.qfae.ingestion.shadow.ExchangeStudy.Venue.*;
import static com.qfae.ingestion.shadow.ExchangeStudy.Kind.*;
import static com.qfae.ingestion.shadow.ExchangeStudy.Method.*;
import static com.qfae.ingestion.shadow.Settlement.Purpose.*;

/** Isolated CLI rehearsal. No broker API. Exclusive generated PostgreSQL namespace, fresh KRaft. */
class Midnight {
 static final String prefix="qfae.private.history.case836", req=prefix+".request", out=prefix+".result";
 static final String url="jdbc:postgresql://127.0.0.1:57282/qfae_chain_test";
 static final Limits limits=new Limits(id(0),HistoryBatch.View.SYNTHETIC_REPLAY,8_000_000,10000,64,10);
 static Path root;
 record Item(String name,UUID series,String digest,Instant known,String predecessor){}
 static final List<Item> items=new ArrayList<>();
 static Item add(String name,HistoryBatch j) throws Exception{
   var unique=change(j,x->x.put("series",id(9000+items.size()).toString()));
   return write(name,unique);
 }
 static Item write(String name,HistoryBatch j)throws Exception{
   byte[] raw=bytes(j);String hash=digest(raw);
   var item=new Item(name,j.series(),hash,j.knowledge(),j.predecessor());
   Files.write(root.resolve(hash+".json"),raw);items.add(item);return item;
 }
 static Path supplied;
 static void fixtures()throws Exception{
   for(var name:List.of("PUBLISHED","CORRECTED")) {
     byte[] b=Files.readAllBytes(supplied.resolve("job-"+name+".json"));
     var item=write(name,parse(b,HistoryBatch.class));
     assert item.digest.equals(digest(b));
   }
   assert items.get(1).predecessor.equals(items.get(0).digest);
   add("OPEN",example(7,3,1,0,null,0));
 }
 static void check(Item i,byte[] payload)throws Exception{
   var raw=Files.readAllBytes(root.resolve(i.digest+".json"));
   var j=parse(raw,HistoryBatch.class);
   var r=JSON.readTree(payload).path("reconstruction");
   if(!i.name.equals("OPEN")) {
      assert Arrays.equals(Files.readAllBytes(supplied.resolve(i.name+"-close.full")),payload);
      var position=r.at("/portfolio/results/0");
      assert position.path("status").asText().equals("SETTLED");
      assert position.at("/ledger/realized").decimalValue().intValueExact()==(i.name.equals("PUBLISHED")?650:715);
      emit("SETTLEMENT",i.name,position.at("/ledger/realized"));
   }
   var start=PortfolioTest.END.minusSeconds(300).plusSeconds(i.name.equals("OPEN")?3*86400L:0);
   var active=new HashSet<String>();int first=0;
   for(var b:r.path("bars")){
       if(!b.path("frame").asText().equals("ONE_MINUTE")||!Instant.parse(b.path("session").asText()).equals(start))continue;
       assert b.get("reason").isNull() && active.add(b.get("id").asText());
       if(Instant.parse(b.path("start").asText()).equals(start)){
           first++;
           if(i.name.equals("OPEN"))assert b.get("previousClose").isNull() && b.get("oiChange").isNull();
       }
   }
   assert first==j.references().entries().size() && active.size()==first*5;
   emit("BARS",i.name,first,active.size());
 }
 public static void main(String[] args)throws Exception{
   if(!Midnight.class.desiredAssertionStatus())throw new IllegalStateException("enable assertions");
   root=Files.createDirectory(Path.of(args[0])).toAbsolutePath();
   var jar=Path.of(args[1]).toAbsolutePath();
   supplied=Path.of(args[2]);fixtures();
   for(var item:items)emit("PLANNED",item);
   if(args.length==3&&args[2].equals("dry")){
     int faults=0;
     for(var item:items)try{
       var j=parse(Files.readAllBytes(root.resolve(item.digest+".json")),HistoryBatch.class);
       j.validate(id(0),10000);
       var r=j.withdraw()?null:replay(j);
       var p=bytes(new HistoryWorker.Result("private-history-v1",item.digest,item.series,j.view(),j.revisionId(),j.cause(),j.predecessor(),j.market(),j.knowledge(),j.withdraw()?"WITHDRAWN":"PREVIEW",r,null));
       assert p.length<=limits.maxBytes():item.name;
       check(item,p);
       emit("DRY",item.name,p.length);
     }catch(Throwable e){emit("DRY_ERROR",item.name,e.toString());e.printStackTrace();faults++;}
     assert faults==0;return;
   }
   var broker=new EmbeddedKafkaKraftBroker(1,1,req,out).brokerProperties(Map.of(
       "transaction.state.log.replication.factor","1","transaction.state.log.min.isr","1",
       "offsets.topic.replication.factor","1","message.max.bytes","8001024","replica.fetch.max.bytes","8001024","group.initial.rebalance.delay.ms","0"));
   var db=new SingleConnectionDataSource(url,"postgres","",true);
   try {
      var sql=new JdbcTemplate(db);
      String schema="paths836_"+UUID.randomUUID().toString().replace("-","");
      sql.execute("create schema "+schema);sql.execute("set search_path to "+schema);
      try(var in=HistoryWorker.class.getResourceAsStream("/db/migration/V28__private_history.sql")){
        sql.execute(new String(Objects.requireNonNull(in).readAllBytes(),java.nio.charset.StandardCharsets.UTF_8));
      }
      try(var in=HistoryWorker.class.getResourceAsStream("/db/migration/V31__history_superseded_captures.sql")){
        sql.execute(new String(Objects.requireNonNull(in).readAllBytes(),java.nio.charset.StandardCharsets.UTF_8));
      }
      var local=new HistoryWorker(sql,new TransactionTemplate(new DataSourceTransactionManager(db)),root,limits);
      ShadowFoundationTest.startIsolatedBroker(broker);
      var servers=broker.getBrokersAsString();
      var config=root.resolve("settings.json");
      try(var producer=new KafkaProducer<>(Map.of("bootstrap.servers",servers,"acks","all"),new StringSerializer(),new StringSerializer())){
         for(int round=0;round<3;round++){
            var send=new ArrayList<Item>();
            if(round==0){send.add(items.get(0));send.addAll(items.subList(3,items.size()));}
            if(round==1){send.add(items.get(0));send.add(items.get(1));send.addAll(items.subList(3,items.size()));}
            if(round==2){send.add(items.get(1));send.add(items.get(2));send.add(items.get(2));}
            long offer=System.nanoTime();for(var i:send)producer.send(new ProducerRecord<>(req,i.series.toString(),i.digest)).get();
            Files.write(config,bytes(new HistoryApplication.Settings(servers,prefix,root,limits,110000,send.size())));
            var child=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
              "-Xmx480m","-XX:ActiveProcessorCount=2","-jar",jar.toString(),"--private-history="+config);
            child.environment().put("QFAE_HISTORY_JDBC_URL",url+"?currentSchema="+schema);
            child.environment().put("QFAE_HISTORY_USER","postgres");child.environment().put("QFAE_HISTORY_PASSWORD","");
            child.redirectErrorStream(true).redirectOutput(root.resolve("process"+round+".log").toFile());
            var start=System.nanoTime();var p=child.start();if(!p.waitFor(155,TimeUnit.SECONDS)){
              p.destroyForcibly();throw new IllegalStateException("candidate timeout");
            }
            emit("COLD",round,send.size(),p.exitValue(),(System.nanoTime()-start)/1e6,sql.queryForList("select disposition,count(*) n from history_attempt group by disposition"));
            assert p.exitValue()==0;
            long took=System.nanoTime()-offer;
            for(var i:send)assert local.asOf(i.series,i.known).isPresent();
            emit("DRAIN",round,took/1e6,local.outstanding(req));
            assert !local.outstanding(req) && took<TimeUnit.SECONDS.toNanos(58);
         }
      }
      var tp=new TopicPartition(out,0);
      var keys=new HashSet<String>();
      try(var reader=new KafkaConsumer<>(Map.of("bootstrap.servers",servers,"enable.auto.commit",false,
          "isolation.level","read_committed","max.partition.fetch.bytes",8001024,"fetch.max.bytes",8001024),new StringDeserializer(),new ByteArrayDeserializer())){
         reader.assign(List.of(tp));reader.seekToBeginning(List.of(tp));long end=reader.endOffsets(List.of(tp)).get(tp);
         long until=System.nanoTime()+TimeUnit.SECONDS.toNanos(150);
         while(reader.position(tp)<end&&System.nanoTime()<until)for(var rec:reader.poll(Duration.ofSeconds(2))){
             var i=items.stream().filter(x->x.digest.equals(rec.key())).findFirst().orElseThrow();
             var payload=sql.queryForObject("select payload from history_projection where digest=?",byte[].class,rec.key());
             var earlier=local.asOf(i.series,i.known).orElseThrow();
             emit("PAIR",i.name,i.digest,rec.offset(),digest(rec.value()),digest(payload),digest(earlier),payload.length);
             assert keys.add(rec.key())&&Arrays.equals(payload,rec.value())&&Arrays.equals(earlier,payload);
             check(i,payload);
         }
      }
      var count=sql.queryForObject("select count(*) from history_result",Long.class);
      long attempts=sql.queryForObject("select count(*) from history_attempt where disposition='COMPLETE'",Long.class);
      emit("FINAL",items.size(),keys.size(),count,attempts,local.outstanding(req));
      assert keys.size()==items.size()&&count==items.size()&&attempts==items.size()*2L&&!local.outstanding(req);
   } finally { db.destroy();broker.destroy(); }
 }
}
