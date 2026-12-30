package com.qfae.ingestion.shadow;
import java.util.*;
import static com.qfae.ingestion.shadow.R1Probe.emit;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.HistoryWorker.JSON;
import static com.qfae.ingestion.shadow.ExchangeTest.AT;
import static com.qfae.ingestion.shadow.ExchangeTest.SOURCE;
import static java.math.BigDecimal.valueOf;
import static java.lang.Math.*;
import com.qfae.pricing.blackscholes.Sensitivities.Risk;

class Supplement {
 static void lot(){
   var base=ExposureTest.job(0,null);
   var x=replay(base);
   var changeAt=T.plusSeconds(60);
   var j=change(base,tree->{
     var terms=nodeAt(tree,"/policy/units/0").deepCopy().put("specVersion","new-lot").put("reference","new-size").put("effectiveFrom",changeAt.toString());
     ((com.fasterxml.jackson.databind.node.ArrayNode)tree.at("/policy/units")).add(terms);
     nodeAt(tree,"/exposure").putArray("universe").add(id(8).toString());
     var book=nodeAt(tree,"/references/entries/8");
     var newer=book.deepCopy().put("effectiveFrom",changeAt.toString());
     book.put("effectiveTo",changeAt.toString());
     nodeAt(newer,"/binding").put("specVersion","new-lot").put("lotSize",75);
     ((com.fasterxml.jackson.databind.node.ArrayNode)tree.at("/references/entries")).add(newer);
   });
   var bars=x.bars().stream().map(b->{
      if(!b.contract().canonicalId().equals(id(8)))return b;
      var c=b.end().isAfter(changeAt)?j.references().entries().getLast().binding():b.contract();
      return new HistoryAnalytics.Bucket(c,b.expiry(),b.source(),b.frame(),b.session(),b.start(),b.end(),b.expected(),b.present(),b.id(),b.records(),b.reason(),b.open(),b.high(),b.low(),b.close(),b.volume(),b.counter(),10000L,b.previousClose(),null,b.volumeStatus(),b.origin());
   }).toList();
   var z=ExposureHistory.replay(j,bars,x.chains().stream().filter(ch->!ch.end().isAfter(changeAt.plusSeconds(60))).toList(),x.volatility(),x.liquidity());
   for(var c:z.cuts()){
     var p=c.positions().getFirst();
     var leg=x.chains().stream().flatMap(v->v.options().stream()).filter(v->v.bar().equals(p.bar())).findFirst().orElseThrow();
     var signed=new TreeMap<String,Double>();
     for(var scenario:c.scenarios()) signed.put(scenario.assumption(),scenario.signed().get(Risk.GAMMA));
     emit("migration",c.at(),c.status(),p.instrument(),p.proof(),p.rawOi(),p.lot(),p.units(),c.migration().status(),
             c.migration().gammaDrivers(),p.attribution(),leg.input(),leg.iv().impliedVolatility(),
             p.oiTimesGreek().get(Risk.GAMMA),signed);
   }
 }

 static CanonicalObservation vix(int n,double price){
    var src=AdvancedTest.vix(n);
    return new CanonicalObservation(1,src.id(),src.source(),src.instrument(),src.clocks(),src.quality(),new Quote(valueOf(price),null,null,null,null,null,null,null,null,null));
 }

 static CanonicalObservation stale(){
    var old=vix(0,18.5);
    var t=AT.minusSeconds(4);
    var w=new Wire("KITE_V3",id(901),0,new Delivery("KITE",id(902),0,0,0),32,2,null,null,null,null,null,t.getEpochSecond(),null,null);
    var src=new Source("synthetic",0,0,"test",id(4000),"tick",1,old.instrument().providerToken(),"offline",null,null,w);
    return new CanonicalObservation(1,old.id(),src,old.instrument(),new Clocks(t,t,null,t,t,t,t,t,t,t,TimestampSource.EXCHANGE_WIRE),old.quality(),old.body());
 }

 static void divergence() {
   var base=ExchangeTest.job(0,null);
   for(int n=0;n<2;n++){
     var rows=new ArrayList<IndiaVix.Pair>();
     var m=base.exchange().frames().getFirst().options().months().get(n);
     double dt=n==0?9./365:37./365;
     double integral=.5*(dt*.182*.182+pow(25010./25000-1,2));
     double scale=0;
     for(double k=24200;k<=25800;k+=100)scale+=100/k/k*exp(m.rate()*dt);
     var quote=ExchangeTest.quote(AT,integral/scale);
     for(int k=24200;k<=25800;k+=100)rows.add(new IndiaVix.Pair(valueOf(k),quote,quote));
     int pos=n;
     base=change(base,x->nodeAt(x,SOURCE+"/options/months/"+pos)
            .put("listed",rows.size()).set("strikes",JSON.valueToTree(rows)));
     emit("leg",dt,m.rate(),quote.bid(),quote.ask());
   }
   for(boolean fresh:List.of(true,false)){
     var j=change(base,x->nodeAt(x,"/advanced").putArray("vix")
            .add(JSON.valueToTree(fresh?vix(0,18.5):stale())));
     var r=replay(j).exchange().cuts().getFirst().vix().result();
     emit("context",fresh,r.rawPoints(),r.observedContext(),r.minusContext(),
          r.front().used(),r.back().used(),r.front().variance(),r.back().variance());
   }
 }
 static void commonSupport() throws ReflectiveOperationException {
   var run=replay(ResearchTest.job(0,null)).research().cuts().getFirst();
   var modelScores=ResearchStudy.class.getDeclaredMethod("scores",List.class);
   modelScores.setAccessible(true);
   for(var order:List.of(List.of("A","B"), List.of("B","A"))){
      var rows=new ArrayList<ResearchStudy.Row>();
      for(var o:run.observations()){
         int n=rows.size();
         var tests=new ArrayList<ResearchStudy.Comparison>();
         for(String family: order){
            if(family.equals("A") && n>=10) {
               tests.add(new ResearchStudy.Comparison(family,"NO_SUPPORT",null,null,null,null,null,null,null,null,0,null));
               continue;
            }
            double dx=family.equals("A")?.04:n<10?.01:.5;
            tests.add(new ResearchStudy.Comparison(family,"MODEL_CONTROL",o.close()+dx,dx,dx/o.tick(),
                    null,null,dx/.2,abs(dx)<=.1,.01,1,null));
         }
         rows.add(new ResearchStudy.Row(o.bar(),o.instrument(),o.coordinate(),o.expiry(),o.input(),o.close(),
             o.tick(),o.iv(),o.close()-.1,o.close()+.1,"synthetic",o.group(),tests));
      }
      var shared=rows.stream().filter(o->o.estimates().stream().allMatch(v->v.price()!=null)).toList();
      var rest=rows.stream().filter(o->!shared.contains(o)).toList();
      emit("score",order,run.at(),shared.stream().map(o->o.instrument()).toList(),
         rest.stream().map(o->o.instrument()).toList(),modelScores.invoke(null,rows),
         modelScores.invoke(null,shared),modelScores.invoke(null,rest));
   }
 }
 static void rareBootstrap() {
    var values=new double[128];
    for(int i=0;i<8;i++) values[2*i]=i==0?.016:.03;
    // Diagnostic policy with a permissive shape-distance tolerance isolates the coverage gate.
    var policy=new Extremes.Policy(128,16,5,128,.05,.01,.015,8,0,100,7,.02,100);
    int tied=0;
    var rng=new Random(policy.seed());
    for(int i=0;i<policy.bootstrap();i++) {
       int small=0;
       for(int j=0;j<8;j++) if(rng.nextInt(8)==0) small++;
       if(small==8 || small==0) tied++;
    }
    emit("bootstrap",tied,Extremes.tail(values,1,policy));
 }
 static void history() {
   var base=ResearchTest.job(0,null);
   for(var remove:List.of("expiresAt","expiry")){
      var job=change(base,x->nodeAt(x,"/references/entries/8"+(remove.equals("expiry")?"/binding":"")).remove(remove));
      try { replay(job); throw new AssertionError(remove); }
      catch(IllegalArgumentException e) { emit("capture",remove,e.getMessage()); }
   }
 }
 static void action() {
    var job=change(StudyTest.enable(batch()),x->{
       var req=nodeAt(x,"/analytics").put("cadence",1);
       req.putArray("families").add("TECHNICAL");
       req.putArray("instruments").add(id(0).toString());
       req.putArray("frames").add("ONE_MINUTE"); req.putArray("pairs");
       for(int i=1;i<3;i++) for(String p:List.of("response/page/items/"+i,"proofs/"+i+"/archive","proofs/"+i+"/decision/eligibleCandle"))
           nodeAt(x,PAGE+p).put("open",100).put("high",i==1?105:100).put("low",i==1?98:100).put("close",i==1?102:100);
    });
    var original=replay(job).analytics();
    for(String name:List.of("original","reverse","revision","withdrawal")){
       var changed=change(job,x->{
          if(name.equals("reverse")) {
              var all=x.withArray("slices");
              for(int i=1;i<all.size();i++)all.insert(0,all.remove(i));
          }
          if(name.equals("revision")) for(String loc:List.of("response/page/items/1","proofs/1/archive","proofs/1/decision/eligibleCandle"))
              nodeAt(x,PAGE+loc).put("close",100);
          if(name.equals("withdrawal")) nodeAt(x,PAGE+"proofs/0/decision").remove("eligibleCandle");
       });
       var report=replay(changed);
       var target=report.analytics().intervals().get(1);
       var flat=report.analytics().intervals().get(2);
       var bar=report.bars().stream().filter(b->b.id().equals(target.bar())).findFirst().orElseThrow();
       emit("candle",name,original.equals(report.analytics()),bar.start(),bar.end(),bar.id(),target.technical().samples(),
             target.technical().action().closeLocation(),flat.technical().action().closeLocation(),
             flat.technical().action().change());
    }
 }
 public static void main(String[] args) throws ReflectiveOperationException {
   action();
   rareBootstrap();
   history();
   lot();
   divergence();
   commonSupport();
 }
}
