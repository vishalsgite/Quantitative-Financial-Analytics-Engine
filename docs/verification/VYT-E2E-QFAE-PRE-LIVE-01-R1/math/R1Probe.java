package com.qfae.ingestion.shadow;
import java.util.*;
import java.nio.file.*;
import java.time.Instant;
import com.qfae.pricing.research.Distribution;
import com.qfae.volatility.realized.CandleAction;
import static com.qfae.volatility.implied.SmileCalibration.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.JSON;
import static java.math.BigDecimal.valueOf;
import static com.qfae.ingestion.shadow.PortfolioTest.END;
import com.fasterxml.jackson.databind.node.ObjectNode;

class R1Probe {
 static void emit(String label,Object... data) {
   try {System.out.println("row:"+JSON.writeValueAsString(List.of(label,Arrays.asList(data))));}
   catch(Exception e){throw new IllegalArgumentException(e);}
 }
 static HistoryAnalytics.Bucket bar(HistoryBatch j,int inst,int n,double price,Double prior){
   var r=j.references().entries().get(inst); long i=1000L*(1+inst)+n;
   var o=new HistoryAnalytics.Origin(id(i),id(3010),id(300),inst+1,91,HistoryBatch.Volume.INTERVAL,prior==null?null:id(i-1),null,"witness");
   var level=valueOf(price);
   return new HistoryAnalytics.Bucket(r.binding(),inst==0?null:END,"synthetic","ONE_MINUTE",T,T.plusSeconds(n*60),T.plusSeconds((n+1)*60),
        1,1,id(i+100000),List.of(id(i+200000)),null,level,level,level,level,inst==0?null:5L,null,inst==0?null:100L,
        prior==null?null:valueOf(prior),null,"synthetic",o);
 }
 static List<HistoryAnalytics.Bucket> grid(HistoryBatch j,int instrument,double[] v){
    var b=new ArrayList<HistoryAnalytics.Bucket>();Double prev=null;
    for(int i=0;i<v.length;i++){
      if(!Double.isFinite(v[i])) {prev=null; continue;}
      b.add(bar(j,instrument,i,v[i],prev)); prev=v[i];
    }
    return b;
 }
 static HistoryBatch capture;
 static HistoryBatch job(int[] cuts, int[] watch, Reaction.Release... events) {
   if(capture==null) {
      var example=example(4,1,1,0,null,0);
      var fixture=ResearchTest.job(0,null).research();
      capture=change(example,x->{
          nodeAt(x,"/policy").put("pricingFrame","ONE_MINUTE");
          var r=JSON.<ObjectNode>valueToTree(fixture);
          r.putArray("stress"); r.putArray("families").add("ANALYTIC"); r.putArray("expectations");r.remove("validation");
          x.set("research",r);
      });
   }
   return change(capture,x->{
        var r=nodeAt(x,"/research");
        var c=r.putArray("cuts");for(int n:cuts)c.add(T.plusSeconds((n+1)*60).toString());
        var m=r.putArray("monitor");for(int n:watch)m.add(id(n).toString());
        r.set("releases",JSON.valueToTree(events));
   });
 }
 static List<ResearchStudy.Cut> markets(HistoryBatch j,List<HistoryAnalytics.Bucket> bars){
   return ResearchStudy.replay(j,bars,List.of(),null,null,null).cuts();
 }

  static Slice term(double years,double w){
    var model=new Joint(-.25,1).slice(w);
    var rows=new ArrayList<Node>();
    for(int n=-7;n<=7;n++){double m=n*.025;rows.add(new Node(100*Math.exp(m),m,model.at(m),null,null,null,"synthetic"));}
    return new Slice(Instant.EPOCH.plusSeconds((long)(years*31536000)),years,100,1,"synthetic",rows,0);
  }
  static void inspect(String name,java.util.function.Supplier<Object> run){
    try {emit(name,run.get());}
    catch(NullPointerException|IllegalArgumentException e){emit(name,e.getClass().getSimpleName(),e.getMessage());}
  }
  public static void main(String[] args)throws Exception{
    var p=new Extremes.Policy(128,16,5,128,.05,.01,.015,8,0,100,7,.02,.5);
    var first=new double[128];for(int i=0;i<42;i++)first[2*i]=.03;
    var second=new double[256];for(int i=0;i<12;i++)second[3*i+1]=.003;
    emit("R1",Extremes.measure(first,p).upside());
    emit("Q12",Extremes.measure(second,ResearchTest.EVENTS).upside());
    var prices=new double[256];Arrays.fill(prices,1000);
    for(int i=0;i<28;i++)prices[3*i+1]=1002.55;
    double h=(com.qfae.volatility.realized.LogReturnCalculator.logRatio(1002.55,1000)+.002)/2;
    var j=change(job(new int[]{255},new int[]{0}),o->nodeAt(o,"/research/extremes").put("higher",h));
    var v=markets(j,grid(j,0,prices)).getFirst().market().tracks().getFirst().tests();
    emit("PATH",v.upside(),v.downside());
    var a=term(.25,.01);var b=term(.75,.03);
    var missing=new Slice(null,b.years(),b.forward(),b.discount(),b.basis(),b.nodes(),0);
    var dp=new Distribution.Policy(128,64,1e-12,.5,.0001);
    inspect("valid",()->calibrate(List.of(a,b),AdvancedTest.FIT,null).status());
    inspect("missingLast",()->calibrate(List.of(a,missing),AdvancedTest.FIT,null).status());
    inspect("missingFirst",()->calibrate(List.of(new Slice(null,a.years(),a.forward(),a.discount(),a.basis(),a.nodes(),0),b),AdvancedTest.FIT,null).status());
    inspect("raw",()->raw(missing,AdvancedTest.FIT,null,false).status());
    inspect("law",()->Distribution.law(missing,new Joint(-.25,1).slice(.03),.05,dp).status());
    inspect("local",()->Distribution.local(a,new Joint(-.25,1).slice(.01),missing,new Joint(-.25,1).slice(.03),dp).status());
    emit("candle",CandleAction.of(100,105,98,102,null),CandleAction.of(100,100,100,100,null));
  }
}
