package com.qfae.ingestion.shadow;
import java.util.*;
import static com.qfae.volatility.implied.SmileCalibration.*;
public class TwinLocal {
 public static void main(String...a){
   var s=AdvancedTest.surface(-.25,1,.20).getFirst();var ns=new ArrayList<>(s.nodes());var o=ns.get(3);
   var t=new Node(o.strike(),Math.nextUp(o.k()),o.w(),o.bidW(),o.askW(),o.projected(),"sameStrike");
   ns.add(4,t);
   var mod=new Slice(s.expiry(),s.years(),s.forward(),s.discount(),s.basis(),ns,0);
   var g=AdvancedTest.surface(-.25,1,.20);var prev=calibrate(g,AdvancedTest.FIT,null);var loc=com.qfae.pricing.research.Distribution.local(mod,prev.curves().getFirst().ssvi().parameters(),g.get(1),prev.curves().get(1).ssvi().parameters(),new com.qfae.pricing.research.Distribution.Policy(16,8,1e-12,.5,.1));System.out.println(loc.status());System.out.println(o.strike()+" "+t.strike()+" "+o.k()+" "+t.k()+" "+raw(mod,AdvancedTest.FIT,null,false).status());
 }
}
