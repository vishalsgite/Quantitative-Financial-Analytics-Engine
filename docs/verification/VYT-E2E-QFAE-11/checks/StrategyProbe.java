package com.qfae.ingestion.shadow;

import java.math.*;
import java.time.*;
import java.util.*;
import java.nio.file.Files;
import static java.math.BigDecimal.*;
import static com.qfae.ingestion.shadow.Portfolio.*;
import static com.qfae.ingestion.shadow.PortfolioTest.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.GreekProbe.bench;

/** Exports original synthetic inputs, outputs and bounded matched timing partitions. */
public class StrategyProbe {
    static int[] instruments(Template template) {
        return switch(template) {
            case CALL -> new int[]{8};
            case PUT -> new int[]{9};
            case FUTURE -> new int[]{1};
            case BULL_CALL,CALL_RATIO -> new int[]{6,10};
            case BEAR_PUT,PUT_RATIO -> new int[]{7,11};
            case STRADDLE,STRAP,STRIP,SYNTHETIC_FORWARD -> new int[]{8,9};
            case GUTS -> new int[]{6,11};
            case STRANGLE,RISK_REVERSAL -> new int[]{7,10};
            case CALL_BUTTERFLY -> new int[]{4,8,10};
            case PUT_BUTTERFLY -> new int[]{7,9,11};
            case IRON_BUTTERFLY -> new int[]{7,9,8,10};
            case CALL_CONDOR -> new int[]{4,6,10,12};
            case PUT_CONDOR -> new int[]{5,7,11,13};
            case IRON_CONDOR -> new int[]{5,7,10,12};
            case CALL_CALENDAR -> new int[]{8,23};
            case PUT_CALENDAR -> new int[]{9,24};
            case CALL_DIAGONAL -> new int[]{8,25};
            case PUT_DIAGONAL -> new int[]{9,22};
            case DOUBLE_CALENDAR -> new int[]{7,22,10,25};
            case DOUBLE_DIAGONAL -> new int[]{7,20,10,27};
            case SYNTHETIC_CALL,PROTECTIVE_PUT -> new int[]{1,9};
            case SYNTHETIC_PUT,PROTECTIVE_CALL -> new int[]{1,8};
            case CONVERSION -> new int[]{1,9,8};
            case COLLAR -> new int[]{1,7,10};
            case BOX -> new int[]{6,7,10,11};
            case CUSTOM -> new int[]{1,3,4,5,8,11};
        };
    }
    static List<Leg> legs(HistoryBatch j,List<Order> orders) {
        return orders.stream().map(o->{
            var e=j.references().entries().stream().filter(v->v.binding().canonicalId().equals(o.instrument())).findFirst().orElseThrow();
            return new Leg(o,e.binding(),e.expiresAt(),o.units());
        }).toList();
    }
    static Object sample(HistoryBatch j,Template template,List<Order> orders) {
        var rows=legs(j,orders);
        template.validate(rows);
        var a=Payoff.compute(rows,valueOf(25005),ZERO,null,T);
        return Map.of("type",template,"legs",rows,"result",a);
    }
    static PortfolioStudy.Report evaluate(HistoryBatch j,HistoryAnalytics.Reconstruction r) {
        return PortfolioStudy.replay(j,r.bars(),r.chains(),r.liquidity(),r.volatility(),r.exchange());
    }
    static HistoryBatch workload(HistoryBatch j,int n,int copies,int grid) {
        var orders=new ArrayList<Order>();
        for(int i=0;i<n;i++) orders.add(order(i,i%14+2,(i%2==0?1:-1),110));
        var defs=new ArrayList<Definition>();
        for(int i=0;i<copies;i++) defs.add(new Definition("custom"+i,"v1",T,Template.CUSTOM,orders,ZERO,ZERO));
        var paths=new ArrayList<PortfolioScenarios.Path>();
        for(int i=-grid;i<=grid;i++) for(int k=-grid;k<=grid;k++)
            paths.add(path("path"+i+"_"+k,60,i*5,k*.01,GammaProfile.Motion.FIXED_IV,Map.of()));
        var req=request(0);
        return attach(j,new PortfolioStudy.Request("bench",List.of(C),defs,paths,List.of(),req.books(),req.costs(),
                Map.of(),16,valueOf(.07),2000,1000,.01,LIMITS));
    }
    public static void main(String[] args) throws Exception {
        var directory=java.nio.file.Path.of(args[0]);
        var j=StudyTest.job(0,null);
        var cases=new ArrayList<Object>();
        for(var t:Template.values()) if(t!=Template.CUSTOM) {
            var inputs=new ArrayList<Order>();
            int i=0;
            for(int number:instruments(t)) inputs.add(order(i++,number,1,number==1?25000:60+number));
            for(int sign:new int[]{-1,1}) cases.add(sample(j,t,Portfolio.expand(t,inputs,65L*sign)));
        }
        var random=new Random(97098);
        for(int i=0;i<250;i++) {
            var orders=new ArrayList<Order>();
            int n=random.nextInt(12)+1;
            for(int k=0;k<n;k++) {
                int num=1+random.nextInt(15);
                long size=(random.nextBoolean()?1:-1)*(1+random.nextInt(9));
                orders.add(order(k,num,size,num==1?25000:random.nextInt(20000)/100.));
            }
            cases.add(sample(j,Template.CUSTOM,orders));
        }
        var tails=new ArrayList<Object>();
        for(int n:new int[]{1,2,3,7,10,25,50,99,100,125,200,500,1000,10007}) {
            var x=new double[n];
            for(int i=0;i<n;i++) x[i]=i-n/3;
            for(int i=1;i<500;i++) {
                var p=BigDecimal.valueOf(i,3);
                tails.add(List.of(n,p,SampleStats.loss(x,p)));
            }
            for(String s:List.of(".0699999999999999999",".0700000000000000001","1e-80"))
                tails.add(List.of(n,new BigDecimal(s),SampleStats.loss(x,new BigDecimal(s))));
        }
        var ref=HistoryTest.replay(j);
        var combined=PortfolioTest.job(0,null);
        var normal=evaluate(combined,ref);
        var fixed=HistoryTest.replay(change(combined,x->nodeAt(x,"/policy").put("model","BLACK_76")));
        var batch=new TreeMap<String,Object>();
        batch.put("catalogue",cases);
        batch.put("tails",tails);
        batch.put("normal",normal); batch.put("fixed",fixed.portfolio());
        batch.put("bsm",ref.chains()); batch.put("b76",fixed.chains());
        var r=new ArrayList<Object>();
        for(var bar:ref.bars()) if(bar.frame().equals("ONE_MINUTE") && bar.usable())
            r.add(List.of(bar.id(),bar.close()));
        batch.put("marks",r);
        Files.write(directory.resolve("strategy.json"),bytes(batch));
        for(int n:new int[]{1,2,4,6,24}) {
            var input=workload(j,n,1,0);
            bench("legs"+n,2,()->evaluate(input,ref));
        }
        var grid=workload(j,4,1,3);
        bench("grid7x7",1,()->evaluate(grid,ref));
        bench("portfolio15",1,()->evaluate(combined,ref));
        var shared=workload(j,4,4,1);
        var single=workload(j,4,1,1);
        bench("shared4",1,()->evaluate(shared,ref));
        bench("separate4",1,()->{
            for(int i=0;i<3;i++) GreekProbe.sink=evaluate(single,ref);
            return evaluate(single,ref);
        });
        System.out.println("shared="+evaluate(shared,ref).repricings()+" single="+evaluate(single,ref).repricings()+
                " portfolio="+bytes(normal).length+" fits="+normal.repricings()+" models="+normal.sharedMarks());
    }
}
