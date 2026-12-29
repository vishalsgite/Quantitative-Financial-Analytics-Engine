package com.qfae.ingestion.shadow;

import java.io.*;
import java.nio.file.*;
import java.util.*;
import com.qfae.pricing.blackscholes.BlackScholesFormula.Input;
import com.qfae.pricing.research.*;
import com.qfae.volatility.implied.SmileCalibration.Raw;
import static java.lang.Math.*;
import static com.qfae.pricing.model.PricingModelType.*;
import static com.qfae.pricing.research.Models.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.ModelTest.*;
import static com.qfae.ingestion.shadow.ResearchTest.LAW;

/** All observed market data in this probe is generated from a controlled source. */
public class ModelProbe {
    static final Budget fine=new Budget(1024,2048,400,2e-7,1200,1e-14);
    static final Map<String,Object> results=new TreeMap<>();
    static void prices() {
        var grid=new ArrayList<Object>();
        for(var type:List.of(BLACK_76,BLACK_SCHOLES_MERTON)) for(int days:new int[]{30,180,365,730})
            for(double strike:new double[]{68,85,99.9999999,100,105,119,148}) for(boolean call:new boolean[]{true,false}) {
                var i=new Input(type,call,100,strike,days/365.,days==180?-.015:.05,type==BLACK_76?0:.02);
                var prices=new TreeMap<String,Object>();
                for(var model:Family.values()) if(!ResearchStudy.stochastic(model))
                    prices.put(model.name(),evaluate(model,i,LAW,fine));
                grid.add(List.of(i,prices));
            }
        results.put("prices",grid);
        var trees=new ArrayList<Object>();
        for(int n:new int[]{8,16,31,32,63,64,127,128,255,256,511,512,1023,1024,2048,4096})
            trees.add(List.of(n,tree(ATM,.2,n)));
        results.put("trees",trees);
        var checks=new ArrayList<Object>();
        for(var model:List.of(Family.ANALYTIC,Family.HESTON,Family.MERTON))
            for(var input:List.of(ATM,FIXED))
                for(double h:new double[]{.004,.002,.001,.0005})
                    checks.add(List.of(input,model,GeneratorCheck.test(input,model,LAW,B,h,256)));
        results.put("checks",checks);
        var jumps=new ArrayList<Object>();
        for(double intensity:new double[]{0,.2,2.4,40,400}) for(double mean:new double[]{-.15,.08})
            jumps.add(List.of(intensity,mean,evaluate(Family.MERTON,ATM,
                    new Parameters(.2,null,new Jump(intensity,mean,.12),null,null),fine)));
        results.put("jumps",jumps);
        var sabr=new ArrayList<Object>();
        for(double beta:new double[]{0,.4,.7,1}) for(double nu:new double[]{.0001,.6})
            for(double rho:new double[]{-.96,.52}) for(double strike:new double[]{80,99.999999999,100,100.000000001,130}) {
                var s=new Sabr(.2*pow(100,1-beta),beta,rho,nu,.5,1);
                sabr.add(List.of(strike,s,smile(100,strike,.5,s)));
            }
        results.put("sabr",sabr);
        var corners=new ArrayList<Object>();
        for(double v:new double[]{.000001,.04}) for(double rho:new double[]{-.96,.93})
            for(double xi:new double[]{1e-6,.25,.6}) {
                var p=new Parameters(.2,new Heston(v,2,.05,xi,rho),null,null,null);
                var budget=new Budget(8,8192,1400,1e-6,16,1e-12);
                corners.add(List.of(p.heston(),evaluate(Family.HESTON,ATM,p,budget)));
            }
        results.put("corners",corners);
    }
    static void simulation() {
        var batch=new ArrayList<Object>();
        for(var f:Family.values()) if(ResearchStudy.stochastic(f)) for(int seed=0;seed<12;seed++) {
            int steps=f==Family.HESTON_MC || f==Family.BATES_MC?96:1;
            var p=new Simulation.Settings(5017L+seed*7919L,8192,steps,8,1,true,true,1.96);
            batch.add(List.of(f,seed,Simulation.simulate(List.of(new Simulation.Contract(ATM,1)),f,LAW,p,List.of())));
        }
        results.put("simulation",batch);
        var fixtures=new ArrayList<Object>();
        for(int n:new int[]{1,16,64,256}) for(var flag:List.of(false,true)) {
            var p=new Simulation.Settings(778,8192,n,8,1,flag,flag,1.96);
            fixtures.add(List.of(n,flag,Simulation.simulate(List.of(new Simulation.Contract(ATM,1)),
                    Family.HESTON_MC,LAW,p,List.of())));
        }
        results.put("stepStudy",fixtures);
        var spot=new Input(BLACK_SCHOLES_MERTON,true,100,100,1,.05,0);
        results.put("cash",Simulation.simulate(List.of(new Simulation.Contract(spot,1)),Family.GBM_MC,LAW,
                new Simulation.Settings(348,100000,1,8,2,true,false,1.96),List.of(new Simulation.Cash(.5,3))));
        var contract=new Simulation.Contract(ATM,1);
        var second=new Simulation.Contract(new Input(ATM.model(),false,100,105,2,.05,.02),-1);
        results.put("joint",Simulation.simulate(List.of(contract,second),Family.GBM_MC,LAW,
                new Simulation.Settings(1937,50000,3,4,1,true,true,1.96),List.of()));
    }
    static void density() {
        var p=new Distribution.Policy(64,64,1e-10,.5,.0001);
        var a=new Raw(.02,0,0,0,1); var b=new Raw(.04,0,0,0,1);
        results.put("density",Distribution.law(slice(1),b,.05,p));
        results.put("local",Distribution.local(slice(.5),a,slice(1),b,p));
        var grid=new ArrayList<Object>();
        for(double k:new double[]{65,85,95,100,110,120,140}) {
            double[] y=new double[3];
            for(int i=0;i<3;i++) y[i]=evaluate(Family.MERTON,new Input(BLACK_76,true,100,
                    k+(i-1)*.01,1,.05,0),LAW,B).price();
            grid.add(List.of(k,exp(.05)*Distribution.second(k-.01,k,k+.01,y[0],y[1],y[2])));
        }
        results.put("jumpDensity",grid);
    }
    static void fits(Path root) throws Exception {
        var fits=new ArrayList<Object>();
        var initial=new Parameters(.2,new Heston(.045,1.35,.045,.35,-.5),null,null,new Sabr(.7,.75,-.3,.39,.6,1));
        for(String target:List.of("HESTON","SABR","FREE")) for(String partition:List.of("FULL","HOLD","TENOR","REMOVE")) {
            boolean h=target.equals("HESTON");
            if(!h && partition.equals("TENOR")) continue;
            var train=new ArrayList<Calibration.Datum>();
            var test=new ArrayList<Calibration.Datum>();
            for(var line:Files.readAllLines(root.resolve("inputs.csv"))) {
                var s=line.split(",");
                if(!s[0].equals(h?"H":"S")) continue;
                int days=Integer.parseInt(s[1]),k=Integer.parseInt(s[2]);
                double price=Double.parseDouble(s[3]);
                var i=new Input(BLACK_76,true,100,k,days/365.,.05,0);
                var d=new Calibration.Datum(i,price,.01,1,price-.005,price+.005);
                boolean hold=switch(partition) {
                    case "HOLD" -> k==100 || k==115;
                    case "TENOR" -> days==730;
                    case "REMOVE" -> k==85 && days==365;
                    default -> false;
                };
                (hold?test:train).add(d);
            }
            var policy=new Calibration.Policy(3,45,2,1e-11,1e-9,Calibration.Weight.PRICE,target.equals("FREE"),5,2);
            var result=Calibration.fit(h,initial,B,policy,train,test);
            fits.add(List.of(target,partition,result));
        }
        results.put("fits",fits);
    }
    static void detection(Path root) throws Exception {
        try(var out=Files.newBufferedWriter(root.resolve("alarms.jsonl"))) {
            for(var row:Files.readAllLines(root.resolve("variations.csv"))) {
                var a=Arrays.stream(row.split(",")).mapToDouble(Double::parseDouble).toArray();
                out.write(JSON.writeValueAsString(Extremes.measure(a,ResearchTest.EVENTS))); out.newLine();
            }
        }
        var tails=new ArrayList<Object>();
        var policy=new Extremes.Policy(4096,80,20,4096,.05,.001,.00125,40,0,500,22,.01,.5);
        for(var line:Files.readAllLines(root.resolve("tail.csv"))) {
            var a=Arrays.stream(line.split(",")).mapToDouble(Double::parseDouble).toArray();
            tails.add(Extremes.tail(a,1,policy));
        }
        results.put("tails",tails);
    }
    public static void main(String[] args) throws Exception {
        Path root=Path.of(args[0]);
        prices(); density(); simulation(); fits(root); detection(root);
        Files.write(root.resolve("reference.json"),bytes(results));
        var result=HistoryTest.replay(ResearchTest.job(0,null));
        Files.write(root.resolve("study.json"),bytes(result.research()));
        System.out.println("models="+result.research().cuts().getFirst().comparison().size()+
                " bytes="+bytes(result).length+" work="+result.research().charged());
    }
}
