package com.qfae.ingestion.shadow;

import java.nio.file.*;
import java.util.*;
import static com.qfae.ingestion.shadow.ExchangeStudy.*;
import static com.qfae.ingestion.shadow.ExchangeTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.bytes;

public class ExchangeProbe {
    static IndiaVix.Quote price(String[] row,int i) {
        return row[i].equals("-") ? null : new IndiaVix.Quote(new java.math.BigDecimal(row[i]),
                new java.math.BigDecimal(row[i+1]),AT,proof("example",AT));
    }
    static void paper(Path file,Path dir) throws Exception {
        var table=Files.readAllLines(file);
        var batch=single(live(AT,0));
        for(int i=0;i<2;i++) {
            var strikes=new ArrayList<IndiaVix.Pair>();
            for(var line:table) {
                var row=line.split(" ");
                if(i==Integer.parseInt(row[0])) strikes.add(new IndiaVix.Pair(n(Double.parseDouble(row[1])),
                        price(row,2),price(row,4)));
            }
            int ordinal=i;
            batch=HistoryTest.change(batch,x->HistoryTest.nodeAt(x,SOURCE+"/options/months/"+ordinal)
                    .put("last",ordinal==0?5129:5115).put("listed",strikes.size())
                    .set("strikes",HistoryWorker.JSON.valueToTree(strikes)));
        }
        var vix=evaluate(batch).vix().result();
        Files.write(dir.resolve("paper.json"),bytes(List.of(batch.exchange().frames().getFirst(),vix)));
        System.out.printf(Locale.ROOT,"example %d/%d %.10f %.10f %.10f%n",
                vix.front().used(),vix.back().used(),vix.front().variance(),vix.back().variance(),vix.rawPoints());
        boolean inside=Math.abs(vix.rawPoints()-26.66)<=.005;
        System.out.println("full precision versus printed 26.66 at 0.005 tolerance = "+inside);
    }
    public static void main(String[] args) throws Exception {
        if(args.length==2) paper(Path.of(args[1]),Path.of(args[0]));
        var job=job(0,null);
        var r=HistoryTest.replay(job);
        var f=job.exchange().frames().getFirst();
        var ctx=new Context(job,f,r.chains(),r.bars(),r.volatility());
        var files=new TreeMap<String,Object>();
        for(var a:IndexReplay.Action.values()) {
            var batch=action(a);
            files.put(a.name(),List.of(batch.exchange().frames(),HistoryTest.replay(batch).exchange().cuts()));
        }
        for(var v:Venue.values()) {
            var daily=one(v,Kind.INDEX_FUTURE,Settlement.Purpose.DAILY,Method.ILLIQUID_CARRY);
            var amend=HistoryTest.change(daily,x->HistoryTest.nodeAt(x,SOURCE+"/contracts/0")
                    .put("reason","illiquid").set("exception",HistoryWorker.JSON.valueToTree(REF)));
            files.put(v.name(),List.of(amend.exchange().frames(),first(amend)));
        }
        Files.write(Path.of(args[0],"branches.json"),bytes(files));
        GreekProbe.bench("index50",10,()->IndexReplay.compute(ctx,null));
        GreekProbe.bench("strip12",100,()->IndiaVix.sum(ctx,f.options().months().getFirst()));
        GreekProbe.bench("vix24",50,()->IndiaVix.compute(ctx,null));
        GreekProbe.bench("optionBase",50,()->Settlement.compute(ctx,f.contracts().getFirst(),null));
        GreekProbe.bench("futureDaily",50,()->Settlement.compute(ctx,f.contracts().getLast(),null));
        GreekProbe.bench("study",1,()->ExchangeStudy.replay(job,r.bars(),r.chains(),r.volatility()));
    }
}
