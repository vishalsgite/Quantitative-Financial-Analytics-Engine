package com.qfae.ingestion.shadow;

import java.util.*;
import java.time.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.qfae.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import com.qfae.volatility.realized.PointInTimeVolatility;
import static java.math.BigDecimal.valueOf;
import static com.qfae.volatility.realized.PointInTimeVolatility.*;
import static com.qfae.ingestion.shadow.ExchangeStudy.Venue.NSE;
import static com.qfae.ingestion.shadow.ExchangeStudy.Kind.INDEX_OPTION;
import static com.qfae.ingestion.shadow.ExchangeStudy.Method.OPTION_CLOSE;
import static com.qfae.ingestion.shadow.Settlement.Purpose.BASE;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;

public class PairedHistory {
    static void out(String name,Object... fields) {
        System.out.println("row:"+new String(bytes(List.of(name,Arrays.asList(fields))),java.nio.charset.StandardCharsets.UTF_8));
    }
    static HistoryBatch job(boolean jump,int revision,String predecessor) {
        return change(example(4,1,2,revision,predecessor,-1),tree->{
            for(int day=0;day<4;day++) for(int j=0;j<5;j++){
                int level=jump && day>=1?25250:25000;
                int target=level+(revision>0 && day==1 && j==4 ? 3:0);
                int k=j%3;
                String path="/slices/"+day+"/pages/"+(j/3)+"/";
                for(String key: List.of("response/page/items/"+k,"proofs/"+k+"/archive","proofs/"+k+"/decision/eligibleCandle"))
                    nodeAt(tree,path+key).put("open",level).put("low",level).put("high",target).put("close",target);
            }
        });
    }
    static HistoryBatch omit(HistoryBatch source,int slice,boolean entire) {
        return change(source,tree->{
            var pages=nodeAt(tree,"/slices/"+slice).withArray("pages");
            if(entire) pages.remove(1);
            for(var n:pages) {
                var body=(ObjectNode)n;
                var p=nodeAt(body,"/response/page").put("totalElements",entire?0:4);
                if(entire) {
                    p.put("totalPages",0).putArray("items");
                    body.putArray("proofs");
                } else if(p.get("page").intValue()==1) {
                    p.withArray("items").remove(0);
                    body.withArray("proofs").remove(0);
                }
            }
            var items=nodeAt(tree,"/constituents/0").withArray("items");
            var list=new ArrayList<JsonNode>();
            items.forEach(list::add);
            ((ObjectNode)list.get(slice)).put("recordCount",entire?0:4);
            var revision=nodeAt(tree,"/revision");
            revision.put("outputContentHash",HistoryBatch.contentHash(revision,list));
        });
    }
    static void report(String name,HistoryBatch input) {
        var run=replay(input);
        if(!Arrays.equals(bytes(run),bytes(replay(parse(bytes(input),HistoryBatch.class))))) throw new AssertionError("redelivery");
        var daily=run.windows().stream().filter(w->w.instrument().equals(id(0))&&w.frame().equals("ONE_DAY")).findFirst().orElseThrow();
        var bars=run.bars().stream().filter(b->b.contract().canonicalId().equals(id(0))&&b.frame().equals("ONE_DAY"))
            .map(b->Arrays.asList(b.start(),b.end(),b.open(),b.close(),b.previousClose(),b.expected(),b.present(),b.reason(),b.origin().logical())).toList();
        var intraday=run.windows().stream().filter(w->w.instrument().equals(id(0))&&w.frame().equals("ONE_MINUTE")).skip(1).findFirst().orElseThrow();
        out(name,digest(bytes(input)),input.predecessor(),input.revisionId(),input.knowledge(),bars,daily,
                intraday.status(),intraday.realizedVariance(),intraday.members(),digest(bytes(run)));
    }
    static void shortened(HistoryBatch input) {
        var b=input.references().entries().getFirst().binding();
        for(int secs:new int[]{180,120}) {
            var pins=new ArrayList<PinnedBar>();
            var expected=new ArrayList<Slot>();
            for(int j=0;j<3;j++) {
                var start=T.plusSeconds(j*180L);
                var end=start.plusSeconds(j==2?secs:180);
                expected.add(new Slot(start,end,"test"));
                var price=valueOf(new int[]{100,101,99}[j]);
                pins.add(new PinnedBar(b,id(900+j),new OhlcBarObservation(b.providerToken(),"THREE_MINUTE",start,end,
                        price,price,price,price,0,true,false)));
            }
            var req=new Request(id(0),"kite","fixture","1","short","THREE_MINUTE",Basis.ADJACENT_INTRADAY,
                    input.market(),input.knowledge(),1,expected);
            var v=new PointInTimeVolatility().pinned(req,pins);
            out("short",secs,v.status(),v.returns(),v.intradayRealizedVariance(),v.closeToClose(),v.revisions());
        }
    }
    static SourceLedger.Entry notice(boolean scoped) {
        var end=T.plusSeconds(300);
        var doc=node().put("schemaVersion",1).put("continuity","UNPROVEN").put("kind","SESSION_STATUS").put("id",id(710).toString());
        doc.putObject("status").put("segment","NSE_FNO").put("source","offline").put("actor","reviewer")
            .put("event_id",id(710).toString()).put("action","NO_TRADE").put("evidence","synthetic-certificate")
            .put("incident",id(890).toString()).put("starts_at",T.toString()).put("ends_at",end.toString())
            .put("event_at",end.toString()).put("received_at",end.plusSeconds(2).toString())
            .put("known_at",end.plusSeconds(3).toString()).putNull("predecessor")
            .put("canonical",scoped?id(2).toString():null);
        return SourceLedger.notice(parse(bytes(doc),JsonNode.class),"status/"+id(890),"fixture");
    }
    static void silence(HistoryBatch base) {
        out("terms",base.references().entries().get(2),base.references().entries().get(5));
        out("notice",notice(true));
        try { notice(false); throw new AssertionError("missing identity"); }
        catch(IllegalArgumentException ex) { out("unscoped",ex.getMessage()); }
        for(int day:new int[]{0,1}){
            int slice=8+day;
            try { replay(omit(base,slice,true)); throw new AssertionError("empty page"); }
            catch(IllegalArgumentException ex){ out("silent",day,base.slices().get(slice).pin().opening(),ex.getMessage()); }
            var original=change(base,x->{
                for(var page:x.at("/slices/"+slice+"/pages")) for(var proof:page.get("proofs"))
                    ((ObjectNode)proof.get("decision")).remove("eligibleCandle");
            });
            var bars=replay(original).bars().stream().filter(b->b.session().equals(T.plusSeconds(day*86400L))
                && b.contract().canonicalId().equals(id(2)) && b.frame().equals("ONE_MINUTE")).toList();
            out("withheld",day,bars.size(),bars.stream().filter(b->b.usable()).count(),
                    bars.stream().map(b->b.reason()).distinct().toList());
        }
        String path=ExchangeTest.SOURCE+"/contracts/0";
        for(int seconds:new int[]{3600,0}) {
            var sample=change(ExchangeTest.one(NSE,INDEX_OPTION,BASE,OPTION_CLOSE),x->{
                var c=nodeAt(x,path);
                c.remove("mark");
                c.set("window",JSON.valueToTree(ExchangeTest.window(NSE,id(2).toString(),ExchangeTest.AT,1800,0,false)));
                if(seconds>0) c.set("session",JSON.valueToTree(ExchangeTest.window(NSE,id(2).toString(),ExchangeTest.AT,seconds,0,false)));
                else c.remove("session");
            });
            var selected=ExchangeTest.first(sample);
            out("session",seconds,selected.status(),selected.result()==null?null:selected.result().reference());
        }
    }
    public static void main(String[] args) {
        var base=job(true,0,null);
        report("flat",job(false,0,null));
        report("jump",base);
        report("missing",omit(base,1,false));
        report("corrected",job(true,1,digest(bytes(base))));
        report("restore",base);
        shortened(base);
        silence(base);
    }
}
