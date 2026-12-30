package com.marketdata.historical.qualified;

import com.marketdata.observation.*;
import com.marketdata.observation.MarketObservation.*;
import java.math.BigDecimal;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import static com.marketdata.historical.qualified.AnalyticalJournal.*;
import com.marketdata.historical.qualified.AnalyticalJournal.Field;
import com.marketdata.historical.qualified.AnalyticalJournal.Scope;

/** Compiled outside both services against the unmodified packaged MBDC classes. */
public class NativeBook {
    static final Instant OPEN=Instant.parse("2026-12-01T03:45:00Z");
    static final Instant CLOCK=OPEN.plusSeconds(299);
    static UUID id(long n) { return new UUID(42,n); }
    static UnsignedSide side(boolean bid,int depth,boolean invalid) {
        var levels=new ArrayList<UnsignedLevel>();
        for(int i=1;i<=depth;i++) levels.add(new UnsignedLevel(10,BigDecimal.valueOf(
                15000+(bid?-1:1)*(invalid?1:i)*5,2),2));
        return new UnsignedSide(levels);
    }
    static Observation event(MarketObservation.Scope scope,int pos,Kind kind,Map<MarketObservation.Field,Value> values,
                             Delivery prior,Instant clock,Instant known) {
        return new Observation("acct","standard","references","source",new MarketObservation(scope,
                new Delivery(scope.provider(),scope.generation(),pos,0,0),kind,"test",new Clocks(clock,known,clock,null,clock),values,prior));
    }
    public static void main(String[] args) throws Exception {
        Path input=Path.of(args[0]),out=Files.createDirectory(Path.of(args[1]));
        var seed=JSON.readTree(Files.readAllBytes(Path.of(args[2])));
        var journal=new AnalyticalJournal(out,4000000,Set.of("fixture"));
        for(var f:Files.list(input).toList()) if(f.getFileName().toString().matches("[0-9a-f]{64}[.]json"))
            Files.copy(f,out.resolve(f.getFileName()));
        var decisions=new ArrayList<Decision>();
        for(var d:JSON.readValue(input.resolve("authority.json").toFile(),Snapshot.class).decisions())
            if(d.scope().field()==Field.HISTORY && d.action()==Action.GRANT) decisions.add(d);
        var records=new ArrayList<Observation>();
        MarketObservation.Scope book=null;
        var bids=MarketObservation.Field.BIDS;
        var asks=MarketObservation.Field.ASKS;
        for(int token:List.of(1,9,12)) for(String venue:List.of("kite","dhan")) {
            var binding=(com.fasterxml.jackson.databind.node.ObjectNode)seed.at("/references/entries/"+(token-1)+"/binding").deepCopy();
            boolean dhan=venue.equals("dhan");
            var generation=id(dhan?303:304);
            long nativeId=token+(dhan?900:0);
            binding.put("provider",venue).put("providerToken",nativeId);
            var s=new MarketObservation.Scope(venue.toUpperCase(Locale.ROOT),generation,"NSE",binding.path("segment").asText(),
                    nativeId,id(token-1),id(500),LocalDate.parse("2026-12-01"),Role.LIVE);
            var fields=new EnumMap<MarketObservation.Field,Value>(MarketObservation.Field.class);
            fields.put(MarketObservation.Field.PRICE,new Scalar(BigDecimal.valueOf((token==1?25000:token==9?25030:150)+(dhan?0:1))));
            if(token!=1) {
                fields.put(MarketObservation.Field.OI,new Scalar(BigDecimal.ZERO));
                fields.put(MarketObservation.Field.VOLUME,new Scalar(BigDecimal.TEN));
            }
            if(token==12 && dhan) book=s;
            else records.add(event(s,token,Kind.FULL,fields,null,CLOCK,CLOCK));
            for(var field:List.of(Field.PRICE,Field.BOOK,Field.OI,Field.VOLUME)) {
                if(token==1 && field!=Field.PRICE || field==Field.BOOK && (token!=12 || !dhan)) continue;
                decisions.add(new Decision(id(8000+decisions.size()),null,new Scope(venue,"acct","standard",s.canonical(),field),
                        Action.GRANT,OPEN,OPEN,OPEN.plusSeconds(86400),"fixture","grant","simulated",binding,id(500),"references",
                        generation.toString(),s.session(),"EXCHANGE",field==Field.PRICE?"INR":"CONTRACTS","INTERVAL","source",
                        true,true,true,true,true,true,"reviewed"));
            }
        }
        var head=journal.append("INITIALIZE",decisions);
        System.out.println("HEAD "+head);
        for(String kind:List.of("L5","L20","L200","WITHDRAWAL","SINGLE","ABSENT_BY_MODE","PROVIDER_UNAVAILABLE",
                "INVALID","ONE_SIDE","CORRECTION","RESTORE","DELAYED","UNRELATED","ISOLATED","STALE","DISJOINT")) {
            int depth=kind.startsWith("L")?Integer.parseInt(kind.substring(1)):5;
            var items=new ArrayList<>(records);
            var quote=new EnumMap<MarketObservation.Field,Value>(MarketObservation.Field.class);
            quote.put(MarketObservation.Field.PRICE,new Scalar(BigDecimal.valueOf(150)));
            quote.put(MarketObservation.Field.OI,new Scalar(BigDecimal.ZERO));
            quote.put(MarketObservation.Field.VOLUME,new Scalar(BigDecimal.TEN));
            quote.put(bids,side(true,depth,kind.equals("INVALID")));
            if(!kind.equals("ONE_SIDE")) quote.put(asks,side(false,depth,false));
            if(Set.of("ABSENT_BY_MODE","PROVIDER_UNAVAILABLE").contains(kind)) {
                var missing=new Missing(Presence.valueOf(kind),"mode");
                quote.put(bids,missing); quote.put(asks,missing);
            }
            Instant at=kind.equals("STALE")?CLOCK.minusSeconds(10):CLOCK;
            var initial=event(book,12,Kind.FULL,quote,null,at,at);
            if(!kind.equals("ISOLATED")) items.add(initial);
            if(Set.of("WITHDRAWAL","SINGLE","RESTORE","DELAYED","ISOLATED").contains(kind)) {
                var missing=new Missing(Presence.WITHDRAWN,"cancel");
                items.add(event(book,13,Kind.WITHDRAWAL,kind.equals("SINGLE")?Map.of(bids,missing):Map.of(bids,missing,asks,missing),
                        initial.source().delivery(),CLOCK,kind.equals("DELAYED")?CLOCK.plusSeconds(3603):CLOCK));
            }
            if(kind.equals("RESTORE")) items.add(event(book,14,Kind.FULL,quote,null,CLOCK,CLOCK));
            if(kind.equals("DISJOINT")) items.add(event(book,14,Kind.DEPTH,Map.of(bids,side(true,5,false),asks,side(false,5,false)),null,CLOCK,CLOCK));
            if(kind.equals("CORRECTION")) items.add(event(book,13,Kind.CORRECTION,Map.of(bids,side(true,5,false),asks,side(false,5,false)),
                    initial.source().delivery(),CLOCK,CLOCK));
            if(kind.equals("UNRELATED")) {
                var other=records.get(3).source();
                items.add(event(other.scope(),13,Kind.WITHDRAWAL,Map.of(bids,new Missing(Presence.WITHDRAWN,"cancel")),
                        other.delivery(),CLOCK,CLOCK));
            }
            System.out.println(kind+" "+journal.capture(items,32));
        }
        String cursor=head;
        int seq=12000;
        for(var field:List.of(Field.PRICE,Field.OI)) for(var action:List.of(Action.REVOKE,Action.RESTORE)) {
            var prior=decisions.stream().filter(d->d.scope().field()==field && d.scope().provider().equals("dhan")
                    && d.scope().canonical().equals(id(11))).reduce((a,b)->b).orElseThrow();
            var next=new Decision(id(seq),prior.id(),prior.scope(),action,CLOCK.plusSeconds(3603+seq-12000),
                    OPEN,prior.until(),"fixture","decision","simulated",prior.contract(),id(500),"references",prior.generation(),
                    prior.session(),"EXCHANGE",prior.unit(),"INTERVAL","source",true,true,true,true,true,true,"closure");
            seq++;
            decisions.add(next);
            cursor=journal.append(cursor,List.of(next));
            System.out.println(field+"_"+action+" "+cursor);
        }
    }
}
