package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.qfae.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import com.qfae.volatility.realized.PointInTimeVolatility.*;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoricalReplay.*;
import static com.qfae.ingestion.shadow.CanonicalObservation.*;

/** Two synthetic neighbors and the real three-stage SQL fixture. No approval is exported. */
public class ReviewWitness {
    static final String GENERATION = "review-witness", DATA = "synthetic-exact", FRAME = "ONE_MINUTE";
    static final Instant TARGET = Instant.parse("2026-11-11T04:30:00Z");
    static final ObjectMapper JSON = ShadowConfiguration.codec(new ObjectMapper().findAndRegisterModules());

    static void check(boolean match, String what) {
        if (!match) throw new AssertionError(what);
    }

    static Row row(JsonNode document, Instant read, Binding contract, UUID master, String calendar) {
        var action = Action.valueOf(document.required("action").textValue());
        var original = action == Action.ORIGINAL;
        var bar = document.path("bar");
        OhlcBarObservation value = null;
        Long oi = null;
        if (action != Action.WITHDRAW) {
            check(bar.required("provider").asText().equals("KITE")
                    && bar.required("canonicalInstrumentId").asText().equals(contract.canonicalId().toString())
                    && bar.required("providerInstrumentToken").longValue() == 50001L
                    && bar.required("tradingSymbol").asText().equals(contract.symbol())
                    && bar.required("interval").asText().equals("MINUTE"), "MBDC identity");
            value = new OhlcBarObservation(50001L,FRAME,
                    Instant.parse(bar.required("bucketStartTime").asText()),Instant.parse(bar.required("bucketEndTime").asText()),
                    bar.required("open").decimalValue(),bar.required("high").decimalValue(),
                    bar.required("low").decimalValue(),bar.required("close").decimalValue(),
                    bar.required("volume").longValue(),true,false);
            oi = bar.required("openInterest").decimalValue().longValueExact();
            check(value.open().intValueExact()==(original?100:99) && value.high().intValueExact()==(original?110:112)
                    && value.low().intValueExact()==(original?90:88) && value.close().intValueExact()==(original?102:105)
                    && value.volume()==(original?5000:5015) && oi==(original?0:7), "independent expected bar");
        }
        return new Row(UUID.fromString(document.required("id").asText()),
                original ? null : UUID.fromString(document.required("predecessor").asText()),action,master,
                DATA,contract,TARGET,TARGET.plusSeconds(60),calendar,FRAME,
                Instant.parse((original?bar.required("ingestedAt"):document.required("availableAt")).textValue()),read,value,oi);
    }

    static Row neighbor(Row sample, int offset, int close) {
        var start = sample.start().plusSeconds(offset*60L);
        var bar = new OhlcBarObservation(50001L,FRAME,start,start.plusSeconds(60),BigDecimal.valueOf(100),
                BigDecimal.valueOf(110),BigDecimal.valueOf(90),BigDecimal.valueOf(close),100,true,false);
        return new Row(new UUID(2,offset),null,Action.ORIGINAL,sample.master(),DATA,sample.binding(),start,
                start.plusSeconds(60),sample.calendarVersion(),FRAME,sample.captured(),sample.captured(),bar,0L);
    }

    static Request cut(UUID id, Instant knowledge) {
        var slots = new ArrayList<Slot>();
        for (int i=-1;i<=1;i++) {
            Instant start = TARGET.plusSeconds(i*60L);
            slots.add(new Slot(start,start.plusSeconds(60),"test"));
        }
        return new Request(id,"kite",GENERATION,DATA,"linked",FRAME,Basis.ADJACENT_INTRADAY,
                TARGET.plusSeconds(120),knowledge,250*385,slots);
    }

    static void verify(Run run, int close, UUID expected) {
        double a = Math.log(close / 100.), b = Math.log(98. / close);
        check(run.availableForResearch() && run.result().revisions().get(1).equals(expected)
                && Math.abs(run.result().intradayRealizedVariance()-a*a-b*b)<1e-15, "recomputed variance");
    }

    // Independent live-shaped control. Four synthetic observations per minute are fixture inputs.
    // No MBDC history row is converted into an observed trade or issued to any live topic.
    static JsonNode minute(int offset, boolean changed, Instant clock) {
        int close = offset < 0 ? 100 : offset > 0 ? 98 : changed ? 105 : 102;
        int volume = offset != 0 ? 100 : changed ? 5015 : 5000;
        return JSON.createObjectNode().put("instrumentToken",50001)
                .put("bucketStartTime",TARGET.plusSeconds(offset*60L).toString())
                .put("bucketEndTime",TARGET.plusSeconds((offset+1)*60L).toString()).put("timeFrame",FRAME)
                .put("open",changed?99:100).put("high",changed?112:110).put("low",changed?88:90).put("close",close)
                .put("volume",volume).put("openInterest",changed?7:0).put("tickCount",4).put("isClosed",true)
                .put("isSynthetic",false).put("generatedAt",clock.toString());
    }

    static void compare(ReferenceSnapshot.Manifest m, Run prior, Run after, Instant t0, Instant t1) throws Exception {
        var decoder = new MbdcObservationDecoder(JSON,new ReferenceSnapshot(m));
        var items = new ArrayList<CanonicalObservation>();
        String key = prior.result().window().instrument().toString();
        for (int i=-1;i<=2;i++) {
            boolean revise = i==2;
            Instant mark = revise ? t1 : t0;
            String type = revise ? "CANDLE_CORRECTED" : "CANDLE_ONE_MINUTE";
            String topic = revise ? "marketdata.candles.corrected" : "marketdata.candles.1m";
            var doc = JSON.createObjectNode();
            doc.putObject("metadata").put("eventId",new UUID(71,i).toString()).put("eventType",type)
                    .put("instrumentToken",50001).put("canonicalInstrumentId",key)
                    .put("sourceInstanceId","synthetic/replay").put("timestamp",mark.toString()).put("schemaVersion",1);
            if (revise) {
                var body=doc.putObject("payload").put("instrumentToken",50001)
                        .put("correctionId",new UUID(72,0).toString()).put("correctionSequence",1)
                        .put("bucketStartTime",TARGET.toString()).put("timeFrame",FRAME)
                        .put("appliedAt",mark.toString()).put("reason","isolated cross-path control");
                body.set("originalCandle",minute(0,false,t0));
                body.set("correctedCandle",minute(0,true,t1));
            } else doc.set("payload",minute(i,false,t0));
            var result = decoder.decode(new MbdcObservationDecoder.Input(topic,0,i+1,key,mark.toEpochMilli()),
                    JSON.writeValueAsBytes(doc),mark);
            check(result.disposition()==null, "live decoder " + result.disposition());
            check(result.observation().quality().eligible(),"live clock " + result.observation().quality());
            items.add(result.observation());
        }
        items.add(items.getLast());
        Collections.reverse(items);
        var kernel = new com.qfae.volatility.realized.PointInTimeVolatility();
        for (var expected : List.of(prior.result(), after.result())) {
            var live = kernel.calculate(expected.window(),items);
            check(!live.revisions().equals(expected.revisions()), "separate lineage");
            var left = JSON.valueToTree(live);
            var right = JSON.valueToTree(expected);
            ((com.fasterxml.jackson.databind.node.ObjectNode)left).remove("revisions");
            ((com.fasterxml.jackson.databind.node.ObjectNode)right).remove("revisions");
            check(left.equals(right), "financial or availability mismatch between routes");
            check(live.status()==Status.COMPLETE && live.returns()==2, "complete pair");
        }
        System.out.println("Both cuts match the independent live-shaped route, duplicate correction included once");
    }

    public static void main(String[] args) throws Exception {
        var input = JSON.readTree(Path.of(args[0]).toFile());
        var history = input.at("/binding/instrument");
        var vintage = input.at("/binding/bindings/0");
        UUID id = UUID.fromString(history.required("canonicalInstrumentId").asText());
        UUID master = UUID.fromString(vintage.required("version").asText());
        var received = Instant.parse(input.required("read").asText());
        var calendar = new ContractDay(Instant.parse(input.required("cut").asText()), received,
                JSON.treeToValue(input.required("calendar"),ContractDay.Schedule.class));
        check(history.required("underlying").asText().equals("NIFTY") && history.required("lotSize").intValue()==70
                && history.required("strikePrice").decimalValue().intValueExact()==25000
                && history.required("optionType").asText().equals("CE")
                && history.required("tickSize").decimalValue().compareTo(new BigDecimal("0.05"))==0
                && history.required("expiryDate").asText().equals("2027-01-05"),"original dated terms");
        UUID index = new UUID(42,1);
        var b = new Binding(id,index,"kite",50001,"NFO","NFO-OPT",history.required("tradingSymbol").asText(),
                Product.OPTION,LocalDate.parse("2027-01-05"),new BigDecimal("25000"),Side.CE,
                new BigDecimal("0.05"),70,master.toString());
        var context = new Binding(index,index,"kite",501,"NSE","INDICES","NIFTY 50",Product.SPOT,
                null,null,null,null,null,"test");
        var manifest = new ReferenceSnapshot.Manifest(GENERATION,List.of(
                new ReferenceSnapshot.Entry(context,TARGET.minusSeconds(3600),null,received,null),
                new ReferenceSnapshot.Entry(b,Instant.parse(vintage.required("start").asText()),
                        Instant.parse(vintage.required("end").asText()),received,
                        Instant.parse("2027-01-05T10:00:00Z"))),List.of(),List.of(calendar));
        var version = calendar.schedule().version();
        var before = row(input.required("initial"),received,b,master,version);
        var changed = row(input.required("revised"),Instant.parse(input.required("reviewedRead").asText()),b,master,version);
        var withdrawal = row(input.required("withdrawal"),Instant.parse(input.required("removedRead").asText()),b,master,version);
        check(before.id().equals(changed.predecessor()) && changed.id().equals(withdrawal.predecessor()),"predecessors");
        for (var key : List.of("revised","withdrawal")) {
            var review = input.required(key);
            var notice = SourceLedger.notice(review,"review/" + before.id(),"KITE-FIRST/fixture-1");
            check(notice.canonical().equals(id) && notice.kind().equals("HISTORY")
                    && !review.required("analyticsEligible").asBoolean(true)
                    && review.required("root").asText().equals(before.id().toString()), "review scope");
            // An invalidation has no replacement schedule or financial bar.
            if (key.equals("revised")) {
                check(review.required("calendar").asText().equals(version) && notice.parent()==null, "revision");
            } else {
                check(!review.has("bar") && !review.has("calendar")
                        && notice.parent().equals(changed.id().toString()), "linked invalidation");
            }
        }
        var rows = List.of(changed,neighbor(before,1,98),withdrawal,neighbor(before,-1,100),before,changed);
        // Separate hypothetical grants one nanosecond after each independent SQL read.
        var pins = rows.stream().distinct().map(r -> new Pin(r.id(),r.digest(),GENERATION,
                "offline-only/"+r.id(),r.captured().plusNanos(1))).toList();
        var unapproved = new HistoricalReplay(manifest,List.of(),rows);
        check(!unapproved.calculate(Mode.AS_KNOWN,cut(id,withdrawal.captured())).availableForResearch(), "unapproved");
        var replay = new HistoricalReplay(manifest,pins,rows);
        var old = cut(id,received.plusNanos(1));
        var replacementCut = changed.captured().plusNanos(1);
        verify(replay.calculate(Mode.AS_KNOWN,old),102,before.id());
        verify(replay.calculate(Mode.AS_KNOWN,cut(id,changed.captured())),102,before.id());
        verify(replay.corrected(old,replacementCut),105,changed.id());
        verify(replay.calculate(Mode.AS_KNOWN,cut(id,replacementCut)),105,changed.id());
        compare(manifest,replay.calculate(Mode.AS_KNOWN,old),replay.calculate(Mode.AS_KNOWN,cut(id,replacementCut)),
                received, replacementCut);
        var latest = cut(id,withdrawal.captured().plusNanos(1));
        var removed = replay.calculate(Mode.AS_KNOWN,latest);
        check(!removed.availableForResearch() && removed.withdrawn().equals(List.of(TARGET)),"withdrawal");
        var original = replay.calculate(Mode.AS_OBSERVED,latest);
        check(original.result().revisions().get(1).equals(before.id()) && !original.availableForResearch(), "observed");
        verify(new HistoricalReplay(manifest,pins,rows).calculate(Mode.AS_KNOWN,old),102,before.id());
        System.out.println("MBDC SQL reviewed 102 -> 105 -> withdrawn, IV-independent two-return check passed, earlier cutoff preserved");
    }
}
