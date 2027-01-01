package com.qfae.ingestion.shadow;

import java.time.Instant;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;
import static com.qfae.ingestion.shadow.ResearchStudy.*;
import static java.lang.Math.*;

/** Matched close diagnostics. Every column sees precisely the same target identities and tick units. */
final class ModelComparison {
    private ModelComparison() {}

    record Errors(int n, Double mae, Double rmse, Double maxError, int relativeN, Double meanRelative,
                  Double meanTicks, int ivN, Double meanIvError, int vegaN, Double meanVegaScaled,
                  int bandN, Double within, Double maxNumerical) {}
    record Column(Errors own, Errors common, Map<String,Integer> excludedByReason,
                  Map<String,Integer> excludedByGroup, Map<String,Errors> byGroup) {}
    record Table(String target, String units, Instant cut, String population,
                 int requested, int union, int common, Map<String,Column> models) {}

    // Scaled RMS and incremental means avoid overflowing the square of an otherwise finite residual.
    private static final class Accumulator {
        private int n, relN, ivN, vegaN, bandN, hits;
        private double mae, scale, squares, rel, ticks, iv, vega;
        private Double numerical;

        void add(Row row, Comparison price) {
            double e=abs(price.price()-row.close());
            check(Double.isFinite(e) && Double.isFinite(e/row.tick()),"COMPARISON_DOMAIN");
            n++;
            mae+=(e-mae)/n;
            ticks+=(e/row.tick()-ticks)/n;
            if(e>scale) {
                squares=1+squares*(scale/e)*(scale/e);
                scale=e;
            } else if(scale>0) squares+=(e/scale)*(e/scale);
            // Relative premium errors at/below a single tick have no stable interpretation.
            if(row.close()>row.tick()) rel+=(e/row.close()-rel)/++relN;
            if(price.volResidual()!=null) iv+=(abs(price.volResidual())-iv)/++ivN;
            if(price.vegaScaled()!=null) vega+=(abs(price.vegaScaled())-vega)/++vegaN;
            if(price.inside()!=null) {
                bandN++;
                if(price.inside()) hits++;
            }
            if(price.numerical()!=null) numerical=numerical==null?abs(price.numerical()):max(numerical,abs(price.numerical()));
            check(Double.isFinite(iv) && Double.isFinite(vega) && (numerical==null || Double.isFinite(numerical)),
                    "COMPARISON_DOMAIN");
        }

        Errors result() {
            return new Errors(n,n==0?null:mae,n==0?null:scale*sqrt(squares/n),n==0?null:scale,
                    relN,relN==0?null:rel,n==0?null:ticks,ivN,ivN==0?null:iv,vegaN,vegaN==0?null:vega,
                    bandN,bandN==0?null:(double)hits/bandN,numerical);
        }
    }

    private static final class Scores {
        final Accumulator own=new Accumulator(), common=new Accumulator();
        final Map<String,Integer> reasons=new TreeMap<>(), tails=new TreeMap<>();
        final Map<String,Accumulator> groups=new TreeMap<>();

        void add(Row row, Comparison c, boolean shared) {
            String group=row.group()+"/"+row.expiry()+"/"+(row.input().call()?"CE":"PE");
            if(c==null || c.price()==null) {
                reasons.merge(c==null || c.status()==null?"MISSING_PREDICTION":c.status(),1,Integer::sum);
                tails.merge(group,1,Integer::sum);
            } else {
                own.add(row,c);
                if(shared) common.add(row,c);
                groups.computeIfAbsent(group,k->new Accumulator()).add(row,c);
            }
        }

        Column result() {
            var byGroup=new TreeMap<String,Errors>();
            groups.forEach((k,v)->byGroup.put(k,v.result()));
            return new Column(own.result(),common.result(),reasons,tails,byGroup);
        }
    }

    static Table evaluate(Instant at, String provenance, List<Row> rows, Collection<String> names) {
        check(at!=null && provenance!=null && !provenance.isBlank() && !names.isEmpty(),"COMPARISON_SCOPE");
        var scores=new TreeMap<String,Scores>();
        for(var name:names) check(scores.put(name,new Scores())==null,"DUPLICATE_MODEL");
        int union=0, common=0;
        var targets=new TreeMap<UUID,String>();
        var bars=new HashSet<UUID>();
        for(var row:rows.stream().sorted(Comparator.comparing(Row::instrument)).toList()) {
            check(row.input()!=null && row.expiry().isAfter(at) && row.coordinate()!=null &&
                    row.tick()>0 && row.close()>=0 && Double.isFinite(row.close()) && Double.isFinite(row.tick()) &&
                    bars.add(row.bar()) && targets.put(row.instrument(),CutIdentity.hash(row.bar(),row.coordinate(),
                    row.expiry(),row.input(),row.close(),row.tick(),row.quoteEvidence()))==null,"INVALID_COMPARISON_TARGET");
            var index=new HashMap<String,Comparison>();
            int supported=0;
            for(var c:row.estimates()) {
                check(index.put(c.model(),c)==null,"DUPLICATE_PREDICTION");
                if(c.price()!=null && scores.containsKey(c.model())) supported++;
            }
            boolean shared=supported==scores.size();
            if(supported>0) union++;
            if(shared) common++;
            scores.forEach((name,s)->s.add(row,index.get(name),shared));
        }
        var results=new TreeMap<String,Column>();
        scores.forEach((k,v)->results.put(k,v.result()));
        return new Table("HISTORICAL_CLOSE","INR_PER_UNIT",at,
                CutIdentity.hash("common-close-v1",at,provenance,targets),rows.size(),union,common,results);
    }
}
