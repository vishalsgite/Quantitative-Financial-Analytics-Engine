package com.qfae.ingestion.shadow;

import com.qfae.optionchain.maxpain.SettlementPayoffCalculator;
import com.qfae.optionchain.maxpain.SettlementPayoffCalculator.*;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.*;
import java.util.function.Function;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static com.qfae.ingestion.shadow.Positioning.*;
import static java.math.BigDecimal.ZERO;

/** Fixed-support movements and current-window observations use separate denominators. */
final class PositionChain {
    record Coverage(int expectedCalls,int expectedPuts,int observedCalls,int observedPuts,int eligiblePairs,
                    List<BigDecimal> missing,String universe,String status) {}
    record Ratios(Double oi,Double interval,Double cumulative,Double additions,Double reductions,
                  BigDecimal signedCallChange,BigDecimal signedPutChange,Double range,Double atm,
                  Double sameAtmCohortChange,Double distanceWeightedResearch,Double change,Double percent,
                  Double velocity,Double acceleration,Double rollingMean) {}
    record Cell(BigDecimal strike,BigDecimal offset,BigDecimal strikeMinusSpot,BigDecimal units,Double fraction,BigDecimal change,
                Double redistribution,Double activityFraction,boolean zone,int consecutive,Double zoneMovement) {}
    record SideView(BigDecimal total,List<BigDecimal> peaks,List<BigDecimal> mostAdded,List<BigDecimal> mostReduced,
                    Double centroid,Double dispersion,Double centroidVelocity,Double hhi,Double hhiChange,
                    Double topShare,Double transportPoints,List<Cell> strikes) {}
    record Pain(Distribution distribution,BigDecimal intervalLeft,BigDecimal intervalRight,BigDecimal spotDistance,
                Double forwardDistance,BigDecimal movement,Double velocity) {}
    record Expiry(Instant expiry,String cycle,Coverage coverage,BigDecimal atm,SideView call,SideView put,
                  Ratios pcr,Pain pain,Instant baseline,Double elapsed,String transition,List<UUID> members) {}
    record Weight(Instant expiry,BigDecimal units,Double fraction,Double shift,Double velocity) {}
    record Migration(String status,List<Weight> weights,Double nextShare,Double nextShareChange,
                     Double weeklyShare,Double monthlyShare) {}

    static List<Expiry> chains(Config p,Instant end,HistoryAnalytics.Bucket spot,List<Instrument> positions,
                               List<ReferenceSnapshot.Entry> inventory,List<Cut> prior,PositionFutures.Strip strip) {
        var dates=new TreeSet<Instant>();
        for(var entry:inventory) if(entry.binding().product()==Product.OPTION) dates.add(entry.expiresAt());
        var results=new ArrayList<Expiry>();
        for(var expiry:dates) {
            var expected=inventory.stream().filter(e->e.binding().product()==Product.OPTION && expiry.equals(e.expiresAt()))
                    .map(ReferenceSnapshot.Entry::binding).sorted(Comparator.comparing(Binding::canonicalId)).toList();
            var rows=positions.stream().filter(i->i.mark().contract().product()==Product.OPTION && expiry.equals(i.mark().expiry()))
                    .sorted(Comparator.comparing(i->i.mark().contract().canonicalId())).toList();
            var forward=strip.maturities().stream().filter(f->expiry.equals(f.maturity()))
                    .map(PositionFutures.Basis::price).filter(Objects::nonNull).toList();
            results.add(expiry(p,end,expiry,spot==null ? null : spot.close(),
                    forward.size()==1 ? forward.getFirst().doubleValue() : null,rows,expected,prior));
        }
        return results;
    }

    static Expiry expiry(Config p,Instant end,Instant maturity,BigDecimal spot,Double forward,
                         List<Instrument> rows,List<Binding> expected,List<Cut> previous) {
        var calls=new TreeMap<BigDecimal,Instrument>();
        var puts=new TreeMap<BigDecimal,Instrument>();
        int ce=0,pe=0;
        var support=new TreeSet<BigDecimal>();
        for(var b:expected) {
            if(b.side()==Side.CE) ce++; else pe++;
            support.add(b.strike());
        }
        var ids=new ArrayList<UUID>();
        boolean distinct=true;
        for(var row:rows) {
            var b=row.mark().contract();
            var bySide=b.side()==Side.CE ? calls : puts;
            if(bySide.put(b.strike(),row)!=null) distinct=false;
            ids.add(row.mark().id());
        }
        var missing=support.stream().filter(k->!calls.containsKey(k) || !puts.containsKey(k)
                || calls.get(k).units()==null || puts.get(k).units()==null).toList();
        String universe=CutIdentity.hash(expected,rows.stream().map(i->List.of(i.mark().source(),i.mark().fields().oi())).toList());
        String reason=spot==null ? "NO_SPOT" : !distinct || !missing.isEmpty() || expected.isEmpty()
                || !new HashSet<>(expected).equals(new HashSet<>(rows.stream().map(i->i.mark().contract()).toList()))
                || ce!=support.size() || pe!=support.size() ? "INCOMPLETE_COHORT" : "COMPLETE";
        var coverage=new Coverage(ce,pe,(int)calls.values().stream().filter(x->x.mark().rawOi()!=null).count(),
                (int)puts.values().stream().filter(x->x.mark().rawOi()!=null).count(),
                support.size()-missing.size(),missing,universe,reason);
        String cycle=p.cycles().getOrDefault(maturity,"UNKNOWN");
        if(!"COMPLETE".equals(reason)) return new Expiry(maturity,cycle,coverage,null,null,null,null,null,
                null,null,"WITHHELD",ids);
        var history=new ArrayList<Expiry>();
        for(var cut:previous.reversed()) {
            var e=cut.chains().stream().filter(x->x.expiry.equals(maturity)).findFirst().orElse(null);
            if(e==null || e.pcr==null || !universe.equals(e.coverage.universe)) break;
            history.add(e);
            if(e.baseline==null) break;
        }
        if(!history.isEmpty() && (!advances(previous.getLast().at(),end,p.rules())
                || !history.getFirst().members.equals(rows.stream().map(i->i.movement().baseline()).toList()))) history.clear();
        var old=history.isEmpty() ? null : history.getFirst();
        var baseline=old==null ? null : previous.getLast().at();
        Double dt=baseline==null ? null : seconds(baseline,end);
        var atm=support.stream().min(Comparator.comparing((BigDecimal k)->k.subtract(spot).abs())
                .thenComparing(BigDecimal::compareTo)).orElseThrow();
        var call=profile(calls,atm,spot,old==null ? null : old.call,dt,p);
        var put=profile(puts,atm,spot,old==null ? null : old.put,dt,p);
        var ratios=ratios(calls,puts,atm,p,history,dt,call,put);
        var grid=support.stream().map(k->new GrossStrike(k,calls.get(k).units(),puts.get(k).units())).toList();
        var dist=SettlementPayoffCalculator.distribution(grid,spot);
        var min=dist.minimum();
        var left=min.tiedStrikes().getFirst();
        var right=min.tiedStrikes().getLast();
        // Use changes in the midpoint of the full minimizing interval. A spot-dependent tie-break can move by itself.
        var center=left.add(right).divide(BigDecimal.TWO);
        var dx=old==null ? null : sub(center,old.pain.intervalLeft.add(old.pain.intervalRight).divide(BigDecimal.TWO));
        var pain=new Pain(dist,left,right,center.subtract(spot),forward==null ? null : center.doubleValue()-forward,
                dx,dx==null ? null : dx.doubleValue()/dt);
        return new Expiry(maturity,cycle,coverage,atm,call,put,ratios,pain,baseline,dt,
                old==null ? previous.isEmpty() ? "INITIAL" : "MEMBERSHIP_OR_CONTINUITY_BREAK"
                        : old.atm.compareTo(atm)==0 ? "MATCHED" : "ATM_SHIFT",ids);
    }

    private static BigDecimal sum(Collection<Instrument> rows,Function<Instrument,BigDecimal> f) {
        BigDecimal total=ZERO;
        for(var row:rows) {
            var value=f.apply(row);
            if(value==null) return null;
            total=total.add(value);
        }
        return total;
    }
    private static Double pcr(Map<BigDecimal,Instrument> calls,Map<BigDecimal,Instrument> puts,
                              Function<Instrument,BigDecimal> f) {
        return ratio(sum(puts.values(),f),sum(calls.values(),f));
    }
    private static Double restricted(SideView call,SideView put,BigDecimal from,BigDecimal to) {
        Function<SideView,BigDecimal> within=v->v.strikes.stream()
                .filter(c->c.strike.compareTo(from)>=0 && c.strike.compareTo(to)<=0).map(Cell::units)
                .reduce(ZERO,BigDecimal::add);
        return ratio(within.apply(put),within.apply(call));
    }
    private static Ratios ratios(Map<BigDecimal,Instrument> calls,Map<BigDecimal,Instrument> puts,BigDecimal atm,
                                 Config p,List<Expiry> history,Double dt,SideView call,SideView put) {
        var old=history.isEmpty() ? null : history.getFirst();
        Double current=ratio(put.total,call.total);
        var change=old==null ? null : difference(current,old.pcr.oi);
        Double v=change==null ? null : change/dt;
        var a=old==null ? null : acceleration(old.pcr.velocity,v,old.elapsed,dt);
        var from=atm.subtract(p.atmDistance());
        var to=atm.add(p.atmDistance());
        var window=restricted(call,put,from,to);
        Double shift=old==null ? null : difference(window,restricted(old.call,old.put,from,to));
        boolean matched=old!=null && calls.values().stream().allMatch(i->i.movement().unitsChange()!=null)
                && puts.values().stream().allMatch(i->i.movement().unitsChange()!=null);
        var past=history.stream().limit(p.window()-1L).map(e->e.pcr.oi).toList();
        Double mean=current==null || past.stream().anyMatch(Objects::isNull) ? null
                : (current+past.stream().mapToDouble(y->y).sum())/(past.size()+1);
        return new Ratios(current,pcr(calls,puts,i->i.mark().interval()),pcr(calls,puts,i->i.mark().cumulative()),
                matched?pcr(calls,puts,i->i.movement().unitsChange().max(ZERO)):null,
                matched?pcr(calls,puts,i->i.movement().unitsChange().negate().max(ZERO)):null,
                matched?sum(calls.values(),i->i.movement().unitsChange()):null,
                matched?sum(puts.values(),i->i.movement().unitsChange()):null,
                restricted(call,put,p.lower(),p.upper()),window,shift,
                pcr(calls,puts,i->i.units().divide(p.atmDistance().add(i.mark().contract().strike().subtract(atm).abs()),
                        java.math.MathContext.DECIMAL128)),change,change==null || old.pcr.oi<=0 ? null : change*100/old.pcr.oi,
                v,a,mean);
    }

    private static List<BigDecimal> extremes(List<Cell> cells,Function<Cell,BigDecimal> metric) {
        var max=cells.stream().map(metric).filter(Objects::nonNull).max(BigDecimal::compareTo).orElse(ZERO);
        if(max.signum()<=0) return List.of();
        return cells.stream().filter(c->metric.apply(c)!=null && metric.apply(c).compareTo(max)==0).map(Cell::strike).toList();
    }
    private static SideView profile(TreeMap<BigDecimal,Instrument> grid,BigDecimal atm,BigDecimal spot,SideView old,Double dt,Config p) {
        var total=sum(grid.values(),Instrument::units);
        var volume=sum(grid.values(),i->i.mark().interval());
        var cells=new ArrayList<Cell>();
        int index=0;
        double centroid=0,hhi=0,area=0,differenceCdf=0;
        BigDecimal previous=null;
        for(var item:grid.entrySet()) {
            var k=item.getKey();
            var i=item.getValue();
            var share=ratio(i.units(),total);
            var before=old==null ? null : old.strikes.get(index);
            boolean zone=share!=null && share>=p.minShare();
            var shift=before==null ? null : difference(share,before.fraction);
            if(shift!=null) {
                if(previous!=null) area+=k.subtract(previous).doubleValue()*Math.abs(differenceCdf);
                differenceCdf+=shift;
            }
            if(share!=null) {
                centroid+=k.doubleValue()*share;
                hhi+=share*share;
            }
            var offset=k.subtract(atm);
            cells.add(new Cell(k,offset,k.subtract(spot),i.units(),share,before==null ? null : i.movement().unitsChange(),shift,
                    ratio(i.mark().interval(),volume),zone,zone ? before!=null ? before.consecutive+1 : 1 : 0,
                    zone && before!=null && before.zone ? offset.subtract(before.offset).doubleValue() : null));
            previous=k;
            index++;
        }
        boolean positive=total.signum()>0;
        double dispersion=0;
        if(positive) for(var c:cells) {
            double d=c.strike.doubleValue()-centroid;
            dispersion+=c.fraction*d*d;
        }
        Double top=positive ? cells.stream().map(Cell::fraction).sorted(Comparator.reverseOrder())
                .limit(p.topK()).mapToDouble(v->v).sum() : null;
        boolean comparable=positive && old!=null && old.centroid!=null;
        return new SideView(total,extremes(cells,Cell::units),extremes(cells,Cell::change),
                extremes(cells,c->c.change==null ? null : c.change.negate()),positive ? centroid : null,
                positive ? Math.sqrt(dispersion) : null,comparable ? (centroid-old.centroid)/dt : null,
                positive ? hhi : null,comparable ? hhi-old.hhi : null,top,comparable ? area : null,cells);
    }

    static Migration migration(List<Expiry> now,List<Cut> previous) {
        if(now.isEmpty() || now.stream().anyMatch(e->e.pcr==null))
            return new Migration("MISSING_EXPIRY",List.of(),null,null,null,null);
        var old=previous.isEmpty() ? null : previous.getLast();
        boolean matched=old!=null && old.chains().stream().map(Expiry::expiry).toList().equals(now.stream().map(Expiry::expiry).toList())
                && now.stream().allMatch(e->old.at().equals(e.baseline)) && old.expiryFlow().weights.size()==now.size();
        var totals=now.stream().map(e->e.call.total.add(e.put.total)).toList();
        var total=totals.stream().reduce(ZERO,BigDecimal::add);
        var weights=new ArrayList<Weight>();
        var weekly=ZERO;
        boolean labeled=true;
        for(int i=0;i<now.size();i++) {
            var e=now.get(i);
            var oi=totals.get(i);
            if(e.cycle.equals("WEEK")) weekly=weekly.add(oi);
            else if(!e.cycle.equals("MONTH")) labeled=false;
            var share=ratio(oi,total);
            var shift=matched ? difference(share,old.expiryFlow().weights.get(i).fraction) : null;
            weights.add(new Weight(e.expiry,oi,share,shift,shift==null ? null : shift/e.elapsed));
        }
        Double next=now.size()<2 ? null : ratio(totals.get(1),totals.getFirst().add(totals.get(1)));
        return new Migration(total.signum()==0 ? "ZERO_TOTAL" : matched ? "MATCHED" : "UNIVERSE_RESET",
                weights,next,matched ? difference(next,old.expiryFlow().nextShare) : null,
                labeled ? ratio(weekly,total) : null,labeled ? ratio(total.subtract(weekly),total) : null);
    }
}
