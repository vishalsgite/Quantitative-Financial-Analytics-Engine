package com.qfae.ingestion.shadow;

import java.math.BigDecimal;
import java.time.*;
import java.util.*;
import static com.qfae.ingestion.shadow.ExchangeStudy.*;
import static com.qfae.ingestion.shadow.HistoryBatch.check;

/** India VIX white paper. The observed index is read only after both sums and interpolation. */
final class IndiaVix {
    private IndiaVix() {}
    private static final double YEAR=525600,TARGET=43200;
    record Quote(BigDecimal bid,BigDecimal ask,Instant time,Proof source) {}
    record Pair(BigDecimal strike,Quote call,Quote put) {}
    record Monthly(String series,Instant expiry,int sessionsLeft,String future,Instant futureExpiry,
                   BigDecimal last,Instant trade,Proof futureProof,int rateDays,double rate,Proof rateProof,
                   List<Pair> strikes,int listed) {
        Monthly {
            strikes=List.copyOf(strikes);
            check(sessionsLeft>=0 && listed>=0 && strikes.size()<=4096,"OPTION_STRIP");
        }
    }
    record Strip(UUID underlying,String segment,Proof calendar,List<Monthly> months,String precedingTick) {
        Strip {
            months=List.copyOf(months);
            check(months.size()<=3,"MONTH_COUNT");
        }
        long size() { return months.stream().mapToLong(m->m.strikes.size()*2L).sum(); }
    }
    record Mid(Double price,String source) {}
    record Contribution(BigDecimal strike,Mid call,Mid put,String selected,Double price,
                        Double width,Double term) {}
    record Sum(String status,String series,Instant expiry,long minutes,String contract,double forward,
               int tenorDays,double rate,String rateRef,BigDecimal k0,int used,List<Contribution> strikes,
               Double variance) {}
    record Result(boolean rolled,Sum front,Sum back,Double frontWeight,Double integrated30d,
                  Double rawPoints,BigDecimal rounded,Double observedContext,Double minusContext) {}

    private static Mid screen(Context ctx,Quote quote) {
        if(quote==null) return new Mid(null,"NO_QUOTE");
        ctx.clock(quote.time,quote.source,Authority.EXCHANGE);
        if(quote.bid==null || quote.ask==null) return new Mid(null,"INCOMPLETE");
        if(quote.bid.signum()==0) return new Mid(null,"ZERO_BID");
        need(quote.ask.compareTo(quote.bid)>=0 && quote.bid.signum()>0,"INVALID_BBO");
        var mid=quote.ask.add(quote.bid).divide(BigDecimal.TWO);
        if(quote.ask.subtract(quote.bid).compareTo(mid.multiply(new BigDecimal("0.30")))>0)
            return new Mid(null,"WIDE");
        return new Mid(positive(mid,"MID_RANGE").doubleValue(),"QUOTED");
    }
    // Natural spline with separate call and put systems. ITM quotes can also be knots.
    static final class Spline {
        final double[] x,y,m;
        Spline(NavigableMap<Double,Double> knots) {
            x=knots.keySet().stream().mapToDouble(d->d).toArray();
            y=knots.values().stream().mapToDouble(d->d).toArray();
            int n=x.length;
            m=new double[n];
            var upper=new double[n];
            for(int j=1;j<n-1;j++) {
                double l=x[j]-x[j-1],r=x[j+1]-x[j];
                double pivot=2*(l+r)-l*upper[j-1];
                double rhs=6*((y[j+1]-y[j])/r-(y[j]-y[j-1])/l);
                upper[j]=r/pivot;
                m[j]=(rhs-l*m[j-1])/pivot;
            }
            for(int i=n-2;i>0;i--) m[i]-=upper[i]*m[i+1];
        }
        Mid fill(double k,Mid raw) {
            if(raw.price!=null) return raw;
            int j=Arrays.binarySearch(x,k);
            int i=-j-1;
            if(i<=0 || i>=x.length || x.length<3) return raw;
            double h=x[i]-x[i-1],a=(x[i]-k)/h,b=1-a;
            double q=a*y[i-1]+b*y[i]+((a*a*a-a)*m[i-1]+(b*b*b-b)*m[i])*h*h/6;
            return q>0 && Double.isFinite(q) ? new Mid(q,"SPLINE_"+raw.source) : new Mid(null,"INVALID_SPLINE");
        }
    }

    static Sum sum(Context ctx,Monthly month) {
        need(month.expiry.isAfter(ctx.at) && month.expiry.equals(month.futureExpiry)
                && !month.series.isBlank() && !month.future.isBlank(),"FUTURE_MATURITY");
        ctx.clock(month.trade,month.futureProof,Authority.EXCHANGE);
        ctx.proof(month.rateProof,Authority.RATE);
        need((month.rateDays==30 || month.rateDays==90) && Double.isFinite(month.rate)
                && !month.rateProof.published().isAfter(ctx.at),"MIBOR_TENOR_OR_TIME");
        double forward=positive(month.last,"NO_FUTURE").doubleValue();
        var time=Duration.between(ctx.at,month.expiry);
        need(time.getNano()==0 && time.getSeconds()%60==0,"MINUTE_ALIGNMENT");
        long minutes=time.toMinutes();
        double t=minutes/YEAR;
        var grid=new TreeMap<BigDecimal,Pair>();
        for(var item:month.strikes) {
            need(grid.put(positive(item.strike,"INVALID_STRIKE"),item)==null,"DUPLICATE_STRIKE");
        }
        need(grid.size()==month.listed,"TRUNCATED_OPTION_LIST");
        var k0=grid.lowerKey(month.last);
        need(k0!=null && grid.higherKey(k0)!=null,"FORWARD_OUTSIDE_GRID");
        var calls=new TreeMap<Double,Double>();
        var puts=new TreeMap<Double,Double>();
        var quotes=new TreeMap<BigDecimal,List<Mid>>();
        int ce=0,pe=0;
        double previous=0;
        for(var row:grid.values()) {
            double k=row.strike.doubleValue();
            need(k>previous,"STRIKE_PRECISION");
            previous=k;
            var c=screen(ctx,row.call);
            var p=screen(ctx,row.put);
            if(c.price!=null) { calls.put(k,c.price); if(k>=k0.doubleValue()) ce++; }
            if(p.price!=null) { puts.put(k,p.price); if(k<=k0.doubleValue()) pe++; }
            quotes.put(row.strike,List.of(c,p));
        }
        var call=new Spline(calls);
        var put=new Spline(puts);
        var selected=new TreeMap<BigDecimal,Double>();
        boolean enough=ce>=3 && pe>=3;
        for(var entry:quotes.entrySet()) {
            var k=entry.getKey();
            var c=entry.getValue().getFirst();
            var p=entry.getValue().getLast();
            int side=k.compareTo(k0);
            if(side>=0 && enough) c=call.fill(k.doubleValue(),c);
            if(side<=0 && enough) p=put.fill(k.doubleValue(),p);
            entry.setValue(List.of(c,p));
            if(side>=0 && c.price==null || side<=0 && p.price==null) continue;
            selected.put(k,side==0 ? .5*(c.price+p.price) : side>0 ? c.price : p.price);
        }
        var rows=new ArrayList<Contribution>();
        double total=0;
        for(var entry:quotes.entrySet()) {
            var k=entry.getKey();
            var price=selected.get(k);
            var l=selected.lowerKey(k);
            var r=selected.higherKey(k);
            Double width=null,term=null;
            if(price!=null && enough) {
                width=(r==null?k:r).subtract(l==null?k:l).doubleValue()/(l==null || r==null ? 1 : 2);
                term=width/k.doubleValue()/k.doubleValue()*Math.exp(month.rate*t)*price;
                need(Double.isFinite(term) && term>0,"STRIKE_RANGE");
                total+=term;
            }
            String side=price==null ? "EXCLUDED" : k.compareTo(k0)==0 ? "BOTH" : k.compareTo(k0)>0 ? "CALL" : "PUT";
            rows.add(new Contribution(k,entry.getValue().getFirst(),entry.getValue().getLast(),side,price,width,term));
        }
        double variance=(2*total-Math.pow(forward/k0.doubleValue()-1,2))/t;
        String issue=!enough ? "INSUFFICIENT_KNOTS" : !selected.containsKey(k0) ? "NO_ATM_PAIR"
                : !(variance>=0 && Double.isFinite(variance)) ? "INVALID_VARIANCE" : null;
        return new Sum(issue==null ? "CALCULATED" : issue,month.series,month.expiry,minutes,month.future,forward,
                month.rateDays,month.rate,month.rateProof.id(),k0,selected.size(),rows,issue==null ? variance : null);
    }
    static double integrated(double v1,long a,double v2,long b) {
        need(a>0 && a<b && a<=TARGET && b>=TARGET,"NO_THIRTY_DAY_BRACKET");
        double w=(b-TARGET)/(b-a);
        return (w*a*v1+(1-w)*b*v2)/YEAR;
    }
    record Prior(String frame,Instant at,LocalDate date,String calendar,String rule,Result result) {}
    private static Sum carry(Sum current,Result prior) {
        if(current.variance!=null) return current;
        for(var previous:List.of(prior.front,prior.back)) {
            if(previous.series.equals(current.series) && previous.expiry.equals(current.expiry)
                    && previous.contract.equals(current.contract) && previous.variance!=null)
                return new Sum("CARRIED_"+current.status,current.series,current.expiry,current.minutes,
                        current.contract,current.forward,current.tenorDays,current.rate,current.rateRef,current.k0,
                        current.used,current.strikes,previous.variance);
        }
        return current;
    }

    static Outcome<Result> compute(Context ctx,Prior prior) {
        var strip=ctx.frame.options();
        need(ctx.frame.venue()==Venue.NSE && ctx.request.underlying().equals(strip.underlying),"VIX_SCOPE");
        var rule=ctx.select(Kind.VIX,strip.segment,Authority.INDEX_PROVIDER);
        need(rule.method()==Method.INDIA_VIX,"VIX_RULE");
        ctx.proof(strip.calendar,Authority.EXCHANGE);
        var months=strip.months.stream().sorted(Comparator.comparing(Monthly::expiry)).toList();
        need(months.size()>=2 && !months.getFirst().expiry.isBefore(ctx.at),"MONTHLY_CALENDAR");
        for(int j=1;j<months.size();j++) need(months.get(j).expiry.isAfter(months.get(j-1).expiry)
                && months.get(j).sessionsLeft>months.get(j-1).sessionsLeft,"AMBIGUOUS_MONTH");
        boolean roll=months.getFirst().sessionsLeft<=3;
        int start=roll?1:0;
        need(months.size()>start+1,"FAR_MONTH_REQUIRED");
        var a=sum(ctx,months.get(start));
        var b=sum(ctx,months.get(start+1));
        if(strip.precedingTick!=null && prior!=null && prior.frame.equals(strip.precedingTick)
                && ctx.at.isAfter(prior.at) && ctx.frame.session().date().equals(prior.date)
                && strip.calendar.id().equals(prior.calendar) && rule.version().equals(prior.rule)) {
            a=carry(a,prior.result);
            b=carry(b,prior.result);
        }
        boolean carried=a.status.startsWith("CARRIED") || b.status.startsWith("CARRIED");
        Double w=null,variance=null,value=null;
        String status="PREVIOUS_VARIANCE_REQUIRED";
        if(a.variance!=null && b.variance!=null) {
            if(a.minutes>TARGET || b.minutes<TARGET) status="NO_THIRTY_DAY_BRACKET";
            else {
                w=(b.minutes-TARGET)/(b.minutes-a.minutes);
                variance=integrated(a.variance,a.minutes,b.variance,b.minutes);
                value=100*Math.sqrt(variance*YEAR/TARGET);
                need(Double.isFinite(value),"VIX_RANGE");
                status=carried ? "PRIOR_TICK_VARIANCE" : "INDEPENDENT";
            }
        }
        var points=value==null ? null : BigDecimal.valueOf(value);
        Double observed=ctx.volatility==null ? null : ctx.volatility.context().stream()
                .filter(o->o.at().equals(ctx.at)).map(AdvancedVolatility.Context::points).findFirst().orElse(null);
        return new Outcome<>(status,rule.version(),new Result(roll,a,b,w,variance,value,
                points==null ? null : rule.round(points),observed,observed==null || value==null ? null : value-observed),
                ctx.compare("VIX",points,rule,null,Authority.INDEX_PROVIDER,carried ? "CARRIED_VARIANCE" : null));
    }
}
