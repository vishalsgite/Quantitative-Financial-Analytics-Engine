package com.qfae.ingestion.shadow;

import com.qfae.pricing.blackscholes.*;
import com.qfae.pricing.blackscholes.Sensitivities.Risk;
import java.time.*;
import java.util.*;
import static com.qfae.ingestion.shadow.Portfolio.*;
import static com.qfae.pricing.blackscholes.Sensitivities.Risk.*;
import static java.lang.Math.*;

/** Raw contract derivatives stay on their own price axis, including each distinct Black forward. */
final class PortfolioRisk {
    private PortfolioRisk() {}
    record Slice(String coordinate,double level,double deltaNotional,double gammaNotional1pct,
                 double quadratic1pct,double vegaPoint,double thetaDay,double rhoBp,Double elasticity,
                 Map<Risk,Double> net,Map<Risk,Double> gross,Map<Risk,Double> hhi,
                 Map<String,Map<Risk,Double>> groups) {}
    record SpotShock(String assumption,Map<String,Double> derivative,double delta,double gamma,
                     double speed,double vanna,double zomma) {}
    record Summary(String status,List<Slice> coordinates,Map<Instant,Double> premiumWeights,
                   Map<UUID,Long> netUnits,String margin,SpotShock parallelSpot) {}
    record Target(List<Risk> risks,List<String> orders,double tolerance) {
        Target {
            risks=List.copyOf(risks); orders=List.copyOf(orders);
            HistoryBatch.check(!risks.isEmpty() && risks.size()<=3 && risks.size()==orders.size()
                    && new HashSet<>(risks).size()==risks.size() && new HashSet<>(orders).size()==orders.size()
                    && risks.stream().allMatch(x->x==DELTA || x==GAMMA || x==VEGA)
                    && tolerance>=1e-12 && tolerance<=.01,"HEDGE_SYSTEM");
        }
    }
    record Alternative(List<Long> lots,List<Double> remaining,double scaledError,String feasibility,
                       java.math.BigDecimal spreadAndSlippage,java.math.BigDecimal entryCosts) {}
    record Hedge(String status,String coordinate,List<Double> fractionalLots,List<Alternative> alternatives) {}
    record Exposure(Leg leg,String axis,double x,double price,Map<Risk,Double> raw) {}

    static Map<Risk,Double> future() {
        var out=new EnumMap<Risk,Double>(Risk.class);
        for(var r:Risk.values()) out.put(r,r==DELTA?1d:0d);
        return Collections.unmodifiableMap(out);
    }
    // Under this conditional shock F = S exp((r-q)T) + fixed basis residual.
    // Keep the original axes. Rate and time partials require additional chain terms.
    private static SpotShock mapped(List<Slice> slices,Map<String,Double> factors) {
        var used=new TreeMap<String,Double>();
        double delta=0,gamma=0,speed=0,vanna=0,zomma=0;
        for(var s:slices) {
            if(!factors.containsKey(s.coordinate)) return null;
            double dx=factors.get(s.coordinate);
            if(!(dx>0 && Double.isFinite(dx))) return null;
            used.put(s.coordinate,dx);
            delta+=s.net.get(DELTA)*dx;
            gamma+=s.net.get(GAMMA)*dx*dx;
            speed+=s.net.get(SPEED)*dx*dx*dx;
            vanna+=s.net.get(VANNA)*dx;
            zomma+=s.net.get(ZOMMA)*dx*dx;
        }
        if(used.isEmpty() || !Double.isFinite(delta+gamma+speed+vanna+zomma)) return null;
        return new SpotShock("FROZEN_CARRY_AND_ADDITIVE_BASIS",Collections.unmodifiableMap(used),delta,gamma,speed,vanna,zomma);
    }
    static Summary aggregate(List<Exposure> rows,double floor,Map<String,Double> factors) {
        var net=new TreeMap<UUID,Long>();
        var groups=new TreeMap<String,List<Exposure>>();
        var weights=new TreeMap<Instant,Double>();
        double premium=0;
        boolean complete=true;
        for(var e:rows) {
            var l=e.leg;
            net.merge(l.order().instrument(),l.units(),Math::addExact);
            double amount=l.future()?0:abs(e.price*l.units());
            weights.merge(l.expiry(),amount,Double::sum); premium+=amount;
            if(e.raw==null) complete=false;
            groups.computeIfAbsent(e.axis,k->new ArrayList<>()).add(e);
        }
        double denominator=premium;
        if(denominator>0) weights.replaceAll((k,v)->v/denominator); else weights.clear();
        var out=new ArrayList<Slice>();
        for(var g:groups.entrySet()) if(g.getValue().stream().allMatch(e->e.raw!=null))
            out.add(slice(g.getKey(),g.getValue(),floor));
        return new Summary(complete?"RAW_PER_COORDINATE":"INCOMPLETE_GREEKS",List.copyOf(out),
                Collections.unmodifiableMap(weights),Collections.unmodifiableMap(net),"MARGIN_UNAVAILABLE",complete?mapped(out,factors):null);
    }
    private static Slice slice(String axis,List<Exposure> rows,double floor) {
        double level=rows.getFirst().x,value=0;
        var net=new EnumMap<Risk,Double>(Risk.class);
        var gross=new EnumMap<Risk,Double>(Risk.class);
        var by=new TreeMap<String,Map<Risk,Double>>();
        var byId=new TreeMap<UUID,Map<Risk,Double>>();
        boolean optionOnly=true;
        for(var row:rows) {
            var l=row.leg;
            HistoryBatch.check(level==row.x,"INCOMPATIBLE_COORDINATE");
            optionOnly&=!l.future();
            value+=l.units()*row.price;
            var keys=List.of("expiry/"+l.expiry(),"right/"+(l.future()?"F":l.terms().side()),
                    "strike/"+(l.future()?"F":l.terms().strike().stripTrailingZeros().toPlainString()));
            for(var metric:Risk.values()) {
                double a=row.raw.get(metric)*l.units();
                net.merge(metric,a,Double::sum); gross.merge(metric,abs(a),Double::sum);
                byId.computeIfAbsent(l.order().instrument(),k->new EnumMap<>(Risk.class)).merge(metric,abs(a),Double::sum);
                for(var key:keys) by.computeIfAbsent(key,k->new EnumMap<>(Risk.class)).merge(metric,a,Double::sum);
            }
        }
        var hhi=new EnumMap<Risk,Double>(Risk.class);
        for(var r:Risk.values()) if(gross.get(r)>0) {
            double sum=0;
            for(var q:byId.values()) sum+=pow(q.get(r)/gross.get(r),2);
            hhi.put(r,sum);
        }
        by.replaceAll((k,v)->Collections.unmodifiableMap(v));
        double d=net.get(DELTA)*level,g=net.get(GAMMA)*level*level;
        HistoryBatch.check(Double.isFinite(d+g) && gross.values().stream().allMatch(Double::isFinite),"EXPOSURE_OVERFLOW");
        return new Slice(axis,level,d,g*.01,g*.00005,net.get(VEGA)*.01,net.get(THETA)/365,net.get(RHO)*.0001,
                optionOnly && abs(value)>floor?d/value:null,Collections.unmodifiableMap(net),Collections.unmodifiableMap(gross),
                Collections.unmodifiableMap(hhi),Collections.unmodifiableMap(by));
    }

    /** Row-scaled square QR with reorthogonalization and rejection of unidentified columns. */
    static double[] solve(double[][] matrix,double[] rhs,double tolerance) {
        int n=rhs.length;
        var q=new double[n][n];
        var r=new double[n][n];
        double[] x=new double[n];
        for(int j=0;j<n;j++) {
            for(int i=0;i<n;i++) q[j][i]=matrix[i][j];
            for(int pass=0;pass<2;pass++) for(int k=0;k<j;k++) {
                double d=SampleStats.dot(q[j],q[k]);
                r[k][j]+=d;
                for(int i=0;i<n;i++) q[j][i]-=d*q[k][i];
            }
            double norm=sqrt(SampleStats.dot(q[j],q[j]));
            if(!(norm>tolerance)) return null;
            r[j][j]=norm;
            for(int i=0;i<n;i++) q[j][i]/=norm;
            x[j]=SampleStats.dot(q[j],rhs);
        }
        for(int j=n-1;j>=0;j--) {
            for(int k=j+1;k<n;k++) x[j]-=r[j][k]*x[k];
            x[j]/=r[j][j];
            if(!Double.isFinite(x[j]) || abs(x[j])>1e9) return null;
        }
        return x;
    }
    static Hedge hedge(Target t,List<Exposure> rows,Summary summary,List<PortfolioScenarios.Active> active,
                       HistoryBatch job,Instant at) {
        int n=t.risks.size();
        var matrix=new double[n][n];
        var target=new double[n];
        var scale=new double[n];
        var legs=new ArrayList<Exposure>();
        for(String order:t.orders) {
            var e=rows.stream().filter(x->x.leg.order().id().equals(order)).findFirst().orElse(null);
            if(e==null || e.raw==null) return new Hedge("HEDGE_UNAVAILABLE",null,null,List.of());
            legs.add(e);
        }
        var axis=legs.getFirst().axis;
        var slice=summary.coordinates.stream().filter(c->c.coordinate.equals(axis)).findFirst().orElse(null);
        if(slice==null || legs.stream().anyMatch(e->!axis.equals(e.axis)))
            return new Hedge("INCOMPATIBLE_COORDINATES",axis,null,List.of());
        for(int i=0;i<n;i++) {
            var risk=t.risks.get(i);
            for(int j=0;j<n;j++) {
                var e=legs.get(j);
                matrix[i][j]=e.raw.get(risk)*e.leg.order().lot();
                scale[i]=max(scale[i],abs(matrix[i][j]));
            }
            if(scale[i]<=t.tolerance) return new Hedge("INSUFFICIENT_SENSITIVITY",axis,null,List.of());
            for(int j=0;j<n;j++) matrix[i][j]/=scale[i];
            target[i]=-slice.net.get(risk)/scale[i];
        }
        var x=solve(matrix,target,t.tolerance);
        if(x==null) return new Hedge("UNIDENTIFIED",axis,null,List.of());
        var alternatives=new LinkedHashSet<Alternative>();
        for(int mask=0;mask<(1<<n);mask++) {
            var lots=new double[n];
            for(int j=0;j<n;j++) lots[j]=(mask&(1<<j))==0?floor(x[j]):ceil(x[j]);
            double error=0;
            var residuals=new ArrayList<Double>();
            for(int i=0;i<n;i++) {
                double err=SampleStats.dot(lots,matrix[i])-target[i];
                error+=err*err; residuals.add(err*scale[i]);
            }
            var sizes=Arrays.stream(lots).mapToLong(v->(long)v).boxed().toList();
            if(alternatives.stream().anyMatch(a->a.lots.equals(sizes))) continue;
            var demand=new ArrayList<PortfolioBooks.Demand>();
            boolean limited=false;
            for(int j=0;j<n;j++) if(sizes.get(j)!=0) {
                var l=legs.get(j).leg;
                long needed=sizes.get(j)*l.order().lot();
                if(abs(needed)>job.portfolio().limits().units()) { limited=true; break; }
                // To enter +q use exactly the side that liquidates -q.
                var inverse=new Leg(l.order().resize(-needed),l.terms(),l.expiry(),-needed);
                var row=active.stream().filter(a->a.leg().equals(l)).findFirst().orElseThrow();
                demand.add(new PortfolioBooks.Demand(inverse,row.quote()));
            }
            var book=PortfolioBooks.exit(demand,null,null,at,job.knowledge(),job.portfolio().skewMs());
            var fees=java.math.BigDecimal.ZERO;
            var plan=job.portfolio().costs();
            for(var order:demand) {
                var l=order.leg();
                if(book.displayedPnl()==null || plan==null) { fees=null; break; }
                var quote=book.estimates().stream().filter(f->f.instrument().equals(l.order().instrument())
                        && f.buy()==(l.units()<0)).findFirst().orElseThrow();
                var charge=plan.charge(new Leg(l.order().resize(-l.units()),l.terms(),l.expiry(),-l.units()),
                        PortfolioCosts.Event.ENTRY,quote.vwap(),at,job.knowledge());
                if(charge==null) { fees=null; break; }
                fees=fees.add(charge.total());
            }
            var impact=book.displayedPnl()==null?null:book.midPnl().subtract(book.displayedPnl());
            alternatives.add(new Alternative(sizes,List.copyOf(residuals),sqrt(error),limited?"QUANTITY_LIMIT":
                    demand.isEmpty()?"NO_INCREMENT":book.status(),limited?null:impact,limited?null:fees));
        }
        return new Hedge("HYPOTHETICAL_INCREMENT",axis,Arrays.stream(x).boxed().toList(),List.copyOf(alternatives));
    }
}
