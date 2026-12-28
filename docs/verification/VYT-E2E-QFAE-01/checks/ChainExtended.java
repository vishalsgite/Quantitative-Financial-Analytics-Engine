import com.qfae.pricing.service.AlignedOptionValuation;
import com.qfae.pricing.service.AlignedOptionValuation.*;
import com.qfae.ingestion.shadow.*;
import com.qfae.ingestion.shadow.CanonicalObservation.*;
import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.pricing.iv.*;
import com.qfae.pricing.model.*;
import com.qfae.volatility.implied.*;
import com.qfae.futures.basis.*;
import java.util.*;
import java.math.*;
import java.time.*;
class ChainExtended{
 static final UUID u=UUID.randomUUID();
 static final Instant t=Instant.parse("2026-12-15T10:00:00Z");
 static final Duration five=Duration.ofSeconds(5),one=Duration.ofSeconds(1);
 static final Policy policy=new Policy(five,five,one,five,new BigDecimal("50"),true,false);
 static final BigDecimal tick=new BigDecimal(".05");
 static CanonicalObservation make(UUID id,int k,Side side,BigDecimal ltp,Depth depth,Instant a,Instant e){
 var clock=new Clocks(a,a,a,a,a,a,a,a,a,a,TimestampSource.EXCHANGE_WIRE);
 var b=new Binding(id,u,"kite",k+1,"NSE",k==0?"INDEX":"NFO","fixture",k==0?Product.SPOT:Product.OPTION,k==0?null:LocalDate.ofInstant(e,ZoneId.of("Asia/Kolkata")),k==0?null:BigDecimal.valueOf(k),side,tick,1,"v");
 var src=new Source("fixture",0,1,"f",UUID.randomUUID(),"TICK_NORMALIZED",1,k+1,"test","test",null);
 return new CanonicalObservation(1,UUID.randomUUID(),src,b,clock,new Quality(true,Reason.ACCEPTED,false,"g",false,k==0?null:e),new Quote(ltp,1,1L,null,1L,null,null,depth,null,null));}
 public static void main(String[]args) throws Exception {
 try (var fits=new java.io.PrintStream("fits.csv")) {
 var service=new AlignedOptionValuation(new BrentImpliedVolatilitySolver(100,1e-6,.0001,5,.05));
 var m=PricingModelType.BLACK_SCHOLES_MERTON;
 System.out.println("mode,days,vol,spot,marks,bandsContainingF,atm,flags");
 for(String mode:List.of("theory","tick","outside","stale","bow"))for(int days:new int[]{1,3,7,14,28})for(double vol:new double[]{.12,.20,.32,.50})for(int s:new int[]{25980,26000,26010,26020,26040}){
 var e=t.plusSeconds(days*86400); double T=days/365.,r=.065,q=.012,F=s*Math.exp((r-q)*T);
 var ctx=make(u,0,null,BigDecimal.valueOf(s),null,t,e);
 var cut=new PointInTimeSurface.Cut(u,t,t,"g",e,m,PremiumSource.MID);
 var rows=new ArrayList<Result>();int atm=(int)(50*Math.round(F/50));
 for(int k:new int[]{atm-50,atm,atm+50})for(boolean c:new boolean[]{true,false}){
 var base=new BlackScholesFormula.Input(m,c,s,k,T,r,q);
 var value=BigDecimal.valueOf(BlackScholesFormula.prepare(base).price(vol));var bid=value.divide(tick,0,RoundingMode.FLOOR).multiply(tick);
 if(mode.equals("outside") && c && k==atm)bid=bid.add(new BigDecimal("0.50"));
 if (mode.equals("bow") && k==atm) bid=bid.add(new BigDecimal("6.00"));var ask=bid.add(tick);if(mode.equals("theory")){bid=value;ask=value;}
 var depth=new Depth(List.of(new Level(bid,50,1)),List.of(new Level(ask,50,1)));
 System.err.println(String.join(",", mode,""+days,""+vol,""+s,""+k,c?"C":"P",""+bid,""+ask)); UUID id=UUID.randomUUID();var opt=make(id,k,c?Side.CE:Side.PE,bid,depth,mode.equals("stale")?t.minusSeconds(6):t,e);
 var terms=new Terms(id,"v","g",e,t,r,q,"test-rate","test-yield");
 var result=service.calculate(new ShardHistory(List.of(opt)),id,new ShardHistory(List.of(ctx)),u,m,t,t,terms,policy,null);
 rows.add(result);}
 var fit=QuotedSurface.estimate(cut,rows,one,4096,new BrentImpliedVolatilitySolver(100,1e-6,.0001,5,.05));
 fits.println(mode+","+days+","+vol+","+s+","+fit.status()+","+fit.atmIv()+","+fit.estimates().stream()
     .map(a->String.valueOf(a.call())).collect(java.util.stream.Collectors.joining(",")));
 var slice=new PointInTimeSurface().build(cut,rows,1e-6);
 int bands=0;for(int i=0;i<6;i+=2){var b=ParityForwardCalculator.calculate(rows.get(i),rows.get(i+1),t,one);if(b!=null&&b.lower()-1e-8<=F&&F<=b.upper()+1e-8)bands++;}
 System.out.println(mode+","+days+","+vol+","+s+","+slice.observations().size()+","+bands+","+(slice.atm()==null?"NA":slice.atm().volatility())+","+slice.flags().toString().replace(",","/"));}}
}
}
