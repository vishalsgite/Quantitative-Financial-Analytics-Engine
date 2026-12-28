import com.qfae.pricing.model.*;
import com.qfae.pricing.blackscholes.*;
import com.qfae.pricing.iv.*;
import java.util.*;
public class Probe {
 public static void main(String[] args) {
 var in=new Scanner(System.in);var solver=new BrentImpliedVolatilitySolver(100,1e-6,0.0001,5.0,.05);
 while(in.hasNext()){
 var m=in.nextInt()==1?PricingModelType.BLACK_76:PricingModelType.BLACK_SCHOLES_MERTON;
 var a=new BlackScholesFormula.Input(m,in.nextInt()==1,in.nextDouble(),in.nextDouble(),in.nextDouble(),in.nextDouble(),in.nextDouble());
 var sig=in.nextDouble();var pr=in.nextDouble();
 var r=BlackScholesFormula.prepare(a).evaluate(sig);var g=r.greeks();var iv=solver.solveMarket(a,pr,0.05);
 System.out.printf(Locale.US,"%.16g %.16g %.16g %.16g %.16g %.16g %.16g %.16g %.16g %s %s%n",r.price(),g.delta(),g.gamma(),g.theta(),g.vega(),g.rho(),g.vanna(),g.volga(),g.charm(),iv.status(),iv.impliedVolatility());
 }
 }
}
