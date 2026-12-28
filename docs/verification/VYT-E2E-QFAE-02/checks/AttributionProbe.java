import com.fasterxml.jackson.databind.ObjectMapper;
import com.qfae.pricing.blackscholes.BlackScholesFormula;
import com.qfae.pricing.model.PricingModelType;
import com.qfae.pricing.service.PremiumAttribution;

public final class AttributionProbe {
    public static void main(String[] args) throws Exception {
        var json = new ObjectMapper();
        for (var model : PricingModelType.values()) for (boolean call : new boolean[]{true,false}) {
            for (double seconds : new double[]{86400,3600,60,1,.001,1e-9}) {
                var i = new BlackScholesFormula.Input(model,call,25000,25000,seconds/31536000,-.013,.011);
                System.out.println(json.writeValueAsString(BlackScholesFormula.prepare(i).evaluate(.21)));
            }
            for (double r : new double[]{-.012,.034,.073}) for (double k : new double[]{24000,24950,25100,26000}) {
                var a = new BlackScholesFormula.Input(model,call,25000,k,21./365,r,.012);
                var b = new BlackScholesFormula.Input(model,call,25041,k,20./365,r+.002,.014);
                System.out.println(json.writeValueAsString(PremiumAttribution.change(a,.21,b,.224)));
            }
        }
    }
}
