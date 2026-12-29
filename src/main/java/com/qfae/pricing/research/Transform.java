package com.qfae.pricing.research;

import com.qfae.pricing.blackscholes.BlackScholesFormula.Input;
import static com.qfae.pricing.research.Models.*;
import static java.lang.Math.*;

/** Lewis half-moment contour. The integrand is the difference from a Gaussian control.
 * Scalar real/imaginary pairs keep quadrature allocation independent of panel count. */
final class Transform {
    private Transform() {}
    static Value price(Family family,Input i,Parameters p,Budget b) {
        var h=family==Family.KOU?null:p.heston();
        var j=family==Family.BATES?p.jump():null;
        var k=family==Family.KOU?p.kou():null;
        require((family==Family.KOU?k!=null:h!=null) && (family!=Family.BATES || j!=null),"MISSING_LAW");
        double t=i.time(),iv=h==null?p.sigma()*p.sigma()*t:h.integrated(t);
        double baseline=analytic(i,sqrt(iv/t));
        if(h!=null && h.xi()==0 || k!=null && k.intensity()==0)
            return j==null?new Value(baseline,0,0,"DIFFUSION_LIMIT"):mixture(i,sqrt(iv/t),j,b);
        double f=forward(i),scale=exp(-i.rate()*t)*sqrt(f*i.strike())/PI,x=log(f/i.strike());
        int n=b.panels();
        double step=b.cutoff()/n,sum=0,coarse=0,extension=0;
        for(int l=0;l<=2*n;l++) {
            double u=step*l,a=u*u+.25,cr=-.5*iv*a,ci=0;
            if(h!=null) {
                // d = sqrt(b^2 + xi^2 a), Re d >= 0. Rationalized b-d, principal log of the stable ratio.
                double xi=h.xi(),q=xi*xi,br=h.kappa()-.5*h.rho()*xi,bi=-h.rho()*xi*u;
                double re=br*br-bi*bi+q*a,im=2*br*bi;
                double dr=sqrt(.5*(hypot(re,im)+re)),di=im/(2*dr);
                double den=(br+dr)*(br+dr)+(bi+di)*(bi+di);
                double ar=-a*(br+dr)/den,ai=a*(bi+di)/den;
                double ur=-expm1(-dr*t)+exp(-dr*t)*2*pow(sin(.5*di*t),2),ui=exp(-dr*t)*sin(di*t);
                double denom=2*(dr*dr+di*di);
                double yr=(ur*dr+ui*di)/denom,yi=(ui*dr-ur*di)/denom;
                double zr=q*(ar*yr-ai*yi),zi=q*(ar*yi+ai*yr);
                double div=(1+zr)*(1+zr)+zi*zi;
                cr=h.kappa()*h.theta()*(ar*t-log1p(2*zr+zr*zr+zi*zi)/q)
                        -a*h.v0()*(yr*(1+zr)+yi*zi)/div;
                ci=h.kappa()*h.theta()*(ai*t-2*atan2(zi,1+zr)/q)
                        -a*h.v0()*(yi*(1+zr)-yr*zi)/div;
            }
            if(j!=null) {
                double amp=exp(.5*j.mean()+.5*(.25-u*u)*j.sd()*j.sd()),angle=u*(j.mean()+.5*j.sd()*j.sd());
                cr+=j.intensity()*t*(amp*cos(angle)-1-.5*j.compensator());
                ci+=j.intensity()*t*(amp*sin(angle)-u*j.compensator());
            }
            if(k!=null) {
                double up=k.etaUp()-.5,dn=k.etaDown()+.5;
                double c=k.up()*k.etaUp()/(up*up+u*u),e=(1-k.up())*k.etaDown()/(dn*dn+u*u);
                cr+=k.intensity()*t*(c*up+e*dn-1-.5*k.compensator());
                ci+=k.intensity()*t*u*(c-e-k.compensator());
            }
            double term=(exp(-.5*iv*a)*cos(u*x)-exp(cr)*cos(ci+u*x))/a;
            if(l<=n) {
                sum+=weight(l,n)*term;
                if(l%2==0) coarse+=weight(l/2,n/2)*term;
            }
            if(l>=n) extension+=weight(l-n,n)*term;
        }
        double factor=scale*step/3,price=baseline+(sum+extension)*factor;
        double error=factor*(abs(sum-2*coarse)+abs(extension));
        require(error<=b.precision(),"QUADRATURE_REFINEMENT");
        double lower=exp(-i.rate()*t)*max(0,i.call()?f-i.strike():i.strike()-f);
        require(price>=0 && price>=lower-b.precision() && price<=exp(-i.rate()*t)*(i.call()?f:i.strike())+b.precision(),
                "TRANSFORM_BOUNDS");
        return new Value(price,error,2*n,h!=null && !h.feller()?"FELLER_VIOLATED":"FOURIER");
    }
    private static int weight(int n,int last) { return n==0 || n==last?1:n%2==0?2:4; }
}
