package com.qfae.volatility.realized;

/** Completed interval. Fractions are dimensionless and prices are in the input coordinate. */
public record CandleAction(String version,double body,double upperShadow,double lowerShadow,double range,
                           Double bodyFraction,Double closeLocation,double openReturn,Double change,
                           Double fractionalChange,Double logReturn,Double trueRange) {
    public static CandleAction of(double o,double h,double l,double c,Double prior) {
        double span=h-l;
        return new CandleAction("ohlc-action-v1",c-o,h-Math.max(o,c),Math.min(o,c)-l,span,
                span>0?Math.abs(c-o)/span:null,span>0?((c-l)-(h-c))/span:null,(c-o)/o,
                prior==null?null:c-prior,prior==null?null:(c-prior)/prior,
                prior==null?null:LogReturnCalculator.logRatio(c,prior),
                prior==null?null:Math.max(h,prior)-Math.min(l,prior));
    }
}
