package com.qfae.ingestion.shadow;

import java.math.BigDecimal;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;

/** The admitted derivative contract supplies the decimal price step. Indices are not trades. */
final class TradeGrid {
    private TradeGrid() {}

    static boolean valid(Binding binding, BigDecimal price) {
        if (binding.product()==Product.SPOT) return true;
        var step=binding.tickSize();
        return price!=null && step!=null && step.signum()>0 && price.signum()>0
                && Math.abs((long)step.scale())<=32 && step.precision()<=64
                && Math.abs((long)price.scale())<=32 && price.precision()<=64
                && price.remainder(step).signum()==0;
    }

    static boolean valid(Binding binding, Candle bar) {
        return valid(binding,bar.open()) && valid(binding,bar.high())
                && valid(binding,bar.low()) && valid(binding,bar.close());
    }
}
