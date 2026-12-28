package com.qfae.ingestion.shadow;

import java.util.List;

public final class DatedCost {
    public static void run() throws Exception {
        var terms=AutomaticPricingTest.carry(PricingInputs.Selection.CARRY_FORWARD,.065,.012);
        var input=AutomaticPricingTest.synthetic(terms,List.of(),QuotedChainTest.Case.TICK_SPREAD);
        var part=input.captures().get("r");
        var policy=QuotedChainTest.WORKER.policy().pricing();
        ClockCost.time("resolution",100000,j->PricingInputs.resolve(input.cut(),part.spot(),List.of(),part.options(),policy));
        ClockCost.worker("dated-Black76-comparison",input);
    }
}
