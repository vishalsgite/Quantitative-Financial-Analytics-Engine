package com.qfae.ingestion.shadow;

import static com.qfae.ingestion.shadow.QuotedChainTest.*;

/** Same scalar-only warmup and measurements on both packaged implementations. */
public final class Warm {
    public static void main(String[] args) throws Exception {
        var grid=fixture(grids().get(1).split(","),Case.TICK_SPREAD,true);
        for (int round=0;round<10;round++)
            ClockCost.worker(round<4?"warm":"measure",grid);
    }
}
