package com.qfae.ingestion.shadow;

import com.qfae.volatility.service.VolatilityAnalyticsService;
import com.qfae.volatility.realized.RealizedVolatilityService;
import com.qfae.volatility.regime.VolatilityRegimeDetector;
import com.qfae.volatility.termstructure.VolatilityTermStructureBuilder;
import com.qfae.marketstate.model.InstrumentQuoteState;
import com.qfae.marketstate.model.UnderlyingMarketState;
import com.qfae.marketstate.service.MarketStateService;
import com.qfae.instrument.service.InstrumentRegistryService;
import java.time.Instant;
import java.math.BigDecimal;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class VixEvidenceTest {
    static final Instant T = Instant.parse("2026-01-02T06:00:00Z");
    static UnderlyingMarketState index(boolean contextual,Instant at, Instant known) {
        var state=mock(UnderlyingMarketState.class);
        var quote=mock(InstrumentQuoteState.class);
        when(quote.timestampSource()).thenReturn(InstrumentQuoteState.MarketTimestampSource.EXCHANGE_WIRE);
        when(quote.exchangeTimestamp()).thenReturn(at);
        when(state.quoteState()).thenReturn(quote);
        when(state.volatilityIndex()).thenReturn(contextual);
        when(state.qualityStatus()).thenReturn(InstrumentQuoteState.QuoteQualityStatus.VALID);
        when(state.exchangeTimestamp()).thenReturn(at);
        when(state.ingressTimestamp()).thenReturn(known);
        when(state.spotPrice()).thenReturn(contextual ? new BigDecimal("13.2") : new BigDecimal("25101"));
        return state;
    }
    @Test void staleOrNotYetKnownIndexDoesNotContributeToTheRegime() {
        var data=mock(MarketStateService.class);
        var detector=mock(VolatilityRegimeDetector.class);
        var service=new VolatilityAnalyticsService(mock(RealizedVolatilityService.class),null,null,
                mock(VolatilityTermStructureBuilder.class),detector,mock(InstrumentRegistryService.class),
                data,null,null,null,null,null,null,new com.qfae.synchronization.freshness.StaleObservationPolicy(
                        1000,1000,1000,5000,3000,5000,5000,3000,5000,15000,.90,true),"BLACK_SCHOLES_MERTON");
        doReturn(Optional.of(index(false,T,T))).when(data).getUnderlyingState(anyString());
        doReturn(Optional.of(index(true,T.minusSeconds(6),T))).when(data).getIndiaVixState();
        assertTrue(service.computeUnderlyingVolatilitySnapshot("NIFTY",T).isPresent());
        verify(detector).detectRegime(anyString(),isNull(),any(),any(),any(),eq(T));
        doReturn(Optional.of(index(true,T,T.plusSeconds(1)))).when(data).getIndiaVixState();
        service.computeUnderlyingVolatilitySnapshot("NIFTY",T);
        verify(detector,times(2)).detectRegime(anyString(),isNull(),any(),any(),any(),eq(T));
        doReturn(Optional.of(index(true,T,T))).when(data).getIndiaVixState();
        service.computeUnderlyingVolatilitySnapshot("NIFTY",T);
        verify(detector).detectRegime(anyString(),eq(.132),any(),any(),any(),eq(T));
        doReturn(Optional.of(index(true,T.minusSeconds(4),T))).when(data).getIndiaVixState();
        service.computeUnderlyingVolatilitySnapshot("NIFTY",T);
        verify(detector,times(3)).detectRegime(anyString(),isNull(),any(),any(),any(),eq(T));
        doReturn(Optional.of(index(false,T.minusSeconds(6),T))).when(data).getUnderlyingState(anyString());
        assertTrue(service.computeUnderlyingVolatilitySnapshot("NIFTY",T).isEmpty());
    }
}
