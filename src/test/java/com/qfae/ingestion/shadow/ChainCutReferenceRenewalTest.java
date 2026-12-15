package com.qfae.ingestion.shadow;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ChainCutReferenceRenewalTest {
    private static final Instant CUT = Instant.parse("2026-12-15T04:30:00Z");
    private static final UUID UNDERLYING = UUID.randomUUID();

    @Test
    void sameEvidenceLeaseExtensionDoesNotInvalidateTheAttestedCut() {
        ChainCut bound = cut("mbdc:evidence-a", CUT.plusSeconds(30), .06);
        ChainCut renewed = cut("mbdc:evidence-a", CUT.plusSeconds(40), .06);

        assertThat(bound).isNotEqualTo(renewed);
        assertThat(bound.retainsBindingAfter(renewed)).isTrue();
        assertThat(bound.carry().effectiveTo()).isEqualTo(CUT.plusSeconds(30));
        assertThat(bound.id()).isNotEqualTo(renewed.id());
    }

    @Test
    void expiredRevokedShortenedOrChangedEvidenceStillWithholdsCertification() {
        ChainCut bound = cut("mbdc:evidence-a", CUT.plusSeconds(30), .06);

        assertThat(bound.retainsBindingAfter(null)).isFalse();
        assertThat(bound.retainsBindingAfter(cut("mbdc:evidence-b", CUT.plusSeconds(40), .06))).isFalse();
        assertThat(bound.retainsBindingAfter(cut("mbdc:evidence-a", CUT.plusSeconds(40), .07))).isFalse();
        assertThat(bound.retainsBindingAfter(cut("mbdc:evidence-a", CUT.plusSeconds(10), .06))).isFalse();
        assertThat(cut("static-rate", CUT.plusSeconds(30), .06)
                .retainsBindingAfter(cut("static-rate", CUT.plusSeconds(40), .06))).isFalse();
    }

    private static ChainCut cut(String rateId, Instant validUntil, double rate) {
        return new ChainCut("repair-fixture", UNDERLYING, "NFO", "NFO-OPT", CUT.plusSeconds(480),
                CUT, CUT, CUT.plusSeconds(25), "fixture-generation",
                new ChainCut.Carry(rate, .01, rateId, "yield", CUT.minusSeconds(100), validUntil,
                        CUT.minusSeconds(100), "history"));
    }
}
