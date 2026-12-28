# 15–19 · Private diagnostics, replay and invalidation

## 15 · Displayed liquidity

DisplayedBook validates rank, price order, nonnegative quantities, capacity and side. Use a matched snapshot, never fill a missing wing or carry an empty side. Sum widened counts. DhanReference.specialist associates only a qualified pair within a generation, day and skew. Typed data and the SQL wire remain reference evidence even if a calculation is numerically possible.

FinancialDiagnosticsTest checks a hand book at 10 bp spread. Opposite-size weighting gives microprice 100.0166666667, bid concentration 0.52, inverse-rank imbalance 0.4. The displayed sweep returns ask VWAP 100.075 with five unfilled and a bid touch difference of 0.01. Visible rank changes sum to 15. Complete artificial depth arrays include 200 × 4,294,967,295 per side. The linear size slope, gaps, band depth and rank changes describe displayed liquidity. They cannot reveal a cancellation, queue, hidden quantity, participant or actual trade. No cross-source aggregation.

## 16–17 · Premium accounting

PremiumAttribution preserves exact endpoint repricing, frozen initial volatility and selected Taylor components. The remaining approximation error equals exact change less the component sum. Compare observed change to exact change separately. A mark calibrated to its own premium cannot explain away independent market risk. Match contract, clock and coordinate. PremiumAttributionTest checks independent decimal shocks in both models. A new ATM member starts a different identity.

LegDiagnostics requires one premium basis, common anchor, generation, cut and elapsed shock and uses signed lots times the effective lot size. FinancialDiagnosticsTest checks long/short straddles and strangles, bull and bear verticals, butterfly, iron fly, iron condor, ratio, synthetic forward, box and risk reversal against independent terminal values at 106 with zero carry. It also checks a frozen delta offset, rejects repeated contracts and reprices the surviving leg in calendar and diagonal examples. No cash-account funding model or execution assumption is implied. These are callable diagnostics. They are outside the serving stream.

## 18–19 · Knowledge-aware replay

HistoricalReplay binds each independently approved row digest to exact reference, calendar, master, canonical ID, window, vintage and approval cut. Observation mode retains originals. As-known follows valid predecessor links with both source and local availability. Corrected research explicitly advances the knowledge cut. HistoricalReplayTest uses 100,102,98 and a next-day 105. Sum squared log returns for both adjacent pairs. Both supplied windows change, the initial cut stays unchanged and withdrawal removes the eligible result. Orphans, branches and mutation under a reused ID fail. RollingEvidence requires an independently authorized mapping per actual record. Varying ATM positions have no automatic stitched return.

ShadowFoundationTest and CandleEvidenceTopologyTest exercise correction lineage on live-shaped inputs. ProjectionProofTest replays the same option cut one day later without changing event identity, revision or financial payload. PointInTimeVolatility is shared with pinned history. This establishes bounded replay equivalence. A complete automatic reconstruction from all broker charts, reassessment of every earlier Kafka result, downstream retractions and licensed archive replay remain unverified. Ordinary updated quotes remain distinct from certified correction authority.

V22 persists MBDC changes. V23 consults known overlap before admitting a selected chain head. A correction notice never grants a replacement price. A HISTORY review changes the research inventory only after separate authorization. There is no automatic transfer of market-data approval to an analytical lease.

## Paired SQL and live-shaped control

From the QFAE root use the [extracted arguments](20-21-RECOVERY.md). Supply a new external path $review. The upstream fixture runs against a new embedded PostgreSQL. The observer copies test SQL files into scratch space. The MBDC checkout is read-only.

```powershell
python -B docs/verification/VYT-E2E-QFAE-01/checks/history.py $mbdc $day $review
javac -proc:none -encoding UTF-8 $cp -d $scratch docs/verification/VYT-E2E-QFAE-01/checks/ReviewWitness.java
1..2 | ForEach-Object {
    java -Xmx144m "-Duser.timezone=UTC" $cp com.qfae.ingestion.shadow.ReviewWitness "$review/review.json"
    if ($LASTEXITCODE) { throw 'review comparison failed' }
}
```

The upstream SQL case passed 1/1. It returned the original 102/5,000/0, then 105/5,015/7 and withdrawal. The case supplied the actual canonical ID, master and 11 November 2026 session version for the synthetic NIFTY 25,000 CE expiring 5 January 2027. The initial observer incorrectly expected a new calendar on withdrawal. A withdrawal names the predecessor without providing a new price or schedule. The check verifies this distinction.

Two JVM launches ran the final consumer control. It checks both notices through SourceLedger and all supplied OHLCV and OI values. It pins two additional synthetic neighbors at 100 and 98, a synthetic context, independently supplied expiry instant and test-only grant one nanosecond after each local read. A run without grants has no research result. The prior cut retains 102 up to and including the replacement read. At the simulated grant boundary it selects 105. Withdrawal suppresses the result. The original price remains reproducible. The independent two-return sum is checked to 1e−15 at each eligible cut.

A second control supplies three independent synthetic v1 candle messages, one correction and one exact retry in reverse order to the live-shaped calculation. The production decoder and PointInTimeVolatility give identical financial results, coverage, formula and cut metadata for both windows. Input revisions differ as required. This is a bounded cross-path comparison. No bar, trading activity or approval from the chart was submitted to the live stream. The consumer controls do not confer real financial authority or prove full automated propagation.
