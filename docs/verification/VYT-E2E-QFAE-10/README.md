# VYT-E2E-QFAE-10

**Implemented and verified for the demonstrated offline scope. Partial for the broader empirical and independent verification requirements.** The three reproduced defects were corrected. All twelve assignments have integrated code. Nine have demonstrated scoped verification and three retain partial gates. All supplied market populations are synthetic except the separate prior India VIX worked-example check. No licensed historical or live result is asserted.

Start with [verification and measurements](evidence.md), [reproduction](run.md), [contracts and configuration](contracts.md), [methodology](methods.md), [indicator register](indicators.md) and [sources](sources.md).

## Original requirements

| ID | Subject | Status | Boundary |
|---|---|---|---|
| QF-068 | Price discovery | IMPLEMENTED_AND_VERIFIED | Restricted bivariate common-price ECM, GG and both Hasbrouck orderings. 14 supported simulated populations. Paired candle workflow withholds on inadequate integration evidence. No empirical venue shares. |
| QF-086 | Price action | IMPLEMENTED_AND_VERIFIED | Completed candle action on the certified Kafka path. Historical levels, shapes, confirmation, breaks, drawdown and isolated retrospective excursions. Local shape conventions. |
| QF-087 | Technical indicators | PARTIAL | All requested families have implementations. Independent oracle for 42 series plus component checks. Custom SAR, Supertrend and every pattern or seasonal cohort lack equivalent independent reference coverage. |
| QF-088 | Volume profile | IMPLEMENTED_AND_VERIFIED | Exact synthetic transaction bins, value area, VWAP and labelled close allocation. Live complete trades remain provider dependent. |
| QF-089 | Market profile | PARTIAL | Observed and inferred TPO, balance, edge counts, locations and migration. Actual residence, discretionary session categories and venue halt or auction schedules require additional evidence. |
| QF-090 | Distributions | IMPLEMENTED_AND_VERIFIED | Bounded compensated moments, type-7 quantiles, empirical loss tails, exact ranks, entropy and drawdown. Zero and missing controls. |
| QF-091 | Rolling relationships | IMPLEMENTED_AND_VERIFIED | Explicit synchronous pairs, expanding and trailing OLS, exponentially weighted moments, optional partial correlation and same-contract history. |
| QF-092 | Lead–lag | IMPLEMENTED_AND_VERIFIED | Causal correlogram, signed lag, peak, stability and response slope. Planted three-step and 1000 ms delays. No causal inference. |
| QF-093 | Asynchronous observations | IMPLEMENTED_AND_VERIFIED | Two-pointer HY and synchronous, age-bounded and refresh comparators. 150 brute-force populations, independent overlap matrix, deduplication and stale controls. |
| QF-094 | Correlation | IMPLEMENTED_AND_VERIFIED | Pearson, tied Spearman, Kendall tau-b, auto and lag-two partial autocorrelation, conditional and weighted measures. Degenerate pairs withheld. |
| QF-095 | Cointegration | IMPLEMENTED_AND_VERIFIED | Fixed-lag ADF, KPSS, PP, EG residual critical values, VR, Hurst slope, AR decay and break screen. Daily reconstruction path, independent library controls. No multivariate claim. |
| QF-096 | Abnormal behaviour | PARTIAL | Prior-only field and pair scores, native liquidity, VWAP, spread and option context. Complete expiry, session-type, liquidity-regime calibration and every data-quality attribution are open. |

## Combined workflow and handoff

The current version extends the [QFAE-09 revision](../VYT-E2E-QFAE-09/) and retains the [original 105 IDs](../VYT-E2E-QFAE-01-R2/21-QFAE-FUTURE-IMPLEMENTATION-BACKLOG.tsv). Review the original [01-R2](../VYT-E2E-QFAE-01-R2/), [pricing](../VYT-E2E-QFAE-02/), [provider](../VYT-E2E-QFAE-03/), [history](../VYT-E2E-QFAE-04/), [positioning](../VYT-E2E-QFAE-05/), [liquidity](../VYT-E2E-QFAE-06/), [variation](../VYT-E2E-QFAE-07/) and [exposure](../VYT-E2E-QFAE-08/) qualifications for inherited limits.

* PROVIDER_DEPENDENT and LIVE_DEPENDENT gates remain on complete transaction or halt evidence, authorized dated export, Dhan and hybrid grants, real exchange comparisons and generalization of synthetic thresholds. QFAE-12A owns those upstream integration boundaries. Retain ICCL/BSE limitations and the 26.66 versus 26.67 discrepancy pending publisher precision.
* DOWNSTREAM_OWNED work includes prediction, fitting forecast models and evaluation labels. The dedicated evaluation field has no predictor consumer. India VIX remains contextual. BANKNIFTY remains disabled. No new forecast underlying, authentication or market connection.
* QFAE-11 may begin on the evidence commit. Use the same immutable cuts and price-coordinate, exercise, dated terms and quantity gates. Test multi-leg payoffs, surviving legs at staggered expiries, partial or stale inputs, scenario completeness, cost and liquidity diagnostics, matched corrections, withdrawal and restart. Keep hypothetical positions distinct from observed trades. Carry the candidate-versus-crossing rule forward and never price a missing leg at zero.
* QFAE-12 retains advanced stochastic methods, density and outstanding variance-premium dependencies. QFAE-13 retains state distribution, sustained load and recovery. QFAE-14 owns the FE boundary, including QF-102–105. QFAE-15 retains consolidated acceptance and OPS-09. No live enablement follows from this review.
