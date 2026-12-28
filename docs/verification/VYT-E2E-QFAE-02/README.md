# VYT-E2E-QFAE-02 - Private automatic pricing

**Scope** covers Java 21, synthetic NIFTY 50, configured futures and European CE/PE, India VIX context. BANKNIFTY activation remains disabled. Legacy output ownership is unchanged. The decision applies to QFAE's private offline calculation path only.

## Custody

The previous audit handoff and [R2 evidence](../VYT-E2E-QFAE-01-R2/) identify implementation `fb0369a7ec4d93a9bdd4602a65f40c2b2532c68f` and publication `357293996fa3d8e473a85d5bc625b9d5714fc5b5`. The latter matched clean local main and origin/main at intake. The canonical checkout is Veryathis/Quantitative-Financial-Analytics-Engine. The old Downloads checkout was excluded.

| Candidate | Build inputs | SHA-256 of normalized file ledger |
|---|---:|---|
| R2 | 390 | `c71e1b93c13f03dfd4f8f780b2b2c52c65efa50e12eb24b5005fd82c03cda53b` |
| [QFAE-02 implementation](https://github.com/vishalsgite/Quantitative-Financial-Analytics-Engine/commit/7086e3bd1a5641341b53681ddc061799ef6422e3) | 394 | `047fe0888cb1da5e11b4e1feb2a85e131d77e3b5e6975ef5063ee59e5738de73` |

The tested JAR SHA-256 was `a05aef2012c1f087f470c9a907c8c02fccef919d88a28f42179810e857927655`. All 669 BOOT-INF/classes files matched target/classes. The evidence commit changes documentation and offline witnesses only. The read-only checkouts were MBDC 938fa0a, broker-session-service a162781, GMIE ef9d56e, Sentinel 525390d and Feature Engineering 9a1c90c.

## Implementation and corrections

[PricingInputs](../../../src/main/java/com/qfae/ingestion/shadow/PricingInputs.java) resolves one convention per cut. [Configuration](../../09-operations/CONFIGURATION_REFERENCE.md#qfae-02-offline-pricing) describes schedule validation, authority and size limits. [Methods](methods.md) records the selection matrix, sources, clocks, units and assumptions. [Reproduction](reproduce.md) gives the test entry points.

* Confirmed input defect. A missing JSON primitive could bind as a zero rate, yield or knot. Scalar fields now require explicit finite values and dated bundles require separate rate and dividend curves without conflicting scalars. Missing knot and independent volatility values are rejected. Confirmed zero remains valid.
* Confirmed precision issue. A 1-day continuous 0.012 knot round-tripped through multiplication and division as 0.012000000000000002. This prevented a legitimate exact vendor basis match. Preserve the original continuous quote at a rolling knot, with no change to equality tolerances.
* BSM and SPOT labels in the previous automatic workflow were consistent with its sole model. Supporting fixed F required a coordinate-aware surface cut, gross exposure, contract notional and curvature, history comparison and attribution guard. The two observed limitations were extension points. No evidence established an incorrect prior flat-rate deployment.
* The previous Brent, lognormal, attribution, signed research, strict surface, Dykstra and calendar kernels remain shared. Optional output fields preserve model context, per-premium quality and uncertainty, matched-model reprices, independent valuation and vendor comparison. Provider IV is never an inversion input. Failed reference resolution withholds eligibility and the raw source journal remains intact.
* A changed financial bundle changes the cut and revision. The existing certified worker checks exact predecessor and cause, removes superseded history, repairs registered dependencies or withdraws. Ordinary schedules cannot silently change their attested bundle. Expiry or manifest generation changes require old-scope withdrawal and fresh certification. Earlier revisions remain distinct. This phase does not add an operational reference feed or grant corrections to ordinary quote updates.

## Regression and numerical evidence

Clean offline Maven verify completed 90 suites and 302 occurrences, 301 passed, no failures or errors, one existing Service1HistoricalDataIntegrationTest skip. [Occurrence comparison](checks/regression.py) matched all 292 old identities and outcomes. Ten new tests passed.

| Permanent suite | Coverage |
|---|---|
| AutomaticPricingTest, six tests | BSM, exact observed proxy, carry F, AUTO fallback, stale and ambiguous inputs, independent maturity, matching and mismatching vendor basis, bid/ask/mid/trade, stale trade clock, generation and knowledge fences, unavailable and explicit zero, cold revision identity |
| PricingRevisionTest, one test | Kafka Streams test driver at the private work topic, seven successive states including rate, dividend, model, corrected forward, corrected spot and withdrawal. Double delivery for each. Six predecessor-linked contract projections per state. |
| PricingNumericsTest, three tests | Absolute rebasing, negative rates, invalid factors, duplicate and missing tenors, expiry grid through one nanosecond and terminal payoff, randomized PDE and equivalent-model prices |
| Existing suite | ContractDayTest, ShadowFoundationTest, ShadowKafkaRuntimeTest, ShadowReferenceRefreshTest, QuotedChainTest, LiveIvHistoryTest, projection and revision tests remain enabled. |

| Independently executed population | Maximum error or result |
|---|---|
| Original 50-digit oracle, 300 cases with 252 distinct inputs, 2,400 derivatives and separate bisection | Price 5.116e-12 INR per unit, largest absolute Greek difference 4.657e-10, IV 2.318e-9 decimal or less |
| Matched packaged requests | Four cold pairs, 72 prices and inversions, 576 Greeks and two refusals. Maximum scaled error 5.002e-14. Fourteen signed sets, maximum absolute error 3.472e-9 |
| 500 finite grids and 120 irregular fits | 200 feasible finite grids. Maximum fitted IV difference 1.102e-9 and call difference 1.763e-12. Sixty feasible and sixty infeasible irregular grids. Maximum absolute call difference versus SLSQP 2.768e-11 |
| [64-digit attribution control](checks/attribution.py) | 48 scenarios, 672 fields, both coordinates and rights. Maximum absolute and scaled error 4.410e-12. Twenty-four expiry-boundary prices through one nanosecond, maximum absolute error 4.714e-12. Both limits 1e-9 |
| Central finite differences | 640 deterministic randomized BSM and fixed-F PDE checks, maximum normalized residual 9.881e-7 against 5e-6. Normalize by the larger of one and the sum of absolute PDE terms. Equivalent model price tolerance 2e-10 INR per unit. |

Errors use absolute units near zero. Scaled errors divide by max(1, absolute reference). For the unchanged oracles the existing assertions remain authoritative. Results are experimental observations, with no prediction, settlement or live claim.

## Acceptance and roadmap

See [integration, performance and acceptance](results.md). The [105-row inventory](../VYT-E2E-QFAE-01-R2/21-QFAE-FUTURE-IMPLEMENTATION-BACKLOG.tsv) retains every identifier and earlier field, including the original proposal. The new owner-approved column takes priority. Live acceptance remains separate. The Itô diffusion and coordinate-specific PDE checks support QF-001, QF-002 and QF-009 through QF-016. The parity bands support QF-001 and QF-002. Retain Breeden-Litzenberger under QF-053 and Hayashi-Yoshida under QF-093. Cross-cutting work follows the phase order below.

| Phase | Remaining responsibility |
|---|---|
| 03 | Entitled DhanHQ Pro and Kite hybrid analytics, authority and generation reconciliation |
| 04 | Historical reconstruction, correction and complete replay equivalence |
| 05-06 | OI, positioning and futures, then microstructure, order flow and liquidity |
| 07-08 | Advanced volatility, SVI, SSVI, surfaces and skew, then additional higher-order Greeks, exposure and hedging diagnostics |
| 09-10 | NSE/BSE methodology and clearing reconciliation, then technical, statistical and price-discovery analytics including Hayashi-Yoshida for asynchronous observations |
| 11-12 | Strategy and scenario completeness, then model evaluation including CRR, Monte Carlo, Heston, SABR, Dupire, Merton jump diffusion and Breeden-Litzenberger density extraction |
| 13-15 | Multi-session capacity and resilience, Feature Engineering ingestion boundary, independent consolidated acceptance. Fitting predictive models stays downstream. |

No paid entitlement, market login, trade, production deployment, downstream implementation or automatic external publication was introduced. Operational release additionally requires entitled feeds, independent session and contract evidence, qualified current authority and physical durability testing.
