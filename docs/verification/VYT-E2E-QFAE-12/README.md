# VYT-E2E-QFAE-12 • Conditional pricing and extreme market diagnostics

**Implemented and verified for the demonstrated offline scope. Empirical, authority and production gates remain open.** The main financial correction removes artificial conversion P&L by resolving each historical factor once. The new opt-in private workflow compares conditional prices, recovers local volatility and state-price information, stresses portfolios and separates historical extreme returns and completed event observations from Q prices.

* [Reproduction, measurements and test evidence](evidence.md)
* [Equations, numerical algorithms, calibration, statistics and limitations](methods.md)
* [Request fields, eligibility, configuration and execution paths](contracts.md)
* [Primary references and alternatives](sources.md)
* [Reproduction instructions](run.md) and [independent checks](checks/)

## Original gates

The [105-row register](../VYT-E2E-QFAE-01-R2/21-QFAE-FUTURE-IMPLEMENTATION-BACKLOG.tsv) retains its IDs and phase assignments. Each verdict here is for the stated synthetic scope. Historical means an approved-format private replay of controlled inputs. No entry has newly licensed market-history, empirical, live or deployment qualification.

| ID | Status | Executed evidence and boundary |
|---|---|---|
| QF-003 | IMPLEMENTED_AND_VERIFIED | European spot and fixed-forward CRR, binomial probability oracle, limits, resolution and rejection. Constant carry. |
| QF-004 | IMPLEMENTED_AND_VERIFIED | GBM, log Euler stochastic variance, compensated jumps, common option paths and capped cash drop. Seed, partition, martingale, step and sampling checks. |
| QF-005 | IMPLEMENTED_AND_VERIFIED | Heston transform, generator, independent QuantLib and MC comparisons, multi-tenor synthetic parameter recovery and holdouts. No market calibration claim. |
| QF-006 | IMPLEMENTED_AND_VERIFIED | Hagan lognormal approximation, stable ATM, fixed and free β, synthetic local fits, wing limits and numerical arbitrage checks. |
| QF-007 | IMPLEMENTED_AND_VERIFIED | Dupire on supported SSVI interiors, flat recovery, calendar rejection, two-grid forward PDE. Conditional on fitted boundaries. |
| QF-008 | IMPLEMENTED_AND_VERIFIED | Merton mixture, compensation, PIDE, large intensity and independent simulation. No historical intensity inferred. |
| QF-040 | IMPLEMENTED_PARTIAL | Prior robust variation retained. Ratio and interval screens, sign, persistence, clusters and coincidences. Finite-window noise sensitivity and empirical detection remain open. |
| QF-044 | IMPLEMENTED_PARTIAL | Trailing and evaluation proxies retained. Finite log strip and supplied integrated Q−P pair consumption verified. Real independent expectations BLOCKED_BY_DATA. |
| QF-053 | IMPLEMENTED_AND_VERIFIED | Finite-support state density, CDF, mass, quantiles and first moment. Higher full-law moments and unobserved wings withheld. |
| QF-096 | IMPLEMENTED_PARTIAL | Conditional spread/depth, gap, POT, co-movement and approved-event evaluation. Source interruptions, correction, expiring and muted cases have separate controls. Real flags, formal noise robustness, comprehensive disruption classification and threshold calibration remain open. |
| QF-097 | IMPLEMENTED_AND_VERIFIED | Portfolio-v2 shared forward, marked P&L, VaR and ES controls plus previous exact payoff regression. |
| QF-098 | IMPLEMENTED_PARTIAL | Conditional repricing, surviving legs, joint option PV, cash experiment and model changes. Open for historical depth, full stochastic Greek attribution, arbitrary exercise charges and fee-dependent global roots. |

Bates and Kou are RESEARCH_ONLY for market use. Both have executable pricing and simulation paths and synthetic numerical verification. Prices, held-out reconstruction and stress sensitivity are distinct. Prediction and probability calibration remain DOWNSTREAM_OWNED. Authority for real events, contracts, positions and market evidence cannot be established by a request label.

## What changed and what was reused

| Earlier evidence | Continuing responsibility | QFAE-12 change |
|---|---|---|
| [01](../VYT-E2E-QFAE-01/), [01-R2](../VYT-E2E-QFAE-01-R2/), [02](../VYT-E2E-QFAE-02/) | Original register, Black formula, carry, inverse IV, premium Taylor components | Reuse analytical benchmarks and IV solver. Add separate conditional numerical engines and value-only generator checks. |
| [03](../VYT-E2E-QFAE-03/), [04](../VYT-E2E-QFAE-04/), [05](../VYT-E2E-QFAE-05/) | Native books, capture validation, bucket predecessor and revision semantics, independent quantity evidence | Join by approved bar and reference identity. No candle-to-book invention. Use Positioning evidence for volume and OI independently. |
| [06](../VYT-E2E-QFAE-06/), [07](../VYT-E2E-QFAE-07/) | MarketTape, variation, seasonality, qualified quotes and SVI/SSVI | Use the exact fit revision and supported domain. Compare modeled prices, differentiate the surface and extend continuous/jump diagnostics. |
| [08](../VYT-E2E-QFAE-08/), [09](../VYT-E2E-QFAE-09/) | Greeks, Hedge, GammaProfile, exchange and settlement evidence | Keep confirmed crossing and dated reference gates. Derive no settlement from simulated marks. |
| [10](../VYT-E2E-QFAE-10/), [11](../VYT-E2E-QFAE-11/) | DescriptiveStudy, HY, prior-only cohorts, opening anchors, decimal empirical rank, portfolio lifecycle and scenario transport | Common economic factors for historical option/future shocks, new conditional overlay using the original cash and pricing ledger. |

### Decision boundaries and handoff

* **QFAE-12A** requires revocable MBDC historical export, dated master, correction, withholding and licensed quote/depth grants, Dhan and hybrid qualification, BSS dependencies and configuration-only activation rehearsal. Obtain approved GMIE event IDs, publication, receipt, approval and revision, and independent physical/neutral variance attestations before empirical use. Verify the actual sampled grid, forward curve and liquidity population. No live grants were created.
* **QFAE-13** must verify sustained and worst-case jobs, scheduling and poll deadlines, parallel resource accounting, queue growth and backpressure, multi-instance failover, checkpoint and SQL retention cost, 200-level workload coexistence and operational sizing before deployment. Large grids can exhaust limits and should be partitioned into separately eligible studies.
* **QFAE-14** owns FE eligibility, downstream availability and QF-102–105 boundaries. Preserve evaluation-only isolation. GARCH, HAR-RV and predictive learning remain outside this implementation. **QFAE-15** owns consolidated mathematical and operational acceptance, the full register audit, live validation and OPS-09.
* Continue to withhold empirical parameter stability across market cuts, true out-of-time valuation, unexplained disruptions, unavailable margins and broker invoices. Complete wing mass, historical fills and physical crash probabilities are not available. A market model cannot establish event causality, economic ownership or guaranteed execution.
