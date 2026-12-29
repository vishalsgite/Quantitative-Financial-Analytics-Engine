# VYT-E2E-QFAE-11 • Portfolio and strategy analytics

**Implemented and verified for the demonstrated offline scope. Broader scenario coverage remains partial.** Both QFAE-10 defects have permanent regression tests. The portfolio workflow runs through the actual private history worker. All new market populations, positions, costs and final publications used in this folder are synthetic. There is no broker, real holding, forecast, account risk check, executable strategy, public FE event or production enablement.

* [Source, regression, oracle, integration and resource evidence](evidence.md)
* [Assumptions, catalogue and mathematical definitions](methods.md)
* [Configuration, source authority and execution paths](contracts.md)
* [Official documents, quantitative references and conflicting statements](sources.md)
* [Reproduction](run.md) and [independent checks](checks/)

## Acceptance by original ID

Historical here means private replay of approved synthetic captures, including corrections. No row has licensed real-history or live validation. A pass qualifies only the named scope.

| ID | Implementation | Independent / synthetic | Historical workflow | Dependence and live validation |
|---|---|---|---|---|
| QF-086 price action | IMPLEMENTED_AND_VERIFIED | Session-bound opening, held prefix, withdrawal, correction, multiple gaps, delayed and short schedules | Reproduce and SessionRiskTest through HistoryAnalytics | Approved dated session calendar. Live opening qualification pending |
| QF-087 technical indicators | IMPLEMENTED_AND_VERIFIED for declared conventions | Prior indicator oracle plus reflected SAR, batch Supertrend, shapes, boundary, flat, warm-up and seasonal-volume checks | Recursive mutation, session interruption, private descriptive replay | No general empirical validity or live comparison claim |
| QF-089 market profile | PARTIAL | Initial balance, four deterministic outcomes, observed and inferred bins, developing and completed controls | Native trade and bar profiles stay distinct in committed results | PROVIDER_DEPENDENT for residence, auctions, interval coverage and halt decisions |
| QF-090 distributions | IMPLEMENTED_AND_VERIFIED | Exact integer and fractional tail enumeration, tiny tail, gain, repeat, invalid and flat cases | Daily log-return population and 100 synchronous INR increments | Descriptive only. Real-market distribution unverified |
| QF-096 abnormalities | PARTIAL | Prior-only seasonal controls, separate expiry, clock, schedule and spread strata, interruption reset | Historical and native alert tests | No empirical threshold calibration, inferred misconduct or complete attribution of data faults |
| QF-097 strategy payoff | IMPLEMENTED_AND_VERIFIED for declared contracts | All 33 recipes and reverses plus custom packages. Arbitrary affine partitions, no-root and flat regions, unbounded and bounded tails | Private marked, settled and surviving populations. Gross and affine-cost diagrams | Effective entry, settlement, contract and fee evidence required. No live execution |
| QF-098 scenario completeness | PARTIAL | Deterministic price, term, volatility, time, funding and displayed stresses, Greeks, hedge and risk diagnostics | Triggered multi-date paths, fitted surfaces, stale depth, corrections and restart | Remaining gaps below. Margin, invoice and executable parity unavailable |

## Requirement map

| User sections | Verdict and evidence |
|---|---|
| 1–2, 5–6 | PASS for scope, custody, baseline, inventory, research and original ownership. QF-098 has the narrower result above. |
| 3 | PASS for both corrected reproductions. |
| 4 | PARTIAL for real residence and empirical abnormality evidence. All three have additional offline controls. |
| 7–8 | PASS for immutable hypothetical terms, validated templates, aliases by orientation, user-defined sizes and combined portfolios. Custom submissions must use the ordered signed leg contract. |
| 9 | PASS for exact common-expiry gross and affine schedules. PARTIAL for global adjusted roots with discontinuous or capped variable charges. |
| 10 | PASS for conditional and approved final paths. No scalar mixed-expiry breakeven. |
| 11–12 | PASS for calibrated BSM, exact-forward Black-76, independent volatility limit, dated continuous carry, coordinate-specific and frozen-basis shock risk. PARTIAL for direct discrete-dividend scenario repricing and trade-level LTP entry verification. |
| 13–15 | PASS for bounded deterministic paths, five transport assumptions, full revaluation, selected Taylor contributions and reconciliation. A waterfall permutation analysis and a stochastic model are outside the delivered comparisons. |
| 16 | PASS for up to three independent instantaneous hedge targets, lot neighborhoods and depth/cost diagnostics using active instruments. No execution planner or external hedge universe. |
| 17–18 | PARTIAL for account-specific costs, broker margin, liquidity time series and historical coverage. The deterministic plan, grouped fills, gross INR risk and historical-shock population have synthetic controls. |
| 19–20 | PASS for conditional close-based checks and signed strategy diagnostics. PARTIAL for executable cross-leg verification and market-wide strike search. No certified arbitrage. |
| 21–23 | PASS for the private capture boundary, deterministic replay, bounded configuration and committed workflow. No continuous live portfolio channel. |
| 24–26 | PASS for the listed offline identities, application verification and measured workloads. Sustained operations remain open. |
| 27–30 | Documentation, reproducible scripts, original gate updates and handoff in this revision. Git publication and final remote match are checked after the evidence commit. |

## What remains

1. One complete dated fee plan per study. Individual order grouping, elective financing and fixed cash are declared. There is no contract-note rounding engine, split-effective tariff ledger, actual futures variation interest account, SPAN data or official margin. Unsupported global fee roots remain unavailable.
2. Direct pre-expiry support uses the existing continuous-yield and exact-forward pricing chain. Discrete dividends remain a separate exchange-study comparison. Market LTP, book liquidation, settlement, market-calibrated premium and historical close keep separate evidence. There is no independent liquidity history inferred from bars or ordered path drawdown across unrelated stress scenarios.
3. Current historical shifts use the fixed surviving population, eligible simultaneous price/IV/carry changes and a gross ledger. The method is conditional on that population. A particular historical selection cannot demonstrate freedom from wider survivorship bias. Quality, rights, calendar gaps, and grouped clocks can limit comparisons.
4. Real quote provenance, reauthorization and historical export require QFAE-12A. Keep ordinary Dhan and hybrid input restricted. No broker activation. Require authoritative economic and availability clocks, provider and master generation, correction/withdrawal history, independent side unit evidence, grants, revocation and BSS ownership. No actual index constituent exercise basket, BSE/ICCL parity or new index scope. Preserve India VIX 26.66 versus 26.67 precision uncertainty.
5. QFAE-13 owns sustained load, concurrent portfolio stress, distributed recovery and deployment. QFAE-14 owns FE ingestion and QF-102–105 boundaries. S5 owns probabilities, forecasts and training. QFAE-15 retains the full 105-item audit and outstanding OPS-09, including external live acceptance. BANKNIFTY stays disabled.

## QFAE-12 handoff

Start from the verified published evidence commit and its matching build ledger. Keep the two reproduction outputs, three earlier admission controls and the portfolio surface-revision regression. Use the exact terminal diagram, dated BSM/Black-76 and distinct price axes as references. Add CRR convergence and independently seeded Monte Carlo checks first, then Heston, SABR, Dupire, Merton jumps and Breeden–Litzenberger with explicit support, carry, grid convergence, tails and probability-mass diagnostics. Test Itô and PDE consistency and assumption-specific differences. Keep expected physical variance and independent risk-neutral evidence outstanding under QF-044. Use the same private bounded worker and leave predictive outputs to their owners.
