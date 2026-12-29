# Private integration and configuration

The only entry point added is an optional block in the existing private historical batch. The wire envelope remains private-history-v1. An omitted block leaves research absent. A portfolio requested without the block still benefits from the portfolio-v2 coordinate correction. Preserve old result bytes for v1 replay. Version is part of the policy hash.

## Data flow and placement

| Work | Source and code | Execution and output |
|---|---|---|
| Tier 1 | Existing authorized quote, eligibility, parity, Greeks and liquidity paths | Unchanged. No advanced fitting on tick, no new topic, API or FE publication. |
| Tier 2 | HistoryAnalytics → HistoryPricing, MarketTape, AdvancedVolatility, ExposureHistory, ExchangeStudy and DescriptiveStudy | Existing immutable completed bars, dated terms and session clocks drive the requested pricing frame. Only the selected instant supplies the current chain. |
| Tier 3 | PortfolioStudy → PortfolioHistory, ResearchStudy.at → ShapeChecks, ResearchPortfolio | Explicit cuts only. Current marks, per-law residuals, grid diagnostics and conditional path exposures. Calibrate only with fitting supplied. |
| Tier 4 | Distribution, GeneratorCheck, Simulation, Calibration, Reaction and Extremes | Explicit historical batch on the private worker. Recovery requires the corresponding qualified surface. Historical diagnostics can be present with NO_ELIGIBLE_OPTIONS. Event outcomes stay in evaluationOnly. |
| Persistence | HistoryWorker / HistoryApplication | Pin the capture by digest, validate predecessor, scope, evidence and chronology, restore checked slices, serialize the immutable result and send it through the existing transactional Kafka and SQL projection protocol. Withdrawal carries no replacement calculations. SQL history remains addressable at the earlier knowledge cut. |

The worker reads one command per poll and serializes each reconstruction on that path. One study, no background fit queue and no shared mutable surface cache. Bound the job below the worker poll deadline and the original capture/output envelope. This is an isolated offline route. There is no new distributed admission scheduler or continuous recalibration service.

## Inputs

See the executable [request example](../../../src/test/java/com/qfae/ingestion/shadow/ResearchTest.java), [record definitions](../../../src/main/java/com/qfae/ingestion/shadow/ResearchStudy.java) and [earlier portfolio contract](../VYT-E2E-QFAE-11/contracts.md). Required lists/maps may be empty where specified. Counts below include admission ceilings. Every numerical fixture in the example is synthetic.

| Field | Policy |
|---|---|
| historyShock | Optional top-level convention with portfolio only. POINTS, RELATIVE, LOG_RETURN or SPOT_RELATIVE_FORWARD_POINTS. See [cash and shock definitions](methods.md). |
| research.version, known, cuts | Parameter revision label and knowledge instant no later than the valuation and job knowledge. Supply 1–256 strictly increasing unique instants through the market cut. A later parameter set yields PARAMETERS_NOT_AVAILABLE. All law replacements share the declared availability. |
| instruments, families | Empty instrument list selects eligible chain options. A whitelist selects comparison and calibration rows. Recovery uses the qualified original surface, stress uses the separately requested portfolio. Use distinct nonempty family names ANALYTIC, CRR, GBM_MC, HESTON, HESTON_MC, SABR, MERTON, MERTON_MC, BATES, BATES_MC, KOU, KOU_MC. SVI/SSVI comparisons accompany eligible fits. Dupire is an interval diagnostic. |
| law | sigma≥0, optional Heston(v0≥0, kappa>0, theta≥0, xi≥0, abs(rho)<1), Jump(intensity≥0, mean, sd≥0), Kou(intensity≥0, up in [0,1], etaUp>1, etaDown>0), Sabr(alpha>0, beta in [0,1], abs(rho)<1, nu≥0, positive maxAbsLogK and maxNuRootT). Corresponding laws mandatory for each requested family. Bates needs Heston and Jump. |
| budget | steps 2–8192, panels 8–65536 divisible by 4, positive cutoff and price precision, poissonTerms 2–10000 and poissonError in [1e−15,1). |
| mc | Required for stochastic families and cash drops. seed, samples≥4, steps per date interval 1–4096, streams up to min(256,samples/2), threads 1–min(16,streams), antithetic, control and positive critical. Up to 100 million sample steps including the actual grid. Up to 256 contracts and λT≤256. |
| cash | Up to 64 distinct dated evidence keys with underlying, ex, known and positive amount. Only single spot GBM scenarios with continuous yield zero and control disabled. Missing applicable cash or unqualified timing is explicit. |
| stress, overrides | Deterministic subset of requested families. Supply existing named portfolio scenarios. Up to 512 exact name to complete replacement-law mappings. Other paths transport a single annualized change. Joint option PV uses requested stochastic families. |
| fitting | Optional starts 2–8, iterations 1–100, positive huber and tolerance, minPivot in (0,1), weight PRICE, TICK, VEGA or INTERVAL, freeBeta, minStrikes≥4 and minTenors≥2 for joint fitting. Require surplus observations. No previous fit is used as a current result. |
| recovery, validation | Optional local cells 4–512, steps 2–512, positive minDensityFactor and maxError, quantile in (0,1). Optional generator instrument, relative step in (0,0.1) and even panels 16–2048. |
| monitor, extremes | Up to 64 series. Require 16≤minimum≤lookback≤4096, 5≤local<minimum, family≥lookback, 0<alpha<0.5, alpha/family>1e−14, higher>threshold>0, 8≤clusters≤lookback, 0≤quiet<lookback, 40–2048 bootstrap draws, seed, tail in (0,0.5) and positive tolerance for shape stability. |
| releases, expectations | Up to 64 distinct GMIE releases, each with positive before and after summing to at most 4096 bars. Up to 256 separately authorized Q/P expectation pairs under INTEGRATED_LOG_QV. See [measurement definitions](methods.md). These fields are an approved-capture boundary. They cannot validate a producer's real-world entitlement by themselves. |
| limits | Positive observations≤4096, work≤500 million units, bytes≤8 million and cache≤100000. Use stricter values when the parent report is large. Work units estimate arithmetic, including N² induction, quadrature panels, path dates, fits, PDE and bootstrap. They are neither CPU deadlines nor exact heap limits. Reject exceeded budgets. |

## Output and lineage

Each report identifies measure/view, dataset revision, knowledge, settings, policy hash, charged work, cache hits and retained deterministic evaluations. A logical cut binds series, frame and instant. Its revision also binds dataset, cause, knowledge, parameters, surface identity, results, diagnostics and exclusions. Row instrument, coordinate and bar IDs join immutable bars and pricing evidence for venue, segment, underlying, right, effective terms, tick, dated lot, input observations and generation. Book point IDs reference authorized band evidence. Source fields absent in the original evidence remain absent. Affected revisions are recomputed by historical replay. Request-local price keys include family, exact input and full law. No keys survive replacement, withdrawal or restart.

For example, the fixture requests two expiries and 28 options, σ=0.20, Heston (0.04,1.7,0.05,0.42,−0.6), an independent normal jump law (0.5,−0.08,0.14), Kou (0.5,0.3,16,9) and SABR (0.2,1,−0.25,0.4). A qualified close and BBO can differ. Estimated price, signed close residual and inside-spread flag therefore answer distinct questions. Report failures per model or exclusion, retain omitted mass and absent sensitivities, and never replace an unavailable leg with zero. Numerical uncertainties, method, work, calibration splits and observation counts remain separate from empirical relevance.

NIFTY-only instrument scope and disabled BANKNIFTY remain unchanged. No executable spot, contextual India VIX only, comparative BSE outside the production path. No Dhan or hybrid promotion. No authority to acquire GMIE releases, constituent reference data, volatility parameters, physical forecasts or positions. Approved synthetic requests exercise the contract. Authorized upstream attestations, revocations and independent data rights remain QFAE-12A.
