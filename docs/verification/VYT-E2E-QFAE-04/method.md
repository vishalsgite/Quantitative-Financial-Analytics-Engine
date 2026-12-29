# Financial definitions and coverage

The calculations are independent descriptive estimates. The sources define no guaranteed direction or exchange settlement. Reviewed 2026-12-29.

## Sampling

A bar uses [start,end) in an attested Asia/Kolkata session. UTC instants identify both endpoints. Opening anchor, holidays, early closes, expiry and permitted exceptions come from the dated manifest or contract day. See [NSE contract specifications](https://www.nseindia.com/products-services/equity-derivatives-contract-specifications) and [the exchange holiday circular](https://archives.nseindia.com/content/circulars/CMTR71775.pdf). No universal session length, day count of trading days, expiry weekday, step or lot follows from those sources. The synthetic calendar includes deliberately short sessions.

Only finished, authorized, positive finite OHLC with low <= open,close <= high support logarithms. Aggregate first open, maximum high, minimum low and final close in economic order. Sum interval quantities once. A separately attested session counter starts at session zero, then contributes successive differences. A gap or decrease cancels affected volume. Use the last OI snapshot and a compatible predecessor. Never fill a missing slot. The worker refuses finer or nonintegral intraday resampling. A final partial bucket ends at the actual close. The active window ends at the last completed interval of each session for intraday, or at the final covered session for daily. A missing complete session against the calendar fails validation. A gap or binding/source change breaks comparisons. Separate scheduled segments require separate captures.

## Formula register

Write lower-case letters for natural logarithms of their corresponding OHLC prices. Use m completed bars and n=m-1 adjacent pairs. All variances are squared log units, all volatilities are their nonnegative square roots. The shared PointInTimeVolatility window requires three bars for comparable statistical output even where a single valid range is mathematically defined. The summed-square and decomposition paths also support one valid pair. A constant window is valid. A failed domain, denominator or coverage check yields no estimate. Results retain the actual member IDs.

| ID | Quantity and sample convention | Assumption and reference |
|---|---|---|
| QF-028 | Sum of centered squared changes in c divided by n-1 | Comparable independent increments for sample variance, no fixes across gaps. Two returns minimum. |
| QF-029 | Mean of (h-l)^2 / (4 ln 2) over m bars | Continuous range with zero drift. Discrete highs and lows can understate it. [Parkinson, 1980](https://www-2.rotman.utoronto.ca/~kan/3032/pdf/FinancialAssetReturns/Parkinson_JB_1980.pdf) |
| QF-030 | Mean of (h-l)^2 / 2 - (2 ln 2 - 1)(c-o)^2 | Continuous driftless interval, excludes opening jumps. [Garman and Klass, 1980](https://ideas.repec.org/a/ucp/jnlbus/v53y1980i1p67-78.html) |
| QF-031 | Mean of (h-o)(h-c)+(l-o)(l-c) | Allows drift within the continuous interval. [Rogers and Satchell, 1991](https://doi.org/10.1214/aoap/1177005835) |
| QF-032 | On the n sessions with a prior close, sample variance of g plus k times sample variance of d plus (1-k) times their RS mean. k=0.34/(1.34+(n+1)/(n-1)). Both variances divide by n-1. | Daily only. Opening jumps distinguished from continuous intraday diffusion. [Yang and Zhang, 2000](https://doi.org/10.1086/209650) |
| QF-033 | RV=sum of squared log close increments, no centering or divisor. Its root is realized volatility from first close to final close. Intraday excludes the unobserved move into the first close. | Sampling-dependent path variation, sensitive to noise and jumps. [Andersen et al., NBER 8160](https://www.nber.org/papers/w8160) |
| QF-034 | g=o minus previous c, d=c-o. Retain g,d,g²,d²,2gd and (g+d)² per successive session pair. | Sum the components over the same pairs to reconcile uncentered variation. Open-to-close net movement differs from an intraday squared-return path. |

[Independent estimator definitions in TTR](https://cran.rstudio.org/web/packages/TTR/refman/TTR.html) also specify drift, opening jumps and annualization. All seven use linear work and at most linear space per window after ordering. Stable log ratios and the existing centered variance and range kernels run at scale one. A separate, finite positive attested periods-per-year multiplier scales variance only on complete uniform windows. Volatility scales by its root. No extrapolation of integrated RV. The mixed final intraday bucket retains integrated variation and withholds annual and uniform-period estimators. Rebuild all windows on replacement, including the predecessor-dependent next session.

## Pricing

HistoryPricing groups by the same grid, expiry instant, aligned provider and reference cohort. HISTORICAL_CLOSE supplies a per-underlying-unit premium. ACT/365F dated rate and dividend curves must have been known at the valuation time. Fixed-forward Black-76 requires the exact observed future and explicitly assumes that coordinate. BSM uses the index. The half-tick Brent solver, repriced premium, eight derivatives, total variance, log-moneyness, carry forward, aligned basis and independent European close-parity discrepancy retain QFAE-02 units. Closes can reflect asynchronous trades. They cannot establish executable bounds or the quoted surface. IV repricing verifies inversion only. No independent volatility is supplied in this capture format.

Only after a complete spot close grid reaches the exact maturity does evaluationOnly compare integrated implied and realized variance and their annual ACT/365F roots. Its availability is the full revision knowledge cut. No later outcome enters the inversion, an earlier decision, or a live service. Historical capture time cannot establish that the data was available in real time. See the previous [pricing controls](../VYT-E2E-QFAE-02/) and [authority decisions](../VYT-E2E-QFAE-03/).
