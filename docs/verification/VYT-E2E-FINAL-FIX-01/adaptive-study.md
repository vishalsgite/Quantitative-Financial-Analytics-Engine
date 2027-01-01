# Conditional historical model decisions

## Authority and activation

The new decision answers one question. Which of the approved conditional European pricing laws can support comparable historical premium diagnostics in INR per unit? The result is private research at the approved capture's knowledge time. It cannot set the live pricing coordinate, authorize a quote, rank unrelated estimators, grant analytical rights or promote a model for forecasting. Keep production settings unchanged.

1. Upgrade private readers and writers as a compatible set before enabling the extension. A legacy binary can reject an unfamiliar request. Omit `research.adaptive` for the existing v2/v3 wire. Preserve earlier capture bytes and predecessor order.
2. Submit a new approved immutable HistoryBatch through the existing `--private-history` or authorized import path. Use an isolated historical worker with bounded CPU, heap, command size, rows, retention and independent Kafka ownership. The new policy is optional. No database or topic change is needed by this extension.
3. HistoryWorker checks identity, approval, predecessor and view, then rebuilds qualified bars, carry and pricing in HistoryAnalytics. AdvancedVolatility supplies Variation windows, prior-only robust jump tests, hysteresis, persistence and optional ATM, slope and curvature motion. MarketTape supplies qualified books. ResearchStudy invokes AdaptiveStudy once per requested cut and reuses the existing model, calibration, inversion, static shape and pricing kernels.
4. Read `reconstruction.research.cuts[].decision` in a model-study-v4 envelope. Resolve estimates by method name and bar against `observations`, `chains` and `bars`. Resolve option, underlying, settlement terms, exact maturity, source, master, dated binding, quantity evidence and session through the approved parent. Verify the original digest and private projection. An inner predecessor links ordered decisions in this replay. The parent predecessor links corrections between captures. A withdrawal has no reconstruction. Preserve the old knowledge view without reviving it as current.

The legacy Spring VolatilityRegimeDetector and RegimeTransitionService own mutable state for separate serving calculations. The bounded historical path uses its existing revision-local Variation state. No Spring tracker, post-event outcome or ex-post realized horizon is imported. The study rebuilds deterministically over a supplied ordered cut range. Separate jobs carry no hidden incumbent.

## Configuring adaptive-close-v1

The synthetic `AdaptiveStudyTest.task` gives an executable example. Each policy field is explicit. Choose limits by independent validation for each universe and horizon. Test values are fixture settings only.

| Setting | Interpretation |
| --- | --- |
| independent | Family to evidence label, trainedThrough and exclusive validUntil. Approval binds the policy, known instant, parameters and source. Training and availability must precede a scored cut. The worker checks clocks and identities but cannot establish truth of an external provenance claim. |
| restrictions | Bounded negative evidence with effective interval, known time, reason and authority reference. An approved restriction can only inhibit evaluation. No price move confirms a halt or event cause. |
| minPopulation, historyCuts, persistence | Minimum comparable prior sample, contiguous validation cuts and successive qualifying challenges before a change. Invalidity removes a candidate immediately. |
| maxFamilyWork | Positive independent per-family admission ceiling in the existing research work units. Price work uses uncached cost over the required population. Fit work also reserves the configured starts, iterations, observations and holdout splits. A refusal is explicit in the schedule. |
| minImprovement, switchingCost | Extra improvement required in INR per unit above the incumbent on the retained common target population. Ambiguous order keeps a still valid incumbent or baseline. |
| maxError, maxNumerical, maxDisagreement | Prior absolute-error ceiling, permitted numerical uncertainty and current inter-model dispersion ceiling in INR per unit. |
| maxSpreadTicks, requireBook | Guard wide or unavailable books. If books are optional the unquoted target remains a close. A close is never evidence of executability. |
| wingLogK, nearExpiryMs | Absolute log-moneyness partition and remaining maturity partition. |
| refitMs, fitLifetimeMs, maxHeldRmse, maxInfluence | Minimum refit spacing within a compatible segment, exclusive age limit, held-price threshold in INR per unit and local influence ceiling. |

## Scope and decisions

| Family | Handling |
| --- | --- |
| ANALYTIC | Mandatory configured BSM or Black-76 with exact forward and approved carry rules. Explicit independent volatility is required for selection. No option IV inverted from that same close enters the candidate baseline. |
| HESTON | Changing variance or elevated conditions can trigger evaluation with approved inputs. A Feller warning alone does not establish failure. |
| SABR | Evaluate within supported log-strike and volatility-time domain. Failed wings stay visible and cannot win on a restricted set. |
| MERTON, KOU, BATES | A qualified jump statistic can enable supplied jump laws. Bates additionally requires variance evidence. The asymmetric law must be independently approved. Observed shock direction does not estimate its parameters. |
| CRR and Monte Carlo | Conditional numerical controls with independent convergence or simulation diagnostics. They cannot win as distinct economic laws. |
| SVI, SSVI | Same-cut surface reconstructions. They remain diagnostics outside the independent premium ranking. |
| Dupire, Breeden-Litzenberger, asynchronous covariance and event outcomes | Retain the existing independent questions, derivative support, point-in-time and uncertainty gates. No comparison to a European premium error. |

Use exact bar identity, instrument, coordinate, expiry, source, pricing terms and target unit. The population hash is independent of model ordering. `scores` spans the requested columns. `applicable` restricts the table to valuation laws with supplied or past-fitted support, including partially valued wings. Each includes union and common counts, own and common-set errors, exclusion reasons and grouped excluded tails. Compare the bar population with `required` and `unavailable` on every cut. Without an explicit instrument list the required options come from the approved session pins. Even an option with wholly unproven pages remains in this denominator. The selector cannot infer a contract omitted from the approved universe itself.

Coverage loss, a source break or a known restriction erases applicable state. A restriction in the observed prefix also masks the affected Variation window on a sparse request. The interruption and two subsequent rolling windows cannot generate a fresh jump signal. A later approved clean observation can support the baseline during warmup. Supply all authoritative negative intervals, including auction, closure and unconfirmed reopening. These evidence tags constrain this private decision only. They cannot change upstream authority.

For a fixed model and key the residual is estimated price minus observed close. Average absolute residuals directly. Compute equal-weight RMS by scaling squares to the largest magnitude. Report relative error only above one tick and retain premium, tick, IV, vega, numerical and book diagnostics at their respective observed denominators. The group key combines exact expiry, moneyness, wing, tenor, right, session, quote support, known event and regime. Bar identity supports further per-instrument and strike analysis.

Only candidates with complete eligible coverage, admissible prices, parity, monotonicity, convexity, matched calendar and numerical support enter a later rolling comparison. The selector uses prior full-support losses on a stable population, applied to the next cut. Current close residuals enter later evidence only. It checks worst partitions, maximum error and pairwise group degradation so a dense ATM sample cannot pay for a deteriorated tail. Ties do not imply statistical superiority. A margin and successive favorable windows are required. A fallback is a conditional reference, never a probability or recommendation. A missing target, failed mark, unusable baseline, conflicting observation, excessive disagreement or failed book requirement withholds. The data source, continuity, regime, level/shape changes, challenger, streak, prior method, validation, selected method and parameter fingerprints distinguish algorithm changes from economic changes.

When fitting is requested, current calibration uses the existing deterministic bounded multi-start optimizer. It separates full, held-strike and joint Heston held-tenor runs. Local identification, held support, residual and influence checks are mandatory. Only an earlier eligible fit can price a later cut. A still eligible fit may warm-start its own full refit. Held-strike and held-tenor checks always start independently. Refusal, expiration, source change and incompatible regimes invalidate reuse. SVI/SSVI warm starts retain their own lineage checks. No research algorithm runs on every incoming market packet. Command-wide work, cache and envelope refusals terminate the affected job without truncated success. Per-family call counts and elapsed nanoseconds go to separate bounded worker diagnostics. Timings never alter deterministic financial bytes.

## Interpretation limits

Historical closes may have been ingested or corrected later. Decision availability is bounded by the original approved knowledge cut and observed committed delivery. An internal economic cut or walk-forward split cannot establish historical live availability. Recompute at a separately approved earlier knowledge cut to test what was then knowable. No empirical superiority, commercial entitlement, official exchange parity, forecast quality, public analytics promotion or downstream acceptance follows.

## Verification

The synthetic sequence uses short daily sessions to exercise the historical path. One replay holds the analytic baseline, records a SABR challenge, selects SABR after a second eligible prior window and retains it twice. The corrected replay returns to the baseline on a later regime change. A negative shock opens all six configured valuation candidates. Its changed regime has no comparable prior sample, so the qualified baseline remains. The same movement with a known feed restriction produces no selection. A shock skipped by a sparse request still inhibits a fresh jump signal when its source was restricted. Replaying historical cuts with one later capture cannot establish contemporaneous live availability.

The 28-row comparison control gives A an own error of 0.04 on ten rows and B an own error of about 0.4009364 on 28. On the ten common rows their RMS errors are 0.04 and 0.01. The study retains the 18 unsupported wing rows separately. Consumers of the earlier own-score list must use the new table before comparing candidates.

The positive shock also exposed a numerical failure in a deep trial point of Brent inversion. Two independently rounded normal probabilities became the same subnormal value. Multiplying by unequal coordinates gave negative time value even though a well-conditioned root existed elsewhere in the bracket. For tails with both arguments at least 37 standard deviations from the mean, the pricing kernel now factors out the common discounted density and evaluates the Mills ratio difference in divided-difference form. Existing price and IV tolerances still apply. PricingNumericsTest checks both rights, the eventual interior roots and a large-scale, representable time value below CDF precision. When a mark itself cannot identify IV the study leaves the IV residual absent. A deterministic lower-bound result only describes the represented premium.

Run `mvn -o -B "-Dtest=AdaptiveStudyTest,ResearchTest,PricingNumericsTest" test` with Java 21 and populated dependencies. To retain the synthetic request and result examples set `-Dqfae.modelEvidence=<new empty scratch directory>`. Use the QFAE-12 packaged rehearsal procedure with a new scratch directory and the `adaptive` argument for the dedicated PostgreSQL and embedded Kafka replay control. Preserve each attempt independently. A clean process exit alone does not establish financial correctness.
