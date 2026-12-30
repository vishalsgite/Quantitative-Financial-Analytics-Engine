# Mathematical specification

## PRE-LIVE-01-R1 qualification

Monitored research uses model-study-v3. The survival-rank GPD fit computes the second L-moment from weighted adjacent spacings, verifies relative conditioning, finite support, stability and finite mean before releasing tail loss. Unidentified tails retain counts and withhold estimates. Unmonitored studies retain model-study-v2. Surface inputs require distinct increasing contractual strikes and log coordinates, supported maturities and compatible warm starts. Centered close location remains (2C − H − L)/(H − L) for positive range, preserving signed money flow. See [formulas, exclusions and numerical comparisons](../verification/VYT-E2E-QFAE-PRE-LIVE-01-R1/math/).

## QFAE-12 Portfolio-v2 and model-study-v1

Apply a historical shock once to each economic coordinate. Price discounted European claims under the declared conditional measure, check diffusion or jump generators and compare against explicit eligible observations. Recover Q density and local variance inside calibrated support only. Keep fitted Q prices, historical jump and tail diagnostics, and completed event outcomes separate. The linked specification defines probability, time, price and numerical error conventions. See the [QFAE-12 record](../verification/VYT-E2E-QFAE-12/methods.md).

## QFAE-11 hypothetical portfolios

For common expiry use the exact piecewise sum of signed European exercise and futures economic variation on the nonnegative price domain. Keep entry premium, declared cash and financing, incurred and hypothetical exit charges separate. Use conditional multi-date settlement and full surviving-leg repricing for calendars. Retain raw risk axes, labelled frozen-carry shocks, conditioned sensitivity hedges and observed-depth limits. For decimal p and n observations the empirical lower-tail rank is ceil(p n) in decimal, with only fractional remaining mass in ES. Opening evidence is anchored to the actual session. See [formulas and strategy recipes](../verification/VYT-E2E-QFAE-11/methods.md). See the [QFAE-11 evidence](../verification/VYT-E2E-QFAE-11/).

## QFAE-10 descriptive studies

Only confirmed sign reversals enter gamma-flip movement. Overlapping trade windows reconcile per venue and final close evidence follows the dated determination. The [study methods](../verification/VYT-E2E-QFAE-10/methods.md) and [indicator register](../verification/VYT-E2E-QFAE-10/indicators.md) define bounded price, distribution, profile, correlation, discovery, stationarity and alert conventions. See the [QFAE-10 evidence](../verification/VYT-E2E-QFAE-10/).

## QFAE-09 independent exchange comparisons

In the price-return lane sum eligible shares times INR price times IWF and divide by the approved INR-per-point divisor. Separate capital changes at adjusted references from economic contributions. India VIX uses exact monthly futures, screened and spline-filled premiums and integrated 30-day variance. Keep final CTS constituent VWAP, auction close, model values, observed prices and conditional clearing references distinct. [Equations and dated register](../verification/VYT-E2E-QFAE-09/methods.md). See the [QFAE-09 evidence](../verification/VYT-E2E-QFAE-09/).

## QFAE-08 advanced sensitivities and dated scenarios

Use the explicit [partial derivatives, units and hedge conventions](../verification/VYT-E2E-QFAE-08/method.md). Integrated RV remains a sum over the sample prefix. Dynamics and realized seasonality require full matching windows. Consecutive successful IVs must reference adjacent logical buckets under the same dated contract and context. See the [QFAE-08 evidence](../verification/VYT-E2E-QFAE-08/).

## QFAE-07 variation and private surfaces

The [advanced definitions](../verification/VYT-E2E-QFAE-07/method.md) cover signed variation, EWMA, bipower, Parzen, local jump diagnostics, descriptive regimes, SVI, SSVI and compatible contextual India VIX. Keep forward total variance, observed premium, historical estimate, ex-post evaluation and physical expectation distinct. See the [QFAE-07 evidence](../verification/VYT-E2E-QFAE-07/).

## QFAE-06 observed liquidity and field continuity

The [liquidity definitions](../verification/VYT-E2E-QFAE-06/method.md) distinguish rank changes, visible quantity at a price, sampled delivery, transaction classifications and evaluation-only price responses. Use independent quantity proof cohorts for positioning. See the [QFAE-06 evidence](../verification/VYT-E2E-QFAE-06/).

## QFAE-05 positioning

The [positioning definitions](../verification/VYT-E2E-QFAE-05/method.md) govern QF-054 through QF-067. Use independently evidenced underlying units and actual economic elapsed seconds. Standard PCR uses put over call OI. Settlement scenarios use the full minimizing interval. Both roll definitions name their included maturities. Price/OI classifications are descriptive proxies with no ownership or forecast implication.

## QFAE-04 historical estimates

Use the [complete definitions, coverage and references](../verification/VYT-E2E-QFAE-04/method.md) for QF-028 through QF-034. Use sample close variance, mean range estimators, paired-session Yang-Zhang and uncentered realized variation over observed adjacent closes. The squared daily return includes twice the overnight by intraday product. Never annualize an irregular partial grid. Evaluate matched IV outcomes only after maturity.

## QFAE-03 field conventions

Provider differences are first selected minus the other eligible observation in the same units. Vendor diagnostics use converted vendor minus internal, absolute magnitude and absolute residual divided by the magnitude of the internal value where finite and nonzero. Price ticks require an observed matching premium basis and a positive tick. IV percent divides by 100, Vega per point multiplies by 100 and a documented 365-day Theta multiplies by 365 for annual comparison. No daily or spot convention is inferred. A counter reset, source change or unproved reference continuity cannot supply an economic delta.

Displayed liquidity uses the ordered, validated native book. Shorter views are prefixes of that book with explicit capacity and derivation. Cumulative side quantity is the sum to the requested rank. The spread is best ask less best bid. Sweep VWAP uses only filled displayed units, with any remainder separate. [Provider evidence](../verification/VYT-E2E-QFAE-03/providers.md).

## QFAE-02 automatic pricing

Use the M01-M16 European kernels and annual elapsed-time derivatives below. A fixed forward can be a deliberately selected observed future proxy or a construction from the admitted spot. In the latter case F = S exp((r-q)T) and the source observation stays spot. Hold F fixed when differentiating Black-76. The same premium under equivalent assumptions does not imply matching sensitivities. Delta notional uses the selected coordinate x, and a 1% curvature amount is Gamma times (0.01 x) squared divided by two, scaled by verified units once.

A dated discount knot supplies D directly or a continuous, annual effective or simple decimal rate. Interpolate log D between bracketing knots with ACT/365F. A rolling curve uses the remaining tenor. An absolute curve uses D(expiry)/D(market) with D(origin)=1. Apply the same operation independently to the dividend discount. No extrapolation. Scalar assumptions explicitly cover all maturities while valid. A missing curve tenor withholds that maturity.

Parity intervals use the call bid against the put ask and vice versa. At three or more synchronous distinct pairs report the median midpoint, median absolute deviation and intersection bounds. A negative intersection width is a discrepancy. Neither the aggregate nor its constituents are pricing inputs. See the [method register](../verification/VYT-E2E-QFAE-02/methods.md) for clocks, units, controls and limits.

## VYT-E2E-QFAE-01-R1

Revisions rerun the complete registered PointInTimeVolatility window with its own dated slots, original units and pins plus independently approved source replacements. Re-evaluate both neighboring returns. Preserve distinct source, review, calculation and availability times. Reject incompatible frequency and annualization. Do not derive an option premium or IV from an amended OHLC close in place of an observed book. ResearchBatch evaluates explicit matched legs with the configured numerical policy and dated carry, and reports signed hypothetical changes in supplied units without serving authority.

For adjacent, qualified strict ATM slices at the same market and knowledge cut, annual forward variance is (w₂ − w₁)/(T₂ − T₁) with w = σ²T and positive ACT/365F tenor distance. ResearchBatch compares log-moneyness zero within both supported grids. Calendar inversions leave the interval empty. Each original mark and slice remains independently visible. The estimated grid does not supply missing strict terms.

## VYT-E2E-QFAE-01 additional private conventions

QuotedSurface version estimated-fixed-forward-paired-l2-v1 takes synchronous qualified call/put pairs, one independent matched forward F, tenor T and discount D. For each actual strike K let H = D(F−K). Bound C between max(call bid, put bid + H, 0, H) and min(call ask, put ask + H, DF). Require −D ≤ successive slopes ≤ 0 and nondecreasing slopes across actual strike distances. The paired equal-weight squared midpoint displacement has target (call mid + put mid + H)/2. Test feasibility using the convex minorant of the tightened upper bounds, then project by Dykstra sweeps. Machine roundoff scales with DF. Exhausted work and infeasible constraints are distinct. Derive P = C−H. Keep original quotes, IV and flags unchanged.

Invert the OTM fitted premium under existing identification checks. Interpolate σ²T at zero log(K/F) only between qualified bracketing nodes. This estimate cannot replace a traded or midpoint mark. A local fit does not certify other dates or unobserved strikes.

DatedCarry uses ACT/365F, log-discount interpolation within each authorized knot interval and continuous annualized equivalent rates. HHI is the sum of squared eligible unit shares per side. Magnitudes apply verified quantity conversion once. A one percent curvature amount is ½|Γ|·(0.01 S)² times units. This differs from a delta-notional change. Signed diagnostic repricing retains the frozen-volatility counterfactual, Δx·Δσ vanna, Δx·elapsed-years charm and the Taylor remainder. See [numerical controls](../verification/VYT-E2E-QFAE-01/09-14-NUMERICAL.md) and [display and leg diagnostics](../verification/VYT-E2E-QFAE-01/15-19-ANALYTICS.md).

This document applies to Quantitative Financial Analytics Engine (QFAE), Service 2.

## Batch 3 executable conventions

For narrow width `w = sigma × sqrt(T)`, the European kernel evaluates the central CDF interval through the normal density integral. With `z = -abs(log(F/K))/w`, the interval is `w × phi(z) × (1 + (z²−1)w²/24)` for `w < 10^-4` and `abs(z) <= 8`. This keeps the extrinsic value representable when the two CDF evaluations would lose their difference. The ordinary tail formulas continue outside that domain.

IV conditioning checks whether repricing brackets the required premium interval within the configured numerical or market volatility radius. The local `halfTick / Vega` field remains a linearized diagnostic. A valid exact quote or mathematical limit can be unidentifiable after market tick uncertainty is applied.

Final shortened intraday slots retain the unannualized squared-return sum, with an explicit incompatible-period status for fixed-frequency annualized estimates. The caller supplies a calendar-derived schedule and a single instrument binding. Equal correction sequence requires identical correction identity and lineage. Daily Yang–Zhang requires successive verified sessions and their previous close.

M17–M22 reuse the existing estimators with finite OHLC checks and exact zero variance. Close-to-close requires at least two true adjacent close returns. Parkinson, Garman–Klass and Rogers–Satchell use all accepted window OHLC bars. Yang–Zhang uses successive verified daily sessions and one additional prior close. Intraday realized variance in the explicit window is the unannualized sum of squared adjacent close returns and carries its coverage window. The caller supplies frequency and annualization. Range and daily estimators retain their individual statistical assumptions.

For M23, prior samples use an exact contract/model/premium/reference/version cohort, a strict prior event-time cutoff and a knowledge cutoff. Percentile ties use midpoint rank and a flat sample has no IV rank. Volatility and variance comparisons require a common explicit horizon and convention. M24 uses OTM observed legs, total variance on forward log-moneyness, and bracketed Delta interpolation for RR25/BF25. M25 diagnostic checks are finite-grid checks. Calendar interpolation requires compatible slices at one market cut, and extrapolation is unavailable. SVI fitting remains conditional. M26 supports explicitly identified observed India VIX; official replication requires verified methodology and missing market inputs. M27 forecasting remains Service 4 work.

IR-01 distinguishes the premium tolerance from local volatility conditioning. Verification uses a raw numerical volatility budget and a separate initial five-vol-point half-tick uncertainty limit. The half-tick diagnostic is local linear sensitivity, not a statistical confidence interval.

## Batch 2 executable conventions

`BlackScholesFormula.Prepared` evaluates M01–M03 and M05–M12 per underlying unit. BSM varies spot and holds dividend yield fixed. Black-76 varies the supplied forward and holds it fixed under rate and elapsed-time shocks. The raw vector orders Delta, Gamma, annual elapsed Theta, raw Vega, raw Rho, Vanna, Volga and annual elapsed Charm. Point-scale factors are 0.01 for Vega, Rho and Vanna and 0.0001 for Volga. Daily Theta and Charm use the stated annual basis. At exact expiry the input coordinate gives a mathematical payoff. At zero vol, the deterministic payoff is the discounted bound. Both boundaries withhold the sensitivity vector pending separately specified limiting conventions.

Pricing computes the out-of-the-money value directly and adds the stable discounted intrinsic for the in-the-money side. The stable ATM short-width expansion handles CDF subtraction near zero. The normal routine uses West's rational tail evaluation and a far-tail continued fraction. The model accepts finite positive coordinates with representable discounts and moneyness. A price below the lower bound, the upper asymptote, bracket exhaustion and expired input are distinct IV outcomes.

**32 verified formula groups** M01–M32 below. “Verified” refers to the stated equation under the specified domain, via algebra, derivation, primary methodology, or independent numerical check as applicable. It does not verify that production code always produces that result. Numerical results and executable checks are in [validation](NUMERICAL_VALIDATION_STANDARD.md). Data contracts are in [inputs](INPUT_DATA_REQUIREMENTS.md).

## Valuation and the eight Greeks

Let x be spot S for BSM or matched forward/futures F for Black-76. K>0, x>0, T≥0 in years, σ≥0 and r,q are continuous annual decimal rates. Define b=r−q for BSM and b=0 for Black-76, y=r−b, A=e^(−yT), D=e^(−rT), φ/N standard normal density/CDF and ε=+1 call, −1 put. Rates and dividend assumptions may be negative if finite and admissible. One percent equals 0.01 raw units. Work in INR per underlying unit, or index points before contract conversion.

| ID | Verified equation and use |
| --- | --- |
| M01 | d₁=[ln(x/K)+(b+σ²/2)T]/(σ√T), d₂=d₁−σ√T, V=ε[x A N(ε d₁)−K D N(ε d₂)]. From discounted lognormal payoff under flat deterministic rates/carry and European exercise. BSM uses A=e^(−qT); Black-76 uses A=D. |
| M02 | Theoretical forward F=S exp((r−q)T), so D F=A S and the d₁/d₂ and prices agree for **any** consistent q. Observed futures, curve-implied forward and parity-implied forward carry different source/maturity and assumptions. Daily margining can distinguish forward and futures under stochastic rates. Use a maturity-matched forward or explicitly eligible proxy. |
| M03 | Bounded prices L=max(0, ε(xA−KD)), U=xA for call or KD for put. Spot intrinsic max(0,ε(S−K)) is a separate spot-referenced measure. V−L is discounted-bound extrinsic. V(T=0)=payoff with specified terminal input; V(σ=0,T>0)=L. Negative spot extrinsic is possible for European instruments. |
| M04 | Parity C−P=xA−KD=D(F−K); inversion K+(C−P)/D. From matched terminal payoffs. Executable quote band [K+(Cbid−Pask)/D, K+(Cask−Pbid)/D], conditional on synchronized legs and transaction assumptions. A forward fitted at one strike only enforces that pair's mid identity. |
| M05 | Δ=ε A N(εd₁), INR per one point of x. Fixed forward delta is not spot delta. With F=S exp(bT), the chain rule multiplies forward Δ by exp(bT) for spot sensitivity. |
| M06 | Γ=A φ(d₁)/(xσ√T), Δ change per point; same for call/put under common inputs. Spot gamma under carry multiplies fixed-forward gamma by exp(2bT) with deterministic b. |
| M07 | Θ=−x A φ(d₁)σ/(2√T)+y x Δ−ε r K D N(εd₂), derivative in elapsed years. BSM includes dividend carry terms; fixed F reduces to Θ=−D F φ(d₁)σ/(2√T)+rV. Divide by stated year basis for calendar-day tangent. Positive theta is possible. |
| M08 | ν=x A φ(d₁)√T, raw per unit absolute σ, ×0.01 for one vol percentage point. Same for call/put. A move 15%→17% is Δσ=.02, not a 2% relative change. |
| M09 | BSM ρ=ε K D T N(εd₂) at fixed S,q. Black-76 ρ=−TV at fixed F. ×0.01 per interest-rate percentage point. With recomputed F, add ΔF·∂F/∂r to fixed-forward rho. |
| M10 | Vanna=−A φ(d₁)d₂/σ, derivative of Δ by raw σ, ×.01 per vol point. Sign is −sign(d₂), independent of call/put at same model state. |
| M11 | Volga=ν d₁d₂/σ, same call/put, ×.0001 for a coefficient multiplying squared vol-point changes. May be negative where d₁ and d₂ have opposite signs. |
| M12 | Charm= yΔ−Aφ(d₁)[(b+σ²/2)/(σ√T)−d₁/(2T)], elapsed-time derivative of Δ per year, divide by annual basis for day. Put/call charm differ by yA; hold S or F fixed as specified. |

Derivation. The identity xAφ(d₁)=KDφ(d₂) cancels terms from derivatives of the two CDFs in Δ, ν and spot rho. Differentiating Δ in x, σ and elapsed time yields Γ, Vanna and Charm with ∂d₁/∂σ=−d₂/σ and ∂d₁/∂T=(b+σ²/2)/(σ√T)−d₁/(2T). Differentiating ν gives Volga since φ′(z)=−zφ(z). Differentiating discount factors and diffusion time gives Θ. Holding F fixed leaves r only in the Black-76 discount factor. Different moving-forward sensitivities require an explicit carry shock. Convert per-unit prices and Greeks to a position exactly once using signed lots × effective units per lot. At expiry use the terminal payoff where settlement is known. Mark derivatives at kinks or ill-conditioned limits unavailable or explicitly defined one-sided values. No time or sigma floor should silently change the model.

## Solving and attribution

| ID | Verified equation and acceptance policy |
| --- | --- |
| M13 | Solve V(σ)−premium=0. For T>0, positive x/K and finite input, mathematical vega is positive in the interior. L gives zero-vol limit, U has no finite positive IV. Respect numerical uncertainty and a reported search bracket; supported cap/floor and failed convergence are separate from bounds. Newton step is σ−residual/vega. Bracket before iterating, return finite calibrated IV only on successful checks. |
| M14 | CRR Δt=T/n, u=e^(σ√Δt), d=1/u, p=(e^(bΔt)−d)/(u−d). Discount backward expectations or integrate binomial masses for flat European payoff. Require 0≤p≤1, refine tree/convergence, special-case zero vol. Cash dividend drops generally break recombination; shortcut by changing q is an approximation. American max-with-exercise is a separate model. |
| M15 | Same-contract, same-model Taylor expansion with vector z=(x,σ,r,q,elapsed time) as applicable: ΔV≈∇V·δz+½δzᵀHδz. Explicit named terms Δδx, Γδx²/2, νδσ, Θδt, ρδr, Vanna δxδσ, Volga δσ²/2 and Charm δxδt. Cross coefficient is 1. Include q sensitivity (BSM −TxΔ) when q moves, and other Hessian terms or name the output selected second order. |
| M16 | Exact model change V₁−V₀; Taylor residual=(V₁−V₀)−Taylor; observed change P₁−P₀; market residual=(P₁−P₀)−(V₁−V₀). A model calibrated independently to each endpoint's same premium can make market residual tautologically small. No inferred flow from residual. Scenario results are hypothetical. |

Keep premium source (bid, ask, mid, eligible LTP, candle-close approximation) separate. Invert eligible sides independently, enforce noncrossed synchronized quotes with valid size where required and measured last-trade freshness. Preserve intrinsic/expiry state, numerical validity, solver convergence, freshness, input completeness, and origin (market-implied vs assumed/interpolated) independently. Estimated and stale can coexist. Time remaining is duration to correct contract valuation cutoff under stated day count. A nonuniform variance clock is a separately justified assumption with its own clock derivatives, not a mechanical multiplier inferred from settlement volume.

## Volatility and surfaces

Let o,h,l,c be positive, internally consistent bar values, rᵢ=ln(Cᵢ/Cᵢ₋₁), N the number of valid intended returns, and Aᵧ periods/year for that series. Use stable centered sums and report N, cadence and gaps. Include previous close/open only when both valid adjacent sessions; preserve overnight and intraday variance independently. Corporate-action-consistent prices required when action affects continuity.

| ID | Verified formula |
| --- | --- |
| M17 | Close-to-close sample annual variance = Aᵧ Σ(rᵢ−r̄)²/(N−1); volatility is square root. N returns need N+1 adjacent closes. |
| M18 | Parkinson period variance = mean ln(H/L)²/(4 ln 2). Efficient under continuous driftless assumptions, no universal efficiency or session-gap correction. |
| M19 | Garman–Klass period variance = mean[½ln²(H/L)−(2ln2−1)ln²(C/O)]; assumes compatible OHLC and no opening jumps in that component. |
| M20 | Rogers–Satchell period variance = mean[ln(H/O)ln(H/C)+ln(L/O)ln(L/C)]. Drift robust under its continuous diffusion assumptions, no automatic overnight recovery. |
| M21 | YZ period variance = sampleVar(ln(Oᵢ/Cᵢ₋₁))+k sampleVar(ln(Cᵢ/Oᵢ))+(1−k)RS, k=.34/[1.34+(N+1)/(N−1)]. Annual volatility sqrt(Aᵧ × period variance). Need N≥2 valid pairs and a prior close. True constant series gives zero. |
| M22 | Session realized variance RV=Σ rᵢ² and vol=√RV. Annualize comparable complete daily horizon using √(Aᵧ RV) or √(Aᵧ mean session RV); mean squared fixed intraday returns × comparable intraday frequency is a separate estimator. A partial session cannot silently use 375 minutes. |
| M23 | IV percentile = (count below + .5 count equal)/N for declared prior comparison sample. IV rank = (current−min)/(max−min), undefined on flat range; if current excluded can fall outside [0,1]. IV−RV is a same-horizon volatility spread. Ex-ante variance risk premium can be defined as implied variance minus conditional expected physical variance (later S4). |
| M24 | Log-moneyness k=ln(K/F), total variance w=σ²T. ATM convention nearest K to F or interpolation bracketing k=0, with provenance; RR25=IV(+.25Δ call)−IV(−.25Δ put), BF25=mean wings−ATM, declared delta/model convention. |
| M25 | Raw SVI w=a+b[ρ(k−m)+√((k−m)²+s²)], b≥0, s>0, |ρ|<1 and w>0. Butterfly diagnostic g=(1−k w′/(2w))²−(w′²/4)(1/w+1/4)+w″/2; g≥0 plus correct tails. Calendar diagnostics use nondecreasing w at common forward log-moneyness under compatible carry. Finite-grid check is not a global arbitrage proof. |
| M26 | NSE VIX slice variance = (2/T)Σ ΔKᵢ Q(Kᵢ)/(D Kᵢ²)−(F/K₀−1)²/T. ΔK is half neighbor span, with one-sided endpoint widths. K₀ is first strike strictly below F per whitepaper. Use corresponding futures F, screened OTM mids and method-specific spline if eligible. Interpolate Tσ² to 30 days and divide by 30/365 before square root ×100. No bracketing, insufficient knots, missing reference price or invalid variance means unavailable. Confirm current operational methodology before any official replication claim. |
| M27 | GARCH(1,1), S4: vₜ=ω+αεₜ₋₁²+βvₜ₋₁. With unit-variance shocks and α+β<1, v̄=ω/(1−α−β), conditional h-step v̄+(α+β)^(h−1)(vₜ₊₁−v̄). Averaging finite geometric series gives integrated expected variance per step. Gaussian log likelihood conditional on assumed distribution and initialization. |

Sources for specialized checks. [SVI and static arbitrage](https://arxiv.org/abs/1204.0646), [NSE VIX whitepaper](https://nsearchives.nseindia.com/web/sites/default/files/inline-files/white_paper_IndiaVIX.pdf).

## Direct market analytics and downstream payoff

| ID | Verified equation and conditions |
| --- | --- |
| M28 | Basis F−S, relative F/S−1, simple annual (F/S−1)/T, log carry ln(F/S)/T. All require compatible observed quotes, T>0 to annualize and a minimum meaningful tenor. Calendar spread Fnext−Fnear with side/tenor and synchronized observations. Rollover context via per-contract OI or volume share on known denominator. The shadow cut worker uses the prior compatible cut to report the signed change in F−S in INR per underlying unit and divides by elapsed market-cut seconds for basis velocity. Exact contract maturity, provider and reference generation must match. |
| M29 | PCR=Σ put OI / Σ call OI (or same-horizon traded quantity), undefined if denominator zero. Max Pain minimizes Σ nᶜ max(X−K,0)+nᵖ max(K−X,0) over declared candidates, n in comparable units. Convex piecewise linear; ties need explicit policy. ATM straddle/strangle sum consistent leg price bases. |
| M30 | Mid=(ask+bid)/2, spread=ask−bid, relative spread=spread/mid, microprice=(ask·bidQty+bid·askQty)/(bidQty+askQty), OBI=(Σ bidQty−Σ askQty)/(Σ bidQty+Σ askQty). Full-side validity and positive denominators. Depth/quote deltas are snapshots, and session cumulative-volume differences require reset/baseline handling. |
| M31 | Gross exposure per side sum OI×units×Greek; gamma change in delta-cash for 1% move scales Γ S²·.01, distinct from curvature P&L ½Γ(.01 S)². Preserve coordinate (S vs F); do not multiply quantities already in underlying units by lot again. Signed scenario weights are explicit assumptions, zero crossing hypothetical. Weighted constituent contribution roughly wᵢRᵢ for fixed point-in-time weights and compatible returns; actual index methodology/divisor changes need more. |
| M32 | Downstream common-expiry payoff per unit = Σ signed ratio × (ε-payoff positive part − premium), multiplied by applicable quantity. For equal width W: vertical max profit W−debit, iron condor/fly max loss W−credit, debit butterfly W−debit max profit. Straddle/strangle break-evens are wing strikes shifted by total premium; short upside unbounded, downside bounded by S≥0. Calendar first-expiry value = longer option model value − short terminal payoff − debit, state-dependent. EV/PoP are integrals under a declared future distribution, not guaranteed; risk and execution downstream. |

## QFAE-12A and QFAE-13

For a settled portfolio, the existing ledger owns realized cash and fees. Expired legs have no additional valuation, stress or Monte Carlo paths. A surviving calendar is valued only on its open legs. model-study-v2 projects law inputs per family before transport and cache lookup. Apply the volatility shock once to diffusion. For Heston and Bates take the square of sqrt(v0) plus the shock after checking that the sum is nonnegative. Scale SABR alpha by one plus the shock divided by the positive reference volatility. Full replacements are absolute. A law-specific failure remains local. The common economic coordinate, independent raw market marks and prior numerical tolerances are preserved.

See [input evidence](../verification/VYT-E2E-QFAE-12A/) and [workload results](../verification/VYT-E2E-QFAE-13/).

## 13-R1 and 14

Exchange-last private mark v1 reuses HistoryPricing inversion and tick-aware tolerances for qualified last premiums. The coordinate is spot for BSM and a unique exact-maturity future for Black-76 with no second dividend adjustment. Repricing the inversion input tests consistency only. Risk-neutral estimates, conditional scenarios and retrospective observations have separate use classifications. No valuation kernel, annualization convention or tolerance change.

See [recovery and capacity](../verification/VYT-E2E-QFAE-13-R1/) and [private contract](../verification/VYT-E2E-QFAE-14/).

## QFAE-15 offline review

Private scalar values retain signed raw coordinate derivatives, adjacent log returns, qualified accumulated and sample volatility, put/call ratio and displayed imbalance. Strike and derivative inputs reconcile to dated references and exact premium. A fitted SSVI shape requires identification of that joint law. No calibrated premium comparison establishes forecasting accuracy.

See the [consolidated decision and evidence](../verification/VYT-E2E-QFAE-15/README.md) and [private contract](../verification/VYT-E2E-QFAE-15/contract.md).
