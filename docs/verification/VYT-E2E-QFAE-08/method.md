# QFAE-08 methods and evidence conventions

Reviewed 29 December 2026. These analytical choices apply to the private partials-v1 and exposure-v1 contracts. They do not prescribe venue calculations. No change to settlement, rates, pricing policy or expiry selection.

## Financial sources

* Black and Scholes (1973), [The Pricing of Options and Corporate Liabilities](https://www.journals.uchicago.edu/doi/10.1086/260062), [Merton (1973)](https://finance.martinsewell.com/option-pricing/Merton1973.pdf) and [Black (1976)](https://www.sciencedirect.com/science/article/pii/0304405X76900246) motivate lognormal European pricing and dynamic replication. Continuous dividend yield is a model input. A fixed forward has zero carry derivative when varying the discount rate. Its rho is minus maturity times value.
* [Greek nomenclature examples](https://mirror.math.princeton.edu/pub/CRAN/web/packages/greeks/greeks.pdf) illustrate naming differences, including derivatives called Color or Veta. The explicit operators below govern these independently differentiated results. [Derman, 1999](https://hpirotte.ulb.be/INGESTriskmgt/readings/Derman%20%281999%29%20-%20Volatility%20regimes.pdf) discusses sticky rules. [Barbon and Buraschi, Gamma Fragility](https://www.abarbon.com/assets/Barbon_Buraschi_2021_Gamma_Fragility.pdf) studies feedback conditional on liquidity. [Inventory and hedging costs](https://www.sciencedirect.com/science/article/abs/pii/S1386418113000207) motivate specifying actual inventory as separate evidence. No causal or directional inference is made here.
* See [NSE contract specifications](https://www.nseindia.com/static/products-services/equity-derivatives-nifty50), [NSE Clearing margins](https://www.nseclearing.in/risk-management/equity-derivatives/margins), [SEBI intraday monitoring framework](https://www.sebi.gov.in/legal/circulars/sep-2025/framework-for-intraday-position-limits-monitoring-for-equity-index-derivatives_96376.html) and [BSE and ICCL references S10 through S13](../VYT-E2E-QFAE-01-R2/20-NSE-BSE-RECONSTRUCTION-REGISTER.tsv). The clearing master notice was inaccessible on recheck. None is authority for assuming position signs or computing margin here. Effective versions of exchange methods belong to QFAE-09.

## Derivation and scale

Use BlackScholesFormula v3, its d1=a, d2=b, raw Greeks, X=S or F, annual decimal sigma, t remaining ACT/365F years, w=sigma sqrt(t). Write h=q for BSM and h=r for Black-76. Set c=r-q or zero respectively. Holding X, r, q and sigma constant gives d(a)/dt = D = c/w - b/(2t). The elapsed time operator is minus d/dt. Preserve existing Theta and Charm. For gamma G and vega V,

```
Speed = -G (1+a/w)/X
Color = G (h+a D+1/(2t))
Zomma = G (ab-1)/sigma
Ultima = V (ab(ab-1)-a^2-b^2)/sigma^2
Veta = V (h+a D-1/(2t))
Lambda = delta X / model price
```

Each derivative is INR per underlying unit divided by the product of its argument units. Raw argument increments are one coordinate point, one absolute volatility unit, one year and one absolute continuous rate. Risk.scale raises each requested increment to its own derivative order. Use .01 X, .01, 1/365 and .01 for one percent, one volatility point, one calendar day and one rate point. Multiply once by the verified dated lot or eligible units. Lambda is dimensionless and cannot be summed as a position Greek. Zero width, subnormal gamma or vega, invalid discounting and nonfinite ranges are ineligible. Lambda additionally requires price greater than 64 ulps of its model upper bound and a normal denominator. IV and repricing diagnostics stay on the original pricing leg. Price rounding and finite precision especially affect ratios in the tails.

Selected Taylor terms add Speed dx^3/6, Color dx^2 de/2, Zomma dx^2 dv/2, Ultima dv^3/6 and Veta dv de to the existing Delta, Gamma/2, Theta, Vega, Rho, yield, Vanna, Volga/2 and Charm terms. Here de is elapsed years. Time squared, higher rate and yield terms and other mixed third derivatives are omitted. Both exact model change less approximation and observed less exact model change remain explicit. The volatility change already includes the selected smile transformation.

## Evidence and scenarios

| Input | Authority | Use |
|---|---|---|
| Certified financial cuts | Existing carry, exact-maturity model, independent premium calibrations | Live-shaped calibration detail contains higher partials. No profile grid on the quote path. |
| Private closed candles | HistoryBatch, original contract, session and pricing leg | Join row.bar to chains.options.bar for price, model, raw partials, volatility and IV quality. context identifies the spot or dated future bucket. |
| OI | Dated QuantityEvidence and lot | Raw contracts multiply by lot once. Underlying units retain multiplier one. Units divided by lot are contract equivalents. No current sign information. |
| Dhan, hybrid, previous state, unverified archive | Existing restrictions | No independent analytical grant. |
| Book | Qualified same future, matching clocks and separate depth unit proof | Absolute hedge change divided by displayed ask units for positive adjustments or bid units for negative. No spot-index book. |
| Scenario | Named, dated research assumption in original immutable request | LONG and SHORT apply uniform signs. CALL_LONG and PUT_LONG assign opposite signs explicitly. FRACTIONS uses signed multipliers in [-1,1]. SIGNED_CONTRACTS uses the exact signed vector times dated lot. Every explicit vector covers the entire requested set. |

Rows keep OI times signed raw derivative per contract. Their absolute sums are symmetric independent-sign bounds. Signed sums refer only to the specified scenario. Delta-equivalent notional is delta units X. Gamma change in hedge notional magnitude for 1% is G units X^2 .01. The quadratic value term is G units X^2 .00005. Hedge quantities equal minus delta times signed units. Component changes use minus signed units times Gamma dx, Vanna dv and Charm de. Compare to the full delta difference. Multiple fixed forwards move in parallel fractional scenarios. Inspect per-leg hedge quantities and distinct maturity coordinates before grouping. An index exposure has no executable spot quantity.

Rows classify by side, expiry, attested cycle and nearest eligible strike (lower on tie) with signed offset. Distribution uses absolute exposure by strike normalized within the cut. Centroid uses actual strike points. HHI is sum of squared shares and redistribution is half L1. Movement uses matched complete cohorts, elapsed seconds and velocity midpoint spacing. Gamma attribution is sequential repricing in the listed coordinate, IV, time, rate, dividend and OI order with residual. Lot, source or specification replacement interrupts comparison. Membership changes retain entering and leaving IDs. Nearest-root movement compares ratios, so compare point distances separately.

Each profile point recomputes fixed-IV local gamma, even when the IV for that point is selected by a smile. This is distinct from total smile delta or gamma. Fixed contract IV and sticky strike coincide for frozen marks. SVI and SSVI read only accepted same-cut fitted slices within node support, transporting annual IV at shifted log strike/forward. Sticky forward delta matches normalized unadjusted call delta N(d1) on the old SSVI slice to shocked d1 by bracketed inversion, also valid for put delta via parity. Without shocks or time passage the two normalized coordinates coincide. The residual price and time shocks are applied once.

The profile uses fractional coordinate X'/X. Crossings use bisection. Interior sampled extrema with like-signed neighbours use bounded ternary subdivision to detect possible touches or two crossings. Slopes are central differences where supported. Residual and ratio tolerances, iteration and evaluation bounds are independent. Unsupported nodes, incomplete fits and solver exhaustion suppress the nearest-root claim. Flat zero grids, candidate tangencies and absence of a detected root are finite-domain findings. Narrow unsampled features and roots outside the domain remain unresolved.
