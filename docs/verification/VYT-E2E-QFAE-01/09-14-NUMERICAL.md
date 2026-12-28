# 09–14 · Numerical qualification

## 09–11 · Valuation, sensitivities and carry

[compare.py](checks/compare.py) prices the European legs independently with 50-digit arithmetic and differentiates the full formula numerically. Compare unrounded per-unit INR and raw derivatives. Use a spot coordinate with continuous carry or an explicitly fixed forward. Theta and charm advance the clock. The fixed-F premium has negative rate sensitivity at positive time. The original tolerances and existing synthetic oracle suites are retained.

| Quantity | Maximum absolute difference over 300 rows |
|---|---:|
| Price | 5.116e−12 |
| Delta | 2.221e−16 |
| Gamma | 1.388e−17 |
| Theta per year | 4.657e−10 |
| Vega per unit volatility | 1.819e−12 |
| Rho per unit rate | 9.095e−13 |
| Vanna | 6.662e−16 |
| Volga | 1.092e−11 |
| Charm per year | 2.132e−14 |

Values above round outward. 252 distinct combinations, 2,400 derivative comparisons. All 300 interior inversions converged. Maximum absolute volatility differences were 2.318e−9 against the generating sigma and 2.318e−9 against independent bisection. A numerical root and a usable quote are different outcomes. EuropeanKernelTest and AlignedOptionValuationTest cover low vega, half-tick sensitivity, zero limits, tails, crossed, stale and locked markets. Use rate and IV point scales of 0.01 and ACT/365F year to day conversion only in the matching convention.

DatedCarry brackets log discounts using dated nodes and independent knowledge cuts. DatedCarryTest covers negative rates and refusals outside the authorized curve. Pair only matched futures. QuotedChainTest verifies a deferred OI share of 0.6 after separate lot conversions, one INR inter-maturity difference, a carry residual, and missing/zero controls. Calendar basis between observed maturities confers no weekly forward.

## 12–13 · Chain and volatility

The worker freezes membership, expected sides and known observations per cut. It reports raw provider totals separately from quantity-attested gross sensitivities. One fixture has zero first-leg OI, 500 CE units, two equal CE maxima, CE HHI 0.5 and PE HHI 1/3. SettlementPayoffSweepTest retains tied minima. A missing leg or unverified unit basis limits aggregation. PCR describes this configured sample only.

PointInTimeVolatilityTest verifies all five daily estimators, eligible sample counts, shortened closing buckets, flat series, future revisions and gaps. PointInTimeSurfaceTest checks prior-only ranks, ties, term interpolation, incompatible knowledge and calendar inversion. LiveIvHistoryTest and VolatilityCertificationKafkaTest cover the stateful paths. VixEvidenceTest excludes an old or future-known index. No intrabar path is recovered from a candle.

## 14 · Raw smile and estimated smile

Each row below represents 100 six-leg synthetic chains. Synthetic spot values 25,980 to 26,040, 1/3/7/14/28 days, four sigma values, continuous 6.5% and 1.2% and 0.05 INR tick were used only for the original experiment. [ChainExtended](checks/ChainExtended.java) calls production valuation, parity and surface code. [Independent LP](checks/finite_grid_control.py) tests feasibility, enumerates active constraints for the quadratic optimum and bisects displaced OTM prices. The controls are independent of QuoteProjection.

| Case | Marks per cut | Bands containing F | Jointly feasible | Strict ATM before and after | Separate estimated ATM |
|---|---:|---:|---:|---:|---:|
| Theoretical | 6 | 3 | 100 | 100 | 100 |
| Rounded one tick | 6 | 3 | 100 | 0 | 100 |
| Central call +0.50 | 6 | 2 | 0 | 0 | 0 |
| Central call and put +6 | 6 | 3 | 0 | 0 | 0 |
| Six seconds old at five second limit | 0 | 0 | withheld | 0 | 0 |

The original 300 pricing rows and 500 chain rows including all 3,000 option quote pairs compare field for field against the supplied CSV records. The largest absolute fitted-call difference against the independent solution was 1.763e−12 INR. The largest ATM difference was 1.102e−9 decimal. On the 100 rounded cases the mean and maximum absolute ATM errors against generating sigma were 0.0005606744 and 0.0023225267 percentage points. These are sample results. No global relaxation of parity tolerances was applied.

QuotedChainTest exercises all 500 through the actual analytical worker, missing coverage, prefix refusal and serialization. ProjectionProofTest checks abrupt death on a selected fitted chain. [GridWitness](checks/GridWitness.java) verifies all 500 cuts twice over committed Kafka and independent SQL readback. [Irregular controls](checks/irregular.py) use 65 digits, asymmetric spreads, nonuniform distances, two expiries and fixed F. QuoteProjectionTest covers several active constraints and insufficient iterations. No implied wing or guaranteed continuous surface follows from these finite results.
