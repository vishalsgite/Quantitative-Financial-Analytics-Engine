# Verification record • 29 December 2026

## Scope and provenance

| Item | Identity |
|---|---|
| Reviewed clean main, origin/main and remote HEAD | dad409247a93852320a44453e6ac7ef5e4dba0bf |
| Previous implementation | 12104fd46ea9acd6ce54f533efd2baccfe6db8a9 |
| Verified previous ledger | 458 files, d65427f3b488ed343edb16fd1a9a440b5ae8285ef8dcac461cc7d9d38762a2bf |
| Retained QFAE-11 archive | 1,029 packaged entries, SHA-256 dfc332f2d1435598dc86b4fc776c9fbd420ea1b35ecfb523c151a1ef72bccdf0 |
| Shared historical shock correction | 02d4802b671304d282a6c05ac400a486eafc0405 |
| Pricing, calibration, event, portfolio and workflow implementation | 0f4a75e65f5ccf0ef25c07bbc3de35415296427d |
| Tested implementation including Kafka test synchronization | 30fa93d4456f1eb4c67405b27381d116578b4673 |
| Tested normalized inputs | 472 files, d1c5b17d5ce1632080034b3f625d5617a82267b31c956ee27aedfc4037eada0a |

[Commands and oracle tolerances](run.md) and [mathematical scope](methods.md). Prior release evidence covered 108 suites and 397 occurrences including one live-dependent skip. The sibling HEADs at intake were 938fa0aa (MBDC), a1627817 (BSS), ef9d56e7 (GMIE), 525390de (Sentinel) and 9a1c90ce (FE). Each working tree was clean. No live market, order, subscription, private portfolio or licensed capture was used.

## QFAE-11-F01

Ran the same [probe](checks/ConversionProbe.java) against unchanged packaged classes first. The original test uses a ten-session fixture, strike and current exact forward 25,000, long call, short put and short future at 65 units (package1) and the reverse. Generate both option marks at 24% annual volatility and zero rate, round to 0.05 then invert independently. Replayed P&L is shown for the first interval.

### Reviewed result

```text
24000 24240 package1 marked=0.0000 shock=650.000000000
24000 24240 package-1 marked=0.0000 shock=-650.000000000
24000 23760 package1 marked=0.0000 shock=-650.000000000
24000 23760 package-1 marked=0.0000 shock=650.000000000
26000 26240 package1 marked=0.0000 shock=-600.000000000
26000 26240 package-1 marked=0.0000 shock=600.000000000
26000 25760 package1 marked=0.0000 shock=600.000000000
26000 25760 package-1 marked=0.0000 shock=-600.000000000
25000 25240 package1 marked=0.0000 shock=0.000000000
25000 25240 package-1 marked=0.0000 shock=-0.000000000
25000 24760 package1 marked=0.0000 shock=0.000000000
25000 24760 package-1 marked=0.0000 shock=0.000000000
```

### Corrected result

```text
24000 24240 package1 marked=0.0000 shock=0.000000000
24000 24240 package-1 marked=0.0000 shock=-0.000000000
24000 23760 package1 marked=0.0000 shock=0.000000000
24000 23760 package-1 marked=0.0000 shock=0.000000000
26000 26240 package1 marked=0.0000 shock=-0.000000000
26000 26240 package-1 marked=0.0000 shock=0.000000000
26000 25760 package1 marked=0.0000 shock=0.000000000
26000 25760 package-1 marked=0.0000 shock=-0.000000000
25000 25240 package1 marked=0.0000 shock=0.000000000
25000 25240 package-1 marked=0.0000 shock=-0.000000000
25000 24760 package1 marked=0.0000 shock=0.000000000
25000 24760 package-1 marked=0.0000 shock=0.000000000
```

The old discrepancy equals 65 × (F1−F0) × (25000/F0−1) with position sign. SharedForwardTest covers 6 moves × 2 signs × 4 conventions, each with a two-interval distribution. It verifies zero INR VaR and ES within 1e−5 in these parity controls. A 6% rate case retains the discount and time effect and allowance for independent tick rounding. Separate Black-76 maturities resolve to two shifts, repeated exact-forward legs to one, and spot plus future to two.

## Clean regression and release checks

The first clean run had one error. In ShadowKafkaRuntimeTest a read-committed result became visible before the administrative offset map had both partition entries. The assertion dereferenced a missing offset. Added explicit presence assertions within the original timed poll. Both original offset comparisons, the two expected output topics, every test and the original timeout remain. Rebuilt from clean. No changes to runtime Kafka or SQL for this race.


```text
111 suites, 411 occurrences, 410 passed, 1 skipped, 0 failures and 0 errors.
Skipped com.qfae.integration.Service1HistoricalDataIntegrationTest.loadsActualService1CandlesAndComputesRealizedVolatility
build 472 d1c5b17d5ce1632080034b3f625d5617a82267b31c956ee27aedfc4037eada0a
packaged 1106 249125a0fa42bdd8d4a3d0567191cfb23a09fae0611135edc798d2fce4de773d
unchanged 397
passed com.qfae.ingestion.shadow.ModelTest.deterministicStreamsAndCash
passed com.qfae.ingestion.shadow.ModelTest.finiteSupportAndLocalVariance
passed com.qfae.ingestion.shadow.ModelTest.generators
passed com.qfae.ingestion.shadow.ModelTest.transformReductionsAndLimits
passed com.qfae.ingestion.shadow.ModelTest.treeBoundsAndConvergence
passed com.qfae.ingestion.shadow.ResearchTest.causalReleaseAndLimits
passed com.qfae.ingestion.shadow.ResearchTest.contractAndRecovery
passed com.qfae.ingestion.shadow.ResearchTest.distributionAndJumpControls
passed com.qfae.ingestion.shadow.ResearchTest.gapsAndNoReaction
passed com.qfae.ingestion.shadow.ResearchTest.persistenceCannotBeBackdated
passed com.qfae.ingestion.shadow.ResearchTest.triggerHestonAndCashDividendControls
passed com.qfae.ingestion.shadow.ResearchTest.triggeredFitsAndStress
passed com.qfae.ingestion.shadow.SharedForwardTest.commonForward
passed com.qfae.ingestion.shadow.SharedForwardTest.discountAndExpiry
```

All 397 prior identities and effective outcomes reconciled against the retained inventory. The earlier QFAE-10 and QFAE-11 references ran on the new packaged classes with worker checks enabled. The live skip is deliberate. The Windows test environment also emits Kafka permission warnings for temporary test state. The isolated tests exercised actual reads and restores.


```text
gamma 25000.0 0.16 10.0 65.0 NO_ROOT_DETECTED null
gamma 25000.0 0.16 10.0 -65.0 NO_ROOT_DETECTED null
gamma 25000.0 0.16 10.0 0.065 NO_ROOT_DETECTED null
gamma 25000.0 0.16 10.0 65000.0 NO_ROOT_DETECTED null
gamma 25000.0 0.16 9.8 65.0 NO_ROOT_DETECTED null
gamma 25000.0 0.16 9.8 -65.0 NO_ROOT_DETECTED null
gamma 25000.0 0.16 9.8 0.065 NO_ROOT_DETECTED null
gamma 25000.0 0.16 9.8 65000.0 NO_ROOT_DETECTED null
gamma 25000.0 0.16 11.0 65.0 NO_ROOT_DETECTED null
gamma 25000.0 0.16 11.0 -65.0 NO_ROOT_DETECTED null
gamma 25000.0 0.16 11.0 0.065 NO_ROOT_DETECTED null
gamma 25000.0 0.16 11.0 65000.0 NO_ROOT_DETECTED null
gamma 25000.0 0.15 10.0 65.0 NO_ROOT_DETECTED null
gamma 25000.0 0.15 10.0 -65.0 NO_ROOT_DETECTED null
gamma 25000.0 0.15 10.0 0.065 NO_ROOT_DETECTED null
gamma 25000.0 0.15 10.0 65000.0 NO_ROOT_DETECTED null
gamma 25000.0 0.15 9.8 65.0 NO_ROOT_DETECTED null
gamma 25000.0 0.15 9.8 -65.0 NO_ROOT_DETECTED null
gamma 25000.0 0.15 9.8 0.065 NO_ROOT_DETECTED null
gamma 25000.0 0.15 9.8 65000.0 NO_ROOT_DETECTED null
gamma 25000.0 0.15 11.0 65.0 NO_ROOT_DETECTED null
gamma 25000.0 0.15 11.0 -65.0 NO_ROOT_DETECTED null
gamma 25000.0 0.15 11.0 0.065 NO_ROOT_DETECTED null
gamma 25000.0 0.15 11.0 65000.0 NO_ROOT_DETECTED null
gamma 25000.0 0.17 10.0 65.0 NO_ROOT_DETECTED null
gamma 25000.0 0.17 10.0 -65.0 NO_ROOT_DETECTED null
gamma 25000.0 0.17 10.0 0.065 NO_ROOT_DETECTED null
gamma 25000.0 0.17 10.0 65000.0 NO_ROOT_DETECTED null
gamma 25000.0 0.17 9.8 65.0 NO_ROOT_DETECTED null
gamma 25000.0 0.17 9.8 -65.0 NO_ROOT_DETECTED null
gamma 25000.0 0.17 9.8 0.065 NO_ROOT_DETECTED null
gamma 25000.0 0.17 9.8 65000.0 NO_ROOT_DETECTED null
gamma 25000.0 0.17 11.0 65.0 NO_ROOT_DETECTED null
gamma 25000.0 0.17 11.0 -65.0 NO_ROOT_DETECTED null
gamma 25000.0 0.17 11.0 0.065 NO_ROOT_DETECTED null
gamma 25000.0 0.17 11.0 65000.0 NO_ROOT_DETECTED null
gamma 25050.0 0.16 10.0 65.0 NO_ROOT_DETECTED null
gamma 25050.0 0.16 10.0 -65.0 NO_ROOT_DETECTED null
gamma 25050.0 0.16 10.0 0.065 NO_ROOT_DETECTED null
gamma 25050.0 0.16 10.0 65000.0 NO_ROOT_DETECTED null
gamma 25050.0 0.16 9.8 65.0 NO_ROOT_DETECTED null
gamma 25050.0 0.16 9.8 -65.0 NO_ROOT_DETECTED null
gamma 25050.0 0.16 9.8 0.065 NO_ROOT_DETECTED null
gamma 25050.0 0.16 9.8 65000.0 NO_ROOT_DETECTED null
gamma 25050.0 0.16 11.0 65.0 NO_ROOT_DETECTED null
gamma 25050.0 0.16 11.0 -65.0 NO_ROOT_DETECTED null
gamma 25050.0 0.16 11.0 0.065 NO_ROOT_DETECTED null
gamma 25050.0 0.16 11.0 65000.0 NO_ROOT_DETECTED null
gamma 25050.0 0.15 10.0 65.0 NO_ROOT_DETECTED null
gamma 25050.0 0.15 10.0 -65.0 NO_ROOT_DETECTED null
gamma 25050.0 0.15 10.0 0.065 NO_ROOT_DETECTED null
gamma 25050.0 0.15 10.0 65000.0 NO_ROOT_DETECTED null
gamma 25050.0 0.15 9.8 65.0 NO_ROOT_DETECTED null
gamma 25050.0 0.15 9.8 -65.0 NO_ROOT_DETECTED null
gamma 25050.0 0.15 9.8 0.065 NO_ROOT_DETECTED null
gamma 25050.0 0.15 9.8 65000.0 NO_ROOT_DETECTED null
gamma 25050.0 0.15 11.0 65.0 NO_ROOT_DETECTED null
gamma 25050.0 0.15 11.0 -65.0 NO_ROOT_DETECTED null
gamma 25050.0 0.15 11.0 0.065 NO_ROOT_DETECTED null
gamma 25050.0 0.15 11.0 65000.0 NO_ROOT_DETECTED null
gamma 25050.0 0.17 10.0 65.0 NO_ROOT_DETECTED null
gamma 25050.0 0.17 10.0 -65.0 NO_ROOT_DETECTED null
gamma 25050.0 0.17 10.0 0.065 NO_ROOT_DETECTED null
gamma 25050.0 0.17 10.0 65000.0 NO_ROOT_DETECTED null
gamma 25050.0 0.17 9.8 65.0 NO_ROOT_DETECTED null
gamma 25050.0 0.17 9.8 -65.0 NO_ROOT_DETECTED null
gamma 25050.0 0.17 9.8 0.065 NO_ROOT_DETECTED null
gamma 25050.0 0.17 9.8 65000.0 NO_ROOT_DETECTED null
gamma 25050.0 0.17 11.0 65.0 NO_ROOT_DETECTED null
gamma 25050.0 0.17 11.0 -65.0 NO_ROOT_DETECTED null
gamma 25050.0 0.17 11.0 0.065 NO_ROOT_DETECTED null
gamma 25050.0 0.17 11.0 65000.0 NO_ROOT_DETECTED null
planted [Root[ratio=0.9020312388587628, distance=-0.0979687611412372, distancePoints=-9.79687611412372, residual=8.766825806971745E-12, iterations=33, type=CROSSING, slope=-58.45943306772794], Root[ratio=1.1087863702545293, distance=0.10878637025452931, distancePoints=10.878637025452932, residual=-8.113822461131015E-11, iterations=33, type=CROSSING, slope=56.83306216311372]]
nested INDEX_FUTURE 100 CONTRADICTORY_TRADE_WINDOWS withheld
nested INDEX_FUTURE 0 CONTRADICTORY_TRADE_WINDOWS withheld
nested INDEX_FUTURE 200 FUTURE_VWAP 25015.50 COMPARED true
nested INDEX_OPTION 100 CONTRADICTORY_TRADE_WINDOWS withheld
nested INDEX_OPTION 0 CONTRADICTORY_TRADE_WINDOWS withheld
nested INDEX_OPTION 200 OPTION_CLOSE 175.00 COMPARED true
close 0 SUPPLIED 23937.25000000000158315 COMPARED
close 1 PREMATURE_FINAL_CLOSE withheld
prefix and future mutation: 40 spot endpoints, 75 paired cuts, 11 fitted cuts
recursive correction, missing authority, reordered duplicate quote and transaction: passed
gap=-1 high=102.0 low=99.0
gap=2 high=102.0 low=99.0
gap=0 high=null low=null
gap=1 high=null low=null
tail=0.05 product=5.0 VaR=0.02 ES=0.02
tail=0.07 product=7.000000000000001 VaR=0.02 ES=0.02
tail=0.071 product=7.1 VaR=0.001 ES=0.019732394366197184
approved offsets 0/600/9300s, initial halt, later gap and shortened schedule checked
qualified native alert cuts pooled=6 spread-stratified=4 interrupted=0
catalogue at cut=68 common with costed diagram reconciliation=56 path-only=12
all five transports, seven horizons, joint shocks=35 hedge systems=5
all comparisons 16226
total 31740
```

## Independent numerical evidence

The synthetic pricing grid uses 2 coordinates × 4 maturities × 7 strikes × 2 rights at nominal 100. The independent routines and limits are in [reference.py](checks/reference.py). Each final statistic line lists category, comparisons and maximum absolute error in its own units. An analytic price error and a Monte Carlo sampling difference have different interpretations. In the step study the flag enables paired and control variates together. Each model has twelve seeded batches of 8,192 independent pairs. Nominal intervals measure only sampling error.

Calibration used 44 independent QuantLib Heston prices and 11 SABR prices on a second grid. The partitions use all data, withhold strikes 100 and 115, withhold the longest maturity (730 days, Heston), or remove the 365-day strike 85. Fit output shows status, iterations, training RMSE, held RMSE and pivot. The production split uses its central observed strike. During development the free-beta search reached its iteration limit before fitting the target. Reparameterizing alpha by the ATM scale resolved the conditioning problem within the same 45 iterations and unchanged tolerances.

Each detection row uses 100 independent paths, generally 256 returns of standard deviation 0.00055, with planted ±0.008 at known positions where applicable. Two-period sampling sums adjacent returns. The reference checks raw and separately simultaneous plus retained candidates. Columns after hits give matched and planted counts, extra flags and non-target opportunities, sign matches, mean absolute log-move error on hits, global window rejections, windows with extra flags and a 95% Wilson interval for that last fraction. Retained rows give matched, unmatched and affected windows followed by the same interval definition. Raw delay is zero at matched interval close. Retention requires one more observation. A global rejection cannot locate an individual return.

GPD rows show the generating shape, excess count, PWM shape and scale, bootstrap shape bounds, 1% quantile, ES and independent SciPy MLE shape. Four synthetic samples each contain 4,096 observations. An independent 100,000-draw validation per law below shows realized exceedance variability. Its intervals condition on a fitted threshold. No Indian market sample entered this exercise.


```text
tree n, error [(8, -0.23864261), (16, -0.1204793), (31, 0.05976831), (32, -0.060504), (63, 0.02935694), (64, -0.03031475), (127, 0.01454961), (128, -0.01517263), (255, 0.00724295), (256, -0.00759008), (511, 0.00361356), (512, -0.00379597), (1023, 0.0018048), (1024, -0.00189822), (2048, -0.00094917), (4096, -0.0004746)]
fit HESTON FULL LOCAL_FIT 6 1.4464233535406604e-13 None 0.030290364551910653
fit HESTON HOLD LOCAL_FIT 6 1.7546365299748048e-13 1.3261379668766977e-13 0.03920394280100239
fit HESTON TENOR LOCAL_FIT 6 6.170640305389972e-14 2.47023981112858e-13 0.0377883135679254
fit HESTON REMOVE LOCAL_FIT 6 1.4614293523214228e-13 1.7763568394002505e-14 0.02990678752805953
fit SABR FULL LOCAL_FIT 6 1.6222247337628317e-14 None 0.2092700853479192
fit SABR HOLD LOCAL_FIT 6 1.9176708186006768e-14 2.0136397524969557e-14 0.18869161013471314
fit SABR REMOVE LOCAL_FIT 6 1.2375874721785006e-14 3.552713678800501e-15 0.2500585742879347
fit FREE FULL LOCAL_FIT 8 1.3290106967339747e-12 None 0.0006382959710987922
fit FREE HOLD LOCAL_FIT 8 1.6408658101377134e-12 1.0322521016672328e-12 0.0006692360411242274
fit FREE REMOVE LOCAL_FIT 8 8.957412814122056e-13 1.0516032489249483e-12 0.000706697307299848
MC GBM_MC error 0.013754053064369387 pooled SE 0.01902567456385938 covered 12
MC MERTON_MC error 0.01279484753418636 pooled SE 0.01856674465607327 covered 12
MC HESTON_MC error 0.021038265968456926 pooled SE 0.01578779906775 covered 12
MC BATES_MC error -0.013084387331678826 pooled SE 0.016115076659236807 covered 11
MC KOU_MC error 0.03503391701335268 pooled SE 0.018832207803008115 covered 10
step study [(1, False, -0.00966, 0.15416), (1, True, -0.07984, 0.06544), (16, False, -0.04806, 0.13125), (16, True, 0.03492, 0.05516), (64, False, -0.0527, 0.12919), (64, True, -0.03088, 0.05423), (256, False, 0.14035, 0.13245), (256, True, 0.03324, 0.05505)]
detect quiet hits 0 0 extra 30 23200 correct 0 mae 0.0 global 0 extra windows 26 0.184 0.3537
retained quiet 0 4 4 0.0157 0.0984
detect positive hits 100 100 extra 25 23100 correct 100 mae 0.00044986 global 100 extra windows 22 0.15 0.3107
retained positive 100 3 3 0.0103 0.0845
detect negative hits 100 100 extra 21 23100 correct 100 mae 0.00039158 global 99 extra windows 17 0.1089 0.2555
retained negative 100 0 0 0.0 0.037
detect two hits 200 200 extra 23 23000 correct 200 mae 0.00046237 global 100 extra windows 22 0.15 0.3107
retained two 200 1 1 0.0018 0.0545
detect ramp hits 0 0 extra 40 23200 correct 0 mae 0.0 global 0 extra windows 33 0.2456 0.4269
retained ramp 0 8 8 0.0411 0.15
detect bounce hits 0 0 extra 0 23200 correct 0 mae 0.0 global 0 extra windows 0 0.0 0.037
retained bounce 0 0 0 0.0 0.037
detect noise hits 0 0 extra 23 23200 correct 0 mae 0.0 global 0 extra windows 21 0.1417 0.2998
retained noise 0 0 0 0.0 0.037
detect flat hits 0 0 extra 0 23200 correct 0 mae 0.0 global 0 extra windows 0 0.0 0.037
retained flat 0 0 0 0.0 0.037
detect downsample hits 100 100 extra 18 10300 correct 100 mae 0.00055504 global 89 extra windows 17 0.1089 0.2555
retained downsample 100 3 3 0.0103 0.0845
GPD -0.2 1058 -0.24161296228038376 0.0006801595459185574 -0.3282595295912172 -0.16928999399117695 0.0025318542367597317 0.002781564666186827 -0.24905953564565936
GPD 0 1307 -0.0018068145681193748 0.0008506366746114822 -0.06808953783629024 0.05883714356930825 0.0039364683721340695 0.004780274791181351 -0.01235223571857374
GPD 0.18 1425 0.1882235474984879 0.0010386157922095435 0.11691700745404443 0.2549655499994665 0.006244655857733494 0.008740150173832905 0.1943681359300548
GPD 0.4 1547 0.3728219120062164 0.0012450905628173965 0.30054571146418585 0.4407350716963343 0.010593033311747088 0.018280775719115856 0.37192098244006655
worker equality, corrected surfaces, parameter revision, withdrawal passed
closed 112 3.5971226e-14
tree1024 112 0.002614598548
Heston 112 6.394884622e-14
Merton 112 4.192202141e-13
SABR 112 2.131628207e-14
KOU 112 3.819167205e-14
BATES 112 2.144417977e-11
HestonCorners 12 3.548272787e-12
SABRVol 80 8.889278202e-13
Poisson 10 1.739977051e-10
treeDirect 16 2.463984572e-11
generator ANALYTIC 8 0.0002105331661
delta 8 2.804153587e-05
gamma 8 1.014750137e-06
generator HESTON 8 0.0004930743178
generator MERTON 8 0.0002309967499
parameter HESTON 20 4.35851355e-12
holdout 7 1.051603249e-12
parameter SABR 12 4.435340983e-14
parameter FREE 12 4.716862456e-10
mass 1 0
first 1 2.842170943e-14
median 1 0
density 9 3.469446952e-18
cdf 9 2.220446049e-16
localVol 63 0
localPDE 1 2.306746223e-05
jumpDensity 7 6.176722987e-10
MC mean GBM_MC 1 0.01375405306
martingale 60 0.003252589427
paired interval 60 1.748601264e-15
MC mean MERTON_MC 1 0.01279484753
MC mean HESTON_MC 1 0.02103826597
MC mean BATES_MC 1 0.01308438733
MC mean KOU_MC 1 0.03503391701
cash dividend 1 0.00508626547
joint 1 0.005164549627
RV 900 5.421010862e-19
BNS 800 4.574118861e-14
Student 680 5.329058589e-15
LM scale 680 1.421085472e-14
GPD shape vs MLE 4 0.01054542115
GPD shape vs law 4 0.04161296228
GPD q 4 8.67361738e-19
GPD ES 4 2.332722904e-11
committed BSM 28 7.077005648e-12
numeric comparisons 4316
```

### Further controls

These are reported separately to avoid double counting. The hedge experiment reprices a one-year 100/100 call under zero carry with σ=0.2, continuously divisible positions, no fees and discrete rebalancing on nested grids. Error is terminal self-financing wealth less exercise value. Portfolio verification compares Heston and Merton live-leg repricing and ledger changes on the private synthetic capture with independent engines. Derivatives use a different bump size. The calendar has one survivor at the first expiry and no remaining leg at termination.


```text
intervals=1 n=12000 mean=-0.0881381 rmse=6.0250502
intervals=4 n=12000 mean=-0.0270273 rmse=3.2419055
intervals=16 n=12000 mean=-0.0053990 rmse=1.6995437
intervals=64 n=12000 mean=-0.0050583 rmse=0.8614638
Conversion old and new, both signs, decimal parity 12
Observed-grid one-tick sensitivity 7
GPD independent draws -0.2 empirical exceedance 0.01086 conditional Wilson 0.01024 0.01152 ES difference 3.57e-05
GPD independent draws 0 empirical exceedance 0.00983 conditional Wilson 0.00924 0.01046 ES difference 5.67e-05
GPD independent draws 0.18 empirical exceedance 0.00888 conditional Wilson 0.00832 0.00948 ES difference -0.0001543
GPD independent draws 0.4 empirical exceedance 0.01179 conditional Wilson 0.01114 0.01248 ES difference 0.0014733
generator fine ANALYTIC 3.2876738182974208e-06
generator fine HESTON 7.599778306000005e-06
generator fine MERTON 3.6079760081797474e-06
Same-cut groups {'ITM/BOOK/INTERIOR/NONFINAL/RELEASE_KNOWN/UNKNOWN/INSUFFICIENT_OR_DEGENERATE': 14, 'OTM/BOOK/INTERIOR/NONFINAL/RELEASE_KNOWN/UNKNOWN/INSUFFICIENT_OR_DEGENERATE': 14}
Expiry populations {'2026-12-04T03:50:00Z': 14, '2026-12-25T03:50:00Z': 14}
Spread in ticks {10.0: 28}
Heston log-strike limits -0.009339830219953937 0.008342093066121834
Heston T, low/high strike, n, MAE 0.005483257229832572 below 8 42.781172466337416
Heston T, low/high strike, n, MAE 0.005483257229832572 above 6 42.103831336386285
Heston T, low/high strike, n, MAE 0.06301750380517504 below 10 272.3054293896713
Heston T, low/high strike, n, MAE 0.06301750380517504 above 4 265.5696658095285
Model score panels verified 14
HESTON delta 43 1.078114698e-06
HESTON gamma 43 3.983113664e-09
HESTON mark 43 6.536993169e-12
HESTON total INR 25 6.020854926e-10
MERTON delta 43 9.533908623e-07
MERTON gamma 43 3.874352559e-09
MERTON mark 43 1.222133506e-11
MERTON total INR 25 1.016815077e-09
overlay comparisons 308
```

The flat law with forward 100, annual volatility 0.2 and T=1 over irregular strikes [58,184] has supported mass 0.994830529549, left excluded mass 0.004349836818, right excluded mass 0.000819633633, supported first moment 99.603097728 and unresolved first moment 0.396902272. Local volatility forward-equation errors in normalized call units were 5.2917196e-05 and 2.3067462e-05. No normalization of the missing tails was performed.

## Actual private worker

Executed the packaged application with embedded isolated KRaft, disposable PostgreSQL and the existing private schema. These are synthetic captures only. A command references pinned bytes. A local interruption persists seven checkpoints. Invalid predecessor is rejected. A new application process handles each request, including the duplicate. A fresh read-committed reader verifies SQL payload equality for every message, distinct digest order and prior knowledge queries, including absence just before first availability. Result uniqueness is by digest. Duplicate result delivery remains idempotent.

The research sequence is initial, duplicate, changed market input, changed model parameters, then withdrawal. The prior portfolio sequence separately checks definition, order and cost corrections. The analytics-only control omits portfolios. At both initial and market correction, stripping only the optional block reproduces the next simpler reconstruction. The study matches direct replay. The capture correction affects the middle of three adjacent minutes. The primary study requests the last minute. Its surface identity changes through the far slice raw SVI fit while its fitted SSVI densities stay identical. The parameter replacement changes comparisons under the same logical cut. SHA-256 prefixes below identify each projected payload independently of the capture digest.

| Step | Capture digest | Result SHA-256 | Payload bytes | Disposition | Model cut revision |
|---|---|---|---:|---|---|
| 0 | a28c394607a21c19 | f2c9561d2e0c1dc8 | 6857541 | RECONSTRUCTED | d3dd8fd2-c134-838f-9f76-6a7a960f458f |
| 1 | a28c394607a21c19 | f2c9561d2e0c1dc8 | 6857541 | RECONSTRUCTED | d3dd8fd2-c134-838f-9f76-6a7a960f458f |
| 2 | ab0f0e16f079eed3 | 6ae4f199cdb4c570 | 6863769 | RECONSTRUCTED | b2281910-5138-8da5-8e2d-9ff3c3c6bb4a |
| 3 | e3067e3ee5d28d7a | 134b2f35875a441b | 6863860 | RECONSTRUCTED | 432234b6-416c-8f56-9568-707a0d6804c4 |
| 4 | d509de12b433c344 | 66e2afa1bb900da0 | 475 | WITHDRAWN | withdrawn |

### Three-cut correction and event control

The first verification draft incorrectly expected the next cut's SSVI density to change whenever the surface ID changed. The capture generator in AdvancedTest changes middle-minute quote volatility by 0.02 only. Inspecting the actual fitted parameters showed that only the later raw SVI fit changed, while the SSVI joint coefficients reproduced exactly. A second packaged run requested the prior, corrected and later minutes together. [window.py](checks/window.py) checks all three, including the numerical change at the correct time, the independent parameter revision, release timing, duplicate and withdrawal. Each line lists initial and corrected pairs of supported probability masses. The release is unknown before publication, incomplete at its anchor and evaluable at the next minute. Timing in this additional control overlaps numerical probes and is excluded from matched performance claims.


```text
2026-12-02T03:46:00Z mass (0.3990656225, 0.1198527468) (0.3990656225, 0.1198527468)
2026-12-02T03:47:00Z mass (0.3904060998, 0.1181075874) (0.3617420469, 0.1087660786)
2026-12-02T03:48:00Z mass (0.382774352, 0.116557698) (0.382774352, 0.116557698)
Stable prior, changed contemporaneous mass, unchanged later SSVI and changed later SVI. Event available only after window.
HISTORY cold_ms=8599.3618 bytes=7288630 {projection_ms=539.453000, staged_to_result_ms=10652.907000}
HISTORY cold_ms=3426.9052 bytes=7288630 {projection_ms=539.453000, staged_to_result_ms=10652.907000}
HISTORY cold_ms=7689.9218 bytes=7294811 {projection_ms=651.366000, staged_to_result_ms=3178.561000}
HISTORY cold_ms=7517.1865 bytes=7295068 {projection_ms=676.022000, staged_to_result_ms=3179.014000}
HISTORY cold_ms=3957.7988 bytes=475 {projection_ms=223.253000, staged_to_result_ms=74.915000}
HISTORY schema bytes=14999552
```


### Same-cut comparisons

This fixture combines independently generated close and book populations. Their levels deliberately differ. A large residual from the close can coexist with an accurate numerical solver. SVI and SSVI use fitted book evidence. The following is an execution and denominator check, unsuitable for choosing a model for NIFTY. The low-path worker study uses different numerical budgets from the independent grid. Counts are per model for 28 options across two maturities. A missing matched calendar point is no evidence for calendar consistency.

| Engine | Valued | Excluded | MAE | RMSE | Absolute ticks | Paired | Within fraction | Worst parity | Invalid verticals | Invalid butterflies |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| ANALYTIC | 28 | 0 | 156.79567 | 195.827 | 3135.9134 | 28 | 0 | 3.2400749e-12 | 0 | 0 |
| BATES | 28 | 0 | 176.80325 | 221.41609 | 3536.0649 | 28 | 0 | 3.2969183e-12 | 0 | 0 |
| BATES_MC | 28 | 0 | 184.53838 | 233.8554 | 3690.7677 | 28 | 0 | 1.9895197e-13 | 0 | 0 |
| CRR | 28 | 0 | 157.00114 | 196.07753 | 3140.0228 | 28 | 0 | 5.3432814e-12 | 0 | 0 |
| GBM_MC | 28 | 0 | 183.6333 | 226.36781 | 3672.666 | 28 | 0 | 2.5579538e-13 | 0 | 0 |
| HESTON | 28 | 0 | 156.4359 | 195.39618 | 3128.7181 | 28 | 0 | 3.2969183e-12 | 0 | 0 |
| HESTON_MC | 28 | 0 | 144.75918 | 182.63852 | 2895.1835 | 28 | 0 | 2.2737368e-13 | 0 | 0 |
| KOU | 28 | 0 | 170.4617 | 213.17846 | 3409.2339 | 28 | 0 | 3.2738257e-12 | 0 | 0 |
| KOU_MC | 28 | 0 | 178.5795 | 226.46196 | 3571.5899 | 28 | 0 | 1.4210855e-13 | 0 | 0 |
| MERTON | 28 | 0 | 176.37223 | 220.76396 | 3527.4445 | 28 | 0 | 5.8866689e-11 | 0 | 0 |
| MERTON_MC | 28 | 0 | 185.21524 | 235.70242 | 3704.3048 | 28 | 0 | 1.3677948e-13 | 0 | 0 |
| SABR | 28 | 0 | 157.07573 | 196.2119 | 3141.5146 | 28 | 0 | 3.2400749e-12 | 0 | 0 |
| SSVI | 28 | 0 | 206.33732 | 251.73742 | 4126.7463 | 28 | 1 | 3.2400749e-12 | 0 | 0 |
| SVI | 28 | 0 | 206.32758 | 251.74439 | 4126.5517 | 28 | 1 | 3.2400749e-12 | 0 | 0 |

Example synthetic contract input BLACK_SCHOLES_MERTON, X=25009.0, K=24850.0, T=0.00548325723, r=0.061, q=0.014, call=True. Observed synthetic close 191.0, bid/ask 270.95/271.45. Conditional σ=0.20 gives 244.492697. Model panel work charged 2318188 units. Research report 218986 bytes.

There are 5 portfolio definitions, 2 supported surface slices and 1 local interval. Matched synthetic Q minus P is 0.00015 − 0.00010 = 0.00005 integrated variance. The missing-pair and earlier-window tests return no value. The approved synthetic release is aligned to a completed one-minute endpoint. Tests also cover prior and delayed release cuts, interruptions, a muted path and a later price perturbation. A development control found spurious index volume in that muted path. Event quantity output now requires a derivative contract and separate dated OI and volume evidence. There is a permanent regression.

## Costs

HistoryRehearsal records its separate 100-job replay and each cold application wall time in ms (command submission through termination), bytes and SQL timestamp differences. The first staged-to-result duration includes intentional checkpoint interruption. Duplicate queries recover the original timestamps. Schema bytes include retained captures, projections, checkpoints, table overhead and indexes. Distinct job counts differ. Queue depth in the driver is at most one outstanding request. No saturated queue or distributed consumer test is implied.

### With conditional study

```text
HISTORY gc=133
HISTORY wall_ms=23796.20 cpu_ms=44046.88 allocated=15810276392 heap=164837712 ms=248.0927/297.9160/323.2313/343.9152
HISTORY cold_ms=7171.0244 bytes=6857541 {projection_ms=674.836000, staged_to_result_ms=8661.856000}
HISTORY cold_ms=2900.3595 bytes=6857541 {projection_ms=674.836000, staged_to_result_ms=8661.856000}
HISTORY cold_ms=5518.372 bytes=6863769 {projection_ms=519.816000, staged_to_result_ms=2160.199000}
HISTORY cold_ms=5942.3837 bytes=6863860 {projection_ms=676.488000, staged_to_result_ms=2015.864000}
HISTORY cold_ms=2635.8617 bytes=475 {projection_ms=184.928000, staged_to_result_ms=49.323000}
HISTORY schema bytes=14057472
```


### Portfolio control

```text
HISTORY gc=94
HISTORY wall_ms=11294.09 cpu_ms=23203.13 allocated=12960801144 heap=197194208 ms=108.7133/161.4351/192.7605/212.2941
HISTORY cold_ms=6467.5831 bytes=6638543 {projection_ms=610.500000, staged_to_result_ms=7973.910000}
HISTORY cold_ms=2700.1988 bytes=6638543 {projection_ms=610.500000, staged_to_result_ms=7973.910000}
HISTORY cold_ms=4969.5231 bytes=6644761 {projection_ms=623.329000, staged_to_result_ms=1562.703000}
HISTORY cold_ms=5121.4667 bytes=6644760 {projection_ms=569.623000, staged_to_result_ms=1717.621000}
HISTORY cold_ms=5256.7056 bytes=6644761 {projection_ms=637.010000, staged_to_result_ms=1863.017000}
HISTORY cold_ms=5537.4147 bytes=6644878 {projection_ms=705.759000, staged_to_result_ms=1800.881000}
HISTORY cold_ms=2842.4124 bytes=475 {projection_ms=201.259000, staged_to_result_ms=58.558000}
HISTORY schema bytes=22396928
```


### Analytics control

```text
HISTORY gc=110
HISTORY wall_ms=10081.60 cpu_ms=20890.63 allocated=12212172376 heap=150404720 ms=98.6941/142.4256/161.8906/171.4614
HISTORY cold_ms=6761.2205 bytes=6265368 {projection_ms=544.231000, staged_to_result_ms=8060.938000}
HISTORY cold_ms=2712.241 bytes=6265368 {projection_ms=544.231000, staged_to_result_ms=8060.938000}
HISTORY cold_ms=5078.7094 bytes=6271650 {projection_ms=565.620000, staged_to_result_ms=1522.743000}
HISTORY cold_ms=2915.5984 bytes=475 {projection_ms=206.208000, staged_to_result_ms=56.674000}
HISTORY schema bytes=8699904
```

### Matched calculation benchmark

The first three rows compare the same original QFAE-11 portfolio workload in the same JVM with the study omitted, enabled and recomputed after correction. Separate rows measure one to 28 Heston prices, 12-step Heston MC by number of paired samples, calibration and increasing path counts. Scenario rows time the study with a precomputed base portfolio. Measurements are p50/p95/p99/maximum milliseconds, throughput, process CPU milliseconds per job, current-thread allocation bytes per job, sampled heap bytes, GC count and serialized result bytes. A hit means a repeated deterministic pricing input within a request. Each corrected job gets its own cache. JIT and system noise affect maxima. These figures do not establish sustained capacity.


```text
request bytes omitted=1648452 study=1650430 corrected=1650625
omitted ms=91.14490/130.45710/133.15900/153.33210 jobs/s=10.518 cpu_ms/op=148.43750 alloc/op=130358367 peak=180613296 gc=102 bytes=6638130
study ms=187.26430/253.74570/282.59560/286.65030 jobs/s=5.108 cpu_ms/op=288.59375 alloc/op=156934499 peak=182184096 gc=122 bytes=6857128 bars=992 hits=108 evaluations=346 valued=392
corrected ms=186.37700/268.05720/277.22220/280.30320 jobs/s=5.105 cpu_ms/op=286.40625 alloc/op=157465809 peak=185524480 gc=126 bytes=6863294 bars=992 hits=108 evaluations=346 valued=392
heston1 ms=0.24490/0.45470/0.68830/0.74850 jobs/s=3418.523 cpu_ms/op=0.31250 alloc/op=400 peak=223658592 gc=0 bytes=101
heston7 ms=1.65290/2.91630/2.97900/3.06620 jobs/s=529.162 cpu_ms/op=2.03125 alloc/op=1240 peak=223658592 gc=0 bytes=715
heston14 ms=3.47700/5.77490/6.06840/6.07740 jobs/s=256.410 cpu_ms/op=4.37500 alloc/op=2216 peak=223658592 gc=0 bytes=1432
heston28 ms=7.07920/12.39520/13.58550/14.15160 jobs/s=125.257 cpu_ms/op=8.28125 alloc/op=4176 peak=223658592 gc=0 bytes=2865
paths256 ms=0.32290/0.46220/0.57450/0.59150 jobs/s=2860.036 cpu_ms/op=0.31250 alloc/op=198200 peak=223658592 gc=0 bytes=277
paths1024 ms=1.22030/1.81940/2.01650/2.17100 jobs/s=735.021 cpu_ms/op=0.78125 alloc/op=788024 peak=222861864 gc=1 bytes=277
paths4096 ms=5.18880/7.12490/7.37550/7.61110 jobs/s=184.300 cpu_ms/op=3.59375 alloc/op=3147320 peak=223699864 gc=2 bytes=278
smile ms=0.35000/0.67420/1.13260/1.68370 jobs/s=2370.376 cpu_ms/op=0.62500 alloc/op=252069 peak=220572552 gc=1 bytes=262
SSVI ms=2.06470/4.23850/4.33930/4.49310 jobs/s=397.610 cpu_ms/op=3.28125 alloc/op=3426483 peak=223718280 gc=0 bytes=7566
scenario1 ms=80.14720/117.51470/126.64370/126.90030 jobs/s=11.723 cpu_ms/op=84.37500 alloc/op=27039675 peak=223762872 gc=22 bytes=209642
scenario4 ms=100.48540/135.11360/145.91860/159.61880 jobs/s=9.505 cpu_ms/op=102.65625 alloc/op=27583440 peak=222514320 gc=16 bytes=226399
scenario12 ms=159.66690/208.25560/217.57240/255.46030 jobs/s=6.018 cpu_ms/op=163.90625 alloc/op=28943013 peak=223658592 gc=24 bytes=271048
```

### Interpretation and conditioning

The paired portfolio-only reconstruction uses the original QFAE-11 synthetic 992-bar cohort. QFAE-11 separately recorded 83.2855 ms median, 110.8256 ms p99, 129,242,263 allocated bytes and 6,634,373 serialized bytes per reconstruction. That earlier JVM provides historical context only. Compared in this run with the same inputs and alternating order, the study adds 96.1194 ms to the median, 26,576,132 allocated bytes (20.39%) and 218,998 serialized bytes (3.30%). The corrected workload reconstructs from the complete approved capture. The marginal cost supports keeping calibration and simulation off the quote path. The 108 hits among 454 deterministic requests represent reuse within a single study. There is no cross-dataset reuse. All 392 rows of the 28 × 14 comparison were valued. Each scenario benchmark holds the underlying 28-option comparison fixed as well as varying the overlay workload.

[Conditioning](checks/Conditioning.java) times ten separate Heston fits after two warm-ups. On this small sample nearest-rank p95 and p99 both equal the maximum. The second part perturbs only one 365-day strike-100 quote by 0.01 and compares price, tick and interval losses. Local standard errors below are in transformed coordinates. Uninformative wide bands supply no independent parameter information.


```text
Heston n=10 identified=10 ms p50=1848.4905 max=2392.4246 perSecond=0.510 alloc/op=1118924 cpu_ms/op=1926.563 gc=1
one tick PRICE LOCAL_FIT rawRMSE=0.0014230057017215662 parameters=[0.040007931735346294, 1.701030681346107, 0.049980236054785555, 0.41917163339579405, -0.600989054909971] localSE=[3.78985039001158E-4, 0.003544395155619714, 5.410712487710877E-4, 0.0021381107786842633, 0.001006595200394256] pivot=0.03037650577530829
one tick TICK LOCAL_FIT rawRMSE=0.001423005701720542 parameters=[0.04000793177324695, 1.7010307391822879, 0.04998023586845685, 0.4191716410217846, -0.6009890546183762] localSE=[3.789850452544312E-4, 0.0035443951333393644, 5.410712341426944E-4, 0.002138110790801393, 0.0010065951986288964] pivot=0.030376505386663633
one tick INTERVAL ITERATION_LIMIT rawRMSE=0.004162084190577085 parameters=[0.0401353723668189, 1.6994390484806554, 0.05005741987066235, 0.4218992146589574, -0.598326823711461] localSE=[8.316060467410194E-6, 2.3805416251450063E-5, 2.8238330703710545E-6, 1.300709709913584E-5, 1.302789848450674E-5] pivot=0.13185670402907357
uninformative bands WEAK_IDENTIFICATION pivot=0.0
```

The unperturbed fits converged in all ten repetitions. With the single-tick perturbation the price and tick losses still identify local fits. The interval objective reached its iteration limit. The wide-band case failed identification. Neither of the latter outcomes qualifies replacement coefficients. No tolerance or iteration budget was relaxed.

## Limitations relevant to acceptance

* The synthetic close and book fixture is a controlled mathematical comparison. In the worker, all bands were 10 ticks wide and these options were in a nonfinal interior session. There was no independent population for each time, regime, liquidity or expiry group. Neither fit statistics nor price agreement establish future accuracy.
* The raw local detector flagged at least one non-target observation in 26 of 100 quiet windows and 33 of 100 volatility ramps. The added prior-RMS and retention controls reduced these to 4 and 8 respectively at a one-interval delay. In total 500/500 large planted jumps were located with the right sign, including aggregated tests. Conditional success on these deliberately large jumps says little about smaller observed jumps. Censor the final candidate until its next interval is available.
* GPD held-out exceedance frequencies for a nominal 1% ranged from 0.888% to 1.179%. Intervals conditional on estimated parameters omit estimation risk. Limited visibility of the option wings is material. The two packaged SSVI expiry slices at the last minute retain only 38.28% and 11.66% of mass over the available strikes. Do not use these to price an unobserved full distribution or supply an unconditional variance expectation.
* Only the QFAE repository changed. The isolated database fixtures were returned to their stopped state. Raw requests, build products, database and Kafka files and logs remain excluded from evidence. The [handoff](README.md) records the precise dependencies and later phases.
