# QFAE-11 verification record

29 December 2026, local Java 21, [repeatable procedure](run.md). All job populations below are synthetic, including the authorization fixtures, portfolio definitions, final publications and depth. [Gate decisions and limitations](README.md) distinguish offline acceptance, supported historical workflow and remaining dependencies.

## Custody and build identity

| Item | Measured identity |
|---|---|
| Reviewed main, origin/main and remote HEAD before editing | 106adad979940f9065c1f6ace54ca53aca321371, clean |
| QFAE-10 implementation | 0e87d0ccadcbc0e10e12958b15e1956d9bb87082 |
| Baseline build ledger | 447 files, d966955c23a6226889f1b50bb71146f0d81953172c8edd4efe27d2cc7d64df7e |
| Baseline package | 959 entries, JAR SHA-256 9c31ff3be040fb0ecdded37d38ba23fcf8a0b05ce43429e143d5fe584476369a |
| Implementation tested | 12104fd46ea9acd6ce54f533efd2baccfe6db8a9 |
| LF-normalized pre-clean, checked-out and committed ledger | 458 files, d65427f3b488ed343edb16fd1a9a440b5ae8285ef8dcac461cc7d9d38762a2bf |
| Final package | 1,029 BOOT-INF/classes files individually equal to probe extraction and target/classes. JAR SHA-256 dfc332f2d1435598dc86b4fc776c9fbd420ea1b35ecfb523c151a1ef72bccdf0 |

The evidence commit follows the Java implementation. The original backlog retains 105 identities and assignments. Only the decision cells for 086, 087, 089, 090, 096, 097 and 098 changed. Sibling repositories are read-only. Baseline revisions in MBDC, BSS, GMIE, Sentinel, FE order were 938fa0aad44d, a1627817bb70, ef9d56e7c807, 525390de12d9 and 9a1c90cee241.

## Reproduction on unchanged classes and correction

[Reproduce.java](checks/Reproduce.java) used the same five scheduled one-minute observations with a two-bar opening and the same 100-return distribution on both packages. Gap is the zero-based withheld observation, with −1 meaning no gap. The floating-point product is deliberately printed for contrast with the exact rank in the corrected engine.

### Reviewed package

```text
gap=-1 high=102.0 low=99.0
gap=2 high=205.0 low=202.0
gap=0 high=103.0 low=100.0
gap=1 high=204.0 low=101.0
tail=0.05 product=5.0 VaR=0.02 ES=0.02
tail=0.07 product=7.000000000000001 VaR=0.001 ES=0.02
tail=0.071 product=7.1 VaR=0.001 ES=0.019732394366197184
```

### Corrected package

```text
gap=-1 high=102.0 low=99.0
gap=2 high=102.0 low=99.0
gap=0 high=null low=null
gap=1 high=null low=null
tail=0.05 product=5.0 VaR=0.02 ES=0.02
tail=0.07 product=7.000000000000001 VaR=0.02 ES=0.02
tail=0.071 product=7.1 VaR=0.001 ES=0.019732394366197184
```

* F01 passed. A completed opening survives later interruptions. Missing either required opening bar withholds it. Daily and shortened buckets cannot impersonate a complete intraday opening. The session tests also replace a high, withdraw evidence, lengthen the opening, check independent session resets, suppress false gaps and check replay equality. The measured technical segment still resets on interruption.
* F02 passed. The integer rank at .07 stays seven. The next strictly positive decimal increment selects eight. The descriptive worker receives 101 daily levels yielding 100 returns with VaR and ES .02. The portfolio test uses 100 marked changes, seven INR 1,300 losses, one INR 65 loss and 92 zeroes. Drawdown is INR 9,165. At .07 VaR and ES are INR 1,300 and at .071 VaR is INR 65.

## Regression and independent verification

The clean Maven verification with the existing fixture gates succeeded in 05:43. Surefire recorded 108 suites, 397 occurrences, 396 passed, one skip and zero failures or errors. The [identity check](checks/regression.py) preserved 382 of 382 previous occurrences and effective outcomes across 106 previous suites. The sole skip remains com.qfae.integration.Service1HistoricalDataIntegrationTest.loadsActualService1CandlesAndComputesRealizedVolatility. The 15 new passing tests are listed below.

```text
passed com.qfae.ingestion.shadow.PortfolioTest.fixedForwardAndIndependentZeroVolatility
passed com.qfae.ingestion.shadow.PortfolioTest.hundredSynchronousHistoricalPnlChanges
passed com.qfae.ingestion.shadow.PortfolioTest.limitsAndStressDomain
passed com.qfae.ingestion.shadow.PortfolioTest.noFallbackForMissingLegOrUnsupportedAuthority
passed com.qfae.ingestion.shadow.PortfolioTest.payoffMetamorphisms
passed com.qfae.ingestion.shadow.PortfolioTest.revisionsAndFuturePerturbation
passed com.qfae.ingestion.shadow.PortfolioTest.settlementRequiresApprovedPublication
passed com.qfae.ingestion.shadow.PortfolioTest.simultaneousGreeksCostsAndDepth
passed com.qfae.ingestion.shadow.PortfolioTest.singularAndConditionedHedges
passed com.qfae.ingestion.shadow.PortfolioTest.survivingLegAndSubsequentExpiry
passed com.qfae.ingestion.shadow.SessionRiskTest.decimalRankThroughDailyStudy
passed com.qfae.ingestion.shadow.SessionRiskTest.exactTail
passed com.qfae.ingestion.shadow.SessionRiskTest.expiryAndSeasonalControl
passed com.qfae.ingestion.shadow.SessionRiskTest.profilesAndPatterns
passed com.qfae.ingestion.shadow.SessionRiskTest.sessionEvidenceSurvivesOnlyUnrelatedGaps
```

The three earlier controls for non-crossing gamma extrema, nested trade windows and premature final references ran again. The prior independent reference passed all 16,226 comparisons. The new oracle reported 31,740 comparisons, separately counted, with no tolerance changes. The count includes many exact rank and tail cases. These are numerical comparisons, not independent market observations. Each numeric row below contains family, count, maximum absolute difference in its own units. Contracts use exact fractions and decimal checks. The price and Greek reference uses independent high-precision discounted normal integrals and numerical partials. See [methods](methods.md) and [the executable reference](checks/reference.py).

```text
named 33 directions 66 random 250
worker Counter({'REPRICED': 30, 'CONDITIONAL_PATH': 30})
template 162 0
slope 1400 0
payoff 4200 0
rational root 348 0
decimal root 348 0
finite bound 357 0
flat 10 0
rank 7028 0
VaR 7028 0
ES 7028 0
patterns 256 0
SAR 255 0
Supertrend 242 2.842170943e-14
entry charges 30 0
multiplier 90 0
entry cash 90 0
calibrated model 84 4.945377441e-12
leg Greeks 1092 3.637978807e-11
net Greeks 429 2.793967724e-09
gross Greeks 429 3.725290298e-09
portfolio differentiation 26 1.862645149e-09
fractional hedge 12 4.440892099e-16
hedge residual 30 1.421085472e-14
mapped Greeks 150 2.842170943e-14
survivor or shock 90 6.96331881e-12
portfolio path 90 5.957190297e-10
attribution sum 30 0
settlement 174 0
costed path 30 0
box rate 6 0
shared depth 2 0
unfilled 2 0
marked VaR 20 0
corrected entry 1 0
cost revision 2 0
definition reversal 1 0
surface vol 42 2.498001805e-16
surface price 42 5.059064279e-12
TPO 80 0
print TPO 2 0
print bins 2 0
total 31740
```

Additional assertions in Causality and BoundaryProbe are outside those comparison counts. An interrupted tape resets its baseline. Clock, expiry flag, spread condition and session class restrict comparable observations. A complete TPO panel uses only completed bracket evidence. Trade visits and bar-inferred ranges are separate populations.

```text
prefix and future mutation: 40 spot endpoints, 75 paired cuts, 11 fitted cuts
recursive correction, missing authority, reordered duplicate quote and transaction: passed
```

```text
approved offsets 0/600/9300s, initial halt, later gap and shortened schedule checked
qualified native alert cuts pooled=6 spread-stratified=4 interrupted=0
catalogue at cut=68 common with costed diagram reconciliation=56 path-only=12
all five transports, seven horizons, joint shocks=35 hedge systems=5
```

## Packaged replay and recovery

A loopback disposable KRaft broker and PostgreSQL 16 with TimescaleDB exercised private capture, SQL checkpoints, result publication and projection. The separate PostgreSQL 17 trigger fixture was enabled in the Maven gates. Each job used an isolated schema. Each worker attempt launched a fresh packaged JVM. The driver interrupted staging after seven checkpoints, rejected an invalid predecessor and resumed processing. It checked the reconstruction against local replay and the committed Kafka bytes against SQL. Duplicate requests were byte-identical and produced no additional immutable result. The original and corrected runs with the portfolio omitted matched all corresponding non-portfolio reconstruction fields. No public FE event was sent. Both local database fixtures were returned to their stopped state.

The workload covers four synthetic sessions, 31 instruments, 124 slices, 620 observations, 992 reconstructed bars, 279 volatility windows and 40 pricing chains with the prior positioning, tape, volatility, exposure, exchange and descriptive studies. The five portfolio definitions were straddle, calendar, box, shared and wing, each at three times. All 15 marks succeeded. Of 60 stress paths, 30 were repriced and 30 had conditional settlements. Liquidation had 12 displayed-only estimates, two missing depth or proof and one partial fill. A valid mark does not imply an executable exit.

The following rows use the straddle at 2026-12-02T03:47:00Z, with one logical identity and five distinct calculation revisions before withdrawal. Knowledge advances by one second per new capture from 2026-12-04T04:50:00Z. Digests are SHA-256 prefixes of committed payloads. The initial earlier valuation retains its original surface and stress outputs on the market correction. Amounts are INR rounded here to four decimals.

| Attempt | Output digest | Surface | Before fees | Incurred | SSVI scenario net |
|---|---|---|---:|---:|---:|
| Original | 53dbb29045c00e19 | 441300ff1bc6 | 130.0000 | 22.0000 | 7410.4059 |
| Duplicate | 53dbb29045c00e19 | 441300ff1bc6 | 130.0000 | 22.0000 | 7410.4059 |
| Market correction | 1248f84bb0fe8814 | 25fa1438a008 | 130.0000 | 22.0000 | 9327.2762 |
| Entry correction | db5bfe45f320f0e9 | 25fa1438a008 | 0.0000 | 22.0000 | 9197.2762 |
| Charge revision | 84592b345e5f4e1a | 25fa1438a008 | 0.0000 | 26.4000 | 9192.8762 |
| Definition reversal | 3303e601d2f202d6 | 25fa1438a008 | 0.0000 | 26.4000 | -9250.3962 |
| Withdrawal | 9fa6146715928dfa | - | - | - | - |

**Rejected development trial.** The first clean trial had 396 tests. Independent committed-output checks caught a changing scenario valuation under an unchanged surface identifier. A continuity key was insufficient to identify the fitted data. The production reference now binds time, continuity, fit policy, fitted nodes and joint parameters. A permanent regression checks the changed and unaffected cuts. The final clean suite adds daily-workflow rank coverage. Both packaged populations and numerical references ran again. During oracle development, ordered template labels, input-key lookup and expected stale depth handling also needed correction. No production eligibility rule was relaxed.

### Portfolio attempts

```text
HISTORY gc=81
HISTORY wall_ms=9518.26 cpu_ms=19734.38 allocated=12948217208 heap=222063424 ms=89.4010/136.6616/140.2551/148.3948
HISTORY cold_ms=5975.9378 bytes=6634786 {projection_ms=637.824000, staged_to_result_ms=7194.847000}
HISTORY cold_ms=2437.4178 bytes=6634786 {projection_ms=637.824000, staged_to_result_ms=7194.847000}
HISTORY cold_ms=4672.1187 bytes=6641004 {projection_ms=599.786000, staged_to_result_ms=1839.971000}
HISTORY cold_ms=4411.2216 bytes=6641003 {projection_ms=466.060000, staged_to_result_ms=1533.212000}
HISTORY cold_ms=4371.2939 bytes=6641004 {projection_ms=546.917000, staged_to_result_ms=1401.755000}
HISTORY cold_ms=5699.2624 bytes=6641121 {projection_ms=582.927000, staged_to_result_ms=1945.261000}
HISTORY cold_ms=2573.3178 bytes=475 {projection_ms=189.778000, staged_to_result_ms=46.415000}
HISTORY schema bytes=22405120
```

### Matched attempts without the optional block

```text
HISTORY gc=105
HISTORY wall_ms=9405.34 cpu_ms=19359.38 allocated=12276556928 heap=149784280 ms=70.4449/188.1423/205.1170/216.4144
HISTORY cold_ms=5378.1172 bytes=6265368 {projection_ms=592.298000, staged_to_result_ms=6526.613000}
HISTORY cold_ms=2275.1233 bytes=6265368 {projection_ms=592.298000, staged_to_result_ms=6526.613000}
HISTORY cold_ms=4328.0369 bytes=6271650 {projection_ms=619.057000, staged_to_result_ms=1491.718000}
HISTORY cold_ms=2955.2781 bytes=475 {projection_ms=219.091000, staged_to_result_ms=53.838000}
HISTORY schema bytes=8699904
```

In both transcripts the first two HISTORY lines describe an in-process 100-replay measurement after ten warm-ups. Later lines give launch-to-projection wall time (cold_ms), projected bytes, SQL result-to-projection and capture-staging-to-result elapsed times in milliseconds. Initial staging includes the interruption. A duplicate reads original SQL timestamps. Last is total relation storage including indexes, captures and checkpoints. The portfolio population had six unique revisions versus three for the control, so these storage totals do not isolate marginal portfolio cost. Timings include local infrastructure effects. They do not isolate pure Kafka latency.

## Matched local measurement

CombinedBench rotates order in one JVM, 12 warm-ups then 100 jobs per case. Each row gives p50/p95/p99/maximum milliseconds, measured jobs per second, calling-thread allocation in bytes per job, process CPU milliseconds per job, peak sampled JVM heap bytes, observed GC count, reconstruction bytes and qualified bar count. Serialization for size is separate from measured replay time.

```text
omitted ms=71.3013/89.0887/105.2548/125.9449 jobs/s=13.807 allocated/op=121171574 cpu_ms/op=138.594 peak=197855400 GCs=83 bytes=6264955 bars=992
portfolio ms=83.2855/103.1427/110.8256/142.0837 jobs/s=11.985 allocated/op=129242263 cpu_ms/op=159.375 peak=196280472 GCs=95 bytes=6634373 bars=992
corrected ms=81.4560/101.6892/113.5375/121.9142 jobs/s=12.023 allocated/op=129422207 cpu_ms/op=159.688 peak=198352856 GCs=93 bytes=6640529 bars=992
```

Adding the portfolio to this population increased median latency by 11.9842 ms, allocation by 8,070,689 bytes per replay and output by 369,418 bytes. The corrected request rebuilds the captured window. A small timing advantage in that row does not establish a faster incremental correction algorithm.

### Isolated portfolio block

StrategyProbe measures the portfolio block over an already reconstructed market. Each line reports p50/p95/p99/maximum nanoseconds, allocated bytes per operation and operations per second using the QFAE-08 harness. The 7 × 7 case is a four-leg price/volatility grid. The 15-mark case includes term, surface, hedge, historical risk and depth work. Four alternative portfolios in one request shared 36 shifted revaluations versus 4 × 36 separately. Each alternative consumes its own hypothetical book. The 15-mark summary records 63 repricings and 27 cached marks. The legacy probe label “fits” here counts shifted repricings, with no new calibration.

```text
legs1 ns=1209450.00/2381450.00/2871400.00/7561700.00 bytes=412560 perSecond=699.73
legs2 ns=1008950.00/2047750.00/2481750.00/2613100.00 bytes=516020 perSecond=848.32
legs4 ns=1353250.00/2780550.00/3695350.00/5729550.00 bytes=733835 perSecond=661.59
legs6 ns=1337000.00/2453450.00/3440350.00/5479950.00 bytes=929837 perSecond=651.29
legs24 ns=2821800.00/4727950.00/5121400.00/5188400.00 bytes=2455935 perSecond=318.06
grid7x7 ns=5523800.00/10666700.00/11637000.00/12981100.00 bytes=7517682 perSecond=149.20
portfolio15 ns=10103800.00/14462100.00/16476800.00/20495700.00 bytes=8177721 perSecond=91.83
shared4 ns=5126100.00/8601700.00/10213400.00/13192500.00 bytes=6434395 perSecond=172.69
separate4 ns=6504100.00/13658200.00/15168300.00/16109900.00 bytes=6986660 perSecond=131.15
shared=36 single=36 portfolio=369405 fits=63 models=27
```

These measurements do not qualify sustained load, live execution, broker latency, multi-instance failover or production capacity. Retain the separate QFAE-13 work and OPS-09 gates.
