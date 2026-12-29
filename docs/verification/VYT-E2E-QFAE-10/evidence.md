# Verification on 29 December 2026

## Source and custody

Clean main and origin/main at e26168bce15cb8f281cece483f210ef1a3e9fa6f, QFAE-09 implementation 2615140fbc492c7aa3d975458283e508a4afd1fc. Earlier QFAE-08 publication fe0e2ff7527825e27e4581708be17939b4ec7800 and implementation 403ca1a066b2cfa977753b41000d6053336e21e8 remain in history. Baseline 437 LF-normalized inputs, 63029af540eea31d58df2a7836a54366e93088527c95b38dd7c0846c2d41d2ec. Reproduction used the unchanged packaged classes and tests before editing. Original archive SHA-256 f7048a4cf45f9511de8735a7bf96ace2c6aa12cdbf7b507193287da1d6731b4a, 907 packaged files checked.

Implementation **0e87d0ccadcbc0e10e12958b15e1956d9bb87082**, 447 build inputs, **d966955c23a6226889f1b50bb71146f0d81953172c8edd4efe27d2cc7d64df7e**. The pre-clean ledger matched the working files and Git tree after commit. Candidate archive SHA-256 9c31ff3be040fb0ecdded37d38ba23fcf8a0b05ce43429e143d5fe584476369a. All 959 BOOT-INF/classes file entries matched the extracted candidate and target/classes. Archive hash identifies this build, including packaging metadata. The evidence commit is the following docs-only revision, identifiable by git log -1 -- docs/verification/VYT-E2E-QFAE-10.

| Read-only checkout | HEAD before and after, zero working changes |
|---|---|
| Market-Broker-Data-Cluster | 938fa0aad44da4fac7c3e92a353e0bb0a0c5a383 |
| broker-session-service | a1627817bb70687baaa6c0c75440fd03292a1cab |
| global-market-intelligence-engine | ef9d56e7c8077eb0b8c906c9539cf8ec5ccd2365 |
| nifty50-sentinel | 525390de12d909c1f88e024b095fd174f7618986 |
| feature-engineering | 9a1c90cee241f92a82e0e03fce9583ee37050ecd |

## Reproduction and remediation

[Findings.java](checks/Findings.java) exercises the identical reviewed scenarios. The before fixture in ExchangeTest had a positive 100-unit session and 100-unit terminal population with unequal money. Corrected positive fixtures use 200 session units, 100 terminal units and timed auction evidence. Old contradictions are exercised as negatives. The existing ExposureTest tangent assertion now checks nearestCandidate and absence of a confirmed flip.

| Finding | Unchanged baseline | Tested implementation |
|---|---|---|
| QFAE-08-F01 | 46/72 uniformly signed portfolios marked RESOLVED. Forward 25000, vol .16, ten days less nine, ?65 per leg gives ratio 0.9981619847314991, distance ?45.950381712522855 points, residual ?1.0384012737605256e?5. | All 72 NO_ROOT_DETECTED. Mixed controls 0.9020312388587628 and 1.1087863702545293. Manufactured tangent, both directions of perturbation, tiny exposures, grid cancellation, zero, underflow, unavailable shifts and exhausted budget checked. |
| QFAE-09-F01 | Original option and zero session both COMPARED true at 175.00. Analogous futures branches at 25015.50. | Both original and zero cases for both contracts withheld CONTRADICTORY_TRADE_WINDOWS without a comparison. Compatible controls retain 175.00 and 25015.50. AdmissionTest checks venue-wise volume, turnover, population mismatch, absence and exclusions. ExchangeTest retains settlement, exception, last trade, illiquid and stock branches. |
| QFAE-09-F02 | A one-second-early final at 201 changed the 50-member calculation from 23937.25 to 24189.75 and still compared. | PREMATURE_FINAL_CLOSE with no comparison. On-time and delayed publication pass with the same valid price. Premature target, withdrawal and auction boundary controls cover the isolated venues. |

## Regression, causality and application

Clean Maven verify succeeded in 6 min 03 s. The [identity check](checks/regression.py) extends QFAE-09 using the twelve prior ExchangeTest identities. The first invocation correctly rejected unstaged sources. After staging, all 370 baseline identities and effective outcomes matched. The only skip remains com.qfae.integration.Service1HistoricalDataIntegrationTest.loadsActualService1CandlesAndComputesRealizedVolatility. No live access was attempted.

```text
build 447 d966955c23a6226889f1b50bb71146f0d81953172c8edd4efe27d2cc7d64df7e
suites 106 tests 382 Counter({'passed': 381, 'skipped': 1})
unchanged 370
passed com.qfae.ingestion.shadow.AdmissionTest.cancellationScaleAndBrackets
passed com.qfae.ingestion.shadow.AdmissionTest.comparableWindowsPerVenue
passed com.qfae.ingestion.shadow.AdmissionTest.finalPrintClockAndAuction
passed com.qfae.ingestion.shadow.AdmissionTest.positiveMinimaNegativeMaxima
passed com.qfae.ingestion.shadow.StudyTest.candleCausalityAndFilters
passed com.qfae.ingestion.shadow.StudyTest.integrated
passed com.qfae.ingestion.shadow.StudyTest.longDailyPathAndSyntheticCustody
passed com.qfae.ingestion.shadow.StudyTest.overlapAgainstAllPairs
passed com.qfae.ingestion.shadow.StudyTest.pinnedRevisionAndPrivateEvaluation
passed com.qfae.ingestion.shadow.StudyTest.plantedLagAndBreaks
passed com.qfae.ingestion.shadow.StudyTest.profilesDoNotTurnQuotesOrBarsIntoTrades
passed com.qfae.ingestion.shadow.StudyTest.statisticalProperties
```

VolatilityCertificationKafkaTest verifies the ?6 change on the revision output from 110 to 104, together with the prior realized variance, ownership and temporal gates. ShadowKafkaRuntimeTest retained admission, committed processing, rebalance and empty-state restoration. The private worker uses PostgreSQL checkpoints, separately from those Streams stores.

HistoryRehearsal used isolated KRaft and TimescaleDB/PostgreSQL, Java 21 and four separate packaged JVMs per profile. It resumed seven staged slices, rejected an invalid predecessor, submitted initial, duplicate, corrected and withdrawn captures and compared read-committed records with SQL bytes. Exactly three distinct result digests, historical as-of reads, a prehistory miss, byte-identical duplicate, changed correction and empty withdrawal passed. The worker deliberately rebuilds descendants from the approved file.

The matched exchange and analytics files were equal after removing the optional request and the different correction predecessor digest. All prior reconstruction fields compared equal between the two modes. Each positive revision covered 31 instruments, four synthetic sessions, 620 raw minutes, 992 buckets across three frames, 40 pricing chains, 30 tape lanes, 20 surface cuts, 11 exposure cuts and four exchange frames. The new block used five requested instruments, two frames, six pairs. Of 35 paired reports 27 initially measured, six had zero variance and two lacked aligned evidence. After correction the counts were 28, five and two. One native pair measured, one lacked a spot tape and another exceeded the permitted gap. All 45 interval outputs measured. Of 22 profile panels, two used synthetic trades, sixteen had eligible bar allocations and four retained time-only index evidence. There were 22 native alerts and 25 isolated evaluation records. No actual participant inference or licensed reconciliation.

[Causality.java](checks/Causality.java) compared appended and mutated populations. Earlier results remained unchanged at 40 spot endpoints, 75 paired cuts and 11 fitted cuts. A corrected input changed EMA outside its nominal window while a distant SMA stayed equal. Denying a middle candle removed its indicators and reset its descendant. Reordered duplicate quotes and trades left bytes equal. StudyTest also covers temporal confirmation, prior-only scores, rank ties, flat and singular populations, missing inputs, structural changes, daily estimation, unsupported authority and 150 random brute-force overlap checks. The daily statistical path was exercised through HistoryAnalytics, successful discovery on longer synthetic simulations through the estimator. The short packaged example cannot prove an identified model.

## Independent numerical results

[reference.py](checks/reference.py) checks [StudyProbe](checks/StudyProbe.java), the original reproducer and both worker revisions. Each line below gives group, scalar comparisons and maximum absolute error. Fixed mixed tolerance 2e?10 ? max(1, |reference|) with explicit 1e?8 for indicator and selected library comparisons, 1e?13 for HY covariance. Exact booleans, statuses, 1,800 gamma sign checks, bin maps and custody assertions are additional. The 32 seeded 300-sample simulations supported 14/16 common trends and withheld two at integration gates. Eight independent pairs hit break controls, one failed integration and seven failed cointegration. These small samples do not estimate live false-positive rates. The delayed native fixture peaked at +1000 ms (0.9999999999999991). Refresh, 500 ms and 1000 ms previous-tick zero-lag normalized values were 0.06762, 0.07249 and 0.07890, respectively, with no exact matches. This illustrates sampling sensitivity on one synthetic path.

```text
drawdown 256 0
pattern 256 0
indicators 10048 9.97602e-12
candles 1279 1.110223e-16
volume 484 4.4408921e-16
displacement 242 1.0491608e-14
break 484 0
ichimoku 230 0
distribution 672 3.5527137e-15
relationship 288 9.4924069e-15
lag 704 1.110223e-15
adf 192 4.7961635e-14
kpss 64 1.6830981e-13
pp 64 2.4558133e-13
vr 64 3.3306691e-16
scaling 64 1.110223e-16
eg 96 1.1652901e-12
gg 28 2.220446e-16
hasbrouck 28 4.4408921e-16
native 21 9.7959835e-15
extrema 225 4.2188475e-15
bracket 6 1.8869351e-12
index level 1 0
interval 90 0
tpo 44 0
profile 72 0
node 108 7.2759576e-12
area 72 0
vwap 4 0
baseline 40 0
all comparisons 16226
```

QFAE-07 volatility, QFAE-08 Greek and QFAE-09 exchange oracles passed again. The 24 reported volatility categories sum to 28,790 checks including numerical curvature (largest absolute deviation 1.48234e?6, relative 5.74174e?7). 100/100 fitted surfaces, 300/300 raw slices. Greek checks 4,192, largest absolute repricing difference 6.55123e?7. Exchange checks 1,831, largest absolute difference 1.94336e?10 bps. The [public strip](../VYT-E2E-QFAE-09/evidence.md) still gives 26.671574091474 versus printed 26.66, outside 0.005. Preserve the precision question.

## Matched cost

Same build, corrected evidence and worker settings, analytics enabled first and omitted on the companion run. This controls for the three corrections and isolates incremental work. The original QFAE-09 binary was used for defect reproduction. No comparison to the invalid settlement population is presented as a matched benchmark. Each run had 10 warmups then 100 complete in-process reconstructions. Times are p50/p95/p99/max in ms. Allocation is total caller-thread bytes over 100, CPU process milliseconds and heap maximum sampled usage. The SQL figure is whole fixture schema size. Cold wall includes request production, starting and stopping a packaged process and SQL readback. Projection lag is from first persistence, repeated on duplicate. Initial staged time includes setup. These clocks do not isolate network delay.

### Matched control

```text
HISTORY gc=76
HISTORY wall_ms=12383.71 cpu_ms=25437.50 allocated=11450846360 heap=214547584 ms=122.8259/164.8939/180.2393/182.8951
HISTORY cold_ms=8321.4266 bytes=5738775 {projection_ms=622.703000, staged_to_result_ms=10266.105000}
HISTORY cold_ms=3764.1162 bytes=5738775 {projection_ms=622.703000, staged_to_result_ms=10266.105000}
HISTORY cold_ms=6577.9226 bytes=5743915 {projection_ms=505.463000, staged_to_result_ms=1961.871000}
HISTORY cold_ms=4074.2671 bytes=475 {projection_ms=219.231000, staged_to_result_ms=74.982000}
HISTORY schema bytes=8175616
```

### Enabled

```text
HISTORY gc=84
HISTORY wall_ms=14027.85 cpu_ms=29296.88 allocated=12221753696 heap=183753952 ms=135.2536/196.4069/213.7291/214.8391
HISTORY cold_ms=8553.981 bytes=6258171 {projection_ms=610.625000, staged_to_result_ms=10757.898000}
HISTORY cold_ms=3407.3651 bytes=6258171 {projection_ms=610.625000, staged_to_result_ms=10757.898000}
HISTORY cold_ms=6264.3889 bytes=6264453 {projection_ms=580.062000, staged_to_result_ms=2033.977000}
HISTORY cold_ms=3788.3264 bytes=475 {projection_ms=227.855000, staged_to_result_ms=74.036000}
HISTORY schema bytes=8699904
```

Throughput 8.08 versus 7.13 full jobs/s. Incremental allocation 7,709,073 bytes per job. Initial payload +519,396 bytes including the field wrapper, schema +524,288 bytes. The selected request stayed below its configured bounds and the 8,000,000-byte outer cap. Heap differences across runs include GC timing. Committed payload SHA-256 in send order follows.

```text
0 92f3eb31b7b0fb0df538675dd3321740a00eb39bea1e92efd04de486d0fbce6b
1 92f3eb31b7b0fb0df538675dd3321740a00eb39bea1e92efd04de486d0fbce6b
2 850a4d333b611ae8a0e5a8ef376ce211fba02796dd6209a23c2d37c2c1ebf7f6
3 19799ebf4acf6028218c9190ba9cbbe2af2d4a387e98f42759cc18480efcb1f2
```

Local StudyProbe uses 20 warm groups and 100 timed groups with amortized nanoseconds per operation, p50/p95/p99/max, thread allocation per operation and throughput. Incremental is one already-warm update. Replay is a fresh filter over 256 bars. Endpoint equality was asserted. The 48-step cohort uses independent filter state and synthetic streams. It is not 48 packaged contracts. Correction is recalculation of the extension on the changed reconstructed population. It excludes upstream repricing and transport.

```text
correction intervals=45
incremental ns=7658.00/16928.00/18576.00/18592.00 bytes=8744 perSecond=107619.92
replay256 ns=1553100.00/3335200.00/7415500.00/8191800.00 bytes=2130808 perSecond=502.36
48steps ns=478100.00/582500.00/713350.00/719650.00 bytes=414738 perSecond=2335.47
distribution300 ns=27657.50/55175.00/66685.00/152197.50 bytes=7792 perSecond=34738.84
relationships300 ns=332575.00/586500.00/643250.00/644900.00 bytes=150474 perSecond=3036.09
econometrics300 ns=150833.33/332000.00/342866.67/1686533.33 bytes=221906 perSecond=4621.25
overlap300 ns=12345.00/25577.50/31100.00/34172.50 bytes=88 perSecond=66080.42
profile5 ns=134490.00/164540.00/193935.00/384065.00 bytes=73809 perSecond=7932.37
correction ns=21531000.00/30466300.00/38342500.00/41290800.00 bytes=8371093 perSecond=47.45
example 19/18 0.0729616664 0.0709893638 26.6715740915
full precision versus printed 26.66 at 0.005 tolerance = false
index50 ns=377100.00/462160.00/543160.00/1192750.00 bytes=159576 perSecond=2896.45
strip12 ns=56908.00/100558.00/105958.00/156317.00 bytes=48600 perSecond=17005.24
vix24 ns=81724.00/111076.00/198914.00/200320.00 bytes=100224 perSecond=12953.88
optionBase ns=40054.00/64070.00/100774.00/209448.00 bytes=27864 perSecond=23225.46
futureDaily ns=25072.00/60864.00/73304.00/208448.00 bytes=26456 perSecond=26894.26
study ns=9313400.00/16220000.00/17411300.00/18462600.00 bytes=6654407 perSecond=102.51
```

### Trials and limits

The first asynchronous fixture had only sparse minute option updates versus one fast future. Added the second available futures lane, preserving the three-second gap rejection. A 45-session all-frame stress case exceeded the 1.8 MB extension budget. Retained this case as a rejection and tested the same 45 sessions for daily estimation alone. Focused rerun 28/28 before clean verification. The extended Python checks hit two local variable shadowing errors during development. The full expanded run passed after correcting variable names with unchanged tolerances. No sustained capacity, multi-instance history qualification or broker performance is inferred.
