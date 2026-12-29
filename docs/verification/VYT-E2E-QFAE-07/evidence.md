# Verified candidate, 29 December 2026

QFAE-06 implementation 825b8d9b4b8adf1f65279fd1ea8243df5b928267, published evidence fb0e58fcf351e1836cedd0a17eaa55b090c09aa5. Clean local and remote main agreed at the transition. Verified 420 LF inputs d7fcbeeabc4a3c816cb8c5b3c1fa5059f0ac3b01367bfbab3d41feddf9bd60c4. The QFAE-07 implementation is d931a1c2a5308bdc71239018b16df5a116db3395. Reconciled all 822 extracted packaged entries with target/classes and the tested JAR, SHA-256 bd5c72b680bb43fbfe4b558d6333b84159d0aff1e2991141659796ea4dbaf4bf. The evidence commit only changes docs. The Git LF check covers src, .mvn and pom.xml.

## Regression

```text
build 425 b5341cdbb0c7996d7817859b413c57697d8ae8f8587879e8f251c749d8ea4e3b
suites 101 tests 351 Counter({'passed': 350, 'skipped': 1})
unchanged 342
passed com.qfae.ingestion.shadow.AdvancedTest.dailyCloseSessionsHaveSeparateOvernightAndPriorOnlySeasonality
passed com.qfae.ingestion.shadow.AdvancedTest.invalidGridsNegativeVarianceAndButterflyFailure
passed com.qfae.ingestion.shadow.AdvancedTest.knownSurfacesAndIndependentDerivatives
passed com.qfae.ingestion.shadow.AdvancedTest.noStaleFitNoFutureInputsAndSourceReplacements
passed com.qfae.ingestion.shadow.AdvancedTest.oneCertifiedExpiryHasLivePositionChangeWithoutInventingOtherExpiries
passed com.qfae.ingestion.shadow.AdvancedTest.pairedSurfaceMovesAndReplay
passed com.qfae.ingestion.shadow.AdvancedTest.signedVariationNoiseAndCausalJumpControls
passed com.qfae.ingestion.shadow.AdvancedTest.termInversionIsNotNegativeForwardVariance
passed com.qfae.ingestion.shadow.AdvancedTest.vixComparisonsRequireThirtyDaysAndCompatibleObservedPath
```

All prior identities and outcomes including Service1HistoricalDataIntegrationTest's existing live restriction are preserved. Clean offline Maven verify took 4 min 40 s. The Windows Kafka state permissions and detached test broker connection messages occurred during testing. They did not fail the suite. No change to automatic 25-second or explicit 58-second deadlines. The following is a routing witness only.

```text
SHADOW_LOAD events=2000 planned_hz=1000 submitted_hz=1000.2 committed_shard_rate=1628.4 source_mean_bytes=841 journal_mean_bytes=1648 fanout=2 unexpected=0 outside_history=802 p50_ms=563.70 p95_ms=1127.95 p99_ms=1200.99 p99_9_ms=1237.02 max_ms=1239.16 cpu_ms=6797
```

RedeliveryTest rechecked QFAE-03-F01. ContinuityTest, Reproduce and the QFAE-06 counter-specific packaged helper rechecked QFAE-04-F01 and QFAE-05-F01. The final three UUIDs on the counter line are the stable logical slot and the two different revisions read back through SQL and committed Kafka. Boundary supplies apparent positive grants on ordinary Dhan and bare research evidence. DailyTurnover verifies the daily return denominator separately from the intraday variant.

```text
denied CANDLE_AUTHORITY_MISSING 78865bf2-f3c7-8ba6-be7b-5bcbc19ab5e8 698624f8-3f80-8dca-897c-bfbefb55a00b
volumes 10 15 revisions c5971910-6af9-815d-9166-ed45f01ed11d f10d41a4-225d-89d1-b7e3-f8b6e89a24f3
OI Move[classification=LONG_BUILDUP_PROXY, baseline=fcb76838-eb3b-830b-830f-2e769d601250, points=1, percent=0.9900990099009901, logReturn=0.00985229644301163, ticks=2E+1, rawChange=10, unitsChange=10, oiPercent=10.0, seconds=60.0, unitsPerSecond=0.16666666666666666, ivChange=null] volume=null
e6953d73-788b-8965-b042-1ea2aa9edd74 c5971910-6af9-815d-9166-ed45f01ed11d f10d41a4-225d-89d1-b7e3-f8b6e89a24f3
Dhan 480/480 withheld, bare exports 60/60 withheld, backdated replay rejected
daily=2.6614831549767457E-11 intraday=1.6518356117816834E-10
```

Re-executed the earlier high-precision historical, pricing and positioning checks on the matched micro workload. The QFAE-06 liquidity check produced exactly the [same 5,946 comparisons and maxima](../VYT-E2E-QFAE-06/evidence.md). All four committed documents matched QFAE-06 byte for byte outside the test harness too.

```text
closeToClose 264 abs 6.6603e-19 rel 3.3757e-13
parkinson 264 abs 3.3567e-18 rel 4.8646e-16
garmanKlass 264 abs 2.9484e-18 rel 4.2364e-16
rogersSatchell 264 abs 2.9541e-18 rel 4.1705e-16
yangZhang 264 abs 3.6246e-18 rel 3.785e-16
realized 132 abs 1.8817e-19 rel 3.1995e-16
overnight 3978 abs 1.3591e-19 rel 4.3883e-16
RECONSTRUCTED 480 480 135
converged 42
RECONSTRUCTED 480 480 135
converged 42
price 84 abs 4.1898e-12 rel 3.991e-14
delta 84 abs 1.6086e-16 rel 3.0074e-16
gamma 84 abs 3.2001e-19 rel 2.9717e-16
theta 84 abs 9.0771e-12 rel 5.3217e-16
vega 84 abs 9.5213e-13 rel 3.8067e-16
rho 84 abs 3.0096e-13 rel 4.2972e-16
vanna 84 abs 2.6006e-16 rel 1.4283e-15
volga 84 abs 1.1003e-12 rel 1.8631e-15
charm 84 abs 2.6812e-15 rel 1.3854e-14
054 165 1.28173e-16 1.94215e-16
055 171 1.10429e-16 2.50216e-16
056 180 1.34356e-16 2.39555e-16
057 255 1.35593e-16 1.92895e-16
058 1105 6.66667e-13 2.04317e-16
059 240 7.19298e-14 4.12492e-15
060 132 4.38335e-12 1.72766e-14
061 22 4.41942e-17 1.22e-13
062 61 1.66667e-16 7.07964e-14
063 80 0 0
064 336 7.05295e-17 1.33208e-16
065 1666 3.34618e-12 5.81108e-14
066 68 3.16202e-12 2.00403e-13
067 22 6.13823e-17 2.71913e-14
```

## Independent validation

The first raw smile trial accepted 285/300. Eleven surfaces exceeded the residual rule and four exhausted the solver. A planted wing check also exposed an error applying the wing bound in normalized coordinates. The correction maps the constraint to financial units and adds an initial shape derived from training-only local curvature and slope. The same randomized population, acceptance tolerances and iteration bounds then passed. No observations were removed. Three expiry grids, fifteen strikes each, 100 deterministic planted surfaces with positive and negative rho and an additional zero-skew control. Interior held-out strike and maturity checks are separate from in-sample residuals. Report parameter recovery only for the identifiable joint synthetic case.

Variation uses 128 deterministic paths including constant, signed outlier and alternating noise controls. The noise totals compare naive and kernel integrated variation on the same non-injected alternating subset. They are a sensitivity check. Statistical efficiency remains untested. Counts, maximum absolute and relative errors follow the [independent verification procedure](run.md). Numbered lines map to the original IDs. Additional lines use parameter, IV curvature, option premium repricing and planted price units respectively.

```text
rejections 26 alternating-noise paths 51 sum RV kernel 0.008384970774542066 0.0019676788410200796
held out raw max w error 2.688821387764051e-15 identified joint parameter max 1.5543122344752192e-15
35 296 5.32907e-15 2.58408e-12
36 128 4.33681e-19 3.79455e-16
37 256 4.33681e-19 3.7079e-16
38 256 4.33681e-19 3.00725e-13
39 128 4.33681e-19 2.14385e-15
40 127 9.09495e-13 1.92436e-15
41 56 1.03365e-16 1.75786e-11
42 2580 0 0
43 5064 0 0
44 144 6.93889e-18 8.63032e-13
45 24 0 0
46 4500 7.55299e-15 7.41008e-13
47 4800 5.62539e-12 9.70658e-10
48 224 4.84569e-16 1.97968e-16
49 321 5.55112e-17 5.37964e-16
50 20 1.97553e-12 1.57485e-11
51 4 1.33604e-15 4.25382e-09
52 8 1.99493e-17 2.61418e-14
84 6 0 0
85 144 2.36356e-17 1.37256e-12
identified 200 1.55431e-15 3.26881e-14
curvature 312 1.48234e-06 5.74174e-07
inversion 252 3.6804e-09 4.08026e-11
price 9000 2.50168e-10 4.49205e-12
```

## Combined private application

Each advanced run used four synthetic sessions, 124 pinned instrument sessions, 620 source bars, 30 separate derivative lanes, 102 snapshots, 16 synthetic prints and 20 contextual observations. The worker validates pricing context and paired premiums and computes compatible historical variation and positioning. A pairwise display comparison is a derived row. Book ranks and generated results are excluded from offered packet counts. The two lower tables show actual cuts and expiries, supported strike counts, raw SVI and joint SSVI status and total variance relative RMSE. The sparse cuts had no compatible complete premium population. Four close-price inversions could not be bracketed and were withheld from IV history. The last near maturity was expired. No fake book, inferred trade count or fitted fill was supplied.

Original

```text
992 bars, 40 chains, 1241 pairs
surfaces 20
context 20
contracts 542
{'CONVERGED': 542, 'BRACKET_MISS': 4}
{'UNQUALIFIED_OR_SPARSE': 17, 'FITTED': 3}
2026-12-02T03:46:00Z 2026-12-04T03:50:00Z 7 FITTED 0.0186618 FITTED 0.000432123
2026-12-02T03:46:00Z 2026-12-25T03:50:00Z 7 FITTED 0.00368996 FITTED 7.44687e-05
2026-12-02T03:47:00Z 2026-12-04T03:50:00Z 7 FITTED 0.00773477 FITTED 0.000542247
2026-12-02T03:47:00Z 2026-12-25T03:50:00Z 7 FITTED 0.000162153 FITTED 8.04645e-05
2026-12-02T03:48:00Z 2026-12-04T03:50:00Z 7 FITTED 2.63488e-05 FITTED 0.000561321
2026-12-02T03:48:00Z 2026-12-25T03:50:00Z 7 FITTED 3.76728e-05 FITTED 9.18262e-05
```

Correction

```text
992 bars, 40 chains, 1241 pairs
surfaces 20
context 20
contracts 542
{'CONVERGED': 542, 'BRACKET_MISS': 4}
{'UNQUALIFIED_OR_SPARSE': 17, 'FITTED': 3}
2026-12-02T03:46:00Z 2026-12-04T03:50:00Z 7 FITTED 0.0186618 FITTED 0.000432123
2026-12-02T03:46:00Z 2026-12-25T03:50:00Z 7 FITTED 0.00368996 FITTED 7.44687e-05
2026-12-02T03:47:00Z 2026-12-04T03:50:00Z 7 FITTED 0.0104051 FITTED 0.000408171
2026-12-02T03:47:00Z 2026-12-25T03:50:00Z 7 FITTED 0.000352264 FITTED 6.33898e-05
2026-12-02T03:48:00Z 2026-12-04T03:50:00Z 7 FITTED 2.63488e-05 FITTED 0.000561321
2026-12-02T03:48:00Z 2026-12-25T03:50:00Z 7 FITTED 0.000271226 FITTED 9.18262e-05
```

The input changes a marked premium population, a liquidity shock and a subsequent spot close. Earlier comparable surface answers remained unchanged. The original and retry bytes matched, the corrected population changed, and the final withdrawal has no reconstruction. The independent verification also compares a three-expiry synthetic 30-day VIX population and six-day matched trailing versus evaluation-only horizons. These ancillary controls use the same reconstruction classes in-process. The two-expiry packaged job intentionally has no supported 30-day VIX divergence.

## Time and resources

The kernel run times the joint and three raw fits including enabled holdouts, with 30 warmups. us gives p50, p95, p99 and max for a complete synthetic surface. Process CPU includes oracle serialization, allocation gives thread bytes per calibration and heap gives end sample bytes. The packaged application's separate measurement below uses the [QFAE-06 definitions](../VYT-E2E-QFAE-06/evidence.md).

```text
surfaces=100/100 raw=300/300 us=1764.40/3179.00/4119.10/4973.70 perSecond=509.28 allocated=2047757 cpu_ms=593.75 heap=99952456 gc=1
```

Private advanced population. In-process starts after ten warmups, 100 rebuilds. 23.62 jobs/s and approximately 14,647 input candles/s during rebuild alone. Worker logs give separate microseconds. Cold times include JVM start, group assignment, Kafka and PostgreSQL. First staging includes deliberate interruption after seven checkpoints. SQL storage covers three logical results in a fresh isolated schema. Output is a single private bounded payload per approved revision. Retain broker and consumer size limits appropriate to these payloads.

```text
HISTORY gc=47
HISTORY wall_ms=4233.01 cpu_ms=8500.00 allocated=7333684128 heap=217644328 ms=40.2023/55.9549/75.4565/77.4848
HISTORY cold_ms=5424.7108 bytes=4587687 {projection_ms=499.058000, staged_to_result_ms=6550.754000}
HISTORY cold_ms=2235.0292 bytes=4587687 {projection_ms=499.058000, staged_to_result_ms=6550.754000}
HISTORY cold_ms=3520.8891 bytes=4592814 {projection_ms=405.734000, staged_to_result_ms=934.367000}
HISTORY cold_ms=2132.7247 bytes=475 {projection_ms=201.455000, staged_to_result_ms=33.603000}
HISTORY bytes=6184960
worker 0 computedAndStoredUs=1639670 kafkaCommitUs=300265 bytes=4587687 sqlProjectionUs=125391
worker 1 duplicate
worker 2 computedAndStoredUs=1474915 kafkaCommitUs=185695 bytes=4592814 sqlProjectionUs=121069
worker 3 computedAndStoredUs=437002 kafkaCommitUs=158176 bytes=475 sqlProjectionUs=7170
```

Matched QFAE-06 workload on final candidate. Identical 300 original candle, 54 snapshot and 48 print population. Same commands, deadlines, counts and denominators. Compare with the original QFAE-06 run directly. Host timing varied substantially. No sustained performance guarantee.

```text
HISTORY gc=21
HISTORY wall_ms=1817.33 cpu_ms=3859.38 allocated=3385316128 heap=196183400 ms=16.3488/30.5214/35.3372/35.6092
HISTORY cold_ms=4176.2337 bytes=1148655 {projection_ms=274.972000, staged_to_result_ms=5501.035000}
HISTORY cold_ms=2152.9814 bytes=1148655 {projection_ms=274.972000, staged_to_result_ms=5501.035000}
HISTORY cold_ms=2607.1257 bytes=1150892 {projection_ms=245.313000, staged_to_result_ms=526.993000}
HISTORY cold_ms=2719.5157 bytes=475 {projection_ms=198.082000, staged_to_result_ms=42.917000}
HISTORY bytes=1941504
worker 0 computedAndStoredUs=849572 kafkaCommitUs=207967 bytes=1148655 sqlProjectionUs=17685
worker 1 duplicate
worker 2 computedAndStoredUs=961762 kafkaCommitUs=174169 bytes=1150892 sqlProjectionUs=14954
worker 3 computedAndStoredUs=500202 kafkaCommitUs=155428 bytes=475 sqlProjectionUs=11537
```

The application run exercises approved captures, V28 retention and transactional output with four fresh processes per population, including restart, duplicate delivery, replacement, and withdrawal. The independent committed reader checked every projected value. Cold startup in these trials does not establish physical recovery or live session capacity. No changes to the service boundaries or five read-only repositories.
