# Independent validation on 29 December 2026

The verified starting point was 9db24fa3dfbe5af57863d04606e3caeb7fc18302 with implementation d931a1c2a5308bdc71239018b16df5a116db3395. QFAE-07 had 425 build inputs b5341cdbb0c7996d7817859b413c57697d8ae8f8587879e8f251c749d8ea4e3b. The new implementation 403ca1a066b2cfa977753b41000d6053336e21e8 matched the tested ledger below. All 849 packaged entries matched the extracted classes and target/classes. JAR SHA-256 2d1b510c84e9227742ea3854b38e4e25eb13f282492fd50cea8027bc4cd20f84. Both five-service custody checks and the Git source checks are read-only outside QFAE.

## Before editing, compiled against the QFAE-07 package


```text
1 0.001 NO_BASELINE UNKNOWN
2 0.001414213562373095 EXPANSION UNKNOWN
3 0.0017320508075688774 EXPANSION EXTREME
4 0.002 EXPANSION EXTREME
5 0.0022360679774997894 EXPANSION EXTREME
6 0.0024494897427831783 EXPANSION EXTREME
day2=100 last=2026-12-03T03:50:00Z prior=2026-12-01T03:50:00Z
day2=101 last=2026-12-03T03:50:00Z prior=null
```

## Full clean regression

The existing Service1HistoricalDataIntegrationTest live dependency is the sole skip. The focused development trial initially expected a changed cut at index 5. The original day-two correction occurs at minute 5, index 9. Expanded the fixture to 11 cuts, verified unchanged index 5 and changed index 9 and ran clean verify. No prior test removed.


```text
build 431 9d3da55738bc50fae3cdacc28c9a56c1276358991b1504bd5f3104c4c5e14e42
suites 103 tests 358 Counter({'passed': 357, 'skipped': 1})
unchanged 351
passed com.qfae.ingestion.shadow.ExposureTest.fixedForwardHedgesAndExplicitPositions
passed com.qfae.ingestion.shadow.ExposureTest.plantedRootsAndFlatZero
passed com.qfae.ingestion.shadow.ExposureTest.qualifiedRevisionsAndCoverage
passed com.qfae.ingestion.shadow.ExposureTest.scaledPartialsBoundaryAndSurfaceDomain
passed com.qfae.ingestion.shadow.HorizonTest.dailyMissingFailureAndRestoredRevision
passed com.qfae.ingestion.shadow.HorizonTest.growingIntegratedPrefixIsNotExpansion
passed com.qfae.ingestion.shadow.HorizonTest.onlyAdjacentCalendarSessionsAndMatchingTerms
```

## Price differentiation, profiles and actual committed results

mpmath 55 decimal digits. Each row gives check, population, maximum absolute error and maximum relative error for magnitudes above 1e-9. Baseline comparison tolerance is 3e-10 times (1+absolute reference), with individual thresholds in greeks.py. The initial new elasticity check exceeded that threshold on four extreme tails. A price of approximately .000032 INR exposes relative error from division of small CDF differences. The explicit tail ratio budget is 2e-9 for both d magnitudes above four, plus a separate 5e-16 internal ratio identity check. No previous tolerance changed. Taylor and portfolio checks allow for cancellation in price differences. The two independent roots are within 1.43e-12 of ratios 0.90203123886 and 1.10878637025. Tangency is separately planted with three strikes.


```text
price 52 5.00474e-11 1.26065e-09
delta 52 2.31281e-16 3.4423e-10
ratio identity 52 5.72214e-12 2.18464e-16
elasticity 52 3.12061e-07 1.34374e-09
gamma 52 1.11435e-16 1.64766e-14
vega 52 1.65957e-12 1.63182e-14
theta 52 1.61491e-09 7.27964e-12
rho 52 2.47843e-11 9.45553e-10
vanna 52 5.05687e-16 1.53402e-14
volga 52 2.52614e-11 1.41819e-14
charm 52 1.77018e-14 1.19407e-13
speed 52 7.68611e-21 1.86383e-15
color 52 1.08758e-09 2.90413e-11
zomma 52 7.89122e-16 5.14422e-12
ultima 52 2.55939e-10 1.12662e-14
veta 52 5.15455e-09 1.42217e-14
Taylor 52 3.98856e-11 2.07231e-11
residual 52 4.52698e-11 7.89819e-08
observed 52 2.32831e-11 2.32831e-10
root 2 1.42768e-12 1.2876e-12
root residual 2 1.0852e-15 0
transport 5 6.34712e-15 3.21619e-14
smile price 5 6.76927e-12 1.6268e-14
units 616 0 0
hedge notional 616 3.47255e-07 6.34897e-16
reprice 616 6.55123e-07 1.42673e-12
hedge delta 616 4.34669e-10 2.17883e-13
residual hedge 616 2.776e-13 7.74389e-14
signed gamma 22 1.19672e-13 7.61023e-16
centroid 22 5.1499e-12 2.05848e-16
hhi 22 3.92951e-17 2.74593e-16
gamma velocity 16 7.31753e-15 1.1864e-13
gamma decomposition 16 4.388e-13 1.18666e-13
gamma acceleration 12 1.67367e-16 8.4251e-13
total 4192
```

Reran the independent QFAE-07 oracle, now checking version-specific warm-up. Planted surface calibration and errors follow.


```text
surfaces=100/100 raw=300/300 us=2294.50/4189.80/5402.10/5943.00 perSecond=419.26 allocated=2046749 cpu_ms=703.13 heap=104817272 gc=1
rejections 26 alternating-noise paths 51 sum RV kernel 0.008384970774542066 0.0019676788410200796
held out raw max w error 2.688821387764051e-15 identified joint parameter max 1.5543122344752192e-15
35 296 5.32907e-15 2.58408e-12
36 128 4.33681e-19 3.79455e-16
37 256 4.33681e-19 3.7079e-16
38 256 4.33681e-19 3.00725e-13
39 128 4.33681e-19 2.14385e-15
40 127 9.09495e-13 1.92436e-15
41 40 1.03365e-16 2.58408e-12
42 2580 0 0
43 5004 0 0
44 144 6.93889e-18 8.63032e-13
45 40 0 0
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

## Timed local experiments

GreekProbe used batched 20 warm and 100 timed trials with 10,000 partial calculations, one multi-expiry exposure report or 25 three-leg profiles per batch. Times are per operation p50, p95, p99 and maximum batch means. Two active processors, 450 MiB maximum JVM heap.


```text
partials ns=107.50/222.30/243.04/257.79 bytes=488 perSecond=7835694.88
multi ns=16114100.00/22026700.00/23646600.00/25441900.00 bytes=33756886 perSecond=60.07
profile ns=31884.00/51956.00/57424.00/61192.00 bytes=110200 perSecond=27611.07
```

## Packaged history, same approved synthetic population

100 local reconstructions after 10 warm-ups, two active processors and 550 MiB harness heap. Wall, process CPU and allocated bytes cover all 100. Heap is peak sampled used. Each separate mode used its own disposable KRaft broker, V28 schema, seven retained checkpoints and four cold application launches. Per launch times include startup and private Kafka and SQL processing. Duplicate receipt preserves original SQL timestamps. The read-committed reader compared Kafka bytes against SQL and verified three unique result digests, exact duplicate replay and historical reads before, between and after revisions.

Without optional exposure

```text
HISTORY gc=46
HISTORY wall_ms=4702.10 cpu_ms=9765.63 allocated=7234981000 heap=196811656 ms=43.8046/66.6901/97.4633/117.0357
HISTORY cold_ms=5215.3938 bytes=4601928 {projection_ms=422.392000, staged_to_result_ms=6464.224000}
HISTORY cold_ms=2511.2802 bytes=4601928 {projection_ms=422.392000, staged_to_result_ms=6464.224000}
HISTORY cold_ms=3529.3186 bytes=4607061 {projection_ms=387.761000, staged_to_result_ms=1005.807000}
HISTORY cold_ms=2356.9916 bytes=475 {projection_ms=216.827000, staged_to_result_ms=59.705000}
HISTORY schema bytes=6184960
```

With optional exposure

```text
HISTORY gc=68
HISTORY wall_ms=7965.27 cpu_ms=16312.50 allocated=10647262632 heap=210647968 ms=75.2876/106.9246/128.1840/136.1466
HISTORY cold_ms=5731.6163 bytes=5642942 {projection_ms=620.291000, staged_to_result_ms=6955.957000}
HISTORY cold_ms=2567.5669 bytes=5642942 {projection_ms=620.291000, staged_to_result_ms=6955.957000}
HISTORY cold_ms=4139.5119 bytes=5648083 {projection_ms=431.232000, staged_to_result_ms=1432.867000}
HISTORY cold_ms=2126.2949 bytes=475 {projection_ms=179.662000, staged_to_result_ms=37.482000}
HISTORY schema bytes=8052736
```

At 11 complete 28-option cuts over two maturities, local job throughput fell from 21.27/s to 12.55/s. Mean allocation increased from 72.35 to 106.47 MB and the first private result grew from 4,601,928 to 5,642,942 bytes. Both original and corrected reconstructions excluding the added block were equal across modes. Long profiles had no detected root. All eleven opposite-side scenarios resolved crossings. All eleven full-grid SSVI portfolios had incomplete support. Supported single-node transports were verified separately. No unsupported wing was extrapolated. This substantial incremental cost belongs on bounded requests. The preceding QFAE-07 trial was 73.34 MB per job and 4,587,687 bytes. No sustained capacity or autonomous live inference is claimed.
