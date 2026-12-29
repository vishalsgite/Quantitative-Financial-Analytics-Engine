# Reproduction results, 2026-12-29

QFAE-05 implementation 36ccaa71209af94713c79f1f055af3226f6c8dc0, evidence 3e6a72dee220a7cd4c0e97349a4de4b78856604a. Initial main, tracking and remote identical with clean checkout. Previous 415 LF inputs 8cd21cac94c2040aae8c2fde5140f00818f70c0d528136aa42da2327439a5cb3. Implementation 825b8d9b4b8adf1f65279fd1ea8243df5b928267. Rechecked Git blobs and extracted classes against the clean tested JAR, SHA-256 3e40dc83de28a8528e067a6d5fa2380877dcbd5a936ac117fa0a6ca27422e88a. Evidence-only follow-up. No change to the five sibling service checkouts.

## Clean verification and independent controls



```text
build 420 d7fcbeeabc4a3c816cb8c5b3c1fa5059f0ac3b01367bfbab3d41feddf9bd60c4
suites 100 tests 342 Counter({'passed': 341, 'skipped': 1})
unchanged 334
passed com.qfae.ingestion.shadow.ContinuityTest.independentProofLossAndRecovery
passed com.qfae.ingestion.shadow.ContinuityTest.logicalAndDirectDependencyRevisions
passed com.qfae.ingestion.shadow.MicroTest.admittedKiteWithIndependentFieldGatesAndNoTransactionPromotion
passed com.qfae.ingestion.shadow.MicroTest.calibratedLiquidityAndCorrectionAreImmutable
passed com.qfae.ingestion.shadow.MicroTest.noFixtureAuthorityLeakage
passed com.qfae.ingestion.shadow.MicroTest.randomizedRankShiftOracleAndEarlierPrefixes
passed com.qfae.ingestion.shadow.MicroTest.sidesReplacementPrefixesAndQuality
passed com.qfae.ingestion.shadow.MicroTest.unclassifiedTickAndCensoredOutcomes
```

The QFAE-05 ledger includes the live-dependent historical integration skip. The existing Windows Kafka state-directory permission messages still occurred. No storage guarantees inferred. Retained 25-second automatic and 58-second explicit policy distinction with no altered deadline. Clean verification routing witness



```text
SHADOW_LOAD events=2000 planned_hz=1000 submitted_hz=999.3 committed_shard_rate=1101.1 source_mean_bytes=841 journal_mean_bytes=1648 fanout=2 unexpected=0 outside_history=1792 p50_ms=1284.37 p95_ms=1664.32 p99_ms=1718.33 p99_9_ms=1754.82 max_ms=1759.89 cpu_ms=10329
```

Reproduce on the corrected build, then the QFAE-05 negative authority probe



```text
denied CANDLE_AUTHORITY_MISSING 78865bf2-f3c7-8ba6-be7b-5bcbc19ab5e8 698624f8-3f80-8dca-897c-bfbefb55a00b
volumes 10 15 revisions c5971910-6af9-815d-9166-ed45f01ed11d f10d41a4-225d-89d1-b7e3-f8b6e89a24f3
OI Move[classification=LONG_BUILDUP_PROXY, baseline=fcb76838-eb3b-830b-830f-2e769d601250, points=1, percent=0.9900990099009901, logReturn=0.00985229644301163, ticks=2E+1, rawChange=10, unitsChange=10, oiPercent=10.0, seconds=60.0, unitsPerSecond=0.16666666666666666, ivChange=null] volume=null
Dhan 480/480 withheld, bare exports 60/60 withheld, backdated replay rejected
```

Independent flow.py, 5946 comparisons. Columns give backlog ID, count, maximum absolute and relative error. Includes original and corrected committed values. Decimal 55 precision, same cutoff as [runbook](run.md). QFAE-04 historical and price and QFAE-05 positioning oracles also ran against this packaged population.



```text
069 288 0 0
070 3936 6.89813e-13 8.25812e-16
071 192 0 0
072 192 0 0
073 24 0 0
074 96 0 0
075 12 3.33333e-18 1.25e-16
076 204 2.3588e-32 1.775e-34
077 396 0 0
078 24 9.79973e-19 4.38209e-17
079 12 7.42208e-24 3.62306e-17
080 96 0 0
081 204 0 0
082 270 6.852e-15 1.0473e-16
```

## Matched display kernel

Separate JVMs, ActiveProcessorCount 2, Xmx480m. BookProbe compares the old change formula to 2,450 explicit indicator outcomes before timing. 60 frames per mode, 1,200 warmup and 2,000 measured calculations each, full band projections. Partial has 31 of 200. One-side changes bid quantity with a fixed ask. Mixed cycles capacities. Rapid shifts price by three. Repeat reuses the same object. The varied run uses seeded unequal quantities at each rank. Rows give mode, calculations/s, p50/p95/p99/max microseconds, thread bytes/op, process CPU ms, end heap bytes and GC count.

The initial separated measurements, baseline first then candidate after Maven and KRaft, gave opposite throughput ordering from the subsequent matched consecutive run. Both are retained. Allocation is much more stable than timing.


```text
OFI=2450
5 32022 23.50/56.70/99.10/2101.20 133258 156.25 98529456 2
20 14754 54.90/106.90/174.40/2333.30 377405 265.63 59291776 5
200 5306 166.50/315.50/592.50/1665.60 1259463 656.25 62184640 16
partial 10160 85.90/164.70/254.60/1348.70 659626 281.25 131747704 8
oneSide 6054 151.70/201.40/456.20/1649.50 1186319 390.63 32825680 15
mixed 12653 45.20/168.00/257.70/1152.20 589217 156.25 34705928 8
rapid 5889 153.40/216.80/439.30/1781.80 1239017 343.75 105242816 16
repeat 6034 152.50/193.90/400.20/1899.80 1259282 359.38 85385248 16
OFI=2450
5 24140 36.70/61.10/100.70/2409.70 104850 187.50 7299408 2
20 11542 101.80/121.50/164.40/2345.30 270034 343.75 91653960 3
200 3820 271.50/388.90/531.00/3006.90 808249 1062.50 80199408 10
partial 7289 152.90/181.70/273.20/1288.30 450976 578.13 109830944 6
oneSide 3033 366.10/465.40/643.20/2773.30 1080225 890.63 142060168 13
mixed 9691 59.20/296.70/390.70/1691.90 393627 203.13 147108600 5
rapid 5026 131.60/304.90/415.00/2493.30 787433 390.63 27900624 11
repeat 3842 280.70/368.30/481.10/2598.70 807698 546.88 129985920 10
```

Consecutive QFAE-05


```text
OFI=2450
5 17014 60.80/95.20/135.80/2365.00 133258 218.75 99571016 2
20 6521 151.40/190.60/293.30/2941.50 377448 625.00 60335808 5
200 2919 258.10/520.90/761.40/2793.00 1259725 1343.75 81110384 16
partial 5720 213.20/268.20/362.30/1562.60 659679 625.00 150674192 8
oneSide 3102 282.20/527.80/733.80/2844.80 1186319 812.50 49718256 15
mixed 5487 125.10/492.00/714.80/1633.80 589217 390.63 52648328 8
rapid 2695 378.40/600.30/822.40/2744.50 1239017 734.38 124232584 16
repeat 2655 432.60/581.30/781.20/3171.60 1259282 718.75 102410632 16
OFI=2450
mixedSizes5 21804 40.50/75.40/119.70/2559.80 109022 203.13 21979296 2
mixedSizes20 10850 68.50/137.80/200.40/2653.70 315382 406.25 95993536 4
mixedSizes200 2819 387.90/503.70/766.10/2581.60 1137272 1375.00 16179536 15
```

Consecutive QFAE-06


```text
OFI=2450
5 24732 25.30/74.30/112.50/1939.40 104850 203.13 6234816 2
20 10916 93.60/131.60/178.30/3131.80 270047 390.63 90747008 3
200 4091 183.20/373.00/534.90/3900.40 808306 968.75 82164976 10
partial 7633 149.20/174.80/273.30/1438.50 450984 531.25 112845808 6
oneSide 3262 288.60/518.40/678.50/2605.60 1080210 781.25 148166864 13
mixed 8347 87.40/334.30/405.40/1568.50 393627 234.38 153180752 5
rapid 4496 218.80/332.30/438.60/2852.30 787433 468.75 34979024 10
repeat 4355 219.10/360.90/481.20/2675.00 807698 468.75 139092864 10
OFI=2450
mixedSizes5 21620 48.30/71.60/122.50/2323.80 106445 203.13 13593680 2
mixedSizes20 11629 60.40/128.30/174.80/2378.50 301872 390.63 44467944 4
mixedSizes200 2726 394.80/496.10/680.70/2991.70 1083323 1421.88 97893192 14
```

Native 200 fell by 35.8% in allocation and varied 200 by 4.7%. Visible prefixes no longer copy into arrays, squared sizes use direct multiplication, band bounds are computed once per side, rank discounts share a division when equal, and completed fills stop multiplying by zero. Distinct sizes still pay for independent DECIMAL128 division. Timing is local, sensitive to compilation and GC. These runs do not qualify sustained deployment.

## Private application

Original fixture, repeated command, corrected capture and withdrawal in four cold packaged JVMs. Isolated KRaft, PostgreSQL with dedicated schema, read_committed bytes compared to V28 projection. The first request resumes seven saved checkpoints. Three unique results retain addressable as-known versions and the retry is byte-identical. A separate consumer checks output after reassignments. Original has 300 candles, 54 native two-sided snapshots over six instruments, 48 synthetic prints and 135 aligned pair rows. State size is reported for three immutable revisions, including original capture and checkpoints. Market depth ranks are never counted as packets.

The first timings measure 100 in-process rebuilds after ten warmups. ms gives p50/p95/p99/max. Heap is sampled, allocation from caller thread, CPU from process. Cold times include JVM and broker group startup. Projection and staging deltas are SQL clock differences. Worker timings in microseconds separate computation plus SQL staging, Kafka commit and SQL projection. First staging includes deliberate checkpoint interruption.



```text
HISTORY gc=22
HISTORY wall_ms=4040.22 cpu_ms=8359.38 allocated=3543145280 heap=195192512 ms=39.2000/75.7811/86.5981/94.4844
HISTORY cold_ms=6201.194699 bytes=1148655 {projection_ms=295.798000, staged_to_result_ms=8388.563000}
HISTORY cold_ms=3451.2498 bytes=1148655 {projection_ms=295.798000, staged_to_result_ms=8388.563000}
HISTORY cold_ms=4374.5363 bytes=1150892 {projection_ms=282.236000, staged_to_result_ms=786.939000}
HISTORY cold_ms=3223.5751 bytes=475 {projection_ms=207.481000, staged_to_result_ms=49.163000}
HISTORY bytes=1941504
worker 0 computedAndStoredUs=1537309 kafkaCommitUs=235007 bytes=1148655 sqlProjectionUs=19001
worker 1 duplicate
worker 2 computedAndStoredUs=1546076 kafkaCommitUs=207275 bytes=1150892 sqlProjectionUs=16604
worker 3 computedAndStoredUs=640158 kafkaCommitUs=160318 bytes=475 sqlProjectionUs=7423
```

Additional counter run with the same packaged JAR. Run checks/counters.py with an empty scratch folder, compile its generated CounterRehearsal with the same classpath and execute with output directory, JAR and test JDBC URL. Then run counters.py with that output directory and check. Only the input population changes. The stable slot and distinct 10 and 15 interval revisions read back from the two SQL projections and compared to Kafka are



```text
e6953d73-788b-8965-b042-1ea2aa9edd74 c5971910-6af9-815d-9166-ed45f01ed11d f10d41a4-225d-89d1-b7e3-f8b6e89a24f3
```
