# QFAE-09 reproducible verification

29 December 2026, local isolated tests. Started with main and remote at fe0e2ff7527825e27e4581708be17939b4ec7800, QFAE-08 implementation 403ca1a066b2cfa977753b41000d6053336e21e8. Its 431 inputs hashed to 9d3da55738bc50fae3cdacc28c9a56c1276358991b1504bd5f3104c4c5e14e42. The QFAE-09 implementation commit 2615140fbc492c7aa3d975458283e508a4afd1fc matches the final clean ledger below. Hash each LF-normalized file under src, .mvn and pom.xml using SHA-256. Sort by relative slash path. Hash the UTF-8 ledger of hex, two blanks, path and LF. All 907 packaged class and resource entries matched both the extracted candidate and target/classes. Tested Spring Boot JAR SHA-256 f7048a4cf45f9511de8735a7bf96ace2c6aa12cdbf7b507193287da1d6731b4a.

The verified sibling revisions stayed clean and unchanged.

| Read-only repository | HEAD |
|---|---|
| Market-Broker-Data-Cluster | 938fa0aad44da4fac7c3e92a353e0bb0a0c5a383 |
| broker-session-service | a1627817bb70687baaa6c0c75440fd03292a1cab |
| global-market-intelligence-engine | ef9d56e7c8077eb0b8c906c9539cf8ec5ccd2365 |
| nifty50-sentinel | 525390de12d909c1f88e024b095fd174f7618986 |
| feature-engineering | 9a1c90cee241f92a82e0e03fce9583ee37050ecd |

## Verification scope

The first positive derivative fixture supplied a 24,850 strike to a 25,000 master. CONTRACT_MISMATCH correctly withheld it. Retained the negative case and supplied consistent terms in the positive control. The first clean run had 367 passes and one skip. Additional tests then showed that a prior implied divisor could score the very same earlier print in a later frame within the skew limit, returning a spurious signed 67.26445453189267 points. It could also survive a changed share count within an unchanged edition. The final code requires a genuinely later validation print and exact member terms. It also selects eligible corrected publications at the same economic time and prevents withdrawal from reviving the original print. A second complete clean verification and both packaged rehearsals ran on the fixed source.

The sole skip remains Service1HistoricalDataIntegrationTest. Every QFAE-08 occurrence matched by identity and effective outcome. The regular ledger retains the earlier 351. QFAE-07-F01 and F02 are covered by HorizonTest including warm-up, resets and exact predecessors. The prior volatility and Greek oracle reports were identical to QFAE-08, including 4,192 price, partial, exposure, hedge and migration checks. Maximum gamma root coordinate error 1.428e-12. Maximum selected Taylor residual error 4.527e-11. The recovered fit sample is separate from the finite exposure scenario domain.


```text
build 437 63029af540eea31d58df2a7836a54366e93088527c95b38dd7c0846c2d41d2ec
suites 104 tests 370 Counter({'passed': 369, 'skipped': 1})
unchanged 358
passed com.qfae.ingestion.shadow.ExchangeTest.clearingAndExceptionalBranches
passed com.qfae.ingestion.shadow.ExchangeTest.datedActionContinuityAndDecomposition
passed com.qfae.ingestion.shadow.ExchangeTest.derivativeBaseAndContractAdjustment
passed com.qfae.ingestion.shadow.ExchangeTest.divisorValidationMustBeOutOfSample
passed com.qfae.ingestion.shadow.ExchangeTest.fullPrivatePathAndCorrection
passed com.qfae.ingestion.shadow.ExchangeTest.impliedDivisorRequiresUnchangedTermsAndANewPrint
passed com.qfae.ingestion.shadow.ExchangeTest.onlyExplicitImmediateTickCanCarryVariance
passed com.qfae.ingestion.shadow.ExchangeTest.openingAuctionClosingFallbackAndNoLastTickSubstitution
passed com.qfae.ingestion.shadow.ExchangeTest.publicationCorrectionIsIndependentAndCausal
passed com.qfae.ingestion.shadow.ExchangeTest.ruleTimesWithdrawalAmbiguityAndEvidence
passed com.qfae.ingestion.shadow.ExchangeTest.vixClockEligibilityAndRoll
passed com.qfae.ingestion.shadow.ExchangeTest.whitePaperWorkedExampleAndSpline
surfaces=100/100 raw=300/300 us=2049.30/4245.30/5158.40/6646.60 perSecond=423.62 allocated=2038548 cpu_ms=625.00 heap=103708952 gc=1
```


## Independent readback

The Python reader uses 55-digit mpmath, source membership and turnover, a dense first-derivative spline system with Hermite evaluation, independently assigned strike half-intervals, normal CDF call values and direct integrated-variance interpolation. It checks each value against 2e-12 times max(1, |reference|) unless stated in checks/exchange.py. Strike terms use 1e-17. The numbers below give count and maximum absolute error, including repeat observations on different revisions. Numerical tolerance is separate from venue-comparison tolerance.

Each full revision has four frames, 180 constituent rows including the BSE comparison, two pairs of 12-strike strips, 12 derivative references and 11 exposure cuts. Eight of 16 scored synthetic comparisons are within the preselected .01 unit tolerance. Eight deliberately differ. Two final index publications are absent and excluded. The synthetic target 18 points is separate from QFAE-07 context 14 at the first cut. The paired spot and futures pricing inputs are separately qualified fixtures. No fitted target sets an index price.

The first two rows below give the original index and reconstructed VIX. The next two are the correction. The first cut remains identical. In the first synthetic option reference, last 175, historical close 185, independent BSM 271.240404 and fixed-forward 274.669959 coexist with the close-calibrated reprice of 185. Stock final fixture reference 111.50 gives a 100-strike call exercise equivalent of 747.50 per synthetic lot of 65. Delivery is labelled conditional.


```text
NSE 2026-12-01T03:46:00Z 23937.25 15.399276934179
NSE 2026-12-01T03:47:00Z 23939.775 15.411208121933
NSE 2026-12-01T03:46:00Z 23937.25 15.399276934179
NSE 2026-12-01T03:47:00Z 23942.3 15.423130079836
paper strips 26.671574091474 within 0.005 point False
example at displayed precision 26.663535574784
published intermediates 26.663603469899
capital 42 6.84228e-49
level 42 3.34096e-52
member 462 2.13821e-50
weight 462 4.73351e-35
sector 134 4.73351e-35
concentration 84 8.37274e-35
effective 42 6.47432e-33
signed 32 1.58315e-12
bps 32 1.94336e-10
premium 125 5.0e-14
interpolated 19 2.76442e-14
strikeTerm 125 8.27285e-20
variance 10 2.38459e-17
points 5 2.80243e-15
context 4 2.00243e-15
session 8 0.0
carry 8 1.82e-12
discrete 8 6.65759e-13
bsm 4 1.21056e-12
black76 4 2.15017e-12
reference 24 3.34096e-52
impliedNet 4 8.03816e-15
fairResidual 4 2.064e-12
indexMovement 2 0.0
indexResidual 2 0.0
lotPayoff 8 0.0
mtm 8 1.46167e-52
mae 24 1.58315e-12
rmse 24 1.58315e-12
within 24 0.0
economic 17 0.0
continuity 17 4.97453e-31
adjustment 17 1.04405e-53
illiquid 2 8.06015e-14
printedSum 2 0.0
total 1831
```


### Published example comparison

The [NSE paper, pp 5, 13 to 16](https://archives.nseindia.com/content/indices/white_paper_IndiaVIX.pdf#page=5) illustrates a hypothetical market. With its printed monthly variances, the 30-day result is 26.663603469899. The paper displays 26.66. Using the printed near pairs and second-month mids produces three interior put repairs and rejects the outer 5700 near call. Full-precision contribution sums are .0009156942524722 and .0036024162991944. The first automated 0.005-point comparison failed. Full precision gives 26.671574091474, outside the original 0.005 absolute tolerance. Both the production sum and independent Python calculation reproduce that difference. The final probe continues to report the failed comparison separately.

Rounding each contribution to six decimal places before summing gives the printed .000916 and .003600. Using the displayed five-decimal year fractions then gives 26.663535574784. Both illustrative paths round to 26.66. This demonstrates a sufficient explanation for the difference. It does not prove the publisher's operational precision. The production rule retains full precision. No assertion of exact operational parity, no adjustment to the input using the target and no wider acceptance threshold.

## Local performance

20 warm and 100 timed batches with two active processors and 450 MiB heap limit. Nanoseconds per calculation at p50, p95, p99 and maximum of batch averages, current-thread allocated bytes per calculation and throughput. Batch sizes were 10000 partials, one 11-cut portfolio, 25 planted profiles, ten baskets, 100 single strips, 50 two-month VIX, 50 each settlement and one whole exchange study. The worker timing includes substantially more work.


```text
partials ns=133.19/187.53/242.29/289.30 bytes=488 perSecond=7097725.75
multi ns=16137400.00/23428800.00/41091600.00/41502000.00 bytes=33759588 perSecond=57.97
profile ns=32928.00/54680.00/64252.00/68088.00 bytes=110152 perSecond=25877.85
example 19/18 0.0729616664 0.0709893638 26.6715740915
full precision versus printed 26.66 at 0.005 tolerance = false
index50 ns=210910.00/332740.00/463860.00/814560.00 bytes=159577 perSecond=4428.70
strip12 ns=25575.00/53070.00/75583.00/104718.00 bytes=48600 perSecond=34723.27
vix24 ns=37882.00/74810.00/152380.00/172886.00 bytes=100126 perSecond=20989.84
optionBase ns=19282.00/42494.00/47732.00/48890.00 bytes=19608 perSecond=43598.78
futureDaily ns=18144.00/35448.00/43366.00/117472.00 bytes=18464 perSecond=45466.41
study ns=8052400.00/11453000.00/11891300.00/12800300.00 bytes=6263642 perSecond=126.62
```


### Matched packaged application

Each mode has its own local KRaft cluster, private topics and disposable PostgreSQL schema. HistoryRehearsal used ten warm and 100 timed local reconstructions including pricing and exposure with two active processors and a 550 MiB harness heap. Total wall and process CPU in milliseconds, total replay thread allocation, peak sampled used heap, GC collections and p50/p95/p99/max milliseconds per job. Four cold launches per mode then processed the initial job after seven checkpoints, duplicate, correction and withdrawal. The stage clock begins before cold recovery and can include setup. Duplicates keep the original projection timestamps. No separate broker-only latency inferred.

**Exposure only**


```text
HISTORY gc=69
HISTORY wall_ms=7077.32 cpu_ms=14437.50 allocated=10646696408 heap=211193864 ms=68.1169/96.6597/108.7054/113.7557
HISTORY cold_ms=5500.9147 bytes=5642942 {projection_ms=534.165000, staged_to_result_ms=6587.667000}
HISTORY cold_ms=2551.2134 bytes=5642942 {projection_ms=534.165000, staged_to_result_ms=6587.667000}
HISTORY cold_ms=3932.7549 bytes=5648083 {projection_ms=561.647000, staged_to_result_ms=1186.562000}
HISTORY cold_ms=2716.0565 bytes=475 {projection_ms=205.739000, staged_to_result_ms=59.085000}
HISTORY schema bytes=8069120
```

**With exchange study**


```text
HISTORY gc=84
HISTORY wall_ms=8247.22 cpu_ms=17109.38 allocated=11367068104 heap=198585968 ms=77.0196/115.8575/169.1516/169.3526
HISTORY cold_ms=6337.3252 bytes=5735454 {projection_ms=690.928000, staged_to_result_ms=7671.923000}
HISTORY cold_ms=2803.1002 bytes=5735454 {projection_ms=690.928000, staged_to_result_ms=7671.923000}
HISTORY cold_ms=4396.3567 bytes=5740598 {projection_ms=558.480000, staged_to_result_ms=1400.232000}
HISTORY cold_ms=2767.8128 bytes=475 {projection_ms=195.601000, staged_to_result_ms=55.179000}
HISTORY schema bytes=8167424
```


Matched throughput fell from 14.13 to 12.13 jobs/s. Per-job allocation rose from 106.47 to 113.67 MB (+6.77%). Initial payload grew by 92,512 bytes (+1.64%). SQL size grew by 98,304 bytes. These bounded calculations ran outside the hot path. The original QFAE-08 isolated exposure run was 12.55/s. Single-machine timing is variable. No sustained or live deadline claim.

A read-committed Kafka observer checked exact SQL payload equality and three distinct result digests. The duplicate was byte-identical. Earlier as-of lookup returned empty, later lookups selected the correct original, replacement and withdrawal. All four exposure-only payloads were byte-identical to published QFAE-08's rehearsal. Removing the optional exchange block leaves equal reconstructions in both initial and corrected jobs. Payload SHA-256 follows in launch order.

Exposure only


```text
0 24ee323451cf1d02d4fc0491eb2c7339574211c618d17779b2517bc86bf70442
1 24ee323451cf1d02d4fc0491eb2c7339574211c618d17779b2517bc86bf70442
2 d1a76fb30157f51eaef50a221fd28ec72bf75e9931293190bc12882a47fda8ee
3 d9503a1cfbdba46fadecd4fe82ae1330d74cebc00b282c5136737a30647edaee
```

With exchange study


```text
0 338de0fb01620372a1b9302000309905cb2fe6f7aa4c88486bf2d8d1ab450529
1 338de0fb01620372a1b9302000309905cb2fe6f7aa4c88486bf2d8d1ab450529
2 4cc962cd0c16ee7ba82bfa9056a3b91a806fdbb42fb886a965abf5c1b118340c
3 f90e7ea11c47d70f1721d6ae45e00dcb379a984e2fb5aba74d6e7b835effd527
```

## Reproduction

Use the [QFAE-06 isolated environment and full clean verification gates](../VYT-E2E-QFAE-06/run.md) and [packaged classpath procedure](../VYT-E2E-QFAE-07/run.md). JDK 21, offline Maven, UTC, two active processors, disposable local PostgreSQL 17 trigger and outbox fixture and separate PostgreSQL 16 with TimescaleDB for the chain harness. Never point this at a shared database or a broker. Use fresh directories. The test classpath in $argsFile starts with a fresh probe directory, target/test-classes and BOOT-INF/classes from the verified JAR plus test dependencies. Use mpmath 1.3 and Python 3.11 or later.

```powershell
$here='docs/verification/VYT-E2E-QFAE-09/checks'
$prior='docs/verification/VYT-E2E-QFAE-08/checks'
$adv='docs/verification/VYT-E2E-QFAE-07/checks'
python -B "$here/regression.py"
java -Xmx550m -XX:ActiveProcessorCount=2 "@$argsFile" com.qfae.ingestion.shadow.HistoryRehearsal $out $jar $isolatedChainJdbc exchange
java -Xmx550m -XX:ActiveProcessorCount=2 "@$argsFile" com.qfae.ingestion.shadow.HistoryRehearsal $matched $jar $isolatedChainJdbc exposure
javac -proc:none "@$argsFile" -d $probeDir "$adv/Horizons.java" "$prior/GreekProbe.java" "$here/ExchangeProbe.java"
java -Xmx450m -XX:ActiveProcessorCount=2 "@$argsFile" com.qfae.ingestion.shadow.GreekProbe $out
java -Xmx450m -XX:ActiveProcessorCount=2 "@$argsFile" com.qfae.ingestion.shadow.AdvancedTest $out
java -Xmx450m -XX:ActiveProcessorCount=2 "@$argsFile" com.qfae.ingestion.shadow.Horizons $out
java -Xmx450m -XX:ActiveProcessorCount=2 "@$argsFile" com.qfae.ingestion.shadow.ExchangeProbe $out $exampleFile
python -B "$adv/volatility.py" $out
python -B "$prior/greeks.py" $out
python -B "$here/exchange.py" $out $matched $previousExposure
```

$previousExposure is the separately generated QFAE-08 exposure-mode output, optional only for the prior-byte comparison. The optional $exampleFile is a local transcription of the [public worked example](https://archives.nseindia.com/content/indices/white_paper_IndiaVIX.pdf#page=5). Use single-space-separated rows without header, in ascending order per month. Fields are zero-based month, strike, call bid, call ask, put bid, put ask. Use the 20 near-month pairs from p 5. For the 18 next-month entries from p 13 repeat each displayed midpoint as the two prices of a zero-width synthetic pair, put a dash in each absent field and retain the two separate ATM values. This checks the published premium sum given the available values. It cannot verify the unseen second-month BBO or publisher precision. Omit the second argument to run synthetic-only checks. Private outputs and copied market tables do not belong in source control.
