# VYT-E2E-QFAE-08

**PASS for demonstrated private offline sensitivities and scenarios.** The following verdicts describe the tested evidence and finite domains. Market-wide inventory and signed position evidence remain unobserved. Read the [method and assumption register](method.md) and [numerical and operational results](evidence.md).

| ID | Verdict | Calculation and independent control |
|---|---|---|
| QF-017 | PASS | Speed, third coordinate derivative |
| QF-018 | PASS | Color, elapsed calendar time derivative of gamma |
| QF-019 | PASS | Zomma, mixed price and volatility |
| QF-020 | PASS | Ultima, third volatility derivative |
| QF-021 | PASS | Veta, elapsed calendar time derivative of vega |
| QF-022 | PASS | Conditioned elasticity, independent percentage response |
| QF-025 | PASS | Scenario search on declared support, multi-root price differentiation, flat, no-root, partial and tangent controls |
| QF-026 | PASS | Dated rows, exposure distributions, matched velocities, acceleration, gamma drivers, nearest relative root change |
| QF-027 | PASS | Leg-level signed rehedge approximations and exact comparison under specified shocks, conditional displayed quantity comparison |

QF-009 through 016 retain the existing pricing formulas. QF-023 and 024 retain the original diagnostics and gain full vectors and sign scenarios. QF-044 remains partial. No new upstream authority, clearing bus, forecast, order or redistribution. The only live-shaped addition is lightweight higher partials in financial calibration detail. QFAE-12A handles provider and archive authority. Deployment and sustained capacity remain QFAE-13, Service 3 remains QFAE-14 and OPS-09 remains QFAE-15.

## Corrections

* QFAE-07-F01 reproduced on the unchanged QFAE-07 package with checks/Prior.java. At n=1 through 6 the integrated values went from .001 to .00244949. Observation 2 showed EXPANSION, 3 through 6 showed EXTREME. Version 2 retains prefix RV, reports WINDOW_FILL and UNKNOWN and excludes incomplete windows from RV seasonal baselines. Complete equal-spaced windows use the configured minimum number of earlier complete measurements. Short buckets, unsupported spacing and lost predecessor chains interrupt comparison. Daily overnight and intraday components are retained. Session calendars govern daily adjacency. Intraday history restarts at each session.
* QFAE-07-F02 reproduced with the second daily chain removed. Day 3 previously selected 1 December at 03:50 UTC for a Day 2 close of 100 and no baseline for 101. AdvancedVolatility now checks origin.previous against the previous successful leg's logical bucket, records the immutable priorRevision, requires exact session or bucket adjacency and matches spot, exact forward where applicable, premium type, model, contract, source, calendar and generation. All pricing legs are built from one immutable job policy. A failed inversion clears the baseline immediately. An absent leg cannot pass the next adjacency test. Reordered physical duplicates are handled before reconstruction. HorizonTest and the combined cold run exercise resets and replacements.

## Configuration and reproduction

Use an approved, content-pinned, private HistoryBatch capture as in [QFAE-04](../VYT-E2E-QFAE-04/run.md). Keep its market, knowledge and approval clocks and the complete original input. Use the exact example in ExposureTest.job, based on AdvancedTest.combined. The optional exposure block sets version, explicit UUID universe (empty selects effective options), instruments, expiries, scenarios, cuts, topK, cadenceMs, fractional spot trigger, bytes, grid, assumptions and independent depthUnits. The grid uses low/high ratios around one, nodes, iterations, ratio and INR residual tolerances and evaluations per scenario. Limits are checked before publication. Work is capped at 12 million potential leg evaluations. Cuts use earliest-first admission. A skipped count includes cadence and history caps. Never carry forward a skipped profile. Nonadjacent samples cannot establish migration. The worker enforces its own total payload, row, checkpoint and retention bounds.

1. To reproduce the old defects, compile checks/Prior.java against QFAE-07 production plus test classes. Run com.qfae.ingestion.shadow.Prior with those classes. Use no live credentials or networks.
2. Follow [the existing clean verification and isolated KRaft and PostgreSQL setup](../VYT-E2E-QFAE-07/run.md), retaining the same Maven profiles, test gates and heap. Run checks/regression.py from the repository root with Python 3. Use a new disposable instance for each rehearsal. Execute HistoryRehearsal with a fresh directory, packaged JAR, isolated JDBC URL and exposure argument. Repeat with advanced in a second directory for a matched workload. The reader asserts committed bytes against SQL. The case includes replay, duplicate, correction, withdrawal, cold JVM starts and partial prior checkpoints.
3. Compile checks/GreekProbe.java with Java 21 against packaged classes plus target/test-classes and the test dependencies. Run com.qfae.ingestion.shadow.GreekProbe on the exposure directory. Run checks/greeks.py with that directory and Python plus mpmath 1.3. Run AdvancedTest.main there as well, then the QFAE-07 volatility.py oracle. The latter checks the original v1 behavior separately from the v2 warm-up rule. No threshold or outcome in the prior Maven ledger was changed.
4. Compare source using the sorted relative paths under src, .mvn and pom.xml. SHA-256 each LF-normalized file, then hash the UTF-8 ledger of lowercase hex, two blanks, path and LF. Verification-only documentation is outside this population.
