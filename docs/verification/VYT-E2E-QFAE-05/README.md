# VYT-E2E-QFAE-05 combined engineering handoff

**PASS for the verified private offline calculations. PARTIAL for actual provider and historical coverage.** The bounded workflow combines all seven QFAE-04 mathematical items and fourteen QFAE-05 items. For activation, limitations and reproduction see [operation](run.md), [quantitative definitions and sources](method.md) and [the QFAE-04 record](../VYT-E2E-QFAE-04/).

## Acceptance by request section

| # | Verdict | Scope |
|---|---|---|
| 1 | PASS | Continued from published QFAE-04. One configured forecast root, existing India VIX context, BANKNIFTY disabled. No service changes outside QFAE. |
| 2 | PASS | All 14 items implemented and tested under their stated financial contracts. |
| 3 | PASS | Independent conventions and limits distinguished from exchange and broker facts in the register. No participant attribution, exchange objective or forecast. |
| 4 | PASS | Dated units, zero versus absent, separate price/OI clocks, trade age, remapping, counter resets and predecessor rules. Current Dhan restrictions preserved. |
| 5 | PASS | Four quadrants, ticks, points, returns, normalized movement, floors and explicit missing or stale classifications. |
| 6 | PASS | Actual duration and midpoint velocities, acceleration, session, trailing and prior-only cohorts. |
| 7 | PASS | Complete matched pairs, standard and research ratios, fixed-support and moving-window comparison, zero and missing controls. |
| 8 | PASS | Reused exact M29 sweep, full payout profile and ties. Independent direct enumeration. |
| 9 | PASS | Strike and expiry mass, zones, redistribution, HHI, distance and coverage transitions. |
| 10 | PASS | Independently evidenced volume basis, accounting diagnostics and activity. No inversion to transaction populations. |
| 11 | PASS | Aligned spot and actual futures strip, dated terms, sign crossing, spread, convergence, separate roll denominators and expiry removal. |
| 12 | PASS | Earlier-only comparison, SD, median, MAD, rank, zero dispersion and time cohorts. No prediction training. |
| 13 | PASS | Optional live chain movement and complete historical reports through the bounded private Kafka worker, SQL, predecessor checks and committed projection. No extra wide default live message. |
| 14 | PASS | Matched jobs, combined clean regression, independent calculations, negative controls, recovery and observed resource cost. |
| 15 | PASS | Both phases on the same captured population. Restricted references stay withheld. Real multi-provider analytical grants remain BLOCKED upstream. |
| 16 | PASS | Source and evidence separated. All original backlog IDs and approved owners preserved. |

## Independent comparisons

The table gives comparison counts, absolute maxima and relative maxima. Each PASS refers to the measured scope, with point, currency, time, fraction and normalized quantity units defined in the [method](method.md). Exact discrete checks are additional.

| ID | Calculation | Checks | Max absolute | Max relative | Verdict |
|---|---|---:|---:|---:|---|
| QF-054 | Long buildup proxy | 165 | 1.29e-16 | 1.95e-16 | PASS |
| QF-055 | Short buildup proxy | 171 | 1.11e-16 | 2.51e-16 | PASS |
| QF-056 | Long unwinding proxy | 180 | 1.35e-16 | 2.40e-16 | PASS |
| QF-057 | Short covering proxy | 255 | 1.36e-16 | 1.93e-16 | PASS |
| QF-058 | OI changes and velocity | 1105 | 6.67e-13 | 2.05e-16 | PASS |
| QF-059 | Nonuniform acceleration | 240 | 7.20e-14 | 4.13e-15 | PASS |
| QF-060 | Strike distribution and transport | 132 | 4.39e-12 | 1.73e-14 | PASS |
| QF-061 | Expiry redistribution | 22 | 4.42e-17 | 1.22e-13 | PASS |
| QF-062 | PCR dynamics | 61 | 1.67e-16 | 7.08e-14 | PASS |
| QF-063 | Settlement payouts and location | 80 | 0 | 0 | PASS |
| QF-064 | Volume and OI | 336 | 7.06e-17 | 1.34e-16 | PASS |
| QF-065 | Earlier-only abnormality | 1666 | 3.35e-12 | 5.82e-14 | PASS |
| QF-066 | Futures basis | 68 | 3.17e-12 | 2.01e-13 | PASS |
| QF-067 | Rollover | 22 | 6.14e-17 | 2.72e-14 | PASS |

The initial external control read the snapshot at the wrapper level and raised KeyError. Corrected the observer to read response.resolvedSnapshotId and rechecked the complete population. No tolerances, sample counts or deadlines changed.

## Combined acceptance and custody

| Control | QFAE-04 | QFAE-05 |
|---|---|---|
| Git source | bcb11a4dfad11c8ad770fc464fc9de87e8c19419 | 36ccaa71209af94713c79f1f055af3226f6c8dc0 |
| Published parent evidence | c68af29c406651c020a7e821e9f36cc3f72470f0 | 476d20b10d68df831dc4690c67431eaef8b4d1ae |
| Normalized inputs | 411, adde756e90fcc98a08467b40e073d49fa8eec56ef047eb8390326cbbcf33dab6 | 415, 8cd21cac94c2040aae8c2fde5140f00818f70c0d528136aa42da2327439a5cb3 |
| Clean Maven | PASS 97 suites, 321 passed, one existing live skip | PASS 98 suites, 333 passed, same skip. All 322 prior outcomes preserved. |
| QFAE-03-F01 | PASS, six of six at 20 ms on each capacity | PASS, same direct probe and both permanent tests |
| QF-028 through QF-034 | PASS for each, 66 populations | PASS for each with identical maxima, see [numerical table](../VYT-E2E-QFAE-04/) |
| Repricing and Greeks | PASS 84 committed calibrations, max price error 4.19e-12 | PASS identical values and independent 45-digit derivative errors |
| Eligibility and corrections | PASS bounded, stable revision and earlier cuts | PASS same source pages and references, same eligibility and pre-existing outputs. 49 active instrument results including 14 initial baselines, 7 complete expiry cuts in each positive revision. |
| Cold recovery and private SQL | PASS, three committed outputs for four requests | PASS, original, exact retry, corrected replacement and withdrawal. Seven prior checkpoints reused. Earlier knowledge preserved and committed reader matched projected bytes. |
| External activation and sustained scale | PARTIAL | PARTIAL under unchanged OPS-09 and QFAE-13 boundaries |

The final candidate JAR SHA-256 is a1db64175e82c1a9a94744c435b8d5a0daf7f01cd475978d5e476533cb8ae616. All 755 packaged entries matched the extracted application and target/classes. Both phases used normal main ancestry. Each implementation is followed by a documentation-only evidence commit. Baseline repositories and revisions are listed in [QFAE-04 custody](../VYT-E2E-QFAE-04/). No other service changed.

## Matched workload

Same original 300 observations, 60 constituents, 120 pages, four synthetic short sessions, spot, two futures, 12 options, 480 buckets, 135 windows and 42 converged IV marks per full reconstruction. Missing baseline is a separate disposition. No synthetic fill and no change to thresholds to obtain coverage. A separate 12-session control used three futures and ATM shifts. Boundary.java withheld all 480 restricted Dhan buckets, withheld all 60 proofless constituent exports and rejected backdating.

### Interleaved calculator trials

Two fresh JVMs per treatment. Each measured 100 complete reconstructions after 10 warmups. One calculation means one complete population. Positions are optional. The observed difference is workload-specific.

| Treatment | Rows/s | p50 / p95 / p99 / max ms | CPU ms total | Allocated bytes per job | Max sampled heap bytes |
|---|---:|---|---:|---:|---:|
| Published QFAE-04 | 30,819 | 8.584 / 16.565 / 23.643 / 47.681 | 4062.50 | 11,413,612 | 167,745,968 |
| QFAE-05 disabled | 32,674 | 8.876 / 13.907 / 16.299 / 18.396 | 3890.63 | 11,459,196 | 168,080,776 |
| QFAE-05 enabled | 24,451 | 11.631 / 19.668 / 23.244 / 24.563 | 5328.13 | 14,052,749 | 175,234,912 |

The incremental calculation averaged 2.535 ms above the earlier version and added 2.64 MB of main-thread allocation per job. Retain the slower trial in the baseline tail. Raw wall times (100 jobs each) in execution order were 966.11, 902.29, 1257.32, 1196.52, 934.06 and 980.71 ms. Separate initial packaged-run harness timings varied materially (2049.40 ms QFAE-04, 1281.01 ms QFAE-05). They cannot establish an improvement. The earlier QFAE-05 development trial measured 2550.01 ms. The interleaved comparison above keeps both disabled and enabled treatments visible.

### Packaged persistence

| Observation | QFAE-04 | QFAE-05 |
|---|---:|---:|
| Cold resume / retry / correction / withdrawal ms | 6017 / 3730 / 3961 / 3382 | 4031 / 2157 / 2529 / 1948 |
| Persisted to SQL projection ms, unique outputs | 349 / 228 / 211 | 251 / 222 / 200 |
| Initial / corrected / withdrawal payload bytes | 580877 / 580916 / 475 | 712266 / 714182 / 475 |
| SQL footprint with indexes and TOAST bytes | 1294336 | 1409024 |

QFAE-05 computed and persisted the three unique requests in 772.520 / 766.430 / 336.815 ms after poll. Kafka transaction completion took 205.000 / 171.249 / 148.926 ms. SQL projection statements took 21.476 / 24.258 / 6.626 ms. The retry added no new projection. These small-sample process timings include runtime variation. The exact-retry population and deadlines were unchanged. Broader sustained production budgets are outside this measurement.

## Boundaries

The captured close workflow has no historical BBO or book, no signed ownership and no inferred dealer data. The live opt-in carries comparable per-leg movements. Full historical redistribution and rollover require a bounded complete population. A continuous live, cross-provider, cross-expiry service is unqualified. OPS-09 still needs scheduled refresh and replacement, live permissions, coincident faults and deployment validation. Licensed multi-year availability is unverified. QFAE-12A retains upstream authoritative Dhan integration, QFAE-13 sustained scale and QFAE-14 downstream ingestion. No critical error was observed in the final qualified populations. Continue to QFAE-06 and then QFAE-07 without widening provider permissions.
