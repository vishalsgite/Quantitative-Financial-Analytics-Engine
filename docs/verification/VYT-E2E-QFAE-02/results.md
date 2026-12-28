# Offline results and acceptance

On 29 December 2026 IST the candidate was exercised against synthetic NIFTY inputs. The [source ledger and test inventory](README.md), [methods](methods.md) and [reproduction instructions](reproduce.md) define the scope. All throughput and latency numbers below are local observations.

## Automatic application and persistence

The [packaged run](checks/automatic.py) used the R2 isolated upstream rehearsal with a private two-expiry schedule, non-flat simple discount rates and annual-effective dividend yields. At 1 and 30 days the annual quotes were 4.1% and 6.1% for rates and 1.3% and 1.6% for dividends. The schedule used a 2-second cadence and an actual 25-second deadline from the market cut. The observer did not inject work.

* Seventeen normalized inputs produced 16 journal entries. Six admissions each had two matching certified copies and a capture, acceptance and evaluation receipt. Two earlier cuts lacked constituents and eligible mid IV, and two lacked qualified spot. All four retained their unavailable evidence. Two complete cuts produced all eight eligible contracts.
* Six near-expiry contracts used carry-derived fixed-forward Black-76. Two later contracts used AUTO with no exact forward, giving BSM. The observed future proxy was exercised in the worker and Streams tests. The packaged comparison did not rely on a futures trade. Four paired strikes produced twelve lower, midpoint and upper values. The three-strike slice produced a median and MAD. The single-strike slice correctly omitted the aggregate.
* The independent committed consumer and SQL export agreed on all six chain and 24 contract documents, including ineligible results. The [cold process](checks/cold.py) read the 12 duplicated captures in reverse and reproduced all 30 financial documents, apart from allowed execution time differences. The packaged fixture also restarted the application.
* Calculation completed 0.503707 to 1.389991 seconds from market cut. Eligible option observations were 3.118809 to 3.328297 seconds old at calculation. Maximum measured chain SQL materialization lag from calculation was 0.317632 seconds. Contract rows have no equivalent materialization timestamp. Equality was checked on their payloads. These observations do not establish full-chain live capacity.

The [independent 55-digit check](checks/financial.py) formed discount products from source tenors, recovered forwards from spot and both curves, inverted observed books by bisection and differentiated the discounted lognormal moments. Scaling divides by max(1, absolute reference) unless the tolerance is absolute. The same-premium reprice only checks solver consistency.

| Check | Count | Maximum absolute | Maximum scaled | Limit |
|---|---:|---:|---:|---:|
| Rate and dividend, decimal | 8 each | 5.258e-19 and 8.211e-19 | same | 1e-14 |
| Forward, INR | 8 | 1.309e-12 | 5.232e-17 | 1e-14 |
| Equivalent BSM and Black-76 value, INR | 8 | 6.48e-12 | 6.440e-14 | 1e-10 |
| Bid, ask and mid IV, decimal | 24 | 7.087e-10 | same | 1e-8 |
| Premium residual, INR per unit | 24 | 9.314e-7 | 1.195e-8 | 1e-6 absolute |
| Raw sensitivities at returned IV | 192 | 5.063e-11 | 1.091e-13 | 1e-8 |
| Half-tick uncertainty | 24 | 3.087e-20 | same | 1e-11 |
| Parity interval and midpoint, INR | 12 | 2.056e-12 | 8.223e-17 | 1e-14 |
| Median and MAD | 1 each | 0 and 3.668e-13 | 0 and 3.668e-13 | 1e-14 and 1e-10 |

## Correction boundary

The [revision test](../../../src/test/java/com/qfae/ingestion/shadow/PricingRevisionTest.java) used Kafka Streams TopologyTestDriver with the real work topic processor and revision stores. Seven states at one market instant used advancing knowledge. They covered the initial cut, rate, dividend, model, future, underlying with a new policy, and authority withdrawal. Two deliveries per state produced one chain and six linked contracts each. A fresh predecessor and cause were required. A separate worker test repeated the as-known calculation after replacement. Manifest generation and corrected expiry invalidate the previous scope. A matching replacement requires its own certified cut. Neither changing a schedule in place nor accepting a revised observation alone confers authority. The financial correction sequence was checked in the topology, separate from the broker and SQL cadence run. General historical reconstruction remains in QFAE-04.

The [calendar probe](checks/CalendarProbe.java) also ran against the extracted JAR. Synthetic weekly and monthly entries used two generations. A weekly reschedule and early close removed old-scope membership and could not qualify before the notice. Reopening the earlier manifest returned the original members. The monthly contract stayed open across that weekly expiry. Tests checked the later-known halt and resumption, a session extension, holiday closure, a one-hour special session, and both expiry instants at minus one nanosecond, equality and plus one nanosecond. These are controlled examples of contract resolution. Production schedule evidence must come from the venue and authorized upstream.

## Routing, interruption and certified load

[Routing measurements](routing.tsv) use the R2 60-second offer and 90-second post-offer allowance. One launch per mode was repeated on this candidate. Earlier comparisons use the seventh fixed and advancing launches in the [R2 measurements](../VYT-E2E-QFAE-01-R2/checks/trials.tsv). Each current launch reconciled 60,000 distinct journals and 120,000 required shard decisions with zero unexpected outcomes or deadline misses. Decisions outside protected history remain dispositions, with no guarantee of a fresh valuation.

| Route gate at 1,000/s | R2 p99 | Candidate p99 | Fully checked at 60 s | Candidate finish | Process allocation | CPU time |
|---|---:|---:|---:|---:|---:|---:|
| Fixed | 3.693 s | 2.619 s | 58,127 | 62.311 s | 17.97 GB | 125.516 s |
| Advancing | 3.175 s | 2.240 s | 58,567 | 61.378 s | 18.33 GB | 130.922 s |

The R2 unpaced projected overload used a fixed business clock, 1,056 inputs, worker death and a change of SQL projection owner. At the dispatch interruption 90 physical requests had been acknowledged. All 192 deliveries resolved into 96 distinct calculations, no capacity refusals and 384 matched positions. These deliberately uncertified results stayed ineligible. Committed p99 was 14.490 s and first offer through SQL 17.030 s, against [R2 death with SQL](../VYT-E2E-QFAE-01-R2/checks/work.tsv) at 14.640 s and 17.395 s.

The [certified mixed run](mixed.tsv) used a real clock with **58-second explicit fixture deadlines**, 60,000 inputs, 65,455 shard decisions and 201,820 committed stages. There were 192 physical requests over two expiries and 48 market seconds. All 96 chains and 384 contracts were eligible and projected. The observer saw all 96 chains by offer end. No cut was refused. This control retains the R2 scalar policy. Compare with [indexedSteady](../VYT-E2E-QFAE-01-R2/checks/mixed.tsv).

| Mixed control | R2 | Candidate |
|---|---:|---:|
| Offer to committed cut p99 | 23.498 s | 19.827 s |
| Maximum market to calculated | 24.927 s | 26.014 s |
| Maximum market to observed | 24.964 s | 26.063 s |
| First offer to full SQL | 61.377 s | 51.518 s |
| Worker CPU | 110.968 s | 110.484 s |
| Worker GC pause total | 0.535 s | 1.114 s |
| Largest pre-GC heap sample | 129 MiB | 101 MiB |

The maximum mixed age exceeded 25 seconds. This run cannot establish automatic cadence at this volume. All required explicit deadlines passed. The short automatic run above qualified its own 25-second schedule. Higher sustained financial load remains a QFAE-13 measurement. One launch does not establish a trend in timing or GC.

The existing independent financial monitors checked 1,152 prices, 1,152 IVs and 9,216 Greeks. Maximum absolute price and IV differences were 4.897e-11 and 2.558e-14. Maximum scaled Greek error was 8.852e-16. Cold series replay matched 96 chains and 384 contracts across both scopes. The history oracle found 344 available results and 40 with insufficient history. Maximum absolute rank error was 1.954e-8. There were 376 attribution and OI-change checks each, 304 volume increments, 72 resets, 96 basis checks and 76 volume PCR checks.

## Calculation cost

[Raw measurements](cost.tsv) give all rounds, including both JVM launch orders. Values here use the median of three rounds per process. The directly matched pair ran candidateOnly then baselineOnly without optional workloads. These use the same synthetic grid, test classpath and probe against different extracted application classes. Each probe warmed up for half its measured operation count before each round. The resolution and comparison rows use the additional candidate run. All measured six-leg worker cuts required six eligible contracts.

| Operation | R2 per second | Candidate per second | Candidate median / p95 | Allocated bytes per call | Process CPU cores |
|---|---:|---:|---:|---:|---:|
| BSM price | 5,761,165 | 6,073,987 | 100 / 200 ns | 24 | 1.94 |
| BSM eight Greeks | 3,808,228 | 5,543,934 | 100 / 200 ns | 200 | 1.29 |
| BSM IV | 1,167,673 | 1,219,426 | 800 / 1,000 ns | 456 | 2.29 |
| Black-76 price | 6,449,179 | 5,808,297 | 100 / 200 ns | 24 | 2.72 |
| Black-76 eight Greeks | 3,728,811 | 4,412,154 | 200 / 300 ns | 200 | 1.38 |
| Black-76 IV | 1,303,081 | 1,180,178 | 700 / 900 ns | 456 | 1.87 |
| Both curves | 2,590,329 | 2,327,505 | 400 / 600 ns | 415 | 2.01 |
| Legacy six-leg calculation | 1,209 | 1,250 | 0.866 / 1.184 ms | 476,964 | 2.01 |
| Dated input selection, six legs | n/a | 2,319,378 | 400 / 500 ns | 400 | 1.82 |
| Dated fixed F, comparison, independent volatility, six legs | n/a | 951 | 1.112 / 1.509 ms | 646,092 | 1.93 |

The first order ran R2 then the extended candidate. Median scalar results were 1,165 and 1,552 cuts/s. Black-76 price and IV changed from 5.63 to 7.36 million/s and 1.26 to 1.44 million/s. Their direction reversed in the matched pair, with no change to the pricing or Brent kernels. Short timings include clock overhead and JIT. The paired curve probe consistently increased from 300 to 400 ns and 223 to 415 bytes for both terms, including discount validation. The richer worker used about 159 kB more per cut than the scalar worker in the extended launch and 0.366 ms more at median. It includes additional calculations and output evidence. The matched scalar p95 rose from 1.138 to 1.184 ms. The two matched end-of-process heap samples were 16.1 MB for R2 and 160.2 MB for the candidate. In the first order these were 22.2 MB and 44.0 MB. These snapshots depend on GC timing. The mixed worker heap and pause samples above are more useful for sizing. No sustained capacity increase or regression is inferred from the microbenchmarks alone.

## Failed attempts and disposition

* During development the 10-test focused run had one failure on vendor comparability. A rolling continuous knot changed by one rounding step. The exact-knot fix retained the original equality test.
* The first clean verification of 302 occurrences had one error, zero failures and the existing skip. A JSON tree round trip supplied explicit null nodes in optional provider fields. The evidence guard now treats those as absent and still refuses raw payloads. The second clean verification passed with the existing skip. All 292 prior outcomes matched.
* Two preliminary schedule launchers failed before financial verification. Shell quoting omitted the generated input in the first and the generated Java helper sat outside its class in the second. The corrected pilot and the final packaged rehearsal ran independently. A preliminary lag query requested a timestamp unavailable on contract rows. The final query measures chain lag only and separately checks both sets of documents. A local command quoting error also interrupted the calendar launcher before compilation. The corrected command compiled and ran the witness.
* Both routing modes, the interrupted burst and the explicit certified workload passed their own deadlines on their first final-candidate launches. No publishing claim relies on an incomplete pilot.

## Acceptance matrix

| Gate | Offline decision and evidence |
|---|---|
| 1. Automatic BSM | Pass. Two later contracts on the packaged AUTO path and explicit BSM in worker tests. |
| 2. Automatic Black-76 | Pass. Six carry-derived contracts in the packaged application. Matched future proxy in worker and topology tests. |
| 3. Selection | Pass. Four configured choices, explicit fallback reasons, no selection using fit. |
| 4. Dated carry | Pass. Independent tenors, clock and currency guards, rolling and absolute controls, two non-flat curves through SQL. |
| 5. Forwards | Pass. Matched proxy, carry, four quote pairs, dispersion and insufficient strikes. Parity remains diagnostic. |
| 6. Invalid references | Pass. Wrong maturity, stale, ambiguous, future and incompatible evidence withheld or excluded from model selection. |
| 7. Greeks | Pass. Eight raw derivatives, spot versus forward units, scaled fields and signed research checks. |
| 8. IV | Pass. Bid, ask and mid verified in the broker run. Trade and provider qualification tested separately. |
| 9. PDE and constraints | Pass. Independent differences, irregular fits, bid/ask and existing finite-grid controls. |
| 10. Corrections | Pass within the certified scope above. Expiry and generation mismatches withhold and require a new scope. |
| 11. Kafka and SQL | Pass. All 30 automatic documents equal. All 480 certified mixed documents linked and eligible. |
| 12. Replay | Pass. Reverse duplicated captures, restored worker and independent cold financial series. |
| 13. R2 performance | Pass for the stated gates. The 58-second results grant no larger automatic throughput claim. |
| 14. Prior tests | Pass. All 292 prior outcomes and ten additional passing regressions. |

**I recommend accepting this offline scope and beginning QFAE-03 offline integration.** No unresolved critical defect was observed in these controls. Live authorization, paid feeds, real calendars and sessions, licensed rate and dividend revisions, physical power-loss tests and downstream acceptance remain separate. See the [source requirements](methods.md#external-inputs-still-required) and [owner mapping](README.md#acceptance-and-roadmap).
