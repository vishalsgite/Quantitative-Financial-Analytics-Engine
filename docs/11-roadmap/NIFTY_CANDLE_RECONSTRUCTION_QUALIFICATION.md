# NIFTY persisted candle reconstruction qualification

PROMPT 10.2B.2B.3L-F.1 closes the persisted candle correctness defect for the accepted 15 December 2026 capture. Corrected candles and descriptive QFAE volatility revisions passed isolated replay. Independent source-prefix proof for volatility, live deployment qualification, incumbent broker migration and Service 3 authority remain open.

The starting local and GitHub main revisions were MBDC `bb1985e4280c7aa9bdc6ab8d80ee40a1844dc128` and QFAE `4c44d110f48055801acefde733fe8c7ca781e7cd`. The compatible MBDC release is [`05da5cbde3919a0207252d92d24b6dc7b800e3f8`](https://github.com/vishal-gite/market-data-service/commit/05da5cbde3919a0207252d92d24b6dc7b800e3f8). The QFAE revision containing this report pins the consumer code. The separate sanitized evidence archive records both release hashes.

## Before and after

The independent replay comparison used all 300,628 accepted committed observations from the 32-instrument NIFTY and India VIX cohort. It rebuilt OHLC, cumulative-volume deltas, last observed OI and tick count in exchange time, original ingress and persisted tick-ID order. The disposable TimescaleDB clone preserved the original candle rows for comparison. The replay used all available accepted observations, so a complete minute grid establishes coverage of the retained capture only.

| Retained comparison | Before | After |
| --- | ---: | ---: |
| Wrong 1m closes at 11:46 IST | 30 | 0 |
| Wrong 1m volumes at 11:46 IST | 26 | 0 |
| Wrong successor volumes at 11:47 IST | 26 | 0 |
| Stale enclosing 5m tick counts at 11:45 IST | 32 | 0 |
| 1m rows with any field discrepancy | 292 of 3,808 | 0 of 3,840 |
| 5m rows with any field discrepancy | 76 of 736 | 0 of 736 |
| 15m rows with any field discrepancy | 14 of 224 | 0 of 224 |

The 1m, 5m and 15m comparisons found 238, 46 and 14 cases respectively where the incumbent encoded absent OI as zero. Reconstruction preserved the nulls. The replay emitted 292 one-minute, 130 five-minute and 14 fifteen-minute correction events. The 130 five-minute events revised 76 distinct buckets. Thirty-two additional one-minute closes came from committed observations beyond the incumbent's last persisted candle. The clone removed zero rows and drained its rebuild queue.

## Acceptance matrix

| Requirement | Result | Evidence and scope |
| --- | --- | --- |
| Commit the triggering late tick with rebuild work | Pass | V48 couples tick insertion and queue work, including spool replay through the tick writer. The PostgreSQL fixture rolled back both when tick persistence rolled back. |
| Rebuild deterministically from accepted evidence | Pass | A fixed snapshot and event/ingress/tick-ID ordering select OHLC, OI and counts. A successor takes its corrected cumulative baseline. Tied exchange times and same-token concurrent workers passed. Only eligible exchange-wire observations with canonical provider identity feed the worker. |
| Rebuild complete 1m, 5m and 15m grids and preserve revision history | Pass on retained capture | The all-capture comparison found zero field discrepancies. All 436 replay correction before images matched their immediate retained predecessors. Incomplete grids and incompatible canonical ownership withhold replacement. |
| Recover correction writes and publication | Pass in isolated fixtures | A simulated outbox failure rolled back all affected candle rows and left work available for a new worker. The finalized and correction publishers delivered all 468 expected IDs and canonical keys to disposable Kafka. A new base or revised minute now records an archive intent in the same transaction for scheduled dispatch. Iceberg materialization was outside this replay. |
| QFAE correction consumption and knowledge cuts | Pass for configured descriptive policies | The full topology replay accepted all 468 reconstructed envelopes. It emitted 441 volatility records, with 432 numerically complete and nine missing coverage. In the Kafka-envelope replay, 151 policy-relevant events and 151 redeliveries produced 443 records, with 434 complete and nine missing coverage. All 151 retries deduplicated. Its 442 successors linked to prior events and retained the same logical key and market cutoff. Both runs ended with zero eligible results. Different arrival orders produced different numbers of intermediate revisions. |
| Legacy candle handling and quote isolation | Pass in regression | The legacy realized-volatility timeline retains the highest applied candle sequence. The private task requires the exact preceding candle image and withholds a conflicting revision. Candle handling supplies no authority to mutate quote state or quote-derived analytics. |
| Previously misclassified duplicate observations | Verified in a separate comparison | The read-only reconciliation confirmed 2,063 provider-field differences among 16,334 historical duplicate dispositions, with zero differences in candle price, cumulative volume or OI against the prior same-time acceptance. A separately versioned comparison added all 2,063 as candidates. Only tick count changed, across 1,133 one-minute, 514 complete five-minute and 199 complete fifteen-minute bars. The comparison supplies no re-admission authority. The authoritative accepted population and historical cuts preserve the original dispositions. |
| Live and downstream release qualification | Open | No new live session took place. Private intraday volatility remains descriptive until the independent broker-visible source prefix is proved. The incumbent Kafka storage and Service 3 publication gates remain open. |

## Regression and reproduction

- MBDC used Java 21 and UTC. Combining the completed class reports from the interrupted Maven run, the resumed remaining and targeted classes, and the final archive/candle `mvn -o verify` run gives 921 distinct tests, 920 passes and one skip. The final four-class run passed all 22 tests. The inherited unchanged Flink module evidence is 101 passes.
- QFAE UTC `mvn verify` reported 226 tests, 213 passed and 13 skipped. That run included four isolated Kafka runtime tests and two isolated PostgreSQL projection tests. The Batch 2, 3 and 4 Decimal oracle outputs were byte-identical to the earlier accepted results.
- The retained-clone check used the accepted tick fields and incumbent candle images in an independent database, followed by the bounded reconstruction worker and an independent field-by-field comparison. The wire check sent the cloned outbox envelopes through the MBDC publishers and consumed with `read_committed` on a separate broker. The cross-service check drove the production QFAE topology with the retained envelopes, then the wire corrections and redeliveries for the configured policies. The broker and topology checks cover distinct boundaries.
- The original retained infrastructure, manifests and disposition history were preserved. The isolated verification used no Kite authentication or trading operations.

[QFAE candle contract](../architecture/DATA_AND_EVENT_CONTRACTS.md#candle-correction-authority-and-current-contract-eligibility) · [Prior live qualification](NIFTY_SERVICE_1_2_FINAL_QUALIFICATION_REPORT.md)
