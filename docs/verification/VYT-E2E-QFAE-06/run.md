# Operation and correction record

## Revision and continuity

Before any implementation edit, checks/Reproduce.java ran on published QFAE-05. Two contracts with the same session-counter convention, time and denied observations both produced 4bd67f45-7197-8963-a0bd-5f5eb9420bb8. Changing the previous counter from 100 to 95 at a fixed current 110 gave 10 then 15 under a0d3f67d-ea9f-8f6a-af65-64e2ef517087. With only the volume proof expired, the next movement was NO_PREDECESSOR with null points and OI. These are financial lineage and continuity defects. ContinuityTest permanently checks the corrections.

* QFAE-04-F01. The canonical slot in origin.logical uses contract, underlying, product, effective specification, right, strike, expiry instant, timeframe and both interval endpoints. A change of economic terms creates another slot. The immutable history-bucket-v2 id adds source generation, calendar, master, binding, base frequency, dataset, counter convention and ordered per-slot evidence including archive digest and rejection. It incorporates expected and accepted counts, calculated values, reasons, previous logical slot and direct close, OI and counter dependencies used in this revision. A formula or qualification rule change requires a determinant version bump. Dataset revision, constituent and snapshot accompany the bucket. The parent digest pins the complete policy, evidence, cause and predecessor. A new dataset release by itself need not change every unaffected local calculation. Replacing a baseline changes only its direct consumers unless further financial values change. Earlier V28 payloads are never edited. A v1 consumer should use the parent digest for immutable identification and replay under v2 for cross-contract comparison. Absence of the entire authority export can leave the slice disposition alone, without inventing any bars.
* QFAE-05-F01. Price and timing use the common binding, session alignment, generation and frame. OI comparisons additionally bind their own proof. IV comparisons bind their model and carry. Volume uses its own evidence and counter convention. Counter differences require direct continuity, while independently observed cumulative values survive a reset. Rolling and opening baselines and rollover shares respect field-specific proof history. Combined activity requires both quantities. Intraday continuity breaks at the session boundary. Successive daily slots retain explicit day-to-day comparisons. Local order book continuity uses separate clocks and segment resets. ProviderPolicy and ChainCutAnalytics keep their independent provider and clock gates.
* For the same approved market cut, issue a complete corrected file with fresh cause, increasing knowledge, exact predecessor digest and all independently approved evidence. HistoryWorker replaces the analytical population, recalculates direct and dependent metrics and preserves earlier knowledge reads. Replaying a digest is idempotent. Withdraw with empty slices, empty rolling, absent tape and withdraw=true. Do not reuse old observations as current under a new master or generation.

## Configuration

Follow the [history runbook](../VYT-E2E-QFAE-04/run.md) for the trusted, local, hash-pinned approval directory, V28, single ordered Kafka partition, unique writer prefix and worker settings. Only private history receives the optional tape. The application has no new external endpoint, secret or broker setting. Absence leaves book and trade reconstruction off. Approved payloads and worker bytes/row limits remain mandatory. The tape has additional guards of 256 lanes, 16,384 physical records, 1,024 updates per rolling state and 65,536 comparison rows. Smaller worker limits take precedence. Limit coverage to available memory, transport and database budgets.

Example tape.rules from the isolated test

```json
{"version":"synthetic","ageMs":2000,"skewMs":1200,"gapMs":3000,"events":5,
 "windowMs":5000,"bandBps":10,"sweep":100,"shock":0.45,"widening":2,
 "recovery":0.9,"persistentMs":1500,"lagMs":100,"responseMs":1000,
 "regressionMs":1000,"minimum":3,"maxPairs":8000}
```

Each lane has source, open and close, native depth, order-count availability, provider policy, admitted canonical observations, synthetic updates, prints and completeness. Admitted Kite needs a matching policy and empty synthetic inputs. Use MicroTest.attach for separately labelled synthetic lanes. Its sequences start at one for transactions. Never enable completeness for a broker snapshot. Report IDs join the point to its source and the file to its original physical evidence. A missing response is unavailable. Historical knowledge never confers live authority. The approved file boundary and existing V28 ledger retain full evidence. The quote window retains only bounded step statistics and the preceding visible book. Application logs separate calculation and stage, Kafka transaction and SQL projection. The history attempt ledger exposes checkpoint, quarantine and retry state.

## Reproduction

Use Java 21 and isolated instances per QFAE-04. Run the same clean Maven verification with all local fixture profiles. Use a fresh directory for each packaged rehearsal, with packaged classes and current test classes on the argument file classpath. No broker credentials. Run probes from new scratch directories first on the corresponding classpath. For the before run compile the QFAE-05 HistoryTest and PositioningTest against that version. Do not mix class versions. The regression check expects the candidate in the Git index.

```powershell
$checks='docs/verification/VYT-E2E-QFAE-06/checks'
python -B "$checks/regression.py"
javac -proc:none "@$argsFile" -d $probeDir "$checks/BookProbe.java" "$checks/Reproduce.java"
java "@$argsFile" com.qfae.ingestion.shadow.Reproduce
java -Xmx480m -XX:ActiveProcessorCount=2 "@$argsFile" com.qfae.ingestion.shadow.BookProbe
java -Xmx480m -XX:ActiveProcessorCount=2 "@$argsFile" com.qfae.ingestion.shadow.BookProbe varied
java -Xmx500m -XX:ActiveProcessorCount=2 "@$argsFile" com.qfae.ingestion.shadow.HistoryRehearsal $out $jar $isolatedChainJdbc micro
python -B "$checks/flow.py" $out
```

Repeat the [QFAE-05 positioning, historical, price and Boundary checks](../VYT-E2E-QFAE-05/run.md) using this same output directory. Use Decimal precision 55 for the liquidity oracle. Accept absolute error up to 2e−10 plus 2e−12 times magnitude. Report relative error only above 1e−10. The oracle starts from the original capture named by the digest, matches by price, computes OFI with indicators, solves normal equations by determinants, and compares the independently committed original and corrected results. Unit tests include randomized shifted books, missing and invalid evidence, counter resets, restricted origins, depleted and recovered sides, short visible fills, unknown classifications and chronological prefixes.
