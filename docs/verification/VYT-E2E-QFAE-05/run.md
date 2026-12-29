# Positioning policy, consumers and reproducibility

## Activation and coverage

Both settings are optional. The ordinary server and existing private Kafka output retain their previous shape when absent. No upstream credentials or broker configuration belong in QFAE. QFAE-04 [capture and activation instructions](../VYT-E2E-QFAE-04/run.md) still apply.

| Path | Qualified input | Result or withholding |
|---|---|---|
| ChainCut.Carry.positionRules | Admitted private Kite option cut, prior comparable canonical observation, independent market, trade and knowledge clocks | Changes.positioning reports the movement proxy, actual elapsed OI velocity and predecessor. A stale trade can leave OI velocity intact. No change survives an incompatible provider baseline. Absence of a predecessor leaves Changes unavailable. |
| HistoryBatch.Policy.positioning | Complete pinned, independently qualified captures. Explicit frame selected among job frames. No global live-store access. | HistoryAnalytics adds reconstruction.positioning under the same digest and V28 revision transaction. The broad multi-expiry report belongs to this private worker. A partitioned live chain alone cannot certify a simultaneous cross-expiry population. |
| OI, turnover and volume | Binding and source generation, dated ChainCut.QuantityEvidence in policy.units for OI and separate positioning.volumeUnits for volume | Missing or ambiguous multipliers withhold normalized quantities. Raw values remain in the source. Missing volume cannot cancel independent valid OI. Zero is retained. |
| Options | Complete roster per active expiry, compatible spot, paired rights and nonnegative normalized units | Missing contracts, nonpositive PCR denominator and incomplete coverage are explicit. Price, OI, expiry and roll membership stay separate. A tied minimizing interval has one midpoint for comparing locations. |
| Futures | Effective maturities from the active manifest, matched spot and curves separately checked for each maturity | Carry unavailable outside a dated curve. Missing maturities withhold strip movement. Expired contracts leave without zero-valued OI. More than two expiries uses both ordered denominators. |
| Corrections | Complete approved replacement, same market cut and stream, increasing knowledge, unique cause and predecessor | Rebuild the bounded population and invalidate all prior dependent metrics in the new view. The old digest remains addressable. A withdrawal has no reconstruction. A changed file under the old digest fails admission. |
| Dhan, hybrid and rolling | Reference-only MBDC contracts | Kept outside the positioning cohort and live candle/grant selection. No switch, analytic permission or entitlement follows from a configuration setting. |

### Fields

Supply the following Rules object under carry.positionRules or policy.positioning.rules. These numbers are synthetic examples only. A live cut uses the market clock and last trade clock independently. The full configuration below is for the isolated historical case.

```json
{
  "rules":{"version":"synthetic","maxGapSeconds":400000,"maxPriceAgeSeconds":2,
           "maxOiAgeSeconds":4,"minPoints":0,"minTicks":0,"minRawOi":0,"minUnits":0},
  "frame":"ONE_DAY","window":12,"minSamples":2,"topK":2,"minShare":0.333,
  "threshold":2,"lower":24950,"upper":25020,"atmDistance":60,
  "cycles":{"2026-12-04T03:50:00Z":"WEEK","2026-12-25T03:50:00Z":"MONTH"},
  "volumeUnits":[],"strictVolumeBound":false,"sameTimeOfDay":false,
  "matchExpiryDay":false,"maturityBandSeconds":0
}
```

An empty volumeUnits list deliberately withholds volume ratios. The fixture's two separate evidence lists attest reported contracts. Supply independently verified provider, specVersion, reference, unit (CONTRACTS or UNDERLYING_UNITS), effectiveFrom, effectiveTo and knownAt in each. No automatic inheritance of conversions. Each capture has one economic source per instrument-day. Do not feed overlapping provider snapshots. Specify multiple frames as separate scoped runs for the same dataset. Use null or omit positioning to disable. Version both the policy and the approved file. Changing the scope creates a new independent series.

The historical worker retains at most the configured observation window per contract and comparable time slot, with the separate session opening baseline, bounded by the job input budget. At most 4096 prior points per configured window. Current policy rejects nonpositive duration, invalid coverage thresholds, inconsistent ranges and sample windows. SameTimeOfDay matches elapsed time from the actual opening. A zero maturity band disables this additional cohort filter. The worker emits counts and statuses through the private result and V28 attempt ledger. Worker logs report processing plus SQL staging, Kafka transaction completion and SQL projection timings in microseconds. Cold elapsed includes process and group startup. Use committed reads, a dedicated ordered request partition and one fenced writer per scope.

## Reproduction

Follow the QFAE-04 disposable environment and clean verify procedure. Keep the original QFAE-04 packaged run directory as $baseline. Capture an independent QFAE-05 output directory. No subscriptions, upstream modifications, public data delivery or live brokers are involved.

```powershell
$checks = 'docs/verification/VYT-E2E-QFAE-05/checks'
$prior = 'docs/verification/VYT-E2E-QFAE-04/checks'
python -B "$checks/regression.py"
java "@$argsFile" com.qfae.ingestion.shadow.PositioningTest "$scratch/moves.jsonl"
java -Xmx500m -XX:ActiveProcessorCount=2 "@$argsFile" com.qfae.ingestion.shadow.HistoryRehearsal $out $jar $isolatedChainJdbc positioning
python -B "$prior/oracle.py" $out
python -B "$prior/price.py" $out
python -B "$checks/positions.py" $out "$scratch/moves.jsonl"
python -B "$checks/equality.py" $baseline $out
```

The prior price control requires mpmath. All other Python controls use the standard library. PositioningTest.main emits 200 seeded observations on an irregular grid. The 54-digit Decimal control recomputes source changes, quadratic curvature by Lagrange interpolation, normalized quantities, historical statistics, strike transport by quantile matching, direct settlement payout, ratios, expiry weights, ACT/365F basis, calendar spreads and both rollover definitions. Tolerance is 2e-10 absolute plus 2e-12 times magnitude. Relative reporting omits true magnitudes at or below 1e-10. Exact identities, membership, classifications, tie lists and unavailable states are checked separately. PositioningTest also independently enumerates candidate payouts on 200 random or tied grids. The equality control compares original inputs including all page and proof fields and original output components without the optional report. Only the new policy, digest lineage and report are excluded from common-field equality.

## Measurements and restriction controls

Compile checks/Boundary.java with javac -proc:none against the packaged candidate classpath into a new temporary folder. Prepend that folder to the classpath and run com.qfae.ingestion.shadow.Boundary. It changes both provider identities and apparent unit grants and retains a seemingly positive inventory result. Assert that every Dhan row remains a reference, that ordinary research-only exports yield no bars and that replay before capture fails.

For each version compile checks/Matched.java separately with its own original HistoryTest and HistoryRehearsal test classes and its own extracted BOOT-INF/classes. If reusing the later test classpath, compile the two original QFAE-04 harness files from git show 476d20b into the earlier temporary class directory first. Put the appropriate temporary directory first in each argument file. Use the following order in new JVMs on the same host with separate output directories.

```powershell
java -Xmx500m -XX:ActiveProcessorCount=2 "@$cp04" com.qfae.ingestion.shadow.Matched "$scratch/t0" off
java -Xmx500m -XX:ActiveProcessorCount=2 "@$cp05" com.qfae.ingestion.shadow.Matched "$scratch/t1" off
java -Xmx500m -XX:ActiveProcessorCount=2 "@$cp05" com.qfae.ingestion.shadow.Matched "$scratch/t2" on
java -Xmx500m -XX:ActiveProcessorCount=2 "@$cp05" com.qfae.ingestion.shadow.Matched "$scratch/t3" on
java -Xmx500m -XX:ActiveProcessorCount=2 "@$cp05" com.qfae.ingestion.shadow.Matched "$scratch/t4" off
java -Xmx500m -XX:ActiveProcessorCount=2 "@$cp04" com.qfae.ingestion.shadow.Matched "$scratch/t5" off
```

Combine the two sorted 100-value times.json arrays per treatment and sort again. Nearest-rank indices are 99, 189, 197, 199 (zero based). Throughput uses 60,000 input rows divided by total measured reconstruction seconds. The observer records process CPU, main-thread allocated bytes and sampled heap. Measurements exclude the subsequent oracle fixture export. The packaged transaction run separately includes file reads, SQL, broker and startup.
