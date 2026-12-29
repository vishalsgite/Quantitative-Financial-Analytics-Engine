# Activation, limits and verification

This is an opt-in private history extension under [the QFAE-04 worker](../VYT-E2E-QFAE-04/run.md) with the [QFAE-06 tape](../VYT-E2E-QFAE-06/run.md). Preserve the V28 schema, trusted local capture directory, isolated series, digest, cause, predecessor and worker view. Ordinary historical requests have no advanced block. No live acquisition or deployment change. Feed only complete, permissioned files with independently approved references. No authority follows from the presence of a JSON field.

## Example

The following bounded **synthetic** request disables VIX inputs. Provide it as advanced in a capture containing the named frame. The test fixture instead supplies explicitly identified synthetic context quotes. The original file retains the complete raw premiums. Do not reuse its thresholds as an empirical recommendation.

```json
{
  "version":"example",
  "frame":"ONE_MINUTE",
  "rules":{"window":64,"minimum":2,"burnIn":2,"lambda":0.92,"halfLifeSeconds":null,
           "initial":"FIRST","centered":false,"bandwidth":2,"jumpMinimum":3,"alpha":0.01,
           "family":64,"low":0.2,"elevated":0.7,"extreme":0.95,"hysteresis":0.05,
           "shock":3,"jumpShare":0.6,"seasonSeconds":60},
  "fit":{"minStrikes":6,"minMaturities":2,"iterations":120,"starts":4,"grid":64,
         "tolerance":1e-10,"maxRelativeRmse":0.04,"wing":0.002,"minimumYears":0.00001,
         "targetYears":0.0273972602739726,"delta":0.4,"warm":true,"holdouts":true},
  "premium":"PAIRED_BOOK","cadenceMs":60000,"materialChange":0.000001,"maxFits":12,
  "maxAgeMs":2000,"maxSkewMs":1000,"vixId":null,"vix":[],"divergence":0.02
}
```

* Choose exactly one decay convention and specify the initial prior. The rolling return and dynamics window is bounded at 4096. The time grid and known annual periods come from the existing historical policy. Prior-only seasonal comparisons exclude the current session. Change the series for a new reference universe.
* Fit null disables calibration. CLOSE uses admitted option closes at the job pricingFrame. PAIRED_BOOK uses the compatible independently retained bid, ask and midpoint from that frame's qualified option context. The job's dated model, maturity and carry resolve pricing. Require both sides within the smaller age and skew from the price cut. A material change in total variance can trigger an earlier fit. Budget counts attempted calibrated cuts including failures. Projection and checks still run on each candidate price cut. The solver caps starts at 16 configured seeds plus compatible warm and training-derived initializations, iterations at 2000, grid at 2048, maturity count at 32 and strikes per slice at 512. Choose much smaller budgets within measured worker, heap and poll limits. No per-tick application-wide calibration.
* Fitted SSVI and individual raw SVI have independent status. Check cut status, per-curve diagnostic status and original market and knowledge times before reading a value. A skipped or failed cut never serves a cached result. Method IDs and source populations are part of the approved capture. Each full correction rebuilds the bounded history. Empty withdrawal omits tape and advanced. Reconstruct previous knowledge only from the immutable prior revision.
* The private live chain additionally exposes matchedPositions for a certified complete matched option expiry, dated units, identical right membership and synchronized old and new OI clocks within positionRules. The fields are prior and current normalized PCR, velocity, summed call and put units, changes and proof hash. Missing baselines leave it absent. The existing per-leg movement and observed futures path remain independent. Cross-expiry live certification is still upstream work.
* Keep fit estimators and outcomes out of current serving contracts. No live VIX or Dhan authorization was acquired. A sample in the demonstration at 0.4 forward delta is neither a solicitation nor an execution price.

## Reproduction

Use QFAE-06's disposable setup, Java 21 and the same full clean verification with the same SQL and Kafka gates. Start with fresh output directories. Place $probeDir first on the packaged test classpath in $argsFile. Use the 07 implementation checkout and its corresponding test classes. Use Python 3.11 or newer. Only the earlier independent pricing check also requires mpmath.

```powershell
$checks='docs/verification/VYT-E2E-QFAE-07/checks'
python -B "$checks/regression.py"
java -Xmx500m -XX:ActiveProcessorCount=2 "@$argsFile" com.qfae.ingestion.shadow.HistoryRehearsal $out $jar $isolatedChainJdbc advanced
java -Xmx500m -XX:ActiveProcessorCount=2 "@$argsFile" com.qfae.ingestion.shadow.AdvancedTest $out
javac -proc:none "@$argsFile" -d $probeDir "$checks/Horizons.java"
java -Xmx450m -XX:ActiveProcessorCount=2 "@$argsFile" com.qfae.ingestion.shadow.Horizons $out
python -B "$checks/volatility.py" $out
```

Repeat the QFAE-06 micro mode and prior verification instructions in a separate directory. This compares identical QFAE-06 populations before and after. The advanced population is larger and cannot be used as the denominator of that comparison. To repeat the packaged counter-specific run use the same QFAE-06 counters.py generator and compiled candidate.

The independent script uses 52-digit Decimal weighted sums, a direct full Toeplitz quadratic form, a separate normal survival function, Black option pricing via erfc, five-point differences for shape and central strike differences for density signs. Relative reporting omits true magnitudes below or equal to 1e−9. The default absolute tolerance is 2e−11 times (1+|reference|). Explicit numerical checks use 2e−9 for planted total variance, 2e−6 for independently reconstructed currency prices, 1e−8 for IV inversion repricing, 1e−7 for slope or velocity, 1e−8 for slope acceleration and 5e−5 for numerical curvature. These are additional finite-difference and fitting checks. All previous pricing tolerances remain unchanged.

For the daily turnover control, compile checks/DailyTurnover.java into the same scratch probe directory and run com.qfae.ingestion.shadow.DailyTurnover. All four result files in the matched micro mode have the same SHA-256 values as in the QFAE-06 run. The workload includes intentional quote, revision and entitlement restrictions. The runner starts its own embedded broker, uses a fresh database schema and never requires the full upstream service stack.

| Matched output | SHA-256 |
|---|---|
| committed0.json | be76d4007f94deca4e706e091677f82693ef450cc056cad072ac9e93c7aded45 |
| committed1.json | be76d4007f94deca4e706e091677f82693ef450cc056cad072ac9e93c7aded45 |
| committed2.json | 5886faf35fed5d56b1ec18e0457c5a7248409a376cb80a08799f1b657be23a43 |
| committed3.json | e6f3a50ee6f70c026593d4b96a4f729b07c0256892ab085ff889ac505058f572 |
