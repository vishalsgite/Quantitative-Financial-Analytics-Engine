# Combined offline acceptance

## Automatic private workflow

The final rehearsal ran for 422.316 s on 29 December 2026 IST with isolated BSS, MBDC, Redis, Kafka, PostgreSQL with TimescaleDB and two starts of the packaged QFAE application. The read-only provider peers and application observer were the R2 rehearsal extended by [the automatic driver](checks/automatic.py). No price, work, admission or proof was injected by the observer. Upstream supplied synthetic peers, mappings, sessions, subscriptions and revisions. The scheduling clock and worker were real.

* 17 normalized records yielded 16 journal entries and one explicit MISSING_REFERENCE disposition. Seven automatic admissions yielded 14 certificate-topic copies and seven captured cuts. Three cuts lacked constituents and eligible mid IV. Two lacked provider-qualified spot. Five ineligible chains and 18 related contracts remained visible. The other two covered all eight expected contracts. Different counts of early incomplete cuts are possible because of the two-second wall-clock schedule.
* The worker used independent synthetic simple-rate and annual-effective dividend curves at one and 30 days. Six contracts used carry-derived fixed F and Black-76. Two at the later expiry selected BSM when no exact proxy was available. Three matched strikes produced an aggregate forward and dispersion. A single strike supplied only its own band. The explicit exact-future proxy, maturity mismatch, last-trade clock and provider comparisons ran separately in worker tests.
* [Independent comparison](checks/financial.py) matched all seven chains and 26 contract payloads in committed Kafka and PostgreSQL. Five populated summaries carried 15 provider frame identities. The cold process reversed and duplicated the seven captures and reproduced all 33 outputs with only the permitted execution time difference. The application also restarted during correction processing.
* Two corrected windows had (close, volume, OI) of (105, 5015, 7) and (105.05, 45, 0). Six physical notices became three source identities. The seven revision records included withholding, separately approved recalculation, withdrawal and quarantine. The QFAE-02 seven-state rate, dividend, model, forward, spot and withdrawal sequence also passed in the topology driver. That sequence does not require or simulate real curve-provider access.
* [Reference comparison](checks/references.py) matched 17 ordinary and three wide messages against original SQL wire, body and typed reference. There were ten FULL, two LAST_PRICE, one OI_ONLY, one DISCONNECT 806 and three sides per specialist capacity including shrinking bids. Exact comparisons covered 260 source/path pairs and 3,870 non-null and 92 null occurrences in this subset. The observer separately checked 128 typed numbers, 153 clock labels, ten books with both sides, price-less zero OI and three wide books carrying 4,294,967,295 units. All 20 carried NO_DATED_LINK in the deliberately unlinked application plan. Distinct wire evidence survived. No production analytical authority followed.
* The independent R2 Members checker read six hybrid references, including the extra equity outside forecast scope. The NIFTY option had Dhan price 100.50 and Kite OI 5,000,000 with its own exchange clock. ProviderProbe kept five configured identities, 11 groups and 55 linked native Dhan fields grouped by economic clock. The separate SwitchWitness checked 23 reads, ten decision identities, ten phases and zero analytical promotions. The price selection replayed across suspension, secondary, heartbeat, recovery, denial and withdrawal without a cross-source delta. Prior replay remained historical.
* A separate synthetic issuer exercised all three pricing choices with explicit grants. The opt-in integration test transacted the synthetic frame, valued six legs with dated fixed F, published one chain and six contracts to an embedded broker, independently consumed committed bytes and projected the results twice to a fresh SQL schema. Synthetic data cannot enter through provider-plan configuration. Split OI and price were tested as separate field decisions. No complete tick was manufactured from them.

## Independent quantitative checks

The [existing numerical method](../VYT-E2E-QFAE-02/methods.md) and original tolerances were retained. The 55-digit comparison used discount products, bisection, discounted lognormal moments and independently differentiated Greeks. Scaled error divides by max(1, absolute reference), preserving absolute error near zero. Repricing at a calibrated IV measures inversion consistency. No price forecast or executable arbitrage is inferred.

| Automatic quantity | Count | Max absolute | Max scaled | Limit |
|---|---:|---:|---:|---:|
| Rate, dividend | 8 each | 7.268e-18, 3.131e-18 | same | 1e-14 |
| Forward INR | 8 | 1.608e-12 | 6.428e-17 | 1e-14 |
| Matched BSM and Black-76 INR | 8 | 4.150e-12 | 3.618e-14 | 1e-10 |
| Bid, ask, mid IV decimal | 24 | 2.232e-10 | same | 1e-8 |
| Premium INR per unit | 24 | 4.218e-7 | 2.813e-9 | 1e-6 absolute |
| Raw derivatives at returned IV | 192 | 6.418e-11 | 1.444e-13 | 1e-8 |
| Half-tick IV uncertainty | 24 | 3.310e-20 | same | 1e-11 |
| Parity bounds and midpoint | 12 | 2.117e-12 | 8.468e-17 | 1e-14 |
| Median and MAD | 1 each | 0, 4.178e-13 | same | 1e-14, 1e-10 |

The 300-case grid had maximum price error 5.116e-12 and Brent versus bisection error 2.318e-9. The 500 surface cases included 200 feasible sets. Irregular strikes had 60 eligible and 60 infeasible cases, with call displacement relative to SLSQP below 2.768e-11. Independent packaged controls covered 72 prices and inversions, 576 Greeks and two expected refusals, maximum scaled error 5.002e-14. Fourteen signed leg sets had maximum absolute error 3.472e-9. The 64-digit oracle checked 24 near-expiry prices and 672 attribution fields within 4.714e-12 and 4.410e-12 respectively. CalendarProbe passed two generations and two effective maturities. PricingNumericsTest retained independent elapsed-time PDE and diffusion checks. Fixed-forward sensitivities use their own coordinate.

## Regression and findings

[Occurrence checker](checks/regression.py) reconciled all 302 previous tests including the original 292 outcomes. The sole existing skip is com.qfae.integration.Service1HistoricalDataIntegrationTest. The new tests are ProviderHistoryTest (1), ProviderPolicyTest (4), ProviderWireTest (4), SyntheticQualificationTest (2) and SyntheticProviderProjectionTest (1). Existing tests in DhanReferenceTest, ShadowFoundationTest and FinancialDiagnosticsTest gained assertions. The clean Maven run took 4 min 48 s. All 95 suites completed, 313 passed, one skipped and zero failures or errors.

| Finding or trial | Result and resolution |
|---|---|
| A. Dhan split delivery | MBDC NativeWire can emit two ordered components for REFERENCE and DEPTH under one component-zero packet key. The previous decoder limited observations to one. It now requires the exact kind pair, common scope, clocks, packet and ordered components. Corruptions and false eligibility are rejected |
| A. Source replacement | The previous basis delta compared provider name but could span a replacement on the same contract. ShadowFoundationTest.basisChangeUsesComparableContractsAndElapsedCutSeconds reproduced it. Topic, instance, master and delivery generation now fence basis, spread and rollover. The same provenance protects attribution. IV cohorts add source lineage |
| B. Conflict and regression handling | The first policy run failed one of 17 because a missing preferred provider obscured a conflict. ProviderPolicyTest.sourceChangesConflictsOutOfOrderAndResetsAreBounded passed in the 27-test rerun. A later negative run also showed that redelivering a regressing candidate after withdrawal could reselect it. Query identity and the last accepted fact now survive withdrawal. Both targeted failures, including the basis control, passed in the 47-test rerun and full clean run |
| B. Synthetic prefix | The initial six-test run failed SyntheticQualificationTest.onlyIsolatedSyntheticIssuerCanExercisePositiveDhanPricing with SOURCE_PREFIX_UNATTESTED. The fixture had not declared its synthetic topic. The corrected declaration passed the 24-test rerun and full verification with broker-proof requirements unchanged |
| Observer setup | A pilot called the reference checker before its file existed. The final run used the completed independent checker. The initial occurrence parser omitted the JUnit Path suffix on PricingRevisionTest. The corrected lookup matched the exact existing identity. No benchmark allowance or test was relaxed |

See [measurements](performance.md), [field extension](field-extension.tsv) and [authority and activation](activation.md) for scope limits.
