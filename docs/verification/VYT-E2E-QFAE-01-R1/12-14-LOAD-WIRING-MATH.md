# 12 · Load and required financial work

Each timed input is one synthetic observation. One journal position and two shard decisions per identity were required in the timed topology. There were no scheduled chain cuts, SQL valuation writes or independent trading entitlements on that route. ShadowLoadTest reads committed results and verifies event, route and payload correspondence. [The advancing variant](checks/advancing.py) also checks economic time, depth and cumulative counter resets. Each offer interval was approximately 60 seconds. Deadline is 90 seconds **after** the offer. A complete pair includes both decisions.

| Workload | Offered and journaled finally | Journal at end of offer | Paired at end of offer | Peak outstanding pairs | Paired by deadline | After drain | Drain seconds | Outside history IDs | End-to-end pairs/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Previous QFAE-01, fixed | 60000 | 50165 | 28055 | — | 52396 | 60000 | 97.833 | 27004 | — |
| Unmodified repeat, fixed | 60000 | 51224 | 32261 | 27739 | 60000 | 60000 | 62.379 | 26407 | 490.3 |
| Development, fixed | 60000 | 48351 | 25087 | 34919 | 47524 | 60000 | 136.638 | 28575 | 305.1 |
| Candidate, fixed | 60000 | 48651 | 24625 | 35391 | 49873 | 60000 | 117.355 | 27596 | 338.3 |
| Advancing 300/s | 18000 | 17470 | 16117 | 1935 | 18000 | 18000 | 5.845 | 2306 | 273.3 |
| Advancing 1000/s | 60000 | 46503 | 24596 | 35404 | 49155 | 60000 | 117.807 | 27472 | 337.4 |

**T23 FAIL**. The candidate missed the unchanged deadline on both 1000/s runs. The fixed and advancing results respectively had 99,771 and 98,592 shard decisions at that deadline. Observed p99 route lag was 117.726 s and 118.199 s. Eventual confirmation reached all 120,000 decisions in each run with zero unexpected identities and zero pending. The deadline misses are recorded as failures even after successful reconciliation. The sustained runs preceded only the disconnected term diagnostic and a formatting edit. No throughput inference from the short clean-build gate. No new latency objective.

## What happened to 27,004

The retained observer reported 54,008 OUTSIDE_QUOTE_HISTORY and 27,004 distinct IDs with that status on at least one of two routes. Thus both hot replicas declined each of those identities on arrival. In the fixed-time test an ordered key at or below the oldest retained row after the first 32 stays outside. Later evictions of previously admitted rows are a different disposition. All 60,000 journal identities and all route pairs eventually existed. The old log does not enumerate the 27,004 UUIDs. Two still earlier attempts have no confirmed final drain. No inference about missed live valuations follows from those historical aggregates.

## An actual missed leg

A different, executable obligation did fail. The earlier CE required by a valid past market cut disappeared after 40 newer prices. The fix protects admissible evidence for the configured cut and comparison horizon and aborts the input transaction at the configured hard limit. It never silently expands the limit. The journal-only workload retains its bounded history policy. [HotCuts](checks/HotCuts.java) separately exercises 11 mapped contracts, 48 advancing timestamps and two distinct updates at each timestamp. It verifies all 1,056 identities and both expiries. Of 192 submitted requests including retries there were 96 unique diagnostic results with 384 matching leg selections, economic times, OI, volume and bid quantities. This is topology evidence. Real worker admission under the full simultaneous backlog, correction, restart, multi-instance and expiry-crossing mix remains unquantified.

## Kafka process interruption

[Backlog](checks/Backlog.java) uses the same deterministic population and the final packaged classes on a fresh KRaft broker. It forced worker exit after 572 acknowledged source inputs, with a previously witnessed prefix of 88 journal rows. The replacement used a different empty state directory and the same topic history. Independently confirmed 1,056 exact journal identities and 3,552 unique stage/coordinate/route positions, including 1,152 shard dispositions. The count recovered from the interrupted transaction cannot be inferred from the prefix alone.

* Limiting the **test sender** to 12 logical requests before observing the next results led to 192 dispatches, 96 distinct diagnostic results and 384 correct matched legs. The reader verified every market second, expiry, leg population, volume, OI and bid quantity and checked again for duplicate effects.
* An initial unrestricted burst failed the result-only expectation of 96, with 34 results. An independent committed reader found 62 REJECTED / WORK_CAPACITY. The coordinator caps simultaneous pending work at 16. Repeating in overload mode with per-request reconciliation produced 33 results and 63 explicit capacity refusals. All 96 IDs had a unique terminal disposition. The 134 leg selections in the emitted results matched. Completion under that burst is **partial**. Retrying the same ID does not convert a recorded refusal into a successful calculation.

An additional overlap run assigned seven Kafka partitions across two active worker JVMs. After 572 acknowledged inputs the first worker was terminated. The group reassigned all seven partitions to the survivor. At the 45th distinct cut another JVM joined. The admin reader confirmed two nonempty disjoint assignments during cut processing and again at drain. The independent reader still matched 1,056 event IDs, 3,552 unique progression records, all 96 logical cuts from 192 dispatches and all 384 positions. No refusal or extra effect was observed under this paced diagnostic mix.

The diagnostic admission policy withheld serving authority throughout. These checks do not establish production deadline compliance or guarantee automatic recovery of a refused valuation. No admission threshold, capacity bound or production scheduling rate was changed for these tests.

# 13 · Analytical wiring

[Requirements](03-REQUIREMENTS.tsv) records 18 functional and 32 mathematical groups. The earlier 64 work items were specified in these ranges. No separate canonical list of 64 numbered definitions was located.

| Previous range | Connected workflow and boundary |
|---|---|
| 01–08 | MbdcObservationDecoder and ReferenceSnapshot feed private ShardHistory. SourceLedger stores Dhan reference data and notices. Hybrid reference qualification stays separate. |
| 09–16 | AlignedOptionValuation prices BSM or fixed-forward Black-76, solves Brent IV and evaluates all eight model-coordinate derivatives. ResearchBatch adds an explicit request with pinned curves. The packaged shared-broker example used BSM. |
| 17–24 | ChainCutAnalytics and ChainDiagnostics use expiry membership, numeric strikes, moneyness, matched OI, PCR, pain, concentration, comparable quantities and qualified exposures. A missing baseline cannot yield a volume delta. No signed dealer inference. |
| 25–32 | LiveIvHistory and PointInTimeSurface preserve raw marks and strict diagnostics separately from constrained estimates. ResearchBatch connects strict adjacent maturities. RealizedProjection and RevisionQueue use dated volatility windows. No automatic cross-product requalification. |
| 33–40 | Kite depth enters chain book fields. DisplayedBook and vendor diagnostics accept qualified diagnostic requests. DhanReference retains independent side clocks and native evidence. Dhan observations lack production analytical authority. |
| 41–46 | PremiumAttribution and LegDiagnostics reprice signed, matched legs under explicit shocks. Hypothetical changes and vendor comparisons are disconnected from serving. |
| 47–56 | HistoricalReplay, SourceLedger, ProjectionProof and V24–V26 preserve evidence, affected plans and immutable withdrawals. Missing source continuity prohibits recovery. |
| 57–64 | See [acceptance](15-ACCEPTANCE.tsv), [reproduction](17-18-REPRODUCTION.md) and the [packaged path](04-OPS09.md). |

The disconnected route requires a complete explicit JSON request. It does not upgrade a diagnostic into an operational publication. Rollover across independently qualified expiry populations, vendor comparisons, VIX vintage matching and IV versus RV have narrower evidence than per-contract live marks. There is no blanket assertion that every financial method has a continuously published stream.

# 14 · Mathematical controls

The original controls use 300 pricing executions, 252 distinct combinations, 2,400 derivatives, 300 inversions and 500 grids with 3,000 CE/PE quote pairs. Fixed-forward and spot-coordinate Greeks retain their own units. [Projection controls](checks/projection.py) add actual irregular strike distances, seven strikes, uneven spreads, non-flat volatility, five maturities and rate variation. An independent linear feasibility oracle and SLSQP projection found 60 feasible grids and rejected 60 empty ones. Maximum absolute difference from the constrained price optimum was 2.77e-11. This checks finite grids with fixed qualified forwards only.

At spot 100 and zero carry, a matched ATM premium p implies total variance 4 Φ⁻¹((1+p/100)/2)². Across seven days the 5 and 6 controls imply annual forward variance 0.36154024644878674. Moving the far premium to 4.5 creates a calendar inversion. ResearchBatch keeps the 12 valuations and reports CALENDAR without a forward variance. It requires qualified adjacent strict slices. No bridging a missing wing or substituting a fitted ATM for an observed premium.

The original 300 priced cases had maximum absolute error 5.116e-12. The largest absolute derivative difference was 4.657e-10. All 300 inversions converged, with maximum absolute IV difference 2.318e-9. Of the 500 grids, 100 exact and 100 rounded were feasible. The 100 outside-parity, 100 inconsistent butterflies and 100 stale cases did not acquire fitted ATM marks. Maximum differences against the independent grid control were 1.102e-9 in fitted IV and 1.763e-12 in fitted call price. Rounded ATM mean and maximum absolute errors were 0.000561 and 0.002323 percentage points for this synthetic population. The original strict diagnostics remain visible.

[structures.py](checks/structures.py) used a separate total-volatility bisection to reprice 14 signed combinations through the packaged command. It checks signed units, original premium, delta, shocked value after a one-day and one-point move, exact model change and a frozen delta-neutral counterfactual. Both expiries are repriced at their own remaining maturity. Long and short straddles, strangle, verticals, butterfly, iron butterfly, iron condor, calendar, diagonal, ratio, synthetic forward, box and risk reversal all matched. Signed premium error was zero. Largest delta and shocked value differences were 3.222e-10 units and 3.472e-9 INR respectively. All reports had servingEligible false.

[coordinates.py](checks/coordinates.py) uses 50-digit arithmetic on four matched spot and fixed-forward requests over two expiries, three strikes, CE and PE, and three sides at zero carry. The two coordinates intentionally agree in price and differ in rate sensitivity. Separate JVMs reproduced all four parsed results with their logical IDs. Independent pricing, inversion and differentiation covered 72 marks and 576 derivatives. Maximum scaled discrepancy was 5.01e-14 or less. Substituting the wrong maturity and refreshing receipt alone on a stale last trade both failed without emitting a result. These checks are additional to the original population.
