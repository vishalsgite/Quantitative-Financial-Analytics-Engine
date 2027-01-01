# Data and event contracts

## Verified private incidents and dated inputs

On the notice reader only, a nonblank `qfae.evidence.notice-publisher` requires
exactly one matching `mbdc.publisher.v1` header. The V32 owner-managed grant
binds topic, publisher, kind, source, issuer, policy, exact stream, independent
receiver and half-open time range. The notice availability and recorded position
must both be in scope. The origin, input position and durable projection prefix
share a transaction. A rejected notice must leave the prefix unadvanced. A
physical retry can prove another position without authorizing a second revision.
A blank configuration preserves legacy intake. Such intake alone cannot close
a verified incident. A topic ACL binding remains an independent deployment gate.

The private receiver reads committed deliveries, then records the UTF-8 wire
SHA-256, exact position, target revision and notice key in `shadow_incident_ack`.
The database attaches its own time and session user. A mismatched scope, wrong
role, pending successor or superseded evidence cannot qualify. Query
`shadow_incident_state` per affected target. Acknowledgement never restores
permissions, changes exchange time or proves consumer business action.
Read [the operator sequence](../verification/VYT-E2E-FINAL-FIX-01/README.md).

Option and future prices must be positive integral multiples of their pinned
decimal tick. Check both correction images and historical bars. Indices use
their separate convention. Keep observations, trades and book state distinct.
For adjacent admissible OI observations in contracts at a dated multiplier
change, attribute quantity change at the previous multiplier, then the lot
effect on current quantity. Report reevaluation and assumption changes separately.
Preserve coverage gaps and signed scenario assumptions. Do not infer trading
flow or a dealer position from an unsigned market total.

## Private historical model decisions

An optional `research.adaptive` block enables model-study-v4 in the private historical worker. Each cut carries a `decision`, its earlier decision revision and the exact temporal validation boundary. The parent capture pins the job, authority, knowledge, approved dataset and correction predecessor. A withdrawal carries no reconstruction. Legacy requests omit the extension and keep their existing wire representation. The policy cannot set the serving pricing model. See [policy, controls and limitations](../verification/VYT-E2E-FINAL-FIX-01/adaptive-study.md).

## PRE-LIVE-01-R1 continuity rules

History readers exclude SUPERSEDED siblings before ranking by the requested knowledge cut. The ranked capture must be COMPLETE, sent and projected with matching bytes. A pending correction or withdrawal blocks obsolete reads. A newly serialized historical position mark writes pnlPerLongUnit before pnlPerSignedLot after its components. The history mapper alone applies that order. Retained bytes and revision determinants stay immutable.

Within a continuous provider generation, a delayed exchange PRICE may enter the audit prefix as LATE_PRICE while the eligible newer economic observation retains its original clock. Receipt, knowledge, continuity and source checks still apply. There is no freshness extension or implicit transfer of counter authority. See [the serialized controls](../verification/VYT-E2E-QFAE-PRE-LIVE-01-R1/clock/).

## QFAE-12 Historical portfolio and research extensions

Optional HistoryBatch.historyShock selects a portfolio-v2 convention. Intervals reference the exact base, from and to bars and one shifted level per economic coordinate. Optional research adds model-study-v1 inside the private reconstruction. Logical cut identity remains separate from revisions bound to parameter policy, dataset, cause, clocks, surface and results. Only eligible completed observation windows supply event outcomes. Preserve v1 portfolio outputs with their original interpretation. See the [QFAE-12 record](../verification/VYT-E2E-QFAE-12/contracts.md).

## QFAE-11 hypothetical portfolios

HistoryBatch and its immutable reconstruction now optionally carry portfolio. The private portfolio-v1 result links policy, scope, definitions, pricing-frame endpoints, logical and calculation revision IDs, exact terms, mark dependencies, current and conditional ledgers, cost evidence and unavailable reasons. The enclosing series digest, predecessor and SQL knowledge history govern supersession. Omit portfolio for ordinary captures and for series withdrawal. The optional descriptive-v2 output adds session opening state and evidence, balance classification and prior-cohort volume. See [field and path tables](../verification/VYT-E2E-QFAE-11/contracts.md). See the [QFAE-11 evidence](../verification/VYT-E2E-QFAE-11/).

## QFAE-10 descriptive studies

PointInTimeVolatility.Result optionally carries latestAction. HistoryBatch.analytics enables private reconstruction.analytics descriptive-v1. Pair indices resolve against the included request. Retrospective excursions stay in evaluationOnly. GammaProfile.nearest is a confirmed crossing, nearestCandidate includes other root candidates. MarketEvidence.Window.population pins comparable scope. See the [contract register](../verification/VYT-E2E-QFAE-10/contracts.md). See the [QFAE-10 evidence](../verification/VYT-E2E-QFAE-10/).

## QFAE-09 independent exchange comparisons

Optional HistoryBatch.exchange is absent by default. reconstruction.exchange carries exchange-study-v1 cuts, input fingerprints, branch outcomes, strike and member rows, correction-aware comparisons and statistics. Resolve lineage through the parent digest and original. No exchange payload on withdrawal or ordinary requests. Synthetic BSE and stock references have no serving contract. See the [QFAE-09 evidence](../verification/VYT-E2E-QFAE-09/).

## QFAE-08 advanced sensitivities and dated scenarios

Optional calibration detail higher, optional request exposure and reconstruction exposure are additive. advanced-variation-v2 includes exact priorRevision on adjacent IVs and WINDOW_FILL or IRREGULAR_HORIZON movement states. Preserve the V28 capture digest, revision and original knowledge cut. A withdrawal has no optional workload. See the [QFAE-08 evidence](../verification/VYT-E2E-QFAE-08/).

## QFAE-07 variation and private surfaces

Optional advanced request and reconstruction.volatility retain the immutable V28 parent, independent observations, chronological variation, compatible contract IV histories and fit status by cut. chains[].evaluationOnly remains isolated. ChainCutAnalytics.Summary.matchedPositions is omitted without complete matched proof. See the [QFAE-07 evidence](../verification/VYT-E2E-QFAE-07/).

## QFAE-06 observed liquidity and field continuity

Bucket.origin.logical is a stable contract and time slot. Bucket.id is a semantic v2 revision over current evidence and direct dependencies. Retain the immutable parent digest for exact capture identity. Consumers of older payloads must treat missing origin as v1. Optional reconstruction.liquidity reports per-lane points, trade classifications, evaluation-only responses and matched comparisons. See the [QFAE-06 evidence](../verification/VYT-E2E-QFAE-06/).

## Optional positioning-v1

With positionRules, a compatible Changes record may carry positioning. The outer leg, source, baseline, carry, prefix and revision retain provenance. Missing rules preserve the previous wire shape. Historical policy.positioning requests a versioned reconstruction.positioning report with ordered cuts, baselines, membership, instrument, chain, expiry and futures metrics. Source bar IDs resolve to physical records through V28. OI is outstanding at the endpoint. Volume is a flow or separately qualified session counter. Use the [policy and eligibility matrix](../verification/VYT-E2E-QFAE-05/run.md).

## Private history v1

HistoryBatch captures pinned revision, quality, constituent and query responses, calendar, binding, approvals and independent local candle decisions. Kafka key and body on request are the series UUID and SHA-256 digest. Result key is that digest. Result JSON carries view, predecessor, cause, revision, market and knowledge cuts, disposition and bounded reconstruction. A WITHDRAWN payload has null reconstruction. Consumers select one view and never fall back across a withdrawal. See the [wire and SQL contract](../verification/VYT-E2E-QFAE-04/run.md).

## QFAE-03 private evidence

The optional provider plan adds financial, decisions, providerPlan, providerMode and consumerReceivedAt to the retained Dhan JSON evidence, preserving the original wire, body and physical positions. Dhan REFERENCE and DEPTH have ordered two-component forms. A paired book retains price separately. A previous OI is never a current count. A private chain may add providerEvidence with mode, version, policy digest, authority and frame IDs in spot then contract UUID order. The IV cohort can include sourceLineage. Pricing evidence can include vendorDiagnostics. Existing event keys, tables, SQL constraints and serving authority are unchanged. [Field extension](../verification/VYT-E2E-QFAE-03/field-extension.tsv).

## QFAE-02 pricing evidence

A private v2 chain with optional `carryEvidence.pricing` carries the same immutable reference bundle as `carry.pricing` on its contracts. Each populated leg adds `pricing` and each premium can include `detail`. The selected coordinate, actual context observation, market input, optional independent valuation and separately qualified vendor comparison travel with the valuation. The summary may add a diagnostic `parityEstimate` and an `attributionStatus`. When pricing fails the envelope may have a null payload. Inspect reasons and per-member status before using any mark. Older scalar commands omit pricing. A scalar rate and dividend must both be explicit finite numbers.

Cut identity includes the full input bundle. The config hash identifies the worker rules shared by predecessors. The financial bundle hash isolates IV histories within each policy, and the cohort includes the actual model. A policy transition cannot Taylor-expand across coordinates. Corrected financial inputs require certified exact predecessor and cause under the existing revision protocol. Replacement of an expiry, manifest or source generation requires withdrawal of affected old heads and fresh certified evidence for the new scope. No quote update revokes an earlier observation by itself. No external topic or SQL table shape changes.

## VYT-E2E-QFAE-01-R2

R2 retains the existing wire schemas, stores and logical IDs. A required pending cut no longer finishes as WORK_CAPACITY at sixteen waiting cuts. A hard budget failure leaves input unconfirmed. Market cut, eligibility and deadline remain those of the certified request. Replaying previously finished R1 IDs is not a retroactive repair. Rolling evidence owns a snapshot of its incoming page and returns detached JSON. A V27 transitive withdrawal carries the same cause and predecessor requirements as a direct withdrawal. Consumers must apply each immutable revision once and keep unconfirmed positions unresolved.


## Disconnected diagnostic request

ResearchBatch accepts one bounded request with immutable normalized envelopes, event positions, reference generation, matched market and knowledge clocks, admission and solver policies, dated curves and signed lot evidence. The report contains valuations, carry, any vendor comparisons, signed hypothetical repricing, strict expiry slices and adjacent forwardAtm intervals. Only DERIVED supplies annualVariance. UNQUALIFIED_SLICE, CALENDAR, INCOMPATIBLE and INVALID_VARIANCE withhold it. The report ID binds the request and surface version. servingEligible is false. Output creation refuses overwrite. No serving JDBC or broker connection is required.

## Private analytical revisions

Use the version 1 private revision topic only within the pinned deployment. Partition and join by target UUID. Deduplicate by revisionId with byte equality, preserve predecessor order, and withhold on missing links or conflicting bytes. Track the original event or research plan, cause, source position and grant when present, knowledgeCut, calculatedAt and durableAvailability. A consumer cannot observe an event before its own committed receipt. A REPLACE effect is for the named research plan only. A WITHDRAW effect suppresses the named target even when the reason is missing evidence. Every message has liveEligible false. An original chain or contract requires a new independently certified cut for a positive result. Neither transport replay nor a status change grants a lease.

For SQL, use the existing guarded chain and contract readers or shadow_realized_as_of and shadow_research_as_of. Pending causes can make a prior value unavailable before delivery. Read shadow_revision_history for lineage, including superseded decisions. Never serve directly from the append-only source or projection tables.

## VYT-E2E-QFAE-01 private extensions

Use [the source matrix](../verification/VYT-E2E-QFAE-01/05-INPUTS.csv) and [handoff](../verification/VYT-E2E-QFAE-01/27-30-HANDOFF.md) alongside the versioned contracts below. Preserve sourceInstanceId and LAST_TRADED_FALLBACK even when the price is unavailable for exchange-clock analytics. Wire details in Source are optional. ContractDays carry independently known, versioned, half-open calendar intervals. A reviewed replacement never refreshes the latest quote. The new diagnostics and estimatedSurface are private additive fields. Validate calculationConfigHash and start a separate epoch for changed captures.

Each accepted Dhan observation or MBDC notice has one shadow_input_evidence identity. Every committed copy also has a shadow_input_position. Consume the original wire for forensic comparisons. A V23 source notice may invalidate a selected chain head without deleting the old row. Check the as-of authority function, active scope and prefix before use. An absent approved replacement is a withheld value.

## Frozen F.4R upstream handover boundary

The [Service 3 upstream inventory](SERVICE_3_UPSTREAM_CONTRACTS.md) documents the field, identity, scope, cut, availability and authority distinctions for each interface, with review cases and links to the observed evidence.

For offline Service 3 development, use the established MBDC accepted normalized, finalized and corrected candle contracts with pinned Kafka topic identities and exact immutable coordinates. Use private QFAE v2-chain, v2-contract and v2-realized only in an explicitly private fixture or research scope. SQL presence, a current view and a numerically complete result cannot by themselves establish availability at a prior forecast time.

Record original market cutoff, actual knowledge and durable visibility clocks, revision, policy version and the source prefix. When a dependency is missing, stale or withdrawn, preserve its unavailable disposition. After abrupt source truncation, a SQL row with an original missing Kafka coordinate cannot re-create its original source proof. Keep the affected epoch unavailable for production handover. Internal features remain independent of external intelligence. [F.4R upstream readiness](../11-roadmap/NIFTY_SERVICE_1_2_FINAL_QUALIFICATION_REPORT.md#f4r-decision-on-the-december-16-run)

## Restricted live manifest preflight

| Integration surface | Current contract |
| --- | --- |
| Source topics and keys | MBDC publishes `marketdata.ticks.normalized`, `marketdata.candles.1m`, `marketdata.candles.5m`, `marketdata.candles.15m` and `marketdata.candles.corrected` in the Java metadata/payload envelope. Producer key is the canonical UUID where resolved, otherwise the current Java provider-qualified `kite:<token>` compatibility key. QFAE admits supported schema versions and pins original topic ID, partition and offset. |
| Event and knowledge time | Market time comes from qualified wire exchange evidence or the approved candle bucket. Receipt and publication remain distinct. The decoder can resolve for audit on fallback clocks but shadow quote eligibility requires `EXCHANGE_WIRE` provenance. Local observation knowledge time and observed consumer visibility are different coordinates. |
| Sequencing and corrections | Per-partition committed progress and stable source identity survive repartition. The journal keys by upstream event UUID for deduplication. Sequenced authoritative candle corrections preserve original/revised values and exact bucket identity. Missing proof blocks certification. |
| Data coverage | Required active quote fields depend on the calculation. The single-underlying profile requests FULL for both indices and all pinned derivatives. Packet content controls actual availability. Index frames carry no OI, volume or depth, and downgraded or incomplete packets retain their missing fields. The manifest lists reference eligibility, not actual provider subscriptions at each cut. |
| Output and recovery | Legacy publishes external `analytics.*`. Private shadow Kafka emits chain and children under EOS; SQL projection independently checks observed prefixes and eligibility. A future Service 3 serving contract requires explicit approval, replay evidence and stable authority selection. |

Service 1 considers the manifest scope a selection constraint. Service 2 continues to enforce calculation coverage. Both keep the original Kafka source contracts. [MBDC publisher and recovery contract](https://github.com/vishalsgite/Market-Broker-Data-Cluster/blob/main/docs/06-api-contracts/DOWNSTREAM_INTEGRATION_CONTRACT.md#restricted-live-scope-pin)

For `nifty-first`, QFAE accepts the pinned live scope only when authenticated `GET /api/v1/subscriptions/live-scope` on MBDC identifies the active restricted gateway and reports the SHA-256 of the same manifest bytes. This check precedes the SQL epoch pin and Streams startup. It conveys deployment agreement independently of provider authentication, source availability or the usual causal proof. ATM and exact-expiry changes inside the already pinned universe preserve the existing correction, market-time and knowledge-time guarantees. Outside that envelope, MBDC withholds the unpinned subscription target and QFAE continues to enforce declared completeness. Changes to the manifest require a coordinated gateway restart and new QFAE epoch. [Configuration](../09-operations/CONFIGURATION_REFERENCE.md#nifty-first-shadow-deployment)

For the preferred single-underlying deployment, operators must also check exactly one primary and authoritative India VIX context. Both applications enforce exactly one primary and one India VIX context when configured for `SINGLE_UNDERLYING`. The shared file names the policy and the authenticated gateway response echoes it. Generic restricted manifests keep multi-primary behavior. [Cross-service preflight](../09-operations/CONFIGURATION_REFERENCE.md#single-underlying-deployment-preflight)

## Automatic cut admission and retry

Automatic quote demand for each deployed policy and slot belongs to one deterministic shard partition. Existing spot and futures fan-out already delivers that context to the selected shard. An option update on another partition can forward a bounded slot intent to the same owner through the private shard-input topic. The owner records its latest admitted automatic slot in the existing changelog-backed store and writes the admission in the same Kafka Streams transaction. Repeated or older optional intents receive metric dispositions. Ordinary quote knowledge time is set at QFAE ingress. A quote first known after the periodic boundary belongs to a later slot. Explicit requests may still supply advanced evidence for the same cut. Plans, expiry instants, carry, scenarios, quantities, market cuts and knowledge cuts retain their existing identity semantics. This automatic slot policy does not apply to explicit requests or to certified authoritative correction and withdrawal.

Before admission, the shard records the newest observed cadence boundary and a bounded bitmap of earlier observed demand in the existing long-valued store. Each active boundary survives a delayed wall-clock callback while within the 25-second window. Dispatch visits the oldest recorded bit first. A gap with no quote demand opens no cut. A restored legacy trailing value counts as evidence for that endpoint only. The 64-slot window exceeds the deadline at the minimum supported cadence. Evictions beyond that window and expired entries increment the expired-slot counter. Request identity, owner checks and explicit deadlines remain unchanged. Drain workers before rolling back to a binary that cannot read the pending mask.

Marked automatic records in one listener poll may share a broker proof. The broker sample covers the same pinned source, journal, context and shard partition sets. It is acquired at or after every included knowledge cut. Each copy of the proof retains its cut's original knowledge boundary, reference and revision ID. Observation selection still filters on that boundary. References are checked again before publication. A missing visible predecessor, changed topic identity, retained offset gap or incomplete processed prefix prevents certification.

The listener handles at most four admissions per poll. It certifies explicit records before the automatic queue. Consecutive explicit offsets in a single partition can use one broker sample when the epoch, generation, underlying, venue, segment, required shard set, market cut, knowledge cut and deadline are identical. The sample establishes processed positions only. Expiry, carry, authorization and instrument membership stay on the original request. Recheck each managed binding and deadline before publishing its individual certificate or refusal. Samples never cross polls, owner changes or transactions. A pending automatic proof can go behind queued work on the same admission partition, using the original request bytes, a private attempt header and a bounded attempt count. After the deadline, retry limit or invalid evidence, the listener records the disposition. A retry record, lifecycle events, certificates and their input offsets commit in one Kafka transaction. Consumers must read committed. An interruption leaves either the original input or its committed retry available for recovery. The listener validates topic pins and retained admission offsets at partition assignment. SQL projection remains independently durable.

A retry may carry a bounded topic, partition, topic-ID and prior group-position cue for a lagging stage. The cue is a scheduling hint. A retry-only poll can wait for committed progress with a bounded fallback. It discards unusable cues and constructs a fresh proof of every retained stage on every certification. The original cut, deadline, attempt count and authority are preserved. Metrics for successfully acknowledged admission transactions are distinct from proof decisions and unconfirmed publication calls.

## Managed correction replay and attribution lineage

QFAE classifies a rate response with the same series, observation date and effective date and a higher verified revision as a correction when the pinned specifications, expiry session and assumptions agree. A new rate observation with a later effective date follows the existing forward-only path. Ordinary quote updates never provide retraction authority.

Each managed scope also rotates through previously observed rate dates, one per successful refresh, using MBDC's exact-date observation endpoint. Source availability and MBDC retrieval must both precede the requested boundary. A late revision records a scope-specific withdrawal and replacement without moving the current rate head backwards. When older and current observations share IV history, QFAE removes affected samples before replay and retains the newer rate on later market cuts.

The managed reference transaction persists a V17 correction command with the old reference, exact QFAE knowledge boundary and optional replacement carry. The withdrawn reference supplies its stable scope key. The outbox publishes to the existing private `cut-work` topic with the `qfae-reference-revision-v1` header. Only the capture workers and authorized managed reference writer may write this topic. The command has no authority on public or unrelated topics.

The owner can reprice up to 32 retained chain frames inside the five-minute correction window. A correction retains the original option, spot and futures observations and their attested prefix. The prefix keeps its original knowledge cutoff. The chain envelope records the later correction knowledge cutoff. Incompatible reference evidence, missing retained captures and unsafe output can produce a compact withdrawal. A delayed ordinary cut with a revoked reference cannot replace the withdrawal in the task's retained window. V17 withholds eligible analytical as-of heads tied to the corrected reference at or after the correction boundary, including while Kafka or SQL projection is delayed. Earlier queries and observed-prefix reads retain their original semantics. A withheld SQL head can return zero rows. Consumers requiring current eligibility must apply the existing scope and lease checks.

Retained midpoint IV samples must cite both the source chain event and the rate reference before comparison, transfer or merge. When a restored predecessor head lacks `historyReference`, the owner checks the correction's namespace, the exact predecessor capture and its matching live baseline when available. Certified processing stages the scoped sample removals and commits them with the Kafka analytical successor. Restored samples with unknown lineage are excluded even when the original namespace cannot be resolved. Independent evidenced samples and immutable earlier outputs are preserved. The comparison carries exact valuation IDs, `inputRateReferences`, `inputChainEvents` and the evidence digest. Attribution payloads carry `baselineChainEventId`, `baselineCarry`, `baselineValuation` and `currentValuation`. Where a corrected baseline is unavailable the attribution is omitted. Analytical as-of reads fence evidenced dependencies. Current cross-expiry assembly requires all slices to satisfy current eligibility and exact-cut coherence.

```mermaid
flowchart LR
    A[Managed reference acquisition] --> B[PostgreSQL evidence and withdrawal transaction]
    B --> C[Private cut-work acknowledgement]
    B --> D[Analytical as-of reference fence]
    C --> E[Kafka task with retained certified captures]
    E --> F[Atomic successor or withdrawal and task state]
    F --> G[Independent immutable SQL projection]
    G --> D
```

## Candle recovery and daily session evidence

The shard forwards bounded, authenticated covered days when the calendar response revalidates a retained daily window. `VolatilityCutWork` compares closures and changed boundaries with that window's exact session slots. Affirmative contradiction with incomplete replacement evidence publishes an empty descriptive successor linked to the previous event. A later coherent calendar and eligible candles can supersede it. Transport failures and missing calendar rows without contradiction do not withdraw an accepted schedule. Legacy restored worker heads supply admitted session starts and the previous calendar evidence boundary. A newer row for a previously admitted date can withhold that legacy result when its old interval cannot be re-attested. Point-in-time feature eligibility still requires source-prefix proof.

An eligible candle correction with a missing predecessor remains in the shard's changelogged buffer. With candle evidence enabled, the same task transaction publishes a bounded job to the private epoch's `candle-evidence` topic. The read-committed HTTP worker sends the result to the owning shard partition before acknowledging its job. The shard verifies canonical ID, provider, exact bucket, anchor correction ID, sequence and every before image before applying the recovered prefix. Sequence zero can use correction one's stored before image. Outbox evidence carries no inferred original Kafka coordinate or historical knowledge timestamp. Current affected shadow windows with an unresolved slot withhold calculations. Older immutable revisions retain their original knowledge cut.

A daily policy uses `ONE_DAY`, explicit configured annualization, and MBDC's verified session evidence. The owning task also schedules calendar-only checks for retained cuts, with at most 512 watches, up to 16 inspected per 30-second pass and at least five minutes between requests for the same cut. It uses the same private evidence worker, exact market cut and a later knowledge boundary. QFAE checks every intervening calendar date and trading slot, including special and shortened sessions. A later attested closure or closing time that contradicts the cut produces an unavailable successor. An HTTP failure or missing calendar coverage alone supplies no authority to supersede earlier evidence. Daily output carries immutable calendar evidence IDs and candle revision evidence. The existing higher-timeframe source's `ONE_DAY` records must carry exact session boundaries.

## Certified analytical correction and current epoch

A private certified command can carry a RevisionAuthority with a predecessor chain event ID, a SHA-256 digest of independently verified dependency evidence, its earliest knowledge instant and a REPLACE or WITHDRAW action. Only a separately authorized writer to the certified input may assert internal correction authority. Ordinary request and admission topics reject the statement. Broker source fencing is independently required. The cut worker validates that the referenced event is the current retained head for the same market cut, scope and policy. A conflicting or stale predecessor cannot select a branch, and ordinary same-market refresh cannot reactivate an authoritative withdrawal.

Incompatible certified requests carrying the same applied authority digest trigger `CONFLICTING_AUTHORITY_OR_CAPTURE` and withdraw the retained head and its contract children. The previous committed events remain immutable. An independent authority statement can subsequently reconcile the withdrawn head.

A certified correction also reconciles retained cuts whose attribution used the corrected chain as its baseline. The task preserves each dependent's original pricing inputs and either uses the corrected baseline or omits the unavailable attribution. The analytical as-of and current SQL reads withhold dependents that still cite an invalidated baseline while reprojection is pending.

Certified valuation corrections invalidate retained midpoint samples identified by their originating chain event. A corrected pricing calculation can re-admit the original quote once. Dependent comparisons carry `inputChainEvents`, and V18 fences them until repaired. Internal dependency-only refreshes preserve valuation eligibility when the reconstructed pricing itself remains eligible. When invalidating a retained history, QFAE excludes samples created before event lineage was recorded because their predecessor cannot be verified.

The chain and per-contract revisions publish in the existing Kafka transaction. Invalid inputs, deadlines and oversized outputs with a verified predecessor use a bounded compact withdrawal. If the compact record itself cannot be serialized or committed, the input transaction fails and remains replayable. SQL can observe the invalidation only after its chain projection catches up. Downstream readers should check their own committed prefix and current SQL epoch status. The authority applies to one market cut and does not establish that a different future-market cut is a revision of that observation.

V16 requires an explicit active registration for a current scope. An unregistered or inactive epoch or a missing managed head is ineligible. An approved unmanaged scope can use its pinned carry. Historical analytical and observed-prefix reads retain their own boundary semantics.

## Managed reference eligibility and withdrawal

Admission rechecks the currently available managed binding after broker proof. Extending the lease of the same immutable evidence preserves the already-bound original cut and request identity. A different evidence identity, changed assumptions, shortened validity or loss of a live binding withholds certification. The original cut does not inherit the extended lease timestamp. See the [retained-session finding and regression](../11-roadmap/NIFTY_SERVICE_1_2_FINAL_QUALIFICATION_REPORT.md#findings-and-remediation).

Managed bootstrap and refresh use MBDC's authenticated `latest-applicable` lookup with the India market valuation date and an explicit knowledge cut. The result must have been retrieved and declared available by that boundary and published by it where the source supplies publication time. QFAE preserves the retrieval evidence separately from local acquisition and keeps the existing exact-observation-date path for historical corrections. A legacy MBDC deployment that lacks the strict route leaves the managed scope unavailable. Existing stored evidence without the retrieval field is readable. The same unchanged rate can be re-attested with its retrieval clock without treating that clock alone as an authoritative repricing correction.

For opt-in automatic NSE derivatives cohorts, QFAE acquires the recorded MBDC option specifications, a validated INR rate with explicitly continuous compounding, and the expiry session. A lot, tick, token or session mismatch with the pinned cohort withholds eligibility. QFAE records observed upstream timestamps separately from its local acquisition boundary in V14. The live point-in-time cutoff must be at or after the local acquisition. This is evidence of QFAE acquisition, while exact consumer receipt remains unknown.

Reference evidence changes revoke the earlier scope-specific reference ID. The current SQL chain and contract reads check the active lease and rate reference. A durable PostgreSQL withdrawal row precedes its Kafka lifecycle notice. The notice has stage `reference`, disposition `WITHDRAWN`, a Kafka key equal to the projected scope, and request ID `mbdc:<evidence-id>`. Reasons include `REFERENCE_SUPERSEDED`, `REFERENCE_UNAVAILABLE` and `EXPIRED`. Deduplicate by scope and reference ID. Match that ID to the event carry rate reference. A downstream current consumer must also apply the exact expiry carried in each contract payload. The original projection records, as-of selection and observed-prefix evidence are preserved.

V15 assembles current exact-cut term structure only when every requested expiry has the same underlying, venue, observed spot, generation, policy, yield convention and cuts. It uses each expiry's own referenced rate and excludes expired, unverified and unavailable slices. Existing historical V11 reads retain their compatibility rules.

## Candle correction authority and current contract eligibility

MBDC's NIFTY-first committed reconstruction emits existing candle topics for finalized bars and `CANDLE_CORRECTED` for sequenced 1m, 5m and 15m replacements. `COMMITTED_TICK_RECONSTRUCTION` can revise any candle field when the exact prior candle and increasing sequence establish its lineage. A conflicting before image withholds the affected private window. A valid replacement retains the market cutoff, records later knowledge and links to the prior analytical event. Redeliveries use the same event identity. The legacy in-memory realized-volatility series applies the highest received positive sequence per bucket and accepts sequence-less updates for unversioned buckets. [Retained verification](../11-roadmap/NIFTY_CANDLE_RECONSTRUCTION_QUALIFICATION.md)

Recurring normalized quote observations have no upstream retraction or correction operation. A candle correction can revise its own realized-volatility windows when the decoder verifies its bucket, provider and canonical mapping, and the shard matches its before image to the retained predecessor of the next sequence. A sequence gap waits in a journaled, per-bucket buffer of at most 32 observations. The shard emits an explicit overflow disposition. Once the gap resolves, the shard applies the verified candidates in sequence using a knowledge cut at reevaluation. Identical candidates deduplicate. Incompatible equal-sequence revisions withhold affected statistics and publish a conflicting volatility successor.

The volatility worker compares the ordered slot evidence per provider, market cut and calculation policy. A higher verified sequence can change statistics without a coverage gain. Unrelated slots and policies have separate identities. Volatility output remains shadow-only and ineligible for model use while original-source completeness is unattested. This candle authority does not authorize rewrites of quote-based chain analytics or existing IV samples.

V13 adds `shadow_current_contract` with the V12 scope, policy, instrument and exact cut arguments. It returns a current status and eligibility alongside the untouched immutable event payload. It requires parent and child eligibility, withholds at and after exact expiry, and preserves unresolved or tied results as no row. Historical and observed-prefix readers retain their separate semantics. Consumers requiring current eligibility must consult the new result fields rather than interpreting the original payload flag as a current decision.

## Immutable contract outputs and observed prefixes

V12 projects the original contract event from the private read-committed contract topic into `shadow_contract_observation`. Chain and contract projections use separate offset groups and may arrive in either order. The immutable analytical read joins the stored contract event to a unique chain head under the requested policy. The older chain-leg extraction remains available for compatibility. A missing child projection withholds the full contract record. Projection of an identical event is idempotent and conflicting content is rejected.

The observed-prefix read requires the caller's read-committed exclusive Kafka position for the declared topic incarnation, partition, canonical contract, scope and policy. The caller must attest topic identity independently. The result is ordered by analytical cuts inside that observed prefix. A missing boundary, projection lag, unresolved parent, or ambiguous head withholds use. Kafka offsets do not establish when a prediction consumer saw a record in wall-clock time.

The live midpoint comparison now includes a content digest over its policy, target valuation, and exactly the sorted prior valuation samples it compared. The compact input valuation IDs accompany the digest. Contract revision IDs incorporate this evidence digest, and stored predecessor IDs refer to the actual previous contract events. Analytical revision identities still distinguish different eligible inputs and policies. Fresh-epoch replay requires preserved observation and knowledge evidence to be comparable.

## Contract lifecycle and as-of reads

Each accepted chain revision publishes one `CONTRACT_ANALYTICS` record for each expected member, including `MISSING_OBSERVATION` or `UNAVAILABLE` records with no leg. A present leg on a partial cut is `INELIGIBLE`. These states describe that cut and leave historical revisions intact. Same-cut evidence improvements link to the prior chain and to the prior contract event when that member was expected. A newer cut may be unavailable and must not be interpreted as a successful refresh or as retroactive annulment. Revision authority cannot be inferred from a lower coverage count. MBDC candle corrections carry their own bucket-level revision lineage separately from quote snapshots.

The worker validates and encodes the chain and all contract records before forwarding any of them. Kafka forwards, revision state, live IV history and completion are owned by the same Streams task transaction. Record sizes are capped at 512 KiB for the chain, 32 KiB per contract, and 2 MiB for the encoded set. Consumers must use read-committed and deduplicate event IDs. `inputKnownAt`, calculation time, and the two cuts have separate meanings. Exact durable availability remains null. Consumers must resolve the parent chain and apply their own recorded visibility cutoff before point-in-time use.

V10 functions `shadow_chain_as_of` and `shadow_contract_as_of` require scope, policy and exact market and knowledge bounds supplied as epoch-second/nanosecond pairs. Chain reads return up to two tied heads; a tie is unavailable for selection. Contract reads extract only from the selected head, with no fallback on a missing leg. The as-of bound reconstructs analytical knowledge and does not establish historical Kafka or SQL visibility. Each policy is an independent read scope. Consumers must pin their declared policy. V11 composes existing local ATM observations only when every expected expiry has one eligible head at the same exact market and knowledge cut, under the same scope context and carry evidence. It retains ATM origin and existing total variance. It applies no extrapolation or forward filling.

The live midpoint-IV comparison is based on retained exact-contract, same-model, same-reference and same-policy samples. Revaluing a quote preserves one history sample. Regressing market, knowledge or observed-quote times withhold comparison. Sparse histories return insufficient history and a count, without a numeric rank. The sample is eligible only on a causally complete chain with a usable midpoint inversion.

## Contract-level shadow observations and revision reads

The private `v2-contract` topic carries schema 2 `CONTRACT_ANALYTICS` JSON keyed by canonical option UUID. Each available leg of a published chain revision is emitted from the same Kafka Streams task transaction as that revision. It carries the existing leg's strike, side, expiry, venue, contract specification, input, premiums, Greeks and book, plus spot and carry provenance. No valuation is repeated. Its event ID is scoped to the output topic and its revision derives from the chain revision and contract UUID. The chain lineage fields refer to chain events, including supersession. Absent legs have no contract record and are accounted for by the chain's coverage. Eligibility inherits the conservative chain gate. Use read-committed consumers and deduplicate by event ID. These records have shadow authority.

SQL V9 exposes revision heads and two read views over immutable observations. Filter by scope and policy ID. `shadow_chain_latest_revision` returns the newest market and knowledge cut, including unavailable results and all tied heads. `peer_count` exposes equal-cut ambiguity. `shadow_chain_latest_eligible` returns a row only when the current head is both unique and eligible. A later unavailable or ambiguous cut withholds the row rather than falling back. Explicit supersession removes the parent from the read heads without deleting it from history. The existing latest-payload table remains available for compatibility.

## Retained source prefix contract

The causal attestor samples last stable offsets using read-committed broker queries. It waits for the application group to cover the visible source prefix, then samples and waits for the journal, context and shard inputs in that order. Offset gaps from aborted transactions or control records require no synthetic data record. A bounded visible-tail scan produces the required shard data position, independent of trailing control offsets. The attestation checks pinned IDs, partition membership and retained starts across all stages.

The proof applies only to broker-retained data and QFAE's recorded UTC knowledge-time domain. It does not guarantee provider emission or pre-retention history. Restrict the certified topic's writes to the attestor and its internal fan-out path. Ordinary cut requests cannot assert this proof.

A shadow CHAIN_ANALYTICS envelope can pass point-in-time eligibility for a complete configured cohort with applied causal fences, aligned eligible context and selected required IV and quantities. Authority stays SHADOW. Durable availability remains null.

### Realized-volatility source certification

The optional intraday certifier consumes committed `volatility-work` in its own consumer group. The work records the exact original market and observation cuts, configured window policy, selected candle versions and their source coordinates. The certifier uses the shared broker metadata and deadline machinery and independently reads all partitions of the configured 1m, 5m and 15m base topics and the correction topic. It checks the pinned topic IDs and delete retention and samples a fixed read-committed last stable offset for each partition. A stable-end/high-water mismatch withholds the sampled prefix. Control records and aborted payloads supply no revisions. The certifier rechecks retention and topic membership after reading each slice.

Without an authenticated checkpoint, scanning begins at offset zero. V20 stores a bounded source index and verified per-partition continuation positions in the existing QFAE PostgreSQL database. The snapshot and generation are HMAC-bound to the namespace and epoch, and the snapshot pins its manifest and topic identities. A compare-and-set generation and authenticator protect the head from competing replicas. A restored checkpoint permits a nonzero broker start only when its independently scanned prefix covers that start. New tail offsets still require broker verification. Local memory and broker consumer lag supply no durable continuation. A missing, unauthenticated, incompatible or insufficient checkpoint withholds eligibility. A checkpoint records source evidence only. Kafka work offsets and certificate publication retain their independent transaction boundary.

Each sample scans at most 2,048 newly reached offsets. A partial slice stays uncertified and can advance the saved cursor for a later attempt. The listener samples on candidate work, with up to two three-second attempts per poll and a 30-second age limit measured from the request's knowledge cut. If a cold replay needs more slices than those attempts allow, subsequent qualifying work can advance the verified scan. Expired work stays descriptive. Within the seven-day analytical history horizon, identical redeliveries preserve the original source event and consume one revision entry. The 64-distinct-revision bucket guard and the active index budget still withhold unprovable windows. Work before the retained index's history horizon stays descriptive. A certificate traversing a nonzero broker start includes the authenticated checkpoint identity and covered positions.

Every selected candle must match its exact committed source record. For each policy slot the certifier reconstructs the base and every contiguous correction sequence, validates the bucket and provider binding, compares before images and rejects an unseen later head or a conflicting revision. It validates the manifest session and policy independently of task-local applied progress. HTTP-recovered before images can support descriptive windows. Broker certification requires the applicable revisions in the raw candle prefix. The proof covers the sampled, broker-visible MBDC candle sources and their recorded revision chains. Exchange-wide delivery and pre-retention history remain outside that scope.

The private, opt-in `volatility-certified` topic carries the exact work and its certificate. Only the certifier may write that topic. The certifier commits results and lifecycle dispositions with the consumed work offsets. The volatility task links the eligible event to the descriptive revision and rejects a certificate for an older, different head. A late correction or disputed sequence first advances to a new withheld revision. A coherent, independently certified successor can restore eligibility. Existing event identities remain stable for descriptive work and certified redeliveries deduplicate.

The market cutoff stays unchanged. The calculation request retains the input knowledge cut. The eligible envelope's `knowledgeCut` includes the later certification time, and `sourcePrefix` records sampling and certification clocks, pinned partition fences and the revision-chain digest. `calculatedAt` is the worker clock. Durable consumer availability remains null in the envelope and must be observed downstream. The v2 topic remains SHADOW. The existing SQL projection covers chain and contract envelopes. Realized-volatility certification supplies a private Kafka eligibility result and does not create a SQL serving contract or authorize Service 3 consumption. Daily and other unconfigured timeframes retain descriptive behavior.

`futures[].basisChange` contains the signed INR/unit delta and INR/unit/s velocity against the latest compatible prior cut retained by that worker. Its baseline cut, futures trade time and both baseline source observations are explicit. It is null when the comparison evidence fails; it is independent of the older-to-newer-maturity calendar spread within a cut.

V8 accepts an equal-cut repair with an existing predecessor in the same logical scope and calculation policy. A unique successor constraint rejects forks. Old parent replay cannot undo a repair, and a repair cannot replace a newer market/knowledge cut. Event identity is epoch-scoped, while the versioned revision hashes canonical sorted determinants without wall-clock timestamps, deadline or shard-progress diagnostics.

## Batch 4 private chain shadow envelope

This is an opt-in schema 2 `CHAIN_ANALYTICS` candidate. The private `<namespace>.v1.<epoch>.v2-chain` topic is keyed by canonical underlying, exchange, segment and exact ISO expiry instant. The work topic uses the same scope key so consecutive cuts for a scope share a task. `authority=SHADOW` applies to every current result. Point-in-time eligibility follows the retained-source prefix contract above. Legacy authority is separate. The supported consumer fixture deserializes the actual emitted envelope.

`cutoffAt` is the requested market cut, `knowledgeCut` is the availability horizon for selection, and `inputKnownAt` is the maximum known time of the selected dependencies and supplied evidence. `calculatedAt` is a processing clock. `durablyAvailableAt` is null because the producer supplies no post-commit availability proof. Original observation identity, clock and source topic/partition/offset appear in each leg, context and applicable baseline. Scope, cut times, evidence, formula/configuration and input/result determinants distinguish analytical revisions. The event ID is stable for an identical revision within the same output topic and epoch. Kafka retries and the SQL projection use the event ID.

The grouped payload contains contract strike, premiums, spread, midpoint and microprice in INR per underlying unit, decimal IV, unscaled spot-coordinate Greeks, and source-specific inversion status. Vega per point in the gross view scales raw Vega by 0.01. Numeric quantities carried as strings on the leg preserve exact raw i64 values. Published OI is unsigned. Lot conversion requires explicit effective unit evidence, and gross exposure is grouped by option side. A decreasing session cumulative volume suppresses the delta with `RESET_OR_REVISED`. Local surface ATM can be available when `surfaceCompleteness=PARTIAL`. A synthetic run with one call OI of 20 and one put OI of 10 emits observed PCR `"0.5"`, and can still report `SOURCE_PREFIX_UNATTESTED`.

Synthetic excerpt from the contract fixture, with only the coverage fields shown:

```json
{
  "schemaVersion": 2,
  "eventType": "CHAIN_ANALYTICS",
  "authority": "SHADOW",
  "completeness": "PARTIAL",
  "eligibleForPointInTime": false,
  "reasons": ["SOURCE_PREFIX_UNATTESTED"],
  "payload": {
    "coverage": {"expected": 2, "observed": 2, "eligible": 2, "missingShards": 0,
      "sourcePrefixVerified": false, "cohortScope": "CONFIGURED_MANIFEST"},
    "observedOiPcr": "0.5",
    "surfaceCompleteness": "PARTIAL"
  }
}
```

Reusable exact scenario values and attribution model changes are computed per unit in this grouped shadow view. Attribution uses selected second-order terms and labels market calibration at both endpoints. The current path publishes no separate exposure, scenario, attribution or instrument event and sets no supersession lineage. It has no Service 3 runtime consumer.

Capture consumption and private Kafka publication are transactional within Kafka Streams EOS v2. A separate optional read-committed listener writes the immutable event and strictly newer latest projection in one JDBC transaction before listener offset acknowledgement. Replays with the same ID and immutable payload are idempotent, and payload conflicts stop that projection. Rebuild is limited to retained output. V7 and the Kafka transactions establish no cross-system atomicity.

Caller-owned valuation results retain their original knowledge cut. IV history and surface observations carry that cut as availability evidence. Surface composition requires the exact same declared cut, expiry, model, and source within a slice, plus compatible venue and carry reference families across expiries. Parity uses matched venue, segment, expiry and cuts. Observed futures valuation requires an effective expiry instant equal to the option maturity. These checks operate on internal calculation results.

The public legacy volatility snapshot remains a live serving projection. Its regime percentiles reflect bounded in-process arrivals. Its front ATM minus recent RV field remains descriptive across different horizons. Use the point-in-time cohort and matched-horizon APIs for reproducible comparisons.

Prompt 7 keys the private shadow journal by the upstream Java event UUID so one router dedup owner sees a conflicting canonical identity. The routed observation retains the original coordinate and canonical binding. Existing quote-ordering and correction sequence rules remain authoritative after repartitioning; older quotes may now be more visibly outside the bounded history. Progress distinguishes durable receipt from retained shard history. Apply a fresh epoch for the key/fingerprint change. Canonical quality carries the effective expiry instant. Source schema and public analytical topics stay on their existing contracts.

Batch 2's internal result separates observed premiums, repricing against the same calibrated volatility, and independent or assumption-based valuation. The existing legacy theoretical-price field carries the market-calibrated reprice for successful results and can be unavailable in response diagnostics. Failed and zero-limit IVs never enter the existing positive-IV publication path. The v2 publication cutover remains separate.

Prompt 5.1 checks candle eligibility over the entire bucket. A contiguous binding and session must cover it, including the instant immediately before the exclusive end. The dedup window uses recorded S2 availability, while the fingerprint includes upstream timestamp facts independently of local/Kafka delivery. Use a fresh epoch for this change. The shard owner verifies logical placement and context-envelope ancestry. The frozen Rust sidecar publishes a distinct v3 schema to `marketdata.rust.sidecar.live`; it remains outside the Java observation path. [Review dispositions](../11-roadmap/EXECUTION_TRACKER.md#prompt-51-independent-review)

## Batch 1 shadow wire contract

The approved upstream inputs are pinned to MBDC `b71d687e99ec9f610468795cbdced3d20a46358e`. The implemented decoder admits `marketdata.ticks.normalized`, `marketdata.candles.1m`, `.5m`, `.15m` and `marketdata.candles.corrected`; all use envelope schema 1. Frozen source config declares 16, 8, 8, 8 and 4 partitions respectively. Deployment describes actual topics on startup. System, upstream DLQ, and dataset manifest/revision streams have separate responsibilities and are outside this observation topology. [Frozen contract audit](../integration-audit/02_KAFKA_CONTRACT_AND_COMPATIBILITY.md)

A UUID key corroborates the supplied canonical ID. Only the verified `kite:<token>` fallback supplies provider context from the key. Token, source key, event ID, schema, producer instance, trace ID and Kafka coordinates are retained. The validated binding includes its provider, underlying, spec version and derivative descriptors. Exchange, last-traded, upstream ingress, publication, Kafka and S2 clocks use distinct fields. Unsupported provider time stays null. Local known-at establishes S2 availability only. The strict shadow profile admits genuine exchange-clock quotes and closed non-synthetic eligible bars. A fallback quote can be journaled with its quality reason without entering state.

| Topic under `<namespace>.v1.<epoch>.` | Producers, consumers and key | v1 content |
| --- | --- | --- |
| `journal` | Ingress → router, canonical UUID | Plan fingerprint and typed canonical observation. Quote, candle and correction bodies retain their corresponding source fields. |
| `disposition` | Ingress → restricted operational review, source topic/partition/offset | Reason, nullable source ID/schema, digest, reference generation and replay-after-repair indicator. Raw payloads stay in the restricted upstream source. |
| `context` | Router → context owner, underlying UUID | Versioned canonical envelope for eligible spot/futures observations. |
| `shard-input` | Router/context owner → shard owner, `partition\|epoch\|underlying/expiry/bucket` | Observation, routing fingerprint, stage coordinate and context coordinate where applicable. |
| `progress` | All stages → operational/coordination consumers, stage/topic/partition/route | Processed Kafka position, source lineage, epoch and durable outcome. No assertion of exchange event-time coverage. |

Data topics are pre-created, have the same count specified by the plan, and require finite delete retention. Changelogs belong to the stable group `<namespace>-v1-<epoch>`. Every stage commits Kafka offsets with that stage's outputs/state under EOS v2. External persistence and Service 3 v2 are outside these transactions. Duplicates remain in the canonical journal with a router decision. Rejection or unresolved inputs receive a disposition. A correction sequence is local to the canonical contract, qualified provider token, frame and bucket. An original has sequence zero. Missing idle-partition evidence remains unknown for any future coordinated cut.

Store names are `ingress-epoch-contract-v1`, `router-epoch-contract-v1`, `context-epoch-contract-v1`, `shard-epoch-contract-v1`, `source-identities-v1`, `context-latest-v1`, `quote-timelines-v1`, `quote-counts-v1`, `candle-versions-v1` and `route-progress-v1`. The shard prefix is the next position of its own input partition. A route or source offset does not prove complete exchange event-time coverage.


Baseline S1 topics and payloads are frozen. The [wire audit](../integration-audit/02_KAFKA_CONTRACT_AND_COMPATIBILITY.md) is authoritative for field-level source behavior and example fixtures.

## Ingress and S2 Kafka topology

| Source | Handling |
| --- | --- |
| `marketdata.ticks.normalized` | v1 TICK_NORMALIZED, key canonical or `kite:<token>`, nonce envelope event ID and payload token, nullable canonical and provider field absent in common live wire. Validate metadata/payload consistency. Resolve provider from approved channel/master evidence or unavailable status. Use observed exchange/last trade/receipt and timestampSource independently. |
| `marketdata.candles.1m/.5m/.15m` | v1 closed bars with deliberate timeframe routing, OHLC/OI/tickCount and synthetic/closed flags. HTF optional only with verified deployment. Scope synthetic/missing bars as in Prompt 3. |
| `marketdata.candles.corrected` | v1 before/after with correction ID and sequence, conditional operating support. Dedup logical correction independent of envelope nonce and apply monotonic bucket version. |
| `marketdata.system.events`, `marketdata.quality.dlq` | Bare status/quarantine forms. Lifecycle hints and metrics only. Do not treat either as eligible quote input. |
| `marketdata.historical.dataset-manifest`, `marketdata.historical.research-dataset-revision` | Manifest nested schema 4 and bare research revision, both deterministic IDs. Use as discovery hints with REST reconciliation; internal archive topics excluded. |
| S1 REST | Authenticated active instruments, schedule, canonical scoped research data/export, coverage/quality/lineage and point-in-time available rates. Missing evidence emits reasoned quarantine or unavailable results. No cross-service SQL or modification of upstream topics/DB. |

### Proposed S2 topic families

Initial sizing (subject to release benchmark and infrastructure authorization). All S2 data topics enforce ACL and version validation. `<epoch>` suffix is required on explicit partition-map streams after route expansion; v1 here is internal schema, independent of public S3 v2. Group/app IDs distinct by role plus environment and epoch. Use canonical UTF-8 keys with explicit escape-free encoding or schema-defined length prefixes.

| Topic | Key, partitions initially, retention intent | Work/consumer groups |
| --- | --- | --- |
| `qfae.observation.v1` | canonical UUID or provider-qualified unresolved identity only in exception channel. 16, ≥48h plan subject to capacity. | Ingress Streams `qfae-ingress-v1` validates and journals all admitted facts. Routing `qfae-router-v1` keys option facts to partition map, context facts to canonical underlying owner. |
| `qfae.context.v1`, `qfae.shard-input.v1.<epoch>` | 8 by underlying context; 16 by explicit shard partition mapping. Log session/control/reference versions and routed observations, retention ≥ recovery and shadow cut. | `qfae-context-v1` emits admissible context versions/progress to subscribed shards; `qfae-shard-v1-<epoch>` owns local state and recorded scheduling. |
| `qfae.chain-cut.v1.<epoch>`, `qfae.chain-partial.v1.<epoch>` | 8 coordinator partitions keyed underlying/expiry. Cut commands enter through routing; replies include same-cut partial ID and shard/version. 48h planning. | `qfae-chain-v1-<epoch>`; retain expected sets, deadline, immutable completions and correction lineage. |
| `qfae.expensive-work.v1` | 8 by scoped job key; immutable input refs or bounded payload. ≥ job retry SLA plus recovery margin (48h initially). | `qfae-expensive-v1` scaled separately. Large historical job data stay out of Kafka. |
| Managed state changelogs / repartitions | Per app/store epoch. Compacted where appropriate; tombstones retained through max restore time. Configure topology naming and compaction explicitly. | Restore in `read_committed`, preserve transaction window and offsets. |
| `qfae.v2.instrument`, `qfae.v2.chain` | 16 canonical instrument, 8 underlying+expiry/chain scope. Append-only. 7d planning subject to S3 lag/rebuild evidence and disk. | S3 v2 later, S2 query projection groups. Types below. |
| `qfae.v2.dataset-ready` | Dataset ID, 4, 30d planning | Manifest outbox; consumer reconciles via REST. |
| `qfae.quarantine.v1` | Source record identity, 4, 14d planning | Bounded reason codes, source coordinate/hash and restricted replay locator. Separate unresolved retry intent with TTL and audit outcome. |

Transactions include sends and consumed offsets at each Kafka stage via Kafka Streams EOS v2. Consumers including projections use read_committed for S2 transactions, producer ack all with idempotence, version-tested commit intervals starting at 25–50ms, bounded in-flight and delivery timeout, and adaptive batching/compression after measurement. Start interoperable Snappy for S3-facing data if fixtures confirm codec support, compare LZ4/Zstd for internal traffic. No group falls back automatically to an older processing epoch or latest offsets after retained-source loss. Restore committed store state first. On transient failures pause/retry boundedly within healthy poll/transaction limits and resume; invalid input is quarantined durably without endless retry. Durable topic-to-topic progress markers and transactional gates protect handoffs; ordering exists only within partition. Events on different topics are correlated through explicit versions, cutoff and refs. Source Kafka logs store 48h ticks per frozen defaults; the journal aids replay across S2 outputs but cannot recover earlier S1 gaps. Consumer retention expiry is an explicit recovery exception.

Legacy defaults remain `analytics.instrument.pricing`, `analytics.instrument.greeks`, `analytics.instrument.liquidity` and `analytics.options.chain` where deployed. Versioned new topics remove token identity ambiguity. Use shadow S3 fixtures and one active source for each semantic version after consumer acceptance. Dual publication, if required during validation, is to distinct consumer groups or identity-aware consumers with explicit version selection.

## Public v2 envelope

| Field group | Contract |
| --- | --- |
| Identity | `schemaVersion: int=2`, `eventType: enum`, `eventId: UUID`, `logicalKey: string`, `productType: enum`, `canonicalInstrumentId: UUID?`, `underlyingId: UUID?`, `scope: object` with venue, expiry ISO local date, strike decimal, optionType CE/PE and effectiveSpecVersion where applicable. Instrument output requires canonical identity; dataset output uses manifest scope. |
| Time and lineage | `eventAt, cutoffAt, inputKnownAt, calculatedAt: ISO-8601 UTC Instants`, `timeMode: LIVE/AS_KNOWN/CORRECTED`, `inputs: array` of source topic/partition/offset or immutable source dataset/row ref, eventId, source timestamps/provenance and provider/token binding where known. Use `inputManifestRef` with digest for large cohorts. `inputKnownAt` is evidence-based maximum known input time, null if unknown. Publication append time and consumer receipt are separate. |
| Model and revision | `modelId, formulaVersion, calculationConfigHash, referenceSnapshotId, universeVersion, topologyEpoch, sourceDatasetId?, sourceRevisionId?, snapshotId?, correctionId?, correctionSequence?, supersedesEventId?`. References include valuation input values or an immutable manifest capable of exact reconstruction. |
| Quality | `validity`, `convergence`, `freshness`, `completeness`, `origin`, `reasons[]`, `sampled`, `intervalMs?`, `eligibleForPointInTime: boolean`, `coverage?: {expected,observed,eligible,missingShards}`. Invalid vs missing vs unsupported vs estimated explicitly separated. A corrected/stale result cannot accidentally be enabled for as-known joins. |
| Values | Payload discriminated by eventType. Decimal value and price scale/unit explicitly represented (JSON decimal strings for monetary precision), i64 identifiers/counts encoded as canonical decimal strings where JavaScript precision risk exists. Nonmonetary dimensionless double numbers finite only. JSON null if unavailable, never NaN or implicit zero. |

Stable logicalKey = canonical scope + type + mode + cutoff/schedule policy. Immutable eventId derived from canonical serialization of logicalKey, ordered input/revision digest, formula/config/quality contract version and applied correction. Use UUID namespace + versioned SHA-256 derivation or canonical hash-derived UUID, with cross-language fixtures. Retry and runtime time fields excluded from identity. `supersedesEventId` records official correction/recalculation linkage; differences in config create separate series. Projections must reject stale source version using comparator (mode/series, event cutoff, appropriate correction/version), never timestamp-only overwrite or infer order from a UUID. Tie conflicts emit diagnostics.

Initial vocabulary for v2: `validity` = VALID/INVALID_INPUT/EXPIRED/UNAVAILABLE; `convergence` = NOT_APPLICABLE/CONVERGED/ZERO_VOL_LIMIT/OUTSIDE_BOUNDS/UPPER_LIMIT/BRACKET_MISS/NON_CONVERGENT; `freshness` = FRESH/STALE/UNSYNCHRONIZED/UNKNOWN; `completeness` = COMPLETE/PARTIAL/UNKNOWN; `origin` = OBSERVED/DERIVED/ESTIMATED/ASSUMPTION_SCENARIO/UNAVAILABLE. Side IV cells can carry their own status and diagnostics. A correction is lineage plus supersession, independent of quality. Derived latest snapshots carry the requested slot and actual cut, plus intentional sampling policy. Eligibility for point-in-time use requires supported known-at evidence within the requested cut, and is false if any mandatory input is unavailable. Consumers preserve unknown enum values for diagnostics and disallow them for eligibility until supported.

| Event type | Payload fields and units |
| --- | --- |
| OPTION_VALUATION | Model price and intrinsic bases INR/unit, premium quote source, bid/ask/mid and eligible last-trade price/age; per-premium-side IV decimal with residual INR/unit, bracket, convergence; Greek vector raw named model coordinates and unit convention, day/point views optional. Group coherent pricing, IV and Greeks into one result; typed null for unavailable subvalues. |
| FUTURES_ANALYTICS | Maturity/leg refs, spot, observed futures and parity/theoretical forwards (INR/unit or points), basis/relative/annual simple/log carry and spread/roll context. |
| REALIZED_VOLATILITY / IMPLIED_SURFACE | Series/window/cadence, sample count, variance vs annual vol and units, overnight coverage; surface expiries, strikes or log-moneyness, forward, observed or estimated variance points and diagnostics. |
| CHAIN_ANALYTICS | Sealed generation/cut, covered/expected universe, strike/expiry summaries, quote/IV status aggregates, OI/volume units, PCR and straddle summaries. Bound payload; paginate/manifest large strike grids. |
| MICROSTRUCTURE | Quote values, depth count, spread/mid/microprice and relative spread/imbalance, age and volume baseline status. |
| EXPOSURE / PREMIUM_ATTRIBUTION | Gross named exposure convention, optional explicit signed scenario ID; exact model and Taylor change, components, market change and separate residuals, currency per unit and optional verified lot scaling. |
| ANALYTICAL_DATASET_READY | Dataset and revision IDs, input pin list or manifest, time mode, coverage, immutable part checksums, createdAt, eligibleForPointInTime flag and authenticated discovery URI. Zero row count explicit. |

## Storage ownership, lifecycle and reads

| Data | Authority and reason | Retention and shape |
| --- | --- | --- |
| Live admitted facts, context, owner history | Kafka observation/route logs + compacted changelogs; local stores materialize owner views | Proposed 48h hot journal starting point, bounded clocks/windows and expiry tombstones. Source references within retention or captured manifest for reproducible longer storage. Recovery from logs, no Redis lock. |
| Published live output | Kafka durable result log; at-least-once projection into S2 Timescale keyed by immutable event ID/time and scoped indexes | User-facing history sampled to declared cadence and quality. Proposed 7d Kafka, 30d hot S2 query projection pending budget and retention approval. Long-term selected datasets in Parquet. No per-CDF outputs or every-scalar long-term storage. |
| Latest queries | Redis optional latest + sequence comparator and bounded TTL; DB projection or unavailable on miss | Cache per scope/family, session/day TTL candidate; exact reproducibility from durable references. No unauthorized overlap with S1 or S3 namespaces. |
| Configuration, leases, history and catalog | PostgreSQL S2 schema. Isolate ACL, pool, statement timeouts, storage quotas, indexes on jobs/status/lease and dataset/revision | Persist sealed manifests and versioned configs, immutable versions; archive policy approved before deletion. |
| Historical results | S2 Garage bucket Parquet objects and sealed PostgreSQL manifest, immutable files | Partition by dataset/revision, date range, product bucket as justified. Start 128 MiB target with row groups and weighted coalescing; preserve schema, checksums and compressed file sizes. Conditional S2-owned Iceberg if scan/version requirements justify it. |

Batch output PostgreSQL transaction seals manifest and enqueues dataset-ready outbox; publish only after objects confirmed and visible. Stale leases cannot finalize a part. An upload followed by failed commit leaves inert staged parts for audit/approved cleanup. Historical offset and live Kafka transaction never claim distributed atomicity with SQL/object storage. Projection upsert and idempotent receipt are one DB transaction, then offset durable-prefix commit; timeout ambiguity resolved by lookup/retry on same ID.

Required APIs are existing latest analytics/chain/liquidity reads, optional latest surface read after P1, `POST /api/v2/analytics/replays` with idempotency key and bounded cohort, job status/cancel, dataset revision discovery and bounded Parquet export/read. Initial JSON page max 200 and no bulk REST; asynchronous download metadata contains expiry and authorized scope. Role-based service credentials separate readers, replay submitters and operators. Health probes report dependency and restore status without secrets. Read-only cohort discovery and redacted diagnostics are bounded. [Recovery and tests](TESTING_STRATEGY.md).

## QFAE-12A and QFAE-13

MBDC mbdc-archive-v2 binds the metadata, sorted parts, page hashes and reviewed evidence. mbdc-authority-v1 pins an issuer journal. mbdc-fields-v1 holds original observations. The opt-in request is a digest of manifest, journal, optional fields and calculation. The private-history-v1 result adds authority only for that mode. The model-study-v2 nested result adds per-portfolio status. No public consumer, topic or execution authority is added. Corrections require a successor digest and later knowledge, with original input files retained for deterministic replay.

See [input evidence](../verification/VYT-E2E-QFAE-12A/) and [workload results](../verification/VYT-E2E-QFAE-13/).

## 13-R1 and 14

Private history retains its digest, predecessor and existing topics. The authority envelope can include optional prices using exchange-last-private-v1. Empty native withdrawals fence the matching depth capability. The separate qfae.private.analytical.v1 document allows approved observations, qualified bars and linked inversion diagnostics. Mixed and retrospective sections are digest references. Both downstream activation flags are false. An unprojected successor prevents fallback.

See [recovery and capacity](../verification/VYT-E2E-QFAE-13-R1/) and [private contract](../verification/VYT-E2E-QFAE-14/).

## QFAE-15 offline review

The private v1 reader now enforces dependency types, cut and valuation consistency. The opt-in v2 envelope adds named scalar values and missing reasons. Receipt requires re-reading the committed and projected parent, comparing the entire payload and matching its predecessor. A status or gateway receipt never confers coverage.

See the [consolidated decision and evidence](../verification/VYT-E2E-QFAE-15/README.md) and [private contract](../verification/VYT-E2E-QFAE-15/contract.md).
