# Service 3 upstream handover inventory

This is the frozen upstream contract inventory. Pipeline A consumes internal market data and analytics. Pipeline B will consume future Service 4 intelligence. Pipeline A must function without Pipeline B. No feature-service code or upstream contract changed in F.4R.

## Authority and use

| Stream or store | Authority and suitable use |
|---|---|
| MBDC normalized Kafka and finalized/corrected Kafka | Established live source contract. Use entitled accepted observations and immutable Kafka coordinates for offline work with explicit epoch, cut and coverage. Current crash epoch has a known lost tail. Its retained sealed prefix can be used for controlled research. |
| MBDC TimescaleDB ticks and candle view | Authoritative persistence within its contract, including recovered SQL tick identities. SQL presence alone cannot supply a missing Kafka position, commitment boundary or historical feature availability. Current candle rows must be joined to revisions when building as-of datasets. |
| MBDC historical dataset and archive | Historical catalogue and reference discovery. Query a named Iceberg snapshot and dataset revision for reproducibility. Existing archive wire topics and Flink control streams are internal. Archive ingestion and dataset derivation clocks differ from live arrival. |
| QFAE legacy analytical topics and APIs | Retain their established serving authority for existing consumers. Their schemas and tests remain valid in their own scope. Legacy output is outside this private epoch's qualification and lacks the full live private proof contract. No new Service 3 eligibility is implied. |
| QFAE private v2 chain, contract and realized volatility | SHADOW only. Allowlisted offline/qualification use, conservative feature nulls and explicit provenance. No authoritative production feature consumption until approved. |
| QFAE journal, progress, certifier, work, retry, quarantine, audit and internal Streams topics | Operational evidence only. Use for verified lineage or diagnosis, never as direct feature outputs. |

## MBDC market data contracts

### Normalized tick, marketdata.ticks.normalized

The version 1 MarketEventEnvelope wraps metadata and a NormalizedTick payload. metadata.eventId is a UUID for the emitted event. metadata.canonicalInstrumentId is a canonical identifier when binding exists. Other metadata are eventType, schemaVersion (integer), instrumentToken (long), timestamp (UTC publication Instant), producerEpochNanos (local monotonic reading, not a wall-clock date), traceId and sourceInstanceId. Deduplication in SQL uses a separate deterministic tick_id computed from the canonical accepted tick fields. Reconciliation preserves both that key and the broker topic ID, partition and offset. Provider token is not a durable cross-provider identity. Retain provider, canonical binding version and exact source partition order.

| Payload | Wire values and interpretation |
|---|---|
| instrumentToken | Provider long identifier. Resolve the retained time-valid MBDC canonical binding. |
| lastPrice, averagePrice | Decimal INR per unit under the NIFTY profile. Average price nullable by instrument and provider. |
| lastTradedQuantity, totalBuyQuantity, totalSellQuantity | Nullable integer quantities under the provider contract. No automatic lot conversion. |
| totalVolume, openInterest, oiDayHigh, oiDayLow | Nullable long exchange counts. Volume is cumulative in a session. Zero is kept distinct from absent or unavailable. |
| exchangeTimestamp, lastTradedTimestamp, systemIngressTimestamp | Nullable exchange and trade UTC Instants, and mandatory local receipt UTC Instant. Honor timestampSource and exact provider type. Market time fallback can be ingress with explicit provenance. |
| timestampSource | Clock-origin enum. Exchange-derived, observed and inferred clocks must remain distinct. |
| marketDepth | Nullable bid/ask arrays. Each depth level has price, quantity and orderCount at its own units. Missing fields, unsupported index depth, zero and rejected quality are distinct. |

Cadence is actual committed accepted observations, not a fixed per-second sampling. Point-in-time use pairs event time and trusted system observation with independently witnessed read-committed availability. Kafka CreateTime and metadata.timestamp are producer clocks. Replays retain original market facts and actual later availability. The feature pipeline cannot manufacture ticks for quiet instruments or feed outages.

### Finalized candles and corrections

| Topic/schema | Identity and fields |
|---|---|
| marketdata.candles.1m, .5m, .15m, optional .htf, all version 1 envelopes | Use canonical instrument, provider, frame, bucket start/end, the event ID and source coordinate. Payload has instrumentToken (long), bucketStartTime and bucketEndTime (UTC Instants), timeFrame (enum), open/high/low/close (decimal INR per unit), volume (long accepted cumulative-delta units), openInterest (nullable long), tickCount (integer), isClosed and isSynthetic (boolean), generatedAt (UTC). Scope synthetic/partial explicitly. |
| marketdata.candles.corrected, version 1 envelope | correctionId (UUID), instrumentToken (long), bucketStartTime (UTC), timeFrame (enum), originalCandle and correctedCandle (complete before/after), reason, appliedAt (UTC) and correctionSequence (int). Verify monotone linked sequences and reject conflicts/scope mismatch. Preserve original market bucket and later receipt/knowledge. Idempotence is by correction and immutable Kafka coordinate. |

Configured family cadence follows session-aligned bucket closes and later correction events. Never backdate a corrected last close. SQL current heads and archives need the proper cutoff if used for historical retrieval. Live final verification covered 1m/5m/15m candle heads and linked 1m revisions. Presence of .htf in the enum does not qualify an additional timeframe.

### Reference, archive and quality

Reference master, calendar, contract specifications, pinned carry and yield evidence are resolved to canonical ID and version effective at market and knowledge times. Read instrument, strike, right, expiry/exchange boundaries, lot size/tick size, trading/quality state and input provenance from the actual reference payload and store. Maintain historical reference versions. VIX context is index points, not a generic underlying IV.

Historical candle archive schema 2 has recordId, canonicalInstrumentId, provider, providerInstrumentToken, interval, bucketStartTime, bucketEndTime, open/high/low/close, volume, openInterest, ingestedAt, sourceJobId/sourceChunkId, sourceSystem/schemaVersion, and archiveSequence. Match archiveSequence and canonical bucket coordinate, including revision 0. Publication follows the committed SQL outbox and Iceberg persistence follows a Flink checkpoint. The original archive is for history. It does not establish that a market fact was usable at an earlier time. The observed live archive flow carried ONE_MINUTE only. Historical catalogue topics marketdata.historical.dataset-manifest and marketdata.historical.research-dataset-revision are discovery/lineage; match their versioned revisions to separately verified queries. Quality and system topics are controls, not proxies for missing values.

## QFAE private analytical contracts

Use the configured prefix qfae-shadow<namespace>.v1.<epoch>. The F.4 epoch's prefix was qfae-shadow-niftyf4.v1.live-f4-20261216-01. Outputs are JSON schema 2. Stable fields and the accepted financial conventions derive from the baseline source contracts and mathematical specification. A producer cut's durable timestamp is distinct from broker read-committed visibility and SQL materialization.

### v2-chain

Identity and clocks: eventId/revisionId/supersedesEventId are UUIDs, logicalKey is a string, eventAt/cutoffAt/knowledgeCut/inputKnownAt/calculatedAt/durablyAvailableAt are UTC Instants. authority and timeMode are strings, topologyEpoch/ formulaVersion/calculationConfigHash/referenceSnapshotId distinguish deployments and revisions. completeness, reasons, eligibleForPointInTime and expectedContracts explicitly capture unavailable claims. revisionAuthority and carryEvidence preserve linked corrections and aligned reference boundaries.

Summary payload: canonical underlying UUID, exact expiry Instant, exchange and segment strings; coverage counts and source-prefix flags; legs, futures, parity and quote book records. Legs carry contract UUID, strikeInr, CE/PE, spec version, lotSize and tickSize, last traded INR/time, rawOpenInterest and rawCumulativeVolume, valuationQuality, premiums with source, convergence/residual and IV/Greeks; book quotes, depth and imbalance; input and Changes.baseline references with nullable raw deltas and interval. Financial prices and absolute basis/forward are INR per unit. Ratio/carry/volatility are decimals. IV is annualized and raw Greeks use the differentiation coordinates established in the mathematical specification. Quantities use existing raw or explicitly normalized policy units. Exposure and scenario totals retain the unit-reference and eligibility denominator. comparableVolumePcr and observedOiPcr cover selected valid legs within one exact expiry. They do not measure full-market PCR. Parity bands, localAtm, skew/risk reversal and butterfly, coverage, missingRoutes/contracts, attributions and causalPrefix carry their individual validity rather than a universal completeness claim.

Each Input records observationId, instrumentId, provider, topic, partition, exact offset string, eventAt and knownAt. Causal prefixes and immutable output links are needed to replay as of an earlier decision. Automatic pilot cadence was three seconds, subject to admission, references, liquidity, corrections and lineaged readiness. Current SQL view is a serving projection only. Use immutable observations as-of original knowledge, with actual downstream read/commit and withdrawal visibility.

### v2-contract

Schema 2. eventId/logicalKey/revisionId identifies the derived contract revision; chainEventId, chainRevisionId, supersedesChainEventId and supersedesContractEventId provide links; contractId and underlying are UUIDs, exact exchange/segment/expiry define scope. marketCut/knowledgeCut/calculatedAt/inputKnownAt/durablyAvailableAt are UTC Instants plus calculation version, config hash, reference snapshot and topology epoch. statuses include ELIGIBLE, UNAVAILABLE, INVALIDATED, INELIGIBLE, MISSING_OBSERVATION and WITHDRAWN_FROM_SCOPE. contract, spot, carry and ivHistory maintain metric values, input identity and causal origin. Cadence derives from each relevant parent. The payload is a projection without a second valuation; changes in scope can withdraw a previously eligible contract.

### v2-realized

Schema 2. Envelope uses UUID eventId/revisionId/supersedesEventId, logicalKey, SHADOW authority, cutoffAt/knowledgeCut/calculatedAt/durablyAvailableAt, reference snapshot and policy/config/epoch. Request window holds canonical instrument UUID, provider, dataset revision, reference generation, windowId, timeframe/basis, market and knowledge cut, exact expected slots with UTC start/end/sessionId, and periodsPerYear. Payload status and coverage pair actual revision IDs and matched slots with bar/return counts; closeToClose, parkinson, garmanKlass and rogersSatchell hold annualVariance and annualVolatility as decimals. intradayRealizedVariance is the unannualized sum of squared returns. Nullable Yang–Zhang and daily eligibility are separate from the approved private intraday boundary. inputs, sourcePrefix and calendarEvidence hold the independent broker fence, known clocks, correction chain and exact topic positions. Eligibility requires verified source prefix and valid complete policy window. Descriptive complete values remain noneligible until verified. Missing coverage stays unavailable. Live Kafka is the applicable private serving contract; there is no volatility SQL projection. Live 1m/5m/15m were observed; post-crash continuation and public authority remain unqualified.

## Existing analytics and feature timing

Legacy configurable topics include analytics.instrument.pricing, analytics.instrument.greeks, analytics.instrument.liquidity, analytics.underlying.volatility, analytics.options.surface, analytics.options.chain, analytics.futures.analytics and analytics.quality.events. The existing versioned analytics event envelope, domain schemas and REST and SQL access govern their authorized consumers. Observe separate pricing, Greeks, liquidity, term/surface, chain, futures and quality history. They were not promoted or newly certified through F.4.

The legacy version 1 envelope uses metadata.eventId and analyticsRunId (UUID), eventType and schemaVersion, provider instrumentToken (nullable long), underlyingSymbol (string), marketAsOfTimestamp and calculatedAt (UTC Instants), sourceEventIds (UUID array), instrumentMasterVersion, modelVersion, configurationVersion and publisherInstanceId. The payload pairs analytics with quality and an optional versioned instrumentIdentity. The processing event time and market-as-of clocks do not encode the later consumer availability time. Use actual downstream commit and projection evidence where the consuming contract requires it.

| Legacy route | Observed source definition and feature limits |
| --- | --- |
| analytics.instrument.pricing | Publication facade forwards PricingResult, including model, theoretical and market prices in contract INR units, input price source, IV decimal, convergence and iteration evidence, vega and no-arbitrage bounds. Preserve nullable IV rather than forcing a number. |
| analytics.instrument.greeks | Publication facade forwards GreeksCalculationResult with calculation status and the configured scaling policy. Join it with its occurrence-level market and reference scope. |
| analytics.instrument.liquidity | Publication facade forwards LiquiditySnapshot with book quality and the source window. Do not infer valid depth from a missing or stale book. |
| analytics.options.chain | Publication facade forwards OptionChainSnapshot with expiry scope, chain completeness and source event references. Missing strikes remain missing. |
| analytics.underlying.volatility, analytics.options.surface, analytics.futures.analytics, analytics.quality.events | Configured topic resolver destinations. A configured destination is insufficient evidence of runtime publication, retention or private-cut authority. Consult the actual active publisher and payload model before any inclusion. |

Inspect the [version 1 wrapper](../../src/main/java/com/qfae/publishing/model/AnalyticsEventEnvelope.java), [metadata](../../src/main/java/com/qfae/publishing/model/AnalyticsEventMetadata.java) and [publication facade](../../src/main/java/com/qfae/publishing/service/AnalyticsPublicationFacade.java) for wire details. The F.4 verification governs the private path and does not confer any new legacy publication qualification.

Pipeline A should keep causal feature snapshots by market cutoff, knowledge cutoff, first durable arrival and consumer observation. Use a configured horizon from about one minute to one trading day. The approved pilot cutoff-age formula is min(10 seconds, H/4) for quote-based horizons. Missing and unsupported stay missing, record stale status separately, and never import later corrected or reconstructed knowledge into earlier research or labels. Maintain entitlement and source/policy identity. A failed audit prefix or scope withdrawal suppresses current eligibility. Pipeline B may later join external signals as-of an independent clock. Neither Pipeline B nor forecasting is needed for internal market features.

## Contract review cases

| Contract | Review case and expected downstream handling |
| --- | --- |
| Normalized MBDC ticks | The same price, cumulative volume, OI and exchange millisecond can carry distinct quantity or depth. Inspect schema and canonical IDs. Retain both accepted events where the provider fields differ. |
| Closed candles and corrections | A linked late 1m correction must preserve the original bucket and become visible only at its actual known/availability point. Exclude source gaps, incomplete windows and synthetic bars when a feature policy requires complete observations. |
| Chain and contract authority | Join by immutable event/revision IDs. Keep withdrawal and stale scope as missing. A surviving SQL projection alone cannot validate a truncated Kafka coordinate or reopen a withdrawn claim. |
| Realized volatility | Require the policy scope, exact candle revisions and certificate; distinguish complete arithmetic from independent certification. Private 1m/5m/15m certification was observed. Daily and post-crash positive recovery were not qualified. |
| Legacy outputs | Respect their existing consumers and external authority. This review does not extend their lineage guarantees to a newly authoritative Service 3 pipeline. |

Further cross-checks are in the [published qualification](../11-roadmap/NIFTY_F4_F4R_QUALIFICATION.md), [source and event contracts](DATA_AND_EVENT_CONTRACTS.md), [mathematical specification](../quantitative-specification/MATHEMATICAL_SPECIFICATION.md) and [MBDC downstream contract](https://github.com/vishalsgite/Market-Broker-Data-Cluster/blob/main/docs/06-api-contracts/DOWNSTREAM_INTEGRATION_CONTRACT.md).

## 13-R1 and 14

The private qfae.private.analytical.v1 schema and isolated reader cover Service 2 evidence custody. The current Service 3 parser expects a different envelope. No activation or parser change. Availability is bounded below by both projections and knowledge. Revalidate later revisions and permissions at consumption. Do not turn section references, subsequent outcomes or risk-neutral probabilities into predictive inputs.

See [recovery and capacity](../verification/VYT-E2E-QFAE-13-R1/) and [private contract](../verification/VYT-E2E-QFAE-14/).

## QFAE-15 offline review

The isolated QFAE v2 scalar witness exercises an ordered local receipt chain. The Service 3 event adapter still expects its separately approved event format. No private file is an active FE input and the model, evaluation and permission restrictions remain binding.

See the [consolidated decision and evidence](../verification/VYT-E2E-QFAE-15/README.md) and [private contract](../verification/VYT-E2E-QFAE-15/contract.md).
