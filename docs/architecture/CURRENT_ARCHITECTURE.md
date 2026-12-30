# Current Service 2 architecture

## Private historical recovery after PRE-LIVE-01-R1

Admission and completion serialize per series. A successful completion retires staged siblings of the same view and predecessor in its transaction. The persisted result remains the replay authority. V31 backfills demonstrable losers and indexes the as-known head. Stop pre-R1 readers and writers before upgrade. An unrelated pending revision continues to fence delivery. See the [upgrade and restart evidence](../verification/VYT-E2E-QFAE-PRE-LIVE-01-R1/history/).

## QFAE-12 Conditional model studies

HistoryAnalytics optionally invokes ResearchStudy using completed bars, exact pricing chains, tape, qualified surfaces and portfolio cuts. Simulation and calibration use request-local inputs and bounded computation. Separate event outcomes remain evaluation-only. Existing private-history-v1 capture, transaction, read-committed projection and predecessor rules apply. No live listener or public topic is added. See the [QFAE-12 record](../verification/VYT-E2E-QFAE-12/contracts.md).

## QFAE-11 hypothetical portfolios

The opt-in history block binds signed hypothetical positions to approved dated terms. PortfolioStudy coordinates the existing chain, sensitivities, surfaces, exchange references and tape, with local caches and bounded payoff, shock, fee, hedge and INR risk calculations. The private history worker persists and replays each approved replacement. Existing live pricing and managed corrections retain their previous boundaries. No FE publication or per-tick grid. See the [QFAE-11 evidence](../verification/VYT-E2E-QFAE-11/).

## QFAE-10 descriptive studies

VolatilityCutWork shares the completed CandleAction kernel with the offline path. The approved HistoryBatch can request a bounded DescriptiveStudy on pinned buckets, pricing, tape, volatility and exposure. Reuse the existing replay worker, SQL checkpoints, immutable outbox and projection. No pair fitting per incoming tick. See the [QFAE-10 evidence](../verification/VYT-E2E-QFAE-10/).

## QFAE-09 independent exchange comparisons

HistoryAnalytics runs optional ExchangeStudy in the existing private historical job, after qualified bars and pricing. IndexReplay, MarketEvidence, IndiaVix and Settlement remain separate from the per-tick path. Captured target publications cannot set the model, index constituents or calculated VIX. The worker keeps immutable originals and checks view, revision, predecessor and series. See the [QFAE-09 evidence](../verification/VYT-E2E-QFAE-09/).

## QFAE-08 advanced sensitivities and dated scenarios

Existing automatic financial calibration calls Sensitivities. HistoryAnalytics adds optional ExposureHistory, Hedge and GammaProfile after aligned pricing and advanced fits. Expensive profiles run only on requested private history jobs. See the [QFAE-08 evidence](../verification/VYT-E2E-QFAE-08/).

## QFAE-07 variation and private surfaces

AdvancedVolatility consumes the approved HistoryWorker reconstruction and the optional tape. SurfaceHistory and SmileCalibration share the existing price, inversion and projection kernels. A certified live route can add matched single-expiry PCR movement. Heavy fit work stays in the bounded private worker. See the [QFAE-07 evidence](../verification/VYT-E2E-QFAE-07/).

## QFAE-06 observed liquidity and field continuity

HistoryBatch may pair separately captured tape evidence with revision-pinned research slices. MarketTape applies ProviderFields, provider rules, reference sessions and side clocks. Liquidity and TradeFlow run within the isolated HistoryWorker. The public server and live chain payload stay separate. See the [QFAE-06 evidence](../verification/VYT-E2E-QFAE-06/).

## QFAE-05 positioning

ChainCutAnalytics optionally applies Positioning.movement to comparable admitted option observations. HistoryAnalytics reuses the same movement rules and attaches bounded PositionChain and PositionFutures reports to the private revision. No additional mutable live state or public topic is introduced. The V28 outbox, input transaction and read-committed projection are unchanged. See [combined results](../verification/VYT-E2E-QFAE-05/).

## QFAE-04 private historical worker

The packaged --private-history entry point reads approved offline revision captures on an isolated Kafka request. HistoryWorker validates and checkpoints through V28, rebuilds HistoryAnalytics and HistoryPricing, then commits the result with the Kafka input offset. A read-committed projector compares the persisted bytes. Earlier cuts remain immutable. The worker owns no live state or acquisition. See [operation and replay](../verification/VYT-E2E-QFAE-04/run.md).

## QFAE-03 provider qualification

After canonical admission, an optional versioned ProviderPolicy evaluates exact instrument and field groups before pricing. Each decision retains the market cut, knowledge cut, separate economic clock, source generation and predecessor. Its reference path operates on retained observations without another mutable current-price store. Service 1 owns acquisition and the broker session service owns login. Dhan and CURRENT_REFERENCE decisions cannot enter the certified analytical stream. The positive Dhan issuer exists only in test sources. See the [authority matrix](../verification/VYT-E2E-QFAE-03/activation.md).

## QFAE-02 private pricing

The certified worker resolves the financial policy once per exact expiry from the captured cut. An optional offline schedule pins dated references, a pricing convention and a model rule. The default remains scalar BSM. The new fields travel inside the existing private chain and contract documents. A consumer can replay a valuation from the selected observations and the embedded carry evidence without an external curve lookup. The broker proof, managed refresh, admission ownership and SQL eligibility boundaries remain in force. See [input policy and independent checks](../verification/VYT-E2E-QFAE-02/).

## VYT-E2E-QFAE-01-R2

Unfinished certified cuts stay in the existing per-task changelog until a terminal decision. A bounded byte budget replaces the sixteen-cut refusal. Ready cuts run as their evidence arrives. The task indexes a bounded set of ordered key pages for recently active instruments. A miss seeks the authoritative store. Page eviction never removes an observation or changes the eligibility window. Maintenance reclaims expired surplus even on quiet instruments. The router forwards the validated journal representation to context shards.

V27 extends private revision discovery and the knowledge-time read fence through recorded parent chains. Reviewed historical windows can recalculate. Unreconstructible affected outputs withdraw. Legacy serving, producer authority and mathematical policies are unchanged. See the [R2 dependency and delivery contract](../verification/VYT-E2E-QFAE-01-R2/10-DEPENDENCY-PROPAGATION.md).


## VYT-E2E-QFAE-01-R1

R1 adds a private dependency index and durable delivery worker alongside the existing certified cut path. Kafka Streams still owns calculations and offsets for live-shaped cuts. PostgreSQL tracks impacted materializations and pinned research windows across source and worker restarts. Revisions cannot refresh quotes or change public serving authority. See the [revision contract](DATA_AND_EVENT_CONTRACTS.md#private-analytical-revisions) and [R1 evidence](../verification/VYT-E2E-QFAE-01-R1/).

## VYT-E2E-QFAE-01 private integration

The [qualified interfaces](../verification/VYT-E2E-QFAE-01/06-08-AUTHORITY.md) use MBDC 938fa0aa. Legacy serving keeps its existing product contracts. Private Kafka Streams uses effective contract-day references and source annotations, independently estimates a paired smile and attaches configured diagnostics. A separate opt-in JDBC projection retains Dhan evidence and market notices. It cannot submit price or trade observations to the Kite route. ProjectionProof verifies retained broker data before resuming each assigned SQL partition. Pinned research replay is a callable batch with independent grants. No live release is implied.

The F.4/F.4R epoch remains ineligible for authoritative recovery. Read [recovery](../verification/VYT-E2E-QFAE-01/20-21-RECOVERY.md) before activating new namespaces.

## Service topology and release boundary

F.4/F.4R exercised the pinned private NIFTY deployment and exposed real committed loss under sudden power failure. Recovered SQL rows do not restore lost source coordinates. Keep this epoch outside authoritative live use. The established production authority remains in place. See the [qualification and power-loss evidence](../11-roadmap/NIFTY_F4_F4R_QUALIFICATION.md) and [Service 3 upstream inventory](SERVICE_3_UPSTREAM_CONTRACTS.md) before using the frozen interfaces.

The platform plan puts quantitative analytics after MBDC and before Feature Engineering. Prediction, strategy and risk remain downstream responsibilities. The deployed engine selects canonical instruments through configuration. The [single-underlying deployment policy](TECHNOLOGY_DECISIONS.md#single-underlying-deployment-policy) selects one primary and India VIX context. NIFTY is the only active development and qualification scope. The initial shape uses one MBDC gateway, one QFAE shadow worker and opt-in SQL projection with its own Kafka groups and database transactions. Historical backfill and research stay on separate MBDC roles. A revision-pinned QFAE historical runner is still future work. Additional workers share a compatible Kafka Streams application and immutable routing epoch once distributed qualification passes.

```mermaid
flowchart LR
    K["Kite market data"] --> M["MBDC live gateway"]
    M --> T["Canonical market-data topics"]
    T --> L["QFAE legacy serving path"]
    T --> S["NIFTY-first private shadow"]
    M --> P["Authenticated manifest pin"]
    P --> S
    S --> D["Independent shadow SQL projection"]
    H["MBDC historical role"] --> A["Archive and revision-pinned research reads"]
    D -. "Future qualified contract" .-> F["Service 3 Feature Engineering"]
```

The legacy path remains the default external authority. The NIFTY-first shadow profile disables the legacy listeners and trigger for that instance. Private chain and contract revisions may be eligible for a recorded cut without being the published Service 3 contract. [Scope and release gates](../11-roadmap/EXECUTION_TRACKER.md) · [Deployment](../09-operations/CONFIGURATION_REFERENCE.md)

## Managed reference control and eligibility

```mermaid
flowchart LR
    A["MBDC authenticated specification, rate and calendar reads"] --> B["QFAE reference refresh scheduler"]
    B --> C["PostgreSQL reference evidence, current lease and withdrawal"]
    C --> D["Bounded requests on existing cut admission topic"]
    D --> E["Causal attestor and Streams chain worker"]
    E --> F["Atomic Kafka chain and contract output"]
    F --> G["Immutable PostgreSQL projection"]
    C --> H["Current eligibility and term structure"]
    G --> H
    C --> I["Retryable Kafka reference withdrawal notice"]
```

The reference path applies to opted-in configured cohorts. Market triggers retain their normal Kafka scheduling. The MBDC REST reads supply present-day recorded evidence and do not establish historical calendar completeness or broker quote retractions.

## Scoped candle correction flow

```mermaid
flowchart LR
    A["MBDC candle and correction topics"] --> B["QFAE read-committed journal and routing"]
    B --> C["Shard owner validates candle predecessor"]
    C --> D["Kafka changelog retains bounded sequence gaps"]
    C --> E["Affected intraday volatility windows"]
    E --> F["Worker publishes revision or conflict"]
    G["Separate atomic chain and contract transaction"] --> H["Immutable PostgreSQL chain and contract projections"]
    H --> I["Current expiry-aware eligibility and historical reads"]
```

Ordinary quotes follow the separate chain path. Broker snapshots do not carry authority to retract quote-derived analytics; full quote correction lifecycle remains open.

The opt-in Batch 4 shadow lane connects explicit and configured automatic cuts to shard capture, bounded worker calculations, private grouped v2 output and optional PostgreSQL projection. A separate control listener attests retained Kafka input through journal, context and shard fences. Configured finalized and corrected intraday candles drive a separate realized-volatility worker. Venue-wide coverage and Service 3 production authority remain separate gates. [Current implementation](DATA_AND_EVENT_CONTRACTS.md#retained-source-prefix-contract)

The intraday volatility certifier scans the committed raw candle sources separately from quote admission. Its authenticated V20 PostgreSQL checkpoint preserves independently verified positions and the active candle index through restart and broker retention. Eligible and withheld volatility revisions remain private Kafka observations. Existing chain and contract projection and current-read authority use their existing SQL paths. [Volatility source certification](DATA_AND_EVENT_CONTRACTS.md#realized-volatility-source-certification)

This document applies to Quantitative Financial Analytics Engine (QFAE), Service 2.

The reviewed point-in-time path retains the caller's selection cut through valuation, surface nodes and IV history. Same-date futures need exact maturity evidence to enter Black-76. Legacy lookback returns require contiguous minute bars. The shadow topic contract retains its existing formats and scope.

Batch 3 provides reusable completed-bar estimators, implied-volatility history comparisons, and descriptive surface construction. The new point-in-time interfaces accept caller-owned histories and explicit coverage and knowledge evidence. Existing live serving remains the authority. [Calculation boundary](LOW_LEVEL_DESIGN.md#batch-3-point-in-time-calculations)

Batch 2 uses a shared pure numerical kernel for BSM, Black-76, IV trials and the eight-Greek vector. The existing serving path keeps its public authority and legacy Greek units. The new aligned-history adapter is callable independently with explicit reference evidence. [Current numerical boundary](LOW_LEVEL_DESIGN.md#current-batch-2-numerical-boundary)

Prompt 5.1 tightened continuous reference/session eligibility, replay dedup, shard admission and retained-offset startup checks. The result is still an opt-in shadow path. The [review tracker](../11-roadmap/EXECUTION_TRACKER.md#prompt-51-independent-review) records the gaps between this path and the target calculation handoff.

## Current opt-in Batch 1 shadow path

The legacy path remains the default. The explicitly enabled shadow pipeline uses its own Kafka group, topics and changelogs.

```mermaid
flowchart LR
  M["MBDC Kafka, compatible producer schema"] --> I["Ingress and effective-dated identity"]
  R["Pinned reference manifest"] --> I
  I --> J["Canonical journal"]
  I --> D["Durable disposition"]
  J --> X["Router and deduplication"]
  X --> C["Underlying context owner"]
  X --> S["Shard input by explicit partition"]
  C --> S
  S --> O["Shard owner and changelog-backed state"]
  O --> A1["Automatic slot or explicit request"]
  A1 --> B1["Read-committed causal proof"]
  P --> B1
  B1 --> W["Capture and exact-expiry reducer"]
  O --> W
  W --> K["Transactional private chain and contract topics"]
  K --> Q["Separate read-committed SQL projections"]
  Q --> A["Policy-scoped as-of and observed-prefix reads"]
  I --> P["Stage progress"]
  X --> P
  C --> P
  O --> P
```

Each processing stage has a Kafka transaction boundary. Options and their replicated context reach the same shard owner. The shadow path writes internal observations, progress, chain cuts and contract records. Legacy producers continue to own the external analytics contract. [Current contracts](DATA_AND_EVENT_CONTRACTS.md#immutable-contract-outputs-and-observed-prefixes) · [Runbook](../09-operations/CONFIGURATION_REFERENCE.md#batch-1-shadow-operations)

## Current legacy path

The legacy diagram summarizes its implemented source path. The [target architecture](HIGH_LEVEL_DESIGN.md) and [LLD](LOW_LEVEL_DESIGN.md) describe later changes.

```mermaid
flowchart LR
  K["S1 Kafka"] --> I["QFAE Spring Kafka listeners"]
  A["S1 active master and calendars"] --> R["Instrument registry"]
  I --> M["In-process market state"]
  R --> M
  M --> D["V4 trigger work and local worker pool"]
  D --> N["Pricing, IV and Greeks"]
  N --> P["JDBC snapshot and outbox"]
  P --> O["analytics.* events"]
  P --> L["Redis latest projection"]
  E["QFAE REST"] --> N
```

Normalized, candle and correction events are parsed with per-topic listeners. Identity is mainly token-oriented. Timestamp alignment and quality checks gate valuation, with known fallback and correction gaps. Durable work rows support restart, while the scheduler and quote state still have process-local behavior. Kafka publication is at least once. The historical candle client uses the unpinned token API and does not establish a historical analytical job/revision pipeline.

Redis remains in the legacy market-state and serving path. The internal shadow topics described above are distinct from the currently emitted `analytics.*` shapes and the future public v2 contract. [Source navigation](../12-ai-enablement/CODEBASE_NAVIGATION.md) · [Legacy source inventory](../onboarding/04_SERVICE_2_INITIAL_UNDERSTANDING.md)

## QFAE-12A and QFAE-13

The disabled MBDC export reads original rows and separately qualified evidence. AnalyticalJournal provides immutable scoped permissions. MbdcImport rechecks the approved mount and assembles HistoryBatch for the existing private worker. Field decisions use ProviderPolicy without changing the shadow topology's live authority. Tier 3 and 4 remain explicit jobs, one unprojected command per history writer. Each shard task can reuse the decode of one byte-identical context replica. Placement, clocks, fingerprint, source position and financial decisions still run per receipt.

See [input evidence](../verification/VYT-E2E-QFAE-12A/) and [workload results](../verification/VYT-E2E-QFAE-13/).

## 13-R1 and 14

The shadow path can reuse byte-identical immutable quote objects inside one topology and use a transaction-visible tail record to defer redundant gap polling. Neither shortcut authorizes a cut. Bounded history workers fence the writer, recover projections from the committed broker prefix, then take new work. A private reader verifies positioned Kafka delivery, SQL and approved source evidence. No new topic or Service 3 subscriber.

See [recovery and capacity](../verification/VYT-E2E-QFAE-13-R1/) and [private contract](../verification/VYT-E2E-QFAE-14/).

## QFAE-15 offline review

The private worker accepts a bounded sequence of independently pinned market cuts. Immutable results remain separate from the real-time shadow chain. Point selection checks continuous rights through the cut. V2 derives only named scalars from a verified parent and stores local receipt progress. No direct FE publisher.

See the [consolidated decision and evidence](../verification/VYT-E2E-QFAE-15/README.md) and [private contract](../verification/VYT-E2E-QFAE-15/contract.md).
