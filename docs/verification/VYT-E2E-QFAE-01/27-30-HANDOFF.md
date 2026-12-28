# 27–30 · Consumer handoff and acceptance

## 27 · Interfaces

Use [the event contracts](../../architecture/DATA_AND_EVENT_CONTRACTS.md) and the actual Java record declarations as the schema source. [verify.py](checks/verify.py) exports ten synthetic analytical envelopes in a new scratch directory. Compare TICK_SPREAD-true.json with TICK_SPREAD-false.json, BOW-true.json, STALE-true.json and OUTSIDE-true.json. The suffix records whether the synthetic input prefix was supplied. No sample confers real market authority.

| Boundary | Required handling |
|---|---|
| Legacy serving | Keep v1 envelope, Redis serving and existing outbox contracts. Feature Engineering ingestion/contracts.py expects schemaVersion 1 and payload.analytics. analytics_features.py uses instrumentIdentity, calculatedAt, quality, boundsValid, marketPrice, IV convergence and the INSTRUMENT_GREEKS_UPDATED subset with thetaPerDay, vegaPerIvPoint and rhoPerRatePoint. Check accepted VALID, PARTIAL and PROVISIONAL states and metric-specific restrictions on the consumer side. |
| Private journal and dispositions | CanonicalObservation records provider, binding, quantity convention where available, original source coordinates, economic and availability clocks and Quality. A disposition is evidence even if no analytical obligation follows. Never forward the shadow journal as legacy analytics. |
| Private v2-chain | ChainCutAnalytics.Envelope carries eventId, logicalKey, revisionId, supersedesEventId, calculationConfigHash, referenceSnapshotId, topologyEpoch, formulaVersion, expectedContracts, carryEvidence, revisionAuthority, eventAt, cutoffAt, knowledgeCut, inputKnownAt, calculatedAt and nullable durablyAvailableAt. Summary contains sourced legs, spot, basis, gross units, diagnostics, parity, strict localAtm and separate estimatedSurface. Premium amounts are per quoted unit in INR. IV is decimal. Check convergence and conditioning before use. |
| Private v2-contract and windows | Read immutable contract observations, certified candle and volatility intervals only within the permitted generation, exact maturity, reference version and formula. Preserve expected membership, rejected members, predecessor, state, coverage, samples and units. Use shadow_contract_observation, shadow_chain_observation and the scoped as-of reads. The raw latest pointer alone confers no authority. |
| Input audit and research | shadow_input_position points to immutable shadow_input_evidence. Keep effective time, source availability and local capture distinct. Read invalidations and pinned HistoricalReplay runs independently. Vendor comparisons, fitted marks, displayed sweeps, annualized volatility and signed-leg diagnostics retain their own provenance and scales. Standalone diagnostic functions do not constitute new serving products. |

Feature Engineering must explicitly version the private schema, distinguish an estimate from an observation, pin source epoch and membership, use maximum actual knowledge and durable availability, join by economic contract, handle scoped correction/withdrawal and deduplicate by logical identity and revision. A calculated timestamp cannot substitute for missing durable proof. Revalidate consumer keys and quality acceptance before adopting these streams. Older documents call this consumer Service 3. No consumer migration or repository change was made.

## 28 · Open work

* **Engineering.** Complete dependent-window scheduling and external withdrawal delivery for approved historical and quarantine revisions, continuous handoff and review cases in the [ledger](22-ACCEPTANCE.csv), exhaustive specialist product reconciliation and longer all-product replay under load. The original full-prefix requirement deliberately prevents recovery from an incomplete retained log. Scalable independent archival proof and hardware failure qualification remain open. The 1,000/s workload missed its deadline.
* **Source authority.** Supply dated instruments, holiday and halt evidence, authorized economic specifications, rate and yield conventions, permitted historical revisions and vendor conventions. The private Dhan and hybrid routes remain observational. A newer notice cannot grant an analytical lease.
* **Operational.** Validate actual subscriptions, account scope, feed timing and depth, host durability and production credentials separately. The original 61 witnessed missing positions and the broader 97 SQL-only records remain separate. No earlier incident is closed by the isolated test.

## 29 · Deployment rehearsal

Use [configuration](../../09-operations/CONFIGURATION_REFERENCE.md) and [the synthetic driver](20-21-RECOVERY.md). It builds a fresh private manifest and random topic identities, binds only loopback, starts the jar with shadow-worker and restarts with a fresh state directory. No production secrets, static roster additions, live APIs or source edits are needed for this rehearsal. The private input projection is opt-in. Chain calculation under separate analytical proof is verified in worker tests. No public release or migration is authorized by the rehearsal.

## 30 · Decision

PASS for the specified numerical and contract fixtures. PARTIAL for OPS-09 end to end, historical automation, durability and overall QFAE. FAIL for the separate sustained 1,000/s drain gate. BLOCKED for live activation and for using the old power-loss epoch as an authoritative source. The evidence supports isolated downstream contract evaluation. Keep analytical activation, downstream acceptance and live confirmation separate.
