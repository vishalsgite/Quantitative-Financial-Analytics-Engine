# QFAE-14 · Private analytical contract v1

**IMPLEMENTED_AND_VERIFIED for private synthetic contract rehearsal. IMPLEMENTED_PARTIAL for downstream coverage.** No Feature Engineering subscription, public topic, application grant, provider session, real position or training. The package implements an explicit read of an existing result. Its output alone never authorizes consumption.

## Rehearsal

Use [the joint procedure](../VYT-E2E-QFAE-13-R1/reproduce.md). [Draft 2020-12 schema](analytical-v1.schema.json), [synthetic field excerpt](example-fields.json), [complete synthetic withdrawal](example-withdrawal.json) and [separate Python reader](checks/consumer.py) are versioned together. The excerpt omits 120 bar rows. Its parent and block hashes identify the original evidence. The example cannot stand in for that evidence.

Run the packaged JAR with `--private-analytical-read=query.json`. Supply one JSON object with `settings` equal to the existing private history worker settings (including trusted upstream directory and issuers for archive-backed work), `series` UUID, `knowledge` ISO instant and `output` a new local filename. Use the existing private JDBC environment variables. Use a read-only DB account and read permission for the same private result topic. No group offset changes. No read over a rolled-off delivery. Existing paths fail closed. Reject unsupported schemas or extra fields. Introduce incompatible changes under a new schema and consumer witness.

## Selection and availability

1. Rank captured revisions for the requested series, knowledge and configured view **before** requiring completed delivery. Include a pending head in the ranking. Approval and knowledge round up to PostgreSQL microseconds on write and the query cut rounds down. A staged successor, missing acknowledgement or byte mismatch withholds the entire head. Prior historical knowledge can still select an older revision.
2. Bound the immutable input and output by the worker budget. Require the same SQL payload for result and projection. Read the exact topic, partition, offset and digest key at read-committed isolation. Recheck bytes, input digest, private formula, series, view, market, root and withdrawal shape. Recheck SQL after constructing the document. Concurrent head change requires retry.
3. With MBDC, reread the pinned immutable manifest, archive, field capture and journal with the configured issuer set. Compare the original evidence. A later as-of probes the permissions again and checks the journal head. A missing grant, lost evidence, changed decision or newer known authority entry can require requalification. This is conservative whole-report suppression. It cannot publish a fresh revision on behalf of an external issuer.
4. Use the maximum of input knowledge, result persistence, projection and acknowledgement for `available`. `asOf` is a reconstruction cut. A new reconstruction may be available **after** that cut. A consumer must separately require availability by its own consumption time. The reader does not backdate availability or assign training permission. Kafka retention, publisher authorization and immutable input custody are dependencies.
5. `digest` binds original input, `resultHash` binds exact result bytes, `predecessor`, revision and cause bind correction history. Replay identity covers the input, projection and positioned delivery. Report settings, policy digest, method and model inputs identify the calculation. Source frame, packet, component, generation, grant and captured clocks remain separate from result partition and offset. The worker is the sole writer. Re-reading the same view is byte stable.

## Treatment by content

| Usage | Evidence made visible | Restrictions |
|---|---|---|
| OBSERVED | Selected MBDC native fields with validity, provider mapping, position, clocks, counter, unit, spec and scoped grant | Private only. Zero OI retained. A price has no implied rights to volume or depth |
| DERIVED | Complete authorized reconstructed OHLC, eligible non-spot quantities and references to appropriate analytics | Bar origin and frames remain distinct from native trade clocks. Never assign spot-index traded volume |
| MODEL_ESTIMATE | Linked inversion with model, coordinates, carry, remaining time, premium, solver diagnostics and eight Greeks | Derived from its own option premium. No independent fair-value claim |
| CONDITIONAL_RISK_NEUTRAL | Reference to supported density evidence | Conditional distribution only |
| CALIBRATION_ONLY | References to surfaces and fitted models | Calibration evidence only |
| REFERENCE_ONLY | Methodology, model policy and exchange references | No implied trading authority |
| HYPOTHETICAL | Exposure, portfolio and scenario references | No participant inference |
| EVALUATION_ONLY | Mixed-content reports, event studies and completed outcomes | No outcome or future label value copied |
| UNAVAILABLE | Missing, failed, unsupported, unverified or incomplete scope | Identity and status retained. No synthetic zero |
| WITHDRAWN | Affected field or whole revision | No remaining numeric observations for a whole withdrawal |

Only a small allowlist carries financial numbers. Section pointers are relative to the verified parent and include the digest of the Jackson tree serialization using the private mapper. They identify custody, **never** permission to dereference mixed content as features. More granular references cover technicals, profiles, alerts, variation, order flow, calibration, estimates, event and jump studies, density and simulations when present. `financialEvidence` is a private qualification flag. Both `featureIngestion` and `predictionInputs` are constant false. The existing FE parser and its metadata contract remain untouched. No hidden adapter or new topic.

## Checks and open work

Five projected provider reads checked against 635 rows. Eight negative mutations rejected including future label injection, future knowledge, changed eligibility, unknown schema and withdrawal shape. In a separate activated historical reconstruction the reader verified the parent, correction and withdrawal (22, 22 and 11 pointers). Unverified local captures provided no financially approved samples. Suppressing acknowledgement inside a rolled-back transaction withheld each selected head. Replay was byte exact. A later permission cut denied a stale submission. [Provider cases](provider.md) and [recovery evidence](../VYT-E2E-QFAE-13-R1/README.md) describe what reached the application.

Replacing the head withdraws access to **all** old references in the new view, including IV, Greeks, surfaces, rolling statistics, positioning, calibration, distributions, event outputs and scenarios. Original as-known views remain available subject to retained evidence. No claim of external push invalidation or granular recomputation by a downstream consumer. A separate committed successor and new input capture are required. A consumer cannot treat old copies as current. Field-by-field FE extraction, consumer checkpointing, durable acknowledgements, real rights and end-to-end availability proof remain open.

[All 105 original items](backlog.tsv) preserve IDs, item text, owner and phase. QF-102 through QF-105 remain downstream owned. GARCH, HAR-RV, ML, target construction, predictive probability and evaluation are outside this reader.
