# QFAE-15 private contract and authority

## F01 — from schema to financial proof

Before source edits [mutations.py](checks/mutations.py) ran against the published v1 consumer and example. The original eight negatives still fail as intended. All ten additional mutations passed that old consumer and all ten fail the [new witness](checks/consumer.py). The producer is guarded independently. A JSON Schema pass proves shape. No client-supplied checksum establishes provenance.

| Mutation accepted by the old witness | Operational rejection |
|---|---|
| Option references OI, duplicate spot and option, reference to self | Ordered, unique leaf IDs. Each model edge must be an earlier eligible observed PRICE in INR of the correct product. This also rules out longer cycles. |
| Strike 25,000 becomes 26,000 or call becomes put | Match the original option terms, side, canonical ID, dated expiry, root, venue and feed policy. Exact specification and lot come from the pinned job, never from the candidate file. |
| IV about .04737 becomes .78 | Check solution status and approved domain, re-evaluate the BSM or fixed-forward kernel once and reconcile premium, residual and signed Greeks. Independent witness uses normal probabilities, with a separate 45-digit bisection and derivative check. |
| Negative remaining time or target premium | ACT/365F from market cut to the precise expiry, strictly positive target equal to the selected premium and positive tick-aligned coordinates. Zero IV limit remains a separate solution type. |
| WITHHELD parent with eligible facts | Only RECONSTRUCTED and journal-qualified parents may supply financial observations. Withdrawal has no observations. Missing values stay absent. |
| Availability before knowledge | Availability is at least the maximum of input knowledge, calculation persistence, acknowledgement and projection. A reconstruction may become available much later than its historical cut. |

AnalyticalRead ranks by series, view and knowledge **before** requiring the projection. It verifies capture digest, exact Kafka topic, partition, offset, key, read-committed bytes, SQL equality and sent marker. MbdcImport.verifyRead checks trusted manifest and journal, re-evaluates rights, selections and pricing at the requested view. The second head check rejects concurrent change. AnalyticalSemantics also checks clocks, source session, units, counters and the model-specific coordinate. Exercise and settlement follow the private approved European INR convention. No arbitrary user model or contract overrides. The integrity boundary trusts the isolated writer, retained source pins and SQL, with no expensive Heston recalibration on each read. Replacing all trusted stores is outside this integrity model.

## F02 — separate interval and point semantics

The old resolver skipped the denial starting exactly at T for a quote at T−1 second. A quote at T was denied. The MBDC publisher generated source packets and versioned journals. The packaged worker, committed reader, SQL and analytical reader exercised 51 submissions before and after the fix. The triplet lists providers of option price, OI and cumulative volume in that order. D denotes Dhan, K denotes Kite. The same rows hold for REVOKE, DENY, DENIED_806, OUTAGE and EXPIRED.

| Known denial effective | Old T−1s quote | Corrected T−1s quote | Authorized retrospective RESTORE covering quote and T |
|---|---|---|---|
| T−1ns | KDD | KDD | DDD |
| T | DDD | KDD | DDD |
| T+1ns | DDD | DDD | DDD |

At T the same-time control is KDD. The later-than-cut packet is excluded, giving KKK in the supplied fixture. For a point, require continuous coverage of [observation,T]. For a closed historical bucket require [start,end). The positive decision also has an exclusive until and must still authorize use at the evaluated knowledge cut. Only decisions already known can take effect. A positive successor covering only a suffix of an older observation fails AUTHORITY_CHANGED. Restoration needs an accepted predecessor and closure. Master, roster, provider, product, account, session, generation, clock, source position, field, units and counter convention remain independently checked.

PostgreSQL stores micros. Never round a query up to a later knowledge view. The driver checks the prior digest at one nanosecond before each of seven changes, then the successor at the exact stored instant and one nanosecond after. Decision timestamps in the journal retain nanoseconds. Approval/review after the old view requires a new linked result or exclusion. The worker does not invent a corrective publication for a missing upstream decision.

## Versioned scalar delivery

Use the existing private history settings and evidence directory. `--private-provider-stream=<file>` requires upstream trust. One independent series represents each advancing cut. Revisions within a series remain strictly ordered. Each completed projection renews the idle timeout, with the same finite command count and hard byte/row limits. Operators must supply the next immutable command and pins. This is a continuous bounded private consumer, separate from hot tick routing.

`--private-analytical-read=<query>` retains v1. `--private-analytical-delivery=<command>` takes a JSON object with `query` (settings, series, knowledge, output), `consumer` (bounded identifier), `action` (EXPORT or ACKNOWLEDGE) and UTC `decision`. Use an isolated path. EXPORT requires a new file. Both operations verify a real parent. A decision before asOf or available, or in the future, fails. ACKNOWLEDGE reads at most expected size plus one, compares every byte to regenerated trusted v2, locks the series and rechecks the head. V29 stores consumer, view, series, digest, previous digest, content hash, as-of, decision and receipt clocks. A predecessor foreign key and unique step prevent skips and branches. A retry with the identical payload is idempotent. Reuse the same as-of for that checkpoint. The receipt chain is a local consumer witness only. A later pending result is never replaced by a previous receipt. Historical ACK does not certify current rights.

[Schema](analytical-v2.schema.json) references [v1](../VYT-E2E-QFAE-14/analytical-v1.schema.json). Each scalar binds the parent digest, result hash, name, origin and ordered leaf IDs. Instrument and expiry identify the leading dependency. The remaining instruments and maturities are in inputs. Start/end span referenced evidence. Window policy, rule versions, revision, predecessor, delivery clocks, grants and replay ID are inherited from the verified parent and its retained command. A path into reconstruction is a lineage pointer, never a selector. The decimal scale describes serialization, not market measurement accuracy. The missing map covers unrepresented families in that envelope. Individual source exclusions remain on the parent.

| Usage and gates | Numerical meaning |
|---|---|
| OBSERVED | v1 authorized leaf only, no fabricated spot volume or fills |
| DERIVED | LOG_RETURN = log(current/previous) and OI_CHANGE use the exact predecessor, matching source, frame and terms. BASIS is aligned exact future less spot. PCR_OI divides puts by calls in dated units on complete coverage. |
| DERIVED | REALIZED is square root of integrated log variance. HISTORICAL is sample log standard deviation. ANNUAL needs qualified annualization. BIPOWER and JUMP use existing variation diagnostics. REGIME_DURATION requires a known regime. |
| DERIVED | SPREAD is best ask less bid. TOP_IMBALANCE is (bid units − ask units)/sum when positive total. No execution assumption. SMA, EMA, RSI, ATR and paired Pearson correlation use completed measured windows and preserve their references. |
| MODEL_ESTIMATE | IV, inversion ERROR and eight raw sensitivities use the selected option premium. Fixed-forward and spot Greeks remain separate. Never use this residual as a predictive score. |
| MODEL_ESTIMATE | ATM_IV, SKEW, CURVATURE, RISK_REVERSAL, TERM_IV_SPREAD and FORWARD_VOL require synchronized closing inputs and identified, fitted joint SSVI curves. Term spread uses adjacent ATM IVs. Forward volatility uses the positive-root annual variance increment per year. |
| Restricted | Other term diagnostics, vendor analytics, order flow, advanced model quality, calibration-only fits, conditional distributions, strategies, ex-post risk and event outcomes stay typed references or unavailable. No mixed object, physical probability or outcome label is copied as a scalar. |

The [numerical witness](checks/metrics.py) and [differentiation witness](checks/differentials.py) cover 25 populated names. The annual, regime and six smile/term values lack a qualifying full MBDC sample. The joint identification gate has a separate synthetic unit control. No downstream activation or new public topic. FE's existing `app/ingestion/contracts.py` S2 handler expects its own version-1 event. It cannot take this private envelope as a public record.
