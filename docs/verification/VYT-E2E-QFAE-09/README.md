# VYT-E2E-QFAE-09

**PASS for the tested offline calculations. PARTIAL for full published methodology parity.** Private, opt-in historical requests carry independent exchange evidence and optional comparison prints. Every packaged market population was synthetic. The public India VIX worked example is illustrative. No licensed historical or live venue parity is claimed.

Read the [method register](methods.md), [authority and input matrix](sources.md), [verification and reproduction notes](evidence.md) and [QFAE-08 evidence](../VYT-E2E-QFAE-08/).

## Combined acceptance by original ID

| ID | Verdict | Scope and control |
|---|---|---|
| QF-017 | PASS | Speed, price third derivative, independent 55-digit price differentiation |
| QF-018 | PASS | Color, elapsed calendar derivative of gamma |
| QF-019 | PASS | Zomma, derivative of gamma with respect to decimal volatility |
| QF-020 | PASS | Ultima, third volatility derivative |
| QF-021 | PASS | Veta, elapsed time derivative of vega |
| QF-022 | PASS | Dimensionless elasticity with price conditioning |
| QF-025 | PASS | Bounded hypothetical gamma profiles, crossings, tangent and absence controls. Unsupported smile regions withheld |
| QF-026 | PASS | Matched, dated migration and breakdown of gamma changes. Replacement breaks continuity |
| QF-027 | PASS | Hypothetical hedge change and full repricing. Actual position and execution evidence unavailable |
| QF-083 | PARTIAL | Monthly selection, separate splines, maturity sums and 30-day estimate verified. Printed precision reproduces 26.66. Full precision from the available example gives 26.67. Exact publisher rounding and live inputs outstanding |
| QF-099 | PASS | Independent controlled divisor, implied prior on unchanged terms and distinct later validation print. Licensed divisor history remains unavailable |
| QF-100 | PASS | Distinct synthetic BSE float-cap comparison with independent membership, prices and divisor, BSE excluded from production |
| QF-101 | PARTIAL | Tested comparative daily, expiry and exception branches. Need the effective ICCL notices, authorized pooled data and settlement publications for dated parity |

## QFAE-09 acceptance by requirement

| Section | Verdict | Evidence and boundary |
|---|---|---|
| 1–2 | PASS | Verified QFAE-08 baseline, scope and unchanged other service trees. NIFTY only, contextual VIX, no BANKNIFTY activation |
| 3–4 | PARTIAL | Public primary rules and tested code. Current operative BSE supplements and some rounding and exception rules unresolved |
| 5 | PASS | Source roles and permissions inventoried. No upstream permission added |
| 6 | PASS | Dated, complete index roster, mapping, share and IWF, supplied or implied divisor, rejected missing/duplicate/stale and circular evidence |
| 7 | PASS | Net, positive, negative, sector and member contributions, adjusted return, breadth, concentration and continuity controls |
| 8 | PASS | All 17 event types exercised. Discretionary effects require explicit decisions, no automatic event classification |
| 9 | PARTIAL | Aggregate opening auction and closing reference, approved phase routes, no terminal tick substitution. No full exchange matching, interruption or republication feed |
| 10 | PASS | Observed, historical, market, continuous and discrete carry and residual diagnostics under stated assumptions |
| 11 | PARTIAL | Traded, earlier trade and untraded option base, payoff, BSM, Black-76 and market calibration distinguished. Unpublished exchange parameters unavailable |
| 12 | PARTIAL | NSE conditional rules below. No verified actual matched expiry file |
| 13 | PARTIAL | QF-083, independent high-precision calculation and explicit rounding discrepancy |
| 14 | PARTIAL | QF-100 and QF-101, synthetic only |
| 15 | PASS | Time-versioned rule selection, conflict, later revision, reference withdrawal and publication correction |
| 16 | PASS | Independent comparisons, exclusions, aggregate errors, zero and nonzero differences. Unproved causes stay unknown |
| 17 | PASS | Specific missing contracts in sources.md for QFAE-12A |
| 18 | PASS | Optional V28 capture, KRaft, cold private worker, committed reader, DB projection, checkpoint, correction, duplicate and withdrawal |
| 19–20 | PASS | Independent synthetic oracles and combined regression. Worked-example exception explicitly tracked under 13 |
| 21 | PASS | Versioned source, contracts, traceability, reproduction and evidence |
| Actual exchange-history reconciliation | BLOCKED | Requires entitled, dated inputs and operative rules. No such captures supplied |
| Live subscriptions, execution, clearing operations and forecasting | NOT APPLICABLE | Outside this offline mandate |

## Clearing and price branches

| Branch | NSE / NSE Clearing | BSE / ICCL |
|---|---|---|
| Index futures daily | PASS conditional pooled volume and turnover | PASS comparative fixture |
| Stock futures daily | PASS controlled method only | PASS comparative fixture |
| Illiquid futures | PASS conditional prescribed S exp(rT) | PASS comparative controlled formula |
| Index future final | PASS constituent CTS VWAP fixture. Earlier close version requires dated capture | PASS historical close fixture. Current December rule BLOCKED |
| Index option exercise | PASS reference and per-lot payoff | PASS historical exercise fixture. Current December rule BLOCKED |
| Single-security future and option final | PASS pooled underlying and delivery distinction, synthetic only | PASS comparative underlying VWAP and delivery label |
| Initial or next option base | PARTIAL specified parameters, eligible inputs and no-trade route only | NOT APPLICABLE to NSE base adapter |
| Exceptional clearing decisions | PASS withholding and explicit reference only | PASS comparative directive handling only |
| Matching official market results | BLOCKED by missing capture | BLOCKED by missing capture and post-review rule inventory |

## Private workflow

ExchangeStudy.Request is optional on HistoryBatch. Provide version, configured underlying UUID, maximum age and comparison skew in milliseconds, maxItems, maxBytes, approved rules and frames. Caps are 256 rules, 512 frames, 512 basket members per frame, 256 contracts per frame, three monthly series, 4096 strikes per month and 65536 combined items subject to smaller request and worker bounds. maxBytes bounds serialized cuts. The worker bounds the complete capture and complete output separately. An optional request does not change the default per-tick contract.

Authority is external to the trusted local file. The worker verifies the pinned digest and view. For each applicable role, retain evidence ID, source, effective interval [from,until), publication, receipt, approval, permission and withdrawal. Rule includes segment, venue, kind, purpose, issuing authority, version, citation, effective proof, replaced version, method, places, rounding and absolute error tolerance. Require one active eligible version after supersession and one eligible print per target. A withdrawn correction cannot silently restore its older print. Multiple simultaneous revisions without supersession stay unresolved. Each input must be approved by the job knowledge cut. A corrected capture supersedes a specific prior digest. Earlier queries retain their original views.

Within an immutable series use the logical frame ID, venue, branch and contract or target for lookup. Use parent digest and dataset revision for immutable identity. The per-frame lineage and report policy fingerprints locate the inputs within that original. Do not use a frame hash alone as the revision of predecessor-dependent results. Only explicitly approved sources may support a non-synthetic replay. BROKER fails official authority. SYNTHETIC is valid only for SYNTHETIC_REPLAY. Stock and BSE fixtures are restricted to that view. A settlement or index comparison does not replace a priced historical bar, alter hedge assumptions or grant live eligibility.

The combined fixture deliberately uses shortened synthetic sessions on 1–4 December 2026, including illustrative CTS settlement mechanics. Those dates exercise software branches and carry **no historical rule assertion** for dates before 7 December. An unqualified version with such dates cannot authorize actual settlement. Compare the qualified reconstructed basket to the separately certified spot bar, the contract reference to its historical close and market-IV reprice, and independent VIX to contextual VIX. All sit alongside signed scenarios in the same committed result.

Next steps retain QFAE-10 statistical and technical analytics, QFAE-11 strategy mathematics, QFAE-12 models, QFAE-12A authority and exports, QFAE-13 scaling and recovery, QFAE-14 ingestion and QFAE-15 consolidated acceptance and OPS-09. QF-044 retains its external expectation and risk-neutral input limitations.
