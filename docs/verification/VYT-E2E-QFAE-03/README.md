# VYT-E2E-QFAE-03 combined review

**PASS for the demonstrated offline provider and pricing controls. PARTIAL for end-to-end provider activation.** QFAE-02 remains intact under the combined regression and independent numerical checks. Kite remains the only analytical source supported by the current real producer contract. Actual Dhan and current hybrid observations remain reference-only. No live session, purchase, trade, production deployment or external serving was attempted.

The existing broker handoff lacks an authoritative Dhan analytical grant. Direct Dhan pricing uses an isolated SYNTHETIC_QUALIFICATION issuer in tests. Field-level hybrid selection and independent comparison are demonstrated. Real mixed-provider pricing, candle authority and automatic live failover are blocked by the missing upstream permission and continuity contract and subsequent QFAE wiring. This does not block QFAE-04 under the current restrictions.

## Source custody

| Phase | Implementation | Evidence | LF-normalized build inputs and SHA-256 |
|---|---|---|---|
| QFAE-01-R2 | fb0369a7ec4d93a9bdd4602a65f40c2b2532c68f | 357293996fa3d8e473a85d5bc625b9d5714fc5b5 | 390 · c71e1b93c13f03dfd4f8f780b2b2c52c65efa50e12eb24b5005fd82c03cda53b |
| QFAE-02 | 7086e3bd1a5641341b53681ddc061799ef6422e3 | bb5c72fda6810d1612d29fb5fb91ed15ea35c812 | 394 · 047fe0888cb1da5e11b4e1feb2a85e131d77e3b5e6975ef5063ee59e5738de73 |
| QFAE-03 | f0f3bc2ea2e3b5c42573a52c896eefd120314283 | Commit adding this report | 402 · 979e98b8bc84f6c20cc372a2ddddb89646c4ed2e7e8e047d1d1c29e8660e15e2 |

The QFAE-02 evidence revision matched clean local and remote main at intake. The clean candidate JAR SHA-256 was 7cd3ba128ce7135e317281bd8b35fd446f4bbc5120987abcecd6623abeabc1d1. All 700 packaged application entries matched target/classes. The source calculation covers src, .mvn and pom.xml. The evidence change is confined to docs.

Read-only checkouts at intake and after rehearsal were clean. MBDC 938fa0aad44da4fac7c3e92a353e0bb0a0c5a383 and BSS a1627817bb70687baaa6c0c75440fd03292a1cab supplied the pinned contracts. GMIE ef9d56e7c8077eb0b8c906c9539cf8ec5ccd2365, Sentinel 525390de12d909c1f88e024b095fd174f7618986 and Feature Engineering 9a1c90cee241f92a82e0e03fce9583ee37050ecd remained outside the implementation.

## Combined acceptance matrix

| Control | [R2](../VYT-E2E-QFAE-01-R2/01-EXECUTIVE-VERDICT.md) | [QFAE-02](../VYT-E2E-QFAE-02/results.md) | QFAE-03 offline |
|---|---|---|---|
| Regression | 291 pass, 1 skip | 301 pass, 1 skip | PASS 313 pass, same skip, 302 previous identities preserved |
| Automatic pricing | BSM MID in demonstrated chain | BSM and fixed F, dated carry and AUTO | PASS both coordinates, eight eligible contracts |
| Financial math | existing pricing, IV, projections and diagnostics | PDE, equivalent prices, maturity, parity intervals, eight Greeks, attribution | PASS independent oracles and original bounds repeated |
| Authority | qualified Kite, reference-only Dhan and hybrid | private certified pricing | PASS source rules narrow access, ordinary Dhan denied, no real authority expansion |
| Provider selection | retained decisions | no new provider authority | PASS four configuration modes validated. Positive Dhan only synthetic. PARTIAL real activation |
| Depth | L5, L20 and L200 independent | unchanged | PASS full capacity, rank, age, 32-bit unsigned maximum and explicit derived bands |
| Vendor comparison | conditional on known conventions | independent pricing inputs | PASS synthetic match and mismatch controls. Actual vendor assumptions UNAVAILABLE |
| Field evidence | 1,055 original rows, 856 of 892 observed, 394 original paths with SQL evidence and 4,029 non-null plus 100 null comparisons | inherited | PASS targeted register extension, 260 Dhan source/path pairs rechecked. No change claimed to original denominator |
| Persistence and recovery | stream, private SQL and replay | 6 chains and 24 contracts | PASS 7 chains and 26 contracts, independent read and cold replay. Separate synthetic-authority transaction |
| Historical and correction | history controls and cause-linked revisions | financial corrections and replacement | PASS scoped fixed and relative archive controls, replay and withdrawal. Comprehensive equivalence belongs to QFAE-04 |
| Routing and explicit burst | fixed and advancing gates, no permanent capacity ceiling | both gates and 96 logical calculations | PASS two 60,000-input gates and all 96 interrupted calculations |
| Certified mixed and automatic deadlines | separate controls | explicit 58 s and automatic 25 s | PASS all 96 explicit chains and 384 contracts eligible. Seven automatic cuts within 25 s. [Distinct limits](performance.md) |
| Live rights and end-to-end Dhan eligibility | restricted | restricted | BLOCKED for actual analytical promotion. Subscription, manual session, provider and upstream authority and additional integration required |
| External serving, trading and predictions | excluded | excluded | NOT APPLICABLE |

## Review path

* [Results and corrections](results.md) and [reproduction instructions](reproduce.md) cover the clean suite, financial errors, test identities and failed attempts.
* [Official product register and provisional distribution](providers.md), [configuration and activation checklist](activation.md) and [field register extension](field-extension.tsv) preserve ownership, remaining paths and operational prerequisites.
* [Performance](performance.md) separates local calculation costs, routing, mixed completion and replay. A short isolated workload cannot establish live market accuracy or sustained multi-session capacity.
* Keep the [105-item inventory and owner mapping](../VYT-E2E-QFAE-01-R2/21-QFAE-FUTURE-IMPLEMENTATION-BACKLOG.tsv). Begin QFAE-04 on supported historical exports. Advanced OI, microstructure, volatility, Greeks, exchange reconstructions, statistical tools, strategies, advanced model evaluation, long-run capacity, downstream ingestion and consolidated review retain their assigned phases.
