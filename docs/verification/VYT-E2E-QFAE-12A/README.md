# VYT-E2E-QFAE-12A · Reviewed inputs and private analytical decisions

**Implemented and verified for the demonstrated corrections and private synthetic contract. Partial for operational integration. Live qualification and production acceptance pending.**

QFAE baseline fef47121219166b942b98cb9678d56df3ec060b5, implementation 30fa93d4456f1eb4c67405b27381d116578b4673. Intake normalized 472 / d1c5b17d5ce1632080034b3f625d5617a82267b31c956ee27aedfc4037eada0a. Matched all 1,106 packaged entries. MBDC baseline 938fa0aad44da4fac7c3e92a353e0bb0a0c5a383, 1,211 / 41432b0a01e03033401a2fd3515ecab37b39d64b294846431f99933431fcf5e4. Both tracked main with clean trees. Canonical checkouts only.

| Tested implementation | Normalized inputs | SHA-256 |
|---|---:|---|
| MBDC 45cd7c11677173d541e83e610a5fcf58208f4396 | 1,215 | 8c52e82d631cda44f65227709869fc0bf4c2450b845132422d39d3ac408ec752 |
| QFAE fa34c0d39e7b5fb814d2f8259223b2280b4f5b1d | 477 | e9ef80dbbd7f8d0bf79fbd5093b2a095c66289b6bc5fb983c57991e39ba491b8 |

The QFAE JAR used by the worker has digest f44ee6b5c0a4bf38edbcae60e442e70430c91491c262f5e307c85b887961be0f. All 1,127 non-directory BOOT-INF/classes entries matched the classes and probe extraction. Build timestamps may change a new archive hash. [Identity checker](../VYT-E2E-QFAE-13/checks/identity.py).

## Targeted financial changes

[Defects](checks/Defects.java) ran against the unmodified QFAE-12 packaged classes first, then the candidate. [Independent integral](checks/isolation.py) uses the money market and asset numeraire characteristic exponents to integrate the two exercise probabilities. The implementation uses a Poisson mixture. Tolerances fixed at 1e-8 INR/unit and 1e-6 total INR. [Committed byte checks](checks/projected.py) are separate from in-process assertions.

| Case | Before | After |
|---|---|---|
| F01, no scenario | Settled plus surviving calendar returned | Same realized ledger, explicit research status |
| F01, one and four paths | ArrayIndexOutOfBoundsException, index 0 on length 0 at ResearchPortfolio.at line 109 | SETTLED with zero model paths and zero simulations. PARTIALLY_SETTLED still revalues the surviving option |
| F02, Merton only | 178.87237565078797 | Same |
| F02, same law plus Heston v0=.0025 | INVALID_INITIAL_VARIANCE, no value | REPRICED 178.87237565078797, delta .5172849044445116, gamma .0009515558782732114, P&L −7873.295582698782 before costs |

F01 keeps realized −9,750 and incurred 11. A corrected entry moves realized cash to −9,815 and retains incurred 11. There is no phantom scenario, exercise or extra fee. Missing final evidence cannot settle. ResearchIsolationTest covers the publication, withdrawal, later expiry, inactive research and surviving calendar controls. An incomplete scenario list is reported separately.

F02 uses F=K=25,000, 7/365, r=0, 65 units, σ=.20−.08=.12, jump intensity .5, log mean −.08, deviation .14. 56-digit arithmetic gave 178.8723756507897517, absolute price error 1.78167e-12 and P&L error 1.15859e-10. Both packaged stress arrays matched exactly including sensitivities. Revision provenance changed. The initial variance transport for Heston remains invalid on its own branch.

The model-study-v2 report projects parameters onto each active law before pricing, simulation and cache lookup. Diffusion applies to analytical, CRR, Merton and Kou. Merton retains only its jump law, Kou only its own tail law. Heston transports sqrt(v0)+Δσ before squaring, retaining the lognormal jumps for Bates. SABR transports α by 1+Δσ/σref where identified. An explicit full-law replacement is absolute. Invalid request structure still fails admission. Previous immutable results retain their original interpretation.

## What crosses the service boundary

[Product and authority register](authority.md) · [Deployment and OPS-09](activation.md) · [Original ownership ledger](backlog.tsv) · [Performance and recovery](../VYT-E2E-QFAE-13/) · [Reproduction](../VYT-E2E-QFAE-13/run.md)

* MBDC QualifiedExport joins revision metadata, pinned lake rows, archive roots, review and independent candle decisions. AnalyticalJournal controls grants independently. QFAE verifies immutable pages and authority snapshots, constructs HistoryBatch and reuses the existing worker and private result. Legacy captures cannot opt into the privileged page scope. The source pages remain on the approved mount. A missing object, denied permission, bad timestamp or ambiguous mapping cannot become a qualified price.
* Synthetic bundle ba9bbd5cc2ac43d58315ac2d1c6a2852417c2e88597f6310453afe1819158b70 reproduced with both repository doubles and real PostgreSQL archive queries in temporary tables using [sql.py](checks/sql.py). [Review](checks/Review.java) observed an approved replacement at 04:49:54 UTC and a withheld ARCHIVE_WITHDRAWN at 04:49:55 on 1 December 2026. Future SQL rows could not change the earlier digest. Missing original failed. An initial test double answered only at the first timestamp. The witness now supplies independently pinned candle decisions at both instants. SQL tests exercise the referenced columns. Lake, revision repository and local coverage are controlled substitutes. No deployed database, actual grant or real capture was used.
* [Mutations](checks/Mutations.java) rejected 13 price, quantity, OI, clock, unit, approval, absent proof, repeated, truncated, contract, sparse, withdrawn and remapped variants. [Bridge](checks/Bridge.java) tests all three policies, old journal rejection and withdrawal. 120 usable bars became 112 when one history scope was revoked. All 112 unaffected bucket records matched exactly after JSON decoding. Dhan price alone became REVOKE. Hybrid switched price to FALLBACK with independently PREFERRED OI. Kite retained both. No cross-provider change, trade or counter increment was created. Field decisions are as-of diagnostics. They never implicitly replace an input to real-time chain pricing.
* The production journal interface is privileged and operator-driven. Tests covered restart, stale writers, linked restoration, delayed effective denial, duplicates, expiry, clock and binding failures and separate account/product/provider/instrument/field scopes. Historical successors recalculate descendants on submission. Continuous entitlement monitoring, active incident fanout, authenticated off-host delivery, retrospective permission sweeps, automatic reinstatement safeguards across sites and live pricing qualification remain open. A product 806 decision must be supplied by the responsible issuer.
* The MBDC hybrid session test, archive witness, field selection and comprehensive quantitative replay are distinct populations. The [producer rehearsal](https://github.com/vishalsgite/Market-Broker-Data-Cluster/tree/main/docs/verification/VYT-E2E-QFAE-12A) ran with the unchanged packaged BSS fixture. Across 375 accepted minutes per feed it committed 393 Kite and 387 Dhan records, 780 unique and none pending after the dispatch outage, two rotations and two restarts. The bridge exercised a private historical job with two chain results and separate field decisions. The large optional job exercised positioning, liquidity, volatility, exchange, exposure, descriptive, portfolio and research blocks. No single production provider-to-model path is certified.
