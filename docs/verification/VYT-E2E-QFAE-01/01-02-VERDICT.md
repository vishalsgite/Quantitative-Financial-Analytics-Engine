# 01–02 · VYT-E2E-QFAE-01 offline decision

**PARTIAL.** The [tested implementation](https://github.com/vishalsgite/Quantitative-Financial-Analytics-Engine/commit/a70bd4f9f560ad00b74b2bf0d7bc32e039ca882f) supports a private, reproducible integration path. The numerical controls passed. The 60-second 1,000/s load missed its drain deadline. No public cutover is authorized. The 26 minimum categories have 23 passes, 2 partial results and one failed workload criterion. These are separate from 258 passing Java tests and one prohibited live test.

| Questions | Evidence |
|---|---|
| Requirements and research | [03](03-REQUIREMENTS.csv), [04](04-SOURCES.md), [26](26-DECISIONS.csv) |
| Upstream contracts, calendar, OPS-09 | [05](05-INPUTS.csv), [06–08](06-08-AUTHORITY.md) |
| Prices, roots, eight Greeks, OI, basis, estimator and surface | [09–14](09-14-NUMERICAL.md) |
| Microstructure, attribution, signed diagnostics, history and withdrawals | [15–19](15-19-ANALYTICS.md) |
| Recovery, actual applications, reproduction and performance | [20–21](20-21-RECOVERY.md), [22](22-ACCEPTANCE.csv), [23–25](23-25-REGRESSION.md) |
| Output, gaps, deployment and final disposition | [27–30](27-30-HANDOFF.md) |

The parent already had pricing, Brent inversion, point-in-time volatility, strict surface diagnostics and private Kafka cut workers. This pass adds source compatibility, dated sessions, restricted evidence projection, private fitted IV, diagnostic calculations, revision-pinned replay and recovery checks. OPS-09 is corrected for the witnessed legacy and private contract defects. The producer-to-consumer run used captured synthetic values and an independent Kafka environment. The qualified option-cut experiment is separate. A continuous promoted multi-service deployment remains unverified.

## Source inventory

* QFAE parent 7031f001a1f75923cbd139f1b599b1cdd34fff54 on main. 336 inputs at `7b80820fa298d9605d9c3dcbd8853b178c345a8ef19b80e355cdde15138381c0`.
* Tested Git index and working copy agree on 366 inputs at `614c1892387ee9c8e423f328f6719a64e9554374133ce77dabc336c6396756e0`. SHA-256 over UTF-8 lines of lowercase content SHA-256, two spaces, repository-relative path and LF in ordinal slash-path order. Normalize CRLF to LF for each tracked file under src or .mvn and include pom.xml. The existing CSV ignore needed a specific exception for paired-surface.csv. The Maven test resource and source matched. Local executable jar hash `61f54efff1b2643260d6015f8b371e1996b653acab5eaccbddba97e622d613c7` identifies the actual run.
* Git inventory against the parent includes 38 production Java files, 3 additive migrations, 17 Java test files, one synthetic CSV fixture and ignore exceptions. See the [first implementation](https://github.com/vishalsgite/Quantitative-Financial-Analytics-Engine/commit/9ebdaa91de8f394c1d80a2035e1dd200320252e4) and linked decimal correction for the exact changes.
* Read-only [MBDC upstream](https://github.com/vishalsgite/Market-Broker-Data-Cluster/tree/938fa0aad44da4fac7c3e92a353e0bb0a0c5a383/docs/verification/VYT-E2E-10A-R1) at 938fa0aad44da4fac7c3e92a353e0bb0a0c5a383, implementation e906cf083fb27f5f7cb21bc56394be4dd3cc03f4. BSS a1627817bb70687baaa6c0c75440fd03292a1cab, GMIE ef9d56e7c8077eb0b8c906c9539cf8ec5ccd2365, Sentinel 525390de12d909c1f88e024b095fd174f7618986 and Feature Engineering 9a1c90cee241f92a82e0e03fce9583ee37050ecd were unchanged in QFAE work.
* The owner-supplied research HTML had SHA-256 `8d976dc04e079d772b0469db8355cd3c12d8a0ee66063e2dd9ef50ac209c85d7`. Its numerical expectations were checked against the original CSV contents. The repository includes synthetic generators and independent controls only.
