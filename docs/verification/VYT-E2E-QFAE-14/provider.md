# Native evidence and financial path

Test scope is isolated. [Published mapping and limits](../VYT-E2E-QFAE-12A/) continue to apply. The sibling MBDC contract can express an empty side with explicit presence. No producer change was needed. [NativeBook](checks/NativeBook.java) compiles against the MBDC package and calls its journal with native MarketObservation values. [BookDriver](checks/BookDriver.java) passes hashes of the approved synthetic archive, permissions and packets to the private history input. A packaged QFAE child, separate read-committed reader and PostgreSQL projection process each revision. No injection of prequalified prices into the reader.

## Finding

Before the change, ten of 23 jobs ended at QUARANTINE_BOOK_DEPTH. Both sides missing left zero levels, which failed the positive depth requirement before a book exclusion could be applied. Five of the rejected capture types were withdrawal, single side withdrawal, restoration, missing by mode and provider unavailable. The isolated withdrawal and four revisions of the authority sequence also failed. The remaining 13 completed. The original near-expiry fixture was also inapplicable to pre-expiry repricing. Use its original maturity for the quarantine reproduction and the later contract and matching future for positive pricing.

The importer now treats a native empty book as **negative evidence** within the exact provider, capability, instrument, session and scope. Only an empty, discontinuous MBDC book carrying an issue can have zero depth. It cannot qualify, masquerade as L5 or leave an older selected book visible in the same capability. Missing trade, price or OI does not become zero. Unsupported depths and invalid ranks are unusable. Malformed envelopes, unavailable identity or undecodable structural data may still quarantine the atomic input.

| Native case | Private financial result |
|---|---|
| L5, L20, L200 | SAME_PACKET for selected native price and book |
| Both withdrawn, one affected side, isolated withdrawal | BOOK_WITHDRAWN |
| Mode omission, provider loss | ABSENT_BY_MODE, PROVIDER_UNAVAILABLE |
| Invalid level order, one side only | INVALID_RANK_OR_ORDER, EMPTY_SIDE |
| Replacement without resolved amendment proof | UNRESOLVED_UPDATE |
| Later valid full snapshot | SAME_PACKET |
| Later-known withdrawal at earlier cut, unrelated instrument | SAME_PACKET for unchanged scope |
| Stale book | STALE |
| Separate packet at the same clock | DISJOINT |

Each of those 16 hybrid cases retains independent authorized OI of 0 and volume of 10. The latter is an interval quantity. No executed volume is inferred from display. Additional cases cover standalone Kite, standalone Dhan and five consecutive market-authority views. All 23 candidate jobs committed exactly once and matched SQL bytes. [Row-level results](book.tsv) and [oracle](checks/marks.py).

## Authority and clocks

| Dimension | Enforced boundary |
|---|---|
| Identity | Canonical roster, generation, provider, native token, account reference, capability, session, master and effective contract with exchange, segment, option terms, tick and lot |
| Provenance | Evidence journal issuer, referenced grant, field, native frame/packet/component, required source position and contract. No credentials in results |
| Time | Receipt and known clocks bounded by knowledge. Economic evidence bounded by market. Grant must cover observation through market and remain available at knowledge. Later effective changes trigger fresh checks |
| Entitlement | Private analysis and retention plus continuity and health. HISTORY separately requires historical and candle use. Gaps, expiry or missing permission withhold |
| Fallback | ProviderPolicy priority by field and permitted mode. A new source may supply a level. No unsupported increment, continuity or counter join |
| Exclusions | Reference-only Dhan, current-reference hybrid, unavailable clock, incompatible unit, account, mapping, generation, session, roster, stale market, unresolved amendment or absent independent grant |
| Book | Same source including mapping, delivery, position and event instant as price required for SAME_PACKET. DISJOINT is never treated as simultaneous liquidity |
| Other uses | No grant to training, redistribution, order execution or operational provider enablement |

Dhan-preferred synthetic price/OI/volume sequence was DDD → KDD → DDD → DKD → DDD across approval, price revocation, independent restoration, OI revocation and restoration. All changes were null. A later replay of an earlier permission context is denied when it would conceal a known change. Original grants and clocks remain reproducible at the earlier authorized knowledge. This witness tests a configured priority. It provides no empirical ranking of vendors.

## Pricing

The private extension is `authority.prices`, omitted when empty. Method `exchange-last-private-v1` requires qualified continuous INR last prices at equal exchange instants, same underlying, exchange, reference/session, market, knowledge and policy. One provider must preserve its instance, generation and master. Cross-provider alignment requires explicit HYBRID selection. Resolve expiry from the dated reference snapshot. BSM uses the qualified spot. Black-76 additionally requires one matching future and uses its coordinate with zero additional yield. DatedCarry and HistoryPricing.invert share the private history solver, tick-size tolerance and BlackScholesFormula. A book never supplies a missing premium. A failed dependency cannot create a positive mark.

Example for spot and strike 25,000, premium 150, 21/365 years, continuous 0.061 rate and 0.014 yield gives BSM IV approximately 0.047372727121. The L20 case exercises a forward of 25,030. Independent normal-CDF bisection and direct delta and gamma verified 92 comparisons. Maximum absolute errors were 1.34e-14 IV, 3.50e-11 price, 1.28e-8 delta and 1.13e-10 gamma. Tolerances 1e-8, 1e-6, 1e-7 and 1e-8 respectively.

**IMPLEMENTED_PARTIAL.** This is an approved private mark alongside historical bars. No continuous Dhan or hybrid cut publisher, counter splice, automated historical recapture, quote-only executable valuation, dealer inference or promotion of reference-only streams. Existing authority and mapping regressions cover additional invalid inputs at component level. The 23 jobs do not demonstrate every possible operational disconnect, mid-bucket decision, account change or failback through a real provider. Real entitlements, operational grant reconciliation and full-market acceptance remain pending.
