# Field survival, authority and operations

## Scope and custody

BSS owns managed sessions and manual login. No BSS process or credential was used. MBDC owns normalized feeds, mappings, delivery positions and archives. This phase exercised the actual packaged MBDC SQL publisher and native observation serializer with synthetic inputs. See the [producer audit](../VYT-E2E-QFAE-12A/authority.md), [original field inventory](../VYT-E2E-QFAE-03/field-extension.tsv), [book tests](../VYT-E2E-QFAE-14/provider.md) and [new boundary](contract.md).

Two paths have different authority. In shadow processing the tagged normalized message is journaled at its source position, routed to context and expiry shards, attested, then materialized by financial parent and child identity. In private processing MbdcImport and MbdcFields decode the manifest, native packet, decisions, original availability and approved calculation. HistoryWorker stores immutable input and result, Kafka carries digest-keyed results, history_projection records matching bytes. AnalyticalRead demands both. FE and Prediction Engine remain off.

| Field | Origin and interpretation | Survival and private numerical boundary |
|---|---|---|
| Message, original position | Direct provider and Kafka scope, original archive row, partition and offset | Shadow source journal or approved capture. Result topic and offset are separate. Payload bytes and digest must agree. |
| Generation, frame, packet, component | Direct typed delivery identity | ProviderFields and retained fact. Replay duplicates never become new economic observations. Offset-to-frame membership and event time checked by automatic oracle. |
| Token, canonical and underlying UUID | Native ID plus dated mapping | Match master, roster, binding, segment, exchange and declared scope. Unknown remaps excluded. Preserve signed vs unsigned representation at decoder. |
| Expiry, strike, side | Dated exact derivative and exercise instant | Option/future term and pricing chain. Never join a relative rolling strike to a different actual expiry. |
| Tick and lot | Dated binding | Decimal price grid and per-unit INR. Convert lots once when required. Missing contract quantity blocks normalized exposures. |
| LTP | Direct PRICE with exchange clock | Positive on-tick premium, simultaneous qualified spot and exact future for fixed forward. IV and Greeks model-only. Stale or asynchronous inputs withheld. |
| Bid, ask | Direct BOOK sides and rank | Displayed spread with complete paired levels. Crossed, incomplete or withdrawn sides fail independently. A selected trade price is not an executable quote. |
| Bid and ask quantities | Displayed, rank-specific units | Preserve units and top imbalance. No conversion to executed quantity. |
| Order count, L5, L20, L200 | Packet-specific depth and independent side clocks | Kite full and Dhan full/specialist remain different products. Paired supported depths only. Unproved quantity or clock fails closed. Order counts stay on source evidence. |
| Last trade quantity and time | Packet-specific, TRADE needs LTT | Reference to latest trade, no inferred full tape or counter increment. TradeFlow requires transaction evidence. |
| Average price and total buy/sell | Native reference | No substitution for VWAP, trade size or price. |
| Open, high, low, close | Exact authorized historical bucket, no synthesis | Bar OHLC only if complete. Day fields on native snapshots remain references. Closing publication and underlying session determination are separate. |
| Previous close | Prior state or qualified bar predecessor | No standalone renewal of price. Returns require logical adjacency and matching contracts. |
| Volume | Daily cumulative or authorized interval with unit and counter | VOLUME grant independent of PRICE. Preserve zero. No differencing across session, source discontinuity, reset or roll. |
| OI | Snapshot or price-less integer | Independent OI rights. 0 and 900 confirmed. Reordered 900 preserved. Fractional count falls back only to a valid alternative. |
| Previous OI, OI low/high | Prior and day fields | Reference. OI_CHANGE uses adjacent qualified evidence. Missing quantity is unavailable. |
| Exchange, trade, receipt, knowledge | Separate clocks and clock source | Never use receipt for a missing exchange price. Apply cut and freshness before alignment. Archive amendments need knowledge eligibility. |
| CAS and auction | Specialist context | Reference only. No final price or continuous trade inferred. |
| Futures basis | Exact future minus aligned spot | Derived. Dated carry-derived forward remains distinct from an observed future. |
| Chain, expiry list, vendor IV and Greeks | Provider snapshots and optional fields | Contract and freshness checks. Vendor numbers reference-only. Independent mark keeps its own model and calibration identity. |
| History, expired derivatives | Pinned archive, approval and specification | Fixed dated intervals only. Continuous/relative series need actual per-observation mapping. No direct daily authority inferred. |
| Settlement, constituent facts | Separate signed-off publication or schedule | ExchangeStudy and conditional portfolio settlement require exact clock, venue and applicable rule. No inferred official rights. |
| India VIX | Contextual index or qualified independent reconstruction | No invented spot depth or volume. Full precision retained. No rounding reconciliation by force. |
| Account, permission, revocation | Scoped analytical journal and original issuer | Retained in approved capture, public-facing candidate excludes account details. Grant IDs on eligible leaves. Subscription, reconnect or credential rotation cannot confer rights. |

## Provider readiness

Kite-only, Dhan-only, hybrid, staleness, conflict, grants, denials, field restoration, unsupported modes and books pass the synthetic fixtures. The time-advancing sequence at 04:00:02 through 04:00:05 UTC is a separate approved test session. It moves through Dhan 150 paired, Dhan 450 missing book, Kite 151 missing book and Dhan 150 paired. Misaligned source price instead yields INCOMPATIBLE_PRICE_CUT. A crossed ladder gives INVALID_RANK_OR_ORDER. The invalid price tick falls back to an authorized 151 with a disjoint book. Prior-state packets and OI updates create no new trade. No LTP-based inference of order flow, coverage closure, or provider superiority.

**IMPLEMENTED_PARTIAL** for operational continuity. Configure the approved directory, exact manifest and command digests, current journal and issuer pins, expiry mappings, limits, delivery prefix, timeout and grants through the existing private settings. No source change for another compatible pinned request. Automatic live roll-forward of trust roots, ingestion of unqualified Dhan native ticks into ordinary eligible shadow chains and operational entitlement renewal are outside this proven path. No claim of an environment-only live switch. Missing commercial retention, data-product grants, revocable analytical permission, account binding, BSS managed authentication and observed clock quality remain external.

## OPS-09

MBDC V67 market_evidence emits an unconfirmed gateway interval with unknown count or a nested status with original incident. MarketNoticePublisher preserves ordered outbox positions. SourceLedger and NoticeContract check kind, unproven continuity, canonical or session identity, stream, original known time, action and predecessor, reviewer separation, proposal hashes, decision and bucket. Unknown or contradictory input cannot issue a lease. V30 shadow_notice_delivery links a logical invalidation to each physical topic, partition and offset. A recorded delivery is visible at or after evidence availability, capture and local receipt. Rows predating this observer have no invented receipt timestamp. Nullable source instance, incident, status source, event/start/end, quarantine exchange clock and receipt remain as supplied. View rows are local custody acknowledgements with restores_coverage false. ProjectionProofTest checks repeated positions, one incident, old visibility and later invalidation. The as-known reader must continue to use the invalidation/authority gates, never this view alone.

GMIE MbdcInput has separate domestic dataset, clock, predecessor and binding checks. Sentinel's SNT-06 authority and invalidation contracts govern constituent use. Neither service was activated. Missing across services are uniform authenticated publisher-instance identity, agreed original and fallback clock evidence, incident closure linked to missing positions, permitted scope after corrective backfill, cross-service consumer receipts and independently observed restoration. Quarantine, notice withdrawal, calendar correction, reconnection or a reported open session alone cannot restore coverage. **IMPLEMENTED_PARTIAL** within QFAE. External operational acceptance remains pending.
