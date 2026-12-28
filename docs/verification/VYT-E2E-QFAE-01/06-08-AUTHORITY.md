# 06–08 · OPS-09, identity and authority

## Producer contract

Run the [MBDC rehearsal and capture](https://github.com/vishalsgite/Market-Broker-Data-Cluster/blob/938fa0aad44da4fac7c3e92a353e0bb0a0c5a383/docs/verification/VYT-E2E-10A-R1/13-INTEGRATION.md) before [the QFAE checks](20-21-RECOVERY.md). The first stage supplies synthetic producer bytes. No owner capture is included.

At 7031f001 the legacy reader returned a null publisher five times. Tick 2 became MISSING. The private decoder kept LAST_TRADED_FALLBACK with CLOCK_UNVERIFIED. The replacement reads sourceInstanceId, permits the compatible publisherId spelling and rejects disagreement. The five documented clock classes round-trip in ProviderEvidenceTest. Unknown classifications are rejected. Event UUID, writer generation, packet and broker coordinate serve different purposes. Neither publisher alias proves clock authority. Legacy decoding does not grant private eligibility.

The private reader preserves the MBDC extension via CanonicalObservation.Wire. A Kite five-level packet cannot express Dhan L20/L200. The Kite boundary remains restricted. A separate DhanReference handles provider-native wire, wide counts and side positions. See [field ledger](05-INPUTS.csv). Original broker bytes stay upstream. Ticks, real candles, synthetic bars, corrected bars and provider references have separate dispositions.

## Contract days

ReferenceSnapshot pins contractDays to the known cut, canonical binding, token, product, expiry date and calendar version. Resolve the latest usable version, reject an unknown calendar and require the whole interval. Preserve the valuation expiry separately from open/close, CAS and settlement evidence. Legacy session manifests alone lack the new instrument detail. Supply a complete contract-day inventory for mixed sessions. ContractDayTest covers the December schedule for index context and both expiries of options and futures on one date, halt/resumption and real frame names. CandleEvidenceTopologyTest checks daily expiry. Clock and fit policy are also evaluated at a chain cut. A stale spot fails even while a subsequent series is trading. The synthetic context instrument tests a schedule, with India VIX separately tested as context. No new entitlement, settlement value or official holiday list follows.

## Provider authority

Kite is the source for the approved analytical route. Dhan and hybrid evidence cannot become its quotes, candles, counter baselines or options. A hybrid selection can refer to distinct provider UUIDs. Check the economic association and retain the selected source, group and clocks. A valid OI zero remains zero. A price, socket heartbeat or revised minute cannot advance OI. No automatic promotion when one source fails. DhanReferenceTest checks independent OI and depth state. ApplicationProbe exercises actual producer selections. [SwitchWitness](20-21-RECOVERY.md) also verifies the transition sequence including suspension and entitlement denial. Independent authority for live analytics, paid depth, rate curves, reviewed replacement use and direct processing of Dhan references is absent.
