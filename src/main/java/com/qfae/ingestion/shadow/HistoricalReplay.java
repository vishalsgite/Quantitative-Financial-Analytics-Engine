package com.qfae.ingestion.shadow;

import com.qfae.instrument.client.MarketDataHistoricalCandleClient.LocalCandle;
import com.qfae.volatility.realized.LogReturnCalculator.OhlcBarObservation;
import com.qfae.volatility.realized.PointInTimeVolatility;
import com.qfae.volatility.realized.PointInTimeVolatility.PinnedBar;
import com.qfae.volatility.realized.PointInTimeVolatility.Request;
import java.time.Instant;
import java.util.*;

import static com.qfae.ingestion.shadow.CanonicalObservation.*;

/**
 * Private, immutable replay batch. The caller supplies the separately attested revision inventory.
 * Nothing in an upstream notice, including its approval timestamp, grants analytical permission.
 */
public final class HistoricalReplay {
    public enum Mode { AS_OBSERVED, AS_KNOWN, CORRECTED_RESEARCH }
    public enum Action { ORIGINAL, REPLACE, WITHDRAW }
    public record Row(UUID id, UUID predecessor, Action action, UUID master, String dataset,
                      Binding binding, Instant start, Instant end, String calendarVersion, String frame,
                      Instant sourceAvailable, Instant captured, OhlcBarObservation bar, Long oi) {
        public Row {
            Objects.requireNonNull(id);
            Objects.requireNonNull(master);
            Objects.requireNonNull(binding);
            if (action == null || (action == Action.ORIGINAL) != (predecessor == null)
                    || (action == Action.WITHDRAW) != (bar == null)
                    || start == null || end == null || !start.isBefore(end)
                    || !named(calendarVersion) || !named(frame) || !named(dataset)
                    || sourceAvailable.isBefore(end) || captured.isBefore(sourceAvailable)
                    || !binding.provider().equals("kite") || oi != null && (oi < 0 || bar == null)
                    || bar != null && (!start.equals(bar.bucketStartTime()) || !end.equals(bar.bucketEndTime())
                        || bar.instrumentToken() != binding.providerToken() || !bar.isValidRealTradedBar()
                        || bar.volume() < 0 || !(frame.equals("ONE_DAY") ? "1d" : frame).equals(bar.timeframeCode())))
                throw new IllegalArgumentException("Invalid historical input");
        }
        public String digest() { return CutIdentity.hash("historical-claim-v1",this); }

        public static Row local(LocalCandle local, Instant captured, UUID master, Binding b,
                                String dataset, String calendar) {
            var c = local.candle();
            if (!local.canonical().equals(b.canonicalId()) || captured.isBefore(local.cutoff())
                    || captured.isBefore(c.generatedAt()) || local.receipts().isEmpty())
                throw new IllegalArgumentException("Invalid local history pin");
            String frame = switch (c.timeFrameCode()) {
                case "1m" -> "ONE_MINUTE";
                case "3m" -> "THREE_MINUTE";
                case "5m" -> "FIVE_MINUTE";
                case "10m" -> "TEN_MINUTE";
                case "15m" -> "FIFTEEN_MINUTE";
                case "30m" -> "THIRTY_MINUTE";
                case "60m" -> "ONE_HOUR";
                default -> throw new IllegalArgumentException("Not an intraday candle");
            };
            var data = new OhlcBarObservation(c.instrumentToken(), frame,c.bucketStartTime(),c.bucketEndTime(),
                    c.open(),c.high(),c.low(),c.close(),c.volume(),c.isClosed(),c.isSynthetic());
            return new Row(CutIdentity.id("qualified-local",local),null,Action.ORIGINAL,master,dataset,b,
                    c.bucketStartTime(),c.bucketEndTime(),calendar,frame,captured,captured,data,c.openInterest());
        }
    }

    /** Independent reviewer grant binds the entire financial row and the reference release. */
    public record Pin(UUID revision, String digest, String generation, String decision, Instant known) {
        public Pin {
            if (revision == null || digest == null || !digest.matches("[a-f0-9]{64}") || !named(generation)
                    || !named(decision) || known == null) throw new IllegalArgumentException("Invalid replay grant");
        }
    }
    public record Run(String id, Mode mode, Instant originalKnowledgeCut, String referenceHash, PointInTimeVolatility.Result result,
                      List<Row> versions, List<Pin> grants, List<Instant> withdrawn, List<Instant> unresolved) {
        public boolean availableForResearch() {
            return mode != Mode.AS_OBSERVED && result.status() == PointInTimeVolatility.Status.COMPLETE && unresolved.isEmpty() && withdrawn.isEmpty();
        }
    }
    private static boolean named(String s) { return s != null && !s.isBlank(); }

    private final ReferenceSnapshot reference;
    private final String refHash;
    private final Map<UUID,Pin> inventory;
    private final Map<UUID,Row> versions;

    public HistoricalReplay(ReferenceSnapshot.Manifest manifest, List<Pin> approvals, List<Row> input) {
        this.reference = new ReferenceSnapshot(manifest);
        this.refHash = CutIdentity.hash("calendar-and-master-v1",manifest);
        var grants = new HashMap<UUID,Pin>();
        var rows = new HashMap<UUID,Row>();
        for (Pin p : approvals)
            if (!reference.generation().equals(p.generation) || grants.putIfAbsent(p.revision,p) != null)
                throw new IllegalArgumentException("Unrelated or repeated approval");
        for (Row r : input) {
            var prior = rows.putIfAbsent(r.id,r);
            if (prior != null && !r.equals(prior)) throw new IllegalArgumentException("Conflicting historical identity");
        }
        for (var p : approvals) {
            Row r = rows.get(p.revision);
            if (r == null || !p.digest.equals(r.digest()) || p.known.isBefore(r.sourceAvailable))
                throw new IllegalArgumentException("Unverified revision inventory");
        }
        this.inventory = Map.copyOf(grants);
        this.versions = Map.copyOf(rows);
    }

    /** Re-evaluate every supplied window, including those using a revised previous close. */
    public List<Run> calculate(Mode mode, List<Request> windows) {
        return windows.stream().map(w -> calculate(mode,w)).toList();
    }

    /** A corrected research cut cannot silently replace an as-known request. */
    public Run corrected(Request original, Instant afterReview) {
        if (!afterReview.isAfter(original.knowledgeCut())) throw new IllegalArgumentException("Later review cut required");
        var revised = new Request(original.instrument(),original.provider(),original.referenceGeneration(),
                original.datasetRevision(),original.windowId(),original.timeFrame(),original.basis(),
                original.marketCut(),afterReview,original.periodsPerYear(),original.expected());
        return select(Mode.CORRECTED_RESEARCH,revised,original.knowledgeCut());
    }

    public Run calculate(Mode mode, Request w) {
        if (mode == Mode.CORRECTED_RESEARCH) throw new IllegalArgumentException("Supply original knowledge cut");
        return select(Objects.requireNonNull(mode),w,w.knowledgeCut());
    }

    private Run select(Mode mode, Request w, Instant initialKnowledgeCut) {
        if (!reference.generation().equals(w.referenceGeneration()) || !"kite".equals(w.provider()))
            throw new IllegalArgumentException("Unaccepted historical reference");
        var bySlot = new HashMap<Instant,List<Row>>();
        for (Pin p : inventory.values()) {
            Row row = versions.get(p.revision);
            if (!row.binding.canonicalId().equals(w.instrument()) || !row.frame.equals(w.timeFrame())
                    || !row.dataset.equals(w.datasetRevision()) || row.captured.isAfter(w.knowledgeCut())
                    || mode == Mode.AS_OBSERVED && row.action != Action.ORIGINAL
                    || p.known.isAfter(w.knowledgeCut())) continue;
            bySlot.computeIfAbsent(row.start,x -> new ArrayList<>()).add(row);
        }
        var selected = new ArrayList<PinnedBar>();
        var withdrawn = new ArrayList<Instant>();
        var unresolved = new ArrayList<Instant>();
        var lineage = new ArrayList<Row>();
        var grants = new ArrayList<Pin>();
        for (var slot : w.expected()) {
            List<Row> rows = bySlot.getOrDefault(slot.start(),List.of());
            var chain = new HashMap<UUID,Row>();
            boolean conflict = false;
            for (Row r : rows)
                if (chain.put(r.predecessor,r) != null) conflict = true;
            Row head = null;
            while (!conflict && !chain.isEmpty()) {
                Row r = chain.remove(head == null ? null : head.id);
                if (r == null || !slot.end().equals(r.end)
                        || head != null && (!head.binding.equals(r.binding) || !head.master.equals(r.master)
                        || r.sourceAvailable.isBefore(head.sourceAvailable)
                        || !inventory.get(r.id).known.isAfter(inventory.get(head.id).known)
                        || head.action == Action.WITHDRAW && r.action == Action.WITHDRAW)) {
                    conflict = true;
                    break;
                }
                lineage.add(r);
                grants.add(inventory.get(r.id));
                head = r;
            }
            if (conflict || head == null || !permitted(head,w)) {
                unresolved.add(slot.start());
            } else if (head.action == Action.WITHDRAW) {
                withdrawn.add(slot.start());
            } else {
                selected.add(new PinnedBar(head.binding,head.id,head.bar));
            }
        }
        var result = new PointInTimeVolatility().pinned(w,selected);
        String id = CutIdentity.hash("replay-window-v1",PointInTimeVolatility.VERSION,refHash,w,mode,initialKnowledgeCut,
                grants,withdrawn,unresolved);
        return new Run(id,mode,initialKnowledgeCut,refHash,result,List.copyOf(lineage),List.copyOf(grants),
                List.copyOf(withdrawn),List.copyOf(unresolved));
    }

    private boolean permitted(Row r, Request window) {
        var b = r.binding;
        var known = window.knowledgeCut();
        var resolved = reference.resolve(b.canonicalId(),b.provider(),b.providerToken(),r.start,
                r.end.minusNanos(1),known);
        if (!b.equals(resolved.binding()) || resolved.reason()!=Reason.ACCEPTED) return false;
        var day = reference.day(b,r.start,known);
        if (day == null || !day.schedule().version().equals(r.calendarVersion)) return false;
        if ("ONE_DAY".equals(r.frame))
            return r.start.equals(day.schedule().open()) && r.end.equals(day.schedule().close());
        long width=Candle.nominalSeconds(r.frame);
        var bound=r.start.plusSeconds(width);
        return r.end.equals(bound.isAfter(day.schedule().close()) ? day.schedule().close() : bound)
                && reference.aligned(b,r.start,width,known);
    }
}
