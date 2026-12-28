import com.fasterxml.jackson.databind.ObjectMapper;
import com.qfae.ingestion.shadow.HybridReference;
import java.nio.file.*;
import java.time.*;
import java.util.*;

/** Consumer of serialized gateway decisions, using the clock of the captured read. */
public class SwitchWitness {
    static void require(boolean ok, String evidence) {
        if (!ok) throw new AssertionError(evidence);
    }

    static void number(HybridReference entry, String product, String source, double expected) {
        var pick = entry.groups().get(product);
        require(pick != null && pick.source().equals(source), product + " provider");
        var number = pick.fields().at("/" + product + "/number");
        require(number.isNumber() && number.asDouble() == expected, product + " value");
    }

    // PostgreSQL JSONB can return 5100000 instead of 5100000.0. Compare every
    // number exactly in decimal and preserve nulls, names, order and cardinality.
    private static boolean same(com.fasterxml.jackson.databind.JsonNode a,
                                com.fasterxml.jackson.databind.JsonNode b) {
        if (a == null || b == null) return false;
        if (a.isNumber() && b.isNumber()) return a.decimalValue().compareTo(b.decimalValue()) == 0;
        if (a.getNodeType() != b.getNodeType() || a.size() != b.size()) return false;
        if (a.isObject()) {
            for (var names = a.fieldNames(); names.hasNext();) {
                var field = names.next();
                if (!same(a.get(field),b.get(field))) return false;
            }
            return true;
        }
        if (a.isArray()) {
            for (int i=0;i<a.size();i++) if (!same(a.get(i),b.get(i))) return false;
            return true;
        }
        return a.equals(b);
    }

    public static void main(String[] args) throws Exception {
        var file = Path.of(args[0]);
        var json = new ObjectMapper().registerModule(new com.fasterxml.jackson.datatype.jsr310.JavaTimeModule()).enable(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
        var reads = new LinkedHashMap<String,HybridReference>();
        var observed = new HashSet<Long>();
        UUID canonical = null;
        long last = 0;
        int rows = 0;
        for (var line : Files.readAllLines(file)) {
            var cols = line.split("\\t",3);
            var when = Instant.parse(cols[1]);
            var node = json.readTree(cols[2]);
            if (canonical == null)
                canonical = UUID.fromString(node.at("/decision/contract/instrument/canonicalInstrumentId").textValue());
            var current = HybridReference.decode(node, canonical, 1026L,"dual-1",when);
            require(current.replay() == cols[0].equals("prior"), "replay classification");
            require(!current.analyticsEligible(), "no analytics " + cols[0]);
            require(current.decisionId() >= last, "regression");
            last = current.decisionId();
            observed.add(last);
            current.groups().forEach((name, pick) -> {
                require(!current.current(name,when.minusNanos(1)), "before knowledge");
                require(!current.current(name,pick.expires()), "at expiry");
                require(current.current(name,when) == !current.replay(), "receipt eligibility " + name);
            });
            reads.put(cols[0],current); // retain last successful read at each awaited phase
            rows++;
        }
        var required = List.of("initial","suspended","secondary","heartbeat","reopening","recovered",
                "mixed","prior","denied","withdrawn");
        require(required.equals(List.copyOf(reads.keySet())), "phase order");
        for (var phase : List.of("initial","recovered","mixed","prior","denied","withdrawn")) {
            var entry = reads.get(phase);
            number(entry,"PRICE","KITE",100.25);
            number(entry,"VOLUME","KITE",1_000_000);
        }
        number(reads.get("initial"),"OI","DHAN",5_000_000);
        number(reads.get("suspended"),"OI","DHAN",0);
        require(!reads.get("suspended").groups().containsKey("PRICE"), "no qualified switch yet");
        var alt = reads.get("secondary");
        number(alt,"PRICE","DHAN",101.25);
        require(!alt.groups().containsKey("VOLUME"), "never switch volume with price");
        require(alt.upstream().at("/decision/selection/priceStatus").asText().equals("FALLBACK"), "fallback");
        require(!reads.get("heartbeat").groups().containsKey("VOLUME"),"no heartbeat baseline");
        var pending = reads.get("reopening");
        number(pending,"VOLUME","KITE",1_000_000);
        require(pending.upstream().at("/decision/selection/priceStatus").asText().equals("RESTORE_PENDING"),
                "fresh delivery needed");
        require(pending.upstream().at("/decision/selection/volumeStatus").asText().equals("NEW_BASELINE"),
                "first counter");
        var recovered = reads.get("recovered");
        require(recovered.upstream().at("/decision/selection/volumeStatus").asText().equals("CUMULATIVE_ONLY"),
                "no fabricated increment");
        require(!pending.groups().get("VOLUME").delivery().equals(recovered.groups().get("VOLUME").delivery()),
                "equal counters with distinct identities");
        var mixed = reads.get("mixed");
        var prior = reads.get("prior");
        number(mixed,"OI","DHAN",5_100_000);
        require(mixed.groups().get("OI").clock().equals("RECEIPT_ONLY"), "independent OI");
        require(prior.decisionId()==mixed.decisionId() && same(json.valueToTree(prior.groups()),json.valueToTree(mixed.groups())),
                "replay financial equality");
        for (var phase : List.of("denied","withdrawn")) {
            var entry = reads.get(phase);
            require(entry.groups().values().stream().noneMatch(p -> p.source().equals("DHAN")),
                    "no Dhan group at " + phase);
        }
        System.out.printf("%d reads, %d decision identities, %d phases, 0 analytical promotions%n",
                rows, observed.size(), reads.size());
    }
}
