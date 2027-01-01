package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoryBatch.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.FixedHistoryEvidence.Pin;
import static com.qfae.ingestion.shadow.DhanReference.text;

/** Decode content-addressed objects only from an operator-installed, read-only MBDC snapshot. */
final class MbdcImport {
    static final String SCOPE="MBDC_ARCHIVE_V2";
    // Check market OHLC after resolving amendments. A theoretical value and an index
    // have no derivative trade grid. Never round an off-grid historical observation.
    static boolean onGrid(CanonicalObservation.Binding binding, JsonNode row) {
        if (binding.product()==CanonicalObservation.Product.SPOT) return true;
        for (String name : List.of("open","high","low","close")) {
            var node=row.path(name);
            if (!node.isNumber() && !node.isTextual()) return false;
            try {
                var price=new java.math.BigDecimal(node.asText());
                if (!TradeGrid.valid(binding,price)) return false;
            } catch (NumberFormatException invalid) { return false; }
        }
        return true;
    }

    record Trust(Path directory,Set<String> issuers,int maxBytes,String position) {
        Trust {
            issuers=Set.copyOf(issuers);
            check(Files.isDirectory(directory) && maxBytes>0 && maxBytes<Integer.MAX_VALUE && !issuers.isEmpty()
                    && !position.isBlank(),"MBDC_TRUST");
        }
    }
    record Submission(String manifest,String journal,MbdcFields.Request fields,ObjectNode calculation) {}
    record Manifest(String schema,JsonNode revision,Instant cutoff,Instant approved,String approval,
                    String previous,List<Part> parts) {}
    record Inventory(Pin pin,String account,String product,String generation,String unit,Volume counter) {}
    record Part(JsonNode constituent,Inventory inventory,List<String> pages) {}
    record Page(UUID revision,long constituent,long snapshot,int number,List<Item> items) {}
    record Item(ObjectNode observation,UUID root,ObjectNode original,JsonNode amendment,ObjectNode decision) {}
    record Evidence(String manifest,String previous,String approval,String journal,Instant cutoff,
                    List<ProviderPolicy.Decision> fields,
                    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_EMPTY)
                    List<ProviderPricing.Price> prices) {}
    record Imported(HistoryBatch job,Evidence evidence) {}

    private final Trust trust;
    private final int rows;
    private int remaining;
    MbdcImport(Trust trust,int rows) {
        this.trust=trust;
        this.rows=rows;
        remaining=trust.maxBytes;
    }
    private byte[] load(String name,int budget) throws IOException {
        try(var in=Files.newInputStream(trust.directory.resolve(name),LinkOption.NOFOLLOW_LINKS)) {
            byte[] data=in.readNBytes(budget+1);
            check(data.length<=budget,"EXPORT_BYTES");
            return data;
        }
    }
    private <T> T get(String hash,Class<T> type) throws IOException {
        check(hash!=null && hash.matches("[0-9a-f]{64}"),"INVALID_PIN");
        var data=load(hash+".json",remaining);
        remaining-=data.length;
        check(digest(data).equals(hash),"EXPORT_CORRUPTION");
        return parse(data,type);
    }
    // A historical pin can be older than the current journal. It may not omit a known decision.
    void current(String pin,Instant knowledge) throws IOException {
        var head=load("authority.json",trust.maxBytes);
        var all=parse(head,AnalyticalRights.Snapshot.class);
        var immutable=load(digest(head)+".json",trust.maxBytes);
        check(Arrays.equals(head,immutable),"JOURNAL_DAMAGED");
        if(digest(head).equals(pin)) return;
        var then=load(pin+".json",trust.maxBytes);
        check(digest(then).equals(pin),"JOURNAL_CORRUPTION");
        var past=parse(then,AnalyticalRights.Snapshot.class);
        check(all.decisions().size()>=past.decisions().size()
                && all.decisions().subList(0,past.decisions().size()).equals(past.decisions())
                && all.decisions().stream().skip(past.decisions().size()).allMatch(d->d.known().isAfter(knowledge)),
                "JOURNAL_SUPERSEDED");
    }
    HistoryBatch predecessor(byte[] command, Evidence next) {
        var prior=parse(command,Submission.class);
        check(next.manifest.equals(prior.manifest) || prior.manifest.equals(next.previous),"EXPORT_PREDECESSOR");
        var plan=prior.calculation;
        try {
            plan.set("revision",get(prior.manifest,Manifest.class).revision);
        } catch(IOException e) { throw new java.io.UncheckedIOException(e); }
        return parse(bytes(plan),HistoryBatch.class);
    }
    Imported read(byte[] command) throws IOException { return read(command,null); }

    // The installed journal can itself contain decisions that post-date the job.
    // Recheck both actual archive permissions and selected fields before a later read.
    void verifyRead(byte[] command,Instant knowledge,JsonNode authority) throws IOException {
        var captured=read(command);
        check(JSON.readTree(bytes(captured.evidence())).equals(authority),"AUTHORITY_MISMATCH");
        if(!knowledge.equals(captured.job().knowledge())) {
            var later=new MbdcImport(trust,rows).read(command,knowledge);
            check(Arrays.equals(bytes(later.job().slices()),bytes(captured.job().slices()))
                    && later.evidence().fields().equals(captured.evidence().fields()),"REQUALIFICATION_REQUIRED");
        }
        current(captured.evidence().journal(),knowledge);
    }

    private Imported read(byte[] command,Instant at) throws IOException {
        var req=parse(command,Submission.class);
        var plan=req.calculation;
        var approved=Instant.parse(text(plan,"approved"));
        var knowledge=Instant.parse(text(plan,"knowledge"));
        if(at!=null) {
            check(!at.isBefore(knowledge),"FUTURE_JOB");
            knowledge=at;
        }
        var export=get(req.manifest,Manifest.class);
        check("mbdc-archive-v2".equals(export.schema) && !export.approval.isBlank()
                && !export.cutoff.isAfter(export.approved) && !export.approved.isAfter(approved)
                && !Instant.parse(text(export.revision,"publishedAt")).isAfter(export.cutoff)
                && !export.parts.isEmpty() && export.parts.size()<=rows,"MBDC_SCOPE");
        var journal=get(req.journal,AnalyticalRights.Snapshot.class);
        current(req.journal,knowledge);
        var rights=new AnalyticalRights(journal,knowledge,trust.issuers,rows);
        var revision=UUID.fromString(text(export.revision,"id"));
        var parts=new ArrayList<JsonNode>();
        var slices=new ArrayList<Slice>();
        int total=0;
        for(var part:export.parts) {
            var c=part.constituent;
            check(revision.toString().equals(text(c,"researchDatasetRevisionId")),"CONSTITUENT_REVISION");
            long member=DhanReference.integer(c.path("id"));
            var inv=part.inventory;
            var pin=inv.pin;
            var binding=pin.contract();
            var date=pin.opening().atZone(ExchangeSessionCalendar.MARKET_ZONE).toLocalDate();
            var scope=new AnalyticalRights.Scope(binding.provider(),inv.account,inv.product,binding.canonicalId(),"HISTORY");
            var captures=new ArrayList<Capture>();
            long snapshot=0;
            int width=0;
            for(var hash:part.pages) {
                var page=get(hash,Page.class);
                if(captures.isEmpty()) { width=page.items.size(); snapshot=page.snapshot; }
                check(revision.equals(page.revision) && member==page.constituent && page.snapshot==snapshot
                        && page.number==captures.size() && !page.items.isEmpty(),"EXPORT_PAGE");
                var observations=new ArrayList<JsonNode>();
                var proofs=new ArrayList<Proof>();
                for(var item:page.items) {
                    check(++total<=rows,"EXPORT_ROWS");
                    var raw=item.original;
                    var row=item.observation;
                    var start=Instant.parse(text(row,"bucketStartTime"));
                    var end=Instant.parse(text(row,"bucketEndTime"));
                    var root=UUID.nameUUIDFromBytes(String.join("|",binding.canonicalId().toString(),
                            text(raw,"provider"),pin.interval(),start.toString(),"S1-HISTORICAL-BACKFILL","0")
                            .getBytes(java.nio.charset.StandardCharsets.UTF_8));
                    check(root.equals(item.root) && "S1-HISTORICAL-BACKFILL".equals(text(raw,"sourceSystem"))
                            && DhanReference.integer(raw.path("archiveSequence"))==0
                            && !Instant.parse(text(raw,"ingestedAt")).isAfter(export.cutoff),"ARCHIVE_ROOT");
                    var verdict=rights.resolve(scope,start,end,pin.master(),pin.generation(),inv.generation,
                            date,"ARCHIVE",inv.unit,inv.counter.name(),trust.position);
                    String reason=verdict.reason();
                    if(reason==null && !binding.equals(AnalyticalRights.binding(verdict.decision()))) reason="SPEC_MISMATCH";
                    var decision=item.decision;
                    if(item.amendment!=null && !item.amendment.isNull()) {
                        var amendment=item.amendment;
                        check(!Instant.parse(text(amendment,"availableAt")).isAfter(export.cutoff),"FUTURE_AMENDMENT");
                        decision.set("amendment",amendment);
                        switch(text(amendment,"action")) {
                            case "WITHDRAW" -> reason="ARCHIVE_WITHDRAWN";
                            case "REPLACE" -> {
                                var replacement=(ObjectNode)amendment.get("bar");
                                check(start.equals(Instant.parse(text(replacement,"bucketStartTime")))
                                        && end.equals(Instant.parse(text(replacement,"bucketEndTime"))),"AMENDMENT_SLOT");
                                decision.set("original",raw);
                                raw=replacement.deepCopy();
                                for(var field:List.of("open","high","low","close","volume","openInterest"))
                                    row.set(field,raw.get(field));
                            }
                            default -> throw new IllegalArgumentException("AMENDMENT");
                        }
                    }
                    if(reason==null && (!onGrid(binding,row) || !onGrid(binding,raw))) reason="TRADE_GRID_UNQUALIFIED";
                    if(reason!=null) decision.put("exclusion",reason);
                    decision.put("unit",inv.unit);
                    decision.set("permission",JSON.valueToTree(verdict.decision()));
                    // Bind only this slot's inputs to its calculated revision.
                    raw.put("archiveRoot",root.toString()).put("decisionHash",digest(bytes(decision)));
                    observations.add(row);
                    proofs.add(new Proof(raw,SCOPE,export.cutoff,export.approved,decision));
                }
                var response=JSON.createObjectNode().put("resolvedSnapshotId",snapshot).put("truncated",false);
                response.set("page",page(page.number,width,c.path("recordCount").intValue(),observations));
                captures.add(new Capture(revision,binding.canonicalId(),SCOPE,export.approved,response,List.copyOf(proofs)));
            }
            parts.add(c);
            slices.add(new Slice(member,snapshot,pin,inv.generation,inv.counter,List.copyOf(captures)));
        }
        check(!plan.has("slices") && !plan.has("revision") && !plan.has("constituents") && !plan.has("quality")
                && (!plan.path("withdraw").asBoolean() || req.fields==null),"MIXED_EXPORT");
        plan.set("revision",export.revision);
        plan.set("slices",JSON.valueToTree(plan.path("withdraw").asBoolean()?List.of():slices));
        plan.putObject("quality").put("revisionId",revision.toString()).put("totalConstituents",parts.size())
                .put("completenessStatus","COMPLETE").putObject("countsByAvailabilityStatus").put("AVAILABLE",parts.size());
        plan.putArray("constituents").add(page(0,parts.size(),parts.size(),parts));
        var job=parse(bytes(plan),HistoryBatch.class);
        var fields=req.fields==null?List.<ProviderPolicy.Decision>of():
                MbdcFields.evaluate(req.fields,get(req.fields.digest(),MbdcFields.Capture.class),job,rights,rows);
        return new Imported(job,new Evidence(req.manifest,export.previous,export.approval,req.journal,export.cutoff,fields,
                ProviderPricing.calculate(job,req.fields,fields)));
    }
    private static JsonNode page(int index,int size,int total,List<JsonNode> records) {
        var p=JSON.createObjectNode().put("page",index).put("size",size).put("totalElements",total)
                .put("totalPages",1+(total-1)/size);
        p.set("items",JSON.valueToTree(records));
        return p;
    }
}
