package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.util.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.HistoryTest.*;
import static org.junit.jupiter.api.Assertions.*;

/** Mutate scratch copies only. Verify rejection even after resealing corrupt evidence. */
public class Mutations {
    static Path source,store;
    static ObjectNode read(String digest) throws Exception {
        return parse(Files.readAllBytes(source.resolve(digest+".json")),ObjectNode.class);
    }
    static String seal(ObjectNode item) throws Exception {
        var body=bytes(item);
        var hash=digest(body);
        Files.write(store.resolve(hash+".json"),body);
        return hash;
    }
    static MbdcImport.Imported verify(String[] hashes) throws Exception {
        var result=new MbdcImport(Bridge.trust(store),10000).read(Bridge.submit(hashes,0,null,ProviderPolicy.Mode.HYBRID));
        replay(result.job());
        return result;
    }
    public static void main(String[] args) throws Exception {
        source=Path.of(args[0]);
        store=Files.createDirectory(Path.of(args[1]));
        try(var files=Files.list(source)) {
            for(var f:files.filter(f->f.toString().endsWith(".json")).toList())
                Files.copy(f,store.resolve(f.getFileName()));
        }
        var original=Arrays.copyOfRange(args,2,6);
        var ok=verify(original);
        var hash=read(original[0]).at("/parts/0/pages/0").asText();
        var missing=store.resolve(hash+".json");
        Files.delete(missing);
        assertThrows(NoSuchFileException.class,()->verify(original));
        Files.writeString(missing,"{}");
        assertThrows(IllegalArgumentException.class,()->verify(original));
        Files.copy(source.resolve(hash+".json"),missing,StandardCopyOption.REPLACE_EXISTING);
        for(String kind:List.of("price","quantity","oi","clock","unit","approval","noProof","repeated","truncated","term","sparse","withdrawn","remap")) {
            var ids=original.clone();
            var manifest=read(ids[0]);
            var part=nodeAt(manifest,"/parts/1");
            var pages=part.withArray("pages");
            var page=read(pages.get(0).textValue());
            var row=nodeAt(page,"/items/0");
            var a=nodeAt(row,"/original");
            switch(kind) {
                case "price" -> a.put("close",7);
                case "quantity" -> a.put("volume",500);
                case "oi" -> a.put("openInterest",600);
                case "clock" -> a.put("knownAt",T.plusSeconds(88888).toString());
                case "unit" -> nodeAt(part,"/inventory").put("unit","UNDERLYING_UNITS");
                case "approval" -> manifest.put("approval","");
                case "noProof" -> nodeAt(row,"/decision").remove("eligibleCandle");
                case "repeated" -> pages.add(pages.get(0));
                case "truncated" -> pages.remove(1);
                case "term" -> nodeAt(part,"/inventory/pin/contract").put("specVersion","other");
                case "sparse" -> page.withArray("items").remove(1);
                case "withdrawn" -> row.putObject("amendment").put("action","WITHDRAW")
                        .put("availableAt",T.plusSeconds(80).toString());
                case "remap" -> nodeAt(part,"/inventory/pin").put("opening",T.plusSeconds(86400).toString());
            }
            pages.set(0,JSON.getNodeFactory().textNode(seal(page)));
            ids[0]=seal(manifest);
            assertNotEquals(ids[0],original[0]);
            if(Set.of("noProof","unit","withdrawn").contains(kind)) {
                assertTrue(replay(verify(ids).job()).withheld().containsKey(2L));
            } else assertThrows(IllegalArgumentException.class,()->verify(ids),kind);
            System.out.println("denied "+kind);
        }
        assertArrayEquals(bytes(replay(ok.job())),bytes(replay(verify(original).job())));
    }
}
