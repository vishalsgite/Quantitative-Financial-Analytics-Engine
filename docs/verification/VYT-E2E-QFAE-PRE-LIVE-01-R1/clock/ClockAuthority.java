package com.qfae.ingestion.shadow;
import java.util.*;
import java.nio.file.*;
import com.fasterxml.jackson.databind.node.*;
import static com.qfae.ingestion.shadow.ProviderPolicy.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;

/** Tests immutable approval snapshots. Each named root is synthetic and disposable. */
public class ClockAuthority {
    static Map<String,String> pins;
    static Path root;
    static ObjectNode base;
    static ObjectNode grant;
    static Path branch(String label,ObjectNode snapshot)throws Exception{
        Path path=Files.createDirectory(root.resolve(label));
        try(var files=Files.list(Path.of("local"))){
            for(var file:files.toList())if(file.getFileName().toString().matches("[0-9a-f]{64}[.]json"))
                Files.copy(file,path.resolve(file.getFileName()));
        }
        var data=bytes(snapshot);
        Files.write(path.resolve("authority.json"),data);
        Files.write(path.resolve(digest(data)+".json"),data);
        return path;
    }
    static MbdcImport.Imported read(Path path,String variant)throws Exception{
        var h=digest(Files.readAllBytes(path.resolve("authority.json")));
        pins.put("current",h);
        var cmd=ClockRead.command(pins,variant,1901,Mode.DHAN_ONLY,"current",0,null);
        var worker=new MbdcImport(Bridge.trust(path.toAbsolutePath()),10000);
        var data=worker.read(cmd);
        data.job().validate(HistoryTest.id(0),10000);
        worker.verifyRead(cmd,data.job().knowledge(),JSON.readTree(bytes(data.evidence())));
        return data;
    }
    static void reject(String name,ObjectNode invalid,String reason)throws Exception{
        var path=branch(name,invalid);
        try{read(path,"L5");throw new AssertionError("accepted "+name);}
        catch(IllegalArgumentException e){assert e.getMessage().equals(reason):e;System.out.println("R1 "+name+" atomic="+reason);}
    }
    static ObjectNode next(ObjectNode source,int seq,String action){
        return source.deepCopy().put("predecessor",source.get("id").asText()).put("action",action)
            .put("known","2026-12-01T03:49:5"+seq+"Z").put("id",new UUID(42,18600+seq).toString());
    }
    static ObjectNode extend(ObjectNode... rows){
        var j=base.deepCopy();for(var d:rows)j.withArray("decisions").add(d);return j;
    }
    static void status(String rootName,String variant,String expected)throws Exception{
        var result=read(root.resolve(rootName),variant);
        var price=result.evidence().fields().get(2);
        assert price.reason().equals(expected):price.reason();
        assert price.qualified()==expected.equals("PREFERRED");
        System.out.println("R1 "+rootName+" "+variant+" "+expected+" value="+(price.qualified()?price.selected().fact().fields().get("PRICE"):"-"));
    }
    public static void main(String[] args)throws Exception{
        if(!ClockAuthority.class.desiredAssertionStatus())throw new IllegalStateException();
        pins=ClockRead.pins();
        base=(ObjectNode)JSON.readTree(Path.of("local",pins.get("HEAD")+".json").toFile());
        int n=base.at("/decisions").size()-4;
        grant=(ObjectNode)base.at("/decisions/"+n);
        assert grant.at("/scope/field").asText().equals("PRICE")&&grant.at("/scope/provider").asText().equals("dhan");
        root=Path.of(args[0]);
        if(args[1].equals("cold")){
            status("gapped","AC","UNPROVEN");
            status("replacement","N","UNPROVEN");
            status("replacement","NB","AMBIGUOUS_SOURCE");
            status("resumed","N","PREFERRED");
            status("resumed","B","BINDING_MISMATCH");
            status("resumed","NB","AMBIGUOUS_SOURCE");
            status("denied","L5","REVOKE");
            status("restored","L5","PREFERRED");
            return;
        }
        Files.createDirectory(root);
        var positive=branch("positive",base);
        var independent=branch("independent",base);
        var good=read(positive,"L5");
        var before=read(independent,"L5");
        assert Arrays.equals(bytes(good.evidence()),bytes(before.evidence()));
        assert good.evidence().fields().stream().allMatch(Decision::qualified);
        assert good.evidence().prices().getFirst().status().equals("INVERTED");
        var provider=base.deepCopy();
        ((ObjectNode)provider.at("/decisions/"+n+"/scope")).put("provider","kite");
        reject("AUTH-01",provider,"CONFLICTING_DECISIONS");
        var issuer=base.deepCopy();((ObjectNode)issuer.at("/decisions/"+n)).put("issuer","other");
        reject("AUTH-19",issuer,"UNTRUSTED_DECISION");
        var rev=next(grant,1,"REVOKE");
        var restored=next(rev,2,"RESTORE").put("closure","verified-closure");
        var badRestore=restored.deepCopy().put("predecessor",grant.get("id").asText());
        branch("denied",extend(rev));
        status("denied","L5","REVOKE");
        reject("AUTH-28-repeat",extend(rev,grant),"UNTRUSTED_DECISION");
        status("denied","L5","REVOKE");
        reject("AUTH-20",extend(rev,badRestore),"CONFLICTING_DECISIONS");
        status("denied","L5","REVOKE");
        var qualified=read(branch("restored",extend(rev,restored)),"L5");
        assert qualified.evidence().fields().get(2).selected().grant().equals(restored.get("id").asText());
        var after=read(independent,"L5");
        assert Arrays.equals(bytes(before),bytes(after));
        var restricted=read(root.resolve("denied"),"L5");
        for(int i:List.of(0,1,3,4,5))assert before.evidence().fields().get(i).equals(restricted.evidence().fields().get(i));
        assert Arrays.equals(bytes(before.job().slices()),bytes(restricted.job().slices()));
        System.out.println("R1 independentRootUnchanged="+digest(bytes(after))+" unaffectedDecisions=5 slices="+after.job().slices().size());
        var gap=next(grant,1,"GRANT").put("continuous",false);
        var rotate=next(gap,2,"GRANT").put("generation",new UUID(42,8877).toString());
        var resume=next(rotate,3,"GRANT").put("continuous",true);
        branch("gapped",extend(gap));branch("replacement",extend(gap,rotate));branch("resumed",extend(gap,rotate,resume));
        status("gapped","AC","UNPROVEN");
        status("replacement","N","UNPROVEN");
        status("denied","L5","REVOKE");
        status("restored","L5","PREFERRED");
    }
}
