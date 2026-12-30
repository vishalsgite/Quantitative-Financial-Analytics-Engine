package com.qfae.ingestion.shadow;
import java.util.*;
import java.nio.file.*;
import com.fasterxml.jackson.databind.node.*;
import static com.qfae.ingestion.shadow.ProviderPolicy.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;
import static com.qfae.ingestion.shadow.ClockAuthority.*;

public class ClockScope {
    static void empty()throws Exception {
        var denied=base.deepCopy();
        denied.putArray("decisions");
        var p=branch("no-authority",denied);
        pins.put("current",digest(Files.readAllBytes(p.resolve("authority.json"))));
        var cmd=ClockRead.command(pins,"L5",1910,Mode.DHAN_ONLY,"current",0,null);
        var in=parse(cmd,MbdcImport.Submission.class);
        var request=(ObjectNode)JSON.valueToTree(ResearchTest.job(0,null).research());
        request.remove("validation");request.putArray("stress");request.putArray("releases");request.putArray("expectations");
        request.putArray("cuts").add(in.calculation().get("market").asText());
        in.calculation().set("research",request);
        var imported=new MbdcImport(Bridge.trust(p.toAbsolutePath()),10000).read(bytes(in));
        var fields=imported.evidence().fields();
        assert fields.stream().noneMatch(Decision::qualified);
        assert imported.evidence().prices().stream().allMatch(x->x.mark()==null);
        var data=HistoryTest.replay(imported.job());
        assert data.bars().stream().noneMatch(HistoryAnalytics.Bucket::usable);
        var c=data.research().cuts().getFirst();
        assert c.observations().isEmpty()&&c.comparison().isEmpty()&&c.calibrations().isEmpty()&&c.densities().isEmpty();
        System.out.println("R1 AUTH-37 unauthorized fields="+fields.size()+" usableBars=0/"+data.bars().size()+" models="+request.get("families")+" status="+c.status());
    }
    public static void main(String[] args)throws Exception{
        if(!ClockScope.class.desiredAssertionStatus())throw new IllegalStateException();
        root=Path.of(args[0]);pins=ClockRead.pins();
        if(args[1].equals("cold")){
            status("bound","A","PREFERRED");status("bound","X","NO_GRANT");
            status("two-accounts","X","PREFERRED");status("two-accounts","AX","AMBIGUOUS_SOURCE");
            status("denied806","A","DENIED_806");status("denied806","N","DENIED_806");
            status("restored806","A","BINDING_MISMATCH");status("restored806","N","PREFERRED");
            return;
        }
        Files.createDirectory(root);
        base=(ObjectNode)JSON.readTree(Path.of("local",pins.get("HEAD")+".json").toFile());
        grant=(ObjectNode)base.at("/decisions/"+(base.at("/decisions").size()-4));
        var oi=(ObjectNode)base.at("/decisions/"+(base.at("/decisions").size()-2));
        assert oi.at("/scope/field").asText().equals("OI");
        var positive=read(branch("bound",base),"L5");
        var rejected=read(branch("oi-block",extend(next(oi,1,"REVOKE"))),"L5");
        for(int i:List.of(0,1,2,4,5))assert rejected.evidence().fields().get(i).equals(positive.evidence().fields().get(i));
        assert !rejected.evidence().fields().get(3).qualified();
        assert rejected.evidence().prices().equals(positive.evidence().prices());
        assert rejected.evidence().prices().getFirst().status().equals("INVERTED");
        assert Arrays.equals(bytes(rejected.job().slices()),bytes(positive.job().slices()));
        System.out.println("R1 AUTH-23 OI="+rejected.evidence().fields().get(3).reason()+" survivor="+rejected.evidence().prices().getFirst().status()+" independent book="+rejected.evidence().fields().get(5).qualified());
        var expired=next(oi,1,"GRANT").put("until","2026-12-01T03:49:59Z");
        var age=read(branch("oi-expired",extend(expired)),"L5");
        assert age.evidence().fields().get(3).reason().equals("EXPIRED");
        assert age.evidence().fields().get(2).qualified();
        System.out.println("R1 AUTH-33 OI=EXPIRED premium="+age.evidence().prices().getFirst().premium());
        var deny=next(grant,1,"DENIED_806");
        branch("denied806",extend(deny));
        status("denied806","A","DENIED_806");status("denied806","N","DENIED_806");
        var restored=next(deny,2,"RESTORE").put("generation",new UUID(42,8877).toString()).put("closure","explicit");
        branch("restored806",extend(deny,restored));
        var other=grant.deepCopy().put("id",new UUID(42,8771).toString());
        ((ObjectNode)other.get("scope")).put("account","alternate");
        branch("two-accounts",extend(other));
        status("bound","X","NO_GRANT");
        var a=read(root.resolve("two-accounts"),"A").evidence().fields().get(2);
        var x=read(root.resolve("two-accounts"),"X").evidence().fields().get(2);
        assert !a.selected().grant().equals(x.selected().grant())&&a.selected().fact().source().token()==x.selected().fact().source().token();
        assert a.selected().fact().source().instance().equals("acct")&&x.selected().fact().source().instance().equals("alternate");
        status("two-accounts","AX","AMBIGUOUS_SOURCE");
        System.out.println("R1 AUTH-27 two distinct same-token grants, separate prices="+a.selected().fact().fields()+" "+x.selected().fact().fields());
        empty();
    }
}
