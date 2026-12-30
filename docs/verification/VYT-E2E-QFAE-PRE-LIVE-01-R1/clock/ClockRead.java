package com.qfae.ingestion.shadow;
import java.util.*;
import java.nio.file.*;
import static com.qfae.ingestion.shadow.ProviderPolicy.*;
import static com.qfae.ingestion.shadow.HistoryWorker.*;

import static com.qfae.ingestion.shadow.HistoryTest.id;
import static com.qfae.ingestion.shadow.ProviderFields.*;
import static com.qfae.ingestion.shadow.CanonicalObservation.Product;
import java.time.*;
public class ClockRead {
    static Map<String,String> pins()throws Exception {
        var pins=new HashMap<String,String>();
        for(var path:List.of("publish.log","variants.txt"))for(var row:Files.readAllLines(Path.of(path))){
            var kv=row.split(" ");if(kv.length==2)pins.put(kv[0],kv[1]);
        }
        pins.put("manifest",Files.readString(Path.of("wire.log")).split("BUNDLE ")[1].split(" ")[0]);
        return pins;
    }
    static byte[] command(Map<String,String> pins,String label,int key,Mode mode,String journal,int delay,String prior) {
        var packet=label.startsWith("oi")||label.startsWith("price")?"L5":label;
        var original=parse(Bridge.submit(new String[]{pins.get("manifest"),pins.get(journal),pins.get(packet),""},
                0,null,mode),MbdcImport.Submission.class);
        var calc=original.calculation();
        var knowledge=Instant.parse(calc.get("knowledge").asText()).plusSeconds(delay);
        calc.put("series",id(key).toString()).put("cause",id(key*10+delay).toString()).put("predecessor",prior)
                .put("knowledge",knowledge.toString()).put("received",knowledge.toString()).put("approved",knowledge.minusSeconds(1).toString());
        var rules=new ArrayList<Rule>();
        var lanes=new ArrayList<MbdcFields.Lane>();
        for(int n:List.of(0,8,11)) for(var group:List.of(Group.PRICE,Group.OI,Group.VOLUME,Group.BOOK)) {
            if(n!=11 && group!=Group.PRICE || group==Group.BOOK && mode==Mode.KITE_ONLY) continue;
            var choices=new ArrayList<Choice>();
            int depth=packet.equals("L20")?20:packet.equals("L200")?200:5;
            if(mode!=Mode.KITE_ONLY) choices.add(new Choice(Provider.DHAN,"standard",Duration.ofSeconds(3),group==Group.BOOK?depth:0));
            if(mode!=Mode.DHAN_ONLY && group!=Group.BOOK) choices.add(new Choice(Provider.KITE,"standard",Duration.ofSeconds(3),0));
            rules.add(new Rule(n==0?Product.SPOT:n==8?Product.FUTURE:Product.OPTION,id(n),group,choices));
            lanes.add(new MbdcFields.Lane(id(n),group,group==Group.PRICE?"INR":"CONTRACTS","INTERVAL"));
        }
        var policy=new ProviderPolicy("offline",mode,"references",LocalDate.parse("2026-12-01"),64,rules);
        return bytes(new MbdcImport.Submission(original.manifest(),original.journal(),new MbdcFields.Request(pins.get(packet),policy,lanes),calc));
    }

    public static void main(String[] args)throws Exception {
        var trust=Bridge.trust(Path.of("local").toAbsolutePath());
        var pins=pins();
        for(String variant:Files.readAllLines(Path.of("variants.txt"))){
            String key=variant.split(" ")[0];
            for(var m:List.of(Mode.HYBRID,Mode.DHAN_ONLY)){
                var cmd=command(pins,key,1900,m,"HEAD",0,null);
                var item=new MbdcImport(trust,10000).read(cmd);
                var fs=item.evidence().fields();var d=fs.get(2);
                System.out.println(key+" "+m+" "+d.reason()+" "+(d.qualified()?d.selected().fact().fields().get("PRICE"):"-")+" "+d.reviewed().stream().map(Candidate::reason).toList()+" OI="+fs.get(3).reason()+" VOL="+fs.get(4).reason()+" BOOK="+fs.get(5).reason());
            }
        }
    }
}
