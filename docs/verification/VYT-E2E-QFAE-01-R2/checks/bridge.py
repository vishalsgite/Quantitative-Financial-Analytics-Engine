"""Additional rehearsal on top of the matching R1 script, in a fresh scratch tree.
Invoke with R1 continuous.py's arguments. No edits to either original harness.
"""
from pathlib import Path
import subprocess
import sys

assert __debug__
root=Path.cwd()
base=root/'docs/verification/VYT-E2E-QFAE-01-R1/checks'
work=Path(sys.argv[4]).resolve()
assert work.is_absolute() and not work.is_relative_to(root)
driver=work.with_name(work.name+'-driver')
driver.mkdir()
script=(base/'continuous.py').read_text(encoding='utf8')
script=script.replace('here = Path(__file__).resolve().parent','here = Path.cwd()/"docs/verification/VYT-E2E-QFAE-01-R1/checks"')
script=script.replace("here/'Continuous.java.inc'","Path(__file__).resolve().with_name('Continuous.java.inc')")
before='--qfae.shadow.chain-causal-enabled=false'
assert script.count(before)==2
script=script.replace(before,before.replace("false","true")).replace(
    "probe = probe.replace('\"--qfae.shadow.chain-causal-enabled=true", "probe = probe.replace('\"--qfae.shadow.chain-causal-enabled=false")
# Append a signed opaque extension to exactly the last FULL member.
assert script.count('allocate(2+34+8*186)')==1
script=script.replace('allocate(2+34+8*186)','allocate(2+34+8*186+4)')
marker='            for(int rank=0;rank<10;rank++)'
assert script.count(marker)==1
script=script.replace(marker,"""            if(extra[i]==3074) packet.putShort(at,(short)188).putInt(-2147483647);
"""+marker)
(driver/'driver.py').write_text(script,encoding='utf8')
financial=(base/'financial.py').read_text(encoding='utf8')
marker="    assert fields['packetLength']==(32 if token<769 else 184) and fields['divisorPowerOfTen']==2"
assert financial.count(marker)==1
financial=financial.replace(marker,"""    assert fields['packetLength']==(32 if token<769 else 188 if token==3074 else 184) and fields['divisorPowerOfTen']==2
    assert fields.get('extensionRaw')==(-2147483647 if token==3074 else None)""")
(driver/'financial.py').write_text(financial,encoding='utf8')
code=(base/'Continuous.java.inc').read_text(encoding='utf8')
i=code.index('        try(var producer=',code.index('static void cut('))
j=code.index('    public static void main(',i)
code=code[:i]+'''        try(var producer=new KafkaProducer<String,String>(Map.of("bootstrap.servers",brokers,"acks","all"),
                new StringSerializer(),new StringSerializer())) {
            var known=Instant.now();
            for(var date:List.of(day,day.plusDays(7))) {
                var request=new ChainCut(EPOCH,tokens.get(257),"NFO","NFO-OPT",expiry(date),at,known,at.plusSeconds(55),
                        "qualified-fixture",new ChainCut.Carry(0,0,"mbdc:"+CutIdentity.hash("zero-fixture"),
                        "synthetic",start,expiry(date),start));
                // Only the packaged application's admission owner can issue certification.
                for(int n=0;n<2;n++) producer.send(new ProducerRecord<>(CUT.admissions(),0,known.toEpochMilli(),
                        request.scope(),J.writeValueAsString(request))).get();
            }
            var old=at.minusSeconds(90);
            var expired=new ChainCut(EPOCH,tokens.get(257),"NFO","NFO-OPT",expiry(day),old,old,old.plusSeconds(10),
                    "qualified-fixture",new ChainCut.Carry(0,0,"mbdc:"+CutIdentity.hash("zero-fixture"),
                    "synthetic",start,expiry(day),start));
            producer.send(new ProducerRecord<>(CUT.admissions(),expired.scope(),J.writeValueAsString(expired))).get();
        }
    }

'''+code[j:]
marker='            System.out.println("SQL JSON equality'
assert code.count(marker)==1
code=code.replace(marker,'''            var submittedCuts=scan(CUT.admissions());
            var certified=scan(CUT.certified());
            expect(submittedCuts.size()==5&&certified.size()==8&&scopeRecords.size()==4&&frequencies(routeRecords).equals(frequencies(scopeRecords)),"admission accounting");
            for(var row:certified) expect(row.hasNonNull("prefix"),"uncertified work");
            expect(scan(CUT.lifecycle()).stream().filter(row->row.toString().contains("ADMISSION_DEADLINE")).count()==1,
                    "expired admission");
            stop();
            boot(3);
            expect(scan(CUT.observations()).size()==2 && scan(CUT.contracts()).size()==8,"extra cold analytics");
            expect(db.queryForObject("select count(*) from shadow_private_revision",Integer.class)==17,
                   "extra cold revisions");
            expect(scan(NS+".v1-revisions").stream().map(v->v.required("revisionId").asText())
                    .collect(java.util.stream.Collectors.toSet()).equals(updates),"revision loss");
            System.out.println("R2 packaged admission five requests four certificates four routed copies one expiry, cold boot three");
'''+marker)
# Certified commands and their per-shard copies share one topic.
record='for(var v:client.poll(Duration.ofMillis(250))) if(v.value()!=null) result.add(J.readTree(v.value()));'
assert code.count(record)==1
code='''    static Map<JsonNode,Long> frequencies(List<JsonNode> rows) {
        return rows.stream().collect(java.util.stream.Collectors.groupingBy(x->x,java.util.stream.Collectors.counting()));
    }
    static final List<JsonNode> scopeRecords=new ArrayList<>(),routeRecords=new ArrayList<>();
'''+code.replace(record,'''for(var v:client.poll(Duration.ofMillis(250))) if(v.value()!=null) {
                    var body=J.readTree(v.value());
                    if(name.equals(CUT.certified())) {
                        var request=J.treeToValue(body,ChainCut.class);
                        if(request.scope().equals(v.key())) scopeRecords.add(body);
                        else {
                            expect(v.key().startsWith("0|"+EPOCH+"|")&&v.key().endsWith("/0"),"wrong capture route");
                            routeRecords.add(body);
                        }
                    }
                    result.add(body);
                }''')
if sys.argv[-1]=="automatic":
    sys.argv.pop()
    before_cache,after_cache=Path(__file__).resolve().with_name('redis.inc').read_text(encoding='utf8').split('---after---')
    pin,before_cache=before_cache.split('---restart---')
    for marker,insert in [('        MarketDataServiceApplicationTests.configureIsolatedDependencies(registry);',pin),
                          ('        sessions.restart();',before_cache),
                          ('        assertTrue(observer.waitFor(125,java.util.concurrent.TimeUnit.SECONDS));',after_cache)]:
        assert (driver/'driver.py').read_text(encoding='utf8').count("(out/name).write_text(test,encoding='utf8')")==1
        script=script.replace("(out/name).write_text(test,encoding='utf8')",
            "assert test.count("+repr(marker)+")==1\ntest=test.replace("+repr(marker)+","+repr(insert+marker)+")\n(out/name).write_text(test,encoding='utf8')")
    (driver/'driver.py').write_text(script,encoding='utf8')
    # Separate test of normal cadence in the same packaged configuration.
    # This mode does not submit the explicit requests in the duplicate/expiry exercise.
    code=code.replace('"ingress-epoch-contract-v1","pending-cuts-v1"',
                      '"ingress-epoch-contract-v1","dirty-chain-cuts-v1","pending-cuts-v1"')
    ref="ids,List.of(),List.of(),null,null);"
    assert code.count(ref)==1
    code=code.replace(ref,"""ids,List.of(day,day.plusDays(7)).stream().map(d->new ChainCut.Automatic(spot,
                "NFO","NFO-OPT",expiry(d),new ChainCut.Carry(0,0,"mbdc:"+CutIdentity.hash("zero-fixture"),
                "synthetic",start,expiry(d),start),null,2)).toList(),List.of(),null,null);""")
    code=code[:code.index('            Thread.sleep(2200);')]+Path(__file__).resolve().with_name("automatic.inc").read_text()+code[code.index('        } finally {\n            if(source!=null'):]
(driver/'Continuous.java.inc').write_text(code,encoding='utf8')
subprocess.run([sys.executable,'-B',driver/'driver.py',*sys.argv[1:]],check=True)
