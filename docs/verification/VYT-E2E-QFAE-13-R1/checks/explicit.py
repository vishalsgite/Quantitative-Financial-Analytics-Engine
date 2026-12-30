"""Add a committed read fence before the unchanged explicit acceptance assertions.
Executed from the derived projected.py. It has access to src and work.
"""
marker='            var terminal=new HashSet<String>();'
assert src.count(marker)==1
src=src.replace('c.seek(tp,0);\n            long until','c.seek(tp,0);\n            long boundary=c.endOffsets(List.of(tp)).get(tp);\n            long until')
src=src.replace('values.size()<expected && System.nanoTime()<until','(values.size()<expected || c.position(tp)<boundary) && System.nanoTime()<until')
src=src.replace(marker,r'''
            // 48 one-second slots, last cutoff at second 47. Observe until 10 s
            // after the final 58-second deadline. No changes to the deadlines.
            while(System.nanoTime()<initial+115_000_000_000L) Thread.sleep(100);
            {
                for(var topic:List.of(cuts.lifecycle(),cuts.observations(),cuts.contracts())) {
                    var snapshot=read(bootstrap,topic,0,b);
                    try(var w=Files.newBufferedWriter(scratch.resolve("audit-"+topic+".jsonl"))) {
                        for(var value:snapshot)w.write(new String(value,java.nio.charset.StandardCharsets.UTF_8)+"\n");
                    }
                    if(!topic.equals(cuts.lifecycle()))projection.audit(snapshot,topic.equals(cuts.observations()));
                }
            }
'''+marker)
