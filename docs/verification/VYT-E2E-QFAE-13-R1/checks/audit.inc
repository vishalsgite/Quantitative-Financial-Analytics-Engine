    void audit(List<byte[]> messages,boolean chain) throws Exception {
        var table=chain?"shadow_chain_observation":"shadow_contract_observation";
        var ids=new HashSet<String>();
        var documents=new StringJoiner(",","[","]");
        int eligible = 0;
        for(var bytes:messages) {
            var node=mapper.readTree(bytes);
            check(ids.add(node.required("eventId").asText()),"repeated business effect");
            if(node.required("eligibleForPointInTime").asBoolean()) eligible++;
            documents.add(new String(bytes,java.nio.charset.StandardCharsets.UTF_8));
        }
        int matched=observer.queryForObject("SELECT count(*) FROM jsonb_array_elements(?::jsonb) doc JOIN "+table+
            " s ON s.event_id=(doc->>'eventId')::uuid AND s.payload=doc",Integer.class,documents.toString());
        int persisted=observer.queryForObject("SELECT count(*) FROM "+table,Integer.class);
        System.out.println("AUDIT "+table+" messages="+messages.size()+" eligible="+eligible+" identical="+matched+" stored="+persisted);
        check(matched==messages.size() && matched==persisted,"unreconciled SQL delivery");
    }
