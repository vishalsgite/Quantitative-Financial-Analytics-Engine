import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.marketdata.config.kafka.KafkaProducerConfig;
import com.marketdata.ingestion.model.RawPacketEnvelope;
import com.marketdata.ingestion.parser.KiteBinaryPacketDecoder;
import com.marketdata.instrument.model.*;
import com.marketdata.normalization.mapper.*;
import com.marketdata.normalization.timestamp.ExchangeTimestampNormalizer;
import com.marketdata.normalization.unit.*;
import com.marketdata.publishing.model.*;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.*;
import java.util.*;
import java.nio.file.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.core.*;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

/** Additional MBDC packaged wire observations. Compile on the MBDC fixture classpath. */
public class KiteShapes {
    public static void main(String[] args) throws Exception {
        var json=new ObjectMapper().findAndRegisterModules().disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        var t=Instant.parse("2026-01-02T04:00:00Z");
        var at=t.plusMillis(82);
        int sec=Math.toIntExact(t.getEpochSecond());
        var b=ByteBuffer.allocate(2+10+46+30+34+34).putShort((short)5);
        b.putShort((short)8).putInt(258).putInt(10125);
        b.putShort((short)44);
        for(int v:new int[]{258,10250,4,10100,95112,1830,29,9600,12000,9500,9700}) b.putInt(v);
        for(int i=0;i<3;i++) {
            b.putShort((short)(i==0?28:32));
            for(int v:new int[]{265,2515015,2524005,2475830,2500030,2499925,i==2?-732:92}) b.putInt(v);
            if(i>0) b.putInt(sec);
        }
        if(b.hasRemaining()) throw new AssertionError();
        var data=b.array();
        var rows=new KiteBinaryPacketDecoder().decode(new RawPacketEnvelope(data,0,data.length,2,at,"fixture"));
        if(rows.size()!=5) throw new AssertionError("shape count "+rows.size());
        var converter=new SegmentPriceUnitConverter();
        var mapper=new DefaultTickNormalizationMapper(converter,new VolumeAndOiNormalizer(),
                new ExchangeTimestampNormalizer(),new DepthNormalizationMapper(converter));
        var master=new UUID(4,1);
        String topic=EventType.TICK_NORMALIZED.getDefaultTopic();
        var broker=new EmbeddedKafkaKraftBroker(1,1,topic);
        broker.afterPropertiesSet();
        var props=new KafkaProperties();
        props.setBootstrapServers(List.of(broker.getBrokersAsString()));
        var ticks=new KafkaProducerConfig(json,props).tickProducerFactory();
        try(var consumer=new KafkaConsumer<String,String>(Map.of("bootstrap.servers",broker.getBrokersAsString(),
                "isolation.level","read_committed","enable.auto.commit","false"),new StringDeserializer(),new StringDeserializer())) {
            var sender=new KafkaTemplate<>(ticks);
            var key=new TopicPartition(topic,0);
            consumer.assign(List.of(key));
            consumer.seekToBeginning(List.of(key));
            for(int i=0;i<5;i++) {
                boolean index=i>=2;
                var instrument=index
                        ? new Instrument(265,master,1,"NIFTY 50","NIFTY",new BigDecimal("24999.25"),
                                new BigDecimal("0.05"),1,InstrumentType.INDEX,"INDICES","NSE",true)
                        : new Instrument(258,master,1,"NIFTY26JANFUT","NIFTY",new BigDecimal("97"),
                                new BigDecimal("0.05"),65,InstrumentType.FUT,"NFO-FUT","NFO",true);
                var tick=mapper.mapToNormalizedEvent(rows.get(i),instrument,at).tick();
                String canonical=(index ? new UUID(3,1)
                        : UUID.nameUUIDFromBytes("synthetic-FUT".getBytes(java.nio.charset.StandardCharsets.UTF_8))).toString();
                var envelope=new MarketEventEnvelope<>(EventMetadata.create(EventType.TICK_NORMALIZED,
                        index?265:258,"1000000001","fixture/kite/accepted-live-v1",canonical),tick);
                long pos=sender.send(topic,canonical,envelope).get(20,java.util.concurrent.TimeUnit.SECONDS).getRecordMetadata().offset();
                if(pos!=i) throw new AssertionError("position");
            }
            var output=new ArrayList<String>();
            long until=System.nanoTime()+Duration.ofSeconds(30).toNanos();
            while(output.size()<5 && System.nanoTime()<until)
                for(var r:consumer.poll(Duration.ofMillis(200)))
                    output.add(json.writeValueAsString(Map.of("partition",r.partition(),"offset",r.offset(),
                            "key",r.key(),"value",r.value(),"timestamp",r.timestamp(),"topic",r.topic())));
            if(output.size()!=5) throw new AssertionError("readback");
            Files.write(Path.of(args[0]),output,StandardOpenOption.CREATE_NEW);
            System.out.println("SHAPES committed=5");
        } finally { ticks.reset(); broker.destroy(); }
    }
}
