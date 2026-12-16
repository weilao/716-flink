package cn.ship716.nav.cluster;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.StringSerializer;

/** Exercise ProducerRecord and the live wire conversions without a broker. */
public final class LiveOutboxCheck {
    public static JsonNode roundTrip(JsonNode input) throws Exception {
        var mock=new MockProducer<String,String>(true,new StringSerializer(),new StringSerializer());
        String key=KafkaSupport.key("fixture","run");
        try (var writer=new KafkaCommitOutbox(key,mock)) {
            writer.publish(input,null);
            writer.publish(input,null);
            if (mock.history().size()!=1 || mock.commitCount()!=1) throw new AssertionError("transaction duplicate");
            var record=mock.history().get(0);
            var reader=new MockProducer<String,String>(true,new StringSerializer(),new StringSerializer());
            try (var replay=new KafkaCommitOutbox(key,reader)) {
                replay.restore(record.key(),record.headers().lastHeader("authority-sequence"),record.value());
                replay.publish(input,null);
                if(!reader.history().isEmpty()) throw new AssertionError("reissued recovered commit");
                return replay.history().get(1L);
            }
        }
    }
    public static void main(String[] args) throws Exception {
        var event=KafkaSupport.JSON.readTree("""
                {"scenarioId":"fixture","runId":"run","commit":{"sequence":1},"identityChange":{"operation":"MERGE_ENTITY"},
                 "revisionReceipt":{"commandId":"a","afterVersions":{"b":2,"a":4}}}
                """);
        if (!roundTrip(event).equals(event)) throw new AssertionError("authority body lost");
        String key=KafkaSupport.key("fixture","run");
        for(boolean gap:new boolean[]{false,true}) {
            var mock=new MockProducer<String,String>(true,new StringSerializer(),new StringSerializer());
            try (var journal=new KafkaCommitOutbox(key,mock)) {
                var header=new org.apache.kafka.common.header.internals.RecordHeader("authority-sequence",
                        new byte[]{(byte)(gap?'2':'1')});
                var row=event.deepCopy();
                if(gap) ((com.fasterxml.jackson.databind.node.ObjectNode)row.get("commit")).put("sequence",2);
                journal.readAuthority(key,header,row.toString());
                if(!gap) {
                    ((com.fasterxml.jackson.databind.node.ObjectNode)row.get("identityChange")).put("operation","SPLIT_ENTITY");
                    journal.readAuthority(key,header,row.toString());
                }
                journal.validateHistory();
                if(journal.quarantineReason()==null) throw new AssertionError("conflict not isolated");
                try {journal.publish(event,null);throw new AssertionError("unsafe publication");}
                catch(java.io.IOException expected) {if(!mock.history().isEmpty())throw new AssertionError();}
            }
        }
        System.out.println("Kafka mock: transactional delivery and cursor passed");
    }
}
