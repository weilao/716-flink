package cn.ship716.nav.cluster;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.security.MessageDigest;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

final class LiveJournalIndex implements AutoCloseable {
    private final Path file;
    private final String bootstrap, scope, topicId;
    private final long floor;
    private final TopicPartition tp=new TopicPartition(KafkaSupport.SLOW,0);
    private volatile boolean closed;
    private Thread worker;

    static LiveJournalIndex open(String bootstrap,String scenario,String run,Long floor) {
        String root=System.getProperty("live.journal.cache");
        if(root==null || floor==null || !run.matches("live-[a-f0-9]{32}"))return null;
        try {
            Path dir=Path.of(root,run).toRealPath();
            if(!dir.getParent().equals(Path.of(root).toRealPath()))return null;
            try(var admin=Admin.create(Map.of("bootstrap.servers",bootstrap,"default.api.timeout.ms",3000,"request.timeout.ms",2000))) {
                var info=admin.describeTopics(List.of(KafkaSupport.SLOW)).allTopicNames().get(3,TimeUnit.SECONDS).get(KafkaSupport.SLOW);
                if(info.partitions().size()!=1 || info.topicId().equals(org.apache.kafka.common.Uuid.ZERO_UUID))return null;
                return new LiveJournalIndex(dir.resolve("read-committed-index.json"),bootstrap,KafkaSupport.key(scenario,run),floor,info.topicId().toString());
            }
        } catch(Exception e){org.slf4j.LoggerFactory.getLogger(LiveJournalIndex.class).warn("Cannot open live journal index",e);return null;}
    }
    private LiveJournalIndex(Path f,String b,String k,long floor,String id){file=f;bootstrap=b;scope=k;this.floor=floor;topicId=id;}
    private ObjectNode empty(){return KafkaSupport.JSON.createObjectNode().put("floor",floor).put("next",floor)
            .put("key",scope).put("topicId",topicId).set("rows",KafkaSupport.JSON.createArrayNode());}
    ObjectNode load(long beginning,long end) {
        try {
            var wrapper=KafkaSupport.JSON.readTree(file.toFile());
            byte[] data=wrapper.required("data").binaryValue();
            if(!HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data)).equals(wrapper.required("sha256").asText()))return null;
            var doc=(ObjectNode)KafkaSupport.JSON.readTree(data);
            long next=doc.required("next").longValue();
            if(!scope.equals(doc.required("key").asText()) || !topicId.equals(doc.required("topicId").asText()) ||
                    doc.required("floor").longValue()!=floor || next<Math.max(beginning,floor) || next>end || !doc.required("rows").isArray())return null;
            return doc;
        } catch(Exception e){return null;}
    }
    private void save(ObjectNode doc)throws Exception {
        byte[] data=KafkaSupport.JSON.writeValueAsBytes(doc);
        var blob=KafkaSupport.JSON.createObjectNode().put("sha256",HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data))).put("data",data);
        Path temp=Files.createTempFile(file.getParent(),"journal-index-",".tmp");
        try{Files.write(temp,KafkaSupport.JSON.writeValueAsBytes(blob));Files.move(temp,file,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);}
        finally{Files.deleteIfExists(temp);}
    }
    void start(){
        worker=new Thread(this::follow,"live-committed-journal-index");worker.setDaemon(true);worker.start();
    }
    private void follow(){
        try(var consumer=new KafkaConsumer<String,String>(Map.of("bootstrap.servers",bootstrap,"enable.auto.commit",false,
                "isolation.level","read_committed","auto.offset.reset","none"),new StringDeserializer(),new StringDeserializer())){
            consumer.assign(List.of(tp));long begin=consumer.beginningOffsets(List.of(tp)).get(tp);
            var doc=load(begin,consumer.endOffsets(List.of(tp)).get(tp));
            if(doc==null){if(begin>floor)return;doc=empty();}
            consumer.seek(tp,doc.get("next").asLong());
            long saved=doc.get("next").asLong(),last=System.nanoTime();
            while(!closed){
                for(var r:consumer.poll(Duration.ofMillis(200))){
                    if(!scope.equals(r.key()))continue;
                    var a=r.headers().lastHeader("authority-sequence");var h=r.headers().lastHeader("journal");
                    String kind=h==null||h.value()==null?"":new String(h.value(),java.nio.charset.StandardCharsets.UTF_8);
                    if(a!=null||"receipts".equals(kind)||"receipt".equals(kind)){
                        var item=doc.withArray("rows").addObject().put("journal",kind).put("value",r.value());
                        if(a!=null)item.put("authority",a.value());
                    }
                }
                long next=consumer.position(tp);
                if(next>saved && System.nanoTime()-last>=1_000_000_000L){
                    doc.put("next",next);save(doc);saved=next;last=System.nanoTime();
                }
            }
        } catch(Exception e){org.slf4j.LoggerFactory.getLogger(getClass()).warn("Live journal index stopped; recovery can scan Kafka",e);}
    }
    public void close(){closed=true;}
}