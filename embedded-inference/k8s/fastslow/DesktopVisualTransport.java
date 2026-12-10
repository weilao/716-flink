package org.example.marine.embedded;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import com.fasterxml.jackson.databind.node.ObjectNode;

/** Stdio transport for the desktop visual evidence service, using the job's Kafka client. */
public final class DesktopVisualTransport {
    public static void main(String[] args) throws Exception {
        var cfg=EmbeddedJob.JSON.readTree(java.nio.file.Files.readAllBytes(java.nio.file.Path.of(args[0])));
        var broker=new WorkJournal.Config(cfg.required("bootstrapServers").asText(),cfg.required("workTopic").asText(),
                cfg.required("scenarioId").asText(),cfg.required("runId").asText(),"sink.fast.v1");
        var version=EmbeddedJob.hash(("desktop-visual/1|"+cfg.required("modelSha256").asText()).getBytes(StandardCharsets.UTF_8));
        var props=new Properties();
        props.put("bootstrap.servers",broker.bootstrap());props.put("enable.auto.commit","false");
        props.put("isolation.level","read_committed");
        props.put("max.partition.fetch.bytes",16<<20);
        var tp=new TopicPartition(broker.topic(),0);
        try(var writer=new WorkJournal.Writer(broker); var reader=new BufferedReader(new InputStreamReader(System.in,StandardCharsets.UTF_8))){
            var listener=new Thread(()->{
                try(var consumer=new KafkaConsumer<>(props,new StringDeserializer(),new StringDeserializer())){
                    consumer.assign(List.of(tp));consumer.seekToBeginning(List.of(tp));consumer.position(tp);
                    System.out.println("{\"ready\":true}");
                    for(;;) for(var r:consumer.poll(Duration.ofMillis(30))){
                        if(!broker.key().equals(r.key()))continue;
                        var row=EmbeddedJob.JSON.readTree(r.value());
                        if("VISUAL_REPLY".equals(row.path("kind").asText())) System.out.println(row.required("body").toString());
                    }
                }catch(Exception failure){failure.printStackTrace(System.err);System.exit(2);}
            },"desktop-visual-replies");
            listener.setDaemon(true);listener.start();
            for(String line;(line=reader.readLine())!=null;){
                var request=(ObjectNode)EmbeddedJob.JSON.readTree(line);
                String id=WorkJournal.id(request);
                request.put("workType","VISUAL").put("generationVersion",version).put("phaseRequestId",id);
                writer.append(WorkJournal.row("WORK",id,request));
            }
        }
    }
}
