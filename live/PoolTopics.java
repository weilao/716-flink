import java.util.*;
import org.apache.kafka.clients.admin.*;
class PoolTopics {
 public static void main(String[] args) throws Exception {
  try(Admin a=Admin.create(Map.of("bootstrap.servers","127.0.0.1:42610"))){
   Set<String> existing=a.listTopics().names().get();
   List<NewTopic> topics=new ArrayList<>();
   for(String s:List.of("nav.image.v1","nav.radar.v1","nav.radar.event-offset.v1","nav.revision.v1","sink.fast.v1","sink.slow.v1","sink.entity.v2"))
    if(!existing.contains(s)) topics.add(new NewTopic(s,1,(short)1));
   if(!topics.isEmpty()) a.createTopics(topics).all().get();
  }
 }
}