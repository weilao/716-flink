package cn.ship716.nav.cluster;

import cn.ship716.nav.fusion.FastLaneEnvelope;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.nio.file.*;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.regex.Pattern;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;

/** Only detector-bound rows carry a JPEG. The original Kafka record, bypass and
 * fusion result all keep their compact content-addressed image references. */
final class LiveCameraTransfer extends RichMapFunction<
        Tuple2<Tuple3<String,String,String>,byte[]>,Tuple3<String,String,String>>
        implements CheckpointedFunction {
    private static final int MAX_SIZE=8*1024*1024;
    private static final Pattern FILE=Pattern.compile("[0-9a-f]{64}\\.jpg");
    private final RichMapFunction<Tuple3<String,String,String>,Tuple3<String,String,String>> detector;
    private final String directory;
    private transient Path media;
    private transient ListState<byte[]> previous;
    private transient List<byte[]> restored;
    private transient byte[] last;
    private transient org.apache.flink.metrics.Counter transferred;

    LiveCameraTransfer(JsonNode cfg,RichMapFunction<Tuple3<String,String,String>,Tuple3<String,String,String>> detector){
        this.detector=detector;
        this.directory=directory(cfg);
    }

    static String directory(JsonNode cfg){
        return cfg.has("liveRecordings") ? Path.of(cfg.required("frames").asText(),"live-media").toString() : null;
    }

    private static Path checked(Path media,String ref) throws IOException {
        Path path=Path.of(ref);
        if(!media.equals(path.getParent()) || !FILE.matcher(path.getFileName().toString()).matches())
            throw new IOException("Invalid live camera path");
        return path;
    }

    static byte[] read(Path media,String ref) throws IOException {
        if(media==null)return new byte[0];  // legacy pools with pre-positioned frames
        Path image=checked(media,ref);
        if(!Files.isRegularFile(image,LinkOption.NOFOLLOW_LINKS) || Files.size(image)>MAX_SIZE)
            throw new IOException("Invalid or missing source JPEG "+image);
        try(var in=Files.newInputStream(image,LinkOption.NOFOLLOW_LINKS)){
            byte[] bytes=in.readNBytes(MAX_SIZE+1);
            if(bytes.length==0 || bytes.length>MAX_SIZE)throw new IOException("Invalid JPEG size");
            return bytes;
        }
    }

    static String name(byte[] jpeg){
        try{return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(jpeg))+".jpg";}
        catch(NoSuchAlgorithmException impossible){throw new AssertionError(impossible);}
    }

    /** The preloaded Python detector expects a file. Publish a complete verified
     * image for this synchronous call and never unlink a pre-existing asset. */
    static final class Images implements AutoCloseable {
        private final List<Path> owned=new ArrayList<>();
        void stage(Path media,String ref,byte[] jpeg)throws IOException {
            Path file=checked(media,ref);
            if(jpeg.length<1 || jpeg.length>MAX_SIZE || !name(jpeg).equals(file.getFileName().toString()))
                throw new IOException("Mismatched detector JPEG");
            if(Files.exists(file,LinkOption.NOFOLLOW_LINKS)){
                if(!java.util.Arrays.equals(read(media,ref),jpeg))
                    throw new IOException("Invalid cached detector JPEG");
                return;
            }
            Path tmp=Files.createTempFile(media,".live-", ".tmp");
            try{
                Files.write(tmp,jpeg);
                Files.createLink(file,tmp);
                owned.add(file);
            }finally{Files.deleteIfExists(tmp);}
        }
        @Override public void close() throws IOException {
            for(Path p:owned)Files.deleteIfExists(p);
        }
    }

    @Override public void initializeState(FunctionInitializationContext context)throws Exception{
        if(detector instanceof CheckpointedFunction stateful)stateful.initializeState(context);
        restored=new ArrayList<>();
        if(directory!=null){
            // A replacement detector needs the previous successful image to
            // rebuild its motion reference. Never checkpoint queued photos.
            previous=context.getOperatorStateStore().getListState(
                    new ListStateDescriptor<>("live-camera-last-jpeg-v1",byte[].class));
            if(context.isRestored())for(byte[] jpeg:previous.get())restored.add(jpeg);
        }
    }
    @Override public void snapshotState(FunctionSnapshotContext context)throws Exception{
        if(detector instanceof CheckpointedFunction stateful)stateful.snapshotState(context);
        if(previous!=null){
            previous.clear();
            if(last!=null)previous.add(last);
            else for(byte[] jpeg:restored)previous.add(jpeg);
        }
    }
    @Override public void open(OpenContext context)throws Exception{
        if(directory!=null)media=Path.of(directory).toRealPath();
        transferred=getRuntimeContext().getMetricGroup().counter("liveCameraJpegBytes");
        detector.setRuntimeContext(getRuntimeContext());
        detector.open(context);
    }
    @Override public Tuple3<String,String,String> map(Tuple2<Tuple3<String,String,String>,byte[]> packet)throws Exception{
        var row=packet.f0;
        if(media==null)return detector.map(row);
        var pair=KafkaSupport.JSON.readTree(row.f2);
        var event=FastLaneEnvelope.decode(KafkaSupport.JSON,pair.required("wire").asText()).event().frame();
        try(var images=new Images()){
            images.stage(media,event.frameRef(),packet.f1);
            transferred.inc(packet.f1.length);
            if(!pair.path("clipFirst").asBoolean())
                for(byte[] jpeg:restored)images.stage(media,media.resolve(name(jpeg)).toString(),jpeg);
            var out=detector.map(row);
            var result=FastLaneEnvelope.decode(KafkaSupport.JSON,out.f2).detection();
            if(result!=null && "ok".equals(result.status())){
                last=packet.f1;
                restored.clear();
            }
            return out;
        }
    }
    @Override public void close()throws Exception{detector.close();}
}
