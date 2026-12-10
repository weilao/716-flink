package org.example.marine.embedded;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.awt.Color;
import java.awt.RenderingHints;
import java.awt.image.BufferedImage;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.imageio.ImageIO;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.util.Collector;

/** Immutable camera/radar snapshot bindings and the two independent slow-lane triggers. */
final class DesktopModelWork {
    private static final com.fasterxml.jackson.databind.ObjectMapper JSON=EmbeddedJob.JSON;
    static final class Media {
        private final JsonNode clips;
        private final JsonNode radar;
        private final Map<String,JsonNode> byTime=new HashMap<>();
        private final Path images;
        private final Path photos;
        Media(JsonNode c) throws Exception {
            JsonNode manifest=JSON.readTree(Files.readAllBytes(Path.of(c.required("frameManifest").asText())));
            if(!"camera-frames/1".equals(manifest.required("schema").asText())) throw new IllegalArgumentException("Unsupported frame manifest");
            clips=manifest.required("clips");
            radar=manifest.path("radar");
            images=Path.of(c.required("frames").asText()).toRealPath();
            photos=Path.of(c.path("photoDirectory").asText(images.toString())).toAbsolutePath().normalize();
            var groups=clips.fields();
            while(groups.hasNext()){
                var group=groups.next();
                for(var ref:group.getValue()){
                    if(byTime.put(key(group.getKey(),ref.required("eventTimeUs").asLong(),basename(ref.required("path").asText())),ref)!=null)
                        throw new IllegalArgumentException("Duplicate camera frame in manifest");
                }
            }
        }
        JsonNode byIndex(String clip,int index){return clips.required(clip).required(Integer.toString(index));}
        static String basename(String ref) {
            String path=ref;
            if(ref.startsWith("http://")||ref.startsWith("https://"))path=URI.create(ref).getPath();
            return path.substring(path.lastIndexOf('/')+1);
        }
        static String key(String clip,long time,String name){return clip+"\n"+time+"\n"+name;}
        JsonNode frame(String clip,int index,long time,String source){
            var frame=byIndex(clip,index);
            if(frame.required("eventTimeUs").asLong()!=time || frame.required("frameIndex").asInt()!=index
                    || !basename(source).equals(basename(frame.required("path").asText())))
                throw new IllegalArgumentException("Camera replay differs from frozen frame manifest: "+clip+"/"+index);
            return frame;
        }
        byte[] read(JsonNode ref) throws Exception {
            Path path=images.resolve(ref.required("path").textValue()).toRealPath();
            if(!path.startsWith(images))throw new IllegalArgumentException("Frame outside configured root");
            byte[] data=Files.readAllBytes(path);
            if(!EmbeddedJob.hash(data).equals(ref.required("sha256").asText()))throw new java.io.IOException("Review frame SHA-256 mismatch");
            return data;
        }
        ObjectNode publish(byte[] bytes,String suffix,String event) throws Exception {
            String sha=EmbeddedJob.hash(bytes),relative="review-media/"+sha+suffix;
            Path root=photos.toRealPath(), dir=Files.createDirectories(root.resolve("review-media")).toRealPath();
            if(!dir.startsWith(root)) throw new java.io.IOException("Review media outside configured root");
            Path dst=dir.resolve(sha+suffix);
            if(!Files.exists(dst)){
                Path tmp=Files.createTempFile(dir,".write-",".tmp");
                try{ Files.write(tmp,bytes); Files.move(tmp,dst,StandardCopyOption.ATOMIC_MOVE); }
                catch(java.nio.file.FileAlreadyExistsException raced){ /* same immutable object */ }
                finally{ Files.deleteIfExists(tmp); }
            }
            if(!EmbeddedJob.hash(Files.readAllBytes(dst)).equals(sha))throw new java.io.IOException("Corrupted published review image");
            return JSON.createObjectNode().put("eventId",event).put("path",relative).put("sha256",sha);
        }
    }

    static final class Reports extends RichFlatMapFunction<String,String> {
        private final String cfg,version;
        private transient Media media;
        private transient int every;
        private transient String fusionVersion,detectorVersion;
        Reports(String cfg,String version){this.cfg=cfg;this.version=version;}
        @Override public void open(OpenContext ctx)throws Exception{
            var c=JSON.readTree(cfg); media=new Media(c); every=c.path("reportEveryFrames").asInt(1);
            fusionVersion=c.required("cameraFusionVersion").textValue();detectorVersion=detectorVersion(c);
            var manifest=JSON.readTree(Files.readAllBytes(Path.of(c.required("frameManifest").asText())));
            if (c.path("reportEveryFrames").asInt(1)!=manifest.required("reportEveryFrames").intValue()) {
                throw new IllegalArgumentException("Frame manifest and report cadence differ");
            }
            if(every<1)throw new IllegalArgumentException("reportEveryFrames must be positive");
        }
        @Override public void flatMap(String row,Collector<String> out)throws Exception{
            var wrapper=JSON.readTree(row);
            if(!"tracks".equals(wrapper.required("stream").asText()))return;
            var f=wrapper.required("payload");
            int i=f.required("frameIndex").asInt();
            if((i-1)%every!=0)return;
            String clip=f.required("clipId").textValue();
            long time=f.required("event_time_us").asLong();
            var ref=media.frame(clip,i,time,f.required("frameRef").asText());
            var snap=snapshot(f.required("scenarioId").asText(),f.required("runId").asText(),clip,time);
            snap.put("frame_index",i);
            snap.set("camera",ref);
            snap.set("radar_source",media.radar.required(clip));
            var sit=snap.putObject("situation");
            sit.put("detection_status",f.required("detectionStatus").asText());
            var tracks=sit.putArray("surface_tracks");
            for(var obs:f.required("tracks")){
                var track=obs.required("track");
                var view=tracks.addObject().put("target_id",track.required("targetId").asText());
                for(String field:List.of("operatorNumber","canonicalEntityId","entityVersion","rangeM","radialVelocityMps"))
                    if(track.hasNonNull(field))view.set(field,track.get(field));
                if(obs.hasNonNull("bbox"))view.set("image_box",obs.get("bbox"));
                if(obs.hasNonNull("radarStatus"))view.set("radar_status",obs.get("radarStatus"));
            }
            sit.set("radar_sweep_time_us",f.path("radar_sweep_time_us"));
            var report=request(snap,version);
            report.put("requestId",reportId(snap.required("snapshot_id").asText(),i,ref,media.radar.required(clip),fusionVersion,detectorVersion,version));
            report.put("workType","REPORT");
            out.collect(report.toString());
        }
    }
    static String reportId(String snapshotId,int index,JsonNode frame,JsonNode radar,String fusion,String detector,String generation)throws Exception{
        var identity=JSON.createArrayNode().add("camera-radar-report/1").add(snapshotId).add(index)
                .add(frame.required("sha256").asText()).add(radar.required("sha256").asText()).add(fusion).add(detector).add(generation);
        return EmbeddedJob.hash(identity.toString().getBytes(StandardCharsets.UTF_8));
    }
    private static String detectorVersion(JsonNode config)throws Exception{
        String sha=config.required("cameraDetectorSha256").asText();
        double confidence=config.path("cameraConfidence").asDouble(.40),iou=config.path("cameraNmsIou").asDouble(.45);
        if(!Double.isFinite(confidence)||!Double.isFinite(iou)||confidence<0||confidence>1||iou<0||iou>1)
            throw new IllegalArgumentException("Invalid camera detection threshold");
        if(confidence==.40 && iou==.45)return sha;
        return EmbeddedJob.hash(JSON.createArrayNode().add(sha).add(confidence).add(iou).toString().getBytes(StandardCharsets.UTF_8));
    }
    /** Enumerate the expected report IDs from immutable replay inputs, prior to inference. */
    public static void main(String[] args)throws Exception{
        if(args.length!=3)throw new IllegalArgumentException("Expected job.json fusion.json output.json");
        var c=JSON.readTree(Files.readAllBytes(Path.of(args[0])));
        var manifest=JSON.readTree(Files.readAllBytes(Path.of(c.required("frameManifest").asText())));
        String generation=FusedReplayJob.generationVersion(c,true);
        String fusion=EmbeddedJob.hash(EmbeddedJob.sorted(JSON.readTree(Files.readAllBytes(Path.of(args[1])))).toString().getBytes(StandardCharsets.UTF_8));
        var planned=JSON.createArrayNode();
        for(var entry:manifest.required("expectedReportFrames")){
            String clip=entry.required("clipId").asText();
            int i=entry.required("frameIndex").intValue();
            var ref=manifest.required("clips").required(clip).required(String.valueOf(i));
            var snapshot=snapshot(c.required("scenarioId").asText(),c.required("runId").asText(),clip,ref.required("eventTimeUs").asLong());
            var record=planned.addObject().put("snapshotId",snapshot.required("snapshot_id").asText()).put("clipId",clip).put("frameIndex",i);
            record.put("requestId",reportId(record.required("snapshotId").asText(),i,ref,manifest.required("radar").required(clip),
                    fusion,detectorVersion(c),generation));
        }
        Files.writeString(Path.of(args[2]),planned.toPrettyString(),java.nio.file.StandardOpenOption.CREATE_NEW);
    }

    private static ObjectNode snapshot(String scenario,String run,String clip,long time){
        return JSON.createObjectNode().put("snapshot_id",scenario+"/"+run+"/"+clip+"/"+time)
                .put("platform_id",scenario).put("replay_id",run).put("clip_id",clip)
                .put("event_time_us",time).put("event_time_ms",Math.floorDiv(time,1000))
                .put("time_basis","USVTrack camera/radar event time");
    }
    private static ObjectNode request(ObjectNode snap,String version)throws Exception{
        var r=JSON.createObjectNode().put("snapshotId",snap.required("snapshot_id").asText())
                .put("imageId",snap.required("snapshot_id").asText()).put("generationVersion",version);
        r.set("snapshot",snap);
        r.putObject("summary").put("inputProfile","camera_radar");
        r.put("requestId",EmbeddedJob.hash(EmbeddedJob.sorted(r).toString().getBytes(StandardCharsets.UTF_8)));
        return r;
    }
    static final class Reviews extends RichFlatMapFunction<Tuple3<String,String,String>,String> {
        private final String cfg,version;
        private transient Media media;
        private transient boolean visual, separate;
        Reviews(String cfg,String version){this.cfg=cfg;this.version=version;}
        @Override public void open(OpenContext ctx)throws Exception{
            var c=JSON.readTree(cfg); media=new Media(c);visual=c.path("vllmMixedInput").asBoolean() || c.path("vllmPhotoInput").asBoolean();
            String mode=c.path("reviewImageMode").asText("montage");
            if(!List.of("montage","separate").contains(mode))throw new IllegalArgumentException("Unknown reviewImageMode: "+mode);
            separate="separate".equals(mode);
        }
        @Override public void flatMap(Tuple3<String,String,String> row,Collector<String> out)throws Exception{
            var msg=JSON.readTree(row.f2);
            if(List.of("RECEIPT","RESULT","EXPIRE").contains(msg.required("kind").asText()))return;
            ObjectNode original=(ObjectNode)JSON.readTree(msg.required("body").asText());
            var anomaly=original.required("anomaly");
            String clip=anomaly.required("clipId").asText(), target=anomaly.path("targetId").asText("");
            long now=anomaly.required("eventTimeUs").asLong();
            ObjectNode snap=snapshot(row.f0,row.f1,clip,now);
            snap.put("observation_type",anomaly.required("type").asText());
            var frozen=JSON.createObjectNode();
            frozen.set("reviewInput",original);
            var bundle=original.path("evidenceBundle");
            String candidate=anomaly.path("candidateTrackId").asText("");
            if(candidate.isBlank() && bundle.at("/hypothesis/candidates").size()==1)
                candidate=bundle.at("/hypothesis/candidates/0").asText();
            ObjectNode photo=null;
            if(visual && !target.isBlank() && !candidate.isBlank() && !target.equals(candidate)){
                var crops=bundle.path("crops");
                Crop past=crop(media,crops,candidate), current=crop(media,crops,target);
                if(past!=null && current!=null && !past.frame.required("sha256").equals(current.frame.required("sha256"))){
                    BufferedImage sheet=new BufferedImage(640,264,BufferedImage.TYPE_INT_RGB);
                    var g=sheet.createGraphics();
                    try{
                        g.setColor(Color.BLACK);g.fillRect(0,0,640,264);
                        g.setColor(Color.WHITE);g.drawString("A: candidate",10,18);g.drawString("B: current",330,18);
                        g.setRenderingHint(RenderingHints.KEY_INTERPOLATION,RenderingHints.VALUE_INTERPOLATION_BILINEAR);
                        draw(g,past.pixels,0);draw(g,current.pixels,320);
                    }finally{g.dispose();}
                    String event=snap.required("snapshot_id").asText();
                    photo=media.publish(png(sheet),".png",event);
                    if(separate){
                        var views=photo.putArray("views");
                        views.add(past.publish(media,"candidate"));views.add(current.publish(media,"current"));
                    }
                    var comp=frozen.putObject("comparison").put("candidateTrackId",candidate).put("currentTrackId",target)
                            .put("layout","A=candidate:left,B=current:right").put("sha256",photo.required("sha256").asText())
                            .put("appearanceMetric","normalized_rgb_4x4x4_histogram_intersection")
                            .put("appearanceSimilarity",appearance(past.pixels,current.pixels));
                    comp.set("candidate",past.description());comp.set("current",current.description());
                }
            }
            // Retry attempts are transport identities. The typed frozen input is retained for revision replies.
            var identity=original.deepCopy(); identity.remove("attemptId");
            String ev=EmbeddedJob.hash(EmbeddedJob.sorted(identity).toString().getBytes(StandardCharsets.UTF_8));
            String entity=anomaly.path("canonicalEntityId").asText(target);
            if(entity.isBlank())entity=clip;
            long expected=original.path("expectedEntityVersions").path(entity).asLong(anomaly.path("expectedVersion").asLong(0));
            out.collect(ReviewWorkflow.request(request(snap,version),entity,expected,ev,Math.floorDiv(now,1000),
                    Math.floorDiv(original.required("expiresAtUs").asLong(),1000),frozen,photo).toString());
        }
    }
    private record Crop(JsonNode source,JsonNode frame,BufferedImage pixels){
        ObjectNode publish(Media media,String role)throws Exception{
            var image=media.publish(png(pixels),".png",source.required("id").asText());
            return image.put("role",role);
        }
        JsonNode description()throws Exception{
            var d=JSON.createObjectNode().put("cropId",source.required("id").asText()).put("trackId",source.required("targetId").asText())
                    .put("frameSha256",frame.required("sha256").asText()).put("cropSha256",EmbeddedJob.hash(png(pixels)));
            d.set("frame",frame); d.set("box",source.required("box"));return d;
        }
    }
    private static Crop crop(Media m,JsonNode choices,String target)throws Exception{
        for(var c:choices){
            if(!target.equals(c.path("targetId").asText()) || !c.hasNonNull("frameRef") || !c.hasNonNull("box"))continue;
            var ref=m.byTime.get(Media.key(c.required("clipId").asText(),c.required("eventTimeUs").asLong(),Media.basename(c.required("frameRef").asText())));
            if(ref==null)continue;
            var img=ImageIO.read(new ByteArrayInputStream(m.read(ref)));
            if(img==null)throw new java.io.IOException("Undecodable frozen crop image");
            var b=c.required("box");
            int x=Math.max(0,(int)Math.floor(b.required("x1").asDouble())),y=Math.max(0,(int)Math.floor(b.required("y1").asDouble()));
            int w=Math.min(img.getWidth(),(int)Math.ceil(b.required("x2").asDouble()))-x,
                    h=Math.min(img.getHeight(),(int)Math.ceil(b.required("y2").asDouble()))-y;
            if(w>0 && h>0)return new Crop(c,ref,img.getSubimage(x,y,w,h));
        }
        return null;
    }
    private static void draw(java.awt.Graphics2D g,BufferedImage image,int left){
        double scale=Math.min(320.0/image.getWidth(),240.0/image.getHeight());
        int w=Math.max(1,(int)Math.round(image.getWidth()*scale)),h=Math.max(1,(int)Math.round(image.getHeight()*scale));
        g.drawImage(image,left+(320-w)/2,24+(240-h)/2,w,h,null);
    }
    private static double[] histogram(BufferedImage image){
        double[] bins=new double[64];
        double area=(double)image.getWidth()*image.getHeight();
        for(int y=0;y<image.getHeight();y++)for(int x=0;x<image.getWidth();x++){
            int rgb=image.getRGB(x,y);
            int bin=((rgb>>>22)&3)*16+((rgb>>>14)&3)*4+((rgb>>>6)&3);
            bins[bin]++;
        }
        for(int i=0;i<bins.length;i++) bins[i]/=area;
        return bins;
    }
    private static double appearance(BufferedImage left,BufferedImage right){
        double[] a=histogram(left),b=histogram(right);
        double score=0;
        for(int i=0;i<a.length;i++)score+=Math.min(a[i],b[i]);
        return Math.max(0,Math.min(1,score));
    }
    private static byte[] png(BufferedImage image)throws Exception{
        var buf=new ByteArrayOutputStream();
        if(!ImageIO.write(image,"png",buf))throw new java.io.IOException("PNG writer unavailable");
        return buf.toByteArray();
    }
    private DesktopModelWork(){}
}
