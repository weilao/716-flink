package org.example.marine.embedded;

import com.fasterxml.jackson.databind.JsonNode;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import org.apache.flink.streaming.api.operators.OperatorSnapshotFinalizer;
import org.apache.flink.streaming.api.operators.OperatorSnapshotFutures;

/** Exercises the real Flink finalizer and local filesystem without loading a model. */
public final class AsyncDeltaStoreTest {
    static final String RAW = "{ \"requestId\": \"R\", \"phaseRequestId\": \"R/assessment/1\" }", STAGE = "R/assessment/1";
    static final int PROMPT = 8;
    static String digest(byte[] data) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
    }
    static String tokens(int count) {
        var result = EmbeddedJob.JSON.createArrayNode();
        for (int i=1; i<=count; ++i) result.add(i);
        return result.toString();
    }
    static JsonNode put(AsyncKvCheckpointFiles files, int checkpoint, int count, JsonNode parent, String kind) throws Exception {
        return put(files,checkpoint,count,PROMPT+count-1,null,parent,kind);
    }
    static JsonNode put(AsyncKvCheckpointFiles files, int checkpoint, int count, int end,
                        String phase, JsonNode parent, String kind) throws Exception {
        var ticket = files.reserve(checkpoint);
        int start=parent==null?0:parent.get("end").asInt();
        var meta=EmbeddedJob.JSON.createObjectNode().put("requestId","R").put("stageId",STAGE)
                .put("format","test").put("modelSha256","1".repeat(64)).put("inputSha256",digest(RAW.getBytes(StandardCharsets.UTF_8)))
                .put("prefix",digest(tokens(end).getBytes(StandardCharsets.UTF_8))).put("kvCoveredOutputTokens",Math.max(0,count-1))
                .put("promptLength",PROMPT).put("start",start).put("end",end).put("kind",kind);
        if (phase!=null) meta.put("phase",phase).put("kvEnd",end);
        var binding = EmbeddedJob.JSON.readTree("full".equals(kind)
                ? ticket.reference("R",STAGE,tokens(count),meta.toString(),RAW)
                : ticket.incrementalReference("R",STAGE,tokens(count),meta.toString(),parent==null?null:parent.toString()));
        var ready=EmbeddedJob.JSON.createObjectNode().put("checkpoint",checkpoint);
        var object=ready.putArray("objects").addObject().put("stageId",STAGE);
        object.set("metadata",meta);
        if (kind.equals("reuse")) object.put("bytes",0);
        else {
            byte[] bytes = new byte[end-start];
            for (int i=0;i<bytes.length;i++) bytes[i]=(byte)(start+i);
            Files.write(ticket.localDirectory().resolve("0.kv"),bytes);
            object.put("file","0.kv").put("sha256",digest(bytes)).put("bytes",bytes.length);
        }
        Files.writeString(ticket.localDirectory().resolve("ready.json"),ready.toString());
        files.submit(ticket);
        var futures = new OperatorSnapshotFutures();
        files.bind(checkpoint,futures);
        OperatorSnapshotFinalizer.create(futures);
        return binding;
    }

    static Path manifest(JsonNode ref) { return Path.of(URI.create(ref.get("asyncKvManifest").asText())); }
    static JsonNode parts(JsonNode ref) throws Exception {
        return EmbeddedJob.JSON.readTree(Files.readAllBytes(manifest(ref))).get("entries").get(STAGE).get("parts");
    }
    static void verify(boolean value) { if (!value) throw new AssertionError(); }
    @org.junit.jupiter.api.Test
    void restorePartialPromptAndExtendItIntoDecode(@org.junit.jupiter.api.io.TempDir Path root) throws Exception {
        var remote=Files.createDirectory(root.resolve("objects"));
        var local=Files.createDirectory(root.resolve("staging"));
        try(var files=new AsyncKvCheckpointFiles(remote.toUri().toString(),local,"job","op",0,"attempt",10000,true)) {
            JsonNode base=put(files,1,0,3,"prefill",null,"baseline");
            JsonNode delta=put(files,2,0,7,"prefill",base,"delta");
            JsonNode reuse=put(files,3,0,7,"prefill",delta,"reuse");
            verify(parts(reuse).equals(parts(delta)));
            var first=put(files,4,1,PROMPT,"decode",reuse,"delta");
            verify(parts(first).size()==3 && parts(first).get(2).get("bytes").asInt()==1);
            String result=AsyncKvCheckpointFiles.restore((paths,meta)->{
                verify(EmbeddedJob.JSON.readTree(paths).size()==2);
                verify(EmbeddedJob.JSON.readTree(meta).required("kvEnd").intValue()==7);
                return "ok";
            },RAW,"[]",reuse);
            verify(result.equals("ok"));
        }
        try(var files=new AsyncKvCheckpointFiles(remote.toUri().toString(),local,"job","op",0,"full",10000,false)) {
            JsonNode full=put(files,5,0,PROMPT-1,"prefill",null,"full");
            String result=AsyncKvCheckpointFiles.restore((path,meta)->{
                verify(Files.size(Path.of(path))==PROMPT-1);
                verify(EmbeddedJob.JSON.readTree(meta).required("phase").asText().equals("prefill"));
                return "ok";
            },RAW,"[]",full);
            verify(result.equals("ok"));
        }
    }
    @org.junit.jupiter.api.Test
    void restoreAndRetainAcrossAttempts(@org.junit.jupiter.api.io.TempDir Path root) throws Exception {
        Path remote=Files.createDirectory(root.resolve("v2-objects")), stage=Files.createDirectory(root.resolve("v2-stage"));
        JsonNode first, delta, reuse;
        try (var a=new AsyncKvCheckpointFiles(remote.toUri().toString(),stage,"job","op",0,"a",10000,true)){
            first=put(a,10,50,null,"baseline");
        }
        Path baseBlob=Path.of(URI.create(parts(first).get(0).get("blob").asText()));
        byte[] base=Files.readAllBytes(baseBlob);
        // Parent manifest alone suffices to publish: the old payload is never downloaded or reuploaded.
        Files.delete(baseBlob);
        try (var b=new AsyncKvCheckpointFiles(remote.toUri().toString(),stage,"restored-job","op",1,"b",10000,true)){
            delta=put(b,1,55,first,"delta");
            reuse=put(b,2,55,delta,"reuse");
        }
        verify(parts(delta).size()==2 && parts(delta).get(1).get("bytes").intValue()==5 && parts(delta).equals(parts(reuse)));
        try (var children=Files.list(manifest(reuse).getParent())) { verify(children.noneMatch(p->p.toString().endsWith(".kv"))); }
        Files.write(baseBlob,base);
        // Retain only the new C2. Recovery must tolerate both older manifests being retired.
        Files.delete(manifest(first)); Files.delete(manifest(delta));
        String status=AsyncKvCheckpointFiles.restore((paths,meta)->{
            var blobs=EmbeddedJob.JSON.readTree(paths);
            verify(blobs.size()==2 && EmbeddedJob.JSON.readTree(meta).get("parts").size()==2);
            int position=0;
            for (var p:blobs) for (byte n:Files.readAllBytes(Path.of(p.asText()))) verify(n==(byte)position++);
            verify(position==PROMPT+54);
            return "import";
        },RAW,tokens(55),reuse);
        verify(status.equals("import"));
        Path localAttempt=stage.resolve("async-incremental-v2/job/op/0/a");
        var remoteAttempt=AsyncKvCheckpointFiles.address(first.get("asyncKvManifest").asText()).getParent().getParent();
        Files.delete(baseBlob.getParent().resolve("publishing"));
        var uncertain=AsyncKvCheckpointLease.collectUnpublished(localAttempt,remoteAttempt,java.util.Set.of(),true);
        verify(Files.exists(baseBlob) && !uncertain.protectedOrUncertain().isEmpty());
        var catalog=EmbeddedJob.JSON.createObjectNode().put("schema",1).put("attemptUri",remoteAttempt.toUri().toString())
            .put("allRestorePointsIncluded",true).put("lineageQuiesced",true);
        Path metadata=Files.writeString(Files.createDirectory(root.resolve("retained-cp13")).resolve("_metadata"),"cp13");
        catalog.putArray("restorePoints").addObject().put("metadataUri",metadata.toUri().toString())
               .put("metadataSha256",digest(Files.readAllBytes(metadata))).putArray("manifestUris").add(reuse.get("asyncKvManifest").asText());
        var gc=AsyncKvCheckpointLease.collectOffline(localAttempt,remoteAttempt,catalog,true);
        verify(Files.exists(baseBlob) && gc.protectedOrUncertain().contains(baseBlob.getParent().getFileName().toString()));
        Files.write(baseBlob,new byte[base.length]);
        verify(AsyncKvCheckpointFiles.restore((p,m)->p==null?"token":"wrong",RAW,tokens(55),reuse).equals("token"));
        catalog.putArray("restorePoints");
        gc=AsyncKvCheckpointLease.collectOffline(localAttempt,remoteAttempt,catalog,true);
        verify(!Files.exists(baseBlob) && !gc.unpublished().isEmpty());
    }
}

