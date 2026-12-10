package org.example.marine.embedded;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.flink.streaming.api.operators.OperatorSnapshotFinalizer;
import org.apache.flink.streaming.api.operators.OperatorSnapshotFutures;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.example.marine.embedded.AsyncDeltaStoreTest.*;
import static org.junit.jupiter.api.Assertions.*;

/** Exercises the real Flink finalizer; only the native ready notification is gated. */
public final class PendingParentCheckpointTest {
    private record Cut(AsyncKvCheckpointFiles.Ticket ticket, JsonNode ref, CompletableFuture<Void> ack) {
        void release() throws IOException {
            Path local=ticket.localDirectory();
            Files.move(local.resolve("held.json"),local.resolve("ready.json"),StandardCopyOption.ATOMIC_MOVE);
        }
    }

    private static Cut start(AsyncKvCheckpointFiles files, int cp, int selected, Cut candidate,
                             boolean useParent, boolean corrupt) throws Exception {
        var ticket=files.reserve(cp);
        if (candidate!=null) assertTrue(ticket.pinPendingParent(STAGE,candidate.ref().toString()));
        int start=useParent?candidate.ref().get("end").asInt():0;
        int end=PROMPT+selected-1;
        String kind=start==0?"baseline":(end==start?"reuse":"delta");
        ObjectNode meta=EmbeddedJob.JSON.createObjectNode().put("requestId","R").put("stageId",STAGE)
                .put("format","test").put("modelSha256","1".repeat(64))
                .put("inputSha256",digest(RAW.getBytes(StandardCharsets.UTF_8))).put("phase","decode")
                .put("kvEnd",end).put("kvCoveredOutputTokens",selected-1).put("promptLength",PROMPT)
                .put("start",start).put("end",end).put("kind",kind).put("prefix",digest(tokens(end).getBytes(StandardCharsets.UTF_8)));
        JsonNode ref=EmbeddedJob.JSON.readTree(ticket.incrementalReference("R",STAGE,tokens(selected),meta.toString(),
                candidate==null?null:candidate.ref().toString()));
        var ready=EmbeddedJob.JSON.createObjectNode().put("checkpoint",cp);
        var entry=ready.putArray("objects").addObject().put("stageId",STAGE).put("bytes",end-start);
        entry.set("metadata",meta);
        if (start<end) {
            byte[] data=new byte[end-start];
            for (int i=0;i<data.length;i++) data[i]=(byte)(i+start);
            Files.write(ticket.localDirectory().resolve("part.kv"),data);
            entry.put("file","part.kv").put("sha256",corrupt?"0".repeat(64):digest(data));
        }
        Files.writeString(ticket.localDirectory().resolve("held.json"),ready.toString());
        files.submit(ticket);
        var futures=new OperatorSnapshotFutures();
        files.bind(cp,futures);
        return new Cut(ticket,ref,CompletableFuture.runAsync(()->{
            try { OperatorSnapshotFinalizer.create(futures); }
            catch(Exception error) { throw new CompletionException(error); }
        }));
    }

    private static void assertWaitingAfterPrivateUpload(Cut cut, boolean hasPart) throws Exception {
        cut.release();
        long limit=System.nanoTime()+TimeUnit.SECONDS.toNanos(8);
        while (Files.exists(cut.ticket().localDirectory()) && System.nanoTime()<limit) Thread.sleep(10);
        assertFalse(Files.exists(cut.ticket().localDirectory()),"The private upload blocked on the parent");
        Path child=manifest(cut.ref());
        assertFalse(Files.exists(child));
        try(var entries=Files.list(child.getParent())) {
            assertEquals(hasPart?1L:0L,entries.filter(p->p.toString().endsWith(".kv")).count());
        }
        assertFalse(cut.ack().isDone(),"Flink acknowledged a child before the parent's global completion");
    }

    private static AsyncKvCheckpointFiles store(Path work) throws IOException {
        return new AsyncKvCheckpointFiles(work.resolve("remote").toUri().toString(),work.resolve("local"),
                "job","op",0,"attempt",10000,true);
    }

    @Test void deltaTransfersBeforeBaseAndRestoresAfterExactConfirmation(@TempDir Path work) throws Exception {
        try(var files=store(work)) {
            var base=start(files,10,50,null,false,false);
            var child=start(files,11,55,base,true,false);
            assertWaitingAfterPrivateUpload(child,true);
            base.release();
            base.ack().get(8,TimeUnit.SECONDS);
            assertTrue(Files.exists(manifest(base.ref())));
            assertFalse(Files.exists(manifest(child.ref())));
            assertFalse(child.ack().isDone());
            files.complete(10);
            child.ack().get(8,TimeUnit.SECONDS);
            var chain=parts(child.ref());
            assertEquals(2,chain.size());
            assertEquals(parts(base.ref()).get(0),chain.get(0));
            assertEquals(5,chain.get(1).get("bytes").asInt());
            Files.delete(manifest(base.ref()));
            assertEquals("restored",AsyncKvCheckpointFiles.restore((list,meta)->{
                var paths=EmbeddedJob.JSON.readTree(list);
                var first=Files.readAllBytes(Path.of(paths.get(0).asText()));
                var last=Files.readAllBytes(Path.of(paths.get(1).asText()));
                assertEquals(PROMPT+49,first.length);
                assertArrayEquals(new byte[]{57,58,59,60,61},last);
                assertEquals(54,EmbeddedJob.JSON.readTree(meta).get("kvCoveredOutputTokens").asInt());
                return "restored";
            },RAW,tokens(55),child.ref()));
            files.complete(11);
            files.abort(10);
            assertTrue(Files.exists(manifest(child.ref())));
        }
    }

    @Test void abortAndLateCompletionCannotPublishChild(@TempDir Path work) throws Exception {
        try(var files=store(work)) {
            var base=start(files,10,50,null,false,false);
            var child=start(files,11,55,base,true,false);
            assertWaitingAfterPrivateUpload(child,true);
            files.abort(10);
            assertThrows(ExecutionException.class,()->child.ack().get(8,TimeUnit.SECONDS));
            base.release();
            files.complete(10);
            files.complete(11);
            assertFalse(Files.exists(manifest(child.ref())));
            assertFalse(Files.exists(manifest(base.ref())));
        }
    }

    @Test void failedBaseUploadDeclinesAlreadyTransferredDelta(@TempDir Path work) throws Exception {
        try(var files=store(work)) {
            var base=start(files,10,50,null,false,true);
            var child=start(files,11,55,base,true,false);
            assertWaitingAfterPrivateUpload(child,true);
            base.release();
            assertThrows(ExecutionException.class,()->base.ack().get(8,TimeUnit.SECONDS));
            assertThrows(ExecutionException.class,()->child.ack().get(8,TimeUnit.SECONDS));
            files.complete(10);
            assertFalse(Files.exists(manifest(base.ref())));
            assertFalse(Files.exists(manifest(child.ref())));
        }
    }

    @Test void subsumptionDoesNotSubstituteForExactCompletion(@TempDir Path work) throws Exception {
        try(var files=store(work)) {
            var base=start(files,10,50,null,false,false);
            var child=start(files,11,50,base,true,false);
            assertWaitingAfterPrivateUpload(child,false);
            base.release();
            base.ack().get(8,TimeUnit.SECONDS);
            files.complete(12);
            files.complete(10);
            assertThrows(ExecutionException.class,()->child.ack().get(8,TimeUnit.SECONDS));
            assertFalse(Files.exists(manifest(child.ref())));
        }
    }

    @Test void cancellationOfChildLeavesParentUsable(@TempDir Path work) throws Exception {
        try(var files=store(work)) {
            var base=start(files,10,50,null,false,false);
            var child=start(files,11,55,base,true,false);
            assertWaitingAfterPrivateUpload(child,true);
            files.abort(11);
            base.release();
            base.ack().get(8,TimeUnit.SECONDS);
            files.complete(10);
            assertThrows(ExecutionException.class,()->child.ack().get(8,TimeUnit.SECONDS));
            assertFalse(Files.exists(manifest(child.ref())));
            assertTrue(Files.exists(manifest(base.ref())));
        }
    }

    @Test void nativeRebaselineIsIndependentOfTheOfferedParent(@TempDir Path work) throws Exception {
        try(var files=store(work)) {
            var base=start(files,10,50,null,false,false);
            var child=start(files,11,55,base,false,false);
            files.abort(10);
            child.release();
            child.ack().get(8,TimeUnit.SECONDS);
            assertEquals(1,parts(child.ref()).size());
            assertEquals(0,parts(child.ref()).get(0).get("start").asInt());
            files.complete(11);
        }
    }
}
