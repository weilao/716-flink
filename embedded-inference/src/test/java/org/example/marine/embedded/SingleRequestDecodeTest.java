package org.example.marine.embedded;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class SingleRequestDecodeTest {
    final SingleRequestDecode.Identity id = new SingleRequestDecode.Identity("ship", "request", "request/assessment/1");
    final SingleRequestDecode stage = new SingleRequestDecode(id);
    final AtomicInteger notifications = new AtomicInteger();
    final CountDownLatch entered = new CountDownLatch(1), allowStep = new CountDownLatch(1);
    Thread worker;

    class Engine implements SingleRequestDecode.Engine {
        final int limit, gatedStep;
        int count;
        boolean failExport;
        Engine(int limit, int gatedStep) { this.limit = limit; this.gatedStep = gatedStep; }
        public String start() { return ""; }
        public JsonNode step() throws Exception {
            ++count;
            if (count == gatedStep) {
                entered.countDown();
                assertTrue(allowStep.await(4, TimeUnit.SECONDS));
            }
            var result = EmbeddedJob.JSON.createObjectNode().put("done", count == limit);
            result.putArray("tokens").add(count);
            return result;
        }
        public SingleRequestDecode.Boundary freeze(SingleRequestDecode.Identity identity, long cp, String prefix) throws Exception {
            if (failExport) throw new IOException("injected export failure");
            return new SingleRequestDecode.Boundary(identity, cp, prefix, "kv-"+(count-1), new byte[]{(byte)count}, null);
        }
    }
    void launch(Engine engine) {
        worker = new Thread(() -> stage.run(engine, EmbeddedJob.JSON.createArrayNode(), notifications::incrementAndGet));
        worker.setDaemon(true);
        worker.start();
    }
    void join() throws Exception {
        worker.join(5000);
        assertFalse(worker.isAlive(), "worker or barrier did not finish");
        assertEquals(1, notifications.get());
    }
    @Test void hundredStepsOnlyNotifyOnce() throws Exception {
        launch(new Engine(100, -1)); join();
        assertEquals(100, EmbeddedJob.JSON.readTree(stage.finished.get().tokens()).size());
    }
    @Test void snapshotFencesOneStepAndResumesSameLoop() throws Exception {
        Engine engine = new Engine(100,51);launch(engine);
        assertTrue(entered.await(2,TimeUnit.SECONDS));
        var pause=stage.requestPause(12);allowStep.countDown();
        try {
            var boundary=stage.await(pause,2000);
            assertEquals(id,boundary.identity()); assertEquals(12,boundary.checkpoint());
            assertEquals(51,EmbeddedJob.JSON.readTree(boundary.tokens()).size());
            assertEquals("kv-50",boundary.metadata()); assertEquals(51,engine.count);
            assertEquals(0,notifications.get());assertFalse(stage.finished.isDone());
        } finally {stage.release(pause);}
        join(); assertEquals(100,engine.count);
    }
    @Test void completionAnswersBarrierWithoutServicingMailbox() throws Exception {
        launch(new Engine(1,1)); assertTrue(entered.await(2,TimeUnit.SECONDS));
        var pause=stage.requestPause(7); allowStep.countDown();
        try { assertTrue(stage.await(pause,2000).result().get("done").asBoolean()); }
        finally {stage.release(pause);}
        join();
        var late=stage.requestPause(8);
        try {assertSame(stage.finished.get(),stage.await(late,100));}
        finally {stage.release(late);}
    }
    @Test void expiredPauseCannotSupplyTheNextCheckpoint() throws Exception {
        launch(new Engine(3,1)); assertTrue(entered.await(2,TimeUnit.SECONDS));
        var first=stage.requestPause(41);
        try {assertThrows(TimeoutException.class,()->stage.await(first,10));}
        finally {stage.release(first);}
        var second=stage.requestPause(42);allowStep.countDown();
        try {assertEquals(42,stage.await(second,2000).checkpoint());}
        finally {stage.release(second);}
        join();
    }
    @Test void failedExportNeverReturnsAnOldSnapshot() throws Exception {
        Engine engine=new Engine(3,1);engine.failExport=true;launch(engine);
        assertTrue(entered.await(2,TimeUnit.SECONDS));var pause=stage.requestPause(9);allowStep.countDown();
        try {assertInstanceOf(IOException.class,assertThrows(ExecutionException.class,()->stage.await(pause,2000)).getCause());}
        finally {stage.release(pause);}
        join();
    }
}
