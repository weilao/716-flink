package cn.ship716.nav.cluster;

import cn.ship716.nav.fusion.FastLaneEnvelope;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/** Ordered, single-owner detector for the legacy maxDetectionLagMs (non-adaptive) route. */
final class LiveCameraAdmission extends RichAsyncFunction<Tuple3<String,String,String>,Tuple3<String,String,String>> {
    private final RichMapFunction<Tuple3<String,String,String>,Tuple3<String,String,String>> detector;
    private final long maxLag;
    private transient ExecutorService worker;
    LiveCameraAdmission(RichMapFunction<Tuple3<String,String,String>,Tuple3<String,String,String>> detector,long maxLag) {
        this.detector=detector;
        this.maxLag=maxLag;
    }
    @Override public void open(OpenContext context) throws Exception {
        detector.setRuntimeContext(getRuntimeContext());
        worker=Executors.newSingleThreadExecutor();
        try {
            worker.submit(()->{ detector.open(context); return null; }).get();
        } catch (Exception failed) {
            worker.shutdownNow();
            throw failed;
        }
    }
    @Override public void asyncInvoke(Tuple3<String,String,String> input,ResultFuture<Tuple3<String,String,String>> result) {
        var row=Tuple3.of(input.f0,input.f1,input.f2);
        worker.execute(()->{
            try {
                var pair=KafkaSupport.JSON.readTree(row.f2);
                long age=System.currentTimeMillis()-pair.required("publishedAtMs").asLong();
                result.complete(List.of(age>=maxLag ? LiveBridge.skipped(row,
                        FastLaneEnvelope.decode(KafkaSupport.JSON,pair.required("wire").asText())) : detector.map(row)));
            } catch (Exception failure) { result.completeExceptionally(failure); }
        });
    }
    @Override public void close() throws Exception {
        if(worker==null || worker.isShutdown()) return;
        try { worker.submit(()->{ detector.close(); return null; }).get(120,TimeUnit.SECONDS); }
        finally { worker.shutdownNow(); }
    }
}
