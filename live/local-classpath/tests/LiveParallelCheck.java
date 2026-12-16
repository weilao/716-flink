package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.DetectionResult;
import cn.ship716.nav.contract.ImageFrameEvent;
import cn.ship716.nav.replay.NavInputEvent;
import java.io.*;
import java.util.List;
import java.util.TreeMap;
import org.apache.flink.streaming.api.TimerService;
import static cn.ship716.nav.fusion.LiveIdentityCheck.check;

/** Drive the same per-key reorder state and processing clock as the live fusion function. */
public final class LiveParallelCheck {
    static final class Clock implements TimerService {
        long now=1000, due;
        public long currentProcessingTime() { return now; }
        public long currentWatermark() { return Long.MIN_VALUE; }
        public void registerProcessingTimeTimer(long at) { check(due==0,"duplicate timer");due=at; }
        public void deleteProcessingTimeTimer(long at) { check(due==at,"wrong timer");due=0; }
        public void registerEventTimeTimer(long at) { throw new AssertionError(); }
        public void deleteEventTimeTimer(long at) { throw new AssertionError(); }
    }
    static FastLaneEnvelope image(long seq) {
        int index=(int)seq*4+51;
        var frame=new ImageFrameEvent("s","r","clip",index*40_000L,index*40_000L+15,"photo"+index,index);
        return new FastLaneEnvelope(seq,NavInputEvent.image(frame,false),null,true,true);
    }
    static FastLaneEnvelope measured(long seq) {
        var e=image(seq);
        return e.withDetection(new DetectionResult("s","r",e.event().eventTimeUs(),e.event().emittedAtUs(),
                List.of(),100,"ok","live-sampled-onnx"));
    }
    public static void main(String[] args) throws Exception {
        var order=new FastLaneFusionFunction.DetectionOrder();
        var clock=new Clock();
        var buffer=new TreeMap<Long,FastLaneEnvelope>();
        order.announce(image(2),clock.now);
        check(order.poll(2,buffer,clock)==null && clock.due==1500,"tail deadline");
        clock.now=1040;
        buffer.put(3L,measured(3));
        check(order.poll(2,buffer,clock)==null && clock.due==1290,"missing seq 2");
        buffer.put(4L,measured(4));buffer.put(2L,measured(2));
        for(long i=2;i<=4;i++)check(order.poll(i,buffer,clock).seq()==i && clock.due==0,"3,4,2 reorder");
        order.announce(image(5),clock.now);
        buffer.put(6L,measured(6));
        check(order.poll(5,buffer,clock)==null && clock.due==1290,"did not wait");
        var bytes=new ByteArrayOutputStream();
        try(var output=new ObjectOutputStream(bytes)) { output.writeObject(order); }
        try(var input=new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            order=(FastLaneFusionFunction.DetectionOrder)input.readObject();
        }
        clock.now=1289;
        check(order.poll(5,buffer,clock)==null && clock.due==1290,"deadline moved on restore");
        clock.now=1290;
        var coast=order.poll(5,buffer,clock);
        check(coast.event().frame().equals(image(5).event().frame()) && coast.uniqueImageTimes()
                && coast.orderedLane() && "skipped".equals(coast.detection().status())
                && "live-reorder-timeout".equals(coast.detection().backend()),"wrong frame or status");
        check(order.poll(6,buffer,clock).seq()==6 && clock.due==0,"timer cleanup");
        for(long i=8;i<=13;i++)buffer.put(i,measured(i));
        check(order.poll(7,buffer,clock)==null,"invented unknown frame or boundary");
        order.announce(image(7),clock.now);
        check(order.poll(7,buffer,clock).seq()==7 && clock.due==0,"six-row limit");
        for(long i=8;i<=13;i++) check(order.poll(i,buffer,clock).seq()==i,"buffered order");
        order.announce(image(14),clock.now);
        check(order.poll(14,buffer,clock)==null,"missing tail");
        clock.now+=500;
        check(order.poll(14,buffer,clock).seq()==14 && clock.due==0,"tail stalled");
        order.announce(image(15),clock.now);
        for (long i=16;i<=27;i++) {
            var e=image(i);
            buffer.put(i,e.withDetection(new DetectionResult("s","r",e.event().eventTimeUs(),
                    e.event().emittedAtUs(),List.of(),0,"skipped","live-coast")));
        }
        check(order.poll(15,buffer,clock)==null && clock.due==clock.now+250,"coasts evicted a live measurement");
        clock.now+=225;
        buffer.put(15L,measured(15));
        check("ok".equals(order.poll(15,buffer,clock).detection().status()) && clock.due==0,
                "result within deadline lost to side-output burst");
        System.out.println("parallel: reorder, restore, deadline, count, exact metadata, tail passed");
    }
}
