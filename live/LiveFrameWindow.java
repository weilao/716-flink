package cn.ship716.nav.cluster;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

/** Bound the published but unprocessed frames. Keep headroom for detector failover. */
final class LiveFrameWindow {
    private static final int HEALTHY_LEAD = 2;
    private static final long STALL_NANOS = TimeUnit.MILLISECONDS.toNanos(650);
    // A brief gap between results while a replacement detector drains its queue is normal.
    private static final long REPEATED_STALL_NANOS = TimeUnit.SECONDS.toNanos(5);
    private final Path watermark;
    private final int capacity;
    private int acknowledged = -1;
    private long lastAdvance;
    private long recoveryCredit;
    private boolean draining;
    private boolean streamingDuringStall;

    LiveFrameWindow(Path watermark, int capacity) {
        this.watermark = watermark;
        this.capacity = capacity;
    }

    long beforeFrame(int published) throws Exception {
        if (capacity <= 0) return 0;
        long start=System.nanoTime();
        boolean blocked=false;
        while (!canSend(published, readWatermark(), System.nanoTime())) {
            blocked=true;
            TimeUnit.MILLISECONDS.sleep(12);
        }
        return blocked ? System.nanoTime()-start : 0;
    }

    private int readWatermark() throws IOException {
        try {
            return Integer.parseInt(Files.readString(watermark).trim());
        } catch (NoSuchFileException ignored) {
            return 0;
        }
    }

    boolean canSend(int published, int watermarkValue, long now) {
        int watermark = Math.min(watermarkValue, published);
        if (acknowledged < 0) {
            acknowledged = watermark;
            lastAdvance = now;
            draining = published - watermark > HEALTHY_LEAD;
        } else if (watermark > acknowledged) {
            streamingDuringStall = false;
            if (draining) recoveryCredit += watermark - acknowledged;
            acknowledged = watermark;
            lastAdvance = now;
        }
        int lead = published - acknowledged;
        if (lead < Math.min(HEALTHY_LEAD, capacity)) {
            draining = false;
            streamingDuringStall = false;
            recoveryCredit = 0;
            return true;
        }
        if (lead >= capacity) return false;
        long stallThreshold = draining ? REPEATED_STALL_NANOS : STALL_NANOS;
        if (streamingDuringStall || now - lastAdvance >= stallThreshold) {
            streamingDuringStall = true;
            draining = true;
            recoveryCredit = 0;
            return true;
        }
        if (draining && recoveryCredit >= 2) {
            // Keep publishing during catch-up, while retiring two queued frames for each new input.
            recoveryCredit -= 2;
            return true;
        }
        return false;
    }
}
