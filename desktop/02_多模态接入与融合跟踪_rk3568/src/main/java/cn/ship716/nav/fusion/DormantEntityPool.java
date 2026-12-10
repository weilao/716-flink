package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.DetectionBox;
import java.io.Serializable;
import java.util.*;

/** Bounded event-time index of confirmed entities without a live fragment. */
final class DormantEntityPool implements Serializable {
    record Entry(String entityId, String targetId, long lostUs, long stateUs, double x, double y,
                 double vx, double vy, double varianceX, double varianceY, double width, double height,
                 double confidence, Double rangeM, long revision, String frameRef,
                 double edgeExitScore, double egoMotionScore, double radarContinuityScore,
                 double formationScore, long expiresAtUs) implements Serializable {
        Entry(String entityId, String targetId, long lostUs, long stateUs, double x, double y,
              double vx, double vy, double varianceX, double varianceY, double width, double height,
              double confidence, Double rangeM, long revision, String frameRef) {
            this(entityId, targetId, lostUs, stateUs, x, y, vx, vy, varianceX, varianceY, width, height,
                    confidence, rangeM, revision, frameRef, 0, 0, 0, 0, Long.MAX_VALUE);
        }

        boolean reaches(DetectionBox box, long time) {
            if (time < lostUs || time > expiresAtUs) return false;
            double dt = Math.max(0, (time - stateUs) / 1_000_000.0);
            double dx = (box.x1() + box.x2()) / 2 - (x + vx * dt);
            double dy = (box.y1() + box.y2()) / 2 - (y + vy * dt);
            double growth = 1 + dt * dt * (1 + 2 * egoMotionScore + 2 * edgeExitScore
                    + radarContinuityScore + formationScore);
            double sigmaX = Math.sqrt(Math.max(400, varianceX * growth));
            double sigmaY = Math.sqrt(Math.max(225, varianceY * growth));
            double ratio = (box.x2() - box.x1()) * (box.y2() - box.y1()) / Math.max(1, width * height);
            double areaPenalty = ratio < .015 ? .35 : ratio > 64 ? .35 : 1;
            double nis = dx * dx / (sigmaX * sigmaX) + dy * dy / (sigmaY * sigmaY);
            double gap = Math.max(0, (time - lostUs) / 1_000_000.0);
            double uncertainty = 3.0 * Math.hypot(sigmaX, sigmaY);
            double reachable = Math.max(60 + 100 * gap, Math.hypot(vx, vy) * gap + uncertainty
                    + 160 * edgeExitScore + 240 * egoMotionScore);
            return areaPenalty > 0 && nis <= 100 && Math.hypot(dx, dy) <= reachable;
        }
    }
    private final int capacity;
    private final long ttlUs;
    private final Map<String, Entry> entries = new LinkedHashMap<>();
    private final Map<String, Long> expiresAt = new LinkedHashMap<>();

    DormantEntityPool(int capacity, long ttlUs) { this.capacity = capacity; this.ttlUs = ttlUs; }

    Entry put(Entry entry) { return put(entry, entry.expiresAtUs() == Long.MAX_VALUE
            ? entry.lostUs() + ttlUs : entry.expiresAtUs()); }

    Entry put(Entry entry, long memoryExpiresAtUs) {
        entries.remove(entry.entityId());
        entries.put(entry.entityId(), entry);
        expiresAt.put(entry.entityId(), memoryExpiresAtUs);
        if (entries.size() <= capacity) return null;
        var first = entries.keySet().iterator().next();
        expiresAt.remove(first);
        return entries.remove(first);
    }

    boolean contains(String entityId) { return entries.containsKey(entityId); }

    Entry remove(String entityId) { expiresAt.remove(entityId); return entries.remove(entityId); }

    long expiresAt(String entityId) { return expiresAt.getOrDefault(entityId, Long.MIN_VALUE); }

    List<Entry> candidates(long time) {
        return entries.values().stream().filter(e -> time >= e.lostUs()
                && time < expiresAt.getOrDefault(e.entityId(), e.lostUs() + ttlUs)).toList();
    }

    List<Entry> expire(long time) {
        var expired = entries.values().stream().filter(e -> time >= expiresAt.getOrDefault(
                e.entityId(), e.lostUs() + ttlUs)).toList();
        expired.forEach(e -> { entries.remove(e.entityId()); expiresAt.remove(e.entityId()); });
        return expired;
    }

    List<Entry> candidates(DetectionBox box, long time) {
        return entries.values().stream().filter(e -> time < expiresAt.getOrDefault(
                e.entityId(), e.lostUs() + ttlUs) && e.reaches(box, time)).toList();
    }
}
