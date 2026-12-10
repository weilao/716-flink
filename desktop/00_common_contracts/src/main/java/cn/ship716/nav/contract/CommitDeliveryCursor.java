package cn.ship716.nav.contract;

import java.io.IOException;
import java.util.TreeMap;

/** Monotonic acknowledgement boundary reconstructed from committed authority records. */
public final class CommitDeliveryCursor {
    @FunctionalInterface
    public interface Publish { void commit() throws IOException; }

    private final TreeMap<Long, String> committed = new TreeMap<>();

    public void restore(long sequence, String identity) throws IOException {
        String previous = committed.putIfAbsent(sequence, identity);
        if (previous != null && !previous.equals(identity))
            throw new IOException("Conflicting authoritative commit " + sequence);
    }

    public void validate() throws IOException {
        long expected = 1;
        for (long sequence : committed.keySet()) {
            if (sequence != expected++) throw new IOException("Incomplete authoritative commit journal");
        }
    }

    public boolean deliver(long sequence, String identity, Publish publish) throws IOException {
        String previous = committed.get(sequence);
        if (previous != null) {
            if (!previous.equals(identity)) throw new IOException("Authority diverged at commit " + sequence);
            return false;
        }
        long expected = committed.isEmpty() ? 1 : committed.lastKey() + 1;
        if (sequence != expected) throw new IOException("Missing predecessor of commit " + sequence);
        publish.commit();
        restore(sequence, identity);
        return true;
    }
}
