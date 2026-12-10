package cn.ship716.nav.replay;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;

public final class UsvTrackReplayRunner {
    @FunctionalInterface
    public interface EventPublisher {
        void publish(NavInputEvent event) throws Exception;
    }

    private final UsvTrackClipReader reader = new UsvTrackClipReader();

    public void replay(Path path, boolean sceneMode, String sequence, String scenarioId, String runId,
                       FaultInjectionConfig faults, EventPublisher publisher) throws Exception {
        if (sceneMode && sequence != null) throw new IllegalArgumentException("A sequence is valid only in clip mode");
        for (Path clip : clips(path, sceneMode)) {
            for (NavInputEvent event : reader.read(clip, sequence, scenarioId, runId, faults)) publisher.publish(event);
        }
    }

    public List<Path> clips(Path root, boolean sceneMode) throws IOException {
        if (!sceneMode) return List.of(root);
        try (var entries = Files.list(root)) {
            List<Path> clips = entries.filter(Files::isDirectory).filter(p -> Files.isDirectory(p.resolve("img1")))
                    .sorted(Comparator.comparing(p -> p.getFileName().toString())).toList();
            if (clips.isEmpty()) throw new IOException("No clips in " + root);
            return clips;
        }
    }
}
