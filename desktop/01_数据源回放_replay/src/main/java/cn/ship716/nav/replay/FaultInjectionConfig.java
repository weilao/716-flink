package cn.ship716.nav.replay;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.Serializable;
import java.nio.file.Path;
import java.util.List;
import java.util.SplittableRandom;

public record FaultInjectionConfig(long seed, List<Window> radarDropWindows,
                                   List<RadarDelay> radarDelays, List<Window> detectionTimeoutWindows,
                                   double radarDropProbability, double detectionTimeoutProbability)
        implements Serializable {
    // Windows use microseconds since the first observation (radar or image) in the clip.
    public record Window(String clipId, long startUs, long endUs) implements Serializable {
        public Window {
            if (startUs < 0 || endUs <= startUs) throw new IllegalArgumentException("Invalid fault window");
        }

        boolean contains(String clip, long offsetUs) {
            return (clipId == null || clipId.equals(clip)) && startUs <= offsetUs && offsetUs < endUs;
        }
    }

    public record RadarDelay(Window window, long delayUs) implements Serializable {
        public RadarDelay {
            if (window == null || delayUs < 0) throw new IllegalArgumentException("Invalid radar delay");
        }
    }

    public FaultInjectionConfig {
        radarDropWindows = radarDropWindows == null ? List.of() : List.copyOf(radarDropWindows);
        radarDelays = radarDelays == null ? List.of() : List.copyOf(radarDelays);
        detectionTimeoutWindows = detectionTimeoutWindows == null ? List.of() : List.copyOf(detectionTimeoutWindows);
        if (!(radarDropProbability >= 0 && radarDropProbability <= 1)
                || !(detectionTimeoutProbability >= 0 && detectionTimeoutProbability <= 1)) {
            throw new IllegalArgumentException("Fault probabilities must be in [0, 1]");
        }
    }

    public static FaultInjectionConfig none() {
        return new FaultInjectionConfig(716, List.of(), List.of(), List.of(), 0, 0);
    }

    public static FaultInjectionConfig fromJson(Path path) throws IOException {
        return new ObjectMapper().readValue(path.toFile(), FaultInjectionConfig.class);
    }

    boolean dropRadar(String clip, long offsetUs) {
        return radarDropWindows.stream().anyMatch(w -> w.contains(clip, offsetUs))
                || draw(clip, offsetUs, 0x51AD) < radarDropProbability;
    }

    long radarDelayUs(String clip, long offsetUs) {
        return radarDelays.stream().filter(d -> d.window.contains(clip, offsetUs))
                .mapToLong(RadarDelay::delayUs).max().orElse(0);
    }

    boolean detectionTimeout(String clip, long offsetUs) {
        return detectionTimeoutWindows.stream().anyMatch(w -> w.contains(clip, offsetUs))
                || draw(clip, offsetUs, 0xDE7EC7) < detectionTimeoutProbability;
    }

    private double draw(String clip, long offsetUs, long salt) {
        return new SplittableRandom(seed ^ Long.rotateLeft(offsetUs, 21) ^ (31L * clip.hashCode()) ^ salt).nextDouble();
    }
}
