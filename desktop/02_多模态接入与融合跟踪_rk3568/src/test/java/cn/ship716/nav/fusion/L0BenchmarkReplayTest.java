package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.FusionConfig;
import cn.ship716.nav.contract.ImageFrameEvent;
import cn.ship716.nav.contract.RadarSweepEvent;
import cn.ship716.nav.replay.ClipBoundaryEvent;
import cn.ship716.nav.replay.NavInputEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class L0BenchmarkReplayTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test public void offlineReplayIsDeterministicWithEmptyFramesDuplicateAndLateSweep() throws Exception {
        var inputs = List.of(boundary(0, ClipBoundaryEvent.Phase.START), radar(0, 0), image(1, 0),
                radar(0, 10_000), image(2, 40_000), radar(320_000, 320_000), image(3, 320_000),
                radar(20_000, 330_000), boundary(330_000, ClipBoundaryEvent.Phase.END));
        var first = temporary.newFolder("first").toPath();
        var second = temporary.newFolder("second").toPath();
        L0BenchmarkReplay.replay(inputs, Map.of(), new FusionConfig(), 3, first);
        L0BenchmarkReplay.replay(inputs, Map.of(), new FusionConfig(), 3, second);
        var log = Files.readString(first.resolve("events.jsonl"));
        assertEquals(log, Files.readString(second.resolve("events.jsonl")));
        assertTrue(log.contains("LATE_RADAR"));
        assertTrue(log.contains("duplicate_sweep"));
        var mapper = new ObjectMapper();
        int expected = 1;
        for (String line : log.lines().toList()) {
            var row = mapper.readTree(line);
            if (!row.path("stream").asText().equals("frame")) continue;
            assertEquals(expected++, row.path("value").path("frameIndex").asInt());
            assertEquals(0, row.path("value").path("tracks").size());
        }
        assertEquals(4, expected);
    }

    private static NavInputEvent boundary(long time, ClipBoundaryEvent.Phase phase) {
        return NavInputEvent.boundary(new ClipBoundaryEvent("s", "r", "c", time, time, phase));
    }

    private static NavInputEvent radar(long time, long arrival) {
        return NavInputEvent.radar(new RadarSweepEvent("s", "r", "c", time, arrival, List.of()));
    }

    private static NavInputEvent image(int frame, long time) {
        return NavInputEvent.image(new ImageFrameEvent("s", "r", "c", time, time, "c/" + frame, frame), false);
    }
}
