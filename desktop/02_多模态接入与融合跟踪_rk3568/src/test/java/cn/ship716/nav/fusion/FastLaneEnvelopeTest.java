package cn.ship716.nav.fusion;

import cn.ship716.nav.contract.CameraMotionEstimate;
import cn.ship716.nav.contract.DetectionBox;
import cn.ship716.nav.contract.DetectionResult;
import cn.ship716.nav.contract.ImageFrameEvent;
import cn.ship716.nav.replay.NavInputEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;

import static org.junit.Assert.*;

public final class FastLaneEnvelopeTest {
    @Test
    public void preservesImageAndDetectionAcrossBothFormats() throws Exception {
        var mapper = new ObjectMapper();
        var event = NavInputEvent.image(new ImageFrameEvent("scenario", "run", "clip", 103, 108,
                "http://frames.local/船.jpg", 9), true);
        var motion = new CameraMotionEstimate(23.1, -4.2, .87, .8, 1.4, 1920, 1080, 8);
        var detection = new DetectionResult("scenario", "run", 103, 111,
                List.of(new DetectionBox(3, 4, 32, 44, .93, 1, "船")), 4.2, "ok", "detector", 6.5, motion);
        var image = new FastLaneEnvelope(17, event, detection, true, true);
        var current = FastLaneEnvelope.encode(mapper, image);
        var legacy = FastLaneEnvelope.PREFIX + mapper.writeValueAsString(image);
        assertNotEquals(legacy, current);
        assertTrue(FastLaneEnvelope.isImageEnvelope(mapper, current));
        assertTrue(FastLaneEnvelope.isImageEnvelope(mapper, legacy));
        assertEquals(image, FastLaneEnvelope.decode(mapper, current));
        assertEquals(image, FastLaneEnvelope.decode(mapper, legacy));
        assertThrows(IOException.class, () -> FastLaneEnvelope.decode(mapper, current + "AA"));
        var undecorated = image.withDetection(null);
        assertEquals(undecorated, FastLaneEnvelope.decode(mapper, FastLaneEnvelope.encode(mapper, undecorated)));
    }

    @Test
    public void readsV1DetectionWithoutCameraMotion() throws Exception {
        var mapper = new ObjectMapper();
        var event = NavInputEvent.image(new ImageFrameEvent("scenario", "run", "clip", 103, 108, "frame.jpg", 9),
                false);
        var detection = new DetectionResult("scenario", "run", 103, 111, List.of(), 4.2, "ok", "detector", 6.5);
        var envelope = new FastLaneEnvelope(17, event, detection);
        var v2 = FastLaneEnvelope.encode(mapper, envelope);
        byte[] v2Payload = Base64.getDecoder().decode(v2.substring(v2.indexOf(':') + 1));
        // V1 ends before the V2 camera-motion presence flag.
        var v1 = "__FAST_IMAGE_V1__:" + Base64.getEncoder().encodeToString(Arrays.copyOf(v2Payload, v2Payload.length - 1));
        assertTrue(FastLaneEnvelope.isImageEnvelope(mapper, v1));
        assertEquals(envelope, FastLaneEnvelope.decode(mapper, v1));
        assertEquals(envelope, FastLaneEnvelope.decode(mapper, v2));
    }
}
