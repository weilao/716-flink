from pathlib import Path
from tempfile import TemporaryDirectory

from PIL import Image, ImageChops, ImageDraw
import numpy as np

from camera_motion import MotionFrameCache, estimate_background_motion, motion_frame


def _textured_frame() -> Image.Image:
    image = Image.new("RGB", (640, 360), (220, 225, 228))
    draw = ImageDraw.Draw(image)
    for x in range(0, 640, 28):
        draw.rectangle((x, 100 + (x % 3) * 5, x + 14, 220), fill=(70 + x % 80, 100, 90))
    for y in range(130, 221, 18):
        draw.line((0, y, 640, y + 20), fill=(25, 45, 50), width=3)
    draw.rectangle((0, 230, 640, 360), fill=(110, 145, 165))
    return image


def test_background_motion_uses_stable_bank_blocks_and_masks_vessels():
    previous = _textured_frame()
    current = ImageChops.offset(previous, 16, -8)
    estimate = estimate_background_motion(
        motion_frame(previous), motion_frame(current), [(250, 120, 400, 230)], [(245, 118, 395, 228)])

    assert estimate.confidence >= 0.30
    assert abs(estimate.dx_px - 16) <= 8
    assert abs(estimate.dy_px + 8) <= 8
    assert estimate.inlier_fraction >= 0.30


def test_untextured_background_returns_low_confidence():
    image = motion_frame(Image.new("RGB", (640, 360), (180, 180, 180)))

    estimate = estimate_background_motion(image, image, [])

    assert estimate.confidence == 0
    assert estimate.dx_px == 0
    assert estimate.dy_px == 0


def test_wide_pan_ignores_lens_fixed_foreground():
    rng = np.random.default_rng(41)
    texture = Image.fromarray(rng.integers(25, 232, (135, 240), dtype=np.uint8))
    previous = texture.resize((1920, 1080), Image.Resampling.BILINEAR)
    current = ImageChops.offset(previous, -56, 8)
    spot = previous.crop((650, 200, 1050, 480))
    current.paste(spot, (650, 200))
    estimate = estimate_background_motion(motion_frame(previous), motion_frame(current), [])
    assert estimate.confidence >= .35
    assert abs(estimate.dx_px + 56) < 4
    assert abs(estimate.dy_px - 8) < 4


def test_small_images_and_dimension_changes_degrade_without_failure():
    small = motion_frame(Image.new("RGB", (8, 8)))
    normal = motion_frame(_textured_frame())
    for previous, current in ((small, small), (small, normal)):
        estimate = estimate_background_motion(previous, current, [])
        assert estimate.confidence == 0
        assert estimate.dx_px == 0
        assert estimate.dy_px == 0


def test_detector_fallback_uses_frame_index_with_out_of_order_responses():
    with TemporaryDirectory() as folder:
        images = Path(folder) / "img1"
        images.mkdir()
        first, second, third = (images / f"{timestamp}.000.jpg" for timestamp in (1, 2, 10))
        texture = _textured_frame()
        texture.save(first)
        ImageChops.offset(texture, 11, -5).save(second)
        ImageChops.offset(texture, 21, -6).save(third)
        cache = MotionFrameCache()

        late = {"detections": []}
        assert cache.complete_detection(late, third, 3)
        assert late["camera_motion"]["previous_frame_index"] == 2
        assert late["camera_motion"] == cache.estimate(third, 3, [])
        native = {"boxes": [], "camera_motion": {"previous_frame_index": 1, "confidence": .8}}
        assert not cache.complete_detection(native, second, 2)
        assert native["camera_motion"]["confidence"] == .8
        first_response = {"boxes": []}
        assert not cache.complete_detection(first_response, first, 1)
        assert not cache.complete_detection(first_response, third, 2)
        assert "camera_motion" not in first_response
