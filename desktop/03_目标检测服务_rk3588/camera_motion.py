"""Lightweight, confidence-scored background translation for vessel video frames."""

from __future__ import annotations

from collections import OrderedDict
from concurrent.futures import Future
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from threading import Lock

import numpy as np
from numpy.lib.stride_tricks import sliding_window_view
from PIL import Image


@dataclass(frozen=True)
class MotionEstimate:
    dx_px: float
    dy_px: float
    confidence: float
    inlier_fraction: float
    residual_px: float
    image_width: int
    image_height: int

    def as_dict(self, previous_frame_index: int) -> dict[str, float | int]:
        return {
            "dx_px": self.dx_px,
            "dy_px": self.dy_px,
            "confidence": self.confidence,
            "inlier_fraction": self.inlier_fraction,
            "residual_px": self.residual_px,
            "image_width": self.image_width,
            "image_height": self.image_height,
            "previous_frame_index": previous_frame_index,
        }


@dataclass(frozen=True)
class MotionFrame:
    gray: np.ndarray
    width: int
    height: int


def motion_frame(image: Image.Image) -> MotionFrame:
    width, height = image.size
    thumb_width = min(240, width)
    thumb_height = max(1, round(height * thumb_width / width))
    gray = image.convert("L").resize((thumb_width, thumb_height), Image.Resampling.BILINEAR)
    return MotionFrame(np.asarray(gray, dtype=np.float32), width, height)


@lru_cache(maxsize=8)
def _timestamped_frames(directory: Path, directory_mtime_ns: int) -> tuple[Path, ...]:
    files = []
    for path in directory.iterdir():
        if path.suffix.lower() in {".jpg", ".jpeg"} and path.is_file():
            try:
                files.append((float(path.stem), path))
            except ValueError:
                continue
    return tuple(path for _, path in sorted(files, key=lambda row: (row[0], row[1].name)))


def previous_frame_path(current: Path, index: int) -> Path | None:
    if index < 2 or current.parent.name.lower() != "img1":
        return None
    current = current.resolve()
    directory = current.parent
    files = _timestamped_frames(directory, directory.stat().st_mtime_ns)
    return files[index - 2] if index <= len(files) and files[index - 1] == current else None


class MotionFrameCache:
    """Bounded cache of grayscale thumbnails with one decode per in-flight file."""

    def __init__(self, capacity: int = 64):
        self.capacity = capacity
        self._frames: OrderedDict[tuple[Path, int, int], Future[MotionFrame]] = OrderedDict()
        self._lock = Lock()

    def get(self, path: Path) -> MotionFrame:
        stat = path.stat()
        key = path, stat.st_mtime_ns, stat.st_size
        with self._lock:
            future = self._frames.get(key)
            owner = future is None
            if owner:
                future = Future()
                self._frames[key] = future
            self._frames.move_to_end(key)
        if owner:
            try:
                with Image.open(path) as image:
                    future.set_result(motion_frame(image))
            except Exception as error:
                future.set_exception(error)
                with self._lock:
                    self._frames.pop(key, None)
                raise
            with self._lock:
                for cached in tuple(self._frames):
                    if len(self._frames) <= self.capacity:
                        break
                    if self._frames[cached].done():
                        del self._frames[cached]
        return future.result()

    def estimate(self, current: Path, index: int, current_boxes: list, previous_boxes: list | None = None) -> dict | None:
        previous = previous_frame_path(current, index)
        if previous is None:
            return None
        return estimate_background_motion(self.get(previous), self.get(current), current_boxes,
                                          previous_boxes).as_dict(index - 1)

    def complete_detection(self, result: dict, current: Path, index: int) -> bool:
        """Complete an upstream result in place when it omits motion for a known frame."""
        if result.get("camera_motion") is not None or index < 2:
            return False
        boxes = result.get("boxes", result.get("detections"))
        if not isinstance(boxes, list):
            return False
        motion = self.estimate(current, index, box_coordinates(boxes))
        if motion is None:
            return False
        result["camera_motion"] = motion
        return True


def box_coordinates(boxes: list) -> list[tuple[float, float, float, float]]:
    return [tuple(float(box[key]) for key in ("x1", "y1", "x2", "y2"))
            if isinstance(box, dict) else tuple(map(float, box[:4])) for box in boxes]


def _patch_sums(values: np.ndarray, size: int, dtype: np.dtype) -> np.ndarray:
    integral = np.pad(values.cumsum(0, dtype=dtype).cumsum(1, dtype=dtype), ((1, 0), (1, 0)))
    return integral[size:, size:] - integral[:-size, size:] - integral[size:, :-size] + integral[:-size, :-size]


def estimate_background_motion(
    previous_frame: MotionFrame,
    current_frame: MotionFrame,
    current_boxes: list[tuple[float, float, float, float]],
    previous_boxes: list[tuple[float, float, float, float]] | None = None,
) -> MotionEstimate:
    """Estimate image-space background translation using small stable blocks.

    The lower water band and detected vessels are excluded. A weak or inconsistent
    set of block matches returns zero confidence so the tracker can use its
    image-only fallback without applying a guessed camera shift.
    """
    width, height = current_frame.width, current_frame.height
    if (previous_frame.width, previous_frame.height) != (width, height) or width < 96 or height < 64:
        return _empty(current_frame)
    previous, current = previous_frame.gray, current_frame.gray
    thumb_height, thumb_width = current.shape
    if thumb_height < 30:
        return _empty(current_frame)
    scale_x, scale_y = width / thumb_width, height / thumb_height
    previous_valid = _background_mask(thumb_width, thumb_height)
    current_valid = previous_valid.copy()
    _mask_boxes(previous_valid, previous_boxes or [], scale_x, scale_y)
    _mask_boxes(current_valid, current_boxes, scale_x, scale_y)

    patch = 9
    radius = 9
    half = patch // 2
    patch_pixels = patch * patch
    window_valid = _patch_sums(current_valid, patch, np.int32) == patch_pixels
    patch_sum = _patch_sums(current, patch, np.float64)
    patch_energy = _patch_sums(np.square(current), patch, np.float64)
    means = patch_sum / patch_pixels
    patch_norm = np.sqrt(np.maximum(0, patch_energy - patch_sum * means))
    windows = sliding_window_view(current, (patch, patch))
    displacements: list[tuple[float, float, float, int]] = []

    x_centers = np.linspace(half + radius, thumb_width - half - radius - 1, 12).astype(int)
    y_centers = np.linspace(max(half + radius, 20), min(thumb_height - half - radius - 1, int(thumb_height * .60)), 5).astype(int)
    for y in y_centers:
        for x in x_centers:
            if not previous_valid[y - half:y + half + 1, x - half:x + half + 1].all():
                continue
            template = previous[y - half:y + half + 1, x - half:x + half + 1].astype(np.float32)
            template -= template.mean()
            template_norm = float(np.linalg.norm(template))
            if template_norm < 24:
                continue

            y0, x0 = y - half - radius, x - half - radius
            stride = 2 * radius + 1
            region = np.s_[y0:y0 + stride, x0:x0 + stride]
            norms = patch_norm[region]
            usable = window_valid[region] & (norms >= 24)
            if not usable.any():
                continue
            # The centred template lets the raw window dot products share the precomputed window norms.
            dots = np.einsum('yxij,ij->yx', windows[region], template)
            dots = dots - means[region] * template.sum(dtype=np.float64)
            correlations = np.full(dots.shape, -1.0, dtype=np.float32)
            np.divide(dots, norms * template_norm, out=correlations, where=usable)
            correlations = correlations.ravel()
            best = int(np.argmax(correlations))
            best_score = float(correlations[best])
            if best_score < .45:
                continue
            best_y, best_x = divmod(best, stride)
            if not (0 < best_x < stride - 1 and 0 < best_y < stride - 1):
                continue
            dx = best_x - radius + _refine_peak(correlations[best - 1], best_score, correlations[best + 1])
            dy = best_y - radius + _refine_peak(correlations[best - stride], best_score, correlations[best + stride])
            displacements.append((dx, dy, best_score, x))

    if len(displacements) < 6:
        return _empty(current_frame)

    vectors = np.asarray([(dx, dy) for dx, dy, _, _ in displacements], dtype=np.float32)
    scores = np.asarray([score for _, _, score, _ in displacements])
    columns = np.asarray([x for _, _, _, x in displacements])
    center = np.median(vectors, axis=0)
    # Drops fixed to the lens can outvote the shore. Prefer a strong moving
    # cluster only if it is supported across the horizontal background.
    distance = np.linalg.norm(vectors[:, None] - vectors[None, :], axis=2)
    moving = np.linalg.norm(vectors, axis=1) >= 1.5
    votes = (distance <= 1.15) @ scores
    if moving.any() and np.linalg.norm(center) < 1.4:
        strongest = int(np.argmax(np.where(moving, votes, -1)))
        support = (distance[strongest] <= 1.15) & (scores >= .65)
        if support.sum() >= 8 and np.ptp(columns[support]) >= thumb_width * .50 and votes[strongest] >= .32 * votes.max():
            center = np.median(vectors[support], axis=0)
    residuals = np.linalg.norm(vectors - center, axis=1)
    inliers = residuals <= 1.75
    inlier_fraction = float(inliers.mean())
    if int(inliers.sum()) < 6 or inlier_fraction < .30:
        return _empty(current_frame, inlier_fraction)

    dx_thumb, dy_thumb = np.median(vectors[inliers], axis=0)
    residual_px = float(np.median(residuals[inliers]) * (scale_x + scale_y) / 2)
    match_quality = float(np.median(scores[inliers]))
    confidence = float(np.clip(inlier_fraction * match_quality, 0, 1))
    return MotionEstimate(float(dx_thumb * scale_x), float(dy_thumb * scale_y), confidence,
                          inlier_fraction, residual_px, width, height)


def _refine_peak(left: float, middle: float, right: float) -> float:
    curvature = 2 * middle - left - right
    if min(left, right) < 0 or curvature <= 1e-6:
        return 0.0
    return float(np.clip(.5 * (right - left) / curvature, -.5, .5))


def _background_mask(width: int, height: int) -> np.ndarray:
    valid = np.zeros((height, width), dtype=bool)
    top = max(0, int(height * .14))
    bottom = min(height, int(height * .62))
    valid[top:bottom, :] = True
    return valid


def _mask_boxes(mask: np.ndarray, boxes: list[tuple[float, float, float, float]],
                scale_x: float, scale_y: float) -> None:
    height, width = mask.shape
    for x1, y1, x2, y2 in boxes:
        pad_x = max(12, (x2 - x1) * .18)
        pad_y = max(10, (y2 - y1) * .20)
        left = max(0, int((x1 - pad_x) / scale_x))
        right = min(width, int(np.ceil((x2 + pad_x) / scale_x)))
        top = max(0, int((y1 - pad_y) / scale_y))
        bottom = min(height, int(np.ceil((y2 + pad_y) / scale_y)))
        if right > left and bottom > top:
            mask[top:bottom, left:right] = False


def _empty(frame: MotionFrame, inlier_fraction: float = 0.0) -> MotionEstimate:
    return MotionEstimate(0.0, 0.0, 0.0, inlier_fraction, 0.0, frame.width, frame.height)
