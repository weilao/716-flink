"""Concurrent HTTP adapter for YOLO11 ONNX, RKNN, or Denglin inference.

Requires Python 3.9+. Motion estimation uses NumPy and Pillow.
"""
import base64
import logging
import math
import signal
import csv
import hashlib
import json
import os
import threading
import socket
import time
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
from pathlib import Path
from urllib.parse import unquote
from urllib.request import ProxyHandler, build_opener

import numpy as np
from PIL import Image
from camera_motion import MotionFrameCache, estimate_background_motion, motion_frame, previous_frame_path

MODEL = Path(os.getenv("DETECT_MODEL", os.getenv("MODEL_PATH",
    Path(__file__).parent / "models" / "yolo11n.onnx")))
MODE = os.getenv("DETECT_MODE", os.getenv("DETECT_BACKEND", "onnx")).lower()
CONF = float(os.getenv("DETECT_CONF", os.getenv("DETECT_CONFIDENCE", "0.40")))
IOU = float(os.getenv("DETECT_NMS_IOU", "0.45"))
TIMEOUT = float(os.getenv("DETECT_TIMEOUT_SECONDS", "2.0"))
PORT = int(os.getenv("DETECT_PORT", "8088"))
CACHE_DIR = Path(os.getenv("DETECT_CACHE_DIR", str(Path(__file__).parent / ".cache")))
CACHE_ENABLED = os.getenv("DETECT_CACHE", "1") == "1"
CLASS_MAP = json.loads(os.getenv("DETECT_CLASS_MAP", '{"8":"boat"}'))
INPUT_SIZE = int(os.getenv("DETECT_IMGSZ", os.getenv("DETECT_INPUT_SIZE", "640")))
ORT_THREADS = int(os.getenv("ORT_THREADS", "4"))
FRAME_REF_TIMEOUT = 5
FRAME_ROOT = Path(os.getenv("DETECT_FRAME_ROOT", os.getenv("FRAME_ROOT", str(Path(__file__).resolve().parents[1])))).resolve()

def _frame_path(value):
    path = Path(value)
    return path if path.is_absolute() else FRAME_ROOT / path
_HTTP_OPENER = build_opener(ProxyHandler({}))
MAX_DET = 300
_stats_lock = threading.Lock()
_requests = 0
_infer_count = 0
_infer_total_ms = 0.0

_SESSION_LOCK = threading.Lock()
_LOG = logging.getLogger(__name__)
_FRAME_INDEX_LOCK = threading.Lock()
_FRAME_INDEX_CACHE = OrderedDict()
_FRAME_INDEX_LIMIT = 8
_MOTION_LOCK = threading.Lock()
_MOTION_CACHE = OrderedDict()
_MOTION_CACHE_LIMIT = 64
_MOTION_FRAMES = MotionFrameCache()

def _check_input_size(size):
    size = tuple(size)
    if len(size) != 2 or min(size) <= 0:
        raise ValueError(f"Invalid model input size: {size}")
    setting = next((key for key in ("DETECT_IMGSZ", "DETECT_INPUT_SIZE") if key in os.environ), None)
    if setting and size != (INPUT_SIZE, INPUT_SIZE):
        raise ValueError(f"{setting}={INPUT_SIZE} does not match model input {size}")


class OnnxBackend:
    name = "onnxruntime"
    def __init__(self, model):
        import onnxruntime as ort
        options = ort.SessionOptions()
        options.intra_op_num_threads = ORT_THREADS
        options.inter_op_num_threads = 1
        options.execution_mode = ort.ExecutionMode.ORT_SEQUENTIAL
        self.session = ort.InferenceSession(str(model), sess_options=options, providers=["CPUExecutionProvider"])
        self.input = self.session.get_inputs()[0].name
        self.output = self.session.get_outputs()[0].name
        shape = self.session.get_inputs()[0].shape
        self.size = (int(shape[-2]) if isinstance(shape[-2], int) else INPUT_SIZE,
                     int(shape[-1]) if isinstance(shape[-1], int) else INPUT_SIZE)
        _check_input_size(self.size)
    def infer(self, tensor):
        with _SESSION_LOCK:
            return self.session.run([self.output], {self.input: tensor})[0]

class RknnBackend:
    name = "rknn"
    def __init__(self, model):
        try:
            from rknnlite.api import RKNNLite
        except ImportError as exc:
            raise RuntimeError("Install rknn-toolkit-lite2 to enable RKNN") from exc
        self.engine = RKNNLite()
        if self.engine.load_rknn(str(model)) != 0 or self.engine.init_runtime() != 0:
            raise RuntimeError(f"Cannot initialize RKNN model: {model}")
    def infer(self, tensor):
        import numpy as np

        with _SESSION_LOCK:
            return self.engine.inference(inputs=[np.ascontiguousarray(
                np.rint(tensor[0].transpose(1, 2, 0) * 255).astype(np.uint8)
            )], data_format="nhwc")


class DenglinBackend:
    name = "denglin"

    def __init__(self, model):
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="denglin-cuda")
        self._close_lock = threading.Lock()
        self._closed = False
        self._ctx = self._engine = self._ec = None
        self._buffers = []
        try:
            self._pool.submit(self._initialize, model).result()
        except BaseException:
            self.close()
            raise

    def _initialize(self, model):
        import numpy as np
        import dlnne as nne
        import pycuda.driver as cuda

        types = ((nne.DataType.FLOAT, np.float32), (nne.DataType.HALF, np.float16),
                 (nne.DataType.INT32, np.int32), (nne.DataType.INT8, np.int8),
                 (nne.DataType.UINT8, np.uint8))
        cluster = os.getenv("DENGLIN_CLUSTER", "cluser0")
        if cluster not in ("cluser0", "cluster0"):
            raise ValueError(f"Unsupported DENGLIN_CLUSTER={cluster!r}; expected cluster0 or cluser0")
        cuda.init()
        self._cuda = cuda
        self._ctx = cuda.Device(int(os.getenv("DENGLIN_DEVICE", "0"))).make_context()
        self._engine = nne.deserialize(Path(model).read_bytes())
        if self._engine is None:
            raise RuntimeError(f"Cannot deserialize Denglin model: {model}")
        self._ec = self._engine.create_execution_context(getattr(nne.ClusterConfig, cluster))
        if self._ec is None:
            raise RuntimeError("Denglin create_execution_context returned no context")
        inputs, outputs = [], []
        for i in range(self._engine.num_bindings):
            (inputs if self._engine.binding_is_input(i) else outputs).append(i)
        if len(inputs) != 1 or len(outputs) != 1:
            raise ValueError(f"Expected one input and one output; got {inputs=} {outputs=}")
        self._input, self._output = inputs[0], outputs[0]
        for i in range(self._engine.num_bindings):
            name = self._engine.get_binding_name(i)
            shape = tuple(int(v) for v in self._engine.get_binding_shape(i))
            raw_dtype = self._engine.get_binding_dtype(i)
            dtype = next((np.dtype(value) for key, value in types if raw_dtype == key), None)
            if dtype is None:
                raise TypeError(f"Unsupported Denglin dtype for binding {i} ({name}): {raw_dtype!r}")
            if not shape or min(shape) <= 0:
                raise ValueError(f"Invalid Denglin binding {i} ({name}) shape: {shape}")
            if i == self._input:
                if len(shape) != 4 or shape[:2] != (1, 3):
                    raise ValueError(f"Expected batch-1 NCHW input for {name}; got {shape}")
                self.size = shape[2:]
                _check_input_size(self.size)
            nbytes = math.prod(shape) * dtype.itemsize
            self._buffers.append((cuda.mem_alloc(nbytes), shape, dtype, nbytes))
        _, shape, dtype, _ = self._buffers[self._input]
        self._run(np.zeros(shape, dtype=dtype))

    def _run(self, tensor):
        import numpy as np

        ptr, shape, dtype, _ = self._buffers[self._input]
        if tuple(tensor.shape) != shape:
            raise ValueError(f"Denglin tensor shape {tensor.shape} does not match {shape}")
        self._cuda.memcpy_htod(ptr, np.ascontiguousarray(tensor, dtype=dtype))
        bindings = [ptr.as_buffer(nbytes) for ptr, _, _, nbytes in self._buffers]
        if not self._ec.execute(1, bindings):
            raise RuntimeError("Denglin execute failed")
        ptr, shape, dtype, _ = self._buffers[self._output]
        return self._cuda.from_device(ptr, shape, dtype)

    def infer(self, tensor):
        with self._close_lock:
            if self._closed:
                raise RuntimeError("Denglin backend is closed")
            future = self._pool.submit(self._run, tensor)
        return future.result()

    def _cleanup(self):
        try:
            self._ec = self._engine = None
            for ptr, _, _, _ in self._buffers:
                try:
                    ptr.free()
                except Exception:
                    _LOG.exception("Failed to release Denglin device buffer")
            self._buffers.clear()
        finally:
            if self._ctx is not None:
                try:
                    self._ctx.pop()
                finally:
                    self._ctx.detach()
                    self._ctx = None

    def close(self):
        # Submit cleanup before the executor's interpreter-exit hook joins its worker.
        with self._close_lock:
            if not self._closed:
                self._closed = True
                try:
                    self._pool.submit(self._cleanup).result()
                finally:
                    self._pool.shutdown(wait=True)

class DetFileBackend:
    name = "det_file"
    def __init__(self, model):
        fixed = os.getenv("DET_FILE_PATH")
        if not fixed and os.getenv("DET_FILE_AUTO") != "1":
            raise ValueError("Set DET_FILE_PATH or DET_FILE_AUTO=1")
        self.fixed = self.load(Path(fixed)) if fixed else None
        self.by_clip = {}
        self.lock = threading.Lock()
        motion_dir = os.getenv("DET_FILE_MOTION_CACHE_DIR")
        self.motion_dir = Path(motion_dir) if motion_dir else None
        self.motion_by_clip = {}

    @staticmethod
    def load(path):
        by_frame = {}
        with path.open(newline="", encoding="utf-8-sig") as f:
            for fields in csv.reader(f):
                if len(fields) < 6:
                    continue
                frame = int(fields[0])
                x, y, w, h = map(float, fields[2:6])
                by_frame.setdefault(frame, []).append([x, y, x+w, y+h, 1.0, -1, "det_file"])
        return by_frame

    def boxes(self, payload):
        by_frame = self.fixed
        if by_frame is None:
            path = _frame_path(payload["frame_ref"]).parent.parent / "det" / "det.txt"
            with self.lock:
                if path not in self.by_clip:
                    self.by_clip[path] = self.load(path)
                by_frame = self.by_clip[path]
        return by_frame.get(int(payload["frame_index"]), [])

    def cached_motion(self, frame_path, frame_index):
        if self.motion_dir is None or frame_path.parent.name.lower() != "img1":
            return False, None
        clip = frame_path.parent.parent.name
        with self.lock:
            if clip not in self.motion_by_clip:
                series = self.motion_dir / (clip + ".json")
                self.motion_by_clip[clip] = json.loads(series.read_text(encoding="utf-8")) if series.is_file() else []
            rows = self.motion_by_clip[clip]
        if not 0 < frame_index <= len(rows):
            return False, None
        row = rows[frame_index - 1]
        return (True, row["motion"]) if row["frame"] == frame_path.name else (False, None)

    def infer(self, tensor):
        raise RuntimeError("det_file detections are selected by frame_index")

WORKERS = int(os.getenv("DETECT_WORKERS", "4"))
QUEUE_SIZE = os.getenv("DETECT_QUEUE_SIZE")
_EXECUTOR = ThreadPoolExecutor(max_workers=WORKERS)
_CAPACITY = None if QUEUE_SIZE is None else threading.BoundedSemaphore(WORKERS + int(QUEUE_SIZE))

MODEL_SHA = hashlib.sha256(MODEL.read_bytes()).hexdigest() if MODE != "det_file" else None

if MODE == "onnx":
    backend = OnnxBackend(MODEL)
elif MODE == "rknn":
    backend = RknnBackend(MODEL)
elif MODE == "denglin":
    backend = DenglinBackend(MODEL)
elif MODE == "det_file":
    backend = DetFileBackend(MODEL)
else:
    raise ValueError("DETECT_MODE must be onnx, rknn, denglin, or det_file")


def _health():
    with _stats_lock:
        avg = round(_infer_total_ms / _infer_count, 3) if _infer_count else 0.0
        size = getattr(backend, "size", (INPUT_SIZE, INPUT_SIZE))
        return {"status": "ok", "mode": MODE, "model": str(MODEL) if MODEL_SHA else os.getenv("DET_FILE_PATH", "auto"),
                "imgsz": size[0] if size[0] == size[1] else list(size),
                "input_size": size[0] if size[0] == size[1] else list(size),
                "conf": CONF, "threads": ORT_THREADS if MODE == "onnx" else None,
                "requests": _requests, "avg_infer_ms": avg, "infer_count": _infer_count,
                "model_sha256": MODEL_SHA, "backend": backend.name,
                **({"device": "Goldwasser MXM32"} if MODE == "denglin" else {})}

def _letterbox(image, shape):
    import numpy as np
    from PIL import Image

    h, w = image.shape[:2]; out_h, out_w = shape
    scale = min(out_w / w, out_h / h)
    nw, nh = int(round(w * scale)), int(round(h * scale))
    try:
        import cv2
    except ImportError:
        resized = np.asarray(Image.fromarray(image).resize((nw, nh), Image.Resampling.BILINEAR))
    else:
        resized = cv2.resize(image, (nw, nh), interpolation=cv2.INTER_LINEAR)
    canvas = np.full((out_h, out_w, 3), 114, dtype=np.uint8)
    left, top = (out_w - nw) // 2, (out_h - nh) // 2
    canvas[top:top+nh, left:left+nw] = resized
    return canvas, scale, left, top

def _nms(boxes, threshold):
    if not boxes: return []
    order = sorted(range(len(boxes)), key=lambda i: boxes[i][4], reverse=True)
    keep=[]
    while order:
        i=order.pop(0); keep.append(i); a=boxes[i]
        rest=[]
        for j in order:
            b=boxes[j]
            iw=max(0,min(a[2],b[2])-max(a[0],b[0])); ih=max(0,min(a[3],b[3])-max(a[1],b[1]))
            inter=iw*ih; union=max(1e-9,(a[2]-a[0])*(a[3]-a[1])+(b[2]-b[0])*(b[3]-b[1])-inter)
            if inter/union <= threshold: rest.append(j)
        order=rest
    return [boxes[i] for i in keep]

def decode(output, scale, pad_x, pad_y, width, height):
    import numpy as np

    if isinstance(output, (list, tuple)):
        if len(output) != 1:
            raise ValueError("Expected one decoded YOLO output tensor")
        output = output[0]
    a = np.asarray(output)
    if a.ndim == 3 and a.shape[0] == 1:
        a = a[0]
    if a.ndim != 2 or not ({5, 84} & set(a.shape)):
        raise ValueError(f"Unsupported YOLO output shape: {a.shape}")
    if a.shape[0] in (5, 84):
        a = a.T
    labels = {"0": "boat"} if a.shape[1] == 5 else CLASS_MAP
    classes = np.argmax(a[:, 4:], axis=1)
    confidences = a[np.arange(len(a)), classes + 4]
    result=[]
    for idx in np.flatnonzero(np.isfinite(confidences) & (confidences >= CONF)):
        row = a[idx]
        cls, conf = int(classes[idx]), float(confidences[idx])
        label=labels.get(str(cls))
        if label is None or not np.isfinite(row[:4]).all(): continue
        cx,cy,bw,bh=map(float,row[:4])
        x1=max(0,(cx-bw/2-pad_x)/scale); y1=max(0,(cy-bh/2-pad_y)/scale)
        x2=min(width,(cx+bw/2-pad_x)/scale); y2=min(height,(cy+bh/2-pad_y)/scale)
        if x2>x1 and y2>y1: result.append([x1,y1,x2,y2,conf,cls,label])
    return _nms(result,IOU)[:MAX_DET]

def _is_http_frame_ref(value):
    return isinstance(value, str) and value.lower().startswith(("http://", "https://"))

def _read_image(payload):
    if payload.get("_raw_bytes"):
        raw=payload["_raw_bytes"]
    elif payload.get("image_base64"):
        raw=base64.b64decode(payload["image_base64"],validate=True)
    elif payload.get("jpeg_base64"):
        raw=base64.b64decode(payload["jpeg_base64"],validate=True)
    elif payload.get("frame_ref"):
        frame_ref = payload["frame_ref"]
        if _is_http_frame_ref(frame_ref):
            with _HTTP_OPENER.open(frame_ref, timeout=FRAME_REF_TIMEOUT) as response:
                raw = response.read()
        else:
            raw = _frame_path(frame_ref).read_bytes()
    else:
        raise ValueError("Provide frame_ref or image_base64/jpeg_base64")
    return Image.open(BytesIO(raw)), raw

def _frame_files(image_directory):
    key = str(image_directory.resolve())
    with _FRAME_INDEX_LOCK:
        cached = _FRAME_INDEX_CACHE.get(key)
        if cached is not None:
            _FRAME_INDEX_CACHE.move_to_end(key)
            return cached
    files = []
    try:
        for path in image_directory.iterdir():
            if path.is_file() and path.suffix.lower() in {'.jpg', '.jpeg'}:
                try:
                    files.append((float(path.stem), path))
                except ValueError:
                    continue
    except OSError:
        return ()
    ordered = tuple(path for _, path in sorted(files, key=lambda row: (row[0], row[1].name)))
    with _FRAME_INDEX_LOCK:
        _FRAME_INDEX_CACHE[key] = ordered
        _FRAME_INDEX_CACHE.move_to_end(key)
        while len(_FRAME_INDEX_CACHE) > _FRAME_INDEX_LIMIT:
            _FRAME_INDEX_CACHE.popitem(last=False)
    return ordered

def _previous_frame(payload):
    frame_ref = payload.get('frame_ref')
    try:
        frame_index = int(payload.get('frame_index', 0))
        current_path = _frame_path(frame_ref).resolve()
        if frame_index < 2 or current_path.parent.name.lower() != 'img1':
            return None
        files = _frame_files(current_path.parent)
        if frame_index > len(files) or files[frame_index - 1] != current_path:
            return None
        return files[frame_index - 2]
    except (OSError, TypeError, ValueError):
        return None

def _camera_motion(payload, image, boxes):
    try:
        ref = payload.get('frame_ref')
        index = int(payload.get('frame_index') or 0)
        if not ref or index < 1:
            return None
        stream = ref.rsplit('/', 1)[0] if _is_http_frame_ref(ref) else str(_frame_path(ref).parent)
        key = (str(payload.get('run_id') or ''), stream, index)
        previous_key = (key[0], stream, index - 1)
        current, current_boxes = motion_frame(image), _xyxy(boxes)
        with _MOTION_LOCK:
            prior = _MOTION_CACHE.get(previous_key)
            _MOTION_CACHE[key] = current, current_boxes
            _MOTION_CACHE.move_to_end(key)
            while len(_MOTION_CACHE) > _MOTION_CACHE_LIMIT:
                _MOTION_CACHE.popitem(last=False)
        if prior is None:
            previous_path = _previous_frame(payload) if index > 1 and not _is_http_frame_ref(ref) else None
            if previous_path is None:
                return None
            with Image.open(previous_path) as previous_image:
                previous = motion_frame(previous_image)
            previous_boxes = _xyxy(backend.boxes(dict(payload, frame_index=index - 1))) if MODE == 'det_file' else []
        else:
            previous, previous_boxes = prior
        return estimate_background_motion(previous, current, current_boxes, previous_boxes).as_dict(index - 1)
    except (OSError, TypeError, ValueError, KeyError):
        return None

def _xyxy(boxes):
    result = []
    for box in boxes:
        if isinstance(box, dict):
            result.append((float(box['x1']), float(box['y1']), float(box['x2']), float(box['y2'])))
        else:
            result.append(tuple(map(float, box[:4])))
    return result

def _detect(payload):
    started = time.perf_counter()
    ref = payload.get("frame_ref")
    if MODE == "det_file" and ref and not _is_http_frame_ref(ref) and not any(
            payload.get(key) for key in ("_raw_bytes", "image_base64", "jpeg_base64")):
        path = _frame_path(ref).resolve()
        index = int(payload.get("frame_index") or 0)
        cached, motion = backend.cached_motion(path, index)
        if cached and path.is_file():
            return _detect_frame(payload, started, None, None, frozen_motion=(motion,))
        if path.parent.name.lower() == "img1" and (index == 1 or previous_frame_path(path, index)):
            _MOTION_FRAMES.get(path)
            return _detect_frame(payload, started, None, None)
    frame, raw = _read_image(payload)
    with frame:
        return _detect_frame(payload, started, frame, raw)

def _detect_frame(payload, started, frame, raw, frozen_motion=None):
    global _infer_count, _infer_total_ms
    if MODE == "det_file":
        boxes = backend.boxes(payload)
    else:
        key = hashlib.sha256(raw + f"|v3|{CONF}|{IOU}|{CLASS_MAP}|{backend.name}|{MODEL_SHA}|{INPUT_SIZE}".encode()).hexdigest()
        cache = CACHE_DIR / (key + ".json")
        if CACHE_ENABLED and cache.exists():
            result = json.loads(cache.read_text(encoding="utf-8"))
            raw_boxes = [[box['x1'], box['y1'], box['x2'], box['y2'], box['confidence'],
                          box['class_id'], box['class_name']] for box in result.get('boxes', [])]
            result.pop('camera_motion', None)
            camera = _camera_motion(payload, frame, raw_boxes)
            if camera is not None:
                result['camera_motion'] = camera
            result.update(status="cached", event_time_us=payload.get("event_time_us"), run_id=payload.get("run_id"))
            return result
        image = np.asarray(frame.convert('RGB'))
        canvas, scale, left, top = _letterbox(image, backend.size if hasattr(backend, "size") else (INPUT_SIZE, INPUT_SIZE))
        tensor = np.ascontiguousarray((canvas.astype(np.float32) / 255.0).transpose(2, 0, 1)[None])
        boxes = decode(backend.infer(tensor), scale, left, top, image.shape[1], image.shape[0])
    if frozen_motion is not None:
        camera_motion = frozen_motion[0]
    elif frame is None:
        index = int(payload["frame_index"])
        previous_boxes = _xyxy(backend.boxes(dict(payload, frame_index=index - 1))) if index > 1 else []
        camera_motion = _MOTION_FRAMES.estimate(_frame_path(payload["frame_ref"]).resolve(),
                                               index, _xyxy(boxes), previous_boxes)
    else:
        camera_motion = _camera_motion(payload, frame, boxes)
    result={"boxes":[{"x1":b[0],"y1":b[1],"x2":b[2],"y2":b[3],"confidence":b[4],"class_id":b[5],"class_name":b[6]} for b in boxes],
      "inference_ms":round((time.perf_counter()-started)*1000,3),"status":"ok","backend":backend.name,"mode":MODE,
      "event_time_us":payload.get("event_time_us"),"run_id":payload.get("run_id")}
    if frozen_motion is not None:
        result["camera_motion_source"] = "frozen_frame_cache"
    if camera_motion is not None:
        result['camera_motion'] = camera_motion
    if MODE != "det_file":
        with _stats_lock:
            _infer_count += 1
            _infer_total_ms += result["inference_ms"]
    if MODE != "det_file" and CACHE_ENABLED:
        CACHE_DIR.mkdir(parents=True,exist_ok=True); cache.write_text(json.dumps(result),encoding="utf-8")
    return result

def _work(payload):
    try: return _detect(payload)
    except Exception as exc:
        _LOG.exception("Detection request failed")
        return {"boxes":[],"inference_ms":0,"status":"degraded","backend":backend.name,"error":str(exc)}

class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def setup(self):
        self.request.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        super().setup()

    def do_GET(self):
        if self.path != "/health":
            self.send_error(404)
            return
        self._send_json(200, _health())

    def do_POST(self):
        global _requests
        if self.path != "/detect": self.send_error(404); return
        with _stats_lock:
            _requests += 1
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0:
                raise ValueError("Content-Length must be positive")
            body = self.rfile.read(length)
            if len(body) != length:
                raise ValueError("Incomplete request body")
            if self.headers.get("Content-Type", "").split(";",1)[0].lower() in ("image/jpeg", "image/jpg", "application/octet-stream"):
                payload={"_raw_bytes":body,"frame_index":self.headers.get("X-Frame-Index"),"frame_ref":unquote(self.headers.get("X-Frame-Ref", "")),"event_time_us":self.headers.get("X-Event-Time-Us"),"run_id":self.headers.get("X-Run-Id")}
            else:
                payload=json.loads(body)
                if not isinstance(payload, dict):
                    raise ValueError("Detection payload must be a JSON object")
            if _CAPACITY is not None and not _CAPACITY.acquire(blocking=False):
                result = {"boxes": [], "inference_ms": 0, "status": "busy", "backend": backend.name}
                code = 503
            else:
                try:
                    future = _EXECUTOR.submit(_work, payload)
                except Exception:
                    if _CAPACITY is not None:
                        _CAPACITY.release()
                    raise
                if _CAPACITY is not None:
                    future.add_done_callback(lambda _: _CAPACITY.release())
                try:
                    wait_timeout = TIMEOUT + (FRAME_REF_TIMEOUT if _is_http_frame_ref(payload.get("frame_ref")) else 0)
                    result = future.result(timeout=wait_timeout)
                except TimeoutError:
                    future.cancel()
                    result = {"boxes": [], "inference_ms": wait_timeout * 1000, "status": "timeout", "backend": backend.name}
                code = 200
        except Exception as exc:
            result={"boxes":[],"inference_ms":0,"status":"error","backend":backend.name,"error":str(exc)}; code=400
        self._send_json(code, result)

    def _send_json(self, code, result):
        if "boxes" in result:
            result.setdefault("detections", result["boxes"])
        body=json.dumps(result,separators=(",",":"),ensure_ascii=False).encode("utf-8")
        self.send_response(code); self.send_header("Content-Type","application/json; charset=utf-8"); self.send_header("Content-Length",str(len(body))); self.end_headers(); self.wfile.write(body)
    def log_message(self,fmt,*args): print("%s - %s"%(self.log_date_time_string(),fmt%args))

def _stop(signum, frame):
    raise SystemExit(0)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    try:
        print(f"detector mode={MODE} backend={backend.name} model={MODEL} size={INPUT_SIZE} conf={CONF} port={PORT} classes={CLASS_MAP}")
        with ThreadingHTTPServer((os.getenv("DETECT_HOST", "0.0.0.0"), PORT), Handler) as server:
            server.serve_forever()
    finally:
        _EXECUTOR.shutdown(wait=True, cancel_futures=True)
        if MODE == "denglin":
            backend.close()
