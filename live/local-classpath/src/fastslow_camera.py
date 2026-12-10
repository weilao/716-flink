"""Maritime YOLO11n and camera-motion estimation inside a detector TaskManager."""
import hashlib
from collections import OrderedDict
import importlib.util
import json
import os
from pathlib import Path
from io import BytesIO
import time


class CameraDetector:
    def __init__(self, cfg):
        import onnxruntime as ort
        from camera_motion import estimate_background_motion, motion_frame
        self.trusted_live_media = (not cfg.get("bounded", True) and cfg.get("mediaMode")=="live" and cfg.get("liveCoordinator",False))
        self.live_mode = cfg.get("mediaMode") == "live"
        self.motion = estimate_background_motion
        self.motion_frame = motion_frame
        # Each subtask has its own thresholds, model and session. The three preprocessing/
        # postprocessing functions come directly from the pinned desktop detector.
        path = Path(__file__).with_name("desktop_yolo_kernel.py")
        spec = importlib.util.spec_from_file_location("desktop_yolo_kernel",path)
        self.kernel = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.kernel)
        self.kernel.CONF = float(cfg.get("cameraConfidence",0.40))
        self.kernel.IOU = float(cfg.get("cameraNmsIou",0.45))
        self.kernel.CLASS_MAP = {"8":"boat"}
        self.kernel.MAX_DET = 300
        self.root = Path(cfg["frames"]).resolve(strict=True)
        self.motion_boxes = None
        if cfg.get("mediaMode")=="live" and cfg.get("liveMotionCacheDirectory"):
            self.motion_boxes=Path(cfg["liveMotionCacheDirectory"]).resolve(strict=True)
        self.recent = OrderedDict()
        weights = Path(cfg["cameraDetectorModel"]).read_bytes()
        self.sha = hashlib.sha256(weights).hexdigest()
        if self.sha != cfg["cameraDetectorSha256"]:
            raise ValueError("Desktop detector model digest mismatch")
        opt = ort.SessionOptions()
        opt.intra_op_num_threads = int(cfg.get("cameraDetectorThreads",4))
        opt.inter_op_num_threads = 1
        self.session = ort.InferenceSession(weights, sess_options=opt, providers=["CPUExecutionProvider"])
        model_input, = self.session.get_inputs()
        self.input = model_input.name
        self.size = tuple(int(x) for x in model_input.shape[-2:])

    def share_boxes(self, ref, boxes):
        if self.motion_boxes is None:
            return
        slot=self.motion_boxes / str(ref["frameIndex"] % 256)
        tmp=slot.with_suffix(f".{os.getpid()}.tmp")
        try:
            tmp.write_text(json.dumps([ref["frameIndex"],ref["sha256"],self.sha,boxes]),encoding="utf-8")
            os.replace(tmp,slot)
        except OSError as error:
            print("Live motion cache unavailable:",error,flush=True)
            self.motion_boxes=None

    def previous_measurement(self, ref):
        if self.motion_boxes is not None:
            slot=self.motion_boxes / str(ref["frameIndex"] % 256)
            try:
                index,sha,model,boxes=json.loads(slot.read_bytes())
                if (index,sha,model)==(ref["frameIndex"],ref["sha256"],self.sha):
                    return self.motion_frame(self.image(ref)),boxes
            except (OSError,ValueError):
                pass
        if self.live_mode:
            return None
        frame, boxes, _ = self.measured(ref)
        return frame,[b[:4] for b in boxes]

    def image(self, ref):
        from PIL import Image
        path = (self.root / ref["path"]).resolve(strict=True)
        if not path.is_relative_to(self.root):
            raise ValueError("Frame outside shared media directory")
        raw = path.read_bytes()
        if self.trusted_live_media and (path.parent != self.root / "live-media" or path.name != ref["sha256"] + ".jpg"):
            raise ValueError("Unexpected live media reference")
        if not self.trusted_live_media and hashlib.sha256(raw).hexdigest() != ref["sha256"]:
            raise ValueError("Source frame digest differs from the replay manifest")
        with Image.open(BytesIO(raw)) as image:
            return image.convert("RGB")

    def measured(self,ref):
        import numpy as np
        current=self.image(ref)
        image=np.asarray(current)
        canvas, scale, left, top = self.kernel._letterbox(image,self.size)
        tensor = np.ascontiguousarray((canvas.astype(np.float32)/255.).transpose(2,0,1)[None])
        start = time.perf_counter_ns()
        detections = self.kernel.decode(self.session.run(None,{self.input:tensor}),scale,left,top,current.width,current.height)
        elapsed=(time.perf_counter_ns()-start)/1e6
        return self.motion_frame(current),detections,elapsed

    def infer(self, raw):
        request=json.loads(raw)
        try:
            current, detections, elapsed = self.measured(request["frame"])
        except FileNotFoundError:
            return json.dumps(dict(boxes=[],status="missing",motion=None,inferenceMs=0,pid=os.getpid(),weights=self.sha))
        self.share_boxes(request["frame"],[b[:4] for b in detections])
        motion = None
        if "previous" in request:
            ref = request["previous"]
            previous = self.recent.get(ref["sha256"])
            if previous is None:
                try:
                    # Other subtasks may have received this frame. Recreate its background mask on replay.
                    previous = self.previous_measurement(ref)
                except FileNotFoundError:
                    pass
            if previous is not None:
                estimate = self.motion(previous[0],current,[b[:4] for b in detections],previous[1])
                motion = estimate.as_dict(ref["frameIndex"])
        self.recent[request["frame"]["sha256"]] = current,[b[:4] for b in detections]
        if len(self.recent)>3:self.recent.popitem(last=False)
        return json.dumps(dict(boxes=detections,status="ok",motion=motion, inferenceMs=elapsed, pid=os.getpid(),
                               weights=self.sha),allow_nan=False)
