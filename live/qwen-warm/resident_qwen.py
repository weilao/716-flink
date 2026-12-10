"""Process-local standby. Only activate() is allowed to create a progress writer."""
import json
import os
from pathlib import Path
import time
import uuid

from marine_vllm_model import verify_model
from warm_vllm_runtime import VllmDecoder


ENGINE_FIELDS = (
    "vllmModel", "vllmPython", "moduleDir", "inferenceBackend", "modelSha256",
    "modelRoute", "mmproj", "vllmDtype", "context", "maxTokens", "samplingMode",
    "batchSlots", "desktopVisual", "reviewImageMode", "vllmMixedInput", "vllmPhotoInput",
    "photoMaxEdge", "vllmPrefillTokens", "vllmPrefixCaching", "vllmGpuMemoryUtilization",
    "saveKv", "asyncKvSnapshot", "incrementalKv", "recoveryMode",
    "qwenProgressArenaMode", "qwenProgressStorage", "qwenParallelism",
)


class Resident:
    def __init__(self):
        self.role = os.environ["QWEN_POOL_ROLE"]
        self.state = Path(os.environ["QWEN_POOL_STATUS"])
        self.template = json.loads(Path(os.environ["QWEN_POOL_CONFIG"]).read_bytes())
        self.template.update(desktopVisual=True, vllmMixedInput=True, vllmPhotoInput=False)
        self.template["recoveryMode"] = self.template.get("visualRecoveryMode", self.template["recoveryMode"])
        if self.template["recoveryMode"] == "independent_kv":
            # Same native options as QwenOperator.open(), including its KV connector.
            self.template.update(saveKv=True, asyncKvSnapshot=True, incrementalKv=False)
        self.engine = None
        self.preload()

    def mark(self, state, **details):
        row = dict(state=state, role=self.role, pid=os.getpid(), session=self.session,
                   gpu=os.environ["FLINK_DECODER_GPU_UUID"], atMs=time.time_ns()//1000000,
                   birth=Path("/proc/self/stat").read_text().rsplit(") ", 1)[1].split()[19], **details)
        tmp = self.state.with_suffix(".%d.tmp" % os.getpid())
        tmp.write_text(json.dumps(row))
        tmp.replace(self.state)
        print("resident_qwen", json.dumps(row), flush=True)

    def preload(self):
        self.session = uuid.uuid4().hex
        self.mark("warming")
        try:
            verify_model(self.template)
            self.engine = VllmDecoder(self.template, standby=True)
            assert self.engine.progress is None
            self.mark("warm", progressOwner=False)
        except BaseException:
            self.mark("failed")
            raise

    def activate(self, raw):
        cfg = json.loads(raw)
        differences = [k for k in ENGINE_FIELDS if cfg.get(k) != self.template.get(k)]
        reused = self.engine is not None and not differences
        try:
            if not reused:
                if self.engine is not None:
                    self.engine.close()
                    self.engine = None
                verify_model(cfg)
                self.session = uuid.uuid4().hex
                self.engine = VllmDecoder(cfg, standby=True)
            self.engine.bind_request_runtime(cfg)
            self.mark("active", reused=reused, differences=differences,
                      progressOwner=self.engine.progress is not None)
        except BaseException:
            self.release()
            self.mark("failed")
            raise

    def release(self):
        if self.engine is not None:
            self.engine.close()
            self.engine = None
        self.mark("released", progressOwner=False)
