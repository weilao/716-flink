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
        self.prepared_token_wal = None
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
            if self.template.get("recoveryMode") == "independent_kv" and self.template.get("qwenProgressArenaMode") == "m8":
                if self.template.get("qwenProgressPreallocateTokenWal", True):
                    from marine_vllm_progress import prepare_token_wal
                    try:
                        self.prepared_token_wal = prepare_token_wal(self.template, self.state.parent)
                    except OSError as error:
                        print("resident_qwen WAL reserve unavailable:", error, flush=True)
            self.mark("warm", progressOwner=False, tokenWalPrepared=self.prepared_token_wal is not None)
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
            reserve = self.prepared_token_wal if cfg.get("qwenProgressPreallocateTokenWal", True) else None
            self.engine.bind_request_runtime(cfg, reserve)
            store = self.engine.progress.token_store if self.engine.progress is not None else None
            self.mark("active", reused=reused, differences=differences,
                      progressOwner=self.engine.progress is not None,
                      tokenWalReused=bool(store and store.initial_wal_reused),
                      tokenWalInitMs=store.initial_wal_ns / 1e6 if store else None)
        except BaseException:
            self.release()
            self.mark("failed")
            raise
        finally:
            self.discard_wal_reserve()

    def release(self):
        self.discard_wal_reserve()
        if self.engine is not None:
            self.engine.close()
            self.engine = None
        self.mark("released", progressOwner=False)

    def discard_wal_reserve(self):
        if self.prepared_token_wal is not None:
            self.prepared_token_wal.unlink(missing_ok=True)
            self.prepared_token_wal = None
