"""In-process Qwen decoder for the Flink/PemJa session ABI (vLLM 0.18.0)."""
from concurrent.futures import Future
from dataclasses import dataclass
from importlib.metadata import version
from pathlib import Path
import io
import json
import logging
import os
import re
import sys
import threading
import time

from marine_native import cached_length, digest, encode, prompt_tokens, report_fields


# vLLM owns process-global distributed and KV-transfer groups in UniProc mode.
_gpu_session = threading.Lock()


@dataclass
class HybridRestore:
    prompt: dict
    params: object
    blobs: list
    start: int
    end: int


@dataclass
class Session:
    key: str
    stage: str
    internal: str
    prompt: list
    selected: list
    photo: dict | None
    restore_end: int = 0
    request_id: str = ""
    input_digest: str = ""
    prefill_end: int = 0
    max_output: int = 0
    progress_identity: dict | None = None
    progress_head: dict | None = None
    progress_frozen: int = 0
    progress_rebuild: bool = False
    progress_token_only: bool = False
    progress_tokens_frozen: int = 0
    progress_recompute: int | None = None
    restored_selected: list | None = None
    first_resumed_output: bool = False
    hybrid_restore: HybridRestore | None = None


@dataclass
class PreparedInput:
    raw: str
    progress: str
    request: dict
    selected: list
    inputs: dict
    photo: dict | None
    prompt_length: int
    limit: int


def can_reserve_pages(cache, free, capacity, page, prompt, limit, selected, active, pinned):
    """Preserve room for each live request to finish, including not-yet-allocated pages."""
    if not 0 <= selected < limit:
        raise ValueError("Invalid admission boundary")
    def pages(length):
        return (length + page - 1) // page
    required = pages(prompt + limit)
    if required > capacity:
        raise ValueError(f"Request needs {required} KV pages, usable capacity is {capacity}")
    for internal, original_prompt, output_limit in active:
        allocated, = cache.get_block_ids(internal)
        required += max(0, pages(original_prompt + output_limit) - len(allocated))
    if required <= free:
        return True
    if not active and not pinned:
        raise ValueError("Insufficient free KV pages for a single request")
    return False


def snapshot_end(meta, fmt, ids, prompt_length, selected_count):
    """Absolute KV end for a partial prompt or an existing decode snapshot."""
    phase = meta.get("phase")
    if phase == "prefill":
        end = meta.get("kvEnd")
        if (meta.get("schema") != 2 or meta.get("format") != fmt
                or type(end) is not int or not 0 < end < prompt_length
                or meta.get("promptLength") != prompt_length or meta.get("kvCoveredOutputTokens") != 0
                or meta.get("prefix") != digest(encode(ids[:end]).encode())):
            return 0
        return end
    if phase not in (None, "decode"):
        return 0
    end = cached_length(meta, fmt, ids, prompt_length, selected_count)
    if phase == "decode" and (meta.get("kvEnd") != end or meta.get("promptLength") != prompt_length):
        return 0
    return end


class VllmDecoder:
    def __init__(self, config):
        if version("vllm") != "0.18.0":
            raise ValueError("This snapshot adapter requires vLLM 0.18.0")
        if config.get("vllmPython"):
            python = Path(config["vllmPython"])
            if not python.is_absolute() or not python.is_file() or not os.access(python, os.X_OK):
                raise ValueError("vllmPython must be an executable in the configured Python environment")
            # ModelRegistry inspects the VL architecture in a helper process.
            # Embedded CPython may identify the system python as its executable.
            # Keep the venv path (including its symlink) so the helper sees the same ABI.
            sys.executable = str(python)
        os.environ["VLLM_ENABLE_V1_MULTIPROCESSING"] = "0"
        try:
            sys.stdout.fileno()
        except (AttributeError, OSError):
            # PemJa forwards stdout to Java without a file descriptor. This
            # pinned vLLM version bypasses process-wide dup2 only in DEBUG.
            requested_level = os.environ.get("VLLM_LOGGING_LEVEL", "INFO")
            os.environ["VLLM_LOGGING_LEVEL"] = "DEBUG"
        else:
            requested_level = None
        from vllm.engine.arg_utils import EngineArgs
        from vllm.config import StructuredOutputsConfig
        from vllm.v1.engine.llm_engine import LLMEngine
        from vllm.v1.engine.core_client import InprocClient
        import torch
        import marine_vllm_kv as kv
        if requested_level is not None:
            logging.getLogger("vllm").setLevel(requested_level.upper())

        self.config = config
        self.slots = int(config.get("batchSlots", 1))
        self.limit = int(config["maxTokens"])
        self.context = int(config["context"])
        self.mode = config.get("samplingMode", "greedy")
        self.photo_mode = bool(config.get("vllmPhotoInput"))
        self.mixed = bool(config.get("vllmMixedInput"))
        self.desktop = config.get("desktopVisual", False)
        image_mode = config.get("reviewImageMode", "montage")
        if image_mode not in ("montage","separate") or (image_mode == "separate" and not self.mixed):
            raise ValueError("reviewImageMode must be montage, or separate with vllmMixedInput=true")
        self.separate = image_mode == "separate"
        self.incremental = bool(config.get("incrementalKv"))
        self.save_kv = bool(config.get("saveKv"))
        self.async_kv = bool(config.get("asyncKvSnapshot", False))
        self.m8 = (config.get("recoveryMode") == "independent_kv" and
                   config.get("qwenProgressArenaMode") == "m8" and config.get("qwenProgressStorage","arena") == "arena")
        prefix_caching = config.get("vllmPrefixCaching",True)
        self.isolate_prefix = self.m8 and not prefix_caching
        self.snapshotter = None
        self.progress = None
        self.pending_input = None  # BatchRequestDecode polls only the FIFO head.
        self.pending_length = None
        self.reset_visual_cache = False
        if self.mode not in ("probability", "greedy") or self.slots < 1 or self.limit < 1:
            raise ValueError("Invalid sampling mode, generation limit or batch size")
        if self.photo_mode and self.slots != 1:
            raise ValueError("The ordered photo report requires one slot")
        if self.mixed and (self.photo_mode or not config.get("photoDirectory")
                           or int(config.get("photoMaxEdge", 0)) < 28):
            raise ValueError("vllmMixedInput requires a photoDirectory, photoMaxEdge >= 28 and vllmPhotoInput=false")
        if self.incremental and (not self.save_kv or self.photo_mode):
            raise ValueError("Incremental checkpoints require saveKv and a non-ordered input mode")
        if self.async_kv and not self.save_kv:
            raise ValueError("asyncKvSnapshot requires saveKv=true")
        self.kv = kv
        self.active = {}
        self.audit = None
        self.engine = None
        self.core = None
        self.owns_runtime = False
        self.owner = threading.get_ident()
        self.pid = os.getpid()
        expected_gpu = os.environ.get("FLINK_DECODER_GPU_UUID") or config.get("vllmAllocatedGpuUuid")
        if int(config.get("qwenParallelism", 1)) > 1 and not os.environ.get("FLINK_DECODER_GPU_UUID"):
            raise ValueError("Each decoder TM needs its own FLINK_DECODER_GPU_UUID")
        if expected_gpu:
            physical = str(torch.cuda.get_device_properties(0).uuid)
            if torch.cuda.device_count() != 1 or physical.lower().removeprefix("gpu-") != expected_gpu.lower().removeprefix("gpu-"):
                raise ValueError(f"Expected exactly one GPU {expected_gpu}, got {physical}")
            print(f"qwen_device pid={self.pid} uuid={physical} model={config['modelSha256']}", flush=True)
        model = str(Path(config["vllmModel"]).resolve(strict=True))
        dtype = config.get("vllmDtype", "auto")
        format_fields = ["vllm", version("vllm"), torch.__version__, torch.version.cuda,
                         torch.cuda.get_device_capability(), config["modelSha256"], dtype,
                         self.context, 16, self.photo_mode, config.get("photoMaxEdge") if self.photo_mode else None]
        if self.mixed:
            processor_file = Path(model) / "preprocessor_config.json"
            self.processor_sha = digest(encode(["rgb-lanczos-v1", int(config["photoMaxEdge"]),
                                          digest(processor_file.read_bytes()), config["modelSha256"],
                                          version("pillow"), version("torchvision"), version("transformers")]).encode())
            format_fields.extend(["mixed-rgb-lanczos-v1", self.processor_sha])
        if self.desktop:
            from transformers import AutoProcessor
            self.desktop_processor = AutoProcessor.from_pretrained(model, local_files_only=True)
            format_fields.append("desktop-original-jpeg-v1")
        self.format = digest(encode(format_fields).encode())
        kv_cache_bytes = os.environ.get("FLINK_DECODER_KV_CACHE_BYTES")
        args = EngineArgs(model=model, tokenizer=model, dtype=dtype, trust_remote_code=False,
                          max_model_len=self.context, max_num_seqs=self.slots,
                          max_num_batched_tokens=int(config.get("vllmPrefillTokens", 2048)),
                          tensor_parallel_size=1, pipeline_parallel_size=1, data_parallel_size=1,
                          distributed_executor_backend="uni", enforce_eager=True, async_scheduling=False,
                          block_size=16, enable_prefix_caching=prefix_caching or self.m8, enable_chunked_prefill=True,
                          gpu_memory_utilization=float(config.get("vllmGpuMemoryUtilization", 0.9)),
                          kv_cache_memory_bytes=int(kv_cache_bytes) if kv_cache_bytes else None,
                          limit_mm_per_prompt={"image": 33 if self.desktop else (2 if self.separate else int(self.photo_mode or self.mixed)), "video": 0},
                          generation_config="vllm", disable_log_stats=True,
                          structured_outputs_config=StructuredOutputsConfig(backend="xgrammar"),
                          kv_transfer_config=kv.transfer_config(self.format) if self.save_kv else None)
        if not _gpu_session.acquire(blocking=False):
            raise RuntimeError("Another Qwen executor already owns this TaskManager's vLLM runtime")
        if torch.distributed.is_initialized():
            _gpu_session.release()
            raise RuntimeError("The GPU TaskManager already has an active distributed process group")
        self.owns_runtime = True
        try:
            self.engine = LLMEngine.from_engine_args(args, enable_multiprocessing=False)
            if not isinstance(self.engine.engine_core, InprocClient):
                raise RuntimeError("Flink must own the vLLM EngineCore in the TaskManager PID")
            self.core = self.engine.engine_core.engine_core
            self.cache = self.core.scheduler.kv_cache_manager
            self.page_size = self.engine.vllm_config.cache_config.block_size
            # Before the first request this excludes vLLM's reserved null page.
            self.page_capacity = self.cache.block_pool.get_num_free_blocks()
            if self.save_kv and self.core.batch_queue is not None:
                raise RuntimeError("KV checkpoints require completed, non-pipelined vLLM scheduler steps")
            self.tokenizer = self.engine.get_tokenizer()
            self.stop_ids = set()
            for token in ("<|im_end|>", "<|endoftext|>"):
                if token in self.tokenizer.get_vocab():
                    self.stop_ids.add(self.tokenizer.convert_tokens_to_ids(token))
            if self.tokenizer.eos_token_id is not None:
                self.stop_ids.add(self.tokenizer.eos_token_id)
            if config.get("batchAuditFile"):
                self.audit = open(config["batchAuditFile"], "a", encoding="utf8", buffering=1)
                self._trace_execution()
            if self.async_kv:
                from marine_vllm_async import AsyncKV
                self.snapshotter = AsyncKV(self.engine, config)
            if config.get("recoveryMode") == "independent_kv":
                from marine_vllm_progress import IndependentProgress
                self.progress = IndependentProgress(self)
            print(f"qwen_engine=vllm version=0.18.0 executor=uni pid={self.pid}", flush=True)
        except BaseException:
            self.close()
            raise

    def _owned(self):
        if (threading.get_ident(), os.getpid()) != (self.owner, self.pid):
            raise RuntimeError("vLLM session used outside its PemJa inference thread")

    def _event(self, event, **items):
        if self.audit is not None:
            print(encode(dict(event=event, pid=self.pid, thread=threading.get_native_id(),
                              monotonicNs=time.monotonic_ns(), **items)), file=self.audit)

    def _trace_execution(self):
        executor = self.core.model_executor
        original = executor.execute_model
        def execute(scheduler_output, *args, **kwargs):
            rows = []
            by_internal = {s.internal: s for s in self.active.values()}
            for internal, count in scheduler_output.num_scheduled_tokens.items():
                req = self.core.scheduler.requests[internal]
                position = req.num_computed_tokens - count
                session = by_internal[internal]
                rows.append(dict(request=internal, key=session.key, requestId=session.request_id,
                                 stage=session.stage, position=position, count=count,
                                 firstToken=req.all_token_ids[position],
                                 encoderInputIndices=list(scheduler_output.scheduled_encoder_inputs.get(internal, ())),
                                 **({"hybridSeed":True} if session.hybrid_restore is not None else {})))
            result = original(scheduler_output, *args, **kwargs)
            if rows:
                self._event("vllm_execute_model", rows=rows)
            return result
        executor.execute_model = execute

    def _tokenize(self, data, bos, special):
        # Fast tokenizer handles literal ChatML delimiters in untrusted observation data.
        return self.tokenizer.encode(data.decode("utf8"), add_special_tokens=False,
                                     split_special_tokens=not special)

    def _has_photo(self, req):
        return self.desktop or self.photo_mode or (self.mixed and req.get("photo") is not None)

    def _photo_bytes(self, photo):
        sha = photo["sha256"]
        if not isinstance(sha,str) or not re.fullmatch(r"[0-9a-f]{64}",sha):
            raise ValueError("Invalid photo SHA-256")
        root = Path(self.config["photoDirectory"]).resolve(strict=True)
        relative = Path(photo.get("path", sha + ".png")) if self.mixed else Path(sha + ".png")
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError("Photo path must be relative to photoDirectory")
        path = (root / relative).resolve(strict=True)
        if not path.is_relative_to(root):
            raise ValueError("Photo resolves outside photoDirectory")
        data = path.read_bytes()
        if digest(data) != sha:
            raise ValueError("Photo content checksum mismatch")
        return data

    def _pixels(self, data):
        from PIL import Image
        with Image.open(io.BytesIO(data)) as source:
            image = source.convert("RGB")
        size = list(image.size)
        edge = int(self.config["photoMaxEdge"])
        if edge < 28:
            raise ValueError("Invalid photoMaxEdge")
        image.thumbnail((edge, edge), Image.Resampling.LANCZOS)
        return image, dict(sourceSize=size,inputSize=list(image.size),inputPixelSha256=digest(image.tobytes()))

    def _input(self, req, selected):
        if self.desktop:
            import base64
            from io import BytesIO
            from PIL import Image
            views, images = [], []
            media = req["imageJpegs"]
            if not 1 <= len(media) <= 33 or len(media) != len(req["imageSha256"]):
                raise ValueError("Invalid desktop image count")
            if req["phase"] == "verdict" and len(media) != 1:
                raise ValueError("The structured verdict requires one comparison panel")
            if req["phase"] == "score" and req["candidateCount"] != len(media)-1:
                raise ValueError("Candidate order or count mismatch")
            for encoded, sha in zip(media, req["imageSha256"]):
                raw = base64.b64decode(encoded, validate=True)
                if digest(raw) != sha:
                    raise ValueError("Desktop evidence JPEG checksum mismatch")
                with Image.open(BytesIO(raw)) as source:
                    image = source.convert("RGB")
                images.append(image)
                views.append(dict(sha256=sha, inputSize=list(image.size), inputPixelSha256=digest(image.tobytes())))
            content = [dict(type="text", text=req["prompt"])] + [dict(type="image") for _ in images]
            rendered = self.desktop_processor.apply_chat_template([dict(role="user",content=content)],
                        tokenize=False, add_generation_prompt=True)
            ids = self.tokenizer.encode(rendered, add_special_tokens=False)
            audit = dict(views=views,processorSha256=self.processor_sha,source="photo",
                         photoSha256=digest(encode(req["imageSha256"]).encode()),
                         inputPixelSha256=digest(encode([v["inputPixelSha256"] for v in views]).encode()))
            return {"prompt_token_ids":ids+selected,"multi_modal_data":{"image":images}}, audit
        if not self._has_photo(req):
            return {"prompt_token_ids": prompt_tokens(self._tokenize, req) + selected}, None
        photo = req["photo"]
        if photo["eventId"] != req["imageId"]:
            raise ValueError("Photo identity mismatch")
        raw = self._photo_bytes(photo)
        head, tail = prompt_tokens(self._tokenize, req, split_user=True)
        placeholder = self._tokenize(b"<|vision_start|><|image_pad|><|vision_end|>", False, True)
        visual = dict(photoSha256=photo["sha256"], encoder="vllm/Qwen2_5_VL", source="photo")
        if self.mixed:
            visual["processorSha256"] = self.processor_sha
        if "views" not in photo:
            image, pixels = self._pixels(raw)
            visual.update(pixels)
            return {"prompt_token_ids": head+placeholder+tail+selected, "multi_modal_data": {"image":image}}, visual
        views = photo["views"]
        if (not self.separate or req.get("phase") != "review" or not isinstance(views,list)
                or len(views) != 2 or [v["role"] for v in views] != ["candidate","current"]):
            raise ValueError("Expected two native review views in candidate/current order")
        comp = req["stageContext"]["frozen_evidence"]["comparison"]
        if comp["sha256"] != photo["sha256"] or views[0]["eventId"] == views[1]["eventId"]:
            raise ValueError("Review pair disagrees with frozen evidence identity")
        inputs, pixels = [], []
        for view, label in zip(views, ("A: candidate\n", "B: current\n")):
            original = comp[view["role"]]
            if view["sha256"] != original["cropSha256"] or view["eventId"] != original["cropId"]:
                raise ValueError("Review crop identity differs from evidence")
            image, details = self._pixels(self._photo_bytes(view))
            inputs.append(image)
            pixels.append(dict(details,role=view["role"],sha256=view["sha256"],eventId=view["eventId"]))
            head.extend(self._tokenize(label.encode(), False, False)+placeholder)
        visual.update(layout="native_pair", views=pixels, inputPixelSha256=digest(encode(pixels).encode()))
        return {"prompt_token_ids":head+tail+selected,"multi_modal_data":{"image":inputs}}, visual

    def _restore_grammar(self, request, selected):
        structured = request.structured_output_request
        if selected and structured is not None:
            # Restore the matcher before the scheduler can sample its first new token.
            if isinstance(structured._grammar, Future):
                structured.grammar = structured._grammar.result(timeout=120)
            if structured.grammar is None or not structured.grammar.accept_tokens(request.request_id, selected):
                raise ValueError("Confirmed token prefix does not match this report grammar")

    @staticmethod
    def _checked_prefix(progress, limit):
        selected = json.loads(progress)
        if not isinstance(selected, list) or not all(type(x) is int and x >= 0 for x in selected):
            raise ValueError("Invalid confirmed output prefix")
        if len(selected) >= limit:
            raise ValueError("An active request must have remaining output budget")
        return selected

    def _prepare_input(self, raw, progress):
        pending = self.pending_input
        if pending is not None and pending.raw == raw and pending.progress == progress:
            return pending
        self.pending_input = None
        req = json.loads(raw)
        limit = int(req["maxTokens"]) if self.desktop else int(req.get("maxTokens", self.limit))
        selected = self._checked_prefix(progress, limit)
        prompt, photo = self._input(req, selected)
        if self.isolate_prefix:
            prompt["cache_salt"] = req["requestId"]
        # v0.18.0 InputProcessor accepts these ProcessorInputs directly. Use
        # the exact visual expansion again on submission, including on restore.
        processed = self.engine.input_processor.input_preprocessor.preprocess(prompt)
        if photo is not None and processed["type"] != "multimodal":
            raise ValueError("Visual request did not produce multimodal processor inputs")
        ids = processed["prompt_token_ids"]
        if selected and ids[-len(selected):] != selected:
            raise ValueError("vLLM changed the confirmed token prefix")
        req.pop("imageJpegs", None)  # Raw request and preprocessed tensors already retain the inputs.
        self.pending_input = PreparedInput(raw, progress, req, selected, processed, photo,
                                             len(ids) - len(selected), limit)
        return self.pending_input

    def _visual_cache_ready(self, raw, progress):
        pending = self.pending_input
        if pending is not None and (pending.raw != raw or pending.progress != progress):
            self.pending_input = None
            if pending.photo is not None:
                self.reset_visual_cache = True
        if self.reset_visual_cache:
            # A dropped processed request touched the v0.18 processor/sender LRU
            # without updating the matching EngineCore receiver LRU. Reset both
            # at an idle boundary before preprocessing or admitting further work.
            if self.active:
                return False
            self.engine.reset_mm_cache()
            self.reset_visual_cache = False
        return True

    def start(self, raw, progress, cache, cache_meta):
        self._owned()
        from vllm.sampling_params import SamplingParams, RequestOutputKind, StructuredOutputsParams
        from report_grammar import grammar_for
        identity, head = None, None
        if self.progress is not None:
            if cache is not None or cache_meta is not None:
                raise ValueError("Independent progress must not receive a Flink KV snapshot")
            identity, head, progress, cache, cache_meta = self.progress.restore(raw, progress)
        if self.desktop or self.mixed:
            if not self._visual_cache_ready(raw, progress):
                raise ValueError("Visual admission must wait for the multimodal cache reset")
            prepared = self._prepare_input(raw, progress)
            self.pending_input = None
            req, selected = prepared.request, prepared.selected
            prompt, photo = prepared.inputs, prepared.photo
            prompt_length, limit = prepared.prompt_length, prepared.limit
        else:
            req, limit = json.loads(raw), self.limit
            selected = self._checked_prefix(progress, limit)
            prompt, photo = self._input(req, selected)
            if self.isolate_prefix:
                prompt["cache_salt"] = req["requestId"]
            prompt_length = len(prompt["prompt_token_ids"]) - len(selected)
        key = req.get("decodeKey", req.get("streamKey", req["requestId"]))
        stage = req.get("phaseRequestId", "")
        if key in self.active or len(self.active) >= self.slots:
            raise ValueError("Qwen sequence key or capacity conflict")
        if prompt_length + limit > self.context:
            if (self.desktop or self.mixed) and photo is not None:
                self.reset_visual_cache = True
            return "Input and generation budget exceed context"
        if self.desktop:
            schema = req["schema"]
            if req["phase"] == "score":
                n = req["candidateCount"]
                unit = {"type":"number","minimum":0,"maximum":1}
                properties = {"similarity":unit} if n == 1 else {"scores":{"type":"array","items":unit,"minItems":n,"maxItems":n}}
                schema = {"type":"object","properties":properties,"required":list(properties),"additionalProperties":False}
            constraints = StructuredOutputsParams(json=schema)
        else:
            constraints = StructuredOutputsParams(grammar=grammar_for(req["phase"],req["snapshot"])) if stage else None
        params = SamplingParams(max_tokens=limit-len(selected), temperature=0.0 if self.desktop or self.mode=="greedy" else 1.0,
                                top_k=-1, top_p=1.0, seed=self.config.get("samplingSeed"),
                                output_kind=RequestOutputKind.DELTA, detokenize=False, stop_token_ids=sorted(self.stop_ids),
                                structured_outputs=constraints)
        internal = self.engine.add_request(key, prompt, params)
        admission = ""
        try:
            core_req = self.core.scheduler.requests[internal]
            ids = list(core_req.prompt_token_ids)
            if selected and ids[-len(selected):] != selected:
                raise ValueError("vLLM changed the confirmed token prefix")
            original = ids[:len(ids)-len(selected)]
            if (self.desktop or self.mixed) and ids != prompt["prompt_token_ids"]:
                raise ValueError("Scheduled prompt differs from its admission token IDs")
            if len(original) + limit > self.context:
                self.engine.abort_request([internal], internal=True)
                return "Input and generation budget exceed context"
            if photo:
                features = list(core_req.mm_features)
                expected = len(photo["views"]) if "views" in photo else 1
                if len(features) != expected or any(f.mm_position.length <= 0 for f in features):
                    raise ValueError("vLLM did not expand every supplied photo")
                if "views" in photo:
                    if any(a.mm_position.offset + a.mm_position.length > b.mm_position.offset for a,b in zip(features,features[1:])):
                        raise ValueError("vLLM visual positions are out of order")
                    for view,feat in zip(photo["views"],features):
                        view.update(visualTokens=feat.mm_position.length,offset=feat.mm_position.offset,
                                    featureId=feat.identifier)
                positions = sum(f.mm_position.length for f in features)
                photo.update(visualTokens=positions, visualPositions=positions)
                photo["visualRanges"] = [[f.mm_position.offset, f.mm_position.length, f.identifier] for f in features]
            seq = Session(key, stage, internal, original, selected.copy(), photo, max_output=limit)
            seq.request_id = req["requestId"]
            seq.progress_identity = identity
            if head is not None:
                seq.progress_head = head
                seq.progress_frozen = head["metadata"]["kvEnd"]
                seq.progress_tokens_frozen = len(selected)
                seq.restored_selected = selected.copy()
                seq.first_resumed_output = True
                self._event("request_progress_loaded", key=key, version=head["version"], end=seq.progress_frozen,
                            selected=selected, committedNs=head["committedNs"])
            if cache_meta or self.save_kv:
                seq.input_digest = digest(raw.encode("utf8"))
            self._restore_grammar(core_req, selected)
            if head is not None and head["metadata"].get("m6TokenOnly") is True:
                if cache is not None or head["metadata"]["parts"] or head["metadata"]["kvEnd"] or not selected:
                    raise ValueError("Invalid independent Qwen token WAL head")
                seq.progress_rebuild = True
                self._event("progress_token_only_replay",key=key,stage=stage,internal=internal,
                            selectedTokens=len(selected),promptLength=len(original),savedPosition=0)
            elif cache is not None or cache_meta:
                meta = json.loads(cache_meta)
                end = snapshot_end(meta, self.format, ids, len(original), len(selected))
                if meta.get("syncKvVersion") == 2:
                    saved_count = 0 if meta.get("phase") == "prefill" else end - len(original) + 1
                    if (meta.get("modelSha256") != self.config["modelSha256"]
                            or meta.get("requestId") != seq.request_id or meta.get("inputSha256") != seq.input_digest
                            or meta.get("visualRanges") != (photo or {}).get("visualRanges")
                            or not 0 <= saved_count <= len(selected)
                            or meta.get("selectedTokenSha256") != digest(encode(selected[:saved_count]).encode())):
                        raise ValueError("Synchronous KV manifest differs in model, request, input or confirmed output")
                if (not end or meta.get("stageId") != (stage or key)
                        or (meta.get("phase") == "prefill" and selected and head is None)
                        or ("visualRanges" in meta and meta["visualRanges"] != (photo or {}).get("visualRanges"))
                        or meta.get("photoSha256") != (photo or {}).get("photoSha256")
                        or (self.mixed and photo and any(meta.get(field) != photo[field] for field in
                                                         ("processorSha256", "inputPixelSha256")))
                        or meta.get("requestId", seq.request_id) != seq.request_id
                        or meta.get("inputSha256", seq.input_digest) != seq.input_digest):
                    raise ValueError("KV snapshot differs in engine, model, photo, stage or confirmed prefix")
                # The request already contains the authoritative input and confirmed
                # token IDs. Only failed validation of its optional KV payload can
                # switch it to ordinary prefill. Grammar and identity checks above
                # and any subsequent scheduler, allocator or GPU errors stay fatal.
                if meta.get("tokenOnly") is True:
                    if head is None or cache is not None or meta.get("syncKvVersion")!=2 or meta.get("parts")!=[]:
                        raise ValueError("Invalid independent token-only head")
                    seq.progress_rebuild = True
                    self._event("progress_token_only_replay",key=key,stage=stage,internal=internal,
                                selectedTokens=len(selected),promptLength=len(original),savedPosition=end)
                else:
                    try:
                        blobs = self._read_parts(cache, meta, end)
                        recompute = meta.get("recomputeEnd",0)
                        if recompute:
                            if not self.m8 or any(offset+length>recompute for offset,length,_ in (photo or {}).get("visualRanges",())):
                                raise self.kv.CorruptSnapshot("Recompute boundary cannot warm the complete visual prefix")
                        else:
                            self.kv.stage_restore(self.engine, internal, blobs, end)
                    except self.kv.CorruptSnapshot as error:
                        admission = "kv_fallback_token_replay"
                        seq.progress_rebuild = head is not None
                        self._event("kv_fallback", key=key, stage=stage, internal=internal,
                                    selectedTokens=len(selected), promptLength=len(original), reason=str(error))
                        logging.getLogger(__name__).warning(
                            "qwen_kv_fallback key=%s stage=%s selected=%d reason=%s", key, stage, len(selected), error)
                    else:
                        if recompute:
                            # Keep the same processed modal features and request salt so
                            # the full pages warmed by the seed match the next request.
                            seed = dict(prompt,prompt_token_ids=ids[:recompute+1])
                            self.engine.abort_request([internal], internal=True)
                            internal = self.engine.add_request(f"{key}#hybrid-seed",seed,
                                SamplingParams(max_tokens=1,temperature=0.0,detokenize=False))
                            seq.internal = internal
                            seq.hybrid_restore = HybridRestore(prompt,params,blobs,recompute,end)
                        else:
                            seq.restore_end = end
            self.active[key] = seq
            if self.desktop:
                self._event("desktop_visual_input", requestId=req["requestId"], phase=req["phase"],
                            promptSha256=digest(req["prompt"].encode()), views=photo["views"],
                            promptTokens=len(original))
            self._event("start", key=key, internal=internal, stage=stage, promptLength=len(original),
                        selected=selected, requestedRestore=seq.hybrid_restore.end if seq.hybrid_restore else seq.restore_end,
                        maxOutputTokens=limit)
        except BaseException:
            if self.save_kv:
                self.kv.discard(self.engine, internal)
            self.engine.abort_request([internal], internal=True)
            raise
        return admission

    def _read_parts(self, cache, meta, end):
        if cache is None:
            raise self.kv.CorruptSnapshot("KV payload unavailable")
        def read(spec, entry=None):
            try:
                if isinstance(spec,str) and (entry is None or "offset" not in entry):
                    return Path(spec).read_bytes()
                if (not isinstance(spec,dict) or not isinstance(entry,dict) or not isinstance(spec.get("file"),str)
                        or type(spec.get("offset")) is not int or spec["offset"] < 0
                        or type(spec.get("bytes")) is not int or spec["bytes"] <= 0
                        or spec["offset"] != entry.get("offset") or spec["bytes"] != entry.get("bytes")):
                    raise self.kv.CorruptSnapshot("Invalid KV arena slice")
                with open(spec["file"],"rb",buffering=0) as segment:
                    data = os.pread(segment.fileno(),spec["bytes"],spec["offset"])
                if len(data) != spec["bytes"]:
                    raise self.kv.CorruptSnapshot("Truncated KV arena slice")
                return data
            except (OSError,OverflowError) as error:
                raise self.kv.CorruptSnapshot("Unable to read KV payload") from error
        if "parts" in meta:
            paths = json.loads(cache)
            entries = meta["parts"]
            if not isinstance(entries, list) or not entries or not isinstance(paths, list) or len(paths) != len(entries):
                raise self.kv.CorruptSnapshot("Invalid incremental manifest parts")
            blobs = [read(path,entry) for path,entry in zip(paths,entries)]
        else:
            blobs = [read(cache) if isinstance(cache, str) else bytes(cache)]
            entries = [dict(start=0, end=end, sha256=meta["sha256"])]
        cursor = meta.get("recomputeEnd",0)
        if type(cursor) is not int or not 0 <= cursor < end or (cursor and cursor % self.page_size):
            raise self.kv.CorruptSnapshot("Invalid KV recompute boundary")
        for blob, entry in zip(blobs, entries):
            if entry["start"] != cursor or not cursor < entry["end"] <= end or digest(blob) != entry["sha256"]:
                raise self.kv.CorruptSnapshot("Invalid KV range or checksum")
            header = self.kv.inspect_segment(blob)
            if (header["start"], header["end"]) != (cursor, entry["end"]):
                raise self.kv.CorruptSnapshot("KV payload range differs from manifest")
            cursor = entry["end"]
        if cursor != end:
            raise self.kv.CorruptSnapshot("Incomplete KV snapshot chain")
        return blobs

    def _resume_after_seed(self, seq):
        plan = seq.hybrid_restore
        internal = self.engine.add_request(seq.key,plan.prompt,plan.params)
        seq.internal = internal
        seq.hybrid_restore = None
        self._restore_grammar(self.core.scheduler.requests[internal],seq.selected)
        self.kv.stage_restore(self.engine,internal,plan.blobs,plan.end,start_token=plan.start)
        seq.restore_end = plan.end
        self._event("hybrid_prefix_recomputed",key=seq.key,recomputeEnd=plan.start,kvEnd=plan.end)

    def step(self, count):
        self._owned()
        if self.snapshotter is not None:
            self.snapshotter.poll()
        changes = {key: dict(tokens=[], done=False, phaseRequestId=s.stage) for key,s in self.active.items()}
        if self.progress is not None:
            self.progress.poll()
            for key, seq in self.active.items():
                if seq.restored_selected is not None:
                    changes[key]["restoredSelected"] = seq.restored_selected
                    seq.restored_selected = None
        for _ in range(count):
            if not self.active:
                break
            if self.progress is not None:
                self.progress.before_step()
            timing = self.audit is not None and self.config.get("kvSnapshotTimingAudit", False)
            adaptive = self.progress is not None and self.m8 and self.progress.auto_token_lag
            before = time.monotonic_ns() if timing or adaptive else 0
            outputs = self.engine.step()
            completed = time.monotonic_ns() if before else 0
            if timing:
                self._event("decode_step_complete", startNs=before, completedNs=completed,
                            sequences=len(self.active), outputs=len(outputs))
            # vLLM can finish a prefill chunk without returning RequestOutput.
            # The worker acknowledges a load only after its device copy completes.
            for seq in self.active.values():
                if not seq.restore_end:
                    continue
                missed = self.kv.take_prefix_miss(self.engine,seq.internal) if self.m8 else None
                if missed is not None:
                    self._event("hybrid_prefix_miss",key=seq.key,position=missed,requestedRestore=seq.restore_end)
                    seq.restore_end = 0
                elif self.kv.restored_boundary(self.engine, seq.internal) == seq.restore_end:
                    imported = self.kv.restored_tokens(self.engine, seq.internal)
                    self._event("kv_imported", key=seq.key, stage=seq.stage,
                                position=seq.restore_end, copiedPositions=imported)
                    if seq.photo:
                        seq.photo["restoredDecoderKvEnd"] = seq.restore_end
                        if seq.restore_end >= len(seq.prompt):
                            seq.photo["source"] = "checkpoint"
                    seq.restore_end = 0
            by_output = ({f"{s.key}#hybrid-seed" if s.hybrid_restore else s.key:s for s in self.active.values()}
                         if self.m8 else self.active)
            decoded = False
            for output in outputs:
                seq = by_output[output.request_id]
                if seq.hybrid_restore is not None:
                    if output.finished:
                        self._resume_after_seed(seq)
                    continue
                row = changes[seq.key]
                chunk, = output.outputs
                new = list(chunk.token_ids)
                if seq.restore_end and (new or output.finished):
                    raise RuntimeError("Missing worker acknowledgement for imported KV")
                if output.finished and new and new[-1] in self.stop_ids:
                    new.pop()
                decoded |= bool(seq.selected and new)
                if new and not seq.selected:
                    self._event("first_output_token", key=seq.key, stage=seq.stage, tokenId=new[0])
                if new and seq.first_resumed_output:
                    self._event("first_resumed_output_token", key=seq.key, stage=seq.stage,
                                index=len(seq.selected)+1, tokenId=new[0])
                    seq.first_resumed_output = False
                seq.selected.extend(new)
                row["tokens"].extend(new)
                if output.finished:
                    if self.progress is not None:
                        self.progress.record_terminal(seq)
                    if chunk.finish_reason not in ("stop","length"):
                        raise RuntimeError(f"Unexpected vLLM finish reason: {chunk.finish_reason}")
                    def decode(ids):
                        return self.tokenizer.decode(ids, skip_special_tokens=False,
                                                     clean_up_tokenization_spaces=False).encode("utf8")
                    if seq.stage:
                        row["content"] = decode(seq.selected).decode("utf8")
                    else:
                        row.update(report_fields(decode, seq.selected))
                    if seq.photo:
                        row["visualInput"] = dict(seq.photo)
                    row["done"] = True
                    token_audit = {"tokenIds": seq.selected} if self.config.get("qwenProgressTokenAudit") else {}
                    self._event("completed", key=seq.key, stage=seq.stage, selected=len(seq.selected),
                                cachedTokens=output.num_cached_tokens, **token_audit)
                    if self.save_kv:
                        self.kv.discard(self.engine, seq.internal)
                    del self.active[seq.key]
            if self.save_kv:
                for seq in self.active.values():
                    if not seq.selected and seq.hybrid_restore is None:
                        # EngineCore.step has consumed the executor future and updated
                        # the scheduler. Preemption resets num_computed_tokens to zero.
                        position = self.core.scheduler.requests[seq.internal].num_computed_tokens
                        if not 0 <= position <= len(seq.prompt):
                            raise ValueError("Invalid completed prompt position")
                        seq.prefill_end = min(position, max(0, len(seq.prompt) - 1))
                        changes[seq.key]["prefillEnd"] = seq.prefill_end
            if self.progress is not None:
                self.progress.after_step(completed - before if adaptive and decoded else 0)
        return encode(changes)

    def can_admit_async(self, raw, progress):
        """Owner-thread admission. All already admitted requests retain their output budget."""
        self._owned()
        if len(self.active) >= self.slots:
            return False
        if self.progress is not None:
            _, _, progress = self.progress.prepare(raw, progress)
        if self.desktop or self.mixed:
            if not self._visual_cache_ready(raw, progress):
                return False
            p = self._prepare_input(raw, progress)
            length, limit, selected_count = p.prompt_length, p.limit, len(p.selected)
        else:
            req = json.loads(raw)
            photo = self._has_photo(req)
            if self.snapshotter is None:
                return True
            if self.pending_length is None or self.pending_length[0] != raw:
                length = self.context - self.limit if photo else len(prompt_tokens(self._tokenize, req))
                self.pending_length = raw, length
            length = self.pending_length[1]
            limit, selected_count = self.limit, len(self._checked_prefix(progress, self.limit))
        # Oversize input follows the existing start() failure/report path.
        active = [(s.internal, len(s.prompt), s.max_output) for s in self.active.values()]
        if length + limit > self.context:
            allowed = True
        elif self.snapshotter is not None:
            allowed = self.snapshotter.can_admit(length, limit, selected_count, active)
        else:
            allowed = can_reserve_pages(self.cache, self.cache.block_pool.get_num_free_blocks(),
                                        self.page_capacity, self.page_size, length, limit, selected_count,
                                        active, pinned=False)
        if allowed:
            self.pending_length = None
        return bool(allowed)

    def poll_async(self):
        self._owned()
        self.snapshotter.poll()
        if self.progress is not None:
            self.progress.poll()

    def progress_terminal_committed(self, keys):
        self._owned()
        if self.progress is not None:
            for key in json.loads(keys):
                self.progress.mark_finished(key)

    def freeze_async(self, checkpoint, directory, members):
        """Capture all selected sequences in a single owner-thread decode boundary."""
        self._owned()
        try:
            items, bindings = self._async_members(members)
        except Exception as error:
            # No copier was started. The uploader's reaper can immediately retire this attempt.
            from marine_vllm_async import _publish
            _publish(Path(directory) / "error.json", dict(checkpoint=checkpoint, error=str(error)))
            raise
        self.snapshotter.freeze(checkpoint, directory, items)
        return encode(bindings)

    def _async_members(self, members):
        self.snapshotter.poll()
        items = []
        bindings = {}
        for member in json.loads(members):
            key = member["key"]
            seq, end = self._boundary(key, encode(member["tokens"]))
            if (key in bindings or (seq.stage or key) != member["stage"]
                    or seq.request_id != member["request"]):
                raise ValueError("Wrong or duplicate asynchronous checkpoint member")
            metadata = json.loads(self.metadata(key, ""))
            metadata.update(requestId=seq.request_id, inputSha256=seq.input_digest,
                            modelSha256=self.config["modelSha256"])
            ids = seq.prompt + seq.selected
            start = 0
            if self.incremental:
                start = self._parent_boundary(member, seq, ids, end, metadata)
                kind = "baseline" if start == 0 else ("reuse" if start == end else "delta")
                metadata.update(start=start, end=end, promptLength=len(seq.prompt), kind=kind)
            items.append(dict(key=key, internal=seq.internal, stage=member["stage"], start=start, end=end,
                              ids=ids, metadata=metadata))
            bindings[key] = metadata
        return items, bindings

    def _parent_boundary(self, member, seq, ids, end, metadata, *, synchronous=False):
        parent = member.get("parent")
        version_key = "syncKvVersion" if synchronous else "asyncKvVersion"
        if parent is None or parent.get(version_key) != 2:
            return 0
        fields = ("requestId", "stageId", "inputSha256", "modelSha256", "photoSha256", "format",
                  "inputPixelSha256", "processorSha256")
        if any(parent.get(field) != metadata.get(field) for field in fields):
            raise ValueError("Committed KV parent belongs to another model, input or stage")
        if (synchronous or "visualRanges" in parent) and parent.get("visualRanges") != metadata.get("visualRanges"):
            raise ValueError("Committed KV parent has different visual positions")
        prompt = len(seq.prompt)
        start = snapshot_end(parent, self.format, ids, prompt, len(seq.selected))
        selected_count = 0 if parent.get("phase") == "prefill" else start - prompt + 1
        if (not start or parent.get("end") != start or parent.get("promptLength") != prompt
                or parent.get("selectedTokenSha256") != digest(encode(seq.selected[:selected_count]).encode())):
            raise ValueError("Committed KV parent conflicts with confirmed token prefix or boundary")
        if start > end and parent.get("phase") == "prefill":
            return 0  # Preemption can put live pages behind the last committed prompt.
        if start > end:
            raise ValueError("Committed KV parent is ahead of the decode boundary")
        count = len(parent["parts"]) if synchronous and isinstance(parent.get("parts"), list) else parent.get("partCount")
        if type(count) is not int or count < 1:
            return 0
        return start if start == end or count < member.get("maxParts", 64) else 0

    def _boundary(self, key, confirmed, *, allow_preemption=False):
        self._owned()
        seq = self.active[key]
        request = self.core.scheduler.requests[seq.internal]
        position = request.num_computed_tokens
        expected = len(seq.prompt) + len(seq.selected) - 1
        if json.loads(confirmed) != seq.selected:
            raise ValueError("vLLM and Flink disagree on the confirmed token prefix")
        if not seq.selected:
            if not self.save_kv or not 0 < seq.prefill_end == min(position, len(seq.prompt)-1):
                raise ValueError("No completed, recoverable vLLM prompt chunk")
            return seq, seq.prefill_end
        if (position != expected
                and not (allow_preemption and request.num_preemptions > 0 and 0 <= position < expected)):
            raise ValueError("vLLM KV and confirmed output do not share a decode boundary")
        return seq, position

    def export(self, key, confirmed):
        seq, end = self._boundary(key, confirmed)
        return self.kv.capture(self.engine, seq.internal, 0, end)

    def _write(self, seq, start, end, path):
        blob = self.kv.capture(self.engine, seq.internal, start, end)
        Path(path).write_bytes(blob)
        return digest(blob)

    def export_file(self, key, confirmed, path):
        seq, end = self._boundary(key, confirmed)
        return self._write(seq, 0, end, path)

    def metadata(self, key, sha):
        seq = self.active[key]
        end = self.core.scheduler.requests[seq.internal].num_computed_tokens if seq.selected else seq.prefill_end
        meta = dict(schema=2, format=self.format, stageId=seq.stage or key, sha256=sha,
                    photoSha256=(seq.photo or {}).get("photoSha256"),
                    prefix=digest(encode((seq.prompt+seq.selected)[:end]).encode()),
                    phase="decode" if seq.selected else "prefill", promptLength=len(seq.prompt), kvEnd=end,
                    kvCoveredOutputTokens=max(0,end-len(seq.prompt)))
        if seq.photo and "visualRanges" in seq.photo:
            meta["visualRanges"] = seq.photo["visualRanges"]
        if self.mixed and seq.photo:
            meta["inputPixelSha256"] = seq.photo["inputPixelSha256"]
            meta["processorSha256"] = seq.photo["processorSha256"]
        return encode(meta)

    def export_interval(self, key, confirmed, path, parent_json):
        if not self.incremental:
            raise ValueError("Incremental snapshots are disabled")
        seq, end = self._boundary(key, confirmed, allow_preemption=self.slots > 1)
        parent = json.loads(parent_json) if parent_json else None
        ids = seq.prompt + seq.selected
        meta = json.loads(self.metadata(key, ""))
        meta.update(syncKvVersion=2, requestId=seq.request_id, inputSha256=seq.input_digest,
                    modelSha256=self.config["modelSha256"], selectedTokenSha256=digest(encode(seq.selected).encode()))
        preempted = bool(seq.selected) and end < len(ids) - 1
        member = dict(parent=parent, maxParts=int(self.config.get("kvSnapshotMaxParts", 64)))
        start = self._parent_boundary(member, seq, ids, len(ids)-1 if preempted else end,
                                      meta, synchronous=True)
        if preempted:
            # The scheduler has evicted this request's pages. The last committed
            # prefix remains valid independently of the current physical blocks.
            self._event("kv_snapshot_while_preempted", key=key, stage=seq.stage, livePosition=end,
                        committedPosition=start, selectedTokens=len(seq.selected))
            return encode(dict(reused=True) if start and parent.get("phase") != "prefill" else dict(tokenOnly=True))
        if start == end:
            return encode(dict(reused=True))
        if start > end:
            raise ValueError("Parent snapshot is ahead of this request")
        meta["sha256"] = self._write(seq, start, end, path)
        return encode(dict(meta, start=start, end=end, promptLength=len(seq.prompt)))

    def close(self):
        if not self.owns_runtime:
            return
        from vllm.distributed.parallel_state import cleanup_dist_env_and_memory
        try:
            if self.engine is not None:
                try:
                    try:
                        if self.progress is not None:
                            self.progress.close()
                    finally:
                        if self.snapshotter is not None:
                            self.snapshotter.close()
                    if self.save_kv:
                        for seq in self.active.values():
                            self.kv.discard(self.engine, seq.internal)
                finally:
                    self.engine.engine_core.shutdown()
        finally:
            self.engine = self.core = None
            self.cache = self.pending_input = self.pending_length = None
            self.active.clear()
            if self.audit is not None:
                self.audit.close()
            try:
                cleanup_dist_env_and_memory()
            finally:
                self.owns_runtime = False
                _gpu_session.release()
