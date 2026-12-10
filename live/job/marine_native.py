"""Native sessions for the embedded Flink operators (loaded by PemJa inside the JVM)."""
from dataclasses import dataclass
from contextlib import ExitStack
import ctypes
import hashlib
import json
import os
import mmap
import platform
import struct
import sys
import time
import threading
from pathlib import Path


def digest(data):
    return hashlib.sha256(data).hexdigest()


def file_digest(path):
    with open(path, "rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def encode(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":"))


class Detector:
    def __init__(self, kind, config):
        sys.path.insert(0, config["adapters"])
        from adapters import OpticalDetector, SonarDetector
        self.kind = kind
        self.root = Path(config["frames"]).resolve(strict=True)
        if kind == "optical":
            self.model = OpticalDetector()
        else:
            self.model = SonarDetector(config.get("sonar_resize_short_max_side", (800, 1333)))
        expected = {"optical": "634279b40c07c6391472c51ad45b81ebc48706a9a1fe72dd3396322acd0c053b",
                    "sonar": "d89f9d04ad95a18fef743b48bc4fb96395455ed4034b10600646d7e7b15b04c9"}
        if self.model.metadata["sha256"] != expected[kind]:
            raise ValueError("Unexpected detector weights")
        if kind == "sonar" and "folded_polar_layers" not in self.model.metadata:
            # Distributed workers have this module next to marine_native. A source
            # checkout (including frame-recovery probes) uses the shared runtime.
            runtime = Path(__file__).resolve().parent.parent / "runtime"
            if runtime.is_dir():
                sys.path.append(str(runtime))
            from polar_pooling import fuse_polar_convolutions
            count = fuse_polar_convolutions(self.model.model)
            self.model.metadata.update(polar_pool_implementation="linear_avg_pool_conv_fold_v1",
                                       folded_polar_layers=count)
        if kind == "sonar" and self.model.metadata["folded_polar_layers"] != 4:
            raise ValueError("Expected four folded FCOS-Polar convolution pairs")

    def infer(self, raw):
        import cv2
        import numpy as np
        request = json.loads(raw)
        try:
            image_id = request["imageId"]
            if not isinstance(image_id, str) or not image_id:
                raise ValueError("Expected nonempty imageId")
            path = (self.root / request["image"]).resolve()
            if not path.is_relative_to(self.root):
                raise ValueError("Image outside configured frame directory")
            data = path.read_bytes()
            if digest(data) != request["imageSha256"]:
                raise ValueError("Image digest mismatch")
            mode = cv2.IMREAD_COLOR if self.kind == "optical" else cv2.IMREAD_GRAYSCALE
            image = cv2.imdecode(np.frombuffer(data, np.uint8), mode)
            if image is None:
                raise ValueError("Unreadable image")
        except (KeyError, ValueError, TypeError, FileNotFoundError, cv2.error) as error:
            return encode(dict(request, status="failed", reason=str(error)))
        return encode(dict(request, detections=self.model.detect(image),
                           detector=self.model.metadata, detectorPid=os.getpid()))


def prompt_tokens(tok, request, split_user=False):
    if "phaseRequestId" in request:
        # Common prefix lets advice reuse the full snapshot prefill in the same slot.
        head = (tok(b"<|im_start|>system\n", False, True)
                + tok(request["system"].encode(), False, False)
                + tok(b"<|im_end|>\n<|im_start|>user\n", False, True))
        tail = (tok(encode(request["snapshot"]).encode(), False, False)
                + tok(("\n" + request["instruction"] + "\n" + encode(request["stageContext"])).encode(), False, False)
                + tok(b"<|im_end|>\n<|im_start|>assistant\n", False, True))
        return (head, tail) if split_user else head + tail
    facts = {k: request[k] for k in ("snapshotId", "imageId", "summary", "detections") if k in request}
    content = encode(facts)
    # Tokenize untrusted observations separately so data cannot inject ChatML control tokens.
    return (tok(b"<|im_start|>system\nDescribe the supplied observations. Return one JSON object with a nonempty string field description.<|im_end|>\n<|im_start|>user\n", False, True)
                   + tok(content.encode(), False, False)
                   + tok(b"<|im_end|>\n<|im_start|>assistant\n", False, True))

def cached_length(meta, fmt, prefix, prompt_len, output_len):
    if not isinstance(meta, dict) or meta.get("format") != fmt:
        return 0
    if meta.get("schema") == 2:
        covered = meta.get("kvCoveredOutputTokens")
    elif "schema" not in meta and type(meta.get("position")) is int:
        # v1.0 stored an absolute position, including the prompt.
        covered = meta["position"] - prompt_len
    else:
        return 0
    if type(covered) is not int or not 0 <= covered < output_len:
        return 0
    end = prompt_len + covered
    if meta.get("prefix") != digest(encode(prefix[:end]).encode()):
        return 0
    return end

def check_kv_positions(stream, start, end):
    """Read the single-sequence cell table written by the pinned unified KV backend."""
    stream.seek(0)
    streams, count = struct.unpack("<II", stream.read(8))
    if streams != 1 or count != end-start:
        raise ValueError("Native KV cell count differs from snapshot interval")
    cells = struct.iter_unpack("<iIi", stream.read(12 * count))
    positions = []
    for pos, owners, slot in cells:
        if owners != 1 or slot < 0:
            raise ValueError("Unexpected single-sequence KV metadata")
        positions.append(pos)
    if sorted(positions) != list(range(start, end)):
        raise ValueError("Native KV positions differ from checkpoint interval")
    return positions


def report_fields(detokenize, output):
    try:
        obj = json.loads(detokenize(output).decode("utf-8"))
        if not isinstance(obj, dict) or not isinstance(obj.get("description"), str) or not obj["description"].strip():
            raise ValueError("Expected nonempty description")
        return {"description": obj["description"]}
    except (UnicodeError, ValueError) as error:
        return {"error": str(error)}


class Decoder:
    def __init__(self, config):
        import llama_cpp as api
        from importlib.metadata import version
        if version("llama-cpp-python") != "0.3.16":
            raise ValueError("This adapter requires llama-cpp-python 0.3.16")
        self.api = api
        self.sha = config["modelSha256"]
        if file_digest(config["gguf"]) != self.sha:
            raise ValueError("GGUF digest mismatch")
        self.model = api.Llama(model_path=config["gguf"], n_ctx=config["context"],
                               n_gpu_layers=config["gpuLayers"], n_threads=config.get("cpuThreads", 4),
                               n_threads_batch=config.get("cpuThreads", 4), verbose=False)
        self.format = digest(encode([self.sha, file_digest(api.llama_cpp._lib._name),
                                     platform.machine(), config["context"], config["gpuLayers"]]).encode())
        mode = config.get("samplingMode", "greedy")
        if mode == "probability":
            # Categorical draw over the full softmax distribution (temperature 1).
            self.sampler = api.llama_sampler_init_dist(api.LLAMA_DEFAULT_SEED)
        elif mode == "greedy":
            self.sampler = api.llama_sampler_init_greedy()
        else:
            raise ValueError(f"Unknown samplingMode: {mode}")
        self.limit = config["maxTokens"]
        self.prompt = []
        self.output = []
        # Initialize kernels and verify logits availability before accepting a request.
        self.model.eval(self.model.tokenize(b"test", add_bos=False))
        self.model.reset()

    def start(self, raw, progress, cache, cache_meta):
        request = json.loads(raw)
        self.prompt = prompt_tokens(self.model.tokenize, request)
        self.output = json.loads(progress)
        if len(self.prompt) + self.limit > self.model.n_ctx():
            return "Input and generation budget exceed context"
        if not self.output and cache is None and cache_meta is None:
            # Reuse only resident KV from this subtask. eval() truncates the
            # old suffix at n_tokens. Leave one token to compute fresh logits.
            resident = self.model.input_ids[:self.model.n_tokens]
            self.model.n_tokens = self.model.longest_token_prefix(resident, self.prompt[:-1])
            return ""
        # Recovery uses the request's checkpoint, or rebuilds it from tokens.
        self.model.reset()
        prefix = self.prompt + self.output
        if cache and cache_meta:
            # Sequence snapshots do not include next-token logits. Keep at least
            # one known token to evaluate after import before choosing a new one.
            try:
                meta = json.loads(cache_meta)
            except (TypeError, ValueError):
                meta = None
            n = self._cached_prefix_length(meta, prefix)
            if n and digest(cache) == meta.get("sha256"):
                buf = (ctypes.c_uint8 * len(cache)).from_buffer_copy(cache)
                if self.api.llama_state_seq_set_data(self.model.ctx, buf, len(cache), 0) == len(cache):
                    self.model.input_ids[:n] = prefix[:n]
                    self.model.n_tokens = n
        return ""

    def _cached_prefix_length(self, meta, prefix):
        return cached_length(meta, self.format, prefix, len(self.prompt), len(self.output))

    def step(self, count):
        tokens = []
        done = False
        for _ in range(count):
            prefix = self.prompt + self.output
            self.model.eval(prefix[self.model.n_tokens:])
            token = int(self.api.llama_sampler_sample(self.sampler, self.model.ctx, -1))
            if self.api.llama_vocab_is_eog(self.model._model.vocab, token):
                done = True
                break
            tokens.append(token)
            self.output.append(token)
            if len(self.output) >= self.limit:
                done = True
                break
        result = dict(tokens=tokens, done=done)
        if done:
            result.update(report_fields(self.model.detokenize, self.output))
        return encode(result)

    def export(self, confirmed=None):
        # Fence all backend work for this context before reading any layer's KV.
        self.api.llama_synchronize(self.model.ctx)
        if confirmed is not None and json.loads(confirmed) != self.output:
            raise RuntimeError("Checkpoint tokens differ from decoder output")
        if not self.output or self.model.n_tokens != len(self.prompt) + len(self.output) - 1:
            raise RuntimeError("Checkpoint is outside the completed decode-step boundary")
        size = self.api.llama_state_seq_get_size(self.model.ctx, 0)
        if size <= 0:
            raise RuntimeError("Empty KV export")
        buf = (ctypes.c_uint8 * size)()
        if self.api.llama_state_seq_get_data(self.model.ctx, buf, size, 0) != size:
            raise RuntimeError("Incomplete KV export")
        return bytes(buf)

    def metadata(self, sha):
        n = self.model.n_tokens
        covered = n - len(self.prompt)
        if not 0 <= covered < len(self.output):
            raise RuntimeError("KV snapshot must leave a selected token for the next decode step")
        return encode(dict(schema=2, format=self.format, kvCoveredOutputTokens=covered, sha256=sha,
                           prefix=digest(encode((self.prompt + self.output)[:n]).encode())))

    def close(self):
        self.api.llama_sampler_free(self.sampler)
        self.model.close()




@dataclass
class Sequence:
    slot: int
    ids: list
    prompt_len: int
    pos: int
    sampler: object
    phase_id: str = ""


class BatchDecoder:
    def __init__(self, config):
        import llama_cpp as api
        from llama_cpp import _internals as native
        from importlib.metadata import version
        if version("llama-cpp-python") != "0.3.16":
            raise ValueError("Expected llama-cpp-python 0.3.16")
        self.api = api
        self.capacity = int(config.get("batchSlots", 2))
        self.incremental = config.get("incrementalKv", False)
        if self.incremental and (self.capacity != 1 or not config.get("saveKv") or config.get("mmproj")):
            raise ValueError("Incremental KV requires one active text generation with saveKv enabled")
        self.context = config["context"]
        self.limit = config["maxTokens"]
        self.mode = config.get("samplingMode", "greedy")
        if self.capacity < 1 or self.capacity > 512 or self.mode not in ("greedy", "probability"):
            raise ValueError("Invalid batchSlots or samplingMode")
        if file_digest(config["gguf"]) != config["modelSha256"]:
            raise ValueError("Unexpected Qwen weights")
        self.format = digest(encode([config["modelSha256"], file_digest(api.llama_cpp._lib._name),
                                     platform.machine(), self.context, config["gpuLayers"]]).encode())
        self.active = {}
        self.resident = {}
        self.resources = ExitStack()
        try:
            self.batch_audit = None
            if config.get("batchAuditFile"):
                self.batch_audit = self.resources.enter_context(open(config["batchAuditFile"], "a", encoding="utf8", buffering=1))
            api.llama_backend_init()
            mp = api.llama_model_default_params()
            mp.n_gpu_layers = config["gpuLayers"]
            self.model = native.LlamaModel(path_model=config["gguf"], params=mp, verbose=False)
            self.resources.callback(self.model.close)
            cp = api.llama_context_default_params()
            cp.n_seq_max = self.capacity + int(self.incremental)
            cp.n_ctx = self.context * self.capacity
            cp.kv_unified = True
            cp.n_threads = cp.n_threads_batch = config.get("cpuThreads", 4)
            self.width = min(512, cp.n_ctx)
            cp.n_batch = self.width
            cp.n_ubatch = min(self.width, config.get("prefillMicroBatch", self.width))
            self.ctx = native.LlamaContext(model=self.model, params=cp, verbose=False)
            self.resources.callback(self.ctx.close)
            self.batch = native.LlamaBatch(n_tokens=self.width, embd=0, n_seq_max=1, verbose=False)
            self.resources.callback(self.batch.close)
        except BaseException:
            self.resources.close()
            raise

    def _prompt(self, request):
        return prompt_tokens(self.model.tokenize, request)

    def _reuse_limit(self, prompt):
        return len(prompt)-1

    def _completed(self, result):
        pass

    def _audit(self, event, **fields):
        print(encode(dict(event=event, pid=os.getpid(), thread=threading.get_native_id(),
                          monotonicNs=time.monotonic_ns(), **fields)), file=self.batch_audit)

    def start(self, raw, progress, cache, cache_meta):
        request = json.loads(raw)
        key = request.get("decodeKey", request.get("streamKey", request["requestId"]))
        if key in self.active:
            raise ValueError("An active generation already owns this decode key")
        prompt = self._prompt(request)
        tokens = json.loads(progress)
        if len(prompt) + self.limit > self.context:
            return "Input and generation budget exceed context"
        used = {s.slot for s in self.active.values()}
        slot = next(i for i in range(self.capacity) if i not in used)
        ids = prompt + tokens
        pos = 0
        imported = False
        donor = slot
        if not tokens and cache is None and cache_meta is None:
            for i, resident in self.resident.items():
                n = self.api.Llama.longest_token_prefix(resident, prompt[:self._reuse_limit(prompt)])
                if n > pos:
                    pos, donor = n, i
        self.ctx.kv_cache_seq_rm(slot, pos if donor == slot else 0, -1)
        if pos and donor != slot:
            self.ctx.kv_cache_seq_cp(donor, slot, 0, pos)
        if cache and cache_meta:
            try:
                meta = json.loads(cache_meta)
            except (ValueError, TypeError):
                meta = None
            n = cached_length(meta, self.format, ids, len(prompt), len(tokens))
            if isinstance(meta, dict) and "stageId" in meta and meta["stageId"] != request.get("phaseRequestId", request["requestId"]):
                raise ValueError("KV checkpoint belongs to a different generation stage")
            if isinstance(meta, dict) and "parts" in meta:
                if not self.incremental or not n or meta.get("stageId") != request.get("phaseRequestId", request["requestId"]):
                    raise ValueError("Incremental KV checkpoint has an incompatible session or token prefix")
                self._restore_parts(slot, json.loads(cache), meta, n, len(prompt))
                pos = n
                imported = True
            elif n:
                with ExitStack() as stack:
                    if isinstance(cache, str):
                        source = stack.enter_context(open(cache, "rb"))
                        data = stack.enter_context(mmap.mmap(source.fileno(), 0, access=mmap.ACCESS_COPY))
                        buf = (ctypes.c_uint8 * len(data)).from_buffer(data)
                    else:
                        data = cache
                        buf = (ctypes.c_uint8 * len(data)).from_buffer_copy(data)
                    try:
                        if digest(data) == meta.get("sha256"):
                            if self.api.llama_state_seq_set_data(self.ctx.ctx, buf, len(data), slot) == len(data):
                                pos = n
                                imported = True
                            else:
                                self.ctx.kv_cache_seq_rm(slot, 0, -1)
                    finally:
                        del buf
        sampler = (self.api.llama_sampler_init_greedy() if self.mode == "greedy"
                   else self.api.llama_sampler_init_dist(self.api.LLAMA_DEFAULT_SEED))
        phase_id = request.get("phaseRequestId", "")
        if phase_id:
            from report_grammar import grammar_for
            grammar = self.api.llama_sampler_init_grammar(self.model.vocab,
                      grammar_for(request["phase"], request["snapshot"]).encode(), b"root")
            if not grammar:
                self.api.llama_sampler_free(sampler)
                raise RuntimeError("Unable to initialize report grammar")
            chain = self.api.llama_sampler_chain_init(self.api.llama_sampler_chain_default_params())
            self.api.llama_sampler_chain_add(chain, grammar)
            self.api.llama_sampler_chain_add(chain, sampler)
            sampler = chain
            for token in tokens:
                self.api.llama_sampler_accept(chain, token)
            if tokens:
                print(f"agent_restore phase={request['phase']} id={phase_id} tokens={len(tokens)} imported_position={pos}", flush=True)
        self.active[key] = Sequence(slot, ids, len(prompt), pos, sampler, phase_id)
        self.resident[slot] = ids[:pos]
        if self.batch_audit is not None:
            self._audit("start", key=key, stage=phase_id, slot=slot, promptLength=len(prompt),
                        selected=tokens, kvImported=imported, position=pos,
                        sha256=meta.get("sha256") if imported else None)
        return ""

    def _decode(self, rows):
        b = self.batch.batch
        b.n_tokens = len(rows)
        for i, (seq, pos, logits) in enumerate(rows):
            b.token[i] = seq.ids[pos]
            b.pos[i] = pos
            b.n_seq_id[i] = 1
            b.seq_id[i][0] = seq.slot
            b.logits[i] = logits
        self.ctx.decode(self.batch)
        if self.batch_audit is not None:
            # Inspect the actual llama_batch after the native call, including the first
            # token submitted after restoration; large prefill calls need only endpoints.
            take = range(b.n_tokens) if all(row[2] for row in rows) else sorted({0, b.n_tokens - 1})
            self._audit("decode", count=b.n_tokens, generation=all(row[2] for row in rows),
                        rows=[dict(slot=int(b.seq_id[i][0]), position=int(b.pos[i]), token=int(b.token[i]),
                                   stage=rows[i][0].phase_id) for i in take])

    def _prefill(self, seq):
        while seq.pos < len(seq.ids) - 1:
            end = min(seq.pos + self.width, len(seq.ids) - 1)
            self._decode([(seq, i, False) for i in range(seq.pos, end)])
            seq.pos = end

    def step(self, count):
        results = {key: dict(tokens=[], done=False, phaseRequestId=seq.phase_id)
                   for key,seq in self.active.items()}
        for _ in range(count):
            if not self.active:
                break
            for seq in self.active.values():
                self._prefill(seq)
            members = list(self.active.items())
            self._decode([(seq, seq.pos, True) for _, seq in members])
            for row, (key, seq) in enumerate(members):
                token = int(self.api.llama_sampler_sample(seq.sampler, self.ctx.ctx, row))
                self.resident[seq.slot].extend(seq.ids[len(self.resident[seq.slot]):])
                seq.pos += 1
                eos = self.api.llama_vocab_is_eog(self.model.vocab, token)
                result = results[key]
                if not eos:
                    seq.ids.append(token)
                    result["tokens"].append(token)
                if eos or len(seq.ids) - seq.prompt_len >= self.limit:
                    if seq.phase_id:
                        result.update(content=self.model.detokenize(seq.ids[seq.prompt_len:]).decode("utf-8", errors="replace"),
                                      phaseRequestId=seq.phase_id)
                    else:
                        result.update(report_fields(self.model.detokenize, seq.ids[seq.prompt_len:]))
                    self._completed(result)
                    result["done"] = True
                    self.api.llama_sampler_free(seq.sampler)
                    del self.active[key]
        return encode(results)

    def export(self, key, confirmed):
        seq = self.active[key]
        if json.loads(confirmed) != seq.ids[seq.prompt_len:] or seq.pos != len(seq.ids)-1:
            raise RuntimeError("Checkpoint progress mismatch")
        self.api.llama_synchronize(self.ctx.ctx)
        size = self.api.llama_state_seq_get_size(self.ctx.ctx, seq.slot)
        buf = (ctypes.c_uint8 * size)()
        if not size or self.api.llama_state_seq_get_data(self.ctx.ctx, buf, size, seq.slot) != size:
            raise RuntimeError("Incomplete sequence export")
        return bytes(buf)

    def export_file(self, key, confirmed, path):
        seq = self.active[key]
        if json.loads(confirmed) != seq.ids[seq.prompt_len:] or seq.pos != len(seq.ids)-1:
            raise RuntimeError("Checkpoint progress mismatch")
        self.api.llama_synchronize(self.ctx.ctx)
        return self._write_slot(seq.slot, path)

    def _write_slot(self, slot, path):
        size = self.api.llama_state_seq_get_size(self.ctx.ctx, slot)
        if not size:
            raise RuntimeError("Empty sequence export")
        with open(path, "w+b") as f:
            f.truncate(size)
            with mmap.mmap(f.fileno(), size) as data:
                buf = (ctypes.c_uint8 * size).from_buffer(data)
                try:
                    if self.api.llama_state_seq_get_data(self.ctx.ctx, buf, size, slot) != size:
                        raise RuntimeError("Incomplete sequence export")
                    return digest(data)
                finally:
                    del buf

    def export_interval(self, key, confirmed, path, parent_json):
        seq = self.active[key]
        selected = json.loads(confirmed)
        if not self.incremental or selected != seq.ids[seq.prompt_len:] or seq.pos != len(seq.ids)-1:
            raise ValueError("Invalid incremental KV boundary")
        parent = json.loads(parent_json) if parent_json else None
        start = cached_length(parent, self.format, seq.ids, seq.prompt_len, len(selected))
        self.api.llama_synchronize(self.ctx.ctx)
        # This decoder only appends positions; a new stage gets a fresh checkpoint chain.
        if start == seq.pos:
            return encode(dict(reused=True))
        if not 0 < start < seq.pos:
            start = 0
        scratch = self.capacity
        if start:
            self.ctx.kv_cache_seq_rm(scratch, -1, -1)
            try:
                self.ctx.kv_cache_seq_cp(seq.slot, scratch, start, seq.pos)
                sha = self._write_slot(scratch, path)
            finally:
                self.ctx.kv_cache_seq_rm(scratch, -1, -1)
        else:
            sha = self._write_slot(seq.slot, path)
        with open(path, "rb") as stream:
            check_kv_positions(stream, start, seq.pos)
        meta = json.loads(self.metadata(key, sha))
        meta.update(start=start, end=seq.pos, promptLength=seq.prompt_len)
        return encode(meta)

    def _restore_parts(self, slot, files, meta, end, prompt_length):
        parts = meta["parts"]
        if not parts or len(parts) != len(files) or meta["promptLength"] != prompt_length:
            raise ValueError("Incomplete incremental KV manifest")
        cursor = 0
        scratch = self.capacity
        for part, path in zip(parts, files):
            after = part["end"]
            if part["start"] != cursor or not cursor < after <= end or (not cursor and after < prompt_length):
                raise ValueError("Gap, overlap or invalid base in incremental KV manifest")
            target = scratch if cursor else slot
            self.ctx.kv_cache_seq_rm(target, -1, -1)
            try:
                with open(path, "rb") as source, mmap.mmap(source.fileno(), 0, access=mmap.ACCESS_COPY) as data:
                    if digest(data) != part["sha256"]:
                        raise ValueError("Incremental KV object digest mismatch")
                    check_kv_positions(data, cursor, after)
                    buf = (ctypes.c_uint8 * len(data)).from_buffer(data)
                    try:
                        if self.api.llama_state_seq_set_data(self.ctx.ctx, buf, len(data), target) != len(data):
                            raise RuntimeError("Native KV import did not consume the entire object")
                    finally:
                        del buf
                if cursor:
                    self.ctx.kv_cache_seq_cp(scratch, slot, cursor, after)
                print(f"qwen_kv_import_range start={cursor} end={after} sha256={part['sha256']}", flush=True)
            finally:
                if cursor:
                    self.ctx.kv_cache_seq_rm(scratch, -1, -1)
            cursor = after
        if cursor != end:
            raise ValueError("Incremental KV manifest ends at the wrong position")

    def metadata(self, key, sha):
        seq = self.active[key]
        meta = dict(schema=2, format=self.format, kvCoveredOutputTokens=seq.pos-seq.prompt_len,
                    prefix=digest(encode(seq.ids[:seq.pos]).encode()), sha256=sha)
        if seq.phase_id:
            meta["stageId"] = seq.phase_id
        if self.batch_audit is not None:
            self._audit("snapshot", key=key, stage=seq.phase_id, slot=seq.slot, position=seq.pos,
                        promptLength=seq.prompt_len, selected=seq.ids[seq.prompt_len:], sha256=sha)
        return encode(meta)

    def close(self):
        for seq in self.active.values():
            self.api.llama_sampler_free(seq.sampler)
        self.active.clear()
        self.resources.close()


def create(kind, config, pid):
    if os.getpid() != pid:
        raise RuntimeError("Inference must execute in the TaskManager process")
    options = json.loads(config)
    if kind == "fastslow-camera":
        from fastslow_camera import CameraDetector
        return CameraDetector(options)
    if kind == "fusion-detect":
        from fusion_runtime import ReplayDetector
        return ReplayDetector(options)
    if kind != "qwen":
        return Detector(kind, options)
    backend = options.get("inferenceBackend", "llama.cpp")
    if backend == "vllm":
        from marine_vllm_model import verify_model
        verify_model(options)
        from marine_vllm import VllmDecoder
        return VllmDecoder(options)
    if backend != "llama.cpp":
        raise ValueError(f"Unknown Qwen inferenceBackend: {backend!r}")
    if options.get("mmproj"):
        from photo_decoder import PhotoDecoder
        return PhotoDecoder(options)
    return BatchDecoder(options)
