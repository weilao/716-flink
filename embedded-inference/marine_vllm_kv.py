"""Checkpoint exact logical-token ranges from the in-process vLLM 0.18.0 KV pages."""
import hashlib
import io
import json
import math
import struct
from dataclasses import dataclass

import torch
from vllm.distributed.kv_transfer.kv_connector.v1.base import (
    KVConnectorBase_V1, KVConnectorMetadata,
)

MAGIC = b"MVKV\x01"
DTYPES = {"float16": torch.float16, "bfloat16": torch.bfloat16}


class CorruptSnapshot(ValueError):
    """The optional KV payload is damaged. No device pages have been modified."""


def transfer_config(model_identity):
    from vllm.config import KVTransferConfig

    if not isinstance(model_identity, str) or not model_identity:
        raise ValueError("KV checkpoints require a model artifact identity")
    return KVTransferConfig(kv_connector="MarineCheckpointConnector",
                            kv_connector_module_path=__name__, kv_role="kv_both",
                            kv_connector_extra_config={"modelIdentity": model_identity})


def _digest_ids(ids, end):
    return hashlib.sha256(struct.pack(f"<{end}I", *ids[:end])).hexdigest()


def _block_ids(blocks):
    groups = blocks.get_block_ids()
    if len(groups) != 1:
        raise ValueError("Expected exactly one full-attention KV cache group")
    return tuple(groups[0])


def _pages(tensor, backend, page_size):
    # Preserve strides: reshaping an HND-strided destination can write into a copy.
    if backend == "FLASH_ATTN":
        perm = (1, 2, 0, 3, 4)
    elif backend in ("FLASHINFER", "TRITON_ATTN"):
        perm = (0, 2, 1, 3, 4)
    else:
        raise ValueError(f"Unsupported vLLM KV attention backend {backend}")
    if tensor.ndim != 5 or tensor.dtype not in DTYPES.values():
        raise ValueError(f"Unsupported KV tensor {tensor.shape}, {tensor.dtype}")
    pages = tensor.permute(perm)  # [physical block, position, K/V, head, feature]
    if pages.shape[1] != page_size or pages.shape[2] != 2:
        raise ValueError("vLLM KV allocation and attention layout disagree")
    return pages


def _positions(pages, table, start, end):
    size = pages.shape[1]
    if not 0 <= start < end <= len(table) * size:
        raise ValueError("KV token range is outside the request block table")
    needed = table[start // size:(end - 1) // size + 1]
    if min(needed) < 0 or max(needed) >= pages.shape[0] or len(set(needed)) != len(needed):
        raise ValueError("Invalid physical KV block IDs")
    offsets = torch.arange(start, end, device=pages.device, dtype=torch.long)
    physical = torch.tensor(needed, device=pages.device, dtype=torch.long)
    return physical[offsets // size - start // size], offsets % size


def _layout(layers):
    return [(name, str(tensor.dtype).split(".")[-1], list(tensor.shape[2:]))
            for name, tensor in sorted(layers.items())]


def _write_layers(layers, table, start, end, ids, identity):
    if not layers or not 0 <= start < end <= len(ids):
        raise ValueError("Invalid KV snapshot boundary")
    first = next(iter(layers.values()))
    if first.is_cuda:
        torch.cuda.synchronize(first.device)
    blocks, offsets = _positions(first, table, start, end)
    description = {"start": start, "end": end, "model": identity, "vllm": "0.18.0",
                   "tokenSha256": _digest_ids(ids, end), "layers": _layout(layers)}
    header = json.dumps(description, separators=(",", ":")).encode("utf-8")
    buf = io.BytesIO()
    buf.write(MAGIC)
    buf.write(struct.pack("<I", len(header)))
    buf.write(header)
    for name, _, _ in description["layers"]:
        cpu = layers[name][blocks, offsets].detach().contiguous().cpu()
        buf.write(memoryview(cpu.view(torch.uint8).numpy()).cast("B"))
    checksum = hashlib.sha256(buf.getbuffer()).digest()
    buf.write(checksum)
    return buf.getvalue()


@dataclass
class Segment:
    info: dict
    data: memoryview

    @classmethod
    def read(cls, blob):
        view = memoryview(blob)
        prefix = len(MAGIC) + 4
        if len(view) < prefix + 32 or view[:len(MAGIC)] != MAGIC:
            raise CorruptSnapshot("Unknown vLLM KV snapshot format")
        size, = struct.unpack_from("<I", view, len(MAGIC))
        if size > 4 * 1024 * 1024 or prefix + size >= len(view) - 32:
            raise CorruptSnapshot("Truncated KV snapshot")
        if hashlib.sha256(view[:-32]).digest() != view[-32:]:
            raise CorruptSnapshot("KV snapshot checksum mismatch")
        try:
            info = json.loads(bytes(view[prefix:prefix + size]))
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise CorruptSnapshot("Invalid KV snapshot header") from error
        if not isinstance(info, dict) or any(type(info.get(field)) is not int for field in ("start", "end")):
            raise CorruptSnapshot("Invalid KV snapshot positions")
        start, end = info["start"], info["end"]
        if (not 0 <= start < end or not isinstance(info.get("layers"), list) or not info["layers"]
                or not isinstance(info.get("model"), str) or not isinstance(info.get("tokenSha256"), str)):
            raise CorruptSnapshot("Invalid KV snapshot descriptor")
        if info.get("vllm") != "0.18.0":
            raise ValueError("KV snapshot vLLM version mismatch")
        names = set()
        expected = 0
        for layer in info["layers"]:
            if not isinstance(layer, list) or len(layer) != 3:
                raise CorruptSnapshot("Invalid KV layer descriptor")
            name, dtype, shape = layer
            if (not isinstance(name, str) or name in names or not isinstance(dtype, str) or dtype not in DTYPES
                    or not isinstance(shape, list) or len(shape) != 3 or shape[0] != 2
                    or not all(type(n) is int and n > 0 for n in shape)):
                raise CorruptSnapshot("Invalid KV layer descriptor")
            names.add(name)
            expected += 2 * math.prod(shape) * (end - start)
        data = view[prefix + size:-32]
        if expected != len(data):
            raise CorruptSnapshot("KV data length disagrees with the token range")
        return cls(info, data)


def inspect_segment(blob):
    return Segment.read(blob).info


def _read_layers(segment, layers, table, local):
    info = segment.info
    if info["layers"] != [list(row) for row in _layout(layers)]:
        raise ValueError("KV layer names, dimensions or dtypes changed")
    start = max(local, info["start"])
    end = info["end"]
    if start >= end:
        return
    first = next(iter(layers.values()))
    blocks, offsets = _positions(first, table, start, end)
    cursor = 0
    for name, dtype, shape in info["layers"]:
        row_bytes = 2 * math.prod(shape)
        left = cursor + (start - info["start"]) * row_bytes
        cursor += (end - info["start"]) * row_bytes
        # Keep writable backing storage local to one layer. The default,
        # blocking .to(device) completes the host transfer before it goes away.
        raw = bytearray(segment.data[left:cursor])
        cpu = torch.frombuffer(raw, dtype=DTYPES[dtype]).view(end - start, *shape)
        target = layers[name]
        target[blocks, offsets] = cpu.to(target.device)


@dataclass
class RestoreMetadata(KVConnectorMetadata):
    # Only an InprocClient/UniProcExecutor pair uses this metadata. The immutable
    # segments stay in host memory and the scheduler passes references directly.
    transfers: list


class MarineCheckpointConnector(KVConnectorBase_V1):
    def __init__(self, vllm_config, role, kv_cache_config=None):
        super().__init__(vllm_config, role, kv_cache_config)
        cfg = vllm_config.kv_transfer_config
        self.identity = cfg.kv_connector_extra_config["modelIdentity"]
        self.engine_id = cfg.engine_id
        self.page_size = vllm_config.cache_config.block_size
        self.layers = {}
        self.pending = {}
        self.prefix_misses = {}
        self.to_load = []
        self.imported = {}
        self.verified_end = {}

    def register_kv_caches(self, kv_caches):
        from vllm.v1.kv_cache_interface import FullAttentionSpec

        groups = self._kv_cache_config.kv_cache_groups
        if len(groups) != 1 or type(groups[0].kv_cache_spec) is not FullAttentionSpec:
            raise ValueError("Checkpoint connector requires one full-attention cache group")
        contexts = self._vllm_config.compilation_config.static_forward_context
        layers = {name: _pages(t, contexts[name].get_attn_backend().get_name(), self.page_size)
                  for name, t in kv_caches.items()}
        if not layers or set(groups[0].layer_names) != set(layers):
            raise ValueError("Incomplete vLLM attention layer cache registration")
        first = next(iter(layers.values()))
        if any(t.shape[:2] != first.shape[:2] or t.device != first.device for t in layers.values()):
            raise ValueError("Checkpoint connector requires uniform pages on one device")
        self.layers = layers

    def get_num_new_matched_tokens(self, request, num_computed_tokens):
        segments = self.pending.get(request.request_id)
        if segments is None:
            return 0, False
        ids = request.all_token_ids
        start = segments[0].info["start"]
        total = segments[-1].info["end"]
        if total >= len(ids):
            raise ValueError("Resume must supply an uncomputed continuation token")
        for segment in segments:
            if _digest_ids(ids, segment.info["end"]) != segment.info["tokenSha256"]:
                raise ValueError("Checkpoint KV does not match request token IDs")
        if num_computed_tokens < start:
            del self.pending[request.request_id]
            self.prefix_misses[request.request_id] = num_computed_tokens
            return 0, False
        return max(0, total - num_computed_tokens), False

    def update_state_after_alloc(self, request, blocks, num_external_tokens):
        segments = self.pending.pop(request.request_id, None)
        if segments:
            local = segments[-1].info["end"] - num_external_tokens
            self.to_load.append((request.request_id, segments, _block_ids(blocks), local))

    def build_connector_meta(self, scheduler_output):
        transfers, self.to_load = self.to_load, []
        return RestoreMetadata(transfers)

    def start_load_kv(self, forward_context, **kwargs):
        for req, segments, block_ids, local in self._get_connector_metadata().transfers:
            for segment in segments:
                _read_layers(segment, self.layers, block_ids, local)
            first = next(iter(self.layers.values()))
            if first.is_cuda:
                torch.cuda.synchronize(first.device)
            self.imported[req] = segments[-1].info["end"] - local
            self.verified_end[req] = segments[-1].info["end"]

    # Capture runs on the inference thread at the checkpoint barrier, outside
    # the forward pass. Each import completes before the next forward starts.
    def wait_for_layer_load(self, layer_name):
        pass

    def save_kv_layer(self, layer_name, kv_layer, attn_metadata, **kwargs):
        pass

    def wait_for_save(self):
        pass


def _connectors(engine):
    from vllm.distributed.kv_transfer import get_kv_transfer_group

    scheduler = engine.engine_core.engine_core.scheduler
    worker = get_kv_transfer_group()
    if (not isinstance(scheduler.connector, MarineCheckpointConnector) or
            not isinstance(worker, MarineCheckpointConnector) or
            worker.engine_id != scheduler.connector.engine_id or not worker.layers):
        raise RuntimeError("Expected the live in-process vLLM worker for this scheduler")
    return scheduler, worker


def capture(engine, request_id, start, end):
    scheduler, worker = _connectors(engine)
    request = scheduler.requests[request_id]
    if end > request.num_computed_tokens:
        raise ValueError("KV capture exceeds vLLM's completed decode boundary")
    blocks = _block_ids(scheduler.kv_cache_manager.get_blocks(request_id))
    return _write_layers(worker.layers, blocks, start, end, request.all_token_ids, worker.identity)


def stage_restore(engine, request_id, segments, total_tokens, *, start_token=0):
    scheduler, worker = _connectors(engine)
    if request_id in scheduler.connector.pending:
        raise ValueError("Request already has a pending KV restore")
    if type(start_token) is not int or not 0 <= start_token < total_tokens or (start_token and start_token % worker.page_size):
        raise ValueError("Invalid page-aligned KV restore start")
    parsed = [Segment.read(blob) for blob in segments]
    position = start_token
    expected_layers = [list(row) for row in _layout(worker.layers)]
    ids = scheduler.requests[request_id].all_token_ids
    for segment in parsed:
        info = segment.info
        if info["start"] != position or info["end"] > total_tokens:
            raise CorruptSnapshot("Noncontiguous KV chain or segment past checkpoint")
        if info["model"] != worker.identity or info["layers"] != expected_layers:
            raise ValueError("Incompatible KV model or attention layers")
        if info["end"] >= len(ids) or _digest_ids(ids, info["end"]) != info["tokenSha256"]:
            raise ValueError("Checkpoint KV does not match request token IDs")
        position = info["end"]
    if not parsed or position != total_tokens:
        raise CorruptSnapshot("KV chain does not end at the selected checkpoint position")
    # Only publish fully validated immutable segments. In particular a corrupt
    # delta must never expose even its valid base to the scheduler or device.
    scheduler.connector.pending[request_id] = parsed


def restored_tokens(engine, request_id):
    """Number of actual H2D-restored positions (excludes prefix-cache hits)."""
    _, worker = _connectors(engine)
    return worker.imported.get(request_id, 0)


def restored_boundary(engine, request_id):
    """Verified absolute token position after both local hits and actual H2D copies."""
    _, worker = _connectors(engine)
    return worker.verified_end.get(request_id, 0)


def take_prefix_miss(engine, request_id):
    scheduler, _ = _connectors(engine)
    return scheduler.connector.prefix_misses.pop(request_id, None)


def discard(engine, request_id):
    scheduler, worker = _connectors(engine)
    scheduler.connector.pending.pop(request_id, None)
    scheduler.connector.prefix_misses.pop(request_id, None)
    worker.imported.pop(request_id, None)
    worker.verified_end.pop(request_id, None)
