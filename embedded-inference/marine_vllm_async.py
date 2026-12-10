"""Freeze full-attention pages on the vLLM owner thread and spill on a CUDA copy stream."""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
import hashlib
import json
import math
import os
from pathlib import Path
from queue import Empty, SimpleQueue
import shutil
import struct
import threading
import time

import torch
import marine_vllm_kv as kv


def _publish(path, value):
    temp = path.with_suffix(".part")
    with temp.open("x", encoding="utf8") as output:
        json.dump(value, output, separators=(",", ":"))
    temp.replace(path)


def _ceil(n, size):
    return (n + size - 1) // size


def _write_all(file, data):
    remaining = memoryview(data)
    while remaining:
        written = file.write(remaining)
        if not written:
            raise OSError("Short write while saving KV bytes")
        remaining = remaining[written:]


def _write_span(target, offset, data):
    if isinstance(target, bytearray):
        target[offset:offset+len(data)] = data
    else:
        target.seek(offset)
        _write_all(target, data)


def _finish_member(member, target, *, deliver_memory=False):
    started = time.monotonic_ns()
    if isinstance(target, bytearray):
        sha = hashlib.sha256(memoryview(target)[:-32])
        tail = sha.digest()
        target[-32:] = tail
        sha.update(tail)
        hash_ns = time.monotonic_ns()-started
        if deliver_memory:
            return dict(key=member.key,stageId=member.stage,file=None,bytes=member.size,
                        sha256=sha.hexdigest(),metadata=member.metadata,sha256Ns=hash_ns,
                        readbackBytes=0,payload=target)
        with member.path.open("xb", buffering=0) as output:
            _write_all(output, target)
        readback = 0
    else:
        target.seek(0)
        sha = hashlib.sha256()
        left = member.size-32
        while left:
            data = target.read(min(left,1 << 20))
            if not data:
                raise OSError("Truncated asynchronous KV file")
            sha.update(data)
            left -= len(data)
        tail = sha.digest()
        sha.update(tail)
        hash_ns = time.monotonic_ns()-started
        _write_all(target,tail)
        target.close()
        readback = member.size-32
    return dict(key=member.key,stageId=member.stage,file=member.path.name,bytes=member.size,
                sha256=sha.hexdigest(),metadata=member.metadata,sha256Ns=hash_ns,readbackBytes=readback)


@dataclass
class Member:
    key: str
    stage: str
    metadata: dict
    path: Path | None
    header: bytes
    start: int
    end: int
    layer_offsets: list
    size: int
    evidence: dict


@dataclass(frozen=True)
class Use:
    member: int
    page_start: int  # absolute logical position of the physical page's first row
    first: int       # half-open offsets within the page
    stop: int


def _intervals(uses):
    """Sorted union of requested rows. Never gather the gaps in a shared page."""
    merged = []
    for first, stop in sorted((u.first, u.stop) for u in uses):
        if merged and first <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], stop))
        else:
            merged.append((first, stop))
    return merged


@dataclass
class Cut:
    checkpoint: int
    directory: Path
    members: list = field(default_factory=list)
    keep_in_memory: bool = False
    memory_members: set = field(default_factory=set)
    # Maps physical blocks to each file and logical offset that needs the block.
    full: dict = field(default_factory=lambda: defaultdict(list))
    tails: dict = field(default_factory=lambda: defaultdict(list))
    tail_copies: dict = field(default_factory=dict)
    leases: dict = field(default_factory=dict)  # owner thread only
    tail_bytes: int = 0
    disk_bytes: int = 0
    start_ns: int = field(default_factory=time.monotonic_ns)
    frozen_ns: int = 0
    queued_ns: int = 0
    free_blocks: int = 0
    ready: object = None
    future: object = None
    abort: object = field(default_factory=threading.Event)

    def check(self):
        if self.abort.is_set() or (not self.keep_in_memory and (self.directory / "cancelled").exists()):
            raise RuntimeError("KV snapshot cancelled")


class AsyncKV:
    """Overlapping cuts share the copier, its device buffers and two pinned host slabs."""

    def __init__(self, engine, config):
        from importlib.metadata import version

        if version("vllm") != "0.18.0":
            raise ValueError("Async KV requires vLLM 0.18.0")
        self.owner = threading.get_ident()
        self.scheduler, self.worker = kv._connectors(engine)
        self.cache = self.scheduler.kv_cache_manager
        self.pool = self.cache.block_pool
        self.layers = sorted(self.worker.layers.items())
        first = self.layers[0][1]
        if not first.is_cuda:
            raise ValueError("Async KV needs a single CUDA device")
        self.device = first.device
        self.page = self.worker.page_size
        self.layout = kv._layout(dict(self.layers))
        self.row_bytes = [math.prod(t.shape[2:]) * t.element_size() for _, t in self.layers]
        self.row_total = sum(self.row_bytes)
        self.capacity = first.shape[0] - 1  # v0.18 reserves one null block
        slab_bytes = int(config.get("kvSnapshotHostBufferBytes", 96 << 20))
        independent = config.get("recoveryMode") == "independent_kv"
        arena = False
        if independent:
            from marine_vllm_progress import progress_limit,progress_storage
            arena = progress_storage(config) == "arena"
        self.double_buffer = config.get("kvSnapshotDoubleBuffer", arena)
        if not isinstance(self.double_buffer, bool):
            raise ValueError("kvSnapshotDoubleBuffer must be a JSON boolean")
        device_buffers = 1 + int(self.double_buffer)
        staging_limit = int(config.get("kvSnapshotDeviceStagingBytes", device_buffers * slab_bytes))
        block_bytes = self.page * self.row_total
        default_blocks = min(96, slab_bytes // block_bytes, staging_limit // (device_buffers * block_bytes))
        self.nblocks = int(config.get("kvSnapshotCopyBatchBlocks", default_blocks))
        self.tail_limit = int(config.get("kvSnapshotTailBytes", 128 << 20))
        self.disk_limit = int(config.get("kvSnapshotDiskBytes", 16 << 30))
        self.pin_limit = int(config.get("kvSnapshotMaxPinnedBlocks", self.capacity))
        self.copy_limit = int(config.get("maxConcurrentCheckpoints", 2))
        self.memory_segment_limit = 0
        self.memory_cut_budget = 0
        if independent:
            self.copy_limit = progress_limit(config,"qwenProgressMaxInflightBatches",4)
            if arena:
                self.memory_cut_budget = progress_limit(config,"qwenProgressMemoryBudgetBytes",512 << 20)
            if config.get("qwenProgressFastPersist",True):
                self.memory_segment_limit = 8 << 20
        staging_bytes = self.nblocks * block_bytes
        device_bytes = staging_bytes * device_buffers
        if min(self.nblocks, self.pin_limit, self.tail_limit, self.disk_limit, slab_bytes, self.copy_limit) <= 0:
            raise ValueError("Invalid async KV resource limits")
        if staging_bytes > slab_bytes or device_bytes > staging_limit:
            raise ValueError(f"KV copy requires {device_bytes} total device bytes and {staging_bytes} bytes per pinned host slab")
        self.cuts = {}
        self.refs = Counter()
        self.returns = SimpleQueue()
        self.closed = False
        self.min_free = self.pool.get_num_free_blocks()
        self.audit_dir = Path(config["auditDirectory"]) if config.get("kvSnapshotTimingAudit") else None
        with torch.cuda.device(self.device):
            self.stream = torch.cuda.Stream(device=self.device)
            self.scratch = torch.empty(staging_bytes, device=self.device, dtype=torch.uint8)
            self.second_scratch = torch.empty_like(self.scratch) if self.double_buffer else None
            self.d2h_stream = torch.cuda.Stream(device=self.device) if self.double_buffer else self.stream
            self.host = [torch.empty(slab_bytes, dtype=torch.uint8, pin_memory=True) for _ in range(2)]
        self.copier = ThreadPoolExecutor(1, thread_name_prefix="kv-d2h")
        self.writer = ThreadPoolExecutor(1, thread_name_prefix="kv-file")
        print(f"qwen_async_kv_copy_config double_buffer={str(self.double_buffer).lower()} "
              f"device_buffers={device_buffers} device_bytes={device_bytes} "
              f"host_buffers={len(self.host)} host_bytes={len(self.host)*slab_bytes} "
              f"pack_stream={self.stream.cuda_stream} d2h_stream={self.d2h_stream.cuda_stream} "
              f"blocks_per_batch={self.nblocks}", flush=True)

    def _owned(self):
        if self.owner != threading.get_ident():
            raise RuntimeError("Only the vLLM owner may change block references")

    def poll(self):
        self._owned()
        while True:
            try:
                cut, ids = self.returns.get_nowait()
            except Empty:
                break
            self._release(cut, ids)
        self.min_free = min(self.min_free, self.pool.get_num_free_blocks())
        for cid, cut in list(self.cuts.items()):
            if cut.future.done() and not cut.leases:
                # Uploads may still own completed files. Count them against the disk quota.
                cut.tail_bytes = 0
                if not any(m.path and m.path.exists() for m in cut.members):
                    del self.cuts[cid]

    def _release(self, cut, ids):
        blocks = []
        for i in ids:
            block = cut.leases.pop(i, None)
            if block is not None:
                blocks.append(block)
                self.refs[i] -= 1
                if self.refs[i] == 0:
                    del self.refs[i]
        if blocks:
            self.pool.free_blocks(reversed(blocks))

    def can_admit(self, prompt_tokens, max_output, selected, active):
        """Reserve prompt + output capacity, including future growth of every admitted request."""
        from marine_vllm import can_reserve_pages
        self.poll()
        return can_reserve_pages(self.cache, self.pool.get_num_free_blocks(), self.capacity, self.page,
                                 prompt_tokens, max_output, selected, active, pinned=bool(self.refs))

    def _member_header(self, start, end, token_digest):
        info = dict(start=start,end=end,model=self.worker.identity,vllm="0.18.0",
                    tokenSha256=token_digest,layers=self.layout)
        raw = json.dumps(info,separators=(",", ":")).encode()
        return kv.MAGIC + struct.pack("<I",len(raw)) + raw

    def snapshot_bytes(self, items):
        return sum(len(self._member_header(item["start"],item["end"],"0"*64))+32
                   +(item["end"]-item["start"])*self.row_total for item in items)

    def _describe(self, cut, items):
        pins = {}
        for ix, item in enumerate(items):
            request = self.scheduler.requests[item["internal"]]
            start, end, ids = item.get("start", 0), item["end"], item["ids"]
            metadata = item["metadata"]
            covered = metadata["kvCoveredOutputTokens"]
            prompt = metadata.get("promptLength", end - covered)
            phase = metadata.get("phase", "decode")
            live_end = request.num_computed_tokens
            if phase == "prefill":
                # Leave one input for logits if vLLM completed the entire prompt
                # without publishing its first output. Preserve the original ids.
                if len(ids) != prompt or covered != 0 or live_end > prompt:
                    raise ValueError("Invalid prompt-only KV boundary")
                live_end = min(live_end, prompt - 1)
            elif phase == "decode" and metadata.get("prefillBaseline") is True:
                if start != 0 or end != prompt or covered != 0 or len(ids) != prompt+1 or live_end < end:
                    raise ValueError("Invalid completed-prefill KV baseline")
                # An already decoding request may have advanced while a baseline
                # waited for room. Its prompt positions are still immutable.
                live_end = end
            elif phase != "decode":
                raise ValueError("Unknown frozen KV phase")
            if (not 0 <= start <= end or not 0 < end == live_end or end >= len(ids)
                    or metadata.get("kvEnd", end) != end):
                raise ValueError("Async freeze differs from the live computed boundary")
            evidence = {}
            if self.audit_dir:
                evidence = dict(phase=phase, prompt=prompt, start=start, end=end, selectedIds=list(ids[prompt:]),
                                fileTokenSha256=kv._digest_ids(ids, end), rows=end-start)
            if start == end:
                cut.members.append(Member(item["key"], item["stage"], item["metadata"], None, b"",
                                          start, end, [], 0, evidence))
                continue
            groups = self.cache.get_blocks(item["internal"]).blocks
            if len(groups) != 1 or len(groups[0]) < _ceil(end, self.page):
                raise ValueError("Incompatible live vLLM block table")
            first_page = start // self.page
            table = groups[0][first_page:_ceil(end, self.page)]
            if any(b.is_null or b.ref_cnt < 1 for b in table) or len({b.block_id for b in table}) != len(table):
                raise ValueError("Invalid physical block in full-attention request")
            header = self._member_header(start,end,kv._digest_ids(ids,end))
            cursor = len(header)
            layer_offsets = []
            for width in self.row_bytes:
                layer_offsets.append(cursor)
                cursor += width * (end - start)
            member = Member(item["key"], item["stage"], item["metadata"], cut.directory / f"{ix}.kv",
                            header, start, end, layer_offsets, cursor + 32, evidence)
            cut.members.append(member)
            for logical, block in enumerate(table, start=first_page):
                page_start = logical * self.page
                use = Use(ix, page_start, max(start - page_start, 0), min(end - page_start, self.page))
                if use.stop == self.page:
                    cut.full[block.block_id].append(use)
                    pins[block.block_id] = block
                else:
                    cut.tails[block.block_id].append(use)
        if len({m.key for m in cut.members}) != len(items) or len({m.stage for m in cut.members}) != len(items):
            raise ValueError("Duplicate member identity in KV batch")
        # If the scheduler exposed a page as mutable for any sequence, freeze the requested
        # union on the producing stream even when the same page is sealed for another.
        for block in cut.tails.keys() & cut.full.keys():
            cut.tails[block].extend(cut.full.pop(block))
            del pins[block]
        cut.tail_bytes = self.row_total * sum(stop-first for uses in cut.tails.values()
                                              for first, stop in _intervals(uses))
        if len(self.refs.keys() | pins.keys()) > self.pin_limit:
            raise RuntimeError("Async full-page pin budget exhausted")
        if cut.tail_bytes + sum(c.tail_bytes for c in self.cuts.values()) > self.tail_limit:
            raise RuntimeError("Async partial-page copy budget exhausted")
        # Prefer small increments when the whole cut does not fit. Large spilled
        # members are streamed into the arena by the WAL writer.
        memory_left = self.memory_cut_budget if cut.keep_in_memory else 0
        for index, member in sorted(enumerate(cut.members),key=lambda pair:pair[1].size):
            if member.path is None:
                continue
            if cut.keep_in_memory and member.size <= memory_left:
                cut.memory_members.add(index)
                memory_left -= member.size
            else:
                cut.disk_bytes += member.size
        reserved = sum(c.disk_bytes for c in self.cuts.values())
        pending_allocation = 0
        for other in self.cuts.values():
            if other.future.done():
                continue
            for index,m in enumerate(other.members):
                if m.path is None or index in other.memory_members:
                    continue
                try:
                    allocated = m.path.stat().st_blocks * 512
                except FileNotFoundError:
                    allocated = 0
                pending_allocation += max(0, m.size - allocated)
        if cut.disk_bytes and (reserved + cut.disk_bytes > self.disk_limit or
                pending_allocation + cut.disk_bytes > shutil.disk_usage(cut.directory.parent if cut.keep_in_memory else cut.directory).free):
            raise RuntimeError("Async KV disk staging budget exhausted")
        return pins

    def freeze(self, checkpoint, directory, items, *, keep_in_memory=False):
        self.poll()
        root = Path(directory)
        cut = Cut(int(checkpoint), root, keep_in_memory=keep_in_memory)
        if ((not keep_in_memory and not root.is_dir()) or cut.checkpoint in self.cuts or self.closed):
            raise RuntimeError("Invalid, duplicate or closed async checkpoint")
        try:
            cut.check()
            if sum(not c.future.done() for c in self.cuts.values()) >= self.copy_limit:
                raise RuntimeError("Async checkpoint copy queue is full")
            pins = self._describe(cut, items)
            for physical, block in pins.items():
                before = block.ref_cnt
                try:
                    self.pool.touch((block,))
                finally:
                    # A pool metrics hook can raise after the reference was acquired.
                    if block.ref_cnt == before + 1:
                        cut.leases[physical] = block
                        self.refs[physical] += 1
            # The pinned deployment uses a UniProc eager GPUModelRunner on this thread's
            # current CUDA stream. All the tail D2D copies precede the next engine step.
            with torch.cuda.device(self.device), torch.inference_mode():
                producer = torch.cuda.current_stream(self.device)
                for block, uses in cut.tails.items():
                    for first, stop in _intervals(uses):
                        cut.tail_copies[block, first, stop] = [
                            tensor[block, first:stop].clone(memory_format=torch.contiguous_format)
                            for _, tensor in self.layers]
                cut.ready = torch.cuda.Event(enable_timing=True)
                cut.ready.record(producer)
            cut.free_blocks = self.pool.get_num_free_blocks()
            cut.frozen_ns = time.monotonic_ns()
            cut.queued_ns = cut.frozen_ns
            cut.future = self.copier.submit(self._copy_job, cut)
            self.cuts[cut.checkpoint] = cut
            return cut.future
        except Exception as error:
            # No copy thread owns these pages yet. Complete any partial tail reads.
            if cut.leases or cut.tail_copies:
                torch.cuda.current_stream(self.device).synchronize()
            self._release(cut, tuple(cut.leases))
            if not keep_in_memory:
                _publish(root / "error.json", dict(checkpoint=checkpoint, error=str(error)))
            raise

    def _pack_batch(self, cut, ids, tails, scratch):
        """Gather exactly the requested rows from every layer into the selected scratch."""
        chunks = cut.tails if tails else cut.full
        windows = [(block, first, stop) for block in ids for first, stop in _intervals(chunks[block])]
        rows = sum(stop - first for _, first, stop in windows)
        starts, cursor = [], 0
        whole = not tails and rows == len(ids) * self.page
        index = torch.tensor(ids, device=self.device, dtype=torch.long) if whole else None
        for layer, (_, tensor) in enumerate(self.layers):
            width = self.row_bytes[layer]
            starts.append(cursor)
            packed = scratch.narrow(0, cursor, rows * width).view(tensor.dtype)
            if whole:
                dst = packed.view(len(ids), self.page, *tensor.shape[2:])
                torch.index_select(tensor, 0, index, out=dst)
            else:
                dst = packed.view(rows, *tensor.shape[2:])
                begin = 0
                for block, first, stop in windows:
                    source = cut.tail_copies[block, first, stop][layer] if tails else tensor[block, first:stop]
                    dst[begin:begin + stop - first].copy_(source)
                    begin += stop - first
            cursor += rows * width
        return cursor, starts, windows

    def _observe_dma(self, cut, ids, tails, batch, start, done, pack_start, packed):
        done.synchronize()
        if not tails:
            self.returns.put((cut, ids))
        batch.update(d2hCompleteNs=time.monotonic_ns(), startAfterFreezeMs=cut.ready.elapsed_time(start),
                     endAfterFreezeMs=cut.ready.elapsed_time(done))
        if pack_start is not None:
            batch.update(packStartAfterFreezeMs=cut.ready.elapsed_time(pack_start),
                         packEndAfterFreezeMs=cut.ready.elapsed_time(packed))

    def _write_after_dma(self, cut, ids, tails, batch, start, done, pack_start, packed, files, slab, offsets, windows):
        with torch.cuda.device(self.device):
            self._observe_dma(cut, ids, tails, batch, start, done, pack_start, packed)
        return self._write_batch(cut, files, tails, slab, offsets, windows)

    def _write_batch(self, cut, files, tails, slab, starts, windows):
        uses = cut.tails if tails else cut.full
        view = memoryview(slab.numpy())
        before = time.monotonic_ns()
        for layer, width in enumerate(self.row_bytes):
            # Coalesce adjacent rows for each file in this batch of physical pages.
            spans = defaultdict(list)
            src = starts[layer]
            for physical, first, stop in windows:
                for use in uses[physical]:
                    lo, hi = max(use.first, first), min(use.stop, stop)
                    if lo >= hi:
                        continue
                    member = cut.members[use.member]
                    offset = member.layer_offsets[layer] + (use.page_start + lo - member.start) * width
                    source = src + (lo - first) * width
                    segments = spans[use.member]
                    count = (hi - lo) * width
                    if segments and segments[-1][0] + segments[-1][2] == offset and segments[-1][1] + segments[-1][2] == source:
                        segments[-1][2] += count
                    else:
                        segments.append([offset, source, count])
                src += (stop - first) * width
            for ix, segments in spans.items():
                for offset, src, count in segments:
                    _write_span(files[ix], offset, view[src:src+count])
        return time.monotonic_ns() - before

    def _before_batch(self, checkpoint, batch_number):
        """Test seam for a delayed copy consumer; normal snapshots proceed immediately."""

    def _copy_job(self, cut):
        copy_started = time.monotonic_ns()
        writers = [None, None]
        last_dma = [None, None]
        files, timeline = [], []
        disk_ns = 0
        try:
            with torch.cuda.device(self.device), torch.inference_mode(), torch.cuda.stream(self.stream):
                self.stream.wait_event(cut.ready)
                prepare_started = time.monotonic_ns()
                if cut.keep_in_memory and cut.disk_bytes:
                    cut.directory.mkdir()
                for index,m in enumerate(cut.members):
                    if m.path is None:
                        files.append(None)
                        continue
                    if (index in cut.memory_members or
                            (not cut.keep_in_memory and m.size <= self.memory_segment_limit)):
                        payload = bytearray(m.size)
                        payload[:len(m.header)] = m.header
                        files.append(payload)
                        continue
                    f = m.path.open("x+b", buffering=0)
                    files.append(f)
                    os.posix_fallocate(f.fileno(), 0, m.size)
                    _write_all(f, m.header)
                prepare_disk_ns = time.monotonic_ns() - prepare_started
                for tails, mapping in ((False, cut.full), (True, cut.tails)):
                    keys = list(mapping)
                    for n in range(0, len(keys), self.nblocks):
                        cut.check()
                        batch = len(timeline)
                        self._before_batch(cut.checkpoint, batch)
                        slab_no = batch % len(self.host)
                        if not self.double_buffer and writers[slab_no] is not None:
                            disk_ns += writers[slab_no].result()
                        ids = keys[n:n + self.nblocks]
                        submit_ns = time.monotonic_ns()
                        device_slot = slab_no if self.double_buffer else 0
                        scratch = self.second_scratch if device_slot else self.scratch
                        if self.double_buffer and last_dma[device_slot] is not None:
                            self.stream.wait_event(last_dma[device_slot])
                        pack_start = torch.cuda.Event(enable_timing=True) if self.audit_dir else None
                        if pack_start is not None:
                            pack_start.record(self.stream)
                        size, offsets, windows = self._pack_batch(cut, ids, tails, scratch)
                        packed = None
                        if self.double_buffer or pack_start is not None:
                            packed = torch.cuda.Event(enable_timing=pack_start is not None)
                            packed.record(self.stream)
                        # A writer may still own the previous generation of this *host* slab.
                        # Its device counterpart can already gather once the previous DMA completes.
                        if self.double_buffer and writers[slab_no] is not None:
                            disk_ns += writers[slab_no].result()
                        slab = self.host[slab_no]
                        start = torch.cuda.Event(enable_timing=True)
                        done = torch.cuda.Event(enable_timing=True)
                        with torch.cuda.stream(self.d2h_stream):
                            if self.double_buffer:
                                self.d2h_stream.wait_event(packed)
                            start.record(self.d2h_stream)
                            slab[:size].copy_(scratch[:size], non_blocking=True)
                            done.record(self.d2h_stream)
                        last_dma[device_slot] = done
                        row = dict(submitNs=submit_ns, physicalPages=len(ids), rows=size//self.row_total, bytes=size,
                                   deviceBufferSlot=device_slot, hostBufferSlot=slab_no)
                        if self.audit_dir:
                            row.update(physicalRowIntervals=windows, deviceBufferPtr=scratch.data_ptr(),
                                       hostBufferPtr=slab.data_ptr())
                        timeline.append(row)
                        if self.double_buffer:
                            writers[slab_no] = self.writer.submit(self._write_after_dma, cut, ids, tails, row,
                                                                  start, done, pack_start, packed, files, slab, offsets, windows)
                        else:
                            self._observe_dma(cut, ids, tails, row, start, done, pack_start, packed)
                            writers[slab_no] = self.writer.submit(self._write_batch, cut, files, tails, slab, offsets, windows)
                for future in writers:
                    if future is not None:
                        disk_ns += future.result()
                cut.check()
                finish_start = time.monotonic_ns()
                objects = []
                for index,(m,f) in enumerate(zip(cut.members,files)):
                    if f is None:
                        objects.append(dict(key=m.key, stageId=m.stage, bytes=0, metadata=m.metadata))
                        continue
                    objects.append(_finish_member(m,f,deliver_memory=index in cut.memory_members))
                disk_ns += time.monotonic_ns() - finish_start
                cut.check()
                ready = time.monotonic_ns()
                hash_ns = sum(item.get("sha256Ns",0) for item in objects)
                status = dict(checkpoint=cut.checkpoint, objects=objects, freezeStartedNs=cut.start_ns,
                              freezeCompletedNs=cut.frozen_ns, copyBatches=timeline, writeNs=disk_ns,
                              doubleBuffer=self.double_buffer, deviceBuffers=1+int(self.double_buffer),
                              prepareDiskNs=prepare_disk_ns, freeBlocksAtFreeze=cut.free_blocks,
                              minimumFreeBlocksObserved=self.min_free, copyThread=threading.get_native_id(),
                              d2hBytes=sum(batch["bytes"] for batch in timeline),
                              d2hRows=sum(batch["rows"] for batch in timeline), tailCloneBytes=cut.tail_bytes,
                              fullPhysicalBlocks=len(cut.full), tailPhysicalBlocks=len(cut.tails),
                              logicalFullBlocks=sum(map(len, cut.full.values())), readyNs=ready,
                              copyQueueNs=copy_started-cut.queued_ns, d2hAndWriteNs=ready-copy_started-hash_ns)
                if self.audit_dir:
                    evidence = dict(status, objects=[dict(m.evidence, stageId=v["stageId"], bytes=v["bytes"], sha256=v.get("sha256"),
                                                          covered=v["metadata"]["kvCoveredOutputTokens"],
                                                          prefix=v["metadata"]["prefix"]) for m,v in zip(cut.members,objects)],
                                    pid=os.getpid())
                    _publish(self.audit_dir / f"asynckv-timing-{os.getpid()}-{cut.checkpoint}.json", evidence)
                if not cut.keep_in_memory:
                    _publish(cut.directory / "ready.json", status)
                if self.double_buffer:
                    print(f"qwen_async_kv_copy checkpoint={cut.checkpoint} double_buffer=true device_buffers=2 "
                          f"batches={len(timeline)} second_slot_batches={len(timeline)//2} bytes={status['d2hBytes']}",
                          flush=True)
                return status if cut.keep_in_memory else None
        except Exception as error:
            # Wait for DMA and both outstanding writes before allowing Java to unlink anything.
            self.stream.synchronize()
            if self.double_buffer:
                self.d2h_stream.synchronize()
            for f in writers:
                if f is not None:
                    try:
                        f.result()
                    except Exception:
                        pass
            for f in files:
                if f is not None and not isinstance(f,bytearray):
                    f.close()
            if cut.keep_in_memory:
                raise
            _publish(cut.directory / "error.json", dict(checkpoint=cut.checkpoint, error=repr(error)))
        finally:
            cut.tail_copies.clear()
            self.returns.put((cut, tuple(cut.full)))

    def cancel(self, checkpoint):
        self.poll()
        cut = self.cuts.get(int(checkpoint))
        if cut:
            cut.abort.set()

    def close(self):
        self._owned()
        self.closed = True
        for cut in self.cuts.values():
            cut.abort.set()
        self.copier.shutdown(wait=True)
        self.writer.shutdown(wait=True)
        self.poll()
        if self.refs:
            raise RuntimeError("Leaked asynchronous KV block references")
        self.cuts.clear()
        self.host.clear()
        self.scratch = None
        self.second_scratch = None
