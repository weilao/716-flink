"""Run real MVKV encoding/decoding and CPU tensor copies with synchronous stand-ins for CUDA events."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, nullcontext
import hashlib
import json
import os
from pathlib import Path
from queue import SimpleQueue
import sys
from tempfile import TemporaryDirectory
import threading
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch

import torch

NATIVE = Path(__file__).resolve().parents[1]
WORKSPACE = NATIVE.parents[1]
sys.path[:0] = [str(NATIVE), str(WORKSPACE / "kv-fallback/source"), str(WORKSPACE / "dual-report/native")]
with patch.dict(sys.modules, {"vllm.distributed.kv_transfer.kv_connector.v1.base":
                              NS(KVConnectorBase_V1=object, KVConnectorMetadata=object)}):
    import marine_vllm_kv as kv
    from marine_vllm_async import AsyncKV
from marine_native import digest, encode
from marine_vllm import VllmDecoder


class Event:
    def __init__(self, **_): pass
    def record(self, _): pass
    def synchronize(self): pass
    def elapsed_time(self, _): return 0.0


class AsyncRangeTest(unittest.TestCase):
    def setUp(self):
        stack = self.enterContext(ExitStack())
        self.root = Path(stack.enter_context(TemporaryDirectory(dir=Path(__file__).parent)))
        m = self.manager = AsyncKV.__new__(AsyncKV)
        m.stream = NS(wait_event=lambda event: None, synchronize=lambda: None)
        m.double_buffer, m.second_scratch, m.d2h_stream = False, None, m.stream
        for name, function in dict(device=lambda _: nullcontext(), stream=lambda _: nullcontext(),
                                   current_stream=lambda _: m.stream, Event=Event).items():
            stack.enter_context(patch.object(torch.cuda, name, function))
        if not hasattr(os, "posix_fallocate"):
            stack.enter_context(patch.object(os, "posix_fallocate", lambda fd, start, size: os.ftruncate(fd, size),
                                            create=True))
        if not hasattr(self.root.stat(), "st_blocks"):
            original_stat = Path.stat

            def stat_with_blocks(path, **kwargs):
                result = original_stat(path, **kwargs)
                if path.suffix == ".kv":
                    return NS(st_blocks=(result.st_size + 511) // 512, st_size=result.st_size,
                              st_mode=result.st_mode)
                return result

            stack.enter_context(patch.object(Path, "stat", stat_with_blocks))
        m.device, m.nblocks, m.page, m.copy_limit = "cpu", 2, 16, 2
        m.owner, m.closed = threading.get_ident(), False
        m.tail_limit, m.disk_limit, m.pin_limit = 1 << 20, 1 << 21, 8
        m.memory_cut_budget, m.memory_segment_limit = 1 << 20,0
        m.cuts, m.refs, m.returns, m.min_free = {}, Counter(), SimpleQueue(), 8
        m.pool = NS(get_num_free_blocks=lambda: 8,
                    touch=lambda blocks: [setattr(b, "ref_cnt", b.ref_cnt + 1) for b in blocks],
                    free_blocks=lambda blocks: [setattr(b, "ref_cnt", b.ref_cnt - 1) for b in blocks])
        pages = [NS(block_id=i, ref_cnt=1, is_null=False) for i in (2, 4, 1, 3)]
        self.pages = pages
        m.cache = NS(get_blocks=lambda _: NS(blocks=[pages]))
        m.scheduler = NS(requests={})
        m.layers = [(name, (torch.arange(5*16*2*n).reshape(5, 16, 2, 1, n) + base).half())
                    for name, n, base in (("layer.0", 1, 19), ("layer.1", 3, 100))]
        m.layout = kv._layout(dict(m.layers))
        m.row_bytes = [4, 12]
        m.row_total = 16
        m.worker = NS(identity="unit-cpu")
        m.scratch = torch.empty(512, dtype=torch.uint8)
        m.host = [torch.empty_like(m.scratch) for _ in range(2)]
        m.audit_dir = self.root
        m.copier = ThreadPoolExecutor(1)
        m.writer = ThreadPoolExecutor(1)
        stack.callback(m.close)

    def save(self, cid, ranges, *, prompt_length=None, computed=None, in_memory=False):
        m = self.manager
        loc = self.root / str(cid)
        if not in_memory:
            loc.mkdir()
        items = []
        for key, start, end in ranges:
            m.scheduler.requests[key] = NS(num_computed_tokens=end if computed is None else computed)
            metadata = dict(prefix="test", kvCoveredOutputTokens=0)
            if prompt_length is not None:
                metadata.update(phase="prefill", promptLength=prompt_length, kvEnd=end)
            items.append(dict(key=key, internal=key, stage=key, start=start, end=end,
                              ids=list(range(prompt_length or end+1)), metadata=metadata))
        copy = m.freeze(cid,loc,items,keep_in_memory=in_memory)
        copied = copy.result(timeout=10)
        self.assertFalse((loc / "error.json").exists(),
                         (loc / "error.json").read_text() if (loc / "error.json").exists() else "")
        m.poll()
        self.assertFalse(m.refs)
        self.assertTrue(all(p.ref_cnt == 1 for p in self.pages))
        status = copied if in_memory else json.loads((loc / "ready.json").read_bytes())
        for obj, (_, start, end) in zip(status["objects"], ranges):
            if start == end:
                self.assertEqual(obj["bytes"], 0)
                self.assertFalse("file" in obj or "sha256" in obj)
            else:
                raw = obj["payload"] if "payload" in obj else (loc / obj["file"]).read_bytes()
                expected = kv._write_layers(dict(m.layers), [b.block_id for b in self.pages],
                                            start, end, list(range(end+1)), m.worker.identity)
                self.assertEqual(raw, expected)
                self.assertEqual(hashlib.sha256(raw).hexdigest(), obj["sha256"])
                self.assertEqual(len(kv.Segment.read(raw).data), m.row_total * (end-start))
        return status

    @unittest.skipUnless(hasattr(os,"pread"), "POSIX arena slices")
    def test_in_memory_encoder_shared_arena_exact_ranges_and_isolated_corruption(self):
        ranges = [("a",0,31),("b",0,17)]
        status = self.save(17,ranges,in_memory=True)
        self.assertFalse((self.root/"17").exists())
        objects = status["objects"]
        self.assertTrue(all(obj["readbackBytes"]==0 and obj["file"] is None for obj in objects))
        arena = self.root/"arena.kv"
        arena.write_bytes(b"unrelated"+objects[0]["payload"]+objects[1]["payload"]+b"trailer")
        dec = VllmDecoder.__new__(VllmDecoder)
        dec.kv = kv
        cursor, tests = len(b"unrelated"),[]
        for obj,(_,start,end) in zip(objects,ranges):
            spec = dict(file=str(arena),offset=cursor,bytes=obj["bytes"])
            part = dict(spec,start=start,end=end,sha256=obj["sha256"])
            paths, metadata = json.dumps([spec]),dict(parts=[part])
            self.assertEqual(dec._read_parts(paths,metadata,end),[obj["payload"]])
            tests.append((paths,metadata,end))
            cursor += obj["bytes"]
        with arena.open("r+b") as target:
            target.seek(tests[1][1]["parts"][0]["offset"]+20)
            original = target.read(1)
            target.seek(-1,os.SEEK_CUR)
            target.write(bytes([original[0]^1]))
        self.assertEqual(dec._read_parts(*tests[0]),[objects[0]["payload"]])
        with self.assertRaisesRegex(kv.CorruptSnapshot,"checksum"):
            dec._read_parts(*tests[1])

    def test_partial_prompt_and_last_position_reserved_for_logits(self):
        for cid, (start, end, computed) in enumerate(((0, 16, 16), (16, 30, 30), (30, 32, 33))):
            with self.subTest(end=end):
                ready = self.save(cid, [("v", start, end)], prompt_length=33, computed=computed)
                self.assertEqual(ready["d2hRows"], end - start)
                audit, = self.root.glob(f"asynckv-timing-*-{cid}.json")
                obj, = json.loads(audit.read_bytes())["objects"]
                self.assertEqual((obj["phase"], obj["prompt"], obj["covered"], obj["selectedIds"]),
                                 ("prefill", 33, 0, []))

    def test_ranges_and_full_encoder_compatibility(self):
        for cid, (start, end) in enumerate(((0, 31), (15, 16), (16, 17), (13, 18),
                                            (16, 32), (31, 32), (32, 33), (53, 58), (55, 55))):
            with self.subTest(start=start, end=end):
                result = self.save(cid, [("a", start, end)])
                self.assertEqual(result["d2hRows"], end - start)
                self.assertEqual(result["d2hBytes"], (end-start)*self.manager.row_total)
                self.assertEqual(result["tailCloneBytes"],
                                 max(0, end - max(start, end-end%16))*self.manager.row_total)

    def test_shared_page_intersections_read_once_without_gaps(self):
        # The synthetic table deliberately shares a mutable page with a sealed sequence.
        result = self.save(1, [("a", 4, 7), ("b", 5, 8), ("c", 14, 18), ("d", 18, 18)])
        self.assertEqual(result["d2hRows"], 8)
        self.assertEqual([i for b in result["copyBatches"] for i in b["physicalRowIntervals"]],
                         [[2, 4, 8], [2, 14, 16], [4, 0, 2]])

    def test_mixed_baseline_delta_reuse(self):
        result = self.save(1, [("new", 0, 21), ("existing", 19, 24), ("paused", 14, 14)])
        self.assertEqual(result["d2hRows"], 24)
        self.assertEqual(len(list((self.root / "1").glob("*.kv"))), 2)

    def test_restore_chain_with_full_writer_and_corrupt_optional_payload(self):
        first = self.save(1, [("a", 0, 49)])["objects"][0]
        second = self.save(2, [("a", 49, 54)])["objects"][0]
        paths = [str(self.root / str(cid) / obj["file"]) for cid, obj in enumerate((first, second), 1)]
        meta = dict(asyncKvVersion=2, parts=[dict(start=0, end=49, sha256=first["sha256"]),
                                            dict(start=49, end=54, sha256=second["sha256"])])
        dec = VllmDecoder.__new__(VllmDecoder)
        dec.incremental, dec.kv = False, kv
        blobs = dec._read_parts(json.dumps(paths), meta, 54)
        self.assertEqual(blobs, dec._read_parts(json.dumps(paths), {"parts": meta["parts"]}, 54))
        restored = {name: torch.zeros_like(tensor) for name, tensor in self.manager.layers}
        for blob in blobs:
            kv._read_layers(kv.Segment.read(blob), restored, [0, 1, 2, 3], 0)
        full = kv._write_layers(restored, [0, 1, 2, 3], 0, 54, list(range(55)), "unit-cpu")
        reference = kv._write_layers(dict(self.manager.layers), [p.block_id for p in self.pages],
                                     0, 54, list(range(55)), "unit-cpu")
        self.assertEqual(full, reference)
        Path(paths[1]).write_bytes(b"corrupt")
        with self.assertRaises(kv.CorruptSnapshot):
            dec._read_parts(json.dumps(paths), meta, 54)

    def test_confirmed_parent_identity_prefix_and_part_limit(self):
        seq = NS(prompt=[1, 2, 3], selected=list(range(55)))
        ids = seq.prompt + seq.selected
        dec = VllmDecoder.__new__(VllmDecoder)
        dec.format = "engine"
        current = dict(format="engine", requestId="r", stageId="r/a/1", inputSha256="input",
                       modelSha256="model", photoSha256=None)
        start = len(seq.prompt) + 49
        parent = dict(current, asyncKvVersion=2, schema=2, kvCoveredOutputTokens=49, end=start,
                      prefix=digest(encode(ids[:start]).encode()), promptLength=len(seq.prompt),
                      selectedTokenSha256=digest(encode(seq.selected[:50]).encode()), partCount=1)
        member = dict(parent=parent, maxParts=2)
        end = len(ids)-1
        self.assertEqual(dec._parent_boundary(member, seq, ids, end, current), start)
        self.assertEqual(dec._parent_boundary(dict(member, maxParts=1), seq, ids, end, current), 0)
        previous = NS(prompt=seq.prompt, selected=seq.selected[:50])
        self.assertEqual(dec._parent_boundary(dict(member, maxParts=1), previous, ids[:start+1],
                                              start, current), start)
        for key in ("prefix", "selectedTokenSha256", "stageId", "inputSha256", "end"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                dec._parent_boundary(dict(parent=dict(parent, **{key: "wrong"})), seq, ids, end, current)


class DoubleBufferedRanges(AsyncRangeTest):
    def setUp(self):
        super().setUp()
        m = self.manager
        m.double_buffer = True
        m.second_scratch = torch.empty_like(m.scratch)
        m.d2h_stream = NS(wait_event=lambda _: None, synchronize=lambda: None)

    def test_pack_and_dma_streams_fence_each_reuse(self):
        class TraceEvent(Event):
            def record(self, stream):
                stream.recorded.append(self)

            def synchronize(self):
                self.completed = True

        def make_stream():
            waits = []
            return NS(recorded=[], waits=waits, wait_event=waits.append, synchronize=lambda: None)

        m = self.manager
        m.nblocks = 1
        m.stream, m.d2h_stream = make_stream(), make_stream()
        with patch.object(torch.cuda, "Event", TraceEvent):
            status = self.save(6, [("A", 0, 63), ("B", 3, 45)])
        batches = status["copyBatches"]
        self.assertGreaterEqual(len(batches), 4)
        self.assertTrue(status["doubleBuffer"])
        self.assertEqual(status["deviceBuffers"], 2)
        for i, batch in enumerate(batches):
            slot = i % 2
            self.assertEqual((batch["deviceBufferSlot"], batch["hostBufferSlot"]), (slot, slot))
            self.assertEqual(batch["deviceBufferPtr"], (m.scratch, m.second_scratch)[slot].data_ptr())
            self.assertEqual(batch["hostBufferPtr"], m.host[slot].data_ptr())
        self.assertNotEqual(m.scratch.data_ptr(), m.second_scratch.data_ptr())
        self.assertEqual(len(m.d2h_stream.waits), len(batches))
        self.assertEqual(m.d2h_stream.waits, m.stream.recorded[2::2])
        dma_done = m.d2h_stream.recorded[1::2]
        self.assertEqual(m.stream.waits[1:], dma_done[:-2])
        self.assertTrue(all(ev.completed for ev in dma_done))

    def test_cancel_one_of_two_cuts_sharing_blocks(self):
        m = self.manager
        m.nblocks = 1
        entered, release = threading.Event(), threading.Event()
        drained = []
        m.stream.synchronize = lambda: drained.append("pack")
        m.d2h_stream.synchronize = lambda: drained.append("d2h")

        def hold_first(checkpoint, batch):
            if checkpoint == 10 and batch == 1:
                entered.set()
                if not release.wait(10):
                    raise TimeoutError("Test did not release checkpoint 10")

        m._before_batch = hold_first
        m.scheduler.requests["A"] = NS(num_computed_tokens=48)
        item = dict(key="A", internal="A", stage="A", start=0, end=48,
                    ids=list(range(49)), metadata=dict(prefix="test", kvCoveredOutputTokens=0))
        try:
            for cid in (10, 11):
                directory = self.root / str(cid)
                directory.mkdir()
                m.freeze(cid, directory, [item])
                if cid == 10:
                    self.assertTrue(entered.wait(10))
            self.assertEqual(self.pages[2].ref_cnt, 3)
            m.cancel(10)
        finally:
            release.set()
        for cid in (10, 11):
            m.cuts[cid].future.result(timeout=10)
        m.poll()
        self.assertFalse((self.root / "10/ready.json").exists())
        self.assertIn("cancelled", (self.root / "10/error.json").read_text())
        self.assertEqual(drained, ["pack", "d2h"])
        ready = json.loads((self.root / "11/ready.json").read_bytes())
        obj, = ready["objects"]
        self.assertEqual((self.root / "11" / obj["file"]).read_bytes(), kv._write_layers(
            dict(m.layers), [p.block_id for p in self.pages], 0, 48, list(range(49)), m.worker.identity))
        self.assertFalse(m.refs)
        self.assertTrue(all(p.ref_cnt == 1 for p in self.pages))

    def test_device_reused_while_writer_still_owns_host_slab(self):
        m = self.manager
        m.nblocks, m.audit_dir = 1, None
        third_pack = threading.Event()
        pack, write = m._pack_batch, m._write_batch
        packs, writes = [], []

        def observe_pack(cut, ids, tails, scratch):
            result = pack(cut, ids, tails, scratch)
            packs.append(scratch.data_ptr())
            if len(packs) == 3:
                third_pack.set()
            return result

        def slow_first_write(cut, files, tails, slab, offsets, windows):
            writes.append(slab.data_ptr())
            if len(writes) == 1 and not third_pack.wait(5):
                raise TimeoutError("Third gather was blocked by the first host write")
            return write(cut, files, tails, slab, offsets, windows)

        m._pack_batch, m._write_batch = observe_pack, slow_first_write
        ready = self.save(6, [("A", 0, 63)])
        self.assertEqual(packs, [m.scratch.data_ptr(), m.second_scratch.data_ptr()] * 2)
        self.assertEqual(writes, [slab.data_ptr() for slab in m.host] * 2)
        self.assertEqual(ready["d2hBytes"], 63 * m.row_total)
        self.assertFalse(any("deviceBufferPtr" in row for row in ready["copyBatches"]))

    def test_both_scratch_allocations_count_against_device_budget(self):
        fake_layer = NS(shape=(6, 16, 2, 1, 1), is_cuda=True, device="cpu", element_size=lambda: 2)
        scheduler = NS(kv_cache_manager=NS(block_pool=object()))
        worker = NS(layers={"layer.0": fake_layer}, page_size=16)
        config = dict(kvSnapshotCopyBatchBlocks=1, kvSnapshotHostBufferBytes=64,
                      kvSnapshotDeviceStagingBytes=64, kvSnapshotDoubleBuffer=True)
        with patch("importlib.metadata.version", return_value="0.18.0"), \
                patch.object(kv, "_connectors", return_value=(scheduler, worker)), \
                patch.object(kv, "_layout", return_value=[]):
            with self.assertRaisesRegex(ValueError, "128 total device bytes"):
                AsyncKV(None, config)
            with self.assertRaisesRegex(ValueError, "JSON boolean"):
                AsyncKV(None, dict(config, kvSnapshotDoubleBuffer="false"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
