"""Exact-range transfer, remapping and checkpoint corruption regression tests."""
import importlib
import importlib.util
import hashlib
import json
import os
from pathlib import Path
import sys
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import torch

native = Path(__file__).resolve().parents[1] / "native"
sys.path.insert(0, str(native if native.is_dir() else native.parent))
# Tensor tests also run on a PyTorch-only workstation. Only the two abstract
# parent types used to declare the connector are substituted in that case.
if importlib.util.find_spec("vllm") is None:
    module_name = "vllm.distributed.kv_transfer.kv_connector.v1.base"
    api = ModuleType(module_name)
    api.KVConnectorBase_V1 = object
    api.KVConnectorMetadata = object
    with patch.dict(sys.modules, {module_name: api}):
        kv = importlib.import_module("marine_vllm_kv")
else:
    import marine_vllm_kv as kv


class CheckpointPagesTest(unittest.TestCase):
    def setUp(self):
        self.ids = list(range(95))
        self.source_blocks = (5, 4, 0, 3, 2, 1)
        self.dest_blocks = (1, 2, 3, 0, 4, 5)
        self.source = self.layers(filled=True)
        self.dest = self.layers(filled=False)

    def layers(self, filled):
        result = {}
        for ix, (backend, dtype) in enumerate([
            ("FLASH_ATTN", torch.float16), ("FLASHINFER", torch.bfloat16),
            ("TRITON_ATTN", torch.float16),
        ]):
            shape = (2, 6, 3, 16, 4) if ix == 0 else (6, 2, 3, 16, 4)
            if filled:
                x = (torch.arange(2304).reshape(shape) % 101 + ix).to(dtype)
            else:
                x = torch.full(shape, -1, dtype=dtype)
            result[str(ix)] = kv._pages(x.transpose(2, 3), backend, 16)
        return result

    def segment(self, start, end):
        return kv._write_layers(self.source, self.source_blocks, start, end,
                                self.ids, "test-model-sha")

    def test_full_and_delta_partial_last_page(self):
        base, delta, full = map(kv.Segment.read, [
            self.segment(0, 49), self.segment(49, 54), self.segment(0, 54)])
        self.assertEqual(len(delta.data), 5 * 3 * 2 * 3 * 4 * 2)
        reference = self.layers(filled=False)
        kv._read_layers(full, reference, self.dest_blocks, 0)
        for segment in (base, delta):
            kv._read_layers(segment, self.dest, self.dest_blocks, 0)
        for name in self.dest:
            torch.testing.assert_close(self.dest[name], reference[name], rtol=0, atol=0)
            for pos in range(96):
                block, offset = divmod(pos, 16)
                actual = self.dest[name][self.dest_blocks[block], offset]
                if pos < 54:
                    expected = self.source[name][self.source_blocks[block], offset]
                    self.assertTrue(torch.equal(actual, expected))
                else:
                    self.assertTrue(torch.all(actual == -1))

    def test_existing_shared_pages_and_other_slots_are_untouched(self):
        segment = kv.Segment.read(self.segment(0, 35))
        kv._read_layers(segment, self.dest, self.dest_blocks, local=16)
        for name, layer in self.dest.items():
            self.assertTrue(torch.all(layer[self.dest_blocks[0]] == -1))
            torch.testing.assert_close(layer[self.dest_blocks[1]],
                                       self.source[name][self.source_blocks[1]])
            self.assertTrue(torch.all(layer[self.dest_blocks[2], 3:] == -1))
            self.assertTrue(torch.all(layer[self.dest_blocks[3]] == -1))

    def test_corrupt_format_rejected(self):
        blob = bytearray(self.segment(0, 49))
        blob[-40] ^= 1
        with self.assertRaisesRegex(ValueError, "checksum"):
            kv.Segment.read(blob)
        with self.assertRaisesRegex(ValueError, "format"):
            kv.Segment.read(b"llama.cpp bytes")
        with self.assertRaisesRegex(ValueError, "backend"):
            kv._pages(torch.empty((2, 6, 16, 3, 4)), "MLA", 16)

    def test_reject_chain_gaps_model_or_prefix_mismatch(self):
        worker = SimpleNamespace(layers=self.dest, identity="test-model-sha")
        req = SimpleNamespace(request_id="r", all_token_ids=self.ids.copy())
        sched = SimpleNamespace(connector=SimpleNamespace(pending={}), requests={"r": req})
        with patch.object(kv, "_connectors", return_value=(sched, worker)):
            with self.assertRaisesRegex(kv.CorruptSnapshot, "Noncontiguous"):
                kv.stage_restore(None, "r", [self.segment(0, 16), self.segment(17, 20)], 20)
            base = self.segment(0, 16)
            worker.identity = "different-model-sha"
            with self.assertRaisesRegex(ValueError, "Incompatible"):
                kv.stage_restore(None, "r", [base], 16)
            worker.identity = "test-model-sha"
            bad = bytearray(self.segment(16, 20))
            bad[-1] ^= 1
            with self.assertRaisesRegex(kv.CorruptSnapshot, "checksum"):
                kv.stage_restore(None, "r", [base, bad], 20)
            self.assertNotIn("r", sched.connector.pending)
            req.all_token_ids[6] += 1
            with self.assertRaisesRegex(ValueError, "token IDs"):
                kv.stage_restore(None, "r", [base], 16)
            self.assertNotIn("r", sched.connector.pending)
            req.all_token_ids[6] -= 1
            kv.stage_restore(None, "r", [base], 16)
        matched = kv.MarineCheckpointConnector.get_num_new_matched_tokens
        self.assertEqual(matched(sched.connector, req, 0), (16, False))
        self.assertEqual(matched(sched.connector, req, 16), (0, False))
        req.all_token_ids[6] += 1
        with self.assertRaisesRegex(ValueError, "token IDs"):
            matched(sched.connector, req, 0)

    def test_scheduler_to_worker_two_independent_partial_tails(self):
        scheduler_comp = SimpleNamespace(pending={}, to_load=[], prefix_misses={})
        worker = SimpleNamespace(layers=self.dest, identity="test-model-sha", imported={}, verified_end={})
        scheduler = SimpleNamespace(connector=scheduler_comp, requests={})
        transfers = [("R1", 21, [0, 1]), ("R2", 39, [4, 3, 5])]
        with patch.object(kv, "_connectors", return_value=(scheduler, worker)):
            for req_id, length, pages in transfers:
                # Alter the source between requests to make a demultiplexing bug visible.
                if req_id == "R2":
                    for t in self.source.values():
                        t.add_(256)
                blob = self.segment(0, length)
                req = SimpleNamespace(request_id=req_id, all_token_ids=self.ids)
                scheduler.requests[req_id] = req
                kv.stage_restore(None, req_id, [blob], length)
                blocks = SimpleNamespace(get_block_ids=lambda: (pages,))
                got, _ = kv.MarineCheckpointConnector.get_num_new_matched_tokens(scheduler_comp, req, 0)
                kv.MarineCheckpointConnector.update_state_after_alloc(scheduler_comp, req, blocks, got)
            meta = kv.MarineCheckpointConnector.build_connector_meta(scheduler_comp, None)
            worker._get_connector_metadata = lambda: meta
            kv.MarineCheckpointConnector.start_load_kv(worker, None)
            for req_id, length, pages in transfers:
                self.assertEqual(kv.restored_tokens(None, req_id), length)
                self.assertEqual(kv.restored_boundary(None, req_id), length)
                for pos in range(length):
                    i, j = divmod(pos, 16)
                    expected = self.source["0"][self.source_blocks[i], j]
                    actual = worker.layers["0"][pages[i], j]
                    self.assertTrue(torch.equal(actual, expected - 256 if req_id == "R1" else expected))
                kv.discard(None, req_id)
                self.assertEqual(kv.restored_tokens(None, req_id), 0)

    def test_full_local_cache_hit_acknowledges_boundary_without_rewriting_pages(self):
        scheduler = SimpleNamespace(pending={"r": [kv.Segment.read(self.segment(0, 16))]}, to_load=[])
        worker = SimpleNamespace(layers=self.dest, imported={}, verified_end={})
        req = SimpleNamespace(request_id="r", all_token_ids=self.ids)
        hits, _ = kv.MarineCheckpointConnector.get_num_new_matched_tokens(scheduler, req, 32)
        self.assertEqual(hits, 0)
        blocks = SimpleNamespace(get_block_ids=lambda: (self.dest_blocks,))
        kv.MarineCheckpointConnector.update_state_after_alloc(scheduler, req, blocks, hits)
        meta = kv.MarineCheckpointConnector.build_connector_meta(scheduler, None)
        worker._get_connector_metadata = lambda: meta
        kv.MarineCheckpointConnector.start_load_kv(worker, None)
        self.assertEqual(worker.verified_end["r"], 16)
        self.assertEqual(worker.imported["r"], 0)
        self.assertTrue(all(torch.all(layer == -1) for layer in self.dest.values()))

    def test_hybrid_nonzero_start_and_safe_miss(self):
        connector = SimpleNamespace(pending={},to_load=[],prefix_misses={})
        worker = SimpleNamespace(layers=self.dest,identity="test-model-sha",page_size=16,imported={},verified_end={})
        req = SimpleNamespace(request_id="r",all_token_ids=self.ids)
        scheduler = SimpleNamespace(connector=connector,requests={"r":req})
        parts = [self.segment(32,69),self.segment(69,80)]
        matched = kv.MarineCheckpointConnector.get_num_new_matched_tokens
        allocated = kv.MarineCheckpointConnector.update_state_after_alloc
        blocks = SimpleNamespace(get_block_ids=lambda: (self.dest_blocks,))
        with patch.object(kv,"_connectors",return_value=(scheduler,worker)):
            damaged = bytearray(parts[0])
            damaged[-40] ^= 1
            with self.assertRaises(kv.CorruptSnapshot):
                kv.stage_restore(None,"r",[damaged,parts[1]],80,start_token=32)
            self.assertFalse(connector.pending)
            kv.stage_restore(None,"r",parts,80,start_token=32)
            self.assertEqual(matched(connector,req,16),(0,False))
            self.assertEqual(kv.take_prefix_miss(None,"r"),16)
            allocated(connector,req,blocks,0)
            self.assertFalse(connector.to_load)
            kv.stage_restore(None,"r",parts,80,start_token=32)
            self.assertEqual(matched(connector,req,32),(48,False))
            allocated(connector,req,blocks,48)
            meta = kv.MarineCheckpointConnector.build_connector_meta(connector,None)
            worker._get_connector_metadata = lambda: meta
            kv.MarineCheckpointConnector.start_load_kv(worker,None)
            self.assertEqual(kv.restored_tokens(None,"r"),48)
            self.assertEqual(kv.restored_boundary(None,"r"),80)
        for name, target in self.dest.items():
            self.assertTrue(torch.all(target[[self.dest_blocks[0],self.dest_blocks[1],self.dest_blocks[5]]]==-1))
            for page in (2,3,4):
                torch.testing.assert_close(target[self.dest_blocks[page]],self.source[name][self.source_blocks[page]],rtol=0,atol=0)


class DecoderFallbackTest(unittest.TestCase):
    def setUp(self):
        from marine_native import digest, encode
        from marine_vllm import VllmDecoder
        self.decoder = VllmDecoder.__new__(VllmDecoder)
        self.decoder.active = {}
        self.decoder.context = 64
        self.decoder.limit = 32
        self.decoder.slots = 2
        self.decoder.save_kv = True
        self.decoder.mixed = False
        self.decoder.desktop = False
        self.decoder.m8 = self.decoder.isolate_prefix = False
        self.decoder.incremental = False
        self.decoder.async_kv = False
        self.decoder.snapshotter = None
        self.decoder.progress = None
        self.decoder.audit = None
        self.decoder.config = {}
        self.decoder.format = "format"
        self.decoder.mode = "greedy"
        self.decoder.stop_ids = set()
        self.decoder.kv = kv
        self.decoder._owned = Mock()
        self.decoder._event = Mock()
        self.decoder.engine = Mock()
        self.decoder.engine.add_request.return_value = "internal"
        ids = list(range(8))
        req = SimpleNamespace(prompt_token_ids=ids, structured_output_request=None)
        self.decoder.core = SimpleNamespace(scheduler=SimpleNamespace(requests={"internal": req}))
        self.decoder._input = lambda req, selected: ({"prompt_token_ids": list(range(5)) + selected}, None)
        self.raw = json.dumps(dict(requestId="r", phase="assessment", phaseRequestId="r/assessment/1", snapshot={}))
        self.prefix = "[5,6,7]"
        self.meta = dict(schema=2, format="format", stageId="r/assessment/1", prefix=digest(encode(ids[:7]).encode()),
                         sha256=digest(b"original"), kvCoveredOutputTokens=2)
        params = SimpleNamespace(SamplingParams=SimpleNamespace, StructuredOutputsParams=SimpleNamespace,
                                 RequestOutputKind=SimpleNamespace(DELTA="delta"))
        self.enterContext(patch.dict(sys.modules, {"vllm.sampling_params": params,
                                                  "report_grammar": SimpleNamespace(grammar_for=Mock())}))

    def test_corrupt_payload_replays_confirmed_prefix_in_existing_request(self):
        with self.assertLogs("marine_vllm", "WARNING"):
            result = self.decoder.start(self.raw, self.prefix, b"corrupted", json.dumps(self.meta))
        self.assertEqual(result, "kv_fallback_token_replay")
        self.decoder.engine.add_request.assert_called_once()
        self.assertEqual(self.decoder.engine.add_request.call_args.args[1]["prompt_token_ids"], list(range(8)))
        self.decoder.engine.abort_request.assert_not_called()
        self.assertEqual(self.decoder.active["r"].restore_end, 0)
        self.assertEqual(self.decoder.active["r"].selected, [5, 6, 7])
        chunk = SimpleNamespace(token_ids=[8])
        self.decoder.engine.step.return_value = [SimpleNamespace(request_id="r", outputs=[chunk], finished=False)]
        self.assertEqual(json.loads(self.decoder.step(1))["r"]["tokens"], [8])
        self.assertEqual(self.decoder.active["r"].selected, [5, 6, 7, 8])

    def test_binding_mismatch_and_engine_failures_do_not_fallback(self):
        cases = [(dict(self.meta, prefix="wrong"), None), (dict(self.meta, stageId="other"), None),
                 (dict(self.meta, format="other-model"), None), (dict(self.meta, photoSha256="other-image"), None),
                 (self.meta, RuntimeError("device allocation failed"))]
        for meta, runtime_error in cases:
            with self.subTest(meta=meta, runtime_error=runtime_error):
                with patch.object(kv, "discard"), patch.object(self.decoder, "_read_parts", return_value=[]), \
                     patch.object(kv, "stage_restore", side_effect=runtime_error):
                    with self.assertRaisesRegex(RuntimeError if runtime_error else ValueError,
                                                "device allocation failed" if runtime_error else "KV snapshot differs"):
                        self.decoder.start(self.raw, self.prefix, b"x", json.dumps(meta))
                self.assertNotIn("r", self.decoder.active)
                self.decoder._event.assert_not_called()

    def test_missing_optional_payload_requires_valid_owned_metadata(self):
        with self.assertLogs("marine_vllm", "WARNING"):
            admission = self.decoder.start(self.raw, self.prefix, None, json.dumps(self.meta))
        self.assertEqual(admission, "kv_fallback_token_replay")
        event, = [call for call in self.decoder._event.call_args_list if call.args == ("kv_fallback",)]
        self.assertEqual(event.kwargs["selectedTokens"], 3)
        self.assertEqual(event.kwargs["reason"], "KV payload unavailable")

    def test_hybrid_seed_output_uses_public_id_and_does_not_emit_tokens(self):
        from marine_vllm import HybridRestore, Session
        self.decoder.m8 = True
        session = Session("r","stage","internal-seed-id",list(range(58)),[9],None,
                          hybrid_restore=HybridRestore({},None,[],16,32))
        self.decoder.active["r"] = session
        self.decoder._resume_after_seed = Mock()
        self.decoder.engine.step.return_value = [SimpleNamespace(request_id="r#hybrid-seed",finished=True)]
        result = json.loads(self.decoder.step(1))["r"]
        self.decoder._resume_after_seed.assert_called_once_with(session)
        self.assertEqual(result,dict(tokens=[],done=False,phaseRequestId="stage"))


def gpu_phase(phase, directory):
    """Opt-in real vLLM test. Each phase runs in a new process on one GPU."""
    from transformers import Qwen2Config, Qwen2ForCausalLM
    from vllm import EngineArgs, SamplingParams
    from vllm.v1.engine.llm_engine import LLMEngine

    root = Path(directory)
    model = root / "tiny-qwen"
    if phase == "capture":
        torch.manual_seed(23029)
        config = Qwen2Config(vocab_size=128, hidden_size=128, intermediate_size=256,
                             num_hidden_layers=2, num_attention_heads=2,
                             num_key_value_heads=1, max_position_embeddings=256,
                             bos_token_id=1, eos_token_id=2, tie_word_embeddings=False)
        Qwen2ForCausalLM(config).half().save_pretrained(model, safe_serialization=True)
    identity = hashlib.sha256((model / "model.safetensors").read_bytes()).hexdigest()
    args = EngineArgs(model=str(model), tokenizer=str(model), skip_tokenizer_init=True,
                      dtype="float16", max_model_len=256, max_num_batched_tokens=256,
                      max_num_seqs=2, block_size=16, enable_prefix_caching=True,
                      enforce_eager=True, max_logprobs=128, async_scheduling=False,
                      gpu_memory_utilization=0.15, kv_cache_memory_bytes=64 << 20,
                      distributed_executor_backend="uni", kv_transfer_config=kv.transfer_config(identity))
    engine = LLMEngine.from_engine_args(args)
    runner = engine.model_executor.driver_worker.worker.model_runner
    raw_model = runner.get_model()
    first_forward = {}
    logits = []
    def record_input(_module, _args, kwargs):
        if not first_forward:
            first_forward["inputIds"] = kwargs["input_ids"].tolist()
            first_forward["positions"] = kwargs["positions"].tolist()
    hook = raw_model.register_forward_pre_hook(record_input, with_kwargs=True)
    original_logits = raw_model.compute_logits
    def record_logits(*args, **kwargs):
        result = original_logits(*args, **kwargs)
        logits.append(result[-1].detach().float().tolist())
        return result
    raw_model.compute_logits = record_logits
    prompt = [7 + i % 103 for i in range(32)]
    params = SamplingParams(temperature=0, ignore_eos=True, detokenize=False,
                            max_tokens=80, logprobs=128)
    reference = None
    if phase != "capture":
        reference = json.loads((root / "capture.json").read_text())
        prompt += reference["selected"][:55]
    internal = engine.add_request("probe", {"prompt_token_ids": prompt}, params)
    if phase != "capture":
        files = ["full.kv"] if phase == "full" else ["base.kv", "delta.kv"]
        kv.stage_restore(engine, internal, [(root / f).read_bytes() for f in files], 32 + 54)
    target = 60 if phase == "capture" else 5
    selected, scores, stats = [], [], {}
    while len(selected) < target:
        outputs = engine.step()
        if not outputs:
            continue
        output = outputs[0].outputs[0]
        if len(output.token_ids) == len(selected):
            continue
        selected = list(output.token_ids)
        scores = [{k: float(v.logprob) for k, v in row.items()} for row in output.logprobs]
        if phase == "capture" and len(selected) in (50, 55):
            end = len(prompt) + len(selected) - 1
            assert engine.engine_core.engine_core.scheduler.requests[internal].num_computed_tokens == end
            files = [("base", 0)] if len(selected) == 50 else [("delta", 32 + 49), ("full", 0)]
            for tag, start in files:
                blob = kv.capture(engine, internal, start, end)
                (root / f"{tag}.kv").write_bytes(blob)
                info = kv.inspect_segment(blob)
                stats[tag] = {"bytes": len(blob), "start": info["start"], "end": info["end"]}
    evidence = {"phase": phase, "pid": os.getpid(), "identity": identity,
                "coreClient": type(engine.engine_core).__name__,
                "selected": selected, "scores": scores, "snapshots": stats,
                "rawLogits": logits, "firstForward": first_forward}
    if reference:
        reference_scores = reference["scores"][55:60]
        max_error = max(abs(v - reference_scores[i][str(k)])
                        for i, row in enumerate(scores) for k, v in row.items())
        evidence.update(actualImported=kv.restored_tokens(engine, internal),
                        verifiedBoundary=kv.restored_boundary(engine, internal),
                        firstInput=prompt[-1], maxLogprobDifference=max_error,
                        maxRawLogitDifference=max(
                            abs(a - b) for i in range(5)
                            for a, b in zip(logits[i], reference["rawLogits"][55 + i], strict=True)))
        assert evidence["actualImported"] == evidence["verifiedBoundary"] == 86
        assert first_forward == {"inputIds": [prompt[-1]], "positions": [86]}
        assert selected == reference["selected"][55:60] and max_error < .01
        assert evidence["maxRawLogitDifference"] < .01
    (root / f"{phase}.json").write_text(json.dumps(evidence))
    hook.remove()
    engine.engine_core.shutdown()


if __name__ == "__main__" and len(sys.argv) == 4 and sys.argv[1] == "--gpu-phase":
    gpu_phase(sys.argv[2], sys.argv[3])
elif __name__ == "__main__":
    unittest.main()
