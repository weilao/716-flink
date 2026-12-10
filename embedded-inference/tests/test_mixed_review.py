import hashlib
import json
from pathlib import Path
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from PIL import Image

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from marine_vllm import Session, VllmDecoder, can_reserve_pages, snapshot_end
from marine_native import digest, encode
from report_grammar import grammar_for


class MixedReviewTest(unittest.TestCase):
    def setUp(self):
        self.decoder = VllmDecoder.__new__(VllmDecoder)
        self.decoder.desktop = False
        self.decoder.mixed = True
        self.decoder.photo_mode = False
        self.decoder.processor_sha = "processor"
        self.decoder.separate = False
        self.decoder._owned = Mock()
        self.decoder.active = {}
        self.decoder.snapshotter = None
        self.decoder.reset_visual_cache = False
        self.decoder._tokenize = lambda data, bos, special: list(data)
        self.req = dict(imageId="frame", phase="review", phaseRequestId="review/1", system="s",
                        instruction="i", snapshot={}, stageContext={})

    def test_text_uses_original_token_prompt(self):
        prompt, binding = self.decoder._input(self.req, [55])
        self.assertIsNone(binding)
        self.assertEqual(set(prompt), {"prompt_token_ids"})
        self.assertEqual(prompt["prompt_token_ids"][-1],55)

    def test_mixed_text_and_image_share_slots_in_either_order(self):
        dec = self.decoder
        dec.slots, dec.limit, dec.context = 2, 40, 2048
        dec.page_size, dec.page_capacity = 16, 128
        dec.mode, dec.config, dec.stop_ids = "greedy", {}, set()
        dec.audit = None
        dec.async_kv = dec.save_kv = False
        dec.pending_input = dec.pending_length = None
        dec.cache = SimpleNamespace(get_block_ids=lambda key: ([],),
                                    block_pool=SimpleNamespace(get_num_free_blocks=lambda:128))
        dec._photo_bytes = Mock(return_value=b"image")
        dec._pixels = Mock(return_value=(object(), dict(inputPixelSha256="pixels")))
        def preprocess(raw):
            ids = raw["prompt_token_ids"]
            if "multi_modal_data" in raw:
                return dict(type="multimodal", prompt_token_ids=[101] * 80 + ids)
            return dict(type="token", prompt_token_ids=ids)
        dec.engine = Mock()
        dec.engine.input_processor.input_preprocessor.preprocess.side_effect = preprocess
        dec.core = SimpleNamespace(scheduler=SimpleNamespace(requests={}))
        def add(key, prepared, params):
            internal = key + "-native"
            feat = SimpleNamespace(mm_position=SimpleNamespace(offset=0,length=80), identifier="photo")
            dec.core.scheduler.requests[internal] = SimpleNamespace(prompt_token_ids=prepared["prompt_token_ids"],
                mm_features=[feat] if prepared["type"]=="multimodal" else [], structured_output_request=None)
            return internal
        dec.engine.add_request.side_effect = add
        common = dict(self.req, phaseRequestId="")
        text = json.dumps(dict(common, requestId="text"))
        image = json.dumps(dict(common, requestId="image", maxTokens=17, photo=dict(eventId="frame",sha256="image")))
        params = SimpleNamespace(SamplingParams=SimpleNamespace, StructuredOutputsParams=SimpleNamespace,
                                 RequestOutputKind=SimpleNamespace(DELTA="delta"))
        with patch.dict(sys.modules, {"vllm.sampling_params":params}):
            for pair in ((text, image), (image, text)):
                dec.active.clear()
                for raw in pair:
                    self.assertTrue(dec.can_admit_async(raw, "[42]"))
                    self.assertEqual(dec.start(raw, "[42]", None, None), "")
                self.assertEqual(set(dec.active), {"text", "image"})
                self.assertEqual((dec.active["text"].max_output, dec.active["image"].max_output), (40,17))
                self.assertEqual(dec.active["image"].photo["visualTokens"], 80)
                self.assertEqual(dec.active["image"].selected, [42])
                self.assertIsNone(dec.active["text"].photo)
                self.assertFalse(dec.can_admit_async(text, "[]"))

    def test_ordered_photo_path_remains_single_slot(self):
        dec = self.decoder
        dec.mixed, dec.photo_mode, dec.slots = False, True, 1
        raw = json.dumps(self.req)
        self.assertTrue(dec.can_admit_async(raw, "[]"))
        dec.active["in-flight"] = object()
        self.assertFalse(dec.can_admit_async(raw, "[]"))

    def test_desktop_image_admission_uses_processed_tokens_and_reuses_waiting_input(self):
        dec = self.decoder
        dec.desktop = True
        dec.slots, dec.context, dec.page_size, dec.page_capacity = 2, 128, 16, 8
        dec.pending_input = dec.pending_length = None
        dec.mode, dec.config, dec.stop_ids = "greedy", {}, set()
        dec.async_kv = dec.save_kv = False
        dec.audit = None
        dec.active["first"] = Session("first", "first-stage", "first-random", list(range(34)), [],
                                      {"source":"photo"}, max_output=8)
        # Four pages for the proposed sequence, two more reserved for the active
        # sequence (3 needed, 1 allocated). A 7-token restored prefix is already
        # part of that new sequence's 23-token total output allowance.
        dec.cache = SimpleNamespace(get_block_ids=lambda internal: ([9],),
                                    block_pool=SimpleNamespace(get_num_free_blocks=Mock(return_value=5)))
        dec._input = Mock(return_value=({"prompt_token_ids":[123], "multi_modal_data":{}},
                                        dict(views=[{}])))
        prefix = list(range(60,67))
        processed = dict(type="multimodal", prompt_token_ids=list(range(39))+prefix)
        dec.engine = Mock()
        processor = dec.engine.input_processor.input_preprocessor.preprocess
        processor.return_value = processed
        raw = json.dumps(dict(requestId="r", decodeKey="logical", phase="verdict", phaseRequestId="stage",
                              maxTokens=23, imageJpegs=["jpeg"], schema={}, prompt="p"))
        confirmed = json.dumps(prefix)
        self.assertFalse(dec.can_admit_async(raw, confirmed))
        self.assertFalse(dec.can_admit_async(raw, confirmed))
        dec.cache.block_pool.get_num_free_blocks.return_value = 6
        self.assertTrue(dec.can_admit_async(raw, confirmed))
        dec.engine.add_request.return_value = "logical-random"
        position = SimpleNamespace(offset=2, length=32)
        feature = SimpleNamespace(mm_position=position, identifier="pixelsha")
        core_req = SimpleNamespace(prompt_token_ids=processed["prompt_token_ids"], mm_features=[feature],
                                   structured_output_request=None)
        dec.core = SimpleNamespace(scheduler=SimpleNamespace(requests={"logical-random":core_req}))
        params = SimpleNamespace(SamplingParams=SimpleNamespace, StructuredOutputsParams=SimpleNamespace,
                                 RequestOutputKind=SimpleNamespace(DELTA="delta"))
        with patch.dict(sys.modules, {"vllm.sampling_params":params}):
            self.assertEqual(dec.start(raw, confirmed, None, None), "")
        dec._input.assert_called_once()
        processor.assert_called_once()
        self.assertIsNone(dec.pending_input)
        key, actual, options = dec.engine.add_request.call_args.args
        self.assertEqual((key, options.max_tokens), ("logical",16))
        self.assertIs(actual, processed)
        seq = dec.active["logical"]
        self.assertEqual((len(seq.prompt), seq.selected, seq.max_output, seq.internal),
                         (39, prefix, 23, "logical-random"))
        self.assertFalse(dec.can_admit_async(raw, confirmed))  # Both logical slots occupied.

    def test_pinned_pages_defer_admission_until_released(self):
        cache = SimpleNamespace(get_block_ids=lambda internal: ([8],))
        self.assertFalse(can_reserve_pages(cache, 2, 5, 16, 32, 8, 0, [], pinned=True))
        self.assertTrue(can_reserve_pages(cache, 3, 5, 16, 32, 8, 0, [], pinned=False))
        with self.assertRaisesRegex(ValueError, "usable capacity"):
            can_reserve_pages(cache, 5, 5, 16, 80, 1, 0, [], pinned=False)

    def test_discarded_preprocessing_resynchronizes_multimodal_caches_when_idle(self):
        dec = self.decoder
        dec.engine = Mock()
        dec.pending_input = SimpleNamespace(raw="removed", progress="[]", photo={"source":"photo"})
        dec.active["live"] = object()
        self.assertFalse(dec._visual_cache_ready("replacement", "[]"))
        self.assertIsNone(dec.pending_input)
        dec.engine.reset_mm_cache.assert_not_called()
        dec.active.clear()
        self.assertTrue(dec._visual_cache_ready("replacement", "[]"))
        self.assertTrue(dec._visual_cache_ready("replacement", "[]"))
        dec.engine.reset_mm_cache.assert_called_once()

    def test_forward_audit_pairs_each_internal_id_with_its_external_request(self):
        dec = self.decoder
        forward = Mock(return_value="forwarded")
        live = {}
        for key in ("score", "verdict"):
            internal = key + "-random"
            dec.active[key] = Session(key, key+"-phase", internal, [42], [], {"source":"photo"},
                                      request_id=key+"-work")
            live[internal] = SimpleNamespace(num_computed_tokens=1, all_token_ids=[42])
        dec.core = SimpleNamespace(model_executor=SimpleNamespace(execute_model=forward),
                                   scheduler=SimpleNamespace(requests=live))
        dec._event = Mock()
        dec._trace_execution()
        schedule = SimpleNamespace(num_scheduled_tokens={k:1 for k in live}, scheduled_encoder_inputs={})
        self.assertEqual(dec.core.model_executor.execute_model(schedule), "forwarded")
        rows = dec._event.call_args.kwargs["rows"]
        self.assertEqual([(r["request"], r["key"], r["requestId"], r["stage"]) for r in rows],
                         [(k+"-random", k, k+"-work", k+"-phase") for k in ("score","verdict")])

    def test_image_is_bound_to_bytes_and_relative_location(self):
        # This process owns the test fixture file and removes it when the test ends.
        import uuid
        root=Path.cwd()
        path=root/("test-visual-"+uuid.uuid4().hex+".jpg")
        self.addCleanup(path.unlink,missing_ok=True)
        Image.new("RGB",(56,112),"navy").save(path,format="JPEG")
        sha=hashlib.sha256(path.read_bytes()).hexdigest()
        self.decoder.config={"photoDirectory":str(root),"photoMaxEdge":56}
        self.req["photo"]={"path":path.name,"sha256":sha,"eventId":"frame"}
        prompt,binding=self.decoder._input(self.req,[3])
        self.assertIn("multi_modal_data",prompt)
        self.assertEqual(binding["photoSha256"],sha)
        self.assertEqual(binding["sourceSize"],[56,112])
        self.assertEqual(binding["inputSize"],[28,56])
        self.req["photo"]["eventId"]="different"
        with self.assertRaisesRegex(ValueError,"identity"):
            self.decoder._input(self.req,[])
        self.req["photo"].update(eventId="frame",sha256="0"*64)
        with self.assertRaisesRegex(ValueError,"checksum"):
            self.decoder._input(self.req,[])
        self.req["photo"]["path"]="../image.jpg"
        with self.assertRaisesRegex(ValueError,"relative"):
            self.decoder._input(self.req,[])

    def test_visual_range_uses_committed_parent_with_same_images_and_processor(self):
        seq = SimpleNamespace(stage="review/1", request_id="r", input_digest="input",
                              prompt=[101, 102], selected=list(range(55)), internal="key", photo=True)
        dec = self.decoder
        ids = seq.prompt + seq.selected
        start, end = len(seq.prompt) + 49, len(ids) - 1
        dec._boundary = Mock(return_value=(seq, end))
        dec.snapshotter = Mock()
        dec.config = {"modelSha256": "model"}
        dec.incremental = True
        dec.format = "engine"
        visual = dict(format=dec.format, stageId=seq.stage, photoSha256="ordered-images",
                      inputPixelSha256="pixels", processorSha256="processor")
        dec.metadata = Mock(return_value=json.dumps(visual))
        parent = dict(visual, requestId="r", inputSha256="input", modelSha256="model",
                      asyncKvVersion=2, schema=2, kvCoveredOutputTokens=49, end=start,
                      prefix=digest(encode(ids[:start]).encode()), promptLength=len(seq.prompt),
                      selectedTokenSha256=digest(encode(seq.selected[:50]).encode()), partCount=1)
        member = dict(key="key", tokens=seq.selected, stage=seq.stage, request="r")
        for checkpoint, expected in ((member, (0, end, "baseline")),
                                     (dict(member, parent=parent), (start, end, "delta"))):
            items, bindings = dec._async_members(json.dumps([checkpoint]))
            self.assertEqual((items[0]["start"], items[0]["end"], bindings["key"]["kind"]), expected)
        for field in ("photoSha256", "inputPixelSha256", "processorSha256"):
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "Committed KV parent"):
                dec._async_members(json.dumps([dict(member, parent=dict(parent, **{field: "changed"}))]))

    def test_zero_output_step_freezes_only_completed_resident_prompt(self):
        dec = self.decoder
        seq = Session("k", "stage", "native", [17, 18, 19, 20], [], None)
        req = SimpleNamespace(num_computed_tokens=2)
        dec.core = SimpleNamespace(scheduler=SimpleNamespace(requests={"native": req}))
        dec.active = {"k": seq}
        dec.async_kv = True
        dec.save_kv = True
        dec.engine = Mock()
        dec.engine.step.return_value = []
        dec.format = "engine"
        dec.audit = None
        for position, expected in ((2, 2), (0, 0), (4, 3)):
            req.num_computed_tokens = position
            row = json.loads(dec.step(1))["k"]
            self.assertEqual((row["tokens"], row["prefillEnd"]), ([], expected))
            if expected:
                _, cut = dec._boundary("k", "[]")
                binding = json.loads(dec.metadata("k", ""))
                self.assertEqual((cut, binding["phase"], binding["kvCoveredOutputTokens"]), (expected, "prefill", 0))
                self.assertEqual(snapshot_end(binding, "engine", seq.prompt, 4, 0), expected)
                self.assertEqual(snapshot_end(binding, "engine", [12, 18, 19, 20], 4, 0), 0)
            else:
                with self.assertRaisesRegex(ValueError, "No completed"):
                    dec._boundary("k", "[]")

    def test_prefill_parent_can_precede_first_output_token(self):
        dec = self.decoder
        dec.format = "engine"
        prompt = [12, 13, 14, 15]
        metadata = dict(requestId="k", stageId="stage", format=dec.format, modelSha256="m",
                        photoSha256="photo", inputSha256="input", processorSha256="processor")
        parent = dict(metadata, phase="prefill", schema=2, asyncKvVersion=2, kvEnd=2, end=2,
                      prefix=digest(encode(prompt[:2]).encode()), promptLength=4, kvCoveredOutputTokens=0,
                      partCount=1, selectedTokenSha256=digest(encode([]).encode()))
        seq = Session("k", "stage", "native", prompt, [100], None)
        member = dict(parent=parent)
        self.assertEqual(dec._parent_boundary(member, seq, prompt + seq.selected, 4, metadata), 2)
        seq.selected = []
        self.assertEqual(dec._parent_boundary(member, seq, prompt, 1, metadata), 0)
        for patch in (dict(kvEnd=4), dict(selectedTokenSha256=digest(encode([100]).encode()))):
            with self.subTest(patch=patch), self.assertRaisesRegex(ValueError, "Committed KV parent"):
                dec._parent_boundary(dict(parent=dict(parent, **patch)), seq, prompt, 3, metadata)

    def test_pair_checks_order_and_receives_two_distinct_pixel_inputs(self):
        import io
        def png(color):
            stream=io.BytesIO()
            Image.new("RGB",(56,56),color).save(stream,format="PNG")
            return stream.getvalue()
        content={k:png(color) for k,color in (("sheet","white"),("a","red"),("b","blue"))}
        self.decoder.config={"photoMaxEdge":56}
        self.decoder.separate=True
        self.decoder._photo_bytes=lambda ref: content[ref["path"]]
        views=[dict(role=name,path=key,sha256=hashlib.sha256(content[key]).hexdigest(),eventId=key)
               for name,key in (("candidate","a"),("current","b"))]
        sha=hashlib.sha256(content["sheet"]).hexdigest()
        self.req["photo"]=dict(sha256=sha,path="sheet",eventId="frame",views=views)
        comp={v["role"]:{"cropSha256":v["sha256"],"cropId":v["eventId"]} for v in views}
        self.req["stageContext"]={"frozen_evidence":{"comparison":dict(comp,sha256=sha)}}
        model,visual=self.decoder._input(self.req,[])
        a,b=model["multi_modal_data"]["image"]
        self.assertEqual([a.getpixel((0,0)),b.getpixel((0,0))],[(255,0,0),(0,0,255)])
        self.assertEqual([v["sha256"] for v in visual["views"]],[v["sha256"] for v in views])
        views[0]["eventId"]="unrelated-frame"
        with self.assertRaisesRegex(ValueError,"identity"):
            self.decoder._input(self.req,[])
        views[0]["eventId"]="a"
        self.req["photo"]["views"]=views[::-1]
        with self.assertRaisesRegex(ValueError,"order"):
            self.decoder._input(self.req,[])

    def test_review_grammar_is_independent(self):
        review=grammar_for("review", {})
        for token in ("confirm","unchanged","defer","decision","reason"):
            self.assertIn(token,review)
        self.assertNotIn("overall_risk",review)
        self.assertIn("overall_risk",grammar_for("assessment",{"source":1}))
        self.assertIn("watch_items",grammar_for("advice",{}))


if __name__=="__main__":
    unittest.main()
