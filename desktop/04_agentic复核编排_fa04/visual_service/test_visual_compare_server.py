import importlib.util
import io
import json
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from PIL import Image

MODULE_PATH = Path(__file__).with_name("visual_compare_server.py")
spec = importlib.util.spec_from_file_location("visual_compare_server", MODULE_PATH)
server = importlib.util.module_from_spec(spec)
spec.loader.exec_module(server)


class MockResponse(io.BytesIO):
    def __enter__(self): return self
    def __exit__(self, *args): self.close()


class VisualCompareSelfTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.frames = []
        for clip in range(4):
            path = self.root / f"clip_{clip + 1:02d}" / "frame.jpg"
            path.parent.mkdir()
            Image.new("RGB", (96, 64), (35 + clip * 45, 110, 155)).save(path)
            self.frames.append(path)
        server.ROOT = self.root

    def tearDown(self):
        self.temp.cleanup()

    @staticmethod
    def ref(path, track_id):
        return {"frame_ref": str(path), "bbox": [2, 2, 90, 60], "track_id": track_id}

    def test_four_clip_frame_refs_and_vlm_hybrid(self):
        for i, frame in enumerate(self.frames):
            source, box, _, _ = server.roi(self.ref(frame, f"clip{i + 1}"))
            self.assertEqual("file", source[0])
            server.crop(source, box)
        payload = {"query": self.ref(self.frames[0], "query"),
                   "candidates": [self.ref(self.frames[i], f"track{i}") for i in range(1, 4)]}
        mock_body = {"choices": [{"message": {"content": json.dumps({"scores": [0.9, 0.4, 0.2]})}}]}
        server.BACKEND = "vlm_hybrid"
        with patch.object(server, "urlopen", return_value=MockResponse(json.dumps(mock_body).encode("utf-8"))):
            result = server.compare(payload)
        self.assertEqual("ok", result["status"])
        rows = {row["track_id"]: row for row in result["candidates"]}
        self.assertEqual(3, len(rows))
        self.assertTrue(all(row["vlm_used"] for row in rows.values()))
        self.assertTrue(all(row["vlm_model"] == "qwen2.5vl:7b" for row in rows.values()))
        self.assertIn("score", rows["track1"])
        self.assertIn("multicue_score", rows["track1"])
        self.assertIn("vlm_score", rows["track1"])
        self.assertIn("vlm_latency_ms", rows["track1"])
        self.assertIn("vlm_reason", rows["track1"])


    def test_single_candidate_prompt_has_no_numeric_example(self):
        with patch.object(server, "urlopen", return_value=MockResponse(
                json.dumps({"choices": [{"message": {"content": json.dumps({"similarity": 0.36})}}]}).encode())) as request:
            result = server.vlm_scores(server.roi(self.ref(self.frames[0], "query")),
                                       [server.roi(self.ref(self.frames[1], "candidate"))])
        payload = json.loads(request.call_args.args[0].data)
        prompt = payload["messages"][0]["content"][0]["text"]
        self.assertIn('"similarity"', prompt)
        self.assertNotRegex(prompt, r"\d+\.\d+")
        self.assertEqual([0.36], result[0])

    def test_hybrid_local_stage_does_not_invoke_model(self):
        payload = {'query': self.ref(self.frames[0], 'q'),
                   'candidates': [self.ref(self.frames[1], 'c')], 'local_only': True}
        with patch.object(server, 'BACKEND', 'vlm_hybrid'), patch.object(server, 'urlopen') as request:
            row = server.compare(payload)['candidates'][0]
            self.assertEqual(row['multicue_score'], row['visual_score'])
            self.assertFalse(row['vlm_used'])
            request.assert_not_called()

    def test_on_demand_visual_model_uses_quality_checked_crops(self):
        shot = self.textured()
        query = dict(self.ref(shot, 'q'), bbox=[12, 20, 46, 40])
        candidate = dict(self.ref(shot, 'c'), bbox=[16, 20, 50, 40])
        result = dict(verdict='support', confidence=.94, visible_cues=['hull_shape', 'superstructure'],
                      quality_flags=[], reason='visible paint')
        response = {'choices': [{'message': {'content': json.dumps(result)}}]}
        with patch.object(server, 'BACKEND', 'vlm_hybrid'), patch.object(
                server, 'urlopen', return_value=MockResponse(json.dumps(response).encode())) as request:
            verdict = server.structured_vlm(dict(query=query, candidate=candidate,
                                model_version='qwen2.5vl:7b', budget_ms=2800))
            self.assertEqual('support', verdict['verdict'])
            self.assertEqual(('q', 'c'), (verdict['query_frame'], verdict['candidate_frame']))
            request.assert_called_once()

    def test_repeated_scores_are_parsed_as_requested_length_or_rejected(self):
        self.assertEqual([0.1, 0.2], server.parse_vlm_scores('"scores": [0.10, 0.20]', 2))
        with self.assertRaises(ValueError):
            server.parse_vlm_scores('{"scores": [0.1, 0.1, 0.1, 0.1]}', 2)

    def test_missing_frame_returns_http_404(self):
        server.BACKEND = "vlm_hybrid"
        http = ThreadingHTTPServer(("127.0.0.1", 0), server.Handler)
        thread = threading.Thread(target=http.serve_forever, daemon=True)
        thread.start()
        payload = {"query": self.ref(self.root / "missing.jpg", "q"),
                   "candidates": [self.ref(self.frames[1], "c")]}
        request = Request(f"http://127.0.0.1:{http.server_port}/compare", data=json.dumps(payload).encode(),
                          headers={"Content-Type": "application/json"}, method="POST")
        try:
            with self.assertRaises(HTTPError) as caught:
                urlopen(request, timeout=3)
            self.assertEqual(404, caught.exception.code)
            self.assertEqual("frame_not_found", json.load(caught.exception)["status"])
        finally:
            http.shutdown()
            http.server_close()
            thread.join(timeout=2)


    def textured(self):
        path = self.root / 'texture.png'
        image = Image.new('L', (96, 64))
        image.putdata([45 + 140 * ((i % 96 // 2 + i // 96 // 2) % 2) for i in range(96 * 64)])
        image.save(path)
        return path

    def test_sharp_34px_border_crop_is_missing_evidence(self):
        path = self.textured()
        edge = dict(self.ref(path, 'q'), bbox=[0, 20, 34, 40], detection_confidence=.93)
        clean = dict(edge, track_id='c', bbox=[12, 20, 46, 40])
        lost = server.crop_quality(edge)
        self.assertGreater(lost['sharpness'], 100)
        self.assertEqual(0, lost['clipped_area_fraction'])
        self.assertEqual(.25, lost['border_truncation'])
        self.assertIn('border_truncation', lost['quality_flags'])
        self.assertFalse(lost['usable'])
        self.assertTrue(server.crop_quality(clean)['usable'])
        local = server.local_evidence({'pairs': [dict(pair_id='p', query=edge, candidate=clean)]})['pairs'][0]
        self.assertIsNone(local['local_similarity'])
        self.assertFalse(local['usable'])
        with patch.object(server, 'BACKEND', 'vlm_hybrid'), patch.object(server, 'urlopen') as request:
            bad = server.structured_vlm(dict(query=edge, candidate=clean, model_version='qwen2.5vl:7b', budget_ms=2800))
            self.assertEqual('uninformative', bad['verdict'])
            self.assertIsNone(bad['confidence'])
            request.assert_not_called()

    def test_gallery_selects_clean_single_edge_over_blur_and_rejects_corner(self):
        path = self.textured()
        edge = dict(self.ref(path, 'query'), bbox=[0, 18, 58, 46],
                    owner='query', event_time_us=200_000)
        corner = dict(edge, track_id='corner', bbox=[0, 0, 58, 32], event_time_us=300_000)
        clean = dict(edge, track_id='clean', bbox=[14, 18, 72, 46], owner='prior', event_time_us=100_000)
        blurred_path = self.root / 'blurred.png'
        Image.new('L', (96, 64), 130).save(blurred_path)
        blurred = dict(clean, track_id='blurred', frame_ref=str(blurred_path), event_time_us=0)
        self.assertTrue(server.crop_quality(edge)['single_edge_usable'])
        self.assertFalse(server.crop_quality(corner)['usable'])
        rows = server.gallery_evidence(dict(crops=[corner, blurred, clean, edge], query_id='query'))['pairs']
        self.assertEqual([('query', 'clean')], [(r['query_id'], r['candidate_id']) for r in rows])
        self.assertTrue(rows[0]['usable'])
        wider = dict(clean, bbox=[14, 18, 93, 46])
        pairs = [dict(pair_id='p', query=edge, candidate=wider)]
        self.assertFalse(server.local_evidence(dict(pairs=pairs))['pairs'][0]['edge_aligned'])
        self.assertTrue(server.local_evidence(dict(pairs=pairs, partial_alignment=True))['pairs'][0]['edge_aligned'])

    def test_defocus_rejection_preserves_the_same_sharp_subject(self):
        from PIL import ImageFilter
        path = self.root / 'sharp.png'
        blurred_path = self.root / 'blurred.png'
        pixels = server.np.full((100, 120, 3), 96, dtype=server.np.uint8)
        pixels[27:58, 37:79] = 128
        pixels[32:51, 42:69] = 101
        pixels[38:50, 52:59] = 133
        image = Image.fromarray(pixels)
        image.save(path)
        image.filter(ImageFilter.GaussianBlur(2)).save(blurred_path)
        spec = {'frame_ref': str(path), 'bbox': [34, 25, 82, 61], 'track_id': 'crop'}
        sharp = server.crop_quality(spec)
        blurred = server.crop_quality(dict(spec, frame_ref=str(blurred_path)))
        self.assertTrue(sharp['usable'], sharp)
        self.assertIn('blur', blurred['quality_flags'])
        self.assertLess(blurred['relative_edge_energy'], sharp['relative_edge_energy'])

    def test_clear_overcast_crop_passes_but_defocus_and_black_crops_do_not(self):
        from PIL import ImageDraw, ImageFilter
        image = Image.new('L', (200, 150), 88)
        draw = ImageDraw.Draw(image)
        draw.polygon([(34, 65), (155, 65), (146, 94), (48, 94)], fill=101)
        draw.rectangle((67, 46, 117, 65), fill=101)
        for name, frame in [('overcast', image), ('defocus', image.filter(ImageFilter.GaussianBlur(2))),
                            ('black', Image.new('L', image.size, 8))]:
            path = self.root / f'{name}.png'
            frame.save(path)
            quality = server.crop_quality(dict(self.ref(path, name), bbox=[30, 40, 160, 100]))
            if name == 'overcast':
                self.assertLess(quality['contrast'], .08)
                self.assertTrue(quality['usable'], quality)
            else:
                self.assertFalse(quality['usable'], quality)
                self.assertIn('blur' if name == 'defocus' else 'poor_exposure_or_contrast', quality['quality_flags'])

    def test_vlm_structured_contract_and_compatibility(self):
        row = dict(verdict='support', confidence=.81, visible_cues=['hull_shape'], quality_flags=[],
                   reason='visible paint', query_frame='q', candidate_frame='c')
        self.assertEqual(row, server.parse_vlm_verdict(json.dumps(row), 'q', 'c'))
        malformed = ['{"similarity":0.0}', '{broken', '[]', json.dumps(dict(row, confidence=True)),
                     json.dumps(dict(row, query_frame='other')), json.dumps(dict(row, quality_flags=['blur'])),
                     json.dumps(dict(row, confidence=float('nan'))), json.dumps(dict(row, verdict='uninformative'))]
        for text in malformed:
            with self.subTest(text=text):
                result = server.parse_vlm_verdict(text, 'q', 'c')
                self.assertEqual('uninformative', result['verdict'])
                self.assertIsNone(result['confidence'])

    def test_local_batch_prefetches_once_per_frame_and_keeps_pair_order(self):
        path = self.textured()
        ref = dict(self.ref(path, 'q'), bbox=[12, 20, 46, 40])
        urls = [server.HTTP_PREFIX + file for file in ('first.jpg', 'second.jpg')]
        rendezvous = threading.Barrier(2, timeout=2)
        fetched = set()
        lock = threading.Lock()

        def fetch(url):
            with lock:
                self.assertNotIn(url, fetched)
                fetched.add(url)
            rendezvous.wait()

        pairs = [dict(pair_id=str(index), query=dict(ref, frame_ref=urls[0]),
                      candidate=dict(ref, frame_ref=urls[1])) for index in range(2)]
        with patch.object(server, 'fetch_frame', side_effect=fetch), patch.object(
                server, 'pair_evidence', side_effect=lambda pair: {'pair_id': pair['pair_id']}) as compare:
            result = server.local_evidence({'pairs': pairs})
        self.assertEqual(list(map(str, range(2))), [row['pair_id'] for row in result['pairs']])
        self.assertEqual(set(urls), fetched)
        self.assertEqual(2, compare.call_count)

    def test_gallery_prefetches_unique_frames_and_skips_unavailable_views(self):
        path = self.textured()
        urls = [server.HTTP_PREFIX + name for name in ('query.jpg', 'candidate.jpg', 'unavailable.jpg')]
        lookup = server.roi
        fetched = []
        lock = threading.Lock()

        def fetch(url):
            with lock:
                fetched.append(url)
            if url == urls[2]:
                raise OSError('missing fixture')

        crops = [
            dict(self.ref(path, 'q'), frame_ref=urls[0], owner='query', event_time_us=1),
            dict(self.ref(path, 'c'), frame_ref=urls[1], owner='candidate', event_time_us=2),
            dict(self.ref(path, 'missing'), frame_ref=urls[2], owner='candidate', event_time_us=3),
            dict(self.ref(path, 'missing repeat'), frame_ref=urls[2], owner='candidate', event_time_us=4),
        ]
        with patch.object(server, 'fetch_frame', side_effect=fetch), patch.object(
                server, 'roi', side_effect=lambda spec: lookup(dict(spec, frame_ref=str(path)))):
            result = server.gallery_evidence({'crops': crops, 'query_id': 'query'})
        self.assertCountEqual(urls, fetched)
        self.assertEqual([('q', 'c')], [(row['query_id'], row['candidate_id']) for row in result['pairs']])
        with patch.object(server, 'HTTP_PREFIX', ''), patch.object(server, 'fetch_frame') as fetch:
            self.assertEqual(set(), server.prefetch_frames([{'frame_ref': str(path)}]))
            fetch.assert_not_called()

    def test_structured_single_attempt_has_no_score_anchor(self):
        path = self.textured()
        q = dict(self.ref(path, 'q'), bbox=[12, 20, 46, 40])
        c = dict(q, track_id='c')
        value = dict(verdict='support', confidence=.87, visible_cues=['paint_pattern'], quality_flags=[],
                     reason='paint', query_frame='q', candidate_frame='c')
        mock = MockResponse(json.dumps({'choices': [{'message': {'content': json.dumps(value)}}]}).encode())
        with patch.object(server, 'BACKEND', 'vlm_hybrid'), patch.object(server, 'urlopen', return_value=mock) as http:
            self.assertEqual(value, server.structured_vlm(dict(query=q, candidate=c, model_version='qwen2.5vl:7b', budget_ms=2800)))
            http.assert_called_once()
            args, kwargs = http.call_args
            self.assertLessEqual(kwargs['timeout'], 2.8)
            prompt = json.loads(args[0].data)['messages'][0]['content'][0]['text']
            self.assertNotRegex(prompt, r'\d+\.\d+')
            self.assertIn('uninformative', prompt)


if __name__ == "__main__":
    unittest.main(verbosity=2)
