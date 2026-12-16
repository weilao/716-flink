"""Minimal synthetic fixtures for live public-ID and outage scoring."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from fault_identity_metrics import compare, edge, score_boxes, summary, window


BOX = [0, 0, 30, 20]


def frame(index, number=1, coast=False):
    item = dict(visionObserved=not coast, label=f"船 #{number}" if number else "待确认")
    item["predictedBox" if coast else "measuredBox"] = BOX
    return dict(frame=index, eventTimeUs=index*40_000, ms=index*40, objects=[item],
                inferenceMs=0 if coast else 112)


class ScoreTest(unittest.TestCase):
    def test_one_match_per_annotation_and_switch_spanning_tentative_frame(self):
        gt = {k: BOX for k in (1, 2, 3, 4, 5)}
        rows = [frame(1), frame(2, coast=True), frame(3, None), frame(5, 2), frame(6)]
        rows[0]["objects"].insert(0, frame(1, 3, coast=True)["objects"][0])
        measured, _ = score_boxes(rows, gt, False)
        coast, hits = score_boxes(rows, gt, True)
        self.assertEqual((measured["tp"], measured["fp"], measured["fn"]), (3, 1, 2))
        self.assertEqual((coast["tp"], coast["fp"], coast["fn"]), (4, 2, 1))
        self.assertEqual(coast["fpOnUnlabeled"], 1)
        self.assertEqual(hits[1]["publicId"], 1)
        self.assertEqual(coast["idSwitch"], 1)
        self.assertEqual(coast["extraIdCount"], 1)

    def test_wall_clock_or_frame_only_anchor(self):
        gt = {k: BOX for k in (1, 2, 4, 5)}
        rows = [frame(1), frame(2, None), frame(3), frame(4, 2), frame(5)]
        _, hits = score_boxes(rows, gt, True)
        fault = dict(frame=1, firstDetectionFrame=2)
        before = edge(window(rows, fault, False, 25), hits, gt)
        def result(anchor, **kwargs):
            return compare(before, edge(window(rows, anchor, True, 25, **kwargs), hits, gt))
        self.assertEqual(result(fault), "unnumbered")
        self.assertEqual(result(dict(confirmedMs=100)), "missingEvidence")
        self.assertEqual(result(dict(firstDetectionMs=120)), "noMatch")
        self.assertEqual(result(dict(runningMs=160)), "changed")
        self.assertEqual(result(dict(firstDetectionFrame=5)), "kept")
        self.assertEqual(result(dict(runningMs=200), next_ms=199), "noMatch")

    def test_grouped_faults_and_late_patches(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            for i in (1, 2):
                folder = root/"trial"/str(i)
                folder.mkdir(parents=True)
                def write(name, rows):
                    (folder / name).write_text("".join(json.dumps(x)+"\n" for x in rows), encoding="utf8")
                write("frames.jsonl", [frame(1), frame(1517, i)])
                write("patches.jsonl", [dict(frame=1517, labels=["船 #9"], fastLatencyMs=500)])
                write("faults.jsonl", [dict(lane="detector", frame=1, firstDetectionFrame=1517),
                                       dict(lane="decoder", requestedMs=42, confirmedMs=87)])
            report = summary(root, {1:BOX,1517:BOX}, 2000)
            detector = report["groups"]["trial"]["lanes"]["detector"]["measured"]
            self.assertEqual((detector["kept"],detector["changed"]), (1, 1))
            decoder = report["groups"]["trial"]["lanes"]["decoder"]["withCoast"]
            self.assertEqual(decoder["missingEvidence"], 2)
            self.assertIsNone(decoder["keptPct"])
            self.assertEqual(report["runs"]["trial/1"]["fastLatencyMs"]["p50"], 500)
            self.assertEqual(report["runs"]["trial/1"]["publicIds"], [1])


if __name__ == "__main__":
    unittest.main()
