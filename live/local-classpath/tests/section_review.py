"""Regression for the four real section 06 clips. Annotations are only used in score().

Run detect, then motion before cn.ship716.nav.fusion.LiveSectionReplay (with arguments
SECTION OUT baseline|updated 2|4), finally score. Both classpaths use the same cached inputs.
"""
import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path
import sys
import multiship as m


def clips(root, clip030=False):
    if clip030:
        clip, = (p for p in root.glob("08*/12_clip030") if (p / "img1").is_dir())
        return [clip]
    found = sorted(x for x in root.glob("06*/*") if (x / "img1").is_dir())
    if len(found) != 4:
        raise ValueError("Expected the four clips from section 06")
    return found


def motion(root, out, stride, clip030=False):
    from PIL import Image
    sys.path.insert(0, str(m.LIVE / "job"))
    from camera_motion import motion_frame, estimate_background_motion
    index, estimates = 0, {}
    measured = set(map(int, (out / "measured.txt").read_text().splitlines())) if stride == 0 else None
    for clip in clips(root, clip030):
        paths, times = m.clip_files(clip)
        previous = None
        rows = (out / (clip.name + ".yolo.jsonl")).read_text(encoding="utf-8").splitlines()
        for i, (path, stamp, line) in enumerate(zip(paths, times, rows, strict=True), 1):
            index += 1
            row = json.loads(line)
            if i != row["frame"] or stamp != row["timeUs"]:
                raise ValueError(f"Wrong detection at {path}")
            if (index not in measured if measured is not None else i != 1 and index % stride):
                continue
            if row["digest"] != sha256(path.read_bytes()).hexdigest():
                raise ValueError(f"Frame content changed at {path}")
            with Image.open(path) as img:
                current = motion_frame(img.convert("RGB"))
            boxes = [box[:4] for box in row["boxes"]]
            if previous and 0 < stamp - previous[1] <= 500_000:
                value = estimate_background_motion(previous[2], current, boxes, previous[3])
                estimates[index] = value.as_dict(previous[0])
            previous = index, stamp, current, boxes
    if index != (1517 if clip030 else 943):
        raise ValueError("Unexpected input frame count")
    (out / f"motion-s{stride}.json").write_text(json.dumps(estimates, allow_nan=False), encoding="utf-8")
    print("stride", stride, "motion pairs", len(estimates), flush=True)


def score(root, out, clip030=False):
    lengths = [(clip, len(m.clip_files(clip)[0])) for clip in clips(root, clip030)]
    metrics = {}
    for f in sorted(out.glob("*-s[24].jsonl")):
        rows = [json.loads(x) for x in f.read_text(encoding="utf-8").splitlines()]
        events = [json.loads(x) for x in f.with_name(f.stem+"-reviews.jsonl").read_text(encoding="utf-8").splitlines()]
        if [row["frame"] for row in rows] != list(range(1, 1518 if clip030 else 944)):
            raise ValueError(f"Missing or repeated frame in {f}")
        result = dict(reasons=Counter(e["reason"] for e in events), frames=len(rows),
                      motionAccepted=sum(row.get("motion", False) for row in rows), clips={})
        offset = 0
        for clip, size in lengths:
            sub = rows[offset:offset+size]
            offset += size
            for n, row in enumerate(sub, 1):
                row.update(frame=n, timeUs=row["time"], objects=[o for o in row["objects"] if o.get("box")])
            gt = m.annotations(clip)
            result["clips"][clip.name] = dict(
                detected=m.score(sub, gt, False), displayed=m.score(sub, gt, True),
                framesWithNumber=sum(any(o["number"] for o in row["objects"]) for row in sub))
        metrics[f.stem] = result
        print(f.stem, result["motionAccepted"], dict(result["reasons"]))
        for clip, sub in result["clips"].items():
            d, v = sub["detected"], sub["displayed"]
            print(clip, "measured", d.get("numbered", 0), "/", d["matched"], d["idsPerGT"],
                  "all", v.get("numbered", 0), "/", v["matched"], "switches", v["switches"],
                  "shared", v["sharedAcrossGT"], "frames with number", sub["framesWithNumber"])
    (out / "metrics.json").write_text(json.dumps(metrics, indent=2, ensure_ascii=False), encoding="utf-8")


def inspect(out, java, classpath):
    """Use real cropped images and transport serialization. Never contact Kafka or a GPU."""
    import base64
    import io
    from http.server import ThreadingHTTPServer
    import os
    import subprocess
    import threading
    from types import SimpleNamespace
    from PIL import Image
    sys.path.insert(0, str(m.LIVE / "job"))
    import desktop_visual_kernel as kernel
    from desktop_visual_service import Calls
    kernel.ROOT, kernel.BACKEND = out.resolve() / "live-media", "vlm_hybrid"
    os.environ["VISUAL_VLM_MODEL"] = "qwen2.5vl:7b"
    files = sorted(out.glob("updated-s[24]-inspections.jsonl"))
    expected = [json.loads(line)["attemptId"] for f in files for line in f.read_text(encoding="utf-8").splitlines()]
    if not expected or len(expected) != len(set(expected)):
        raise AssertionError("missing or duplicate inspection IDs")
    files.extend(sorted(out.glob("updated-s[24]-relinks.jsonl")))
    sent = []
    comparisons = []

    def write(line):
        req = json.loads(line)
        review = req["evidence"]["live_review"]
        is_inspection = req["phase"] == "inspection"
        n = 2 if is_inspection else 1
        if (req["phase"] not in ("inspection","verdict") or len(req["imageJpegs"]) != n
                or len(set(req["imageSha256"])) != n or not review["trigger_frame"]
                or is_inspection and review["trigger_frame"] < review["evidence_frame"]):
            raise AssertionError("invalid model input")
        for blob in req["imageJpegs"]:
            with Image.open(io.BytesIO(base64.b64decode(blob, validate=True))) as img:
                if img.format != "JPEG":
                    raise AssertionError("not JPEG")
                img.verify()
        if is_inspection:
            sent.append(review)
            reply = dict(verdict="uncertain", confidence=0., vessel_type="unknown",
                         aspect="unknown", visibility="insufficient", risk_cue="unknown")
        else:
            comparisons.append(review)
            reply = dict(verdict="uninformative", confidence=None, visible_cues=[], quality_flags=[],
                         reason="insufficient_visible_detail")
        calls.pending.pop(req["requestId"]).set_result(dict(pid=0, content=json.dumps(reply)))

    calls = Calls.__new__(Calls)
    calls.lock, calls.failure, calls.pending, calls.scope = threading.Lock(), None, {}, ["loopback"]
    calls.lookup = lambda _: None
    calls.proc = SimpleNamespace(stdin=SimpleNamespace(write=write, flush=lambda: None))
    kernel.embedded_completion = calls.complete
    errors = []

    class CheckedHandler(kernel.Handler):
        def reply(self, status, body):
            if status != 200:
                errors.append((self.path, status))
            return super().reply(status, body)

    with ThreadingHTTPServer(("127.0.0.1", 0), CheckedHandler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            subprocess.run([java, "-XX:-UsePerfData", "-Dfile.encoding=UTF-8", "-ea", "-cp", classpath,
                            "org.example.marine.embedded.LiveInspectionCheck", str(server.server_port), *files],
                           check=True, timeout=120)
        finally:
            server.shutdown()
            thread.join()
    if errors:
        raise AssertionError(f"Visual interface errors {errors}")
    if Counter(r["attempt_id"] for r in sent) != Counter(expected):
        raise AssertionError("lost, duplicated or misattributed inspection request")
    print("Inspection calls", len(sent), "identity comparisons", len(comparisons))
    (out / "inspection-loopback.json").write_text(json.dumps(
        dict(mockModel=True, requests=sent, comparisons=comparisons), indent=2), encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["detect", "motion", "score", "inspect"])
    parser.add_argument("out", type=Path)
    parser.add_argument("--data", type=Path, default=m.DATA)
    parser.add_argument("--weights", type=Path)
    parser.add_argument("--java", default="java")
    parser.add_argument("--classpath")
    parser.add_argument("--clip030", action="store_true", help="Use a separate output directory for the section 08 control")
    args = parser.parse_args()
    if args.action == "detect":
        if not args.weights:
            parser.error("detect requires --weights")
        m.STRIDE = 1
        m.CLIPS = [p.relative_to(args.data).as_posix() for p in clips(args.data, args.clip030)]
        m.detect(args.data, args.weights, args.out)
    elif args.action == "motion":
        for step in ((4,) if args.clip030 else (4, 2)):
            motion(args.data, args.out, step, args.clip030)
    elif args.action == "inspect":
        if not args.classpath:
            parser.error("inspect requires --classpath")
        inspect(args.out, args.java, args.classpath)
    else:
        score(args.data, args.out, args.clip030)
