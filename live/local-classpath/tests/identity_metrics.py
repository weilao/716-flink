"""Score complete live 12_clip030 runs against its single annotated vessel.

Usage: python identity_metrics.py PATH_TO_EVIDENCE [--gt PATH_TO_GT_TXT]
Labels are the original frame labels. A late identity revision is not backdated.
"""
import argparse
from collections import Counter
import csv
import json
import math
from pathlib import Path
import re
from statistics import median


DEFAULT_GT = Path.home() / "Desktop/716-flink/usingdataset/USVTrack/08_20221128_1431_苏州连续航段A/12_clip030/gt/gt.txt"
FRAMES = 1517


def ground_truth(path):
    boxes = {}
    with path.open(encoding="utf-8-sig") as source:
        for row in csv.reader(source):
            if not row:
                continue
            frame = int(row[0])
            x, y, w, h = map(float, row[2:6])
            if row[1] != "1" or frame in boxes or not 1 <= frame <= FRAMES or min(w, h) <= 0:
                raise ValueError(f"Expected one annotated vessel in clip030, invalid row {row}")
            boxes[frame] = (x, y, x + w, y + h)
    if len(boxes) != 1421:
        raise ValueError(f"Expected 1421 annotations, found {len(boxes)}")
    return boxes


def iou(gt, box):
    if not box:
        return 0.
    a, b, c, d = gt
    x, y, u, v = box
    overlap = max(0., min(c, u) - max(a, x)) * max(0., min(d, v) - max(b, y))
    return overlap / ((c - a) * (d - b) + (u - x) * (v - y) - overlap) if overlap else 0.


def public_id(obj):
    match = re.fullmatch(r"(?:船\s*)?#\s*(\d+)", obj.get("label") or "")
    return int(match[1]) if match else None


def matches(frames, gt, include_coast):
    labels, tracks, runs = Counter(), set(), []
    measured = 0
    matched = []
    for row in frames:
        frame = row["frame"]
        if frame not in gt:
            continue
        best, best_score = None, (0., False)
        for obj in row["objects"]:
            observed = bool(obj.get("visionObserved"))
            if not observed and not include_coast:
                continue
            box = obj.get("measuredBox" if observed else "predictedBox")
            score = (iou(gt[frame], box), observed)
            if score[0] >= .5 and score > best_score:
                best, best_score = obj, score
        if best is None:
            continue
        matched.append(frame)
        measured += best_score[1]
        labels[best.get("label") or "unknown"] += 1
        if best.get("trackletId"):
            tracks.add(best["trackletId"])
        ship = public_id(best)
        if ship is None:
            continue
        # Missing matches and tentative labels do not reset the last observed public ID.
        if not runs or runs[-1]["id"] != ship:
            runs.append(dict(id=ship, first=frame, last=frame, count=0))
        runs[-1]["last"] = frame
        runs[-1]["count"] += 1
    id1 = sum(s["count"] for s in runs if s["id"] == 1)
    known = sum(s["count"] for s in runs)
    return dict(matched=len(matched), noMatch=len(gt) - len(matched), measured=measured,
                firstMatch=matched[0] if matched else None, lastMatch=matched[-1] if matched else None,
                idSwitch=max(0, len(runs) - 1), publicIds=sorted({s["id"] for s in runs}),
                id1Frames=id1, id1CoverageGtPct=round(100 * id1 / len(gt), 3),
                id1CoverageMatchedPct=round(100 * id1 / len(matched), 3) if matched else None,
                unknown=len(matched) - known, labels=labels, trackCount=len(tracks),
                trackIds=sorted(tracks), publicIdRuns=runs)


def latency(samples):
    values = sorted(x for x in samples if x is not None and math.isfinite(x) and x >= 0)
    return dict(n=len(values), p50=median(values) if values else None,
                p95=values[math.ceil(.95 * len(values)) - 1] if values else None)


def evaluate(frames, gt):
    skipped = increased = increased_frames = compared = loss = loss_frames = 0
    skip_renumbered = active_miss = 0
    prior_seen = {}
    invalid_prediction = 0
    previous = {}
    for row in frames:
        current = {o["trackletId"]: o for o in row["objects"] if o.get("trackletId")}
        for track,obj in current.items():
            if obj.get("visionObserved"):
                prior_seen[track] = row["eventTimeUs"]
            elif (obj.get("predictedBox") and track in prior_seen and
                  row["eventTimeUs"] - prior_seen[track] > 800_000):
                invalid_prediction += 1
            if row["status"] == "ok" and track in previous and not obj.get("visionObserved"):
                active_miss += int(obj.get("missed", 0) > previous[track].get("missed", 0))
        if row["status"] == "skipped":
            skipped += 1
            lost = False
            previous_increases = increased
            for track in current.keys() & previous.keys():
                obj, prior = current[track], previous[track]
                if obj.get("missed") is not None and prior.get("missed") is not None:
                    increased += obj["missed"] > prior["missed"]
                    compared += 1
                if public_id(prior) is not None and public_id(obj) is None:
                    loss += 1
                    lost = True
                if public_id(prior) is not None and public_id(obj) is not None and public_id(prior) != public_id(obj):
                    skip_renumbered += 1
            loss_frames += lost
            increased_frames += increased > previous_increases
        previous = current
    objects = [o for f in frames for o in f["objects"]]
    actual = [f for f in frames if f.get("inferenceMs", 0) and f["inferenceMs"] > 0]
    return dict(frames=len(frames), firstFrame=frames[0]["frame"], lastFrame=frames[-1]["frame"],
                gtFrames=len(gt), inferredFrames=len(actual), skippedFrames=skipped,
                skipTrackComparisons=compared, skipMissedIncrements=increased,
                skipMissedIncrementFrames=increased_frames,
                skipPublicToUnknown=loss, skipPublicToUnknownFrames=loss_frames,
                skipPublicNumberChanges=skip_renumbered, realMissIncrements=active_miss,
                predictionsOlderThan800Ms=invalid_prediction,
                publicIds=sorted({public_id(o) for o in objects} - {None}),
                trackCount=len({o.get("trackletId") for o in objects} - {None}),
                labels=Counter(o.get("label") or "unknown" for o in objects),
                states=Counter(o.get("visualState") or o.get("observationState") or "unspecified" for o in objects),
                fastLatencyMs=latency(f.get("fastLatencyMs") for f in frames),
                inferenceMs=latency(f["inferenceMs"] for f in actual),
                measured=matches(frames, gt, False), withCoast=matches(frames, gt, True))


def summary(root, gt):
    phases = sorted(p.name for p in root.iterdir() if p.is_dir() and any(p.glob('*/run.json')))
    result = {**{key: {} for key in phases}, "skipped": [],
              "method": "Live labels, IoU>=0.5, best per GT frame, measured first on ties. "
                        "ID switches span gaps and unknowns. Skip counters compare adjacent same-track rows. "
                        "Only latency can be filled from patches. P50 median, P95 nearest rank."}
    for phase in phases:
        for folder in sorted((root / phase).glob("*")):
            if not folder.name.isdecimal() or not folder.is_dir():
                continue
            try:
                lines = (folder / "frames.jsonl").read_text(encoding="utf-8-sig").splitlines()
                rows = sorted((json.loads(line) for line in lines if line.strip()), key=lambda f: f["frame"])
                if [f["frame"] for f in rows] != list(range(1, FRAMES + 1)):
                    raise ValueError(f"expected unique frames 1..{FRAMES}, got {len(rows)} rows")
                patches = folder / "patches.jsonl"
                if patches.exists():
                    for line in patches.read_text(encoding="utf-8-sig").splitlines():
                        if not line.strip():
                            continue
                        patch = json.loads(line)
                        if patch.get("fastLatencyMs") is not None and 1 <= patch["frame"] <= FRAMES:
                            row = rows[patch["frame"] - 1]
                            if row.get("fastLatencyMs") is None:
                                row["fastLatencyMs"] = patch["fastLatencyMs"]
                details = evaluate(rows, gt)
                metrics = folder / 'metrics.jsonl'
                if metrics.is_file():
                    polls = [json.loads(line) for line in metrics.read_bytes().splitlines() if line.strip()]
                    details.update(detectors=sorted({r['owner'] for r in polls if r.get('owner')}),
                                   maxBoosted=max((int(r['metrics'].get('liveFramesQualityBoosted',0))
                                                   for r in polls),default=0))
                details['modelReplies'] = sum(' model ' in line for line in
                        folder.with_suffix('.log').read_text(encoding='utf8').splitlines()) if folder.with_suffix('.log').is_file() else None
                result[phase][folder.name] = details
            except (ValueError, FileNotFoundError, KeyError) as exc:
                result["skipped"].append({"run": f"{phase}/{folder.name}", "reason": str(exc)})
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--gt", type=Path, default=DEFAULT_GT)
    args = parser.parse_args()
    report = summary(args.root, ground_truth(args.gt))
    destination = args.root / "identity_metrics.json"
    destination.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf8")
    print(destination, {k:len(group) for k,group in report.items() if k != "method"})
