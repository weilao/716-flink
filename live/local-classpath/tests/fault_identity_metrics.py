"""Score clip030 live public identities and fault windows without altering evidence.

python fault_identity_metrics.py EVIDENCE_ROOT [--output new-report.json] [--window-ms 2000]
EVIDENCE_ROOT may hold one run or several experiment/replicate subfolders.
"""
import argparse
from collections import Counter, defaultdict
import json
import math
from pathlib import Path

from identity_metrics import DEFAULT_GT, FRAMES, ground_truth, iou, latency, public_id


METHOD = {
    "matching": "原始直播帧按 GT 匹配。IoU≥0.5，每帧取 IoU 最大的一框，同分优先实测。补丁只填缺失延迟，不追溯改号。",
    "identity": "匹配的公开编号跨失配和待确认连续比较。未发号不记作 IDSW。多发号分别统计匹配目标使用的额外编号及全场出现的非 #1 编号。",
    "boxes": "measured 只用实测框，withCoast 同时计入有效预测框。两个主口径分母均为全航段，抽帧和缺帧可产生 FN。onInferenceFrames 只统计实际推理帧。",
    "limitations": "08 航段只有一艘标注船，1421 条标注覆盖 1517 帧中的 1421 帧。未标注帧上的框单列，也计入 FP。多余框和无标注框不能直接认定为虚假船舶，不能据此验证多船误并。",
    "recovery": "按故障前最近、恢复后最早的已匹配公开号比较，同时列出紧邻匹配是否尚未发号。无匹配、无公开号、缺恢复证据均不计为保持。恢复后以 firstDetectionFrame 优先，其次 firstDetectionMs 或 runningMs。仅 confirmedMs 不证明已接管。窗口按观测端时间，只有帧号时用相机时钟。decoder 的快道连续性不证明模型已续算。",
}


def lines(path):
    if path.exists():
        with path.open(encoding="utf-8-sig") as stream:
            for line in stream:
                if line.strip():
                    yield json.loads(line)


def read_frames(folder):
    by_frame = {}
    for row in lines(folder / "frames.jsonl"):
        frame = row["frame"]
        if frame in by_frame or not 1 <= frame <= FRAMES:
            raise ValueError(f"repeated or invalid frame {frame}")
        by_frame[frame] = row
    if not by_frame:
        raise ValueError("empty frame log")
    eof = folder / "feed-eof.json"
    if eof.exists():
        marker = json.loads(eof.read_text(encoding="utf-8-sig"))
        if marker.get("clip", "clip030") != "clip030" or marker.get("lastFrameIndex") != FRAMES:
            raise ValueError("expected complete clip030 source")
    elif max(by_frame) != FRAMES:
        raise ValueError("no end marker or final frame")
    for event in lines(folder / "patches.jsonl"):
        for patch in event.get("framePatches", [event]):
            target = by_frame.get(patch["frame"])
            if target is not None and target.get("fastLatencyMs") is None:
                target["fastLatencyMs"] = patch.get("changes", patch).get("fastLatencyMs")
    return [by_frame[k] for k in sorted(by_frame)]


def inferred(row):
    return (row.get("inferenceMs") or 0) > 0


def score_boxes(frames, gt, include_coast):
    hits, fp, unlabeled, inferred_fp = {}, 0, 0, 0
    runs = []
    on_inference = {row["frame"] for row in frames if inferred(row)}
    for row in frames:
        frame = row["frame"]
        count, best, rank = 0, None, (0., False)
        for obj in row["objects"]:
            measured = bool(obj.get("visionObserved"))
            if obj.get("visualState") == "LOST" or not (include_coast or measured):
                continue
            box = obj.get("measuredBox" if measured else "predictedBox")
            if not box:
                continue
            if len(box) != 4 or not all(map(math.isfinite, box)) or box[2] <= box[0] or box[3] <= box[1]:
                raise ValueError(f"invalid box in frame {frame}")
            count += 1
            if frame in gt:
                score = (iou(gt[frame], box), measured)
                if score[0] >= .5 and score > rank:
                    best, rank = obj, score
        extras = count - int(best is not None)
        fp += extras
        if frame not in gt:
            unlabeled += extras
        if frame in on_inference:
            inferred_fp += extras
        if best is None:
            continue
        number = public_id(best)
        hits[frame] = dict(frame=frame, publicId=number, trackletId=best.get("trackletId"),
                           measured=rank[1], iou=round(rank[0], 4))
        if number is not None:
            if not runs or runs[-1]["id"] != number:
                runs.append(dict(id=number, first=frame, count=0))
            runs[-1].update(last=frame, count=runs[-1]["count"]+1)
    ids = sorted({r["id"] for r in runs})
    actual = len(hits.keys() & on_inference)
    return dict(tp=len(hits), fp=fp, fn=len(gt)-len(hits), fpOnUnlabeled=unlabeled,
                onInferenceFrames=dict(tp=actual, fp=inferred_fp, fn=len(gt.keys() & on_inference)-actual),
                idSwitch=max(0, len(runs)-1), publicIds=ids, publicIdRuns=runs,
                extraIdCount=max(0, len(ids)-1), unknown=sum(h["publicId"] is None for h in hits.values()),
                id1Frames=sum(h["publicId"] == 1 for h in hits.values())), hits


def window(frames, fault, after, width, next_ms=None):
    # Use observer time around the fault. If only a frame number is available,
    # count elapsed camera time from that actual frame, never assume fixed FPS.
    key = "firstDetectionFrame" if after else "frame"
    stamp_key = ("firstDetectionMs" if fault.get("firstDetectionMs") is not None
                 else "runningMs") if after else "requestedMs"
    stamp, index = fault.get(stamp_key), fault.get(key)
    if after and index is not None:
        first = next((r for r in frames if r["frame"] >= index), None)
        if first and first.get("ms") is not None:
            stamp, stamp_key = first["ms"], key
    clock = "ms"
    if stamp is None or not any(f.get("ms") is not None for f in frames):
        if index is None:
            return None, []
        anchor = next((r for r in frames if r["frame"] == index), None)
        if not anchor or anchor.get("eventTimeUs") is None:
            return None, []
        stamp, stamp_key = anchor["eventTimeUs"], key
        clock, width = "eventTimeUs", width * 1000
    rows = []
    for row in frames if after else reversed(frames):
        t = row.get(clock)
        if t is None or not 0 <= (t-stamp if after else stamp-t) <= width:
            continue
        if index is not None and (row["frame"] < index if after else row["frame"] > index):
            continue
        if after and row.get("ms") is not None:
            if next_ms is not None and row["ms"] >= next_ms:
                continue
            if fault.get("requestedMs") is not None and row["ms"] < fault["requestedMs"]:
                continue
        rows.append(row["frame"])
    return stamp_key, rows


def edge(bound, hits, gt):
    anchor, rows = bound
    matches = [hits[f] for f in rows if f in hits]
    numbered = next((m for m in matches if m["publicId"] is not None), None)
    return dict(anchor=anchor, frames=len(rows), annotated=sum(f in gt for f in rows),
                matches=len(matches), closest=matches[0] if matches else None, numbered=numbered)


def compare(before, after):
    if not before["anchor"] or not after["anchor"]:
        return "missingEvidence"
    if not before["matches"] or not after["matches"]:
        return "noMatch"
    if not before["numbered"] or not after["numbered"]:
        return "unnumbered"
    return "kept" if before["numbered"]["publicId"] == after["numbered"]["publicId"] else "changed"


def score_run(folder, gt, width):
    frames = read_frames(folder)
    published = [{public_id(obj) for obj in row["objects"]} - {None} for row in frames]
    ids = set.union(*published)
    inferred_count = sum(map(inferred, frames))
    result = dict(frames=len(frames), missingFrames=FRAMES-len(frames), inferred=inferred_count,
                  publicIds=sorted(ids), nonId1=sorted(ids-{1}), multiIdFrames=sum(len(s)>1 for s in published),
                  fastLatencyMs=latency(row.get("fastLatencyMs") for row in frames), faults=[])
    matches = {}
    for mode in ("measured", "withCoast"):
        result[mode], matches[mode] = score_boxes(frames, gt, mode == "withCoast")
    faults = list(lines(folder / "faults.jsonl"))
    for fault in faults:
        requested = fault.get("requestedMs")
        next_ms = min((f["requestedMs"] for f in faults if requested is not None
                       and f.get("requestedMs") is not None and f["requestedMs"] > requested), default=None)
        detail = dict(fault)
        for marker in ("confirmedMs", "runningMs", "firstDetectionMs"):
            end = fault.get(marker)
            detail["to"+marker[0].upper()+marker[1:]] = end-requested if (
                requested is not None and end is not None and end >= requested) else None
        before = window(frames, fault, False, width)
        after = window(frames, fault, True, width, next_ms)
        for mode, hits in matches.items():
            left, right = edge(before, hits, gt), edge(after, hits, gt)
            detail[mode] = dict(before=left, after=right, result=compare(left, right))
        result["faults"].append(detail)
    return result


def aggregate(runs):
    result = dict(runs=len(runs), missingFrames=sum(r["missingFrames"] for r in runs),
                  runsWithNonId1=sum(bool(r["nonId1"]) for r in runs),
                  multiIdFrames=sum(r["multiIdFrames"] for r in runs), lanes={})
    for mode in ("measured", "withCoast"):
        totals = Counter()
        for r in runs:
            totals.update({k:r[mode][k] for k in ("tp", "fp", "fn", "fpOnUnlabeled", "idSwitch",
                                                "extraIdCount", "unknown", "id1Frames")})
        result[mode] = dict(totals, runsWithIdSwitch=sum(r[mode]["idSwitch"] > 0 for r in runs))
    lanes = defaultdict(list)
    for run in runs:
        for fault in run["faults"]:
            lanes[fault.get("lane") or "unknown"].append(fault)
    for name, events in lanes.items():
        stats = result["lanes"][name] = dict(faults=len(events),
            ownerChanged=sum(1 for e in events if e.get("oldOwner") and e.get("newOwner")
                             and e["oldOwner"] != e["newOwner"]))
        for duration in ("toConfirmedMs", "toRunningMs", "toFirstDetectionMs"):
            stats[duration] = latency(e[duration] for e in events)
        for mode in ("measured", "withCoast"):
            counts = Counter(e[mode]["result"] for e in events)
            n = counts["kept"] + counts["changed"]
            stats[mode] = {k:counts[k] for k in ("kept","changed","noMatch","unnumbered","missingEvidence")}
            stats[mode].update(comparable=n, keptPct=round(100*counts["kept"]/n, 2) if n else None)
            for side in ("before","after"):
                windows = [e[mode][side] for e in events if e[mode][side]["anchor"]]
                stats[mode][side] = dict(noMatch=sum(not x["matches"] for x in windows),
                    closestUnnumbered=sum(1 for x in windows if x["closest"] and x["closest"]["publicId"] is None))
    return result


def summary(root, gt, width):
    groups, runs, skipped = defaultdict(list), {}, []
    folders = {p.parent for name in ("frames.jsonl","faults.jsonl") for p in root.rglob(name)}
    for folder in sorted(folders):
        relative = folder.relative_to(root)
        try:
            details = score_run(folder, gt, width)
        except (ValueError, KeyError, OSError) as exc:
            skipped.append(dict(run=relative.as_posix(), reason=str(exc)))
            continue
        runs[relative.as_posix()] = details
        groups[relative.parent.as_posix()].append(details)
    return dict(method=METHOD, windowMs=width, gtFrames=len(gt), runs=runs, skipped=skipped,
                groups={name:aggregate(group) for name,group in groups.items()})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--gt", type=Path, default=DEFAULT_GT)
    parser.add_argument("--window-ms", type=int, default=2000)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.window_ms <= 0 or not args.root.is_dir():
        parser.error("expected a positive window and an evidence directory")
    report = summary(args.root, ground_truth(args.gt), args.window_ms)
    if not report["runs"]:
        parser.error(f"No usable clip030 logs found. {report['skipped']}")
    body = json.dumps(report, ensure_ascii=False, allow_nan=False, indent=2)
    if args.output:
        with args.output.open("x", encoding="utf-8") as out:
            out.write(body+"\n")
        print(args.output, len(report["runs"]), "runs,", len(report["skipped"]), "skipped")
    else:
        print(body)
