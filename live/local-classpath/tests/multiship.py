"""Local 4:1 camera replay through the real FusionEngine, with CPU YOLO and an oracle control.

Run from a Python environment containing onnxruntime, NumPy, Pillow and OpenCV.
Supply --jar pointing to the base fast-slow.jar, --jdk pointing to JDK 17, and
--out pointing to a writable evidence directory. Use --reuse to re-score cached
detections after changing the tracker. Requires the unpacked USVTrack dataset.
"""
import argparse
from collections import Counter, defaultdict
import csv
from decimal import Decimal
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


HERE = Path(__file__).resolve().parent
LIVE = HERE.parents[1]
DESKTOP = Path.home() / "Desktop/716-flink"
DATA = DESKTOP / "usingdataset/USVTrack"
CLIPS = ("06*/04_clip086", "09*/01_clip043", "11*/01_clip064", "11*/02_clip065")
STRIDE = 4


def clip_files(clip):
    files = sorted((clip / "img1").glob("*.jpg"), key=lambda p: Decimal(p.stem))
    times = [int(Decimal(p.stem) * 1_000_000) for p in files]
    if not times or any(t >= u for t, u in zip(times, times[1:])):
        raise ValueError(f"Invalid camera timestamps in {clip}")
    return files, times


def detect(root, weights, out):
    import onnxruntime as ort
    sys.path.insert(0, str(LIVE / "job"))
    from fastslow_camera import CameraDetector
    digest = sha256(weights.read_bytes()).hexdigest()
    detector = CameraDetector(dict(cameraDetectorModel=str(weights), cameraDetectorSha256=digest,
                                   frames=str(root), mediaMode="live",
                                   cameraConfidence=.40, cameraNmsIou=.45, cameraDetectorThreads=4))
    out.mkdir(parents=True, exist_ok=True)
    (out / "detector.json").write_text(json.dumps(dict(model=weights.name, sha256=digest,
            onnxruntime=ort.__version__, provider="CPUExecutionProvider", confidence=.40, nms=.45,
            stride=STRIDE, phase=1), indent=2), encoding="utf-8")
    for pattern in CLIPS:
        clip = next(root.glob(pattern))
        files, times = clip_files(clip)
        with (out / (clip.name + ".yolo.jsonl")).open("w", encoding="utf-8") as sink:
            for i in range(0, len(files), STRIDE):
                ref = dict(frameIndex=i+1, path=files[i].relative_to(root).as_posix(),
                           sha256=sha256(files[i].read_bytes()).hexdigest())
                _, boxes, _ = detector.measured(ref)
                sink.write(json.dumps(dict(frame=i+1, timeUs=times[i], digest=ref["sha256"], boxes=boxes))+"\n")
        print(clip.name, "YOLO measurements", len(range(0, len(files), STRIDE)), flush=True)


def annotations(clip):
    gt = defaultdict(dict)
    with (clip / 'gt/gt.txt').open(encoding='utf-8-sig') as source:
        for row in csv.reader(source):
            frame, label = map(int, row[:2])
            x, y, w, h = map(float, row[2:6])
            if label in gt[frame] or min(w,h) <= 0:
                raise ValueError(f"bad annotation in {clip}: {row}")
            gt[frame][label] = [x, y, x+w, y+h]
    return gt


def iou(a, b):
    area = max(0, min(a[2], b[2])-max(a[0], b[0])) * max(0, min(a[3], b[3])-max(a[1], b[1]))
    return area / ((a[2]-a[0])*(a[3]-a[1]) + (b[2]-b[0])*(b[3]-b[1]) - area) if area else 0.


def associate(gt, tracks):
    # Exact maximum-cardinality one-to-one matching. Break ties by maximum total IoU.
    # At most six labels in these clips so a bitmask DP is sufficient.
    labels = sorted(gt)
    states = {0: (0., [])}
    for j, obj in enumerate(tracks):
        old = list(states.items())
        for k, key in enumerate(labels):
            score = iou(gt[key], obj["box"])
            if score < .5:
                continue
            bit = 1 << k
            for used, (total, pairs) in old:
                if used & bit:
                    continue
                new = used | bit
                if new not in states or states[new][0] < total + score:
                    states[new] = (total + score, pairs + [(key, j)])
    return max(states.values(), key=lambda v: (len(v[1]), v[0]))[1]


def score(rows, gt, coast):
    counts = Counter()
    previous, switch, duplicates = {}, [], []
    owners, assignments = defaultdict(set), defaultdict(set)
    owner_runs = defaultdict(list)
    internal = {}
    for frame in rows:
        n = frame['frame']
        if not coast and not frame['measured']:
            continue
        labels = gt.get(n, {})
        counts["frames"] += 1
        counts["annotated"] += len(labels)
        counts["multiGtFrames"] += len(labels) >= 2
        counts["overlapGtFrames"] += any(iou(a, b) > 0 for i,a in labels.items() for j,b in labels.items() if i<j)
        objects = [o for o in frame["objects"] if coast or o["measured"]]
        pairs = associate(labels, objects)
        counts["matched"] += len(pairs)
        counts["multiMatchedFrames"] += len(pairs) >= 2
        counts["outputBoxes"] += len(objects)
        counts["duplicateOutputFrames"] += any(v>1 for v in Counter(
                o["number"] for o in objects if o["number"]).values())
        numbered = {}
        for label, j in pairs:
            obs = objects[j]
            number = obs["number"]
            counts["internalSwitches"] += label in internal and internal[label] != obs["track"]
            internal[label] = obs["track"]
            if not number:
                continue
            counts["numbered"] += 1
            if number in numbered:
                duplicates.append(dict(frame=n, labels=[numbered[number], label], number=number))
            numbered[number] = label
            if label in previous and previous[label][1] != number:
                switch.append(dict(frame=n, gt=label, previousFrame=previous[label][0],
                                   old=previous[label][1], new=number))
            previous[label] = (n, number)
            owners[number].add(label)
            assignments[label].add(number)
            history = owner_runs[number]
            if not history or history[-1]['gt'] != label:
                history.append(dict(gt=label, start=n, startUs=frame['timeUs'], observations=0))
            history[-1].update(end=n, endUs=frame['timeUs'], observations=history[-1]['observations']+1,
                               spanMs=(frame['timeUs']-history[-1]['startUs'])/1000)
        counts["multiNumberedFrames"] += sum(bool(objects[j]["number"]) for _, j in pairs) >= 2
    return dict(**counts, switches=len(switch), switchEvents=switch, duplicateEvents=duplicates,
                sharedAcrossGT={k:sorted(v) for k,v in owners.items() if len(v)>1},
                sharedRuns={k:owner_runs[k] for k,v in owners.items() if len(v)>1},
                idsPerGT={k:sorted(v) for k,v in assignments.items()})


def replay(args, cp, scratch, clip):
    gt = annotations(clip)
    files, times = clip_files(clip)
    detections = [json.loads(line) for line in (args.out/(clip.name+'.yolo.jsonl')).read_text().splitlines()]
    if [d['frame'] for d in detections] != list(range(1, len(files)+1, STRIDE)):
        raise ValueError(f"Missing or duplicate detections: {clip}")
    yolo = {r['frame']:r for r in detections}
    with tempfile.TemporaryDirectory(dir=scratch) as tmp:
        media = Path(tmp)
        for n, r in yolo.items():
            data = files[n-1].read_bytes()
            if sha256(data).hexdigest() != r['digest'] or times[n-1] != r['timeUs']:
                raise ValueError(f"Camera mismatch at {clip}/{n}")
            (media / (r['digest'] + '.jpg')).write_bytes(data)
        results = {}
        modes=['legacy','yolo','oracle']
        if args.takeover:
            modes.append('takeover')
        for mode in modes:
            restart=len(times)//2 if mode=='takeover' else 0
            last_anchor=None
            source, target = media/'input.jsonl', args.out/(clip.name+'.'+mode+'.tracks.jsonl')
            with source.open('w', encoding='utf-8') as writer:
                for n, t in enumerate(times, 1):
                    info = yolo.get(n, {})
                    boxes = info.get("boxes", [])
                    if mode == 'oracle' and info:
                        # Strip IDs; detection order follows geometry, not annotation ID.
                        boxes = [b+[.99] for b in sorted(gt.get(n, {}).values())]
                    # Only four-frame detections were cached. Following expiry,
                    # use the first available real sample after each 240 ms interval.
                    lag=max(0,4_000_000-(t-times[restart-1])) if restart and n>=restart else 0
                    bridge=500_000<=lag<1_800_000
                    drop=lag>=1_800_000 or bridge and (not info or last_anchor is not None and t-last_anchor<240_000)
                    if bridge and not drop:
                        last_anchor=t
                    writer.write(json.dumps(dict(frame=n, timeUs=t, measured=bool(info) and not drop,
                                                 restore=n==restart,dropped=drop,bridge=bridge,
                                                 digest=info.get("digest"), boxes=boxes))+"\n")
            subprocess.run([args.jdk / 'bin/java', '-cp', cp, 'cn.ship716.nav.fusion.LiveMultiShipReplay',
                            clip.name, media, source, target, "yolo" if restart else mode], check=True)
            rows = [json.loads(line) for line in target.read_text().splitlines()]
            if [d["frame"] for d in rows] != list(range(1, len(files)+1)):
                raise AssertionError("Missing or duplicate frames")
            results[mode] = dict(measured=score(rows,gt,False), visible=score(rows,gt,True),
                                 relinkNominations=rows[-1]["relinkNominations"])
            if restart:
                results[mode].update(restore=restart,dropped=sum(bool(r.get("dropped")) for r in rows))
            s = results[mode]["measured"]
            print(clip.name, mode, "measured", s["matched"], "/", s["annotated"],
                  "IDSW", s["switches"], "duplicates", len(s["duplicateEvents"]),
                  "shared", s["sharedAcrossGT"], flush=True)
        return results


def report(results, out):
    lines = [
        "# 真实多船片段的身份连续性核验",
        "",
        f"本地 FusionEngine 源码 SHA-256 前 12 位为 `{results['hashes']['FusionEngine.java'][:12]}`。"
        "每个片段独立开始，使用原始相机时间戳，首帧起每四帧实检一次。"
        "同一份本机 CPU YOLO11n 输出分别进入默认配置和新版在线配置。"
        "另用原始 GT 框替代检测，去除身份标签并按坐标排序，独立评估跟踪器。",
        "",
        "所有组都通过 Java FusionEngine 逐帧回放。两组旧新对照使用同一版代码，"
        "旧组使用 FusionConfig 默认值，新组开启 liveIdentityTracking，设置 0.8 秒外推及 30 秒重连。"
        "各组均无乱序等待和雷达配对等待。"
        "新版每次实检都校验 liveIdentityMediaRoot 对应的原图可读，裁图仍受尺寸、边缘和置信度条件约束。",
        "",
        "## 实检帧",
        "",
        "| 航段与片段 | 配置 | 同屏多船 / 实检帧 | 匹配 / GT 框 | 有公开编号 | 多船同时有编号帧 | 同帧重号帧 | 内部换轨 | 公开换号 |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    modes = dict(legacy="默认 YOLO", yolo="新版 YOLO", oracle="新版 GT 框")
    if all("takeover" in clip for clip in results["clips"].values()):
        modes["takeover"]="模拟接管"
        lines.insert(lines.index("## 实检帧"),
                     "模拟接管组在各片段中点序列化并恢复融合状态，模拟 4 秒初始积压，"
                     "丢弃过期输入，桥接期从已缓存的实检帧中按至少 240 毫秒间隔取样。未实停节点。\n")
    totals = defaultdict(Counter)
    incidents = []

    def row(name, mode, s):
        lines.append(f"| {name} | {modes[mode]} | {s['multiGtFrames']} / {s['frames']} | "
                     f"{s['matched']} / {s['annotated']} | {s['numbered']} | {s['multiNumberedFrames']} | "
                     f"{s['duplicateOutputFrames']} | {s['internalSwitches']} | {s['switches']} |")

    for pattern in CLIPS:
        name = pattern.replace("*", "")
        for mode in modes:
            s = results["clips"][pattern.split("/")[1]][mode]["measured"]
            row(name, mode, s)
            totals[mode].update({k:v for k,v in s.items() if isinstance(v, int)})
            for number, history in s["sharedRuns"].items():
                for old, new in zip(history, history[1:]):
                    incidents.append(f"- {name}，{modes[mode]}，公开编号 #{number} 由 GT{old['gt']} 转配 GT{new['gt']}。"
                                     f"新匹配为第 {new['start']} 至 {new['end']} 帧，共 {new['observations']} 次，"
                                     f"首末相隔 {new['spanMs']/1000:.3f} 秒。")
    for mode in modes:
        row("合计", mode, totals[mode])
    lines.extend([
        "",
        "## 跨时间的同号异船",
        "",
        *incidents,
        "",
        "## 核对口径",
        "",
        "- 每帧在 IoU ≥ 0.5 的边上求最大匹配数，平局取总 IoU 最高的一对一分配。"
        "逐 GT 目标比较先后匹配到的公开正整数编号。无框及待确认期间跨过空档，之后编号有变化计一次换号。"
        "内部换轨按目标的原始 track ID 计算。比较换号时应同时看公开编号覆盖量。",
        "- 同帧重号统计当前显示的多个框拥有相同公开正整数编号。"
        "同一个编号跨时段匹配不同 GT 单列。一个大检测框同时覆盖两条船时，一对一评测最多把它分给一艘，"
        "因此同帧重号为零仍可能出现错误关联。首末相隔时间包含可能的未匹配空档。",
        "- 单独检验视觉快道，未输入雷达、相机背景位移或大模型回执，未启动 Flink。"
        "结果无法代表真实动态抽帧、主备接管或慢道纠正后的作业表现。",
        "- `multiship.json` 中 measured 为实检框口径，visible 加入短时外推。"
        "同目录保留逐次 YOLO 输出与三组逐帧结果。本地脚本已自动清理临时图像和编译文件，"
        "本测试未产生 Flink 检查点或 KV。",
        "",
    ])
    (out / '多船核验.md').write_text('\n'.join(lines), encoding='utf-8')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--jdk', type=Path, required=True)
    parser.add_argument('--jar', type=Path, required=True)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--data', type=Path, default=DATA)
    parser.add_argument('--model', type=Path)
    parser.add_argument('--reuse', action='store_true')
    parser.add_argument('--takeover',action='store_true',help="Also simulate a 4 s backlog at each clip midpoint")
    args = parser.parse_args()
    if not args.reuse:
        weights = args.model or next((DESKTOP/'部署相关代码').glob('03_*/03_*/models/maritime_yolo11n_640.onnx'))
        detect(args.data, weights, args.out)
    src = HERE.parent / 'src'
    contract = LIVE.parent / 'desktop/00_common_contracts/src/main/java/cn/ship716/nav/contract/FusionConfig.java'
    sources = [contract, src/'FusionEngine.java', src/'LiveHullAppearance.java', HERE/'LiveMultiShipReplay.java']
    results = dict(detector=json.loads((args.out/'detector.json').read_text()),
                   hashes={p.name:sha256(p.read_bytes()).hexdigest() for p in [*sources, args.jar]}, clips={})
    with tempfile.TemporaryDirectory(dir=args.out) as scratch:
        subprocess.run([args.jdk / 'bin/javac', '-encoding', 'UTF-8', '-proc:none', '--release', '17',
                        '-cp', args.jar, '-d', scratch, *sources], check=True)
        cp = scratch + os.pathsep + str(args.jar)
        for pattern in CLIPS:
            clip = next(args.data.glob(pattern))
            results['clips'][clip.name] = replay(args, cp, scratch, clip)
            (args.out/'multiship.json').write_text(json.dumps(results, indent=2), encoding='utf-8')
    report(results, args.out)


if __name__ == "__main__":
    main()
