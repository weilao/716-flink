"""Offline clip030 identity regression. Never feeds GT identities or GT boxes into the tracker."""
import argparse
import json
import os
from pathlib import Path
from hashlib import sha256
import subprocess
import tempfile

import multiship as multi


def run(args):
    clip = next(args.data.glob("08*/12_clip030"))
    args.out.mkdir(exist_ok=True, parents=True)
    if not args.reuse:
        multi.STRIDE = 1
        multi.CLIPS = ["08*/12_clip030"]
        model = args.model or next((multi.DESKTOP/"部署相关代码").glob("03_*/03_*/models/maritime_yolo11n_640.onnx"))
        multi.detect(args.data, model, args.out)
    rows = [json.loads(s) for s in (args.out/"12_clip030.yolo.jsonl").read_bytes().splitlines()]
    files, times = multi.clip_files(clip)
    if len(files)!=1517 or len(rows)!=1517:
        raise ValueError("Expected all 1,517 camera inputs")
    gt = multi.annotations(clip)
    report = {}
    with tempfile.TemporaryDirectory(dir=args.out) as scratch:
        media = Path(scratch).resolve()
        specs = {"normal":0, "restart":449, "edge":489, "pan":289, "dense":0}
        if args.ttl:
            specs={"normal":0,"ttl450":450,"edge":489,"pan":289}
        if args.stride != 4:
            specs.pop("dense",None)
        for i, row in enumerate(rows):
            if row["frame"]!=i+1 or row["timeUs"]!=times[i]:
                raise ValueError("Out of order detection cache")
            data = files[i].read_bytes()
            if sha256(data).hexdigest()!=row["digest"]:
                raise ValueError("Camera digest mismatch")
            (media/(row["digest"]+".jpg")).write_bytes(data)
        cp = os.pathsep.join([str(args.classes),str(args.jar)])
        for name,start in specs.items():
            inp, target = media/"input.jsonl", args.out/(args.tag+"-"+name+".tracks.jsonl")
            with inp.open("w", encoding="utf-8") as sink:
                previous_us = None
                was_late = False
                expired_count = anchors = 0
                for row in rows:
                    n = row["frame"]
                    bridge = bool(start and start<=n<start+100)
                    sample = (n-start)%6==0 if bridge else (n-1)%args.stride==0 or name=="dense"
                    expired = False
                    if args.ttl and start and n>=start:
                        # Synthetic queue ages at takeover. No elapsed-time or throughput claim.
                        age = max(0,args.lag_ms - (row["timeUs"]-times[start-1])//1000)
                        expired = age>=1800
                        bridge = 500<=age<1800
                        if expired:
                            expired_count += 1
                            previous_us = None
                            sample = False
                        elif bridge:
                            sample = previous_us is None or row["timeUs"]-previous_us>=240000
                            anchors += int(sample)
                        elif was_late:
                            sample = True
                        was_late = age>=500
                    if sample:
                        previous_us = row["timeUs"]
                    item = dict(row, measured=sample, bridge=bridge, restore=n==start,
                                dropped=args.ttl and (expired or (bridge and not sample)),
                                boxes=row["boxes"] if sample else [])
                    print(json.dumps(item),file=sink)
            subprocess.run([args.jdk/"bin/java","-Dlive.test.memory="+str(args.memory),"-cp",cp,
                            "cn.ship716.nav.fusion.LiveMultiShipReplay", clip.name, media, inp,target,"yolo"],check=True)
            tracks = [json.loads(s) for s in target.read_bytes().splitlines()]
            if [r["frame"] for r in tracks] != list(range(1,1518)):
                raise ValueError("Incomplete replay")
            scores = {}
            for mode in ("measured","visible"):
                scores[mode] = multi.score(tracks,gt,mode=="visible")
            scores["ids"] = sorted({o["number"] for r in tracks for o in r["objects"] if o["number"]})
            scores["restore"] = start
            if args.ttl:
                scores.update(expired=expired_count,bridgeDetections=anchors,
                              dropped=sum(bool(r.get("dropped")) for r in tracks))
            scores["stride"] = 1 if name=="dense" else args.stride
            # Keep gaps visible even when switching to a permanent unknown ID
            # would make the public switch counter look perfect.
            pending = longest = 0
            for row in tracks:
                if not row["measured"]:
                    continue
                boxes = [o for o in row["objects"] if o["measured"]]
                for _, j in multi.associate(gt.get(row["frame"], {}), boxes):
                    pending = 0 if boxes[j]["number"] else pending+1
                    longest = max(longest, pending)
            scores["longestUnnumberedMatchedRun"] = longest
            scores["at"] = {str(n):[dict(id=o["number"],track=o["track"],measured=o["measured"])
                                 for o in tracks[n-1]["objects"]] for n in (441,449,481,501,517,551,633,1295)}
            report[name]=scores
            print(name,scores["ids"],*(tuple(scores[k][i] for i in ("numbered","matched","switches")) for k in
                                      ("measured","visible")),flush=True)
            (args.out/(args.tag+".json")).write_text(json.dumps(report,indent=2),encoding="utf-8")


if __name__ == "__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    for key in ("classes","jar","jdk","out"):
        parser.add_argument("--"+key,type=Path,required=True)
    parser.add_argument("--tag", default="result")
    parser.add_argument("--memory",type=int,default=30_000_000)
    parser.add_argument("--stride",type=int,choices=(4,7),default=4)
    parser.add_argument("--data",type=Path,default=multi.DATA)
    parser.add_argument("--reuse",action="store_true")
    parser.add_argument("--ttl",action="store_true",help="Simulate online expiry and omit dropped inputs from fusion")
    parser.add_argument("--lag-ms",type=int,default=4000)
    parser.add_argument("--model",type=Path)
    run(parser.parse_args())
