"""Index the immutable JPEGs used by desktop replay and compute the report trigger baseline."""
import argparse
import hashlib
import json
from decimal import Decimal
from pathlib import Path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("root",type=Path,help="Common root mounted as frames and photoDirectory")
    parser.add_argument("output",type=Path)
    parser.add_argument("clips",nargs="+",help="Clip directories relative to root, in replay order")
    parser.add_argument("--report-every-frames",type=int,default=1)
    args = parser.parse_args()
    if args.report_every_frames < 1:
        parser.error("--report-every-frames must be positive")
    root = args.root.resolve(strict=True)
    manifest = {"schema":"camera-frames/1", "clips":{}, "radar":{}, "reportEveryFrames":args.report_every_frames,
                "expectedReportFrames":[]}
    for subdir in args.clips:
        clip = (root/subdir).resolve(strict=True)
        if not clip.is_relative_to(root) or clip.name in manifest["clips"]:
            raise ValueError("Clips must be distinct and inside root")
        rows={}
        manifest["clips"][clip.name]=rows
        sweeps,=list((clip/"radar").glob("*.csv"))
        manifest["radar"][clip.name]={"path":sweeps.relative_to(root).as_posix(),
                                      "sha256":hashlib.sha256(sweeps.read_bytes()).hexdigest()}
        frames=sorted((Decimal(p.stem),p) for p in (clip/"img1").glob("*.jpg"))
        if not frames:
            raise ValueError(f"Empty clip {clip.name}")
        for index,(ts,path) in enumerate(frames,1):
            scaled=ts*1_000_000
            micros=int(scaled)
            if micros != scaled:
                raise ValueError(f"Frame time is not an exact microsecond: {path}")
            rows[str(index)]={"frameIndex":index,"eventTimeUs":micros,"path":path.relative_to(root).as_posix(),
                              "sha256":hashlib.sha256(path.read_bytes()).hexdigest()}
            if (index-1)%args.report_every_frames==0:
                manifest["expectedReportFrames"].append({"clipId":clip.name,"frameIndex":index,"eventTimeUs":micros})
    with args.output.open("x",encoding="utf8") as dest:
        json.dump(manifest,dest,ensure_ascii=False,separators=(",",":"))
    print(len(manifest["clips"]),"clip(s),",sum(map(len,manifest["clips"].values())),"frames,",
          len(manifest["expectedReportFrames"]),"expected reports")


if __name__=="__main__":
    main()
