"""Run the four-clip USVTrack input regression on a built fast-slow release.

python corridor_check.py DATASET DESKTOP_PROJECT SOURCE_OF_FAST_SLOW_JAR FLINK_LIB_DIR NEW_OUTPUT

DESKTOP_PROJECT is the 03_功能代码 directory. The fast-slow jar should have the generated
python/ sibling made by build_fast_slow.py. The interpreter needs the detector dependencies.
"""
import argparse
import gzip
import hashlib
import itertools
import json
import os
from pathlib import Path
import subprocess
import sys


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ("dataset","desktop","jar","flink_lib","out"):
        parser.add_argument(name,type=Path)
    args=parser.parse_args()
    data,desktop,jar,lib,out=(getattr(args,n).resolve() for n in ("dataset","desktop","jar","flink_lib","out"))
    out.mkdir(parents=True,exist_ok=False)
    here=Path(__file__).resolve().parent
    clips=sorted(next(data.glob("06_*")).glob("*_clip*"))
    assert len(clips)==4
    manifest=out/"section06-frames.json"
    subprocess.run([sys.executable,"-B",str(here.parent/"prepare_frames.py"),str(data),str(manifest),
                    *[str(c.relative_to(data)) for c in clips],"--report-every-frames","100"],check=True)
    sys.path.insert(0,str(jar.parent/"python"))
    from fastslow_camera import CameraDetector
    model,=desktop.glob("03_*/models/maritime_yolo11n_640.onnx")
    sha=hashlib.sha256(model.read_bytes()).hexdigest()
    detect=CameraDetector(dict(frames=str(data),cameraDetectorModel=str(model),cameraDetectorSha256=sha,cameraDetectorThreads=2))
    original,=desktop.glob("03_*/detect_server.py")
    sys.path.insert(0,str(original.parent))
    os.environ.update(DETECT_MODE="onnx",DETECT_MODEL=str(model),DETECT_CACHE="0",ORT_THREADS="2")
    import detect_server
    matched=0
    groups=json.loads(manifest.read_bytes())["clips"]
    with (out/"section06-detections.jsonl").open("x",encoding="utf8") as f:
        for clip,rows in groups.items():
            for i in range(1,len(rows)+1):
                ref=rows[str(i)];req={"frame":ref}
                if i>1:req["previous"]=rows[str(i-1)]
                row=json.loads(detect.infer(json.dumps(req)))
                if row["status"]!="ok":raise ValueError(ref)
                if clip=="02_clip083":
                    baseline=detect_server._detect(dict(frame_ref=str(data/ref["path"]),frame_index=i,run_id="compare",
                                                         event_time_us=ref["eventTimeUs"]))
                    boxes=[[b[k] for k in ("x1","y1","x2","y2","confidence","class_id","class_name")] for b in baseline["boxes"]]
                    if boxes!=row["boxes"] or baseline.get("camera_motion")!=row["motion"]:raise AssertionError(ref)
                    matched+=1
                f.write(json.dumps(dict(clipId=clip,frameIndex=i,frameSha256=ref["sha256"],eventTimeUs=ref["eventTimeUs"],
                                        boxes=row["boxes"],motion=row["motion"]))+"\n")
    (out/"clip083-detector-parity.json").write_text(json.dumps(dict(modelSha256=sha,matchedDetectionAndMotion=matched)),encoding="utf8")
    classes=out/"classes";classes.mkdir()
    dist,=desktop.glob("05_*/target/*-shaded.jar")
    cp=os.pathsep.join(map(str,[classes,jar,lib/"*"]))
    subprocess.run(["javac","--release","17","-encoding","UTF-8","-cp",cp,"-d",str(classes),str(here/"DesktopCorridorCheck.java")],check=True)
    for mode in ("original","ordered","reordered","missing"):
        classpath=(str(dist)+os.pathsep+cp) if mode=="original" else cp
        with (out/f"section06-{mode}.log").open("xb") as log:
            subprocess.run(["java","-Xmx1600m","-Djava.awt.headless=true","-cp",classpath,
                            "org.example.marine.embedded.DesktopCorridorCheck",str(data),str(out),mode],
                           stdout=log,stderr=subprocess.STDOUT,check=True)
    def records(mode):
        with gzip.open(out/f"section06-{mode}.jsonl.gz","rt",encoding="utf8") as f:
            for line in f:yield json.loads(line)
    def canonical(event):
        if event:
            for track in event.get("payload",{}).get("tracks",[]):
                caps=track.get("snapshot",{}).get("capabilities")
                if caps is not None:
                    assert len(set(caps))==len(caps)
                    caps.sort()
        return event
    comparison={}
    for mode in ("ordered","reordered","missing"):
        equal=raw_diff=diff=0
        for a,b in itertools.zip_longest(records("original"),records(mode)):
            raw_diff+=a!=b
            if canonical(a)==canonical(b):equal+=1
            else:diff+=1
        comparison[mode]=dict(equalRows=equal,differentRows=diff,rowsDifferingBeforeSetNormalization=raw_diff,
                              unorderedJavaSetField="payload.tracks[].snapshot.capabilities[]")
    (out/"section06-comparison.json").write_text(json.dumps(comparison,indent=2),encoding="utf8")
    assert all(comparison[m]["differentRows"]==0 for m in ("ordered","reordered")),comparison
    print(comparison)


if __name__=="__main__":main()
