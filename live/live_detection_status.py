"""Add one measured detector recovery entry to the existing live hardware timeline."""
import json
import time
import urllib.request
from pathlib import Path

def observe_detection(life, hardware):
    job=None
    announced=set()
    first_raw={}
    vertex=None
    while True:
        time.sleep(1)
        try:
            s=life.snap()
            if job!=s.get("jobId"):
                job=s.get("jobId");announced.clear();first_raw.clear();vertex=None
            if s.get("phase")!="RUNNING" or not job:continue
            h=hardware.snapshot()
            if not h.get("fresh") or h.get("jobId")!=job:continue
            for card in h["groups"]["detector"]:
                for task in card["tasks"]:
                    sub,attempt=task["subtask"],task["attempt"]
                    key=(card["id"],sub,attempt)
                    if task["status"]!="RUNNING" or card["state"]!="running" or attempt<1 or key in announced:continue
                    with urllib.request.urlopen("http://127.0.0.1:19754/api/live/state",timeout=2) as response:
                        state=json.load(response)
                    raw=state.get("latestRaw");frames=state.get("frames")
                    if state.get("runId")!=s["runId"] or not raw or not frames:continue
                    floor=first_raw.setdefault(key,raw["index"])
                    if frames[-1]["frame"]<floor:continue
                    path="/jobs/"+job
                    if vertex is None:
                        vertex=next(v["id"] for v in hardware.read(path)["vertices"] if "In-process camera YOLO11n" in v["name"])
                    metrics=path+"/vertices/"+vertex+"/subtasks/"+str(sub)+"/metrics"
                    available=[m["id"] for m in hardware.read(metrics)]
                    split=any(m.endswith(".liveFramesAgeRejected") for m in available)
                    lastId=next(m for m in available if m.endswith(".liveLastInferredFrame"))
                    last=int(hardware.read(metrics+"?get="+lastId)[0]["value"])
                    if last<floor:continue
                    if split:
                        gate=next(v["id"] for v in hardware.read(path)["vertices"] if "Live sampling and pairing" in v["name"])
                        metrics=path+"/vertices/"+gate+"/subtasks/0/metrics"
                        available=[m["id"] for m in hardware.read(metrics)]
                    second="liveFramesCatchupDropped" if any(m.endswith(".liveFramesCatchupDropped") for m in available) else "liveFramesSuperseded"
                    ids=[m for m in available if m.split(".")[-1] in ("liveFramesExpired",second)]
                    if len(ids)!=2:continue
                    vals={v["id"].split(".")[-1]:int(v["value"]) for v in hardware.read(metrics+"?get="+",".join(ids))}
                    adaptive=second=="liveFramesCatchupDropped"
                    with hardware.lock:
                        if hardware.job_id==job and hardware.owners.get(("detector",sub))==(card["id"],attempt):
                            label="追赶档跳过" if adaptive else "被更新帧替换"
                            hardware.event(f"{card['id']} 接管后已输出第 {frames[-1]['frame']} 帧检测；本次执行累计跳过过期帧 {vals['liveFramesExpired']}，{label} {vals[second]}")
                            announced.add(key)
        except (OSError,ValueError,KeyError,TypeError,StopIteration):
            continue
