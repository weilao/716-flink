"""Observe placements for one Flink job. Resource IDs come from the deployment."""
import collections
import copy
import json
import threading
import time
from urllib.request import ProxyHandler, build_opener
from gpu_reserve import RESERVE_CARDS


VERTICES = {"detector": "In-process camera YOLO11n", "decoder": "In-process vLLM desktop visual evidence"}
ROLES = {
    "detector-76": "检测节点 .76", "detector-77": "检测节点 .77", "detector-73": "检测节点 .73",
    **{f"decoder-{i}": f".189 · RTX 3090 #{i}" for i in range(4)},
    **{role: ".189 · RTX A6000 #"+role.split("-")[1] for role in RESERVE_CARDS},
}


class Placements:
    def __init__(self, job_id, rest, roles=None, stop_tm=None):
        self.job_id = job_id
        self.rest = rest.rstrip("/")
        self.opener = build_opener(ProxyHandler({}))
        self.roles = dict(roles or ROLES)
        self.stop_tm = stop_tm
        self.gpu_monitor = False
        self.gpus = {}
        self.gpu_at = 0.
        self.seen = set()
        self.owners = {}
        self.pending = set()
        self.events = collections.deque(maxlen=64)
        self.lock = threading.RLock()
        self.poll_lock = threading.Lock()
        self.state = self.format("UNKNOWN", {}, {}, False)

    def read(self, path):
        with self.opener.open(self.rest + path, timeout=3) as r:
            return json.load(r)

    def event(self, message):
        self.events.appendleft({"time": int(time.time()*1000), "message": message})

    def format(self, job_state, registered, placements, fresh):
        groups = {group: [] for group in VERTICES}
        extras = []
        for role, label in self.roles.items():
            lane = role.split("-")[0]
            tasks = [t for t in placements.get(lane, []) if t["resource"] == role]
            tm = registered.get(role)
            if not fresh:
                status = "unknown"
            elif tm is None:
                status = "offline" if role in self.seen else "unregistered"
            elif tasks and job_state in ("FAILED", "CANCELED", "FINISHED", "SUSPENDED"):
                status = "failed" if any(t["status"] == "FAILED" for t in tasks) else "ended"
            elif any(t["status"] == "RUNNING" for t in tasks):
                status = "running"
            elif tasks and (job_state == "RESTARTING" or any(t["status"] in ("FAILED","CANCELING","CANCELED") for t in tasks)):
                status = "restarting"
            elif tasks:
                status = "initializing"
            elif tm.get("freeSlots", 0) >= 1:
                status = "standby"
            else:
                status = "occupied"
            gpu = self.gpus.get(role) if time.monotonic()-self.gpu_at < 30 else None
            if self.gpu_monitor and lane=="decoder" and status=="unregistered" and gpu:
                status="admitting" if gpu["eligible"] else "waiting_memory"
            if self.gpu_monitor and lane=="decoder" and status=="standby":
                if gpu is None:
                    status="unknown"
                elif not gpu["eligible"]:
                    status="capacity"
            groups[lane].append(dict(id=role, title=label, state=status, tasks=tasks,
                                     gpu=gpu,pending=role in self.pending, canStop=False))
        for lane, rows in groups.items():
            for row in rows:
                row["canStop"] = bool(self.stop_tm and job_state=="RUNNING" and row["state"]=="running"
                                      and not row["pending"] and any(r["state"]=="standby" for r in rows))
            extras.extend(dict(lane=lane, **t) for t in placements.get(lane, []) if t["resource"] not in self.roles)
        return dict(jobId=self.job_id, jobState=job_state, fresh=fresh, observedAt=int(time.time()*1000),
                    groups=groups, otherPlacements=extras, events=list(self.events))

    def poll(self):
        with self.poll_lock:
            try:
                path = "/jobs/" + (self.job_id or "")
                job = self.read(path) if self.job_id else {"state":"IDLE","vertices":[]}
                registered = {t["id"]: t for t in self.read("/taskmanagers")["taskmanagers"]}
                placements = {}
                for lane, name in (VERTICES.items() if self.job_id else ()):
                    vertex = next(v for v in job["vertices"] if name in v["name"])
                    detail = self.read(path + "/vertices/" + vertex["id"])
                    placements[lane] = [dict(subtask=t["subtask"], resource=t.get("taskmanager-id"),
                                             status=t["status"], attempt=t["attempt"], start=t["start-time"])
                                        for t in detail["subtasks"] if t.get("taskmanager-id") not in (None,"","(unassigned)")]
                with self.lock:
                    for role in self.roles:
                        if role in self.seen and role not in registered and self.state["fresh"]:
                            old = self.card(role)
                            if old["state"] != "offline":
                                self.event(role + " 已离开 JobManager 注册表")
                        if role not in registered:
                            self.pending.discard(role)
                    self.seen.update(registered)
                    for lane, tasks in placements.items():
                        for t in tasks:
                            if t["status"] != "RUNNING":
                                continue
                            key = (lane, t["subtask"])
                            new = (t["resource"], t["attempt"])
                            old = self.owners.get(key)
                            if old and old != new:
                                self.event(f"{lane}[{key[1]}] {old[0]} #{old[1]} → {new[0]} #{new[1]} RUNNING")
                            self.owners[key] = new
                    self.state = self.format(job["state"], registered, placements, True)
            except Exception as exc:
                with self.lock:
                    self.state = self.format("UNKNOWN", {}, {}, False)
                    self.state["error"] = "REST 状态暂不可用 · " + type(exc).__name__
            return self.snapshot()

    def card(self, role):
        return next(c for c in self.state["groups"][role.split("-")[0]] if c["id"] == role)

    def snapshot(self):
        with self.lock:
            return copy.deepcopy(self.state)

    def stop(self, role, job_id, attempt, start):
        self.poll()
        with self.lock:
            if role not in self.roles or self.job_id != job_id:
                raise ValueError("作业或资源已变更")
            card = self.card(role)
            if not card["canStop"] or role in self.pending or not any(
                t["status"]=="RUNNING" and (t["attempt"], t["start"])==(attempt, start) for t in card["tasks"]
            ):
                raise ValueError("当前放置与页面不符，或没有已注册的空闲备用节点")
            self.pending.add(role)
            card.update(pending=True, canStop=False)
        try:
            self.stop_tm(role)
        except Exception:
            with self.lock:
                self.pending.discard(role)
                self.event(role + " 停止操作失败")
            raise
        with self.lock:
            self.event(role + " 已发送 SIGTERM，等待 Flink 观测")

    def watch(self, done):
        while not done.is_set():
            self.poll()
            done.wait(1)
