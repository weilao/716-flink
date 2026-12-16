"""Run-scoped observations for the live dashboard. Never block the Kafka readers."""
import json
import re
from http.client import HTTPException
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler

READ_ERRORS = (OSError, HTTPException, ValueError, KeyError, TypeError, StopIteration)


class Takeovers:
    def __init__(self):
        self.owners = {}
        self.departed = {}
        self.last = None
        self.observed = 0

    def sample(self, snapshot):
        now = snapshot["observedAt"]
        if now <= self.observed:
            return
        self.observed = now
        for lane in ("detector", "decoder"):
            cards = snapshot["groups"].get(lane, [])
            absent = {c["id"] for c in cards if c["state"] in
                      ("offline", "unregistered", "waiting_memory", "admitting")}
            for key, (role, _) in self.owners.items():
                if key[0] == lane and role in absent:
                    self.departed.setdefault(key, now)
            for card in cards:
                if card["state"] != "running":
                    continue
                for task in card["tasks"]:
                    if task["status"] != "RUNNING":
                        continue
                    key = (lane, task["subtask"])
                    current = (card["id"], task["attempt"])
                    prior = self.owners.get(key)
                    start = self.departed.pop(key, None)
                    if (prior and current[0] != prior[0] and current[1] > prior[1]
                            and start is not None and now > start):
                        self.last = dict(lane=lane, source=prior[0], target=current[0],
                                         durationMs=now-start, observedAt=now)
                    self.owners[key] = current


class FlowMonitor:
    def __init__(self, cfg):
        self.run = cfg["runId"]
        self.coordinator = cfg.get("liveAdaptiveSampling") and cfg.get("liveCoordinator")
        self.catchup_stride = int(cfg.get("liveCatchupStride", 4))
        self.opener = build_opener(ProxyHandler({}))
        self.job = None
        self.takeovers = Takeovers()
        self.metrics_url = None
        self.previous = None

    def read(self, url):
        with self.opener.open(url, timeout=1) as response:
            return json.load(response)

    def sampling(self):
        base = "http://127.0.0.1:17481/jobs/" + self.job
        if not self.metrics_url:
            vertex = next(v["id"] for v in self.read(base)["vertices"]
                          if "Live sampling and pairing" in v["name"])
            url = base + "/vertices/" + vertex + "/subtasks/0/metrics"
            names = ("liveBaseStride", "liveFramesCatchupDropped", "liveFramesExpired")
            ids = [m["id"] for m in self.read(url) if m["id"].split(".")[-1] in names + ("liveFramesBridged", "liveBridgeIntervalUs")]
            if not set(names).issubset(i.split(".")[-1] for i in ids):
                return {}
            self.metrics_url = url + "?" + urlencode({"get": ",".join(ids)}, safe=",")
        metrics = {m["id"].split(".")[-1]: int(m["value"]) for m in self.read(self.metrics_url)}
        stride = metrics["liveBaseStride"]
        current = (metrics["liveFramesCatchupDropped"], metrics["liveFramesExpired"], metrics.get("liveFramesBridged", 0))
        prev, self.previous = self.previous, current
        if stride < 1:
            return {}
        result = dict(baseStride=stride)
        if prev is not None and all(x >= y for x, y in zip(current, prev)):
            result.update(catchupDropped=current[0]-prev[0], expired=current[1]-prev[1],
                          catchupStride=max(stride, self.catchup_stride))
            if metrics.get("liveBridgeIntervalUs", 0) > 0:
                result.update(bridged=current[2]-prev[2], bridgeIntervalUs=metrics["liveBridgeIntervalUs"])
        return result

    def sample(self):
        # Read only structured placements. The text ledger also contains earlier jobs.
        h = self.read("http://127.0.0.1:42634/api/hardware")
        session = h["session"]
        jid = h.get("jobId")
        if (not h.get("fresh") or session.get("runId") != self.run or
                jid != session.get("jobId") or not re.fullmatch("[a-f0-9]{32}", jid or "")):
            self.previous = None
            return {}
        if jid != self.job:
            self.job = jid
            self.previous = self.metrics_url = None
            self.takeovers = Takeovers()
        self.takeovers.sample(h)
        data = dict(available=True, lastTakeover=self.takeovers.last,
                    switching=sorted({lane for lane, _ in self.takeovers.departed}))
        if self.coordinator:
            try:
                data.update(self.sampling())
            except READ_ERRORS:
                self.previous = self.metrics_url = None
        return data

    def watch(self, publish, closing):
        while not closing.is_set():
            try:
                data = self.sample()
            except READ_ERRORS:
                self.previous = None
                data = {}
            publish(data)
            closing.wait(1)
