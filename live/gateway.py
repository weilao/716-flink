"""Loopback-only live gateway. Kafka supplies every displayed observation."""
import collections
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import re
import subprocess
import sys
import threading
import time
from urllib.parse import urlsplit

ROOT=Path(__file__).resolve().parent
DIGEST=re.compile(r"[a-f0-9]{64}\.jpg")


import os,signal
from preview_projection import Preview, WINDOW
from live_flow import FlowMonitor


class VisualReviews:
    """Join real model calls, agent proposals and owner receipts across Kafka topics."""
    def __init__(self, scope):
        self.scope=scope
        self.calls=collections.OrderedDict()
        self.decisions=collections.OrderedDict()

    @staticmethod
    def _row(table,key):
        row=table.setdefault(key,{})
        table.move_to_end(key)
        if len(table)>256:table.popitem(last=False)
        return row

    def record(self, request):
        row=self.calls[request]
        if 'workTs' not in row:return None
        decision=self.decisions.get((row.get('clipId'),row.get('reviewId')),{})
        if decision.get('attempt') and row.get('attempt') and decision['attempt']!=row['attempt']:
            return dict(row)
        record=dict(row,**{k:v for k,v in decision.items() if k!='attempt'})
        return record

    def snapshot(self):
        return [item for key in self.calls if (item:=self.record(key)) is not None]

    def model(self, data, ts, frame, note=None):
        key=data.get('requestId') or data.get('id')
        if not isinstance(key,str) or not key:return []
        if note is None:
            if data.get('workType')!='VISUAL':return []
            info=data.get('review') or {}
            if not isinstance(info,dict):return []
            row=self._row(self.calls,key)
            if 'workTs' in row:return []
            row.update(id=key,workTs=ts,workSeen=frame,reviewId=info.get('review_id'),clipId=info.get('clip_id'),
                       attempt=info.get('attempt_id'),candidate=info.get('candidate_track_id'),
                       historyOnly=info.get('history_only') is True,
                       triggerUs=info.get('trigger_us'),
                       targetId=info.get('target_id'),number=info.get('operator_number'),
                       trigger=info.get('trigger_frame') or frame,reason=info.get('reason') or data.get('phase'),
                       evidence=info.get('evidence_frame'),ageMs=info.get('evidence_age_ms'))
        else:
            row=self._row(self.calls,key)
            if 'replyTs' in row:return []
            row.update(replyTs=ts,replySeen=frame,reply=note)
        item=self.record(key)
        return [dict(kind='visual_review',item=item)] if item else []

    def outcome(self, kind, payload, ts, frame):
        receipt=payload.get('revisionReceipt') or payload
        command=kind=='receipts' or 'revisionReceipt' in payload
        raw=receipt if command else payload
        if (raw.get('scenarioId',raw.get('scenario_id',self.scope[0])),
                raw.get('runId',raw.get('run_id',self.scope[1])))!=self.scope:return []
        key=raw.get('commandId') if command else raw.get('review_id',raw.get('reviewId'))
        if not isinstance(key,str) or not key:return []
        clip=raw.get('clipId',raw.get('clip_id'))
        if not isinstance(clip,str) or not clip:return []
        rec=self._row(self.decisions,(clip,key))
        if command:
            state=str(raw.get('status','')).lower()
            if state not in ('applied','rejected','expired','rolled_back','waiting','duplicate'):return []
            if rec.get('status') not in (None,'waiting','duplicate') and state!='rolled_back':return []
            if rec.get('status')==state or state=='waiting' and 'status' in rec:return []
            if state=='rolled_back' and rec.get('status')=='applied':
                rec['appliedSeen']=rec.get('receiptSeen')
                rec['appliedTs']=rec.get('receiptTs')
            rec.update(status=state,receiptSeen=frame,receiptTs=ts,receiptUs=raw.get('emittedAtUs'))
        else:
            if not raw.get('executionStatus') and not raw.get('decision'):return []
            if rec.get('decisionTs',-1)>ts:return []
            rec.update(decision=raw.get('decision'),operation=raw.get('operation'),
                       attempt=raw.get('attempt_id'),selectedCandidate=raw.get('candidate_track_id'),
                       execution=raw.get('executionStatus'),decisionSeen=frame,decisionTs=ts)
        return [dict(kind='visual_review',item=self.record(request)) for request,row in self.calls.items()
                if row.get('reviewId')==key and row.get('clipId')==clip and 'workTs' in row]


class Situation:
    def __init__(self,cfg,*,defer_history=False):
        self.changed=threading.Condition()
        self.result_lock=threading.RLock()
        self.history_ready=threading.Event() if defer_history else None
        self.latest_raw=None
        self.raw_publish_times=collections.deque(maxlen=256)
        self.pending_raw=collections.OrderedDict()
        self.pending_tracks=collections.OrderedDict()
        self.flow={}
        self.raw_online=False
        self.preview=Preview(cfg)
        self.reviews=VisualReviews(self.preview.scope)
        self.events=collections.deque(maxlen=800)
        self.counts=collections.Counter()
        self.notes=collections.deque(maxlen=32)
        self.work_topic=cfg['workTopic']
        self.cursor=0
        self.last_seen=None
        self.connected=False

    def publish_locked(self, updates):
        for item in updates:
            self.cursor += 1
            self.events.append((self.cursor, item))
        if updates:
            self.changed.notify_all()

    def update_flow(self, sample):
        with self.changed:
            # Resend even unchanged samples so reconnects using Last-Event-ID
            # recover the panel without waiting for a change of detector stride.
            self.flow=sample
            self.publish_locked([dict(kind="flow",runId=self.preview.scope[1],flow=sample)])

    def match_time(self, key, stamp, raw):
        # Both observers run on the publisher's host. Match by identity, never by
        # the replay clock (which runs twice as fast at 2x) or by arrival order.
        incoming, other = ((self.pending_raw,self.pending_tracks) if raw
                           else (self.pending_tracks,self.pending_raw))
        prior=other.pop(key,None)
        if prior is not None:
            elapsed=prior-stamp if raw else stamp-prior
            return elapsed if elapsed>=0 else None
        incoming[key]=stamp
        if len(incoming)>WINDOW:
            incoming.popitem(last=False)
        return None

    def accept_raw(self, row):
        if row.get("topic")!="nav.image.v1" or row.get("journal")!="raw_frame":
            return
        data=row.get("data", {})
        if (data.get("runId")!=self.preview.scope[1] or not isinstance(data.get("clipId"),str)
                or not data["clipId"] or type(data.get("index")) is not int or data["index"]<1
                or type(data.get("time")) is not int or data["time"]<1
                or not isinstance(data.get("media"),str) or not DIGEST.fullmatch(data["media"])):
            return
        with self.changed:
            if self.latest_raw and data["index"]<=self.latest_raw["index"]:
                return
            self.latest_raw=dict(kind="raw_frame", **{k:data[k] for k in ("media","index","time","clipId","runId")})
            # Use Kafka producer timestamps even when the browser drops draws.
            published_ms=row.get("ts")
            latency=None
            times=self.raw_publish_times
            if type(published_ms) is int and published_ms>0:
                key=(data["clipId"],data["index"],data["time"],data["media"])
                latency=self.match_time(key,published_ms,True)
                if times and published_ms<times[-1]:
                    times.clear()
                times.append(published_ms)
                while published_ms-times[0]>2000:
                    times.popleft()
                span=published_ms-times[0]
                if span>=500:
                    self.latest_raw["sendFps"]=round((len(times)-1)*1000/span,1)
            else:
                times.clear()
            self.counts["rawFrames"]+=1
            self.raw_online=True
            self.publish_locked([self.latest_raw])
        if latency is not None:
            # The results observer can win the race during reconnect. Follow the
            # snapshot lock order, and never edit events already sent to clients.
            with self.result_lock,self.changed:
                frame=self.preview.frames.get(key[:2])
                if frame and (frame["eventTimeUs"],frame["image"])==key[2:]:
                    self.preview.frames[key[:2]]=dict(frame,fastLatencyMs=latency)
                    patch=dict(clipId=key[0],frame=key[1],eventTimeUs=key[2],
                               changes=dict(fastLatencyMs=latency))
                    self.publish_locked([dict(kind="patch",framePatches=[patch])])

    def accept(self,row):
        received_ms=time.time_ns()//1_000_000
        topic,kind,data=row["topic"],row["journal"],row["data"]
        with self.result_lock:
            self.last_seen=time.time()
            if topic=="nav.radar.v1":
                self.counts["sweeps"]+=1
                updates=self.preview.scan(data)
            elif kind=="tracks":
                updates=self.preview.frame(data)
                if updates:self.counts["frames"]+=1
            elif topic==self.work_topic:
                kind=data.get('kind')
                self.counts[kind]+=1
                if kind=='WORK':
                    updates=self.reviews.model(data,row['ts'],self.preview.last)
                elif kind=='VISUAL_REPLY':
                    content=data.get('content')
                    if isinstance(content,str):
                        try:content=json.loads(content)
                        except ValueError:content={}
                    if not isinstance(content,dict):content={}
                    note=dict(kind='model',id=data.get('requestId') or data.get('id'),ts=row['ts'],
                              verdict=content.get('verdict'),confidence=content.get('confidence'),tokens=data.get('generatedTokens'),
                              vesselType=content.get('vessel_type'),aspect=content.get('aspect'),
                              visibility=content.get('visibility'),cue=content.get('risk_cue'),
                              resultStatus=data.get('status'),error=bool(data.get('error')))
                    if any(n.get('id')==note['id'] for n in self.notes):return
                    self.notes.append(note)
                    updates=[note]+self.reviews.model(data,row['ts'],self.preview.last,note)
                else:return
            elif kind=='review_outcome':
                updates=self.reviews.outcome(kind,data,row['ts'],self.preview.last)
            elif kind in ('fast','slow','fa_reviews','receipts') or topic=='sink.entity.v2':
                source='entities' if topic=='sink.entity.v2' else kind
                self.counts[source]+=1
                updates=self.preview.event(source,data,defer_history=self.history_ready is not None)
                if source in ('fa_reviews','receipts') or data.get('revisionReceipt'):
                    updates+=self.reviews.outcome(source,data,row.get('ts',received_ms),self.preview.last)
                if self.history_ready is not None and self.preview.pending:
                    self.history_ready.set()
            else:return
            with self.changed:
                if kind=="tracks" and updates:
                    f=updates[0]["frame"]
                    key=(f["clipId"],f["frame"],f["eventTimeUs"],f["image"])
                    f["fastLatencyMs"]=self.match_time(key,received_ms,False)
                    f["flow"]=self.flow
                self.publish_locked(updates)

    def patch_history(self,closing):
        # The live observer and historical projection share mutable identities.
        # Serialize each bounded slice, never the whole replay window. A new
        # event can invalidate any pending frame before the next slice.
        while not closing.is_set():
            if not self.history_ready.wait(.25):continue
            with self.result_lock:
                updates=self.preview.drain_history()
                with self.changed:
                    self.publish_locked(updates)
                if not self.preview.pending:self.history_ready.clear()
            closing.wait(.001)

    def snapshot(self,n=300):
        with self.result_lock, self.changed:
            return dict(self.preview.snapshot(n),cursor=self.cursor,notes=list(self.notes),schema='desktop-live-v1',
                        visualReviews=self.reviews.snapshot(),
                        latestRaw=self.latest_raw,rawChannel=True,rawConnected=self.raw_online,flow=self.flow,
                        counts=dict(self.counts),connected=self.connected,lastKafkaAt=self.last_seen,runId=self.preview.scope[1])

def serve(root,cmd):
    cfg=json.loads((root/"job.json").read_bytes())
    if os.environ.get('LIVE_PREVIEW_STAGING')!='1':
        with (root/'weight-warm.log').open('ab') as log:
            subprocess.Popen([sys.executable,'-B',str(ROOT/'warm_model_pages.py'),str(root)],stdout=log,stderr=log)
    media=(Path(cfg["frames"])/"live-media").resolve(strict=True)
    state=Situation(cfg,defer_history=True)
    credit=root/"live-frame-credit" if cfg.get("liveMaxOutstandingFrames",0)>0 else None
    def observe(lane):
        return subprocess.Popen([*cmd,"observe",str(root/"job.json"),lane],stdout=subprocess.PIPE,text=True,encoding="utf-8")
    consumer=observe("results")
    closing=threading.Event()
    threading.Thread(target=state.patch_history,args=(closing,),
                     name="live-history-patches",daemon=True).start()
    if cfg.get("mediaMode")=="live":
        threading.Thread(target=FlowMonitor(cfg).watch,args=(state.update_flow,closing),
                         name="live-flow-monitor",daemon=True).start()
    raw_process=[None]
    def read_raw():
        while not closing.is_set():
            child=observe("raw")
            raw_process[0]=child
            try:
                for line in child.stdout:
                    if closing.is_set():break
                    state.accept_raw(json.loads(line))
            except (ValueError,OSError) as error:
                print("Raw camera observer:",error,file=sys.stderr,flush=True)
            finally:
                child.terminate();child.wait();child.stdout.close()
                with state.changed:state.raw_online=False
            closing.wait(1)
    threading.Thread(target=read_raw,name="raw-camera-input",daemon=True).start()
    class Handler(BaseHTTPRequestHandler):
        protocol_version="HTTP/1.1"
        def log_message(self,*args): pass
        def response(self,body,kind,cache="no-store"):
            self.send_response(200)
            for key,value in (("Content-Type",kind),("Content-Length",str(len(body))),("Cache-Control",cache),
                              ("X-Content-Type-Options","nosniff")): self.send_header(key,value)
            self.end_headers()
            self.wfile.write(body)
        def do_GET(self):
            path=urlsplit(self.path).path
            try:
                if path=="/":
                    html=(ROOT/"live.html").read_bytes().replace(b'data-pool="console"',b'data-pool="media"',1)
                    self.response(html,"text/html; charset=utf-8")
                elif path=="/api/live/state":
                    snap=state.snapshot(1)
                    self.response(json.dumps(snap,ensure_ascii=False).encode(),"application/json; charset=utf-8")
                elif path=="/api/live/time":
                    self.response(json.dumps({"serverMs":time.time_ns()/1e6}).encode(),"application/json")
                elif path.startswith("/api/frames/") and DIGEST.fullmatch(path[12:]):
                    target=(media/path[12:]).resolve(strict=True)
                    if target.parent!=media: return self.send_error(404)
                    self.response(target.read_bytes(),"image/jpeg","private,max-age=86400,immutable")
                elif path=="/api/live/stream":
                    self.stream()
                else: self.send_error(404)
            except FileNotFoundError: self.send_error(404)
            except (BrokenPipeError,ConnectionResetError,TimeoutError): pass
        def stream(self):
            last=self.headers.get("Last-Event-ID","")
            cursor=int(last) if last.isdecimal() else -1
            self.connection.settimeout(15)
            self.send_response(200)
            self.send_header("Content-Type","text/event-stream")
            self.send_header("Cache-Control","no-store")
            self.send_header("Connection","close")
            self.end_headers()
            while True:
                with state.changed:
                    if cursor==state.cursor: state.changed.wait(5)
                    floor=state.events[0][0] if state.events else 1
                    snapshot_required=cursor<floor-1 or cursor>state.cursor
                    rows=[] if snapshot_required else [x for x in state.events if x[0]>cursor]
                if snapshot_required:
                    snapshot=state.snapshot()
                    rows=[(snapshot['cursor'],{"kind":"snapshot",**snapshot})]
                for cursor,obj in rows:
                    wire=json.dumps(obj,separators=(",",":"),ensure_ascii=False)
                    self.wfile.write(f"id: {cursor}\ndata: {wire}\n\n".encode())
                if not rows: self.wfile.write(b": heartbeat\n\n")
                self.wfile.flush()

    stage=os.environ.get('LIVE_PREVIEW_STAGING')=='1'
    published=threading.Event()
    if not stage:published.set()
    server=ThreadingHTTPServer(('127.0.0.1',19755 if stage else cfg['livePort']),Handler)
    if stage:
        def promote(_sig,_frame):
            nonlocal server
            if published.is_set():return
            primary=ThreadingHTTPServer(('127.0.0.1',cfg['livePort']),Handler)
            threading.Thread(target=primary.serve_forever,daemon=True).start()
            old=server;server=primary;published.set()
            def retire():
                old.shutdown();old.server_close()
            threading.Thread(target=retire,daemon=True).start()
        signal.signal(signal.SIGUSR1,promote)
    high=int(credit.read_text().strip()) if credit and credit.exists() else 0
    threading.Thread(target=server.serve_forever,daemon=True).start()
    try:
        for line in consumer.stdout:
            row=json.loads(line)
            state.connected=True
            state.accept(row)
            if credit and published.is_set() and state.preview.last>high:
                high=state.preview.last
                temp=credit.with_suffix(".part")
                temp.write_text(str(high))
                temp.replace(credit)
        raise RuntimeError(f"Kafka observer exited: {consumer.wait()}")
    finally:
        closing.set()
        if raw_process[0] is not None and raw_process[0].poll() is None:
            raw_process[0].terminate()
        server.shutdown()
        consumer.terminate()


if __name__=="__main__": serve(Path(sys.argv[1]),sys.argv[2:])
