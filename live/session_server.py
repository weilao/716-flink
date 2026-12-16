import contextlib, fcntl, http.client, json, os, re, secrets, subprocess, sys, threading, time
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import urlopen
from live_detection_status import observe_detection
from lifecycle import ROOT,REST,Lifecycle,rest,clip_ended,detector_issue
from hardware import Placements,ROLES
from gpu_reserve import required_mib
from rejoin import Rejoins
roles=json.loads((ROOT/'pool.json').read_bytes())['roles']
gpus=json.loads((ROOT/'gpu-pool.json').read_bytes())
worker_key=(ROOT/'worker.secret').read_text().strip()
web_key=secrets.token_urlsafe(32)
rejoins=Rejoins(ROOT,roles)
nodes={};commands={};node_lock=threading.Lock()
def stop_worker(role):
    with node_lock:
        last=nodes.get(role)
        if not last or time.monotonic()-last[2]>12:raise ValueError('节点心跳过期')
        commands[role]=(last[1],time.monotonic()+10,life.snap()['runId'],'RUNNING')
hardware=Placements(None,REST,{role:ROLES[role] for role in roles},stop_worker)
hardware.gpu_monitor=True
life=Lifecycle(hardware,rejoins.decorate)
def reset_after_job(jid,rid):
    j=rest('/jobs/'+jid)
    if not j or j.get('state') not in ('CANCELED','FINISHED','FAILED','SUSPENDED') or j['name']!='716 desktop visual review cluster-live-demo|'+rid:raise RuntimeError('复位作业身份无效')
    tm={t['id']:t for t in rest('/taskmanagers')['taskmanagers']}
    touched=set()
    for v in j['vertices']:
        for t in rest('/jobs/'+jid+'/vertices/'+v['id'])['subtasks']:
            role=t.get('taskmanager-id')
            if role in roles and role in tm and tm[role]['freeSlots']==tm[role]['slotsNumber']:touched.add(role)
    deadline=time.monotonic()+100
    original={}
    while time.monotonic()<deadline:
        with node_lock:
            for role in touched-original.keys():
                last=nodes.get(role)
                if last and time.monotonic()-last[2]<12:
                    original[role]=last[1]
                    commands[role]=(last[1],time.monotonic()+15,rid,'STOPPING')
            changed=len(original)==len(touched) and all(nodes.get(role) and nodes[role][1]!=inc for role,inc in original.items())
        if changed:break
        time.sleep(.5)
    else:raise RuntimeError('模型进程尚未重新注册，请检查节点心跳')
    hardware.job_id=None
    from lifecycle import wait_until
    def registered():
        h=hardware.poll()
        return h['fresh'] and all(x['state']=='standby' for group in h['groups'].values() for x in group if x['id'] in touched)
    wait_until(registered,100)
hardware.reset_after_job=reset_after_job
def resident_state(role):
    if role not in gpus: return ""
    try:
        row=json.loads((ROOT/"qwen-warm"/(role+"-warm.json")).read_bytes())
        pid,birth,_=json.loads((ROOT/(role+"-child.json")).read_bytes())
        proc=Path("/proc",str(pid))
        args=(proc/"cmdline").read_bytes().split(b"\0")
        if (row["pid"]==pid and row["role"]==role and row["gpu"]==gpus[role] and
            str(birth)==row["birth"]==(proc/"stat").read_text().rsplit(") ",1)[1].split()[19] and
            os.fsencode(ROOT/("conf-"+role)) in args and b"org.apache.flink.runtime.taskexecutor.TaskManagerRunner" in args):
            return row["state"]
    except (OSError,ValueError,IndexError,KeyError):
        pass
    return ""

def inventory():
    while True:
        try:
            result=subprocess.check_output(['nvidia-smi','--query-gpu=uuid,memory.free,memory.total','--format=csv,noheader,nounits'],text=True,timeout=8)
            vals={u.strip():(int(f),int(t)) for u,f,t in (line.split(',') for line in result.splitlines())}
            with hardware.lock:
                hardware.gpus={r:dict(freeMiB=vals[u][0],totalMiB=vals[u][1],requiredMiB=required_mib(vals[u][1]),eligible=(resident_state(r)=="warm" or (not resident_state(r) and vals[u][0]>=required_mib(vals[u][1])))) for r,u in gpus.items() if u in vals}
                hardware.gpu_at=time.monotonic()
        except (OSError,subprocess.SubprocessError,ValueError):pass
        time.sleep(5)
def replay_tail_ready(session,end):
    finished_at=end.get('finishedAtMs')
    if type(finished_at) is not int or time.time_ns()//1_000_000-finished_at>=8000:
        return True
    try:
        with urlopen('http://127.0.0.1:19754/api/live/state',timeout=1) as response:
            tail=json.load(response)
    except (OSError,ValueError):
        return False
    frames=tail.get('frames',[])
    raw=tail.get('latestRaw') or {}
    return (tail.get('runId')==session['runId'] and raw.get('index')==end['lastFrameIndex']
            and bool(frames) and frames[-1].get('frame')==end['lastFrameIndex'])

def health():
    while True:
        s=life.snap()
        end=clip_ended(s)
        if end and replay_tail_ready(s,end):
            with life.lock:
                if life.state['runId']==s['runId'] and life.state['phase'] in ('RUNNING','DEPLOYING'):
                    life.action('stop',{'runId':s['runId']})
            continue
        if s['phase']=='RUNNING':
            try:
                j=rest('/jobs/'+s['jobId']+'/status')
                if j is not None and j['status'] in ('FAILED','FINISHED','CANCELED'):
                    with life.lock:
                        if life.state['phase']=='RUNNING' and life.state['runId']==s['runId']:life.update(phase='ERROR',message='Flink 作业进入 '+j['status'])
            except OSError:pass
        time.sleep(2)
class Handler(BaseHTTPRequestHandler):
    def log_message(self,*a):pass
    def data(self,code,obj,typ='application/json; charset=utf-8'):
        body=obj if isinstance(obj,bytes) else json.dumps(obj,ensure_ascii=False).encode()
        self.send_response(code);self.send_header('Content-Type',typ);self.send_header('Content-Length',str(len(body)));self.send_header('Cache-Control','no-store');self.send_header('X-Frame-Options','DENY');self.end_headers();self.wfile.write(body)
    def do_GET(self):
        if self.headers.get('Host') not in ('127.0.0.1:18751','localhost:18751','127.0.0.1:42634'):return self.send_error(403)
        p=urlsplit(self.path).path
        if p=='/':return self.data(200,(ROOT/'live.html').read_bytes(),'text/html; charset=utf-8')
        if p=='/api/hardware':
            s=life.snap();h=rejoins.decorate(hardware.snapshot(),s)
            if s['phase']!='RUNNING':
                for rows in h['groups'].values():
                    for row in rows:row['canStop']=False
            return self.data(200,dict(h,controlKey=web_key,session=s,detectorIssue=detector_issue(h)))
        if p=='/api/job/status':return self.data(200,life.snap())
        if p=='/api/job/events':
            self.send_response(200);self.send_header('Content-Type','text/event-stream');self.send_header('Cache-Control','no-store');self.end_headers()
            last=None
            try:
                while True:
                    s=life.snap();wire=json.dumps(s,ensure_ascii=False)
                    self.wfile.write(('event: orchestrator\ndata: '+wire+'\n\n').encode() if last!=wire else b': keepalive\n\n');self.wfile.flush();last=wire;time.sleep(1)
            except (ConnectionError,OSError):return
        if p not in ('/api/live/state','/api/live/stream','/api/live/time') and not re.fullmatch(r'/api/frames/[a-f0-9]{64}\.jpg',p):return self.send_error(404)
        s=life.snap()
        if s['phase'] not in ('RUNNING','DEPLOYING'):return self.data(409,{'error':'尚未推流'})
        c=http.client.HTTPConnection('127.0.0.1',19754,timeout=18)
        try:
            c.request('GET',p,headers={'Last-Event-ID':self.headers.get('Last-Event-ID','')[:32]});res=c.getresponse()
            self.send_response(res.status)
            for k in ('Content-Type','Cache-Control','Content-Length'):
                if res.getheader(k):self.send_header(k,res.getheader(k))
            self.end_headers()
            while chunk:=res.read1(65536):
                self.wfile.write(chunk);self.wfile.flush()
        except (ConnectionError,OSError,http.client.HTTPException):
            if not getattr(self,'headers_sent',False):self.data(503,{'error':'正在连接本轮数据流'})
        finally:c.close()
    def end_headers(self):
        super().end_headers();self.headers_sent=True
    def do_POST(self):
        try:
            size=int(self.headers.get('Content-Length','0'))
            if not 0<size<=2048:return self.send_error(400)
            if self.path=='/internal/rejoin':
                if not secrets.compare_digest(self.headers.get('Authorization',''),'Bearer '+worker_key):return self.send_error(403)
                body=json.loads(self.rfile.read(size));role=body['role']
                if role not in roles or not isinstance(body.get('detail'),str):return self.send_error(400)
                return self.data(200,rejoins.heartbeat(role,body['detail'],life.snap(),hardware.snapshot(),(resident_state(role) if role in gpus else body.get('warmState',''))))
            if self.path=='/internal/worker':
                if not secrets.compare_digest(self.headers.get('Authorization',''),'Bearer '+worker_key):return self.send_error(403)
                body=json.loads(self.rfile.read(size));role=body['role'];inc=body['incarnation'];pid=body['pid']
                if role not in roles or not re.fullmatch('[a-f0-9]{32}',inc) or not isinstance(pid,int):return self.send_error(400)
                with node_lock:
                    nodes[role]=(pid,inc,time.monotonic());cmd=commands.pop(role,None)
                s=life.snap()
                return self.data(200,{'stop':bool(cmd and cmd[0]==inc and cmd[1]>=time.monotonic() and cmd[2]==s['runId'] and s['phase']==cmd[3])})
            host=self.headers.get('Host','')
            if host not in ('localhost:18751','127.0.0.1:18751','127.0.0.1:42634') or self.headers.get('Origin')!='http://'+host or not secrets.compare_digest(self.headers.get('X-Demo-Control',''),web_key):return self.send_error(403)
            args=json.loads(self.rfile.read(size))
            rejoin=re.fullmatch(r'/api/hardware/([a-z]+-\d+)/rejoin',self.path)
            if rejoin:
                role=rejoin[1]
                if role not in roles:return self.send_error(404)
                result=rejoins.request(role,args['runId'],life.snap(),hardware.poll())
                return self.data(202,result)
            if self.path in ('/api/job/start','/api/job/stop'):life.action(self.path.rsplit('/',1)[1],args)
            else:
                m=re.fullmatch(r'/api/hardware/([a-z]+-\d+)/stop',self.path)
                if not m or m[1] not in roles:return self.send_error(404)
                if life.snap()['phase']!='RUNNING':raise ValueError('作业尚未就绪')
                hardware.stop(m[1],args['jobId'],args['attempt'],args['start'])
            self.data(202,life.snap())
        except (TypeError,KeyError,ValueError,OSError) as exc:self.data(409,{'error':str(exc)})
if __name__=='__main__':
    with (ROOT/'control.lock').open('a') as f:
        fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
        for target in (inventory,health,lambda:observe_detection(life,hardware),lambda:hardware.watch(threading.Event())):threading.Thread(target=target,daemon=True).start()
        ThreadingHTTPServer(('127.0.0.1',42634),Handler).serve_forever()
