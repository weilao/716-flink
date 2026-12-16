import json, os, re, shutil, signal, subprocess, sys, threading, time, uuid
from pathlib import Path
from urllib.request import urlopen, Request
from urllib.error import HTTPError, URLError
from live_release import resolve
from replay_catalog import SELECTIONS, frame_count, label, recording_plan

ROOT=Path.cwd().resolve()
assert ROOT.parent==Path('/home/wyh/716-flink/runs') and (ROOT/'pool.json').is_file()
REST='http://127.0.0.1:17481'
JAVA=Path('/home/wyh/apps/jdk17/bin/java')
CP=os.pathsep.join(map(str,[ROOT/'live-classes',ROOT/'fast-slow.jar',ROOT/'dist/lib/*']))
# Older pools share job/ with other runs. Keep the live review pair private to this pool.
VISUAL_SERVICE=(ROOT/('live-visual' if (ROOT/'live-visual').is_dir() else 'job')/'desktop_visual_service.py')
BUCKET='standbytrial'
TERMINAL={'CANCELED','FAILED','FINISHED','SUSPENDED'}
DEFAULT_DETECTORS=2

def detector_width(args):
    value=args.get('opticalParallelism',DEFAULT_DETECTORS)
    if type(value) is not int or value not in (1,2):
        raise ValueError('检测并行度只能选 1 或 2')
    return value

def available_workers(snapshot,lane):
    if not snapshot['fresh']:return 0
    return len({row['id'] for row in snapshot['groups'][lane]
                if row['state']=='standby' and not row.get('pending')
                and (lane!='detector' or row.get('warmState')=='warm')})

def detector_issue(snapshot):
    # Flink may choose any registered free detector, even at parallelism one.
    if not snapshot['fresh']:return '正在确认检测节点状态'
    free=[r for r in snapshot['groups']['detector'] if r['state']=='standby']
    failed=[r['id'] for r in free if r.get('warmState')=='failed']
    if failed:return '、'.join(failed)+' 模型预热失败，请检查模型并重启对应检测 TM'
    waiting=[r['id'] for r in free if r.get('warmState')!='warm' or r.get('pending')]
    if waiting:return '等待 '+'、'.join(waiting)+' 确认模型就绪'
    return ''

def atomic(path,data):
    tmp=path.with_suffix('.next')
    tmp.write_text(json.dumps(data,ensure_ascii=False));tmp.replace(path)

COORDINATOR = '/taskmanagers/coordinator-189'
PROC = Path('/proc')

def coordinator_idle():
    tm = rest(COORDINATOR)
    return (tm and tm.get('id') == 'coordinator-189' and tm.get('slotsNumber', 0) > 0
            and tm.get('freeSlots') == tm['slotsNumber'] and tm)

def owned_coordinator_pid():
    """Only the TaskManager launched by this pool's local supervisor is eligible."""
    folder = ROOT / 'coordinator-live'
    pidfile = folder / 'coordinator.pid'
    supervisor = folder / 'supervise.py'
    if not supervisor.is_file() or (folder / 'supervisor.stop').exists():
        return None
    guardfile = folder / 'supervisor.pid'
    if any(f.resolve() != f for f in (pidfile, supervisor, guardfile)):
        return None
    text = pidfile.read_text().strip()
    if not text.isdecimal() or int(text) < 2:
        return None
    proc = PROC / text
    parent = PROC / (proc / 'stat').read_text().rsplit(') ', 1)[1].split()[1]
    # The controller and worker have separate bwrap mount namespaces. The
    # worker's cwd/exe symlinks are not available to the controller. Match the
    # complete managed parent chain and exact absolute project arguments.
    guard = PROC / (parent / 'stat').read_text().rsplit(') ', 1)[1].split()[1]
    if guard.name != guardfile.read_text().strip():
        return None
    if any(p.stat().st_uid != os.getuid() for p in (proc, parent, guard, pidfile, guardfile)):
        return None
    argv = (proc / 'cmdline').read_bytes().split(b'\0')
    command = (parent / 'cmdline').read_bytes().split(b'\0')
    wrapper = (guard / 'cmdline').read_bytes().split(b'\0')
    if (argv[0] != os.fsencode(JAVA) or (proc/'comm').read_text().strip() != 'java'
            or b'org.apache.flink.runtime.taskexecutor.TaskManagerRunner' not in argv
            or os.fsencode(ROOT / 'conf-coordinator') not in argv
            or command != [b'python3', b'-B', b'-u', os.fsencode(supervisor), b'']
            or wrapper[0].split(b'/')[-1] != b'bwrap' or wrapper[-5:] != command):
        return None
    return int(text)

def recycle_live_coordinator(job, rid, folder):
    """Release job class loaders between recordings during the normal standby reset."""
    if (job.get('state') not in TERMINAL or job.get('name') != '716 desktop visual review cluster-live-demo|' + rid
            or not (ROOT/'coordinator-live/supervise.py').is_file()
            or not hasattr(os, 'pidfd_open') or not hasattr(signal, 'pidfd_send_signal')):
        return None
    try:
        pid = owned_coordinator_pid()
        if not pid:
            return None
        fd = os.pidfd_open(pid)
        try:
            tm = coordinator_idle()
            if not tm or not tm.get('path'):
                return None
            old_address = tm['path']
            overview = rest('/jobs/overview')
            if not overview or any(j.get('state') not in TERMINAL for j in overview['jobs']):
                return None
            if owned_coordinator_pid() != pid:
                return None
            signal.pidfd_send_signal(fd, signal.SIGTERM)
        finally:
            os.close(fd)
    except (OSError, ValueError, KeyError):
        # A concurrent supervisor replacement must not target its new process.
        return None
    def rejoined():
        new = owned_coordinator_pid()
        if not new or new == pid:
            return False
        current = coordinator_idle()
        if not current or not current.get('path') or current['path'] == old_address:
            return False
        atomic(folder/'coordinator-reset.json',dict(runId=rid,oldPid=pid,newPid=new))
        return True
    return rejoined

def rest(path,method='GET'):
    try:
        with urlopen(Request(REST+path,method=method),timeout=5) as r:return json.load(r)
    except HTTPError as e:
        if e.code==404:return None
        raise
def wait_until(fn,seconds,cancel=None):
    end=time.monotonic()+seconds
    while time.monotonic()<end:
        if cancel and cancel.is_set():raise InterruptedError('已请求停止')
        try:
            result=fn()
            if result:return result
        except (OSError,URLError):pass
        time.sleep(.6)
    raise TimeoutError('等待超时：'+getattr(fn,'__name__','集群状态'))
def birth(pid):
    try:return Path('/proc',str(pid),'stat').read_text().rsplit(') ',1)[1].split()[19]
    except (ValueError,IndexError,FileNotFoundError,ProcessLookupError):return None
def store_client():
    import boto3
    creds=json.loads((ROOT/'s3-env.json').read_bytes())
    return boto3.client('s3',aws_access_key_id=creds['AWS_ACCESS_KEY_ID'],aws_secret_access_key=creds['AWS_SECRET_ACCESS_KEY'],endpoint_url='http://127.0.0.1:42616',region_name='us-east-1')
def stop_run_helpers(folder):
    for name in ('feed','gateway','visual'):
        path=folder/(name+'.pid.json')
        if not path.exists():continue
        pid,identity=json.loads(path.read_bytes())
        proc=Path('/proc')/str(pid)
        def alive():
            try:return birth(pid)==identity and (proc/'stat').read_text().rsplit(') ',1)[1][0]!='Z'
            except FileNotFoundError:return False
        if not alive():continue
        args=(proc/'cmdline').read_bytes().split(b'\x00')
        folder_arg=os.fsencode(folder);cfg=os.fsencode(folder/'job.json')
        expected={'feed':(b'cn.ship716.nav.cluster.LiveBus',b'feed',cfg),
                  'gateway':(os.fsencode(ROOT/'gateway.py'),folder_arg),
                  'visual':(os.fsencode(VISUAL_SERVICE),cfg)}[name]
        if not all(x in args for x in expected) or os.getpgid(pid)!=pid:
            raise RuntimeError(name+' 运行身份不符，已停止回收')
        for sig in (signal.SIGTERM,signal.SIGKILL):
            if not alive():break
            try:os.killpg(pid,sig)
            except ProcessLookupError:break
            for _ in range(50):
                if not alive():break
                time.sleep(.1)
        if alive():raise RuntimeError(name+' 仍然运行')

def clip_ended(session,root=ROOT):
    clip=session.get('clip')
    if session.get('phase') not in ('RUNNING','DEPLOYING') or not isinstance(clip,str) or clip not in SELECTIONS:
        return None
    rid=session.get('runId','')
    if not re.fullmatch('live-[a-f0-9]{32}',rid):return None
    path=root/'runs'/rid/'feed-eof.json'
    try:
        end=json.loads(path.read_bytes())
    except FileNotFoundError:
        return None
    if (end.get('runId')!=rid or end.get('clip')!=clip or
        type(end.get('lastFrameIndex')) is not int or end['lastFrameIndex']!=frame_count(clip) or
        type(end.get('lastSequence')) is not int or end['lastSequence']<end['lastFrameIndex']):
        return None
    return end

class Lifecycle:
    def __init__(self,hardware,decorate=None):
        self.hardware=hardware
        self.decorate=decorate
        self.lock=threading.RLock();self.operations=threading.Lock();self.cancel=threading.Event()
        self.file=ROOT/'session-state.json'
        self.state=json.loads(self.file.read_bytes()) if self.file.exists() else dict(phase='IDLE',message='集群待命',runId=None,jobId=None)
        self.hardware.job_id=self.state.get('jobId')
        if self.state['phase']=='RUNNING':
            resumed=rest('/jobs/'+self.state['jobId'])
            if not resumed or resumed['name']!='716 desktop visual review cluster-live-demo|'+str(self.state['runId']) or resumed['state'] in TERMINAL:
                self.update(phase='ERROR',message='上轮作业已结束，可停止并复位')
        elif self.state['phase'] not in ('IDLE','ERROR'):
            self.update(phase='ERROR',message='控制服务已重启，可停止并核对上轮作业后复位')
    def update(self,**kw):
        with self.lock:
            self.state.update(kw);atomic(self.file,self.state)
    def snap(self):
        with self.lock:s=dict(self.state)
        if s['phase']=='IDLE':
            s['opticalParallelism']=DEFAULT_DETECTORS
            try:s['jobVersion']=resolve(ROOT)[0]
            except (OSError,ValueError) as e:
                s.update(jobVersion=None,releaseError=str(e))
        return s
    def inventory(self):
        snapshot=self.hardware.poll()
        return self.decorate(snapshot,self.snap()) if self.decorate else snapshot
    def action(self,kind,args):
        with self.lock:
            phase=self.state['phase']
            if kind=='start':
                if phase!='IDLE':raise ValueError('当前阶段不能重复部署')
                clip=args.get('clip');pace=args.get('paceFactor')
                if not isinstance(clip,str) or clip not in SELECTIONS or type(pace) not in (int,float) or pace not in (1,2):raise ValueError('未知航段、片段或倍速')
                width=detector_width(args)
                inventory=self.inventory()
                issue=detector_issue(inventory)
                if issue:raise ValueError(issue)
                count=available_workers(inventory,'detector')
                if count<width:
                    hint='可选 1 并行启动' if count==1 else '请等待检测节点注册'
                    raise ValueError(f'需要 {width} 台检测节点，当前可用 {count} 台，{hint}')
                plan=recording_plan(ROOT,clip)
                version=resolve(ROOT)[0]
                rid='live-'+uuid.uuid4().hex; jid=uuid.uuid4().hex
                self.cancel.clear()
                self.update(phase='DEPLOYING',message='1/5 等待检测与推理节点注册',runId=rid,jobId=jid,clip=clip,pace=pace,jobVersion=version,opticalParallelism=width)
                self.hardware.job_id=None
                threading.Thread(target=self.start,args=(rid,jid,plan,pace),daemon=True).start()
            elif kind=='stop':
                if phase=='IDLE':return
                if args.get('runId')!=self.state['runId']:raise ValueError('运行批次已变化，请刷新')
                if phase=='STOPPING':return
                self.cancel.set();self.update(phase='STOPPING',message='正在停流、取消本轮作业并回收状态')
                threading.Thread(target=self.stop,daemon=True).start()
            else:raise ValueError('未知操作')
    def start(self,rid,jid,plan,pace):
        with self.operations:
            try:
                if self.cancel.is_set() or self.state['runId']!=rid:return
                folder=ROOT/'runs'/rid;folder.mkdir(mode=0o700)
                version=self.state['jobVersion']
                width=self.state['opticalParallelism']
                def pool_ready():
                    h=self.inventory()
                    if detector_issue(h):return False
                    if (ROOT/'coordinator-live/supervise.py').is_file() and not coordinator_idle():return False
                    return available_workers(h,'detector')>=width and available_workers(h,'decoder')>=1
                wait_until(pool_ready,180,self.cancel)
                self.update(message='2/5 准备独立的 M8 进度、Kafka 工作队列和检查点')
                progress=folder/'progress';progress.mkdir()
                flags=json.loads((ROOT/'job.json').read_bytes())
                flags.update(plan)
                flags.update(opticalParallelism=width,liveCoordinator=True,liveAdaptiveSampling=True)
                if width==2:flags.update(liveBaseStride=2,liveCatchupStride=4)
                flags.update(scenarioId='cluster-live-demo',runId=rid,bounded=False,workTopic='work.'+rid, actionStateTopic='work.'+rid+'.actions',
                    qwenProgressDirectory=str(progress),qwenProgressArenaMode='m8',recoveryMode='independent_kv',visualRecoveryMode='independent_kv',
                    visualReceiptIndex=True,visualWorkStartOffset=0,liveJobVersion=version,
                    checkpointMs=flags.get("checkpointMs",5000),batchSlots=11,qwenProgressRecomputeTokens='auto',
                    livePace=pace,liveCredit=str(folder/'live-frame-credit'),livePort=19754,
                    checkpoints='s3://'+BUCKET+'/'+ROOT.name+'/'+rid+'/flink/',desktopVisualReplyDb=str(folder/'replies.sqlite'))
                cfg=folder/'job.json';atomic(cfg,flags)
                env=dict(os.environ,JAVA_HOME=str(JAVA.parent.parent),FLINK_HOME=str(ROOT/'dist'),FLINK_CONF_DIR=str(ROOT/'conf-client'),
                    FLINK_LOG_DIR=str(ROOT/'logs'),FLINK_PID_DIR=str(ROOT/'tmp'),HOME=str(ROOT/'home'),TMPDIR=str(ROOT/'tmp'),
                    LOG_DIR=str(ROOT/'logs'),KAFKA_OPTS='-XX:-UsePerfData -Djava.io.tmpdir='+str(ROOT/'tmp'))
                env.update(json.loads((ROOT/'s3-env.json').read_bytes()))
                def command(cmd):
                    p=subprocess.run(list(map(str,cmd)),cwd=ROOT,env=env,stdin=subprocess.DEVNULL,capture_output=True,text=True,timeout=120)
                    with (folder/'deployment.log').open('a') as f:f.write(p.stdout+p.stderr)
                    if p.returncode: raise RuntimeError(Path(cmd[0]).name+' 执行失败，请查看 deployment.log')
                    return p.stdout
                topics=ROOT/'kafka/bin/kafka-topics.sh'
                for topic in (flags['workTopic'],flags['actionStateTopic'],flags['workTopic']+'.visual-receipts'):
                    cmd=[topics,'--bootstrap-server',flags['bootstrapServers'],'--create','--if-not-exists','--partitions','1','--replication-factor','1','--topic',topic]
                    if topic!=flags['workTopic']:cmd+=['--config','cleanup.policy=compact']
                    command(cmd)
                _,entry,base=resolve(ROOT,expected=version,verify=True)
                # The producer, observer and Flink submission must use the same wire protocol.
                launch_cp=os.pathsep.join((str(entry),CP))
                bus=[JAVA,'-XX:-UsePerfData','-cp',launch_cp,'cn.ship716.nav.cluster.LiveBus']
                offsets=json.loads(command(bus+['offsets',cfg]).strip().splitlines()[-1])
                flags.update(replayImageOffset=offsets['nav.image.v1'],replayRadarOffset=offsets['nav.radar.v1'],runJournalStartOffset=offsets['sink.slow.v1'])
                atomic(cfg,flags)
                if self.cancel.is_set():return
                self.update(message='3/5 正在向 .77 的 Flink Session 提交作业')
                def spawn(name,args,extra=None):
                    with (folder/(name+'.log')).open('ab') as f:
                        p=subprocess.Popen(list(map(str,args)),cwd=folder,env=dict(env,**(extra or {})),stdin=subprocess.DEVNULL,stdout=f,stderr=f,start_new_session=True)
                    identity=birth(p.pid)
                    if identity is None:raise RuntimeError(name+' 启动失败')
                    atomic(folder/(name+'.pid.json'),[p.pid,identity]);return p
                visual=spawn('visual',['/home/wyh/venvs/flink-vllm/bin/python','-B','-u',VISUAL_SERVICE,cfg,'--java',JAVA,'--classpath',launch_cp],
                    {'VISUAL_HOST':'127.0.0.1','VISUAL_PORT':'42612','VISUAL_BACKEND':'vlm_hybrid','VISUAL_FRAME_ROOT':str(ROOT/'frames')})
                def visual_ready():
                    if visual.poll() is not None:raise RuntimeError('视觉工作入口启动失败')
                    return json.load(urlopen('http://127.0.0.1:42612/health',timeout=2)).get('runId')==rid
                wait_until(visual_ready,60,self.cancel)
                # The pool can change while the topics and visual service start.
                h=self.inventory()
                issue=detector_issue(h)
                if issue or available_workers(h,'detector')<width:
                    raise RuntimeError(issue or '检测节点数量已变化，已停止提交')
                with (folder/'deployment.log').open('a') as f:f.write(f'\nVerified {entry.name} with {base.name}\n')
                submission=command([ROOT/'dist/bin/flink','run','-d','-m','127.0.0.1:17481','-D$internal.pipeline.job-id='+jid,'-Drestart-strategy.type=fixed-delay','-Drestart-strategy.fixed-delay.delay=100 ms','-C',base.as_uri(),'-c','org.example.marine.embedded.FastSlowEmbeddedJob',entry,cfg,ROOT/'fusion.json'])
                m=re.search(r'JobID\s+([a-fA-F0-9]{32})',submission)
                if not m:raise RuntimeError('提交回执缺少 JobID')
                jid=m[1].lower();self.update(jobId=jid);self.hardware.job_id=jid
                self.update(message='4/5 绑定本轮订阅，等待快慢道子任务进入运行状态')
                gateway=spawn('gateway',[sys.executable,'-B','-u',ROOT/'gateway.py',folder,*bus])
                def operators_ready():
                    job=rest('/jobs/'+jid) or {}
                    if job.get('state') in TERMINAL:raise RuntimeError('作业提前结束：'+job['state'])
                    vs=job.get('vertices',[])
                    if not vs or not all(v['status']=='RUNNING' for v in vs):return False
                    detector=next(v for v in vs if 'In-process camera YOLO11n' in v['name'])
                    if detector['parallelism']!=width:raise RuntimeError('实际检测并行度与选择不一致')
                    tasks=rest('/jobs/'+jid+'/vertices/'+detector['id'])['subtasks']
                    nodes={t.get('taskmanager-id') for t in tasks if t['status']=='RUNNING'}
                    return len(nodes)==width and all((node or '').startswith('detector-') for node in nodes)
                wait_until(operators_ready,420,self.cancel)
                self.update(message='5/5 已启动实录回放，等待本轮首帧轨迹')
                feed=spawn('feed',bus+['feed',cfg])
                def first_frame():
                    if gateway.poll() is not None or (feed.poll() is not None and not clip_ended(self.snap())):raise RuntimeError('推流或订阅进程退出')
                    return json.load(urlopen('http://127.0.0.1:19754/api/live/state',timeout=3)).get('frames')
                wait_until(first_frame,180,self.cancel)
                with self.lock:
                    if not self.cancel.is_set():
                        self.update(phase='RUNNING',message=f'作业运行中，{width} 台检测节点已投入使用')
                        threading.Thread(target=self.watch_feed,args=(rid,feed),daemon=True).start()
            except InterruptedError:pass
            except Exception as e:
                import traceback
                if (ROOT/'runs'/rid).is_dir():((ROOT/'runs'/rid)/'error.log').write_text(traceback.format_exc())
                if not self.cancel.is_set():self.update(phase='ERROR',message=str(e))
    def watch_feed(self,rid,feed):
        # Preparation of later recordings runs during playback. A failed read must not
        # leave the console claiming a frozen job is live, or stop a newer replay.
        code=feed.wait()
        with self.lock:
            if self.state.get('runId')!=rid or self.state.get('phase')!='RUNNING':return
            if code or not clip_ended(self.state):
                self.update(phase='ERROR',message=f'{label(self.state["clip"])} 推流未完整结束，请查看本场 feed.log 后停止并复位')
    def stop(self):
        with self.operations:
            try:
                s=self.snap();rid=s['runId'];jid=s['jobId']
                if not re.fullmatch('live-[a-f0-9]{32}',rid) or not re.fullmatch('[a-f0-9]{32}',jid):raise ValueError('运行身份无效')
                folder=ROOT/'runs'/rid
                if folder.resolve()!=folder:raise ValueError('目录错误')
                stop_run_helpers(folder)
                entries=[j for j in (rest('/jobs/overview') or {}).get('jobs',[]) if j['name']=='716 desktop visual review cluster-live-demo|'+rid and j['state'] not in TERMINAL]
                if len(entries)>1:raise RuntimeError('同批次有多份作业，已保留状态以供核对')
                if entries:jid=entries[0]['jid']
                current=rest('/jobs/'+jid)
                if current and current['state'] not in TERMINAL:
                    if current['name']!='716 desktop visual review cluster-live-demo|'+rid:raise RuntimeError('拒绝取消其他作业')
                    rest('/jobs/'+jid+'?mode=cancel','PATCH')
                    wait_until(lambda:(rest('/jobs/'+jid+'/status') or {}).get('status') in TERMINAL,160)
                if folder.exists():
                    prefix=ROOT.name+'/'+rid+'/flink/';s3=store_client();count=size=0
                    for page in s3.get_paginator('list_objects_v2').paginate(Bucket=BUCKET,Prefix=prefix):
                        rows=page.get('Contents',[])
                        if rows:
                            result=s3.delete_objects(Bucket=BUCKET,Delete={'Objects':[{'Key':o['Key']} for o in rows]})
                            if result.get('Errors'):raise RuntimeError('部分 checkpoint 对象清理失败')
                            count+=len(rows);size+=sum(o['Size'] for o in rows)
                    remaining=s3.list_objects_v2(Bucket=BUCKET,Prefix=prefix,MaxKeys=1)['KeyCount']
                    if remaining:raise RuntimeError('checkpoint 仍有对象')
                    p=folder/'progress'
                    if p.resolve()!=p:raise ValueError('进度目录无效')
                    kvbytes=sum(v.stat().st_blocks*512 for v in p.rglob('*') if v.is_file() and not v.is_symlink()) if p.exists() else 0
                    if p.exists():shutil.rmtree(p)
                    cfg=folder/'job.json'
                    deleted_topics=[]
                    if cfg.exists():
                        flags=json.loads(cfg.read_bytes())
                        expected=('work.'+rid,'work.'+rid+'.actions')
                        if (flags['workTopic'],flags['actionStateTopic'])!=expected:raise RuntimeError('工作主题身份不符')
                        if flags.get('visualReceiptIndex'):expected+=('work.'+rid+'.visual-receipts',)
                        for topic in expected:
                            env=dict(os.environ,JAVA_HOME=str(JAVA.parent.parent),HOME=str(ROOT/'home'),TMPDIR=str(ROOT/'tmp'),LOG_DIR=str(ROOT/'logs'),KAFKA_OPTS='-XX:-UsePerfData -Djava.io.tmpdir='+str(ROOT/'tmp'))
                            result=subprocess.run([ROOT/'kafka/bin/kafka-topics.sh','--bootstrap-server',flags['bootstrapServers'],'--delete','--if-exists','--topic',re.escape(topic)],cwd=ROOT,env=env,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=45)
                            if result.returncode:raise RuntimeError('回收本轮 Kafka 工作主题失败')
                            deleted_topics.append(topic)
                    atomic(folder/'cleanup.json',dict(jobId=jid,deletedWorkTopics=deleted_topics,removedCheckpointObjects=count,removedCheckpointBytes=size,remainingCheckpointObjects=remaining,releasedProgressBytes=kvbytes,remainingProgressFiles=0))
                if current:
                    self.update(message='作业已取消，正在回收本轮模型进程并等待资源重新注册')
                    rejoined=recycle_live_coordinator(rest('/jobs/'+jid) or {},rid,folder) if folder.is_dir() else None
                    self.hardware.reset_after_job(jid,rid)
                    if rejoined:wait_until(rejoined,60)
                self.hardware.job_id=None
                end=clip_ended(dict(s,phase='RUNNING'))
                if end:
                    message=f"{label(end['clip'])} 播放完毕，共发出 {end['lastFrameIndex']} 帧，作业已停止"
                else:
                    message='作业已卸载，硬件状态以 JobManager 注册表为准'
                self.update(phase='IDLE',runId=None,jobId=None,message=message)
            except Exception as e:self.update(phase='ERROR',message='复位未完成：'+str(e))
