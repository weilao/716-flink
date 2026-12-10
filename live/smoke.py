"""Standalone acceptance on the private 189 test directory. No broker or TM is shared."""
import contextlib, hashlib, json, os, re, shutil, signal, socket, sqlite3, subprocess, tarfile, threading, time, traceback, zipfile
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from pathlib import Path
from urllib.request import ProxyHandler,build_opener

run=Path.cwd().resolve()
base=Path('/home/wyh/716-flink')
assert run.parent==base/'runs' and re.fullmatch(r'fastslow-smoke-r\d+',run.name)
old=base/'runs/a1-batch-fullgpu-r172-s15'
gpu='GPU-dffa6929-db6d-ef54-bd94-9d6ce9b9eaec'
procs={}; op=build_opener(ProxyHandler({}))
def read(p): return json.loads(p.read_bytes())
def write(p,data): p.write_text(json.dumps(data,ensure_ascii=False,indent=2))
def config(p): return {k:json.loads(v) for k,v in (x.split(': ',1) for x in (p/'config.yaml').read_text().splitlines())}
def save(p,c): (p/'config.yaml').write_text(''.join(k+': '+json.dumps(v)+'\n' for k,v in c.items()))
def ports(n):
    with contextlib.ExitStack() as st:
        socks=[st.enter_context(socket.socket()) for _ in range(n)]
        for sock in socks:sock.bind(('127.0.0.1',0))
        return [sock.getsockname()[1] for sock in socks]
def wait(fn,seconds):
    until=time.monotonic()+seconds
    while time.monotonic()<until:
        try:
            if result:=fn():return result
        except OSError:pass
        time.sleep(.3)
    raise TimeoutError('Wait timed out: '+str(fn))
def spawn(name,cmd,env):
    with (run/'logs'/(name+'.log')).open('wb') as f:
        p=subprocess.Popen([str(v) for v in cmd],cwd=run,env=env,stdout=f,stderr=f,stdin=subprocess.DEVNULL,start_new_session=True)
    procs[name]=p
    print('start',name,p.pid,flush=True)
    return p
def invoke(cmd,env):
    print('invoke',Path(cmd[0]).name,flush=True)
    p=subprocess.run([str(v) for v in cmd],cwd=run,env=env,text=True,capture_output=True,timeout=120)
    if p.returncode: raise RuntimeError('command failed: '+p.stdout[-600:]+p.stderr[-4000:])
    return p.stdout
def stop():
    for role,p in reversed(procs.items()):
        if p.poll() is None:
            os.killpg(p.pid,signal.SIGTERM)
            try:p.wait(20)
            except subprocess.TimeoutExpired:
                os.killpg(p.pid,signal.SIGKILL);p.wait(15)
def cleanup():
    cp=run/'checkpoints'; kv=run/'kv'
    size=0
    for scope in (cp,kv):
        assert scope.resolve().parent==run and scope.name in ('checkpoints','kv')
        if scope.exists():
            size+=sum(p.stat().st_blocks*512 for p in scope.rglob('*') if p.is_file())
            shutil.rmtree(scope)
    scope=run/'tmp/visual-delta-stage'
    assert scope.resolve()==scope
    if scope.exists():
        size+=sum(p.stat().st_blocks*512 for p in scope.rglob('*') if p.is_file())
        shutil.rmtree(scope)
    for pattern in ('qwen-import-*.kv','qwen-export-*.kv'):
        for p in (run/'tmp').glob(pattern):
            assert p.resolve().parent==run/'tmp' and not p.is_symlink()
            size+=p.stat().st_blocks*512;p.unlink()
    return dict(remainingCheckpoints=0 if not cp.exists() else len(list(cp.rglob('_metadata'))),
                remainingKv=0 if not kv.exists() else len(list(kv.rglob('*.kv'))),releasedAllocatedBytes=size)
class Receiver(BaseHTTPRequestHandler):
    def log_message(self,*args):pass
    def send_result(self,obj):
        data=json.dumps(obj).encode()
        self.send_response(200);self.send_header('Content-Length',str(len(data)));self.end_headers();self.wfile.write(data)
    def do_GET(self):
        key=self.path.rsplit('/',1)[-1]
        with contextlib.closing(sqlite3.connect(run/'reports.sqlite')) as db:
            row=db.execute('select payload from reports where id=?',(key,)).fetchone()
        self.send_result(dict(requestId=key,report=json.loads(row[0]) if row else None))
    def do_POST(self):
        raw=self.rfile.read(int(self.headers['Content-Length'])).decode()
        key=json.loads(raw)['requestId']
        with contextlib.closing(sqlite3.connect(run/'reports.sqlite',timeout=25)) as db,db:
            new=db.execute('insert or ignore into reports values (?,?)',(key,raw)).rowcount
            row=json.loads(db.execute('select payload from reports where id=?',(key,)).fetchone()[0])
        if new:
            committed=time.time_ns()
            with (run/'first-commits.jsonl').open('a') as trace:
                trace.write(json.dumps(dict(id=key,epochNs=committed))+chr(10))
        self.send_result(dict(requestId=key,report=row,delivery='inserted' if new else 'exists'))

def main():
    (run/'logs').mkdir(exist_ok=True)
    for name in ('home','tmp','working','audit','data','shm'):
        (run/name).mkdir(exist_ok=True)
    final=next((run/n for n in ('job-restore.zip','job-candidate.zip') if (run/n).exists()),run/'job-candidate.zip')
    fault=(run/'fault-plan.json').exists()
    save_after_fault=False
    if fault:
        plan=read(run/'fault-plan.json');assert plan['role']=='decoder' and plan['when']=='firstGloballyCompleteWithActiveRequest'
        save_after_fault=plan.get('mode')=='token_kv'
    for name in [final.name if final.exists() else 'job-release.zip','camera-replay.zip']:
        with zipfile.ZipFile(run/name) as z:
            assert all((run/n).resolve().is_relative_to(run) for n in z.namelist())
            z.extractall(run)
    for name in (() if final.exists() else ('fastslow_camera.py','marine_vllm.py')):
        if (run/name).is_file():shutil.copyfile(run/name,run/'job'/name)
    if (run/'manifest-radar.json').is_file():shutil.copyfile(run/'manifest-radar.json',run/'manifest.json')
    k=run/'kafka';k.mkdir(exist_ok=True)
    with tarfile.open(run/'kafka-dist.tgz') as t:
        assert all((k/m.name).resolve().is_relative_to(k) and not m.issym() and not m.islnk() for m in t)
        t.extractall(k)
    busy=subprocess.check_output(['nvidia-smi','-i',gpu,'--query-compute-apps=pid','--format=csv,noheader'],text=True).strip()
    memory=subprocess.check_output(['nvidia-smi','-i',gpu,'--query-gpu=memory.free,memory.total','--format=csv,noheader,nounits'],text=True)
    available,total=map(int,memory.strip().split(','))
    if available < .86*total+256:raise RuntimeError(f'GPU 5 lacks vLLM allocation headroom: {available}/{total} MiB; other PIDs: {busy}')
    os.environ['SYNC5_GPU_UUID']=gpu
    write(run/'gpu-at-start.json',dict(uuid=gpu,freeMiB=available,totalMiB=total,otherComputePids=busy.split()))
    for n in ('bin','lib','opt','plugins'):
        dest=run/'dist'/n
        dest.parent.mkdir(exist_ok=True)
        if n=='bin':shutil.copytree(old/'dist'/n,dest,dirs_exist_ok=True)
        else:shutil.copytree(old/'dist'/n,dest,copy_function=lambda src,dst:os.symlink(os.path.realpath(src),dst))
    (run/'dist/usrlib').mkdir(exist_ok=True)
    (run/'dist/usrlib/fast-slow.jar').symlink_to(run/'fast-slow.jar')
    shutil.copytree(old/'conf',run/'conf',symlinks=True,dirs_exist_ok=True)
    (run/'dist/conf').symlink_to(run/'conf',target_is_directory=True)
    java='/home/wyh/apps/jdk17'
    env=dict(os.environ, JAVA_HOME=java, LOG_DIR=str(run/'logs'), HOME=str(run/'home'),
             KAFKA_HEAP_OPTS='-Xms128m -Xmx640m',KAFKA_OPTS='-XX:-UsePerfData -Duser.home='+str(run/'home')+' -Djava.io.tmpdir='+str(run/'tmp'))
    broker,control,rest,rpc,blob,dt,dd,qt,qd,ut,ud=ports(11)
    broker,rest,rpc,blob=41610,41626,41624,41625
    addr=f'127.0.0.1:{broker}'
    conf=run/'broker.properties'
    conf.write_text('\n'.join(['process.roles=broker,controller','node.id=1','controller.listener.names=CONTROLLER',
        f'controller.quorum.bootstrap.servers=127.0.0.1:{control}',f'listeners=PLAINTEXT://{addr},CONTROLLER://127.0.0.1:{control}',
        'advertised.listeners=PLAINTEXT://'+addr,'listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT',
        'inter.broker.listener.name=PLAINTEXT','log.dirs='+str(k/'data'),'num.partitions=1','offsets.topic.replication.factor=1',
        'transaction.state.log.replication.factor=1','transaction.state.log.min.isr=1','transaction.state.log.num.partitions=1','offsets.topic.num.partitions=1','auto.create.topics.enable=true',
        'log.message.timestamp.type=LogAppendTime','log.retention.hours=6','log.segment.ms=600000','message.max.bytes=16777216','replica.fetch.max.bytes=16777216','group.initial.rebalance.delay.ms=0'])+'\n')
    kid=invoke([k/'bin/kafka-storage.sh','random-uuid'],env).strip().splitlines()[-1]
    invoke([k/'bin/kafka-storage.sh','format','--standalone','-t',kid,'-c',conf],env)
    spawn('kafka',[k/'bin/kafka-server-start.sh',conf],env)
    def kafka_up():
        with socket.create_connection(('127.0.0.1',broker),1):return True
    wait(kafka_up,80)
    actions='fastslow-actions'; topic='fastslow-work'
    # Flink Agents calls AdminClient to validate the action state's compacted topic.
    invoke([k/'bin/kafka-topics.sh','--bootstrap-server',addr,'--create','--if-not-exists','--topic',actions,'--partitions','1','--replication-factor','1','--config','cleanup.policy=compact'],env)
    topics=(topic,'nav.image.v1','nav.radar.v1','nav.radar.event-offset.v1','nav.revision.v1','sink.fast.v1','sink.slow.v1','sink.entity.v2')
    for destination in topics:
        invoke([k/'bin/kafka-topics.sh','--bootstrap-server',addr,'--create','--if-not-exists','--topic',destination,'--partitions','1','--replication-factor','1'],env)
    prewarm=run/'PrepareTransaction.java'
    prewarm.write_text('''import java.util.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
public class PrepareTransaction {public static void main(String[] args){
var p=new Properties();p.put("bootstrap.servers",args[0]);p.put("transactional.id","private-broker-preflight");
try(var tx=new KafkaProducer<String,String>(p,new StringSerializer(),new StringSerializer())){tx.initTransactions();}}
}''')
    invoke([java+'/bin/java','-cp',str(run/'fast-slow.jar')+':'+str(run/'dist/lib/*'),prewarm,addr],env)
    with contextlib.closing(sqlite3.connect(run/'reports.sqlite')) as db,db:
        db.execute('create table if not exists reports(id text primary key,payload text not null)')
    server=ThreadingHTTPServer(('127.0.0.1',0),Receiver)
    threading.Thread(target=server.serve_forever,daemon=True).start()
    flags=read(old/'job.json')
    roleenv={k:v for k,v in read(old/'environment.json').items() if not k.startswith('AWS_')}
    job=run/'job'; manifest=read(run/'manifest.json'); section=Path(next(iter(next(iter(manifest['clips'].values())).values()))['path']).parts[0]
    flags.update(inputProfile='camera_radar',bootstrapServers=addr,scenarioId='usvtrack-section06',runId='section06-request-benchmark',
          reviewEnabled=True,actionStateKafka=True,actionStateTopic=actions,workTopic=topic,realtimeTopic='sink.fast.v1',
          expectedClips=len(manifest['clips']),replayImageOffset=0,replayRadarOffset=0,sourceIdleTimeoutMs=240000,clipFinishTimeoutMs=600000,
          cameraDetectorModel=str(run/'maritime_yolo11n_640.onnx'),cameraDetectorSha256=hashlib.sha256((run/'maritime_yolo11n_640.onnx').read_bytes()).hexdigest(),
          frameManifest=str(run/'manifest.json'),frames=str(run/'frames'),photoDirectory=str(run/'frames'),photoMaxEdge=448,
          reportEveryFrames=manifest['reportEveryFrames'],batchSlots=11,reviewMaxWaitMs=0,
          vllmMixedInput=True,vllmPhotoInput=False,saveKv=False,asyncKvSnapshot=False,incrementalKv=False,
          recoveryMode='request',visualRecoveryMode='request',modelRoute='embedded',inferenceBackend='vllm',
          vllmAllocatedGpuUuid=gpu,vllmGpuMemoryUtilization=.86,context=16384,maxTokens=512,samplingMode='greedy',
          checkpointMs=30000,maxConcurrentCheckpoints=2,checkpointTimeoutMs=600000,
          checkpoints=(run/'checkpoints').as_uri(),kvSnapshotDirectory=(run/'kv').as_uri(),
          resultEndpoint=f'http://127.0.0.1:{server.server_port}/reports',moduleDir=str(job),auditDirectory=str(run/'audit'),
          batchAuditFile=str(run/'audit/native.jsonl'),reviewEvidenceDirectory=str(run/'frames'))
    for key in ('gguf','mmproj','mmprojSha256','output','photoIndex','testDir','testCheckpointDirectory','kvUploadVerifyMode'):
        flags.pop(key,None)
    if fault:
        flags.update(checkpointMs=2000,maxConcurrentCheckpoints=1,recoveryMode='token_kv' if save_after_fault else 'request',
                     saveKv=save_after_fault)
    vp,fp,dp=ports(3)
    flags['desktopVisualUrl']='http://127.0.0.1:'+str(vp)
    flags.pop('resultEndpoint',None)
    flags.update(checkpointMs=3600000, maxConcurrentCheckpoints=1, sourceIdleTimeoutMs=900000,
                 saveKv=True, asyncKvSnapshot=True, incrementalKv=True, visualRecoveryMode='token_kv',
                 recoveryMode='token_kv', kvSnapshotTimingAudit=True, checkpointPauseTimeoutMs=300000,
                 kvSnapshotStagingDirectory=str(run/'tmp'/'visual-delta-stage'))
    flags.update(batchSlots=11,checkpointMs=30000,maxConcurrentCheckpoints=2,
                 checkpointTimeoutMs=600000,sourceIdleTimeoutMs=86400000,
                 benchmarkReplyWaitSeconds=1200,acceptanceFrameLimit=943,
                 saveKv=True,asyncKvSnapshot=True,incrementalKv=True,kvSnapshotTimingAudit=False,
                 vllmPrefixCaching=False,vllmPrefillTokens=2048,recoveryMode='token_kv',visualRecoveryMode='token_kv')
    vp,fp=41612,41614
    flags.update(checkpointMs=5000,checkpoints='s3://standbytrial/2901/', reviewEnabled=False,
                 bounded=False,saveKv=False,asyncKvSnapshot=False,incrementalKv=False,
                 visualRecoveryMode='independent_kv', recoveryMode='independent_kv',
                 qwenProgressTokenAudit=True,
                 qwenProgressDirectory=str(run/'kv/requests'), qwenProgressStorage='arena',
                 qwenProgressOverflowPolicy='wait', qwenProgressFlushPositions=4, segmentTokens=1,
                 kvSnapshotCopyBatchBlocks=96,kvSnapshotHostBufferBytes=96<<20,
                 kvSnapshotDeviceStagingBytes=192<<20,kvSnapshotDoubleBuffer=True,
                 desktopVisualUrl='http://127.0.0.1:41612', context=12288,
                 python=str(run/'python312/bin/python3.12'))
    flags.pop('vllmAllocatedGpuUuid',None)
    flags.update(runId=run.name,hardwareStandby=True,mediaMode='live',opticalParallelism=1,
                 reviewEnabled=True,expectedClips=0,livePort=18750,liveMaxOutstandingFrames=24,checkpointMs=30000,
                 qwenProgressArenaMode='m8',qwenProgressInitialTokenWalBytes=2<<20,
                 entityTopic='sink.entity.v2',qwenProgressRecomputeTokens='auto',
                 checkpoints='s3://standbytrial/'+run.name+'/')
    flags.pop('frameManifest',None)
    (run/'frames/live-media').mkdir(exist_ok=True)
    write(run/'job.json',flags)
    (run/'kv/requests').mkdir(parents=True)
    http_env=dict(env,VISUAL_BACKEND='vlm_hybrid',VISUAL_PORT=str(vp),VISUAL_FRAME_ROOT=str(run/'frames'),
                  VISUAL_HTTP_RELAY='http://127.0.0.1:'+str(fp)+'/',PYTHONUNBUFFERED='1')
    spawn('frames',['python3','-B','-m','http.server',fp,'--bind','127.0.0.1','--directory',run/'frames'/section],http_env)
    vpython='/home/wyh/venvs/flink-vllm/bin/python'
    cp=str(run/'fast-slow.jar')+':'+str(run/'dist/lib/*')
    spawn('visual',[vpython,'-B','-u',job/'desktop_visual_service.py',run/'job.json','--java',java+'/bin/java','--classpath',cp],http_env)
    wait(lambda:op.open(flags['desktopVisualUrl']+'/health',timeout=1).status==200,50)
    write(run/'fusion.json',{})
    restBase=f'http://127.0.0.1:{rest}'
    def api(u):return json.loads(op.open(restBase+u,timeout=3).read())
    prev=str(old)
    baseSettings={k:v if not isinstance(v,str) else v.replace(prev,str(run)) for k,v in config(old/'conf').items()
                    if not k.startswith(('s3.','security.','flink.hadoop.','external-resource'))}
    baseSettings.update({'jobmanager.rpc.address':'127.0.0.1','rest.address':'127.0.0.1','rest.port':rest,'rest.bind-port':str(rest),
                         'jobmanager.rpc.port':rpc,'blob.server.port':str(blob),'execution.checkpointing.dir':flags['checkpoints'],
                         'execution.checkpointing.interval':'30 s','restart-strategy.type':'fixed-delay','restart-strategy.fixed-delay.attempts':2,'restart-strategy.fixed-delay.delay':'1 s','heartbeat.interval':'1 s','heartbeat.timeout':'12 s','parallelism.default':1,
                         'process.working-dir':str(run/'working'),'io.tmp.dirs':str(run/'tmp')})
    if fault:
        baseSettings.update({'execution.checkpointing.interval':'2 s','restart-strategy.type':'fixed-delay',
            'restart-strategy.fixed-delay.attempts':2,'restart-strategy.fixed-delay.delay':'2 s',
            'heartbeat.interval':'1 s','heartbeat.timeout':'15 s'})
    from arm import settings,HOSTS
    baseSettings.update({'execution.checkpointing.interval':'30 s','restart-strategy.fixed-delay.attempts':100,
                          'jobmanager.execution.failover-strategy':'region','heartbeat.interval':'2 s','heartbeat.timeout':'8 s'})
    write(run/'base-settings.json',baseSettings)
    initial=dict(os.environ,**{k:v.replace(prev,str(run)) if isinstance(v,str) else v for k,v in roleenv.items()})
    initial.update(HOME=str(run/'home'),TMPDIR=str(run/'tmp'),FLINK_LOG_DIR=str(run/'logs'),
                   FLINK_PID_DIR=str(run/'tmp'),FLINK_HOME=str(run/'dist'),
                   XDG_CACHE_HOME=str(run/'home/cache'),PYTHONDONTWRITEBYTECODE='1')
    initial.update(read(run/'s3-env.json'))
    relay_env={k:v for k,v in initial.items() if k not in ('PYTHONHOME','PYTHONPATH','LD_LIBRARY_PATH','LD_PRELOAD')}
    (run/'objects').mkdir()
    weed=base/'runs/ck10-storage-r1/bin/weed'
    spawn('weed',[weed,'mini','-dir='+str(run/'objects'),'-bucket=standbytrial','-master.volumeSizeLimitMB=16',
             '-volume.max=0','-admin.ui=false','-admin.port.legacy=0','-master.telemetry=false',
             '-ip=127.0.0.1','-ip.bind=127.0.0.1','-s3.port=41616','-s3.port.grpc=41646',
             '-master.port=41641','-master.port.grpc=41647','-filer.port=41642','-filer.port.grpc=41648',
             '-volume.port=41643','-volume.port.grpc=41649'],initial)
    wait(lambda:socket.create_connection(('127.0.0.1',41616),1).close() is None,45)
    for name,port in (('kafka',41610),('visual',41612),('frames',41614),('s3',41616)):
        spawn(name+'-tls',['python3','-B','link.py','server',HOSTS['gpu'],port+1,'127.0.0.1',port],relay_env)
    spawn('rest-client',['python3','-B','link.py','client','127.0.0.1',41626,HOSTS['manager'],41633],relay_env)
    (run/'arm-ready').touch()
    wait(lambda:(run/'remote-launched').exists(),900)

    def launch_decoder(role):
        card={'decoder-0': 'GPU-7768a190-4aba-df0d-1eca-9ee64f4ef2a2', 'decoder-2': 'GPU-15505993-6c44-3058-3ef2-d3209c8c6cca', 'decoder-3': 'GPU-dffa6929-db6d-ef54-bd94-9d6ce9b9eaec'}[role]
        busy=subprocess.check_output(['nvidia-smi','-i',card,'--query-compute-apps=pid','--format=csv,noheader'],text=True).strip()
        from standby_live import available
        if not available(card): raise RuntimeError('GPU has insufficient free memory')
        rc=run/('conf-'+role)
        shutil.copytree(run/'conf',rc,symlinks=True)
        tport,dport=ports(2)
        c=settings(baseSettings,'gpu',role,tport,dport)
        save(rc,c)
        v=Path('/home/wyh/venvs/flink-vllm')
        pyhome=Path('/home/wyh/.local/share/uv/python/cpython-3.12.16-linux-x86_64-gnu')
        inventory=subprocess.check_output(['nvidia-smi','--query-gpu=pci.bus_id,uuid','--format=csv,noheader'],text=True)
        ordinal=next(i for i,row in enumerate(sorted(inventory.splitlines())) if row.split(',')[1].strip()==card)
        e=dict(initial,FLINK_CONF_DIR=str(rc),FLINK_IDENT_STRING=run.name+'-'+role,
               TMPDIR=c['io.tmp.dirs'],FLINK_PID_DIR=c['io.tmp.dirs'],
               PYTHONHOME=str(pyhome),PYTHONPATH=os.pathsep.join(map(str,(job,v/'lib/python3.12/site-packages',flags['pemjaPythonPackages']))),
               PATH=str(v/'bin')+':'+os.defpath,LD_LIBRARY_PATH=str(pyhome/'lib')+':/usr/local/cuda-12.8/lib64',
               LD_PRELOAD=java+'/lib/libjsig.so',CUDA_VISIBLE_DEVICES=str(ordinal),FLINK_DECODER_GPU_UUID=card,
               CUDA_DEVICE_ORDER='PCI_BUS_ID',HF_HUB_OFFLINE='1',VLLM_ENABLE_V1_MULTIPROCESSING='0',VLLM_NO_USAGE_STATS='1',
               TORCHINDUCTOR_CACHE_DIR=str(run/'data/inductor'),VLLM_CACHE_ROOT=str(run/'data/vllm'),
               HF_HOME=str(run/'data/hf'),TRITON_CACHE_DIR=str(run/'data/triton'))
        return spawn(role,[run/'dist/bin/taskmanager.sh','start-foreground'],e)

    launch_decoder('decoder-3')
    prod=[java+'/bin/java','-cp',str(run/'fast-slow.jar')+':'+str(run/'dist/lib/*'),
          'cn.ship716.nav.cluster.KafkaReplayProducer','--bootstrap',addr,'--scenario-dir',run/'frames'/section,
          '--scenario','usvtrack-section06','--run-id','section06-request-benchmark','--pace-factor','0']
    from standby_live import verify
    return verify(run, base, java, flags, op, restBase, api, procs, spawn, launch_decoder, env, wait)

if __name__=='__main__':
    try: result=main()
    except BaseException: result=dict(finished=False,error=traceback.format_exc());print(result['error'],flush=True)
    finally:
        stop()
        result['cleanup']=cleanup()
        write(run/'result.part',result)
        (run/'result.part').replace(run/'result.json')
        print(result,flush=True)
