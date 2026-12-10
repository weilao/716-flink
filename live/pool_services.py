"""Run the Session pool's private Kafka, shared checkpoints and authenticated links."""
import json,os,signal,subprocess,time,sys
from pathlib import Path
from arm import HOSTS, RUN, ROOT
d=RUN
env=dict(os.environ,JAVA_HOME='/home/wyh/apps/jdk17',HOME=str(d/'home'),TMPDIR=str(d/'tmp'),LOG_DIR=str(d/'logs'),KAFKA_OPTS='-XX:-UsePerfData -Djava.io.tmpdir='+str(d/'tmp')+' -Duser.home='+str(d/'home'),KAFKA_HEAP_OPTS='-Xms128m -Xmx700m')
env.update(json.loads((d/'s3-env.json').read_bytes()))
children={}
def launch(n,cmd):
    with (d/'logs'/(n+'.log')).open('ab') as f:
        children[n]=subprocess.Popen(list(map(str,cmd)),stdin=subprocess.DEVNULL,stdout=f,stderr=f,env=env,start_new_session=True)
def onterm(*_):raise SystemExit()
signal.signal(signal.SIGTERM,onterm)
try:
    data=d/'data/kafka';cfg=d/'broker.properties';k=d/'kafka/bin'
    if not (data/'meta.properties').exists():
        cluster=subprocess.check_output([k/'kafka-storage.sh','random-uuid'],env=env,text=True).strip().splitlines()[-1]
        subprocess.run([k/'kafka-storage.sh','format','--standalone','-t',cluster,'-c',cfg],env=env,check=True)
    launch('broker',[k/'kafka-server-start.sh',cfg])
    weed=ROOT/'runs/ck10-storage-r1/bin/weed'
    args=[weed,'mini','-dir='+str(d/'objects'),'-bucket=standbytrial','-master.volumeSizeLimitMB=16','-volume.max=0','-admin.ui=false','-admin.port.legacy=0','-master.telemetry=false','-ip=127.0.0.1','-ip.bind=127.0.0.1','-s3.port=42616','-s3.port.grpc=42646','-master.port=42641','-master.port.grpc=42647','-filer.port=42642','-filer.port.grpc=42648','-volume.port=42643','-volume.port.grpc=42649']
    (d/'objects').mkdir(exist_ok=True);launch('storage',args)
    for n,p in [('kafka',42610),('visual',42612),('s3',42616),('commands',42634)]:
        launch(n+'-tls',['python3','-B','link.py','server',HOSTS['gpu'],p+1,'127.0.0.1',p])
    launch('rest-client',['python3','-B','link.py','client','127.0.0.1',17481,HOSTS['manager'],42633])
    while not (d/'pool.stop').exists():
        for n,proc in children.items():
            if proc.poll() is not None:raise RuntimeError(n+' exited '+str(proc.returncode))
        time.sleep(3)
finally:
    for child in reversed(list(children.values())):
        if child.poll() is None:os.killpg(child.pid,signal.SIGTERM)
    for child in children.values():
        try:child.wait(20)
        except subprocess.TimeoutExpired:os.killpg(child.pid,signal.SIGKILL)
