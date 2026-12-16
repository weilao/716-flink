"""Keep one Session TM available. Adopt a live child after worker replacement."""
import fcntl
import http.client
import json
import os
import secrets
import signal
import subprocess
import sys
import time
from pathlib import Path
from arm import HOSTS, read, RUN
from link import tls

HOST,ROLE=sys.argv[1:]
assert read(RUN/'pool.json')['roles'][ROLE]==HOST
TAG=(RUN.name+'-'+ROLE).encode()
STATE=RUN/(ROLE+'-child.json')
SECRET=(RUN/'worker.secret').read_text().strip()
TLS=tls(False)

def rpc(path, data):
    conn=http.client.HTTPSConnection(HOSTS['gpu'],42635,timeout=2,context=TLS)
    try:
        conn.request('POST',path,json.dumps(dict(data,role=ROLE)),{'Authorization':'Bearer '+SECRET,'Content-Type':'application/json'})
        resp=conn.getresponse()
        if resp.status!=200:raise OSError('control HTTP '+str(resp.status))
        return json.loads(resp.read())
    finally:conn.close()

def birth(pid):
    try:
        stat=Path('/proc',str(pid),'stat').read_text().rsplit(') ',1)[1].split()
        return stat[19] if stat[0]!='Z' else None
    except (OSError,IndexError):return None

def record(pid,inc=None):
    born=birth(pid)
    if not born:return None
    val=[pid,born,inc or secrets.token_hex(16)]
    tmp=STATE.with_suffix('.next');tmp.write_text(json.dumps(val));tmp.replace(STATE)
    return val

def owned():
    if STATE.exists():
        pid,started,inc=read(STATE)
        if birth(pid)==started:return [pid,started,inc]
    for proc in Path('/proc').glob('[0-9]*'):
        try:
            args=(proc/'cmdline').read_bytes().split(b'\0')
            if b'org.apache.flink.runtime.taskexecutor.TaskManagerRunner' not in args:continue
            i=args.index(b'--configDir') if b'--configDir' in args else -2
            if args[i+1]!=os.fsencode(RUN/('conf-'+ROLE)):continue
            return record(int(proc.name))
        except OSError:continue
    return None

def spawn(name,argv,env):
    with (RUN/'logs'/(name+'.log')).open('ab') as log:
        return subprocess.Popen(argv,cwd=RUN,stdout=log,stderr=log,stdin=subprocess.DEVNULL,env=env,start_new_session=True)

def launch():
    if HOST!='gpu':return spawn(ROLE,['python3','-B','arm.py',HOST,ROLE],os.environ)
    from gpu_reserve import start_decoder,live_environment
    return start_decoder(RUN,ROLE,read(RUN/'gpu-pool.json')[ROLE],live_environment(RUN),read(RUN/'job.json'),read(RUN/'base-settings.json'),spawn)

def main():
    guard=(RUN/(ROLE+'-v2.lock')).open('a')
    fcntl.flock(guard,fcntl.LOCK_EX|fcntl.LOCK_NB)
    instance=owned(); child=None; last_ticket=None; retry=0.; gone=None if instance else time.monotonic(); failures=0
    info='守护就绪'
    while not (RUN/'pool.stop').exists() and read(RUN/'pool.json')['roles'].get(ROLE)==HOST:
        now=time.monotonic()
        if child is not None and child.poll() is not None:child=None
        if instance and birth(instance[0])!=instance[1]:
            instance=None;gone=now;info='旧进程已退出，等待备用机接管'
        thermal=''
        if instance and ROLE.startswith('detector-'):
            try:
                marker=read(RUN/'warm-standby'/(ROLE+'-warm.json'))
                if marker['pid']==instance[0] and birth(instance[0])==instance[1]:
                    thermal=marker['state']
            except (OSError, ValueError, KeyError):pass
        try:policy=rpc('/internal/rejoin',{'detail':info,'warmState':thermal})
        except (OSError,ValueError,http.client.HTTPException):policy={}
        if instance:
            try:
                if rpc('/internal/worker',dict(pid=instance[0],incarnation=instance[2])).get('stop'):
                    if birth(instance[0])==instance[1]:os.kill(instance[0],signal.SIGTERM)
                if policy.get('fresh') and policy.get('registered'):
                    failures=0;info='已在 JobManager 注册'
                else:info='进程已启动，等待 JobManager 注册'
            except (OSError,ValueError,http.client.HTTPException):pass
        else:
            ticket=policy.get('ticket')
            if ticket and ticket!=last_ticket:last_ticket=ticket;retry=0.
            ready=(gone is None or policy.get('fresh') and not policy.get('registered') and
                   (policy.get('takeover') or policy.get('phase')!='RUNNING') or now-gone>=8)
            if ready and now>=retry:
                try:
                    instance=owned()
                    if not instance:
                        child=launch();instance=record(child.pid)
                        if not instance:raise OSError('TM 未能启动')
                    failures+=1;retry=now+min(15,2**min(failures,4))
                    info='进程已启动，等待 JobManager 注册';print(ROLE,info,instance[0],flush=True)
                except (OSError,RuntimeError,subprocess.SubprocessError) as e:
                    failures+=1;retry=now+min(15,2**min(failures,4));info=str(e)[:120]
        time.sleep(.5)
    if instance and birth(instance[0])==instance[1]:os.kill(instance[0],signal.SIGTERM)

if __name__=='__main__':main()
