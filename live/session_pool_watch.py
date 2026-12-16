"""Node-local supervisor. Upgrade a legacy guard only after its own TM has exited."""
import fcntl
import http.client
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from arm import HOSTS, RUN, read
from link import tls

HOST=sys.argv[1]
context=tls(False)
key=(RUN/'worker.secret').read_text().strip()

def args(pid):
    try:return (Path('/proc')/str(pid)/'cmdline').read_bytes().split(b'\0')
    except OSError:return []

def children(pid):
    try:return list(map(int,Path(f'/proc/{pid}/task/{pid}/children').read_text().split()))
    except OSError:return []

def guard(role):
    file=RUN/(role+'-guard.pid')
    if not file.exists():return None
    pid=int(file.read_text())
    expected=[b'python3',b'-B',b'-u',b'session_worker.py',HOST.encode(),role.encode(),b'']
    wrapper=args(pid)
    bound=any(wrapper[i:i+2]==[b'--chdir',os.fsencode(RUN)] for i in range(len(wrapper)-1))
    for n in [pid]+children(pid):
        a=args(n)
        if a==expected and (bound or Path(f'/proc/{n}/cwd').resolve()==RUN):return n
    return None

def has_children(pid):
    for child in children(pid):
        try:
            if Path(f'/proc/{child}/stat').read_text().rsplit(') ',1)[1][0]!='Z':return True
        except FileNotFoundError:pass
    return False

def retire_when_empty(role,pid):
    if has_children(pid) or guard(role)!=pid:return
    try:
        os.kill(pid,signal.SIGSTOP)
        for _ in range(20):
            state=Path(f'/proc/{pid}/stat').read_text().rsplit(') ',1)[1][0]
            if state in 'Tt':break
            time.sleep(.005)
        if state in 'Tt' and guard(role)==pid and not has_children(pid):
            os.kill(pid,signal.SIGTERM)
    finally:
        if guard(role)==pid:os.kill(pid,signal.SIGCONT)

def legacy_status(role):
    c=http.client.HTTPSConnection(HOSTS['gpu'],42635,context=context,timeout=1)
    try:
        c.request('POST','/internal/rejoin',json.dumps(dict(role=role,detail='节点在线，原守护进程监控中')),{'Content-Type':'application/json','Authorization':'Bearer '+key})
        c.getresponse().read()
    finally:c.close()

def main():
    lock=(RUN/'session-pool-watch.lock').open('a')
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    active={};next_attempt={};next_heartbeat={}
    while not (RUN/'pool.stop').exists():
        roles=read(RUN/'pool.json')['roles']
        for role in (r for r,h in roles.items() if h==HOST):
            try:
                pid=guard(role)
                if pid:
                    if time.monotonic()>=next_heartbeat.get(role,0):
                        next_heartbeat[role]=time.monotonic()+2
                        try:legacy_status(role)
                        except (OSError,http.client.HTTPException):pass
                    retire_when_empty(role,pid)
                    continue
                current=active.get(role)
                if current and current.poll() is None:continue
                if time.monotonic()<next_attempt.get(role,0):continue
                # The worker takes a per-role flock before it does anything to a TM.
                # A restarted node supervisor can observe that lock without starting duplicate workers.
                with (RUN/(role+'-v2.lock')).open('a') as test:
                    try:fcntl.flock(test,fcntl.LOCK_EX|fcntl.LOCK_NB)
                    except BlockingIOError:continue
                with (RUN/'logs'/(role+'-guard-v2.log')).open('ab') as out:
                    active[role]=subprocess.Popen([sys.executable,'-B','-u','session_worker_v2.py',HOST,role],cwd=RUN,
                        stdin=subprocess.DEVNULL,stdout=out,stderr=out,start_new_session=True)
                next_attempt[role]=time.monotonic()+2
            except (OSError,ValueError) as e:print(role,type(e).__name__,str(e),flush=True)
        time.sleep(.4)

if __name__=='__main__':main()
