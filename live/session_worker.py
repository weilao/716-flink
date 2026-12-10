"""Run one supervised slot in this demo's persistent Session pool."""
import json, os, secrets, signal, subprocess, sys, time, http.client
from pathlib import Path
from arm import HOSTS, read, RUN
from link import tls

host,role=sys.argv[1:]
pool=read(RUN/'pool.json')
assert pool['roles'].get(role)==host
token=(RUN/'worker.secret').read_text().strip()
def command(pid, incarnation):
    c=http.client.HTTPSConnection(HOSTS['gpu'],42635,timeout=2,context=tls(False))
    try:
        c.request('POST','/internal/worker', json.dumps(dict(role=role,pid=pid,incarnation=incarnation)), {'Authorization':'Bearer '+token,'Content-Type':'application/json'})
        r=c.getresponse()
        if r.status!=200: return False
        return json.loads(r.read()).get('stop') is True
    finally:c.close()

def launch():
    def spawn(n,cmd,env):
        with (RUN/'logs'/(n+'.log')).open('ab') as log:
            return subprocess.Popen(cmd,cwd=RUN,stdin=subprocess.DEVNULL,stdout=log,stderr=log,env=env)
    if host!='gpu':return spawn(role,['python3','-B','arm.py',host,role],os.environ)
    from gpu_reserve import start_decoder,live_environment
    return start_decoder(RUN,role,read(RUN/'gpu-pool.json')[role],live_environment(RUN),read(RUN/'job.json'),read(RUN/'base-settings.json'),spawn)
def exit_now(*_):raise SystemExit()
signal.signal(signal.SIGTERM,exit_now)
child=None
try:
    while not (RUN/'pool.stop').exists():
        if child is None:
            try: child=launch()
            except (OSError,subprocess.SubprocessError,RuntimeError) as e:
                print('Waiting for slot',role,str(e),flush=True);time.sleep(15);continue
            incarnation=secrets.token_hex(16)
            print('Started',role,child.pid,flush=True)
        if child.poll() is not None:
            print('Exited',role,child.returncode,flush=True);child=None;time.sleep(12);continue
        try:
            if command(child.pid,incarnation):
                child.terminate()
        except (OSError,ValueError,http.client.HTTPException):pass
        time.sleep(3)
finally:
    if child and child.poll() is None:
        child.terminate()
        try:child.wait(20)
        except subprocess.TimeoutExpired:child.kill();child.wait()
