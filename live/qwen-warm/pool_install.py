"""Wire the resident engine into the existing session deployment."""
import os
from pathlib import Path

q=Path(__file__).resolve().parent
root=q.parent

def replace(filename, changes):
    p=root/filename
    text=p.read_text()
    for old,new in changes:
        if new in text: continue
        if text.count(old)!=1: raise RuntimeError("Unexpected "+filename+" at "+old[:48])
        text=text.replace(old,new)
    compile(text,str(p),"exec")
    temp=p.with_suffix(".gpu-warm-next")
    temp.write_text(text)
    os.replace(temp,p)

replace("gpu_reserve.py",[
    ("import math\n","import math\nimport json\n"),
    ("    save(conf, cfg)",'''    pool = run / "qwen-warm"
    enabled = pool / "enabled.json"
    resident = enabled.is_file() and json.loads(enabled.read_bytes()).get(role) == uuid
    if resident:
        cfg["env.java.opts.taskmanager"] = cfg.get("env.java.opts.taskmanager", "") + f" -javaagent:{pool}/agent.jar={pool}"
    save(conf, cfg)'''),
    ("    return spawn(role,",'''    if resident:
        env.update(QWEN_POOL_PYTHON=flags["vllmPython"], QWEN_POOL_MODULES=flags["moduleDir"],
                   QWEN_POOL_STATUS=str(pool / (role+"-warm.json")), QWEN_POOL_ROLE=role,
                   QWEN_POOL_CONFIG=str(run / "job.json"))
    return spawn(role,''')])
replace("lifecycle.py",[("ROOT/'warm-standby/entry.jar'","ROOT/'qwen-warm/entry.jar'")])
replace("session_server.py",[
    ("from urllib.parse import urlsplit","from pathlib import Path\nfrom urllib.parse import urlsplit"),
    ("def inventory():",'''def resident_state(role):
    if role not in gpus: return ""
    try:
        row=json.loads((ROOT/"qwen-warm"/(role+"-warm.json")).read_bytes())
        pid,birth,_=json.loads((ROOT/(role+"-child.json")).read_bytes())
        proc=Path("/proc",str(pid))
        args=(proc/"cmdline").read_bytes().split(b"\\0")
        if (row["pid"]==pid and row["role"]==role and row["gpu"]==gpus[role] and
            str(birth)==row["birth"]==(proc/"stat").read_text().rsplit(") ",1)[1].split()[19] and
            os.fsencode(ROOT/("conf-"+role)) in args and b"org.apache.flink.runtime.taskexecutor.TaskManagerRunner" in args):
            return row["state"]
    except (OSError,ValueError,IndexError,KeyError):
        pass
    return ""

def inventory():'''),
    ('eligible=vals[u][0]>=required_mib(vals[u][1])','eligible=(resident_state(r)=="warm" or (not resident_state(r) and vals[u][0]>=required_mib(vals[u][1])))'),
    ("body.get('warmState','')","(resident_state(role) if role in gpus else body.get('warmState',''))")])
