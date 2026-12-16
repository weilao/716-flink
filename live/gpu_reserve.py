"""GPU identity, capacity and TaskManager launch for the online pool."""
import math
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

RESERVE_CARDS = {
    "decoder-4": "GPU-1cb8da00-b855-c058-093a-c13216b909c1",
    "decoder-5": "GPU-01248f88-8cb6-c913-232d-2634c57ad8e4",
}


def required_mib(total):
    return math.ceil(.86 * total + 256)


def capacity(uuid):
    values = subprocess.check_output(["nvidia-smi", "-i", uuid,
        "--query-gpu=memory.free,memory.total", "--format=csv,noheader,nounits"], text=True)
    free, total = map(int, values.strip().split(","))
    return free, required_mib(total)


def start_decoder(run, role, uuid, initial, flags, common, spawn):
    from arm import settings
    from smoke import ports, save

    free, required = capacity(uuid)
    if free < required:
        raise RuntimeError(f"{role}: {free} MiB free, {required} required")
    conf = run / ("conf-" + role)
    if not conf.exists():
        shutil.copytree(run / "conf", conf, symlinks=True)
    cfg = settings(common, "gpu", role, *ports(2))
    pool = run / "qwen-warm"
    enabled = pool / "enabled.json"
    resident = enabled.is_file() and json.loads(enabled.read_bytes()).get(role) == uuid
    if resident:
        cfg["env.java.opts.taskmanager"] = cfg.get("env.java.opts.taskmanager", "") + f" -javaagent:{pool}/agent.jar={pool}"
    save(conf, cfg)
    venv = Path("/home/wyh/venvs/flink-vllm")
    pyhome = Path("/home/wyh/.local/share/uv/python/cpython-3.12.16-linux-x86_64-gnu")
    inventory = subprocess.check_output(["nvidia-smi","--query-gpu=pci.bus_id,uuid",
                                         "--format=csv,noheader"],text=True)
    devices = [line.split(",")[1].strip() for line in sorted(inventory.splitlines())]
    ordinal = devices.index(uuid)
    env = dict(initial, FLINK_CONF_DIR=str(conf), FLINK_IDENT_STRING=run.name+"-"+role,
               TMPDIR=cfg["io.tmp.dirs"], FLINK_PID_DIR=cfg["io.tmp.dirs"],
               PYTHONHOME=str(pyhome), PYTHONPATH=os.pathsep.join(map(str, (run/"job",
                   venv/"lib/python3.12/site-packages", flags["pemjaPythonPackages"]))),
               PATH=str(venv/"bin")+":"+os.defpath, LD_LIBRARY_PATH=str(pyhome/"lib")+":/usr/local/cuda-12.8/lib64",
               LD_PRELOAD="/home/wyh/apps/jdk17/lib/libjsig.so", CUDA_VISIBLE_DEVICES=str(ordinal),
               FLINK_DECODER_GPU_UUID=uuid, CUDA_DEVICE_ORDER="PCI_BUS_ID", HF_HUB_OFFLINE="1",
               VLLM_ENABLE_V1_MULTIPROCESSING="0", VLLM_NO_USAGE_STATS="1",
               TORCHINDUCTOR_CACHE_DIR=str(run/"data/inductor"), VLLM_CACHE_ROOT=str(run/"data/vllm"),
               HF_HOME=str(run/"data/hf"), TRITON_CACHE_DIR=str(run/"data/triton"))
    kv_cache_gib = flags.get("qwenKvCacheGiBByRole", {}).get(role)
    env.pop("FLINK_DECODER_KV_CACHE_BYTES", None)
    if kv_cache_gib is not None:
        if type(kv_cache_gib) is not int or kv_cache_gib <= 0:
            raise ValueError(f"{role}: expected a positive integer KV cache size in GiB")
        env["FLINK_DECODER_KV_CACHE_BYTES"] = str(kv_cache_gib * (1 << 30))
    if resident:
        env.update(QWEN_POOL_PYTHON=flags["vllmPython"], QWEN_POOL_MODULES=flags["moduleDir"],
                   QWEN_POOL_STATUS=str(pool / (role+"-warm.json")), QWEN_POOL_ROLE=role,
                   QWEN_POOL_CONFIG=str(run / "job.json"))
    return spawn(role, [run/"dist/bin/taskmanager.sh","start-foreground"], env)


def live_environment(run):
    from smoke import old, read

    initial = dict(os.environ)
    initial.update({k:v.replace(str(old),str(run)) for k,v in read(old/"environment.json").items()
                    if not k.startswith("AWS_")})
    initial.update(HOME=str(run/"home"), FLINK_HOME=str(run/"dist"), FLINK_LOG_DIR=str(run/"logs"),
                   XDG_CACHE_HOME=str(run/"home/cache"), PYTHONDONTWRITEBYTECODE="1")
    initial.update(read(run/"s3-env.json"))
    return initial


def join_live(job_id, owner_pid, owner_start, role="decoder-5"):
    """Admission for an already running supervisor whose initial pool is fixed."""
    import fcntl
    import signal
    from select import poll, POLLIN
    from smoke import read, run

    assert read(run/"online-job.json")["jobId"] == job_id == read(run/"standby-control.json")["jobId"]
    uuid = RESERVE_CARDS[role]
    assert read(run/"gpu-pool.json")[role] == uuid
    lock = (run/(role+"-admission.lock")).open("a")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    owner = int((run/"supervisor.pid").read_text())
    assert owner == int(owner_pid)
    owner_fd = os.pidfd_open(owner)
    watcher = poll()
    watcher.register(owner_fd, POLLIN)
    assert Path(f"/proc/{owner}/stat").read_text().rsplit(") ", 1)[1].split()[19] == owner_start
    initial = live_environment(run)
    child = None
    def spawn(role, cmd, env):
        with (run/"logs"/(role+".log")).open("ab") as log:
            return subprocess.Popen(cmd, cwd=run, env=env, stdin=subprocess.DEVNULL,
                                    stdout=log, stderr=subprocess.STDOUT)
    try:
        print("Monitoring", role, job_id, flush=True)
        while not watcher.poll(0) and not (run/"stop-live").exists() and not (run/"result.json").exists():
            if child is None:
                try:
                    free, required = capacity(uuid)
                    if free >= required:
                        child = start_decoder(run, role, uuid, initial,
                                              read(run/"job.json"), read(run/"base-settings.json"), spawn)
                        print("Started", role, child.pid, flush=True)
                except (OSError, subprocess.SubprocessError, RuntimeError) as exc:
                    print("Admission pending", exc, flush=True)
            elif child.poll() is not None:
                break  # Respect an explicit stop from the demo console.
            watcher.poll(15000)
    finally:
        if child is not None and child.poll() is None:
            child.send_signal(signal.SIGTERM)
            try:
                child.wait(25)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
        os.close(owner_fd)
        lock.close()


if __name__ == "__main__":
    join_live(*sys.argv[1:])
