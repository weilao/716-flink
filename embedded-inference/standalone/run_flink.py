import os,sys,json,subprocess as sp,shutil,hashlib,time,re,urllib.request as url
from pathlib import Path
from tempfile import NamedTemporaryFile
b=Path('/home/wyh/716-flink');os.chdir(b);os.umask(0o077)
assert b.resolve()==b
for n in ['app','tools','config','logs','tmp','cache','data','run','share']:
 p=b/n;assert p.resolve()==p;p.mkdir(exist_ok=True)
os.environ.update(HOME='/home/wyh',TMPDIR=str(b/'tmp'),XDG_CACHE_HOME=str(b/'cache'),PYTHONDONTWRITEBYTECODE='1')
def spawn(tag,cmd,env=None):
 pf=b/'run'/(tag+'.pid')
 if pf.exists():
  pid=int(pf.read_text())
  if Path('/proc',str(pid)).exists() and b.as_posix().encode() in Path('/proc',str(pid),'environ').read_bytes():return pid
 with (b/'logs'/(tag+'.log')).open('ab') as log:
  proc=sp.Popen(cmd,cwd=b,env=env or os.environ,stdin=sp.DEVNULL,stdout=log,stderr=sp.STDOUT,start_new_session=True)
 pf.write_text(str(proc.pid));return proc.pid
def fetch(name,sha):
 dest=b/'cache'/name
 if not dest.exists():
  with url.urlopen('http://192.168.225.77:17477/distribution/'+name,timeout=120) as r,dest.with_suffix('.partial').open('wb') as out:shutil.copyfileobj(r,out,1048576)
  dest.with_suffix('.partial').replace(dest)
 h=hashlib.sha256()
 with dest.open('rb') as src:
  for chunk in iter(lambda:src.read(1048576),b''):h.update(chunk)
 assert h.hexdigest()==sha,name
 return dest

def stage_optical(rows, directory, source_prefix):
    folder = Path(directory).resolve()
    if b not in folder.parents:
        raise ValueError('optical artifact directory must be under the project root')
    folder.mkdir(parents=True, exist_ok=True)
    for record in rows:
        if record.get('event', {}).get('modality') != 'optical':
            continue
        source = record['artifact_url']
        name = source.rsplit('/', 1)[-1]
        if (source != source_prefix + name or len(name) != 68 or not name.endswith('.npz')
                or any(c not in '0123456789abcdef' for c in name[:-4])):
            raise ValueError('invalid optical replay artifact')
        target = folder / name
        if target.is_symlink():
            raise ValueError('local optical artifact is a symbolic link')
        digest = record.get('artifact_sha256')
        if digest is not None and target.is_file() and hashlib.sha256(target.read_bytes()).hexdigest() == digest:
            continue
        temp = None
        try:
            with url.urlopen(source, timeout=180) as response, NamedTemporaryFile(dir=folder, delete=False) as out:
                temp = Path(out.name)
                shutil.copyfileobj(response, out, 1024 * 1024)
            if digest is not None and hashlib.sha256(temp.read_bytes()).hexdigest() != digest:
                raise ValueError('optical archive checksum mismatch: ' + name)
            temp.replace(target)
        finally:
            if temp is not None and temp.exists():
                temp.unlink()


def vllm_environment(config, role_env):
    # Query the GPU interpreter before starting the JVM. The legacy GPU profile
    # points PYTHONHOME and PYTHONPATH at the standalone llama.cpp distribution.
    executable = config.get("vllmPython", config["python"])
    role_env["PATH"] = os.pathsep.join([str(Path(executable).parent), role_env.get("PATH", os.defpath)])
    probe_env = dict(role_env)
    for name in ("PYTHONHOME", "PYTHONPATH", "PYTHONUSERBASE"):
        probe_env.pop(name, None)
    probe = ("import sys,sysconfig,json,importlib.metadata;"
             "print(json.dumps([sys.base_prefix,sys.path,sysconfig.get_config_var('LIBDIR'),"
             "importlib.metadata.version('vllm')]))")
    base_prefix, paths, libdir, version = json.loads(sp.check_output(
        [executable, "-I", "-c", probe], env=probe_env, text=True))
    if version != "0.18.0":
        raise ValueError(f"Expected vLLM 0.18.0 in {executable}, got {version}")
    role_env["PYTHONHOME"] = base_prefix
    python_paths = [config["moduleDir"], *(p for p in paths if p)]
    pemja_packages = config.get("pemjaPythonPackages")
    if pemja_packages:
        python_paths.append(pemja_packages)
    role_env["PYTHONPATH"] = os.pathsep.join(python_paths)
    libraries = [p for p in role_env.get("LD_LIBRARY_PATH", "").split(os.pathsep)
                 if p and "/releases/embedded-v1/" not in p]
    role_env["LD_LIBRARY_PATH"] = os.pathsep.join(dict.fromkeys([libdir, *libraries])) if libdir else os.pathsep.join(libraries)
    role_env["VLLM_ENABLE_V1_MULTIPROCESSING"] = "0"
    role_env["HF_HUB_OFFLINE"] = "1"
    role_env["VLLM_CACHE_ROOT"] = str(b / "cache" / "vllm")
    role_env["HF_HOME"] = str(b / "cache" / "huggingface")
    role_env["TRITON_CACHE_DIR"] = str(b / "cache" / "triton")
    # vLLM 0.18 expects a numeric ordinal here. Preserve the GPU already assigned
    # to this TM, including when the old profile supplied its UUID.
    allocated = role_env.get("CUDA_VISIBLE_DEVICES", "")
    if not allocated or "," in allocated:
        raise ValueError("Configure exactly one allocated GPU for the vLLM TaskManager")
    expected_gpu = (role_env.get("FLINK_DECODER_GPU_UUID") or config.get("vllmAllocatedGpuUuid", "")).lower().removeprefix("gpu-")
    if config.get("qwenParallelism",1)>1 and not role_env.get("FLINK_DECODER_GPU_UUID"):
        raise ValueError("Set FLINK_DECODER_GPU_UUID on each decoder TaskManager")
    if allocated.lower().startswith("gpu-") and expected_gpu and allocated[4:].lower() != expected_gpu:
        raise ValueError("GPU role allocation differs from vllmAllocatedGpuUuid")
    cuda_probe = ("import torch; assert torch.cuda.device_count()==1; "
                  "print(torch.cuda.get_device_properties(0).uuid)")
    def visible_uuid():
        value = sp.check_output([executable, "-c", cuda_probe], env=role_env, text=True).strip().lower()
        return value.removeprefix("gpu-")
    uuid = visible_uuid()
    if expected_gpu and uuid != expected_gpu:
        raise ValueError("Visible GPU differs from vllmAllocatedGpuUuid")
    inventory = sp.check_output(["nvidia-smi", "--query-gpu=pci.bus_id,uuid",
                                 "--format=csv,noheader"], env=role_env, text=True)
    by_pci = []
    for line in inventory.splitlines():
        bus_id, gpu_id = (s.strip().lower() for s in line.split(","))
        by_pci.append((bus_id, gpu_id.removeprefix("gpu-")))
    ordinals = [index for index, (_, gpu_id) in enumerate(sorted(by_pci)) if gpu_id == uuid]
    if len(ordinals) != 1:
        raise ValueError(f"Allocated GPU {uuid} is missing from the PCI inventory")
    role_env.update(CUDA_DEVICE_ORDER="PCI_BUS_ID", CUDA_VISIBLE_DEVICES=str(ordinals[0]))
    if visible_uuid() != uuid:
        raise ValueError("PCI ordinal resolves to a different GPU; check container device visibility")
    print("GPU TaskManager assigned UUID", uuid, "PCI ordinal", ordinals[0], flush=True)


def preload_jvm_signals(flink_home, role_env):
    # Use Flink's own launcher selection: env.java.home in config.yaml can
    # override JAVA_HOME, and PATH's java may be a wrapper or a symlink.
    conf = Path(role_env.get("FLINK_CONF_DIR") or flink_home / "conf") / "config.yaml"
    probe = sp.run(["bash", "-ec",
                    'source "$1"; setJavaRun "$2"; exec "$JAVA_RUN" -XshowSettings:properties -version',
                    "flink-java", str(flink_home / "bin/bash-java-utils.sh"), str(conf)],
                   env=role_env, text=True, stdout=sp.PIPE, stderr=sp.STDOUT, check=True)
    homes = [line.split("=", 1)[1].strip() for line in probe.stdout.splitlines()
             if line.partition("=")[0].strip() == "java.home"]
    if len(homes) != 1:
        raise RuntimeError("Cannot determine java.home for the vLLM TaskManager")
    jsig = Path(homes[0]) / "lib/libjsig.so"
    if not jsig.is_file() or not os.access(jsig, os.R_OK):
        raise RuntimeError(f"Missing JDK signal chaining library: {jsig}")
    existing = role_env.get("LD_PRELOAD", "")
    role_env["LD_PRELOAD"] = f"{jsig}:{existing}" if existing else str(jsig)


role=sys.argv[1]
cfg=json.loads((b/'config/job.json').read_text())
profile=cfg.get('inputProfile')
if profile not in (None,'camera_radar','legacy_replay'):
 raise ValueError(f"Unknown inputProfile {profile!r}")
env={**os.environ,**json.loads((b/'config/environment.json').read_text()),**json.loads((b/'config/s3-auth.json').read_text()),'LC_ALL':'C.UTF-8','FLINK_LOG_MAX':'3'}
host='http://192.168.225.73:17473/replay/physical-events.jsonl'
if role in ('manager','cpu') and (profile is None or (profile=='legacy_replay' and cfg.get('stagePhysicalManifest',False))):
 for i in range(180):
  try:
   with url.urlopen(host,timeout=8) as resp: manifest=resp.read()
   break
  except OSError:
   if i==179: raise
   time.sleep(5)
 rows=[json.loads(l) for l in manifest.splitlines()]
 frames=[r['artifact_url'] for r in rows if 'artifact_url' in r]
 assert len(rows)==300 and len(frames)==120 and all(x.startswith('http://192.168.225.73:17473/replay/processed/') for x in frames)
 if role=='cpu':
  directory=json.loads((b/'config/job.json').read_text()).get('opticalArtifactDirectory')
  if directory is not None:
   stage_optical(rows, directory, 'http://192.168.225.73:17473/replay/processed/')
 (b/'data/input/events.tmp').write_bytes(manifest);(b/'data/input/events.tmp').replace(b/'data/input/events.jsonl')
 print(role,'received manifest',hashlib.sha256(manifest).hexdigest(),flush=True)
role_tag=role
tm_options=[]
if role=='gpu' and cfg.get('qwenParallelism',1)>1:
 cards=cfg.get('decoderGpuUuids',[])
 if (len(cards)!=cfg['qwenParallelism'] or len(set(str(v).lower() for v in cards))!=len(cards)
     or not all(isinstance(v,str) and re.fullmatch(r'GPU-[0-9A-Fa-f-]{36}',v) for v in cards)):
  raise ValueError('decoderGpuUuids must list a distinct allocated UUID per replica')
 index=int(sys.argv[2])
 if not 0<=index<len(cards):raise ValueError('Decoder index outside allocation')
 role_tag=f'decoder-{index}'
 root=b/'run'/role_tag
 for name in ('work','tmp','logs','pid','audit','kv-staging'): (root/name).mkdir(parents=True,exist_ok=True)
 env.update(FLINK_DECODER_GPU_UUID=cards[index],CUDA_VISIBLE_DEVICES=cards[index],
            FLINK_DECODER_BATCH_AUDIT=str(root/'audit/native.jsonl'),FLINK_DECODER_STAGING=str(root/'kv-staging'),
            TMPDIR=str(root/'tmp'),FLINK_LOG_DIR=str(root/'logs'),FLINK_PID_DIR=str(root/'pid'),FLINK_IDENT_STRING=role_tag)
 tm_options=['-Dtaskmanager.numberOfTaskSlots=1','-Dexternal-resources=decoder','-Dexternal-resource.decoder.amount=1',
             '-Dtaskmanager.rpc.port=0','-Dtaskmanager.data.port=0','-Dtaskmanager.resource-id='+role_tag,
             '-Dprocess.working-dir='+str(root/'work'),'-Dio.tmp.dirs='+str(root/'tmp')]
if role=='gpu':
 if cfg.get("inferenceBackend") == "vllm":
  vllm_environment(cfg, env)
  preload_jvm_signals(b / "releases/flink-2.3.0", env)
 else:
  for i in range(180):
   try:
    import socket
    with socket.create_connection(('2406:280:1003:b6d8:ea39:b5dd:baf8:7bf3',17623),2):pass
    break
   except OSError:
    if i==179:raise
    time.sleep(5)
flink=b/'releases/flink-2.3.0'
entry='FastSlowEmbeddedJob' if profile else 'FusedReplayJob'
args=[str(flink/'bin/standalone-job.sh'),'start-foreground','--job-classname','org.example.marine.embedded.'+entry,str(b/'config/job.json'),str(b/'config/pipeline-config.json')] if role=='manager' else [str(flink/'bin/taskmanager.sh'),'start-foreground']
print(role_tag,'pid',spawn('flink-'+role_tag,args+tm_options,env),flush=True)
