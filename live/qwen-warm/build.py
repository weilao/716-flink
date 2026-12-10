"""Build beside the immutable live release, never edit its shared Python modules."""
from pathlib import Path
import json
import os
import shutil
import subprocess
import zipfile

here = Path(__file__).resolve().parent
root = here.parent
jdk = Path("/home/wyh/apps/jdk17/bin")
release = root/"local-classpath"
app = release/json.loads((release/"release.json").read_bytes())["file"]
source = (root/"job/marine_vllm.py").read_text()
if "    def bind_request_runtime(self, config):" not in source:
    # Existing immutable Session releases predate the two-phase constructor.
    start = source.index('            if config.get("batchAuditFile"):')
    end = source.index('            print(f"qwen_engine=', start)
    bind = source[start:end]
    source = source[:start] + "            if not standby:\n                self.bind_request_runtime(config)\n" + source[end:]
    anchor = "class VllmDecoder:\n    def __init__(self, config):"
    assert source.count(anchor) == 1
    source = source.replace(anchor, anchor.replace("config):", "config, standby=False):"))
    bind = "\n".join(line[4:] for line in bind.splitlines())
    source = source.replace("    def _owned(self):", "    def bind_request_runtime(self, config):\n        self._owned()\n        self.config = config\n"+bind+"\n\n    def _owned(self):", 1)
(here/"warm_vllm_runtime.py").write_text(source)
trial = here/"trial-modules"
trial.mkdir(exist_ok=True)
for p in (root/"job").iterdir():
    if p.name in ("__pycache__", "marine_vllm.py"): continue
    target = trial/p.name
    if not target.exists(): target.symlink_to(p.resolve())
anchor = "                self.progress.after_step()"
assert source.count(anchor) == 1
(trial/"marine_vllm.py").write_text(source.replace(anchor, anchor+"\n                from trial_boundary import observe\n                observe(self)"))
if not (trial/"trial_boundary.py").exists(): (trial/"trial_boundary.py").symlink_to(here/"trial_boundary.py")
classes = here/"classes"
classes.mkdir(exist_ok=True)
def run(*args):
    subprocess.run(list(map(str, args)), cwd=here, check=True)
run(jdk/"javac","-cp",f"{app}:{root}/dist/lib/*","-d",classes,here/"QwenPool.java",here/"NativeSession.java",here/"GpuWarmTrial.java")
manifest = here/"manifest"
manifest.write_text("Premain-Class: lab716.warm.QwenPool\n\n")
run(jdk/"jar","cfm",here/"agent.jar",manifest,"-C",classes,"lab716")
for name, extra in (("entry.jar", ["NativeSession"]), ("trial.jar", ["NativeSession","GpuWarmTrial"])):
    tmp = here/(name+".next")
    shutil.copyfile(root/"warm-standby/entry.jar", tmp)
    with zipfile.ZipFile(tmp, "a", zipfile.ZIP_DEFLATED) as jar:
        for c in extra:
            for f in (classes/"org/example/marine/embedded").glob(c+"*.class"):
                jar.write(f,f.relative_to(classes))
    os.replace(tmp,here/name)
