"""Build the standalone application from the pinned desktop release and embedded-inference."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from zipfile import ZipFile, ZipInfo, ZIP_DEFLATED


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("desktop", type=Path, help="Desktop release's 03_功能代码 directory")
    parser.add_argument("maven", type=Path, help="Maven repository with Flink 2.3.0 and PemJa 0.5.7")
    parser.add_argument("--embedded", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--overlay", type=Path, default=Path(__file__).resolve().parents[1],
                        help="Sources being built; defaults to this checkout")
    parser.add_argument("--out", type=Path)
    opt = parser.parse_args()
    desk, root, overlay = opt.desktop.resolve(), opt.embedded.resolve(), opt.overlay.resolve()
    out = (opt.out or root/"target/fastslow").resolve()
    out.mkdir(exist_ok=True, parents=True)
    def src(rel):
        path = overlay/rel
        return path if path.is_file() else root/rel
    desktop, = desk.glob("05_*/target/cluster-deploy-*-shaded.jar")
    app = root/"target/k8s/fused-replay.jar"
    generated = out/"desktop-api"
    subprocess.run([sys.executable,"-B",str(src("k8s/fastslow/prepare_desktop.py")),str(desk),str(generated)],check=True)
    m2 = opt.maven.resolve()
    flink = m2/"org/apache/flink"
    pemja = m2/"com/alibaba/pemja/0.5.7/pemja-0.5.7.jar"
    jars = [app,desktop,pemja,*sorted(flink.glob("*/2.3.0/*.jar")),*sorted(flink.glob("flink-shaded-*/**/*.jar"))]
    java_sources = [src(p.relative_to(root)) for p in (root/"src/main/java").rglob("*.java")]
    java_sources += [src("k8s/"+name+".java") for name in
                     ("AgentReportOperator","ReviewWorkflow","FusedReplayJob","FastSlowInputs","DesktopModelWork")]
    java_sources += sorted(src("k8s/fastslow/WorkJournal.java").parent.glob("*.java"))
    java_sources += sorted(generated.glob("*.java"))
    # A new classes directory prevents deleted or renamed nested classes from leaking into the JAR.
    import uuid
    classes=out/("classes-"+uuid.uuid4().hex)
    classes.mkdir()
    try:
        javac=Path(os.environ["JAVA_HOME"])/"bin"/("javac.exe" if os.name=="nt" else "javac")
        subprocess.run([str(javac),"--release","17","-encoding","UTF-8","-cp",os.pathsep.join(map(str,jars)),
                        "-d",str(classes),*map(str,java_sources)],check=True)
        job=out/"fast-slow.jar"
        with ZipFile(app) as old, ZipFile(desktop) as deps, ZipFile(job.with_suffix(".tmp"),"w",ZIP_DEFLATED,compresslevel=3) as dest:
            updates={p.relative_to(classes).as_posix():p.read_bytes() for p in classes.rglob("*.class")}
            updates["META-INF/MANIFEST.MF"] = (b"Manifest-Version: 1.0\r\n"
                    b"Main-Class: org.example.marine.embedded.FastSlowEmbeddedJob\r\n\r\n")
            for name in old.namelist():
                if name.startswith("org/example/marine/") and name.endswith(".class") and name not in updates:
                    updates[name]=old.read(name)
            for item in deps.infolist():
                if item.filename not in updates:
                    dest.writestr(item,deps.read(item))
            for name,data in sorted(updates.items()):
                entry=ZipInfo(name,date_time=(1980,1,1,0,0,0))
                dest.writestr(entry,data,compress_type=ZIP_DEFLATED,compresslevel=3)
        job.with_suffix(".tmp").replace(job)
    finally:
        assert classes.resolve().parent == out
        shutil.rmtree(classes)
    modules=out/"python"
    modules.mkdir(exist_ok=True)
    for name in ("marine_native","marine_vllm","marine_vllm_kv","marine_vllm_async","marine_vllm_progress","marine_vllm_model","report_grammar","photo_decoder"):
        shutil.copyfile(src(name+".py"),modules/(name+".py"))
    shutil.copyfile(src("k8s/fastslow_camera.py"),modules/"fastslow_camera.py")
    shutil.copyfile(src("k8s/fastslow/desktop_visual_service.py"),modules/"desktop_visual_service.py")
    for name in ("desktop_yolo_kernel.py","camera_motion.py","desktop_visual_kernel.py"):
        shutil.copyfile(generated/name,modules/name)
    manifest=dict(flink="2.3.0",agents="0.4.0",pemja="0.5.7",vllm="0.18.0",javaRelease=17,
                  entry="org.example.marine.embedded.FastSlowEmbeddedJob",desktopJarSha256=sha(desktop),
                  embeddedJarSha256=sha(app),jobSha256=sha(job),pemjaSha256=sha(pemja),
                  python={p.name:sha(p) for p in sorted(modules.glob("*.py"))})
    (out/"manifest.json").write_text(json.dumps(manifest,indent=2)+"\n",encoding="utf8")
    print(job,manifest["jobSha256"])


if __name__=="__main__":
    main()

