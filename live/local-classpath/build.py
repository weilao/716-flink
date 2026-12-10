"""Rebuild the live-only overlay from the pre-change application artifact."""
from pathlib import Path
import shutil, subprocess, tempfile
work=Path(__file__).resolve().parent
project=work.parent
jdk=Path("/home/wyh/apps/jdk17/bin")
opts=["-J-XX:-UsePerfData","-J-Djava.io.tmpdir="+str(project/"tmp")]
with tempfile.TemporaryDirectory(dir=work) as scratch:
    folder=Path(scratch)
    classes=folder/"classes"
    classes.mkdir()
    cp=str(work.parent/"coordinator-live"/"base.jar")+":"+str(project/"dist/lib/*")
    subprocess.run([jdk/"javac",*opts,"--release","17","-proc:none","-cp",cp,"-d",classes,*sorted((work/"src").glob("*.java"))],check=True)
    resource=classes/"live-adaptive"
    resource.mkdir()
    shutil.copyfile(work/"src/fastslow_camera.py",resource/"fastslow_camera.py")
    target=folder/"coordinator.jar"
    shutil.copyfile(work.parent/"coordinator-live"/"base.jar",target)
    subprocess.run([jdk/"jar",*opts,"uf",target,"-C",classes,"."],check=True)
    target.replace(work/"rebuilt.jar")
