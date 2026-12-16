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
    sources=sorted((work/"src").glob("*.java"))
    if not any(source.name=="FusionConfig.java" for source in sources):
        sources.append(project.parent/"desktop/00_common_contracts/src/main/java/cn/ship716/nav/contract/FusionConfig.java")
    if not any(source.name=="VisualJournal.java" for source in sources):
        sources.append(project.parent/"embedded-inference/k8s/fastslow/VisualJournal.java")
    for name, module, package in (("NavigationReviewAgent", "04_agentic复核编排_fa04", "agent"),
                                  ("Phase2ReviewService", "04_agentic复核编排_fa04", "agent"),
                                  ("Phase2AsyncReviewFunction", "04_agentic复核编排_fa04", "agent"),
                                  ("ReviewInput", "02_多模态接入与融合跟踪_rk3568", "fusion")):
        if not any(source.name == name + ".java" for source in sources):
            sources.append(project.parent/"desktop"/module/"src/main/java/cn/ship716/nav"/package/(name+".java"))
    subprocess.run([jdk/"javac",*opts,"--release","17","-proc:none","-cp",cp,"-d",classes,*sources],check=True)
    resource=classes/"live-adaptive"
    resource.mkdir()
    shutil.copyfile(work/"src/fastslow_camera.py",resource/"fastslow_camera.py")
    target=folder/"coordinator.jar"
    shutil.copyfile(work.parent/"coordinator-live"/"base.jar",target)
    subprocess.run([jdk/"jar",*opts,"uf",target,"-C",classes,"."],check=True)
    target.replace(work/"rebuilt.jar")
