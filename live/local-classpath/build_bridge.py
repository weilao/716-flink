"""Build and verify small Session entry JARs without replacing a running release."""
import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


def build(root, flat, out):
    here = Path(__file__).resolve().parent
    release_dir = root / "local-classpath"
    release = release_dir / json.loads((release_dir / "release.json").read_bytes())["file"]
    src = flat or here / "src"
    contract = src if (src / "FusionConfig.java").is_file() else (
        here.parent.parent / "desktop/00_common_contracts/src/main/java/cn/ship716/nav/contract")
    tests = flat or here / "tests"
    sources = [src / (n + ".java") for n in ("LiveBridge", "CoordinatorSampling", "LiveAdaptiveFrameGate",
                                               "FastSlowEmbeddedJob", "FusionEngine", "FastLaneFusionFunction",
                                               "KeyframeCropTool", "LiveSamplingQuality", "LiveMotionReference", "LiveCameraTransfer",
                                               "LiveHullAppearance", "LiveCameraAdmission", "DesktopLaneHooks",
                                               "KafkaCommitOutbox", "LiveJournalIndex", "KafkaRevisionTransport",
                                               "ClusterNavigationJob")]
    sources += [contract / "FusionConfig.java", (flat or here.parent / "warm-standby") / "FastSlowInputs.java"]
    visual = src if (src / "VisualJournal.java").is_file() else here.parent.parent / "embedded-inference/k8s/fastslow"
    sources.append(visual / "VisualJournal.java")
    sources.extend((flat or here.parent) / (name + ".java") for name in ("LiveBus", "LiveFrameWindow", "FeedContinuation"))
    for name, module, package in (("NavigationReviewAgent", "04_agentic复核编排_fa04", "agent"),
                                  ("Phase2ReviewService", "04_agentic复核编排_fa04", "agent"),
                                  ("Phase2AsyncReviewFunction", "04_agentic复核编排_fa04", "agent"),
                                  ("ReviewInput", "02_多模态接入与融合跟踪_rk3568", "fusion")):
        path = src / (name + ".java")
        if not path.is_file():
            path = here.parent.parent / "desktop" / module / "src/main/java/cn/ship716/nav" / package / path.name
        sources.append(path)
    jdk = Path(os.environ.get("JAVA_HOME", "/home/wyh/apps/jdk17")) / "bin"
    out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=out) as scratch:
        work = Path(scratch)
        cls, test = work / "classes", work / "tests"
        cls.mkdir()
        test.mkdir()
        opts = ["-XX:-UsePerfData", "-Djava.io.tmpdir=" + scratch, "-Duser.home=" + scratch]
        jopts = ["-J" + opt for opt in opts]
        javac = [jdk / "javac", *jopts, "--release", "17", "-proc:none", "-encoding", "UTF-8"]
        lib = os.pathsep.join(map(str, (release, root / "dist/lib/*")))
        runtime = root / "qwen-warm/entry.jar"
        subprocess.run([*javac, "-cp", str(runtime) + os.pathsep + lib, "-d", cls, *sources], check=True)
        for role in ("warm-standby", "qwen-warm"):
            jar = work / (role + ".jar")
            shutil.copyfile(root / role / "entry.jar", jar)
            subprocess.run([jdk / "jar", *jopts, "uf", jar, "-C", cls, "."], check=True)
        cp = str(work / "qwen-warm.jar") + os.pathsep + lib
        cases = ("org.example.marine.embedded.LiveBridgeCheck", "cn.ship716.nav.fusion.LiveRelinkCheck",
                 "cn.ship716.nav.fusion.LiveIdentityCheck", "cn.ship716.nav.cluster.LiveSamplingCheck",
                 "cn.ship716.nav.agent.LiveVisualCheck", "cn.ship716.nav.fusion.LiveHullSplitCheck",
                 "cn.ship716.nav.cluster.LiveMotionCheck", "cn.ship716.nav.fusion.LiveContinuityCheck",
                 "cn.ship716.nav.fusion.LiveReviewRecoveryCheck", "cn.ship716.nav.cluster.LiveOutboxCheck",
                 "cn.ship716.nav.fusion.LiveAuthorityCheck", "cn.ship716.nav.cluster.LiveFeedCheck",
                 "cn.ship716.nav.fusion.LiveParallelCheck")
        subprocess.run([*javac, "-cp", cp, "-d", test,
                        *(tests / (name.split(".")[-1] + ".java") for name in cases)], check=True)
        for case in cases:
            subprocess.run([jdk / "java", *opts, "-cp", str(test) + os.pathsep + cp, case], check=True)
        for jar in work.glob("*.jar"):
            jar.replace(out / jar.name)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--flat", type=Path, help="directory with staged sources and tests")
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--publish", action="store_true", help="activate the checked job for the next web deployment")
    args = parser.parse_args()
    root = args.root.resolve()
    if args.publish:
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
        from live_release import base_jar, publish
        _, base_key = base_jar(root)
    build(root, args.flat, args.out)
    if args.publish:
        print("Published", publish(root, args.out / "qwen-warm.jar", base_key))
