"""Run the actual embedded-review action and desktop revision engine from a built job JAR."""
import argparse
import os
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory


HERE = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar", type=Path, help="fast-slow.jar built by k8s/build_fast_slow.py")
    parser.add_argument("out", type=Path, help="Isolated directory for test classes, JSON and log")
    parser.add_argument("--maven", type=Path, default=Path.home()/".m2/repository")
    parser.add_argument("--java-home", type=Path, default=os.getenv("JAVA_HOME"))
    parser.add_argument("--desktop-source", type=Path,
                        help="Optionally test working source overlays ahead of packaging. Use the desktop 03_功能代码 directory.")
    args = parser.parse_args()
    if not args.jar.is_file():
        parser.error("Build the application JAR before running this test")
    args.out.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix="authority-",dir=args.out) as clean:
        execute(args,Path(clean))


def execute(args,classes):
    flink = args.maven/"org/apache/flink"
    jars = [args.jar, *flink.glob("*/2.3.0/*.jar"), *flink.glob("flink-shaded-*/**/*.jar")]
    cp = os.pathsep.join(str(path.resolve()) for path in [classes,*jars])
    sources = [HERE/"AuthorityScene.java", HERE/"AuthorityAcceptance.java"]
    if args.desktop_source:
        import sys
        generated = classes/"desktop"
        subprocess.run([sys.executable,"-B",HERE.parent/"prepare_desktop.py",args.desktop_source,generated],check=True)
        sources += [generated/"FusionEngine.java",HERE.parent/"ModelReviewAgent.java"]
    java = str(args.java_home/"bin/java") if args.java_home else shutil.which("java")
    javac = str(args.java_home/"bin/javac") if args.java_home else shutil.which("javac")
    subprocess.run([javac,"--release","17","-encoding","UTF-8","-cp",cp,"-d",classes,*sources],check=True)
    entry = "org.example.marine.embedded.AuthorityAcceptance"
    log = args.out/"authority-test.log"
    with log.open("w",encoding="utf8") as output:
        run = subprocess.run([java,"-ea","-cp",cp,entry,HERE/"fixtures/authority-review-work.json",
                              args.out/"authority-test.json"],stdout=output,stderr=output)
    print(log.read_text(encoding="utf8",errors="replace").rstrip())
    if run.returncode:
        raise SystemExit(run.returncode)


if __name__=="__main__":
    main()
