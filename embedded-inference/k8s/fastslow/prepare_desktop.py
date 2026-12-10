"""Build the narrow desktop API needed by the embedded application from the pinned distribution."""
import argparse
import ast
import hashlib
from pathlib import Path
import shutil


def replace_once(text, before, after):
    if text.count(before) != 1:
        raise ValueError(f"Unexpected desktop source near {before}")
    return text.replace(before, after)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("desktop", type=Path, help="Desktop project's 03_功能代码 directory")
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    jobs = {
        # Embedded revisions carry an expiry on this clip's event-time timeline.
        # Keep the original desktop review policy's clock when replaying older commands.
        "FusionEngine": ("8397d12345b01c9841f76ccbac8172c3138a8ce46f72f4672fd75467349ea83b",
            [("if (isIdentityReviewMerge(command)) return command.eventTimeUs();",
              'if (isIdentityReviewMerge(command)) return "embedded-review-v1".equals(command.policyVersion())\n'
              '                ? Math.max(latestFrameTimeUs, command.eventTimeUs()) : command.eventTimeUs();')]),
        "ClusterNavigationJob": ("4ff3a93cc3141325243052861ea39f3aa6702b53a669f083a2b1b157b67950d9",
            [(f"private {t}", t) for t in ("record ReplaySource(", "static final class ClusterBridge ", "static final class RadarPreparation ",
                                           "enum OutputLane ", "record OutputSink(")]),
        "FastLaneFusionFunction": ("4e8570c763105ae2f05b94b038e88a1b59f49c24bf6b210fdeb5ffb551f9ac8d",
            [("engines.values().forEach(engine -> EvidenceRingBuffer.nodeCache().clear(engine.evidenceKey()));",
              "if (engines != null) engines.values().forEach(engine -> EvidenceRingBuffer.nodeCache().clear(engine.evidenceKey()));"),
             ("runs.values().forEach(run -> run.historicalEvidence.keySet().forEach(EvidenceRingBuffer.nodeCache()::clear));",
              "if (runs != null) runs.values().forEach(run -> run.historicalEvidence.keySet().forEach(EvidenceRingBuffer.nodeCache()::clear));"),
             ("engines.clear();", "if (engines != null) engines.clear();"),
             ("detector = new HttpDetectionClient(detectUrl, config, rawJpeg);",
              "if (detectUrl != null) detector = new HttpDetectionClient(detectUrl, config, rawJpeg);"),
             ("if (event.frame() != null) detection = preDetected", "if (event.frame() != null && preDetected == null && detector == null) throw new IOException(\"Missing in-process frame detection\");\n            if (event.frame() != null) detection = preDetected")])
    }
    # Carry the logical desktop review outside the model message, including across retries.
    jobs.update({
        "NavigationReviewAgent": ("b4c153bbb71321446b65b21f46361b69c888c0e80bafa95332d7a761f0ac824e", [
            ("var settings = new Settings(cfg, visual, false,", "DesktopReviewTrace.enter(input.anomaly().runId(), input.reviewId());\n        var settings = new Settings(cfg, visual, false,")]),
        "Phase2ReviewService": ("fd28b99e7392fe6f7e005da58fe346499b35d998509bb848c5b50b6c1d7da5d4", [
            ("ScheduledFuture<?> timeout;", "ScheduledFuture<?> timeout; String reviewId;"),
            ("var previous = revisions.get(subject);", "work.reviewId = input.reviewId();\n        var previous = revisions.get(subject);"),
            ("private void run(Work work) {", "private void run(Work work) {\n        DesktopReviewTrace.enter(work.evidence.runId(), work.reviewId);")]),
        "KeyframeCropTool": ("ac07edefbec58b16d776ebddd83a8a028c5843e774957ea26da64c2e30fae607", [
            ('if (key != null && !key.isBlank()) request.header', 'DesktopReviewTrace.bind(request,uri);\n        if (key != null && !key.isBlank()) request.header')]),
    })
    for name, (sha, changes) in jobs.items():
        path, = args.desktop.glob(f"*/src/main/java/**/{name}.java")
        data = path.read_bytes()
        # The catalog uses the Windows release; LF-converted Git checkouts are equivalent.
        if hashlib.sha256(data).hexdigest() != sha and hashlib.sha256(data.replace(b"\r\n",b"\n").replace(b"\n",b"\r\n")).hexdigest() != sha:
            raise ValueError(f"Desktop file has changed: {path}")
        text = data.decode("utf8")
        for before, after in changes:
            text = replace_once(text,before,after)
        (args.out/(name+".java")).write_text(text, encoding="utf8")
    visual, = args.desktop.glob("04_*/visual_service/visual_compare_server.py")
    raw = visual.read_bytes().replace(b"\r\n", b"\n")
    if hashlib.sha256(raw).hexdigest() != "dddd29fa0bffabea9080c2cc321e2b72f73596d5caf74b8c28d6f018177044cf":
        raise ValueError("Unreviewed desktop visual interface")
    code = raw.decode("utf8")
    for before, after in [
        ("payload = json.loads(self.rfile.read(length))", """payload = json.loads(self.rfile.read(length))
            if isinstance(payload, dict) and self.headers.get('X-Desktop-Review'):
                payload['_review'] = self.headers['X-Desktop-Review']"""),
        ("def vlm_scores(query, candidates):", "def vlm_scores(query, candidates, payload):"),
        ("vlm_scores(query, candidates)\n", "vlm_scores(query, candidates, payload)\n"),
        ("with urlopen(Request(url, json.dumps(body).encode(), headers), timeout=float(os.getenv('VISUAL_VLM_TIMEOUT', '25.0'))) as response:\n        raw = response.read().decode('utf-8', errors='replace')",
         "raw = embedded_completion(body, float(os.getenv('VISUAL_VLM_TIMEOUT', '25.0')), payload).decode('utf8')"),
        ("with urlopen(Request(url, json.dumps(body).encode(), headers), timeout=remaining) as response:\n                raw = response.read(64 * 1024)",
         "raw = embedded_completion(body, remaining, payload)"),
    ]:
        code = replace_once(code, before, after)
    (args.out/"desktop_visual_kernel.py").write_text(code, encoding="utf8")
    detector, = args.desktop.glob("03_*/detect_server.py")
    for name, expected in {
        "detect_server.py": "121ba74d57b87cd50a0a45eff7c86824d8b7b72675e3991a97ff6c0d3143fb51",
        "camera_motion.py": "b8e8b1610c61fe8872dfef6096ada27e47adab6fd2738053e90216c090bb3ede"
    }.items():
        data=detector.with_name(name).read_bytes().replace(b"\r\n",b"\n")
        if hashlib.sha256(data).hexdigest()!=expected:
            raise ValueError(f"Desktop camera implementation has changed: {name}")
    text = detector.read_text(encoding="utf8")
    nodes = {node.name: node for node in ast.parse(text).body if isinstance(node,ast.FunctionDef)}
    pure = ["_letterbox","_nms","decode"]
    (args.out/"desktop_yolo_kernel.py").write_text("import numpy as np\n" + "\n\n".join(
        ast.get_source_segment(text, nodes[name]) for name in pure) + "\n", encoding="utf8")
    shutil.copyfile(detector.with_name("camera_motion.py"),args.out/"camera_motion.py")


if __name__ == "__main__":
    main()


