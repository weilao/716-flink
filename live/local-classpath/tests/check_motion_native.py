"""Check live motion cache compatibility using real 6/7-frame pairs on the CPU."""
import argparse
from decimal import Decimal
import hashlib
import importlib.util
import json
from pathlib import Path
import shutil
import sys
import tempfile


LIVE = Path(__file__).resolve().parents[2]


def check(clip, model, out):
    sys.path.insert(0, str(LIVE/"job"))
    files = sorted((clip / "img1").glob("*.jpg"), key=lambda p: Decimal(p.stem))
    out.mkdir(parents=True, exist_ok=True)
    model_id = hashlib.sha256(model.read_bytes()).hexdigest()
    observations = []
    with tempfile.TemporaryDirectory(dir=out) as directory:
        root = Path(directory).resolve()
        media = root / "live-media"
        cache = root / "masks"
        media.mkdir()
        cache.mkdir()
        camera = root / "fastslow_camera.py"
        shutil.copyfile(LIVE/"local-classpath/src/fastslow_camera.py", camera)
        shutil.copyfile(LIVE/"job/desktop_yolo_kernel.py", root/"desktop_yolo_kernel.py")
        spec = importlib.util.spec_from_file_location("live_camera", camera)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        detector = module.CameraDetector(dict(bounded=False, mediaMode="live", liveCoordinator=True,
                frames=str(root), cameraDetectorModel=str(model), cameraDetectorSha256=model_id,
                liveMotionCacheDirectory=str(cache)))

        def reference(i):
            path = files[i-1]
            data = path.read_bytes()
            digest = hashlib.sha256(data).hexdigest()
            photo = media / (digest + ".jpg")
            photo.write_bytes(data)
            return dict(frameIndex=i, path=str(photo), sha256=digest, eventTimeUs=int(Decimal(path.stem)*1_000_000))

        def infer(**kwargs):
            return json.loads(detector.infer(json.dumps(kwargs)))

        for start in [5, 211, 499, 771, 1045, 1312]:
            previous = reference(start)
            boxes = [b[:4] for b in infer(frame=previous)['boxes']]
            mask = [start, previous["sha256"], model_id, boxes]
            for step in (6, 7):
                current = reference(start+step)
                gap = current["eventTimeUs"] - previous["eventTimeUs"]
                assert 0 < gap <= 500_000
                detector.recent.clear()
                (cache/str(start%256)).write_text(json.dumps(mask), encoding="utf-8")
                restored = infer(frame=current, previous=previous)["motion"]
                assert restored["previous_frame_index"] == start
                detector.recent.clear()
                infer(frame=previous)
                warm = infer(frame=current, previous=previous)["motion"]
                if warm != restored:
                    raise AssertionError(f"Restored motion differs from in-memory reference {start} + {step}")
                accepted = (warm["confidence"] >= .35 and warm["inlier_fraction"] >= .35
                            and warm["residual_px"] <= 12)
                observations.append(dict(start=start, step=step, gapUs=gap, accepted=accepted,
                                         warm=warm, restored=restored))
    result = dict(clip=clip.name, model=model_id, accepted=sum(r["accepted"] for r in observations),
                  pairs=len(observations), observations=observations)
    (out/"motion-native.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(f'{result["pairs"]} matching warm/restored estimates, {result["accepted"]} pass quality')


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--clip", type=Path, required=True)
    parser.add_argument("--model", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    check(args.clip, args.model, args.out)
