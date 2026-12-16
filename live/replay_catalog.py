"""USVTrack replay choices shared by the console compiler and the session controller."""
import json
import re
from pathlib import Path

CATALOG = json.loads(Path(__file__).with_name("replay_catalog.json").read_bytes())


def _index():
    selections = {}
    for section in CATALOG:
        directory = section["directory"]
        if not re.fullmatch(r"\d{2}_\d{8}_\d{4}_[^/\\]+", directory):
            raise ValueError(f"Invalid recording section {directory}")
        key = "section" + directory[:2]
        clips = section["clips"]
        if not clips or key in selections:
            raise ValueError(f"Empty or duplicate section {key}")
        selections[key] = (directory, clips)
        for order, clip in enumerate(clips, 1):
            folder = clip["folder"]
            if (not re.fullmatch(f"{order:02d}_clip[0-9]{{3}}", folder) or folder[3:] in selections
                    or type(clip["frames"]) is not int or clip["frames"] < 1
                    or type(clip["durationMs"]) is not int or clip["durationMs"] < 1):
                raise ValueError(f"Invalid or duplicate recording {folder}")
            selections[folder[3:]] = (directory, [clip])
    return selections


SELECTIONS = _index()


def label(key):
    directory, clips = SELECTIONS[key]
    return f"第 {directory[:2]} 航段" + (f" · {clips[0]['folder']}" if key.startswith("clip") else "")


def frame_count(key):
    return sum(c["frames"] for c in SELECTIONS[key][1])


def recording_plan(root, key):
    """Accept only a catalog ID. Never append an HTTP argument to a filesystem path."""
    if not isinstance(key, str) or key not in SELECTIONS:
        raise ValueError("未知航段或片段")
    directory, clips = SELECTIONS[key]
    base = root / "datasets"
    section = "section" + directory[:2]
    rows = []
    # The original 06 directory links to shared replay inputs in a sibling run.
    shared = root.parent if root.parent.name == "runs" else root
    for clip in clips:
        folder = clip["folder"]
        parents = [base / "usvtrack" / section, base / "usvtrack" / directory]
        if section == "section06":
            parents.append(base / "section06")
        if folder == "12_clip030":
            parents.append(base / "clip030")
        path = next((p / folder for p in parents if (p / folder).is_dir()), None)
        if path is None:
            raise ValueError(f"回放目录缺少 {folder}")
        radar = path / "radar" / f"{int(folder[-3:])}.csv"
        images = path / "img1"
        info = path / "seqinfo.ini"
        if (not all(p.resolve().is_relative_to(shared) for p in (path, images, radar, info))
                or not images.is_dir() or not radar.is_file() or not info.is_file()
                or sum(1 for _ in images.glob("*.jpg")) != clip["frames"]):
            raise ValueError(f"{folder} 回放数据不完整，请核对相机、雷达文件及帧数")
        rows.append(dict(directory=path.relative_to(base).as_posix(), frames=clip["frames"]))
    return dict(liveDataset=str(base), liveClip=key, liveRecordings=rows,
                liveClipBoundaries=len(rows) > 1, liveFrameCount=frame_count(key))
