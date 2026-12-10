"""Add fast/slow deployment fields to an existing embedded text-report job configuration."""
import argparse
import json
from pathlib import Path


NEW_FIELDS = frozenset("""
    inputProfile vllmMixedInput reviewImageMode visualRecoveryMode reviewMaxWaitMs
    photoDirectory photoMaxEdge bootstrapServers scenarioId runId workTopic
    actionStateTopic reviewResultEndpoint bounded expectedClips replayImageOffset
    replayRadarOffset frames frameManifest cameraDetectorModel cameraDetectorSha256
    reportEveryFrames reviewEnabled
""".split())


def migrate(original, extra):
    if original.get("inferenceBackend") != "vllm" or original.get("modelRoute","embedded") != "embedded":
        raise ValueError("The source configuration must use the embedded vLLM backend")
    if original.get("vllmPhotoInput",False) is not False or original.get("mmproj"):
        raise ValueError("Expected a legacy text-report configuration")
    additions=dict(inputProfile="legacy_replay",vllmMixedInput=True)
    additions.update(extra)
    unknown=set(additions)-NEW_FIELDS
    if unknown:
        raise ValueError("Existing model/input settings must come from the original file: "+", ".join(sorted(unknown)))
    for key,value in additions.items():
        if key in original and (type(original[key])!=type(value) or original[key]!=value):
            raise ValueError("Conflicting source setting: "+key)
    result={**original,**additions}
    # The old entry assumes this value when omitted; the combined entry requires the explicit route.
    result.setdefault("modelRoute","embedded")
    if result["vllmMixedInput"] is not True or result["inputProfile"] not in ("legacy_replay","camera_radar"):
        raise ValueError("Expected mixed vLLM and a known input profile")
    if (not isinstance(result.get("photoDirectory"),str) or not result["photoDirectory"].strip()
            or type(result.get("photoMaxEdge"))!=int or result["photoMaxEdge"]<28):
        raise ValueError("A media directory and integer photoMaxEdge >= 28 are required")
    return result


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("old",type=Path)
    parser.add_argument("additions",type=Path,help="JSON containing only the new deployment fields")
    parser.add_argument("out",type=Path,help="New job file")
    args=parser.parse_args()
    migrated=migrate(json.loads(args.old.read_bytes()),json.loads(args.additions.read_bytes()))
    with args.out.open("x",encoding="utf8") as f:
        json.dump(migrated,f,ensure_ascii=False,indent=2)
        f.write("\n")
