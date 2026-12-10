"""Identity for a local Hugging Face safetensors deployment used by the Flink job."""
import hashlib
import json
import re
from pathlib import Path, PurePosixPath


def model_sha256(directory):
    root = Path(directory).resolve(strict=True)
    if not root.is_dir() or not (root / "config.json").is_file():
        raise ValueError("vllmModel must be a local model directory containing config.json")
    if not any((root / name).is_file() for name in ("tokenizer.json", "tokenizer.model", "vocab.json")):
        raise ValueError("Model directory has no tokenizer")
    files = {}
    for path in root.rglob("*"):
        relative = path.relative_to(root)
        if any(part.startswith(".") for part in relative.parts) or not path.is_file():
            continue
        if path.suffix in {".safetensors", ".json", ".model", ".jinja", ".tiktoken"} or path.name in {"merges.txt", "vocab.txt"}:
            files[relative.as_posix()] = path
    if not any(name.endswith(".safetensors") for name in files):
        raise ValueError("Model directory contains no safetensors weights")
    for name, index in files.items():
        if name.endswith(".safetensors.index.json"):
            mapping = json.loads(index.read_bytes())["weight_map"]
            if not isinstance(mapping, dict) or not mapping:
                raise ValueError(f"Empty weight map in {name}")
            for shard in set(mapping.values()):
                relative = PurePosixPath(name).parent / shard
                if relative.is_absolute() or ".." in relative.parts or relative.as_posix() not in files:
                    raise ValueError(f"Missing or invalid shard in {name}: {shard!r}")
    manifest = hashlib.sha256()
    for name in sorted(files):
        if "\n" in name or "\r" in name:
            raise ValueError(f"Invalid newline in model filename: {name!r}")
        with files[name].open("rb") as source:
            digest = hashlib.file_digest(source, "sha256").hexdigest()
        manifest.update(f"{digest}  {name}\n".encode("utf-8"))
    return manifest.hexdigest()


def verify_model(config):
    if config.get("modelRoute", "embedded") != "embedded" or config.get("mmproj"):
        raise ValueError("vLLM requires the embedded route and an HF model directory")
    expected = config.get("modelSha256", "")
    if not isinstance(expected, str) or not re.fullmatch("[0-9a-f]{64}", expected):
        raise ValueError("Expected a lowercase SHA-256 in modelSha256")
    actual = model_sha256(config["vllmModel"])
    if actual != expected:
        raise ValueError(f"vllmModel fingerprint mismatch: expected {expected}, got {actual}")


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("model_directory")
    print(model_sha256(parser.parse_args().model_directory))
