"""Resolve a tested Session job independently of the GPU standby build templates."""
import hashlib
import json
from pathlib import Path
import re
import tempfile


def digest(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()


def _read(path):
    try:
        obj = json.loads(path.read_bytes())
        if isinstance(obj, dict):
            return obj
    except (OSError, ValueError):
        pass
    raise ValueError('发布清单缺失或不可读 ' + path.name)


def _hash(value):
    if not isinstance(value, str) or not re.fullmatch('[a-f0-9]{64}', value):
        raise ValueError('发布清单中的版本号无效')
    return value


def base_jar(root):
    folder = root / 'local-classpath'
    info = _read(folder / 'release.json')
    key = _hash(info.get('sha256'))
    if info.get('file') != 'fast-slow-' + key + '.jar':
        raise ValueError('依赖包名称与版本不一致')
    return folder / info['file'], key


def resolve(root, expected=None, verify=False):
    folder = root / 'local-classpath'
    manifest = _read(folder / 'current-job.json')
    version = _hash(manifest.get('entrySha256'))
    if expected is not None and expected != version:
        raise ValueError('部署期间作业版本已更新，请重新启动')
    entry = folder / 'jobs' / (version + '.jar')
    base, key = base_jar(root)
    if manifest.get('baseSha256') != key:
        raise ValueError('依赖包版本已变化，请重新构建作业')
    for path, checksum, title in ((entry, version, '作业包'), (base, key, '依赖包')):
        if not path.is_file() or path.resolve() != path:
            raise ValueError(title + '缺失或路径无效')
        if verify and digest(path) != checksum:
            raise ValueError(title + '校验失败，已拒绝提交')
    return version, entry, base


def publish(root, built, build_base):
    """Called only after all build checks pass. Switch the pointer last."""
    base, key = base_jar(root)
    if key != build_base or digest(base) != key:
        raise ValueError('构建时依赖包发生变化，未发布')
    folder = base.parent
    jobs = folder / 'jobs'
    jobs.mkdir(exist_ok=True)
    if jobs.resolve() != jobs:
        raise ValueError('作业包路径无效')
    version = digest(built)
    with tempfile.TemporaryDirectory(dir=jobs) as staging:
        jar = Path(staging) / 'entry.jar'
        jar.write_bytes(built.read_bytes())
        if digest(jar) != version:
            raise ValueError('作业包复制校验失败')
        jar.replace(jobs / (version + '.jar'))
        pointer = Path(staging) / 'current-job.json'
        pointer.write_text(json.dumps(dict(entrySha256=version, baseSha256=key)), encoding='utf-8')
        pointer.replace(folder / pointer.name)
    return version
