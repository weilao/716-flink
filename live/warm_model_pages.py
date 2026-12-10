"""Read the configured local model shards once at low priority for this live run."""
import fcntl
import json
import os
from pathlib import Path
import sys
import time

def warm(run):
    root=Path('/home/wyh/716-flink').resolve(strict=True)
    run=run.resolve(strict=True)
    if not run.is_relative_to(root/'runs'): raise ValueError('run outside project')
    os.umask(0o077)
    os.nice(10)
    with (run/'weight-warm.lock').open('a') as lock:
        try: fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:return
        meta=run/'weight-warm.json'
        model=Path(json.loads((run/'job.json').read_bytes())['vllmModel']).resolve(strict=True)
        if not model.is_relative_to(root):raise ValueError('model outside project')
        index=json.loads((model/'model.safetensors.index.json').read_bytes())
        shards=[(model/name).resolve(strict=True) for name in sorted(set(index['weight_map'].values()))]
        if not all(p.parent==model for p in shards):raise ValueError('unexpected shard path')
        identity=[[p.name,p.stat().st_size,p.stat().st_mtime_ns] for p in shards]
        if meta.exists() and json.loads(meta.read_bytes()).get('identity')==identity:return
        start=time.perf_counter();buf=bytearray(4<<20);total=0
        for p in shards:
            with p.open('rb',buffering=0) as fh:
                while count:=fh.readinto(buf):total+=count
        if total!=sum(s[1] for s in identity):raise IOError('shard size changed')
        tmp=meta.with_suffix('.tmp')
        tmp.write_text(json.dumps(dict(identity=identity,bytes=total,seconds=time.perf_counter()-start,finished=time.time())))
        tmp.replace(meta)
if __name__=='__main__':warm(Path(sys.argv[1]))
