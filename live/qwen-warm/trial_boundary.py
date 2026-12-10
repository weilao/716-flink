"""Acceptance primary only. Observe a naturally committed even token boundary."""
import json
import os
import time
from pathlib import Path


def observe(decoder):
    target = os.environ.get("QWEN_TRIAL_GATE")
    if not target: return
    for seq in decoder.active.values():
        if len(seq.selected) != 16: continue
        until = time.monotonic()+75
        def ready():
            if decoder.progress._durable_tokens(seq) != 16: return False
            if not os.environ.get("QWEN_TRIAL_REQUIRE_KV"): return True
            head=seq.progress_head
            return head is not None and head["metadata"]["kvEnd"] == len(seq.prompt)+15
        while not ready():
            decoder.progress.poll()
            if time.monotonic()>until: raise RuntimeError("M8 did not commit token 16")
            time.sleep(.005)
        row = dict(pid=os.getpid(), request=seq.key, selected=seq.selected, prompt=len(seq.prompt),
                   kvEnd=seq.progress_head["metadata"]["kvEnd"] if seq.progress_head else 0,
                   gpu=os.environ["FLINK_DECODER_GPU_UUID"], at=time.monotonic_ns())
        gate = Path(target)
        tmp = gate.with_suffix(".tmp")
        tmp.write_text(json.dumps(row))
        tmp.replace(gate)
        time.sleep(120)
        raise RuntimeError("Fault controller missed the injection window")
