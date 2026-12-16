"""Run the pinned desktop evidence service with its two model calls routed to Flink."""
import argparse
import base64
import hashlib
import json
import os
import time
import subprocess
import sys
import threading
import sqlite3
from pathlib import Path
from concurrent.futures import Future
from http.server import ThreadingHTTPServer

def digest(data):
    return hashlib.sha256(data).hexdigest()

def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()

class Calls:
    def __init__(self, command, scope, journal):
        self.scope = scope
        self.lock = threading.Lock()
        self.pending = {}
        self.ready = Future()
        self.results = sqlite3.connect(journal, check_same_thread=False)
        with self.results:
            self.results.execute("CREATE TABLE IF NOT EXISTS replies(id TEXT PRIMARY KEY,body TEXT NOT NULL)")
        self.failure = None
        self.proc = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     text=True, encoding="utf8", bufsize=1)
        threading.Thread(target=self.consume, daemon=True).start()
        self.ready.result(timeout=30)

    def consume(self):
        try:
            for line in self.proc.stdout:
                if not line.startswith("{"):
                    continue
                row = json.loads(line)
                if row.get("ready"):
                    self.ready.set_result(True)
                    continue
                key = row["requestId"]
                with self.lock:
                    with self.results:
                        self.results.execute("INSERT OR IGNORE INTO replies VALUES(?,?)",(key,json.dumps(row)))
                    future = self.pending.pop(key, None)
                    if future:
                        future.set_result(self.lookup(key))
            raise OSError("Desktop visual transport closed")
        except Exception as error:
            with self.lock:
                self.failure = error
                if not self.ready.done():
                    self.ready.set_exception(error)
                for future in self.pending.values():
                    future.set_exception(error)
                self.pending.clear()

    def lookup(self, key):
        found = self.results.execute("SELECT body FROM replies WHERE id=?", (key,)).fetchone()
        return json.loads(found[0]) if found else None

    def complete(self, body, timeout, context):
        started = time.monotonic()
        content = body["messages"][0]["content"]
        phase = "verdict" if "json_schema" in body["response_format"] else "score"
        if body["response_format"].get("json_schema", {}).get("name") == "vessel_inspection":
            phase = "inspection"
        media = [part["image_url"]["url"].split(",", 1)[1] for part in content[1:]]
        hashes = [digest(base64.b64decode(item, validate=True)) for item in media]
        evidence = {k:v for k,v in context.items() if k != "budget_ms"}
        identity = dict(scope=self.scope, phase=phase, evidence=evidence, imageSha256=hashes,
                        model=body["model"], prompt=content[0]["text"], maxTokens=body["max_tokens"])
        key = digest(canonical(identity))
        request = dict(identity, requestId=key, imageJpegs=media, candidateCount=len(media)-1,
                       schema=body["response_format"].get("json_schema", {}).get("schema"))
        print(json.dumps(dict(event="desktop_visual_call", **identity, requestId=key)), flush=True)
        with self.lock:
            if self.failure:
                raise OSError("Visual transport unavailable") from self.failure
            reply = self.lookup(key)
            if reply is not None:
                future = None
            else:
                future = self.pending.get(key)
                if future is None:
                    future = self.pending[key] = Future()
                    self.proc.stdin.write(json.dumps(request, ensure_ascii=True)+"\n")
                    self.proc.stdin.flush()
        if future is not None:
            reply = future.result(timeout=max(0, timeout-(time.monotonic()-started)))
        if "error" in reply:
            raise ValueError(reply["error"])
        print(json.dumps(dict(event="desktop_visual_return",requestId=key,phase=phase,
                              modelPid=reply["pid"],content=reply["content"])),flush=True)
        return json.dumps({"choices":[{"message":{"content":reply["content"]}}]}).encode()

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config"); parser.add_argument("--java", required=True)
    parser.add_argument("--classpath", required=True)
    opt=parser.parse_args()
    import desktop_visual_kernel as kernel
    with open(opt.config, encoding="utf8") as src:
        cfg=json.load(src)
    calls=Calls([opt.java,"-cp",opt.classpath,"org.example.marine.embedded.DesktopVisualTransport",
                 opt.config], [cfg["scenarioId"],cfg["runId"],cfg["modelSha256"]],
                cfg.get("desktopVisualReplyDb", str(Path(opt.config).resolve().with_suffix(".visual.sqlite"))))
    kernel.embedded_completion=calls.complete
    class EvidenceHandler(kernel.Handler):
        def do_GET(self):
            if self.path == "/health":
                return self.reply(200, dict(serverTimeMs=time.time_ns()//1_000_000, backend=kernel.BACKEND, model_transport="flink-visual/1",
                        scenarioId=cfg["scenarioId"], runId=cfg["runId"], workTopic=cfg["workTopic"],
                        modelSha256=cfg["modelSha256"]))
            super().do_GET()
    try:
        with ThreadingHTTPServer((os.environ.get("VISUAL_HOST","127.0.0.1"),int(os.environ["VISUAL_PORT"])),
                                 EvidenceHandler) as server:
            server.serve_forever()
    finally:
        calls.proc.stdin.close()
        calls.proc.wait(timeout=15)

if __name__=="__main__":
    main()




