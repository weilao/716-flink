"""Mutually authenticated links for run-local Kafka, JM monitoring and frame reads."""
import asyncio
import hashlib
import http.client
import json
import os
import socket
import ssl
import sys
import threading
import zipfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

GPU = "2406:280:1003:ca43:21b:21ff:fec7:1b70"
JM = "2406:280:1003:ca43:8e27:9f89:a8e7:1e93"
CPU = "2406:280:1003:ca43:4ef:79dc:6127:c951"
SOURCE = "2406:280:1003:ca43:1a03:663f:a522:6eef"


def tls(server):
    context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH if server else ssl.Purpose.SERVER_AUTH,
                                         cafile="link.crt")
    if not server:
        context.check_hostname = False
    context.verify_mode = ssl.CERT_REQUIRED
    context.load_cert_chain("link.crt", "link.key")
    return context


def serve_frames():
    media = zipfile.ZipFile("section06-816fdb42.zip")
    refs = {r["imageSha256"]: "frames/" + r["imagePath"]
            for r in map(json.loads, media.read("frames-943.jsonl").splitlines())}
    class Server(ThreadingHTTPServer):
        address_family = socket.AF_INET6

    class Frame(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        def do_GET(self):
            name = refs.get(self.path[1:])
            if name is None:
                self.send_error(404)
                return
            data = media.read(name)
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    with Server((SOURCE, 31673), Frame) as http:
        http.socket = tls(True).wrap_socket(http.socket, server_side=True)
        timer = threading.Timer(10800, http.shutdown)
        timer.daemon = True
        timer.start()
        http.serve_forever()


class FrameSource:
    def __init__(self):
        self.conn = http.client.HTTPSConnection(SOURCE, 31673, context=tls(False), timeout=30)

    def read(self, digest):
        self.conn.request("GET", "/" + digest)
        res = self.conn.getresponse()
        data = res.read()
        if res.status != 200 or hashlib.sha256(data).hexdigest() != digest:
            raise ValueError("Source returned wrong frame: " + digest)
        return data


async def relay(mode, host, port, dest, target):
    context = tls(mode == "server")
    async def conn(reader, writer):
        remote = None
        tasks = []
        try:
            kwargs = {"ssl": context, "server_hostname": dest} if mode == "client" else {}
            other, remote = await asyncio.open_connection(dest, int(target), **kwargs)
            async def pump(src, dst):
                while True:
                    chunk = await src.read(65536)
                    if not chunk: return
                    dst.write(chunk)
                    await dst.drain()
            tasks = [asyncio.ensure_future(pump(reader, remote)), asyncio.ensure_future(pump(other, writer))]
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        except (OSError, ssl.SSLError):
            pass
        finally:
            for task in tasks: task.cancel()
            if tasks: await asyncio.gather(*tasks, return_exceptions=True)
            writer.close()
            if remote: remote.close()
    listener = await asyncio.start_server(conn, host, int(port), ssl=context if mode=="server" else None)
    async with listener: await listener.serve_forever()


if __name__ == "__main__":
    os.umask(0o077)
    if sys.argv[1] == "frames":
        serve_frames()
    else:
        asyncio.run(relay(*sys.argv[1:]))
