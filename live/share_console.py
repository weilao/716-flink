"""Expose the lab's loopback console on the laboratory LAN."""
import argparse
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from ipaddress import ip_address, ip_network
import re


LOOPBACK = "127.0.0.1:42634"
GET_PATHS = {
    "/", "/api/hardware", "/api/job/status", "/api/job/events",
    "/api/live/state", "/api/live/stream", "/api/live/time",
}
CONTROL_PATHS = {"/api/job/start", "/api/job/stop"}
LAB_NETWORKS = tuple(map(ip_network, ("192.168.10.0/24", "192.168.225.0/24")))


class ConsoleProxy(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def handle(self):
        self.connection.settimeout(15)
        super().handle()

    def is_lab_request(self):
        peer = ip_address(self.client_address[0])
        if self.headers.get("Host") != self.server.authority or not any(peer in net for net in LAB_NETWORKS):
            self.send_error(403)
            return False
        return True

    def do_GET(self):
        if not self.is_lab_request():
            return
        if self.path not in GET_PATHS and not re.fullmatch(r"/api/frames/[a-f0-9]{64}\.jpg", self.path):
            self.send_error(404)
            return
        headers = {"Last-Event-ID": self.headers.get("Last-Event-ID", "")[:32]}
        self.forward(headers)

    def do_POST(self):
        if not self.is_lab_request():
            return
        if self.headers.get("Origin") != "http://" + self.server.authority:
            self.send_error(403)
            return
        if self.path not in CONTROL_PATHS and not re.fullmatch(r"/api/hardware/[a-z]+-\d+/(stop|rejoin)", self.path):
            self.send_error(404)
            return
        if self.headers.get_content_type() != "application/json" or self.headers.get("Transfer-Encoding"):
            self.send_error(400)
            return
        lengths = self.headers.get_all("Content-Length") or []
        if len(lengths) != 1 or not re.fullmatch(r"[0-9]{1,4}", lengths[0]) or not 0 < int(lengths[0]) <= 2048:
            self.send_error(400)
            return
        try:
            body = self.rfile.read(int(lengths[0]))
        except OSError:
            self.send_error(408)
            return
        if len(body) != int(lengths[0]):
            self.send_error(400)
            return
        headers = {
            "Origin": "http://" + LOOPBACK,
            "Content-Type": "application/json",
            "X-Demo-Control": self.headers.get("X-Demo-Control", ""),
        }
        self.forward(headers, body)

    def forward(self, headers, body=None):
        upstream = HTTPConnection(LOOPBACK, timeout=26)
        try:
            upstream.request(self.command, self.path, body=body, headers=headers)
            response = upstream.getresponse()
        except (OSError, HTTPException, ValueError):
            self.send_error(502, "Console unavailable")
            upstream.close()
            return
        try:
            self.send_response(response.status)
            for name in ("Content-Type", "Content-Length", "Cache-Control", "X-Content-Type-Options", "X-Frame-Options"):
                value = response.getheader(name)
                if value is not None:
                    self.send_header(name, value)
            self.send_header("Referrer-Policy", "no-referrer")
            self.end_headers()
            while chunk := response.read1(65536):
                self.wfile.write(chunk)
                self.wfile.flush()
        except (OSError, HTTPException):
            pass
        finally:
            upstream.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bind", required=True)
    parser.add_argument("--port", type=int, default=18751)
    cfg = parser.parse_args()
    address = ip_address(cfg.bind)
    if not any(address in net for net in LAB_NETWORKS):
        parser.error("the listener must use a lab LAN address")
    with ThreadingHTTPServer((cfg.bind, cfg.port), ConsoleProxy) as server:
        server.authority = f"{cfg.bind}:{cfg.port}"
        server.serve_forever()


if __name__ == "__main__":
    main()
