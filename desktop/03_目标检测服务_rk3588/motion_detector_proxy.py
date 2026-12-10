"""FA HTTP relay for detectors that return boxes without camera motion."""

import http.client
from http.server import BaseHTTPRequestHandler
import json
from time import perf_counter

from camera_motion import MotionFrameCache


MAX_REQUEST_BYTES = 64 * 1024
MAX_RESPONSE_BYTES = 2 * 1024 * 1024


def motion_proxy_handler(upstream_host, upstream_port, resolve_frame, audit=None):
    """Build a handler for one configured upstream and a trusted local frame resolver."""
    motion_frames = MotionFrameCache()

    class MotionProxy(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):
            if self.path == "/health":
                self.exchange("GET")
            else:
                self.send_error(404)

        def do_POST(self):
            if self.path == "/detect":
                self.exchange("POST")
            else:
                self.send_error(404)

        def exchange(self, method):
            started = perf_counter()
            connection = http.client.HTTPConnection(upstream_host, upstream_port, timeout=3)
            payload = {}
            try:
                body, headers = None, {}
                if method == "POST":
                    length = int(self.headers.get("Content-Length", "0"))
                    if not 0 < length <= MAX_REQUEST_BYTES:
                        raise ValueError("unexpected detection request size")
                    body = self.rfile.read(length)
                    payload = json.loads(body)
                    current = resolve_frame(payload["frame_ref"])
                    headers["Content-Type"] = "application/json"

                connection.request(method, self.path, body, headers)
                reply = connection.getresponse()
                result = reply.read(MAX_RESPONSE_BYTES + 1)
                if len(result) > MAX_RESPONSE_BYTES:
                    raise ValueError("oversize detection response")
                code = reply.status

                if method == "POST":
                    received = perf_counter()
                    detection = json.loads(result)
                    native_motion = detection.get("camera_motion") is not None
                    if 200 <= code < 300 and not native_motion:
                        try:
                            if motion_frames.complete_detection(detection, current, int(payload["frame_index"])):
                                result = json.dumps(detection, separators=(",", ":"), allow_nan=False).encode("utf-8")
                        except (OSError, ValueError, KeyError, TypeError):
                            detection = json.loads(result)
                    if audit is not None:
                        audit(payload, detection, upstream_host, started, native_motion,
                              (received - started) * 1000, (perf_counter() - received) * 1000)
            except (OSError, ValueError, KeyError, TypeError, AttributeError, http.client.HTTPException) as error:
                code = 502
                result = json.dumps({"status": "proxy_error", "error": str(error)}).encode("utf-8")
                if method == "POST" and audit is not None:
                    audit(payload, {"status": "proxy_error"}, upstream_host, started)
            finally:
                connection.close()

            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(result)))
            self.end_headers()
            self.wfile.write(result)

        def log_message(self, fmt, *args):
            pass

    return MotionProxy
