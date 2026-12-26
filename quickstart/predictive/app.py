"""A small web application with a real capacity limit, for the predictive quickstart.

One pod works on WORKERS requests at a time, WORK_MS each, so it serves about WORKERS / WORK_MS requests per second and
no more. A request waits at most QUEUE_SECONDS for a free worker and is then refused with 503, as an overloaded service
would do. The pod reports Ready START_SECONDS after it started: that is the time a new pod is of no use yet.
/metrics counts every request received, served or refused: that is the demand the autoscaler reads.
"""
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

SERVICE = os.environ.get("SERVICE", "web")
WORKERS = int(os.environ.get("WORKERS", "4"))
WORK_SECONDS = float(os.environ.get("WORK_MS", "100")) / 1000
QUEUE_SECONDS = float(os.environ.get("QUEUE_SECONDS", "1.5"))
START_SECONDS = float(os.environ.get("START_SECONDS", "45"))
STARTED = time.monotonic()

lock = threading.Lock()
free = threading.BoundedSemaphore(WORKERS)
received = refused = 0


def ready():
    return time.monotonic() - STARTED >= START_SECONDS


class App(BaseHTTPRequestHandler):
    def answer(self, code, body=b""):
        self.send_response(code)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        global received, refused
        if self.path == "/ready":
            return self.answer(200 if ready() else 503)
        if self.path == "/metrics":
            with lock:
                text = (f'demo_requests_total{{namespace="demo",service="{SERVICE}"}} {received}\n'
                        f'demo_refused_total{{namespace="demo",service="{SERVICE}"}} {refused}\n')
            return self.answer(200, text.encode())
        with lock:
            received += 1
        if not free.acquire(timeout=QUEUE_SECONDS):
            with lock:
                refused += 1
            return self.answer(503, b"overloaded\n")
        try:
            time.sleep(WORK_SECONDS)
        finally:
            free.release()
        return self.answer(200, b"ok\n")

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 512
    daemon_threads = True


if __name__ == "__main__":
    Server(("", 8000), App).serve_forever()
