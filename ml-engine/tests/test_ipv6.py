"""A cluster whose addresses are IPv6: Kubernetes gives its own address to a pod without brackets (KUBERNETES_SERVICE_HOST=fd00::1), and the pod is
asked at an IPv6 address (by the kubelet's probes too). Real servers and connections, on ::1."""

import asyncio
import http.server
import json
import os
import shutil
import socket
import ssl
import subprocess
import sys
import threading
import time
import urllib.request

import pytest
import uvicorn

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from api import auth, serve  # noqa: E402
from api.identity import KubeReader, api_server  # noqa: E402

OPERATOR = "system:serviceaccount:pa:operator"


@pytest.fixture
def ipv6():
    try:
        with socket.create_server(("::1", 0), family=socket.AF_INET6):
            pass
    except OSError:
        pytest.skip("this computer has no IPv6")


@pytest.mark.parametrize("host,port,url", [("fd00:10:96::1", "6443", "https://[fd00:10:96::1]:6443"), ("[fd00:10:96::1]", "6443", "https://[fd00:10:96::1]:6443"),
                                           ("10.96.0.1", None, "https://10.96.0.1:443"), ("api.example", "6443", "https://api.example:6443"), (None, "443", "")])
def test_the_api_servers_url(monkeypatch, host, port, url):
    for name, value in (("KUBERNETES_SERVICE_HOST", host), ("KUBERNETES_SERVICE_PORT", port)):
        monkeypatch.delenv(name, raising=False)
        if value is not None:
            monkeypatch.setenv(name, value)
    assert api_server() == url


class Cluster(http.server.BaseHTTPRequestHandler):
    """The Kubernetes API, as far as the service asks it."""

    def do_GET(self):
        self.answer({"kind": "PredictiveAutoscaler"})

    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        self.answer({"status": {"authenticated": True, "user": {"username": OPERATOR}, "audiences": [auth.DEFAULT_AUDIENCE]}})

    def answer(self, what):
        body = json.dumps(what).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_a):
        pass


def test_the_service_reaches_an_api_server_at_an_ipv6_address(tmp_path, monkeypatch, ipv6):
    if shutil.which("openssl") is None:
        pytest.skip("openssl not available to make a throwaway certificate")
    subprocess.run(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes", "-days", "1", "-subj", "/CN=kube", "-addext",
                    "subjectAltName=IP:::1", "-keyout", str(tmp_path / "key"), "-out", str(tmp_path / "ca.crt")], check=True, capture_output=True)
    (tmp_path / "token").write_text("own")
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(tmp_path / "ca.crt", tmp_path / "key")
    server = type("Server", (http.server.ThreadingHTTPServer,), {"address_family": socket.AF_INET6})(("::1", 0), Cluster)
    server.socket = context.wrap_socket(server.socket, server_side=True)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "::1")
        monkeypatch.setenv("KUBERNETES_SERVICE_PORT", str(server.server_address[1]))
        assert KubeReader(sa_dir=str(tmp_path)).get("/apis/x") == {"kind": "PredictiveAutoscaler"}
        config = auth.AuthConfig(mode="tokenreview", subjects=frozenset({OPERATOR}))
        assert auth.TokenReviewer(config, sa_dir=str(tmp_path))._review_remote("a.b.c") == OPERATOR
    finally:
        server.shutdown()
        server.server_close()


def listening(*addresses):
    """The addresses among these at which the service of config_from_env answers."""
    async def app(scope, receive, send):
        assert scope["type"] == "http"
        await send({"type": "http.response.start", "status": 200, "headers": [(b"content-length", b"2")]})
        await send({"type": "http.response.body", "body": b"ok"})

    with socket.create_server(("127.0.0.1", 0)) as free:
        port = free.getsockname()[1]
    settings, _ = serve.config_from_env({"FORECASTER_PORT": str(port)})
    server = uvicorn.Server(uvicorn.Config(app, lifespan="off", log_level="error", **settings))
    thread = threading.Thread(target=lambda: asyncio.run(server.serve()), daemon=True)
    thread.start()
    while not server.started and thread.is_alive():
        time.sleep(0.01)
    found = []
    for address in addresses:
        try:
            with urllib.request.urlopen(f"http://{address}:{port}/", timeout=5) as answer:
                found.append(address) if answer.read() == b"ok" else None
        except OSError:
            pass
    server.should_exit = True
    thread.join(10)
    return found


def test_the_service_listens_at_every_address(ipv6):
    assert listening("127.0.0.1", "[::1]") == ["127.0.0.1", "[::1]"]


@pytest.mark.parametrize("without", ["no socket of this family", "no address of this family"])
def test_the_service_starts_on_a_computer_without_ipv6(monkeypatch, without):
    real = socket.socket

    class Socket(real):
        def __init__(self, family=-1, *a, **kw):
            if family == socket.AF_INET6 and without == "no socket of this family":
                raise OSError(97, "Address family not supported by protocol")
            super().__init__(family, *a, **kw)

        def bind(self, address):
            if self.family == socket.AF_INET6:
                raise OSError(99, "Cannot assign requested address")
            super().bind(address)

    monkeypatch.setattr(socket, "socket", Socket)
    assert listening("127.0.0.1") == ["127.0.0.1"]
