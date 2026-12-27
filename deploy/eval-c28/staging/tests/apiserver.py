"""A throwaway kube-apiserver and its etcd on 127.0.0.1, from the envtest binaries (`make envtest` downloads them to
~/.local/share/kubebuilder-envtest/k8s/<version>; `make envtest-python` sets C28_ENVTEST_ASSETS to that directory), with
their own data directory and a random token. Nothing here can reach a cluster. The API server can be killed and started
again on the same data. There are no controllers and no kubelet."""
import ctypes
import http.client
import json
import os
import secrets
import signal
import socket
import ssl
import subprocess
import threading
import time

import pytest

ASSETS = os.environ.get("C28_ENVTEST_ASSETS", "")
REQUIRED = os.environ.get("C28_ENVTEST_REQUIRED") == "1"
needed = pytest.mark.skipif(not ASSETS and not REQUIRED, reason="C28_ENVTEST_ASSETS is not set (the envtest binaries)")


def _port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def die_with_me():
    ctypes.CDLL(None).prctl(1, signal.SIGKILL)         # PR_SET_PDEATHSIG: a killed test leaves nothing behind


class Client:
    """One identity's connections, one for each thread: a test and what acts beside it ask at the same time."""

    def __init__(self, port, ca, token):
        self.port, self.token, self.tls, self._mine = port, token, ssl.create_default_context(cafile=ca), threading.local()

    @property
    def connection(self):
        return getattr(self._mine, "connection", None)

    @connection.setter
    def connection(self, c):
        self._mine.connection = c

    def call(self, method, path, body=None, kind="application/json"):
        """(status, the answer; {} for a page that is not JSON). A GET on a connection that died with an earlier server is
        sent once more."""
        old = self.connection
        if old is None:
            self.connection = http.client.HTTPSConnection("127.0.0.1", self.port, context=self.tls, timeout=20)
        try:
            self.connection.request(method, path, None if body is None else json.dumps(body), {
                "Authorization": f"Bearer {self.token}", "Content-Type": kind, "Accept": "application/json"})
            r = self.connection.getresponse()
            data = r.read()
            return r.status, json.loads(data) if data[:1] == b"{" else {}
        except (OSError, http.client.HTTPException, ValueError):
            self.connection.close()
            self.connection = None
            if old is None or method != "GET":
                raise
            return self.call(method, path)


class Server:
    def __init__(self, d):
        assert all(os.path.isfile(os.path.join(ASSETS, b)) for b in ("etcd", "kube-apiserver", "kubectl")), \
            "C28_ENVTEST_REQUIRED=1 but C28_ENVTEST_ASSETS does not hold etcd, kube-apiserver and kubectl"
        self.d, self.procs, self.ca = d, {}, str(d / "certs" / "apiserver.crt")
        client, peer, self.port, self.token = _port(), _port(), _port(), secrets.token_hex(16)
        subprocess.run(["openssl", "genrsa", "-out", str(d / "sa.key"), "2048"], check=True, capture_output=True)
        (d / "tokens.csv").write_text(f"{self.token},admin,admin,system:masters\n")
        self.argv = {"etcd": [
            "--data-dir", str(d / "etcd"), "--unsafe-no-fsync", "--listen-client-urls", f"http://127.0.0.1:{client}",
            "--advertise-client-urls", f"http://127.0.0.1:{client}", "--listen-peer-urls", f"http://127.0.0.1:{peer}"],
            "kube-apiserver": [
            f"--etcd-servers=http://127.0.0.1:{client}", "--bind-address=127.0.0.1", "--advertise-address=127.0.0.1",
            f"--secure-port={self.port}", f"--cert-dir={d / 'certs'}", "--service-account-issuer=https://local",
            f"--service-account-key-file={d / 'sa.key'}", f"--service-account-signing-key-file={d / 'sa.key'}",
            "--service-cluster-ip-range=10.0.0.0/24", f"--token-auth-file={d / 'tokens.csv'}",
            "--authorization-mode=RBAC", "--disable-admission-plugins=ServiceAccount"]}
        self.kubeconfig = {"path": str(d / "kubeconfig"), "context": "local"}
        (d / "kubeconfig").write_text(json.dumps({
            "apiVersion": "v1", "kind": "Config", "current-context": "local",
            "clusters": [{"name": "local", "cluster": {"server": f"https://127.0.0.1:{self.port}",
                                                       "certificate-authority": self.ca}}],
            "users": [{"name": "admin", "user": {"token": self.token}}],
            "contexts": [{"name": "local", "context": {"cluster": "local", "user": "admin"}}]}))
        self.env = {"PATH": f"{ASSETS}:/usr/bin:/bin", "HOME": str(d)}        # the envtest kubectl, never another one

    def start(self, *names):
        for name in names or ("etcd", "kube-apiserver"):
            self.procs[name] = subprocess.Popen([os.path.join(ASSETS, name), *self.argv[name]], stdout=subprocess.DEVNULL,
                                                stderr=subprocess.DEVNULL, preexec_fn=die_with_me)
        end = time.time() + 90
        while True:
            try:
                if all(self.client().call("GET", path)[0] == 200 for path in (       # both are made at its first start
                        "/api/v1/namespaces/kube-system",
                        "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/system:basic-user")):
                    return self
            except (OSError, http.client.HTTPException, ValueError):
                pass
            assert time.time() < end, "the throwaway API server did not come up"
            time.sleep(0.3)

    def kill(self, *names):                            # the API server does not stop on SIGTERM once etcd is gone
        for name in names or ("kube-apiserver", "etcd"):
            p = self.procs.pop(name, None)
            if p:
                p.send_signal(signal.SIGKILL)
                p.wait()

    def client(self, token=None):
        return Client(self.port, self.ca, token or self.token)

    def kubectl(self, *args, **kw):
        return subprocess.run(["kubectl", "--kubeconfig", self.kubeconfig["path"], *args], env=self.env, check=True,
                              capture_output=True, text=True, **kw).stdout
