"""How the forecaster, the legacy forecasting API and the trainer reach a metrics store that needs credentials, a tenant
header or a private CA (data/metrics_store.py), against loopback servers. The table both languages are held to is
k8s-operator/controllers/testdata/metrics-store-parity.json (the operator's side: metrics_store_test.go)."""

import base64
import json
import logging
import os
import shutil
import ssl
import subprocess
import sys
import threading
import traceback
import urllib.parse
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from data import metrics_store as ms  # noqa: E402
from data.history import HistoryUnavailable, query_history  # noqa: E402
from data.victoriametrics_collector import VictoriaMetricsCollector  # noqa: E402
from forecasting.history import read_rps_history  # noqa: E402
from tests.b4_helpers import make_signal, product_body  # noqa: E402

ML_ENGINE = Path(__file__).resolve().parents[1]
PARITY = json.loads((ML_ENGINE.parent / "k8s-operator" / "controllers" / "testdata" / "metrics-store-parity.json").read_text())
SIG = make_signal(namespace="shop", name="web")
NOW = datetime(2026, 11, 6, 12, 5, tzinfo=timezone.utc)
SETTINGS = ("PROMETHEUS_AUTH_DIR", "PROMETHEUS_CA_FILE", "PROMETHEUS_HEADERS")


def v1(url):
    return query_history(url, SIG.query, now=NOW, hours=1)


def v2(url):
    return read_rps_history(url, SIG, now=NOW, interval_s=300, history_seconds=3600)


def legacy(url):
    out = VictoriaMetricsCollector(url).query_range(SIG.query, NOW - timedelta(hours=1), NOW, step="10m")
    return out["data"]["result"] if out["status"] == "success" else None


READERS = {"query_history": v1, "read_rps_history": v2, "collector": legacy}
every_reader = pytest.mark.parametrize("reader", READERS.values(), ids=READERS.keys())


class Store:
    """A loopback query_range that records the requests. answer(handler) overrides the normal answer."""

    def __init__(self, answer=None, certificate=None):
        self.seen, self.paths, store = [], [], self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                store.seen.append(self.headers)
                store.paths.append(self.path.partition("?")[0])
                (answer or store.measured)(self)

            def log_message(self, *a):
                pass

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        if certificate:
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.load_cert_chain(*map(str, certificate))
            self.httpd.socket = ctx.wrap_socket(self.httpd.socket, server_side=True)
        self.url = f"http{'s' if certificate else ''}://127.0.0.1:{self.httpd.server_port}"
        threading.Thread(target=self.httpd.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()

    @staticmethod
    def measured(h):
        q = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(h.path).query))
        step = {"10m": 600}.get(q["step"]) or int(q["step"].rstrip("s"))
        values = [[t, "1"] for t in range(int(q["start"]) // step * step, int(q["end"]) + 1, step) if t >= int(q["start"])]
        reply(h, 200, json.dumps({"status": "success", "data": {"resultType": "matrix", "result": [{"values": values}]}}))

    def sent(self, name):
        return [h.get(name) for h in self.seen]


def reply(h, status, body, **headers):
    h.send_response(status)
    for k, v in headers.items():
        h.send_header(k, v)
    h.send_header("Content-Length", str(len(body.encode())))
    h.end_headers()
    h.wfile.write(body.encode())


@pytest.fixture
def store():
    made = []

    def make(*a, **kw):
        made.append(Store(*a, **kw))
        return made[-1]
    yield make
    for s in made:
        s.httpd.shutdown()
        s.httpd.server_close()


@pytest.fixture
def access(monkeypatch, tmp_path):
    """Sets the environment as the chart does; files is the content of the mounted Secret."""
    for name in SETTINGS:
        monkeypatch.delenv(name, raising=False)

    def configure(files=None, headers=None, ca=None):
        if files is not None:
            d = tmp_path / "prometheus-auth"
            shutil.rmtree(d, ignore_errors=True)
            d.mkdir()
            for k, v in files.items():
                (d / k).write_bytes(v.encode())
            monkeypatch.setenv("PROMETHEUS_AUTH_DIR", str(d))
        if headers is not None:
            monkeypatch.setenv("PROMETHEUS_HEADERS", headers if isinstance(headers, str) else json.dumps(headers))
        if ca is not None:
            monkeypatch.setenv("PROMETHEUS_CA_FILE", str(ca))
    return configure


def read(reader, url, caplog):
    """(whether the reader got its data, all it said: the exception with its causes, and the log)."""
    caplog.clear()
    with caplog.at_level(logging.DEBUG):
        try:
            return bool(reader(url)), caplog.text
        except Exception as e:
            return False, "".join(traceback.format_exception(e)) + caplog.text


# --- what is sent, and what is refused ------------------------------------------------------------------------------

@pytest.mark.parametrize("case", PARITY["credentials"], ids=lambda c: c["name"])
def test_the_credentials_follow_the_parity_table(store, access, case):
    s = store()
    access(files=case["files"])
    if "error" in case:
        with pytest.raises(HistoryUnavailable) as e:                    # 503 for the operator, never a request
            v1(s.url)
        assert str(e.value) == f"history query failed: {PARITY['not_usable']}{case['error']}" and s.seen == []
    else:
        assert v1(s.url) and s.sent("Authorization") == [case["authorization"]]


def test_the_credential_size_limit_and_an_unreadable_key(store, access, tmp_path):
    s, limit = store(), PARITY["max_credential_bytes"]
    assert ms.MAX_CREDENTIAL_BYTES == limit
    access(files={"token": "x" * limit})
    assert v1(s.url) and len(s.seen) == 1
    access(files={"token": "x" * (limit + 1)})
    with pytest.raises(HistoryUnavailable, match=PARITY["too_long"]):
        v1(s.url)
    access(files={})
    (tmp_path / "prometheus-auth" / "token").mkdir()                    # present, but not readable as a file
    with pytest.raises(HistoryUnavailable, match="the key token in the Secret of .* cannot be read"):
        v1(s.url)
    assert len(s.seen) == 1


@pytest.mark.parametrize("case", PARITY["headers"], ids=lambda c: c["name"])
def test_the_headers_follow_the_parity_table(store, access, case):
    s = store()
    access(headers=case["headers"])
    if "error" in case:
        with pytest.raises(HistoryUnavailable) as e:
            v1(s.url)
        assert str(e.value) == f"history query failed: {PARITY['not_usable']}{case['error']}" and s.seen == []
    else:
        assert v1(s.url) and {k: s.sent(k) for k in case["headers"]} == {k: [v] for k, v in case["headers"].items()}


@pytest.mark.parametrize("raw,error", [('{"X-Scope-OrgID":"a","x-scope-orgid":"b"}', "headers_twice"),
                                       ("null", "headers_not_a_map"), ('["a"]', "headers_not_a_map"),
                                       ("{", "headers_not_a_map")])
def test_headers_that_are_not_one_map_are_refused(store, access, raw, error):
    s = store()
    access(headers=raw)
    with pytest.raises(HistoryUnavailable) as e:
        v1(s.url)
    assert str(e.value).endswith(PARITY["not_usable"] + PARITY[error]) and s.seen == []


@every_reader
@pytest.mark.parametrize("case", PARITY["urls"], ids=lambda c: c["name"])
def test_every_reader_follows_the_parity_table_of_the_urls(store, access, caplog, reader, case):
    # Prometheus answers a doubled slash with a redirect, which no reader follows.
    s = store()
    assert read(reader, s.url + case["url"], caplog)[0]
    assert s.paths == [case["base"] + "/api/v1/query_range"]


@every_reader
def test_every_reader_reads_the_mounted_secret_for_each_request(store, access, caplog, reader):
    s = store()
    assert read(reader, s.url, caplog)[0] and s.sent("Authorization") == [None]         # nothing configured: as before
    access(files={"token": "first\n"}, headers={"X-Scope-OrgID": "team-a"})
    assert read(reader, s.url, caplog)[0]
    access(files={"username": "reader", "password": "second"})                          # rotated, to another kind too
    assert read(reader, s.url, caplog)[0]
    access(files={})                                                                    # the Secret is gone
    assert not read(reader, s.url, caplog)[0]
    access(files={"token": "third"})
    assert read(reader, s.url, caplog)[0]
    assert s.sent("Authorization") == [None, "Bearer first", "Basic " + base64.b64encode(b"reader:second").decode(),
                                       "Bearer third"]
    assert s.sent("X-Scope-OrgID") == [None, "team-a", "team-a", "team-a"]


# --- a private CA ---------------------------------------------------------------------------------------------------

@pytest.fixture(scope="module")
def pki(tmp_path_factory):
    """store, other: self-signed certificates for 127.0.0.1 (their own CAs). issued: signed by `middle`, an
    intermediate CA whose certificate is not self-signed (what a private PKI often gives out as its ca.crt)."""
    if shutil.which("openssl") is None:
        pytest.skip("openssl not available to make throwaway certificates")
    d = tmp_path_factory.mktemp("pki")
    key = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"]

    def openssl(*a):
        subprocess.run(["openssl", *map(str, a)], check=True, capture_output=True, cwd=d)
    for name in ("store", "other", "root"):
        openssl("req", "-x509", *key, "-days", "1", "-subj", f"/CN={name}", "-addext", "subjectAltName=IP:127.0.0.1",
                "-keyout", f"{name}.key", "-out", f"{name}.crt")
    for name, by, ext in (("middle", "root", "basicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign\n"),
                          ("issued", "middle", "subjectAltName=IP:127.0.0.1\n")):
        (d / f"{name}.ext").write_text(ext)
        openssl("req", "-new", *key, "-subj", f"/CN={name}", "-keyout", f"{name}.key", "-out", f"{name}.csr")
        openssl("x509", "-req", "-in", f"{name}.csr", "-CA", f"{by}.crt", "-CAkey", f"{by}.key", "-set_serial", "7",
                "-days", "1", "-extfile", f"{name}.ext", "-out", f"{name}.crt")
    return d


@every_reader
def test_a_private_ca_is_the_only_one_trusted(store, access, caplog, pki, tmp_path, reader):
    s = store(certificate=(pki / "store.crt", pki / "store.key"))
    ok, said = read(reader, s.url, caplog)
    assert not ok and "CERTIFICATE_VERIFY_FAILED" in said               # the system roots do not know a private CA
    ca = tmp_path / "ca.crt"
    shutil.copy(pki / "store.crt", ca)
    access(ca=ca, files={"token": "tok-1"})
    assert read(reader, s.url, caplog)[0] and s.sent("Authorization") == ["Bearer tok-1"]
    assert len(ms._ca_context(s.url).get_ca_certs()) == 1               # not the system roots as well
    shutil.copy(pki / "other.crt", ca)                                  # rotated: the next read uses the new CA
    ok, said = read(reader, s.url, caplog)
    assert not ok and "CERTIFICATE_VERIFY_FAILED" in said
    for content in ("", "not a certificate"):
        ca.write_text(content)
        ok, said = read(reader, s.url, caplog)
        assert not ok and PARITY["not_usable"] + PARITY["ca_invalid"] in said
    ca.unlink()
    ok, said = read(reader, s.url, caplog)
    assert not ok and PARITY["not_usable"] + PARITY["ca_missing"] in said
    assert len(s.seen) == 1
    shutil.copy(pki / "store.crt", ca)
    assert read(reader, s.url, caplog)[0]
    ok, said = read(reader, s.url.replace("127.0.0.1", "localhost"), caplog)
    assert not ok and "mismatch" in said.lower() and len(s.seen) == 2   # the certificate names 127.0.0.1 only


def test_the_ca_may_be_an_intermediate_and_needs_https(store, access, pki):
    access(ca=pki / "middle.crt")
    assert v1(store(certificate=(pki / "issued.crt", pki / "issued.key")).url)   # as the operator's client accepts it
    plain = store()
    with pytest.raises(HistoryUnavailable, match=PARITY["ca_without_https"]):
        v1(plain.url)
    assert plain.seen == []


# --- redirects, refusals and leaks ----------------------------------------------------------------------------------

@every_reader
def test_no_reader_follows_a_redirect(store, access, caplog, reader):
    target = store()
    s = store(answer=lambda h: reply(h, 307, "", Location=target.url + "/api/v1/query_range?x=1"))
    for configure in ({}, {"files": {"token": "tok-1"}}, {"headers": {"X-Scope-OrgID": "team-a"}}):
        access(**configure)
        ok, said = read(reader, s.url, caplog)
        assert not ok and "307" in said
    assert target.seen == [] and len(s.seen) == 3


@every_reader
@pytest.mark.parametrize("status", [401, 403])
def test_a_refused_store_names_the_chart_values(store, access, caplog, reader, status):
    s = store(answer=lambda h: reply(h, status, "a login page"))
    for files in (None, {"token": "tok-1"}):
        access(files=files)
        ok, said = read(reader, s.url, caplog)
        assert not ok and PARITY["refused"][str(status)] in said and "login page" not in said


@every_reader
@pytest.mark.parametrize("files", [{"token": "tok-SECRET-2"}, {"username": "reader-SECRET-4", "password": "pw-SECRET-1"},
                                   {"token": "tok-SECRET-2\nX: y"}, {"username": "a-SECRET-4:x", "password": "pw-SECRET-1"},
                                   {"token": "tok-SECRET-2 \u2026"}], ids=["token", "basic", "lines", "colon", "ascii"])
def test_nothing_of_the_credentials_leaks(store, access, caplog, reader, files):
    # A store, or a proxy in front of it, may echo the request in any answer.
    basic = base64.b64encode(f"{files.get('username')}:{files.get('password')}".encode()).decode()
    for status in (200, 302, 400, 401, 403, 422, 500, 503):
        s = store(answer=lambda h: reply(h, status, f"you sent {h.headers}", Location="/login?" + urllib.parse.quote(str(h.headers))))
        access(files=files, headers={"X-Scope-OrgID": "tenant-SECRET-3"})
        ok, said = read(reader, s.url, caplog)
        assert not ok and said and "SECRET" not in said and basic not in said, said


def test_a_header_value_that_cannot_be_sent_is_not_quoted(access, caplog):
    access(headers={"X-Scope-OrgID": "tenant-SECRET-3\nX: y"})          # http.client would print the value
    for reader in READERS.values():
        ok, said = read(reader, "http://127.0.0.1:1", caplog)
        assert not ok and "X-Scope-OrgID" in said and "SECRET" not in said


@pytest.mark.parametrize("url", ["http://reader:SECRET@{}", "http://SECRET@{}", "http://reader:SEC%RET@{}",
                                 "http://reader:SEC/RET@{}", "http://{}/SECRET@y"])
def test_user_information_in_the_url_is_refused_and_never_shown(store, access, caplog, url):
    s = store()
    url = url.format(s.url.removeprefix("http://"))
    for reader in READERS.values():
        ok, said = read(reader, url, caplog)
        assert not ok and PARITY["not_usable"] + PARITY["user_information"] in said
        assert "SEC" not in said, said
    assert s.seen == [] and query_history(s.url, "sum(rate(x[1m] @ end()))", now=NOW, hours=1)     # PromQL's own @


@pytest.mark.parametrize("url,shown", [
    ("http://prom:9090/select/0/prometheus", "http://prom:9090/select/0/prometheus"),
    ("https://reader:pw@prom:9090/x", "https://prom:9090/x"), ("http://reader:p/w@prom", "http://prom"),
    ("http://a:b@c@prom", "http://prom"), ("reader:pw@prom:9090", "prom:9090"), ("", "")])
def test_the_url_of_a_log_line_has_no_user_information(url, shown):
    assert ms.shown_url(url) == shown


# --- the components ---------------------------------------------------------------------------------------------------

def test_the_statistical_forecaster_sends_the_credentials_and_reports_a_refusal(store, access, tmp_path):
    from forecasting.clock import ManualClock
    from forecasting.service import ForecastService, ServiceConfig, ServiceError
    from tests import test_statistical_service as T
    s = store()
    service = lambda name, url: ForecastService(  # noqa: E731
        ServiceConfig(prometheus_url=url, state_dir=str(tmp_path / name), fit_mode="off"), reader=T.Reader(),
        clock=ManualClock(T.T0 * 1000 + 10_000))
    access(files={"token": "tok-1"}, headers={"X-Scope-OrgID": "team-a"})
    assert service("ok", s.url).predict(T.body(T.T0))["unit"] == "requests/second"
    assert set(s.sent("Authorization")) == {"Bearer tok-1"} and set(s.sent("X-Scope-OrgID")) == {"team-a"}
    refusing = store(answer=lambda h: reply(h, 401, "a login page"))
    with pytest.raises(ServiceError) as e:
        service("refused", refusing.url).predict(T.body(T.T0))
    assert (e.value.status, e.value.reason) == (503, "DataUnavailable")
    assert e.value.message.startswith("history unavailable: " + PARITY["refused"]["401"])
    assert "login page" not in e.value.message


def test_the_legacy_api_sends_the_credentials_and_reports_a_refusal(store, access, monkeypatch):
    from fastapi.testclient import TestClient
    from api import main as api_main
    monkeypatch.setattr(api_main, "resolve_signal", lambda request, reader, watch: SIG)
    client, body = TestClient(api_main.app), product_body(SIG)
    s = store()
    access(files={"token": "tok-1"})
    monkeypatch.setattr(api_main, "PROMETHEUS_URL", s.url)
    assert "ModelUnavailable" in client.post("/predict", json=body).json()["detail"]    # it read the history, then no model
    assert s.sent("Authorization") == ["Bearer tok-1"]
    monkeypatch.setattr(api_main, "PROMETHEUS_URL", store(answer=lambda h: reply(h, 403, "a login page")).url)
    r = client.post("/predict", json=body)
    assert r.status_code == 503 and r.json()["detail"] == "forecast unavailable: " + PARITY["refused"]["403"]


def test_the_legacy_api_points_its_collector_at_the_configured_store_and_logs_no_user_information():
    # The collector had its own setting: with credentials configured it would have sent them to the built-in address.
    env = {k: v for k, v in os.environ.items() if k not in SETTINGS + ("VICTORIA_METRICS_URL",)}
    env.update(KUBECONFIG="/dev/null", PROMETHEUS_URL="http://reader:SECRET@prom.example:9090", PYTHONPATH=str(ML_ENGINE))
    p = subprocess.run([sys.executable, "-c", "from api import main; assert main.vm_collector.vm_url == main.PROMETHEUS_URL"],
                       cwd=ML_ENGINE, env=env, capture_output=True, text=True, timeout=120)
    assert p.returncode == 0, p.stderr[-2000:]
    assert "initialized with URL: http://prom.example:9090" in p.stderr and "SECRET" not in p.stdout + p.stderr


def test_the_trainer_sends_the_credentials_and_never_logs_user_information(store, access, monkeypatch, tmp_path, caplog):
    from training import train_lstm_from_vm as t
    from training import train_nginx_test as entry
    s = store()
    access(files={"token": "tok-1"})
    kw = dict(namespace="shop", workload_name="web", app_name="web", model_dir=tmp_path)
    monkeypatch.setattr(t, "preflight_history", lambda df, **k: (False, "stop here", df, {}))
    assert t.train_requests_only(vm_url=s.url, query=SIG.query, **kw)["error"] == "stop here"     # it got the history
    assert t.train_requests_only(vm_url=s.url, **kw)["error"] == "stop here"                      # the built-in query
    assert s.sent("Authorization") == ["Bearer tok-1"] * 2
    refusing = store(answer=lambda h: reply(h, 401, "a login page"))
    assert t.train_requests_only(vm_url=refusing.url, query=SIG.query, **kw)["error"] == \
        "history not usable: " + PARITY["refused"]["401"]
    monkeypatch.setenv("PROMETHEUS_URL", "http://reader:SECRET@prom.example:9090")
    monkeypatch.setenv("TRAINING_TARGET", "shop/web-pa")
    monkeypatch.setenv("MODEL_DIR", str(tmp_path / "models"))
    monkeypatch.setattr(entry, "resolve_autoscaler", lambda reader, ns, name: SIG)
    with caplog.at_level(logging.INFO), pytest.raises(SystemExit) as e:
        entry.main()
    assert e.value.code == 1 and PARITY["user_information"] in caplog.text
    assert "http://prom.example:9090" in caplog.text and "SECRET" not in caplog.text


def test_the_manual_trainings_configuration_shows_no_user_information(monkeypatch, tmp_path, caplog):
    import config
    from training import train_lstm_from_vm as t
    monkeypatch.setitem(config.VICTORIA_METRICS_CONFIG, "url", "http://reader:SECRET@prom.example:9090")
    monkeypatch.setitem(config.TRAINING_CONFIG, "model_dir", str(tmp_path))
    urls = []
    monkeypatch.setattr(t, "train_requests_only", lambda **kw: urls.append(kw["vm_url"]) or {"success": False, "error": "x"})
    with caplog.at_level(logging.INFO):
        t.main()
    summary = (tmp_path / "training_summary.json").read_text()
    assert urls and "prom.example" in summary and "SECRET" not in summary + caplog.text
