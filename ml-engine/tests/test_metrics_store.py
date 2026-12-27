"""How the forecaster, the legacy forecasting API and the trainer reach a metrics store that needs credentials, a tenant
header or a private CA (data/metrics_store.py), against loopback servers. The table both languages are held to is
k8s-operator/controllers/testdata/metrics-store-parity.json (the operator's side: metrics_store_test.go)."""

import base64
import json
import logging
import os
import random
import re
import shutil
import ssl
import subprocess
import sys
import threading
import traceback
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from data import metrics_store as ms  # noqa: E402
from data.bounded_http import UnknownAuthority, bounded_get  # noqa: E402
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

# What the access settings of the leak tests hold: the same as in the operator's test. No six characters in a row of them
# are part of any message.
TOKEN, USER, PASSWORD, TENANT, NUMBER = "zq7-Kx9w.Vt4~Jp2", "uq8Hn3xB", "Wz5!mR7+kD9~", "tQ6-yL2f_8Gs", "739184291737200"
PLAIN = {"X-Scope-OrgID": TENANT, "X-Account": NUMBER}
WITH_TOKEN = {"files": {"token": TOKEN}, "headers": PLAIN}
every_echo = pytest.mark.parametrize("echo", PARITY["echoes"], ids=lambda e: e["name"])
FILL = {"type": "matrix", "zeros": "0" * 400, "deep": "[" * 100_000, "filler": "x" * (11 << 20)}


def quotes(text):
    """The parts of the access settings that a text repeats."""
    texts = [TOKEN, USER, PASSWORD, TENANT, base64.b64encode(f"{USER}:{PASSWORD}".encode()).decode()]
    parts = [t[i:i + 6] for t in texts for i in range(len(t) - 5)] + [NUMBER[i:i + 8] for i in range(4)]
    return [p for p in parts if p in text]


def wire(echo, h):
    """The answer of the parity table to the request h (echoes_about), as it goes over the wire: each character is a byte."""
    answer = echo.get("answer")
    if answer is None:
        body = echo.get("body")
        if body is None:
            body = '{"status":"success","data":{"resultType":"{type}","result":[{"values":[%s]}]}}' % echo["sample"]
        answer = (f"HTTP/1.1 {echo.get('status', 200)} {{authorization}}\r\nContent-Length: {{length}}\r\n"
                  f"WWW-Authenticate: {{authorization}}\r\n\r\n{body}")
    q = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(h.path).query))
    step = {"10m": 600, "1m": 60}.get(q["step"]) or int(q["step"].rstrip("s"))
    authorization = h.headers.get("Authorization") or f"Tenant {h.headers['X-Scope-OrgID']}"
    for name, value in {"authorization": authorization, "credential": authorization.partition(" ")[2],
                        "tenant": h.headers["X-Scope-OrgID"], "number": h.headers["X-Account"],
                        "time": str(int(q["end"]) // step * step), **FILL}.items():
        answer = answer.replace("{%s}" % name, value)
    head, end, body = answer.partition("\r\n\r\n")
    return (head.replace("{length}", str(len(body))) + end + body).encode("latin-1")


def words(echo):
    """What the readers of a history say of this answer; "" when they may accept it."""
    says = echo.get("says", "")
    if "status" in echo:
        return PARITY["refused"].get(str(echo["status"]), f"HTTP {echo['status']}")
    return (says if isinstance(says, str) else says.get("service", "")).replace("{type}", "matrix")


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
def hostile(store):
    """A store, or a proxy in front of it, that gives the request's headers back at the place that the table says."""
    def answer(echo, h):
        try:
            h.wfile.write(wire(echo, h))
        except OSError:                             # the client has read enough
            pass
    return lambda echo: store(answer=lambda h: answer(echo, h))


@pytest.fixture
def said(caplog, capfd):
    """said(call) -> (its result or None, all that came out of it: the error with its causes, the log and both outputs)."""
    def run(call):
        caplog.clear()
        capfd.readouterr()
        result, error = None, ""
        with caplog.at_level(logging.DEBUG):
            try:
                result = call()
            except (Exception, SystemExit) as e:
                error = "".join(traceback.format_exception(e))
        return result, error + caplog.text + "".join(capfd.readouterr())
    return run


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
    intermediate CA whose certificate is not self-signed (what a private PKI often gives out as its ca.crt). renewed:
    a CA with the name and the key identifier of `middle`, but another key. named, namesake, elsewhere (for another
    host) and expired have the token as their name, as a store can make them after the first query."""
    if shutil.which("openssl") is None:
        pytest.skip("openssl not available to make throwaway certificates")
    d = tmp_path_factory.mktemp("pki")
    key = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"]

    def openssl(*a):
        subprocess.run(["openssl", *map(str, a)], check=True, capture_output=True, cwd=d)
    for name in ("store", "other", "root"):
        openssl("req", "-x509", *key, "-days", "1", "-subj", f"/CN={name}", "-addext", "subjectAltName=IP:127.0.0.1",
                "-keyout", f"{name}.key", "-out", f"{name}.crt")
    authority = "basicConstraints=critical,CA:TRUE\nkeyUsage=critical,keyCertSign\nsubjectKeyIdentifier=01020304\n"
    for name, called, by, ext in (("middle", "middle", "root", authority), ("renewed", "middle", "root", authority),
                                  ("issued", "issued", "middle", "subjectAltName=IP:127.0.0.1\n")):
        (d / f"{name}.ext").write_text(ext)
        openssl("req", "-new", *key, "-subj", f"/CN={called}", "-keyout", f"{name}.key", "-out", f"{name}.csr")
        openssl("x509", "-req", "-in", f"{name}.csr", "-CA", f"{by}.crt", "-CAkey", f"{by}.key", "-set_serial", "7",
                "-days", "1", "-extfile", f"{name}.ext", "-out", f"{name}.crt")
    for name, also, days in (("named", ",DNS:localhost", 1), ("namesake", "", 1), ("elsewhere", "", 1),
                             ("expired", ",DNS:localhost", -1)):
        (d / f"{name}.ext").write_text(f"subjectAltName=DNS:{TOKEN}{also}\n")
        openssl("req", "-new", *key, "-subj", f"/CN={TOKEN}", "-keyout", f"{name}.key", "-out", f"{name}.csr")
        openssl("x509", "-req", "-in", f"{name}.csr", "-signkey", f"{name}.key", "-days", days, "-extfile", f"{name}.ext",
                "-out", f"{name}.crt")
    return d


@every_reader
def test_a_private_ca_is_the_only_one_trusted(store, access, caplog, pki, tmp_path, reader):
    s = store(certificate=(pki / "store.crt", pki / "store.key"))
    untrusted = "certificate signed by unknown authority (check prometheus.caSecret)"        # as the operator says it
    ok, said = read(reader, s.url, caplog)
    assert not ok and untrusted in said                                 # the system roots do not know a private CA
    ca = tmp_path / "ca.crt"
    shutil.copy(pki / "store.crt", ca)
    access(ca=ca, files={"token": "tok-1"})
    assert read(reader, s.url, caplog)[0] and s.sent("Authorization") == ["Bearer tok-1"]
    assert len(ms._ca_context(s.url).get_ca_certs()) == 1               # not the system roots as well
    shutil.copy(pki / "other.crt", ca)                                  # rotated: the next read uses the new CA
    ok, said = read(reader, s.url, caplog)
    assert not ok and untrusted in said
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


def test_requests_at_the_same_time_trust_each_its_own_ca(store, pki):
    """The API server has a private CA and the store another one, and the context with the system's authorities is kept for all requests that name none.
    Eight at a time are accepted or refused as if each were alone."""
    servers = {n: store(answer=lambda h: reply(h, 200, "ok"), certificate=(pki / f"{n}.crt", pki / f"{n}.key")).url for n in ("store", "other")}

    def ask(case):
        server, ca = case
        context = None if ca is None else ssl.create_default_context(cafile=str(pki / f"{ca}.crt"))
        try:
            return bounded_get(servers[server] + "/x", deadline_s=10, max_bytes=100, ssl_context=context)
        except UnknownAuthority:
            return "refused"

    cases = [(server, ca) for server in servers for ca in ("store", "other", None)] * 15
    random.Random(1).shuffle(cases)
    with ThreadPoolExecutor(8) as pool:
        got = list(zip(cases, pool.map(ask, cases)))
    assert [x for x in got if x[1] != ((200, b"ok") if x[0][0] == x[0][1] else "refused")] == []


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


@every_echo
def test_nothing_of_the_credentials_leaks(hostile, access, said, caplog, echo):
    # A store, or a proxy in front of it, may give the request back at any place of its answer. The messages are the same
    # for each kind of access, although the credentials differ in every character and in length: not one is quoted.
    s, messages = hostile(echo), []
    readers = {**READERS, "rates": lambda url: VictoriaMetricsCollector(url).get_istio_request_rate("web", "shop", hours=1)}
    for kind in ({"headers": PLAIN}, WITH_TOKEN, {"files": {"username": USER, "password": PASSWORD}}):
        access(**kind)
        for name, reader in readers.items():
            result, text = said(lambda: reader(s.url))
            assert quotes(text) == [] and "DecodeError" not in text, (name, text[:2000])   # the parser's error names bytes
            if name in ("query_history", "read_rps_history") and words(echo):
                assert result is None and words(echo) in text, (name, text[:2000])
            assert result is not None or not echo.get("accepted"), text[:2000]
            messages.append([line for line in text.splitlines() if "History" in line and ": " in line] + caplog.messages)
    n = len(readers)
    assert messages[:n] == messages[n:2 * n] == messages[2 * n:] and any(messages[:n])
    assert [a and a.partition(" ")[0] for a in s.sent("Authorization")] == [None] * n + ["Bearer"] * n + ["Basic"] * n


def test_the_collector_leaves_out_a_time_that_was_not_asked_for(store, access):
    # Its callers show the times: a tenant's number that comes back as one would be a date in the year 2009.
    access(headers={"X-Scope-OrgID": "1234567890"})

    def answer(h):
        start, end = (int(dict(urllib.parse.parse_qsl(h.path.partition("?")[2]))[k]) for k in ("start", "end"))
        values = [[t, "2"] for t in (start - 600, start, end, end + 600)] + [
            [t, "9"] for t in (int(h.headers["X-Scope-OrgID"]), start - 660, end + 660, None, "x", float("nan"))]
        reply(h, 200, json.dumps({"status": "success", "data": {"resultType": "matrix", "result": [{"values": values}]}}))
    rates = VictoriaMetricsCollector(store(answer=answer).url).get_istio_request_rate("web", "shop", hours=1)
    assert list(rates["value"]) == [2.0] * 4 and rates["timestamp"].min().year > 2025


@every_reader
@pytest.mark.parametrize("files", [{"token": f"{TOKEN}\nX: y"}, {"username": f"{USER}:x", "password": PASSWORD},
                                   {"token": f"{TOKEN} \u2026"}], ids=["lines", "colon", "ascii"])
def test_a_credential_that_is_not_sent_is_not_quoted(access, said, reader, files):
    access(files=files, headers=PLAIN)
    result, text = said(lambda: reader("http://127.0.0.1:1"))
    assert not result and PARITY["not_usable"] in text and quotes(text) == [], text


@pytest.mark.parametrize("case", [c for c in PARITY["failures"] if "service" in c], ids=lambda c: c["name"])
def test_a_failed_exchange_names_its_class_and_quotes_nothing(store, access, said, monkeypatch, pki, case):
    import socket
    import struct
    from data import bounded_http
    from tests.test_metric_contract import serve
    name, late, echo = case["name"], bool(case.get("timeout")), f"Bearer {TOKEN} {TENANT}"

    def peer(conn, stop):                                               # it answers whatever it hears
        conn.recv(65536)
        conn.sendall({"plain HTTP behind https": f"HTTP/1.1 400 {echo}\r\n\r\n", "half an answer in time":
                      f'HTTP/1.1 200 OK\r\nContent-Length: 900\r\n\r\n{{"status":"{echo}'}.get(name, "").encode())
        if name == "a reset":
            conn.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        stop.wait(10 if late else 0)
        conn.close()

    def lookup(*a, **kw):
        raise socket.gaierror(socket.EAI_NONAME, f"the name server says {echo}")
    certificate, ca = {"another CA": ("named", "namesake"), "a new CA of the same name": ("issued", "renewed"),
                       "a certificate for another host": ("elsewhere", "elsewhere"),
                       "an expired certificate": ("expired", "expired")}.get(name, (None, None))
    url, close = "http://127.0.0.1:1", lambda: None                     # a closed port
    if certificate:
        s = store(certificate=(pki / f"{certificate}.crt", pki / f"{certificate}.key"))
        url = s.url if certificate == "issued" else s.url.replace("127.0.0.1", "localhost")
    elif name == "an unknown name":
        url = "http://store.example"
        monkeypatch.setattr(bounded_http, "_getaddrinfo", lookup)
    elif name != "a closed port":
        url, close = serve(peer)
        url = url.replace("http", "https") if name == "plain HTTP behind https" else url
    access(**WITH_TOKEN, ca=ca and pki / f"{ca}.crt")
    limit = 0.5 if late else 20.0
    try:
        for read_it in (lambda: query_history(url, SIG.query, now=NOW, hours=1, deadline_s=limit),
                        lambda: read_rps_history(url, SIG, now=NOW, interval_s=300, history_seconds=3600,
                                                 deadline_s=limit)):
            result, text = said(read_it)
            text = re.sub(r"exceeded its [\d.]+ s", "exceeded its 0.5 s", text)            # the second one gives what is left
            assert not result and f"HistoryUnavailable: history query failed: {case['service']}\n" in text, text
            assert quotes(text) == [] and ("DeadlineExceeded" in text) == late, text
    finally:
        close()


def test_a_header_value_that_cannot_be_sent_is_not_quoted(access, caplog):
    access(headers={"X-Scope-OrgID": "tenant-SECRET-3\nX: y"})          # http.client would print the value
    for reader in READERS.values():
        ok, said = read(reader, "http://127.0.0.1:1", caplog)
        assert not ok and "X-Scope-OrgID" in said and "SECRET" not in said


def test_the_exchange_itself_quotes_no_header_that_it_cannot_send(store, said):
    from data.bounded_http import bounded_get                           # the Kubernetes API's token takes this way too
    s = store()
    result, text = said(lambda: bounded_get(s.url, headers={"Authorization": f"Bearer {TOKEN}\nX: y"}, deadline_s=20,
                                            max_bytes=10))
    assert not result and "TransportFailure: the URL or a header has a character that cannot be sent" in text
    assert quotes(text) == [] and s.seen == [], text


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
    svc = service("ok", s.url)
    assert svc.predict(T.body(T.T0))["unit"] == "requests/second"
    assert s.sent("Authorization") == ["Bearer tok-1"] * 2 and s.sent("X-Scope-OrgID") == ["team-a"] * 2     # two days
    access(files={"token": "tok-2"})                                    # rotated: the next minute's small query has it
    svc.clock.set((T.T0 + T.DT) * 1000 + 10_000)
    svc.predict(T.body(T.T0 + T.DT))
    assert s.sent("Authorization")[2:] == ["Bearer tok-2"] and s.sent("X-Scope-OrgID")[2:] == ["team-a"]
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


# --- what the components log and answer -------------------------------------------------------------------------------

def forecaster(tmp_path, url, at=10):
    from forecasting.clock import ManualClock
    from forecasting.service import ForecastService, ServiceConfig
    from tests import test_statistical_service as T
    return ForecastService(ServiceConfig(prometheus_url=url, state_dir=str(tmp_path / "state"), fit_mode="off"),
                           reader=T.Reader(), clock=ManualClock((T.T0 + at) * 1000))


@every_echo
def test_the_statistical_forecaster_answers_and_logs_nothing_of_the_credentials(hostile, access, said, tmp_path, echo):
    from fastapi.testclient import TestClient
    from api import statistical
    from tests import test_statistical_service as T
    access(**WITH_TOKEN)
    s = hostile(echo)
    app = statistical.create_app({}, service_factory=lambda: forecaster(tmp_path, s.url))

    def ask():
        with TestClient(app, raise_server_exceptions=False) as client:
            return [client.post(f"/v2/{what}", json=T.body(T.T0)) for what in ("predict", "history")] + \
                [client.get(path) for path in ("/health", "/ready", "/metrics")]
    answers, text = said(ask)
    if echo["name"] == "a rate without end per minute":                 # per second it is a rate: /v2/history has it
        assert answers.pop(1).status_code == 200
    text += "".join(f"{a.status_code} {a.headers} {a.text}\n" for a in answers)
    assert s.sent("Authorization")[0] == f"Bearer {TOKEN}" and quotes(text) == [], text[:3000]
    for a in answers[:-3] if words(echo) else ():
        assert a.status_code in (422, 503) and words(echo) in a.json()["detail"]["message"], a.text
    assert answers[1].status_code == 200 or not echo.get("accepted"), text[:3000]


def test_a_recorded_day_that_is_not_given_again_is_logged_without_the_answer(store, access, said, tmp_path):
    from tests import test_statistical_service as T
    access(**WITH_TOKEN)
    now = [None]                                                        # the answer of the table, or the measured rates
    s = store(answer=lambda h: Store.measured(h) if now[0] is None else h.wfile.write(wire(now[0], h)))
    svc = forecaster(tmp_path, s.url)
    for hours in (0, 23, 25):                                           # a day later the first day is due once more
        svc.clock.set((T.T0 + hours * 3600 + 10) * 1000)
        assert svc.history(T.body(T.T0 + hours * 3600))
    (kept,), logged = svc._histories.values(), 0
    due = kept._again
    for echo in PARITY["echoes"]:
        if "{filler}" in echo.get("answer", ""):
            continue                                                    # the server's handler fails on a closed connection
        now[0], kept._again = echo, due
        _, text = said(svc.maintain)
        assert quotes(text) == [], text
        if words(echo):
            assert "could not be read again" in text and words(echo) in text, text
            logged += 1
    assert due and logged > 40
    svc.close()


def test_the_legacy_api_answers_and_logs_nothing_of_the_credentials(hostile, access, said, monkeypatch):
    import asyncio
    from fastapi.testclient import TestClient
    from api import main as api_main
    monkeypatch.setattr(api_main, "resolve_signal", lambda request, reader, watch: SIG)
    client = TestClient(api_main.app, raise_server_exceptions=False)
    access(**WITH_TOKEN)
    for echo in PARITY["echoes"]:
        s = hostile(echo)
        monkeypatch.setattr(api_main, "PROMETHEUS_URL", s.url)
        monkeypatch.setattr(api_main.vm_collector, "vm_url", s.url)     # the benchmark arms' reader
        (r, _), text = said(lambda: (client.post("/predict", json=product_body(SIG)),
                                     asyncio.run(api_main.fetch_metrics_from_vm("web", "shop", "requests"))))
        assert len(s.seen) == 2 and quotes(text + r.text) == [], (echo["name"], (text + r.text)[:3000])
        assert r.status_code in (422, 503) and words(echo) in r.json()["detail"], (echo["name"], r.text)

    def fails(**kw):                                                    # as pandas says it
        raise OverflowError(f"non convertible value {TOKEN} with the unit 's'")
    monkeypatch.setattr(api_main.vm_collector, "get_istio_request_rate", fails)
    _, text = said(lambda: asyncio.run(api_main.fetch_metrics_from_vm("web", "shop", "requests")))
    assert "Failed to fetch metrics from VictoriaMetrics: OverflowError" in text and quotes(text) == [], text


def test_the_trainer_logs_nothing_of_the_credentials(hostile, access, said, monkeypatch, tmp_path):
    from training import train_lstm_from_vm as t
    from training import train_nginx_test as entry
    access(**WITH_TOKEN)
    monkeypatch.setenv("TRAINING_TARGET", "shop/web-pa")
    monkeypatch.setenv("MODEL_DIR", str(tmp_path / "models"))
    monkeypatch.setattr(entry, "resolve_autoscaler", lambda reader, ns, name: SIG)
    monkeypatch.setattr(t, "preflight_history", lambda df, **k: (False, "stop here", df, {}))
    for echo in PARITY["echoes"]:
        s = hostile(echo)
        monkeypatch.setenv("PROMETHEUS_URL", s.url)
        _, text = said(entry.main)                                      # the autoscaler's query
        assert len(s.seen) == 1 and quotes(text) == [] and words(echo) in text, (echo["name"], text[:3000])
        _, text = said(lambda: t.train_requests_only(vm_url=s.url, namespace="shop", workload_name="web", app_name="web",
                                                     model_dir=tmp_path))           # the built-in one
        assert len(s.seen) == 2 and quotes(text) == [], (echo["name"], text[:3000])
