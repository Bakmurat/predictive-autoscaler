"""Offline regressions of the image-roll smoke (smoke/roll-kind.sh, smoke/roll_kind.py): the ways its driver could
misreport. No cluster, no docker: the driver's cluster access is replaced, the shell script runs against stub tools."""

import argparse
import copy
import json
import os
import signal
import stat
import subprocess
import sys
import textwrap
import time

import pytest

SMOKE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "smoke")
sys.path.insert(0, SMOKE)
import roll_kind as RK  # noqa: E402

OLD = "registry.example/c28-fixture@sha256:" + "a" * 64
NEW = "registry.example/c28-fixture@sha256:" + "b" * 64


def smoke(tmp_path, stages=("bedcheck",), uid="original-cluster"):
    images = tmp_path / "images.json"
    images.write_text(json.dumps({"schema": "c28-images/v1", "verified": True, "images": {
        r: {"ref": OLD} for r in ("fixture", "operator", "statistical", "generator")}}))
    a = argparse.Namespace(work=str(tmp_path / "work"), kubeconfig=str(tmp_path / "kubeconfig"), context="kind-x",
                           images=str(images), new_fixture=NEW, query_api="http://127.0.0.1:1/prometheus", replicas=4,
                           kill_after=2, complete_budget=1, interrupt_budget=5, stages=list(stages))
    s = RK.Smoke(a)
    s.live_uid = uid
    s.run = lambda args, check=True, **kw: argparse.Namespace(returncode=0, stdout="https://127.0.0.1:6443", stderr="")
    s.kj = lambda *args: {"metadata": {"uid": s.live_uid}}
    return s


# --- 1. the cluster identity ------------------------------------------------------------------------------------------

def test_only_the_install_stage_may_record_a_cluster_and_every_later_invocation_requires_it(tmp_path):
    with pytest.raises(RK.Failed, match="records no cluster identity"):
        smoke(tmp_path, ("churn",)).guard()                     # a fresh directory, not installing: nothing adopted
    first = smoke(tmp_path, ("install",))
    first.guard()
    assert open(os.path.join(first.work, "cluster-uid")).read().strip() == "original-cluster"
    first.guard()                                               # the same cluster again: fine
    later = smoke(tmp_path, ("churn",))
    later.guard()
    other = smoke(tmp_path, ("churn",), uid="different-cluster")   # a separate invocation that reaches another cluster
    with pytest.raises(RK.Failed, match=r"different-cluster.*original-cluster"):
        other.guard()
    again = smoke(tmp_path, ("install",), uid="different-cluster")  # not even a second install adopts it
    with pytest.raises(RK.Failed, match="is not the one this work directory recorded"):
        again.guard()


def test_the_records_cluster_counts_when_the_identity_file_is_missing(tmp_path):
    s = smoke(tmp_path, ("churn",), uid="different-cluster")
    with open(os.path.join(s.work, "demo.json"), "w") as fh:
        json.dump({"cluster_uid": "original-cluster"}, fh)
    with pytest.raises(RK.Failed, match="original-cluster"):
        s.guard()
    with open(os.path.join(s.work, "cluster-uid"), "w") as fh:
        fh.write("third-cluster\n")
    with pytest.raises(RK.Failed, match="more than one cluster"):
        s.guard()


def test_a_guard_refuses_what_is_not_a_local_kind_cluster(tmp_path):
    s = smoke(tmp_path, ("install",))
    s.run = lambda args, check=True, **kw: argparse.Namespace(returncode=0, stdout="https://10.0.0.5:6443", stderr="")
    with pytest.raises(RK.Failed, match="not a local kind API server"):
        s.guard()


# --- 2. the interruption ----------------------------------------------------------------------------------------------

def _alive(pgid):
    try:
        os.killpg(pgid, 0)
        return True
    except ProcessLookupError:
        return False


def _sleeper(s, pids):
    def executor(saved):                    # a harmless executor with a child of its own, as the helper has
        return [sys.executable, "-c", "import subprocess, sys, time; subprocess.Popen([sys.executable, '-c', "
                "'import time; time.sleep(600)']); time.sleep(600)"]
    s.executor = executor
    real = subprocess.Popen

    def popen(*a, **kw):
        p = real(*a, **kw)
        pids.append(p.pid)
        return p
    return popen


@pytest.mark.parametrize("fault", ["journal-error", "never-reached", "executor-exits"])
def test_whatever_goes_wrong_while_waiting_the_executors_group_does_not_survive(tmp_path, monkeypatch, fault):
    s, pids = smoke(tmp_path), []
    s.demo = os.path.join(s.work, "demo.json")
    monkeypatch.setattr(RK.subprocess, "Popen", _sleeper(s, pids))
    if fault == "journal-error":
        s.journal = lambda: (_ for _ in ()).throw(ValueError("a corrupt receipt"))
        expected = ValueError
    elif fault == "never-reached":
        s.a.interrupt_budget = 1
        expected = RK.Failed
    else:
        s.executor = lambda saved: [sys.executable, "-c", "raise SystemExit(3)"]
        expected = RK.Failed
    def too_long(signum, frame):            # an unbounded wait must fail this test, not hang the whole run
        raise AssertionError("roll_killed did not return within 30 s")
    signal.signal(signal.SIGALRM, too_long)
    signal.alarm(30)
    try:
        with pytest.raises(expected):
            s.roll_killed({"plan": "p", "plan_digest": "d"}, after=1)
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, signal.SIG_DFL)
        for pid in pids:                    # whatever the driver left: never leave a sleeper behind a failed test
            try:
                os.killpg(pid, signal.SIGKILL)
            except ProcessLookupError:
                continue
            raise AssertionError("the executor's process group survived")
    assert pids


def test_the_journal_reader_waits_for_an_unfinished_line_and_refuses_a_corrupt_one(tmp_path):
    s = smoke(tmp_path)
    os.makedirs(os.path.dirname(s.journal_path()))
    done = json.dumps({"event": "member-rolled", "data": {}})
    with open(s.journal_path(), "w") as fh:
        fh.write(done + "\n" + done[:20])                       # the second receipt is being written
    assert [e["event"] for e in s.journal()] == ["member-rolled"]
    with open(s.journal_path(), "w") as fh:
        fh.write(done + "\n" + done + "\n")
    assert len(s.journal()) == 2
    with open(s.journal_path(), "w") as fh:
        fh.write(done + "\n" + "{not a receipt\n" + done + "\n")   # a COMPLETE line that is not JSON is corruption
    with pytest.raises(ValueError):
        s.journal()


def test_a_reached_interruption_point_ends_with_an_empty_group_and_a_record(tmp_path, monkeypatch):
    s, pids = smoke(tmp_path), []
    s.demo = os.path.join(s.work, "demo.json")
    monkeypatch.setattr(RK.subprocess, "Popen", _sleeper(s, pids))
    s.journal = lambda: [{"event": "member-rolled"}, {"event": "member-rolled"}]
    s.roll_killed({"plan": "p", "plan_digest": "d"}, after=2)
    rec = json.load(open(os.path.join(s.work, "roll-killed.json")))
    assert rec["process_group"] == pids[0] and rec["exit"] == -signal.SIGKILL and not _alive(pids[0])


# --- 4. the reverse check accepts exactly the cold-counter refusals ---------------------------------------------------

def _reversecheck(tmp_path, monkeypatch, problems):
    # the poll's clock and its sleep are replaced for THIS test only (monkeypatch restores the time module)
    monkeypatch.setattr(RK.time, "time", iter(range(0, 100000, 500)).__next__)   # the poll's deadline passes at once
    monkeypatch.setattr(RK.time, "sleep", lambda seconds: None)
    s = smoke(tmp_path, ("reversecheck",))
    with open(os.path.join(s.work, "cluster-before.json"), "w") as fh:
        json.dump(_cluster(OLD), fh)
    s.guard = lambda: None
    s.snapshot = lambda name: _cluster(OLD, ingress_uid="ingress-new")
    s.telemetry = lambda name: (4 if problems else 0, list(problems), {})
    s.helper = lambda *a, **k: (0, {"fence": None, "members": []}, "")
    return s


@pytest.mark.parametrize("problems", [
    ["telemetry steal_raw/w: no series"],                                   # unrelated missing telemetry alone
    sorted(RK.COLD_GAP)[:3],                                                # only part of the cold gap
    sorted(RK.COLD_GAP) + ["telemetry queue/c28-demo-pa-n: no series"],     # the gap plus something else
    [],                                                                     # no refusal at all
])
def test_after_a_reverse_only_exactly_the_four_cold_counter_refusals_count(tmp_path, monkeypatch, problems):
    s = _reversecheck(tmp_path, monkeypatch, problems)
    with pytest.raises(RK.Failed, match="should refuse for exactly that reason"):
        s.reversecheck()


def test_the_four_cold_counter_refusals_are_the_expected_limitation(tmp_path, monkeypatch):
    s = _reversecheck(tmp_path, monkeypatch, sorted(RK.COLD_GAP))
    s.reversecheck()
    assert "limitation" in s.checks[-1]["check"]


def test_this_module_leaves_the_time_module_as_it_found_it():
    import time as real                     # a replaced sleep once leaked into every later test of the run
    assert real.sleep.__name__ == "sleep" and real.time.__name__ == "time"


# --- 5. the independent cluster check ---------------------------------------------------------------------------------

def _cluster(image, pods="old", ingress_uid=None):
    doc = {f"{ns}/{kind}": [] for ns in ("demo", "pa-eval-system")
           for kind in ("deployments", "replicasets", "pods", "endpointslices")}
    for ns, name in RK.MEMBERS:
        ctr = {"pa-eval-system": "proxy"}.get(ns, "ingress" if name == "c28-ingress" else "fixture")
        n = RK.argparse and (4 if name.startswith("c28-demo-pa-") else 1)
        dep, rs = f"dep-{name}", f"rs-{name}-{pods}"
        doc[f"{ns}/deployments"].append({"metadata": {"name": name, "uid": dep}, "spec": {"replicas": n, "template": {
            "spec": {"containers": [{"name": ctr, "image": image, "env": [{"name": "UPSTREAM", "value": "x"}]}]}}}})
        doc[f"{ns}/replicasets"].append({"metadata": {"uid": rs, "ownerReferences": [{"uid": dep}]}})
        uids = [ingress_uid if (ingress_uid and name == "c28-ingress") else f"{name}-{pods}-{i}" for i in range(n)]
        for u in uids:
            doc[f"{ns}/pods"].append({"metadata": {"name": f"{name}-{u[-9:]}", "uid": u, "ownerReferences": [{"uid": rs}]},
                                      "status": {"containerStatuses": [{"name": ctr, "imageID": image,
                                                                        "restartCount": 0}]}})
        doc[f"{ns}/endpointslices"].append({"metadata": {"labels": {"kubernetes.io/service-name": name}},
                                            "endpoints": [{"conditions": {"ready": True}, "targetRef": {"uid": u}}
                                                          for u in uids]})
    doc["pa-eval-system/pods"].append({"metadata": {"name": "pa-eval-operator-1", "uid": "op"},
                                       "status": {"containerStatuses": [{"name": "operator", "restartCount": 0}]}})
    return doc


def _member(doc, name, kind="deployments"):
    ns = next(ns for ns, n in RK.MEMBERS if n == name)
    return doc[f"{ns}/{kind}"], ns


def test_the_cluster_check_passes_when_only_the_image_changed_and_every_pod_is_new(tmp_path):
    RK.Smoke.compare_cluster(_cluster(OLD), _cluster(NEW, "new"), NEW, OLD)


def _env_reference(after):                  # an unrelated value that happened to hold the old reference changes too
    deps, _ns = _member(after, "c28-demo-pa-n")
    dep = next(d for d in deps if d["metadata"]["name"] == "c28-demo-pa-n")
    dep["spec"]["template"]["spec"]["containers"][0]["env"][0]["value"] = NEW


def _env_reference_before(before):
    deps, _ns = _member(before, "c28-demo-pa-n")
    dep = next(d for d in deps if d["metadata"]["name"] == "c28-demo-pa-n")
    dep["spec"]["template"]["spec"]["containers"][0]["env"][0]["value"] = OLD


def _no_statuses(after):
    pods, _ns = _member(after, "c28-ingress", "pods")
    for p in pods:
        if p["metadata"]["uid"].startswith("c28-ingress"):
            p["status"]["containerStatuses"] = []


def _other_container_status(after):
    pods, _ns = _member(after, "c28-ingress", "pods")
    for p in pods:
        if p["metadata"]["uid"].startswith("c28-ingress"):
            p["status"]["containerStatuses"][0]["name"] = "sidecar"


def _pod_of(after, name):
    pods, _ns = _member(after, name, "pods")
    return next(p for p in pods if p["metadata"]["uid"].startswith(name + "-"))


def _empty_image_id(after):
    _pod_of(after, "c28-demo-pa-r")["status"]["containerStatuses"][0]["imageID"] = ""


def _old_pod_kept(after):                   # one pod of the target is still a pod from before the roll
    pod = _pod_of(after, "c28-demo-pa-r")
    slices, _ns = _member(after, "c28-demo-pa-r", "endpointslices")
    for s in slices:
        for e in s["endpoints"]:
            if e["targetRef"]["uid"] == pod["metadata"]["uid"]:
                e["targetRef"]["uid"] = "c28-demo-pa-r-old-0"
    pod["metadata"]["uid"] = "c28-demo-pa-r-old-0"


def _endpoint_missing(after):
    slices, _ns = _member(after, "c28-forecast-route", "endpointslices")
    next(s for s in slices if s["metadata"]["labels"]["kubernetes.io/service-name"] == "c28-forecast-route")[
        "endpoints"] = []


def _replicas(after):
    deps, _ns = _member(after, "c28-demo-pa-n")
    next(d for d in deps if d["metadata"]["name"] == "c28-demo-pa-n")["spec"]["replicas"] = 3


@pytest.mark.parametrize("damage,both,text", [
    (_env_reference, _env_reference_before, "changed in more than that container's image"),
    (_replicas, None, "changed in more than that container's image"),
    (_no_statuses, None, "each with a status of container ingress"),
    (_other_container_status, None, "each with a status of container ingress"),
    (_empty_image_id, None, "each with a status of container fixture"),
    (_old_pod_kept, None, "c28-demo-pa-r: its pods are not exactly the new ones"),
    (_endpoint_missing, None, "ready endpoints are not exactly the new pods"),
])
def test_the_cluster_check_refuses_what_only_looks_like_a_roll(damage, both, text):
    before, after = _cluster(OLD), _cluster(NEW, "new")
    if both:
        both(before)
    damage(after)
    with pytest.raises(RK.Failed, match=text):
        RK.Smoke.compare_cluster(before, after, NEW, OLD)


def test_a_release_pod_that_restarted_or_changed_is_not_untouched():
    before, after = _cluster(OLD), _cluster(NEW, "new")
    after["pa-eval-system/pods"][-1]["status"]["containerStatuses"][0]["restartCount"] = 1
    with pytest.raises(RK.Failed, match="release's pods"):
        RK.Smoke.compare_cluster(before, after, NEW, OLD)


# --- 3. the shell script's result comes after its cleanup -------------------------------------------------------------

STUBS = {
    "kind": """#!/bin/sh
    case "$1 $2" in
      "get clusters") exit 0 ;;
      "create cluster") while [ $# -gt 0 ]; do [ "$1" = --kubeconfig ] && : > "$2"; shift; done; exit 0 ;;
      "delete cluster") exit "${STUB_DELETE_RC:-0}" ;;
    esac
    """,
    "kubectl": """#!/bin/sh
    case "$*" in
      *"config current-context"*) echo "kind-$STUB_CLUSTER" ;;
      *"config view"*) printf 'https://127.0.0.1:6443' ;;
      *"get pods -o json"*) echo '{"items": []}' ;;
      *port-forward*) exec sleep 600 ;;
    esac
    exit 0
    """,
    "docker": "#!/bin/sh\nexit 0\n",
    "helm": """#!/bin/sh
    case "$*" in *" pull "*|pull*) printf chart > "victoria-metrics-k8s-stack-$STUB_CHART_VERSION.tgz" ;; esac
    exit 0
    """,
    "python-stub": """#!/bin/sh
    case "$1" in *roll_kind.py) exit "${STUB_DRIVER_RC:-0}" ;; esac
    exec "$STUB_REAL_PYTHON" "$@"
    """,
}


@pytest.fixture
def stubbed(tmp_path):
    bin_ = tmp_path / "bin"
    bin_.mkdir()
    for name, body in STUBS.items():
        path = bin_ / name
        path.write_text(textwrap.dedent(body))
        path.chmod(path.stat().st_mode | stat.S_IXUSR)
    images = tmp_path / "images.json"
    images.write_text(json.dumps({"schema": "c28-images/v1", "verified": True, "images": {
        r: {"ref": OLD} for r in ("fixture", "operator", "statistical", "generator")}}))

    def run(out, **env):
        import hashlib
        full = {**os.environ, "PATH": f"{bin_}{os.pathsep}{os.environ['PATH']}", "PYTHON": str(bin_ / "python-stub"),
                "STUB_REAL_PYTHON": sys.executable, "CLUSTER": "pa-c28-roll-selftest",
                "STUB_CLUSTER": "pa-c28-roll-selftest", "STUB_CHART_VERSION": "0.0.0", "VM_CHART_VERSION": "0.0.0",
                "VM_CHART_SHA256": hashlib.sha256(b"chart").hexdigest(), "KUBECONFIG": "/dev/null", **env}
        return subprocess.run(["bash", os.path.join(SMOKE, "roll-kind.sh"), "--images", str(images), "--new-fixture",
                               NEW, "--out", str(tmp_path / out), "--scenario", "reverse"], env=full,
                              capture_output=True, text=True, timeout=120)
    return run, tmp_path


def test_the_result_is_published_only_after_a_successful_cleanup(stubbed):
    run, tmp = stubbed
    ok = run("ok")
    assert ok.returncode == 0, ok.stdout + ok.stderr
    assert "PASS: scenario reverse, 4 replicas per target" in ok.stdout.strip().splitlines()[-1]
    assert (tmp / "ok" / "cleanup.txt").read_text().startswith("deleted ")
    stuck = run("stuck", STUB_DELETE_RC="1")                    # every stage passed, the cluster could not be deleted
    assert stuck.returncode != 0 and "PASS" not in stuck.stdout and "could not delete" in stuck.stdout
    assert (tmp / "stuck" / "cleanup.txt").read_text().startswith("COULD NOT delete")
    kept = run("kept", KEEP="1", STUB_DELETE_RC="1")            # an explicit KEEP=1: a pass that says what was kept
    assert kept.returncode == 0 and "the cluster was KEPT (KEEP=1)" in kept.stdout.strip().splitlines()[-1]
    failed = run("failed", STUB_DRIVER_RC="1")                  # a failed driver is never a PASS, cleanup or not
    assert failed.returncode != 0 and "PASS" not in failed.stdout
    assert (tmp / "failed" / "cleanup.txt").read_text().startswith("deleted ")


# --- the routes stage: both routes forward real requests on the new image ---------------------------------------------

import contextlib  # noqa: E402
import http.server  # noqa: E402
import ssl  # noqa: E402
import threading  # noqa: E402

ROUTE_NAME = "c28-forecast-route.pa-eval-system.svc"
QUERY = 'sum(rate(c28_ingress_requests_total{target="c28-demo-pa-n"}[60s]))'
MARKER = "SYNTHETIC-UPSTREAM-MARKER"


def vector(at, value="0", **more):
    return {"status": "success", "data": {"resultType": "vector", "result": [{"metric": {}, "value": [at, value]}]},
            **more}


def at_of(path):
    return int(path.split("time=")[1].split("&")[0])


def echo(path):                                         # a store's answer: one series at the requested instant
    return 200, vector(at_of(path))
HEALTHY = {"/health": (200, {"status": "healthy", "version": "0.1.0-preview", "state": "ok"}),
           "/ready": (200, {"status": "ready"})}


@pytest.fixture(scope="module")
def certs(tmp_path_factory):
    """A private CA and three leaf certificates signed by it (openssl): `a` and `b` carry the route's name, `c` does
    not. Returns {name: (certificate file, key file)}."""
    d = tmp_path_factory.mktemp("certs")

    def ssl_(*args):
        subprocess.run(["openssl", *args], cwd=d, check=True, capture_output=True)
    ssl_("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", "ca.key", "-out", "ca.crt", "-days", "2",
         "-subj", "/CN=test-ca")
    for name, sans in (("a", f"DNS:{ROUTE_NAME},DNS:forecaster"), ("b", f"DNS:{ROUTE_NAME},DNS:forecaster"),
                       ("c", "DNS:forecaster.pa-eval-system.svc")):
        (d / f"{name}.ext").write_text(f"subjectAltName={sans}\n")
        ssl_("req", "-newkey", "rsa:2048", "-nodes", "-keyout", f"{name}.key", "-out", f"{name}.csr", "-subj",
             "/CN=forecaster")
        ssl_("x509", "-req", "-in", f"{name}.csr", "-CA", "ca.crt", "-CAkey", "ca.key", "-CAcreateserial", "-out",
             f"{name}.crt", "-days", "2", "-extfile", f"{name}.ext")
    return {n: (str(d / f"{n}.crt"), str(d / f"{n}.key")) for n in "abc"}


@contextlib.contextmanager
def serving(answers, cert=None):
    """A local HTTP(S) server answering `answers` {path without query: (status, JSON document or raw bytes)}; yields
    its port and the list of the paths it was asked for."""
    asked = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            asked.append(self.path)
            answer = answers.get(self.path.split("?")[0], (404, {"error": "not found"}))
            code, doc = answer(self.path) if callable(answer) else answer
            body = doc if isinstance(doc, bytes) else json.dumps(doc).encode()
            self.send_response(code)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass
    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    if cert is not None:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(*cert)
        httpd.socket = ctx.wrap_socket(httpd.socket, server_side=True)
    thread = threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
    thread.start()
    try:
        yield httpd.server_address[1], asked
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=5)


def route_pod(name, image=NEW, ready=True, image_id=None, terminating=False, started=True, port=8481):
    meta = {"name": name, "uid": "uid-" + name}
    if terminating:
        meta["deletionTimestamp"] = "2026-01-01T00:00:00Z"
    return {"metadata": meta, "spec": {"containers": [{"name": "proxy", "image": image, "ports": [
        {"name": "route", "containerPort": port}, {"name": "metrics", "containerPort": 9091}]}]},
            "status": {"conditions": [{"type": "Ready", "status": "True" if ready else "False",
                                       "lastTransitionTime": "2026-01-01T00:00:00Z"}],
                       "containerStatuses": [{"name": "proxy", "imageID": image if image_id is None else image_id}]
                       if started else []}}


@contextlib.contextmanager
def routed(tmp_path, certs, metrics_direct=None, metrics_routed=None, pod_cert="a", route_cert="a",
           forecaster=None, pods=None, fence=None, replicas=1, ready_replicas=None, services=None):
    """A driver whose cluster is local servers: the store (direct), the metrics route, the forecaster pod and the
    forecast route. Yields (driver, what each server was asked)."""
    pods = pods or {n: [route_pod(n + "-1")] for n in RK.ROUTES}
    forecaster = forecaster or HEALTHY
    direct = {"/prometheus/api/v1/query": metrics_direct or echo}
    via = {"/prometheus/api/v1/query": metrics_routed or echo}
    services = services or {}
    with serving(direct) as (dport, dasked), serving(via) as (mport, masked), \
            serving(forecaster, certs[pod_cert]) as (pport, _pa), serving(forecaster, certs[route_cert]) as (rport, rasked):
        s = smoke(tmp_path, stages=("routes",))
        os.makedirs(s.work, exist_ok=True)
        s.a.query_api = f"http://127.0.0.1:{dport}/prometheus"
        s.guard = lambda: None
        s.status = lambda: {"fence": fence}
        seen = []

        def kj(*args):
            seen.append(args)
            kind, name = args[3], args[4] if len(args) > 4 else None
            if kind == "deployment":
                return {"spec": {"replicas": replicas, "selector": {"matchLabels": {"app": name}}},
                        "status": {"readyReplicas": replicas if ready_replicas is None else ready_replicas}}
            if kind == "service":
                return {"spec": services.get(name) or {"selector": {"app": name}, "ports": [
                    {"name": "route", "port": 8481 if name == "c28-metrics-route" else 8443, "targetPort": "route"},
                    {"name": "metrics", "port": 9091, "targetPort": "metrics"}]}}
            if kind == RK.PA:
                return {"status": {"metricSource": {"query": QUERY}, "conditions": [
                    {"type": "TelemetryAvailable", "status": "True", "reason": "MetricsAvailable",
                     "lastTransitionTime": "2026-01-01T00:00:00Z", "message": MARKER},
                    {"type": "Ready", "status": "True"}]}}
            if kind == "pods" and "component=forecaster" in args[-1]:
                fc = route_pod("forecaster-1")
                fc["spec"]["containers"] = [{"name": "forecaster", "image": "x", "ports": [{"containerPort": 8443}]}]
                return {"items": [fc]}
            if kind == "pods":
                return {"items": [p for sel in args[-1].split(",") for p in pods.get(sel.split("=")[1], [])]}
            raise AssertionError(args)
        s.kj = kj
        targets = {"svc/c28-metrics-route": mport, "pod/forecaster-1": pport, "svc/c28-forecast-route": rport}
        forwards = []

        @contextlib.contextmanager
        def forwarded(target, port):
            forwards.append((target, port))
            yield targets[target]
        s.forwarded = forwarded
        yield s, {"direct": dasked, "metrics": masked, "forecast": rasked, "kj": seen, "forwards": forwards}


def test_routes_proves_identity_then_one_real_request_through_each_route(tmp_path, certs):
    with routed(tmp_path, certs) as (s, asked):
        s.routes()
        out = json.load(open(os.path.join(s.work, "routes.json")))
    assert asked["forwards"] == [("svc/c28-metrics-route", 8481), ("pod/forecaster-1", 8443),
                                 ("svc/c28-forecast-route", 8443)]
    assert len(asked["direct"]) == len(asked["metrics"]) == 1 and asked["direct"] == asked["metrics"]
    assert "query=sum%28rate%28c28_ingress_requests_total" in asked["metrics"][0] and "&time=" in asked["metrics"][0]
    assert time.time() - 300 < out["metrics"]["time"] <= time.time() - 119          # a settled, past instant
    assert out["metrics"]["query"] == QUERY and out["metrics"]["equals_direct"] is True
    assert out["services"]["c28-metrics-route"] == {"selector": {"app": "c28-metrics-route"}, "port": 8481,
                                                    "target_port": "route", "container": "proxy",
                                                    "container_port": 8481, "port_name": "route"}
    assert "pinned serving leaf" in out["forecast"]["trust"] and "NOT" in out["forecast"]["trust"]
    assert out["operator"]["conditions"] == {t: {"TelemetryAvailable": {
        "status": "True", "reason": "MetricsAvailable", "since": "2026-01-01T00:00:00Z"}} for t in RK.TARGETS}
    assert "supporting evidence only" in out["operator"]["limits"] and MARKER not in json.dumps(out)
    assert asked["forecast"] == ["/health", "/ready"]
    assert out["forecast"]["server_name"] == ROUTE_NAME and out["forecast"]["verified"] is True
    assert len(out["forecast"]["certificate_sha256"]) == 64 and out["forecast"]["tls"].startswith("TLSv1.")
    assert out["forecast"]["health"] == {"http": 200, "status": "healthy", "version": "0.1.0-preview"}
    assert out["forecast"]["ready"] == {"http": 200, "answer": "ready",
                                        "shows": "the forecaster's documented answer was forwarded"}
    assert {n: [p["name"] for p in out["pods"][n]] for n in RK.ROUTES} == {n: [n + "-1"] for n in RK.ROUTES}
    assert "NOT prediction capability" in out["shows"] and "ClusterIP" in out["shows"]
    assert "NetworkPolicy" in out["shows"]
    assert not any("secret" in " ".join(map(str, a)).lower() for a in asked["kj"])   # no Secret is asked for
    assert [c["check"][:28] for c in s.checks] == ["both routes are served only ", "the operator's telemetry que",
                                                   "a TLS connection through the"]
    assert MARKER not in json.dumps(s.checks)


@pytest.mark.parametrize("pod", [
    route_pod("x", image=OLD), route_pod("x", image=OLD, image_id=NEW), route_pod("x", ready=False),
    route_pod("x", terminating=True),
    route_pod("x", image_id=OLD), route_pod("x", image_id=""), route_pod("x", started=False), None, "two"])
def test_a_route_not_served_by_exactly_its_ready_pods_of_the_new_image_fails_before_any_request(tmp_path, certs, pod):
    listed = [] if pod is None else [route_pod("x"), route_pod("y")] if pod == "two" else [pod]
    for broken in RK.ROUTES:
        pods = {n: [route_pod(n + "-1")] for n in RK.ROUTES}
        pods[broken] = listed
        with routed(tmp_path, certs, pods=pods) as (s, asked):
            with pytest.raises(RK.Failed, match=f"{broken} is not served by exactly its 1 Ready"):
                s.routes()
            assert asked["forwards"] == [] and asked["direct"] == []


def test_a_route_whose_deployment_does_not_report_all_replicas_ready_fails(tmp_path, certs):
    with routed(tmp_path, certs, ready_replicas=0) as (s, asked):
        with pytest.raises(RK.Failed, match="is not served by exactly its 1 Ready"):
            s.routes()
        assert asked["forwards"] == []


def test_routes_refuses_an_open_transition_and_a_missing_new_image(tmp_path, certs):
    with routed(tmp_path, certs, fence={"transition": "t"}) as (s, asked):
        with pytest.raises(RK.Failed, match="routes runs after a COMPLETED roll: an image transition is still open"):
            s.routes()
        assert asked["kj"] == []
    with routed(tmp_path, certs) as (s, _asked):
        s.a.new_fixture = None
        with pytest.raises(RK.Failed, match="routes needs --new-fixture"):
            s.routes()


def both(answer):
    return dict(metrics_routed=answer, metrics_direct=answer)


def shaped(result):                                     # the same answer from both, with this result list
    return both(lambda path: (200, {"status": "success", "data": {"resultType": "vector", "result": result(at_of(path))}}))


@pytest.mark.parametrize("answers,text", [
    (dict(metrics_routed=lambda p: (200, vector(at_of(p), "7"))), "differs from the store's direct answer"),
    (dict(metrics_routed=(502, {"error": MARKER})), r"\(routed\) is not one well-formed series.*: HTTP 502"),
    (dict(metrics_routed=lambda p: (502, vector(at_of(p)))), r"\(routed\).*: HTTP 502"),   # the status counts
    (dict(metrics_routed=(200, b"<html>" + MARKER.encode())), r"\(routed\).*: the body is not a JSON object"),
    (dict(metrics_routed=lambda p: (200, vector(at_of(p), errorType=MARKER, status="error"))),
     r"\(routed\).*: its status is not success"),
    (both(lambda p: (200, {"status": "success", "data": {"resultType": "matrix", "result": [1]}})),
     r"\(direct\).*: it is not a vector"),
    (shaped(lambda at: []), r"\(direct\).*: 0 series, want exactly one"),
    (shaped(lambda at: [{"metric": {"a": "1"}, "value": [at, "0"]}, {"metric": {"a": "2"}, "value": [at, "0"]}]),
     r"\(direct\).*: 2 series, want exactly one"),
    (shaped(lambda at: [MARKER]), r"\(direct\).*: the series or its labels are malformed"),
    (shaped(lambda at: [{"value": [at, "0"]}]), r"\(direct\).*: the series or its labels are malformed"),
    (shaped(lambda at: [{"metric": {"a": 1}, "value": [at, "0"]}]), r"\(direct\).*: the series or its labels"),
    (shaped(lambda at: [{"metric": {}}]), r"\(direct\).*: the sample is not a pair"),
    (shaped(lambda at: [{"metric": {}, "value": [at, "0", "x"]}]), r"\(direct\).*: the sample is not a pair"),
    (shaped(lambda at: [{"metric": {}, "value": [at + 1, "0"]}]), r"\(direct\).*: the sample's time is not"),
    (shaped(lambda at: [{"metric": {}, "value": [True, "0"]}]), r"\(direct\).*: the sample's time is not"),
    (shaped(lambda at: [{"metric": {}, "value": [str(at), "0"]}]), r"\(direct\).*: the sample's time is not"),
    (shaped(lambda at: [{"metric": {}, "value": [at, 0]}]), r"\(direct\).*: the sample's value is not a number in"),
    (shaped(lambda at: [{"metric": {}, "value": [at, MARKER]}]), r"\(direct\).*: the sample's value is not a number"),
    (shaped(lambda at: [{"metric": {}, "value": [at, "NaN"]}]), r"\(direct\).*: the sample's value is not finite"),
    (shaped(lambda at: [{"metric": {}, "value": [at, "+Inf"]}]), r"\(direct\).*: the sample's value is not finite"),
])
def test_the_metrics_route_must_give_the_stores_own_answer_of_exactly_one_series(tmp_path, certs, answers, text):
    with routed(tmp_path, certs, **answers) as (s, asked):
        with pytest.raises(RK.Failed, match=text) as e:
            s.routes()
        assert MARKER not in str(e.value)                                    # an answer's own text is never repeated
        assert asked["forecast"] == [] and not os.path.exists(os.path.join(s.work, "routes.json"))
        assert MARKER not in json.dumps(s.checks)


def test_a_well_formed_answer_is_one_finite_sample_at_the_requested_instant():
    assert RK.instant_problem(200, vector(100, "0.25"), 100) is None
    assert RK.instant_problem(200, vector(100.0, "1e3"), 100) is None
    assert RK.instant_problem(200, {"status": "success", "data": {"resultType": "vector", "result": [
        {"metric": {"target": "x"}, "value": [100, "3"], "extra": 1}]}}, 100) is None
    assert RK.instant_problem(200, None, 100) == "the body is not a JSON object"
    assert RK.instant_problem(200, vector(float("nan")), 100) == "the sample's time is not the requested instant"
    assert RK.instant_problem(True, vector(100), 100) == "HTTP 1"
    assert RK.instant_problem(200, vector(True), 1) == "the sample's time is not the requested instant"   # True == 1


SVC = {"selector": {"app": "c28-metrics-route"}, "ports": [{"name": "route", "port": 8481, "targetPort": "route"},
                                                            {"name": "metrics", "port": 9091, "targetPort": "metrics"}]}


@pytest.mark.parametrize("spec,text", [
    ({**SVC, "selector": {"app": "other"}}, "does not select exactly the verified pods"),            # a foreign forwarder
    ({**SVC, "selector": {"app": "c28-metrics-route", "also": "other"}}, "does not select exactly the verified pods"),
    ({**SVC, "selector": {}}, "the Service has no selector"),
    ({k: v for k, v in SVC.items() if k != "selector"}, "the Service has no selector"),
    ({**SVC, "ports": [{"name": "metrics", "port": 9091, "targetPort": "metrics"}]}, "exactly one port named route"),
    ({**SVC, "ports": [{"port": 8481, "targetPort": "route"}]}, "exactly one port named route"),
    ({**SVC, "ports": SVC["ports"][:1] * 2}, "exactly one port named route"),
    ({**SVC, "ports": [{"name": "route", "port": 8481, "targetPort": "metrics"}]}, "does not land on the route port"),
    ({**SVC, "ports": [{"name": "route", "port": 8481, "targetPort": 9091}]}, "does not land on the route port"),
    ({**SVC, "ports": [{"name": "route", "port": 8481, "targetPort": 12345}]}, "does not land on the route port"),
    ({**SVC, "ports": [{"name": "route", "port": 8481, "targetPort": "absent"}]}, "does not land on the route port"),
    ({**SVC, "ports": [{"name": "route", "port": 9999}]}, "does not land on the route port"),   # defaults to the port
])
def test_the_service_must_select_exactly_the_verified_pods_and_land_on_their_route_port(tmp_path, certs, spec, text):
    pods = {n: [route_pod(n + "-1")] for n in RK.ROUTES}
    pods["other"] = [route_pod("a-healthy-pod-of-something-else")]
    with routed(tmp_path, certs, pods=pods, services={"c28-metrics-route": spec}) as (s, asked):
        with pytest.raises(RK.Failed, match=f"c28-metrics-route: .*{text}"):
            s.routes()
        assert asked["forwards"] == [] and asked["direct"] == []             # before any request


def test_a_route_port_in_another_container_than_the_forwarder_is_refused(tmp_path, certs):
    pods = {n: [route_pod(n + "-1")] for n in RK.ROUTES}
    pods["c28-forecast-route"][0]["spec"]["containers"][0]["name"] = "something-else"
    with routed(tmp_path, certs, pods=pods) as (s, asked):
        with pytest.raises(RK.Failed, match="c28-forecast-route: .*does not land on the route port of the proxy"):
            s.routes()
        assert asked["forwards"] == []


def test_a_numeric_target_port_that_is_the_route_port_is_accepted_and_an_ambiguous_name_is_not(tmp_path, certs):
    spec = {**SVC, "ports": [{"name": "route", "port": 80, "targetPort": 8481}]}
    with routed(tmp_path, certs, services={"c28-metrics-route": spec}) as (s, asked):
        s.routes()
        assert asked["forwards"][0] == ("svc/c28-metrics-route", 80)
        got = json.load(open(os.path.join(s.work, "routes.json")))["services"]["c28-metrics-route"]
        assert (got["port"], got["target_port"], got["container_port"]) == (80, 8481, 8481)
    pod = route_pod("x")
    assert RK.target_port(pod, "route") == {"container": "proxy", "container_port": 8481, "port_name": "route"}
    assert RK.target_port(pod, 9091) == {"container": "proxy", "container_port": 9091, "port_name": "metrics"}
    assert RK.target_port(pod, "absent") is None and RK.target_port(pod, 1) is None
    assert RK.target_port(pod, True) is None and RK.target_port(pod, None) is None
    pod["spec"]["containers"].append({"name": "sidecar", "image": NEW, "ports": [{"name": "route", "containerPort": 9}]})
    assert RK.target_port(pod, "route") is None                               # two declared ports answer to the name


@pytest.mark.parametrize("kw,text", [
    (dict(route_cert="b"), "was not verified"),                       # another certificate, even of the same CA
    (dict(pod_cert="c", route_cert="c"), "was not verified"),         # the forecaster's own, but not for the route
    (dict(forecaster={"/health": (200, {"status": "starting", "version": "v"}), "/ready": (200, {"status": "ready"})}),
     "/health through the forecast route is not the forecaster's answer"),
    (dict(forecaster={"/health": (200, b"ok"), "/ready": (200, {"status": "ready"})}),
     "/health through the forecast route is not the forecaster's answer"),
    (dict(forecaster={"/health": (200, {"status": "healthy"}), "/ready": (200, {"status": "ready"})}),
     "/health through the forecast route is not the forecaster's answer"),
    (dict(forecaster={**HEALTHY, "/ready": (500, {"detail": {"error": "Boom"}})}), "/ready through the forecast route"),
    (dict(forecaster={**HEALTHY, "/ready": (503, {"detail": {"error": "SomethingElse"}})}), "/ready through the"),
    (dict(forecaster={**HEALTHY, "/ready": (200, {"status": "ok"})}), "/ready through the forecast route"),
    (dict(forecaster={**HEALTHY, "/ready": (503, b"upstream gone")}), "/ready through the forecast route"),
])
def test_the_forecast_route_must_present_the_forecasters_certificate_for_its_name_and_its_answers(tmp_path, certs,
                                                                                                 kw, text):
    with routed(tmp_path, certs, **kw) as (s, _asked):
        with pytest.raises(RK.Failed, match=text):
            s.routes()
        assert not os.path.exists(os.path.join(s.work, "routes.json"))


@pytest.mark.parametrize("error", ["Starting", "StateUnavailable"])
def test_a_documented_not_ready_answer_still_shows_forwarding(tmp_path, certs, error):
    answers = {**HEALTHY, "/ready": (503, {"detail": {"error": error, "message": "m"}})}
    with routed(tmp_path, certs, forecaster=answers) as (s, _asked):
        s.routes()
        assert json.load(open(os.path.join(s.work, "routes.json")))["forecast"]["ready"] == {
            "http": 503, "answer": error,
            "shows": "the forecaster's documented answer was forwarded; a 503 is NOT readiness"}


def test_a_verified_get_trusts_exactly_the_given_certificate_and_the_given_name(certs):
    der = {n: ssl.PEM_cert_to_DER_cert(open(certs[n][0]).read()) for n in "abc"}
    with serving(HEALTHY, certs["a"]) as (port, asked):
        got = RK.verified_get(port, ROUTE_NAME, der["a"], "/health")        # a CA-signed leaf as its own anchor
        assert got["http"] == 200 and got["body"]["status"] == "healthy" and got["tls"].startswith("TLSv1.")
        assert RK.verified_get(port, "forecaster", der["a"], "/ready")["body"] == {"status": "ready"}
        for name, anchor in ((ROUTE_NAME, der["b"]), ("another.name", der["a"]), ("127.0.0.1", der["a"])):
            n = len(asked)
            with pytest.raises(RK.Failed, match="was not verified"):
                RK.verified_get(port, name, anchor, "/health")
            assert len(asked) == n                                           # and no request was sent over it
    with serving(HEALTHY) as (port, _asked):                                 # a peer that does not speak TLS
        with pytest.raises(RK.Failed, match="was not verified|no answer"):
            RK.verified_get(port, ROUTE_NAME, der["a"], "/health")
    with serving(HEALTHY, certs["a"]) as (port, _asked):
        pass
    with pytest.raises(RK.Failed, match="no answer to /health"):             # nothing listens any more
        RK.verified_get(port, ROUTE_NAME, der["a"], "/health")


def test_the_port_forward_is_ready_before_it_is_used_and_always_ended(tmp_path, monkeypatch):
    fake = tmp_path / "bin"
    fake.mkdir()
    (fake / "kubectl").write_text(textwrap.dedent(f"""\
        #!{sys.executable}
        import socket, sys, time
        open({str(tmp_path / 'argv')!r}, "w").write(" ".join(sys.argv[1:]))
        if "svc/absent" in sys.argv:
            sys.exit(1)
        s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(("127.0.0.1", int(sys.argv[-1].split(":")[0]))); s.listen(5)
        while True:
            c, _ = s.accept(); c.close()
        """))
    (fake / "kubectl").chmod(0o755)
    monkeypatch.setenv("PATH", f"{fake}{os.pathsep}{os.environ['PATH']}")
    s = smoke(tmp_path)
    started = []
    real = subprocess.Popen
    monkeypatch.setattr(RK.subprocess, "Popen", lambda *a, **kw: started.append(real(*a, **kw)) or started[-1])
    with s.forwarded("svc/c28-metrics-route", 8481) as port:
        import socket
        socket.create_connection(("127.0.0.1", port), timeout=5).close()
        assert started[0].poll() is None
    assert started[0].poll() is not None                                     # ended on leaving
    argv = (tmp_path / "argv").read_text()
    assert argv.endswith(f"-n pa-eval-system port-forward svc/c28-metrics-route {port}:8481")
    assert f"--kubeconfig {s.kcfg} --context kind-x" in argv
    with pytest.raises(RK.Failed, match="no port-forward to svc/absent within 30 s"):
        with s.forwarded("svc/absent", 1):
            raise AssertionError("not reached")
    assert all(p.poll() is not None for p in started)
    with pytest.raises(RuntimeError):                                        # ended on an error inside, too
        with s.forwarded("svc/c28-metrics-route", 8481):
            raise RuntimeError("inside")
    assert all(p.poll() is not None for p in started) and len(started) == 3


def test_the_driver_accepts_every_stage_the_script_runs_and_runs_them_in_order(tmp_path, monkeypatch):
    import re
    script = open(os.path.join(SMOKE, "roll-kind.sh")).read()
    defaults = re.findall(r"DEFAULT_STAGES=\(([a-z0-9 ]+)\)", script)
    assert len(defaults) == 2 and all(set(d.split()) <= set(RK.STAGES) for d in defaults)
    ran = []

    class Fake:
        def __init__(self, a):
            self.checks = []

        def log(self, text):
            pass

        def write(self, name, doc):
            pass

        def __getattr__(self, stage):
            if stage not in RK.STAGES:
                raise AttributeError(stage)
            return lambda: ran.append(stage)
    monkeypatch.setattr(RK, "Smoke", Fake)
    base = ["--work", str(tmp_path), "--kubeconfig", "k", "--context", "kind-x", "--images", "i"]
    for d in defaults:
        del ran[:]
        assert RK.main(base + d.split()) == 0 and ran == d.split()
    with pytest.raises(SystemExit) as e:                                     # an unknown stage is refused by the parser
        RK.main(base + ["no-such-stage"])
    assert e.value.code == 2
    cli = subprocess.run([sys.executable, os.path.join(SMOKE, "roll_kind.py"), *base, "routes"], capture_output=True,
                         text=True, env={**os.environ, "KUBECONFIG": "/dev/null"}, timeout=60)
    assert cli.returncode != 2 and "invalid choice" not in cli.stderr          # the real command line knows the stage


def test_the_forward_scenario_runs_the_routes_stage_right_after_the_completed_roll():
    script = open(os.path.join(SMOKE, "roll-kind.sh")).read()
    assert "forward) DEFAULT_STAGES=(install bedcheck forward routes admission churn);" in script
    assert "reverse) DEFAULT_STAGES=(install bedcheck reverse);" in script
    src = open(os.path.join(SMOKE, "roll_kind.py")).read()
    body = src.split("    def routes(self):")[1].split("\n    # --- reverse")[0]
    assert "secret" not in body.lower().replace("no credential", "") and "token" not in body.replace("no token", "")
    assert src.count("ssl.CERT_NONE") == 1 and "CERT_NONE" not in src.split("def verified_get")[1].split("\nclass ")[0]


def test_the_bed_is_an_installation_that_enforces_network_policies_so_the_routes_are_admitted(tmp_path):
    """The operator reaches both routes, and the forecast route the forecaster, only through the route policies a real
    installation renders when its params say that the release enforces NetworkPolicies. The bed's chart values do
    enforce them, so its params must say so; and the chart's metrics egress names the ROUTE's port, not the store's."""
    sys.path.insert(0, os.path.join(SMOKE, "..", "harness"))
    from c28 import render
    s = smoke(tmp_path)
    os.makedirs(s.work, exist_ok=True)
    s.cluster_uid = "cluster-uid"
    uids = {"kind-x"[5:] + "-worker": "11111111-2222-3333-4444-555555555555",
            "kind-x"[5:] + "-worker2": "66666666-7777-8888-9999-000000000000"}
    s.node = lambda name: {"name": name, "uid": uids[name], "allocatable": {"cpu": "8", "memory": "16Gi"}}
    s.images["generator"] = "grafana/k6@sha256:70af91f86cd8e142e0544a4edaf79835a80033f71974b92edd5ac36fd4442a7b"
    s.run = lambda args, check=True, **kw: argparse.Namespace(returncode=0, stdout="f" * 40 + "  x\n", stderr="")

    def kj(*args):
        if "endpoints" in args:
            return {"subsets": [{"addresses": [{"ip": "172.18.0.2"}], "ports": [{"port": 6443}]}]}
        return {"spec": {"clusterIP": "10.96.0.1"}}
    s.kj = kj
    s.params_and_records()
    params = json.load(open(os.path.join(s.work, "demo-params.json")))
    record = json.load(open(os.path.join(s.work, "demo.json")))
    assert params["release_network_policies"] is True
    policy = record["prepare"]["release"]["network_policy"]
    assert policy["enabled"] is True and policy["prometheus"]["ports"] == [render.METRICS_ROUTE_PORT] == [8481]
    assert RK.METRICS_ROUTE_PORT == render.METRICS_ROUTE_PORT
    assert policy["prometheus"]["podSelector"]["matchLabels"]["app.kubernetes.io/name"] == "c28-metrics-route"
    names = sorted(d["metadata"]["name"] for d in render._route_policies(params))
    assert names == ["c28-forecast-route-ingress", "c28-forecast-route-to-forecaster", "c28-metrics-route-ingress",
                     "c28-release-to-routes"]
    from c28 import demo
    policies = lambda p: sorted(d["metadata"]["name"] for d in demo.render_all(p)      # noqa: E731
                                if d["kind"] == "NetworkPolicy" and d["metadata"]["name"] in names)
    assert policies(params) == names                                         # what the demonstration renders
    assert policies({**params, "release_network_policies": False}) == []
