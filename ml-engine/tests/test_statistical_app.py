"""C2.6: the statistical service's app: benchmark switches refused, the open and protected paths under TokenReview (the
legacy service's middleware, unchanged), no legacy routes, the allowlisted entrypoint and TLS rotation."""

import os
import sys
import threading
import time

import pytest
import yaml
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from api import serve, statistical  # noqa: E402
from forecasting.metrics import ForecastMetrics, ServiceMetrics  # noqa: E402
from forecasting.service import ServiceError  # noqa: E402

OPERATOR = "system:serviceaccount:pa-system:pa-operator"
CHART = os.path.join(os.path.dirname(__file__), "..", "..", "charts", "predictive-autoscaler", "Chart.yaml")


class FakeService:
    def __init__(self, answer=None, error=None, ready=True):
        self.answer, self.error, self.calls, self.closed = answer or {"ok": True}, error, [], False
        self.metrics, self._ready = ForecastMetrics(), ready
        self.service_metrics = ServiceMetrics(self.metrics)

    def ready(self):
        return self._ready

    def predict(self, body):
        self.calls.append(body)
        if self.error:
            raise self.error
        return self.answer

    def history(self, body):
        return {"history": self.predict(body)}

    def loading(self, body):
        return None

    def health(self):
        return {"status": "healthy", "state": "healthy"}

    def close(self):
        self.closed = True

    def maintain(self):
        pass


def client(env=None, svc=None):
    svc = svc or FakeService()
    return TestClient(statistical.create_app(env or {}, service_factory=lambda: svc)), svc


def test_the_service_names_the_release_that_it_is_part_of():
    with open(CHART) as f:
        chart = yaml.safe_load(f)
    with client()[0] as c:
        assert c.get("/health").json()["version"] == chart["appVersion"] == chart["version"]


@pytest.mark.parametrize("switch", statistical.BENCHMARK_SWITCHES)
def test_every_benchmark_switch_is_refused(switch):
    for value in ("1", "0", ""):                       # present at all, whatever its value
        with pytest.raises(statistical.Refused):
            statistical.create_app({switch: value}, service_factory=FakeService)


def test_the_service_needs_a_prometheus_url(tmp_path):
    with pytest.raises(statistical.Refused):
        statistical.default_service({"FORECAST_STATE_DIR": str(tmp_path)})


def test_the_registration_limit_and_idle_period_come_from_the_environment(tmp_path, monkeypatch):
    monkeypatch.delenv("KUBERNETES_SERVICE_HOST", raising=False)
    env = {"PROMETHEUS_URL": "http://prom", "FORECAST_STATE_DIR": str(tmp_path), "FORECAST_FIT_MODE": "off"}
    svc = statistical.default_service(env)
    assert (svc.config.max_autoscalers, svc.config.slot_idle_seconds) == (8, 86400)       # the documented defaults
    svc.close()
    svc = statistical.default_service({**env, "FORECAST_MAX_AUTOSCALERS": "20",
                                       "FORECAST_AUTOSCALER_IDLE_SECONDS": "0"})
    assert (svc.config.max_autoscalers, svc.config.slot_idle_seconds) == (20, 0)
    assert svc.metrics.max_autoscalers == 20
    svc.close()
    for bad in ({"FORECAST_MAX_AUTOSCALERS": "0"}, {"FORECAST_MAX_AUTOSCALERS": "eight"},
                {"FORECAST_AUTOSCALER_IDLE_SECONDS": "-1"}, {"FORECAST_AUTOSCALER_IDLE_SECONDS": "1d"},
                {"FORECAST_STATE_QUOTA_BYTES": "1536Mi"}, {"FORECAST_STATE_QUOTA_BYTES": "0"},
                {"FORECAST_STATE_QUOTA_BYTES": str((1 << 40) + 1)}):
        with pytest.raises(statistical.Refused):
            statistical.default_service({**env, **bad})


@pytest.mark.parametrize("value", ["0", "-1", "four", "65", ""])
def test_the_admission_limit_is_bounded_and_a_bad_value_is_a_configuration_error(value):
    with pytest.raises(statistical.Refused, match="FORECAST_ADMISSION"):
        statistical.create_app({"FORECAST_ADMISSION": value}, service_factory=FakeService)


def test_predict_health_ready_and_metrics(tmp_path):
    c, svc = client()
    with c:
        assert c.get("/health").json()["state"] == "healthy"
        assert c.get("/ready").status_code == 200
        r = c.post("/v2/predict", json={"x": 1})
        assert r.status_code == 200 and r.json() == {"ok": True} and svc.calls == [{"x": 1}]
        m = c.get("/metrics")
        assert m.status_code == 200 and "process_" in m.text
        assert "predictive_autoscaler_forecaster_autoscaler_slot_limit 8.0" in m.text
        assert c.post("/v2/predict", content=b"not json").status_code == 422
        assert c.post("/v2/predict", content=b"x" * (statistical.MAX_BODY + 1)).status_code == 413
        r = c.post("/v2/history", json={"x": 2})
        assert r.status_code == 200 and r.json() == {"history": {"ok": True}} and svc.calls == [{"x": 1}, {"x": 2}]
        assert c.post("/v2/history", content=b"not json").status_code == 422 and c.get("/v2/history").status_code == 405
    assert svc.closed


@pytest.mark.parametrize("path", ["/v2/predict", "/v2/history"])
@pytest.mark.parametrize("status,reason", [(422, "IdentityMismatch"), (503, "StateUnavailable"),
                                           (503, "LeadInsufficient"), (503, "AutoscalerLimitReached")])
def test_service_errors_keep_their_status(status, reason, path):
    c, _ = client(svc=FakeService(error=ServiceError(status, reason, "why")))
    with c:
        r = c.post(path, json={})
    assert r.status_code == status and r.json()["detail"]["error"] == reason


class SlowService(FakeService):
    """predict() of {"slow": ...} lasts until `go` is set; loading() is what the service says about a first read meanwhile."""

    def __init__(self, loading=None):
        super().__init__()
        self.go, self.begun, self._loading = threading.Event(), threading.Event(), loading

    def predict(self, body):
        if "slow" in body:
            self.begun.set()
            assert self.go.wait(20)
        return super().predict(body)

    def loading(self, body):
        return self._loading


@pytest.mark.parametrize("loading", [None, ServiceError(503, "DataUnavailable", "history unavailable: it is being loaded")])
def test_with_every_place_taken_a_request_hears_what_it_would_wait_for(loading):
    """It is never queued: the operator's request has five seconds, and asks again in a minute."""
    svc = SlowService(loading)
    c, _ = client({"FORECAST_ADMISSION": "1"}, svc)
    with c:
        first = threading.Thread(target=lambda: c.post("/v2/predict", json={"slow": 1}))
        first.start()
        assert svc.begun.wait(20)
        r = c.post("/v2/predict", json={"x": 2})
        want = {"error": "StateUnavailable", "message": "the service is at capacity"} if loading is None else {
            "error": loading.reason, "message": loading.message}
        assert r.status_code == 503 and r.json()["detail"] == want and svc.calls == []
        svc.go.set()
        first.join()
        assert c.post("/v2/predict", json={"x": 3}).status_code == 200 and svc.calls == [{"slow": 1}, {"x": 3}]


def test_a_slow_request_is_waited_for():
    c, svc = client(svc=SlowService(ServiceError(503, "DataUnavailable", "no matter")))
    with c:
        threading.Timer(0.7, svc.go.set).start()
        r = c.post("/v2/predict", json={"slow": 1})
        assert r.status_code == 200 and r.json() == {"ok": True}


@pytest.mark.parametrize("path,method", [("/predict", "post"), ("/train", "post"), ("/models", "get"),
                                         ("/docs", "get"), ("/openapi.json", "get"), ("/ensemble", "post")])
def test_no_legacy_or_benchmark_routes(path, method):
    c, _ = client()
    with c:
        assert getattr(c, method)(path).status_code == 404


def test_tokenreview_protects_everything_but_the_open_paths(tmp_path):
    env = {"FORECASTER_AUTH": "tokenreview", "FORECASTER_AUTH_SUBJECTS": OPERATOR,
           "FORECASTER_AUTH_ALLOW_PLAINTEXT": "true"}
    c, svc = client(env)
    with c:
        assert c.get("/health").status_code == 200 and c.get("/ready").status_code == 200
        assert c.get("/metrics").status_code == 200
        for path in ("/v2/predict", "/v2/predict/", "//v2/predict", "/v2/history", "/v2/history/", "/docs"):
            r = c.post(path, json={})
            assert r.status_code == 401, path
        r = c.post("/v2/predict", json={}, headers={"Authorization": "Bearer x"})
        assert r.status_code == 401                    # not the form of a token: refused without any review
        well_formed = "eyJhbGciOiJSUzI1NiJ9.e30.c2ln"   # {"alg":"RS256"} . {} . "sig": the form only
        r = c.post("/v2/predict", json={}, headers={"Authorization": f"Bearer {well_formed}"})
        assert r.status_code == 503                    # TokenReview unreachable outside a cluster: never open
    assert svc.calls == []


def test_tokenreview_without_tls_does_not_start():
    from api.auth import AuthMisconfigured
    with pytest.raises(AuthMisconfigured):
        statistical.create_app({"FORECASTER_AUTH": "tokenreview", "FORECASTER_AUTH_SUBJECTS": OPERATOR},
                               service_factory=FakeService)


# --- the entrypoint ------------------------------------------------------------------------------------------------

def test_the_entrypoint_serves_only_allowlisted_apps():
    assert serve.app_ref([]) == "api.main:app"                   # the legacy default is unchanged
    assert serve.app_ref(["legacy"]) == "api.main:app"
    assert serve.app_ref(["statistical"]) == "api.statistical:app"
    for bad in (["api.main:app"], ["os:system"], ["statistical", "x"]):
        with pytest.raises(SystemExit):
            serve.app_ref(bad)


def test_the_entrypoint_keeps_tls_and_rotation_for_the_statistical_app(tmp_path, monkeypatch):
    cert, key = tmp_path / "tls.crt", tmp_path / "tls.key"
    cert.write_text("c")
    key.write_text("k")
    seen = {}

    class Server:
        should_exit = False

        def __init__(self, config):
            seen["app"], seen["ssl"] = config.app, (config.ssl_certfile, config.ssl_keyfile)

        def run(self):
            seen["ran"] = True

    started = []
    monkeypatch.setattr(serve.uvicorn, "Server", Server)
    monkeypatch.setattr(serve.threading, "Thread", lambda target, args, daemon: type(
        "T", (), {"start": lambda self: started.append(args[1])})())
    monkeypatch.setenv("FORECASTER_TLS_CERT", str(cert))
    monkeypatch.setenv("FORECASTER_TLS_KEY", str(key))
    serve.main(["statistical"])
    assert seen == {"app": "api.statistical:app", "ssl": (str(cert), str(key)), "ran": True}
    assert started == [[str(cert), str(key)]]                     # the rotation watcher watches both files


def test_readiness_follows_the_journal_and_liveness_stays_up():
    c, _ = client(svc=FakeService(ready=False))
    with c:
        assert c.get("/ready").status_code == 503 and c.get("/health").status_code == 200
    c, _ = client(svc=FakeService(ready=True))
    with c:
        assert c.get("/ready").status_code == 200


def test_a_history_takes_a_forecasts_admission_slot():
    class Slow(FakeService):
        entered, go = threading.Event(), threading.Event()

        def history(self, body):
            self.entered.set()
            assert self.go.wait(15)
            return {}

    c, svc = client({"FORECAST_ADMISSION": "1"}, Slow())
    answers = []
    with c:
        t = threading.Thread(target=lambda: answers.append(c.post("/v2/history", json={}).status_code))
        t.start()
        assert svc.entered.wait(5)
        r = c.post("/v2/predict", json={})
        assert r.status_code == 503 and r.json()["detail"]["error"] == "StateUnavailable" and svc.calls == []
        svc.go.set()
        t.join(15)
        assert answers == [200] and c.post("/v2/predict", json={}).status_code == 200      # the slot is free again
