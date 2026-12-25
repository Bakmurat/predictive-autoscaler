"""The predictive quickstart's own logic, without a cluster (quickstart/predictive/): the demand, the phase checks and
the verdict of report.py --check."""
import copy
import importlib.util
import os
import sys
from pathlib import Path

import pytest
import yaml

HERE = Path(__file__).resolve().parents[2] / "quickstart" / "predictive"


def load(name, monkeypatch):
    monkeypatch.setenv("PHASE", "300")
    monkeypatch.syspath_prepend(str(HERE))
    for cached in ("demand", name):
        sys.modules.pop(cached, None)
    spec = importlib.util.spec_from_file_location(name, HERE / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def test_the_demand_repeats_every_day_and_only_the_noise_differs(monkeypatch):
    d = load("demand", monkeypatch)
    assert 86400 % d.PERIOD == 0
    for t in range(1_800_000_000, 1_800_000_000 + d.PERIOD, 7):
        assert d.shape(t, 300) == d.shape(t - 86400, 300)
        assert abs(d.rate(t, 300) / d.rate(t - 86400, 300) - 1) < 2.2 * d.NOISE
    start = d.wave_starts(1_800_000_000, 1_800_000_000 + 86400, 300)
    assert len(start) == 48 and all(d.shape(s, 300) == 0 and d.shape(s + d.RAMP, 300) == 1 for s in start)
    assert d.wave_starts(start[0] + 1, start[1] + d.HIGH - 1, 300) == []      # only waves that lie completely inside


def test_the_generated_history_is_the_integral_of_the_demand(monkeypatch):
    t = load("traffic", monkeypatch)
    lines = []
    monkeypatch.setattr(t, "store", lines.extend)
    monkeypatch.setattr(t, "DAYS", 1)
    now = 1_800_000_000
    t.backfill(now)
    own = [x.split() for x in lines if 'service="web-forecast"' in x]
    assert len(own) == 86400 // t.STEP and len(lines) == 2 * len(own)
    total = sum(sys.modules["demand"].rate(s, 300) * t.STEP for s in range(now - 86400, now, t.STEP))
    assert abs(int(own[-1][1]) - total) <= 1
    values = [int(x[1]) for x in own]
    assert values == sorted(values)                                            # a counter


def wave(**change):
    good = dict(sent=60000.0, failed=10.0, slow=20.0, ready_at_start=6.0, needed=6.0, enough_after_s=-150, pod_minutes=70.0)
    return {**good, **change}


LATE = dict(failed=9000.0, slow=12000.0, ready_at_start=1.0, enough_after_s=95)


@pytest.mark.parametrize("forecast,reactive,problems", [
    ({}, LATE, 0),
    (LATE, {}, 3),
    (LATE, LATE, 3),
    (dict(enough_after_s=45), LATE, 1),
    (dict(enough_after_s=None), LATE, 1),
    (dict(ready_at_start=1.0), LATE, 1),
    (dict(failed=9000.0, slow=12000.0), LATE, 1),
    (dict(sent=None), LATE, 1),
    ({}, dict(LATE, ready_at_start=None), 1),
])
def test_the_check_passes_only_when_the_forecast_acted_ahead_of_the_wave(monkeypatch, forecast, reactive, problems):
    r = load("report", monkeypatch)
    assert len(r.early({"web-forecast": wave(**forecast), "web-reactive": wave(**reactive)})) == problems


def cluster(phase):
    active = phase == "active"
    items = []
    for name in ("web-forecast", "web-reactive"):
        cond = [dict(type=t, status=s, observedGeneration=3) for t, s in (("Ready", "True"), ("TelemetryAvailable", "True"),
                ("ConflictDetected", "False"), ("ScalingActive", "True" if active else "False"))]
        status = dict(mode="Active" if active else "Recommend", calculatedReplicas=1, conditions=cond)
        if name == "web-forecast":
            status["centralForecast"] = dict(inUse=phase in ("released", "active"), reason="NetBenefit")
        items += [dict(kind="PredictiveAutoscaler", metadata=dict(name=name, generation=3), status=status),
                  dict(kind="Deployment", metadata=dict(name=name), spec=dict(replicas=1))]
    return dict(items=items)


def test_every_phase_check_accepts_its_state_and_refuses_the_others(monkeypatch):
    c = load("check", monkeypatch)
    for phase in ("recommend", "released", "active"):
        c.check(cluster(phase), phase)
    c.check(cluster("recommend"), "stopped")
    with pytest.raises(AssertionError, match="not in use"):
        c.check(cluster("recommend"), "released")
    with pytest.raises(AssertionError, match="mode"):
        c.check(cluster("released"), "active")
    old = cluster("active")
    old["items"][0]["metadata"]["generation"] = 4                              # the status is about an earlier spec
    with pytest.raises(AssertionError):
        c.check(old, "active")
    scaled = cluster("recommend")
    scaled["items"][1]["spec"]["replicas"] = 2
    with pytest.raises(AssertionError, match="Recommend changed"):
        c.check(scaled, "recommend")
    used = cluster("released")
    used["items"][2]["status"]["centralForecast"] = dict(inUse=True, reason="NetBenefit")
    with pytest.raises(AssertionError, match="web-reactive"):
        c.check(used, "released")


def test_the_two_autoscalers_differ_only_in_the_central_forecast():
    a, b = yaml.safe_load_all((HERE / "autoscalers.yaml").read_text())
    a, b = copy.deepcopy(a["spec"]), copy.deepcopy(b["spec"])
    assert a["behavior"].pop("centralForecast") == {"shortageCost": 120}
    assert a.pop("targetDeployment")["name"] == "web-forecast" and b.pop("targetDeployment")["name"] == "web-reactive"
    assert a == b


def test_the_two_applications_differ_only_in_their_names():
    docs = [d for d in yaml.safe_load_all((HERE / "workload.yaml").read_text()) if d]
    for kind in ("Deployment", "Service"):
        own = [yaml.safe_dump(d).replace("web-forecast", "X").replace("web-reactive", "X") for d in docs if d["kind"] == kind]
        assert len(own) in (2, 4) and len(set(own)) == len(own) // 2
