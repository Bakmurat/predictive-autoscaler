"""The predictive quickstart's own logic, without a cluster (quickstart/predictive/): the demand, the phase checks and
the verdict of report.py --check."""
import copy
import importlib.util
import io
import math
import os
import re
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
import yaml

from forecasting.contracts import resolve_settings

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


def test_the_noise_never_changes_how_many_pods_the_demand_needs(monkeypatch):
    # The check wants the pods today's wave needs, the forecast knows yesterday's. With 130 requests a second (5.2 pods) a
    # quiet minute needed five and the next one six: the end-to-end run failed at some times of the day and passed at others.
    d = load("demand", monkeypatch)
    for pa in yaml.safe_load_all((HERE / "autoscalers.yaml").read_text()):
        capacity = float(pa["spec"]["metrics"]["requests"]["capacityPerReplica"])
        for level in (d.LOW_RPS, d.HIGH_RPS):
            assert len({math.ceil(level * (1 + n) / capacity) for n in (-d.NOISE, 0, d.NOISE)}) == 1, (pa["metadata"]["name"], level)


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


def test_a_pod_that_does_not_answer_loses_only_its_own_sample(monkeypatch):
    # The autoscalers' query counts the samples of each pod: one slow pod must not thin out the others'.
    t = load("traffic", monkeypatch)
    lines, slow = [], threading.Event()
    monkeypatch.setattr(t, "store", lines.extend)
    monkeypatch.setattr(t.socket, "getaddrinfo", lambda host, *a, **k: [(0, 0, 0, "", (f"10.0.0.{i}", 8000)) for i in (1, 2, 3)])

    def urlopen(url, timeout):
        if "10.0.0.2" in url:
            assert slow.wait(5), "the pods are read one after the other"
            raise OSError("timed out")
        if "10.0.0.3" in url:
            slow.set()                                                         # only reached while the second one hangs
        return io.BytesIO(b'demo_requests_total{namespace="demo",service="web"} 7\n')

    monkeypatch.setattr(t.urllib.request, "urlopen", urlopen)
    with ThreadPoolExecutor(4) as pool:
        t.APPS[:] = ["web"]
        t.count["web"] = dict(sent=1)
        t.scrape(pool)
    assert [re.search(r'pod="([^"]+)"', x)[1] for x in lines if x.startswith("demo_requests_total")] == ["10.0.0.1", "10.0.0.3"]
    assert any(x.startswith('demo_ready_pods{service="web"} 3 ') for x in lines)


def test_the_samples_keep_their_rhythm_however_long_a_round_takes(monkeypatch):
    t = load("traffic", monkeypatch)
    clock, rounds = [1_800_000_001.0], []

    async def sleep(seconds):
        clock[0] += seconds

    async def to_thread(f, *args):
        rounds.append(clock[0])
        if len(rounds) == 4:
            raise KeyboardInterrupt                                            # the end of this test
        clock[0] += 3.2                                                        # a slow round

    monkeypatch.setattr(t.time, "time", lambda: clock[0])
    monkeypatch.setattr(t.asyncio, "sleep", sleep)
    monkeypatch.setattr(t.asyncio, "to_thread", to_thread)
    with pytest.raises(KeyboardInterrupt):
        t.measure().send(None)
    assert [round(b - a, 6) for a, b in zip(rounds, rounds[1:])] == [t.STEP] * 3 and rounds[0] % t.STEP == 0


@pytest.mark.parametrize("synthetic,trainer", [("0", False), ("1", True)])
def test_a_failed_run_shows_every_autoscaler_and_the_logs_of_the_services_it_has(tmp_path, synthetic, trainer):
    # kind.sh's own diagnose(), with a kubectl whose every call fails: it must still get to the end.
    script = (HERE.parent / "kind.sh").read_text()
    body = re.search(r"^diagnose\(\) \{\n.*?^\}\n", script, re.M | re.S)[0]
    (tmp_path / "synthetic").write_text(synthetic + "\n")                      # only that run has the engine with a training
    p = subprocess.run(["bash", "-euo", "pipefail", "-c", 'log() { :; }; k() { echo "$*"; return 1; }\n' + body + "diagnose"],
                       env={**os.environ, "STATE": str(tmp_path), "NS": "pa"}, capture_output=True, text=True, timeout=30)
    assert p.returncode == 0, p.stderr
    calls = p.stdout.splitlines()
    assert "-n demo get pa -o yaml" in calls                                   # no name: the runs' autoscalers differ
    logs = [re.search(r"app\.kubernetes\.io/component=(\w+)", c)[1] for c in calls if " logs " in c]
    assert logs == ["operator", "forecaster"] + ["trainer"] * trainer


def wave(**change):
    good = dict(sent=60000.0, failed=10.0, slow=20.0, ready_at_start=6.0, ready_by_ramp=6.0, needed=6.0, enough_after_s=-150, pod_minutes=70.0)
    return {**good, **change}


LATE = dict(failed=9000.0, slow=12000.0, ready_at_start=1.0, enough_after_s=95)


@pytest.mark.parametrize("forecast,reactive,problems", [
    ({}, LATE, 0),
    (LATE, {}, 3),
    (LATE, LATE, 3),
    (dict(enough_after_s=45), LATE, 1),
    (dict(enough_after_s=None, ready_by_ramp=5.0), LATE, 1),
    (dict(ready_at_start=1.0), LATE, 1),
    (dict(failed=9000.0, slow=12000.0), LATE, 1),
    (dict(sent=None), LATE, 1),
    ({}, dict(LATE, ready_at_start=None), 1),
])
def test_the_check_passes_only_when_the_forecast_acted_ahead_of_the_wave(monkeypatch, forecast, reactive, problems):
    r = load("report", monkeypatch)
    said = r.early({"web-forecast": wave(**forecast), "web-reactive": wave(**reactive)})
    assert len(said) == problems
    if forecast.get("ready_by_ramp"):
        assert said == ["the 6 pods it needed were not ready by the end of the ramp, only 5"]


@pytest.mark.parametrize("enough,text", [(-65, "ready 65 s before the wave began"), (0, "ready 0 s before the wave began"),
                                         (30, "ready 30 s after the wave began, within its ramp of 30 s")])
def test_the_verdict_says_what_passed_and_no_more(monkeypatch, enough, text):
    r = load("report", monkeypatch)
    said = r.acted({"web-forecast": wave(enough_after_s=enough, ready_at_start=5.0), "web-reactive": wave(**LATE)})
    assert text in said and "at its beginning 5 were ready, without the forecast 1;" in said


@pytest.mark.parametrize("since,now,text", [          # 1.8e9 is 08:00:00Z, a wave begins at 08:05:00Z and at 08:35:00Z
    (0, 100, "No complete wave yet. The next one starts at 08:05:00Z (in 3 min)"),
    (0, 300, "The first wave began at 08:05:00Z and ends at 08:13:00Z."),
    (0, 300 + 480 + 59, "The first wave began at 08:05:00Z and ends at 08:13:00Z."),
    (400, 500, "No complete wave yet. The next one starts at 08:35:00Z (in 26 min)"),      # Active since the middle of one
])
def test_a_running_wave_is_not_announced_as_the_next_one(monkeypatch, since, now, text):
    r = load("report", monkeypatch)
    assert r.waiting(1_800_000_000 + since, 1_800_000_000 + now).startswith(text)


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


def test_the_autoscalers_name_only_what_is_particular_to_this_demo():
    for pa in yaml.safe_load_all((HERE / "autoscalers.yaml").read_text()):
        assert pa["spec"]["prediction"] == {"minLeadSeconds": 240, "predictiveExtra": {"maxReplicas": 6, "maxPercent": 600}}
        s = resolve_settings(pa)                                               # the rest is what a newcomer gets
        assert (s.engine, s.families, s.sample_interval_seconds, s.update_interval_seconds, s.horizon_seconds) == (
            "statistical", ("seasonalNaive",), 60, 60, 3600)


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
