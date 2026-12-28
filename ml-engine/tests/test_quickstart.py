"""quickstart/kind.sh up, from start to end, with stand-ins for docker, kind, kubectl and helm: which images each way of
running it builds, what it installs and which autoscalers it creates. Nothing here reaches a cluster or a registry."""
import json
import os
import re
import stat
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from forecasting.contracts import resolve_settings
from tests.test_chart import by_kind, helm

QUICKSTART = Path(__file__).resolve().parents[2] / "quickstart"
STAND_IN = '''#!%s
"""Answers as docker, kind, kubectl or helm would while everything goes well, and writes down what it was asked."""
import json, os, re, sys, time
tool, args, state = os.path.basename(sys.argv[0]), sys.argv[1:], os.environ["PA_QUICKSTART_STATE"]
line, given = " ".join(args), sys.stdin.read() if "-f -" in " ".join(args) else ""
calls = os.path.join(os.environ["HOME"], "calls")
trained = os.path.exists(calls) and "first-training" in open(calls).read()
with open(calls, "a") as f:
    f.write(json.dumps([tool, args, given]) + "\\n")

def autoscaler(name, **status):
    now = time.strftime("%%Y-%%m-%%dT%%H:%%M:%%SZ", time.gmtime(time.time() + 2))
    conditions = dict(Ready="True", TelemetryAvailable="True", ConflictDetected="False", ScalingActive="False",
                      ForecastAvailable="True" if trained else "False")
    return dict(kind="PredictiveAutoscaler", metadata=dict(name=name, generation=1), status=dict(
        dict(observedGeneration=1, metricSource=dict(observedGeneration=1), mode="Recommend", calculatedReplicas=2, lastPrediction=now,
             conditions=[dict(type=t, status=s, observedGeneration=1) for t, s in conditions.items()]), **status))

def deployment(name):
    return dict(kind="Deployment", metadata=dict(name=name), spec=dict(replicas=1))

for asked, answer in (
        (r"config current-context", lambda: "kind-" + open(state + "/cluster").read().strip()),
        (r"namespace kube-system", lambda: "0" * 8 + "-0000-0000-0000-" + "0" * 12),
        (r"kubernetes .*(addresses)", lambda: "172.18.0.2"),
        (r"kubernetes .*(port)", lambda: "6443"),
        (r"logs deploy/traffic", lambda: "backfill done; live traffic starts"),
        (r"get cronjob", lambda: "train-web-pa"),
        (r"get pa/web-pa deploy/web -o json$", lambda: json.dumps(dict(items=[autoscaler("web-pa"), deployment("web")]))),
        (r"get pa,deploy -o json$", lambda: json.dumps(dict(items=[
            autoscaler("web-forecast", centralForecast=dict(inUse=True, reason="NetBenefit")), autoscaler("web-reactive"),
            deployment("web-forecast"), deployment("web-reactive")]))),
        (r"inspect --type container", lambda: "a" * 64)):
    if re.search(asked, line):
        print(answer())
        break
''' % sys.executable


def up(tmp_path, *flag):
    """What `quickstart/kind.sh up` did: the images it built, its values, the autoscalers, and what it printed."""
    tools, home = tmp_path / "bin", tmp_path / "home"
    tools.mkdir(), home.mkdir()
    for name in ("docker", "kind", "kubectl", "helm"):
        (tools / name).write_text(STAND_IN)
        (tools / name).chmod(stat.S_IRWXU)
    p = subprocess.run(["bash", str(QUICKSTART / "kind.sh"), "up", *flag], capture_output=True, text=True, timeout=120, stdin=subprocess.DEVNULL,
                       env={"PATH": f"{tools}:/usr/bin:/bin", "HOME": str(home), "PA_QUICKSTART_STATE": str(tmp_path / "state")})
    assert p.returncode == 0, p.stdout + p.stderr
    calls = [json.loads(line) for line in (home / "calls").read_text().splitlines()]
    builds = [" ".join(a) for tool, a, _ in calls if tool == "docker" and a[0] == "build"]
    applied = [given for tool, a, given in calls if tool == "kubectl" and given]
    applied += [Path(a[a.index("-f") + 1]).read_text() for tool, a, _ in calls if tool == "kubectl" and "-f" in a and a[-1] != "-"]
    objects = [d for text in applied for d in yaml.safe_load_all(text) if d]
    return builds, json.loads((tmp_path / "state" / "values.json").read_text()), objects, p.stdout


@pytest.mark.parametrize("flag", [[], ["--predictive"]], ids=["up", "predictive"])
def test_a_newcomer_gets_the_default_engine_without_naming_it(tmp_path, flag):
    """No engine in the values, none in an autoscaler, no TensorFlow image and no training."""
    builds, values, objects, said = up(tmp_path, *flag)
    assert len(builds) == 2 and [b for b in builds if "Dockerfile.statistical" in b] and not [b for b in builds if "ml-api" in b]
    assert "engine" not in values.get("forecaster", {}) and "training" not in values
    rendered = helm(values, tmp_path)
    images = {d["metadata"]["name"].rsplit("-", 1)[1]: d["spec"]["template"]["spec"]["containers"][0]["image"]
              for d in by_kind(rendered, "Deployment")}
    assert images == {"operator": "pa-quickstart/operator:dev", "forecaster": "pa-quickstart/forecaster:dev"}
    assert not by_kind(rendered, "CronJob")
    autoscalers = by_kind(objects, "PredictiveAutoscaler")
    assert len(autoscalers) == 1 + len(flag)
    for pa in autoscalers:
        assert "engine" not in pa["spec"].get("prediction", {})
        s = resolve_settings(pa)
        assert (s.engine, s.families, s.sample_interval_seconds, s.update_interval_seconds) == ("statistical", ("seasonalNaive",), 60, 60)
    assert {c["image"] for d in by_kind(objects, "Deployment") for c in d["spec"]["template"]["spec"]["containers"]} == {
        "victoriametrics/victoria-metrics:v1.153.0", "pa-quickstart/forecaster:dev"}


def test_the_synthetic_history_still_trains_the_older_engine(tmp_path):
    builds, values, objects, said = up(tmp_path, "--synthetic-history")
    assert len(builds) == 2 and [b for b in builds if "-t pa-quickstart/ml-api:dev" in b] and not [b for b in builds if "statistical" in b]
    assert values["forecaster"]["engine"] == "legacyLstm"
    rendered = helm(values, tmp_path)
    (cronjob,) = by_kind(rendered, "CronJob")
    assert {c["image"] for d in by_kind(rendered, "Deployment") for c in d["spec"]["template"]["spec"]["containers"]} == {
        "pa-quickstart/operator:dev", "pa-quickstart/ml-api:dev"}
    (pa,) = by_kind(objects, "PredictiveAutoscaler")
    assert pa["spec"]["prediction"]["engine"] == "legacyLstm"
    assert cronjob["metadata"]["annotations"]["autoscaling.devkuban.com/training-target"] == "demo/web-pa"
    assert "first training completes" in said and "fresh forecast is used" in said


def test_the_page_and_the_help_say_which_run_uses_which_engine():
    page, usage = (QUICKSTART / "README.md").read_text(), subprocess.run(
        ["bash", str(QUICKSTART / "kind.sh"), "help"], capture_output=True, text=True, timeout=10).stdout
    (row,) = re.findall(r"^\| `quickstart/kind\.sh up --synthetic-history` \|(.*)$", page, re.M)
    assert "legacyLstm" in row and re.search(r"--synthetic-history .*legacyLstm", usage)
    assert "statistical" not in row and not re.search(r"`quickstart/kind\.sh up(?: --predictive)?` \|.*legacyLstm", page)


# --- the scripts that run on a cluster of their own: which engine each of them is about ----------------------------------

ROOT = QUICKSTART.parent
FILLED = dict(OPERATOR_IMAGE="registry.example.com/operator:dev", FORECASTER_IMAGE="registry.example.com/any-forecaster:dev", api_ep="172.18.0.2",
              api_port="6443", QUERY="sum(rate(demo_requests_total[2m]))", ns="demo")


def written_by(script):
    """The values and the autoscalers a script writes: its own here-documents and programs, filled in by bash."""
    text = (ROOT / script).read_text()
    parts = re.findall(r"^ *(?:cat|k apply -f -)[^\n]*<<(EOF)\n(.*?)^EOF$|^python3 - [^\n]*<<'PY'\n(.*?)^PY$", text, re.M | re.S)
    for tag, heredoc, program in parts:
        if tag:
            out = subprocess.run(["bash", "-c", f"cat <<EOF\n{heredoc}EOF\n", "a", "active", "Active"], env={**FILLED, "PATH": "/usr/bin:/bin"},
                                 capture_output=True, text=True, timeout=10, check=True).stdout
        else:
            args = [FILLED[k] for k in ("OPERATOR_IMAGE", "FORECASTER_IMAGE", "api_ep", "api_port")] + ["1"]
            out = subprocess.run([sys.executable, "-", *args], input=program, capture_output=True, text=True, timeout=10).stdout
        yield from (d for d in yaml.safe_load_all(out) if isinstance(d, dict))


@pytest.mark.parametrize("script,engine", [("hack/smoke-kind.sh", "legacyLstm"), ("soak/up.sh", "legacyLstm"), ("hack/release-gate-kind.sh", None)])
def test_the_scripts_that_train_name_the_older_engine_and_the_others_none(tmp_path, script, engine):
    written = list(written_by(script))
    (values,) = [d for d in written if "networkPolicy" in d]
    assert values.get("forecaster", {}).get("engine") == engine
    rendered = helm(values, tmp_path)                                          # the chart takes them
    assert bool(by_kind(rendered, "CronJob")) == bool(engine)
    images = {c["image"] for d in by_kind(rendered, "Deployment") for c in d["spec"]["template"]["spec"]["containers"]}
    assert images == {FILLED["OPERATOR_IMAGE"], FILLED["FORECASTER_IMAGE"]}
    autoscalers = by_kind([d for d in written if "kind" in d], "PredictiveAutoscaler")
    assert bool(autoscalers) == bool(engine) and all(pa["spec"]["prediction"].get("engine") == engine for pa in autoscalers)


def test_the_workflow_gives_every_run_the_image_of_its_engine():
    jobs = yaml.safe_load((ROOT / ".github" / "workflows" / "quickstart.yml").read_text())["jobs"]
    runs = 0
    for job in jobs.values():
        built = {name: file or "Dockerfile" for name, file in re.findall(r"docker build -q -t (\S+)(?: -f ml-engine/(\S+))? ml-engine$", "\n".join(
            s.get("run", "") for s in job["steps"]), re.M)}
        for step in job["steps"]:
            for flag in re.findall(r"^quickstart/kind\.sh up ?(\S*)$", step.get("run", ""), re.M):
                runs += 1
                assert built[step["env"]["FORECASTER_IMAGE"]] == ("Dockerfile" if flag == "--synthetic-history" else "Dockerfile.statistical"), step["name"]
    assert runs == 3
