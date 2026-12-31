"""docs/predictive-scaling.md, the walkthrough from nothing to predictive scaling, and the pages beside it: the short way
(docs/getting-started.md) and the older engine's own page (docs/legacy-engine.md).

A new user copies their YAML and commands as they stand. Pins that the values render and install what the page says, that
the autoscaler's settings are the ones the forecasting service accepts and each is explained, that no example names the
default engine and every example of the older one does, that every field, chart value, reason, link and anchor it names
exists, and that the other documents lead to it. Whether the API server takes the autoscalers and the patches (schema and
CEL rules) is tested on a real one: k8s-operator/controllers/docs_envtest_test.go."""

import copy
import json
import math
import operator
import os
import random
import re
import shutil
import subprocess
import textwrap
from collections import Counter
from datetime import date as day
from datetime import datetime, timedelta
from functools import partial, reduce
from pathlib import Path

import pytest
import yaml

from forecasting.contracts import ForecastSettings, resolve_settings
from tests.test_chart import CHART, _merge, by_kind, helm

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs"
PAGE, START, LEGACY = (DOCS / f"{name}.md" for name in ("predictive-scaling", "getting-started", "legacy-engine"))
CONTROLLERS = ROOT / "k8s-operator" / "controllers"
CRD = yaml.safe_load(next((CHART / "crds").glob("*.yaml")).read_text())["spec"]["versions"][0]["schema"]["openAPIV3Schema"]
VALUES = yaml.safe_load((CHART / "values.yaml").read_text())
RELEASED = {i["name"]: i for i in yaml.safe_load((ROOT / ".github" / "workflows" / "release.yml").read_text())
            ["jobs"]["build"]["strategy"]["matrix"]["include"]}       # each image: context, and file and build-args if any
# Why a central forecast is or is not in use (the PredictionReady reasons of k8s-operator/controllers/central_forecast.go).
REASONS = ("NetBenefit", "EvidenceCollecting", "NoNetBenefit", "NotReleased", "NotEvaluated", "CadenceTooSlow",
           "ForecastMissing", "RateUnavailable", "DeadlinePassed")


INSTALL_PAGES = ["predictive-scaling.md", "getting-started.md", "user-guide.md", "legacy-engine.md"]      # each with its own values file


def code(text, lang):
    """The code blocks of a text, also those inside a list."""
    return [textwrap.dedent(b) for _, b in re.findall(rf"^( *)```{lang}\n(.*?)^\1```$", text, re.M | re.S)]


def blocks(path, lang):
    return code(path.read_text(), lang)


def prose(path):
    return re.sub(r"^```.*?^```$", "", path.read_text(), flags=re.M | re.S)


def section(path, heading):
    """The text from a heading to the next one of its level or above."""
    level = heading.split(" ")[0]
    return re.search(rf"^{re.escape(heading)}\n(.*?)(?=^#{{1,{len(level)}}} |\Z)", path.read_text(), re.M | re.S)[1]


def filled(text):
    """What a reader copies, with the placeholders replaced."""
    return text.replace("<registry>", "registry.example.com").replace("<tag>", "0123456789ab")


def manifests(path=PAGE):
    return [yaml.safe_load(filled(b)) for b in blocks(path, "yaml")]


def autoscaler(path=PAGE):
    (pa,) = [m for m in manifests(path) if m.get("kind") == "PredictiveAutoscaler"]
    return pa


def values_blocks(path=PAGE):
    """The values for this chart; section 8 has some for the chart of the Prometheus Adapter, which begin with `rules`."""
    return [m for m in manifests(path) if "kind" not in m and "rules" not in m]


def installed(values, tmp_path):
    """What a values file installs: the image of each Deployment, and how many trainings."""
    docs = helm(values, tmp_path)
    return ({d["metadata"]["name"].rsplit("-", 1)[1]: d["spec"]["template"]["spec"]["containers"][0]["image"].split("/")[-1].split(":")[0]
             for d in by_kind(docs, "Deployment")}, len(by_kind(docs, "CronJob")))


def leaves(node, path=()):
    if isinstance(node, dict):
        for k, v in node.items():
            yield from leaves(v, path + (k,))
    else:
        yield ".".join(path)


def crd_field(path):
    node = CRD
    for key in path.split("."):
        node = node.get("items", node).get("properties", {}).get(key)      # a list is addressed through its items
        if node is None:
            return None
    return node


def chart_value(path):
    node = VALUES
    for key in path.split("."):
        if not isinstance(node, dict) or key not in node:
            return False
        node = node[key]
    return True


# --- what the user copies ------------------------------------------------------------------------------------------

def test_the_values_install_the_statistical_engine_and_let_the_operator_use_it(tmp_path):
    docs = helm(values_blocks()[0], tmp_path)
    containers = {d["metadata"]["name"].rsplit("-", 1)[1]: d["spec"]["template"]["spec"]["containers"][0]
                  for d in by_kind(docs, "Deployment")}
    assert {n: c["image"] for n, c in containers.items()} == {
        "operator": "registry.example.com/predictive-autoscaler-operator:0123456789ab",
        "forecaster": "registry.example.com/predictive-autoscaler-forecaster-statistical:0123456789ab"}
    assert not by_kind(docs, "CronJob")
    assert {"name": "CENTRAL_FORECAST_USE", "value": "enabled"} in containers["operator"]["env"]


def test_the_other_values_blocks_go_on_top_and_the_alerts_come_with_their_scrapes(tmp_path):
    base, *extra = values_blocks()
    assert extra
    for block in extra:
        docs = helm(_merge(base, block), tmp_path)
        assert by_kind(docs, "PrometheusRule") and by_kind(docs, "ServiceMonitor")


@pytest.mark.parametrize("page", [PAGE, START, LEGACY], ids=lambda p: p.stem)
def test_every_image_the_values_name_is_built_as_the_release_builds_it_and_pushed(page):
    commands = "\n".join(blocks(page, "sh")).replace("\\\n", " ")
    images = {i["repository"].rsplit("/", 1)[1] for m in manifests(page) for i in (m.get("images") or {}).values()}
    assert len(images) == 2
    # A tag of its own for every version: with the same tag as before, an upgrade changes no Deployment.
    assert commands.index("TAG=$(git rev-parse --short=12 HEAD)") < commands.index("docker build")
    for name in images:
        ref, release = f"<registry>/{name}:$TAG", RELEASED[name]
        (build,) = re.findall(rf"^docker build (.*)-t {re.escape(ref)} (\S+)$", commands, re.M)
        options = {o: v for o, v in re.findall(r"(-f|--build-arg) ([^ (]+(?:\([^)]*\))?)", build[0])}
        assert (build[1], options.pop("-f", None)) == (release["context"], release.get("file")), build
        assert options == ({"--build-arg": "SOURCE_TREE=$(git rev-parse HEAD)"} if "build-args" in release else {}), build
        assert (ROOT / release.get("file", f"{release['context']}/Dockerfile")).is_file()
        assert f"\ndocker push {ref}\n" in commands


@pytest.mark.parametrize("name", INSTALL_PAGES)
def test_every_sample_tag_is_a_quoted_placeholder(name):
    tags = re.findall(r"\btag: (.*?)}", (DOCS / name).read_text())
    assert len(tags) == 2 and set(tags) == {'"<tag>"'}      # in quotes: a commit such as 1234567e8901 is a number in YAML


@pytest.mark.parametrize("name", INSTALL_PAGES + ["helm.md", "upgrading.md", "../quickstart/README.md"])
def test_no_command_has_a_comment_behind_it(name):
    # An interactive zsh, the usual shell on a Mac, takes "# ..." for arguments: TAG=... would not even be set.
    assert not [line for b in blocks(DOCS / name, "sh") for line in b.splitlines() if re.search(r"\S\s+#", line)]


def test_a_private_registry_and_another_cpu_are_covered(tmp_path):
    text = section(PAGE, "## 4. Install and create the autoscaler")
    assert "`--platform linux/amd64`" in text
    pull = yaml.safe_load(re.search(r"`images\.pullSecrets: (\[.*?\])`", text)[1])
    docs = helm(_merge(values_blocks()[0], {"images": {"pullSecrets": pull}}), tmp_path)
    assert [d["spec"]["template"]["spec"]["imagePullSecrets"] for d in by_kind(docs, "Deployment")] == [pull, pull]


@pytest.mark.parametrize("name", INSTALL_PAGES + ["helm.md"])
def test_the_sample_address_and_policy_fit_the_common_prometheus_charts(name, tmp_path):
    # The Service prometheus-server of the community chart listens on 80 and its pods on 9090; kube-prometheus-stack uses
    # 9090 for both. Their pod labels differ from release to release, so the sample assumes none.
    values = next(m for m in manifests(DOCS / name) if "prometheus" in m)
    assert values["prometheus"]["url"] == "http://prometheus-server.monitoring.svc:80"
    egress = [e for p in by_kind(helm(values, tmp_path), "NetworkPolicy") for e in p["spec"].get("egress", [])
              if [x["port"] for x in e.get("ports", [])] == [9090]]
    assert len(egress) >= 2                                # the operator and the forecasting service
    assert all(e["to"] == [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "monitoring"}}}] for e in egress)


def test_the_alerts_block_can_be_appended_to_the_values_file(tmp_path):
    # Appended, its networkPolicy is a second key of that name: it replaces the first one, for Helm as for any YAML reader.
    values = tmp_path / "my-values.yaml"
    values.write_text("".join(filled(b) for b in blocks(PAGE, "yaml")[:1] + [b for b in blocks(PAGE, "yaml") if "prometheusRule" in b]))
    assert values.read_text().count("\nnetworkPolicy:") == 2
    p = subprocess.run(["helm", "template", "pa", str(CHART), "--kube-version", "1.35.0", "-f", str(values)], capture_output=True,
                       text=True, timeout=60)
    assert p.returncode == 0, p.stderr
    docs = [d for d in yaml.safe_load_all(p.stdout) if d]
    # With the values it comes with, kube-prometheus-stack loads only objects that have its release's label.
    monitoring = by_kind(docs, "PrometheusRule") + by_kind(docs, "ServiceMonitor")
    assert len(monitoring) >= 3 and all("release" in d["metadata"]["labels"] for d in monitoring)
    ports = {x["port"] for d in by_kind(docs, "NetworkPolicy") for e in d["spec"].get("egress", []) for x in e.get("ports", [])}
    assert 9090 in ports                                   # the store is still allowed


def test_the_autoscaler_holds_only_what_the_user_has_to_know():
    """The target, the bounds, the capacity, the query, how long a pod starts, how many pods a forecast may add, and what a
    missing pod costs. What the page used to write out besides has a default now, and resolves to the same settings."""
    pa = autoscaler()
    assert sorted(leaves(pa["spec"])) == [
        "behavior.centralForecast.shortageCost", "behavior.startup.fallbackDelaySeconds", "maxReplicas",
        "metrics.requests.capacityPerReplica", "metrics.requests.source.preset", "metrics.requests.source.query", "minReplicas", "mode",
        "prediction.predictiveExtra.maxPercent", "prediction.predictiveExtra.maxReplicas", "targetDeployment.name",
        "targetDeployment.namespace"]
    assert not [p for p in leaves(pa["spec"]) if crd_field(f"spec.{p}") is None]
    assert pa["spec"]["mode"] == "Recommend"
    long = copy.deepcopy(pa)
    long["spec"]["prediction"] |= {"engine": "statistical", "families": ["seasonalNaive"], "sampleIntervalSeconds": 60, "updateIntervalSeconds": 60,
                                   "minLeadSeconds": 600}
    assert resolve_settings(pa).fingerprint() == resolve_settings(long).fingerprint()      # one that wrote them out keeps its evidence


def test_the_short_way_has_the_same_values_and_the_same_autoscaler():
    assert values_blocks(START) == values_blocks(PAGE)[:1] and autoscaler(START) == autoscaler(PAGE)


def test_the_short_way_names_every_number_that_is_the_readers_to_choose():
    """By its name: where it stands in the file is soon wrong."""
    own = section(START, "## 4. Create an autoscaler in Recommend mode").split("Set your own:")[1]
    chosen = {p.split(".")[1 if p.startswith("prediction.") else -1] for p in leaves(autoscaler(START)["spec"])
              if p.startswith(("prediction.", "behavior.", "metrics.requests.capacity"))}
    assert chosen == {"predictiveExtra", "fallbackDelaySeconds", "shortageCost", "capacityPerReplica"}
    assert not [c for c in chosen if f"`{c}`" not in own]


def test_every_setting_of_the_autoscaler_is_explained():
    text = prose(PAGE)
    for path in leaves(autoscaler()["spec"]):
        assert re.search(rf"^\|[^|]*`{re.escape(path)}(?:: \w+)?`[^|]*\| [^|]+ \|$", text, re.M), path


def test_the_page_names_the_defaults_that_matter_and_each_as_it_is():
    """Nobody has to guess what the example leaves out."""
    s, spec = ForecastSettings(), CRD["properties"]["spec"]["properties"]
    go = (ROOT / "k8s-operator/api/v1alpha1/predictiveautoscaler_types.go").read_text()
    memory = re.search(r"^\tDefaultScaleDownDemandMemorySeconds int32 = (\d+)$", go, re.M)[1]
    prediction = {k: v["default"] for k, v in spec["prediction"]["properties"].items() if "default" in v}
    assert prediction["engine"] == s.engine and prediction["updateIntervalSeconds"] == s.update_interval_seconds
    want = {"prediction.engine": s.engine, "prediction.updateIntervalSeconds": s.update_interval_seconds,
            "prediction.sampleIntervalSeconds": s.sample_interval_seconds, "prediction.families": f"[{', '.join(s.families)}]",
            "prediction.minLeadSeconds": s.min_lead_seconds, "behavior.scaleDown.demandMemorySeconds": memory}
    rows = dict(re.findall(r"^\| `([\w.]+)` \| `([^`]+)`[^|]* \| [^|]+ \|$", prose(PAGE), re.M))
    assert rows == {k: str(v) for k, v in want.items()}


# --- the two engines ------------------------------------------------------------------------------------------------

def documented_autoscalers():
    """Every autoscaler a reader can copy. (README.md, the page before the first release, is not one of these.)"""
    files = [*DOCS.glob("*.md"), *ROOT.glob("examples/**/*.yaml"), *ROOT.glob("k8s-operator/config/samples/*.yaml"),
             *ROOT.glob("quickstart/**/*.yaml")]
    for f in sorted(files):
        texts = code(f.read_text(), "yaml") if f.suffix == ".md" else [f.read_text()]
        for doc in (d for text in texts for d in yaml.safe_load_all(filled(text))):
            if isinstance(doc, dict) and doc.get("kind") == "PredictiveAutoscaler":
                yield str(f.relative_to(ROOT)), doc


def test_no_example_names_the_default_engine_and_every_one_of_the_older_engine_does():
    found = dict(documented_autoscalers())
    assert {"docs/getting-started.md", "docs/predictive-scaling.md", "docs/user-guide.md", "docs/cpu.md", "docs/legacy-engine.md",
            "quickstart/predictive/autoscalers.yaml", "k8s-operator/config/samples/autoscaler_v1alpha1_predictiveautoscaler.yaml",
            "examples/nginx-test/nginx-test-predictive-autoscaler.yaml"} == set(found)
    for name, pa in documented_autoscalers():
        prediction, requests = pa["spec"].get("prediction") or {}, pa["spec"]["metrics"].get("requests", {})      # docs/cpu.md has none
        older = "leadTimeMinutes" in prediction or "enabled" in requests       # fields that only the older engine reads
        assert prediction.get("engine") == ("legacyLstm" if older else None), name
        assert older == (name in ("docs/legacy-engine.md", "examples/nginx-test/nginx-test-predictive-autoscaler.yaml")), name
    for f in DOCS.glob("*.md"):
        assert not [b for lang in ("yaml", "sh") for b in blocks(f, lang) if re.search(r"engine\W?\s*(?::|=(?!=))\W*statistical", b)], f.name


def test_every_autoscaler_under_deploy_names_its_engine():
    # Records of runs and parts of a lab's overlay: a new default must not make something else of them.
    texts = {str(f.relative_to(ROOT)): f.read_text() for f in (ROOT / "deploy").rglob("*.yaml")}
    found = [(name, pa) for name, text in sorted(texts.items()) if re.search(r"^kind: PredictiveAutoscaler$", text, re.M)
             for pa in yaml.safe_load_all(text) if pa and pa["kind"] == "PredictiveAutoscaler"]
    assert len(found) >= 5
    assert not [name for name, pa in found if "engine" not in pa["spec"]["prediction"]]


@pytest.mark.parametrize("name", ["predictive-scaling.md", "getting-started.md", "user-guide.md", "helm.md"])
def test_the_values_of_every_guide_install_the_default_engine_without_naming_it(name, tmp_path):
    values = next(m for m in values_blocks(DOCS / name) if "prometheus" in m)
    assert "forecaster" not in values and "training" not in values
    assert installed(values, tmp_path) == ({"operator": "predictive-autoscaler-operator",
                                            "forecaster": "predictive-autoscaler-forecaster-statistical"}, 0)


def test_the_older_engines_page_installs_it_and_a_training_for_its_autoscaler(tmp_path):
    (values,), pa = values_blocks(LEGACY), autoscaler(LEGACY)
    assert installed(values, tmp_path) == ({"operator": "predictive-autoscaler-operator", "forecaster": "predictive-autoscaler-ml-api"}, 1)
    assert values["forecaster"]["engine"] == pa["spec"]["prediction"]["engine"] == "legacyLstm"
    (target,) = values["training"]["targets"]
    assert (target["namespace"], target["name"]) == (pa["metadata"]["namespace"], pa["metadata"]["name"])
    assert pa["spec"]["metrics"]["requests"]["enabled"] is True            # without it this engine never forecasts
    assert not [p for p in leaves(pa["spec"]) if crd_field(f"spec.{p}") is None]
    named = {n for n in re.findall(r"`([a-zA-Z]+(?:\.[a-zA-Z]+)+)", prose(LEGACY)) if n.split(".")[0] in VALUES and not n.startswith("metrics.requests.")}
    assert {"forecaster.engine", "training.targets", "training.hours"} <= named and not [v for v in named if not chart_value(v)]


def test_the_older_engines_page_has_the_defaults_of_the_chart():
    t, f = VALUES["training"], VALUES["forecaster"]
    rows = dict(re.findall(r"^\| `([\w.]+)(?:\.\*)?` \| ([^|]+) \| [^|]+ \|$", prose(LEGACY), re.M))
    gib = lambda q: q.replace("Gi", " GiB")                                # noqa: E731
    assert rows["training.hours"] == str(t["hours"]) and rows["training.activeDeadlineSeconds"] == str(t["activeDeadlineSeconds"])
    assert rows["metrics.alerts.modelStaleHours"] == str(VALUES["metrics"]["alerts"]["modelStaleHours"])
    for name, r in (("training.resources", t["resources"]), ("forecaster.resources", f["resources"])):
        assert rows[name] == f"{r['requests']['cpu']} CPU and {gib(r['requests']['memory'])}, at most {gib(r['limits']['memory'])}", name
    assert rows["forecaster.persistence"] == f"{gib(f['persistence']['size'])}, kept" and f["persistence"]["retain"] is True


@pytest.mark.parametrize("name", ["configuration.md", "helm.md", "user-guide.md", "limitations.md", "upgrading.md", "getting-started.md",
                                  "predictive-scaling.md", "concepts.md", "README.md"])
def test_every_page_that_speaks_of_the_older_engine_leads_to_its_page(name):
    assert "(legacy-engine.md" in (DOCS / name).read_text()


def test_the_short_way_has_no_training_and_ends_at_the_walkthrough():
    text = START.read_text()
    assert not re.search(r"\btrain|cronjob|legacyLstm", "\n".join(blocks(START, "yaml") + blocks(START, "sh")), re.I)
    steps, last = text.split("\n## What comes next\n")
    assert re.findall(r"[^.]*\btrain[^.]*\.", steps) == [" Nothing is trained: the forecast is the request rate of one day earlier."]
    assert last.count("(predictive-scaling.md") >= 3 and "(legacy-engine.md)" in last
    commands = "\n".join(blocks(START, "sh"))
    order = [commands.index(c) for c in ("docker build ", "docker push ", " upgrade --install pa ", " apply -f web-pa.yaml", " get pa web-pa",
                                         " describe pa web-pa", '"mode":"Recommend"', " uninstall pa ")]
    assert order == sorted(order)


def test_the_short_way_explains_the_first_answers_of_the_status():
    """What a newcomer reads there first, with a store that has the history and with one that has none."""
    rows = re.findall(r"^\| `(\w+)`[^|]* \| [^|]+ \|$", prose(START), re.M)
    assert rows == ["DataUnavailable", "LeadInsufficient", "HistoryInsufficient", "EvidenceCollecting", "NoNetBenefit", "NetBenefit"]
    assert not [r for r in rows if not re.search(rf"^\| [^|]*`{r}`", PAGE.read_text(), re.M)]
    assert "All reasons" not in START.read_text()                          # the long page does not list every one either
    for condition in ("Ready", "CapacityConfigured", "TelemetryAvailable"):
        assert f"`{condition}=True`" in START.read_text()


@pytest.mark.parametrize("name", ["predictive-scaling.md", "getting-started.md", "user-guide.md"])
def test_the_file_is_the_way_to_switch_to_active(name):
    """The file says Recommend. Switched on by a patch, the next change of the file would switch the scaling off again, and
    kubectl says only "configured"."""
    text, commands = " ".join((DOCS / name).read_text().split()), blocks(DOCS / name, "sh")
    assert not [c for c in commands if re.search(r"patch .*Active", c)]
    said, then = text.split("rite `mode: Active` into ", 1)
    assert re.match(r"(?:`web-pa\.yaml`|the autoscaler's file).{,260}? apply -f web-pa\.yaml", then), then[:300]
    before, after = then.split("""-p '{"spec":{"mode":"Recommend"}}'""", 1)     # the quick stop is a patch, and holds as long
    assert "into `web-pa.yaml` too" in before + after[:200] or "write it into the file too" in before[-300:]


@pytest.mark.parametrize("name", ["predictive-scaling.md", "getting-started.md"])
def test_what_follows_the_switch_to_active_is_said(name):
    text, go = " ".join((DOCS / name).read_text().split()), (ROOT / "k8s-operator/api/v1alpha1/predictiveautoscaler_types.go").read_text()
    after = text.split("rite `mode: Active` into ", 1)[1]
    assert "With the next decision, within a minute, `ScalingActive=True`" in after     # the command right after it still says False
    spare = re.search(r"^\tDefaultScaleDownHeadroomPercent int32 = (\d+)$", go, re.M)[1]
    assert f"keeps {spare} % spare capacity" in after


@pytest.mark.parametrize("name", INSTALL_PAGES)
def test_the_install_command_can_be_repeated_after_a_failure(name):
    """Everybody builds the images by hand, so the first installation fails easily. `helm install` then refuses the name."""
    text = (DOCS / name).read_text()
    (install,) = [c for c in blocks(DOCS / name, "sh") if " pa charts/predictive-autoscaler" in c]
    assert " upgrade --install pa charts/predictive-autoscaler" in install and "--create-namespace" in install
    if name != "legacy-engine.md":
        assert re.search(r"same (?:`helm` )?command (?:again|after every change)", " ".join(text.split()))
        assert "#15-troubleshooting)" in text.split("--wait --timeout 6m", 1)[1][:1200]


def test_the_troubleshooting_table_has_what_a_first_installation_meets():
    rows = [line.split(" | ") for line in section(DOCS / "user-guide.md", "## 15. Troubleshooting").splitlines() if line.startswith("| `helm` times out")]
    for symptom, fix in (("`ImagePullBackOff`", "images."), ("`exec format error`", "platform"), ("`Pending`", "forecaster.statistical.persistence.storageClass")):
        (row,) = [r for r in rows if symptom in r[0]]
        assert fix in row[2], row
    assert len(rows) == 3 and chart_value("forecaster.statistical.persistence.storageClass")


def test_a_pull_secret_needs_its_namespace_first():
    for page in (PAGE, START):
        text = " ".join(page.read_text().split())
        first, then = text.index("irst create the namespace `predictive-autoscaler`"), text.index("`images.pullSecrets: ")
        assert first < then < first + 400, page.name


def test_the_autoscaler_survives_the_helm_chart_of_an_application(tmp_path):
    # Helm fills in {{ .Name }} itself, with nothing. The page gives the form that comes out right.
    escaped = {n: re.search(r'`(\{\{ "\{\{ \.' + n + r' \}\}" \}\})`', PAGE.read_text())[1] for n in ("Namespace", "Name")}
    (raw,) = [b for b in blocks(PAGE, "yaml") if "kind: PredictiveAutoscaler" in b]
    for n, form in escaped.items():
        raw = raw.replace("{{ ." + n + " }}", form)
    chart = tmp_path / "web"
    (chart / "templates").mkdir(parents=True)
    (chart / "Chart.yaml").write_text("apiVersion: v2\nname: web\nversion: 0.0.1\n")
    (chart / "templates" / "pa.yaml").write_text(raw)
    p = subprocess.run(["helm", "template", "web", str(chart)], capture_output=True, text=True, timeout=60)
    assert p.returncode == 0 and yaml.safe_load(p.stdout) == autoscaler(), p.stderr


# --- the query -----------------------------------------------------------------------------------------------------
# Two forms, because the stores compute rate() differently for a pod that starts or ends inside the range, and one guard:
# without a fresh sample of the counter there is no answer. Whether the operator takes them, also for a replay of recorded
# days: k8s-operator/controllers/docs_query_test.go.

X, GUARD = r"(?P<x>[^\[\]]+)", r" and count\(last_over_time\((?P=x)\[(?P<guard>\w+)\]\)\)"
PROMETHEUS = rf"sum\(rate\({X}\[(?P<range>\w+)\]\)\){GUARD}"
VICTORIAMETRICS = (rf"sum\(rate\({X}\[(?P<range>\w+)\]\) \* clamp_max\(lifetime\((?P=x)\[(?P=range)\]\) / (?P<covered>\d+), 1\)\)"
                   rf"{GUARD}")
REAL_ZERO = PROMETHEUS + r" or \(0 \* sum\(up\{[^}]*\} == 1\) unless count\(last_over_time\((?P=x)\[1h\]\)\)\)"
THIRD_LINE = (r"and sum\(max by \(pod\) \(last_over_time\(up(?P<up>\{[^}]*\})\[(?P<fresh>\w+)\]\)\)\) "
              r">= 0\.7 \* max\(min_over_time\(kube_deployment_status_replicas_ready(?P<ready>\{[^}]*\})\[2m\]\)\)")
PODS_COUNTED = PROMETHEUS + " " + THIRD_LINE
PER_POD = (r"quantile_over_time\(0\.98, \( sum\(rate\((?P<x>[^\[\]]+)\[(?P<range>\w+)\]\)\) "
           r"/ \(max\(max_over_time\(kube_deployment_status_replicas_ready\{[^}]*\}\[5m\]\)\) > 0\) \)\[7d:7m\]\)")
QUERY_PAGES = ["predictive-scaling.md", "getting-started.md", "user-guide.md", "configuration.md"]


def sample_queries(path):
    """Every complete request-rate query of a page: of its autoscalers and sources, and its PromQL blocks."""
    def queries(node):
        if isinstance(node, dict):
            for k, v in node.items():
                yield from [v] if k == "query" else queries(v)
    found = [q for m in manifests(path) if m.get("kind") != "ScaledObject" for q in queries(m)] + [b for b in blocks(path, "promql") if "rate(" in b]
    return [re.sub(r"\s+", " ", q).strip() for q in found]


def seconds(duration):
    return int(duration[:-1]) * {"s": 1, "m": 60, "h": 3600, "d": 86400}[duration[-1]]


@pytest.mark.parametrize("name", QUERY_PAGES)
def test_every_sample_query_is_one_of_the_two_guarded_forms(name):
    queries, forms = sample_queries(DOCS / name), [PROMETHEUS, VICTORIAMETRICS] + [REAL_ZERO, PODS_COUNTED] * (name == "configuration.md")
    assert queries
    for q in [q for q in queries if not re.fullmatch(PER_POD, q)]:                       # that one is no autoscaler's query
        (m,) = [m for m in (re.fullmatch(f, q) for f in forms) if m] or pytest.fail(q)
        assert seconds(m["range"]) >= 2 * seconds(m["guard"]), q          # four scrape intervals and two
        if "covered" in m.groupdict():                                      # the range less one scrape interval
            assert int(m["covered"]) == seconds(m["range"]) - seconds(m["guard"]) // 2, q
    assert "vector(0)" in prose(PAGE)                                      # the warning
    assert not [b for lang in ("yaml", "sh", "promql") for b in blocks(DOCS / name, lang) if "vector(0)" in b]


def scrape_table():
    """What the page tells a reader to use: the samples in ten minutes, the scrape interval, the smallest range, the guard."""
    rows = re.findall(r"^\| (\d+) \| (\d+) s \| .*?`\[(\w+)\]` \| `\[(\w+)\]` \|$", PAGE.read_text(), re.M)
    assert [int(r[1]) for r in rows] == [15, 30, 60]
    return [(int(n), int(t), seconds(r), seconds(g)) for n, t, r, g in rows]


def test_the_two_times_follow_the_scrape_interval():
    for samples, interval, smallest, guard in scrape_table():
        assert (samples, smallest, guard) == (600 // interval, 4 * interval, 2 * interval)
    for q in [q for q in sample_queries(PAGE) if not re.fullmatch(PER_POD, q)]:           # the page says: for a scrape every 15 seconds
        m = re.fullmatch(PROMETHEUS, q) or re.fullmatch(VICTORIAMETRICS, q)
        assert seconds(m["range"]) >= 4 * 15 and seconds(m["guard"]) == 2 * 15, q


def engine(tool, tmp_path, interval, series, asked):
    """Asks a store's own engine: series as in promtool's unit tests, and for each (query, second) the values expected."""
    if not shutil.which(tool):
        assert os.environ.get("PROMQL_ENGINES_REQUIRED") != "1", f"{tool} not found"
        pytest.skip(f"{tool} not found")
    victoria = tool == "vmalert-tool"
    (tmp_path / "none.yaml").write_text("groups: [{name: none, rules: [{record: unused, expr: vector(1)}]}]")     # vmalert-tool wants one
    f = tmp_path / "t.yaml"
    f.write_text(json.dumps({**({"rule_files": ["none.yaml"]} if victoria else {"fuzzy_compare": True}), "tests": [{
        "interval": f"{interval}s", "input_series": [{"series": k, "values": v} for k, v in series.items()],
        "metricsql_expr_test" if victoria else "promql_expr_test": [
            {"expr": q, "eval_time": f"{at}s", "exp_samples": [{"labels": "{}", "value": v} for v in want]} for q, at, want in asked]}]}))
    p = subprocess.run([tool, *(["unittest", "--files"] if victoria else ["test", "rules"]), str(f)], capture_output=True, text=True, timeout=120)
    assert p.returncode == 0, p.stdout + p.stderr


promtool, vmalert = partial(engine, "promtool"), partial(engine, "vmalert-tool")
LABELS = 'namespace="shop",service="web"'


def test_the_times_for_the_usual_prometheus_charts_follow_the_same_table():
    """What their pods are scraped every when nobody says otherwise; the page's address is the one of the second chart."""
    times = {interval: (smallest, guard) for _, interval, smallest, guard in scrape_table()}
    said = re.findall(r"(kube-prometheus-stack|`prometheus`), every (\d+) seconds: write `\[(\w+)\]` and `\[(\w+)\]`", " ".join(START.read_text().split()))
    assert [(name, interval) for name, interval, *_ in said] == [("kube-prometheus-stack", "30"), ("`prometheus`", "60")]
    for _, interval, range_, guard in said:
        assert (seconds(range_), seconds(guard)) == times[int(interval)]


@pytest.mark.parametrize("interval,smallest,guard", [(15, "1m", "30s"), (15, "2m", "30s"), (30, "2m", "1m"), (60, "4m", "2m")])
def test_the_first_form_answers_the_rate_or_nothing_and_never_a_false_zero(tmp_path, interval, smallest, guard):
    """Two pods with 10 requests/s each; after 40 scrapes the counter is gone. Once because the store gets nothing any
    more (it is behind, or nobody scrapes), once because a release renamed it: the pods are still scraped."""
    query = autoscaler()["spec"]["metrics"]["requests"]["source"]["query"]
    query = query.replace("{{ .Namespace }}", "shop").replace("{{ .Name }}", "web").replace("[2m]", f"[{smallest}]").replace("[30s]", f"[{guard}]")
    end, rate = 40 * interval, f"0+{10 * interval}x40"
    counter = lambda pod, values: {f'http_requests_total{{{LABELS},pod="{pod}"}}': values}      # noqa: E731
    up = {f'up{{{LABELS},pod="{p}"}}': "1x100" for p in "ab"}
    asked = [(query, end, [20]), (query, end + 2 * interval, []), (query, end + 60 * interval, []),
             (f"count({query})", end + interval, [1])]                     # one failed scrape is no outage
    promtool(tmp_path, interval, counter("a", rate) | counter("b", rate), asked)
    promtool(tmp_path, interval, counter("a", rate + " stale") | counter("b", rate + " stale") | up, asked)


@pytest.mark.parametrize("tool", [promtool, vmalert], ids=["prometheus", "victoriametrics"])
@pytest.mark.parametrize("what,seen", [
    ("all are scraped", [40, 40, 40]), ("one of four scrapes fails", [40, None, 30]), ("two of four scrapes fail", [40, [], []]),
    ("two of four fail, with two ports each", [40, [], []]), ("two of four are in a server that is lost", [40, [], []]), ("twice as many are ready now", [40, 40, 40]),
    ("nobody counts the ready pods any more", [40, 40, []])])
def test_the_guard_that_counts_the_pods(tmp_path, tool, what, seen):
    """Four pods with 10 requests/s each, scraped every 15 s. After ten minutes something happens; the rate is asked for before
    it, after a minute and a half, and after four. A pod that is not scraped has no counter, so without this guard the rate
    would be half of the truth in the third and the fourth case. Three quarters are let through, as the page says."""
    (query,) = [q for q in sample_queries(DOCS / "configuration.md") if re.fullmatch(PODS_COUNTED, q)]
    gone = {"one of four scrapes fails": 1, "two of four scrapes fail": 2, "two of four are in a server that is lost": 2, "two of four fail, with two ports each": 2}.get(what, 0)
    series = {}
    for k in range(4):
        labels, away = f'{{{LABELS},pod="{k}"}}', k < gone
        series[f"http_requests_total{labels}"] = "0+150x40 stale" if away else "0+150x80"
        for port in ("",) if "ports" not in what else ('endpoint="http",', 'endpoint="metrics",'):       # four of the eight scrapes still work
            series[f"up{{{port}{labels[1:]}"] = "1x80" if not away else "1x40 stale" if "server" in what else "1x40 0x40"
    ready = {"twice as many are ready now": "4x40 8x40", "nobody counts the ready pods any more": "4x40 stale"}.get(what, "4x80")
    if "twice" in what:                                                    # the new ones are found half a minute after they are ready
        series |= {f'{m}{{{LABELS},pod="{k}"}}': f"_x42 {v}" for k in range(4, 8) for m, v in (("up", "1x38"), ("http_requests_total", "0x38"))}
    series['kube_deployment_status_replicas_ready{namespace="shop",deployment="web"}'] = ready
    tool(tmp_path, 15, series, [(f"round({query}, 0.01)", at, v if isinstance(v, list) else [v]) for at, v in zip((600, 690, 840), seen) if v is not None])


@pytest.mark.parametrize("tool", [promtool, vmalert], ids=["prometheus", "victoriametrics"])
def test_the_rate_that_a_ready_pod_got(tmp_path, tool):
    """Seven days, a sample a minute: 4 pods and 100 requests/s; for ten hours 240 requests/s and 8 pods, so 30 for each; and once 20 minutes of 400 before the
    pods are there, 100 for each, which do not count. While no pod is ready there is no number. And a second application, with 240 requests/s for 4 pods in the
    first four minutes of every hour: looks at the full five minutes would hardly see them. And a third, with 4 pods and one pod in turn, a quarter of an hour
    each, and always 20 requests/s for a pod: right after three have gone, the rate still has their requests."""
    (query,) = [q for q in sample_queries(PAGE) if re.fullmatch(PER_POD, q)]
    count, counter, ready, hourly, every_hour, turns, in_turn, there = 0, [], [], 0, [], 0, [], []
    for m in range(7 * 1440 + 10):
        busy, burst, away = 3000 <= m < 3600, 5000 <= m < 5020, 7000 <= m < 7060
        count += 60 * (240 if busy else 400 if burst else 100)
        hourly += 60 * (240 if 0 < m % 60 <= 4 else 80)
        counter.append(str(count)), ready.append("8" if busy else "0" if away else "4"), every_hour.append(str(hourly))
        turns += 60 * 20 * (4 if (m - 1) // 15 % 2 == 0 else 1)
        in_turn.append(str(turns)), there.append("4" if m // 15 % 2 == 0 else "1")
    pods, other = 'kube_deployment_status_replicas_ready{namespace="shop",deployment="%s"}', lambda q, name="hourly": re.sub('(deployment|service)="web"', rf'\1="{name}"', q)
    series = {f"http_requests_total{{{LABELS}}}": " ".join(counter), pods % "web": " ".join(ready),
              other(f"http_requests_total{{{LABELS}}}"): " ".join(every_hour), pods % "hourly": " ".join(["4"] * len(ready)),
              other(f"http_requests_total{{{LABELS}}}", "turns"): " ".join(in_turn), pods % "turns": " ".join(there)}
    tool(tmp_path, 60, series, [(f"round({query}, 0.01)", (7 * 1440 + 5) * 60, [30]), (f"round({query.replace('[7d:7m]', '[30m:5m]')}, 0.01)", 7055 * 60, []),
                                (f"round({other(query)}, 0.01)", (7 * 1440 + 5) * 60, [60]), (f"round({other(query, 'turns')}, 0.01)", (7 * 1440 + 5) * 60, [20])])


# --- the queries for a gateway -----------------------------------------------------------------------------------------
# docs/gateways.md. The labels are those that a real installation of each had (kind, 2026-12-30).

GATEWAYS = DOCS / "gateways.md"
SCRAPED = 'container="c",endpoint="metrics",instance="10.244.0.%d:9100",namespace="gw",pod="gw-%d",service="gw-metrics"'


def gateway(title):
    """The section of one gateway: its query for the example's names, and all its YAML."""
    text = section(GATEWAYS, f"## {title}")
    found = [yaml.safe_load(b) for b in re.findall(r"^```yaml\n(.*?)^```$", text, re.M | re.S)]
    (query,) = [m["source"]["query"] for m in found if "source" in m]
    return query.replace("{{ .Namespace }}", "shop").replace("{{ .Name }}", "web"), [m for m in found if "source" not in m]


def switched_on(title, objects):
    """How often Prometheus then reads the counter: what the object says, or the default of the chart that brings it."""
    if title == "Envoy Gateway":
        (monitor,) = [m for m in objects if m.get("kind") == "PodMonitor"]
        (endpoint,) = monitor["spec"]["podMetricsEndpoints"]
        assert monitor["metadata"]["labels"] == {"release": "kps"}
        return seconds(endpoint["interval"])
    assert "release: kps" in json.dumps(objects).replace('"', "")
    return {"ingress-nginx": 30, "Traefik": 30, "Linkerd": 10}[title]


# What the gateway counts in a minute, from two of its pods: (counter, labels, requests a minute, whether it counts). Sixty are one a second.
COUNTED = {
    "ingress-nginx": (20, [
        *[("nginx_ingress_controller_requests", f'exported_namespace="shop",exported_service="web-svc",ingress="{i}",status="{s}"', n, True)
          for i, s, n in (("web", "200", 420), ("web-api", "200", 120), ("web", "503", 30), ("web", "499", 30))],
        ("nginx_ingress_controller_requests", 'exported_namespace="shop",exported_service="web-svc",ingress="web",status="308"', 120, False),
        ("nginx_ingress_controller_requests", 'exported_namespace="shop",exported_service="api-svc",ingress="web",status="200"', 300, False),
        ("nginx_ingress_controller_requests", 'exported_namespace="stage",exported_service="web-svc",ingress="web",status="200"', 300, False)]),
    "Traefik": (20, [
        *[("traefik_router_requests_total", f'exported_service="shop-web-svc-8000@kubernetes",router="{r}",code="{s}"', n, True)
          for r, s, n in (("shop-web@kubernetes", "200", 480), ("shop-api@kubernetes", "200", 60), ("shop-web@kubernetes", "503", 60))],
        ("traefik_router_requests_total", 'exported_service="shop-web-svc-8001@kubernetes",router="other",code="200"', 300, False),
        ("traefik_service_requests_total", 'exported_service="shop-web-svc-8000@kubernetes",code="200"', 900, False)]),
    # 480 with a connection, 120 of them new tries; 120 found no pod, 64 no room in the queue, 56 were too many at a time: 600
    "Envoy Gateway": (20, [
        *[(f"envoy_cluster_upstream_rq_{c}", 'envoy_cluster_name="httproute/shop/web-route/rule/%d"' % rule, n // 2, None) for rule in (0, 1)
          for c, n in (("total", 480), ("retry", 120), ("pending_failure_eject", 120), ("pending_overflow", 64), ("active_overflow", 56))],
        ("envoy_cluster_upstream_rq_total", 'envoy_cluster_name="httproute/shop/web-route-2/rule/0"', 300, False),
        ("envoy_cluster_upstream_rq_completed", 'envoy_cluster_name="httproute/shop/web-route/rule/0"', 300, False)]),
    "Linkerd": (20, [
        ("request_total", 'direction="inbound",deployment="web",target_port="8000",route_name="default",namespace="shop"', 600, True),
        ("request_total", 'direction="inbound",deployment="web",target_port="8000",route_name="probe",namespace="shop"', 60, False),
        ("request_total", 'direction="inbound",deployment="web",target_port="4191",route_name="default",namespace="shop"', 60, False),
        ("request_total", 'direction="outbound",deployment="web",target_port="8000",route_name="default",namespace="shop"', 300, False)]),
}


@pytest.mark.parametrize("tool", [promtool, vmalert], ids=["prometheus", "victoriametrics"])
@pytest.mark.parametrize("title", COUNTED)
def test_the_query_for_a_gateway_counts_what_the_page_says(tmp_path, tool, title):
    query, objects = gateway(title)
    every, (want, counters) = switched_on(title, objects), COUNTED[title]
    m = re.search(r" and count\(last_over_time\((?P<x>[^\[\]]+)\[(?P<guard>\w+)\]\)\)$", re.sub(r"\s+", " ", query))
    assert query.startswith(f"sum(rate({m['x']}[2m]))") and set(re.findall(r"\[(\w+)\]", query)) == {"2m", m["guard"]}
    assert seconds(m["guard"]) == 2 * every and 120 >= 4 * every                # the page's own rule
    if title != "Envoy Gateway":
        assert sum(n for _, _, n, counts in counters if counts) == want * 60 / 2      # of each of two pods
    series = {}
    for name, labels, n, _ in counters:
        for p in (1, 2):
            scraped = "" if title == "Linkerd" else SCRAPED % (p, p) + ","
            series[f'{name}{{{scraped}{labels}{"" if scraped else f",pod={json.dumps(str(p))}"}}}'] = f"0+{n * every // 60}x{1200 // every} stale"
    tool(tmp_path, every, series, [(f"round({query}, 0.01)", at, [want]) for at in (300, 600, 1200)] + [(query, 1200 + 4 * every, [])])


@pytest.mark.parametrize("tool", [promtool, vmalert], ids=["prometheus", "victoriametrics"])
def test_the_query_for_ingress_nginx_without_a_canary(tmp_path, tool):
    """nginx has the label `canary` with the name of the Ingress for the requests that it gave to the canary, and empty for the others."""
    text, (query, _) = " ".join(section(GATEWAYS, "## ingress-nginx").split()), gateway("ingress-nginx")
    more, place = re.search(r"`(,canary=[^`]+)` behind `([^`]+)`, in both lines, leaves the canary out", text).groups()
    assert query.count(place) == 2
    series = {f'nginx_ingress_controller_requests{{{SCRAPED % (1, 1)},exported_namespace="shop",exported_service="web-svc",ingress="web",status="200"{c}}}': f"0+{n * 30}x40"
              for c, n in (("", 7), (',canary="web-canary"', 3))}
    tool(tmp_path, 30, series, [(query, 600, [10]), (query.replace(place, place + more), 600, [7])])


@pytest.mark.parametrize("tool", [promtool, vmalert], ids=["prometheus", "victoriametrics"])
@pytest.mark.parametrize("title", ["ingress-nginx", "Traefik", "Envoy Gateway"])
def test_the_third_line_notices_a_pod_of_the_gateway_that_is_not_scraped(tmp_path, tool, title):
    """Two pods of the gateway; after ten minutes one of them cannot be scraped, for five."""
    text, (query, objects) = section(GATEWAYS, "## A gateway with several pods"), gateway(title)
    every = switched_on(title, objects)
    line = re.search(THIRD_LINE, re.sub(r"\s+", " ", re.search(r"^```promql\n(.*?)^```$", text, re.M | re.S)[1]))
    rows = {r[0]: r[1:] for r in re.findall(r"^\| ([^|]+) \| `(\{[^|]+\})\[(\w+)\]` \| `(\{[^|]+\})\[2m\]` \|$", text, re.M)}
    assert set(rows) == {"ingress-nginx", "Traefik", "Envoy Gateway"} and rows["Traefik"] == (line["up"], line["fresh"], line["ready"])
    up, fresh, ready = rows[title]
    assert seconds(fresh) == 2 * every
    query = f"{query}\n" + line[0].replace(line["up"], up).replace(line["ready"], ready).replace(f"[{line['fresh']}]", f"[{fresh}]")
    n, series = every * 600 // 2 // 60, {f"kube_deployment_status_replicas_ready{ready}": f"2x{1500 // every}"}
    away = 600 // every
    for p in (1, 2):
        there = f'{up[:-1]},pod="gw-{p}"}}'
        series[f"up{there}"] = f"1x{1500 // every}" if p == 1 else f"1x{away} 0x{300 // every - 1} 1x{600 // every}"
        name, labels = [(c, l) for c, l, _, counts in COUNTED[title][1] if counts is not False][0]
        series[f'{name}{{{labels},pod="gw-{p}"}}'] = f"0+{n}x{1500 // every}" if p == 1 else (
            f"0+{n}x{away} _x{300 // every - 1} {n * 900 // every}+{n}x{600 // every - 1}")
    if title == "Envoy Gateway":                                                  # the other four are there, and 0
        series |= {f'envoy_cluster_upstream_rq_{c}{{envoy_cluster_name="httproute/shop/web-route/rule/0",pod="gw-1"}}': f"0x{1500 // every}"
                   for c in ("retry", "pending_failure_eject", "pending_overflow", "active_overflow")}
    tool(tmp_path, every, series, [(f"round({query}, 0.01)", at, [10]) for at in (300, 600)] + [(query, at, []) for at in (600 + 2 * every, 750, 870)]
         + [(f"round({query}, 0.01)", 1200, [10])])


# --- applications that take their work from a queue ---------------------------------------------------------------------
# docs/workers.md. The labels are those that kafka-exporter and RabbitMQ had in a real cluster (kind, 2026-12-30).

WORKERS = DOCS / "workers.md"
EXPORTER = ('container="prometheus-kafka-exporter",endpoint="exporter-port",instance="10.244.0.14:9308",job="kafka-exporter",'
            'namespace="kafka",pod="kafka-exporter-57f7bffd4b-k2csk",service="kafka-exporter"')
BROKER = 'container="rabbitmq",endpoint="prometheus",instance="10.244.0.35:15692",job="rabbitmq",namespace="rabbitmq",pod="rabbitmq-0",service="rabbitmq"'
PARTITIONS, PER_WORKER = 12, 20                                                 # the page's example


def queue_queries(title):
    """The queries of one section, how often Prometheus reads with what the section switches on, and in how many seconds a backlog has to be gone."""
    found = [yaml.safe_load(b) for b in re.findall(r"^```yaml\n(.*?)^```$", section(WORKERS, f"## {title}"), re.M | re.S)]
    queries, objects = [m["source"]["query"] for m in found if "source" in m], [m for m in found if "source" not in m]
    if title == "Kafka":
        assert objects[0]["prometheus"]["serviceMonitor"] == {"enabled": True, "additionalLabels": {"release": "kps"}}
        every = 30                                                             # the default of the chart that brings the object
    else:
        assert objects[0]["metadata"]["labels"] == {"release": "kps"}
        every = seconds(objects[0]["spec"]["endpoints"][0]["interval"])
    for q in queries:
        times = {seconds(d) for d in re.findall(r"\[(\w+)\]", q)}
        assert times == {120, 2 * every} and 120 >= 4 * every                  # the guide's own rule
    (gone_in,) = {int(n) for q in queries for n in re.findall(r"\) / (\d+)", q)}
    if title == "Kafka":                                                       # the numbers of partitions of the two examples; both are asked here with twelve
        assert [re.findall(r">= (\d+)", q) for q in queries] == [["12", "12"], ["120", "120"]] and "for a topic with 120 partitions" in WORKERS.read_text()
        queries = [q.replace(">= 120", f">= {PARTITIONS}") for q in queries]
    return queries, every, gone_in


def queue_series(title, every, arrive, waits, minutes=20):
    """The raw series of `minutes`: `arrive` messages a second, all together or {partition: messages}, and what waits, {partition: messages}. Others are there that
    must not count. RabbitMQ with "restarted" for the arrivals: a counter that ended after four minutes, because no message has come since, or because nobody
    reads it any more; with None: one that nobody has ever read."""
    n, out = minutes * 60 // every, {}
    if title == "Kafka":
        for p in range(PARTITIONS):
            each = arrive[p] if isinstance(arrive, dict) else arrive / PARTITIONS
            for topic, group, factor in (("orders", "billing", 1), ("orders", "audit", 1), ("orders-old", "billing", 7)):
                out[f'kafka_topic_partition_current_offset{{{EXPORTER},partition="{p}",topic="{topic}"}}'] = f"1000+{each * factor * every}x{n} stale"
                out[f'kafka_consumergroup_lag{{consumergroup="{group}",{EXPORTER},partition="{p}",topic="{topic}"}}'] = (
                    f"{waits.get(p, 0) if (topic, group) == ('orders', 'billing') else 5000}x{n} stale")
        return out
    for queue, vhost, factor in (("mail", "/", 1), ("mail", "/test", 3), ("mail-old", "/", 3)):
        where = f'{BROKER},queue="{queue}",vhost="{vhost}"'
        if arrive is not None:
            a_second, last = (60, 240 // every) if arrive == "restarted" else (arrive, n)
            for exchange, part in (("", 2), ('exchange="events",', 1)):                          # two exchanges lead to the queue
                out[f"rabbitmq_detailed_queue_exchange_messages_published_total{{{exchange}{where}}}"] = f"0+{a_second * factor * part * every / 3}x{last} stale"
        out[f"rabbitmq_detailed_queue_messages{{{where}}}"] = f"{sum(waits.values()) if factor == 1 else 5000}x{n} stale"
    return out


@pytest.mark.parametrize("tool", [promtool, vmalert], ids=["prometheus", "victoriametrics"])
@pytest.mark.parametrize("title,arrive,waits,more", [
    ("Kafka", 60, {}, 0), ("RabbitMQ", 60, {}, 0),
    ("Kafka", 60, {0: 2000, 7: 1000}, 3000), ("RabbitMQ", 60, {0: 3000}, 3000),
    ("Kafka", 0, {p: -1 for p in range(3, 12)}, 0),                            # partitions from which the group has never read; nothing arrives
    ("Kafka", 60, {p: -3643 for p in range(11)} | {11: 3000}, 3000),           # the topic was made again: the group's old offsets are ahead of the new ones
])
def test_the_query_for_a_queue_counts_what_arrives_and_what_waits(tmp_path, tool, title, arrive, waits, more):
    queries, every, gone_in = queue_queries(title)
    query, want = queries[-1], round(arrive + more / gone_in, 2)
    tool(tmp_path, every, queue_series(title, every, arrive, waits),
         [(f"round({query}, 0.01)", at, [want]) for at in (600, 900, 1200)] + [(query, 1200 + 4 * every, [])])


@pytest.mark.parametrize("tool", [promtool, vmalert], ids=["prometheus", "victoriametrics"])
def test_a_part_of_the_partitions_is_not_taken_for_all(tmp_path, tool):
    """156 messages a second over 12 partitions. After ten minutes the exporter shows eight of them, because it cannot reach one of the brokers. 104 a second are
    left, and the query for whole partitions would go from 240 to 120: half of the pods."""
    queries, every, _ = queue_queries("Kafka")
    series = queue_series("Kafka", every, 156, {})
    for name, values in series.items():
        if int(re.search(r'partition="(\d+)"', name)[1]) >= 8:
            series[name] = re.sub(r"x\d+ stale", f"x{600 // every} stale", values)
    for query, before in zip(queries, (240, 156)):
        tool(tmp_path, every, series, [(f"round({query}, 0.01)", at, [before]) for at in (300, 600)] + [(query, at, []) for at in (660 + every, 720, 900, 1200)])


@pytest.mark.parametrize("tool", [promtool, vmalert], ids=["prometheus", "victoriametrics"])
def test_a_part_of_the_partitions_is_not_taken_for_all_when_the_messages_take_long(tmp_path, tool):
    """One message in 15 minutes for each of 12 partitions, and each takes ten minutes: with the times that the page asks for, an hour. Then the offsets of nine
    partitions are gone for the exporter, and it goes on showing what waits. For an hour their former samples still have a rate."""
    (query, _), every, _ = queue_queries("Kafka")
    row = next(line for line in WORKERS.read_text().splitlines() if line.startswith("| One message takes longer than a minute |"))
    assert "Make both times, `[2m]` in its two places and `300`, several times longer than one message takes. The two `[1m]` stay." in row
    assert [query.count(t) for t in ("[2m]", "/ 300", "[1m]")] == [2, 1, 2]
    query = query.replace("[2m]", "[1h]").replace("/ 300", "/ 3600").replace(str(PARTITIONS * PER_WORKER), "0.0199")
    series = queue_series("Kafka", every, PARTITIONS / 900, {}, minutes=120)
    for name, values in series.items():
        if "offset" in name and int(re.search(r'partition="(\d+)"', name)[1]) >= 3:
            series[name] = re.sub(r"x\d+ stale", f"x{3600 // every} stale", values)
    tool(tmp_path, every, series, [(f"round({query}, 0.0001)", 3600 - 60, [0.0199])] + [(query, 60 * m, []) for m in (62, 75, 98, 115)])



@pytest.mark.parametrize("tool", [promtool, vmalert], ids=["prometheus", "victoriametrics"])
@pytest.mark.parametrize("waits", [{}, {0: 3000}])
def test_a_counter_of_arrivals_that_nobody_reads_is_not_taken_for_no_messages(tmp_path, tool, waits):
    """The object of RabbitMQ's documentation lacks this family, and somebody can take it out later. A query that says 0 then takes the pods away while they keep up
    with a full load. The store cannot tell that from a broker that has restarted at a quiet time. The same holds for the line for VictoriaMetrics."""
    (query,), every, _ = queue_queries("RabbitMQ")
    other = re.findall(r"^```promql\n(.*?)^```$", section(WORKERS, "## With VictoriaMetrics"), re.M | re.S)[1]
    first = query.split(" + sum(")[0]
    asked = [query] + [query.replace(first, re.sub(r"\s+", " ", other).strip())] * (tool is vmalert)
    for arrivals in (None, "restarted"):
        tool(tmp_path, every, queue_series("RabbitMQ", every, arrivals, waits), [(q, at, []) for q in asked for at in (600, 1200)])


def with_another_pod(title, every, before):
    """What the next pod of the exporter, or of RabbitMQ, has from the second scrape on after `before` has ended: Kafka's offsets go on, and RabbitMQ counts from 0."""
    n, after = 600 // every, {}
    for k, v in before.items():
        if any(w in k for w in ("audit", "orders-old", "mail-old", "/test")):
            continue
        start, step = re.match(r"(-?[\d.]+)(?:\+([\d.]+))?x", v).groups()
        goes_on = title == "Kafka" or not step
        after[k.replace("k2csk", "new12").replace("10.244.0.35", "10.244.0.77")] = (
            f"_x{n + 1} {(float(start) + (n + 2) * float(step or 0)) * goes_on}+{step or 0}x{n}")
    return after


@pytest.mark.parametrize("title,number", [("Kafka", 0), ("Kafka", 1), ("RabbitMQ", 0)])
def test_with_victoriametrics_the_other_line_does_not_count_a_replaced_pod_twice(tmp_path, title, number):
    """After ten minutes the exporter, or RabbitMQ, gets another pod. 100 messages arrive in a second, two whole partitions for a pod. The page's query for
    Prometheus and the one with the page's other line, both on VictoriaMetrics' own engine."""
    queries, every, _ = queue_queries(title)
    lines = [re.sub(r"\s+", " ", b).strip() for b in re.findall(r"^```promql\n(.*?)^```$", section(WORKERS, "## With VictoriaMetrics"), re.M | re.S)]
    other, query = lines[title == "RabbitMQ"], queries[number]
    plain, factor = re.fullmatch(r"(\(?sum\(rate\([^\[]*\[2m\]\)) (\* clamp_max\(lifetime\([^\[]*\[2m\]\) / (?:\d+), 1\))\)", other).groups()
    assert query.count(plain + ")") == 1 and int(re.search(r"/ (\d+), 1", factor)[1]) == 120 - every
    before = queue_series(title, every, 100, {}, minutes=10)
    after = with_another_pod(title, every, before)
    twice, right = (240, 120) if (title, number) == ("Kafka", 0) else (200, 100)
    asked = [(f"round({query}, 0.1)", at, [twice]) for at in (600 + 2 * every, 600 + 3 * every)]
    asked += [(f"round({query.replace(plain + ')', other)}, 0.1)", at, [right]) for at in range(600, 901, every)]
    vmalert(tmp_path, every, before | after, asked)


@pytest.mark.parametrize("tool", [promtool, vmalert], ids=["prometheus", "victoriametrics"])
def test_the_query_for_few_partitions_asks_for_so_many_pods_that_the_busiest_one_can_do_its_part(tmp_path, tool):
    """A pod takes whole partitions. With n pods the busiest one has PARTITIONS / n of them, rounded up."""
    (query, plain), every, gone_in = queue_queries("Kafka")
    whole = str(PARTITIONS * PER_WORKER)
    assert re.findall(r"\b\d{3}\b", query).count(whole) == 2 and re.sub(r"\s+", " ", plain).split(" and ")[0] in re.sub(r"\s+", " ", query)
    pods = lambda rate: math.ceil(rate / PER_WORKER - 1e-9)
    for arrive in (0, 1, 19, 20, 21, 59, 60, 61, 79, 80, 81, 119, 120, 121, 160, 239, 240, 300):
        busiest = lambda n: math.ceil(PARTITIONS / n) * arrive / PARTITIONS
        enough = next((n for n in range(1, PARTITIONS) if busiest(n) <= PER_WORKER), PARTITIONS) if arrive else 0
        rate = 0 if arrive == 0 else PARTITIONS * PER_WORKER / max(0.5, PARTITIONS * PER_WORKER // arrive)
        # The formula itself: not a pod too few, and none too many. Beyond what all partitions can take it asks for more than there are, and ScalingLimited says so.
        assert pods(rate) == (enough if arrive <= PARTITIONS * PER_WORKER else 2 * PARTITIONS), (arrive, rate)
        if arrive == 0 or PARTITIONS * PER_WORKER % arrive:                    # on the edge between two counts the last digit of a sum decides
            tool(tmp_path, every, queue_series("Kafka", every, arrive, {}), [(f"round({query}, 0.01)", 600, [round(rate, 2)]), (query, 1200 + 4 * every, [])])
    # Long work: a constant that is rounded to 0 asks for no pods at all, and one that is rounded up for one pod too many.
    text = " ".join(section(WORKERS, "## Kafka").split())
    seldom, small = re.search(r"never to 0: with one message in ten minutes \(([\d.]+) per second\) it is ([\d.]+)\.", text).groups()
    assert f"it is {PARTITIONS} x {PER_WORKER}. Never round it up: {PARTITIONS} x 20.7 is {int(PARTITIONS * 20.7)}." in text
    assert 0.99 * PARTITIONS / 600 < float(small) <= PARTITIONS * float(seldom) <= PARTITIONS / 600
    tool(tmp_path, every, queue_series("Kafka", every, 0, {p: 250 for p in range(PARTITIONS)}), [(f"round({query.replace(whole, small)}, 0.0001)", 600, [2 * float(small)])])


@pytest.mark.parametrize("tool", [promtool, vmalert], ids=["prometheus", "victoriametrics"])
def test_the_lines_for_messages_with_keys_ask_for_enough_pods_for_the_busiest_partition(tmp_path, tool):
    (query, _), every, gone_in = queue_queries("Kafka")
    busiest, lines = [re.sub(r"\s+", " ", b).strip() for b in re.findall(r"^```promql\n(.*?)^```$", section(WORKERS, "### When your case is another one"), re.M | re.S)]
    middle = re.search(r"(?<=/ \( ).*(?= \)\), 0.5\))", query)[0]
    other = query.replace(middle, lines)
    assert middle.startswith("sum(rate(") and middle.endswith(f"/ {gone_in}") and other.count(lines) == 1 and lines.startswith(f"{PARTITIONS} * max(sum by (partition) (rate(")
    for each, waits in (([9] + [3.5] * 11, {}), ([19] + [1] * 11, {}), ([5] * 12, {3: 900}), ([3] * 12, {})):
        most = max(a + waits.get(p, 0) / gone_in for p, a in enumerate(each))
        rate = PARTITIONS * PER_WORKER / (PER_WORKER // most)
        a_pod = math.ceil(PARTITIONS / math.ceil(rate / PER_WORKER - 1e-9))    # the most partitions that one pod gets
        assert a_pod * most <= PER_WORKER                                      # also when its partitions are all as busy as the busiest
        tool(tmp_path, every, queue_series("Kafka", every, dict(enumerate(each)), waits),
             [(f"round({other}, 0.01)", 600, [round(rate, 2)]), (f"round({busiest}, 0.01)", 600, [max(each)]), (other, 1200 + 4 * every, [])])
    # Another pod of the exporter has series of its own, so for two minutes there are two of each partition. That is no error, and with the factor for VictoriaMetrics no jump.
    factor = re.search(r"\* clamp_max\(lifetime\([^\[]*\[2m\]\) / \d+, 1\)", section(WORKERS, "## With VictoriaMetrics"))[0]
    counter = 'rate(kafka_topic_partition_current_offset{topic="orders"}[2m])'
    assert lines.count(counter) == 1
    before = queue_series("Kafka", every, dict(enumerate([9] + [3.5] * 11)), {}, minutes=10)
    tool(tmp_path, every, before | with_another_pod("Kafka", every, before),
         [(f"count(({other.replace(counter, counter + ' ' + factor) if tool is vmalert else other}) <= 120)", at, [1]) for at in range(600, 901, every)])


@pytest.mark.parametrize("tool", [promtool, vmalert], ids=["prometheus", "victoriametrics"])
@pytest.mark.parametrize("title", ["Kafka", "RabbitMQ"])
def test_the_alert_finds_a_backlog_that_stays(tmp_path, tool, title):
    """Each partition finishes 5 messages a second, or one of them nothing; RabbitMQ's consumers finish 60 together, or nothing."""
    alerts = [re.sub(r"\s+", " ", b).strip() for b in re.findall(r"^```promql\n(.*?)^```$", section(WORKERS, "## An alert for a backlog that stays"), re.M | re.S)]
    alert, every = alerts[title == "RabbitMQ"], queue_queries(title)[1]
    n, stuck, idle = 1200 // every, 0, None
    for speed, waits, raised in ((5, {}, False), (5, {3: 2900}, False), (5, {3: 3100}, True), (stuck, {3: 10}, True), (stuck, {}, False), (idle, {3: 10}, title == "RabbitMQ")):
        series = queue_series(title, every, 60, waits if title == "Kafka" else {p: 12 * w for p, w in waits.items()})
        for p in range(PARTITIONS if title == "Kafka" else 1):
            name = (f'kafka_consumergroup_current_offset{{consumergroup="billing",{EXPORTER},partition="{p}",topic="orders"}}' if title == "Kafka" else
                    f'rabbitmq_detailed_queue_messages_acked_total{{{BROKER},queue="mail",vhost="/"}}')
            if speed is not None:
                series[name] = f"1000+{(speed if p == 3 or title == 'RabbitMQ' else 5) * (1 if title == 'Kafka' else 12) * every}x{n}"
        tool(tmp_path, every, series, [(f"count({alert})", 900, [1] if raised else [])])
    before = queue_series(title, every, 60, {3: 3100 * (1 if title == "Kafka" else 12)}, minutes=10)
    name = "kafka_consumergroup_current_offset{" if title == "Kafka" else "rabbitmq_detailed_queue_messages_acked_total{"
    before |= {re.sub(r"^kafka_consumergroup_lag\{|^rabbitmq_detailed_queue_messages\{", name, k): f"1000+{(5 if title == 'Kafka' else 60) * every}x{600 // every} stale"
               for k in before if k.startswith(("kafka_consumergroup_lag{", "rabbitmq_detailed_queue_messages{"))}
    tool(tmp_path, every, before | with_another_pod(title, every, before), [(f"count({alert} / 2)", at, [1]) for at in (600, 1200)] + [
        (f"count({alert.replace('> 600', '> 250')})", at, [1]) for at in range(600 + 2 * every, 901, every)])       # no error, and with VictoriaMetrics half the time for a minute


# --- the CPU that an application uses ------------------------------------------------------------------------------------
# docs/cpu.md. The labels are those of a kubelet and of kube-state-metrics in a real cluster (kind, 2026-12-30).

CPU_PAGE = DOCS / "cpu.md"
CADVISOR = 'cpu="total",endpoint="https-metrics",instance="172.18.0.3:10250",job="kubelet",metrics_path="/metrics/cadvisor",namespace="shop",node="n1"'
RESOURCE = 'instance="n1",job="kubelet",metrics_path="/metrics/resource",namespace="shop"'      # the second address that the chart of VictoriaMetrics reads


def cpu_autoscaler():
    """The page's autoscaler, and what it has for a query of the user's own."""
    short, own = (yaml.safe_load(b) for b in re.findall(r"^```yaml\n(.*?)^```$", CPU_PAGE.read_text(), re.M | re.S))
    return short["spec"], own["metrics"]["requests"]


def cpu_query(asked=""):
    """The query of the operator for spec.metrics.cpu, as the page writes it (cpu_target_test.go compares the page with the code), or another one that is asked with its abbreviations."""
    query, words = re.findall(r"^```\n(.*?)^```$", section(CPU_PAGE, "## What it stands for"), re.M | re.S)
    query = asked or query
    for word, means in (line.split(" = ", 1) for line in words.strip().splitlines()):
        query = query.replace(word, means)
    return " ".join(query.split())


def cpu_series(name, cores, burns=0.0, start=0, ready_after=0, stop=10**9, total=1800, every=15, states=1, again=None, unseen=False, addresses=1, out=lambda t: False, lost=10**9,
               unread=10**9, unknown=10**9):
    """The counters of one pod: it begins at `start`, burns `burns` cores until it is ready, then uses `cores` (or cores(t)), and ends at `stop`. Its containers can
    start `again`. cAdvisor counts two containers, the pause container and the whole pod; kube-state-metrics runs `states` times, and with `unseen` its
    first read of the pod came when that was ready. With two `addresses` the store has the counters of the containers from /metrics/resource, too. While out(t) it
    is not Ready, and works on. Its node is `lost`: nobody can measure it from then on, and 45 seconds later it is not Ready. From `unread` on the store gets no CPU
    of it, and from `unknown` on not whether it is Ready, and it works on."""
    cpu, ready, used, began = [], [], 0.0, start
    for t in range(0, total + 1, every):
        if not start <= t <= stop:
            cpu.append("stale" if stop < t <= stop + every else "_"), ready.append(cpu[-1])
            continue
        if t == again:
            used, began = 0.0, again
        up = t >= began + ready_after or again is not None and t < again
        cpu.append(used if t < lost else "_"), ready.append(("0" if out(t) or t >= lost + 45 else "1") if up else "_" if unseen else "0")
        used += every * (burns if not up else cores(t) if callable(cores) else cores)
        for values, end in ((cpu, unread), (ready, unknown)):
            if t >= end:
                values[-1] = "stale" if t < end + every else "_"
    parts = {f'container="web",{CADVISOR}': 0.75, f'container="proxy",{CADVISOR}': 0.25, CADVISOR: 1, f'image="registry.k8s.io/pause:3.10",{CADVISOR}': 0.001}
    if addresses == 2:
        parts |= {f'container="{c}",{RESOURCE}': part for c, part in (("web", 0.75), ("proxy", 0.25))}
    out = {f'container_cpu_usage_seconds_total{{{labels},pod="{name}"}}': " ".join(v if isinstance(v, str) else f"{part * v:.4f}" for v in cpu)
           for labels, part in parts.items()}
    for k in range(states):
        where = f'container="kube-state-metrics",endpoint="http",instance="10.244.0.{7 + k}:8080",job="kube-state-metrics",namespace="shop",pod="{name}"'
        out[f'kube_pod_status_ready{{condition="true",{where}}}'] = " ".join(ready)
        out[f'kube_pod_status_ready{{condition="false",{where}}}'] = " ".join({"1": "0", "0": "1"}.get(r, r) for r in ready)
    return out


PODS = [f"web-64f587d556-{p}" for p in ("gjnlq", "glsq8", "l2l66", "7lvlv")]


def cpu_cases(what):
    """Four pods with 0.2 cores each and one event at 600 seconds, and what the query has to say at which second: the highest of five minutes, so a pod that ends,
    or starts again, is missed only after that time, and then the others have its load."""
    series, asked = {}, [(at, 0.8) for at in (300, 600, 900, 1500)]
    more, one = {}, PODS[0]
    if what == "an overload":                                                 # all have too much to do: of each minute they are Ready for half, each at another time
        more = {p: dict(cores=lambda t: 0.2 if t < 600 else 0.5, out=lambda t, k=k: t >= 600 and (t + 15 * k) % 60 >= 30) for k, p in enumerate(PODS)}
        asked = [(600, 0.8)] + [(at, 2.0) for at in range(720, 1801, 60)]
    elif what == "a pod that is not Ready for twenty minutes":               # and works on: an HPA counts it, too
        more = {one: dict(out=lambda t: 600 <= t)}
        asked = [(at, 0.8) for at in range(600, 1801, 60)]
    elif what == "a node that is lost":                                       # two pods were there, and the others get their load when Kubernetes notices it
        more = {p: dict(lost=600) if k < 2 else dict(cores=lambda t: 0.2 if t < 645 else 0.4) for k, p in enumerate(PODS)}
        asked = [(at, 0.8) for at in range(600, 1801, 60)]
    elif what == "a pod that ends":
        more = {one: dict(stop=600)}
    elif what.startswith("three of four"):                                    # one pod cannot stand for the three others, nor be all that there are: no answer when the last whole look is five minutes old
        more = {p: {"unread" if "CPU" in what else "unknown": 600} for p in PODS[1:]}
        asked = [(at, 0.8) for at in (300, 600, 720, 840)] + [(at, None) for at in range(1020, 1801, 60)]
    elif what.startswith("one of four"):                                      # the others stand for its CPU, and without its readiness it does not count
        more = {one: {"unread" if "CPU" in what else "unknown": 600}}
        asked = [(at, 0.8) for at in (300, 600, 720, 840)] + [(at, 0.8 if "CPU" in what else 0.6) for at in range(1020, 1801, 60)]
    for p in PODS:
        series |= cpu_series(p, **{"cores": 0.2, "states": 2 if what.startswith("kube-state") else 1, "addresses": 2 if what.startswith("two addresses") else 1, **more.get(p, {})})
    if what == "neighbours":                                                  # a Deployment, two DaemonSets, a Job and a CronJob whose names begin like this one's
        for p in ("web-api-6cfd6fcdc7-99cqp", "web-agent-wgv9n", "web-db-tvmpr", "web-migrate-m95rr", "web-29783520-x7k2p", "web-0"):
            series |= cpu_series(p, 0.9)
    elif what.startswith("a pod that starts"):                                # ready after 40 seconds in which it burned 40 core-seconds; `unseen`: the first read of it found it ready
        series |= cpu_series("web-64f587d556-zzzzz", 0.2, burns=1.0, start=600, ready_after=40, unseen=what.endswith("unseen"))
        asked = [(600, 0.8), (660, 0.8), (720, 0.8), (780, 1.0), (1500, 1.0)]
    elif what == "a container that starts again":                             # it was ready two minutes ago, and then it burned for 40 seconds: this counts, as for an HPA
        series |= cpu_series(one, 0.2, burns=1.0, ready_after=40, again=600)
        asked = [(600, 0.8), (1080, 0.8), (1500, 0.8)]
    elif what == "a pod that ends":
        asked = [(600, 0.8), (840, 0.8), (900, 0.6), (1500, 0.6)]
    elif what == "a release that does not start":                             # its three pods are there and not Ready, and nobody can measure them: they have no image
        for p in ("bcdfg", "hjklm", "npqrs"):
            series |= {k: v for k, v in cpu_series(f"web-7bdf4c99d8-{p}", 0.2, start=600, ready_after=10**9).items() if "kube_pod" in k}
    elif what == "no kube-state-metrics":
        series, asked = {k: v for k, v in series.items() if "kube_pod" not in k}, [(600, None), (900, None)]
    elif what.startswith("a kubelet"):                                        # that pod is taken for as busy as the others
        series = {k: v for k, v in series.items() if not ("cpu_usage" in k and PODS[0] in k)}
    return series, asked


CPU_CASES = ["four pods", "kube-state-metrics twice", "two addresses of a kubelet", "neighbours", "a pod that starts", "a pod that starts unseen",
             "a container that starts again", "a pod that ends", "no kube-state-metrics", "a kubelet that cannot be read", "an overload", "a pod that is not Ready for twenty minutes",
             "a node that is lost", "a release that does not start", "three of four pods without CPU", "three of four pods without readiness", "one of four pods without CPU", "one of four pods without readiness"]
ENGINES = pytest.mark.parametrize("tool", [promtool, vmalert], ids=["prometheus", "victoriametrics"])      # asked at full minutes only: promtool has the samples of these


def cores(query, asked):
    return [(f"round({query}, 0.01)", at, [] if v is None else [round(v, 3)]) for at, v in asked]


@ENGINES
@pytest.mark.parametrize("what", CPU_CASES)
def test_the_query_for_the_cpu(tmp_path, tool, what):
    series, asked = cpu_cases(what)
    tool(tmp_path, 15, series, cores(cpu_query(), asked) + [(cpu_query(), 1800 + 120, [])])               # the store got the last sample at 1800


@ENGINES
def test_the_query_for_the_cpu_during_a_release_that_replaces_the_pods_one_by_one(tmp_path, tool):
    """One a minute: each new pod is Ready after 45 seconds of a start that burns, and then an old one ends. Eight pods serve all the time, and three of them have
    been Ready for less than two minutes."""
    series = {}
    for k in range(8):
        series |= cpu_series(f"web-64f587d556-{'bcdfghjk'[k]}lnpq", 0.2, stop=630 + 60 * k) | cpu_series(f"web-7bdf4c99d8-{'bcdfghjk'[k]}lnpq", 0.2, burns=0.5, start=600 + 60 * k, ready_after=45)
    tool(tmp_path, 15, series, cores(cpu_query(), [(at, 1.6) for at in range(300, 1801, 60)]))


def told_to_end(name, at, stop, total=1800, every=15):
    """What kube-state-metrics says of a pod from the moment at which it is told to end until it is gone."""
    said = " ".join("_" if t < at or t > stop + every else "stale" if t > stop else str(1798000000 + at + 30) for t in range(0, total + 1, every))
    return {f'kube_pod_deletion_timestamp{{job="kube-state-metrics",namespace="shop",pod="{name}"}}': said}


@ENGINES
def test_the_query_for_the_cpu_while_a_pod_is_told_to_end(tmp_path, tool):
    """One of three pods is told to end, for example because its node is drained. For 75 seconds it is still Ready and has nothing to do, and 15 seconds after it is gone another one is Ready. Until
    then two pods do the work of three: whoever counts the one that ends beside them has half of the load too much, and for five minutes."""
    series = cpu_series(PODS[0], lambda t: 0.2 if t < 570 else 0, stop=645) | told_to_end(PODS[0], 570, 645) | cpu_series(PODS[3], 0.2, start=585, ready_after=75)
    for p in PODS[1:3]:
        series |= cpu_series(p, lambda t: 0.3 if 570 <= t < 660 else 0.2)
    tool(tmp_path, 15, series, cores(cpu_query(), [(at, 0.6) for at in range(300, 1801, 60)]))


@ENGINES
def test_the_query_for_the_cpu_after_new_pods_while_each_connection_stays_where_it_is(tmp_path, tool):
    """Two pods become four at an even load, and the new ones, which are Ready at 615, have nothing to do: with open connections, a load balancer that starts late or a canary for a few. Whoever
    counts them half a minute before they are in the mean has twice the load, and for five minutes."""
    series = reduce(operator.or_, (cpu_series(p, 0.2) for p in PODS[:2])) | reduce(operator.or_, (cpu_series(p, 0.0, burns=0.5, start=585, ready_after=30) for p in PODS[2:]))
    tool(tmp_path, 15, series, cores(cpu_query(), [(at, 0.4) for at in range(300, 1801, 60)]))


@ENGINES
@pytest.mark.parametrize("every", [10, 15, 30, 60])
def test_the_query_for_the_cpu_sees_a_sudden_load_in_time(tmp_path, tool, every):
    """Whatever the time between two reads is: at a constant load the number is right, and it has the whole of a load that doubles after a minute. With
    seldom reads VictoriaMetrics needs a second one, because it begins with the sample before the range."""
    series = reduce(operator.or_, (cpu_series(p, lambda t: 0.2 if t < 600 else 0.4, every=every, total=1500) for p in PODS))
    seen = 720 if tool is vmalert and every > 20 else 660
    tool(tmp_path, every, series, cores(cpu_query(), [(at, 0.8) for at in range(300, 601, 60)] + [(at, 1.6) for at in range(seen, 1501, 60)]))


def test_the_query_for_the_cpu_looks_twice_a_minute(tmp_path):
    """The operator asks at any second, and the looks are at full and half minutes. (promtool has only the samples up to the last full minute.)"""
    series = reduce(operator.or_, (cpu_series(p, lambda t: 0.2 if t < 630 else 0.4, total=900) for p in PODS))
    vmalert(tmp_path, 15, series, cores(cpu_query(), [(660, 1.2), (690, 1.6), (900, 1.6)]))


@ENGINES
def test_the_query_for_the_cpu_with_reads_every_30_seconds_that_keep_the_kubelets_times(tmp_path, tool):
    """The kubelet looks at a container every 10 to 20 seconds and gives that time with the value: here 20 and 40 seconds lie between two samples in turn, for
    two pods at other times than for the others. From two samples in a minute Prometheus' rate() would be a sixth too low."""
    series = {}
    for k, p in enumerate(PODS):
        for name, values in cpu_series(p, 0.2, every=10).items():
            keep = {(30 * (k % 2)) % 60, (30 * (k % 2) + 20) % 60}
            series[name] = " ".join(v if "status_ready" in name or 10 * i % 60 in keep else "_" for i, v in enumerate(values.split()))
    tool(tmp_path, 10, series, [(f"abs(({cpu_query()}) / 0.8 - 1) < bool 0.03", at, [1]) for at in range(420, 1801, 60)])


@ENGINES
def test_the_query_for_the_cpu_in_an_overload_with_a_pod_that_nobody_can_measure(tmp_path, tool):
    """Eight pods have too much to do, and of each minute they are Ready for half, each at another time. The CPU of one of them cannot be read: the others stand for it."""
    series = reduce(operator.or_, (cpu_series(f"web-64f587d556-{'bcdfghjk'[k]}lnpq", lambda t: 0.2 if t < 600 else 0.5, out=lambda t, k=k: t >= 600 and (t + 15 * k) % 60 >= 30,
                                              unread=600 if k == 0 else 10**9) for k in range(8)))
    tool(tmp_path, 15, series, cores(cpu_query(), [(600, 1.6)] + [(at, 4.0) for at in range(720, 1801, 60)]))


@ENGINES
@pytest.mark.parametrize("missing", ["unread", "unknown"])
def test_the_query_for_the_cpu_holds_with_one_of_three_pods_missing(tmp_path, tool, missing):
    """As the page says it: of three pods one is already too many, and of four it is not (cpu_cases)."""
    assert "With three pods or fewer, one that is missing is already too many: then there is no answer" in " ".join(CPU_PAGE.read_text().split())
    series = reduce(operator.or_, (cpu_series(p, 0.2, **({missing: 600} if k == 0 else {})) for k, p in enumerate(PODS[:3])))
    tool(tmp_path, 15, series, cores(cpu_query(), [(600, 0.6)] + [(at, None) for at in range(1020, 1801, 60)]))


@ENGINES
@pytest.mark.parametrize("missing", ["unread", "unknown"])
def test_the_query_for_the_cpu_counts_the_pods_that_are_missing_and_not_their_series(tmp_path, tool, missing):
    """One of three pods is missing, and the two others have twice as many series: their CPU comes from two addresses, and kube-state-metrics runs twice for them. It is one of three all the same."""
    series = reduce(operator.or_, (cpu_series(p, 0.2, **({missing: 600} if k == 0 else {"addresses": 2, "states": 2})) for k, p in enumerate(PODS[:3])))
    tool(tmp_path, 15, series, cores(cpu_query(), [(600, 0.6)] + [(at, None) for at in range(1020, 1801, 60)]))


@ENGINES
@pytest.mark.parametrize("missing,others", [("unread", 0.8), ("unknown", 0.6)])
def test_the_query_for_the_cpu_goes_on_without_one_of_four_pods_whose_series_come_twice(tmp_path, tool, missing, others):
    """The other way round: the missing pod is the one with twice as many series. It is one of four, and the look counts: without its CPU the three others stand for it, and without its state it is left out."""
    series = reduce(operator.or_, (cpu_series(p, 0.2, **({missing: 600, "addresses": 2, "states": 2} if k == 0 else {})) for k, p in enumerate(PODS[:4])))
    tool(tmp_path, 15, series, cores(cpu_query(), [(600, 0.8)] + [(at, others) for at in range(1020, 1801, 60)]))


def once_a_minute(series, seconds):
    """What a store has of a counter that it reads once a minute, each pod at its own second, and of the states that it reads every 30 seconds (from series with a sample every 10)."""
    keep = lambda name, i: i % 3 == 0 if "status_ready" in name else 10 * i % 60 == seconds[re.search('pod="(.*?)"', name)[1]]                    # noqa: E731
    return {name: " ".join(v if keep(name, i) else "stale" if v == "stale" else "_" for i, v in enumerate(values.split())) for name, values in series.items()}


@ENGINES
def test_the_query_for_the_cpu_with_reads_once_a_minute(tmp_path, tool):
    """At any look one of these two pods was read 50 seconds ago, and no pod is missing for that."""
    pair = PODS[:2]
    series = reduce(operator.or_, (cpu_series(p, 0.2, every=10) for p in pair))
    tool(tmp_path, 10, once_a_minute(series, dict(zip(pair, (10, 40)))), [(f"abs(({cpu_query()}) / 0.4 - 1) < bool 0.05", at, [1]) for at in range(420, 1801, 60)])


@ENGINES
@pytest.mark.parametrize("seldom,reads", [(0, 40), (1, 10), (3, 10)])
def test_the_check_asks_how_often_the_store_reads_the_pod_that_it_reads_least(tmp_path, tool, seldom, reads):
    """The kubelets of some nodes can be read more seldom than the others. The number is wrong with these already, so the check's question (check.go) is about them."""
    question = cpu_query(re.search(r'pod\.in\("(min\(max by \(pod\).*?)"\)', (ROOT / "k8s-operator/controllers/check.go").read_text())[1])
    series = {}
    for k, p in enumerate(PODS[:3]):
        for name, values in cpu_series(p, 0.2, addresses=2).items():
            series[name] = " ".join(v if k >= seldom or i % 4 == k else "_" for i, v in enumerate(values.split()))
    tool(tmp_path, 15, series, [(f"abs(({question}) - {reads}) <= bool 1", at, [1]) for at in range(900, 1801, 60)])


def test_the_patterns_for_names_that_are_too_long():
    """The page has one for a blue-green Rollout whose versions could look alike, and one for a name of which nothing of the hash is left. Kubernetes cuts "<name>-<hash>-" at 58 characters."""
    pod = lambda name, digits: f"{name}-{digits}-"[:58] + "x7k2p"                                                                                      # noqa: E731
    rollout, longer = re.findall(r'^\| more than \d+ characters.*?\| `"(.*?)"`', CPU_PAGE.read_text(), re.M)
    for n in range(48, 64):
        name, digits = ("shop-front-" * 6)[:n].rstrip("-").ljust(n, "w"), ("64f587d556", "7bdf4c99d", "5c8d6f77", "bf4d99")
        for pattern in ([rollout] if n <= 53 else []) + ([longer] if n > 53 else []):
            mine = re.compile(pattern.replace("<name>", re.escape(name)).replace("<first 53 characters of the name>", re.escape(name[:53])))
            assert all(mine.fullmatch(pod(name, d)) for d in digits), (n, pattern)
            if pattern == rollout:
                assert not [x for x in ("-api", "-db", "-cdc", "-preview", "-backend") for d in digits if mine.fullmatch(pod(name + x, d))], n


@ENGINES
def test_the_query_for_the_cpu_in_an_overload_with_reads_once_a_minute(tmp_path, tool):
    """Four pods have too much to do, and of each minute they are Ready for half, each at another time. The CPU of a pod that is not Ready just now was read up to a minute ago, and it counts."""
    series = reduce(operator.or_, (cpu_series(p, lambda t: 0.2 if t < 600 else 0.5, every=10, out=lambda t, k=k: t >= 600 and (t + 15 * k) % 60 >= 30) for k, p in enumerate(PODS)))
    tool(tmp_path, 10, once_a_minute(series, dict(zip(PODS, (20, 40, 50, 10)))), [(f"abs(({cpu_query()}) / 2 - 1) < bool 0.05", at, [1]) for at in range(780, 1801, 60)])


@ENGINES
def test_the_query_for_the_cpu_misses_no_lost_state_with_reads_once_a_minute(tmp_path, tool):
    """The two pods whose readiness is lost are read at another second than the two others: at every second look only these were read a short time ago."""
    series = reduce(operator.or_, (cpu_series(p, 0.2, every=10, unknown=600 if k < 2 else 10**9) for k, p in enumerate(PODS)))
    asked = [(f"abs(({cpu_query()}) / 0.8 - 1) < bool 0.05", 600, [1])] + [(cpu_query(), at, []) for at in range(1020, 1801, 60)]
    tool(tmp_path, 10, once_a_minute(series, dict(zip(PODS, (10, 10, 40, 40)))), asked)


@ENGINES
@pytest.mark.parametrize("every,enough", [(10, True), (15, True), (30, True), (60, False)])
def test_the_question_of_the_check_how_often_the_cpu_is_read(tmp_path, tool, every, enough):
    """It goes by pods that are ten minutes old and still there. After a release there is none of them for ten minutes, so there is no answer, and nobody is told to read more often."""
    code = (DOCS.parent / "k8s-operator" / "controllers" / "check.go").read_text()
    question = cpu_query(re.search(r'pod\.in\("(min\(max by \(pod\).*?)"\)', code)[1])
    bar = int(re.search(r"readsOfCPU = (\d+)", code)[1])
    released = 600 // every * every
    series = {}
    for k in range(4):                                                        # one after the other: a new one is Ready after 45 seconds, and then an old one ends
        series |= cpu_series(PODS[k], 0.2, stop=released + 60 * (k + 1), total=2400, every=every) | cpu_series(
            f"web-7bdf4c99d8-{'bcdf'[k]}lnpq", 0.2, burns=0.5, start=released + 60 * k, ready_after=45, total=2400, every=every)
    gone = released + 240 + 2 * every + 120                                   # from here on nobody counts an old one
    first = -(-(released + 600 + every) // 60) * 60                           # and from here on one of the new ones is old enough
    tool(tmp_path, every, series, [(f"({question}) < bool {bar}", at, [0 if enough else 1]) for at in (*range(600, released + 1, 60), *range(first + 120, 2401, 60))] +
         [(f"({question}) < {bar}", at, []) for at in range(600, 2401, 60) if enough] + [(question, at, []) for at in range(-(-gone // 60) * 60, released + 600, 60)])


def cpu_changed(query, case):
    """The query after the command that the table "When the query needs a change" has for the case."""
    rows = re.findall(r"^\| ([^|]+?) \| ([^|]+?) \| ([^|]+?) \|$", section(CPU_PAGE, "## When the query needs a change"), re.M)
    (command,) = [re.fullmatch("`(.*)`", sed)[1] for what, sed, _ in rows if case in what]
    return subprocess.run(["sed", command], input=query, capture_output=True, text=True, check=True).stdout


@ENGINES
def test_the_changes_that_the_page_has_for_the_query(tmp_path, tool):
    """One container of two, which has three quarters of the CPU; another cluster with a Deployment of the same name."""
    query = cpu_query()
    here = reduce(operator.or_, (cpu_series(p, 0.2) for p in PODS))
    web = cpu_changed(query, "one container")
    assert query.count('container!=""') == web.count('container="web"') > 0 and 'container!=""' not in web
    tool(tmp_path, 15, here, cores(web, [(at, 0.6) for at in (600, 1500)]))
    mine = cpu_changed(query, "several clusters")
    assert mine.count('{cluster="one",') == query.count("{") - 2 * query.count("{6,10}") > 0                                # each metric's name, and not the two numbers in a pattern
    there = reduce(operator.or_, (cpu_series(p.replace("64f587d556", "7bdf4c99d8"), 0.5) for p in PODS))
    both = {k.replace("{", '{cluster="one",', 1): v for k, v in here.items()} | {k.replace("{", '{cluster="two",', 1): v for k, v in there.items()}
    tool(tmp_path, 15, both, cores(mine, [(600, 0.8), (1500, 0.8)]) + cores(query, [(600, 2.8)]))


def test_the_numbers_of_the_page_for_the_cpu():
    short, own = cpu_autoscaler()
    text = " ".join(CPU_PAGE.read_text().split())
    millis = lambda v: int(v.removesuffix("m"))
    ask, each = re.search(r"With a request of (\w+) that is (\w+) here", text).groups()
    target = short["metrics"]["cpu"]["targetPercent"]
    assert short["metrics"] == {"cpu": {"targetPercent": target}} and millis(each) * 100 == millis(ask) * target
    assert own["capacityPerReplica"] == each and f"with the capacity beside it, {ask} x {target} % here" in text and f"in place of `cpu: {{targetPercent: {target}}}`" in text
    jumps = re.findall(r"^\| (\d+m) \| (\d+m) \| ([\d.]+) times \|$", CPU_PAGE.read_text(), re.M)
    assert len(jumps) == 3 and all(a == ask and f"{millis(limit) / millis(each):.1f}" == times for a, limit, times in jumps)


def pod(name, every, phase, end, rate, start=0, stop=10**9, lost=None):
    """The counter of one pod, scraped every so many seconds, on a grid of 5 seconds; `lost`: the moment of a failed scrape."""
    count, out = 0, []
    for at in range(0, end + 1, 5):
        count += 5 * rate(at) if start <= at < stop else 0
        out.append("stale" if at == stop else str(count) if start <= at < stop and at % every == phase and at != lost else "_")
    return {f'http_requests_total{{{LABELS},pod="{name}"}}': " ".join(out)}


def for_victoriametrics(every, range_, guard):
    """The page's query, with the two times and the number changed as the page says."""
    (query,) = [q for q in sample_queries(PAGE) if re.fullmatch(VICTORIAMETRICS, q)]
    m = re.fullmatch(VICTORIAMETRICS, query)
    return query.replace(f"[{m['range']}]", f"[{range_}s]").replace(f"[{m['guard']}]", f"[{guard}s]").replace(f"/ {m['covered']},", f"/ {range_ - every},")


# How often the pods are scraped, the range and the guard: the page's own, then those of its table, then the quickstart's.
SCRAPES = [(15, 120, 30), (15, 60, 30), (30, 120, 60), (60, 240, 120), (5, 60, 30)]


@pytest.mark.parametrize("every,range_,guard", SCRAPES)
def test_the_form_for_victoriametrics_is_the_rate_while_no_pod_starts_or_ends(tmp_path, every, range_, guard):
    """Exactly, at every moment, also while a failed scrape passes through the range. Too low would mean too few pods."""
    end, lost = 600 + 3 * range_, 600 + range_
    series = pod("a", every, 0, end, lambda at: 10, lost=lost) | pod("b", every, every - 5, end, lambda at: 2) | pod("c", every, 0, end, lambda at: 0)
    query, plain = for_victoriametrics(every, range_, guard), f"sum(rate(http_requests_total{{{LABELS}}}[{range_}s]))"
    vmalert(tmp_path, 5, series, [(q, at, [12]) for at in range(lost - range_, lost + 2 * range_, 5) for q in (query, plain)]
            + [(query, end + guard + 5, [])])                                 # and no answer when the store gets nothing any more


@pytest.mark.parametrize("every,range_,guard", SCRAPES)
@pytest.mark.parametrize("change", ["all replaced", "half removed", "twice as many"])
def test_the_form_for_victoriametrics_while_pods_come_and_go(tmp_path, change, every, range_, guard):
    """The traffic stays at 40 requests a second. The store's own rate reads up to twice as much when every pod is replaced."""
    at, end = 600, 600 + range_ + 60
    before, after = {"all replaced": (4, 4), "half removed": (4, 2), "twice as many": (2, 4)}[change]
    series = {}
    for k in range(4):
        phase = 5 * k % every
        if change == "all replaced":
            series |= pod(f"old{k}", every, phase, end, lambda t: 10, stop=at) | pod(f"new{k}", every, (phase + 5) % every, end, lambda t: 10, start=at)
        else:
            series |= pod(f"p{k}", every, phase, end, lambda t: 40 / (before if t < at else after), start=0 if k < before else at,
                          stop=10**9 if k < after else at)
    query, times = for_victoriametrics(every, range_, guard), range(at, end, 5)
    off = 0.1 if range_ >= 8 * every else 0.25
    vmalert(tmp_path, 5, series, [(f"abs(({query}) / 40 - 1) <= bool {off}", t, [1]) for t in times])
    if change == "all replaced":
        vmalert(tmp_path, 5, series, [(f"max_over_time((sum(rate(http_requests_total{{{LABELS}}}[{range_}s])) / 40)[{end - at}s:5s]) >= bool 1.9", end, [1])])


def test_what_the_reference_says_of_replayable_queries_is_true_for_victoriametrics(tmp_path):
    """The service asks for the past with a step of 60 s, the operator for now without one: VictoriaMetrics takes 5 minutes then."""
    said = re.search(r"^- A query that gives for a past time .*?\n\n", (DOCS / "configuration.md").read_text(), re.M | re.S)[0]
    same = ["sum(rate(x[2m])) and count(last_over_time(x[30s]))", "max_over_time(rate(x[1m])[30m:1m])"]
    other = ["rate(x)", "rate(x[5i])", "max_over_time(rate(x[1m])[30m])", "rate(x[1m] + y)"]
    assert [q for q in re.findall(r"`([^`]+)`", said) if "(" in q] == [same[0], *other] and "`[30m:1m]`" in said
    queries = same + [same[0].replace("]", "] offset 30s")] + other
    (tmp_path / "rules.yaml").write_text(json.dumps({"groups": [
        {"name": name, "interval": "1m", "params": params, "rules": [{"record": f"{name}{i}", "expr": f"sum({q})"} for i, q in enumerate(queries)]}
        for name, params in (("past", {"step": ["60s"], "max_lookback": ["5m"]}), ("live", {}))]}))
    (tmp_path / "t.yaml").write_text(json.dumps({"rule_files": ["rules.yaml"], "evaluation_interval": "1m", "tests": [{
        "interval": "15s", "input_series": [{"series": "x", "values": "0+10x248 3480+1000x3 6490+10x300"}, {"series": "y", "values": "0+1x560"}],     # a burst
        "metricsql_expr_test": [{"expr": f"max_over_time((abs(sum(past{i}) - sum(live{i})) > bool 0.000001)[40m:1m])", "eval_time": "90m",
                                 "exp_samples": [{"labels": "{}", "value": int(q in other)}]} for i, q in enumerate(queries)]}]}))
    if not shutil.which("vmalert-tool"):
        assert os.environ.get("PROMQL_ENGINES_REQUIRED") != "1", "vmalert-tool not found"
        pytest.skip("vmalert-tool not found")
    p = subprocess.run(["vmalert-tool", "unittest", "--files", str(tmp_path / "t.yaml")], capture_output=True, text=True, timeout=120)
    assert p.returncode == 0, p.stdout + p.stderr


# --- an HPA that stays ----------------------------------------------------------------------------------------------

def kept():
    """Section 8: KEDA's object, the rule of the Prometheus Adapter, and an HPA that reads what the rule serves."""
    of = {m.get("kind", "rules" if "rules" in m else None): m for m in manifests()}
    return of["ScaledObject"], of["rules"]["rules"]["external"][0], of["HorizontalPodAutoscaler"]


def count_query():
    (trigger,) = [t for t in kept()[0]["spec"]["triggers"] if t["type"] == "prometheus"]
    return trigger["metadata"]


def test_an_hpa_that_stays_scales_the_deployment_of_the_page_within_its_bounds():
    pa, (scaled, _, hpa) = autoscaler(), kept()
    want = (pa["metadata"]["namespace"], pa["spec"]["targetDeployment"]["name"], pa["spec"]["minReplicas"], pa["spec"]["maxReplicas"])
    assert (scaled["metadata"]["namespace"], scaled["spec"]["scaleTargetRef"]["name"], scaled["spec"]["minReplicaCount"], scaled["spec"]["maxReplicaCount"]) == want
    assert (hpa["metadata"]["namespace"], hpa["spec"]["scaleTargetRef"]["name"], hpa["spec"]["minReplicas"], hpa["spec"]["maxReplicas"]) == want
    assert len(scaled["spec"]["triggers"]) == len(hpa["spec"]["metrics"]) == 2      # what the reader has, and the count


def test_an_hpa_that_stays_reads_the_count_and_takes_nothing_for_nothing():
    """The same question through KEDA and through the adapter: the calculated count, of the page's autoscaler, while it is fresh."""
    pa, (_, rule, hpa), trigger = autoscaler(), kept(), count_query()
    assert (trigger["threshold"], trigger["ignoreNullValues"]) == ("1", "false")
    (metric,) = [m["external"] for m in hpa["spec"]["metrics"] if m["type"] == "External"]
    assert metric["target"] == {"type": "AverageValue", "averageValue": "1"}
    series, label = re.fullmatch(r'(\w+)\{(\w+)!=""\}', rule["seriesQuery"]).groups()
    assert metric["metric"] == {"name": series, "selector": {"matchLabels": {label: pa["metadata"]["name"]}}}
    matchers = f'namespace="{pa["metadata"]["namespace"]}",{label}="{pa["metadata"]["name"]}"'
    served = rule["metricsQuery"].replace("<<.Series>>", series).replace("<<.LabelMatchers>>", matchers)
    assert served == trigger["query"].replace("max(", f"max by ({label}) (")
    published = re.findall(r'Name: "(predictive_autoscaler_\w+)",\n.*\n\t\}, stageLabels\)', (CONTROLLERS / "stage_metrics.go").read_text())
    assert set(re.findall(r"predictive_autoscaler_\w+", trigger["query"])) <= set(published)


COUNT, LAST = ("predictive_autoscaler_" + n for n in ("calculated_replicas", "last_decision_timestamp_seconds"))
ZERO = {"promtool": 0, "vmalert-tool": 946684800}      # what time() is at the start of a test
both_stores = pytest.mark.parametrize("tool", ["promtool", "vmalert-tool"])


@both_stores
def test_the_count_for_an_hpa_is_there_while_the_operator_decides_and_gone_afterwards(tmp_path, tool):
    """Two operators during an upgrade, the first one gone after five minutes; the second one hangs after the tenth: it is scraped as before."""
    of = lambda pod: f'{{namespace="shop",autoscaler="web-pa",pod="{pod}"}}'      # noqa: E731
    other = '{namespace="shop",autoscaler="other",pod="b"}'
    query, zero = count_query()["query"], ZERO[tool]
    engine(tool, tmp_path, 60, {
        COUNT + of("a"): "3x5 stale", LAST + of("a"): f"{zero}+60x5 stale",
        COUNT + of("b"): "_x3 5x40", LAST + of("b"): f"_x3 {zero + 240}+60x6 {zero + 600}x34",
        COUNT + other: "9x40", LAST + other: f"{zero}+60x40"},
        [(query, 120, [3]), (query, 300, [5]), (query, 600, [5]), (query, 899, [5]), (query, 900, []), (query, 1500, [])])


@both_stores
def test_an_old_count_for_an_hpa_does_not_pass_by_the_decision_of_another_operator(tmp_path, tool):
    """The first operator hangs after minute 5 and is scraped as before, with its last count, 9. The second one decides from minute 6 on:
    5 pods. At minute 15 a reconcile of it ends before its decision. It takes its count back then, and the time of its last decision stays
    (clearReconcileStages): one minute old, beside a count that is ten minutes old. From minute 24 on it needs 4 pods."""
    of = lambda pod: f'{{namespace="shop",autoscaler="web-pa",pod="{pod}"}}'      # noqa: E731
    query, zero = count_query()["query"], ZERO[tool]
    engine(tool, tmp_path, 60, {
        COUNT + of("a"): "9x40", LAST + of("a"): f"{zero}+60x5 {zero + 300}x34",
        COUNT + of("b"): "_x6 5x8 stale _x8 4x16", LAST + of("b"): f"_x6 {zero + 360}+60x8 {zero + 840}x8 {zero + 1440}+60x16"},
        [(query, 540, [9]), (query, 840, [5]), (query, 900, []), (query, 1080, []), (query, 1500, [4])])


@both_stores
def test_the_count_for_an_hpa_in_a_store_with_other_clusters_and_installations(tmp_path, tool):
    """Another one has an autoscaler of the same name that needs 14 pods, and its operator goes on deciding. The own one needs 4, and hangs
    after minute 10. The labels are the ones that the page adds, and it adds none to the timestamps."""
    (cluster, installation), (place,) = (re.findall(p, paragraph(section(PAGE, "### Keep it, and give it the forecast"), "**Does your store hold more than one"))
                                         for p in (r'`(\w+="[\w-]+")`', r"`(\{<<.LabelMatchers>>,[^`]+\})`"))
    assert place == f"{{<<.LabelMatchers>>,{cluster}}}" and installation.split("=")[0] == "pa_install_namespace"
    query, rule, zero = count_query()["query"], kept()[1]["metricsQuery"], ZERO[tool]
    for label in (cluster, installation):
        name = label.split("=")[0]
        own, other = (f'{{namespace="shop",autoscaler="web-pa",pod="a",{x}}}' for x in (label, f'{name}="another"'))
        with_label = query.replace('autoscaler="web-pa"}', f'autoscaler="web-pa",{label}}}')
        adapter = rule.replace("<<.Series>>", COUNT).replace("{<<.LabelMatchers>>}", f'{{namespace="shop",autoscaler="web-pa",{label}}}')
        assert with_label.count(label) == adapter.count(label) == 1
        engine(tool, tmp_path, 60, {
            COUNT + own: "4x40", LAST + own: f"{zero}+60x10 {zero + 600}x29", COUNT + other: "14x40", LAST + other: f"{zero}+60x40"},
            [(query, 600, [14]), *((q, at, want) for q in (with_label, f"max({adapter})") for at, want in ((600, [4]), (1080, [])))])


def test_the_reference_gives_each_store_its_own_form():
    text = section(DOCS / "configuration.md", "### The request-rate query")
    for store, form in (("Prometheus", PROMETHEUS), ("VictoriaMetrics", VICTORIAMETRICS)):
        assert re.fullmatch(form, re.search(rf"^\| {store}.*? \| `([^`]+)` \|$", text, re.M)[1]), store
    (istio,) = [q for q in sample_queries(DOCS / "configuration.md") if "istio_requests_total" in q]
    assert "#### Istio with VictoriaMetrics" in text and re.fullmatch(VICTORIAMETRICS, istio)


def test_a_real_zero_is_an_option_that_holds_for_an_hour(tmp_path):
    (query,) = [q for q in sample_queries(DOCS / "configuration.md") if re.fullmatch(REAL_ZERO, q)]
    hour, up = 240, {f'up{{{LABELS},pod="a"}}': "1x1000"}
    counter = {f'http_requests_total{{{LABELS},pod="a"}}': "0+150x40 stale"}
    promtool(tmp_path, 15, up, [(query, 600, [0])])                        # scraped, and no request since the start
    promtool(tmp_path, 15, up | counter, [(query, 600, [10]), (query, 630, []), (query, 600 + 14 * hour, []),
                                          (query, 600 + 15 * hour, [0])])
    promtool(tmp_path, 15, counter, [(query, 600 + 15 * hour, [])])        # nobody scrapes: not known


@pytest.mark.parametrize("name", ["predictive-scaling.md", "user-guide.md"])
def test_a_timeout_of_the_store_is_traced_to_the_port_or_the_network_policy(name):
    said = "did not answer within"
    assert said in (ROOT / "k8s-operator" / "controllers" / "forecast_wait.go").read_text()    # what the status shows
    text = re.sub(r"\s+", " ", (DOCS / name).read_text())
    assert re.search(rf"{said}[^|]*\|?[^|]*`networkPolicy\.prometheus`", text)


# --- what the page says --------------------------------------------------------------------------------------------

@pytest.mark.parametrize("reason", REASONS)
def test_every_reason_of_a_central_forecast_is_explained(reason):
    assert re.search(rf"^\| `{reason}`", PAGE.read_text(), re.M)


@pytest.mark.parametrize("name", ["predictive-scaling.md", "getting-started.md", "user-guide.md"])
def test_a_forecast_that_came_too_late_is_explained(name):
    """One autoscaler in four is created in the last quarter of a minute, and its first answer is this one. It is no missing start
    time, which is what the same reason means otherwise."""
    said = "too late to issue"
    assert said in (ROOT / "ml-engine" / "forecasting" / "service.py").read_text()
    (row,) = [line for line in (DOCS / name).read_text().splitlines() if line.startswith("|") and "`LeadInsufficient` |" in line]
    assert said in row.lower() and re.search(r"next (?:minute|decision)", row)


def test_the_reason_of_an_autoscaler_without_the_permission_is_explained():
    (row,) = [line for line in PAGE.read_text().splitlines() if line.startswith("|") and "without `behavior.centralForecast`" in line.split(" | ")[0]]
    assert "`CalibrationInsufficient`" in row and "`NotTrusted`" in row and "Nothing" in row.split(" | ")[2]


def test_only_the_older_engine_goes_on_with_a_kept_forecast():
    (row,) = [line for line in (DOCS / "configuration.md").read_text().splitlines() if line.startswith("| `conditions` |")]
    assert "with engine `legacyLstm` a cached forecast used during" in row


def test_the_defaults_in_the_object_are_the_ones_the_crd_fills_in():
    (text,) = [p for p in (DOCS / "configuration.md").read_text().split("\n\n") if p.startswith("**Where the defaults come from.**")]
    fields = crd_field("spec.prediction")["properties"]
    named = {name for name in fields if re.search(rf"`(prediction\.)?{name}`", text)}
    assert named == {name for name, field in fields.items() if "default" in field}


def test_every_field_and_chart_value_the_page_names_exists():
    named = set(re.findall(r"`([a-zA-Z]+(?:\.[a-zA-Z]+)+)", prose(PAGE)))
    fields = {n if n.startswith(("spec.", "status.")) else f"spec.{n}" for n in named
              if n.startswith(("spec.", "status.", "prediction.", "behavior.", "metrics.requests.", "targetDeployment."))}
    assert len(fields) >= 8 and not [f for f in fields if crd_field(f) is None]
    values = {n for n in named if n.split(".")[0] in VALUES and not n.startswith("metrics.requests.")}
    assert "operator.useCentralForecast" in values and not [v for v in values if not chart_value(v)]


def test_the_page_keeps_the_status_statement():
    text = PAGE.read_text()
    assert "research prototype" in text and "no published performance figures" in text


# --- the way to it -------------------------------------------------------------------------------------------------

def anchor_of(heading):
    return re.sub(r"[^\w\- ]", "", heading.lstrip("# ").lower()).replace(" ", "-")


def anchors(path):
    return {anchor_of(h) for h in re.findall(r"^#+ .+$", prose(path), re.M)}


@pytest.mark.parametrize("name", sorted(p.name for p in DOCS.glob("*.md")))
def test_every_link_between_the_documents_resolves(name):
    for target, anchor in re.findall(r"\]\(([^)#:\s]*)(?:#([^)]+))?\)", prose(DOCS / name)):
        path = (DOCS / target).resolve() if target else DOCS / name
        assert path.exists(), target
        assert not anchor or path.suffix != ".md" or anchor in anchors(path), f"{target}#{anchor}"


@pytest.mark.parametrize("name", ["README.md", "getting-started.md", "helm.md", "user-guide.md"])
def test_the_documents_a_new_user_reads_lead_to_the_page(name):
    assert "(predictive-scaling.md" in (DOCS / name).read_text()


UPGRADING = DOCS / "upgrading.md"


def paragraph(text, start):
    """The paragraph or list item that starts like this, on one line."""
    (found,) = re.findall(rf"^ *(?:- |\d\. )?{re.escape(start)}.*?(?=\n\n|\n *(?:- |\d\. )|\Z)", text, re.M | re.S)
    return " ".join(found.split())


def test_an_upgrade_begins_with_what_changed_and_ends_with_a_look_at_the_pods():
    # Some revisions of the CRD need something first. The tag must change: the images of a source build are not pulled again
    # under the old one, and no pod is replaced. What the chart refuses shows before anything is changed.
    first = section(UPGRADING, "## Every upgrade")
    commands = "\n".join(code(first, "sh")).replace("\\\n", " ")
    steps = [commands.index(c) for c in ("cp my-values.yaml my-values-before.yaml", " > autoscalers-before.yaml", "helm template pa ", "/crd-revision", "TAG=$(git rev-parse --short=12 HEAD)", "docker build ", "docker push ", " --dry-run=server",
                                         " apply --server-side --force-conflicts -f charts/predictive-autoscaler/crds/", " --wait ", " get pods ")]
    assert steps == sorted(steps) and ".image" in commands
    assert "for the two images that you built" in paragraph(first, "**Write the new tag**")     # not for the other engine's
    built = "\n".join(blocks(PAGE, "sh")).replace("\\\n", " ")
    assert set(re.findall(r"^docker .*$", commands, re.M)) == set(re.findall(r"^docker .*$", built, re.M))


# --- the evidence for the central forecast -------------------------------------------------------------------------
# The rules are the operator's (k8s-operator/controllers/central_forecast.go). The Go side checks the sum of the guide against its
# verdict (TestTheSumInTheGuideIsTheVerdict); here the words of the pages are followed as a reader follows them.

CENTRAL = CRD["properties"]["status"]["properties"]["centralForecast"]["properties"]
WORDS = {"one": 1, "two": 2, "three": 3, "seven": 7}
COMPARE = {"below": operator.lt, "more than": operator.gt, "or more": operator.ge, "above": operator.gt}
NUMBERS = ("shortageSavedSeconds", "extraReplicaSeconds", "measuredSeconds", "forecastSeconds", "replicaSeconds")       # of a day


def said(path, heading):
    return " ".join(section(path, heading).split())


def constant(name, file="central_forecast.go"):
    """A number of the operator's code, a duration in seconds."""
    (text,) = re.findall(rf"^\s*{name}\s+= ([^/\n]+?)\s*(?://.*)?$", (CONTROLLERS / file).read_text(encoding="utf-8"), re.M)
    for unit, value in (("time.Second", "1"), ("time.Minute", "60"), ("time.Hour", "3600")):
        text = text.replace(unit, value)
    assert re.fullmatch(r"[\d.*+ ]+", text), f"{name} = {text}"
    return eval(text)  # noqa: S307 - digits and * and + only


def printed(status, days):
    """What the guide's command prints of a status: kubectl's JSONPath, as far as the command uses it. The page gives it for `days` and says
    that it works for `live`."""
    (command,) = re.findall(r" -o jsonpath='(\{range \.status\.centralForecast\.days.*)'$", PAGE.read_text(), re.M)
    line = re.fullmatch(r"\{range \.status\.centralForecast\.days\[\*\]\}(.*)\{\"\\n\"\}\{end\}", command)[1]
    assert set(re.findall(r"\{\.(\w+)\}", line)) == {"date", *NUMBERS} == set(CENTRAL[days]["items"]["properties"]), "every field of a day"
    return [re.sub(r"\{\.(\w+)\}", lambda m: str(d[m[1]]), line) for d in status[days]]


DAY_LINE = re.compile(r"(\S+) saved=(-?\d+) extra=(-?\d+) measured=(\d+) forecast=(\d+) pods=(\d+)")


def as_the_guide_says(lines, live, price, today):
    """Follows "Add it up yourself" word for word. Every number and every comparison is taken from the text."""
    text = said(PAGE, "## 5. Read the status")
    text = text[text.index("**Add it up yourself:**"):]
    number = r"([\d,]+|[a-z]+)"

    def told(pattern):
        (found,) = re.findall(pattern, text)
        return [COMPARE.get(w) or WORDS.get(w) or int(w.replace(",", "")) for w in ([found] if isinstance(found, str) else found)]
    (days,) = told(rf"Take all lines\. They are the {number} days before today, in UTC\.")
    few, least, less, half, lost = told(rf"Leave out each day with `measured` (below) {number} \(90 % of the day\) or `forecast` (below) {number} "
                                        r"\(half of it\), unless the forecast lost on it: `extra` is (more than) `shortageCost` x `saved`\.")
    (pays,) = told(r"The forecast pays when `shortageCost` x the sum of `saved` is (more than) the sum of `extra`\.")
    enough, whole, much, share, most = told(rf"At least {number} of the seven days have `measured` of {number} (or more) and `forecast` of {number} "
                                            r"(or more)\.")
    known, reached = told(rf"- `measured` of yesterday is {number} (or more)\.")
    percent, above = told(rf"Yesterday alone did not lose more than {number} % of its `pods`: `extra` - `shortageCost` x `saved` is not (above) that\.")
    seen, saw = told(r"The same holds for yesterday as the operator saw it itself\. .*? with `live` in the place of `days`\. "
                     rf"It counts when `measured` of yesterday is {number} (or more) there\.")
    over, so_much = told(r"Today has not cost too much so far, as the operator sees it itself \(today's line of `live`\): `extra` - `shortageCost` x `saved` "
                         rf"is not (above) {number} % of yesterday's `pods` in `days`\.")

    def rows(printed_lines):
        found = [DAY_LINE.fullmatch(line).groups() for line in printed_lines]
        return {day.fromisoformat(date): [int(n) for n in numbers] for date, *numbers in found}
    week, own, yesterday = rows(lines), rows(live), today - timedelta(days=1)
    assert len(week) == len(lines) and all(1 <= (today - d).days <= days for d in week)
    left = [(s, x) for s, x, m, f, _ in week.values() if not (few(m, least) or less(f, half)) or lost(x, price * s)]
    sums = sum(s for s, _ in left), sum(x for _, x in left)

    def lost_alone(row):
        s, x, _, _, p = row
        return above(100 * (x - price * s), percent * p)
    last, itself = week.get(yesterday, [0] * 5), own.get(yesterday, [0] * 5)
    if sum(much(m, whole) and most(f, share) for _, _, m, f, _ in week.values()) < enough or not reached(last[2], known):
        return "EvidenceCollecting", sums
    so_far = own.get(today, [0] * 5)
    stays_out = lost_alone(last) or saw(itself[2], seen) and lost_alone(itself) or over(100 * (so_far[1] - price * so_far[0]), so_much * last[4])
    return "NetBenefit" if pays(price * sums[0], sums[1]) and not stays_out else "NoNetBenefit", sums


def the_rule(status, price, today, live=True, so_far=True):
    """The verdict of a UTC day: from the seven days before it, from what the operator saw itself on the last of them, and from what today has cost."""
    ago = {n: [d for d in status[n] if d["date"] == str(today - timedelta(days=1))] for n in ("days", "live")}
    loss = {d["date"]: d["extraReplicaSeconds"] - price * d["shortageSavedSeconds"] for d in status["days"]}
    known = {d["date"] for d in status["days"] if d["measuredSeconds"] >= 0.9 * 86400}
    evidence = {d["date"] for d in status["days"] if d["date"] in known and d["forecastSeconds"] >= 0.5 * 86400}
    if len(evidence) < 3 or not known & {d["date"] for d in ago["days"]}:
        return "EvidenceCollecting"
    if sum(v for d, v in loss.items() if d in evidence or v > 0) >= 0:
        return "NoNetBenefit"
    alone = ago["days"] + [d for d in ago["live"] if live and d["measuredSeconds"] >= 0.9 * 86400]
    if any(100 * (d["extraReplicaSeconds"] - price * d["shortageSavedSeconds"]) > d["replicaSeconds"] for d in alone):
        return "NoNetBenefit"
    cost = sum(d["extraReplicaSeconds"] - price * d["shortageSavedSeconds"] for d in status["live"] if d["date"] == str(today) and so_far)
    return "NoNetBenefit" if 20 * cost > ago["days"][0]["replicaSeconds"] else "NetBenefit"


def some_status(rng, price, today):
    """Up to seven days of a replay, and what the operator compared itself yesterday and today: known or not, on the edge of every bound."""
    def some_day(ago, yesterday=0):
        measured = rng.choice([86340, 86340, 86340, 86340, 77760, 77759, 40000])
        forecast = min(measured, rng.choice([measured, measured, measured, 43200, 43199, 0]))
        saved, pods = rng.choice([-300, -20, 0, 0, 20, 300, 5000]), 500 * rng.randrange(400, 900)
        gain = rng.choice([-pods, -pods // 100 - 1, -pods // 100, -1, 0, 1, 1000, pods // 100, pods, pods])
        if ago == 0:
            gain = rng.choice([-pods, -yesterday // 20 - 1, -yesterday // 20, -yesterday // 20, 0, pods])
        return dict(zip(NUMBERS, [saved, price * saved - gain, measured, forecast, pods]), date=str(today - timedelta(days=ago)))
    days = [some_day(ago) for ago in sorted(rng.sample(range(1, 8), rng.choice([4, 6, 7, 7])), reverse=True)]
    return {"days": days, "live": [some_day(ago, days[-1]["replicaSeconds"]) for ago in rng.choice([[], [0], [1, 0], [1, 0], [1, 0]])]}


def test_the_sum_in_the_guide_is_the_operators_rule():
    rng, today, seen = random.Random(1), day(2026, 12, 26), Counter()
    for _ in range(8000):
        price = rng.choice([1, 15, 120])
        status = some_status(rng, price, today)
        lines, live, want = printed(status, "days"), printed(status, "live"), the_rule(status, price, today)
        got, (saved, extra) = as_the_guide_says(lines, live, price, today)
        assert got == want, "\n".join([f"price {price}", *lines, "live", *live])
        seen[want] += 1
        seen["negative"] += saved < 0
        seen["a division misleads"] += saved < 0 and extra < 0 and (price > extra / saved) != (price * saved > extra)
        seen["what the operator saw decides"] += want != the_rule(status, price, today, live=False)
        seen["what today has cost decides"] += want != the_rule(status, price, today, so_far=False)
    assert len(seen) == 7 and min(seen.values()) > 50, seen


def test_the_example_in_the_guide_adds_up_as_the_page_says():
    text = section(PAGE, "## 5. Read the status")
    (example,) = re.findall(r"^For example, on (\S+) with `shortageCost: (\d+)`.*?\n```\n(.*?)^```$", text, re.M | re.S)
    today, price, lines = day.fromisoformat(example[0]), int(example[1]), example[2].splitlines()
    status = {"days": [], "live": []}
    for line in lines:                                                      # the lines are what the command prints
        date, *numbers = DAY_LINE.fullmatch(line).groups()
        status["days"].append(dict(zip(NUMBERS, map(int, numbers)), date=date))
    assert printed(status, "days") == lines
    assert [d["date"] for d in status["days"]] == [str(today - timedelta(days=n)) for n in range(7, 0, -1)]
    reason, (saved, extra) = as_the_guide_says(lines, [], price, today)
    assert reason == the_rule(status, price, today) == "NetBenefit"
    assert f"add up to `saved` {saved:,} and `extra` {extra:,}. {price} x {saved:,} = {price * saved:,} is more than {extra:,}" in " ".join(text.split())


def test_the_status_in_the_reference_is_one_that_the_operator_writes():
    """A replayed day is whole but for the last minute before midnight and the outages; live there is only what the operator was there for."""
    text = section(DOCS / "configuration.md", "#### The evidence in the status")
    (block,) = code(text, "yaml")
    status = yaml.safe_load(block)["centralForecast"]
    assert set(status) <= set(CENTRAL) and {"days", "live", "outages"} <= set(status)
    created = datetime.fromisoformat("{}T{}:00Z".format(*re.search(r"An autoscaler that was created on (\S+) at (\d\d:\d\d), seen the next morning", text).groups()))
    last = datetime.fromisoformat(status["lastLook"])
    assert last.date() == created.date() + timedelta(days=1)
    outages = [tuple(datetime.fromisoformat(o[e]) for e in ("from", "until")) for o in status["outages"]]

    def seconds_of(date, since, until):
        midnight = datetime.fromisoformat(f"{date}T00:00:00Z")
        since, until = max(since, midnight), min(until, midnight + timedelta(seconds=86340))
        out = sum(max(0, (min(b, until) - max(a, since)).total_seconds()) for a, b in outages)
        return (until - since).total_seconds() - out
    for d in status["days"] + status["live"]:
        assert set(d) == {"date", *NUMBERS}
    today = last.date()
    assert [d["date"] for d in status["days"]] == [str(today - timedelta(days=2)), str(today - timedelta(days=1))]      # the text: the last two
    assert [d["date"] for d in status["live"]] == [str(today - timedelta(days=1)), str(today)]
    for d in status["days"]:
        assert d["measuredSeconds"] == d["forecastSeconds"] == seconds_of(d["date"], datetime.min.replace(tzinfo=last.tzinfo), last)
    for d in status["live"]:
        assert d["measuredSeconds"] == d["forecastSeconds"] == seconds_of(d["date"], created, last)


def test_the_reference_gives_the_verdict_with_the_operators_numbers():
    text = said(DOCS / "configuration.md", "### Central forecast (preview)")
    steps = re.search(r"\*\*The verdict of a UTC day\*\* comes from the (\w+) days before it, in this order: "
                      r"1\. (.*?) 2\. (.*?) 3\. (.*?) 4\. (.*?) 5\. (.*?) A week", text).groups()
    assert WORDS[steps[0]] == constant("centralWindowDays") == CENTRAL["days"]["maxItems"]
    assert re.fullmatch(r"Fewer than (\w+) of them are evidence: `EvidenceCollecting`\.", steps[1])[1] == \
        {v: k for k, v in WORDS.items()}[constant("centralEvidenceDays")]
    assert steps[2] == "Yesterday is not known: `EvidenceCollecting`."
    assert steps[3].startswith("`shortageCost × shortage saved` is not more than the extra replica-time") and "`NoNetBenefit`" in steps[3]
    assert "over the days that are evidence and every other day on which the forecast lost" in steps[3]
    percent = f"{100 * constant('centralMaxDayLoss'):.0f} %"
    assert steps[4] == f"Yesterday alone lost more than {percent} of its replica-time without the forecast: `NoNetBenefit`."
    assert steps[5].startswith("Otherwise `NetBenefit`")
    known = f"measured for at least 90 % ({constant('centralMinMeasured'):,.0f} seconds)"
    forecast = f"had a forecast for at least half of the day ({constant('centralMinForecast'):,.0f} seconds)"
    assert f"A day is **known** when it was {known}. It is **evidence** when it is known and {forecast}." in text
    # How long a verdict holds, and what else can keep the forecast out.
    assert constant("centralVerdictHolds") == 25 * 3600 and "no longer than until 01:00" in text
    assert f"When it saw yesterday for at least 90 %, and the forecast lost more than {percent} there, the forecast stays out today" in text
    assert "It can only keep a forecast out, never let one in." in text and CENTRAL["live"]["maxItems"] == 2
    assert f"in this comparison, by more than {constant('centralMaxDayCostPercent')} % of yesterday's replica-time without a forecast, it is out: `NoNetBenefit`" in text
    status = said(DOCS / "configuration.md", "#### The evidence in the status")
    assert CENTRAL["outages"]["maxItems"] == constant("centralMaxOutages") == 50
    assert constant("centralWindowDays") + 2 == 9
    assert "at most 50. Of more, the oldest is dropped when it ended more than nine days ago. Otherwise the two oldest become one" in status
    assert "**`live[]`** is the present day and the one before it" in status
    assert f"decisions more than {constant('centralMaxStep')} seconds apart" in text
    assert f"A decision at least every {constant('centralMaxStep')} seconds" in text
    assert constant("centralMaxGap") == 300 and "After more than five minutes without a recorded rate" in text


def test_the_pages_say_that_the_forecast_is_out_after_a_jump_of_the_clock():
    """Which jumps count, for how long the forecast is out then, and where the status has it."""
    text = said(DOCS / "configuration.md", "#### Evidence from the recorded demand")
    (rule,) = re.findall(r"\*\*After a jump of the clock the forecast stays out until the operator has watched a whole UTC day anew\.\*\*(.*?) "
                         r"\*\*What stays unknown", text)
    assert WORDS["three"] * 60 == constant("centralHistoryMargin", "central_history.go") and constant("centralMinMeasured") == 0.9 * 86400
    for said_so in ("When the operator's clock jumps by more than three minutes, ahead or back,", "Its own comparison (`live`) begins anew,",
                    "the forecast is out (`EvidenceCollecting`) until this comparison has at least 90 % of yesterday.",
                    "When its clock is more than three minutes behind that, it has jumped.", "Jumps of up to three minutes do not count",
                    "An operator that is away for more than a tenth of every day never has such a day.",
                    "When the clock goes back by more than three minutes, or to a time before the end of the last replay, that replay is forgotten as well."):
        assert said_so in rule, said_so
    assert "A clock that stays wrong after a jump is taken for right**, too, as soon as the operator has watched a day on it." in text
    status = said(DOCS / "configuration.md", "#### The evidence in the status")
    assert "**`clockJumped`** is when the operator's clock has jumped" in re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", status) and "clockJumped" in CENTRAL
    assert "The forecast is out until `live` has at least 90 % of yesterday, and then this field goes." in status
    # The other page has it at the reason, and with what must be true for a forecast that pays.
    row = next(line for line in PAGE.read_text().splitlines() if line.startswith("| `EvidenceCollecting`"))
    assert "the operator's clock has jumped; then the forecast is out until the operator has watched a whole UTC day anew" in row
    (more,) = re.findall(r"^Six more things must be true, or it stays out today although it pays:\n\n((?:- .*\n(?:  .*\n)*)+)", PAGE.read_text(), re.M)
    assert more.count("\n- ") == 5 and "The operator's clock has not jumped by more than three minutes since yesterday (UTC) began." in more
    assert "`status.centralForecast.clockJumped`" in more


def test_the_pages_say_that_an_outage_can_only_keep_the_forecast_out():
    text = said(DOCS / "configuration.md", "#### Evidence from the recorded demand")
    (rule,) = re.findall(r"\*\*An outage that the operator saw\*\* (.*?) \*\*When it asks\.\*\*", text)
    assert "It begins when a quarter of the pods or more were Ready and are not now, or are gone, and lasts until fewer than a quarter are missing." in rule
    assert "A target without pods is in an outage, too: one that somebody scaled to 0, or whose Deployment is gone." in rule
    assert "When the operator has seen neither a Ready pod of the target nor the target at 0, a Deployment that is not there only has a wrong name." in rule
    assert "of every day the smaller saving and the larger cost count" in rule
    assert "Outages stay in the status when you change the settings, the target or the query" in rule
    assert 86340 - 2.4 * 3600 == pytest.approx(constant("centralMinMeasured"), abs=100) and "up to about 2.4 hours still counts" in rule


def test_the_pages_say_where_the_evidence_is_blind():
    """Where a user looks for it: before he begins, at the reason that does not go away, and in the list of limits."""
    row = next(line for line in PAGE.read_text().splitlines() if line.startswith("| `EvidenceCollecting`"))
    first, days = said(PAGE, "## 1. What it does, and for which workloads"), said(PAGE, "## 5. Read the status")
    limits = " ".join((DOCS / "limitations.md").read_text().split())
    reference = said(DOCS / "configuration.md", "#### Evidence from the recorded demand")
    for text in (first, row, days, limits, reference):
        assert re.search(r"at 0 replicas for more than a tenth of every day.{0,120}(?:forecast is never used|stays here for good)", text), text[:80]
    for text in (limits, reference):
        assert re.search(r"outage (?:of the pods )?that nobody saw.{0,120}low demand in the recording", text)
        # The replay takes every forecast as if it had come; what the operator saw helps only after a day that lost.
        assert re.search(r"as if (?:every forecast|it) had come in time\. When some do not come, the forecast saves less than", text.replace("*", ""))
        # Without a replay nothing is judged.
        assert re.search(r"there is no evidence, and the forecast is not used", text)
    # And it helps for one day, no longer.
    assert "keeps it out only after a day on which it lost more than 1 % that way" in limits
    assert "after a day that lost more than 1 % because of that the forecast stays out of the next one" in said(PAGE, "## 7. When something fails")
    # At 0 from Friday evening to Monday morning: Tuesday, Wednesday and Thursday are the three days of evidence, and the day after each is known.
    assert constant("centralEvidenceDays") == 3
    for text, when in ((first, "from Wednesday to Friday at most"), (limits, "from Wednesday to Friday at most"),
                       (reference, "on Wednesday, Thursday and Friday at most")):
        assert when in text, text[:80]
    # So many outages a day fill the list in the three days that a verdict needs.
    assert constant("centralMaxOutages") // 3 == 16
    assert "With more than about sixteen a day that is less than three days" in reference
    assert ("Of more, the oldest is dropped when it ended more than nine days ago; otherwise the last "
            f"{constant('centralMaxOutages') - 1} stay as they are, and all before them become one") in reference
    assert "With more than about sixteen outages a day fewer than three days are left as evidence" in limits
    starts = constant("startupMinSamples", "startup.go")
    rules = said(DOCS / "configuration.md", "### Central forecast (preview)")
    assert "startupWindow        = 7 * 24 * time.Hour" in (CONTROLLERS / "startup.go").read_text(encoding="utf-8")
    assert f"Until the operator has watched {starts} pod starts within seven days, since the last release of the workload" in limits
    assert "With fewer starts it always does" in limits
    assert f"Until {starts} starts of its pods were measured within seven days, `behavior.startup.fallbackDelaySeconds` applies" in rules
    assert "keep it close to what your pods take" in rules and "it goes on from `status.prediction.startup.starts`" in rules
    assert f"With fewer than {starts} starts in seven days, or between two releases, the fallback always counts" in rules
    assert f"If fewer than {starts} pods start between two releases, your number always counts" in said(PAGE, "### How long a pod takes to start")
    assert f"`fallbackDelaySeconds` applies until {starts} of them are known" in said(PAGE, "## 7. When something fails")


def test_the_pages_say_what_a_replay_needs():
    """The two settings without which the forecast is never used, wherever somebody looks for the reason."""
    least = constant("centralWindowDays") + 2
    assert "centralHistoryMinDays = centralWindowDays + 2" in (CONTROLLERS / "central_history.go").read_text(encoding="utf-8")
    (row,) = [line for line in (DOCS / "configuration.md").read_text().splitlines() if line.startswith("| `behavior.centralForecast.shortageCost` |")]
    rules = said(DOCS / "configuration.md", "### Central forecast (preview)")
    for text in (row, rules[:rules.index("Soon after every midnight UTC")], said(DOCS / "configuration.md", "#### Evidence from the recorded demand"),
                 said(DOCS / "upgrading.md", "## Central forecast, preview (CRD revision 10)")):
        assert "`prediction.families: [seasonalNaive]`" in text and f"`prediction.historyDays` of {least} or more" in text, text[:80]
    guide = " ".join((DOCS / "user-guide.md").read_text().split())
    assert f"Not used for decisions with other `prediction.families` than `[seasonalNaive]`, with `prediction.historyDays` below {least}, or when" in guide
    notes = (CHART / "templates" / "NOTES.txt").read_text()
    assert "spec.prediction.families: [seasonalNaive]" in notes
    settings = resolve_settings(autoscaler())                              # it leaves both defaults
    assert list(settings.families) == ["seasonalNaive"] and settings.history_days >= least


def test_no_page_names_a_field_or_a_rule_that_the_evidence_no_longer_has():
    gone = (r"observedSeconds|historySeconds|outageSeconds|observedFrom|observedUntil|\b864 seconds|85,536|300 seconds of|"
            r"`(?:observed|outage|recorded|compared|open)(?:\[\])?`|days\[\]\.(?:recorded|open)|CentralForecastOpen|"
            r"[Aa] day that the operator (?:watched|missed whole)|compared it(?:self)?,? or (?:else )?as|only what the operator\s+compared itself counts|"
            r"[Bb]etween midnight UTC and the replay|usually five to eight minutes|live days|collects the\s+missing days live")
    texts = [*DOCS.glob("*.md"), *(CHART / "templates").iterdir(), CHART / "values.yaml", *(CHART / "crds").iterdir(),
             CHART / "dashboards" / "overview.json", *(ROOT / "quickstart").rglob("*.*"), *(ROOT / "k8s-operator" / "api").rglob("*.go"),
             CONTROLLERS / "crd_gate.go", CONTROLLERS / "stage_metrics.go"]
    assert len(texts) > 20
    assert not [(p.name, m) for p in texts if p.is_file() and p.suffix != ".pyc" for m in re.findall(gone, p.read_text(encoding="utf-8"))]
    # What the reference names in the status is there.
    named = re.findall(r"`(?:status\.centralForecast\.)?(\w+)(?:\[\])?(?:\.(\w+))?`", section(DOCS / "configuration.md", "#### The evidence in the status"))
    fields = {n for pair in named for n in pair if n}

    def names(node):
        for k, v in node.get("properties", {}).items():
            yield k
            yield from names(v.get("items", v))
    assert len(fields) > 12 and not fields - set(names({"properties": CENTRAL}))


@pytest.mark.parametrize("name,before", [("user-guide.md", "**Chart upgrades.**"), ("helm.md", "- Helm installs `crds/` once")])
def test_every_page_with_the_crd_command_says_what_comes_first(name, before):
    text = (DOCS / name).read_text()
    said = text[text.index(before):]
    said = " ".join(said[:said.index("--force-conflicts")].split())
    assert "(upgrading.md#every-upgrade)" in said and "some revisions" in said, said


ENGINE_NOTE = "## The statistical engine is the default (CRD revision 11)"
FRESH_NOTE = "## The rate of five seconds ago, not of half a minute ago (the CRD stays the same)"
CPU_NOTE = "## An autoscaler can go by the CPU (the CRD stays the same)"
ACTS_NOTE = "## Forecasts may act without a switch in the chart (the CRD stays the same)"


def test_the_upgrade_to_the_new_engine_names_what_the_old_values_do_not_have():
    """The image, and for the new volume and more autoscalers what was set for the older service or needed no setting."""
    note = section(UPGRADING, ENGINE_NOTE)
    values = re.search(r"\*\*To take the new one\*\*, in `my-values.yaml`:(.*?)\n4\. ", note, re.S)[1]
    named = [v.split(":")[0] for v in re.findall(r"`([\w.]+(?:: \w+)?)`", values)]
    assert named == ["images.statisticalForecaster", "training.targets", "forecaster.statistical.persistence.storageClass",
                     "forecaster.statistical.maxAutoscalers", "forecaster.persistence.retain"] and not [v for v in named if not chart_value(v)]
    # The old CRD refuses a central forecast without the fields that have a default now, and 300 is stored. One that sets them all has it already.
    own = " ".join(section(UPGRADING, "### Allow the forecast").split())
    assert own.startswith("After the upgrade: a CRD older than revision 10 does not know `centralForecast`, and revision 10 takes it only from an "
                          "autoscaler that names the statistical engine.") and "`updateIntervalSeconds: 60`" in own
    old = {n: (ROOT / f"k8s-operator/controllers/testdata/crd-revision-{n}.yaml").read_text() for n in (2, 10)}
    assert "centralForecast" not in old[2] and "message: behavior.centralForecast needs prediction.engine statistical" in old[10]
    (patch,) = [json.loads(x) for x in re.findall(r"-p '(\{.*?\})'", own)]
    assert patch["spec"]["prediction"]["updateIntervalSeconds"] == 60 and all(crd_field("spec." + f) for f in leaves(patch["spec"]))
    # Without a word about it an owner finds out by a missing pod.
    assert "**With the new engine no forecast adds a pod until you allow it.**" in note


def test_the_upgrade_note_of_revision_10_says_what_the_defaults_change():
    s, note = ForecastSettings(), section(UPGRADING, ENGINE_NOTE)
    families, lead = f"`families: [{', '.join(s.families)}]`", f"`minLeadSeconds: {s.min_lead_seconds}`"
    memory = re.search(r"^\tDefaultScaleDownDemandMemorySeconds int32 = (\d+)$",
                       (ROOT / "k8s-operator/api/v1alpha1/predictiveautoscaler_types.go").read_text(), re.M)[1]
    guide = paragraph(note, "**One with the values that the guide's example had**")
    assert all(f in guide for f in (families, lead, f"`sampleIntervalSeconds: {s.sample_interval_seconds}`", f"`updateIntervalSeconds: {s.update_interval_seconds}`"))
    assert f"So can the example's `behavior.scaleDown.demandMemorySeconds: {memory}`, which is the default now, too." in guide
    # The evidence can be there again at once, and in Active mode it counts: also where the forecast was out until now.
    named = paragraph(note, "**One that already names `engine: statistical`**")
    assert "in Active mode the forecast may then act" in named and "set `mode: Recommend` before you upgrade" in named
    assert "the default since revision 11" in " ".join(section(UPGRADING, "## Central forecast, preview (CRD revision 10)").split())
    # The operator of before has other defaults for what the CRD does not write.
    back = " ".join(section(UPGRADING, "## Going back").split())
    assert families in back and lead in back and "delete the Deployment of the forecasting service" in back


def test_the_model_volume_is_kept_only_where_it_is_said_to_be():
    for name, about in (("upgrading.md", "**Only with `forecaster.persistence.retain: false`:**"), ("legacy-engine.md", "Each engine keeps its volume"), ("helm.md", "**Switching:**")):
        assert re.search(r"retain[^.]*`?false`?[^.]*deletes (?:it|the volume)", paragraph((DOCS / name).read_text(), about)), name
    assert "**The volume with the trained models stays**" in section(UPGRADING, "### What stays and what goes") and VALUES["forecaster"]["persistence"]["retain"] is True


def test_the_table_of_an_upgrade_has_every_section_that_needs_something():
    """By revisions: who has the one before a change needs what the change asks for. The sections stand in that order, too."""
    page, table = UPGRADING.read_text(), section(UPGRADING, "## What your version needs")
    rows = [(r, when, set(re.findall(r"\]\(#([\w-]+)\)", what))) for r, when, what in re.findall(r"^\| (.*?) \| (.*?) \| (.*) \|$", table, re.M)[1:] if r != "---"]
    engine, capacity, store = (anchor_of(h) for h in (ENGINE_NOTE, "## capacityPerReplica replaces the hidden defaults (CRD revision 3)",
                                                       "## Access to the metrics store (no new CRD revision)"))
    assert [(r, links) for r, _, links in rows] == [("any, and samples that reach VictoriaMetrics more than five seconds late", {anchor_of(FRESH_NOTE)}),
                                                    ("any, and an autoscaler has `spec.metrics.cpu` without a query and without a capacity", {anchor_of(CPU_NOTE)}),
                                                    ("any, and an autoscaler says `InvalidMetricQuery` because its query exceeds 2048 bytes", {anchor_of(CPU_NOTE)}),
                                                    ("4 to 10", {engine}), ("3 or older", {engine}), ("10 or older", {engine}), ("5 or older", {store}),
                                                    ("2 or older", {capacity}), ("10, and an autoscaler sets `behavior.centralForecast`", {anchor_of(ACTS_NOTE)}),
                                                    ("10 or older", {"allow-the-forecast"}), ("2 or older", {capacity}),
                                                    ("no such CRD, but `predictiveautoscalers.autoscaler.example.com`", {"from-the-legacy-api-group-autoscalerexamplecom-to-autoscalingdevkubancom"})]
    # The field that has to be written first came with revision 4. Before that nobody can write it.
    assert "## Forecast contract v2 settings (CRD revision 4)" in page and "`spec.prediction.engine`" in said(UPGRADING, "## Forecast contract v2 settings (CRD revision 4)")
    fixtures = ROOT / "k8s-operator/controllers/testdata"
    of = {n: yaml.safe_load((fixtures / f"crd-revision-{n}.yaml").read_text())["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"]["properties"] for n in (2, 10)}
    assert "engine" not in of[2]["prediction"]["properties"] and "default" not in of[10]["prediction"]["properties"]["engine"]
    assert "capacityPerReplica" not in of[2]["metrics"]["properties"]["requests"]["properties"]
    # Whatever else tells an owner to do something is said to be of no concern, or a choice.
    order = [page.index(h) for h in ("## Demand memory for scale-down (CRD revision 6)", "## Access to the metrics store (no new CRD revision)", "## Forecast families (CRD revision 5)")]
    assert order == sorted(order)


def test_the_note_on_the_cpu_shows_whom_it_concerns():
    """Each column of its command is a field that there is, and the words behind it say what each of them has to show."""
    note = section(UPGRADING, CPU_NOTE)
    columns = dict(re.findall(r"([A-Z]+):(\.[\w.]+)", re.search(r"custom-columns='(.*?)'", note)[1]))
    assert '[?(@.type=="Ready")].reason' in note and columns.pop("READY") == ".status.conditions" and "**Has one `InvalidMetricQuery` under READY,**" in note
    assert [p for name, p in columns.items() if name not in ("NAMESPACE", "NAME") and not crd_field(p.strip("."))] == []
    limit = int(re.search(r"maxRenderedQuery = (\d+)", (ROOT / "k8s-operator/controllers/metric_source.go").read_text())[1])
    assert f"A query can have {limit:,} now" in " ".join(note.split())
    words = " ".join(note.split("```")[2].split())
    assert set(columns) - {"NAMESPACE", "NAME", "MODE"} == {c for c in columns if re.search(rf"\b{c}\b", words)}


def test_the_note_on_the_fresher_rate_says_who_has_to_do_what():
    """The operator asks VictoriaMetrics for a time of its own. Who has relied on the store's own 30 seconds needs a query that says the delay, with the correction for this store in it."""
    code = (ROOT / "k8s-operator/controllers/predictiveautoscaler_controller.go").read_text()
    (seconds,) = re.findall(r'^const storeLatency = "(\d+)s"$', code, re.M)
    word = {"5": "five"}[seconds]
    note, behind = said(UPGRADING, FRESH_NOTE), said(DOCS / "configuration.md", "#### A store that is always behind")
    assert f"more than {word} seconds late" in note and "`nocache=1`" in note and "Keep the correction with `lifetime`." in note
    assert f"`latency_offset={seconds}s`" in behind and f"{word} seconds ago" in behind and "`nocache=1`" in behind
    since = r"before v(\d+\.\d+\.\d+)"
    assert len({re.search(since, x)[1] for x in (" ".join(code.replace("//", " ").split()), note, behind)}) == 1
    (query,) = re.findall(r"with VictoriaMetrics `([^`]+)`", behind)
    assert query.count("x[") == query.count("offset 30s") == 3 and "clamp_max(lifetime(" in query


def test_the_note_on_the_new_default_names_everybody_who_gets_pods_by_it():
    """The operator writes nothing in Recommend mode, but its number goes up, and an HPA or KEDA may read it."""
    note = " ".join(section(UPGRADING, ACTS_NOTE).split())
    assert "In `mode: Active` it adds them." in note and "In `mode: Recommend` its recommendation and its published number rise." in note
    assert "**An HPA or KEDA that [reads this number](predictive-scaling.md#keep-it-and-give-it-the-forecast) then adds the pods**" in note
    assert "write `operator: {useCentralForecast: false}` in your values before the upgrade" in note and chart_value("operator.useCentralForecast")
    rows = " ".join(section(UPGRADING, "## What your version needs").split())
    assert rows.count("`operator: {useCentralForecast: false}` keeps it out.") == 1 and "**Until then no forecast adds a pod for it.**" in rows
    # To take the value out is not enough: --reuse-values keeps the former default.
    (row,) = re.findall(r"^\| `NotReleased` \|.*$", (DOCS / "predictive-scaling.md").read_text(), re.M)
    assert "Set `operator.useCentralForecast: true` and upgrade the release." in row and "--reuse-values" in row


def test_every_way_back_is_one_list():
    """There were four, each for itself, and none said which comes first."""
    page, back = UPGRADING.read_text(), section(UPGRADING, "## Going back")
    assert not re.search(r"\*\*Rolling back|Before you go back", page) and page.count("](#going-back)") == 5
    values, crd = back.index("my-values-before.yaml"), back.index("**The CRD stays as it is.**")
    assert crd < back.index("**First the autoscalers.**") < values < back.index("delete deployment") < back.index(" upgrade pa ")
    (patch,) = [json.loads(x) for x in re.findall(r"-p '(\{.*?\})'", back)]
    gone = {f for f in leaves(patch["spec"]) if reduce(lambda n, k: n[k], f.split("."), patch["spec"]) is None}
    assert gone == {"behavior.centralForecast", "metrics.requests.capacityPerReplica"} and all(crd_field("spec." + f) for f in leaves(patch["spec"]))
    assert "20,000 requests a minute" in back and "round down (12.5 becomes 12" in back


def test_the_engine_is_changed_and_not_only_left_out():
    # With server-side apply a field that another manager wrote stays when it is gone from the file.
    assert "change `engine: legacyLstm` to `engine: statistical`" in paragraph(LEGACY.read_text(), "**To the default engine**")


def test_the_central_forecast_is_one_revision_in_the_notes_for_an_upgrade():
    page = (DOCS / "upgrading.md").read_text()
    revisions = [int(n) for n in re.findall(r"^## .*\(CRD revision (\d+)\)$", page, re.M)]
    assert revisions == [12, 11, 10, 6, 5, 4, 3]                            # 7 to 9 were never released
    note = said(DOCS / "upgrading.md", "## Central forecast, preview (CRD revision 10)")
    assert "Revisions 7 to 9 were previews of it: a cluster that ran one of them begins its evidence anew." in note
    assert "Nothing changes for an autoscaler that does not set `behavior.centralForecast`." in note
    rules = " ".join(r["message"] for r in CRD["properties"]["spec"]["x-kubernetes-validations"] if "centralForecast" in r["message"])
    (refused,) = re.findall(r"\*\*The API server accepts it only\*\* (.*?) - \*\*", note)
    for field in ("prediction.engine", "prediction.sampleIntervalSeconds", "prediction.updateIntervalSeconds"):
        assert field in rules and field in refused
    # What concerns the others does not stand in a section that they skip.
    others = said(DOCS / "upgrading.md", "## Steps down after a forecast, and the minute of a decision (behaviour change)")
    assert "This holds for every autoscaler" in others and "every autoscaler" not in note and "Decisions of engine `statistical` now start" in others
    listed = re.search(r"Revisions: (.*?) While the installed CRD", " ".join((DOCS / "helm.md").read_text().split()))[1]
    assert re.findall(r"(\d+) = +", listed) == ["1", "2", "3", "4", "5", "6", "10", "11", "12"]
    assert "10 = adds `spec.behavior.centralForecast` and `status.centralForecast`" in listed and constant("RequiredCRDRevision", "crd_gate.go") == 12


# --- the other documents ---------------------------------------------------------------------------------------------

def test_going_back_to_the_other_engine_does_not_rely_on_a_helm_rollback():
    # Helm before 3.22 stops there: the claim that the chart keeps is not part of the release it leaves.
    switching = re.search(r"^- \*\*Switching:\*\* (.*?)(?=^- )", (DOCS / "helm.md").read_text(), re.M | re.S)[1]
    assert "`helm upgrade -f" in switching and re.search(r"`helm rollback`[^.]*3\.22", switching)
    # It has changed objects by then, and the next upgrade would keep parts of the service that it leaves running.
    assert "change nothing" not in " ".join(switching.split()) and "delete the forecasting service's Deployment" in " ".join(switching.split())


def test_what_many_autoscalers_in_one_namespace_cost_is_said_with_a_way_out():
    """Why they cost it is tested on the Go side (TestEveryDecisionReadsAllAutoscalersOfTheNamespace). The first figure is the table's."""
    text = section(DOCS / "helm.md", "## How many autoscalers")
    note = paragraph(text, "**Many autoscalers in one namespace?**")
    first, most = re.search(r"used (0\.\d+) of a processor with 64, and (0\.\d+) with 256", note).groups()
    table = [int(m) / 1000 for m in re.findall(r"^\| 64 \| .*? \| (\d+)m CPU, ", text, re.M)]
    assert len(table) == 2 and {f"{m:.2f}" for m in table} == {first} and float(most) > 4 * float(first)
    assert re.search(r"raise `(operator\.resources\.requests\.cpu)` \((\w+) by default\)", note)[2] == VALUES["operator"]["resources"]["requests"]["cpu"]
    assert "several namespaces" in note


def test_argo_cd_is_told_which_certificate_it_needs():
    # Two pages send its users to this section for that.
    assert len([p for p in (PAGE, START) if "[helm.md](helm.md#argo-cd) first: the default certificate does not work there" in " ".join(p.read_text().split())]) == 2
    note = section(DOCS / "helm.md", "## Argo CD")
    assert "`forecaster.tls.source`" in note and "`certManager`" in note and "`existingSecret`" in note


def test_helm_template_needs_the_version_only_where_the_page_says_it(tmp_path):
    text = " ".join((DOCS / "helm.md").read_text().split())
    major, minor = map(int, re.search(r"Before Helm (\d+)\.(\d+), `helm template` needs `--kube-version`", text).groups())
    values = tmp_path / "values.yaml"
    values.write_text(yaml.safe_dump(values_blocks()[0]))
    run = partial(subprocess.run, capture_output=True, text=True, timeout=60)
    here = tuple(map(int, re.match(r"v(\d+)\.(\d+)", run(["helm", "version", "--template", "{{.Version}}"]).stdout).groups()))
    p = run(["helm", "template", "pa", str(CHART), "-f", str(values)])
    assert (p.returncode == 0) == (here >= (major, minor)), p.stderr


UNRELEASED = r"no release is published yet|not available yet|no published (?:release )?(?:images|releases)|come with v0\.1\.0"


def test_the_release_steps_name_every_page_that_says_there_is_no_release():
    pages = {str(p.relative_to(ROOT)) for p in (*ROOT.glob("*.md"), *DOCS.glob("*.md"), *ROOT.glob("quickstart/*.md"))
             if p.name != "releasing.md" and re.search(UNRELEASED, re.sub(r"\s+", " ", p.read_text()), re.I)}
    step = re.search(r"^1\. (.*?)^2\. ", section(DOCS / "releasing.md", "## Steps"), re.M | re.S)[1]
    assert len(pages) >= 6 and set(re.findall(r"`((?:docs/)?[\w-]+\.md)`", step)) - {"docs/upgrading.md"} == pages


def test_the_dashboards_help_leads_to_the_page_and_not_to_a_training():
    help_text = json.loads((CHART / "dashboards" / "overview.json").read_text())["panels"][0]["options"]["content"]
    assert "training.targets" not in help_text and "docs/predictive-scaling.md" in help_text and "docs/legacy-engine.md" in help_text
