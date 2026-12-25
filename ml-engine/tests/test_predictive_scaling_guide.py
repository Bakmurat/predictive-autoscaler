"""docs/predictive-scaling.md, the walkthrough from nothing to predictive scaling with the statistical engine.

A new user copies its YAML and commands as they stand. Pins that the values render and install what the page says, that
the autoscaler's settings are the ones the forecasting service accepts and each is explained, that every field, chart
value, reason, link and anchor it names exists, and that the other documents lead to it. Whether the API server takes
the autoscaler and the patches (schema and CEL rules) is tested on a real one:
k8s-operator/controllers/docs_envtest_test.go."""

import json
import re
from pathlib import Path

import pytest
import yaml

from forecasting.contracts import resolve_settings
from tests.test_chart import CHART, _merge, by_kind, helm

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs"
PAGE = DOCS / "predictive-scaling.md"
CRD = yaml.safe_load(next((CHART / "crds").glob("*.yaml")).read_text())["spec"]["versions"][0]["schema"]["openAPIV3Schema"]
VALUES = yaml.safe_load((CHART / "values.yaml").read_text())
RELEASED = {i["name"]: i for i in yaml.safe_load((ROOT / ".github" / "workflows" / "release.yml").read_text())
            ["jobs"]["build"]["strategy"]["matrix"]["include"]}       # each image: context, and file and build-args if any
# Why a central forecast is or is not in use (the PredictionReady reasons of k8s-operator/controllers/central_forecast.go).
REASONS = ("NetBenefit", "EvidenceCollecting", "NoNetBenefit", "NotReleased", "NotEvaluated", "CadenceTooSlow",
           "ForecastMissing", "RateUnavailable", "DeadlinePassed")


def blocks(path, lang):
    return re.findall(rf"^```{lang}\n(.*?)^```$", path.read_text(), re.M | re.S)


def prose(path):
    return re.sub(r"^```.*?^```$", "", path.read_text(), flags=re.M | re.S)


def manifests(path=PAGE):
    return [yaml.safe_load(b.replace("<registry>", "registry.example.com")) for b in blocks(path, "yaml")]


def autoscaler():
    (pa,) = [m for m in manifests() if m.get("kind") == "PredictiveAutoscaler"]
    return pa


def values_blocks():
    return [m for m in manifests() if "kind" not in m]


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
        "operator": "registry.example.com/predictive-autoscaler-operator:dev",
        "forecaster": "registry.example.com/predictive-autoscaler-forecaster-statistical:dev"}
    assert not by_kind(docs, "CronJob")
    assert {"name": "CENTRAL_FORECAST_USE", "value": "enabled"} in containers["operator"]["env"]


def test_the_other_values_blocks_go_on_top_and_the_alerts_come_with_their_scrapes(tmp_path):
    base, *extra = values_blocks()
    assert extra
    for block in extra:
        docs = helm(_merge(base, block), tmp_path)
        assert by_kind(docs, "PrometheusRule") and by_kind(docs, "ServiceMonitor")


@pytest.mark.parametrize("page", [PAGE, DOCS / "getting-started.md"])
def test_every_image_the_values_name_is_built_as_the_release_builds_it_and_pushed(page):
    commands = "\n".join(blocks(page, "sh")).replace("\\\n", " ")
    images = {(i["repository"].rsplit("/", 1)[1], i["tag"]) for m in manifests(page) for i in (m.get("images") or {}).values()}
    if page != PAGE:                                       # its values are the legacy engine's; it builds both engines
        images.add(("predictive-autoscaler-forecaster-statistical", "dev"))
    assert len(images) >= 2
    for name, tag in images:
        ref, release = f"<registry>/{name}:{tag}", RELEASED[name]
        (build,) = re.findall(rf"^docker build (.*)-t {re.escape(ref)} (\S+)$", commands, re.M)
        options = {o: v for o, v in re.findall(r"(-f|--build-arg) ([^ (]+(?:\([^)]*\))?)", build[0])}
        assert (build[1], options.pop("-f", None)) == (release["context"], release.get("file")), build
        assert options == ({"--build-arg": "SOURCE_TREE=$(git rev-parse HEAD)"} if "build-args" in release else {}), build
        assert (ROOT / release.get("file", f"{release['context']}/Dockerfile")).is_file()
        assert f"\ndocker push {ref}\n" in commands


def test_the_autoscaler_starts_in_recommend_mode_with_every_setting_a_forecast_needs():
    pa = autoscaler()
    assert not [p for p in leaves(pa["spec"]) if crd_field(f"spec.{p}") is None]
    s = resolve_settings(pa)                               # the forecasting service's own reading of these settings
    assert (s.engine, s.sample_interval_seconds, s.update_interval_seconds, s.families) == (
        "statistical", 60, 60, ("seasonalNaive",))
    assert pa["spec"]["mode"] == "Recommend"
    # Both intervals written out: the API server fills in 300 for a missing updateIntervalSeconds.
    assert {"metrics.requests.capacityPerReplica", "prediction.sampleIntervalSeconds", "prediction.updateIntervalSeconds",
            "prediction.minLeadSeconds", "prediction.predictiveExtra.maxReplicas", "prediction.predictiveExtra.maxPercent",
            "behavior.startup.fallbackDelaySeconds", "behavior.centralForecast.shortageCost",
            "behavior.scaleDown.demandMemorySeconds"} <= set(leaves(pa["spec"]))


def test_every_setting_of_the_autoscaler_is_explained():
    text = prose(PAGE)
    for path in leaves(autoscaler()["spec"]):
        assert re.search(rf"`[\w.]*\b{path.rsplit('.', 1)[-1]}\b", text), path


def test_the_query_keeps_a_real_zero_only_while_the_target_is_scraped():
    query = autoscaler()["spec"]["metrics"]["requests"]["source"]["query"]
    assert re.search(r"\bor 0 \* sum\(up\{.*\} == 1\)$", query), query
    assert "vector(0)" in prose(PAGE)                      # the warning
    assert not [b for lang in ("yaml", "sh", "promql") for b in blocks(PAGE, lang) if "vector(0)" in b]


# --- what the page says --------------------------------------------------------------------------------------------

@pytest.mark.parametrize("reason", REASONS)
def test_every_reason_of_a_central_forecast_is_explained(reason):
    assert re.search(rf"^\| `{reason}`", PAGE.read_text(), re.M)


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

def anchors(path):
    return {re.sub(r"[^\w\- ]", "", h.lower()).replace(" ", "-") for h in re.findall(r"^#+ (.+)$", prose(path), re.M)}


@pytest.mark.parametrize("name", sorted(p.name for p in DOCS.glob("*.md")))
def test_every_link_between_the_documents_resolves(name):
    for target, anchor in re.findall(r"\]\(([^)#:\s]*)(?:#([^)]+))?\)", prose(DOCS / name)):
        path = (DOCS / target).resolve() if target else DOCS / name
        assert path.exists(), target
        assert not anchor or path.suffix != ".md" or anchor in anchors(path), f"{target}#{anchor}"


@pytest.mark.parametrize("name", ["README.md", "getting-started.md", "helm.md", "user-guide.md"])
def test_the_documents_a_new_user_reads_lead_to_the_page(name):
    assert "(predictive-scaling.md" in (DOCS / name).read_text()


def test_the_dashboards_help_sends_the_statistical_engine_to_the_page_and_not_to_a_training():
    help_text = json.loads((CHART / "dashboards" / "overview.json").read_text())["panels"][0]["options"]["content"]
    (step,) = [line for line in help_text.splitlines() if "training.targets" in line]
    assert "engine `legacyLstm` only" in step and "docs/predictive-scaling.md" in step
