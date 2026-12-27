"""docs/predictive-scaling.md, the walkthrough from nothing to predictive scaling with the statistical engine.

A new user copies its YAML and commands as they stand. Pins that the values render and install what the page says, that
the autoscaler's settings are the ones the forecasting service accepts and each is explained, that every field, chart
value, reason, link and anchor it names exists, and that the other documents lead to it. Whether the API server takes
the autoscaler and the patches (schema and CEL rules) is tested on a real one:
k8s-operator/controllers/docs_envtest_test.go."""

import json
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
from functools import partial
from pathlib import Path

import pytest
import yaml

from forecasting.contracts import resolve_settings
from tests.test_chart import CHART, _merge, by_kind, helm

ROOT = Path(__file__).resolve().parents[2]
DOCS = ROOT / "docs"
PAGE = DOCS / "predictive-scaling.md"
CONTROLLERS = ROOT / "k8s-operator" / "controllers"
CRD = yaml.safe_load(next((CHART / "crds").glob("*.yaml")).read_text())["spec"]["versions"][0]["schema"]["openAPIV3Schema"]
VALUES = yaml.safe_load((CHART / "values.yaml").read_text())
RELEASED = {i["name"]: i for i in yaml.safe_load((ROOT / ".github" / "workflows" / "release.yml").read_text())
            ["jobs"]["build"]["strategy"]["matrix"]["include"]}       # each image: context, and file and build-args if any
# Why a central forecast is or is not in use (the PredictionReady reasons of k8s-operator/controllers/central_forecast.go).
REASONS = ("NetBenefit", "EvidenceCollecting", "NoNetBenefit", "NotReleased", "NotEvaluated", "CadenceTooSlow",
           "ForecastMissing", "RateUnavailable", "DeadlinePassed")


INSTALL_PAGES = ["predictive-scaling.md", "getting-started.md", "user-guide.md"]        # each with its own values file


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


@pytest.mark.parametrize("page", [PAGE, DOCS / "getting-started.md"])
def test_every_image_the_values_name_is_built_as_the_release_builds_it_and_pushed(page):
    commands = "\n".join(blocks(page, "sh")).replace("\\\n", " ")
    images = {i["repository"].rsplit("/", 1)[1] for m in manifests(page) for i in (m.get("images") or {}).values()}
    if page != PAGE:                                       # its values are the legacy engine's; it builds both engines
        images.add("predictive-autoscaler-forecaster-statistical")
    assert len(images) >= 2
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
QUERY_PAGES = ["predictive-scaling.md", "getting-started.md", "user-guide.md", "configuration.md"]


def sample_queries(path):
    """Every complete request-rate query of a page: of its autoscalers and sources, and its PromQL blocks."""
    def queries(node):
        if isinstance(node, dict):
            for k, v in node.items():
                yield from [v] if k == "query" else queries(v)
    found = [q for m in manifests(path) for q in queries(m)] + [b for b in blocks(path, "promql") if "rate(" in b]
    return [re.sub(r"\s+", " ", q).strip() for q in found]


def seconds(duration):
    return int(duration[:-1]) * {"s": 1, "m": 60, "h": 3600}[duration[-1]]


@pytest.mark.parametrize("name", QUERY_PAGES)
def test_every_sample_query_is_one_of_the_two_guarded_forms(name):
    queries, forms = sample_queries(DOCS / name), [PROMETHEUS, VICTORIAMETRICS] + [REAL_ZERO] * (name == "configuration.md")
    assert queries
    for q in queries:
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
    for q in sample_queries(PAGE):                         # the page says: for a scrape every 15 seconds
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


def test_an_upgrade_begins_with_new_images_and_ends_with_a_look_at_the_pods():
    # The tag must change: the images of a source build are not pulled again under the old one, and no pod is replaced.
    first = DOCS.joinpath("upgrading.md").read_text().split("\n## ")[1]
    commands = "\n".join(code(first, "sh")).replace("\\\n", " ")
    steps = [commands.index(c) for c in ("TAG=$(git rev-parse --short=12 HEAD)", "docker build ", "docker push ",
                                         " apply --server-side --force-conflicts -f charts/predictive-autoscaler/crds/",
                                         " upgrade pa charts/predictive-autoscaler ", " get pods ")]
    assert steps == sorted(steps) and "my-values.yaml" in first and ".image" in commands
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
    stays_out = lost_alone(last) or saw(itself[2], seen) and lost_alone(itself)
    return "NetBenefit" if pays(price * sums[0], sums[1]) and not stays_out else "NoNetBenefit", sums


def the_rule(status, price, today, live=True):
    """The verdict of a UTC day: from the seven days before it, and from what the operator saw itself on the last of them."""
    ago = {n: [d for d in status[n] if d["date"] == str(today - timedelta(days=1))] for n in ("days", "live")}
    loss = {d["date"]: d["extraReplicaSeconds"] - price * d["shortageSavedSeconds"] for d in status["days"]}
    known = {d["date"] for d in status["days"] if d["measuredSeconds"] >= 0.9 * 86400}
    evidence = {d["date"] for d in status["days"] if d["date"] in known and d["forecastSeconds"] >= 0.5 * 86400}
    if len(evidence) < 3 or not known & {d["date"] for d in ago["days"]}:
        return "EvidenceCollecting"
    if sum(v for d, v in loss.items() if d in evidence or v > 0) >= 0:
        return "NoNetBenefit"
    alone = ago["days"] + [d for d in ago["live"] if live and d["measuredSeconds"] >= 0.9 * 86400]
    return "NoNetBenefit" if any(100 * (d["extraReplicaSeconds"] - price * d["shortageSavedSeconds"]) > d["replicaSeconds"] for d in alone) \
        else "NetBenefit"


def some_status(rng, price, today):
    """Up to seven days of a replay, and what the operator compared itself yesterday and today: known or not, on the edge of every bound."""
    def some_day(ago):
        measured = rng.choice([86340, 86340, 86340, 86340, 77760, 77759, 40000])
        forecast = min(measured, rng.choice([measured, measured, measured, 43200, 43199, 0]))
        saved, pods = rng.choice([-300, -20, 0, 0, 20, 300, 5000]), 500 * rng.randrange(400, 900)
        gain = rng.choice([-pods, -pods // 100 - 1, -pods // 100, -1, 0, 1, 1000, pods // 100, pods, pods])
        return dict(zip(NUMBERS, [saved, price * saved - gain, measured, forecast, pods]), date=str(today - timedelta(days=ago)))
    return {"days": [some_day(ago) for ago in sorted(rng.sample(range(1, 8), rng.choice([4, 6, 7, 7])), reverse=True)],
            "live": [some_day(ago) for ago in rng.choice([[], [0], [1, 0], [1, 0], [1, 0]])]}


def test_the_sum_in_the_guide_is_the_operators_rule():
    rng, today, seen = random.Random(1), day(2026, 12, 26), Counter()
    for _ in range(4000):
        price = rng.choice([1, 15, 120])
        status = some_status(rng, price, today)
        lines, live, want = printed(status, "days"), printed(status, "live"), the_rule(status, price, today)
        got, (saved, extra) = as_the_guide_says(lines, live, price, today)
        assert got == want, "\n".join([f"price {price}", *lines, "live", *live])
        seen[want] += 1
        seen["negative"] += saved < 0
        seen["a division misleads"] += saved < 0 and extra < 0 and (price > extra / saved) != (price * saved > extra)
        seen["what the operator saw decides"] += want != the_rule(status, price, today, live=False)
    assert len(seen) == 6 and min(seen.values()) > 50, seen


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
    status = said(DOCS / "configuration.md", "#### The evidence in the status")
    assert CENTRAL["outages"]["maxItems"] == constant("centralMaxOutages") == 50
    assert constant("centralWindowDays") + 2 == 9
    assert "at most 50. Of more, the oldest is dropped when it ended more than nine days ago. Otherwise the two oldest become one" in status
    assert "**`live[]`** is the present day and the one before it" in status
    assert f"decisions more than {constant('centralMaxStep')} seconds apart" in text
    assert f"A decision at least every {constant('centralMaxStep')} seconds" in text
    assert constant("centralMaxGap") == 300 and "After more than five minutes without a recorded rate" in text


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
    assert f"Until the operator has watched {starts} pod starts within seven days, since the last release and its own last restart" in limits
    assert "With fewer starts it always does" in limits
    assert f"`behavior.startup.fallbackDelaySeconds` until {starts} starts were measured within seven days" in rules and "keep it close to what your pods take" in rules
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
    assert f"Not used for decisions without `prediction.families: [seasonalNaive]`, with `prediction.historyDays` below {least}, or unless" in guide
    notes = (CHART / "templates" / "NOTES.txt").read_text()
    assert "spec.prediction.families: [seasonalNaive]" in notes
    assert autoscaler()["spec"]["prediction"]["families"] == ["seasonalNaive"]
    assert resolve_settings(autoscaler()).history_days >= least            # it leaves the default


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


def test_the_central_forecast_is_one_revision_in_the_notes_for_an_upgrade():
    page = (DOCS / "upgrading.md").read_text()
    revisions = [int(n) for n in re.findall(r"^## .*\(CRD revision (\d+)\)$", page, re.M)]
    assert revisions == [10, 6, 5, 4]                                       # 7 to 9 were never released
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
    assert re.findall(r"(\d+) = +", listed) == ["1", "2", "3", "4", "5", "6", "10"]
    assert "10 = adds `spec.behavior.centralForecast` and `status.centralForecast`" in listed and constant("RequiredCRDRevision", "crd_gate.go") == 10


# --- the other documents ---------------------------------------------------------------------------------------------

def test_going_back_to_the_other_engine_does_not_rely_on_a_helm_rollback():
    # Helm before 3.22 stops there: the claim that the chart keeps is not part of the release it leaves.
    switching = re.search(r"^- \*\*Switching:\*\* (.*?)(?=^- )", (DOCS / "helm.md").read_text(), re.M | re.S)[1]
    assert "`helm upgrade -f" in switching and re.search(r"`helm rollback`[^.]*3\.22", switching)


UNRELEASED = r"no release is published yet|not available yet|no published (?:release )?(?:images|releases)|come with v0\.1\.0"


def test_the_release_steps_name_every_page_that_says_there_is_no_release():
    pages = {str(p.relative_to(ROOT)) for p in (*ROOT.glob("*.md"), *DOCS.glob("*.md"), *ROOT.glob("quickstart/*.md"))
             if p.name != "releasing.md" and re.search(UNRELEASED, re.sub(r"\s+", " ", p.read_text()), re.I)}
    step = re.search(r"^1\. (.*?)^2\. ", section(DOCS / "releasing.md", "## Steps"), re.M | re.S)[1]
    assert len(pages) >= 6 and set(re.findall(r"`((?:docs/)?[\w-]+\.md)`", step)) - {"docs/upgrading.md"} == pages


def test_the_dashboards_help_sends_the_statistical_engine_to_the_page_and_not_to_a_training():
    help_text = json.loads((CHART / "dashboards" / "overview.json").read_text())["panels"][0]["options"]["content"]
    (step,) = [line for line in help_text.splitlines() if "training.targets" in line]
    assert "engine `legacyLstm` only" in step and "docs/predictive-scaling.md" in step
