"""docs/predictive-scaling.md, the walkthrough from nothing to predictive scaling with the statistical engine.

A new user copies its YAML and commands as they stand. Pins that the values render and install what the page says, that
the autoscaler's settings are the ones the forecasting service accepts and each is explained, that every field, chart
value, reason, link and anchor it names exists, and that the other documents lead to it. Whether the API server takes
the autoscaler and the patches (schema and CEL rules) is tested on a real one:
k8s-operator/controllers/docs_envtest_test.go."""

import json
import os
import re
import shutil
import subprocess
import textwrap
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


def test_the_upgrade_notes_say_what_revision_8_newly_refuses():
    rules = " ".join(r["message"] for r in CRD["properties"]["spec"]["x-kubernetes-validations"] if "centralForecast" in r["message"])
    note = section(DOCS / "upgrading.md", "## Evidence from history for the central forecast (CRD revision 8)").split("\n\n")[0]
    for field in ("prediction.engine", "prediction.sampleIntervalSeconds", "prediction.updateIntervalSeconds"):
        assert field in rules and field in note
    assert "`mode: Recommend`" in note                     # not even switching it off is accepted before that
    assert "refuses" not in section(DOCS / "upgrading.md", "## Central forecast, preview (CRD revision 7)").split("revision 8")[0]


def test_the_upgrade_note_of_revision_9_names_the_points_that_concern_others():
    """Whoever does not use the central forecast reads the first sentence and skips the rest."""
    note = section(DOCS / "upgrading.md", "## What counts as evidence for the central forecast (CRD revision 9)")
    first, *points = (" ".join(p.split()) for p in re.split(r"^- |\n\n", note, flags=re.M) if p.strip())
    others = [i for i, p in enumerate(points) if "every autoscaler" in p]
    assert others == [len(points) - 2] and points[-1].startswith("**Decisions now start")
    assert "The last two points concern others" in first and "every autoscaler" in first and "engine `statistical`" in first


def test_a_watched_day_is_left_to_the_replay_by_the_first_lead_and_by_other_settings():
    text = " ".join(section(DOCS / "configuration.md", "#### Evidence from the recorded demand").split())
    (after,) = re.findall(r"`observedSeconds` is the time between two decisions of the same operator process (.{330})", text)
    assert "first lead" in after and "settings" in after and "864 seconds of outage" in after, after


def test_the_pages_say_that_yesterday_has_to_be_known():
    """Whether the operator missed it whole or in part, and whether it can be replayed or not."""
    text = " ".join(section(DOCS / "configuration.md", "### Central forecast (preview)").split())
    (rule,) = re.findall(r"On a day the central forecast may be used only if (.*?) - `status", text)
    assert "yesterday alone did not lose more than 1 %" in rule and "nobody knows whether it lost: it was measured for less than 90 %, or an outage hides it" in rule
    (missed,) = re.findall(r"When it was away all day yesterday, (.*?) \*\*", text)
    assert missed.startswith("the forecast stays out until that day is replayed") and "a part of yesterday" in missed
    assert "more than a tenth is missing" in missed and "the forecast stays out today" in missed and "cannot be replayed" in missed
    guide = " ".join(section(PAGE, "## 5. Read the status").split())
    assert "After a change, and after a day that it missed whole, the forecast is out until the replay" in guide
    assert "When more than a tenth of a day is missing, the forecast stays out on the next one." in guide
    upgrade = " ".join(section(DOCS / "upgrading.md", "## What counts as evidence for the central forecast (CRD revision 9)").split())
    assert "The forecast stays out on the day after one that was measured for less than 90 %." in upgrade


def test_the_pages_say_what_becomes_of_an_outage():
    """It outlives a wrong clock, other settings, another workload and a time without decisions. When the evidence did not see it, its day
    counts only against the forecast, and the forecast is out on the next one. When it did, the rest of the day counts as ever."""
    text = " ".join(section(DOCS / "configuration.md", "### Central forecast (preview)").split())
    (clock,) = re.findall(r"No time is compared twice when the operator's clock is set back(.*?) - \*\*", text)
    assert "An outage is written down whatever the clock says." in clock and "as an outage of the present day" in clock
    ((day, kept),) = re.findall(r"\*\*An outage hides a day\.\*\* (.*?) Outages are written down from the first decision(.*?) \*\*", text)
    assert "more than 864 seconds" in day and "the replay of it is no evidence" in day and "it stays out on the day after it" in day
    assert "seems to have saved on it does not count. What it seems to have lost does" in day
    assert "no lead" in kept and "an invalid query" in kept and "whatever the target or the query becomes" in kept
    assert "they can only keep the forecast out" in kept
    guide = " ".join(section(PAGE, "## 5. Read the status").split())
    assert re.search(r"more than 864 seconds of that, .* it counts only if the forecast lost on it, and the forecast stays out on the next day\. .*another Deployment", guide)
    upgrade = " ".join(section(DOCS / "upgrading.md", "## What counts as evidence for the central forecast (CRD revision 9)").split())
    ((name, change),) = re.findall(r"- \*\*(An outage [^*]*)\*\* (.*?) - \*\*", upgrade)
    assert "that the evidence did not see" in name and "before the evidence started again, or while the query was invalid or forecasting switched off" in change
    assert "counts only against the forecast" in change
    assert "When the evidence has seen the outage, that time is not compared, and the rest of the day counts, unless the forecast did worse" in change


def test_the_pages_say_what_a_loss_counts():
    """A loss counts whoever saw it, what was saved only on a day of evidence, and the recording only for what the operator missed."""
    code = (CONTROLLERS / "central_forecast.go").read_text(encoding="utf-8")
    (hidden,) = re.findall(r"centralMaxHidden = (\d+)", code)
    text = " ".join(section(DOCS / "configuration.md", "#### Evidence from the recorded demand").split())
    (rule,) = re.findall(r"\*\*A loss counts, whoever saw it\.\*\* (.*?) \*\*", text)
    assert "What it saved counts only on a day that is evidence." in rule and "but they do not let it in" in rule
    assert f"When more than {hidden} seconds (1 %) of it are missing in what the operator measured, and the forecast did worse in it" in rule
    assert "(`recorded`)" in rule
    assert "A day that the operator watched whole is judged by what it saw" in rule
    assert "Until the replay comes" in rule and "the operator has only what it measured" in rule
    assert f"after an outage of more than {hidden} seconds, a forecast that only just pays may stay out for up to a week" in rule
    guide = " ".join(section(PAGE, "## 5. Read the status").split())
    assert f"When it has over {hidden} seconds more than `measured`, and the forecast did worse in it, it is judged instead." in guide
    assert "recorded={.recorded}" in guide and "of the others each one on which the forecast lost" in guide
    upgrade = " ".join(section(DOCS / "upgrading.md", "## What counts as evidence for the central forecast (CRD revision 9)").split())
    ((name, change),) = re.findall(r"- \*\*(A loss counts, however little of its day is known)\.\*\*(.*?) - \*\*", upgrade)
    assert f"more than {hidden} seconds" in change and "may be out for up to a week" in change


def test_the_pages_say_that_a_restart_forgets_the_measured_starts():
    """The fallback decides then, also about the evidence: too high a one makes the forecast look better than it is."""
    starts = re.search(r"startupMinSamples\s+= (\d+)", (CONTROLLERS / "startup.go").read_text(encoding="utf-8")).group(1)
    text = " ".join(section(DOCS / "configuration.md", "### Central forecast (preview)").split())
    (rule,) = re.findall(r"\*\*The measured start times do not survive a restart\.\*\* (.*?) - No time", text)
    assert f"`behavior.startup.fallbackDelaySeconds` until {starts} starts were measured" in rule and "keep it close to what your pods take" in rule
    guide = " ".join(section(PAGE, "## 7. When something fails").split())
    assert f"`fallbackDelaySeconds` applies until {starts} of them are known" in guide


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
