"""The built-in Help / User Guide (B10): docs/user-guide.md and the chart's optional Grafana "Help & Overview" dashboard.

Pins that the dashboard renders only when asked, that its first panel is the Help text and points at the guide, that it
uses only metrics the operator really exports (k8s-operator/controllers/metrics.go) or the forecasting service's
forecast-quality collector defines (ml-engine/forecasting/metrics.py, each queried on its own scrape job) and no
hard-coded data source, and that the guide and the Help panel cover every alert rule and every documented condition
type and reason."""

import json
import re
import textwrap
from pathlib import Path

import pytest
import yaml

from tests.test_chart import BASE, _merge, by_kind, helm, render  # noqa: F401  (render is a fixture)

ROOT = Path(__file__).resolve().parents[2]
GUIDE = ROOT / "docs" / "user-guide.md"
DASHBOARD = ROOT / "charts" / "predictive-autoscaler" / "dashboards" / "overview.json"
METRICS_GO = ROOT / "k8s-operator" / "controllers" / "metrics.go"
HELPERS = ROOT / "charts" / "predictive-autoscaler" / "templates" / "_helpers.tpl"
CONFIGURATION = ROOT / "docs" / "configuration.md"
INSTALL_SELECTOR = 'job="${installation}-operator-metrics", pa_install_namespace="$install_namespace"'
FORECASTER_SELECTOR = 'job="${installation}-forecaster", pa_install_namespace="$install_namespace"'
TITLE = "Predictive Autoscaler — Help & Overview"


def dashboard_configmaps(docs):
    return [d for d in by_kind(docs, "ConfigMap")
            if d["metadata"]["labels"].get("app.kubernetes.io/component") == "dashboards"]


def embedded(cm):
    (key,) = cm["data"]
    return key, json.loads(cm["data"][key])


@pytest.fixture(scope="module")
def dashboard():
    return json.loads(DASHBOARD.read_text())


def help_text(dashboard):
    return dashboard["panels"][0]["options"]["content"]


STAGE_METRICS_GO = METRICS_GO.with_name("stage_metrics.go")


def _metric_names(path):
    return set(re.findall(r'Name:\s*"(predictive_autoscaler_[a-z0-9_]+)"', path.read_text()))


def operator_metric_names():
    return _metric_names(METRICS_GO) | _metric_names(STAGE_METRICS_GO)


def forecaster_metric_names():
    from forecasting.metrics import METRIC_NAMES
    return set(METRIC_NAMES)


def alert_names():
    names = re.findall(r'"alert" "([A-Za-z]+)"', HELPERS.read_text())
    assert len(names) >= 7, names
    return names


# --- the chart -----------------------------------------------------------------------------------------------------

def test_the_dashboard_is_opt_in(render):
    assert not dashboard_configmaps(render())


def test_the_dashboard_configmap_carries_the_sidecar_label_and_valid_json(render):
    docs = render({"dashboards": {"enabled": True, "labels": {"team": "platform"},
                                  "annotations": {"grafana_folder": "Predictive Autoscaler"}}})
    (cm,) = dashboard_configmaps(docs)
    meta = cm["metadata"]
    assert meta["labels"]["grafana_dashboard"] == "1" and meta["labels"]["team"] == "platform"
    assert meta["annotations"] == {"grafana_folder": "Predictive Autoscaler"}
    assert meta["namespace"] == "pa-system"
    key, got = embedded(cm)
    assert key == f"{got['uid']}.json" and re.fullmatch(r"pa-help-[0-9a-f]{12}", got["uid"])
    assert got["title"] == f"{TITLE} (pa-system/pa)"
    current = {v["name"]: v["current"] for v in got["templating"]["list"]}
    assert current["install_namespace"]["value"] == "pa-system"
    assert current["installation"]["value"] == "pa-predictive-autoscaler"
    # apart from the release-derived identity and default selection, the shipped JSON is embedded unchanged
    want = json.loads(DASHBOARD.read_text())
    for d in (got, want):
        d.pop("uid"), d.pop("title")
        for v in d["templating"]["list"]:
            v.pop("current", None)
    assert got == want


def test_each_release_gets_its_own_dashboard_identity(tmp_path):
    values = _merge(BASE, {"dashboards": {"enabled": True}})
    ids = set()
    for release in ("pa", "pb"):
        (cm,) = dashboard_configmaps(helm(values, tmp_path, release=release))
        key, got = embedded(cm)
        ids.add((key, got["uid"], got["title"]))
    assert len({k for k, _, _ in ids}) == len({u for _, u, _ in ids}) == len({t for _, _, t in ids}) == 2


def test_the_sidecar_label_can_be_dropped_and_unknown_keys_are_rejected(render):
    (cm,) = dashboard_configmaps(render({"dashboards": {"enabled": True, "labels": {"grafana_dashboard": None,
                                                                                    "dashboards": "pa"}}}))
    assert "grafana_dashboard" not in cm["metadata"]["labels"] and cm["metadata"]["labels"]["dashboards"] == "pa"
    assert render({"dashboards": {"enabled": True, "folder": "x"}}, check=False).returncode != 0


def test_the_notes_point_at_the_guide_and_the_dashboard():
    notes = (ROOT / "charts" / "predictive-autoscaler" / "templates" / "NOTES.txt").read_text()
    assert "docs/user-guide.md" in notes
    assert TITLE in notes and ".Values.dashboards.enabled" in notes
    assert "in your checkout: docs/user-guide.md" in notes


# --- the dashboard -------------------------------------------------------------------------------------------------

def test_the_first_panel_is_the_help_text_linking_the_guide(dashboard):
    first = dashboard["panels"][0]
    assert first["type"] == "text" and first["title"] == "Help / User Guide"
    assert first["options"]["mode"] == "markdown"
    assert "docs/user-guide.md" in first["options"]["content"]
    assert "In your checkout: `docs/user-guide.md`" in first["options"]["content"]
    assert min(p["gridPos"]["y"] for p in dashboard["panels"]) == first["gridPos"]["y"] == 0
    assert any("docs/user-guide.md" in link["url"] for link in dashboard["links"])


def test_the_dashboard_identity(dashboard):
    assert dashboard["uid"] == "pa-help-overview" and dashboard["title"] == TITLE
    names = {v["name"]: v for v in dashboard["templating"]["list"]}
    assert names["datasource"]["type"] == "datasource" and names["datasource"]["query"] == "prometheus"
    assert {"install_namespace", "installation", "namespace", "autoscaler", "application"} <= set(names)


def test_every_query_is_limited_to_one_installation(dashboard):
    queries = [t["expr"] for p in dashboard["panels"] for t in p.get("targets", [])]
    queries += [v["query"]["query"] for v in dashboard["templating"]["list"]
                if v["type"] == "query" and v["name"] not in ("install_namespace", "installation")]
    assert len(queries) > 15
    for q in queries:
        selectors = len(re.findall(r"(?<!\$)\{", q))  # label selectors, not ${variables}
        if q.startswith("up{"):
            assert 'pa_install_namespace="$install_namespace"' in q and "${installation}-" in q, q
        else:
            assert q.count(INSTALL_SELECTOR) + q.count(FORECASTER_SELECTOR) == selectors, q
        for name in re.findall(r"\b(predictive_autoscaler_[a-z0-9_]+)\{", q):   # each on its own scrape job
            own = FORECASTER_SELECTOR if name in forecaster_metric_names() else INSTALL_SELECTOR
            assert f"{name}{{{own}" in q, q
    legends = [t["legendFormat"] for p in dashboard["panels"] if p["type"] == "timeseries" for t in p["targets"]]
    assert all("{{namespace}}/{{application}}" in lf or "{{namespace}}/{{autoscaler}}" in lf
               or "{{pa_install_namespace}} {{job}}" in lf for lf in legends)


def test_every_metric_the_dashboard_uses_is_exported_by_the_operator(dashboard):
    used = set(re.findall(r"predictive_autoscaler_[a-z0-9_]*[a-z0-9]", json.dumps(dashboard)))
    assert len(operator_metric_names()) >= 15, operator_metric_names()
    exported = operator_metric_names() | forecaster_metric_names()
    assert used and used <= exported, used - exported
    exprs = [t["expr"] for p in dashboard["panels"] for t in p.get("targets", [])]
    other = {m for e in exprs for m in re.findall(r"\b([a-z_:][a-z0-9_:]*)\s*\{", e)} - exported
    assert other <= {"up"}, other


def test_no_hard_coded_datasource_uid(dashboard):
    def walk(node):
        if isinstance(node, dict):
            ds = node.get("datasource")
            if isinstance(ds, dict):
                yield ds
            elif isinstance(ds, str):
                yield {"uid": ds}
            for v in node.values():
                yield from walk(v)
        elif isinstance(node, list):
            for v in node:
                yield from walk(v)
    refs = list(walk(dashboard))
    assert refs
    assert all(r.get("uid") in ("${datasource}", "$datasource") for r in refs), refs
    assert "__inputs" not in dashboard


# --- the guide -----------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("alert", alert_names())
def test_every_alert_is_explained_in_the_guide_and_the_help_panel(dashboard, alert):
    assert alert in GUIDE.read_text()
    assert alert in help_text(dashboard)


def documented_condition_terms():
    row = next(line for line in CONFIGURATION.read_text().splitlines() if line.startswith("| `conditions` |"))
    terms = set(re.findall(r"`([A-Za-z]+)`", row)) - {"conditions"}
    assert {"Ready", "ForecastAvailable", "ScaleDownHeadroom", "ReplicaWriter", "GuardAborted"} <= terms, terms
    return sorted(terms)


def test_every_condition_reason_the_operator_sets_is_documented():
    listed = re.search(r"conditionReasons = \[\]string\{(.*?)\n\t\}", STAGE_METRICS_GO.read_text(), re.S).group(1)
    reasons = set(re.findall(r'"([A-Za-z]+)"', listed))
    assert {"ReconcileCompleted", "RolloutUnreadable", "CadenceTooSlow"} <= reasons
    assert not reasons - set(documented_condition_terms())


@pytest.mark.parametrize("term", documented_condition_terms())
def test_every_documented_condition_type_and_reason_is_in_the_guide(term):
    assert re.search(rf"\b{term}\b", GUIDE.read_text()), term


def test_the_docs_index_and_the_readme_link_the_guide():
    index = (ROOT / "docs" / "README.md").read_text()
    rows = [line for line in index.splitlines() if line.startswith("| [")]
    assert rows[0].startswith("| [user-guide.md](user-guide.md)")
    assert "(docs/user-guide.md)" in "\n".join((ROOT / "README.md").read_text().splitlines()[:10])


@pytest.mark.parametrize("name", ["configuration", "helm", "upgrading", "user-guide"])
def test_five_minutes_are_not_all_that_a_wrong_forecast_costs(name):
    """What a decision asked for stays for five minutes, and then its pods go step by step. Whoever reads of the five
    minutes reads the rest, too."""
    text = " ".join((ROOT / "docs" / f"{name}.md").read_text().split())
    (after,) = re.findall(r"(?:of the last (?:5|five) minutes asked for|asked for stays? for five minutes)(.{300})", text)
    assert "step by step" in after, after


def test_every_metric_the_guide_names_is_exported_by_the_operator():
    named = set(re.findall(r"predictive_autoscaler_[a-z0-9_]*[a-z0-9]", GUIDE.read_text()))
    exported = operator_metric_names() | forecaster_metric_names()
    assert named and named <= exported, named - exported


def test_the_guide_names_every_stage_metric():
    # The series a dashboard follows one autoscaler with (stage_metrics.go): each is explained in the guide.
    stage, guide = _metric_names(STAGE_METRICS_GO), GUIDE.read_text()
    assert len(stage) >= 18 and not stage & _metric_names(METRICS_GO)
    assert all(re.search(rf"`{name}[`{{]", guide) for name in stage), sorted(
        name for name in stage if not re.search(rf"`{name}[`{{]", guide))


def test_the_guide_and_the_dashboard_cover_every_forecast_quality_metric(dashboard):
    guide = GUIDE.read_text()
    assert all(name in guide for name in forecaster_metric_names()), forecaster_metric_names() - set(
        re.findall(r"predictive_autoscaler_forecast_[a-z0-9_]*[a-z0-9]", guide))
    assert not forecaster_metric_names() & operator_metric_names()        # never a reused operator name or meaning
    text = help_text(dashboard)
    assert "not** forecast accuracy" in text and "Recommend still makes no writes" in text


def test_a_deployment_becomes_a_rollout_in_an_order_that_keeps_the_pods():
    (part,) = re.findall(r"^#### A Deployment that becomes a Rollout\n(.*?)^## ", GUIDE.read_text(), re.M | re.S)
    steps = re.findall(r"^\d\. (.*(?:\n   .*)*)", part, re.M)
    order = ["Allow Rollouts", "Create the Rollout beside the Deployment, **with the same name**", "Wait until the pods of the Rollout are Ready",
             "Name the Rollout in the autoscaler", "Wait until `Ready` is at least `Calculated` in `kubectl get pa`, for the Rollout", "Only now delete the Deployment"]
    assert [s[:len(o)] for s, o in zip(steps, order)] == order and len(steps) == len(order), steps


@pytest.mark.parametrize("page,said", [
    ("configuration.md", ["set `mode: Recommend` until the good one serves", "Set `abortScaleDownDelaySeconds: 0` in a blue-green Rollout with a `postPromotionAnalysis`",
                          "With any other value (30 by default) Argo's controller removes the pods of the aborted version", "until every pod of its own is Ready",
                          "undo web --to-revision=<n>`", "except a canary whose size a step `setCanaryScale` fixes", "`ControllerBehind`: the controller has not taken note",
                          "abort it, and then take the pause away as well", "Another writer is not held back", "`maxUnavailable: 0` avoids that",
                          "it follows no new count until the pause is gone", "A canary without a router is scaled on after an abort", "[tried](limitations.md) with the controller of v1.10.1",
                          "**Promote a blue-green release when all pods of its preview are Ready.**",
                          "**After an abort, put the stable pod template back**", "`canaryService` to the stable pods"]),
    ("user-guide.md", ["`rollout` in place of `deployment` or `deploy`", "(`scale rollout web`)", "or `rollouts/scale` for a Rollout",
                       "from a router or as the active one of a blue-green release", "or that of the next peak if the demand is about to rise",
                       "`scaleDown: progressively` starts pods of the Deployment again for a while at each scale-out",
                       "**Promote a blue-green release when all pods of its preview are Ready.**",
                       "**After an abort, put the last good version back**", "`abortScaleDownDelaySeconds` to 0. With any other value", "--to-revision=<n>`"]),
    ("helm.md", ["(`rollouts.argoproj.io/<rollout>` in place of `deployments.apps/<deployment>`)", "ask the same for `rollouts.argoproj.io/web`"]),
    ("predictive-scaling.md", ["On an Argo Rollout an HPA does not wait for a release", "`abortScaleDownDelaySeconds: 0`: with any other value"]),
    ("limitations.md", ["While the count rises faster than the pods start, a release does not get through", "tried with the controller of Argo Rollouts v1.10.1 on a test cluster",
                        "forgets a promotion of a blue-green release", "NGINX or any other router itself", "The operator reports it in Active mode only"]),
    ("upgrading.md", ["Three alerts have other words"]),
    ("legacy-engine.md", ["There is one model for each name of a target"]),
])
def test_the_guides_say_what_an_argo_rollout_asks_of_its_user(page, said):
    text = " ".join((ROOT / "docs" / page).read_text().split())
    assert not [words for words in said if words not in text]


def test_before_active_every_guide_says_how_a_pod_goes_without_losing_a_request():
    """A pod is told to end and taken out of the Service at the same moment. In our test a pause alone, or a graceful shutdown alone, lost requests.
    Whoever tries it takes one pod away, never the count to zero: at zero the autoscaler leaves the Deployment alone."""
    section = GUIDE.read_text().split("\n### Pods that come and go: lose no request\n", 1)[1].split("\n## ", 1)[0]
    (block,) = re.findall(r"^( *)```yaml\n(.*?)^\1```$", section, re.S | re.M)
    pod = yaml.safe_load(textwrap.dedent(block[1]))["spec"]["template"]["spec"]
    pause = pod["containers"][0]["lifecycle"]["preStop"]["sleep"]["seconds"]
    assert 5 <= pause <= 15 and "terminationGracePeriodSeconds" not in pod        # so the default, 30 s, leaves room for the requests
    words = " ".join(section.split())
    for said in ("`terminationGracePeriodSeconds` (30 by default)", "readiness probe", "In our test neither was enough alone", "so measure it there", "in a test environment", "from a queue"):
        assert said in words, said
    steps = [tuple(map(int, x)) for x in re.findall(r"scale deployment web --current-replicas=(\d+) --replicas=(\d+)", section)]
    assert len(steps) == section.count(" scale deployment ") == 2 and steps[0] == steps[1][::-1] and steps[0][0] - steps[0][1] == 1 and min(steps[0]) >= 2, steps
    for name in ("user-guide.md", "getting-started.md", "predictive-scaling.md"):
        before = (GUIDE.parent / name).read_text().split("rite `mode: Active` into ", 1)[0]
        assert "#pods-that-come-and-go-lose-no-request)" in before, name
    assert re.search(r"^\| Your users see a few errors at each `ScaledDown` \|.*\(#pods-that-come-and-go-lose-no-request\)", GUIDE.read_text(), re.M)


def test_the_guide_keeps_the_status_statement_and_its_links_resolve():
    text = GUIDE.read_text()
    assert "research prototype" in text and "no published" in text
    for target in re.findall(r"\]\(([^)#]+\.md)(?:#[^)]*)?\)", text):
        assert (GUIDE.parent / target).resolve().exists(), target
