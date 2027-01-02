"""charts/predictive-autoscaler renders a least-privilege, non-root, isolated install (B5b, DESIGN-B5; Codex task-08
r23–r27). Rendering cannot prove permissions, storage or connectivity: the kind install smoke test does that. These
tests pin what the chart promises in its rendered objects."""

import base64
import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

import yaml

ROOT = Path(__file__).resolve().parents[2]
CHART = ROOT / "charts" / "predictive-autoscaler"
NS = "pa-system"
NEW_CRD = "predictiveautoscalers.autoscaling.devkuban.com"
BASE = {                                                      # names no engine: the statistical one
    "prometheus": {"url": "http://prometheus-server.monitoring.svc:80"},
    "networkPolicy": {"prometheus": {"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "monitoring"}}},
                      "metricsFrom": [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "monitoring"}}}]},
}
LEGACY = {"forecaster": {"engine": "legacyLstm"},             # the older engine, with a training for two autoscalers
          "training": {"targets": [{"namespace": "shop", "name": "web-pa", "schedule": "0 */6 * * *"},
                                   {"namespace": "shop", "name": "api-pa", "schedule": "30 */6 * * *"}]}}
both_engines = pytest.mark.parametrize("engine", [{}, LEGACY], ids=["statistical", "legacyLstm"])


def components(engine):
    return {"operator", "forecaster"} | ({"trainer"} if engine else set())


def _merge(a, b):
    out = dict(a)
    for k, v in b.items():
        out[k] = _merge(out[k], v) if isinstance(v, dict) and isinstance(out.get(k), dict) else v
    return out


def helm(values, tmp_path, release="pa", check=True, chart=CHART, flags=()):
    f = tmp_path / f"values-{abs(hash(json.dumps(values, sort_keys=True)))}.yaml"
    f.write_text(yaml.safe_dump(values))
    try:
        p = subprocess.run(["helm", "template", release, str(chart), "-n", NS, "--include-crds", "--kube-version", "1.35.0",
                            "-f", str(f), *flags], capture_output=True, text=True, timeout=60)
    except OSError as e:
        if os.environ.get("CI"):
            pytest.fail(f"helm is required in CI: {e}")
        pytest.skip(f"helm not usable here: {e}")
    if check:
        assert p.returncode == 0, p.stderr
        return [d for d in yaml.safe_load_all(p.stdout) if d]
    return p


@pytest.fixture
def render(tmp_path):
    return lambda extra=None, **kw: helm(_merge(BASE, extra or {}), tmp_path, **kw)


def by_kind(docs, kind):
    return [d for d in docs if d["kind"] == kind]


def pod_specs(docs):
    for d in docs:
        spec = d.get("spec", {})
        pod = spec.get("template", {}).get("spec") or spec.get("jobTemplate", {}).get("spec", {}).get("template", {}).get("spec")
        if pod:
            yield d, pod


# --- the default install ----------------------------------------------------------------------------------------------

def test_the_default_install_is_the_operator_and_the_statistical_forecaster(tmp_path):
    """With nothing but the address of the metrics store and the selector of its pods."""
    docs = helm({"prometheus": BASE["prometheus"], "networkPolicy": {"prometheus": BASE["networkPolicy"]["prometheus"]}}, tmp_path)
    ours = sorted((d["kind"], d["metadata"]["name"].removeprefix("pa-predictive-autoscaler-")) for d in docs)
    assert ours == sorted([
        ("CustomResourceDefinition", NEW_CRD), ("Deployment", "operator"), ("Deployment", "forecaster"),
        ("Service", "forecaster"), ("Service", "operator-metrics"), ("PersistentVolumeClaim", "forecast-state"),
        ("Secret", "forecaster-tls"), ("ServiceAccount", "operator"), ("ServiceAccount", "forecaster"),
        ("NetworkPolicy", "operator"), ("NetworkPolicy", "forecaster"),
        *[(kind, name) for name in ("operator", "operator-write", "operator-scale", "operator-targets", "forecaster")
          for kind in ("ClusterRole", "ClusterRoleBinding")],
        ("Role", "operator-lease"), ("RoleBinding", "operator-lease")])
    images = {c["image"].rsplit("/", 1)[1].split(":")[0] for _, pod in pod_specs(docs) for c in pod["containers"]}
    assert images == {"predictive-autoscaler-operator", "predictive-autoscaler-forecaster-statistical"}
    # The one default that decides it is the CRD's too, or an autoscaler would ask for the engine that is not installed.
    (crd,) = by_kind(docs, "CustomResourceDefinition")
    spec = crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"]["properties"]
    values = yaml.safe_load((CHART / "values.yaml").read_text())
    assert values["forecaster"]["engine"] == spec["prediction"]["properties"]["engine"]["default"] == "statistical"
    assert values["operator"]["useCentralForecast"] is True


# --- RBAC: a service account for each component, least privilege -----------------------------------------------------

def rules_of(docs, name):
    role = next(d for d in docs if d["kind"] == "ClusterRole" and d["metadata"]["name"] == name)
    return {(tuple(r.get("apiGroups", [])), tuple(r["resources"]), tuple(r.get("resourceNames", [])), tuple(sorted(r["verbs"])))
            for r in role["rules"]}


@both_engines
def test_rbac_matches_the_documented_least_privilege_table(render, engine):
    docs = render(engine)
    ro = ("get", "list", "watch")
    assert rules_of(docs, "pa-predictive-autoscaler-operator") == {
        (("autoscaling.devkuban.com",), ("predictiveautoscalers",), (), ro),
        (("apps",), ("deployments",), (), ro),
        (("autoscaling",), ("horizontalpodautoscalers",), (), ro),
        (("keda.sh",), ("scaledobjects",), (), ro),
        (("autoscaling.k8s.io",), ("verticalpodautoscalers",), (), ro),
        (("autoscaler.example.com",), ("predictiveautoscalers",), (), ro),
        (("apiextensions.k8s.io",), ("customresourcedefinitions",), (NEW_CRD,), ("get",)),
    }
    assert rules_of(docs, "pa-predictive-autoscaler-operator-write") == {
        (("autoscaling.devkuban.com",), ("predictiveautoscalers/status",), (), ("get", "patch", "update")),
        (("apps",), ("deployments/scale",), (), ("get",)),
        (("", "events.k8s.io"), ("events",), (), ("create", "patch")),
    }
    # The replica write is a role of its own (its binding can be deleted alone): update on /scale, nothing else.
    assert rules_of(docs, "pa-predictive-autoscaler-operator-scale") == {
        (("apps",), ("deployments/scale",), (), ("update",))}
    # The targets' pods and ReplicaSets (startup measurement, ScaleOutBlocked): read-only, uncached lists (no watch).
    assert rules_of(docs, "pa-predictive-autoscaler-operator-targets") == {
        (("",), ("pods",), (), ("get", "list")),
        (("apps",), ("replicasets",), (), ("get", "list")),
    }
    read_only = {(("autoscaling.devkuban.com",), ("predictiveautoscalers",), (), ("get",)),
                 (("apps",), ("deployments",), (), ("get",))}
    if engine:
        assert rules_of(docs, "pa-predictive-autoscaler-trainer") == read_only
    # With authentication (the default) the forecasting service also checks callers' tokens.
    assert rules_of(docs, "pa-predictive-autoscaler-forecaster") == read_only | {
        (("authentication.k8s.io",), ("tokenreviews",), (), ("create",))}
    lease = by_kind(docs, "Role")
    assert len(lease) == 1 and lease[0]["metadata"]["namespace"] == NS
    assert {(tuple(r["resources"]), tuple(r.get("resourceNames", [])), tuple(sorted(r["verbs"]))) for r in lease[0]["rules"]} == {
        (("leases",), (), ("create",)),
        (("leases",), ("predictive-autoscaler.autoscaling.devkuban.com",), ("get", "update")),
        (("events",), (), ("create", "patch"))}
    main_go = (ROOT / "k8s-operator" / "main.go").read_text()
    assert 'leaderElectionID = "predictive-autoscaler.autoscaling.devkuban.com"' in main_go   # the Role's resourceName
    ev = next(r for r in lease[0]["rules"] if r["resources"] == ["events"])
    assert sorted(ev["verbs"]) == ["create", "patch"]


SCALE_RULE = (("apps",), ("deployments/scale",), ())
RBAC_KINDS = ("ClusterRole", "Role", "ClusterRoleBinding", "RoleBinding")


def _rbac(docs):
    """Every RBAC object by (kind, namespace, name), with its rules as a set of (groups, resources, names, verbs)."""
    out = {}
    for d in docs:
        if d["kind"] not in RBAC_KINDS:
            continue
        key = (d["kind"], d["metadata"].get("namespace", ""), d["metadata"]["name"])
        body = {k: v for k, v in d.items() if k not in ("metadata", "rules")}
        rules = {(tuple(r.get("apiGroups", [])), tuple(r["resources"]), tuple(r.get("resourceNames", [])),
                  tuple(sorted(r["verbs"]))) for r in d.get("rules", [])}
        out[key] = (json.dumps(body, sort_keys=True), rules)
    return out


@pytest.mark.parametrize("extra", [{}, {"operator": {"watchNamespaces": ["shop", "payments"]}}])
def test_a_shadow_install_cannot_write_replicas_and_changes_nothing_else(render, extra):
    default = render(extra)
    shadow = render(_merge(extra, {"operator": {"rbac": {"scaleWrite": False}}}))
    explicit = render(_merge(extra, {"operator": {"rbac": {"scaleWrite": True}}}))
    assert _rbac(explicit) == _rbac(default)                      # true is today's behaviour, exactly
    write, scale = "pa-predictive-autoscaler-operator-write", "pa-predictive-autoscaler-operator-scale"
    assert {r for r in rules_of(default, write) if r[:3] == SCALE_RULE} == {SCALE_RULE + (("get",),)}
    assert rules_of(default, scale) == {SCALE_RULE + (("update",),)}
    assert {r for r in rules_of(shadow, write) if r[:3] == SCALE_RULE} == {SCALE_RULE + (("get",),)}
    # No role of the shadow install may write any /scale subresource.
    for (kind, _, name), (_, rules) in _rbac(shadow).items():
        for groups, resources, _, verbs in rules:
            if any(res.endswith("/scale") for res in resources):
                assert set(verbs) <= {"get"}, (kind, name, resources, verbs)
    # The shadow install lacks exactly the scale role and its binding(s), which mirror the write role's bindings (same
    # kind, same namespaces, same subject). Every other object and rule is identical: status, events, the Lease, the
    # reads and every other binding.
    d, s = _rbac(default), _rbac(shadow)
    only = d.keys() - s.keys()
    assert not s.keys() - d.keys()
    assert all(name == scale for _, _, name in only) and ("ClusterRole", "", scale) in only
    binds = lambda keys, name: sorted((k, ns) for k, ns, n in keys if n == name and k.endswith("Binding"))
    assert binds(only, scale) == binds(d.keys(), write) == binds(s.keys(), write) and binds(only, scale)
    for kind, ns in binds(only, scale):
        assert json.loads(d[(kind, ns, scale)][0])["subjects"] == json.loads(d[(kind, ns, write)][0])["subjects"]
        assert json.loads(d[(kind, ns, scale)][0])["roleRef"]["name"] == scale
    for key in s:
        assert d[key] == s[key], key
    # And the non-RBAC objects render the same (the self-signed TLS Secret is generated anew on every render).
    strip = lambda docs: [d for d in docs if d["kind"] not in RBAC_KINDS + ("Secret",)]
    assert strip(default) == strip(shadow)


# --- operator.rbac.argoRollouts: an Argo Rollout as the target ----------------------------------------------------------

READS_ROLLOUTS = (("argoproj.io",), ("rollouts",), (), ("get",))
WRITES_ROLLOUTS = (("argoproj.io",), ("rollouts/scale",), (), ("get", "update"))


@pytest.mark.parametrize("extra", [{}, {"operator": {"watchNamespaces": ["shop", "payments"]}}, LEGACY], ids=["everywhere", "watched", "legacy"])
def test_argo_rollouts_grants_what_a_rollout_needs_and_nothing_else(render, extra):
    role = lambda name: ("ClusterRole", "", "pa-predictive-autoscaler-" + name)
    # The operator reads Rollouts only where it scales, not in the cluster-wide role; whoever resolves the live target reads them too.
    readers = {role("operator-targets"), role("forecaster")} | ({role("trainer")} if extra == LEGACY else set())
    for write in (True, False):
        rbac = {"scaleWrite": write}
        without = render(_merge(extra, {"operator": {"rbac": rbac}}))
        docs = render(_merge(extra, {"operator": {"rbac": {**rbac, "argoRollouts": True}}}))
        before, after = _rbac(without), _rbac(docs)
        assert before == _rbac(render(_merge(extra, {"operator": {"rbac": {**rbac, "argoRollouts": False}}})))
        assert before.keys() == after.keys() and not any("argoproj.io" in groups for _, rules in before.values() for groups, *_ in rules)
        added = {key: rules - before[key][1] for key, (_, rules) in after.items() if rules != before[key][1]}
        assert added == {**{key: {READS_ROLLOUTS} for key in readers}, **({role("operator-scale"): {WRITES_ROLLOUTS}} if write else {})}
        assert all(before[key][1] <= after[key][1] and before[key][0] == after[key][0] for key in before)     # nothing goes, no binding changes
        strip = lambda docs: [d for d in docs if d["kind"] not in RBAC_KINDS + ("Secret",)]
        assert strip(without) == strip(docs)


def test_scale_targets_name_the_rollouts_too(render):
    docs = render({"operator": {"rbac": {"scaleTargets": ["web", "api"], "argoRollouts": True}}})
    assert rules_of(docs, SCALE_ROLE) == {SCALE_RULE[:2] + (("web", "api"), ("update",)), WRITES_ROLLOUTS[:2] + (("web", "api"), ("get", "update"))}
    assert READS_ROLLOUTS in rules_of(docs, "pa-predictive-autoscaler-operator-targets")


def test_argo_rollouts_must_be_a_boolean(render, tmp_path):
    p = render({"operator": {"rbac": {"argoRollouts": "false"}}}, check=False)
    assert p.returncode != 0 and "argoRollouts" in p.stderr
    # Without the schema the text "false", like no value at all, is no permission.
    for value, granted in ((True, True), ("false", False), (None, False)):
        f = tmp_path / "values.yaml"
        f.write_text(yaml.safe_dump(_merge(BASE, {"operator": {"rbac": {"argoRollouts": value}}})))
        p = subprocess.run(["helm", "template", "pa", str(CHART), "-n", NS, "--kube-version", "1.35.0", "-f", str(f), "--skip-schema-validation"],
                           capture_output=True, text=True, timeout=60)
        assert p.returncode == 0 and ('resources: ["rollouts' in p.stdout) == granted, value


def test_scale_write_must_be_a_boolean(render):
    assert render({"operator": {"rbac": {"scaleWrite": "false"}}}, check=False).returncode != 0
    assert render({"operator": {"rbac": {"scaleWrites": False}}}, check=False).returncode != 0


# --- operator.rbac.scaleTargets: the replica write limited to named Deployments ----------------------------------------

WRITE_ROLE = "pa-predictive-autoscaler-operator-write"
SCALE_ROLE = "pa-predictive-autoscaler-operator-scale"
CI_VALUES = sorted((CHART / "ci").glob("*-values.yaml"))
READ_SCALE_RULE = ('  - apiGroups: ["apps"]\n    resources: ["deployments/scale"]\n    verbs: ["get"]\n'
                   '  - apiGroups: ["", "events.k8s.io"]\n')
UNNAMED_UPDATE_RULE = 'rules:\n  - apiGroups: ["apps"]\n    resources: ["deployments/scale"]\n    verbs: ["update"]\n'


def _operator_rbac_text(values_file, *sets):
    """The rendered templates/operator-rbac.yaml, byte for byte (it holds no generated material)."""
    cmd = ["helm", "template", "pa", str(CHART), "-n", NS, "--kube-version", "1.35.0", "-f", str(values_file),
           "--show-only", "templates/operator-rbac.yaml"]
    for s in sets:
        cmd += ["--set-json", s]
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
    except OSError as e:
        if os.environ.get("CI"):
            pytest.fail(f"helm is required in CI: {e}")
        pytest.skip(f"helm not usable here: {e}")
    assert p.returncode == 0, p.stderr
    return p.stdout


@pytest.mark.parametrize("values", [f for f in CI_VALUES if f.name != "scale-targets-values.yaml"], ids=lambda f: f.name)
def test_without_scale_targets_no_scale_rule_carries_names(values):
    # Every value set without scaleTargets: the read rule in the write role, and (unless it is a shadow install) the
    # update rule alone in the scale role, without resourceNames; an explicit empty list is byte-identical to leaving
    # the value out.
    text = _operator_rbac_text(values)
    write = (yaml.safe_load(values.read_text()).get("operator", {}).get("rbac", {}).get("scaleWrite", True))
    assert text.count('resources: ["deployments/scale"]') == (2 if write else 1)
    assert text.count(READ_SCALE_RULE) == 1
    assert text.count(UNNAMED_UPDATE_RULE) == (1 if write else 0)
    assert ("name: pa-predictive-autoscaler-operator-scale\n" in text) == write
    assert text.count("resourceNames:") == 2          # only the operator's own CRD and its Lease, as before
    assert _operator_rbac_text(values, "operator.rbac.scaleTargets=[]") == text


def test_scale_targets_limit_the_write_verb_to_the_named_deployments(render):
    named = render({"operator": {"rbac": {"scaleWrite": True, "scaleTargets": ["web", "api"]}}})
    # Exactly the write verb granted today (update; never patch) carries the names; get stays in its own rule,
    # without names. For a subresource, resourceNames holds the parent object's name: the Deployment.
    assert {r for r in rules_of(named, WRITE_ROLE) if r[:2] == SCALE_RULE[:2]} == {
        (("apps",), ("deployments/scale",), (), ("get",))}
    assert rules_of(named, SCALE_ROLE) == {(("apps",), ("deployments/scale",), ("web", "api"), ("update",))}
    role = next(d for d in named if d["kind"] == "ClusterRole" and d["metadata"]["name"] == SCALE_ROLE)
    assert role["rules"] == [{"apiGroups": ["apps"], "resources": ["deployments/scale"],
                              "resourceNames": ["web", "api"], "verbs": ["update"]}]
    # No rule of any role writes a /scale subresource without resourceNames, and none grants patch on it.
    for (kind, _, name), (_, rules) in _rbac(named).items():
        for _groups, resources, names, verbs in rules:
            if any(res.endswith("/scale") for res in resources):
                assert set(verbs) <= {"get"} or (names == ("web", "api") and set(verbs) == {"update"}), (kind, name)
    # Nothing else changes: every other RBAC object and rule, every binding and every non-RBAC object.
    default = render()
    d, n = _rbac(default), _rbac(named)
    assert d.keys() == n.keys()
    for key in d:
        assert d[key][0] == n[key][0], key
        assert {r for r in d[key][1] if r[:2] != SCALE_RULE[:2]} == {r for r in n[key][1] if r[:2] != SCALE_RULE[:2]}, key
    strip = lambda docs: [x for x in docs if x["kind"] not in RBAC_KINDS + ("Secret",)]
    assert strip(default) == strip(named)


def test_scale_targets_apply_in_each_watched_namespace_and_nowhere_else(render):
    docs = render({"operator": {"watchNamespaces": ["shop", "payments"],
                                "rbac": {"scaleTargets": ["web"]}}})          # scaleWrite defaults to true
    assert rules_of(docs, SCALE_ROLE) == {(("apps",), ("deployments/scale",), ("web",), ("update",))}
    for role in (SCALE_ROLE, WRITE_ROLE):
        bound = [b for b in by_kind(docs, "RoleBinding") if b["roleRef"]["name"] == role]
        assert sorted(b["metadata"]["namespace"] for b in bound) == ["payments", "shop"]
        assert all(b["roleRef"]["kind"] == "ClusterRole" and b["metadata"]["name"] == role for b in bound)
        # Neither role is ever bound cluster-wide when namespaces are watched.
        assert not [b for b in by_kind(docs, "ClusterRoleBinding") if b["roleRef"]["name"] == role]


def test_scale_targets_need_scale_write_and_valid_distinct_names(render):
    p = render({"operator": {"rbac": {"scaleWrite": False, "scaleTargets": ["web"]}}}, check=False)
    assert p.returncode != 0 and "operator.rbac.scaleWrite is false" in p.stderr      # ambiguous intent: refused
    for bad in (["Web"], ["web_1"], [""], ["-web"], ["web", "web"], "web", [7], ["x" * 254], [f"d{i}" for i in range(65)]):
        p = render({"operator": {"rbac": {"scaleTargets": bad}}}, check=False)
        assert p.returncode != 0 and "scaleTargets" in p.stderr, bad
    assert render({"operator": {"rbac": {"scaleWrite": False, "scaleTargets": []}}}, check=False).returncode == 0


# Kubernetes' DNS-1123 subdomain, label by label: each label [a-z0-9]([-a-z0-9]*[a-z0-9])?, single dots between them.
MALFORMED_NAMES = ["web..api", "web.-api", "web-.api", ".web", "web.", "web.api.", "-web", "web-", "web.Api", "web_api",
                   "web api", "web/api", "web\n", "web\r", "web\t", "\nweb", "web.\napi", "*", "", ".", "x" * 254,
                   ".".join(["a" * 63] * 4) + "b"]
WELL_FORMED_NAMES = ["web", "web-1", "web.api", "a.b.c", "0", "web-api.v2.shop-1", "x" * 253, ".".join(["a" * 63] * 3)]


@pytest.mark.parametrize("skip_schema", [False, True], ids=["schema", "template"])
def test_scale_target_names_are_dns_1123_subdomains_label_by_label(tmp_path, skip_schema):
    # The schema refuses a malformed name, and so does the template when schema validation is skipped.
    def run(names):
        f = tmp_path / "values.yaml"
        f.write_text(yaml.safe_dump(_merge(BASE, {"operator": {"rbac": {"scaleTargets": names}}})))
        cmd = ["helm", "template", "pa", str(CHART), "-n", NS, "--kube-version", "1.35.0", "-f", str(f),
               "--show-only", "templates/operator-rbac.yaml"] + (["--skip-schema-validation"] if skip_schema else [])
        try:
            return subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        except OSError as e:
            if os.environ.get("CI"):
                pytest.fail(f"helm is required in CI: {e}")
            pytest.skip(f"helm not usable here: {e}")
    for name in MALFORMED_NAMES:
        p = run([name])
        assert p.returncode != 0 and "scaleTargets" in p.stderr, repr(name)
        assert run(["web", name]).returncode != 0, repr(name)                 # wherever it stands in the list
    ok = run(WELL_FORMED_NAMES)
    assert ok.returncode == 0, ok.stderr
    (rule,) = [r for d in yaml.safe_load_all(ok.stdout) if d and d["kind"] == "ClusterRole"
               for r in d["rules"] if r.get("resourceNames") and r["resources"] == ["deployments/scale"]]
    assert rule["resourceNames"] == WELL_FORMED_NAMES and rule["verbs"] == ["update"]
    for bad in (["web", "web"], [f"d{i}" for i in range(65)], [7], ["web", None]):   # distinct, at most 64, strings
        p = run(bad)
        assert p.returncode != 0 and "scaleTargets" in p.stderr, bad
    for not_a_list in (None, {}, {"web": True}, "", "web", 0, False):                # null would drop the names silently
        p = run(not_a_list)
        assert p.returncode != 0 and "scaleTargets" in p.stderr, repr(not_a_list)
    assert run([f"d{i}" for i in range(64)]).returncode == 0


def test_central_forecasts_are_released_unless_the_chart_says_no(render, tmp_path):
    assert _operator_env(render())["CENTRAL_FORECAST_USE"] == "enabled"
    assert _operator_env(render({"operator": {"useCentralForecast": True}}))["CENTRAL_FORECAST_USE"] == "enabled"
    assert "CENTRAL_FORECAST_USE" not in _operator_env(render({"operator": {"useCentralForecast": False}}))
    for bad in ("true", "enabled", 1):
        assert helm(_merge(BASE, {"operator": {"useCentralForecast": bad}}), tmp_path, check=False).returncode != 0


# --- operator.writeAllowlist: every replica write limited to reviewed Deployments, by UID -----------------------------

UID_WEB, UID_API = "6f1d2c3a-8b7e-4f5a-9c0d-1e2f3a4b5c6d", "0a9b8c7d-6e5f-4a3b-8c2d-1f0e9d8c7b6a"


def _operator_env(docs):
    (dep,) = [d for d in by_kind(docs, "Deployment") if d["metadata"]["name"].endswith("-operator")]
    (container,) = dep["spec"]["template"]["spec"]["containers"]
    return {e["name"]: e.get("value") for e in container["env"]}


def test_no_write_allowlist_by_default_and_the_listed_uids_reach_the_operator(render):
    assert "SCALE_WRITE_ALLOWLIST" not in _operator_env(render())          # unset: the operator restricts nothing by UID
    docs = render({"operator": {"watchNamespaces": ["shop"], "rbac": {"scaleTargets": ["web", "api"]},
                                "writeAllowlist": [{"namespace": "shop", "name": "web", "uid": UID_WEB},
                                                   {"namespace": "shop", "name": "api", "uid": UID_API}]}})
    assert _operator_env(docs)["SCALE_WRITE_ALLOWLIST"] == f"shop/web={UID_WEB},shop/api={UID_API}"
    # A Deployment and the Rollout that takes over from it have one name.
    docs = render({"operator": {"writeAllowlist": [{"namespace": "shop", "name": "web", "uid": UID_WEB},
                                                   {"namespace": "shop", "name": "web", "uid": UID_API}]}})
    assert _operator_env(docs)["SCALE_WRITE_ALLOWLIST"] == f"shop/web={UID_WEB},shop/web={UID_API}"
    # Without names or namespaces in RBAC the list still applies on its own.
    docs = render({"operator": {"writeAllowlist": [{"namespace": "shop", "name": "web", "uid": UID_WEB}]}})
    assert _operator_env(docs)["SCALE_WRITE_ALLOWLIST"] == f"shop/web={UID_WEB}"


@both_engines
def test_the_service_has_two_places_for_every_worker_of_the_operator(render, tmp_path, engine):
    """A request that the operator has given up holds its place until it ends."""
    def places(docs):
        (dep,) = [d for d in by_kind(docs, "Deployment") if d["metadata"]["name"].endswith("-forecaster")]
        return [e["value"] for e in dep["spec"]["template"]["spec"]["containers"][0]["env"] if e["name"] == "FORECAST_ADMISSION"]
    for workers, want in ((None, "16"), (1, "8"), (4, "8"), (5, "10"), (16, "32")):          # None: the chart's own default
        docs = render({**engine, "operator": {"workers": workers}})
        assert _operator_env(docs)["OPERATOR_WORKERS"] == str(workers or 8) and places(docs) == [want]
    for bad in (0, 17, 2.5, "4"):
        p = helm(_merge(BASE, {**engine, "operator": {"workers": bad}}), tmp_path, check=False)
        assert p.returncode != 0 and "workers" in p.stderr, repr(bad)


def test_the_allowlist_without_the_write_role_grants_nothing(render):
    """Installed first, for a permission that is given outside the chart and for a limited time only."""
    shadow = {"watchNamespaces": ["shop"], "rbac": {"scaleWrite": False}}
    without = render({"operator": shadow})
    docs = render({"operator": {**shadow, "writeAllowlist": [{"namespace": "shop", "name": "web", "uid": UID_WEB}]}})
    assert _operator_env(docs)["SCALE_WRITE_ALLOWLIST"] == f"shop/web={UID_WEB}"
    kinds = ("Role", "ClusterRole", "RoleBinding", "ClusterRoleBinding")
    assert [d for d in docs if d["kind"] in kinds] == [d for d in without if d["kind"] in kinds]
    assert not [r for k in kinds[:2] for d in by_kind(docs, k) for r in d["rules"]
                if "deployments/scale" in r["resources"] and set(r["verbs"]) != {"get"}]


@pytest.mark.parametrize("skip_schema", [False, True], ids=["schema", "template"])
def test_a_write_allowlist_that_cannot_be_applied_exactly_is_refused(tmp_path, skip_schema):
    def run(operator):
        f = tmp_path / "values.yaml"
        f.write_text(yaml.safe_dump(_merge(BASE, {"operator": operator})))
        cmd = ["helm", "template", "pa", str(CHART), "-n", NS, "--kube-version", "1.35.0", "-f", str(f),
               "--show-only", "templates/operator.yaml"] + (["--skip-schema-validation"] if skip_schema else [])
        try:
            return subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        except OSError as e:
            if os.environ.get("CI"):
                pytest.fail(f"helm is required in CI: {e}")
            pytest.skip(f"helm not usable here: {e}")
    web = {"namespace": "shop", "name": "web", "uid": UID_WEB}
    assert run({"writeAllowlist": [web]}).returncode == 0
    malformed = [dict(web, uid=""), dict(web, uid="a b"), dict(web, uid="a,b"), dict(web, uid="a=b"), dict(web, uid="a/b"),
                 dict(web, uid="x" * 65), dict(web, uid=UID_WEB + "\n"), dict(web, uid=7), dict(web, namespace="Shop"),
                 dict(web, namespace="shop/x"), dict(web, namespace=""), dict(web, namespace="x" * 64),
                 dict(web, name="Web"), dict(web, name="web..api"), dict(web, name=""), dict(web, name="x" * 254),
                 dict(web, extra="x"), {"namespace": "shop", "name": "web"}, {"name": "web", "uid": UID_WEB},
                 f"shop/web={UID_WEB}", None]
    for bad in malformed:
        p = run({"writeAllowlist": [bad]})
        assert p.returncode != 0 and "writeAllowlist" in p.stderr, repr(bad)
        assert run({"writeAllowlist": [web, bad]}).returncode != 0, repr(bad)     # wherever it stands in the list
    for operator, want in (
            ({"writeAllowlist": [web, dict(web, name="api"), dict(web)]}, f"lists shop/web={UID_WEB} more than once"),
            ({"writeAllowlist": [dict(web, name=f"d{i}") for i in range(65)]}, "writeAllowlist"),
            ({"writeAllowlist": [web], "watchNamespaces": ["payments"]}, "outside operator.watchNamespaces"),
            ({"writeAllowlist": [web], "rbac": {"scaleTargets": ["api"]}}, "not in operator.rbac.scaleTargets")):
        p = run(operator)
        assert p.returncode != 0 and want in p.stderr, (operator, p.stderr[-300:])
    assert run({"writeAllowlist": [dict(web, name=f"d{i}") for i in range(64)]}).returncode == 0
    for allowlist in ([], [web]):                               # it restricts a write that somebody else grants, too
        assert run({"writeAllowlist": allowlist, "rbac": {"scaleWrite": False}}).returncode == 0
    # The value itself must be a list. null removes the chart's default before the schema sees it, and a map or a
    # scalar has nothing to iterate: each would render an operator with no restriction at all.
    for not_a_list in (None, {}, {"shop/web": UID_WEB}, "", f"shop/web={UID_WEB}", 0, False):
        p = run({"writeAllowlist": not_a_list})
        assert p.returncode != 0 and "writeAllowlist" in p.stderr, repr(not_a_list)
        assert "SCALE_WRITE_ALLOWLIST" not in p.stdout
    p = run({})                                                                      # omitted: the default, no restriction
    assert p.returncode == 0 and "SCALE_WRITE_ALLOWLIST" not in p.stdout


def test_the_scale_targets_ci_value_set_lists_the_reviewed_uids(tmp_path):
    docs = helm(yaml.safe_load((CHART / "ci" / "scale-targets-values.yaml").read_text()), tmp_path)
    assert _operator_env(docs)["SCALE_WRITE_ALLOWLIST"] == f"shop/web={UID_WEB},shop/api={UID_API}"


def test_the_scale_targets_ci_value_set_renders_the_named_write():
    text = _operator_rbac_text(CHART / "ci" / "scale-targets-values.yaml")
    assert text.count(READ_SCALE_RULE) == 1
    assert ('rules:\n  - apiGroups: ["apps"]\n    resources: ["deployments/scale"]\n    resourceNames: ["web","api"]\n'
            '    verbs: ["update"]\n') in text
    assert "kind: RoleBinding" in text and "namespace: shop" in text


@both_engines
def test_no_role_can_create_workloads_or_read_secrets(render, engine):
    docs = render(engine)
    for role in by_kind(docs, "ClusterRole") + by_kind(docs, "Role"):
        for r in role["rules"]:
            assert "*" not in r["verbs"] and "*" not in r["resources"] and "*" not in r.get("apiGroups", [])
            assert not {"jobs", "secrets", "cronjobs", "pods/exec", "pods/log", "pods/attach"} & set(r["resources"]), \
                (role["metadata"]["name"], r)
            workload = {"pods", "replicasets", "deployments"} & set(r["resources"])
            # Pods and ReplicaSets only read (get/list), only by the operator's targets role.
            if workload - {"deployments"}:
                assert role["metadata"]["name"] == "pa-predictive-autoscaler-operator-targets", (role["metadata"]["name"], r)
                assert set(r["verbs"]) <= {"get", "list"}, r


@both_engines
def test_each_component_runs_as_its_own_service_account(render, engine):
    docs = render(engine)
    sas = {d["metadata"]["name"] for d in by_kind(docs, "ServiceAccount")}
    assert sas == {f"pa-predictive-autoscaler-{c}" for c in components(engine)}
    for d, pod in pod_specs(docs):
        component = d["metadata"]["labels"]["app.kubernetes.io/component"]
        assert pod["serviceAccountName"] == f"pa-predictive-autoscaler-{component}"
    for b in by_kind(docs, "ClusterRoleBinding") + by_kind(docs, "RoleBinding"):
        assert b["roleRef"]["name"] == b["metadata"]["name"]
        assert len(b["subjects"]) == 1 and b["subjects"][0]["namespace"] == NS
        assert b["subjects"][0]["name"] in sas and b["metadata"]["name"].startswith(b["subjects"][0]["name"])


def _write_bindings(docs, role="write"):
    return [b for b in by_kind(docs, "ClusterRoleBinding") + by_kind(docs, "RoleBinding")
            if b["roleRef"]["name"] == f"pa-predictive-autoscaler-operator-{role}"]


def test_operator_writes_are_cluster_wide_only_when_every_namespace_is_watched(render):
    (b,) = _write_bindings(render())
    assert b["kind"] == "ClusterRoleBinding"
    (sc,) = _write_bindings(render(), "scale")
    assert sc["kind"] == "ClusterRoleBinding" and sc["subjects"] == b["subjects"]
    (t,) = _write_bindings(render(), "targets")
    assert t["kind"] == "ClusterRoleBinding" and t["subjects"][0]["name"] == "pa-predictive-autoscaler-operator"


def test_pod_reads_follow_the_watched_namespaces(render):
    docs = render({"operator": {"watchNamespaces": ["shop", "payments", "shop"]}})
    binds = _write_bindings(docs, "targets")
    assert {b["kind"] for b in binds} == {"RoleBinding"}
    assert sorted(b["metadata"]["namespace"] for b in binds) == ["payments", "shop"]
    assert all(b["subjects"] == [{"kind": "ServiceAccount", "name": "pa-predictive-autoscaler-operator", "namespace": NS}]
               for b in binds)
    # The cluster-wide reads never include pods or ReplicaSets.
    read_rules = rules_of(docs, "pa-predictive-autoscaler-operator")
    assert not any(set(r[1]) & {"pods", "replicasets"} for r in read_rules)


def test_watched_namespaces_limit_where_the_operator_can_scale(render):
    docs = render({"operator": {"watchNamespaces": ["shop", "payments", "shop"]}})
    binds = _write_bindings(docs)
    assert {b["kind"] for b in binds} == {"RoleBinding"}
    # Only the watched namespaces: the (unwatched) release namespace gets no scale or status write, only the Lease
    # Role's leader-election events.
    assert sorted(b["metadata"]["namespace"] for b in binds) == ["payments", "shop"]
    (lease,) = by_kind(docs, "Role")
    assert lease["metadata"]["namespace"] == NS
    assert not any(set(r["resources"]) & {"deployments/scale", "predictiveautoscalers/status"} for r in lease["rules"])
    assert any(r["resources"] == ["events"] for r in lease["rules"])
    # Watching the release namespace explicitly gives it the full write role like any other watched namespace.
    docs2 = render({"operator": {"watchNamespaces": ["shop", NS]}})
    assert sorted(b["metadata"]["namespace"] for b in _write_bindings(docs2)) == sorted(["shop", NS])
    # The reads stay cluster-wide: coexistence must see replica writers outside the watched namespaces.
    reads = [b for b in by_kind(docs, "ClusterRoleBinding") if b["roleRef"]["name"] == "pa-predictive-autoscaler-operator"]
    assert len(reads) == 1
    write_rules = rules_of(docs, "pa-predictive-autoscaler-operator-write")
    read_rules = rules_of(docs, "pa-predictive-autoscaler-operator")
    assert not any(r[1] in (("deployments/scale",), ("predictiveautoscalers/status",), ("events",)) for r in read_rules)
    assert write_rules


# --- workloads: non-root, read-only root, explicit writable paths ---------------------------------------------------

@both_engines
def test_every_container_is_non_root_read_only_and_drops_all_capabilities(render, engine):
    docs = render(_merge(engine, {"operator": {"forecastLedger": {"enabled": True}}}))
    seen = set()
    for d, pod in pod_specs(docs):
        ps = pod["securityContext"]
        assert ps["runAsNonRoot"] is True and isinstance(ps["runAsUser"], int) and ps["runAsUser"] > 0
        assert ps["seccompProfile"]["type"] == "RuntimeDefault" and ps["fsGroup"] == ps["runAsUser"]
        for c in pod["containers"]:
            cs = c["securityContext"]
            assert cs == {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True, "capabilities": {"drop": ["ALL"]}}
            seen.add(c["name"])
    assert seen == components(engine)


@both_engines
def test_writable_paths_are_exactly_the_documented_ones(render, engine):
    docs = render(_merge(engine, {"operator": {"forecastLedger": {"enabled": True}}}))
    writable, read_only = {}, {}
    for d, pod in pod_specs(docs):
        for c in pod["containers"]:
            for m in c.get("volumeMounts", []):
                (read_only if m.get("readOnly") else writable).setdefault(c["name"], set()).add(m["mountPath"])
    data = {"/models", "/tmp"} if engine else {"/state", "/tmp"}
    assert writable == {c: {"/var/lib/predictive-autoscaler"} if c == "operator" else data for c in components(engine)}
    assert read_only == {"operator": {"/var/run/secrets/predictive-autoscaler/forecaster-token",
                                      "/etc/predictive-autoscaler/forecaster-ca"},
                         "forecaster": {"/etc/predictive-autoscaler/tls"}}
    for d, pod in pod_specs(docs):
        if d["metadata"]["labels"]["app.kubernetes.io/component"] != "operator":
            env = {e["name"]: e.get("value") for e in pod["containers"][0]["env"]}
            for var in ("HOME", "TMPDIR", "XDG_CACHE_HOME", "XDG_CONFIG_HOME", "KERAS_HOME"):
                assert env[var].startswith("/tmp"), (var, env[var])
            tmp = next(v for v in pod["volumes"] if v["name"] == "tmp")
            assert tmp["emptyDir"]["sizeLimit"]


def test_a_ledger_claim_runs_one_operator_replaced_not_rolled(render):
    claim = {"operator": {"forecastLedger": {"enabled": True, "persistence": {"existingClaim": "ledger"}}}}
    op = next(d for d in by_kind(render(claim), "Deployment") if d["metadata"]["name"].endswith("-operator"))
    assert op["spec"]["strategy"] == {"type": "Recreate"} and op["spec"]["replicas"] == 1
    p = render(_merge(claim, {"operator": {"replicas": 2}}), check=False)
    assert p.returncode != 0 and "needs operator.replicas: 1" in p.stderr
    plain = next(d for d in by_kind(render(), "Deployment") if d["metadata"]["name"].endswith("-operator"))
    assert "strategy" not in plain["spec"]                                # rolling update without a ledger claim


def test_the_ledger_is_off_by_default(render):
    op = next(d for d in by_kind(render(), "Deployment") if d["metadata"]["name"].endswith("-operator"))
    c = op["spec"]["template"]["spec"]["containers"][0]
    assert "FORECAST_LOG" not in {e["name"] for e in c["env"]}
    assert "/var/lib/predictive-autoscaler" not in {m["mountPath"] for m in c.get("volumeMounts", [])}


@both_engines
def test_no_cold_start_and_no_benchmark_experiments(render, engine):
    for d, pod in pod_specs(render(engine)):
        names = {e["name"] for e in pod["containers"][0]["env"]}
        assert not names & {"COLD_START_CRONJOB", "ALLOW_BENCHMARK_EXPERIMENTS", "ENSEMBLE_EXPERIMENT", "SEASONAL_EXPERIMENT"}


# --- references and names -------------------------------------------------------------------------------------------

@both_engines
def test_references_point_at_the_releases_own_objects(render, engine):
    docs = render(engine)
    ident = {(d["kind"], d["metadata"].get("namespace", ""), d["metadata"]["name"]) for d in docs}
    op = next(d for d in by_kind(docs, "Deployment") if d["metadata"]["name"] == "pa-predictive-autoscaler-operator")
    env = {e["name"]: e.get("value") for e in op["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert env["ML_API_URL"] == f"https://pa-predictive-autoscaler-forecaster.{NS}.svc:8443"
    assert ("Service", NS, "pa-predictive-autoscaler-forecaster") in ident
    assert env["PROMETHEUS_URL"] == BASE["prometheus"]["url"]
    for d, pod in pod_specs(docs):
        for v in pod.get("volumes", []):
            if "persistentVolumeClaim" in v:
                assert ("PersistentVolumeClaim", NS, v["persistentVolumeClaim"]["claimName"]) in ident


def test_one_training_cronjob_per_target(render):
    docs = render(LEGACY)
    jobs = by_kind(docs, "CronJob")
    targets = {j["metadata"]["annotations"]["autoscaling.devkuban.com/training-target"]: j for j in jobs}
    assert set(targets) == {"shop/web-pa", "shop/api-pa"}
    for target, j in targets.items():
        assert len(j["metadata"]["name"]) <= 52 and j["spec"]["concurrencyPolicy"] == "Forbid"
        pod = j["spec"]["jobTemplate"]["spec"]["template"]["spec"]
        env = {e["name"]: e.get("value") for e in pod["containers"][0]["env"]}
        assert env["TRAINING_TARGET"] == target
        aff = pod["affinity"]["podAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"][0]
        assert aff["labelSelector"]["matchLabels"]["app.kubernetes.io/component"] == "forecaster"
    assert len({j["metadata"]["name"] for j in jobs}) == 2


def test_training_epochs_are_optional(render):
    env_of = lambda docs: [{e["name"]: e.get("value") for e in j["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"][0]["env"]}
                           for j in by_kind(docs, "CronJob")]
    assert all("TRAINING_EPOCHS" not in env for env in env_of(render(LEGACY)))
    trained = env_of(render(_merge(LEGACY, {"training": {"epochs": 3}})))
    assert len(trained) == 2 and all(env["TRAINING_EPOCHS"] == "3" for env in trained)


def test_rwx_models_need_no_affinity_and_duplicate_targets_fail(render):
    jobs = by_kind(render(_merge(LEGACY, {"forecaster": {"persistence": {"accessMode": "ReadWriteMany"}}})), "CronJob")
    assert len(jobs) == 2 and all("affinity" not in j["spec"]["jobTemplate"]["spec"]["template"]["spec"] for j in jobs)
    p = render(_merge(LEGACY, {"training": {"targets": LEGACY["training"]["targets"][:1] * 2}}), check=False)
    assert p.returncode != 0 and "lists shop/web-pa twice" in p.stderr


@both_engines
def test_long_release_names_stay_within_kubernetes_limits(tmp_path, engine):
    release = "a-very-long-release-name-for-predictive-autoscaling-x"     # Helm's maximum: 53 characters
    assert len(release) == 53
    docs = helm(_merge(BASE, engine), tmp_path, release=release)
    for d in docs:
        limit = 52 if d["kind"] == "CronJob" else 63
        assert len(d["metadata"]["name"]) <= (253 if d["kind"] == "CustomResourceDefinition" else limit), d["metadata"]["name"]


@both_engines
def test_no_object_is_shared_with_a_legacy_install(render, engine):
    base = subprocess.run(["kubectl", "kustomize", str(ROOT / "k8s-manifests" / "base")], capture_output=True, text=True)
    if base.returncode != 0:
        if os.environ.get("CI"):
            pytest.fail(base.stderr)
        pytest.skip("kubectl kustomize not usable here")
    legacy = {(d["kind"], d["metadata"].get("namespace", ""), d["metadata"]["name"]) for d in yaml.safe_load_all(base.stdout) if d}
    ours = {(d["kind"], d["metadata"].get("namespace", ""), d["metadata"]["name"]) for d in render(engine)}
    assert ours & legacy == {("CustomResourceDefinition", "", NEW_CRD)}


# --- CRD and persistent data under Helm and Argo CD -------------------------------------------------------------------

def test_the_crd_is_protected_and_versioned(render):
    crd = by_kind(render(), "CustomResourceDefinition")
    assert [c["metadata"]["name"] for c in crd] == [NEW_CRD]
    meta = crd[0]["metadata"]
    # the chart ships exactly the revision the operator requires (its CRD gate), so the two never drift apart
    required = re.search(r"RequiredCRDRevision = (\d+)", (ROOT / "k8s-operator/controllers/crd_gate.go").read_text())
    assert required and meta["labels"]["autoscaling.devkuban.com/crd-revision"] == required.group(1)
    assert meta["annotations"]["argocd.argoproj.io/sync-options"] == "Prune=false,Delete=false,ServerSideApply=true"
    assert meta["annotations"]["argocd.argoproj.io/sync-wave"] == "-1"
    generated = [d for d in yaml.safe_load_all((ROOT / "k8s-manifests/base/01-crd.yaml").read_text()) if d]
    assert crd == generated


def test_the_model_volume_is_retained_or_brought(render):
    pvc = by_kind(render(LEGACY), "PersistentVolumeClaim")
    assert len(pvc) == 1 and pvc[0]["metadata"]["name"].endswith("-models") and pvc[0]["metadata"]["annotations"] == {
        "helm.sh/resource-policy": "keep", "argocd.argoproj.io/sync-options": "Prune=false,Delete=false"}
    docs = render(_merge(LEGACY, {"forecaster": {"persistence": {"existingClaim": "models-v1"}}}))
    assert not by_kind(docs, "PersistentVolumeClaim")
    claims = {v["persistentVolumeClaim"]["claimName"] for _, pod in pod_specs(docs) for v in pod.get("volumes", [])
              if "persistentVolumeClaim" in v}
    assert claims == {"models-v1"}


def test_the_chart_renders_no_autoscaler(render):
    assert not by_kind(render(), "PredictiveAutoscaler")


# --- network policies -------------------------------------------------------------------------------------------------

@both_engines
def test_network_policies_isolate_each_component(render, engine):
    nps = {d["metadata"]["name"].rsplit("-", 1)[1]: d["spec"] for d in by_kind(render(engine), "NetworkPolicy")}
    assert set(nps) == components(engine)
    for spec in nps.values():
        assert spec["policyTypes"] == ["Ingress", "Egress"]
        dns, api, prom = spec["egress"][:3]
        assert {p["port"] for p in dns["ports"]} == {53} and "to" in dns
        assert {p["port"] for p in api["ports"]} == {443, 6443}
        assert prom["to"] == [{"namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "monitoring"}}}]
    forecaster_from = nps["forecaster"]["ingress"][0]["from"]
    assert forecaster_from[0]["podSelector"]["matchLabels"]["app.kubernetes.io/component"] == "operator"
    assert nps["forecaster"]["ingress"][0]["ports"] == [{"protocol": "TCP", "port": 8443}]
    assert not engine or "ingress" not in nps["trainer"]                     # no ingress at all
    assert nps["operator"]["egress"][3]["to"][0]["podSelector"]["matchLabels"]["app.kubernetes.io/component"] == "forecaster"


def test_network_policies_need_a_prometheus_peer_and_can_be_disabled(tmp_path):
    no_peer = json.loads(json.dumps(BASE))
    no_peer["networkPolicy"]["prometheus"] = {}
    p = helm(no_peer, tmp_path, check=False)
    assert p.returncode != 0 and "networkPolicy.prometheus needs" in p.stderr
    off = helm(_merge(no_peer, {"networkPolicy": {"enabled": False}}), tmp_path)
    assert not by_kind(off, "NetworkPolicy")


@both_engines
def test_api_server_cidrs_narrow_the_egress(render, engine):
    nps = by_kind(render(_merge(engine, {"networkPolicy": {"kubeAPI": {"cidrs": ["10.43.0.1/32"]}}})), "NetworkPolicy")
    assert len(nps) == len(components(engine))
    assert all(np["spec"]["egress"][1]["to"] == [{"ipBlock": {"cidr": "10.43.0.1/32"}}] for np in nps)


@both_engines
def test_cilium_mode_moves_the_api_allow_to_the_kube_apiserver_entity(render, engine):
    docs = render(_merge(engine, {"networkPolicy": {"kubeAPI": {"cidrs": [], "ports": [6443], "cilium": True}}}))
    nps = {np["metadata"]["name"].rsplit("-", 1)[1]: np["spec"] for np in by_kind(docs, "NetworkPolicy")}
    for spec in nps.values():                                                # no API rule, and no rule without a peer
        assert all(rule.get("to") for rule in spec["egress"]), spec["egress"]
        assert not any(p.get("port") == 6443 for rule in spec["egress"] for p in rule.get("ports", []))
    assert nps["operator"]["egress"][2]["to"][0]["podSelector"]["matchLabels"]["app.kubernetes.io/component"] == "forecaster"
    [cnp] = by_kind(docs, "CiliumNetworkPolicy")
    sel = cnp["spec"]["endpointSelector"]
    assert sel["matchLabels"]["app.kubernetes.io/instance"] == "pa"
    assert sel["matchExpressions"] == [{"key": "app.kubernetes.io/component", "operator": "In",
                                        "values": ["operator", "forecaster"] + (["trainer"] if engine else [])}]
    assert cnp["spec"]["egress"] == [{"toEntities": ["kube-apiserver"],
                                      "toPorts": [{"ports": [{"port": "6443", "protocol": "TCP"}]}]}]
    assert not by_kind(render(), "CiliumNetworkPolicy")                      # off by default


def test_cilium_mode_rejects_api_cidrs(tmp_path):
    p = helm(_merge(BASE, {"networkPolicy": {"kubeAPI": {"cidrs": ["10.0.0.1/32"], "cilium": True}}}), tmp_path, check=False)
    assert p.returncode != 0 and "kubeAPI.cidrs must be empty" in p.stderr


# --- values -----------------------------------------------------------------------------------------------------------

def test_images_prefer_the_digest(render):
    digest = "sha256:" + "a" * 64
    own = {"images": {"operator": {"digest": digest}, "statisticalForecaster": {"tag": "v8"}, "forecaster": {"tag": "v9"}}}
    images = lambda docs: {c["name"]: c["image"] for _, pod in pod_specs(docs) for c in pod["containers"]}  # noqa: E731
    repository = "ghcr.io/bakmurat/predictive-autoscaler-"
    assert images(render(own)) == {"operator": f"{repository}operator@{digest}",
                                   "forecaster": f"{repository}forecaster-statistical:v8"}
    assert images(render(_merge(LEGACY, own))) == {"operator": f"{repository}operator@{digest}",
                                                   "forecaster": f"{repository}ml-api:v9", "trainer": f"{repository}ml-api:v9"}
    released = yaml.safe_load((CHART / "Chart.yaml").read_text())["appVersion"]
    assert images(render()) == {"operator": f"{repository}operator:{released}", "forecaster": f"{repository}forecaster-statistical:{released}"}


@pytest.mark.parametrize("bad", [
    {"prometheus": {"url": ""}},                                             # required
    {"prometheus": {"url": "prometheus:9090"}},                              # not a URL
    {"coldStart": {"enabled": True}},                                        # not a value of this chart
    {"experiments": {"ensemble": True}},
    {"images": {"operator": {"digest": "sha256:short"}}},
    {"training": {"targets": [{"namespace": "Shop", "name": "x", "schedule": "0 * * * *"}]}},
    {"training": {"targets": [{"namespace": "shop", "name": "x"}]}},        # schedule required
    {"forecaster": {"persistence": {"accessMode": "ReadOnlyMany"}}},
    {"forecaster": {"persistence": {"accessMode": "ReadWriteOncePod"}}},    # the trainer could never mount it
    {"operator": {"replicas": 0}},
])
def test_the_values_schema_rejects(render, bad):
    p = render(bad, check=False)
    assert p.returncode != 0, bad


# --- authentication between the operator and the forecasting service (B5e) ---------------------------------------------

def deployment(docs, component):
    return next(d for d in by_kind(docs, "Deployment") if d["metadata"]["name"].endswith(f"-{component}"))


def test_authentication_is_on_by_default_with_tls(render):
    docs = render()
    fc = deployment(docs, "forecaster")["spec"]["template"]["spec"]
    env = {e["name"]: e.get("value") for e in fc["containers"][0]["env"]}
    assert env["FORECASTER_AUTH"] == "tokenreview"
    assert env["FORECASTER_AUTH_SUBJECTS"] == f"system:serviceaccount:{NS}:pa-predictive-autoscaler-operator"
    assert env["FORECASTER_AUTH_AUDIENCE"] == "predictive-autoscaler-forecaster"
    assert env["FORECASTER_TLS_CERT"].endswith("tls.crt") and "FORECASTER_AUTH_ALLOW_PLAINTEXT" not in env
    assert fc["containers"][0]["ports"] == [{"name": "http", "containerPort": 8443}]
    for probe in ("startupProbe", "livenessProbe", "readinessProbe"):
        assert fc["containers"][0][probe]["httpGet"]["scheme"] == "HTTPS"
    tls_vol = next(v for v in fc["volumes"] if v["name"] == "tls")
    assert tls_vol["secret"]["items"] == [{"key": "tls.crt", "path": "tls.crt"}, {"key": "tls.key", "path": "tls.key"}]
    svc = next(d for d in by_kind(docs, "Service") if d["metadata"]["name"].endswith("-forecaster"))
    assert svc["spec"]["ports"][0]["port"] == 8443

    op = deployment(docs, "operator")["spec"]["template"]["spec"]
    env = {e["name"]: e.get("value") for e in op["containers"][0]["env"]}
    assert env["ML_API_URL"].startswith("https://") and env["ML_API_TOKEN_FILE"].endswith("/token")
    vols = {v["name"]: v for v in op["volumes"]}
    token = vols["forecaster-token"]["projected"]["sources"][0]["serviceAccountToken"]
    assert token == {"audience": "predictive-autoscaler-forecaster", "expirationSeconds": 3600, "path": "token"}
    assert vols["forecaster-ca"]["secret"]["items"] == [{"key": "ca.crt", "path": "ca.crt"}]   # never the private key


def test_the_charts_own_certificate_outlives_the_installation(render, tmp_path):
    """Nothing renews it, and when it expires no forecast arrives any more."""
    (secret,) = [d for d in by_kind(render(), "Secret") if "tls.crt" in (d.get("data") or {})]
    for name in ("tls.crt", "ca.crt"):
        (tmp_path / name).write_bytes(base64.b64decode(secret["data"][name]))
        for years, valid in ((9, True), (11, False)):
            p = subprocess.run(["openssl", "x509", "-noout", "-checkend", str(years * 365 * 86400), "-in", str(tmp_path / name)], capture_output=True)
            assert (p.returncode == 0) == valid, (name, years)


def test_a_forecaster_route_keeps_certificate_verification(render):
    """C2.8: the operator may dial an evaluation-owned route in front of the forecaster; its host must be a name in the
    certificate (verification stays on), or the render fails."""
    route = "c28-forecast-route.pa-eval-system.svc"
    docs = render({"operator": {"forecasterAddress": f"{route}:8443"}, "forecaster": {"tls": {"extraDNSNames": [route]}}})
    op = next(d for d in by_kind(docs, "Deployment") if d["metadata"]["name"] == "pa-predictive-autoscaler-operator")
    env = {e["name"]: e.get("value") for e in op["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert env["ML_API_URL"] == f"https://{route}:8443"
    secret = next(d for d in by_kind(docs, "Secret") if d["metadata"]["name"] == "pa-predictive-autoscaler-forecaster-tls")
    import base64
    cert = base64.b64decode(secret["data"]["tls.crt"]).decode()
    check = subprocess.run(["openssl", "x509", "-noout", "-ext", "subjectAltName"], input=cert, capture_output=True, text=True)
    if check.returncode == 0:
        assert route in check.stdout and f"pa-predictive-autoscaler-forecaster.{NS}.svc" in check.stdout
    bad = render({"operator": {"forecasterAddress": f"{route}:8443"}}, check=False)
    assert bad.returncode != 0 and "extraDNSNames" in bad.stderr
    assert render({"operator": {"forecasterAddress": "https://x:1"}}, check=False).returncode != 0   # schema: host:port


def test_the_self_signed_certificate_covers_the_service_names(render):
    secret = next(d for d in by_kind(render(), "Secret") if d["metadata"]["name"] == "pa-predictive-autoscaler-forecaster-tls")
    assert secret["type"] == "kubernetes.io/tls" and set(secret["data"]) == {"tls.crt", "tls.key", "ca.crt"}
    import base64
    cert = base64.b64decode(secret["data"]["tls.crt"]).decode()
    assert cert.startswith("-----BEGIN CERTIFICATE-----")
    check = subprocess.run(["openssl", "x509", "-noout", "-ext", "subjectAltName"], input=cert, capture_output=True, text=True)
    if check.returncode == 0:
        assert f"pa-predictive-autoscaler-forecaster.{NS}.svc" in check.stdout


def test_cert_manager_and_existing_secret_sources(render):
    docs = render({"forecaster": {"tls": {"source": "certManager", "certManager": {"issuerRef": {"name": "ca", "kind": "ClusterIssuer"}}}}})
    cert = next(d for d in docs if d["kind"] == "Certificate")
    assert cert["spec"]["secretName"] == "pa-predictive-autoscaler-forecaster-tls"
    assert cert["spec"]["issuerRef"] == {"name": "ca", "kind": "ClusterIssuer", "group": "cert-manager.io"}
    assert f"pa-predictive-autoscaler-forecaster.{NS}.svc" in cert["spec"]["dnsNames"] and not by_kind(docs, "Secret")
    assert render({"forecaster": {"tls": {"source": "certManager"}}}, check=False).returncode != 0   # issuer required
    docs = render({"forecaster": {"tls": {"source": "existingSecret", "existingSecret": "my-tls"}}})
    assert not by_kind(docs, "Secret") and not [d for d in docs if d["kind"] == "Certificate"]
    op = deployment(docs, "operator")["spec"]["template"]["spec"]
    assert next(v for v in op["volumes"] if v["name"] == "forecaster-ca")["secret"]["secretName"] == "my-tls"
    assert render({"forecaster": {"tls": {"source": "existingSecret"}}}, check=False).returncode != 0   # name required


def test_authentication_can_be_turned_off(render):
    docs = render({"forecaster": {"auth": {"enabled": False}}})
    fc = deployment(docs, "forecaster")["spec"]["template"]["spec"]["containers"][0]
    assert "FORECASTER_AUTH" not in {e["name"] for e in fc["env"]} and fc["ports"][0]["containerPort"] == 8000
    op = deployment(docs, "operator")["spec"]["template"]["spec"]
    assert "volumes" not in op and not by_kind(docs, "Secret")
    assert rules_of(docs, "pa-predictive-autoscaler-forecaster") == {
        (("autoscaling.devkuban.com",), ("predictiveautoscalers",), (), ("get",)), (("apps",), ("deployments",), (), ("get",))}


def test_the_forecaster_is_scraped_over_tls(render):
    docs = render({"metrics": {"serviceMonitor": {"enabled": True}}})
    sm = next(d for d in docs if d["kind"] == "ServiceMonitor" and d["metadata"]["name"].endswith("-forecaster"))
    assert sm["spec"]["endpoints"][0]["scheme"] == "https"


@both_engines
def test_alert_rules_are_opt_in_and_identical_for_both_rule_engines(render, engine):
    assert not by_kind(render(engine), "PrometheusRule") and not by_kind(render(engine), "VMRule")
    docs = render(_merge(engine, {"metrics": {"alerts": {"prometheusRule": {"enabled": True}, "vmRule": {"enabled": True},
                                                         "labels": {"team": "platform"}}}}))
    (pr,), (vr,) = by_kind(docs, "PrometheusRule"), by_kind(docs, "VMRule")
    assert pr["spec"] == vr["spec"] and pr["metadata"]["namespace"] == NS
    rules = pr["spec"]["groups"][0]["rules"]
    assert {r["alert"] for r in rules} == {
        "PredictiveAutoscalerNotReady", "PredictiveAutoscalerTelemetryUnavailable",
        "PredictiveAutoscalerForecastUnavailable", "PredictiveAutoscalerConflict", "PredictiveAutoscalerNotScaling",
        "PredictiveAutoscalerScaleOutBlocked", "PredictiveAutoscalerAtMaximum", "PredictiveAutoscalerModelStale",
        "PredictiveAutoscalerNotDeciding", "PredictiveAutoscalerOperatorDown", "PredictiveAutoscalerForecasterDown",
        "PredictiveAutoscalerForecastJournalUnhealthy", "PredictiveAutoscalerRequestsUnanswered"}
    journal = next(r for r in rules if r["alert"] == "PredictiveAutoscalerForecastJournalUnhealthy")
    assert journal["for"] == "15m" and journal["expr"] == (
        'max(predictive_autoscaler_forecaster_journal_unhealthy_since_seconds{job="pa-predictive-autoscaler-forecaster", '
        f'pa_install_namespace="{NS}"}}) > 0')
    assert all(r["labels"]["team"] == "platform" and r["labels"]["severity"] and r["labels"]["pa_release"] == "pa"
               and r["labels"]["pa_release_namespace"] == NS for r in rules)
    # every selector is scoped to this installation
    assert all(r["expr"].count(f'pa_install_namespace="{NS}"') == r["expr"].count("{") for r in rules), rules
    # the scrape alerts name the chart's own Services (job = Service name under both scrape operators)
    services = {d["metadata"]["name"] for d in by_kind(docs, "Service")}
    jobs = {re.search(r'job="([^"]+)"', r["expr"]).group(1) for r in rules if "absent(" in r["expr"]}
    assert jobs and jobs <= services


def test_the_missing_forecast_alert_speaks_of_the_installed_engine(render):
    """Without behavior.centralForecast an autoscaler's upper bound is not trusted for good, as nobody asked for it: that is no
    alert. The older engine has no such reason, and there it is the first training that takes its time."""
    def rule(engine):
        docs = render(_merge(engine, {"metrics": {"alerts": {"prometheusRule": {"enabled": True}}}}))
        (pr,) = by_kind(docs, "PrometheusRule")
        (r,) = [r for r in pr["spec"]["groups"][0]["rules"] if r["alert"] == "PredictiveAutoscalerForecastUnavailable"]
        return r["expr"], r["annotations"]["description"]
    (expr, text), (older_expr, older_text) = rule({}), rule(LEGACY)
    normal = "EvidenceCollecting|NoNetBenefit|NotReleased|NotEvaluated|Disabled"
    assert f'reason=~"{normal}|NotTrusted"' in expr and f'reason=~"{normal}"' in older_expr
    assert "first day" in text and "training" not in text
    assert "Engine legacyLstm: expected until the first training has enough history" in older_text
    comment = next(line for line in (CHART / "values.yaml").read_text().splitlines() if line.strip().startswith("forecastFor:"))
    assert "first day" in comment and "training" not in comment


ALERT_DURATIONS = {"PredictiveAutoscalerNotReady": "notReadyFor", "PredictiveAutoscalerTelemetryUnavailable": "telemetryFor",
                   "PredictiveAutoscalerForecastUnavailable": "forecastFor", "PredictiveAutoscalerConflict": "conflictFor",
                   "PredictiveAutoscalerNotScaling": "notScalingFor",
                   "PredictiveAutoscalerScaleOutBlocked": "scaleOutBlockedFor",
                   "PredictiveAutoscalerAtMaximum": "atMaximumFor", "PredictiveAutoscalerOperatorDown": "absentFor",
                   "PredictiveAutoscalerForecasterDown": "absentFor",
                   "PredictiveAutoscalerForecastJournalUnhealthy": "journalFor",
                   "PredictiveAutoscalerRequestsUnanswered": "unansweredFor"}


def test_every_alert_duration_is_a_documented_value(render):
    keys = sorted(set(ALERT_DURATIONS.values()))
    defaults = yaml.safe_load((CHART / "values.yaml").read_text())["metrics"]["alerts"]
    assert sorted(k for k in defaults if k.endswith("For")) == keys
    own = {k: f"{41 + i}m" for i, k in enumerate(keys)}
    (rule,) = by_kind(render({"metrics": {"alerts": {"prometheusRule": {"enabled": True}, **own}}}), "PrometheusRule")
    got = {r["alert"]: r["for"] for r in rule["spec"]["groups"][0]["rules"]}
    assert {a: got[a] for a in ALERT_DURATIONS} == {a: own[k] for a, k in ALERT_DURATIONS.items()}
    helm_doc = (ROOT / "docs" / "helm.md").read_text()
    for alert, key in ALERT_DURATIONS.items():
        row = next(line for line in helm_doc.splitlines() if line.startswith(f"| `{alert}` |"))
        assert f"`{key}` {defaults[key]}" in row, row


def test_the_age_of_the_last_decision_is_a_documented_value(render):
    def expr(alerts):
        (rule,) = by_kind(render({"metrics": {"alerts": {"prometheusRule": {"enabled": True}, **alerts}}}), "PrometheusRule")
        return next(r["expr"] for r in rule["spec"]["groups"][0]["rules"] if r["alert"] == "PredictiveAutoscalerNotDeciding")
    assert "> 600)" in expr({}) and "> 1800)" in expr({"decisionStaleMinutes": 30})
    row = next(line for line in (ROOT / "docs" / "helm.md").read_text().splitlines()
               if line.startswith("| `PredictiveAutoscalerNotDeciding` |"))
    assert "`decisionStaleMinutes` 10" in row and "updateIntervalSeconds" in row


MONITORING = {"metrics": {"serviceMonitor": {"enabled": True}, "vmServiceScrape": {"enabled": True},
                          "alerts": {"prometheusRule": {"enabled": True}, "vmRule": {"enabled": True}}}}


def test_metrics_labels_are_on_every_object_a_monitoring_operator_selects_by_label(render):
    # kube-prometheus-stack loads only objects with the label release: <its release name>, and says nothing about others.
    kinds = {"ServiceMonitor": 2, "VMServiceScrape": 2, "PrometheusRule": 1, "VMRule": 1}
    labels = {"release": "kps", "example.com/team": "platform"}
    plain, labelled = render(MONITORING), render(_merge(MONITORING, {"metrics": {"labels": labels}}))
    for kind, n in kinds.items():
        before, after = by_kind(plain, kind), by_kind(labelled, kind)
        assert len(before) == len(after) == n
        for a, b in zip(before, after):
            assert b["metadata"]["labels"] == {**a["metadata"]["labels"], **labels} and a["spec"] == b["spec"], kind
    others = [[d for d in docs if d["kind"] not in (*kinds, "Secret", "Deployment")] for docs in (plain, labelled)]
    assert others[0] == others[1] and "kps" not in json.dumps(others)
    for bad in ({"release": 1}, {"release": None}, ["release"], "kps"):
        assert render({"metrics": {"labels": bad}}, check=False).returncode != 0, bad


def test_both_scrapes_keep_the_workload_namespace_label(render):
    # The operator and the forecasting service both label series with the workload's namespace, which may differ from
    # the installation's (a workload in "shop", the chart in "pa-system"): honorLabels keeps it as `namespace` instead
    # of renaming it to exported_namespace, and the installation stays in pa_install_namespace.
    docs = render({"metrics": {"serviceMonitor": {"enabled": True}, "vmServiceScrape": {"enabled": True}}})
    seen = set()
    for kind in ("ServiceMonitor", "VMServiceScrape"):
        for d in by_kind(docs, kind):
            (ep,) = d["spec"]["endpoints"]
            assert ep.get("honorLabels") is True, d
            seen.add((kind, d["metadata"]["name"].rsplit("-", 1)[-1]))
            relabel = ep["relabelings" if kind == "ServiceMonitor" else "relabelConfigs"]
            assert relabel == [{"sourceLabels": ["__meta_kubernetes_namespace"], "targetLabel": "pa_install_namespace"}]
            # Every metric of a pod gets the same labels. The query for an HPA goes by that: it compares two of them on all labels
            # (docs/predictive-scaling.md, section 8).
            assert not {"metricRelabelings", "metricRelabelConfigs"} & set(ep), d
    assert seen == {(k, c) for k in ("ServiceMonitor", "VMServiceScrape") for c in ("operator", "forecaster")}


@pytest.mark.parametrize("bad", [{"notReadyFor": "15 minutes"}, {"modelStaleHours": 0}, {"modelStaleHours": 1.5},
                                 {"journalFor": "soon"}, {"notScalingFor": "10 min"}, {"scaleOutBlockedFor": 10},
                                 {"atMaximumFor": ""}, {"decisionStaleMinutes": 0}, {"decisionStaleMinutes": "10m"},
                                 {"unknown": 1}])
def test_alert_values_are_validated(render, bad):
    p = render({"metrics": {"alerts": bad}}, check=False)
    assert p.returncode != 0


def _render_notes(tmp_path, values, upgrade=False):
    """NOTES.txt rendered offline: helm never renders NOTES in `helm template` and `helm install --dry-run` needs a
    cluster, so a copy of the chart serves it as an ordinary template (--show-only)."""
    chart = tmp_path / "chart"
    if not chart.exists():
        shutil.copytree(CHART, chart)
        shutil.copy(chart / "templates" / "NOTES.txt", chart / "notes-src.txt")
        (chart / "templates" / "notes-under-test.yaml").write_text(
            'apiVersion: v1\nkind: ConfigMap\nmetadata: {name: notes-under-test}\ndata:\n  notes: |\n'
            '{{ tpl (.Files.Get "notes-src.txt") . | indent 4 }}\n')
    f = tmp_path / "v.yaml"
    f.write_text(yaml.safe_dump(values))
    try:
        p = subprocess.run(["helm", "template", "pa", str(chart), "-n", NS, "--kube-version", "1.35.0", "-f", str(f),
                            "--show-only", "templates/notes-under-test.yaml"] + (["--is-upgrade"] if upgrade else []),
                           capture_output=True, text=True, timeout=60)
    except OSError as e:
        if os.environ.get("CI"):
            pytest.fail(f"helm is required in CI: {e}")
        pytest.skip(f"helm not usable here: {e}")
    assert p.returncode == 0, p.stderr
    return yaml.safe_load(p.stdout)["data"]["notes"]


@pytest.mark.parametrize("extra,want,unwanted", [
    ({}, ["NOT renewed automatically"], ["DELETES the model"]),
    (LEGACY, ["NOT renewed automatically"], ["DELETES the model"]),
    (_merge(LEGACY, {"forecaster": {"persistence": {"retain": False}}}), ["DELETES the model"], []),
    (_merge(LEGACY, {"forecaster": {"persistence": {"retain": False, "existingClaim": "models"}}}), [], ["DELETES the model"]),
    ({"forecaster": {"tls": {"source": "existingSecret", "existingSecret": "x"}}}, [], ["NOT renewed automatically"]),
])
def test_notes_warn_about_self_signed_expiry_and_retention(tmp_path, extra, want, unwanted):
    notes = _render_notes(tmp_path, _merge(BASE, extra))
    for w in want:
        assert w in notes
    for u in unwanted:
        assert u not in notes


def test_notes_on_upgrade_explain_the_crd_and_install_notes_do_not(tmp_path):
    up = _render_notes(tmp_path, BASE, upgrade=True)
    assert "Helm never upgrades the CRD" in up and "at\nleast the required one" in up and "--kubeconfig <file> --context <context>" in up
    said = up[up.index("Helm never upgrades the CRD"):]
    assert "docs/upgrading.md" in said[:said.index("kubectl ")]           # some revisions need something before their CRD
    assert "Helm never upgrades the CRD" not in _render_notes(tmp_path, BASE)
    # Whoever installed the released chart has no charts/ folder; and an image built again under its old tag replaces no pod.
    version = yaml.safe_load((CHART / "Chart.yaml").read_text())["version"]
    assert f"helm show crds oci://ghcr.io/bakmurat/charts/predictive-autoscaler --version {version} | kubectl " in up
    assert up.count("apply --server-side --force-conflicts -f ") == 2
    assert "Pods are replaced only when" in up and "images.*.tag" in up
    assert "Pods are replaced only when" not in _render_notes(tmp_path, BASE)


def test_the_notes_say_which_label_a_prometheus_operator_may_want(tmp_path):
    hint = "metrics.labels"
    for on in ({"serviceMonitor": {"enabled": True}}, {"alerts": {"prometheusRule": {"enabled": True}}}):
        assert hint in _render_notes(tmp_path, _merge(BASE, {"metrics": on}))
        assert hint not in _render_notes(tmp_path, _merge(BASE, {"metrics": {**on, "labels": {"release": "kps"}}}))
    assert hint not in _render_notes(tmp_path, BASE)


@pytest.mark.parametrize("extra", [{}, LEGACY])
def test_the_notes_and_the_guides_offer_the_check_that_the_operator_has(tmp_path, render, extra):
    """/manager check: the binary of the image, the word that main() knows, and the Deployment that this release creates."""
    typed = "exec deploy/pa-predictive-autoscaler-operator -- /manager check "
    (line,) = [x.strip() for x in _render_notes(tmp_path, _merge(BASE, extra)).splitlines() if "/manager check" in x]
    assert line == f"kubectl -n {NS} {typed}<namespace>/<autoscaler>"
    assert "pa-predictive-autoscaler-operator" in {d["metadata"]["name"] for d in render(extra) if d["kind"] == "Deployment"}
    operator = ROOT / "k8s-operator"
    assert 'ENTRYPOINT ["/manager"]' in (operator / "Dockerfile").read_text()
    assert 'os.Args[1] == "check"' in (operator / "main.go").read_text()
    for page in ("user-guide", "getting-started", "predictive-scaling"):
        text = " ".join((ROOT / "docs" / f"{page}.md").read_text().replace("\\\n", " ").split())
        assert f"--context <context> -n predictive-autoscaler {typed}shop/web-pa" in text, page


# --- the notes of the two engines ----------------------------------------------------------------------------------

def test_the_notes_say_what_a_forecast_needs_and_never_ask_for_a_training(tmp_path):
    notes = _render_notes(tmp_path, BASE)
    for wrong in ("training.targets", "successful training", "no model will be trained", "235", "legacyLstm"):
        assert wrong not in notes, wrong
    assert "no training" in notes and "Recommend mode" in notes and "docs/predictive-scaling.md" in notes
    # Exactly what an autoscaler has to say: everything of spec.prediction has a default that fits.
    assert re.findall(r"^  (spec\.\S+)", notes, re.M) == ["spec.metrics.requests.capacityPerReplica",
                                                         "spec.behavior.startup.fallbackDelaySeconds",
                                                         "spec.behavior.centralForecast.shortageCost"]
    # Whether the operator may use what the autoscalers collect: the one setting that is not on the autoscaler.
    assert "operator.useCentralForecast is true" in notes and "NotReleased" not in notes
    collected = _render_notes(tmp_path, _merge(BASE, {"operator": {"useCentralForecast": False}}))
    assert "operator.useCentralForecast is false" in collected and "NotReleased" in collected


def test_the_notes_of_the_older_engine_ask_for_a_training_and_for_the_engine_in_each_autoscaler(tmp_path):
    notes = _render_notes(tmp_path, _merge(BASE, LEGACY))
    assert "Forecasts need a successful training per autoscaler (training.targets)" in notes
    assert "spec.prediction.engine: legacyLstm" in notes and "docs/legacy-engine.md" in notes
    assert "useCentralForecast" not in notes and "No training targets" not in notes and "--reuse-values" not in notes
    assert "no model will be trained" in _render_notes(tmp_path, _merge(BASE, _merge(LEGACY, {"training": {"targets": []}})))


def test_an_upgrade_changes_the_engine_unless_the_values_name_the_older_one(tmp_path):
    """helm upgrade -f my-values.yaml takes this chart's defaults for what the file leaves out; with --reuse-values the
    defaults of the previous chart stay in force, and so does its engine."""
    engine = lambda docs: forecaster_of(docs)["spec"]["template"]["metadata"]["annotations"][  # noqa: E731
        "autoscaling.devkuban.com/forecaster-engine"]
    assert engine(helm(BASE, tmp_path)) == "statistical"
    assert "ran the older engine, legacyLstm, until now" in _render_notes(tmp_path, BASE, upgrade=True)
    # Values from before with a training: refused, so nothing of the release changes. The message says both ways on, and the new
    # engine's image is part of its own: the values from before name another one.
    refused = helm(_merge(BASE, {"training": LEGACY["training"]}), tmp_path, check=False)
    assert refused.returncode != 0 and "has no trainers" in refused.stderr
    new, older = refused.stderr.split(", or set ")
    assert "Remove training.targets and name images.statisticalForecaster" in new
    assert older.startswith("forecaster.engine: legacyLstm") and "docs/upgrading.md" in older

    shutil.copy(ROOT / "ml-engine" / "tests" / "fixtures" / "chart-values-f7807fa.yaml", tmp_path / "chart" / "values.yaml")
    kept = _render_notes(tmp_path, BASE, upgrade=True)
    assert "The older engine stays because your values name it or because of --reuse-values" in kept
    assert "spec.prediction.engine: legacyLstm" in kept and "One that names no engine is a statistical one" in kept
    assert "the next upgrade without it installs the statistical engine" in " ".join(kept.split())   # Helm does not store it
    (tmp_path / "chart" / "templates" / "notes-under-test.yaml").unlink()
    assert engine(helm(BASE, tmp_path, chart=tmp_path / "chart")) == "legacyLstm"


def said_engine(docs):
    return forecaster_of(docs)["spec"]["template"]["metadata"]["annotations"]["autoscaling.devkuban.com/forecaster-engine"]


@pytest.mark.parametrize("values", [f for f in CI_VALUES if "engine" not in yaml.safe_load(f.read_text()).get("forecaster", {})], ids=lambda f: f.name)
def test_an_engine_without_a_value_is_the_default_one(tmp_path, values):
    """engine: null, or engine: with nothing behind it. Helm takes such a key away before the schema sees the values, and no template
    finds it. Every object, every alert and the notes are those of the default, and so is the engine that the Deployment names."""
    plain = yaml.safe_load(values.read_text())
    empty = _merge(plain, {"forecaster": {"engine": None}})
    docs, default = ([d for d in helm(v, tmp_path) if d["kind"] != "Secret"] for v in (empty, plain))     # each rendering has its own certificate
    assert docs == default and said_engine(docs) == "statistical"
    assert _render_notes(tmp_path, empty, upgrade=True) == _render_notes(tmp_path, plain, upgrade=True)


@pytest.mark.parametrize("values,flags", [({"forecaster": {"engine": None}}, ()), ({}, ("--set", "forecaster.engine=null"))], ids=["file", "flag"])
def test_an_engine_without_a_value_never_installs_the_older_one(tmp_path, values, flags):
    """Not beside its trainings either: they are refused, as with the default. Whoever then takes the first way that the message names
    gets the default service, although the values still have the image of the older one."""
    of = lambda name: _merge(yaml.safe_load((CHART / "ci" / f"{name}-values.yaml").read_text()), values)      # noqa: E731
    installed = lambda docs: ({c["image"].rsplit("/", 1)[1].split(":")[0] for _, pod in pod_specs(docs) for c in pod["containers"]},      # noqa: E731
                              len(by_kind(docs, "CronJob")))
    default = {"predictive-autoscaler-operator", "predictive-autoscaler-forecaster-statistical"}, 0
    assert installed(helm(of("default"), tmp_path, flags=flags)) == default
    older = _merge(of("legacy"), {"images": {"forecaster": {"repository": "registry.example.com/ml-api", "tag": "v9"}}})
    refused = helm(older, tmp_path, check=False, flags=flags)
    assert refused.returncode != 0 and not refused.stdout
    assert "Remove training.targets and name images.statisticalForecaster" in refused.stderr and "or set forecaster.engine: legacyLstm" in refused.stderr
    assert installed(helm(_merge(older, {"training": {"targets": []}}), tmp_path, flags=flags)) == default


@pytest.mark.parametrize("flag", [False, True], ids=["file", "flag"])
@pytest.mark.parametrize("key", ["forecaster.tls.source", "forecaster.tls.selfSigned.validityDays", "forecaster.statistical.persistence.retain",
                                 "forecaster.persistence.retain", "networkPolicy.enabled"])
def test_a_key_without_a_value_is_refused_where_it_would_do_damage(tmp_path, key, flag):
    """Helm takes the key away, and what is left was no default: an upgrade deleted the certificate that both pods mount, or made one that
    ended in the same second; a volume lost its protection; and both network policies were gone."""
    *parents, last = key.split(".")
    values = {last: None}
    for parent in reversed(parents):
        values = {parent: values}
    p = helm(BASE if flag else _merge(BASE, values), tmp_path, check=False, flags=("--set", f"{key}=null") if flag else ())
    assert p.returncode != 0 and not p.stdout and "/" + "/".join(parents) in p.stderr and f"'{last}'" in p.stderr, p.stderr


def test_an_upgrade_that_reuses_values_without_an_engine_installs_the_default_or_nothing(tmp_path):
    """--reuse-values renders with the values of the release, and the defaults it was installed with, in the place of this chart's
    defaults. An upgrade never changes the engine of such a release without a word: either somebody takes the engine away in this
    very command, or the upgrade is refused."""
    defaults = yaml.safe_load((ROOT / "ml-engine" / "tests" / "fixtures" / "chart-values-f7807fa.yaml").read_text())
    chart, empty = shutil.copytree(CHART, tmp_path / "chart"), _merge(BASE, {"forecaster": {"engine": None}})

    def upgrade(values, *gone, check=True):
        old = json.loads(json.dumps(defaults))
        for part, key in gone:
            del old[part][key]
        (chart / "values.yaml").write_text(yaml.safe_dump(old))
        return helm(values, tmp_path, check=check, chart=chart)

    # A release of the previous chart, whose default was the older engine. --set forecaster.engine=null means this chart's default.
    assert said_engine(upgrade(BASE)) == "legacyLstm"
    docs = upgrade(empty)
    assert said_engine(docs) == "statistical" and "forecaster-statistical:" in forecaster_of(docs)["spec"]["template"]["spec"]["containers"][0]["image"]
    trained = upgrade(_merge(empty, {"training": LEGACY["training"]}), check=False)
    assert trained.returncode != 0 and "has no trainers" in trained.stderr
    # One that has had the null in its own values: no default is on record, Helm keeps the null, and the schema refuses it.
    kept = upgrade(empty, ("forecaster", "engine"), check=False)
    assert kept.returncode != 0 and "/forecaster/engine" in kept.stderr and "'legacyLstm', 'statistical'" in kept.stderr
    # One of the first charts, which had only the older engine: no such setting, and no value for the statistical service either.
    first = upgrade(BASE, ("forecaster", "engine"), ("forecaster", "statistical"), ("images", "statisticalForecaster"), check=False)
    assert first.returncode != 0 and not first.stdout


@pytest.mark.parametrize("persistence,kept", [({}, True), ({"retain": False}, False), ({"retain": False, "existingClaim": "models"}, True)],
                         ids=["default", "not retained", "own claim"])
def test_the_notes_of_an_upgrade_say_what_became_of_the_older_engines_volume(tmp_path, persistence, kept):
    """Helm deletes a claim that the chart no longer renders, unless it is told to keep it. The question is only for a release
    from before: most upgrades, and an install that is repeated after a failure, never had that engine."""
    values = _merge(BASE, {"forecaster": {"persistence": persistence}})
    (note,) = [" ".join(p.split()) for p in _render_notes(tmp_path, values, upgrade=True).split("\n\n") if "older engine" in p]
    assert note.startswith("Only if this release ran the older engine, legacyLstm, until now") and "docs/upgrading.md" in note
    assert ("its model volume is kept" in note, "its model volume, with every trained model, is deleted" in note) == (kept, not kept)
    assert "older engine" not in _render_notes(tmp_path, values)


@pytest.mark.parametrize("extra,want,unwanted", [
    ({"forecaster": {"statistical": {"persistence": {"retain": False}}}}, "DELETES the forecast journal", "DELETES the model"),
    ({"forecaster": {"statistical": {"persistence": {"retain": False, "existingClaim": "state"}}}}, "", "DELETES"),
    ({"forecaster": {"persistence": {"retain": False}}}, "", "DELETES"),              # the other engine's volume
])
def test_the_notes_warn_about_the_volume_the_engine_uses(tmp_path, extra, want, unwanted):
    notes = _render_notes(tmp_path, _merge(BASE, extra))
    assert want in notes and unwanted not in notes


def test_the_notes_never_show_the_metrics_url(tmp_path):
    for engine in ({}, LEGACY):                            # it may carry a token in its path; helm status prints the notes
        notes = _render_notes(tmp_path, _merge(BASE, _merge(engine, {"prometheus": {"url": "http://prom:9090/marker"}})))
        assert "marker" not in notes


def forecaster_of(docs):
    return next(d for d in by_kind(docs, "Deployment") if d["metadata"]["name"].endswith("-forecaster"))


# --- the statistical forecaster (C2.6) -------------------------------------------------------------------------------

def test_the_statistical_profile_runs_the_light_image_with_its_own_state(render):
    docs = render()
    dep = forecaster_of(docs)
    pod = dep["spec"]["template"]["spec"]
    (c,) = pod["containers"]
    assert c["image"].startswith("ghcr.io/bakmurat/predictive-autoscaler-forecaster-statistical:")
    # Each image starts its own service. A command would stay behind when an upgrade fails and the older engine comes back, and
    # its image can start this service too (k8s-operator/controllers/helm_upgrade_envtest_test.go).
    assert not {"command", "args"} & set(c) and 'CMD ["python", "-m", "api.serve", "statistical"]' in (
        ROOT / "ml-engine" / "Dockerfile.statistical").read_text()
    assert c["resources"] == {"requests": {"cpu": "250m", "memory": "256Mi"}, "limits": {"cpu": "1", "memory": "512Mi"}}
    assert dep["spec"]["strategy"] == {"type": "Recreate"} and dep["spec"]["replicas"] == 1
    assert c["startupProbe"]["periodSeconds"] * c["startupProbe"]["failureThreshold"] == 3600       # after a crash it reads its journal first
    env = {e["name"]: e.get("value") for e in c["env"]}
    assert env["FORECAST_STATE_DIR"] == "/state" and env["FORECAST_STATE_QUOTA_BYTES"] == str(1536 << 20)
    assert env["FORECAST_MAX_AUTOSCALERS"] == "8" and env["FORECAST_AUTOSCALER_IDLE_SECONDS"] == "86400"
    assert "MODEL_DIR" not in env and not set(env) & {"COLD_START_CRONJOB", "ALLOW_BENCHMARK_EXPERIMENTS",
                                                      "ENSEMBLE_EXPERIMENT", "SEASONAL_EXPERIMENT"}
    assert env["FORECASTER_AUTH"] == "tokenreview"                              # the same caller authentication
    mounts = {m["mountPath"]: m.get("readOnly", False) for m in c["volumeMounts"]}
    assert mounts == {"/state": False, "/tmp": False, "/etc/predictive-autoscaler/tls": True}
    assert c["securityContext"] == {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                                    "capabilities": {"drop": ["ALL"]}}
    assert pod["securityContext"]["runAsUser"] == 10001 and pod["securityContext"]["runAsNonRoot"] is True
    assert dep["spec"]["template"]["metadata"]["annotations"]["autoscaling.devkuban.com/forecaster-engine"] == \
        "statistical"
    (pvc,) = by_kind(docs, "PersistentVolumeClaim")
    assert pvc["metadata"]["name"] == "pa-predictive-autoscaler-forecast-state"
    assert pvc["spec"]["accessModes"] == ["ReadWriteOnce"] and pvc["spec"]["resources"]["requests"]["storage"] == "2Gi"
    assert pvc["metadata"]["annotations"] == {"helm.sh/resource-policy": "keep",
                                              "argocd.argoproj.io/sync-options": "Prune=false,Delete=false"}
    assert not [d for d in docs if d["kind"] == "CronJob" or d["metadata"]["name"].endswith("-trainer")]
    named = [d for d in render({"forecaster": {"engine": "statistical"}}) if d["kind"] != "Secret"]    # written out: the same
    assert named == [d for d in docs if d["kind"] != "Secret"]


def test_the_statistical_state_can_be_brought_or_released(render):
    docs = render({"forecaster": {"statistical": {"persistence": {"existingClaim": "state-v1", "retain": False}}}})
    assert not by_kind(docs, "PersistentVolumeClaim")
    claims = {v["persistentVolumeClaim"]["claimName"] for v in forecaster_of(docs)["spec"]["template"]["spec"]["volumes"]
              if "persistentVolumeClaim" in v}
    assert claims == {"state-v1"}
    released = by_kind(render({"forecaster": {"statistical": {"persistence": {"retain": False}}}}), "PersistentVolumeClaim")
    assert "annotations" not in released[0]["metadata"]


def test_switching_profiles_keeps_the_service_and_both_volumes(render):
    # Upgrade legacy -> statistical and roll back: the Deployment keeps its name and (immutable) selector, the Service
    # and the operator's URL stay, and each profile's retained claim survives the other profile's releases.
    legacy, stat = render(LEGACY), render()
    for a, b in ((legacy, stat), (stat, legacy)):
        fa, fb = forecaster_of(a), forecaster_of(b)
        assert fa["metadata"]["name"] == fb["metadata"]["name"]
        assert fa["spec"]["selector"] == fb["spec"]["selector"]
        assert [s["spec"] for s in by_kind(a, "Service") if s["metadata"]["name"].endswith("-forecaster")] == \
               [s["spec"] for s in by_kind(b, "Service") if s["metadata"]["name"].endswith("-forecaster")]
    op_env = lambda docs: {e["name"]: e.get("value") for e in next(  # noqa: E731
        d for d in by_kind(docs, "Deployment") if d["metadata"]["name"].endswith("-operator"))
        ["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert op_env(legacy)["ML_API_URL"] == op_env(stat)["ML_API_URL"]
    (models,), (state,) = by_kind(legacy, "PersistentVolumeClaim"), by_kind(stat, "PersistentVolumeClaim")
    assert models["metadata"]["name"] != state["metadata"]["name"]
    for pvc in (models, state):                                   # helm keeps a claim the next release no longer renders
        assert pvc["metadata"]["annotations"]["helm.sh/resource-policy"] == "keep"
    assert forecaster_of(legacy)["spec"]["template"]["metadata"]["annotations"][
        "autoscaling.devkuban.com/forecaster-engine"] == "legacyLstm"
    assert by_kind(legacy, "CronJob")


@pytest.mark.parametrize("bad", [{"forecaster": {"engine": "prophet"}},
                                 {"forecaster": {"statistical": {"persistence": {"accessMode": "ReadWriteMany"}}}},
                                 {"forecaster": {"statistical": {"stateQuota": "1.5G"}}},
                                 {"forecaster": {"statistical": {"replicas": 2}}},
                                 {"forecaster": {"statistical": {"maxAutoscalers": 0}}},
                                 {"forecaster": {"statistical": {"maxAutoscalers": 65}}},
                                 {"forecaster": {"statistical": {"maxAutoscalers": "8"}}},
                                 {"forecaster": {"statistical": {"autoscalerIdleReleaseHours": -1}}},
                                 {"forecaster": {"statistical": {"autoscalerIdleReleaseHours": "24h"}}}])
def test_the_statistical_values_are_validated(render, bad):
    assert render(bad, check=False).returncode != 0


@pytest.mark.parametrize("quota,size,ok", [("1536Mi", "2Gi", True), ("1638Mi", "2Gi", True), ("1639Mi", "2Gi", False),
                                           ("2Gi", "2Gi", False), ("3Gi", "2Gi", False), ("8Gi", "10Gi", True),
                                           ("1228Mi", "1.5Gi", True), ("1229Mi", "1.5Gi", False),
                                           ("800Mi", "1024000Ki", True), ("801Mi", "1024000Ki", False)])
def test_the_state_quota_must_leave_a_fifth_of_the_charts_volume(render, quota, size, ok):
    # R3-10 f: a quota at or above the volume's size never takes effect; the volume fills first and the journal fails.
    p = render({"forecaster": {"statistical": {"stateQuota": quota, "persistence": {"size": size}}}}, check=False)
    assert (p.returncode == 0) is ok, p.stderr
    if not ok:
        assert f"stateQuota ({quota}) must be at most 80% of forecaster.statistical.persistence.size ({size})" in p.stderr


def test_the_state_quota_is_not_checked_against_a_brought_claim_or_the_other_engine(render):
    big = {"stateQuota": "50Gi"}                                   # the chart cannot see an existing claim's capacity
    docs = render({"forecaster": {"statistical": {**big, "persistence": {"existingClaim": "state-v1"}}}})
    env = {e["name"]: e.get("value") for e in forecaster_of(docs)["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert env["FORECAST_STATE_QUOTA_BYTES"] == str(50 << 30)
    render(_merge(LEGACY, {"forecaster": {"statistical": big}}))   # legacyLstm: the statistical values are unused
    helm_doc = (ROOT / "docs" / "helm.md").read_text()
    assert "at most 80 % of" in helm_doc and "existingClaim" in helm_doc


def test_the_autoscaler_limit_and_idle_release_are_values(render):
    docs = render({"forecaster": {"statistical": {"maxAutoscalers": 24, "autoscalerIdleReleaseHours": 0}}})
    env = {e["name"]: e.get("value") for e in forecaster_of(docs)["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert env["FORECAST_MAX_AUTOSCALERS"] == "24" and env["FORECAST_AUTOSCALER_IDLE_SECONDS"] == "0"
    legacy = {e["name"] for e in forecaster_of(render(LEGACY))["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert not legacy & {"FORECAST_MAX_AUTOSCALERS", "FORECAST_AUTOSCALER_IDLE_SECONDS"}    # the statistical engine's only
    helm_doc = (ROOT / "docs" / "helm.md").read_text()
    assert all(v in helm_doc for v in ("forecaster.statistical.maxAutoscalers", "AutoscalerLimitReached",
                                       "forecaster.statistical.autoscalerIdleReleaseHours"))


def test_a_lab_qualification_is_opt_in_read_only_and_statistical_only(render):
    # C2.8 lab evaluation only: off by default; when set, one read-only file and get on the kube-system Namespace.
    assert not [r for r in by_kind(render(), "ClusterRole") if r["metadata"]["name"].endswith("cluster-identity")]
    lab = {"forecaster": {"statistical": {"labQualification": {"configMap": "pa-lab", "key": "q.json"}}}}
    undigested = render(lab, check=False)                              # the evaluation image must be pinned by digest
    assert undigested.returncode != 0 and "needs images.statisticalForecaster.digest" in undigested.stderr
    digest = "sha256:" + "d" * 64
    lab = _merge(lab, {"images": {"statisticalForecaster": {"digest": digest}}})
    docs = render(lab)
    assert rules_of(docs, "pa-predictive-autoscaler-forecaster-cluster-identity") == {
        (("",), ("namespaces",), ("kube-system",), ("get",))}
    (binding,) = [b for b in by_kind(docs, "ClusterRoleBinding") if b["metadata"]["name"].endswith("cluster-identity")]
    assert binding["subjects"] == [{"kind": "ServiceAccount", "name": "pa-predictive-autoscaler-forecaster",
                                    "namespace": NS}]
    pod = forecaster_of(docs)["spec"]["template"]["spec"]
    (c,) = pod["containers"]
    env = {e["name"]: e.get("value") for e in c["env"]}
    assert env["FORECAST_LAB_QUALIFICATION"] == "/etc/predictive-autoscaler/lab-qualification/lab-qualification.json"
    assert env["FORECAST_IMAGE_DIGEST"] == digest and c["image"].endswith("@" + digest)
    mounts = {m["mountPath"]: m.get("readOnly", False) for m in c["volumeMounts"]}
    assert mounts["/etc/predictive-autoscaler/lab-qualification"] is True
    vol = next(v for v in pod["volumes"] if v["name"] == "lab-qualification")
    assert vol["configMap"] == {"name": "pa-lab", "items": [{"key": "q.json", "path": "lab-qualification.json"}]}
    legacy = render(_merge(LEGACY, {"forecaster": {"statistical": {"labQualification": {"configMap": "pa-lab"}}}}), check=False)
    assert legacy.returncode != 0 and "needs forecaster.engine: statistical" in legacy.stderr
    assert render({"forecaster": {"statistical": {"labQualification": {"configMap": "Bad_Name"}}}}, check=False).returncode != 0


def test_a_demonstration_qualification_is_opt_in_read_only_statistical_only_and_never_beside_a_lab_one(render):
    # A scoped live demonstration only: off by default; when set, two read-only files from one ConfigMap (the
    # qualification and the contract it names) and get on the kube-system Namespace; never with a lab qualification.
    base = render()
    assert not [r for r in by_kind(base, "ClusterRole") if r["metadata"]["name"].endswith("cluster-identity")]
    (c0,) = forecaster_of(base)["spec"]["template"]["spec"]["containers"]
    assert not [e for e in c0["env"] if "QUALIFICATION" in e["name"] or "DEMONSTRATION" in e["name"]]
    demo = {"forecaster": {"statistical": {"demonstrationQualification": {
        "configMap": "pa-demo", "key": "q.json", "contractKey": "c.json"}}}}
    undigested = render(demo, check=False)                             # the evaluation image must be pinned by digest
    assert undigested.returncode != 0 and "needs images.statisticalForecaster.digest" in undigested.stderr
    digest = "sha256:" + "d" * 64
    demo = _merge(demo, {"images": {"statisticalForecaster": {"digest": digest}}})
    docs = render(demo)
    assert rules_of(docs, "pa-predictive-autoscaler-forecaster-cluster-identity") == {
        (("",), ("namespaces",), ("kube-system",), ("get",))}
    (binding,) = [b for b in by_kind(docs, "ClusterRoleBinding") if b["metadata"]["name"].endswith("cluster-identity")]
    assert binding["subjects"] == [{"kind": "ServiceAccount", "name": "pa-predictive-autoscaler-forecaster",
                                    "namespace": NS}]
    pod = forecaster_of(docs)["spec"]["template"]["spec"]
    (c,) = pod["containers"]
    assert len({e["name"] for e in c["env"]}) == len(c["env"])                       # no variable set twice
    env = {e["name"]: e.get("value") for e in c["env"]}
    where = "/etc/predictive-autoscaler/demonstration-qualification"
    assert env["FORECAST_DEMONSTRATION_QUALIFICATION"] == f"{where}/demonstration-qualification.json"
    assert env["FORECAST_DEMONSTRATION_CONTRACT"] == f"{where}/demonstration-contract.json"
    assert env["FORECAST_IMAGE_DIGEST"] == digest and c["image"].endswith("@" + digest)
    assert "FORECAST_LAB_QUALIFICATION" not in env
    mounts = {m["mountPath"]: m.get("readOnly", False) for m in c["volumeMounts"]}
    assert mounts[where] is True and "/etc/predictive-autoscaler/lab-qualification" not in mounts
    vol = next(v for v in pod["volumes"] if v["name"] == "demonstration-qualification")
    assert vol["configMap"] == {"name": "pa-demo", "items": [
        {"key": "q.json", "path": "demonstration-qualification.json"},
        {"key": "c.json", "path": "demonstration-contract.json"}]}
    assert not [v for v in pod["volumes"] if v["name"] == "lab-qualification"]
    # The default keys; and nothing else in the release differs from the plain statistical install with that digest.
    defaults = render(_merge(demo, {"forecaster": {"statistical": {"demonstrationQualification": {
        "configMap": "pa-demo", "key": "demonstration-qualification.json",
        "contractKey": "demonstration-contract.json"}}}}))
    vol = next(v for v in forecaster_of(defaults)["spec"]["template"]["spec"]["volumes"]
               if v["name"] == "demonstration-qualification")
    assert [i["key"] for i in vol["configMap"]["items"]] == ["demonstration-qualification.json",
                                                             "demonstration-contract.json"]
    plain = render({"images": {"statisticalForecaster": {"digest": digest}}})
    def other(ds):                      # everything but the forecaster Deployment, the identity read and the TLS Secret
        return [d for d in ds if d["kind"] != "Secret" and not d["metadata"]["name"].endswith("cluster-identity")
                and not (d["kind"] == "Deployment" and d["metadata"]["name"].endswith("-forecaster"))]
    assert other(docs) == other(plain) and len(other(docs)) == len(docs) - 4
    # Mutually exclusive with a lab qualification, whatever else is set.
    both = render(_merge(demo, {"forecaster": {"statistical": {"labQualification": {"configMap": "pa-lab"}}}}),
                  check=False)
    assert both.returncode != 0 and "at most one of the two documents" in both.stderr
    legacy = render(_merge(LEGACY, {"forecaster": {"statistical": {"demonstrationQualification": {"configMap": "pa-demo"}}}}),
                    check=False)
    assert legacy.returncode != 0 and "needs forecaster.engine: statistical" in legacy.stderr
    same_key = render(_merge(demo, {"forecaster": {"statistical": {"demonstrationQualification": {
        "contractKey": "q.json"}}}}), check=False)
    assert same_key.returncode != 0 and "two different keys" in same_key.stderr
    for bad in ({"configMap": "Bad_Name"}, {"key": "a/b"}, {"contractKey": ""}, {"contract": "c.json"},
                {"gates": "pass"}):
        assert render(_merge(demo, {"forecaster": {"statistical": {"demonstrationQualification": bad}}}),
                      check=False).returncode != 0, bad


def test_pod_labels_reach_the_pods_and_never_replace_the_selector(render):
    opt_out = {"sidecar.istio.io/inject": "false"}
    docs = render({"operator": {"podLabels": opt_out}, "forecaster": {"podLabels": opt_out}})
    for d in by_kind(docs, "Deployment"):
        labels = d["spec"]["template"]["metadata"]["labels"]
        assert labels["sidecar.istio.io/inject"] == "false", d["metadata"]["name"]
        assert all(labels[k] == v for k, v in d["spec"]["selector"]["matchLabels"].items())
        assert "sidecar.istio.io/inject" not in d["spec"]["selector"]["matchLabels"]
    for key in ("app.kubernetes.io/name", "app.kubernetes.io/instance", "app.kubernetes.io/component"):
        p = render({"operator": {"podLabels": {key: "x"}}}, check=False)
        assert p.returncode != 0 and "podLabels" in p.stderr, key


# --- the forecaster enforces the operator's watched namespaces (one value, both workloads) --------------------------

def _forecaster_env(docs):
    (container,) = forecaster_of(docs)["spec"]["template"]["spec"]["containers"]
    return {e["name"]: e.get("value") for e in container["env"]}


@both_engines
def test_the_forecaster_gets_the_operators_watched_namespaces_from_the_same_value(render, engine):
    docs = render(_merge(engine, {"operator": {"watchNamespaces": ["shop", "payments"]}}))
    assert _forecaster_env(docs)["WATCH_NAMESPACES"] == _operator_env(docs)["WATCH_NAMESPACES"] == "shop,payments"
    docs = render(engine)                                    # no list: neither workload is restricted
    assert "WATCH_NAMESPACES" not in _forecaster_env(docs) and "WATCH_NAMESPACES" not in _operator_env(docs)


# --- a metrics store that needs credentials, a tenant header or a private CA (prometheus.auth, caSecret, headers) -----

STORE_AUTH = {"auth": {"existingSecret": "store-auth"}}
STORE_ALL = {"url": "https://mimir.example/prometheus", **STORE_AUTH, "caSecret": "store-ca",
             "headers": {"X-Scope-OrgID": "team-a|team-b"}}
STORE_PARITY = json.loads((ROOT / "k8s-operator" / "controllers" / "testdata" / "metrics-store-parity.json").read_text())


def _store_access(docs):
    """{component: {environment variable: value, or the Secret volume it points into}} for every pod."""
    out = {}
    for d, pod in pod_specs(docs):
        (c,) = pod["containers"]
        volumes = {v["name"]: v for v in pod.get("volumes", [])}
        mounts = {m["mountPath"]: m for m in c.get("volumeMounts", [])}
        env = {e["name"]: e.get("value") for e in c["env"] if e["name"].startswith("PROMETHEUS_") and e["name"] != "PROMETHEUS_URL"}
        for name, path in env.items():
            mount = mounts.get(path) or mounts.get(os.path.dirname(path))
            if mount:
                assert mount["readOnly"] is True and "subPath" not in mount         # a subPath mount is never updated
                env[name] = (os.path.basename(path) if path != mount["mountPath"] else "", volumes[mount["name"]]["secret"])
        wired = {v[1]["secretName"] for v in env.values() if isinstance(v, tuple)}
        assert {v["secret"]["secretName"] for v in volumes.values() if "secret" in v} - wired <= {"pa-predictive-autoscaler-forecaster-tls"}
        out.setdefault(d["metadata"]["labels"]["app.kubernetes.io/component"], []).append(env)
    for component, envs in out.items():
        assert all(e == envs[0] for e in envs), component                          # every training target alike
    return {component: envs[0] for component, envs in out.items()}


@pytest.mark.parametrize("extra", [{}, {"forecaster": {"auth": {"enabled": False}}},                # the operator's only volumes
                                   {"operator": {"forecastLedger": {"enabled": True}}}],
                         ids=["defaults", "no-forecaster-auth", "ledger"])
@both_engines
def test_every_component_that_reads_the_store_gets_the_same_access(render, engine, extra):
    auth = ("", {"secretName": "store-auth", "optional": True, "items": [
        {"key": k, "path": k} for k in ("token", "username", "password")]})          # these keys only, whichever exist
    ca = ("ca.crt", {"secretName": "store-ca", "items": [{"key": "ca.crt", "path": "ca.crt"}]})
    headers = '{"X-Scope-OrgID":"team-a|team-b"}'
    for prometheus, want in (
            ({}, {}),                                                                # the default: nothing changes
            ({"auth": {"existingSecret": ""}, "caSecret": "", "headers": {}}, {}),
            (STORE_AUTH, {"PROMETHEUS_AUTH_DIR": auth}),                              # http is allowed: in-cluster stores
            ({"url": STORE_ALL["url"], "caSecret": "store-ca"}, {"PROMETHEUS_CA_FILE": ca}),
            ({"headers": STORE_ALL["headers"]}, {"PROMETHEUS_HEADERS": headers}),
            (STORE_ALL, {"PROMETHEUS_AUTH_DIR": auth, "PROMETHEUS_CA_FILE": ca, "PROMETHEUS_HEADERS": headers})):
        docs = render(_merge(_merge(engine, extra), {"prometheus": prometheus}))
        assert _store_access(docs) == {c: want for c in components(engine)}, prometheus
        # The chart never creates these Secrets and grants no component a read of Secrets.
        assert not [d for d in by_kind(docs, "Secret") if d["metadata"]["name"].startswith("store-")]
        assert not any("secrets" in r["resources"] for d in docs if d["kind"] in ("Role", "ClusterRole") for r in d["rules"])


def test_the_components_read_the_variables_the_chart_sets(render):
    names = set(_store_access(render({"prometheus": STORE_ALL}))["operator"])
    assert names == {"PROMETHEUS_AUTH_DIR", "PROMETHEUS_CA_FILE", "PROMETHEUS_HEADERS"}
    for source in ("k8s-operator/controllers/metrics_store.go", "ml-engine/data/metrics_store.py"):
        text = (ROOT / source).read_text()
        assert all(f'"{n}"' in text for n in names), source


def test_credentials_are_never_values_and_never_part_of_the_url(render):
    for auth in ({"token": "tok"}, {"username": "u", "password": "p"}, {"existingSecret": "a", "token": "tok"},
                 {"existingSecret": "Not_A_Name"}, {"existingSecret": 7}):
        p = render({"prometheus": {"auth": auth}}, check=False)
        assert p.returncode != 0 and "/prometheus/auth" in p.stderr, auth
    for url in ("http://reader:hunter2@prom:9090", "https://hunter2@prom", "https://reader:hun/ter2@prom", "http://prom/hunter2@x",
                "http://reader:hunter2 x@prom", "reader:hunter2@prom:9090"):               # with another mistake besides
        p = render({"prometheus": {"url": url}}, check=False)
        assert p.returncode != 0 and "a URL without user information" in p.stderr and "prometheus.auth.existingSecret" in p.stderr
        assert "hunter2" not in p.stderr and "ter2" not in p.stderr                # the refusal does not repeat it
    for bad in ("Not_A_Name", 7, {"name": "x"}):
        assert render({"prometheus": {"url": STORE_ALL["url"], "caSecret": bad}}, check=False).returncode != 0, bad


def test_a_store_ca_needs_https(render):
    p = render({"prometheus": {"caSecret": "store-ca"}}, check=False)               # BASE's URL is http
    assert p.returncode != 0 and "an https URL, because prometheus.caSecret is set" in p.stderr


def test_the_schema_and_the_components_accept_the_same_store_headers(render):
    # The table the operator's and the forecaster's clients are held to, against the schema.
    for case in STORE_PARITY["headers"]:
        p = render({"prometheus": {"headers": case["headers"]}}, check=False)
        assert (p.returncode == 0) is ("error" not in case), (case, p.stderr)
        if p.returncode == 0:
            docs = [d for d in yaml.safe_load_all(p.stdout) if d]
            assert json.loads(_operator_env(docs)["PROMETHEUS_HEADERS"]) == case["headers"]
    p = render({"prometheus": {"headers": {"X-Scope-OrgID": "a", "x-scope-orgid": "b"}}}, check=False)
    assert p.returncode != 0 and STORE_PARITY["headers_twice"] in p.stderr
    p = render({"prometheus": {"headers": {"Authorization": "Bearer hunter2"}}}, check=False)
    assert "prometheus.auth.existingSecret" in p.stderr and "hunter2" not in p.stderr
    assert render({"prometheus": {"headers": {f"X-{i}": "v" for i in range(17)}}}, check=False).returncode != 0


def test_the_schema_accepts_the_store_urls_that_every_component_accepts(render):
    for case in STORE_PARITY["urls"]:
        url = "http://prom.monitoring:9090" + case["url"]
        docs = render({"prometheus": {"url": url}})
        assert _operator_env(docs)["PROMETHEUS_URL"] == _forecaster_env(docs)["PROMETHEUS_URL"] == url, case


@both_engines
def test_an_upgrade_that_reuses_values_from_before_these_settings_renders_as_before(tmp_path, engine):
    # helm upgrade --reuse-values keeps the old chart's defaults, which have no prometheus.auth at all.
    docs = helm(_merge(_merge(BASE, engine), {"prometheus": {"auth": None, "caSecret": None, "headers": None}}), tmp_path)
    assert _store_access(docs) == {c: {} for c in components(engine)}


@pytest.mark.parametrize("extra", [
    {}, MONITORING, {"prometheus": STORE_ALL}, {"operator": {"useCentralForecast": True}},
    _merge(MONITORING, {"metrics": {"labels": {"release": "kps"}, "alerts": {"decisionStaleMinutes": 30, "atMaximumFor": "20m"}}}),
    {"dashboards": {"enabled": True}, "operator": {"forecastLedger": {"enabled": True}}},
], ids=["defaults", "monitoring", "store access", "central forecast", "new values", "dashboard and ledger"])
@both_engines
def test_an_upgrade_that_reuses_the_values_of_the_previous_chart_renders_as_a_fresh_one(tmp_path, engine, extra):
    # helm upgrade --reuse-values puts the old release's values, defaults included, in the place of this chart's values.yaml:
    # a value added since has no default at all. Without one a rule had no duration, and three alerts fired at once. The
    # engine and the switch for forecasts are named here, because their defaults are others now.
    values = _merge(BASE, _merge({"forecaster": {"tls": {"source": "existingSecret", "existingSecret": "tls"}}, "operator": {"useCentralForecast": False}}, extra))
    values = _merge(values, engine or {"forecaster": {"engine": "statistical"}})
    fresh, notes = helm(values, tmp_path), _render_notes(tmp_path, values, upgrade=True)
    shutil.copy(ROOT / "ml-engine" / "tests" / "fixtures" / "chart-values-f7807fa.yaml", tmp_path / "chart" / "values.yaml")
    assert _render_notes(tmp_path, values, upgrade=True) == notes
    (tmp_path / "chart" / "templates" / "notes-under-test.yaml").unlink()
    assert helm(values, tmp_path, chart=tmp_path / "chart") == fresh


def test_notes_warn_about_credentials_over_plain_http(tmp_path):
    want = "prometheus.url is http: the credentials in Secret store-auth are sent unencrypted"
    assert want in _render_notes(tmp_path, _merge(BASE, {"prometheus": STORE_AUTH}))
    assert "unencrypted" not in _render_notes(tmp_path, _merge(BASE, {"prometheus": STORE_ALL}))
    assert "unencrypted" not in _render_notes(tmp_path, BASE)


def test_the_store_access_ci_value_set_uses_every_setting(tmp_path):
    values = yaml.safe_load((CHART / "ci" / "store-access-values.yaml").read_text())
    access = _store_access(helm(values, tmp_path))
    assert set(access) == {"operator", "forecaster", "trainer"} and all(len(env) == 3 for env in access.values())


def test_the_store_access_settings_are_documented():
    helm_doc = (ROOT / "docs" / "helm.md").read_text()
    assert all(v in helm_doc for v in ("prometheus.auth.existingSecret", "prometheus.caSecret", "prometheus.headers",
                                       "X-Scope-OrgID", "signing proxy"))
    assert "signing proxy" in (ROOT / "docs" / "limitations.md").read_text()
    guide = (ROOT / "docs" / "user-guide.md").read_text()
    assert all(v in guide for v in ("prometheus.auth.existingSecret", "prometheus.caSecret", "prometheus.headers",
                                    "the metrics store refused access"))
    configuration = (ROOT / "docs" / "configuration.md").read_text()
    assert all(f"`{v}`" in configuration for v in ("PROMETHEUS_AUTH_DIR", "PROMETHEUS_CA_FILE", "PROMETHEUS_HEADERS"))
