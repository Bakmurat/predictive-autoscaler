"""permissions.py: the operator has no replica-write permission, from the authorizer's answers (impersonating the
ServiceAccount with its three groups) and a whole-cluster RBAC audit; errors and unclear answers are unproven."""

import copy
import json

import pytest

import permissions as P

SA_NS, SA, NS = "pa-eval-system", "pa-eval-predictive-autoscaler-operator", "demo"
T = ["c28-demo-pa-n", "c28-demo-pa-r"]


def rbac():
    role = {"kind": "ClusterRole", "metadata": {"name": "op-write"},
            "rules": [{"apiGroups": ["apps"], "resources": ["deployments/scale"], "verbs": ["get"]},
                      {"apiGroups": [""], "resources": ["pods"], "verbs": ["get", "list"]},
                      {"apiGroups": ["autoscaling.devkuban.com"], "resources": ["predictiveautoscalers/status"],
                       "verbs": ["get", "update", "patch"]}]}
    rb = {"kind": "RoleBinding", "metadata": {"name": "op-write", "namespace": NS},
          "roleRef": {"kind": "ClusterRole", "name": "op-write"},
          "subjects": [{"kind": "ServiceAccount", "name": SA, "namespace": SA_NS}]}
    return {"clusterroles": [role], "roles": [], "clusterrolebindings": [], "rolebindings": [rb]}


def fake_kubectl(lists, overrides=None, fail=()):
    overrides = overrides or {}
    calls = []

    def run(args):
        calls.append(args)
        if args[0] == "auth":
            assert "--as=system:serviceaccount:pa-eval-system:pa-eval-predictive-autoscaler-operator" in args
            assert {"--as-group=system:serviceaccounts", f"--as-group=system:serviceaccounts:{SA_NS}",
                    "--as-group=system:authenticated"} <= set(args)
            verb, res = args[2], args[3]
            key = (verb, res, "--subresource=scale" in args)
            if "-A" in args:
                key = key + ("-A",)
            else:
                assert args[args.index("-n") + 1] == NS
            word = overrides.get(key, "yes" if verb == "get" else "no")
            if word == "ERR":
                return 1, ""
            return (0 if word == "yes" else 1), word + "\n"
        kind = args[1]
        if kind in fail:
            return 1, ""
        if kind == "namespace" and args[2] == "kube-system":
            return 0, json.dumps({"metadata": {"uid": "cluster-uid-1"}})
        return 0, json.dumps({"kind": "List", "items": lists[kind]})
    run.calls = calls
    return run


def check(lists=None, overrides=None, fail=(), targets=T, cluster="cluster-uid-1"):
    k = fake_kubectl(lists or rbac(), overrides, fail)
    return P.verdict(P.collect(k, SA_NS, SA, NS, targets), SA_NS, SA, targets, cluster), k


def test_the_shadow_release_passes_and_every_question_was_asked():
    v, k = check()
    assert v["verdict"] == "pass", v
    asked = {(c[2], c[3], "--subresource=scale" in c) for c in k.calls if c[0] == "auth"}
    for name in ["deployments.apps"] + [f"deployments.apps/{t}" for t in T]:
        assert {("update", name, True), ("patch", name, True), ("get", name, True)} <= asked
    assert {("update", "deployments.apps", False), ("delete", "pods", False), ("create", "pods", False)} <= asked
    assert {c[1] for c in k.calls if c[0] == "get"} == set(P.RBAC_KINDS) | {"namespace"}
    assert {(c[2], c[3], "--subresource=scale" in c) for c in k.calls if "-A" in c and c[0] == "auth"} == {
        ("update", "deployments.apps", True), ("patch", "deployments.apps", True)}


@pytest.mark.parametrize("overrides, text", [
    ({("update", "deployments.apps/c28-demo-pa-n", True): "yes"}, "allows update on deployments/scale of Deployment"),
    ({("patch", "deployments.apps", True): "yes"}, "allows patch on deployments/scale of any"),
    ({("update", "deployments.apps", False): "yes"}, "allows update on deployments.apps"),
    ({("create", "pods", False): "yes"}, "allows create on pods"),
    ({("patch", "deployments.apps", True, "-A"): "yes"}, "cluster-wide"),
])
def test_any_write_answer_refuses(overrides, text):
    v, _ = check(overrides=overrides)
    assert v["verdict"] == "refused" and any(text in x for x in v["refused"]), v["refused"]


@pytest.mark.parametrize("edit, text", [
    (lambda r: r["clusterroles"][0]["rules"].append(
        {"apiGroups": ["apps"], "resources": ["deployments/scale"], "verbs": ["update"],
         "resourceNames": ["c28-demo-pa-n"]}), "resourceNames"),                 # name-restricted is still a grant
    (lambda r: r["clusterroles"][0]["rules"].append(
        {"apiGroups": ["*"], "resources": ["*"], "verbs": ["*"]}), "authorizes"),
    *((lambda r, res=res, group=group, verb=verb: r["rolebindings"].append(      # nobody is asked about other namespaces
        {"kind": "RoleBinding", "metadata": {"name": "elsewhere", "namespace": "other"},
         "roleRef": {"kind": "Role", "name": "w"}, "subjects": [{"kind": "Group", "name": "system:authenticated"}]})
       or r["roles"].append({"kind": "Role", "metadata": {"name": "w", "namespace": "other"},
                             "rules": [{"apiGroups": [group], "resources": [res], "verbs": [verb]}]}),
       f"RoleBinding/other/elsewhere -> Role/other/w authorizes ['{verb}'] on ['{res}'] in other")
      for group, res, verb in (("", "pods", "delete"), ("apps", "deployments/scale", "update"))),
])
def test_any_write_grant_reaching_the_identity_refuses(edit, text):
    r = rbac()
    edit(r)
    v, _ = check(lists=r)
    assert v["verdict"] == "refused" and any(text in x for x in v["refused"]), v["refused"]


@pytest.mark.parametrize("kw, text", [
    ({"overrides": {("update", "deployments.apps/c28-demo-pa-r", True): "ERR"}}, "no clear answer"),
    ({"overrides": {("get", "deployments.apps", True): "no"}}, "control failed"),
    ({"fail": ("rolebindings",)}, "could not be listed"),
    ({"overrides": {("patch", "deployments.apps", True, "-A"): "ERR"}}, "cluster-wide: no clear answer"),
    ({"targets": []}, "no target"),
])
def test_errors_and_unclear_answers_are_unproven(kw, text):
    v, _ = check(**kw)
    assert v["verdict"] == "unproven" and any(text in x for x in v["unproven"]), v["unproven"]


def test_a_binding_to_a_missing_role_is_unproven():
    r = rbac()
    r["rolebindings"][0]["roleRef"]["name"] = "gone"
    v, _ = check(lists=r)
    assert v["verdict"] == "unproven" and any("not found" in x for x in v["unproven"])


def test_another_identitys_grant_is_not_ours():
    r = rbac()
    r["clusterroles"].append({"kind": "ClusterRole", "metadata": {"name": "hpa"},
                              "rules": [{"apiGroups": ["apps"], "resources": ["deployments/scale"], "verbs": ["update"]}]})
    r["clusterrolebindings"].append({"kind": "ClusterRoleBinding", "metadata": {"name": "hpa"},
                                     "roleRef": {"kind": "ClusterRole", "name": "hpa"},
                                     "subjects": [{"kind": "ServiceAccount", "name": "hpa", "namespace": "kube-system"}]})
    assert check(lists=r)[0]["verdict"] == "pass"



def test_only_exit_0_yes_and_exit_1_no_count():
    def seven(args):
        if args[0] == "auth":
            return 7, ("yes" if args[2] == "get" else "no") + "\n"          # right words, wrong exit code
        return fake_kubectl(rbac())(args)
    v = P.verdict(P.collect(seven, SA_NS, SA, NS, T), SA_NS, SA, T, "cluster-uid-1")
    assert v["verdict"] == "unproven" and any("no clear answer (error)" in x for x in v["unproven"])

    def boom(args):
        if args[0] == "auth":
            raise TimeoutError("kubectl timed out")
        return fake_kubectl(rbac())(args)
    v = P.verdict(P.collect(boom, SA_NS, SA, NS, T), SA_NS, SA, T, "cluster-uid-1")
    assert v["verdict"] == "unproven"


def test_the_answering_cluster_must_be_the_recorded_one():
    v, _ = check(cluster="another-cluster")
    assert v["verdict"] == "unproven" and any("not the recorded cluster" in x for x in v["unproven"])
    assert v["cluster_uid"] == "cluster-uid-1" and v["recorded_cluster_uid"] == "another-cluster"


# --- all three identities against the chart's RENDERED roles (a small RBAC evaluator answers can-i) ----------------------

def rendered_rbac(engine="statistical"):
    import shutil
    import subprocess
    import os
    import yaml
    if not shutil.which("helm"):
        pytest.skip("helm not installed")
    chart = os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", "charts", "predictive-autoscaler")
    out = subprocess.run(["helm", "template", "pa-eval", chart, "-n", SA_NS, "--set", "operator.rbac.scaleWrite=false",
                          "--set", "operator.watchNamespaces={demo}", "--set", "prometheus.url=http://vm.invalid:8481",
                          "--set", "networkPolicy.enabled=false", "--set", f"forecaster.engine={engine}"],
                         capture_output=True, text=True, check=True).stdout
    docs = [d for d in yaml.safe_load_all(out) if d and d.get("kind") in
            ("ClusterRole", "Role", "ClusterRoleBinding", "RoleBinding")]
    return docs


def authorizer(docs, sa):
    def allowed(verb, res, sub, ns, name):
        group = "" if res == "pods" else "apps"
        want = res.split(".")[0] + ("/scale" if sub else "")
        roles = {(d["kind"], d["metadata"].get("namespace") or "", d["metadata"]["name"]): d for d in docs
                 if d["kind"] in ("ClusterRole", "Role")}
        for b in docs:
            if b["kind"] not in ("ClusterRoleBinding", "RoleBinding"):
                continue
            bns = b["metadata"].get("namespace") or ""
            if b["kind"] == "RoleBinding" and ns not in (bns,):
                continue
            if not any(s.get("kind") == "ServiceAccount" and s.get("name") == sa for s in b.get("subjects") or []):
                continue
            ref = b["roleRef"]
            role = roles.get((ref["kind"], bns if ref["kind"] == "Role" else "", ref["name"]))
            for r in (role or {}).get("rules") or []:
                if (group in r.get("apiGroups", []) or "*" in r.get("apiGroups", [])) and \
                        (want in r.get("resources", []) or "*" in r.get("resources", [])) and \
                        (verb in r.get("verbs", []) or "*" in r.get("verbs", [])) and \
                        (not r.get("resourceNames") or name in r["resourceNames"]):
                    return True
        return False

    def run(args):
        if args[0] == "auth":
            verb, res = args[2], args[3]
            name = res.split("/", 1)[1] if "/" in res else None
            ns = args[args.index("-n") + 1] if "-n" in args else "*"
            ok = allowed(verb, res.split("/")[0], "--subresource=scale" in args, ns, name)
            return (0, "yes\n") if ok else (1, "no\n")
        kind = args[1]
        if kind == "namespace":
            return 0, json.dumps({"metadata": {"uid": "cluster-uid-1"}})
        k = {"clusterroles": "ClusterRole", "roles": "Role", "clusterrolebindings": "ClusterRoleBinding",
             "rolebindings": "RoleBinding"}[kind]
        return 0, json.dumps({"items": [d for d in docs if d["kind"] == k]})
    return run


@pytest.mark.parametrize("role", P.ROLES)
def test_each_identity_passes_against_its_rendered_roles(role):
    docs = rendered_rbac("legacyLstm" if role == "trainer" else "statistical")          # only the older engine has a trainer
    sa = f"pa-eval-predictive-autoscaler-{role}"
    v = P.verdict(P.collect(authorizer(docs, sa), SA_NS, sa, NS, T, role), SA_NS, sa, T, "cluster-uid-1")
    assert v["verdict"] == "pass", (role, v["refused"], v["unproven"])
    # The verdict names the role that was asked about, also when the identity has bindings (it always has here).
    assert v["bindings_of_the_identity"] and v["role"] == role
    assert v["identity"] == f"system:serviceaccount:{SA_NS}:{sa}"


@pytest.mark.parametrize("role", P.ROLES)
def test_the_verdict_keeps_the_requested_role_when_the_identity_has_bindings(role):
    # The binding audit used a local variable named `role` and overwrote the requested role with the bound Role
    # OBJECT (or None); the verdict then returned that object as its "role". Needs no helm.
    k = fake_kubectl(rbac())
    v = P.verdict(P.collect(k, SA_NS, SA, NS, T, role), SA_NS, SA, T, "cluster-uid-1")
    assert v["bindings_of_the_identity"] == [{"binding": "RoleBinding/demo/op-write", "role": "ClusterRole/op-write",
                                              "role_found": True, "subjects": [f"ServiceAccount:{SA}"]}]
    assert v["role"] == role and isinstance(v["role"], str)
    json.dumps(v)                                                         # and the whole verdict is plain data


def test_the_verdict_keeps_the_requested_role_when_a_bound_role_is_missing_or_there_is_no_binding():
    missing = rbac()
    missing["clusterroles"] = []                                          # the binding refers to a role that is gone
    v = P.verdict(P.collect(fake_kubectl(missing), SA_NS, SA, NS, T), SA_NS, SA, T, "cluster-uid-1")
    assert v["verdict"] == "unproven" and v["role"] == "operator"        # it was None before
    none = {"clusterroles": [], "roles": [], "clusterrolebindings": [], "rolebindings": []}
    v = P.verdict(P.collect(fake_kubectl(none), SA_NS, SA, NS, T), SA_NS, SA, T, "cluster-uid-1")
    assert v["bindings_of_the_identity"] == [] and v["role"] == "operator"


# --- the positive list: every rule that is more than reading must be a reviewed one --------------------------------------

RBAC_API = "rbac.authorization.k8s.io"
ME = {"kind": "ServiceAccount", "name": SA, "namespace": SA_NS}
EVERY_USER = [{"apiGroups": ["authorization.k8s.io"], "resources": ["selfsubjectaccessreviews", "selfsubjectrulesreviews"],
               "verbs": ["create"]},
              {"apiGroups": ["authentication.k8s.io"], "resources": ["selfsubjectreviews"], "verbs": ["create"]}]


def bound(r, rules, subject=ME, ns=NS, name="more"):
    """A foreign role with these rules, and its binding."""
    kind, where = ("Role", {"namespace": ns}) if ns else ("ClusterRole", {})
    r["roles" if ns else "clusterroles"].append({"kind": kind, "metadata": {"name": name, **where}, "rules": rules})
    r["rolebindings" if ns else "clusterrolebindings"].append({
        "kind": f"{kind}Binding", "metadata": {"name": name, **where}, "roleRef": {"kind": kind, "name": name},
        "subjects": [subject]})
    return r


def cluster_rbac():
    """What reaches a ServiceAccount in every cluster, and the chart's own rules of the operator."""
    group = {"apiGroup": RBAC_API, "kind": "Group"}
    r = bound(rbac(), EVERY_USER, dict(group, name="system:authenticated"), None, "system:basic-user")
    return bound(r, [{"nonResourceURLs": ["/healthz", "/version"], "verbs": ["get"]}],
                 dict(group, name="system:serviceaccounts"), None, "system:discovery")


RULES = rbac()["clusterroles"][0]["rules"]


def listed(lists, rules=RULES, overrides=None):
    k = fake_kubectl(lists, overrides)
    return P.verdict(P.collect(k, SA_NS, SA, NS, T), SA_NS, SA, T, "cluster-uid-1", rules)


def test_the_charts_rules_reading_and_the_self_reviews_are_the_positive_list():
    assert listed(cluster_rbac())["verdict"] == "pass"
    reordered = [dict(reversed(list(r.items())), verbs=r["verbs"][::-1]) for r in RULES]
    assert listed(cluster_rbac(), reordered)["verdict"] == "pass"                          # a rule is a set of words
    v = listed(cluster_rbac(), [])
    assert v["verdict"] == "refused" and ["predictiveautoscalers/status" in x for x in v["refused"]] == [True]


FOREIGN = [                                             # each of them lets the operator change a replica count, see PERM-8
    ([{"apiGroups": ["apps"], "resources": ["statefulsets/scale"], "verbs": ["update"]}], {"ns": "other"}),
    ([{"apiGroups": ["apps"], "resources": ["replicasets/scale"], "verbs": ["*"]}], {}),
    ([{"apiGroups": ["autoscaling"], "resources": ["horizontalpodautoscalers"], "verbs": ["create"]}], {}),
    ([{"apiGroups": [RBAC_API], "resources": ["clusterroles"], "verbs": ["bind"]}], {"ns": None}),
    ([{"apiGroups": [""], "resources": ["users", "groups"], "verbs": ["impersonate"]}], {"ns": None}),
    ([{"apiGroups": [""], "resources": ["serviceaccounts/token"], "verbs": ["create"]}], {"ns": "kube-system"}),
    ([{"apiGroups": ["autoscaling.devkuban.com"], "resources": ["predictiveautoscalers"], "verbs": ["patch"]}], {}),
    ([{"apiGroups": ["apps"], "resources": ["deployments/scale"], "resourceNames": ["x"], "verbs": ["update"]}], {}),
    ([{"nonResourceURLs": ["*"], "verbs": ["*"]}], {"ns": None}),
    ([dict(RULES[2], verbs=["get", "update", "patch", "delete"])], {}),                    # a chart's rule with one verb more
]


@pytest.mark.parametrize("rules,where", FOREIGN)
@pytest.mark.parametrize("subject", [ME, {"kind": "Group", "name": "system:authenticated"},
                                     {"kind": "Group", "name": f"system:serviceaccounts:{SA_NS}"},
                                     {"kind": "User", "name": f"system:serviceaccount:{SA_NS}:{SA}"}])
def test_every_foreign_authority_is_found_and_named(rules, where, subject):
    v = listed(bound(cluster_rbac(), rules, subject, **where))
    assert v["verdict"] == "refused" and len(v["refused"]) == 1
    assert "Binding/" in v["refused"][0] and "more" in v["refused"][0]                     # what a person has to remove


@pytest.mark.parametrize("resource, verb", [
    ("secrets", "get"), ("secrets", "list"), ("secrets", "watch"), ("*", "get"),            # another account's token
    ("nodes/proxy", "get"), ("services/proxy", "get"), ("*/proxy", "get"),                  # these run commands on a GET
    ("pods/exec", "get"), ("pods/attach", "get"), ("pods/portforward", "get")])
def test_reading_what_is_as_good_as_a_write_is_found_until_it_is_reviewed(resource, verb):
    rule = {"apiGroups": [""], "resources": ["pods", resource], "verbs": [verb]}
    everybody = {"kind": "Group", "name": "system:serviceaccounts"}
    r = bound(cluster_rbac(), [rule], everybody, None, "proxier")
    assert listed(r)["refused"] == [f"ClusterRoleBinding/proxier -> ClusterRole/proxier authorizes ['{verb}'] on "
                                    f"['pods', '{resource}'] in (every namespace)"]
    assert listed(r, [*RULES, rule])["verdict"] == "pass"


def test_somebody_elses_authority_and_more_reading_are_no_finding():
    r = bound(cluster_rbac(), FOREIGN[0][0], {"kind": "ServiceAccount", "name": "hpa", "namespace": "kube-system"})
    r = bound(r, [{"apiGroups": ["", "apps"], "verbs": ["get", "list", "watch"], "resources": [
        "nodes", "pods", "pods/log", "configmaps", "serviceaccounts", "deployments", "deployments/scale"]}],
        ns=None, name="view")
    assert listed(r)["verdict"] == "pass"


def test_the_positive_list_leaves_the_authorizers_answers_as_they_were():
    v = listed(cluster_rbac(), overrides={("update", "deployments.apps", True, "-A"): "yes"})
    assert v["verdict"] == "refused" and "cluster-wide" in v["refused"][0]
    assert listed(cluster_rbac(), overrides={("patch", "pods", False): "x", ("delete", "pods", False): "ERR"}
                  )["verdict"] == "unproven"


# --- the positive proof after a grant: exactly one name, and nothing else ----------------------------------------------

ACTIVE = "pa-demo-active"
RULE = {"apiGroups": ["apps"], "resources": ["deployments/scale"], "resourceNames": [T[0]], "verbs": ["update"]}


def granted_rbac():
    r = cluster_rbac()
    r["roles"].append({"kind": "Role", "metadata": {"name": ACTIVE, "namespace": NS}, "rules": [dict(RULE)]})
    r["rolebindings"].append({"kind": "RoleBinding", "metadata": {"name": ACTIVE, "namespace": NS, "uid": "b-1"},
                              "roleRef": {"apiGroup": RBAC_API, "kind": "Role", "name": ACTIVE}, "subjects": [dict(ME)]})
    return r


ONE = {("update", f"deployments.apps/{T[0]}", True): "yes"}


def exact(lists=None, overrides=ONE, uid="b-1", granted=T[0], fail=(), cluster="cluster-uid-1"):
    k = fake_kubectl(lists or granted_rbac(), overrides, fail)
    return P.exact_grant(P.collect(k, SA_NS, SA, NS, T), SA_NS, SA, NS, T, granted, ACTIVE, uid, cluster, RULES)


def test_the_declared_grant_is_exact_and_no_absence():
    v = exact()
    assert v["verdict"] == "exact" and v["refused"] == v["unproven"] == []
    assert v["granted"] == {"namespace": NS, "name": T[0], "binding": ACTIVE, "binding_uid": "b-1"}
    assert v["answers"][T[0]]["update"] == "yes" and v["identity"].endswith(SA)            # what was answered, unedited
    v = listed(granted_rbac(), overrides=ONE)
    assert v["verdict"] == "refused" and any(f"RoleBinding/{NS}/{ACTIVE}" in x for x in v["refused"])


def edit(kind, name, **change):
    def do(r):
        o = next(o for o in r[kind] if o["metadata"]["name"] == name)
        for k, value in change.items():
            (o["metadata"] if k in o["metadata"] else o)[k] = value
    return do


@pytest.mark.parametrize("change,verdict", [
    (lambda r: r["rolebindings"].pop(), "refused"),                                        # no binding
    (lambda r: r["roles"].pop(), "refused"),                                               # no role
    (edit("rolebindings", ACTIVE, uid="b-2"), "refused"),                                  # another object
    (edit("rolebindings", ACTIVE, namespace="other"), "refused"),
    (edit("rolebindings", ACTIVE, subjects=[{"kind": "Group", "name": "system:authenticated"}]), "refused"),
    (edit("rolebindings", ACTIVE, roleRef={"apiGroup": RBAC_API, "kind": "ClusterRole", "name": ACTIVE}), "refused"),
    (edit("roles", ACTIVE, rules=[dict(RULE, resourceNames=T)]), "refused"),               # both names
    (edit("roles", ACTIVE, rules=[dict(RULE, resourceNames=[])]), "refused"),              # every name
    (edit("roles", ACTIVE, rules=[dict(RULE, verbs=["update", "patch"])]), "refused"),
    (edit("roles", ACTIVE, rules=[RULE, {"apiGroups": [""], "resources": ["pods"], "verbs": ["delete"]}]), "refused"),
    (lambda r: r["rolebindings"].append(dict(copy.deepcopy(r["rolebindings"][-1]), metadata={
        "name": "second", "namespace": NS, "uid": "b-9"})), "refused"),                    # the same role, bound again
    (lambda r: r["rolebindings"].append({"kind": "RoleBinding", "metadata": {"name": "for-another", "namespace": NS},
                                         "roleRef": {"kind": "Role", "name": ACTIVE},
                                         "subjects": [{"kind": "ServiceAccount", "name": "other"}]}), "refused"),
    (lambda r: bound(r, [dict(RULE)], ns="other"), "refused"),                             # the same name elsewhere
    (lambda r: r["clusterroles"][0]["rules"].append(dict(RULE, resourceNames=[T[1]])), "refused"),
    (lambda r: bound(r, FOREIGN[4][0], ns=None), "refused"),
])
def test_any_other_authority_is_not_the_declared_grant(change, verdict):
    r = granted_rbac()
    change(r)
    v = exact(lists=r)
    assert v["verdict"] == verdict, (v["refused"], v["unproven"])


@pytest.mark.parametrize("kw,verdict", [
    ({"overrides": {}}, "refused"),                                                        # the write is not in effect
    ({"overrides": {**ONE, ("update", f"deployments.apps/{T[1]}", True): "yes"}}, "refused"),
    ({"overrides": {**ONE, ("patch", f"deployments.apps/{T[0]}", True): "yes"}}, "refused"),
    ({"overrides": {**ONE, ("update", "deployments.apps", True): "yes"}}, "refused"),
    ({"overrides": {**ONE, ("update", "deployments.apps", True, "-A"): "yes"}}, "refused"),
    ({"overrides": {("update", f"deployments.apps/{T[0]}", True): "ERR"}}, "unproven"),
    ({"overrides": {**ONE, ("patch", "deployments.apps", True): "ERR"}}, "unproven"),
    ({"granted": "web"}, "refused"), ({"uid": ""}, "refused"), ({"uid": None}, "refused"),
    ({"fail": ("clusterrolebindings",)}, "unproven"), ({"fail": ("clusterroles",)}, "unproven"),
    ({"cluster": "another"}, "unproven"),
])
def test_answers_that_do_not_say_exactly_that_are_no_proof_of_the_grant(kw, verdict):
    v = exact(**kw)
    assert v["verdict"] == verdict, (v["refused"], v["unproven"])


def test_a_list_that_could_not_be_read_is_no_wrong_binding():
    # The binding cannot be judged when the bindings, or its role when the roles, were not listed: unproven, not refused.
    for kind in ("rolebindings", "roles"):
        v = exact(fail=(kind,))
        assert v["verdict"] == "unproven" and v["refused"] == [], v["refused"]


def test_the_rules_of_the_chart_for_the_operator_are_the_whole_positive_list():
    docs = rendered_rbac()
    mine = {b["roleRef"]["name"] for b in docs if b["kind"].endswith("Binding") and b["subjects"][0]["name"] == SA}
    rules = [r for d in docs if d["kind"] in ("ClusterRole", "Role") and d["metadata"]["name"] in mine for r in d["rules"]]
    k = authorizer(docs, SA)
    assert P.verdict(P.collect(k, SA_NS, SA, NS, T), SA_NS, SA, T, "cluster-uid-1", rules)["verdict"] == "pass"
    writing = [r for r in rules if set(r["verbs"]) - {"get", "list", "watch"}]
    for gone in writing:                                                                   # and each of them is needed
        less = [r for r in rules if r != gone]
        assert P.verdict(P.collect(k, SA_NS, SA, NS, T), SA_NS, SA, T, "cluster-uid-1", less)["verdict"] == "refused"
