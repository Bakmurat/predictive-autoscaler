"""release.py's change sets "operator" (test_release.py's world and fake Helm): the operator's image and, only when
declared, the forecaster's image, CENTRAL_FORECAST_USE=enabled and the write allowlist's one entry; the live CRD first;
everything else of the forecaster untouched; and "operator-config", one entry on the same image. No replica write in any rendering, and nothing at all
while an Active period is open (active.py). The outcomes of an upgrade and the recovery are shared with the forecaster
change set and tested there."""

import copy
import json
import os
import shutil
import subprocess

import pytest
import yaml

import execlib as X
import part2_fixtures as PF
import prepare
import release as R
import transition_objects as T
from test_imageroll import served
from test_prepare_demo import GEN, N, build_world, gen_pod, run_phase
from test_release import RW, renderings, tree_digest

OLD_OPERATOR = "harbor.example/autoscaler/operator@sha256:" + "d" * 64
OLD_FORECASTER = "harbor.example/autoscaler/statistical-evaluation@sha256:" + "e" * 64
CRD = "predictiveautoscalers.autoscaling.devkuban.com"
CENTRAL = {"name": "CENTRAL_FORECAST_USE", "value": "enabled"}


def crd(revision, uid=None, fields=("mode", "centralForecast")):
    """The chart's file (without uid), or the live object of it: with what the API server adds."""
    schema = {"type": "object", "properties": {"spec": {"type": "object", "properties": {
        k: {"type": "string"} for k in fields}}}}
    doc = {"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
           "metadata": {"name": CRD, "labels": {R.CRD_REVISION: revision}},
           "spec": {"group": "autoscaling.devkuban.com", "versions": [
               {"name": "v1alpha1", "served": True, "storage": True, "schema": {"openAPIV3Schema": schema}}]}}
    if uid:
        doc["metadata"]["uid"] = uid
        doc["spec"]["conversion"] = {"strategy": "None"}
        doc["status"] = {"conditions": [{"type": "NamesAccepted", "status": "True"}, {"type": "Established", "status": "True"}]}
    return doc


class OW(RW):
    """The release after the forecaster rollout: the forecaster runs the record's image, the operator is next."""
    EXTRA = {"change": "operator"}

    def make_docs(self):
        _frm, done = renderings(self.release, self.control_ns, self.ns, self.to_image)
        self.operator_image = prepare._section(X.load_record(self.path, ("prepare",)))["release"]["operator_image"]
        op = copy.deepcopy(done[-1])
        full = f"{self.release}-predictive-autoscaler"
        op["metadata"].update(name=f"{full}-operator")
        op["metadata"]["labels"]["app.kubernetes.io/component"] = "operator"
        spec = op["spec"]["template"]["spec"]
        spec.update(serviceAccountName=f"{full}-operator", containers=[{
            "name": "operator", "image": OLD_OPERATOR, "env": [{"name": "ML_API_URL", "value": "https://f:8443"},
                                                               {"name": "LOG_LEVEL", "value": "info"}]}])
        frm = [*done, op]                                  # the subject is last: the fake Helm changes docs[-1]
        to = copy.deepcopy(frm)
        operator(to)["image"] = self.operator_image
        return frm, to

    def chart_crd(self, text):
        d = self.tmp / "to-tree" / "charts" / "predictive-autoscaler" / "crds"
        d.mkdir(parents=True, exist_ok=True)
        (d / "pa.yaml").write_text(text)

    def edit(self, **section):
        with open(self.path) as fh:
            doc = json.load(fh)
        doc["release_upgrade"].update(section)
        with open(self.path, "w") as fh:
            json.dump(doc, fh)

    def set_forecaster(self, which):                       # as Helm does it: every Deployment of the rendering
        for d in self.from_docs if which == "from" else self.to_docs:
            if d["kind"] == "Deployment":
                self.live(d["metadata"]["labels"]["app.kubernetes.io/component"])["spec"] = served(d["spec"])

    def live(self, component):
        return self.api.obj("Deployment", f"{self.release}-predictive-autoscaler-{component}", self.control_ns)

    @property
    def TREES(self):
        return str(self.tmp)


def operator(docs):
    return docs[-1]["spec"]["template"]["spec"]["containers"][0]


def forecaster(docs):
    return docs[-2]["spec"]["template"]["spec"]["containers"][0]


@pytest.fixture(scope="module")
def prepared(tmp_path_factory):
    home = tmp_path_factory.mktemp("operator-world")
    work, keep = home / "work", home / "pristine"
    work.mkdir()
    base = OW(build_world(work, PF.fake2.FakeApi2()))
    base.chart_crd(yaml.safe_dump(crd("7")))
    base.api.put(crd("7", "crd-uid-1"))
    shutil.copytree(work, keep)
    return {"work": work, "keep": keep, "world": copy.deepcopy(base), "digest": tree_digest(keep)}


@pytest.fixture
def w(prepared):
    shutil.rmtree(prepared["work"])
    shutil.copytree(prepared["keep"], prepared["work"])
    return copy.deepcopy(prepared["world"])


def refused(w, text):
    plan, saved = w.plan()
    assert any(text in p for p in plan["problems"]), plan["problems"]
    with pytest.raises(X.StagingError, match="problems"):
        R.apply_upgrade(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])
    assert not w.helm.mutating() and not w.lock()


def test_the_plan_changes_the_operators_image_only_and_binds_the_crd_and_both_live_deployments(w):
    plan, _saved = w.plan()
    full = f"{w.release}-predictive-autoscaler"
    assert plan["problems"] == [] and plan["change"] == "operator"
    d = plan["difference"]
    assert (d["added"], d["removed"], d["changed"]) == ([], [], [d["operator"]]) and "forecaster" not in d
    assert (d["from_image"], d["to_image"], d["added_env_names"]) == (OLD_OPERATOR, w.operator_image, [])
    assert (plan["operator"]["name"], plan["forecaster"]["name"]) == (f"{full}-operator", f"{full}-forecaster")
    assert plan["operator"]["uid"] and plan["operator"]["uid"] != plan["forecaster"]["uid"]
    c = plan["crd"]
    assert (c["name"], c["uid"], c["chart_revision"], c["live_revision"]) == (CRD, "crd-uid-1", 7, "7")
    assert c["established"] and c["live_spec_sha256"] == c["chart_spec_sha256"] == X.json_digest(crd("7")["spec"])


def test_an_applied_operator_upgrade_and_its_rollback_leave_the_forecaster_alone(w):
    before = copy.deepcopy(w.live("forecaster"))
    assert w.upgrade()["data"]["result"] == "applied"
    assert w.live("operator")["spec"] == served(w.to_docs[-1]["spec"]) and w.live("forecaster") == before
    plan, _saved = w.plan(R.plan_rollback, "plan-rollback")
    assert plan["problems"] == [] and any("evidence days" in n for n in plan["notes"])
    assert w.rollback()["data"]["result"] == "applied"
    assert w.live("operator")["spec"] == served(w.from_docs[-1]["spec"]) and w.live("forecaster") == before


@pytest.mark.parametrize("change,text", [
    (lambda w: operator(w.to_docs).update(args=["--x"]), "the operator Deployment differs in more than its image"),
    (lambda w: w.to_docs[-1]["spec"].update(replicas=2), "the operator Deployment differs in more than its image"),
    (lambda w: operator(w.to_docs)["env"].append(dict(CENTRAL)), "the change set declares no entry"),
    (lambda w: operator(w.to_docs)["env"][0].update(value="https://other:8443"), "the change set declares no entry"),
    (lambda w: operator(w.to_docs)["env"].reverse(), "the change set declares no entry"),
    (lambda w: operator(w.to_docs).update(image="harbor.example/autoscaler/operator@sha256:" + "0" * 64),
     "is not the record's operator image"),
    (lambda w: operator(w.to_docs).update(image=OLD_OPERATOR), "is not the record's operator image"),
    (lambda w: w.to_docs[-2]["spec"]["template"]["spec"]["containers"][0].update(image=OLD_OPERATOR),
     "-forecaster differs"),
    (lambda w: w.to_docs[-2]["spec"]["template"]["spec"]["containers"][0]["env"].pop(), "-forecaster differs"),
    (lambda w: w.to_docs[1]["rules"][0]["verbs"].append("patch"), "Role/"),
    (lambda w: w.to_docs.insert(0, {"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding",
                                    "metadata": {"name": "write", "namespace": w.ns}}), "adds RoleBinding"),
])
def test_any_other_difference_refuses_the_plan(w, change, text):
    change(w)
    refused(w, text)


@pytest.fixture
def both(w):
    """A new version of the product: the operator's and the forecaster's image in one upgrade."""
    installed(w, OLD_FORECASTER)
    w.edit(forecaster_image=True)
    return w


def installed(w, image):
    forecaster(w.from_docs)["image"] = image
    w.live("forecaster")["spec"] = served(w.from_docs[-2]["spec"])


def test_a_new_version_changes_both_images_in_one_upgrade_and_goes_back(both):
    w = both
    plan, _saved = w.plan()
    d, before = plan["difference"], {x: copy.deepcopy(w.live(x)["spec"]) for x in ("operator", "forecaster")}
    assert plan["problems"] == [] and d["changed"] == sorted([d["operator"], d["forecaster"]]) and not d["added"] + d["removed"]
    assert (d["from_image"], d["to_image"], d["added_env_names"]) == (OLD_OPERATOR, w.operator_image, [])
    assert d["forecaster_images"] == [OLD_FORECASTER, w.to_image]
    assert w.upgrade()["data"]["result"] == "applied"
    assert (w.live("operator")["spec"], w.live("forecaster")["spec"]) == tuple(served(x["spec"]) for x in w.to_docs[:-3:-1])
    back, _saved = w.plan(R.plan_rollback, "plan-rollback")
    assert back["problems"] == [] and any("the previous forecaster" in n for n in back["notes"])
    assert w.rollback()["data"]["result"] == "applied" and {x: w.live(x)["spec"] for x in before} == before


@pytest.mark.parametrize("change,text", [
    (lambda w: w.edit(forecaster_image=False), "-forecaster differs"),
    (lambda w: forecaster(w.to_docs).update(args=["--x"]), "the forecaster Deployment differs in more than its image"),
    (lambda w: forecaster(w.to_docs)["env"].append(dict(CENTRAL)), "the forecaster Deployment differs in more than its image"),
    (lambda w: w.to_docs[-2]["spec"].update(replicas=2), "the forecaster Deployment differs in more than its image"),
    (lambda w: w.to_docs[-2]["metadata"]["labels"].update(x="y"), "the forecaster Deployment differs in more than its image"),
    (lambda w: forecaster(w.to_docs).update(image=OLD_OPERATOR), "forecaster image is not the record's statistical image"),
    (lambda w: forecaster(w.to_docs).update(image=OLD_FORECASTER), "forecaster image is not the record's statistical image"),
    (lambda w: installed(w, w.to_image), "the forecaster image does not change from one digest to another"),
    (lambda w: installed(w, "harbor.example/autoscaler/statistical-evaluation:r4"),
     "the forecaster image does not change from one digest to another"),
    (lambda w: w.to_docs.pop(-2), "removes Deployment/"),
    (lambda w: operator(w.to_docs).update(args=["--x"]), "the operator Deployment differs in more than its image"),
    (lambda w: w.to_docs[1]["rules"][0]["verbs"].append("patch"), "Role/"),
    (lambda w: w.to_docs[2]["data"].update(a="2"), "ConfigMap/"),
    (lambda w: w.live("forecaster")["spec"].update(replicas=3), "the live forecaster differs"),
])
def test_a_new_version_changes_nothing_but_the_two_images(both, change, text):
    change(both)
    refused(both, text)


def test_the_central_forecast_entry_must_be_declared_and_then_be_there_exactly(w):
    w.edit(central_forecast=True)
    refused(w, "does not add exactly the one environment entry CENTRAL_FORECAST_USE=enabled")
    operator(w.to_docs)["env"].insert(1, dict(CENTRAL))
    plan, _saved = w.plan()
    assert plan["problems"] == [] and plan["difference"]["added_env_names"] == ["CENTRAL_FORECAST_USE"]
    operator(w.to_docs)["env"][1]["value"] = "true"
    refused(w, "does not add exactly the one environment entry")


def allowing(w, **change):
    return {"namespace": w.ns, "name": N, "uid": w.api.obj("Deployment", N, w.ns)["metadata"]["uid"], **change}


def test_the_allowlist_entry_must_be_declared_and_then_be_there_exactly(w):
    env, entry = operator(w.to_docs)["env"], allowing(w)
    env.append({"name": "SCALE_WRITE_ALLOWLIST", "value": f"demo/{N}={entry['uid']}"})
    refused(w, "the change set declares no entry")
    w.edit(write_allowlist=entry)
    plan, _saved = w.plan()
    assert plan["problems"] == [] and plan["difference"]["added_env_names"] == ["SCALE_WRITE_ALLOWLIST"]
    w.edit(central_forecast=True)                          # both declared: both, and nothing else
    refused(w, f"exactly the one environment entry CENTRAL_FORECAST_USE=enabled and the one SCALE_WRITE_ALLOWLIST=demo/{N}=")
    env.append(dict(CENTRAL))
    assert w.plan()[0]["problems"] == []
    env[-2]["value"] += ",demo/c28-demo-pa-r=" + PF.S_UID
    refused(w, "does not add exactly the one environment entry")


def test_an_allowlist_that_names_a_replaced_target_is_refused(w):
    operator(w.to_docs)["env"].append({"name": "SCALE_WRITE_ALLOWLIST", "value": f"demo/{N}={PF.S_UID}"})
    w.edit(write_allowlist=allowing(w, uid=PF.S_UID))
    refused(w, "is not the object the allowlist names by UID")


def test_no_rendering_may_hold_a_replica_write(w):
    for docs in (w.from_docs, w.to_docs):                  # Helm would bring back a binding that active.py deleted
        docs[1]["rules"].append({"apiGroups": ["apps"], "resources": ["deployments/scale"], "verbs": ["update"]})
    refused(w, "of the installed rendering allows a replica write: no revision of this release may hold")
    refused(w, "of the new rendering allows a replica write: no revision of this release may hold")


@pytest.mark.parametrize("left", [
    lambda w: T.permission("run", w.ns, N, w.control_ns, "op", "act1")[1], lambda w: T.leases("run", w.control_ns, "act1")[1]])
def test_nothing_is_upgraded_or_rolled_back_while_an_active_period_is_open(w, left):
    o = left(w)
    w.api.put(dict(copy.deepcopy(o), metadata=dict(o["metadata"], uid=PF.S_UID)))
    refused(w, "an Active period is open: its permission or its watchdog is there")
    kind = "rolebindings" if o["kind"] == "RoleBinding" else "leases"
    del w.api.objects[kind, o["metadata"]["namespace"], o["metadata"]["name"]]
    assert w.upgrade()["data"]["result"] == "applied"
    w.api.put(dict(copy.deepcopy(o), metadata=dict(o["metadata"], uid=PF.S_UID)))
    assert any("an Active period is open" in p for p in w.plan(R.plan_rollback, "plan-rollback")[0]["problems"])


def test_the_operators_change_sets_are_planned_while_this_runs_own_demand_serves(w):
    record = X.load_record(w.path, ("prepare",))
    run_phase(record, record.kube(w.api), "generator")
    w.api.put(gen_pod(f"{GEN}-0", w.api.obj("StatefulSet", GEN, "demo")["metadata"]["uid"]))
    assert w.plan()[0]["problems"] == []
    w.api.put(gen_pod("another-0", "somebody-elses"))      # a second generator is one for everybody
    refused(w, "generator pods may be running")


@pytest.mark.parametrize("damage,text", [
    (lambda w: w.api.obj("CustomResourceDefinition", CRD)["metadata"]["labels"].update({R.CRD_REVISION: "6"}),
     "the live CRD is revision 6 and the new chart's is 7"),
    (lambda w: w.api.obj("CustomResourceDefinition", CRD)["metadata"]["labels"].update({R.CRD_REVISION: "seven"}),
     "the live CRD is revision unknown"),
    (lambda w: w.api.obj("CustomResourceDefinition", CRD)["metadata"].pop("labels"),
     "the live CRD is revision unknown"),
    (lambda w: w.api.put(crd("7", "crd-uid-1", fields=("mode",))),          # the OLD schema under the new label
     "carries revision 7 but is not the new chart's CRD: it differs at "
     "spec.versions[0].schema.openAPIV3Schema.properties.spec.properties.centralForecast"),
    (lambda w: w.api.put(crd("7", "crd-uid-1", fields=("mode", "centralForecast", "zz"))),
     "spec.properties.<a key the chart does not have>"),
    (lambda w: w.api.obj("CustomResourceDefinition", CRD)["spec"].update(conversion={"strategy": "Webhook"}),
     "is not the new chart's CRD: it differs at spec.<a key the chart does not have>"),
    (lambda w: w.api.obj("CustomResourceDefinition", CRD)["metadata"]["labels"].update({R.CRD_REVISION: "10"}),
     "the live CRD is revision 10, newer than the new chart's 7"),
    (lambda w: w.api.obj("CustomResourceDefinition", CRD)["status"]["conditions"].pop(), "is not Established"),
    (lambda w: w.api.obj("CustomResourceDefinition", CRD).pop("status"), "is not Established"),
    (lambda w: w.chart_crd(yaml.safe_dump(crd("7")).replace(CRD, "others.autoscaling.devkuban.com")),
     "the CRD others.autoscaling.devkuban.com is not installed"),
    (lambda w: w.chart_crd("metadata: {name: x}\n"), "no readable name and revision label"),
    (lambda w: (w.tmp / "to-tree/charts/predictive-autoscaler/crds/two.yaml").write_text("{}"), "holds 2 CRD files"),
    (lambda w: w.live("operator")["spec"].update(replicas=3), "the live operator differs"),
    (lambda w: w.live("forecaster")["spec"].update(replicas=3), "the live forecaster differs"),
])
def test_the_crd_and_both_live_deployments_are_preconditions(w, damage, text):
    damage(w)
    refused(w, text)


def test_a_crd_changed_after_the_review_is_refused_at_the_apply(w):
    plan, saved = w.plan()
    assert plan["problems"] == []
    w.api.put(crd("7", "crd-uid-1", fields=("mode",)))
    with pytest.raises(X.StagingError):
        R.apply_upgrade(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])
    assert not w.helm.mutating() and not w.lock()


@pytest.mark.parametrize("section,text", [
    ({"change": "chart"}, "release_upgrade.change is one of"), ({"change": "grant"}, "release_upgrade.change is one of"),
    ({"central_forecast": "yes"}, "true or false"),
    ({"change": "forecaster", "central_forecast": True}, "only with the operator change"),
    ({"change": "operator-config"}, "which must state it"),
    ({"forecaster_image": "yes"}, "forecaster_image is true or false"),
    ({"change": "forecaster", "forecaster_image": True}, "forecaster_image is true or false, and true only with the operator"),
    ({"change": "operator-config", "central_forecast": True, "forecaster_image": True}, "true only with the operator change"),
    *(({"write_allowlist": a}, "write_allowlist belongs to the change set operator and is exactly") for a in (
        {}, "x", {"namespace": "demo", "name": N}, {"namespace": "other", "name": N, "uid": PF.S_UID},
        {"namespace": "demo", "name": "web", "uid": PF.S_UID}, {"namespace": "demo", "name": N, "uid": ""},
        {"namespace": "demo", "name": N, "uid": PF.S_UID, "also": 1})),
    ({"change": "operator-config", "central_forecast": True, "write_allowlist": {
        "namespace": "demo", "name": N, "uid": PF.S_UID}}, "belongs to the change set operator")])
def test_an_unknown_change_set_is_refused_before_anything_runs(w, section, text):
    w.edit(**section)
    with pytest.raises(X.StagingError, match=text):
        w.ctx()
    assert w.helm.calls == []


# --- operator-config ---------------------------------------------------------------------------------------------------

@pytest.fixture
def config(w):
    """One step later: the operator runs the record's image, and only its one entry is switched."""
    operator(w.from_docs)["image"] = w.operator_image
    operator(w.to_docs)["env"].insert(1, dict(CENTRAL))
    w.live("operator")["spec"] = served(w.from_docs[-1]["spec"])
    w.edit(change="operator-config", central_forecast=True)
    return w


def test_operator_config_switches_the_one_entry_on_and_off_on_the_same_image(config):
    w = config
    plan, _saved = w.plan()
    d = plan["difference"]
    assert plan["problems"] == [] and plan["change"] == "operator-config" and "crd" not in plan
    assert (d["added"], d["removed"], d["changed"]) == ([], [], [d["operator"]])
    assert d["from_image"] == d["to_image"] == w.operator_image
    assert (d["added_env_names"], d["removed_env_names"]) == (["CENTRAL_FORECAST_USE"], [])
    before = copy.deepcopy(w.live("operator")["spec"])
    assert w.upgrade()["data"]["result"] == "applied" and w.live("operator")["spec"] != before
    back, _saved = w.plan(R.plan_rollback, "plan-rollback")
    assert back["problems"] == [] and "restores the operator's previous environment" in back["notes"][0]
    assert w.rollback()["data"]["result"] == "applied" and w.live("operator")["spec"] == before


def test_operator_config_takes_the_entry_out_again(config):
    w = config
    operator(w.from_docs)["env"].insert(1, dict(CENTRAL))
    operator(w.to_docs)["env"].remove(CENTRAL)
    w.live("operator")["spec"] = served(w.from_docs[-1]["spec"])
    w.edit(central_forecast=False)
    plan, _saved = w.plan()
    assert plan["problems"] == [], plan["problems"]
    d = plan["difference"]
    assert (d["added_env_names"], d["removed_env_names"]) == ([], ["CENTRAL_FORECAST_USE"])


@pytest.mark.parametrize("damage,text", [
    (lambda w, to: to["env"].remove(CENTRAL), "does not add exactly the one environment entry"),
    (lambda w, to: to["env"].append(dict(CENTRAL)), "does not add exactly the one environment entry"),
    (lambda w, to: to["env"].append({"name": "X", "value": "y"}), "does not add exactly the one environment entry"),
    (lambda w, to: to["env"][1].update(value="true"), "does not add exactly the one environment entry"),
    (lambda w, to: to.update(args=["--x"]), "differs in more than its one environment entry"),
    (lambda w, to: to.update(image=OLD_OPERATOR), "is not the record's operator image"),
    (lambda w, to: (to.update(image=OLD_OPERATOR), operator(w.from_docs).update(image=OLD_OPERATOR)),
     "operator-config keeps the image: the installed rendering does not run the record's operator image"),
    (lambda w, to: w.to_docs[-2]["spec"].update(replicas=2), "-forecaster differs"),
])
def test_operator_config_refuses_everything_else(config, damage, text):
    damage(config, operator(config.to_docs))
    refused(config, text)


# --- the real chart -----------------------------------------------------------------------------------------------------

def test_the_real_chart_renders_the_declared_allowlist_and_no_replica_write(w, tmp_path):
    if not shutil.which("helm"):
        pytest.skip("helm not installed")
    record = X.load_record(w.path, ("prepare",))
    values = prepare.staging_values(record, prepare.load_params(record, "demonstration"), prepare._section(record))
    values["networkPolicy"]["prometheus"] = {"ipBlocks": ["10.0.0.0/8"]}
    (tmp_path / "values.yaml").write_text(yaml.safe_dump(values))

    def render(**overlay):
        (tmp_path / "overlay.yaml").write_text(yaml.safe_dump(overlay))
        out = subprocess.run(["helm", "template", w.release, os.path.join(PF.REPO, "charts", "predictive-autoscaler"),
                              "--namespace", w.control_ns, "-f", str(tmp_path / "values.yaml"), "-f",
                              str(tmp_path / "overlay.yaml"), "--kube-version", "1.35.9"],
                             capture_output=True, text=True, env=dict(os.environ, KUBECONFIG="/dev/null"))
        assert out.returncode == 0, out.stderr[-2000:]
        return {"raw": [doc for doc in yaml.safe_load_all(out.stdout) if doc]}
    w.edit(write_allowlist=allowing(w))
    before = {"images": {"operator": {"repository": OLD_OPERATOR.split("@")[0], "tag": "", "digest": OLD_OPERATOR.split("@")[1]}}}
    old, new = render(**before), render(operator={"writeAllowlist": [allowing(w)]})
    diff, problems = R.difference(w.ctx(), old, new)
    assert problems == [] and diff["added_env_names"] == ["SCALE_WRITE_ALLOWLIST"] and diff["changed"] == [diff["operator"]]
    assert R.write_roles(old["raw"]) == R.write_roles(new["raw"]) == []
    for operator_values in ({}, {"writeAllowlist": [allowing(w, uid=PF.S_UID)]},
                            {"writeAllowlist": [allowing(w)], "podLabels": {"team": "other"}},
                            {"writeAllowlist": [allowing(w)], "watchNamespaces": ["demo", "other"]}):
        assert R.difference(w.ctx(), old, render(operator=operator_values))[1], operator_values
    writes = render(operator={"rbac": {"scaleWrite": True, "scaleTargets": [N]}, "writeAllowlist": [allowing(w)]})
    assert R.write_roles(writes["raw"]) == [f"ClusterRole//{w.release}-predictive-autoscaler-operator-scale"]
