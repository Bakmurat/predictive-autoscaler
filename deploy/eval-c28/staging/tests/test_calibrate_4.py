import copy
import json
import os

import pytest

import common_records as C
import execlib as X
import calibrate as K
import cal_world as CW
import part2_fixtures as PF
from part2_fixtures import api, make_record  # noqa: F401
from cal_common import (  # noqa: F401
    CRON_GROUP, PA_GROUP, VPA_GROUP, _absent, _con_v2, _cronhpa, _fixture_pod_and_template,
    _ingress_pod_and_template, _no_load, _reading, _result, _vpa, cal, cert, live_calibration_objects,
    lock_held, record_kube, run)


def test_v1_cronhpa_is_a_replica_writer_served_or_absent(cal, api):
    ctx = cal()
    api.groups = api.groups + [CRON_GROUP]
    assert K.plan(ctx)["writer_apis"][CRON_GROUP] == "served" and K.plan(ctx)["problems"] == []
    api.put(_cronhpa(ctx.nm["variants"][0]))
    assert any("CronHorizontalPodAutoscaler/demo/nightly" in p for p in K.plan(ctx)["problems"])
    api.put(_cronhpa("some-other-app", name="other"))          # not ours: ignored
    api.objects.pop(("cronhpas", "demo", "nightly"))
    assert K.plan(ctx)["problems"] == []
    # the shared inventory (session/prepare) sees it as a writer too, once its API is served
    inv = X.writer_inventory(record_kube(ctx), "demo", ["some-other-app"])
    assert [w["kind"] for w in inv["some-other-app"]] == ["CronHorizontalPodAutoscaler"]
    # an unserved group is discovery-proven absent: its objects are not listed
    api.groups = [g for g in api.groups if g != CRON_GROUP]
    assert K.plan(ctx)["writer_apis"][CRON_GROUP] == K.ABSENT


def test_v1_cronhpa_appearing_mid_trial_stops(cal, api):
    ctx = cal()
    api.groups = api.groups + [CRON_GROUP]

    def cron(world, api_):
        if any(k == "jobs" and n.endswith("t003") for (k, _, n) in api_.objects) and \
                ("cronhpas", "demo", "nightly") not in api_.objects:
            api_.put(_cronhpa(ctx.nm["variants"][0]))
    ctx.world.hooks.append(cron)
    out = run(ctx)
    stopped = [e["data"] for e in ctx.entries() if e["event"] == "trial-stopped"]
    assert out["verdict"] == "NOT READY" and "CronHorizontalPodAutoscaler" in stopped[0]["reason"]


@pytest.mark.parametrize("mode", [None, "Auto", "Recreate", "Initial", "InPlaceOrRecreate"])
def test_v2_a_writing_vpa_refuses(cal, api, mode):
    ctx = cal()
    api.groups = api.groups + [VPA_GROUP]
    api.put(_vpa(ctx.nm["variants"][1], mode))
    want = mode or "Auto"                                     # the VPA API's default updateMode
    assert any(f"updateMode {want}" in p for p in K.plan(ctx)["problems"])


def test_v2_an_off_vpa_is_recorded_and_allowed_until_its_mode_changes(cal, api):
    ctx = cal()
    api.groups = api.groups + [VPA_GROUP]
    api.put(_vpa(ctx.nm["variants"][0], "Off", name="goldilocks-fixture"))
    p = K.plan(ctx)
    assert p["problems"] == [] and p["writer_apis"][VPA_GROUP] == "served"
    assert [v["update_mode"] for v in p["resource_writers"][ctx.nm["variants"][0]]] == ["Off"]

    def flip(world, api_):
        if any(k == "jobs" and n.endswith("t003") for (k, _, n) in api_.objects):
            api_.objects[("vpas", "demo", "goldilocks-fixture")]["spec"]["updatePolicy"]["updateMode"] = "Auto"
    ctx.world.hooks.append(flip)
    out = run(ctx)
    stopped = [e["data"] for e in ctx.entries() if e["event"] == "trial-stopped"]
    assert out["verdict"] == "NOT READY" and "updateMode Auto" in stopped[0]["reason"]


def test_v2_vpa_api_absent_or_disappearing(cal, api):
    ctx = cal()
    assert K.plan(ctx)["writer_apis"][VPA_GROUP] == K.ABSENT and K.plan(ctx)["problems"] == []
    api.groups = api.groups + [VPA_GROUP]

    def gone(world, api_):
        if any(k == "jobs" and n.endswith("t003") for (k, _, n) in api_.objects):
            api_.groups = [g for g in api_.groups if g != VPA_GROUP]
    ctx.world.hooks.append(gone)
    out = run(ctx)
    stopped = [e["data"] for e in ctx.entries() if e["event"] == "trial-stopped"]
    assert out["verdict"] == "NOT READY" and f"{VPA_GROUP} served -> API discovery-proven absent" in \
        stopped[0]["reason"]


# --- Codex review of PR #49 -------------------------------------------------------------------------------------------

def test_w1_api_appearing_at_begin_creates_nothing(cal, api, monkeypatch):
    """Codex repro: the PA API appearing at calibration-begin still let all eight objects be created."""
    ctx = cal()
    _absent(api)
    plan, digest = CW.reviewed(ctx)
    real = C.append_receipt

    def append(rec, helper, event, data, *a, **kw):
        out = real(rec, helper, event, data, *a, **kw)
        if event == "calibration-begin" and PA_GROUP not in api.groups:
            api.groups.append(PA_GROUP)
        return out
    monkeypatch.setattr(C, "append_receipt", append)
    with pytest.raises(X.StagingError, match="writer census refused creating"):
        K.apply(ctx, plan, digest)
    monkeypatch.setattr(C, "append_receipt", real)
    created = [e["data"] for e in ctx.entries() if e["event"].startswith("intent-") and e["data"].get("op") == "create"]
    assert created == [] and not lock_held(ctx)
    assert cert(ctx)["verdict"] == "NOT READY"                    # closed as stopped, nothing to clean


def test_w1_api_appearing_after_a_create_intent_is_not_submitted(cal, api, monkeypatch):
    ctx = cal()
    _absent(api)
    plan, digest = CW.reviewed(ctx)
    real = C.append_receipt

    def append(rec, helper, event, data, *a, **kw):
        out = real(rec, helper, event, data, *a, **kw)
        if helper == K.HELPER and event.startswith("intent-") and data.get("op") == "create" and \
                data.get("kind") == "Service" and PA_GROUP not in api.groups:
            api.groups.append(PA_GROUP)                           # after the first Service's intent, before its POST
        return out
    monkeypatch.setattr(C, "append_receipt", append)
    with pytest.raises(X.StagingError, match="pre-write check refused creating Service/"):
        K.apply(ctx, plan, digest)
    monkeypatch.setattr(C, "append_receipt", real)
    writes = [e["data"] for e in ctx.entries() if e["event"] == "create-write"]
    assert [w["result"] for w in writes] == ["not-submitted"] and writes[0]["what"].startswith("Service/")
    svc = writes[0]["what"].split("/", 1)[1]
    assert ("services", "demo", svc) not in api.objects                 # nothing was sent
    assert lock_held(ctx)
    rp = X.recover_plan(ctx.record, ctx.kube)
    assert [(a["kind"], a["observed"], a.get("state")) for a in rp["actions"]] == [("Service", "not-done",
                                                                                     "not-applied")]
    PF.recover(ctx.record, ctx.kube)
    plan2, digest2 = CW.reviewed(ctx, K.plan_stop, K.STOP, "stop-plan")
    K.stop(ctx, plan2, digest2, "a writer API appeared during creation")
    assert live_calibration_objects(api, ctx.cal) == [] and not lock_held(ctx)


def test_w2_a_failing_second_discovery_never_gives_a_clean_plan(cal, api):
    """Codex repro: the plan's second discovery failing gave writer_apis {"discovery": "failed"} with no problems."""
    ctx = cal()
    real, calls = api.get, []

    def get(path):
        if path == "/apis":
            calls.append(path)
            if len(calls) >= 2:
                raise C.ApiError("test discovery failure", 503)
        return real(path)
    api.get = get
    p = K.plan(ctx)
    api.get = real
    assert len(calls) == 1 and p["problems"] == [] and set(p["writer_apis"].values()) <= {"served", K.ABSENT}
    # and a failing (only) census is recorded AND refused: never a clean plan with failed evidence
    def failing(path):
        if path == "/apis":
            raise C.ApiError("test discovery failure", 503)
        return real(path)
    api.get = failing
    p = K.plan(ctx)
    api.get = real
    assert p["writer_apis"] == {"discovery": "failed"} and any("API discovery failed" in x for x in p["problems"])


@pytest.mark.parametrize("doc,why", [
    ({"groups": [{"name": "", "versions": [{"version": None}]}]}, "non-empty string name"),
    ({"groups": [{"name": "apps", "versions": [{"version": None}]}]}, "non-empty version"),
    ({"groups": [{"name": "apps", "versions": []}]}, "no versions list"),
    ({"groups": [{"name": "apps"}]}, "no versions list"),
    ({"groups": [{"name": "apps", "versions": [{"version": "v1"}]}, {"name": "apps", "versions": [{"version": "v1"}]}]},
     "listed twice"),
    ({"kind": "Status", "groups": []}, "not APIGroupList"),
    ({"groups": "apps"}, "groups is not a list"),
    ({"groups": [["apps"]]}, "non-empty string name"),
    (None, "not a JSON object"),
    ([], "not a JSON object"),
])
def test_w3_malformed_discovery_is_refused(cal, api, doc, why):
    ctx = cal()
    real = api.get
    api.get = lambda path: doc if path == "/apis" else real(path)
    with pytest.raises(C.ApiError, match=why):
        ctx.kube.discover_fresh()
    assert any("API discovery failed" in p for p in K.plan(ctx)["problems"])
    api.get = real
    good = X.validate_discovery({"kind": "APIGroupList", "groups": [
        {"name": "apps", "versions": [{"groupVersion": "apps/v1", "version": "v1"}]},
        {"name": "autoscaling", "versions": [{"groupVersion": "autoscaling/v2"}]}]})
    assert good == {"": ["v1"], "apps": ["v1"], "autoscaling": ["v2"]}


@pytest.mark.parametrize("kind", ["PredictiveAutoscaler", "HorizontalPodAutoscaler", "ScaledObject",
                                  "VerticalPodAutoscaler", "CronHorizontalPodAutoscaler"])
@pytest.mark.parametrize("answer", [None, {"kind": "Status"}, {"items": "x"}])
def test_w4_a_served_writer_api_must_answer_with_a_list(cal, api, kind, answer):
    """Codex repro: a served PA endpoint answering None (KubectlApi's 404) read as an empty list."""
    ctx = cal()
    api.groups = api.groups + [g for g in (VPA_GROUP, CRON_GROUP) if g not in api.groups]
    real, missing = api.get, X.path(kind, None)
    api.get = lambda path: answer if path == missing else real(path)
    probs = K.writer_problems(ctx)
    api.get = real
    assert any("listing a served writer API failed" in p and "no list response" in p for p in probs), probs
    # other callers keep the lenient list
    api.get = lambda path: None if path == missing else real(path)
    assert ctx.kube.list(kind, None) == []
    api.get = real


def test_w5_pre_job_stop_reports_a_foreign_job_of_that_name(cal, api, monkeypatch):
    ctx = cal()
    _absent(api)
    real = C.append_receipt

    def append(rec, helper, event, data, *a, **kw):
        out = real(rec, helper, event, data, *a, **kw)
        if event == "trial-begin" and data["trial"]["id"] == "t003" and PA_GROUP not in api.groups:
            api.groups.append(PA_GROUP)
            api.put({"apiVersion": "batch/v1", "kind": "Job", "metadata": {
                "name": K.job_name(ctx.cal, 3), "namespace": "demo"}, "spec": {}})
        return out
    monkeypatch.setattr(C, "append_receipt", append)
    out = run(ctx)
    monkeypatch.setattr(C, "append_receipt", real)
    stopped = [e["data"] for e in ctx.entries() if e["event"] == "trial-stopped"]
    assert out["verdict"] == "NOT READY" and "that this calibration did not create" in stopped[0]["reason"]
    assert ("jobs", "demo", K.job_name(ctx.cal, 3)) in api.objects               # never touched


def test_the_calibration_ingress_routes_per_request_with_least_privilege(cal):
    ctx = cal()
    R = X.import_harness().render
    objs = K.render_objects(ctx.con, ctx.cal, ctx.params, "script")
    order = [(o["kind"], o["metadata"]["name"]) for o in objs]
    ing = ctx.nm["ingress"]
    # the identity exists before the ingress Deployment that runs as it
    assert order.index(("RoleBinding", ing)) < order.index(("Deployment", ing))
    rbac = {o["kind"]: o for o in objs if o["kind"] in K.RBAC_KINDS}
    assert set(rbac) == {"ServiceAccount", "Role", "RoleBinding"}
    assert all(o["metadata"]["name"] == ing and o["metadata"]["namespace"] == "demo" for o in rbac.values())
    assert rbac["Role"]["rules"] == [{"apiGroups": ["discovery.k8s.io"], "resources": ["endpointslices"],
                                      "verbs": ["get", "list", "watch"]}]
    assert rbac["RoleBinding"]["subjects"] == [{"kind": "ServiceAccount", "name": ing, "namespace": "demo"}]
    assert rbac["RoleBinding"]["roleRef"] == {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": ing}
    assert rbac["ServiceAccount"]["automountServiceAccountToken"] is False
    assert not [o for o in objs if o["kind"] in ("ClusterRole", "ClusterRoleBinding")]
    assert {K._role(o, ctx.nm) for o in rbac.values()} == {"ingress-rbac"}
    dep = next(o for o in objs if o["kind"] == "Deployment" and o["metadata"]["name"] == ing)
    spec = dep["spec"]["template"]["spec"]
    env = {e["name"]: e["value"] for e in spec["containers"][0]["env"]}
    assert env["ROUTING"] == "endpoints-rr" and env["DISCOVERY_RESYNC_SECONDS"] == "30" and \
        env["DISCOVERY_STALE_SECONDS"] == "90"
    assert spec["serviceAccountName"] == ing and spec["automountServiceAccountToken"] is False
    vol, mount = R.ingress_token()
    assert spec["volumes"] == [vol] and spec["containers"][0]["volumeMounts"] == [mount]
    # the evaluation ingress has the same shape (render_common), names apart
    common = R.render_common(PF.base_params())
    cdep = next(o for o in common if o["kind"] == "Deployment" and o["metadata"]["name"] == "c28-ingress")
    cspec = cdep["spec"]["template"]["spec"]
    assert set(cspec) == set(spec) and cspec["volumes"] == spec["volumes"]
    cenv = {e["name"]: e["value"] for e in cspec["containers"][0]["env"]}
    assert set(cenv) == set(env) and all(cenv[k] == env[k] for k, _ in R.INGRESS_ROUTING_ENV)
    # a broader grant is refused at rendering
    broad = copy.deepcopy(objs)
    next(o for o in broad if o["kind"] == "Role")["rules"][0]["verbs"].append("create")
    with pytest.raises(R.ParamsError, match="RBAC"):
        R.audit_rbac(broad)


def test_rbac_objects_are_compared_strictly(cal):
    ctx = cal()
    rbac = {o["kind"]: o for o in K.render_ingress(ctx.con, ctx.cal, ctx.params) if o["kind"] in K.RBAC_KINDS}
    for kind, want in rbac.items():
        assert K.object_problems(kind, want, copy.deepcopy(want)) == [], kind
    live = copy.deepcopy(rbac["RoleBinding"])
    live["subjects"][0]["apiGroup"] = ""                                    # the API default for a ServiceAccount
    assert K.object_problems("RoleBinding", rbac["RoleBinding"], live) == []
    cases = [("Role", lambda o: o["rules"][0]["verbs"].append("delete")),
             ("Role", lambda o: o["rules"].append({"apiGroups": [""], "resources": ["secrets"], "verbs": ["get"]})),
             ("Role", lambda o: o["rules"][0]["resources"].append("endpoints")),
             ("RoleBinding", lambda o: o["subjects"].append({"kind": "ServiceAccount", "name": "default",
                                                            "namespace": "demo"})),
             ("RoleBinding", lambda o: o["subjects"][0].update(apiGroup="rbac.authorization.k8s.io")),
             ("RoleBinding", lambda o: o["roleRef"].update(kind="ClusterRole")),
             ("ServiceAccount", lambda o: o.update(automountServiceAccountToken=True)),
             ("ServiceAccount", lambda o: o.update(imagePullSecrets=[{"name": "x"}])),
             ("ServiceAccount", lambda o: o.pop("automountServiceAccountToken"))]
    for kind, mutate in cases:
        live = copy.deepcopy(rbac[kind])
        mutate(live)
        assert K.object_problems(kind, rbac[kind], live), (kind, live)


def test_the_ingress_pod_runs_as_its_service_account_and_nothing_else(cal):
    ctx = cal()
    dep, tmpl, pod = _ingress_pod_and_template(ctx)
    assert pod["spec"]["serviceAccount"] == ctx.nm["ingress"]               # the API server's deprecated mirror
    assert K.pod_problems("p", tmpl, pod) == []
    live = copy.deepcopy(dep)
    live["spec"]["template"]["spec"]["serviceAccount"] = ctx.nm["ingress"]
    assert K.object_problems("Deployment", dep, live) == []
    live["spec"]["template"]["spec"]["serviceAccount"] = "default"
    assert K.object_problems("Deployment", dep, live)
    for mutate in (lambda s: s.update(serviceAccount="default"),
                   lambda s: s.update(serviceAccountName="default", serviceAccount="default"),
                   lambda s: s.update(automountServiceAccountToken=True),
                   lambda s: s["volumes"].append({"name": "kube-api-access-x7k2p", "projected": {"sources": [
                       {"serviceAccountToken": {"path": "token", "expirationSeconds": 3607}}]}}),
                   lambda s: s["volumes"][0]["projected"]["sources"][0]["serviceAccountToken"].update(audience="x"),
                   lambda s: s["containers"][0]["env"].pop()):
        bad = copy.deepcopy(pod)
        mutate(bad["spec"])
        assert K.pod_problems("p", tmpl, bad), mutate
    # fixture pods still run as default, without a token
    ftmpl, fpod = _fixture_pod_and_template(ctx, None)
    assert fpod["spec"]["serviceAccount"] == "default" and K.pod_problems("p", ftmpl, fpod) == []


def test_cleanup_removes_the_ingress_identity_after_the_ingress(cal, api):
    ctx = cal()
    assert run(ctx)["verdict"] == "READY"
    deletes = [(e["data"]["kind"], e["data"]["name"]) for e in ctx.entries()
               if e["event"].startswith("intent") and e["data"].get("op") == "delete"
               and (e["data"].get("context") or {}).get("phase") == "cleanup"]
    ing = ctx.nm["ingress"]
    assert deletes.index(("Deployment", ing)) < min(deletes.index((k, ing)) for k in K.RBAC_KINDS)
    assert not [k for (k, _, n) in api.objects if n == ing]


def test_v1_contracts_are_refused_and_discovery_queries_are_validated(cal):
    ctx = cal()
    path = K.record_contract_path(ctx.record)
    con = json.load(open(path))
    old = copy.deepcopy(con)
    old["schema"] = "c28-calibration-contract/v1"
    old["observer"].pop("discovery")
    open(path, "w").write(json.dumps(old))
    with pytest.raises(X.StagingError, match="predates the endpoints-rr ingress"):
        K.load_contract(ctx.record, ctx.params)
    cases = [(lambda o: o.pop("discovery"), "observer must be exactly"),
             (lambda o: o["discovery"].pop("dispatched"), "observer.discovery must be exactly"),
             (lambda o: o["discovery"].update(endpoints='max by (endpoint_pod) (c28_ingress_endpoint{target="__TARGET__"})'),
              "must be a timestamp"),
             (lambda o: o["discovery"].update(stale="timestamp(c28_ingress_discovery_stale{pod=~\"__PODS__\"})"),
              "must not be a timestamp"),
             (lambda o: o["discovery"].update(dispatched='sum(c28_ingress_dispatched_total{target="__TARGET__"})'),
              "endpoint_pod"),
             (lambda o: o["discovery"].update(synced="max(c28_ingress_discovery_synced)"), "using __PODS__")]
    for mutate, msg in cases:
        bad = copy.deepcopy(con)
        mutate(bad["observer"])
        open(path, "w").write(json.dumps(bad))
        with pytest.raises(X.StagingError, match=msg):
            K.load_contract(ctx.record, ctx.params)


def test_stale_discovery_before_load_refuses_the_trial(cal, api):
    ctx = cal()
    ctx.world.disc_stale_from = CW.T0                 # the ingress reports stale discovery throughout
    out = run(ctx)
    nr = [e["data"] for e in ctx.entries() if e["event"] == "observer-not-ready"]
    assert out["verdict"] == "NOT READY" and cert(ctx)["halted"]["category"] == "incomplete"
    assert nr and any("stale discovery" in p for p in nr[0]["problems"]) and _no_load(ctx)
    assert live_calibration_objects(api, ctx.cal) == []


def test_never_synced_discovery_refuses_the_trial(cal):
    ctx = cal()
    ctx.world.disc_synced_from = CW.T0 + 10 ** 8
    run(ctx)
    nr = [e["data"] for e in ctx.entries() if e["event"] == "observer-not-ready"]
    assert nr and any("never synced" in p for p in nr[0]["problems"]) and _no_load(ctx)


def test_missing_discovery_metrics_refuse_the_trial(cal):
    ctx = cal()
    ctx.world.disc_missing = True                     # e.g. a ROUTING=service image: no discovery series at all
    out = run(ctx)
    nr = [e["data"] for e in ctx.entries() if e["event"] == "observer-not-ready"]
    assert out["verdict"] == "NOT READY" and _no_load(ctx)
    assert nr and any("discovery metrics missing or old" in p for p in nr[0]["problems"])


def test_a_membership_mismatch_before_load_refuses_the_trial(cal):
    ctx = cal()

    def hide(world, api_):                           # the ingress does not route to one of the live fixture pods
        pods = world._variant_pods(ctx.nm["variants"][0])
        if pods:
            world.disc_hidden = {pods[0]}
    ctx.world.hooks.append(hide)
    run(ctx)
    nr = [e["data"] for e in ctx.entries() if e["event"] == "observer-not-ready"]
    assert nr and any("discovery membership" in p for p in nr[0]["problems"]) and _no_load(ctx)


def test_stale_discovery_mid_measurement_stops_the_trial(cal, api):
    ctx = cal()

    def go_stale(world, api_):
        if world.disc_stale_from is None and any(k == "jobs" and n.endswith("t003") for (k, _, n) in api_.objects):
            world.disc_stale_from = world.clock.now() + 30
    ctx.world.hooks.append(go_stale)
    out = run(ctx)
    stopped = [e["data"] for e in ctx.entries() if e["event"] == "trial-stopped"]
    assert out["verdict"] == "NOT READY" and cert(ctx)["halted"]["category"] == "incomplete"
    assert stopped and stopped[0]["category"] == "incomplete" and "stale discovery" in stopped[0]["reason"]
    assert stopped[0]["trial"]["id"] == "t003" and live_calibration_objects(api, ctx.cal) == []


def test_an_extra_endpoint_mid_measurement_stops_the_trial(cal):
    ctx = cal()

    def rogue(world, api_):
        if not world.disc_extra and any(k == "jobs" and n.endswith("t003") for (k, _, n) in api_.objects):
            world.disc_extra = {"someone-elses-pod"}
    ctx.world.hooks.append(rogue)
    run(ctx)
    stopped = [e["data"] for e in ctx.entries() if e["event"] == "trial-stopped"]
    assert stopped and stopped[0]["category"] == "incomplete" and "discovery membership" in stopped[0]["reason"]


def test_a_membership_blip_between_polls_invalidates_the_trial_from_the_window(cal):
    """poll_s is 300 s: a blip between two live gates is caught by evaluate_trial over the recorded window."""
    ctx = cal()

    def blip(world, api_):
        if world.disc_extra_window is None and any(k == "jobs" and n.endswith("t003") for (k, _, n) in api_.objects):
            now = world.clock.now()
            # inside the measurement window, between the live polls (the Job starts now; settle 60 s)
            world.disc_extra, world.disc_extra_window = {"someone-elses-pod"}, (now + 400, now + 430)
    ctx.world.hooks.append(blip)
    run(ctx)
    r = json.load(open(os.path.join(ctx.dir, "trials", "t003", "result.json")))
    assert r["verdict"] == "INCOMPLETE" and any(w.startswith("discovery over the window: discovery membership")
                                                for w in r["incomplete"]), r["incomplete"]
    assert r["criteria"]["discovery"]["membership"]["mismatches"]
    assert K.reduce_bundle(ctx.dir)["reproduced"]


def test_per_endpoint_dispatch_is_recorded_per_trial_and_reconciled(cal):
    ctx = cal()
    out = run(ctx)
    assert out["verdict"] == "READY"
    seen = 0
    for t in sorted(os.listdir(os.path.join(ctx.dir, "trials"))):
        r = json.load(open(os.path.join(ctx.dir, "trials", t, "result.json")))
        pods = sorted(p["metadata"]["name"] for p in json.load(open(os.path.join(
            ctx.dir, "trials", t, "pods-begin.json")))[r["variant"]])
        d = r["criteria"]["dispatch"]
        assert sorted(d["by_endpoint"]) == pods and len(pods) == r["n"]
        assert d["total"] == r["criteria"]["ingress"]["received"] and max(d["by_endpoint"].values()) - min(
            d["by_endpoint"].values()) <= 1                       # the round-robin's evenness, measurable
        assert r["criteria"]["discovery"]["membership"]["expected"] == pods
        assert not r["criteria"]["discovery"]["membership"]["mismatches"]
        seen += 1
    assert seen > 3 and K.reduce_bundle(ctx.dir)["reproduced"]


def test_a_dispatch_that_does_not_reconcile_is_incomplete(cal):
    ctx = cal()
    ctx.world.dispatch_short = 5                       # arrivals received but never dispatched to a pod
    out = run(ctx)
    r = json.load(open(os.path.join(ctx.dir, "trials", "t001", "result.json")))
    assert out["verdict"] == "NOT READY" and r["verdict"] == "INCOMPLETE"
    assert any("does not reconcile" in w for w in r["incomplete"])


def test_discovery_verdict_is_pure_and_judges_every_evaluation():
    con = CW.contract("/nonexistent")
    step = con["observer"]["step_s"]
    grid = list(range(1000, 1000 + 10 * step, step))

    def rng(metric, fn, label="pod", names=("ing-1",)):
        return {"start": grid[0], "end": grid[-1], "response": {"data": {"result": [
            {"metric": {label: n}, "values": [[t, str(fn(n, t))] for t in grid]} for n in names]}}}
    obs = {"synced": rng("s", lambda n, t: 1), "stale": rng("s", lambda n, t: 0),
           "scrape_timestamp": rng("s", lambda n, t: t - 5),
           "endpoints": rng("e", lambda n, t: t - 5, "endpoint_pod", ("fx-a", "fx-b"))}
    why, d = K.discovery_verdict(con, obs, "ing-1", ["fx-a", "fx-b"], grid[0], grid[-1])
    assert why == [] and d["membership"]["evaluations"] == 10
    # an endpoint series left from an OLDER scrape is not current membership (a pod that left the set)
    old = dict(obs, endpoints=rng("e", lambda n, t: t - 5 if n == "fx-a" or t < grid[5] else grid[4] - 5,
                                  "endpoint_pod", ("fx-a", "fx-b")))
    why, d = K.discovery_verdict(con, old, "ing-1", ["fx-a", "fx-b"], grid[0], grid[-1])
    assert why and len(d["membership"]["mismatches"]) == 5
    # the live gate looks at the newest evaluation only
    assert K.discovery_verdict(con, old, "ing-1", ["fx-a"], grid[0], grid[-1], live=True)[0] == []



# --- the S1 images.json of a rebuild (build_images.py build.attempt) ------------------------------------------------

def test_a_rebuild_images_json_of_the_same_run_is_accepted(cal):
    """A later build of the same run carries attempt and suffixed tags; the contract binds refs by digest and the run
    id, never a tag, so it is accepted exactly like the run's first build."""
    tagged = {"fixture": {"ref": CW.FIXTURE, "tag": "harbor.example/autoscaler/c28-fixture:c28-" + PF.RUN + "-r2"},
              "generator": {"ref": CW.GENERATOR}}
    ctx = cal(images_over={"attempt": "r2", "images": tagged})
    K.load_contract(ctx.record, ctx.params)
    assert json.load(open(ctx.record.resolve("evidence/images.json")))["attempt"] == "r2"


def test_an_images_json_of_another_run_id_is_refused(cal):
    """A rebuild keeps the run id: an images.json whose run_id carries the attempt (or any other run) is refused."""
    with pytest.raises(X.StagingError, match="not this run's verified c28-images/v1 record"):
        cal(images_over={"run_id": PF.RUN + "-r2"})        # the context loads (and refuses) the contract


def test_v3_an_empty_endpoint_set_at_pass_level_reconciles_and_counts_the_failures(cal):
    """k arrivals answered 503 "no ready endpoint" (received, never dispatched) at a PASS-level load: the identity
    received = sum(dispatched) + no_ready holds, the k 503s are counted as failures (within the bound), PASS."""
    ctx = cal()
    ctx.world.no_ready_trials = {"t001": 2}
    out = run(ctx)
    assert out["verdict"] == "READY"
    r = _result(ctx, "t001")
    assert r["verdict"] == "PASS" and r["incomplete"] == [], r["incomplete"]
    d, ing = r["criteria"]["dispatch"], r["criteria"]["ingress"]
    assert d["no_ready"]["rejected"] == 2 and d["no_ready"]["absent"] == ["before"]
    assert d["total"] + 2 == ing["received"] == ing["answered"]
    ff, m = r["criteria"]["failure_fraction"], r["criteria"]["arrivals"]["measure"]
    assert m["failed"] == 2 and ff["measured"] == 2 / m["scheduled"] and ff["pass"]
    # the variant never rejected anything: an absent counter on both sides of the proven fresh ingress is 0
    r2 = _result(ctx, "t002")
    nr2 = r2["criteria"]["dispatch"]["no_ready"]
    assert {k: nr2[k] for k in ("before", "after", "absent", "rejected", "prior")} == {
        "before": 0.0, "after": 0.0, "absent": ["before", "after"], "rejected": 0.0, "prior": None}
    assert nr2["target"] == ctx.nm["variants"][1] and nr2["ingress"][1].startswith(ctx.nm["ingress"])
    # later trials of the same variant read the existing counter on both sides (no new rejection), continuing from
    # the observation t001 recorded on the same ingress pod identity
    r3 = _result(ctx, "t003")
    nr3 = r3["criteria"]["dispatch"]["no_ready"]
    assert r3["variant"] == r["variant"] and nr3["rejected"] == 0.0 and nr3["absent"] == []
    assert nr3["prior"] == {"trial": "t001", "value": 2.0} and nr3["ingress"] == d["no_ready"]["ingress"]
    assert K.reduce_bundle(ctx.dir)["reproduced"]


def test_v3_an_empty_endpoint_set_at_overload_is_a_fail_not_incomplete(cal):
    """The t006 shape of c28cal-614e3450df: an overloaded plateau with 5 no-ready 503s is a measured FAIL."""
    ctx = cal()
    ctx.world.no_ready_trials = {"t006": 5}
    run(ctx)
    r = _result(ctx, "t006")
    assert r["verdict"] == "FAIL" and r["incomplete"] == [], r["incomplete"]
    d, ing = r["criteria"]["dispatch"], r["criteria"]["ingress"]
    assert d["no_ready"]["rejected"] == 5 and d["total"] + 5 == ing["received"]
    assert K.reduce_bundle(ctx.dir)["reproduced"]


def test_v3_the_t006_numbers_reconcile_and_v2_keeps_its_verdict():
    """received 38401, dispatched 38396, no_ready 5 (c28cal-614e3450df t006)."""
    con = CW.contract("/nonexistent")
    pods = ["fx-a", "fx-b", "fx-c", "fx-d"]
    after = {"fx-a": 9599, "fx-b": 9599, "fx-c": 9599, "fx-d": 9599}
    obs = {"ingress_before": _reading(10_000, {}, None), "ingress_after": _reading(11_500, after, 5)}
    why, d = K.dispatch_counts(con, obs, pods, 38401.0)
    assert why == [] and d["total"] == 38396 and d["no_ready"]["rejected"] == 5
    assert K.dispatch_counts(con, obs, pods, 38402.0)[0][0].startswith("per-endpoint dispatch 38396 plus 5 no-ready")
    # v2: the same evidence still does not reconcile (its recorded verdicts stay reproducible)
    why, d2 = K.dispatch_counts(_con_v2(con), obs, pods, 38401.0)
    assert why == ["per-endpoint dispatch 38396 does not reconcile with the 38401 arrivals the ingress received "
                   "(each arrival must be dispatched exactly once)"] and "no_ready" not in d2
    # the stray-endpoint check stays
    stray = {"ingress_before": obs["ingress_before"], "ingress_after": _reading(11_500, dict(after, other=1), 5)}
    why, _ = K.dispatch_counts(con, stray, pods, 38402.0)
    assert any("outside the trial's fixture pods: ['other']" in w for w in why)
