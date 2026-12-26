import copy
import json
import os

import pytest

import common_records as C
import execlib as X
import fake2
import calibrate as K
import cal_world as CW
import part2_fixtures as PF
from part2_fixtures import api, make_record  # noqa: F401
from cal_common import (  # noqa: F401
    CRON_GROUP, PA_GROUP, VPA_GROUP, _absent, _allow_ds, _ds, _guard_world, _hpa, _raw, _raw_doc, cal, cert,
    live_calibration_objects, lock_held, record_kube, run)


def test_s1_ondelete_daemonset_with_held_revision_is_settled(cal, api):
    """velero/node-agent on prod: OnDelete, none of its pods on the current template, all Ready: not a rollout."""
    ctx = cal()
    ds, pods = _ds(api, "node-agent", "OnDelete")
    _allow_ds(ctx, "node-agent")
    assert not any("rollout guard" in p for p in K.plan(ctx)["problems"])
    pods[1]["status"]["conditions"][0]["status"] = "False"           # a pod not Ready
    assert any("node-agent is mid-rollout (OnDelete" in p for p in K.plan(ctx)["problems"])
    pods[1]["status"]["conditions"][0]["status"] = "True"
    pods[0]["metadata"]["deletionTimestamp"] = "2026-11-09T00:00:00Z"   # a pod terminating
    assert any("terminating" in p for p in K.plan(ctx)["problems"])
    pods[0]["metadata"].pop("deletionTimestamp")
    ds["status"]["numberReady"] = 1                                     # status short of desired
    assert any("numberReady" in p for p in K.plan(ctx)["problems"])
    ds["status"]["numberReady"] = 2
    ds["metadata"]["generation"] = 7                                    # not yet observed
    assert any("has not observed" in p for p in K.plan(ctx)["problems"])
    # a RollingUpdate DaemonSet keeps the strict rule: a revision lag is a rollout
    ds2, _ = _ds(api, "agent-ru", "RollingUpdate", updated=1)
    _allow_ds(ctx, "agent-ru")
    ds["metadata"]["generation"] = 6
    probs = K.plan(ctx)["problems"]
    assert any("agent-ru is mid-rollout (updatedNumberScheduled" in p for p in probs)
    assert not any("node-agent" in p for p in probs)


def test_s1_ondelete_statefulsets_in_extra_owners(cal, api):
    """vmselect/vmstorage/vmalertmanager: OnDelete with a lagging currentRevision, guarded through extra_owners."""
    ctx = cal({"rollout_guard.extra_owners": [{"kind": "StatefulSet", "namespace": "monitoring",
                                               "name": "vmselect-vmst"}]})
    sts = api.put({"apiVersion": "apps/v1", "kind": "StatefulSet",
                   "metadata": {"name": "vmselect-vmst", "namespace": "monitoring", "generation": 3},
                   "spec": {"replicas": 2, "updateStrategy": {"type": "OnDelete"}},
                   "status": {"observedGeneration": 3, "replicas": 2, "readyReplicas": 2, "updatedReplicas": 2,
                              "currentRevision": "vmselect-a", "updateRevision": "vmselect-b"}})
    pods = []
    for i, node in enumerate(("worker-x", "worker-y")):
        p = fake2.pod(f"vmselect-vmst-{i}", "monitoring", node, owner=("StatefulSet", "vmselect-vmst"))
        p["metadata"]["ownerReferences"][0]["uid"] = sts["metadata"]["uid"]
        p["metadata"]["labels"] = {"controller-revision-hash": "vmselect-a"}
        p["status"] = {"phase": "Running", "conditions": [{"type": "Ready", "status": "True"}]}
        pods.append(api.put(p))
    assert not any("rollout guard" in p for p in K.plan(ctx)["problems"])
    api.objects.pop(("pods", "monitoring", "vmselect-vmst-1"))
    assert any("vmselect-vmst is mid-rollout (OnDelete: 1 pods for 2" in p for p in K.plan(ctx)["problems"])
    api.put(pods[1])
    sts["spec"]["updateStrategy"]["type"] = "RollingUpdate"           # the strict rule for RollingUpdate
    assert any("currentRevision differs" in p for p in K.plan(ctx)["problems"])


@pytest.mark.parametrize("change,why", [
    ("replace", "replaced pods during the plateau"),
    ("restart", "restarted during the plateau"),
    ("revision", "changed revision during the plateau"),
    ("template", "changed its template"),
])
def test_s1_guard_drift_during_a_plateau_stops_the_trial(cal, api, change, why):
    ctx = cal()
    ds, pods = _guard_world(ctx, api)

    def drift(world, api_):
        if any(k == "jobs" and n.endswith("t003") for (k, _, n) in api_.objects) and not world.__dict__.get("d"):
            world.d = True
            if change == "replace":
                old = api_.objects.pop(("pods", "velero", "node-agent-0"))
                new = copy.deepcopy(old)
                new["metadata"]["uid"] = fake2.new_uid()
                new["metadata"]["name"] = "node-agent-9"
                api_.objects[("pods", "velero", "node-agent-9")] = new
            elif change == "restart":
                api_.objects[("pods", "velero", "node-agent-1")]["status"]["containerStatuses"][0]["restartCount"] = 1
            elif change == "revision":
                api_.objects[("pods", "velero", "node-agent-1")]["metadata"]["labels"]["controller-revision-hash"] = \
                    "rev-6"
            else:
                d = api_.objects[("daemonsets", "velero", "node-agent")]
                d["metadata"]["generation"] = 7
                d["status"]["observedGeneration"] = 7
    ctx.world.hooks.append(drift)
    out = run(ctx)
    stopped = [e["data"] for e in ctx.entries() if e["event"] == "trial-stopped"]
    assert out["verdict"] == "NOT READY" and stopped and why in stopped[0]["reason"], stopped
    guards = [e["data"] for e in ctx.entries() if e["event"] == "plateau-guard"]
    assert guards and "DaemonSet/velero/node-agent" in guards[-1]["guard"]["owners"]
    assert set(guards[0]["guard"]["owners"]["DaemonSet/velero/node-agent"]["pods"].values().__iter__().__next__()) \
        == {"name", "revision", "restarts"}


def test_s2_a_missing_series_cannot_hide_in_a_sum(cal):
    ctx = cal()
    run(ctx)
    two = next(t for t in sorted(os.listdir(os.path.join(ctx.dir, "trials")))
               if json.load(open(os.path.join(ctx.dir, "trials", t, "result.json")))["n"] == 2)
    raw = _raw(ctx, two)
    r = K.evaluate_trial(ctx.con, raw)
    assert r["criteria"]["raw_freshness"]["fixture_cpu"] and \
        len(r["criteria"]["raw_freshness"]["fixture_cpu"]) == 2
    for source in ("fixture_cpu", "fixture_metrics"):
        gone = copy.deepcopy(raw)
        gone["observations"][f"raw_{source}"]["response"]["data"]["result"].pop(0)
        assert any(f"raw {source}: no raw samples for" in w for w in K.evaluate_trial(ctx.con, gone)["incomplete"])
    old = copy.deepcopy(raw)
    for v in old["observations"]["raw_ingress_cpu"]["response"]["data"]["result"][0]["values"][20:24]:
        v[1] = str(v[0] - 90)                                          # the newest raw sample 90 s old
    assert any("raw ingress_cpu" in w and "90 s old" in w for w in K.evaluate_trial(ctx.con, old)["incomplete"])
    steal = copy.deepcopy(raw)
    steal["observations"]["raw_steal"]["response"]["data"]["result"].pop(1)
    assert any("raw steal: no raw samples for" in w for w in K.evaluate_trial(ctx.con, steal)["incomplete"])


def test_s2_live_raw_freshness(cal, api):
    ctx = cal()
    ctx.world.raw_missing = {"worker-s"}
    assert any("required observation missing: raw steal" in p for p in K.plan(ctx)["problems"])
    ctx.world.raw_missing = set()

    def stale(world, api_):
        if any(k == "jobs" and n.endswith("t003") for (k, _, n) in api_.objects):
            world.raw_stale = {n for (k, _, n) in api_.objects if k == "pods" and "-ing-" in n}
    ctx.world.hooks.append(stale)
    out = run(ctx)
    stopped = [e["data"] for e in ctx.entries() if e["event"] == "trial-stopped"]
    assert out["verdict"] == "NOT READY" and "raw ingress" in stopped[0]["reason"]


def test_s3_reconcile_tolerance_must_be_zero(cal):
    ctx = cal()
    path = K.record_contract_path(ctx.record)
    good = json.load(open(path))
    for tol in ({"absolute": 2, "relative": 0}, {"absolute": 0, "relative": 0.001}, {"absolute": False, "relative": 0}):
        bad = copy.deepcopy(good)
        bad["criteria"]["reconcile_tolerance"] = tol
        open(path, "w").write(json.dumps(bad))
        with pytest.raises(X.StagingError, match="reconcile_tolerance must be"):
            K.load_contract(ctx.record, ctx.params)
    # with zero tolerance, one arrival the generator never dispatched is unaccounted, never absorbed
    open(path, "w").write(json.dumps(good))
    run(ctx)
    raw = _raw(ctx, "t003")
    for v in raw["observations"]["ingress_after"]["requests"]["response"]["data"]["result"][0]["values"] + \
            raw["observations"]["ingress_after"]["responses"]["response"]["data"]["result"][0]["values"]:
        v[1] = str(float(v[1]) + 1)
    assert any("unaccounted arrivals" in w for w in K.evaluate_trial(ctx.con, raw)["incomplete"])


def test_s4_idle_cpu_is_averaged_after_the_washout(cal):
    ctx = cal()
    path = K.record_contract_path(ctx.record)
    good = json.load(open(path))
    bad = copy.deepcopy(good)
    bad["work_selection"]["idle_s"] = 200                 # < 60 s rate window + 30 s scrape + 120 s averaging
    open(path, "w").write(json.dumps(bad))
    with pytest.raises(X.StagingError, match="idle_s must be at least the washout"):
        K.load_contract(ctx.record, ctx.params)
    open(path, "w").write(json.dumps(good))
    run(ctx)
    raw = _raw(ctx, "t001")
    obs = raw["observations"]
    assert obs["fixture_cpu_idle"]["start"] == obs["idle_window"]["start"] + 90
    assert obs["fixture_cpu_idle"]["end"] == obs["idle_window"]["end"] == obs["idle_window"]["start"] + 240
    assert K.evaluate_trial(ctx.con, raw)["verdict"] == "PASS"
    early = copy.deepcopy(raw)
    early["observations"]["fixture_cpu_idle"]["start"] = obs["idle_window"]["start"]     # contaminated beginning
    assert any("idle averaging window" in w for w in K.evaluate_trial(ctx.con, early)["incomplete"])
    gone = copy.deepcopy(raw)
    gone["observations"]["idle_raw_fixture_cpu"]["response"]["data"]["result"] = []
    assert any("raw fixture_cpu" in w for w in K.evaluate_trial(ctx.con, gone)["incomplete"])


def test_s5_example_contract_uses_prod_style_queries(cal):
    ctx = cal()
    q, fr = ctx.con["observer"]["queries"], ctx.con["observer"]["freshness"]
    for name in K.CPU_QUERIES:
        assert q[name].count('metrics_path="/metrics/cadvisor"') == q[name].count("container_"), name
    for name in ("fixture_cpu", "ingress_cpu", "generator_cpu"):
        assert 'metrics_path="/metrics/cadvisor"' in fr[name]
    assert 'job=~"__NAMESPACE__/c28cal-.+"' in q["ingress_up"] and ctx.con["stops"]["node_label"] == "nodename"
    assert ctx.con["observer"]["scrape"] == "VMPodScrape" and ctx.con["observer"]["cpu_scrape_interval_s"] == 30
    bad = copy.deepcopy(ctx.con)
    bad["observer"]["queries"]["fixture_cpu_cores"] = q["fixture_cpu_cores"].replace("[1m]", "[5m]")
    assert any("rate window" in p for p in K._observer_problems(bad["observer"], X.import_harness().render))


def test_t1_freshness_is_judged_at_the_gate_time_with_full_coverage(cal):
    """Codex repro: gate 1000, evaluations 940/955/970, raw 880/895/910, max_staleness_s 60 passed."""
    ctx = cal()
    con = ctx.con
    stale_tail = _raw_doc([(940, 880), (955, 895), (970, 910)])
    why, d = K.raw_freshness(con, stale_tail, ["p"], "pod", 940, 1000)
    assert why and "missing head or tail" in why
    gap = _raw_doc([(940, 930), (955, 945), (985, 975), (1000, 990)])
    assert "gap" in K.raw_freshness(con, gap, ["p"], "pod", 940, 1000)[0]
    good = _raw_doc([(t, t - 10) for t in range(940, 1001, 15)])
    why, d = K.raw_freshness(con, good, ["p"], "pod", 940, 1000)
    assert why == "" and d["p"]["age_at_end_s"] == 10
    # every evaluation present but the raw samples stopped long ago: old at the gate time
    frozen = _raw_doc([(t, 925) for t in range(940, 1001, 15)])
    why, d = K.raw_freshness(con, frozen, ["p"], "pod", 940, 1000)
    assert "75 s old" in why and d["p"]["age_at_end_s"] == 75


def test_t2_new_pods_get_a_bounded_observer_warmup(cal):
    ctx = cal()
    out = run(ctx)
    assert out["verdict"] == "READY"
    ready = [e["data"] for e in ctx.entries() if e["event"] == "observer-ready"]
    assert ready[0]["trial"] == "t001" and ready[0]["waited_s"] >= ctx.world.scrape_delay
    # the idle interval began only after the observer saw the new pod
    raw = _raw(ctx, "t001")
    born = min(v for k, v in ctx.world.born.items() if k.startswith(ctx.nm["variants"][0] + "-"))
    assert raw["observations"]["idle_window"]["start"] >= born + ctx.world.scrape_delay


def test_t2_observer_warmup_timeout_is_not_ready(cal, api):
    ctx = cal()
    ctx.world.scrape_delay = 100_000                  # the new pods are never scraped
    out = run(ctx)
    c = cert(ctx)
    nr = [e["data"] for e in ctx.entries() if e["event"] == "observer-not-ready"]
    assert out["verdict"] == "NOT READY" and c["trials"] == 0 and c["halted"]["category"] == "incomplete"
    assert nr and nr[0]["timeout_s"] == 300
    assert live_calibration_objects(api, ctx.cal) == []


def test_t2_safety_guards_stay_active_during_the_warmup(cal, api):
    ctx = cal()
    ctx.world.scrape_delay = 100_000

    def intrude(world, api_):                         # a writer appears while the wait is under way
        born = [v for k, v in world.born.items() if k.startswith(ctx.nm["variants"][0] + "-")]
        if born and world.clock.now() >= min(born) + 30 and \
                ("horizontalpodautoscalers", "demo", "intruder") not in api_.objects:
            api_.put(_hpa(ctx.nm["variants"][0]))
    ctx.world.hooks.append(intrude)
    out = run(ctx)
    stopped = [e["data"] for e in ctx.entries() if e["event"] == "observer-wait-stopped"]
    assert out["verdict"] == "NOT READY" and cert(ctx)["halted"]["category"] == "stopped"
    assert stopped and any("replica writer" in p for p in stopped[0]["problems"])
    assert not any(e["event"] == "observer-not-ready" for e in ctx.entries())


def test_u1_absent_writer_api_is_discovery_proven_absent_and_bound(cal, api):
    """prod: the new PredictiveAutoscaler CRD is not installed yet (circular with S3)."""
    ctx = cal()
    served = K.plan(ctx)["writer_apis"]
    assert {g: served[g] for g in ("autoscaling", "keda.sh", PA_GROUP, "autoscaler.example.com")} == \
        dict.fromkeys(("autoscaling", "keda.sh", PA_GROUP, "autoscaler.example.com"), "served")
    assert served[CRON_GROUP] == served[VPA_GROUP] == K.ABSENT          # not served by the fake by default
    _absent(api)
    p = K.plan(ctx)
    assert p["problems"] == [], p["problems"]
    assert p["writer_apis"][PA_GROUP] == K.ABSENT == "API discovery-proven absent"
    assert p["writer_apis"]["autoscaling"] == "served"
    out = run(ctx)
    assert out["verdict"] == "READY"
    begin = [e["data"] for e in ctx.entries() if e["event"] == "calibration-begin"][0]
    assert begin["writer_apis"] == p["writer_apis"]
    assert K.reduce_bundle(ctx.dir)["reproduced"]


def test_u1_without_the_opt_in_other_helpers_still_refuse(cal, api):
    ctx = cal()
    _absent(api)
    with pytest.raises(X.StagingError, match="not served"):
        X.writer_inventory(record_kube(ctx), "demo", ["x"])           # the original, strict behaviour


@pytest.mark.parametrize("start_absent,toggle,why", [
    (True, PA_GROUP, f"{PA_GROUP} API discovery-proven absent -> served"),
    (False, "keda.sh", "keda.sh served -> API discovery-proven absent"),
])
def test_u2_writer_api_change_mid_trial_stops(cal, api, start_absent, toggle, why):
    ctx = cal()
    if start_absent:
        _absent(api)

    def flip(world, api_):
        if any(k == "jobs" and n.endswith("t003") for (k, _, n) in api_.objects) and not world.__dict__.get("f"):
            world.f = True
            if toggle in api_.groups:
                api_.groups = [g for g in api_.groups if g != toggle]
            else:
                api_.groups = api_.groups + [toggle]
    ctx.world.hooks.append(flip)
    out = run(ctx)
    stopped = [e["data"] for e in ctx.entries() if e["event"] == "trial-stopped"]
    assert out["verdict"] == "NOT READY" and stopped and why in stopped[0]["reason"], stopped


def test_u2_api_appearing_between_the_scale_intent_and_the_write(cal, api, monkeypatch):
    ctx = cal()
    _absent(api)
    real = C.append_receipt

    def append(rec, helper, event, data, *a, **kw):
        out = real(rec, helper, event, data, *a, **kw)
        if helper == K.HELPER and event.startswith("intent-") and data.get("op") == "calibrate-scale" and \
                PA_GROUP not in api.groups:
            api.groups = api.groups + [PA_GROUP]
        return out
    monkeypatch.setattr(C, "append_receipt", append)
    with pytest.raises(X.StagingError, match="pre-write check refused"):
        run(ctx)
    monkeypatch.setattr(C, "append_receipt", real)
    assert [e["data"]["result"] for e in ctx.entries() if e["event"] == "scale-write"] == ["not-submitted"]
    assert (api.objects[("deployments", "demo", ctx.nm["variants"][0])]["spec"].get("replicas") or 0) == 0
    rp = X.recover_plan(ctx.record, ctx.kube)
    assert [(a["observed"], a.get("state")) for a in rp["actions"]] == [("not-done", "not-applied")]
    PF.recover(ctx.record, ctx.kube)
    plan, digest = CW.reviewed(ctx, K.plan_stop, K.STOP, "stop-plan")
    K.stop(ctx, plan, digest, "a writer API appeared")
    assert not lock_held(ctx)


def test_u2_api_appearing_right_before_the_generator_job(cal, api, monkeypatch):
    ctx = cal()
    _absent(api)
    real = C.append_receipt

    def append(rec, helper, event, data, *a, **kw):
        out = real(rec, helper, event, data, *a, **kw)
        if event == "trial-begin" and data["trial"]["id"] == "t003" and PA_GROUP not in api.groups:
            api.groups = api.groups + [PA_GROUP]
        return out
    monkeypatch.setattr(C, "append_receipt", append)
    out = run(ctx)
    monkeypatch.setattr(C, "append_receipt", real)
    stopped = [e["data"] for e in ctx.entries() if e["event"] == "trial-stopped"]
    assert out["verdict"] == "NOT READY" and stopped[0]["reason"].startswith("before the generator Job")
    creates = [e["data"] for e in ctx.entries() if e["event"].startswith("intent-") and e["data"]["op"] == "create"
               and e["data"]["kind"] == "Job"]
    assert not any(c["name"].endswith("t003") for c in creates)            # the load was never written


def test_u3_only_successful_discovery_proves_absence(cal, api):
    ctx = cal()
    _absent(api)
    real = api.get

    for failure in (C.ApiError("get /apis: failed (forbidden, exit 1)", 403),
                    C.ApiError("get /apis: failed (timeout, exit 1)", 504), {"groups": [{"versions": []}]},
                    {"kind": "Status"}, None):
        def get(path, failure=failure):
            if path == "/apis":
                if isinstance(failure, Exception):
                    raise failure
                return failure
            return real(path)
        api.get = get
        assert any("API discovery failed" in p for p in K.plan(ctx)["problems"]), failure
    api.get = real
    # a served writer API that cannot be listed stays a refusal
    api.groups = api.groups + [PA_GROUP]

    def get(path):
        if path.startswith("/apis/autoscaling.devkuban.com/"):
            raise C.ApiError("list: failed (forbidden, exit 1)", 403)
        return real(path)
    api.get = get
    assert any("listing a served writer API failed" in p for p in K.plan(ctx)["problems"])
    api.get = real


def test_u3_availability_change_between_review_and_apply_is_refused(cal, api):
    ctx = cal()
    _absent(api)
    plan, digest = CW.reviewed(ctx)
    api.groups = api.groups + [PA_GROUP]
    with pytest.raises(X.StagingError, match="no longer produces the reviewed plan"):
        K.apply(ctx, plan, digest)
