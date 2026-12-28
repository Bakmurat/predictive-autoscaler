"""What the tests of calibrate.py share (test_calibrate.py, test_calibrate_2.py, ...)."""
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


@pytest.fixture
def cal(tmp_path, make_record, api):
    def _make(contract_over=None, nodes_alloc=("4", "8Gi"), images_over=None):
        record, con = CW.setup(tmp_path, make_record, api, contract_over, images_over, nodes_alloc)
        return CW.context(record, api)
    return _make


def run(ctx):
    plan, digest = CW.reviewed(ctx)
    assert plan["problems"] == [], plan["problems"]
    return K.apply(ctx, plan, digest)


def cert(ctx):
    return json.load(open(os.path.join(ctx.dir, "certificate.json")))


def events(ctx):
    return [e["event"] for e in ctx.entries()]


def lock_held(ctx):
    return os.path.exists(PF.lock_file(ctx.record))


def live_calibration_objects(api, cal_id):
    return sorted((k, n) for (k, _, n), o in api.objects.items()
                  if (o.get("metadata", {}).get("labels") or {}).get(K.CAL_LABEL) == cal_id)


# --- interruption safety ------------------------------------------------------------------------------------------

def _hpa(target):
    return {"apiVersion": "autoscaling/v2", "kind": "HorizontalPodAutoscaler",
            "metadata": {"name": "intruder", "namespace": "demo"},
            "spec": {"scaleTargetRef": {"apiVersion": "apps/v1", "kind": "Deployment", "name": target},
                     "minReplicas": 1, "maxReplicas": 4}}


class Crash(BaseException):
    pass


def _bundle_bytes(ctx):
    out = {}
    for root, _, fs in os.walk(ctx.dir):
        for f in fs:
            p = os.path.join(root, f)
            out[os.path.relpath(p, ctx.dir)] = open(p, "rb").read()
    return out


def _write_lock(ctx, **over):
    """A calibrate lock body as exclusive_lock writes it (this process, this host and boot), with overrides."""
    body = json.loads(C.exclusive_lock(ctx.record.doc, X.LOCK_SCOPE, holder=K.HELPER).body)
    body.update(over)
    path = PF.lock_file(ctx.record)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as fh:
        json.dump(body, fh, sort_keys=True)
    return path


# --- Codex review of 0657f2b: one regression test per finding --------------------------------------------------------

def _raw(ctx, trial):
    base = os.path.join(ctx.dir, "trials", trial)
    begin = [e["data"] for e in ctx.entries() if e["event"] == "trial-begin" and e["data"]["trial"]["id"] == trial]
    return {"trial": begin[0]["trial"], "generator_pod": json.load(open(os.path.join(base, "generator-pod.json"))),
            "pods_begin": json.load(open(os.path.join(base, "pods-begin.json"))),
            "pods_end": json.load(open(os.path.join(base, "pods-end.json"))),
            "observations": json.load(open(os.path.join(base, "observations.json")))}


def _summary(raw):
    term = raw["generator_pod"]["status"]["containerStatuses"][0]["state"]["terminated"]
    return term, json.loads(term["message"])


def _bump_dispatch(raw, delta):
    """Change the after-reading of one of THIS trial's pods (earlier pods' series are in the reading too)."""
    pods = {p["metadata"]["name"] for p in raw["pods_begin"][raw["trial"]["variant"]]}
    res = raw["observations"]["ingress_after"]["dispatched"]["response"]["data"]["result"]
    for v in next(x for x in res if x["metric"]["endpoint_pod"] in pods)["values"]:
        v[1] = str(float(v[1]) + delta)


# --- Codex re-review of ef8436b ------------------------------------------------------------------------------------

def _fixture_pod_and_template(ctx, api):
    tmpl = K.render_fixture(ctx.con, ctx.cal, ctx.params, 0)[0]["spec"]["template"]
    pod = {"metadata": {"name": "p", "labels": {**tmpl["metadata"]["labels"], "pod-template-hash": "abc"},
                        "annotations": dict(tmpl["metadata"]["annotations"])},
           "spec": CW.World._admit({**copy.deepcopy(tmpl["spec"]), "nodeName": "worker-w"})}
    return tmpl, pod


# --- c2.8s: guards before the contract freeze ------------------------------------------------------------------------

def _ds(api, name, strategy, ready=True, desired=2, updated=0, gen=6):
    ds = api.put({"apiVersion": "apps/v1", "kind": "DaemonSet",
                  "metadata": {"name": name, "namespace": "velero", "generation": gen},
                  "spec": {"updateStrategy": {"type": strategy}},
                  "status": {"observedGeneration": gen, "desiredNumberScheduled": desired,
                             "currentNumberScheduled": desired, "numberReady": desired, "numberAvailable": desired,
                             **({"updatedNumberScheduled": updated} if updated else {})}})
    pods = []
    for i, node in enumerate(("worker-w", "worker-s")[:desired]):
        p = fake2.pod(f"{name}-{i}", "velero", node, owner=("DaemonSet", name))
        p["metadata"]["ownerReferences"][0]["uid"] = ds["metadata"]["uid"]
        p["metadata"]["labels"] = {"controller-revision-hash": "rev-5"}
        p["status"] = {"phase": "Running", "conditions": [{"type": "Ready", "status": "True" if ready else "False"}],
                       "containerStatuses": [{"name": "c", "restartCount": 0}]}
        pods.append(api.put(p))
    return ds, pods


def _allow_ds(ctx, name):
    ctx.record.doc["reserve"]["allowed"]["daemonsets"].append({"namespace": "velero", "name": name})


def _guard_world(ctx, api):
    ds, pods = _ds(api, "node-agent", "OnDelete")
    _allow_ds(ctx, "node-agent")
    return ds, pods


# --- Codex review of 2aa1bcf ------------------------------------------------------------------------------------------

def _raw_doc(points):
    return {"start": 940, "end": 1000, "step": 15,
            "response": {"data": {"result": [{"metric": {"pod": "p"}, "values": [[t, str(v)] for t, v in points]}]}}}


# --- c2.8t: writer API groups that discovery proves absent -----------------------------------------------------------

PA_GROUP = "autoscaling.devkuban.com"


CRON_GROUP = "autoscaling.alibabacloud.com"


VPA_GROUP = "autoscaling.k8s.io"


def _absent(api, group=PA_GROUP):
    api.groups = [g for g in api.groups if g != group]


def record_kube(ctx):
    return ctx.record.kube(ctx.world.api)


def _cronhpa(target, name="nightly"):
    return {"apiVersion": "autoscaling.alibabacloud.com/v1beta1", "kind": "CronHorizontalPodAutoscaler",
            "metadata": {"name": name, "namespace": "demo"},
            "spec": {"scaleTargetRef": {"apiVersion": "apps/v1", "kind": "Deployment", "name": target},
                     "jobs": [{"name": "up", "schedule": "0 0 8 * * *", "targetSize": 4}]}}


def _vpa(target, mode=None, name="vpa"):
    spec = {"targetRef": {"apiVersion": "apps/v1", "kind": "Deployment", "name": target}}
    if mode is not None:
        spec["updatePolicy"] = {"updateMode": mode}
    return {"apiVersion": "autoscaling.k8s.io/v1", "kind": "VerticalPodAutoscaler",
            "metadata": {"name": name, "namespace": "demo"}, "spec": spec}


# --- the endpoints-rr ingress: per-request round-robin, least-privilege RBAC --------------------------------------------

def _ingress_pod_and_template(ctx):
    dep = next(o for o in K.render_ingress(ctx.con, ctx.cal, ctx.params) if o["kind"] == "Deployment")
    tmpl = dep["spec"]["template"]
    pod = {"metadata": {"name": "p", "labels": {**tmpl["metadata"]["labels"], "pod-template-hash": "abc"},
                        "annotations": dict(tmpl["metadata"]["annotations"])},
           "spec": CW.World._admit({**copy.deepcopy(tmpl["spec"]), "nodeName": "worker-w"})}
    return dep, tmpl, pod


# --- Codex review of PR #51, finding 3: the ingress's endpoint discovery is a gate ---------------------------------------

def _no_load(ctx):
    return not any(e["event"] == "trial-begin" for e in ctx.entries())


# --- contract v3: the ingress's no-ready rejections in the dispatch identity (c28cal-614e3450df) ---------------------

def _result(ctx, trial):
    return json.load(open(os.path.join(ctx.dir, "trials", trial, "result.json")))


def _no_ready_values(raw, side):
    return raw["observations"][f"ingress_{side}"]["no_ready"]["response"]["data"]["result"]


def _con_v2(con):
    """The same contract as v2 (observer.discovery without no_ready): the pre-v3 dispatch identity."""
    old = copy.deepcopy(con)
    old["schema"] = CW.V2
    old["observer"]["discovery"].pop("no_ready")
    return old


def _reading(at, dispatched, no_ready, step=15):
    """One aligned ingress reading (quiet: every sample equal) with the per-endpoint dispatch counters and the
    no-ready counter (None: the series does not exist yet)."""
    grid = list(range(at - 4 * step, at + 1, step))

    def doc(result):
        return {"start": grid[0], "end": at, "step": step, "response": {"status": "success", "data": {
            "resultType": "matrix", "result": result}}}
    return {"at": at,
            "up": doc([{"metric": {"pod": "ing-1"}, "values": [[t, "1"] for t in grid]}]),
            "dispatched": doc([{"metric": {"endpoint_pod": k}, "values": [[t, str(v)] for t in grid]}
                               for k, v in sorted(dispatched.items())]),
            "no_ready": doc([] if no_ready is None else [{"metric": {}, "values": [[t, str(no_ready)] for t in grid]}])}
