"""active.py: every command's refusals, and every way its steps can be interrupted. The cluster is active_world.py's: the
real Watchdog runs in it, and its invariants are checked under every test here."""
import datetime
import hashlib
import io
import json
import os
import shlex
import signal
import subprocess
import sys
import uuid

import pytest

import active as A
import active_world as AW
import common_records as C
import execlib as X
import transition_objects as T
import transition_watchdog as W
from active_world import CTL, N, NS, OP, R, T0

BINDING, PERMISSION = f"/{NS}/rolebindings", f"/{NS}/rolebindings/{T.PERMISSION}"
TRIGGER, DOG = f"{T.PREFIX}-trigger-act1", f"{T.PREFIX}-watchdog-act1"
REVOKED = "PERMISSION REVOKED, and proven"


@pytest.fixture
def w(tmp_path):
    path, doc = AW.record(str(tmp_path))
    world = AW.World(path, doc)
    world.quick, world.late = True, 0
    yield world
    world.close()


def once(w, verb, part, what, nth=1, command=None):
    """The nth request of that verb whose path has that part goes wrong: a fault's name, a status, or a function."""
    left = [nth]

    def fault(p, v, path):
        if v == verb and part in path and command in (None, p.command):
            left[0] -= 1
            if left[0] == 0:
                return what(p) if callable(what) else what
        return None
    w.fault = fault


def always(w, verb, part, what):
    w.fault = lambda _p, v, path: what if v == verb and part in path else None


def said(p):
    return "\n".join(p.said)


def writes(w, *verbs):
    return [(verb, path.rsplit("/", 1)[-1]) for _, _, verb, path in w.requests if not verbs or verb in verbs]


def at_rest(w):
    """Whether the target's traffic is served whatever comes next."""
    return (w.pa["spec"]["mode"], w.target["spec"]["replicas"]) == ("Recommend", 12)


def refused(w, command, phrase, **args):
    """The command refuses with that reason, and changed nothing."""
    before = len(w.requests)
    p = w.run(command, **args)
    changed = [r for r in w.requests[before:] if r[1] == command]
    assert (p.code, changed) == (1, []) and "REFUSED, nothing was changed" in said(p) and phrase in said(p), said(p)
    return p


def pa_changed(w, name, **spec):
    pa = w.obj("PredictiveAutoscaler", name)
    pa["spec"].update(spec)
    w.touch(pa)


def dep_changed(w, name, ns=NS, **spec):
    dep = w.obj("Deployment", name, ns)
    dep["spec"].update(spec)
    w.touch(dep)


def replaced(w, kind, name):
    w.obj(kind, name)["metadata"]["uid"] = AW.uid(777)


def operator_env(w, *values, sa=OP):
    pod = w.obj("Deployment", OP, CTL)["spec"]["template"]["spec"]
    pod["containers"][0]["env"] = [{"name": A.ALLOWLIST, "value": v} for v in values]
    pod["serviceAccountName"] = sa


def harmless_right(w):
    """Another session installs something that every ServiceAccount of the cluster may use: they may create events."""
    w.put({"kind": "ClusterRole", "metadata": {"name": "other-tool"}, "rules": [
        {"apiGroups": [""], "resources": ["events"], "verbs": ["create"]}]})
    w.put({"kind": "ClusterRoleBinding", "metadata": {"name": "other-tool"},
           "roleRef": {"apiGroup": AW.RBAC, "kind": "ClusterRole", "name": "other-tool"},
           "subjects": [{"apiGroup": AW.RBAC, "kind": "Group", "name": "system:serviceaccounts"}]})


def helper_binding(w):
    """Somebody else's binding that lets the operator write everything."""
    w.foreign_at, w.revoked_at = w.t, None
    w.put({"kind": "ClusterRole", "metadata": {"name": "helper"}, "rules": [
        {"apiGroups": ["*"], "resources": ["*"], "verbs": ["*"]}]})
    w.put({"kind": "RoleBinding", "metadata": {"name": "helper", "namespace": NS},
           "roleRef": {"apiGroup": AW.RBAC, "kind": "ClusterRole", "name": "helper"},
           "subjects": [{"kind": "ServiceAccount", "name": OP, "namespace": CTL}]})


def named_as_well(w):
    """Somebody else's RoleBinding names the permission's Role, for an account of somebody else."""
    w.put({"kind": "RoleBinding", "metadata": {"name": "somebody", "namespace": NS},
           "roleRef": {"apiGroup": AW.RBAC, "kind": "Role", "name": T.PERMISSION},
           "subjects": [{"kind": "ServiceAccount", "name": "somebody", "namespace": "other"}]})


AS_WELL = f"RoleBinding/{NS}/somebody names Role/{T.PERMISSION}"


def somebody_may(w):
    return w.allowed("other", "somebody", "update", "apps", "deployments/scale", N, NS)


def denied(w):
    """The API server does not let the watchdog delete the binding, whatever the objects say."""
    answer, no = w.kubectl, (1, "no\n")
    w.kubectl = lambda args: no if args[:3] == ["auth", "can-i", "delete"] and "rolebindings" in args[3] else answer(args)


def dog(kind, ns, change, name=DOG):
    """(somebody changes one of the watchdog's objects, or deletes it: None; what is said of that)"""
    def do(w):
        w.robbed = True
        if change is None:
            del w.objects[kind, ns, name]
        else:
            change(w.obj(kind, name, ns))
            w.touch(w.obj(kind, name, ns))
    at = " everything: it is not there" if change is None else ""
    return do, f"{kind}/{name} in {ns} is not the reviewed one: it differs at{at}"


def dog_args(change):
    """The same for the arguments of its program."""
    return dog("Deployment", CTL, lambda o: change(o["spec"]["template"]["spec"]["containers"][0]["args"]))


ANOTHER_POD = "the watchdog's pod differs from its reviewed template at"
MORE = "(not in the reviewed rendering)"
# Fields that nobody reviewed, each at a place where it can change what runs: (of the pod's spec: change, where it shows)
FIELDS = {
    "another ConfigMap": (lambda s: s["volumes"][0]["configMap"].update(name="somebody"), "/volumes/0/configMap/name"),
    "another mount": (lambda s: s["containers"][0]["volumeMounts"][0].update(subPath="x"), f"/volumeMounts/0/subPath {MORE}"),
    "another program": (lambda s: s["containers"][0]["command"].__setitem__(5, "0" * 64), "/containers/0/command/5"),
    "a variable": (lambda s: s["containers"][0].update(env=[{"name": "PATH", "value": "/x"}]), f"/containers/0/env {MORE}"),
    "variables": (lambda s: s["containers"][0].update(envFrom=[{"configMapRef": {"name": "x"}}]), f"/containers/0/envFrom {MORE}"),
    "something before it": (lambda s: s.update(initContainers=[{"name": "x", "image": "x"}]), f"/initContainers {MORE}"),
    "something beside it": (lambda s: s["containers"].append({"name": "x", "image": "x"}), "/containers"),
    "something at its start": (lambda s: s["containers"][0].update(lifecycle={"postStart": {"exec": {"command": ["x"]}}}),
                               f"/containers/0/lifecycle {MORE}"),
    "another account": (lambda s: s.update(serviceAccountName="somebody"), "/serviceAccountName"),
    "the processes of the node": (lambda s: s.update(hostPID=True), f"/hostPID {MORE}"),
    "the token of another cluster": (lambda s: s["volumes"][1]["projected"]["sources"][1]["configMap"].update(name="somebody"),
                                     "/volumes/1/projected/sources/1/configMap/name"),
}
# guards that could not take the permission away, or that nobody has reviewed: it shows in their objects
OBJECTS = {
    "its Role beside the target is gone": dog("Role", NS, None),
    "its RoleBinding beside the target is gone": dog("RoleBinding", NS, None),
    "its Role beside its Leases is gone": dog("Role", CTL, None),
    "its RoleBinding beside its Leases is gone": dog("RoleBinding", CTL, None),
    "its account is gone": dog("ServiceAccount", CTL, None),
    "its program is gone": dog("ConfigMap", CTL, None),
    "its Deployment is gone": dog("Deployment", CTL, None),
    "the heartbeat is gone": dog("Lease", CTL, None, f"{T.PREFIX}-heartbeat-act1"),
    "it may only look": dog("Role", NS, lambda o: o["rules"][0].update(verbs=["get"])),
    "it may do more": dog("Role", NS, lambda o: o["rules"].append({"apiGroups": ["*"], "resources": ["*"], "verbs": ["*"]})),
    "another account may do the same": dog("RoleBinding", NS, lambda o: o["subjects"].append({"kind": "Group", "name": "x"})),
    "another program": dog("ConfigMap", CTL, lambda o: o["data"].update({T.SCRIPT_KEY: "pass"})),
    "another image": dog("Deployment", CTL, lambda o: o["spec"]["template"]["spec"]["containers"][0].update(image="x")),
    "somebody's variables": dog("Deployment", CTL, lambda o: o["spec"]["template"]["spec"]["containers"][0].update(
        envFrom=[{"configMapRef": {"name": "somebody"}}])),
    "nothing of it is carried out": dog("Deployment", CTL, lambda o: o["spec"].update(paused=True)),
    "it watches another Lease": dog_args(lambda args: args.__setitem__(args.index("--trigger-lease-uid") + 1, "x")),
    "no deadline": dog_args(lambda args: args.clear()),
    "no pod is wanted": dog("Deployment", CTL, lambda o: o["spec"].update(replicas=0)),
    "its Lease does not say what it is": dog("Lease", CTL, lambda o: o["metadata"].update(labels={}), TRIGGER),
}
# ... or in what runs, and what the API server lets it do
NOT_GUARDED = {
    **OBJECTS,
    "its pod is gone": (lambda w: w.objects.pop(("Pod", CTL, f"{DOG}-0")), "not exactly one watchdog pod"),
    "its pod was restarted": (lambda w: pod(w, restartCount=1), "not exactly one watchdog pod"),
    "its pod is being deleted": (lambda w: w.obj("Pod", f"{DOG}-0", CTL)["metadata"].update(
        deletionTimestamp="2027-01-01T00:00:00Z"), "not exactly one watchdog pod"),
    "its pod was made from another Deployment": (
        lambda w: w.obj("Pod", f"{DOG}-0", CTL)["spec"]["containers"][0]["args"].__setitem__(3, "1.8e9"), ANOTHER_POD),
    "the authorizer says no": (denied, "may the watchdog delete the binding: no, not yes"),
}


ENTRY = f"{NS}/{N}={AW.uid(1)}"
# what no command may start on: arm, grant, and (but for the counts and the confirmation) activate and watch
WRONG = {
    "no allowlist entry": (lambda w: operator_env(w), "exactly the one allowlist entry"),
    "an entry with another UID": (lambda w: operator_env(w, ENTRY[:-1] + "9"), "exactly the one allowlist entry"),
    "an entry more": (lambda w: operator_env(w, ENTRY, "demo/x=y"), "exactly the one allowlist entry"),
    "another ServiceAccount": (lambda w: operator_env(w, ENTRY, sa="other"), "exactly the one allowlist entry"),
    "the operator is gone": (lambda w: w.objects.pop(("Deployment", CTL, OP)), "exactly the one allowlist entry"),
    "the target was replaced": (lambda w: replaced(w, "Deployment", N), f"the target ({N}) is gone or was replaced"),
    "the target is gone": (lambda w: w.objects.pop(("Deployment", NS, N)), f"the target ({N}) is gone or was replaced"),
    "its autoscaler was replaced": (lambda w: replaced(w, "PredictiveAutoscaler", N),
                                    f"the target autoscaler ({N}) is gone"),
    "the copy was replaced": (lambda w: replaced(w, "Deployment", R), f"the copy ({R}) is gone or was replaced"),
    "the copy's autoscaler is gone": (lambda w: w.objects.pop(("PredictiveAutoscaler", NS, R)),
                                      f"the copy autoscaler ({R})"),
    "the target's settings": (lambda w: pa_changed(w, N, maxReplicas=20), "the settings of the target autoscaler"),
    "the copy's settings": (lambda w: pa_changed(w, R, minReplicas=2), "the settings of the copy autoscaler"),
    "the copy scales": (lambda w: pa_changed(w, R, mode="Active"),
                        f"{R}, which nothing may scale, is at 12 replicas in Active"),
    "the copy was scaled": (lambda w: dep_changed(w, R, replicas=11), f"{R}, which nothing may scale, is at 11 replicas"),
    "the count is out of bounds": (lambda w: dep_changed(w, N, replicas=13), "outside 1..12"),
}
NOT_AT_REST = {
    "the target is not at 12": (lambda w: dep_changed(w, N, replicas=11), "the target does not have 12 of 12 pods"),
    "pods do not serve": (lambda w: (setattr(w, "ready_limit", 11), w.serve()), "the target does not have 12 of 12 pods"),
    "Recommend is not confirmed": (lambda w: (setattr(w, "confirming", False), w.touch(w.pa)),
                                   "has not confirmed Recommend for the target"),
    "another helper is at work": (lambda w: open(w.lock_file, "w").close(), "the evaluation lock is taken"),
    "a part cannot be read": (lambda w: always(w, "get", f"deployments/{R}", 500), "refused 500"),
    "another command is at work": (lambda w: w.start("arm"),
                                   "another arm, grant, activate or back is at work"),
}


# --- the record ------------------------------------------------------------------------------------------------------

def test_the_record_is_checked_field_by_field(tmp_path):
    path, doc = AW.record(str(tmp_path))
    with open(path, "rb") as fh:
        data = fh.read()
    assert A.load(path, "arm") == (dict(doc, file=path, data=data), hashlib.sha256(data).hexdigest())
    for field in A.RECORD:
        for bad in (None, "", 0, [], {}):
            broken = AW.clone(doc)
            *parents, last = field.split(".")
            at = broken
            for key in parents:
                at = at[key]
            at[last] = bad
            with open(path, "w") as fh:
                json.dump(broken, fh)
            with pytest.raises(C.StagingError, match="does not say .*" + field.replace(".", r"\.")):
                A.load(path, "arm")
            del at[last]
            with open(path, "w") as fh:
                json.dump(broken, fh)
            with pytest.raises(C.StagingError, match="does not say .*" + field.replace(".", r"\.")):
                A.load(path, "arm")


def test_the_docstring_names_every_field_of_the_record():
    text = A.__doc__[A.__doc__.index("The record is one JSON file"):]
    assert not [f for f in A.RECORD if f.split(".")[-1] not in text]


@pytest.mark.parametrize("field", ["evidence_dir", "evaluation_record", "kubeconfig", "operator_rules", "schedule"])
def test_a_relative_path_is_refused(tmp_path, field):
    """systemd starts `watch` in another directory: it would never prove anything."""
    path, doc = AW.record(str(tmp_path))
    short = {k: os.path.relpath(v, tmp_path) if k == "path" else v for k, v in doc[field].items()} \
        if isinstance(doc[field], dict) else os.path.relpath(doc[field], tmp_path)
    with open(path, "w") as fh:
        json.dump(dict(doc, **{field: short}), fh)
    for command in ("arm", "stop"):
        with pytest.raises(C.StagingError, match=field + r".* \(a path must be absolute\)"):
            A.load(path, command)


HELPERS_RECORD = {
    "of another cluster": ({"cluster_uid": AW.uid(77)}, f"evaluation.json is the record of another cluster_uid: {AW.uid(77)}"),
    "of another run": ({"run_id": "c28-demo-0"}, "evaluation.json is the record of another run_id: c28-demo-0"),
    "without a directory": ({"lock_dir": None}, "the record needs lock_dir"),
    "with a relative directory": ({"lock_dir": "locks"}, "the record needs lock_dir")}


@pytest.mark.parametrize("command", ["arm", "grant", "activate"])
@pytest.mark.parametrize("what", [*HELPERS_RECORD, "that was changed", "that is gone"])
def test_what_gives_refuses_without_the_helpers_own_record(w, command, what):
    """Where their lock file is follows from it and from nothing else. What takes away does not read it: a file that somebody
    tidied up must not keep a period open."""
    steps = ("arm", "watch", "grant", "activate")
    w.there(*steps[:steps.index(command)]) if command != "arm" else None
    pin = w.doc["evaluation_record"]
    with open(pin["path"]) as fh:
        doc = json.load(fh)
    change, why = HELPERS_RECORD.get(what, ({"lock_dir": "/elsewhere"}, "evaluation.json is not the reviewed file"))
    data = json.dumps(dict(doc, **change)).encode()
    with open(pin["path"], "wb") as fh:
        fh.write(data)
    if what in HELPERS_RECORD:                                 # somebody reviewed the wrong one
        w.doc = dict(w.doc, evaluation_record=dict(pin, sha256=hashlib.sha256(data).hexdigest()))
    if what == "that is gone":
        os.unlink(pin["path"])
        why = "No such file or directory"
    refused(w, command, why)
    assert w.run("stop").code == 0 and w.run("back").code == 0 and w.shadow() == []


def test_the_record_of_an_open_period_is_the_copy_that_arm_made(tmp_path):
    """Somebody prepares the next record in the same file: not one command of this period may see it."""
    path, doc = AW.record(str(tmp_path))
    for command in ("arm", "status", "stop"):
        assert A.load(path, command)[0]["file"] == path                            # no period is open
    with open(path + ".armed", "w") as fh:
        json.dump(dict(doc, run_id="as-armed"), fh)
    for text in (json.dumps(dict(doc, cluster_uid="TODO")), json.dumps({"activation": "act2"}), "{"):
        with open(path, "w") as fh:
            fh.write(text)
        for command in ("status", "watch", "grant", "activate", "stop", "back"):
            r = A.load(path, command)[0]
            assert (r["run_id"], r["cluster_uid"], r["file"]) == ("as-armed", AW.CLUSTER, path + ".armed")
    with pytest.raises(C.StagingError, match="cannot be used"):
        A.load(path, "arm")                                                        # only this one reads the file itself
    with open(path, "w") as fh:
        json.dump(doc, fh)
    with open(path + ".armed", "w") as fh:
        fh.write("{")                                                              # the disk was full when it was made
    assert A.load(path, "stop")[0]["file"] == path


def test_only_stop_goes_on_without_the_copy_of_the_record(tmp_path, capsys):
    """`arm` was typed by somebody whose files nobody else may read. `back` went on with R, put the next record's activation
    away, which was not there, and said that no watchdog was left."""
    path, doc = AW.record(str(tmp_path))
    with open(path + ".armed", "w") as fh:
        json.dump(doc, fh)
    os.chmod(path + ".armed", 0)
    for command in ("status", "watch", "grant", "activate", "back"):
        with pytest.raises(C.StagingError, match=r"cannot be used: .*record\.json\.armed: PermissionError"):
            A.load(path, command)
    assert capsys.readouterr().out == "" and A.load(path, "stop")[0]["file"] == path
    assert "not used: " in (told := capsys.readouterr().out) and "record.json.armed: PermissionError" in told


@pytest.mark.parametrize("command", ["arm", "grant", "activate"])
def test_nothing_begins_with_files_that_are_not_the_reviewed_ones(w, command):
    """A fault that a test run had left in transition_watchdog.py beside active.py: every command succeeded, the pod ran it, the
    host died, and the operator could go on."""
    steps = ("arm", "watch", "grant", "activate")
    w.there(*steps[:steps.index(command)]) if command != "arm" else None
    good, there = w.doc["programs"], w.permitted
    for programs, name in (({**good, "active.py": "0" * 64}, "active.py"), ({**good, T.SCRIPT_KEY: "0" * 64}, T.SCRIPT_KEY),
                           ({"active.py": good["active.py"]}, T.SCRIPT_KEY)):
        w.doc = dict(w.doc, programs=programs)
        p = refused(w, command, f"{name} in {os.path.dirname(os.path.abspath(A.__file__))} is not the file that the record names")
        assert said(p).count("is not the file that the record names") == 1
    w.doc = dict(w.doc, programs={**good, "gone.py": "0" * 64})
    refused(w, command, "No such file or directory")
    assert w.permitted == there and w.run("status").code == 0 and w.run("back").code == 0 and w.shadow() == []


# --- kubectl ---------------------------------------------------------------------------------------------------------

def answers(code, err="", out=""):
    calls = []

    def run(args, **kw):
        calls.append((args, kw))
        if code == "timeout":
            raise subprocess.TimeoutExpired(args, kw["timeout"])
        return subprocess.CompletedProcess(args, code, out, err)
    api = A.Api({"path": "/k", "context": "prodcluster"}, run=run)
    api.fds = (7,)
    return api, calls


NAMED = 'Error from server (NotFound): rolebindings.rbac.authorization.k8s.io "pa-demo-active" not found'


@pytest.mark.parametrize("err", ["Error from server (NotFound): the server could not find the requested resource",
                                 "404 page not found", 'Error from server (NotFound): namespaces "demo" not found', ""])
def test_only_an_answer_that_names_the_object_says_that_it_is_absent(err):
    path = X.path("RoleBinding", NS, T.PERMISSION)
    assert answers(1, NAMED)[0].get(path) is None
    with pytest.raises(C.ApiError):
        answers(1, err)[0].get(path)
    with pytest.raises(C.NotFound):
        answers(1, NAMED)[0].delete(path, AW.uid(1))
    with pytest.raises(C.ApiError) as e:
        answers(1, err)[0].delete(path, AW.uid(1))
    assert not isinstance(e.value, C.NotFound) and e.value.status is None


def test_every_kubectl_has_a_time_limit_and_holds_the_lock():
    api, calls = answers(0, out=json.dumps({"kind": "Deployment", "metadata": {"name": N}}))
    api.get("/x")
    api.kubectl(["auth", "can-i"])
    assert [(k["timeout"], k["pass_fds"]) for _, k in calls] == [(A.CALL_S, (7,))] * 2
    assert "--request-timeout=10s" in calls[0][0]
    for write in (lambda: api.delete("/x/y", "u"), lambda: api.refusal("/x/y", "u", ["--as=x"]), lambda: api.create("/x", {}),
                  lambda: api.replace("/x/y", {}), lambda: api.json_patch(X.path("Deployment", NS, N), [])):
        write()                                                # the API server asks its webhooks first, and gives up after 34 s
    assert [(k["timeout"], k["pass_fds"]) for _, k in calls[2:]] == [(50, (7,))] * 5 and W.PATIENCE_SECONDS[1] == 40 > 34
    assert [[a for a in args if "timeout" in a] for args, _ in calls[2:]] == [["--request-timeout=40s"]] * 5
    with pytest.raises(C.ApiError) as e:
        answers("timeout")[0].get("/x")
    assert e.value.status is None


REFUSALS = {
    "The rolebindings \"pa-demo-active\" is invalid: : ValidatingAdmissionPolicy 'keep' with binding 'b' denied request: no":
        "ValidatingAdmissionPolicy 'keep'",
    'Error from server: admission webhook "a.example.com" denied the request: its owner was not found, ask "b"':
        'admission webhook "a.example.com"',
    'Error from server (Forbidden): rolebindings.rbac.authorization.k8s.io "pa-demo-active" is forbidden: User "x"': "forbidden",
    'Error from server (BadRequest): admission webhook "x" does not support dry run': "bad request"}
UNCLEAR = {
    'Error from server (InternalError): Internal error occurred: failed calling webhook "x": connection refused': "server error",
    'Error from server (InternalError): Internal error occurred: failed calling webhook "x": 403 Forbidden': "server error",
    'Error from server (InternalError): Internal error occurred: failed calling webhook "x": service "y" not found':
        "no clear answer",
    "Unable to connect to the server: net/http: request canceled (Client.Timeout exceeded)": "timeout",
    'Error from server (Conflict): Precondition failed: UID in precondition: 1, UID in object meta: 2': "conflict",
    NAMED: "not found", "": "no clear answer"}


def test_the_deletion_itself_is_asked_for_and_nothing_is_deleted():
    """The authorizer knows nothing of the policies and webhooks of the cluster. A `?dryRun` in the address does not count beside
    a body, and a proxy may drop the body: it is in both. What kubectl prints is not shown, only who refused."""
    path, who = X.path("RoleBinding", NS, T.PERMISSION), ["--as=system:serviceaccount:a:b", "--as-group=c"]
    api, calls = answers(0, out="{}")
    assert api.refusal(path, AW.uid(1), who) == ""
    (args, kw), = calls
    assert json.loads(kw["input"]) == {"kind": "DeleteOptions", "apiVersion": "v1", "dryRun": ["All"],
                                       "preconditions": {"uid": AW.uid(1)}}
    assert args[args.index("delete"):] == ["delete", "--raw", path + "?dryRun=All", "-f", "-", *who]
    for err, by in REFUSALS.items():
        assert answers(1, err)[0].refusal(path, AW.uid(1), who) == by
    for err, what in UNCLEAR.items():
        with pytest.raises(C.ApiError, match=f"^a dry run of the deletion of {path}: {what}$"):
            answers(1, err)[0].refusal(path, AW.uid(1), who)
    with pytest.raises(C.ApiError, match="no clear answer"):
        answers("timeout")[0].refusal(path, AW.uid(1), who)


def test_an_answer_that_is_not_json_is_an_unread_answer(w):
    a = A.Active(w.doc, answers(0, out="<html>")[0])
    with pytest.raises(C.ApiError, match="cannot be read"):
        a.get("Lease", "x", CTL)
    with pytest.raises(C.ApiError, match="not that object"):
        A.Active(w.doc, answers(0, out='{"metadata": {"name": "y", "uid": "1"}}')[0]).get("Lease", "x", CTL)


# --- judgements ------------------------------------------------------------------------------------------------------

def test_the_deadline_covers_seven_whole_days_from_any_hour():
    def end(text):
        return C.utc_now(lambda: A.whole_days_end(datetime.datetime.fromisoformat(text).timestamp()))
    assert end("2026-12-25T12:32:00Z") == end("2026-12-25T00:00:00Z") == "2027-01-02T02:00:00Z"
    assert end("2026-12-25T23:59:59Z") == "2027-01-02T02:00:00Z" and end("2026-12-26T00:00:00Z") == "2027-01-03T02:00:00Z"


def test_an_object_with_more_than_the_reviewed_one_is_another_one():
    role, binding = T.permission("run", NS, N, CTL, OP, "act1")
    assert A.differences(role, AW.clone(role)) == [] and A.differences(role, None)
    assert A.differences(role, dict(role, rules=[*role["rules"], {"apiGroups": ["*"]}])) == ["/rules"]
    assert A.differences(binding, dict(binding, subjects=[*binding["subjects"], {"kind": "Group"}])) == ["/subjects"]
    account, config = {"kind": "ServiceAccount", "metadata": {}}, {"kind": "ConfigMap", "metadata": {}, "data": {"a": "b"}}
    assert A.differences(account, dict(account, imagePullSecrets=[{"name": "x"}])) == [f"/imagePullSecrets {MORE}"]
    assert A.differences(config, dict(config, data={"a": "b", "c": "d"})) == ["/data"]
    assert A.differences(config, dict(config, binaryData={"c": "ZA=="})) == ["/data"]
    assert A.differences(binding, dict(binding, roleRef=dict(binding["roleRef"], name="x")))
    lease = T.leases("run", CTL, "act1")[1]
    assert A.differences(lease, dict(lease, spec={"holderIdentity": "armed:x"})) == []
    assert A.differences(lease, dict(lease, metadata=dict(lease["metadata"], labels={})))


@pytest.mark.parametrize("key, value", [("finalizers", ["example.com/keep"]), ("ownerReferences", [{"kind": "x"}]),
                                        ("deletionTimestamp", "2027-01-01T00:00:00Z")])
def test_what_keeps_an_object_or_takes_it_away_is_a_difference(w, key, value):
    """With a finalizer on the binding every deletion by the watchdog was answered with 200, and the operator could still
    write, past the deadline too. Labels and annotations that somebody adds change nothing."""
    a = A.Active(w.doc, None)
    for o in [*a.permission(), *a.guard()]:
        live = AW.clone(o)
        live["metadata"].setdefault("annotations", {})["x"] = live["metadata"]["labels"]["x"] = "y"
        assert A.differences(o, live) == A.differences(o, dict(live, metadata=dict(live["metadata"], **{key: []}))) == []
        live["metadata"][key] = value
        assert A.differences(o, live) == [f"/metadata/{key} {MORE}"], o["kind"]


@pytest.mark.parametrize("change", [{"observedGeneration": 6}, {"replicas": 13}, {"updatedReplicas": 11},
                                    {"readyReplicas": 11}, {"availableReplicas": None}])
def test_serving_means_every_pod_of_this_generation(change):
    st = {"observedGeneration": 7, "replicas": 12, "updatedReplicas": 12, "readyReplicas": 12, "availableReplicas": 12}
    dep = {"metadata": {"generation": 7}, "spec": {"replicas": 12}, "status": st}
    assert A.serving(dep, 12) and not A.serving(dep, 11) and not A.serving(dict(dep, status=dict(st, **change)), 12)


def deciding(**change):
    st = {"observedGeneration": 3, "mode": "Active", "targetUID": "u",
          "prediction": {"decisionOrigin": "2027-01-01T01:39:00Z"},
          "conditions": [{"type": k, "status": v, "reason": "Active", "observedGeneration": 3} for k, v in (
              ("Ready", "True"), ("CapacityConfigured", "True"), ("TelemetryAvailable", "True"),
              ("ConflictDetected", "False"), ("ScalingActive", "True"))]}
    for k, v in change.items():
        if k in ("targetUID", "observedGeneration", "mode", "prediction"):
            st[k] = v
        else:
            next(c for c in st["conditions"] if c["type"] == k).update(v)
    return {"metadata": {"generation": 3}, "spec": {"mode": "Active"}, "status": st}


@pytest.mark.parametrize("change, phrase", [
    ({"Ready": {"status": "False"}}, "Ready is False"),
    ({"CapacityConfigured": {"observedGeneration": 2}}, "CapacityConfigured is None"),
    ({"TelemetryAvailable": {"status": "Unknown"}}, "TelemetryAvailable is Unknown"),
    ({"ConflictDetected": {"status": "True"}}, "ConflictDetected is True, not False"),
    ({"targetUID": "v"}, "not about this Deployment"), ({"prediction": None}, "older than 5 intervals"),
    ({"prediction": {"decisionOrigin": "2027-01-01T01:34:59Z"}}, "older than 5 intervals")])
def test_the_operator_must_be_deciding_now_with_everything_a_decision_needs(change, phrase):
    assert A.not_deciding(deciding(), "u", 60, T0) == []
    assert phrase in "; ".join(A.not_deciding(deciding(**change), "u", 60, T0))


def test_a_time_is_read_as_python_3_10_can(monkeypatch):
    """There fromisoformat() does not take the Z, and `activate` was refused for it."""
    class Of310(datetime.datetime):
        @classmethod
        def fromisoformat(cls, text):
            raise ValueError(f"Invalid isoformat string: {text!r}")
    monkeypatch.setattr(datetime, "datetime", Of310)
    assert A.not_deciding(deciding(), "u", 60, T0) == []


def test_a_mode_is_confirmed_only_for_exactly_this_spec():
    assert A.confirms(deciding(), "Active") and not A.confirms(deciding(), "Recommend")
    for change in ({"observedGeneration": 2}, {"mode": "Recommend"}, {"ScalingActive": {"reason": "TargetNotAllowed"}},
                   {"ScalingActive": {"observedGeneration": 2}}):
        assert not A.confirms(deciding(**change), "Active")


def test_the_next_hour_must_be_quiet_and_in_the_schedule():
    schedule = {"origin_ms": 0, "per_minute_days": [[40] * 120 + [100] * 60, [41] * 60 + [40] * 60]}
    assert A.not_quiet(schedule, 0) == A.not_quiet(schedule, 60 * 60) == A.not_quiet(schedule, 240 * 60) == []
    for minute in (61, 180, 239):                              # and it says when to type it again
        assert "more than 40%" in A.not_quiet(schedule, minute * 60)[0]
        assert "the next quiet hour begins at 1970-01-01T04:00:00Z" in A.not_quiet(schedule, minute * 60)[0]
    assert "begins at 1970-01-01T00:00:00Z" in A.not_quiet(schedule, -1)[0]
    assert "or does not cover them: there is no quiet hour left" in A.not_quiet(schedule, 241 * 60)[0]


# --- status ----------------------------------------------------------------------------------------------------------

def test_status_names_the_next_command_at_every_step(w):
    seen = [w.next()]
    for command in ("arm", "watch", "grant", "activate"):
        w.there(command)
        seen.append(w.next())
    w.run("stop")
    seen.append(w.next())
    w.run("back")
    seen.append(w.next())
    assert [command for command, _ in seen] == [None, "watch", "grant", "activate", None, "back", None]
    assert "nothing. A new period begins with `arm`" in said(seen[0][1])
    assert "watch (the systemd unit of the page)" in said(seen[1][1])
    active = said(seen[4][1])
    assert "permission  THERE" in active and "Active" in active and "the period runs, and `stop` or `back` ends it" in active
    assert "until       2027-01-09T02:00:00Z" in active and "last proof  " in active and "-exact" in active
    assert w.shadow() == [] and not writes(w)[0][1].startswith("status")


def test_status_says_what_it_could_not_read_and_what_is_wrong(w):
    w.there("arm", "watch", "grant")
    always(w, "get", f"{T.PREFIX}-heartbeat", 500)
    command, p = w.next()
    assert command == "status" and "NOT READ    refused 500" in said(p)
    w.fault = lambda *_a: None
    pa_changed(w, R, mode="Active")
    command, p = w.next()
    assert command == "stop" and "WRONG       " in said(p)
    assert w.run("stop").code == 0


def test_a_command_in_another_cluster_does_nothing(w):
    w.obj("Namespace", "kube-system", None)["metadata"]["uid"] = AW.uid(5)
    for command in ("grant", "activate", "watch"):
        refused(w, command, "another cluster than the recorded one")
    refused(w, "arm", "another cluster than the recorded one")
    p = w.run("stop")                                          # it goes on trying: somebody may correct the kubeconfig
    assert p.code == 2 and "UNRESOLVED" in p.said[-1] and "another cluster than the recorded one" in p.said[-1]
    assert not w.requests


# --- arm -------------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("name", [*WRONG, *NOT_AT_REST])
def test_arm_refuses(w, name):
    change, phrase = {**WRONG, **NOT_AT_REST}[name]
    w.sleep(20)
    change(w)
    w.sleep(1)
    before = len(w.requests)
    p = w.run("arm")
    assert p.code == 1 and phrase in said(p), said(p)
    if name != "another command is at work":
        assert len(w.requests) == before and w.trigger is None and not os.path.exists(w.path + ".armed")


@pytest.mark.parametrize("hour, days", [(0, 8), (1.67, 8), (2, 8), (2.02, 8), (2.05, 9), (12, 9), (23.99, 9), (23.9999, 9)])
def test_arm_takes_the_longest_deadline_that_a_person_can_name(w, hour, days):
    """Two hours after a midnight, seven whole days covered, less than nine days away: nobody has to type it. The last one is
    typed right before a midnight, and its first object is of the next day."""
    midnight = T0 // 86400 * 86400
    w.t = typed = midnight + 86400 + hour * 3600 - T0
    p = w.run("arm")
    at = midnight + 86400 * (1 + days) + 7200
    assert p.code == 0 and f"ARMED until {C.utc_now(lambda: at)}" in said(p)
    assert A.whole_days_end(T0 + w.t) <= at < T0 + typed + 9 * 86400


TOO_LATE = "the watchdog's deadline no longer covers seven whole UTC days: `back`, then `arm`"


THERE = "a watchdog is there already ({}), or a part of one: "


def test_arm_typed_again_changes_nothing_and_on_a_later_day_nothing_begins(w):
    """Beside a watchdog that is whole `arm` has nothing to do. When seven whole days no longer fit, `grant` refuses too."""
    w.there("arm", "watch")
    before = AW.clone(w.trigger["metadata"]), len(writes(w))
    refused(w, "arm", THERE.format(w.trigger["spec"]["holderIdentity"]) + "the trigger Lease")
    assert (w.trigger["metadata"]["uid"], len(writes(w))) == (before[0]["uid"], before[1]) and w.next()[0] == "grant"
    w.sleep(86400 + 3 * 3600)
    asked = []
    once(w, "kubectl", "auth", lambda _p: asked.append(True), command="grant")
    refused(w, "grant", TOO_LATE)
    assert asked == []                                         # at once, and not after the proof
    command, p = w.next()
    assert command == "back" and f"TOO LATE    {TOO_LATE}" in said(p)
    assert w.run("back").code == 0 and w.shadow() == [] and "TOO LATE" not in said(w.next()[1])


def test_a_later_day_ends_no_period_that_is_active(w):
    unit = w.there()
    w.sleep(86400)
    command, p = w.next()
    assert command is None and "TOO LATE" not in said(p) and w.binding and not unit.gone
    assert w.run("activate").code == 0


def interrupted_arm(w):
    """`arm` is killed while it waits for the watchdog's pod, which does not start yet."""
    w.no_pods = True
    p = w.start("arm")
    w.sleep(60)
    w.kill(p)
    assert w.obj("Deployment", DOG, CTL) and not w.armed


def later_deadline(w, days):
    """Somebody changes what the watchdog's Deployment says of the deadline."""
    dep = w.obj("Deployment", DOG, CTL)
    args = dep["spec"]["template"]["spec"]["containers"][0]["args"]
    at = args.index("--deadline-epoch") + 1
    args[at] = repr(float(args[at]) + days * 86400)
    w.touch(dep)


ANOTHER_DEADLINE = f"Deployment/{DOG} in {CTL} is not the reviewed one: it differs at /spec/template/spec/containers/0/args/3"


@pytest.mark.parametrize("days", [30, 1, -1])
def test_no_command_takes_the_deadline_from_the_deployment(w, days):
    """The watchdog believes what its arguments say, and a deadline that is measured by itself is always right: `arm`, `grant`
    and `watch` accepted one of 38 days."""
    interrupted_arm(w)
    later_deadline(w, days)
    w.no_pods = False
    w.sleep(61)
    assert w.armed
    for command in ("arm", "grant", "activate"):
        refused(w, command, ANOTHER_DEADLINE)
    command, p = w.next()
    assert command == "back" and ANOTHER_DEADLINE in said(p) and "until       2027-01-09T02:00:00Z" in said(p)
    p = w.run("watch")
    assert p.code == 3 and ANOTHER_DEADLINE in said(p) and w.run("back").code == 0 and w.shadow() == []


def test_arm_does_not_say_armed_of_a_deployment_that_was_changed_while_it_waited(w):
    w.no_pods = True
    p = w.start("arm")
    w.sleep(60)
    later_deadline(w, 30)
    w.no_pods = False
    w.join(p)
    assert p.code == 2 and w.armed and ANOTHER_DEADLINE in said(p) and "ARMED" not in said(p), said(p)


def test_a_pod_that_was_made_from_another_deployment_is_not_the_watchdog(w):
    """Changed, started and changed back, in a Deployment that is paused: the objects are the reviewed ones again."""
    interrupted_arm(w)
    later_deadline(w, 30)
    w.no_pods = False
    w.sleep(61)
    later_deadline(w, -30)
    refused(w, "arm", "a watchdog is there already (armed:")
    p = w.run("watch")                                         # its proof looks at the pod as well
    assert p.code == 3 and ANOTHER_POD in said(p) and w.run("back").code == 0 and w.shadow() == []


@pytest.mark.parametrize("what", FIELDS)
def test_a_pod_with_a_field_that_nobody_reviewed_is_not_the_watchdog(w, what):
    """The pod of the reviewed Deployment has these fields and no others, but for what every cluster adds."""
    change, where = FIELDS[what]
    w.there("arm", "watch")
    change(w.obj("Pod", f"{DOG}-0", CTL)["spec"])
    p = refused(w, "grant", ANOTHER_POD)
    assert where in said(p), said(p)


@pytest.mark.parametrize("what", FIELDS)
def test_a_deployment_with_such_a_field_is_not_the_reviewed_one(w, what):
    change, where = FIELDS[what]
    w.there("arm", "watch")
    dep = w.obj("Deployment", DOG, CTL)
    change(dep["spec"]["template"]["spec"])
    w.touch(dep)
    p = refused(w, "grant", f"Deployment/{DOG} in {CTL} is not the reviewed one: it differs at /spec/template/spec/")
    assert where in said(p), said(p)


def test_a_program_that_was_exchanged_and_put_back_is_never_the_watchdog(w):
    """The objects are the reviewed ones again, and no field of a pod says what a ConfigMap held when it started. That program
    ran for a month longer, or did not look at the heartbeat; `arm`, `grant` and `activate` accepted it."""
    interrupted_arm(w)
    data = w.obj("ConfigMap", DOG, CTL)["data"]
    reviewed = data[T.SCRIPT_KEY]
    data[T.SCRIPT_KEY] = reviewed.replace("float(deadline)", "float(deadline) + 30 * 86400", 1)
    w.no_pods = False
    w.sleep(61)
    assert not w.armed and w.starts                            # the command does not start it
    data[T.SCRIPT_KEY] = reviewed
    w.sleep(61)
    assert w.armed and w.pods[DOG].deadline == A.Active.deadline({"trigger": w.trigger})
    refused(w, "arm", "a watchdog is there already (armed:")
    p = w.run("watch")                                         # its proof looks at the pod
    assert p.code == 3 and "never restarted" in said(p) and w.run("back").code == 0 and w.shadow() == []


@pytest.mark.parametrize("nth", range(2, 10))
@pytest.mark.parametrize("days", [0, 1, 5])
def test_nothing_that_another_arm_has_left_is_taken_up(w, nth, days):
    """The first object says when it was made, by a clock that only its own `arm` has compared. nth: the write before which it
    dies. Also when somebody has deleted that first object: the others were taken up, and the nine days began anew."""
    once(w, "create", "/", "died", nth)
    w.run("arm")
    w.fault = lambda *_a: None
    w.sleep(days * 86400 + 61)
    state = w.trigger["spec"]["holderIdentity"]
    for gone in (False, True) if nth > 2 else (False,):
        if gone:
            del w.objects["Lease", CTL, TRIGGER]
        before = len(writes(w))
        p = refused(w, "arm", THERE.format("absent:" if gone else state))
        assert len(writes(w)) == before and said(p).endswith("`arm` takes nothing over: `status` names the next command, or "
                                                             "`back`, then `arm`"), said(p)
        refused(w, "grant", "the watchdog is not armed (")
    assert w.next()[0] == "back" and w.run("back").code == 0 and w.shadow() == []
    typed = w.t
    p = w.run("arm")
    args = w.obj("Deployment", DOG, CTL)["spec"]["template"]["spec"]["containers"][0]["args"]
    at = float(args[args.index("--deadline-epoch") + 1])
    assert p.code == 0 and f"ARMED until {C.utc_now(lambda: at)}" in said(p) and at < T0 + typed + 9 * 86400
    w.there("watch", "grant")


@pytest.mark.parametrize("ahead, later", [(180, 110), (300, 300), (5 * 86400, 5 * 86400), (-5 * 86400, 10)])
def test_a_wrong_clock_of_the_api_server_is_found_by_the_arm_that_met_it_or_by_nobody(w, ahead, later):
    """`arm` is killed right after its first write. By the time at which it is typed again the wrong stamp looks right: the
    deadline came out up to four days later than nine days after that write."""
    w.ahead = ahead
    once(w, "create", "/", "applied, died")
    w.run("arm")
    w.fault, w.ahead = lambda *_a: None, 0
    w.sleep(later)
    refused(w, "arm", THERE.format("unarmed:act1") + "the trigger Lease")
    assert w.next()[0] == "back" and w.run("back").code == 0 and w.shadow() == [] and w.run("arm").code == 0
    w.there("watch", "grant")


@pytest.mark.parametrize("wakes", [60, 5 * 86400])
def test_an_arm_that_slept_compares_the_clock_of_its_first_write(w, wakes):
    """Its process is stopped right after the first write, and goes on when the wrong stamp looks right."""
    w.ahead = 5 * 86400

    def asleep(p, verb, path):
        if verb == "get" and path.endswith(f"/{CTL}/leases") and w.trigger and w.ahead:
            w.ahead = 0
            w.wait(p, wakes)
    w.fault = asleep
    p = w.run("arm")
    assert p.code == 2 and OTHER_CLOCK in said(p) and w.trigger is None and w.shadow() == [], said(p)


def test_the_host_ends_the_period_when_the_watchdog_lets_its_deadline_pass(w, monkeypatch):
    """Its program hangs and goes on renewing its Lease: nobody else looked at the deadline, and `watch` was content for a
    month. (A period that begins on its last day is refused; here it does, because the week before takes too long.)"""
    monkeypatch.setattr(A.Active, "too_near", lambda *_a: [])
    once(w, "create", "/serviceaccounts", lambda p: w.wait(p, 8 * 86400))      # its Lease is of the first day, the rest of the ninth
    unit = w.there("arm", "watch")
    w.pods[DOG].deadline += 30 * 86400
    w.pods[DOG].mono_deadline += 30 * 86400
    end, fail = A.seconds("2027-01-09T02:00:00Z") - AW.T0, w.fail
    w.fail = lambda text: None if "nine days or more" in text else fail(text)         # that it is given at all: see above
    assert w.run("grant").code == 0 and w.binding
    w.sleep(end + 170 - w.t)
    assert w.binding and w.armed
    w.sleep(60)
    assert w.binding is None and w.next()[0] in ("stop", "back")
    assert "the deadline has passed, and the watchdog has not ended the period" in said(unit)


OTHER_CLOCK = "the API server's clock is not this host's: it says "


@pytest.mark.parametrize("ahead, code", [(-25, 0), (25, 0), (-35, 2), (75, 2), (-3600, 2), (3600, 2), (86400, 2), (30 * 86400, 2),
                                         (-86400, 2), (-400 * 86400, 2)])
def test_the_clock_of_the_api_server_makes_no_longer_and_no_shorter_period(w, ahead, code):
    """The nine days are counted from the time that it has written. The watchdog's own clock is compared with this host's. With a
    clock a day behind `arm` succeeded, `status` said TOO LATE and named `back`, and so on in a circle."""
    w.ahead = ahead
    p = w.run("arm")
    assert p.code == code and (OTHER_CLOCK in said(p)) == bool(code), said(p)
    if code:                                                   # its Lease is gone again
        assert w.next()[0] is None and w.shadow() == []
        w.ahead = 0
        w.sleep(86400)
        assert w.run("arm").code == 0 and A.Active.deadline({"trigger": w.trigger}) < T0 + w.t + 9 * 86400


def test_the_clocks_are_what_arm_speaks_about_when_the_lease_cannot_be_deleted_either(w):
    w.ahead = 86400
    always(w, "delete", TRIGGER, 500)
    p = w.run("arm")
    assert p.code == 2 and OTHER_CLOCK in p.said[-1], said(p)
    assert w.next()[0] == "back" and f"delete Lease/{TRIGGER}: refused 500" in said(p)
    w.fault = lambda *_a: None
    assert w.run("back").code == 0 and w.shadow() == []


def test_arm_deletes_no_lease_that_another_arm_has_made(w):
    """It is typed on two hosts at once, and the clocks differ. The other one's period is not this one's to end."""
    theirs = dict(T.leases("c28-demo-1", CTL, "act1")[1])
    theirs["metadata"] = dict(theirs["metadata"], creationTimestamp=C.utc_now(lambda: T0 + 2 * 86400))
    once(w, "create", f"/{CTL}/leases", lambda _p: w.put(theirs) and None)
    p = w.run("arm")
    assert p.code == 2 and "already exists" in p.said[-1], said(p)
    assert w.trigger["metadata"]["uid"] == theirs["metadata"]["uid"] and writes(w) == [("create", "leases")]


def dead_node(w):
    """The last watchdog's pod is on it: its Deployment is gone, and the pod's object stays."""
    w.there("arm")
    stays = AW.clone(w.obj("Pod", f"{DOG}-0", CTL))
    assert w.run("back").code == 0 and w.shadow() == []
    w.put(stays)


def test_arm_names_the_pod_of_the_last_watchdog_that_does_not_go(w):
    """It counts as a second one. `arm` made everything, said "not exactly one watchdog pod", and `status` named `back`, and so
    on in a circle."""
    dead_node(w)
    p = refused(w, "arm", f"the last watchdog's pod is still there ({DOG}-0 on worker-other): `back` first")
    assert "proof: " not in said(p) and w.next()[0] is None
    always(w, "get", f"/{CTL}/pods", 500)                      # whether one is there cannot be read
    refused(w, "arm", "refused 500")


def test_arm_waits_for_the_pod_of_the_last_watchdog_to_end(w):
    dead_node(w)
    w.at(15, lambda: w.objects.pop(("Pod", CTL, f"{DOG}-0")))
    assert w.run("arm").code == 0


def test_a_grant_that_slept_writes_beside_a_watchdog_that_revokes_already(w):
    """Somebody moves the deadline meanwhile, and the new pod finds the Lease armed by another process: that is revocation,
    whatever its deadline is. It deletes the binding in its next pass."""
    w.there("arm", "watch")

    def meanwhile(p):
        later_deadline(w, 30)
        w.kill_pod(DOG, 3)
        w.wait(p, 400)
    once(w, "create", BINDING, meanwhile, command="grant")
    assert w.run("grant").code == 2 and w.pods[DOG].mode == W.REVOCATION
    w.sleep(6)
    assert not w.binding


@pytest.mark.parametrize("late, code", [(2, 0), (20, 0), (300, 2)])
def test_arm_waits_for_the_word_of_the_kubelet(w, late, code):
    """The watchdog's process arms itself, and some seconds later its pod is said to be ready."""
    w.ready_after = late
    p = w.run("arm")
    assert p.code == code and ("not exactly one watchdog pod, one container, ready" in said(p)) == bool(code), said(p)


def test_a_trigger_lease_that_somebody_made_anew_moves_no_deadline(w):
    """Its creation time is another one. The Deployment names the first Lease by its UID, and its watchdog takes no other."""
    interrupted_arm(w)
    old = w.objects.pop(("Lease", CTL, TRIGGER))
    w.sleep(3 * 86400)
    w.put(dict(old, metadata={**{k: v for k, v in old["metadata"].items() if k != "uid"},
                              "creationTimestamp": C.utc_now(lambda: T0 + w.t)}))
    w.no_pods = False
    w.sleep(61)
    refused(w, "arm", "a watchdog is there already (")
    assert not w.armed and w.run("grant").code == 1 and not w.binding
    assert w.run("back").code == 0 and w.shadow() == []


@pytest.mark.parametrize("command, at, code", [
    ("grant", ("kubectl", "get roles"), 1), ("grant", ("create", f"/{NS}/roles"), 2),
    ("activate", ("kubectl", "get roles"), 2)])
def test_nothing_begins_when_midnight_passes_while_a_command_is_at_work(w, monkeypatch, command, at, code):
    """The question was asked once, before the proof. Then the period was one of six days, and `status` said so of what `arm`
    and `grant` had just called good."""
    monkeypatch.setattr(A, "not_quiet", lambda *_a: [])
    w.there("arm", "watch", *["grant"] * (command == "activate"))
    w.sleep(86400 - (T0 + w.t) % 86400 - 20)                   # it is typed twenty seconds before the end of the day
    once(w, *at, lambda p: w.wait(p, 30), command=command)
    p = w.run(command)
    assert p.code == code and TOO_LATE in said(p) and w.pa["spec"]["mode"] == "Recommend", said(p)
    assert w.binding is None and w.obj("Role", T.PERMISSION) is None and w.next()[0] == "back"


def test_activate_writes_in_the_quiet_hour_or_not_at_all(w):
    w.there("arm", "watch", "grant")
    w.sleep(5 * 3600 + 50 - (T0 + w.t) % 86400)                # ten seconds later the next hour is no quiet one any more
    once(w, "kubectl", "get roles", lambda p: w.wait(p, 15), command="activate")
    p = w.run("activate")
    assert p.code == 2 and "the next quiet hour begins at 2027-01-01T12:00:00Z" in said(p) and w.binding is None, said(p)
    assert w.pa["metadata"]["generation"] == 1


def test_a_status_that_cannot_read_the_autoscaler_does_not_advise_to_end_a_running_period(w):
    w.there()
    w.sleep(86400)
    always(w, "get", f"/predictiveautoscalers/{N}", 500)
    command, p = w.next()
    assert command == "status" and "NOT READ" in said(p) and "TOO LATE" not in said(p), said(p)


def test_arm_refuses_while_anything_may_write_replicas(w):
    helper_binding(w)
    refused(w, "arm", "RoleBinding/demo/helper -> ClusterRole/helper")


def test_arm_refuses_while_the_last_period_is_open(w):
    w.there()
    w.run("stop")
    dep_changed(w, N, replicas=12)
    pa_changed(w, N, mode="Recommend")
    w.sleep(20)
    refused(w, "arm", THERE.format("triggered:stop") + "the trigger Lease")


def test_arm_refuses_beside_the_watchdog_of_another_activation(w):
    """It could only be granted to be deleted again: that watchdog is triggered, or will be."""
    w.put(dict(T.leases("c28-demo-1", CTL, "act0")[1]))
    w.put({"kind": "Lease", "metadata": {"name": "operator-leader", "namespace": CTL}})
    refused(w, "arm", "Lease/c28-transition-trigger-act0 is another activation's")
    command, p = w.next()
    assert command is None and "AS WELL     Lease/c28-transition-trigger-act0 is another activation's" in said(p), said(p)
    del w.objects["Lease", CTL, "c28-transition-trigger-act0"]
    assert w.run("arm").code == 0
    w.start("watch", unit=True)
    w.sleep(5)
    w.put(dict(T.leases("c28-demo-1", CTL, "act0")[1]))
    refused(w, "grant", "Lease/c28-transition-trigger-act0 is another activation's")
    always(w, "get", f"/{CTL}/leases", 500)
    refused(w, "grant", "refused 500")


@pytest.mark.parametrize("upto, code", [(("arm",), 1), (("arm", "watch", "grant", "activate"), 2)])
def test_back_with_the_record_of_another_activation_says_whose_watchdog_it_left(w, upto, code):
    """It said "no permission and no watchdog", and ended with 0; release.py then sent the person in a circle."""
    w.there(*upto)
    ours, w.doc = w.doc, dict(w.doc, activation="act2")
    assert "AS WELL     Lease/" + TRIGGER in said(w.next()[1])
    p = w.run("back")
    assert p.code == code and f"Lease/{TRIGGER} is another activation's" in p.said[-1] and w.binding is None, said(p)
    assert w.trigger is not None and "and no watchdog of act2 in prodcluster" in said(p)
    w.doc = ours
    assert w.next()[0] and w.run("back").code == 0 and w.shadow() == []


@pytest.mark.parametrize("nth", [1, 2])
def test_two_hosts_that_arm_with_two_activations_do_not_both_succeed(w, nth):
    """Neither saw the other's Lease before its proof, and both said ARMED. nth: whose Lease was made first."""
    theirs = dict(T.leases("c28-demo-1", CTL, "act2")[1])
    once(w, "create", f"/{CTL}/leases", lambda _p: w.put(AW.clone(theirs)) and None, nth)
    p = w.run("arm")
    if nth == 1:
        assert p.code == 2 and "Lease/c28-transition-trigger-act2 is another activation's" in p.said[-1], said(p)
        assert writes(w) == [("create", "leases"), ("delete", TRIGGER)] and w.trigger is None      # its own, and nothing else
    else:                                                      # that host sees ours, which was there before
        assert p.code == 0 and w.armed


def test_arm_creates_the_trigger_lease_first_and_leaves_a_copy_of_the_record(w):
    once(w, "kubectl", "auth", lambda _p: os.truncate(w.path, 0))                      # somebody edits R meanwhile
    p = w.run("arm")
    assert p.code == 0 and writes(w)[:2] == [("create", "leases")] * 2 and len(writes(w)) == 9
    assert w.armed and "waiting for the watchdog's pod, 10 minutes at most" in said(p) and "Start `watch` now" in said(p)
    with open(w.path + ".armed", "rb") as fh:                                          # what was judged, and not what is there
        assert fh.read() == w.doc["data"] != b""
    dep = w.obj("Deployment", f"{T.PREFIX}-watchdog-act1", CTL)
    args = dep["spec"]["template"]["spec"]["containers"][0]["args"]
    assert args[args.index("--trigger-lease-uid") + 1] == w.trigger["metadata"]["uid"]
    assert args[args.index("--binding") + 1] == T.PERMISSION and args[args.index("--stale-intervals") + 1] == "3"


@pytest.mark.parametrize("kind", ["died", "applied, died", "applied, lost", "lost", "late", 403, 409, 500])
@pytest.mark.parametrize("nth", range(1, 10))
def test_whatever_happens_to_a_write_of_arm_it_finishes_or_back_and_another_one_do(w, nth, kind):
    """An answer that was lost is settled by reading, and then the same `arm` goes on. Everything else ends it."""
    once(w, "create", "/", kind, nth)
    p = w.run("arm")
    w.fault = lambda *_a: None
    w.sleep(61)
    if p.code == 0:
        assert kind == "applied, lost" and w.armed, said(p)
    elif nth == 9 and kind in ("applied, died", "late"):       # it had made them all, and the watchdog armed itself
        refused(w, "arm", "a watchdog is there already (armed:")
        assert w.next()[0] == "watch"
    else:
        made = [k for k in w.objects if k[2].startswith(T.PREFIX) and k[0] != "Pod"]
        assert kind != "applied, lost" and w.next()[0] == ("back" if made else None) and w.binding is None, said(p)
        if made:
            refused(w, "arm", "a watchdog is there already (")
            assert w.run("back").code == 0
        assert w.shadow() == [] and w.run("arm").code == 0
    w.there("watch", "grant")


def test_arm_does_not_say_armed_of_a_watchdog_that_was_triggered_in_that_moment(w):
    seen = []

    def fault(p, verb, path):
        if verb == "get" and TRIGGER in path and w.armed:
            seen.append(1)
            if len(seen) == 2:
                w.trigger["spec"]["holderIdentity"] = "triggered:somebody"
        return None
    w.fault = fault
    p = w.run("arm")
    assert p.code == 2 and "no longer armed" in said(p) and "ARMED" not in said(p)


def test_arm_does_not_take_an_object_that_is_not_the_reviewed_one(w):
    w.run("arm")
    dep = w.obj("Deployment", f"{T.PREFIX}-watchdog-act1", CTL)
    dep["spec"]["template"]["spec"]["containers"][0]["image"] = "x@sha256:" + "b" * 64
    p = w.run("arm")
    assert p.code == 1 and "is not the reviewed one: it differs at" in said(p) and "image" in said(p)


def test_arm_gives_up_on_a_watchdog_that_does_not_start(w):
    w.no_pods = True
    p = w.run("arm")
    assert p.code == 2 and "did not arm within 10 minutes: `back`, then `arm` again" in said(p) and w.t > 600
    assert p.said[-1].endswith("\n`status` names the next command")                   # and nothing that speaks against it
    assert w.next()[0] == "back" and w.run("back").code == 0 and w.shadow() == []


def pod(w, **status):
    p = w.obj("Pod", f"{T.PREFIX}-watchdog-act1-0", CTL)
    p["spec"].update(status.pop("spec", {}))
    p["status"]["containerStatuses"][0].update(status)


@pytest.mark.parametrize("change, phrase", [
    (lambda w: pod(w, ready=False), "not exactly one watchdog pod"),
    (lambda w: pod(w, restartCount=1), "not exactly one watchdog pod"),
    (lambda w: pod(w, spec={"nodeName": "worker-s"}), "off the reserved nodes"),
    (lambda w: w.put(dict(AW.clone(w.obj("Pod", f"{T.PREFIX}-watchdog-act1-0", CTL)), metadata=dict(
        w.obj("Pod", f"{T.PREFIX}-watchdog-act1-0", CTL)["metadata"], name="two"))), "not exactly one watchdog pod"),
    (lambda w: w.obj("Role", f"{T.PREFIX}-watchdog-act1")["rules"].append(
        {"apiGroups": [AW.RBAC], "resources": ["rolebindings"], "verbs": ["create"]}),
     "may the watchdog create the binding: yes"),
    (lambda w: w.objects.pop(("Role", NS, f"{T.PREFIX}-watchdog-act1")), "may the watchdog get the binding: no, not yes"),
    (lambda w: w.objects.pop(("RoleBinding", NS, f"{T.PREFIX}-watchdog-act1")),
     "may the watchdog delete the binding: no, not yes")])
def test_arm_says_armed_only_of_the_reviewed_watchdog(w, change, phrase):
    once(w, "get", f"/{CTL}/pods", lambda _p: change(w), 3)       # none of the last period; it is ready; and the last look
    p = w.run("arm")
    assert p.code == 2 and phrase in said(p) and "ARMED" not in said(p), said(p)


# --- grant -----------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("name", [*WRONG, *NOT_AT_REST])
def test_grant_refuses(w, name):
    change, phrase = {**WRONG, **NOT_AT_REST}[name]
    w.run("arm")
    w.restarts = False
    unit = w.there("watch")
    change(w)
    w.kill(unit)                                               # it would end the period itself, and that is not the question
    w.sleep(1)
    p = w.run("grant")
    assert p.code == 1 and phrase in said(p) and w.binding is None, said(p)


@pytest.mark.parametrize("upto, phrase", [((), "the watchdog is not armed (absent"),
                                          (("arm",), "nobody renews the heartbeat")])
def test_grant_refuses_without_its_guard(w, upto, phrase):
    w.there(*upto) if upto else None
    refused(w, "grant", phrase)


def test_grant_refuses_a_heartbeat_older_than_one_interval(w):
    w.restarts = False
    unit = w.there("arm", "watch")
    w.kill(unit)
    w.sleep(62)
    refused(w, "grant", "nobody renews the heartbeat")


def test_a_slow_look_does_not_make_the_heartbeat_old(w):
    """On a busy host one look can take a minute. What counts is how old the heartbeat was when it was read."""
    w.there("arm", "watch")
    w.fault = lambda p, _v, _path: w.wait(p, 3.5) if p.command != "watch" else None
    assert [w.run(c).code for c in ("grant", "grant", "activate")] == [0, 0, 0]


def test_grant_refuses_when_the_watchdog_was_triggered_or_shows_no_life(w):
    w.there("arm", "watch")
    w.pods.clear()                                             # its process hangs: the pod is ready, the Lease says armed
    refused(w, "grant", "no sign of life")
    w.run("stop")
    refused(w, "grant", "the watchdog is not armed (triggered stop)")


def test_a_watchdog_that_cannot_take_the_permission_away_gets_none_to_guard(w):
    """The reviewer's case: the binding of its right is gone, `grant` succeeds all the same, and then this host is lost. The
    trigger said stale-heartbeat, and the operator could still write."""
    unit = w.there("arm", "watch")
    w.robbed = True
    del w.objects["RoleBinding", NS, DOG]
    w.run("grant")
    w.restarts = False
    w.kill(unit)
    w.sleep(600)
    assert w.trigger["spec"]["holderIdentity"] == "triggered:stale-heartbeat"
    assert not w.allowed(CTL, OP, "update", "apps", "deployments/scale", N, NS)


@pytest.mark.parametrize("name", NOT_GUARDED)
@pytest.mark.parametrize("command", ["grant", "activate"])
def test_nothing_is_given_beside_a_guard_that_is_not_whole(w, command, name):
    change, phrase = NOT_GUARDED[name]
    w.there("arm", "watch", *["grant"] * (command == "activate"))
    change(w)
    assert "proof: " not in said(refused(w, command, phrase))  # at once, and not after a minute
    assert w.permitted == (command == "activate") and w.pa["spec"]["mode"] == "Recommend"


@pytest.mark.parametrize("name", NOT_GUARDED)
def test_grant_looks_at_the_guard_again_when_its_proof_is_made(w, name):
    """The proof takes most of a minute on prod: a look from before it says nothing about the moment of the write."""
    change, phrase = NOT_GUARDED[name]
    w.there("arm", "watch")
    once(w, "kubectl", "get roles", lambda _p: change(w) and None, command="grant")
    refused(w, "grant", phrase)
    assert w.obj("Role", T.PERMISSION) is None and w.binding is None


@pytest.mark.parametrize("name", NOT_GUARDED)
def test_grant_looks_at_the_guard_again_when_the_role_is_made(w, name):
    change, phrase = NOT_GUARDED[name]
    w.there("arm", "watch")
    once(w, "create", f"/{NS}/roles", lambda _p: change(w) and None, command="grant")
    p = w.run("grant")
    assert p.code == 2 and phrase in said(p) and "it is taken back" in said(p) and REVOKED in said(p), said(p)
    assert ("create", "rolebindings") not in writes(w)[9:] and w.obj("Role", T.PERMISSION) is None


@pytest.mark.parametrize("role", ["of an interrupted grant", "that came while grant proved"])
def test_a_role_that_is_there_is_taken_back_when_the_grant_cannot_go_on(w, role):
    """`grant` did not make it, and yet "nothing was changed" would be the wrong end: whoever is bound to it has the right."""
    w.there("arm", "watch")
    if role == "of an interrupted grant":
        w.put(AW.clone(w.permission[0]))
        once(w, "get", f"/{NS}/roles/{T.PERMISSION}", 500, nth=2, command="grant")
    else:
        once(w, "get", f"/{NS}/roles/{T.PERMISSION}", lambda _p: [
            w.put(AW.clone(w.permission[0])), named_as_well(w)] and None, nth=2, command="grant")
    p = w.run("grant")
    assert p.code == 2 and "it is taken back" in said(p) and w.obj("Role", T.PERMISSION) is None, said(p)


POLICY = "ValidatingAdmissionPolicy 'keep-rolebindings'"
HELD = f"the watchdog could not delete the permission: refused ({POLICY})"


def test_a_grant_that_the_watchdog_could_not_take_away_is_taken_back(w):
    """A policy of the cluster lets no ServiceAccount delete a RoleBinding; or a webhook that every deletion has to pass is
    down. The authorizer says yes all the same. `arm`, `watch` and `grant` succeeded, the host died, the watchdog triggered,
    and the operator could write for ever."""
    w.there("arm", "watch")
    w.policy = POLICY
    p = w.run("grant")
    assert p.code == 2 and HELD in said(p) and "it is taken back" in said(p) and "GRANTED" not in said(p), said(p)
    assert w.binding is None and w.obj("Role", T.PERMISSION) is None


@pytest.mark.parametrize("when, code", [("before", 1), ("while it proves", 2)])
def test_activate_asks_whether_the_watchdogs_deletion_goes_through(w, when, code):
    w.there("arm", "watch", "grant")
    if when == "before":
        w.policy = POLICY
        assert "proof: " not in said(refused(w, "activate", HELD))
        return
    once(w, "kubectl", "get roles", lambda _p: setattr(w, "policy", POLICY), command="activate")
    p = w.run("activate")
    assert p.code == code and HELD in said(p) and "not Active, it is taken back" in said(p) and w.binding is None, said(p)
    assert w.pa["metadata"]["generation"] == 1


def test_watch_finds_a_policy_against_the_watchdogs_deletion_in_its_next_look(w):
    unit = w.there()
    w.sleep(600)
    w.policy = POLICY
    w.sleep(40)
    assert HELD in said(unit) and w.binding is None
    w.sleep(150)
    assert unit.code == 3 and at_rest(w)


def test_a_grant_that_was_killed_is_proven_by_watch_at_once(w):
    """Between the binding and the questions about it. It used to take up to an hour."""
    unit = w.there("arm", "watch")
    w.sleep(600)
    once(w, "create", f"/{NS}/rolebindings", "applied, died", command="grant")
    assert w.run("grant").code == "died" and w.binding
    w.fault = lambda *_a: None
    w.sleep(45)
    assert "proof: exact" in said(unit) and not unit.gone and w.next()[0] == "activate"


@pytest.mark.parametrize("command, nth", [("grant", 1), ("activate", 2)])
def test_one_lost_answer_about_the_deletion_does_not_end_the_period(w, command, nth):
    w.there("arm", "watch", *["grant"] * (command == "activate"))
    once(w, "refusal", T.PERMISSION, "lost", nth, command)     # nth: after the one with which `activate` begins
    assert w.run(command).code == 0 and w.armed and w.binding


def test_a_question_about_the_deletion_that_nobody_answers_is_no_yes(w):
    w.there("arm", "watch", "grant")
    left = []
    w.fault = lambda _p, verb, _path: left.append(1) or (500 if len(left) > 1 else None) if verb == "refusal" else None
    p = w.run("activate")
    assert p.code == 2 and len(left) > 3 and "not Active, it is taken back: \n  refused 500" in said(p), said(p)
    w.fault = lambda *_a: None
    w.run("back")
    unit = w.there()                                           # and `watch`: a webhook that must be asked is down
    for seconds, over in ((120, False), (300, False), (400, True)):
        always(w, "refusal", T.PERMISSION, 500) if seconds != 300 else setattr(w, "fault", lambda *_a: None)
        w.sleep(seconds)
        assert (w.binding is None) == over and "not a clean look: refused 500" in said(unit)
    assert unit.code == 3 and at_rest(w)


@pytest.mark.parametrize("kind, ns, name", [
    ("RoleBinding", NS, T.PERMISSION), ("Role", NS, T.PERMISSION), ("Deployment", CTL, DOG), ("RoleBinding", NS, DOG),
    ("Lease", CTL, TRIGGER)])
def test_watch_ends_the_period_in_its_next_look_when_somebody_holds_an_object(w, kind, ns, name):
    unit = w.there()
    w.obj(kind, name, ns)["metadata"]["finalizers"] = ["example.com/keep"]
    w.sleep(45)
    assert "THE PERIOD ENDS" in said(unit) and f"it differs at /metadata/finalizers {MORE}" in said(unit), said(unit)
    assert not w.permitted and at_rest(w)


def test_stop_names_a_finalizer_that_keeps_the_permission_and_takes_its_role_away(w):
    alone(w, w.there())
    w.binding["metadata"]["finalizers"] = ["example.com/keep"]
    p = w.run("stop")
    by_hand = ["patch", "rolebinding", T.PERMISSION, "--type=merge", "-p", '{"metadata":{"finalizers":null}}']
    assert shlex.split(p.said[-1].split("or by hand: ")[1].split("\n")[0]) == [      # a deletion once more would do nothing
        "kubectl", "--kubeconfig", "/nowhere/eval.kubeconfig", "--context", "prodcluster", "-n", NS, *by_hand]
    assert p.code == 2 and "UNRESOLVED after 15 minutes: the permission may be there" in p.said[-1] and REVOKED not in said(p)
    assert "the RoleBinding was there and is deleted, but stays for as long as it has the finalizers ['example.com/keep']" in \
        p.said[-1], said(p)
    assert w.binding and not w.permitted and at_rest(w)        # without its Role it permits nothing
    del w.objects["RoleBinding", NS, T.PERMISSION]             # somebody has taken the finalizer away
    assert w.run("stop").code == 0


READS = [("get", f"/{NS}/roles/{DOG}"), ("get", f"/{CTL}/pods"), ("kubectl", "auth can-i delete rolebindings")]


@pytest.mark.parametrize("verb, part", READS)
def test_one_lost_answer_in_a_last_look_does_not_end_the_period(w, verb, part):
    """It asks again: after the Role is made, everything but a clean look ends in `stop`."""
    w.there("arm", "watch")
    for command, nth in (("grant", 2), ("grant", 3), ("activate", 2)):
        once(w, verb, part, "lost", nth, command)              # the first one is that of the look at the beginning
        if (command, nth) == ("grant", 3):
            w.run("stop")
            w.run("back")
            w.there("arm", "watch")
        assert w.run(command).code == 0
    assert w.armed and w.pa["spec"]["mode"] == "Active"


@pytest.mark.parametrize("verb, part", READS)
@pytest.mark.parametrize("made, code", [("nothing", 1), ("the Role", 2)])
def test_a_last_look_that_is_never_clean_gives_nothing(w, verb, part, made, code):
    w.there("arm", "watch")
    unread = lambda p, v, path: "lost" if (p.command, v) == ("grant", verb) and part in path else None
    once(w, *(("kubectl", "get roles") if made == "nothing" else ("create", f"/{NS}/roles")),
         lambda _p: setattr(w, "fault", unread), command="grant")
    p = w.run("grant")
    assert p.code == code and ("REFUSED, nothing was changed" in said(p)) == (code == 1), said(p)
    assert w.binding is None and ("create", "rolebindings") not in writes(w)[9:]
    assert w.armed == (code == 1)


def test_grant_refuses_to_make_a_role_that_somebody_elses_binding_names(w):
    """The reviewer's case: `grant` is interrupted between its two writes, and the account of somebody else may scale: no
    proof speaks about it, and no watchdog takes it away."""
    w.there("arm", "watch")
    named_as_well(w)
    once(w, "create", BINDING, "died")
    p = w.run("grant")
    assert not somebody_may(w) and w.obj("Role", T.PERMISSION) is None and p.code == 1 and AS_WELL in said(p), said(p)


def test_grant_looks_for_such_a_binding_again_when_its_proof_is_made(w):
    w.there("arm", "watch")
    once(w, "kubectl", "get roles", lambda _p: named_as_well(w), command="grant")
    refused(w, "grant", AS_WELL)
    assert not somebody_may(w)


def test_grant_looks_for_such_a_binding_again_when_the_role_is_made(w):
    w.there("arm", "watch")
    once(w, "create", f"/{NS}/roles", lambda _p: named_as_well(w), command="grant")
    p = w.run("grant")
    assert p.code == 2 and AS_WELL in said(p) and "it is taken back" in said(p) and not somebody_may(w), said(p)
    assert ("create", "rolebindings") not in writes(w)[9:]


def test_grant_refuses_such_a_binding_beside_the_role_of_an_interrupted_grant(w):
    """And `watch` takes the Role away in its next look: until then the other account may write."""
    w.there("arm", "watch")
    once(w, "create", BINDING, "died")
    assert w.run("grant").code == "died" and w.obj("Role", T.PERMISSION) is not None
    w.fault = lambda *_a: None
    named_as_well(w)
    assert somebody_may(w)
    refused(w, "grant", AS_WELL)
    w.sleep(45)
    assert not somebody_may(w)


def test_such_a_binding_is_refused_from_the_beginning_and_holds_up_no_way_back(w):
    named_as_well(w)
    refused(w, "arm", AS_WELL)
    del w.objects["RoleBinding", NS, "somebody"]
    w.there()
    named_as_well(w)
    assert w.run("stop").code == 0 and not somebody_may(w) and w.run("back").code == 0 and w.shadow() == []
    command, p = w.next()
    assert command is None and f"WRONG       {AS_WELL}" in said(p)                     # it is still there


def test_a_binding_of_another_role_is_nobodys_business(w):
    for name, kind, role in (("a", "ClusterRole", T.PERMISSION), ("b", "Role", "another")):
        w.put({"kind": "RoleBinding", "metadata": {"name": name, "namespace": NS},
               "roleRef": {"apiGroup": AW.RBAC, "kind": kind, "name": role}, "subjects": []})
    named_as_well(w)
    w.put(dict(w.objects.pop(("RoleBinding", NS, "somebody")), metadata={"name": "somebody", "namespace": "other"}))
    unit = w.there()
    w.sleep(100)
    assert not unit.gone


def test_bindings_that_cannot_be_listed_are_not_none(w):
    for answer in ("{}", '{"items": null}', '{"kind": "Status", "code": 200}'):
        with pytest.raises(C.ApiError):
            A.Active(w.doc, answers(0, out=answer)[0]).others()
    w.there("arm", "watch")
    w.fault = lambda _p, verb, path: 500 if verb == "get" and path.endswith(BINDING) else None
    refused(w, "grant", "refused 500")


def test_grant_refuses_while_anything_may_write_replicas(w):
    w.there("arm", "watch")
    helper_binding(w)
    refused(w, "grant", "RoleBinding/demo/helper")


def test_the_watchdogs_program_is_the_one_that_was_there_when_the_command_began(w, tmp_path, monkeypatch):
    """Somebody checks out another commit during the week: a `watch` that runs does not mind, and nothing new is given."""
    for path in (A.__file__, A.W.__file__):
        with open(path) as fh:
            (tmp_path / os.path.basename(path)).write_text(fh.read())
    monkeypatch.setattr(A, "__file__", str(tmp_path / "active.py"))
    unit = w.there("arm", "watch")
    (tmp_path / T.SCRIPT_KEY).write_text("pass\n")
    w.sleep(100)
    assert not unit.gone and w.armed
    refused(w, "grant", f"ConfigMap/{DOG} in {CTL} is not the reviewed one: it differs at")
    os.unlink(tmp_path / T.SCRIPT_KEY)
    w.sleep(100)
    assert not unit.gone and w.run("stop").code == 0           # which does not even open it


def test_a_reviewed_file_that_was_changed_proves_nothing(w):
    with open(w.doc["operator_rules"]["path"], "a") as fh:
        fh.write(" ")
    refused(w, "arm", "rules.json is not the reviewed file")
    os.truncate(w.doc["operator_rules"]["path"], os.path.getsize(w.doc["operator_rules"]["path"]) - 1)
    w.there("arm", "watch", "grant")
    with open(w.doc["schedule"]["path"], "a") as fh:
        fh.write(" ")
    refused(w, "activate", "schedule.json is not the reviewed file")


def test_grant_gives_exactly_one_right(w):
    w.there("arm", "watch")
    before = {(v, g, r, n, ns) for v in ("get", "update", "patch", "delete", "create") for g, r in (
        ("apps", "deployments"), ("apps", "deployments/scale"), ("apps", "statefulsets/scale"), ("", "pods"))
        for n in (N, R, None) for ns in (NS, CTL, None) if w.allowed(CTL, OP, v, g, r, n, ns)}
    w.there("grant")
    after = {(v, g, r, n, ns) for v in ("get", "update", "patch", "delete", "create") for g, r in (
        ("apps", "deployments"), ("apps", "deployments/scale"), ("apps", "statefulsets/scale"), ("", "pods"))
        for n in (N, R, None) for ns in (NS, CTL, None) if w.allowed(CTL, OP, v, g, r, n, ns)}
    assert after - before == {("update", "apps", "deployments/scale", N, NS)}


def test_a_grant_that_is_not_proven_is_taken_back(w):
    w.there("arm", "watch")
    once(w, "create", BINDING, lambda _p: helper_binding(w))
    p = w.run("grant")
    assert p.code == 2 and "it is taken back" in said(p) and "RoleBinding/demo/helper" in said(p)
    assert w.binding is None and w.trigger["spec"]["holderIdentity"] == "triggered:grant-not-proven"


def test_grant_takes_back_when_the_role_is_another_one(w):
    w.there("arm", "watch")
    role = AW.clone(w.permission[0])
    role["rules"][0]["resourceNames"] = [N, R]
    w.put(role)
    refused(w, "grant", "Role/pa-demo-active is not the reviewed one")
    del w.objects["Role", NS, T.PERMISSION]
    once(w, "get", f"/{NS}/roles/{T.PERMISSION}", lambda _p: w.put(role), nth=2, command="grant")
    refused(w, "grant", "Role/pa-demo-active is not the reviewed one")                 # it came while `grant` proved
    del w.objects["Role", NS, T.PERMISSION]
    once(w, "create", BINDING, lambda _p: w.put(role), command="grant")                # ours is another one now
    p = w.run("grant")
    assert p.code == 2 and "Role/demo/pa-demo-active does not hold exactly the one rule" in said(p), said(p)
    assert w.binding is None and w.obj("Role", T.PERMISSION) is None


@pytest.mark.parametrize("what", [f"/{NS}/roles", BINDING])
@pytest.mark.parametrize("kind, code", [("applied, lost", 0), ("lost", 2), ("late", 2), (500, 2), (403, 2), ("died", "died"),
                                        ("applied, died", "died")])
def test_grant_after_a_write_without_a_clean_answer(w, kind, code, what):
    """A lost answer is settled by reading; what is not there then is a failure, and the late object is deleted."""
    w.there("arm", "watch")
    once(w, "create", what, kind)
    p = w.run("grant")
    assert p.code == code and ("it is taken back" in said(p)) == (code == 2), said(p)
    w.fault = lambda *_a: None
    w.sleep(100)
    if code == "died":
        assert w.run("grant").code == 0
    assert (w.binding is not None) == (w.obj("Role", T.PERMISSION) is not None) == (code != 2)


# --- activate --------------------------------------------------------------------------------------------------------

NOT_ACTIVATED = {
    **WRONG, **NOT_AT_REST,
    "no forecast": (lambda w: (setattr(w, "confirming", False), w.pa["status"].update(prediction=None)),
                    "last decision with a forecast"),
    "a busy hour": (lambda w: setattr(w, "t", w.t + 4.2 * 3600), "the next quiet hour begins at 2027-01-01T12:00:00Z"),
}


@pytest.mark.parametrize("name", NOT_ACTIVATED)
def test_activate_refuses(w, name):
    change, phrase = NOT_ACTIVATED[name]
    w.restarts = False
    unit = w.there("arm", "watch", "grant")
    w.pods.clear() if name == "a busy hour" else None
    change(w)
    if name == "a busy hour":                                  # four hours in which everything went well
        for lease in (w.trigger, w.obj("Lease", f"{T.PREFIX}-heartbeat-act1", CTL)):
            lease["spec"]["renewTime"] = A.W.micro_time(T0 + w.t)
    w.kill(unit)
    p = w.run("activate")
    assert p.code == 1 and phrase in said(p) and w.pa["spec"]["mode"] == "Recommend", said(p)


def test_activate_refuses_without_the_permission_or_its_guard(w):
    w.restarts = False
    unit = w.there("arm", "watch")
    refused(w, "activate", "nothing was granted: `grant` first")
    w.there("grant")
    w.kill(unit)
    w.sleep(62)
    refused(w, "activate", "nobody renews the heartbeat")
    w.sleep(150)                                               # and now the watchdog has ended it
    refused(w, "activate", "the watchdog is not armed (triggered stale-heartbeat)")


def test_activate_refuses_when_the_deadline_covers_seven_whole_days_no_more(w):
    w.there("arm", "watch", "grant")
    w.sleep(23 * 3600)
    refused(w, "activate", "no longer covers seven whole UTC days")
    refused(w, "grant", TOO_LATE)                              # it is given already, and `grant` does not say GRANTED again


def test_activate_is_one_patch_of_one_field(w):
    w.there("arm", "watch", "grant")
    spec, before = AW.clone(w.pa["spec"]), len(w.requests)
    p = w.run("activate")
    assert p.code == 0 and f"ACTIVE: the operator scales {NS}/{N}" in said(p)
    assert {r[2] for r in w.requests[before:] if r[1] == "activate"} == {"json_patch"}
    assert w.pa["spec"] == dict(spec, mode="Active") and w.pa["metadata"]["generation"] == 2                  # once
    w.sleep(60)
    assert w.target["spec"]["replicas"] == 4 and w.obj("Deployment", R)["spec"]["replicas"] == 12


def requests_of_activate(home, k=None, change=None):
    """A fresh cluster in which `activate` is typed, and what happens right before its kth request: (world, process, requests)."""
    os.makedirs(home)
    world, seen = AW.World(*AW.record(home)), []
    world.quick, world.late = True, 0
    world.there("arm", "watch", "grant")

    def fault(p, verb, path):
        if p.command == "activate" and verb != "?":
            seen.append((verb, path))
            if len(seen) == k:
                seen.append(("?", ""))
                change(world)
        return None
    world.fault = fault
    p = world.run("activate")
    world.close()
    return world, p, seen


def permission_gone(w):
    for kind in ("RoleBinding", "Role"):
        w.objects.pop((kind, NS, T.PERMISSION), None)


@pytest.mark.parametrize("change", [lambda w: pa_changed(w, N, maxReplicas=100), permission_gone])
def test_activate_patches_only_what_it_has_judged(tmp_path, change):
    """Somebody changes the autoscaler's settings, or takes the permission away, right before any request of `activate`. Its last
    look had read both, and seconds later the patch went to whatever was there by then: 100 replicas for a quarter of a
    minute. (active_world.py finds a patch of settings that nobody reviewed.)"""
    _, p, seen = requests_of_activate(str(tmp_path / "0"))
    patch = [verb for verb, _ in seen].index("json_patch") + 1
    assert p.code == 0
    for k in range(patch - 32, patch + 2):
        w, p, seen = requests_of_activate(str(tmp_path / str(k)), k, change)
        w.check()
        verbs = [verb for verb, _ in seen]
        changed, patched = verbs.index("?"), verbs.index("json_patch") if "json_patch" in verbs else None
        if patched is None or patched > changed + 3:
            assert patched is None and p.code in (1, 2) and w.pa["spec"]["mode"] == "Recommend", (k, seen[changed:], said(p))


def test_activate_that_is_not_confirmed_is_taken_back(w):
    w.there("arm", "watch", "grant")
    w.confirming = False
    p = w.run("activate")
    assert p.code == 2 and "the operator does not confirm Active" in said(p) and "asked for 5 decision interv" in said(p)
    assert "waiting for the operator to say that it scales, 5 minutes at most" in said(p)
    assert REVOKED in said(p)
    assert w.pa["spec"]["mode"] == "Recommend" and w.binding is None


@pytest.mark.parametrize("verb, part, what, phrase", [
    ("json_patch", "predictiveautoscalers", lambda _w: 500, "does not show mode Active"),
    ("kubectl", "auth can-i", lambda w: helper_binding(w), "the permission proof says refused"),
    ("kubectl", "auth can-i", lambda w: w.trigger["spec"].update(holderIdentity="triggered:x"), "is no longer armed")])
def test_activate_takes_back_when_the_patch_the_proof_or_the_watchdog_fails(w, verb, part, what, phrase):
    w.there("arm", "watch", "grant")
    once(w, verb, part, lambda _p: what(w), command="activate")
    p = w.run("activate")
    assert p.code == 2 and "not Active, it is taken back: " in said(p) and phrase in said(p), said(p)
    assert w.binding is None and w.pa["spec"]["mode"] == "Recommend"


@pytest.mark.parametrize("name", NOT_GUARDED)
def test_activate_looks_at_the_guard_again_when_its_proof_is_made(w, name):
    change, phrase = NOT_GUARDED[name]
    w.there("arm", "watch", "grant")
    once(w, "kubectl", "get roles", lambda _p: change(w) and None, command="activate")
    p = w.run("activate")
    assert p.code == 2 and "not Active, it is taken back: " in said(p) and phrase in said(p), said(p)
    assert w.binding is None and w.pa["metadata"]["generation"] == 1                   # never patched


@pytest.mark.parametrize("command, code", [("grant", 1), ("activate", 2)])
def test_the_lease_of_the_last_read_is_judged_like_every_other_object(w, command, code):
    """The explorer's case: somebody takes its labels away between the last look and that read, and the answer said so."""
    w.there("arm", "watch", *["grant"] * (command == "activate"))
    change, phrase = OBJECTS["its Lease does not say what it is"]
    before = f"auth can-i update rolebindings.{AW.RBAC}/{T.PERMISSION}"                # the last question before it
    once(w, "kubectl", before, lambda _p: change(w), nth=2, command=command)
    p = w.run(command)
    assert p.code == code and phrase in said(p) and w.binding is None, said(p)
    assert w.pa["metadata"]["generation"] == 1


def test_activate_looks_at_the_guard_again_before_every_try(w):
    """The API server refuses the first patch, because the operator wrote a status in that moment; the second one is a
    write of its own."""
    w.there("arm", "watch", "grant")
    once(w, "json_patch", "predictiveautoscalers", lambda _p: OBJECTS["its Role beside the target is gone"][0](w) or 409)
    p = w.run("activate")
    assert p.code == 2 and f"Role/{DOG} in {NS} is not the reviewed one" in said(p), said(p)
    assert w.pa["metadata"]["generation"] == 1


@pytest.mark.parametrize("kind, nth, change, phrase", [
    ("predictiveautoscalers/" + N, 3, lambda w: pa_changed(w, N, mode="Active", maxReplicas=100),
     "the settings of the target autoscaler are not the reviewed ones"),          # by somebody else, just now
    ("rolebindings/" + T.PERMISSION, 3, lambda w: w.binding["metadata"].update(finalizers=["example.com/keep"]),
     f"RoleBinding/{T.PERMISSION} is not the reviewed one: it differs at /metadata/finalizers"),
    ("rolebindings/" + T.PERMISSION, 3, lambda w: replaced(w, "RoleBinding", T.PERMISSION),
     "the permission that was proven is not there any more")])
def test_activate_judges_the_very_objects_that_its_patch_rests_on(w, kind, nth, change, phrase):
    """Between its last look and the patch. nth: the reads of that object by `activate`."""
    w.there("arm", "watch", "grant")
    once(w, "get", kind, lambda _p: change(w) and None, nth, command="activate")
    p = w.run("activate")
    assert p.code == 2 and f"not Active, it is taken back: \n  {phrase}" in said(p), said(p)
    assert not [r for r in w.requests if r[1:3] == ("activate", "json_patch") and "predictiveautoscalers" in r[3]][1:]
    w.sleep(200)
    assert w.pa["spec"]["mode"] == "Recommend" and not w.permitted


@pytest.mark.parametrize("command, tries", [("activate", 2), ("stop", 1)])
def test_only_activate_insists_on_the_version_that_it_has_judged(w, command, tries):
    """A webhook holds every patch up for ten seconds, and in that time the operator writes a new status: on the way back the
    version that was read was an old one every time, and the target was never at rest."""
    w.there("arm", "watch", "grant", *["activate"] * (command == "stop"))
    real, sent = w.apply, []

    def held_up(who, verb, path, *args):
        if verb == "json_patch":
            sent.append(path)
            if command == "stop" or len(sent) == 1:
                w.touch(w.obj(AW.where(path)[0], N), False)
        return real(who, verb, path, *args)
    w.apply = held_up
    assert w.run(command).code == 0 and len([p for p in sent if "predictiveautoscalers" in p]) == tries
    assert command == "activate" or at_rest(w)


@pytest.mark.parametrize("what, phrase", [("telemetry", "TelemetryAvailable is False, not True"),
                                          ("another autoscaler", "ConflictDetected is True, not False")])
def test_activate_reads_what_the_operator_says_when_its_proof_is_made(w, what, phrase):
    """The proof takes a while, and the autoscaler in hand says that the operator does not decide any more: it was patched,
    waited for in vain, and the period was over."""
    w.there("arm", "watch", "grant")
    w.sleep(40)

    def change(_p):
        w.telemetry, w.conflict = ("False", "False") if what == "telemetry" else ("True", "True")
    w.ask = 1.0
    once(w, "kubectl", "auth can-i", change, command="activate", nth=5)          # after the four about the watchdog
    p = w.run("activate")
    assert p.code == 2 and phrase in said(p) and "it is taken back" in said(p) and w.pa["metadata"]["generation"] == 1, said(p)


def test_a_patch_that_was_answered_is_done_whatever_cannot_be_read_afterwards(w):
    w.there("arm", "watch", "grant")
    done = []

    def fault(p, verb, path):
        done.extend([1] * (p.command == "activate" and verb == "json_patch"))
        return 500 if done and p.command == "activate" and verb == "get" and "predictiveautoscalers" not in path else None
    w.fault = fault
    assert w.run("activate").code == 0 and w.binding is not None


def test_a_mode_patch_is_tried_three_times_after_a_refusal_and_never_after_a_lost_answer(w):
    w.there("arm", "watch", "grant")
    tries = []

    def fault(p, verb, path):
        if verb == "json_patch" and p.command == "activate":
            tries.append(w.t)
            return 409 if len(tries) < 3 else None
        return None
    w.fault = fault
    assert w.run("activate").code == 0 and len(tries) == 3
    w.run("stop")
    tries.clear()
    w.sleep(100)                                               # `watch` ends as well
    dep_changed(w, N, replicas=3)
    w.fault = lambda _p, verb, _path: tries.append(1) or "lost" if verb == "json_patch" else None
    p = w.run("stop", limit=44)                                # one pass: one request, and the next pass decides again
    assert len(tries) == 1 and "the count is not 12 yet: Deployment/c28-demo-pa-n does not show replicas 12" in said(p)


@pytest.mark.parametrize("trouble, code, phrase", [
    (lambda w: None, 0, "ACTIVE: the operator scales demo/c28-demo-pa-n"),
    (lambda w: setattr(w, "telemetry", "False"), 2, "TelemetryAvailable is False, not True"),
    (lambda w: setattr(w, "fault", lambda p, verb, _path: "lost" if (p.command, verb) == ("activate", "kubectl") else None),
     0, "ACTIVE:"),                                                                          # no proof is asked
    (lambda w: setattr(w, "operator_down", True), 2, "the operator's last decision with a forecast is older than 5")])
def test_activate_typed_again_in_a_running_period_only_looks(w, trouble, code, phrase):
    """`watch` guards the period, and it bears what is wrong here. A dead operator is not called active either."""
    unit = w.there()
    w.sleep(3600 - 400)
    trouble(w)
    w.sleep(400)
    p = w.run("activate")
    assert p.code == code and phrase in said(p) and not [r for r in w.requests if r[0] > 3600 and r[1] == "activate"]
    assert not unit.gone and w.binding is not None and w.pa["spec"]["mode"] == "Active"
    assert code == 0 or "Nothing was changed; `watch` guards the period" in said(p)


@pytest.mark.parametrize("kind", ["died", "applied, died", "applied, lost"])
def test_activate_typed_again_after_an_interruption(w, kind):
    w.there("arm", "watch", "grant")
    once(w, "json_patch", "predictiveautoscalers", kind)
    p = w.run("activate")
    assert p.code == (0 if kind == "applied, lost" else "died")
    w.fault = lambda *_a: None
    assert w.run("activate").code == 0 and w.pa["metadata"]["generation"] == 2         # changed once in all


# --- watch -----------------------------------------------------------------------------------------------------------

def test_watch_without_anything_to_watch(w):
    p = w.run("watch")
    assert p.code == 0 and "nothing to watch: the watchdog is absent" in said(p)
    w.no_pods = True
    arm = w.run("arm", limit=30)
    p = w.run("watch")
    assert p.code == 1 and "the watchdog is unarmed" in said(p)                      # the unit tries again
    w.kill(arm)
    w.sleep(1)
    assert w.run("back").code == 0 and w.run("watch").code == 0


def test_watch_beats_twice_in_an_interval_and_proves_every_hour(w):
    unit = w.there("arm", "watch")
    w.sleep(3 * 3600 + 100)
    beats = [t for t, command, verb, path in w.requests if command == "watch" and "heartbeat" in path]
    gaps = [b - a for a, b in zip(beats, beats[1:])]
    assert not unit.gone and len(beats) >= 360 and max(gaps) < 45
    assert said(unit).count("proof: pass") == 4                                       # at its start, and three hours


@pytest.mark.parametrize("change", [
    *[WRONG[k] for k in WRONG if "bounds" not in k], (lambda w: setattr(w, "demand", lambda: 13), "outside 1..12"),
    (lambda w: w.objects.pop(("RoleBinding", NS, T.PERMISSION)), "Active and the permission is gone"),
    (lambda w: w.obj("Role", T.PERMISSION)["rules"][0].pop("resourceNames"), "Role/pa-demo-active is not the reviewed one"),
    (lambda w: w.objects.pop(("Role", NS, T.PERMISSION)), "Role/pa-demo-active is not the reviewed one"),
    (lambda w: w.binding["subjects"].append({"kind": "Group", "name": "x"}),
     "RoleBinding/pa-demo-active is not the reviewed"),
    (lambda w: w.trigger["spec"].update(holderIdentity="armed:other"), "the watchdog is not armed any more"),
    (lambda w: w.kill_pod(), "not exactly one watchdog pod"), (lambda w: w.kill_pod(back_in=0), "triggered watchdog-restart"),
    (lambda w: setattr(w, "frozen_until", w.t + 9000), "the watchdog shows no sign of life")])
def test_watch_ends_the_period_on_a_violation(w, change):
    unit = w.there()
    change[0](w)
    w.sleep(330)
    assert unit.code == 3 and change[1] in said(unit) and REVOKED in said(unit) and w.binding is None, said(unit)
    assert w.next()[0] == "back" and (w.target is None or AW.uid(777) in (w.target["metadata"]["uid"], w.pa["metadata"]["uid"])
                                      or at_rest(w))
    w.sleep(10)
    assert [p.command for p in w.processes if not p.gone] == []                       # the unit stays failed: it is over


def test_watch_finds_a_foreign_binding_within_the_hour(w):
    unit = w.there()
    helper_binding(w)
    w.sleep(3600 + 300)
    assert unit.code == 3 and "RoleBinding/demo/helper" in said(unit) and "NOT REVOKED" in said(unit) and w.binding is None


@pytest.mark.parametrize("name", NOT_GUARDED)
def test_watch_ends_the_period_in_its_next_look_when_the_guard_is_not_whole(w, name):
    """It used to notice within the hour, and only what the authorizer says. Without this look nobody would know until this host
    is gone: the watchdog goes on renewing its Lease."""
    change, phrase = NOT_GUARDED[name]
    unit = w.there()
    change(w)
    w.sleep(40)
    assert w.binding is None and phrase in said(unit), said(unit)
    w.sleep(150)
    assert unit.code == 3 and REVOKED in said(unit) and at_rest(w) and w.next()[0] == "back"


@pytest.mark.parametrize("deadline", ["nan", "inf", "-1", "0", "soon"])
def test_a_deadline_that_is_none_is_another_watchdog_and_no_traceback(w, deadline):
    unit = w.there()
    args = w.obj("Deployment", DOG, CTL)["spec"]["template"]["spec"]["containers"][0]["args"]
    args[args.index("--deadline-epoch") + 1] = deadline
    phrase, (command, p) = f"Deployment/{DOG} in {CTL} is not the reviewed one: it differs at", w.next()
    assert command == "stop" and phrase in said(p)
    w.sleep(40)
    assert w.binding is None and phrase in said(unit)


def test_an_object_of_the_guard_that_cannot_be_read_is_no_violation(w):
    unit = w.there()
    always(w, "get", f"/{NS}/roles/{DOG}", 500)
    w.sleep(120)
    assert not unit.gone and "not a clean look: refused 500" in said(unit)
    w.fault = lambda *_a: None
    w.sleep(300)
    assert not unit.gone and w.armed and w.binding is not None
    always(w, "get", f"/{NS}/roles/{DOG}", 500)
    w.sleep(400)
    assert unit.code == 3 and w.binding is None and at_rest(w)           # it, or the watchdog, whoever is first


def test_watch_finds_somebody_elses_binding_of_the_role_in_its_next_look(w):
    unit = w.there()
    named_as_well(w)
    assert somebody_may(w)
    w.sleep(40)
    assert not somebody_may(w) and w.binding is None and AS_WELL in said(unit), said(unit)
    w.sleep(150)
    assert unit.code == 3 and at_rest(w)


def test_without_a_permission_the_watchdog_is_asked_for_once_an_hour(w):
    """And not before: `arm` may still wait for its pod."""
    unit = w.there("arm", "watch")
    denied(w)
    w.sleep(3000)
    assert not unit.gone and w.armed
    w.sleep(900)
    assert unit.code == 3 and "may the watchdog delete the binding: no, not yes" in said(unit)


def test_an_unanswered_question_about_the_watchdog_is_asked_again(w):
    unit = w.there()
    once(w, "kubectl", "auth can-i delete rolebindings", "lost", command="watch")
    w.sleep(3600 + 300)
    assert not unit.gone and "not a clean look: may the watchdog delete the binding: no clear answer" in said(unit)


@pytest.mark.parametrize("seconds, ends", [(120, False), (130, False), (400, True)])
def test_watch_and_the_watchdog_bear_an_outage_of_minutes_and_no_more(w, seconds, ends):
    unit = w.there()
    for phase in range(6):                                     # and again: outages do not add up
        w.away_until = w.t + seconds
        w.sleep(seconds + 200 + phase * 7)
        assert unit.gone == ends and (w.binding is None) == ends
        if ends:
            return
    assert "not a clean look: " in said(unit)


def test_a_look_is_short_enough_to_beat_twice_in_every_interval(w):
    """24 requests: about four seconds on prod. Here every one of them takes a second."""
    unit = w.there("arm", "watch", "grant")
    w.sleep(100)                                               # its first proof is over
    asked = []
    w.fault = lambda p, _v, path: (asked.append(path), w.wait(p, 1))[1] if p is unit else None
    t = w.t
    w.sleep(1800)
    beats = [at for at, command, _, path in w.requests if command == "watch" and "heartbeat" in path and at > t]
    assert len(beats) >= 58 and max(b - a for a, b in zip(beats, beats[1:])) < 35 and not unit.gone
    look = asked[asked.index("/api/v1/namespaces/kube-system"):]
    assert look[1:].index("/api/v1/namespaces/kube-system") == 24                      # and the beat


def test_a_look_that_is_not_clean_renews_nothing(w):
    w.there("arm", "watch")
    always(w, "get", f"deployments/{R}", 500)
    w.sleep(1)
    before = len(w.requests)
    w.sleep(150)
    assert [r for r in w.requests[before:] if "heartbeat" in r[3]] == []


def test_a_proof_during_which_the_permission_was_granted_is_asked_again(w):
    w.there("arm")
    once(w, "kubectl", "get roles", lambda _p: [w.put(dict(AW.clone(o), metadata=dict(
        o["metadata"], creator=w.t, generation=1))) for o in w.permission] and None)       # after the authorizer's "no"
    unit = w.there("watch")
    w.sleep(400)
    assert "proof: refused" in said(unit) and "proof: exact" in said(unit) and not unit.gone and w.binding is not None


def test_watch_ends_the_period_when_it_could_not_look_for_three_minutes(w):
    """And the watchdog is gone as well: nobody else would."""
    unit = w.there()
    w.no_pods = True
    w.kill_pod()
    always(w, "get", f"deployments/{R}", 500)
    w.sleep(400)
    assert unit.code == 3 and "no clean look for 3 decision intervals: refused 500" in said(unit) and w.binding is None


def test_a_proof_that_cannot_be_made_ends_the_period_after_two_hours_and_not_before(w):
    """The looks are clean, and only one question of the proof finds no answer."""
    unit = w.there()
    w.sleep(3500)
    always(w, "kubectl", "get clusterroles", "lost")
    w.sleep(3600)
    assert not unit.gone and said(unit).count("proof: unproven") > 5
    w.sleep(600)
    assert w.binding is None and "nothing was proven for two hours" in said(unit)


@pytest.mark.parametrize("away", [200, 290, 19 * 60, 40 * 60])
@pytest.mark.parametrize("what", ["the host", "the way to the API server"])
def test_watch_finishes_the_way_back_after_the_watchdog_ended_the_period(w, what, away):
    """Nobody types anything. An autoscaler that stays Active without the permission is in no settled mode, and the traffic
    observer stops the traffic after five minutes of that; two pods of the night do not serve the morning."""
    unit = w.there()
    w.sleep(300)
    if what == "the host":
        w.reboot(back_in=away)
        w.sleep(away)
    else:                                                      # longer than `stop` goes on for a person
        w.away_until = w.t + away
        w.sleep(away)
    w.sleep(30)
    assert w.binding is None and at_rest(w)
    w.sleep(150)
    unit = [p for p in w.processes if p.unit][-1]
    assert unit.code == 3 and REVOKED in said(unit) and w.next()[0] == "back", said(unit)


def test_the_first_proof_takes_no_time_away_from_a_late_start(w):
    """ARMED says two minutes. The proof is slow, and `watch` beats before it and after it only."""
    w.quick, w.ask = False, 1.5
    w.there("arm")
    w.sleep(115)
    unit = w.there("watch")
    w.sleep(300)
    assert not unit.gone and w.armed and said(unit).count("proof: pass") == 1


@pytest.mark.parametrize("ask", [3.0, 12.0, 20.0])
def test_a_proof_that_takes_too_long_is_broken_off_before_the_watchdog_loses_patience(w, ask):
    """ask: the seconds of one question. Every look asks four of them, so with slow answers less time is left for the proof."""
    unit = w.there("arm", "watch", "grant")
    w.ask = ask
    w.sleep(5400)
    assert (said(unit).count("proof: unproven") > 5) == (ask > 3) and not unit.gone and w.armed and w.binding is not None


def test_an_outage_that_begins_during_the_hourly_proof_is_borne_as_any_other(w):
    unit = w.there()
    w.ask = 2.0
    once(w, "kubectl", "auth can-i patch deployments.apps", lambda _p: setattr(w, "away_until", w.t + 100), command="watch")
    w.sleep(3600 + 400)
    assert "proof: unproven" in said(unit) and not unit.gone and w.armed and w.binding is not None, said(unit)


@pytest.mark.parametrize("back", [200, 3 * 3600])
def test_a_clock_of_this_host_that_was_set_back_does_not_end_the_period(w, back):
    unit = w.there()
    w.clock = -back
    w.sleep(900)
    assert not unit.gone and w.armed and w.binding is not None


@pytest.mark.parametrize("command", ["grant", "activate"])
def test_a_heartbeat_from_the_future_is_none(w, command):
    """`watch` is gone, and somebody has set this host's clock back: its last heartbeat looks new until the clock has caught up."""
    w.restarts = False
    unit = w.there("arm", "watch", *["grant"] * (command == "activate"))
    w.sleep(40)
    w.kill(unit)
    w.clock = -600
    refused(w, command, "nobody renews the heartbeat")


@pytest.mark.parametrize("lost", [0.0, 0.03, 0.05])
def test_a_dead_watchdog_is_noticed_within_minutes_on_a_way_that_loses_requests(w, lost):
    """Its pod is there and ready, and its process does nothing."""
    unit = w.there()
    w.fault = lambda p, _verb, _path: "lost" if p.command == "watch" and w.chance(lost) else None
    w.frozen_until = w.t + 9000
    w.sleep(480)
    assert w.binding is None and "the watchdog shows no sign of life" in said(unit), said(unit)


@pytest.mark.parametrize("minutes", [3, 10, 60])
def test_watch_goes_on_until_the_target_is_at_rest(w, minutes):
    """The permission ends at the deadline, by night, while a webhook that every patch has to pass hangs. `watch` proved that the
    permission was gone and ended; the target stayed at the operator's last count."""
    unit = w.there()
    w.sleep(300)
    w.fault = lambda _p, verb, _path: 500 if verb == "json_patch" else None
    w.trigger["spec"].update(holderIdentity="triggered:deadline")
    w.sleep(60 * minutes)
    assert w.binding is None and not at_rest(w) and not unit.gone
    w.fault = lambda *_a: None
    w.sleep(300)
    assert at_rest(w) and unit.code == 3 and REVOKED in said(unit) and w.next()[0] == "back"
    assert minutes == 3 or said(unit).count("the target is not at rest yet, `watch` goes on") == 1


def outlived(w, where):
    """A period is over and put away, and its `watch` is still there: an outage of its own holds it up, `where` it is by then."""
    unit = w.there()
    if where == "it still takes the permission away":          # it never got an answer; the watchdog has ended the period
        w.fault = lambda p, *_a: 500 if p.command == "watch" else None
        w.sleep(600)
        assert w.binding is None and "THE PERIOD ENDS" in said(unit) and REVOKED not in said(unit)
    else:
        w.fault = lambda p, verb, _path: 500 if (p.command, verb) == ("watch", "json_patch") else None
        w.trigger["spec"].update(holderIdentity="triggered:deadline")
        w.sleep(400)
        assert not at_rest(w) and REVOKED in said(unit) and "the target is not at rest yet" in said(unit)
    w.fault = lambda p, *_a: 500 if p.command == "watch" else None
    assert not unit.gone and w.run("back").code == 0 and w.shadow() == [] and not unit.gone
    return unit


PLACES = "it still takes the permission away", "it puts the target at rest"


def new_period(w, activation):
    """Another one, granted and Active, as its objects are then. `watch` runs somewhere else."""
    for o in T.permission("c28-demo-1", NS, N, CTL, OP, activation):
        o["metadata"] = dict(o["metadata"], creator=w.t, generation=1, by_hand=True)      # its guard is not the question here
        w.put(o)
    pa_changed(w, N, mode="Active")
    dep_changed(w, N, replicas=5)
    return AW.clone([w.binding, w.obj("Role", T.PERMISSION), w.pa["spec"], w.target["spec"]])


def left_alone(w, before):
    return [w.binding, w.obj("Role", T.PERMISSION), w.pa["spec"], w.target["spec"]] == before


@pytest.mark.parametrize("where", PLACES)
@pytest.mark.parametrize("activation", ["act1", "act2"])
def test_a_watch_that_outlives_its_period_writes_nothing_into_the_next_one(w, activation, where):
    """It made Active of another activation Recommend, and would have taken its permission away."""
    unit = outlived(w, where)
    if activation == "act1":
        assert w.run("arm").code == 0                          # with a unit that nobody restarted
        why = f"another period is open (Lease/{TRIGGER} was made anew)"
    else:
        w.put(dict(T.leases("c28-demo-1", CTL, "act2")[1]))
        why = "another period is open (Lease/c28-transition-trigger-act2 is another activation's"
    before = new_period(w, activation)
    w.fault, w.operator_down, asked = lambda *_a: None, True, len(w.requests)
    w.sleep(60)
    assert unit.code == 3 and why in unit.said[-1] and "it writes nothing more" in unit.said[-1], said(unit)
    assert left_alone(w, before) and [r for r in w.requests[asked:] if r[1] == "watch"] == []


@pytest.mark.parametrize("activation", ["act1", "act2"])
def test_it_claims_nothing_there_either(w, activation):
    """Nothing is granted yet in the new period, so there is nothing to write. It would have proved for two minutes that the
    operator may not write, and said so of a permission that is none of its business."""
    unit = outlived(w, PLACES[0])
    if activation == "act1":
        assert w.run("arm").code == 0
    else:
        w.put(dict(T.leases("c28-demo-1", CTL, "act2")[1]))
    w.fault = lambda *_a: None
    w.sleep(25)
    assert unit.code == 3 and "another period is open" in unit.said[-1] and REVOKED not in said(unit), said(unit)


def test_another_autoscaler_of_that_name_is_a_persons_decision(w):
    """Somebody has deleted the autoscaler in the period and made another one, which is Active. `watch` takes the permission
    away and leaves that one as it is. Who types `stop` wants what is there now at rest."""
    unit = w.there()
    replaced(w, "PredictiveAutoscaler", N)
    w.sleep(330)
    assert unit.code == 3 and w.binding is None and (w.pa["spec"]["mode"], w.target["spec"]["replicas"]) == ("Active", 12)
    assert w.next()[0] == "back" and w.run("stop").code == 0 and w.pa["spec"]["mode"] == "Recommend"


@pytest.mark.parametrize("where", PLACES)
def test_a_watch_whose_address_leads_to_another_cluster_waits_for_its_own(w, where):
    """The same names are there, with other UIDs. Its own period can still be open where it does not get to."""
    unit = outlived(w, where)
    ours = AW.clone([w.pa, w.target, w.obj("Namespace", "kube-system", None)])
    for n, o in enumerate(AW.clone(ours)):
        o["metadata"]["uid"] = AW.uid(770 + n)
        w.put(o)
    before = new_period(w, "act1")
    w.fault, w.operator_down, asked = lambda *_a: None, True, len(w.requests)
    w.sleep(1200)
    assert not unit.gone and left_alone(w, before) and [r for r in w.requests[asked:] if r[1] == "watch"] == [], said(unit)
    assert "the kubeconfig reaches another cluster than the recorded one" in said(unit)
    for o in ours:
        w.put(o)
    for kind in ("RoleBinding", "Role"):
        del w.objects[kind, NS, T.PERMISSION]
    w.sleep(300)
    assert unit.code == 3 and at_rest(w), said(unit)


@pytest.mark.parametrize("verb, path", [("delete", BINDING), ("json_patch", "predictiveautoscalers"), ("json_patch", "deployments")])
@pytest.mark.parametrize("held", [False, True])
@pytest.mark.parametrize("made_anew", [False, True])
def test_what_a_watch_has_sent_changes_nothing_that_came_after_its_question(w, verb, path, held, made_anew):
    """It has read the object and asked whether the period is its own. Then its request takes its time, and a new period begins
    meanwhile, with an object of the same name and the same values; made_anew: and of the same generation, but another UID."""
    unit, before = w.there(), []

    def meanwhile(p):
        w.objects.pop(("RoleBinding", NS, T.PERMISSION), None), w.objects.pop(("Role", NS, T.PERMISSION), None)
        for key in [k for k in w.objects if k[2].startswith(T.PREFIX)]:
            del w.objects[key]
        w.pods.clear()
        w.put(dict(T.leases("c28-demo-1", CTL, "act1")[1]))
        count, were = w.target["spec"]["replicas"], [(o, o["metadata"]["generation"]) for o in (w.pa, w.target)]
        before[:] = new_period(w, "act1")
        w.target["spec"]["replicas"] = before[3]["replicas"] = count
        for o, generation in were if made_anew else ():
            o["metadata"].update(uid=AW.uid(next(w.numbers)), generation=generation)
        w.operator_down, w.fault = True, lambda *_a: None
        return "late" if held else None
    w.robbed = True
    once(w, verb, path, meanwhile, command="watch")
    w.trigger["spec"].update(holderIdentity="triggered:deadline")
    if verb == "delete":                                       # else the watchdog is faster
        w.frozen_until = w.t + 9000
    w.sleep(400)
    assert before and unit.code == 3 and left_alone(w, before), said(unit)


def test_a_watchdog_that_stood_still_for_longer_than_three_intervals_never_goes_on(w):
    """Its node was frozen, and `watch` did not notice yet: nobody would have ended the period in that time."""
    unit = w.there()
    w.sleep(15)                               # between two looks of `watch`
    w.frozen_until = w.t + 185
    w.sleep(200)
    assert w.trigger["spec"]["holderIdentity"] == "triggered:stale-heartbeat" and w.binding is None
    w.sleep(150)
    assert unit.code == 3 and at_rest(w)


def test_the_operator_may_be_restarted_during_the_period(w):
    unit = w.there()
    dep = w.obj("Deployment", OP, CTL)
    dep["spec"]["template"]["metadata"] = {"annotations": {"kubectl.kubernetes.io/restartedAt": "2027-01-01T02:00:00Z"}}
    w.touch(dep)
    w.operator_down = True
    w.sleep(300)
    w.operator_down = False
    w.sleep(300)
    assert not unit.gone and w.binding is not None


# --- stop ------------------------------------------------------------------------------------------------------------

def test_stop_from_nothing_proves_and_changes_nothing(w):
    p = w.run("stop")
    assert p.code == 0 and REVOKED in said(p) and writes(w) == [] and 90 <= w.t < 140


def test_stop_deletes_first_and_says_revoked_last(w):
    w.there()
    before, t = len(w.requests), w.t
    p = w.run("stop", reason="the end: of (it)")
    assert p.code == 0 and w.requests[before + 1][2:] == ("delete", X.path("RoleBinding", NS, T.PERMISSION))
    assert w.requests[before + 1][0] - t < 2 and w.t - t > 90
    assert [r[2] for r in w.requests[before:] if r[1] == "stop"] == ["replace", "delete", "delete", "json_patch", "json_patch"]
    claim = next(x for x in p.said if REVOKED in x)
    assert "in prodcluster: the operator may not write a replica count\n`status` names the next command" in claim
    assert w.trigger["spec"]["holderIdentity"] == "triggered:the-end-of-it" and w.trigger["spec"]["acquireTime"]


def alone(w, unit):
    """No `watch` and no watchdog any more: what happens now, the typed command does."""
    w.restarts, w.no_pods = False, True
    w.kill(unit)
    w.kill_pod()


def test_a_binding_that_appears_again_is_deleted_whatever_its_uid_and_the_interval_starts_again(w):
    alone(w, w.there())
    w.at(60, lambda: w.put(dict(AW.clone(w.permission[1]), metadata=dict(w.permission[1]["metadata"], creator=1e9))))
    t = w.t
    p = w.run("stop")
    assert p.code == 0 and w.binding is None and w.t - t > 150


def test_an_unanswered_look_starts_the_interval_again(w):
    w.there()
    w.at(80, lambda: setattr(w, "away_until", w.t + 8))
    t = w.t
    p = w.run("stop")
    assert p.code == 0 and w.t - t > 170 and said(p).count("is absent for 0 of 90 s") == 2 and "no answer: " in said(p)


def wrapped(w, command=("sh", "-c", "kube-apiserver")):
    w.obj("Pod", "kube-apiserver-cp-1", "kube-system")["spec"]["containers"][0].update(command=list(command))


def reviewed_again(w):
    """Somebody corrects `apiserver` in the file that the last line names."""
    w.doc = dict(w.doc, apiserver=dict(w.doc["apiserver"], control_plane_nodes=[{"name": "cp-1", "uid": AW.uid(8)}]))


UNVERIFIED = {                                                 # why, what is said of it, and what puts it right
    "another way to start it": (wrapped, "is not started directly", lambda w: wrapped(w, ["kube-apiserver"])),
    "another node": (lambda w: replaced_node(w), "the control-plane nodes are not the reviewed ones", reviewed_again),
    "no answer": (lambda w: always(w, "get", "/api/v1/nodes", 403), "refused 403", lambda w: always(w, "x", "x", None)),
    "another image": (lambda w: keeps(w, 60, attested=False), "no default is attested for its image", lambda w: keeps(w, 60)),
}


@pytest.mark.parametrize("name", UNVERIFIED)
def test_without_a_verified_limit_ten_minutes_pass_and_nothing_is_claimed(w, name):
    """The permission is gone and the target at rest as ever. What an API server let in before may still land."""
    change, phrase, remedy = UNVERIFIED[name]
    w.there()
    change(w)
    t = w.t
    p = w.run("stop")
    assert p.code == 2 and "of 600 s (not verified: " in said(p) and "proof: pass" in said(p) and 600 < w.t - t < 660
    assert REVOKED not in said(p) and w.binding is None and at_rest(w)
    assert "UNRESOLVED after 10 minutes: the permission is absent, but how long an API server keeps a write" in p.said[-1]
    assert phrase in p.said[-1] and f"into `apiserver` of {w.doc['file']}, then type `stop`" in p.said[-1], p.said[-1]
    p = w.run("back")                                          # and the guard stays
    assert p.code == 1 and REVOKED not in said(p) and "BACK:" not in said(p) and w.trigger is not None, said(p)
    assert "then type `back`" in said(p) and "the watchdog stays until what is named above is done" in p.said[-1]
    remedy(w)
    t = w.t
    assert w.run("back").code == 0 and w.t - t < 160 and w.shadow() == []


def test_without_a_verified_limit_watch_ends_as_well(w):
    unit = w.there()
    replaced_node(w)
    pa_changed(w, R, minReplicas=2)
    w.sleep(60)
    assert w.binding is None and at_rest(w)
    w.sleep(700)
    assert unit.code == 3 and REVOKED not in said(unit) and "then type `back`" in unit.said[-1], unit.said[-1]


def test_what_is_unclear_is_named_together(w):
    w.there()
    replaced_node(w)
    os.unlink(w.doc["operator_rules"]["path"])
    p = w.run("stop")
    assert p.code == 2 and "UNRESOLVED after 15 minutes: the permission is absent, but the proof has no clear" in p.said[-1]
    assert "and how long an API server keeps a write" in p.said[-1] and "apiserver` of" in p.said[-1], p.said[-1]


def keeps(w, seconds, attested=True):
    """The API server keeps a request for so long; the record says it, or nobody has reviewed it."""
    w.doc = dict(w.doc, apiserver=dict(w.doc["apiserver"], defaults={
        AW.DIGEST: {"seconds": seconds, "version": "v1.35.9", "reference": "kube-apiserver --help"}} if attested else {}))


def test_an_admitted_write_never_lands_after_the_claim_when_one_answer_is_missing(w):
    """The reviewer's case: this API server keeps a request for a quarter of an hour, and `stop` waits for that. After ten
    minutes one list of the nodes is lost: ten minutes were enough then, and the write landed after the claim."""
    keeps(w, 900)
    w.demand = lambda: 12
    w.there()
    version = w.target["metadata"]["resourceVersion"]          # the operator wants 4 now, and that write is on its way
    w.at(890, lambda: w._scale(N, 4, version, True))
    t, lost = w.t, []

    def fault(p, _verb, path):
        if (p.command, path) == ("stop", "/api/v1/nodes") and w.t - t > 606 and not lost:
            lost.append(w.t)
            return 500
        return None
    w.fault = fault
    p = w.run("stop")
    took = w.t - t
    w.sleep(900)
    assert p.code == 0 and took > 930 and lost and w.landed[-1][1] == 4 and at_rest(w), said(p)[-900:]


@pytest.mark.parametrize("when", ["while stop counts", "while stop proves"])
def test_a_limit_from_before_the_permission_came_back_proves_nothing(w, when):
    """An API server that keeps a request for a minute is replaced by one that keeps it for a quarter of an hour, which nobody
    has reviewed. Then somebody gives the permission again, and what the new one lets in is there for longer than a minute."""
    keeps(w, 60)
    alone(w, w.there())

    def again(_p=None):
        keeps(w, 900, False)
        w.revoked_at, p.active.r = None, w.doc
        for o in w.permission:
            w.put(dict(AW.clone(o), metadata=dict(o["metadata"], creator=0, by_hand=True)))
    t = w.t
    p = w.start("stop")
    if when == "while stop counts":
        w.at(45, again)
    else:
        once(w, "kubectl", "auth", again, command="stop")
    w.join(p)
    assert p.code == 2 and REVOKED not in said(p) and "is absent for 0 of 600 s" in said(p), said(p)[-900:]
    assert w.t - t > 600 and "how long an API server keeps a write that it has let in is not verified" in p.said[-1]


@pytest.mark.parametrize("change", [
    lambda w: keeps(w, 60), lambda w: replaced_node(w), lambda w: always(w, "get", "/api/v1/nodes", 403),
    lambda w: w.obj("Pod", "kube-apiserver-cp-1", "kube-system")["status"].update(phase="Pending")])
def test_the_longest_verified_interval_counts_whatever_is_read_afterwards(w, change):
    """A shorter one, too: what the server before let in may still be there."""
    keeps(w, 300)
    w.there()
    t = w.t
    p = w.start("stop")
    w.sleep(100)
    change(w)
    p.active.r = w.doc
    w.join(p)
    assert p.code == 0 and REVOKED in said(p) and 330 < w.t - t < 370, (w.t - t, said(p)[-900:])


def test_an_interval_that_is_verified_late_counts_from_the_first_look_on(w):
    w.there()
    t = w.t
    w.fault = lambda _p, _verb, path: 500 if path == "/api/v1/nodes" and w.t - t < 200 else None
    p = w.run("stop")
    assert p.code == 0 and "of 600 s (" in said(p) and "of 90 s (" in said(p) and 200 < w.t - t < 220


@pytest.mark.parametrize("verified", [True, False])
def test_an_interval_of_ten_minutes_is_not_cut_off_by_the_fifteen(w, verified):
    """The answers of one look are lost after minute five, and from then on every look says absent."""
    w.there()
    keeps(w, 570, verified)
    w.at(400, lambda: setattr(w, "away_until", w.t + 8))
    t = w.t
    p = w.run("stop")
    assert p.code == (0 if verified else 2) and said(p).count("is absent for 0 of 600 s") == 2 and 1000 < w.t - t < 1060
    os.unlink(w.doc["operator_rules"]["path"])                 # and when it ends without a proof, it says when
    w.at(400, lambda: setattr(w, "away_until", w.t + 8))
    t = w.t
    p = w.run("stop")
    minutes = (w.t - t) // 60
    assert p.code == 2 and minutes > 15
    assert f"UNRESOLVED after {minutes:.0f} minutes: the permission is absent" in p.said[-1], p.said[-1]


def replaced_node(w):
    w.obj("Node", "cp-1", None)["metadata"]["uid"] = AW.uid(8)


def test_stop_names_what_still_lets_the_operator_write_and_succeeds_when_it_is_gone(w):
    w.there()
    helper_binding(w)
    p = w.run("stop")
    assert p.code == 2 and "NOT REVOKED" in said(p) and "let the operator write" in said(p) and w.binding is None
    proof = next(x for x in p.said if "proof: refused" in x).splitlines()
    assert "RoleBinding/demo/helper -> ClusterRole/helper" in proof[1]                 # before the answers of the authorizer
    p = w.run("back")
    assert p.code == 1 and "the watchdog stays until what is named above is done" in said(p) and w.trigger is not None
    del w.objects["RoleBinding", NS, "helper"]
    assert w.run("back").code == 0 and w.shadow() == []


def test_a_right_of_another_session_holds_up_neither_the_target_nor_a_true_word(w):
    """It lets nobody write a replica count, it belongs to somebody else, and nobody is there to remove it."""
    unit = w.there()
    harmless_right(w)
    w.sleep(3600 + 300)
    assert unit.code == 3 and w.binding is None and at_rest(w)
    for command, code in (("stop", 2), ("back", 1)):           # and nothing is left to change
        p = w.run(command)
        named = next(x for x in p.said if "proof: refused" in x).splitlines()[1]
        assert p.code == code and "ClusterRoleBinding/other-tool -> ClusterRole/other-tool" in named
        assert "NOT PROVEN: this program's permission is gone" in said(p) and "let the operator write" not in said(p)
        assert w.doc["operator_rules"]["path"] in said(p) and at_rest(w) and w.trigger is not None
    del w.objects["ClusterRole", None, "other-tool"]           # uninstalled, but for its binding
    p = w.run("stop")
    named = next(x for x in p.said if "proof: unproven" in x).splitlines()[1]
    assert p.code == 2 and "ClusterRoleBinding/other-tool refers to ClusterRole/other-tool, which was not found" in named
    assert "UNRESOLVED" in p.said[-1] and "the permission is absent" in p.said[-1] and "delete rolebinding" not in p.said[-1]
    del w.objects["ClusterRoleBinding", None, "other-tool"]
    assert w.run("back").code == 0 and w.shadow() == []


def test_a_rules_file_that_is_gone_holds_up_neither_the_target_nor_the_deletion(w):
    w.there()
    os.unlink(w.doc["operator_rules"]["path"])
    t = w.t
    p = w.run("stop", limit=20)
    assert w.binding is None and at_rest(w)
    w.join(p)
    assert p.code == 2 and "FileNotFoundError" in said(p) and w.t - t < 930 and "delete rolebinding" not in p.said[-1]


def test_stop_goes_on_for_fifteen_minutes_and_then_says_what_to_type(w):
    w.there()
    w.away_until = w.t + 1500
    t = w.t
    p = w.run("stop")
    assert p.code == 2 and 900 <= w.t - t < 940 and REVOKED not in said(p)
    assert "UNRESOLVED after 15 minutes" in p.said[-1] and p.said[-1].endswith(
        "kubectl --kubeconfig /nowhere/eval.kubeconfig --context prodcluster -n demo delete rolebinding pa-demo-active")
    w.sleep(700)
    assert w.run("stop").code == 0


def test_stop_comes_through_an_outage_of_five_minutes(w):
    w.there()
    w.away_until = w.t + 300
    t = w.t
    assert w.run("stop").code == 0 and 390 < w.t - t < 430


def test_a_trigger_that_cannot_be_written_holds_up_no_deletion_and_no_claim_is_made(w):
    alone(w, w.there())
    always(w, "replace", TRIGGER, 403)
    p = w.run("stop", limit=30)
    assert w.binding is None and "the watchdog is not triggered yet" in said(p) and "the permission is absent" in said(p)
    assert at_rest(w)
    w.join(p, 700)
    assert not p.gone and REVOKED not in said(p)
    w.fault = lambda *_a: None
    w.join(p)
    assert p.code == 0


def test_a_permission_that_cannot_be_deleted_holds_up_no_traffic(w):
    """An admission webhook that is down refuses the deletion of RBAC objects, and only that."""
    alone(w, w.there())
    w.sleep(60)
    assert w.target["spec"]["replicas"] == 4
    always(w, "delete", f"/{T.PERMISSION}", 500)
    p = w.run("stop", limit=15)
    assert w.permitted and at_rest(w)
    w.fault = lambda *_a: None
    w.join(p)
    assert p.code == 0


def test_stop_overtakes_the_watchdogs_renewals(w):
    w.there()
    tries = []

    def fault(p, verb, path):
        if verb == "replace" and TRIGGER in path and p.command == "stop":
            tries.append(1)
            if len(tries) < 3:
                w.touch(w.trigger, False)                      # the watchdog wrote it between the read and the write
        return None
    w.fault = fault
    p = w.run("stop")
    assert p.code == 0 and len(tries) >= 3 and w.trigger["spec"]["holderIdentity"] == "triggered:stop"


@pytest.mark.parametrize("at", ["the last question of the proof", "the last look after it"])
def test_a_claim_does_not_rest_on_a_proof_of_ten_minutes_ago(w, at):
    """`stop` is asleep while it proves, and meanwhile somebody lets the operator write everything."""
    w.restarts = False
    w.kill(w.there())
    slept = []

    def fault(p, verb, path):
        last = "get namespace kube-system -o json"
        if p.command == "stop" and not slept and (path == last if "question" in at else p.read and p.read[0] == last):
            slept.append(w.t)
            w.at(300, lambda: helper_binding(w))
            w.wait(p, 600)
        return None
    w.fault = fault
    p = w.run("stop")
    assert slept and p.code == 2 and REVOKED not in said(p) and "RoleBinding/demo/helper" in said(p)


def test_what_a_sleeping_grant_still_sends_permits_nothing_even_unguarded(w):
    """The double fault: the grant sleeps before its write, and the watchdog's node is gone."""
    unit = w.there("arm", "watch")
    once(w, "create", BINDING, lambda p: w.wait(p, 500))
    grant = w.start("grant")
    w.sleep(10)
    alone(w, unit)
    p = w.run("stop")
    assert p.code == 0 and w.t < 200 and w.obj("Role", T.PERMISSION) is None and not grant.gone
    w.fault = lambda p, verb, _path: w.wait(p, 200) if p is grant and verb == "kubectl" else None       # it is slow, too
    while w.binding is None:
        w.sleep(1)
    assert not w.allowed(CTL, OP, "update", "apps", "deployments/scale", N, NS)
    w.join(grant)
    assert grant.code == 2 and w.binding is None


@pytest.mark.parametrize("parts, verdict", [(1, "unproven"), (2, "refused")])
def test_a_permission_that_is_there_again_while_stop_proves_is_no_reason_to_give_up(w, parts, verdict):
    """A creation that was held on its way (the binding alone), or somebody by hand (its Role too): `stop` deletes it and
    begins again, and never says that it is gone."""
    w.there("arm", "watch")
    w.run("stop", limit=80)
    once(w, "kubectl", "auth can-i update deployments.apps", lambda _p: [w.put(dict(
        AW.clone(o), metadata=dict(o["metadata"], creator=0, by_hand=True))) for o in w.permission[-parts:]] and None,
        command="stop")
    p = next(p for p in w.processes if p.command == "stop")
    w.join(p)
    assert p.code == 0 and f"proof: {verdict}" in said(p) and "NOT REVOKED" not in said(p), said(p)


@pytest.mark.parametrize("asleep", ["before its last look", "before its last line"])
def test_the_claim_says_when_it_was_true(w, asleep):
    """`stop` is asleep, and meanwhile somebody else gives the operator a right, or opens a new period."""
    w.there()
    p, note, slept = w.start("stop"), A.Active.note, []

    def sleep(seconds):
        slept.append(w.t)
        w.wait(p, seconds)
        w.revoked_at = None

    def fault(q, _verb, _path):
        if q is p and not slept and asleep == "before its last look" and p.read and \
                p.read[0] == "get namespace kube-system -o json":
            sleep(200)

    def late(self, text):
        if REVOKED in text and not slept:
            sleep(3600)
        note(self, text)
    p.active, w.fault = None, fault
    while p.active is None:
        w.sleep(0.1)
    p.active.note = late.__get__(p.active)
    w.join(p)
    line = next(x for x in p.said if REVOKED in x)
    at, said_at = (datetime.datetime.fromisoformat(x[:20]).timestamp() - T0 for x in (line.split("proven at ")[1], line))
    assert 0 <= slept[0] - at < 5 and said_at - slept[0] >= 199


def test_the_same_sleeping_grant_holds_nothing_up_while_the_watchdog_lives(w):
    w.there("arm", "watch")
    once(w, "create", BINDING, lambda p: w.wait(p, 500))
    grant = w.start("grant")
    w.sleep(10)
    p = w.run("stop")
    assert p.code == 0 and not grant.gone and w.t < 200
    assert w.run("back").code == 1                             # and the watchdog stays while the grant lives
    w.join(grant)
    assert grant.code == 2 and w.binding is None and w.run("back").code == 0 and w.shadow() == []


def test_stop_interrupted_and_typed_again_loses_nothing(w):
    w.there()
    p = w.start("stop")
    w.sleep(1.5)
    w.kill(p)
    w.sleep(1)
    assert w.run("stop").code == 0


def test_ctrl_c_is_an_answer_and_not_a_traceback(w):
    def ctrl_c(_p):
        raise KeyboardInterrupt
    w.there()
    once(w, "get", "/nodes", ctrl_c, command="stop")
    p = w.run("stop")
    assert p.code == 2 and "interrupted: type `stop` again" in said(p) and w.binding is None


def unsettled(w, seconds):
    """The longest time that the traffic observer (demand-v5, judge_scaled) sees the target's autoscaler in no settled mode:
    neither Recommend nor Active and scaling. After 300 s it stops the traffic."""
    end, since, worst = w.t + seconds, w.t, 0
    while w.t < end:
        w.sleep(5)
        scaling = next(c["status"] for c in w.pa["status"]["conditions"] if c["type"] == "ScalingActive")
        if [w.pa["spec"]["mode"], w.pa["status"]["mode"], scaling] in (
                ["Recommend", "Recommend", "False"], ["Active", "Active", "True"]):
            since = w.t
        worst = max(worst, w.t - since)
    return worst


@pytest.mark.parametrize("how", ["typed", "typed, no verified interval", "the watchdog, and watch after it", "a violation"])
def test_the_traffic_survives_the_end_of_the_permission_however_slow_the_person_is(w, how):
    """The operator is Active and wants another count all the time, and every write of it is refused from now on."""
    w.there()
    w.demand = lambda: w.random.randint(1, 11)
    w.sleep(60)
    assert w.target["spec"]["replicas"] != 12
    if how == "typed, no verified interval":
        replaced_node(w)
    if how.startswith("typed"):
        w.start("stop")
    elif how == "a violation":
        pa_changed(w, R, minReplicas=2)
    else:
        w.trigger["spec"]["holderIdentity"] = "triggered:deadline"
    before = w.t
    while not at_rest(w):
        w.sleep(1)
        assert w.t - before < 45                               # the reviewed count again, long before anything is proven
    assert unsettled(w, 1500) < 100 and w.binding is None and at_rest(w)               # 25 minutes, and nobody typed `back`


# --- back ------------------------------------------------------------------------------------------------------------

def test_back_puts_everything_away_and_the_guard_last(w):
    """And it is the one command of an ordinary end: it begins as `stop` does."""
    w.there()
    before, t = len(w.requests), w.t
    p = w.run("back")
    assert p.code == 0 and w.shadow() == [] and w.next()[0] is None and w.t - t < 150
    did = [(verb, path.rsplit("/", 1)[-1], path) for _, command, verb, path in w.requests[before:] if command == "back"]
    assert [d[:2] for d in did[:5]] == [("replace", TRIGGER), ("delete", T.PERMISSION), ("delete", T.PERMISSION),
                                        ("json_patch", N), ("json_patch", N)]
    assert did[5][:2] == ("delete", f"{T.PREFIX}-watchdog-act1") and "deployments" in did[5][2]
    assert did[-1][:2] == ("delete", TRIGGER) and len(did) == 14
    assert "BACK: Recommend, no permission, and no watchdog of act1 in prodcluster; c28-demo-pa-n has 12 replicas" in p.said[-1]
    assert w.obj("Deployment", R)["spec"]["replicas"] == 12


def test_back_takes_the_copy_of_the_record_away_when_everything_else_is_gone(w):
    w.there()
    w.ready_limit = 5
    assert w.run("back").code == 2 and os.path.exists(w.path + ".armed")
    w.ready_limit = None
    assert w.run("back").code == 0 and not os.path.exists(w.path + ".armed") and os.path.exists(w.path)


def test_back_waits_for_the_drain_interval_itself(w):
    """The watchdog alone ended it: the last write of the operator may still be on its way."""
    w.restarts, w.late = False, 1
    w.kill(w.there())
    w.demand = lambda: w.random.randint(1, 11)
    w.join(w.start("status"), 1)
    while w.binding is not None:
        w.sleep(5)
    t = w.t
    assert w.run("back").code == 0 and w.t - t > 90 and w.shadow() == []


@pytest.mark.parametrize("nth", range(1, 15))
@pytest.mark.parametrize("kind", ["died", "applied, died"])
def test_after_an_interruption_at_any_write_the_named_command_ends_in_shadow(w, nth, kind):
    w.there()
    unit = next(p for p in w.processes if p.command == "watch")
    w.restarts = False
    w.kill(unit)                                               # it would finish what is interrupted here
    left = [nth]

    def fault(p, verb, _path):
        left[0] -= p.command == "back" and verb not in ("get", "kubectl")
        return kind if left[0] == 0 and verb not in ("get", "kubectl") and p.command == "back" else None
    w.fault = fault
    assert w.run("back").code == "died"
    w.fault = lambda *_a: None
    if (nth, kind) != (1, "died"):                             # else nothing happened, and the period runs
        there = w.binding is not None
        assert w.next()[0] == ("stop" if there else "back" if w.shadow() else None)
    if w.shadow():
        assert w.run("back").code == 0
    assert w.shadow() == [] and w.next()[0] is None


def test_nothing_waits_for_a_mode_that_cannot_be_set(w):
    w.there()
    always(w, "json_patch", "predictiveautoscalers", 403)
    p = w.run("stop")                                          # the claim is true, and yet not everything is done
    assert p.code == 2 and REVOKED in p.said[-1] and "the mode is not Recommend yet: " in p.said[-1]
    p = w.run("back")
    assert p.code == 2 and "the watchdog stays until what is named above is done" in said(p) and w.trigger is not None
    assert w.pa["spec"]["mode"] == "Active" and w.target["spec"]["replicas"] == 12
    w.fault = lambda *_a: None
    assert w.run("back").code == 0 and w.shadow() == []


def elsewhere(w):
    """From now on another cluster answers at this address. The same objects are there, each with another UID. Returns the way
    back to the recorded one."""
    ours, w.pods = dict(w.objects), {}
    for o in AW.clone(list(ours.values())):
        o["metadata"]["uid"] = AW.uid(next(w.numbers))
        w.objects[o["kind"], o["metadata"].get("namespace"), o["metadata"]["name"]] = o
    theirs = AW.clone(w.objects)

    def again():
        w.objects.clear()
        w.objects.update(ours)
    return again, theirs


def clean(objects):
    """What a person sees of them: not the versions, and nothing of what a cluster does by itself."""
    return {k: {f: v for f, v in dict(o, uid=o["metadata"]["uid"]).items() if f not in ("metadata", "status")}
            for k, o in objects.items() if k[0] != "Pod"}


def without_a_period(w):
    """As elsewhere(), and nothing of a period was ever there. Returns the way back."""
    again, _theirs = elsewhere(w)
    for key in [k for k in w.objects if k[2].startswith(T.PREFIX) or k[2] == T.PERMISSION]:
        del w.objects[key]
    w.pa["spec"]["mode"], w.target["spec"]["replicas"] = "Recommend", 12
    return again


def test_a_pass_that_another_cluster_has_answered_in_part_is_no_look(w):
    """The recorded cluster answers the first question. Then the permission seems to be gone, in another cluster where there never was
    one. Nothing of that counts, and nothing is said about it."""
    alone(w, w.there())
    asked, said_by_then = [], []

    def fault(p, verb, path):
        if verb == "get" and path.endswith(PERMISSION) and not asked:
            asked.append(without_a_period(w))
        elif path == AW.WHICH and asked:
            asked.append(path)
            if len(asked) == 3:                                # the question after this pass was answered over there, too
                said_by_then.extend(p.said)
                asked[0]()
    w.fault = fault
    p = w.run("stop")
    assert said_by_then and not any("the permission is absent" in x for x in said_by_then), said(p)
    assert "the kubeconfig reaches another cluster" in said_by_then[-1] and p.code == 0 and w.binding is None, said(p)


@pytest.mark.parametrize("command", ["stop", "watch"])
def test_the_question_which_cluster_answers_costs_the_trigger_one_race(w, command):
    """The watchdog writes its Lease as well, here at every single moment at which the command asks that. The question is asked once
    before the Lease is replaced. If it were asked every time, no trigger would ever get through on a slow way."""
    unit = w.there()
    if command == "stop":
        alone(w, unit)
    else:
        w.frozen_until = w.t + 1e6
        w.binding["subjects"][0]["name"] = "somebody"
    done = []

    def fault(p, verb, path):
        if path == AW.WHICH and w.trigger:
            w.trigger["spec"]["renewTime"] = W.micro_time(AW.T0 + w.t)
            w.touch(w.trigger, False)
        done.extend([w.trigger["spec"]["holderIdentity"]] * (verb == "replace" and "trigger" in path))
    w.fault = fault
    if command == "stop":
        assert w.run("stop").code == 0
    else:
        w.join(unit, 1200)
        assert unit.code == 3, said(unit)
    assert len(done) == 2 and w.trigger["spec"]["holderIdentity"].startswith("triggered:"), done


@pytest.mark.parametrize("unread", [False, True])
def test_back_does_not_believe_another_cluster_that_something_is_gone(w, unread):
    """One request of it is answered by a cluster without any period, and so one Lease of the watchdog seems to be gone. The last
    look finds it, or cannot read it. Both times it is not back yet, and the next `back` is."""
    w.there()
    w.robbed, heartbeat, gone = True, X.path("Lease", CTL, f"{T.PREFIX}-heartbeat-act1"), []

    def fault(p, verb, path):
        if p.command != "back" or path != heartbeat or w.obj("Deployment", f"{T.PREFIX}-watchdog-act1", CTL):
            return None
        if not gone:
            gone.append(path)
            w.at(0, without_a_period(w))                       # it is over when the next request begins
            return None
        return 500 if unread else None
    w.fault = fault
    p = w.run("back")
    assert gone and p.code == 2 and not any("BACK:" in x for x in p.said), said(p)
    assert ("refused 500" if unread else "the heartbeat Lease is still there") in p.said[-1] and os.path.exists(w.path + ".armed"), said(p)
    w.fault = lambda *_a: None
    assert w.run("back").code == 0 and w.shadow() == []


def test_arm_names_the_wrong_clock_also_when_it_cannot_take_its_lease_back(w):
    w.ahead, made = 3600, []

    def fault(p, verb, path):
        if verb == "create" and path == X.path("Lease", CTL):
            made.append(path)
        elif path == AW.WHICH and made:
            elsewhere(w)
    w.fault = fault
    p = w.run("arm")
    assert made and p.code == 2 and "the API server's clock is not this host's" in p.said[-1], said(p)       # its Lease is still there


def test_back_deletes_nothing_in_another_cluster_that_answers_while_it_waits_for_the_pods(w):
    """It had proved that the permission was gone, and asked nobody again: it put away the watchdog of the other cluster and the
    copy of the record, ended with 0, and left its own watchdog behind."""
    w.there()
    w.ready_limit, w.robbed = 5, True
    p = w.run("back", limit=250)
    assert "waiting for 12 serving pods" in p.said[-1]
    ours = clean(w.objects)
    again, theirs = elsewhere(w)
    w.ready_limit = None
    w.join(p)
    assert p.code == 2 and "the kubeconfig reaches another cluster than the recorded one" in p.said[-1], said(p)
    assert clean(w.objects) == clean(theirs) and os.path.exists(w.path + ".armed")
    again()
    assert clean(w.objects) == ours and w.next()[0] == "back" and w.run("back").code == 0 and w.shadow() == []


def test_back_does_not_take_the_word_of_an_empty_cluster(w):
    """Nothing of the watchdog is there, so all of it seemed to be deleted."""
    w.there()
    w.ready_limit, w.robbed = 5, True
    p = w.run("back", limit=250)
    again, _ = elsewhere(w)
    for key in [k for k in w.objects if k[2].startswith(T.PREFIX)]:
        del w.objects[key]
    w.ready_limit = None
    w.join(p)
    assert p.code == 2 and "another cluster than the recorded one" in p.said[-1] and "BACK:" not in said(p), said(p)
    assert os.path.exists(w.path + ".armed")
    again()
    assert w.run("back").code == 0 and w.shadow() == []


STEPS = {"arm": (), "grant": ("arm", "watch"), "activate": ("arm", "watch", "grant"), "stop": None, "back": None, "watch": None}


@pytest.mark.parametrize("command", STEPS)
@pytest.mark.parametrize("returns", [False, True])
def test_whenever_another_cluster_begins_to_answer_nothing_is_changed_there(tmp_path, command, returns):
    """At every single request of every command, for good or for half a minute. A new object is bound to nothing: one may be
    made there in that very moment, and it permits nothing alone."""
    path, doc = AW.record(str(tmp_path))
    nth, ended = 0, False
    while not ended:
        nth += 1 if nth < 40 else 7
        w = AW.World(path, doc)
        w.quick, w.late, w.keep, w.robbed = True, 0, lambda *_a: None, True
        try:
            if STEPS[command] is None:                         # a whole period, and nobody but this command ends it
                alone(w, w.there())
            elif STEPS[command]:
                w.there(*STEPS[command])
            if command == "watch":
                w.trigger["spec"].update(holderIdentity="triggered:deadline")
            left, state = [nth], {}

            def fault(p, *_a, w=w, left=left, state=state):
                left[0] -= p.command == command
                if left[0] == 0 and not state:
                    w.operator_down, w.restarts = True, False
                    state["again"], state["theirs"] = elsewhere(w)
                    if returns:
                        w.at(30, state["again"])
            w.fault = fault
            p = w.start("watch") if command == "watch" else w.start(command)
            w.join(p, 1200)
            ended = not state
            if state:
                now = clean(w.objects) if not returns else None
                new = set(now or ()) - set(clean(state["theirs"]))
                assert not returns and len(new) <= (command in ("arm", "grant")) or returns, (nth, new, p.said)
                assert returns or {k: o for k, o in now.items() if k not in new} == clean(state["theirs"]), (nth, p.said)
                assert returns or not any("BACK:" in x or "ARMED" in x or "GRANTED" in x for x in p.said) or \
                    left[0] == 0 and p.gone, (nth, p.said)
            w.check()
        finally:
            w.close()
    assert nth > 20


def test_back_keeps_the_guard_until_every_pod_serves(w):
    w.there()
    w.run("stop")
    w.ready_limit = 5
    t = w.t
    p = w.run("back")
    assert p.code == 1 and "not every one of the 12 pods serves" in said(p) and w.trigger is not None and w.t - t > 900
    assert "waiting for 12 serving pods, 15 minutes at most" in said(p)
    w.ready_limit = None
    assert w.run("back").code == 0


@pytest.mark.parametrize("when", ["waits for the pods", "removes the guard"])
def test_back_is_not_done_when_somebody_makes_the_permission_again(w, when):
    alone(w, w.there())
    w.run("stop")
    w.ready_limit = 5 if when == "waits for the pods" else None

    def again(_p=None):
        w.revoked_at = None
        for o in w.permission:
            w.put(dict(AW.clone(o), metadata=dict(o["metadata"], creator=0, by_hand=True)))
    once(w, "delete", f"/{CTL}/deployments", again)
    p = w.run("back", limit=200)
    if when == "waits for the pods":
        assert "waiting for 12 serving pods" in p.said[-1]
        again()
        w.join(p)
        assert w.trigger is not None
    assert p.code != 0 and "the permission is there again" in said(p) and "BACK:" not in said(p)
    w.fault, w.ready_limit = lambda *_a: None, None
    assert w.run("back").code == 0 and w.shadow() == []


def test_an_operator_that_is_gone_does_not_hold_the_way_back_up(w):
    w.there()
    w.operator_down = True
    w.run("stop")
    t = w.t
    p = w.run("back")
    assert p.code == 0 and "the operator does not confirm Recommend. It cannot write" in said(p) and w.shadow() == []
    assert w.t - t < 90 + 300 + 120


def test_a_target_that_is_deleted_while_back_waits_for_its_pods(w):
    w.there()
    w.run("stop")
    w.ready_limit = 5
    w.at(200, lambda: w.objects.pop(("Deployment", NS, N)))
    p = w.run("back")
    assert p.code == 0 and "c28-demo-pa-n is gone or was replaced: its count is a person's decision" in p.said[-1]
    assert w.shadow() == [] and w.next()[0] is None


def test_the_count_of_a_replaced_target_is_a_persons_decision(w):
    w.there()
    replaced(w, "Deployment", N)
    dep_changed(w, N, replicas=7)
    w.sleep(200)
    p = w.run("back")
    assert p.code == 0 and "its count is a person's decision" in p.said[-1] and w.target["spec"]["replicas"] == 7
    assert w.pa["spec"]["mode"] == "Recommend" and w.shadow() == [] and w.next()[0] is None


def test_the_way_back_asks_nothing_about_the_copy_the_operator_or_another_helper(w):
    w.there()
    replaced(w, "Deployment", R)
    dep_changed(w, R, replicas=6)
    pa_changed(w, R, maxReplicas=20)
    operator_env(w)
    open(w.lock_file, "w").close()
    before = len(w.requests)
    assert w.run("stop").code == 0 and w.run("back").code == 0 and w.shadow() == []
    assert w.obj("Deployment", R)["spec"]["replicas"] == 6 and not [x for x in w.requests[before:] if x[3].endswith(R)]


def test_back_does_not_run_beside_a_command_that_could_grant(w):
    w.there("arm", "watch")
    once(w, "create", BINDING, "asleep")
    w.start("grant")
    w.sleep(5)
    refused(w, "back", "another arm, grant, activate or back is at work")
    refused(w, "back", f"Ctrl-Z counts too: `ss -xap | grep {AW.CLUSTER}` shows its PID")


def test_a_lock_directory_that_is_not_there_holds_up_nothing(w):
    """The first helper makes it. Without one there is no lock file, and the lock of the host needs no directory."""
    os.rmdir(os.path.dirname(w.lock_file))
    w.there()
    assert w.run("stop").code == 0 and w.run("back").code == 0 and w.shadow() == []


# --- the host --------------------------------------------------------------------------------------------------------

def test_after_a_restart_of_the_host_nothing_is_locked_and_the_period_goes_on_or_ends(w):
    w.there()
    w.reboot(back_in=100)                                      # shorter than three intervals
    w.sleep(300)
    assert w.binding is not None and any(p.unit and not p.gone for p in w.processes)
    w.reboot(back_in=400)
    w.sleep(600)
    assert w.binding is None and w.run("stop").code == 0 and w.run("back").code == 0 and w.shadow() == []


@pytest.mark.parametrize("command", ["arm", "grant", "activate"])
@pytest.mark.parametrize("at", [0.3, 1, 1.6, 2.2])
def test_a_restart_in_the_middle_of_a_command_leaves_a_clear_next_step(w, command, at):
    steps = ("arm", "watch", "grant", "activate")
    if command != "arm":
        w.there(*steps[:steps.index(command)])
    w.start(command)
    w.sleep(at)
    w.reboot(back_in=60)
    w.sleep(100)
    assert w.run("stop").code == 0
    while w.next()[0]:
        w.run(w.next()[0])
    assert w.shadow() == []


@pytest.mark.parametrize("lost, clean", [(2, True), (3, False)])
def test_a_look_bears_two_lost_answers(w, lost, clean):
    """It is 18 requests: on a way that loses one in fifty every third look would be none, and `watch` would end the period."""
    w.there()
    left = [lost]

    def fault(p, verb, path):
        left[0] -= p.command == "status" and verb == "get" and path.endswith((N, T.PERMISSION))
        return "lost" if left[0] >= 0 and p.command == "status" and path.endswith((N, T.PERMISSION)) else None
    w.fault = fault
    assert ("NOT READ" not in said(w.run("status"))) == clean


@pytest.mark.parametrize("late", [0, 30])
def test_a_watch_that_starts_while_arm_is_at_work_ends_nothing(w, late):
    """Its first look reads the guard's objects before they are made, and the watchdog's Lease when it has armed itself."""
    unit = []

    def fault(p, verb, path):
        if p.command == "arm" and verb == "create" and path.endswith(f"/{CTL}/deployments") and not unit:
            unit.append(w.start("watch", unit=True))
            while len(unit) < 2:                               # until that look has found no Deployment
                w.wait(p, 0.1)
        if p.command == "watch" and verb == "get" and path.endswith(f"/{NS}/rolebindings") and len(unit) == 1:
            unit.append(None)
            w.wait(p, late)
        return None
    w.fault = fault
    assert w.run("arm").code == 0
    w.sleep(60)
    assert w.armed and "THE PERIOD ENDS" not in "".join(said(p) for p in w.processes)


def test_arm_refuses_a_period_whose_end_could_not_be_proven(w):
    replaced_node(w)
    p = refused(w, "arm", "`stop` could not prove the end of this period, because how long an API server keeps a write that "
                          "it has let in is not verified: ")
    assert "the control-plane nodes are not the reviewed ones" in said(p) and not os.path.exists(w.path + ".armed")


@pytest.mark.parametrize("before", [None, b"the copy of an arm that was interrupted"])
def test_an_arm_that_is_refused_at_its_first_write_leaves_the_copy_of_the_record_as_it_was(w, before):
    if before:
        with open(w.path + ".armed", "wb") as fh:
            fh.write(before)
    once(w, "kubectl", "auth", lambda _p: open(w.lock_file, "w").close(), command="arm")
    refused(w, "arm", "the evaluation lock is taken: another helper is at work, or was interrupted")
    if before is None:
        assert not os.path.exists(w.path + ".armed")
    else:
        with open(w.path + ".armed", "rb") as fh:
            assert fh.read() == before


def test_a_full_disk_leaves_the_record_of_the_open_period_whole(w, monkeypatch):
    """The copy was opened for writing first, which empties it. `arm` said that nothing was changed, and from then on every
    command read the file that may already be the next record. (Somebody has deleted the watchdog by hand, and the copy is
    still there.)"""
    w.restarts = False
    w.kill(w.there("arm", "watch"))
    for key in [k for k in w.objects if k[2].startswith(T.PREFIX)]:
        del w.objects[key]
    w.sleep(10)
    with open(w.path + ".armed", "rb") as fh:
        before = fh.read()

    def full(_fd):
        raise OSError(28, "No space left on device")
    monkeypatch.setattr(A.os, "fsync", full)
    refused(w, "arm", "No space left on device")
    with open(w.path + ".armed", "rb") as fh:
        assert fh.read() == before != b""
    assert sorted(x for x in os.listdir(os.path.dirname(w.path)) if x.startswith("record.")) == ["record.json", "record.json.armed"]


@pytest.mark.parametrize("kind", ["lost", "applied, lost"])
def test_an_arm_whose_first_write_has_no_answer_keeps_the_copy_of_the_record(w, kind):
    """Something may be there now, and every other command has to read what this period began with."""
    w.fault = lambda p, verb, _path: kind if p.command == "arm" and verb == "create" else None
    assert w.run("arm").code == (2 if kind == "lost" else 0) and os.path.exists(w.path + ".armed")


@pytest.mark.parametrize("command", ["arm", "grant"])
@pytest.mark.parametrize("clock", [45, -45])
def test_a_watchdog_whose_age_cannot_be_told_counts_as_silent(w, command, clock):
    """This host's clock is before that of its node, or behind it. One that hangs passed as alive when it was behind."""
    if command == "grant":
        w.there("arm", "watch")
    w.clock = clock
    p = w.run(command)
    assert p.code == (2 if command == "arm" else 1) and w.binding is None, said(p)
    assert (OTHER_CLOCK if (command, clock) == ("arm", 45) else
            "the watchdog shows no sign of life (or its clock is not this host's)") in said(p), said(p)


HOLDER = """
import subprocess, sys, time
sys.path.insert(0, {staging!r})
import active as A
a = A.Active({record!r}, A.Api({{"path": "/k", "context": "c"}}))
with a.alone():
    subprocess.Popen(["sleep", "3"], pass_fds=a.api.fds, stdout=subprocess.DEVNULL)
    print("held", flush=True)
    time.sleep(60)
"""


def test_the_lock_is_free_when_the_last_process_that_could_write_is_gone(tmp_path):
    """Real processes: the command is killed, its kubectl lives on for a moment. Nothing is left to release."""
    _, doc = AW.record(str(tmp_path), cluster_uid=str(uuid.uuid4()))
    a = A.Active(doc, A.Api(doc["kubeconfig"]))
    script = HOLDER.format(staging=os.path.dirname(os.path.abspath(A.__file__)), record=doc)
    p = subprocess.Popen([sys.executable, "-B", "-c", script], stdout=subprocess.PIPE, text=True)
    assert p.stdout.readline() == "held\n"
    assert a.host_lock() is None
    p.send_signal(signal.SIGKILL)
    p.wait()
    assert a.host_lock() is None                               # the kubectl
    end = datetime.datetime.now() + datetime.timedelta(seconds=10)
    while (fd := a.host_lock()) is None:
        assert datetime.datetime.now() < end
        subprocess.run(["sleep", "0.2"])
    os.close(fd)
    assert os.listdir(os.path.dirname(AW.lock_of(doc))) == []


HELPER = """
import sys
sys.path.insert(0, {staging!r})
import execlib as X, procgroup
record = X.Record("/nowhere/record.json", {record!r})
with X.mutating(record, record.kube(object()), "release"):
    procgroup.run(["/usr/bin/sleep", "30"], env={{}}, cwd="/", deadline_s=60, pass_fds=(record.host_fd,),
                  record=lambda helm: print("held", helm["pid"], flush=True))
"""


@pytest.mark.parametrize("folder", ["locks", "another"])
def test_of_a_helper_and_a_command_only_one_is_at_work(tmp_path, folder):
    """Real processes, both ways round. The helper is killed and its Helm lives on (a sleep, started as release.py starts
    Helm): `arm` is refused until that has ended too, and what holds it up from then on is the lock file. Living processes
    exclude each other also when the helper was started with a record that names another folder for its lock file."""
    _, doc = AW.record(str(tmp_path), cluster_uid=str(uuid.uuid4()))      # its processes outlive the test before this one
    staging, said_ = os.path.dirname(os.path.abspath(A.__file__)), []
    helper = {"run_id": "c28-demo-1", "cluster_uid": doc["cluster_uid"], "evidence_dir": str(tmp_path / "helper"),
              "lock_dir": str(tmp_path / folder)}
    lock = C.lock_path(helper, X.LOCK_SCOPE)
    nobody = A.Api(doc["kubeconfig"], run=lambda *_a, **_k: pytest.fail("a refused command asked the cluster"))
    record, a = X.Record("/nowhere/record.json", helper), A.Active(doc, nobody, "arm", out=said_.append)

    def child(script, record):
        p = subprocess.Popen([sys.executable, "-B", "-c", script.format(staging=staging, record=record)],
                             stdout=subprocess.PIPE, text=True)
        word, *more = p.stdout.readline().split()
        assert word == "held"
        return p, more
    p, (helm,) = child(HELPER, helper)
    try:
        assert a.run() == 1 and "is at work, or a helper of the evaluation lock" in said_[-1] and "`stop` works" in said_[-1]
        end = datetime.datetime.now() + datetime.timedelta(seconds=10)
        while open(f"/proc/{helm}/comm").read() != "sleep\n":    # let through the gate
            assert datetime.datetime.now() < end
        p.kill()
        p.wait()
        assert open(f"/proc/{helm}/comm").read() == "sleep\n" and a.run() == 1 and "a Helm that outlived it" in said_[-1]
        with pytest.raises(X.StagingError, match=r"nothing was done: .* a Helm \(let it finish"):
            X.mutating(record, record.kube(object()), "release").__enter__()
    finally:
        p.kill()
        os.kill(int(helm), signal.SIGKILL)
    while (fd := a.host_lock()) is None:                       # the kernel ends it
        assert datetime.datetime.now() < end
    os.close(fd)
    os.unlink(lock)                                            # what is left of the two

    p, _ = child(HOLDER, doc)                                  # `with a.alone()`, and a kubectl that takes 3 seconds
    try:
        for _holder in ("the command", "its kubectl"):
            with pytest.raises(X.StagingError, match="nothing was done: .* what outlived one of these: .* or a kubectl"):
                X.mutating(record, record.kube(object()), "release").__enter__()
            assert not os.path.exists(lock) and not os.path.exists(helper["evidence_dir"])
            p.kill()
            p.wait()
    finally:
        p.kill()


def lock_taken(w):
    open(w.lock_file, "w").close()


@pytest.mark.parametrize("command", ["arm", "grant", "activate"])
def test_the_lock_file_is_looked_for_under_the_lock_of_the_host_and_again_before_the_first_write(w, monkeypatch, command):
    """A helper of an older checkout does not know that lock, and the proof takes minutes. A reader's lock file ends no
    period."""
    steps, real = ("arm", "watch", "grant", "activate"), AW.Process._host_lock
    if command != "arm":
        w.there(*steps[:steps.index(command)])
    monkeypatch.setattr(AW.Process, "_host_lock", lambda p: (real(p), lock_taken(w))[0])       # right after it was taken
    refused(w, command, "the evaluation lock is taken: another helper is at work, or was interrupted")
    monkeypatch.undo()
    os.unlink(w.lock_file)
    once(w, "kubectl", "auth", lambda _p: os.symlink("/nowhere", w.lock_file), command=command)       # later
    refused(w, command, "the evaluation lock is taken: another helper is at work, or was interrupted")
    os.unlink(w.lock_file)
    assert command == "arm" or w.armed
    assert w.run(command).code == 0


@pytest.mark.parametrize("command", ["arm", "grant", "activate"])
def test_a_lock_folder_that_cannot_be_looked_into_is_no_free_lock(w, monkeypatch, command):
    """A helper ran with sudo, and crashed."""
    steps, real = ("arm", "watch", "grant", "activate"), os.lstat
    if command != "arm":
        w.there(*steps[:steps.index(command)])

    def lstat(path, *a, **k):
        if path == w.lock_file:
            raise PermissionError(13, "Permission denied", path)
        return real(path, *a, **k)
    monkeypatch.setattr(A.os, "lstat", lstat)
    refused(w, command, "nobody can say whether the evaluation lock is taken: [Errno 13] Permission denied")
    monkeypatch.undo()
    assert w.run(command).code == 0


@pytest.mark.parametrize("command", ["arm", "grant"])
def test_a_lock_file_that_appears_after_the_first_write_ends_nothing(w, command):
    """The trigger Lease is there by then, and release.py refuses for that. Half of an `arm` helps nobody."""
    w.there("arm", "watch") if command == "grant" else None
    once(w, "create", "/", lambda _p: lock_taken(w), command=command)
    assert w.run(command).code == 0 and w.armed and bool(w.binding) == (command == "grant")


def test_a_lock_file_holds_up_no_stop_inside_a_command(w):
    """`activate` fails before its first write. So that is a write of its `stop`: the count, because others did the rest."""
    w.restarts = False
    w.kill(w.there("arm", "watch", "grant"))

    def trouble(_p):
        lock_taken(w)
        for kind in ("RoleBinding", "Role"):
            del w.objects[kind, NS, T.PERMISSION]
        w.trigger["spec"]["holderIdentity"] = "triggered:somebody"
        dep_changed(w, N, replicas=5)
    once(w, "kubectl", "get roles", trouble)
    before = len(w.requests)
    p = w.run("activate")
    assert p.code == 2 and REVOKED in said(p) and at_rest(w) and "evaluation lock" not in said(p), said(p)
    assert [r[2] for r in w.requests[before:]] == ["json_patch"]


# --- the program -----------------------------------------------------------------------------------------------------

def test_main_prints_the_record_and_the_cluster_and_keeps_every_line(tmp_path, capsys):
    path, doc = AW.record(str(tmp_path))
    w = AW.World(path, doc)
    clocks = {"now": lambda: T0 + w.t, "mono": lambda: w.t, "sleep": lambda s: None}

    class Direct(AW.Client):
        def __init__(self, _kubeconfig):
            super().__init__(w.driver)
    w.driver.__dict__.update(command="typed", child_until=0, holds=False, read=None, began=0)
    with open(path, "rb") as fh:
        sha = hashlib.sha256(fh.read()).hexdigest()
    assert A.main(["--record", path, "status"], api=Direct, **clocks) == 0
    out = capsys.readouterr().out
    assert f"status: record {path} sha256 {sha}, cluster prodcluster" in out and "next        nothing. A new period" in out
    assert A.main(["--record", path, "grant"], api=Direct, **clocks) == 1
    assert "REFUSED, nothing was changed" in capsys.readouterr().out
    with open(os.path.join(doc["evidence_dir"], "active.jsonl")) as fh:
        lines = [json.loads(line) for line in fh]
    assert [x["command"] for x in lines] == ["status", "grant", "grant"] and all(x["at"] and x["pid"] for x in lines)
    os.rename(path, path + ".armed")
    assert A.main(["--record", path, "status"], api=Direct, **clocks) == 0
    assert f"status: record {path}.armed sha256 {sha}, cluster prodcluster" in capsys.readouterr().out


def test_only_stop_offers_the_command_that_ends_the_period(tmp_path, capsys):
    """A mistyped path and `status`: nobody may be led to delete the permission of a period that runs well."""
    for command in ("status", "arm", "watch", "grant", "activate", "stop", "back"):
        assert A.main(["--record", str(tmp_path / "recrod.json"), command]) == 1
        out = capsys.readouterr().out
        assert "REFUSED, nothing was changed: the record cannot be used" in out and "recrod.json" in out
        assert ("By hand, which ends the period: kubectl --context prodcluster -n demo delete rolebinding pa-demo-active"
                in out) == (command == "stop")
    assert A.BY_HAND in A.__doc__


def test_help_is_the_operators_page(capsys):
    with pytest.raises(SystemExit) as e:
        A.main(["--help"])
    assert e.value.code == 0 and A.__doc__.strip() in capsys.readouterr().out
    assert f"{A.BY_HAND}\n  kubectl --context prodcluster -n demo scale deployment {N} --replicas 12\n" in A.__doc__


@pytest.mark.parametrize("reader", ["is gone", "is a full disk", "reads"])
def test_the_exit_status_is_the_commands_whoever_reads_it(tmp_path, reader):
    """Real processes. Python itself ends with 120 when its last lines cannot be written."""
    r, wr = os.pipe()
    out = open("/dev/full", "w") if reader == "is a full disk" else os.fdopen(wr, "w")
    if reader == "is gone":
        os.close(r)
    p = subprocess.run([sys.executable, "-B", A.__file__, "--record", str(tmp_path / "x.json"), "status"], stdout=out)
    assert p.returncode == 1


def test_a_line_is_seen_at_once_through_a_pipe_and_a_reader_that_is_gone_stops_nothing(tmp_path, monkeypatch):
    class Gone(io.StringIO):
        def flush(self):
            raise BrokenPipeError
    a = A.Active(AW.record(str(tmp_path))[1], None, "stop")
    out = io.TextIOWrapper(io.BytesIO())                       # it holds lines back, as stdout does in `stop | tee`
    monkeypatch.setattr(sys, "stdout", out)
    a.note("the permission is absent")
    assert b"the permission is absent" in out.buffer.getvalue()
    monkeypatch.setattr(sys, "stdout", Gone())                 # `grant | head`: the proof and its `stop` still follow
    a.note("and goes on")
    with open(os.path.join(a.r["evidence_dir"], "active.jsonl")) as fh:
        assert "and goes on" in fh.read()


def test_evidence_that_cannot_be_written_stops_nothing(w):
    w.there()
    w.doc = dict(w.doc, evidence_dir="/nowhere/at/all")
    p = w.run("stop")
    assert p.code == 0 and "not in the evidence (active.jsonl): FileNotFoundError" in said(p)
