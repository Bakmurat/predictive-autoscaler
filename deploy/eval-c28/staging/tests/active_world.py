"""A cluster and a host in one process, for active.py: objects with resourceVersions, an RBAC evaluator, one simulated
clock, the REAL transition_watchdog.Watchdog run from the Deployment that was created for it, an operator whose admitted
writes can land up to a minute later, and commands that are processes: each runs in its own thread, exactly one of them at
a time, and the clock moves only when one of them waits. So `watch` really runs beside `grant`, and any of them can be
killed, put to sleep or cut off between two requests.

Every request of a command passes World.request, which is where a fault is injected (World.fault). The invariants are
checked here, at every request and every write, whatever the test is about: `first_invariant` (no write of the mode or
of the permission, its Role included, unless the last thing this process read was the trigger Lease, armed and freshly
renewed, and unless it has read all of the guard since its proof and since its last write, and found it whole; and never
beside a watchdog that would end the period nine days after the first of its objects was made, or later), `apply` (no
command changes or deletes anything in another cluster, and a `watch` nothing in another period than its own), `changed`
and `unguarded` (a permission that this program made has a watchdog, until somebody else takes that away), `_pod` (the
watchdog never goes on after an interval without a sign), `heard` and `_must_be_gone` (at "PERMISSION REVOKED" the
operator may write nothing, and no write that was let in can still be on its way; afterwards nothing older brings the
permission back for longer than the watchdog needs, and no write of the operator lands). A binding without its Role is no
permission."""
import datetime
import hashlib
import functools
import heapq
import itertools
import json
import os
import random
import sys
import threading
import types

import active as A
import common_records as C
import execlib as X
import transition_objects as T
import transition_watchdog as W
from fakes import CLUSTER

CTL, NS = "pa-eval-system", "demo"
FULL = "pa-eval-predictive-autoscaler"
OP, N, R = f"{FULL}-operator", "c28-demo-pa-n", "c28-demo-pa-r"
T0 = datetime.datetime(2027, 1, 1, 1, 40, tzinfo=datetime.timezone.utc).timestamp()     # a quiet hour of SCHEDULE
RBAC = "rbac.authorization.k8s.io"
DIGEST = "sha256:" + "a" * 64
OPERATOR_RULES = [
    {"apiGroups": ["autoscaling.devkuban.com"], "resources": ["predictiveautoscalers/status"],
     "verbs": ["get", "update", "patch"]},
    {"apiGroups": ["apps"], "resources": ["deployments/scale"], "verbs": ["get"]},
    {"apiGroups": ["", "events.k8s.io"], "resources": ["events"], "verbs": ["create", "patch"]}]
SETTINGS = {"minReplicas": 1, "maxReplicas": 12, "targetDeployment": {"namespace": NS}}
PROGRAMS = ("active.py", T.SCRIPT_KEY)                     # the record names at least these


def uid(n):
    return f"{n:08x}-0000-4000-8000-{n:012x}"


def record(home, **change):
    """A complete record, its three pinned files and its evidence directory below `home`. Returns (path, document)."""
    os.makedirs(os.path.join(home, "evidence"), exist_ok=True)
    os.makedirs(os.path.join(home, "locks"), exist_ok=True)
    quiet, busy = [100] * 360, [900] * 360                 # 00:00-06:00 and 12:00-18:00 are quiet
    cluster = change.get("cluster_uid", CLUSTER)
    files = {"rules.json": OPERATOR_RULES, "schedule.json": {
        "origin_ms": int(T0 // 86400 * 86400 * 1000), "per_minute_days": [quiet + busy + quiet + busy] * 28},
        "evaluation.json": {"run_id": "c28-demo-1", "cluster_uid": cluster, "lock_dir": os.path.join(home, "locks")}}
    pins = {}
    for name, content in files.items():
        data = json.dumps(content).encode()
        with open(os.path.join(home, name), "wb") as fh:
            fh.write(data)
        pins[name] = {"path": os.path.join(home, name), "sha256": hashlib.sha256(data).hexdigest()}
    doc = {"run_id": "c28-demo-1", "activation": "act1", "evidence_dir": os.path.join(home, "evidence"),
           "evaluation_record": pins["evaluation.json"], "cluster_uid": cluster,
           "kubeconfig": {"path": "/nowhere/eval.kubeconfig", "context": "prodcluster"}, "control_namespace": CTL,
           "target_namespace": NS, "operator": {"deployment": OP, "service_account": OP}, "count": 12,
           "bounds": {"min": 1, "max": 12}, "decision_interval_seconds": 60, "reserved_nodes": ["worker-w", "worker-s"],
           "target": {"name": N, "uid": uid(1), "autoscaler_uid": uid(3), "settings_sha256": A.settings_sha256(spec(N))},
           "copy": {"name": R, "uid": uid(2), "autoscaler_uid": uid(4), "settings_sha256": A.settings_sha256(spec(R))},
           "watchdog_image": f"harbor.example/statistical@{DIGEST}", "operator_rules": pins["rules.json"],
           "schedule": pins["schedule.json"], "programs": {
               name: C.sha256_file(os.path.join(os.path.dirname(os.path.abspath(A.__file__)), name)) for name in PROGRAMS},
           "apiserver": {
               "control_plane_nodes": [{"name": "cp-1", "uid": uid(9)}],
               "defaults": {DIGEST: {"seconds": 60, "version": "v1.35.9", "reference": "kube-apiserver --help"}}}}
    doc.update(change)
    path = os.path.join(home, "record.json")
    with open(path, "w") as fh:
        json.dump(doc, fh)
    return path, doc


def lock_of(doc):
    """The helpers' lock file, from their own record."""
    with open(doc["evaluation_record"]["path"]) as fh:
        return C.lock_path(json.load(fh), X.LOCK_SCOPE)


def spec(name, mode="Recommend"):
    return {**SETTINGS, "targetDeployment": {"namespace": NS, "name": name}, "mode": mode}


def objects():
    """The installation after release revision 3: the allowlist entry, no permission, both autoscalers Recommend."""
    def meta(name, namespace=None, number=0, **labels):
        return {"name": name, **({"namespace": namespace} if namespace else {}), "uid": uid(number), "labels": labels,
                "generation": 1}

    def dep(name, namespace, number, count, pod):
        return {"kind": "Deployment", "metadata": meta(name, namespace, number),
                "spec": {"replicas": count, "template": {"spec": pod}}}
    out = [{"kind": "Namespace", "metadata": dict(meta("kube-system"), uid=CLUSTER)},
           {"kind": "Node", "metadata": meta("cp-1", None, 9, **{A.CONTROL_PLANE: "true"})},
           {"kind": "Pod", "metadata": meta("kube-apiserver-cp-1", "kube-system", 10, component="kube-apiserver"),
            "spec": {"nodeName": "cp-1", "containers": [
                {"name": "kube-apiserver", "image": "x", "command": ["kube-apiserver"]}]},
            "status": {"phase": "Running", "containerStatuses": [{
                "name": "kube-apiserver", "ready": True, "restartCount": 0, "imageID": f"x@{DIGEST}", "containerID": "c://1",
                "state": {"running": {"startedAt": "2026-12-01T00:00:00Z"}}}]}},
           dep(OP, CTL, 5, 1, {"serviceAccountName": OP, "containers": [{"name": "operator", "env": [
               {"name": "ML_API_URL", "value": "https://f"}, {"name": A.ALLOWLIST, "value": f"{NS}/{N}={uid(1)}"}]}]})]
    for name, number in ((N, 1), (R, 2)):
        out += [dep(name, NS, number, 12, {"containers": [{"name": "c"}]}),
                {"kind": "PredictiveAutoscaler", "metadata": meta(name, NS, number + 2), "spec": spec(name)}]
    me = [{"kind": "ServiceAccount", "name": OP, "namespace": CTL}]
    out += [{"kind": "ClusterRole", "metadata": meta(f"{OP}-write", None, 11), "rules": OPERATOR_RULES},
            {"kind": "RoleBinding", "metadata": meta(f"{OP}-write", NS, 12), "subjects": me,
             "roleRef": {"apiGroup": RBAC, "kind": "ClusterRole", "name": f"{OP}-write"}},
            {"kind": "ClusterRole", "metadata": meta("system:basic-user", None, 13), "rules": A.P.SELF_REVIEWS},
            {"kind": "ClusterRoleBinding", "metadata": meta("system:basic-user", None, 14),
             "roleRef": {"apiGroup": RBAC, "kind": "ClusterRole", "name": "system:basic-user"},
             "subjects": [{"apiGroup": RBAC, "kind": "Group", "name": "system:authenticated"}]}]
    return out


# What a cluster adds to a pod that has nothing of its own to say about it (read from pods of prod).
ADMITTED = {"nodeName": "worker-other", "priority": 0, "preemptionPolicy": "PreemptLowerPriority", "tolerations": [
    {"key": f"node.kubernetes.io/{k}", "operator": "Exists", "effect": "NoExecute", "tolerationSeconds": 300}
    for k in ("not-ready", "unreachable")]}


class Died(BaseException):
    """The process was killed. Nothing it does afterwards reaches anything."""


class Broken(AssertionError):
    """An invariant does not hold."""


class Process:
    """A command, or `watch` under systemd: a thread that runs only while it holds the baton."""

    def __init__(self, world, command, args, unit=False):
        self.world, self.command, self.args, self.unit = world, command, args, unit
        self.baton, self.dead, self.code, self.said, self.read = threading.Semaphore(0), False, None, [], None
        self.fresh, self.period = {}, None                 # what it has read since its last proof and its last write; see apply
        self.began, self.holds, self.child_until, self.waiter = world.t, False, 0.0, None
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _run(self):
        self.baton.acquire()
        w = self.world
        a = A.Active(w.doc, Client(self), self.command, now=lambda: T0 + w.t + w.clock, mono=lambda: w.t,
                     sleep=lambda s: w.wait(self, s), out=self._say)
        a.host_lock, a.release = self._host_lock, self._release
        a.keep = w.keep if w.keep else a.keep
        self.active = a
        try:
            code = a.run(**self.args)
            self.code = "died" if self.dead else code
        except Died:
            self.code = "died"
        except BaseException as e:                         # a bug here: seen by the test, never swallowed
            w.broken = w.broken or e
            self.code = "crashed"
        w.ended(self)

    def _say(self, text):
        if not self.dead:
            self.said.append(text)
            self.world.heard(self, text)

    # the lock of the host: free when the process and its last kubectl are gone
    def _host_lock(self):
        w = self.world
        if any(p.holds and (not p.gone or w.t < p.child_until) and p is not self for p in w.processes):
            return None
        self.holds = True
        return -1

    def _release(self, _fd):
        self.holds = False

    gone = property(lambda self: self.code is not None)


class Client:
    """What active.Api is to a real cluster: every call is one request of this process."""
    fds = ()

    def __init__(self, process):
        self.p = process

    def get(self, path):
        return self.p.world.request(self.p, "get", path)

    def create(self, path, body):
        return self.p.world.request(self.p, "create", path, body)

    def replace(self, path, body):
        return self.p.world.request(self.p, "replace", path, body)

    def delete(self, path, uid_):
        return self.p.world.request(self.p, "delete", path, uid_)

    def refusal(self, path, uid_, who):
        try:
            return self.p.world.request(self.p, "refusal", path + DRY_RUN, uid_, who)
        except C.ApiError as e:                            # as active.Api takes it
            if e.status in (400, 403, 422):
                return C._STATUS[e.status]
            raise

    def json_patch(self, path, ops):
        return self.p.world.request(self.p, "json_patch", path, ops)

    def kubectl(self, args):
        try:
            return self.p.world.request(self.p, "kubectl", " ".join(args), args)
        except C.ApiError:
            return 1, ""


class PodApi:
    """The watchdog's own four calls, allowed as far as the live Roles allow them. It runs inside one instant."""

    def __init__(self, world, sa):
        self.w, self.sa = world, sa

    def _do(self, verb, kind, ns, name, *args):
        w, (group, plural) = self.w, {
            "Lease": ("coordination.k8s.io", "leases"), "RoleBinding": (RBAC, "rolebindings")}[kind]
        if w.t < w.away_until or w.chance(w.pod_faults):
            raise W.ApiError(f"{verb} {name}: timeout")
        if ("ServiceAccount", self.sa[0], self.sa[1]) not in w.objects:
            raise W.ApiError("HTTP 401")
        if not w.allowed(*self.sa, {"replace": "update"}.get(verb, verb), group, plural, name, ns):
            raise W.ApiError("HTTP 403")
        if verb == "delete" and (w.policy or w.t < w.hook_down_until):
            raise W.ApiError("HTTP 422" if w.policy else "HTTP 500")
        try:
            return w.apply("watchdog", verb, X.path(kind, ns, name), *args)
        except C.ApiError as e:
            raise (W.Conflict if e.status == 409 else W.ApiError)(str(e)) from None

    def get_lease(self, ns, name):
        return self._do("get", "Lease", ns, name)

    def update_lease(self, ns, name, obj):
        return self._do("replace", "Lease", ns, name, obj)

    def get_binding(self, ns, name):
        return self._do("get", "RoleBinding", ns, name)

    def delete_binding(self, ns, name, uid_):
        self._do("delete", "RoleBinding", ns, name, uid_)


KINDS = {X.table(X.KIND_KEY[k])[:2]: k for k in ("Namespace", "Node", "Pod", "Deployment", "PredictiveAutoscaler", "Lease",
                                                 "RoleBinding", "Role", "ServiceAccount", "ConfigMap")}


@functools.lru_cache(None)
def where(path):
    """(kind, namespace, name) of an API path."""
    parts = path.strip("/").split("/")
    n = 2 if parts[0] == "api" else 3
    prefix, rest = "/" + "/".join(parts[:n]), parts[n:]
    ns = None
    if rest[0] == "namespaces" and len(rest) > 2:
        ns, rest = rest[1], rest[2:]
    return KINDS[prefix, rest[0]], ns, rest[1] if len(rest) > 1 else None


DELETE = " ".join(["auth can-i delete", f"rolebindings.{RBAC}/{T.PERMISSION} -n {NS}",        # may the watchdog do that?
                   f"--as=system:serviceaccount:{CTL}:{T.PREFIX}-watchdog-act1",
                   *(f"--as-group={g}" for g in A.P.groups_of(CTL))])
READS, DRY_RUN, WHICH = ("get", "kubectl", "refusal"), "?dryRun=All", X.path("Namespace", None, "kube-system")
TAKE = X.path("RoleBinding", NS, T.PERMISSION) + DRY_RUN    # and would its deletion go through?
CRASHES = []                                               # what active.py did not expect, in any run of this process
A.traceback = types.SimpleNamespace(print_exc=lambda: CRASHES.append(sys.exc_info()[1]))


class World:
    """seed: the source of every latency and random fault. fault(process, verb, path) -> None or a fault's name."""

    def __init__(self, path, doc, seed=0):
        CRASHES.clear()
        self.path, self.doc, self.random = path, A.load(path, "arm")[0], random.Random(seed)
        self.t, self.numbers, self.events, self.objects = 0.0, itertools.count(100), [], {}
        self.processes, self.broken, self.requests = [], None, []
        self.away_until, self.pod_faults, self.fault, self.quick, self.late = 0.0, 0.0, lambda *_a: None, False, 0.1
        self.ahead, self.ready_after = 0, 0                # seconds: the API server's clock; the kubelet's word on a new pod
        self.revoked_at, self.restarts, self.keep, self.demand = None, True, None, lambda: 4
        self.pods, self.operator_down, self.confirming, self.no_pods, self.landed = {}, False, True, False, []
        self.ready_limit, self.claims, self.foreign_at, self.robbed = None, 0, -100.0, False
        self.starts = {}                                   # how often a pod's program was refused by the command that starts it
        self.server, self.keeps, self.lands_until = 0, 60, 0.0     # so long it keeps a request; and the last of them lands
        self.frozen_until, self.made = 0.0, {}             # the watchdog's process stands still; its objects as `arm` made them
        self.first = 0.0                                   # and when the first of them was made: before it there was none
        self.clock, self.ask = 0.0, None                   # this host's clock is ahead by; seconds of a question
        self.telemetry, self.conflict = "True", "False"    # what the operator finds: TelemetryAvailable, ConflictDetected
        self.policy = ""                                   # who refuses a deletion by a ServiceAccount, whatever its rights are
        self.hook_down_until = 0.0                         # a webhook that every deletion and every patch has to pass is down
        self.permission = T.permission(doc["run_id"], NS, N, CTL, OP, doc["activation"])
        for o in objects():
            self.put(o)
        self.driver = Process.__new__(Process)             # the test itself: it types, and waits
        self.driver.__dict__.update(world=self, baton=threading.Semaphore(0), dead=False, waiter=None, code=None, fresh={})
        self.at(0.0, self._operate)

    # --- the objects ---

    def let_go(self, kind, ns, name):
        """Somebody takes the finalizers of an object away: a deletion that waited for that is done."""
        o = self.objects.get((kind, ns, name))
        if o:
            o["metadata"].pop("finalizers", None)
            if o["metadata"].get("deletionTimestamp"):
                del self.objects[kind, ns, name]
                self.made.pop(X.path(kind, ns, name), None)
                self.unguarded(o)

    def put(self, o):
        m = o["metadata"]
        m.setdefault("uid", uid(next(self.numbers)))
        m["resourceVersion"] = str(next(self.numbers))
        self.objects[o["kind"], m.get("namespace"), m["name"]] = o
        return o

    def obj(self, kind, name, ns=NS):
        return self.objects.get((kind, ns, name))

    binding = property(lambda self: self.obj("RoleBinding", T.PERMISSION))
    permitted = property(lambda self: self.binding is not None and self.obj("Role", T.PERMISSION) is not None)
    trigger = property(lambda self: self.obj("Lease", f"{T.PREFIX}-trigger-act1", CTL))
    target = property(lambda self: self.obj("Deployment", N))
    pa = property(lambda self: self.obj("PredictiveAutoscaler", N))
    armed = property(lambda self: bool(self.trigger) and self.trigger["spec"]["holderIdentity"].startswith("armed:"))
    lock_file = property(lambda self: lock_of(self.doc))

    def touch(self, o, spec_changed=True):
        o["metadata"]["resourceVersion"] = str(next(self.numbers))
        if spec_changed:
            o["metadata"]["generation"] = o["metadata"].get("generation", 1) + 1

    def rbac(self):
        return [o for (kind, _, _), o in self.objects.items()
                if kind in ("Role", "RoleBinding", "ClusterRole", "ClusterRoleBinding")]

    def roles(self, sa_ns, sa, ns):
        """The roles that reach a ServiceAccount in a namespace (None: cluster-wide); None for one that does not exist."""
        groups = {"system:serviceaccounts", f"system:serviceaccounts:{sa_ns}", "system:authenticated"}
        for (kind, bns, _), b in self.objects.items():
            if kind not in ("RoleBinding", "ClusterRoleBinding") or (kind == "RoleBinding" and bns != ns):
                continue
            if any((s["kind"], s["name"], s.get("namespace")) == ("ServiceAccount", sa, sa_ns) or
                   s["kind"] == "Group" and s["name"] in groups for s in b["subjects"]):
                ref = b["roleRef"]
                yield self.objects.get((ref["kind"], bns if ref["kind"] == "Role" else None, ref["name"]))

    def allowed(self, sa_ns, sa, verb, group, resource, name, ns):
        """The authorizer: ns None is a cluster-wide question."""
        return any({group, "*"} & set(r["apiGroups"]) and {resource, "*"} & set(r["resources"]) and {verb, "*"} & set(r["verbs"])
                   and (not r.get("resourceNames") or name in r["resourceNames"])
                   for role in self.roles(sa_ns, sa, ns) for r in (role or {}).get("rules") or [])

    def apply(self, who, verb, path, *args):
        """What the API server does with a request that arrived. A `watch` guards the period whose trigger Lease it saw first."""
        lease, cluster = self.trigger, self.obj("Namespace", "kube-system", None)["metadata"]["uid"]
        out = self._apply(who, verb, path, *args)
        if getattr(who, "command", "") == "watch":
            if verb == "get" and path == X.path("Lease", CTL, f"{T.PREFIX}-trigger-act1") and out:
                who.period = who.period or out["metadata"]["uid"]
            theirs = [k for k in self.objects if k[0] == "Lease" and k[2].startswith(f"{T.PREFIX}-trigger-") and k[2][-5:] != "-act1"]
            if verb not in READS and (theirs and not lease or lease and who.period not in (None, lease["metadata"]["uid"])):
                self.fail(f"a `watch` wrote {verb} {path} into another period than its own")
        if verb not in (*READS, "create") and isinstance(who, Process) and cluster != self.doc["cluster_uid"]:
            self.fail(f"{who.command} wrote {verb} {path} into another cluster")
        return out

    def _apply(self, who, verb, path, *args):
        kind, ns, name = where(path)
        if name is None and verb == "get":
            return {"items": [clone(o) for (k, n, _), o in self.objects.items() if k == kind and ns in (None, n)]}
        key = (kind, ns, name if verb != "create" else args[0]["metadata"]["name"])
        live = self.objects.get(key)
        if verb == "create":
            if live is not None:
                raise C.ApiError("already exists", 409)
            o = clone(args[0])
            if key[2].startswith(T.PREFIX) and not any(k[2].startswith(T.PREFIX) and k[0] != "Pod" for k in self.objects):
                self.first = self.t
            o["metadata"].update(creator=who.began, generation=1, creationTimestamp=C.utc_now(lambda: T0 + self.t + self.ahead))
            self.put(o)
            if key[2].startswith(T.PREFIX):
                self.made[X.path(*key)] = clone(o)
            self.changed(kind, o)
            return clone(o)
        if live is None:
            if verb == "get":
                return None
            raise C.NotFound("not found", 404)
        if verb == "get":
            return clone(live)
        if verb == "delete":
            if live["metadata"]["uid"] != args[0]:
                raise C.ApiError("conflict", 409)
            if live["metadata"].get("finalizers"):         # it stays, and what it permits stays permitted
                live["metadata"].setdefault("deletionTimestamp", C.utc_now(lambda: T0 + self.t))
                self.touch(live, False)
                return clone(live)
            del self.objects[key]
            self.made.pop(path, None)
            self.unguarded(live)
            return {}
        if verb == "replace":
            if any(args[0]["metadata"][k] != live["metadata"][k] for k in ("resourceVersion", "uid")):
                raise C.ApiError("conflict", 409)
            new = clone(args[0])
            if new["metadata"].get("creationTimestamp") != live["metadata"].get("creationTimestamp"):
                raise C.ApiError("invalid", 422)
            self.objects[key] = new
            self.touch(new, False)
            return clone(new)
        new = clone(live)
        for op in args[0]:
            *parents, last = op["path"].strip("/").split("/")
            at = new
            for part in parents:
                at = at[part]
            if op["op"] == "test" and at.get(last) != op["value"]:
                raise C.ApiError("invalid", 422)
            if op["op"] == "replace":
                at[last] = op["value"]
        if key == ("PredictiveAutoscaler", NS, N) and new["spec"]["mode"] == "Active" != live["spec"]["mode"]:
            if A.settings_sha256(new["spec"]) != self.doc["target"]["settings_sha256"]:
                self.fail("settings that nobody has reviewed were made Active")
            if [A.condition(live, k)[0] for k in ("TelemetryAvailable", "ConflictDetected")] != ["True", "False"]:
                self.fail("the mode was made Active while the autoscaler itself says that the operator does not decide")
        self.objects[key] = new
        self.touch(new)
        self.changed(kind, new)
        return clone(new)

    def changed(self, kind, o):
        """What a cluster does by itself after a write; and the second invariant, when the binding appears."""
        m = o["metadata"]
        if kind == "Deployment" and m["name"].startswith(T.PREFIX):
            self.at(self.random.uniform(3, 20), lambda: self._pod(m["name"], m["uid"]))
        if kind == "Deployment" and m["namespace"] == NS:
            self.serve()
        if kind == "RoleBinding" and m["name"] == T.PERMISSION:
            self.at(60, lambda: self.unguarded(o))
            if self.revoked_at is not None and ("by_hand" in m or m["creator"] > self.revoked_at):
                self.revoked_at = None                     # somebody made it, or a new period was typed, after that claim
            elif self.revoked_at is not None:
                self.at(20, lambda: self._must_be_gone(m["uid"]))

    def unguarded(self, o):
        """`o`: an object that was deleted just now, or a permission made a minute ago."""
        there = all(k in self.objects for k in (("Lease", CTL, f"{T.PREFIX}-trigger-act1"),
                                                ("Deployment", CTL, f"{T.PREFIX}-watchdog-act1")))
        if self.permitted and not there and not self.robbed and "by_hand" not in self.binding["metadata"] and (
                self.binding is o or o["metadata"]["name"].startswith(T.PREFIX)):
            self.fail(f"the permission is there and its watchdog is not ({o['kind']}/{o['metadata']['name']})")

    def _must_be_gone(self, u):
        until = max(self.away_until, self.hook_down_until) + 20
        if self.t < until or self.policy:
            self.at(max(20, until - self.t), lambda: self._must_be_gone(u))
        elif self.permitted and self.binding["metadata"]["uid"] == u:
            self.fail('the permission is there again, unguarded, after "PERMISSION REVOKED", or after "BACK"')

    def fail(self, text):
        self.broken = self.broken or Broken(f"at {self.t:.0f} s: {text}")

    def serve(self):
        for (kind, ns, _), dep in self.objects.items():
            if kind == "Deployment":
                want = dep["spec"]["replicas"]
                there = want if self.ready_limit is None else min(want, self.ready_limit)
                dep["status"] = {"observedGeneration": dep["metadata"]["generation"], "replicas": want,
                                 "updatedReplicas": want, "readyReplicas": there, "availableReplicas": there}

    # --- what runs in the cluster ---

    def _operate(self):
        """The operator, every 15 s: a status for the current spec, and in Active the count it wants. A write that is
        refused is no scaling (its retryFailedWrite)."""
        self.at(15, self._operate)
        self.serve()
        op = self.obj("Deployment", OP, CTL)
        if self.operator_down or op is None or self.t < self.away_until:
            return
        entry = [e["value"] for e in op["spec"]["template"]["spec"]["containers"][0]["env"] if e["name"] == A.ALLOWLIST]
        for name in (N, R):
            pa, dep = self.obj("PredictiveAutoscaler", name), self.obj("Deployment", name)
            if pa is None or dep is None:
                continue
            m, active = dep["metadata"], pa["spec"]["mode"] == "Active"
            may = entry == [f"{NS}/{name}={m['uid']}"]
            gen, reason = pa["metadata"]["generation"], "RecommendMode" if not active else \
                "TargetNotAllowed" if not may else "TelemetryUnavailable" if self.telemetry != "True" else \
                "Active" if self.conflict == "False" else "ConflictDetected"
            if reason == "Active":
                want, sa = self.demand(), op["spec"]["template"]["spec"]["serviceAccountName"]
                if want != dep["spec"]["replicas"] and \
                        not self.allowed(CTL, sa, "update", "apps", "deployments/scale", name, NS):
                    reason = "ScalingError"
                elif want != dep["spec"]["replicas"]:
                    late = self.random.uniform(0, self.keeps - 5) if self.chance(self.late) else 0.1
                    self.held(late, lambda name=name, want=want, v=m["resourceVersion"], ours=self.binding is not None:
                              self._scale(name, want, v, ours))
            if not self.confirming:
                continue
            told = {"Ready": "True", "CapacityConfigured": "True", "TelemetryAvailable": self.telemetry,
                    "ConflictDetected": self.conflict,
                    "ScalingActive": "True" if reason == "Active" else "False"}
            pa["status"] = {"observedGeneration": gen, "mode": pa["spec"]["mode"], "targetUID": m["uid"],
                            "prediction": {"decisionOrigin": C.utc_now(lambda: (T0 + self.t) // 60 * 60)}, "conditions": [
                                {"type": k, "status": v, "reason": reason if k == "ScalingActive" else "x",
                                 "observedGeneration": gen} for k, v in told.items()]}
            self.touch(pa, False)

    def _scale(self, name, want, version, ours):
        """An admitted write of the operator lands: only on the object it was computed from. ours: our permission was
        there when it was admitted."""
        dep = self.obj("Deployment", name)
        if dep is None or dep["metadata"]["resourceVersion"] != version:
            return
        if name != N:
            self.fail(f"the operator wrote {name}")
        if ours and self.revoked_at is not None:
            self.fail('a write of the operator landed after "PERMISSION REVOKED", or after "BACK"')
        dep["spec"]["replicas"] = want
        self.touch(dep)
        self.landed.append((self.t, want))

    def _pod(self, name, dep_uid):
        """The watchdog's pod: one process of the real program, until its Deployment is gone or it is killed. What the
        ConfigMap holds at this moment is started, if the command takes it: T.LOADER does not take another program (it runs
        in test_transition_objects.py). Another program ends a month later, and nobody sees that."""
        dep = self.obj("Deployment", name, CTL)
        if dep is None or dep["metadata"]["uid"] != dep_uid or self.pods.get(name) or self.no_pods:
            if self.no_pods and dep is not None:
                self.at(10, lambda: self._pod(name, dep_uid))
            return
        template = dep["spec"]["template"]
        c = template["spec"]["containers"][0]
        held = self.obj("ConfigMap", template["spec"]["volumes"][0]["configMap"]["name"], CTL)
        sha = T.script_sha256(((held or {}).get("data") or {}).get(T.SCRIPT_KEY, ""))
        if held is None or T.LOADER in c["command"] and sha not in c["command"]:
            self.starts[dep_uid] = self.starts.get(dep_uid, 0) + (held is not None)
            self.at(10, lambda: self._pod(name, dep_uid))
            return
        another = sha != template["metadata"]["annotations"]["c28.devkuban.com/script-sha256"]
        a = dict(zip(c["args"][::2], c["args"][1::2]))
        dog = W.Watchdog(PodApi(self, (CTL, template["spec"]["serviceAccountName"])), activation=a["--activation"],
                         deadline=float(a["--deadline-epoch"]) + 30 * 86400 * another,
                         binding_ns=a["--binding-namespace"], binding=a["--binding"],
                         lease_ns=a["--lease-namespace"], trigger_lease=a["--trigger-lease"],
                         trigger_uid=a["--trigger-lease-uid"], heartbeat_lease=a["--heartbeat-lease"],
                         interval=float(a["--interval-seconds"]),
                         stale_intervals=int(a["--stale-intervals"]), nonce=f"n{next(self.numbers)}",
                         now=lambda: T0 + self.t, mono=lambda: self.t, log=lambda _r: None)
        self.pods[name] = dog
        self.put({"kind": "Pod", "metadata": {
            "name": f"{name}-0", "namespace": CTL, "labels": {**template["metadata"]["labels"], "pod-template-hash": "x"},
            "annotations": dict(template["metadata"]["annotations"])},
                  "spec": {**clone(template["spec"]), **ADMITTED, "serviceAccount": template["spec"]["serviceAccountName"]},
                  "status": {"containerStatuses": [
                      {"name": "watchdog", "ready": not self.ready_after, "restartCount": self.starts.get(dep_uid, 0)}]}})
        if self.ready_after:
            said = self.obj("Pod", f"{name}-0", CTL)["status"]["containerStatuses"][0]
            self.at(self.ready_after, lambda: said.update(ready=True))
        every = float(a["--pass-seconds"])

        def step():
            if self.pods.get(name) is not dog:
                return
            live = self.obj("Deployment", name, CTL)
            if live is None or live["metadata"]["uid"] != dep_uid:
                self.kill_pod(name, 0)                     # its Deployment is gone: this was its last pass
                return
            if self.t < self.frozen_until:                 # the process stands still, and goes on where it was
                self.at(self.frozen_until - self.t, step)
                return
            signs = dog.heartbeat_changed, dog.trigger_read
            dog.step()
            if dog.mode == W.MONITORING and None not in signs and self.t - min(signs) > dog.stale_intervals * dog.interval:
                self.fail("the watchdog went on after an interval without a sign")
            self.at(every, step)
        step()

    def kill_pod(self, name=None, back_in=None):
        """The watchdog's pod is gone; its Deployment, if it is still there, starts another process."""
        for n in [name] if name else list(self.pods):
            if self.pods.pop(n, None) is not None:
                self.objects.pop(("Pod", CTL, f"{n}-0"), None)
                dep = self.obj("Deployment", n, CTL)
                if dep is not None:
                    u = dep["metadata"]["uid"]
                    self.at(back_in if back_in is not None else self.random.uniform(2, 60), lambda n=n, u=u: self._pod(n, u))

    # --- time and processes ---

    def chance(self, p):
        return p > 0 and self.random.random() < p

    def at(self, seconds, what):
        heapq.heappush(self.events, (self.t + seconds, next(self.numbers), what))

    def held(self, seconds, what):
        """A request that the API server has let in lands later, unless that server is gone by then."""
        self.at(seconds, lambda server=self.server: what() if server == self.server else None)

    def new_server(self, keeps):
        """The API server starts again with another limit. What the old one had let in went with it."""
        self.server, self.keeps, self.lands_until = self.server + 1, keeps, self.t
        self.obj("Pod", "kube-apiserver-cp-1", "kube-system")["spec"]["containers"][0]["command"] = [
            "kube-apiserver", f"--request-timeout={keeps}s"]

    def wait(self, process, seconds):
        """This process waits; whatever is due first happens first, in this thread, or in the thread it belongs to."""
        if process.dead:
            raise Died
        self.at(seconds, process)
        self.pass_on(process)
        if process.dead:
            raise Died

    def pass_on(self, process=None):
        """What is due next, until it is this process's turn. None: a thread that is over only passes the baton on."""
        while True:
            when, _, what = heapq.heappop(self.events)
            self.t = max(self.t, when)
            if self.permitted and "by_hand" not in self.binding["metadata"]:
                self.lands_until = max(self.lands_until, self.t + self.keeps)
            if not isinstance(what, Process):
                what()
            elif not what.gone:
                if what is not process:
                    what.baton.release()
                    if process is not None:
                        process.baton.acquire()
                return

    def ended(self, process):
        """The thread is over: systemd looks at the exit status of its unit (RestartPreventExitStatus=3), and the baton
        goes on."""
        if process.unit and process.code not in (0, 3) and self.restarts:
            self.at(5, lambda: self.start("watch", unit=True))
        if process.waiter is not None:
            self.at(0, process.waiter)
        self.pass_on()

    def start(self, command, unit=False, **args):
        p = Process(self, command, args, unit)
        self.processes = [q for q in self.processes if not q.gone or q.child_until > self.t] + [p]
        p.thread.start()
        self.at(0, p)
        return p

    def run(self, command, limit=None, **args):
        """Type a command and wait for its end, or for `limit` seconds. Returns the process."""
        p = self.start(command, **args)
        self.join(p, limit)
        return p

    def join(self, p, limit=None):
        end = self.t + (limit or 1e9)
        while not p.gone and self.t < end:
            if limit is None:
                p.waiter = self.driver
                self.pass_on(self.driver)
            else:
                self.wait(self.driver, min(1.0, end - self.t))
        self.check()

    def sleep(self, seconds):
        self.wait(self.driver, seconds)
        self.check()

    def check(self):
        if CRASHES:
            raise CRASHES.pop()
        if self.broken:
            raise self.broken

    def kill(self, p):
        """SIGKILL: it never runs again. A kubectl it had started lives on for its own time limit."""
        if not p.gone:
            p.dead = True
            p.unit = p.unit and self.restarts
            self.at(0, p)

    def reboot(self, back_in=60):
        """The host restarts: every process and every kubectl is gone; systemd starts the unit again."""
        unit = any(p.unit and not p.gone for p in self.processes)
        for p in self.processes:
            p.child_until, p.unit = 0.0, False
            self.kill(p)
        if unit:
            self.at(back_in, lambda: self.start("watch", unit=True))

    def close(self):
        for p in self.processes:
            p.unit = False
            self.kill(p)
        while any(not p.gone for p in self.processes):
            self.wait(self.driver, 0.1)

    # --- one request of a command ---

    def request(self, p, verb, path, *args):
        if p.dead:
            raise Died
        fresh, limit = p.fresh, 10 if verb in ("get", "kubectl") else A.WRITE_S      # so long kubectl waits for an answer
        if verb not in READS or path.startswith("get namespace "):       # a write; the end of a proof
            p.fresh = {}
        self.wait(p, self.ask if self.ask and path.startswith("auth") else 0.05 if self.quick else self.random.uniform(0.02, 0.4))
        if self.t < self.away_until:
            self.wait(p, self.random.choice((0.1, limit)))     # refused at once, or no answer
            raise C.ApiError("timeout", None)
        kind = self.fault(p, verb, path)
        if self.t < self.hook_down_until and verb in ("delete", "json_patch", "refusal"):
            kind = 500
        if verb not in READS:
            self.requests.append((self.t, p.command, verb, path))
        elif kind == "late":
            kind = "lost"
        if kind == "asleep":
            self.wait(p, self.random.uniform(*self.random.choice(((20, 700), (700, 3000)))))
        if kind == "died":
            self.kill(p)
            self.wait(p, 0)
        if isinstance(kind, int):
            raise C.ApiError(f"refused {kind}", kind)
        if kind == "lost":
            self.wait(p, limit)
            raise C.ApiError("timeout", None)
        self.first_invariant(p, verb, args, fresh)
        if kind == "late":                                 # held on its way; the client gives up after its own limit
            p.child_until = self.t + limit
            self.held(self.random.uniform(5, self.keeps - 2), lambda: self._late(p, verb, path, args))
            self.wait(p, limit)
            raise C.ApiError("timeout", None)
        try:
            out = self.kubectl(args[0]) if verb == "kubectl" else self.dry_run(path, *args) if verb == "refusal" else \
                self.apply(p, verb, path, *args)
        except C.ApiError:
            p.read = None
            raise
        finally:
            if kind == "applied, died":
                self.kill(p)
                self.wait(p, 0)
        p.fresh[path] = (path, out, self.t)
        if path != WHICH:                                  # which cluster answers is asked last of all, right before the write
            p.read = p.fresh[path]
        if kind == "applied, lost":
            p.read = None
            self.wait(p, limit)
            raise C.ApiError("timeout", None)
        return out

    def dry_run(self, path, uid_, who):
        """What the API server says to a deletion that is not carried out."""
        kind, ns, name = where(path.removesuffix(DRY_RUN))
        live, sa = self.objects.get((kind, ns, name)), who[0].removeprefix("--as=").split(":")[2:]
        assert who == [f"--as=system:serviceaccount:{':'.join(sa)}", *(f"--as-group={g}" for g in A.P.groups_of(sa[0]))]
        if live is None or live["metadata"]["uid"] != uid_:
            raise C.ApiError("gone, or another one", 404 if live is None else 409)
        return self.policy or "" if self.allowed(*sa, "delete", RBAC, "rolebindings", name, ns) else "forbidden"

    def _late(self, p, verb, path, args):
        try:
            self.apply(p, verb, path, *args)
        except C.ApiError:
            pass

    def first_invariant(self, p, verb, args, fresh):
        """A write that gives something away was preceded, in its process, by a read of a fresh, armed watchdog; and by one
        of the whole guard since its proof and since its last write (`fresh`)."""
        if not (verb == "create" and args[0]["kind"] in ("Role", "RoleBinding") and args[0]["metadata"]["name"] == T.PERMISSION
                or verb == "json_patch" and any(o["op"] == "replace" and o["value"] == "Active" for o in args[0])):
            return
        if verb == "json_patch" and fresh.get(TAKE, (0, "it was not asked"))[1]:
            self.fail(f"{p.command} wrote {verb}, and the watchdog's deletion would not go through: {fresh.get(TAKE)}")
        path, lease, at = p.read or (None, None, 0)
        stamp = W.renew_stamp(lease) if isinstance(lease, dict) else None
        if path != X.path("Lease", CTL, f"{T.PREFIX}-trigger-act1") or A.holder(lease)[0] != "armed" or not stamp \
                or T0 + at - stamp.timestamp() > 45:
            self.fail(f"{p.command} wrote {verb} and had not just read a fresh, armed watchdog")
        for path in [*self.made, X.path("RoleBinding", NS), X.path("Pod", CTL), DELETE]:
            if path not in fresh:
                self.fail(f"{p.command} wrote {verb} and had not looked at {path} again")
        if len(self.made) != 9 or any(bare(fresh[path][1]) != bare(o) for path, o in self.made.items() if path in fresh):
            self.fail(f"{p.command} wrote {verb} beside a guard that is not whole")
        dep = self.made.get(X.path("Deployment", CTL, f"{T.PREFIX}-watchdog-act1"))
        if any(d.mode == W.MONITORING and d.deadline >= T0 + self.first + 9 * 86400 for d in self.pods.values()):
            self.fail(f"{p.command} wrote {verb} beside a watchdog that runs for nine days or more")
        pods = [o["spec"] for o in fresh.get(X.path("Pod", CTL), (0, {"items": []}))[1]["items"]]
        if dep and [{k: v for k, v in s.items() if k not in (*ADMITTED, "serviceAccount")} for s in pods] != [
                dep["spec"]["template"]["spec"]]:
            self.fail(f"{p.command} wrote {verb} beside a pod that is not the reviewed watchdog's")
        if any(o[1]["metadata"].get(k) for path, o in fresh.items() if path in self.made and o[1] for k in KEPT):
            self.fail(f"{p.command} wrote {verb} beside an object of the guard that something keeps, or takes away")
        if any(b["roleRef"]["kind"] == "Role" and b["roleRef"]["name"] == T.PERMISSION != b["metadata"]["name"]
               for b in fresh.get(X.path("RoleBinding", NS), (0, {"items": []}))[1]["items"]):
            self.fail(f"{p.command} wrote {verb} beside another binding of the permission's Role")
        if DELETE in fresh and fresh[DELETE][1] != (0, "yes\n"):
            self.fail(f"{p.command} wrote {verb}, and the watchdog could not take it away")

    def heard(self, _p, text):
        """The two claims. Only the first speaks about what others gave. Neither speaks about what somebody else did while
        its proof and its last looks ran."""
        revoked = "PERMISSION REVOKED" in text
        if not revoked and "BACK:" not in text:
            return
        self.revoked_at, self.claims = self.t, self.claims + 1
        if revoked and self.t < self.lands_until:
            self.fail(f"{text[-60:]!r} was said {self.lands_until - self.t:.0f} s before the last write that was let in must land")
        if any("by_hand" in o["metadata"] and self.t - o["metadata"]["creator"] <= A.PROOF_S + A.CALL_S
               for o in (self.binding, self.obj("Role", T.PERMISSION)) if o):
            return
        if self.binding or revoked and self.t - self.foreign_at > A.PROOF_S + A.CALL_S and any(
                self.allowed(CTL, OP, verb, "apps", res, name, NS)
                for verb in ("update", "patch") for res in ("deployments", "deployments/scale") for name in (N, R, None)):
            self.fail(f"{text[-60:]!r} was said while the operator may write")

    # --- kubectl for the proof ---

    def kubectl(self, args):
        if args[0] == "auth":
            sa = next(a for a in args if a.startswith("--as=")).split(":")[2:]
            res, _, name = args[3].partition("/")
            res, _, group = res.partition(".")
            ns = args[args.index("-n") + 1] if "-n" in args else None
            ok = self.allowed(*sa, args[2], group, res + ("/scale" if "--subresource=scale" in args else ""),
                              name or None, ns)
            unknown = " - RBAC: a role that a binding names was not found" * (None in self.roles(*sa, ns))      # its words, about so
            return (0, "yes\n") if ok else (1, f"no{unknown}\n")
        if args[1] == "namespace":
            return 0, json.dumps({"metadata": {"uid": CLUSTER}})
        kind = {"clusterroles": "ClusterRole", "roles": "Role", "clusterrolebindings": "ClusterRoleBinding",
                "rolebindings": "RoleBinding"}[args[1]]
        return 0, json.dumps({"items": [o for o in self.rbac() if o["kind"] == kind]})

    # --- what a person does ---

    def there(self, *upto):
        """arm, watch, grant, activate, as far as wanted (all of it without an argument). Returns `watch`."""
        for command in upto or ("arm", "watch", "grant", "activate"):
            if command == "watch":
                unit = self.start("watch", unit=True)
                self.sleep(5)
                continue
            p = self.run(command)
            assert p.code == 0, p.said
        return next((p for p in self.processes if p.command == "watch"), None)

    def next(self):
        """The command `status` names, and what it printed."""
        p = self.run("status")
        word = next(x for x in p.said if x.startswith("next")).split()[1] if p.code == 0 else "status"
        return None if word.startswith("nothing") else word, p

    def shadow(self):
        """Why this is not the state before arm: nothing of this program left, Recommend, the reviewed count."""
        left = [k for k in self.objects if k[2].startswith(T.PREFIX) and k[0] != "Pod" or k[2] == T.PERMISSION]
        out = [f"left: {left}"] if left else []
        if self.pa and self.pa["spec"]["mode"] != "Recommend":
            out.append("still Active")
        if self.target and self.target["metadata"]["uid"] == self.doc["target"]["uid"] and \
                self.target["spec"]["replicas"] != 12:
            out.append(f"{self.target['spec']['replicas']} replicas")
        return out


KEPT = ("finalizers", "ownerReferences", "deletionTimestamp")


def bare(o):
    """What a person reviews of an object: its labels, and all but its status; a Lease is in use."""
    return {k: v for k, v in (o or {}).items() if k not in ("metadata", "status") and (o["kind"] != "Lease" or k != "spec")} | {
        "labels": o["metadata"].get("labels")} if o else None


def clone(o):
    """A deep copy of plain JSON data."""
    if isinstance(o, dict):
        return {k: clone(v) for k, v in o.items()}
    return [clone(v) for v in o] if isinstance(o, list) else o
