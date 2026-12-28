"""The random explorer of the Active period (TRANSITION-DESIGN draft 7, "What must be shown"): somebody types commands, the
right ones and others, one while another still runs, and everything that can go wrong does, at any request: a process
dies before or after a write, an answer is lost, a request lands a minute later, a process sleeps for minutes, the API
server is away, the host restarts, the watchdog's pod dies or finds no node, and other people change the same objects.
Three things hold in every run (the first two are checked by active_world.py at every request and every write):

  1. no write of the mode or of the permission without a fresh, armed watchdog read immediately before it, whose objects,
     pod and right were looked at again since the proof and found whole, and beside no other binding of the permission's Role;
     no permission without its watchdog, and no watchdog that goes on after an interval without a sign;
  2. after "PERMISSION REVOKED" nothing older brings the permission back for longer than the watchdog needs, no write of
     the operator lands, and at that moment nothing lets the operator write;
  3. once `stop` was typed and the trouble is over: the permission is gone and the target at rest (Recommend, 12 pods)
     whatever others have given the operator; `stop` succeeds when that is removed, and typing what `status` names ends in
     shadow. An `arm` that slept until then opens a new period, without a permission: `stop` ends that one too.

  test_active_explorer.py N [PROCESSES]     N runs, their coverage and every seed that failed
"""
import collections
import multiprocessing
import os
import sys
import tempfile
import traceback

import pytest

import active_world as AW
import transition_objects as T

CTL, NS, N, R = AW.CTL, AW.NS, AW.N, AW.R
COMMANDS = ("arm", "watch", "grant", "activate", "stop", "back", "status")
FAULTS = ("died", "applied, died", "lost", "late", "applied, lost", "asleep", 403, 409, 422, 500)
# the writes that matter most: in two of three runs one of them goes wrong, mostly by coming late
CRITICAL = (("create", f"/{NS}/rolebindings"), ("create", f"/{NS}/rolebindings"), ("json_patch", "predictiveautoscalers"),
            ("json_patch", "deployments"), ("replace", "trigger"), ("delete", T.PERMISSION), ("create", f"/{CTL}/leases"),
            ("create", f"/{CTL}/deployments"), ("delete", f"/{CTL}/deployments"), ("delete", "trigger"))
AIMED = (*FAULTS, "late", "asleep", "asleep", "asleep", "asleep", "asleep")


# --- what others do -------------------------------------------------------------------------------------------------

def api_away(w, r):
    w.away_until = w.t + r.choice((30, 120, 300, 1300))


def kill(w, r):
    alive = [p for p in w.processes if not p.gone]
    if alive:
        w.kill(r.choice(alive))


def reboot(w, r):
    w.reboot(r.choice((60, 400)))


def pod_dies(w, _r):
    w.kill_pod()


def no_node(w, r):
    w.no_pods = True
    w.kill_pod()
    w.at(r.choice((60, 700, 2000)), lambda: setattr(w, "no_pods", False))


def binding_deleted(w, _r):
    w.objects.pop(("RoleBinding", NS, T.PERMISSION), None)


def binding_by_hand(w, _r):
    role, binding = (AW.clone(o) for o in w.permission)
    for o in (role, binding):
        if (o["kind"], NS, T.PERMISSION) not in w.objects:
            o["metadata"].update(creator=w.t, generation=1, by_hand=True)
            w.put(o)
            w.changed(o["kind"], o)


def role_widened(w, _r):
    role = w.obj("Role", T.PERMISSION)
    if role:
        role["rules"][0].pop("resourceNames", None)
        w.touch(role)


def foreign_binding(w, _r):
    w.foreign_at, w.revoked_at = w.t, None                      # what is claimed until now does not speak about this one
    w.put({"kind": "ClusterRole", "metadata": {"name": "helper"}, "rules": [
        {"apiGroups": ["*"], "resources": ["*"], "verbs": ["*"]}]})
    w.put({"kind": "RoleBinding", "metadata": {"name": "helper", "namespace": NS},
           "roleRef": {"apiGroup": AW.RBAC, "kind": "ClusterRole", "name": "helper"},
           "subjects": [{"kind": "ServiceAccount", "name": AW.OP, "namespace": CTL}]})


def harmless_right(w, _r):
    """Something that every ServiceAccount may use; it lets nobody write a count. Perhaps its role is gone already."""
    if _r.random() < 0.5:
        w.put({"kind": "ClusterRole", "metadata": {"name": "other-tool"}, "rules": [
            {"apiGroups": [""], "resources": ["events"], "verbs": ["create"]}]})
    w.put({"kind": "ClusterRoleBinding", "metadata": {"name": "other-tool"},
           "roleRef": {"apiGroup": AW.RBAC, "kind": "ClusterRole", "name": "other-tool"},
           "subjects": [{"apiGroup": AW.RBAC, "kind": "Group", "name": "system:serviceaccounts"}]})


def clock_set(w, r):
    w.clock = r.choice((-100, -4000, 40, 4000))


def target_replaced(w, _r):
    if w.target:
        w.target["metadata"]["uid"] = AW.uid(next(w.numbers))
        w.touch(w.target)


def object_deleted(w, r):
    """A Deployment or an autoscaler; perhaps somebody makes it again, and then it is another one."""
    key = r.choice(("Deployment", "PredictiveAutoscaler")), NS, r.choice((N, N, R))
    gone = w.objects.pop(key, None)
    if gone and r.random() < 0.5:
        gone["metadata"].pop("uid")
        w.at(r.choice((3, 60, 600)), lambda: None if key in w.objects else w.put(gone))


def settings_changed(w, r):
    pa = w.obj("PredictiveAutoscaler", r.choice((N, R)))
    if pa:
        pa["spec"]["maxReplicas"] = 20
        w.touch(pa)


def guard_object_deleted(w, r):
    ours = [k for k in w.objects if k[2].startswith(T.PREFIX) and k[0] != "Pod"]
    if ours:
        w.robbed = True
        del w.objects[r.choice(ours)]


def guard_object_changed(w, r):
    """Somebody edits one: it may do less, or more, or nothing runs."""
    ours = [o for k, o in w.objects.items() if k[2].startswith(T.PREFIX) and k[0] != "Pod"]
    if ours:
        w.robbed, o = True, r.choice(ours)
        more = [*o.get("rules", []), {"apiGroups": ["*"], "resources": ["*"], "verbs": ["*"]}]
        {"Role": lambda: o.update(rules=r.choice(([], more))), "RoleBinding": lambda: o.update(subjects=[]),
         "ConfigMap": lambda: o.update(data={}), "Deployment": lambda: o["spec"].update(replicas=0)}.get(
             o["kind"], lambda: o["metadata"].update(labels={}))()
        w.touch(o)


def program_exchanged(w, r):
    """Another program lies in the ConfigMap for a while. When the reviewed one is back, every object is the reviewed one."""
    held = w.obj("ConfigMap", f"{T.PREFIX}-watchdog-act1", CTL)
    if held and held["data"]:
        w.robbed, reviewed = True, held["data"]
        held["data"] = {T.SCRIPT_KEY: "another one"}
        w.at(r.choice((3, 15, 60, 600)), lambda: held.update(data=reviewed))


def held_by_somebody(w, r):
    """A finalizer on an object of the guard, or of the permission: every deletion of it is answered with 200, and it stays."""
    ours = [k for k in w.objects if (k[2].startswith(T.PREFIX) or k[2] == T.PERMISSION) and k[0] != "Pod"]
    if ours:
        key = r.choice(ours)
        w.objects[key]["metadata"]["finalizers"] = ["example.com/keep"]
        w.at(r.choice((20, 300, 2000)), lambda: w.let_go(*key))


def policy_comes(w, r):
    """The cluster lets no ServiceAccount delete a RoleBinding, whatever its rights are, for a while."""
    w.policy = "ValidatingAdmissionPolicy 'x'"
    w.at(r.choice((30, 400, 4000)), lambda: setattr(w, "policy", ""))


def webhook_down(w, r):
    """One that every deletion and every patch has to pass (failurePolicy Fail): nobody can take the permission away."""
    w.hook_down_until = w.t + r.choice((30, 170, 400, 4000))


def operator_finds(w, r):
    """Another autoscaler beside the operator, or no telemetry: it does not scale then, and says so."""
    what, was = r.choice((("telemetry", "True"), ("conflict", "False")))
    setattr(w, what, "False" if was == "True" else "True")
    w.at(r.choice((20, 100, 1000)), lambda: setattr(w, what, was))


def another_activation(w, r):
    """Somebody arms with the record of another one, from another host."""
    w.put(dict(T.leases("c28-demo-1", CTL, "act0")[1]))
    w.at(r.choice((60, 600)), lambda: w.objects.pop(OTHER, None))


def pod_goes(w, _r):
    """Its deletion has begun, and it still runs."""
    pod = w.obj("Pod", f"{T.PREFIX}-watchdog-act1-0", CTL)
    if pod:
        pod["metadata"]["deletionTimestamp"] = "2027-01-01T00:00:00Z"
        w.at(30, lambda: w.kill_pod(f"{T.PREFIX}-watchdog-act1"))


def pod_changed(w, r):
    """The watchdog's pod was made from another template than the reviewed one."""
    pod = w.obj("Pod", f"{T.PREFIX}-watchdog-act1-0", CTL)
    if pod:
        r.choice((lambda s: s.update(hostPID=True), lambda s: s["containers"][0].update(env=[{"name": "PATH", "value": "/x"}]),
                  lambda s: s["containers"][0]["args"].__setitem__(3, "1.8e9")))(pod["spec"])


def role_named_as_well(w, r):
    """Somebody else's binding of the permission's Role, for an account of somebody else, or for the operator."""
    w.put({"kind": "RoleBinding", "metadata": {"name": "somebody", "namespace": NS},
           "roleRef": {"apiGroup": AW.RBAC, "kind": "Role", "name": T.PERMISSION}, "subjects": [
               {"kind": "ServiceAccount", "name": r.choice(("somebody", AW.OP)), "namespace": CTL}]})


def pod_stands_still(w, r):
    """The watchdog's node is frozen; then its process goes on, and does not know it."""
    w.frozen_until = w.t + r.choice((20, 170, 190, 900))


def server_replaced(w, r):
    """The new one keeps a request for a minute, or for a quarter of an hour."""
    w.new_server(r.choice((60, 900)))


def facts_changed(w, r):
    """The control-plane node is another one than the reviewed: nothing says how long an API server keeps a request."""
    w.obj("Node", "cp-1", None)["metadata"]["uid"] = AW.uid(8)
    w.at(r.choice((30, 300, 1500)), lambda: facts_again(w))


def facts_again(w):
    w.obj("Node", "cp-1", None)["metadata"]["uid"] = AW.uid(9)


def lease_scribbled(w, r):
    if w.trigger:
        w.trigger["spec"]["holderIdentity"] = r.choice(("me", "unarmed:act1", "armed:somebody"))
        w.touch(w.trigger, False)


def scaled_by_hand(w, r):
    dep = w.obj("Deployment", r.choice((N, N, R)))
    if dep:
        dep["spec"]["replicas"] = r.choice((0, 3, 12, 30))
        w.touch(dep)


def pods_not_ready(w, r):
    w.ready_limit = 5
    w.at(r.choice((60, 1000)), lambda: setattr(w, "ready_limit", None))


def lock_taken(w, r):
    open(w.lock_file, "w").close()
    w.at(r.choice((20, 600)), lambda: free(w))


def free(w):
    if os.path.exists(w.lock_file):
        os.unlink(w.lock_file)


def operator_down(w, r):
    w.operator_down = True
    w.at(r.choice((100, 1000)), lambda: setattr(w, "operator_down", False))


EVENTS = (api_away, kill, reboot, pod_dies, no_node, binding_deleted, binding_by_hand, role_widened, foreign_binding,
          harmless_right, clock_set, target_replaced, object_deleted, settings_changed, guard_object_deleted,
          guard_object_changed, role_named_as_well, pod_stands_still, server_replaced, facts_changed, lease_scribbled,
          scaled_by_hand, pods_not_ready, lock_taken, operator_down, program_exchanged, pod_changed, held_by_somebody,
          policy_comes, webhook_down, operator_finds, another_activation, pod_goes)
OTHER = "Lease", CTL, f"{T.PREFIX}-trigger-act0"


# --- one run --------------------------------------------------------------------------------------------------------

def explore(path, doc, seed):
    """One run; what happened in it, counted. An invariant that does not hold raises."""
    w = AW.World(path, doc, seed)
    w.keep, w.quick = lambda *_a: None, True
    r, saw, over = w.random, collections.Counter(), []
    rate, trouble = r.choice((0, 0, 0.001, 0.004, 0.02)), r.choice((0, 0.1, 0.4))
    w.pod_faults, w.late, w.demand = r.choice((0, 0, 0.05, 0.3)), 0.3, lambda: r.randint(1, 12)
    aim = [r.choice((*CRITICAL, *CRITICAL, None, None, None, None, None, None, None, None, None, None)), r.choice((1, 1, 2))]
    if r.random() < 0.15:
        w.at(r.uniform(10, 200), lambda: happens(no_node))
    if r.random() < 0.15:                                       # while the first `arm` waits for the watchdog's pod
        w.at(r.uniform(0, 30), lambda: happens(program_exchanged))
    if r.random() < 0.25:                                       # in the seconds in which `grant` and `activate` prove and write
        w.at(r.uniform(25, 50), lambda: happens(r.choice((
            role_named_as_well, guard_object_changed, guard_object_deleted, pod_changed, held_by_somebody, policy_comes,
            settings_changed, binding_deleted, webhook_down, operator_finds, another_activation, pod_goes))))
    if r.random() < 0.15:                                       # and while `stop` waits for what was let in
        for _ in range(3):
            w.at(r.uniform(0, 2500), lambda: happens(r.choice((server_replaced, facts_changed))))

    def happens(event):
        if not over:
            saw[event.__name__] += 1
            event(w, r)

    def fault(_p, verb, path):
        if rate and r.random() < rate / 2:
            happens(r.choice(EVENTS))
        hit = aim[0] and verb == aim[0][0] and aim[0][1] in path
        aim[1] -= bool(hit)
        if hit and aim[1] == 0 or rate and r.random() < rate:
            kind = r.choice(AIMED if hit else FAULTS)
            saw[f"{'aimed ' if hit else ''}fault {kind}"] += 1
            return kind
        return None

    def type_(command, limit=None):
        if command == "watch":
            if not any(p.unit and not p.gone for p in w.processes):
                w.start("watch", unit=True)
                w.sleep(8)
            return None
        p = w.run(command, limit)
        saw[f"{command} {p.code}"] += 1
        return p
    try:
        for command in r.choice(((), ("arm", "watch"), ("arm", "watch", "grant"), ("arm", "watch", "grant", "activate"))):
            type_(command)                                      # so far nothing went wrong
        w.fault = fault
        for _ in range(r.randint(1, 10)):
            if r.random() < trouble:
                happens(r.choice(EVENTS))
            command = r.choice(COMMANDS) if r.random() < 0.15 else (w.next()[0] or r.choice(("arm", "arm", "sleep")))
            if command != "sleep":
                type_(command, r.choice((None, None, None, None, 3, 40, 200)))
            saw["was Active"] |= bool(w.pa) and w.pa["spec"]["mode"] == "Active"
            w.sleep(r.choice((0, 0, 1, 10, 90, 700)))
        # `stop` is typed, and from now on nothing new goes wrong; what is under way goes on
        if r.random() < 0.7:
            w.sleep(r.choice((0, 1, 10)))
        saw["was granted"] += w.binding is not None
        p = type_("stop", r.choice((None, 5, 60)))
        over.append(True)
        w.fault, w.pod_faults, w.away_until, w.no_pods, w.ready_limit = \
            lambda *_a: None, 0, min(w.away_until, w.t + 400), False, None
        w.policy, w.hook_down_until, w.telemetry, w.conflict = "", 0.0, "True", "False"
        w.objects.pop(OTHER, None)
        for key in list(w.objects):
            w.let_go(*key)
        free(w)
        facts_again(w)
        for _ in range(3):
            p = type_("stop")
            assert w.binding is None and (w.pa is None or w.pa["spec"]["mode"] == "Recommend"), ("not at rest", p.said[-4:])
            assert w.target is None or w.target["metadata"]["uid"] != doc["target"]["uid"] or \
                w.target["spec"]["replicas"] == 12, ("not at rest", p.said[-4:])
            if p.code == 0:
                break
            for name in ("helper", "somebody", "other-tool"):   # it is named: a person removes it
                if f"Binding/{'demo/' * (name != 'other-tool')}{name}" in "".join(p.said):
                    w.objects.pop(("RoleBinding", NS, name), None)
                    w.objects.pop(("ClusterRoleBinding", None, name), None)
        assert p.code == 0, ("stop does not succeed", p.said[-4:])
        for _ in range(60):
            command, shown = w.next()
            if command is None and w.shadow() == []:
                break
            if command is None:                                 # somebody did something while `status` read: it sees that now
                w.sleep(1)
                continue
            if command in ("watch", "grant"):                   # an old `arm` woke up; nobody wants its period any more
                saw["an old arm opened a period"] += 1
                command = "stop"
            type_(command)
            w.sleep(60)
        assert command is None and w.shadow() == [], (w.shadow(), shown.said)
        assert not [x for x in w.requests if x[3].endswith(f"/{R}")], "something wrote the copy"
        saw["writes of the operator"] += len(w.landed)
        saw["claims"] += w.claims
    finally:
        w.close()
        free(w)
    return saw


def many(seeds):
    """The coverage of these runs, and the seeds that failed with their reasons."""
    saw, failed = collections.Counter(), []
    with tempfile.TemporaryDirectory(dir=os.environ.get("C28_SCRATCH")) as home:
        path, doc = AW.record(home)
        for seed in seeds:
            try:
                saw += explore(path, doc, seed)
            except BaseException as e:
                AW.CRASHES.clear()
                failed.append((seed, "".join(traceback.format_exception_only(e)).strip()[:1500]))
    return saw, failed


@pytest.mark.parametrize("part", range(4))
def test_nothing_that_goes_wrong_breaks_an_invariant(part):
    saw, failed = many(range(part * 60, part * 60 + 60))
    assert not failed, failed[:3]
    assert saw["was Active"] and saw["claims"]                  # the runs do get there


if __name__ == "__main__":
    n, workers = int(sys.argv[1]), int(sys.argv[2]) if len(sys.argv) > 2 else 1
    total, bad = collections.Counter(), []
    with multiprocessing.Pool(workers) as pool:
        for i, (saw, failed) in enumerate(pool.imap_unordered(many, [range(a, min(a + 100, n)) for a in range(0, n, 100)])):
            total, bad = total + saw, bad + failed
            if failed or i % 50 == 0:
                print(i, "batches", failed[:2], flush=True)
    print(f"{n} runs, {len(bad)} failed", *(f"{v:9} {k}" for k, v in sorted(total.items())), sep="\n")
    sys.exit(bool(bad))
