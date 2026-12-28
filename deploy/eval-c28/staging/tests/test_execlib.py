import json
import os
import subprocess
import sys

import pytest

import common_records as C
import execlib as X
import part2_fixtures as PF
import fake2 as F
from part2_fixtures import api, make_record  # noqa: F401


def test_record_is_part_1s_with_resolved_paths(make_record, tmp_path):
    record = X.load_record(make_record({"reserve": {"x": 1}}), ("reserve",))
    assert record.evidence_dir == str(tmp_path / "evidence")
    assert record.resolve("params.json") == str(tmp_path / "params.json")
    with pytest.raises(X.StagingError, match="the prepare section is required"):
        X.load_record(make_record(), ("prepare",))
    with pytest.raises(X.StagingError, match="credential material"):
        X.load_record(make_record({"build": {"harbor_password": "x"}}))


def test_paths_and_secrets():
    assert X.path("ConfigMap", "demo", "c") == "/api/v1/namespaces/demo/configmaps/c"
    assert X.path("PriorityClass", None, "p") == "/apis/scheduling.k8s.io/v1/priorityclasses/p"
    assert X.path("LegacyPredictiveAutoscaler", "demo") == "/apis/autoscaler.example.com/v1alpha1/namespaces/demo/" \
                                                           "predictiveautoscalers"
    with pytest.raises(X.StagingError, match="never read Secrets"):
        X.path("Secret", "demo", "s")


def test_update_is_uid_and_version_bound(api, make_record):
    record = X.load_record(make_record())
    k = record.kube(api)
    cm = api.put({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c", "namespace": "demo"},
                  "data": {"a": "1"}})
    with pytest.raises(X.StagingError, match="needs the shared lock and an intent journal"):
        k.update("ConfigMap", "c", "demo", cm["metadata"]["uid"], lambda b: None)
    with pytest.raises(X.StagingError, match="replaced"), X.mutating(record, k, "reserve"):
        k.update("ConfigMap", "c", "demo", "00000000-0000-4000-8000-000000000000", lambda b: None)

    def refuse(body):
        raise X.StagingError("not as reviewed")
    with pytest.raises(X.StagingError, match="not as reviewed"), X.mutating(record, k, "reserve"):
        k.update("ConfigMap", "c", "demo", cm["metadata"]["uid"], refuse)
    assert api.mutations() == []
    with X.mutating(record, k, "reserve"):
        k.update("ConfigMap", "c", "demo", cm["metadata"]["uid"], lambda b: b["data"].update(a="2"),
                 expect=[["/data/a", "2"]])
    assert api.obj("ConfigMap", "c", "demo")["data"]["a"] == "2"


def test_mutations_check_the_cluster_first(api, make_record):
    record = X.load_record(make_record())
    k = X.Kube(api, "99999999-2222-4333-8444-555555555555")
    with pytest.raises(X.StagingError, match="does not reach the recorded cluster"), X.mutating(record, k, "prepare"):
        k.create({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "d", "namespace": "demo"}})
    assert api.mutations() == []


def test_delete_needs_the_uid(api, make_record):
    record = X.load_record(make_record())
    k = record.kube(api)
    cm = api.put({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c", "namespace": "demo"}})
    with pytest.raises(C.ApiError), X.mutating(record, k, "session"):
        k.delete("ConfigMap", "c", "demo", "00000000-0000-4000-8000-000000000000")
    assert not os.path.exists(PF.lock_file(record))  # definitive: released
    with X.mutating(record, k, "session"):
        k.delete("ConfigMap", "c", "demo", cm["metadata"]["uid"])
    assert api.obj("ConfigMap", "c", "demo") is None


def test_reviewed_plan_and_live_state(make_record):
    record = X.load_record(make_record())
    plan = X.new_plan("reserve", record, [{"x": 1}], problems=[])
    saved = X.save_plan(record, "reserve", plan)
    assert X.save_plan(record, "reserve", plan) == saved                     # idempotent, never rewritten
    reviewed = X.load_plan(saved["plan"])
    X.require_live(reviewed, saved["plan_digest"], "reserve", record, plan)
    with pytest.raises(X.StagingError, match="changed since review"):
        X.require_live(reviewed, saved["plan_digest"], "reserve", record, dict(plan, actions=[{"x": 2}]))
    with pytest.raises(X.StagingError, match="another helper"):
        X.require_live(reviewed, saved["plan_digest"], "prepare", record, plan)


def test_receipts_are_part_1s_chain(make_record):
    record = X.load_record(make_record())
    X.receipt(record, "reserve", "one", {"a": 1})
    X.receipt(record, "reserve", "two", {"a": 2})
    entries = X.receipts(record, "reserve")
    assert [e["event"] for e in entries] == ["one", "two"] and X.last(entries, "one", a=1)
    p = C.receipts_path(record.doc, "reserve")
    lines = open(p).read().splitlines()
    edited = json.loads(lines[0]); edited["data"]["a"] = 9
    open(p, "w").write(json.dumps(edited) + "\n" + lines[1] + "\n")
    with pytest.raises(X.StagingError, match="breaks the hash chain"):
        X.receipts(record, "reserve")


def test_write_new_never_overwrites(tmp_path):
    p = str(tmp_path / "x.json")
    X.write_new(p, "1")
    with pytest.raises(X.StagingError, match="written once"):
        X.write_new(p, "2")
    assert open(p).read() == "1" and os.path.exists(p)


def lost_response(api, verb):
    """The API commits the call, then the response is lost (an unknown outcome)."""
    real = getattr(api, verb)

    def flaky(*a, **kw):
        real(*a, **kw)
        raise C.ApiError(f"{verb}: failed (timeout)", 504)
    setattr(api, verb, flaky)
    return real


def test_lost_response_keeps_the_shared_lock_until_recovery(api, make_record):
    """Codex #32 item 2: intent before the call, the shared lock held on an unknown outcome, recovery reconciles."""
    record = X.load_record(make_record())
    k = record.kube(api)
    real = lost_response(api, "create")
    obj = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c28-x", "namespace": "demo"}}
    with pytest.raises(C.ApiError), X.mutating(record, k, "prepare"):
        k.create(obj)
    api.create = real
    lock = PF.lock_file(record)
    assert os.path.exists(lock)
    assert [e["event"] for e in X.receipts(record, "prepare")] == ["intent-1"]
    with pytest.raises(X.StagingError, match="exists"), X.mutating(record, k, "session"):   # ANY part-2 helper
        pass
    [a] = X.recover_plan(record, k)["actions"]
    assert a["observed"] == "done" and a["uid"] == api.obj("ConfigMap", "c28-x", "demo")["metadata"]["uid"]
    with pytest.raises(X.StagingError, match="still running"):     # recovery needs the owner proven gone
        rp = X.recover_plan(record, k)
        saved = X.save_plan(record, "recover", rp, "recover-plan")
        X.recover(record, k, X.load_plan(saved["plan"]), saved["plan_digest"])
    PF.recover(record, k)
    assert not os.path.exists(lock)
    assert X.open_intents(X.receipts(record, "prepare")) == []


def test_swallowed_unknown_outcome_still_keeps_the_lock(api, make_record):
    record = X.load_record(make_record())
    k = record.kube(api)
    cm = api.put({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c", "namespace": "demo"}})
    lost_response(api, "delete")
    with X.mutating(record, k, "session"):
        try:
            k.delete("ConfigMap", "c", "demo", cm["metadata"]["uid"])
        except C.ApiError:
            pass                                  # a caller that collects errors must not release the lock
    assert os.path.exists(PF.lock_file(record))
    assert X.recover_plan(record, k)["actions"][0]["observed"] == "done"


def test_recover_keeps_the_lock_when_unresolved(api, make_record):
    record = X.load_record(make_record())
    k = record.kube(api)
    real = lost_response(api, "create")
    with pytest.raises(C.ApiError), X.mutating(record, k, "prepare"):
        k.create({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c28-y", "namespace": "demo"}})
    api.create = real
    api.obj("ConfigMap", "c28-y", "demo")["metadata"]["annotations"] = {}       # someone replaced it meanwhile
    assert X.recover_plan(record, k)["unresolved"]
    with pytest.raises(X.StagingError, match="unresolved outcomes"):
        PF.recover(record, k)
    assert os.path.exists(PF.lock_file(record))


def test_writer_census_keeps_full_identities(api):
    """Codex #32 item 3: a foreign-namespace PA with the expected name, and an HPA whose ScaledObject owner UID is not
    the live ScaledObject's, both stay separate writers."""
    k = X.Kube(api, F.CLUSTER)
    pa = api.add("pa-new", {"kind": "PredictiveAutoscaler", "metadata": {"name": "c28-pa-n-s20", "namespace": "demo"},
                            "spec": {"targetDeployment": {"name": "c28-pa-n-s20", "namespace": "demo"}}})
    foreign = api.add("pa-new", {"kind": "PredictiveAutoscaler",
                                 "metadata": {"name": "c28-pa-n-s20", "namespace": "other"},
                                 "spec": {"targetDeployment": {"name": "c28-pa-n-s20", "namespace": "demo"}}})
    so = api.add("scaledobjects", {"kind": "ScaledObject", "metadata": {"name": "c28-h-rps-s20", "namespace": "demo"},
                                   "spec": {"scaleTargetRef": {"name": "c28-h-rps-s20"}}})
    api.add("horizontalpodautoscalers", {"kind": "HorizontalPodAutoscaler", "metadata": {
        "name": "keda-hpa-c28-h-rps-s20", "namespace": "demo", "ownerReferences": [
            {"kind": "ScaledObject", "name": "c28-h-rps-s20", "uid": so["metadata"]["uid"], "controller": True}]},
        "spec": {"scaleTargetRef": {"kind": "Deployment", "name": "c28-h-rps-s20"}}})
    api.add("horizontalpodautoscalers", {"kind": "HorizontalPodAutoscaler", "metadata": {
        "name": "fake-keda", "namespace": "demo", "ownerReferences": [
            {"kind": "ScaledObject", "name": "c28-h-rps-s20", "uid": "deadbeef-0000-4000-8000-000000000000",
             "controller": True}]},
        "spec": {"scaleTargetRef": {"kind": "Deployment", "name": "c28-h-rps-s20"}}})
    inv = X.writer_inventory(k, "demo", ["c28-pa-n-s20", "c28-h-rps-s20"])
    assert {(w["namespace"], w["uid"]) for w in inv["c28-pa-n-s20"]} == {
        ("demo", pa["metadata"]["uid"]), ("other", foreign["metadata"]["uid"])}
    assert sorted((w["kind"], w["name"]) for w in inv["c28-h-rps-s20"]) == [
        ("HorizontalPodAutoscaler", "fake-keda"), ("ScaledObject", "c28-h-rps-s20")]


def test_subset_diff():
    assert X.subset_diff({"a": {"b": 1, "c": [1, 2]}}, {"a": {"b": 1, "c": [1, 2], "d": 9}}) == []
    assert X.subset_diff({"a": {"b": "7"}}, {"a": {"b": "999"}}) == ["/a/b"]
    assert X.subset_diff({"spec": {"replicas": 2}}, {"spec": {"replicas": 5}}, ignore=["/spec/replicas"]) == []


def test_a_lease_has_a_namespaced_path_in_the_coordination_group():
    # The heartbeat and trigger Leases of the Active period (transition_objects.leases) are read and written by kind.
    base = "/apis/coordination.k8s.io/v1/namespaces/pa-eval-system/leases"
    assert X.path("Lease", "pa-eval-system") == base
    assert X.path("Lease", "pa-eval-system", "c28-transition-trigger-reh1") == base + "/c28-transition-trigger-reh1"
    assert X.group_of("Lease") == "coordination.k8s.io"
    with pytest.raises(X.StagingError, match="needs a namespace"):
        X.path("Lease", None, "c28-transition-trigger-reh1")              # a Lease is namespaced
    assert X.path("RoleBinding", "demo", "pa-demo-active") == (
        "/apis/rbac.authorization.k8s.io/v1/namespaces/demo/rolebindings/pa-demo-active")


# --- the host lock (active.py takes the same one: test_release.py, test_active.py) ---------------------------------------

def free(record):
    """Whether nobody holds it now."""
    fd = C.host_lock(record.cluster_uid)
    os.close(fd) if fd is not None else None
    return fd is not None


def in_its_body(what):
    def go(record, k, _monkeypatch):
        with X.mutating(record, k, "prepare") as lock:
            assert not free(record)
            what(record, lock)
    return go


def before_its_lock_file(what):
    def go(record, k, monkeypatch):
        def enter(_self):
            assert not free(record)
            raise what
        monkeypatch.setattr(C.exclusive_lock, "__enter__", enter)
        with X.mutating(record, k, "prepare"):
            raise AssertionError("entered")
    return go


def raises(e):
    raise e


def tampered(record, _lock):
    for n in (1, 2):
        X.receipt(record, "prepare", "note", {"n": n})
    path = C.receipts_path(record.doc, "prepare")
    with open(path) as fh:
        text = fh.read()
    with open(path, "w") as fh:
        fh.write(text.replace('"n": 1', '"n": 9'))


def already_there(record, k, _monkeypatch):
    C.exclusive_lock(record.doc, X.LOCK_SCOPE).__enter__()
    with X.mutating(record, k, "prepare"):
        raise AssertionError("entered")


def fenced(record, k, _monkeypatch):
    X.receipt(record, "imageroll", "transition-prepared", {"id": "ir-1-aaaaaaaaaaaa"})
    with X.mutating(record, k, "prepare"):
        raise AssertionError("entered")


# how a helper ends: (what happens, the exception, whether its lock file stays)
ENDS = {
    "well": (in_its_body(lambda *_a: None), None, False),
    "with a refusal": (in_its_body(lambda *_a: raises(X.StagingError("no"))), X.StagingError, False),
    "interrupted, its outcome unknown": (
        in_its_body(lambda _r, lock: (setattr(lock, "safe", False), raises(KeyboardInterrupt()))), KeyboardInterrupt, True),
    "and its journal cannot be read any more": (in_its_body(tampered), X.StagingError, True),
    "at a lock file that is there": (already_there, X.StagingError, True),
    "at an open image transition": (fenced, X.StagingError, False),
    "interrupted before its lock file": (before_its_lock_file(KeyboardInterrupt()), KeyboardInterrupt, False),
    "without a place for its lock file": (before_its_lock_file(OSError(28, "No space left on device")), OSError, False)}


@pytest.mark.parametrize("how", ENDS)
def test_however_a_helper_ends_the_host_lock_is_free(api, make_record, monkeypatch, how):
    record = X.load_record(make_record())
    go, error, stays = ENDS[how]
    assert not os.path.exists(record.doc["lock_dir"])        # the first lock file on this host makes the directory
    if error:
        with pytest.raises(error):
            go(record, record.kube(api), monkeypatch)
    else:
        go(record, record.kube(api), monkeypatch)
    assert free(record) and os.path.exists(X.lock_file(record)) == stays


def test_a_second_helper_is_refused_in_the_same_process_too_and_takes_nothing_from_the_first(api, make_record):
    """The lock belongs to the descriptor, not to the process: a second one waits for nobody and frees nobody's."""
    record = X.load_record(make_record())
    k = record.kube(api)
    with X.mutating(record, k, "prepare"):
        with open(X.lock_file(record)) as fh:
            mine = fh.read()
        for _ in range(2):
            with pytest.raises(X.StagingError, match=f"nothing was done: another helper is at work .*`ss -xap .* {F.CLUSTER}`"):
                X.mutating(record, record.kube(api), "session").__enter__()
            with open(X.lock_file(record)) as fh:
                assert fh.read() == mine and not free(record)
        k.create({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c", "namespace": "demo"}})
    assert free(record) and os.listdir(record.doc["lock_dir"]) == []


def test_who_stops_a_load_goes_past_the_host_lock_and_not_past_the_lock_file(api, make_record):
    """`active.py back` can hold the host lock for half an hour, and a watcher whose stop is refused gives up."""
    record = X.load_record(make_record())
    k = record.kube(api)
    with X.mutating(record, k, "prepare"):                   # as release.py while Helm runs
        with pytest.raises(X.StagingError, match="exists: another execution is running or crashed"):
            X.mutating(record, record.kube(api), "session", {"phase": "stop"}).__enter__()
    fd = C.host_lock(record.cluster_uid)
    for helper, context in (("session", {"session": "s-1", "phase": "stop"}), ("bounded", {"run": "r-1", "step": "stop"})):
        with X.mutating(record, k, helper, context):
            assert os.path.exists(X.lock_file(record))
        assert not free(record) and os.listdir(record.doc["lock_dir"]) == []
    for context in (None, {"session": "s-1", "phase": "start"}, {"session": "stop", "phase": "start"}):
        with pytest.raises(X.StagingError, match="nothing was done"):
            X.mutating(record, k, "session", context).__enter__()
    os.close(fd)


def test_a_command_that_a_helper_starts_has_a_share_in_the_host_lock_only_when_it_is_given_one(api, make_record):
    """Helm is given one (test_release.py). A kubectl that outlives its helper would hold up everybody for nothing."""
    record = X.load_record(make_record())
    with X.mutating(record, record.kube(api), "release"):
        for given in ((), (record.host_fd,)):
            out = subprocess.run([sys.executable, "-c", f"import os; os.fstat({record.host_fd})"], capture_output=True, text=True,
                                 **({"pass_fds": given} if given else {"close_fds": False}))
            assert (out.returncode == 0) == bool(given) and ("Bad file descriptor" in out.stderr) != bool(given)
    assert record.host_fd is None and free(record)


def crashed(record, k, api):
    """A create whose answer was lost, and then its helper is gone. Returns the reviewed recovery."""
    real = lost_response(api, "create")
    with pytest.raises(C.ApiError), X.mutating(record, k, "prepare"):
        k.create({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "c28-x", "namespace": "demo"}})
    api.create = real
    PF.crash_owner(record)
    saved = X.save_plan(record, "recover", X.recover_plan(record, k), "recover-plan")
    return X.load_plan(saved["plan"]), saved["plan_digest"]


def test_a_recovery_holds_the_host_lock_and_waits_for_nobody_either(api, make_record):
    record, seen = X.load_record(make_record()), []
    k = record.kube(api)
    plan = crashed(record, k, api)
    fd = C.host_lock(record.cluster_uid)                     # an `active.py back` is at work
    with pytest.raises(X.StagingError, match="nothing was done"):
        X.recover(record, k, *plan)
    assert [e["event"] for e in X.receipts(record, "prepare")] == ["intent-1"] and X.receipts(record, "recover") == []
    assert os.listdir(record.doc["lock_dir"]) == [os.path.basename(X.lock_file(record))]
    os.close(fd)
    with pytest.raises(KeyboardInterrupt):
        X.recover(record, k, *plan, follow_up=lambda _a: (seen.append(free(record)), raises(KeyboardInterrupt())))
    assert seen == [False] and free(record) and os.path.exists(X.lock_file(record))
    PF.recover(record, k)
    assert free(record) and not os.path.exists(X.lock_file(record))


def test_the_legacy_scope_has_nothing_to_do_with_the_host_lock(api, make_record):
    """Its readers work for hours. They hold up no helper and no `arm`, and nobody holds them up."""
    record = X.load_record(make_record())
    with C.exclusive_lock(record.doc, "legacy"):
        with X.mutating(record, record.kube(api), "prepare"):
            pass
        assert free(record)
    with X.mutating(record, record.kube(api), "prepare"), C.exclusive_lock(record.doc, "legacy"):
        assert not free(record)
