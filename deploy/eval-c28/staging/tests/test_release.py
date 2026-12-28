"""release.py against a fake Helm state machine and the in-memory API: no test runs helm (the process runner has its
own tests, test_procgroup.py). The fake models Helm 3.19's history (pending and failure descriptions), the storage
Secrets' metadata, lost answers, foreign revisions and an interruption during a rollback; every byte it "prints"
carries a marker that must appear nowhere."""

import contextlib
import copy
import hashlib
import json
import os
import re
import shutil
import threading
import time
from pathlib import Path

import pytest
import yaml

import active as A
import active_world as AW
import common_records as C
import execlib as X
import part2_fixtures as PF
import procgroup as P
import release as R
import transition_objects as T
from test_active import once
from test_imageroll import PASS, W, served
from test_prepare_demo import build_world, demo_params, gen_pod

MARKER = "tok-SECRET-marker-91c2"
HELM, META = "helm-bin", "secretmeta-bin"
OLD_IMAGE = "harbor.example/autoscaler/statistical@sha256:" + "c" * 64


IDENT = {"pid": 4242, "pgid": 4242, "start": "777", "host": "test", "boot_id": "b"}


def result(**over):
    """What procgroup.run returns for a command that ran once and ended cleanly, unless told otherwise."""
    h = hashlib.sha256(MARKER.encode()).hexdigest()
    base = dict(started=True, identity=dict(IDENT), exit_kind="exited", exit_status=0, group_empty=True,
                output_complete=True, stdout_bytes=len(MARKER), stdout_sha256=h, stderr_bytes=len(MARKER),
                stderr_sha256=h)
    base.update(over)
    return P.Result(**base)


class FakeHelm:
    """procgroup.run's interface (argv, env=, cwd=, deadline_s=, record=, stdout_sink=) for helm and for
    c28-secretmeta. upgrade / rollback behave as `self.mode` says:
      ok            the new revision deployed (and the forecaster changed in the cluster)
      fail          the new revision `failed`, its description an error text
      pending       the new revision `pending-upgrade`, then helm is killed at the deadline
      lost          helm exits 1 and nothing is recorded      hang   helm is terminated, nothing is recorded
      foreign       a revision appears that does not carry the operation's label
      leftover      deployed, but the group could not be proven empty
      unrecorded    the gate is never opened (the identity could not be made durable)
      storage-swap  deployed, but the installed revision's storage Secret was replaced meanwhile
      storage-gone  deployed, but the installed revision's storage Secret is gone
      killed at the gate   its process ended while the last look ran: nothing was executed"""

    def __init__(self, w, from_docs, to_docs):
        self.w, self.docs, self.mode, self.calls, self.identity_seen = w, {"from": from_docs, "to": to_docs}, "ok", [], []
        self.version, self.fail_reads, self.uids, self.at_launch, self.fds = "v3.19.0", set(), 0, None, []
        self.dirty_reads = {}                                   # command -> what was wrong with an answer it DID give
        self.raw_template = None                                # bytes to print instead of a rendering
        self.upgrading = {}                                     # "from" or "to" -> what it renders with --is-upgrade, if other
        self.revisions = [self.rev(1, "deployed", "Install complete")]
        self.tls = {"uid": "tls-uid-1", "resourceVersion": "41"}

    def rev(self, n, status, description, labels=None):
        self.uids += 1
        return {"revision": n, "status": status, "chart": "predictive-autoscaler-0.9.0", "app_version": "0.9.0",
                "description": description, "labels": dict(labels or {}), "uid": f"storage-uid-{self.uids}"}

    def mutating(self):
        return [c for c in self.calls if c[0].endswith(HELM) and c[1] in ("upgrade", "rollback")]

    def __call__(self, argv, *, env, cwd, deadline_s, record, stdout_sink=None, pass_fds=()):
        self.calls.append(list(argv))
        self.fds.append(pass_fds)
        assert cwd == "/" and set(env) <= set(R.ENV_KEEP) and os.path.isabs(argv[0])
        tool, cmd = os.path.basename(argv[0]), argv[1]
        if tool == META:
            return self.meta(argv, stdout_sink)
        if cmd in ("version", "history", "template"):
            if cmd in self.fail_reads:
                return result(exit_status=1)
            if cmd == "version":
                out = self.version.encode()
            elif cmd == "history":
                assert argv[-2:] == ["-o", "json"]
                out = json.dumps([{k: r[k] for k in ("revision", "status", "chart", "app_version", "description")}
                                  | {"updated": "now"} for r in self.revisions]).encode()
            else:
                assert "--kubeconfig" not in argv and "--kube-context" not in argv      # offline
                which = "from" if "/from-tree/" in argv[3] else "to"
                docs = self.upgrading.get(which, self.docs[which]) if "--is-upgrade" in argv else self.docs[which]
                out = self.raw_template or yaml.safe_dump_all(docs).encode()
            stdout_sink(out)
            return result(**self.dirty_reads.get(cmd, {}))
        assert stdout_sink is None                               # a mutating call's output goes nowhere
        if self.mode == "unrecorded":
            return P.Result(started=False, runner_error="OSError", exit_kind="never-executed")
        try:
            record(dict(IDENT))
        except Exception as e:                                   # its gate stays closed (procgroup.run)
            return P.Result(started=False, runner_error=type(e).__name__, exit_kind="never-executed")
        if self.mode == "killed at the gate":                    # by somebody, during the last look (procgroup.run)
            return P.Result(started=False, runner_error="BrokenPipeError", exit_kind="signaled", exit_status=9,
                            group_empty=True)
        self.identity_seen.append(dict(IDENT))
        if self.at_launch:
            self.at_launch()
        return {"upgrade": self.upgrade, "rollback": self.rollback}[cmd](argv)

    def meta(self, argv, sink):
        name, keys = argv[argv.index("--name") + 1], [argv[i + 1] for i, a in enumerate(argv) if a == "--label-key"]
        if "meta" in self.fail_reads:
            return result(exit_status=3)
        doc = {"schema": "c28-secret-metadata/v1", "namespace": self.w.control_ns, "name": name, "found": False}
        if name.endswith("-tls"):
            doc.update(found=True, **self.tls)
        for r in self.revisions:
            if name == f"sh.helm.release.v1.{self.w.release}.v{r['revision']}" and not r.get("gone"):
                labels = {"name": self.w.release, "owner": "helm", "version": str(r["revision"]),
                          "status": r["status"], **r["labels"]}
                doc.update(found=True, uid=r["uid"], resourceVersion=r.get("version", "7"),
                           labels={k: v for k, v in labels.items() if k in keys})
        sink(json.dumps(doc).encode())
        return result()

    def label(self, argv):
        if "--labels" not in argv:
            return {}
        k, v = argv[argv.index("--labels") + 1].split("=", 1)
        return {k: v}

    def upgrade(self, argv):
        n, mode = self.revisions[-1]["revision"] + 1, self.mode
        if mode == "lost":
            return result(exit_status=1)
        if mode == "hang":
            return result(exit_kind="signaled", exit_status=15, deadline_exceeded=True, signals_sent=["TERM"])
        if mode == "foreign":
            self.revisions[-1]["status"] = "superseded"
            self.revisions.append(self.rev(n, "deployed", "Upgrade complete"))
            return result(exit_status=1)
        status, text = {"fail": ("failed", f"timed out waiting: {MARKER}"),
                        "pending": ("pending-upgrade", "Preparing upgrade")}.get(mode, ("deployed", "Upgrade complete"))
        if status == "deployed":
            self.revisions[-1]["status"] = "superseded"
            self.w.set_forecaster("to")
        if mode == "storage-swap":
            self.revisions[0]["uid"] = "storage-uid-swapped"
        if mode == "storage-gone":
            self.revisions[0]["gone"] = True
        self.revisions.append(self.rev(n, status, text, self.label(argv)))
        if mode == "pending":
            return result(exit_kind="signaled", exit_status=9, deadline_exceeded=True, signals_sent=["TERM", "KILL"])
        if mode == "leftover":
            return result(group_empty=None, survivors=True)
        return result(exit_status=0 if status == "deployed" else 1)

    def rollback(self, argv):
        dest, n, mode = int(argv[3]), self.revisions[-1]["revision"] + 1, self.mode
        if mode == "lost":
            return result(exit_status=1)
        if mode == "hang":
            return result(exit_kind="signaled", exit_status=15, deadline_exceeded=True, signals_sent=["TERM"])
        source = next(r for r in self.revisions if r["revision"] == dest)
        for r in self.revisions:
            if r["status"] == "deployed":
                r["status"] = "superseded"
        text = "Upgrade complete" if mode == "foreign" else f"Rollback to {dest}"
        self.revisions.append(self.rev(n, "failed" if mode == "fail" else "deployed", text, source["labels"]))
        if mode != "fail":
            self.w.set_forecaster("from")
        if mode == "pending":                                  # the revision is written, then helm is killed
            return result(exit_kind="signaled", exit_status=9, deadline_exceeded=True, signals_sent=["TERM", "KILL"])
        return result(exit_status=1 if mode == "fail" else 0)


def renderings(release, control_ns, ns, to_image):
    full = f"{release}-predictive-autoscaler"
    meta = lambda name, **lab: {"name": name, "namespace": control_ns,  # noqa: E731
                                "labels": {"app.kubernetes.io/instance": release, **lab}}
    dep = {"apiVersion": "apps/v1", "kind": "Deployment",
           "metadata": meta(f"{full}-forecaster", **{"app.kubernetes.io/component": "forecaster"}),
           "spec": {"replicas": 1, "selector": {"matchLabels": {"app": "forecaster"}},
                    "template": {"metadata": {"labels": {"app": "forecaster"}},
                                 "spec": {"serviceAccountName": f"{full}-forecaster",
                                          "containers": [{"name": "forecaster", "image": OLD_IMAGE,
                                                          "env": [{"name": "LOG_LEVEL", "value": "info"}],
                                                          "ports": [{"containerPort": 8443}]}]}}}}
    frm = [{"apiVersion": "v1", "kind": "ServiceAccount", "metadata": meta(f"{full}-forecaster")},
           {"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role", "metadata": meta(f"{full}-operator"),
            "rules": [{"apiGroups": ["apps"], "resources": ["deployments"], "verbs": ["get", "list", "watch"]}]},
           {"apiVersion": "v1", "kind": "ConfigMap", "metadata": meta(f"{full}-config"), "data": {"a": "1"}},
           {"apiVersion": "v1", "kind": "Secret", "metadata": meta(f"{full}-forecaster-tls"),
            "type": "kubernetes.io/tls", "data": {"tls.key": MARKER}},
           dep]
    to = copy.deepcopy(frm)
    ctr = to[-1]["spec"]["template"]["spec"]["containers"][0]
    ctr["image"] = to_image
    ctr["env"].append({"name": "WATCH_NAMESPACES", "value": ns})
    return frm, to


class RW(W):
    """The installed demonstration plus the release as Helm installed it, and the record's release_upgrade section."""
    EXTRA = {}                                             # more of the release_upgrade section (another change set)
    TREES = "/evidence"

    def make_docs(self):
        return renderings(self.release, self.control_ns, self.ns, self.to_image)

    def __init__(self, world):  # noqa: F811
        tmp = world.tmp
        files = {}
        for name, body in (("values-1.yaml", "a: 1\n"), ("values-2.yaml", "a: 2\n"), (HELM, "helm"), (META, "meta")):
            (tmp / name).write_text(body)
            files[name] = (str(tmp / name), hashlib.sha256(body.encode()).hexdigest())
        cfg = {"from": {"revision": 1, "commit": "f" * 40, "values": files["values-1.yaml"][0],
                        "values_sha256": files["values-1.yaml"][1]},
               "to": {"values": files["values-2.yaml"][0], "values_sha256": files["values-2.yaml"][1]},
               "helm": {"binary": files[HELM][0], "sha256": files[HELM][1], "version": "v3.19.0", "timeout": "5m",
                        "kube_version": "1.35.9"},
               "metadata_reader": {"binary": files[META][0], "sha256": files[META][1]}, **self.EXTRA}

        def build():
            return world(release_upgrade=cfg)
        build.api, build.tmp = world.api, world.tmp
        super().__init__(build)
        p = demo_params()
        self.release, self.control_ns, self.ns = p["release"], p["control_namespace"], p["namespace"]
        import prepare
        self.to_image = prepare._section(X.load_record(self.path, ("prepare",)))["release"]["statistical_image"]
        self.from_docs, self.to_docs = self.make_docs()
        self.helm = FakeHelm(self, self.from_docs, self.to_docs)
        for d in self.from_docs:
            if d["kind"] == "Deployment":
                self.api.put({"apiVersion": "apps/v1", "kind": "Deployment", "metadata": copy.deepcopy(d["metadata"]),
                              "spec": served(d["spec"])})
        self.api.put({"apiVersion": "v1", "kind": "Pod", "metadata": {
            "name": f"{self.release}-forecaster-0", "namespace": self.control_ns,
            "labels": {"app.kubernetes.io/instance": self.release}},
            "spec": {"nodeName": "worker-s", "containers": [{"name": "forecaster"}]},
            "status": {"phase": "Running", "containerStatuses": [{"name": "forecaster", "restartCount": 0}]}})
        self.checkout, self.role_perm, self.trees, self.tree_edited = [], {}, {}, False

    def set_forecaster(self, which):
        docs = self.from_docs if which == "from" else self.to_docs
        self.api.obj("Deployment", docs[-1]["metadata"]["name"], self.control_ns)["spec"] = served(docs[-1]["spec"])

    def ctx(self):
        if not hasattr(self, "helm"):                      # W's own constructor: the image-roll context
            return super().ctx()
        record = X.load_record(self.path, ("prepare",))

        def permission_check():
            self.perm_calls += 1
            return {role: self.role_perm.get(role, self.perm(self.perm_calls)) for role in R.ROLES}

        def charts(commit):
            which = "from" if commit == "f" * 40 else "to"
            if self.tree_edited:                           # chart_artifact looks at every file each time (its own test)
                raise X.StagingError("the extracted chart does not equal the chart tree")
            return {"commit": commit, "tree": self.trees.get(which, which[0] * 40), "archive_sha256": which[0] * 64,
                    "dir": f"{self.TREES}/{which}-tree/charts/predictive-autoscaler", "files": 12}
        return R.Ctx(record, record.kube(self.api), runner=self.helm, charts=charts,
                     permission_check=permission_check, checkout=lambda: list(self.checkout))

    def plan(self, fn=R.plan_upgrade, name="plan-upgrade"):
        c = self.ctx()
        plan = fn(c)
        return plan, X.save_plan(c.record, R.HELPER, plan, name)

    def upgrade(self):
        _plan, saved = self.plan()
        return R.apply_upgrade(self.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])

    def rollback(self):
        _plan, saved = self.plan(R.plan_rollback, "plan-rollback")
        return R.apply_rollback(self.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])

    def events(self):
        return [e["event"] for e in X.receipts(self.ctx().record, R.HELPER)]

    def everything_written(self):
        """Every byte under the test's directory (plans, receipts, records, the lock)."""
        out = []
        for root, _dirs, names in os.walk(self.tmp):
            for n in names:
                with open(os.path.join(root, n), "rb") as fh:
                    out.append(fh.read())
        return b"\n".join(out)


def tree_digest(root):
    """Every file under a directory, by relative path and content."""
    h = hashlib.sha256()
    for base, dirs, names in os.walk(root):
        dirs.sort()
        for n in sorted(names):
            p = os.path.join(base, n)
            with open(p, "rb") as fh:
                h.update(os.path.relpath(p, root).encode() + b"\0" + fh.read() + b"\0")
    return h.hexdigest()


@pytest.fixture(scope="module")
def prepared(tmp_path_factory):
    """ONE prepared installation for the module (preparing it is most of a test's cost), kept IMMUTABLE: a pristine
    copy of its directory and a pristine copy of every in-memory object (the fake cluster, its controller, the fake
    Helm, the counters). Records and journals name absolute paths, so each test works in the SAME directory, emptied
    and refilled from the pristine copy first."""
    home = tmp_path_factory.mktemp("release-world")
    work, keep = home / "work", home / "pristine"
    work.mkdir()
    base = RW(build_world(work, PF.fake2.FakeApi2()))
    shutil.copytree(work, keep)
    return {"work": work, "keep": keep, "world": copy.deepcopy(base), "digest": tree_digest(keep)}


def fresh_world(prepared):
    """A test's own world: the working directory restored file for file, and its own copy of every object."""
    shutil.rmtree(prepared["work"])
    shutil.copytree(prepared["keep"], prepared["work"])
    return copy.deepcopy(prepared["world"])


@pytest.fixture
def w(prepared):
    return fresh_world(prepared)


@pytest.fixture(autouse=True)
def not_asked_again(monkeypatch):
    """What does not answer the last look is asked again for some seconds: only the tests that are about this wait for it."""
    monkeypatch.setattr(R, "AGAIN_S", 0)
    monkeypatch.setattr(R, "LOOKS", 1)


def test_every_test_gets_the_same_pristine_world_whatever_ran_before(prepared):
    first = fresh_world(prepared)
    first.helm.mode = "fail"
    with pytest.raises(X.StagingError):
        first.upgrade()
    first.perm_calls, first.role_perm["trainer"] = 99, {"verdict": "refused"}
    first.api.obj("Deployment", first.from_docs[-1]["metadata"]["name"], first.control_ns)["spec"]["replicas"] = 7
    first.from_docs.clear()
    assert first.lock() and first.events() and len(first.helm.revisions) == 2
    second = fresh_world(prepared)
    assert second.events() == [] and not second.lock() and second.helm.calls == [] and second.helm.mode == "ok"
    assert len(second.helm.revisions) == 1 and second.perm_calls == 0 and second.role_perm == {}
    assert second.api is not first.api and second.helm is not first.helm and second.helm.w is second
    assert second.api.obj("Deployment", second.from_docs[-1]["metadata"]["name"], second.control_ns)["spec"][
        "replicas"] == 1
    assert second.ctl in second.api.on_poll and first.ctl not in second.api.on_poll
    assert tree_digest(prepared["work"]) == tree_digest(prepared["keep"]) == prepared["digest"]
    assert second.plan()[0]["problems"] == []              # and it is a working installation
    assert tree_digest(prepared["keep"]) == prepared["digest"]      # using a world never touches the pristine copy


# --- the plan ---------------------------------------------------------------------------------------------------------

def test_the_upgrade_plan_binds_what_was_reviewed_and_is_deterministic(w):
    plan, saved = w.plan()
    assert plan["problems"] == [] and plan["kind"] == "upgrade"
    again, saved2 = w.plan()
    assert saved2["plan_digest"] == saved["plan_digest"]
    a = plan["actions"][0]
    op = plan["operation"]
    assert a["argv"] == [w.helm_path(), "upgrade", w.release, "/evidence/to-tree/charts/predictive-autoscaler",
                         "--namespace", w.control_ns, "--kubeconfig", "/home/ops/.kube/eval-prod.yaml",
                         "--kube-context", "prodcluster", "-f", str(w.tmp / "values-2.yaml"), "--wait", "--timeout",
                         "5m", "--labels", f"c28.devkuban.com/release-op={op}"]
    assert not [x for x in a["argv"] if x.split("=")[0] in R.FORBIDDEN] and a["deadline_s"] == 390
    assert R.argv_problems(w.ctx(), a["argv"], "upgrade", R.UPGRADE_OPTIONS) == []
    assert (a["from_revision"], a["expected_revision"], a["rollback_to"]) == (1, 2, 1)
    assert plan["history"] == [{"revision": 1, "status": "deployed", "chart": "predictive-autoscaler-0.9.0",
                                "app_version": "0.9.0", "description_class": "Install complete",
                                "description_sha256": hashlib.sha256(b"Install complete").hexdigest()}]
    assert plan["storage"] == {"revision": 1, "name": f"sh.helm.release.v1.{w.release}.v1", "uid": "storage-uid-1",
                               "resourceVersion": "7"}
    assert plan["tls"] == {"name": f"{w.release}-predictive-autoscaler-forecaster-tls", "uid": "tls-uid-1",
                           "resourceVersion": "41"}
    d = plan["difference"]
    assert (d["added"], d["removed"], d["changed"]) == ([], [], [d["forecaster"]])
    assert (d["from_image"], d["to_image"]) == (OLD_IMAGE, w.to_image)
    assert d["added_env_names"] == ["WATCH_NAMESPACES"]
    tls = f"Secret/{w.control_ns}/{w.release}-predictive-autoscaler-forecaster-tls"
    assert d["tls_exception"] == tls and plan["renders"]["from"]["objects"] == 4
    assert plan["renders"]["from"]["secrets"] == plan["renders"]["to"]["secrets"] == [
        {"key": tls, "type": "kubernetes.io/tls", "data_keys": ["tls.key"]}]
    nothing = {"lookup": {}, "capabilities": {}, "lookup_sha256": {}, "revision": {}, "packed": {}}
    assert plan["live_dependence"] == {"from": nothing, "to": nothing}
    assert plan["charts"]["from"]["tree"] == "f" * 40 and plan["charts"]["to"]["tree"] == "t" * 40
    assert [p["name"] for p in plan["pods"]] == [f"{w.release}-forecaster-0"]
    assert not w.helm.mutating() and not w.lock()                    # planning ran no mutating command
    assert MARKER.encode() not in w.everything_written()


RW.helm_path = lambda self: str(self.tmp / HELM)


def test_the_operation_identifier_follows_what_it_binds(w):
    c = w.ctx()
    frm, to = c.charts("f" * 40), c.charts(c.record.commit)
    op = R.operation_id(c, 1, frm, to)
    assert len(op) == 20 and op == R.operation_id(w.ctx(), 1, frm, to)
    assert op != R.operation_id(c, 2, frm, to) and op != R.operation_id(c, 1, dict(frm, tree="0" * 40), to)
    assert op != R.operation_id(c, 1, frm, dict(to, tree="0" * 40))


def _to_dep(w):
    return w.to_docs[-1]


@pytest.mark.parametrize("change,text", [
    (lambda w: w.to_docs.append({"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding",
                                 "metadata": {"name": "extra", "namespace": w.control_ns}}), "adds RoleBinding"),
    (lambda w: w.to_docs.pop(0), "removes ServiceAccount"),
    (lambda w: w.to_docs[1]["rules"][0]["verbs"].append("patch"), "Role/"),
    (lambda w: w.to_docs[2]["data"].update(a="2"), "ConfigMap/"),
    (lambda w: w.to_docs.insert(0, {"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
                                    "metadata": {"name": "open", "namespace": w.control_ns}}), "adds NetworkPolicy"),
    (lambda w: _to_dep(w)["spec"]["template"]["spec"]["containers"][0].update(command=["sh"]),
     "differs in more than its image"),
    (lambda w: _to_dep(w)["spec"].update(replicas=2), "differs in more than its image"),
    (lambda w: _to_dep(w)["spec"]["template"]["spec"]["containers"][0]["env"].append({"name": "X", "value": "y"}),
     "does not add exactly the one environment entry"),
    (lambda w: _to_dep(w)["spec"]["template"]["spec"]["containers"][0]["env"].pop(),
     "does not add exactly the one environment entry"),
    (lambda w: _to_dep(w)["spec"]["template"]["spec"]["containers"][0]["env"].__setitem__(
        1, {"name": "WATCH_NAMESPACES", "value": "kube-system"}), "does not add exactly the one environment entry"),
    (lambda w: _to_dep(w)["spec"]["template"]["spec"]["containers"][0].update(
        image="harbor.example/autoscaler/statistical@sha256:" + "0" * 64), "not the record's statistical image"),
    (lambda w: _to_dep(w)["spec"]["template"]["spec"]["containers"][0].update(image=OLD_IMAGE),
     "not the record's statistical image"),
    (lambda w: _to_dep(w)["metadata"]["labels"].update({"helm.sh/chart": "predictive-autoscaler-1.0.0"}),
     "differs in more than its image"),
])
def test_any_difference_but_the_two_allowed_ones_refuses_the_plan(w, change, text):
    change(w)
    plan, _saved = w.plan()
    assert any(text in p for p in plan["problems"]), plan["problems"]


@pytest.mark.parametrize("damage,text", [
    (lambda w: w.api.obj("Deployment", w.from_docs[-1]["metadata"]["name"], w.control_ns)["spec"]["template"]["spec"][
        "containers"][0].update(command=["sleep", "1"]), "live only"),
    (lambda w: w.api.obj("Deployment", w.from_docs[-1]["metadata"]["name"], w.control_ns)["spec"]["template"]["spec"]
     .update(nodeSelector={"x": "y"}), "live only"),
    (lambda w: w.api.obj("Deployment", w.from_docs[-1]["metadata"]["name"], w.control_ns)["spec"]["template"]["spec"][
        "containers"][0].update(image=w.to_image), "the live forecaster differs"),
    (lambda w: w.api.obj("Deployment", w.from_docs[-1]["metadata"]["name"], w.control_ns)["spec"]["template"][
        "metadata"].update(annotations={"a": "b"}), "live only"),
    (lambda w: w.helm.revisions.append(w.helm.rev(2, "deployed", "Upgrade complete")), "the newest revision is 2"),
    (lambda w: w.helm.revisions[0].update(status="failed"), "not the one deployed revision"),
    (lambda w: w.helm.revisions[0].update(revision=3), "the newest revision is 3"),
    (lambda w: setattr(w.helm, "version", "v3.18.0"), "helm is v3.18.0"),
    (lambda w: w.helm.revisions[0]["labels"].update(owner="someone"), "was not found as Helm's object"),
    (lambda w: w.helm.revisions[0]["labels"].update(name="another-release"), "was not found as Helm's object"),
    (lambda w: w.helm.tls.clear(), None),
    (lambda w: (w.tmp / "values-2.yaml").write_text("a: 3\n"), "does not have the recorded sha256"),
    (lambda w: w.checkout.append("the executing checkout is not clean"), "not clean"),
    (lambda w: setattr(w, "perm", lambda n: {"verdict": "fail", "write_grants": ["x"]}),
     "replica-write permission is not proven absent"),
])
def test_every_precondition_refuses_the_plan(w, damage, text):
    damage(w)
    if text is None:                                       # a reader's answer without identity is not an answer
        with pytest.raises(R.ReadError, match="not the expected document"):
            w.plan()
        return
    plan, saved = w.plan()
    assert any(text in p for p in plan["problems"]), plan["problems"]
    with pytest.raises(X.StagingError, match="problems"):
        R.apply_upgrade(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])
    assert not w.helm.mutating() and not w.lock() and "intent-1" not in w.events()


@pytest.mark.parametrize("read", ["history", "template", "version", "meta"])
def test_a_failed_read_refuses_to_plan_without_echoing_anything(w, read):
    w.helm.fail_reads.add(read)
    with pytest.raises(R.ReadError) as e:
        w.plan()
    assert MARKER not in str(e.value) and "bytes" in str(e.value)


@pytest.mark.parametrize("read", ["history", "template", "version"])
@pytest.mark.parametrize("wrong", [{"exit_status": 1}, {"exit_kind": "signaled", "exit_status": 15},
                                   {"group_empty": False}, {"group_empty": None}, {"survivors": True},
                                   {"deadline_exceeded": True}, {"output_complete": False},
                                   {"runner_error": "KeyboardInterrupt"}, {"started": False}])
def test_an_answer_from_a_command_that_did_not_end_cleanly_is_not_used(w, read, wrong):
    w.helm.dirty_reads[read] = wrong                        # the answer is complete and well-formed all the same
    with pytest.raises(R.ReadError, match="gave no usable answer"):
        w.plan()


def test_an_answer_larger_than_its_bound_is_refused_not_truncated(w):
    w.helm.version = "v3.19.0" + " " * 5000                  # helm version's answer is bounded at 256 bytes
    with pytest.raises(R.ReadError, match="over the bound True"):
        w.plan()


# --- apply: the outcome table -----------------------------------------------------------------------------------------

def test_an_applied_upgrade_is_bound_by_its_own_revision_and_releases_the_lock(w):
    seen = {}
    w.helm.at_launch = lambda: seen.update(events=w.events(), lock=w.lock())
    r = w.upgrade()
    assert seen == {"events": ["intent-1", "helm-launch"], "lock": True}          # durable before helm could act
    assert w.events() == ["intent-1", "helm-launch", "helm-storage", "step-1"] and not w.lock()
    d = r["data"]
    assert d["result"] == "applied" and d["post"] == {"revision": 2, "uid": "storage-uid-2",
                                                       "storage": f"sh.helm.release.v1.{w.release}.v2"}
    assert d["op"] == "helm-upgrade" and d["context"]["release_op"] and d["pre"] == {"revision": 1,
                                                                                      "storage_uid": "storage-uid-1"}
    assert len(w.helm.mutating()) == 1 and MARKER.encode() not in w.everything_written()
    assert X.open_intents(X.receipts(w.ctx().record, R.HELPER)) == []
    plan, _ = w.plan()                                                              # the installed revision moved on
    assert any("the newest revision is 2" in p for p in plan["problems"])


@pytest.mark.parametrize("mode,classification", [
    ("fail", "failed"), ("pending", "unresolved"), ("lost", "unresolved"), ("hang", "unresolved"),
    ("foreign", "foreign"), ("leftover", "unknown"), ("storage-swap", "foreign"), ("storage-gone", "unknown"),
])
def test_everything_but_applied_keeps_the_lock_and_is_never_retried(w, mode, classification):
    w.helm.mode = mode
    with pytest.raises(X.StagingError, match=f"is {classification}"):
        w.upgrade()
    assert w.lock() and len(w.helm.mutating()) == 1
    assert [e for e in w.events() if e.startswith(("intent-", "step-", "helm-o"))] == ["intent-1", "helm-outcome"]
    out = X.last(X.receipts(w.ctx().record, R.HELPER), "helm-outcome")["data"]
    assert out["classification"] == classification and out["step"] == "1"
    assert MARKER.encode() not in w.everything_written()             # not even the failure's description
    with pytest.raises(X.StagingError, match="exists"):              # nothing can start under the kept lock
        w.upgrade()
    assert len(w.helm.mutating()) == 1


def test_a_read_that_fails_after_the_launch_is_unknown_not_a_guess(w):
    w.helm.at_launch = lambda: w.helm.fail_reads.add("history")
    with pytest.raises(X.StagingError, match="is unknown"):
        w.upgrade()
    assert w.lock() and "step-1" not in w.events()


def test_a_command_that_was_never_released_did_not_execute_and_may_be_planned_again(w):
    w.helm.mode = "unrecorded"
    with pytest.raises(X.StagingError, match="never released .OSError.: nothing was executed"):
        w.upgrade()
    assert w.events() == ["intent-1", "step-1"] and not w.lock()
    step = X.last(X.receipts(w.ctx().record, R.HELPER), "step-1")["data"]
    assert step["result"] == "not-applied" and len(w.helm.revisions) == 1
    w.helm.mode = "ok"
    assert w.upgrade()["data"]["result"] == "applied" and w.events()[-1] == "step-2"


def test_the_same_operation_is_never_submitted_twice(w):
    w.helm.mode = "lost"
    with pytest.raises(X.StagingError, match="is unresolved"):
        w.upgrade()
    os.unlink(PF.lock_file(w.ctx().record))                     # even if somebody removed the lock by hand
    X.receipt(w.ctx().record, R.HELPER, "reconciled-1", {"observed": "unresolved-by-hand"})
    plan, saved = w.plan()
    assert any("already submitted" in p for p in plan["problems"])
    with pytest.raises(X.StagingError, match="problems"):
        R.apply_upgrade(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])
    assert len(w.helm.mutating()) == 1


def test_a_plan_that_no_longer_matches_the_live_state_is_refused_before_anything_is_journalled(w):
    _plan, saved = w.plan()
    w.api.obj("Pod", f"{w.release}-forecaster-0", w.control_ns)["status"]["containerStatuses"][0]["restartCount"] = 1
    with pytest.raises(X.StagingError, match="no longer produces the reviewed plan"):
        R.apply_upgrade(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])
    assert w.events() == [] and not w.lock() and not w.helm.mutating()


# --- rollback after an applied upgrade --------------------------------------------------------------------------------

def test_a_rollback_after_an_applied_upgrade_is_a_new_revision_bound_by_our_own_clean_run(w):
    w.upgrade()
    plan, _saved = w.plan(R.plan_rollback, "plan-rollback")
    assert plan["problems"] == [] and (plan["kind"], plan["form"], plan["lock_sha256"]) == ("rollback", "applied", "")
    a = plan["actions"][0]
    assert a["argv"] == [w.helm_path(), "rollback", w.release, "1", "--namespace", w.control_ns, "--kubeconfig",
                         "/home/ops/.kube/eval-prod.yaml", "--kube-context", "prodcluster", "--wait", "--timeout", "5m"]
    assert (a["from_revision"], a["expected_revision"], a["destination"]) == (2, 3, 1)
    assert any("restores the unfixed forecaster" in n for n in plan["notes"])
    r = w.rollback()
    assert r["data"]["result"] == "applied" and r["data"]["post"]["revision"] == 3 and not w.lock()
    assert w.events()[-4:] == ["intent-2", "helm-launch", "helm-storage", "step-2"]
    assert [x["description"] for x in w.helm.revisions] == ["Install complete", "Upgrade complete", "Rollback to 1"]
    assert len(w.helm.mutating()) == 2 and MARKER.encode() not in w.everything_written()
    up, _ = w.plan()                                       # revision 3 is not the record's installed revision
    assert any("the newest revision is 3" in p for p in up["problems"])
    # A second rollback is refused because of the revision. The live objects are the older version's now, and nobody is told
    # to put them back to the one that was just taken away.
    problems = w.plan(R.plan_rollback, "plan-rollback")[0]["problems"]
    assert "the newest revision is 3, not the upgrade's revision 2" in problems and R.BY_HAND not in problems, problems
    assert any("the live forecaster differs" in p for p in problems), problems


def test_a_stopped_load_keeps_nobody_from_changing_or_taking_back_the_release(w, monkeypatch):
    """The observer stops the traffic when a new release is wrong. The rollback was refused then, because the generator
    had no replica (rehearsal of 2026-12-26). What verify allows at rest: test_prepare_demo.py."""
    import prepare
    real, asked = prepare.verify, []
    monkeypatch.setattr(prepare, "verify", lambda *a, **k: (asked.append(k), real(*a, **k))[1])
    w.upgrade()
    assert w.plan(R.plan_rollback, "plan-rollback")[0]["problems"] == []
    assert len(asked) >= 2 and all(k == {"at_rest": True} for k in asked)


@pytest.mark.parametrize("mode,classification", [("fail", "failed"), ("lost", "unresolved"), ("hang", "unresolved"),
                                                 ("foreign", "foreign"), ("pending", "unresolved")])
def test_a_rollback_that_is_not_proven_ours_keeps_the_lock(w, mode, classification):
    w.upgrade()
    w.helm.mode = mode
    with pytest.raises(X.StagingError, match=f"is {classification}"):
        w.rollback()
    assert w.lock() and len(w.helm.mutating()) == 2 and w.events()[-1] == "helm-outcome"
    out = X.last(X.receipts(w.ctx().record, R.HELPER), "helm-outcome")["data"]
    assert (out["op"], out["classification"]) == ("helm-rollback", classification)
    if mode == "pending":                                  # the revision exists, deployed, as a rollback: not enough
        assert "provenance is ambiguous" in out["why"] and w.helm.revisions[-1]["status"] == "deployed"


def test_there_is_nothing_to_roll_back_before_an_upgrade_of_this_record(w):
    plan, saved = w.plan(R.plan_rollback, "plan-rollback")
    assert any("the newest revision is 1, not the upgrade's revision 2" in p for p in plan["problems"])
    with pytest.raises(X.StagingError, match="problems"):
        R.apply_rollback(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])
    assert not w.helm.mutating() and w.events() == []


def test_a_rollback_plan_refuses_a_revision_or_a_forecaster_that_is_not_this_records_upgrade(w):
    w.upgrade()
    w.set_forecaster("from")                               # the live forecaster is not what the upgrade installed
    assert any("the live forecaster differs" in p for p in w.plan(R.plan_rollback, "plan-rollback")[0]["problems"])
    w.set_forecaster("to")
    w.helm.revisions[-1]["labels"] = {R.OP_LABEL: "0" * 20}     # revision 2 belongs to another operation
    assert any("does not carry this record's operation identifier" in p
               for p in w.plan(R.plan_rollback, "plan-rollback")[0]["problems"])


TO = "the storage Secret of revision 1, to which the rollback returns, was "
GONE, REPLACED = f"{TO}not found as Helm's object for this release", f"{TO}replaced since this operation's upgrade recorded it"
# what may have become of the storage Secret of the revision that a rollback returns to
DESTINATION = {
    "replaced": (lambda w: w.helm.revisions[0].update(uid="storage-uid-somebodys"), REPLACED),
    "gone": (lambda w: w.helm.revisions[0].update(gone=True), GONE),
    "not Helm's": (lambda w: w.helm.revisions[0]["labels"].update(owner="someone"), GONE),
    "pruned by Helm (--history-max)": (lambda w: w.helm.revisions.pop(0), GONE)}
# and of that of the newest revision, which it leaves
STORED = {**DESTINATION, "the newest one replaced": (
    lambda w: w.helm.revisions[-1].update(uid="storage-uid-somebodys"),
    "the newest revision's storage Secret is not the one that this helper saw first")}


@pytest.mark.parametrize("what", STORED)
def test_a_rollback_knows_both_storage_objects_from_the_upgrade(w, what):
    """What Helm does is in these two, and nothing here reads them. Somebody replaced one after the review: planning again
    said [], and applying the reviewed plan (of the destination) or the new one said `applied`."""
    change, text = STORED[what]
    w.upgrade()
    plan, reviewed = w.plan(R.plan_rollback, "plan-rollback")
    assert plan["problems"] == [] and plan["destination"] == {
        "revision": 1, "name": f"sh.helm.release.v1.{w.release}.v1", "uid": "storage-uid-1", "resourceVersion": "7"}
    change(w)
    again, now = w.plan(R.plan_rollback, "plan-rollback")
    assert any(text in p for p in again["problems"]), again["problems"]
    for saved in (reviewed, now):                            # the reason is said, and not only that the digest is another one
        with pytest.raises(X.StagingError, match=re.escape(text)):
            R.apply_rollback(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])
    assert len(w.helm.mutating()) == 1 and w.events()[-1] == "step-1" and not w.lock()


def test_a_rollback_names_what_was_changed_by_hand_and_what_it_puts_back(w):
    """In an emergency somebody stops the bad operator by hand, and then no plan could be made, for no reason that was said."""
    w.upgrade()
    notes = " ".join(w.plan(R.plan_rollback, "plan-rollback")[0]["notes"])
    assert "what was changed by hand since then is gone, and so is a certificate that was renewed, with its key" in notes
    w.api.obj("Deployment", w.from_docs[-1]["metadata"]["name"], w.control_ns)["spec"]["replicas"] = 0
    problems = w.plan(R.plan_rollback, "plan-rollback")[0]["problems"]
    assert len(problems) == 2 and "spec.replicas: the values differ" in problems[1] and problems[0] == R.BY_HAND, problems


def storage_object(revision, **change):
    return lambda w: w.helm.revisions[revision - 1].update(change)


def foreign_revision(w):
    """Somebody else ran Helm, and it is through."""
    if len(w.helm.revisions) < 3:
        w.helm.revisions[-1]["status"] = "superseded"
        w.helm.revisions.append(w.helm.rev(len(w.helm.revisions) + 1, "deployed", "Upgrade complete"))


def period_elsewhere(w):
    w.api.put({"kind": "Lease", "metadata": {"name": f"{T.PREFIX}-trigger-act1", "namespace": w.control_ns,
                                             "labels": {T.ROLE_LABEL: T.WATCHDOG}}})


def goes_active(w):
    w.api.obj("PredictiveAutoscaler", "c28-demo-pa-n", w.ns)["spec"]["mode"] = "Active"


def an_hpa(w):
    w.api.put({"apiVersion": "autoscaling/v2", "kind": "HorizontalPodAutoscaler", "metadata": {"name": "somebodys", "namespace": w.ns},
               "spec": {"scaleTargetRef": {"apiVersion": "apps/v1", "kind": "Deployment", "name": "c28-demo-pa-n"}, "maxReplicas": 9}})


def a_new_kind(w):
    """Somebody installs a controller whose API was not there when the plan was made, and gives it a target."""
    w.api.groups.append("autoscaling.alibabacloud.com")
    w.api.put({"apiVersion": "autoscaling.alibabacloud.com/v1beta1", "kind": "CronHorizontalPodAutoscaler",
               "metadata": {"name": "somebodys", "namespace": w.ns}, "spec": {"scaleTargetRef": {
                   "apiVersion": "apps/v1", "kind": "Deployment", "name": "c28-demo-pa-n"}, "jobs": []}})


def own_kubeconfig(w):
    """The kubeconfig that the record names, as a file of this test: the record names one of this host otherwise."""
    path = w.tmp / "kubeconfig.yaml"
    if w.ctx().k["path"] != str(path):
        path.write_text("the cluster of every proof")
        with open(w.path) as fh:
            doc = json.load(fh)
        with open(w.path, "w") as fh:
            json.dump(dict(doc, kubeconfig=dict(doc["kubeconfig"], path=str(path))), fh)
    return path


def by_hand(w):
    """Somebody edits the forecaster's Deployment."""
    dep = w.api.obj("Deployment", w.from_docs[-1]["metadata"]["name"], w.control_ns)
    dep["spec"]["template"]["spec"]["containers"][0]["env"] = [{"name": "LOG_LEVEL", "value": "debug"}]
    dep["metadata"]["generation"] = dep["metadata"].get("generation", 1) + 1      # as every API server does


# what may change while a plan is proven: (the change, what is said of it, the ways to Helm that it stops)
WAYS, BOUND = ["upgrade", "rollback", "guarded rollback"], "it is not what the plan has bound"
OTHER = "is not the one that this command began with"
MEANWHILE = {
    "the storage Secret of revision 1 is replaced": (storage_object(1, uid="somebodys"), f"(storage|destination): {BOUND}", WAYS),
    "the storage Secret of revision 1 is edited": (storage_object(1, version="8"), f"(storage|destination): {BOUND}", WAYS),
    "the storage Secret of revision 1 is gone": (storage_object(1, gone=True), "was not found as Helm's object", WAYS),
    "the storage Secret of revision 2 is replaced": (storage_object(2, uid="somebodys"), f"storage: {BOUND}", WAYS[1:]),
    "the storage Secret of revision 2 is edited": (storage_object(2, version="8"), f"storage: {BOUND}", WAYS[1:]),
    "the storage Secret of revision 2 is gone": (storage_object(2, gone=True), "does not carry this record's operation", WAYS[1:]),
    "somebody else runs Helm": (foreign_revision, "the newest revision is [23]", WAYS),
    "the forecaster is edited": (by_hand, f"(the live forecaster differs from the rendering|forecaster: {BOUND})", WAYS),
    "its certificate is replaced": (lambda w: w.helm.tls.update(uid="tls-uid-2"), f"tls: {BOUND}", WAYS[:1]),
    "a period is opened on another host": (period_elsewhere, "an Active period is open", WAYS),
    "the lock file is deleted": (lambda w: os.unlink(PF.lock_file(w.ctx().record)), f"the lock file {OTHER}", WAYS),
    "the kubeconfig is written anew": (lambda w: own_kubeconfig(w).write_text("another cluster"), f"the kubeconfig {OTHER}", WAYS),
    # The rest only an upgrade has to wait for. What Helm does not read for a rollback, or what no version of the release
    # changes, is no reason to keep a bad one: test_an_emergency_rollback_...
    "an autoscaler goes to Active": (goes_active, "c28-demo-pa-n is Active, not Recommend", WAYS[:1]),
    "another load appears": (lambda w: w.api.put(gen_pod("another-0", "somebodys")), "one generator-like workload at a time",
                             WAYS[:1]),
    "another autoscaler takes a target": (an_hpa, "HorizontalPodAutoscaler/demo/somebodys", WAYS[:1]),
    "another kind of autoscaler comes, and takes a target": (a_new_kind, "CronHorizontalPodAutoscaler/demo/somebodys", WAYS[:1]),
    "the new values are edited": (lambda w: (w.tmp / "values-2.yaml").write_text("a: 3\n"), "does not have the recorded sha256",
                                  WAYS[:1]),
    "the extracted chart is edited": (lambda w: setattr(w, "tree_edited", True), "does not equal the chart tree", WAYS[:1]),
    "the chart is another one": (lambda w: w.trees.update(to="9" * 40), "the chart of .* is another one", WAYS[:1]),
    "the checkout is not clean": (lambda w: w.checkout.append("the checkout is dirty"), "the checkout is dirty", WAYS[:1]),
    "another helper leaves an intent open": (
        lambda w: X.receipt(w.ctx().record, "legacy", "intent-7", {"op": "x"}), r"unknown outcomes {'legacy': \['7'\]}",
        WAYS[:1]),
    "the history cannot be read": (lambda w: w.helm.fail_reads.add("history"), "the last look has no answer: helm history", WAYS),
    "no Secret can be read": (lambda w: w.helm.fail_reads.add("meta"), "the last look has no answer: the Secret metadata", WAYS)}


@pytest.mark.parametrize("way, what", [(way, what) for what, (_c, _t, ways) in MEANWHILE.items() for way in ways])
def test_helm_does_not_run_on_what_has_changed_while_the_plan_was_proven(rec, monkeypatch, way, what):
    """The proofs take minutes, and the plan had read all this before them. Helm rolled back to a storage object that nobody
    had reviewed, upgraded a release that somebody else had upgraded meanwhile, and was given values that nobody had read."""
    w, (change, why, _ways), real = rec, MEANWHILE[what], X.receipt
    own_kubeconfig(w)
    saved = ready_for(w, way)
    runs, step = len(w.helm.identity_seen), str(len(X._steps(X.receipts(w.ctx().record, R.HELPER))) + 1)

    def receipt(record, helper, event, data):
        if event == f"intent-{step}":                        # the plan was made again and accepted: only the last look is left
            change(w)
        return real(record, helper, event, data)
    with monkeypatch.context() as m, pytest.raises(
            X.StagingError, match=rf"the Helm command was never released \(.*{why}.*\): nothing was executed"):
        m.setattr(X, "receipt", receipt)
        applied(w, way.split()[-1], saved)
    outcome = X._steps(X.receipts(w.ctx().record, R.HELPER))[step]["outcome"]
    assert len(w.helm.identity_seen) == runs and outcome["result"] == "not-applied"
    assert re.search(why, outcome["post"]["runner"])         # and the journal says why, and so does the report
    assert R.status(w.ctx())["last_command_never_released"] == {"step": step, "why": outcome["post"]["runner"]}
    assert what == "the lock file is deleted" or bool(w.lock()) == (way == "guarded rollback")     # of the upgrade that failed


@pytest.mark.parametrize("what", [what for what, (_c, _t, ways) in MEANWHILE.items() if ways == WAYS[:1] and "certificate" not in what])
@pytest.mark.parametrize("way", WAYS[1:])
def test_an_emergency_rollback_is_not_held_up_by_what_does_not_concern_it(rec, monkeypatch, way, what):
    """The bad version runs on while the plan is proven. A new file in the checkout, an edit of the values that Helm does not
    open for a rollback, or another helper that was in the middle of a step stopped every rollback at the gate."""
    w = rec
    saved = ready_for(w, way)
    at_the_last_look(w, monkeypatch, lambda: MEANWHILE[what][0](w))
    waits = way == "guarded rollback" and "an intent" in what      # the lock file of the upgrade that failed: for that helper
    through = r"the rollback is applied \(revision 3\), and Helm is not run again. But .*: the lock stays; run legacy.py recover " \
              "first. A lock file of this run that is still there after that goes with recover-plan and recover"
    with pytest.raises(X.StagingError, match=through) if waits else contextlib.nullcontext():
        assert applied(w, "rollback", saved)["result"] == "applied"
    assert [r["status"] for r in w.helm.revisions[2:]] == ["deployed"] and "step-2" in w.events() and bool(w.lock()) == waits
    if waits:                                                # and it is as it says
        monkeypatch.undo()
        X.receipt(w.ctx().record, "legacy", "reconciled-7", {"observed": "done"})
        recover(w)
        assert not w.lock() and len(w.helm.mutating()) == 2


def at_the_last_look(w, monkeypatch, then):
    """then() runs when the plan was made again and accepted, and the intent is written."""
    step, real = str(len(X._steps(X.receipts(w.ctx().record, R.HELPER))) + 1), X.receipt

    def receipt(record, helper, event, data):
        if event == f"intent-{step}":
            then()
        return real(record, helper, event, data)
    monkeypatch.setattr(X, "receipt", receipt)
    return step


@pytest.mark.parametrize("way, what", [("upgrade", "the values"), ("upgrade", "the chart"), *(
    (way, what) for way in WAYS for what in ("helm itself", "the kubeconfig"))])
def test_the_files_that_helm_opens_next_are_looked_at_last(rec, monkeypatch, way, what):
    """They came first, before some fifty requests to the cluster: Helm was given what somebody wrote in those seconds. Here
    it is written when the last of these requests, that of a storage Secret, is on its way."""
    w, kubeconfig = rec, own_kubeconfig(rec)
    saved, runs, meta = ready_for(w, way), len(w.helm.identity_seen), w.helm.meta

    def edited():
        if what == "the chart":
            w.tree_edited = True
        else:
            path = {"the values": w.tmp / "values-2.yaml", "the kubeconfig": kubeconfig, "helm itself": w.tmp / HELM}[what]
            path.chmod(0o700)
            path.write_text("another one\n")

    def on_its_way(argv, sink):
        edited()
        return meta(argv, sink)
    at_the_last_look(w, monkeypatch, lambda: setattr(w.helm, "meta", on_its_way))
    with pytest.raises(X.StagingError, match=rf"the Helm command was never released \(.*(sha256|chart|{OTHER}).*\): nothing"):
        applied(w, way.split()[-1], saved)
    assert len(w.helm.identity_seen) == runs and bool(w.lock()) == (way == "guarded rollback")


def test_an_answer_that_is_no_object_is_a_reason_that_people_can_read(rec, monkeypatch):
    """The gate stayed closed, and the journal said only "KeyError"."""
    w, saved = rec, ready_for(rec, "upgrade")

    def nonsense(_c):
        raise KeyError("somebody's words")
    step = at_the_last_look(w, monkeypatch, lambda: monkeypatch.setattr(R, "period_problems", nonsense))
    with pytest.raises(X.StagingError, match=r"never released \(the last look has no answer: KeyError\): nothing was executed"):
        applied(w, "upgrade", saved)
    entry = X._steps(X.receipts(w.ctx().record, R.HELPER))[step]["outcome"]
    assert entry["post"]["runner"] == "the last look has no answer: KeyError" and not w.helm.identity_seen and not w.lock()


@pytest.mark.parametrize("seconds", [59, 61])
@pytest.mark.parametrize("way, first", [("upgrade", "conditions"), *((way, "period_problems") for way in WAYS)])
def test_a_look_that_took_long_is_none(rec, monkeypatch, way, first, seconds):
    """The helper was stopped in it with Ctrl-Z, or the host slept. An hour later it went on, and Helm ran on what had been
    seen before. This clock goes on while a host sleeps."""
    w, real, took = rec, getattr(R, first), [0]
    saved, runs = ready_for(w, way), len(w.helm.identity_seen)

    def clock(which):
        assert which == time.CLOCK_BOOTTIME
        return 1000.0 + took[0]

    def slow(*args):
        took[0] += seconds
        return real(*args)
    at_the_last_look(w, monkeypatch, lambda: (monkeypatch.setattr(R.time, "clock_gettime", clock),
                                              monkeypatch.setattr(R, first, slow)))
    if seconds < R.LOOK_S:
        assert applied(w, way.split()[-1], saved)["result"] == "applied"
        return
    with pytest.raises(X.StagingError, match=r"never released \(the last look is 61 s old, so it is none\): nothing was exec"):
        applied(w, way.split()[-1], saved)
    assert len(w.helm.identity_seen) == runs


@pytest.mark.parametrize("way", WAYS)
def test_a_look_that_grew_old_before_helm_goes_on_is_none(rec, monkeypatch, way):
    """It was in time, and then the receipt of the launch had to wait for another process that writes one."""
    w, real, waited = rec, X.receipt, [0]
    saved, runs = ready_for(w, way), len(w.helm.identity_seen)

    def receipt(record, helper, event, data):
        waited[0] += 61 * (event == "helm-launch")
        return real(record, helper, event, data)
    with monkeypatch.context() as m:
        m.setattr(R.time, "clock_gettime", lambda _which: 1000.0 + waited[0])
        m.setattr(X, "receipt", receipt)
        with pytest.raises(X.StagingError, match=r"never released \(the last look is 61 s old, so it is none\): nothing was exec"):
            applied(w, way.split()[-1], saved)
    assert len(w.helm.identity_seen) == runs and bool(w.lock()) == (way == "guarded rollback")
    if w.lock():
        PF.crash_owner(w.ctx().record)
    assert applied(w, way.split()[-1], saved_plan(w, way.split()[-1]))["result"] == "applied" and not w.lock()


@pytest.mark.parametrize("way", WAYS)
def test_an_answer_that_took_all_its_time_is_asked_for_once_more(rec, monkeypatch, way):
    """kubectl waits thirty seconds for an answer, longer than everything is asked again for."""
    w, later, looks = rec, [0], []
    saved, real, mono = ready_for(w, way), R.period_problems, time.monotonic

    def hangs(c):
        looks.append(1)
        if len(looks) == 1:
            later[0] += 30
            raise C.ApiError("get leases: failed (timeout, exit 1)", 504)
        return real(c)
    monkeypatch.setattr(R, "AGAIN_S", 20)
    monkeypatch.setattr(R, "LOOKS", 2)
    monkeypatch.setattr(R.time, "sleep", lambda _s: None)
    monkeypatch.setattr(R.time, "monotonic", lambda: mono() + later[0])
    at_the_last_look(w, monkeypatch, lambda: monkeypatch.setattr(R, "period_problems", hangs))
    assert applied(w, way.split()[-1], saved)["result"] == "applied" and len(looks) == 2


@pytest.mark.parametrize("way", WAYS)
def test_the_lock_file_of_another_helper_stays(rec, monkeypatch, way):
    """Somebody deletes ours, and a helper that stops a load takes its own. The last look says that it is another one, and the
    command deleted it on its way out: a third helper could begin beside the stop."""
    w, held = rec, []
    saved, runs = ready_for(w, way), len(w.helm.identity_seen)

    def meanwhile():
        os.unlink(PF.lock_file(w.ctx().record))
        c = w.ctx()
        held.append(X.mutating(c.record, c.kube, "session", {"session": "s1", "phase": "stop"}))
        held[0].__enter__()
    at_the_last_look(w, monkeypatch, meanwhile)
    with pytest.raises(X.StagingError, match=f"never released .*the lock file {OTHER}"):
        applied(w, way.split()[-1], saved)
    assert len(w.helm.identity_seen) == runs and w.lock() and held[0].lock.mine()
    held[0].__exit__(None, None, None)
    assert bool(w.lock()) == (way == "guarded rollback")     # the stop leaves it there while the upgrade is not settled


@pytest.mark.parametrize("way, nth", [*(("upgrade", n) for n in (3, 12, 30)), *((way, n) for way in WAYS[1:] for n in (1, 3))])
def test_an_answer_that_is_missing_once_does_not_cost_the_whole_proof_again(rec, monkeypatch, way, nth):
    w, asked, waited = rec, [], []
    saved, real = ready_for(w, way), w.api.get

    def get(path):
        asked.append(path)
        if len(asked) == nth:
            raise C.ApiError(f"get {path}: failed (timeout, exit 1)", 504)
        return real(path)
    monkeypatch.setattr(R, "AGAIN_S", 5)
    monkeypatch.setattr(R.time, "sleep", waited.append)
    at_the_last_look(w, monkeypatch, lambda: monkeypatch.setattr(w.api, "get", get))
    proofs = w.perm_calls
    assert applied(w, way.split()[-1], saved)["result"] == "applied" and w.perm_calls == proofs + 1 and waited == [1]


@pytest.mark.parametrize("then, reason, missing", [
    (lambda w, m: (an_hpa(w), w.helm.fail_reads.add("history")), "HorizontalPodAutoscaler/demo/somebodys", "helm history"),
    # and inside one of its steps
    (lambda w, m: (w.api.put(gen_pod("another-0", "somebodys")), m.setattr(R.prepare, "verify", no_answer)),
     "one generator-like workload at a time", "get pods"),
    (lambda w, m: (by_hand(w), w.helm.fail_reads.add("history")), "the live forecaster differs from the rendering", "helm history")])
def test_a_reason_that_was_found_is_not_lost_when_a_later_answer_is_missing(rec, monkeypatch, then, reason, missing):
    """And it is not asked again then: the reason stays."""
    w, waited = rec, []
    saved = ready_for(w, "upgrade")
    monkeypatch.setattr(R, "AGAIN_S", 5)
    monkeypatch.setattr(R.time, "sleep", waited.append)
    at_the_last_look(w, monkeypatch, lambda: then(w, monkeypatch))
    with pytest.raises(X.StagingError, match=f"{reason}.*; the last look has no answer: {missing}"):
        applied(w, "upgrade", saved)
    assert waited == []


def no_answer(*_a, **_k):
    raise C.ApiError("get pods: failed (timeout, exit 1)", 504)


@pytest.mark.parametrize("way", WAYS)
def test_a_helm_that_was_killed_at_its_gate_leaves_nothing_to_settle(rec, way):
    """Its launch is on record, and it was not let through: that is no Helm that ran and left no revision."""
    w = rec
    saved, mode = ready_for(w, way), w.helm.mode
    w.helm.mode = "killed at the gate"
    with pytest.raises(X.StagingError, match=r"never released \(the process that waited at the gate was killed\): nothing was "
                                             "executed. When that is put right, type the same command again"):
        applied(w, way.split()[-1], saved)
    assert w.events()[-2].startswith("helm-launch") and bool(w.lock()) == (way == "guarded rollback")
    w.helm.mode = mode
    if w.lock():
        PF.crash_owner(w.ctx().record)
    assert applied(w, way.split()[-1], saved_plan(w, way.split()[-1]))["result"] == "applied" and not w.lock()


def test_a_disposition_is_of_one_state_and_not_of_two(rec, monkeypatch):
    """The Deployment is read once for each of the two renderings, and somebody edits it in between."""
    w, real, seen = rec, R.live_release, []
    ready_for(w, "dispose")

    def live_release(c, docs):
        if len(seen) == 1:
            by_hand(w)
        seen.append(1)
        return real(c, docs)
    monkeypatch.setattr(R, "live_release", live_release)
    problems = R.plan_dispose(w.ctx())["problems"]
    assert problems == ["the live release changed while it was read: plan again"], problems


@pytest.mark.parametrize("anew", [False, True], ids=["the same pod", "another pod"])
@pytest.mark.parametrize("way", WAYS)
def test_a_pod_that_crashes_holds_up_no_rollback(rec, way, anew):
    """The new version crashes: its restarts are counted up while the rollback is reviewed, and while it is proven. Or its
    pod is evicted, and there is another one."""
    w = rec
    saved = ready_for(w, way)

    def crashes(n=0):
        pod = w.api.obj("Pod", f"{rec.release}-forecaster-0", w.control_ns)
        if anew:
            pod["metadata"]["uid"] = f"the-pod-of-look-{n}"
        else:
            pod["status"]["containerStatuses"][0]["restartCount"] += 1
        return PASS
    crashes()
    w.perm = crashes
    if way != "upgrade":
        applied(w, way.split()[-1], saved)
        assert not w.lock()
    else:                                                    # what runs before an upgrade has to be steady
        with pytest.raises(X.StagingError, match="no longer produces the reviewed plan"):
            applied(w, way, saved)


@pytest.mark.parametrize("way", WAYS)
def test_a_helper_that_dies_in_its_last_look_has_executed_nothing(rec, monkeypatch, way):
    """The look takes some seconds. The recovery must not take that for a Helm that ran and left no revision, which nobody
    can settle: the operation goes through afterwards."""
    w, guarded = rec, way == "guarded rollback"
    saved, step = ready_for(w, way), len(X._steps(X.receipts(w.ctx().record, R.HELPER))) + 1

    def dies(*_a):
        raise Died()
    with monkeypatch.context() as m, pytest.raises(Died):
        m.setattr(R, "_changes", dies)
        applied(w, way.split()[-1], saved)
    assert w.lock() and w.events()[-1] == f"intent-{step}"
    with pytest.raises(X.StagingError, match=r"unresolved outcomes ..'release', '1'..: the lock stays") if guarded else \
            contextlib.nullcontext():                        # the upgrade that failed before is still open: a rollback closes it
        recover(w)
    assert bool(w.lock()) == guarded and w.events()[-1] == f"reconciled-{step}"
    assert applied(w, way.split()[-1], saved_plan(w, way.split()[-1]))["result"] == "applied" and not w.lock()


@pytest.mark.parametrize("way", WAYS)
def test_helm_is_given_the_lock_of_the_host_and_no_other_command_is(rec, way):
    """It lives on when its helper is killed, and nobody may begin beside it (with real processes: test_active.py)."""
    w, seen = rec, []
    saved, before = ready_for(w, way), len(w.helm.calls)
    name = f"@c28-evaluation-{w.ctx().record.cluster_uid}"

    def launched():                                          # its last look has run commands since it was started
        (fd,) = next(fds for a, fds in reversed(list(zip(w.helm.calls, w.helm.fds))) if a[1] == way.split()[-1])
        inode = os.readlink(f"/proc/self/fd/{fd}")[len("socket:["):-1]
        with open("/proc/net/unix") as fh:
            seen.append([line.split()[-1] for line in fh if line.split()[6] == inode])
    w.helm.at_launch = launched
    applied(w, way.split()[-1], saved)
    assert seen == [[name]]
    assert [a[1] for a, fds in list(zip(w.helm.calls, w.helm.fds))[before:] if fds] == [way.split()[-1]]


@pytest.mark.parametrize("way", WAYS)
def test_what_was_stopped_at_the_gate_goes_through_when_the_change_is_undone(rec, monkeypatch, way):
    """Nothing was executed, so the operation may be submitted: the plan is the reviewed one again."""
    w = rec
    saved = ready_for(w, way)
    monkeypatch.setattr(R, "period_problems", lambda _c, answers=iter([[], ["an Active period is open"], [], []]): next(answers))
    with pytest.raises(X.StagingError, match="never released .an Active period is open."):
        applied(w, way.split()[-1], saved)
    assert applied(w, way.split()[-1], saved)["result"] == "applied" and not w.lock()


@pytest.mark.parametrize("mode", ["ok", "fail", "pending"])
@pytest.mark.parametrize("what,classification", [("replaced", "foreign"), ("gone", "unknown")])
@pytest.mark.parametrize("revision", [1, 2])
def test_both_storage_objects_are_looked_at_again_whatever_helm_says_of_its_rollback(w, revision, what, classification, mode):
    """One of them changed after the last look and before Helm read it."""
    w.upgrade()
    change = {"replaced": {"uid": "storage-uid-somebodys"}, "gone": {"gone": True}}[what]
    w.helm.mode, w.helm.at_launch = mode, lambda: w.helm.revisions[revision - 1].update(change)
    with pytest.raises(X.StagingError, match=f"is {classification} .the storage Secret of revision {revision} "):
        w.rollback()
    assert w.lock() and len(w.helm.mutating()) == 2 and w.events()[-1] == "helm-outcome"


def test_the_rollbacks_intent_names_both_storage_objects(w):
    w.upgrade()
    assert w.rollback()["data"]["pre"] == {"revision": 2, "storage_uid": "storage-uid-2",
                                           "destination": 1, "destination_uid": "storage-uid-1"}


@pytest.mark.parametrize("what", ["gone", "another helper's"])
def test_a_rollback_takes_only_the_lock_file_away_that_it_found(rec, what):
    """Somebody deletes it while Helm runs, for it is the stale one of the upgrade that failed. A helper that stops a load asks
    only for the file, takes a new one, and is still at work."""
    w, saved, held = rec, ready_for(rec, "guarded rollback"), []

    def meanwhile():
        os.unlink(PF.lock_file(w.ctx().record))
        if what != "gone":
            c = w.ctx()
            held.append(X.mutating(c.record, c.kube, "session", {"session": "s1", "phase": "stop"}))
            held[0].__enter__()
    w.helm.at_launch = meanwhile
    if what == "gone":
        assert applied(w, "rollback", saved)["result"] == "applied" and not w.lock()
        return
    with pytest.raises(X.StagingError, match="the lock file is another one now: it belongs to a helper that began meanwhile"):
        applied(w, "rollback", saved)
    assert w.lock() and w.helm.revisions[-1]["status"] == "deployed" and w.events()[-2:] == ["step-2", "reconciled-1"]
    held[0].__exit__(None, None, None)
    assert not w.lock()


def test_the_way_out_when_the_lock_file_of_a_failed_upgrade_was_deleted(rec):
    w, saved = rec, ready_for(rec, "upgrade")
    w.helm.mode, w.helm.at_launch = "fail", lambda: os.unlink(PF.lock_file(w.ctx().record))
    with pytest.raises(X.StagingError):
        applied(w, "upgrade", saved)
    w.helm.mode, w.helm.at_launch = "ok", None
    for fn in (R.plan_rollback, R.plan_dispose):
        assert any("somebody has deleted the lock file. Type apply-upgrade once more" in p for p in fn(w.ctx())["problems"])
    with pytest.raises(X.StagingError):                      # as it says: refused, and the lock file is there again
        applied(w, "upgrade", saved)
    assert w.lock() and len(w.helm.identity_seen) == 1
    PF.crash_owner(w.ctx().record)
    assert applied(w, "rollback", saved_plan(w, "rollback"))["result"] == "applied" and not w.lock()


# --- recovery ---------------------------------------------------------------------------------------------------------

class Died(BaseException):
    """The executor process ends here (nothing after this line of the helper runs)."""


@pytest.fixture
def rec(w, monkeypatch):
    """Recovery runs in a fresh process: the reconciler builds its own context from the module's defaults."""
    w.group = "empty"
    monkeypatch.setattr(R, "RUNNER", w.helm)
    monkeypatch.setattr(R, "PERMISSIONS", lambda: {role: PASS for role in R.ROLES})
    monkeypatch.setattr(R.procgroup, "group_state", lambda ident: w.group)
    return w


def die_after(w, mode="ok"):
    """Helm does what `mode` says and the executor dies before reading the outcome."""
    w.helm.mode, real = mode, w.helm.upgrade

    def upgrade(argv):
        real(argv)
        raise Died()
    w.helm.upgrade = upgrade
    with pytest.raises(Died):
        w.upgrade()
    w.helm.upgrade = real
    assert w.lock() and w.events()[-1] == "helm-launch"


def recover_plan(w):
    c = w.ctx()
    return X.recover_plan(c.record, c.kube)


def recover(w):
    c = w.ctx()
    PF.crash_owner(c.record)
    saved = X.save_plan(c.record, "recover", X.recover_plan(c.record, c.kube), "recover-plan")
    return X.recover(c.record, c.kube, X.load_plan(saved["plan"]), saved["plan_digest"])


def test_an_upgrade_whose_executor_died_is_done_only_when_its_own_revision_is_deployed(rec):
    w = rec
    die_after(w)
    [a] = recover_plan(w)["actions"]
    assert (a["helper"], a["op"], a["observed"]) == ("release", "helm-upgrade", "unresolved")
    assert "executor is not proven gone" in a["why"]       # this process still holds the lock
    recover(w)
    assert not w.lock() and w.events()[-2:] == ["helm-storage", "reconciled-1"]
    e = X.last(X.receipts(w.ctx().record, R.HELPER), "reconciled-1")["data"]
    assert e["observed"] == "done" and e["uid"] == "storage-uid-2"
    assert len(w.helm.mutating()) == 1                     # recovery never ran helm upgrade again


@pytest.mark.parametrize("mode,text", [("fail", "the upgrade is failed"), ("pending", "the upgrade is unresolved"),
                                       ("lost", "the upgrade is unresolved"), ("foreign", "the upgrade is foreign")])
def test_recovery_never_decides_an_upgrade_that_is_not_proven_applied(rec, mode, text):
    w = rec
    die_after(w, mode)
    with pytest.raises(X.StagingError, match="unresolved outcomes"):
        recover(w)
    [a] = recover_plan(w)["actions"]
    assert a["observed"] == "unresolved" and text in a["why"] and w.lock()
    assert "reconciled-1" not in w.events() and len(w.helm.mutating()) == 1


def test_recovery_waits_while_a_process_of_the_helm_group_exists(rec):
    w = rec
    die_after(w)
    for state in ("alive", "unknown"):                     # unknown: another host or boot, an unreadable /proc
        w.group = state
        with pytest.raises(X.StagingError, match="unresolved outcomes"):
            recover(w)
        [a] = recover_plan(w)["actions"]
        assert f"the Helm process group is not proven gone: it is {state}" in a["why"] and w.lock()
    w.group = "empty"
    recover(w)
    assert not w.lock()


def test_an_intent_without_a_launch_receipt_never_executed(rec, monkeypatch):
    w, real = rec, X.receipt

    def receipt(record, helper, event, data, clock=None):
        if event.startswith("step-"):
            raise Died()                                   # the executor dies before it can record the refusal
        return real(record, helper, event, data, clock)
    w.helm.mode = "unrecorded"
    monkeypatch.setattr(X, "receipt", receipt)
    with pytest.raises(Died):
        w.upgrade()
    monkeypatch.setattr(X, "receipt", real)
    assert w.events() == ["intent-1"] and w.lock() and not w.helm.identity_seen
    recover(w)
    e = X.last(X.receipts(w.ctx().record, R.HELPER), "reconciled-1")["data"]
    assert (e["observed"], e["state"]) == ("not-done", "not-applied") and not w.lock()
    w.helm.mode = "ok"
    assert w.upgrade()["data"]["result"] == "applied"      # it was never submitted: it may be planned again


def test_a_storage_secret_that_was_replaced_between_two_observations_is_foreign(rec):
    w = rec
    die_after(w, "fail")
    with pytest.raises(X.StagingError):
        recover(w)                                         # first observation: revision 2's storage UID is recorded
    w.helm.revisions[-1].update(status="deployed", uid="storage-uid-recreated")
    [a] = recover_plan(w)["actions"]
    assert a["observed"] == "unresolved" and "storage Secret was replaced" in a["why"]


@pytest.mark.parametrize("way", ["upgrade", "guarded rollback"])
def test_a_helper_that_is_alive_is_not_taken_for_one_that_never_ran_helm(rec, monkeypatch, way):
    """In its last look its intent is on record, and its launch is not. The lock file of a guarded rollback is that of the dead
    upgrade: "the command was never released", said `recover-plan`, and seconds later Helm ran."""
    w, said, real = rec, [], R._changes
    saved = ready_for(w, way)

    def look(*args):
        said.extend(recover_plan(w)["actions"])
        return real(*args)
    monkeypatch.setattr(R, "_changes", look)
    assert applied(w, way.split()[-1], saved)["result"] == "applied"
    assert {(a["observed"], a["why"]) for a in said} == {
        ("unresolved", "a helper is at work on this host, or what outlived one: ask again then")} and said


def test_an_interrupted_rollback_stays_unresolved_whatever_the_history_shows(rec):
    w = rec
    w.upgrade()
    real = w.helm.rollback

    def rollback(argv):
        real(argv)                                         # the rollback revision is written, deployed
        raise Died()
    w.helm.rollback = rollback
    with pytest.raises(Died):
        w.rollback()
    with pytest.raises(X.StagingError, match="unresolved outcomes"):
        recover(w)
    [a] = recover_plan(w)["actions"]
    assert (a["op"], a["observed"]) == ("helm-rollback", "unresolved") and "ambiguous provenance" in a["why"]
    assert w.lock()


# --- the rollback of an unresolved upgrade, under the recovery guard --------------------------------------------------

@pytest.mark.parametrize("mode", ["fail", "pending"])
def test_a_failed_or_pending_upgrade_is_rolled_back_under_the_retained_lock(rec, mode):
    w = rec
    w.helm.mode = mode
    with pytest.raises(X.StagingError):
        w.upgrade()
    w.helm.mode = "ok"
    plan, saved = w.plan(R.plan_rollback, "plan-rollback")
    assert plan["problems"] == [] and plan["form"] == "unresolved" and plan["lock_sha256"]
    with pytest.raises(X.StagingError, match="refusing to recover"):       # its executor is not proven gone
        R.apply_rollback(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])
    assert len(w.helm.mutating()) == 1
    PF.crash_owner(w.ctx().record)
    seen = {}
    w.helm.at_launch = lambda: seen.update(lock=w.lock(), guard=os.path.exists(PF.lock_file(w.ctx().record)
                                                                               + ".recovery"))
    r = w.rollback()
    assert seen == {"lock": True, "guard": True}           # the stale lock stayed for the whole rollback
    assert r["data"]["result"] == "applied" and r["data"]["post"]["revision"] == 3 and not w.lock()
    assert w.events()[-5:] == ["intent-2", "helm-launch", "helm-storage", "step-2", "reconciled-1"]
    e = X.last(X.receipts(w.ctx().record, R.HELPER), "reconciled-1")["data"]
    assert e["observed"] == "rolled-back" and e["by"] == "step-2"
    assert X.last(X.receipts(w.ctx().record, "recover"), "lock-recovered")["data"]["by"] == "release rollback"
    assert C.unresolved_intents(w.ctx().record.doc) == {}


def test_an_upgrade_whose_outcome_nobody_read_can_be_rolled_back(rec):
    """Its helper was killed while Helm ran: the journal knows no storage object of the new revision, and only the label
    says whose it is."""
    w = rec
    die_after(w, "pending")
    w.helm.mode = "ok"
    PF.crash_owner(w.ctx().record)
    plan, _saved = w.plan(R.plan_rollback, "plan-rollback")
    assert (plan["form"], plan["problems"]) == ("unresolved", []) and "helm-storage" not in w.events()
    assert w.rollback()["data"]["result"] == "applied" and not w.lock()


@pytest.mark.parametrize("what", STORED)
def test_a_guarded_rollback_knows_both_storage_objects_from_the_upgrade(rec, what):
    w, (change, text) = rec, STORED[what]
    w.helm.mode = "fail"
    with pytest.raises(X.StagingError):
        w.upgrade()
    PF.crash_owner(w.ctx().record)
    _plan, reviewed = w.plan(R.plan_rollback, "plan-rollback")
    change(w)
    again, now = w.plan(R.plan_rollback, "plan-rollback")
    assert again["form"] == "unresolved" and any(text in p for p in again["problems"]), again["problems"]
    for saved in (reviewed, now):
        with pytest.raises(X.StagingError, match=re.escape(text)):
            R.apply_rollback(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])
    assert len(w.helm.mutating()) == 1 and w.lock() and not os.path.exists(PF.lock_file(w.ctx().record) + ".recovery")


@pytest.mark.parametrize("what,classification", [("replaced", "foreign"), ("gone", "unknown")])
def test_a_destination_that_changes_while_the_guarded_rollback_runs_is_not_applied(rec, what, classification):
    w = rec
    w.helm.mode = "pending"
    with pytest.raises(X.StagingError):
        w.upgrade()
    PF.crash_owner(w.ctx().record)
    w.helm.mode, w.helm.at_launch = "ok", lambda: DESTINATION[what][0](w)
    with pytest.raises(X.StagingError, match=f"is {classification}"):
        w.rollback()
    assert w.lock() and C.unresolved_intents(w.ctx().record.doc) == {"release": ["1", "2"]}


def test_a_guarded_rollback_that_is_not_proven_keeps_the_lock_and_needs_a_person(rec):
    w = rec
    w.helm.mode = "fail"
    with pytest.raises(X.StagingError):
        w.upgrade()
    PF.crash_owner(w.ctx().record)
    w.helm.mode = "pending"                                # the rollback's helm is killed after writing its revision
    with pytest.raises(X.StagingError, match="is unresolved"):
        w.rollback()
    assert w.lock() and not os.path.exists(PF.lock_file(w.ctx().record) + ".recovery")
    assert C.unresolved_intents(w.ctx().record.doc) == {"release": ["1", "2"]}
    plan, _ = w.plan(R.plan_rollback, "plan-rollback")     # no second attempt is planned by the helper
    assert any("are not exactly this operation's upgrade" in p for p in plan["problems"])


def test_a_guarded_rollback_needs_the_upgrades_helm_group_gone_and_a_revision_to_roll_back(rec):
    w = rec
    w.helm.mode = "fail"
    with pytest.raises(X.StagingError):
        w.upgrade()
    w.group = "unknown"
    plan, _ = w.plan(R.plan_rollback, "plan-rollback")
    assert any("Helm process group is not proven gone: it is unknown" in p for p in plan["problems"])


def test_an_applied_upgrade_with_an_open_intent_is_for_recovery_not_for_a_guarded_rollback(rec):
    w = rec
    die_after(w)                                           # deployed; only the executor's answer is missing
    plan, _ = w.plan(R.plan_rollback, "plan-rollback")
    assert plan["form"] == "unresolved"
    assert any("only failed or pending-upgrade is rolled back under the recovery guard" in p for p in plan["problems"])


def test_an_upgrade_without_revision_evidence_cannot_be_rolled_back_by_the_helper(rec):
    w = rec
    w.helm.mode = "lost"
    with pytest.raises(X.StagingError, match="is unresolved"):
        w.upgrade()
    plan, _ = w.plan(R.plan_rollback, "plan-rollback")
    assert any("the newest revision is 1, not the upgrade's revision 2" in p for p in plan["problems"])


# --- the chart tree, with a real git repository -----------------------------------------------------------------------

@pytest.fixture
def repo(tmp_path):
    import subprocess
    root = tmp_path / "repo"
    chart = root / "charts" / "predictive-autoscaler"
    (chart / "templates").mkdir(parents=True)
    (chart / "Chart.yaml").write_text("name: predictive-autoscaler\nversion: 0.9.0\n")
    (chart / "templates" / "forecaster.yaml").write_text("kind: Deployment\n")
    (root / "other.txt").write_text("not part of the chart\n")

    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}     # the suite also runs inside a hook

    def git(*args):
        return subprocess.run(["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t@example.invalid",
                               "-c", "commit.gpgsign=false", *args], check=True, capture_output=True, text=True,
                              env=env).stdout.strip()
    git("init", "-q")
    # Never add or commit anywhere but in this temporary repository (inside a hook, an inherited GIT_DIR once made
    # these commands act on the repository being committed to).
    assert os.path.realpath(git("rev-parse", "--show-toplevel")) == os.path.realpath(root)
    assert os.path.realpath(git("rev-parse", "--absolute-git-dir")) == os.path.realpath(root / ".git")
    git("add", "-A")
    git("commit", "-q", "-m", "one")

    class Rec:
        evidence_dir = str(tmp_path / "evidence")
    return root, git, Rec()


def test_the_chart_tree_is_extracted_once_and_verified_against_gits_own_listing(repo):
    root, git, record = repo
    head = git("rev-parse", "HEAD")
    a = R.chart_artifact(record, head, str(root))
    assert a["commit"] == head and a["tree"] == git("rev-parse", f"{head}:{R.CHART}") and a["files"] == 2
    assert a["dir"] == os.path.join(record.evidence_dir, "release", f"chart-{a['tree']}", R.CHART)
    assert sorted(os.listdir(a["dir"])) == ["Chart.yaml", "templates"]
    assert not os.path.exists(os.path.join(os.path.dirname(os.path.dirname(a["dir"])), "other.txt"))
    assert R.chart_artifact(record, head, str(root)) == a                  # the same tree: the same directory
    with open(os.path.join(a["dir"], "templates", "forecaster.yaml"), "a") as fh:
        fh.write("# edited after extraction\n")
    with pytest.raises(X.StagingError, match="does not equal the chart tree"):
        R.chart_artifact(record, head, str(root))


def test_an_extra_file_in_the_extracted_chart_or_a_link_in_the_tree_is_refused(repo):
    root, git, record = repo
    head = git("rev-parse", "HEAD")
    a = R.chart_artifact(record, head, str(root))
    with open(os.path.join(a["dir"], "templates", "extra.yaml"), "w") as fh:
        fh.write("kind: ClusterRoleBinding\n")
    with pytest.raises(X.StagingError, match="does not equal the chart tree"):
        R.chart_artifact(record, head, str(root))
    os.unlink(os.path.join(a["dir"], "templates", "extra.yaml"))
    assert R.chart_artifact(record, head, str(root)) == a
    os.symlink(root, os.path.join(a["dir"], "templates", "more"))         # Helm follows it, and os.walk does not
    with pytest.raises(X.StagingError, match="holds a link"):
        R.chart_artifact(record, head, str(root))
    os.symlink("/etc/passwd", root / "charts" / "predictive-autoscaler" / "templates" / "link.yaml")
    git("add", "-A")
    git("commit", "-q", "-m", "two")
    with pytest.raises(X.StagingError, match="not a regular file"):
        R.chart_artifact(record, git("rev-parse", "HEAD"), str(root))
    with pytest.raises(X.StagingError):
        R.chart_artifact(record, "0" * 40, str(root))                     # no such commit


def test_git_is_asked_about_the_named_repository_even_inside_a_hook(repo, monkeypatch, tmp_path):
    root, git, record = repo
    head = git("rev-parse", "HEAD")
    for k, v in {"GIT_DIR": str(tmp_path / "elsewhere.git"), "GIT_INDEX_FILE": str(tmp_path / "index"),
                 "GIT_WORK_TREE": str(tmp_path)}.items():
        monkeypatch.setenv(k, v)                            # what a pre-commit hook's environment carries
    assert R.checkout_problems(str(root), head) == []
    assert R.chart_artifact(record, head, str(root))["commit"] == head


def test_the_executing_checkout_must_be_the_records_commit_and_clean(repo):
    root, git, _record = repo
    head = git("rev-parse", "HEAD")
    assert R.checkout_problems(str(root), head) == []
    assert R.checkout_problems(str(root), "1" * 40) == ["the executing checkout is not at the record's source.commit"]
    (root / "untracked.txt").write_text("x")
    assert R.checkout_problems(str(root), head) == ["the executing checkout is not clean"]


# --- the command line and the report ----------------------------------------------------------------------------------

def test_the_command_line_plans_applies_and_reports(rec, monkeypatch, capsys):
    w = rec
    monkeypatch.setattr(R, "CHARTS", w.ctx().charts)
    monkeypatch.setattr(R, "checkout_problems", lambda repo, commit: [])
    assert R.main(["--record", w.path, "plan-upgrade"], api=w.api) == 0
    saved = json.loads(capsys.readouterr().out)
    assert saved["problems"] == [] and os.path.basename(saved["plan"]).startswith("plan-upgrade-")
    assert R.main(["--record", w.path, "apply-upgrade", "--plan", saved["plan"], "--plan-digest",
                   saved["plan_digest"]], api=w.api) == 0
    assert json.loads(capsys.readouterr().out)["data"]["result"] == "applied"
    assert R.main(["--record", w.path, "status"], api=w.api) == 0
    st = json.loads(capsys.readouterr().out)
    assert st["lock_held"] is False and st["open_intents"] == [] and [h["revision"] for h in st["history"]] == [1, 2]
    assert R.main(["--record", w.path, "plan-rollback"], api=w.api) == 0
    saved = json.loads(capsys.readouterr().out)
    assert R.main(["--record", w.path, "apply-rollback", "--plan", saved["plan"], "--plan-digest",
                   saved["plan_digest"]], api=w.api) == 0
    capsys.readouterr()
    assert R.main(["--record", w.path, "recover-plan"], api=w.api) == 0
    assert json.loads(capsys.readouterr().out)["problems"] == []


def test_a_refused_command_says_so_in_one_line(rec, monkeypatch, capsys):
    """The reason stood below the traceback of a program."""
    w = rec
    monkeypatch.setattr(R, "CHARTS", w.ctx().charts)
    monkeypatch.setattr(R, "checkout_problems", lambda repo, commit: [])
    saved, other = saved_plan(w, "upgrade"), w.tmp / "no-plan.json"
    other.write_text("{")
    for path, why in ((saved["plan"], "refusing"), (str(w.tmp / "none.json"), "none.json'"), (str(other), "JSONDecodeError: .*")):
        assert R.main(["--record", w.path, "apply-upgrade", "--plan", path, "--plan-digest", "0" * 64], api=w.api) == 1
        out = capsys.readouterr()
        assert out.out == "" and re.fullmatch(rf"release: .*{why}\n", out.err), out


def test_the_report_shows_an_unresolved_outcome_without_its_text(rec):
    w = rec
    w.helm.mode = "fail"
    with pytest.raises(X.StagingError):
        w.upgrade()
    st = R.status(w.ctx())
    assert st["lock_held"] and st["open_intents"] == [{"step": "1", "op": "helm-upgrade"}]
    assert st["last_outcome"]["classification"] == "failed" and MARKER not in json.dumps(st)
    assert st["history"][-1]["description_class"] == "other"
    w.helm.fail_reads.add("history")
    assert "history_error" in R.status(w.ctx())
    w.helm.fail_reads.clear()
    w.helm.mode = "ok"
    PF.crash_owner(w.ctx().record)
    w.rollback()                                             # it is settled: the report does not go on calling it failed
    assert "last_outcome" not in R.status(w.ctx())


def test_the_offline_renderings_get_the_records_capabilities(w, tmp_path):
    doc = json.loads(open(w.path).read())
    doc["release_upgrade"]["helm"]["api_versions"] = ["operator.victoriametrics.com/v1beta1"]
    with open(w.path, "w") as fh:
        json.dump(doc, fh)
    plan, _ = w.plan()
    templates = [c for c in w.helm.calls if c[1] == "template"]
    assert len(templates) == 4 and all(c[-2:] == ["--api-versions", "operator.victoriametrics.com/v1beta1"] and
                                       c[c.index("--kube-version") + 1] == "1.35.9" for c in templates)
    assert ["--is-upgrade" in c for c in templates] == [False, False, True, True]
    assert any("offline" in n for n in plan["notes"])


def test_descriptions_are_kept_as_a_class_and_a_hash():
    for text, cls in (("Install complete", "Install complete"), ("Upgrade complete", "Upgrade complete"),
                      ("Preparing upgrade", "Preparing upgrade"), ("Rollback to 12", "Rollback to 12"),
                      ("Rollback to 1 failed: " + MARKER, "other"), ("upgrade failed: " + MARKER, "other"),
                      (None, "other")):
        d = R.describe(text)
        assert d["description_class"] == cls and MARKER not in json.dumps(d)
        assert d["description_sha256"] == hashlib.sha256(("" if text is None else text).encode()).hexdigest()


def test_no_forbidden_flag_can_ride_in_a_mutating_call():
    assert R._forbidden(["helm", "upgrade", "r", "c", "--wait", "--timeout", "5m", "--labels", "a=b"]) == []
    for flag in ("--atomic", "--force", "--install", "--cleanup-on-fail", "--take-ownership", "--reuse-values",
                 "--debug", "--dry-run=server", "-o", "--set", "--no-hooks", "--description"):
        assert R._forbidden(["helm", "upgrade", "r", "c", flag]), flag


# --- the first review's findings (PR #109) ----------------------------------------------------------------------------

def _secret(w, name, typ="Opaque", **data):
    return {"apiVersion": "v1", "kind": "Secret", "metadata": {"name": name, "namespace": w.control_ns}, "type": typ,
            "data": data}


def _tls(docs):
    return next(d for d in docs if d["kind"] == "Secret" and d["metadata"]["name"].endswith("-tls"))


def _ctr(docs):
    return docs[-1]["spec"]["template"]["spec"]["containers"][0]


def _other_deployment(w, token):
    return {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "operator", "namespace": w.control_ns},
            "spec": {"template": {"spec": {"containers": [{"name": "operator", "image": "x@sha256:" + "1" * 64,
                                                           "env": [{"name": "AUTH_TOKEN", "value": token}]}]}}}}


def _both(w, fn):
    fn(w.from_docs)
    fn(w.to_docs)


@pytest.mark.parametrize("change,text", [
    (lambda w: w.to_docs.append(_secret(w, "extra", token=MARKER)), "the new rendering adds Secret/"),
    (lambda w: w.to_docs.remove(_tls(w.to_docs)), "the new rendering removes Secret/"),
    (lambda w: _tls(w.to_docs)["metadata"].update(name="renamed-tls"), "the new rendering adds Secret/"),
    (lambda w: (w.from_docs.append(_secret(w, "api", token="one-" + MARKER)),
                w.to_docs.append(_secret(w, "api", token="two-" + MARKER))), "/api differs between the renderings"),
    (lambda w: _tls(w.to_docs)["data"].update({"ca.crt": MARKER}), "-forecaster-tls differs between the renderings"),
    (lambda w: _tls(w.to_docs).update(type="Opaque"), "-forecaster-tls differs between the renderings"),
    (lambda w: (_ctr(w.from_docs)["env"].insert(0, {"name": "AUTH_TOKEN", "value": "one-" + MARKER}),
                _ctr(w.to_docs)["env"].insert(0, {"name": "AUTH_TOKEN", "value": "two-" + MARKER})),
     "does not add exactly the one environment entry"),
    (lambda w: (w.from_docs.insert(0, _other_deployment(w, "one-" + MARKER)),
                w.to_docs.insert(0, _other_deployment(w, "two-" + MARKER))), "/operator differs between the renderings"),
])
def test_secrets_and_literal_credentials_take_part_in_the_difference_and_are_never_quoted(w, change, text):
    change(w)
    plan, _saved = w.plan()
    assert any(text in p for p in plan["problems"]), plan["problems"]
    assert MARKER not in json.dumps(plan) and MARKER.encode() not in w.everything_written()


def test_the_generated_tls_secret_is_the_one_object_compared_by_shape_only(w):
    _tls(w.to_docs)["data"]["tls.key"] = "another-" + MARKER              # offline, each rendering makes a new key
    assert w.plan()[0]["problems"] == []
    _both(w, lambda docs: docs.append(_secret(w, "api", "kubernetes.io/tls", **{"tls.key": "k"})))
    next(d for d in w.to_docs if d["metadata"]["name"] == "api")["data"]["tls.key"] = "other"
    assert any("/api differs" in p for p in w.plan()[0]["problems"])      # another TLS Secret is not the exception


def test_a_live_literal_that_differs_from_the_rendering_is_found_and_not_quoted(w):
    _both(w, lambda docs: _ctr(docs)["env"].insert(0, {"name": "AUTH_TOKEN", "value": "rendered-" + MARKER}))
    w.set_forecaster("from")
    assert w.plan()[0]["problems"] == []
    live = w.api.obj("Deployment", w.from_docs[-1]["metadata"]["name"], w.control_ns)
    live["spec"]["template"]["spec"]["containers"][0]["env"][0]["value"] = "live-" + MARKER
    plan, _ = w.plan()
    assert any("the live forecaster differs" in p and "the values differ" in p for p in plan["problems"])
    assert MARKER not in json.dumps(plan)


@pytest.mark.parametrize("value", [f"3 rendered entries, 4 live {MARKER}", f"x: rendered, absent live {MARKER}",
                                   f"live only ({MARKER})", f"{MARKER}: rendered, absent live"])
def test_a_live_value_that_imitates_a_finding_is_still_never_quoted(w, value):
    _both(w, lambda docs: _ctr(docs)["env"].insert(0, {"name": "AUTH_TOKEN", "value": "rendered"}))
    w.set_forecaster("from")
    live = w.api.obj("Deployment", w.from_docs[-1]["metadata"]["name"], w.control_ns)
    live["spec"]["template"]["spec"]["containers"][0]["env"][0]["value"] = value
    live["spec"]["template"]["metadata"]["labels"][f"odd key: {MARKER}"] = "x"     # a key only the live object has
    plan, saved = w.plan()
    found = [p for p in plan["problems"] if "the live forecaster differs" in p]
    assert sorted(p.rsplit(": ", 1)[1] for p in found) == ["live only", "the values differ"]
    assert any("spec.template.metadata.labels.<a key the rendering does not have>: live only" in p for p in found)
    assert MARKER not in json.dumps(plan) and MARKER not in open(saved["plan"]).read()
    assert MARKER.encode() not in w.everything_written()


def test_a_path_shows_rendered_keys_only_in_the_characters_of_names(w):
    _both(w, lambda docs: docs[-1]["spec"]["template"]["metadata"]["labels"].update({"a rendered: key": "v"}))
    w.set_forecaster("from")
    live = w.api.obj("Deployment", w.from_docs[-1]["metadata"]["name"], w.control_ns)
    live["spec"]["template"]["metadata"]["labels"]["a rendered: key"] = "other"
    live["spec"]["template"]["spec"].pop("serviceAccountName")
    found = [p for p in w.plan()[0]["problems"] if "the live forecaster differs" in p]
    assert any(p.endswith("spec.template.metadata.labels.a?rendered??key: the values differ") for p in found)
    assert any(p.endswith("spec.template.spec.serviceAccountName: rendered, absent live") for p in found)


@pytest.mark.parametrize("tool", [HELM, META])
def test_an_executable_that_is_not_the_records_is_never_run(rec, tool):
    w = rec
    (w.tmp / tool).write_text("something else")
    for fn, name in ((R.plan_upgrade, "plan-upgrade"), (R.plan_rollback, "plan-rollback")):
        with pytest.raises(R.ToolError, match="it was not run"):
            w.plan(fn, name)
    assert w.helm.calls == []                               # not version, not a rendering, not history, not the reader
    if tool == HELM:
        assert "it was not run" in R.status(w.ctx())["history_error"] and w.helm.calls == []


def test_an_executable_swapped_between_the_plan_and_the_launch_is_refused_before_anything_is_journalled(w):
    def perm(n):
        if n >= 2:                                         # during apply's own re-plan, after its reads
            (w.tmp / HELM).write_text("swapped")
        return PASS
    w.perm = perm
    _plan, saved = w.plan()
    with pytest.raises(R.ToolError, match="it was not run"):
        R.apply_upgrade(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])
    assert w.events() == [] and not w.lock() and not w.helm.mutating()


def test_recovery_does_not_run_a_wrong_executable_either(rec):
    w = rec
    die_after(w)
    PF.crash_owner(w.ctx().record)
    calls = len(w.helm.calls)
    (w.tmp / HELM).write_text("something else")
    [a] = recover_plan(w)["actions"]
    assert a["observed"] == "unresolved" and "it was not run" in a["why"] and len(w.helm.calls) == calls


def test_an_installed_revision_whose_storage_is_gone_is_not_continuity(rec):
    w = rec
    die_after(w, "storage-gone")                            # revision 2 deployed and ours; revision 1's storage vanished
    PF.crash_owner(w.ctx().record)
    [a] = recover_plan(w)["actions"]
    assert a["observed"] == "unresolved" and "storage Secret is missing" in a["why"]


@pytest.mark.parametrize("role", R.ROLES)
@pytest.mark.parametrize("answer", [{"verdict": "unproven", "write_grants": []}, {"verdict": "refused"},
                                    {"verdict": "pass", "write_grants": [{"binding": "b"}]}, {}])
def test_each_of_the_three_identities_needs_its_own_permission_proof(w, role, answer):
    w.role_perm[role] = answer
    plan, saved = w.plan()
    assert [p for p in plan["problems"] if "permission is not proven absent" in p] == [
        f"the {role}'s replica-write permission is not proven absent (verdict {answer.get('verdict')})"]
    with pytest.raises(X.StagingError, match="problems"):
        R.apply_upgrade(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])
    assert not w.helm.mutating()


def test_the_default_permission_proof_asks_for_the_three_service_accounts(w, monkeypatch):
    import permissions
    seen = []

    def collect(kubectl, sa_ns, sa, ns, targets, role):
        seen.append((sa_ns, sa, ns, role))
        return {"role": role}
    monkeypatch.setattr(permissions, "collect", collect)
    monkeypatch.setattr(permissions, "verdict", lambda collected, sa_ns, sa, targets, uid: {
        "verdict": "pass", "write_grants": [], "identity": sa})
    out = R._permissions(w.ctx())
    assert list(out) == list(R.ROLES) == ["operator", "forecaster", "trainer"]
    assert seen == [(w.control_ns, f"{w.release}-predictive-autoscaler-{r}", w.ns, r) for r in R.ROLES]


@pytest.mark.parametrize("output,text", [
    (f"kind: Secret\nmetadata: {{name: x}}\ndata:\n  tls.key: {MARKER}\n  broken: [unclosed\n".encode(),
     r"not valid YAML \(line \d+, column \d+\)"),
    (b"kind: ConfigMap\nmetadata: {name: x}\ndata: {a: \xff\xfe" + MARKER.encode() + b"}\n", "not UTF-8"),
    (f"data: {MARKER}\n".encode(), "without a kind or metadata"),
    (f"kind: Widget\nmetadata: {{name: x}}\nspec: {MARKER}\n".encode(), "needs secret review"),
])
def test_a_rendering_that_cannot_be_used_is_reported_without_any_of_its_text(w, output, text):
    w.helm.raw_template = output
    with pytest.raises(X.StagingError, match=text) as e:
        w.plan()
    assert MARKER not in str(e.value) and MARKER.encode() not in w.everything_written()


def test_the_sanitizers_own_yaml_error_names_a_position_only():
    with pytest.raises(C.StagingError, match=r"line \d+, column \d+") as e:
        R._sanitizer().sanitize_stream(f"kind: Secret\ndata:\n  a: {MARKER}\n  b: [unclosed\n")
    assert MARKER not in str(e.value)


TLS_TEMPLATE = '{{- $e := lookup "v1" "Secret" .Release.Namespace (include "x.tls" .) }}\nkind: Secret\n'
HELPERS = '{{- define "x.tls" -}}x-tls{{- end -}}\n'


@pytest.fixture
def chart(w, tmp_path, monkeypatch):
    """A chart whose TLS template and helpers are the reviewed content (for this test)."""
    root = tmp_path / "chart"
    (root / "templates").mkdir(parents=True)
    (root / "templates" / "forecaster-tls.yaml").write_text(TLS_TEMPLATE)
    (root / "templates" / "_helpers.tpl").write_text(HELPERS)
    (root / "templates" / "plain.yaml").write_text("kind: ConfigMap\n")
    (root / "values.yaml").write_text("lookup: a value, not a template\n")
    sha = lambda text: hashlib.sha256(text.encode()).hexdigest()  # noqa: E731
    monkeypatch.setattr(R, "REVIEWED_LOOKUP", {"templates/forecaster-tls.yaml": {
        "sha256": (sha(TLS_TEMPLATE),), "with": {"templates/_helpers.tpl": (sha(HELPERS),)}}})
    return root


def test_templates_that_read_the_live_cluster_are_listed_and_the_reviewed_tls_template_is_accepted(w, chart):
    c = w.ctx()
    found, problems = R.live_dependence(c, str(chart))
    assert problems == [] and found["lookup"] == {"templates/forecaster-tls.yaml": 1} and found["capabilities"] == {}
    assert found["lookup_sha256"] == {"templates/forecaster-tls.yaml": hashlib.sha256(TLS_TEMPLATE.encode()).hexdigest()}
    (chart / "templates" / "rbac.yaml").write_text(
        '{{ if (lookup "v1" "Namespace" "" "x") }}kind: ClusterRoleBinding{{ end }}\n{{ lookup "v1" "Pod" "" "" }}\n')
    (chart / "templates" / "metrics.yaml").write_text('{{ if .Capabilities.APIVersions.Has "x/v1" }}kind: VMRule{{ end }}\n')
    found, problems = R.live_dependence(c, str(chart))
    assert found["lookup"] == {"templates/forecaster-tls.yaml": 1, "templates/rbac.yaml": 2}
    assert found["capabilities"] == {"templates/metrics.yaml": 1}
    assert [p for p in problems if "lookup in" in p] == [p for p in problems if "lookup in templates/rbac.yaml" in p] != []
    assert any("must bind helm.api_versions" in p for p in problems)
    c.cfg["helm"]["api_versions"] = []                      # bound, even when empty: the capability question is answered
    assert [p for p in R.live_dependence(c, str(chart))[1] if "api_versions" in p] == []


def gone(docs):
    return docs.pop(2)


def another_value(docs):
    docs[2]["data"]["a"] = "9"


@pytest.mark.parametrize("which, name", [("from", "installed"), ("to", "new")])
@pytest.mark.parametrize("change, key", [(gone, "ConfigMap/{ns}/{full}-config"), (another_value, "ConfigMap/{ns}/{full}-config"),
                                         (lambda docs: docs.append({"kind": "Job", "metadata": {"name": "x"}}), "Job//x")])
def test_what_comes_out_differently_in_an_upgrade_is_refused_however_the_template_asks(w, which, name, change, key):
    """An offline rendering is that of an installation. What a template makes only then, Helm deletes with the upgrade, and no
    difference showed it. There are many ways to ask, so the chart is rendered as Helm does it in an upgrade too."""
    docs = copy.deepcopy(w.helm.docs[which])
    docs[3]["data"]["tls.key"] = "another one"               # each rendering makes a new certificate: only its shape counts
    w.helm.upgrading[which] = docs
    assert w.plan()[0]["problems"] == []
    change(docs)
    key = key.format(ns=w.control_ns, full=f"{w.release}-predictive-autoscaler")
    plan, saved = w.plan()
    assert [p[:len(key) + 80] for p in plan["problems"]] == [
        f"{key} of the {name} rendering comes out differently in an upgrade: the renderings of this plan"[:len(key) + 80]]
    with pytest.raises(X.StagingError, match="comes out differently in an upgrade"):
        R.apply_upgrade(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])
    assert not w.helm.mutating()


def test_a_hook_is_refused(w):
    """It stands in both renderings alike, so it is no difference, and Helm runs it."""
    for docs in (w.from_docs, w.to_docs):
        docs.insert(0, {"kind": "Job", "metadata": {"name": "x", "annotations": {"helm.sh/hook": "pre-upgrade"}}})
    assert [p[:41] for p in w.plan()[0]["problems"]] == [f"Job//x of the {which} rendering is a hook: Helm"[:41]
                                                         for which in ("installed", "new")]


@pytest.mark.parametrize("asks", ["if gt .Release.Revision 1", "with .Release }}{{ if gt .Revision 1 }}{{ end",
                                  'if gt (index .Release "Revision") 1'])
def test_a_template_that_asks_for_the_number_of_the_revision_is_refused(w, chart, asks):
    """It is always 1 offline. The notes are no object, unless they define something."""
    notes = chart / "templates" / "NOTES.txt"
    notes.write_text(f"{{{{ {asks} }}}}hello{{{{ end }}}}\n")
    assert R.live_dependence(w.ctx(), str(chart))[1] == []
    (chart / "templates" / "claim.yaml").write_text(f"{{{{ {asks} }}}}\nkind: PersistentVolumeClaim\n{{{{ end }}}}\n")
    found, problems = R.live_dependence(w.ctx(), str(chart))
    assert found["revision"] == {"templates/claim.yaml": 1} and len(problems) == 1
    assert "asks in ['templates/claim.yaml'] for the number of the revision" in problems[0]
    (chart / "templates" / "claim.yaml").unlink()
    notes.write_text(f"{{{{ define \"x\" }}}}{{{{ {asks} }}}}hello{{{{ end }}}}{{{{ end }}}}\n")
    assert R.live_dependence(w.ctx(), str(chart))[0]["revision"] == {"templates/NOTES.txt": 1}


def test_a_packed_subchart_is_refused(w, chart):
    (chart / "charts").mkdir()
    (chart / "charts" / "x-1.0.0.tgz").write_bytes(b"packed")
    found, problems = R.live_dependence(w.ctx(), str(chart))
    assert found["packed"] == {"charts/x-1.0.0.tgz": 6}
    assert problems == ["the chart holds packed subcharts (['charts/x-1.0.0.tgz']): nothing searches their templates here"]


@pytest.mark.parametrize("change", [
    # another lookup under the reviewed FILE NAME: a Namespace lookup guarding a ClusterRoleBinding
    lambda chart: (chart / "templates" / "forecaster-tls.yaml").write_text(
        TLS_TEMPLATE + '{{ if (lookup "v1" "Namespace" "" "x") }}kind: ClusterRoleBinding{{ end }}\n'),
    lambda chart: (chart / "templates" / "forecaster-tls.yaml").write_text(TLS_TEMPLATE.replace(".Release.Namespace",
                                                                                                 '"kube-system"')),
    lambda chart: (chart / "templates" / "_helpers.tpl").write_text('{{- define "x.tls" -}}another-secret{{- end -}}\n'),
    lambda chart: (chart / "templates" / "_helpers.tpl").unlink(),
])
def test_the_lookup_exception_is_the_reviewed_content_not_a_file_name(w, chart, change):
    change(chart)
    _found, problems = R.live_dependence(w.ctx(), str(chart))
    assert any("lookup in templates/forecaster-tls.yaml" in p and "not the reviewed content" in p for p in problems)


def test_the_charts_own_tls_template_and_helpers_are_the_reviewed_content(w):
    """Pins REVIEWED_LOOKUP to the chart of this commit: changing the template or its helpers fails here until the
    change is reviewed and the constant updated."""
    found, problems = R.live_dependence(w.ctx(), os.path.join(R.repo_root(), R.CHART))
    assert problems == [] and list(found["lookup"]) == ["templates/forecaster-tls.yaml"] and found["capabilities"] == {}
    installed, third, own = R.REVIEWED_LOOKUP["templates/forecaster-tls.yaml"]["with"]["templates/_helpers.tpl"]      # all, or no plan
    assert installed.startswith("cc5fe690f32d54b3") and third.startswith("0b1c0afdd2669dd5") and own not in (installed, third)       # git show 0c125cc:<the file> | sha256sum; the second: release revision 3


def test_the_mutating_calls_shape_is_an_exact_allowlist(w):
    c = w.ctx()
    argv = w.plan()[0]["actions"][0]["argv"]
    assert R.argv_problems(c, argv, "upgrade", R.UPGRADE_OPTIONS) == []
    for bad in (argv + ["--skip-crds"], argv[:-2], argv[:4] + ["--history-max", "3"] + argv[4:],
                [argv[0], "install"] + argv[2:], argv[:2] + ["another-release"] + argv[3:],
                argv[:4] + argv[6:] + argv[4:6], argv + ["extra-positional"]):
        assert R.argv_problems(c, bad, "upgrade", R.UPGRADE_OPTIONS), bad
    rb = [argv[0], "rollback", w.release, "1", *c.conn(), "--wait", "--timeout", "5m"]
    assert R.argv_problems(c, rb, "rollback", R.ROLLBACK_OPTIONS) == []
    assert R.argv_problems(c, rb + ["--force"], "rollback", R.ROLLBACK_OPTIONS)


# --- finishing after an interruption, and the reviewed disposition ----------------------------------------------------

def test_an_interruption_after_the_rollbacks_applied_receipt_is_finished_without_running_helm_again(rec, monkeypatch):
    w, real = rec, X.receipt
    w.helm.mode = "fail"
    with pytest.raises(X.StagingError):
        w.upgrade()
    w.helm.mode = "ok"
    PF.crash_owner(w.ctx().record)

    def receipt(record, helper, event, data, clock=None):
        if event.startswith("reconciled-"):
            raise Died()                                   # after step-2 applied is durable, before the reconciliation
        return real(record, helper, event, data, clock)
    monkeypatch.setattr(X, "receipt", receipt)
    with pytest.raises(Died):
        w.rollback()
    monkeypatch.setattr(X, "receipt", real)
    lock = PF.lock_file(w.ctx().record)
    assert w.lock() and not os.path.exists(lock + ".recovery") and w.events()[-1] == "step-2"
    assert C.unresolved_intents(w.ctx().record.doc) == {"release": ["1"]}
    plan, saved = w.plan(R.plan_rollback, "plan-rollback")
    assert (plan["form"], plan["problems"]) == ("finalize", [])
    assert plan["actions"] == [{"op": "finalize-rollback", "upgrade_step": "1", "rollback_step": "2", "revision": 3}]
    r = R.apply_rollback(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])
    assert r["event"] == "reconciled-1" and (r["data"]["observed"], r["data"]["by"]) == ("rolled-back", "step-2")
    assert not w.lock() and len(w.helm.mutating()) == 2    # the upgrade and the one rollback: no second rollback
    assert C.unresolved_intents(w.ctx().record.doc) == {}


def test_finishing_asks_nothing_more_about_the_revision_that_was_returned_to(rec, monkeypatch):
    """The rollback is applied and receipted, and its destination was looked at then: what becomes of that object now
    changes nothing in the release. Helm may prune it."""
    w, real = rec, X.receipt
    w.helm.mode = "fail"
    with pytest.raises(X.StagingError):
        w.upgrade()
    w.helm.mode = "ok"
    PF.crash_owner(w.ctx().record)
    monkeypatch.setattr(X, "receipt", lambda record, helper, event, data, clock=None: (_ for _ in ()).throw(Died())
                        if event.startswith("reconciled-") else real(record, helper, event, data, clock))
    with pytest.raises(Died):
        w.rollback()
    monkeypatch.setattr(X, "receipt", real)
    w.helm.revisions.pop(0)
    plan, _saved = w.plan(R.plan_rollback, "plan-rollback")
    assert (plan["form"], plan["problems"]) == ("finalize", [])
    assert w.rollback()["event"] == "reconciled-1" and not w.lock() and len(w.helm.mutating()) == 2


def test_finishing_is_refused_when_the_release_is_no_longer_the_applied_rollback(rec, monkeypatch):
    w, real = rec, X.receipt
    w.helm.mode = "pending"
    with pytest.raises(X.StagingError):
        w.upgrade()
    w.helm.mode = "ok"
    PF.crash_owner(w.ctx().record)
    monkeypatch.setattr(X, "receipt", lambda record, helper, event, data, clock=None: (_ for _ in ()).throw(Died())
                        if event.startswith("reconciled-") else real(record, helper, event, data, clock))
    with pytest.raises(Died):
        w.rollback()
    monkeypatch.setattr(X, "receipt", real)
    lock = PF.lock_file(w.ctx().record)
    os.rename(lock, lock + ".aside")                         # somebody deletes it
    assert w.plan(R.plan_rollback, "plan-rollback")[0]["problems"] == [R.NO_LOCK]
    os.rename(lock + ".aside", lock)
    w.helm.revisions[-1]["uid"] = "storage-uid-recreated"
    plan, saved = w.plan(R.plan_rollback, "plan-rollback")
    assert plan["form"] == "finalize" and any("is not the one its receipt recorded" in p for p in plan["problems"])
    w.helm.revisions[-1]["status"] = "superseded"
    w.helm.revisions.append(w.helm.rev(4, "deployed", "Upgrade complete"))
    plan, saved = w.plan(R.plan_rollback, "plan-rollback")
    assert any("the newest revision is not the applied rollback's revision 3" in p for p in plan["problems"])
    with pytest.raises(X.StagingError, match="problems"):
        R.apply_rollback(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])
    assert w.lock()


def interrupted_rollback(w):
    w.upgrade()
    real = w.helm.rollback

    def rollback(argv):
        real(argv)
        raise Died()
    w.helm.rollback = rollback
    with pytest.raises(Died):
        w.rollback()
    w.helm.rollback = real


def do_dispose(w):
    _plan, saved = w.plan(R.plan_dispose, "plan-dispose")
    return R.dispose(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])


def test_an_interrupted_rollback_is_settled_by_a_reviewed_disposition_with_its_evidence(rec):
    w = rec
    interrupted_rollback(w)
    plan, saved = w.plan(R.plan_dispose, "plan-dispose")
    assert plan["problems"] == [] and (plan["kind"], plan["state"]) == ("dispose", "installed")
    assert plan["actions"] == [{"op": "dispose", "step": "2", "intent_op": "helm-rollback", "state": "installed"}]
    assert plan["groups"] == {"2": "empty"} and plan["storage"]["revision"] == 3
    assert plan["evidence"]["differs_from_installed"] == 0 and plan["evidence"]["differs_from_new"] > 0
    with pytest.raises(X.StagingError, match="refusing to recover"):       # the executor is not proven gone
        R.dispose(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])
    PF.crash_owner(w.ctx().record)
    plan, saved = w.plan(R.plan_dispose, "plan-dispose")                   # the lock file changed: a new plan
    r = R.dispose(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])
    assert r["event"] == "reconciled-2" and (r["data"]["observed"], r["data"]["state"]) == ("disposed", "installed")
    assert not w.lock() and w.events()[-2:] == ["disposition", "reconciled-2"] and len(w.helm.mutating()) == 2
    assert X.last(X.receipts(w.ctx().record, "recover"), "lock-recovered")["data"]["by"] == "release dispose"


def test_a_killed_guarded_rollback_leaves_two_intents_and_one_disposition_settles_both(rec):
    w = rec
    w.helm.mode = "fail"
    with pytest.raises(X.StagingError):
        w.upgrade()
    PF.crash_owner(w.ctx().record)
    w.helm.mode = "pending"                                # its helm wrote the rollback revision and was killed
    with pytest.raises(X.StagingError, match="is unresolved"):
        w.rollback()
    plan, _ = w.plan(R.plan_dispose, "plan-dispose")
    assert plan["problems"] == [] and plan["state"] == "installed" and [a["step"] for a in plan["actions"]] == ["1", "2"]
    do_dispose(w)
    assert not w.lock() and C.unresolved_intents(w.ctx().record.doc) == {}


def test_an_upgrade_without_revision_evidence_is_not_disposable_because_its_request_can_still_commit(rec):
    w = rec
    w.helm.mode = "lost"                                   # the revision-create was accepted; its answer was lost
    with pytest.raises(X.StagingError):
        w.upgrade()
    PF.crash_owner(w.ctx().record)
    plan, saved = w.plan(R.plan_dispose, "plan-dispose")
    again, _ = w.plan(R.plan_dispose, "plan-dispose")      # two observations that agree prove nothing here
    assert again["history"] == plan["history"]
    assert [p for p in plan["problems"] if "step 1" in p] == [
        "step 1: Helm executed and revision 2 does not exist. A request the API server accepted can still commit, and "
        "nothing read here can show that it will not: this case is not disposable and stays unresolved"]
    with pytest.raises(X.StagingError, match="problems"):
        R.dispose(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])
    assert w.lock() and "disposition" not in w.events()
    # ...and now the queued request completes, with no second client submission: the lock was still held
    w.helm.revisions.append(w.helm.rev(2, "pending-upgrade", "Preparing upgrade"))
    assert w.lock() and len(w.helm.mutating()) == 1
    assert C.unresolved_intents(w.ctx().record.doc) == {"release": ["1"]}


def test_a_rollback_without_revision_evidence_is_not_disposable_either(rec):
    w = rec
    w.upgrade()
    w.helm.mode = "lost"
    with pytest.raises(X.StagingError, match="is unresolved"):
        w.rollback()
    PF.crash_owner(w.ctx().record)
    plan, _ = w.plan(R.plan_dispose, "plan-dispose")       # the live state is exactly "upgraded", and still: no
    assert any("step 2: Helm executed and revision 3 does not exist" in p for p in plan["problems"])


def test_an_applied_upgrade_can_also_be_disposed_as_upgraded(rec):
    w = rec
    die_after(w)
    PF.crash_owner(w.ctx().record)
    plan, _ = w.plan(R.plan_dispose, "plan-dispose")
    assert plan["problems"] == [] and plan["state"] == "upgraded"
    assert do_dispose(w)["data"]["state"] == "upgraded" and not w.lock()


@pytest.mark.parametrize("damage,text", [
    (lambda w: setattr(w, "group", "alive"), "its Helm process group is not proven gone (alive)"),
    (lambda w: w.set_forecaster("to"), "is in neither reviewed state"),            # a rollback revision, new forecaster
    (lambda w: w.api.obj("Deployment", w.from_docs[-1]["metadata"]["name"], w.control_ns)["spec"]["template"]["spec"][
        "containers"][0].update(command=["x"]), "is in neither reviewed state"),
    (lambda w: w.helm.revisions[-1].update(status="failed"), "not the one deployed revision"),
    (lambda w: w.helm.revisions[-1].update(description="Upgrade complete"), "is in neither reviewed state"),
    (lambda w: w.helm.revisions[-1].update(gone=True), "was not found as Helm's object"),
    *DESTINATION.values(),                                 # what the interrupted rollback restored came from there
    (lambda w: X.receipt(w.ctx().record, "bounded", "intent-9", {"op": "create", "kind": "Job", "namespace": "demo",
                                                                  "name": "x", "context": {}}),
     "only this helper's Helm intents may be open"),
    (lambda w: w.role_perm.update(trainer={"verdict": "unproven"}), "the trainer's replica-write permission"),
])
def test_a_disposition_is_refused_unless_every_piece_of_evidence_holds(rec, damage, text):
    w = rec
    interrupted_rollback(w)
    PF.crash_owner(w.ctx().record)
    damage(w)
    plan, saved = w.plan(R.plan_dispose, "plan-dispose")
    assert any(text in p for p in plan["problems"]), plan["problems"]
    with pytest.raises(X.StagingError, match="problems"):
        R.dispose(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])
    assert w.lock() and "disposition" not in w.events()


def test_a_disposition_knows_the_storage_object_of_the_rollbacks_own_revision_once_it_was_seen(rec):
    w, (change, text) = rec, STORED["the newest one replaced"]
    w.upgrade()
    w.helm.mode = "pending"                                # the revision is written and read, and Helm did not end cleanly
    with pytest.raises(X.StagingError, match="its provenance is ambiguous"):
        w.rollback()
    PF.crash_owner(w.ctx().record)
    assert w.plan(R.plan_dispose, "plan-dispose")[0]["problems"] == []
    change(w)
    plan, saved = w.plan(R.plan_dispose, "plan-dispose")
    assert any(text in p for p in plan["problems"]), plan["problems"]
    with pytest.raises(X.StagingError, match="problems"):
        R.dispose(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])
    assert w.lock() and "disposition" not in w.events()


def test_a_state_that_moved_during_the_review_voids_the_disposition(rec):
    w = rec
    interrupted_rollback(w)
    PF.crash_owner(w.ctx().record)
    _plan, saved = w.plan(R.plan_dispose, "plan-dispose")
    w.api.obj("Pod", f"{w.release}-forecaster-0", w.control_ns)["status"]["containerStatuses"][0]["restartCount"] = 2
    was = w.helm.revisions[-1].get("version", "7")
    w.helm.revisions[-1]["version"] = "8"                    # its storage Secret was edited
    with pytest.raises(X.StagingError, match="no longer produces the reviewed plan"):
        R.dispose(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])
    assert w.lock() and "disposition" not in w.events()
    w.helm.revisions[-1]["version"] = was                    # and a pod that crashes meanwhile holds up nothing
    assert R.dispose(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])["event"] == "reconciled-2" and not w.lock()


def test_there_is_nothing_to_dispose_of_without_an_open_intent(rec):
    w = rec
    w.upgrade()
    plan, saved = w.plan(R.plan_dispose, "plan-dispose")
    assert any("there is nothing to dispose of" in p for p in plan["problems"])


# --- one host: Helm and an Active period exclude each other -------------------------------------------------------------

@pytest.fixture
def period(rec, tmp_path, monkeypatch):
    """active.py on the same host, for the same cluster: its record names this release's record. With the REAL lock of the
    host instead of active_world's."""
    record = rec.ctx().record
    with open(record.path, "rb") as fh:
        pin = {"path": record.path, "sha256": hashlib.sha256(fh.read()).hexdigest()}
    yield from period_with(pin, record, tmp_path, monkeypatch)


@pytest.fixture
def period_apart(rec, tmp_path, monkeypatch):
    """The same, but somebody reviewed a record of the same run and cluster that names another folder for the lock file."""
    record = rec.ctx().record
    data = json.dumps(dict(record.doc, lock_dir=str(tmp_path / "apart"))).encode()
    (tmp_path / "apart.json").write_bytes(data)
    pin = {"path": str(tmp_path / "apart.json"), "sha256": hashlib.sha256(data).hexdigest()}
    yield from period_with(pin, record, tmp_path, monkeypatch)


def period_with(pin, record, tmp_path, monkeypatch):
    monkeypatch.setattr(AW.Process, "_host_lock", lambda p: A.Active.host_lock(p.active))
    monkeypatch.setattr(AW.Process, "_release", lambda _p, fd: os.close(fd))
    path, doc = AW.record(str(tmp_path / "period"), evaluation_record=pin, run_id=record.doc["run_id"])
    world = AW.World(path, doc)
    world.quick, world.late = True, 0
    yield world
    world.close()


def left(w):
    """What a helper that was refused may not have changed: the journals, Helm's calls and the lock directory."""
    return (tree_digest(os.path.join(w.ctx().record.evidence_dir, "receipts")), len(w.helm.mutating()),
            {n: open(os.path.join(os.path.dirname(PF.lock_file(w.ctx().record)), n)).read()
             for n in os.listdir(os.path.dirname(PF.lock_file(w.ctx().record)))})


def saved_plan(w, way):
    fn, name = {"upgrade": (R.plan_upgrade, "plan-upgrade"), "rollback": (R.plan_rollback, "plan-rollback"),
                "dispose": (R.plan_dispose, "plan-dispose")}[way]
    return w.plan(fn, name)[1]


def applied(w, way, saved):
    fn = {"upgrade": R.apply_upgrade, "rollback": R.apply_rollback, "dispose": R.dispose}[way]
    return fn(w.ctx(), X.load_plan(saved["plan"]), saved["plan_digest"])["data"]


@pytest.mark.parametrize("way", ["upgrade", "rollback"])
def test_helm_and_arm_are_never_both_let_through(rec, period, way):
    """`arm` had looked, then a helper took its lock file and looked as well, and both went on: `arm` succeeded while the
    evaluation lock existed, and Helm said `applied` although the trigger had appeared during the helper's last check."""
    w = rec
    w.upgrade() if way == "rollback" else None
    saved, before, outcome = saved_plan(w, way), left(w), []
    last_check, armed = threading.Event(), threading.Event()

    def permission_check(_n):
        last_check.set()
        assert armed.wait(60)
        if period.trigger:
            w.api.put(AW.clone(period.trigger))
        return PASS

    def helper():
        try:
            outcome.append(applied(w, way, saved)["result"])
        except X.StagingError as e:
            outcome.append(str(e))
    thread = threading.Thread(target=helper)

    def typed(_p):                                         # after the checks of `arm`, before its first write
        w.perm = permission_check
        thread.start()
        while thread.is_alive() and not last_check.is_set():
            time.sleep(0.01)
    once(period, "kubectl", "auth", typed)
    arm = period.run("arm")
    armed.set()
    thread.join(60)
    assert (arm.code, period.armed) == (0, True) and outcome != ["applied"], (arm.said, outcome)
    assert "arm, grant, activate or back" in outcome[0] and left(w) == before          # refused before anything was made


def before_its_lock(_w, typed, monkeypatch):
    for lock in (C.exclusive_lock, C.recovery_guard):      # the second one goes on under a crashed upgrade's lock file
        monkeypatch.setattr(lock, "__enter__", lambda self, real=lock.__enter__: (typed(), real(self))[1])


def after_its_lock_file(w, typed, monkeypatch):
    path, real = PF.lock_file(w.ctx().record), os.unlink
    monkeypatch.setattr(os, "unlink", lambda p, **kw: (real(p, **kw), typed() if p == path else None)[0])


POINTS = {
    "before it has its lock": before_its_lock,
    "in its last check": lambda w, typed, _mp: setattr(w, "perm", lambda _n: (typed(), PASS)[1]),
    "while Helm runs": lambda w, typed, _mp: setattr(w.helm, "at_launch", typed),
    "while the outcome is read": lambda _w, typed, mp: mp.setattr(
        R, "_first_seen", lambda *a, real=R._first_seen: (typed(), real(*a))[1]),
    "after its lock file is gone": after_its_lock_file}


@pytest.mark.parametrize("way", WAYS)
@pytest.mark.parametrize("point", POINTS)
def test_no_command_begins_while_a_helper_is_on_its_way_to_helm_and_back(rec, period, monkeypatch, point, way):
    """From before its lock file until after it. `stop` and `watch` are for everybody at any time."""
    nothing_begins(rec, period, monkeypatch, point, way)


@pytest.mark.parametrize("way", WAYS)
@pytest.mark.parametrize("point", ["in its last check", "while Helm runs"])
def test_nor_when_the_two_records_name_different_folders(rec, period_apart, monkeypatch, point, way):
    """`arm` succeeded while Helm ran: the two had locked different folders. The lock is named after the cluster now."""
    nothing_begins(rec, period_apart, monkeypatch, point, way)


def nothing_begins(rec, period, monkeypatch, point, way):
    w, seen = rec, {}
    saved = ready_for(w, way)

    def typed():
        if not seen:
            seen["now"], t = None, period.t
            seen.update({c: period.run(c) for c in ("arm", "grant", "activate", "back")})
            seen["now"] = period.t - t                       # a refused command has asked the cluster nothing
            seen.update({c: period.run(c) for c in ("watch", "stop")})
    POINTS[point](w, typed, monkeypatch)
    assert applied(w, way.split()[-1], saved)["result"] == "applied" and not w.lock()
    assert seen.pop("now") == 0 and {c: p.code for c, p in seen.items()} == {
        "arm": 1, "grant": 1, "activate": 1, "back": 1, "watch": 0, "stop": 0}, {c: p.said for c, p in seen.items()}
    assert all("REFUSED, nothing was changed" in seen[c].said[-1] and "or a helper of the evaluation lock" in seen[c].said[-1]
               for c in ("arm", "grant", "activate", "back")) and period.requests == []
    assert period.run("arm").code == 0                       # and now it is free


def ready_for(w, way):
    """Everything up to the reviewed plan of that way to Helm, or past it."""
    if way in ("rollback", "dispose"):
        w.upgrade() if way == "rollback" else interrupted_rollback(w)
    if way == "guarded rollback":
        w.helm.mode = "fail"
        with pytest.raises(X.StagingError):
            w.upgrade()
        w.helm.mode = "ok"
    if way == "recover":
        die_after(w)
    if w.lock():
        PF.crash_owner(w.ctx().record)
    return X.save_plan(w.ctx().record, "recover", recover_plan(w), "recover-plan") if way == "recover" else \
        saved_plan(w, way.split()[-1])


@pytest.mark.parametrize("way, command", [
    ("upgrade", "arm"), ("upgrade", "grant"), ("upgrade", "activate"), ("upgrade", "back"), ("rollback", "arm"),
    ("rollback", "back"), ("guarded rollback", "back"), ("dispose", "back"), ("recover", "back")])
def test_no_helper_begins_while_a_command_is_at_work(rec, period, way, command):
    """Beside a lock file that a crash has left only `back` can be at work: the others refuse that file."""
    w, steps, refused = rec, ("arm", "watch", "grant", "activate"), []
    if command in steps[1:]:
        period.there(*steps[:steps.index(command)])
    saved = ready_for(w, way)
    before = left(w)

    def go():
        if way == "recover":
            return X.recover(w.ctx().record, w.ctx().kube, X.load_plan(saved["plan"]), saved["plan_digest"])
        return applied(w, way.split()[-1], saved)

    def typed(_p):
        with pytest.raises(X.StagingError, match="nothing was done: another helper is at work on this host, or an arm, grant, "
                                                 "activate or back"):
            go()
        refused.append(left(w) == before)
    once(period, "kubectl", "auth", typed, command=command)
    p = period.run(command)
    assert p.code == 0 and refused == [True], p.said
    go()                                                     # the command has ended: the same reviewed plan goes through
    assert left(w) != before and not w.lock()


def test_recover_looks_at_the_cluster_under_the_lock_of_the_host(rec, monkeypatch):
    """What it had seen before it had the lock may be another helper's work in the meantime."""
    saved, real, alone = ready_for(rec, "recover"), X.recover_plan, []

    def plan(record, kube):
        with pytest.raises(X.StagingError, match="another helper is at work on this host"), X.alone(record):
            pass
        alone.append(True)
        return real(record, kube)
    monkeypatch.setattr(X, "recover_plan", plan)
    X.recover(rec.ctx().record, rec.ctx().kube, X.load_plan(saved["plan"]), saved["plan_digest"])
    assert alone == [True] and not rec.lock()


def test_a_crashed_helper_holds_up_what_gives_and_not_the_way_back(rec, period):
    """The lock of the host ended with it, its lock file is there."""
    period.there("arm", "watch", "grant")
    die_after(rec)
    for command in ("arm", "grant", "activate"):
        p = period.run(command)
        assert p.code == 1 and "the evaluation lock is taken: another helper is at work, or was interrupted" in p.said[-1]
    assert period.armed and period.binding and period.pa["spec"]["mode"] == "Recommend"
    assert period.run("back").code == 0 and period.shadow() == [] and rec.lock()
    period.sleep(60)                                         # the old `watch` has ended as well
    assert period.run("arm").code == 1
    recover(rec)
    assert not rec.lock() and period.run("arm").code == 0


@pytest.mark.parametrize("way", ["upgrade", "rollback"])
def test_a_period_that_was_opened_elsewhere_during_the_last_proof_is_seen(rec, period, way):
    """The lock of this host says nothing about another one. The proofs take minutes, so the look at the period comes after
    them."""
    w = rec
    w.upgrade() if way == "rollback" else None
    saved, before = saved_plan(w, way), left(w)
    w.perm = lambda _n: (w.api.put({"kind": "Lease", "metadata": {
        "name": f"{T.PREFIX}-trigger-act1", "namespace": w.control_ns, "labels": {T.ROLE_LABEL: T.WATCHDOG}}}), PASS)[1]
    with pytest.raises(X.StagingError, match=f"the {way} plan has problems: .*an Active period is open"):
        applied(w, way, saved)
    assert left(w) == before
    assert any("an Active period is open" in p for p in w.plan()[0]["problems"])
