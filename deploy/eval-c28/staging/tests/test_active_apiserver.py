"""active.py against a REAL kube-apiserver (apiserver.py), every command as its own process with the real kubectl. The
operator's identity has the rights that this repository's chart renders for it, and a token of its own; the watchdog is the
program out of its own ConfigMap, if the command of its container takes it, as a process with its ServiceAccount's token.
`Hands` does what no controller does here.

Times are real. C28_TIME_SCALE (3) shortens the decision interval of a minute and the outages alike; with 1 the API server
is away for 30 seconds, 2 minutes and 5 minutes. A loaded machine needs the seconds that a higher scale would save."""
import base64
import http.client
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time

import pytest

import active as A
import active_world as AW
import apiserver
import transition_objects as T
import transition_watchdog as W
from active_world import CTL, FULL, N, NS, OP, R

pytestmark = apiserver.needed
SCALE = float(os.environ.get("C28_TIME_SCALE", "3"))
INTERVAL = int(60 / SCALE)
STAGING = os.path.dirname(os.path.abspath(A.__file__))
CHART = os.path.join(STAGING, "..", "..", "..", "charts", "predictive-autoscaler")
RBAC, APPS, PAS, LEASES = (f"/apis/{g}/namespaces" for g in ("rbac.authorization.k8s.io/v1", "apps/v1",
                                                             "autoscaling.devkuban.com/v1alpha1", "coordination.k8s.io/v1"))
BINDING, ADMISSION = f"{RBAC}/{NS}/rolebindings/{T.PERMISSION}", "/apis/admissionregistration.k8s.io/v1"
DELETIONS = {"apiGroups": [AW.RBAC], "apiVersions": ["v1"], "operations": ["DELETE"], "resources": ["rolebindings"]}
VERBS = ("get", "list", "watch", "create", "update", "patch", "delete", "deletecollection", "bind", "escalate",
         "impersonate", "use", "approve", "sign", "*")
# The pod's file paths are the defaults of KubeApi; here they are this ServiceAccount's token and this server's certificate.
IN_POD = ("import sys; sys.path.insert(0, sys.argv.pop(1)); import transition_watchdog as W; "
          "W.KubeApi.__init__.__defaults__ = (sys.argv.pop(1), sys.argv.pop(1), *W.KubeApi.__init__.__defaults__[2:]); "
          "sys.exit(W.main())")


class Cluster:
    def __init__(self, d):
        self.d, self.server, self.over = d, apiserver.Server(d), threading.Event()
        self.kids, self.dogs, self.decided = [], {}, {}
        self.no_node, self.not_started = False, 0              # no pod of the watchdog starts; how often its command refused
        self.hands = threading.Thread(target=self._hands, daemon=True)

    def install(self):
        """The demonstration as release revision 3 leaves it."""
        self.server.start()
        self.admin, k = self.server.client(), self.server.kubectl
        for ns in (NS, CTL, "other"):
            self.post("/api/v1/namespaces", {"metadata": {"name": ns}})
        k("apply", "-f", os.path.join(CHART, "crds"))
        self.until(60, lambda: self.get(f"{PAS}/{NS}/predictiveautoscalers"))           # the new kind is served
        pod = {"metadata": {"labels": {"a": "b"}}, "spec": {"containers": [{"name": "c", "image": "x"}]}}
        for name in (N, R):
            self.post(f"{APPS}/{NS}/deployments", {"metadata": {"name": name}, "spec": {
                "replicas": 12, "selector": {"matchLabels": {"a": "b"}}, "template": pod}})
            self.post(f"{PAS}/{NS}/predictiveautoscalers", {
                "apiVersion": "autoscaling.devkuban.com/v1alpha1", "kind": "PredictiveAutoscaler",
                "metadata": {"name": name}, "spec": AW.spec(name)})
        rendered = self.chart(self.get(f"{APPS}/{NS}/deployments/{N}")["metadata"]["uid"])
        self.rules = [r for o in rendered if o["kind"] in ("ClusterRole", "Role") for r in o["rules"]]
        node = self.post("/api/v1/nodes", {"metadata": {"name": "cp-1", "labels": {A.CONTROL_PLANE: "true"}}})
        api = next(o for o in AW.objects() if o["metadata"]["name"] == "kube-apiserver-cp-1")
        api["spec"]["containers"][0]["command"] = ["kube-apiserver", "--request-timeout=3s"]
        self.pod("kube-system", api["metadata"]["name"], {"labels": {"component": "kube-apiserver"}}, api["spec"], api["status"])
        self.operator = self.server.client(self.token(CTL, OP))
        self.hands.start()
        self.path, self.doc = self.record(node)
        self.until(60, lambda: A.serving(self.get(f"{APPS}/{CTL}/deployments/{OP}"), 1) and all(
            A.serving(self.get(f"{APPS}/{NS}/deployments/{name}"), 12) and
            A.confirms(self.get(f"{PAS}/{NS}/predictiveautoscalers/{name}"), "Recommend") for name in (N, R)))

    def get(self, path):
        code, o = self.admin.call("GET", path)
        return o if code == 200 else None

    def post(self, path, o):
        code, out = self.admin.call("POST", path, o)
        assert code == 201, out
        return out

    def pod(self, ns, name, metadata, spec, status):
        o = self.post(f"/api/v1/namespaces/{ns}/pods", {"metadata": dict(metadata, name=name), "spec": spec})
        assert self.admin.call("PUT", f"/api/v1/namespaces/{ns}/pods/{name}/status", dict(o, status=status))[0] == 200

    def token(self, ns, sa):
        return self.post(f"/api/v1/namespaces/{ns}/serviceaccounts/{sa}/token", {
            "apiVersion": "authentication.k8s.io/v1", "kind": "TokenRequest",
            "spec": {"expirationSeconds": 7200}})["status"]["token"]

    def chart(self, target_uid):
        """The operator as this repository's chart installs it: the allowlist entry, and no write role."""
        assert shutil.which("helm"), "helm is needed for the operator's real rights"
        (self.d / "values.json").write_text(json.dumps({
            "prometheus": {"url": "http://p:80"}, "networkPolicy": {"prometheus": {"ipBlocks": ["10.0.0.0/8"]}},
            "operator": {"watchNamespaces": [NS], "rbac": {"scaleWrite": False},
                         "writeAllowlist": [{"namespace": NS, "name": N, "uid": target_uid}]}}))
        text = subprocess.run([
            "helm", "template", FULL.split("-predictive")[0], CHART, "-n", CTL, "-f", str(self.d / "values.json"),
            "--show-only", "templates/operator.yaml", "--show-only", "templates/operator-rbac.yaml"], check=True,
            capture_output=True, text=True, env=dict(os.environ, KUBECONFIG="/dev/null")).stdout
        text, made = self.server.kubectl("create", "-f", "-", "-o", "json", input=text), []
        while text.strip():
            o, end = json.JSONDecoder().raw_decode(text)
            made, text = [*made, o], text[end:].lstrip()
        assert [o["metadata"]["name"] for o in made if o["kind"] == "Deployment"] == [OP]
        return made

    def record(self, node):
        path, doc = AW.record(
            str(self.d / "rec"), kubeconfig=self.server.kubeconfig, decision_interval_seconds=INTERVAL,
            cluster_uid=self.get("/api/v1/namespaces/kube-system")["metadata"]["uid"],
            apiserver={"control_plane_nodes": [{k: node["metadata"][k] for k in ("name", "uid")}], "defaults": {}})
        for t in ("target", "copy"):
            pa = self.get(f"{PAS}/{NS}/predictiveautoscalers/{doc[t]['name']}")
            doc[t].update(uid=self.get(f"{APPS}/{NS}/deployments/{doc[t]['name']}")["metadata"]["uid"],
                          autoscaler_uid=pa["metadata"]["uid"], settings_sha256=A.settings_sha256(pa["spec"]))
        for what, content in (("operator_rules", self.rules), ("schedule", {
                "origin_ms": int(time.time() - 600) * 1000, "per_minute_days": [[100] * 300 + [1000] * 60]})):
            data = json.dumps(content).encode()
            with open(doc[what]["path"], "wb") as fh:
                fh.write(data)
            doc[what]["sha256"] = AW.hashlib.sha256(data).hexdigest()
        with open(path, "w") as fh:
            json.dump(doc, fh)
        return path, doc

    # --- the program ---

    def start(self, command, *args):
        p = subprocess.Popen(
            [sys.executable, "-B", os.path.join(STAGING, "active.py"), "--record", self.path, command, *args],
            env=self.server.env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            preexec_fn=apiserver.die_with_me)
        self.kids.append(p)
        return p

    def run(self, command, *args, code=0):
        p = self.start(command, *args)
        out = p.communicate(timeout=1200)[0]
        assert p.returncode == code, out
        return out

    def there(self, *upto):
        self.run("arm")
        watch = self.start("watch")
        self.until(20, self.beat)
        first = self.beat()
        self.until(90, lambda: self.beat() > first)            # its first proof is over: `grant` refuses while that takes long
        for command in upto:
            self.run(command)
        return watch

    def beat(self):
        return W.renew_stamp(self.get(f"{LEASES}/{CTL}/leases/{T.PREFIX}-heartbeat-act1"))

    def holder(self):
        return A.holder(self.get(f"{LEASES}/{CTL}/leases/{T.PREFIX}-trigger-act1"))

    def until(self, seconds, check):
        end = time.time() + seconds
        while not check():
            assert time.time() < end, "it did not happen in time"
            time.sleep(0.2)

    def at_rest(self):
        return self.get(f"{PAS}/{NS}/predictiveautoscalers/{N}")["spec"]["mode"] == "Recommend" and \
            self.get(f"{APPS}/{NS}/deployments/{N}")["spec"]["replicas"] == 12

    # --- controllers, kubelet and operator ---

    def _hands(self):
        me = self.server.client()
        while not self.over.wait(0.3):
            try:
                self._pass(me)
            except (OSError, http.client.HTTPException, ValueError, KeyError):
                pass                                           # the API server is away, or something just changed

    def _pass(self, me):
        for ns in (NS, CTL):
            deps = me.call("GET", f"{APPS}/{ns}/deployments")[1]["items"]
            for dep in deps:
                n, m = dep["spec"]["replicas"], dep["metadata"]
                st = dict(observedGeneration=m["generation"], **{k: n for k in (
                    "replicas", "updatedReplicas", "readyReplicas", "availableReplicas")})
                if not A.serving(dep, n):
                    me.call("PUT", f"{APPS}/{ns}/deployments/{m['name']}/status", dict(dep, status=st))
                if m["name"].startswith(T.PREFIX) and m["uid"] not in self.dogs and not self.no_node:
                    self.dogs[m["uid"]] = self._dog(dep)
            if ns == CTL:
                for u in [u for u in self.dogs if u not in {d["metadata"]["uid"] for d in deps}]:
                    self.dogs.pop(u).kill()
                    me.call("DELETE", f"/api/v1/namespaces/{CTL}/pods/dog", {
                        "kind": "DeleteOptions", "apiVersion": "v1", "gracePeriodSeconds": 0})
        for name in (N, R):
            pa = me.call("GET", f"{PAS}/{NS}/predictiveautoscalers/{name}")[1]
            self._decide(name, pa, me.call("GET", f"{APPS}/{NS}/deployments/{name}")[1])

    def _dog(self, dep):
        """The watchdog's one pod: the ConfigMap's script with the Deployment's arguments, once the container's command starts
        it. Until then the kubelet starts the container again and again."""
        template = dep["spec"]["template"]
        spec, command = template["spec"], template["spec"]["containers"][0]["command"]
        home = self.d / dep["metadata"]["uid"]
        home.mkdir(exist_ok=True)
        script = self.server.client().call(
            "GET", f"/api/v1/namespaces/{CTL}/configmaps/{spec['volumes'][0]['configMap']['name']}")[1]
        (home / T.SCRIPT_KEY).write_text(script["data"][T.SCRIPT_KEY])
        if subprocess.run([sys.executable, *command[1:-1], str(home / T.SCRIPT_KEY), "--help"], capture_output=True).returncode:
            self.not_started += 1
            raise ValueError("it is tried again")
        (home / "token").write_text(self.token(CTL, spec["serviceAccountName"]))
        self.pod(CTL, "dog", template["metadata"], dict(spec, nodeName="worker-other"), {
            "phase": "Running", "containerStatuses": [{
                "name": "watchdog", "ready": True, "restartCount": self.not_started, "image": "x", "imageID": "x"}]})
        log = open(home / "log", "w")
        return subprocess.Popen(
            [sys.executable, "-B", "-c", IN_POD, str(home), str(home / "token"), self.server.ca,
             *spec["containers"][0]["args"]], stdout=log, stderr=subprocess.STDOUT,
            env={"KUBERNETES_SERVICE_HOST": "127.0.0.1", "KUBERNETES_SERVICE_PORT": str(self.server.port)},
            preexec_fn=apiserver.die_with_me)

    def _decide(self, name, pa, dep):
        """The operator: it reports with its own token, on a new spec and four times in an interval; in Active it asks for
        4 pods."""
        gen, mode, now = pa["metadata"]["generation"], pa["spec"]["mode"], AW.C.utc_now(time.time)
        if self.decided.get(name) == (gen, time.time() // (INTERVAL / 4)):
            return
        self.decided[name] = gen, time.time() // (INTERVAL / 4)
        said = {"Ready": "True", "CapacityConfigured": "True", "TelemetryAvailable": "True", "ConflictDetected": "False",
                "ScalingActive": "True" if mode == "Active" else "False"}
        code, out = self.operator.call("PUT", f"{PAS}/{NS}/predictiveautoscalers/{name}/status", dict(pa, status={
            "observedGeneration": gen, "mode": mode, "targetUID": dep["metadata"]["uid"],
            "prediction": {"decisionOrigin": now, "calibrationWindows": 0, "prospectiveWindows": 0, "capBinding": False,
                           "eligible": False},
            "conditions": [{"type": k, "status": v, "reason": "Active" if mode == "Active" else "x", "message": "",
                            "lastTransitionTime": now, "observedGeneration": gen} for k, v in said.items()]}))
        assert code in (200, 409), out
        if mode == "Active" and dep["spec"]["replicas"] != 4:
            self.scale(name, 4)

    def scale(self, name, count):
        path = f"{APPS}/{NS}/deployments/{name}/scale"
        code, o = self.operator.call("GET", path)
        return self.operator.call("PUT", path, dict(o, spec={"replicas": count}))[0]

    # --- the authorizer ---

    def rights(self):
        """Everything the authorizer allows the operator's identity: every served resource, every verb, in four namespaces
        and cluster-wide, without a name and with the names that matter."""
        served, out = set(), set()
        for prefix in ["/api/v1"] + [f"/apis/{g['preferredVersion']['groupVersion']}" for g in self.get("/apis")["groups"]]:
            group = prefix.split("/")[2] if prefix != "/api/v1" else ""
            served |= {(group, r["name"], r["namespaced"]) for r in self.get(prefix)["resources"]}
        who = {"user": f"system:serviceaccount:{CTL}:{OP}", "groups": A.P.groups_of(CTL)}
        for group, resource, namespaced in sorted(served):
            plural, _, sub = resource.partition("/")
            for name in ("", N, R) if plural in ("deployments", "predictiveautoscalers", "replicasets",
                                                 "statefulsets") else ("", T.PERMISSION):
                for ns in (NS, CTL, "other", "") if namespaced else ("",):
                    for verb in VERBS:
                        about = {k: v for k, v in dict(verb=verb, group=group, resource=plural, subresource=sub,
                                                       namespace=ns, name=name).items() if v}
                        if self.post("/apis/authorization.k8s.io/v1/subjectaccessreviews", {"spec": {
                                **who, "resourceAttributes": about}})["status"]["allowed"]:
                            out.add((verb, f"{resource}.{group}", ns, name))
        assert len(served) > 60
        return out

    def close(self):
        self.over.set()
        if self.hands.is_alive():
            self.hands.join(30)
        for p in [*self.kids, *self.dogs.values()]:
            p.kill()
            p.wait()
        self.server.kill()


@pytest.fixture
def cluster(tmp_path):
    c = Cluster(tmp_path)
    try:
        c.install()
        yield c
    finally:
        c.close()


def test_the_whole_period_gives_exactly_one_right_and_takes_it_back(cluster):
    c, permission = cluster, ("update", "deployments/scale.apps", NS, N)
    before = c.rights()
    assert "nothing. A new period begins with" in c.run("status")
    c.there()
    out = c.run("arm", code=1)
    assert "a watchdog is there already (armed:" in out and "create" not in out, out
    api = A.Api(c.server.kubeconfig, run=lambda args, **kw: subprocess.run(args, env=c.server.env, **kw))
    with pytest.raises(A.C.ApiError) as e:                                            # what `arm` would hear of another one's
        api.create(f"{LEASES}/{CTL}/leases", {"metadata": {"name": f"{T.PREFIX}-trigger-act1"}})
    assert e.value.status == 409
    assert c.rights() == before                                                       # the allowlist entry gives nothing
    assert c.scale(N, 11) == 403
    c.run("grant")
    assert c.rights() - before == {permission} and before <= c.rights()
    path = f"{APPS}/{NS}/deployments/{N}"
    old = c.operator.call("GET", f"{path}/scale")[1]                                  # the operator computes, and meanwhile
    for count in (11, 12):                                                            # `stop` restores the count
        assert c.admin.call("PATCH", path, {"spec": {"replicas": count}}, "application/merge-patch+json")[0] == 200
    assert c.operator.call("PUT", f"{path}/scale", dict(old, spec={"replicas": 4}))[0] == 409
    c.until(20, lambda: A.serving(c.get(path), 12))                                   # `activate` wants the twelve pods Ready again
    c.run("activate")
    c.until(20, lambda: c.get(f"{APPS}/{NS}/deployments/{N}")["spec"]["replicas"] == 4)          # a real request
    target = c.get(f"{APPS}/{NS}/deployments/{N}")
    role = {"metadata": {"name": "more"}, "rules": [{"apiGroups": ["*"], "resources": ["*"], "verbs": ["*"]}]}
    refused = [c.scale(R, 4), *(c.operator.call(*request)[0] for request in (
        ("PATCH", f"{APPS}/{NS}/deployments/{N}/scale", {"spec": {"replicas": 5}}, "application/merge-patch+json"),
        ("PUT", f"{APPS}/{NS}/deployments/{N}", dict(target, spec=dict(target["spec"], replicas=5))),
        ("DELETE", f"{APPS}/{NS}/deployments/{N}"), ("POST", f"{RBAC}/{NS}/roles", role), ("DELETE", BINDING),
        ("POST", f"/api/v1/namespaces/{CTL}/serviceaccounts/{T.PREFIX}-watchdog-act1/token", {"spec": {}})))]
    assert set(refused) == {403} and "the period runs" in c.run("status")
    out = c.run("stop")
    assert "PERMISSION REVOKED, and proven" in out and c.rights() == before and c.scale(N, 3) == 403 and c.at_rest()
    assert [p.wait(120) for p in c.kids if "watch" in p.args] == [3]
    again = A.Active(c.doc, None).permission()[1]
    c.post(f"{RBAC}/{NS}/rolebindings", again)
    assert c.scale(N, 3) == 403                                                       # without its Role it permits nothing
    c.until(12, lambda: c.get(BINDING) is None)                                       # the triggered watchdog is still there
    c.run("back")
    left = [o["metadata"]["name"] for kind in (f"{RBAC}/{NS}/roles", f"{RBAC}/{NS}/rolebindings", f"{LEASES}/{CTL}/leases",
                                               f"{APPS}/{CTL}/deployments", f"/api/v1/namespaces/{CTL}/configmaps",
                                               f"/api/v1/namespaces/{CTL}/serviceaccounts") for o in c.get(kind)["items"]]
    assert not [n for n in left if n.startswith(T.PREFIX) or n == T.PERMISSION]
    assert c.get(f"{APPS}/{NS}/deployments/{N}")["spec"]["replicas"] == 12 and c.rights() == before
    assert "nothing. A new period begins with" in c.run("status")


def test_the_guard_is_whole_with_all_that_the_server_filled_in_and_what_is_wrong_is_seen(cluster):
    """What `watch` compares twice in every interval, and `grant` before it writes."""
    c, watchdog = cluster, f"{T.PREFIX}-watchdog-act1"
    c.run("arm")
    a = A.Active(c.doc, A.Api(c.server.kubeconfig, run=lambda args, **kw: subprocess.run(args, env=c.server.env, **kw)), "x")
    s = a.look()
    assert (s["unread"], s["others"], a.not_the_guard(s), a.not_the_watchdog(s), len(s)) == ([], [], [], [], 18)
    made = A.seconds(s["trigger"]["metadata"]["creationTimestamp"])
    assert abs(made - time.time()) < 300 and 8 * 86400 - 120 < A.Active.deadline(s) - made <= 9 * 86400 - 120
    old = c.get(f"{LEASES}/{CTL}/leases/{T.PREFIX}-trigger-act1")                       # nobody can change when it was made
    old["metadata"]["creationTimestamp"] = "2027-01-01T00:00:00Z"
    c.admin.call("PUT", f"{LEASES}/{CTL}/leases/{T.PREFIX}-trigger-act1", old)
    now = c.get(f"{LEASES}/{CTL}/leases/{T.PREFIX}-trigger-act1")["metadata"]
    assert (now["uid"], now["creationTimestamp"]) == (old["metadata"]["uid"], s["trigger"]["metadata"]["creationTimestamp"])
    bindings = f"{RBAC}/{NS}/rolebindings"
    c.post(bindings, {"metadata": {"name": "somebody"}, "subjects": [
        {"kind": "ServiceAccount", "name": "somebody", "namespace": "other"}], "roleRef": {
            "apiGroup": AW.RBAC, "kind": "Role", "name": T.PERMISSION}})              # of a Role that is not there yet
    assert f"RoleBinding/{NS}/somebody names Role/{T.PERMISSION} as well" in c.run("grant", code=1)
    assert c.admin.call("DELETE", f"{bindings}/somebody")[0] == c.admin.call("DELETE", f"{bindings}/{watchdog}")[0] == 200
    out = c.run("grant", code=1)
    assert "REFUSED, nothing was changed" in out and "names Role" not in out, out
    assert f"RoleBinding/{watchdog} in {NS} is not the reviewed one: it differs at everything: it is not there" in out
    assert c.get(BINDING) is None and c.get(f"{RBAC}/{NS}/roles/{T.PERMISSION}") is None


def test_a_program_that_was_exchanged_and_put_back_is_never_the_watchdog(cluster):
    """The ConfigMap is immutable: somebody deletes it while no node has room for the pod, and makes another. When the pod has
    started, the reviewed one is back, and every object is the reviewed one. That watchdog ran a month longer."""
    c, maps, name = cluster, f"/api/v1/namespaces/{CTL}/configmaps", f"{T.PREFIX}-watchdog-act1"

    def put(text):
        assert c.admin.call("DELETE", f"{maps}/{name}")[0] == 200
        c.post(maps, dict(reviewed, data={T.SCRIPT_KEY: text}, metadata={
            k: reviewed["metadata"][k] for k in ("name", "labels", "annotations")}))
    c.no_node = True
    arm = c.start("arm")
    c.until(120, lambda: c.get(f"{APPS}/{CTL}/deployments/{name}"))
    reviewed = c.get(f"{maps}/{name}")
    script = reviewed["data"][T.SCRIPT_KEY]
    put(script.replace("float(deadline)", "float(deadline) + 30 * 86400", 1))
    c.no_node = False
    c.until(60, lambda: c.not_started or c.holder()[0] == "armed")
    assert c.holder()[0] == "unarmed"
    put(script)
    out = arm.communicate(timeout=300)[0]
    assert arm.returncode == 2 and "never restarted" in out and "ARMED" not in out, out


def test_a_deletion_that_would_not_take_the_permission_away_is_found_before_it_is_needed(cluster):
    """A policy lets no ServiceAccount delete a RoleBinding, and the authorizer says yes all the same: `grant` asks for the
    deletion itself, as a dry run in the watchdog's name. Then somebody puts a finalizer on the binding: the API server answers
    every deletion with 200, and the operator could go on writing."""
    c, name = cluster, "keep-rolebindings"
    c.post(f"{ADMISSION}/validatingadmissionpolicies", {"metadata": {"name": name}, "spec": {
        "matchConstraints": {"resourceRules": [DELETIONS]}, "validations": [{
            "expression": "!request.userInfo.username.startsWith('system:serviceaccount:')", "message": "it was not found"}]}})
    c.post(f"{ADMISSION}/validatingadmissionpolicybindings", {"metadata": {"name": name}, "spec": {
        "policyName": name, "validationActions": ["Deny"]}})
    c.there()
    out = c.run("grant", code=2)
    assert f"the watchdog could not delete the permission: refused (ValidatingAdmissionPolicy '{name}')" in out, out
    assert "it is taken back" in out and "PERMISSION REVOKED, and proven" in out and c.get(BINDING) is None
    c.run("back")
    assert c.admin.call("DELETE", f"{ADMISSION}/validatingadmissionpolicybindings/{name}")[0] == 200
    watch = c.there("grant")
    assert c.admin.call("DELETE", BINDING + "?dryRun=All")[0] == 200                   # a proxy that drops the body: still dry
    assert c.get(BINDING) and c.scale(N, 11) == 200
    assert c.admin.call("PATCH", BINDING, {"metadata": {"finalizers": ["example.com/keep"]}},
                        "application/merge-patch+json")[0] == 200
    c.until(2 * INTERVAL, lambda: c.scale(N, 10) == 403)       # `watch` sees it in its next look, and takes the Role away
    assert c.get(BINDING)["metadata"]["deletionTimestamp"] and watch.poll() is None
    assert c.admin.call("PATCH", BINDING, {"metadata": {"finalizers": None}}, "application/merge-patch+json")[0] == 200
    out = watch.communicate(timeout=300)[0]
    assert watch.returncode == 3 and "it differs at /metadata/finalizers" in out, out
    assert "stays for as long as it has the finalizers ['example.com/keep']" in out and c.at_rest()


def test_a_webhook_that_does_not_answer_holds_up_no_deletion(cluster):
    """The policy engine of the cluster hangs. It may be ignored, and before that the API server waits ten seconds for it, with
    every deletion of a RoleBinding and every patch of a Deployment. The watchdog hung up after two, and the API server deleted
    nothing; `stop` after ten, and the target stayed at the operator's last count."""
    c, patches = cluster, dict(DELETIONS, apiGroups=["apps"], operations=["UPDATE"], resources=["deployments"])
    watch = c.there("grant")
    assert c.scale(N, 4) == 200
    with socket.socket() as hangs, open(c.server.ca, "rb") as ca:
        hangs.bind(("127.0.0.1", 0))
        hangs.listen(64)                                       # the kernel takes every connection, and nobody answers
        c.post(f"{ADMISSION}/validatingwebhookconfigurations", {"metadata": {"name": "policy-engine"}, "webhooks": [{
            "name": "validate.policy.example.com", "failurePolicy": "Ignore", "timeoutSeconds": 10, "sideEffects": "None",
            "admissionReviewVersions": ["v1"], "rules": [DELETIONS, patches], "clientConfig": {
                "url": f"https://127.0.0.1:{hangs.getsockname()[1]}/", "caBundle": base64.b64encode(ca.read()).decode()}}]})
        time.sleep(3)
        watch.kill()
        c.until(5 * INTERVAL, lambda: c.holder() == ("triggered", "stale-heartbeat"))
        began = time.time()
        c.until(30, lambda: c.get(BINDING) is None)
        assert time.time() - began > 5 and c.scale(N, 7) == 403                       # it did wait for the webhook
        for p in c.dogs.values():                              # and now this host alone, without the watchdog
            p.kill()
        a = A.Active(c.doc, None)
        for kind, o in zip(("roles", "rolebindings"), a.permission()):
            c.get(f"{RBAC}/{NS}/{kind}/{T.PERMISSION}") or c.post(f"{RBAC}/{NS}/{kind}", o)
        assert c.scale(N, 7) == 200
        out = c.run("stop")
        assert "PERMISSION REVOKED, and proven" in out and c.scale(N, 7) == 403 and c.at_rest(), out


def test_a_right_of_another_session_holds_up_only_the_last_step(cluster):
    """Every ServiceAccount of the cluster may create events: nobody can write a count with that. Then the tool is
    uninstalled, but for its binding: the authorizer's "no" has an explanation behind it from then on."""
    c, cluster_rbac = cluster, RBAC.removesuffix("/namespaces")
    c.there("grant", "activate")
    c.until(20, lambda: c.get(f"{APPS}/{NS}/deployments/{N}")["spec"]["replicas"] == 4)
    c.post(f"{cluster_rbac}/clusterroles", {"metadata": {"name": "other-tool"}, "rules": [
        {"apiGroups": [""], "resources": ["events"], "verbs": ["create"]}]})
    c.post(f"{cluster_rbac}/clusterrolebindings", {
        "metadata": {"name": "other-tool"}, "subjects": [{"kind": "Group", "name": "system:serviceaccounts"}],
        "roleRef": {"apiGroup": AW.RBAC, "kind": "ClusterRole", "name": "other-tool"}})
    out = c.run("stop", code=2)
    assert "NOT PROVEN" in out and "let the operator write" not in out and c.scale(N, 3) == 403 and c.at_rest()
    out = c.run("back", code=1)
    assert "ClusterRoleBinding/other-tool -> ClusterRole/other-tool authorizes ['create'] on ['events']" in out
    assert "the watchdog stays until what is named above is done" in out and c.holder()[0] == "triggered"
    assert c.admin.call("DELETE", f"{cluster_rbac}/clusterroles/other-tool")[0] == 200
    back, line = c.start("back"), ""
    while "proof: unproven" not in line:
        line = back.stdout.readline()
        assert line, "it ended"
    assert "ClusterRoleBinding/other-tool refers to ClusterRole/other-tool, which was not found" in back.stdout.readline()
    assert c.admin.call("DELETE", f"{cluster_rbac}/clusterrolebindings/other-tool")[0] == 200
    assert "BACK: Recommend" in back.communicate(timeout=300)[0] and back.returncode == 0


@pytest.mark.parametrize("reason", ["stale-heartbeat", "deadline", "a-person"])
def test_the_watchdog_process_deletes_the_binding_and_one_that_appears_afterwards(cluster, reason):
    c, tick = cluster, int(12 / SCALE)
    c.doc = dict(c.doc, decision_interval_seconds=tick)
    a = A.Active(c.doc, A.Api(c.server.kubeconfig, run=lambda args, **kw: subprocess.run(args, env=c.server.env, **kw)), "x")
    deadline, trigger = time.time() + (7 * tick if reason == "deadline" else 3600), "-"
    for i in range(len(a.guard())):
        made = a.make(a.guard(deadline, trigger)[i])
        trigger = made["metadata"]["uid"] if i == 0 else trigger
    c.until(20, lambda: c.holder()[0] == "armed")
    s, itself = a.look(), ["the watchdog's pod differs from its reviewed template at ['/containers/0/args/3']"]       # the test's
    assert a.not_the_watchdog(s) == itself and len(a.not_the_guard(s)) == 1
    role = f"{RBAC}/{NS}/roles/{T.PREFIX}-watchdog-act1"
    former = c.get(role)
    assert c.admin.call("DELETE", role)[0] == 200
    assert a.not_the_watchdog(s) == itself + [f"may the watchdog {verb} the binding: no, not yes" for verb in ("get", "delete")]
    c.post(role.rsplit("/", 1)[0], {k: former[k] for k in ("metadata", "rules")} | {
        "metadata": {k: former["metadata"][k] for k in ("name", "labels")}})
    for o in a.permission():
        a.make(o)
    beats = time.time() + (300 if reason == "deadline" else 3.5 * tick)
    while c.get(BINDING) and time.time() < beats:
        a.beat(a.get("Lease", a.n["heartbeat"], CTL))
        time.sleep(0.5)
    if reason == "deadline":
        assert deadline <= time.time() < deadline + 8                                 # and not before it
    else:
        assert c.get(BINDING)                                                         # it lives as long as it is watched
        if reason == "a-person":                               # the watchdog may renew the Lease in that moment
            c.until(8, lambda: a.until(1, lambda: a.trip(reason) or True, every=0.2))
        c.until(3 * tick + 8, lambda: c.get(BINDING) is None)
    assert c.holder() == ("triggered", reason)
    for _ in range(2):
        a.make(a.permission()[1])
        c.until(8, lambda: c.get(BINDING) is None)
    assert [p.poll() for p in c.dogs.values()] == [None]                              # it never ends by itself


def test_the_api_server_is_away_for_half_a_minute_for_two_and_for_five(cluster):
    c = cluster
    watch = c.there("grant")
    for minutes in (0.5, 2):                                   # shorter than three intervals: the period goes on
        c.server.kill("kube-apiserver")
        time.sleep(minutes * 60 / SCALE)
        c.server.start("kube-apiserver")
        back = time.time()
        c.until(2 * INTERVAL, lambda: c.beat().timestamp() > back)
        time.sleep(INTERVAL)
        assert c.get(BINDING) and c.holder()[0] == "armed" and watch.poll() is None
    c.server.kill("kube-apiserver")
    time.sleep(4 * 60 / SCALE)
    stop = c.start("stop")                                     # typed while nothing answers
    time.sleep(60 / SCALE)
    c.server.start("kube-apiserver")
    c.until(20, lambda: c.get(BINDING) is None)
    out = stop.communicate(timeout=300)[0]
    assert stop.returncode == 0 and "no answer: " in out and "PERMISSION REVOKED, and proven" in out, out
    out = watch.communicate(timeout=300)[0]
    assert watch.returncode == 3 and "not a clean look: " in out and "no clean look for 3 decision intervals" in out, out
    c.run("back")
