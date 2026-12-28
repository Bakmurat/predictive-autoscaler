#!/usr/bin/env python3
"""The objects of the Active period (TRANSITION-DESIGN draft 7; the watchdog: draft 6, section 3a). Pure: nothing here talks
to a cluster. active.py creates these and compares the live ones with the same functions.

The permission: a Role and a RoleBinding of the name PERMISSION in the target namespace, `update` on the scale of ONE
Deployment for the operator's ServiceAccount. No Helm release and no backup ever contains them.

The watchdog: one set per activation, every name carrying the activation id, so the watchdog of one activation can never
act on, or be cleared by, another activation's Leases:

  control namespace   ServiceAccount, ConfigMap (the script), Deployment (one replica, Recreate), the heartbeat Lease
                      and the trigger Lease (created "unarmed:<activation>"), a Role + RoleBinding: get on both Leases,
                      update on the trigger Lease only, each by resourceNames
  target namespace    a Role + RoleBinding: get and delete on ONE RoleBinding, the one given, by resourceNames

No ClusterRole, no ClusterRoleBinding, no other rule. The watchdog cannot create or change a binding or a role, write a
Scale or change an autoscaler.
"""
import hashlib
import math
import re

PERMISSION = "pa-demo-active"
PREFIX = "c28-transition"
ROLE_LABEL, WATCHDOG = "c28.devkuban.com/role", "transition-watchdog"      # the traffic observer knows its pod by this
ACTIVATION_LABEL = "c28.devkuban.com/activation"
SCRIPT_KEY, TOKEN_DIR = "transition_watchdog.py", "/var/run/secrets/kubernetes.io/serviceaccount"
WATCHDOG_UID = 10001                    # the forecaster image's non-root user
NO_SIDECAR = {"sidecar.istio.io/inject": "false"}      # like every pod of the evaluation; a second container is refused
ACTIVATION = re.compile(r"[a-z0-9]([-a-z0-9]{0,30}[a-z0-9])?\Z")
DNS_NAME = re.compile(r"[a-z0-9]([-a-z0-9.]{0,200}[a-z0-9])?\Z")
DIGEST_IMAGE = re.compile(r"[a-z0-9][a-z0-9._/:-]*@sha256:[0-9a-f]{64}\Z")
# What the watchdog's container starts: the program with this sha256, or nothing. The program lies in a ConfigMap, and no
# field of a pod says what that held when the pod started: one that was exchanged and put back would look reviewed beside a
# pod that runs another program. The command is a part of the pod, and nobody can change it there. (No "$": Kubernetes
# would expand it.)
LOADER = """\
import hashlib, sys
want, path = sys.argv[1:3]
with open(path, "rb") as fh:
    program = fh.read()
if hashlib.sha256(program).hexdigest() != want:
    sys.exit("this is not the reviewed program")
del sys.argv[1:3]
exec(compile(program, path, "exec"), {"__name__": "__main__"})
"""


def _require(ok, message):
    if not ok:
        raise ValueError(message)


def names(activation):
    _require(isinstance(activation, str) and ACTIVATION.match(activation), "the activation id must be a short DNS label")
    return {what: f"{PREFIX}-{what}-{activation}" for what in ("watchdog", "heartbeat", "trigger")}


def labels(run, activation, role=WATCHDOG):
    return {"c28.devkuban.com/run": run, ROLE_LABEL: role, ACTIVATION_LABEL: activation}


def permission(run, target_ns, deployment, control_ns, service_account, activation):
    """The Role and the RoleBinding of the permission. An empty name would mean every Deployment: refused."""
    _require(all(isinstance(x, str) and DNS_NAME.match(x) for x in (target_ns, deployment, control_ns, service_account)),
             "the permission needs its namespaces, the Deployment and the ServiceAccount by name")
    rbac_api = "rbac.authorization.k8s.io"
    meta = {"name": PERMISSION, "namespace": target_ns, "labels": {
        **labels(run, activation, "active-permission"),
        "velero.io/exclude-from-backup": "true"}}       # a restored backup of these days must not bring it back
    return [{"apiVersion": f"{rbac_api}/v1", "kind": "Role", "metadata": meta,
             "rules": [{"apiGroups": ["apps"], "resources": ["deployments/scale"], "resourceNames": [deployment],
                        "verbs": ["update"]}]},
            {"apiVersion": f"{rbac_api}/v1", "kind": "RoleBinding", "metadata": meta,
             "roleRef": {"apiGroup": rbac_api, "kind": "Role", "name": PERMISSION},
             "subjects": [{"kind": "ServiceAccount", "name": service_account, "namespace": control_ns}]}]


def _meta(name, namespace, run, activation, **annotations):
    meta = {"name": name, "namespace": namespace, "labels": labels(run, activation)}
    if annotations:
        meta["annotations"] = {f"c28.devkuban.com/{k.replace('_', '-')}": v for k, v in annotations.items()}
    return meta


def leases(run, control_ns, activation):
    """The heartbeat (renewed by `active.py watch`) and the trigger Lease in its first state."""
    n = names(activation)
    api = {"apiVersion": "coordination.k8s.io/v1", "kind": "Lease"}
    return [dict(api, metadata=_meta(n["heartbeat"], control_ns, run, activation), spec={"holderIdentity": "watch"}),
            dict(api, metadata=_meta(n["trigger"], control_ns, run, activation),
                 spec={"holderIdentity": f"unarmed:{activation}"})]


def rbac(run, binding_name, control_ns, target_ns, activation):
    """The ServiceAccount and its two Roles and RoleBindings: the watchdog's whole authority. binding_name: the one
    RoleBinding of the target namespace that it may delete."""
    n = names(activation)
    _require(isinstance(binding_name, str) and DNS_NAME.match(binding_name), "the RoleBinding must be given by name")
    _require(control_ns != target_ns, "the control namespace and the target namespace must differ")
    subject = [{"kind": "ServiceAccount", "name": n["watchdog"], "namespace": control_ns}]

    def role(namespace, rules):
        return {"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role",
                "metadata": _meta(n["watchdog"], namespace, run, activation), "rules": rules}

    def binding(namespace):
        return {"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding",
                "metadata": _meta(n["watchdog"], namespace, run, activation),
                "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": n["watchdog"]},
                "subjects": subject}

    lease = {"apiGroups": ["coordination.k8s.io"], "resources": ["leases"]}
    return [
        {"apiVersion": "v1", "kind": "ServiceAccount", "metadata": _meta(n["watchdog"], control_ns, run, activation),
         "automountServiceAccountToken": False},        # only the watchdog's own pod mounts the token
        role(target_ns, [{"apiGroups": ["rbac.authorization.k8s.io"], "resources": ["rolebindings"],
                          "resourceNames": [binding_name], "verbs": ["get", "delete"]}]),
        binding(target_ns),
        role(control_ns, [dict(lease, resourceNames=[n["heartbeat"]], verbs=["get"]),
                          dict(lease, resourceNames=[n["trigger"]], verbs=["get", "update"])]),
        binding(control_ns),
    ]


def script_sha256(script):
    return hashlib.sha256(script.encode()).hexdigest()


def configmap(run, control_ns, activation, script):
    n = names(activation)
    _require(isinstance(script, str) and script.strip(), "the watchdog script is empty")
    return {"apiVersion": "v1", "kind": "ConfigMap", "immutable": True,
            "metadata": _meta(n["watchdog"], control_ns, run, activation, script_sha256=script_sha256(script)),
            "data": {SCRIPT_KEY: script}}


def deployment(run, binding_name, control_ns, target_ns, activation, *, image, script, deadline_epoch, trigger_lease_uid,
               excluded_nodes, interval_seconds=60, stale_intervals=3, pass_seconds=5):
    """One replica, Recreate, no expiry: after a trigger the watchdog must keep running until `active.py back`
    removes it. The absolute deadline and the trigger Lease's UID are arguments in the pod template, so they survive a
    restart of the pod (a restart is itself a trigger: the watchdog's own rule). The template names the token's volume as
    well, which a cluster would add under a name of its own. What is left of a cluster's own additions is in calibrate.py's
    short tables (the server's defaults, two tolerations, the node and its priority)."""
    n = names(activation)
    _require(isinstance(image, str) and DIGEST_IMAGE.match(image), "the image must be pinned by digest (@sha256:...)")
    _require(isinstance(deadline_epoch, (int, float)) and not isinstance(deadline_epoch, bool)
             and math.isfinite(deadline_epoch) and deadline_epoch > 0, "the deadline must be a finite time")
    _require(isinstance(trigger_lease_uid, str) and trigger_lease_uid.strip() == trigger_lease_uid and trigger_lease_uid,
             "the trigger Lease's UID is required (create the Lease first)")
    for value, what in ((interval_seconds, "interval_seconds"), (pass_seconds, "pass_seconds")):
        _require(isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value > 0,
                 f"{what} must be finite and positive")
    _require(isinstance(stale_intervals, int) and not isinstance(stale_intervals, bool) and stale_intervals > 0,
             "stale_intervals must be a positive whole number")
    _require(isinstance(excluded_nodes, (list, tuple)) and excluded_nodes
             and all(isinstance(x, str) and DNS_NAME.match(x) for x in excluded_nodes)
             and len(set(excluded_nodes)) == len(excluded_nodes),
             "name the reserved nodes the watchdog must not run on (distinct node NAMES)")
    selector = labels(run, activation)
    args = ["--activation", activation, "--deadline-epoch", repr(float(deadline_epoch)),
            "--binding-namespace", target_ns, "--binding", binding_name,
            "--lease-namespace", control_ns, "--trigger-lease", n["trigger"],
            "--trigger-lease-uid", trigger_lease_uid, "--heartbeat-lease", n["heartbeat"],
            "--interval-seconds", repr(float(interval_seconds)), "--stale-intervals", str(stale_intervals),
            "--pass-seconds", repr(float(pass_seconds))]
    pod = {
        "serviceAccountName": n["watchdog"], "automountServiceAccountToken": False, "enableServiceLinks": False,
        "restartPolicy": "Always", "terminationGracePeriodSeconds": 5,
        "securityContext": {"runAsNonRoot": True, "runAsUser": WATCHDOG_UID, "runAsGroup": WATCHDOG_UID,
                            "seccompProfile": {"type": "RuntimeDefault"}},
        # By node NAME (the field metadata.name), not by the kubernetes.io/hostname label: the label can differ from
        # the name, and a reserved node would then pass. A field requirement takes exactly one value, so there is one
        # NotIn requirement per node, all in ONE term (requirements of a term are ANDed).
        "affinity": {"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [
            {"matchFields": [{"key": "metadata.name", "operator": "NotIn", "values": [node]}
                             for node in sorted(excluded_nodes)]}]}}},
        "containers": [{
            "name": "watchdog", "image": image, "imagePullPolicy": "IfNotPresent",
            # -I: no variable of the environment and no folder of a user decides what Python loads; -u: its lines show at once
            "command": ["python", "-I", "-u", "-c", LOADER, script_sha256(script), f"/watchdog/{SCRIPT_KEY}"], "args": args,
            "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                                "capabilities": {"drop": ["ALL"]}},
            "resources": {"requests": {"cpu": "10m", "memory": "32Mi"}, "limits": {"memory": "96Mi"}},
            "volumeMounts": [{"name": "script", "mountPath": "/watchdog", "readOnly": True},
                             {"name": "token", "mountPath": TOKEN_DIR, "readOnly": True}],
        }],
        "volumes": [{"name": "script", "configMap": {"name": n["watchdog"], "defaultMode": 0o444}},
                    # what Kubernetes would mount for a pod by itself, and for the same time, 3607 seconds; but for the file
                    # `namespace`, which the program does not read
                    {"name": "token", "projected": {"defaultMode": 0o644, "sources": [
                        {"serviceAccountToken": {"path": "token", "expirationSeconds": 3607}},
                        {"configMap": {"name": "kube-root-ca.crt", "items": [{"key": "ca.crt", "path": "ca.crt"}]}}]}}],
    }
    return {"apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": _meta(n["watchdog"], control_ns, run, activation, script_sha256=script_sha256(script)),
            "spec": {"replicas": 1, "strategy": {"type": "Recreate"}, "revisionHistoryLimit": 0,
                     "selector": {"matchLabels": selector},
                     "template": {"metadata": {"labels": dict(selector, **NO_SIDECAR), "annotations": {
                         "c28.devkuban.com/script-sha256": script_sha256(script)}}, "spec": pod}}}
