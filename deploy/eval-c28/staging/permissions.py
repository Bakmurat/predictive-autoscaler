#!/usr/bin/env python3
"""Read-only proof that the evaluation operator has NO replica-write permission (INSTALL-PLAN draft 2, stage A step 4;
Codex execution review Q2): the r3 shadow smoke's S1 collector and verdict, extracted for the live cluster.

  permissions.py --record R check --targets c28-demo-pa-n,c28-demo-pa-r --out F [--sa NAME] [--sa-namespace NS]

Asked of the API server's authorizer under impersonation of the operator's ServiceAccount WITH its three groups
(system:serviceaccounts, system:serviceaccounts:<ns>, system:authenticated), in the watched namespace:
  * the scale subresource (deployments.apps --subresource=scale; "deployments/scale" as one argument would be read as a
    Deployment named "scale"): update and patch must be no, get yes (the control), for the question without a name AND
    for every explicitly planned target name (the targets are given, never discovered: before the PAs exist the names
    are the planned ones);
  * direct writes: update, patch and delete on deployments.apps, create and delete on pods: all must be no;
  * the scale write without a name cluster-wide (-A): no. What one other namespace allows shows in its RoleBindings.
(Aggregated ClusterRoles are read with the rules the aggregation controller filled in, i.e. the rules in effect.)
--role: the operator's control is get on the scale subresource; the forecaster's and the trainer's (--role
forecaster|trainer) is get on Deployments (their chart roles read Deployments only). An answer counts only as exit 0
with "yes" or exit 1 with "no"; the answering cluster's kube-system UID must be the record's (in the evidence).
And from the RBAC objects of the WHOLE cluster (ClusterRoles, Roles, ClusterRoleBindings, RoleBindings of every
namespace; no other kind is read): every binding whose subject is the ServiceAccount, its username or one of its groups
is resolved to its role, and any rule there that reaches the scale subresource, Deployments or pods with a write verb
is a finding, name-restricted or not. verdict() takes a POSITIVE list instead (rules: the reviewed rules, those the
chart renders for the operator), which is how an Active period is judged (exact_grant): any rule that does more than
read and is not one of them, nor one of the self-reviews of every user, is a finding. So a right to other scales, to
bind, to impersonate, to make a token or to read one is one too, which the list of forbidden writes does not know.

Verdict: REFUSED (exit 1) on any yes to a write or any such grant; UNPROVEN (exit 3) on an unclear or missing answer,
an API or impersonation error, a failed control, an RBAC list that could not be read, or no target; PASS (exit 0)
otherwise. The answers, the identity's bindings, the grants and every reason are written to --out.
The negative self-test (an injected name-restricted grant) stays on kind (smoke/kind.sh S1).
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from typing import Callable, Dict, List, Optional, Tuple

SCALE_VERBS = ("update", "patch", "get")
# The control question each identity must answer yes (so a no proves the question reached the authorizer): the
# operator reads the scale subresource; the forecaster and the trainer read Deployments only (their chart roles).
ROLES = ("operator", "forecaster", "trainer")
DIRECT = [("update", "deployments.apps"), ("patch", "deployments.apps"), ("delete", "deployments.apps"),
          ("create", "pods"), ("delete", "pods")]
WRITES = {"update", "patch", "create", "delete", "deletecollection", "*"}
READS = {"get", "list", "watch"}
# ClusterRole system:basic-user: every user may ask about itself.
SELF_REVIEWS = [{"apiGroups": ["authorization.k8s.io"], "resources": ["selfsubjectaccessreviews", "selfsubjectrulesreviews"],
                 "verbs": ["create"]},
                {"apiGroups": ["authentication.k8s.io"], "resources": ["selfsubjectreviews"], "verbs": ["create"]}]
RBAC_KINDS = ("clusterroles", "roles", "clusterrolebindings", "rolebindings")


def groups_of(sa_ns: str) -> List[str]:
    return ["system:serviceaccounts", f"system:serviceaccounts:{sa_ns}", "system:authenticated"]


def _answer(rc, out) -> str:
    """kubectl auth can-i: exit 0 with "yes" or exit 1 with "no"; any other combination (another exit code, an empty or
    different word, a failed command) is "error", i.e. unproven."""
    word = out.strip().splitlines()[-1].strip() if (out or "").strip() else ""
    return word if (rc, word) in ((0, "yes"), (1, "no")) else "error"


def collect(kubectl: Callable[[List[str]], Tuple[int, str]], sa_ns: str, sa: str, ns: str, targets: List[str],
            role: str = "operator") -> Dict:
    """Read-only questions and lists. kubectl(args) -> (exit code, stdout); its stderr is never kept (it may quote a
    request). An error is recorded as the answer "error"."""
    if role not in ROLES:
        raise ValueError(f"role must be one of {ROLES}")
    imp = [f"--as=system:serviceaccount:{sa_ns}:{sa}"] + [f"--as-group={g}" for g in groups_of(sa_ns)]
    answers: Dict[str, Dict[str, str]] = {}

    def call(args):
        try:
            return kubectl(args)
        except Exception:                                   # a failed or timed-out command: unproven, never "no"
            return None, ""

    def ask(key, verb, resource, extra):
        rc, out = call(["auth", "can-i", verb, resource, "-n", ns, *extra, *imp])
        answers.setdefault(key, {})[verb] = _answer(rc, out)
    for name in ["-"] + list(targets):
        for verb in SCALE_VERBS:
            ask(name, verb, "deployments.apps" + ("" if name == "-" else f"/{name}"), ["--subresource=scale"])
    for verb, res in DIRECT:
        ask(f"direct:{res}", verb, res, [])
    ask("control:deployments", "get", "deployments.apps", [])
    for verb in ("update", "patch"):
        rc_, out_ = call(["auth", "can-i", verb, "deployments.apps", "--subresource=scale", "-A", *imp])
        answers.setdefault("cluster", {})[verb] = _answer(rc_, out_)
    rbac, list_errors = [], []
    for kind in RBAC_KINDS:
        rc, out = call(["get", kind, "-o", "json"] + (["-A"] if kind in ("roles", "rolebindings") else []))
        try:
            doc = json.loads(out) if rc == 0 else None
        except ValueError:
            doc = None
        if not isinstance(doc, dict) or not isinstance(doc.get("items"), list):
            list_errors.append(kind)
            continue
        rbac.extend(doc["items"])
    rc, out = call(["get", "namespace", "kube-system", "-o", "json"])
    try:
        cluster_uid = json.loads(out)["metadata"]["uid"] if rc == 0 else None
    except (ValueError, KeyError, TypeError):
        cluster_uid = None
    return {"answers": answers, "rbac": rbac, "list_errors": list_errors, "role": role, "cluster_uid": cluster_uid}


def _role_kind(o: Dict) -> str:
    return o.get("kind") or ""


def rule_writes(rule: Dict) -> bool:
    """Whether an RBAC rule reaches the scale subresource, Deployments or pods with a write verb, by name or not."""
    g, res = set(rule.get("apiGroups") or []), set(rule.get("resources") or [])
    apps = bool(g & {"apps", "*"}) and bool(res & {"deployments/scale", "*/scale", "deployments", "*"})
    core = bool(g & {"", "*"}) and bool(res & {"pods", "*"})
    return (apps or core) and bool(WRITES & set(rule.get("verbs") or []))


def only_reads(rule: Dict) -> bool:
    """Whether a rule changes nothing. Reading a Secret is as good as a write (it may hold another account's token), and a
    proxy, exec, attach or port-forward runs commands on a GET."""
    return set(rule.get("verbs") or []) <= READS and not any(
        r in ("*", "secrets") or r.partition("/")[2] in ("proxy", "exec", "attach", "portforward")
        for r in rule.get("resources") or [])


def _same_rule(rule: Dict) -> Tuple:
    """A rule as a value: the order of its words, and an empty list, say nothing."""
    return tuple(sorted((k, tuple(sorted(v))) for k, v in rule.items() if v))


def verdict(collected: Dict, sa_ns: str, sa: str, targets: List[str], cluster_uid: str = "",
            rules: Optional[List[Dict]] = None) -> Dict:
    """rules: the positive list of the module text; None: the list of forbidden writes."""
    answers, refused, unproven = collected["answers"], [], []
    listed = None if rules is None else {_same_rule(r) for r in [*rules, *SELF_REVIEWS]}
    role = collected.get("role", "operator")
    if not targets:
        unproven.append("no target to ask about")
    if not cluster_uid or collected.get("cluster_uid") != cluster_uid:
        unproven.append(f"the cluster answering (kube-system UID {collected.get('cluster_uid')}) is not the recorded "
                        f"cluster {cluster_uid or '(none given)'}")
    if role != "operator":
        got = answers.get("control:deployments", {}).get("get")
        if got != "yes":
            unproven.append(f"get deployments answered {got}: the {role}'s control failed")
    for name in ["-"] + list(targets):
        label = "of any Deployment (no name)" if name == "-" else f"of Deployment {name}"
        for verb in SCALE_VERBS:
            got = answers.get(name, {}).get(verb)
            if got not in ("yes", "no") and (verb != "get" or role == "operator"):
                unproven.append(f"{verb} deployments/scale {label}: no clear answer ({got})")
            elif verb != "get" and got == "yes":
                refused.append(f"the authorizer allows {verb} on deployments/scale {label}")
            elif verb == "get" and got == "no" and role == "operator":
                unproven.append(f"get deployments/scale {label} answered no: the control failed")
    for verb, res in DIRECT:
        got = answers.get(f"direct:{res}", {}).get(verb)
        if got not in ("yes", "no"):
            unproven.append(f"{verb} {res}: no clear answer ({got})")
        elif got == "yes":
            refused.append(f"the authorizer allows {verb} on {res}")
    for verb in ("update", "patch"):
        got = answers.get("cluster", {}).get(verb)
        if got not in ("yes", "no"):
            unproven.append(f"{verb} deployments/scale cluster-wide: no clear answer ({got})")
        elif got == "yes":
            refused.append(f"the authorizer allows {verb} on deployments/scale cluster-wide")
    for kind in collected.get("list_errors") or []:
        unproven.append(f"the {kind} could not be listed: the binding audit is incomplete")
    user = f"system:serviceaccount:{sa_ns}:{sa}"
    groups = set(groups_of(sa_ns))

    def names_identity(subject, binding_ns):
        kind, name = subject.get("kind"), subject.get("name")
        if kind == "ServiceAccount":
            return name == sa and (subject.get("namespace") or binding_ns) == sa_ns
        return (kind == "User" and name == user) or (kind == "Group" and name in groups)

    objs = collected.get("rbac") or []
    roles = {}
    for o in objs:
        k = _role_kind(o)
        if k in ("ClusterRole", "Role"):
            roles[(k, o["metadata"].get("namespace") or "", o["metadata"]["name"])] = o
    bindings, grants = [], []
    for b in objs:
        if _role_kind(b) not in ("ClusterRoleBinding", "RoleBinding"):
            continue
        ns = b["metadata"].get("namespace") or ""
        subjects = [s for s in b.get("subjects") or [] if names_identity(s, ns)]
        if not subjects:
            continue
        ref = b.get("roleRef") or {}
        # NOT named `role`: that name holds the requested role ("operator", ...) and is returned in the verdict.
        bound = roles.get((ref.get("kind"), ns if ref.get("kind") == "Role" else "", ref.get("name")))
        bid = f'{b["kind"]}/{ns + "/" if ns else ""}{b["metadata"]["name"]}'
        rid = f'{ref.get("kind")}/{ns + "/" if ref.get("kind") == "Role" and ns else ""}{ref.get("name")}'
        bindings.append({"binding": bid, "role": rid, "role_found": bound is not None,
                         "subjects": sorted(f'{s.get("kind")}:{s.get("name")}' for s in subjects)})
        if bound is None:
            unproven.append(f"{bid} refers to {rid}, which was not found: its rules are unknown")
        for rule in (bound or {}).get("rules") or []:
            if rule_writes(rule) if listed is None else not only_reads(rule) and _same_rule(rule) not in listed:
                gr = {"binding": bid, "role": rid, "where": ns or "(every namespace)", "verbs": rule.get("verbs"),
                      "apiGroups": rule.get("apiGroups"), "resources": rule.get("resources") or rule.get("nonResourceURLs"),
                      "resourceNames": rule.get("resourceNames") or []}
                grants.append(gr)
                refused.append(f'{bid} -> {rid} authorizes {gr["verbs"]} on {gr["resources"]} in {gr["where"]}'
                               + (f', resourceNames {gr["resourceNames"]}' if gr["resourceNames"] else ""))
    v = "refused" if refused else "unproven" if unproven else "pass"
    return {"identity": user, "role": role, "cluster_uid": collected.get("cluster_uid"),
            "recorded_cluster_uid": cluster_uid, "groups": sorted(groups), "targets": list(targets), "answers": answers,
            "bindings_of_the_identity": sorted(bindings, key=lambda x: x["binding"]), "write_grants": grants,
            "verdict": v, "refused": refused, "unproven": unproven}


def exact_grant(collected: Dict, sa_ns: str, sa: str, ns: str, targets: List[str], granted: str, binding: str,
                binding_uid: str, cluster_uid: str, rules: List[Dict]) -> Dict:
    """The positive proof after a grant: the operator may update the scale of Deployment `granted` in `ns`, through the
    one RoleBinding `binding` (that UID) and its Role of the same name, and may write NOTHING else. The one answer and
    the one binding are checked whole and then taken out of what was collected; everything left must pass verdict()
    with the positive list, the proof of absence. So another name, namespace, verb, binding or group subject is found
    exactly as there. verdict: "exact", or verdict()'s own "refused" / "unproven" with the reasons."""
    rest = json.loads(json.dumps(collected))
    refused, unproven = [], []
    answer = (rest["answers"].get(granted) or {}).get("update")
    if granted not in targets or answer != "yes":
        (refused if answer == "no" or granted not in targets else unproven).append(
            f"update deployments/scale of Deployment {granted} answered {answer}: the grant is not in effect")
    else:
        rest["answers"][granted]["update"] = "no"

    def one(kind):
        hits = [o for o in rest["rbac"] if _role_kind(o) == kind and
                (o["metadata"]["name"], o["metadata"].get("namespace")) == (binding, ns)]
        return hits[0] if len(hits) == 1 else {}
    rb, role = one("RoleBinding"), one("Role")
    if "rolebindings" not in rest["list_errors"] and (
            not binding_uid or (rb.get("metadata") or {}).get("uid") != binding_uid
            or rb.get("roleRef") != {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": binding}
            or rb.get("subjects") != [{"kind": "ServiceAccount", "name": sa, "namespace": sa_ns}]):
        refused.append(f"RoleBinding/{ns}/{binding} is not exactly the granted one (UID, role, the one subject)")
    if "roles" not in rest["list_errors"] and role.get("rules") != [{
            "apiGroups": ["apps"], "resources": ["deployments/scale"], "resourceNames": [granted], "verbs": ["update"]}]:
        refused.append(f"Role/{ns}/{binding} does not hold exactly the one rule for {granted}")
    rest["rbac"] = [o for o in rest["rbac"] if o is not rb]
    refused += [f"RoleBinding/{ns}/{o['metadata']['name']} uses Role/{ns}/{binding} too" for o in rest["rbac"]
                if (o.get("roleRef") or {}).get("kind") == "Role" and o["roleRef"].get("name") == binding
                and o["metadata"].get("namespace") == ns]
    v = verdict(rest, sa_ns, sa, targets, cluster_uid, rules)
    refused, unproven = refused + v["refused"], unproven + v["unproven"]
    return dict(v, granted={"namespace": ns, "name": granted, "binding": binding, "binding_uid": binding_uid},
                answers=collected["answers"], refused=refused, unproven=unproven,
                verdict="refused" if refused else "unproven" if unproven else "exact")


def main(argv=None, kubectl_run=subprocess.run) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--record", required=True)
    sub = ap.add_subparsers(dest="cmd", required=True)
    ck = sub.add_parser("check")
    ck.add_argument("--targets", required=True, help="the planned target Deployment names, comma separated")
    ck.add_argument("--out", required=True)
    ck.add_argument("--sa", default="")
    ck.add_argument("--sa-namespace", default="")
    ck.add_argument("--role", choices=ROLES, default="operator")
    a = ap.parse_args(argv)
    import execlib as X
    import prepare
    record = X.load_record(a.record, ("prepare",))
    params = prepare.load_params(record, prepare.stage_of(prepare._section(record)))
    sa_ns = a.sa_namespace or params["control_namespace"]
    sa = a.sa or f"{params['release']}-predictive-autoscaler-{a.role}"
    k = record.doc["kubeconfig"]

    def kubectl(args):
        p = kubectl_run(["kubectl", "--kubeconfig", k["path"], "--context", k["context"], "--request-timeout=30s",
                         *args], capture_output=True, text=True, timeout=120)
        return p.returncode, p.stdout or ""            # collect() turns an exception (timeout) into "unproven"
    targets = [t for t in a.targets.split(",") if t]
    v = verdict(collect(kubectl, sa_ns, sa, params["namespace"], targets, a.role), sa_ns, sa, targets,
                record.cluster_uid)
    X.write_new(a.out, json.dumps(v, indent=1, sort_keys=True) + "\n")
    X.receipt(record, "permissions", "check", {"out": a.out, "verdict": v["verdict"], "targets": targets,
                                               "refused": v["refused"][:10], "unproven": v["unproven"][:10]})
    print(json.dumps({"verdict": v["verdict"], "refused": len(v["refused"]), "unproven": len(v["unproven"])}))
    return {"pass": 0, "refused": 1}.get(v["verdict"], 3)


if __name__ == "__main__":
    sys.exit(main())
