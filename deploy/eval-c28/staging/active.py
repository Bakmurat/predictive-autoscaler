#!/usr/bin/env python3
"""The Active period of ONE demo Deployment: for some days the operator may write its replica count, then no more
(TRANSITION-DESIGN draft 7). This text is the operator's page.

  active.py --record R status             what is there, and the next command
  active.py --record R arm                the in-cluster watchdog, created and armed
  active.py --record R watch              the heartbeat and the hourly proof: a systemd unit, until the end
  active.py --record R grant              the permission
  active.py --record R activate           the autoscaler's mode, Recommend -> Active
  active.py --record R stop [--reason T]  AT ANY TIME, in any state: the permission gone, and proven gone; Recommend and
                                          the reviewed count again
  active.py --record R back               the same, and then the watchdog removed: the ordinary end

What permits a write. The operator's environment names the one Deployment by UID (SCALE_WRITE_ALLOWLIST, installed by an
ordinary upgrade); that permits nothing by itself. The permission is a Role and a RoleBinding, demo/pa-demo-active. This
program alone makes them; no Helm revision holds them, so no upgrade or rollback brings them back.

There: arm, watch, grant, activate. So the guard is there before the permission, and it goes last. Only whether its deletion
goes through cannot be asked before there is something to delete: `grant` asks as soon as it has made the permission, while
the mode is Recommend. `activate` wants a quiet hour: it refuses while the schedule asks for more than 40 % of its peak
within the next 60 minutes, and names the next such hour. What either of them cannot prove, or does not see confirmed, it
takes back with `stop`: then that period is over, and `back` and `arm` begin another.

The watchdog deletes the binding when `watch` is silent for three decision intervals, at the deadline, when it reads
"triggered" in its Lease, and when its own pod restarts: do not drain its node. From then on it deletes one that appears
again, until `back` removes it. `grant` and `activate` look at all of the watchdog again right before every write, because
their proof takes a while: its objects, its pod, what the API server lets it do, its Lease. `activate` changes only the very
version of the autoscaler that it has judged. Of an object everything is compared but its status, and what somebody added is
a difference; of its metadata the reviewed labels, and whether anything keeps it or takes it away (finalizers, owners, a
deletion that has begun). The two Leases are in use: of their content the holder and the times count. The record names the
sha256 of the reviewed program, and so does the pod's command: `arm` creates no other one, and the pod runs that one or
none, whatever was in the ConfigMap when it started.

`watch` looks at all of this twice in every interval, for as long as the permission is there, and asks whether the watchdog
could take it away. For that the API server is asked for the deletion itself, in the watchdog's name and as a dry run: what
the cluster's rights allow, a policy or a webhook may still refuse. What has no clear answer for three intervals counts as a
no. Every hour it proves that the operator may write this one count and nothing else; when that cannot be proven for two
hours the period ends as well. Another RoleBinding that names the permission's Role is wrong too: its subjects would have the
right, and the watchdog deletes only the one. When something is wrong, or when the watchdog has ended the period, `watch`
does what `stop` does, and goes on until the target is at rest. It runs without a person, so it can outlive its period, by an
outage for instance: before each of its writes it asks whether another period is open by now, and then it writes nothing. All
this finds what was changed. It holds back no administrator who means harm: that person could give the right too.

The address can lead to another cluster one day, perhaps while a command waits: somebody has changed the kubeconfig. What a
command changes or deletes is bound to the UID that it has read, and before it writes, it asks whether the recorded cluster
answers, by the UID of kube-system (unless the record itself names that UID). Only a new object has nothing to be bound to:
in that very moment one could be made elsewhere, and one alone permits nothing. "PERMISSION REVOKED" and "BACK" rest on looks
between two answers of the recorded cluster.

A period is meant to cover seven whole UTC days. The watchdog's deadline is two hours after a UTC midnight, less than nine
days after `arm` made its Lease, the first of its objects. The API server has written that time into the Lease and lets nobody
change it, and `arm` goes on only when it is the time at which this host has asked for the Lease. A Deployment that says
another deadline is not the reviewed one. On a later day, when seven whole days no longer fit, grant and activate refuse, up
to the moment of their write: `back`, then `arm`. A watchdog that lets its deadline pass is no guard: `watch` ends the period
then, three intervals later.

One `arm` makes all of the watchdog's objects. While anything of a watchdog is there, `arm` refuses: what another one has
left is never taken up, because nobody can say any more when its first object was made, by this host's clock. So after an
`arm` that was interrupted: `back`, then `arm`. (Unless it had made them all, and the watchdog is armed: `status` says so.)

Any other command that was interrupted, or whose answer was lost: type it again. The cluster is the state; there is nothing
to unlock and nothing to recover, and `status` names the next command. arm, grant, activate and back hold one lock of this
host, named after the cluster, that their kubectl processes inherit: after a crash it is free when the last of them is gone.
release.py and the other helpers of the evaluation hold the same one while they work, and Helm inherits it. So on one host
Helm and an `arm` never run beside each other, whatever the two records say, and also when the helper that started that Helm
was killed: the second is refused, and has done nothing. Beside it those helpers keep a lock file, and one that crashed leaves
it there: arm, grant and activate refuse that, `back` does not. stop and watch ask for neither, and a helper that stops a
load asks only for the file.

  0  done and proven    1  refused, nothing was changed    2  half-way or not proven: read the last line (a mistyped
  command ends with 2 as well, and did nothing)    3  `watch`: the period is over, and the target at rest
  `status` ends with 0 whatever it finds: read what it says.

Without this host, from anywhere:
  kubectl --context prodcluster -n demo delete rolebinding pa-demo-active
  kubectl --context prodcluster -n demo scale deployment c28-demo-pa-n --replicas 12
The first takes the permission away; "NotFound" says that it is gone in the cluster that was asked, and in no other. The
second is for the traffic: the watchdog leaves the count where it was. `stop` does both and says more: "PERMISSION
REVOKED" comes only when the permission was absent in every look for as long as the API server keeps a request, and the
proof then finds nothing that lets the operator write. How long that is follows from the record (apiserver) and from
what the API servers run with; the longest that was verified counts. `arm` refuses when nothing verifies it. When
nothing does later on, `stop` looks for ten minutes, claims nothing and ends with 2, and `back` leaves the watchdog
there: put right what it names, in the cluster or in the file, and type the command again. Typed before `arm`, `stop` finds
nothing to take away, puts a target at rest that is not, and shows whether the proof passes. One thing it cannot see:
somebody else who gives the permission again between two of its looks, when the watchdog takes it away before the second
one. A finalizer that somebody puts on the binding keeps it there after its deletion, and its subjects keep the right:
`stop` names it, and deletes the Role as well, without which the binding permits nothing. Take the finalizer away, and type
`stop` again.

`watch` is a systemd user unit, ~/.config/systemd/user/pa-active-watch.service:
  [Unit]     StartLimitIntervalSec=0
  [Service]  ExecStart=python3 -B .../active.py --record R watch
             Environment=PATH=...
             Restart=on-failure
             RestartForceExitStatus=SIGTERM SIGINT SIGHUP SIGPIPE
             RestartPreventExitStatus=3
             RestartSec=5
  [Install]  WantedBy=default.target
The second line of Restart is for a `kill` of the wrong process: systemd calls that a clean end. Once: loginctl
enable-linger (it comes back after a restart of the host), systemctl --user daemon-reload and enable pa-active-watch. After
each `arm`: systemctl --user restart pa-active-watch. When the period is over it stays "failed", with status 3, whoever
ended it. After `back`: systemctl --user disable pa-active-watch. Until then leave this directory and the files that the
record names as they are, the kubeconfig and its credential among them: with another transition_watchdog.py a restarted
`watch` finds that the one in the cluster is not the reviewed one, and without the rules nothing is proven any more; either
ends the period.

Around it. The traffic observer must judge with args-active.json before `activate`. It has to know the watchdog's pod by
its label c28.devkuban.com/role=transition-watchdog (its edition of 2026-12-25T21:27Z does): an older one stops the
traffic at `arm` and at `back`. Restart the operator by deleting its pod, announced to that observer without counting the
watchdog's pod, never with `rollout restart` (release.py would refuse the next upgrade). release.py refuses an upgrade
from `arm` until `back` is done.

The record is one JSON file, reviewed by its sha256, and every path in it is absolute:
  run_id, activation, evidence_dir
  evaluation_record {path, sha256}: the record of this run that release.py and the other helpers read. It says where their
    lock file is, and nothing else does: whoever reviews this compares the path with the one that those helpers are called with
  cluster_uid (of kube-system), kubeconfig {path, context}, control_namespace, target_namespace
  operator {deployment, service_account}, count, bounds {min, max}, decision_interval_seconds, reserved_nodes
  target, copy {name, uid, autoscaler_uid, settings_sha256 (of the autoscaler's spec without its mode, as JSON with sorted
    keys and no spaces)}
  watchdog_image (by digest), apiserver {control_plane_nodes [{name, uid}], defaults}   (transition_drain.py)
  operator_rules {path, sha256}: a JSON list of RBAC rules, those the chart renders for the operator, and a reviewed one
    that reaches every ServiceAccount of the cluster (on prod: sealed-secrets' service-proxier)
  schedule {path, sha256}: the traffic generator's config.json
  programs {file: sha256}: the reviewed files of this directory, transition_watchdog.py among them. arm, grant and activate
    refuse when one of them is another one now
`arm` puts a copy beside it, R.armed. Until `back` is done every other command reads that copy: R may already become the
next record. When the copy cannot be used only `stop` goes on, with R. Every command prints the file it read, its sha256
and the cluster. The evidence (active.jsonl, the proofs) is for people: no command decides from it.
"""
import argparse
import contextlib
import datetime
import functools
import glob
import hashlib
import json
import os
import re
import subprocess
import sys
import time
import traceback

import calibrate as K                   # its strict comparisons
import common_records as C
import execlib as X
import permissions as P
import transition_drain as D
import transition_objects as T
import transition_watchdog as W

LOOK_S, CALL_S = 5.0, 20                # between two looks at the same thing; the longest time one kubectl may take
WRITE_S = int(W.PATIENCE_SECONDS[1])    # ... but one that writes: the cluster's webhooks are asked first (see the watchdog)
STOP_S, UNVERIFIED_S = 900, 600         # how long `stop` goes on; and looks when no API server's limit is verified
ARM_S, COUNT_S, PROOF_S = 600, 900, 300     # how long the watchdog may take to arm, the pods to serve, one proof to finish
STALE, SETTLE = 3, 5                    # decision intervals: without a clean look (as the watchdog); to confirm a mode
PROOF_EVERY_S, AGAIN_S = 3600, 300      # `watch` repeats the proof; and asks again when the answer was not clear
SIGN_S = 30                             # a living watchdog renews its Lease every 5 s
DAYS, SPARE_S, LONGEST_S = 7, 7200, 9 * 86400 - 120      # the deadline: whole UTC days, two hours more, at most so far away
QUIET_MINUTES, QUIET_SHARE = 60, 0.4    # the first Active hour asks for at most this share of the scheduled peak
ALLOWLIST, CONTROL_PLANE = "SCALE_WRITE_ALLOWLIST", "node-role.kubernetes.io/control-plane"
BY_HAND = f"kubectl --context prodcluster -n demo delete rolebinding {T.PERMISSION}"
NEXT = "`status` names the next command"
# how the API server says that the cluster's admission refuses a request, and which part of it did
DENIED = re.compile(r"""(admission webhook "[^"]+"|ValidatingAdmissionPolicy '[^']+') .*denied (the )?request""", re.S)

# The fields of the record. What they say is compared where it is used.
RECORD = ("run_id", "activation", "evidence_dir", "cluster_uid", "kubeconfig.path", "kubeconfig.context", "control_namespace",
          "target_namespace", "operator.deployment", "operator.service_account", "count", "bounds.min", "bounds.max",
          "decision_interval_seconds", "reserved_nodes", "target.name", "copy.name", "watchdog_image",
          "apiserver.control_plane_nodes", "programs",
          *(f"{t}.{k}" for t in ("target", "copy") for k in ("uid", "autoscaler_uid", "settings_sha256")),
          *(f"{f}.{k}" for f in ("evaluation_record", "operator_rules", "schedule") for k in ("path", "sha256")))


def load(path, command):
    """(the record, the sha256 of its file). `arm` reads R and puts a copy beside it, R.armed: while that is there a period
    is open, and every other command reads it, because R may already be the next record. When the copy cannot be used, only
    `stop` goes on with R: it says so, and takes away the same permission. "file" and "data": what was read."""
    why, copy = [], path + ".armed"
    open_ = command != "arm" and os.path.exists(copy)
    for p in [copy] * open_ + [path] * (not open_ or command == "stop"):
        try:
            with open(p, "rb") as fh:
                data = fh.read()
            r = json.loads(data)

            def says(field):
                value = functools.reduce(lambda o, key: o.get(key) if isinstance(o, dict) else None, field.split("."), r)
                return value and (str(value).startswith("/") or not field.endswith(("path", "_dir")))
            bad = [f for f in RECORD if not says(f)]
            if not bad:
                if why:
                    tell(f"not used: {'; '.join(why)}")
                return dict(r, file=p, data=data), hashlib.sha256(data).hexdigest()
            why.append(f"{p} does not say {', '.join(bad)} (a path must be absolute)")
        except (OSError, ValueError) as e:
            why.append(f"{p}: {type(e).__name__}: {e}")
    raise C.StagingError("the record cannot be used: " + "; ".join(why))


def tell(text):
    """One line for the person, at once through a pipe too. A reader that is gone stops nothing."""
    with contextlib.suppress(OSError):
        print(text, flush=True)


class Api(C.KubectlApi):
    """kubectl with a real time limit on every call. A 404 is an absent object only when it names the object: the 404 page
    of a proxy on the way is an answer that cannot be read."""

    def __init__(self, kubeconfig, run=subprocess.run):
        super().__init__(kubeconfig, run=self._limited, timeout="10s")
        self.fds, self._subprocess = (), run

    def _limited(self, args, **kw):
        n, limit = len(self.base), CALL_S
        if args[n] not in ("get", "auth"):
            args, limit = [*args[:n - 1], f"--request-timeout={WRITE_S}s", *args[n:]], WRITE_S + 10
        try:
            p = self._subprocess(args, timeout=limit, pass_fds=self.fds, **kw)
        except subprocess.TimeoutExpired:
            return subprocess.CompletedProcess(args, 1, "", "")
        if p.returncode and args[n] == "create" and "(AlreadyExists)" in p.stderr:
            p.stderr = "Conflict"                             # a refusal, and no answer that was lost
        named = any(f'"{a.rsplit("/", 1)[-1].partition("?")[0]}" not found' in p.stderr for a in args[n:])
        if p.returncode and not named and re.search("not ?found", p.stderr, re.I) and not DENIED.search(p.stderr):
            p.stderr = ""
        return p

    def _call(self, verb, path, body=None):
        try:
            return super()._call(verb, path, body)
        except ValueError:                                    # not JSON, whatever the exit status said
            raise C.ApiError(f"{verb} {path}: the answer cannot be read") from None

    def kubectl(self, args):
        p = self.run([*self.base, *args], capture_output=True, text=True)
        return p.returncode, p.stdout or ""

    def refusal(self, path, uid, who):
        """Why the API server would not delete this object for `who` (kubectl's options) now; "" when it would. It is a dry
        run: rights, policies and webhooks are asked, and nothing is deleted. No clear answer is an ApiError."""
        body = {"kind": "DeleteOptions", "apiVersion": "v1", "dryRun": ["All"], "preconditions": {"uid": uid}}
        # In the body, because beside one the API server does not read the address; and in the address, for a proxy on the way
        # that drops the body of a DELETE.
        p = self.run([*self.base, "delete", "--raw", path + "?dryRun=All", "-f", "-", *who], input=json.dumps(body),
                     capture_output=True, text=True)
        if p.returncode == 0:
            return ""
        by = DENIED.search(p.stderr)
        status = 500 if "failed calling webhook" in p.stderr else C._classify(p.stderr)     # its own words may say anything
        if by or status in (400, 403, 422):                   # the rest of it is not shown: it may quote anything
            return by.group(1) if by else C._STATUS[status]
        raise C.ApiError(f"a dry run of the deletion of {path}: {C._STATUS.get(status, 'no clear answer')}")


# --- judgements ------------------------------------------------------------------------------------------------------

def whole_days_end(now):
    """The earliest deadline that covers seven whole UTC days, from the first midnight after now, and two hours."""
    return (int(now) // 86400 + 1 + DAYS) * 86400 + SPARE_S


def ref(o):
    return o["kind"], o["metadata"]["name"], o["metadata"]["namespace"]


def uid_of(o):
    return ((o or {}).get("metadata") or {}).get("uid")


def holder(lease):
    """What the trigger Lease says: (absent | unarmed | armed | triggered | unknown, the word after it)."""
    if lease is None:
        return "absent", ""
    return W.parse_holder((lease.get("spec") or {}).get("holderIdentity")) or ("unknown", "")


def differences(want, live):
    """Where a live object is not the reviewed one. What it has MORE differs too, a rule or a field, unless it is a default
    that the API server fills in. Of the metadata the name and the reviewed labels and annotations are compared, and what keeps
    the object after its deletion or takes it away; more labels say nothing. The spec of a Lease is in use."""
    if live is None:
        return ["everything: it is not there"]
    want = {k: v for k, v in want.items() if want["kind"] != "Lease" or k != "spec"}
    held = [f"/metadata/{k} (not in the reviewed rendering)" for k in ("finalizers", "ownerReferences", "deletionTimestamp")
            if live["metadata"].get(k)]
    return held + list(dict.fromkeys(X.subset_diff(want, live) + K.object_problems(want["kind"], want, live)))


def settings_sha256(spec):
    return C.digest({k: v for k, v in spec.items() if k != "mode"})


def serving(dep, want):
    if dep is None:
        return False
    st = dep.get("status") or {}
    return st.get("observedGeneration", 0) >= dep["metadata"]["generation"] and dep["spec"].get("replicas") == want and \
        all(st.get(k) == want for k in ("replicas", "updatedReplicas", "readyReplicas", "availableReplicas"))


def condition(pa, kind):
    """(status, reason) of a condition that speaks about the current spec, else (None, None)."""
    c = next((c for c in (pa.get("status") or {}).get("conditions") or [] if c.get("type") == kind), {})
    current = c.get("observedGeneration") == pa["metadata"]["generation"]
    return (c.get("status"), c.get("reason")) if current else (None, None)


def confirms(pa, mode):
    """Whether the operator has finished a reconciliation of exactly this spec in this mode; Active: and scales."""
    st = pa.get("status") or {}
    return st.get("observedGeneration") == pa["metadata"]["generation"] and \
        st.get("mode") == mode == pa["spec"].get("mode") and \
        (mode != "Active" or condition(pa, "ScalingActive") == ("True", "Active"))


def seconds(stamp):
    """Of a time as Kubernetes writes it. datetime.fromisoformat() reads the Z only from Python 3.11 on."""
    return datetime.datetime.strptime(stamp, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=datetime.timezone.utc).timestamp()


def not_deciding(pa, target_uid, interval, now):
    """Why the operator is not, right now, deciding for this target with everything a decision needs."""
    st, out = pa.get("status") or {}, []
    for kind, want in (("Ready", "True"), ("CapacityConfigured", "True"), ("TelemetryAvailable", "True"),
                       ("ConflictDetected", "False")):
        if condition(pa, kind)[0] != want:
            out.append(f"{kind} is {condition(pa, kind)[0]}, not {want}")
    if st.get("targetUID") != target_uid:
        out.append("the operator's decisions are not about this Deployment (UID)")
    origin = (st.get("prediction") or {}).get("decisionOrigin")
    if not origin or now - seconds(origin) > SETTLE * interval:
        out.append(f"the operator's last decision with a forecast is older than {SETTLE} intervals")
    return out


def not_quiet(schedule, now):
    """Why the next hour is not a quiet one of the generator's schedule: a wrong first decision then costs least."""
    table, minute = [n for day in schedule["per_minute_days"] for n in day], int(now * 1000 - schedule["origin_ms"]) // 60000
    most = QUIET_SHARE * max(table)
    quiet = next((m for m in range(max(minute, 0), len(table) - QUIET_MINUTES + 1)
                  if max(table[m:m + QUIET_MINUTES]) <= most), None)
    at = "there is no quiet hour left" if quiet is None else \
        f"the next quiet hour begins at {C.utc_now(lambda: schedule['origin_ms'] / 1000 + quiet * 60)}"
    return [] if quiet == minute else [f"the schedule asks for more than {QUIET_SHARE:.0%} of its peak within the next "
                                       f"{QUIET_MINUTES} minutes, or does not cover them: {at}"]


class Over(BaseException):
    """The period that this `watch` has guarded is over, and another one is open. Not an Exception: whatever tries again after
    one of those ends here."""


class Active:
    """One record and one cluster: what every command reads, judges and writes."""

    def __init__(self, record, api, command="", now=time.time, mono=time.monotonic, sleep=time.sleep, out=tell):
        self.r, self.api, self.command = record, api, command
        self.now, self.mono, self.sleep, self.out = now, mono, sleep, out
        self.ns, self.ctl, self.n = record["target_namespace"], record["control_namespace"], T.names(record["activation"])
        self.wrote, self.own = False, None                    # own: the UID of the trigger Lease of `watch`'s period
        self.kept = set()                                     # of the permission's two objects: what a finalizer keeps there
        # The UIDs that need no question before a write: the record names them. (Not for `watch`: see known.)
        self.sure = set() if command == "watch" else {record["target"]["uid"], record["target"]["autoscaler_uid"]}
        self.as_watchdog = [f"--as=system:serviceaccount:{self.ctl}:{self.n['watchdog']}",
                            *(f"--as-group={g}" for g in P.groups_of(self.ctl))]

    def run(self, **args):
        """The command, and its exit status."""
        try:
            return getattr(self, self.command)(**args)
        except KeyboardInterrupt:
            self.note(f"interrupted: type `{self.command}` again, or `status`")
            return 2
        except Exception as e:
            if not isinstance(e, (C.StagingError, OSError)):
                traceback.print_exc()
            self.note(f"HALF-WAY: {e}\n{NEXT}" if self.wrote else f"REFUSED, nothing was changed: {e}")
            return 2 if self.wrote else 1

    def note(self, text):
        """One line for the person, and one for the evidence."""
        at = C.utc_now(self.now)
        self.out(f"{at} {text}")
        self.keep("active.jsonl", json.dumps({"at": at, "pid": os.getpid(), "command": self.command, "text": text}))

    def keep(self, name, text):
        """One more line in a file of the evidence. What cannot be written stops nothing."""
        try:
            with open(os.path.join(self.r["evidence_dir"], name), "a") as fh:
                fh.write(text + "\n")
        except OSError as e:
            self.out(f"not in the evidence ({name}): {type(e).__name__}: {e}")

    @staticmethod
    def refuse(problems):
        if problems:
            raise C.StagingError("\n  ".join(["", *problems]))

    # --- the host: one of arm, grant, activate, back and the helpers of the evaluation lock at a time ---

    release = staticmethod(os.close)

    def host_lock(self):
        """The descriptor of the one lock of this host for this cluster, or None while another process holds it. The helpers
        take the same one before their lock file (execlib.alone)."""
        return C.host_lock(self.r["cluster_uid"])

    @functools.cached_property
    def lock_file(self):
        """The helpers' lock file. The directory is in no field of this program's record: it is what the helpers' own record
        says, that of the same run and cluster. It is read once, by the commands that ask for the file."""
        doc = self.pinned("evaluation_record")
        for k in ("cluster_uid", "run_id"):
            if doc.get(k) != self.r[k]:
                raise C.StagingError(f"{self.r['evaluation_record']['path']} is the record of another {k}: {doc.get(k)}")
        return C.lock_path(doc, X.LOCK_SCOPE)

    def helpers_lock(self):
        """What the helpers' lock file says against a command that gives something; "" when there is none. Only "no such file"
        says that: of a folder that cannot be looked into nobody knows."""
        path = self.lock_file                                 # not in the try: a record that is gone is no free lock
        try:
            os.lstat(path)
        except FileNotFoundError:
            return ""
        except OSError as e:
            return f"nobody can say whether the evaluation lock is taken: {e}"
        return "the evaluation lock is taken: another helper is at work, or was interrupted"

    @contextlib.contextmanager
    def alone(self):
        """The host lock for one whole command, its kubectl processes included: no helper can begin beside it but one that
        stops a load. The lock FILE is there while that one works, when a helper crashed, or when one of an older checkout
        works, which does not know the host lock. `unready` refuses it under this lock, and the first write that gives
        something looks once more: the proof before it takes minutes. What `back` and `stop` write gives nothing, and goes past
        the file."""
        fd = self.host_lock()
        if fd is None:
            raise C.StagingError("another arm, grant, activate or back is at work, or a helper of the evaluation lock "
                                 "(release.py, or a Helm that outlived it: let it finish), or a kubectl that outlived one (a "
                                 "minute or so). One that was stopped with Ctrl-Z counts too: `ss -xap | grep "
                                 f"{self.r['cluster_uid']}` shows its PID; `fg`, or `kill -9`. `stop` works at any time")
        write = self.write

        class Taken(BaseException):
            """Not an Exception: `grant` and `activate` answer those with `stop`, and nothing was given yet."""

        def first(verb, *args):
            if verb == "create" or verb == "json_patch" and args[-1][-1]["value"] == "Active":
                self.write = write
                why = self.helpers_lock()
                if why:
                    raise Taken(why)
            return write(verb, *args)
        self.write, self.api.fds = first, (fd,)
        try:
            yield
        except Taken as e:
            raise C.StagingError(str(e)) from None
        finally:
            self.api.fds = ()
            self.release(fd)

    # --- reading and writing ---

    def get(self, kind, name, namespace=None):
        """The object of that name; None when the API server says that exactly this object does not exist."""
        o = self.api.get(X.path(kind, namespace, name))
        if o is not None and not (isinstance(o, dict) and uid_of(o) and o["metadata"].get("name") == name):
            raise C.ApiError(f"{kind}/{name}: the answer is not that object")
        return o

    def write(self, verb, kind, name, namespace, *args):
        """Every write but the heartbeat. What its answer was, or that there was none, is on record. What changes or deletes
        something holds only for the object as it was read: its UID, and the version or the generation. So it is asked now,
        after that was read, whether the recorded cluster answers; unless this UID is known to be one of that cluster (sure).
        On a slow way the question would lose every race with the operator and the watchdog, which write as well."""
        bound = {"delete": lambda o: o, "replace": uid_of, "json_patch": lambda tests: tests[0]["value"]}.get(verb)
        uid = bound and bound(args[0])
        if uid not in self.sure:
            self.known()
            self.sure |= {uid} if verb == "replace" else set()       # the trigger Lease: no other one ever has this UID
        self.wrote = True
        try:
            out = getattr(self.api, verb)(X.path(kind, namespace, None if verb == "create" else name), *args)
        except C.ApiError as e:
            self.note(f"{verb} {kind}/{name}: {e}")
            raise
        self.note(f"{verb} {kind}/{name}: done")
        return out

    def known(self):
        """Whether the recorded cluster answers; and for `watch`, whether the open period is the one that it guards: the one
        with the trigger Lease that it saw first; or that Lease is gone, and no other period has begun. A period that begins
        after this question makes a binding with another UID, and another generation of the autoscaler and of the Deployment, so
        what was read before it can do nothing to that one."""
        self.same_cluster()
        if self.command != "watch":
            return
        lease = self.get("Lease", self.n["trigger"], self.ctl)
        self.own = self.own or uid_of(lease)
        why = self.foreign() if lease is None else [f"Lease/{self.n['trigger']} was made anew"] * (uid_of(lease) != self.own)
        if why:
            raise Over(f"another period is open ({'; '.join(why)})")

    def until(self, limit, check, every=LOOK_S):
        """The first true answer of check(), asked for `limit` seconds; what cannot be read is asked again."""
        end = self.mono() + limit
        while True:
            try:
                got = check()
            except C.ApiError:
                got = None
            if got or self.mono() >= end:
                return got
            self.sleep(every)

    def problems(self, check):
        """What check() finds. While something cannot be read it is asked again, for half a minute and once more at least,
        because one answer alone may take longer than that; then that is the problem."""
        end, first = self.mono() + SIGN_S, True
        while True:
            try:
                return check()
            except C.ApiError as e:
                if self.mono() >= end and not first:
                    return [str(e)]
            first = False
            self.sleep(LOOK_S)

    def same_cluster(self):
        if uid_of(self.get("Namespace", "kube-system")) != self.r["cluster_uid"]:
            raise C.StagingError("the kubeconfig reaches another cluster than the recorded one: nothing was done there")

    def others(self):
        """The names of the RoleBindings that name the permission's Role and are not the permission's own."""
        same = {"kind": "Role", "name": T.PERMISSION}.items()
        return [b["metadata"]["name"] for b in X.Kube(self.api, self.r["cluster_uid"]).list("RoleBinding", self.ns, strict=True)
                if same <= (b.get("roleRef") or {}).items() and b["metadata"]["name"] != T.PERMISSION]

    def look(self):
        """Everything once: 18 requests, three seconds on prod. Two of them may be asked again at once, because a way that
        loses one in fifty is no outage. A part that was not read is missing and named under "unread"; an object that is
        not there is None. The binding is read before its Role, because `grant` makes them the other way round; the Leases
        come last, because their age is judged after the look."""
        parts = {"binding": ("RoleBinding", T.PERMISSION, self.ns), "role": ("Role", T.PERMISSION, self.ns),
                 "operator": ("Deployment", self.r["operator"]["deployment"], self.ctl)}
        for t in ("target", "copy"):
            parts[t] = ("Deployment", self.r[t]["name"], self.ns)
            parts[f"{t} autoscaler"] = ("PredictiveAutoscaler", self.r[t]["name"], self.ns)
        parts.update({ref(o): ref(o) for o in self.guard()[2:]})
        parts.update({"others": None, **{k: ("Lease", self.n[k], self.ctl) for k in ("trigger", "heartbeat")}})
        s, again = {"unread": []}, 2
        try:
            self.same_cluster()
        except C.ApiError as e:                               # nothing else would be answered
            return {"unread": [str(e)]}
        for key, what in parts.items():
            while key not in s:
                try:
                    s[key] = self.get(*what) if what else self.others()
                except C.ApiError as e:
                    if not again:
                        s["unread"].append(str(e))
                        break
                    again -= 1
        return s

    # --- the objects ---

    def permission(self):
        return T.permission(self.r["run_id"], self.ns, self.r["target"]["name"], self.ctl,
                            self.r["operator"]["service_account"], self.r["activation"])

    @functools.cached_property
    def script(self):
        """The watchdog's program. It is read once: `watch` compares with it for days."""
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), T.SCRIPT_KEY)) as fh:
            return fh.read()

    def guard(self, deadline=1.0, trigger_uid="-"):
        """The watchdog's objects in the order of their creation, its Deployment last. The trigger Lease is the first to
        come and the last to go: while it is there, a period is open."""
        r, act = self.r, self.r["activation"]
        return [*reversed(T.leases(r["run_id"], self.ctl, act)), *T.rbac(r["run_id"], T.PERMISSION, self.ctl, self.ns, act),
                T.configmap(r["run_id"], self.ctl, act, self.script),
                T.deployment(r["run_id"], T.PERMISSION, self.ctl, self.ns, act, image=r["watchdog_image"], script=self.script,
                             deadline_epoch=deadline, trigger_lease_uid=trigger_uid, excluded_nodes=r["reserved_nodes"],
                             interval_seconds=r["decision_interval_seconds"], stale_intervals=STALE, pass_seconds=LOOK_S)]

    def reviewed(self, s):
        """The watchdog's objects as they have to be beside the trigger Lease that was read."""
        return self.guard(self.deadline(s) or 1.0, uid_of(s["trigger"]) or "-")

    def ensure(self, o, last_look):
        """Create the object, or find exactly it. Returns it."""
        live = self.get(*ref(o))
        if live is None:
            last_look()
            return self.make(o)
        return self.exactly(o, live)

    def make(self, o):
        """Create the object. A lost answer is settled by reading. A refusal is none that was lost: when the object is there
        already, somebody else has made it."""
        try:
            live = self.write("create", *ref(o), o)
        except C.ApiError as e:
            if e.status and e.status < 500:
                raise
            live = self.get(*ref(o))
        return self.exactly(o, live)

    @staticmethod
    def exactly(o, live):
        why = ", ".join(differences(o, live))
        if why:
            raise C.StagingError(f"{o['kind']}/{o['metadata']['name']} is not the reviewed one: it differs at {why}")
        return live

    def erase(self, kind, name, namespace):
        """What a look finds: None, or the object, which is then deleted by the UID just read."""
        live = self.get(kind, name, namespace)
        if live is not None:
            self.write("delete", kind, name, namespace, uid_of(live))
        return live

    def set_field(self, kind, name, field, want, uid=None, guarded=None):
        """spec.<field> by a patch that the API server applies only to the object that was read, with the value that was read:
        three times at most, and only after a definitive refusal. After a lost answer nothing is sent again: the object says
        what happened. guarded: the look that `activate` began with. Then the version has to be the one that was read, too.
        Before every try everything is looked at again, and at last what the patch rests on: this very version of the
        autoscaler and what the operator says in it, the permission that was proven, the watchdog's Lease, and the hour. (The
        way back asks for the generation only, which no status changes: while a webhook holds its patch up for seconds, a new
        status of the operator would make it another version every time.)"""
        left = 3
        while True:
            if guarded and left:
                self.last_look(guarded)                       # first, because the object changes in the seconds it takes
            live = self.get(kind, name, self.ns)
            if guarded:                                       # also when somebody else has made it Active just now
                self.refuse(self.wrong({"target autoscaler": live}))
            if live is None or live["spec"].get(field) == want:
                return
            if uid and uid_of(live) != uid:
                raise C.StagingError(f"{kind}/{name} was replaced")
            if not left:
                raise C.StagingError(f"{kind}/{name} does not show {field} {want}")
            tests = {"/metadata/uid": uid_of(live), "/metadata/generation": live["metadata"]["generation"],
                     f"/spec/{field}": live["spec"].get(field)}
            if guarded:
                tests["/metadata/resourceVersion"] = live["metadata"]["resourceVersion"]
                self.refuse(not_deciding(live, self.r["target"]["uid"], self.r["decision_interval_seconds"], self.now()))
                binding = self.get("RoleBinding", T.PERMISSION, self.ns)
                gone = uid_of(binding) != uid_of(guarded["binding"])
                self.refuse(["the permission that was proven is not there any more"] * gone + self.wrong({"binding": binding}))
                self.armed_now(guarded)
                self.refuse(not_quiet(self.pinned("schedule"), self.now()))
            left -= 1
            try:
                self.write("json_patch", kind, name, self.ns, [
                    *({"op": "test", "path": path, "value": value} for path, value in tests.items()),
                    {"op": "replace", "path": f"/spec/{field}", "value": want}])
                return
            except C.ApiError as e:
                left = left if e.status in (409, 422) else 0

    # --- what is wrong, and what is not ready ---

    def wrong(self, s):
        """What no state of the period may show. Only what was read is judged."""
        r, out = self.r, [f"RoleBinding/{self.ns}/{name} names Role/{T.PERMISSION} as well: its subjects would have the "
                          "right too, and no watchdog takes it from them" for name in s.get("others", [])]
        for key, want in zip(("role", "binding"), self.permission()):
            if s.get(key) or (key == "role" and key in s and s.get("binding")):
                out += [f"{want['kind']}/{T.PERMISSION} is not the reviewed one: it differs at {d}"
                        for d in differences(want, s[key])]
        if holder(s.get("trigger"))[0] == "armed":            # the last of them is there before it can arm itself
            out += self.not_the_guard(s)
            if self.now() > self.deadline(s) + STALE * r["decision_interval_seconds"]:
                out.append("the deadline has passed, and the watchdog has not ended the period")
        if "operator" in s:
            pod = s["operator"]["spec"]["template"]["spec"] if s["operator"] else {}
            entries = [e for c in pod.get("containers") or [] for e in c.get("env") or [] if e.get("name") == ALLOWLIST]
            if entries != [{"name": ALLOWLIST, "value": f"{self.ns}/{r['target']['name']}={r['target']['uid']}"}] or \
                    pod.get("serviceAccountName") != r["operator"]["service_account"]:
                out.append("the operator does not run with its ServiceAccount and exactly the one allowlist entry")
        for t in ("target", "copy"):
            name, dep, pa = r[t]["name"], s.get(t), s.get(f"{t} autoscaler")
            for key, want in ((t, r[t]["uid"]), (f"{t} autoscaler", r[t]["autoscaler_uid"])):
                if key in s and uid_of(s[key]) != want:
                    out.append(f"the {key} ({name}) is gone or was replaced")
            count, mode = (dep or {"spec": {}})["spec"].get("replicas"), (pa or {"spec": {}})["spec"].get("mode")
            if pa and settings_sha256(pa["spec"]) != r[t]["settings_sha256"]:
                out.append(f"the settings of the {t} autoscaler are not the reviewed ones")
            if t == "copy" and (dep and count != r["count"] or pa and mode != "Recommend"):
                out.append(f"{name}, which nothing may scale, is at {count} replicas in {mode}")
            if t == "target" and dep and not (type(count) is int and r["bounds"]["min"] <= count <= r["bounds"]["max"]):
                out.append(f"{name} is at {count} replicas, outside {r['bounds']['min']}..{r['bounds']['max']}")
            if t == "target" and mode == "Active" and "binding" in s and s["binding"] is None:
                out.append("the autoscaler is Active and the permission is gone")
        return out

    def not_the_guard(self, s):
        """Which of the watchdog's objects is not the reviewed one, or is not there."""
        want = self.reviewed(s)
        return ["{}/{} in {} is not the reviewed one: it differs at {}".format(*ref(o), d)
                for key, o in zip(("trigger", "heartbeat", *map(ref, want[2:])), want) if key in s
                for d in differences(o, s[key])]

    def edited(self):
        """Which of this program's files is not the reviewed one. The watchdog's program has to be among them, and counts as it
        would be created, whatever is on the disk by now."""
        here, files = os.path.dirname(os.path.abspath(__file__)), self.r["programs"]
        now = dict({name: C.sha256_file(os.path.join(here, name)) for name in files},
                   **{T.SCRIPT_KEY: T.script_sha256(self.script)})
        return [f"{name} in {here} is not the file that the record names" for name in sorted(now)
                if now[name] != files.get(name)]

    def foreign(self):
        """The watchdogs of other activations: each of them would delete this permission as well. One of the two Leases of
        each is named, the trigger if it is there."""
        items = sorted((o["metadata"] for o in C.list_items(self.api, "leases", self.ctl)), key=lambda m: m["name"])
        theirs = {m["labels"].get(T.ACTIVATION_LABEL): m["name"] for m in items
                  if (m.get("labels") or {}).get(T.ROLE_LABEL) == T.WATCHDOG and m["name"] not in self.n.values()}
        return [f"Lease/{name} is another activation's, whose watchdog would delete this permission: `back` with its record "
                "first" for name in theirs.values()]

    def unready(self, s):
        """Why arm, grant and activate may not start: what was not read, what is wrong, and what is not at rest."""
        out = s["unread"] + self.wrong(s) + list(filter(None, [self.helpers_lock()])) + self.edited() + self.foreign()
        if out:
            return out
        for key, want in (("operator", s["operator"]["spec"].get("replicas")), ("target", self.r["count"]),
                          ("copy", self.r["count"])):
            if not serving(s[key], want):
                out.append(f"the {key} does not have {want} of {want} pods updated, ready and available")
        return out + [f"the operator has not confirmed Recommend for the {t} autoscaler" for t in ("target", "copy")
                      if not confirms(s[f"{t} autoscaler"], "Recommend")]

    def unguarded(self, s):
        """Why the permission would not be guarded: the watchdog's Lease, and the heartbeat (by this host's clock, which
        wrote it)."""
        (state, word), beat = holder(s["trigger"]), W.renew_stamp(s["heartbeat"])
        return ([] if state == "armed" else [f"the watchdog is not armed ({state} {word})"]) + \
            ([] if beat and abs(self.now() - beat.timestamp()) <= self.r["decision_interval_seconds"] else [
                "nobody renews the heartbeat: `watch` does not run, or its proof takes longer than an interval, or this host's "
                "clock was set back"])

    def armed_now(self, s):
        """The last read before a write that needs the guard: the Lease, armed by the process of the look `s`, renewed
        since that look and just now, and its deadline still far enough away."""
        def living():
            lease = self.get("Lease", self.n["trigger"], self.ctl)
            if holder(lease)[0] != "armed" or holder(lease) != holder(s["trigger"]):
                raise C.StagingError("the watchdog is no longer armed")
            now = {"trigger": lease}                          # it is one of the guard's objects as well
            self.refuse(self.wrong(now) + self.too_near(now))
            stamp = W.renew_stamp(lease)
            return stamp and stamp != W.renew_stamp(s["trigger"]) and abs(self.now() - stamp.timestamp()) <= SIGN_S
        if not self.until(SIGN_S, living):
            raise C.StagingError("the watchdog shows no sign of life (or its clock is not this host's)")

    def last_look(self, s):
        """Right before a write that gives the right, because the proof took a while. Once more: whether the watchdog could
        delete the permission that is there, first, because a webhook may take its time with that; all that wrong() judges;
        the watchdog's pod and its rights; and its Lease as the very last. Not once more: the heartbeat (without one the
        watchdog ends the period by itself), whether the pods serve, and whether the operator has confirmed Recommend."""
        def found():
            held, again = self.cannot_take(s.get("binding")), self.look()
            if again["unread"]:
                raise C.ApiError("\n  ".join(again["unread"] + self.wrong(again)))
            return self.wrong(again) or held + self.not_the_watchdog(again)
        self.refuse(self.problems(found))
        self.armed_now(s)

    # --- the proof, and how long a request can live ---

    def pinned(self, what):
        """A reviewed file that the record names, if it is still that file."""
        with open(self.r[what]["path"], "rb") as fh:
            data = fh.read()
        if hashlib.sha256(data).hexdigest() != self.r[what]["sha256"]:
            raise C.StagingError(f"{self.r[what]['path']} is not the reviewed file")
        return json.loads(data)

    def proof(self, uid=None, limit=PROOF_S):
        """permissions.py's verdict NOW: "pass", nothing may write replicas; with the binding's UID "exact", this one
        write and no other; or "refused" or "unproven", with the reasons."""
        end, who = self.mono() + limit, (self.ctl, self.r["operator"]["service_account"])
        names = [self.r["target"]["name"], self.r["copy"]["name"]]

        def kubectl(args):
            if self.mono() > end:
                raise TimeoutError
            return self.api.kubectl(args)
        try:
            rules, got = self.pinned("operator_rules"), P.collect(kubectl, *who, self.ns, names)
            v = P.verdict(got, *who, names, self.r["cluster_uid"], rules) if uid is None else P.exact_grant(
                got, *who, self.ns, names, names[0], T.PERMISSION, uid, self.r["cluster_uid"], rules)
        except Exception as e:                                # whatever it is, it is no proof
            v = {"verdict": "unproven", "refused": [], "unproven": [f"{type(e).__name__}: {e}"]}
        name = f"active-proof-{C.utc_now(self.now)}-{v['verdict']}.json"
        self.keep(name, json.dumps(v, indent=1, sort_keys=True))
        why = sorted(v["refused"] or v["unproven"], key=lambda w: "Binding/" not in w)     # what a person can remove
        self.note("\n  ".join([f"proof: {v['verdict']} ({name})", *why[:10]]))
        return v

    def prove(self, uid=None):
        """The proof, asked three times while it is unproven; it raises unless it says what it must."""
        for _ in range(3):
            verdict = self.proof(uid)["verdict"]
            if verdict != "unproven":
                break
        if verdict != ("exact" if uid else "pass"):
            raise C.StagingError(f"the permission proof says {verdict}")

    def drain(self):
        """(how many seconds the binding must be absent, why): what transition_drain verifies NOW, or None."""
        def labels(o):
            return o["metadata"].get("labels") or {}
        try:
            facts = self.r["apiserver"]
            nodes = [{k: n["metadata"][k] for k in ("name", "uid")} for n in C.list_items(self.api, "nodes")
                     if CONTROL_PLANE in labels(n)]
            if sorted(nodes, key=str) != sorted(facts["control_plane_nodes"], key=str):
                raise C.StagingError("the control-plane nodes are not the reviewed ones")
            pods = [p for p in C.list_items(self.api, "pods", "kube-system") if labels(p).get("component") == D.CONTAINER]
            v = D.verdict(pods, nodes, facts["defaults"], C.utc_now(self.now))
            return v["seconds"], v["why"] if v["verified"] else f"not verified: {v['why']}"
        except Exception as e:                                # not verified, whatever it was
            return None, f"not verified: {type(e).__name__}: {e}"

    # --- the commands ---

    def status(self):
        s = self.look()

        def say(what, text):
            self.out(f"{what:11} {text}")
        for what, key in (("watchdog", "trigger"), ("heartbeat", "heartbeat")):
            if key in s:
                stamp = W.renew_stamp(s[key])
                age = f"renewed {self.now() - stamp.timestamp():.0f} s ago" if stamp else "never renewed"
                say(what, f"{s[key]['spec'].get('holderIdentity')}, {age}" if s[key] else "not there")
        if self.deadline(s):
            say("until", C.utc_now(lambda: self.deadline(s)))
        if "binding" in s:
            say("permission", "THERE" if s["binding"] else "absent")
        for t in ("target", "copy"):
            if s.get(t) and s.get(f"{t} autoscaler"):
                ready, mode = (s[t].get("status") or {}).get("readyReplicas", 0), s[f"{t} autoscaler"]["spec"].get("mode")
                say(t, f"{s[t]['spec'].get('replicas')} replicas, {ready} ready, {mode}")
        proofs = sorted(glob.glob(os.path.join(self.r["evidence_dir"], "active-proof-*.json")))
        say("last proof", os.path.basename(proofs[-1])[13:-5] if proofs else "none")
        for what, texts in (("NOT READ", s["unread"]), ("WRONG", self.wrong(s)), ("TOO LATE", self.too_late(s)),
                            ("AS WELL", [] if s["unread"] else self.problems(self.foreign))):
            for text in texts:
                say(what, text)
        command = self.next(s)
        say("next", f"{command}{' (the systemd unit of the page)' * (command == 'watch')}" if command else
            "nothing: the period runs, and `stop` or `back` ends it at any time" if s["binding"] else
            "nothing. A new period begins with `arm`")
        return 0

    @staticmethod
    def deadline(s):
        """When the watchdog has to end this period: two hours after the last UTC midnight that leaves it within nine days of
        its trigger Lease, the first object that `arm` made, less the two minutes by which that time may be later than the
        first request. The API server wrote it and lets nobody change it. The Deployment names the Lease by its UID, and one
        that says another deadline is not the reviewed one. 0.0: no Lease."""
        made = ((s.get("trigger") or {}).get("metadata") or {}).get("creationTimestamp")
        return (seconds(made) + LONGEST_S - SPARE_S) // 86400 * 86400 + SPARE_S if made else 0.0

    def too_near(self, s):
        """Why nothing may begin now in the period that is open: its deadline is too near, and nobody can move it."""
        near = holder(s.get("trigger"))[0] in ("unarmed", "armed") and whole_days_end(self.now()) > self.deadline(s)
        return ["the watchdog's deadline no longer covers seven whole UTC days: `back`, then `arm`"] * near

    def too_late(self, s):
        """The same of a look, unless the target is Active already, or nobody could read whether it is."""
        begun = "target autoscaler" not in s or ((s["target autoscaler"] or {}).get("spec") or {}).get("mode") == "Active"
        return [] if begun else self.too_near(s)

    def next(self, s):
        """The command that leads on from what was read; None: there is nothing left to do."""
        if s["unread"]:
            return "status"
        pa, dep = s["target autoscaler"], s["target"]
        active = bool(pa) and pa["spec"].get("mode") == "Active"
        good = holder(s["trigger"])[0] == "armed" and not self.wrong(s) and not self.too_late(s)
        if s["binding"]:
            return "stop" if not good else "watch" if self.unguarded(s) else None if active else "activate"
        if good:
            return "watch" if self.unguarded(s) else "grant"
        count = uid_of(dep) == self.r["target"]["uid"] and dep["spec"].get("replicas") != self.r["count"]
        return "back" if self.left(s) or s["role"] or active or count else None      # not for another Deployment's count

    @staticmethod
    def left(s):
        """What is there of a watchdog of this activation, its trigger Lease first."""
        keys = ["trigger", "heartbeat", *(k for k in s if isinstance(k, tuple))]
        return ["{}/{} in {}".format(*k) if isinstance(k, tuple) else f"the {k} Lease" for k in keys if s[k] is not None]

    def arm(self):
        """The watchdog's objects, one after the other, made by one process from the first to the last; then its first signs of
        life, and a look at all of it. The deadline follows from the time that the API server has written into the first one.
        Only the process that asked for that one knows when that was by this host's clock, and compares the two at once. So
        nothing of another `arm` is taken up, whatever became of it."""
        def armed():
            state, word = holder(self.get("Lease", self.n["trigger"], self.ctl))
            if state not in ("unarmed", "armed"):
                raise C.StagingError(f"the watchdog did not arm ({state} {word}): `back`, then `arm` again")
            return state == "armed"
        with self.alone():
            s = self.look()
            self.refuse(self.unready(s))
            verified, why = self.drain()
            self.refuse([] if verified else [f"`stop` could not prove the end of this period, because how long an API server "
                                             f"keeps a write that it has let in is {why}"])
            left = self.left(s)
            if left:
                raise C.StagingError(f"a watchdog is there already ({':'.join(holder(s['trigger']))}), or a part of one: "
                                     f"{', '.join(left[:3])}{f' and {len(left) - 3} more' * (len(left) > 3)}. `arm` takes "
                                     f"nothing over: {NEXT}, or `back`, then `arm`")
            # The pod of a period that has just ended needs some seconds. That of a dead node stays, and counts as a second one.
            if not self.until(SIGN_S, lambda: not self.watchdogs()[0]):
                old = ", ".join(f"{p['metadata']['name']} on {p['spec'].get('nodeName')}" for p in self.watchdogs()[0])
                raise C.StagingError(f"the last watchdog's pod is still there ({old}): `back` first. If `status` finds nothing "
                                     "left, it goes when its node answers again; if that node is gone for good, only `kubectl "
                                     "delete pod --force` takes it away")
            self.prove()
            asked = self.now()
            s = {"trigger": self.copied(lambda: self.make(self.guard()[0]))}
            ahead = seconds(s["trigger"]["metadata"]["creationTimestamp"]) - asked
            # Asked again now that this Lease is there: of two hosts that arm in the same minute, one sees the other's.
            why = self.foreign() or ["the API server's clock is not this host's: it says "
                                     f"{s['trigger']['metadata']['creationTimestamp']} for the Lease that was asked for at "
                                     f"{C.utc_now(lambda: asked)}. Look at both clocks first"] * (
                not -SIGN_S <= ahead <= WRITE_S + SIGN_S) or self.too_near(s)
            if why:
                with contextlib.suppress(C.StagingError):
                    self.write("delete", "Lease", self.n["trigger"], self.ctl, uid_of(s["trigger"]))
            self.refuse(why)
            for o in self.reviewed(s)[1:]:
                self.make(o)
            self.note(f"waiting for the watchdog's pod, {ARM_S // 60} minutes at most")
            if not self.until(ARM_S, armed):
                raise C.StagingError(f"the watchdog did not arm within {ARM_S // 60} minutes: `back`, then `arm` again")
            self.until(SIGN_S, lambda: all(c.get("ready") for c in self.watchdogs()[1]))      # the kubelet's word comes later
            self.last_look({"trigger": self.get("Lease", self.n["trigger"], self.ctl)})
        self.note(f"ARMED until {C.utc_now(lambda: self.deadline(s))}. Start `watch` now: without it the watchdog ends this in "
                  "two minutes")
        return 0

    def copied(self, write):
        """write(), with the record's copy beside it (R.armed), which every other command reads from now on. The copy is
        there before anything in the cluster is. When nothing was written there after all, what was there before it is back.
        At every moment, and after a power cut, R.armed is the old record or the new one, and never a part of one."""
        copy, before = self.r["file"] + ".armed", None

        def put(data):
            try:
                with open(copy + ".new", "wb") as fh:
                    fh.write(data)
                    fh.flush()
                    os.fsync(fh.fileno())
                os.replace(copy + ".new", copy)
            finally:
                with contextlib.suppress(FileNotFoundError):  # it was not written to its end
                    os.unlink(copy + ".new")
            folder = os.open(os.path.dirname(copy), os.O_RDONLY)
            try:
                os.fsync(folder)
            finally:
                os.close(folder)
        with contextlib.suppress(FileNotFoundError), open(copy, "rb") as fh:
            before = fh.read()
        try:
            put(self.r["data"])
            return write()
        except BaseException:
            if not self.wrote:
                with contextlib.suppress(OSError):            # a new one that could not be written has changed nothing
                    os.unlink(copy) if before is None else put(before)
            raise

    def watchdogs(self):
        """The watchdog's pods, one when all is well, and what the kubelet says of their containers."""
        want = T.labels(self.r["run_id"], self.r["activation"]).items()
        pods = [p for p in C.list_items(self.api, "pods", self.ctl) if want <= (p["metadata"].get("labels") or {}).items()]
        return pods, [c for p in pods for c in (p.get("status") or {}).get("containerStatuses") or []]

    def not_the_watchdog(self, s):
        """Why what runs is not the reviewed watchdog: its one pod, which has to be what the reviewed Deployment makes, field
        by field, the sha256 of its program among them; and what the API server lets it do with the binding. Its objects:
        not_the_guard()."""
        (pods, status), template = self.watchdogs(), self.reviewed(s)[-1]["spec"]["template"]
        out = [w for p in pods for w in K.pod_problems("the watchdog's pod", template, p)]
        if len(pods) != 1 or len(status) != 1 or status[0].get("ready") is not True or status[0].get("restartCount") != 0 \
                or pods[0]["metadata"].get("deletionTimestamp") \
                or pods[0]["spec"].get("nodeName") in (None, *self.r["reserved_nodes"]):
            out.append("not exactly one watchdog pod, one container, ready, never restarted, not being deleted, off the "
                       "reserved nodes")
        question = [f"rolebindings.rbac.authorization.k8s.io/{T.PERMISSION}", "-n", self.ns, *self.as_watchdog]
        for verb, may in (("get", "yes"), ("delete", "yes"), ("create", "no"), ("update", "no")):
            rc, said = self.api.kubectl(["auth", "can-i", verb, *question])
            got = "no" if rc == 1 and said.startswith("no") else P._answer(rc, said)     # "no - RBAC: ... not found" is a no
            if got == "error":
                raise C.ApiError(f"may the watchdog {verb} the binding: no clear answer")
            if got != may:
                out.append(f"may the watchdog {verb} the binding: {got}, not {may}")
        return out

    def cannot_take(self, binding):
        """Why the watchdog could not take away this binding of the permission. That it has the right to do so is only half of
        it (not_the_watchdog): the cluster's policies and webhooks are asked as well, by the same deletion as a dry run."""
        path = X.path("RoleBinding", self.ns, T.PERMISSION)
        why = binding and self.api.refusal(path, uid_of(binding), self.as_watchdog)
        return [f"the watchdog could not delete the permission: refused ({why})"] if why else []

    def void(self, s):
        """Why grant and activate do not begin beside this watchdog, and that waiting does not help."""
        why = self.not_the_watchdog(s) + self.cannot_take(s["binding"])
        return why + ["beside such a watchdog nothing is given: put that right, then `back` and `arm`"] * bool(why)

    def grant(self):
        """The Role, then the RoleBinding, then the proof that they allow exactly this one write. Until something of them is
        there a refusal changes nothing; whatever else happens after the first write ends in `stop`."""
        with self.alone():
            s = self.look()
            self.refuse(self.unready(s) or self.unguarded(s) or self.too_late(s) or self.void(s))
            if s["binding"] is None:
                self.prove()
            there = s["role"] or s["binding"]
            try:
                role, binding = self.permission()
                there = self.ensure(role, lambda: self.last_look(s))
                made = self.ensure(binding, lambda: self.last_look(s))
                self.refuse(self.problems(lambda: self.cannot_take(made)))
                self.prove(uid_of(made))
            except Exception as e:
                if not (there or self.wrote):
                    raise
                self.note(f"the grant is not proven, it is taken back: {e}")
                self.stop("grant-not-proven")
                return 2
        self.note(f"GRANTED: the operator may write the scale of {self.ns}/{self.r['target']['name']}, and nothing else")
        return 0

    def activate(self):
        """One patch of one field, confirmed by the operator itself; anything else ends in `stop`. When the mode is Active
        already, this only looks: guarding the period is the work of `watch`."""
        t, interval, why = self.r["target"], self.r["decision_interval_seconds"], ["no answer"]

        def scales():
            pa = self.get("PredictiveAutoscaler", t["name"], self.ns)
            why[:] = ([] if confirms(pa, "Active") else ["the operator does not confirm Active"]) + \
                not_deciding(pa, t["uid"], interval, self.now())
            return not why
        with self.alone():
            s = self.look()
            self.refuse(s["unread"] + self.wrong(s) or self.unguarded(s))
            self.refuse([] if s["binding"] else ["nothing was granted: `grant` first"])
            again = s["target autoscaler"]["spec"].get("mode") == "Active"
            if not again:
                self.refuse(self.unready(s) + not_deciding(s["target autoscaler"], t["uid"], interval, self.now())
                            + not_quiet(self.pinned("schedule"), self.now()) + self.too_late(s)
                            or self.void(s))
            try:
                if not again:
                    self.prove(uid_of(s["binding"]))
                    self.set_field("PredictiveAutoscaler", t["name"], "mode", "Active", t["autoscaler_uid"], s)
                self.note(f"waiting for the operator to say that it scales, {SETTLE * interval // 60} minutes at most")
                if self.until(SETTLE * interval, scales):
                    self.note(f"ACTIVE: the operator scales {self.ns}/{t['name']}")
                    return 0
                why.append(f"asked for {SETTLE} decision intervals")
            except Exception as e:
                why[:] = [str(e)]
            if again:
                self.note(f"Active, but not confirmed: {'; '.join(why)}. Nothing was changed; `watch` guards the period")
            else:
                self.note(f"not Active, it is taken back: {'; '.join(why)}")
                self.stop("not-active")
            return 2

    def watch(self):
        """Look; ask whether the watchdog could take away a permission that is there; then beat: twice in every decision
        interval. Once an hour, and for every new permission, the proof. What cannot be read or answered is no violation and no
        heartbeat, for three intervals at most; a proof that cannot be made is none either, for two hours. When the watchdog
        is not armed any more, whoever ended the period, this finishes the way back to 12 pods too, however long it takes."""
        interval = self.r["decision_interval_seconds"]
        clean = proved = due = sign = self.mono()
        nonce = stamp = known = None
        while True:
            began, s, why = self.mono(), self.look(), []
            unread, uid = s["unread"], uid_of(s.get("binding"))
            if "trigger" in s and "binding" in s:
                (state, word), self.own = holder(s["trigger"]), self.own or uid_of(s["trigger"])
                if nonce is None and uid is None and state in ("absent", "unarmed"):
                    self.note(f"nothing to watch: the watchdog is {state} {word}, and there is no permission")
                    return 1 if state == "unarmed" else 0
                if nonce is None and state == "armed":        # `arm` may have made its objects during this very look,
                    nonce = word                              # which reads them first
                    continue
                nonce = nonce or word
                if (state, word) != ("armed", nonce):
                    why.append(f"the watchdog is not armed any more: {state} {word}")
            if not unread and W.renew_stamp(s["trigger"]) != stamp:
                stamp, sign = W.renew_stamp(s["trigger"]), self.mono()
            silent = not unread and self.mono() - sign > STALE * interval     # one stamp in two answered looks so far apart
            why += self.wrong(s) + ["the watchdog shows no sign of life"] * silent + \
                ["nothing was proven for two hours"] * (self.mono() - proved > 2 * PROOF_EVERY_S)
            if not why and not unread:
                try:
                    why = self.not_the_watchdog(s) + self.cannot_take(s["binding"]) if uid else []
                    if not why:
                        self.beat(s["heartbeat"])
                    clean = self.mono()                       # an outage that ends the proof begins after this
                    if not why and (clean >= due or uid not in (None, known)):
                        # The next beat comes after the proof and one more look, before the watchdog loses its patience.
                        limit = min(2 * interval, (STALE - 0.5) * interval - (clean - began))
                        known, v, due = uid, self.proof(uid, limit), self.mono() + AGAIN_S
                        after = uid_of(self.get("RoleBinding", T.PERMISSION, self.ns))
                        if v["verdict"] != "unproven" and after == uid:     # else granted, or gone, while it was asked
                            # Without a permission the watchdog is asked for only now: `arm` may have waited for its pod.
                            why = v["refused"] or ([] if uid else self.not_the_watchdog(s))
                            proved, due = self.mono(), self.mono() + PROOF_EVERY_S
                except C.ApiError as e:
                    unread = [str(e)]
            clean = clean if unread else self.mono()
            if not why and self.mono() - clean > STALE * interval:
                why = [f"no clean look for {STALE} decision intervals: {'; '.join(unread)}"]
            if why:
                self.note("THE PERIOD ENDS:\n  " + "\n  ".join(why))
                try:
                    self.stop("watch-" + why[0])
                    self.settle()
                except Over as e:
                    self.note(f"{e}. What this `watch` has guarded is over, and it writes nothing more")
                return 3
            if unread:
                self.note(f"not a clean look: {'; '.join(unread)}")
            self.sleep(LOOK_S if unread else max(0, began + interval / 2 - self.mono()))

    def settle(self):
        """The last of `watch`: the target at rest, for as long as that takes, because nobody reads the last line of a unit."""
        told = None
        while True:
            try:
                self.known()
                self.recommend()
                self.restore()
                return
            except Exception as e:                            # whatever it is: it is tried again
                if str(e) != told:
                    told = str(e)
                    self.note(f"the target is not at rest yet, `watch` goes on: {e}")
            self.sleep(SIGN_S)

    def beat(self, lease):
        """The one write that is not on record: spec.renewTime of the heartbeat Lease as it was just read. It advances
        also when this host's clock was set back: the watchdog counts nothing else."""
        if lease is None:
            raise C.ApiError("the heartbeat Lease is gone")
        last = W.renew_stamp(lease)
        now = max(self.now(), last.timestamp() + 0.001 if last else 0)
        self.api.replace(X.path("Lease", self.ctl, self.n["heartbeat"]),
                         dict(lease, spec=dict(lease.get("spec") or {}, renewTime=W.micro_time(now))))

    # --- the way back ---

    def trip(self, reason):
        """Write triggered:<reason> into the watchdog's Lease, unless it reads triggered or is not there. The next pass tries
        again when the watchdog renewed it in that moment."""
        lease = self.get("Lease", self.n["trigger"], self.ctl)
        if holder(lease)[0] not in ("absent", "triggered"):
            self.write("replace", "Lease", self.n["trigger"], self.ctl, dict(lease, spec=dict(
                lease.get("spec") or {}, holderIdentity=f"triggered:{reason}", acquireTime=W.micro_time(self.now()))))

    def take(self, kind):
        """Delete one of the two objects of the permission. What was there, if it was."""
        live = self.erase(kind, T.PERMISSION, self.ns)
        held = live and live["metadata"].get("finalizers")
        (self.kept.add if held else self.kept.discard)(kind)
        stays = f", but stays for as long as it has the finalizers {held}" * bool(held)
        return [f"the {kind} was there and is deleted{stays}"] if live else None

    def recommend(self):
        """Recommend. `watch` does it only for the recorded autoscaler: another one of that name is a person's decision."""
        t, uid = self.r["target"], self.r["target"]["autoscaler_uid"] if self.command == "watch" else None
        if uid in (None, uid_of(self.get("PredictiveAutoscaler", t["name"], self.ns))):
            self.set_field("PredictiveAutoscaler", t["name"], "mode", "Recommend", uid)

    def restore(self):
        """The reviewed count, unless the target is another Deployment now: then it is a person's decision. A write that the
        operator sent earlier does no harm: it carries the resourceVersion that it was computed from."""
        t = self.r["target"]
        if uid_of(self.get("Deployment", t["name"], self.ns)) == t["uid"]:
            self.set_field("Deployment", t["name"], "replicas", self.r["count"], t["uid"])

    def revoke(self, reason):
        """One pass of `stop`: (why the permission is not gone for good yet, what else is not at rest). A step that fails
        holds up no other. What it has found counts when the recorded cluster answers before it and after it."""
        def tried(what, step, *args):
            try:
                return step(*args) or []
            except Exception as e:                            # nothing that goes wrong here ends the attempts
                return [f"{what}: {e}"]
        row = tried("no answer", self.known)
        if row:
            return row, []
        row = tried("the watchdog is not triggered yet", self.trip, reason)
        binding = tried("the RoleBinding may be there", self.take, "RoleBinding")
        role = tried("the Role may be there", self.take, "Role")
        rest = tried("the mode is not Recommend yet", self.recommend) + \
            tried(f"the count is not {self.r['count']} yet", self.restore)
        after = tried("no answer", self.known)
        return row + after + (binding + role or ["the permission is absent"] * bool(row and not after)), rest

    def stop(self, reason="stop"):
        """The one way the permission ends. Every pass: trigger the watchdog; delete the binding, and its Role as well: a
        binding that a sleeping `grant` still sends then permits nothing; and put the target at rest, Recommend and the
        reviewed count, so that its traffic is served whatever comes next. What counts is an unbroken row of answered
        looks that all find the permission gone and the watchdog triggered. After the drain interval of that comes the
        proof, and one last look. The interval is the longest that was verified since the command began. When none was
        verified since the row began, ten minutes pass at least, and nothing is claimed."""
        reason = re.sub(r"[^A-Za-z0-9.-]+", "-", reason).strip("-")[:60] or "stop"
        began, since, longest, sure, k = self.mono(), None, 0, False, self.r["kubeconfig"]
        while True:
            row, rest = self.revoke(reason)
            since = None if row else self.mono() if since is None else since
            if since is None:
                sure = False                                  # whoever answers now may let in what comes from now on
                self.note("; ".join(row + rest))
            else:
                gone, (verified, why) = self.mono() - since, self.drain()
                longest, sure = max(longest, verified or 0), sure or bool(verified)
                need = longest if sure else max(longest, UNVERIFIED_S)
                self.note("; ".join([f"the permission is absent for {gone:.0f} of {need:.0f} s ({why})", *rest]))
                if gone >= need:
                    asked, v, seen = self.mono(), self.proof(), C.utc_now(self.now)
                    row, rest = self.revoke(reason)
                    if row or self.mono() - asked > PROOF_S + CALL_S:       # there again; or this process was asleep
                        since, sure = None, False
                    elif v["verdict"] == "pass" and not sure:
                        break
                    elif v["verdict"] == "pass":
                        self.note("; ".join([f"PERMISSION REVOKED, and proven at {seen} in {k['context']}: the operator may "
                                             "not write a replica count", *rest]) + f"\n{NEXT}")
                        return 2 if rest else 0
                    elif v["verdict"] == "refused":
                        can = any(w.startswith("the authorizer") for w in v["refused"])
                        self.note("; ".join([
                            "NOT REVOKED: this program's permission is gone, but the bindings named above let the operator "
                            "write. Remove them, then type `back`" if can else
                            "NOT PROVEN: this program's permission is gone, but the operator has the rights named above, which "
                            f"nobody reviewed. Remove them, or review them into {self.r['operator_rules']['path']} and its "
                            f"sha256 into {self.r['file']}, then type `back`", *rest]))
                        return 2
            # A row that runs is not cut off, and `watch` goes on until something answers: nobody reads its last line.
            if self.mono() - began >= STOP_S and (self.command != "watch" if since is None else gone >= need):
                break
            self.sleep(LOOK_S)
        if since is None:
            hand = [f"patch {kind.lower()} {T.PERMISSION} --type=merge -p '{{\"metadata\":{{\"finalizers\":null}}}}'"
                    for kind in sorted(self.kept)] or [f"delete rolebinding {T.PERMISSION}"]
            text = f"the permission may be there ({'; '.join(row)}). Type `stop` again, or by hand: kubectl --kubeconfig " \
                   f"{k['path']} --context {k['context']} -n {self.ns} {', and the same with '.join(hand)}"
        else:
            unclear = [] if v["verdict"] == "pass" else ["the proof has no clear answer (above)"]
            unclear += [] if sure else [f"how long an API server keeps a write that it has let in is {why}"]
            text = f"the permission is absent, but {' and '.join(unclear)}. " + (
                "Type `stop` again" if sure else "Put that right, or review the facts of today into `apiserver` of "
                f"{self.r['file']}, then type `{'stop' if self.command == 'stop' else 'back'}`")
        self.note(f"UNRESOLVED after {(self.mono() - began) // 60:.0f} minutes: {text}")
        return 2

    def back(self):
        """`stop`, and then the guard is put away: when the reviewed count serves, and only if the permission stays absent
        in every look."""
        t, want = self.r["target"], self.r["count"]

        def absent():
            if self.get("RoleBinding", T.PERMISSION, self.ns) is not None:
                raise C.StagingError("the permission is there again")
            return True

        def served():
            dep = self.get("Deployment", t["name"], self.ns)
            return absent() and (uid_of(dep) != t["uid"] or serving(dep, want))

        def confirmed():
            pa = self.get("PredictiveAutoscaler", t["name"], self.ns)
            return absent() and (pa is None or confirms(pa, "Recommend"))

        def nothing():
            """All of it once more, between two answers of the recorded cluster: another one may have said that it is gone."""
            seen.update(self.look())
            self.same_cluster()
            if seen["unread"]:
                raise C.ApiError("\n  ".join(seen["unread"]))
            return [f"{what} is still there" for what in self.left(seen) + [f"the {k}" for k in ("binding", "role") if seen[k]]]
        seen = {}
        with self.alone():
            if self.stop("back"):
                raise C.StagingError("the watchdog stays until what is named above is done")
            self.note(f"waiting for {want} serving pods, {COUNT_S // 60} minutes at most")
            if not self.until(COUNT_S, served):
                raise C.StagingError(f"not every one of the {want} pods serves")
            if not self.until(SETTLE * self.r["decision_interval_seconds"], confirmed):
                self.note("the operator does not confirm Recommend. It cannot write, so the way back goes on")
            absent()
            for o in reversed(self.guard()):
                if not self.until(60, lambda: self.erase(*ref(o)) is None, every=1):
                    raise C.StagingError(f"{o['kind']}/{o['metadata']['name']} could not be deleted")
            absent()
            self.refuse(self.problems(nothing))
            dep = seen["target"]
            with contextlib.suppress(FileNotFoundError):
                os.unlink(self.r["file"].removesuffix(".armed") + ".armed")
            self.note(f"BACK: Recommend, no permission, and no watchdog of {self.r['activation']} in "
                      f"{self.r['kubeconfig']['context']}; " + (
                          f"{t['name']} has {dep['spec'].get('replicas')} replicas" if uid_of(dep) == t["uid"] else
                          f"{t['name']} is gone or was replaced: its count is a person's decision"))
            self.refuse(self.foreign())                       # this record was not that of the period that is open there
        return 0


def main(argv=None, api=Api, **clocks):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--record", required=True)
    sub = ap.add_subparsers(dest="command", required=True)
    for name in ("status", "arm", "watch", "grant", "activate", "back"):
        sub.add_parser(name)
    sub.add_parser("stop").add_argument("--reason", default="stop")
    args = vars(ap.parse_args(argv))
    path, command = os.path.abspath(args.pop("record")), args.pop("command")
    try:
        record, sha = load(path, command)
        a = Active(record, api(record["kubeconfig"]), command, **clocks)
    except (C.StagingError, ValueError) as e:
        tell(f"REFUSED, nothing was changed: {e}" + f"\nBy hand, which ends the period: {BY_HAND}" * (command == "stop"))
        return 1
    a.note(f"{command}: record {record['file']} sha256 {sha}, cluster {record['kubeconfig']['context']}")
    return a.run(**args)


if __name__ == "__main__":
    status = main()
    try:
        sys.stdout.flush()
    except OSError:                                           # nobody reads it, or a full disk: Python would exit with 120
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
    sys.exit(status)
