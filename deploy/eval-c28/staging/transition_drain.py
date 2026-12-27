#!/usr/bin/env python3
"""The drain interval of a revocation (TRANSITION-DESIGN draft 6, section 3, and its Amendment 1; used by `active.py stop`).
Pure: it judges objects that the caller read; it reads nothing itself.

After the permission is deleted, a write that the API server ADMITTED earlier can still complete. The longest such
request is bounded by the API server's own limit for a non-long-running request, `--request-timeout`. The drain
interval is that limit plus a margin, and "revoked" may be claimed only after it has elapsed. It is not any client's
timeout.

`verdict(...)` is verified only when ALL of this holds; anything else is unverified, with the reason:

- the control-plane node inventory (name and UID of each node) was established first and is not empty; exactly one
  kube-apiserver pod runs on each of those nodes and none anywhere else (an empty or incomplete selection proves
  nothing);
- every such pod is Running and not being deleted, and its kube-apiserver container is RUNNING and ready, from an image
  with a digest (imageID);
- the container is started DIRECTLY: `command[0]` is the kube-apiserver executable and the flags follow as separate
  arguments in `command` and `args`. A shell or any other wrapper, no command at all (the image's entrypoint is not
  known here), or any argument with a `$(VAR)` reference (Kubernetes expands those from the environment; this module
  does not) is an unknown invocation: the flag could be anywhere, so nothing is concluded from not seeing it;
- the flag is read in the two forms kube-apiserver (pflag) accepts for a long flag: `--request-timeout=1m0s` and
  `--request-timeout 1m0s`. A single-dash form, a value that is malformed, zero or negative, a flag given more than
  once, or a flag with a missing or unsupported value is refused, never guessed;
- every server agrees: all give the same value, or none gives the flag AND for each server's actual image DIGEST the
  reviewed record carries an attestation of that binary's default (seconds, version, reference). A version read from
  an image tag is not evidence about a binary. Some with and some without, or different values: unverified.

An unverified interval never holds the deletion up, and it never proves anything: the caller then goes on looking for ten
minutes and does not say "revoked".
"""
import math
import os
import re

FLAG = "request-timeout"
MARGIN_SECONDS = 30.0
CONTAINER = "kube-apiserver"
UNITS = {"h": 3600.0, "m": 60.0, "s": 1.0, "ms": 0.001}
DURATION_PART = re.compile(r"([0-9]+(?:\.[0-9]+)?|\.[0-9]+)(ms|h|m|s)")
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")


class Unverified(Exception):
    """Why the drain interval cannot be established."""


def parse_duration(text):
    """Seconds of a Go duration as kube-apiserver takes it ("1m0s", "90s", "1.5m", "2h"), strictly: the whole string
    must be a sequence of number+unit parts with the units h, m, s, ms; it must be finite and positive."""
    if not isinstance(text, str) or not text:
        raise Unverified("the request timeout has a missing or unsupported value")
    pos, total = 0, 0.0
    for m in DURATION_PART.finditer(text):
        if m.start() != pos:
            break
        total += float(m.group(1)) * UNITS[m.group(2)]
        pos = m.end()
    if pos != len(text):
        raise Unverified(f"the request timeout {text!r} is not a duration")
    if not math.isfinite(total) or total <= 0:
        raise Unverified(f"the request timeout {text!r} is not positive")
    return total


def invocation(container):
    """The complete argument list of a DIRECT kube-apiserver invocation: [executable, flag, ...]. Raises Unverified
    for anything else: no command (the image's entrypoint is unknown here), a wrapper, or lists that are not lists
    of strings."""
    parts = []
    for key in ("command", "args"):
        part = container.get(key)
        if part is None:
            part = []
        if not isinstance(part, list) or not all(isinstance(t, str) for t in part):
            raise Unverified(f"the kube-apiserver container's {key} is not a list of strings")
        parts.append(part)
    command, args = parts
    if not command:
        raise Unverified("the container has no command: the image's entrypoint and its arguments are not known here")
    if os.path.basename(command[0]) != CONTAINER or command[0].endswith("/"):
        raise Unverified(f"the container is not started directly as {CONTAINER} (it runs {command[0]!r}): "
                         "the flags of a wrapped invocation cannot be read")
    for token in command + args:
        # Kubernetes expands $(VAR) in command and args from the container's environment before the process starts.
        # What such a token becomes is not known here: it could BE the flag, or be part of its name or value. The
        # environment is not resolved by this module, so any token with the syntax (its escaped form included) makes
        # the invocation unknown.
        if "$(" in token:
            raise Unverified(f"the invocation contains an unexpanded variable reference ({token!r}): its effective "
                             "arguments are not known here")
    return command + args


def request_timeout(container):
    """The flag's value in seconds, or None when a direct invocation does not give the flag. Raises Unverified for an
    unknown invocation, a single-dash form, a repeated flag, or a missing or unsupported value."""
    tokens = invocation(container)[1:]
    values = []
    for i, token in enumerate(tokens):
        name, eq, value = token.partition("=")
        if name == f"-{FLAG}":
            raise Unverified("the request timeout is given in a single-dash form, which kube-apiserver does not accept")
        if name != f"--{FLAG}":
            continue
        if eq:
            values.append(value)
        elif i + 1 < len(tokens) and not tokens[i + 1].startswith("-"):
            values.append(tokens[i + 1])
        else:
            raise Unverified("the request timeout flag has a missing or unsupported value")
    if len(values) > 1:
        raise Unverified("the request timeout flag is given more than once")
    return parse_duration(values[0]) if values else None


def _text(value):
    return isinstance(value, str) and bool(value) and value == value.strip()


def _server(pod):
    """One kube-apiserver pod: {"node", "pod", "digest", "seconds" (None: the flag is not given)}, or Unverified."""
    meta, spec, status = pod.get("metadata") or {}, pod.get("spec") or {}, pod.get("status") or {}
    name = f"{meta.get('namespace')}/{meta.get('name')}"
    if not all(_text(x) for x in (meta.get("namespace"), meta.get("name"), spec.get("nodeName"), meta.get("uid"))):
        raise Unverified(f"{name} has no namespace, name, node or UID")
    if meta.get("deletionTimestamp") or status.get("phase") != "Running":
        raise Unverified(f"{name} is not Running")
    containers = [c for c in spec.get("containers") or [] if isinstance(c, dict) and c.get("name") == CONTAINER]
    if len(containers) != 1:
        raise Unverified(f"{name} does not have exactly one {CONTAINER} container")
    statuses = [s for s in status.get("containerStatuses") or [] if isinstance(s, dict) and s.get("name") == CONTAINER]
    if len(statuses) != 1:
        raise Unverified(f"{name}: the {CONTAINER} container has no single status")
    st = statuses[0]
    if st.get("ready") is not True or not isinstance(st.get("state"), dict) or not st["state"].get("running"):
        raise Unverified(f"{name}: the {CONTAINER} container is not running and ready")
    digest = DIGEST.search(st["imageID"]) if isinstance(st.get("imageID"), str) else None
    if not digest:
        raise Unverified(f"{name}: the {CONTAINER} container's image has no digest")
    try:
        seconds = request_timeout(containers[0])
    except Unverified as e:
        raise Unverified(f"{name}: {e}") from None
    return {"node": spec["nodeName"], "pod": name, "digest": digest.group(0), "seconds": seconds}


def _attested(server, attestations):
    """The reviewed default, in seconds, of this server's actual binary, or Unverified."""
    a = attestations.get(server["digest"]) if isinstance(attestations, dict) else None
    if not isinstance(a, dict):
        raise Unverified(f"{server['pod']}: the flag is absent and no default is attested for its image {server['digest']}")
    seconds = a.get("seconds")
    if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or not math.isfinite(seconds) or seconds <= 0 \
            or not _text(a.get("version")) or not _text(a.get("reference")):
        raise Unverified(f"{server['pod']}: the default attested for {server['digest']} is incomplete "
                         "(it needs positive seconds, the version and the reference it rests on)")
    return float(seconds)


def _nodes(control_plane_nodes):
    """The names of the control-plane nodes."""
    ok = isinstance(control_plane_nodes, (list, tuple)) and len(control_plane_nodes) > 0 and all(
        isinstance(n, dict) and set(n) == {"name", "uid"} and _text(n["name"]) and _text(n["uid"])
        for n in control_plane_nodes)
    if not ok or len({n["name"] for n in control_plane_nodes}) != len(control_plane_nodes) \
            or len({n["uid"] for n in control_plane_nodes}) != len(control_plane_nodes):
        raise Unverified("the control-plane node inventory is empty or malformed: nothing can be compared with it")
    return {n["name"] for n in control_plane_nodes}


def verdict(pods, control_plane_nodes, default_attestations, observed_at):
    """{"verified", "why", "seconds", "observed_at"}. pods: the kube-apiserver pods the caller selected;
    control_plane_nodes: [{"name", "uid"}] established FIRST; default_attestations: {"sha256:<image digest>": {"seconds",
    "version", "reference"}} from the reviewed record; observed_at: when the caller read the objects."""
    out = {"verified": False, "why": "", "seconds": None, "observed_at": observed_at}
    try:
        expected = _nodes(control_plane_nodes)
        if not isinstance(pods, list) or not pods:
            raise Unverified("no kube-apiserver pod was selected: an empty selection proves nothing")
        if not all(isinstance(p, dict) for p in pods):
            raise Unverified("a selected pod is not an object")
        servers = [_server(p) for p in pods]
        nodes = [s["node"] for s in servers]
        if len(nodes) != len(set(nodes)):
            raise Unverified("more than one kube-apiserver pod runs on one node")
        if set(nodes) != expected:
            missing, extra = sorted(expected - set(nodes)), sorted(set(nodes) - expected)
            raise Unverified(f"the kube-apiserver pods do not match the control-plane nodes "
                             f"(no pod on {missing}, pods outside the inventory on {extra})")
        given = {s["seconds"] for s in servers}
        if None in given:
            if given != {None}:
                raise Unverified("some API servers set the request timeout and some do not: conflicting")
            given = {_attested(s, default_attestations) for s in servers}
            if len(given) != 1:
                raise Unverified("the attested defaults of the API servers differ")
        if len(given) != 1:
            raise Unverified(f"the API servers give different request timeouts {sorted(given)}: conflicting")
        timeout = given.pop()
        out.update(verified=True, seconds=timeout + MARGIN_SECONDS,
                   why=f"request timeout {timeout:g} s on {len(servers)} API server(s), plus {MARGIN_SECONDS:g} s")
    except Unverified as e:
        out["why"] = str(e)
    return out
