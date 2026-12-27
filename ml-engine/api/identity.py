"""Resolve a forecast request to the PredictiveAutoscaler's compiled query (metric contract requests-per-second/v1).

The operator sends a reference (autoscaler namespace/name, UID, generation, target UID, query hash, contract), never a
query. This module reads the PredictiveAutoscaler and its target, a Deployment or an Argo Rollout, straight from the
Kubernetes API (no cache, the service account's token re-read on every call) and accepts the request only when everything
agrees:
  generation: request == metadata.generation == status.metricSource.observedGeneration;
  UID: request == PA; target UID: request == status == the live target;
  hash: request == status == sha256(status query); contract: the supported one everywhere;
  target: the PA's spec target, in the PA's namespace (the request's application/namespace must name it).
A resolved incompatibility (including a PA or target that does not exist) is ProvenanceRefused (HTTP 422); a lookup
that could not be completed (transport, timeout, 401/403, 5xx, an unusable CA file) is LookupFailed (HTTP 503).

"Does not exist" is only the API server's own answer about that object: HTTP 404 with a Status of reason NotFound whose
details name the requested object, resource and group. Any other 404 (an API path that is not served, e.g. the CRD is
not installed; a proxy's or load balancer's page; a malformed body; a Status about another object) says nothing about
the object and is LookupFailed.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import ssl
from dataclasses import dataclass
from typing import Callable, FrozenSet, Optional

from data.bounded_http import BodyTooLarge, TransportFailure, bounded_get

CONTRACT = "requests-per-second/v1"
API_GROUP = "autoscaling.devkuban.com"
API_VERSION = "v1alpha1"
SA_DIR = "/var/run/secrets/kubernetes.io/serviceaccount"
DEADLINE_S = 8.0               # the whole exchange, headers and body
MAX_RESPONSE_BYTES = 1 << 20   # one object

_DNS_LABEL = re.compile(r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
_DNS_SUBDOMAIN = re.compile(r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
# The kinds that an autoscaler may name as its target (the CRD's rule on spec.scaleTargetRef), with their resources.
_TARGETS = {("apps/v1", "Deployment"): "deployments", ("argoproj.io/v1alpha1", "Rollout"): "rollouts"}
# The object paths this module can prove absent: a namespaced object of a named API group, or a core namespace.
_GROUP_OBJECT = re.compile(r"/apis/(?P<group>[^/]+)/[^/]+/namespaces/[^/]+/(?P<resource>[^/]+)/(?P<name>[^/]+)")
_CORE_NAMESPACE = re.compile(r"/api/v1/(?P<resource>namespaces)/(?P<name>[^/]+)")


def definite_not_found(path: str, body) -> bool:
    """Whether a 404's body is the API server's NotFound Status for exactly the object `path` names."""
    m = _GROUP_OBJECT.fullmatch(path) or _CORE_NAMESPACE.fullmatch(path)
    if m is None:
        return False
    try:
        st = json.loads(body)
    except (ValueError, TypeError):
        return False
    if not isinstance(st, dict) or (st.get("kind"), st.get("status"), st.get("reason")) != \
            ("Status", "Failure", "NotFound") or st.get("code") != 404:
        return False
    details = st.get("details")
    if not isinstance(details, dict):
        return False
    want = m.groupdict()
    return (details.get("name"), details.get("kind"), details.get("group") or "") == \
        (want["name"], want["resource"], want.get("group") or "")


AUTOSCALER_NAMESPACE_NOT_WATCHED = "the autoscaler's namespace is not watched by this installation"
TARGET_NAMESPACE_NOT_WATCHED = "the target's namespace is not watched by this installation"


class WatchConfigError(ValueError):
    """WATCH_NAMESPACES is set to something that is not a list of namespace names. Never read as "unrestricted"."""


@dataclass(frozen=True)
class WatchPolicy:
    """The namespaces this installation serves forecasts for. namespaces None: cluster-wide, no restriction (the
    operator's own meaning of an unset WATCH_NAMESPACES). A set: only autoscalers and targets in those namespaces."""
    namespaces: Optional[FrozenSet[str]]

    def __post_init__(self):
        ns = self.namespaces
        if ns is not None and (not isinstance(ns, frozenset) or not ns or not all(valid_namespace(n) for n in ns)):
            raise WatchConfigError("a restricted watch policy needs a non-empty frozenset of namespace names")

    @property
    def restricted(self) -> bool:
        return self.namespaces is not None

    def allows(self, namespace) -> bool:
        return self.namespaces is None or (isinstance(namespace, str) and namespace in self.namespaces)

    def describe(self) -> str:
        return "cluster-wide (every namespace)" if self.namespaces is None else \
            "restricted to " + ", ".join(sorted(self.namespaces))


CLUSTER_WIDE = WatchPolicy(None)


def parse_watch_namespaces(raw) -> WatchPolicy:
    """WATCH_NAMESPACES as the chart gives it to the operator (operator.watchNamespaces, comma separated). Unset or
    blank: cluster-wide, as for the operator. Anything else must be a list of valid namespace names: an empty entry or
    a malformed name is WatchConfigError, so a typing mistake stops the service instead of serving every namespace."""
    if raw is None:
        return CLUSTER_WIDE
    if not isinstance(raw, str):
        raise WatchConfigError("WATCH_NAMESPACES is not text")
    if raw.strip() == "":
        return CLUSTER_WIDE
    names = [n.strip() for n in raw.split(",")]
    bad = sorted({n for n in names if not valid_namespace(n)})
    if bad:
        raise WatchConfigError(f"WATCH_NAMESPACES has {len(bad)} entr{'y' if len(bad) == 1 else 'ies'} that "
                               f"{'is' if len(bad) == 1 else 'are'} not a namespace name (an empty entry counts)")
    return WatchPolicy(frozenset(names))


class ProvenanceRefused(Exception):
    """The request does not match the autoscaler's current compiled query (HTTP 422)."""


class AutoscalerNotFound(ProvenanceRefused):
    """The Kubernetes API answered a definite 404 for the PredictiveAutoscaler itself: it does not exist. Never raised
    for a lookup that could not be completed (that is LookupFailed)."""

    def __init__(self, namespace: str, name: str):
        super().__init__(f"PredictiveAutoscaler {namespace}/{name} not found")
        self.namespace, self.name = namespace, name


class LookupFailed(Exception):
    """The autoscaler or its target could not be read (HTTP 503)."""


@dataclass(frozen=True)
class ResolvedSignal:
    namespace: str          # the target's namespace (= the autoscaler's)
    name: str               # the target
    metric: str             # "requests"
    query: str
    sha256: str
    contract: str
    autoscaler_uid: str
    target_uid: str
    generation: int


def valid_namespace(v) -> bool:
    return isinstance(v, str) and len(v) <= 63 and bool(_DNS_LABEL.match(v))


def valid_name(v) -> bool:
    return isinstance(v, str) and len(v) <= 253 and bool(_DNS_SUBDOMAIN.match(v))


def api_server() -> str:
    """The Kubernetes API's URL from the pod's environment; "" outside a cluster. A cluster with IPv6 gives the bare address (fd00::1), and a URL needs
    brackets around it."""
    host, port = os.getenv("KUBERNETES_SERVICE_HOST", ""), os.getenv("KUBERNETES_SERVICE_PORT", "443")
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    return f"https://{host}:{port}" if host else ""


class KubeReader:
    """GET JSON objects from the Kubernetes API with the pod's service account (bounded exchange). None only for the
    API server's NotFound about the requested object itself (definite_not_found); any other 404 is LookupFailed."""

    def __init__(self, host: Optional[str] = None, sa_dir: str = SA_DIR, fetch: Callable = bounded_get):
        self.host, self.sa_dir, self.fetch = (api_server() if host is None else host).rstrip("/"), sa_dir, fetch

    def get(self, path: str) -> Optional[dict]:
        if not self.host:
            raise LookupFailed("not running in a cluster (KUBERNETES_SERVICE_HOST unset)")
        try:
            with open(os.path.join(self.sa_dir, "token")) as fh:  # re-read: projected tokens rotate
                token = fh.read().strip()
        except OSError as e:
            raise LookupFailed(f"service account token unreadable: {e}") from e
        ca = os.path.join(self.sa_dir, "ca.crt")
        try:
            ctx = ssl.create_default_context(cafile=ca) if os.path.exists(ca) else ssl.create_default_context()
        except OSError as e:                                     # unreadable, or not a certificate (ssl.SSLError)
            raise LookupFailed(f"service account CA unusable: {e}") from e
        try:
            status, body = self.fetch(f"{self.host}{path}", headers={"Authorization": f"Bearer {token}"},
                                      deadline_s=DEADLINE_S, max_bytes=MAX_RESPONSE_BYTES, ssl_context=ctx)
        except (TransportFailure, BodyTooLarge) as e:
            raise LookupFailed(f"Kubernetes API read failed: {e}") from e
        if status == 404:
            if definite_not_found(path, body):
                return None
            raise LookupFailed(f"Kubernetes API answered HTTP 404 for {path} without a NotFound status naming that "
                               "object (the API path may not be served)")
        if status != 200:
            raise LookupFailed(f"Kubernetes API answered HTTP {status} for {path}")
        try:
            obj = json.loads(body)
        except ValueError as e:
            raise LookupFailed(f"Kubernetes API answer is not JSON: {e}") from e
        if not isinstance(obj, dict):
            raise LookupFailed("Kubernetes API answer is not an object")
        return obj


def _obj(parent, field: str) -> dict:
    """A nested object, or {} when absent; anything else in its place is a malformed object (refused)."""
    v = parent.get(field) if isinstance(parent, dict) else None
    if v is None:
        return {}
    if not isinstance(v, dict):
        raise ProvenanceRefused(f"malformed object: {field} is not an object")
    return v


def _require(request: dict, field: str, check: Callable[[object], bool], what: str):
    v = request.get(field)
    if not check(v):
        raise ProvenanceRefused(f"{field} missing or malformed ({what} required)")
    return v


def resolve_autoscaler(reader: KubeReader, pa_ns: str, pa_name: str) -> ResolvedSignal:
    """The compiled query of a PredictiveAutoscaler and its live target, when the object is self-consistent:
    status.metricSource compiled for the current generation, its hash = sha256(query), the supported contract, the
    target in the autoscaler's namespace and the live target's UID = the compiled targetUID. Used by the forecasting
    service (with a request to compare) and by the trainer (TRAINING_TARGET)."""
    if not (valid_namespace(pa_ns) and valid_name(pa_name)):
        raise ProvenanceRefused(f"malformed autoscaler reference {pa_ns!r}/{pa_name!r}")
    pa = reader.get(f"/apis/{API_GROUP}/{API_VERSION}/namespaces/{pa_ns}/predictiveautoscalers/{pa_name}")
    if pa is None:
        raise AutoscalerNotFound(pa_ns, pa_name)
    meta, spec, status = _obj(pa, "metadata"), _obj(pa, "spec"), _obj(pa, "status")
    uid, generation = meta.get("uid"), meta.get("generation")
    if not isinstance(uid, str) or not uid or not isinstance(generation, int) or isinstance(generation, bool):
        raise ProvenanceRefused("the autoscaler has no UID or generation")
    ms = status.get("metricSource")
    if not isinstance(ms, dict):
        raise ProvenanceRefused("the autoscaler has no compiled metric source")
    if ms.get("observedGeneration") != generation:
        raise ProvenanceRefused(f"the compiled metric source is from generation {ms.get('observedGeneration')}, "
                                f"the object is at {generation}")
    query, sha = ms.get("query"), ms.get("sha256")
    if not isinstance(query, str) or not query or not isinstance(sha, str):
        raise ProvenanceRefused("the compiled metric source is incomplete")
    if hashlib.sha256(query.encode("utf-8")).hexdigest() != sha:
        raise ProvenanceRefused("the compiled query does not match its hash")
    if ms.get("contract") != CONTRACT:
        raise ProvenanceRefused(f"compiled contract {ms.get('contract')!r} is not {CONTRACT!r}")
    api, kind, target = "apps/v1", "Deployment", _obj(spec, "targetDeployment")
    t_ns = target.get("namespace") or pa_ns
    if spec.get("scaleTargetRef") is not None:                   # in place of targetDeployment, without a namespace
        target, t_ns = _obj(spec, "scaleTargetRef"), pa_ns
        api, kind = target.get("apiVersion"), target.get("kind")
    resource = next((r for named, r in _TARGETS.items() if named == (api, kind)), None)
    if resource is None:
        raise ProvenanceRefused(f"the autoscaler's target ({api!r}, {kind!r}) is neither a Deployment nor an Argo Rollout")
    t_name = target.get("name")
    if t_ns != pa_ns:
        raise ProvenanceRefused("the target must be in the autoscaler's namespace")
    if not valid_name(t_name):
        raise ProvenanceRefused("the autoscaler's target name is malformed")
    live = reader.get(f"/apis/{api}/namespaces/{t_ns}/{resource}/{t_name}")
    if live is None:
        raise ProvenanceRefused(f"target {kind} {t_ns}/{t_name} not found")
    live_uid = _obj(live, "metadata").get("uid")
    if not isinstance(live_uid, str) or not live_uid:
        raise ProvenanceRefused(f"the target {kind} has no UID")
    if ms.get("targetUID") != live_uid:
        raise ProvenanceRefused(f"the target {kind} was replaced (UID differs from the compiled one)")
    return ResolvedSignal(namespace=t_ns, name=t_name, metric="requests", query=query, sha256=sha, contract=CONTRACT,
                          autoscaler_uid=uid, target_uid=live_uid, generation=generation)


def resolve_signal(request: dict, reader: KubeReader, watch: WatchPolicy) -> ResolvedSignal:
    """Validate a forecast request's reference against the live objects and return the compiled query to use.

    watch is required (no default): every forecast path states the installation's namespace policy. Under a restricted
    policy the autoscaler's namespace and the request's target namespace are checked BEFORE any read of the Kubernetes
    API, so a request for a namespace this installation does not serve costs no lookup and learns nothing about what
    exists there. The live identity checks below are unchanged."""
    if not isinstance(watch, WatchPolicy):
        raise TypeError("resolve_signal needs the installation's WatchPolicy")
    if not isinstance(request, dict):
        raise ProvenanceRefused("the request is not an object")
    pa_ns = _require(request, "autoscaler_namespace", valid_namespace, "a namespace")
    if not watch.allows(pa_ns):
        raise ProvenanceRefused(AUTOSCALER_NAMESPACE_NOT_WATCHED)
    if watch.restricted and "namespace" in request and not watch.allows(request["namespace"]):
        raise ProvenanceRefused(TARGET_NAMESPACE_NOT_WATCHED)
    pa_name = _require(request, "autoscaler_name", valid_name, "a name")
    req_uid = _require(request, "autoscaler_uid", lambda v: isinstance(v, str) and v != "", "the autoscaler UID")
    req_gen = _require(request, "autoscaler_generation",
                       lambda v: isinstance(v, int) and not isinstance(v, bool) and v > 0, "a positive generation")
    req_target_uid = _require(request, "target_uid", lambda v: isinstance(v, str) and v != "", "the target UID")
    req_sha = _require(request, "metric_query_sha256", lambda v: isinstance(v, str) and bool(_SHA256.match(v)),
                       "a sha256")
    if request.get("contract") != CONTRACT:
        raise ProvenanceRefused(f"contract {request.get('contract')!r} is not {CONTRACT!r}")
    if request.get("metric_type", "requests") != "requests":
        raise ProvenanceRefused("metric_type must be 'requests'")
    sig = resolve_autoscaler(reader, pa_ns, pa_name)
    if sig.autoscaler_uid != req_uid:
        raise ProvenanceRefused("the autoscaler was replaced (UID differs)")
    if sig.generation != req_gen:
        raise ProvenanceRefused(f"generation mismatch (request {req_gen}, object and compiled {sig.generation})")
    if sig.sha256 != req_sha:
        raise ProvenanceRefused("query hash mismatch")
    if sig.target_uid != req_target_uid:
        raise ProvenanceRefused("the target was replaced (UID differs from the request)")
    if request.get("application") != sig.name or request.get("namespace", sig.namespace) != sig.namespace:
        raise ProvenanceRefused("application/namespace do not name the autoscaler's target")
    return sig
