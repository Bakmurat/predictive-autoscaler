"""How the forecasting service and the trainer reach the metrics store: credentials, a private CA and plain headers.

store_get is the one way this code reads the store. The operator follows the same rules with the same messages
(k8s-operator/controllers/metrics_store.go; testdata/metrics-store-parity.json there holds both to them). Configuration
(environment, set by the chart from prometheus.auth, prometheus.caSecret and prometheus.headers):
  - PROMETHEUS_AUTH_DIR: a mounted Secret with the key token (sent as "Authorization: Bearer"), or the keys username and
    password (basic authentication). The files are read for every request, because the kubelet replaces them when the
    Secret changes. Anything but one usable credential sends no request at all;
  - PROMETHEUS_CA_FILE: the CA of an https store, read for every request too. The system roots are then not trusted;
  - PROMETHEUS_HEADERS: a JSON object of plain request headers, such as a tenant ID.
Redirects are never followed (bounded_get does not know them), so nothing is sent to another address. User information
in the URL is refused: it was never sent, and the URL is shown in logs. No credential or header value is ever part of an
error; http.client would quote a value it cannot send, so every value is checked here first.

Nor is anything that came back: the store, or a proxy in front of it, may give the request's headers back at any place of
its answer. A failed exchange is named by its class (data.bounded_http), and whoever reads an answer describes what is wrong
with it in words of its own, with the HTTP status and with counts: never a sample, a time, a field or a parser's text.
"""

from __future__ import annotations

import base64
import http
import json
import os
import re
import ssl
from typing import Dict, Optional, Tuple

from data.bounded_http import TransportFailure, UnknownAuthority, bounded_get

MAX_CREDENTIAL_BYTES = 16 << 10     # one key of the Secret (servers commonly refuse request headers of 8 to 16 KiB)
MAX_HEADER_VALUE = 1024

_TOKEN = re.compile(rb"[\x21-\x7e]+")
_BASIC = re.compile(rb"[^\x00-\x1f\x7f]+")
_HEADER_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
_HEADER_VALUE = re.compile(r"[\x21-\x7e]([\x20-\x7e]*[\x21-\x7e])?")
# Headers that carry credentials (the Secret's job) or that HTTP itself sets.
_RESERVED = re.compile(r"authorization|cookie|proxy-.*|host|content-.*|connection|transfer-encoding|accept-encoding|te|"
                       r"trailer|upgrade|expect", re.I)


class StoreNotUsable(TransportFailure):
    """The configured access to the metrics store cannot be used: no request was sent."""

    def __init__(self, reason: str):
        super().__init__(f"metrics store client not usable: {reason}")


def store_get(url: str, *, deadline_s: float, max_bytes: int) -> Tuple[int, bytes]:
    """bounded_get with the credentials, headers and CA as they are configured now."""
    if "@" in url:                  # the query itself is encoded, so an @ comes from PROMETHEUS_URL
        raise StoreNotUsable("prometheus.url holds user information (an @); put the credentials in the Secret of "
                             "prometheus.auth.existingSecret")
    try:
        return bounded_get(url, headers=_headers(), deadline_s=deadline_s, max_bytes=max_bytes, ssl_context=_ca_context(url))
    except UnknownAuthority as e:
        raise UnknownAuthority(f"{e} (check prometheus.caSecret)") from None


def status_problem(status: int) -> str:
    """A status that is not an answer, as a message: 401 and 403 name what to check."""
    if status in (401, 403):
        return (f"the metrics store refused access (HTTP {status} {http.HTTPStatus(status).phrase}); check the credentials "
                "(chart value prometheus.auth.existingSecret) and, if the store has tenants, the tenant header "
                "(prometheus.headers)")
    return f"metrics backend answered HTTP {status}"


def shown_url(url: str) -> str:
    """The store's URL for a log line: without user information (all but the scheme up to the last @)."""
    return re.sub(r"^([a-z]+://)?.*@", r"\1", url, flags=re.I | re.S)


def _headers() -> Dict[str, str]:
    out: Dict[str, str] = {}
    raw = os.environ.get("PROMETHEUS_HEADERS")
    if raw:
        try:
            plain = json.loads(raw)
        except ValueError:
            plain = None
        if not isinstance(plain, dict) or not all(isinstance(v, str) for v in plain.values()):
            raise StoreNotUsable("prometheus.headers is not a map of text values")
        for name, value in sorted(plain.items()):
            if not _HEADER_NAME.fullmatch(name) or _RESERVED.fullmatch(name):
                raise StoreNotUsable("prometheus.headers has a name that is not a header name, or one it may not set "
                                     "(such as Authorization, Cookie, Host or Content-*)")
            if len(value) > MAX_HEADER_VALUE or not _HEADER_VALUE.fullmatch(value):
                raise StoreNotUsable(f"the value of {name} in prometheus.headers is empty, too long or not printable "
                                     "ASCII")
            if name.lower() in (n.lower() for n in out):
                raise StoreNotUsable("prometheus.headers names a header twice (header names ignore case)")
            out[name] = value
    auth_dir = os.environ.get("PROMETHEUS_AUTH_DIR")
    if auth_dir:
        out["Authorization"] = _authorization(auth_dir)
    return out


def _authorization(auth_dir: str) -> str:
    """From the mounted Secret: a token, or a username and a password, never both kinds."""
    token = _credential(auth_dir, "token", _TOKEN, "holds a space or a character no token has (store the bare token, "
                                                   "without the word Bearer)")
    username = _credential(auth_dir, "username", _BASIC, "holds a control character")
    password = _credential(auth_dir, "password", _BASIC, "holds a control character")
    if token and (username or password):
        raise StoreNotUsable("the Secret of prometheus.auth.existingSecret has token and also username or password; "
                             "keep one kind")
    if token:
        return "Bearer " + token.decode("ascii")
    if not (username and password):
        raise StoreNotUsable("the Secret of prometheus.auth.existingSecret is missing or has neither token nor both "
                             "username and password")
    if b":" in username:
        raise _credential_not_usable("username", "holds a colon, which basic authentication cannot send")
    return "Basic " + base64.b64encode(username + b":" + password).decode("ascii")


def _credential_not_usable(key: str, why: str) -> StoreNotUsable:
    return StoreNotUsable(f"the key {key} in the Secret of prometheus.auth.existingSecret {why}")


def _credential(auth_dir: str, key: str, allowed: "re.Pattern[bytes]", otherwise: str) -> Optional[bytes]:
    """One key of the mounted Secret without its final line end (`echo` and editors add one); None only when the
    Secret has no such key."""
    try:
        with open(os.path.join(auth_dir, key), "rb") as fh:
            value = fh.read().rstrip(b"\r\n")
    except FileNotFoundError:
        return None
    except OSError:
        raise _credential_not_usable(key, "cannot be read") from None
    if not value:
        raise _credential_not_usable(key, "is empty")
    if len(value) > MAX_CREDENTIAL_BYTES:
        raise _credential_not_usable(key, f"is longer than {MAX_CREDENTIAL_BYTES} bytes")
    if b"\n" in value or b"\r" in value:
        raise _credential_not_usable(key, "has more than one line")
    if not allowed.fullmatch(value):
        raise _credential_not_usable(key, otherwise)
    return value


def _ca_context(url: str) -> Optional[ssl.SSLContext]:
    """A context that trusts the configured CA only; None without one (the system roots)."""
    ca = os.environ.get("PROMETHEUS_CA_FILE")
    if not ca:
        return None
    if not url.lower().startswith("https://"):
        raise StoreNotUsable("prometheus.caSecret is set, but prometheus.url is not https")
    try:
        ctx = ssl.create_default_context(cafile=ca)
    except ssl.SSLError:
        raise StoreNotUsable("the CA (key ca.crt in the Secret of prometheus.caSecret) holds no valid certificate") from None
    except OSError:
        raise StoreNotUsable("the CA (key ca.crt in the Secret of prometheus.caSecret) is missing or cannot be read") from None
    ctx.verify_flags |= ssl.VERIFY_X509_PARTIAL_CHAIN     # ca.crt may be an intermediate, as in the operator's client
    return ctx
