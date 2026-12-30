"""Strict request-rate history for forecast contract v2: one signal's RPS on a parameterized grid, with receipt times.

The v1 reader (data.history) stays as it is: a fixed 600 s grid in req/min for the legacy service. This reader serves
v2 and differs where v2 needs it:
  - the grid Δ is a v2 cadence (contracts.ALLOWED_INTERVALS: 1..10 minute steps that divide a UTC day), and values
    stay in requests/second (no conversion);
  - the query is the autoscaler's compiled one, taken from a ResolvedSignal (api.identity): there is no parameter for a
    query string, another workload or caller-supplied samples;
  - only finalized samples are read: at wall time t the newest grid point is the watermark floor((t - settle)/Δ)*Δ, so
    the newest point may be settle + Δ old, and input older than settle + 2Δ is not fresh;
  - long windows (up to 28 days) are read in deterministic, contiguous, non-overlapping chunks of at most
    MAX_POINTS_PER_CHUNK points (below VictoriaMetrics' default per-series point limit). One deadline bounds the whole
    read, each chunk has a byte cap and all chunks share a total byte budget;
  - every observed point carries the time its chunk was received (receipt time, epoch ms), and gaps stay gaps: a chunk
    with no series at all is an all-missing chunk (older chunks may predate the workload), never interpolated.
Anything else in an answer (several series, partial answers, off-grid, duplicate or unordered times, points outside
the chunk, negative or non-finite values) refuses the whole read. The transport is the same bounded exchange as v1
(data.bounded_http) with the same outcome mapping: HistoryRefused (HTTP 422) or HistoryUnavailable (HTTP 503). As in v1
no error quotes the answer (data.metrics_store says why): a sample is named by its number in the answer.

RollingHistory gives the same grid without reading it again for every request: two requests one grid step apart differ
by one point. It keeps what it read, per UTC day, and no query of it asks for more than a day of points. It asks for:
  - each day it does not have, in one query, the newest first. A first read that runs into its deadline keeps the days
    it got and the next one goes on with the rest. Until all are there the history is unavailable, and the error
    says how many are. A day without a series is an answer: that day is there, and empty. A read that got not one
    day is not repeated for REST_FACTOR times as long as it took, or as the deadline when the store refused it: a query
    that never works must not keep the store busy. No request of the service does this itself (FirstReads);
  - the tail, in one query per new watermark (two after a pause of almost a day). It begins a little before the newest
    point asked for so far, because a sample can come later than the settlement time. The caller says for how long that
    still matters to it (overlap_s): for the service, as long as the sample counts as the truth of an issued window
    (forecasting.maturation);
  - a kept day once more, because of still later samples, corrections and backfills: REPEAT_S after it was last asked
    for whole, or GAP_REPEAT_S after that while a point is missing in it or all of them (a store that has lost sight of
    its old data for a minute answers without a series, too). What is missing before the first observation, on the day
    that has it, is no gap. No request waits for this: a request finds at most one day that is due, the one asked for
    longest ago, and repeat() reads it. If the store fails, the day stays as it is until its next turn; if `before` does
    (below), until the next request.
So a change of a point older than the overlap shows when its day is read again; everything else is as in a full read,
but for what the store does not have any more. Where an answer has nothing, a value that was received before stays: the one
that is kept here, or after a restart the one that `before` knows (for the service, its journal, which has the first value
that was received for a time: a correction that came later is lost with the store). A Prometheus without a volume begins at
nothing when its pod is replaced, many keep fewer days than a forecast can use, and two of them behind one address have different
gaps. What an answer has always counts. So a sample that is deleted in the store stays here, and the rates of another store,
which a wrong address named, fill the gaps of the right one, until the query is another one.
received_at_ms is when a point was first received with its present value. response_sha256 is over the bodies of all its
answers so far, in order (over the hash of a repeat's): it covers what this read received, and also a point that only a
later request journals.
"""

from __future__ import annotations

import concurrent.futures
import hashlib
import itertools
import json
import logging
import math
import sys
import threading
import time
import urllib.parse
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Dict, Iterable, List, Optional, Tuple

import numpy as np

from api.identity import CONTRACT, ResolvedSignal
from data.bounded_http import BodyTooLarge, TransportFailure
from data.history import HistoryRefused, HistoryUnavailable
from data.metrics_store import status_problem, store_get
from forecasting.contracts import ALLOWED_INTERVALS, MAX_HISTORY_DAYS

logger = logging.getLogger("forecasting.history")
DEFAULT_SETTLEMENT_S = 120
DEADLINE_S = 20.0                 # the whole read, every chunk included
MAX_CHUNK_BYTES = 8 << 20
MAX_TOTAL_BYTES = 32 << 20
MAX_POINTS_PER_CHUNK = 10_080     # 7 days at 1 minute; VictoriaMetrics refuses above 30,000 points per series
DAY = 86400
REPEAT_S = DAY                    # a kept day is read again this long after it was last asked for whole ...
GAP_REPEAT_S = 3600               # ... or this long while a point is missing in it
REST_FACTOR = 15                  # a first read that got no day: 5 minutes after one that took the whole deadline
CLOCK_STEP_S = 60                 # a request may be this much older than the newest one (it waited); more: a clock step
LOST_S = 3600                     # the log names a day of which the store does not have so much any more

Fetch = Callable[..., Tuple[int, bytes]]
Before = Callable[[int, int], Iterable[Tuple[int, float, int]]]      # (first, last time) -> (time, RPS, first receipt in ms)

__all__ = ["HistoryRefused", "HistoryUnavailable", "RollingHistory", "RpsGrid", "plan_chunks", "read_rps_history",
           "watermark"]


def _epoch_s(now) -> float:
    """Wall time in epoch seconds. A naive datetime is refused: v2 never guesses a timezone."""
    if isinstance(now, datetime):
        if now.tzinfo is None:
            raise ValueError("naive datetime: pass an aware datetime or epoch seconds")
        return now.astimezone(timezone.utc).timestamp()
    if isinstance(now, (int, float)) and not isinstance(now, bool) and math.isfinite(now):
        return float(now)
    raise ValueError(f"unusable wall time {now!r}")


def watermark(now, interval_s: int, settlement_s: int) -> int:
    """The newest finalized grid point at wall time `now`: floor((now - settle) / Δ) * Δ."""
    return int(math.floor((_epoch_s(now) - settlement_s) / interval_s)) * interval_s


def plan_chunks(start: int, end: int, interval_s: int, max_points: int) -> List[Tuple[int, int]]:
    """[(chunk_start, chunk_end)] covering start..end inclusive on the grid, in order, contiguous, no overlap."""
    if (end - start) % interval_s or end < start or max_points < 1:
        raise ValueError("chunk plan needs grid-aligned bounds and a positive chunk size")
    out, s = [], start
    while s <= end:
        e = min(end, s + (max_points - 1) * interval_s)
        out.append((s, e))
        s = e + interval_s
    return out


@dataclass(frozen=True)
class RpsGrid:
    """One signal's history on its grid: values[i] is the RPS at start + i*Δ, None when missing."""
    query_sha256: str
    interval_seconds: int
    start: int                                  # first grid point (inclusive)
    end: int                                    # last grid point (inclusive): the watermark at read time
    values: Tuple[Optional[float], ...]
    received_at_ms: Tuple[Optional[int], ...]   # when each observed point was first received so; None when missing
    read_completed_ms: int
    response_sha256: str                        # over the chunk bodies, in order
    chunks: int                                 # queries of this read
    beginning: int = 0                          # RollingHistory: of which one this is. With another one every point was received anew

    @property
    def timestamps(self) -> range:
        return range(self.start, self.start + len(self.values) * self.interval_seconds, self.interval_seconds)

    @property
    def observed_count(self) -> int:
        return sum(v is not None for v in self.values)

    @property
    def missing_count(self) -> int:
        return len(self.values) - self.observed_count

    @property
    def observed_fraction(self) -> float:
        return self.observed_count / len(self.values) if self.values else 0.0

    def latest_observed(self) -> Optional[int]:
        for i in range(len(self.values) - 1, -1, -1):
            if self.values[i] is not None:
                return self.start + i * self.interval_seconds
        return None

    def is_fresh(self, now, settlement_s: int) -> bool:
        """The newest observation is no older than settle + 2Δ at `now`. A kept fit never makes stale input fresh."""
        latest = self.latest_observed()
        return latest is not None and _epoch_s(now) - latest <= settlement_s + 2 * self.interval_seconds


def read_rps_history(base_url: str, signal: ResolvedSignal, *, now, interval_s: int, history_seconds: int,
                     settlement_s: int = DEFAULT_SETTLEMENT_S, fetch: Fetch = store_get,
                     deadline_s: float = DEADLINE_S, max_chunk_bytes: int = MAX_CHUNK_BYTES,
                     max_total_bytes: int = MAX_TOTAL_BYTES, max_points_per_chunk: int = MAX_POINTS_PER_CHUNK,
                     monotonic: Callable[[], float] = time.monotonic,
                     receipt_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000) -> RpsGrid:
    """The finalized history of `signal` over the last `history_seconds` ending at the watermark of `now`.

    Raises ValueError for unusable parameters, HistoryRefused for an invalid answer, HistoryUnavailable for transport
    failures, the deadline and 5xx/401/403/429 answers."""
    _check(signal, interval_s, history_seconds, settlement_s)
    end = watermark(now, interval_s, settlement_s)
    start = end - history_seconds + interval_s
    plan = plan_chunks(start, end, interval_s, max_points_per_chunk)
    n = history_seconds // interval_s
    values: List[Optional[float]] = [None] * n
    received: List[Optional[int]] = [None] * n
    digest, t0, last = hashlib.sha256(), monotonic(), None
    ask = _asker(base_url, signal, interval_s, digest, t0, fetch=fetch, deadline_s=deadline_s,
                 max_chunk_bytes=max_chunk_bytes, max_total_bytes=max_total_bytes, monotonic=monotonic,
                 receipt_ms=receipt_ms)
    for cstart, cend in plan:
        samples, at_ms = ask(cstart, cend)
        for ts, rps in samples:
            if last is not None and ts <= last:
                raise HistoryRefused("duplicate or unordered samples")
            last = ts
            i = (ts - start) // interval_s
            values[i], received[i] = rps, at_ms
    if monotonic() - t0 > deadline_s:
        raise HistoryUnavailable(f"history read exceeded its {deadline_s:g} s deadline")
    return RpsGrid(query_sha256=signal.sha256, interval_seconds=interval_s, start=start, end=end,
                   values=tuple(values), received_at_ms=tuple(received), read_completed_ms=receipt_ms(),
                   response_sha256=digest.hexdigest(), chunks=len(plan))


def _check(signal: ResolvedSignal, interval_s: int, history_seconds: int, settlement_s: int) -> None:
    if not isinstance(signal, ResolvedSignal) or signal.contract != CONTRACT or not signal.query:
        raise ValueError("history needs a resolved signal under the requests-per-second/v1 contract")
    if hashlib.sha256(signal.query.encode("utf-8")).hexdigest() != signal.sha256:
        raise ValueError("the signal's query does not match its hash")
    if interval_s not in ALLOWED_INTERVALS:
        raise ValueError(f"interval {interval_s!r} is not one of {ALLOWED_INTERVALS}")
    if (not isinstance(history_seconds, int) or history_seconds < interval_s or history_seconds % interval_s
            or history_seconds > MAX_HISTORY_DAYS * 86400):
        raise ValueError(f"history {history_seconds!r} s must be a multiple of {interval_s} s up to "
                         f"{MAX_HISTORY_DAYS} days")
    if not isinstance(settlement_s, int) or settlement_s < 0:
        raise ValueError("settlement must be a non-negative integer")


def _asker(base_url: str, signal: ResolvedSignal, interval_s: int, digest, t0: float, *, fetch: Fetch,
           deadline_s: float, max_chunk_bytes: int, max_total_bytes: int, monotonic: Callable[[], float],
           receipt_ms: Callable[[], int]) -> Callable[[int, int], Tuple[List[Tuple[int, float]], int]]:
    """ask(start, end) -> (samples, receipt ms): one range query and its validated answer. The queries of one asker
    share the deadline that began at t0, the byte budget and the digest."""
    used = 0

    def ask(cstart: int, cend: int):
        nonlocal used
        left = deadline_s - (monotonic() - t0)
        if left <= 0:
            raise HistoryUnavailable(f"history read exceeded its {deadline_s:g} s deadline")
        budget = min(max_chunk_bytes, max_total_bytes - used)
        if budget <= 0:
            raise HistoryRefused(f"history exceeds {max_total_bytes} bytes in total")
        # Fail rather than answer partially: the first parameter is VictoriaMetrics', the second Thanos'. Without the third
        # one, also VictoriaMetrics', increase() gives all that was counted during an outage of the scrapes to the first
        # minutes after it: 61 times the rate after an hour (measured), where an instant query, the live one, says twice.
        params = urllib.parse.urlencode({"query": signal.query, "start": cstart, "end": cend, "step": f"{interval_s}s",
                                         "deny_partial_response": "1", "partial_response": "false", "max_lookback": "5m"})
        try:
            status, body = fetch(f"{base_url.rstrip('/')}/api/v1/query_range?{params}", deadline_s=left,
                                 max_bytes=budget)
        except BodyTooLarge as e:
            raise HistoryRefused(f"history chunk exceeds its byte budget: {e}") from e
        except TransportFailure as e:
            raise HistoryUnavailable(f"history query failed: {e}") from e
        at_ms = receipt_ms()
        if status >= 500 or status in (401, 403, 429):
            raise HistoryUnavailable(status_problem(status))
        if status != 200:
            raise HistoryRefused(f"metrics backend refused the query: HTTP {status}")
        used += len(body)
        if used > max_total_bytes:
            raise HistoryRefused(f"history exceeds {max_total_bytes} bytes in total")
        digest.update(len(body).to_bytes(8, "big") + body)
        try:
            doc = json.loads(body)
        except (ValueError, RecursionError):                      # RecursionError: nested too deep
            raise HistoryRefused("history answer is not JSON") from None
        return _parse_chunk(doc, cstart, cend, interval_s), at_ms

    return ask


def _number(v) -> bool:
    """A finite number that fits a float: JSON has integers that do not."""
    return isinstance(v, (int, float)) and not isinstance(v, bool) and abs(v) <= sys.float_info.max


def _parse_chunk(doc, lo: int, hi: int, interval_s: int) -> List[Tuple[int, float]]:
    if not isinstance(doc, dict) or doc.get("status") != "success":
        raise HistoryRefused("history query: the status is not success")
    if doc.get("isPartial"):
        raise HistoryRefused("partial history answer")
    data = doc.get("data")
    if not isinstance(data, dict) or data.get("resultType") != "matrix":
        raise HistoryRefused("the answer is not a matrix")
    result = data.get("result")
    if not isinstance(result, list) or len(result) > 1:
        raise HistoryRefused(f"{len(result) if isinstance(result, list) else 'no'} series, want at most one")
    if not result:
        return []                      # no samples in this chunk: every point in it is missing
    if not isinstance(result[0], dict) or not isinstance(result[0].get("values"), list):
        raise HistoryRefused("series without values")
    out, last, n = [], None, len(result[0]["values"])
    for i, sample in enumerate(result[0]["values"], 1):
        if not (isinstance(sample, list) and len(sample) == 2):
            raise HistoryRefused(f"malformed sample ({i} of {n})")
        ts, raw = sample
        if not _number(ts) or ts != int(ts):
            raise HistoryRefused(f"malformed sample timestamp ({i} of {n})")
        ts = int(ts)
        if ts % interval_s:
            raise HistoryRefused(f"sample {i} of {n} is off the {interval_s} s grid")
        if not lo <= ts <= hi:
            raise HistoryRefused(f"sample {i} of {n} is outside its chunk {lo}..{hi}")
        if last is not None and ts <= last:
            raise HistoryRefused(f"duplicate or unordered sample ({i} of {n})")
        last = ts
        if not (isinstance(raw, str) or _number(raw)):
            raise HistoryRefused(f"sample {i} of {n} is not a number")
        try:
            rps = float(raw)
        except ValueError:
            raise HistoryRefused(f"sample {i} of {n} is not a number") from None
        if not math.isfinite(rps) or rps < 0:
            raise HistoryRefused(f"sample {i} of {n} is not a finite, non-negative rate")
        out.append((ts, rps))
    return out


@dataclass
class _Day:
    """One UTC day of a RollingHistory, on its grid."""
    values: np.ndarray            # RPS; NaN: missing, or not asked for
    received: np.ndarray          # epoch ms at which the value was first received (no meaning where it is NaN)
    since: int                    # the first grid time asked for: a window's first day is read from the window's start
    asked_s: float                # when it was last asked for whole, also without success
    lost: bool = False            # the store had lost LOST_S of it or more when it was last asked: the log has said so


class RollingHistory:
    """One signal's history on one grid, kept between requests (module docstring). One request at a time asks the
    store; the others for the same history wait for it and find what it got."""

    _beginnings = itertools.count(1)                    # each one that begins with nothing gets the next number

    def __init__(self, base_url: str, signal: ResolvedSignal, *, interval_s: int, history_seconds: int,
                 settlement_s: int, fetch: Fetch, before: Before = lambda first, last: ()):
        _check(signal, interval_s, history_seconds, settlement_s)
        self.base_url, self.signal, self.fetch, self.before = base_url, signal, fetch, before
        self.interval_s, self.history_seconds, self.settlement_s = interval_s, history_seconds, settlement_s
        self._lock = threading.Lock()                   # held while a request asks the store
        self._days: Dict[int, _Day] = {}                # the day's first grid time -> what is kept of it
        self._newest: Optional[int] = None              # the newest grid time asked for; None: nothing is kept
        self._latest_s = 0.0                            # the latest wall time of a request
        self._beginning = next(self._beginnings)
        self._load_from_s = 0.0                         # no first read before this wall time (the last one got no day)
        self._again: Optional[Tuple[int, int]] = None   # what repeat() asks for: the first and last time of a day
        self._digest = hashlib.sha256()
        self._total = self._missing = 0                 # the days of the window, and those still to be read
        self._problem: Optional[Exception] = None       # why the last request could not read them

    @property
    def key(self) -> Tuple[str, int, int, int]:
        """What the kept points depend on: another query, grid, length or settlement time is another history."""
        return self.signal.sha256, self.interval_s, self.history_seconds, self.settlement_s

    def loading(self) -> Optional[Exception]:
        """The error of a request that needs the first read: why the last attempt stopped, and how far it is. None once
        every day is there. Never waits for a request that is reading."""
        missing, problem = self._missing, self._problem
        if not missing:
            return None
        far = f"the history is being loaded from the metrics store: {self._total - missing} of {self._total} days so far"
        return HistoryUnavailable(far) if problem is None else type(problem)(f"{problem}; {far}")

    def there(self, now) -> bool:
        """Whether every day that a read at `now` needs is kept, so that it asks for the tail only."""
        now_s, newest = _epoch_s(now), self._newest
        end = watermark(now_s, self.interval_s, self.settlement_s)
        if newest is None or self._starts_again(now_s, end):
            return False
        return not self._not_kept(end - self.history_seconds + self.interval_s, newest)

    def _starts_again(self, now_s: float, end: int) -> bool:
        """After a clock step nothing kept can be dated; after a pause of more than a day every kept day is due for its
        repeat. Either way the history starts again."""
        return now_s < self._latest_s - CLOCK_STEP_S or (self._newest is not None and end - self._newest > DAY)

    def _not_kept(self, start: int, newest: int) -> List[int]:
        """The days of start..newest that are not kept from their first point of it on, the newest first."""
        days = range(newest // DAY * DAY, start // DAY * DAY - 1, -DAY)
        return [d for d, kept in ((d, self._days.get(d)) for d in days) if kept is None or kept.since > max(d, start)]

    def read(self, *, now, overlap_s: int, deadline_s: float = DEADLINE_S,
             monotonic: Callable[[], float] = time.monotonic,
             receipt_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000) -> RpsGrid:
        """The finalized history ending at the watermark of `now`, as read_rps_history gives it, with its errors."""
        now_s, dt = _epoch_s(now), self.interval_s
        end = watermark(now_s, dt, self.settlement_s)
        start = end - self.history_seconds + dt
        ask = self._asker(self._digest, deadline_s, monotonic, receipt_ms)       # its time runs from here
        if not self._lock.acquire(timeout=deadline_s):
            raise HistoryUnavailable("another request is still reading this history")
        try:
            queries = self._update(ask, start, end, now_s, -(-overlap_s // dt) * dt, monotonic)
            first = start // DAY * DAY
            days = [self._days[d] for d in range(first, end + 1, DAY)]
            window = slice((start - first) // dt, (end - first) // dt + 1)
            values = np.concatenate([d.values for d in days])[window]
            missing = np.flatnonzero(np.isnan(values)).tolist()
            values, received = values.tolist(), np.concatenate([d.received for d in days])[window].tolist()
            for i in missing:
                values[i] = received[i] = None
            return RpsGrid(query_sha256=self.signal.sha256, interval_seconds=dt, start=start, end=end,
                           values=tuple(values), received_at_ms=tuple(received), read_completed_ms=receipt_ms(), response_sha256=self._digest.hexdigest(), chunks=queries,
                           beginning=self._beginning)
        finally:
            self._lock.release()

    def repeat(self, *, deadline_s: float = DEADLINE_S, monotonic: Callable[[], float] = time.monotonic,
               receipt_ms: Callable[[], int] = lambda: time.time_ns() // 1_000_000) -> None:
        """Read the day again that the last request found due, if there is one. Requests go on meanwhile: what is asked
        for here ends before their tails begin. An error names the day, and leaves it as it is."""
        if self._again is None:                     # nothing is due, or a first read holds the lock
            return
        with self._lock:
            again, self._again = self._again, None
            if again is None:
                return
            lo, hi = again
            day = self._days[lo // DAY * DAY]
            asked_s, day.asked_s = day.asked_s, self._latest_s
        digest = hashlib.sha256()
        try:
            samples, at_ms = self._asker(digest, deadline_s, monotonic, receipt_ms)(lo, hi)
        except (HistoryRefused, HistoryUnavailable) as e:
            raise type(e)(f"{np.datetime64(lo, 's').astype('datetime64[D]')}: {e}") from e
        with self._lock:
            if self._days.get(lo // DAY * DAY) is day:             # not when the history started again meanwhile
                self._digest.update(digest.digest())
                try:
                    self._take(lo, hi, samples, at_ms, self._latest_s)
                except HistoryUnavailable:         # the store has answered, and only `before` has not: due with the next request
                    day.asked_s = asked_s
                    raise

    def _asker(self, digest, deadline_s: float, monotonic: Callable[[], float], receipt_ms: Callable[[], int]):
        return _asker(self.base_url, self.signal, self.interval_s, digest, monotonic(), fetch=self.fetch,
                      deadline_s=deadline_s, max_chunk_bytes=MAX_CHUNK_BYTES, max_total_bytes=MAX_TOTAL_BYTES,
                      monotonic=monotonic, receipt_ms=receipt_ms)

    def _update(self, ask, start: int, end: int, now_s: float, overlap: int, monotonic: Callable[[], float]) -> int:
        """Ask for what start..end needs (module docstring); the number of queries."""
        first, self._again = start // DAY * DAY, None
        if self._starts_again(now_s, end):
            self._days.clear()
            self._newest, self._latest_s, self._load_from_s, self._beginning = None, now_s, 0.0, next(self._beginnings)
        self._latest_s = max(self._latest_s, now_s)
        for day in [d for d in self._days if d < first]:
            del self._days[day]
        newest = end if self._newest is None else self._newest
        queries = self._load(ask, start, newest, now_s, monotonic)
        if end > newest:
            tail = max(start, newest + self.interval_s - overlap)
            parts = plan_chunks(tail, end, self.interval_s, DAY // self.interval_s)
            for lo, hi in parts:
                self._take(lo, hi, *ask(lo, hi), now_s)
            self._again = self._due(start, tail, now_s)
            queries += len(parts)
        return queries

    def _load(self, ask, start: int, newest: int, now_s: float, monotonic: Callable[[], float]) -> int:
        """Ask for the days of start..newest that are not kept; the number of queries."""
        missing = self._not_kept(start, newest)
        self._total, self._missing, began = (newest // DAY - start // DAY) + 1, len(missing), monotonic()
        if missing and now_s < self._load_from_s:
            raise self.loading()
        try:
            for day in missing:
                lo, hi = max(day, start), min(day + DAY - self.interval_s, newest)
                self._take(lo, hi, *ask(lo, hi), now_s)
                self._days[day].asked_s = now_s
                self._missing -= 1
        except (HistoryRefused, HistoryUnavailable) as e:
            self._problem = type(e)(str(e))            # a copy: its traceback would keep the answer in memory
            if self._missing == len(missing):          # in whole seconds: after a failure at once the next request asks
                took = DEADLINE_S if isinstance(e, HistoryRefused) else int(monotonic() - began)
                self._load_from_s = now_s + REST_FACTOR * took
            raise self.loading() from e
        self._problem = None
        return len(missing)

    def _take(self, lo: int, hi: int, samples: List[Tuple[int, float]], at_ms: int, now_s: float) -> None:
        """A valid answer for lo..hi replaces what is kept there; an unchanged value keeps its first receipt, and what the
        answer does not have stays as it was received before (module docstring). If that cannot be looked up, nothing changes."""
        dt = self.interval_s
        got = np.full((hi - lo) // dt + 1, np.nan)
        for ts, rps in samples:
            got[(ts - lo) // dt] = rps
        had, received, parts = np.full(len(got), np.nan), np.zeros(len(got), dtype=np.int64), []
        for d in range(lo // DAY * DAY, hi + 1, DAY):
            a, b = max(lo, d), min(hi, d + DAY - dt)
            here, at = slice((a - lo) // dt, (b - lo) // dt + 1), slice((a - d) // dt, (b - d) // dt + 1)
            parts.append((d, a, b, here, at))
            if d in self._days:
                had[here], received[here] = self._days[d].values[at], self._days[d].received[at]
        there = np.isfinite(got)
        values, received = np.where(there, got, had), np.where((had == got) | ~there, received, at_ms)
        unknown = np.flatnonzero(np.isnan(values))
        if unknown.size:
            self._remember(values, received, lo, lo + int(unknown[0]) * dt, lo + int(unknown[-1]) * dt, at_ms)
        for d, a, b, here, at in parts:
            day = self._days.get(d)
            if day is None:
                day = self._days[d] = _Day(np.full(DAY // dt, np.nan), np.zeros(DAY // dt, dtype=np.int64), a, now_s)
            day.values[at], day.received[at] = values[here], received[here]
            day.since = min(day.since, a)
            if a == max(d, day.since) and b - a >= LOST_S:           # the day as a whole, not a tail
                self._note_loss(day, d, int(np.count_nonzero(np.isfinite(values[here]) & ~there[here])) * dt)
        self._newest = hi if self._newest is None else max(self._newest, hi)

    def _remember(self, values: np.ndarray, received: np.ndarray, lo: int, first: int, last: int, at_ms: int) -> None:
        """Fill what is missing from first to last with what was received before a restart; the arrays begin at lo. Its receipt
        is not later than this answer's, also when the clock was set back since."""
        for ts, rps, received_ms in self.before(first, last):
            i = (ts - lo) // self.interval_s
            if first <= ts <= last and (ts - lo) % self.interval_s == 0 and np.isnan(values[i]):
                values[i], received[i] = rps, min(received_ms, at_ms)

    def _note_loss(self, day: _Day, d: int, lost_s: int) -> None:
        """One line in the log when the store begins to lack what it had, not one for each day of it."""
        if lost_s >= LOST_S and not any(other.lost for other in self._days.values()):
            logger.warning("the metrics store has no samples any more for %d minutes of %s for %s/%s; the rates that were read "
                           "before are kept, for this day and for every other one", lost_s // 60,
                           np.datetime64(d, "s").astype("datetime64[D]"), self.signal.namespace, self.signal.name)
        day.lost = lost_s >= LOST_S

    def _due(self, start: int, tail: int, now_s: float) -> Optional[Tuple[int, int]]:
        """The kept day whose repeat is due, as (first, last time to ask for): the one asked for longest ago, the newest
        of several. A point from `tail` on was asked for just now and will be again: it is not a gap yet."""
        begun, due, dt = False, [], self.interval_s
        for d, day in sorted(self._days.items()):
            lo, hi = max(d, start), min(d + DAY, tail) - dt
            if lo > hi:
                continue
            there = np.isfinite(day.values[(lo - d) // dt:(hi - d) // dt + 1])
            if not begun and there.any():            # what is missing before the first observation is no gap
                there, begun = there[there.argmax():], True
            if now_s - day.asked_s >= (REPEAT_S if there.all() else GAP_REPEAT_S):
                due.append((day.asked_s, -d, lo, hi))
        return min(due)[2:] if due else None


class FirstReads:
    """Reads histories that are not there yet: AT_ONCE of them at the same time, in the order in which they were asked for.
    No request does that itself. A first read takes seconds, and longer with a slow store; a request that did it would
    hold its place meanwhile, and those whose history is there would find none. What a request asked for is read whether or
    not anybody asks again, unless its autoscaler goes (drop)."""

    AT_ONCE = 4                     # queries at the same time: as many as when requests did it, in their four places
    ANSWER_SECONDS = 0.5            # a request waits this long for a read that has begun or begins now; no longer for others

    def __init__(self):
        self._pool = concurrent.futures.ThreadPoolExecutor(self.AT_ONCE, thread_name_prefix="first-read")
        self._lock, self._closed = threading.Lock(), False
        self._jobs: Dict[RollingHistory, concurrent.futures.Future] = {}       # in the order in which they were asked for

    def wait_for(self, history: RollingHistory, **read) -> None:
        """Return when the history is there. Otherwise it is read from now on, if it is not already, and the error says how far
        that is, or why it stopped. `read` are the arguments of RollingHistory.read."""
        if history.there(read["now"]):
            return
        with self._lock:
            if self._closed:
                raise HistoryUnavailable("the service is stopping")
            job = self._jobs.get(history)
            if job is None:
                job = self._jobs[history] = self._pool.submit(self._read, history, read, time.monotonic())
            before = list(self._jobs).index(history)
        job.add_done_callback(lambda _job: self._done(history, _job))          # at once when it is done already
        try:
            job.result(self.ANSWER_SECONDS if before < self.AT_ONCE else 0)
        except concurrent.futures.TimeoutError:
            raise history.loading() or self.waiting(history) or HistoryUnavailable("the history is being loaded") from None
        except concurrent.futures.CancelledError:
            raise HistoryUnavailable("the history is not loaded any more: the autoscaler was changed or deleted, or the "
                                     "service is stopping") from None

    @staticmethod
    def _read(history: RollingHistory, read: Dict, asked: float) -> None:
        """In its turn, which can be minutes after it was asked for: the store's time to rest counts from now."""
        history.read(**{**read, "now": _epoch_s(read["now"]) + int(time.monotonic() - asked)})

    def waiting(self, history: Optional[RollingHistory]) -> Optional[HistoryUnavailable]:
        """The error of a request whose history waits for its turn to be read, or is not known yet (None) and would come after all
        others. None when it does not wait."""
        with self._lock:
            asked = list(self._jobs)
        before = asked.index(history) if history in asked else len(asked) if history is None else 0
        return HistoryUnavailable(f"the history is loaded after those of other autoscalers ({before})") if before else None

    def drop(self, history: RollingHistory) -> None:
        """Nobody wants it any more. A read that has begun ends by itself."""
        with self._lock:
            job = self._jobs.get(history)
        if job is not None:
            job.cancel()                                                       # its callback takes the lock

    def _done(self, history: RollingHistory, job: concurrent.futures.Future) -> None:
        with self._lock:
            if self._jobs.get(history) is not job:
                return
            del self._jobs[history]
        if not job.cancelled() and not isinstance(job.exception(), (type(None), HistoryRefused, HistoryUnavailable)):
            logger.error("a history could not be read", exc_info=job.exception())         # those two the next request hears

    def close(self) -> None:
        with self._lock:                                                       # nothing is asked for any more
            self._closed, waiting = True, list(self._jobs.values())
        for job in waiting:                                                    # the pool would do it with its own lock held,
            job.cancel()                                                       # which wait_for takes inside ours: a deadlock
        self._pool.shutdown(wait=False)
