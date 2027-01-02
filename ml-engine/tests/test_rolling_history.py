"""The rolling history (forecasting.history.RollingHistory): the same grid as a full read from one small query a minute,
over gaps, late samples, backfills, outages, pauses, refusals and concurrent requests; and what the service does with
it. The fake store answers what it holds at the wall time it is asked, and records every query."""

import collections
import contextlib
import hashlib
import json
import os
import random
import sys
import threading
import time
import types
import urllib.parse

import numpy as np
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from data.bounded_http import TransportFailure  # noqa: E402
from forecasting import history as h  # noqa: E402
from forecasting.history import HistoryRefused, HistoryUnavailable, RollingHistory, read_rps_history  # noqa: E402
from tests.b4_helpers import make_signal  # noqa: E402

SIG = make_signal(namespace="shop", name="web")
DAY, DT, SETTLE = 86400, 300, 120
DAYS = 3                                        # history length: three or four UTC days
OVERLAP = 1800
T0 = 1_793_923_200 - 1_793_923_200 % DAY + 10 * DAY + 10 * 3600 + 1      # 10:00:01 UTC, the operator's second


def rate(ts):
    return 5.0 + (ts * 2654435761 % 997) / 100


class Store:
    """value(time, wall time) is the RPS the store holds for a grid time when it is asked, None without a sample.
    fail(first, last) may raise, or give another body or an HTTP status."""

    def __init__(self, value=lambda ts, now: rate(ts)):
        self.value, self.now, self.queries, self.fail = value, 0, [], None
        self.answers = []                       # (wall time, first, last, {time: RPS}) of the valid answers

    def __call__(self, url, *, deadline_s, max_bytes):
        q = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query))
        lo, hi, step = int(q["start"]), int(q["end"]), int(q["step"].rstrip("s"))
        assert (q["query"], q["deny_partial_response"], q["partial_response"]) == (SIG.query, "1", "false")
        self.queries.append((lo, hi))
        if self.fail:
            wrong = self.fail(lo, hi)
            if wrong is not None:
                return (wrong, b"{}") if isinstance(wrong, int) else (200, wrong)
        got = {ts: v for ts in range(lo, hi + 1, step) if (v := self.value(ts, self.now)) is not None}
        self.answers.append((self.now, lo, hi, got))
        return 200, answer(got)

    def points(self, since=0):
        return sum((hi - lo) // DT + 1 for lo, hi in self.queries[since:])


def throw(e):
    raise e


def answer(points, series=1):
    result = [{"metric": {}, "values": [[ts, repr(v)] for ts, v in sorted(points.items())]}] * series
    return json.dumps({"status": "success", "data": {"resultType": "matrix", "result": result if points else []}}).encode()


def rolling(store, **kw):
    args = dict(interval_s=DT, history_seconds=DAYS * DAY, settlement_s=SETTLE, fetch=store)
    return RollingHistory("http://vm/", SIG, **{**args, **kw})


def read(history, store, now, **kw):
    store.now = now
    return history.read(now=now, overlap_s=OVERLAP, receipt_ms=lambda: now * 1000, **kw)


def repeat(history, store, now, **kw):
    """What the service's housekeeping does after a request."""
    store.now = now
    history.repeat(receipt_ms=lambda: now * 1000, **kw)


def full(store, now, **kw):
    other = Store(store.value)
    other.now = now
    args = dict(interval_s=DT, history_seconds=DAYS * DAY, settlement_s=SETTLE, receipt_ms=lambda: now * 1000)
    return read_rps_history("http://vm/", SIG, now=now, fetch=other, **{**args, **kw})


def same(a, b):
    return (a.query_sha256, a.interval_seconds, a.start, a.end, a.values) == \
        (b.query_sha256, b.interval_seconds, b.start, b.end, b.values)


def midnight(ts):
    return ts // DAY * DAY


# --- the queries --------------------------------------------------------------------------------------------------

def test_the_first_read_asks_for_whole_days_the_newest_first():
    store = Store()
    g = read(rolling(store), store, T0)
    assert same(g, full(store, T0)) and g.missing_count == 0
    today = midnight(g.end)
    assert store.queries == [(today, g.end), (today - DAY, today - DT), (today - 2 * DAY, today - DAY - DT),
                             (g.start, today - 2 * DAY - DT)]            # the oldest one from the window's start
    assert g.chunks == 4 and set(g.received_at_ms) == {T0 * 1000}
    exact = midnight(T0) + DAY + 1                                       # the window is then three UTC days exactly
    store = Store()
    assert same(read(rolling(store), store, exact), full(store, exact)) and len(store.queries) == 3


def test_a_normal_request_costs_one_small_query():
    store = Store()
    history = rolling(store)
    read(history, store, T0)
    asked = len(store.queries)
    for i in range(1, 25):                                               # two hours, one request per grid step
        g = read(history, store, T0 + i * DT)
        assert same(g, full(store, T0 + i * DT)) and g.chunks == 1
        # The new point, and before it the ones a late sample may still change.
        assert store.queries[asked:] == [(g.end - OVERLAP, g.end)]
        asked = len(store.queries)
    assert store.points(4) == 24 * (OVERLAP // DT + 1)


def test_the_tail_crosses_midnight_in_one_query_and_the_oldest_day_goes():
    store = Store()
    history = rolling(store)
    t = midnight(T0) + DAY - 2 * DT + 1
    read(history, store, t)
    for i in range(1, 6):
        asked = len(store.queries)
        g = read(history, store, t + i * DT)
        assert same(g, full(store, t + i * DT)) and len(store.queries) == asked + 1
    assert g.end > midnight(T0) + DAY and sorted(history._days) == [midnight(g.end) - k * DAY for k in (3, 2, 1, 0)]


def test_a_request_older_than_the_first_read_gets_its_own_window():
    store = Store()
    history = rolling(store)
    settled = T0 // DT * DT + DT + SETTLE
    read(history, store, settled + 5)
    asked = len(store.queries)
    older = read(history, store, settled - 20)                           # it waited, and begins one step earlier
    assert same(older, full(store, settled - 20))
    assert store.queries[asked:] == [(older.start, midnight(older.start) + DAY - DT)]


def test_a_request_at_the_same_grid_point_or_before_it_asks_for_nothing():
    store = Store()
    history = rolling(store)
    settled = T0 // DT * DT + DT + SETTLE                                # from here on the watermark is one step newer
    before, g = read(history, store, settled - 50), read(history, store, settled + 5)
    asked = len(store.queries)
    again = read(history, store, settled + 25)
    assert same(again, g) and again.received_at_ms == g.received_at_ms and again.chunks == 0
    assert again.response_sha256 == g.response_sha256                    # the answer its points came with
    # A request that waited behind a newer one gets its own window, not the newer one's.
    older = read(history, store, settled - 20)
    assert older.end == g.end - DT and same(older, before) and len(store.queries) == asked


# --- the same grid as a full read -----------------------------------------------------------------------------------

def random_requests(rng, n):
    """Wall times: mostly one per grid step, some within the same step, some after minutes, hours or days."""
    t, out = T0, []
    for _ in range(n):
        out.append(t)
        x = rng.random()
        t += (DT if x < 0.8 else rng.randrange(1, DT) if x < 0.88 else rng.randrange(DT, 3 * 3600) if x < 0.985
              else rng.randrange(DAY // 2, 2 * DAY))
    return out


def once(rng, chance):
    """A deterministic draw per grid time."""
    draws = {}
    return lambda ts: draws.setdefault(ts, rng.random()) < chance


class Kept:
    """What a reader that keeps the store's answers must hold: per grid time the value of the last answer that had one for
    it, and the time an answer first brought that value. follow() after every request and every repeat."""

    def __init__(self, store):
        self.store, self.taken, self.held, self.newest, self.asked = store, 0, {}, None, {}

    def restart(self):
        self.held, self.asked, self.newest = {}, {}, None

    def follow(self, end):
        if self.newest is not None and end - self.newest > DAY:
            self.restart()                                               # documented: a pause of more than a day
        self.newest = end if self.newest is None else max(end, self.newest)
        for now, lo, hi, got in self.store.answers[self.taken:]:
            for ts in range(lo, hi + 1, DT):
                self.asked[ts] = now
                v = got.get(ts)
                if v is not None and self.held.get(ts, (None,))[0] != v:
                    self.held[ts] = (v, now * 1000)
        self.taken = len(self.store.answers)

    def check(self, g):
        want = [self.held.get(ts, (None, None)) for ts in g.timestamps]
        assert g.values == tuple(v for v, _ in want) and g.received_at_ms == tuple(at for _, at in want)


@pytest.mark.parametrize("seed", range(8))
def test_it_equals_a_full_read_over_random_requests(seed):
    """Failed scrapes, a two-hour hole, samples up to the overlap late, store outages, restarts, pauses of up to two
    days, days read again in between: every grid equals the full read's at that moment, value for value."""
    rng = random.Random(seed)
    never, late = once(rng, 0.03), once(rng, 0.05)
    delay = {}
    hole = T0 + rng.randrange(-2 * DAY, 2 * DAY)

    def value(ts, now):
        if never(ts) or hole <= ts < hole + 7200:
            return None
        arrives = ts + (delay.setdefault(ts, rng.randrange(SETTLE + OVERLAP + 1)) if late(ts) else 0)
        return rate(ts) if arrives <= now else None

    store = Store(value)
    history, kept, answered, asked_at = rolling(store), Kept(store), 0, None
    for now in random_requests(rng, 400):
        if rng.random() < 0.01:
            history = rolling(store)                                     # the service restarted
            kept.restart()
        down = rng.random() < 0.03
        store.fail = (lambda lo, hi: throw(TransportFailure("connection refused"))) if down else None
        try:
            g = read(history, store, now)
        except HistoryUnavailable as e:
            assert down and "connection refused" in str(e)
            continue
        answered += 1
        asked_at = now if g.chunks else asked_at                         # within one grid step nothing is asked again
        assert same(g, full(store, asked_at)), now
        kept.follow(g.end)
        kept.check(g)
        repeat(history, store, now)
        kept.follow(g.end)
    assert answered > 350


@pytest.mark.parametrize("dt,seconds", [(60, 2 * DAY), (120, DAY), (480, 5 * DAY), (600, 28 * DAY), (600, 6 * 3600)])
def test_it_equals_a_full_read_on_every_grid_and_length(dt, seconds):
    rng, size = random.Random(seconds + dt), dict(interval_s=dt, history_seconds=seconds)
    store = Store(lambda ts, now: None if ts % (23 * dt) == 0 else rate(ts))
    history, now = rolling(store, **size), T0
    for _ in range(150):
        g = read(history, store, now)
        assert same(g, full(store, now, **size)) and len(g.values) == seconds // dt
        repeat(history, store, now)
        now += rng.choice((dt, dt, dt, 7 * dt, 5 * 3600))


@pytest.mark.parametrize("seed", range(6))
def test_later_changes_show_within_the_stated_time(seed):
    """Samples hours late, backfills, corrected and deleted values: the grid is what the store said when each point was
    last asked for, and that is never longer ago than stated: a day, or an hour where a point is missing (plus one
    request for each day that waits for its turn, and for the answer that goes out before the day is read). Only a deleted
    value stays."""
    rng = random.Random(100 + seed)
    never, late, corrected, deleted = once(rng, 0.004), once(rng, 0.004), once(rng, 0.01), once(rng, 0.004)
    delay = {}
    hole = T0 + rng.randrange(-DAY, DAY)
    backfilled = hole + 7200 + rng.randrange(6 * 3600)

    def value(ts, now):
        if never(ts) or (hole <= ts < hole + 7200 and now < backfilled):
            return None
        if late(ts) and now < ts + delay.setdefault(ts, rng.randrange(OVERLAP, DAY)):
            return None
        if deleted(ts) and now >= ts + 1000:                             # so that a tail or a repeat misses it
            return None
        return rate(ts) + (1.0 if corrected(ts) and now >= ts + 5 * 3600 else 0.0)

    store = Store(value)
    history, kept, differs, gap = rolling(store), Kept(store), 0, {}
    for i in range(900):                                                 # three days, a request per grid step
        now = T0 + i * DT
        asked = len(store.queries)
        g = read(history, store, now)
        assert len(store.queries) - asked == g.chunks == (1 if i else 4)
        kept.follow(g.end)
        kept.check(g)
        repeat(history, store, now)
        assert len(store.queries) - asked <= (2 if i else 4)
        first = next(ts for ts, v in zip(g.timestamps, g.values) if v is not None)
        missing = {midnight(ts) for ts, v in zip(g.timestamps, g.values) if v is None and first < ts < g.end - OVERLAP}
        gap = {day: gap.get(day, now) for day in missing}                # since when the day has one
        for day in {midnight(ts) for ts in g.timestamps}:
            oldest = min(kept.asked[ts] for ts in range(max(day, g.start), min(day + DAY, g.end + DT), DT))
            due = max(oldest + 3600, gap[day]) if day in gap else oldest + DAY
            assert now <= due + (DAYS + 1) * DT
        kept.follow(g.end)
        differs += not same(g, full(store, now))
    assert 0 < differs < 900                                             # the delay is real, and it ends


# --- when a kept day is read again ----------------------------------------------------------------------------------

def requests(history, store, seconds, start=T0, failed=None):
    """One request per grid step, each answered with one query, and the housekeeping after it, which reads at most one day
    again however often it comes; {wall time: what it asked for}. It may fail only where `failed` collects the errors."""
    out = {}
    for now in range(start + DT, start + seconds + 1, DT):
        asked = len(store.queries)
        assert read(history, store, now).chunks == 1
        for _ in range(2):
            try:
                repeat(history, store, now)
            except (HistoryRefused, HistoryUnavailable) as e:
                failed.append(e)
        tail, *more = store.queries[asked:]
        assert tail[1] == h.watermark(now, DT, SETTLE) and len(more) <= 1
        if more:
            out[now] = more[0]
    return out


def test_a_complete_day_is_read_again_after_24_hours_one_after_each_request():
    changed = {}
    store = Store(lambda ts, now: changed.get(ts, rate(ts)))
    history = rolling(store)
    today = midnight(read(history, store, T0).end)
    point = today - 5 * DT                                               # yesterday, older than any overlap
    changed[point] = 77.0
    again = requests(history, store, DAY + 5 * DT)
    # All four days were read at T0, the newest first. The oldest has left the window by the time its turn comes.
    assert again == {T0 + DAY: (today, today + DAY - DT), T0 + DAY + DT: (today - DAY, today - DT),
                     T0 + DAY + 2 * DT: (h.watermark(T0 + 2 * DT, DT, SETTLE) - (DAYS - 1) * DAY + DT, today - DAY - DT)}
    g = read(history, store, T0 + DAY + 5 * DT)
    i = (point - g.start) // DT
    assert (g.values[i], g.received_at_ms[i]) == (77.0, (T0 + DAY + DT) * 1000)     # exactly with its day's turn
    assert g.received_at_ms[i + 1] == T0 * 1000                          # an unchanged value keeps its first receipt


def test_the_receipt_covers_the_days_that_were_read_again():
    store = Store()
    history = rolling(store)
    read(history, store, T0)
    before = read(history, store, T0 + DAY)
    repeat(history, store, T0 + DAY)
    after = read(history, store, T0 + DAY + 1)                           # the same points, without a query of its own
    assert after.values == before.values and after.chunks == 0 and after.response_sha256 != before.response_sha256


def test_no_day_is_read_again_from_a_store_that_does_not_answer_a_request():
    store = Store()
    history = rolling(store)
    read(history, store, T0)
    read(history, store, T0 + DAY)                                       # one is due
    store.fail = lambda lo, hi: 503
    with pytest.raises(HistoryUnavailable):
        read(history, store, T0 + DAY + DT)
    asked = len(store.queries)
    repeat(history, store, T0 + DAY + DT)
    assert len(store.queries) == asked
    store.fail = None
    assert list(requests(history, store, DT, start=T0 + DAY + DT)) == [T0 + DAY + 2 * DT]       # it has kept its turn


def test_a_day_with_a_gap_is_read_again_after_an_hour_until_it_is_filled():
    filled = T0 + 5 * 3600
    gap = midnight(T0) - 5 * DT
    store = Store(lambda ts, now: None if ts == gap and now < filled else rate(ts))
    history = rolling(store)
    read(history, store, T0)
    again = requests(history, store, 9 * 3600)
    yesterday = (midnight(T0) - DAY, midnight(T0) - DT)
    assert again == {T0 + k * 3600: yesterday for k in range(1, 6)}      # hourly, and not once more after the fill
    g = read(history, store, T0 + 9 * 3600)
    assert same(g, full(store, T0 + 9 * 3600))
    assert g.received_at_ms[(gap - g.start) // DT] == filled * 1000


def test_a_gap_that_has_left_the_window_is_none():
    store = Store()
    history = rolling(store)
    gap = read(history, store, T0).start + 90 * 60                       # an hour and a half before it is too old
    store = Store(lambda ts, now: None if ts == gap else rate(ts))
    history = rolling(store)
    read(history, store, T0)
    assert list(requests(history, store, 10 * 3600)) == [T0 + 3600]


def test_a_day_that_grew_by_tails_gets_its_first_whole_read_after_24_hours():
    store = Store()
    history = rolling(store)
    read(history, store, T0)
    again = requests(history, store, 2 * DAY)
    tomorrow = midnight(T0) + DAY
    begun = tomorrow + DT + 1                                            # the first watermark in it: 00:00
    end = h.watermark(begun + DAY, DT, SETTLE)
    assert end == tomorrow + DAY and again[begun + DAY] == (tomorrow, end - OVERLAP - DT)      # up to the tail's first


def test_what_is_missing_before_the_first_observation_is_a_gap_only_on_days_without_any():
    today = midnight(T0)
    store = Store(lambda ts, now: rate(ts) if ts >= today - DAY // 2 else None)         # the workload is a day old
    history = rolling(store)
    g = read(history, store, T0)
    assert g.missing_count == (today - DAY // 2 - g.start) // DT         # a day without a series is an answer
    again = requests(history, store, 2 * 3600 + 2 * DT)                  # which costs the store next to nothing
    assert [(at - T0, midnight(lo), hi) for at, (lo, hi) in again.items()] == [
        (3600, today - 2 * DAY, today - DAY - DT), (3600 + DT, today - 3 * DAY, today - 2 * DAY - DT),
        (7200, today - 2 * DAY, today - DAY - DT), (7200 + DT, today - 3 * DAY, today - 2 * DAY - DT)]


def test_a_first_read_from_a_store_without_its_old_data_costs_an_hour_not_a_day():
    """The part of it that holds the old days is not connected yet: it answers 200 without them."""
    store = Store(lambda ts, now: None if now < T0 + DT and ts < now - 7200 else rate(ts))
    history = rolling(store)
    assert read(history, store, T0).missing_count > DAY // DT
    requests(history, store, 3600 + DT)
    now = T0 + 3600 + 2 * DT
    g = read(history, store, now)
    lagged = slice(-(DAY // DT) - 1, -(DAY // DT) + OVERLAP // DT)       # what the next forecasts need comes back first
    assert g.values[lagged] == full(store, now).values[lagged]
    repeat(history, store, now)
    requests(history, store, DAYS * DT, start=now)
    now += (DAYS + 1) * DT
    assert same(read(history, store, now), full(store, now))


# --- what the store does not have any more ----------------------------------------------------------------------------

def journaled(history_of):
    """`before` as the service gives it: first receipts, in order."""
    return lambda first, last: [(ts, *history_of[ts]) for ts in sorted(history_of) if first <= ts <= last]


def keep(known, g):
    """What the service's journal takes from a grid: the first receipt of each time."""
    for ts, v, at in zip(g.timestamps, g.values, g.received_at_ms):
        if v is not None:
            known.setdefault(ts, (v, at))


def test_what_a_store_with_a_shorter_retention_drops_stays_and_costs_no_query_more():
    whole, store = Store(), Store(lambda ts, now: rate(ts) if now < T0 + 3600 or ts >= now - DAY else None)
    a, b = rolling(whole), rolling(store)
    read(a, whole, T0), read(b, store, T0)
    assert requests(b, store, 5 * DAY) == requests(a, whole, 5 * DAY)    # a day that is known in full is read once a day
    now = T0 + 5 * DAY + DT
    left, right = read(a, whole, now), read(b, store, now)
    assert same(left, right) and left.received_at_ms == right.received_at_ms and right.missing_count == 0


def test_a_store_that_begins_at_nothing_costs_only_the_minutes_nobody_had_read_yet():
    """A Prometheus without a volume, restarted between two requests."""
    lost_at = T0 + 5 * 3600 + 60
    store = Store(lambda ts, now: rate(ts) if now < lost_at or ts >= lost_at else None)
    history = rolling(store)
    read(history, store, T0)
    requests(history, store, 2 * DAY)
    g = read(history, store, T0 + 2 * DAY + DT)
    newest = h.watermark(lost_at, DT, SETTLE)                            # what the last request before it had read
    assert [ts for ts, v in zip(g.timestamps, g.values) if v is None] == [ts for ts in g.timestamps if newest < ts < lost_at]
    assert all(v in (None, rate(ts)) for ts, v in zip(g.timestamps, g.values))


def test_after_a_restart_too_what_the_store_has_lost_is_there():
    known, store, lost_at = {}, Store(), T0 + 1800
    before = read(rolling(store), store, T0)
    keep(known, before)
    empty = Store(lambda ts, now: rate(ts) if ts >= lost_at else None)
    now = lost_at + 3600
    g = read(rolling(empty, before=journaled(known)), empty, now)
    never = [ts for ts, v in zip(g.timestamps, g.values) if v is None]
    assert never == [ts for ts in g.timestamps if before.end < ts < lost_at]            # nobody ever read those
    assert all(v == rate(ts) for ts, v in zip(g.timestamps, g.values) if v is not None)
    assert {at for ts, at in zip(g.timestamps, g.received_at_ms) if ts <= before.end} == {T0 * 1000}
    # What the store has counts, also against what was read before.
    other = Store(lambda ts, now: rate(ts) + 1)
    assert read(rolling(other, before=journaled(known)), other, now).values == tuple(rate(ts) + 1 for ts in g.timestamps)


def test_a_memory_that_is_wrong_about_the_time_puts_nothing_into_the_history():
    """Off the grid, outside of what was asked for, received after now: the first two are left out, and the receipt is now."""
    empty = Store(lambda ts, now: rate(ts) if ts >= T0 - 3600 else None)
    asked = []

    def before(first, last):
        asked.append((first, last))
        return [(first - DT, 1.0, 1), (first + 1, 2.0, 1), (first, 3.0, (T0 + DAY) * 1000), (last + DT, 4.0, 1)]

    g = read(rolling(empty, before=before), empty, T0)
    got = {ts: (v, at) for ts, v, at in zip(g.timestamps, g.values, g.received_at_ms) if v is not None and ts < T0 - 3600}
    assert got == {first: (3.0, T0 * 1000) for first, _ in asked} and len(asked) == 4
    assert max(g.received_at_ms[-10:]) == T0 * 1000


def test_two_stores_that_take_turns_have_no_gap_between_them():
    """Two Prometheus servers behind one address. Each was restarted once and has a gap of its own."""
    gaps = [(T0 - 10 * 3600, T0 - 8 * 3600), (T0 - 6 * 3600, T0 - 5 * 3600 - 1800)]
    store = Store(lambda ts, now: None if gaps[store.turn][0] <= ts < gaps[store.turn][1] else rate(ts))
    store.turn = 0
    history = rolling(store)
    assert read(history, store, T0).missing_count == 7200 // DT
    store.turn = 1                                                       # it answers when the day is read again
    requests(history, store, 3600 + DT)
    assert read(history, store, T0 + 3600 + 2 * DT).missing_count == 0


@pytest.mark.parametrize("seed", range(8))
def test_nothing_that_was_read_is_ever_missing_again(seed):
    """Losses of the whole past, a shorter retention, deleted values, late samples, corrections, outages and restarts of
    the service: each point is what the last answer that had it said, or after a restart what the journal has."""
    rng = random.Random(300 + seed)
    never, late, corrected, deleted = once(rng, 0.02), once(rng, 0.03), once(rng, 0.02), once(rng, 0.02)
    delay, losses, days = {}, sorted(T0 + rng.randrange(6 * DAY) for _ in range(3)), rng.choice((1, 2, 9))

    def value(ts, now):
        begins = max([x for x in losses if x <= now] + [now - days * DAY])
        if ts < begins or never(ts) or deleted(ts) and now > ts + 7000:
            return None
        if late(ts) and now < ts + delay.setdefault(ts, rng.randrange(SETTLE, 4 * 3600)):
            return None
        return rate(ts) + (1.0 if corrected(ts) and now >= ts + 5 * 3600 else 0.0)

    store, known = Store(value), {}
    history, kept, filled = rolling(store, before=journaled(known)), Kept(store), 0
    for now in random_requests(rng, 700):
        if rng.random() < 0.01:
            history = rolling(store, before=journaled(known))
            kept.restart()
        if rng.random() < 0.03:
            store.fail = lambda lo, hi: throw(TransportFailure("connection refused"))
        try:
            g = read(history, store, now)
        except HistoryUnavailable:
            continue
        finally:
            store.fail = None
        if kept.newest is not None and g.end - kept.newest > DAY:
            kept.restart()
        kept.follow(g.end)
        for ts in g.timestamps:                                          # what no answer since the restart had
            if ts not in kept.held and ts in known:
                kept.held[ts] = known[ts]
        kept.check(g)
        filled += sum(v is not None and store.value(ts, now) is None for ts, v in zip(g.timestamps, g.values))
        keep(known, g)
        repeat(history, store, now)
        kept.follow(g.end)
    assert filled > 1000


def test_the_log_says_once_that_the_store_has_lost_what_it_had(caplog):
    lost_at = T0 + 1800
    store = Store(lambda ts, now: None if now >= lost_at and ts < lost_at else rate(ts))
    history = rolling(store)
    read(history, store, T0)
    requests(history, store, 2 * DAY)
    said = [r.getMessage() for r in caplog.records if "any more" in r.getMessage()]
    assert len(said) == 1 and "shop/web" in said[0] and "the rates that were read before are kept" in said[0]
    caplog.clear()                                                       # a gap that was always there is no loss
    store = Store(lambda ts, now: None if ts < T0 - DAY or T0 - 9000 <= ts < T0 - 1800 else rate(ts))
    history = rolling(store)
    read(history, store, T0)
    requests(history, store, DAY + 7200)
    assert not [r for r in caplog.records if "any more" in r.getMessage()]


UNREADABLE = {"too slow": lambda lo, hi: throw(TransportFailure("exchange exceeded its 20 s deadline")),
              "too many samples": lambda lo, hi: 422, "store broken": lambda lo, hi: 500,
              "several series": lambda lo, hi: answer({hi: 1.0}, series=2)}


@pytest.mark.parametrize("why", UNREADABLE)
def test_a_day_that_cannot_be_read_again_stays_as_it_is_and_holds_up_no_other_day(why):
    """The store follows the workload through a busy day, but does not give that day as a whole any more. Everything a
    forecast needs is there: no request is refused. And the gap of another day is still found filled within the hour."""
    busy, filled = midnight(T0) - DAY, T0 + 30 * 3600
    gap = midnight(T0) + 20 * 3600
    store = Store(lambda ts, now: None if ts == gap and now < filled else rate(ts))
    history, failed = rolling(store), []
    read(history, store, T0)
    store.fail = lambda lo, hi: UNREADABLE[why](lo, hi) if midnight(lo) == busy and hi - lo > OVERLAP else None
    again = requests(history, store, 30 * 3600 + 3600 + DT, failed=failed)
    now = T0 + 31 * 3600 + 2 * DT
    assert same(read(history, store, now), full(Store(store.value), now))
    turns = [at for at, (lo, hi) in again.items() if midnight(lo) == busy]
    assert turns == [T0 + DAY] and len(failed) == 1                      # once a day, like any complete day
    assert str(failed[0]).startswith(f"{time.strftime('%Y-%m-%d', time.gmtime(busy))}: ")       # the log names the day


def test_a_day_with_a_gap_that_cannot_be_read_again_is_tried_every_hour():
    gap = midnight(T0) - 5 * DT
    store = Store(lambda ts, now: None if ts == gap else rate(ts))
    history, failed = rolling(store), []
    read(history, store, T0)
    held = history._days[midnight(gap)].values.copy()
    store.fail = lambda lo, hi: 503 if hi - lo > OVERLAP else None
    assert list(requests(history, store, 3 * 3600, failed=failed)) == [T0 + 3600, T0 + 7200, T0 + 3 * 3600]
    assert len(failed) == 3 and np.array_equal(history._days[midnight(gap)].values, held, equal_nan=True)


# --- a first read that takes longer than one request ----------------------------------------------------------------

def test_a_first_read_goes_on_where_the_deadline_stopped_it():
    store, clock = Store(), [0.0]
    history = rolling(store)
    given = []

    def slow(url, *, deadline_s, max_bytes):                             # each day takes 8 s
        given.append(deadline_s)
        clock[0] += 8.0
        if clock[0] > 20.0:
            raise TransportFailure("exchange exceeded its deadline")
        return store(url, deadline_s=deadline_s, max_bytes=max_bytes)

    history.fetch = slow
    assert history.loading() is None                                     # nothing was asked for yet
    with pytest.raises(HistoryUnavailable) as e:
        read(history, store, T0, deadline_s=20.0, monotonic=lambda: clock[0])
    assert "2 of 4 days" in str(e.value) and "exceeded its deadline" in str(e.value)
    assert given == [20.0, 12.0, 4.0]                                    # one deadline for the whole read
    assert str(history.loading()) == str(e.value)
    done, clock[0] = list(store.queries), 0.0
    seen, history.fetch = [], lambda *a, **kw: (seen.append(str(history.loading())), slow(*a, **kw))[1]
    g = read(history, store, T0 + 60, deadline_s=20.0, monotonic=lambda: clock[0])
    assert "2 of 4 days" in seen[0] and "exceeded its deadline" in seen[0] and "3 of 4 days" in seen[1]   # meanwhile
    assert same(g, full(store, T0 + 60)) and history.loading() is None
    assert store.queries[2:] == [(midnight(T0) - 2 * DAY, midnight(T0) - DAY - DT),
                                 (g.start, midnight(T0) - 2 * DAY - DT)] and done == store.queries[:2]
    seen[:], history.fetch = [], lambda *a, **kw: (seen.append(str(history.loading())), store(*a, **kw))[1]
    read(history, store, T0 + 3 * DAY)                                   # a new start knows of no attempt before it
    assert "0 of 4 days" in seen[0] and "deadline" not in seen[0]


def test_a_first_read_over_several_grid_steps_ends_with_the_tail():
    store = Store()
    history = rolling(store)
    allowed = [1]

    def rationed(lo, hi):
        if not allowed[0]:
            raise TransportFailure("connection refused")
        allowed[0] -= 1

    store.fail = rationed
    for i in range(4):                                                   # one day per request; the fourth one lacks the tail
        with pytest.raises(HistoryUnavailable) as e:
            read(history, store, T0 + i * DT)
        assert (f"{i + 1} of 4 days" in str(e.value)) == (i < 3)
        allowed[0] = 1
    now = T0 + 4 * DT
    g = read(history, store, now)
    assert same(g, full(store, now)) and store.queries[-1] == (h.watermark(T0, DT, SETTLE) + DT - OVERLAP, g.end)


def test_a_store_that_fails_in_the_middle_costs_only_what_is_missing():
    store = Store()
    history = rolling(store)
    refused = midnight(T0) - 2 * DAY
    store.fail = lambda lo, hi: throw(TransportFailure("connection refused")) if lo == refused else None
    for _ in range(3):                                                   # a failure at once is tried again at once
        with pytest.raises(HistoryUnavailable) as e:
            read(history, store, T0)
        assert "connection refused" in str(e.value) and "2 of 4 days" in str(e.value)
    assert len(store.queries) == 2 + 3                                   # the two newest days once, the third one tried
    store.fail = None
    assert same(read(history, store, T0), full(store, T0)) and len(store.queries) == 7


@pytest.mark.parametrize("wrong,took", [(HistoryUnavailable, 20.0), (HistoryRefused, 20.0), (HistoryRefused, 0.2)])
def test_a_first_read_that_gets_nothing_rests_fifteen_times_as_long_as_it_took(wrong, took):
    """A day that does not fit into the deadline will not fit a minute later either: without the rest the store would
    work on it for a third of the time, for nothing. A query it refuses costs it 50 million samples each time, however
    fast."""
    store, clock, asked = Store(), [0.0], []
    history = rolling(store)

    def hopeless(url, *, deadline_s, max_bytes):
        asked.append(minute)
        clock[0] += took
        if wrong is HistoryRefused:
            return 422, b"query processing would load too many samples into memory"
        raise TransportFailure("exchange exceeded its 20 s deadline")

    history.fetch, why = hopeless, {HistoryRefused: "HTTP 422", HistoryUnavailable: "exceeded its 20 s deadline"}[wrong]
    for minute in range(60):                                             # the same answer whether it asked or rests
        with pytest.raises(wrong, match=f"{why}; .* 0 of 4 days so far"):
            read(history, store, T0 + 60 * minute, deadline_s=20.0, monotonic=lambda: clock[0])
        assert isinstance(history.loading(), wrong)
    assert asked == list(range(0, 60, 5))
    minute = -180
    with pytest.raises(wrong):                                           # a clock that was fast does not prolong it
        read(history, store, T0 + 60 * minute, deadline_s=20.0, monotonic=lambda: clock[0])
    history.fetch = store
    with pytest.raises(wrong):
        read(history, store, T0 + 60 * (minute + 4), monotonic=lambda: clock[0])
    assert same(read(history, store, T0 + 60 * (minute + 5), monotonic=lambda: clock[0]), full(store, T0 + 60 * (minute + 5)))
    assert history.loading() is None


# --- refusals: nothing invalid is kept ------------------------------------------------------------------------------

BAD = {"several series": lambda lo, hi: answer({hi: 1.0}, series=2), "off the grid": lambda lo, hi: answer({hi - 60: 1.0}),
       "negative": lambda lo, hi: answer({lo: 1.0, hi: -1.0}), "outside": lambda lo, hi: answer({hi + DT: 1.0}),
       "not a number": lambda lo, hi: answer({lo: 1.0, hi: float("nan")}), "not JSON": lambda lo, hi: b"<html>"}


@pytest.mark.parametrize("bad", BAD)
@pytest.mark.parametrize("place", ["newest day", "middle day", "oldest day", "tail", "repeat"])
def test_an_invalid_answer_is_refused_wherever_it_comes_and_nothing_of_it_stays(place, bad):
    gap = midnight(T0) - 5 * DT
    store = Store(lambda ts, now: None if ts == gap else rate(ts))       # yesterday is due after an hour
    history, now, ask = rolling(store), T0, read
    left = [{"newest day": 1, "middle day": 2, "oldest day": 4, "tail": 1, "repeat": 1}[place]]
    if place in ("tail", "repeat"):
        read(history, store, T0)
        now = T0 + DT
    if place == "repeat":
        now, ask = T0 + 3600, repeat
        read(history, store, now)

    def wrong(lo, hi):
        left[0] -= 1
        return BAD[bad](lo, hi) if left[0] == 0 else None

    store.fail = wrong
    held = str([(d, day.values.tolist(), day.received.tolist()) for d, day in history._days.items()])
    with pytest.raises(HistoryRefused):
        ask(history, store, now)
    assert left[0] == 0
    if place in ("tail", "repeat"):                                      # as if it had not been asked
        assert str([(d, day.values.tolist(), day.received.tolist()) for d, day in history._days.items()]) == held
    store.fail = None
    now += 300                                                           # a first read that got nothing rests that long
    assert same(read(history, store, now), full(store, now))
    assert same(read(history, store, now + DT), full(store, now + DT))


def test_a_refusal_lasts_as_long_as_its_cause_is_in_the_window():
    """Two series at one time (a second exporter): a full read refuses while that time is in the window. The tail does
    not move past it, so neither does the rolling read."""
    store = Store()
    history = rolling(store)
    read(history, store, T0)
    double = T0 // DT * DT + 2 * DT
    store.fail = lambda lo, hi: answer({hi: 1.0}, series=2) if lo <= double <= hi else None
    read(history, store, T0 + DT)
    for i in range(3, 40):
        with pytest.raises(HistoryRefused):
            read(history, store, T0 + i * DT)
    store.fail = None                                                    # the second one is gone from the store
    assert same(read(history, store, T0 + 40 * DT), full(store, T0 + 40 * DT))


@pytest.mark.parametrize("bad", [dict(interval_s=420), dict(history_seconds=DAY + 1), dict(history_seconds=29 * DAY),
                                 dict(settlement_s=-1)])
def test_the_parameters_are_those_of_a_full_read(bad):
    with pytest.raises(ValueError):
        rolling(Store(), **bad)
    with pytest.raises(ValueError):
        full(Store(), T0, **bad)


# --- time -----------------------------------------------------------------------------------------------------------

def test_a_pause_of_more_than_a_day_starts_again():
    store = Store()
    history = rolling(store)
    read(history, store, T0)
    for pause, queries in ((DAY, 2), (DAY + DT, 4)):                     # a tail of a day and the overlap; then every day again
        asked, now = len(store.queries), history._newest + SETTLE + pause + 1
        assert same(read(history, store, now), full(store, now)) and len(store.queries) - asked == queries


@pytest.mark.parametrize("gap,queries", [(23 * 3600 + 40 * 60, 1), (23 * 3600 + 41 * 60, 2), (23 * 3600 + 59 * 60, 2), (DAY, 2)])
def test_no_query_asks_for_more_than_a_day_of_points(gap, queries):
    """Codex's probe, a minute grid and an overlap of twenty minutes: after a pause of almost a day the new points and the
    overlap are more than a day together, up to 1,460 points."""
    store, size = Store(), dict(interval_s=60, history_seconds=DAYS * DAY)
    history = rolling(store, **size)

    def ask(now):
        store.now = now
        return history.read(now=now, overlap_s=1200, receipt_ms=lambda: now * 1000)

    first = ask(T0)
    asked, now = len(store.queries), T0 + gap
    g = ask(now)
    assert g.end - first.end == gap and same(g, full(store, now, **size)) and g.chunks == queries
    tail = store.queries[asked:]
    assert len(tail) == queries and (tail[0][0], tail[-1][1]) == (first.end + 60 - 1200, g.end)
    assert sum((hi - lo) // 60 + 1 for lo, hi in tail) == (gap + 1200) // 60          # each point once
    assert max((hi - lo) // 60 + 1 for lo, hi in store.queries) == DAY // 60


def test_a_long_tail_that_stops_half_way_goes_on_there():
    store = Store()
    history = rolling(store)
    newest = read(history, store, T0).end
    now, asked = T0 + DAY, len(store.queries)
    store.fail = lambda lo, hi: throw(TransportFailure("connection refused")) if hi == newest + DAY else None
    with pytest.raises(HistoryUnavailable):
        read(history, store, now)
    store.fail = None
    g = read(history, store, now)
    assert same(g, full(store, now)) and g.chunks == 1
    half = newest + DT - OVERLAP + DAY - DT                               # the last time of a whole day of points
    assert store.queries[asked:] == [(newest + DT - OVERLAP, half), (half + DT, g.end), (half + DT - OVERLAP, g.end)]


def test_a_clock_that_steps_back_starts_again():
    # At a clock three hours fast the store is asked for points that do not exist yet: they came back as missing.
    real = [T0]
    store = Store(lambda ts, now: rate(ts) if ts <= real[0] else None)
    history = rolling(store)
    for i in range(40):
        real[0] = T0 + i * DT
        read(history, store, real[0] + 3 * 3600)
    for i in range(40, 60):                                              # corrected: every grid is the full read's
        real[0] = T0 + i * DT
        assert same(read(history, store, real[0]), full(store, real[0])), i
    asked = len(store.queries)
    real[0] += DT
    read(history, store, real[0])
    assert len(store.queries) == asked + 1                               # and it started again only once


@pytest.mark.parametrize("seed", range(4))
def test_it_knows_beforehand_whether_a_read_needs_whole_days(seed):
    """there() decides who reads: a first read is not for a request to do, and nobody waits for one that is not needed."""
    rng, store, seen = random.Random(300 + seed), Store(), []
    history, now = rolling(store), T0
    load, loaded = history._load, []
    history._load = lambda *a: loaded.append(None) or loaded.append(load(*a)) or loaded[-1]
    for _ in range(300):
        there, down = history.there(now), rng.random() < 0.1
        assert history.there(now) == there
        loaded.clear()
        store.fail = (lambda lo, hi: throw(TransportFailure("down")) if rng.random() < 0.5 else None) if down else None
        try:
            read(history, store, now)
        except HistoryUnavailable:                                       # in the first read (None: it has not returned), or in the tail
            pass
        assert there == (loaded[-1] == 0)
        seen.append(there)
        x = rng.random()
        now += DT if x < 0.5 else rng.randrange(DT, 3 * 3600) if x < 0.6 else rng.randrange(20 * 3600, 30 * 3600) if x < 0.8 else \
            -rng.randrange(1, 200)
    assert 40 < sum(seen) < 260
    assert not rolling(store).there(T0)


# --- two requests at the same time ----------------------------------------------------------------------------------

def in_threads(*work):
    out = [None] * len(work)

    def run(i):
        try:
            out[i] = work[i]()
        except Exception as e:                                           # noqa: BLE001 - compared by the test
            out[i] = e
    threads = [threading.Thread(target=run, args=(i,)) for i in range(len(work))]
    for t in threads:
        t.start()
    return threads, out


def test_two_requests_for_one_history_never_ask_twice():
    store, entered, go = Store(), threading.Event(), threading.Event()
    history = rolling(store)
    store.fail = lambda lo, hi: (entered.set(), go.wait(10)) and None
    threads, out = in_threads(*[lambda: read(history, store, T0)] * 6)
    assert entered.wait(10)
    go.set()
    for t in threads:
        t.join(20)
    want = full(store, T0)
    assert all(same(g, want) for g in out) and len(store.queries) == 4     # one first read for all six
    threads, out = in_threads(*[lambda: read(history, store, T0 + DT)] * 6)
    for t in threads:
        t.join(20)
    want = full(store, T0 + DT)
    assert all(same(g, want) for g in out) and len(store.queries) == 5     # and one tail


def test_many_threads_over_time_never_corrupt_the_history():
    store = Store(lambda ts, now: None if ts % (17 * DT) == 0 else rate(ts))
    history, wrong = rolling(store), []

    def work(seed):
        rng = random.Random(seed)
        for i in range(60):
            now = T0 + i * DT + rng.randrange(40)
            g = history.read(now=now, overlap_s=OVERLAP)
            if not same(g, full(store, now)):
                wrong.append((seed, i))
    threads = [threading.Thread(target=work, args=(s,)) for s in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(60)
    assert not any(t.is_alive() for t in threads) and wrong == []


def test_a_waiting_request_gives_up_at_its_deadline_and_other_histories_go_on():
    store, entered, go = Store(), threading.Event(), threading.Event()
    slow, other = rolling(store), Store()
    store.fail = lambda lo, hi: (entered.set(), go.wait(10)) and None
    threads, _ = in_threads(lambda: read(slow, store, T0))
    try:
        assert entered.wait(10)
        with pytest.raises(HistoryUnavailable, match="another request"):
            read(slow, store, T0, deadline_s=0.05)
        assert same(read(rolling(other), other, T0, deadline_s=5.0), full(other, T0))      # not behind the slow store
    finally:
        go.set()
        threads[0].join(20)
    assert same(read(slow, store, T0), full(store, T0)) and len(store.queries) == 4


def test_requests_go_on_while_a_day_is_read_again():
    """The store takes its time for the whole day; the requests of that very history do not wait, and what they get
    meanwhile stays."""
    gap, entered, go = midnight(T0) - 5 * DT, threading.Event(), threading.Event()
    store = Store(lambda ts, now: None if ts == gap and now < T0 + 3600 else rate(ts))
    history = rolling(store)
    read(history, store, T0)
    now = T0 + 3600
    read(history, store, now)
    store.fail = lambda lo, hi: (entered.set(), go.wait(10)) and None if hi - lo > OVERLAP else None
    threads, out = in_threads(lambda: repeat(history, store, now))
    try:
        assert entered.wait(10)
        for i in range(1, 20):
            g = history.read(now=now + i * DT, overlap_s=OVERLAP, deadline_s=1.0, receipt_ms=lambda: 7)
            assert g.end == h.watermark(now + i * DT, DT, SETTLE) and g.missing_count == 1 and g.chunks == 1
    finally:
        go.set()
        threads[0].join(20)
    assert out == [None] and len(store.queries) == 4 + 1 + 1 + 19        # that day was not asked for twice
    assert same(read(history, store, now + 19 * DT), full(store, now + 19 * DT))


def test_a_day_that_comes_back_after_a_new_start_is_dropped():
    """The clock was three hours fast and is corrected while a day is read again: the answer belongs to the old history."""
    store = Store(lambda ts, now: None if ts % (17 * DT) == 0 else rate(ts))
    history = rolling(store)
    read(history, store, T0)
    read(history, store, T0 + 3 * 3600)                                  # every day has a gap: one is due

    def corrected(lo, hi):
        store.fail = None
        read(history, store, T0 + 60)
        return answer({ts: 1.0 for ts in range(lo, hi + 1, DT)})

    store.fail = corrected
    repeat(history, store, T0 + 3 * 3600)
    assert store.fail is None                                            # the new start came in between
    g = read(history, store, T0 + 60)
    assert same(g, full(store, T0 + 60)) and 1.0 not in g.values


# --- in the service ---------------------------------------------------------------------------------------------------

from fastapi.testclient import TestClient  # noqa: E402

from api import statistical  # noqa: E402
from forecasting import contracts as c  # noqa: E402
from forecasting import service as service_module  # noqa: E402
from forecasting import statistical as S  # noqa: E402
from forecasting.service import ServiceError  # noqa: E402
from forecasting.store import StoreError  # noqa: E402
from tests import test_statistical_service as t  # noqa: E402
from tests.test_forecaster_slots import Cluster  # noqa: E402

GRACE = 600                                     # spec.prediction.outcomeGraceSeconds' default
TAIL = (t.LEAD + GRACE) // t.DT + 1             # points: the overlap and the new one


class Prom(t.Backend):
    """The service tests' backend, with its queries recorded as (first, last); it refuses those of whole days in `heavy`."""

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.queries, self.heavy = [], set()

    def __call__(self, url, **kw):
        q = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query))
        lo, hi = int(q["start"]), int(q["end"])
        self.queries.append((lo, hi))
        if hi - lo > DAY // 2 and midnight(lo) in self.heavy:
            return 422, b'{"status":"error","error":"query processing would load too many samples into memory"}'
        return super().__call__(url, **kw)


def all_due(svc):
    """As if 24 hours had passed since the kept days were read."""
    for history in svc._histories.values():
        for day in history._days.values():
            day.asked_s -= DAY


def refused(call):
    with pytest.raises(ServiceError) as e:
        call()
    return e.value


def test_a_forecast_costs_one_small_query_after_the_first(tmp_path):
    prom = Prom()
    svc, clock = t.make(tmp_path, backend=prom)
    t.ask(svc, clock, t.T0 + t.DT)
    assert len(prom.queries) == 3                                        # two days of history touch three UTC days
    for i in range(2, 40):
        t.ask(svc, clock, t.T0 + i * t.DT)
        assert [(hi - lo) // t.DT + 1 for lo, hi in prom.queries[i + 1:]] == [TAIL]
    svc.close()


def test_a_released_or_replaced_registration_takes_its_history_with_it(tmp_path):
    prom, cluster, clock = Prom(), Cluster({"pa-0": "uid-0", "pa-1": "uid-1"}), None
    svc, clock = t.make(tmp_path, reader=cluster, backend=prom, max_autoscalers=2, slot_idle_seconds=3600)

    def ask(name, uid, i):
        clock.set(max(clock.now_ms(), (t.T0 + i * t.DT) * 1000 + 10_000))
        return svc.predict(dict(t.body(t.T0 + i * t.DT), autoscaler_name=name, autoscaler_uid=uid))

    ask("pa-0", "uid-0", 1)
    ask("pa-1", "uid-1", 1)
    first = dict(svc._histories)
    assert set(first) == set(svc._recorded) == {("shop", "pa-0"), ("shop", "pa-1")}
    ask("pa-0", "uid-0", 2)
    assert svc._histories == first
    cluster.live["pa-0"] = "uid-0b"                                      # deleted and created again
    prom.queries.clear()
    ask("pa-0", "uid-0b", 3)
    assert svc._histories[("shop", "pa-0")] is not first[("shop", "pa-0")] and len(prom.queries) == 3
    del cluster.live["pa-0"]                                             # deleted
    refused(lambda: ask("pa-0", "uid-0b", 4))
    assert set(svc._histories) == {("shop", "pa-1")}
    cluster.live["pa-0"] = "uid-0c"
    ask("pa-0", "uid-0c", 20)                                            # pa-1 has been idle for an hour and a half
    assert set(svc._histories) == set(svc._recorded) == {("shop", "pa-0")}
    svc.close()


def test_a_request_whose_registration_is_gone_leaves_no_history_behind(tmp_path):
    prom, cluster = Prom(), Cluster({"web-pa": "pa-uid"})
    svc, clock = t.make(tmp_path, reader=cluster, backend=prom)
    admit = svc._admit

    def released_meanwhile(bound, now_ms):
        token = admit(bound, now_ms)
        svc._release("shop", "web-pa", "not_found")
        return token

    svc._admit = released_meanwhile
    e = refused(lambda: t.ask(svc, clock, t.T0))
    assert (e.status, e.reason) == (503, "IdentityMismatch") and prom.queries == [] and svc._histories == {}
    svc._admit = admit
    prom.on_fetch = lambda: svc._release("shop", "web-pa", "not_found")  # ... or while it reads
    e = refused(lambda: t.ask(svc, clock, t.T0))
    assert (e.status, e.reason) == (503, "IdentityMismatch") and svc._histories == {}
    svc.close()


@pytest.mark.parametrize("change,kept", [
    (dict(sampleIntervalSeconds=600), False), (dict(historyDays=3), False), (dict(settlementSeconds=60), False),
    ("query", False), (dict(outcomeGraceSeconds=900), True), (dict(updateIntervalSeconds=600), True)])
def test_a_changed_query_grid_length_or_settlement_starts_a_new_history(tmp_path, change, kept, monkeypatch):
    prom, reader = Prom(), t.Reader()
    svc, clock = t.make(tmp_path, reader=reader, backend=prom)
    t.ask(svc, clock, t.T0)
    before = svc._histories[("shop", "web-pa")]
    if change == "query":
        monkeypatch.setattr(t, "QUERY", t.QUERY.replace("5m", "2m"))
        monkeypatch.setattr(t, "SHA", hashlib.sha256(t.QUERY.encode()).hexdigest())
        change = {}
    reader.pa = t.pa_object(prediction=dict(t.PREDICTION, **change))
    origin = t.T0 + 2 * t.DT
    clock.set(origin * 1000 + 10_000)
    wire = svc.predict(t.body(origin, c.resolve_settings(reader.pa).fingerprint()))
    after = svc._histories[("shop", "web-pa")]
    assert (after is before) == kept
    fresh, _ = t.make(tmp_path / "fresh", reader=reader, clock=clock)    # what a service that knows nothing answers
    again = fresh.predict(t.body(origin, c.resolve_settings(reader.pa).fingerprint()))
    assert wire["point_rps"] == again["point_rps"] and wire["input_end"] == again["input_end"]
    svc.close()


def test_while_the_history_is_loaded_the_answer_says_how_far_it_is(tmp_path):
    prom = Prom()
    svc, clock = t.make(tmp_path, backend=prom)
    assert svc.loading(t.body(t.T0 + t.DT)) is None and svc.loading([]) is None and svc.loading({"namespace": []}) is None
    seen = []

    def slow():                                                          # the third day does not arrive in time
        seen.append(svc.loading(t.body(t.T0 + t.DT)))
        if len(seen) == 3:
            raise TransportFailure("exchange exceeded its 4 s deadline")

    prom.on_fetch = slow
    e = refused(lambda: t.ask(svc, clock, t.T0 + t.DT))
    assert (e.status, e.reason) == (503, "DataUnavailable")
    assert "2 of 3 days so far" in e.message and "exceeded its 4 s deadline" in e.message
    assert [f"{i} of 3 days so far" in seen[i].message for i in range(3)] == [True] * 3
    assert svc.store.issuances() == []
    again = svc.loading(t.body(t.T0))
    assert (again.status, again.reason, again.message) == (e.status, e.reason, e.message)
    prom.queries.clear()
    r = c.response_from_wire(t.ask(svc, clock, t.T0 + 2 * t.DT))         # a decision later: the last day and the tail
    assert len(prom.queries) == 2 and r.point_rps == tuple(t.rps(ts - DAY) for ts in r.target_timestamps)
    assert svc.loading(t.body(t.T0 + t.DT)) is svc.loading(dict(t.body(t.T0), autoscaler_name="another-pa")) is None
    svc.close()


def test_over_http_a_slow_first_read_is_reported_and_found_done_later(tmp_path, monkeypatch):
    """The app, the service and the reader together, on both routes: each request hears the progress in time, the reading
    goes on, and nothing is read twice."""
    monkeypatch.setattr(h.FirstReads, "ANSWER_SECONDS", 0.1)
    go, prom = threading.Event(), Prom()
    prom.on_fetch = lambda: len(prom.queries) == 2 and go.wait(20)       # the second day takes long
    svc, clock = t.make(tmp_path, backend=prom)
    clock.set((t.T0 + t.DT) * 1000 + 10_000)
    with TestClient(statistical.create_app({}, service_factory=lambda: svc)) as http:
        for route in ("/v2/predict", "/v2/history"):
            r = http.post(route, json=t.body(t.T0 + t.DT))
            assert (r.status_code, r.json()["detail"]) == (503, {"error": "DataUnavailable", "message": (
                "history unavailable: the history is being loaded from the metrics store: 1 of 3 days so far")})
        go.set()
        for route in ("/v2/predict", "/v2/history"):
            for _ in range(100):
                r = http.post(route, json=t.body(t.T0 + t.DT))
                if r.status_code == 200:
                    break
                time.sleep(0.05)
            assert r.status_code == 200, r.text
        assert len(prom.queries) == 3 and len(svc.store.issuances()) == 1


def test_twenty_autoscalers_that_load_at_once_all_hear_it_and_then_have_their_history(tmp_path):
    """After an upgrade every history is read again. The operator asks for one autoscaler after the other, and all of them
    may wait 5 s together. Four are read at the same time; the others hear how many are before them, and are read
    without being asked for again."""
    go, prom, cluster = threading.Event(), Prom(), Cluster({f"pa-{i:02d}": f"uid-{i}" for i in range(20)})
    prom.on_fetch = lambda: go.wait(20)
    svc, clock = t.make(tmp_path, reader=cluster, backend=prom, max_autoscalers=20)
    clock.set((t.T0 + t.DT) * 1000 + 10_000)

    def ask(http, name):
        return http.post("/v2/predict", json=dict(t.body(t.T0 + t.DT), autoscaler_name=name, autoscaler_uid=cluster.live[name]))

    with TestClient(statistical.create_app({"FORECAST_ADMISSION": "1"}, service_factory=lambda: svc)) as http:
        begun, said = time.monotonic(), []
        for name in cluster.live:
            r = ask(http, name)
            assert (r.status_code, r.json()["detail"]["error"]) == (503, "DataUnavailable")
            said.append(r.json()["detail"]["message"].removeprefix("history unavailable: "))
        assert time.monotonic() - begun < 5
        assert said == ["the history is being loaded from the metrics store: 0 of 3 days so far"] * 4 + [
            f"the history is loaded after those of other autoscalers ({i})" for i in range(4, 20)]
        assert len(prom.queries) == 4
        go.set()
        for _ in range(200):
            if len(prom.queries) == 60 and not svc._first_reads._jobs:
                break
            time.sleep(0.05)
        assert len(prom.queries) == 60                                   # three days for each, and nobody has asked again
        assert [ask(http, name).status_code for name in cluster.live] == [200] * 20 and len(prom.queries) == 60


def test_nothing_is_read_twice_however_many_ask(tmp_path, monkeypatch):
    """Forty autoscalers and eight threads that ask for all of them again and again: three queries for each, and not one more."""
    monkeypatch.setattr(h.FirstReads, "ANSWER_SECONDS", 0.01)
    prom, cluster = Prom(), Cluster({f"pa-{i:02d}": f"uid-{i}" for i in range(40)})
    prom.on_fetch = lambda: time.sleep(0.01)
    svc, clock = t.make(tmp_path, reader=cluster, backend=prom, max_autoscalers=40)
    clock.set((t.T0 + t.DT) * 1000 + 10_000)
    answered, until = set(), time.monotonic() + 60

    def ask(seed):
        names = random.Random(seed).sample(sorted(cluster.live), 40)
        while len(answered) < 40 and time.monotonic() < until:
            for name in names:
                with contextlib.suppress(ServiceError):
                    svc.predict(dict(t.body(t.T0 + t.DT), autoscaler_name=name, autoscaler_uid=cluster.live[name]))
                    answered.add(name)

    threads = [threading.Thread(target=ask, args=(seed,)) for seed in range(8)]
    for x in threads:
        x.start()
    for x in threads:
        x.join(90)
    svc.close()
    assert len(answered) == 40 and len(prom.queries) == 120


def test_a_request_whose_history_is_there_is_answered_while_others_are_loaded(tmp_path):
    """A first read holds no place for requests: with one place, four histories that hang, and more of them waiting."""
    prom, cluster = Prom(), Cluster({f"pa-{i}": f"uid-{i}" for i in range(7)})
    svc, clock = t.make(tmp_path, reader=cluster, backend=prom)
    go = threading.Event()
    with TestClient(statistical.create_app({"FORECAST_ADMISSION": "1"}, service_factory=lambda: svc)) as http:
        def ask(i, step):
            clock.set((t.T0 + step * t.DT) * 1000 + 10_000)
            return http.post("/v2/predict", json=dict(t.body(t.T0 + step * t.DT), autoscaler_name=f"pa-{i}", autoscaler_uid=f"uid-{i}"))

        assert ask(0, 1).status_code == 200
        prom.on_fetch = lambda: threading.current_thread().name.startswith("first-read") and go.wait(20)
        assert [ask(i, 1).status_code for i in range(1, 7)] == [503] * 6
        assert [ask(0, step).status_code for step in (2, 3)] == [200, 200]
        go.set()


def test_a_request_gives_its_place_back_before_the_operator_has_given_it_up(tmp_path):
    """A store that stops answering for one autoscaler. Its requests end after 4.5 seconds, for the operator hears nothing after
    five; the first read, for which no request waits, has its 20 seconds."""
    asked = []

    class Slow(Prom):
        def __call__(self, url, **kw):
            asked.append(kw["deadline_s"])
            return super().__call__(url, **kw)

    svc, clock = t.make(tmp_path, backend=Slow())
    t.ask(svc, clock, t.T0 + t.DT)
    assert len(asked) == 3 and min(asked) > 15
    t.ask(svc, clock, t.T0 + 2 * t.DT)
    assert len(asked) == 4 and 4 < asked[-1] <= 4.5
    svc.close()


def test_who_asks_again_and_again_holds_up_no_other_first_read(tmp_path, monkeypatch):
    """One read for one history, however often it is asked for: the readers are four."""
    monkeypatch.setattr(h.FirstReads, "ANSWER_SECONDS", 0.05)
    go, prom, cluster = threading.Event(), Prom(), Cluster({"pa-0": "uid-0", "pa-1": "uid-1"})
    prom.on_fetch = lambda: len(prom.queries) == 1 and go.wait(20)       # the very first query hangs
    svc, clock = t.make(tmp_path, reader=cluster, backend=prom)
    clock.set((t.T0 + t.DT) * 1000 + 10_000)

    def ask(name):
        return svc.predict(dict(t.body(t.T0 + t.DT), autoscaler_name=name, autoscaler_uid=cluster.live[name]))

    for _ in range(6):
        assert "0 of 3 days so far" in refused(lambda: ask("pa-0")).message
    monkeypatch.setattr(h.FirstReads, "ANSWER_SECONDS", 10)
    assert ask("pa-1")["point_rps"]
    go.set()
    assert ask("pa-0")["point_rps"]
    svc.close()


def test_who_waits_for_a_first_read_hears_it_and_who_is_deleted_or_changed_is_not_read(tmp_path, monkeypatch):
    prom, cluster = Prom(), Cluster({f"pa-{i}": f"uid-{i}" for i in range(12)})
    svc, clock = t.make(tmp_path, reader=cluster, backend=prom, max_autoscalers=12)
    go = threading.Event()
    prom.on_fetch = lambda: go.wait(20)
    clock.set((t.T0 + t.DT) * 1000 + 10_000)

    def requests():
        return [dict(t.body(t.T0 + t.DT), autoscaler_name=f"pa-{i}", autoscaler_uid=f"uid-{i}") for i in range(12)]

    bodies = requests()
    try:
        for body in bodies[:11]:
            refused(lambda: svc.predict(body))
        # What they hear when every place for a request is taken, too: the four that are read, those behind them, and a new one.
        said = [str(getattr(svc.loading(body), "message", None)).removeprefix("history unavailable: ") for body in bodies]
        assert said == ["the history is being loaded from the metrics store: 0 of 3 days so far"] * 4 + [
            f"the history is loaded after those of other autoscalers ({i})" for i in range(4, 12)]
        for i in range(3, 10):                                           # one of them is read now, the others wait
            del cluster.live[f"pa-{i}"]
            refused(lambda: svc.predict(bodies[i]))
        assert "after those of other autoscalers (4)" in svc.loading(bodies[10]).message
        monkeypatch.setattr(t, "PREDICTION", dict(t.PREDICTION, historyDays=3))      # changed while it waits: a new history
        bodies = requests()
        assert "after those of other autoscalers (4)" in refused(lambda: svc.predict(bodies[10])).message
    finally:
        go.set()
    for _ in range(400):
        if not svc._first_reads._jobs:
            break
        time.sleep(0.02)
    assert len(prom.queries) == 4 * 3 + 4 and svc._first_reads._jobs == {}           # what has begun goes on to its end
    assert svc.predict(bodies[10])["point_rps"] and len(prom.queries) == 4 * 3 + 4
    svc._first_reads.close()
    assert "the service is stopping" in refused(lambda: svc.predict(bodies[11])).message
    svc.close()


def test_a_stop_and_a_new_history_at_the_same_moment(monkeypatch):
    """One history is read, one waits, and while the service stops a request comes for a third. It is read, or the request hears
    that the service stops; the stop ends either way."""
    monkeypatch.setattr(h.FirstReads, "AT_ONCE", 1)
    monkeypatch.setattr(h.FirstReads, "ANSWER_SECONDS", 0)
    reads, go, asking, said = h.FirstReads(), threading.Event(), threading.Event(), []

    def hangs(url, *, deadline_s, max_bytes):
        go.wait(20)
        raise TransportFailure("exchange exceeded its 20 s deadline")

    def ask():
        with pytest.raises(HistoryUnavailable) as e:
            reads.wait_for(rolling(hangs), now=T0, overlap_s=OVERLAP)
        said.append(str(e.value))

    ask()
    ask()
    submit = reads._pool.submit
    reads._pool.submit = lambda *a: (asking.set(), time.sleep(0.3)) and submit(*a)       # the stop begins in this moment
    threads = [threading.Thread(target=ask, daemon=True), threading.Thread(target=reads.close, daemon=True)]
    try:
        threads[0].start()
        assert asking.wait(10)
        threads[1].start()
        for thread in threads:
            thread.join(10)
        assert not any(thread.is_alive() for thread in threads), "the stop and the request wait for each other"
        ask()
        assert len(said) == 4 and said[-1] == "the service is stopping"
    finally:
        go.set()


def test_the_store_rests_from_the_read_on_and_not_from_the_request(monkeypatch):
    """Of many histories in a queue the last is asked for minutes before it is read."""
    clock = [1000.0]
    monkeypatch.setattr(h, "time", types.SimpleNamespace(monotonic=lambda: clock[0], time_ns=time.time_ns))
    monkeypatch.setattr(h.FirstReads, "AT_ONCE", 1)

    def hangs(url, *, deadline_s, max_bytes):
        clock[0] += 20
        raise TransportFailure("exchange exceeded its 20 s deadline")

    reads, waiting = h.FirstReads(), [rolling(hangs) for _ in range(30)]
    begin, first = threading.Event(), waiting[0].read
    waiting[0].read = lambda **kw: begin.wait(20) and first(**kw)
    monkeypatch.setattr(h.FirstReads, "ANSWER_SECONDS", 0)
    for history in waiting:                                              # all in the same second, as after a start
        with pytest.raises(HistoryUnavailable):
            reads.wait_for(history, now=T0, overlap_s=OVERLAP, monotonic=lambda: clock[0])
    begin.set()
    reads._pool.shutdown()
    assert [history._load_from_s - T0 for history in waiting] == [20 * i + 15 * 20 for i in range(30)]


def test_a_first_read_that_fails_for_an_unforeseen_reason_is_in_the_log(tmp_path, caplog):
    """A store that is down, or refuses the query, is no fault of this service: the next request hears why."""
    prom = Prom()
    svc, clock = t.make(tmp_path, backend=prom)

    def down():
        raise TransportFailure("connection refused")

    prom.on_fetch = down
    assert "connection refused" in refused(lambda: t.ask(svc, clock, t.T0)).message

    def broken():
        raise RuntimeError("can't start new thread")

    prom.on_fetch = broken
    with pytest.raises(RuntimeError):
        t.ask(svc, clock, t.T0 + t.DT)
    prom.on_fetch = None
    assert t.ask(svc, clock, t.T0 + t.DT)["point_rps"]
    svc._first_reads._pool.shutdown()                # what became of a read is noted after its answer
    [r] = [r for r in caplog.records if r.levelname == "ERROR"]
    assert r.getMessage() == "a history could not be read" and "can't start new thread" in str(r.exc_info[1])
    svc.close()


def test_a_day_the_store_refuses_costs_no_forecast_and_a_warning(tmp_path, caplog):
    """The store followed a busy day point by point, and refuses the query for all of it a day later."""
    prom = Prom()
    svc, clock = t.make(tmp_path, backend=prom)
    t.ask(svc, clock, t.T0 + t.DT)
    busy = midnight(t.T0 - DAY)
    prom.heavy = {busy}
    all_due(svc)
    for i in range(2, 8):
        r = c.response_from_wire(t.ask(svc, clock, t.T0 + i * t.DT))
        assert r.point_rps == tuple(t.rps(ts - DAY) for ts in r.target_timestamps)
        svc.maintain()
    assert sum(hi - lo > DAY // 2 and midnight(lo) == busy for lo, hi in prom.queries) == 2      # first read, one repeat
    [w] = [rec.getMessage() for rec in caplog.records if "recorded day" in rec.getMessage()]
    assert "shop/web-pa" in w and time.strftime("%Y-%m-%d", time.gmtime(busy)) in w and "HTTP 422" in w
    svc.close()


def test_no_forecast_waits_for_the_days_that_are_read_again(tmp_path):
    """24 hours after a common start every kept day of every autoscaler is due, and the store needs seconds for each."""
    prom, cluster = Prom(), Cluster({f"pa-{i}": f"uid-{i}" for i in range(4)})
    svc, clock = t.make(tmp_path, reader=cluster, backend=prom)

    def round_(i):
        clock.set(max(clock.now_ms(), (t.T0 + i * t.DT) * 1000 + 10_000))
        for name, uid in cluster.live.items():
            svc.predict(dict(t.body(t.T0 + i * t.DT), autoscaler_name=name, autoscaler_uid=uid))

    round_(1)
    all_due(svc)
    round_(2)
    held, entered, go, main = [], threading.Event(), threading.Event(), threading.get_ident()

    def slow():                                                          # everything but the requests of this thread
        if threading.get_ident() != main:
            held.append(prom.queries[-1])
            entered.set()
            assert go.wait(20)

    prom.on_fetch = slow
    threads, out = in_threads(svc.maintain)
    try:
        assert entered.wait(10)
        for i in range(3, 6):
            round_(i)                                                    # it would hang here
        assert len(held) == 1                                            # one such query at a time
    finally:
        go.set()
        threads[0].join(20)
    assert out == [None] and [hi - lo > DAY // 2 for lo, hi in held] == [True] * 4      # and one day for each autoscaler
    before = len(prom.queries)
    svc._closing.set()
    round_(6)
    svc.maintain()                                                       # a service that stops begins no more of them
    assert len(prom.queries) == before + 4
    svc.close()


def test_the_app_reads_a_recorded_day_again_by_itself(tmp_path):
    prom = Prom()
    svc, clock = t.make(tmp_path, backend=prom)
    with TestClient(statistical.create_app({}, service_factory=lambda: svc, maintenance_seconds=0.01)) as http:
        for i in (1, 2):
            clock.set((t.T0 + i * t.DT) * 1000 + 10_000)
            assert http.post("/v2/predict", json=t.body(t.T0 + i * t.DT)).status_code == 200
            all_due(svc)
        deadline = time.monotonic() + 10
        while len(prom.queries) < 3 + 1 + 1 and time.monotonic() < deadline:
            time.sleep(0.01)
        lo, hi = prom.queries[-1]
        assert len(prom.queries) == 5 and hi - lo > DAY // 2


@pytest.mark.parametrize("grace,late,scored", [(600, 1500, True), (600, 1800, False), (1500, 2400, True),
                                               (1500, 2700, False)])
def test_a_late_sample_still_counts_as_the_truth_of_every_open_window(tmp_path, grace, late, scored):
    """The overlap's length: a window closes at its end + settlement + grace. A sample of its first target may be one
    lead later than that of its last, so the tail reaches back over the lead and the grace."""
    pa = t.pa_object(prediction=dict(t.PREDICTION, outcomeGraceSeconds=grace))
    settings, prom = c.resolve_settings(pa).fingerprint(), Prom()
    svc, clock = t.make(tmp_path, reader=t.Reader(pa), backend=prom)
    point = t.T0 + 6 * t.DT                                              # the first target of the window from T0 + 5
    prom.missing = {point}
    for i in range(18):
        now = t.T0 + i * t.DT
        if now + 10 >= point + late:
            prom.missing = set()
        clock.set(now * 1000 + 10_000)
        r = c.response_from_wire(svc.predict(t.body(now, settings)))
    first = next(i for i in svc.store.issuances() if i.key.decision_origin == point - t.DT)
    # its end is point + 900, so its truth deadline is point + 1620 or point + 2520
    outcome = {o.issuance_id: o for o in svc.store.outcomes_after(r.calibration_epoch, 0)}[first.issuance_id]
    assert outcome.status == ("scored" if scored else "unscorable")
    svc.close()


def test_the_recorded_days_come_from_the_history_a_forecast_keeps(tmp_path):
    """/v2/history is asked right after a forecast, once a day and after a restart of the operator: it must not make the
    store read 14 days again, nor the service keep them twice."""
    prom = Prom()
    svc, clock = t.make(tmp_path, backend=prom)
    t.ask(svc, clock, t.T0 + t.DT)
    kept = dict(svc._histories)
    prom.queries.clear()
    assert len(svc.history(t.body(t.T0 + t.DT))["rps"]) == 2 * DAY // t.DT and prom.queries == []
    clock.set((t.T0 + 2 * t.DT) * 1000 + 10_000)
    svc.history(t.body(t.T0 + 2 * t.DT))                                 # a decision later: the tail ...
    t.ask(svc, clock, t.T0 + 2 * t.DT)                                   # ... which the forecast then finds
    assert [(hi - lo) // t.DT + 1 for lo, hi in prom.queries] == [TAIL] and svc._histories == kept
    svc.close()


def test_a_request_for_the_recorded_days_loads_them_as_a_forecast_does(tmp_path):
    prom, failing = Prom(), [3]
    svc, clock = t.make(tmp_path, backend=prom)
    clock.set((t.T0 + t.DT) * 1000 + 10_000)

    def third_day_fails():
        failing[0] -= 1
        if failing[0] == 0:
            raise TransportFailure("connection reset")

    prom.on_fetch = third_day_fails
    e = refused(lambda: svc.history(t.body(t.T0 + t.DT)))
    assert (e.status, e.reason) == (503, "DataUnavailable") and "2 of 3 days so far" in e.message
    prom.queries.clear()
    r = c.response_from_wire(t.ask(svc, clock, t.T0 + t.DT))             # the forecast goes on with the last one
    assert len(prom.queries) == 1 and r.point_rps == tuple(t.rps(ts - DAY) for ts in r.target_timestamps)
    svc.close()


def test_a_gap_that_is_filled_later_changes_the_recorded_days_not_what_was_issued(tmp_path):
    """While yesterday lacks a sample, a forecast and the recorded days both take its higher neighbour. Once the store has
    the sample both take that: for the origins before it, /v2/history then no longer says what was issued."""
    recorded, prom = {}, Prom()
    prom.value = lambda ts: recorded.get(ts, t.rps(ts))
    hole = t.T0 + 14 * t.DT - DAY                                        # in the windows from T0 + 10 to T0 + 13
    recorded[hole], prom.missing = 99.0, {hole}
    bridged = max(t.rps(hole - t.DT), t.rps(hole + t.DT))
    svc, clock = t.make(tmp_path, backend=prom)
    issued = {}
    for i in range(16):
        if i == 11:
            assert _recorded_days(svc, clock, i) == issued               # so far they agree at every origin
        if i == 12:
            prom.missing = set()                                         # its day is read again an hour after T0
        issued[t.T0 + i * t.DT] = t.ask(svc, clock, t.T0 + i * t.DT)["base_window_max_rps"]
        svc.maintain()
    after = _recorded_days(svc, clock, 16)
    assert [issued[t.T0 + i * t.DT] for i in range(10, 14)] == [
        max(bridged if k == 14 else t.rps(t.T0 + k * t.DT - DAY) for k in range(i + 1, i + 5)) for i in (10, 11, 12)] + [99.0]
    assert {o: after[o] for o in after if after[o] != issued[o]} == {t.T0 + i * t.DT: 99.0 for i in (10, 11, 12)}
    assert svc.store.corrections(t.observed(svc)) == []                          # late, not corrected
    svc.close()


def _recorded_days(svc, clock, i):
    """{origin: forecast} of /v2/history for the origins from T0 on, asked at the i-th decision."""
    clock.set((t.T0 + i * t.DT) * 1000 + 10_000)
    answer = svc.history(t.body(t.T0 + i * t.DT))
    return {o: v for o, v in t.by_time(answer, "base_window_max_rps").items() if o >= t.T0}


def test_the_journal_gets_each_point_once_and_a_correction_once(tmp_path, monkeypatch):
    prom, changed = Prom(), {}
    prom.value = lambda ts: changed.get(ts, t.rps(ts))
    svc, clock = t.make(tmp_path, backend=prom)
    record, handed = svc.store.record_observations, []
    monkeypatch.setattr(svc.store, "record_observations", lambda series, samples, sha: (
        handed.append([(ts, v) for ts, v, _at in samples]), record(series, samples, sha))[1])
    t.ask(svc, clock, t.T0)
    assert len(handed[0]) == 2 * DAY // t.DT                             # the first time every point is new
    point, first = t.T0 - 3 * t.DT, t.rps(t.T0 - 3 * t.DT)
    changed[point] = 99.0
    for i in range(1, 30):
        t.ask(svc, clock, t.T0 + i * t.DT)
    news = [t.T0 + (i - 1) * t.DT for i in range(1, 30)]
    assert [[ts for ts, _ in rows] for rows in handed[1:]] == [[point, news[0]], *([ts] for ts in news[1:])]
    series = t.observed(svc)
    held = {ts: v for ts, v, _ in svc.store.observations(series, 0, 10 ** 11)}
    assert held[point] == first and svc.store.corrections(series) == [(point, 99.0, (t.T0 + t.DT + 10) * 1000)]
    assert held == {ts: t.rps(ts) for ts in range(t.T0 - 2 * DAY, news[-1] + 1, t.DT)}     # first receipts, all of them
    r = c.response_from_wire(t.ask(svc, clock, t.T0 + 30 * t.DT))
    assert r.input_received_through_ms == (t.T0 + 30 * t.DT + 10) * 1000
    older = t.T0 - DAY - 3 * t.DT                                        # and one that comes with the repeat of its day
    changed[older], handed[:] = 77.0, []
    all_due(svc)
    for i in range(31, 36):
        t.ask(svc, clock, t.T0 + i * t.DT)
        clock.advance(5000)
        svc.maintain()
    assert [ts for rows in handed for ts, _ in rows if ts == older] == [older]
    assert svc.store.corrections(series)[1:] == [(older, 77.0, svc.store.corrections(series)[1][2])]
    svc.close()


def journal(svc):
    """All that a request leaves in the journal; a correction counts once, however often it was noted."""
    store, series = svc.store, t.observed(svc)
    issued = [(i.key, i.payload()) for i in store.issuances()]
    outcomes = [(o.window_end, o.model, o.status, o.payload()) for ek in dict.fromkeys(k.evidence_key for k, _ in issued)
                for o in store.outcomes_after(ek, 0)]
    return store.observations(series, 0, 10 ** 11), list(dict.fromkeys(store.corrections(series))), issued, outcomes


@pytest.mark.parametrize("seed", range(5))
def test_the_journal_is_that_of_a_service_that_compares_everything_every_time(tmp_path, seed):
    """A request looks only for what is not as in the request before. Late samples, corrections, gaps, outages of the store,
    days that are read again and restarts: nothing that a comparison with the whole journal finds may be missed."""
    rng, prom, changed, late = random.Random(700 + seed), Prom(), {}, {}
    prom.value = lambda ts: changed.get(ts, t.rps(ts))

    def start(name, clock=None):
        svc, clock = t.make(tmp_path / name, backend=prom, clock=clock, store_id="the same")
        if name == "all":                                                # every read of the journal gives this one all of it
            svc.store.observations = lambda series, _lo, _hi, read=svc.store.observations: read(series, 0, 10 ** 11)
        return svc, clock

    services, happened = [start("one"), start("all")], collections.Counter()
    for i in range(150):
        now, x = t.T0 + i * t.DT, rng.random()
        for ts in [ts for ts, due in late.items() if due <= i]:
            del late[ts]
        if x < 0.25:                                                     # a new point comes later, or never
            late[now - t.DT] = i + rng.choice((1, 2, 5, 40, 1000))
        elif x < 0.4:                                                    # an old one, or one of just now, is another one now
            changed[now - rng.choice((1, 2, 3, 200, 400)) * t.DT] = float(rng.randrange(50, 99))
        elif x < 0.45:                                                   # ... and is what it was before
            changed.pop(rng.choice([*changed, None]), None)
        elif x < 0.5:
            services = [(svc.close(), start(name, clock))[1] for name, (svc, clock) in zip(("one", "all"), services)]
        prom.missing, prom.down = set(late), rng.random() < 0.05 and i > 0
        services[1][0]._recorded.clear()                                 # ... and it compares all of it with its history
        said = []
        for svc, clock in services:
            clock.set(now * 1000 + 10_000)
            try:
                said.append(svc.predict(t.body(now))["point_rps"])
            except ServiceError as e:
                said.append(e.message)
            if i % 7 == 0:
                all_due(svc)
            clock.advance(5000)
            svc.maintain()
        assert said[0] == said[1]
        one, everything = (journal(svc) for svc, _ in services)
        for a, b, what in zip(one, everything, ("observations", "corrections", "issuances", "outcomes")):
            assert a == b, (i, what)
        happened.update(refused=isinstance(said[0], str), late=bool(late), corrections=bool(one[1]), outcomes=bool(one[3]))
    assert all(happened[k] > 3 for k in ("refused", "late", "corrections", "outcomes")), happened
    for svc, _ in services:
        svc.close()


class Varied(Cluster):
    """The fake cluster, where an autoscaler can have settings of its own: {name: what is not as in t.PREDICTION}."""

    def __init__(self, live):
        super().__init__(live)
        self.prediction = {}

    def get(self, path):
        name = path.rsplit("/", 1)[1]
        if name not in self.prediction:
            return super().get(path)
        return t.pa_object(prediction=dict(t.PREDICTION, **self.prediction[name]), uid=self.live[name])

    def ask(self, svc, clock, name, i):
        """Its request at the i-th decision."""
        clock.set((t.T0 + i * t.DT) * 1000 + 10_000)
        settings = c.resolve_settings(self.get(f"/predictiveautoscalers/{name}")).fingerprint()
        return svc.predict(dict(t.body(t.T0 + i * t.DT, settings), autoscaler_name=name, autoscaler_uid=self.live[name]))


def test_a_correction_is_what_was_received_after_the_journals_value(tmp_path):
    """Two autoscalers with one query. The load of the second one stops before its last day, and meanwhile the first one reads the same
    points and a newer one. What the second had by then counts for each point by when it was received, and once more when its history is
    read anew for another length."""
    prom, changed, cluster = Prom(), {}, Varied({"pa-0": "uid-0", "pa-1": "uid-1", "pa-2": "uid-2"})
    prom.value = lambda ts: changed.get(ts, t.rps(ts))
    svc, clock = t.make(tmp_path, reader=cluster, backend=prom)
    point = t.T0 - 3 * 3600

    def stops_before_the_last_day(name, i):
        prom.queries.clear()
        prom.on_fetch = lambda: len(prom.queries) == 3 and throw(TransportFailure("refused"))
        assert "2 of 3 days so far" in refused(lambda: cluster.ask(svc, clock, name, i)).message
        prom.on_fetch = None
        return clock.now_ms()

    changed[point - t.DT] = 77.0
    stops_before_the_last_day("pa-2", 1)
    changed.clear()
    cluster.ask(svc, clock, "pa-0", 2)                                   # the journal has the value of now
    series = t.observed(svc)
    changed[point] = 88.0
    received = stops_before_the_last_day("pa-1", 3)
    cluster.ask(svc, clock, "pa-0", 4)
    cluster.ask(svc, clock, "pa-2", 4)
    assert svc.store.corrections(series) == []                           # what pa-2 has is older; pa-0 has not read that day again yet
    cluster.ask(svc, clock, "pa-1", 5)
    cluster.ask(svc, clock, "pa-1", 6)
    assert svc.store.corrections(series) == [(point, 88.0, received)]
    cluster.prediction["pa-1"] = {"historyDays": 3}
    cluster.ask(svc, clock, "pa-1", 7)
    assert svc.store.corrections(series)[1:] == [(point, 88.0, clock.now_ms())]
    held = {ts: v for ts, v, _ in svc.store.observations(series, 0, 10 ** 11)}
    assert held == {ts: t.rps(ts) for ts in range(t.T0 + 7 * t.DT - 3 * DAY, t.T0 + 7 * t.DT, t.DT)}        # first receipts, all of them
    changed[point - t.DT] = 77.0                                         # what pa-2 has had for long is what the store says now
    cluster.ask(svc, clock, "pa-2", 8 + DAY // t.DT)                     # after a pause of more than a day it reads everything anew
    assert svc.store.corrections(series)[2:] == [(ts, v, clock.now_ms()) for ts, v in ((point - t.DT, 77.0), (point, 88.0))]
    svc.close()


def test_what_was_received_before_the_clock_was_set_back_was_received_before(tmp_path):
    """The clock was two hours ahead, is set right, and the service starts again. The points of these two hours are measured a second time.
    The journal has them already, received at a time that is still to come."""
    prom = Prom()
    svc, clock = t.make(tmp_path, backend=prom)
    for i in range(25):
        t.ask(svc, clock, t.T0 + i * t.DT)
    svc.close()
    prom.value = lambda ts: t.rps(ts) + 5 * (ts >= t.T0)
    svc, clock = t.make(tmp_path, backend=prom)
    for i in range(25):                                                  # a second earlier in each interval than the first time
        clock.set((t.T0 + i * t.DT) * 1000 + 9_000)
        svc.predict(t.body(t.T0 + i * t.DT))
    series = t.observed(svc)
    held = {ts: v for ts, v, _ in svc.store.observations(series, t.T0, 10 ** 11)}
    assert held == {t.T0 + i * t.DT: t.rps(t.T0 + i * t.DT) for i in range(24)}
    assert svc.store.corrections(series) == [(ts, v + 5, (ts + t.DT) * 1000 + 9_000) for ts, v in held.items()]
    svc.close()


@pytest.mark.parametrize("seed", range(4))
def test_autoscalers_with_one_query_journal_what_a_comparison_of_everything_finds(tmp_path, seed, monkeypatch):
    """Two autoscalers read the same series at different times: loads that stop at any query, values that change and change back, other
    lengths, days that are read again and restarts. The journal is that of a service that compares its whole history at every request."""
    monkeypatch.setattr(h.FirstReads, "ANSWER_SECONDS", 30)              # a busy computer is no difference between the two
    rng, prom, changed, happened = random.Random(900 + seed), Prom(), {}, collections.Counter()
    cluster = Varied({"pa-0": "uid-0", "pa-1": "uid-1"})
    prom.value = lambda ts: changed.get(ts, t.rps(ts))

    def start(name, clock=None):
        return t.make(tmp_path / name, reader=cluster, backend=prom, clock=clock, store_id="the same")

    services = [start("one"), start("all")]
    for svc, clock in services:
        cluster.ask(svc, clock, "pa-0", 0)
    for i in range(1, 120):
        x, stops, due = rng.random(), rng.choice((0, 0, 1, 2, 3)), rng.random() < 0.2
        if x < 0.4:
            changed[t.T0 + (i - rng.choice((1, 2, 3, 100, 300, 600))) * t.DT] = float(rng.randrange(50, 99))
        elif x < 0.5:
            changed.pop(rng.choice([*changed, None]), None)
        elif x < 0.65:
            cluster.prediction[rng.choice(("pa-0", "pa-1"))] = {"historyDays": rng.choice((2, 3))}
        elif x < 0.7:
            services = [(svc.close(), start(name, clock))[1] for name, (svc, clock) in zip(("one", "all"), services)]
        asking, said = rng.choice((("pa-0",), ("pa-1",), ("pa-0", "pa-1"))), []
        for svc, clock in services:
            if svc is services[1][0]:
                svc._recorded.clear()
            prom.queries.clear()
            prom.on_fetch = lambda: len(prom.queries) == stops and throw(TransportFailure("refused"))
            for name in asking:
                try:
                    said.append(cluster.ask(svc, clock, name, i)["point_rps"])
                except ServiceError as e:
                    said.append(e.message)
                if svc is services[1][0]:
                    svc._recorded.clear()
            if due:
                all_due(svc)
            clock.advance(5000)
            svc.maintain()
        assert said[:len(said) // 2] == said[len(said) // 2:]
        one, everything = (journal(svc) for svc, _ in services)
        for a, b, what in zip(one, everything, ("observations", "corrections", "issuances", "outcomes")):
            assert a == b, (i, what)
        happened.update(stopped=any("days so far" in str(x) for x in said), answered=not any(isinstance(x, str) for x in said))
    assert happened["stopped"] > 4 and happened["answered"] > 40 and len(one[1]) > 10, (happened, len(one[1]))
    for svc, _ in services:
        svc.close()


def test_a_forecast_reads_the_last_minutes_of_the_journal_only(tmp_path, monkeypatch):
    svc, clock = t.make(tmp_path, backend=Prom())
    read, real = [], svc.store.observations
    monkeypatch.setattr(svc.store, "observations", lambda series, lo, hi: (read.append((hi - lo) // t.DT + 1), real(series, lo, hi))[1])
    t.ask(svc, clock, t.T0)
    assert max(read) == 2 * DAY // t.DT                                  # the first request compares all of it
    for i in range(1, 30):
        read.clear()
        t.ask(svc, clock, t.T0 + i * t.DT)
        assert sum(read) <= 1 + 2 * (t.LEAD // t.DT + 1)                 # the new point, and the window that has ended, for each model
    svc.close()


def test_what_the_journal_did_not_take_is_offered_again(tmp_path, monkeypatch):
    svc, clock = t.make(tmp_path, backend=Prom())
    t.ask(svc, clock, t.T0)
    record = svc.store.record_observations

    def full(*_):
        raise StoreError("the journal is full")

    monkeypatch.setattr(svc.store, "record_observations", full)
    for i in (1, 2):
        assert "the journal is full" in refused(lambda: t.ask(svc, clock, t.T0 + i * t.DT)).message
    monkeypatch.setattr(svc.store, "record_observations", record)
    t.ask(svc, clock, t.T0 + 3 * t.DT)
    assert [ts for ts, _, _ in svc.store.observations(t.observed(svc), t.T0 - t.DT, 10 ** 11)] == [t.T0 + k * t.DT for k in range(-1, 3)]
    svc.close()


def test_a_new_epoch_and_a_restart_journal_only_what_is_new(tmp_path):
    """The journal's observations belong to the query and the grid, as the kept history does, not to the evidence epoch."""
    prom, reader = Prom(), t.Reader()
    svc, clock = t.make(tmp_path, reader=reader, backend=prom)
    old = c.response_from_wire(t.ask(svc, clock, t.T0)).calibration_epoch
    first = svc.store.observations(t.observed(svc), 0, 10 ** 11)
    assert len(first) == 2 * DAY // t.DT
    reader.pa = t.pa_object(prediction=dict(t.PREDICTION, updateIntervalSeconds=600))
    settings, origin = c.resolve_settings(reader.pa).fingerprint(), t.T0 + 2 * t.DT
    clock.set(origin * 1000 + 10_000)
    new = c.response_from_wire(svc.predict(t.body(origin, settings))).calibration_epoch
    assert new != old and len(prom.queries) == 2 + 1
    before = svc.store.observations(t.observed(svc), 0, 10 ** 11)
    assert before[:len(first)] == first and len(before) == len(first) + 2
    svc.close()
    again, _ = t.make(tmp_path, reader=reader, backend=prom, clock=clock)
    clock.set((origin + 2 * t.DT) * 1000 + 10_000)
    again.predict(t.body(origin + 2 * t.DT, settings))
    after = again.store.observations(t.observed(again), 0, 10 ** 11)
    assert after[:len(before)] == before and len(after) == len(before) + 2      # read again, journaled once
    assert again.store.corrections(t.observed(again)) == []
    again.close()


# --- a metrics store that has lost its past ----------------------------------------------------------------------------

class Older:
    """The times before `begins`, as Backend.missing wants them: a Prometheus without a volume that started then."""

    def __init__(self, begins):
        self.begins = begins

    def __contains__(self, ts):
        return ts < self.begins


def test_a_store_that_lost_its_past_costs_no_forecast_neither_now_nor_after_a_restart(tmp_path, monkeypatch):
    prom = Prom()
    svc, clock = t.make(tmp_path, backend=prom)

    def right(svc, i):
        r = c.response_from_wire(t.ask(svc, clock, t.T0 + i * t.DT))
        assert r.point_rps == tuple(t.rps(ts - DAY) for ts in r.target_timestamps)
        clock.advance(5000)
        svc.maintain()

    for i in range(5):
        right(svc, i)
    prom.missing = Older(t.T0 + 4 * t.DT)                                # what no request had read yet is still there
    for i in range(5, 40):
        if i % 3 == 0:
            all_due(svc)
        right(svc, i)
    series = t.observed(svc)
    before = svc.store.observations(series, 0, 10 ** 11)
    assert svc.store.corrections(series) == []
    svc.close()
    again, clock = t.make(tmp_path, backend=prom, clock=clock)           # the service, too: it has its journal only
    for i in range(40, 60):
        right(again, i)
    after = again.store.observations(series, 0, 10 ** 11)
    assert after[:len(before)] == before and len(after) == len(before) + 20 and again.store.corrections(series) == []
    # Another query has no such past. So changing it makes the service forget what the store does not have.
    again.close()
    monkeypatch.setattr(t, "QUERY", f"({t.QUERY})")
    monkeypatch.setattr(t, "SHA", hashlib.sha256(t.QUERY.encode()).hexdigest())
    other, clock = t.make(tmp_path, backend=prom, clock=clock, reader=t.Reader())
    e = refused(lambda: t.ask(other, clock, t.T0 + 61 * t.DT))
    assert (e.status, e.reason) == (503, "HistoryInsufficient")
    other.close()


def test_a_history_takes_only_the_rates_of_its_own_query_and_grid_from_the_journal(tmp_path):
    cluster = Varied({"pa-0": "uid-0", "pa-1": "uid-1", "pa-2": "uid-2"})
    cluster.prediction = {"pa-1": {"settlementSeconds": 60}, "pa-2": {"sampleIntervalSeconds": 600, "updateIntervalSeconds": 600}}
    svc, clock = t.make(tmp_path, reader=cluster, backend=Prom(), max_autoscalers=3)
    for name in cluster.live:
        cluster.ask(svc, clock, name, 2)
    old, names = t.T0 - 5 * DAY, {}
    for i, name in enumerate(cluster.live):                              # a rate of its own under the name of each
        settings = c.resolve_settings(cluster.get(f"/predictiveautoscalers/{name}"))
        names[name] = service_module.observed_series(svc._histories[("shop", name)].signal, settings)
        svc.store.record_observations(names[name], [(old, float(i + 1), 1)], "0" * 64)
    assert len(set(names.values())) == 3
    assert [svc._histories[("shop", name)].before(old, old) for name in cluster.live] == [[(old, float(i + 1), 1)] for i in range(3)]
    svc.close()


def test_a_journal_that_cannot_be_read_costs_the_request_and_no_day(tmp_path, monkeypatch):
    """The store has lost its past, the service has just started, and its journal fails: no day counts as read then, and the next request has all of them. In
    a history that is there a gap in the newest minutes costs one request, too."""
    prom, dead = Prom(), lambda *a: throw(StoreError("the journal is unavailable"))
    svc, clock = t.make(tmp_path, backend=prom)
    t.ask(svc, clock, t.T0)
    prom.missing = Older(t.T0 - DAY // 2)
    svc._histories.clear()                                               # as if the service had just started
    with monkeypatch.context() as m:
        m.setattr(svc.store, "observations", dead)
        e = refused(lambda: t.ask(svc, clock, t.T0 + t.DT))
        assert e.status == 503 and "1 of 3 days" in str(e) and "could not be looked up in the forecast journal" in str(e), e
        assert not svc._histories[("shop", "web-pa")].there(t.T0 + t.DT)
    r = c.response_from_wire(t.ask(svc, clock, t.T0 + 2 * t.DT))
    assert r.point_rps == tuple(t.rps(ts - DAY) for ts in r.target_timestamps)

    history, newest = svc._histories[("shop", "web-pa")], t.T0 + 2 * t.DT
    kept = {d: (day.values.copy(), day.received.copy(), day.since) for d, day in history._days.items()}
    prom.missing = {newest}
    with monkeypatch.context() as m:
        m.setattr(svc.store, "observations", dead)
        e = refused(lambda: t.ask(svc, clock, t.T0 + 4 * t.DT))
        assert e.status == 503 and "could not be looked up in the forecast journal" in str(e), e
        assert all(np.array_equal(day.values, kept[d][0], equal_nan=True) and np.array_equal(day.received, kept[d][1]) and day.since == kept[d][2]
                   for d, day in history._days.items())                  # nothing of the answer was taken
    prom.missing = set()
    t.ask(svc, clock, t.T0 + 5 * t.DT)
    store, svc.store = svc.store, None                                   # it never opened
    assert svc._journaled("a series", 0, 1) == []
    svc.store = store
    svc.close()


def test_a_day_whose_gap_the_journal_could_not_fill_is_read_again_with_the_next_request(tmp_path, monkeypatch, caplog):
    """Yesterday has a gap, and the store corrects another minute of it. While that day is read again the journal fails: nothing of the answer is taken, and the
    day does not wait for another day until the correction is in use."""
    prom = Prom()
    svc, clock = t.make(tmp_path, backend=prom)
    yesterday = midnight(t.T0 - DAY)
    prom.missing, corrected = {yesterday + 9 * t.DT}, yesterday + 20 * t.DT
    t.ask(svc, clock, t.T0 + t.DT)
    day = svc._histories[("shop", "web-pa")]._days[yesterday]
    was = float(day.values[20])
    prom.value = lambda ts: 70.0 if ts == corrected else t.rps(ts)
    t.ask(svc, clock, t.T0 + 2 * t.DT)                                   # the days of a first read are not due for a day (an hour with a gap)
    svc.maintain()
    assert float(day.values[20]) == was
    day.asked_s -= 3600
    asked = lambda: sum(hi - lo > DAY // 2 and midnight(lo) == yesterday for lo, hi in prom.queries)
    before = asked()
    with monkeypatch.context() as m:
        m.setattr(svc.store, "observations", lambda *a: throw(StoreError("the journal is unavailable")))
        svc._histories[("shop", "web-pa")]._again = (yesterday, yesterday + DAY - t.DT)     # as a request leaves it
        svc.maintain()
    assert asked() == before + 1 and float(day.values[20]) == was
    [w] = [rec.getMessage() for rec in caplog.records if "recorded day" in rec.getMessage()]
    assert "could not be looked up in the forecast journal" in w
    t.ask(svc, clock, t.T0 + 3 * t.DT)
    svc.maintain()
    assert asked() == before + 2 and float(day.values[20]) == 70.0
    t.ask(svc, clock, t.T0 + 4 * t.DT)                                   # and that was its turn
    svc.maintain()
    assert asked() == before + 2
    svc.close()


# --- a new recipe name on an existing journal ---------------------------------------------------------------------------

V1 = "seasonal-naive/daily/v1"


def earlier_version(monkeypatch):
    """The service as it was before the recipe changed (on these data both recipes give the same values)."""
    monkeypatch.setattr(service_module, "RECIPE_NAIVE", V1)
    monkeypatch.setattr(service_module, "RECIPES", {**service_module.RECIPES, "seasonal_naive": V1})


@pytest.mark.parametrize("families", [["seasonalNaive"], ["seasonalNaive", "statistical"]])
def test_an_upgrade_starts_the_evidence_of_the_renamed_recipe_from_nothing(tmp_path, families, monkeypatch):
    pa = t.pa_object(prediction=dict(t.PREDICTION, historyDays=8, families=families, trust=t.FAST_TRUST))
    settings, start = c.resolve_settings(pa).fingerprint(), t.T0 + 6 * DAY
    clock = t.ManualClock(start * 1000)

    def service():
        return t.make(tmp_path, reader=t.Reader(pa), clock=clock, backend=t.Backend(t.NOISY), fit_mode="inline",
                      store_id="journal-1")[0]

    def go(svc, i):
        clock.set(max(clock.now_ms(), (start + i * t.DT) * 1000 + 10_000))
        return c.response_from_wire(svc.predict(t.body(start + i * t.DT, settings)))

    monkeypatch.setattr(service_module, "validated_profile", lambda s, lead: c.VALIDATED_PROFILES[0])
    with monkeypatch.context() as m:
        earlier_version(m)
        svc = service()
        for i in range(100):
            last = go(svc, i)
        assert last.model_recipe == V1 and last.trust_state == "Trusted" and last.calibration_windows > 16
        kept = [i.bundle for i in svc.store.issuances()]
        svc.close()
    svc = service()                                                      # the new version on the same volume
    first = go(svc, 100)
    assert first.calibration_epoch == last.calibration_epoch and first.model_recipe == S.RECIPE_NAIVE != V1
    assert (first.calibration_windows, first.prospective_windows, first.upper_window_max_rps) == (0, 0, None)
    assert first.trust_state != "Trusted" and first.selected_candidate == "seasonal_naive"
    for i in range(101, 230):                                            # the old windows mature, then the new ones
        r = go(svc, i)
        naive = svc.store.latest_checkpoint(r.calibration_epoch).state["models"]["seasonal_naive"]
        assert naive["recipe"] == S.RECIPE_NAIVE == naive["ledger"]["recipe"]
        assert naive["ledger"]["totals"]["issued"] == i - 99             # counted from its first issuance, never again
    state = svc.store.latest_checkpoint(r.calibration_epoch).state
    assert r.trust_state == "Trusted" and state["pairs"]["statistical"]["recipes"]["seasonal_naive"] == S.RECIPE_NAIVE
    assert [i.bundle for i in svc.store.issuances()][:100] == kept       # what was issued stays as it was
    done = svc.store.outcomes_after(r.calibration_epoch, 0)
    assert len({o.issuance_id for o in done if o.model == "seasonal_naive"}) > 200     # the old windows were closed too
    if len(families) == 2:                                               # E1's own evidence goes on
        assert state["models"]["statistical"]["ledger"]["totals"]["issued"] > 200
    svc.close()


# --- a gap yesterday --------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("missing,refusals", [(1, 0), (5, 0), (6, 15)])
def test_a_short_gap_yesterday_costs_no_forecast(tmp_path, missing, refusals):
    """The reported case: a 60 s grid, a 600 s lead, one failed scrape the day before took away ten forecasts."""
    pa = t.pa_object(prediction={"horizonMinutes": 60, "sampleIntervalSeconds": 60, "historyDays": 2,
                                 "families": ["seasonalNaive"]})
    pa["status"]["prediction"]["lead"]["seconds"] = 600
    prom, settings = Prom(), c.resolve_settings(pa).fingerprint()
    hole = t.T0 + 20 * 60 - DAY
    prom.missing = {hole + k * 60 for k in range(missing)}
    svc, clock = t.make(tmp_path, reader=t.Reader(pa), backend=prom)
    higher, refused_ = max(t.rps(hole - 60), t.rps(hole + missing * 60)), []
    for i in range(40):
        origin = t.T0 + i * 60
        clock.set(origin * 1000 + 1000)
        try:
            r = c.response_from_wire(svc.predict(t.body(origin, settings)))
        except ServiceError as e:
            assert (e.status, e.reason) == (503, "HistoryInsufficient")
            refused_.append(e.message)
            continue
        assert r.point_rps == tuple(higher if ts - DAY in prom.missing else t.rps(ts - DAY) for ts in r.target_timestamps)
    assert len(refused_) == refusals
    assert refusals == 0 or c.format_ts(hole) in refused_[0]             # it names the first time that is missing
    kept = {ts for ts, _, _ in svc.store.observations(t.observed(svc), hole - 3600, hole + 3600)}
    assert kept and not kept & prom.missing                              # the journal holds what was measured
    svc.close()
