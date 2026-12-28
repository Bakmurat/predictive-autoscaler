"""C2.2: the forecast journal (SQLite WAL): immutability, retries, crashes, disk full, corruption, recovery, retention."""

import collections
import json
import os
import random
import shutil
import sqlite3
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from forecasting import store as store_module  # noqa: E402
from forecasting.clock import ClockError, ManualClock, ReceiptClock  # noqa: E402
from forecasting.contracts import sha256_hex  # noqa: E402
from forecasting.maturation import window_outcome  # noqa: E402
from forecasting.store import (ForecastStore, IntegrityConflict, IssuanceKey, RetiredKey, StoreCorrupt,  # noqa: E402
                               StoreError, StoreFull, StoreUnavailable)

ML_ENGINE = Path(__file__).resolve().parent.parent
EK = "e" * 64
MODELS = ("m",)
TWO = ("seasonal_naive", "statistical")
SETTINGS = "5" * 64
SRC = "c" * 64
T0 = 1_793_966_400            # 2026-11-06T12:00:00Z
DT = 300


def key(origin=T0, lead=1200, ek=EK):
    return IssuanceKey(ek, origin, origin, origin + lead, SETTINGS)


def bundle(origin=T0, issued_at_ms=None, points=(1.0, 2.0, 1.5, 0.5)):
    return {"decision_origin": origin, "point_rps": list(points), "base_window_max_rps": max(points),
            "upper_window_max_rps": None, "issued_at_ms": issued_at_ms if issued_at_ms is not None else origin * 1000}


def open_store(path, clock=None, **kw):
    return ForecastStore(str(path), clock=clock or ManualClock(T0 * 1000), store_id=kw.pop("store_id", "test-store"),
                         **kw)


@pytest.fixture
def store(tmp_path):
    s = open_store(tmp_path / "j.sqlite")
    yield s
    s.close()


# --- clocks -----------------------------------------------------------------------------------------------------

def test_receipt_clock_never_goes_backwards():
    ticks = iter([1000, 1005, 990, 1010])
    c = ReceiptClock(source=lambda: next(ticks))
    assert [c.now_ms() for _ in range(4)] == [1000, 1005, 1005, 1010]
    with pytest.raises(ClockError):
        ReceiptClock(source=lambda: 1.5).now_ms()


def test_manual_clock_only_moves_forward():
    c = ManualClock(10)
    c.advance(5)
    c.set(20)
    assert c.now_ms() == 20
    for bad in (19, -1, 21.0, True):
        with pytest.raises(ClockError):
            c.set(bad)


# --- issuances: uniqueness, retries, immutability ---------------------------------------------------------------

def test_wal_mode_and_identity(store, tmp_path):
    assert store._db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    assert store._db.execute("PRAGMA synchronous").fetchone()[0] == 2         # FULL
    assert store.store_id == "test-store" and store.healthy
    store.close()
    with pytest.raises(StoreCorrupt):
        open_store(tmp_path / "j.sqlite", store_id="another-store")
    reopened = ForecastStore(str(tmp_path / "j.sqlite"), clock=ManualClock(0))   # identity read from the file
    assert reopened.store_id == "test-store"
    reopened.close()


def test_a_duplicate_retry_returns_the_committed_issuance(store):
    rec, created = store.commit_issuance(key(), bundle(), models=MODELS)
    assert created and rec.issuance_id == store.issuance_id_for(key()) and rec.payload() == bundle()
    again, created = store.commit_issuance(key(), bundle(), models=MODELS)
    assert not created and again == rec
    assert len(store.issuances()) == 1


def test_different_bytes_for_the_same_key_are_an_integrity_error(store):
    store.commit_issuance(key(), bundle(), models=MODELS)
    with pytest.raises(IntegrityConflict):
        store.commit_issuance(key(), bundle(points=(9.0, 9.0, 9.0, 9.0)), models=MODELS)
    with pytest.raises(IntegrityConflict):
        store.commit_issuance(key(), bundle(issued_at_ms=T0 * 1000 + 1), models=MODELS)
    assert store.issuances()[0].payload() == bundle() and store.healthy


def test_get_or_issue_never_recomputes_a_committed_issuance(store):
    calls = []

    def build(iid):
        calls.append(iid)
        return bundle(issued_at_ms=T0 * 1000 + len(calls))    # a recomputation would differ (later issued_at)

    first, created = store.get_or_issue(key(), build, models=MODELS)
    second, created2 = store.get_or_issue(key(), build, models=MODELS)
    assert created and not created2 and first == second and len(calls) == 1
    assert calls[0] == first.issuance_id


def test_issuance_ids_bind_the_store_and_every_key_field(tmp_path):
    a = open_store(tmp_path / "a.sqlite", store_id="store-a")
    b = open_store(tmp_path / "b.sqlite", store_id="store-b")
    assert a.issuance_id_for(key()) != b.issuance_id_for(key())
    ids = {a.issuance_id_for(k) for k in (key(), key(origin=T0 + DT), key(lead=900), key(ek="f" * 64),
                                         IssuanceKey(EK, T0, T0, T0 + 1200, "6" * 64))}
    assert len(ids) == 5
    for bad in ((EK, T0, T0 + 1, T0 + 1200, SETTINGS), (EK, T0, T0, T0, SETTINGS), ("x", T0, T0, T0 + 1, SETTINGS),
                (EK, -1, -1, 5, SETTINGS), (EK, True, True, 5, SETTINGS)):
        with pytest.raises(StoreError):
            IssuanceKey(*bad)


def test_journal_rows_cannot_be_edited_or_deleted(store, tmp_path):
    rec, _ = store.commit_issuance(key(), bundle(), models=TWO)
    store.clock.set((T0 + 1200) * 1000)
    store.commit_outcome(rec.issuance_id, "seasonal_naive", "unscorable", {"reason": "missing_truth"})
    store.record_observations("s", [(T0, 1.0, T0 * 1000)], SRC)
    raw = sqlite3.connect(str(tmp_path / "j.sqlite"))
    for sql in ("UPDATE issuances SET bundle = x'00'", "DELETE FROM issuances", "UPDATE outcomes SET status = 'scored'",
                "DELETE FROM outcomes", "UPDATE observations SET value = 5", "DELETE FROM observations",
                "UPDATE meta SET value = 'x' WHERE key = 'store_id'", "DELETE FROM meta",
                "UPDATE meta SET value = '-1' WHERE key = 'retention_horizon'"):
        with pytest.raises(sqlite3.IntegrityError):
            raw.execute(sql)
    raw.close()


def test_bundles_are_canonical_and_capped(store):
    with pytest.raises(StoreError):
        store.commit_issuance(key(), {"point_rps": [float("nan")]}, models=MODELS)
    with pytest.raises(StoreError):
        store.commit_issuance(key(), {"blob": "x" * (8 << 10)}, models=MODELS)
    with pytest.raises(StoreError):
        store.commit_issuance(key(), ["not", "an", "object"], models=MODELS)
    a, _ = store.commit_issuance(key(), {"b": 1, "a": [1, 2]}, models=MODELS)
    assert a.bundle == b'{"a":[1,2],"b":1}' and store.healthy


# --- outcomes ---------------------------------------------------------------------------------------------------

def test_one_terminal_outcome_per_issuance_and_model(store):
    rec, _ = store.commit_issuance(key(), bundle(), models=TWO)
    with pytest.raises(StoreError):            # the window has not ended yet
        store.commit_outcome(rec.issuance_id, "seasonal_naive", "scored", {"y": 1})
    store.clock.set((T0 + 1200) * 1000)
    o, created = store.commit_outcome(rec.issuance_id, "seasonal_naive", "scored", {"y": 1})
    again, created2 = store.commit_outcome(rec.issuance_id, "seasonal_naive", "scored", {"y": 1})
    assert created and not created2 and o == again
    with pytest.raises(IntegrityConflict):
        store.commit_outcome(rec.issuance_id, "seasonal_naive", "unscorable", {"reason": "late"})
    with pytest.raises(IntegrityConflict):
        store.commit_outcome(rec.issuance_id, "seasonal_naive", "scored", {"y": 2})
    store.commit_outcome(rec.issuance_id, "statistical", "scored", {"y": 1})   # a shadow model's own outcome
    with pytest.raises(StoreError):
        store.commit_outcome("iss-unknown", "seasonal_naive", "scored", {})
    with pytest.raises(StoreError):
        store.commit_outcome(rec.issuance_id, "lstm", "covered", {})
    assert [x.model for x in store.outcomes_after(EK, 0)] == ["seasonal_naive", "statistical"]


def test_open_issuances_are_in_window_end_order(store):
    for origin in (T0 + 2 * DT, T0, T0 + DT):
        store.commit_issuance(key(origin), bundle(origin), models=MODELS)
    store.clock.set((T0 + 3000) * 1000)
    assert [i.key.decision_origin for i in store.open_issuances(EK, "m", T0 + 1500)] == [T0, T0 + DT]
    store.commit_outcome(store.issuances()[1].issuance_id, "m", "scored", {})
    assert [i.key.decision_origin for i in store.open_issuances(EK, "m", T0 + 3000)] == [T0 + DT, T0 + 2 * DT]


@pytest.mark.parametrize("seed", range(6))
def test_what_a_request_asks_for_is_what_the_whole_journal_says(tmp_path, seed):
    """Issuances of several epochs, late ones and ones that end at the same time, outcomes in any order and some never, retention, and a
    store that is opened again, with the note of the one before and without: the answers from what the store remembers are those of a
    look at everything. Only after an end without a note an issuance is forgotten that was still open a day after a newer one ended."""
    rng = random.Random(seed)
    path, epochs = tmp_path / "j.sqlite", [c * 64 for c in "abc"]
    s = open_store(path, retention_seconds=7200, observation_retention_seconds=7200)
    now, answers, forgotten = T0, {"open": 0, "after": 0, "newest": 0, "forgotten": 0}, {}
    for step in range(700):
        now += rng.choice((0, 60, 60, 60, 600))
        s.clock.set(now * 1000)
        ek = rng.choice(epochs)
        if rng.random() < 0.7:
            origin = now - rng.choice((0, 0, 0, 60, 1800))
            k = key(origin, lead=rng.choice((600, 600, 1200)), ek=ek)
            if s.get_issuance(k) is None and k.window_end >= s._horizon():
                s.commit_issuance(k, bundle(origin), models=rng.choice((TWO, TWO[:1], TWO[1:])))
        everything = s.issuances(ek)
        done = {(o.issuance_id, o.model) for o in s.outcomes_after(ek, 0)}
        for model in TWO:
            until = now - rng.choice((0, 60, 900))
            want = sorted((i for i in everything if model in i.models and i.key.window_end <= until and (i.issuance_id, model) not in done),
                          key=lambda i: (i.key.window_end, i.seq))
            if (ek, model) not in forgotten:                             # the first look of this store at this epoch
                forgotten[ek, model] = min(max((i.key.window_end for i in everything), default=0), until) - 86400
                answers["forgotten"] += sum(i.key.window_end <= forgotten[ek, model] for i in want)
            want = [i for i in want if i.key.window_end > forgotten[ek, model]]
            got = s.open_issuances(ek, model, until)
            assert got == want, (step, model)
            answers["open"] += len(got)
            for i in got:
                if i.seq % 19 and rng.random() < 0.6:                    # one of nineteen never gets one
                    s.commit_outcome(i.issuance_id, model, "scored", {"y": 1.0})
        after = rng.choice((0, max((i.seq for i in everything), default=0) - rng.randrange(4)))
        assert s.issuances_after(ek, after) == [i for i in everything if i.seq > after]
        assert s.latest_issuance(ek) == max(everything, key=lambda i: (i.key.decision_origin, i.seq), default=None)
        if rng.random() < 0.05:
            for e in epochs:
                state, last, _ = s.recover(e, count_fold, initial)
                s.write_checkpoint(e, state, last)
            answers["after"] += s.compact(now)["issuances"]
        if rng.random() < 0.05:
            s.close()
            if rng.random() < 0.5:
                os.unlink(f"{path}.closed")
                forgotten.clear()
            s = open_store(path, clock=ManualClock(now * 1000), retention_seconds=7200, observation_retention_seconds=7200)
            answers["newest"] += 1
    assert answers["open"] > 300 and answers["after"] > 100 and answers["newest"] > 5 and answers["forgotten"] > 0, answers
    s.verify()
    s.close()


def test_the_newest_issuance_is_another_one_when_it_was_retired(tmp_path):
    """The one with the newest origin can end first, when its lead is shorter. Retention takes it away first then."""
    s = open_store(tmp_path / "j.sqlite", clock=ManualClock((T0 + 3000) * 1000), retention_seconds=86400, observation_retention_seconds=86400)
    longer, newest = (s.commit_issuance(k, bundle(k.decision_origin), models=MODELS)[0] for k in (key(T0, lead=1200), key(T0 + 60, lead=600)))
    assert s.latest_issuance(EK) == newest
    for i in (newest, longer):
        s.commit_outcome(i.issuance_id, "m", "scored", {"y": 1.0})
    checkpoint_all(s)
    assert s.compact(T0 + 86400 + 1000)["issuances"] == 1 and s.latest_issuance(EK) == longer
    assert s.compact(T0 + 86400 + 2000)["issuances"] == 1 and s.latest_issuance(EK) is None
    assert s.compact(T0 + 86400 + 3000)["issuances"] == 0 and not s._newest and not s._settled        # and of an epoch that is gone nothing stays


def test_the_first_look_after_a_crash_reads_one_day_and_not_the_week(tmp_path):
    """The issuances that SQLite steps through, for an epoch with one every ten minutes for a week. Beside other epochs each is a page
    of the disk."""
    s = open_store(tmp_path / "j.sqlite")
    for n in range(7 * 144):
        origin = T0 + 600 * n
        s.clock.set((origin + 1000) * 1000)
        i, _ = s.commit_issuance(key(origin, lead=600), bundle(origin), models=TWO[:1])
        if n not in (7 * 144 - 100, 7 * 144 - 200):                       # two that never got their outcome, one within the last day
            s.commit_outcome(i.issuance_id, TWO[0], "scored", {"y": 1.0})
    s.close()
    os.unlink(tmp_path / "j.sqlite.closed")
    s = open_store(tmp_path / "j.sqlite", clock=s.clock)
    read = []
    s._db.create_function("instr", 2, lambda models, model: read.append(models) or model in models)      # once for each row that is looked at
    found = s.open_issuances(EK, TWO[0], origin + 1000)
    assert [i.key.decision_origin for i in found] == [T0 + 600 * (7 * 144 - 100)] and len(read) == 144
    assert s.open_issuances(EK, TWO[1], origin + 1000) == [] and len(read) == 2 * 144
    steps = []
    s._db.set_progress_handler(lambda: steps.append(1) or 0, 1)
    assert s.latest_issuance(EK).key.decision_origin == origin
    s._db.set_progress_handler(None, 1)
    assert len(steps) < 144 * 30, len(steps)                             # for the whole epoch it is 24,000
    s.close()


def test_what_a_request_asks_for_costs_the_same_after_a_week(store, monkeypatch):
    """The instructions of SQLite for what a request reads every minute, with 100 issuances of its epoch in the journal and with 1500, beside
    another epoch that writes as often. (After a week there are 10,000. Each request read all of them, twice.)"""
    monkeypatch.setattr(store_module, "FEW_ISSUANCES", 50)
    other, cost = "f" * 64, {}
    for n in range(1500):
        now = T0 + 60 * n
        store.clock.set(now * 1000)
        seen = store.issuances_after(EK, 0)[-1].seq if n in (100, 1499) else 0
        for ek in (EK, other):
            store.commit_issuance(key(now, lead=600, ek=ek), bundle(now), models=TWO[:1])
        steps = []
        store._db.set_progress_handler(lambda: steps.append(1), 1)
        for model in TWO:                                   # the second one is never used with the default settings
            for i in store.open_issuances(EK, model, now):
                store.commit_outcome(i.issuance_id, model, "scored", {"y": 1.0})
        assert store.latest_issuance(EK).key.decision_origin == now
        if seen:
            assert len(store.issuances_after(EK, seen)) == 1
            cost[n] = len(steps)
        store._db.set_progress_handler(None, 1)
    assert cost[1499] < 1.2 * cost[100], cost
    store.close()
    again, steps = open_store(store.path, clock=store.clock), []               # and the first request after a proper end costs no more
    again._db.set_progress_handler(lambda: steps.append(1), 1)
    assert not again.open_issuances(EK, TWO[0], now) and not again.open_issuances(EK, TWO[1], now)
    assert again.latest_issuance(EK).key.decision_origin == now and len(steps) < cost[100], (len(steps), cost)
    again.close()


def test_a_compaction_costs_what_it_removes(tmp_path):
    """The instructions of SQLite for one compaction that retires ten issuances and ten observations, in a journal that keeps 100 of each and
    in one that keeps 1500."""
    cost = {}
    for kept in (100, 1500):
        s = open_store(tmp_path / f"{kept}.sqlite", clock=ManualClock((T0 + 60 * 2000) * 1000), retention_seconds=60 * kept, observation_retention_seconds=60 * kept)
        for n in range(kept + 10):
            i = s.commit_issuance(key(T0 + 60 * n, lead=600), bundle(T0 + 60 * n), models=MODELS)[0]
            s.commit_outcome(i.issuance_id, "m", "scored", {"y": 1.0})
        for series in ("", "b"):
            s.record_observations(series, [(T0 + 600 + 60 * n, 1.0, 100) for n in range(kept + 10)], SRC)
        checkpoint_all(s)
        steps = []
        s._db.set_progress_handler(lambda: steps.append(1), 1)
        assert s.compact(T0 + 600 + 60 * (kept + 10)) == {"issuances": 10, "outcomes": 10, "observations": 20, "kept": 0}
        s._db.set_progress_handler(None, 1)
        cost[kept] = len(steps)
        s.close()
    assert cost[1500] < 4 * cost[100], cost                  # the list of the epochs reads the index: a few steps for each issuance


# --- observations -----------------------------------------------------------------------------------------------

def test_the_first_receipt_is_kept_and_corrections_are_audit_only(store):
    r1 = store.record_observations("s", [(T0, 1.0, 100), (T0 + DT, 2.0, 100)], SRC)
    r2 = store.record_observations("s", [(T0, 1.0, 200), (T0 + DT, 7.0, 200), (T0 + 2 * DT, 3.0, 200)], SRC)
    assert (r1.new, r2.new, r2.duplicate, r2.corrected) == (2, 1, 1, 1)
    assert store.observations("s", T0, T0 + 2 * DT) == [(T0, 1.0, 100), (T0 + DT, 2.0, 100), (T0 + 2 * DT, 3.0, 200)]
    assert store.corrections("s") == [(T0 + DT, 7.0, 200)]
    for bad in ([(T0, -1.0, 1)], [(T0, float("nan"), 1)], [(T0, float("inf"), 1)], [(1.5, 1.0, 1)],
                [(T0, True, 1)], [(T0, 1.0, -1)], [(T0, 1.0, 1.5)]):
        with pytest.raises(StoreError):
            store.record_observations("s", bad, SRC)


def test_the_newest_corrections_are_read_without_all_the_others(store):
    for k in range(3000):                                               # the first value of each is no correction
        store.record_observations(("a", "b")[k % 2], [(T0, float(k), k)], SRC)
    assert store.corrections("a", 6) == [(T0, float(k), k) for k in (2994, 2996, 2998)]
    assert len(store.corrections("a")) == len(store.corrections("b")) == 1499 and store.corrections("c") == []
    steps = []
    store._db.set_progress_handler(lambda: steps.append(1) or 0, 1)
    store.corrections("a", 6)
    store._db.set_progress_handler(None, 1)
    assert len(steps) < 200, len(steps)


def test_a_batch_is_recorded_like_one_sample_after_the_other(store):
    """In any order, with an event time twice in one batch, with several series, and an empty one."""
    rng, first, corrections = random.Random(9), {}, {"a": [], "b": []}
    for _ in range(80):
        series, want = rng.choice("ab"), collections.Counter()
        batch = [(T0 + DT * rng.randrange(60), float(rng.randrange(3)), rng.randrange(10 ** 6)) for _ in range(rng.randrange(12))]
        for ts, v, at in batch:
            kind = "new" if (series, ts) not in first else "duplicate" if first[series, ts][0] == v else "corrected"
            want[kind] += 1
            if kind == "new":
                first[series, ts] = v, at
            elif kind == "corrected":
                corrections[series].append((ts, v, at))
        got = store.record_observations(series, batch, SRC)
        assert (got.new, got.duplicate, got.corrected) == (want["new"], want["duplicate"], want["corrected"])
    for series in "ab":
        assert store.observations(series, 0, 10 ** 11) == sorted((ts, *seen) for (of, ts), seen in first.items() if of == series)
        assert store.corrections(series) == corrections[series] != []


# --- checkpoints and exactly-once recovery ----------------------------------------------------------------------

def count_fold(state, o):
    return {"n": state["n"] + 1, "ids": state["ids"] + [o.issuance_id]}


def initial():
    return {"n": 0, "ids": []}


def three_outcomes(store):
    ids = []
    for k in range(3):
        rec, _ = store.commit_issuance(key(T0 + k * DT), bundle(T0 + k * DT), models=MODELS)
        ids.append(rec.issuance_id)
    store.clock.set((T0 + 3000) * 1000)
    for iid in ids:
        store.commit_outcome(iid, "m", "scored", {"iid": iid})
    return ids


def test_recovery_applies_each_outcome_once(store):
    ids = three_outcomes(store)
    outs = store.outcomes_after(EK, 0)
    store.write_checkpoint(EK, {"n": 2, "ids": ids[:2]}, outs[1].seq)
    state, last, applied = store.recover(EK, count_fold, initial)
    assert (state, last, applied) == ({"n": 3, "ids": ids}, outs[2].seq, 1)
    assert store.recover(EK, count_fold, initial) == (state, last, applied)      # recover writes nothing
    store.write_checkpoint(EK, state, last)
    assert store.recover(EK, count_fold, initial) == (state, last, 0)
    with pytest.raises(StoreError):
        store.write_checkpoint(EK, state, last - 1)                               # never backwards
    cp = store.latest_checkpoint(EK)
    assert store.write_checkpoint(EK, state, last) == cp                          # identical: nothing written


def test_only_the_latest_checkpoints_are_kept(store):
    for k in range(6):
        store.write_checkpoint(EK, {"k": k}, 0)
    rows = store._db.execute("SELECT count(*) FROM checkpoints").fetchone()[0]
    assert rows == 3 and store.latest_checkpoint(EK).state == {"k": 5}


def test_the_checkpoints_of_an_epoch_that_is_gone_go_when_its_observations_go(tmp_path):
    clock, day, other = ManualClock((T0 + 1200) * 1000), 86400, "f" * 64
    s = open_store(tmp_path / "j.sqlite", clock=clock, retention_seconds=day, observation_retention_seconds=4 * day)
    for ek in (EK, other):
        i, _ = s.commit_issuance(key(ek=ek), bundle(), models=MODELS)
        s.commit_outcome(i.issuance_id, "m", "scored", {"y": 1.0})
        s.write_checkpoint(ek, {"n": 1}, s.outcomes_after(ek, 0)[-1].seq)
    for days in range(1, 8):
        now = T0 + days * day
        clock.set(now * 1000)
        s.commit_issuance(key(now), bundle(now), models=MODELS)                  # the first one goes on, with the checkpoint that it has
        s.compact(now)
        assert s.latest_checkpoint(EK) is not None and (s.latest_checkpoint(other) is None) == (days > 4), days
    assert [i for i in s.issuances(other)] == [] and s.retention_summary(other)["issued"] == 1      # what is known of it: how many there were
    s.close()


def test_a_tampered_checkpoint_is_corrupt(store, tmp_path):
    store.write_checkpoint(EK, {"n": 1}, 0)
    raw = sqlite3.connect(str(tmp_path / "j.sqlite"))
    raw.execute("DROP TRIGGER checkpoints_immutable")
    raw.execute("UPDATE checkpoints SET payload = ?", (b'{"n":100}',))
    raw.commit()
    raw.close()
    with pytest.raises(StoreCorrupt):
        store.latest_checkpoint(EK)


# --- process crashes before and after commit --------------------------------------------------------------------

CRASH = textwrap.dedent("""
    import json, os, sys
    from forecasting.clock import ManualClock
    from forecasting.store import ForecastStore, IssuanceKey
    path, stage, op = sys.argv[1], sys.argv[2], sys.argv[3]
    T0 = 1_793_966_400
    s = ForecastStore(path, clock=ManualClock((T0 + 3000) * 1000), store_id="test-store")
    k = IssuanceKey("e" * 64, T0, T0, T0 + 1200, "5" * 64)
    MODELS = tuple(sys.argv[5].split(",")) if len(sys.argv) > 5 else ("m",)
    if op == "outcome":
        rec = s.get_issuance(k)
    if op == "compact":
        s = ForecastStore(path, clock=ManualClock((T0 + 3000) * 1000), store_id="test-store",
                          retention_seconds=86400, observation_retention_seconds=86400)
    s._fault_hook = lambda st: os._exit(17) if st == stage else None
    if op == "issuance":
        s.commit_issuance(k, {"decision_origin": T0, "point_rps": [1.0], "issued_at_ms": 1}, models=MODELS)
    elif op == "outcome":
        s.commit_outcome(rec.issuance_id, sys.argv[4] if len(sys.argv) > 4 else "m", "scored", {"y": 3.0})
    elif op == "compact":
        s.compact(T0 + 86400 + 4 * 3600)
    os._exit(0)
""")


def crash(path, stage, op, *extra):
    env = {**{k: v for k, v in os.environ.items() if not k.startswith("PYTHON")}, "PYTHONPATH": str(ML_ENGINE),
           "KUBECONFIG": "/dev/null"}
    p = subprocess.run([sys.executable, "-c", CRASH, str(path), stage, op, *extra], cwd=ML_ENGINE, env=env,
                       capture_output=True, text=True, timeout=60)
    assert p.returncode == 17, p.stderr[-2000:]


def test_a_crash_before_commit_leaves_nothing_and_the_retry_commits(tmp_path):
    path = tmp_path / "j.sqlite"
    open_store(path).close()
    crash(path, "before_commit", "issuance")
    s = open_store(path, clock=ManualClock((T0 + 3000) * 1000))
    assert s.issuances() == [] and s.healthy
    s.verify()
    rec, created = s.commit_issuance(key(), {"decision_origin": T0, "point_rps": [1.0], "issued_at_ms": 1}, models=MODELS)
    assert created and len(s.issuances()) == 1


def test_a_crash_after_commit_keeps_the_issuance_and_the_retry_returns_it(tmp_path):
    path = tmp_path / "j.sqlite"
    open_store(path).close()
    crash(path, "after_commit", "issuance")
    s = open_store(path, clock=ManualClock((T0 + 3000) * 1000))
    s.verify()
    [rec] = s.issuances()
    again, created = s.commit_issuance(key(), {"decision_origin": T0, "point_rps": [1.0], "issued_at_ms": 1}, models=MODELS)
    assert not created and again == rec                  # a retry after a lost response counts once
    with pytest.raises(IntegrityConflict):              # and a recomputation cannot replace it
        s.commit_issuance(key(), {"decision_origin": T0, "point_rps": [2.0], "issued_at_ms": 1}, models=MODELS)


@pytest.mark.parametrize("stage,durable", [("before_commit", False), ("after_commit", True)])
def test_outcome_crashes_recover_exactly_once(tmp_path, stage, durable):
    path = tmp_path / "j.sqlite"
    s = open_store(path)
    s.commit_issuance(key(), bundle(), models=MODELS)
    s.close()
    crash(path, stage, "outcome")
    s = open_store(path, clock=ManualClock((T0 + 3000) * 1000))
    s.verify()
    assert len(s.outcomes_after(EK, 0)) == int(durable)
    state, last, applied = s.recover(EK, count_fold, initial)
    assert (state["n"], applied) == (int(durable), int(durable))
    s.write_checkpoint(EK, state, last)
    s.close()
    s = open_store(path, clock=ManualClock((T0 + 3000) * 1000))      # a second restart applies nothing again
    assert s.recover(EK, count_fold, initial)[2] == 0 and s.recover(EK, count_fold, initial)[0]["n"] == int(durable)


# --- disk full and quota ----------------------------------------------------------------------------------------

def fill(store, n=10_000):
    for k in range(n):
        store.commit_issuance(key(T0 + k * DT), {"pad": "x" * 6000, "k": k}, models=MODELS)


def test_the_quota_check_refuses_before_the_disk_fills(tmp_path):
    s = open_store(tmp_path / "j.sqlite", quota_bytes=256 << 10)
    with pytest.raises(StoreFull):
        fill(s)
    assert not s.healthy and "quota" in s.problem
    with pytest.raises(StoreUnavailable):          # sticky: no further writes from this handle
        s.record_observations("s", [(T0, 1.0, 1)], SRC)
    s.close()


def test_a_real_sqlite_full_marks_the_store_unhealthy_without_partial_records(tmp_path, monkeypatch):
    path = tmp_path / "j.sqlite"
    s = open_store(path, quota_bytes=256 << 10)
    monkeypatch.setattr(s, "_check_quota", lambda incoming: None)     # only SQLite's max_page_count remains
    with pytest.raises(StoreFull) as e:
        fill(s)
    assert "full" in str(e.value) and not s.healthy
    committed = len(s.issuances())
    s.close()
    big = open_store(path, quota_bytes=64 << 20)
    big.verify()
    recs = big.issuances()
    assert len(recs) == committed > 0 and [r.payload()["k"] for r in recs] == list(range(committed))
    big.commit_issuance(key(T0 + committed * DT), {"k": committed}, models=MODELS)         # space again: writes resume
    big.close()


# --- corruption -------------------------------------------------------------------------------------------------

def test_a_file_that_is_not_a_journal_is_corrupt(tmp_path):
    p = tmp_path / "j.sqlite"
    p.write_bytes(b"this is not sqlite" * 400)
    with pytest.raises(StoreCorrupt):
        open_store(p)


def test_a_damaged_header_is_corrupt(tmp_path):
    p = tmp_path / "j.sqlite"
    s = open_store(p)
    s.commit_issuance(key(), bundle(), models=MODELS)
    s._db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    s.close()
    data = bytearray(p.read_bytes())
    data[0:16] = b"\x00" * 16
    p.write_bytes(bytes(data))
    with pytest.raises(StoreCorrupt):
        open_store(p)


def test_damaged_pages_are_detected(tmp_path):
    p = tmp_path / "j.sqlite"
    s = open_store(p)
    for k in range(40):
        s.commit_issuance(key(T0 + k * DT), {"pad": "y" * 3000, "k": k}, models=MODELS)
    s._db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    s.close()
    data = bytearray(p.read_bytes())
    page = 4096
    for off in range(2 * page, len(data), page):        # scribble over every page after the schema
        data[off + 8:off + 64] = b"\xff" * 56
    p.write_bytes(bytes(data))
    with pytest.raises(StoreUnavailable):
        s = open_store(p)
        s.verify()


@pytest.mark.parametrize("end, looks", [("closed", False), ("crashed", True), ("closed, opened and crashed", True),
                                        ("closed after a failure", True), ("closed, and changed by somebody", True),
                                        ("closed, and half a note", True), ("closed, and a WAL beside it", True)])
def test_a_start_reads_the_whole_journal_unless_it_was_closed_well(tmp_path, end, looks):
    (tmp_path / "state").mkdir()
    p = tmp_path / "state" / "j.sqlite"
    s = open_store(p)
    for k in range(40):
        s.commit_issuance(key(T0 + k * DT), {"pad": "y" * 3000, "k": k}, models=MODELS)
    s._db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    if end == "closed after a failure":
        s._fail("simulated I/O failure")
    if end != "crashed":
        s.close()
    if end == "closed, opened and crashed":
        s = open_store(p)
    if end == "closed, and half a note":
        note = p.with_name("j.sqlite.closed")
        note.write_text(note.read_text()[:-20])
    if end == "closed, and a WAL beside it":                           # somebody has put files of two days together
        p.with_name("j.sqlite-wal").touch()
    if end.endswith("crashed"):
        shutil.copytree(tmp_path / "state", tmp_path / "left")         # what a process leaves that ends here
        s.close()
        p = tmp_path / "left" / "j.sqlite"
    then, data = p.stat(), bytearray(p.read_bytes())
    for off in range(len(data) // 8192 * 4096, len(data), 4096):       # only a look at every page finds it: these hold issuances
        data[off + 8:off + 64] = b"\xff" * 56
    p.write_bytes(bytes(data))
    if end != "closed, and changed by somebody":
        os.utime(p, ns=(then.st_atime_ns, then.st_mtime_ns))
    if looks:
        with pytest.raises(StoreCorrupt, match="quick_check"):
            open_store(p)
        return
    s = open_store(p)
    with pytest.raises(StoreUnavailable):                              # found by the first who reads it
        s.issuances()
    assert not s.healthy
    s.close()
    with pytest.raises(StoreCorrupt, match="quick_check"):             # and it was not closed well this time
        open_store(p)


@pytest.fixture
def opened(monkeypatch):
    """Open a journal: the store, and whether that read the whole file."""
    def look(path):
        said, connect = [], sqlite3.connect

        def traced(*a, **kw):
            db = connect(*a, **kw)
            db.set_trace_callback(said.append)
            return db

        with monkeypatch.context() as m:
            m.setattr(sqlite3, "connect", traced)
            s = open_store(path)
        s._db.set_trace_callback(None)
        return s, "PRAGMA quick_check" in said
    return look


class Older(ForecastStore):
    """A version that knows neither the note nor the mark: it leaves both where they are."""

    def _take_note(self):
        return None

    def _tx(self):
        self._marked = False
        return super()._tx()

    def close(self):
        self._db.close()


@pytest.mark.parametrize("adds", ["the next issuance", "an issuance from before the clock was set back", "an outcome"])
def test_a_note_does_not_outlive_an_older_version(tmp_path, opened, adds):
    """The service was set back to an older version for a while. The note and the mark of before are still there, and they fit each
    other, but they say nothing about what that version has added; also when the file has its former size and time of change."""
    p, note = tmp_path / "j.sqlite", tmp_path / "j.sqlite.closed"
    s = open_store(p, clock=ManualClock((T0 + 9000) * 1000))
    for i, ek in enumerate((EK, "f" * 64)):                              # the older version adds no table and no page of its own
        done, _ = s.commit_issuance(key(T0 + DT, ek=ek), bundle(T0 + DT), models=MODELS)
        if i or adds != "an outcome":
            for m in MODELS:
                s.commit_outcome(done.issuance_id, m, "scored", {"y": 1.0})
    assert [i.seq for i in s.open_issuances(EK, "m", T0 + 9000)] == ([1] if adds == "an outcome" else []) and s.latest_issuance(EK).seq == 1
    s.close()
    then, kept = p.stat(), note.read_bytes()

    s = Older(str(p), clock=ManualClock((T0 + 9000) * 1000), store_id="test-store")
    if adds == "an outcome":
        s.commit_outcome(s.issuances(EK)[0].issuance_id, "m", "scored", {"y": 1.0})
    else:
        origin = T0 + 2 * DT if adds == "the next issuance" else T0
        s.commit_issuance(key(origin), bundle(origin), models=MODELS)
    s.close()
    assert note.read_bytes() == kept and p.stat().st_size == then.st_size
    os.utime(p, ns=(then.st_atime_ns, then.st_mtime_ns))

    s, looked = opened(p)
    assert looked and not note.exists()
    assert [i.seq for i in s.open_issuances(EK, "m", T0 + 9000)] == ([] if adds == "an outcome" else [3])
    assert s.latest_issuance(EK).seq == (3 if adds == "the next issuance" else 1)
    s.close()
    s, looked = opened(p)                                                # and this one is closed by who knows the note
    assert not looked
    s.close()


def test_a_note_fits_one_state_of_one_journal(tmp_path, opened):
    """One journal went on in two ways from the same file: in one the epoch got its outcome and its next issuance, in the other another
    epoch has the issuance with that number. Both were closed well, and both files have the same size and time of change. The note of the one
    says nothing about the other, and none counts with another digit in it, or after the journal was written to again."""
    p, note, other = tmp_path / "j.sqlite", tmp_path / "j.sqlite.closed", "f" * 64
    s = open_store(p)
    first, _ = s.commit_issuance(key(), bundle(), models=MODELS)
    s.close()
    both, states = (p.read_bytes(), note.read_bytes()), {}
    for way in ("on", "aside"):
        p.write_bytes(both[0])
        s = open_store(p, clock=ManualClock((T0 + 3000) * 1000))
        s.commit_issuance(key(T0 + DT, ek=EK if way == "on" else other), bundle(T0 + DT), models=MODELS)
        if way == "on":
            for i in s.issuances():
                s.commit_outcome(i.issuance_id, "m", "scored", {"y": 1.0})
        want = s.open_issuances(EK, "m", T0 + 3000), s.latest_issuance(EK)
        assert [i.seq for i in want[0]] == ([] if way == "on" else [1]) and want[1].seq == (2 if way == "on" else 1)
        s.close()
        os.utime(p, ns=(0, 0))
        stamp, *rest = json.loads(note.read_text())
        states[way] = p.read_bytes(), json.dumps([[stamp[0], 0], *rest]), want
    assert len(states["on"][0]) == len(states["aside"][0]) != 0

    def found(journal, text, write=False):
        for f in tmp_path.iterdir():
            f.unlink()
        p.write_bytes(journal)
        note.write_text(text)
        os.utime(p, ns=(0, 0))
        s, looked = opened(p)
        assert not note.exists()
        answers = s.open_issuances(EK, "m", T0 + 3000), s.latest_issuance(EK)
        if write:
            s.record_observations("s", [(T0, 1.0, 1)], SRC)
        s._db.close()                                                    # the process ends here, and leaves no note
        return answers, looked

    for way, its_own in (("on", "on"), ("aside", "aside"), ("on", "aside"), ("aside", "on")):
        journal, _, want = states[way]
        assert found(journal, states[its_own][1]) == (want, way != its_own), (way, its_own)
    text, tried = states["on"][1], 0
    for i, c in enumerate(text):
        if c.isdigit():
            tried += 1
            assert found(states["on"][0], text[:i] + str((int(c) + 1) % 10) + text[i + 1:]) == (states["on"][2], True), text[:i]
    assert tried > 40
    surrogate = json.dumps([[len(states["on"][0]), 0], json.loads(text)[1].replace(EK, "\ud9ee" + EK[1:], 1)])
    assert found(states["on"][0], surrogate) == (states["on"][2], True)
    assert found(states["on"][0], text) == found(p.read_bytes(), text, write=True) == (states["on"][2], False)     # a start writes nothing
    assert found(p.read_bytes(), text) == (states["on"][2], True)
    s = open_store(p)
    s._newest[EK] = (T0 + DT, first.seq)                                 # a position is a number of the epoch's own, or none
    s._newest[other] = (T0 + DT, 2)
    assert s.latest_issuance(EK) == first and s.latest_issuance(other) is None
    s.close()


def test_a_tampered_bundle_is_corrupt_and_disables_the_store(store, tmp_path):
    store.commit_issuance(key(), bundle(), models=MODELS)
    raw = sqlite3.connect(str(tmp_path / "j.sqlite"))
    raw.execute("DROP TRIGGER issuances_immutable")
    raw.execute("UPDATE issuances SET bundle = ?", (json.dumps(bundle(points=(9.0,))).encode(),))
    raw.commit()
    raw.close()
    with pytest.raises(StoreCorrupt):
        store.get_issuance(key())
    assert not store.healthy
    with pytest.raises(StoreUnavailable):
        store.commit_issuance(key(T0 + DT), bundle(T0 + DT), models=MODELS)


def test_an_unknown_schema_version_is_refused(tmp_path):
    p = tmp_path / "j.sqlite"
    open_store(p).close()
    raw = sqlite3.connect(str(p))
    raw.execute("DROP TRIGGER meta_fixed")
    raw.execute("UPDATE meta SET value = '99' WHERE key = 'schema_version'")
    raw.commit()
    raw.close()
    with pytest.raises(StoreCorrupt):
        open_store(p)


# --- retention --------------------------------------------------------------------------------------------------

def test_retention_removes_only_old_windows_and_keeps_the_denominators(tmp_path):
    s = open_store(tmp_path / "j.sqlite", retention_seconds=86400, observation_retention_seconds=2 * 86400)
    ids = []
    for k in range(10):
        rec, _ = s.commit_issuance(key(T0 + k * 3600), bundle(T0 + k * 3600), models=MODELS)
        ids.append(rec)
    s.record_observations("s", [(T0 - 2 * 86400 - DT, 1.0, 1), (T0, 2.0, 1)], SRC)
    s.clock.set((T0 + 12 * 3600) * 1000)
    for rec in ids[:6]:
        s.commit_outcome(rec.issuance_id, "m", "scored" if rec.key.decision_origin % 7200 else "unscorable", {})
    s.write_checkpoint(EK, {"n": 6}, s.outcomes_after(EK, 0)[-1].seq)     # every outcome folded in
    removed = s.compact(T0 + 86400 + 4 * 3600)          # horizon T0 + 4 h: windows k = 0..3 end before it
    assert removed == {"issuances": 4, "outcomes": 4, "observations": 1, "kept": 0}
    assert [r.key.decision_origin for r in s.issuances()] == [T0 + k * 3600 for k in range(4, 10)]
    summary = s.retention_summary(EK)
    assert (summary["issued"], summary["scored"], summary["unscorable"]) == (4, 2, 2)
    assert summary["through_window_end"] == T0 + 4 * 3600 and len(summary["digest"]) == 64
    assert s.compact(T0 + 86400) == {"issuances": 0, "outcomes": 0, "observations": 0, "kept": 0}  # never back
    raw = sqlite3.connect(str(tmp_path / "j.sqlite"))
    with pytest.raises(sqlite3.IntegrityError):                  # newer windows are still protected
        raw.execute("DELETE FROM issuances")
    raw.close()
    s.verify()
    assert s.export_manifest()["counts"]["issuances"] == 6


def test_two_stores_that_correct_each_other_without_end_do_not_fill_the_journal(tmp_path, monkeypatch):
    """Two Prometheus replicas behind one Service give slightly different rates for the same time. The newest of these
    corrections stay, as long as their observations; a journal that is full of them gets its room back in portions."""
    monkeypatch.setattr(store_module, "CORRECTIONS_KEPT", 100)
    s = open_store(tmp_path / "j.sqlite", retention_seconds=86400, observation_retention_seconds=2 * 86400,
                   quota_bytes=256 << 10)
    times = [T0 - 2 * 86400 + k * 3600 for k in range(1, 49)]
    s.record_observations("s", [(ts, 1.0, 1) for ts in times], SRC)
    for k in range(2, 60):                                       # far more than the quota holds
        s.record_observations("s", [(ts, float(k), k) for ts in times], SRC)
        s.clock.advance(1000)
    left = [len(s.corrections("s"))]
    while len(left) < 3 or left[-1] < left[-2]:
        s.compact(T0 + 60 + len(left))
        left.append(len(s.corrections("s")))
    assert left[0] > 400 and max(a - b for a, b in zip(left, left[1:])) == 100
    assert s.corrections("s") == [(ts, float(k), k) for k in (57, 58, 59) for ts in times][-100:]
    s.compact(times[-2] + 2 * 86400)                             # all observations but the last two are too old
    assert [ts for ts, _, _ in s.observations("s", 0, T0)] == times[-2:]
    assert s.corrections("s") == [(ts, float(k), k) for k in (57, 58, 59) for ts in times[-2:]]
    s.verify()


def test_the_journal_digest_ignores_row_numbers_but_not_content(tmp_path):
    a, b = open_store(tmp_path / "a.sqlite"), open_store(tmp_path / "b.sqlite")
    for s in (a, b):
        s.commit_issuance(key(), bundle(), models=MODELS)
    assert a.journal_digest() == b.journal_digest()
    b.record_observations("s", [(T0, 1.0, 1)], SRC)
    assert a.journal_digest() != b.journal_digest()


# --- maturation -------------------------------------------------------------------------------------------------

TARGETS = [T0 + DT, T0 + 2 * DT, T0 + 3 * DT]
END = TARGETS[-1]


def outcome(received, now_s, upper=None, settle=120, grace=600, excluded=None):
    return window_outcome(targets=TARGETS, base_rps=2.0, upper_rps=upper, received=received, now_ms=int(now_s * 1000),
                          settlement_s=settle, grace_s=grace, excluded=excluded)


def full(at_s=END + 60):
    return {t: (v, at_s * 1000) for t, v in zip(TARGETS, (1.0, 3.5, 2.0))}


def test_a_window_scores_only_when_every_point_has_arrived():
    assert outcome(full(), END + 119) is None                                  # not settled yet
    status, p = outcome(full(), END + 120, upper=3.0)
    assert status == "scored" and p["y_window_max_rps"] == 3.5 and p["covered"] is False
    assert p["residual_rps"] == 1.5 and p["abs_error_rps"] == 1.5 and p["completed_at_ms"] == (END + 60) * 1000
    assert outcome(full(), END + 120, upper=3.5)[1]["covered"] is True
    assert outcome(full(), END + 120)[1]["covered"] is None                    # no bound issued: no coverage claim
    assert outcome(full(), END + 120)[1]["values_sha256"] == sha256_hex(b"[1.0,3.5,2.0]")


def test_missing_and_late_truth():
    gap = {t: v for t, v in full().items() if t != TARGETS[1]}
    assert outcome(gap, END + 120) is None and outcome(gap, END + 719) is None    # waiting out the grace
    status, p = outcome(gap, END + 720)
    assert status == "unscorable" and p["missing_targets"] == 1 and p["first_missing"] == TARGETS[1]
    late = {**gap, TARGETS[1]: (3.5, (END + 700) * 1000)}                       # arrives within the grace
    assert outcome(late, END + 699) is None
    assert outcome(late, END + 700)[0] == "scored"
    future = {**gap, TARGETS[1]: (3.5, (END + 2000) * 1000)}                    # received after now: not there yet
    assert outcome(future, END + 720)[0] == "unscorable"


# --- compaction keeps recovery and issuance identity intact (Codex review P1/P2) ---------------------------------

def compaction_fixture(path):
    """Six hourly issuances with outcomes, a checkpoint covering the first four outcomes only, two open ones."""
    s = open_store(path, retention_seconds=86400, observation_retention_seconds=86400)
    recs = [s.commit_issuance(key(T0 + k * 3600), bundle(T0 + k * 3600), models=MODELS)[0] for k in range(8)]
    s.clock.set((T0 + 12 * 3600) * 1000)
    for rec in recs[:6]:
        s.commit_outcome(rec.issuance_id, "m", "scored", {"iid": rec.issuance_id})
    outs = s.outcomes_after(EK, 0)
    s.write_checkpoint(EK, {"n": 4, "ids": [o.issuance_id for o in outs[:4]]}, outs[3].seq)
    return s, recs


def test_compaction_removes_only_checkpoint_covered_outcomes(tmp_path):
    s, recs = compaction_fixture(tmp_path / "j.sqlite")
    before = s.recover(EK, count_fold, initial)
    # Horizon T0 + 7 h: windows k = 0..6 ended before it. k = 0..3 are covered; 4, 5 are not; 6 is still open.
    assert s.compact(T0 + 86400 + 7 * 3600) == {"issuances": 4, "outcomes": 4, "observations": 0, "kept": 3}
    assert [r.key.decision_origin for r in s.issuances()] == [T0 + k * 3600 for k in range(4, 8)]
    assert s.recover(EK, count_fold, initial) == before          # same state, same last seq, same applied count
    assert s.retention_summary(EK)["issued"] == 4
    s.verify()


def test_compaction_without_a_checkpoint_removes_nothing(tmp_path):
    s = open_store(tmp_path / "j.sqlite", retention_seconds=86400, observation_retention_seconds=86400)
    rec, _ = s.commit_issuance(key(), bundle(), models=MODELS)
    s.clock.set((T0 + 3000) * 1000)
    s.commit_outcome(rec.issuance_id, "m", "scored", {})
    assert s.compact(T0 + 2 * 86400)["kept"] == 1 and len(s.issuances()) == 1
    assert s.recover(EK, count_fold, initial)[2] == 1


@pytest.mark.parametrize("stage", ["before_commit", "after_commit"])
def test_a_crash_during_compaction_keeps_recovery_exact(tmp_path, stage):
    path = tmp_path / "j.sqlite"
    s, _ = compaction_fixture(path)
    before = s.recover(EK, count_fold, initial)
    s.close()
    crash(path, stage, "compact")
    s = open_store(path, clock=ManualClock((T0 + 12 * 3600) * 1000), retention_seconds=86400,
                   observation_retention_seconds=86400)
    s.verify()
    assert len(s.issuances()) == (4 if stage == "after_commit" else 8)
    assert s.recover(EK, count_fold, initial) == before
    s.compact(T0 + 86400 + 4 * 3600)                         # a rerun after the restart is harmless
    assert s.recover(EK, count_fold, initial) == before


def test_retired_keys_can_never_be_reissued(tmp_path):
    s, recs = compaction_fixture(tmp_path / "j.sqlite")
    s.compact(T0 + 86400 + 7 * 3600)
    gone = recs[0]
    for payload in (gone.payload(), bundle(T0, points=(9.0,))):          # same bytes or different: both refused
        with pytest.raises(RetiredKey):
            s.commit_issuance(gone.key, payload, models=MODELS)
        with pytest.raises(RetiredKey):
            s.get_or_issue(gone.key, lambda iid: payload, models=MODELS)
    with pytest.raises(RetiredKey):                                       # a never-issued key below the horizon
        s.commit_issuance(key(T0 + 30 * 60), bundle(T0 + 30 * 60), models=MODELS)
    kept = recs[4]                                                        # below the horizon but still held
    assert s.commit_issuance(kept.key, kept.payload(), models=MODELS) == (kept, False)
    assert s.get_or_issue(kept.key, lambda iid: {}, models=MODELS)[0] == kept
    raw = sqlite3.connect(str(tmp_path / "j.sqlite"))
    with pytest.raises(sqlite3.IntegrityError):                           # the trigger refuses it too
        raw.execute("INSERT INTO issuances (issuance_id, key_sha256, evidence_key, decision_origin, window_start, "
                    "window_end, settings_sha256, bundle, bundle_sha256, committed_at_ms) VALUES "
                    "(?,?,?,?,?,?,?,?,?,?)", (gone.issuance_id, gone.key.sha256, EK, T0, T0, T0 + 1200, SETTINGS,
                                             b"{}", sha256_hex(b"{}"), 1))
    raw.close()
    assert s.healthy


def test_get_or_issue_refuses_both_paths_when_unhealthy(tmp_path):
    s = open_store(tmp_path / "j.sqlite", quota_bytes=256 << 10)
    early = key(T0 - 86400)
    rec, _ = s.commit_issuance(early, bundle(T0 - 86400), models=MODELS)
    with pytest.raises(StoreFull):
        fill(s)
    built = []
    with pytest.raises(StoreUnavailable):                                 # the cached path
        s.get_or_issue(early, lambda iid: built.append(iid) or bundle(), models=MODELS)
    with pytest.raises(StoreUnavailable):                                 # the build path
        s.get_or_issue(key(T0 - 7200), lambda iid: built.append(iid) or bundle(T0 - 7200), models=MODELS)
    assert built == []
    assert s.get_issuance(early) == rec and s.issuances()                 # audit reads stay available


# --- the fixed truth deadline (Codex review P1) -------------------------------------------------------------------

def test_codex_repro_truth_after_the_deadline_is_never_admitted():
    # window end 300 s, settlement 120, grace 600: the deadline is 1020 s. Truth received at 1100 s, processed at 1200 s.
    got = window_outcome(targets=[300], base_rps=1.0, upper_rps=None, received={300: (5.0, 1_100_000)},
                         now_ms=1_200_000, settlement_s=120, grace_s=600)
    assert got[0] == "unscorable" and got[1]["deadline_ms"] == 1_020_000


@pytest.mark.parametrize("receipt_s,now_s,status", [
    (1020, 1020, "scored"),            # received exactly at the deadline, processed then
    (1020, 5000, "scored"),            # ... or much later: the same answer
    (1021, 1021, "unscorable"),        # one second late
    (1021, 99999, "unscorable"),
    (1019, 1018, None),                # not received yet at now, deadline not reached: pending
    (1100, 1019, None),
])
def test_the_deadline_boundary_does_not_depend_on_processing_time(receipt_s, now_s, status):
    got = window_outcome(targets=[300], base_rps=1.0, upper_rps=None, received={300: (5.0, receipt_s * 1000)},
                         now_ms=now_s * 1000, settlement_s=120, grace_s=600)
    assert (got[0] if got else None) == status


def test_a_restart_after_expiry_closes_the_window_unscorable(tmp_path):
    # The service was down across the deadline; the truth arrived while it was down, after the deadline.
    path = tmp_path / "j.sqlite"
    s = open_store(path)
    rec, _ = s.commit_issuance(key(lead=300), bundle(points=(1.0,)), models=MODELS)
    s.close()
    s = open_store(path, clock=ManualClock((T0 + 5000) * 1000))
    received = {T0 + 300: (2.0, (T0 + 300 + 120 + 600 + 1) * 1000)}
    status, payload = window_outcome(targets=[T0 + 300], base_rps=1.0, upper_rps=None, received=received,
                                     now_ms=s.clock.now_ms(), settlement_s=120, grace_s=600)
    s.commit_outcome(rec.issuance_id, "m", status, payload)
    assert s.outcomes_after(EK, 0)[0].status == "unscorable"


def test_excluded_truth_is_unscorable_at_close():
    status, p = outcome(full(), END + 120, excluded=lambda t: "incident-7" if t == TARGETS[1] else None)
    assert status == "unscorable" and p["reason"] == "excluded" and p["exclusion"] == "incident-7"
    assert outcome(full(), END + 119, excluded=lambda t: "x") is None          # still waits for the close


# --- expected model sets: compaction waits for every model (Codex review P1) -------------------------------------

def two_model_fixture(path):
    """One two-model bundle (window ended long ago): seasonal_naive scored and checkpointed, statistical pending."""
    s = open_store(path, retention_seconds=86400, observation_retention_seconds=86400)
    rec, _ = s.commit_issuance(key(), bundle(), models=TWO)
    s.clock.set((T0 + 3000) * 1000)
    s.commit_outcome(rec.issuance_id, "seasonal_naive", "scored", {"y": 1.0})
    checkpoint_all(s)
    return s, rec


def checkpoint_all(s):
    state, last, _ = s.recover(EK, count_fold, initial)
    s.write_checkpoint(EK, state, last)


def test_the_expected_model_set_is_persisted_and_enforced(tmp_path):
    s, rec = two_model_fixture(tmp_path / "j.sqlite")
    assert rec.models == TWO and s.get_issuance(key()).models == TWO
    with pytest.raises(StoreError):
        s.commit_outcome(rec.issuance_id, "lstm", "scored", {})               # not an expected model
    with pytest.raises(IntegrityConflict):
        s.commit_issuance(key(), bundle(), models=("seasonal_naive",))       # same bytes, other model set
    with pytest.raises(IntegrityConflict):
        s.get_or_issue(key(), lambda iid: bundle(), models=("statistical", "lstm"))
    assert s.commit_issuance(key(), bundle(), models=("statistical", "seasonal_naive")) == (rec, False)  # order-free
    for bad in ((), ("m", "m"), ("a", "b", "c", "d"), ("Bad-Name",), "m", [1]):
        with pytest.raises(StoreError):
            s.commit_issuance(key(T0 + DT), bundle(T0 + DT), models=bad)
    assert [i.issuance_id for i in s.open_issuances(EK, "statistical", T0 + 3000)] == [rec.issuance_id]
    assert s.open_issuances(EK, "lstm", T0 + 3000) == []                     # never expected: never open


def test_partial_completion_is_never_compacted(tmp_path):
    # Codex repro: seasonal_naive committed and checkpointed, statistical pending, then compaction.
    s, rec = two_model_fixture(tmp_path / "j.sqlite")
    assert s.compact(T0 + 3 * 86400) == {"issuances": 0, "outcomes": 0, "observations": 0, "kept": 1}
    assert [i.issuance_id for i in s.open_issuances(EK, "statistical", T0 + 3000)] == [rec.issuance_id]
    s.commit_outcome(rec.issuance_id, "statistical", "unscorable", {"reason": "missing_truth"})   # still possible
    assert s.compact(T0 + 3 * 86400 + 1)["kept"] == 1             # complete, but statistical not checkpointed yet
    checkpoint_all(s)
    assert s.compact(T0 + 3 * 86400 + 2) == {"issuances": 1, "outcomes": 2, "observations": 0, "kept": 0}
    assert s.issuances() == [] and s.retention_summary(EK)["issued"] == 1


def test_full_completion_is_compacted_with_recovery_unchanged(tmp_path):
    s, rec = two_model_fixture(tmp_path / "j.sqlite")
    s.commit_outcome(rec.issuance_id, "statistical", "scored", {"y": 2.0})
    checkpoint_all(s)
    before = s.recover(EK, count_fold, initial)
    assert s.compact(T0 + 3 * 86400)["issuances"] == 1
    assert s.recover(EK, count_fold, initial) == before
    with pytest.raises(RetiredKey):
        s.commit_issuance(key(), bundle(), models=TWO)
    s.verify()


@pytest.mark.parametrize("stage", ["before_commit", "after_commit"])
def test_a_crash_across_the_completion_transition_recovers_exactly(tmp_path, stage):
    path = tmp_path / "j.sqlite"
    s, rec = two_model_fixture(path)
    s.close()
    crash(path, stage, "outcome", "statistical", ",".join(TWO))       # the last model's outcome, killed mid-commit
    s = open_store(path, clock=ManualClock((T0 + 3000) * 1000), retention_seconds=86400,
                   observation_retention_seconds=86400)
    s.verify()
    durable = stage == "after_commit"
    assert len(s.outcomes_after(EK, 0)) == 1 + durable
    assert s.compact(T0 + 3 * 86400)["kept"] == 1                    # never removed before it is checkpointed
    if not durable:                                                  # the restarted service closes it itself
        assert len(s.open_issuances(EK, "statistical", T0 + 3000)) == 1
        s.commit_outcome(rec.issuance_id, "statistical", "scored", {"y": 3.0})
    state, last, applied = s.recover(EK, count_fold, initial)
    assert (state["n"], applied) == (2, 1)                           # each outcome folded exactly once
    s.write_checkpoint(EK, state, last)
    assert s.compact(T0 + 3 * 86400 + 1)["issuances"] == 1
    assert s.recover(EK, count_fold, initial) == (state, last, 0)
