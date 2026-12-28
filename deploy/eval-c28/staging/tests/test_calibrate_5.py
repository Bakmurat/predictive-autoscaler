import copy
import json
import os
import urllib.parse

import pytest

import execlib as X
import calibrate as K
import cal_world as CW
from part2_fixtures import api, make_record  # noqa: F401
from cal_common import (  # noqa: F401
    _con_v2, _no_ready_values, _raw, _result, _write_lock, cal, cert, live_calibration_objects, run)


@pytest.mark.parametrize("trial,mutate,why", [
    ("t001", lambda raw: raw["observations"]["ingress_after"].update(no_ready={"error": "URLError"}),
     "no-ready rejections after the trial: the query failed (URLError)"),
    ("t001", lambda raw: [v.__setitem__(0, v[0] - 200) for v in _no_ready_values(raw, "after")[0]["values"]],
     "no-ready rejections after the trial: the last sample is stale"),
    ("t003", lambda raw: _no_ready_values(raw, "after").clear(),
     "the no-ready rejection counter disappeared during the trial"),
    ("t003", lambda raw: [v.__setitem__(1, "1") for v in _no_ready_values(raw, "after")[0]["values"]],
     "the no-ready rejection counter went backwards"),
    ("t003", lambda raw: [v.__setitem__(1, "NaN") for v in _no_ready_values(raw, "after")[0]["values"]],
     "no-ready rejections after the trial: non-finite samples"),
    ("t003", lambda raw: [v.__setitem__(1, "-2") for v in _no_ready_values(raw, "before")[0]["values"]],
     "no-ready rejections before the trial: a negative counter value"),
    ("t002", lambda raw: raw["observations"]["ingress_after"].update(up={"error": "URLError"}),
     "no-ready rejections after the trial: no series, and ingress_up"),
    # an unsuccessful answer with an empty result is never an absent counter (Codex review of 80529bf, finding 2)
    ("t002", lambda raw: raw["observations"]["ingress_after"]["no_ready"].update(
        response={"status": "error", "data": {"resultType": "matrix", "result": []}}),
     "no-ready rejections after the trial: the query did not succeed (status 'error')"),
    ("t002", lambda raw: raw["observations"]["ingress_after"]["no_ready"].update(
        response={"status": "success", "data": {"result": []}}),
     "no-ready rejections after the trial: not a range (matrix) response"),
    ("t002", lambda raw: raw["observations"]["ingress_after"]["up"]["response"]["data"].update(resultType="vector"),
     "no-ready rejections after the trial: no series, and ingress_up: not a range (matrix) response"),
    ("t002", lambda raw: raw["observations"]["ingress_after"]["up"]["response"].update(status="error"),
     "no-ready rejections after the trial: no series, and ingress_up: the query did not succeed"),
    ("t002", lambda raw: raw["observations"]["ingress_after"]["up"]["response"]["data"].update(result={}),
     "no-ready rejections after the trial: no series, and ingress_up: malformed response"),
    # the received counter's reading is held to the same envelope under v3
    ("t002", lambda raw: raw["observations"]["ingress_after"]["requests"]["response"].update(status="error"),
     "ingress requests after the trial: the query did not succeed"),
    # continuity across trials: t001 observed the counter at 2 on the same ingress pod (finding 1)
    ("t003", lambda raw: [_no_ready_values(raw, s).clear() for s in ("before", "after")],
     "the no-ready rejection counter, observed at 2 in t001, is absent before this trial"),
    ("t003", lambda raw: [v.__setitem__(1, "1") for s in ("before", "after") for v in
                          _no_ready_values(raw, s)[0]["values"]],
     "the no-ready rejection counter went backwards between trials (2 in t001, 1 before this trial"),
])
def test_v3_an_unknown_no_ready_reading_is_incomplete(cal, trial, mutate, why):
    """Absent is 0 only from a successful query of the proven fresh ingress whose counter has not appeared; a failed
    query, a stale or non-finite sample, positive-to-absent, a reset or a negative value is unknown, never 0."""
    ctx = cal()
    ctx.world.no_ready_trials = {"t001": 2}
    run(ctx)
    raw, history = _raw(ctx, trial), K.trial_history(ctx.entries(), ctx.cal, ctx.dir, trial)
    assert K.evaluate_trial(ctx.con, raw, history) == _result(ctx, trial)
    bad = copy.deepcopy(raw)
    mutate(bad)
    r = K.evaluate_trial(ctx.con, bad, history)
    assert r["verdict"] == "INCOMPLETE" and any(w.startswith(why) for w in r["incomplete"]), r["incomplete"]
    assert not any("does not reconcile" in w for w in r["incomplete"])        # unknown, never reconciled as 0


def test_v3_no_ready_never_waives_a_sampled_membership_failure(cal):
    ctx = cal()
    ctx.world.no_ready_trials = {"t003": 3}

    def blip(world, api_):
        if world.disc_extra_window is None and any(k == "jobs" and n.endswith("t003") for (k, _, n) in api_.objects):
            now = world.clock.now()
            world.disc_extra, world.disc_extra_window = {"someone-elses-pod"}, (now + 400, now + 430)
    ctx.world.hooks.append(blip)
    run(ctx)
    r = _result(ctx, "t003")
    assert r["verdict"] == "INCOMPLETE" and r["criteria"]["dispatch"]["no_ready"]["rejected"] == 3
    assert any(w.startswith("discovery over the window: discovery membership") for w in r["incomplete"])
    assert not any("does not reconcile" in w for w in r["incomplete"])         # the accounting itself held


def test_v2_evidence_keeps_the_old_incomplete_and_its_bundles_still_verify(cal, api, monkeypatch):
    """A v2 contract (the closed revision-3 evidence) reduces and verifies exactly as before: the same no-ready
    evidence is still INCOMPLETE under v2; a v2 contract loads (status, verify) but plan and apply refuse it."""
    ctx = cal()
    ctx.world.no_ready_trials = {"t001": 2}
    run(ctx)
    raw = _raw(ctx, "t001")
    r2 = K.evaluate_trial(_con_v2(ctx.con), raw)
    assert r2["verdict"] == "INCOMPLETE" and "no_ready" not in r2["criteria"]["dispatch"]
    assert any("does not reconcile" in w and "exactly once)" in w for w in r2["incomplete"])
    # a calibration the pre-v3 executor ran on a v2 contract (same world, same rejections)
    v2 = cal(contract_over={"schema": CW.V2})
    assert v2.con["schema"] == CW.V2 and "no_ready" not in v2.con["observer"]["discovery"]
    p = K.plan(v2)
    assert any("is read-only" in x and K.CONTRACT_SCHEMA in x for x in p["problems"]), p["problems"]
    plan, digest = CW.reviewed(v2)
    with pytest.raises(X.StagingError, match="is read-only"):
        K.apply(v2, plan, digest)
    assert live_calibration_objects(api, v2.cal) == []
    monkeypatch.setattr(K, "CONTRACT_SCHEMA", CW.V2)             # the executor as it was before contract v3
    v2.world.no_ready_trials = {"t001": 2}
    out = run(v2)
    monkeypatch.undo()
    t1 = _result(v2, "t001")
    assert out["verdict"] == "NOT READY" and cert(v2)["halted"]["category"] == "incomplete"
    assert t1["verdict"] == "INCOMPLETE" and any("does not reconcile" in w for w in t1["incomplete"])
    assert "no_ready" not in json.load(open(os.path.join(v2.dir, "trials", "t001", "observations.json")))[
        "ingress_after"]
    again = CW.context(v2.record, api)                           # today's executor reads the v2 record
    v = K.verify(again)
    assert v["state"] == "closed" and v["bundle"]["reproduced"] and v["bundle"]["verdict"] == "NOT READY"
    assert K.status(again)["state"] == "closed"


def test_v3_validation_requires_the_no_ready_query(cal):
    ctx = cal()
    path = K.record_contract_path(ctx.record)
    con = json.load(open(path))
    assert con["schema"] == K.CONTRACT_SCHEMA == "c28-calibration-contract/v3"
    cases = [(lambda c: c["observer"]["discovery"].pop("no_ready"), "observer.discovery must be exactly"),
             (lambda c: c["observer"]["discovery"].update(
                 no_ready='sum(c28_ingress_no_ready_endpoints_total{namespace="__NAMESPACE__"})'), "using __TARGET__"),
             (lambda c: c["observer"]["discovery"].update(
                 no_ready='timestamp(c28_ingress_no_ready_endpoints_total{target="__TARGET__"})'),
              "must not be a timestamp"),
             (lambda c: c["observer"]["discovery"].update(
                 no_ready='sum by (pod) (c28_ingress_no_ready_endpoints_total{target="__TARGET__"})'),
              "one series per target"),
             # a v2 contract carries exactly the v2 discovery queries
             (lambda c: c.update(schema=CW.V2), "observer.discovery must be exactly")]
    for mutate, msg in cases:
        bad = copy.deepcopy(con)
        mutate(bad)
        open(path, "w").write(json.dumps(bad))
        with pytest.raises(X.StagingError, match=msg):
            K.load_contract(ctx.record, ctx.params)
    ok = _con_v2(con)
    open(path, "w").write(json.dumps(ok))
    assert K.load_contract(ctx.record, ctx.params)[0]["schema"] == CW.V2


@pytest.mark.parametrize("change,why", [
    (lambda world, target: world.no_ready.pop(target), "is absent before this trial (lost between trials"),
    (lambda world, target: world.no_ready.__setitem__(target, 1), "went backwards between trials (2 in t001, 1"),
])
def test_v3_continuity_across_trials_at_runtime_and_in_the_replay(cal, change, why):
    """The counter t001 observed (2) is lost or lowered on the same ingress pod before t003 (while t002 runs on the
    other variant): the executor's result is INCOMPLETE from the earlier trial's recorded evidence, and the offline
    reducer reaches the same verdict from the bundle alone."""
    ctx = cal()
    ctx.world.no_ready_trials = {"t001": 2}
    target = ctx.nm["variants"][0]

    def between(world, api_):
        if not getattr(world, "_changed", False) and any(k == "jobs" and n.endswith("t002")
                                                         for (k, _, n) in api_.objects):
            change(world, target)
            world._changed = True
    ctx.world.hooks.append(between)
    out = run(ctx)
    assert _result(ctx, "t002")["verdict"] == "PASS"
    r = _result(ctx, "t003")
    assert out["verdict"] == "NOT READY" and r["verdict"] == "INCOMPLETE"
    assert any(why in w for w in r["incomplete"]), r["incomplete"]
    assert K.evaluate_trial(ctx.con, _raw(ctx, "t003"))["verdict"] == "PASS"     # what no history would have said
    assert K.reduce_bundle(ctx.dir)["reproduced"]
    assert K.verify(CW.context(ctx.record, ctx.world.api))["bundle"]["verdict"] == "NOT READY"


def test_v3_an_error_envelope_is_never_an_absent_counter_at_runtime(cal):
    """Codex repro: an unsuccessful no_ready answer with an empty result kept a whole trial PASS."""
    ctx = cal()
    real = ctx.world._answer

    def answer(url):
        doc = real(url)
        if "c28_ingress_no_ready_endpoints_total" in urllib.parse.unquote_plus(url):
            doc = {"status": "error", "errorType": "execution", "data": {"resultType": "matrix", "result": []}}
        return doc
    ctx.world._answer = answer
    out = run(ctx)
    r = _result(ctx, "t001")
    assert out["verdict"] == "NOT READY" and r["verdict"] == "INCOMPLETE"
    assert any(w.startswith("no-ready rejections before the trial: the query did not succeed") for w in r["incomplete"])
    assert K.reduce_bundle(ctx.dir)["reproduced"]


def test_process_state_tells_a_missing_process_from_an_unreadable_one(monkeypatch):
    """Status only: a process that does not exist is gone; one whose /proc entry cannot be read (permissions) is
    unknown, and executor_liveness then reports alive None (unverified), never an ended executor."""
    assert K._process_state(os.getpid())["state"] in ("R", "S")
    assert K._process_state(-1)["state"] == "gone"
    import builtins
    real_open = builtins.open

    def deny(path, *a, **k):
        if str(path).startswith("/proc/") and str(path).endswith("/stat"):
            raise PermissionError(13, "denied")
        return real_open(path, *a, **k)
    monkeypatch.setattr(builtins, "open", deny)
    assert K._process_state(os.getpid()) == {"state": "unknown", "why": "PermissionError"}


def test_executor_liveness_is_unknown_when_its_process_cannot_be_inspected(cal, monkeypatch):
    ctx = cal()
    path = _write_lock(ctx)
    try:
        assert K.executor_liveness(ctx.record)["alive"] is True
        monkeypatch.setattr(K, "_process_state", lambda pid: {"state": "unknown", "why": "PermissionError"})
        live = K.executor_liveness(ctx.record)
    finally:
        os.unlink(path)
    assert live["alive"] is None and "cannot be inspected" in live["why"]
