"""What the two applications did in the waves since SINCE (epoch seconds): python3 report.py SINCE [--json | --check]

Both got the same requests at the same moments. "failed" and "slow" are counted by the client; "pod time" is what each of
them cost from ten minutes before the wave to the next wave's ten minutes before (one full period).
--check: exit 0 when in the last complete wave the forecast did what it is for: its application had more ready pods than
the other one when the wave began, all it needed by the end of the ramp, and fewer failed or slow requests.
"""
import json
import os
import sys
import time
import urllib.parse
import urllib.request

import demand

VM = os.environ.get("VM", "http://vm.monitoring.svc:8428")
APPS = os.environ.get("APPS", "web-forecast,web-reactive").split(",")
PHASE = int(os.environ["PHASE"])
CAPACITY = float(os.environ.get("CAPACITY_RPS", "25"))
LEAD = 600


def query(expr, at):
    q = urllib.parse.urlencode({"query": expr, "time": at})
    with urllib.request.urlopen(f"{VM}/api/v1/query?{q}", timeout=20) as r:
        d = json.load(r)["data"]["result"]
    return float(d[0]["value"][1]) if len(d) == 1 else None


def series(expr, start, end, step):
    q = urllib.parse.urlencode({"query": expr, "start": start, "end": end, "step": step})
    with urllib.request.urlopen(f"{VM}/api/v1/query_range?{q}", timeout=20) as r:
        d = json.load(r)["data"]["result"]
    return [(int(t), float(v)) for t, v in d[0]["values"]] if len(d) == 1 else []


def wave(app, start):
    """One wave of one application; None for what the store cannot tell."""
    end = start + demand.HIGH + 30
    out = {k: query(f'increase(demo_client_{k}_total{{service="{app}"}}[{end - start}s])', end) for k in ("sent", "failed", "slow")}
    pods = series(f'demo_ready_pods{{service="{app}"}}', start - LEAD, min(int(time.time()), start - LEAD + demand.PERIOD), 5)
    need = -(-demand.HIGH_RPS // CAPACITY)
    out["ready_at_start"] = next((v for t, v in reversed(pods) if t <= start), None)
    out["ready_by_ramp"] = max((v for t, v in pods if t <= start + demand.RAMP), default=None)
    enough = next((t for t, v in pods if t >= start - LEAD and v >= need), None)
    out["needed"], out["enough_after_s"] = need, None if enough is None else enough - start
    out["pod_minutes"] = round(sum(v for _, v in pods) * 5 / 60, 1) if pods else None
    return out


def early(row):
    """What is missing in one wave before one can say the forecast acted ahead of the demand; empty: nothing."""
    a, b = (row[app] for app in APPS)
    if any(w[k] is None for w in (a, b) for k in ("sent", "failed", "slow", "ready_at_start")) or not a["sent"] or not b["sent"]:
        return ["the store has no complete record of this wave"]
    out = []
    if a["ready_at_start"] <= b["ready_at_start"]:
        out.append(f"{a['ready_at_start']:.0f} ready pods at the start of the wave, the other application had {b['ready_at_start']:.0f}")
    if a["enough_after_s"] is None or a["enough_after_s"] > demand.RAMP:
        out.append(f"the {a['needed']:.0f} pods it needed were not ready by the end of the ramp, only {a['ready_by_ramp']:.0f}")
    bad_a, bad_b = ((w["failed"] + w["slow"]) / w["sent"] for w in (a, b))
    if bad_a >= bad_b:
        out.append(f"{bad_a:.1%} of the requests failed or were slow, {bad_b:.1%} without the forecast")
    return out


def acted(row):
    """What exactly early() found in order, for the wave that passed."""
    a, b = (row[app] for app in APPS)
    when = a["enough_after_s"]
    return (f"the {a['needed']:.0f} pods it needed were ready " + (f"{-when} s before the wave began" if when <= 0 else
            f"{when} s after the wave began, within its ramp of {demand.RAMP} s") +
            f"; at its beginning {a['ready_at_start']:.0f} were ready, without the forecast {b['ready_at_start']:.0f}; fewer requests failed or were slow")


def waiting(since, now):
    """What to say before the first complete wave: one that is running is not the next one."""
    at = lambda t: time.strftime("%H:%M:%SZ", time.gmtime(t))
    start = now - (now - PHASE) % demand.PERIOD
    if start >= since and now <= start + demand.HIGH + 60:
        return f"The first wave began at {at(start)} and ends at {at(start + demand.HIGH)}. Its numbers are here a minute after that."
    start += demand.PERIOD
    return f"No complete wave yet. The next one starts at {at(start)} (in {(start - now) // 60} min) and takes {demand.HIGH // 60} minutes."


def main(argv):
    since, now = int(argv[0]), int(time.time())
    rows = [{"start": s, **{a: wave(a, s) for a in APPS}} for s in demand.wave_starts(since, now - 60, PHASE)]
    if "--json" in argv:
        print(json.dumps(rows, indent=1))
        return 0
    if "--check" in argv:
        missing = early(rows[-1]) if rows else ["no complete wave yet"]
        print("\n".join(missing) or f"PASS: {acted(rows[-1])} ({len(rows)} complete waves)")
        return 1 if missing else 0
    if not rows:
        print(waiting(since, now))
        return 0
    f = "{:<10} {:<14} {:>9} {:>9} {:>9} {:>14} {:>16} {:>10}"
    print(f.format("wave", "application", "requests", "failed", "slow", "ready at start", "enough pods", "pod time"))
    for r in rows:
        for a in APPS:
            w = r[a]
            pct = lambda k: "?" if not w["sent"] or w[k] is None else f"{100 * w[k] / w['sent']:.1f}%"
            when = w["enough_after_s"]
            print(f.format(time.strftime("%H:%M:%SZ", time.gmtime(r["start"])), a, "?" if w["sent"] is None else f"{w['sent']:.0f}", pct("failed"), pct("slow"),
                           "?" if w["ready_at_start"] is None else f"{w['ready_at_start']:.0f} of {w['needed']:.0f}",
                           "never" if when is None else f"{-when} s before" if when <= 0 else f"{when} s after", "?" if w["pod_minutes"] is None else f"{w['pod_minutes']:.0f} min"))
    print("\nBoth applications got the same requests at the same moments. The demand is generated and repeats twice an hour,\n"
          "with 5 % noise; a real service is less regular, so expect less from a forecast there.")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
