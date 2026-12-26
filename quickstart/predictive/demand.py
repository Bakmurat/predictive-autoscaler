"""The demand of the predictive quickstart: the same wave twice an hour, every day, with a little noise.

rate(t) is a pure function of time, so the generated history, the live traffic and the report all agree about it. The
period divides a day: yesterday at this time looked like today, which is what a seasonal forecast can use. Real traffic
is less regular than this; the quickstart shows how the parts work together, not how much your own service would gain.
"""
import hashlib

PERIOD = 1800            # seconds from one wave to the next; divides 86400
HIGH = 480               # how long a wave lasts, both ramps included
RAMP = 30                # seconds from the low rate to the high one
LOW_RPS, HIGH_RPS = 15.0, 140.0     # with the noise always one pod and always six (25 a second each): the counts repeat too
NOISE = 0.05


def shape(t, phase):
    """0..1: the wave at epoch second t; phase is the second within the period at which the wave starts."""
    x = (t - phase) % PERIOD
    if x < RAMP:
        return x / RAMP
    if x < HIGH - RAMP:
        return 1.0
    if x < HIGH:
        return (HIGH - x) / RAMP
    return 0.0


def noise(t, seed):
    """A repeatable factor in [1 - NOISE, 1 + NOISE] per minute: different on every day."""
    h = hashlib.sha256(f"{seed}:{int(t) // 60}".encode()).digest()
    return 1 + NOISE * (int.from_bytes(h[:4], "big") / 2 ** 31 - 1)


def rate(t, phase, seed="demand"):
    return (LOW_RPS + (HIGH_RPS - LOW_RPS) * shape(t, phase)) * noise(t, seed)


def wave_starts(start, end, phase):
    """The starts of all waves that lie completely in [start, end]."""
    first = start + (phase - start) % PERIOD
    return [s for s in range(int(first), int(end) + 1, PERIOD) if s + HIGH <= end]
