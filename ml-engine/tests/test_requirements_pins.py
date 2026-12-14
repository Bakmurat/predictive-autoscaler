"""The legacy engine's TensorFlow and Keras are pinned as a pair, and the suite runs on exactly that pair.

On 2026-12-14 an open range (`tensorflow>=2.15.0` beside `numpy<2`) made every fresh install take tensorflow 2.22.0,
which crashes with a segmentation fault in the first LSTM operation. A pin that the tests do not run on would be a
guess, so both are checked here: what the file says and what is installed."""

import importlib.metadata as metadata
import os
import re

import pytest

REQUIREMENTS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "requirements.txt")
PAIR = ("tensorflow", "keras")


def pins():
    out = {}
    with open(REQUIREMENTS) as fh:
        for line in fh:
            line = line.split("#")[0].strip()
            m = re.match(r"^([A-Za-z0-9_.-]+)\s*(.*)$", line)
            if m:
                out[m.group(1).lower()] = m.group(2).replace(" ", "")
    return out


def test_tensorflow_and_keras_are_exact_pins_and_numpy_keeps_its_upper_bound():
    p = pins()
    for name in PAIR:
        assert re.fullmatch(r"==\d+\.\d+\.\d+", p.get(name, "")), f"{name} must be one exact version, got {p.get(name)!r}"
    assert "<2.0.0" in p["numpy"]                                # the pair above is the one tested below this bound


@pytest.mark.parametrize("name", PAIR)
def test_the_suite_runs_on_the_pinned_pair(name):
    try:
        installed = metadata.version(name)
    except metadata.PackageNotFoundError:
        pytest.skip(f"{name} is not installed in this environment")
    assert "==" + installed == pins()[name], (
        f"{name} {installed} is installed but requirements.txt pins {pins()[name]}: the tests would not be testing "
        f"what a fresh install gets")
