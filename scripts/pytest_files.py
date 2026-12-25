#!/usr/bin/env python3
"""One pytest suite, every test file in its own process, several at a time. Used by scripts/verify.sh.

  pytest_files.py --jobs N DIR [pytest options]        DIR: the suite's test directory

Nothing is selected or skipped here. pytest itself says which files belong to the suite and how many tests each has (its
own collection, with its configuration, and an error there ends the run). Exit status 0 only when every one of these
files ended with status 0 AND reported as many tests as were collected. A process that leaves early with status 0, a
file that has other tests when it runs alone and a file without a single test (something that used to be checked is not
checked any more) are failures. The slowest files of the last run start first (their times are only an order, kept in the
system's temporary directory). A failed file's whole output is printed.
"""
import concurrent.futures as cf
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import time


# Runs pytest with sys.argv[2:] and writes to sys.argv[1] which test files it collected, with their numbers of tests, and
# how many tests it reported. No file: pytest did not come to its end. (The path is read first: tests may leave another
# sys.argv behind.)
COUNTED = """
import json, sys, pytest
REPORT, ARGS = sys.argv[1], sys.argv[2:]

class Count:
    def __init__(self):
        self.files, self.ran = {}, set()

    def pytest_pycollect_makemodule(self, module_path):
        self.files.setdefault(str(module_path), 0)

    def pytest_collection_finish(self, session):
        for item in session.items:
            self.files[str(item.path)] = self.files.get(str(item.path), 0) + 1

    def pytest_runtest_logfinish(self, nodeid):
        self.ran.add(nodeid)

    def pytest_sessionfinish(self):
        with open(REPORT, "w") as fh:
            json.dump({"files": self.files, "ran": len(self.ran)}, fh)

sys.exit(pytest.main(ARGS, plugins=[Count()]))
"""


def pytest_run(*args):
    """Exit status, output and the counts of one pytest process (None: it did not come to its end)."""
    with tempfile.TemporaryDirectory(prefix="pytest-files-") as d:
        report = os.path.join(d, "counts.json")
        p = subprocess.run([sys.executable, "-c", COUNTED, report, "-q", "-p", "no:cacheprovider", *args],
                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace")
        try:
            with open(report) as fh:
                return p.returncode, p.stdout, json.load(fh)
        except (OSError, ValueError):
            return p.returncode, p.stdout, None


def run(path, tests, options):
    began = time.monotonic()
    status, output, counts = pytest_run(*options, path)
    if status == 0 and (counts is None or counts["ran"] != tests):
        status = f"0, but {'no' if counts is None else counts['ran']} tests reported of {tests}"
    return path, status, output, time.monotonic() - began


def main(argv):
    if len(argv) < 3 or argv[0] != "--jobs" or not argv[1].isdigit() or int(argv[1]) < 1:
        print(__doc__)
        return 2
    jobs, root, options = int(argv[1]), argv[2], argv[3:]
    status, output, counts = pytest_run("--collect-only", *options, root)
    suite = counts["files"] if counts and status == 0 else {}
    if not sum(suite.values()):
        print(f"{output}\npytest cannot collect the suite below {root}: status {status}")
        return 1
    todo = list(suite)
    order = os.path.join(tempfile.gettempdir(), "pytest-files-" + hashlib.sha256(os.path.basename(os.path.dirname(
        os.path.abspath(root))).encode()).hexdigest()[:12] + ".json")
    try:
        with open(order) as fh:
            last = json.load(fh)
        last = {k: float(v) for k, v in last.items()}
    except (OSError, ValueError, AttributeError, TypeError):
        last = {}
    todo.sort(key=lambda p: -last.get(os.path.relpath(p, root), 1e9))
    done, bad, seconds = {}, [], {}
    with cf.ThreadPoolExecutor(jobs) as pool:
        for f in cf.as_completed([pool.submit(run, p, suite[p], options) for p in todo]):
            path, status, output, took = f.result()
            name = os.path.relpath(path, root)
            done[name], seconds[name] = status, round(took, 1)
            tail = output.strip().splitlines()[-1] if output.strip() else "no output"
            if status:
                bad.append(name)
                print(f"--- {name}: pytest status {status}\n{output}", flush=True)
            else:
                print(f"{name}: {tail}", flush=True)
    try:
        with open(order + ".tmp", "w") as fh:
            json.dump(seconds, fh)
        os.replace(order + ".tmp", order)
    except OSError:
        pass
    print(f"{len(done)} files with {sum(suite.values())} tests, {len(bad)} failed" + (": " + ", ".join(sorted(bad)) if bad else ""))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
