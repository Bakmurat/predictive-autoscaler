#!/usr/bin/env python3
"""One pytest suite, every test file in its own process, several at a time. Used by scripts/verify.sh.

  pytest_files.py --jobs N DIR [pytest options]        DIR: the suite's test directory

Nothing is selected or skipped here. pytest itself says which files belong to the suite and which tests each has (its own
collection, with its configuration, and an error there ends the run). Exit status 0 only when every one of these files
ended with status 0 AND reported exactly the tests that were collected, by name. A process that leaves early with status 0,
a file that has other tests when it runs alone, as many or not, and a file without a single test (something that used to be
checked is not checked any more) are failures. The slowest files of the last run start first (their times are only an order, kept in the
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


# Runs pytest with sys.argv[2:] and writes to sys.argv[1] which test files it collected, with the names of their tests, and
# which tests it reported. No file: pytest did not come to its end. (The path is read first: tests may leave another
# sys.argv behind.) A node id begins with the path below pytest's root directory, which can be another one for a file that
# runs alone; a name here begins with the file's whole path.
NAMED = """
import json, sys, pytest
REPORT, ARGS = sys.argv[1], sys.argv[2:]

class Names:
    def __init__(self):
        self.files, self.ran, self.name = {}, [], {}

    def pytest_pycollect_makemodule(self, module_path):
        self.files.setdefault(str(module_path), [])

    def pytest_collection_finish(self, session):
        for item in session.items:
            self.name[item.nodeid] = str(item.path) + "::" + item.nodeid.partition("::")[2]
            self.files.setdefault(str(item.path), []).append(self.name[item.nodeid])

    def pytest_runtest_logfinish(self, nodeid):
        self.ran.append(self.name.get(nodeid, nodeid))

    def pytest_sessionfinish(self):
        with open(REPORT, "w") as fh:
            json.dump({"files": self.files, "ran": self.ran}, fh)

sys.exit(pytest.main(ARGS, plugins=[Names()]))
"""


def pytest_run(*args):
    """Exit status, output and the names of one pytest process (None: it did not come to its end)."""
    with tempfile.TemporaryDirectory(prefix="pytest-files-") as d:
        report = os.path.join(d, "names.json")
        p = subprocess.run([sys.executable, "-c", NAMED, report, "-q", "-p", "no:cacheprovider", *args],
                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace")
        try:
            with open(report) as fh:
                return p.returncode, p.stdout, json.load(fh)
        except (OSError, ValueError):
            return p.returncode, p.stdout, None


def run(path, tests, options):
    began = time.monotonic()
    status, output, names = pytest_run(*options, path)
    ran = names["ran"] if names else []
    if status == 0 and names is None:
        status = f"0, but pytest did not come to its end: 0 tests reported of {len(tests)}"
    elif status == 0 and not tests:
        status = "0, but no test was collected in it"
    elif status == 0 and sorted(ran) != sorted(tests):
        short = lambda some: ", ".join(sorted(n.partition("::")[2] for n in some)[:5]) or "none"
        status = (f"0, but {len(ran)} tests reported of {len(tests)}; collected and not reported: {short(set(tests) - set(ran))}; "
                  f"reported and not collected: {short(set(ran) - set(tests))}")
    return path, status, output, time.monotonic() - began


def main(argv):
    if len(argv) < 3 or argv[0] != "--jobs" or not argv[1].isdigit() or int(argv[1]) < 1:
        print(__doc__)
        return 2
    jobs, root, options = int(argv[1]), argv[2], argv[3:]
    status, output, names = pytest_run("--collect-only", *options, root)
    suite = names["files"] if names and status == 0 else {}
    if not any(suite.values()):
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
    print(f"{len(done)} files with {sum(map(len, suite.values()))} tests, {len(bad)} failed" + (": " + ", ".join(sorted(bad)) if bad else ""))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
