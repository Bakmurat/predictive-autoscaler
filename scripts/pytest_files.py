#!/usr/bin/env python3
"""One pytest suite, every test file in its own process, several at a time. Used by scripts/verify.sh.

  pytest_files.py --jobs N DIR [pytest options]        DIR: the suite's test directory

Nothing is selected or skipped here: every test_*.py below DIR runs exactly once. Exit status 0 only when there is at
least one file and EVERY process ended with status 0. A file without a single test (pytest's status 5) is a failure
too: something that used to be checked is not checked any more. The slowest files of the last run start first (their
times are only an order, kept in the system's temporary directory). A failed file's whole output is printed.
"""
import concurrent.futures as cf
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import time


def files(root):
    out = []
    for d, _, names in os.walk(root):
        out += [os.path.join(d, n) for n in names if re.fullmatch(r"test_.*\.py", n)]
    return sorted(out)


def run(path, options):
    began = time.monotonic()
    p = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", *options, path],
                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace")
    return path, p.returncode, p.stdout, time.monotonic() - began


def main(argv):
    if len(argv) < 3 or argv[0] != "--jobs" or not argv[1].isdigit() or int(argv[1]) < 1:
        print(__doc__)
        return 2
    jobs, root, options = int(argv[1]), argv[2], argv[3:]
    todo = files(root)
    if not todo:
        print(f"no test file below {root}")
        return 1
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
        for f in cf.as_completed([pool.submit(run, p, options) for p in todo]):
            path, status, output, took = f.result()
            name = os.path.relpath(path, root)
            done[name], seconds[name] = status, round(took, 1)
            tail = output.strip().splitlines()[-1] if output.strip() else "no output"
            if status:
                bad.append(name)
                print(f"--- {name}: pytest status {status}\n{output}", flush=True)
            else:
                print(f"{name}: {tail}", flush=True)
    if sorted(done) != sorted(os.path.relpath(p, root) for p in files(root)):
        print("the test files changed while they ran")
        bad.append("(files changed)")
    try:
        with open(order + ".tmp", "w") as fh:
            json.dump(seconds, fh)
        os.replace(order + ".tmp", order)
    except OSError:
        pass
    print(f"{len(done)} files, {len(bad)} failed" + (": " + ", ".join(sorted(bad)) if bad else ""))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
