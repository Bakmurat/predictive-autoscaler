"""scripts/pytest_files.py, which the commit gate runs the large suites with: it must fail whenever pytest itself would."""
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "pytest_files.py"
GOOD = "def test_good():\n    pass\n"


def run(tmp_path, files, *options):
    suite = tmp_path / "suite"
    suite.mkdir()
    for name, text in files.items():
        (suite / name).parent.mkdir(parents=True, exist_ok=True)
        (suite / name).write_text(text)
    p = subprocess.run([sys.executable, str(SCRIPT), "--jobs", "2", ".", *options], cwd=suite, capture_output=True, text=True, timeout=120)
    return p.returncode, p.stdout + p.stderr


def test_a_suite_that_passes_is_counted(tmp_path):
    files = {"test_a.py": GOOD, "b_test.py": GOOD + "def test_more():\n    pass\n", "deep/test_a.py": GOOD, "helper.py": "raise SystemExit(1)\n"}
    status, out = run(tmp_path, dict(files, **{"deep/__init__.py": ""}))
    assert status == 0 and "3 files with 4 tests, 0 failed" in out, out


@pytest.mark.parametrize("name", ["test_bad.py", "bad_test.py", "deep/bad_test.py"])      # both of pytest's default patterns
def test_a_failing_test_fails_the_suite_wherever_pytest_finds_it(tmp_path, name):
    status, out = run(tmp_path, {"test_good.py": GOOD, name: "def test_bad():\n    assert False, 'planted'\n"})
    assert status == 1 and "planted" in out and f"1 failed: {name}" in out, out


def test_the_suite_s_own_configuration_says_what_a_test_file_is(tmp_path):
    files = {"pytest.ini": "[pytest]\npython_files = check_*.py\n", "check_a.py": "def test_bad():\n    assert False\n", "test_b.py": GOOD}
    status, out = run(tmp_path, files)
    assert status == 1 and "1 files with 1 tests, 1 failed: check_a.py" in out, out


@pytest.mark.parametrize("text", ["import no_such_module_anywhere\n", "def test_(:\n", "raise RuntimeError('at import')\n"])
def test_a_file_pytest_cannot_collect_fails_the_suite(tmp_path, text):
    status, out = run(tmp_path, {"test_good.py": GOOD, "test_broken.py": text})
    assert status == 1 and "cannot collect the suite" in out and "test_broken.py" in out, out


@pytest.mark.parametrize("text", [
    "import os\ndef test_leaves():\n    os._exit(0)\ndef test_never_ran():\n    assert False\n",
    "import pytest\ndef test_leaves():\n    pytest.exit('early', returncode=0)\ndef test_never_ran():\n    assert False\n",
])
def test_a_process_that_ends_early_with_status_0_is_a_failure(tmp_path, text):
    status, out = run(tmp_path, {"test_good.py": GOOD, "test_early.py": text})
    assert status == 1 and "1 failed: test_early.py" in out and "tests reported of 2" in out, out


def test_a_file_with_other_tests_when_it_runs_alone_is_a_failure(tmp_path):
    fewer = "import sys\ndef test_a():\n    pass\nif 'test_other' in sys.modules:\n    def test_b():\n        pass\n"
    status, out = run(tmp_path, {"test_other.py": GOOD, "test_z.py": fewer})
    assert status == 1 and "1 tests reported of 2" in out, out


def test_a_suite_or_a_file_without_a_test_is_a_failure(tmp_path):
    assert run(tmp_path, {"test_empty.py": "x = 1\n"})[0] == 1
    (tmp_path / "second").mkdir()
    status, out = run(tmp_path / "second", {"test_good.py": GOOD, "test_empty.py": "x = 1\n"})
    assert status == 1 and "1 failed: test_empty.py" in out, out


def test_options_reach_the_collection_and_every_file(tmp_path):
    files = {"test_a.py": GOOD + "def test_slow():\n    assert False\n", "test_b.py": GOOD}
    status, out = run(tmp_path, files, "--deselect", "test_a.py::test_slow")
    assert status == 0 and "2 files with 2 tests, 0 failed" in out, out


def test_what_a_test_leaves_behind_does_not_disturb_the_count(tmp_path):
    untidy = "import os, sys\ndef test_untidy():\n    sys.argv = ['x', '--left-behind']\n    os.chdir('/')\n"
    status, out = run(tmp_path, {"test_untidy.py": untidy, "test_good.py": GOOD})
    assert status == 0 and "2 files with 2 tests, 0 failed" in out, out
    assert not (tmp_path / "suite" / "--left-behind").exists()
