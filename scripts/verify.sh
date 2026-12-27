#!/usr/bin/env bash
# The one checked verification entry point (Codex C-82 / D-103).
#
# Runs the Go and Python suites and PRESERVES their exit status through any logging. The
# failure this exists to prevent: a pytest run piped through `grep`/`tail` for a tidy summary
# swallows pytest's exit code, and a red test ships as green. That happened once (f6d0083);
# it must not be possible again.
#
# Exit status: 0 only if go vet, go test with and without -race, and pytest ALL pass. Any other
# status is a failure and publication is gated on this script returning 0 (see README, "Testing").
#
# Usage:
#   scripts/verify.sh                 # full run, log to logs/verify-<utc>.log
#   scripts/verify.sh --python-only   # skip Go (e.g. when Go is unavailable)
#   scripts/verify.sh --go-only
#   PYTEST_ARGS="-k pattern" scripts/verify.sh
#
# Environment:
#   PYTHON   interpreter for the Python suite (default: eval/.venv/bin/python if present,
#            else python3)
#   GO       go binary (default: go on PATH, else /usr/local/go/bin/go)
#   LOG      log path (default: logs/verify-<utc>.log, gitignored; use /dev/null to skip)
#   VERIFY_JOBS  test files of one Python suite that run at the same time (default: half the processors, at most 8)

set -u
set -o pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

# No test may reach a real cluster, whatever kubeconfig or in-cluster environment the caller has (a local run once
# reached a production context through the forecasting service's cold-start kubectl). Every runner started below
# (go test, pytest, the scorer and archive suites, their kubectl stubs) inherits an empty kubeconfig.
export KUBECONFIG=/dev/null
unset KUBERNETES_SERVICE_HOST KUBERNETES_SERVICE_PORT

PYTHON="${PYTHON:-}"
if [ -z "$PYTHON" ]; then
  if [ -x "$ROOT/eval/.venv/bin/python" ]; then PYTHON="$ROOT/eval/.venv/bin/python"; else PYTHON="python3"; fi
fi
GO="${GO:-}"
if [ -z "$GO" ]; then
  if command -v go >/dev/null 2>&1; then GO="go"; elif [ -x /usr/local/go/bin/go ]; then GO="/usr/local/go/bin/go"; else GO=""; fi
fi
LOG="${LOG:-$ROOT/logs/verify-$(date -u +%Y%m%dT%H%M%SZ).log}"
case "$LOG" in "$ROOT"/logs/*) mkdir -p "$ROOT/logs" ;; esac
PYTEST_ARGS="${PYTEST_ARGS:-}"
VERIFY_JOBS="${VERIFY_JOBS:-$("$PYTHON" -c 'import os; print(max(1, min(8, (os.cpu_count() or 1) // 2)))')}"

run_go=1; run_py=1
for a in "$@"; do
  case "$a" in
    --python-only) run_go=0 ;;
    --go-only)     run_py=0 ;;
    -h|--help)     sed -n '2,24p' "$0"; exit 0 ;;
    *) echo "verify.sh: unknown argument: $a" >&2; exit 2 ;;
  esac
done

# Every command's status is captured in a variable IMMEDIATELY, before any other command
# runs, and the pipeline status is read from PIPESTATUS[0] -- the command, not the tee.
overall=0
status_line() { printf '%s  %-22s exit=%s\n' "$(date -u +%H:%M:%SZ)" "$1" "$2"; }

echo "verify: root=$ROOT log=$LOG" | tee -a "$LOG"

if [ "$run_go" = 1 ]; then
  if [ -z "$GO" ]; then
    echo "verify: go binary not found (set GO= or use --python-only)" | tee -a "$LOG"
    overall=1
  else
    ( cd k8s-operator && "$GO" vet ./... ) 2>&1 | tee -a "$LOG"; rc=${PIPESTATUS[0]}
    status_line "go vet" "$rc" | tee -a "$LOG"; [ "$rc" -eq 0 ] || overall=1
    # With the race detector the controllers package takes four to seven minutes, on a busy machine more than ten, and Go
    # ends a package after ten. The limit only bounds a hung test: no test is skipped to fit it.
    ( cd k8s-operator && "$GO" test -race -count=1 -timeout 25m ./... ) 2>&1 | tee -a "$LOG"; rc=${PIPESTATUS[0]}
    status_line "go test -race" "$rc" | tee -a "$LOG"; [ "$rc" -eq 0 ] || overall=1
    # Long tests that only calculate are skipped there (calculates in central_helpers_test.go), for the detector finds nothing
    # in them and makes them eight times as long. Without it every test of the package runs.
    ( cd k8s-operator && "$GO" test -count=1 -timeout 25m ./controllers ) 2>&1 | tee -a "$LOG"; rc=${PIPESTATUS[0]}
    status_line "go test" "$rc" | tee -a "$LOG"; [ "$rc" -eq 0 ] || overall=1
    # The C2.8 evaluation fixture (its own module, standard library only).
    # check-build-context.sh compiles exactly the files the image's Dockerfile copies (no docker needed).
    ( cd deploy/eval-c28/fixture && "$GO" vet ./... && "$GO" test -race -count=1 ./... \
        && GO="$GO" ./check-build-context.sh ) 2>&1 | tee -a "$LOG"; rc=${PIPESTATUS[0]}
    status_line "c28 fixture" "$rc" | tee -a "$LOG"; [ "$rc" -eq 0 ] || overall=1
    # The CRD and deepcopy code must be exactly what the API types' markers generate.
    scripts/gen-manifests.sh check 2>&1 | tee -a "$LOG"; rc=${PIPESTATUS[0]}
    status_line "generated code" "$rc" | tee -a "$LOG"; [ "$rc" -eq 0 ] || overall=1
  fi
fi

if [ "$run_py" = 1 ]; then
  # Every test file in its own process, VERIFY_JOBS at a time (scripts/pytest_files.py: nothing is selected or skipped,
  # and any process that does not end with status 0 fails the suite). A selection in PYTEST_ARGS runs as one pytest.
  if [ -z "$PYTEST_ARGS" ]; then
    ( cd ml-engine && "$PYTHON" ../scripts/pytest_files.py --jobs "$VERIFY_JOBS" tests ) 2>&1 | tee -a "$LOG"; rc=${PIPESTATUS[0]}
  else
    # shellcheck disable=SC2086
    ( cd ml-engine && "$PYTHON" -m pytest -q $PYTEST_ARGS tests ) 2>&1 | tee -a "$LOG"; rc=${PIPESTATUS[0]}
  fi
  status_line "pytest" "$rc" | tee -a "$LOG"; [ "$rc" -eq 0 ] || overall=1
  # The C2.8 evaluation harness (manifests, plans, run-lock, collector, scorer) on synthetic data, and its offline smoke.
  ( cd deploy/eval-c28/harness && "$PYTHON" -m pytest -q -p no:cacheprovider tests ) 2>&1 | tee -a "$LOG"; rc=${PIPESTATUS[0]}
  status_line "c28 harness" "$rc" | tee -a "$LOG"; [ "$rc" -eq 0 ] || overall=1
  # The C2.8 prod staging helpers (deploy/eval-c28/staging), offline against fake API fixtures.
  # (tests/test_cold_install.py builds the fixture: with a Go toolchain, or with C28_REQUIRE_GO=1 as in CI, it must
  # run; it is skipped only where there is no toolchain and nobody required one.)
  ( cd deploy/eval-c28/staging && KUBECONFIG=/dev/null GO="$GO" C28_REQUIRE_GO="${C28_REQUIRE_GO:-$([ -n "$GO" ] && echo 1 || echo 0)}" \
      "$PYTHON" ../../../scripts/pytest_files.py --jobs "$VERIFY_JOBS" tests ) 2>&1 | tee -a "$LOG"; rc=${PIPESTATUS[0]}
  status_line "c28 staging" "$rc" | tee -a "$LOG"; [ "$rc" -eq 0 ] || overall=1
  # The C2.8 public-trace demonstration's selection/transformation (deploy/eval-c28/trace), on synthetic inputs only.
  ( cd deploy/eval-c28/trace && KUBECONFIG=/dev/null "$PYTHON" -m pytest -q -p no:cacheprovider tests ) 2>&1 | tee -a "$LOG"; rc=${PIPESTATUS[0]}
  status_line "c28 trace" "$rc" | tee -a "$LOG"; [ "$rc" -eq 0 ] || overall=1
  PYTHON="$PYTHON" deploy/eval-c28/smoke/kind.sh --render-only 2>&1 | tee -a "$LOG"; rc=${PIPESTATUS[0]}
  status_line "c28 render-only smoke" "$rc" | tee -a "$LOG"; [ "$rc" -eq 0 ] || overall=1
  # The smoke's shadow variant, offline: the chart rendered with and without the shadow values (helm template, no
  # cluster) and its checks' self-tests. helm is required in CI and skipped where it is missing elsewhere, as in
  # ml-engine/tests/test_chart.py.
  if command -v helm >/dev/null 2>&1 || [ -n "${CI:-}" ]; then
    PYTHON="$PYTHON" deploy/eval-c28/smoke/kind.sh --render-only --shadow 2>&1 | tee -a "$LOG"; rc=${PIPESTATUS[0]}
    status_line "c28 shadow render-only" "$rc" | tee -a "$LOG"; [ "$rc" -eq 0 ] || overall=1
  else
    echo "verify: helm not found; the c28 shadow render-only smoke is skipped (it runs in CI)" | tee -a "$LOG"
  fi
  # The demonstration stage's offline smoke: its params stage and refusals, rendering audits, generator logic (node).
  PYTHON="$PYTHON" deploy/eval-c28/smoke/demo-kind.sh --render-only 2>&1 | tee -a "$LOG"; rc=${PIPESTATUS[0]}
  status_line "c28 demo render-only" "$rc" | tee -a "$LOG"; [ "$rc" -eq 0 ] || overall=1
  # The operator's forecast contract v2 fixtures must be what ml-engine/forecasting/contracts.py generates now.
  "$PYTHON" k8s-operator/hack/gen_v2_fixtures.py check 2>&1 | tee -a "$LOG"; rc=${PIPESTATUS[0]}
  status_line "v2 contract fixtures" "$rc" | tee -a "$LOG"; [ "$rc" -eq 0 ] || overall=1
  # The benchmark scorer's own suite (artifact attribution, transition and participation fixtures).
  ( cd deploy/eks-benchmark/scoring && "$PYTHON" -W ignore score_test.py ) 2>&1 | tee -a "$LOG"; rc=${PIPESTATUS[0]}
  status_line "scorer tests" "$rc" | tee -a "$LOG"; [ "$rc" -eq 0 ] || overall=1
  # The in-cluster evidence archive (verified-pair archiving, log preservation, gap detection).
  ( cd deploy/eks-benchmark/instrumentation && "$PYTHON" -W ignore archive_test.py ) 2>&1 | tee -a "$LOG"; rc=${PIPESTATUS[0]}
  status_line "archive tests" "$rc" | tee -a "$LOG"; [ "$rc" -eq 0 ] || overall=1
  # The release workflow's gate decisions (registry absence, CI provenance, chart image defaults, digests).
  ( cd hack/release && "$PYTHON" -W ignore release_checks_test.py ) 2>&1 | tee -a "$LOG"; rc=${PIPESTATUS[0]}
  status_line "release checks" "$rc" | tee -a "$LOG"; [ "$rc" -eq 0 ] || overall=1
fi

if [ "$overall" -eq 0 ]; then
  echo "verify: PASS" | tee -a "$LOG"
else
  echo "verify: FAIL (see $LOG)" | tee -a "$LOG"
fi
exit "$overall"
