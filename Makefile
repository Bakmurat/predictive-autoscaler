# Publication is gated on `make verify` returning 0. See scripts/verify.sh and README "Testing".
.PHONY: setup verify verify-selftest verify-python verify-go precommit-selftest envtest envtest-python manifests manifests-check chart-check smoke quickstart

setup:
	@git config core.hooksPath .githooks
	@echo "commit gate enabled: .githooks/pre-commit verifies the staged tree (see README, Testing)"

verify:
	@scripts/verify.sh

verify-python:
	@scripts/verify.sh --python-only

verify-go:
	@scripts/verify.sh --go-only

verify-selftest:
	@scripts/verify-selftest.sh

# The CRD and the deepcopy functions are generated from the API types' markers (controller-gen, pinned in the script).
manifests:
	@scripts/gen-manifests.sh write

manifests-check:
	@scripts/gen-manifests.sh check

# The chart's static checks (helm lint/template, kubeconform for Kubernetes 1.33-1.35) and the alert rule tests
# (promtool); needs helm and kubeconform, and promtool for the rule tests (skipped without it outside CI).
chart-check:
	@scripts/chart-check.sh
	@scripts/alerts-check.sh

# The install smoke test on a throwaway kind cluster (its own kubeconfig; never another cluster). Needs docker, kind,
# kubectl, helm. KEEP=1 keeps the cluster; OPERATOR_IMAGE/FORECASTER_IMAGE skip the image builds.
smoke:
	@hack/smoke-kind.sh

# The newcomer path: Recommend mode with actual HTTP request telemetry on its own kind cluster.
quickstart:
	@quickstart/kind.sh up

precommit-selftest:
	@scripts/precommit-selftest.sh

# The operator's write path against a real Kubernetes API server: setup-envtest (pinned) downloads kube-apiserver and
# etcd for ENVTEST_K8S_VERSION into ENVTEST_BIN_DIR (checksums verified), then the TestEnvtest* tests run with them.
# Two of them run the commands of the guides, with helm or jq from the PATH, and are skipped without it.
ENVTEST_K8S_VERSION ?= 1.35.0
SETUP_ENVTEST_VERSION ?= v0.0.0-20260305142021-f9589b9f2b9d
ENVTEST_BIN_DIR ?= $(HOME)/.local/share/kubebuilder-envtest
# Prints their directory. The list of the binaries is read from GitHub, which now and then answers with an error: a
# download that failed is tried again, five times in all.
ENVTEST_ASSETS = for try in 1 2 3 4 5; do \
	go run sigs.k8s.io/controller-runtime/tools/setup-envtest@$(SETUP_ENVTEST_VERSION) use $(ENVTEST_K8S_VERSION) --bin-dir "$(ENVTEST_BIN_DIR)" -p path && exit; \
	[ $$try = 5 ] || sleep $${try}0; done; exit 1

envtest:
	@assets=$$($(ENVTEST_ASSETS)) && \
	cd k8s-operator && env -u KUBERNETES_SERVICE_HOST -u KUBERNETES_SERVICE_PORT KUBECONFIG=/dev/null KUBEBUILDER_ASSETS="$$assets" ENVTEST_REQUIRED=1 go test -race -count=1 -run Envtest -v ./controllers/

# The evaluation tooling against the same API server binaries: its conditional JSON Patch, and the whole Active period
# (active.py, a quarter of an hour; needs helm). A throwaway kube-apiserver and etcd on 127.0.0.1, started by the tests
# themselves; kubectl comes from the same directory.
ENVTEST_PYTHON ?= python3
envtest-python:
	@assets=$$($(ENVTEST_ASSETS)) && \
	cd deploy/eval-c28/staging && env -u KUBERNETES_SERVICE_HOST -u KUBERNETES_SERVICE_PORT KUBECONFIG=/dev/null C28_ENVTEST_ASSETS="$$assets" C28_ENVTEST_REQUIRED=1 $(ENVTEST_PYTHON) -m pytest -q -p no:cacheprovider tests/test_json_patch_apiserver.py tests/test_active_apiserver.py
