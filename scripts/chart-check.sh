#!/usr/bin/env bash
# The chart's static checks: helm lint and helm template of every value set in charts/predictive-autoscaler/ci/, each
# rendered output validated by kubeconform (strict) against Kubernetes 1.33 to 1.38. Only kinds without a schema
# there are skipped, by name: the CRD itself (envtest validates it on a real API server), the optional monitoring
# resources (scrape objects and alert rules; scripts/alerts-check.sh tests the rules), cert-manager's Certificate and
# the opt-in CiliumNetworkPolicy (its shape is pinned in test_chart.py; its schema and enforcement are release gates);
# any other unknown or misspelled kind fails. The render tests
# (ml-engine/tests/test_chart.py) pin what the objects promise; the kind smoke test proves the install works.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CHART="$ROOT/charts/predictive-autoscaler"
VERSIONS="${KUBE_VERSIONS:-1.33.0 1.34.0 1.35.0 1.36.0 1.37.0 1.38.0}"
command -v helm >/dev/null || { echo "chart-check: helm not found" >&2; exit 2; }
command -v kubeconform >/dev/null || { echo "chart-check: kubeconform not found" >&2; exit 2; }
echo "chart-check: $(helm version --short), kubeconform $(kubeconform -v)"
rc=0
# An old Helm cannot be told for which Kubernetes it has to lint, and takes the one of its own time, which the chart refuses.
LINT=0; if helm lint --help | grep -q -e --kube-version; then LINT=1; else echo "chart-check: this helm is too old to lint the chart; it renders it"; fi
W="$(mktemp -d)"
trap 'rm -r "$W"' EXIT
# Each schema is downloaded once. A download that failed is tried again, until one fails for good; a failed validation
# is not.
TRIES=5
conform() {
  local try
  for try in $(seq "$TRIES"); do
    if kubeconform -cache "$W/schemas" -strict -summary -kubernetes-version "$1" -output text \
        -skip CustomResourceDefinition,ServiceMonitor,VMServiceScrape,PrometheusRule,VMRule,Certificate,CiliumNetworkPolicy \
        "$W/render.yaml" > "$W/said.txt"; then
      cat "$W/said.txt"; return 0
    fi
    grep -q "failed downloading schema" "$W/said.txt" || break
    [ "$try" -lt "$TRIES" ] && sleep $((10 * try)) || TRIES=1
  done
  cat "$W/said.txt"; return 1
}
mkdir "$W/schemas"
for values in "$CHART"/ci/*-values.yaml; do
  name="$(basename "$values")"
  if [ "$LINT" = 1 ]; then
    helm lint --strict "$CHART" -f "$values" --kube-version 1.35.0 >/dev/null || { echo "FAIL lint $name" >&2; rc=1; continue; }
  fi
  for v in $VERSIONS; do
    if helm template pa "$CHART" -n pa-system --include-crds --kube-version "$v" -f "$values" > "$W/render.yaml" && conform "$v"; then
      echo "ok   $name on Kubernetes $v"
    else
      echo "FAIL $name on Kubernetes $v" >&2; rc=1
    fi
  done
done
exit "$rc"
